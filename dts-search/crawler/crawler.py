"""
Async DTS crawler that indexes content into Solr.

Usage:
    python crawler.py --full-crawl      # Crawl everything from scratch
    python crawler.py --check-updates   # Only re-index changed passages
"""

import argparse
import asyncio
import logging
import os
import sqlite3
import sys
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any, Optional, Union
from urllib.parse import urlencode

import aiohttp
import yaml
from bs4 import BeautifulSoup

from db import (
    get_connection,
    get_document_meta,
    get_passage,
    get_pending_passages,
    init_db,
    md5_hash,
    upsert_document_meta,
    upsert_passage,
)
from solr_client import SolrClient, build_solr_doc

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger("crawler")

MEDIA_TYPE_PRIORITY = ["text/plain", "text/html", "application/tei+xml"]


def _url_with_query(url: str, params: Optional[dict[str, Any]]) -> str:
    """Full request URL including query string (for logging)."""
    if not params:
        return url
    q = urlencode(params, doseq=True)
    if not q:
        return url
    sep = "&" if "?" in url else "?"
    return f"{url}{sep}{q}"


def _hydra_member_list(data: dict) -> list:
    """
    Normalise Hydra ``member`` / ``dts:member``.

    APIs may omit the key, set it to JSON null, return one object, or a list.
    Using ``.get("member", [])`` alone breaks when the key exists with value null.
    """
    raw = data.get("member")
    if raw is None:
        raw = data.get("dts:member")
    if raw is None:
        return []
    if isinstance(raw, list):
        return raw
    return [raw]


def _passage_ref_from_nav_member(item: dict) -> str:
    """
    Passage key for the document endpoint from a navigation ``member`` entry.

    Implementations vary: ``ref`` / ``dts:ref`` (common in DTS examples) vs
    ``identifier`` on ``CitableUnit`` (e.g. DraCor).
    """
    for key in ("ref", "dts:ref", "identifier", "dts:identifier"):
        v = item.get(key)
        if v is None or v == "":
            continue
        if isinstance(v, str):
            s = v.strip()
            if s:
                return s
        else:
            return str(v)
    return ""


def _coerce_max_navigation_level(raw: Any) -> Optional[int]:
    if raw is None or raw == "":
        return None
    try:
        return int(raw)
    except (TypeError, ValueError):
        logger.warning("Invalid max_navigation_level %r; treating as unset", raw)
        return None


def _parse_dts_endpoint_configs(config: dict) -> list[dict[str, Any]]:
    """
    Normalise ``dts_endpoints`` to ``{"url", "max_navigation_level"}`` each.

    Entries may be plain URL strings or objects with ``url`` (or ``endpoint``) and
    optional per-endpoint ``max_navigation_level``. Plain strings use
    ``crawler.max_navigation_level`` as default when set.
    """
    global_default = _coerce_max_navigation_level(config.get("crawler", {}).get("max_navigation_level"))
    raw = config.get("dts_endpoints") or []
    out: list[dict[str, Any]] = []
    for item in raw:
        if isinstance(item, str):
            u = item.strip()
            if u:
                out.append({"url": u, "max_navigation_level": global_default})
        elif isinstance(item, dict):
            u = (item.get("url") or item.get("endpoint") or "").strip()
            if not u:
                logger.warning("Skipping dts_endpoints entry without url/endpoint: %s", item)
                continue
            if "max_navigation_level" in item:
                m = _coerce_max_navigation_level(item.get("max_navigation_level"))
            else:
                m = global_default
            out.append({"url": u, "max_navigation_level": m})
        else:
            logger.warning("Skipping invalid dts_endpoints entry: %s", item)
    return out


def load_config(path: str = "config.yaml") -> dict:
    with open(path) as f:
        return yaml.safe_load(f)


def strip_html(html: str) -> str:
    soup = BeautifulSoup(html, "lxml")
    return soup.get_text(separator=" ", strip=True)


def select_media_type(available_types: list[str]) -> Optional[str]:
    for mt in MEDIA_TYPE_PRIORITY:
        if mt in available_types:
            return mt
    if available_types:
        return available_types[0]
    return None


class HostSemaphore:
    def __init__(self, per_host_limit: int):
        self._limit = per_host_limit
        self._semaphores: dict[str, asyncio.Semaphore] = defaultdict(
            lambda: asyncio.Semaphore(self._limit)
        )

    def for_url(self, url: str) -> asyncio.Semaphore:
        from urllib.parse import urlparse
        host = urlparse(url).netloc
        return self._semaphores[host]


class DTSCrawler:
    def __init__(self, config: dict, full_crawl: bool = False):
        self.config = config
        self.full_crawl = full_crawl
        self.db_path = config.get("database", {}).get("path", "/data/crawl_state.db")
        self.solr_url = os.environ.get("SOLR_URL", config.get("solr", {}).get("url", "http://solr:8983/solr"))
        self.solr_core = config.get("solr", {}).get("core", "dts")
        self.batch_size = config.get("solr", {}).get("batch_size", 50)
        self.per_host_concurrency = config.get("crawler", {}).get("per_host_concurrency", 5)
        self.request_timeout = config.get("crawler", {}).get("request_timeout", 30)
        self.retry_attempts = config.get("crawler", {}).get("retry_attempts", 3)
        self.retry_delay = config.get("crawler", {}).get("retry_delay", 2)
        self.endpoint_configs = _parse_dts_endpoint_configs(config)
        self._host_sems = HostSemaphore(self.per_host_concurrency)
        self._conn: Optional[sqlite3.Connection] = None

    def _solr_client(self) -> SolrClient:
        return SolrClient(
            self.solr_url,
            self.solr_core,
            request_timeout=float(self.request_timeout),
            max_retries=self.retry_attempts,
            retry_delay=float(self.retry_delay),
        )

    def db(self) -> sqlite3.Connection:
        if self._conn is None:
            self._conn = get_connection(self.db_path)
        return self._conn

    async def _fetch(
        self,
        session: aiohttp.ClientSession,
        url: str,
        params: Optional[dict] = None,
        headers: Optional[dict] = None,
        etag: Optional[str] = None,
        last_modified: Optional[str] = None,
    ) -> tuple[Optional[str], int, dict]:
        req_headers = dict(headers or {})
        if etag:
            req_headers["If-None-Match"] = etag
        if last_modified:
            req_headers["If-Modified-Since"] = last_modified

        sem = self._host_sems.for_url(url)
        for attempt in range(self.retry_attempts):
            req_url = _url_with_query(url, params)
            try:
                async with sem:
                    async with session.get(
                        url,
                        params=params,
                        headers=req_headers,
                        timeout=aiohttp.ClientTimeout(total=self.request_timeout),
                        allow_redirects=True,
                    ) as resp:
                        resp_headers = dict(resp.headers)
                        if resp.status == 304:
                            return None, 304, resp_headers
                        if resp.status == 200:
                            text = await resp.text()
                            return text, 200, resp_headers
                        logger.warning("HTTP %d for %s", resp.status, req_url)
                        return None, resp.status, {}
            except asyncio.TimeoutError:
                logger.warning("Timeout fetching %s (attempt %d)", req_url, attempt + 1)
            except aiohttp.ClientError as e:
                logger.warning("Client error fetching %s: %s (attempt %d)", req_url, e, attempt + 1)
            if attempt < self.retry_attempts - 1:
                await asyncio.sleep(self.retry_delay * (attempt + 1))
        return None, -1, {}

    async def _get_dts_client_info(self, endpoint: str, session: aiohttp.ClientSession) -> Optional[dict]:
        text, status, _ = await self._fetch(session, endpoint)
        if status == 200 and text:
            import json
            try:
                return json.loads(text)
            except Exception:
                pass
        return None

    async def _walk_collections(
        self,
        session: aiohttp.ClientSession,
        endpoint: str,
        collection_url: str,
        collection_id: Optional[str] = None,
    ) -> list[dict]:
        params = {}
        if collection_id:
            params["id"] = collection_id

        text, status, _ = await self._fetch(session, collection_url, params=params)
        if status != 200 or not text:
            return []

        import json
        try:
            data = json.loads(text)
        except Exception:
            return []

        documents = []
        member = _hydra_member_list(data)

        for item in member:
            if not isinstance(item, dict):
                continue
            item_type = item.get("@type", item.get("type", ""))
            item_id = item.get("@id", item.get("id", ""))
            if not item_id:
                continue

            if item_type in ("Resource", "dts:Resource"):
                meta = {
                    "id": item_id,
                    "title": item.get("title", item.get("dts:title", "")),
                    "author": _extract_meta(item, "creator"),
                    "language": _extract_meta(item, "language"),
                    "date": _extract_meta(item, "date"),
                    "dc_modified": _extract_meta(item, "modified"),
                    "endpoint": endpoint,
                    "nav_url": None,
                    "doc_url": None,
                }
                nav_ep = data.get("dts:navigation", {})
                doc_ep = data.get("dts:document", {})
                meta["nav_url"] = nav_ep if isinstance(nav_ep, str) else None
                meta["doc_url"] = doc_ep if isinstance(doc_ep, str) else None
                documents.append(meta)
            else:
                sub_docs = await self._walk_collections(
                    session, endpoint, collection_url, collection_id=item_id
                )
                documents.extend(sub_docs)

        if not member:
            item_type = data.get("@type", data.get("type", ""))
            item_id = data.get("@id", data.get("id", ""))
            if item_type in ("Resource", "dts:Resource") and item_id:
                meta = {
                    "id": item_id,
                    "title": data.get("title", data.get("dts:title", "")),
                    "author": _extract_meta(data, "creator"),
                    "language": _extract_meta(data, "language"),
                    "date": _extract_meta(data, "date"),
                    "dc_modified": _extract_meta(data, "modified"),
                    "endpoint": endpoint,
                    "nav_url": None,
                    "doc_url": None,
                }
                documents.append(meta)

        return documents

    async def _get_navigation_leaves(
        self,
        session: aiohttp.ClientSession,
        nav_url: str,
        document_id: str,
        max_navigation_level: Optional[int] = None,
    ) -> list[str]:
        params = _dts_resource_params(document_id, down="-1")
        nav_uri = _url_with_query(nav_url, params)
        logger.info("Navigation GET %s", nav_uri)
        text, status, _ = await self._fetch(session, nav_url, params=params)
        if status != 200 or not text:
            if status == 200 and not text:
                logger.info("Navigation empty response body: %s", nav_uri)
            return []

        import json
        try:
            data = json.loads(text)
        except Exception:
            return []

        refs = []
        member = _hydra_member_list(data)
        max_lvl = max_navigation_level
        for item in member:
            if not isinstance(item, dict):
                continue
            if max_lvl is not None:
                lvl = item.get("level")
                if lvl is not None:
                    try:
                        if int(lvl) > max_lvl:
                            continue
                    except (TypeError, ValueError):
                        pass
            ref = _passage_ref_from_nav_member(item)
            if ref:
                refs.append(ref)

        return refs

    async def _get_passage_content(
        self,
        session: aiohttp.ClientSession,
        doc_url: str,
        document_id: str,
        passage_ref: str,
        preferred_format: Optional[str] = None,
        etag: Optional[str] = None,
        last_modified_hdr: Optional[str] = None,
    ) -> tuple[Optional[str], Optional[str], Optional[str], Optional[str]]:
        formats_to_try = MEDIA_TYPE_PRIORITY
        if preferred_format and preferred_format in formats_to_try:
            formats_to_try = [preferred_format] + [f for f in formats_to_try if f != preferred_format]

        for fmt in formats_to_try:
            params = _dts_resource_params(
                document_id,
                ref=passage_ref,
                mediaType=fmt,
            )
            text, status, resp_headers = await self._fetch(
                session, doc_url, params=params,
                etag=etag, last_modified=last_modified_hdr,
            )
            if status == 304:
                return None, fmt, resp_headers.get("ETag"), resp_headers.get("Last-Modified")
            if status == 200 and text:
                new_etag = resp_headers.get("ETag")
                new_lm = resp_headers.get("Last-Modified")
                if fmt == "text/html":
                    text = strip_html(text)
                return text, fmt, new_etag, new_lm

        return None, None, None, None

    async def _process_document(
        self,
        session: aiohttp.ClientSession,
        solr: SolrClient,
        doc_meta: dict,
        check_updates: bool = False,
        max_navigation_level: Optional[int] = None,
    ) -> int:
        endpoint = doc_meta["endpoint"]
        doc_id = doc_meta["id"]
        title = doc_meta.get("title", "")
        author = doc_meta.get("author", "")
        language = doc_meta.get("language", "")
        date = doc_meta.get("date", "")
        dc_modified = doc_meta.get("dc_modified")

        db = self.db()

        if check_updates:
            stored_meta = get_document_meta(db, endpoint, doc_id)
            if stored_meta and stored_meta["dc_modified"] and dc_modified:
                if stored_meta["dc_modified"] == dc_modified:
                    logger.debug("Skipping unchanged document: %s", doc_id)
                    return 0

        with db:
            upsert_document_meta(db, endpoint, doc_id, dc_modified)

        nav_url = doc_meta.get("nav_url") or f"{endpoint.rstrip('/')}/navigation"
        doc_url = doc_meta.get("doc_url") or f"{endpoint.rstrip('/')}/document"

        refs = await self._get_navigation_leaves(
            session, nav_url, doc_id, max_navigation_level=max_navigation_level
        )
        if not refs:
            logger.warning("No navigation leaves for %s", doc_id)
            return 0

        logger.info("Document %s has %d passages", doc_id, len(refs))

        pending = []
        for ref in refs:
            existing = get_passage(db, endpoint, doc_id, ref) if check_updates else None
            if existing and existing["crawl_status"] == "indexed" and not self.full_crawl:
                continue
            pending.append((ref, existing))

        batch: list[dict] = []
        indexed = 0

        async def fetch_and_index(ref: str, existing_row: Any) -> None:
            nonlocal indexed
            etag = existing_row["etag"] if existing_row else None
            lm = existing_row["last_modified"] if existing_row else None
            preferred_fmt = existing_row["format"] if existing_row else None

            content, fmt, new_etag, new_lm = await self._get_passage_content(
                session, doc_url, doc_id, ref,
                preferred_format=preferred_fmt,
                etag=etag, last_modified_hdr=lm,
            )

            if content is None and fmt is not None:
                logger.debug("Not modified: %s ref=%s", doc_id, ref)
                return

            if content is None:
                logger.warning("No content for %s ref=%s", doc_id, ref)
                with db:
                    upsert_passage(db, endpoint, doc_id, ref, crawl_status="failed")
                return

            new_hash = md5_hash(content)
            existing_hash = existing_row["content_hash"] if existing_row else None

            if existing_hash and existing_hash == new_hash and not self.full_crawl:
                logger.debug("Content unchanged: %s ref=%s", doc_id, ref)
                return

            solr_doc = build_solr_doc(
                base_url=endpoint,
                document_id=doc_id,
                passage_ref=ref,
                passage_text=content,
                fmt=fmt,
                title=title,
                author=author,
                language=language,
                date=date,
            )
            batch.append(solr_doc)

            with db:
                upsert_passage(
                    db, endpoint, doc_id, ref,
                    fmt=fmt,
                    content_hash=new_hash,
                    crawl_status="indexed",
                    etag=new_etag,
                    last_modified=new_lm,
                )

            if len(batch) >= self.batch_size:
                n = await solr.index_batch(batch[:])
                indexed += n
                batch.clear()
                await solr.commit()

        tasks = [fetch_and_index(ref, existing) for ref, existing in pending]
        await asyncio.gather(*tasks, return_exceptions=True)

        if batch:
            n = await solr.index_batch(batch)
            indexed += n
            await solr.commit()

        return indexed

    async def run(self) -> None:
        init_db(self.db_path)
        check_updates = not self.full_crawl

        if self.full_crawl:
            logger.info("=== FULL CRAWL MODE ===")
            db = self.db()
            with db:
                db.execute("DELETE FROM passages")
                db.execute("DELETE FROM documents")

            async with self._solr_client() as solr:
                if not await solr.ping():
                    raise RuntimeError(
                        f"Solr not reachable at {self.solr_url} (core {self.solr_core}); "
                        "cannot run full crawl. Check the service is up and solr.url / SOLR_URL."
                    )
                await solr.delete_by_query("*:*")
        else:
            logger.info("=== UPDATE CHECK MODE ===")

        total_indexed = 0

        connector = aiohttp.TCPConnector(limit=100, ssl=False)
        async with aiohttp.ClientSession(connector=connector) as session:
            async with self._solr_client() as solr:
                if not await solr.ping():
                    raise RuntimeError(
                        f"Solr not reachable at {self.solr_url} (core {self.solr_core}); "
                        "aborting crawl. On the host use http://localhost:8983/solr in config; "
                        "in Compose keep `solr` running (docker compose up -d solr)."
                    )
                for ep_cfg in self.endpoint_configs:
                    endpoint = ep_cfg["url"]
                    nav_cap = ep_cfg["max_navigation_level"]
                    cap_msg = f"max_navigation_level={nav_cap}" if nav_cap is not None else "no navigation level cap"
                    logger.info("Processing endpoint: %s (%s)", endpoint, cap_msg)
                    try:
                        entry_data = await _fetch_json(session, endpoint)
                        if not entry_data:
                            logger.error("Could not fetch DTS entry for %s", endpoint)
                            continue

                        collection_url = _collection_url_from_entry(entry_data, endpoint)
                        logger.info("Collection endpoint for %s: %s", endpoint, collection_url)

                        docs = await self._walk_collections(session, endpoint, collection_url)
                        logger.info("Found %d documents at %s", len(docs), endpoint)

                        for doc_meta in docs:
                            try:
                                n = await self._process_document(
                                    session,
                                    solr,
                                    doc_meta,
                                    check_updates,
                                    max_navigation_level=nav_cap,
                                )
                                total_indexed += n
                                logger.info("Indexed %d passages from %s", n, doc_meta["id"])
                            except Exception as e:
                                logger.error("Error processing %s: %s", doc_meta["id"], e, exc_info=True)

                    except Exception as e:
                        logger.error("Error at endpoint %s: %s", endpoint, e, exc_info=True)

        logger.info("=== CRAWL COMPLETE: %d passages indexed ===", total_indexed)


def _dts_resource_params(document_id: str, **extra: Any) -> dict[str, Any]:
    """
    Query parameters for DTS navigation and document endpoints.

    DTS EntryPoint templates use ``resource`` (e.g. DraCor); some implementations
    expect ``id``. Sending both keeps one request compatible with both.
    """
    params: dict[str, Any] = {"resource": document_id, "id": document_id}
    params.update(extra)
    return params


def _strip_uri_template(url: str) -> str:
    """Strip RFC 6570-style template suffix (e.g. ``{?id,nav}``) for plain HTTP GETs."""
    if not url:
        return url
    brace = url.find("{")
    if brace != -1:
        return url[:brace].rstrip("/")
    return url.rstrip("/")


def _collection_url_from_entry(entry_data: dict, endpoint: str) -> str:
    """
    Resolve the collection API URL from a DTS EntryPoint.

    Implementations vary: some use ``dts:collections`` (object or IRI), others a compact
    ``collection`` / ``collections`` property (e.g. DraCor).
    """
    base = endpoint.rstrip("/")
    default = f"{base}/collections"

    def from_value(col_ep: Union[str, dict, list, None]) -> Optional[str]:
        if col_ep is None:
            return None
        if isinstance(col_ep, list) and col_ep:
            col_ep = col_ep[0]
        if isinstance(col_ep, str) and col_ep.strip():
            return _strip_uri_template(col_ep.strip())
        if isinstance(col_ep, dict):
            cid = col_ep.get("@id") or col_ep.get("id")
            if cid:
                return _strip_uri_template(str(cid))
        return None

    for key in ("dts:collections", "collection", "collections", "dts:collection"):
        parsed = from_value(entry_data.get(key))
        if parsed:
            return parsed

    return _strip_uri_template(default)


async def _fetch_json(session: aiohttp.ClientSession, url: str) -> Optional[dict]:
    import json
    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=30)) as resp:
            if resp.status == 200:
                text = await resp.text()
                return json.loads(text)
    except Exception as e:
        logger.error("Failed to fetch %s: %s", url, e)
    return None


def _extract_meta(data: dict, key: str) -> str:
    prefixes = ["dc:", "dct:", ""]
    for prefix in prefixes:
        val = data.get(f"{prefix}{key}", "")
        if val:
            if isinstance(val, list):
                return val[0] if val else ""
            return str(val)
    return ""


def main():
    parser = argparse.ArgumentParser(description="DTS Crawler")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--full-crawl", action="store_true", help="Full crawl from scratch")
    group.add_argument("--check-updates", action="store_true", help="Check for updates only")
    args = parser.parse_args()

    config = load_config()
    crawler = DTSCrawler(config, full_crawl=args.full_crawl)
    asyncio.run(crawler.run())


if __name__ == "__main__":
    main()
