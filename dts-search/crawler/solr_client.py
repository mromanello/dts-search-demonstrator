"""Solr client for indexing DTS passages."""

import asyncio
import logging
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Optional, TypeVar
from urllib.parse import urlencode

import aiohttp

logger = logging.getLogger(__name__)

T = TypeVar("T")

# Solr returns these while a core is loading or the node is temporarily overloaded.
_TRANSIENT_HTTP_STATUSES = frozenset({502, 503, 504})


class SolrTransientHttpError(Exception):
    """Retryable HTTP response from Solr (e.g. ``SolrCore is loading`` → 503)."""


class SolrClient:
    def __init__(
        self,
        solr_url: str,
        core: str = "dts",
        *,
        request_timeout: float = 60.0,
        max_retries: int = 5,
        retry_delay: float = 2.0,
    ):
        self.solr_url_base = solr_url.rstrip("/")
        self.core = core
        self.base_url = f"{self.solr_url_base}/{core}"
        self.update_url = f"{self.base_url}/update/json/docs"
        self.query_url = f"{self.base_url}/select"
        self._session: Optional[aiohttp.ClientSession] = None
        self._timeout = aiohttp.ClientTimeout(total=request_timeout)
        self.max_retries = max(1, int(max_retries))
        self.retry_delay = float(retry_delay)

    def _host_hint(self) -> str:
        if "://solr:" in self.solr_url_base or self.solr_url_base.startswith("http://solr"):
            return (
                " The hostname 'solr' only resolves inside the Compose network. "
                "If the crawler runs on your machine, set solr.url to http://localhost:8983/solr "
                "or SOLR_URL accordingly. Keep `docker compose up -d solr` running while crawling."
            )
        return ""

    async def __aenter__(self):
        self._session = aiohttp.ClientSession(timeout=self._timeout)
        return self

    async def __aexit__(self, *args):
        if self._session:
            await self._session.close()

    async def _sleep_backoff(self, attempt: int, op_name: str = "") -> None:
        delay = self.retry_delay * (attempt + 1)
        if delay <= 0:
            return
        suffix = f" ({op_name})" if op_name else ""
        logger.info("Waiting %.1fs before Solr retry%s", delay, suffix)
        await asyncio.sleep(delay)

    async def _with_retries(
        self,
        op_name: str,
        fn: Callable[[], Awaitable[T]],
    ) -> T:
        last_exc: Optional[BaseException] = None
        for attempt in range(self.max_retries):
            try:
                return await fn()
            except (
                SolrTransientHttpError,
                aiohttp.ClientError,
                asyncio.TimeoutError,
                OSError,
            ) as e:
                last_exc = e
                logger.warning(
                    "Solr %s: attempt %d/%d failed: %s",
                    op_name,
                    attempt + 1,
                    self.max_retries,
                    e,
                )
                if attempt < self.max_retries - 1:
                    await self._sleep_backoff(attempt, op_name)
        assert last_exc is not None
        logger.error(
            "Solr %s: giving up after %d attempts (%s).%s",
            op_name,
            self.max_retries,
            last_exc,
            self._host_hint(),
        )
        raise last_exc

    async def ping(self) -> bool:
        """Return True if ``/admin/ping`` responds HTTP 200 (with retries on connection errors)."""
        if not self._session:
            raise RuntimeError("SolrClient must be used as context manager")

        for attempt in range(self.max_retries):
            try:
                async with self._session.get(
                    f"{self.base_url}/admin/ping",
                ) as resp:
                    if resp.status == 200:
                        return True
                    body = await resp.text()
                    if resp.status in _TRANSIENT_HTTP_STATUSES:
                        raise SolrTransientHttpError(
                            f"ping HTTP {resp.status}: {(body or '')[:200]}"
                        )
                    logger.warning(
                        "Solr ping HTTP %s: %s",
                        resp.status,
                        (body or "")[:200],
                    )
            except (SolrTransientHttpError, aiohttp.ClientError, asyncio.TimeoutError, OSError) as e:
                logger.warning(
                    "Solr ping: attempt %d/%d failed: %s",
                    attempt + 1,
                    self.max_retries,
                    e,
                )
            if attempt < self.max_retries - 1:
                await self._sleep_backoff(attempt, "ping")

        logger.error(
            "Solr ping failed for %s / core %s.%s",
            self.solr_url_base,
            self.core,
            self._host_hint(),
        )
        return False

    async def index_passage(self, doc: dict[str, Any]) -> bool:
        if not self._session:
            raise RuntimeError("SolrClient must be used as context manager")

        async def _post() -> bool:
            async with self._session.post(
                self.update_url,
                json=doc,
                params={"commit": "false"},
            ) as resp:
                if resp.status == 200:
                    return True
                text = await resp.text()
                if resp.status in _TRANSIENT_HTTP_STATUSES:
                    raise SolrTransientHttpError(f"HTTP {resp.status}: {text[:300]}")
                logger.error("Solr index error %d: %s", resp.status, text[:200])
                return False

        try:
            return await self._with_retries("index_passage", _post)
        except (SolrTransientHttpError, aiohttp.ClientError, asyncio.TimeoutError, OSError):
            return False

    async def index_batch(self, docs: list[dict[str, Any]]) -> int:
        if not self._session:
            raise RuntimeError("SolrClient must be used as context manager")
        if not docs:
            return 0

        async def _post() -> int:
            async with self._session.post(
                f"{self.base_url}/update/json/docs",
                json=docs,
                params={"commit": "false"},
            ) as resp:
                if resp.status == 200:
                    return len(docs)
                text = await resp.text()
                if resp.status in _TRANSIENT_HTTP_STATUSES:
                    raise SolrTransientHttpError(f"HTTP {resp.status}: {text[:300]}")
                logger.error("Solr batch error %d: %s", resp.status, text[:200])
                return 0

        try:
            return await self._with_retries("index_batch", _post)
        except (SolrTransientHttpError, aiohttp.ClientError, asyncio.TimeoutError, OSError):
            return 0

    async def commit(self) -> bool:
        if not self._session:
            raise RuntimeError("SolrClient must be used as context manager")

        async def _get() -> bool:
            async with self._session.get(
                f"{self.base_url}/update",
                params={"commit": "true"},
            ) as resp:
                if resp.status == 200:
                    return True
                body = await resp.text()
                if resp.status in _TRANSIENT_HTTP_STATUSES:
                    raise SolrTransientHttpError(f"HTTP {resp.status}: {body[:300]}")
                return False

        try:
            return await self._with_retries("commit", _get)
        except (SolrTransientHttpError, aiohttp.ClientError, asyncio.TimeoutError, OSError):
            return False

    async def delete_by_query(self, query: str) -> bool:
        if not self._session:
            raise RuntimeError("SolrClient must be used as context manager")

        async def _post() -> bool:
            payload = {"delete": {"query": query}}
            async with self._session.post(
                f"{self.base_url}/update",
                json=payload,
                params={"commit": "true"},
            ) as resp:
                if resp.status == 200:
                    return True
                body = await resp.text()
                if resp.status in _TRANSIENT_HTTP_STATUSES:
                    raise SolrTransientHttpError(f"HTTP {resp.status}: {body[:300]}")
                return False

        try:
            return await self._with_retries("delete_by_query", _post)
        except (SolrTransientHttpError, aiohttp.ClientError, asyncio.TimeoutError, OSError):
            return False


def document_passage_uri(base_url: str, document_id: str, passage_ref: str) -> str:
    """Build the DTS document endpoint URI for a passage."""
    root = base_url.rstrip("/")
    params: dict[str, str] = {"resource": document_id}
    if passage_ref:
        params["ref"] = passage_ref
    return f"{root}/document?{urlencode(params)}"


def build_solr_doc(
    base_url: str,
    document_id: str,
    passage_ref: str,
    passage_text: str,
    fmt: str,
    title: str = "",
    author: str = "",
    language: str = "",
    date: str = "",
    endpoint_name: str = "",
    collection_id: str = "",
    collection_title: str = "",
) -> dict[str, Any]:
    passage_id = document_passage_uri(base_url, document_id, passage_ref)
    return {
        "id": passage_id,
        "passage_text": passage_text,
        "format": fmt,
        "passage_length": len(passage_text),
        "dts_endpoint": base_url,
        "dts_endpoint_name": endpoint_name or base_url,
        "document_id": document_id,
        "collection_id": collection_id,
        "collection_title": collection_title,
        "passage_ref": passage_ref,
        "title": title,
        "author": author,
        "language": language,
        "date": date,
        "last_crawled": datetime.now(timezone.utc).isoformat() + "Z",
    }
