"""
DTS Search Web UI — FastAPI backend
"""

import logging
import os
from typing import Any, Optional, Union
from urllib.parse import urljoin, quote

import aiohttp
import httpx
import yaml
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("web")

SOLR_URL = os.environ.get("SOLR_URL", "http://solr:8983/solr")
SOLR_CORE = os.environ.get("SOLR_CORE", "dts")
SOLR_SELECT = f"{SOLR_URL}/{SOLR_CORE}/select"
CONFIG_PATH = os.environ.get("CONFIG_PATH", "/app/config.yaml")

_endpoint_url_to_name: dict[str, str] = {}
_endpoint_name_to_url: dict[str, str] = {}


def _endpoint_name_from_entry(item: Union[str, dict], url: str) -> str:
    if isinstance(item, dict):
        for key in ("name", "label"):
            val = item.get(key)
            if val is not None and str(val).strip():
                return str(val).strip()
    return url


def _load_endpoint_labels(path: str) -> None:
    global _endpoint_url_to_name, _endpoint_name_to_url
    _endpoint_url_to_name = {}
    _endpoint_name_to_url = {}

    if not os.path.isfile(path):
        logger.warning("Config not found at %s; endpoint labels unavailable", path)
        return

    try:
        with open(path) as f:
            config = yaml.safe_load(f) or {}
    except OSError as e:
        logger.warning("Could not read config at %s: %s", path, e)
        return

    for item in config.get("dts_endpoints") or []:
        if isinstance(item, str):
            url = item.strip()
            if url:
                _endpoint_url_to_name[url] = url
        elif isinstance(item, dict):
            url = (item.get("url") or item.get("endpoint") or "").strip()
            if not url:
                continue
            name = _endpoint_name_from_entry(item, url)
            _endpoint_url_to_name[url] = name
            _endpoint_name_to_url[name] = url

    logger.info("Loaded %d endpoint label(s) from %s", len(_endpoint_url_to_name), path)


def _endpoint_label(url: str) -> str:
    return _endpoint_url_to_name.get(url, url)


def _resolve_endpoint_filter(value: str) -> str:
    if value in _endpoint_url_to_name:
        return value
    return _endpoint_name_to_url.get(value, value)


STATIC_DIR = os.path.join(os.path.dirname(__file__), "static")


def _static_version() -> str:
    path = os.path.join(STATIC_DIR, "app.js")
    try:
        return str(int(os.path.getmtime(path)))
    except OSError:
        return "0"


_load_endpoint_labels(CONFIG_PATH)

app = FastAPI(title="DTS Full-Text Search", version="1.0.0")
app.mount("/static", StaticFiles(directory="static"), name="static")
templates = Jinja2Templates(directory="templates")


# ─── Health ──────────────────────────────────────────────────────────────────

@app.get("/health")
async def health():
    return {"status": "ok"}


# ─── Main UI ─────────────────────────────────────────────────────────────────

@app.get("/", response_class=HTMLResponse)
async def index(request: Request):
    return templates.TemplateResponse(
        request,
        "index.html",
        {"static_version": _static_version()},
    )


# ─── Search API ──────────────────────────────────────────────────────────────

@app.get("/search")
async def search(
    q: str = Query(default="*:*", description="Full-text query"),
    endpoint: Optional[str] = Query(default=None, description="Filter by endpoint name/label"),
    collection: Optional[str] = Query(default=None, description="Filter by parent collection title"),
    language: Optional[str] = Query(default=None, description="Filter by language"),
    format: Optional[str] = Query(default=None, description="Filter by format"),
    date_from: Optional[str] = Query(default=None, description="Filter date from"),
    date_to: Optional[str] = Query(default=None, description="Filter date to"),
    page: int = Query(default=1, ge=1, description="Page number (1-indexed)"),
    page_size: int = Query(default=10, ge=1, le=100),
) -> JSONResponse:
    fq = []
    if endpoint:
        resolved_url = _resolve_endpoint_filter(endpoint)
        label = _endpoint_label(resolved_url) if resolved_url in _endpoint_url_to_name else endpoint
        fq.append(
            f'(dts_endpoint_name:"{_escape_solr_quoted(label)}" OR dts_endpoint:"{_escape_solr_quoted(resolved_url)}")'
        )
    if collection:
        fq.append(f'collection_title:"{_escape_solr_quoted(collection)}"')
    if language:
        fq.append(f'language:"{_escape_solr_quoted(language)}"')
    if format:
        fq.append(f'format:"{_escape_solr_quoted(format)}"')
    if date_from or date_to:
        df = date_from or "*"
        dt = date_to or "*"
        fq.append(f"date:[{df} TO {dt}]")

    start = (page - 1) * page_size
    params: dict[str, Any] = {
        "q": q if q else "*:*",
        "start": start,
        "rows": page_size,
        "hl": "true",
        "hl.fl": "passage_text",
        "hl.snippets": 3,
        "hl.fragsize": 200,
        "hl.method": "unified",
        "hl.tag.pre": "<em>",
        "hl.tag.post": "</em>",
        "facet": "true",
        "facet.field": ["dts_endpoint_name", "dts_endpoint", "collection_title", "language", "format", "date"],
        "facet.mincount": 1,
        "facet.limit": 50,
        "fl": "id,passage_text,format,passage_length,dts_endpoint,dts_endpoint_name,document_id,collection_id,collection_title,passage_ref,title,author,language,date,last_crawled",
        "wt": "json",
    }
    if fq:
        params["fq"] = fq

    async with httpx.AsyncClient(timeout=30.0) as client:
        try:
            resp = await client.get(SOLR_SELECT, params=params)
            resp.raise_for_status()
            data = resp.json()
        except httpx.HTTPError as e:
            raise HTTPException(status_code=502, detail=f"Solr error: {e}")

    response_body = data.get("response", {})
    highlighting = data.get("highlighting", {})
    facet_counts = data.get("facet_counts", {}).get("facet_fields", {})

    docs = response_body.get("docs", [])
    total = response_body.get("numFound", 0)

    results = []
    for doc in docs:
        doc_id = doc.get("id", "")
        highlights = highlighting.get(doc_id, {}).get("passage_text", [])
        endpoint_url = _solr_scalar(doc.get("dts_endpoint"))
        enriched = {
            **doc,
            "dts_endpoint": endpoint_url,
            "dts_endpoint_name": _solr_scalar(doc.get("dts_endpoint_name")) or _endpoint_label(endpoint_url),
            "title": _solr_scalar(doc.get("title")),
            "author": _solr_scalar(doc.get("author")),
            "language": _solr_scalar(doc.get("language")),
            "date": _solr_scalar(doc.get("date")),
            "collection_id": _solr_scalar(doc.get("collection_id")),
            "collection_title": _solr_scalar(doc.get("collection_title")),
            "highlights": highlights,
        }
        results.append(enriched)

    facets: dict[str, list] = {}
    facets["dts_endpoint"] = _build_endpoint_facets(facet_counts)
    collection_values = facet_counts.get("collection_title", [])
    if collection_values:
        facets["collection"] = sorted(
            _parse_facet_pairs(collection_values),
            key=_facet_display_label,
        )
    for field in ("language", "format", "date"):
        values = facet_counts.get(field, [])
        if values:
            facets[field] = _parse_facet_pairs(values)

    return JSONResponse({
        "total": total,
        "page": page,
        "page_size": page_size,
        "pages": max(1, (total + page_size - 1) // page_size),
        "results": results,
        "facets": facets,
    })


# ─── Live Fetch ──────────────────────────────────────────────────────────────

@app.get("/fetch-live")
async def fetch_live(uri: str = Query(..., description="Full DTS passage URI to fetch live")):
    """Fetch a passage live from its source DTS API."""
    from urllib.parse import urlparse, parse_qs

    parsed = urlparse(uri)
    qs = parse_qs(parsed.query)
    resource = qs.get("resource", [None])[0]
    ref = qs.get("ref", [None])[0]

    if not resource or not ref:
        raise HTTPException(status_code=400, detail="URI must contain resource and ref parameters")

    base_endpoint = f"{parsed.scheme}://{parsed.netloc}{parsed.path}"

    doc_url = base_endpoint
    if not doc_url.endswith("/document"):
        doc_url = base_endpoint.rstrip("/") + "/document"

    MEDIA_TYPE_PRIORITY = ["text/plain", "text/html", "application/tei+xml"]

    async with aiohttp.ClientSession() as session:
        for fmt in MEDIA_TYPE_PRIORITY:
            try:
                params = {
                    "resource": resource,
                    "id": resource,
                    "ref": ref,
                    "mediaType": fmt,
                }
                async with session.get(doc_url, params=params, timeout=aiohttp.ClientTimeout(total=30)) as resp:
                    if resp.status == 200:
                        content = await resp.text()
                        if fmt == "text/html":
                            from bs4 import BeautifulSoup
                            soup = BeautifulSoup(content, "lxml")
                            content = soup.get_text(separator=" ", strip=True)
                        return JSONResponse({
                            "content": content,
                            "format": fmt,
                            "uri": uri,
                            "document_id": resource,
                            "passage_ref": ref,
                            "endpoint": base_endpoint,
                        })
            except aiohttp.ClientError as e:
                logger.warning("Live fetch error with format %s: %s", fmt, e)
                continue

        try:
            params = {"resource": resource, "ref": ref}
            async with session.get(doc_url, params=params, timeout=aiohttp.ClientTimeout(total=30)) as resp:
                if resp.status == 200:
                    content = await resp.text()
                    fmt = resp.headers.get("Content-Type", "text/plain").split(";")[0].strip()
                    if fmt == "text/html":
                        from bs4 import BeautifulSoup
                        soup = BeautifulSoup(content, "lxml")
                        content = soup.get_text(separator=" ", strip=True)
                    return JSONResponse({
                        "content": content,
                        "format": fmt,
                        "uri": uri,
                        "document_id": resource,
                        "passage_ref": ref,
                        "endpoint": base_endpoint,
                    })
        except aiohttp.ClientError as e:
            logger.warning("Live fetch error without mediaType: %s", e)

    raise HTTPException(status_code=502, detail="Could not fetch passage from source DTS API")


# ─── Helpers ─────────────────────────────────────────────────────────────────

def _solr_scalar(val: Any) -> str:
    if val is None:
        return ""
    if isinstance(val, list):
        return str(val[0]) if val else ""
    return str(val)


def _build_endpoint_facets(facet_counts: dict[str, list]) -> list[dict[str, Any]]:
    name_pairs = _parse_facet_pairs(facet_counts.get("dts_endpoint_name", []))
    if name_pairs:
        return [
            {"value": item["value"], "label": item["value"], "count": item["count"]}
            for item in name_pairs
        ]

    url_pairs = _parse_facet_pairs(facet_counts.get("dts_endpoint", []))
    return [
        {
            "value": item["value"],
            "label": _endpoint_label(item["value"]),
            "count": item["count"],
        }
        for item in url_pairs
    ]


def _facet_display_label(item: dict[str, Any]) -> str:
    return (item.get("label") or item.get("value") or "").casefold()


def _parse_facet_pairs(values: list) -> list[dict[str, Any]]:
    pairs = []
    it = iter(values)
    for val, count in zip(it, it):
        if val in (None, ""):
            continue
        pairs.append({"value": val, "count": count})
    return pairs


def _escape_solr_quoted(val: str) -> str:
    """Escape a value used inside double quotes for exact string-field matches."""
    return val.replace("\\", "\\\\").replace('"', '\\"')
