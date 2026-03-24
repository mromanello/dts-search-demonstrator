"""
DTS Search Web UI — FastAPI backend
"""

import logging
import os
from typing import Any, Optional
from urllib.parse import urljoin, quote

import aiohttp
import httpx
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("web")

SOLR_URL = os.environ.get("SOLR_URL", "http://solr:8983/solr")
SOLR_CORE = os.environ.get("SOLR_CORE", "dts")
SOLR_SELECT = f"{SOLR_URL}/{SOLR_CORE}/select"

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
    return templates.TemplateResponse("index.html", {"request": request})


# ─── Search API ──────────────────────────────────────────────────────────────

@app.get("/search")
async def search(
    q: str = Query(default="*:*", description="Full-text query"),
    endpoint: Optional[str] = Query(default=None, description="Filter by DTS endpoint"),
    language: Optional[str] = Query(default=None, description="Filter by language"),
    format: Optional[str] = Query(default=None, description="Filter by format"),
    date_from: Optional[str] = Query(default=None, description="Filter date from"),
    date_to: Optional[str] = Query(default=None, description="Filter date to"),
    page: int = Query(default=1, ge=1, description="Page number (1-indexed)"),
    page_size: int = Query(default=10, ge=1, le=100),
) -> JSONResponse:
    fq = []
    if endpoint:
        fq.append(f'dts_endpoint:"{_escape_solr(endpoint)}"')
    if language:
        fq.append(f'language:"{_escape_solr(language)}"')
    if format:
        fq.append(f'format:"{_escape_solr(format)}"')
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
        "facet.field": ["dts_endpoint", "language", "format", "date"],
        "facet.mincount": 1,
        "facet.limit": 50,
        "fl": "id,passage_text,format,passage_length,dts_endpoint,document_id,passage_ref,title,author,language,date,last_crawled",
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
        results.append({
            **doc,
            "highlights": highlights,
        })

    facets: dict[str, list] = {}
    for field, values in facet_counts.items():
        pairs = []
        it = iter(values)
        for val, count in zip(it, it):
            pairs.append({"value": val, "count": count})
        facets[field] = pairs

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

    raise HTTPException(status_code=502, detail="Could not fetch passage from source DTS API")


# ─── Helpers ─────────────────────────────────────────────────────────────────

def _escape_solr(val: str) -> str:
    specials = r'\+-&&||!(){}[]^"~*?:/  '
    for ch in specials:
        val = val.replace(ch, f"\\{ch}")
    return val
