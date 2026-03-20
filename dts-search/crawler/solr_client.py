"""Solr client for indexing DTS passages."""

import logging
from datetime import datetime, timezone
from typing import Any, Optional
import aiohttp

logger = logging.getLogger(__name__)


class SolrClient:
    def __init__(self, solr_url: str, core: str = "dts"):
        self.base_url = f"{solr_url}/{core}"
        self.update_url = f"{self.base_url}/update/json/docs"
        self.query_url = f"{self.base_url}/select"
        self._session: Optional[aiohttp.ClientSession] = None

    async def __aenter__(self):
        self._session = aiohttp.ClientSession()
        return self

    async def __aexit__(self, *args):
        if self._session:
            await self._session.close()

    async def index_passage(self, doc: dict[str, Any]) -> bool:
        if not self._session:
            raise RuntimeError("SolrClient must be used as context manager")
        try:
            async with self._session.post(
                self.update_url,
                json=doc,
                params={"commit": "false"},
            ) as resp:
                if resp.status == 200:
                    return True
                text = await resp.text()
                logger.error("Solr index error %d: %s", resp.status, text[:200])
                return False
        except Exception as e:
            logger.error("Solr index exception: %s", e)
            return False

    async def index_batch(self, docs: list[dict[str, Any]]) -> int:
        if not self._session:
            raise RuntimeError("SolrClient must be used as context manager")
        if not docs:
            return 0
        try:
            async with self._session.post(
                f"{self.base_url}/update/json/docs",
                json=docs,
                params={"commit": "false"},
            ) as resp:
                if resp.status == 200:
                    return len(docs)
                text = await resp.text()
                logger.error("Solr batch error %d: %s", resp.status, text[:200])
                return 0
        except Exception as e:
            logger.error("Solr batch exception: %s", e)
            return 0

    async def commit(self) -> bool:
        if not self._session:
            raise RuntimeError("SolrClient must be used as context manager")
        try:
            async with self._session.get(
                f"{self.base_url}/update",
                params={"commit": "true"},
            ) as resp:
                return resp.status == 200
        except Exception as e:
            logger.error("Solr commit exception: %s", e)
            return False

    async def delete_by_query(self, query: str) -> bool:
        if not self._session:
            raise RuntimeError("SolrClient must be used as context manager")
        try:
            payload = {"delete": {"query": query}}
            async with self._session.post(
                f"{self.base_url}/update",
                json=payload,
                params={"commit": "true"},
            ) as resp:
                return resp.status == 200
        except Exception as e:
            logger.error("Solr delete exception: %s", e)
            return False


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
) -> dict[str, Any]:
    passage_id = f"{base_url}?resource={document_id}&ref={passage_ref}"
    return {
        "id": passage_id,
        "passage_text": passage_text,
        "format": fmt,
        "passage_length": len(passage_text),
        "dts_endpoint": base_url,
        "document_id": document_id,
        "passage_ref": passage_ref,
        "title": title,
        "author": author,
        "language": language,
        "date": date,
        "last_crawled": datetime.now(timezone.utc).isoformat() + "Z",
    }
