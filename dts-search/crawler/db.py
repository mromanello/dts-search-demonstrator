"""SQLite state database for crawl tracking."""

import sqlite3
import hashlib
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

logger = logging.getLogger(__name__)


def get_connection(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    return conn


def init_db(db_path: str) -> None:
    Path(db_path).parent.mkdir(parents=True, exist_ok=True)
    conn = get_connection(db_path)
    with conn:
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS passages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                dts_endpoint TEXT NOT NULL,
                document_id TEXT NOT NULL,
                passage_ref TEXT NOT NULL,
                format TEXT,
                content_hash TEXT,
                crawl_status TEXT DEFAULT 'pending',
                last_crawled TEXT,
                etag TEXT,
                last_modified TEXT,
                UNIQUE(dts_endpoint, document_id, passage_ref)
            );

            CREATE INDEX IF NOT EXISTS idx_passages_endpoint
                ON passages(dts_endpoint);
            CREATE INDEX IF NOT EXISTS idx_passages_status
                ON passages(crawl_status);
            CREATE INDEX IF NOT EXISTS idx_passages_doc
                ON passages(dts_endpoint, document_id);

            CREATE TABLE IF NOT EXISTS documents (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                dts_endpoint TEXT NOT NULL,
                document_id TEXT NOT NULL,
                dc_modified TEXT,
                last_checked TEXT,
                UNIQUE(dts_endpoint, document_id)
            );
        """)
    conn.close()
    logger.info("Database initialized at %s", db_path)


def md5_hash(content: str) -> str:
    return hashlib.md5(content.encode("utf-8")).hexdigest()


def upsert_passage(
    conn: sqlite3.Connection,
    dts_endpoint: str,
    document_id: str,
    passage_ref: str,
    fmt: Optional[str] = None,
    content_hash: Optional[str] = None,
    crawl_status: str = "pending",
    etag: Optional[str] = None,
    last_modified: Optional[str] = None,
) -> None:
    now = datetime.now(timezone.utc).isoformat()
    conn.execute(
        """
        INSERT INTO passages (dts_endpoint, document_id, passage_ref, format,
            content_hash, crawl_status, last_crawled, etag, last_modified)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(dts_endpoint, document_id, passage_ref) DO UPDATE SET
            format = COALESCE(excluded.format, format),
            content_hash = COALESCE(excluded.content_hash, content_hash),
            crawl_status = excluded.crawl_status,
            last_crawled = CASE WHEN excluded.crawl_status = 'indexed'
                THEN excluded.last_crawled ELSE last_crawled END,
            etag = COALESCE(excluded.etag, etag),
            last_modified = COALESCE(excluded.last_modified, last_modified)
        """,
        (dts_endpoint, document_id, passage_ref, fmt, content_hash,
         crawl_status, now, etag, last_modified),
    )


def get_passage(
    conn: sqlite3.Connection,
    dts_endpoint: str,
    document_id: str,
    passage_ref: str,
) -> Optional[sqlite3.Row]:
    row = conn.execute(
        "SELECT * FROM passages WHERE dts_endpoint=? AND document_id=? AND passage_ref=?",
        (dts_endpoint, document_id, passage_ref),
    ).fetchone()
    return row


def get_pending_passages(conn: sqlite3.Connection) -> list:
    rows = conn.execute(
        "SELECT * FROM passages WHERE crawl_status IN ('pending', 'changed')"
    ).fetchall()
    return rows


def upsert_document_meta(
    conn: sqlite3.Connection,
    dts_endpoint: str,
    document_id: str,
    dc_modified: Optional[str],
) -> None:
    now = datetime.now(timezone.utc).isoformat()
    conn.execute(
        """
        INSERT INTO documents (dts_endpoint, document_id, dc_modified, last_checked)
        VALUES (?, ?, ?, ?)
        ON CONFLICT(dts_endpoint, document_id) DO UPDATE SET
            dc_modified = excluded.dc_modified,
            last_checked = excluded.last_checked
        """,
        (dts_endpoint, document_id, dc_modified, now),
    )


def get_document_meta(
    conn: sqlite3.Connection,
    dts_endpoint: str,
    document_id: str,
) -> Optional[sqlite3.Row]:
    return conn.execute(
        "SELECT * FROM documents WHERE dts_endpoint=? AND document_id=?",
        (dts_endpoint, document_id),
    ).fetchone()
