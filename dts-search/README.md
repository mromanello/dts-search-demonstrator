# DTS Full-Text Search

A Dockerised full-text search demonstrator over distributed **DTS (Distributed Text Services)** corpora.

## Architecture

| Service | Description |
|---------|-------------|
| `solr` | Apache Solr 9 with a custom `dts` core (full-text, highlighting, faceting) |
| `crawler` | Async Python crawler that indexes DTS API passages into Solr |
| `web` | FastAPI + plain HTML/JS/CSS search UI |

---

## Quick Start

### Prerequisites

- [Docker](https://docs.docker.com/get-docker/) and [Docker Compose](https://docs.docker.com/compose/install/)

### 1. Configure DTS endpoints

Edit `config.yaml` and add the DTS API base URLs you want to index:

```yaml
dts_endpoints:
  - https://dts.perseids.org/api/dts
  - https://dts.opengreekandlatin.org/api/dts
```

You can add as many DTS endpoints as needed. Each must conform to the [DTS specification](https://distributed-text-services.github.io/specifications/).

### 2. Start Solr and the Web UI

```bash
docker compose up solr web
```

Solr starts at http://localhost:8983 and the Web UI at http://localhost:8000.

Wait for Solr to be healthy before crawling (the `solr` service health check runs automatically).

### 3. Run a full crawl

```bash
docker compose run --rm crawler --full-crawl
```

This crawls all configured endpoints from scratch, clearing any existing data. Depending on corpus size, this may take a while.

### 4. Run an update check

```bash
docker compose run --rm crawler --check-updates
```

This runs a two-phase update check:
1. **Metadata phase** — checks `dc:modified` at the collection/document level and HTTP `ETag`/`Last-Modified` headers
2. **Content phase** — re-fetches and re-indexes only passages whose MD5 hash has changed

### 5. Open the Search UI

Visit http://localhost:8000 in your browser.

---

## Configuration Reference (`config.yaml`)

```yaml
dts_endpoints:
  - https://example.org/dts        # DTS API base URL

crawler:
  per_host_concurrency: 5          # Max simultaneous requests per host
  request_timeout: 30              # HTTP request timeout in seconds
  retry_attempts: 3                # Number of retries on failure
  retry_delay: 2                   # Base delay between retries (seconds)

solr:
  url: http://solr:8983/solr       # Solr base URL (use service name in Docker)
  core: dts                        # Solr core name
  batch_size: 50                   # Passages per Solr batch

database:
  path: /data/crawl_state.db       # SQLite state database path
```

---

## Crawl State

The crawler persists state in a SQLite database at `/data/crawl_state.db` (mounted from `./data/`). For each passage it stores:

- DTS endpoint, document ID, passage reference
- Format used (`text/plain`, `text/html`, `application/tei+xml`)
- MD5 content hash
- Crawl status (`pending`, `indexed`, `failed`)
- Last crawled timestamp
- HTTP `ETag` and `Last-Modified` for conditional requests

The crawler is **resumable**: if interrupted, it picks up from where it left off.

---

## Search Features

- **Full-text search** across all indexed passage text
- **Keyword highlighting** — matched terms are highlighted in results
- **Faceted filtering** by: source endpoint, language, format, date range
- **Live fetch** — click "⚡ Fetch live" on any result to re-retrieve the passage in real time from the source DTS API
- **Pagination** with results count

---

## API Endpoints

| Endpoint | Description |
|----------|-------------|
| `GET /` | Search UI |
| `GET /search` | Search Solr (JSON API) |
| `GET /fetch-live?uri=...` | Fetch a passage live from its source DTS API |
| `GET /health` | Health check |

### `/search` parameters

| Parameter | Description |
|-----------|-------------|
| `q` | Full-text query (default `*:*`) |
| `endpoint` | Filter by DTS endpoint URL |
| `language` | Filter by language code |
| `format` | Filter by media type |
| `date_from` | Date range filter start |
| `date_to` | Date range filter end |
| `page` | Page number (default 1) |
| `page_size` | Results per page (default 10, max 100) |

---

## Solr Admin UI

Solr's admin UI is available at http://localhost:8983/solr.

The `dts` core supports:
- Full-text search on `passage_text`
- Keyword highlighting
- Faceting on `dts_endpoint`, `language`, `format`, `date`
- Native XML indexing (TEI/XML is stored as-is)

---

## Indexed Fields

| Field | Description |
|-------|-------------|
| `id` | Full DTS URI (`{base_url}?resource={doc_id}&ref={ref}`) |
| `passage_text` | Text content |
| `format` | Media type used |
| `passage_length` | Character length |
| `dts_endpoint` | Source DTS base URL |
| `document_id` | DTS document identifier |
| `passage_ref` | Passage reference (e.g. `1.2.3`) |
| `title` | Document title |
| `author` | Author |
| `language` | Language code |
| `date` | Date |
| `last_crawled` | ISO timestamp of last successful crawl |

---

## Stopping

```bash
docker compose down          # Stop services, keep data
docker compose down -v       # Stop services and remove all volumes (destroys Solr index)
```
