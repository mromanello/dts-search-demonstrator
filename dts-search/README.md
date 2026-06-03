# DTS Full-Text Search

A Dockerised full-text search demonstrator over distributed **DTS (Distributed Text Services)** corpora.

## Architecture

| Service | Description |
|---------|-------------|
| `solr` | Apache Solr 9 with a custom `dts` core (full-text, highlighting, faceting); `restart: unless-stopped` |
| `crawler` | Async Python crawler that indexes DTS API passages into Solr (`--profile crawl`) |
| `web` | FastAPI + plain HTML/JS/CSS search UI; `restart: unless-stopped` |

---

## Quick Start

### Prerequisites

- [Docker](https://docs.docker.com/get-docker/) and [Docker Compose](https://docs.docker.com/compose/install/)

### 1. Configure DTS endpoints

Edit `config.yaml` and add the DTS API base URLs you want to index. Each entry may be a **plain URL string** or an **object** with `url` (or `endpoint`) and optional `max_navigation_level` (see [Configuration Reference](#configuration-reference-configyaml)):

```yaml
dts_endpoints:
  - https://dts.perseids.org/api/dts
  - url: https://dts.opengreekandlatin.org/api/dts
    max_navigation_level: 4
```

You can add as many DTS endpoints as needed. Each must conform to the [DTS specification](https://distributed-text-services.github.io/specifications/).

### 2. Start Solr and the Web UI

```bash
docker compose up -d solr web
```

Solr starts at http://localhost:8983 and the Web UI at http://localhost:8000.

`solr` and `web` are configured with **`restart: unless-stopped`**, so Docker brings them back after a crash or daemon restart. Use **detached mode** (`-d`) for long crawls so closing the terminal does not stop Solr.

Wait for Solr to be healthy before crawling (the `solr` service health check runs automatically). Check with `docker compose ps` or `curl -sf http://localhost:8983/solr/dts/admin/ping`.

### 3. Run a full crawl

```bash
docker compose --profile crawl run --rm crawler --full-crawl
```

This crawls all configured endpoints from scratch, clearing any existing data. Depending on corpus size, this may take a while.

### 4. Run an update check

```bash
docker compose --profile crawl run --rm crawler --check-updates
```

This runs a two-phase update check:
1. **Metadata phase** — checks `dc:modified` at the collection/document level and HTTP `ETag`/`Last-Modified` headers
2. **Content phase** — re-fetches and re-indexes only passages whose MD5 hash has changed

### 4b. Run a partial crawl (smoke test)

Index only a few documents per endpoint without wiping the existing Solr index:

```bash
docker compose --profile crawl run --rm crawler --partial-crawl --max-docs 5 --max-passages 100
```

You can omit `--max-docs` / `--max-passages` if `crawler.partial_max_docs` and `crawler.partial_max_passages` are set in `config.yaml` (defaults: 5 docs, 100 passages). Documents are **shuffled randomly** per endpoint before the caps are applied, so each run samples different resources. Useful when trying a new endpoint or testing the pipeline quickly.

### 5. Open the Search UI

Visit http://localhost:8000 in your browser.

---

## Configuration Reference (`config.yaml`)

```yaml
dts_endpoints:
  - https://example.org/dts         # Plain string: uses crawler.max_navigation_level default (if set)
  - url: https://other.example/dts   # Object form
    name: Other Corpus               # Display label in search facets (alias: label)
    max_navigation_level: 3          # Only index navigation members with level <= N (DraCor CitableUnit); omit to use crawler default
    collection-whitelist: hwgw       # Optional: only crawl matching collections (ids, titles, or URL slugs)
  - endpoint: https://alias.example/dts   # same as url

crawler:
  per_host_concurrency: 5          # Max simultaneous requests per host
  request_timeout: 30              # HTTP request timeout in seconds
  retry_attempts: 3                # Number of retries on failure
  retry_delay: 2                   # Base pause between retries (seconds); waits 2s, 4s, 6s, …
  partial_max_docs: 5            # Default document cap for --partial-crawl (override with --max-docs)
  partial_max_passages: 100      # Default passage cap per document (override with --max-passages)
  collection-whitelist: null     # Optional comma-separated list (global); per-endpoint override supported
  max_navigation_level: null       # Default cap for plain-string dts_endpoints; object entries omit key to inherit

solr:
  url: http://solr:8983/solr       # Inside Compose the hostname is `solr`. On the host use http://localhost:8983/solr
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
- **Faceted filtering** by: corpus, collection, language, format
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
| `endpoint` | Filter by endpoint name/label (from `config.yaml`) |
| `collection` | Filter by parent collection title |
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
- Faceting on `dts_endpoint_name`, `collection_title`, `language`, `format`, `date`
- Native XML indexing (TEI/XML is stored as-is)

---

## Indexed Fields

| Field | Description |
|-------|-------------|
| `id` | Document endpoint URI (`{base_url}/document?resource={doc_id}&ref={ref}`) |
| `passage_text` | Text content |
| `format` | Media type used |
| `passage_length` | Character length |
| `dts_endpoint` | Source DTS base URL |
| `dts_endpoint_name` | Configured endpoint label (for faceting) |
| `document_id` | DTS document identifier |
| `collection_id` | Parent collection `@id` from the collection API |
| `collection_title` | Parent collection title (faceting/filtering) |
| `passage_ref` | Passage reference (e.g. `1.2.3`) |
| `title` | Document title |
| `author` | Author |
| `language` | Language code |
| `date` | Date |
| `last_crawled` | ISO timestamp of last successful crawl |

---

## Solr in Docker

The `solr` service uses **`solr-precreate`** (see `docker-compose.yml`): it copies your configset into the data volume once, then starts Solr in the foreground. That avoids the old race where a fixed `sleep` plus `create_core` could hit Solr while the core was still loading (**503 / “SolrCore is loading”**), and it stays safe across **restarts** (if `/var/solr/data/dts` already exists, precreate skips the copy).

If Solr misbehaves after changing `schema.xml` / `solrconfig.xml`, recreate the core data:

```bash
docker compose down -v       # removes solr_data volume; next up rebuilds the dts core
docker compose up -d solr web
```

---

## Stopping

```bash
docker compose down          # Stop services, keep data
docker compose down -v       # Stop services and remove all volumes (destroys Solr index)
```
