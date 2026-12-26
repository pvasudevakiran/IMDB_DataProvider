# IMDb Data Provider

Production-ready Python project providing a **high-performance local API** over IMDb non-commercial datasets. Data is ingested nightly from [IMDb datasets](https://datasets.imdbws.com/) into a **SQL Server** database named **`IMDB`**, and served by a FastAPI layer with caching.

## Features

- **Single-container design**: One Docker image runs the FastAPI API and the nightly ingest scheduler; no host cron, systemd, or separate ingest container. The API keeps serving while ingestion runs.
- **Nightly ingestion**: Download only changed TSV.gz files (ETag/Last-Modified), stream-transform them and bulk-load with `bcp` into SQL Server staging tables, index, then **atomically swap** them live. Scheduled in-app at 22:00 Asia/Kolkata via APScheduler (FastAPI lifespan). Skipped automatically when no file changed since the last successful load.
- **SQL Server storage**: Database `IMDB`, page-compressed tables, **full-text title search** (primary, original and alternate titles; accent-insensitive), and an `ingest_runs` log table.
- **FastAPI**: Health, search, title details, credits, person, series episodes
- **Caching**: In-process TTL + LRU (cachetools); optional Redis; version-based invalidation after ingest; multi-worker safe (version watcher clears caches when dataset changes).
- **Movies & TV**: Supports `movie`, `tvseries`, `tvepisode`, and other title types

## System requirements

- Python 3.10+
- **SQL Server 2019+** (tested on SQL Server 2025 Express). The loaded data is ~10 GB page-compressed and a reload needs roughly twice that while old and new tables coexist, so Express editions before 2025 (10 GB cap) are too small; 2025 Express (50 GB cap) is fine.
- **Microsoft ODBC Driver 18** and **mssql-tools18** (`bcp`) on the machine running the app (both are installed in the Docker image)
- ~5 GB disk for the downloaded TSV.gz files, plus ~10 GB scratch space during ingest (`TMP_DIR`)

---

## Setup

### 1. Clone and create venv

```bash
cd IMDB_DataProvider
python -m venv .venv
# Windows
.venv\Scripts\activate
# Linux/macOS
source .venv/bin/activate
```

### 2. Install dependencies

```bash
pip install -r requirements.txt
# or editable install
pip install -e .
```

### 3. Create the database (once)

As `sa` (or another sysadmin), create the `IMDB` database and the `imdb_app` login the app uses:

```bash
sqlcmd -S <host>,1433 -U sa -C -i sql/00_create_database.sql -v IMDB_APP_PASSWORD="<strong password>"
```

The script is idempotent (re-running it resets the `imdb_app` password). It sets SIMPLE recovery, because the data can always be reloaded from IMDb. You don't create any tables: ingest creates and loads them.

### 4. Configuration

```bash
cp .env.example .env
# Set SQL_SERVER_HOST / SQL_SERVER_PASSWORD (and DATA_DIR, LOG_DIR, cache sizes, etc. if needed)
```

### 5. Run ingest (first time)

Download datasets and load SQL Server (idempotent; only downloads changed files):

```bash
python -m imdb_service.ingest          # skips the load if nothing changed since the last successful one
python -m imdb_service.ingest --force  # reload anyway, and skip the row-count sanity check
python -m imdb_service.ingest --search-only     # only sync the full-text search table with the loaded data
python -m imdb_service.ingest --rebuild-search  # rebuild the search table now (takes ~3 hours)
```

This will:

- Download `.tsv.gz` files from IMDb into `DOWNLOAD_DIR` (`manifest.json` keeps their ETag/Last-Modified)
- For each file: convert IMDb's `\N` nulls, validate numbers and add lower-cased search columns, write a load file to `TMP_DIR`, and `bcp` it into a `stage.*` table
- Build `stage.title_details` (basics + ratings), then add page-compressed primary keys and indexes
- Refuse to continue if any table shrank by more than 10% against the live one (protects against a truncated download)
- Swap `stage.*` → `dbo.*` in a single transaction, then write `dataset_version.json` so API workers clear their caches
- Record the run in `dbo.ingest_runs`
- Sync the full-text search table with the new titles (deletes and inserts only what changed; full-text change tracking re-indexes those rows in the background). Every `SEARCH_REBUILD_DAYS` (default 7) the search table is instead **rebuilt** into the spare slot so its ranking order follows current votes; see [Search](#search)

On the homelab (SQL Server 2025 Express, HDD) a full load of ~230M rows takes about 50 minutes, plus about 15 minutes for the search sync.

**Search rebuilds (first run, then weekly):** the new search table is filled in ~20 minutes, then its full-text index is populated: ~49M titles at ~5k/s, so **about 3 hours**. Ingest waits for that (holding the ingest lock) and then switches the API over; until then the previous search table keeps serving. On the very first run there is no previous table, so `/search` falls back to a substring scan, which is correct but slow. Check progress in the ingest log or with:

```sql
SELECT * FROM IMDB.dbo.search_state;  -- active_slot, built_at, building_slot
SELECT OBJECTPROPERTYEX(OBJECT_ID('IMDB.dbo.title_search_a'), 'TableFulltextPopulateStatus') AS status,  -- 1 = populating
       OBJECTPROPERTYEX(OBJECT_ID('IMDB.dbo.title_search_a'), 'TableFulltextItemCount') AS indexed;
```

### 6. Run the API

**Recommended (multi-worker, in-app scheduler):**

```bash
uvicorn imdb_service.api:app --host 0.0.0.0 --port 8000 --workers 4
```

Single worker (scheduler still runs):

```bash
python -m imdb_service
# or
uvicorn imdb_service.api:app --host 0.0.0.0 --port 8000
```

- Docs: http://localhost:8000/docs  
- Health: http://localhost:8000/health  

---

## Docker Compose deployment (recommended)

One service (`imdb-api`) runs the FastAPI API and the APScheduler-based nightly ingest. Data lives in SQL Server. On the homelab that is the `sql_server-kiran` container, which uses `network_mode: host` on port 1433, so Compose maps `host.docker.internal` to the host gateway.

### Exact Compose commands

```bash
# Once: create the IMDB database + imdb_app login (see "Create the database" above), then
echo "SQL_SERVER_PASSWORD=<imdb_app password>" >> .env && chmod 600 .env

# Create volume directories (container user is 1000:1000 by default)
sh docker/create-volume-dirs.sh && chown -R 1000:1000 /mnt/disk7/docker/imdb-data-import

# Build and start
docker compose up -d --build

# View logs (follow)
docker compose logs -f imdb-api
```

### Where data is stored

| Location | Container path | Purpose |
|-----------|----------------|---------|
| SQL Server database `IMDB` | — | All IMDb tables (`dbo.*`), staging tables during ingest (`stage.*`), `dbo.ingest_runs` |
| `/mnt/disk7/docker/imdb-data-import/downloads` | `/app/data/downloads` | Downloaded `*.tsv.gz` files and `manifest.json` (etag/last-modified) |
| `/mnt/disk7/docker/imdb-data-import/tmp` | `/app/data/tmp` | Scratch: transformed load files for `bcp`, each deleted once its table is loaded |
| `/mnt/disk7/docker/imdb-data-import/meta` | `/app/data` | `dataset_version.json`, `ingest.lock` (survive restarts) |
| `/mnt/disk7/docker/imdb-data-import/logs` | `/app/logs` | Daily ingest logs |

### Tables in `IMDB`

| Table / view | Source | Key / indexes |
|--------------|--------|---------------|
| `dbo.title_details` | `title.basics` + `title.ratings` (+ lower-cased `*_lc` and search-normalized `*_norm` titles) | PK `tconst`; `IX_title_details_search (titleType, startYear) INCLUDE (lower-cased titles, numVotes)` |
| `dbo.title_principals` | `title.principals` | PK `(tconst, ordering)` |
| `dbo.title_crew` | `title.crew` | PK `tconst` |
| `dbo.title_episode` | `title.episode` | PK `tconst`; `IX_title_episode_parent (parentTconst, seasonNumber, episodeNumber)` |
| `dbo.name_basics` | `name.basics` | PK `nconst` |
| `dbo.title_akas` | `title.akas` (+ `title_lc`, `title_norm`) | PK `(titleId, ordering)` |
| `dbo.title_search_a`, `dbo.title_search_b` | distinct normalized titles per `tconst` (primary, original, alternate) | PK `id` = full-text key encoding rank, type and aka flag; `UX_title_search_<slot> (tconst, doc_hash)`; **full-text index** on `doc` (catalog `imdb_ft`, neutral language, no stoplist, accent-insensitive, change tracking AUTO). Two slots: one active, the other used for rebuilds. Not swapped through `stage` |
| `dbo.search_state` | which search slot is active, when it was built, rebuild in progress | single row |
| `dbo.title_basics`, `dbo.title_ratings` | views over `title_details` | raw IMDb shapes |
| `dbo.ingest_runs` | ingest log | status, row counts, source ETags per run |

List columns (`genres`, `directors`, `writers`, `primaryProfession`, `knownForTitles`) are stored as IMDb's comma-separated strings; the API returns them as JSON arrays.

### Why the ingest is staged and swapped

- **Downloads** are kept so incremental ingest only fetches changed files.
- **Staging**: every table is loaded into the `stage` schema and fully indexed before anything live changes. The swap is a single transaction of `ALTER SCHEMA ... TRANSFER` statements, a metadata-only operation that completes in under a second. If ingest fails at any step before that, `dbo` is untouched and the API keeps serving the previous data.
- **Space**: during a reload the old and new tables coexist, so the database needs about twice the size of the loaded data. The data file keeps that free space for the next night, so don't shrink it.

### Environment variables (Compose)

Compose passes (and you can override in `.env` or override file):

- `SQL_SERVER_HOST` (default `host.docker.internal`), `SQL_SERVER_PORT` (`1433`), `SQL_SERVER_DATABASE` (`IMDB`), `SQL_SERVER_USER` (`imdb_app`), **`SQL_SERVER_PASSWORD` (required, from `.env`)**
- `DATA_DIR=/app/data`
- `DOWNLOAD_DIR=/app/data/downloads`
- `TMP_DIR=/app/data/tmp`
- `META_DIR=/app/data` (version file, lock)
- `LOG_DIR=/app/logs`
- `UPDATE_TIME=22:00`
- `TZ=Asia/Kolkata`
- `ENABLE_AKAS=true` (or `false`)
- **Uvicorn workers**: Default is 4 (set in Dockerfile CMD). To change, override `command` in Compose, e.g. `command: ["uvicorn", "imdb_service.api:app", "--host", "0.0.0.0", "--port", "11100", "--workers", "2"]`.

Optional app settings: `SQL_POOL_SIZE` (idle connections kept per worker, default 8), `SQL_QUERY_TIMEOUT` (seconds, default 30), `SQL_SERVER_TRUST_CERT` (default `true`, for SQL Server's self-signed certificate), `BCP_BATCH_SIZE`.

### Permissions and ownership

- The image runs as user **1000:1000** (non-root). Ensure the host volume directories are writable by that user:
  - `chown -R 1000:1000 /mnt/disk7/docker/imdb-data-import`
- Or set `PUID` and `PGID` in `.env` and use `user: "${PUID}:${PGID}"` in Compose so the container user matches your host user.

### Healthcheck and port

- The service exposes port **11100** (override the host port with `PORT` in `.env`).
- Compose configures a **healthcheck** against `GET /health` (interval 30s, 3 retries). Use `docker compose ps` to see health status. `/health` reports `database: ok|unavailable` and `data_loaded`.

### First run and manual ingest

Until the first ingest completes, the tables don't exist, and data endpoints return 503 (`/health` shows `data_loaded: false`). To populate immediately instead of waiting for 22:00:

```bash
docker compose exec imdb-api python -m imdb_service.ingest
```

Load history:

```sql
SELECT TOP 10 id, build_id, started_at, finished_at, status, row_counts, error FROM IMDB.dbo.ingest_runs ORDER BY id DESC;
```

### Optional: local dev override

`docker-compose.override.yml` is applied automatically when you run `docker compose up`. It can reduce workers, change the port, or mount source for live edits (see comments in the override file).

---

## In-app scheduling (APScheduler in FastAPI lifespan)

Nightly ingest is **scheduled inside the application**, not via host cron or systemd.

- **APScheduler** (AsyncIOScheduler) is started and stopped from FastAPI lifespan (startup/shutdown).
- **Timezone**: Asia/Kolkata.
- **Schedule**: 22:00 (10:00 PM IST) daily via `CronTrigger`.
- **Misfire**: `coalesce=True`, `max_instances=1`, `misfire_grace_time=3600` (1 hour).
- The scheduled job starts `python -m imdb_service.ingest` as a **child process** (awaited from a thread pool via `run_in_executor`). The TSV transform is CPU-bound Python, so running it inside an API worker would stall that worker's requests.

No separate cron or systemd timer is required when running the API (or the Docker container).

---

## File locking (multi-worker safety)

When running with **multiple Uvicorn workers** (e.g. `--workers 4`), each worker process starts its own scheduler. To ensure only **one** worker runs ingest at a time:

- **Lock file**: `{META_DIR}/ingest.lock` (e.g. `data/ingest.lock`).
- **Mechanism**: `filelock` library (cross-process, works across Uvicorn workers in the same container).
- **Acquisition**: **Non-blocking**. If the lock is held, the job logs *"ingest skipped: another ingest holds the lock (PID=…)"* and returns; it does not wait.
- **No stale locks**: it is an OS lock (`flock`) on the file, which the kernel releases when the holding process exits or crashes, so the lock file staying behind (with an old timestamp) is normal. Never delete it to "take over": that lets a second ingest start next to the first.
- **Hung ingest**: the scheduler kills a nightly ingest still running after `INGEST_TIMEOUT_HOURS` (default 16); SQL Server rolls back its open statement and the lock is free for the next night.

Only the worker that acquires the lock runs the full ingest; others skip. All workers continue to serve API requests.

---

## Safe multi-worker mode: cache invalidation and dataset versioning

With multiple workers, each process has its own **in-process caches**. When one worker completes ingest and updates the dataset, other workers must invalidate their caches and use the new data.

- **Dataset version file**: After a successful ingest and **atomic** swap of the SQL Server tables, the ingest process writes `{META_DIR}/dataset_version.json` with:
  - `version_id`: monotonically increasing integer
  - `build_id`: ingest run id (timestamp, e.g. `20261204_003709`; also in `dbo.ingest_runs`)
  - `timestamp`: ISO build time
  - `source`: etag/last-modified metadata for the downloaded files

- **Version watcher** (per worker):
  - Each worker runs a lightweight background task that **polls** `dataset_version.json` every `VERSION_POLL_INTERVAL` seconds (default 15).
  - When the file’s content/mtime indicates a **version change**, the worker:
    - Clears its local caches
    - Logs: *"worker PID=… detected version change; caches cleared; views reloaded"*

- **Order of operations**: Ingest loads and indexes `stage.*`, swaps it into `dbo` in one transaction, then writes `dataset_version.json` **last**. Queries see the new data as soon as the swap commits; the version file then clears stale cache entries.

**Limitation**: Cache invalidation is driven by polling. After an ingest completes, other workers may continue serving from their cache for up to **VERSION_POLL_INTERVAL** seconds (e.g. 15s) until they detect the version change. This is acceptable for a home server.

---

## Optional: manual ingest and legacy cron/systemd

You can still run ingest manually (e.g. to backfill before first schedule):

```bash
python -m imdb_service.ingest
```

This uses the same file lock: if another process (or the scheduler) holds the lock, the CLI run will skip. The CLI exits non-zero if the ingest failed. For **host-based scheduling** (without using the in-app scheduler), see `examples/cron/` and `examples/systemd/` for legacy cron and systemd timer examples.

---

## Example API calls (curl)

The full API reference (every endpoint and parameter, response fields, ranking, status codes, caching) is the Postman collection [postman/IMDb_Data_Provider.postman_collection.json](postman/IMDb_Data_Provider.postman_collection.json): import it into Postman and set `baseUrl`. The running service also serves generated OpenAPI docs at `/docs`, `/redoc` and `/openapi.json`.

**Health**

```bash
curl -s http://localhost:8000/health
```

**Search**

```bash
curl -s "http://localhost:8000/search?q=inception&type=movie&limit=5"
curl -s "http://localhost:8000/search?q=breaking+bad&type=tvseries&limit=10"
```

**Title by id**

```bash
curl -s "http://localhost:8000/title/tt1375666"
curl -s "http://localhost:8000/title/tt0903747?include_episodes=true"
```

**Full title details** (basics, rating, named directors/writers, cast and crew, alternate titles, series/season info; works for any title type)

```bash
curl -s "http://localhost:8000/title/tt1375666/details"
```

**Credits**

```bash
curl -s "http://localhost:8000/title/tt1375666/credits?limit=20"
curl -s "http://localhost:8000/title/tt1375666/credits?category=director"
```

**Person**

```bash
curl -s "http://localhost:8000/person/nm0000138"
```

**Series episodes**

```bash
curl -s "http://localhost:8000/series/tt0903747/episodes?limit=50"
curl -s "http://localhost:8000/series/tt0903747/episodes?season=1&limit=20&offset=0"
```

---

## Project layout

```
imdb_service/
  __init__.py
  __main__.py      # run API: python -m imdb_service
  api.py           # FastAPI app + lifespan (scheduler, version watcher)
  cache.py         # Per-worker TTL+LRU cache; clear on version change
  config.py        # pydantic-settings, .env; SQL Server + DOWNLOAD_DIR, TMP_DIR, META_DIR
  db.py            # pyodbc connection pool and parameterized T-SQL queries
  schema.py        # Table specs: staging DDL, transform rules, keys and indexes
  sqlload.py       # TSV transform -> bcp -> index -> atomic stage->dbo swap
  ingest.py        # Downloads, file lock, ingest orchestration (CLI: --force)
  models.py        # Pydantic response schemas
  scheduler.py     # APScheduler (AsyncIOScheduler), 22:00 Asia/Kolkata
  versioning.py    # dataset_version.json read/write, version watcher
  utils.py         # Logging, null/list parsing
sql/
  00_create_database.sql  # One-time: IMDB database + imdb_app login (run as sa)
docker/
  entrypoint.sh    # Creates dirs under mounted volumes; exec uvicorn
docker-compose.yml
docker-compose.override.yml   # Optional local dev
Dockerfile         # python:3.12-slim-bookworm + msodbcsql18 + mssql-tools18
```

---

## Performance tips

### Search

- `/search` matches **words**, ignoring case, accents and punctuation: every query word must start a word of the title (`dark kni` finds *The Dark Knight*, `amelie` finds *Amélie*, `schindlers list` finds *Schindler's List*). Results are ranked: exact title > title starts with the query > title contains the query as a phrase > title contains all the words; then by votes, rating and year. A leading *The*, *A* or *An* doesn't count on either side, so `dark knight` and `godfather` are exact matches for *The Dark Knight* and *The Godfather* (which then win on votes over less-known titles called exactly *Dark Knight*). Alternate titles only count with `include_akas=true`, and an alternate-title match ranks below a primary-title match of the same kind.
- **How it stays fast on an HDD**: Express caps the buffer pool at ~1.4 GB for the whole instance, so anything that reads one row per match is slow when a common word matches tens of thousands of titles (a `LIKE '%term%'` scan took 5–27 s cold; a full-text query that then looked up each match took ~30 s). Instead, everything needed to rank and filter a match lives in the full-text index:
  - the full-text key (`id`) is assigned in popularity order (votes, rating, year), with alternate titles after all primary/original titles, and its low 4 bits hold the title type. Taking the first N matches by key gives the most popular ones, and `type=` is `[KEY] % 16 = code`, without reading any rows;
  - the indexed text marks where a title starts and ends and carries the year: *The Dark Knight* (2008) is indexed as `xqbthe the dark knight xqeknight xqy2008`, so "exact title" and "starts with" are phrase queries and `year=` is one more word.

  The API then reads only those ~30 candidate rows and sorts them exactly by today's votes. Cold queries take tens of milliseconds for the full-text part plus a few disk reads.
- Titles are normalized for search (lower-cased, apostrophes dropped, other punctuation -> space) in Python during the ingest transform, into the `*_norm` columns, by the same function that normalizes queries. Not with SQL Server's `REGEXP_REPLACE`: on Express, right after a nightly load (instance at its memory cap), it slowed to ~240 rows/s and hung the search sync for hours.
- The ranking order is fixed when the table is built, so it is rebuilt weekly into the second slot (`SEARCH_REBUILD_DAYS`); titles added in between get keys after the existing ones of their range.
- Fallback: until a search table exists, or for a query with no letters or digits, search uses a substring scan on lower-cased **binary-collation** columns (`*_lc`, `IX_title_details_search`).
- ID parameters are cast to `VARCHAR` in every query, so lookups by `tconst`/`nconst` are index seeks (pyodbc sends strings as `NVARCHAR`, which would otherwise force a scan).

### SQL Server Express

Express caps the buffer pool at ~1.4 GB **per instance**, shared by every database on it, and the IMDB data is ~10 GB, so most lookups by id read a few pages from disk (tens of ms). A nightly reload pushes other databases' pages out of memory for a while; if the instance hosts latency-sensitive apps, keep the 22:00 schedule away from their busy hours.

### How caching works

- **In-process (default)**: cachetools `TTLCache` is used for title lookups (by `tconst`), person lookups (by `nconst`), and search results. Each cache has a TTL (e.g. 6h for title/person, 30m for search) and a max size (e.g. 50k / 20k entries). LRU eviction applies when the cache is full.
- **Invalidation**: The cache key includes the current **dataset version** (from `dataset_version.json`). When the version file changes (after a successful ingest), each worker’s **version watcher** clears that worker’s local caches so the next request uses the new data.
- **Optional Redis**: If `REDIS_URL` is set, the same keys (with prefix) and TTLs are used in Redis so that multiple API processes or machines can share the cache.

### Scaling concurrency (uvicorn workers) on a home server

- **Recommended**: `uvicorn imdb_service.api:app --host 0.0.0.0 --port 11100 --workers 4`. Each worker runs the scheduler and the version watcher; only one ingest runs (file lock). All workers serve requests; when ingest completes, the version watcher in each worker clears caches within about `VERSION_POLL_INTERVAL` seconds.
- Each worker keeps its own small pool of SQL Server connections (`SQL_POOL_SIZE`); connections idle for over 30s are checked with `SELECT 1` before reuse.

---

## Observability and safety

- **Logging**: Loguru logs to console (and, for ingest, to daily files under `LOG_DIR`). Look for: *"scheduler started in PID=…"*, *"ingest lock acquired by PID=…"*, *"bcp stage.… rows in …s"*, *"swapped stage -> dbo"*, *"dataset version updated to …"*, *"worker PID=… detected version change; caches cleared; views reloaded"*.
- **Read-consistency during ingest**: New data is loaded and indexed in `stage.*`; `dbo.*` changes only in the final swap transaction. If ingest fails, the API keeps serving the previous data and the failure is recorded in `dbo.ingest_runs`.
- **API**: If SQL Server is unreachable or no data is loaded, `/health` says so (`database`, `data_loaded`) and data endpoints return 503.

---

## License

Use of IMDb datasets is subject to [IMDb’s non-commercial licensing terms](https://www.imdb.com/conditions). This project is for non-commercial use only.
