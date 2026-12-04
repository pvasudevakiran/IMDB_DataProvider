"""
Nightly ingestion: download changed IMDb TSV.gz files and bulk-load them into the SQL Server
IMDB database (stage tables, then an atomic swap to dbo; see sqlload.py).
Run: python -m imdb_service.ingest [--force] (CLI) or via scheduler (run_ingest_with_lock).
"""

import argparse
import gzip
import json
import os
import sys
import time
from pathlib import Path

import httpx
from filelock import FileLock, Timeout
from loguru import logger

from imdb_service import db, sqlload
from imdb_service.config import get_settings
from imdb_service.utils import setup_logging
from imdb_service.versioning import write_version_file

# Files to fetch (without .tsv.gz)
IMDB_FILES = [
    "title.basics",
    "title.ratings",
    "title.principals",
    "title.crew",
    "title.episode",
    "name.basics",
]
IMDB_AKAS = "title.akas"


def load_manifest(manifest_path: Path) -> dict:
    if manifest_path.exists():
        try:
            return json.loads(manifest_path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            pass
    return {"files": {}}


def save_manifest(manifest_path: Path, data: dict) -> None:
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = manifest_path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=2), encoding="utf-8")
    tmp.replace(manifest_path)


def head_metadata(client: httpx.Client, url: str) -> tuple[str | None, str | None]:
    try:
        r = client.head(url, follow_redirects=True, timeout=30)
        r.raise_for_status()
        etag = r.headers.get("etag") or r.headers.get("ETag")
        lm = r.headers.get("last-modified") or r.headers.get("Last-Modified")
        return (etag.strip('"') if etag else None, lm.strip() if lm else None)
    except Exception as e:
        logger.warning(f"HEAD {url} failed: {e}")
        return (None, None)


def need_download(manifest: dict, filename: str, etag: str | None, last_modified: str | None) -> bool:
    entry = manifest.get("files", {}).get(filename, {})
    if not entry:
        return True
    if etag and entry.get("etag") == etag:
        return False
    if last_modified and entry.get("last_modified") == last_modified:
        return False
    return True


def download_file(client: httpx.Client, url: str, dest: Path) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".tmp")
    try:
        with client.stream("GET", url, follow_redirects=True, timeout=120) as resp:
            resp.raise_for_status()
            size = 0
            with open(tmp, "wb") as f:
                for chunk in resp.iter_bytes(chunk_size=65536):
                    f.write(chunk)
                    size += len(chunk)
        if size == 0:
            raise ValueError("Downloaded file size is 0")
        tmp.replace(dest)
        logger.info(f"Downloaded {dest.name}: {size / (1024*1024):.2f} MB")
    finally:
        if tmp.exists():
            try:
                tmp.unlink()
            except OSError:
                pass


def verify_gzip(path: Path) -> bool:
    try:
        with gzip.open(path, "rb") as f:
            f.read(1)
        return True
    except Exception as e:
        logger.error(f"Gzip verify failed for {path}: {e}")
        return False


def run_downloads(settings) -> dict[str, dict]:
    base_url = settings.IMDB_BASE_URL.rstrip("/")
    manifest_path = settings.get_manifest_path()
    tsv_dir = settings.get_tsv_dir()
    manifest = load_manifest(manifest_path)
    updated = dict(manifest.get("files", {}))

    with httpx.Client() as client:
        for name in IMDB_FILES:
            fname = f"{name}.tsv.gz"
            url = f"{base_url}/{fname}"
            etag, last_modified = head_metadata(client, url)
            if need_download(manifest, fname, etag, last_modified):
                logger.info(f"Downloading {fname} ...")
                dest = tsv_dir / fname
                download_file(client, url, dest)
                if not verify_gzip(dest):
                    raise RuntimeError(f"Gzip integrity check failed: {dest}")
                updated[fname] = {"etag": etag, "last_modified": last_modified}
            else:
                logger.info(f"Skip (unchanged): {fname}")

        if settings.ENABLE_AKAS:
            fname = f"{IMDB_AKAS}.tsv.gz"
            url = f"{base_url}/{fname}"
            etag, last_modified = head_metadata(client, url)
            if need_download(manifest, fname, etag, last_modified):
                logger.info(f"Downloading {fname} ...")
                dest = tsv_dir / fname
                download_file(client, url, dest)
                if not verify_gzip(dest):
                    raise RuntimeError(f"Gzip integrity check failed: {dest}")
                updated[fname] = {"etag": etag, "last_modified": last_modified}
            else:
                logger.info(f"Skip (unchanged): {fname}")

    save_manifest(manifest_path, {"files": updated})
    return updated


def run_ingest_core(settings, force: bool = False) -> tuple[str, dict, int] | None:
    """
    Download changed files, load them into SQL Server stage tables, index, and swap
    them live. Returns (build_id, source_meta, run_id), or None if skipped because nothing
    changed since the last successful load. The caller writes the version file and then
    syncs the search table.
    """
    settings.get_tsv_dir().mkdir(parents=True, exist_ok=True)
    settings.get_tmp_dir().mkdir(parents=True, exist_ok=True)
    settings._meta().mkdir(parents=True, exist_ok=True)

    source_files = run_downloads(settings)
    source_meta = {"files": source_files}
    build_id = time.strftime("%Y%m%d_%H%M%S")

    conn = db.connect(autocommit=True, query_timeout=0)
    try:
        sqlload.prepare_database(conn)
        if not force and sqlload.live_data_present(conn) and sqlload.last_successful_source(conn) == source_meta:
            logger.info("IMDb files unchanged since last successful load; skipping (use --force to reload)")
            if not sqlload.search_table_ready(conn):
                _sync_search(settings, conn, run_id=None)
            return None

        run_id = sqlload.start_run(conn, build_id, source_meta)
        try:
            sqlload.load_into_stage(settings, conn)
            counts = sqlload.build_live_tables(conn)
            logger.info("stage row counts: " + ", ".join(f"{k}={v:,}" for k, v in counts.items()))
            if not force:
                sqlload.check_counts(conn, counts, settings.ENABLE_AKAS)
            sqlload.swap_live(conn)
        except BaseException as e:
            try:
                sqlload.finish_run(conn, run_id, "failed", error=str(e)[:4000])
            except Exception:
                logger.warning("could not record failed ingest run")
            raise
        sqlload.finish_run(conn, run_id, "success", counts=counts)
        return build_id, source_meta, run_id
    finally:
        conn.close()


def _sync_search(settings, conn=None, run_id: int | None = None) -> None:
    """Update the full-text search table. A failure here leaves the new data live (search is
    just a day behind) and is retried by the next ingest, so it is logged, not raised."""
    own = conn is None
    try:
        if own:
            conn = db.connect(autocommit=True, query_timeout=0)
        sqlload.sync_search(conn, settings.SEARCH_REBUILD_DAYS, settings.SEARCH_POPULATE_TIMEOUT_HOURS)
    except Exception as e:
        logger.exception(f"search table sync failed (data is live; search may be stale until next ingest): {e}")
        if run_id is not None:
            try:
                sqlload.note_run_error(conn, run_id, f"search sync failed: {e}"[:4000])
            except Exception:
                pass
    finally:
        if own and conn is not None:
            conn.close()


def run_search_sync(settings, force_rebuild: bool = False) -> None:
    """Only sync (or rebuild, when due or forced) the full-text search table from the live tables."""
    conn = db.connect(autocommit=True, query_timeout=0)
    try:
        sqlload.prepare_database(conn)
        if not sqlload.live_data_present(conn):
            raise RuntimeError("no live data loaded yet; run a full ingest first")
        sqlload.sync_search(conn, settings.SEARCH_REBUILD_DAYS, settings.SEARCH_POPULATE_TIMEOUT_HOURS,
                            force_rebuild=force_rebuild)
    finally:
        conn.close()


def run_ingest_with_lock(force: bool = False, search_only: bool = False, rebuild_search: bool = False) -> bool:
    """
    Run ingest guarded by cross-process file lock (META_DIR/ingest.lock).
    Non-blocking: if lock held, log and skip. Stale lock (older than
    INGEST_LOCK_STALE_SECONDS) may be taken over.
    On success: tables already swapped live in SQL Server; then write dataset_version.json
    so every worker clears its caches. Returns False if the ingest failed.
    """
    settings = get_settings()
    lock_path = settings.get_ingest_lock_path()
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    lock = FileLock(lock_path, timeout=0)
    pid = os.getpid()
    stale_sec = settings.INGEST_LOCK_STALE_SECONDS

    def try_acquire() -> bool:
        try:
            lock.acquire()
            return True
        except Timeout:
            return False

    if not try_acquire():
        # Check stale: lock file (or lock file's sidecar) mtime
        try:
            mtime = lock_path.stat().st_mtime
            if (time.time() - mtime) > stale_sec:
                logger.warning(
                    f"ingest lock file older than {stale_sec}s; attempting takeover (PID={pid})"
                )
                try:
                    lock_path.unlink()
                except OSError:
                    pass
                if not try_acquire():
                    logger.info(f"ingest skipped due to lock after stale takeover attempt (PID={pid})")
                    return True
            else:
                logger.info(f"ingest skipped due to lock (PID={pid})")
                return True
        except OSError:
            logger.info(f"ingest skipped due to lock (PID={pid})")
            return True

    try:
        logger.info(f"ingest lock acquired by PID={pid}")
        t0 = time.perf_counter()
        if search_only or rebuild_search:
            run_search_sync(settings, force_rebuild=rebuild_search)
            logger.info(f"Search sync completed in {(time.perf_counter() - t0) / 60:.1f} min")
            return True
        result = run_ingest_core(settings, force=force)
        if result is None:
            return True
        build_id, source_meta, run_id = result
        # Version file first: API workers clear their caches as soon as the new data is live
        write_version_file(build_id, source_meta)
        logger.info(f"Data live after {(time.perf_counter() - t0) / 60:.1f} min. Live build -> {build_id}")
        _sync_search(settings, run_id=run_id)
        logger.info(f"Ingest completed in {(time.perf_counter() - t0) / 60:.1f} min")
        return True
    except Exception as e:
        logger.exception(f"Ingest failed: {e}")
        return False
    finally:
        try:
            lock.release()
        except Exception:
            pass


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint: run ingest (with lock) and exit."""
    parser = argparse.ArgumentParser(prog="python -m imdb_service.ingest", description=__doc__)
    parser.add_argument("--force", action="store_true",
                        help="reload even if the IMDb files are unchanged, and skip the row-count sanity check")
    parser.add_argument("--search-only", action="store_true",
                        help="only sync the full-text search table with the data already loaded "
                             "(rebuilds it when missing or older than SEARCH_REBUILD_DAYS)")
    parser.add_argument("--rebuild-search", action="store_true",
                        help="rebuild the full-text search table now (implies --search-only; takes hours)")
    args = parser.parse_args(argv)
    settings = get_settings()
    setup_logging(settings.LOG_DIR, console=True)
    try:
        return 0 if run_ingest_with_lock(force=args.force, search_only=args.search_only,
                                         rebuild_search=args.rebuild_search) else 1
    except Exception as e:
        logger.exception(f"Ingest failed: {e}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
