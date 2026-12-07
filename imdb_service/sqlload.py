"""
Load IMDb TSV.gz files into SQL Server.

Per file:  gzip TSV --(Python: IMDb \\N -> empty, validate ints, lower-case search columns)-->
           load file in TMP_DIR --(bcp, TABLOCK into a heap, minimally logged)--> stage.<table>
The Python transform of the next file overlaps the bcp of the previous one.

Then: build stage.title_details (basics + ratings), add page-compressed primary keys and
indexes, sanity-check row counts against the live tables, and swap stage -> dbo in one
transaction (ALTER SCHEMA ... TRANSFER). If anything fails before the swap, dbo is untouched
and the API keeps serving the previous data.
"""

import gzip
import json
import math
import re
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

import pyodbc
from loguru import logger

from imdb_service.schema import (
    AKA_SEQ_START,
    BUILD_SEARCH_NORM,
    BUILD_SEARCH_SOURCE,
    BUILD_TITLE_DETAILS,
    CREATE_FT_CATALOG,
    INDEX_SEARCH_SOURCE,
    INGEST_RUNS_DDL,
    LIVE,
    LIVE_TABLES,
    MAX_SEQ,
    RETIRED,
    SEARCH_KEYS_EXHAUSTED,
    SEARCH_NORM,
    SEARCH_SLOTS,
    SEARCH_SOURCE,
    SEARCH_SOURCE_COUNTS,
    normalize_title,
    SEARCH_STATE_DDL,
    SEARCH_STATE_TABLE,
    SOURCE_TABLES,
    STAGE,
    VIEWS,
    Col,
    SourceTable,
    create_search_table_sql,
    create_stage_table_sql,
    fill_search_table_sql,
    primary_key_sql,
    search_ft_index_sql,
    search_key_index_sql,
    search_table,
    sync_search_table_sql,
)

NULL = "\\N"
BCP_MAX_ERRORS = 1000
# A new load with fewer rows than this fraction of the live table is treated as a broken
# download and not swapped in (IMDb only grows). Bypass with ingest --force.
MIN_ROW_RATIO = 0.9
SWAP_LOCK_TIMEOUT_MS = 120_000


class LoadError(RuntimeError):
    pass


# --- TSV transform -----------------------------------------------------------------

def _fit(v: str, max_len: int) -> str:
    """Trim v to at most max_len UTF-16 code units (SQL Server NVARCHAR length)."""
    if len(v) * 2 <= max_len:  # fast path: fits even if every char were a surrogate pair
        return v
    if len(v.encode("utf-16-le")) // 2 <= max_len:
        return v
    out = v[:max_len]
    while len(out.encode("utf-16-le")) // 2 > max_len:
        out = out[:-1]
    return out


def _converter(col: Col) -> Callable[[str], str]:
    if col.kind == "bit":
        return lambda v: "1" if v in ("1", "true", "True") else "0"
    if col.kind == "int":
        max_int = col.max_int

        def to_int(v: str) -> str:
            if v.isascii() and v.isdigit() and (max_int is None or int(v) <= max_int):
                return v
            return ""
        return to_int
    if col.kind == "float":
        def to_float(v: str) -> str:
            try:
                return v if math.isfinite(float(v)) else ""
            except ValueError:
                return ""
        return to_float
    max_len = col.max_len
    if col.norm_of:
        if max_len:
            return lambda v: "" if v == NULL else _fit(normalize_title(v), max_len)
        return lambda v: "" if v == NULL else normalize_title(v)
    if col.lower_of:
        if max_len:
            return lambda v: "" if v == NULL else _fit(v.lower(), max_len)
        return lambda v: "" if v == NULL else v.lower()
    if max_len:
        return lambda v: "" if v == NULL else _fit(v, max_len)
    return lambda v: "" if v == NULL else v


def _row_converter(spec: SourceTable) -> Callable[[list[str]], list[str]]:
    ops: list[tuple[int, Callable[[str], str]]] = []
    for col in spec.columns:
        src = spec.header.index(col.norm_of or col.lower_of or col.name)
        conv = _converter(col)
        if col.kind in ("int", "float"):
            # numeric converters never see IMDb's \N: map it to empty first
            inner = conv
            conv = (lambda f: lambda v: "" if v == NULL else f(v))(inner)
        ops.append((src, conv))
    return lambda f: [conv(f[i]) for i, conv in ops]


@dataclass
class TransformResult:
    rows: int
    skipped: int


def transform_file(src: Path, dest: Path, spec: SourceTable) -> TransformResult:
    """IMDb TSV.gz -> tab-separated UTF-8 file bcp can load (empty field = NULL, no header)."""
    convert = _row_converter(spec)
    n = len(spec.header)
    rows = skipped = 0
    with gzip.open(src, "rt", encoding="utf-8", errors="replace", newline="\n") as fin, \
            open(dest, "w", encoding="utf-8", newline="\n", buffering=4 * 1024 * 1024) as fout:
        header = tuple(fin.readline().rstrip("\r\n").split("\t"))
        if header != spec.header:
            raise LoadError(f"{src.name}: unexpected header {header}; expected {spec.header}")
        buf: list[str] = []
        for line in fin:
            f = line.rstrip("\r\n").split("\t")
            if len(f) != n:
                skipped += 1
                continue
            buf.append("\t".join(convert(f)))
            if len(buf) >= 20_000:
                fout.write("\n".join(buf))
                fout.write("\n")
                rows += len(buf)
                buf.clear()
        if buf:
            fout.write("\n".join(buf))
            fout.write("\n")
            rows += len(buf)
    return TransformResult(rows, skipped)


# --- bcp ---------------------------------------------------------------------------

@dataclass
class BcpJob:
    spec: SourceTable
    data_file: Path
    out_file: Path
    err_file: Path
    proc: subprocess.Popen
    transformed: TransformResult
    started: float


def _start_bcp(settings, spec: SourceTable, data_file: Path, transformed: TransformResult) -> BcpJob:
    tmp = data_file.parent
    out_file = tmp / f"{spec.table}.bcp.out"
    err_file = tmp / f"{spec.table}.bcp.err"
    cmd = [
        settings.BCP_PATH, f"{STAGE}.{spec.table}", "in", str(data_file),
        "-S", f"tcp:{settings.SQL_SERVER_HOST},{settings.SQL_SERVER_PORT}",
        "-d", settings.SQL_SERVER_DATABASE,
        "-U", settings.SQL_SERVER_USER, "-P", settings.SQL_SERVER_PASSWORD,
        "-c", "-C", "65001",          # character mode, UTF-8
        "-t", "\\t", "-r", "0x0a",    # tab / LF
        "-b", str(settings.BCP_BATCH_SIZE),
        "-h", "TABLOCK",              # minimally logged load into the empty heap
        "-m", str(BCP_MAX_ERRORS), "-e", str(err_file),
        # No -a: packets over 16 KB break TLS-encrypted bcp sessions (08S01 link failure)
    ]
    if settings.SQL_SERVER_TRUST_CERT:
        cmd.append("-u")
    with open(out_file, "wb") as out:
        proc = subprocess.Popen(cmd, stdout=out, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL)
    logger.info(f"bcp started for {STAGE}.{spec.table} ({transformed.rows:,} rows)")
    return BcpJob(spec, data_file, out_file, err_file, proc, transformed, time.perf_counter())


def _finish_bcp(job: BcpJob) -> int:
    rc = job.proc.wait()
    output = job.out_file.read_text(encoding="utf-8", errors="replace") if job.out_file.exists() else ""
    m = re.search(r"(\d+) rows copied", output)
    copied = int(m.group(1)) if m else 0
    err_lines = []
    if job.err_file.exists():
        err_lines = [ln for ln in job.err_file.read_text(encoding="utf-8", errors="replace").splitlines()
                     if ln.startswith("#@ Row")]
    for p in (job.data_file, job.out_file):
        p.unlink(missing_ok=True)
    tail = "\n".join(output.strip().splitlines()[-6:])
    if rc != 0 or not m:
        raise LoadError(f"bcp failed for {job.spec.table} (exit {rc}):\n{tail}")
    elapsed = time.perf_counter() - job.started
    logger.info(
        f"bcp {STAGE}.{job.spec.table}: {copied:,} rows in {elapsed:.0f}s"
        + (f" ({len(err_lines)} rejected rows, see {job.err_file})" if err_lines else "")
    )
    if not err_lines:
        job.err_file.unlink(missing_ok=True)
    if copied + len(err_lines) < job.transformed.rows:
        logger.warning(f"{job.spec.table}: transformed {job.transformed.rows:,} rows but bcp copied {copied:,}")
    return copied


# --- SQL helpers -------------------------------------------------------------------

def _exec(conn: pyodbc.Connection, sql: str, *params) -> None:
    cur = conn.cursor()
    cur.execute(sql, *params)
    while cur.nextset():  # drain so errors in later result sets surface
        pass
    cur.close()


def _timed(conn: pyodbc.Connection, label: str, sql: str) -> None:
    t0 = time.perf_counter()
    _exec(conn, sql)
    logger.info(f"{label} ({time.perf_counter() - t0:.0f}s)")


def _drop_schema_tables(conn: pyodbc.Connection, schema: str) -> None:
    names = [r[0] for r in conn.execute(
        "SELECT t.name FROM sys.tables t WHERE t.schema_id = SCHEMA_ID(?)", schema).fetchall()]
    for name in names:
        _exec(conn, f"DROP TABLE [{schema}].[{name}]")
    if names:
        logger.info(f"dropped leftover {schema} tables: {', '.join(names)}")


def _row_count(conn: pyodbc.Connection, schema: str, table: str) -> int | None:
    row = conn.execute(
        """
        SELECT SUM(p.rows) FROM sys.partitions p
        JOIN sys.tables t ON t.object_id = p.object_id
        WHERE t.schema_id = SCHEMA_ID(?) AND t.name = ? AND p.index_id IN (0, 1)
        """, schema, table).fetchone()
    return int(row[0]) if row and row[0] is not None else None


def prepare_database(conn: pyodbc.Connection) -> None:
    """Schemas + ingest log table; idempotent."""
    for schema in (STAGE, RETIRED):
        _exec(conn, f"IF SCHEMA_ID(N'{schema}') IS NULL EXEC(N'CREATE SCHEMA [{schema}]')")
    _exec(conn, INGEST_RUNS_DDL)


def last_successful_source(conn: pyodbc.Connection) -> dict | None:
    row = conn.execute(
        f"SELECT TOP 1 source_manifest FROM {LIVE}.ingest_runs WHERE status = 'success' ORDER BY id DESC"
    ).fetchone()
    if not row or not row[0]:
        return None
    try:
        return json.loads(row[0])
    except json.JSONDecodeError:
        return None


def live_data_present(conn: pyodbc.Connection) -> bool:
    return bool(_row_count(conn, LIVE, "title_details"))


def start_run(conn: pyodbc.Connection, build_id: str, source: dict) -> int:
    row = conn.execute(
        f"""INSERT INTO {LIVE}.ingest_runs (build_id, started_at, status, source_manifest)
            OUTPUT INSERTED.id VALUES (?, SYSUTCDATETIME(), 'running', ?)""",
        build_id, json.dumps(source)).fetchone()
    return int(row[0])


def finish_run(conn: pyodbc.Connection, run_id: int, status: str,
               counts: dict | None = None, error: str | None = None) -> None:
    _exec(conn,
          f"UPDATE {LIVE}.ingest_runs SET finished_at = SYSUTCDATETIME(), status = ?, row_counts = ?, error = ? WHERE id = ?",
          (status, json.dumps(counts) if counts else None, error, run_id))


def note_run_error(conn: pyodbc.Connection, run_id: int, error: str) -> None:
    _exec(conn, f"UPDATE {LIVE}.ingest_runs SET error = ? WHERE id = ?", (error, run_id))


# --- Main load ---------------------------------------------------------------------

def load_into_stage(settings, conn: pyodbc.Connection) -> None:
    """Transform + bcp every source file into stage.* heaps."""
    tsv_dir = settings.get_tsv_dir()
    tmp_dir = settings.get_tmp_dir()
    tmp_dir.mkdir(parents=True, exist_ok=True)

    _drop_schema_tables(conn, STAGE)
    _drop_schema_tables(conn, RETIRED)

    pending: BcpJob | None = None
    try:
        for spec in SOURCE_TABLES:
            _exec(conn, create_stage_table_sql(spec))
            if spec.optional and not settings.ENABLE_AKAS:
                logger.info(f"{spec.source}: disabled (ENABLE_AKAS=false); loading empty table")
                continue
            src = tsv_dir / f"{spec.source}.tsv.gz"
            if not src.exists():
                raise LoadError(f"missing download: {src}")
            data_file = tmp_dir / f"{spec.table}.tsv"
            t0 = time.perf_counter()
            result = transform_file(src, data_file, spec)
            logger.info(
                f"transformed {spec.source}: {result.rows:,} rows in {time.perf_counter() - t0:.0f}s"
                + (f", skipped {result.skipped} malformed lines" if result.skipped else "")
            )
            if pending:
                _finish_bcp(pending)
                pending = None
            pending = _start_bcp(settings, spec, data_file, result)
        if pending:
            _finish_bcp(pending)
            pending = None
    finally:
        if pending:  # failure while a bcp was running
            pending.proc.kill()
            pending.proc.wait()
            pending.data_file.unlink(missing_ok=True)


def build_live_tables(conn: pyodbc.Connection) -> dict[str, int]:
    """stage heaps -> title_details + page-compressed keys/indexes. Returns row counts."""
    _timed(conn, "built stage.title_details", BUILD_TITLE_DETAILS)
    _exec(conn, f"DROP TABLE {STAGE}.title_basics")
    _exec(conn, f"DROP TABLE {STAGE}.title_ratings")
    for t in LIVE_TABLES:
        _timed(conn, f"primary key on {STAGE}.{t.name}", primary_key_sql(t))
        for ddl in t.indexes:
            _timed(conn, f"index on {STAGE}.{t.name}", ddl.format(s=STAGE))
    return {t.name: _row_count(conn, STAGE, t.name) or 0 for t in LIVE_TABLES}


def check_counts(conn: pyodbc.Connection, counts: dict[str, int], akas_enabled: bool) -> None:
    for t in LIVE_TABLES:
        new = counts[t.name]
        if t.name == "title_akas" and not akas_enabled:
            continue
        if new == 0:
            raise LoadError(f"stage.{t.name} is empty")
        live = _row_count(conn, LIVE, t.name)
        if live and new < live * MIN_ROW_RATIO:
            raise LoadError(
                f"stage.{t.name} has {new:,} rows vs {live:,} live (< {MIN_ROW_RATIO:.0%}); "
                f"refusing to swap. Re-run with --force if this is expected."
            )


def swap_live(conn: pyodbc.Connection) -> None:
    """stage.* -> dbo.* atomically; previous dbo tables dropped afterwards."""
    _drop_schema_tables(conn, RETIRED)
    stmts = [f"SET LOCK_TIMEOUT {SWAP_LOCK_TIMEOUT_MS};", "SET XACT_ABORT ON;", "BEGIN TRANSACTION;"]
    for t in LIVE_TABLES:
        stmts.append(f"IF OBJECT_ID(N'{LIVE}.{t.name}', N'U') IS NOT NULL ALTER SCHEMA [{RETIRED}] TRANSFER [{LIVE}].[{t.name}];")
        stmts.append(f"ALTER SCHEMA [{LIVE}] TRANSFER [{STAGE}].[{t.name}];")
    stmts.append("COMMIT TRANSACTION;")
    t0 = time.perf_counter()
    _exec(conn, "\n".join(stmts))
    logger.info(f"swapped {STAGE} -> {LIVE} ({time.perf_counter() - t0:.1f}s)")
    for view in VIEWS:
        _exec(conn, view)
    _drop_schema_tables(conn, RETIRED)


# --- Full-text search tables ---------------------------------------------------------

# After switching the active slot, the API may keep using the old one for up to a minute
# (it caches the slot), so the old table is dropped only after this grace period.
SLOT_SWITCH_GRACE_SEC = 120
POPULATE_POLL_SEC = 30
POPULATE_LOG_EVERY_SEC = 600
# TableFulltextPopulateStatus values that mean "still building": full/incremental population,
# paused, throttled, recovering, building index, paused for disk space.
_POPULATING = {1, 2, 3, 4, 6, 7, 8}


@dataclass
class SearchState:
    active_slot: str | None     # None: no usable search table yet
    age_hours: int | None       # since the active slot was fully rebuilt
    building_slot: str | None


def search_state(conn: pyodbc.Connection) -> SearchState:
    _exec(conn, SEARCH_STATE_DDL)
    row = conn.execute(
        f"SELECT active_slot, DATEDIFF(hour, built_at, SYSDATETIME()), building_slot "
        f"FROM {SEARCH_STATE_TABLE} WHERE id = 1"
    ).fetchone()
    active = row[0] if row and row[0] in SEARCH_SLOTS and _has_fulltext_index(conn, row[0]) else None
    return SearchState(active, row[1] if active else None, row[2] if row else None)


def _has_fulltext_index(conn: pyodbc.Connection, slot: str) -> bool:
    row = conn.execute(
        "SELECT OBJECTPROPERTY(OBJECT_ID(?, N'U'), 'TableHasActiveFulltextIndex')",
        f"{LIVE}.{search_table(slot)}",
    ).fetchone()
    return bool(row and row[0] == 1)


def search_table_ready(conn: pyodbc.Connection) -> bool:
    """A search slot is active (built and fully populated)."""
    return search_state(conn).active_slot is not None


def sync_search(conn: pyodbc.Connection, rebuild_days: int, populate_timeout_hours: float,
                force_rebuild: bool = False) -> dict[str, int]:
    """
    Bring the search table in line with the live tables. Rebuilds into the inactive slot when
    there is no active slot yet, when the active one is rebuild_days old (ranking order follows
    the votes at build time), or when forced; otherwise syncs the active slot incrementally.
    A rebuild waits for the full-text population (hours) before switching the API over.
    """
    _exec(conn, CREATE_FT_CATALOG)
    state = search_state(conn)
    rebuild = (force_rebuild or state.active_slot is None
               or (rebuild_days > 0 and state.age_hours is not None and state.age_hours >= rebuild_days * 24))
    _drop_search_source(conn)
    try:
        _timed(conn, "normalized search titles", BUILD_SEARCH_NORM)
        _timed(conn, "built search source", BUILD_SEARCH_SOURCE)
        _exec(conn, f"DROP TABLE {SEARCH_NORM}")
        _timed(conn, "indexed search source", INDEX_SEARCH_SOURCE)
        if not rebuild:
            try:
                return _sync_slot(conn, state.active_slot)
            except pyodbc.Error as e:
                if str(SEARCH_KEYS_EXHAUSTED) not in str(e):
                    raise
                logger.warning(f"search table ids exhausted in slot {state.active_slot}; rebuilding")
        return _rebuild_search(conn, state.active_slot, populate_timeout_hours)
    finally:
        _drop_search_source(conn)


def _drop_search_source(conn: pyodbc.Connection) -> None:
    for table in (SEARCH_NORM, SEARCH_SOURCE):
        _exec(conn, f"DROP TABLE IF EXISTS {table}")


def _sync_slot(conn: pyodbc.Connection, slot: str) -> dict[str, int]:
    t0 = time.perf_counter()
    cur = conn.cursor()
    cur.execute(sync_search_table_sql(slot))
    result = None
    while True:
        if cur.description:
            result = cur.fetchone()
        if not cur.nextset():
            break
    cur.close()
    changes = {"deleted": int(result[0] or 0), "inserted": int(result[1] or 0)} if result else {}
    logger.info(f"search table {search_table(slot)} synced in {time.perf_counter() - t0:.0f}s: {changes}")
    return changes


def _rebuild_search(conn: pyodbc.Connection, active_slot: str | None, populate_timeout_hours: float) -> dict[str, int]:
    target = "b" if active_slot == "a" else "a"
    table = f"{LIVE}.{search_table(target)}"
    titles, akas = (int(v or 0) for v in conn.execute(SEARCH_SOURCE_COUNTS).fetchone())
    if titles >= AKA_SEQ_START or AKA_SEQ_START + akas > MAX_SEQ:
        raise LoadError(f"search id ranges too small for {titles:,} titles / {akas:,} alternate titles "
                        f"(see AKA_SEQ_START in schema.py)")
    built_at = conn.execute("SELECT SYSDATETIME()").fetchone()[0]
    _exec(conn, f"UPDATE {SEARCH_STATE_TABLE} SET building_slot = ?, building_started = ? WHERE id = 1",
          target, built_at)
    _exec(conn, f"DROP TABLE IF EXISTS {table}")
    _exec(conn, create_search_table_sql(target))
    _timed(conn, f"filled {table}", fill_search_table_sql(target))
    _timed(conn, f"key index on {table}", search_key_index_sql(target))
    _exec(conn, search_ft_index_sql(target))
    rows = titles + akas
    logger.info(f"full-text index created on {table} ({rows:,} titles); waiting for population")
    _wait_for_population(conn, table, rows, populate_timeout_hours)

    _exec(conn, f"UPDATE {SEARCH_STATE_TABLE} SET active_slot = ?, built_at = ?, "
                f"building_slot = NULL, building_started = NULL WHERE id = 1", target, built_at)
    logger.info(f"search now uses {table}")
    if active_slot:
        time.sleep(SLOT_SWITCH_GRACE_SEC)
        _exec(conn, f"DROP TABLE IF EXISTS {LIVE}.{search_table(active_slot)}")
        logger.info(f"dropped previous search table {search_table(active_slot)}")
    return {"rebuilt": rows}


def _wait_for_population(conn: pyodbc.Connection, table: str, rows: int, timeout_hours: float) -> None:
    t0 = time.monotonic()
    deadline = t0 + timeout_hours * 3600
    started = False
    last_log = t0
    while True:
        status, items, fails = conn.execute(
            "SELECT CAST(OBJECTPROPERTYEX(OBJECT_ID(?), 'TableFulltextPopulateStatus') AS INT), "
            "CAST(OBJECTPROPERTYEX(OBJECT_ID(?), 'TableFulltextItemCount') AS INT), "
            "CAST(OBJECTPROPERTYEX(OBJECT_ID(?), 'TableFulltextFailCount') AS INT)",
            table, table, table,
        ).fetchone()
        items = items or 0
        if status in _POPULATING:
            started = True
        elif started or items >= rows:
            break
        now = time.monotonic()
        if now - last_log >= POPULATE_LOG_EVERY_SEC:
            rate = items / max(now - t0, 1)
            eta = f", ~{(rows - items) / rate / 60:.0f} min left" if rate > 0 and items < rows else ""
            logger.info(f"full-text population of {table}: {items:,}/{rows:,} ({rate:,.0f}/s{eta})")
            last_log = now
        if now > deadline:
            raise LoadError(f"full-text population of {table} not finished after {timeout_hours}h "
                            f"({items:,}/{rows:,}); the previous search table stays active")
        time.sleep(POPULATE_POLL_SEC)
    logger.info(f"full-text population of {table} finished in {(time.monotonic() - t0) / 60:.0f} min: "
                f"{items:,} indexed, {fails or 0:,} failed")
