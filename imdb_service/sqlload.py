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
    BUILD_SEARCH_SOURCE,
    BUILD_TITLE_DETAILS,
    CREATE_FT_CATALOG,
    CREATE_SEARCH_FT_INDEX,
    CREATE_SEARCH_KEY_INDEX,
    CREATE_SEARCH_TABLE,
    FILL_SEARCH_TABLE,
    INDEX_SEARCH_SOURCE,
    INGEST_RUNS_DDL,
    LIVE,
    LIVE_TABLES,
    MERGE_SEARCH_TABLE,
    RETIRED,
    SEARCH_TABLE,
    SOURCE_TABLES,
    STAGE,
    VIEWS,
    Col,
    SourceTable,
    create_stage_table_sql,
    primary_key_sql,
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
        src = spec.header.index(col.lower_of or col.name)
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


# --- Full-text search table ----------------------------------------------------------

def search_table_ready(conn: pyodbc.Connection) -> bool:
    """dbo.title_search exists with its full-text index (population may still be running)."""
    row = conn.execute(
        f"SELECT OBJECTPROPERTY(OBJECT_ID(N'{SEARCH_TABLE}', N'U'), 'TableHasActiveFulltextIndex')"
    ).fetchone()
    return bool(row and row[0] == 1)


def sync_search(conn: pyodbc.Connection) -> dict[str, int]:
    """
    Bring dbo.title_search in line with the live tables. First run: build it and start the
    initial full-text population (runs for hours in the background; the API falls back to
    LIKE search meanwhile). Later runs: MERGE, so only changed titles are re-indexed.
    """
    _exec(conn, CREATE_FT_CATALOG)
    _exec(conn, f"DROP TABLE IF EXISTS {STAGE}.title_search_src")
    _timed(conn, "built search source", BUILD_SEARCH_SOURCE)
    _timed(conn, "indexed search source", INDEX_SEARCH_SOURCE)
    try:
        if search_table_ready(conn):
            t0 = time.perf_counter()
            cur = conn.cursor()
            cur.execute(MERGE_SEARCH_TABLE)
            changes: dict[str, int] = {}
            while True:
                if cur.description:
                    changes.update({str(a).lower(): int(n) for a, n in cur.fetchall()})
                if not cur.nextset():
                    break
            cur.close()
            logger.info(f"search table merged in {time.perf_counter() - t0:.0f}s: {changes or 'no changes'}")
            return changes
        # First build (or a previous first build died before the full-text index existed)
        _exec(conn, f"DROP TABLE IF EXISTS {SEARCH_TABLE}")
        _exec(conn, CREATE_SEARCH_TABLE)
        _timed(conn, "filled search table", FILL_SEARCH_TABLE)
        _timed(conn, "search key index", CREATE_SEARCH_KEY_INDEX)
        _exec(conn, CREATE_SEARCH_FT_INDEX)
        rows = _row_count(conn, LIVE, "title_search") or 0
        logger.info(f"full-text index created on {SEARCH_TABLE} ({rows:,} titles); "
                    "initial population runs in the background")
        return {"insert": rows}
    finally:
        _exec(conn, f"DROP TABLE IF EXISTS {STAGE}.title_search_src")
