"""
SQL Server access (pyodbc) for the API: a small per-process connection pool and the
parameterized read queries.

ID / code columns are VARCHAR while pyodbc sends Python str as NVARCHAR; every such
parameter is CAST to VARCHAR so SQL Server can seek the index instead of converting
the column row by row.
"""

import queue
import threading
import time
from contextlib import contextmanager
from typing import Any, Iterator

import pyodbc
from loguru import logger

from imdb_service.config import get_settings
from imdb_service.schema import (
    AKA_KEY_START,
    DOC_BEGIN,
    DOC_END,
    DOC_YEAR,
    LIVE,
    SEARCH_SLOTS,
    SEARCH_STATE_TABLE,
    TITLE_TYPE_CODES,
    TYPE_SLOTS,
    normalize_title,
    search_table,
)
from imdb_service.utils import parse_characters, parse_list_str

# IMDb separates the values of the akas "types" and "attributes" arrays with \x02.
AKA_ARRAY_SEP = "\x02"
SERIES_TYPES = ("tvseries", "tvminiseries")

ID = "CAST(? AS VARCHAR(16))"
CODE = "CAST(? AS VARCHAR(64))"

# Connections idle longer than this are checked with SELECT 1 before reuse
# (SQL Server restarts / network blips otherwise surface as a failed request).
_VALIDATE_AFTER_IDLE_SEC = 30.0


class DatabaseUnavailable(RuntimeError):
    """SQL Server could not be reached or rejected the login."""


class DataNotLoaded(RuntimeError):
    """The IMDB database is reachable but the tables have not been loaded yet."""


_pool: "queue.LifoQueue[tuple[pyodbc.Connection, float]] | None" = None
_pool_lock = threading.Lock()


def _get_pool() -> "queue.LifoQueue[tuple[pyodbc.Connection, float]]":
    global _pool
    if _pool is None:
        with _pool_lock:
            if _pool is None:
                _pool = queue.LifoQueue(maxsize=get_settings().SQL_POOL_SIZE)
    return _pool


def connect(autocommit: bool = True, query_timeout: int | None = None) -> pyodbc.Connection:
    """Open a new connection (used directly by ingest; the API goes through connection())."""
    settings = get_settings()
    try:
        conn = pyodbc.connect(settings.odbc_connection_string(), autocommit=autocommit, timeout=10)
    except pyodbc.Error as e:
        raise DatabaseUnavailable(_short_error(e)) from e
    conn.timeout = settings.SQL_QUERY_TIMEOUT if query_timeout is None else query_timeout
    return conn


def _short_error(e: Exception) -> str:
    # pyodbc messages repeat the driver prefix; the last bracketed part is the useful bit
    msg = str(e.args[1] if len(e.args) > 1 else e)
    return msg.split("]")[-1].strip() or msg


def _is_alive(conn: pyodbc.Connection) -> bool:
    try:
        conn.execute("SELECT 1").fetchone()
        return True
    except pyodbc.Error:
        return False


@contextmanager
def connection() -> Iterator[pyodbc.Connection]:
    """Borrow a pooled connection; returned to the pool unless a database error occurred."""
    pool = _get_pool()
    conn = None
    while conn is None:
        try:
            candidate, last_used = pool.get_nowait()
        except queue.Empty:
            conn = connect()
            break
        if time.monotonic() - last_used < _VALIDATE_AFTER_IDLE_SEC or _is_alive(candidate):
            conn = candidate
        else:
            _close_quietly(candidate)

    healthy = True
    try:
        yield conn
    except pyodbc.Error as e:
        healthy = False
        if _is_missing_object(e):
            raise DataNotLoaded("IMDb tables not loaded yet. Run ingest first.") from e
        raise
    except BaseException:
        healthy = False
        raise
    finally:
        if healthy:
            try:
                pool.put_nowait((conn, time.monotonic()))
            except queue.Full:
                _close_quietly(conn)
        else:
            _close_quietly(conn)


def close_pool() -> None:
    """Close idle pooled connections (API shutdown)."""
    pool = _pool
    if pool is None:
        return
    while True:
        try:
            conn, _ = pool.get_nowait()
        except queue.Empty:
            return
        _close_quietly(conn)


def _close_quietly(conn: pyodbc.Connection) -> None:
    try:
        conn.close()
    except Exception:
        pass


def _is_missing_object(e: pyodbc.Error) -> bool:
    # 42S02 = "Invalid object name" (table does not exist yet)
    return bool(e.args) and e.args[0] == "42S02"


def _rows(cur: pyodbc.Cursor) -> list[dict[str, Any]]:
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, row)) for row in cur.fetchall()]


def _one(cur: pyodbc.Cursor) -> dict[str, Any] | None:
    row = cur.fetchone()
    if row is None:
        return None
    return dict(zip([d[0] for d in cur.description], row))


def _like_escape(s: str) -> str:
    """Escape LIKE wildcards so user input matches literally."""
    return s.replace("[", "[[]").replace("%", "[%]").replace("_", "[_]")


# --- Status ---

def data_status() -> dict[str, Any]:
    """For /health: is SQL Server reachable, and are the live tables loaded?"""
    try:
        with connection() as conn:
            row = conn.execute(
                """
                IF OBJECT_ID(N'dbo.title_details', N'U') IS NULL
                    SELECT CAST(0 AS BIT) AS loaded
                ELSE
                    SELECT CAST(CASE WHEN EXISTS (SELECT 1 FROM dbo.title_details) THEN 1 ELSE 0 END AS BIT) AS loaded
                """
            ).fetchone()
            active, ready, building = conn.execute(_SEARCH_STATE_SQL).fetchone()
            search_index = "ready" if active and ready else ("building" if building else "missing")
            return {"database": "ok", "data_loaded": bool(row[0]), "search_index": search_index,
                    "search_rebuilding": bool(active and ready and building)}
    except (DatabaseUnavailable, pyodbc.Error) as e:
        logger.warning(f"health: database check failed: {e}")
        return {"database": "unavailable", "data_loaded": False, "search_index": "unknown",
                "search_rebuilding": False}


def get_dataset_version() -> str | None:
    """Return current dataset version id for cache invalidation (from dataset_version.json)."""
    from imdb_service.versioning import get_version_id
    v = get_version_id()
    return v if v != "no_data" else None


# --- Parameterized query helpers ---

# Active full-text slot (schema.py: dbo.title_search_a / _b); re-read at most once a minute.
_SEARCH_STATE_SQL = f"""
SET NOCOUNT ON;
DECLARE @active CHAR(1), @building CHAR(1);
IF OBJECT_ID(N'{SEARCH_STATE_TABLE}', N'U') IS NOT NULL
    SELECT @active = active_slot, @building = building_slot FROM {SEARCH_STATE_TABLE} WHERE id = 1;
SELECT @active,
       CASE WHEN OBJECTPROPERTY(OBJECT_ID(N'{LIVE}.title_search_' + @active, N'U'), 'TableHasActiveFulltextIndex') = 1
            THEN 1 ELSE 0 END,
       @building;
"""
_SLOT_CHECK_INTERVAL_SEC = 60.0
_slot_state: tuple[str | None, float] = (None, -_SLOT_CHECK_INTERVAL_SEC)

MAX_QUERY_TOKENS = 16
LEADING_ARTICLES = ("the", "a", "an")
_MAX_CANDIDATES = 2000


def _active_search_slot(conn: pyodbc.Connection, refresh: bool = False) -> str | None:
    global _slot_state
    slot, checked = _slot_state
    if not refresh and time.monotonic() - checked < _SLOT_CHECK_INTERVAL_SEC:
        return slot
    active, ready, _ = conn.execute(_SEARCH_STATE_SQL).fetchone()
    slot = active if active in SEARCH_SLOTS and ready == 1 else None
    _slot_state = (slot, time.monotonic())
    return slot


def search_tokens(text: str) -> list[str]:
    """
    Lower-cased words of text, normalized exactly like the indexed titles (schema.normalize_title):
    apostrophes dropped ("schindler's" -> "schindlers"), anything that is not a letter,
    combining mark or digit separates words.
    """
    return normalize_title(text).split()


def _prefix_phrase(words: list[str]) -> str:
    """NEAR operands for words in order, the last one a prefix: "dark", "kni*"."""
    return ", ".join([*(f'"{w}"' for w in words[:-1]), f'"{words[-1]}*"'])


def _tier_queries(tokens: list[str], year: int | None) -> list[tuple[int, str]]:
    """
    Full-text conditions per match tier (see schema.py for the indexed text):
      3 exact title         "xqbdark dark knight xqeknight"
      2 title starts with   NEAR(("xqbdark", "dark", "kni*"), 0, TRUE)   (one word: "xqbdar*")
      1 phrase anywhere     NEAR(("dark", "kni*"), 0, TRUE)               (two or more words)
      0 all words           "dark*" AND "kni*"
    A leading article is ignored on both sides: tiers 3 and 2 also accept the title with
    "the", "a" or "an" in front ("dark knight" is an exact match for "The Dark Knight", and
    "the dark knight" for "Dark Knight"), and tiers 1-0 leave a typed article out.
    Only the last word is a prefix in tiers 1-2. In tier 0 every word is, except one-letter
    words when longer ones exist (as prefixes they expand to a large share of the index).
    """
    ws = tokens[:MAX_QUERY_TOKENS]
    if len(ws) > 1 and ws[0] in LEADING_ARTICLES:
        ws = ws[1:]
    titles = [ws]
    if ws[0] not in LEADING_ARTICLES:  # a query that is only "the" gets no "The The" variants
        titles += [[article, *ws] for article in LEADING_ARTICLES]

    def exact(t: list[str]) -> str:
        return '"' + " ".join([DOC_BEGIN + t[0], *t, DOC_END + t[-1]]) + '"'

    def starts_with(t: list[str]) -> str:
        if len(t) == 1:
            return f'"{DOC_BEGIN}{t[0]}*"'
        return f'NEAR(("{DOC_BEGIN}{t[0]}", {_prefix_phrase(t)}), 0, TRUE)'

    tiers = [(3, " OR ".join(map(exact, titles))),
             (2, " OR ".join(map(starts_with, titles)))]
    if len(ws) > 1:
        tiers.append((1, f"NEAR(({_prefix_phrase(ws)}), 0, TRUE)"))
    longer = [w for w in ws if len(w) > 1] or ws
    tiers.append((0, " AND ".join(f'"{w}*"' for w in longer)))
    if year is not None:
        tiers = [(t, f'({cond}) AND "{DOC_YEAR}{year}"') for t, cond in tiers]
    return tiers


def search(
    conn: pyodbc.Connection,
    q: str,
    year: int | None,
    title_type: str | None,
    limit: int,
    include_akas: bool,
) -> list[dict[str, Any]]:
    """
    Search titles; optional year/type filter; optional akas.
    Rank: exact title (3) > title starts with the query (2) > title contains the query as a
    phrase (1) > title contains all query words (0), where a leading "The"/"A"/"An" on either
    side does not count ("dark knight" is exact for "The Dark Knight"); a match only through an alternate title
    (include_akas) ranks below a primary/original-title match of the same tier. Then numVotes,
    averageRating, startYear (desc).

    Uses the full-text index (words, accent- and punctuation-insensitive: "dark kni" finds
    "The Dark Knight", "amelie" finds "Amélie"). Until a search table is built, or for a query
    with no letters or digits, falls back to a substring scan.
    """
    q_clean = q.strip().lower() if q else ""
    if not q_clean:
        return []
    tokens = search_tokens(q_clean)
    if tokens:
        slot = _active_search_slot(conn)
        if slot:
            try:
                return _search_fulltext(conn, slot, tokens, year, title_type, limit, include_akas)
            except pyodbc.Error as e:
                if not _is_missing_object(e):
                    raise
                # The active slot was just switched and the old table dropped: re-read it.
                slot = _active_search_slot(conn, refresh=True)
                if slot:
                    return _search_fulltext(conn, slot, tokens, year, title_type, limit, include_akas)
    return _search_like(conn, q_clean, year, title_type, limit, include_akas)


def _type_year_filters(title_type: str | None, year: int | None) -> tuple[str, list[Any]]:
    filters = ""
    params: list[Any] = []
    if title_type and title_type != "any":
        filters += f" AND d.titleType = {CODE}"
        params.append(title_type)
    if year is not None:
        filters += " AND d.startYear = ?"
        params.append(year)
    return filters, params


def _search_fulltext(
    conn: pyodbc.Connection, slot: str, tokens: list[str], year: int | None,
    title_type: str | None, limit: int, include_akas: bool,
) -> list[dict[str, Any]]:
    """
    1. Candidates from the full-text index alone: the full-text key orders matches by
       popularity and encodes type and aka-ness, so tier, type filter and order need no row
       lookups (schema.py). The year filter is an indexed word.
    2. Look up only those candidates and rank them exactly with today's votes.
    If de-duplicating titles leaves fewer than limit, fetch more candidates.
    """
    table = f"{LIVE}.{search_table(slot)}"
    tiers = _tier_queries(tokens, year)
    branches = " UNION ALL ".join(
        f"SELECT [KEY] AS k, {tier} AS tier FROM CONTAINSTABLE({table}, doc, ?)" for tier, _ in tiers)
    where: list[str] = []
    where_params: list[Any] = []
    if title_type:
        code = TITLE_TYPE_CODES.get(title_type.lower())
        if code is None:
            return []
        where.append(f"k % {TYPE_SLOTS} = ?")
        where_params.append(code)
    if not include_akas:
        where.append(f"k < {AKA_KEY_START}")
    where_sql = ("WHERE " + " AND ".join(where)) if where else ""
    candidates_sql = (f"SELECT TOP (?) k, MAX(tier) AS tier FROM ({branches}) c {where_sql} "
                      f"GROUP BY k ORDER BY MAX(tier) DESC, k")
    details_sql = f"""
        SELECT s.id, s.tconst, s.is_aka, d.titleType, d.primaryTitle, d.startYear, d.genres,
               d.averageRating, d.numVotes
        FROM STRING_SPLIT(?, ',') j
        JOIN {table} s WITH (NOLOCK) ON s.id = CAST(j.value AS INT)
        JOIN {LIVE}.title_details d ON d.tconst = s.tconst
    """
    n = limit + 10 if not include_akas else 3 * limit + 10
    while True:
        candidates = conn.execute(candidates_sql, [n, *(c for _, c in tiers), *where_params]).fetchall()
        if not candidates:
            return []
        tier_by_key = {int(k): int(t) for k, t in candidates}
        rows = conn.execute(details_sql, ",".join(map(str, tier_by_key))).fetchall()
        results = _rank_candidates(rows, tier_by_key, title_type, year)
        if len(results) >= limit or len(candidates) < n or n >= _MAX_CANDIDATES:
            return results[:limit]
        n = min(n * 4, _MAX_CANDIDATES)


def _rank_candidates(rows: list, tier_by_key: dict[int, int], title_type: str | None,
                     year: int | None) -> list[dict[str, Any]]:
    best: dict[str, tuple[int, int, Any]] = {}
    for r in rows:
        # Re-check filters against today's title_details (the index may be a day behind)
        if title_type and (r.titleType or "").lower() != title_type.lower():
            continue
        if year is not None and r.startYear != year:
            continue
        tier = tier_by_key[r.id]
        score = tier * 2 + (0 if r.is_aka else 1)
        if r.tconst not in best or score > best[r.tconst][0]:
            best[r.tconst] = (score, tier, r)

    def order(item: tuple[int, int, Any]):
        score, _, r = item
        return (-score,
                -(r.numVotes if r.numVotes is not None else -1),
                -(r.averageRating if r.averageRating is not None else -1),
                -(r.startYear if r.startYear is not None else -1),
                r.tconst)

    return [
        {"tconst": r.tconst, "titleType": r.titleType, "primaryTitle": r.primaryTitle,
         "startYear": r.startYear, "genres": r.genres, "averageRating": r.averageRating,
         "numVotes": r.numVotes, "match_score": 0 if score % 2 == 0 else tier}
        for score, tier, r in sorted(best.values(), key=order)
    ]


def _search_like(
    conn: pyodbc.Connection, q_clean: str, year: int | None,
    title_type: str | None, limit: int, include_akas: bool,
) -> list[dict[str, Any]]:
    """Substring scan (the original semantics). Slow on a cold cache; fallback only."""
    like_contains = f"%{_like_escape(q_clean)}%"
    like_prefix = f"{_like_escape(q_clean)}%"
    filters, filter_params = _type_year_filters(title_type, year)

    akas_union = ""
    akas_params: list[Any] = []
    if include_akas:
        akas_union = "UNION SELECT a.titleId FROM dbo.title_akas a WHERE a.title_lc LIKE ?"
        akas_params.append(like_contains)

    # Candidates by lower-cased title (binary collation), then rank. Filters are applied to the
    # title candidates (index seek on titleType/startYear) and again to aka-only matches.
    sql = f"""
        WITH cand AS (
            SELECT d.tconst FROM dbo.title_details d
            WHERE (d.primaryTitle_lc LIKE ? OR d.originalTitle_lc LIKE ?) {filters}
            {akas_union}
        )
        SELECT TOP (?) d.tconst, d.titleType, d.primaryTitle, d.startYear, d.genres, d.averageRating, d.numVotes,
               CASE
                 WHEN d.primaryTitle_lc = ? OR d.originalTitle_lc = ? THEN 3
                 WHEN d.primaryTitle_lc LIKE ? OR d.originalTitle_lc LIKE ? THEN 2
                 WHEN d.primaryTitle_lc LIKE ? OR d.originalTitle_lc LIKE ? THEN 1
                 ELSE 0
               END AS match_score
        FROM cand c
        JOIN dbo.title_details d ON d.tconst = c.tconst
        WHERE 1 = 1 {filters}
        ORDER BY match_score DESC, d.numVotes DESC, d.averageRating DESC, d.startYear DESC
    """
    params: list[Any] = [like_contains, like_contains, *filter_params, *akas_params,
                         limit,
                         q_clean, q_clean, like_prefix, like_prefix, like_contains, like_contains,
                         *filter_params]
    return _rows(conn.execute(sql, params))


def get_title(conn: pyodbc.Connection, tconst: str) -> dict[str, Any] | None:
    """Get title basics + ratings + crew (directors, writers)."""
    return _one(conn.execute(
        f"""
        SELECT d.tconst, d.titleType, d.primaryTitle, d.originalTitle, d.isAdult, d.startYear, d.endYear,
               d.runtimeMinutes, d.genres, d.averageRating, d.numVotes, c.directors, c.writers
        FROM dbo.title_details d
        LEFT JOIN dbo.title_crew c ON d.tconst = c.tconst
        WHERE d.tconst = {ID}
        """,
        [tconst],
    ))


def get_episodes_for_series(conn: pyodbc.Connection, tconst: str, season: int | None, limit: int, offset: int) -> tuple[list[dict], int]:
    """Episodes for a series; optional season filter. Returns (rows, total)."""
    where = f"e.parentTconst = {ID}"
    params: list[Any] = [tconst]
    if season is not None:
        where += " AND e.seasonNumber = ?"
        params.append(season)

    total = conn.execute(f"SELECT COUNT(*) FROM dbo.title_episode e WHERE {where}", params).fetchone()[0]

    rows = _rows(conn.execute(
        f"""
        SELECT e.tconst, e.seasonNumber, e.episodeNumber, d.primaryTitle, d.startYear, d.runtimeMinutes
        FROM dbo.title_episode e
        LEFT JOIN dbo.title_details d ON e.tconst = d.tconst
        WHERE {where}
        ORDER BY CASE WHEN e.seasonNumber IS NULL THEN 1 ELSE 0 END, e.seasonNumber,
                 CASE WHEN e.episodeNumber IS NULL THEN 1 ELSE 0 END, e.episodeNumber,
                 e.tconst
        OFFSET ? ROWS FETCH NEXT ? ROWS ONLY
        """,
        [*params, offset, limit],
    ))
    return rows, total


def get_credits(
    conn: pyodbc.Connection,
    tconst: str,
    category: str | None,
    limit: int,
) -> list[dict[str, Any]]:
    """Cast/crew for title: principals joined with name_basics."""
    sql = f"""
        SELECT TOP (?) p.ordering, p.nconst, n.primaryName, p.category, p.job, p.characters
        FROM dbo.title_principals p
        JOIN dbo.name_basics n ON p.nconst = n.nconst
        WHERE p.tconst = {ID}
    """
    params: list[Any] = [limit, tconst]
    if category:
        sql += f" AND p.category = {CODE}"
        params.append(category)
    sql += " ORDER BY p.ordering ASC"
    return _rows(conn.execute(sql, params))


def get_person(conn: pyodbc.Connection, nconst: str) -> dict[str, Any] | None:
    """Person row plus knownForTitles expanded (basics+ratings)."""
    r = _one(conn.execute(
        f"SELECT nconst, primaryName, birthYear, deathYear, primaryProfession, knownForTitles "
        f"FROM dbo.name_basics WHERE nconst = {ID}",
        [nconst],
    ))
    if not r:
        return None
    kft = r.get("knownForTitles")
    tconsts = [x.strip() for x in kft.split(",") if x.strip()] if isinstance(kft, str) else []
    if not tconsts:
        r["knownForTitles_expanded"] = []
        return r
    placeholders = ",".join([ID] * len(tconsts))
    r["knownForTitles_expanded"] = _rows(conn.execute(
        f"SELECT tconst, primaryTitle, titleType, startYear, averageRating, numVotes "
        f"FROM dbo.title_details WHERE tconst IN ({placeholders})",
        tconsts,
    ))
    return r


def get_title_details(conn: pyodbc.Connection, tconst: str) -> dict[str, Any] | None:
    """
    Everything the datasets hold about one title, shaped like TitleDetailsResponse:
    basics + ratings, directors and writers with names, all principals, alternate titles,
    and for an episode its series, for a series its seasons. Plain JSON-able values, so the
    result can be cached as is.
    """
    t = get_title(conn, tconst)
    if not t:
        return None
    t["isAdult"] = bool(t.get("isAdult"))
    t["genres"] = parse_list_str(t.get("genres"))

    directors = list(dict.fromkeys(parse_list_str(t.get("directors"))))
    writers = list(dict.fromkeys(parse_list_str(t.get("writers"))))
    names: dict[str, str] = {}
    if directors or writers:
        names = dict(conn.execute(
            "SELECT nconst, primaryName FROM dbo.name_basics "
            "WHERE nconst IN (SELECT CAST(value AS VARCHAR(16)) FROM STRING_SPLIT(?, ','))",
            [",".join(directors + writers)],
        ).fetchall())
    t["directors"] = [{"nconst": n, "primaryName": names.get(n)} for n in directors]
    t["writers"] = [{"nconst": n, "primaryName": names.get(n)} for n in writers]

    t["cast_crew"] = [
        {**r, "characters": parse_characters(r.get("characters"))}
        for r in _rows(conn.execute(
            f"""
            SELECT p.ordering, p.nconst, n.primaryName, p.category, p.job, p.characters
            FROM dbo.title_principals p
            JOIN dbo.name_basics n ON p.nconst = n.nconst
            WHERE p.tconst = {ID}
            ORDER BY p.ordering
            """,
            [tconst],
        ))
    ]

    t["akas"] = [
        {
            "title": r["title"],
            "region": r["region"],
            "language": r["language"],
            "types": parse_list_str(r["types"], AKA_ARRAY_SEP),
            "attributes": parse_list_str(r["attributes"], AKA_ARRAY_SEP),
            "isOriginalTitle": bool(r["isOriginalTitle"]),
        }
        for r in _rows(conn.execute(
            f"SELECT title, region, language, types, attributes, isOriginalTitle "
            f"FROM dbo.title_akas WHERE titleId = {ID} ORDER BY ordering",
            [tconst],
        ))
    ]

    title_type = str(t.get("titleType") or "").lower()
    t["series"] = None
    if title_type == "tvepisode":
        t["series"] = _one(conn.execute(
            f"""
            SELECT e.parentTconst AS tconst, d.primaryTitle, e.seasonNumber, e.episodeNumber
            FROM dbo.title_episode e
            LEFT JOIN dbo.title_details d ON d.tconst = e.parentTconst
            WHERE e.tconst = {ID}
            """,
            [tconst],
        ))
    t["seasons"] = get_season_summary(conn, tconst) if title_type in SERIES_TYPES else []
    t["episodes_count"] = sum(s["episode_count"] for s in t["seasons"]) if t["seasons"] else None
    return t


def get_season_summary(conn: pyodbc.Connection, tconst: str) -> list[dict[str, Any]]:
    """Count of episodes per season for a series."""
    rows = conn.execute(
        f"""
        SELECT seasonNumber, COUNT(*) AS episode_count
        FROM dbo.title_episode
        WHERE parentTconst = {ID}
        GROUP BY seasonNumber
        ORDER BY CASE WHEN seasonNumber IS NULL THEN 1 ELSE 0 END, seasonNumber
        """,
        [tconst],
    ).fetchall()
    return [{"seasonNumber": r[0], "episode_count": r[1]} for r in rows]
