"""
SQL Server schema for the IMDB database: one spec per IMDb TSV file drives the staging
DDL, the TSV -> bcp transform, and the final indexes.

Layout:
  stage.*   tables being (re)loaded by ingest (bcp into heaps, then indexed)
  dbo.*     live tables the API reads; replaced atomically via ALTER SCHEMA ... TRANSFER
  retired.* previous live tables, dropped right after a swap

Live tables: title_details (title.basics + title.ratings), title_principals, title_crew,
title_episode, name_basics, title_akas; plus views dbo.title_basics / dbo.title_ratings
and the dbo.ingest_runs log.

Search: dbo.title_search_a / _b hold every distinct normalized title per tconst (primary,
original and alternate titles) under a full-text index whose key encodes the ranking order;
dbo.search_state names the active one. Unlike the tables above they are not swapped through
stage: a full-text index cannot move between schemas and populating ~50M rows takes hours.
Ingest syncs the active slot incrementally after each load and rebuilds into the other slot
every SEARCH_REBUILD_DAYS (see the full-text section below).
"""

import re
import unicodedata
from dataclasses import dataclass, field

STAGE = "stage"
LIVE = "dbo"
RETIRED = "retired"

# Binary collation for the lower-cased search columns: byte-wise LIKE is much faster
# than a case-insensitive linguistic comparison, and the values are already lower-cased.
SEARCH_COLLATION = "Latin1_General_100_BIN2"


@dataclass(frozen=True)
class Col:
    name: str
    sql_type: str
    kind: str = "str"          # str | int | bit | float
    max_len: int | None = None  # str: column length in UTF-16 units (values are trimmed to fit)
    max_int: int | None = None  # int: values above this become NULL
    lower_of: str | None = None  # derived column: lower-cased copy of this source column
    norm_of: str | None = None   # derived column: normalize_title() of this source column (search)


@dataclass(frozen=True)
class SourceTable:
    source: str                 # IMDb file name without .tsv.gz
    table: str                  # staging table name
    header: tuple[str, ...]     # expected TSV header (guards against IMDb format changes)
    columns: tuple[Col, ...]    # output/table column order
    optional: bool = False      # title.akas (ENABLE_AKAS)


SMALLINT_MAX = 32767
INT_MAX = 2_147_483_647

TITLE_BASICS = SourceTable(
    source="title.basics",
    table="title_basics",
    header=("tconst", "titleType", "primaryTitle", "originalTitle", "isAdult",
            "startYear", "endYear", "runtimeMinutes", "genres"),
    columns=(
        Col("tconst", "VARCHAR(16) NOT NULL", max_len=16),
        Col("titleType", "VARCHAR(32) NULL", max_len=32),
        Col("primaryTitle", "NVARCHAR(1000) NULL", max_len=1000),
        Col("originalTitle", "NVARCHAR(1000) NULL", max_len=1000),
        Col("isAdult", "BIT NOT NULL", kind="bit"),
        Col("startYear", "SMALLINT NULL", kind="int", max_int=SMALLINT_MAX),
        Col("endYear", "SMALLINT NULL", kind="int", max_int=SMALLINT_MAX),
        Col("runtimeMinutes", "INT NULL", kind="int", max_int=INT_MAX),
        Col("genres", "VARCHAR(256) NULL", max_len=256),
        Col("primaryTitle_lc", f"NVARCHAR(1000) COLLATE {SEARCH_COLLATION} NULL", max_len=1000, lower_of="primaryTitle"),
        Col("originalTitle_lc", f"NVARCHAR(1000) COLLATE {SEARCH_COLLATION} NULL", max_len=1000, lower_of="originalTitle"),
        Col("primaryTitle_norm", f"NVARCHAR(1000) COLLATE {SEARCH_COLLATION} NULL", max_len=1000, norm_of="primaryTitle"),
        Col("originalTitle_norm", f"NVARCHAR(1000) COLLATE {SEARCH_COLLATION} NULL", max_len=1000, norm_of="originalTitle"),
    ),
)

TITLE_RATINGS = SourceTable(
    source="title.ratings",
    table="title_ratings",
    header=("tconst", "averageRating", "numVotes"),
    columns=(
        Col("tconst", "VARCHAR(16) NOT NULL", max_len=16),
        Col("averageRating", "FLOAT NULL", kind="float"),
        Col("numVotes", "INT NULL", kind="int", max_int=INT_MAX),
    ),
)

TITLE_PRINCIPALS = SourceTable(
    source="title.principals",
    table="title_principals",
    header=("tconst", "ordering", "nconst", "category", "job", "characters"),
    columns=(
        Col("tconst", "VARCHAR(16) NOT NULL", max_len=16),
        Col("ordering", "SMALLINT NOT NULL", kind="int", max_int=SMALLINT_MAX),
        Col("nconst", "VARCHAR(16) NOT NULL", max_len=16),
        Col("category", "VARCHAR(64) NULL", max_len=64),
        Col("job", "NVARCHAR(1000) NULL", max_len=1000),
        Col("characters", "NVARCHAR(2000) NULL", max_len=2000),
    ),
)

TITLE_CREW = SourceTable(
    source="title.crew",
    table="title_crew",
    header=("tconst", "directors", "writers"),
    columns=(
        Col("tconst", "VARCHAR(16) NOT NULL", max_len=16),
        Col("directors", "VARCHAR(MAX) NULL"),
        Col("writers", "VARCHAR(MAX) NULL"),
    ),
)

TITLE_EPISODE = SourceTable(
    source="title.episode",
    table="title_episode",
    header=("tconst", "parentTconst", "seasonNumber", "episodeNumber"),
    columns=(
        Col("tconst", "VARCHAR(16) NOT NULL", max_len=16),
        Col("parentTconst", "VARCHAR(16) NULL", max_len=16),
        Col("seasonNumber", "INT NULL", kind="int", max_int=INT_MAX),
        Col("episodeNumber", "INT NULL", kind="int", max_int=INT_MAX),
    ),
)

NAME_BASICS = SourceTable(
    source="name.basics",
    table="name_basics",
    header=("nconst", "primaryName", "birthYear", "deathYear", "primaryProfession", "knownForTitles"),
    columns=(
        Col("nconst", "VARCHAR(16) NOT NULL", max_len=16),
        Col("primaryName", "NVARCHAR(500) NULL", max_len=500),
        Col("birthYear", "SMALLINT NULL", kind="int", max_int=SMALLINT_MAX),
        Col("deathYear", "SMALLINT NULL", kind="int", max_int=SMALLINT_MAX),
        Col("primaryProfession", "VARCHAR(256) NULL", max_len=256),
        Col("knownForTitles", "VARCHAR(256) NULL", max_len=256),
    ),
)

TITLE_AKAS = SourceTable(
    source="title.akas",
    table="title_akas",
    header=("titleId", "ordering", "title", "region", "language", "types", "attributes", "isOriginalTitle"),
    columns=(
        Col("titleId", "VARCHAR(16) NOT NULL", max_len=16),
        Col("ordering", "SMALLINT NOT NULL", kind="int", max_int=SMALLINT_MAX),
        Col("title", "NVARCHAR(2000) NULL", max_len=2000),
        Col("region", "VARCHAR(16) NULL", max_len=16),
        Col("language", "VARCHAR(16) NULL", max_len=16),
        Col("types", "NVARCHAR(200) NULL", max_len=200),
        Col("attributes", "NVARCHAR(400) NULL", max_len=400),
        Col("isOriginalTitle", "BIT NOT NULL", kind="bit"),
        Col("title_lc", f"NVARCHAR(2000) COLLATE {SEARCH_COLLATION} NULL", max_len=2000, lower_of="title"),
        Col("title_norm", f"NVARCHAR(2000) COLLATE {SEARCH_COLLATION} NULL", max_len=2000, norm_of="title"),
    ),
    optional=True,
)

# Load order: largest first, so the transform of the next file overlaps the slow bcp.
SOURCE_TABLES: tuple[SourceTable, ...] = (
    TITLE_PRINCIPALS,
    TITLE_AKAS,
    NAME_BASICS,
    TITLE_BASICS,
    TITLE_CREW,
    TITLE_EPISODE,
    TITLE_RATINGS,
)

# Live tables, in swap order, and the indexes built on each before it goes live.
PAGE = "WITH (DATA_COMPRESSION = PAGE)"


@dataclass(frozen=True)
class LiveTable:
    name: str
    primary_key: tuple[str, ...]
    indexes: tuple[str, ...] = field(default_factory=tuple)  # "{s}" -> schema placeholder


LIVE_TABLES: tuple[LiveTable, ...] = (
    LiveTable(
        "title_details", ("tconst",),
        indexes=(
            # LIKE fallback for search (no full-text index yet / query without word characters):
            # seek on type/year when filtered; otherwise a narrow scan of the lower-cased titles.
            "CREATE INDEX IX_title_details_search ON {s}.title_details (titleType, startYear) "
            "INCLUDE (primaryTitle_lc, originalTitle_lc, numVotes) " + PAGE,
        ),
    ),
    LiveTable("title_principals", ("tconst", "ordering")),
    LiveTable("title_crew", ("tconst",)),
    LiveTable(
        "title_episode", ("tconst",),
        indexes=(
            "CREATE INDEX IX_title_episode_parent ON {s}.title_episode (parentTconst, seasonNumber, episodeNumber) " + PAGE,
        ),
    ),
    LiveTable("name_basics", ("nconst",)),
    LiveTable("title_akas", ("titleId", "ordering")),
)

# title_details = title.basics LEFT JOIN title.ratings (built in stage, basics/ratings then dropped)
BUILD_TITLE_DETAILS = f"""
SELECT b.tconst, b.titleType, b.primaryTitle, b.originalTitle, b.isAdult, b.startYear, b.endYear,
       b.runtimeMinutes, b.genres, r.averageRating, r.numVotes, b.primaryTitle_lc, b.originalTitle_lc,
       b.primaryTitle_norm, b.originalTitle_norm
INTO {STAGE}.title_details
FROM {STAGE}.title_basics b
LEFT JOIN {STAGE}.title_ratings r ON r.tconst = b.tconst
"""

# Convenience views so the raw IMDb shapes are still queryable.
VIEWS = (
    f"""CREATE OR ALTER VIEW {LIVE}.title_basics AS
SELECT tconst, titleType, primaryTitle, originalTitle, isAdult, startYear, endYear, runtimeMinutes, genres
FROM {LIVE}.title_details""",
    f"""CREATE OR ALTER VIEW {LIVE}.title_ratings AS
SELECT tconst, averageRating, numVotes
FROM {LIVE}.title_details
WHERE averageRating IS NOT NULL""",
)

INGEST_RUNS_DDL = f"""
IF OBJECT_ID(N'{LIVE}.ingest_runs', N'U') IS NULL
CREATE TABLE {LIVE}.ingest_runs (
    id              INT IDENTITY(1,1) NOT NULL CONSTRAINT PK_ingest_runs PRIMARY KEY,
    build_id        VARCHAR(32)   NOT NULL,
    started_at      DATETIME2(0)  NOT NULL,
    finished_at     DATETIME2(0)  NULL,
    status          VARCHAR(16)   NOT NULL,   -- running | success | failed | skipped
    row_counts      NVARCHAR(MAX) NULL,       -- JSON {{table: rows}}
    source_manifest NVARCHAR(MAX) NULL,       -- JSON etag/last-modified per file
    error           NVARCHAR(MAX) NULL
)
"""


def create_stage_table_sql(spec: SourceTable) -> str:
    cols = ",\n    ".join(f"[{c.name}] {c.sql_type}" for c in spec.columns)
    return f"CREATE TABLE {STAGE}.[{spec.table}] (\n    {cols}\n)"


def primary_key_sql(t: LiveTable, schema: str = STAGE) -> str:
    cols = ", ".join(f"[{c}]" for c in t.primary_key)
    return (f"ALTER TABLE {schema}.[{t.name}] ADD CONSTRAINT [PK_{t.name}] "
            f"PRIMARY KEY CLUSTERED ({cols}) {PAGE}")




# --- Full-text title search ----------------------------------------------------------
#
# One row per distinct (tconst, normalized title): primary, original and alternate titles.
# The full-text index answers which rows match; everything needed to rank and filter the
# matches is packed into the row's full-text key, so a search reads only the full-text index
# plus the handful of rows it returns (no per-match lookups, which on an HDD with Express's
# small buffer pool cost seconds per thousand matches):
#
#   id = seq * TYPE_SLOTS + type_code
#   seq: primary/original titles 1.. in popularity order (numVotes, averageRating, startYear
#        desc), alternate titles from AKA_SEQ_START.. in the same order. Ordering matches by
#        id = alternate titles last, most popular first.
#   type_code: TITLE_TYPE_CODES[titleType] ("[KEY] % 16 = code" filters by type).
#
# Indexed text (column doc) for "The Dark Knight" (2008):  xqbthe the dark knight xqeknight xqy2008
#   xqb<first word> / xqe<last word> mark where the title starts and ends (exact and
#   starts-with matches become phrase queries); xqy<year> filters by year.
#   Fused onto real words so each marker is as selective as the word itself.
#
# Ranking order drifts as votes change, so the table is rebuilt every SEARCH_REBUILD_DAYS
# into the other of two slots (title_search_a / _b) while the current one keeps serving; the
# API reads the active slot from dbo.search_state. In between, ingest syncs the active slot
# incrementally (new titles get ids after the current maximum of their range).

FT_CATALOG = "imdb_ft"
SEARCH_SLOTS = ("a", "b")
SEARCH_STATE_TABLE = f"{LIVE}.search_state"

TYPE_SLOTS = 16
TITLE_TYPE_CODES: dict[str, int] = {
    "movie": 1, "tvseries": 2, "tvepisode": 3, "short": 4, "video": 5, "tvmovie": 6,
    "tvminiseries": 7, "tvspecial": 8, "videogame": 9, "tvshort": 10, "tvpilot": 11,
}  # anything else: 0
AKA_SEQ_START = 60_000_000                 # ~13M primary/original titles today
MAX_SEQ = INT_MAX // TYPE_SLOTS            # 134,217,727 (~36M alternate titles today)
AKA_KEY_START = AKA_SEQ_START * TYPE_SLOTS

DOC_BEGIN = "xqb"
DOC_END = "xqe"
DOC_YEAR = "xqy"

# Apostrophes are dropped (schindler's -> schindlers), any other run of characters that are
# not letters, marks or digits becomes one space. Done in Python by normalize_title(), both
# for the indexed titles (ingest transform -> *_norm columns) and for queries
# (db.search_tokens): never with SQL Server's REGEXP_REPLACE, which on Express under memory
# pressure (right after a nightly load) slowed to ~240 rows/s and hung the sync for hours.
APOSTROPHES = "'’ʼ`´"
_DROP_APOSTROPHES = {ord(c): None for c in APOSTROPHES}
_ASCII_NON_WORD = re.compile(r"[^a-z0-9]+")


def normalize_title(text: str) -> str:
    """Lower-cased words of text joined by single spaces ("Schindler's List!" -> "schindlers list")."""
    s = text.lower().translate(_DROP_APOSTROPHES)
    if s.isascii():
        return _ASCII_NON_WORD.sub(" ", s).strip()
    out: list[str] = []
    gap = False
    for ch in s:
        if unicodedata.category(ch)[0] in "LMN":
            if gap and out:
                out.append(" ")
            gap = False
            out.append(ch)
        else:
            gap = True
    return "".join(out)


def search_table(slot: str) -> str:
    if slot not in SEARCH_SLOTS:
        raise ValueError(f"unknown search slot {slot!r}")
    return f"title_search_{slot}"


_TYPE_CODE_SQL = ("CASE LOWER(d.titleType) "
                  + " ".join(f"WHEN '{k}' THEN {v}" for k, v in TITLE_TYPE_CODES.items())
                  + " ELSE 0 END")

SEARCH_STATE_DDL = f"""
IF OBJECT_ID(N'{SEARCH_STATE_TABLE}', N'U') IS NULL
CREATE TABLE {SEARCH_STATE_TABLE} (
    id               TINYINT      NOT NULL CONSTRAINT PK_search_state PRIMARY KEY CONSTRAINT CK_search_state_one CHECK (id = 1),
    active_slot      CHAR(1)      NULL,     -- slot the API searches
    built_at         DATETIME2(0) NULL,     -- when the active slot was fully rebuilt (ranking order)
    building_slot    CHAR(1)      NULL,     -- slot being rebuilt, if any
    building_started DATETIME2(0) NULL
);
IF NOT EXISTS (SELECT 1 FROM {SEARCH_STATE_TABLE}) INSERT INTO {SEARCH_STATE_TABLE} (id) VALUES (1);
"""

CREATE_FT_CATALOG = f"""
IF NOT EXISTS (SELECT 1 FROM sys.fulltext_catalogs WHERE name = N'{FT_CATALOG}')
    CREATE FULLTEXT CATALOG [{FT_CATALOG}] WITH ACCENT_SENSITIVITY = OFF
"""

SEARCH_NORM = f"{STAGE}.title_search_norm"
SEARCH_SOURCE = f"{STAGE}.title_search_src"

# Step 1: every normalized title (primary, original if different, alternate), as a plain heap.
# The *_norm columns are computed by normalize_title() in the ingest transform (an empty
# result loads as NULL), so no per-row string work happens in SQL Server.
BUILD_SEARCH_NORM = f"""
SELECT tconst, norm, is_aka
INTO {SEARCH_NORM}
FROM (
    SELECT tconst, primaryTitle_norm AS norm, CAST(0 AS TINYINT) AS is_aka
    FROM {LIVE}.title_details WHERE primaryTitle_norm IS NOT NULL
    UNION ALL
    SELECT tconst, originalTitle_norm, CAST(0 AS TINYINT)
    FROM {LIVE}.title_details
    WHERE originalTitle_norm IS NOT NULL AND (primaryTitle_norm IS NULL OR originalTitle_norm <> primaryTitle_norm)
    UNION ALL
    SELECT titleId, title_norm, CAST(1 AS TINYINT)
    FROM {LIVE}.title_akas WHERE title_norm IS NOT NULL
) raw
"""

# Step 2: every distinct (tconst, normalized title) of a title in title_details, with its
# document, ranking inputs and type. A title that is the primary or original title is not an
# aka, even if it also appears in title.akas.
BUILD_SEARCH_SOURCE = f"""
WITH titles AS (
    SELECT tconst, norm, CAST(MIN(is_aka) AS BIT) AS is_aka
    FROM {SEARCH_NORM}
    GROUP BY tconst, norm
)
SELECT t.tconst, t.is_aka, {_TYPE_CODE_SQL} AS type_code,
       d.numVotes, d.averageRating, d.startYear,
       x.doc, CAST(HASHBYTES('MD5', x.doc) AS BINARY(16)) AS doc_hash
INTO {SEARCH_SOURCE}
FROM titles t
JOIN {LIVE}.title_details d ON d.tconst = t.tconst
CROSS APPLY (SELECT CAST(CONCAT(
        N'{DOC_BEGIN}', LEFT(t.norm, CHARINDEX(N' ', t.norm + N' ') - 1), N' ',
        t.norm,
        N' {DOC_END}', RIGHT(t.norm, CHARINDEX(N' ', REVERSE(t.norm) + N' ') - 1),
        CASE WHEN d.startYear IS NOT NULL THEN CONCAT(N' {DOC_YEAR}', d.startYear) END
    ) AS NVARCHAR(4000)) AS doc) x
"""

INDEX_SEARCH_SOURCE = f"CREATE UNIQUE CLUSTERED INDEX CX_title_search_src ON {SEARCH_SOURCE} (tconst, doc_hash)"

SEARCH_SOURCE_COUNTS = f"SELECT SUM(CASE WHEN is_aka = 0 THEN 1 ELSE 0 END), SUM(CASE WHEN is_aka = 1 THEN 1 ELSE 0 END) FROM {SEARCH_SOURCE}"

_RANK_ORDER = "numVotes DESC, averageRating DESC, startYear DESC, tconst, doc_hash"


def create_search_table_sql(slot: str) -> str:
    t = search_table(slot)
    return f"""
CREATE TABLE {LIVE}.{t} (
    id       INT            NOT NULL,   -- full-text key: seq * {TYPE_SLOTS} + type_code (see schema.py)
    tconst   VARCHAR(16)    NOT NULL,
    doc_hash BINARY(16)     NOT NULL,   -- MD5(doc): sync key
    is_aka   BIT            NOT NULL,   -- 0 = primary/original title
    doc      NVARCHAR(4000) NOT NULL,   -- indexed text (normalized title + markers)
    CONSTRAINT PK_{t} PRIMARY KEY CLUSTERED (id) {PAGE}
)"""


def fill_search_table_sql(slot: str) -> str:
    return f"""
INSERT INTO {LIVE}.{search_table(slot)} WITH (TABLOCK) (id, tconst, doc_hash, is_aka, doc)
SELECT (CASE WHEN is_aka = 1 THEN {AKA_SEQ_START} ELSE 1 END
        + ROW_NUMBER() OVER (PARTITION BY is_aka ORDER BY {_RANK_ORDER}) - 1) * {TYPE_SLOTS} + type_code,
       tconst, doc_hash, is_aka, doc
FROM {SEARCH_SOURCE}"""


def search_key_index_sql(slot: str) -> str:
    t = search_table(slot)
    return f"CREATE UNIQUE INDEX UX_{t} ON {LIVE}.{t} (tconst, doc_hash) INCLUDE (is_aka) {PAGE}"


def search_ft_index_sql(slot: str) -> str:
    # Neutral word breaker (titles are in every language), no stoplist so "the"/"a" are searchable.
    t = search_table(slot)
    return f"""
CREATE FULLTEXT INDEX ON {LIVE}.{t} (doc LANGUAGE 0)
    KEY INDEX PK_{t} ON [{FT_CATALOG}]
    WITH (CHANGE_TRACKING = AUTO, STOPLIST = OFF)"""


SEARCH_KEYS_EXHAUSTED = 50_101


def sync_search_table_sql(slot: str) -> str:
    """
    Incremental sync of a slot with stage.title_search_src: delete rows whose title, year, type
    or aka flag changed or that are gone, insert new ones with ids after the current maximum of
    their range (ranked among themselves). Returns one row: deleted, inserted.
    """
    t = f"{LIVE}.{search_table(slot)}"
    return f"""
SET NOCOUNT ON;
SET XACT_ABORT ON;
DECLARE @deleted INT, @inserted INT, @next_title INT, @next_aka INT, @new_titles INT, @new_akas INT;
DELETE t FROM {t} t
WHERE NOT EXISTS (SELECT 1 FROM {SEARCH_SOURCE} s
                  WHERE s.tconst = t.tconst AND s.doc_hash = t.doc_hash
                    AND s.is_aka = t.is_aka AND s.type_code = t.id % {TYPE_SLOTS});
SET @deleted = @@ROWCOUNT;
SELECT @next_title = ISNULL(MAX(id) / {TYPE_SLOTS}, 0) + 1 FROM {t} WHERE id < {AKA_KEY_START};
SELECT @next_aka = ISNULL(MAX(id) / {TYPE_SLOTS}, {AKA_SEQ_START - 1}) + 1 FROM {t} WHERE id >= {AKA_KEY_START};
SELECT @new_titles = SUM(CASE WHEN s.is_aka = 0 THEN 1 ELSE 0 END), @new_akas = SUM(CASE WHEN s.is_aka = 1 THEN 1 ELSE 0 END)
FROM {SEARCH_SOURCE} s WHERE NOT EXISTS (SELECT 1 FROM {t} x WHERE x.tconst = s.tconst AND x.doc_hash = s.doc_hash);
IF @next_title + ISNULL(@new_titles, 0) >= {AKA_SEQ_START} OR @next_aka + ISNULL(@new_akas, 0) > {MAX_SEQ}
    THROW {SEARCH_KEYS_EXHAUSTED}, 'search table id range exhausted; full rebuild needed', 1;
INSERT INTO {t} (id, tconst, doc_hash, is_aka, doc)
SELECT (CASE WHEN s.is_aka = 1 THEN @next_aka ELSE @next_title END
        + ROW_NUMBER() OVER (PARTITION BY s.is_aka ORDER BY {_RANK_ORDER.replace('tconst', 's.tconst').replace('doc_hash', 's.doc_hash')}) - 1) * {TYPE_SLOTS} + s.type_code,
       s.tconst, s.doc_hash, s.is_aka, s.doc
FROM {SEARCH_SOURCE} s
WHERE NOT EXISTS (SELECT 1 FROM {t} x WHERE x.tconst = s.tconst AND x.doc_hash = s.doc_hash);
SET @inserted = @@ROWCOUNT;
SELECT @deleted AS deleted, @inserted AS inserted;
"""
