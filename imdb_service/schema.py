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

Search: dbo.title_search holds every distinct lower-cased title per tconst (primary, original
and alternate titles) under a full-text index. Unlike the tables above it is persistent: a
full-text index cannot move between schemas, and fully repopulating ~50M rows takes hours.
Ingest MERGEs it with the freshly loaded data after each swap; full-text change tracking
(AUTO) then re-indexes just the changed rows in the background.
"""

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
       b.runtimeMinutes, b.genres, r.averageRating, r.numVotes, b.primaryTitle_lc, b.originalTitle_lc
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

FT_CATALOG = "imdb_ft"
SEARCH_TABLE = f"{LIVE}.title_search"

CREATE_FT_CATALOG = f"""
IF NOT EXISTS (SELECT 1 FROM sys.fulltext_catalogs WHERE name = N'{FT_CATALOG}')
    CREATE FULLTEXT CATALOG [{FT_CATALOG}] WITH ACCENT_SENSITIVITY = OFF
"""

CREATE_SEARCH_TABLE = f"""
CREATE TABLE {SEARCH_TABLE} (
    id         INT IDENTITY(1,1) NOT NULL,
    tconst     VARCHAR(16)    NOT NULL,
    title      NVARCHAR(2000) COLLATE {SEARCH_COLLATION} NOT NULL,  -- lower-cased
    title_hash BINARY(16)     NOT NULL,                             -- MD5(title): sync key
    is_aka     BIT            NOT NULL,                             -- 0 = primary/original title
    CONSTRAINT PK_title_search PRIMARY KEY CLUSTERED (id) {PAGE}
)
"""

CREATE_SEARCH_KEY_INDEX = (
    f"CREATE UNIQUE INDEX UX_title_search_key ON {SEARCH_TABLE} (tconst, title_hash) INCLUDE (is_aka) {PAGE}"
)

# Neutral word breaker (titles are in every language), no stoplist so "the"/"a" are searchable.
CREATE_SEARCH_FT_INDEX = f"""
CREATE FULLTEXT INDEX ON {SEARCH_TABLE} (title LANGUAGE 0)
    KEY INDEX PK_title_search ON [{FT_CATALOG}]
    WITH (CHANGE_TRACKING = AUTO, STOPLIST = OFF)
"""

# Every distinct (tconst, lower-cased title) from the live tables. A title that is the
# primary or original title is not an aka, even if it also appears in title.akas.
BUILD_SEARCH_SOURCE = f"""
SELECT tconst, title, CAST(HASHBYTES('MD5', title) AS BINARY(16)) AS title_hash,
       CAST(MIN(is_aka) AS BIT) AS is_aka
INTO {STAGE}.title_search_src
FROM (
    SELECT tconst, primaryTitle_lc AS title, 0 AS is_aka
    FROM {LIVE}.title_details WHERE primaryTitle_lc IS NOT NULL
    UNION ALL
    SELECT tconst, originalTitle_lc, 0
    FROM {LIVE}.title_details
    WHERE originalTitle_lc IS NOT NULL AND (primaryTitle_lc IS NULL OR originalTitle_lc <> primaryTitle_lc)
    UNION ALL
    SELECT titleId, title_lc, 1
    FROM {LIVE}.title_akas WHERE title_lc IS NOT NULL
) t
GROUP BY tconst, title
"""

INDEX_SEARCH_SOURCE = (
    f"CREATE UNIQUE CLUSTERED INDEX CX_title_search_src ON {STAGE}.title_search_src (tconst, title_hash)"
)

FILL_SEARCH_TABLE = f"""
INSERT INTO {SEARCH_TABLE} WITH (TABLOCK) (tconst, title, title_hash, is_aka)
SELECT tconst, title, title_hash, is_aka FROM {STAGE}.title_search_src
"""

# One merge-join pass over both (tconst, title_hash)-ordered sides; returns change counts.
# No TABLOCK: the API keeps searching while this runs (it reads title_search WITH (NOLOCK)).
MERGE_SEARCH_TABLE = f"""
SET NOCOUNT ON;
DECLARE @changes TABLE (action NVARCHAR(10) NOT NULL);
MERGE {SEARCH_TABLE} AS s
USING {STAGE}.title_search_src AS n
   ON s.tconst = n.tconst AND s.title_hash = n.title_hash
WHEN MATCHED AND s.is_aka <> n.is_aka THEN
    UPDATE SET is_aka = n.is_aka
WHEN NOT MATCHED BY TARGET THEN
    INSERT (tconst, title, title_hash, is_aka) VALUES (n.tconst, n.title, n.title_hash, n.is_aka)
WHEN NOT MATCHED BY SOURCE THEN
    DELETE
OUTPUT $action INTO @changes;
SELECT action, COUNT(*) FROM @changes GROUP BY action;
"""
