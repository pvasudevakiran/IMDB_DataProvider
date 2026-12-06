"""Configuration via pydantic-settings with .env support."""

from functools import lru_cache
from pathlib import Path
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Paths (optional overrides for Docker volume layout; default derived from DATA_DIR)
    DATA_DIR: Path = Field(default=Path("./data"), description="Base data directory")
    LOG_DIR: Path = Field(default=Path("./logs"), description="Log directory")
    DOWNLOAD_DIR: Path | None = Field(default=None, description="Downloads and manifest; default DATA_DIR/tsv")
    TMP_DIR: Path | None = Field(default=None, description="Scratch space for bcp load files; default DATA_DIR/tmp")
    META_DIR: Path | None = Field(default=None, description="Version and lock files; default DATA_DIR")

    # SQL Server (database holds all IMDb tables; see sql/00_create_database.sql)
    SQL_SERVER_HOST: str = Field(default="localhost", description="SQL Server host")
    SQL_SERVER_PORT: int = Field(default=1433, description="SQL Server TCP port")
    SQL_SERVER_DATABASE: str = Field(default="IMDB", description="Database name")
    SQL_SERVER_USER: str = Field(default="imdb_app", description="SQL login")
    SQL_SERVER_PASSWORD: str = Field(default="", description="SQL login password")
    SQL_SERVER_DRIVER: str = Field(default="ODBC Driver 18 for SQL Server", description="ODBC driver name")
    SQL_SERVER_TRUST_CERT: bool = Field(default=True, description="Trust the server's (self-signed) TLS certificate")
    SQL_POOL_SIZE: int = Field(default=8, ge=1, description="Max idle pooled connections per worker")
    SQL_QUERY_TIMEOUT: int = Field(default=30, ge=0, description="API query timeout seconds (0 = none)")
    BCP_PATH: str = Field(default="/opt/mssql-tools18/bin/bcp", description="Path to the bcp bulk-copy utility")
    BCP_BATCH_SIZE: int = Field(default=100_000, ge=1000, description="Rows per bcp batch")

    # IMDb dataset
    IMDB_BASE_URL: str = Field(
        default="https://datasets.imdbws.com/",
        description="Base URL for IMDb TSV datasets",
    )
    ENABLE_AKAS: bool = Field(default=True, description="Include title.akas for alternate titles")

    # Scheduler (for documentation; actual schedule is cron/systemd)
    UPDATE_TIME: str = Field(
        default="22:00",
        description="Default update time (e.g. 22:00 for 10 PM)",
    )
    UPDATE_TZ: str = Field(default="Asia/Kolkata", description="Timezone for update time")

    # API
    MAX_SEARCH_LIMIT: int = Field(default=100, ge=1, le=500, description="Max results per search")

    # Full-text search table (see schema.py): rebuilt into the spare slot this often so the
    # ranking order follows current votes; the rebuild waits for full-text population (hours).
    SEARCH_REBUILD_DAYS: int = Field(default=7, ge=0, description="Days between search table rebuilds (0 = only when missing)")
    SEARCH_POPULATE_TIMEOUT_HOURS: float = Field(default=10, gt=0, description="Give up waiting for full-text population after this")

    # Cache - in-process (cachetools)
    CACHE_TITLE_TTL: int = Field(default=6 * 3600, description="Title cache TTL seconds (6h)")
    CACHE_TITLE_MAX: int = Field(default=50_000, description="Max title cache entries")
    CACHE_PERSON_TTL: int = Field(default=6 * 3600, description="Person cache TTL seconds (6h)")
    CACHE_PERSON_MAX: int = Field(default=50_000, description="Max person cache entries")
    CACHE_SEARCH_TTL: int = Field(default=30 * 60, description="Search cache TTL seconds (30m)")
    CACHE_SEARCH_MAX: int = Field(default=20_000, description="Max search cache entries")

    # Scheduled ingest watchdog: the ingest lock is an OS file lock (released when its holder
    # exits), so only a hung ingest can hold it; the scheduler kills one running this long.
    # Must cover a load (~1 h) plus a weekly search rebuild (~1 h + SEARCH_POPULATE_TIMEOUT_HOURS).
    INGEST_TIMEOUT_HOURS: float = Field(
        default=16, gt=0, description="Scheduler kills a nightly ingest still running after this many hours",
    )
    VERSION_POLL_INTERVAL: int = Field(
        default=15,
        description="Seconds between version file polls for cache invalidation",
    )

    # Optional Redis
    REDIS_URL: str | None = Field(default=None, description="Redis URL; if set, use Redis for cache")
    REDIS_KEY_PREFIX: str = Field(default="imdb:", description="Redis key prefix")

    def _meta(self) -> Path:
        """Directory for version and lock files."""
        return self.META_DIR if self.META_DIR is not None else self.DATA_DIR

    def odbc_connection_string(self) -> str:
        """ODBC connection string for pyodbc."""
        def esc(v: str) -> str:
            # ODBC: wrap in braces, double any closing brace
            return "{" + v.replace("}", "}}") + "}"
        parts = [
            f"DRIVER={esc(self.SQL_SERVER_DRIVER)}",
            f"SERVER=tcp:{self.SQL_SERVER_HOST},{self.SQL_SERVER_PORT}",
            f"DATABASE={esc(self.SQL_SERVER_DATABASE)}",
            f"UID={esc(self.SQL_SERVER_USER)}",
            f"PWD={esc(self.SQL_SERVER_PASSWORD)}",
            "Encrypt=yes",
            f"TrustServerCertificate={'yes' if self.SQL_SERVER_TRUST_CERT else 'no'}",
            "APP=imdb-data-provider",
        ]
        return ";".join(parts) + ";"

    def get_manifest_path(self) -> Path:
        """Path to manifest.json for ingest metadata (etag/last-modified); stored with downloads."""
        return self.get_tsv_dir() / "manifest.json"

    def get_tsv_dir(self) -> Path:
        """Directory where .tsv.gz files are kept (downloads)."""
        if self.DOWNLOAD_DIR is not None:
            return self.DOWNLOAD_DIR
        return self.DATA_DIR / "tsv"

    def get_tmp_dir(self) -> Path:
        """Scratch directory for ingest (bcp load files, error files)."""
        return self.TMP_DIR if self.TMP_DIR is not None else self.DATA_DIR / "tmp"

    def get_ingest_lock_path(self) -> Path:
        """Cross-process ingest lock file (shared volume)."""
        return self._meta() / "ingest.lock"

    def get_version_file_path(self) -> Path:
        """Path to dataset_version.json for cache invalidation."""
        return self._meta() / "dataset_version.json"


@lru_cache
def get_settings() -> Settings:
    return Settings()
