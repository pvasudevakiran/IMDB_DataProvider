"""
FastAPI service for low-latency querying over the IMDb data in SQL Server (IMDB database).
Scheduler and version watcher run in lifespan (single container, multi-worker safe).
"""

from contextlib import asynccontextmanager, contextmanager
from typing import Any, Iterator, Literal

import pyodbc
from fastapi import FastAPI, HTTPException, Query
from loguru import logger

from imdb_service.cache import (
    invalidate_caches,
    cache_person_lookup,
    cache_search,
    cache_title_details_lookup,
    cache_title_lookup,
)
from imdb_service.config import get_settings
from imdb_service.db import (
    DatabaseUnavailable,
    DataNotLoaded,
    close_pool,
    connection,
    data_status,
    get_credits,
    get_dataset_version,
    get_episodes_for_series,
    get_person,
    get_season_summary,
    get_title,
    get_title_details,
    search as db_search,
)
from imdb_service.models import (
    CreditItem,
    CreditsResponse,
    EpisodeItem,
    EpisodesResponse,
    KnownForTitle,
    PersonResponse,
    SearchResponse,
    SearchResultItem,
    TitleDetailsResponse,
    TitleResponse,
)
from imdb_service.scheduler import start_scheduler, stop_scheduler
from imdb_service.utils import parse_characters, parse_list_str
from imdb_service.versioning import start_version_watcher, stop_version_watcher


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Start API and background scheduler + version watcher; stop on shutdown."""
    settings = get_settings()
    settings.LOG_DIR.mkdir(parents=True, exist_ok=True)
    # Scheduler: nightly ingest at 22:00 Asia/Kolkata (only one worker runs it via file lock)
    start_scheduler()
    # Version watcher: each worker polls dataset_version.json and clears caches on change
    start_version_watcher(on_version_change=invalidate_caches)
    yield
    await stop_version_watcher()
    stop_scheduler()
    close_pool()


app = FastAPI(title="IMDb Data API", version="1.0.0", lifespan=lifespan)


@contextmanager
def _db() -> Iterator[pyodbc.Connection]:
    """Pooled SQL Server connection; unavailable database or unloaded data -> 503."""
    try:
        with connection() as conn:
            yield conn
    except DataNotLoaded:
        raise HTTPException(status_code=503, detail="No data loaded. Run ingest first.")
    except DatabaseUnavailable as e:
        logger.error(f"database unavailable: {e}")
        raise HTTPException(status_code=503, detail="Database unavailable.")
    except pyodbc.OperationalError as e:
        logger.error(f"database error: {e}")
        raise HTTPException(status_code=503, detail="Database unavailable.")


def _list_from_row(val: Any) -> list[str]:
    if val is None:
        return []
    if isinstance(val, list):
        return [str(x) for x in val]
    return parse_list_str(val)


@app.get("/health")
def health():
    """Health check; reports database reachability and data availability."""
    return {
        "status": "ok",
        **data_status(),
        "dataset_version": get_dataset_version(),
    }


@app.get("/search", response_model=SearchResponse)
def search(
    q: str = Query(..., min_length=1),
    year: int | None = Query(None),
    type: Literal["movie", "tvseries", "tvepisode", "any"] = Query("any"),
    limit: int = Query(20, ge=1, le=100),
    include_akas: bool = Query(False),
):
    """Search titles by name; optional year/type filter. Sorted by match score, votes, rating."""
    settings = get_settings()
    limit = min(limit, settings.MAX_SEARCH_LIMIT)
    q_norm = q.strip()
    if not q_norm:
        return SearchResponse(results=[], total=0)

    def loader():
        with _db() as conn:
            return db_search(conn, q_norm, year, type if type != "any" else None, limit, include_akas)

    rows = cache_search(q_norm, year, type if type != "any" else None, limit, include_akas, loader)
    results = []
    for r in rows:
        genres = _list_from_row(r.get("genres"))
        results.append(
            SearchResultItem(
                tconst=r["tconst"],
                titleType=r["titleType"],
                primaryTitle=r["primaryTitle"],
                startYear=r.get("startYear"),
                genres=genres,
                averageRating=r.get("averageRating"),
                numVotes=r.get("numVotes"),
            )
        )
    return SearchResponse(results=results, total=len(results))


@app.get("/title/{tconst}", response_model=TitleResponse)
def get_title_by_id(
    tconst: str,
    include_episodes: bool = Query(False),
):
    """Title details: basics, ratings, crew. For tvseries, optional seasons + episodes."""
    def loader():
        with _db() as conn:
            return get_title(conn, tconst)

    row = cache_title_lookup(tconst, loader)
    if not row:
        raise HTTPException(status_code=404, detail="Title not found")

    directors = _list_from_row(row.get("directors"))
    writers = _list_from_row(row.get("writers"))
    genres = _list_from_row(row.get("genres"))

    out = TitleResponse(
        tconst=row["tconst"],
        titleType=row["titleType"],
        primaryTitle=row["primaryTitle"],
        originalTitle=row.get("originalTitle"),
        isAdult=bool(row.get("isAdult")),
        startYear=row.get("startYear"),
        endYear=row.get("endYear"),
        runtimeMinutes=row.get("runtimeMinutes"),
        genres=genres,
        averageRating=row.get("averageRating"),
        numVotes=row.get("numVotes"),
        directors=directors,
        writers=writers,
    )

    if include_episodes and str(row.get("titleType", "")).lower() == "tvseries":
        with _db() as conn:
            seasons = get_season_summary(conn, tconst)
            # First 50 episodes
            eps, _ = get_episodes_for_series(conn, tconst, None, 50, 0)
        out.seasons_count = len(seasons)
        out.episodes = [
            {
                "tconst": e["tconst"],
                "seasonNumber": e.get("seasonNumber"),
                "episodeNumber": e.get("episodeNumber"),
                "primaryTitle": e.get("primaryTitle"),
            }
            for e in eps
        ]

    return out


@app.get("/title/{tconst}/details", response_model=TitleDetailsResponse)
def get_title_full_details(tconst: str):
    """
    Everything known about one title in a single call: basics, rating, directors and writers
    with names, all principal cast and crew, alternate titles, and the series (for an episode)
    or season summary (for a series). Plots are not part of the IMDb datasets.
    """
    def loader():
        with _db() as conn:
            return get_title_details(conn, tconst)

    row = cache_title_details_lookup(tconst, loader)
    if not row:
        raise HTTPException(status_code=404, detail="Title not found")
    return TitleDetailsResponse(**row)


@app.get("/title/{tconst}/credits", response_model=CreditsResponse)
def get_title_credits(
    tconst: str,
    category: str | None = Query(None, description="Filter by category: actor, actress, director, writer, etc."),
    limit: int = Query(50, ge=1, le=500),
):
    """Cast and crew for a title from title.principals + name.basics."""
    with _db() as conn:
        rows = get_credits(conn, tconst, category, limit)
    cast_crew = []
    for r in rows:
        chars = r.get("characters")
        if isinstance(chars, list):
            characters = [str(c) for c in chars]
        elif chars:
            characters = parse_characters(chars)
        else:
            characters = []
        cast_crew.append(
            CreditItem(
                ordering=r["ordering"],
                nconst=r["nconst"],
                primaryName=r["primaryName"],
                category=r["category"],
                job=r.get("job"),
                characters=characters,
            )
        )
    return CreditsResponse(tconst=tconst, cast_crew=cast_crew)


@app.get("/person/{nconst}", response_model=PersonResponse)
def get_person_by_id(nconst: str):
    """Person details with knownForTitles expanded (basics + ratings)."""
    def loader():
        with _db() as conn:
            return get_person(conn, nconst)

    row = cache_person_lookup(nconst, loader)
    if not row:
        raise HTTPException(status_code=404, detail="Person not found")

    professions = _list_from_row(row.get("primaryProfession"))
    expanded = row.get("knownForTitles_expanded") or []
    known_for = [
        KnownForTitle(
            tconst=x.get("tconst", ""),
            primaryTitle=x.get("primaryTitle", ""),
            titleType=x.get("titleType", ""),
            startYear=x.get("startYear"),
            averageRating=x.get("averageRating"),
            numVotes=x.get("numVotes"),
        )
        for x in expanded
    ]
    return PersonResponse(
        nconst=row["nconst"],
        primaryName=row["primaryName"],
        birthYear=row.get("birthYear"),
        deathYear=row.get("deathYear"),
        primaryProfession=professions,
        knownForTitles=known_for,
    )


@app.get("/series/{tconst}/episodes", response_model=EpisodesResponse)
def get_series_episodes(
    tconst: str,
    season: int | None = Query(None),
    limit: int = Query(100, ge=1, le=500),
    offset: int = Query(0, ge=0),
):
    """Episodes for a TV series; optional season filter."""
    with _db() as conn:
        # Resolve series title
        title_row = get_title(conn, tconst)
        series_title = title_row.get("primaryTitle") if title_row else None
        episodes, total = get_episodes_for_series(conn, tconst, season, limit, offset)
    return EpisodesResponse(
        tconst=tconst,
        series_title=series_title,
        episodes=[
            EpisodeItem(
                tconst=e["tconst"],
                seasonNumber=e.get("seasonNumber"),
                episodeNumber=e.get("episodeNumber"),
                primaryTitle=e.get("primaryTitle"),
                startYear=e.get("startYear"),
                runtimeMinutes=e.get("runtimeMinutes"),
            )
            for e in episodes
        ],
        total=total,
    )


def create_app() -> FastAPI:
    return app
