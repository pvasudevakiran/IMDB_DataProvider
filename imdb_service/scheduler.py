"""
APScheduler (AsyncIOScheduler) started/stopped from FastAPI lifespan.
Schedules nightly ingest at 22:00 Asia/Kolkata. Only one worker runs ingest (file lock).
"""

import asyncio
import os
import subprocess
import sys

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from loguru import logger

from imdb_service.config import get_settings


_scheduler: AsyncIOScheduler | None = None


def _run_ingest_in_executor() -> None:
    """
    Run ingest as a child process (python -m imdb_service.ingest) and wait for it.
    The TSV transform is CPU-bound Python; in-process it would hold this API worker's
    GIL for minutes. The child takes the same file lock, so only one ingest runs.
    A child still running after INGEST_TIMEOUT_HOURS is killed: that frees the lock, and
    SQL Server rolls back its open statement, so a hung run cannot block the next nights.
    """
    timeout_h = get_settings().INGEST_TIMEOUT_HOURS
    try:
        rc = subprocess.run([sys.executable, "-m", "imdb_service.ingest"], check=False,
                            timeout=timeout_h * 3600).returncode
    except subprocess.TimeoutExpired:
        logger.error(f"scheduled ingest still running after {timeout_h:g} h; killed it")
        return
    if rc != 0:
        logger.error(f"scheduled ingest exited with code {rc}")


async def _scheduled_ingest_job() -> None:
    """
    Scheduled job: run ingest in thread pool so the event loop is never blocked.
    File lock ensures only one worker across --workers N actually runs ingest.
    """
    loop = asyncio.get_event_loop()
    await loop.run_in_executor(None, _run_ingest_in_executor)


def get_scheduler() -> AsyncIOScheduler:
    """Return the single AsyncIOScheduler instance (create if needed)."""
    global _scheduler
    if _scheduler is None:
        _scheduler = AsyncIOScheduler()
    return _scheduler


def start_scheduler() -> None:
    """
    Start the scheduler with nightly ingest at 22:00 Asia/Kolkata.
    Misfire: coalesce=True, max_instances=1, misfire_grace_time=3600.
    """
    sched = get_scheduler()
    if sched.running:
        return

    tz = "Asia/Kolkata"
    trigger = CronTrigger(hour=22, minute=0, timezone=tz)
    sched.add_job(
        _scheduled_ingest_job,
        trigger=trigger,
        id="nightly_ingest",
        coalesce=True,
        max_instances=1,
        misfire_grace_time=3600,
    )
    sched.start()
    logger.info(f"scheduler started in PID={os.getpid()}")


def stop_scheduler() -> None:
    """Shut down the scheduler (call from lifespan shutdown)."""
    global _scheduler
    if _scheduler is not None and _scheduler.running:
        _scheduler.shutdown(wait=False)
        _scheduler = None
        logger.info("scheduler stopped")
