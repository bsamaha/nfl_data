"""Kickoff-aware polling cadence evaluation for Bronze market streams."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import polars as pl

from nfl_lake.bronze.streams.config import CadenceConfig, ensure_utc
from nfl_lake.bronze.streams.spool import StreamSpool
from nfl_lake.platform.store import LakeStore, utc_now

DEFAULT_MARKET_SOURCES: tuple[str, ...] = ("bovada", "kalshi", "polymarket")
CAPTURE_JOB_NAMES: tuple[str, ...] = ("catalog", "snapshot", "depth")
DEFAULT_CADENCE_TOLERANCE_SECONDS = 300
_EASTERN_TZ = ZoneInfo("America/New_York")
_LIVE_GAME_LOOKBACK_HOURS = 4


def _effective_due_threshold(interval_seconds: int, tolerance_seconds: int | None) -> int:
    if tolerance_seconds is None:
        effective_tolerance = min(DEFAULT_CADENCE_TOLERANCE_SECONDS, max(60, interval_seconds // 10))
    else:
        effective_tolerance = max(0, tolerance_seconds)
    return max(1, interval_seconds - min(effective_tolerance, max(0, interval_seconds - 1)))


@dataclass(frozen=True)
class DueJob:
    """Cadence evaluation for one `(source_name, job_name)` capture job."""

    source_name: str
    job_name: str
    interval_seconds: int
    last_run_at_utc: datetime | None
    due: bool


@dataclass(frozen=True)
class CadenceEvaluation:
    """Kickoff-aware cadence decision across all evaluated sources and capture jobs."""

    now_utc: datetime
    nearest_kickoff_utc: datetime | None
    kickoff_source: str
    snapshot_interval_seconds: int
    due_jobs_by_source: dict[str, tuple[str, ...]]
    jobs: tuple[DueJob, ...]

    def is_due(self, source_name: str, job_name: str) -> bool:
        return job_name in self.due_jobs_by_source.get(source_name, ())


def _coerce_kickoff_utc(value: object) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return ensure_utc(value)
    if isinstance(value, str) and value.strip():
        return ensure_utc(datetime.fromisoformat(value.strip()))
    return None


def _parse_eastern_schedule_kickoff(gameday: object, gametime: object) -> datetime | None:
    if gameday is None or gametime is None:
        return None
    day_text = str(gameday).strip()
    time_text = str(gametime).strip()
    if not day_text or not time_text:
        return None
    for fmt in ("%Y-%m-%d %H:%M", "%Y-%m-%d %H:%M:%S"):
        try:
            naive = datetime.strptime(f"{day_text} {time_text}", fmt)
            return naive.replace(tzinfo=_EASTERN_TZ).astimezone(UTC)
        except ValueError:
            continue
    return None


def find_nearest_upcoming_kickoff(
    lake: LakeStore,
    *,
    now_utc: datetime | None = None,
) -> tuple[datetime | None, str]:
    """Return `(nearest_kickoff_utc, source_label)` for unplayed games within or ahead of the 4h live window."""
    current_utc = ensure_utc(now_utc or utc_now())
    live_cutoff = current_utc - timedelta(hours=_LIVE_GAME_LOOKBACK_HOURS)

    silver_game_path = lake.silver_nfl_dir / "game.parquet"
    if silver_game_path.is_file():
        frame = pl.read_parquet(silver_game_path, columns=["home_score", "kickoff_utc"])
        upcoming = frame.filter(pl.col("home_score").is_null() & pl.col("kickoff_utc").is_not_null())
        kickoffs = [
            dt
            for raw in upcoming.get_column("kickoff_utc").to_list()
            if (dt := _coerce_kickoff_utc(raw)) is not None and dt >= live_cutoff
        ]
        if kickoffs:
            return min(kickoffs), "silver_game"

    schedules_path = lake.clean_dir / "schedules" / "games.parquet"
    if schedules_path.is_file():
        frame = pl.read_parquet(schedules_path, columns=["home_score", "gameday", "gametime"])
        upcoming = frame.filter(
            pl.col("home_score").is_null() & pl.col("gameday").is_not_null() & pl.col("gametime").is_not_null()
        )
        kickoffs = [
            dt
            for gameday, gametime in zip(
                upcoming.get_column("gameday").to_list(),
                upcoming.get_column("gametime").to_list(),
                strict=True,
            )
            if (dt := _parse_eastern_schedule_kickoff(gameday, gametime)) is not None and dt >= live_cutoff
        ]
        if kickoffs:
            return min(kickoffs), "clean_schedule"

    return None, "fallback"


def compute_snapshot_interval_seconds(
    nearest_kickoff_utc: datetime | None,
    cadence_config: CadenceConfig,
    *,
    now_utc: datetime,
) -> int:
    """Compute the snapshot/depth polling interval in seconds from the nearest upcoming kickoff."""
    if nearest_kickoff_utc is None:
        return cadence_config.fallback_interval_seconds
    current_utc = ensure_utc(now_utc)
    delta_seconds = (ensure_utc(nearest_kickoff_utc) - current_utc).total_seconds()
    if delta_seconds <= cadence_config.prekick_window_minutes * 60:
        return cadence_config.snapshot_prekick_interval_seconds
    if delta_seconds <= cadence_config.gameday_window_hours * 3600:
        return cadence_config.snapshot_gameday_interval_seconds
    return cadence_config.snapshot_far_interval_seconds


def evaluate_due_jobs(
    lake: LakeStore,
    spool: StreamSpool,
    cadence_config: CadenceConfig | None = None,
    now_utc: datetime | None = None,
    *,
    sources: Sequence[str] = DEFAULT_MARKET_SOURCES,
    tolerance_seconds: int | None = None,
) -> CadenceEvaluation:
    """Evaluate which of `(catalog, snapshot, depth)` are due per source under kickoff-aware cadence."""
    config = cadence_config or CadenceConfig()
    current_utc = ensure_utc(now_utc or utc_now())
    nearest_kickoff_utc, kickoff_source = find_nearest_upcoming_kickoff(lake, now_utc=current_utc)
    snapshot_interval = compute_snapshot_interval_seconds(nearest_kickoff_utc, config, now_utc=current_utc)

    due_jobs_by_source: dict[str, tuple[str, ...]] = {}
    jobs: list[DueJob] = []
    for source_name in sources:
        due_for_source: list[str] = []
        for job_name in CAPTURE_JOB_NAMES:
            interval_seconds = config.catalog_interval_seconds if job_name == "catalog" else snapshot_interval
            threshold_seconds = _effective_due_threshold(interval_seconds, tolerance_seconds)
            watermark = spool.get_job_watermark(source_name, job_name)
            last_run = watermark.last_run_at_utc if watermark is not None else None
            due = last_run is None or (current_utc - last_run).total_seconds() >= threshold_seconds
            if due:
                due_for_source.append(job_name)
            jobs.append(
                DueJob(
                    source_name=source_name,
                    job_name=job_name,
                    interval_seconds=interval_seconds,
                    last_run_at_utc=last_run,
                    due=due,
                )
            )
        due_jobs_by_source[source_name] = tuple(due_for_source)

    return CadenceEvaluation(
        now_utc=current_utc,
        nearest_kickoff_utc=nearest_kickoff_utc,
        kickoff_source=kickoff_source,
        snapshot_interval_seconds=snapshot_interval,
        due_jobs_by_source=due_jobs_by_source,
        jobs=tuple(jobs),
    )


def is_backfill_due(
    spool: StreamSpool,
    source_name: str,
    cadence_config: CadenceConfig | None = None,
    now_utc: datetime | None = None,
    *,
    tolerance_seconds: int | None = None,
) -> bool:
    """Return True when `backfill` for `source_name` has never run or exceeded `backfill_interval_seconds`."""
    config = cadence_config or CadenceConfig()
    current_utc = ensure_utc(now_utc or utc_now())
    watermark = spool.get_job_watermark(source_name, "backfill")
    if watermark is None:
        return True
    threshold_seconds = _effective_due_threshold(config.backfill_interval_seconds, tolerance_seconds)
    return (current_utc - watermark.last_run_at_utc).total_seconds() >= threshold_seconds
