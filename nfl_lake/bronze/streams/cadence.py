"""Kickoff-aware polling cadence evaluation for Bronze market streams."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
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
    effective = (
        min(DEFAULT_CADENCE_TOLERANCE_SECONDS, max(60, interval_seconds // 10))
        if tolerance_seconds is None
        else max(0, tolerance_seconds)
    )
    return max(1, interval_seconds - min(effective, max(0, interval_seconds - 1)))


def _is_elapsed_due(
    last_run: datetime | None, now_utc: datetime, interval_seconds: int, tolerance_seconds: int | None
) -> bool:
    return last_run is None or (now_utc - last_run).total_seconds() >= _effective_due_threshold(
        interval_seconds, tolerance_seconds
    )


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
    if isinstance(value, datetime):
        return ensure_utc(value)
    if isinstance(value, str) and (text := value.strip()):
        return ensure_utc(datetime.fromisoformat(text))
    return None


def _parse_eastern_schedule_kickoff(gameday: object, gametime: object) -> datetime | None:
    if gameday is None or gametime is None:
        return None
    day_text, time_text = str(gameday).strip(), str(gametime).strip()
    if not day_text or not time_text:
        return None
    stamp = f"{day_text} {time_text}"
    for fmt in ("%Y-%m-%d %H:%M", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(stamp, fmt).replace(tzinfo=_EASTERN_TZ).astimezone(UTC)
        except ValueError:
            continue
    return None


def _find_min_kickoff(path: Path, cols: list[str], cond: pl.Expr, parse_fn, cutoff: datetime) -> datetime | None:
    if not path.is_file():
        return None
    rows = pl.read_parquet(path, columns=cols).filter(cond)
    kickoffs = [dt for row in rows.iter_rows() if (dt := parse_fn(*row)) is not None and dt >= cutoff]
    return min(kickoffs) if kickoffs else None


def find_nearest_upcoming_kickoff(lake: LakeStore, *, now_utc: datetime | None = None) -> tuple[datetime | None, str]:
    """Return `(nearest_kickoff_utc, source_label)` for unplayed games within or ahead of the 4h live window."""
    cutoff = ensure_utc(now_utc or utc_now()) - timedelta(hours=_LIVE_GAME_LOOKBACK_HOURS)
    if (
        dt := _find_min_kickoff(
            lake.silver_nfl_dir / "game.parquet",
            ["home_score", "kickoff_utc"],
            pl.col("home_score").is_null() & pl.col("kickoff_utc").is_not_null(),
            lambda _s, k: _coerce_kickoff_utc(k),
            cutoff,
        )
    ) is not None:
        return dt, "silver_game"
    if (
        dt := _find_min_kickoff(
            lake.clean_dir / "schedules" / "games.parquet",
            ["home_score", "gameday", "gametime"],
            pl.col("home_score").is_null() & pl.col("gameday").is_not_null() & pl.col("gametime").is_not_null(),
            lambda _s, d, t: _parse_eastern_schedule_kickoff(d, t),
            cutoff,
        )
    ) is not None:
        return dt, "clean_schedule"
    return None, "fallback"


def compute_snapshot_interval_seconds(
    nearest_kickoff_utc: datetime | None, cadence_config: CadenceConfig, *, now_utc: datetime
) -> int:
    """Compute the snapshot/depth polling interval in seconds from the nearest upcoming kickoff."""
    if nearest_kickoff_utc is None:
        return cadence_config.fallback_interval_seconds
    delta_seconds = (ensure_utc(nearest_kickoff_utc) - ensure_utc(now_utc)).total_seconds()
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
            interval = config.catalog_interval_seconds if job_name == "catalog" else snapshot_interval
            watermark = spool.get_job_watermark(source_name, job_name)
            last_run = watermark.last_run_at_utc if watermark is not None else None
            due = _is_elapsed_due(last_run, current_utc, interval, tolerance_seconds)
            if due:
                due_for_source.append(job_name)
            jobs.append(DueJob(source_name, job_name, interval, last_run, due))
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
    watermark = spool.get_job_watermark(source_name, "backfill")
    return _is_elapsed_due(
        watermark.last_run_at_utc if watermark is not None else None,
        ensure_utc(now_utc or utc_now()),
        config.backfill_interval_seconds,
        tolerance_seconds,
    )
