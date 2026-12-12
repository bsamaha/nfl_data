"""Kickoff-aware polling cadence evaluation, CLV anchors, and volatility burst tracking."""

from __future__ import annotations

import math
import threading
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Literal
from zoneinfo import ZoneInfo

import polars as pl

from nfl_lake.bronze.streams.config import CadenceConfig, TieredCadenceConfig, ensure_utc
from nfl_lake.bronze.streams.spool import StreamSpool
from nfl_lake.platform.sql import open_utc_duckdb, sql_path
from nfl_lake.platform.store import LakeStore, utc_now

DEFAULT_MARKET_SOURCES: tuple[str, ...] = ("bovada", "kalshi", "polymarket")
CAPTURE_JOB_NAMES: tuple[str, ...] = ("catalog", "snapshot", "depth")
DEFAULT_CADENCE_TOLERANCE_SECONDS = 300
MarketTier = Literal["tier1", "tier2", "tier3"]
_EASTERN_TZ = ZoneInfo("America/New_York")
_LIVE_GAME_LOOKBACK_HOURS = 4
_FLOAT_COMPARISON_EPS = 1e-12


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


@dataclass(frozen=True, slots=True)
class GameKickoffWindow:
    """Upcoming or live NFL game kickoff window used for 3-tier cadence and CLV anchors."""

    game_id: str
    season: int | None
    week: int | None
    kickoff_utc: datetime


@dataclass(frozen=True, slots=True)
class ClvAnchorEvent:
    """One triggered closing-line-value capture anchor for an upcoming NFL kickoff."""

    game_id: str
    kickoff_utc: datetime
    offset_minutes: int
    anchor_utc: datetime
    completeness_detail: str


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


def load_upcoming_kickoffs(
    lake: LakeStore, *, lookahead_days: int = 7, now_utc: datetime | None = None
) -> tuple[GameKickoffWindow, ...]:
    """Load unplayed game kickoffs within `[-4h, +lookahead_days]` from Silver `game.parquet` or clean schedules."""
    if lookahead_days < 0:
        raise ValueError(f"lookahead_days must be >= 0, got {lookahead_days}")
    current_utc = ensure_utc(now_utc or utc_now())
    cutoff_start = current_utc - timedelta(hours=_LIVE_GAME_LOOKBACK_HOURS)
    cutoff_end = current_utc + timedelta(days=lookahead_days)

    silver_path = lake.silver_nfl_dir / "game.parquet"
    clean_path = lake.clean_file_path("schedules", "games.parquet")
    if silver_path.is_file():
        target_path, is_silver = silver_path, True
    elif clean_path.is_file():
        target_path, is_silver = clean_path, False
    else:
        return ()

    parquet_sql = sql_path(target_path)
    with open_utc_duckdb() as connection:
        cols = set(connection.sql(f"SELECT * FROM read_parquet('{parquet_sql}') LIMIT 0").columns)
        required = ("kickoff_utc",) if is_silver else ("gameday", "gametime")
        if not set(required) <= cols:
            return ()
        select_cols = [
            *(c if c in cols else f"NULL AS {c}" for c in ("game_id", "season", "week")),
            *required,
        ]
        where_parts = [
            *(f"{c} IS NOT NULL" for c in required),
            *(["home_score IS NULL"] if "home_score" in cols else []),
        ]
        raw_rows = connection.execute(
            f"SELECT {', '.join(select_cols)} FROM read_parquet('{parquet_sql}') WHERE {' AND '.join(where_parts)}"
        ).fetchall()

    windows: list[GameKickoffWindow] = []
    for row in raw_rows:
        raw_game_id, raw_season, raw_week = row[0], row[1], row[2]
        kickoff_dt = _coerce_kickoff_utc(row[3]) if is_silver else _parse_eastern_schedule_kickoff(row[3], row[4])
        if kickoff_dt is None or not (cutoff_start <= kickoff_dt <= cutoff_end):
            continue
        game_id = (
            str(raw_game_id).strip()
            if raw_game_id is not None and str(raw_game_id).strip()
            else (f"kickoff:{kickoff_dt:%Y%m%dT%H%M%SZ}")
        )
        windows.append(
            GameKickoffWindow(
                game_id=game_id,
                season=int(raw_season) if raw_season is not None else None,
                week=int(raw_week) if raw_week is not None else None,
                kickoff_utc=kickoff_dt,
            )
        )
    windows.sort(key=lambda item: (item.kickoff_utc, item.game_id))
    return tuple(windows)


def classify_market_tier(kickoff_utc: datetime | None, *, now_utc: datetime, config: TieredCadenceConfig) -> MarketTier:
    """Classify a market's kickoff into `tier1` (within 4h), `tier2` (within 7d), or `tier3` (futures/far)."""
    if kickoff_utc is None:
        return "tier3"
    now = ensure_utc(now_utc)
    ko = ensure_utc(kickoff_utc)
    delta_seconds = (ko - now).total_seconds()
    if abs(delta_seconds) <= config.tier1_window_hours * 3600.0:
        return "tier1"
    if 0.0 < delta_seconds <= config.tier2_window_days * 86400.0:
        return "tier2"
    return "tier3"


class ClvAnchorTracker:
    """Tracks T-90m/30m/10m/2m CLV capture anchors with a bounded catch-up grace window."""

    def __init__(
        self,
        offsets_minutes: Sequence[int] = (90, 30, 10, 2),
        grace_window_seconds: float = 180.0,
    ) -> None:
        cleaned = tuple(sorted({int(m) for m in offsets_minutes if int(m) > 0}, reverse=True))
        if not cleaned:
            raise ValueError("offsets_minutes must contain at least one positive integer")
        if grace_window_seconds < 0.0:
            raise ValueError("grace_window_seconds must be >= 0")
        self.offsets_minutes: tuple[int, ...] = cleaned
        self.grace_window_seconds: float = float(grace_window_seconds)
        self._fired: set[tuple[str, datetime, int]] = set()
        self._skipped: set[tuple[str, datetime, int]] = set()

    @property
    def fired_anchors(self) -> frozenset[tuple[str, datetime, int]]:
        return frozenset(self._fired)

    @property
    def skipped_anchors(self) -> frozenset[tuple[str, datetime, int]]:
        return frozenset(self._skipped)

    def evaluate(self, now_utc: datetime, kickoffs: Sequence[GameKickoffWindow]) -> tuple[ClvAnchorEvent, ...]:
        """Return newly due CLV anchor events at `now_utc`, marking stale missed anchors skipped."""
        now = ensure_utc(now_utc)
        triggered: list[ClvAnchorEvent] = []
        for kickoff in kickoffs:
            ko_utc = ensure_utc(kickoff.kickoff_utc)
            for offset_minutes in self.offsets_minutes:
                key = (kickoff.game_id, ko_utc, offset_minutes)
                if key in self._fired or key in self._skipped:
                    continue
                anchor_utc = ko_utc - timedelta(minutes=offset_minutes)
                elapsed_seconds = (now - anchor_utc).total_seconds()
                if elapsed_seconds < 0.0:
                    continue
                if elapsed_seconds > self.grace_window_seconds:
                    self._skipped.add(key)
                    continue
                self._fired.add(key)
                triggered.append(
                    ClvAnchorEvent(
                        game_id=kickoff.game_id,
                        kickoff_utc=ko_utc,
                        offset_minutes=offset_minutes,
                        anchor_utc=anchor_utc,
                        completeness_detail=f"clv_anchor:T-{offset_minutes}m",
                    )
                )
        triggered.sort(key=lambda event: (event.anchor_utc, event.game_id, -event.offset_minutes))
        return tuple(triggered)


class VolatilityBurstTracker:
    """Detects significant line or probability moves and activates bounded burst polling windows."""

    def __init__(
        self,
        config: TieredCadenceConfig | None = None,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.config: TieredCadenceConfig = config or TieredCadenceConfig()
        self._clock = clock
        self._lock = threading.Lock()
        self._latest: dict[tuple[str, str], tuple[float | None, float | None]] = {}
        self._burst_until: dict[str, float] = {}

    def _resolve_now(self, now_monotonic: float | None) -> float:
        return self._clock() if now_monotonic is None else float(now_monotonic)

    def _activate_burst(self, source_name: str, now: float) -> None:
        deadline = now + float(self.config.volatility_burst_duration_seconds)
        prev_deadline = self._burst_until.get(source_name)
        if prev_deadline is None or deadline > prev_deadline:
            self._burst_until[source_name] = deadline

    def observe(
        self,
        source_name: str,
        market_key: str,
        *,
        line_value: float | None = None,
        implied_probability: float | None = None,
        now_monotonic: float | None = None,
    ) -> bool:
        """Record latest `(line_value, implied_probability)` and return True if a volatility burst triggered."""
        clean_line = line_value if (line_value is not None and math.isfinite(line_value)) else None
        clean_prob = (
            implied_probability if (implied_probability is not None and math.isfinite(implied_probability)) else None
        )
        if clean_line is None and clean_prob is None:
            return False
        now = self._resolve_now(now_monotonic)
        state_key = (source_name, market_key)
        triggered = False
        with self._lock:
            prev_line, prev_prob = self._latest.get(state_key, (None, None))
            if (
                clean_prob is not None
                and prev_prob is not None
                and abs(clean_prob - prev_prob) + _FLOAT_COMPARISON_EPS >= self.config.volatility_probability_delta
            ):
                triggered = True
            if (
                clean_line is not None
                and prev_line is not None
                and abs(clean_line - prev_line) + _FLOAT_COMPARISON_EPS >= self.config.volatility_line_delta
            ):
                triggered = True
            self._latest[state_key] = (
                clean_line if clean_line is not None else prev_line,
                clean_prob if clean_prob is not None else prev_prob,
            )
            if triggered:
                self._activate_burst(source_name, now)
        return triggered

    def observe_probability_delta(
        self,
        source_name: str,
        market_key: str,
        probability_delta: float,
        *,
        now_monotonic: float | None = None,
    ) -> bool:
        """Trigger a burst when an external probability delta meets `volatility_probability_delta`."""
        now = self._resolve_now(now_monotonic)
        if (
            not math.isfinite(probability_delta)
            or abs(probability_delta) + _FLOAT_COMPARISON_EPS < self.config.volatility_probability_delta
        ):
            return False
        with self._lock:
            self._activate_burst(source_name, now)
        return True

    def is_burst_active(self, source_name: str, *, now_monotonic: float | None = None) -> bool:
        """Return True while `source_name` is inside an active volatility burst window."""
        now = self._resolve_now(now_monotonic)
        with self._lock:
            deadline = self._burst_until.get(source_name)
            if deadline is None:
                return False
            if now >= deadline:
                del self._burst_until[source_name]
                return False
            return True

    def active_burst_count(self, *, now_monotonic: float | None = None) -> int:
        """Return the number of sources currently inside an active volatility burst window."""
        now = self._resolve_now(now_monotonic)
        with self._lock:
            expired = [src for src, deadline in self._burst_until.items() if now >= deadline]
            for src in expired:
                del self._burst_until[src]
            return len(self._burst_until)

    def effective_interval_seconds(
        self,
        source_name: str,
        base_interval_seconds: float,
        *,
        now_monotonic: float | None = None,
    ) -> float:
        """Return `min(base_interval_seconds, volatility_burst_interval_seconds)` during an active burst."""
        if self.is_burst_active(source_name, now_monotonic=now_monotonic):
            return min(float(base_interval_seconds), float(self.config.volatility_burst_interval_seconds))
        return float(base_interval_seconds)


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
