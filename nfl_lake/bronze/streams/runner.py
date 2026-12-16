"""Orchestration runner and status reporting for Bronze market polling streams."""

from __future__ import annotations

import asyncio
import contextlib
import functools
import json
import logging
import os
import re
import signal
import sqlite3
import threading
import time
import urllib.request
import uuid
from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Literal

from nfl_lake.bronze.streams.cadence import (
    CAPTURE_JOB_NAMES,
    ClvAnchorTracker,
    GameKickoffWindow,
    VolatilityBurstTracker,
    classify_market_tier,
    compute_snapshot_interval_seconds,
    find_nearest_upcoming_kickoff,
    is_backfill_due,
    is_job_due,
    load_upcoming_kickoffs,
)
from nfl_lake.bronze.streams.compact import CompactionSummary, compact_market_spool
from nfl_lake.bronze.streams.config import (
    StreamsCatalog,
    TieredCadenceConfig,
    WatchlistCatalog,
    load_streams_catalog,
    load_watchlist_catalog,
)
from nfl_lake.bronze.streams.sources.base import (
    StreamRunContext,
    StreamSource,
    is_cooldown_error,
)
from nfl_lake.bronze.streams.sources.bovada import BovadaSource
from nfl_lake.bronze.streams.sources.polymarket import PolymarketSource, load_polymarket_ws_token_ids
from nfl_lake.bronze.streams.spool import CompletenessStatus, JobWatermarkRecord, StreamSpool
from nfl_lake.bronze.streams.transport import CircuitBreakerState, HttpTransport, TransportError
from nfl_lake.bronze.streams.websocket import PolymarketClobWebSocketFeed, wait_interruptible
from nfl_lake.platform.clock import ensure_utc
from nfl_lake.platform.sql import resolve_max_threads
from nfl_lake.platform.store import LakeLocked, LakeStore, format_utc_iso, utc_now, write_json_atomic

logger = logging.getLogger("nfl_lake")

_DT_DIR_PATTERN = re.compile(r"^dt=(\d{4}-\d{2}-\d{2})$")
_HR_DIR_PATTERN = re.compile(r"^hr=(\d{2})$")

DEFAULT_SOURCE_PLUGINS: dict[str, StreamSource] = {
    "bovada": BovadaSource(),
    "polymarket": PolymarketSource(),
}


def get_source_plugin(
    source_name: str,
    plugins: Mapping[str, StreamSource] | None = None,
) -> StreamSource:
    """Resolve a registered stream source plugin by `source_name`."""
    registry = DEFAULT_SOURCE_PLUGINS if plugins is None else plugins
    if source_name not in registry:
        raise ValueError(f"no stream plugin registered for source {source_name!r}")
    return registry[source_name]


@dataclass(frozen=True)
class SourceCaptureOutcome:
    """Execution outcome for one source during a `bronze capture` run."""

    source_name: str
    capture_status: str
    job_names: tuple[str, ...]
    completeness_status: CompletenessStatus = "partial"
    request_count: int = 0
    ok_count: int = 0
    not_modified_count: int = 0
    error_count: int = 0
    total_wire_bytes: int = 0
    item_count: int = 0
    drift_count: int = 0
    detail: str | None = None
    cooldown_until_utc: datetime | None = None


@dataclass(frozen=True)
class CaptureRunSummary:
    """Aggregate summary across all targeted sources for one `bronze capture` invocation."""

    run_id: str
    capture_mode: Literal["job"]
    started_at_utc: datetime
    finished_at_utc: datetime
    nearest_kickoff_utc: datetime | None
    kickoff_source: str
    snapshot_interval_seconds: int
    outcomes: tuple[SourceCaptureOutcome, ...]

    @property
    def has_errors(self) -> bool:
        return any(outcome.capture_status == "error" or outcome.error_count > 0 for outcome in self.outcomes)


@dataclass(frozen=True)
class SourceBackfillOutcome:
    """Execution outcome for one source during a `bronze backfill` run."""

    source_name: str
    backfill_status: str
    completeness_status: CompletenessStatus = "partial"
    request_count: int = 0
    ok_count: int = 0
    error_count: int = 0
    total_wire_bytes: int = 0
    written_backfill_rows: int = 0
    item_count: int = 0
    detail: str | None = None
    cooldown_until_utc: datetime | None = None


@dataclass(frozen=True)
class BackfillRunSummary:
    """Aggregate summary across all targeted sources for one `bronze backfill` invocation."""

    run_id: str
    started_at_utc: datetime
    finished_at_utc: datetime
    outcomes: tuple[SourceBackfillOutcome, ...]

    @property
    def has_errors(self) -> bool:
        return any(outcome.backfill_status == "error" or outcome.error_count > 0 for outcome in self.outcomes)


@dataclass(frozen=True)
class MarketSourceStatus:
    """Per-source health, backlog, cadence, and compaction status."""

    source_name: str
    enabled: bool
    latest_observation_utc: datetime | None
    latest_compacted_hour: str | None
    compacted_observation_files: int
    uncompacted_observations: int
    uncompacted_blobs: int
    uncompacted_cycles: int
    uncompacted_backfill: int
    uncompacted_dlq: int
    uncompacted_drift: int
    cooldown_until_utc: datetime | None
    open_circuit_breakers: int
    due_jobs: tuple[str, ...]
    backfill_due: bool
    job_watermarks: dict[str, JobWatermarkRecord]


@dataclass(frozen=True)
class MarketStreamsStatus:
    """Overall Bronze market stream status returned by `get_market_streams_status`."""

    checked_at_utc: datetime
    spool_exists: bool
    nearest_kickoff_utc: datetime | None
    kickoff_source: str
    snapshot_interval_seconds: int
    uncompacted_observations: int
    uncompacted_blobs: int
    uncompacted_cycles: int
    uncompacted_backfill: int
    uncompacted_dlq: int
    uncompacted_drift: int
    total_known_blobs: int
    active_locks: tuple[str, ...]
    sources: dict[str, MarketSourceStatus]
    circuit_breakers: tuple[CircuitBreakerState, ...]


def _resolve_target_sources(
    streams_catalog: StreamsCatalog,
    sources: Sequence[str] | None,
    plugins: Mapping[str, StreamSource],
) -> tuple[str, ...]:
    if sources is None:
        return tuple(name for name, cfg in streams_catalog.sources.items() if cfg.enabled and name in plugins)

    resolved: list[str] = []
    seen: set[str] = set()
    for source_name in sources:
        streams_catalog.get_source(source_name)
        if source_name not in plugins:
            raise ValueError(f"no stream plugin registered for source {source_name!r}")
        if source_name not in seen:
            seen.add(source_name)
            resolved.append(source_name)
    return tuple(resolved)


def _scan_compacted_observations(lake: LakeStore, source_name: str) -> tuple[str | None, int]:
    source_root = lake.markets_dir / "observations" / f"source={source_name}"
    if not source_root.is_dir():
        return None, 0
    latest_hour: str | None = None
    file_count = 0
    for dt_dir in sorted(source_root.iterdir()):
        dt_match = _DT_DIR_PATTERN.fullmatch(dt_dir.name)
        if not dt_dir.is_dir() or dt_match is None:
            continue
        date_str = dt_match.group(1)
        for hr_dir in sorted(dt_dir.iterdir()):
            hr_match = _HR_DIR_PATTERN.fullmatch(hr_dir.name)
            if not hr_dir.is_dir() or hr_match is None:
                continue
            parquet_files = [path for path in hr_dir.glob("*.parquet") if path.is_file()]
            if not parquet_files:
                continue
            file_count += len(parquet_files)
            hour_key = f"{date_str}T{hr_match.group(1)}"
            if latest_hour is None or hour_key > latest_hour:
                latest_hour = hour_key
    return latest_hour, file_count


def _dispatch_sources[T](
    target_sources: Sequence[str],
    worker: Callable[[str], T],
    *,
    parallel: bool,
) -> tuple[T, ...]:
    if parallel and len(target_sources) > 1:
        with ThreadPoolExecutor(max_workers=resolve_max_threads(len(target_sources))) as executor:
            return tuple(executor.map(worker, target_sources))
    return tuple(worker(source_name) for source_name in target_sources)


def _resolve_stream_runtime(
    lake: LakeStore,
    *,
    streams_catalog_path: Path | str | None,
    watchlist_path: Path | str | None,
    sources: Sequence[str] | None,
    plugins: Mapping[str, StreamSource] | None,
) -> tuple[StreamsCatalog, WatchlistCatalog, Mapping[str, StreamSource], tuple[str, ...]]:
    if lake.read_only:
        raise PermissionError(f"{lake.root_dir} is a read-only snapshot store")
    lake.require_writer_checkout()
    streams_catalog = load_streams_catalog(streams_catalog_path)
    watchlist = load_watchlist_catalog(watchlist_path)
    plugin_map = DEFAULT_SOURCE_PLUGINS if plugins is None else plugins
    target_sources = _resolve_target_sources(streams_catalog, sources, plugin_map)
    return streams_catalog, watchlist, plugin_map, target_sources


def _build_http_transport(
    streams_catalog: StreamsCatalog,
    spool: StreamSpool,
    *,
    open_url: Callable[..., Any] | None,
    clock: Callable[[], float],
    utc_clock: Callable[[], datetime],
    sleep_fn: Callable[[float], None],
) -> HttpTransport:
    effective_open_url = urllib.request.urlopen if open_url is None else open_url
    return HttpTransport(
        streams_catalog,
        state_store=spool,
        open_url=effective_open_url,
        clock=clock,
        utc_clock=utc_clock,
        sleep_fn=sleep_fn,
    )


@dataclass(frozen=True)
class _StreamRunEnv:
    lake: LakeStore
    streams_catalog: StreamsCatalog
    watchlist: WatchlistCatalog
    spool: StreamSpool
    transport: HttpTransport
    utc_clock: Callable[[], datetime]
    plugin_map: Mapping[str, StreamSource]
    run_id: str


@contextlib.contextmanager
def _open_stream_env(
    lake: LakeStore,
    *,
    run_prefix: str,
    sources: Sequence[str] | None,
    streams_catalog_path: Path | str | None,
    watchlist_path: Path | str | None,
    open_url: Callable[..., Any],
    clock: Callable[[], float],
    utc_clock: Callable[[], datetime],
    sleep_fn: Callable[[float], None],
    now_utc: datetime | None,
    plugins: Mapping[str, StreamSource] | None,
) -> Iterator[tuple[_StreamRunEnv, tuple[str, ...], datetime]]:
    streams_catalog, watchlist, plugin_map, target_sources = _resolve_stream_runtime(
        lake,
        streams_catalog_path=streams_catalog_path,
        watchlist_path=watchlist_path,
        sources=sources,
        plugins=plugins,
    )
    effective_utc_clock = (lambda: ensure_utc(now_utc)) if now_utc is not None else utc_clock
    started_at_utc = ensure_utc(effective_utc_clock())
    run_id = f"{run_prefix}_{started_at_utc:%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:8]}"

    with StreamSpool(lake) as spool:
        transport = _build_http_transport(
            streams_catalog,
            spool,
            open_url=open_url,
            clock=clock,
            utc_clock=effective_utc_clock,
            sleep_fn=sleep_fn,
        )
        with contextlib.closing(transport):
            yield (
                _StreamRunEnv(
                    lake, streams_catalog, watchlist, spool, transport, effective_utc_clock, plugin_map, run_id
                ),
                target_sources,
                started_at_utc,
            )


def _execute_locked_source_call[T](
    *,
    lake: LakeStore,
    streams_catalog: StreamsCatalog,
    watchlist: WatchlistCatalog,
    spool: StreamSpool,
    transport: HttpTransport,
    utc_clock: Callable[[], datetime],
    plugin_map: Mapping[str, StreamSource],
    source_name: str,
    cycle_id: str,
    acquire_lock: Callable[[], AbstractContextManager[Any]],
    execute_fn: Callable[[StreamSource, StreamRunContext], T],
    fallback_fn: Callable[[str, CompletenessStatus, int, int, str, datetime | None], T],
    target_tiers: frozenset[str] | None = None,
    completeness_detail: str | None = None,
    daemon_mode: bool = False,
    volatility_tracker: VolatilityBurstTracker | None = None,
) -> T:
    if not streams_catalog.get_source(source_name).enabled:
        return fallback_fn("disabled", "complete", 0, 0, "source_disabled_in_catalog", None)
    try:
        with acquire_lock():
            cooldown_until = spool.get_source_cooldown_until(source_name)
            if cooldown_until is not None and ensure_utc(utc_clock()) < ensure_utc(cooldown_until):
                return fallback_fn("cooldown", "partial", 0, 0, "source_in_403_cooldown", ensure_utc(cooldown_until))
            context = StreamRunContext(
                lake=lake,
                streams_catalog=streams_catalog,
                watchlist=watchlist,
                spool=spool,
                transport=transport,
                utc_clock=utc_clock,
                cycle_id=cycle_id,
                target_tiers=target_tiers,
                completeness_detail=completeness_detail,
                daemon_mode=daemon_mode,
                volatility_tracker=volatility_tracker,
            )
            try:
                return execute_fn(get_source_plugin(source_name, plugin_map), context)
            except TransportError as error:
                status = "cooldown" if is_cooldown_error(error.error_kind) else "error"
                return fallback_fn(status, "partial", 1, 1, str(error), error.cooldown_until_utc)
            except (OSError, ValueError, RuntimeError, sqlite3.Error, json.JSONDecodeError) as error:
                return fallback_fn("error", "partial", 0, 1, str(error), None)
    except LakeLocked as lock_error:
        return fallback_fn("locked", "partial", 0, 0, str(lock_error), None)


def _job_result_to_capture_outcome(source_name: str, r: Any) -> SourceCaptureOutcome:
    return SourceCaptureOutcome(
        source_name,
        r.cycle_status,
        r.job_names,
        r.completeness_status,
        r.request_count,
        r.ok_count,
        r.not_modified_count,
        r.error_count,
        r.total_wire_bytes,
        r.item_count,
        r.drift_count,
        r.detail,
        r.cooldown_until_utc,
    )


def _fallback_capture_outcome(
    source_name: str,
    job_names: tuple[str, ...],
    status: str,
    completeness: CompletenessStatus,
    request_count: int,
    error_count: int,
    detail: str,
    cooldown_until_utc: datetime | None,
) -> SourceCaptureOutcome:
    return SourceCaptureOutcome(
        source_name,
        status,
        job_names,
        completeness_status=completeness,
        request_count=request_count,
        error_count=error_count,
        detail=detail,
        cooldown_until_utc=cooldown_until_utc,
    )


def _run_locked_source[T](
    env: _StreamRunEnv,
    source_name: str,
    *,
    execute_fn: Callable[[StreamSource, StreamRunContext], T],
    fallback_fn: Callable[[str, CompletenessStatus, int, int, str, datetime | None], T],
) -> T:
    return _execute_locked_source_call(
        lake=env.lake,
        streams_catalog=env.streams_catalog,
        watchlist=env.watchlist,
        spool=env.spool,
        transport=env.transport,
        utc_clock=env.utc_clock,
        plugin_map=env.plugin_map,
        source_name=source_name,
        cycle_id=f"{env.run_id}_{source_name}",
        acquire_lock=lambda: env.lake.acquire_lock(source_name),
        execute_fn=execute_fn,
        fallback_fn=fallback_fn,
    )


def run_capture(
    lake: LakeStore,
    *,
    job: str,
    sources: Sequence[str] | None = None,
    streams_catalog_path: Path | str | None = None,
    watchlist_path: Path | str | None = None,
    open_url: Callable[..., Any] = urllib.request.urlopen,
    clock: Callable[[], float] = time.monotonic,
    utc_clock: Callable[[], datetime] = utc_now,
    sleep_fn: Callable[[float], None] = time.sleep,
    now_utc: datetime | None = None,
    plugins: Mapping[str, StreamSource] | None = None,
    parallel: bool | None = None,
) -> CaptureRunSummary:
    """Run Bronze market stream capture for one explicit `--job`."""
    if job not in CAPTURE_JOB_NAMES:
        raise ValueError(f"unsupported capture job {job!r}; expected one of {CAPTURE_JOB_NAMES}")

    with _open_stream_env(
        lake,
        run_prefix="cap",
        sources=sources,
        streams_catalog_path=streams_catalog_path,
        watchlist_path=watchlist_path,
        open_url=open_url,
        clock=clock,
        utc_clock=utc_clock,
        sleep_fn=sleep_fn,
        now_utc=now_utc,
        plugins=plugins,
    ) as (env, target_sources, started_at_utc):
        cadence_cfg = env.streams_catalog.defaults.cadence
        nearest_kickoff_utc, kickoff_source = find_nearest_upcoming_kickoff(lake, now_utc=started_at_utc)
        snapshot_interval = compute_snapshot_interval_seconds(nearest_kickoff_utc, cadence_cfg, now_utc=started_at_utc)
        due_jobs = (job,)

        def _capture_one(source_name: str) -> SourceCaptureOutcome:
            return _run_locked_source(
                env,
                source_name,
                execute_fn=lambda plugin, context: _job_result_to_capture_outcome(
                    source_name, plugin.run_jobs(context, due_jobs)
                ),
                fallback_fn=lambda st, comp, req, err, dtl, cd: _fallback_capture_outcome(
                    source_name, due_jobs, st, comp, req, err, dtl, cd
                ),
            )

        outcomes = _dispatch_sources(
            target_sources,
            _capture_one,
            parallel=env.transport.uses_live_pool if parallel is None else parallel,
        )
        finished_at_utc = ensure_utc(env.utc_clock())

    return CaptureRunSummary(
        run_id=env.run_id,
        capture_mode="job",
        started_at_utc=started_at_utc,
        finished_at_utc=finished_at_utc,
        nearest_kickoff_utc=nearest_kickoff_utc,
        kickoff_source=kickoff_source,
        snapshot_interval_seconds=snapshot_interval,
        outcomes=outcomes,
    )


def run_compact(
    lake: LakeStore,
    *,
    include_open_hour: bool = False,
    now_utc: datetime | None = None,
) -> CompactionSummary:
    """Compact closed (or open when requested) hours from the SQLite spool into Zstd Parquet."""
    return compact_market_spool(lake, include_open_hour=include_open_hour, now_utc=now_utc)


def run_backfill(
    lake: LakeStore,
    *,
    sources: Sequence[str] | None = None,
    streams_catalog_path: Path | str | None = None,
    watchlist_path: Path | str | None = None,
    open_url: Callable[..., Any] = urllib.request.urlopen,
    clock: Callable[[], float] = time.monotonic,
    utc_clock: Callable[[], datetime] = utc_now,
    sleep_fn: Callable[[float], None] = time.sleep,
    now_utc: datetime | None = None,
    plugins: Mapping[str, StreamSource] | None = None,
    parallel: bool | None = None,
) -> BackfillRunSummary:
    """Run incremental historical backfill across targeted Bronze market stream sources."""
    with _open_stream_env(
        lake,
        run_prefix="bf",
        sources=sources,
        streams_catalog_path=streams_catalog_path,
        watchlist_path=watchlist_path,
        open_url=open_url,
        clock=clock,
        utc_clock=utc_clock,
        sleep_fn=sleep_fn,
        now_utc=now_utc,
        plugins=plugins,
    ) as (env, target_sources, started_at_utc):

        def _backfill_one(source_name: str) -> SourceBackfillOutcome:
            def _exec(plugin: StreamSource, context: StreamRunContext) -> SourceBackfillOutcome:
                r = plugin.run_backfill(context)
                return SourceBackfillOutcome(
                    source_name,
                    r.cycle_status,
                    r.completeness_status,
                    r.request_count,
                    r.ok_count,
                    r.error_count,
                    r.total_wire_bytes,
                    r.written_backfill_rows,
                    r.item_count,
                    r.detail,
                    r.cooldown_until_utc,
                )

            return _run_locked_source(
                env,
                source_name,
                execute_fn=_exec,
                fallback_fn=lambda st, comp, req, err, dtl, cd: SourceBackfillOutcome(
                    source_name,
                    st,
                    completeness_status=comp,
                    request_count=req,
                    error_count=err,
                    detail=dtl,
                    cooldown_until_utc=cd,
                ),
            )

        outcomes = _dispatch_sources(
            target_sources,
            _backfill_one,
            parallel=env.transport.uses_live_pool if parallel is None else parallel,
        )
        finished_at_utc = ensure_utc(env.utc_clock())

    return BackfillRunSummary(
        run_id=env.run_id,
        started_at_utc=started_at_utc,
        finished_at_utc=finished_at_utc,
        outcomes=outcomes,
    )


def get_market_streams_status(
    lake: LakeStore,
    *,
    streams_catalog_path: Path | str | None = None,
    now_utc: datetime | None = None,
) -> MarketStreamsStatus:
    """Inspect Bronze market stream spool, cadence, circuit breakers, locks, and compacted partitions."""
    checked_at_utc = ensure_utc(now_utc or utc_now())
    streams_catalog = load_streams_catalog(streams_catalog_path)
    with StreamSpool(lake) as spool:
        spool_summary = spool.get_status_summary()
        all_source_names = tuple(sorted(set(streams_catalog.sources) | set(spool_summary.sources)))
        cadence_cfg = streams_catalog.defaults.cadence
        nearest_kickoff_utc, kickoff_source = find_nearest_upcoming_kickoff(lake, now_utc=checked_at_utc)
        snapshot_interval = compute_snapshot_interval_seconds(nearest_kickoff_utc, cadence_cfg, now_utc=checked_at_utc)
        sources_status: dict[str, MarketSourceStatus] = {}
        for source_name in all_source_names:
            src_cfg = streams_catalog.sources.get(source_name)
            src_spool = spool_summary.sources.get(source_name)
            latest_compacted_hour, compacted_obs_files = _scan_compacted_observations(lake, source_name)
            enabled = src_cfg is not None and src_cfg.enabled
            due_for_source = (
                tuple(
                    j
                    for j in CAPTURE_JOB_NAMES
                    if is_job_due(
                        spool,
                        source_name,
                        j,
                        cadence_cfg.catalog_interval_seconds if j == "catalog" else snapshot_interval,
                        checked_at_utc,
                    )
                )
                if enabled
                else ()
            )
            sources_status[source_name] = MarketSourceStatus(
                source_name=source_name,
                enabled=enabled,
                latest_observation_utc=src_spool.latest_observation_utc if src_spool else None,
                latest_compacted_hour=latest_compacted_hour,
                compacted_observation_files=compacted_obs_files,
                uncompacted_observations=src_spool.uncompacted_observations if src_spool else 0,
                uncompacted_blobs=src_spool.uncompacted_blobs if src_spool else 0,
                uncompacted_cycles=src_spool.uncompacted_cycles if src_spool else 0,
                uncompacted_backfill=src_spool.uncompacted_backfill if src_spool else 0,
                uncompacted_dlq=src_spool.uncompacted_dlq if src_spool else 0,
                uncompacted_drift=src_spool.uncompacted_drift if src_spool else 0,
                cooldown_until_utc=src_spool.cooldown_until_utc if src_spool else None,
                open_circuit_breakers=src_spool.open_circuit_breakers if src_spool else 0,
                due_jobs=due_for_source,
                backfill_due=enabled
                and is_backfill_due(spool, source_name, streams_catalog.defaults.cadence, now_utc=checked_at_utc),
                job_watermarks=src_spool.job_watermarks if src_spool else {},
            )

    return MarketStreamsStatus(
        checked_at_utc=checked_at_utc,
        spool_exists=lake.markets_spool_db_path.is_file(),
        nearest_kickoff_utc=nearest_kickoff_utc,
        kickoff_source=kickoff_source,
        snapshot_interval_seconds=snapshot_interval,
        uncompacted_observations=spool_summary.uncompacted_observations,
        uncompacted_blobs=spool_summary.uncompacted_blobs,
        uncompacted_cycles=spool_summary.uncompacted_cycles,
        uncompacted_backfill=spool_summary.uncompacted_backfill,
        uncompacted_dlq=spool_summary.uncompacted_dlq,
        uncompacted_drift=spool_summary.uncompacted_drift,
        total_known_blobs=spool_summary.total_known_blobs,
        active_locks=tuple(lake.list_active_lock_resources()),
        sources=sources_status,
        circuit_breakers=spool_summary.circuit_breakers,
    )


@dataclass(frozen=True, slots=True)
class StreamDaemonSummary:
    """Summary returned when `StreamCollectorDaemon.run` completes or exits."""

    run_id: str
    state: Literal["stopped", "error", "dry_run", "already_running"]
    started_at_utc: datetime
    finished_at_utc: datetime
    sources: tuple[str, ...]
    ws_enabled: bool
    ws_batches_written: int
    rest_cycles_completed: int
    clv_anchors_fired: int
    clock_jumps_detected: int
    last_error: str | None = None


@dataclass(slots=True)
class _TierPollSlot:
    source_name: str
    tier_key: str
    tiers: frozenset[str]
    jobs: tuple[str, ...]
    last_run_mono: float | None = None
    last_run_utc: datetime | None = None
    retry_at_mono: float | None = None


def _slot_base_interval_seconds(
    source_name: str,
    tier_key: str,
    *,
    cadence: TieredCadenceConfig,
    watchlist: WatchlistCatalog,
    nearest_kickoff_utc: datetime | None,
    nearest_tier2_kickoff_utc: datetime | None,
    has_tier1: bool,
    has_tier2: bool,
    now_utc: datetime,
) -> float:
    if source_name == "polymarket":
        if tier_key == "tier1":
            return float(
                min(
                    watchlist.polymarket.gamma_rest_tier1_interval_seconds,
                    cadence.tier1_polymarket_gamma_interval_seconds,
                )
            )
        if tier_key == "tier2":
            return float(
                min(
                    watchlist.polymarket.gamma_rest_tier2_interval_seconds,
                    cadence.tier2_polymarket_gamma_interval_seconds,
                )
            )
        return float(cadence.tier3_futures_interval_seconds)
    if has_tier1:
        return float(cadence.tier1_bovada_interval_seconds)
    if has_tier2:
        return float(compute_snapshot_interval_seconds(nearest_kickoff_utc, cadence, now_utc=now_utc))
    return float(cadence.tier3_futures_interval_seconds)


def _next_clv_anchor_delay_seconds(
    now_utc: datetime,
    kickoffs: Sequence[GameKickoffWindow],
    tracker: ClvAnchorTracker,
) -> float | None:
    nearest_delay: float | None = None
    for kickoff in kickoffs:
        ko_utc = ensure_utc(kickoff.kickoff_utc)
        for offset_minutes in tracker.offsets_minutes:
            key = (kickoff.game_id, ko_utc, offset_minutes)
            if key in tracker.fired_anchors or key in tracker.skipped_anchors:
                continue
            anchor_utc = ko_utc - timedelta(minutes=offset_minutes)
            delta = (anchor_utc - now_utc).total_seconds()
            if 0.0 <= delta:
                nearest_delay = delta if nearest_delay is None else min(nearest_delay, delta)
    return nearest_delay


def _has_live_collector_pid(lake: LakeStore) -> bool:
    lock_path = lake.lock_path("collector")
    if not lock_path.is_file():
        return False
    try:
        lock_info = json.loads(lock_path.read_text(encoding="utf-8"))
    except OSError, ValueError:
        return False
    pid = lock_info.get("pid") if isinstance(lock_info, dict) else None
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
        return False
    return lake.is_lock_held("collector")


class StreamCollectorDaemon:
    """Persistent hybrid `asyncio` Bronze market collector combining Polymarket WS and tiered REST polling."""

    def __init__(
        self,
        lake: LakeStore,
        *,
        streams_catalog_path: Path | str | None = None,
        watchlist_path: Path | str | None = None,
        sources: Sequence[str] | None = None,
        open_url: Callable[..., Any] | None = None,
        connect_fn: Callable[..., Any] | None = None,
        clock: Callable[[], float] = time.monotonic,
        utc_clock: Callable[[], datetime] = utc_now,
        sleep_fn: Callable[[float], Awaitable[Any]] = asyncio.sleep,
        once: bool = False,
        max_seconds: float | None = None,
        heartbeat_interval_seconds: float = 60.0,
        watchdog_interval_seconds: float = 15.0,
        clock_jump_threshold_seconds: float = 30.0,
        dry_run: bool = False,
        plugins: Mapping[str, StreamSource] | None = None,
        sync_sleep_fn: Callable[[float], None] = time.sleep,
        lock_retry_seconds: float = 5.0,
        exit_zero_if_locked: bool = False,
    ) -> None:
        for field_name, val in (
            ("max_seconds", max_seconds),
            ("heartbeat_interval_seconds", heartbeat_interval_seconds),
            ("watchdog_interval_seconds", watchdog_interval_seconds),
            ("clock_jump_threshold_seconds", clock_jump_threshold_seconds),
            ("lock_retry_seconds", lock_retry_seconds),
        ):
            if val is not None and val <= 0.0:
                raise ValueError(f"{field_name} must be > 0")

        self._lake = lake
        self._streams_catalog_path = streams_catalog_path
        self._watchlist_path = watchlist_path
        self._sources = tuple(sources) if sources is not None else None
        self._open_url = open_url
        self._connect_fn = connect_fn
        self._clock = clock
        self._utc_clock = utc_clock
        self._sleep_fn = sleep_fn
        self._sync_sleep_fn = sync_sleep_fn
        self._once = once
        self._max_seconds = float(max_seconds) if max_seconds is not None else None
        self._heartbeat_interval_seconds = float(heartbeat_interval_seconds)
        self._watchdog_interval_seconds = float(watchdog_interval_seconds)
        self._clock_jump_threshold_seconds = float(clock_jump_threshold_seconds)
        self._dry_run = dry_run
        self._plugins = plugins
        self._lock_retry_seconds = float(lock_retry_seconds)
        self._exit_zero_if_locked = bool(exit_zero_if_locked)

        self._source_locks: dict[str, threading.Lock] = {name: threading.Lock() for name in ("bovada", "polymarket")}
        self._active_worker_futures: set[asyncio.Future[Any]] = set()
        self._stop_event: asyncio.Event | None = None
        self._schedule_wake_event: asyncio.Event | None = None

        self._run_id: str = ""
        self._state: str = "idle"
        self._started_at_utc: datetime | None = None
        self._target_sources: tuple[str, ...] = ()
        self._ws_feed: PolymarketClobWebSocketFeed | None = None
        self._volatility_tracker: VolatilityBurstTracker | None = None
        self._clv_tracker: ClvAnchorTracker | None = None
        self._rest_cycles_completed = 0
        self._clv_anchors_fired = 0
        self._clock_jumps_detected = 0
        self._last_error: str | None = None
        self._slots: dict[tuple[str, str], _TierPollSlot] = {}

    @property
    def state(self) -> str:
        return self._state

    @property
    def started_at_utc(self) -> datetime | None:
        return self._started_at_utc

    @property
    def target_sources(self) -> tuple[str, ...]:
        return self._target_sources

    @property
    def ws_connected(self) -> bool:
        return self._ws_feed.is_connected if self._ws_feed is not None else False

    @property
    def last_ws_frame_utc(self) -> datetime | None:
        return self._ws_feed.last_frame_utc if self._ws_feed is not None else None

    @property
    def ws_batches_written(self) -> int:
        return self._ws_feed.batches_written if self._ws_feed is not None else 0

    @property
    def rest_cycles_completed(self) -> int:
        return self._rest_cycles_completed

    @property
    def clv_anchors_fired(self) -> int:
        return self._clv_anchors_fired

    @property
    def bursts_active(self) -> int:
        if self._volatility_tracker is None:
            return 0
        return self._volatility_tracker.active_burst_count(now_monotonic=float(self._clock()))

    @property
    def clock_jumps_detected(self) -> int:
        return self._clock_jumps_detected

    @property
    def last_error(self) -> str | None:
        if self._last_error is not None:
            return self._last_error
        return self._ws_feed.last_error if self._ws_feed is not None else None

    @property
    def volatility_tracker(self) -> VolatilityBurstTracker | None:
        return self._volatility_tracker

    @property
    def clv_tracker(self) -> ClvAnchorTracker | None:
        return self._clv_tracker

    def heartbeat_snapshot(self) -> dict[str, Any]:
        """Build the current JSON-serializable `collector_heartbeat.json` payload."""
        now_utc = ensure_utc(self._utc_clock())
        started = self._started_at_utc or now_utc
        last_frame = self.last_ws_frame_utc
        return {
            "pid": os.getpid(),
            "state": self._state,
            "started_at_utc": format_utc_iso(started),
            "updated_at_utc": format_utc_iso(now_utc),
            "sources": list(self._target_sources),
            "ws_connected": self.ws_connected,
            "last_ws_frame_utc": format_utc_iso(last_frame) if last_frame is not None else None,
            "ws_batches_written": self.ws_batches_written,
            "rest_cycles_completed": self._rest_cycles_completed,
            "clv_anchors_fired": self._clv_anchors_fired,
            "bursts_active": self.bursts_active,
            "clock_jumps_detected": self._clock_jumps_detected,
            "last_error": self.last_error,
        }

    def _write_heartbeat(self) -> None:
        write_json_atomic(self._lake.collector_heartbeat_path, self.heartbeat_snapshot())

    @contextlib.contextmanager
    def _acquire_source_lock(self, source_name: str) -> Iterator[None]:
        in_proc_lock = self._source_locks.setdefault(source_name, threading.Lock())
        with in_proc_lock, self._lake.acquire_lock(source_name):
            yield

    async def _run_in_thread[T](self, func: Callable[..., T], *args: Any, **kwargs: Any) -> T:
        loop = asyncio.get_running_loop()
        bound = functools.partial(func, *args, **kwargs)
        fut = loop.run_in_executor(None, bound)
        self._active_worker_futures.add(fut)
        try:
            return await fut
        finally:
            self._active_worker_futures.discard(fut)

    async def _drain_active_workers(self) -> None:
        while self._active_worker_futures:
            pending = [fut for fut in self._active_worker_futures if not fut.done()]
            if not pending:
                self._active_worker_futures.clear()
                return
            await asyncio.gather(*(asyncio.shield(fut) for fut in pending), return_exceptions=True)

    def _poll_source_sync(
        self,
        source_name: str,
        *,
        streams_catalog: StreamsCatalog,
        watchlist: WatchlistCatalog,
        spool: StreamSpool,
        transport: HttpTransport,
        plugin_map: Mapping[str, StreamSource],
        job_names: tuple[str, ...],
        target_tiers: frozenset[str] | None,
        completeness_detail: str | None,
        volatility_tracker: VolatilityBurstTracker,
        cycle_id: str,
    ) -> SourceCaptureOutcome:
        return _execute_locked_source_call(
            lake=self._lake,
            streams_catalog=streams_catalog,
            watchlist=watchlist,
            spool=spool,
            transport=transport,
            utc_clock=self._utc_clock,
            plugin_map=plugin_map,
            source_name=source_name,
            cycle_id=cycle_id,
            acquire_lock=lambda: self._acquire_source_lock(source_name),
            execute_fn=lambda plugin, context: _job_result_to_capture_outcome(
                source_name, plugin.run_jobs(context, job_names)
            ),
            fallback_fn=lambda st, comp, req, err, dtl, cd: _fallback_capture_outcome(
                source_name, job_names, st, comp, req, err, dtl, cd
            ),
            target_tiers=target_tiers,
            completeness_detail=completeness_detail,
            daemon_mode=True,
            volatility_tracker=volatility_tracker,
        )

    def _sync_slots(
        self,
        *,
        active_sources: Sequence[str],
        has_tier1: bool,
        has_tier2: bool,
        catalog_due_by_source: Mapping[str, bool],
    ) -> None:
        desired: dict[tuple[str, str], tuple[frozenset[str], tuple[str, ...]]] = {}
        for source_name in active_sources:
            cat_jobs: tuple[str, ...] = ("catalog",) if catalog_due_by_source.get(source_name, False) else ()
            if source_name == "polymarket":
                if has_tier1:
                    desired[(source_name, "tier1")] = (frozenset({"tier1"}), (*cat_jobs, "snapshot"))
                if has_tier2:
                    desired[(source_name, "tier2")] = (frozenset({"tier2"}), (*cat_jobs, "snapshot"))
                desired[(source_name, "tier3")] = (frozenset({"tier3"}), ("catalog", "snapshot"))
            else:
                active_tiers = frozenset(
                    t for t, enabled in (("tier1", has_tier1), ("tier2", has_tier2)) if enabled
                ) or frozenset({"tier3"})
                desired[(source_name, "active")] = (active_tiers, (*cat_jobs, "snapshot"))

        for key in list(self._slots):
            if key not in desired:
                del self._slots[key]
        for key, (tiers, jobs) in desired.items():
            if key in self._slots:
                self._slots[key].tiers = tiers
                self._slots[key].jobs = jobs
            else:
                self._slots[key] = _TierPollSlot(source_name=key[0], tier_key=key[1], tiers=tiers, jobs=jobs)

    def _reset_schedule_timers_on_clock_jump(self, now_mono: float, now_utc: datetime) -> None:
        for slot in self._slots.values():
            if slot.last_run_utc is not None:
                elapsed_wall = max(0.0, (ensure_utc(now_utc) - ensure_utc(slot.last_run_utc)).total_seconds())
                slot.last_run_mono = now_mono - elapsed_wall
            else:
                slot.last_run_mono = None
            slot.retry_at_mono = None
        if self._schedule_wake_event is not None:
            self._schedule_wake_event.set()

    async def _run_polymarket_ws_task(self, stop_event: asyncio.Event) -> None:
        assert self._ws_feed is not None
        try:
            await self._ws_feed.run(stop_event)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._last_error = f"polymarket_ws: {type(exc).__name__}: {exc}"
            logger.exception("polymarket_ws_task failed")
            if isinstance(exc, PermissionError):
                raise

    async def _run_rest_scheduler_task(
        self,
        *,
        stop_event: asyncio.Event,
        wake_event: asyncio.Event,
        streams_catalog: StreamsCatalog,
        watchlist: WatchlistCatalog,
        spool: StreamSpool,
        transport: HttpTransport,
        plugin_map: Mapping[str, StreamSource],
        active_sources: tuple[str, ...],
        volatility_tracker: VolatilityBurstTracker,
        clv_tracker: ClvAnchorTracker,
        deadline_mono: float | None,
    ) -> None:
        cadence = streams_catalog.defaults.cadence
        if not active_sources:
            if self._once:
                stop_event.set()
            return

        last_catalog_run_utc: dict[str, datetime | None] = {}
        for source_name in active_sources:
            wm = await self._run_in_thread(spool.get_job_watermark, source_name, "catalog")
            last_catalog_run_utc[source_name] = wm.last_run_at_utc if wm is not None else None

        last_kickoffs_refresh_mono: float | None = None
        kickoffs: tuple[GameKickoffWindow, ...] = ()
        poll_seq = 0

        while not stop_event.is_set():
            now_mono = float(self._clock())
            if deadline_mono is not None and now_mono >= deadline_mono:
                stop_event.set()
                return
            now_utc = ensure_utc(self._utc_clock())

            if (
                last_kickoffs_refresh_mono is None
                or (now_mono - last_kickoffs_refresh_mono) >= 60.0
                or wake_event.is_set()
            ):
                kickoffs = await self._run_in_thread(
                    load_upcoming_kickoffs,
                    self._lake,
                    lookahead_days=cadence.tier2_window_days,
                    now_utc=now_utc,
                )
                last_kickoffs_refresh_mono = now_mono

            if wake_event.is_set():
                wake_event.clear()

            tier1_kickoffs: list[GameKickoffWindow] = []
            tier2_kickoffs: list[GameKickoffWindow] = []
            for k in kickoffs:
                tier = classify_market_tier(k.kickoff_utc, now_utc=now_utc, config=cadence)
                if tier == "tier1":
                    tier1_kickoffs.append(k)
                elif tier == "tier2":
                    tier2_kickoffs.append(k)
            has_tier1, has_tier2 = bool(tier1_kickoffs), bool(tier2_kickoffs)
            nearest_kickoff_utc = kickoffs[0].kickoff_utc if kickoffs else None
            nearest_tier2_kickoff_utc = tier2_kickoffs[0].kickoff_utc if tier2_kickoffs else None

            catalog_due_by_source: dict[str, bool] = {}
            for source_name in active_sources:
                last_cat = last_catalog_run_utc.get(source_name)
                catalog_due_by_source[source_name] = (
                    last_cat is None or (now_utc - last_cat).total_seconds() >= cadence.catalog_interval_seconds
                )

            self._sync_slots(
                active_sources=active_sources,
                has_tier1=has_tier1,
                has_tier2=has_tier2,
                catalog_due_by_source=catalog_due_by_source,
            )

            anchor_events = clv_tracker.evaluate(now_utc, kickoffs)
            anchor_detail: str | None = None
            if anchor_events:
                self._clv_anchors_fired += len(anchor_events)
                anchor_detail = ";".join(dict.fromkeys(ev.completeness_detail for ev in anchor_events))

            due_by_source: dict[str, list[_TierPollSlot]] = {}
            next_due_delay: float | None = None
            if self._once:
                for source_name in active_sources:
                    if source_slots := [slot for slot in self._slots.values() if slot.source_name == source_name]:
                        due_by_source[source_name] = source_slots
            elif anchor_detail is not None:
                for source_name in active_sources:
                    source_slots = [slot for slot in self._slots.values() if slot.source_name == source_name]
                    if preferred := ([s for s in source_slots if s.tier_key in {"tier1", "active"}] or source_slots):
                        due_by_source[source_name] = preferred
            else:
                for slot in self._slots.values():
                    base_interval = _slot_base_interval_seconds(
                        slot.source_name,
                        slot.tier_key,
                        cadence=cadence,
                        watchlist=watchlist,
                        nearest_kickoff_utc=nearest_kickoff_utc,
                        nearest_tier2_kickoff_utc=nearest_tier2_kickoff_utc,
                        has_tier1=has_tier1,
                        has_tier2=has_tier2,
                        now_utc=now_utc,
                    )
                    effective_interval = (
                        base_interval
                        if slot.source_name == "polymarket"
                        else volatility_tracker.effective_interval_seconds(
                            slot.source_name, base_interval, now_monotonic=now_mono
                        )
                    )
                    if slot.retry_at_mono is not None:
                        due_in = max(0.0, slot.retry_at_mono - now_mono)
                    elif slot.last_run_mono is None:
                        due_in = 0.0
                    else:
                        due_in = max(0.0, effective_interval - (now_mono - slot.last_run_mono))
                    if due_in <= 0.0:
                        due_by_source.setdefault(slot.source_name, []).append(slot)
                    else:
                        next_due_delay = due_in if next_due_delay is None else min(next_due_delay, due_in)

            if due_by_source:
                once_tiers = frozenset(
                    t for t, active in (("tier1", has_tier1), ("tier2", has_tier2)) if active
                ) or frozenset({"tier3"})
                poll_specs: list[tuple[str, list[_TierPollSlot], frozenset[str], tuple[str, ...]]] = []
                for source_name, slots_for_source in due_by_source.items():
                    if self._once:
                        merged_tiers = once_tiers
                        merged_jobs: tuple[str, ...] = (
                            ("catalog", "snapshot") if source_name == "polymarket" else ("snapshot",)
                        )
                    else:
                        merged_tiers = frozenset().union(*(s.tiers for s in slots_for_source))
                        merged_jobs = tuple(
                            j for j in CAPTURE_JOB_NAMES if any(j in s.jobs for s in slots_for_source)
                        ) or ("snapshot",)
                    poll_specs.append((source_name, slots_for_source, merged_tiers, merged_jobs))

                async def _dispatch_one(
                    source_name: str,
                    slots_for_source: list[_TierPollSlot],
                    target_tiers: frozenset[str],
                    job_names: tuple[str, ...],
                    detail_text: str | None,
                ) -> None:
                    nonlocal poll_seq
                    poll_seq += 1
                    outcome = await self._run_in_thread(
                        self._poll_source_sync,
                        source_name,
                        streams_catalog=streams_catalog,
                        watchlist=watchlist,
                        spool=spool,
                        transport=transport,
                        plugin_map=plugin_map,
                        job_names=job_names,
                        target_tiers=target_tiers,
                        completeness_detail=detail_text,
                        volatility_tracker=volatility_tracker,
                        cycle_id=f"{self._run_id}_{source_name}_{poll_seq}",
                    )
                    done_mono = float(self._clock())
                    done_utc = ensure_utc(self._utc_clock())
                    if outcome.capture_status == "locked":
                        logger.warning("%s poll deferred while external lock held: %s", source_name, outcome.detail)
                        for slot in slots_for_source:
                            slot.retry_at_mono = done_mono + self._lock_retry_seconds
                        return
                    self._rest_cycles_completed += 1
                    for slot in slots_for_source:
                        slot.last_run_mono, slot.last_run_utc, slot.retry_at_mono = done_mono, done_utc, None
                    if "catalog" in job_names and outcome.capture_status not in {"cooldown", "error"}:
                        last_catalog_run_utc[source_name] = done_utc
                    if outcome.capture_status == "error":
                        self._last_error = f"{source_name}: {outcome.detail or 'error'}"
                    elif self._last_error is not None and self._last_error.startswith(f"{source_name}: "):
                        self._last_error = None
                    if source_name == "polymarket" and self._ws_feed is not None and not self._ws_feed.active_token_ids:
                        self._ws_feed.request_reconnect()

                await asyncio.gather(
                    *(
                        _dispatch_one(src, s_slots, tiers, jobs, anchor_detail)
                        for src, s_slots, tiers, jobs in poll_specs
                    )
                )
                if not self._once:
                    continue

            if self._once:
                stop_event.set()
                return

            next_anchor_delay = _next_clv_anchor_delay_seconds(now_utc, kickoffs, clv_tracker)
            wait_candidates = [self._watchdog_interval_seconds]
            if next_due_delay is not None:
                wait_candidates.append(next_due_delay)
            if next_anchor_delay is not None:
                wait_candidates.append(max(0.05, next_anchor_delay))
            if deadline_mono is not None:
                wait_candidates.append(max(0.0, deadline_mono - now_mono))
            wait_seconds = max(0.01, min(wait_candidates))
            await wait_interruptible(self._sleep_fn, wait_seconds, stop_event, wake_event)

    async def _run_watchdog_and_heartbeat_task(
        self,
        *,
        stop_event: asyncio.Event,
        deadline_mono: float | None,
    ) -> None:
        last_mono = float(self._clock())
        last_wall = ensure_utc(self._utc_clock()).timestamp()
        last_heartbeat_mono = last_mono

        while not stop_event.is_set():
            now_mono = float(self._clock())
            if deadline_mono is not None and now_mono >= deadline_mono:
                stop_event.set()
                return

            since_hb = max(0.0, now_mono - last_heartbeat_mono)
            hb_due_in = max(0.01, self._heartbeat_interval_seconds - since_hb)
            wait_candidates = [self._watchdog_interval_seconds, hb_due_in]
            if deadline_mono is not None:
                wait_candidates.append(max(0.0, deadline_mono - now_mono))
            wait_seconds = max(0.01, min(wait_candidates))

            await wait_interruptible(self._sleep_fn, wait_seconds, stop_event)
            if stop_event.is_set():
                return

            curr_mono = float(self._clock())
            curr_utc = ensure_utc(self._utc_clock())
            curr_wall = curr_utc.timestamp()

            wall_delta = curr_wall - last_wall
            mono_delta = curr_mono - last_mono
            if abs(wall_delta - mono_delta) > self._clock_jump_threshold_seconds:
                self._clock_jumps_detected += 1
                logger.warning(
                    "clock jump detected (wall_delta=%.2fs, mono_delta=%.2fs); reconnecting WS and resetting REST schedules",
                    wall_delta,
                    mono_delta,
                )
                if self._ws_feed is not None:
                    self._ws_feed.request_reconnect()
                self._reset_schedule_timers_on_clock_jump(curr_mono, curr_utc)

            last_mono = curr_mono
            last_wall = curr_wall

            if deadline_mono is not None and curr_mono >= deadline_mono:
                stop_event.set()
                return

            if (curr_mono - last_heartbeat_mono) >= self._heartbeat_interval_seconds:
                self._write_heartbeat()
                last_heartbeat_mono = curr_mono

    def _install_signal_handlers(self, stop_event: asyncio.Event) -> Callable[[], None]:
        loop = asyncio.get_running_loop()
        loop_signals: list[signal.Signals] = []
        fallback_signals: list[tuple[signal.Signals, Any]] = []
        sig_list = [signal.SIGINT]
        if hasattr(signal, "SIGTERM"):
            sig_list.append(signal.SIGTERM)

        def _on_signal() -> None:
            stop_event.set()
            if self._schedule_wake_event is not None:
                self._schedule_wake_event.set()

        for sig in sig_list:
            try:
                loop.add_signal_handler(sig, _on_signal)
                loop_signals.append(sig)
            except NotImplementedError, RuntimeError, ValueError:
                if threading.current_thread() is threading.main_thread():
                    prev = signal.getsignal(sig)
                    signal.signal(sig, lambda _signum, _frame: loop.call_soon_threadsafe(_on_signal))
                    fallback_signals.append((sig, prev))

        def _restore() -> None:
            for sig in loop_signals:
                with contextlib.suppress(NotImplementedError, RuntimeError, ValueError):
                    loop.remove_signal_handler(sig)
            for sig, prev in fallback_signals:
                with contextlib.suppress(ValueError, OSError):
                    signal.signal(sig, prev)

        return _restore

    def _build_summary(
        self,
        state: Literal["stopped", "error", "dry_run", "already_running"],
        started_at_utc: datetime,
        finished_at_utc: datetime,
        sources: tuple[str, ...],
        ws_enabled: bool,
    ) -> StreamDaemonSummary:
        return StreamDaemonSummary(
            run_id=self._run_id,
            state=state,
            started_at_utc=started_at_utc,
            finished_at_utc=finished_at_utc,
            sources=sources,
            ws_enabled=ws_enabled,
            ws_batches_written=self.ws_batches_written,
            rest_cycles_completed=self._rest_cycles_completed,
            clv_anchors_fired=self._clv_anchors_fired,
            clock_jumps_detected=self._clock_jumps_detected,
            last_error=self.last_error,
        )

    async def run(self, stop_event: asyncio.Event | None = None) -> StreamDaemonSummary:
        """Run the hybrid WebSocket + tiered REST collector daemon until stopped, `--once`, or `--max-seconds`."""
        streams_catalog, watchlist, plugin_map, target_sources = _resolve_stream_runtime(
            self._lake,
            streams_catalog_path=self._streams_catalog_path,
            watchlist_path=self._watchlist_path,
            sources=self._sources,
            plugins=self._plugins,
        )
        started_at_utc = ensure_utc(self._utc_clock())
        self._started_at_utc = started_at_utc
        self._run_id = f"stream_{started_at_utc:%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:8]}"
        active_sources = tuple(s for s in target_sources if streams_catalog.get_source(s).enabled)
        self._target_sources = active_sources

        poly_cfg = streams_catalog.sources.get("polymarket")
        ws_enabled = (
            "polymarket" in active_sources
            and poly_cfg is not None
            and poly_cfg.enabled
            and poly_cfg.websocket is not None
        )

        self._ws_feed = None
        self._rest_cycles_completed = 0
        self._clv_anchors_fired = 0
        self._clock_jumps_detected = 0
        self._last_error = None
        if self._dry_run:
            self._state = "stopped"
            return self._build_summary("dry_run", started_at_utc, started_at_utc, active_sources, ws_enabled)

        effective_stop = stop_event if stop_event is not None else asyncio.Event()
        wake_event = asyncio.Event()
        self._stop_event = effective_stop
        self._schedule_wake_event = wake_event
        self._slots.clear()

        cadence = streams_catalog.defaults.cadence
        volatility_tracker = VolatilityBurstTracker(cadence, clock=self._clock)
        clv_tracker = ClvAnchorTracker(offsets_minutes=cadence.clv_anchor_offsets_minutes, grace_window_seconds=180.0)
        self._volatility_tracker = volatility_tracker
        self._clv_tracker = clv_tracker

        start_mono = float(self._clock())
        deadline_mono = start_mono + self._max_seconds if self._max_seconds is not None else None

        def _on_ws_probability_delta(asset_id: str, delta: float) -> None:
            if volatility_tracker.observe_probability_delta("polymarket", asset_id, delta):
                wake_event.set()

        lock_stack = contextlib.ExitStack()
        try:
            lock_stack.enter_context(self._lake.acquire_lock("collector"))
        except LakeLocked as lock_error:
            if self._exit_zero_if_locked and _has_live_collector_pid(self._lake):
                logger.info("collector already running (%s); exiting cleanly", lock_error)
                self._state = "already_running"
                finished_at_utc = ensure_utc(self._utc_clock())
                return self._build_summary(
                    "already_running",
                    started_at_utc,
                    finished_at_utc,
                    active_sources,
                    ws_enabled,
                )
            raise

        with lock_stack:
            spool = StreamSpool(self._lake)
            transport = _build_http_transport(
                streams_catalog,
                spool,
                open_url=self._open_url,
                clock=self._clock,
                utc_clock=self._utc_clock,
                sleep_fn=self._sync_sleep_fn,
            )
            ws_feed: PolymarketClobWebSocketFeed | None = None
            if ws_enabled and not self._once:
                assert poly_cfg is not None and poly_cfg.websocket is not None
                ws_feed = PolymarketClobWebSocketFeed(
                    lake=self._lake,
                    spool=spool,
                    config=poly_cfg.websocket,
                    token_ids_provider=lambda: load_polymarket_ws_token_ids(
                        spool,
                        lookahead_days=watchlist.polymarket.ws_lookahead_days,
                        post_kickoff_minutes=watchlist.polymarket.ws_post_kickoff_minutes,
                        now_utc=ensure_utc(self._utc_clock()),
                    ),
                    acquire_source_lock=lambda: self._acquire_source_lock("polymarket"),
                    connect_fn=self._connect_fn,
                    clock=self._clock,
                    utc_clock=self._utc_clock,
                    sleep_fn=self._sleep_fn,
                    on_probability_delta=_on_ws_probability_delta,
                )
            self._ws_feed = ws_feed
            self._state = "running"
            self._write_heartbeat()
            restore_signals = self._install_signal_handlers(effective_stop)
            tasks: list[asyncio.Task[Any]] = []
            try:
                if ws_feed is not None:
                    tasks.append(asyncio.create_task(self._run_polymarket_ws_task(effective_stop)))
                tasks.append(
                    asyncio.create_task(
                        self._run_rest_scheduler_task(
                            stop_event=effective_stop,
                            wake_event=wake_event,
                            streams_catalog=streams_catalog,
                            watchlist=watchlist,
                            spool=spool,
                            transport=transport,
                            plugin_map=plugin_map,
                            active_sources=active_sources,
                            volatility_tracker=volatility_tracker,
                            clv_tracker=clv_tracker,
                            deadline_mono=deadline_mono,
                        )
                    )
                )
                tasks.append(
                    asyncio.create_task(
                        self._run_watchdog_and_heartbeat_task(
                            stop_event=effective_stop,
                            deadline_mono=deadline_mono,
                        )
                    )
                )

                done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_EXCEPTION)
                for task in done:
                    if not task.cancelled() and (exc := task.exception()) is not None:
                        raise exc
                if pending:
                    await asyncio.gather(*pending)
                self._state = "stopped"
            except BaseException as exc:
                effective_stop.set()
                wake_event.set()
                if not isinstance(exc, asyncio.CancelledError):
                    self._state = "error"
                    self._last_error = f"{type(exc).__name__}: {exc}"
                else:
                    self._state = "stopped"
                raise
            finally:
                effective_stop.set()
                wake_event.set()
                restore_signals()
                for task in tasks:
                    if not task.done():
                        with contextlib.suppress(BaseException):
                            await task
                await self._drain_active_workers()
                if self._state == "running":
                    self._state = "stopped"
                with contextlib.suppress(OSError):
                    self._write_heartbeat()
                transport.close()
                spool.close()
                self._stop_event = None
                self._schedule_wake_event = None

        finished_at_utc = ensure_utc(self._utc_clock())
        return self._build_summary(
            "error" if self._state == "error" else "stopped",
            started_at_utc,
            finished_at_utc,
            active_sources,
            ws_enabled,
        )


__all__ = [
    "DEFAULT_SOURCE_PLUGINS",
    "BackfillRunSummary",
    "CaptureRunSummary",
    "MarketSourceStatus",
    "MarketStreamsStatus",
    "SourceBackfillOutcome",
    "SourceCaptureOutcome",
    "StreamCollectorDaemon",
    "StreamDaemonSummary",
    "get_market_streams_status",
    "get_source_plugin",
    "run_backfill",
    "run_capture",
    "run_compact",
]
