"""Orchestration runner and status reporting for Bronze market polling streams."""

from __future__ import annotations

import json
import re
import sqlite3
import time
import urllib.request
import uuid
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Literal

from nfl_lake.bronze.streams.cadence import (
    CAPTURE_JOB_NAMES,
    evaluate_due_jobs,
    is_backfill_due,
)
from nfl_lake.bronze.streams.compact import CompactionSummary, compact_market_spool
from nfl_lake.bronze.streams.config import (
    StreamsCatalog,
    load_streams_catalog,
    load_watchlist_catalog,
)
from nfl_lake.bronze.streams.sources.base import (
    StreamRunContext,
    StreamSource,
    ensure_utc,
    is_cooldown_error,
)
from nfl_lake.bronze.streams.sources.bovada import BovadaSource
from nfl_lake.bronze.streams.sources.kalshi import KalshiSource
from nfl_lake.bronze.streams.sources.polymarket import PolymarketSource
from nfl_lake.bronze.streams.spool import CompletenessStatus, JobWatermarkRecord, StreamSpool
from nfl_lake.bronze.streams.transport import CircuitBreakerState, HttpTransport, TransportError
from nfl_lake.platform.store import LakeLocked, LakeStore, utc_now

_DT_DIR_PATTERN = re.compile(r"^dt=(\d{4}-\d{2}-\d{2})$")
_HR_DIR_PATTERN = re.compile(r"^hr=(\d{2})$")

DEFAULT_SOURCE_PLUGINS: dict[str, StreamSource] = {
    "bovada": BovadaSource(),
    "kalshi": KalshiSource(),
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
    completeness_status: CompletenessStatus
    request_count: int
    ok_count: int
    not_modified_count: int
    error_count: int
    total_wire_bytes: int
    item_count: int
    drift_count: int
    detail: str | None = None
    cooldown_until_utc: datetime | None = None


@dataclass(frozen=True)
class CaptureRunSummary:
    """Aggregate summary across all targeted sources for one `bronze capture` invocation."""

    run_id: str
    capture_mode: Literal["auto", "job"]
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
    completeness_status: CompletenessStatus
    request_count: int
    ok_count: int
    error_count: int
    total_wire_bytes: int
    written_backfill_rows: int
    item_count: int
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


def run_capture(
    lake: LakeStore,
    *,
    auto: bool = False,
    job: str | None = None,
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
    """Run Bronze market stream capture in `--auto` cadence mode or for one explicit `--job`."""
    if lake.read_only:
        raise PermissionError(f"{lake.root_dir} is a read-only snapshot store")
    if auto and job is not None:
        raise ValueError("specify either auto=True or job=..., not both")
    if not auto and job is None:
        raise ValueError("specify either auto=True or job=...")
    if job is not None and job not in CAPTURE_JOB_NAMES:
        raise ValueError(f"unsupported capture job {job!r}; expected one of {CAPTURE_JOB_NAMES}")

    effective_utc_clock = (lambda: ensure_utc(now_utc)) if now_utc is not None else utc_clock
    started_at_utc = ensure_utc(effective_utc_clock())
    run_id = f"cap_{started_at_utc:%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:8]}"

    streams_catalog = load_streams_catalog(streams_catalog_path)
    watchlist = load_watchlist_catalog(watchlist_path)
    plugin_map = DEFAULT_SOURCE_PLUGINS if plugins is None else plugins
    target_sources = _resolve_target_sources(streams_catalog, sources, plugin_map)

    spool = StreamSpool(lake)
    transport = HttpTransport(
        streams_catalog,
        state_store=spool,
        open_url=open_url,
        clock=clock,
        utc_clock=effective_utc_clock,
        sleep_fn=sleep_fn,
    )

    try:
        cadence_eval = evaluate_due_jobs(
            lake,
            spool,
            streams_catalog.defaults.cadence,
            now_utc=started_at_utc,
            sources=target_sources,
        )

        def _capture_one(source_name: str) -> SourceCaptureOutcome:
            source_cfg = streams_catalog.get_source(source_name)
            due_jobs = cadence_eval.due_jobs_by_source.get(source_name, ()) if auto else (str(job),)

            if not source_cfg.enabled:
                return SourceCaptureOutcome(
                    source_name=source_name,
                    capture_status="disabled",
                    job_names=due_jobs,
                    completeness_status="complete",
                    request_count=0,
                    ok_count=0,
                    not_modified_count=0,
                    error_count=0,
                    total_wire_bytes=0,
                    item_count=0,
                    drift_count=0,
                    detail="source_disabled_in_catalog",
                )

            if auto and not due_jobs:
                return SourceCaptureOutcome(
                    source_name=source_name,
                    capture_status="not_due",
                    job_names=(),
                    completeness_status="complete",
                    request_count=0,
                    ok_count=0,
                    not_modified_count=0,
                    error_count=0,
                    total_wire_bytes=0,
                    item_count=0,
                    drift_count=0,
                    detail="no_jobs_due",
                )

            try:
                with lake.acquire_lock(source_name):
                    current_utc = ensure_utc(effective_utc_clock())
                    cooldown_until = spool.get_source_cooldown_until(source_name)
                    if cooldown_until is not None and current_utc < ensure_utc(cooldown_until):
                        return SourceCaptureOutcome(
                            source_name=source_name,
                            capture_status="cooldown",
                            job_names=due_jobs,
                            completeness_status="partial",
                            request_count=0,
                            ok_count=0,
                            not_modified_count=0,
                            error_count=0,
                            total_wire_bytes=0,
                            item_count=0,
                            drift_count=0,
                            detail="source_in_403_cooldown",
                            cooldown_until_utc=ensure_utc(cooldown_until),
                        )

                    plugin = get_source_plugin(source_name, plugin_map)
                    context = StreamRunContext(
                        lake=lake,
                        streams_catalog=streams_catalog,
                        watchlist=watchlist,
                        spool=spool,
                        transport=transport,
                        utc_clock=effective_utc_clock,
                        cycle_id=f"{run_id}_{source_name}",
                    )
                    try:
                        source_result = plugin.run_jobs(context, due_jobs)
                    except TransportError as error:
                        return SourceCaptureOutcome(
                            source_name=source_name,
                            capture_status="cooldown" if is_cooldown_error(error.error_kind) else "error",
                            job_names=due_jobs,
                            completeness_status="partial",
                            request_count=1,
                            ok_count=0,
                            not_modified_count=0,
                            error_count=1,
                            total_wire_bytes=0,
                            item_count=0,
                            drift_count=0,
                            detail=str(error),
                            cooldown_until_utc=error.cooldown_until_utc,
                        )
                    except (OSError, ValueError, RuntimeError, sqlite3.Error, json.JSONDecodeError) as error:
                        return SourceCaptureOutcome(
                            source_name=source_name,
                            capture_status="error",
                            job_names=due_jobs,
                            completeness_status="partial",
                            request_count=0,
                            ok_count=0,
                            not_modified_count=0,
                            error_count=1,
                            total_wire_bytes=0,
                            item_count=0,
                            drift_count=0,
                            detail=str(error),
                        )

                    return SourceCaptureOutcome(
                        source_name=source_name,
                        capture_status=source_result.cycle_status,
                        job_names=source_result.job_names,
                        completeness_status=source_result.completeness_status,
                        request_count=source_result.request_count,
                        ok_count=source_result.ok_count,
                        not_modified_count=source_result.not_modified_count,
                        error_count=source_result.error_count,
                        total_wire_bytes=source_result.total_wire_bytes,
                        item_count=source_result.item_count,
                        drift_count=source_result.drift_count,
                        detail=source_result.detail,
                        cooldown_until_utc=source_result.cooldown_until_utc,
                    )
            except LakeLocked as lock_error:
                return SourceCaptureOutcome(
                    source_name=source_name,
                    capture_status="locked",
                    job_names=due_jobs,
                    completeness_status="partial",
                    request_count=0,
                    ok_count=0,
                    not_modified_count=0,
                    error_count=0,
                    total_wire_bytes=0,
                    item_count=0,
                    drift_count=0,
                    detail=str(lock_error),
                )

        use_parallel = transport.uses_live_pool if parallel is None else parallel
        if use_parallel and len(target_sources) > 1:
            with ThreadPoolExecutor(max_workers=len(target_sources)) as executor:
                outcomes = list(executor.map(_capture_one, target_sources))
        else:
            outcomes = [_capture_one(source_name) for source_name in target_sources]
    finally:
        transport.close()

    finished_at_utc = ensure_utc(effective_utc_clock())
    return CaptureRunSummary(
        run_id=run_id,
        capture_mode="auto" if auto else "job",
        started_at_utc=started_at_utc,
        finished_at_utc=finished_at_utc,
        nearest_kickoff_utc=cadence_eval.nearest_kickoff_utc,
        kickoff_source=cadence_eval.kickoff_source,
        snapshot_interval_seconds=cadence_eval.snapshot_interval_seconds,
        outcomes=tuple(outcomes),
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
    if lake.read_only:
        raise PermissionError(f"{lake.root_dir} is a read-only snapshot store")

    effective_utc_clock = (lambda: ensure_utc(now_utc)) if now_utc is not None else utc_clock
    started_at_utc = ensure_utc(effective_utc_clock())
    run_id = f"bf_{started_at_utc:%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:8]}"

    streams_catalog = load_streams_catalog(streams_catalog_path)
    watchlist = load_watchlist_catalog(watchlist_path)
    plugin_map = DEFAULT_SOURCE_PLUGINS if plugins is None else plugins
    target_sources = _resolve_target_sources(streams_catalog, sources, plugin_map)

    spool = StreamSpool(lake)
    transport = HttpTransport(
        streams_catalog,
        state_store=spool,
        open_url=open_url,
        clock=clock,
        utc_clock=effective_utc_clock,
        sleep_fn=sleep_fn,
    )

    try:

        def _backfill_one(source_name: str) -> SourceBackfillOutcome:
            source_cfg = streams_catalog.get_source(source_name)
            if not source_cfg.enabled:
                return SourceBackfillOutcome(
                    source_name=source_name,
                    backfill_status="disabled",
                    completeness_status="complete",
                    request_count=0,
                    ok_count=0,
                    error_count=0,
                    total_wire_bytes=0,
                    written_backfill_rows=0,
                    item_count=0,
                    detail="source_disabled_in_catalog",
                )

            try:
                with lake.acquire_lock(source_name):
                    current_utc = ensure_utc(effective_utc_clock())
                    cooldown_until = spool.get_source_cooldown_until(source_name)
                    if cooldown_until is not None and current_utc < ensure_utc(cooldown_until):
                        return SourceBackfillOutcome(
                            source_name=source_name,
                            backfill_status="cooldown",
                            completeness_status="partial",
                            request_count=0,
                            ok_count=0,
                            error_count=0,
                            total_wire_bytes=0,
                            written_backfill_rows=0,
                            item_count=0,
                            detail="source_in_403_cooldown",
                            cooldown_until_utc=ensure_utc(cooldown_until),
                        )

                    plugin = get_source_plugin(source_name, plugin_map)
                    context = StreamRunContext(
                        lake=lake,
                        streams_catalog=streams_catalog,
                        watchlist=watchlist,
                        spool=spool,
                        transport=transport,
                        utc_clock=effective_utc_clock,
                        cycle_id=f"{run_id}_{source_name}",
                    )
                    try:
                        bf_result = plugin.run_backfill(context)
                    except TransportError as error:
                        return SourceBackfillOutcome(
                            source_name=source_name,
                            backfill_status="cooldown" if is_cooldown_error(error.error_kind) else "error",
                            completeness_status="partial",
                            request_count=1,
                            ok_count=0,
                            error_count=1,
                            total_wire_bytes=0,
                            written_backfill_rows=0,
                            item_count=0,
                            detail=str(error),
                            cooldown_until_utc=error.cooldown_until_utc,
                        )
                    except (OSError, ValueError, RuntimeError, sqlite3.Error, json.JSONDecodeError) as error:
                        return SourceBackfillOutcome(
                            source_name=source_name,
                            backfill_status="error",
                            completeness_status="partial",
                            request_count=0,
                            ok_count=0,
                            error_count=1,
                            total_wire_bytes=0,
                            written_backfill_rows=0,
                            item_count=0,
                            detail=str(error),
                        )

                    return SourceBackfillOutcome(
                        source_name=source_name,
                        backfill_status=bf_result.cycle_status,
                        completeness_status=bf_result.completeness_status,
                        request_count=bf_result.request_count,
                        ok_count=bf_result.ok_count,
                        error_count=bf_result.error_count,
                        total_wire_bytes=bf_result.total_wire_bytes,
                        written_backfill_rows=bf_result.written_backfill_rows,
                        item_count=bf_result.item_count,
                        detail=bf_result.detail,
                        cooldown_until_utc=bf_result.cooldown_until_utc,
                    )
            except LakeLocked as lock_error:
                return SourceBackfillOutcome(
                    source_name=source_name,
                    backfill_status="locked",
                    completeness_status="partial",
                    request_count=0,
                    ok_count=0,
                    error_count=0,
                    total_wire_bytes=0,
                    written_backfill_rows=0,
                    item_count=0,
                    detail=str(lock_error),
                )

        use_parallel = transport.uses_live_pool if parallel is None else parallel
        if use_parallel and len(target_sources) > 1:
            with ThreadPoolExecutor(max_workers=len(target_sources)) as executor:
                outcomes = list(executor.map(_backfill_one, target_sources))
        else:
            outcomes = [_backfill_one(source_name) for source_name in target_sources]
    finally:
        transport.close()

    finished_at_utc = ensure_utc(effective_utc_clock())
    return BackfillRunSummary(
        run_id=run_id,
        started_at_utc=started_at_utc,
        finished_at_utc=finished_at_utc,
        outcomes=tuple(outcomes),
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
    spool = StreamSpool(lake)
    spool_summary = spool.get_status_summary()

    configured_sources = tuple(streams_catalog.sources)
    all_source_names = tuple(sorted(set(configured_sources) | set(spool_summary.sources)))
    cadence_eval = evaluate_due_jobs(
        lake,
        spool,
        streams_catalog.defaults.cadence,
        now_utc=checked_at_utc,
        sources=all_source_names,
    )

    sources_status: dict[str, MarketSourceStatus] = {}
    for source_name in all_source_names:
        src_cfg = streams_catalog.sources.get(source_name)
        src_spool = spool_summary.sources.get(source_name)
        latest_compacted_hour, compacted_obs_files = _scan_compacted_observations(lake, source_name)
        sources_status[source_name] = MarketSourceStatus(
            source_name=source_name,
            enabled=src_cfg.enabled if src_cfg is not None else False,
            latest_observation_utc=src_spool.latest_observation_utc if src_spool is not None else None,
            latest_compacted_hour=latest_compacted_hour,
            compacted_observation_files=compacted_obs_files,
            uncompacted_observations=src_spool.uncompacted_observations if src_spool is not None else 0,
            uncompacted_blobs=src_spool.uncompacted_blobs if src_spool is not None else 0,
            uncompacted_cycles=src_spool.uncompacted_cycles if src_spool is not None else 0,
            uncompacted_backfill=src_spool.uncompacted_backfill if src_spool is not None else 0,
            uncompacted_dlq=src_spool.uncompacted_dlq if src_spool is not None else 0,
            uncompacted_drift=src_spool.uncompacted_drift if src_spool is not None else 0,
            cooldown_until_utc=src_spool.cooldown_until_utc if src_spool is not None else None,
            open_circuit_breakers=src_spool.open_circuit_breakers if src_spool is not None else 0,
            due_jobs=cadence_eval.due_jobs_by_source.get(source_name, ()),
            backfill_due=is_backfill_due(
                spool,
                source_name,
                streams_catalog.defaults.cadence,
                now_utc=checked_at_utc,
            ),
            job_watermarks=src_spool.job_watermarks if src_spool is not None else {},
        )

    return MarketStreamsStatus(
        checked_at_utc=checked_at_utc,
        spool_exists=lake.markets_spool_db_path.is_file(),
        nearest_kickoff_utc=cadence_eval.nearest_kickoff_utc,
        kickoff_source=cadence_eval.kickoff_source,
        snapshot_interval_seconds=cadence_eval.snapshot_interval_seconds,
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


__all__ = [
    "DEFAULT_SOURCE_PLUGINS",
    "BackfillRunSummary",
    "CaptureRunSummary",
    "MarketSourceStatus",
    "MarketStreamsStatus",
    "SourceBackfillOutcome",
    "SourceCaptureOutcome",
    "get_market_streams_status",
    "get_source_plugin",
    "run_backfill",
    "run_capture",
    "run_compact",
]
