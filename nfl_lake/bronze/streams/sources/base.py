"""Shared stream plugin protocol, context/result models, and endpoint capture pipeline."""

from __future__ import annotations

import json
import threading
import urllib.parse
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Any, Protocol

from nfl_lake.bronze.streams.cadence import CAPTURE_JOB_NAMES, VolatilityBurstTracker
from nfl_lake.bronze.streams.config import StreamsCatalog, WatchlistCatalog
from nfl_lake.bronze.streams.drift import (
    detect_schema_drift,
    extract_schema_signature,
    is_empty_payload,
    merge_schema_signatures,
    schema_fingerprint,
)
from nfl_lake.bronze.streams.spool import CompletenessStatus, DriftWriteRecord, EndpointStateRecord, StreamSpool
from nfl_lake.bronze.streams.transport import DlqWriteRecord, HttpTransport, TransportError, truncate_utf8_snippet
from nfl_lake.platform.clock import ensure_utc
from nfl_lake.platform.sql import resolve_max_threads
from nfl_lake.platform.store import LakeStore

_MAX_SCHEMA_ARRAY_ITEMS = 32
_MAX_BACKFILL_DETAIL_NOTES = 20


@dataclass(frozen=True, slots=True)
class CompletenessAssessment:
    """Completeness evaluation produced by a plugin after validating a parsed JSON payload."""

    completeness_status: CompletenessStatus
    item_count: int
    completeness_detail: str | None = None


@dataclass(frozen=True, slots=True)
class StreamRunContext:
    """Runtime dependencies passed to stream source plugins for one capture or backfill run."""

    lake: LakeStore
    streams_catalog: StreamsCatalog
    watchlist: WatchlistCatalog
    spool: StreamSpool
    transport: HttpTransport
    utc_clock: Callable[[], datetime]
    cycle_id: str
    target_tiers: frozenset[str] | None = None
    completeness_detail: str | None = None
    daemon_mode: bool = False
    volatility_tracker: VolatilityBurstTracker | None = None

    def now_utc(self) -> datetime:
        return ensure_utc(self.utc_clock())


def merge_completeness_detail(prefix: str | None, detail: str | None) -> str | None:
    """Combine a caller-supplied context completeness detail (e.g. CLV anchor) with an endpoint detail."""
    if not prefix:
        return detail
    if not detail or detail == prefix:
        return prefix
    if prefix in detail:
        return detail
    return f"{prefix};{detail}"


def record_volatility_observations(
    context: StreamRunContext,
    source_name: str,
    observations: Sequence[tuple[str, float | None, float | None]],
) -> bool:
    """Feed extracted `(market_key, line_value, implied_probability)` points into `context.volatility_tracker`."""
    tracker = context.volatility_tracker
    if tracker is None or not observations:
        return False
    triggered = False
    for market_key, line_value, implied_probability in observations:
        if tracker.observe(
            source_name,
            market_key,
            line_value=line_value,
            implied_probability=implied_probability,
        ):
            triggered = True
    return triggered


@dataclass(frozen=True, slots=True)
class CapturedEndpointResult:
    """Outcome of capturing one HTTP endpoint request through the shared spool and drift pipeline."""

    source_name: str
    endpoint_name: str
    job_name: str
    request_url: str
    request_key: str
    http_status: int | None = None
    not_modified: bool = False
    payload_sha256: str | None = None
    wire_bytes: int = 0
    raw_byte_length: int = 0
    completeness_status: CompletenessStatus = "partial"
    completeness_detail: str | None = None
    item_count: int = 0
    has_drift: bool = False
    payload: Any = None
    error_kind: str | None = None
    error_message: str | None = None
    cooldown_until_utc: datetime | None = None
    observation_id: str | None = None

    @property
    def succeeded(self) -> bool:
        return self.error_kind is None


@dataclass(frozen=True, slots=True)
class BackfillEndpointResult:
    """Outcome of capturing one historical backfill window or entity."""

    source_name: str
    endpoint_name: str
    entity_key: str
    window_start_utc: datetime
    window_end_utc: datetime
    payload_sha256: str | None
    wire_bytes: int
    completeness_status: CompletenessStatus
    item_count: int
    cursor_value: str | None
    backfill_id: str | None = None
    error_kind: str | None = None
    error_message: str | None = None
    cooldown_until_utc: datetime | None = None

    @property
    def succeeded(self) -> bool:
        return self.error_kind is None


@dataclass(frozen=True, slots=True)
class SourceJobResult:
    """Aggregated outcome for one source across its executed capture jobs."""

    source_name: str
    job_names: tuple[str, ...]
    cycle_status: str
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
    endpoint_results: tuple[CapturedEndpointResult, ...] = ()


@dataclass(frozen=True, slots=True)
class SourceBackfillResult:
    """Aggregated outcome for one source across its incremental backfill run."""

    source_name: str
    cycle_status: str
    completeness_status: CompletenessStatus
    request_count: int
    ok_count: int
    error_count: int
    total_wire_bytes: int
    written_backfill_rows: int
    item_count: int
    detail: str | None = None
    cooldown_until_utc: datetime | None = None
    endpoint_results: tuple[BackfillEndpointResult, ...] = ()


class StreamSource(Protocol):
    """Plugin interface implemented by each Bronze market stream source."""

    source_name: str

    def run_jobs(self, context: StreamRunContext, job_names: Sequence[str]) -> SourceJobResult: ...

    def run_backfill(self, context: StreamRunContext) -> SourceBackfillResult: ...


def build_custom_url(
    base_url: str,
    path: str,
    query_params: Mapping[str, str | int | bool | None] | None = None,
) -> str:
    """Join `base_url` and `path` with optional encoded query parameters."""
    root = base_url.rstrip("/")
    full_url = f"{root}/{path.lstrip('/')}" if path != "/" else f"{root}/"
    if not query_params:
        return full_url
    encoded = {
        key: ("true" if value else "false") if isinstance(value, bool) else str(value)
        for key, value in query_params.items()
        if value is not None
    }
    return f"{full_url}?{urllib.parse.urlencode(encoded)}" if encoded else full_url


def capture_endpoint_json(
    context: StreamRunContext,
    *,
    source_name: str,
    endpoint_name: str,
    job_name: str,
    assess_payload: Callable[[Any], CompletenessAssessment],
    path_params: Mapping[str, str] | None = None,
    query_params: Mapping[str, str | int | bool | None] | None = None,
    json_body: object | None = None,
    request_key: str | None = None,
    url_override: str | None = None,
    extra_headers: Mapping[str, str] | None = None,
    is_empty_valid: bool = False,
    next_cursor: str | None = None,
    preserve_cursor: bool = True,
    compute_cursor: Callable[[Any, EndpointStateRecord | None], str | None] | None = None,
    schema_scope_key: str | None = None,
    persist_endpoint_state: bool = True,
) -> CapturedEndpointResult:
    """Execute the shared HTTP capture, Zstd blob store, JSON drift check, observation, and state update."""
    source = context.streams_catalog.get_source(source_name)
    request_url = (
        url_override
        if url_override is not None
        else source.resolve_endpoint_url(endpoint_name, path_params=path_params, query_params=query_params)
    )
    effective_key = request_url if request_key is None else request_key

    def _result(url: str, key: str, **kwargs: Any) -> CapturedEndpointResult:
        return CapturedEndpointResult(source_name, endpoint_name, job_name, url, key, **kwargs)

    try:
        response = context.transport.request(
            source_name,
            endpoint_name,
            path_params=path_params,
            query_params=query_params,
            json_body=json_body,
            request_key=effective_key,
            url_override=url_override,
            cycle_id=context.cycle_id,
            extra_headers=extra_headers,
            expect_json=True,
        )
    except TransportError as error:
        return _result(
            request_url,
            effective_key,
            http_status=error.http_status,
            completeness_detail=str(error),
            error_kind=error.error_kind,
            error_message=str(error),
            cooldown_until_utc=error.cooldown_until_utc,
        )

    effective_schema_key = response.request_key if schema_scope_key is None else schema_scope_key
    separate_schema_scope = effective_schema_key != response.request_key
    need_existing_state = (
        response.not_modified
        or compute_cursor is not None
        or (persist_endpoint_state and preserve_cursor and next_cursor is None)
    )
    existing_state = (
        context.spool.get_endpoint_state(source_name, endpoint_name, response.request_key)
        if need_existing_state
        else None
    )
    baseline_fp, baseline_schema_json, baseline_parsed = context.spool.get_schema_baseline(
        source_name, endpoint_name, effective_schema_key
    )

    drift_record: DriftWriteRecord | None = None
    stored_fingerprint, stored_schema_json, stored_parsed = baseline_fp, baseline_schema_json, baseline_parsed
    schema_baseline_changed = False
    payload: Any = None

    if response.not_modified:
        http_status, wire_bytes, raw_byte_length = 304, 0, 0
        payload_bytes: bytes | None = None
        payload_sha = response.payload_sha256 or (
            existing_state.last_payload_sha256 if existing_state is not None else None
        )
        completeness_status: CompletenessStatus = "complete"
        completeness_detail: str | None = "not_modified_304"
        item_count = 0
        current_fingerprint = baseline_fp
        cursor_to_store = existing_state.last_cursor if existing_state is not None else None
    else:
        try:
            payload = response.parse_json()
        except (UnicodeDecodeError, json.JSONDecodeError) as json_error:
            message = f"invalid JSON payload from {source_name}.{endpoint_name}: {json_error}"
            context.spool.record_dlq(
                DlqWriteRecord(
                    context.cycle_id,
                    source_name,
                    endpoint_name,
                    response.request_url,
                    response.captured_at_utc,
                    "invalid_json",
                    response.http_status,
                    message,
                    truncate_utf8_snippet(response.payload_bytes, context.streams_catalog.defaults.dlq_snippet_bytes),
                )
            )
            return _result(
                response.request_url,
                response.request_key,
                http_status=response.http_status,
                payload_sha256=response.payload_sha256,
                wire_bytes=response.wire_bytes,
                raw_byte_length=response.raw_byte_length,
                completeness_detail=message,
                error_kind="invalid_json",
                error_message=message,
            )

        if (
            response.payload_sha256 is not None
            and response.payload_sha256 == response.previous_sha256
            and baseline_fp is not None
        ):
            current_fingerprint = baseline_fp
        else:
            current_signature = extract_schema_signature(payload, max_array_items=_MAX_SCHEMA_ARRAY_ITEMS)
            current_fingerprint = schema_fingerprint(current_signature)
            if baseline_fp is None or current_fingerprint != baseline_fp:
                if baseline_parsed is not None:
                    schema_drift = detect_schema_drift(
                        baseline_parsed,
                        current_signature,
                        is_empty_valid=is_empty_valid,
                        allow_partial_subset=separate_schema_scope,
                    )
                    if schema_drift.has_drift:
                        type_changes = {
                            path: [list(before), list(after)]
                            for path, (before, after) in schema_drift.type_changes.items()
                        }
                        drift_record = DriftWriteRecord(
                            previous_fingerprint=baseline_fp,
                            current_fingerprint=current_fingerprint,
                            added_paths_json=json.dumps(list(schema_drift.added_paths), separators=(",", ":")),
                            removed_paths_json=json.dumps(list(schema_drift.removed_paths), separators=(",", ":")),
                            type_changes_json=json.dumps(type_changes, sort_keys=True, separators=(",", ":")),
                        )
                if not (is_empty_valid and is_empty_payload(payload)):
                    next_signature = (
                        merge_schema_signatures(baseline_parsed, current_signature)
                        if separate_schema_scope and baseline_parsed is not None
                        else current_signature
                    )
                    if not separate_schema_scope or baseline_parsed is None or next_signature != baseline_parsed:
                        stored_fingerprint = (
                            current_fingerprint
                            if next_signature is current_signature
                            else schema_fingerprint(next_signature)
                        )
                        stored_schema_json = json.dumps(next_signature, sort_keys=True, separators=(",", ":"))
                        stored_parsed = next_signature
                        schema_baseline_changed = True

        assessment = assess_payload(payload)
        http_status, wire_bytes, raw_byte_length = response.http_status, response.wire_bytes, response.raw_byte_length
        payload_bytes, payload_sha = response.payload_bytes, response.payload_sha256
        completeness_status = assessment.completeness_status
        completeness_detail = assessment.completeness_detail
        item_count = assessment.item_count
        if compute_cursor is not None:
            cursor_to_store = compute_cursor(payload, existing_state)
        elif next_cursor is not None:
            cursor_to_store = next_cursor
        elif preserve_cursor and existing_state is not None:
            cursor_to_store = existing_state.last_cursor
        else:
            cursor_to_store = None

    if context.completeness_detail:
        completeness_detail = (
            context.completeness_detail
            if completeness_status == "complete" and not response.not_modified
            else merge_completeness_detail(context.completeness_detail, completeness_detail)
        )

    write_state_schema = (not separate_schema_scope and persist_endpoint_state) or schema_baseline_changed
    batch = context.spool.record_capture_batch(
        cycle_id=context.cycle_id,
        source_name=source_name,
        endpoint_name=endpoint_name,
        job_name=job_name,
        request_url=response.request_url,
        request_key=response.request_key,
        captured_at_utc=response.captured_at_utc,
        http_status=http_status,
        not_modified=response.not_modified,
        payload_bytes=payload_bytes,
        payload_sha256=payload_sha,
        previous_sha256=response.previous_sha256,
        wire_bytes=wire_bytes,
        raw_byte_length=raw_byte_length,
        elapsed_ms=float(response.elapsed_ms),
        completeness_status=completeness_status,
        completeness_detail=completeness_detail,
        item_count=item_count,
        schema_fingerprint=current_fingerprint,
        etag=response.etag,
        last_modified=response.last_modified,
        drift=drift_record,
        persist_endpoint_state=persist_endpoint_state,
        state_schema_fingerprint=stored_fingerprint if write_state_schema else None,
        state_schema_json=stored_schema_json if write_state_schema else None,
        state_schema_parsed=stored_parsed if write_state_schema else None,
        last_cursor=cursor_to_store,
        schema_scope_key=schema_scope_key,
        merge_schema_baseline=separate_schema_scope,
    )
    final_sha = batch.blob_result.payload_sha256 if batch.blob_result is not None else payload_sha
    return _result(
        response.request_url,
        response.request_key,
        http_status=http_status,
        not_modified=response.not_modified,
        payload_sha256=final_sha,
        wire_bytes=wire_bytes,
        raw_byte_length=raw_byte_length,
        completeness_status=completeness_status,
        completeness_detail=completeness_detail,
        item_count=item_count,
        has_drift=drift_record is not None,
        payload=payload,
        observation_id=batch.observation_id,
    )


def record_cycle_and_watermark(
    context: StreamRunContext,
    *,
    source_name: str,
    job_name: str,
    cycle_id: str,
    started_at_utc: datetime,
    finished_at_utc: datetime,
    cycle_status: str,
    request_count: int,
    ok_count: int,
    not_modified_count: int,
    error_count: int,
    total_wire_bytes: int,
    completeness_status: CompletenessStatus,
    detail: str | None = None,
    update_watermark: bool = True,
) -> None:
    """Persist a cycle summary row and optionally update `job_watermarks`."""
    effective_detail = merge_completeness_detail(context.completeness_detail, detail)
    context.spool.record_cycle(
        cycle_id=cycle_id,
        source_name=source_name,
        job_name=job_name,
        started_at_utc=started_at_utc,
        finished_at_utc=finished_at_utc,
        cycle_status=cycle_status,
        request_count=request_count,
        ok_count=ok_count,
        not_modified_count=not_modified_count,
        error_count=error_count,
        total_wire_bytes=total_wire_bytes,
        completeness_status=completeness_status,
        detail=effective_detail,
    )
    if update_watermark:
        context.spool.upsert_job_watermark(
            source_name=source_name,
            job_name=job_name,
            last_run_at_utc=started_at_utc,
            last_success_at_utc=finished_at_utc if error_count == 0 and completeness_status == "complete" else None,
            last_completeness_status=completeness_status,
        )


def load_cached_json_cursor(
    spool: StreamSpool, source_name: str, endpoint_name: str, request_key: str
) -> dict[str, Any] | None:
    """Load and parse a JSON object cached in `endpoint_state.last_cursor`, returning None if absent or invalid."""
    state = spool.get_endpoint_state(source_name, endpoint_name, request_key)
    if state is None or state.last_cursor is None:
        return None
    try:
        parsed = json.loads(state.last_cursor)
    except json.JSONDecodeError:
        return None
    return parsed if isinstance(parsed, dict) else None


def update_endpoint_cursor(
    spool: StreamSpool,
    source_name: str,
    endpoint_name: str,
    request_key: str,
    last_cursor: str,
    *,
    captured_at_utc: datetime | None = None,
) -> None:
    """Update `endpoint_state.last_cursor` while preserving existing validators and schema baseline."""
    existing = spool.get_endpoint_state(source_name, endpoint_name, request_key)
    if existing is None and captured_at_utc is None:
        return
    spool.upsert_endpoint_state(
        source_name=source_name,
        endpoint_name=endpoint_name,
        request_key=request_key,
        last_payload_sha256=existing.last_payload_sha256 if existing is not None else None,
        etag=existing.etag if existing is not None else None,
        last_modified=existing.last_modified if existing is not None else None,
        last_schema_fingerprint=existing.last_schema_fingerprint if existing is not None else None,
        last_schema_json=existing.last_schema_json if existing is not None else None,
        last_captured_at_utc=(
            existing.last_captured_at_utc
            if existing is not None and existing.last_captured_at_utc is not None
            else captured_at_utc
        ),
        last_cursor=last_cursor,
    )


def save_cached_json_cursor(
    spool: StreamSpool,
    source_name: str,
    endpoint_name: str,
    request_key: str,
    payload: Mapping[str, Any],
    *,
    captured_at_utc: datetime,
) -> None:
    """Persist a JSON object into `endpoint_state.last_cursor` without losing existing validators or baseline."""
    update_endpoint_cursor(
        spool,
        source_name,
        endpoint_name,
        request_key,
        json.dumps(dict(payload), sort_keys=True, separators=(",", ":")),
        captured_at_utc=captured_at_utc,
    )


def source_max_workers(context: StreamRunContext, source_name: str) -> int:
    """Return configured worker count when live pooling is active, else 1."""
    return context.streams_catalog.get_source(source_name).max_workers if context.transport.uses_live_pool else 1


def paginate_endpoint(
    context: StreamRunContext,
    *,
    source_name: str,
    endpoint_name: str,
    job_name: str,
    base_query: Mapping[str, str | int | bool | None],
    base_request_key: str,
    assess_payload: Callable[[Any], CompletenessAssessment],
    max_pages: int,
    truncated_note: str | None = None,
    page_limit: int | None = None,
    extract_items: Callable[[Any], Sequence[Any]] | None = None,
    repeat_note: str | None = None,
    is_empty_valid: bool = False,
    first_page_cursor: str | None = None,
    next_cursor: str | None = None,
    schema_scope_key: str | None = None,
    offset_in_first_key: bool = False,
    stop_event: threading.Event | None = None,
) -> tuple[list[CapturedEndpointResult], list[str], bool]:
    """Paginate an endpoint via cursor or offset, preserving first-page state and stopping on cooldown."""
    results: list[CapturedEndpointResult] = []
    notes: list[str] = []
    seen_cursors: set[str] = set()
    cursor: str | None = None
    if stop_event is not None and stop_event.is_set():
        return results, notes, True

    def _page0_cursor(payload: object, existing: EndpointStateRecord | None) -> str | None:
        raw_next = payload.get("cursor") if isinstance(payload, Mapping) else None
        if isinstance(raw_next, str) and raw_next.strip():
            return existing.last_cursor if existing is not None else None
        return first_page_cursor

    for page_index in range(max_pages):
        if stop_event is not None and stop_event.is_set():
            return results, notes, True
        query_params = dict(base_query)
        if page_limit is not None:
            offset = page_index * page_limit
            query_params["limit"] = page_limit
            query_params["offset"] = offset
            request_key = (
                f"{base_request_key}:offset:{offset}" if (page_index > 0 or offset_in_first_key) else base_request_key
            )
        else:
            request_key = base_request_key if page_index == 0 else f"{base_request_key}:cursor:{cursor}"
            if cursor:
                query_params["cursor"] = cursor

        result = capture_endpoint_json(
            context,
            source_name=source_name,
            endpoint_name=endpoint_name,
            job_name=job_name,
            query_params=query_params,
            request_key=request_key,
            assess_payload=assess_payload,
            is_empty_valid=is_empty_valid,
            next_cursor=next_cursor,
            compute_cursor=_page0_cursor if first_page_cursor is not None and page_index == 0 else None,
            schema_scope_key=schema_scope_key,
            persist_endpoint_state=page_index == 0,
        )
        results.append(result)

        if not result.succeeded:
            if stop_event is not None and is_cooldown_error(result.error_kind):
                stop_event.set()
            return results, notes, False
        if result.not_modified:
            return results, notes, False

        if page_limit is not None:
            items = extract_items(result.payload) if extract_items is not None else ()
            if len(items) < page_limit:
                return results, notes, False
            continue

        raw_next = result.payload.get("cursor") if isinstance(result.payload, Mapping) else None
        if not isinstance(raw_next, str) or not raw_next.strip():
            if first_page_cursor is not None and page_index > 0:
                update_endpoint_cursor(context.spool, source_name, endpoint_name, base_request_key, first_page_cursor)
            return results, notes, False
        if raw_next in seen_cursors:
            if repeat_note:
                notes.append(repeat_note)
            return results, notes, True
        seen_cursors.add(raw_next)
        cursor = raw_next

    if truncated_note:
        notes.append(truncated_note)
        return results, notes, True
    return results, notes, False


def resolve_entity_backfill_window(
    spool: StreamSpool,
    source_name: str,
    endpoint_name: str,
    request_key: str,
    *,
    default_start_utc: datetime,
    end_ts: int,
    closed_ts: int | None = None,
    is_pinned: bool = False,
) -> tuple[int, datetime] | None:
    """Compute the next incremental `(start_ts, start_utc)` backfill window from cached cursor state."""
    state = spool.get_endpoint_state(source_name, endpoint_name, request_key)
    prev_end_ts = parse_int_cursor(state.last_cursor if state is not None else None)
    if not is_pinned and prev_end_ts is not None and closed_ts is not None and closed_ts <= prev_end_ts:
        return None
    default_start_ts = int(default_start_utc.timestamp())
    if prev_end_ts is None:
        start_ts, start_utc = default_start_ts, default_start_utc
    else:
        start_ts = max(default_start_ts, prev_end_ts)
        start_utc = datetime.fromtimestamp(start_ts, tz=UTC)
    return None if start_ts >= end_ts else (start_ts, start_utc)


def capture_batch_items[T](
    context: StreamRunContext,
    items: Sequence[T],
    build_kwargs: Callable[[T], Mapping[str, Any]],
    *,
    max_workers: int,
    stop_event: threading.Event | None = None,
) -> list[tuple[T, CapturedEndpointResult]]:
    """Capture endpoint JSON across `items` with shared cooldown short-circuiting."""
    effective_stop = stop_event or threading.Event()

    def _run_one(item: T) -> tuple[T, CapturedEndpointResult] | None:
        if effective_stop.is_set():
            return None
        result = capture_endpoint_json(context, **build_kwargs(item))
        if not result.succeeded and is_cooldown_error(result.error_kind):
            effective_stop.set()
        return item, result

    return [pair for pair in run_workers(items, _run_one, max_workers, effective_stop) if pair is not None]


def load_or_run_discovery[T](
    context: StreamRunContext,
    *,
    source_name: str,
    endpoint_name: str,
    cache_keys: Sequence[str],
    extract: Callable[[Mapping[str, Any]], T],
    run_discovery: Callable[[StreamRunContext], SourceJobResult],
    discovery_job_name: str,
    fallback: T,
) -> tuple[T, list[CapturedEndpointResult], datetime | None]:
    """Return cached discovery items or run `run_discovery` to populate the cache."""
    for cache_key in cache_keys:
        cached = load_cached_json_cursor(context.spool, source_name, endpoint_name, cache_key)
        if cached is not None:
            return extract(cached), [], None
    result = run_discovery(replace(context, cycle_id=f"{context.cycle_id}_{discovery_job_name}"))
    if result.cycle_status == "cooldown":
        return fallback, list(result.endpoint_results), result.cooldown_until_utc
    refreshed = load_cached_json_cursor(context.spool, source_name, endpoint_name, cache_keys[0])
    return (extract(refreshed) if refreshed is not None else fallback), list(result.endpoint_results), None


def is_cooldown_error(error_kind: str | None) -> bool:
    """Return True when `error_kind` represents a source-wide 403 cooldown."""
    return error_kind in {"cloudflare_403", "source_cooldown"}


def parse_optional_float(value: object) -> float | None:
    """Parse an optional numeric value into float, returning None if blank or invalid."""
    if value is None or isinstance(value, bool):
        return None
    try:
        return float(str(value).strip())
    except ValueError:
        return None


def parse_utc_iso(value: object) -> datetime | None:
    """Parse an ISO-8601 timestamp string into a UTC datetime, returning None if invalid."""
    if not isinstance(value, str) or not (stripped := value.strip()):
        return None
    try:
        return ensure_utc(datetime.fromisoformat(stripped))
    except ValueError:
        return None


def parse_int_cursor(raw_cursor: str | None) -> int | None:
    """Parse an integer cursor string, returning None if absent or non-numeric."""
    if not raw_cursor:
        return None
    try:
        return int(raw_cursor)
    except ValueError:
        return None


def run_workers[T, R](
    items: Sequence[T],
    worker: Callable[[T], R],
    max_workers: int,
    stop_event: threading.Event,
) -> list[R]:
    """Execute `worker` across `items` concurrently when live pooling is enabled, else sequentially."""
    if max_workers > 1 and len(items) > 1:
        with ThreadPoolExecutor(max_workers=resolve_max_threads(min(max_workers, len(items)))) as executor:
            return list(executor.map(worker, items))
    outputs: list[R] = []
    for item in items:
        outputs.append(worker(item))
        if stop_event.is_set():
            break
    return outputs


def summarize_endpoint_results(results: Sequence[CapturedEndpointResult]) -> tuple[int, int, int, int, int]:
    """Return `(ok_count, not_modified_count, error_count, total_wire_bytes, drift_count)`."""
    ok_count = not_modified_count = error_count = total_wire_bytes = drift_count = 0
    for r in results:
        if r.not_modified:
            not_modified_count += 1
        elif r.succeeded:
            ok_count += 1
        else:
            error_count += 1
        total_wire_bytes += r.wire_bytes
        if r.has_drift:
            drift_count += 1
    return ok_count, not_modified_count, error_count, total_wire_bytes, drift_count


def collect_worker_results(
    endpoint_results: Sequence[CapturedEndpointResult],
) -> tuple[str, bool, datetime | None, list[str]]:
    """Aggregate completeness, cooldown status, and error notes across captured worker results."""
    cooldown_until_utc: datetime | None = None
    blocked = False
    completeness = "complete"
    detail_notes: list[str] = []
    for result in endpoint_results:
        if not result.succeeded:
            completeness = "partial"
            if result.error_message:
                detail_notes.append(result.error_message)
            if is_cooldown_error(result.error_kind):
                blocked = True
                if result.cooldown_until_utc is not None and (
                    cooldown_until_utc is None or result.cooldown_until_utc > cooldown_until_utc
                ):
                    cooldown_until_utc = result.cooldown_until_utc
        elif result.completeness_status == "partial":
            completeness = "partial"
            if result.completeness_detail:
                detail_notes.append(result.completeness_detail)
    return completeness, blocked, cooldown_until_utc, detail_notes


def cooldown_job_result(
    source_name: str,
    job_name: str,
    discovery_results: Sequence[CapturedEndpointResult],
    cooldown_until_utc: datetime | None,
    detail: str,
) -> SourceJobResult:
    """Build a cooldown `SourceJobResult` after an auto-discovery step hit a cooldown."""
    ok_count, not_modified_count, error_count, total_wire_bytes, drift_count = summarize_endpoint_results(
        discovery_results
    )
    return SourceJobResult(
        source_name,
        (job_name,),
        "cooldown",
        "partial",
        len(discovery_results),
        ok_count,
        not_modified_count,
        error_count,
        total_wire_bytes,
        0,
        drift_count,
        detail,
        cooldown_until_utc,
        tuple(discovery_results),
    )


def cooldown_backfill_result(
    source_name: str,
    discovery_results: Sequence[CapturedEndpointResult],
    cooldown_until_utc: datetime | None,
    detail: str,
) -> SourceBackfillResult:
    """Build a cooldown `SourceBackfillResult` after an auto-discovery step hit a cooldown."""
    ok_count, _, error_count, total_wire_bytes, _ = summarize_endpoint_results(discovery_results)
    return SourceBackfillResult(
        source_name,
        "cooldown",
        "partial",
        len(discovery_results),
        ok_count,
        error_count,
        total_wire_bytes,
        0,
        0,
        detail,
        cooldown_until_utc,
    )


def _resolve_cycle_status(*, blocked: bool, all_errors: bool, is_partial: bool) -> str:
    if blocked:
        return "cooldown"
    if all_errors:
        return "error"
    return "partial" if is_partial else "ok"


def finalize_job_result(
    context: StreamRunContext,
    *,
    source_name: str,
    job_name: str,
    started_at_utc: datetime,
    finished_at_utc: datetime,
    endpoint_results: Sequence[CapturedEndpointResult],
    discovery_results: Sequence[CapturedEndpointResult],
    discovery_label: str,
    completeness: str,
    blocked: bool,
    cooldown_until_utc: datetime | None,
    detail_notes: list[str],
    default_detail: str,
    item_count: int,
) -> SourceJobResult:
    """Persist cycle/watermark records and assemble a `SourceJobResult`."""
    ok_count, not_modified_count, error_count, total_wire_bytes, _ = summarize_endpoint_results(endpoint_results)
    disc_ok, disc_nm, disc_errors, _, _ = summarize_endpoint_results(discovery_results)
    disc_partial = any(r.completeness_status == "partial" for r in discovery_results)
    for disc_result in discovery_results:
        if not disc_result.succeeded and disc_result.error_message:
            detail_notes.append(f"{discovery_label}:{disc_result.error_message}")

    is_partial = completeness == "partial" or error_count > 0 or disc_errors > 0 or disc_partial
    all_errors = bool(
        (endpoint_results and error_count == len(endpoint_results))
        or (not endpoint_results and disc_errors > 0 and disc_ok == 0 and disc_nm == 0)
    )
    status_label = _resolve_cycle_status(blocked=blocked, all_errors=all_errors, is_partial=is_partial)

    final_completeness: CompletenessStatus = "partial" if is_partial else "complete"
    detail_text = "; ".join(detail_notes) if detail_notes else default_detail
    record_cycle_and_watermark(
        context,
        source_name=source_name,
        job_name=job_name,
        cycle_id=context.cycle_id,
        started_at_utc=started_at_utc,
        finished_at_utc=finished_at_utc,
        cycle_status=status_label,
        request_count=len(endpoint_results),
        ok_count=ok_count,
        not_modified_count=not_modified_count,
        error_count=error_count,
        total_wire_bytes=total_wire_bytes,
        completeness_status=final_completeness,
        detail=detail_text,
        update_watermark=not blocked,
    )
    combined = (*discovery_results, *endpoint_results)
    c_ok, c_nm, c_err, c_bytes, c_drift = summarize_endpoint_results(combined)
    return SourceJobResult(
        source_name,
        (job_name,),
        status_label,
        final_completeness,
        len(combined),
        c_ok,
        c_nm,
        c_err,
        c_bytes,
        item_count,
        c_drift,
        detail_text,
        cooldown_until_utc,
        combined,
    )


def run_ordered_source_jobs(
    source_name: str,
    context: StreamRunContext,
    job_names: Sequence[str],
    handlers: Mapping[str, Callable[[StreamRunContext], SourceJobResult]],
) -> SourceJobResult:
    """Execute one or more capture jobs in canonical `catalog -> snapshot -> depth` dependency order."""
    ordered_jobs = tuple(job for job in CAPTURE_JOB_NAMES if job in job_names)
    if not ordered_jobs:
        raise ValueError(f"unsupported {source_name} capture job(s): {list(job_names)!r}")

    all_endpoint_results: list[CapturedEndpointResult] = []
    total_requests = total_ok = total_not_modified = total_errors = total_wire_bytes = total_items = total_drift = 0
    overall_completeness: CompletenessStatus = "complete"
    overall_status = "ok"
    cooldown_until_utc: datetime | None = None
    details: list[str] = []

    for index, job_name in enumerate(ordered_jobs):
        job_cycle_id = context.cycle_id if len(ordered_jobs) == 1 and index == 0 else f"{context.cycle_id}_{job_name}"
        job_result = handlers[job_name](replace(context, cycle_id=job_cycle_id))
        all_endpoint_results.extend(job_result.endpoint_results)
        total_requests += job_result.request_count
        total_ok += job_result.ok_count
        total_not_modified += job_result.not_modified_count
        total_errors += job_result.error_count
        total_wire_bytes += job_result.total_wire_bytes
        total_items += job_result.item_count
        total_drift += job_result.drift_count
        if job_result.completeness_status == "partial":
            overall_completeness = "partial"
        if job_result.detail:
            details.append(f"{job_name}:{job_result.detail}")
        if job_result.cycle_status == "cooldown":
            overall_status, cooldown_until_utc = "cooldown", job_result.cooldown_until_utc
            break
        if job_result.cycle_status in {"error", "partial"} and overall_status == "ok":
            overall_status = job_result.cycle_status

    if overall_status == "ok" and overall_completeness == "partial":
        overall_status = "partial"
    return SourceJobResult(
        source_name=source_name,
        job_names=ordered_jobs,
        cycle_status=overall_status,
        completeness_status=overall_completeness,
        request_count=total_requests,
        ok_count=total_ok,
        not_modified_count=total_not_modified,
        error_count=total_errors,
        total_wire_bytes=total_wire_bytes,
        item_count=total_items,
        drift_count=total_drift,
        detail="; ".join(details) if details else None,
        cooldown_until_utc=cooldown_until_utc,
        endpoint_results=tuple(all_endpoint_results),
    )


def _summarize_detail_notes(notes: Sequence[str], *, max_distinct: int = _MAX_BACKFILL_DETAIL_NOTES) -> str:
    counts = Counter(note for note in notes if note)
    if not counts:
        return ""
    items = list(counts.items())
    parts = [f"{note} (x{count})" if count > 1 else note for note, count in items[:max_distinct]]
    if (remaining := len(items) - max_distinct) > 0:
        parts.append(f"+{remaining} more")
    return "; ".join(parts)


class BackfillTracker:
    """Mutable accumulator for incremental backfill requests, spool writes, and final summary."""

    def __init__(
        self,
        context: StreamRunContext,
        source_name: str,
        started_at_utc: datetime,
        window_end_utc: datetime,
        discovery_results: Sequence[CapturedEndpointResult] = (),
    ) -> None:
        self.context = context
        self.source_name = source_name
        self.started_at_utc = started_at_utc
        self.window_end_utc = window_end_utc
        ok_c, nm_c, err_c, wire_b, _ = summarize_endpoint_results(discovery_results)
        self.request_count = len(discovery_results)
        self.ok_count, self.not_modified_count, self.error_count, self.total_wire_bytes = ok_c, nm_c, err_c, wire_b
        self.written_backfill_rows = self.total_items = 0
        self.blocked = False
        self.cooldown_until_utc: datetime | None = None
        self.completeness = (
            "partial"
            if (err_c > 0 or any(r.completeness_status == "partial" for r in discovery_results))
            else "complete"
        )
        self.detail_notes = [
            f"catalog:{r.error_message}" for r in discovery_results if not r.succeeded and r.error_message
        ]
        self.results: list[BackfillEndpointResult] = []

    def record_step(
        self,
        endpoint_name: str,
        entity_key: str,
        window_start_utc: datetime,
        result: CapturedEndpointResult,
        cursor_value: str,
    ) -> bool:
        self.request_count += 1
        self.total_wire_bytes += result.wire_bytes
        base = (self.source_name, endpoint_name, entity_key, window_start_utc, self.window_end_utc)
        if not result.succeeded:
            self.error_count += 1
            self.completeness = "partial"
            if result.error_message:
                self.detail_notes.append(result.error_message)
            self.results.append(
                BackfillEndpointResult(
                    *base,
                    None,
                    result.wire_bytes,
                    "partial",
                    0,
                    None,
                    error_kind=result.error_kind,
                    error_message=result.error_message,
                    cooldown_until_utc=result.cooldown_until_utc,
                )
            )
            if is_cooldown_error(result.error_kind):
                self.blocked = True
                self.cooldown_until_utc = result.cooldown_until_utc
            return False

        if result.not_modified:
            self.not_modified_count += 1
        else:
            self.ok_count += 1
        self.total_items += result.item_count
        if result.completeness_status == "partial":
            self.completeness = "partial"
        if result.payload_sha256 is not None and not result.not_modified:
            backfill_id = self.context.spool.record_backfill(
                source_name=self.source_name,
                entity_key=entity_key,
                endpoint_name=endpoint_name,
                window_start_utc=window_start_utc,
                window_end_utc=self.window_end_utc,
                captured_at_utc=self.context.now_utc(),
                payload_sha256=result.payload_sha256,
                completeness_status=result.completeness_status,
                item_count=result.item_count,
                cursor_value=cursor_value,
            )
            self.written_backfill_rows += 1
            self.results.append(
                BackfillEndpointResult(
                    *base,
                    result.payload_sha256,
                    result.wire_bytes,
                    result.completeness_status,
                    result.item_count,
                    cursor_value,
                    backfill_id=backfill_id,
                )
            )
        return True

    def record_batch[T](
        self,
        items: Sequence[T],
        *,
        endpoint_name: str,
        describe: Callable[[T], tuple[str, datetime, Mapping[str, Any]]],
        cursor_value: str,
        max_workers: int = 1,
        stop_event: threading.Event | None = None,
        max_consecutive_gone: int | None = None,
        gone_note: str | None = None,
    ) -> None:
        """Capture and record a sequence of entity backfill requests."""
        if max_workers > 1 and max_consecutive_gone is None:
            described = [(item, *describe(item)) for item in items]
            by_idx = {
                idx: (entity_key, window_start_utc)
                for idx, (_, entity_key, window_start_utc, _) in enumerate(described)
            }
            pairs = capture_batch_items(
                self.context,
                list(range(len(described))),
                lambda idx: described[idx][3],
                max_workers=max_workers,
                stop_event=stop_event,
            )
            for idx, result in pairs:
                entity_key, window_start_utc = by_idx[idx]
                self.record_step(endpoint_name, entity_key, window_start_utc, result, cursor_value)
            return

        consecutive_gone = 0
        for item in items:
            entity_key, window_start_utc, req_kwargs = describe(item)
            result = capture_endpoint_json(self.context, **req_kwargs)
            if max_consecutive_gone is not None:
                consecutive_gone = consecutive_gone + 1 if result.error_kind == "http_gone" else 0
            if not self.record_step(endpoint_name, entity_key, window_start_utc, result, cursor_value) and self.blocked:
                break
            if max_consecutive_gone is not None and consecutive_gone >= max_consecutive_gone:
                if gone_note:
                    self.detail_notes.append(gone_note)
                break

    def finalize(self) -> SourceBackfillResult:
        finished_at_utc = self.context.now_utc()
        is_partial = self.completeness == "partial" or self.error_count > 0
        status_label = _resolve_cycle_status(
            blocked=self.blocked,
            all_errors=self.request_count > 0 and self.error_count == self.request_count,
            is_partial=is_partial,
        )
        final_completeness: CompletenessStatus = "partial" if is_partial else "complete"
        detail_text = (
            _summarize_detail_notes(self.detail_notes)
            if self.detail_notes
            else f"backfill_rows={self.written_backfill_rows}"
        )
        record_cycle_and_watermark(
            self.context,
            source_name=self.source_name,
            job_name="backfill",
            cycle_id=self.context.cycle_id,
            started_at_utc=self.started_at_utc,
            finished_at_utc=finished_at_utc,
            cycle_status=status_label,
            request_count=self.request_count,
            ok_count=self.ok_count,
            not_modified_count=self.not_modified_count,
            error_count=self.error_count,
            total_wire_bytes=self.total_wire_bytes,
            completeness_status=final_completeness,
            detail=detail_text,
            update_watermark=not self.blocked,
        )
        return SourceBackfillResult(
            source_name=self.source_name,
            cycle_status=status_label,
            completeness_status=final_completeness,
            request_count=self.request_count,
            ok_count=self.ok_count,
            error_count=self.error_count,
            total_wire_bytes=self.total_wire_bytes,
            written_backfill_rows=self.written_backfill_rows,
            item_count=self.total_items,
            detail=detail_text,
            cooldown_until_utc=self.cooldown_until_utc,
            endpoint_results=tuple(self.results),
        )


__all__ = [
    "BackfillEndpointResult",
    "BackfillTracker",
    "CapturedEndpointResult",
    "CompletenessAssessment",
    "SourceBackfillResult",
    "SourceJobResult",
    "StreamRunContext",
    "StreamSource",
    "build_custom_url",
    "capture_batch_items",
    "capture_endpoint_json",
    "collect_worker_results",
    "cooldown_backfill_result",
    "cooldown_job_result",
    "ensure_utc",
    "finalize_job_result",
    "is_cooldown_error",
    "load_cached_json_cursor",
    "load_or_run_discovery",
    "merge_completeness_detail",
    "paginate_endpoint",
    "parse_int_cursor",
    "parse_optional_float",
    "parse_utc_iso",
    "record_cycle_and_watermark",
    "record_volatility_observations",
    "resolve_entity_backfill_window",
    "run_ordered_source_jobs",
    "run_workers",
    "save_cached_json_cursor",
    "source_max_workers",
    "summarize_endpoint_results",
    "update_endpoint_cursor",
]
