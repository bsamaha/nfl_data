"""Shared stream plugin protocol, context/result models, and endpoint capture pipeline."""

from __future__ import annotations

import json
import threading
import urllib.parse
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any, Protocol

from nfl_lake.bronze.streams.cadence import CAPTURE_JOB_NAMES
from nfl_lake.bronze.streams.config import StreamsCatalog, WatchlistCatalog, ensure_utc
from nfl_lake.bronze.streams.drift import (
    detect_schema_drift,
    extract_schema_signature,
    is_empty_payload,
    schema_fingerprint,
)
from nfl_lake.bronze.streams.spool import CompletenessStatus, EndpointStateRecord, StreamSpool
from nfl_lake.bronze.streams.transport import DlqWriteRecord, HttpTransport, TransportError, truncate_utf8_snippet
from nfl_lake.platform.sql import resolve_max_threads
from nfl_lake.platform.store import LakeStore


@dataclass(frozen=True)
class CompletenessAssessment:
    """Completeness evaluation produced by a plugin after validating a parsed JSON payload."""

    completeness_status: CompletenessStatus
    item_count: int
    completeness_detail: str | None = None


@dataclass(frozen=True)
class StreamRunContext:
    """Runtime dependencies passed to stream source plugins for one capture or backfill run."""

    lake: LakeStore
    streams_catalog: StreamsCatalog
    watchlist: WatchlistCatalog
    spool: StreamSpool
    transport: HttpTransport
    utc_clock: Callable[[], datetime]
    cycle_id: str

    def now_utc(self) -> datetime:
        return ensure_utc(self.utc_clock())


@dataclass(frozen=True)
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


@dataclass(frozen=True)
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


@dataclass(frozen=True)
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


@dataclass(frozen=True)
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
    encoded: dict[str, str] = {}
    for key, value in query_params.items():
        if value is None:
            continue
        if isinstance(value, bool):
            encoded[key] = "true" if value else "false"
        else:
            encoded[key] = str(value)
    if not encoded:
        return full_url
    return f"{full_url}?{urllib.parse.urlencode(encoded)}"


def _resolve_request_url_and_key(
    context: StreamRunContext,
    source_name: str,
    endpoint_name: str,
    *,
    path_params: Mapping[str, str] | None,
    query_params: Mapping[str, str | int | bool | None] | None,
    request_key: str | None,
    url_override: str | None,
) -> tuple[str, str]:
    source = context.streams_catalog.get_source(source_name)
    request_url = (
        url_override
        if url_override is not None
        else source.resolve_endpoint_url(endpoint_name, path_params=path_params, query_params=query_params)
    )
    effective_key = request_url if request_key is None else request_key
    return request_url, effective_key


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
) -> CapturedEndpointResult:
    """Execute the shared HTTP capture, Zstd blob store, JSON drift check, observation, and state update."""
    request_url, effective_key = _resolve_request_url_and_key(
        context,
        source_name,
        endpoint_name,
        path_params=path_params,
        query_params=query_params,
        request_key=request_key,
        url_override=url_override,
    )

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
        return CapturedEndpointResult(
            source_name=source_name,
            endpoint_name=endpoint_name,
            job_name=job_name,
            request_url=request_url,
            request_key=effective_key,
            http_status=error.http_status,
            completeness_detail=str(error),
            error_kind=error.error_kind,
            error_message=str(error),
            cooldown_until_utc=error.cooldown_until_utc,
        )

    existing_state = context.spool.get_endpoint_state(source_name, endpoint_name, response.request_key)

    def _record_and_build(
        *,
        http_status: int,
        not_modified: bool,
        payload_sha256: str | None,
        wire_bytes: int,
        raw_byte_length: int,
        completeness_status: CompletenessStatus,
        completeness_detail: str | None,
        item_count: int,
        obs_fingerprint: str | None,
        state_fingerprint: str | None,
        state_schema_json: str | None,
        cursor: str | None,
        has_drift: bool = False,
        payload: Any = None,
    ) -> CapturedEndpointResult:
        observation_id = context.spool.record_observation(
            cycle_id=context.cycle_id,
            source_name=source_name,
            endpoint_name=endpoint_name,
            job_name=job_name,
            request_url=response.request_url,
            request_key=response.request_key,
            captured_at_utc=response.captured_at_utc,
            http_status=http_status,
            not_modified=not_modified,
            payload_sha256=payload_sha256,
            previous_sha256=response.previous_sha256,
            wire_bytes=wire_bytes,
            raw_byte_length=raw_byte_length,
            elapsed_ms=float(response.elapsed_ms),
            completeness_status=completeness_status,
            completeness_detail=completeness_detail,
            item_count=item_count,
            schema_fingerprint=obs_fingerprint,
            etag=response.etag,
            last_modified=response.last_modified,
        )
        context.spool.upsert_endpoint_state(
            source_name=source_name,
            endpoint_name=endpoint_name,
            request_key=response.request_key,
            last_payload_sha256=payload_sha256,
            etag=response.etag,
            last_modified=response.last_modified,
            last_schema_fingerprint=state_fingerprint,
            last_schema_json=state_schema_json,
            last_captured_at_utc=response.captured_at_utc,
            last_cursor=cursor,
        )
        return CapturedEndpointResult(
            source_name=source_name,
            endpoint_name=endpoint_name,
            job_name=job_name,
            request_url=response.request_url,
            request_key=response.request_key,
            http_status=http_status,
            not_modified=not_modified,
            payload_sha256=payload_sha256,
            wire_bytes=wire_bytes,
            raw_byte_length=raw_byte_length,
            completeness_status=completeness_status,
            completeness_detail=completeness_detail,
            item_count=item_count,
            has_drift=has_drift,
            payload=payload,
            observation_id=observation_id,
        )

    if response.not_modified:
        preserved_fingerprint = existing_state.last_schema_fingerprint if existing_state is not None else None
        preserved_schema_json = existing_state.last_schema_json if existing_state is not None else None
        preserved_cursor = existing_state.last_cursor if existing_state is not None else None
        preserved_sha = response.payload_sha256 or (
            existing_state.last_payload_sha256 if existing_state is not None else None
        )
        return _record_and_build(
            http_status=304,
            not_modified=True,
            payload_sha256=preserved_sha,
            wire_bytes=0,
            raw_byte_length=0,
            completeness_status="complete",
            completeness_detail="not_modified_304",
            item_count=0,
            obs_fingerprint=preserved_fingerprint,
            state_fingerprint=preserved_fingerprint,
            state_schema_json=preserved_schema_json,
            cursor=preserved_cursor,
        )

    try:
        payload = response.parse_json()
    except (UnicodeDecodeError, json.JSONDecodeError) as json_error:
        message = f"invalid JSON payload from {source_name}.{endpoint_name}: {json_error}"
        context.spool.record_dlq(
            DlqWriteRecord(
                cycle_id=context.cycle_id,
                source_name=source_name,
                endpoint_name=endpoint_name,
                request_url=response.request_url,
                captured_at_utc=response.captured_at_utc,
                error_kind="invalid_json",
                http_status=response.http_status,
                error_message=message,
                body_snippet=truncate_utf8_snippet(
                    response.payload_bytes,
                    context.streams_catalog.defaults.dlq_snippet_bytes,
                ),
            )
        )
        return CapturedEndpointResult(
            source_name=source_name,
            endpoint_name=endpoint_name,
            job_name=job_name,
            request_url=response.request_url,
            request_key=response.request_key,
            http_status=response.http_status,
            payload_sha256=response.payload_sha256,
            wire_bytes=response.wire_bytes,
            raw_byte_length=response.raw_byte_length,
            completeness_detail=message,
            error_kind="invalid_json",
            error_message=message,
        )

    blob_result = context.spool.write_blob_if_new(
        response.payload_bytes,
        source_name=source_name,
        endpoint_name=endpoint_name,
        first_seen_utc=response.captured_at_utc,
    )

    current_signature = extract_schema_signature(payload)
    current_fingerprint = schema_fingerprint(current_signature)

    has_drift = False
    if existing_state is not None and existing_state.last_schema_json:
        try:
            previous_signature = json.loads(existing_state.last_schema_json)
        except json.JSONDecodeError:
            previous_signature = None
        if isinstance(previous_signature, Mapping):
            schema_drift = detect_schema_drift(
                previous_signature,
                current_signature,
                is_empty_valid=is_empty_valid,
            )
            if schema_drift.has_drift:
                has_drift = True
                serialized_type_changes = {
                    path: [list(before_types), list(after_types)]
                    for path, (before_types, after_types) in schema_drift.type_changes.items()
                }
                context.spool.record_drift(
                    cycle_id=context.cycle_id,
                    source_name=source_name,
                    endpoint_name=endpoint_name,
                    detected_at_utc=response.captured_at_utc,
                    previous_fingerprint=existing_state.last_schema_fingerprint,
                    current_fingerprint=current_fingerprint,
                    added_paths_json=json.dumps(list(schema_drift.added_paths), separators=(",", ":")),
                    removed_paths_json=json.dumps(list(schema_drift.removed_paths), separators=(",", ":")),
                    type_changes_json=json.dumps(serialized_type_changes, sort_keys=True, separators=(",", ":")),
                )

    empty_and_allowed = is_empty_valid and is_empty_payload(payload)
    if empty_and_allowed:
        stored_fingerprint = existing_state.last_schema_fingerprint if existing_state is not None else None
        stored_schema_json = existing_state.last_schema_json if existing_state is not None else None
    else:
        stored_fingerprint = current_fingerprint
        stored_schema_json = json.dumps(current_signature, sort_keys=True, separators=(",", ":"))

    assessment = assess_payload(payload)
    if compute_cursor is not None:
        cursor_to_store = compute_cursor(payload, existing_state)
    elif next_cursor is not None:
        cursor_to_store = next_cursor
    elif preserve_cursor and existing_state is not None:
        cursor_to_store = existing_state.last_cursor
    else:
        cursor_to_store = None

    return _record_and_build(
        http_status=response.http_status,
        not_modified=False,
        payload_sha256=blob_result.payload_sha256,
        wire_bytes=response.wire_bytes,
        raw_byte_length=response.raw_byte_length,
        completeness_status=assessment.completeness_status,
        completeness_detail=assessment.completeness_detail,
        item_count=assessment.item_count,
        obs_fingerprint=current_fingerprint,
        state_fingerprint=stored_fingerprint,
        state_schema_json=stored_schema_json,
        cursor=cursor_to_store,
        has_drift=has_drift,
        payload=payload,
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
        detail=detail,
    )
    if update_watermark:
        success_at = finished_at_utc if error_count == 0 and completeness_status == "complete" else None
        context.spool.upsert_job_watermark(
            source_name=source_name,
            job_name=job_name,
            last_run_at_utc=started_at_utc,
            last_success_at_utc=success_at,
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
    existing = spool.get_endpoint_state(source_name, endpoint_name, request_key)
    spool.upsert_endpoint_state(
        source_name=source_name,
        endpoint_name=endpoint_name,
        request_key=request_key,
        last_payload_sha256=existing.last_payload_sha256 if existing is not None else None,
        etag=existing.etag if existing is not None else None,
        last_modified=existing.last_modified if existing is not None else None,
        last_schema_fingerprint=existing.last_schema_fingerprint if existing is not None else None,
        last_schema_json=existing.last_schema_json if existing is not None else None,
        last_captured_at_utc=captured_at_utc
        if existing is None or existing.last_captured_at_utc is None
        else existing.last_captured_at_utc,
        last_cursor=json.dumps(dict(payload), sort_keys=True, separators=(",", ":")),
    )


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
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        return ensure_utc(datetime.fromisoformat(value.strip()))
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
    return (
        sum(1 for r in results if r.succeeded and not r.not_modified),
        sum(1 for r in results if r.not_modified),
        sum(1 for r in results if not r.succeeded),
        sum(r.wire_bytes for r in results),
        sum(1 for r in results if r.has_drift),
    )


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
        source_name=source_name,
        job_names=(job_name,),
        cycle_status="cooldown",
        completeness_status="partial",
        request_count=len(discovery_results),
        ok_count=ok_count,
        not_modified_count=not_modified_count,
        error_count=error_count,
        total_wire_bytes=total_wire_bytes,
        item_count=0,
        drift_count=drift_count,
        detail=detail,
        cooldown_until_utc=cooldown_until_utc,
        endpoint_results=tuple(discovery_results),
    )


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
    if blocked:
        status_label = "cooldown"
    elif (endpoint_results and error_count == len(endpoint_results)) or (
        not endpoint_results and disc_errors > 0 and disc_ok == 0 and disc_nm == 0
    ):
        status_label = "error"
    elif is_partial:
        status_label = "partial"
    else:
        status_label = "ok"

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

    combined = tuple(discovery_results) + tuple(endpoint_results)
    c_ok, c_nm, c_err, c_bytes, c_drift = summarize_endpoint_results(combined)
    return SourceJobResult(
        source_name=source_name,
        job_names=(job_name,),
        cycle_status=status_label,
        completeness_status=final_completeness,
        request_count=len(combined),
        ok_count=c_ok,
        not_modified_count=c_nm,
        error_count=c_err,
        total_wire_bytes=c_bytes,
        item_count=item_count,
        drift_count=c_drift,
        detail=detail_text,
        cooldown_until_utc=cooldown_until_utc,
        endpoint_results=combined,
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
            overall_status = "cooldown"
            cooldown_until_utc = job_result.cooldown_until_utc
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


_MAX_BACKFILL_DETAIL_NOTES = 20


def _summarize_detail_notes(notes: Sequence[str], *, max_distinct: int = _MAX_BACKFILL_DETAIL_NOTES) -> str:
    counts = Counter(note for note in notes if note)
    if not counts:
        return ""
    items = list(counts.items())
    parts = [f"{note} (x{count})" if count > 1 else note for note, count in items[:max_distinct]]
    remaining = len(items) - max_distinct
    if remaining > 0:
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
        self.ok_count = ok_c
        self.not_modified_count = nm_c
        self.error_count = err_c
        self.total_wire_bytes = wire_b
        self.written_backfill_rows = 0
        self.total_items = 0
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
        if not result.succeeded:
            self.error_count += 1
            self.completeness = "partial"
            if result.error_message:
                self.detail_notes.append(result.error_message)
            self.results.append(
                BackfillEndpointResult(
                    source_name=self.source_name,
                    endpoint_name=endpoint_name,
                    entity_key=entity_key,
                    window_start_utc=window_start_utc,
                    window_end_utc=self.window_end_utc,
                    payload_sha256=None,
                    wire_bytes=result.wire_bytes,
                    completeness_status="partial",
                    item_count=0,
                    cursor_value=None,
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
                    source_name=self.source_name,
                    endpoint_name=endpoint_name,
                    entity_key=entity_key,
                    window_start_utc=window_start_utc,
                    window_end_utc=self.window_end_utc,
                    payload_sha256=result.payload_sha256,
                    wire_bytes=result.wire_bytes,
                    completeness_status=result.completeness_status,
                    item_count=result.item_count,
                    cursor_value=cursor_value,
                    backfill_id=backfill_id,
                )
            )
        return True

    def finalize(self) -> SourceBackfillResult:
        finished_at_utc = self.context.now_utc()
        if self.blocked:
            status_label = "cooldown"
        elif self.request_count > 0 and self.error_count == self.request_count:
            status_label = "error"
        elif self.completeness == "partial" or self.error_count > 0:
            status_label = "partial"
        else:
            status_label = "ok"

        final_completeness: CompletenessStatus = (
            "partial" if self.completeness == "partial" or self.error_count > 0 else "complete"
        )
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
    "capture_endpoint_json",
    "collect_worker_results",
    "cooldown_job_result",
    "ensure_utc",
    "finalize_job_result",
    "is_cooldown_error",
    "load_cached_json_cursor",
    "parse_int_cursor",
    "parse_optional_float",
    "parse_utc_iso",
    "record_cycle_and_watermark",
    "run_ordered_source_jobs",
    "run_workers",
    "save_cached_json_cursor",
    "summarize_endpoint_results",
]
