"""Shared stream plugin protocol, context/result models, and endpoint capture pipeline."""

from __future__ import annotations

import json
import urllib.parse
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Protocol

from nfl_lake.bronze.streams.config import StreamsCatalog, WatchlistCatalog
from nfl_lake.bronze.streams.drift import (
    detect_schema_drift,
    extract_schema_signature,
    is_empty_payload,
    schema_fingerprint,
)
from nfl_lake.bronze.streams.spool import CompletenessStatus, EndpointStateRecord, StreamSpool
from nfl_lake.bronze.streams.transport import DlqWriteRecord, HttpTransport, TransportError, truncate_utf8_snippet
from nfl_lake.platform.store import LakeStore


def ensure_utc(timestamp: datetime) -> datetime:
    """Return `timestamp` normalized to UTC."""
    if timestamp.tzinfo is None:
        return timestamp.replace(tzinfo=UTC)
    return timestamp.astimezone(UTC)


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
    http_status: int | None
    not_modified: bool
    payload_sha256: str | None
    wire_bytes: int
    raw_byte_length: int
    completeness_status: CompletenessStatus
    completeness_detail: str | None
    item_count: int
    has_drift: bool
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
            not_modified=False,
            payload_sha256=None,
            wire_bytes=0,
            raw_byte_length=0,
            completeness_status="partial",
            completeness_detail=str(error),
            item_count=0,
            has_drift=False,
            payload=None,
            error_kind=error.error_kind,
            error_message=str(error),
            cooldown_until_utc=error.cooldown_until_utc,
            observation_id=None,
        )

    existing_state = context.spool.get_endpoint_state(source_name, endpoint_name, response.request_key)

    if response.not_modified:
        preserved_fingerprint = existing_state.last_schema_fingerprint if existing_state is not None else None
        preserved_schema_json = existing_state.last_schema_json if existing_state is not None else None
        preserved_cursor = existing_state.last_cursor if existing_state is not None else None
        preserved_sha = response.payload_sha256 or (
            existing_state.last_payload_sha256 if existing_state is not None else None
        )
        observation_id = context.spool.record_observation(
            cycle_id=context.cycle_id,
            source_name=source_name,
            endpoint_name=endpoint_name,
            job_name=job_name,
            request_url=response.request_url,
            request_key=response.request_key,
            captured_at_utc=response.captured_at_utc,
            http_status=304,
            not_modified=True,
            payload_sha256=preserved_sha,
            previous_sha256=response.previous_sha256,
            wire_bytes=0,
            raw_byte_length=0,
            elapsed_ms=float(response.elapsed_ms),
            completeness_status="complete",
            completeness_detail="not_modified_304",
            item_count=0,
            schema_fingerprint=preserved_fingerprint,
            etag=response.etag,
            last_modified=response.last_modified,
        )
        context.spool.upsert_endpoint_state(
            source_name=source_name,
            endpoint_name=endpoint_name,
            request_key=response.request_key,
            last_payload_sha256=preserved_sha,
            etag=response.etag,
            last_modified=response.last_modified,
            last_schema_fingerprint=preserved_fingerprint,
            last_schema_json=preserved_schema_json,
            last_captured_at_utc=response.captured_at_utc,
            last_cursor=preserved_cursor,
        )
        return CapturedEndpointResult(
            source_name=source_name,
            endpoint_name=endpoint_name,
            job_name=job_name,
            request_url=response.request_url,
            request_key=response.request_key,
            http_status=304,
            not_modified=True,
            payload_sha256=preserved_sha,
            wire_bytes=0,
            raw_byte_length=0,
            completeness_status="complete",
            completeness_detail="not_modified_304",
            item_count=0,
            has_drift=False,
            payload=None,
            observation_id=observation_id,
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
            not_modified=False,
            payload_sha256=response.payload_sha256,
            wire_bytes=response.wire_bytes,
            raw_byte_length=response.raw_byte_length,
            completeness_status="partial",
            completeness_detail=message,
            item_count=0,
            has_drift=False,
            payload=None,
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

    observation_id = context.spool.record_observation(
        cycle_id=context.cycle_id,
        source_name=source_name,
        endpoint_name=endpoint_name,
        job_name=job_name,
        request_url=response.request_url,
        request_key=response.request_key,
        captured_at_utc=response.captured_at_utc,
        http_status=response.http_status,
        not_modified=False,
        payload_sha256=blob_result.payload_sha256,
        previous_sha256=response.previous_sha256,
        wire_bytes=response.wire_bytes,
        raw_byte_length=response.raw_byte_length,
        elapsed_ms=float(response.elapsed_ms),
        completeness_status=assessment.completeness_status,
        completeness_detail=assessment.completeness_detail,
        item_count=assessment.item_count,
        schema_fingerprint=current_fingerprint,
        etag=response.etag,
        last_modified=response.last_modified,
    )
    context.spool.upsert_endpoint_state(
        source_name=source_name,
        endpoint_name=endpoint_name,
        request_key=response.request_key,
        last_payload_sha256=blob_result.payload_sha256,
        etag=response.etag,
        last_modified=response.last_modified,
        last_schema_fingerprint=stored_fingerprint,
        last_schema_json=stored_schema_json,
        last_captured_at_utc=response.captured_at_utc,
        last_cursor=cursor_to_store,
    )
    return CapturedEndpointResult(
        source_name=source_name,
        endpoint_name=endpoint_name,
        job_name=job_name,
        request_url=response.request_url,
        request_key=response.request_key,
        http_status=response.http_status,
        not_modified=False,
        payload_sha256=blob_result.payload_sha256,
        wire_bytes=response.wire_bytes,
        raw_byte_length=response.raw_byte_length,
        completeness_status=assessment.completeness_status,
        completeness_detail=assessment.completeness_detail,
        item_count=assessment.item_count,
        has_drift=has_drift,
        payload=payload,
        observation_id=observation_id,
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
            last_run_at_utc=finished_at_utc,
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


__all__ = [
    "BackfillEndpointResult",
    "CapturedEndpointResult",
    "CompletenessAssessment",
    "SourceBackfillResult",
    "SourceJobResult",
    "StreamRunContext",
    "StreamSource",
    "build_custom_url",
    "capture_endpoint_json",
    "ensure_utc",
    "is_cooldown_error",
    "load_cached_json_cursor",
    "record_cycle_and_watermark",
    "save_cached_json_cursor",
]
