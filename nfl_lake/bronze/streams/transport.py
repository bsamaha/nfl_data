"""Injectable HTTP transport with token-bucket rate limiting, 304 validators, 403 cooldowns, and circuit breakers."""

from __future__ import annotations

import contextlib
import hashlib
import http.client
import json
import math
import ssl
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import zlib
from collections import deque
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from typing import Any, Protocol

from .config import StreamsCatalog

_READ_CHUNK_BYTES = 65536
_MAX_POOL_PER_HOST = 8
_MAX_REDIRECTS = 3
_REDIRECT_STATUSES = frozenset({301, 302, 303, 307, 308})


class _PooledHttpResponse:
    def __init__(
        self,
        pool: _KeepAliveHttpPool,
        host_key: tuple[str, str, int],
        connection: http.client.HTTPConnection,
        response: http.client.HTTPResponse,
    ) -> None:
        self._pool = pool
        self._host_key = host_key
        self._connection: http.client.HTTPConnection | None = connection
        self._response = response
        self.status = int(response.status)
        self.headers = response.headers
        self._closed = False

    def read(self, amt: int | None = None) -> bytes:
        return self._response.read(amt) if amt is not None else self._response.read()

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        connection = self._connection
        self._connection = None
        if connection is None:
            return
        conn_header = (_get_header(self.headers, "Connection") or "").lower()
        reusable = (
            self._response.isclosed()
            and not self._response.will_close
            and "close" not in conn_header
            and self.status < 500
        )
        if reusable:
            self._pool.release(self._host_key, connection)
        else:
            with contextlib.suppress(OSError, http.client.HTTPException):
                self._response.close()
            with contextlib.suppress(OSError, http.client.HTTPException):
                connection.close()


class _KeepAliveHttpPool:
    def __init__(self, *, max_per_host: int = _MAX_POOL_PER_HOST) -> None:
        self._max_per_host = max_per_host
        self._lock = threading.Lock()
        self._idle: dict[tuple[str, str, int], deque[http.client.HTTPConnection]] = {}
        self._ssl_context = ssl.create_default_context()

    def _acquire(self, host_key: tuple[str, str, int], timeout: float) -> tuple[http.client.HTTPConnection, bool]:
        with self._lock:
            queue = self._idle.get(host_key)
            if queue:
                connection = queue.pop()
                connection.timeout = timeout
                if connection.sock is not None:
                    with contextlib.suppress(OSError):
                        connection.sock.settimeout(timeout)
                return connection, True
        scheme, host, port = host_key
        if scheme == "https":
            return http.client.HTTPSConnection(host, port=port, timeout=timeout, context=self._ssl_context), False
        return http.client.HTTPConnection(host, port=port, timeout=timeout), False

    def release(self, host_key: tuple[str, str, int], connection: http.client.HTTPConnection) -> None:
        with self._lock:
            queue = self._idle.setdefault(host_key, deque())
            if len(queue) < self._max_per_host:
                queue.append(connection)
                return
        with contextlib.suppress(OSError, http.client.HTTPException):
            connection.close()

    def close(self) -> None:
        with self._lock:
            queues = list(self._idle.values())
            self._idle.clear()
        for queue in queues:
            while queue:
                conn = queue.popleft()
                with contextlib.suppress(OSError, http.client.HTTPException):
                    conn.close()

    def open_request(self, request: urllib.request.Request, *, timeout: float) -> Any:
        if urllib.request.getproxies():
            return urllib.request.urlopen(request, timeout=timeout)

        current_url = request.full_url
        method = request.get_method()
        body = request.data
        base_headers = dict(request.header_items())

        for _ in range(_MAX_REDIRECTS + 1):
            parsed = urllib.parse.urlsplit(current_url)
            if parsed.scheme not in {"http", "https"} or not parsed.hostname:
                return urllib.request.urlopen(request, timeout=timeout)
            port = parsed.port or (443 if parsed.scheme == "https" else 80)
            host_key = (parsed.scheme, parsed.hostname, port)
            target = parsed.path or "/"
            if parsed.query:
                target = f"{target}?{parsed.query}"

            req_headers = dict(base_headers)
            req_headers.setdefault("Connection", "keep-alive")
            if body is not None and not any(k.lower() == "content-length" for k in req_headers):
                req_headers["Content-Length"] = str(len(body))

            for attempt in range(2):
                connection, reused = self._acquire(host_key, timeout)
                try:
                    connection.request(method, target, body=body, headers=req_headers)
                    response = connection.getresponse()
                except (
                    http.client.RemoteDisconnected,
                    http.client.BadStatusLine,
                    http.client.CannotSendRequest,
                    BrokenPipeError,
                    ConnectionResetError,
                    ConnectionAbortedError,
                ):
                    with contextlib.suppress(OSError, http.client.HTTPException):
                        connection.close()
                    if reused and attempt == 0:
                        continue
                    raise
                except BaseException:
                    with contextlib.suppress(OSError, http.client.HTTPException):
                        connection.close()
                    raise

                if response.status in _REDIRECT_STATUSES:
                    location = _get_header(response.headers, "Location")
                    with contextlib.suppress(OSError, http.client.HTTPException):
                        response.read()
                    pooled = _PooledHttpResponse(self, host_key, connection, response)
                    pooled.close()
                    if not location:
                        return urllib.request.urlopen(request, timeout=timeout)
                    current_url = urllib.parse.urljoin(current_url, location)
                    if response.status == 303:
                        method = "GET"
                        body = None
                    break

                return _PooledHttpResponse(self, host_key, connection, response)

        return urllib.request.urlopen(request, timeout=timeout)


def _default_utc_now() -> datetime:
    return datetime.now(UTC)


def _ensure_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def truncate_utf8_snippet(data: bytes | str, max_bytes: int) -> str:
    """Truncate text or raw bytes to at most `max_bytes` valid UTF-8 bytes."""
    if max_bytes <= 0:
        return ""
    raw = data.encode("utf-8", errors="replace") if isinstance(data, str) else data
    if len(raw) > max_bytes:
        clipped = raw[:max_bytes]
        if (raw[max_bytes] & 0xC0) == 0x80:
            while clipped and (clipped[-1] & 0xC0) == 0x80:
                clipped = clipped[:-1]
            if clipped:
                last = clipped[-1]
                if (last & 0xE0) == 0xC0 or (last & 0xF0) == 0xE0 or (last & 0xF8) == 0xF0:
                    clipped = clipped[:-1]
    else:
        clipped = raw
    text = clipped.decode("utf-8", errors="replace")
    while len(text.encode("utf-8")) > max_bytes and text:
        text = text[:-1]
    return text


def parse_retry_after(header_value: str | None, *, now_utc: datetime, max_seconds: float) -> float | None:
    """Parse numeric or RFC 2822/7231 HTTP-date `Retry-After` header, clamped to `[0, max_seconds]`."""
    if header_value is None:
        return None
    stripped = header_value.strip()
    if not stripped:
        return None
    try:
        numeric = float(stripped)
    except ValueError:
        numeric = math.nan
    if math.isfinite(numeric):
        return max(0.0, min(max_seconds, numeric))
    try:
        target = parsedate_to_datetime(stripped)
    except TypeError, ValueError, OverflowError:
        return None
    target_utc = _ensure_utc(target)
    delay = (target_utc - _ensure_utc(now_utc)).total_seconds()
    return max(0.0, min(max_seconds, delay))


@dataclass(frozen=True)
class CircuitBreakerState:
    """Persisted per-`(source_name, endpoint_name)` circuit breaker and cooldown state."""

    source_name: str
    endpoint_name: str
    state: str
    consecutive_failures: int
    open_until_utc: datetime | None
    cooldown_until_utc: datetime | None
    last_error: str | None
    updated_at_utc: datetime


@dataclass(frozen=True)
class EndpointValidators:
    """Cached HTTP conditional-GET validators and previous payload digest for an endpoint key."""

    etag: str | None
    last_modified: str | None
    last_payload_sha256: str | None


@dataclass(frozen=True)
class DlqWriteRecord:
    """Dead-letter queue record for failed or unparseable HTTP responses."""

    cycle_id: str | None
    source_name: str
    endpoint_name: str
    request_url: str
    captured_at_utc: datetime
    error_kind: str
    http_status: int | None
    error_message: str
    body_snippet: str


@dataclass(frozen=True)
class HttpResponseRecord:
    """Result of one completed HTTP request, including `304 Not Modified` heartbeats."""

    source_name: str
    endpoint_name: str
    request_url: str
    request_key: str
    http_status: int
    not_modified: bool
    payload_bytes: bytes
    payload_sha256: str | None
    previous_sha256: str | None
    wire_bytes: int
    raw_byte_length: int
    elapsed_ms: int
    etag: str | None
    last_modified: str | None
    captured_at_utc: datetime

    def parse_json(self) -> Any:
        """Decode and parse `payload_bytes` as JSON."""
        return json.loads(self.payload_bytes)


class TransportError(RuntimeError):
    """Raised when an HTTP stream request is blocked by cooldown/circuit or fails permanently."""

    def __init__(
        self,
        message: str,
        *,
        source_name: str,
        endpoint_name: str,
        error_kind: str,
        http_status: int | None = None,
        retryable: bool = False,
        cooldown_until_utc: datetime | None = None,
    ) -> None:
        super().__init__(message)
        self.source_name = source_name
        self.endpoint_name = endpoint_name
        self.error_kind = error_kind
        self.http_status = http_status
        self.retryable = retryable
        self.cooldown_until_utc = cooldown_until_utc


class TransportStateStore(Protocol):
    """Persistence contract implemented by `StreamSpool` for transport state and DLQ writes."""

    def get_source_cooldown_until(self, source_name: str) -> datetime | None: ...

    def set_source_cooldown(
        self,
        source_name: str,
        endpoint_name: str,
        cooldown_until_utc: datetime,
        last_error: str,
        updated_at_utc: datetime,
    ) -> None: ...

    def get_circuit_breaker(self, source_name: str, endpoint_name: str) -> CircuitBreakerState | None: ...

    def upsert_circuit_breaker(self, record: CircuitBreakerState) -> None: ...

    def get_endpoint_validators(
        self, source_name: str, endpoint_name: str, request_key: str
    ) -> EndpointValidators | None: ...

    def record_dlq(self, entry: DlqWriteRecord) -> None: ...


class InMemoryTransportStateStore:
    """Thread-safe in-memory `TransportStateStore` used when no SQLite spool is attached."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._breakers: dict[tuple[str, str], CircuitBreakerState] = {}
        self._validators: dict[tuple[str, str, str], EndpointValidators] = {}
        self._dlq_entries: list[DlqWriteRecord] = []

    @property
    def dlq_entries(self) -> tuple[DlqWriteRecord, ...]:
        with self._lock:
            return tuple(self._dlq_entries)

    def get_source_cooldown_until(self, source_name: str) -> datetime | None:
        with self._lock:
            cooldowns = [
                _ensure_utc(record.cooldown_until_utc)
                for (src, _), record in self._breakers.items()
                if src == source_name and record.cooldown_until_utc is not None
            ]
            return max(cooldowns) if cooldowns else None

    def set_source_cooldown(
        self,
        source_name: str,
        endpoint_name: str,
        cooldown_until_utc: datetime,
        last_error: str,
        updated_at_utc: datetime,
    ) -> None:
        with self._lock:
            existing = self._breakers.get((source_name, endpoint_name))
            self._breakers[(source_name, endpoint_name)] = CircuitBreakerState(
                source_name=source_name,
                endpoint_name=endpoint_name,
                state=existing.state if existing is not None else "closed",
                consecutive_failures=existing.consecutive_failures if existing is not None else 0,
                open_until_utc=existing.open_until_utc if existing is not None else None,
                cooldown_until_utc=_ensure_utc(cooldown_until_utc),
                last_error=last_error,
                updated_at_utc=_ensure_utc(updated_at_utc),
            )

    def get_circuit_breaker(self, source_name: str, endpoint_name: str) -> CircuitBreakerState | None:
        with self._lock:
            return self._breakers.get((source_name, endpoint_name))

    def upsert_circuit_breaker(self, record: CircuitBreakerState) -> None:
        with self._lock:
            self._breakers[(record.source_name, record.endpoint_name)] = record

    def get_endpoint_validators(
        self, source_name: str, endpoint_name: str, request_key: str
    ) -> EndpointValidators | None:
        with self._lock:
            return self._validators.get((source_name, endpoint_name, request_key))

    def set_endpoint_validators(
        self,
        source_name: str,
        endpoint_name: str,
        request_key: str,
        validators: EndpointValidators,
    ) -> None:
        with self._lock:
            self._validators[(source_name, endpoint_name, request_key)] = validators

    def record_dlq(self, entry: DlqWriteRecord) -> None:
        with self._lock:
            self._dlq_entries.append(entry)


class _TokenBucket:
    def __init__(
        self,
        rate_limit_rps: float,
        burst_capacity: int,
        clock: Callable[[], float],
        sleep_fn: Callable[[float], None],
    ) -> None:
        self._rate_limit_rps = rate_limit_rps
        self._burst_capacity = float(burst_capacity)
        self._clock = clock
        self._sleep_fn = sleep_fn
        self._tokens = float(burst_capacity)
        self._last_refill = clock()
        self._lock = threading.Lock()

    def acquire(self) -> None:
        wait_seconds = 0.0
        with self._lock:
            now = self._clock()
            elapsed = max(0.0, now - self._last_refill)
            self._tokens = min(self._burst_capacity, self._tokens + elapsed * self._rate_limit_rps)
            self._last_refill = now
            if self._tokens >= 1.0:
                self._tokens -= 1.0
            else:
                wait_seconds = (1.0 - self._tokens) / self._rate_limit_rps
                self._tokens -= 1.0
        if wait_seconds > 0.0:
            self._sleep_fn(wait_seconds)


class _ResponseTooLarge(Exception):
    pass


def _get_header(headers: Any, name: str) -> str | None:
    if headers is None:
        return None
    target = name.lower()
    if hasattr(headers, "items"):
        for key, value in headers.items():
            if str(key).lower() == target:
                return str(value) if value is not None else None
    getter = getattr(headers, "get", None)
    if callable(getter):
        value = getter(name)
        if value is not None:
            return str(value)
    return None


def _get_status(response: Any) -> int:
    status = getattr(response, "status", None)
    if status is not None:
        return int(status)
    getcode = getattr(response, "getcode", None)
    if callable(getcode):
        code = getcode()
        if code is not None:
            return int(code)
    return 200


def _read_bounded_stream(response: Any, max_response_bytes: int, content_encoding: str) -> tuple[int, bytes]:
    content_length_raw = _get_header(getattr(response, "headers", None), "Content-Length")
    if content_length_raw is not None:
        try:
            content_length = int(content_length_raw)
        except ValueError:
            content_length = -1
        if content_length > max_response_bytes:
            raise _ResponseTooLarge(f"Content-Length {content_length} exceeds max_response_bytes {max_response_bytes}")

    is_gzip = "gzip" in content_encoding.lower()
    decompressor = zlib.decompressobj(16 + zlib.MAX_WBITS) if is_gzip else None
    wire_bytes = 0
    decompressed_total = 0
    chunks: list[bytes] = []

    while True:
        chunk = response.read(_READ_CHUNK_BYTES)
        if not chunk:
            break
        wire_bytes += len(chunk)
        if wire_bytes > max_response_bytes:
            raise _ResponseTooLarge(f"wire response exceeded {max_response_bytes} bytes")
        if decompressor is not None:
            remaining = max_response_bytes - decompressed_total
            part = decompressor.decompress(chunk, remaining + 1)
            decompressed_total += len(part)
            if decompressed_total > max_response_bytes or decompressor.unconsumed_tail:
                raise _ResponseTooLarge(f"decompressed gzip response exceeded {max_response_bytes} bytes")
            chunks.append(part)
        else:
            chunks.append(chunk)

    if decompressor is not None:
        if not decompressor.eof:
            raise zlib.error("truncated gzip response stream")
        remaining = max_response_bytes - decompressed_total
        tail = decompressor.flush(max(1, remaining + 1))
        decompressed_total += len(tail)
        if decompressed_total > max_response_bytes:
            raise _ResponseTooLarge(f"decompressed gzip response exceeded {max_response_bytes} bytes")
        if tail:
            chunks.append(tail)

    return wire_bytes, b"".join(chunks)


def _read_error_snippet(fp: Any, max_bytes: int, content_encoding: str = "") -> str:
    if fp is None:
        return ""
    try:
        raw = fp.read(max(max_bytes * 4, 8192))
    except OSError, http.client.HTTPException, ValueError:
        return ""
    if not raw:
        return ""
    if isinstance(raw, str):
        return truncate_utf8_snippet(raw, max_bytes)
    raw_bytes = bytes(raw)
    if "gzip" in content_encoding.lower() or raw_bytes.startswith(b"\x1f\x8b"):
        decompressor = zlib.decompressobj(16 + zlib.MAX_WBITS)
        try:
            decompressed = decompressor.decompress(raw_bytes, max(max_bytes * 2, 4096))
            if decompressor.eof and not decompressor.unconsumed_tail:
                tail = decompressor.flush(max(1, max_bytes))
                if tail:
                    decompressed += tail
            if decompressed:
                return truncate_utf8_snippet(decompressed, max_bytes)
        except zlib.error:
            pass
    return truncate_utf8_snippet(raw_bytes, max_bytes)


class HttpTransport:
    """Rate-limited, fault-isolated HTTP client for Bronze market polling streams."""

    def __init__(
        self,
        streams_catalog: StreamsCatalog,
        *,
        state_store: TransportStateStore | None = None,
        open_url: Callable[..., Any] = urllib.request.urlopen,
        clock: Callable[[], float] = time.monotonic,
        utc_clock: Callable[[], datetime] = _default_utc_now,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self._catalog = streams_catalog
        self._state_store: TransportStateStore = InMemoryTransportStateStore() if state_store is None else state_store
        self._open_url = open_url
        self._keep_alive_pool = _KeepAliveHttpPool() if open_url is urllib.request.urlopen else None
        self._clock = clock
        self._utc_clock = utc_clock
        self._sleep_fn = sleep_fn
        self._buckets = {
            source_name: _TokenBucket(source.rate_limit_rps, source.burst_capacity, clock, sleep_fn)
            for source_name, source in streams_catalog.sources.items()
        }
        self._probe_lock = threading.Lock()
        self._half_open_in_flight: set[tuple[str, str]] = set()

    @property
    def uses_live_pool(self) -> bool:
        return self._keep_alive_pool is not None

    def close(self) -> None:
        if self._keep_alive_pool is not None:
            self._keep_alive_pool.close()

    def _perform_open(self, request: urllib.request.Request, *, timeout: float) -> Any:
        if self._keep_alive_pool is not None:
            return self._keep_alive_pool.open_request(request, timeout=timeout)
        return self._open_url(request, timeout=timeout)

    @property
    def state_store(self) -> TransportStateStore:
        return self._state_store

    def _now_utc(self) -> datetime:
        return _ensure_utc(self._utc_clock())

    def _begin_circuit_check(
        self, source_name: str, endpoint_name: str, now_utc: datetime
    ) -> tuple[bool, CircuitBreakerState | None]:
        cooldown_until = self._state_store.get_source_cooldown_until(source_name)
        if cooldown_until is not None:
            cooldown_utc = _ensure_utc(cooldown_until)
            if now_utc < cooldown_utc:
                raise TransportError(
                    f"source {source_name!r} is in Cloudflare 403 cooldown until {cooldown_utc.isoformat()}",
                    source_name=source_name,
                    endpoint_name=endpoint_name,
                    error_kind="source_cooldown",
                    cooldown_until_utc=cooldown_utc,
                )

        breaker = self._state_store.get_circuit_breaker(source_name, endpoint_name)
        if breaker is None:
            return False, None

        probe_key = (source_name, endpoint_name)
        if breaker.state == "open":
            if breaker.open_until_utc is not None and now_utc < _ensure_utc(breaker.open_until_utc):
                raise TransportError(
                    f"circuit breaker open for {source_name}.{endpoint_name} until {breaker.open_until_utc.isoformat()}",
                    source_name=source_name,
                    endpoint_name=endpoint_name,
                    error_kind="circuit_open",
                )
            with self._probe_lock:
                if probe_key in self._half_open_in_flight:
                    raise TransportError(
                        f"half-open canary probe already in flight for {source_name}.{endpoint_name}",
                        source_name=source_name,
                        endpoint_name=endpoint_name,
                        error_kind="circuit_open",
                    )
                self._half_open_in_flight.add(probe_key)
            half_open_record = CircuitBreakerState(
                source_name=source_name,
                endpoint_name=endpoint_name,
                state="half_open",
                consecutive_failures=breaker.consecutive_failures,
                open_until_utc=breaker.open_until_utc,
                cooldown_until_utc=breaker.cooldown_until_utc,
                last_error=breaker.last_error,
                updated_at_utc=now_utc,
            )
            self._state_store.upsert_circuit_breaker(half_open_record)
            return True, half_open_record

        if breaker.state == "half_open":
            with self._probe_lock:
                if probe_key in self._half_open_in_flight:
                    raise TransportError(
                        f"half-open canary probe already in flight for {source_name}.{endpoint_name}",
                        source_name=source_name,
                        endpoint_name=endpoint_name,
                        error_kind="circuit_open",
                    )
                self._half_open_in_flight.add(probe_key)
            return True, breaker

        return False, breaker

    def _record_success(
        self,
        source_name: str,
        endpoint_name: str,
        breaker: CircuitBreakerState | None,
        now_utc: datetime,
    ) -> None:
        if breaker is None:
            return
        if (
            breaker.state != "closed"
            or breaker.consecutive_failures != 0
            or breaker.open_until_utc is not None
            or breaker.last_error is not None
        ):
            self._state_store.upsert_circuit_breaker(
                CircuitBreakerState(
                    source_name=source_name,
                    endpoint_name=endpoint_name,
                    state="closed",
                    consecutive_failures=0,
                    open_until_utc=None,
                    cooldown_until_utc=breaker.cooldown_until_utc,
                    last_error=None,
                    updated_at_utc=now_utc,
                )
            )

    def _record_transient_failure(
        self,
        source_name: str,
        endpoint_name: str,
        breaker: CircuitBreakerState | None,
        was_half_open: bool,
        error_message: str,
        now_utc: datetime,
    ) -> None:
        failures = (breaker.consecutive_failures if breaker is not None else 0) + 1
        threshold = self._catalog.effective_circuit_breaker_failure_threshold(source_name)
        cooldown_seconds = self._catalog.effective_circuit_breaker_cooldown_seconds(source_name)
        should_open = was_half_open or failures >= threshold
        new_state = "open" if should_open else "closed"
        open_until = now_utc + timedelta(seconds=cooldown_seconds) if should_open else None
        self._state_store.upsert_circuit_breaker(
            CircuitBreakerState(
                source_name=source_name,
                endpoint_name=endpoint_name,
                state=new_state,
                consecutive_failures=failures,
                open_until_utc=open_until,
                cooldown_until_utc=breaker.cooldown_until_utc if breaker is not None else None,
                last_error=error_message,
                updated_at_utc=now_utc,
            )
        )

    def _record_dlq(
        self,
        *,
        cycle_id: str | None,
        source_name: str,
        endpoint_name: str,
        request_url: str,
        captured_at_utc: datetime,
        error_kind: str,
        http_status: int | None,
        error_message: str,
        snippet_source: bytes | str,
    ) -> None:
        snippet = truncate_utf8_snippet(snippet_source, self._catalog.defaults.dlq_snippet_bytes)
        self._state_store.record_dlq(
            DlqWriteRecord(
                cycle_id=cycle_id,
                source_name=source_name,
                endpoint_name=endpoint_name,
                request_url=request_url,
                captured_at_utc=captured_at_utc,
                error_kind=error_kind,
                http_status=http_status,
                error_message=error_message,
                body_snippet=snippet,
            )
        )

    def request(
        self,
        source_name: str,
        endpoint_name: str,
        *,
        path_params: Mapping[str, str] | None = None,
        query_params: Mapping[str, str | int | bool | None] | None = None,
        json_body: object | None = None,
        request_key: str | None = None,
        url_override: str | None = None,
        cycle_id: str | None = None,
        extra_headers: Mapping[str, str] | None = None,
        expect_json: bool = True,
    ) -> HttpResponseRecord:
        """Execute one rate-limited HTTP request with retries, conditional GET, 403 cooldown, and circuit breaker."""
        source = self._catalog.get_source(source_name)
        if not source.enabled:
            raise TransportError(
                f"source {source_name!r} is disabled",
                source_name=source_name,
                endpoint_name=endpoint_name,
                error_kind="source_disabled",
            )
        if endpoint_name not in source.endpoints:
            raise KeyError(f"unknown endpoint {endpoint_name!r} for source {source_name!r}")

        endpoint = source.endpoints[endpoint_name]
        request_url = (
            url_override
            if url_override is not None
            else source.resolve_endpoint_url(endpoint_name, path_params=path_params, query_params=query_params)
        )
        effective_request_key = request_url if request_key is None else request_key
        now_utc = self._now_utc()
        was_half_open, breaker = self._begin_circuit_check(source_name, endpoint_name, now_utc)
        probe_key = (source_name, endpoint_name)

        try:
            method = endpoint.method
            headers: dict[str, str] = {
                "User-Agent": self._catalog.defaults.user_agent,
                "Accept-Encoding": "gzip",
            }
            headers.update(source.headers)
            if extra_headers:
                headers.update(extra_headers)

            previous_sha256: str | None = None
            validators: EndpointValidators | None = None
            if method == "GET":
                validators = self._state_store.get_endpoint_validators(
                    source_name, endpoint_name, effective_request_key
                )
                if validators is not None:
                    previous_sha256 = validators.last_payload_sha256
                    if validators.etag:
                        headers["If-None-Match"] = validators.etag
                    if validators.last_modified:
                        headers["If-Modified-Since"] = validators.last_modified

            body_bytes: bytes | None = None
            if json_body is not None:
                body_bytes = json.dumps(json_body, separators=(",", ":"), sort_keys=True).encode("utf-8")
                if not any(key.lower() == "content-type" for key in headers):
                    headers["Content-Type"] = "application/json"

            timeout_seconds = self._catalog.effective_timeout_seconds(source_name)
            max_retries = self._catalog.defaults.max_retries
            backoff_base = self._catalog.defaults.backoff_base_seconds
            backoff_max = self._catalog.defaults.backoff_max_seconds
            max_response_bytes = self._catalog.defaults.max_response_bytes
            dlq_snippet_bytes = self._catalog.defaults.dlq_snippet_bytes
            bucket = self._buckets[source_name]

            start_mono = self._clock()
            for attempt in range(max_retries + 1):
                bucket.acquire()
                req = urllib.request.Request(request_url, data=body_bytes, headers=headers, method=method)
                status = 0
                response_headers: Any = None
                raw_error_snippet = ""
                try:
                    with contextlib.closing(self._perform_open(req, timeout=timeout_seconds)) as response:
                        status = _get_status(response)
                        response_headers = getattr(response, "headers", None)
                        if status == 304:
                            return self._handle_not_modified(
                                source_name=source_name,
                                endpoint_name=endpoint_name,
                                request_url=request_url,
                                request_key=effective_request_key,
                                response_headers=response_headers,
                                validators=validators,
                                previous_sha256=previous_sha256,
                                breaker=breaker,
                                start_mono=start_mono,
                            )
                        if 200 <= status < 300:
                            encoding = _get_header(response_headers, "Content-Encoding") or ""
                            wire_bytes, payload_bytes = _read_bounded_stream(response, max_response_bytes, encoding)
                            return self._handle_success_payload(
                                source_name=source_name,
                                endpoint_name=endpoint_name,
                                request_url=request_url,
                                request_key=effective_request_key,
                                status=status,
                                response_headers=response_headers,
                                payload_bytes=payload_bytes,
                                wire_bytes=wire_bytes,
                                previous_sha256=previous_sha256,
                                expect_json=expect_json,
                                breaker=breaker,
                                cycle_id=cycle_id,
                                start_mono=start_mono,
                            )
                        encoding = _get_header(response_headers, "Content-Encoding") or ""
                        raw_error_snippet = _read_error_snippet(response, dlq_snippet_bytes, encoding)
                except urllib.error.HTTPError as http_error:
                    with contextlib.closing(http_error):
                        status = int(http_error.code)
                        response_headers = http_error.headers
                        if status == 304:
                            return self._handle_not_modified(
                                source_name=source_name,
                                endpoint_name=endpoint_name,
                                request_url=request_url,
                                request_key=effective_request_key,
                                response_headers=response_headers,
                                validators=validators,
                                previous_sha256=previous_sha256,
                                breaker=breaker,
                                start_mono=start_mono,
                            )
                        encoding = _get_header(response_headers, "Content-Encoding") or ""
                        raw_error_snippet = _read_error_snippet(http_error.fp, dlq_snippet_bytes, encoding)
                except _ResponseTooLarge as size_error:
                    fail_utc = self._now_utc()
                    msg = str(size_error)
                    self._record_dlq(
                        cycle_id=cycle_id,
                        source_name=source_name,
                        endpoint_name=endpoint_name,
                        request_url=request_url,
                        captured_at_utc=fail_utc,
                        error_kind="response_too_large",
                        http_status=status or None,
                        error_message=msg,
                        snippet_source="",
                    )
                    raise TransportError(
                        msg,
                        source_name=source_name,
                        endpoint_name=endpoint_name,
                        error_kind="response_too_large",
                        http_status=status or None,
                    ) from size_error
                except zlib.error as gzip_error:
                    fail_utc = self._now_utc()
                    msg = f"gzip decode failed: {gzip_error}"
                    self._record_dlq(
                        cycle_id=cycle_id,
                        source_name=source_name,
                        endpoint_name=endpoint_name,
                        request_url=request_url,
                        captured_at_utc=fail_utc,
                        error_kind="gzip_decode_error",
                        http_status=status or None,
                        error_message=msg,
                        snippet_source="",
                    )
                    self._record_transient_failure(source_name, endpoint_name, breaker, was_half_open, msg, fail_utc)
                    raise TransportError(
                        msg,
                        source_name=source_name,
                        endpoint_name=endpoint_name,
                        error_kind="gzip_decode_error",
                        http_status=status or None,
                    ) from gzip_error
                except (OSError, http.client.HTTPException) as net_error:
                    err_msg = str(net_error) or type(net_error).__name__
                    if attempt < max_retries:
                        delay = min(backoff_max, backoff_base * (2**attempt))
                        self._sleep_fn(delay)
                        continue
                    fail_utc = self._now_utc()
                    self._record_dlq(
                        cycle_id=cycle_id,
                        source_name=source_name,
                        endpoint_name=endpoint_name,
                        request_url=request_url,
                        captured_at_utc=fail_utc,
                        error_kind="network_error",
                        http_status=None,
                        error_message=err_msg,
                        snippet_source="",
                    )
                    self._record_transient_failure(
                        source_name, endpoint_name, breaker, was_half_open, err_msg, fail_utc
                    )
                    raise TransportError(
                        f"network error for {source_name}.{endpoint_name}: {err_msg}",
                        source_name=source_name,
                        endpoint_name=endpoint_name,
                        error_kind="network_error",
                        retryable=True,
                    ) from net_error

                if status == 403:
                    fail_utc = self._now_utc()
                    cooldown_seconds = self._catalog.effective_cloudflare_403_cooldown_seconds(source_name)
                    cooldown_until = fail_utc + timedelta(seconds=cooldown_seconds)
                    msg = f"HTTP 403 forbidden for {source_name}.{endpoint_name}; cooling down for {cooldown_seconds}s"
                    self._state_store.set_source_cooldown(
                        source_name,
                        endpoint_name,
                        cooldown_until,
                        msg,
                        fail_utc,
                    )
                    self._record_dlq(
                        cycle_id=cycle_id,
                        source_name=source_name,
                        endpoint_name=endpoint_name,
                        request_url=request_url,
                        captured_at_utc=fail_utc,
                        error_kind="cloudflare_403",
                        http_status=403,
                        error_message=msg,
                        snippet_source=raw_error_snippet,
                    )
                    raise TransportError(
                        msg,
                        source_name=source_name,
                        endpoint_name=endpoint_name,
                        error_kind="cloudflare_403",
                        http_status=403,
                        retryable=False,
                        cooldown_until_utc=cooldown_until,
                    )

                is_retryable_http = status == 429 or 500 <= status < 600
                if is_retryable_http and attempt < max_retries:
                    attempt_utc = self._now_utc()
                    if status == 429:
                        retry_after = parse_retry_after(
                            _get_header(response_headers, "Retry-After"),
                            now_utc=attempt_utc,
                            max_seconds=backoff_max,
                        )
                        delay = (
                            retry_after if retry_after is not None else min(backoff_max, backoff_base * (2**attempt))
                        )
                    else:
                        delay = min(backoff_max, backoff_base * (2**attempt))
                    self._sleep_fn(delay)
                    continue

                fail_utc = self._now_utc()
                if status == 429:
                    error_kind = "http_429"
                elif 500 <= status < 600:
                    error_kind = "http_server_error"
                else:
                    error_kind = "http_client_error"
                msg = f"HTTP {status} for {source_name}.{endpoint_name}"
                self._record_dlq(
                    cycle_id=cycle_id,
                    source_name=source_name,
                    endpoint_name=endpoint_name,
                    request_url=request_url,
                    captured_at_utc=fail_utc,
                    error_kind=error_kind,
                    http_status=status,
                    error_message=msg,
                    snippet_source=raw_error_snippet,
                )
                if is_retryable_http:
                    self._record_transient_failure(source_name, endpoint_name, breaker, was_half_open, msg, fail_utc)
                raise TransportError(
                    msg,
                    source_name=source_name,
                    endpoint_name=endpoint_name,
                    error_kind=error_kind,
                    http_status=status,
                    retryable=is_retryable_http,
                )

            raise AssertionError("unreachable")
        finally:
            if was_half_open:
                with self._probe_lock:
                    self._half_open_in_flight.discard(probe_key)

    def _handle_not_modified(
        self,
        *,
        source_name: str,
        endpoint_name: str,
        request_url: str,
        request_key: str,
        response_headers: Any,
        validators: EndpointValidators | None,
        previous_sha256: str | None,
        breaker: CircuitBreakerState | None,
        start_mono: float,
    ) -> HttpResponseRecord:
        now_utc = self._now_utc()
        self._record_success(source_name, endpoint_name, breaker, now_utc)
        etag = _get_header(response_headers, "ETag") or (validators.etag if validators is not None else None)
        last_modified = _get_header(response_headers, "Last-Modified") or (
            validators.last_modified if validators is not None else None
        )
        elapsed_ms = max(0, round((self._clock() - start_mono) * 1000))
        return HttpResponseRecord(
            source_name=source_name,
            endpoint_name=endpoint_name,
            request_url=request_url,
            request_key=request_key,
            http_status=304,
            not_modified=True,
            payload_bytes=b"",
            payload_sha256=previous_sha256,
            previous_sha256=previous_sha256,
            wire_bytes=0,
            raw_byte_length=0,
            elapsed_ms=elapsed_ms,
            etag=etag,
            last_modified=last_modified,
            captured_at_utc=now_utc,
        )

    def _handle_success_payload(
        self,
        *,
        source_name: str,
        endpoint_name: str,
        request_url: str,
        request_key: str,
        status: int,
        response_headers: Any,
        payload_bytes: bytes,
        wire_bytes: int,
        previous_sha256: str | None,
        expect_json: bool,
        breaker: CircuitBreakerState | None,
        cycle_id: str | None,
        start_mono: float,
    ) -> HttpResponseRecord:
        now_utc = self._now_utc()
        payload_sha256 = hashlib.sha256(payload_bytes).hexdigest()
        if expect_json:
            try:
                json.loads(payload_bytes)
            except (UnicodeDecodeError, json.JSONDecodeError) as json_error:
                msg = f"invalid JSON payload from {source_name}.{endpoint_name}: {json_error}"
                self._record_dlq(
                    cycle_id=cycle_id,
                    source_name=source_name,
                    endpoint_name=endpoint_name,
                    request_url=request_url,
                    captured_at_utc=now_utc,
                    error_kind="invalid_json",
                    http_status=status,
                    error_message=msg,
                    snippet_source=payload_bytes,
                )
                self._record_transient_failure(
                    source_name,
                    endpoint_name,
                    breaker,
                    breaker is not None and breaker.state == "half_open",
                    msg,
                    now_utc,
                )
                raise TransportError(
                    msg,
                    source_name=source_name,
                    endpoint_name=endpoint_name,
                    error_kind="invalid_json",
                    http_status=status,
                ) from json_error

        self._record_success(source_name, endpoint_name, breaker, now_utc)
        etag = _get_header(response_headers, "ETag")
        last_modified = _get_header(response_headers, "Last-Modified")
        if isinstance(self._state_store, InMemoryTransportStateStore):
            self._state_store.set_endpoint_validators(
                source_name,
                endpoint_name,
                request_key,
                EndpointValidators(etag=etag, last_modified=last_modified, last_payload_sha256=payload_sha256),
            )
        elapsed_ms = max(0, round((self._clock() - start_mono) * 1000))
        return HttpResponseRecord(
            source_name=source_name,
            endpoint_name=endpoint_name,
            request_url=request_url,
            request_key=request_key,
            http_status=status,
            not_modified=False,
            payload_bytes=payload_bytes,
            payload_sha256=payload_sha256,
            previous_sha256=previous_sha256,
            wire_bytes=wire_bytes,
            raw_byte_length=len(payload_bytes),
            elapsed_ms=elapsed_ms,
            etag=etag,
            last_modified=last_modified,
            captured_at_utc=now_utc,
        )
