"""Polymarket CLOB WebSocket streaming client and 5-second tick coalescer."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
import logging
import math
import time
import uuid
from collections import deque
from collections.abc import Awaitable, Callable, Mapping, Sequence
from collections.abc import Set as AbstractSet
from contextlib import AbstractContextManager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from operator import itemgetter
from typing import Any, Protocol, runtime_checkable

import websockets.asyncio.client
import websockets.exceptions

from nfl_lake.bronze.streams.config import WebSocketConfig, ensure_utc
from nfl_lake.bronze.streams.spool import StreamSpool
from nfl_lake.bronze.streams.transport import DlqWriteRecord, truncate_utf8_snippet
from nfl_lake.platform.store import LakeLocked, LakeStore, utc_now

logger = logging.getLogger("nfl_lake")

_COALESCED_EVENT_TYPES = frozenset({"book", "best_bid_ask", "price_change"})
_IMMEDIATE_EVENT_TYPES = frozenset({"market_resolved"})
_DROPPED_EVENT_TYPES = frozenset({"new_market"})
_BBO_EVENT_TYPES = frozenset({"best_bid_ask", "price_change"})
_MAX_WS_FRAME_BYTES = 4 * 1024 * 1024
_DLQ_SNIPPET_BYTES = 2048
_FLOAT_COMPARISON_EPS = 1e-12
_WS_RECOVERABLE_ERRORS = (
    OSError,
    TimeoutError,
    EOFError,
    RuntimeError,
    ValueError,
    websockets.exceptions.WebSocketException,
)


def _ensure_utc_fast(timestamp: datetime) -> datetime:
    return timestamp if timestamp.tzinfo is UTC else ensure_utc(timestamp)


def _format_utc_iso_micro(timestamp: datetime) -> str:
    return _ensure_utc_fast(timestamp).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _safe_unit_float(raw: object) -> float | None:
    t = type(raw)
    if t is float:
        return raw if math.isfinite(raw) and 0.0 <= raw <= 1.0 else None
    if t is int:
        val = float(raw)
        return val if 0.0 <= val <= 1.0 else None
    if t is str:
        try:
            value = float(raw)
        except ValueError:
            return None
        return value if math.isfinite(value) and 0.0 <= value <= 1.0 else None
    return None


def _level_price(level: object) -> float | None:
    if type(level) is dict or isinstance(level, Mapping):
        return _safe_unit_float(level.get("price"))
    if isinstance(level, (list, tuple)) and level:
        return _safe_unit_float(level[0])
    return None


def _extract_event_bbo(event: Mapping[str, Any]) -> tuple[float | None, float | None]:
    raw_bid = event.get("best_bid") if event.get("best_bid") is not None else event.get("bid")
    raw_ask = event.get("best_ask") if event.get("best_ask") is not None else event.get("ask")
    return _safe_unit_float(raw_bid), _safe_unit_float(raw_ask)


def _extract_event_spread(event: Mapping[str, Any]) -> float | None:
    bid, ask = _extract_event_bbo(event)
    if bid is not None and ask is not None and bid <= ask:
        return ask - bid
    bids = event.get("bids")
    asks = event.get("asks")
    if isinstance(bids, list) and isinstance(asks, list):
        best_bid: float | None = None
        for item in bids:
            if (p := _level_price(item)) is not None and (best_bid is None or p > best_bid):
                best_bid = p
        best_ask: float | None = None
        for item in asks:
            if (p := _level_price(item)) is not None and (best_ask is None or p < best_ask):
                best_ask = p
        if best_bid is not None and best_ask is not None and best_bid <= best_ask:
            return best_ask - best_bid
    return None


def _extract_event_probability(event: Mapping[str, Any]) -> float | None:
    bid, ask = _extract_event_bbo(event)
    if bid is not None and ask is not None and bid <= ask:
        return 0.5 * (bid + ask)
    bids = event.get("bids")
    asks = event.get("asks")
    if isinstance(bids, list) and isinstance(asks, list):
        best_bid: float | None = None
        for item in bids:
            if (p := _level_price(item)) is not None and (best_bid is None or p > best_bid):
                best_bid = p
        best_ask: float | None = None
        for item in asks:
            if (p := _level_price(item)) is not None and (best_ask is None or p < best_ask):
                best_ask = p
        if best_bid is not None and best_ask is not None and best_bid <= best_ask:
            return 0.5 * (best_bid + best_ask)
    if (prob := _safe_unit_float(event.get("price"))) is not None:
        return prob
    return _safe_unit_float(event.get("last_trade_price"))


def _resolved_asset_ids(event: Mapping[str, Any]) -> tuple[str, ...]:
    seen: set[str] = set()
    out: list[str] = []
    raw_list = event.get("assets_ids") if event.get("assets_ids") is not None else event.get("asset_ids")
    if isinstance(raw_list, str):
        try:
            parsed = json.loads(raw_list)
            raw_list = parsed if isinstance(parsed, list) else ()
        except json.JSONDecodeError:
            raw_list = ()
    items: list[object] = [event.get("asset_id"), event.get("winning_asset_id")]
    if isinstance(raw_list, Sequence) and not isinstance(raw_list, (str, bytes)):
        items.extend(raw_list)
    for raw in items:
        if raw is not None and (aid := str(raw).strip()) and aid not in seen:
            seen.add(aid)
            out.append(aid)
    return tuple(out)


async def wait_interruptible(sleep_fn: Callable[[float], Awaitable[Any]], delay: float, *events: asyncio.Event) -> None:
    """Sleep up to `delay` seconds unless any `events` are set first."""
    if delay <= 0.0:
        await asyncio.sleep(0)
        return
    if any(ev.is_set() for ev in events):
        return
    sleep_task = asyncio.create_task(sleep_fn(delay))
    wait_tasks = [asyncio.create_task(ev.wait()) for ev in events]
    all_tasks = [sleep_task, *wait_tasks]
    try:
        await asyncio.wait(all_tasks, return_when=asyncio.FIRST_COMPLETED)
    finally:
        for task in all_tasks:
            if not task.done():
                task.cancel()
        for task in all_tasks:
            with contextlib.suppress(asyncio.CancelledError):
                await task


@dataclass(frozen=True, slots=True)
class CoalescedBatch:
    """Micro-batch of coalesced and discrete Polymarket WebSocket events ready for Bronze spooling."""

    flushed_at_utc: datetime
    payload_bytes: bytes
    item_count: int
    max_probability_delta: float
    events: tuple[dict[str, Any], ...]


class TickCoalescer:
    """Pure, zero-I/O 5-second micro-batcher and probability-jump trigger for Polymarket WS events."""

    def __init__(
        self,
        flush_interval_seconds: float = 5.0,
        immediate_flush_probability_delta: float = 0.05,
        max_events: int = 2000,
        clock: Callable[[], float] = time.monotonic,
        utc_clock: Callable[[], datetime] = utc_now,
        on_probability_delta: Callable[[str, float], None] | None = None,
        *,
        immediate_flush_max_spread: float = 0.10,
        immediate_flush_cooldown_seconds: float = 1.0,
        allowed_asset_ids: AbstractSet[str] | None = None,
    ) -> None:
        if flush_interval_seconds <= 0:
            raise ValueError("flush_interval_seconds must be > 0")
        if immediate_flush_probability_delta < 0:
            raise ValueError("immediate_flush_probability_delta must be >= 0")
        if immediate_flush_max_spread < 0:
            raise ValueError("immediate_flush_max_spread must be >= 0")
        if immediate_flush_cooldown_seconds < 0:
            raise ValueError("immediate_flush_cooldown_seconds must be >= 0")
        if max_events < 1:
            raise ValueError("max_events must be >= 1")
        self._flush_interval_seconds = float(flush_interval_seconds)
        self._immediate_flush_probability_delta = float(immediate_flush_probability_delta)
        self._immediate_flush_max_spread = float(immediate_flush_max_spread)
        self._immediate_flush_cooldown_seconds = float(immediate_flush_cooldown_seconds)
        self._max_events = int(max_events)
        self._clock = clock
        self._utc_clock = utc_clock
        self._on_probability_delta = on_probability_delta
        self._allowed_asset_ids: frozenset[str] | None = (
            frozenset(allowed_asset_ids) if allowed_asset_ids is not None else None
        )

        self._coalesced: dict[tuple[str, str], tuple[int, datetime, dict[str, Any]]] = {}
        self._discrete: list[tuple[int, datetime, dict[str, Any]]] = []
        self._seq = 0
        self._window_start: float | None = None
        self._last_emitted_probability: dict[str, float] = {}
        self._window_initial_probability: dict[str, float] = {}
        self._pending_probabilities: dict[str, float] = {}
        self._last_bbo: dict[str, tuple[float | None, float | None]] = {}
        self._last_flush_mono: dict[str, float] = {}
        self._pending_asset_ids: set[str] = set()
        self._max_probability_delta = 0.0
        self._cached_iso: tuple[datetime, str] | None = None

    def set_allowed_asset_ids(self, asset_ids: AbstractSet[str] | None) -> None:
        """Update the allowed asset-ID filter and prune tracking state for unsubscribed tokens."""
        allowed = frozenset(asset_ids) if asset_ids is not None else None
        self._allowed_asset_ids = allowed
        if allowed is not None:
            for cache in (
                self._last_emitted_probability,
                self._window_initial_probability,
                self._pending_probabilities,
                self._last_bbo,
                self._last_flush_mono,
            ):
                for key in tuple(cache):
                    if key not in allowed:
                        del cache[key]

    @property
    def pending_count(self) -> int:
        return len(self._coalesced) + len(self._discrete)

    def last_emitted_probability(self, asset_id: str) -> float | None:
        return self._last_emitted_probability.get(asset_id)

    def seconds_until_due(self) -> float | None:
        if self.pending_count == 0 or self._window_start is None:
            return None
        return max(0.0, self._flush_interval_seconds - (self._clock() - self._window_start))

    def _format_cached_iso(self, dt: datetime) -> str:
        cached = self._cached_iso
        if cached is not None and cached[0] == dt:
            return cached[1]
        iso = _format_utc_iso_micro(dt)
        self._cached_iso = (dt, iso)
        return iso

    def _is_asset_allowed(self, event: Mapping[str, Any], event_type: str) -> bool:
        allowed = self._allowed_asset_ids
        if allowed is None:
            return True
        if event_type == "market_resolved":
            return any(aid in allowed for aid in _resolved_asset_ids(event))
        asset_id = str(event.get("asset_id") or "").strip()
        return bool(asset_id and asset_id in allowed)

    def _buffer_item(self, item: dict[str, Any], received_dt: datetime) -> bool:
        event_type = str(item.get("event_type") or item.get("type") or "").strip().lower()
        if event_type in _DROPPED_EVENT_TYPES:
            return False
        asset_id = str(item.get("asset_id") or item.get("winning_asset_id") or item.get("market") or "").strip()
        if event_type in _BBO_EVENT_TYPES:
            bbo = _extract_event_bbo(item)
            if bbo != (None, None):
                if asset_id and self._last_bbo.get(asset_id) == bbo:
                    return False
                if asset_id:
                    self._last_bbo[asset_id] = bbo

        if self._window_start is None:
            self._window_start = self._clock()
        self._seq += 1
        entry = (self._seq, received_dt, item)
        if event_type in _COALESCED_EVENT_TYPES:
            self._coalesced[(asset_id, event_type)] = entry
        else:
            self._discrete.append(entry)

        if asset_id:
            self._pending_asset_ids.add(asset_id)
        if event_type == "market_resolved":
            self._pending_asset_ids.update(_resolved_asset_ids(item))

        immediate_flush = event_type in _IMMEDIATE_EVENT_TYPES
        if asset_id and (new_mid := _extract_event_probability(item)) is not None:
            prev_mid = self._last_emitted_probability.get(asset_id)
            if prev_mid is None:
                prev_mid = self._window_initial_probability.get(asset_id)
            if prev_mid is not None:
                delta = abs(new_mid - prev_mid)
                self._max_probability_delta = max(self._max_probability_delta, delta)
                if self._on_probability_delta is not None:
                    self._on_probability_delta(asset_id, delta)
                if delta + _FLOAT_COMPARISON_EPS >= self._immediate_flush_probability_delta:
                    spread = _extract_event_spread(item)
                    last_flush = self._last_flush_mono.get(asset_id)
                    now_mono = self._clock()
                    cooldown_ok = (
                        last_flush is None
                        or (now_mono - last_flush) + _FLOAT_COMPARISON_EPS >= self._immediate_flush_cooldown_seconds
                    )
                    if (
                        spread is not None
                        and spread <= self._immediate_flush_max_spread + _FLOAT_COMPARISON_EPS
                        and cooldown_ok
                    ):
                        immediate_flush = True
            else:
                self._window_initial_probability[asset_id] = new_mid
            self._pending_probabilities[asset_id] = new_mid

        return immediate_flush or self.pending_count >= self._max_events

    def ingest(self, event: Mapping[str, Any]) -> CoalescedBatch | None:
        """Filter, unpack, deduplicate BBOs, and buffer `event`; flush on lifecycle, meaningful move, or cap."""
        event_type = str(event.get("event_type") or event.get("type") or "").strip().lower()
        if event_type in _DROPPED_EVENT_TYPES:
            return None
        received_dt = self._utc_clock()
        raw_changes = event.get("price_changes")
        if isinstance(raw_changes, list):
            if not raw_changes:
                return None
            base = {key: value for key, value in event.items() if key != "price_changes"}
            base.setdefault("event_type", "price_change")
            immediate_flush = False
            allowed = self._allowed_asset_ids
            for change in raw_changes:
                if not isinstance(change, Mapping):
                    continue
                if allowed is not None:
                    change_aid = str(change.get("asset_id") or "").strip()
                    if not change_aid or change_aid not in allowed:
                        continue
                if self._buffer_item({**base, **change}, received_dt):
                    immediate_flush = True
            return self.flush() if immediate_flush else None
        if not self._is_asset_allowed(event, event_type):
            return None
        return self.flush() if self._buffer_item(dict(event), received_dt) else None

    def flush_due(self) -> CoalescedBatch | None:
        """Flush buffered events if non-empty and the flush interval has elapsed."""
        if self.pending_count == 0 or self._window_start is None:
            return None
        if (self._clock() - self._window_start) >= self._flush_interval_seconds:
            return self.flush()
        return None

    def flush(self) -> CoalescedBatch | None:
        """Drain all buffered events into a canonical JSON `CoalescedBatch` and update emitted probabilities."""
        if self.pending_count == 0:
            return None

        ordered = sorted((*self._coalesced.values(), *self._discrete), key=itemgetter(0))
        events: list[dict[str, Any]] = []
        format_iso = self._format_cached_iso
        for _, dt, item in ordered:
            item["received_at_utc"] = format_iso(dt)
            events.append(item)
        max_delta = self._max_probability_delta
        flush_mono = self._clock()
        for aid in self._pending_asset_ids:
            self._last_flush_mono[aid] = flush_mono

        self._coalesced.clear()
        self._discrete.clear()
        self._window_start = None
        self._max_probability_delta = 0.0
        self._last_emitted_probability.update(self._pending_probabilities)
        self._pending_probabilities.clear()
        self._window_initial_probability.clear()
        self._pending_asset_ids.clear()

        flushed_at = _ensure_utc_fast(self._utc_clock())
        envelope = {
            "schema_version": 1,
            "source": "polymarket",
            "flushed_at_utc": format_iso(flushed_at),
            "events": events,
        }
        payload_bytes = json.dumps(envelope, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        return CoalescedBatch(
            flushed_at_utc=flushed_at,
            payload_bytes=payload_bytes,
            item_count=len(events),
            max_probability_delta=max_delta,
            events=tuple(events),
        )


@runtime_checkable
class WebSocketFeed(Protocol):
    """Async market stream feed contract ready for multiple WebSocket venues."""

    async def run(self, stop_event: asyncio.Event) -> None: ...


@dataclass(slots=True)
class _ChunkSlot:
    slot_id: int
    assigned_tokens: list[str]
    stop_event: asyncio.Event = field(default_factory=asyncio.Event)
    reconnect_event: asyncio.Event = field(default_factory=asyncio.Event)
    send_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    connected: bool = False
    websocket: Any = None
    task: asyncio.Task[None] | None = None


def _normalize_token_ids(raw_tokens: Sequence[str]) -> tuple[str, ...]:
    seen: set[str] = set()
    ordered: list[str] = []
    for raw in raw_tokens:
        token = str(raw).strip()
        if token and token not in seen:
            seen.add(token)
            ordered.append(token)
    return tuple(ordered)


class PolymarketClobWebSocketFeed:
    """Multi-connection Polymarket CLOB market WebSocket client feeding `TickCoalescer` and `StreamSpool`."""

    def __init__(
        self,
        lake: LakeStore,
        spool: StreamSpool,
        config: WebSocketConfig,
        token_ids_provider: Callable[[], Sequence[str]],
        acquire_source_lock: Callable[[], AbstractContextManager[Any]] | None = None,
        connect_fn: Callable[..., Any] | None = None,
        clock: Callable[[], float] = time.monotonic,
        utc_clock: Callable[[], datetime] = utc_now,
        sleep_fn: Callable[[float], Awaitable[Any]] = asyncio.sleep,
        on_probability_delta: Callable[[str, float], None] | None = None,
        subscription_refresh_seconds: float = 300.0,
        cycle_id_prefix: str = "ws_market",
        max_events: int = 2000,
    ) -> None:
        self._lake = lake
        self._spool = spool
        self._config = config
        self._token_ids_provider = token_ids_provider
        self._acquire_source_lock = (
            acquire_source_lock if acquire_source_lock is not None else (lambda: lake.acquire_lock("polymarket"))
        )
        self._connect_fn = connect_fn if connect_fn is not None else websockets.asyncio.client.connect
        self._clock = clock
        self._utc_clock = utc_clock
        self._sleep_fn = sleep_fn
        self._subscription_refresh_seconds = float(subscription_refresh_seconds)
        self._cycle_id_prefix = cycle_id_prefix

        self._coalescer = TickCoalescer(
            flush_interval_seconds=config.flush_interval_seconds,
            immediate_flush_probability_delta=config.immediate_flush_probability_delta,
            max_events=max_events,
            clock=clock,
            utc_clock=utc_clock,
            on_probability_delta=on_probability_delta,
            allowed_asset_ids=frozenset(),
        )
        self._slots: dict[int, _ChunkSlot] = {}
        self._next_slot_id = 0
        self._wake_event: asyncio.Event | None = None
        self._shutdown_event: asyncio.Event | None = None
        self._pending_batches: deque[CoalescedBatch] = deque()
        self._active_worker_futures: set[asyncio.Future[Any]] = set()
        self._flush_lock: asyncio.Lock | None = None
        self._last_frame_utc: datetime | None = None
        self._batches_written = 0
        self._last_error: str | None = None
        self._cycle_id = f"{cycle_id_prefix}_{uuid.uuid4().hex[:12]}"

    @property
    def is_connected(self) -> bool:
        return any(slot.connected for slot in self._slots.values())

    @property
    def last_frame_utc(self) -> datetime | None:
        return self._last_frame_utc

    @property
    def batches_written(self) -> int:
        return self._batches_written

    @property
    def last_error(self) -> str | None:
        return self._last_error

    @property
    def active_token_ids(self) -> tuple[str, ...]:
        return tuple(token for slot in self._slots.values() for token in slot.assigned_tokens)

    @property
    def active_connection_count(self) -> int:
        return sum(1 for slot in self._slots.values() if slot.connected)

    def request_reconnect(self) -> None:
        """Trigger immediate socket close, backoff reset, and reconnect across active chunk connections."""
        if self._wake_event is not None:
            self._wake_event.set()
        for slot in self._slots.values():
            slot.reconnect_event.set()

    def _write_batch_sync(self, batch: CoalescedBatch) -> None:
        batch_seq = self._batches_written + 1
        with self._acquire_source_lock():
            self._spool.record_capture_batch(
                cycle_id=self._cycle_id,
                source_name="polymarket",
                endpoint_name="ws_market",
                job_name="stream",
                request_url=self._config.url,
                request_key=f"ws_market:{batch_seq}",
                captured_at_utc=batch.flushed_at_utc,
                http_status=200,
                not_modified=False,
                payload_bytes=batch.payload_bytes,
                item_count=batch.item_count,
                persist_endpoint_state=False,
                schema_scope_key="ws_market",
            )

    def _write_dlq_sync(self, error_kind: str, error_message: str, body: bytes | str) -> None:
        record = DlqWriteRecord(
            cycle_id=self._cycle_id,
            source_name="polymarket",
            endpoint_name="ws_market",
            request_url=self._config.url,
            captured_at_utc=_ensure_utc_fast(self._utc_clock()),
            error_kind=error_kind,
            http_status=None,
            error_message=error_message,
            body_snippet=truncate_utf8_snippet(body, _DLQ_SNIPPET_BYTES),
        )
        with self._acquire_source_lock():
            self._spool.record_dlq(record)

    async def _await_active_workers(self) -> None:
        while self._active_worker_futures:
            pending = tuple(self._active_worker_futures)
            results = await asyncio.gather(*pending, return_exceptions=True)
            for res in results:
                if isinstance(res, Exception) and not isinstance(res, asyncio.CancelledError):
                    logger.warning("polymarket ws_market worker error during drain: %s", res)

    async def _record_dlq(self, error_kind: str, error_message: str, body: bytes | str) -> None:
        future = asyncio.ensure_future(asyncio.to_thread(self._write_dlq_sync, error_kind, error_message, body))
        self._active_worker_futures.add(future)
        future.add_done_callback(self._active_worker_futures.discard)
        try:
            await asyncio.shield(future)
        except LakeLocked as exc:
            self._last_error = str(exc)
            logger.warning("polymarket ws_market DLQ skipped while locked: %s", exc)

    async def _drain_loop_locked(self) -> None:
        assert self._flush_lock is not None
        async with self._flush_lock:
            while self._pending_batches:
                batch = self._pending_batches[0]
                try:
                    await asyncio.to_thread(self._write_batch_sync, batch)
                except LakeLocked as exc:
                    self._last_error = str(exc)
                    logger.warning("polymarket ws_market flush deferred while locked: %s", exc)
                    return
                self._pending_batches.popleft()
                self._batches_written += 1
                self._last_error = None

    async def _drain_pending_batches(self) -> None:
        task = asyncio.create_task(self._drain_loop_locked())
        self._active_worker_futures.add(task)
        task.add_done_callback(self._active_worker_futures.discard)
        await asyncio.shield(task)

    async def _persist_batch(self, batch: CoalescedBatch) -> None:
        self._pending_batches.append(batch)
        await self._drain_pending_batches()

    async def _handle_frame(self, raw_frame: str | bytes) -> None:
        if isinstance(raw_frame, bytes):
            try:
                text = raw_frame.decode("utf-8")
            except UnicodeDecodeError as exc:
                await self._record_dlq("utf8_decode_error", str(exc), raw_frame)
                return
        elif isinstance(raw_frame, str):
            text = raw_frame
        else:
            await self._record_dlq(
                "invalid_ws_frame", f"expected str or bytes frame, got {type(raw_frame).__name__}", repr(raw_frame)
            )
            return

        stripped = text.strip()
        if not stripped or stripped == "PONG":
            return

        try:
            parsed = json.loads(stripped)
        except json.JSONDecodeError as exc:
            await self._record_dlq("json_decode_error", str(exc), stripped)
            return

        if isinstance(parsed, Mapping):
            events: Sequence[Mapping[str, Any]] = (parsed,)
        elif isinstance(parsed, list) and all(isinstance(item, Mapping) for item in parsed):
            events = parsed
        else:
            msg = (
                "expected list of JSON objects"
                if isinstance(parsed, list)
                else f"expected JSON object or list, got {type(parsed).__name__}"
            )
            await self._record_dlq("invalid_ws_payload", msg, stripped)
            return

        for event in events:
            if (batch := self._coalescer.ingest(event)) is not None:
                await self._persist_batch(batch)

    async def _send_json(self, slot: _ChunkSlot, payload: Mapping[str, Any]) -> None:
        if (ws := slot.websocket) is None:
            return
        encoded = json.dumps(payload, separators=(",", ":"))
        async with slot.send_lock:
            if slot.websocket is ws:
                await ws.send(encoded)

    def _stop_requested(self, stop_event: asyncio.Event, slot: _ChunkSlot | None = None) -> bool:
        if stop_event.is_set():
            return True
        if self._shutdown_event is not None and self._shutdown_event.is_set():
            return True
        return slot is not None and slot.stop_event.is_set()

    def _stop_events(self, stop_event: asyncio.Event, *extra: asyncio.Event) -> tuple[asyncio.Event, ...]:
        if self._shutdown_event is not None:
            return (stop_event, self._shutdown_event, *extra)
        return (stop_event, *extra)

    async def _ping_loop(
        self, slot: _ChunkSlot, ws: Any, stop_event: asyncio.Event, session_done: asyncio.Event
    ) -> None:
        while not self._stop_requested(stop_event, slot) and not session_done.is_set():
            await wait_interruptible(
                self._sleep_fn,
                self._config.ping_interval_seconds,
                *self._stop_events(stop_event, slot.stop_event, slot.reconnect_event, session_done),
            )
            if self._stop_requested(stop_event, slot) or slot.reconnect_event.is_set() or session_done.is_set():
                return
            async with slot.send_lock:
                if slot.websocket is ws:
                    await ws.send("PING")

    async def _recv_next(
        self,
        ws: Any,
        stop_event: asyncio.Event,
        slot: _ChunkSlot,
    ) -> tuple[bool, str | bytes | None]:
        recv_task = asyncio.create_task(ws.recv())
        signal_tasks = [
            asyncio.create_task(ev.wait())
            for ev in self._stop_events(stop_event, slot.stop_event, slot.reconnect_event)
        ]
        all_tasks = [recv_task, *signal_tasks]
        try:
            done, _ = await asyncio.wait(all_tasks, return_when=asyncio.FIRST_COMPLETED)
            if recv_task in done:
                return True, recv_task.result()
            return False, None
        finally:
            for task in all_tasks:
                if not task.done():
                    task.cancel()
            for task in all_tasks:
                with contextlib.suppress(asyncio.CancelledError):
                    await task

    async def _run_ws_session(self, slot: _ChunkSlot, ws: Any, stop_event: asyncio.Event) -> bool:
        received_healthy_frame = False
        session_done = asyncio.Event()
        slot.websocket = ws
        slot.connected = True
        ping_task: asyncio.Task[None] | None = None
        try:
            subscribe_payload = {
                "assets_ids": list(slot.assigned_tokens),
                "type": "market",
                "custom_feature_enabled": self._config.custom_feature_enabled,
            }
            await self._send_json(slot, subscribe_payload)
            ping_task = asyncio.create_task(self._ping_loop(slot, ws, stop_event, session_done))
            while not self._stop_requested(stop_event, slot) and not slot.reconnect_event.is_set():
                if ping_task.done() and not ping_task.cancelled():
                    exc = ping_task.exception()
                    if exc is not None:
                        raise exc
                got_frame, raw_frame = await self._recv_next(ws, stop_event, slot)
                if not got_frame:
                    break
                if raw_frame is None:
                    break
                self._last_frame_utc = ensure_utc(self._utc_clock())
                self._last_error = None
                received_healthy_frame = True
                await self._handle_frame(raw_frame)
        finally:
            session_done.set()
            slot.connected = False
            slot.websocket = None
            if ping_task is not None:
                if not ping_task.done():
                    ping_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await ping_task
            with contextlib.suppress(Exception):
                await ws.close()
        return received_healthy_frame

    async def _run_chunk_worker(self, slot: _ChunkSlot, stop_event: asyncio.Event) -> None:
        attempt = 0
        while not self._stop_requested(stop_event, slot):
            if not slot.assigned_tokens:
                return
            if slot.reconnect_event.is_set():
                slot.reconnect_event.clear()
                attempt = 0

            received_healthy_frame = False
            try:
                conn_or_cm = self._connect_fn(self._config.url, max_size=_MAX_WS_FRAME_BYTES)
                if hasattr(conn_or_cm, "__aenter__"):
                    async with conn_or_cm as ws:
                        received_healthy_frame = await self._run_ws_session(slot, ws, stop_event)
                elif inspect.isawaitable(conn_or_cm):
                    ws = await conn_or_cm
                    try:
                        received_healthy_frame = await self._run_ws_session(slot, ws, stop_event)
                    finally:
                        with contextlib.suppress(Exception):
                            await ws.close()
                else:
                    received_healthy_frame = await self._run_ws_session(slot, conn_or_cm, stop_event)
            except asyncio.CancelledError:
                raise
            except _WS_RECOVERABLE_ERRORS as exc:
                self._last_error = f"{type(exc).__name__}: {exc}"
                logger.warning("polymarket ws_market slot %d error: %s", slot.slot_id, self._last_error)

            if self._stop_requested(stop_event, slot):
                return
            if slot.reconnect_event.is_set():
                slot.reconnect_event.clear()
                attempt = 0
                continue
            if received_healthy_frame:
                attempt = 0

            delay = min(self._config.reconnect_max_seconds, self._config.reconnect_base_seconds * (2**attempt))
            attempt += 1
            await wait_interruptible(
                self._sleep_fn, delay, *self._stop_events(stop_event, slot.stop_event, slot.reconnect_event)
            )

    async def _flush_loop(self, stop_event: asyncio.Event) -> None:
        while not self._stop_requested(stop_event):
            if self._pending_batches:
                await self._drain_pending_batches()
            if (batch := self._coalescer.flush_due()) is not None:
                await self._persist_batch(batch)
            if self._pending_batches:
                wait_seconds = min(1.0, self._config.flush_interval_seconds)
            else:
                due_in = self._coalescer.seconds_until_due()
                wait_seconds = self._config.flush_interval_seconds if due_in is None else max(0.01, due_in)
            await wait_interruptible(self._sleep_fn, wait_seconds, *self._stop_events(stop_event))

    async def _stop_slots(self, slots_to_stop: Sequence[_ChunkSlot]) -> None:
        for slot in slots_to_stop:
            slot.stop_event.set()
        for slot in slots_to_stop:
            if slot.task is not None:
                with contextlib.suppress(asyncio.CancelledError):
                    await slot.task
            self._slots.pop(slot.slot_id, None)

    async def _reconcile_subscriptions(self, desired_tokens: tuple[str, ...], stop_event: asyncio.Event) -> None:
        if not desired_tokens:
            self._coalescer.set_allowed_asset_ids(frozenset())
            if self._slots:
                await self._stop_slots(tuple(self._slots.values()))
            return

        desired_set = frozenset(desired_tokens)
        self._coalescer.set_allowed_asset_ids(desired_set)
        already_assigned: set[str] = set()
        kept_by_slot: dict[int, list[str]] = {}
        removed_by_slot: dict[int, list[str]] = {}
        for slot_id, slot in self._slots.items():
            kept = [token for token in slot.assigned_tokens if token in desired_set]
            removed = [token for token in slot.assigned_tokens if token not in desired_set]
            kept_by_slot[slot_id] = kept
            removed_by_slot[slot_id] = removed
            already_assigned.update(kept)

        new_tokens = [token for token in desired_tokens if token not in already_assigned]
        max_per_conn = self._config.max_subscriptions_per_conn
        slots_to_close: list[_ChunkSlot] = []

        for slot_id, slot in list(self._slots.items()):
            kept = kept_by_slot[slot_id]
            removed = removed_by_slot[slot_id]
            capacity = max(0, max_per_conn - len(kept))
            added = new_tokens[:capacity]
            new_tokens = new_tokens[capacity:]
            updated = kept + added
            if not updated:
                slots_to_close.append(slot)
                continue
            slot.assigned_tokens = updated
            if slot.connected and slot.websocket is not None:
                with contextlib.suppress(Exception):
                    if removed:
                        await self._send_json(slot, {"assets_ids": removed, "operation": "unsubscribe"})
                    if added:
                        await self._send_json(slot, {"assets_ids": added, "operation": "subscribe"})

        if slots_to_close:
            await self._stop_slots(slots_to_close)

        for start in range(0, len(new_tokens), max_per_conn):
            chunk = new_tokens[start : start + max_per_conn]
            slot_id = self._next_slot_id
            self._next_slot_id += 1
            slot = _ChunkSlot(slot_id=slot_id, assigned_tokens=list(chunk))
            self._slots[slot_id] = slot
            slot.task = asyncio.create_task(self._run_chunk_worker(slot, stop_event))

    async def run(self, stop_event: asyncio.Event) -> None:
        """Run WebSocket chunk workers, subscription refresh, and coalesced Bronze spool flushing until `stop_event`."""
        self._cycle_id = f"{self._cycle_id_prefix}_{uuid.uuid4().hex[:12]}"
        self._wake_event = asyncio.Event()
        self._shutdown_event = asyncio.Event()
        self._flush_lock = asyncio.Lock()
        flush_task = asyncio.create_task(self._flush_loop(stop_event))
        try:
            while not stop_event.is_set():
                desired_tokens = _normalize_token_ids(self._token_ids_provider())
                await self._reconcile_subscriptions(desired_tokens, stop_event)
                wait_seconds = (
                    self._subscription_refresh_seconds
                    if desired_tokens
                    else min(self._subscription_refresh_seconds, 5.0)
                )
                await wait_interruptible(self._sleep_fn, wait_seconds, stop_event, self._wake_event)
                if self._wake_event.is_set():
                    self._wake_event.clear()
        finally:
            self._shutdown_event.set()
            with contextlib.suppress(asyncio.CancelledError):
                await flush_task
            await self._stop_slots(tuple(self._slots.values()))
            await self._await_active_workers()
            if (tail_batch := self._coalescer.flush()) is not None:
                self._pending_batches.append(tail_batch)
            if self._pending_batches:
                await self._drain_pending_batches()
            await self._await_active_workers()
            self._wake_event = None
            self._shutdown_event = None
