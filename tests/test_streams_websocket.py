"""Offline unit tests for Polymarket `TickCoalescer` and `PolymarketClobWebSocketFeed`."""

from __future__ import annotations

import asyncio
import contextlib
import json
import threading
from collections import deque
from collections.abc import Iterator, Sequence
from compression import zstd
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from nfl_lake.bronze.streams.config import WebSocketConfig
from nfl_lake.bronze.streams.spool import StreamSpool
from nfl_lake.bronze.streams.websocket import (
    CoalescedBatch,
    PolymarketClobWebSocketFeed,
    TickCoalescer,
)
from nfl_lake.platform.store import LakeStore


class StepClock:
    """Deterministic monotonic and UTC clock for offline async WebSocket tests."""

    def __init__(self, start_utc: datetime | None = None) -> None:
        self.mono = 100.0
        self.now = start_utc or datetime(2026, 12, 12, 18, 0, 0, tzinfo=UTC)
        self.sleep_calls: list[float] = []

    def monotonic(self) -> float:
        return self.mono

    def utc_now(self) -> datetime:
        return self.now

    def advance(self, seconds: float) -> None:
        self.mono += seconds
        self.now += timedelta(seconds=seconds)

    async def sleep(self, seconds: float) -> None:
        self.sleep_calls.append(seconds)
        self.advance(seconds)
        await asyncio.sleep(0)


class FakeWebSocket:
    """In-memory async WebSocket test double with queue-backed inbound frames."""

    def __init__(self, initial_frames: Sequence[str | bytes] = (), *, auto_close: bool = False) -> None:
        self.sent_messages: list[str] = []
        self.closed = False
        self.incoming: deque[str | bytes | BaseException] = deque(initial_frames)
        self.auto_close = auto_close
        self.notify = asyncio.Event()
        if initial_frames or auto_close:
            self.notify.set()

    def push_frame(self, frame: str | bytes) -> None:
        self.incoming.append(frame)
        self.notify.set()

    def push_error(self, exc: BaseException) -> None:
        self.incoming.append(exc)
        self.notify.set()

    async def send(self, message: str) -> None:
        if self.closed:
            raise ConnectionError("socket closed")
        self.sent_messages.append(message)

    async def recv(self) -> str | bytes:
        while not self.incoming:
            if self.closed or self.auto_close:
                raise ConnectionError("socket closed")
            self.notify.clear()
            await self.notify.wait()
        item = self.incoming.popleft()
        if isinstance(item, BaseException):
            raise item
        return item

    async def close(self) -> None:
        self.closed = True
        self.notify.set()

    def decoded_sent_json(self) -> list[dict[str, Any]]:
        decoded: list[dict[str, Any]] = []
        for msg in self.sent_messages:
            if msg == "PING":
                continue
            decoded.append(json.loads(msg))
        return decoded


class FakeConnectionContext:
    """Async context manager wrapper around `FakeWebSocket`."""

    def __init__(self, ws: FakeWebSocket) -> None:
        self.ws = ws

    async def __aenter__(self) -> FakeWebSocket:
        return self.ws

    async def __aexit__(self, *_: object) -> None:
        await self.ws.close()


def _make_ws_config(**overrides: Any) -> WebSocketConfig:
    defaults: dict[str, Any] = {
        "url": "wss://ws-subscriptions-clob.polymarket.com/ws/market",
        "ping_interval_seconds": 10.0,
        "flush_interval_seconds": 5.0,
        "immediate_flush_probability_delta": 0.01,
        "reconnect_base_seconds": 1.0,
        "reconnect_max_seconds": 60.0,
        "max_subscriptions_per_conn": 500,
        "custom_feature_enabled": True,
    }
    defaults.update(overrides)
    return WebSocketConfig(**defaults)


def test_tick_coalescer_coalesces_latest_and_tags_received_at_utc() -> None:
    clock = StepClock()
    coalescer = TickCoalescer(clock=clock.monotonic, utc_clock=clock.utc_now)

    assert (
        coalescer.ingest(
            {
                "event_type": "book",
                "asset_id": "tok1",
                "bids": [{"price": "0.49", "size": "10"}],
                "asks": [{"price": "0.51", "size": "10"}],
                "seq": 1,
            }
        )
        is None
    )
    clock.advance(1.0)
    assert (
        coalescer.ingest(
            {
                "event_type": "book",
                "asset_id": "tok1",
                "bids": [{"price": "0.495", "size": "20"}],
                "asks": [{"price": "0.51", "size": "10"}],
                "seq": 2,
            }
        )
        is None
    )
    assert (
        coalescer.ingest({"event_type": "best_bid_ask", "asset_id": "tok1", "best_bid": "0.495", "best_ask": "0.51"})
        is None
    )
    assert (
        coalescer.ingest({"event_type": "best_bid_ask", "asset_id": "tok1", "best_bid": "0.496", "best_ask": "0.512"})
        is None
    )
    assert (
        coalescer.ingest(
            {"event_type": "price_change", "asset_id": "tok2", "best_bid": "0.30", "best_ask": "0.32", "seq": 10}
        )
        is None
    )
    assert (
        coalescer.ingest(
            {"event_type": "price_change", "asset_id": "tok2", "best_bid": "0.302", "best_ask": "0.322", "seq": 11}
        )
        is None
    )

    assert coalescer.pending_count == 3
    batch = coalescer.flush()
    assert isinstance(batch, CoalescedBatch)
    assert batch.item_count == 3
    assert len(batch.events) == 3

    by_key = {(ev["asset_id"], ev["event_type"]): ev for ev in batch.events}
    assert by_key[("tok1", "book")]["seq"] == 2
    assert by_key[("tok1", "best_bid_ask")]["best_bid"] == "0.496"
    assert by_key[("tok2", "price_change")]["seq"] == 11
    for ev in batch.events:
        assert ev["received_at_utc"].endswith("Z")

    envelope = json.loads(batch.payload_bytes.decode("utf-8"))
    assert envelope["schema_version"] == 1
    assert envelope["source"] == "polymarket"
    assert envelope["flushed_at_utc"] == "2026-12-12T18:00:01.000000Z"
    assert len(envelope["events"]) == 3


def test_tick_coalescer_preserves_discrete_events_and_unpacks_price_changes() -> None:
    clock = StepClock()
    coalescer = TickCoalescer(clock=clock.monotonic, utc_clock=clock.utc_now)

    assert (
        coalescer.ingest({"event_type": "last_trade_price", "asset_id": "tok1", "price": "0.50", "size": "5"}) is None
    )
    assert (
        coalescer.ingest({"event_type": "last_trade_price", "asset_id": "tok1", "price": "0.504", "size": "12"}) is None
    )
    assert (
        coalescer.ingest(
            {
                "event_type": "price_change",
                "market": "cond1",
                "price_changes": [
                    {"asset_id": "tok1", "best_bid": "0.50", "best_ask": "0.51", "price": "0.40"},
                    {"asset_id": "tok2", "best_bid": "0.49", "best_ask": "0.50", "price": "0.60"},
                ],
            }
        )
        is None
    )

    batch = coalescer.flush()
    assert batch is not None
    assert batch.item_count == 4
    trades = [ev for ev in batch.events if ev["event_type"] == "last_trade_price"]
    assert [t["size"] for t in trades] == ["5", "12"]
    changes = {ev["asset_id"]: ev for ev in batch.events if ev["event_type"] == "price_change"}
    assert set(changes) == {"tok1", "tok2"}
    assert changes["tok1"]["market"] == "cond1"
    assert "price_changes" not in changes["tok1"]


def test_tick_coalescer_immediate_flush_triggers_and_timer_due() -> None:
    clock = StepClock()
    deltas: list[tuple[str, float]] = []
    coalescer = TickCoalescer(
        flush_interval_seconds=5.0,
        immediate_flush_probability_delta=0.05,
        immediate_flush_max_spread=0.10,
        immediate_flush_cooldown_seconds=1.0,
        max_events=3,
        allowed_asset_ids={"tok1", "a1", "a2", "a3"},
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
        on_probability_delta=lambda asset_id, delta: deltas.append((asset_id, delta)),
    )

    assert coalescer.ingest({"event_type": "new_market", "market": "cond2", "asset_id": "tok1"}) is None
    assert (
        coalescer.ingest(
            {"event_type": "best_bid_ask", "asset_id": "not_subscribed", "best_bid": "0.10", "best_ask": "0.12"}
        )
        is None
    )

    assert (
        coalescer.ingest({"event_type": "best_bid_ask", "asset_id": "tok1", "best_bid": "0.49", "best_ask": "0.51"})
        is None
    )
    assert (
        coalescer.ingest({"event_type": "best_bid_ask", "asset_id": "tok1", "best_bid": "0.49", "best_ask": "0.51"})
        is None
    )
    assert coalescer.flush_due() is None
    clock.advance(4.9)
    assert coalescer.flush_due() is None
    clock.advance(0.1)
    timed_batch = coalescer.flush_due()
    assert timed_batch is not None
    assert timed_batch.item_count == 1

    clock.advance(0.5)
    assert (
        coalescer.ingest({"event_type": "best_bid_ask", "asset_id": "tok1", "best_bid": "0.55", "best_ask": "0.57"})
        is None
    )
    clock.advance(0.5)
    assert (
        coalescer.ingest({"event_type": "best_bid_ask", "asset_id": "tok1", "best_bid": "0.45", "best_ask": "0.57"})
        is None
    )
    assert (
        coalescer.ingest({"event_type": "best_bid_ask", "asset_id": "tok1", "best_bid": "0.52", "best_ask": "0.54"})
        is None
    )
    jump_batch = coalescer.ingest(
        {"event_type": "best_bid_ask", "asset_id": "tok1", "best_bid": "0.56", "best_ask": "0.58"}
    )
    assert jump_batch is not None
    assert len(deltas) == 4
    assert round(deltas[-1][1], 6) == 0.07

    resolved_batch = coalescer.ingest({"event_type": "market_resolved", "asset_id": "tok1", "winning_outcome": "Yes"})
    assert resolved_batch is not None
    assert resolved_batch.events[0]["event_type"] == "market_resolved"

    assert coalescer.ingest({"event_type": "last_trade_price", "asset_id": "a1", "price": "0.20"}) is None
    assert coalescer.ingest({"event_type": "last_trade_price", "asset_id": "a2", "price": "0.30"}) is None
    capped_batch = coalescer.ingest({"event_type": "last_trade_price", "asset_id": "a3", "price": "0.40"})
    assert capped_batch is not None
    assert capped_batch.item_count == 3


def test_ws_feed_500_token_chunking_and_spool_zstd_persistence(tmp_path: Path) -> None:
    lake = LakeStore(tmp_path / "lake")
    spool = StreamSpool(lake)
    clock = StepClock()
    config = _make_ws_config(max_subscriptions_per_conn=500, flush_interval_seconds=5.0)
    tokens = [f"tok_{i:04d}" for i in range(505)]

    opened_urls: list[tuple[str, int | None]] = []
    sockets: list[FakeWebSocket] = []

    def connect_fn(url: str, *, max_size: int | None = None) -> FakeConnectionContext:
        opened_urls.append((url, max_size))
        idx = len(sockets)
        ws = FakeWebSocket(
            [
                json.dumps(
                    {
                        "event_type": "market_resolved",
                        "asset_id": f"tok_{idx:04d}",
                    }
                )
            ]
        )
        sockets.append(ws)
        return FakeConnectionContext(ws)

    feed = PolymarketClobWebSocketFeed(
        lake=lake,
        spool=spool,
        config=config,
        token_ids_provider=lambda: tokens,
        connect_fn=connect_fn,
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
        sleep_fn=asyncio.sleep,
        subscription_refresh_seconds=60.0,
    )

    async def scenario() -> None:
        stop_event = asyncio.Event()
        task = asyncio.create_task(feed.run(stop_event))
        for _ in range(100):
            if feed.batches_written >= 2 and len(sockets) == 2:
                break
            await asyncio.sleep(0.005)
        assert feed.is_connected
        assert sum(not ws.closed for ws in sockets) == 2
        assert feed.last_frame_utc is not None
        assert feed.last_error is None
        stop_event.set()
        await task

    try:
        asyncio.run(scenario())
    finally:
        spool.close()

    assert len(opened_urls) == 2
    assert all(url == config.url and size == 4 * 1024 * 1024 for url, size in opened_urls)
    sub_0 = sockets[0].decoded_sent_json()[0]
    sub_1 = sockets[1].decoded_sent_json()[0]
    assert sub_0["type"] == "market"
    assert sub_0["custom_feature_enabled"] is True
    assert len(sub_0["assets_ids"]) == 500
    assert len(sub_1["assets_ids"]) == 5

    spool_check = StreamSpool(lake)
    try:
        summary = spool_check.get_status_summary()
        assert summary.uncompacted_observations == 2
        batch = spool_check.load_uncompacted_batch("9999-12-31T23", include_open_hour=True)
        assert len(batch.observations) == 2
        obs = batch.observations[0]
        assert obs.source_name == "polymarket"
        assert obs.endpoint_name == "ws_market"
        assert obs.job_name == "stream"
        assert obs.request_key.startswith("ws_market:")
        assert obs.payload_sha256 is not None
        raw_json = json.loads(
            zstd.decompress(next(b for b in batch.blobs if b.payload_sha256 == obs.payload_sha256).payload_zstd).decode(
                "utf-8"
            )
        )
        assert raw_json["schema_version"] == 1
        assert raw_json["source"] == "polymarket"
        assert spool_check.get_endpoint_state("polymarket", "ws_market", "ws_market:1") is None
    finally:
        spool_check.close()


def test_ws_feed_waits_when_tokens_empty_and_handles_dynamic_diffs(tmp_path: Path) -> None:
    lake = LakeStore(tmp_path / "lake")
    spool = StreamSpool(lake)
    clock = StepClock()
    config = _make_ws_config(max_subscriptions_per_conn=2, flush_interval_seconds=10.0)
    current_tokens: list[str] = []
    sockets: list[FakeWebSocket] = []

    def connect_fn(url: str, *, max_size: int | None = None) -> FakeConnectionContext:
        ws = FakeWebSocket()
        sockets.append(ws)
        return FakeConnectionContext(ws)

    feed = PolymarketClobWebSocketFeed(
        lake=lake,
        spool=spool,
        config=config,
        token_ids_provider=lambda: current_tokens,
        connect_fn=connect_fn,
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
        sleep_fn=asyncio.sleep,
        subscription_refresh_seconds=0.02,
    )

    async def scenario() -> None:
        stop_event = asyncio.Event()
        task = asyncio.create_task(feed.run(stop_event))
        await asyncio.sleep(0.05)
        assert len(sockets) == 0
        assert not feed.is_connected

        current_tokens[:] = ["t1", "t2"]
        for _ in range(50):
            if len(sockets) == 1 and len(sockets[0].sent_messages) >= 1:
                break
            await asyncio.sleep(0.005)
        assert sum(not ws.closed for ws in sockets) == 1

        current_tokens[:] = ["t2", "t3", "t4"]
        for _ in range(100):
            if len(sockets) == 2 and len(sockets[0].decoded_sent_json()) >= 3:
                break
            await asyncio.sleep(0.005)

        assert sum(not ws.closed for ws in sockets) == 2
        assert feed.active_token_ids == ("t2", "t3", "t4")

        current_tokens[:] = ["t2"]
        for _ in range(100):
            if sockets[1].closed:
                break
            await asyncio.sleep(0.005)
        assert sockets[1].closed

        stop_event.set()
        await task

    try:
        asyncio.run(scenario())
    finally:
        spool.close()

    sent_0 = sockets[0].decoded_sent_json()
    assert sent_0[0]["assets_ids"] == ["t1", "t2"]
    assert any(msg.get("operation") == "unsubscribe" and msg.get("assets_ids") == ["t1"] for msg in sent_0)
    assert any(msg.get("operation") == "subscribe" and msg.get("assets_ids") == ["t3"] for msg in sent_0)
    sent_1 = sockets[1].decoded_sent_json()
    assert sent_1[0]["assets_ids"] == ["t4"]


def test_ws_feed_ping_pong_json_list_and_dlq_on_malformed_frames(tmp_path: Path) -> None:
    lake = LakeStore(tmp_path / "lake")
    spool = StreamSpool(lake)
    clock = StepClock()
    config = _make_ws_config(ping_interval_seconds=0.02, flush_interval_seconds=10.0)
    ws = FakeWebSocket(
        [
            "PONG",
            "{not valid json",
            "123",
            "[1, 2]",
            b"\xff\xfe",
            json.dumps({"event_type": "new_market", "asset_id": "t_list"}),
            json.dumps({"event_type": "best_bid_ask", "asset_id": "other_tok", "best_bid": "0.40", "best_ask": "0.42"}),
            json.dumps([{"event_type": "market_resolved", "asset_id": "t_list"}]),
        ]
    )

    feed = PolymarketClobWebSocketFeed(
        lake=lake,
        spool=spool,
        config=config,
        token_ids_provider=lambda: ["t_list"],
        connect_fn=lambda url, **_: FakeConnectionContext(ws),
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
        sleep_fn=asyncio.sleep,
        subscription_refresh_seconds=0.5,
    )

    async def scenario() -> None:
        stop_event = asyncio.Event()
        task = asyncio.create_task(feed.run(stop_event))
        for _ in range(100):
            if feed.batches_written >= 1 and "PING" in ws.sent_messages:
                break
            await asyncio.sleep(0.005)
        stop_event.set()
        await task

    try:
        asyncio.run(scenario())
    finally:
        spool.close()

    assert "PING" in ws.sent_messages
    spool_check = StreamSpool(lake)
    try:
        batch = spool_check.load_uncompacted_batch("9999-12-31T23", include_open_hour=True)
        assert len(batch.dlq) == 4
        assert {row.error_kind for row in batch.dlq} == {
            "json_decode_error",
            "invalid_ws_payload",
            "utf8_decode_error",
        }
        assert len(batch.observations) == 1
        assert batch.observations[0].item_count == 1
    finally:
        spool_check.close()


def test_ws_feed_retains_batch_on_lake_locked_and_flushes_when_unlocked(tmp_path: Path) -> None:
    lake = LakeStore(tmp_path / "lake")
    spool = StreamSpool(lake)
    clock = StepClock()
    config = _make_ws_config(flush_interval_seconds=0.02)
    ws = FakeWebSocket([json.dumps({"event_type": "market_resolved", "asset_id": "tok_lock"})])

    feed = PolymarketClobWebSocketFeed(
        lake=lake,
        spool=spool,
        config=config,
        token_ids_provider=lambda: ["tok_lock"],
        connect_fn=lambda url, **_: FakeConnectionContext(ws),
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
        sleep_fn=asyncio.sleep,
        subscription_refresh_seconds=0.5,
    )

    async def scenario() -> None:
        stop_event = asyncio.Event()
        with lake.acquire_lock("polymarket"):
            task = asyncio.create_task(feed.run(stop_event))
            for _ in range(60):
                if feed.last_error is not None:
                    break
                await asyncio.sleep(0.005)
            assert feed.batches_written == 0
            assert feed.last_error is not None

        for _ in range(100):
            if feed.batches_written >= 1:
                break
            await asyncio.sleep(0.005)
        assert feed.batches_written == 1
        assert feed.last_error is None
        stop_event.set()
        await task

    try:
        asyncio.run(scenario())
    finally:
        spool.close()


def test_ws_feed_backoff_and_request_reconnect_and_shutdown_flush(tmp_path: Path) -> None:
    lake = LakeStore(tmp_path / "lake")
    spool = StreamSpool(lake)
    clock = StepClock()
    config = _make_ws_config(
        reconnect_base_seconds=1.0,
        reconnect_max_seconds=4.0,
        flush_interval_seconds=100.0,
        ping_interval_seconds=100.0,
    )
    connect_attempts = 0
    sockets: list[FakeWebSocket] = []
    backoff_sleeps: list[float] = []

    async def recorded_sleep(delay: float) -> None:
        if delay <= 4.0:
            backoff_sleeps.append(delay)
        await asyncio.sleep(0.002)

    def connect_fn(url: str, *, max_size: int | None = None) -> FakeConnectionContext:
        nonlocal connect_attempts
        connect_attempts += 1
        if connect_attempts <= 4:
            raise ConnectionError("dial failed")
        frames = [
            json.dumps({"event_type": "best_bid_ask", "asset_id": "tok1", "best_bid": "0.49", "best_ask": "0.51"})
        ]
        ws = FakeWebSocket(frames if connect_attempts == 5 else ())
        sockets.append(ws)
        return FakeConnectionContext(ws)

    feed = PolymarketClobWebSocketFeed(
        lake=lake,
        spool=spool,
        config=config,
        token_ids_provider=lambda: ["tok1"],
        connect_fn=connect_fn,
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
        sleep_fn=recorded_sleep,
        subscription_refresh_seconds=100.0,
    )

    async def scenario() -> None:
        stop_event = asyncio.Event()
        task = asyncio.create_task(feed.run(stop_event))
        for _ in range(200):
            if connect_attempts >= 5 and feed.last_frame_utc is not None:
                break
            await asyncio.sleep(0.002)
        assert backoff_sleeps[:4] == [1.0, 2.0, 4.0, 4.0]
        assert feed.is_connected

        sleeps_before_reconnect = len(backoff_sleeps)
        feed.request_reconnect()
        for _ in range(200):
            if connect_attempts >= 6 and feed.is_connected:
                break
            await asyncio.sleep(0.002)
        assert connect_attempts >= 6
        assert len(backoff_sleeps) == sleeps_before_reconnect
        assert sockets[0].closed

        stop_event.set()
        await task

    try:
        asyncio.run(scenario())
    finally:
        spool.close()

    spool_check = StreamSpool(lake)
    try:
        batch = spool_check.load_uncompacted_batch("9999-12-31T23", include_open_hour=True)
        assert len(batch.observations) == 1
        assert batch.observations[0].item_count == 1
    finally:
        spool_check.close()


def test_tick_coalescer_ieee754_exact_one_cent_pairs_trigger_immediate_flush() -> None:
    clock = StepClock()
    for cents in range(100):
        coalescer = TickCoalescer(
            immediate_flush_probability_delta=0.01,
            immediate_flush_max_spread=0.10,
            immediate_flush_cooldown_seconds=1.0,
            clock=clock.monotonic,
            utc_clock=clock.utc_now,
        )
        start_price = cents / 100.0
        next_price = (cents + 1) / 100.0
        assert (
            coalescer.ingest(
                {"event_type": "best_bid_ask", "asset_id": "tok", "best_bid": start_price, "best_ask": start_price}
            )
            is None
        )
        clock.advance(1.0)
        batch = coalescer.ingest(
            {"event_type": "best_bid_ask", "asset_id": "tok", "best_bid": next_price, "best_ask": next_price}
        )
        assert batch is not None
        assert batch.item_count == 1

    coalescer = TickCoalescer(
        immediate_flush_probability_delta=0.01,
        immediate_flush_max_spread=0.10,
        immediate_flush_cooldown_seconds=1.0,
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
    )
    assert (
        coalescer.ingest({"event_type": "best_bid_ask", "asset_id": "tok", "best_bid": 0.50, "best_ask": 0.50}) is None
    )
    clock.advance(1.0)
    assert (
        coalescer.ingest({"event_type": "best_bid_ask", "asset_id": "tok", "best_bid": 0.509, "best_ask": 0.509})
        is None
    )


@pytest.mark.parametrize("use_cancel", [False, True])
def test_ws_feed_shutdown_and_cancel_mid_spool_write_do_not_duplicate_batch(tmp_path: Path, use_cancel: bool) -> None:
    lake = LakeStore(tmp_path / "lake")
    spool = StreamSpool(lake)
    clock = StepClock()
    config = _make_ws_config(flush_interval_seconds=100.0, ping_interval_seconds=100.0)
    ws = FakeWebSocket([json.dumps({"event_type": "market_resolved", "asset_id": "tok_mid"})])

    write_entered = threading.Event()
    allow_finish = threading.Event()

    @contextlib.contextmanager
    def blocking_lock() -> Iterator[None]:
        write_entered.set()
        allow_finish.wait(timeout=5.0)
        with lake.acquire_lock("polymarket"):
            yield

    feed = PolymarketClobWebSocketFeed(
        lake=lake,
        spool=spool,
        config=config,
        token_ids_provider=lambda: ["tok_mid"],
        acquire_source_lock=blocking_lock,
        connect_fn=lambda url, **_: FakeConnectionContext(ws),
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
        sleep_fn=asyncio.sleep,
        subscription_refresh_seconds=100.0,
    )

    async def scenario() -> None:
        stop_event = asyncio.Event()
        task = asyncio.create_task(feed.run(stop_event))
        while not write_entered.is_set():
            await asyncio.sleep(0.002)
        if use_cancel:
            task.cancel()
        else:
            stop_event.set()
        await asyncio.sleep(0.02)
        allow_finish.set()
        with contextlib.suppress(asyncio.CancelledError):
            await task

    try:
        asyncio.run(scenario())
    finally:
        allow_finish.set()
        spool.close()

    assert feed.batches_written == 1
    spool_check = StreamSpool(lake)
    try:
        batch = spool_check.load_uncompacted_batch("9999-12-31T23", include_open_hour=True)
        assert len(batch.observations) == 1
    finally:
        spool_check.close()


def test_tick_coalescer_enforces_global_immediate_flush_cooldown_across_assets() -> None:
    clock = StepClock()
    coalescer = TickCoalescer(
        flush_interval_seconds=5.0,
        immediate_flush_probability_delta=0.05,
        immediate_flush_max_spread=0.10,
        immediate_flush_cooldown_seconds=0.1,
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
    )

    assert (
        coalescer.ingest({"event_type": "best_bid_ask", "asset_id": "tok1", "best_bid": "0.49", "best_ask": "0.51"})
        is None
    )
    assert (
        coalescer.ingest({"event_type": "best_bid_ask", "asset_id": "tok2", "best_bid": "0.49", "best_ask": "0.51"})
        is None
    )
    clock.advance(0.5)
    first_flush = coalescer.ingest(
        {"event_type": "best_bid_ask", "asset_id": "tok1", "best_bid": "0.55", "best_ask": "0.57"}
    )
    assert first_flush is not None
    assert first_flush.item_count == 2

    clock.advance(0.4)
    assert (
        coalescer.ingest({"event_type": "best_bid_ask", "asset_id": "tok2", "best_bid": "0.56", "best_ask": "0.58"})
        is None
    )
    assert coalescer.pending_count == 1

    clock.advance(0.6)
    second_flush = coalescer.ingest(
        {"event_type": "best_bid_ask", "asset_id": "tok2", "best_bid": "0.58", "best_ask": "0.60"}
    )
    assert second_flush is not None
    assert second_flush.item_count == 1
