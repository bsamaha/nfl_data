"""Offline unit and concurrency tests for `StreamCollectorDaemon`."""

from __future__ import annotations

import asyncio
import json
import signal
import sqlite3
import threading
import urllib.parse
from collections import deque
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import polars as pl
import pytest
import yaml
from conftest import build_upstream_mirror, json_response

from nfl_lake.bronze.batch.catalog import load_catalog
from nfl_lake.bronze.batch.ingest import run_update
from nfl_lake.bronze.batch.source import LocalFolderSource
from nfl_lake.bronze.streams import StreamCollectorDaemon, StreamDaemonSummary
from nfl_lake.bronze.streams.config import DEFAULT_STREAMS_CATALOG_PATH
from nfl_lake.platform.store import LakeLocked, LakeStore
from nfl_lake.silver.nfl.core import build_silver_nfl_tables


class DaemonTestClock:
    """Thread-safe deterministic monotonic + UTC clock for async daemon tests."""

    def __init__(
        self,
        start_utc: datetime | None = None,
        *,
        auto_advance_on_sleep: bool = True,
        real_sleep_seconds: float | None = None,
    ) -> None:
        self.clock_lock = threading.Lock()
        self.mono = 1000.0
        self.now = start_utc or datetime(2026, 12, 6, 16, 0, 0, tzinfo=UTC)
        self.auto_advance_on_sleep = auto_advance_on_sleep
        self.real_sleep_seconds = real_sleep_seconds
        self.sleep_calls: list[float] = []

    def monotonic(self) -> float:
        with self.clock_lock:
            return self.mono

    def utc_now(self) -> datetime:
        with self.clock_lock:
            return self.now

    def advance(self, seconds: float) -> None:
        with self.clock_lock:
            self.mono += seconds
            self.now += timedelta(seconds=seconds)

    def jump_wall(self, seconds: float) -> None:
        with self.clock_lock:
            self.now += timedelta(seconds=seconds)

    async def sleep(self, seconds: float) -> None:
        with self.clock_lock:
            self.sleep_calls.append(seconds)
            if self.auto_advance_on_sleep:
                self.mono += seconds
                self.now += timedelta(seconds=seconds)
        if self.real_sleep_seconds is not None:
            await asyncio.sleep(self.real_sleep_seconds)
        else:
            await asyncio.sleep(0)


class FakeWebSocket:
    """In-memory async WebSocket test double with queue-backed inbound frames."""

    def __init__(self, initial_frames: Sequence[str | bytes] = ()) -> None:
        self.sent_messages: list[str] = []
        self.closed = False
        self.incoming: deque[str | bytes | BaseException] = deque(initial_frames)
        self.notify = asyncio.Event()
        if initial_frames:
            self.notify.set()

    def push_frame(self, frame: str | bytes) -> None:
        self.incoming.append(frame)
        self.notify.set()

    async def send(self, message: str) -> None:
        if self.closed:
            raise ConnectionError("socket closed")
        self.sent_messages.append(message)

    async def recv(self) -> str | bytes:
        while not self.incoming:
            if self.closed:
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


class FakeConnectionContext:
    """Async context manager wrapper around `FakeWebSocket`."""

    def __init__(self, ws: FakeWebSocket) -> None:
        self.ws = ws

    async def __aenter__(self) -> FakeWebSocket:
        return self.ws

    async def __aexit__(self, *_: object) -> None:
        await self.ws.close()


class InMemoryDaemonRouter:
    """Configurable offline HTTP router for Bovada, Kalshi, and Polymarket daemon tests."""

    def __init__(self) -> None:
        self.requests: list[tuple[str, str]] = []
        self.bovada_decimal = "1.91"
        self.bovada_handicap = "-3.5"
        self.bovada_delay_event: threading.Event | None = None
        self.bovada_started_event: threading.Event | None = None
        self.polymarket_events: list[dict[str, Any]] = [
            {
                "id": "pm_evt_1",
                "slug": "nfl-kc-lac-2026-12-06",
                "startTime": "2026-12-06T18:00:00Z",
                "active": True,
                "closed": False,
                "markets": [
                    {
                        "conditionId": "cond_1",
                        "active": True,
                        "closed": False,
                        "enableOrderBook": True,
                        "volumeNum": 10000.0,
                        "bestBid": 0.49,
                        "bestAsk": 0.51,
                        "clobTokenIds": ["tok_yes_1", "tok_no_1"],
                    }
                ],
            }
        ]
        self.kalshi_series: list[dict[str, object]] = [
            {"ticker": "KXNFLGAME", "category": "Sports"},
            {"ticker": "KXNFLWPMOTY", "category": "Sports"},
        ]
        self.kalshi_open_markets: dict[str, list[dict[str, object]]] = {
            "KXNFLGAME": [
                {
                    "ticker": "KXNFLGAME-26DEC06KCLAC-KC",
                    "series_ticker": "KXNFLGAME",
                    "volume_24h_fp": "1200.0",
                    "close_time": "2026-12-06T18:00:00Z",
                    "yes_bid_dollars": "0.50",
                    "yes_ask_dollars": "0.52",
                }
            ],
            "KXNFLWPMOTY": [
                {
                    "ticker": "KXNFLWPMOTY-27-TKELCE87",
                    "series_ticker": "KXNFLWPMOTY",
                    "volume_24h_fp": "8000.0",
                    "close_time": "2027-02-15T18:00:00Z",
                    "yes_bid_dollars": "0.20",
                    "yes_ask_dollars": "0.22",
                }
            ],
        }

    def open_url(self, request: Any, *, timeout: float = 20.0) -> Any:
        del timeout
        parsed = urllib.parse.urlsplit(request.full_url)
        host, path = parsed.netloc, parsed.path
        query = urllib.parse.parse_qs(parsed.query)
        self.requests.append((host, path))

        if "bovada.lv" in host:
            if self.bovada_started_event is not None:
                self.bovada_started_event.set()
            if self.bovada_delay_event is not None:
                self.bovada_delay_event.wait(timeout=5.0)
            payload = [
                {
                    "events": [
                        {
                            "id": "bov_evt_1",
                            "displayGroups": [
                                {
                                    "id": "dg_1",
                                    "markets": [
                                        {
                                            "id": "mkt_spread",
                                            "outcomes": [
                                                {
                                                    "id": "out_1",
                                                    "status": "O",
                                                    "price": {
                                                        "decimal": self.bovada_decimal,
                                                        "handicap": self.bovada_handicap,
                                                    },
                                                }
                                            ],
                                        }
                                    ],
                                }
                            ],
                        }
                    ]
                }
            ]
            return json_response(payload)

        if "gamma-api.polymarket.com" in host and path == "/events":
            offset = int(query.get("offset", ["0"])[0])
            return json_response([] if offset > 0 else self.polymarket_events)

        if "clob.polymarket.com" in host and path == "/books":
            return json_response([{"asset_id": "tok_yes_1", "bids": [{"price": "0.49", "size": "50"}], "asks": []}])

        if "kalshi.com" in host:
            if path.endswith("/series"):
                return json_response({"series": self.kalshi_series})
            if path.endswith("/markets"):
                series_ticker = query.get("series_ticker", [""])[0]
                return json_response({"markets": self.kalshi_open_markets.get(series_ticker, [])})
            if path.endswith("/orderbook"):
                return json_response({"orderbook": {"yes": [[50, 100]], "no": [[48, 100]]}})

        raise AssertionError(f"unexpected request in offline daemon test: {request.full_url}")


def _write_streams_catalog(
    tmp_path: Path,
    *,
    bovada_enabled: bool = True,
    kalshi_enabled: bool = False,
    polymarket_enabled: bool = False,
    ws_flush_seconds: float = 5.0,
) -> Path:
    raw = yaml.safe_load(DEFAULT_STREAMS_CATALOG_PATH.read_text(encoding="utf-8"))
    raw["sources"]["bovada"]["enabled"] = bovada_enabled
    raw["sources"]["bovada"]["rate_limit_rps"] = 100.0
    raw["sources"]["bovada"]["burst_capacity"] = 20
    raw["sources"]["kalshi"]["enabled"] = kalshi_enabled
    raw["sources"]["kalshi"]["rate_limit_rps"] = 100.0
    raw["sources"]["kalshi"]["burst_capacity"] = 20
    raw["sources"]["polymarket"]["enabled"] = polymarket_enabled
    raw["sources"]["polymarket"]["rate_limit_rps"] = 100.0
    raw["sources"]["polymarket"]["burst_capacity"] = 20
    raw["sources"]["polymarket"]["websocket"]["flush_interval_seconds"] = ws_flush_seconds
    raw["sources"]["polymarket"]["websocket"]["reconnect_base_seconds"] = 0.01
    raw["sources"]["polymarket"]["websocket"]["reconnect_max_seconds"] = 0.05
    target = tmp_path / "streams_daemon.yml"
    target.write_text(yaml.safe_dump(raw, sort_keys=False), encoding="utf-8")
    return target


def _write_upcoming_game(lake: LakeStore, kickoff_utc: datetime, *, game_id: str = "2026_14_KC_LAC") -> None:
    lake.silver_nfl_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {
            "game_id": [game_id],
            "season": [2026],
            "week": [14],
            "home_score": pl.Series([None], dtype=pl.Int64),
            "kickoff_utc": pl.Series([kickoff_utc], dtype=pl.Datetime("us", "UTC")),
        }
    ).write_parquet(lake.silver_nfl_dir / "game.parquet")


def _read_spool_counts(lake: LakeStore) -> dict[str, list[tuple[Any, ...]]]:
    conn = sqlite3.connect(str(lake.markets_spool_db_path))
    try:
        obs = conn.execute(
            "SELECT source_name, endpoint_name, job_name, completeness_detail FROM spooled_observations"
        ).fetchall()
        cycles = conn.execute("SELECT source_name, job_name, cycle_status, detail FROM spooled_cycles").fetchall()
        return {"observations": obs, "cycles": cycles}
    finally:
        conn.close()


def test_daemon_collector_lock_lifecycle_and_non_blocking_snapshot(lake: LakeStore, tmp_path: Path) -> None:
    upstream_dir = tmp_path / "upstream"
    ds_catalog_path = tmp_path / "datasets.yml"
    build_upstream_mirror(upstream_dir, ds_catalog_path)
    run_update(load_catalog(ds_catalog_path), LocalFolderSource(upstream_dir), lake)
    assert build_silver_nfl_tables(lake).published

    catalog_path = _write_streams_catalog(tmp_path, bovada_enabled=True)
    router = InMemoryDaemonRouter()
    clock = DaemonTestClock(auto_advance_on_sleep=False, real_sleep_seconds=0.01)

    async def _exercise() -> tuple[bool, str, StreamDaemonSummary]:
        daemon = StreamCollectorDaemon(
            lake=lake,
            streams_catalog_path=catalog_path,
            open_url=router.open_url,
            clock=clock.monotonic,
            utc_clock=clock.utc_now,
            sleep_fn=clock.sleep,
            heartbeat_interval_seconds=0.02,
            watchdog_interval_seconds=0.02,
        )
        stop_event = asyncio.Event()
        task = asyncio.create_task(daemon.run(stop_event))
        while not lake.is_lock_held("collector"):
            await asyncio.sleep(0.005)

        with pytest.raises(LakeLocked):
            second = StreamCollectorDaemon(
                lake=lake,
                streams_catalog_path=catalog_path,
                open_url=router.open_url,
                once=True,
            )
            await second.run()

        snap = lake.create_snapshot(name="snap_while_daemon_runs")
        collector_held_during_snap = lake.is_lock_held("collector")
        stop_event.set()
        summary = await task
        return collector_held_during_snap, snap.snapshot_id, summary

    held, snap_id, summary = asyncio.run(_exercise())
    assert held is True
    assert snap_id == "snap_while_daemon_runs"
    assert summary.state == "stopped"
    assert not lake.is_lock_held("collector")


def test_daemon_concurrent_polymarket_ws_and_rest_without_self_lock_collision(lake: LakeStore, tmp_path: Path) -> None:
    catalog_path = _write_streams_catalog(tmp_path, bovada_enabled=True, polymarket_enabled=True, ws_flush_seconds=0.02)
    router = InMemoryDaemonRouter()
    clock = DaemonTestClock(auto_advance_on_sleep=True, real_sleep_seconds=0.01)
    sockets: list[FakeWebSocket] = []

    def _connect_fn(url: str, **kwargs: Any) -> FakeConnectionContext:
        del url, kwargs
        ws = FakeWebSocket(
            [
                json.dumps(
                    {
                        "event_type": "best_bid_ask",
                        "asset_id": "tok_yes_1",
                        "best_bid": "0.49",
                        "best_ask": "0.51",
                    }
                ),
                json.dumps(
                    {
                        "event_type": "best_bid_ask",
                        "asset_id": "tok_yes_1",
                        "best_bid": "0.54",
                        "best_ask": "0.56",
                    }
                ),
            ]
        )
        sockets.append(ws)
        return FakeConnectionContext(ws)

    async def _exercise() -> StreamDaemonSummary:
        daemon = StreamCollectorDaemon(
            lake=lake,
            streams_catalog_path=catalog_path,
            open_url=router.open_url,
            connect_fn=_connect_fn,
            clock=clock.monotonic,
            utc_clock=clock.utc_now,
            sleep_fn=clock.sleep,
            heartbeat_interval_seconds=0.02,
            watchdog_interval_seconds=0.02,
        )
        stop_event = asyncio.Event()
        task = asyncio.create_task(daemon.run(stop_event))
        for _ in range(200):
            if daemon.ws_batches_written >= 1 and daemon.rest_cycles_completed >= 2:
                break
            await asyncio.sleep(0.01)
        stop_event.set()
        return await task

    summary = asyncio.run(_exercise())
    assert summary.state == "stopped"
    assert summary.ws_enabled is True
    assert summary.ws_batches_written >= 1
    assert summary.rest_cycles_completed >= 2
    assert summary.last_error is None
    assert len(sockets) >= 1

    counts = _read_spool_counts(lake)
    assert any(
        row[0] == "polymarket" and row[1] == "ws_market" and row[2] == "stream" for row in counts["observations"]
    )
    assert any(row[0] == "bovada" and row[1] == "coupon" for row in counts["observations"])


def test_daemon_external_source_lock_defers_gracefully_without_crashing_or_dropping_ws(
    lake: LakeStore, tmp_path: Path
) -> None:
    catalog_path = _write_streams_catalog(tmp_path, bovada_enabled=True, polymarket_enabled=True, ws_flush_seconds=0.02)
    router = InMemoryDaemonRouter()
    clock = DaemonTestClock(auto_advance_on_sleep=True, real_sleep_seconds=0.01)
    sockets: list[FakeWebSocket] = []

    def _connect_fn(url: str, **kwargs: Any) -> FakeConnectionContext:
        del url, kwargs
        ws = FakeWebSocket(
            [
                json.dumps(
                    {
                        "event_type": "best_bid_ask",
                        "asset_id": "tok_yes_1",
                        "best_bid": "0.49",
                        "best_ask": "0.51",
                    }
                ),
                json.dumps(
                    {
                        "event_type": "best_bid_ask",
                        "asset_id": "tok_yes_1",
                        "best_bid": "0.55",
                        "best_ask": "0.57",
                    }
                ),
            ]
        )
        sockets.append(ws)
        return FakeConnectionContext(ws)

    async def _exercise() -> tuple[StreamDaemonSummary, int]:
        daemon = StreamCollectorDaemon(
            lake=lake,
            streams_catalog_path=catalog_path,
            open_url=router.open_url,
            connect_fn=_connect_fn,
            clock=clock.monotonic,
            utc_clock=clock.utc_now,
            sleep_fn=clock.sleep,
            heartbeat_interval_seconds=0.02,
            watchdog_interval_seconds=0.02,
            lock_retry_seconds=0.02,
        )
        stop_event = asyncio.Event()
        with lake.acquire_lock("bovada"):
            task = asyncio.create_task(daemon.run(stop_event))
            for _ in range(200):
                if daemon.ws_batches_written >= 1:
                    break
                await asyncio.sleep(0.01)
            bovada_reqs_while_locked = sum(1 for host, _ in router.requests if "bovada.lv" in host)
            assert bovada_reqs_while_locked == 0
            assert daemon.state == "running"

        for _ in range(200):
            if any("bovada.lv" in host for host, _ in router.requests):
                break
            await asyncio.sleep(0.01)
        stop_event.set()
        summary = await task
        return summary, bovada_reqs_while_locked

    summary, bovada_reqs_while_locked = asyncio.run(_exercise())
    assert bovada_reqs_while_locked == 0
    assert summary.state == "stopped"
    assert summary.ws_batches_written >= 1
    assert any("bovada.lv" in host for host, _ in router.requests)


def test_daemon_clv_anchor_triggers_with_completeness_detail(lake: LakeStore, tmp_path: Path) -> None:
    now = datetime(2026, 12, 6, 16, 31, 0, tzinfo=UTC)
    _write_upcoming_game(lake, kickoff_utc=datetime(2026, 12, 6, 18, 0, 0, tzinfo=UTC))
    catalog_path = _write_streams_catalog(tmp_path, bovada_enabled=True)
    router = InMemoryDaemonRouter()
    clock = DaemonTestClock(start_utc=now)

    daemon = StreamCollectorDaemon(
        lake=lake,
        streams_catalog_path=catalog_path,
        open_url=router.open_url,
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
        sleep_fn=clock.sleep,
        once=True,
    )
    summary = asyncio.run(daemon.run())
    assert summary.state == "stopped"
    assert summary.clv_anchors_fired == 1
    assert summary.rest_cycles_completed == 1

    counts = _read_spool_counts(lake)
    assert any(row[3] == "clv_anchor:T-90m" for row in counts["observations"])
    assert any(row[3] == "clv_anchor:T-90m" for row in counts["cycles"])


def test_daemon_volatility_burst_accelerates_bovada_and_scopes_kalshi_tier1(lake: LakeStore, tmp_path: Path) -> None:
    now = datetime(2026, 12, 6, 16, 0, 0, tzinfo=UTC)
    _write_upcoming_game(lake, kickoff_utc=now + timedelta(hours=2))
    catalog_path = _write_streams_catalog(tmp_path, bovada_enabled=True, kalshi_enabled=True)
    router = InMemoryDaemonRouter()
    clock = DaemonTestClock(start_utc=now, auto_advance_on_sleep=False, real_sleep_seconds=0.005)

    bovada_poll_times: list[float] = []
    kalshi_series_polled: list[str] = []
    orig_open_url = router.open_url

    def _recording_open_url(request: Any, *, timeout: float = 20.0) -> Any:
        parsed = urllib.parse.urlsplit(request.full_url)
        if "bovada.lv" in parsed.netloc:
            bovada_poll_times.append(clock.monotonic())
            if len(bovada_poll_times) == 2:
                router.bovada_decimal = "1.65"
        if "kalshi.com" in parsed.netloc and parsed.path.endswith("/markets"):
            q = urllib.parse.parse_qs(parsed.query)
            if "series_ticker" in q:
                kalshi_series_polled.append(q["series_ticker"][0])
        return orig_open_url(request, timeout=timeout)

    async def _exercise() -> tuple[StreamDaemonSummary, int]:
        daemon = StreamCollectorDaemon(
            lake=lake,
            streams_catalog_path=catalog_path,
            open_url=_recording_open_url,
            clock=clock.monotonic,
            utc_clock=clock.utc_now,
            sleep_fn=clock.sleep,
            heartbeat_interval_seconds=60.0,
            watchdog_interval_seconds=15.0,
        )
        task = asyncio.create_task(daemon.run())
        while len(bovada_poll_times) < 1 or daemon.rest_cycles_completed < 2:
            await asyncio.sleep(0.005)
        clock.advance(180.0)
        while len(bovada_poll_times) < 2 or daemon.rest_cycles_completed < 3:
            await asyncio.sleep(0.005)
        assert daemon.bursts_active >= 1
        clock.advance(89.0)
        await asyncio.sleep(0.02)
        polls_before_90s = len(bovada_poll_times)
        clock.advance(2.0)
        while len(bovada_poll_times) < 3 or daemon.rest_cycles_completed < 4:
            await asyncio.sleep(0.005)
        clock.advance(30.0)
        while daemon.rest_cycles_completed < 5:
            await asyncio.sleep(0.005)
        daemon.request_stop()
        return await task, polls_before_90s

    summary, polls_before_90s = asyncio.run(_exercise())
    assert summary.state == "stopped"
    assert polls_before_90s == 2
    assert len(bovada_poll_times) >= 3
    assert (bovada_poll_times[1] - bovada_poll_times[0]) >= 180.0
    assert 90.0 <= (bovada_poll_times[2] - bovada_poll_times[1]) <= 95.0
    assert kalshi_series_polled.count("KXNFLGAME") > kalshi_series_polled.count("KXNFLWPMOTY")


def test_daemon_max_seconds_exits_cleanly(lake: LakeStore, tmp_path: Path) -> None:
    catalog_path = _write_streams_catalog(tmp_path, bovada_enabled=True)
    router = InMemoryDaemonRouter()
    clock = DaemonTestClock(auto_advance_on_sleep=True, real_sleep_seconds=0.005)
    daemon = StreamCollectorDaemon(
        lake=lake,
        streams_catalog_path=catalog_path,
        open_url=router.open_url,
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
        sleep_fn=clock.sleep,
        max_seconds=25.0,
        heartbeat_interval_seconds=60.0,
        watchdog_interval_seconds=15.0,
    )
    summary = asyncio.run(daemon.run())
    assert summary.state == "stopped"
    assert summary.rest_cycles_completed >= 1
    assert not lake.is_lock_held("collector")


def test_daemon_sleep_wake_clock_jump_reconnects_ws_and_resets_rest_timers(lake: LakeStore, tmp_path: Path) -> None:
    now = datetime(2026, 12, 6, 16, 0, 0, tzinfo=UTC)
    _write_upcoming_game(lake, kickoff_utc=now + timedelta(hours=2))
    catalog_path = _write_streams_catalog(tmp_path, bovada_enabled=True, polymarket_enabled=True)
    router = InMemoryDaemonRouter()
    clock = DaemonTestClock(start_utc=now, auto_advance_on_sleep=False, real_sleep_seconds=0.01)
    sockets: list[FakeWebSocket] = []

    def _connect_fn(url: str, **kwargs: Any) -> FakeConnectionContext:
        del url, kwargs
        ws = FakeWebSocket(
            [
                json.dumps(
                    {"event_type": "best_bid_ask", "asset_id": "tok_yes_1", "best_bid": "0.49", "best_ask": "0.51"}
                )
            ]
        )
        sockets.append(ws)
        return FakeConnectionContext(ws)

    async def _exercise() -> StreamDaemonSummary:
        daemon = StreamCollectorDaemon(
            lake=lake,
            streams_catalog_path=catalog_path,
            open_url=router.open_url,
            connect_fn=_connect_fn,
            clock=clock.monotonic,
            utc_clock=clock.utc_now,
            sleep_fn=clock.sleep,
            heartbeat_interval_seconds=0.03,
            watchdog_interval_seconds=0.03,
            clock_jump_threshold_seconds=30.0,
        )
        stop_event = asyncio.Event()
        task = asyncio.create_task(daemon.run(stop_event))
        for _ in range(200):
            if len(sockets) >= 1 and daemon.rest_cycles_completed >= 2:
                break
            await asyncio.sleep(0.01)
        initial_cycles = daemon.rest_cycles_completed
        clock.jump_wall(240.0)
        for _ in range(200):
            if daemon.clock_jumps_detected >= 1 and len(sockets) >= 2 and daemon.rest_cycles_completed > initial_cycles:
                break
            await asyncio.sleep(0.01)
        stop_event.set()
        return await task

    summary = asyncio.run(_exercise())
    assert summary.state == "stopped"
    assert summary.clock_jumps_detected >= 1
    assert len(sockets) >= 2
    assert sockets[0].closed is True
    assert summary.rest_cycles_completed >= 3


def test_daemon_heartbeat_lifecycle_dry_run_and_worker_drain_on_stop(lake: LakeStore, tmp_path: Path) -> None:
    catalog_path = _write_streams_catalog(tmp_path, bovada_enabled=True)
    router = InMemoryDaemonRouter()
    clock = DaemonTestClock(auto_advance_on_sleep=False, real_sleep_seconds=0.01)

    dry_daemon = StreamCollectorDaemon(
        lake=lake,
        streams_catalog_path=catalog_path,
        open_url=router.open_url,
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
        sleep_fn=clock.sleep,
        dry_run=True,
    )
    dry_summary = asyncio.run(dry_daemon.run())
    assert dry_summary.state == "dry_run"
    assert dry_summary.sources == ("bovada",)
    assert not lake.collector_heartbeat_path.exists()
    assert not lake.markets_spool_db_path.exists()

    router.bovada_started_event = threading.Event()
    router.bovada_delay_event = threading.Event()

    async def _exercise_drain() -> StreamDaemonSummary:
        daemon = StreamCollectorDaemon(
            lake=lake,
            streams_catalog_path=catalog_path,
            open_url=router.open_url,
            clock=clock.monotonic,
            utc_clock=clock.utc_now,
            sleep_fn=clock.sleep,
            heartbeat_interval_seconds=0.05,
            watchdog_interval_seconds=0.05,
        )
        task = asyncio.create_task(daemon.run())
        while not router.bovada_started_event.is_set():
            await asyncio.sleep(0.005)
        running_hb = json.loads(lake.collector_heartbeat_path.read_text(encoding="utf-8"))
        assert running_hb["state"] == "running"
        daemon.request_stop()
        await asyncio.sleep(0.02)
        router.bovada_delay_event.set()
        return await task

    drain_summary = asyncio.run(_exercise_drain())
    assert drain_summary.state == "stopped"
    assert drain_summary.rest_cycles_completed == 1
    assert not lake.is_lock_held("collector")

    stopped_hb = json.loads(lake.collector_heartbeat_path.read_text(encoding="utf-8"))
    expected_keys = {
        "pid",
        "state",
        "started_at_utc",
        "updated_at_utc",
        "sources",
        "ws_connected",
        "last_ws_frame_utc",
        "ws_batches_written",
        "rest_cycles_completed",
        "clv_anchors_fired",
        "bursts_active",
        "clock_jumps_detected",
        "last_error",
    }
    assert set(stopped_hb) == expected_keys
    assert stopped_hb["state"] == "stopped"
    assert stopped_hb["sources"] == ["bovada"]
    assert stopped_hb["rest_cycles_completed"] == 1
    assert stopped_hb["last_error"] is None


def test_daemon_sigint_restores_handler_flushes_ws_and_stops_cleanly(lake: LakeStore, tmp_path: Path) -> None:
    catalog_path = _write_streams_catalog(tmp_path, bovada_enabled=True, polymarket_enabled=True, ws_flush_seconds=60.0)
    router = InMemoryDaemonRouter()
    clock = DaemonTestClock(auto_advance_on_sleep=False, real_sleep_seconds=0.01)
    sockets: list[FakeWebSocket] = []

    def _connect_fn(url: str, **kwargs: Any) -> FakeConnectionContext:
        del url, kwargs
        ws = FakeWebSocket(
            [
                json.dumps(
                    {
                        "event_type": "best_bid_ask",
                        "asset_id": "tok_yes_1",
                        "best_bid": "0.49",
                        "best_ask": "0.51",
                    }
                )
            ]
        )
        sockets.append(ws)
        return FakeConnectionContext(ws)

    original_sigint = signal.getsignal(signal.SIGINT)
    installed_sigint: list[Any] = []

    async def _exercise() -> StreamDaemonSummary:
        daemon = StreamCollectorDaemon(
            lake=lake,
            streams_catalog_path=catalog_path,
            open_url=router.open_url,
            connect_fn=_connect_fn,
            clock=clock.monotonic,
            utc_clock=clock.utc_now,
            sleep_fn=clock.sleep,
            heartbeat_interval_seconds=60.0,
            watchdog_interval_seconds=0.05,
        )
        task = asyncio.create_task(daemon.run())
        for _ in range(200):
            if daemon.rest_cycles_completed >= 2 and len(sockets) >= 1 and daemon.last_ws_frame_utc is not None:
                break
            await asyncio.sleep(0.01)
        installed_sigint.append(signal.getsignal(signal.SIGINT))
        signal.raise_signal(signal.SIGINT)
        return await task

    summary = asyncio.run(_exercise())
    assert installed_sigint and installed_sigint[0] is not original_sigint
    assert signal.getsignal(signal.SIGINT) is original_sigint
    assert summary.state == "stopped"
    assert summary.rest_cycles_completed >= 2
    assert summary.ws_batches_written >= 1
    assert summary.last_error is None
    assert not lake.is_lock_held("collector")

    hb = json.loads(lake.collector_heartbeat_path.read_text(encoding="utf-8"))
    assert hb["state"] == "stopped"
    assert hb["ws_batches_written"] == summary.ws_batches_written
