"""Tests for Bovada, Kalshi, Polymarket stream source plugins and runner orchestration."""

from __future__ import annotations

import io
import json
import sqlite3
import urllib.error
import urllib.parse
from datetime import UTC, datetime, timedelta
from email.message import Message
from pathlib import Path
from typing import Any

import pytest
import yaml

from nfl_lake.bronze.streams.config import load_streams_catalog, load_watchlist_catalog
from nfl_lake.bronze.streams.runner import (
    get_market_streams_status,
    run_backfill,
    run_capture,
    run_compact,
)
from nfl_lake.bronze.streams.sources.polymarket import (
    compute_books_batch_request_key,
    parse_clob_token_ids,
)
from nfl_lake.bronze.streams.spool import StreamSpool
from nfl_lake.platform.query import connect_lake, run_read_only_query
from nfl_lake.platform.store import LakeStore


@pytest.fixture
def lake(tmp_path: Path) -> LakeStore:
    return LakeStore(tmp_path / "lake")


class FakeClock:
    """Deterministic monotonic/UTC clock with sleep tracking."""

    def __init__(self, start_utc: datetime | None = None, start_mono: float = 1000.0) -> None:
        self.utc = start_utc or datetime(2026, 12, 4, 15, 0, 0, tzinfo=UTC)
        self.mono = start_mono
        self.sleeps: list[float] = []

    def monotonic(self) -> float:
        return self.mono

    def utc_now(self) -> datetime:
        return self.utc

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.advance(seconds)

    def advance(self, seconds: float) -> None:
        self.mono += seconds
        self.utc = self.utc + timedelta(seconds=seconds)


class FakeHttpResponse(io.BytesIO):
    """In-memory HTTP response stream."""

    def __init__(self, body: bytes, *, status: int = 200, headers: dict[str, str] | None = None) -> None:
        super().__init__(body)
        self.status = status
        self.headers = dict(headers or {})


def make_http_error(
    url: str, status: int, body: bytes = b"", headers: dict[str, str] | None = None
) -> urllib.error.HTTPError:
    message = Message()
    for key, value in (headers or {}).items():
        message[key] = value
    return urllib.error.HTTPError(url, status, f"HTTP {status}", message, io.BytesIO(body))


def json_response(payload: object, *, headers: dict[str, str] | None = None) -> FakeHttpResponse:
    return FakeHttpResponse(json.dumps(payload).encode("utf-8"), status=200, headers=headers)


class RecordedRequest:
    """Captured HTTP request metadata from in-memory `open_url`."""

    def __init__(self, request: Any) -> None:
        self.url: str = request.full_url
        self.method: str = request.get_method()
        self.headers: dict[str, str] = {key.lower(): value for key, value in request.header_items()}
        self.body: bytes | None = request.data
        parsed = urllib.parse.urlsplit(self.url)
        self.host: str = parsed.netloc
        self.path: str = parsed.path
        self.query: dict[str, list[str]] = urllib.parse.parse_qs(parsed.query)


class InMemoryMarketRouter:
    """Configurable offline HTTP router covering Bovada, Kalshi, and Polymarket endpoints."""

    def __init__(self) -> None:
        self.requests: list[RecordedRequest] = []
        self.bovada_payload: object = [
            {
                "events": [
                    {
                        "id": "evt_kc_lac",
                        "numMarkets": 42,
                        "displayGroups": [
                            {
                                "id": "dg_main",
                                "markets": [{"id": "mkt_ml", "outcomes": [{"id": "o1"}]}],
                            }
                        ],
                    }
                ]
            }
        ]
        self.bovada_status: int = 200
        self.kalshi_series: list[dict[str, object]] = [
            {"ticker": "KXNFLGAME", "category": "Sports"},
            {"ticker": "KXNFLSPREAD", "category": "Sports"},
            {"ticker": "KXMVE_NFL_PARLAY", "category": "Sports"},
            {"ticker": "KXNBAGAME", "category": "Sports"},
        ]
        self.kalshi_open_markets: dict[str, list[dict[str, object]]] = {
            "KXNFLGAME": [
                {"ticker": "KXNFLGAME-26DEC06-KC-LAC", "series_ticker": "KXNFLGAME"},
                {"ticker": "KXMVE_EXCLUDED", "series_ticker": "KXNFLGAME"},
            ],
            "KXNFLSPREAD": [
                {"ticker": "KXNFLSPREAD-26DEC06-KC-3", "series_ticker": "KXNFLSPREAD"},
            ],
        }
        self.kalshi_open_pages: dict[str, list[dict[str, object]]] = {}
        self.kalshi_settled_markets: dict[str, list[dict[str, object]]] = {
            "KXNFLGAME": [{"ticker": "KXNFLGAME-26NOV30-DET-CHI"}],
            "KXNFLSPREAD": [],
        }
        self.kalshi_orderbooks: dict[str, dict[str, object]] = {}
        self.kalshi_candlesticks: dict[str, list[dict[str, object]]] = {}
        self.polymarket_open_events: list[dict[str, object]] = [
            {
                "id": "poly_evt_1",
                "active": True,
                "closed": False,
                "markets": [
                    {
                        "conditionId": "cond_1",
                        "active": True,
                        "closed": False,
                        "enableOrderBook": True,
                        "clobTokenIds": ["tok_list_1", "tok_list_2"],
                    },
                    {
                        "conditionId": "cond_2",
                        "active": True,
                        "closed": False,
                        "enableOrderBook": True,
                        "clobTokenIds": '["tok_str_3", "tok_str_4"]',
                    },
                    {
                        "conditionId": "cond_disabled_book",
                        "active": True,
                        "closed": False,
                        "enableOrderBook": False,
                        "clobTokenIds": ["tok_ignored_book"],
                    },
                    {
                        "conditionId": "cond_closed",
                        "active": True,
                        "closed": True,
                        "enableOrderBook": True,
                        "clobTokenIds": ["tok_ignored_closed"],
                    },
                ],
            },
            {
                "id": "poly_evt_inactive",
                "active": False,
                "closed": False,
                "markets": [
                    {
                        "conditionId": "cond_inactive",
                        "active": False,
                        "closed": False,
                        "enableOrderBook": True,
                        "clobTokenIds": ["tok_ignored_inactive"],
                    }
                ],
            },
        ]
        self.polymarket_closed_events: list[dict[str, object]] = [
            {
                "id": "poly_closed_evt_1",
                "active": False,
                "closed": True,
                "markets": [
                    {
                        "conditionId": "cond_closed_1",
                        "active": False,
                        "closed": True,
                        "enableOrderBook": True,
                        "clobTokenIds": ["tok_closed_1"],
                    }
                ],
            }
        ]
        self.polymarket_books_etag: str | None = None
        self.polymarket_fail_on_if_none_match_post: bool = True
        self.enable_conditional_304: bool = False
        self.kalshi_status_by_path: dict[str, int] = {}
        self.polymarket_status_by_path: dict[str, int] = {}

    def requests_for_host(self, host: str) -> list[RecordedRequest]:
        return [req for req in self.requests if req.host == host]

    def open_url(self, request: Any, timeout: float) -> Any:
        rec = RecordedRequest(request)
        self.requests.append(rec)

        if "bovada.lv" in rec.host:
            if self.bovada_status != 200:
                raise make_http_error(rec.url, self.bovada_status, b"bovada error")
            return json_response(self.bovada_payload)

        if "kalshi.com" in rec.host:
            return self.handle_kalshi(rec)

        if "polymarket.com" in rec.host:
            return self.handle_polymarket(rec)

        raise make_http_error(rec.url, 404, b"unknown host")

    def handle_kalshi(self, rec: RecordedRequest) -> FakeHttpResponse:
        for suffix, code in self.kalshi_status_by_path.items():
            if rec.path.endswith(suffix):
                raise make_http_error(rec.url, code, b"kalshi error")
        if self.enable_conditional_304 and rec.headers.get("if-none-match") == '"etag-v1"':
            raise make_http_error(rec.url, 304, headers={"ETag": '"etag-v1"'})
        headers = {"ETag": '"etag-v1"'} if self.enable_conditional_304 else None
        if rec.path.endswith("/series"):
            return json_response({"series": self.kalshi_series}, headers=headers)
        if rec.path.endswith("/markets"):
            series_ticker = rec.query.get("series_ticker", [""])[0]
            status = rec.query.get("status", ["open"])[0]
            if status == "settled":
                return json_response({"markets": self.kalshi_settled_markets.get(series_ticker, [])}, headers=headers)
            if series_ticker in self.kalshi_open_pages:
                cursor = rec.query.get("cursor", [None])[0]
                pages = self.kalshi_open_pages[series_ticker]
                idx = int(cursor) if cursor is not None else 0
                return json_response(pages[idx], headers=headers)
            return json_response({"markets": self.kalshi_open_markets.get(series_ticker, [])}, headers=headers)
        if rec.path.endswith("/orderbook"):
            ticker = rec.path.split("/")[-2]
            default_book = {"orderbook_fp": {"yes_dollars": [["0.55", "100"]], "no_dollars": [["0.45", "120"]]}}
            return json_response(self.kalshi_orderbooks.get(ticker, default_book), headers=headers)
        if rec.path.endswith("/candlesticks"):
            ticker = rec.path.split("/")[-2]
            default_candles = [{"end_period_ts": 1796390400, "price": {"close": 54}}]
            return json_response(
                {"candlesticks": self.kalshi_candlesticks.get(ticker, default_candles)}, headers=headers
            )
        raise make_http_error(rec.url, 404, b"unknown kalshi path")

    def handle_polymarket(self, rec: RecordedRequest) -> FakeHttpResponse:
        for path_key, code in self.polymarket_status_by_path.items():
            if rec.path == path_key:
                raise make_http_error(rec.url, code, b"polymarket error")
        if self.enable_conditional_304 and rec.method == "GET" and rec.headers.get("if-none-match") == '"etag-v1"':
            raise make_http_error(rec.url, 304, headers={"ETag": '"etag-v1"'})
        headers = {"ETag": '"etag-v1"'} if self.enable_conditional_304 else None
        if rec.host == "gamma-api.polymarket.com" and rec.path == "/events":
            closed = rec.query.get("closed", ["false"])[0] == "true"
            offset = int(rec.query.get("offset", ["0"])[0])
            if offset > 0:
                return json_response([], headers=headers)
            return json_response(
                self.polymarket_closed_events if closed else self.polymarket_open_events, headers=headers
            )
        if rec.host == "clob.polymarket.com" and rec.path == "/books":
            assert rec.method == "POST"
            if self.polymarket_fail_on_if_none_match_post:
                assert "if-none-match" not in rec.headers
            items = json.loads((rec.body or b"[]").decode("utf-8"))
            books = [
                {"asset_id": entry["token_id"], "bids": [{"price": "0.51"}], "asks": [{"price": "0.52"}]}
                for entry in items
            ]
            book_headers = {"ETag": self.polymarket_books_etag} if self.polymarket_books_etag else None
            return json_response(books, headers=book_headers)
        if rec.host == "clob.polymarket.com" and rec.path == "/prices-history":
            return json_response({"history": [{"t": 1796386800, "p": 0.53}]}, headers=headers)
        if rec.host == "data-api.polymarket.com" and rec.path == "/v2/trades":
            return json_response({"data": [{"id": "poly_evt_1", "volume": 1000}]}, headers=headers)
        raise make_http_error(rec.url, 404, b"unknown polymarket path")


def test_bovada_empty_valid_display_groups_shared_auto_fetch_and_noop_backfill(lake: LakeStore) -> None:
    router = InMemoryMarketRouter()
    clock = FakeClock()

    # Non-empty coupon with numMarkets != len(embedded markets) succeeds when displayGroups are non-empty.
    first_summary = run_capture(
        lake,
        job="snapshot",
        sources=["bovada"],
        open_url=router.open_url,
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
        sleep_fn=clock.sleep,
    )
    assert not first_summary.has_errors
    assert first_summary.outcomes[0].capture_status == "ok"
    assert first_summary.outcomes[0].completeness_status == "complete"
    assert first_summary.outcomes[0].item_count == 1
    assert len(router.requests_for_host("www.bovada.lv")) == 1

    spool = StreamSpool(lake)
    coupon_url = router.requests[0].url
    baseline_state = spool.get_endpoint_state("bovada", "coupon", coupon_url)
    assert baseline_state is not None
    assert baseline_state.last_schema_json is not None
    baseline_schema_json = baseline_state.last_schema_json
    baseline_fp = baseline_state.last_schema_fingerprint

    # Empty {} and [] are valid complete responses and preserve the non-empty schema baseline without drift.
    for empty_body in ({}, []):
        clock.advance(60.0)
        router.bovada_payload = empty_body
        empty_summary = run_capture(
            lake,
            job="depth",
            sources=["bovada"],
            open_url=router.open_url,
            clock=clock.monotonic,
            utc_clock=clock.utc_now,
            sleep_fn=clock.sleep,
        )
        assert empty_summary.outcomes[0].capture_status == "ok"
        assert empty_summary.outcomes[0].completeness_status == "complete"
        assert empty_summary.outcomes[0].item_count == 0
        assert empty_summary.outcomes[0].drift_count == 0
        preserved = spool.get_endpoint_state("bovada", "coupon", coupon_url)
        assert preserved is not None
        assert preserved.last_schema_json == baseline_schema_json
        assert preserved.last_schema_fingerprint == baseline_fp

    # Missing displayGroups marks completeness_status="partial".
    clock.advance(60.0)
    router.bovada_payload = [{"events": [{"id": "evt_no_groups", "displayGroups": []}]}]
    partial_summary = run_capture(
        lake,
        job="catalog",
        sources=["bovada"],
        open_url=router.open_url,
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
        sleep_fn=clock.sleep,
    )
    assert partial_summary.outcomes[0].capture_status == "partial"
    assert partial_summary.outcomes[0].completeness_status == "partial"

    # When both snapshot & depth are due in --auto (and catalog is not due), Bovada shares a single HTTP fetch.
    clock.advance(2000.0)
    router.bovada_payload = [{"events": [{"id": "evt_2", "displayGroups": [{"id": "dg2"}]}]}]
    before_auto_reqs = len(router.requests)
    auto_summary = run_capture(
        lake,
        auto=True,
        sources=["bovada"],
        open_url=router.open_url,
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
        sleep_fn=clock.sleep,
    )
    assert len(router.requests) - before_auto_reqs == 1
    assert set(auto_summary.outcomes[0].job_names) == {"snapshot", "depth"}
    assert auto_summary.outcomes[0].request_count == 1

    # Backfill is a clean no-op for Bovada.
    bf_summary = run_backfill(
        lake,
        sources=["bovada"],
        open_url=router.open_url,
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
        sleep_fn=clock.sleep,
    )
    assert bf_summary.outcomes[0].backfill_status == "no_op"
    assert bf_summary.outcomes[0].request_count == 0
    assert bf_summary.outcomes[0].written_backfill_rows == 0


def test_kalshi_series_filtering_pagination_depth_cap_and_incremental_backfill(lake: LakeStore, tmp_path: Path) -> None:
    router = InMemoryMarketRouter()
    clock = FakeClock()

    # Configure watchlist with max_depth_markets=2; KXMVE* in /series & /markets must be filtered out.
    watchlist_data = load_watchlist_catalog().model_dump(mode="json")
    watchlist_data["kalshi"]["max_depth_markets"] = 2
    watchlist_path = tmp_path / "watchlist.yml"
    watchlist_path.write_text(yaml.safe_dump(watchlist_data), encoding="utf-8")

    # Cursor pagination across 2 pages for KXNFLGAME + 3 open markets across series.
    router.kalshi_open_pages["KXNFLGAME"] = [
        {
            "markets": [
                {"ticker": "KXNFLGAME-M1"},
                {"ticker": "KXNFLGAME-M2"},
                {"ticker": "KXMVE-SKIP-M"},
            ],
            "cursor": "1",
        },
        {
            "markets": [
                {"ticker": "KXNFLGAME-M3"},
            ],
            "cursor": "",
        },
    ]
    router.kalshi_open_markets["KXNFLSPREAD"] = [{"ticker": "KXNFLSPREAD-M4"}]

    # Running --job depth from cold spool auto-discovers catalog -> snapshot -> depth, capped at 2 orderbooks.
    depth_summary = run_capture(
        lake,
        job="depth",
        sources=["kalshi"],
        watchlist_path=watchlist_path,
        open_url=router.open_url,
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
        sleep_fn=clock.sleep,
    )
    assert not depth_summary.has_errors
    assert depth_summary.outcomes[0].capture_status == "ok"

    kalshi_reqs = router.requests_for_host("api.elections.kalshi.com")
    series_reqs = [r for r in kalshi_reqs if r.path.endswith("/series")]
    market_reqs = [r for r in kalshi_reqs if r.path.endswith("/markets")]
    book_reqs = [r for r in kalshi_reqs if r.path.endswith("/orderbook")]

    assert len(series_reqs) == 1
    assert series_reqs[0].query.get("category") == ["Sports"]
    # Only KXNFLGAME and KXNFLSPREAD queried (not KXMVE_* or KXNBAGAME), with cursor pagination on KXNFLGAME.
    assert len(market_reqs) == 3
    assert all(r.query["series_ticker"][0].startswith("KXNFL") for r in market_reqs)
    assert len(book_reqs) == 2

    # Incremental backfill fetches settled markets and candlesticks, exercising rate-limit token bucket sleeps.
    clock.advance(5.0)
    bf_start_utc = clock.utc
    bf_summary = run_backfill(
        lake,
        sources=["kalshi"],
        watchlist_path=watchlist_path,
        open_url=router.open_url,
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
        sleep_fn=clock.sleep,
    )
    assert not bf_summary.has_errors
    bf_outcome = bf_summary.outcomes[0]
    assert bf_outcome.backfill_status == "ok"
    assert bf_outcome.written_backfill_rows >= 3
    assert any(s > 0 for s in clock.sleeps)

    candle_reqs = [r for r in router.requests_for_host("api.elections.kalshi.com") if r.path.endswith("/candlesticks")]
    assert len(candle_reqs) >= 1
    assert "period_interval" in candle_reqs[0].query

    # Repeat backfill at the same end_ts skips candlesticks whose cursor == end_ts.
    before_repeat = len(router.requests)
    repeat_bf = run_backfill(
        lake,
        sources=["kalshi"],
        watchlist_path=watchlist_path,
        open_url=router.open_url,
        clock=clock.monotonic,
        now_utc=bf_start_utc,
        sleep_fn=clock.sleep,
    )
    repeat_candles = [r for r in router.requests[before_repeat:] if r.path.endswith("/candlesticks")]
    assert repeat_candles == []
    assert not repeat_bf.has_errors


def test_polymarket_filtering_token_parsing_chunked_books_post_and_backfill(lake: LakeStore, tmp_path: Path) -> None:
    assert parse_clob_token_ids(["t1", "t2"]) == ["t1", "t2"]
    assert parse_clob_token_ids('["t3", "t4"]') == ["t3", "t4"]
    assert parse_clob_token_ids(None) == []
    assert parse_clob_token_ids("[invalid json") == []
    assert parse_clob_token_ids("tok_a, tok_b") == ["tok_a", "tok_b"]

    router = InMemoryMarketRouter()
    clock = FakeClock()

    # Build 120 active orderbook-enabled tokens (mixed list & stringified clobTokenIds) to test chunking by 50.
    markets_120: list[dict[str, object]] = []
    for idx in range(60):
        t_a = f"tok_{idx:03d}_a"
        t_b = f"tok_{idx:03d}_b"
        clob_val: object = [t_a, t_b] if idx % 2 == 0 else json.dumps([t_a, t_b])
        markets_120.append(
            {
                "conditionId": f"cond_{idx}",
                "active": True,
                "closed": False,
                "enableOrderBook": True,
                "clobTokenIds": clob_val,
            }
        )
    markets_120.append(
        {
            "conditionId": "cond_no_book",
            "active": True,
            "closed": False,
            "enableOrderBook": False,
            "clobTokenIds": ["tok_should_not_appear"],
        }
    )
    router.polymarket_open_events = [
        {"id": "poly_nfl_big", "active": True, "closed": False, "markets": markets_120},
    ]
    router.polymarket_books_etag = '"books-etag-1"'

    watchlist_chunk = load_watchlist_catalog().model_dump(mode="json")
    watchlist_chunk["polymarket"]["books_batch_size"] = 50
    watchlist_chunk["polymarket"]["depth_yes_token_only"] = False
    watchlist_chunk_path = tmp_path / "watchlist_chunk50.yml"
    watchlist_chunk_path.write_text(yaml.safe_dump(watchlist_chunk), encoding="utf-8")

    depth_summary = run_capture(
        lake,
        job="depth",
        sources=["polymarket"],
        watchlist_path=watchlist_chunk_path,
        open_url=router.open_url,
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
        sleep_fn=clock.sleep,
    )
    assert not depth_summary.has_errors
    post_reqs = [r for r in router.requests if r.host == "clob.polymarket.com" and r.path == "/books"]
    assert len(post_reqs) == 3
    batch_lengths = [len(json.loads((r.body or b"[]").decode("utf-8"))) for r in post_reqs]
    assert batch_lengths == [50, 50, 20]
    for post_req in post_reqs:
        tokens_sent = [item["token_id"] for item in json.loads((post_req.body or b"[]").decode("utf-8"))]
        assert "tok_should_not_appear" not in tokens_sent

    clock.advance(60.0)
    repeat_depth = run_capture(
        lake,
        job="depth",
        sources=["polymarket"],
        watchlist_path=watchlist_chunk_path,
        open_url=router.open_url,
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
        sleep_fn=clock.sleep,
    )
    assert not repeat_depth.has_errors
    assert len([r for r in router.requests if r.path == "/books"]) == 6

    # Deterministic request key for sorted batch.
    assert compute_books_batch_request_key(["b", "a"]) == compute_books_batch_request_key(["a", "b"])

    # Backfill: closed=true sweep + prices-history + data-api/v2 with pinned event_id.
    watchlist_data = load_watchlist_catalog().model_dump(mode="json")
    watchlist_data["polymarket"]["pinned_event_ids"] = ["poly_pinned_1"]
    watchlist_path = tmp_path / "watchlist_poly.yml"
    watchlist_path.write_text(yaml.safe_dump(watchlist_data), encoding="utf-8")

    clock.advance(60.0)
    bf_summary = run_backfill(
        lake,
        sources=["polymarket"],
        watchlist_path=watchlist_path,
        open_url=router.open_url,
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
        sleep_fn=clock.sleep,
    )
    assert not bf_summary.has_errors
    bf_outcome = bf_summary.outcomes[0]
    assert bf_outcome.backfill_status == "ok"
    assert bf_outcome.written_backfill_rows >= 3

    closed_gamma_reqs = [
        r for r in router.requests if r.host == "gamma-api.polymarket.com" and r.query.get("closed") == ["true"]
    ]
    prices_reqs = [r for r in router.requests if r.path == "/prices-history"]
    data_api_reqs = [r for r in router.requests if r.host == "data-api.polymarket.com" and r.path == "/v2/trades"]
    assert len(closed_gamma_reqs) == 1
    assert len(prices_reqs) >= 1
    assert len(data_api_reqs) == 1
    assert data_api_reqs[0].query.get("event_id") == ["poly_pinned_1"]


def test_runner_source_isolation_403_cooldown_lock_containment_compact_and_status(lake: LakeStore) -> None:
    router = InMemoryMarketRouter()
    clock = FakeClock()

    # Lock bovada externally; kalshi and polymarket must still run cleanly.
    with lake.acquire_lock("bovada"):
        locked_summary = run_capture(
            lake,
            job="catalog",
            open_url=router.open_url,
            clock=clock.monotonic,
            utc_clock=clock.utc_now,
            sleep_fn=clock.sleep,
        )
    by_source = {o.source_name: o for o in locked_summary.outcomes}
    assert by_source["bovada"].capture_status == "locked"
    assert by_source["kalshi"].capture_status == "ok"
    assert by_source["polymarket"].capture_status == "ok"
    assert router.requests_for_host("www.bovada.lv") == []

    # Trigger 403 cooldown on bovada; kalshi and polymarket must still succeed.
    clock.advance(60.0)
    router.bovada_status = 403
    cooldown_summary = run_capture(
        lake,
        job="snapshot",
        open_url=router.open_url,
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
        sleep_fn=clock.sleep,
    )
    by_source_cd = {o.source_name: o for o in cooldown_summary.outcomes}
    assert by_source_cd["bovada"].capture_status == "cooldown"
    assert by_source_cd["bovada"].cooldown_until_utc is not None
    assert len(router.requests_for_host("www.bovada.lv")) == 1
    assert by_source_cd["kalshi"].capture_status == "ok"
    assert by_source_cd["polymarket"].capture_status == "ok"

    # Second run during cooldown window skips bovada without issuing any HTTP request.
    clock.advance(60.0)
    before_second = len(router.requests_for_host("www.bovada.lv"))
    second_summary = run_capture(
        lake,
        job="depth",
        open_url=router.open_url,
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
        sleep_fn=clock.sleep,
    )
    by_source_second = {o.source_name: o for o in second_summary.outcomes}
    assert by_source_second["bovada"].capture_status == "cooldown"
    assert len(router.requests_for_host("www.bovada.lv")) == before_second
    assert by_source_second["kalshi"].capture_status == "ok"
    assert by_source_second["polymarket"].capture_status == "ok"

    # Status before compaction shows uncompacted rows and bovada cooldown.
    pre_status = get_market_streams_status(lake, now_utc=clock.utc)
    assert pre_status.spool_exists is True
    assert pre_status.uncompacted_observations > 0
    assert pre_status.uncompacted_dlq == 1
    assert pre_status.sources["bovada"].cooldown_until_utc is not None

    # Compact open hour and verify compacted counts & DuckDB view queryability.
    compact_res = run_compact(lake, include_open_hour=True, now_utc=clock.utc)
    assert compact_res.table_row_counts["observations"] == pre_status.uncompacted_observations
    assert compact_res.table_row_counts["dlq"] == 1

    post_status = get_market_streams_status(lake, now_utc=clock.utc)
    assert post_status.uncompacted_observations == 0
    assert post_status.uncompacted_dlq == 0
    assert post_status.sources["kalshi"].compacted_observation_files >= 1
    assert post_status.sources["kalshi"].latest_compacted_hour == "2026-12-04T15"

    with connect_lake(lake.root_dir) as conn:
        counts = run_read_only_query(
            conn,
            "SELECT source_name, count(*) FROM bronze_markets.observations GROUP BY source_name ORDER BY source_name",
        )
        obs_by_source = dict(counts.rows)
        assert set(obs_by_source) == {"kalshi", "polymarket"}
        assert obs_by_source["kalshi"] >= 3
        assert obs_by_source["polymarket"] >= 3
        assert sum(obs_by_source.values()) == compact_res.table_row_counts["observations"]
        dlq_rows = run_read_only_query(conn, "SELECT source_name, http_status FROM bronze_markets.dlq")
        assert dlq_rows.rows == (("bovada", 403),)

    # Verify SQLite spool has zero leftover uncompacted observations.
    conn_sql = sqlite3.connect(lake.markets_spool_db_path)
    try:
        rem = conn_sql.execute("SELECT count(*) FROM spooled_observations WHERE compacted = 0").fetchone()[0]
        assert rem == 0
    finally:
        conn_sql.close()


def test_runner_rejects_invalid_args_and_handles_disabled_sources(lake: LakeStore, tmp_path: Path) -> None:
    router = InMemoryMarketRouter()
    clock = FakeClock()

    with pytest.raises(ValueError):
        run_capture(lake, auto=True, job="catalog", open_url=router.open_url)
    with pytest.raises(ValueError):
        run_capture(lake, auto=False, job=None, open_url=router.open_url)
    with pytest.raises(ValueError):
        run_capture(lake, job="invalid_job", open_url=router.open_url)

    streams_data = load_streams_catalog().model_dump(mode="json")
    streams_data["sources"]["bovada"]["enabled"] = False
    custom_streams_path = tmp_path / "streams_disabled_bovada.yml"
    custom_streams_path.write_text(yaml.safe_dump(streams_data), encoding="utf-8")

    summary = run_capture(
        lake,
        job="catalog",
        sources=["bovada", "kalshi"],
        streams_catalog_path=custom_streams_path,
        open_url=router.open_url,
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
        sleep_fn=clock.sleep,
    )
    by_src = {o.source_name: o for o in summary.outcomes}
    assert by_src["bovada"].capture_status == "disabled"
    assert by_src["kalshi"].capture_status == "ok"
    assert router.requests_for_host("www.bovada.lv") == []


def test_kalshi_and_polymarket_backfill_304_skips_duplicate_rows_and_counts_not_modified(lake: LakeStore) -> None:
    router = InMemoryMarketRouter()
    router.enable_conditional_304 = True
    clock = FakeClock()

    cap_summary = run_capture(
        lake,
        job="catalog",
        sources=["kalshi", "polymarket"],
        open_url=router.open_url,
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
        sleep_fn=clock.sleep,
    )
    assert not cap_summary.has_errors

    clock.advance(60.0)
    first_bf = run_backfill(
        lake,
        sources=["kalshi", "polymarket"],
        open_url=router.open_url,
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
        sleep_fn=clock.sleep,
    )
    assert not first_bf.has_errors
    first_by_src = {o.source_name: o for o in first_bf.outcomes}
    assert first_by_src["kalshi"].written_backfill_rows >= 2
    assert first_by_src["polymarket"].written_backfill_rows >= 3

    conn = sqlite3.connect(lake.markets_spool_db_path)
    try:
        initial_bf_count = conn.execute("SELECT count(*) FROM spooled_backfill").fetchone()[0]
    finally:
        conn.close()

    # Second run advances clock so candlesticks/prices-history/data-api/v2 issue conditional GETs and receive 304.
    clock.advance(120.0)
    second_bf = run_backfill(
        lake,
        sources=["kalshi", "polymarket"],
        open_url=router.open_url,
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
        sleep_fn=clock.sleep,
    )
    assert not second_bf.has_errors
    second_by_src = {o.source_name: o for o in second_bf.outcomes}
    assert second_by_src["kalshi"].backfill_status == "ok"
    assert second_by_src["kalshi"].written_backfill_rows == 0
    assert second_by_src["polymarket"].backfill_status == "ok"
    assert second_by_src["polymarket"].written_backfill_rows == 0

    conn = sqlite3.connect(lake.markets_spool_db_path)
    try:
        after_bf_count = conn.execute("SELECT count(*) FROM spooled_backfill").fetchone()[0]
        cycle_rows = conn.execute(
            """
            SELECT source_name, not_modified_count
            FROM spooled_cycles
            WHERE job_name = 'backfill'
            ORDER BY finished_at_utc, source_name
            """
        ).fetchall()
    finally:
        conn.close()

    assert after_bf_count == initial_bf_count
    latest_not_modified = {str(src): int(cnt) for src, cnt in cycle_rows[-2:]}
    assert latest_not_modified["kalshi"] > 0
    assert latest_not_modified["polymarket"] > 0


def test_kalshi_and_polymarket_preserve_cursor_on_500_and_propagate_discovery_errors(
    lake: LakeStore, tmp_path: Path
) -> None:
    router = InMemoryMarketRouter()
    clock = FakeClock()

    # Prime catalog + snapshot caches for both Kalshi and Polymarket.
    primed = run_capture(
        lake,
        job="snapshot",
        sources=["kalshi", "polymarket"],
        open_url=router.open_url,
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
        sleep_fn=clock.sleep,
    )
    assert not primed.has_errors

    spool = StreamSpool(lake)
    kalshi_cat_before = spool.get_endpoint_state("kalshi", "series", "catalog")
    kalshi_snap_before = spool.get_endpoint_state("kalshi", "markets", "snapshot_cache")
    poly_cat_before = spool.get_endpoint_state("polymarket", "events", "catalog")
    poly_snap_before = spool.get_endpoint_state("polymarket", "events", "snapshot_cache")
    assert kalshi_cat_before is not None and kalshi_cat_before.last_cursor is not None
    assert kalshi_snap_before is not None and kalshi_snap_before.last_cursor is not None
    assert poly_cat_before is not None and poly_cat_before.last_cursor is not None
    assert poly_snap_before is not None and poly_snap_before.last_cursor is not None

    # Now fail catalog & snapshot endpoints with HTTP 500; cached cursors must be preserved.
    clock.advance(60.0)
    router.kalshi_status_by_path = {"/series": 500, "/markets": 500}
    router.polymarket_status_by_path = {"/events": 500}

    cat_500 = run_capture(
        lake,
        job="catalog",
        sources=["kalshi", "polymarket"],
        open_url=router.open_url,
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
        sleep_fn=clock.sleep,
    )
    assert cat_500.has_errors
    for outcome in cat_500.outcomes:
        assert outcome.capture_status == "error"
        assert outcome.completeness_status == "partial"

    snap_500 = run_capture(
        lake,
        job="snapshot",
        sources=["kalshi", "polymarket"],
        open_url=router.open_url,
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
        sleep_fn=clock.sleep,
    )
    assert snap_500.has_errors
    for outcome in snap_500.outcomes:
        assert outcome.capture_status == "error"
        assert outcome.completeness_status == "partial"

    kalshi_cat_after = spool.get_endpoint_state("kalshi", "series", "catalog")
    kalshi_snap_after = spool.get_endpoint_state("kalshi", "markets", "snapshot_cache")
    poly_cat_after = spool.get_endpoint_state("polymarket", "events", "catalog")
    poly_snap_after = spool.get_endpoint_state("polymarket", "events", "snapshot_cache")
    assert kalshi_cat_after is not None and kalshi_cat_after.last_cursor == kalshi_cat_before.last_cursor
    assert kalshi_snap_after is not None and kalshi_snap_after.last_cursor == kalshi_snap_before.last_cursor
    assert poly_cat_after is not None and poly_cat_after.last_cursor == poly_cat_before.last_cursor
    assert poly_snap_after is not None and poly_snap_after.last_cursor == poly_snap_before.last_cursor

    # On a fresh lake, non-cooldown discovery HTTP 500 errors during depth/snapshot must propagate error/partial status.
    fresh_lake = LakeStore(tmp_path / "fresh_discovery_500")
    fresh_router = InMemoryMarketRouter()
    fresh_router.kalshi_status_by_path = {"/series": 500}
    fresh_router.polymarket_status_by_path = {"/events": 500}

    depth_500 = run_capture(
        fresh_lake,
        job="depth",
        sources=["kalshi", "polymarket"],
        open_url=fresh_router.open_url,
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
        sleep_fn=clock.sleep,
    )
    assert depth_500.has_errors
    depth_by_src = {o.source_name: o for o in depth_500.outcomes}
    assert depth_by_src["kalshi"].capture_status == "error"
    assert depth_by_src["kalshi"].completeness_status == "partial"
    assert depth_by_src["kalshi"].error_count >= 1
    assert depth_by_src["polymarket"].capture_status == "error"
    assert depth_by_src["polymarket"].completeness_status == "partial"
    assert depth_by_src["polymarket"].error_count >= 1

    poly_snap_fresh = LakeStore(tmp_path / "fresh_poly_snap_500")
    poly_snap_500 = run_capture(
        poly_snap_fresh,
        job="snapshot",
        sources=["polymarket"],
        open_url=fresh_router.open_url,
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
        sleep_fn=clock.sleep,
    )
    assert poly_snap_500.has_errors
    assert poly_snap_500.outcomes[0].capture_status == "error"
    assert poly_snap_500.outcomes[0].completeness_status == "partial"
    assert poly_snap_500.outcomes[0].error_count >= 1


def test_kalshi_snapshot_series_scoping_and_volume_ranked_depth_and_polymarket_yes_only(
    lake: LakeStore, tmp_path: Path
) -> None:
    router = InMemoryMarketRouter()
    clock = FakeClock(datetime(2026, 12, 4, 18, 0, 0, tzinfo=UTC))

    router.kalshi_series = [
        {"ticker": "KXNFLGAME", "category": "Sports"},
        {"ticker": "KXNFLRECYDS", "category": "Sports"},
        {"ticker": "KXNFLRECYDSPROT", "category": "Sports"},
        {"ticker": "KXNFLWPMOTY", "category": "Sports"},
    ]
    router.kalshi_open_markets = {
        "KXNFLGAME": [
            {
                "ticker": "KXNFLGAME-26DEC06CINCLE-CIN",
                "series_ticker": "KXNFLGAME",
                "volume_24h_fp": "1250.5",
                "volume_fp": "5000.0",
                "close_time": "2026-12-06T18:00:00Z",
            },
            {
                "ticker": "KXNFLGAME-26DEC06DETATL-DET",
                "series_ticker": "KXNFLGAME",
                "volume_24h_fp": "0.0",
                "volume_fp": "0.0",
                "close_time": "2026-12-06T18:00:00Z",
            },
            {
                "ticker": "KXNFLGAME-27JAN10FUTURE-KC",
                "series_ticker": "KXNFLGAME",
                "volume_24h_fp": "9999.0",
                "volume_fp": "9999.0",
                "close_time": "2027-01-10T18:00:00Z",
            },
        ],
        "KXNFLRECYDS": [
            {
                "ticker": "KXNFLRECYDS-26DEC06CINCLE-CHASE-100",
                "series_ticker": "KXNFLRECYDS",
                "volume_24h_fp": "4200.0",
                "volume_fp": "6000.0",
                "close_time": "2026-12-06T18:00:00Z",
            },
        ],
        "KXNFLRECYDSPROT": [
            {
                "ticker": "KXNFLRECYDSPROT-26DEC06CINCLE-CHASE-100",
                "series_ticker": "KXNFLRECYDSPROT",
                "volume_24h_fp": "9000.0",
                "volume_fp": "9000.0",
                "close_time": "2026-12-06T18:00:00Z",
            },
        ],
        "KXNFLWPMOTY": [
            {
                "ticker": "KXNFLWPMOTY-27-TKELCE87",
                "series_ticker": "KXNFLWPMOTY",
                "volume_24h_fp": "800.0",
                "volume_fp": "800.0",
                "close_time": "2028-02-28T15:00:00Z",
            },
        ],
    }

    router.polymarket_open_events = [
        {
            "id": "pm_w13_game",
            "slug": "nfl-cin-cle-2026-12-06",
            "startTime": "2026-12-06T18:00:00Z",
            "active": True,
            "closed": False,
            "markets": [
                {
                    "conditionId": "c_liq",
                    "active": True,
                    "closed": False,
                    "enableOrderBook": True,
                    "volumeNum": 24000.0,
                    "bestBid": 0.75,
                    "bestAsk": 0.76,
                    "clobTokenIds": ["tok_yes_liq", "tok_no_liq"],
                },
                {
                    "conditionId": "c_zero_vol",
                    "active": True,
                    "closed": False,
                    "enableOrderBook": True,
                    "volumeNum": 0.0,
                    "bestBid": 0.0,
                    "bestAsk": 1.0,
                    "clobTokenIds": ["tok_yes_dead", "tok_no_dead"],
                },
            ],
        },
        {
            "id": "pm_season_future",
            "slug": "pro-football-2026-27-coach-of-the-year",
            "endDate": "2027-02-15T00:00:00Z",
            "active": True,
            "closed": False,
            "markets": [
                {
                    "conditionId": "c_future",
                    "active": True,
                    "closed": False,
                    "enableOrderBook": True,
                    "volumeNum": 50000.0,
                    "bestBid": 0.40,
                    "bestAsk": 0.42,
                    "clobTokenIds": ["tok_future_yes", "tok_future_no"],
                }
            ],
        },
    ]

    summary = run_capture(
        lake,
        job="depth",
        sources=["kalshi", "polymarket"],
        open_url=router.open_url,
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
        sleep_fn=clock.sleep,
        parallel=True,
    )
    assert not summary.has_errors

    kalshi_market_series = {
        r.query.get("series_ticker", [""])[0]
        for r in router.requests
        if r.host == "api.elections.kalshi.com" and r.path.endswith("/markets")
    }
    assert kalshi_market_series == {"KXNFLGAME", "KXNFLRECYDS"}

    kalshi_ob_tickers = [
        r.path.split("/")[-2]
        for r in router.requests
        if r.host == "api.elections.kalshi.com" and r.path.endswith("/orderbook")
    ]
    assert kalshi_ob_tickers == [
        "KXNFLRECYDS-26DEC06CINCLE-CHASE-100",
        "KXNFLGAME-26DEC06CINCLE-CIN",
    ]

    pm_books_reqs = [r for r in router.requests if r.host == "clob.polymarket.com" and r.path == "/books"]
    assert len(pm_books_reqs) == 1
    sent_tokens = [item["token_id"] for item in json.loads((pm_books_reqs[0].body or b"[]").decode("utf-8"))]
    assert sent_tokens == ["tok_yes_liq"]
