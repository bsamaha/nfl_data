"""Tests for Bovada, Kalshi, Polymarket stream source plugins and runner orchestration."""

from __future__ import annotations

import json
import sqlite3
import threading
import urllib.parse
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
import yaml
from conftest import FakeClock, FakeHttpResponse, json_response, make_http_error

from nfl_lake.bronze.streams.cadence import VolatilityBurstTracker
from nfl_lake.bronze.streams.config import load_streams_catalog, load_watchlist_catalog
from nfl_lake.bronze.streams.runner import (
    BackfillRunSummary,
    CaptureRunSummary,
    get_market_streams_status,
    run_backfill,
    run_capture,
    run_compact,
)
from nfl_lake.bronze.streams.sources.base import (
    BackfillTracker,
    CapturedEndpointResult,
    CompletenessAssessment,
    StreamRunContext,
    capture_endpoint_json,
    save_cached_json_cursor,
)
from nfl_lake.bronze.streams.sources.bovada import BovadaSource
from nfl_lake.bronze.streams.sources.kalshi import KalshiSource, classify_kalshi_market_tier
from nfl_lake.bronze.streams.sources.polymarket import (
    PolymarketSource,
    compute_books_batch_request_key,
    load_polymarket_ws_token_ids,
    parse_clob_token_ids,
)
from nfl_lake.bronze.streams.spool import StreamSpool
from nfl_lake.bronze.streams.transport import HttpTransport
from nfl_lake.platform.query import connect_lake, run_read_only_query
from nfl_lake.platform.sql import ExecutionBudget, use_execution_budget
from nfl_lake.platform.store import LakeStore


@pytest.fixture
def lake(tmp_path: Path) -> LakeStore:
    return LakeStore(tmp_path / "lake")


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
                        "displayGroups": [{"id": "dg_main", "markets": [{"id": "mkt_ml", "outcomes": [{"id": "o1"}]}]}],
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
            "KXNFLSPREAD": [{"ticker": "KXNFLSPREAD-26DEC06-KC-3", "series_ticker": "KXNFLSPREAD"}],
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
        self.polymarket_prices_history_payload: object = {"data": [{"t": 1796386800, "p": 0.53}]}
        self.polymarket_prices_history_statuses: list[int] = []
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
                return json_response(
                    self.kalshi_open_pages[series_ticker][int(cursor) if cursor is not None else 0], headers=headers
                )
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
            limit = int(rec.query.get("limit", ["100"])[0])
            source_events = self.polymarket_closed_events if closed else self.polymarket_open_events
            return json_response(source_events[offset : offset + limit], headers=headers)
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
        if rec.host == "data-api.polymarket.com" and rec.path == "/v2/prices-history":
            if self.polymarket_prices_history_statuses:
                code = self.polymarket_prices_history_statuses.pop(0)
                if code != 200:
                    raise make_http_error(rec.url, code, b"prices history error")
            return json_response(self.polymarket_prices_history_payload, headers=headers)
        if rec.host == "data-api.polymarket.com" and rec.path == "/v2/trades":
            return json_response({"data": [{"id": "poly_evt_1", "volume": 1000}]}, headers=headers)
        raise make_http_error(rec.url, 404, b"unknown polymarket path")


def catalog_with_every_source_on(lake: LakeStore) -> Path:
    catalog_path = lake.root_dir.parent / "streams_every_source_on.yml"
    if not catalog_path.exists():
        streams_data = load_streams_catalog().model_dump(mode="json")
        for source in streams_data["sources"].values():
            source["enabled"] = True
        catalog_path.write_text(yaml.safe_dump(streams_data), encoding="utf-8")
    return catalog_path


def capture(lake: LakeStore, router: InMemoryMarketRouter, clock: FakeClock, **kwargs: Any) -> CaptureRunSummary:
    kwargs.setdefault("streams_catalog_path", catalog_with_every_source_on(lake))
    return run_capture(
        lake,
        open_url=router.open_url,
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
        sleep_fn=clock.sleep,
        **kwargs,
    )


def backfill(lake: LakeStore, router: InMemoryMarketRouter, clock: FakeClock, **kwargs: Any) -> BackfillRunSummary:
    if "now_utc" not in kwargs:
        kwargs["utc_clock"] = clock.utc_now
    kwargs.setdefault("streams_catalog_path", catalog_with_every_source_on(lake))
    return run_backfill(
        lake,
        open_url=router.open_url,
        clock=clock.monotonic,
        sleep_fn=clock.sleep,
        **kwargs,
    )


def write_watchlist(tmp_path: Path, filename: str, **section_updates: dict[str, Any]) -> Path:
    data = load_watchlist_catalog().model_dump(mode="json")
    for section, updates in section_updates.items():
        data[section].update(updates)
    path = tmp_path / filename
    path.write_text(yaml.safe_dump(data), encoding="utf-8")
    return path


def test_bovada_empty_valid_display_groups_shared_auto_fetch_and_noop_backfill(lake: LakeStore) -> None:
    router = InMemoryMarketRouter()
    clock = FakeClock()

    first_summary = capture(lake, router, clock, job="snapshot", sources=["bovada"])
    assert not first_summary.has_errors
    assert first_summary.outcomes[0].capture_status == "ok"
    assert first_summary.outcomes[0].completeness_status == "complete"
    assert first_summary.outcomes[0].item_count == 1
    assert len(router.requests_for_host("www.bovada.lv")) == 1

    spool = StreamSpool(lake)
    coupon_url = router.requests[0].url
    baseline_state = spool.get_endpoint_state("bovada", "coupon", coupon_url)
    assert baseline_state is not None and baseline_state.last_schema_json is not None
    baseline_schema_json = baseline_state.last_schema_json
    baseline_fp = baseline_state.last_schema_fingerprint

    for empty_body in ({}, []):
        clock.advance(60.0)
        router.bovada_payload = empty_body
        empty_summary = capture(lake, router, clock, job="depth", sources=["bovada"])
        assert empty_summary.outcomes[0].capture_status == "ok"
        assert empty_summary.outcomes[0].completeness_status == "complete"
        assert empty_summary.outcomes[0].item_count == 0
        assert empty_summary.outcomes[0].drift_count == 0
        preserved = spool.get_endpoint_state("bovada", "coupon", coupon_url)
        assert preserved is not None
        assert preserved.last_schema_json == baseline_schema_json
        assert preserved.last_schema_fingerprint == baseline_fp

    clock.advance(60.0)
    router.bovada_payload = [{"events": [{"id": "evt_no_groups", "displayGroups": []}]}]
    partial_summary = capture(lake, router, clock, job="catalog", sources=["bovada"])
    assert partial_summary.outcomes[0].capture_status == "partial"
    assert partial_summary.outcomes[0].completeness_status == "partial"

    clock.advance(2000.0)
    router.bovada_payload = [{"events": [{"id": "evt_2", "displayGroups": [{"id": "dg2"}]}]}]
    before_auto_reqs = len(router.requests)
    auto_summary = capture(lake, router, clock, auto=True, sources=["bovada"])
    assert len(router.requests) - before_auto_reqs == 1
    assert set(auto_summary.outcomes[0].job_names) == {"snapshot", "depth"}
    assert auto_summary.outcomes[0].request_count == 1

    bf_summary = backfill(lake, router, clock, sources=["bovada"])
    assert bf_summary.outcomes[0].backfill_status == "no_op"
    assert bf_summary.outcomes[0].request_count == 0
    assert bf_summary.outcomes[0].written_backfill_rows == 0


def test_shipped_catalog_polls_only_bovada_while_kalshi_and_polymarket_are_paused(lake: LakeStore) -> None:
    router = InMemoryMarketRouter()
    clock = FakeClock()

    captured = capture(lake, router, clock, auto=True, streams_catalog_path=None)
    backfilled = backfill(lake, router, clock, streams_catalog_path=None)
    named = capture(lake, router, clock, job="snapshot", sources=["kalshi"], streams_catalog_path=None)

    assert not captured.has_errors and not backfilled.has_errors and not named.has_errors
    assert [outcome.source_name for outcome in captured.outcomes] == ["bovada", "polymarket"]
    assert [outcome.source_name for outcome in backfilled.outcomes] == ["bovada", "polymarket"]
    assert {outcome.capture_status for outcome in named.outcomes} == {"disabled"}
    assert "api.elections.kalshi.com" not in {request.host for request in router.requests}
    assert {"www.bovada.lv", "gamma-api.polymarket.com"} <= {request.host for request in router.requests}

    clock.advance(timedelta(days=2).total_seconds())
    two_days_later = get_market_streams_status(lake, now_utc=clock.utc).sources
    for active in ("bovada", "polymarket"):
        assert two_days_later[active].due_jobs and two_days_later[active].backfill_due
    assert not two_days_later["kalshi"].due_jobs and not two_days_later["kalshi"].backfill_due


def test_kalshi_series_filtering_pagination_depth_cap_and_incremental_backfill(lake: LakeStore, tmp_path: Path) -> None:
    router = InMemoryMarketRouter()
    clock = FakeClock()
    watchlist_path = write_watchlist(tmp_path, "watchlist.yml", kalshi={"max_depth_markets": 2})

    router.kalshi_open_pages["KXNFLGAME"] = [
        {
            "markets": [{"ticker": "KXNFLGAME-M1"}, {"ticker": "KXNFLGAME-M2"}, {"ticker": "KXMVE-SKIP-M"}],
            "cursor": "1",
        },
        {"markets": [{"ticker": "KXNFLGAME-M3"}], "cursor": ""},
    ]
    router.kalshi_open_markets["KXNFLSPREAD"] = [{"ticker": "KXNFLSPREAD-M4"}]

    depth_summary = capture(lake, router, clock, job="depth", sources=["kalshi"], watchlist_path=watchlist_path)
    assert not depth_summary.has_errors
    assert depth_summary.outcomes[0].capture_status == "ok"

    kalshi_reqs = router.requests_for_host("api.elections.kalshi.com")
    series_reqs = [r for r in kalshi_reqs if r.path.endswith("/series")]
    market_reqs = [r for r in kalshi_reqs if r.path.endswith("/markets")]
    book_reqs = [r for r in kalshi_reqs if r.path.endswith("/orderbook")]

    assert len(series_reqs) == 1
    assert series_reqs[0].query.get("category") == ["Sports"]
    assert len(market_reqs) == 3
    assert all(r.query["series_ticker"][0].startswith("KXNFL") for r in market_reqs)
    assert len(book_reqs) == 2

    clock.advance(5.0)
    bf_start_utc = clock.utc
    bf_summary = backfill(lake, router, clock, sources=["kalshi"], watchlist_path=watchlist_path)
    assert not bf_summary.has_errors
    bf_outcome = bf_summary.outcomes[0]
    assert bf_outcome.backfill_status == "ok"
    assert bf_outcome.written_backfill_rows >= 3
    assert any(s > 0 for s in clock.sleeps)

    candle_reqs = [r for r in router.requests_for_host("api.elections.kalshi.com") if r.path.endswith("/candlesticks")]
    assert len(candle_reqs) >= 1
    assert "period_interval" in candle_reqs[0].query

    before_repeat = len(router.requests)
    repeat_bf = backfill(lake, router, clock, sources=["kalshi"], watchlist_path=watchlist_path, now_utc=bf_start_utc)
    assert [r for r in router.requests[before_repeat:] if r.path.endswith("/candlesticks")] == []
    assert not repeat_bf.has_errors


def test_polymarket_filtering_token_parsing_chunked_books_post_and_backfill(lake: LakeStore, tmp_path: Path) -> None:
    assert parse_clob_token_ids(["t1", "t2"]) == ["t1", "t2"]
    assert parse_clob_token_ids('["t3", "t4"]') == ["t3", "t4"]
    assert parse_clob_token_ids(None) == []
    assert parse_clob_token_ids("[invalid json") == []
    assert parse_clob_token_ids("tok_a, tok_b") == ["tok_a", "tok_b"]

    router = InMemoryMarketRouter()
    clock = FakeClock()

    markets_120: list[dict[str, object]] = [
        {
            "conditionId": f"cond_{idx}",
            "active": True,
            "closed": False,
            "enableOrderBook": True,
            "clobTokenIds": (
                [f"tok_{idx:03d}_a", f"tok_{idx:03d}_b"]
                if idx % 2 == 0
                else json.dumps([f"tok_{idx:03d}_a", f"tok_{idx:03d}_b"])
            ),
        }
        for idx in range(60)
    ]
    markets_120.append(
        {
            "conditionId": "cond_no_book",
            "active": True,
            "closed": False,
            "enableOrderBook": False,
            "clobTokenIds": ["tok_should_not_appear"],
        }
    )
    router.polymarket_open_events = [{"id": "poly_nfl_big", "active": True, "closed": False, "markets": markets_120}]
    router.polymarket_books_etag = '"books-etag-1"'

    watchlist_chunk_path = write_watchlist(
        tmp_path, "watchlist_chunk50.yml", polymarket={"books_batch_size": 50, "depth_yes_token_only": False}
    )
    depth_summary = capture(
        lake, router, clock, job="depth", sources=["polymarket"], watchlist_path=watchlist_chunk_path
    )
    assert not depth_summary.has_errors
    post_reqs = [r for r in router.requests if r.host == "clob.polymarket.com" and r.path == "/books"]
    assert len(post_reqs) == 3
    assert [len(json.loads((r.body or b"[]").decode("utf-8"))) for r in post_reqs] == [50, 50, 20]
    for post_req in post_reqs:
        tokens_sent = [item["token_id"] for item in json.loads((post_req.body or b"[]").decode("utf-8"))]
        assert "tok_should_not_appear" not in tokens_sent

    clock.advance(60.0)
    repeat_depth = capture(
        lake, router, clock, job="depth", sources=["polymarket"], watchlist_path=watchlist_chunk_path
    )
    assert not repeat_depth.has_errors
    assert len([r for r in router.requests if r.path == "/books"]) == 6
    assert compute_books_batch_request_key(["b", "a"]) == compute_books_batch_request_key(["a", "b"])

    watchlist_path = write_watchlist(
        tmp_path,
        "watchlist_poly.yml",
        polymarket={"pinned_event_ids": ["poly_pinned_1"], "enable_prices_history_backfill": True},
    )
    clock.advance(60.0)
    bf_summary = backfill(lake, router, clock, sources=["polymarket"], watchlist_path=watchlist_path)
    assert not bf_summary.has_errors
    assert bf_summary.outcomes[0].backfill_status == "ok"
    assert bf_summary.outcomes[0].written_backfill_rows >= 3

    closed_gamma_reqs = [
        r for r in router.requests if r.host == "gamma-api.polymarket.com" and r.query.get("closed") == ["true"]
    ]
    prices_reqs = [r for r in router.requests if r.host == "data-api.polymarket.com" and r.path == "/v2/prices-history"]
    data_api_reqs = [r for r in router.requests if r.host == "data-api.polymarket.com" and r.path == "/v2/trades"]
    assert len(closed_gamma_reqs) == 1
    assert len(prices_reqs) >= 1
    assert "token_id" in prices_reqs[0].query
    assert "start" in prices_reqs[0].query and "end" in prices_reqs[0].query
    assert "interval" not in prices_reqs[0].query and "market" not in prices_reqs[0].query
    assert len(data_api_reqs) == 1
    assert data_api_reqs[0].query.get("event_id") == ["poly_pinned_1"]


def test_runner_source_isolation_403_cooldown_lock_containment_compact_and_status(lake: LakeStore) -> None:
    router = InMemoryMarketRouter()
    clock = FakeClock()

    with lake.acquire_lock("bovada"):
        locked_summary = capture(lake, router, clock, job="catalog")
    by_source = {o.source_name: o for o in locked_summary.outcomes}
    assert by_source["bovada"].capture_status == "locked"
    assert by_source["kalshi"].capture_status == "ok"
    assert by_source["polymarket"].capture_status == "ok"
    assert router.requests_for_host("www.bovada.lv") == []

    clock.advance(60.0)
    router.bovada_status = 403
    cooldown_summary = capture(lake, router, clock, job="snapshot")
    by_source_cd = {o.source_name: o for o in cooldown_summary.outcomes}
    assert by_source_cd["bovada"].capture_status == "cooldown"
    assert by_source_cd["bovada"].cooldown_until_utc is not None
    assert len(router.requests_for_host("www.bovada.lv")) == 1
    assert by_source_cd["kalshi"].capture_status == "ok"
    assert by_source_cd["polymarket"].capture_status == "ok"

    clock.advance(60.0)
    before_second = len(router.requests_for_host("www.bovada.lv"))
    second_summary = capture(lake, router, clock, job="depth")
    by_source_second = {o.source_name: o for o in second_summary.outcomes}
    assert by_source_second["bovada"].capture_status == "cooldown"
    assert len(router.requests_for_host("www.bovada.lv")) == before_second
    assert by_source_second["kalshi"].capture_status == "ok"
    assert by_source_second["polymarket"].capture_status == "ok"

    pre_status = get_market_streams_status(lake, now_utc=clock.utc)
    assert pre_status.spool_exists is True
    assert pre_status.uncompacted_observations > 0
    assert pre_status.uncompacted_dlq == 1
    assert pre_status.sources["bovada"].cooldown_until_utc is not None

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

    conn_sql = sqlite3.connect(lake.markets_spool_db_path)
    try:
        assert conn_sql.execute("SELECT count(*) FROM spooled_observations WHERE compacted = 0").fetchone()[0] == 0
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

    streams_data = load_streams_catalog(catalog_with_every_source_on(lake)).model_dump(mode="json")
    streams_data["sources"]["bovada"]["enabled"] = False
    custom_streams_path = tmp_path / "streams_disabled_bovada.yml"
    custom_streams_path.write_text(yaml.safe_dump(streams_data), encoding="utf-8")

    summary = capture(
        lake, router, clock, job="catalog", sources=["bovada", "kalshi"], streams_catalog_path=custom_streams_path
    )
    by_src = {o.source_name: o for o in summary.outcomes}
    assert by_src["bovada"].capture_status == "disabled"
    assert by_src["kalshi"].capture_status == "ok"
    assert router.requests_for_host("www.bovada.lv") == []


def test_kalshi_and_polymarket_backfill_304_skips_duplicate_rows_and_counts_not_modified(lake: LakeStore) -> None:
    router = InMemoryMarketRouter()
    router.enable_conditional_304 = True
    clock = FakeClock()

    assert not capture(lake, router, clock, job="catalog", sources=["kalshi", "polymarket"]).has_errors

    clock.advance(60.0)
    first_bf = backfill(lake, router, clock, sources=["kalshi", "polymarket"])
    assert not first_bf.has_errors
    first_by_src = {o.source_name: o for o in first_bf.outcomes}
    assert first_by_src["kalshi"].written_backfill_rows >= 2
    assert first_by_src["polymarket"].written_backfill_rows >= 3

    conn = sqlite3.connect(lake.markets_spool_db_path)
    try:
        initial_bf_count = conn.execute("SELECT count(*) FROM spooled_backfill").fetchone()[0]
    finally:
        conn.close()

    clock.advance(120.0)
    second_bf = backfill(lake, router, clock, sources=["kalshi", "polymarket"])
    assert not second_bf.has_errors
    for outcome in second_bf.outcomes:
        assert outcome.backfill_status == "ok"
        assert outcome.written_backfill_rows == 0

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

    assert not capture(lake, router, clock, job="snapshot", sources=["kalshi", "polymarket"]).has_errors

    spool = StreamSpool(lake)
    cursor_keys = (
        ("kalshi", "series", "catalog"),
        ("kalshi", "markets", "snapshot_cache"),
        ("polymarket", "events", "catalog"),
        ("polymarket", "events", "snapshot_cache"),
    )
    cursors_before = {key: spool.get_endpoint_state(*key) for key in cursor_keys}
    assert all(state is not None and state.last_cursor is not None for state in cursors_before.values())

    clock.advance(60.0)
    router.kalshi_status_by_path = {"/series": 500, "/markets": 500}
    router.polymarket_status_by_path = {"/events": 500}

    for job_name in ("catalog", "snapshot"):
        res_500 = capture(lake, router, clock, job=job_name, sources=["kalshi", "polymarket"])
        assert res_500.has_errors
        for outcome in res_500.outcomes:
            assert outcome.capture_status == "error"
            assert outcome.completeness_status == "partial"

    for key, before in cursors_before.items():
        after = spool.get_endpoint_state(*key)
        assert after is not None and before is not None and after.last_cursor == before.last_cursor

    fresh_router = InMemoryMarketRouter()
    fresh_router.kalshi_status_by_path = {"/series": 500}
    fresh_router.polymarket_status_by_path = {"/events": 500}

    depth_500 = capture(
        LakeStore(tmp_path / "fresh_discovery_500"),
        fresh_router,
        clock,
        job="depth",
        sources=["kalshi", "polymarket"],
    )
    assert depth_500.has_errors
    for outcome in depth_500.outcomes:
        assert outcome.capture_status == "error"
        assert outcome.completeness_status == "partial"
        assert outcome.error_count >= 1

    poly_snap_500 = capture(
        LakeStore(tmp_path / "fresh_poly_snap_500"), fresh_router, clock, job="snapshot", sources=["polymarket"]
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
        {"ticker": ticker, "category": "Sports"}
        for ticker in ("KXNFLGAME", "KXNFLRECYDS", "KXNFLRECYDSPROT", "KXNFLWPMOTY")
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
            }
        ],
        "KXNFLRECYDSPROT": [
            {
                "ticker": "KXNFLRECYDSPROT-26DEC06CINCLE-CHASE-100",
                "series_ticker": "KXNFLRECYDSPROT",
                "volume_24h_fp": "9000.0",
                "volume_fp": "9000.0",
                "close_time": "2026-12-06T18:00:00Z",
            }
        ],
        "KXNFLWPMOTY": [
            {
                "ticker": "KXNFLWPMOTY-27-TKELCE87",
                "series_ticker": "KXNFLWPMOTY",
                "volume_24h_fp": "800.0",
                "volume_fp": "800.0",
                "close_time": "2028-02-28T15:00:00Z",
            }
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

    summary = capture(lake, router, clock, job="depth", sources=["kalshi", "polymarket"], parallel=True)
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


def test_polymarket_prices_history_gating_short_circuit_and_closed_token_pruning(
    lake: LakeStore, tmp_path: Path
) -> None:
    clock = FakeClock(datetime(2026, 12, 10, 12, 0, 0, tzinfo=UTC))

    gated_router = InMemoryMarketRouter()
    gated_summary = backfill(lake, gated_router, clock, sources=["polymarket"])
    assert not gated_summary.has_errors
    assert gated_summary.outcomes[0].backfill_status == "ok"
    assert [r for r in gated_router.requests if r.path == "/v2/prices-history"] == []
    assert any(r.host == "data-api.polymarket.com" and r.path == "/v2/trades" for r in gated_router.requests)

    sc_lake = LakeStore(tmp_path / "sc_lake")
    sc_router = InMemoryMarketRouter()
    sc_router.polymarket_open_events = []
    sc_router.polymarket_closed_events = [
        {
            "id": "closed_evt",
            "active": False,
            "closed": True,
            "markets": [
                {
                    "conditionId": f"cond_{idx}",
                    "active": False,
                    "closed": True,
                    "enableOrderBook": True,
                    "clobTokenIds": [f"tok_{idx:02d}"],
                }
                for idx in range(7)
            ],
        }
    ]
    sc_router.polymarket_prices_history_statuses = [410, 410, 200, 410, 410, 410, 200]
    sc_watchlist = write_watchlist(tmp_path, "wl_sc.yml", polymarket={"enable_prices_history_backfill": True})
    sc_summary = backfill(sc_lake, sc_router, clock, sources=["polymarket"], watchlist_path=sc_watchlist)
    sc_outcome = sc_summary.outcomes[0]
    assert sc_outcome.backfill_status == "partial"
    assert sc_outcome.error_count == 5
    sc_price_reqs = [r for r in sc_router.requests if r.path == "/v2/prices-history"]
    assert [r.query["token_id"][0] for r in sc_price_reqs] == [f"tok_{i:02d}" for i in range(6)]
    assert any(r.path == "/v2/trades" for r in sc_router.requests)
    assert sc_outcome.detail is not None
    detail_parts = sc_outcome.detail.split("; ")
    assert detail_parts[0] == "HTTP 410 for polymarket.prices_history (x5)"
    assert "prices_history_short_circuit:http_gone" in detail_parts

    prune_lake = LakeStore(tmp_path / "prune_lake")
    prune_spool = StreamSpool(prune_lake)
    prev_end_ts = int((clock.utc - timedelta(hours=2)).timestamp())
    closed_past = (clock.utc - timedelta(hours=5)).strftime("%Y-%m-%dT%H:%M:%SZ")
    closed_recent = (clock.utc - timedelta(minutes=30)).strftime("%Y-%m-%dT%H:%M:%SZ")
    for tok in ("tok_pruned", "tok_pinned", "tok_recent"):
        prune_spool.upsert_endpoint_state(
            source_name="polymarket",
            endpoint_name="prices_history",
            request_key=f"prices_history:{tok}",
            last_payload_sha256="sha",
            etag=None,
            last_modified=None,
            last_schema_fingerprint=None,
            last_schema_json=None,
            last_captured_at_utc=clock.utc - timedelta(hours=2),
            last_cursor=str(prev_end_ts),
        )

    prune_router = InMemoryMarketRouter()
    prune_router.polymarket_open_events = []
    prune_router.polymarket_closed_events = [
        {
            "id": "closed_prune_evt",
            "active": False,
            "closed": True,
            "markets": [
                {
                    "conditionId": "c_pruned",
                    "active": False,
                    "closed": True,
                    "closedTime": closed_past,
                    "enableOrderBook": True,
                    "clobTokenIds": ["tok_pruned"],
                },
                {
                    "conditionId": "c_pinned",
                    "active": False,
                    "closed": True,
                    "closedTime": closed_past,
                    "enableOrderBook": True,
                    "clobTokenIds": ["tok_pinned"],
                },
                {
                    "conditionId": "c_recent",
                    "active": False,
                    "closed": True,
                    "closedTime": closed_recent,
                    "enableOrderBook": True,
                    "clobTokenIds": ["tok_recent"],
                },
            ],
        }
    ]
    prune_watchlist = write_watchlist(
        tmp_path,
        "wl_prune.yml",
        polymarket={"enable_prices_history_backfill": True, "pinned_token_ids": ["tok_pinned"]},
    )
    prune_summary = backfill(prune_lake, prune_router, clock, sources=["polymarket"], watchlist_path=prune_watchlist)
    assert not prune_summary.has_errors
    requested_tokens = {r.query["token_id"][0] for r in prune_router.requests if r.path == "/v2/prices-history"}
    assert requested_tokens == {"tok_pinned", "tok_recent"}


def test_backfill_tracker_deduplicates_and_caps_detail_notes(lake: LakeStore) -> None:
    clock = FakeClock()
    streams = load_streams_catalog()
    spool = StreamSpool(lake)
    ctx = StreamRunContext(
        lake=lake,
        streams_catalog=streams,
        watchlist=load_watchlist_catalog(),
        spool=spool,
        transport=HttpTransport(streams, state_store=spool),
        utc_clock=clock.utc_now,
        cycle_id="cyc_tracker_dedupe",
    )
    tracker = BackfillTracker(ctx, "polymarket", clock.utc, clock.utc)
    for idx in range(500):
        tracker.record_step(
            "prices_history",
            f"tok_{idx}",
            clock.utc - timedelta(days=1),
            CapturedEndpointResult(
                source_name="polymarket",
                endpoint_name="prices_history",
                job_name="backfill",
                request_url="https://data-api.polymarket.com/v2/prices-history",
                request_key=f"prices_history:tok_{idx}",
                http_status=410,
                error_kind="http_gone",
                error_message="HTTP 410 for polymarket.prices_history",
            ),
            "1",
        )
    for idx in range(25):
        tracker.record_step(
            "prices_history",
            f"tok_other_{idx}",
            clock.utc - timedelta(days=1),
            CapturedEndpointResult(
                source_name="polymarket",
                endpoint_name="prices_history",
                job_name="backfill",
                request_url="https://data-api.polymarket.com/v2/prices-history",
                request_key=f"prices_history:tok_other_{idx}",
                http_status=400,
                error_kind="http_client_error",
                error_message=f"err_{idx}",
            ),
            "1",
        )

    final_result = tracker.finalize()
    assert final_result.error_count == 525
    assert final_result.detail is not None
    parts = final_result.detail.split("; ")
    assert parts[0] == "HTTP 410 for polymarket.prices_history (x500)"
    assert parts[-1] == "+6 more"
    assert len(parts) == 21
    assert len(final_result.detail) < 400


def test_polymarket_gamma_page_limit_default_and_override_pagination(lake: LakeStore, tmp_path: Path) -> None:
    assert load_watchlist_catalog().polymarket.gamma_page_limit == 100

    router = InMemoryMarketRouter()
    clock = FakeClock()
    default_summary = capture(lake, router, clock, job="catalog", sources=["polymarket"])
    assert not default_summary.has_errors

    gamma_reqs = [r for r in router.requests if r.host == "gamma-api.polymarket.com" and r.path == "/events"]
    assert len(gamma_reqs) == 1
    assert gamma_reqs[0].query.get("limit") == ["100"]
    assert gamma_reqs[0].query.get("offset") == ["0"]

    default_spool = StreamSpool(lake)
    assert default_spool.get_endpoint_state("polymarket", "events", "catalog") is not None
    assert default_spool.get_endpoint_state("polymarket", "events", "snapshot_cache") is None

    paged_lake = LakeStore(tmp_path / "paged_lake")
    paged_router = InMemoryMarketRouter()
    paged_router.polymarket_open_events = [
        {
            "id": f"poly_evt_{idx}",
            "active": True,
            "closed": False,
            "markets": [
                {
                    "conditionId": f"cond_{idx}",
                    "active": True,
                    "closed": False,
                    "enableOrderBook": True,
                    "clobTokenIds": [f"tok_{idx}"],
                }
            ],
        }
        for idx in range(5)
    ]
    paged_router.polymarket_closed_events = [
        {
            "id": f"poly_closed_{idx}",
            "active": False,
            "closed": True,
            "markets": [
                {
                    "conditionId": f"cond_closed_{idx}",
                    "active": False,
                    "closed": True,
                    "enableOrderBook": True,
                    "clobTokenIds": [f"tok_closed_{idx}"],
                }
            ],
        }
        for idx in range(3)
    ]
    paged_watchlist = write_watchlist(tmp_path, "wl_gamma_page_2.yml", polymarket={"gamma_page_limit": 2})

    paged_summary = capture(
        paged_lake, paged_router, clock, job="catalog", sources=["polymarket"], watchlist_path=paged_watchlist
    )
    assert not paged_summary.has_errors
    open_reqs = [
        r
        for r in paged_router.requests
        if r.host == "gamma-api.polymarket.com" and r.path == "/events" and r.query.get("closed") == ["false"]
    ]
    assert [r.query.get("limit") for r in open_reqs] == [["2"], ["2"], ["2"]]
    assert [r.query.get("offset") for r in open_reqs] == [["0"], ["2"], ["4"]]

    paged_spool = StreamSpool(paged_lake)
    catalog_state = paged_spool.get_endpoint_state("polymarket", "events", "catalog")
    assert catalog_state is not None and catalog_state.last_cursor is not None
    cached = json.loads(catalog_state.last_cursor)
    assert cached["event_ids"] == [f"poly_evt_{idx}" for idx in range(5)]
    assert cached["token_ids"] == [f"tok_{idx}" for idx in range(5)]

    clock.advance(60.0)
    bf_summary = backfill(paged_lake, paged_router, clock, sources=["polymarket"], watchlist_path=paged_watchlist)
    assert not bf_summary.has_errors
    closed_reqs = [
        r
        for r in paged_router.requests
        if r.host == "gamma-api.polymarket.com" and r.path == "/events" and r.query.get("closed") == ["true"]
    ]
    assert [r.query.get("limit") for r in closed_reqs] == [["2"], ["2"]]
    assert [r.query.get("offset") for r in closed_reqs] == [["0"], ["2"]]

    invalid_wl = write_watchlist(tmp_path, "wl_gamma_page_invalid.yml", polymarket={"gamma_page_limit": 0})
    with pytest.raises(ValueError):
        load_watchlist_catalog(invalid_wl)


def test_polymarket_shared_events_sweep_for_catalog_snapshot_and_auto_depth(lake: LakeStore, tmp_path: Path) -> None:
    router = InMemoryMarketRouter()
    clock = FakeClock()

    auto_summary = capture(lake, router, clock, auto=True, sources=["polymarket"])
    assert not auto_summary.has_errors
    outcome = auto_summary.outcomes[0]
    assert outcome.capture_status == "ok"
    assert outcome.completeness_status == "complete"
    assert outcome.job_names == ("catalog", "snapshot", "depth")

    gamma_reqs = [r for r in router.requests if r.host == "gamma-api.polymarket.com" and r.path == "/events"]
    books_reqs = [r for r in router.requests if r.host == "clob.polymarket.com" and r.path == "/books"]
    assert len(gamma_reqs) == 1
    assert gamma_reqs[0].query.get("limit") == ["100"]
    assert len(books_reqs) == 1
    assert outcome.request_count == 2

    spool = StreamSpool(lake)
    catalog_state = spool.get_endpoint_state("polymarket", "events", "catalog")
    snapshot_state = spool.get_endpoint_state("polymarket", "events", "snapshot_cache")
    assert catalog_state is not None and catalog_state.last_cursor is not None
    assert snapshot_state is not None and snapshot_state.last_cursor is not None
    assert json.loads(catalog_state.last_cursor) == json.loads(snapshot_state.last_cursor)

    for job_name in ("catalog", "snapshot", "depth"):
        wm = spool.get_job_watermark("polymarket", job_name)
        assert wm is not None
        assert wm.last_run_at_utc is not None
        assert wm.last_success_at_utc is not None
        assert wm.last_completeness_status == "complete"

    conn = sqlite3.connect(lake.markets_spool_db_path)
    try:
        cycles = {
            str(job): (int(reqs), int(wire_bytes), str(status), str(completeness), str(detail))
            for job, reqs, wire_bytes, status, completeness, detail in conn.execute(
                """
                SELECT job_name, request_count, total_wire_bytes, cycle_status, completeness_status, detail
                FROM spooled_cycles
                WHERE source_name = 'polymarket'
                """
            ).fetchall()
        }
    finally:
        conn.close()
    assert cycles["catalog"] == (0, 0, "ok", "complete", "shared_events_sweep_with:snapshot")
    assert cycles["snapshot"][0] == 1
    assert cycles["depth"][0] == 1

    clock.advance(60.0)
    before_second = len(router.requests)
    second_auto = capture(lake, router, clock, auto=True, sources=["polymarket"])
    assert len(router.requests) == before_second
    assert second_auto.outcomes[0].capture_status == "not_due"

    snap_lake = LakeStore(tmp_path / "snap_only_lake")
    snap_router = InMemoryMarketRouter()
    snap_summary = capture(snap_lake, snap_router, clock, job="snapshot", sources=["polymarket"])
    assert not snap_summary.has_errors
    snap_gamma_reqs = [r for r in snap_router.requests if r.host == "gamma-api.polymarket.com" and r.path == "/events"]
    assert len(snap_gamma_reqs) == 1
    snap_spool = StreamSpool(snap_lake)
    assert snap_spool.get_endpoint_state("polymarket", "events", "catalog") is not None
    assert snap_spool.get_endpoint_state("polymarket", "events", "snapshot_cache") is not None
    assert snap_spool.get_job_watermark("polymarket", "snapshot") is not None
    assert snap_spool.get_job_watermark("polymarket", "catalog") is None

    cd_lake = LakeStore(tmp_path / "cd_shared_lake")
    cd_router = InMemoryMarketRouter()
    cd_router.polymarket_status_by_path = {"/events": 403}
    cd_summary = capture(cd_lake, cd_router, clock, auto=True, sources=["polymarket"])
    assert cd_summary.outcomes[0].capture_status == "cooldown"
    assert len([r for r in cd_router.requests if r.path == "/events"]) == 1
    assert [r for r in cd_router.requests if r.path == "/books"] == []
    cd_spool = StreamSpool(cd_lake)
    assert cd_spool.get_job_watermark("polymarket", "catalog") is None
    assert cd_spool.get_job_watermark("polymarket", "snapshot") is None
    cd_conn = sqlite3.connect(cd_lake.markets_spool_db_path)
    try:
        cd_catalog_row = cd_conn.execute(
            """
            SELECT request_count, cycle_status, detail
            FROM spooled_cycles
            WHERE source_name = 'polymarket' AND job_name = 'catalog'
            """
        ).fetchone()
    finally:
        cd_conn.close()
    assert cd_catalog_row == (0, "cooldown", "shared_events_sweep_with:snapshot")


def test_kalshi_min_settled_ts_incremental_backfill_and_conditional_304(lake: LakeStore, tmp_path: Path) -> None:
    router = InMemoryMarketRouter()
    router.enable_conditional_304 = True
    clock = FakeClock(datetime(2026, 12, 6, 18, 0, 0, tzinfo=UTC))
    lookback_days = 14
    watchlist_path = write_watchlist(tmp_path, "wl_kalshi_bf.yml", kalshi={"backfill_lookback_days": lookback_days})

    assert not capture(lake, router, clock, job="catalog", sources=["kalshi"], watchlist_path=watchlist_path).has_errors

    clock.advance(60.0)
    t1 = clock.utc
    t1_ts = int(t1.timestamp())
    expected_initial_min_ts = str(int((t1 - timedelta(days=lookback_days)).timestamp()))

    bf1 = backfill(lake, router, clock, sources=["kalshi"], watchlist_path=watchlist_path)
    assert not bf1.has_errors
    assert bf1.outcomes[0].backfill_status == "ok"

    settled_reqs_1 = [
        r
        for r in router.requests_for_host("api.elections.kalshi.com")
        if r.path.endswith("/markets") and r.query.get("status") == ["settled"]
    ]
    assert len(settled_reqs_1) == 2
    assert all(r.query.get("min_settled_ts") == [expected_initial_min_ts] for r in settled_reqs_1)

    with StreamSpool(lake) as spool:
        settled_state = spool.get_endpoint_state("kalshi", "markets", "backfill:settled:KXNFLGAME")
        assert settled_state is not None
        assert settled_state.last_cursor == str(t1_ts)

    before_repeat = len(router.requests)
    repeat_bf = backfill(lake, router, clock, sources=["kalshi"], watchlist_path=watchlist_path, now_utc=t1)
    assert not repeat_bf.has_errors
    assert repeat_bf.outcomes[0].backfill_status == "ok"
    assert router.requests[before_repeat:] == []

    clock.advance(300.0)
    before_t2 = len(router.requests)
    bf2 = backfill(lake, router, clock, sources=["kalshi"], watchlist_path=watchlist_path)
    assert not bf2.has_errors
    assert bf2.outcomes[0].backfill_status == "ok"
    assert bf2.outcomes[0].written_backfill_rows == 0

    settled_reqs_2 = [
        r for r in router.requests[before_t2:] if r.path.endswith("/markets") and r.query.get("status") == ["settled"]
    ]
    assert len(settled_reqs_2) == 2
    assert all(r.query.get("min_settled_ts") == [str(t1_ts - 900)] for r in settled_reqs_2)
    assert all(r.headers.get("if-none-match") == '"etag-v1"' for r in settled_reqs_2)

    router.enable_conditional_304 = False
    clock.advance(300.0)
    t3_ts = int(clock.utc.timestamp())
    before_t3 = len(router.requests)
    bf3 = backfill(lake, router, clock, sources=["kalshi"], watchlist_path=watchlist_path)
    assert not bf3.has_errors
    settled_reqs_3 = [
        r for r in router.requests[before_t3:] if r.path.endswith("/markets") and r.query.get("status") == ["settled"]
    ]
    assert len(settled_reqs_3) == 2
    assert all(r.query.get("min_settled_ts") == [str(t1_ts - 900)] for r in settled_reqs_3)
    with StreamSpool(lake) as spool:
        advanced_state = spool.get_endpoint_state("kalshi", "markets", "backfill:settled:KXNFLGAME")
        assert advanced_state is not None and advanced_state.last_cursor == str(t3_ts)


class _LivePoolHttpTransport(HttpTransport):
    @property
    def uses_live_pool(self) -> bool:
        return True


def test_kalshi_parallel_backfill_determinism_and_403_cooldown_stop(lake: LakeStore, tmp_path: Path) -> None:
    clock = FakeClock(datetime(2026, 12, 6, 20, 0, 0, tzinfo=UTC))
    streams = load_streams_catalog(catalog_with_every_source_on(lake))
    watchlist = load_watchlist_catalog()
    series_list = ["KXNFLA", "KXNFLB", "KXNFLC", "KXNFLD"]

    in_flight = 0
    max_concurrent = 0
    market_hits = 0
    candle_hits = 0
    lock = threading.Lock()
    market_barrier = threading.Barrier(2, timeout=5.0)
    candle_barrier = threading.Barrier(2, timeout=5.0)
    requested_paths: list[str] = []

    def parallel_open_url(request: Any, timeout: float) -> FakeHttpResponse:
        nonlocal in_flight, max_concurrent, market_hits, candle_hits
        rec = RecordedRequest(request)
        barrier: threading.Barrier | None = None
        with lock:
            requested_paths.append(rec.path)
            if rec.path.endswith("/markets"):
                market_hits += 1
                if market_hits <= 2:
                    barrier = market_barrier
            elif rec.path.endswith("/candlesticks"):
                candle_hits += 1
                if candle_hits <= 2:
                    barrier = candle_barrier
            in_flight += 1
            max_concurrent = max(max_concurrent, in_flight)
        try:
            if barrier is not None:
                barrier.wait()
            if rec.path.endswith("/markets"):
                series = rec.query["series_ticker"][0]
                return json_response({"markets": [{"ticker": f"{series}-M1"}]})
            if rec.path.endswith("/candlesticks"):
                return json_response({"candlesticks": [{"end_period_ts": 1796390400, "price": {"close": 50}}]})
            raise make_http_error(rec.url, 404, b"not found")
        finally:
            with lock:
                in_flight -= 1

    with use_execution_budget(ExecutionBudget(max_threads=4)), StreamSpool(lake) as spool:
        save_cached_json_cursor(
            spool,
            "kalshi",
            "series",
            "catalog",
            {"series_tickers": series_list},
            captured_at_utc=clock.utc - timedelta(minutes=10),
        )
        transport = _LivePoolHttpTransport(
            streams,
            state_store=spool,
            open_url=parallel_open_url,
            clock=clock.monotonic,
            utc_clock=clock.utc_now,
            sleep_fn=clock.sleep,
        )
        ctx = StreamRunContext(
            lake=lake,
            streams_catalog=streams,
            watchlist=watchlist,
            spool=spool,
            transport=transport,
            utc_clock=clock.utc_now,
            cycle_id="cyc_kalshi_parallel_bf",
        )
        bf_res = KalshiSource().run_backfill(ctx)

    assert bf_res.cycle_status == "ok"
    assert bf_res.completeness_status == "complete"
    assert max_concurrent >= 2
    market_entities = [r.entity_key for r in bf_res.endpoint_results if r.endpoint_name == "markets"]
    candle_entities = [r.entity_key for r in bf_res.endpoint_results if r.endpoint_name == "candlesticks"]
    assert market_entities == series_list
    assert candle_entities == [f"{s}:{s}-M1" for s in series_list]

    cd_lake = LakeStore(tmp_path / "kalshi_bf_403")
    cd_requests: list[str] = []

    def cooldown_open_url(request: Any, timeout: float) -> FakeHttpResponse:
        rec = RecordedRequest(request)
        with lock:
            cd_requests.append(rec.path)
        if rec.path.endswith("/markets"):
            raise make_http_error(rec.url, 403, b"forbidden")
        raise make_http_error(rec.url, 404, b"unexpected")

    with use_execution_budget(ExecutionBudget(max_threads=4)), StreamSpool(cd_lake) as cd_spool:
        save_cached_json_cursor(
            cd_spool,
            "kalshi",
            "series",
            "catalog",
            {"series_tickers": series_list},
            captured_at_utc=clock.utc - timedelta(minutes=10),
        )
        cd_transport = _LivePoolHttpTransport(
            streams,
            state_store=cd_spool,
            open_url=cooldown_open_url,
            clock=clock.monotonic,
            utc_clock=clock.utc_now,
            sleep_fn=clock.sleep,
        )
        cd_ctx = StreamRunContext(
            lake=cd_lake,
            streams_catalog=streams,
            watchlist=watchlist,
            spool=cd_spool,
            transport=cd_transport,
            utc_clock=clock.utc_now,
            cycle_id="cyc_kalshi_bf_403",
        )
        cd_res = KalshiSource().run_backfill(cd_ctx)

    assert cd_res.cycle_status == "cooldown"
    assert cd_res.completeness_status == "partial"
    assert cd_res.cooldown_until_utc is not None
    assert [p for p in cd_requests if p.endswith("/candlesticks")] == []


def test_unchanged_sha_drift_skip_and_zero_endpoint_state_row_bloat(lake: LakeStore, tmp_path: Path) -> None:
    router = InMemoryMarketRouter()
    clock = FakeClock(datetime(2026, 12, 6, 15, 0, 0, tzinfo=UTC))
    streams = load_streams_catalog(catalog_with_every_source_on(lake))
    watchlist = load_watchlist_catalog()

    with StreamSpool(lake) as spool:
        transport = HttpTransport(
            streams,
            state_store=spool,
            open_url=router.open_url,
            clock=clock.monotonic,
            utc_clock=clock.utc_now,
            sleep_fn=clock.sleep,
        )
        ctx = StreamRunContext(lake, streams, watchlist, spool, transport, clock.utc_now, "cyc_sha_1")

        def assess(payload: Any) -> CompletenessAssessment:
            return CompletenessAssessment("complete", len(payload) if isinstance(payload, list) else 1)

        first = capture_endpoint_json(
            ctx, source_name="bovada", endpoint_name="coupon", job_name="snapshot", assess_payload=assess
        )
        clock.advance(60.0)
        second = capture_endpoint_json(
            ctx, source_name="bovada", endpoint_name="coupon", job_name="snapshot", assess_payload=assess
        )
        assert first.succeeded and second.succeeded
        assert first.payload_sha256 == second.payload_sha256
        assert not first.has_drift and not second.has_drift
        assert spool.get_status_summary().total_known_blobs == 1
        assert list(lake.markets_spool_blobs_dir.rglob("*.zst")) == []

        spool.upsert_endpoint_state(
            source_name="bovada",
            endpoint_name="coupon",
            request_key=first.request_key,
            last_payload_sha256=first.payload_sha256,
            last_schema_fingerprint="fp_sentinel_unchanged",
            last_schema_json='{"$.sentinel_only":["str"]}',
            last_captured_at_utc=clock.utc,
        )
        clock.advance(60.0)
        skipped = capture_endpoint_json(
            ctx, source_name="bovada", endpoint_name="coupon", job_name="snapshot", assess_payload=assess
        )
        assert skipped.succeeded and not skipped.has_drift
        preserved_sentinel = spool.get_endpoint_state("bovada", "coupon", first.request_key)
        assert preserved_sentinel is not None and preserved_sentinel.last_schema_fingerprint == "fp_sentinel_unchanged"

        clock.advance(60.0)
        router.bovada_payload = [
            {
                "events": [
                    {
                        "id": "evt_kc_lac",
                        "numMarkets": 42,
                        "newField": "added",
                        "displayGroups": [{"id": "dg_main", "markets": [{"id": "mkt_ml", "outcomes": [{"id": "o1"}]}]}],
                    }
                ]
            }
        ]
        third = capture_endpoint_json(
            ctx, source_name="bovada", endpoint_name="coupon", job_name="snapshot", assess_payload=assess
        )
        assert third.succeeded and third.has_drift
        assert spool.get_status_summary().uncompacted_drift == 1

    bloat_lake = LakeStore(tmp_path / "bloat_lake")
    bloat_router = InMemoryMarketRouter()
    bloat_router.polymarket_open_events = [
        {
            "id": f"pm_evt_{idx}",
            "active": True,
            "closed": False,
            "markets": [
                {
                    "conditionId": f"cond_{idx}",
                    "active": True,
                    "closed": False,
                    "enableOrderBook": True,
                    "clobTokenIds": [f"tok_{idx}_y", f"tok_{idx}_n"],
                }
            ],
        }
        for idx in range(5)
    ]
    bloat_router.polymarket_closed_events = [
        {
            "id": f"pm_closed_{idx}",
            "active": False,
            "closed": True,
            "markets": [
                {
                    "conditionId": f"cond_c_{idx}",
                    "active": False,
                    "closed": True,
                    "enableOrderBook": True,
                    "clobTokenIds": [f"tok_c_{idx}"],
                }
            ],
        }
        for idx in range(3)
    ]
    bloat_router.kalshi_open_pages["KXNFLGAME"] = [
        {"markets": [{"ticker": "KXNFLGAME-M1"}], "cursor": "1"},
        {"markets": [{"ticker": "KXNFLGAME-M2"}], "cursor": ""},
    ]
    bloat_wl = write_watchlist(
        tmp_path,
        "wl_bloat.yml",
        polymarket={"gamma_page_limit": 2, "books_batch_size": 2, "depth_yes_token_only": False},
        kalshi={"max_depth_markets": 2},
    )

    assert not capture(
        bloat_lake, bloat_router, clock, auto=True, sources=["polymarket", "kalshi"], watchlist_path=bloat_wl
    ).has_errors
    clock.advance(60.0)
    assert not backfill(
        bloat_lake, bloat_router, clock, sources=["polymarket", "kalshi"], watchlist_path=bloat_wl
    ).has_errors

    conn = sqlite3.connect(bloat_lake.markets_spool_db_path)
    try:
        rows = conn.execute(
            "SELECT source_name, endpoint_name, request_key, last_schema_json FROM endpoint_state"
        ).fetchall()
    finally:
        conn.close()

    by_ep: dict[tuple[str, str], dict[str, str | None]] = {}
    for src, ep, key, schema_json in rows:
        by_ep.setdefault((str(src), str(ep)), {})[str(key)] = schema_json

    assert set(by_ep[("polymarket", "books")]) == {"books"}
    assert by_ep[("polymarket", "books")]["books"] is not None

    pm_event_keys = set(by_ep[("polymarket", "events")])
    assert "events" in pm_event_keys and by_ep[("polymarket", "events")]["events"] is not None
    assert not any(":offset:" in k and not k.endswith(":offset:0") for k in pm_event_keys)
    for k, schema_json in by_ep[("polymarket", "events")].items():
        if k != "events":
            assert schema_json is None

    for ep in ("series", "markets", "orderbook", "candlesticks"):
        ep_map = by_ep[("kalshi", ep)]
        assert ep in ep_map and ep_map[ep] is not None
        assert not any(":cursor:" in k for k in ep_map)
        for k, schema_json in ep_map.items():
            if k != ep:
                assert schema_json is None


def test_kalshi_multipage_settled_backfill_preserves_cursor_on_page2_error_and_advances_on_recovery(
    lake: LakeStore, tmp_path: Path
) -> None:
    clock = FakeClock(datetime(2026, 12, 7, 12, 0, 0, tzinfo=UTC))
    fail_page2 = True
    settled_queries: list[dict[str, list[str]]] = []

    def open_url(request: Any, timeout: float) -> FakeHttpResponse:
        rec = RecordedRequest(request)
        if rec.path.endswith("/series"):
            return json_response({"series": [{"ticker": "KXNFLGAME", "category": "Sports"}]})
        if rec.path.endswith("/markets") and rec.query.get("status") == ["settled"]:
            settled_queries.append(rec.query)
            cursor = rec.query.get("cursor", [None])[0]
            if cursor is None:
                return json_response(
                    {"markets": [{"ticker": "KXNFLGAME-S1"}], "cursor": "page2"},
                    headers={"ETag": '"settled-p0"'},
                )
            if fail_page2:
                raise make_http_error(rec.url, 500, b"page2 server error")
            return json_response({"markets": [{"ticker": "KXNFLGAME-S2"}], "cursor": ""})
        if rec.path.endswith("/candlesticks"):
            return json_response({"candlesticks": [{"end_period_ts": 1796390400, "price": {"close": 52}}]})
        raise make_http_error(rec.url, 404, b"unexpected")

    watchlist_path = write_watchlist(tmp_path, "wl_mp_kalshi.yml", kalshi={"backfill_lookback_days": 7})
    expected_initial_min_ts = str(int((clock.utc - timedelta(days=7)).timestamp()))

    failed_bf = run_backfill(
        lake,
        sources=["kalshi"],
        streams_catalog_path=catalog_with_every_source_on(lake),
        watchlist_path=watchlist_path,
        open_url=open_url,
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
        sleep_fn=clock.sleep,
    )
    assert failed_bf.has_errors
    assert failed_bf.outcomes[0].backfill_status == "partial"
    with StreamSpool(lake) as spool:
        state_after_fail = spool.get_endpoint_state("kalshi", "markets", "backfill:settled:KXNFLGAME")
        assert state_after_fail is not None
        assert state_after_fail.last_cursor is None
        assert state_after_fail.etag == '"settled-p0"'

    fail_page2 = False
    clock.advance(60.0)
    t2_ts = int(clock.utc.timestamp())
    recovered_bf = run_backfill(
        lake,
        sources=["kalshi"],
        streams_catalog_path=catalog_with_every_source_on(lake),
        watchlist_path=watchlist_path,
        open_url=open_url,
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
        sleep_fn=clock.sleep,
    )
    assert not recovered_bf.has_errors
    assert recovered_bf.outcomes[0].backfill_status == "ok"
    assert settled_queries[0].get("min_settled_ts") == [expected_initial_min_ts]
    assert settled_queries[-2].get("min_settled_ts") == [str(int((clock.utc - timedelta(days=7)).timestamp()))]
    with StreamSpool(lake) as spool:
        state_after_ok = spool.get_endpoint_state("kalshi", "markets", "backfill:settled:KXNFLGAME")
        assert state_after_ok is not None
        assert state_after_ok.last_cursor == str(t2_ts)
        assert state_after_ok.etag == '"settled-p0"'

    pm_lake = LakeStore(tmp_path / "pm_304_empty_cache")
    pm_router = InMemoryMarketRouter()
    pm_router.enable_conditional_304 = True
    assert not capture(pm_lake, pm_router, clock, job="catalog", sources=["polymarket"]).has_errors
    with StreamSpool(pm_lake) as pm_spool:
        pm_catalog_before = pm_spool.get_endpoint_state("polymarket", "events", "catalog")
        assert pm_catalog_before is not None and pm_catalog_before.last_cursor is not None
        pm_spool.upsert_endpoint_state(
            source_name="polymarket",
            endpoint_name="events",
            request_key="snapshot_cache",
            etag='"etag-v1"',
            last_captured_at_utc=clock.utc,
            last_cursor=None,
        )
    clock.advance(60.0)
    pm_304 = capture(pm_lake, pm_router, clock, job="snapshot", sources=["polymarket"])
    assert not pm_304.has_errors
    with StreamSpool(pm_lake) as pm_spool:
        pm_catalog_after = pm_spool.get_endpoint_state("polymarket", "events", "catalog")
        assert pm_catalog_after is not None and pm_catalog_after.last_cursor == pm_catalog_before.last_cursor
        snap_state = pm_spool.get_endpoint_state("polymarket", "events", "snapshot_cache")
        assert snap_state is not None and snap_state.last_cursor is None


def test_bovada_and_kalshi_volatility_extraction_and_clv_completeness_detail(lake: LakeStore) -> None:
    router = InMemoryMarketRouter()
    clock = FakeClock(datetime(2026, 12, 6, 16, 30, 0, tzinfo=UTC))
    streams = load_streams_catalog(catalog_with_every_source_on(lake))
    watchlist = load_watchlist_catalog()
    tracker = VolatilityBurstTracker(streams.defaults.cadence, clock=clock.monotonic)

    router.bovada_payload = [
        {
            "events": [
                {
                    "id": "evt_kc_lac",
                    "displayGroups": [
                        {
                            "id": "dg_main",
                            "markets": [
                                {
                                    "id": "mkt_spread",
                                    "outcomes": [
                                        {
                                            "id": "out_kc",
                                            "status": "O",
                                            "price": {"american": "-110", "handicap": "-3.5"},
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

    with StreamSpool(lake) as spool:
        transport = HttpTransport(
            streams,
            state_store=spool,
            open_url=router.open_url,
            clock=clock.monotonic,
            utc_clock=clock.utc_now,
            sleep_fn=clock.sleep,
        )
        ctx_t90 = StreamRunContext(
            lake=lake,
            streams_catalog=streams,
            watchlist=watchlist,
            spool=spool,
            transport=transport,
            utc_clock=clock.utc_now,
            cycle_id="cyc_bovada_clv_90",
            completeness_detail="clv_anchor:T-90m",
            volatility_tracker=tracker,
        )
        first_res = BovadaSource().run_jobs(ctx_t90, ["snapshot"])
        assert first_res.cycle_status == "ok"
        assert not tracker.is_burst_active("bovada", now_monotonic=clock.monotonic())

        batch = spool.load_uncompacted_batch("2026-12-06T16", include_open_hour=True)
        assert [obs.completeness_detail for obs in batch.observations] == ["clv_anchor:T-90m"]
        assert [cyc.detail for cyc in batch.cycles] == ["clv_anchor:T-90m"]

        clock.advance(60.0)
        router.bovada_payload[0]["events"][0]["displayGroups"][0]["markets"][0]["outcomes"][0]["price"]["handicap"] = (
            "-4.0"
        )
        ctx_move = StreamRunContext(
            lake=lake,
            streams_catalog=streams,
            watchlist=watchlist,
            spool=spool,
            transport=transport,
            utc_clock=clock.utc_now,
            cycle_id="cyc_bovada_move",
            volatility_tracker=tracker,
        )
        BovadaSource().run_jobs(ctx_move, ["snapshot"])
        assert tracker.is_burst_active("bovada", now_monotonic=clock.monotonic())

        router.kalshi_series = [{"ticker": "KXNFLGAME", "category": "Sports"}]
        router.kalshi_open_markets = {
            "KXNFLGAME": [
                {
                    "ticker": "KXNFLGAME-26DEC06KCLAC-KC",
                    "series_ticker": "KXNFLGAME",
                    "yes_bid_dollars": "0.50",
                    "yes_ask_dollars": "0.52",
                    "close_time": "2026-12-06T18:00:00Z",
                }
            ]
        }
        kalshi_ctx_1 = StreamRunContext(
            lake=lake,
            streams_catalog=streams,
            watchlist=watchlist,
            spool=spool,
            transport=transport,
            utc_clock=clock.utc_now,
            cycle_id="cyc_kalshi_vol_1",
            volatility_tracker=tracker,
        )
        KalshiSource().run_jobs(kalshi_ctx_1, ["snapshot"])
        assert not tracker.is_burst_active("kalshi", now_monotonic=clock.monotonic())

        clock.advance(60.0)
        router.kalshi_open_markets["KXNFLGAME"][0]["yes_bid_dollars"] = "0.53"
        router.kalshi_open_markets["KXNFLGAME"][0]["yes_ask_dollars"] = "0.55"
        kalshi_ctx_2 = StreamRunContext(
            lake=lake,
            streams_catalog=streams,
            watchlist=watchlist,
            spool=spool,
            transport=transport,
            utc_clock=clock.utc_now,
            cycle_id="cyc_kalshi_vol_2",
            volatility_tracker=tracker,
        )
        KalshiSource().run_jobs(kalshi_ctx_2, ["snapshot"])
        assert tracker.is_burst_active("kalshi", now_monotonic=clock.monotonic())


def test_kalshi_tier_scoping_skips_tier3_futures_on_tier1_polls(lake: LakeStore, tmp_path: Path) -> None:
    now = datetime(2026, 12, 6, 16, 0, 0, tzinfo=UTC)
    clock = FakeClock(now)
    router = InMemoryMarketRouter()
    router.kalshi_series = [
        {"ticker": "KXNFLGAME", "category": "Sports"},
        {"ticker": "KXNFLWPMOTY", "category": "Sports"},
    ]
    router.kalshi_open_markets = {
        "KXNFLGAME": [
            {
                "ticker": "KXNFLGAME-26DEC06KCLAC-KC",
                "series_ticker": "KXNFLGAME",
                "volume_24h_fp": "1200.0",
                "close_time": "2026-12-06T18:00:00Z",
            },
            {
                "ticker": "KXNFLGAME-27JAN15FUTURE-KC",
                "series_ticker": "KXNFLGAME",
                "volume_24h_fp": "9500.0",
                "close_time": "2027-01-15T18:00:00Z",
            },
        ],
        "KXNFLWPMOTY": [
            {
                "ticker": "KXNFLWPMOTY-27-TKELCE87",
                "series_ticker": "KXNFLWPMOTY",
                "volume_24h_fp": "8000.0",
                "close_time": "2027-02-15T18:00:00Z",
            }
        ],
    }
    watchlist_path = write_watchlist(tmp_path, "wl_kalshi_tiers.yml", kalshi={"snapshot_series_prefixes": []})
    streams = load_streams_catalog(catalog_with_every_source_on(lake))
    watchlist = load_watchlist_catalog(watchlist_path)

    assert (
        classify_kalshi_market_tier(
            router.kalshi_open_markets["KXNFLGAME"][0],
            now_utc=now,
            config=streams.defaults.cadence,
        )
        == "tier1"
    )
    assert (
        classify_kalshi_market_tier(
            router.kalshi_open_markets["KXNFLWPMOTY"][0],
            now_utc=now,
            config=streams.defaults.cadence,
        )
        == "tier3"
    )

    with StreamSpool(lake) as spool:
        transport = HttpTransport(
            streams,
            state_store=spool,
            open_url=router.open_url,
            clock=clock.monotonic,
            utc_clock=clock.utc_now,
            sleep_fn=clock.sleep,
        )
        full_ctx = StreamRunContext(
            lake=lake,
            streams_catalog=streams,
            watchlist=watchlist,
            spool=spool,
            transport=transport,
            utc_clock=clock.utc_now,
            cycle_id="cyc_kalshi_full",
        )
        assert KalshiSource().run_jobs(full_ctx, ["snapshot"]).cycle_status == "ok"

        clock.advance(60.0)
        before_scoped = len(router.requests)
        tier1_ctx = StreamRunContext(
            lake=lake,
            streams_catalog=streams,
            watchlist=watchlist,
            spool=spool,
            transport=transport,
            utc_clock=clock.utc_now,
            cycle_id="cyc_kalshi_tier1",
            target_tiers=frozenset({"tier1"}),
            daemon_mode=True,
        )
        scoped_res = KalshiSource().run_jobs(tier1_ctx, ["snapshot", "depth"])
        assert scoped_res.cycle_status == "ok"

    scoped_reqs = router.requests[before_scoped:]
    market_series = [
        r.query.get("series_ticker", [""])[0]
        for r in scoped_reqs
        if r.host == "api.elections.kalshi.com" and r.path.endswith("/markets")
    ]
    orderbook_tickers = [
        r.path.split("/")[-2]
        for r in scoped_reqs
        if r.host == "api.elections.kalshi.com" and r.path.endswith("/orderbook")
    ]
    assert market_series == ["KXNFLGAME"]
    assert orderbook_tickers == ["KXNFLGAME-26DEC06KCLAC-KC"]


def test_polymarket_ws_token_ids_cursor_and_gamma_daemon_throttling(lake: LakeStore) -> None:
    now = datetime(2026, 12, 6, 16, 0, 0, tzinfo=UTC)
    clock = FakeClock(now)
    router = InMemoryMarketRouter()
    router.polymarket_open_events = [
        {
            "id": "pm_today",
            "slug": "nfl-kc-lac-2026-12-06",
            "startTime": "2026-12-06T18:00:00Z",
            "active": True,
            "closed": False,
            "markets": [
                {
                    "conditionId": "c_today_liq",
                    "active": True,
                    "closed": False,
                    "enableOrderBook": True,
                    "volumeNum": 10000.0,
                    "bestBid": 0.55,
                    "bestAsk": 0.56,
                    "clobTokenIds": ["tok_today_yes", "tok_today_no"],
                },
                {
                    "conditionId": "c_today_thin",
                    "active": True,
                    "closed": False,
                    "enableOrderBook": True,
                    "volumeNum": 0.0,
                    "bestBid": 0.0,
                    "bestAsk": 1.0,
                    "clobTokenIds": ["tok_thin_yes", "tok_thin_no"],
                },
            ],
        },
        {
            "id": "pm_day5",
            "slug": "nfl-buf-ne-2026-12-11",
            "startTime": "2026-12-11T18:00:00Z",
            "active": True,
            "closed": False,
            "markets": [
                {
                    "conditionId": "c_day5",
                    "active": True,
                    "closed": False,
                    "enableOrderBook": True,
                    "volumeNum": 5000.0,
                    "bestBid": 0.48,
                    "bestAsk": 0.50,
                    "clobTokenIds": ["tok_day5_yes", "tok_day5_no"],
                }
            ],
        },
        {
            "id": "pm_future",
            "slug": "pro-football-2026-27-mvp",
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
                    "bestBid": 0.30,
                    "bestAsk": 0.32,
                    "clobTokenIds": ["tok_future_yes", "tok_future_no"],
                }
            ],
        },
    ]

    streams = load_streams_catalog(catalog_with_every_source_on(lake))
    watchlist = load_watchlist_catalog()
    with StreamSpool(lake) as spool:
        assert load_polymarket_ws_token_ids(spool) == ()
        transport = HttpTransport(
            streams,
            state_store=spool,
            open_url=router.open_url,
            clock=clock.monotonic,
            utc_clock=clock.utc_now,
            sleep_fn=clock.sleep,
        )

        init_ctx = StreamRunContext(
            lake=lake,
            streams_catalog=streams,
            watchlist=watchlist,
            spool=spool,
            transport=transport,
            utc_clock=clock.utc_now,
            cycle_id="cyc_poly_init",
            target_tiers=frozenset({"tier1"}),
            daemon_mode=True,
        )
        assert PolymarketSource().run_jobs(init_ctx, ["snapshot", "depth"]).cycle_status == "ok"

        cursor_state = spool.get_endpoint_state("polymarket", "events", "snapshot_cache")
        assert cursor_state is not None and cursor_state.last_cursor is not None
        cursor_obj = json.loads(cursor_state.last_cursor)
        assert cursor_obj["ws_token_ids"] == [
            "tok_day5_no",
            "tok_day5_yes",
            "tok_thin_no",
            "tok_thin_yes",
            "tok_today_no",
            "tok_today_yes",
        ]
        assert load_polymarket_ws_token_ids(spool) == tuple(cursor_obj["ws_token_ids"])
        assert load_polymarket_ws_token_ids(spool, lookahead_days=2, now_utc=now) == (
            "tok_thin_no",
            "tok_thin_yes",
            "tok_today_no",
            "tok_today_yes",
        )

        clock.advance(300.0)
        before_throttled = len(router.requests)
        throttled_ctx = StreamRunContext(
            lake=lake,
            streams_catalog=streams,
            watchlist=watchlist,
            spool=spool,
            transport=transport,
            utc_clock=clock.utc_now,
            cycle_id="cyc_poly_throttled",
            target_tiers=frozenset({"tier1"}),
            daemon_mode=True,
        )
        assert PolymarketSource().run_jobs(throttled_ctx, ["snapshot", "depth"]).cycle_status == "ok"
        throttled_reqs = router.requests[before_throttled:]
        assert [r for r in throttled_reqs if r.host == "gamma-api.polymarket.com" and r.path == "/events"] == []
        assert len([r for r in throttled_reqs if r.host == "clob.polymarket.com" and r.path == "/books"]) == 1

        clock.advance(1501.0)
        before_refresh = len(router.requests)
        refresh_ctx = StreamRunContext(
            lake=lake,
            streams_catalog=streams,
            watchlist=watchlist,
            spool=spool,
            transport=transport,
            utc_clock=clock.utc_now,
            cycle_id="cyc_poly_refresh",
            target_tiers=frozenset({"tier1"}),
            daemon_mode=True,
        )
        assert PolymarketSource().run_jobs(refresh_ctx, ["snapshot"]).cycle_status == "ok"
        assert len([r for r in router.requests[before_refresh:] if r.path == "/events"]) == 1

        clock.advance(3600.0)
        before_tier2 = len(router.requests)
        tier2_ctx = StreamRunContext(
            lake=lake,
            streams_catalog=streams,
            watchlist=watchlist,
            spool=spool,
            transport=transport,
            utc_clock=clock.utc_now,
            cycle_id="cyc_poly_tier2_throttled",
            target_tiers=frozenset({"tier2"}),
            daemon_mode=True,
        )
        assert PolymarketSource().run_jobs(tier2_ctx, ["snapshot"]).cycle_status == "ok"
        assert [r for r in router.requests[before_tier2:] if r.path == "/events"] == []

        clock.advance(3601.0)
        before_tier2_refresh = len(router.requests)
        tier2_refresh_ctx = StreamRunContext(
            lake=lake,
            streams_catalog=streams,
            watchlist=watchlist,
            spool=spool,
            transport=transport,
            utc_clock=clock.utc_now,
            cycle_id="cyc_poly_tier2_refresh",
            target_tiers=frozenset({"tier2"}),
            daemon_mode=True,
        )
        assert PolymarketSource().run_jobs(tier2_refresh_ctx, ["snapshot"]).cycle_status == "ok"
        assert len([r for r in router.requests[before_tier2_refresh:] if r.path == "/events"]) == 1


def test_kalshi_legacy_one_cent_bid_ask_scaling_volatility_regression(lake: LakeStore) -> None:
    clock = FakeClock(datetime(2026, 12, 6, 16, 30, 0, tzinfo=UTC))
    router = InMemoryMarketRouter()
    router.kalshi_series = [{"ticker": "KXNFLGAME", "category": "Sports"}]
    router.kalshi_open_markets = {
        "KXNFLGAME": [
            {
                "ticker": "KXNFLGAME-26DEC06KCLAC-KC",
                "series_ticker": "KXNFLGAME",
                "yes_bid": 1,
                "yes_ask": 3,
                "close_time": "2026-12-06T18:00:00Z",
            }
        ]
    }
    streams = load_streams_catalog(catalog_with_every_source_on(lake))
    watchlist = load_watchlist_catalog()
    tracker = VolatilityBurstTracker(streams.defaults.cadence, clock=clock.monotonic)

    with StreamSpool(lake) as spool:
        transport = HttpTransport(
            streams,
            state_store=spool,
            open_url=router.open_url,
            clock=clock.monotonic,
            utc_clock=clock.utc_now,
            sleep_fn=clock.sleep,
        )
        ctx_1 = StreamRunContext(
            lake=lake,
            streams_catalog=streams,
            watchlist=watchlist,
            spool=spool,
            transport=transport,
            utc_clock=clock.utc_now,
            cycle_id="cyc_kalshi_1c_1",
            volatility_tracker=tracker,
        )
        KalshiSource().run_jobs(ctx_1, ["snapshot"])
        assert not tracker.is_burst_active("kalshi", now_monotonic=clock.monotonic())

        clock.advance(60.0)
        router.kalshi_open_markets["KXNFLGAME"][0]["yes_bid"] = 3
        router.kalshi_open_markets["KXNFLGAME"][0]["yes_ask"] = 5
        ctx_2 = StreamRunContext(
            lake=lake,
            streams_catalog=streams,
            watchlist=watchlist,
            spool=spool,
            transport=transport,
            utc_clock=clock.utc_now,
            cycle_id="cyc_kalshi_1c_2",
            volatility_tracker=tracker,
        )
        KalshiSource().run_jobs(ctx_2, ["snapshot"])
        assert tracker.is_burst_active("kalshi", now_monotonic=clock.monotonic())


def test_shared_schema_scope_prevents_false_drift_across_heterogeneous_polymarket_pages(
    lake: LakeStore, tmp_path: Path
) -> None:
    router = InMemoryMarketRouter()
    clock = FakeClock()
    router.polymarket_open_events = [
        {
            "id": "evt_1",
            "active": True,
            "closed": False,
            "featuredOrder": 1,
            "markets": [
                {
                    "conditionId": "c1",
                    "active": True,
                    "closed": False,
                    "enableOrderBook": True,
                    "clobTokenIds": ["tok_1"],
                    "optionalA": "alpha",
                }
            ],
        },
        {
            "id": "evt_2",
            "active": True,
            "closed": False,
            "seriesSlug": "nfl-2026",
            "markets": [
                {
                    "conditionId": "c2",
                    "active": True,
                    "closed": False,
                    "enableOrderBook": True,
                    "clobTokenIds": ["tok_2"],
                    "optionalB": 42,
                }
            ],
        },
    ]
    watchlist_path = write_watchlist(tmp_path, "wl_page1.yml", polymarket={"gamma_page_limit": 1})

    first = capture(lake, router, clock, job="snapshot", sources=["polymarket"], watchlist_path=watchlist_path)
    assert not first.has_errors
    with StreamSpool(lake) as spool:
        warmup_drift = len(spool.load_uncompacted_batch("2026-12-06T16", include_open_hour=True).drift)
    assert warmup_drift <= 1

    clock.advance(60.0)
    second = capture(lake, router, clock, job="snapshot", sources=["polymarket"], watchlist_path=watchlist_path)
    assert not second.has_errors
    with StreamSpool(lake) as spool:
        steady_drift = len(spool.load_uncompacted_batch("2026-12-06T16", include_open_hour=True).drift)
        spool.record_capture_batch(
            cycle_id="cyc_merge_race",
            source_name="polymarket",
            endpoint_name="events",
            job_name="snapshot",
            request_url="https://gamma-api.polymarket.com/events?offset=99",
            request_key="snapshot_cache:offset:99",
            captured_at_utc=clock.utc,
            http_status=200,
            not_modified=False,
            payload_bytes=b'[{"id":"evt_3","concurrentOnly":true}]',
            schema_scope_key="events",
            persist_endpoint_state=False,
            state_schema_fingerprint="stale_worker_fp",
            state_schema_json='{"$":["array"],"$[*]":["object"],"$[*].concurrentOnly":["bool"],"$[*].id":["str"]}',
            state_schema_parsed={
                "$": ["array"],
                "$[*]": ["object"],
                "$[*].concurrentOnly": ["bool"],
                "$[*].id": ["str"],
            },
            merge_schema_baseline=True,
        )
        _, _, merged_baseline = spool.get_schema_baseline("polymarket", "events", "events")
    assert steady_drift == warmup_drift
    assert merged_baseline is not None
    assert "$[*].featuredOrder" in merged_baseline
    assert "$[*].seriesSlug" in merged_baseline
    assert "$[*].concurrentOnly" in merged_baseline


def test_kalshi_backfill_reports_truncation_defers_settled_watermark_and_skips_closed_markets(
    lake: LakeStore, tmp_path: Path
) -> None:
    router = InMemoryMarketRouter()
    clock = FakeClock()
    settled_iso = (clock.utc - timedelta(hours=2)).strftime("%Y-%m-%dT%H:%M:%SZ")

    router.kalshi_series = [
        {"ticker": "KXNFLGAME", "category": "Sports"},
        {"ticker": "KXNFLSPREAD", "category": "Sports"},
    ]
    router.kalshi_settled_markets = {
        "KXNFLGAME": [{"ticker": f"KXNFLGAME-M{i:03d}", "settlement_ts": settled_iso} for i in range(150)],
        "KXNFLSPREAD": [{"ticker": f"KXNFLSPREAD-M{i:03d}", "settlement_ts": settled_iso} for i in range(60)],
    }

    assert not capture(lake, router, clock, job="catalog", sources=["kalshi"]).has_errors

    bf1_start_ts = int(clock.utc.timestamp())
    first_bf = backfill(lake, router, clock, sources=["kalshi"])
    assert not first_bf.has_errors
    first_outcome = first_bf.outcomes[0]
    assert first_outcome.backfill_status == "partial"
    assert first_outcome.completeness_status == "partial"
    assert "candlesticks_truncated:200/210" in (first_outcome.detail or "")

    with StreamSpool(lake) as spool:
        game_state = spool.get_endpoint_state("kalshi", "markets", "backfill:settled:KXNFLGAME")
        spread_state = spool.get_endpoint_state("kalshi", "markets", "backfill:settled:KXNFLSPREAD")
    assert game_state is not None and game_state.last_cursor == str(bf1_start_ts)
    assert spread_state is not None and spread_state.last_cursor is None

    before_second = len(router.requests)
    clock.advance(3600.0)
    bf2_start_ts = int(clock.utc.timestamp())
    second_bf = backfill(lake, router, clock, sources=["kalshi"])
    assert not second_bf.has_errors
    second_outcome = second_bf.outcomes[0]
    assert second_outcome.backfill_status == "ok"
    assert second_outcome.completeness_status == "complete"

    second_reqs = router.requests[before_second:]
    second_candles = [r for r in second_reqs if r.path.endswith("/candlesticks")]
    assert len(second_candles) == 10
    assert all("KXNFLSPREAD" in r.path for r in second_candles)

    game_settled_reqs = [
        r for r in second_reqs if r.path.endswith("/markets") and r.query.get("series_ticker") == ["KXNFLGAME"]
    ]
    assert len(game_settled_reqs) == 1
    assert int(game_settled_reqs[0].query["min_settled_ts"][0]) == bf1_start_ts - 900

    with StreamSpool(lake) as spool:
        spread_after = spool.get_endpoint_state("kalshi", "markets", "backfill:settled:KXNFLSPREAD")
    assert spread_after is not None and spread_after.last_cursor == str(bf2_start_ts)
