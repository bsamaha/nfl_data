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

from nfl_lake.bronze.streams.config import load_streams_catalog, load_watchlist_catalog
from nfl_lake.bronze.streams.runner import (
    BackfillRunSummary,
    CaptureRunSummary,
    get_market_streams_status,
    run_backfill,
    run_capture,
    run_compact,
)
from nfl_lake.bronze.streams.sources.base import BackfillTracker, CapturedEndpointResult, StreamRunContext
from nfl_lake.bronze.streams.sources.kalshi import KalshiSource
from nfl_lake.bronze.streams.sources.polymarket import (
    compute_books_batch_request_key,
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
        if rec.host == "data-api.polymarket.com" and rec.path == "/v2/prices-history":
            if self.polymarket_prices_history_statuses:
                code = self.polymarket_prices_history_statuses.pop(0)
                if code != 200:
                    raise make_http_error(rec.url, code, b"prices history error")
            return json_response(self.polymarket_prices_history_payload, headers=headers)
        if rec.host == "data-api.polymarket.com" and rec.path == "/v2/trades":
            return json_response({"data": [{"id": "poly_evt_1", "volume": 1000}]}, headers=headers)
        raise make_http_error(rec.url, 404, b"unknown polymarket path")


def capture(lake: LakeStore, router: InMemoryMarketRouter, clock: FakeClock, **kwargs: Any) -> CaptureRunSummary:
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
    assert "startTs" in prices_reqs[0].query and "endTs" in prices_reqs[0].query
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

    streams_data = load_streams_catalog().model_dump(mode="json")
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


def test_kalshi_parallel_candlestick_backfill_parity_rate_limit_and_cooldown(tmp_path: Path) -> None:
    class ThreadSafeClock:
        def __init__(self, start_utc: datetime) -> None:
            self.lock = threading.Lock()
            self.utc = start_utc
            self.mono = 1000.0
            self.sleeps: list[float] = []

        def monotonic(self) -> float:
            with self.lock:
                return self.mono

        def utc_now(self) -> datetime:
            with self.lock:
                return self.utc

        def sleep(self, seconds: float) -> None:
            with self.lock:
                self.sleeps.append(seconds)
                self.mono += seconds
                self.utc = self.utc + timedelta(seconds=seconds)

    def _build_router() -> InMemoryMarketRouter:
        router = InMemoryMarketRouter()
        router.kalshi_series = [
            {"ticker": "KXNFLGAME", "category": "Sports"},
            {"ticker": "KXNFLSPREAD", "category": "Sports"},
        ]
        router.kalshi_settled_markets = {
            "KXNFLGAME": [{"ticker": f"KXNFLGAME-26NOV30-M{idx:02d}"} for idx in range(6)],
            "KXNFLSPREAD": [{"ticker": f"KXNFLSPREAD-26NOV30-M{idx:02d}"} for idx in range(6)],
        }
        router.kalshi_candlesticks = {
            f"KXNFLGAME-26NOV30-M{idx:02d}": [{"end_period_ts": 1796390400 + idx, "price": {"close": 50 + idx}}]
            for idx in range(6)
        } | {
            f"KXNFLSPREAD-26NOV30-M{idx:02d}": [{"end_period_ts": 1796391400 + idx, "price": {"close": 40 + idx}}]
            for idx in range(6)
        }
        return router

    def _snapshot_db(db_path: Path) -> dict[str, list[tuple[Any, ...]]]:
        conn = sqlite3.connect(db_path)
        try:
            return {
                "backfill": conn.execute(
                    """
                    SELECT source_name, entity_key, endpoint_name, payload_sha256,
                           completeness_status, item_count, cursor_value
                    FROM spooled_backfill
                    ORDER BY entity_key, endpoint_name
                    """
                ).fetchall(),
                "observations": conn.execute(
                    """
                    SELECT source_name, endpoint_name, request_key, http_status,
                           payload_sha256, item_count
                    FROM spooled_observations
                    ORDER BY request_key
                    """
                ).fetchall(),
                "endpoint_state": conn.execute(
                    """
                    SELECT source_name, endpoint_name, request_key, last_payload_sha256, last_cursor
                    FROM endpoint_state
                    ORDER BY endpoint_name, request_key
                    """
                ).fetchall(),
                "blobs": conn.execute(
                    """
                    SELECT payload_sha256, raw_byte_length, zstd_byte_length, source_name, endpoint_name
                    FROM known_blobs
                    ORDER BY payload_sha256
                    """
                ).fetchall(),
            }
        finally:
            conn.close()

    start_utc = datetime(2026, 12, 4, 15, 0, 0, tzinfo=UTC)
    wl_path = write_watchlist(tmp_path, "wl_kalshi_par.yml", kalshi={"pinned_market_tickers": []})

    seq_lake = LakeStore(tmp_path / "seq_lake")
    seq_router = _build_router()
    seq_clock = ThreadSafeClock(start_utc)
    seq_summary = run_backfill(
        seq_lake,
        sources=["kalshi"],
        watchlist_path=wl_path,
        open_url=seq_router.open_url,
        clock=seq_clock.monotonic,
        utc_clock=seq_clock.utc_now,
        sleep_fn=seq_clock.sleep,
        now_utc=start_utc,
        plugins={"kalshi": KalshiSource(max_workers=1)},
    )
    assert not seq_summary.has_errors

    par_lake = LakeStore(tmp_path / "par_lake")
    par_router = _build_router()
    par_clock = ThreadSafeClock(start_utc)
    state_lock = threading.Lock()
    candle_barrier = threading.Barrier(2, timeout=2.0)
    candle_calls = 0
    in_flight = 0
    max_in_flight = 0
    worker_threads: set[int] = set()

    def parallel_open_url(request: Any, timeout: float) -> Any:
        nonlocal candle_calls, in_flight, max_in_flight
        url = request.full_url
        is_candle = urllib.parse.urlsplit(url).path.endswith("/candlesticks")
        if is_candle:
            with state_lock:
                candle_calls += 1
                seq = candle_calls
                in_flight += 1
                max_in_flight = max(max_in_flight, in_flight)
                worker_threads.add(threading.get_ident())
            try:
                if seq <= 2:
                    try:
                        candle_barrier.wait()
                    except threading.BrokenBarrierError:
                        pass
                with state_lock:
                    return par_router.open_url(request, timeout)
            finally:
                with state_lock:
                    in_flight -= 1
        with state_lock:
            return par_router.open_url(request, timeout)

    with use_execution_budget(ExecutionBudget(max_threads=4), inherit=False):
        par_summary = run_backfill(
            par_lake,
            sources=["kalshi"],
            watchlist_path=wl_path,
            open_url=parallel_open_url,
            clock=par_clock.monotonic,
            utc_clock=par_clock.utc_now,
            sleep_fn=par_clock.sleep,
            now_utc=start_utc,
            plugins={"kalshi": KalshiSource(max_workers=4)},
        )
    assert not par_summary.has_errors
    assert max_in_flight >= 2
    assert len(worker_threads) >= 2
    assert any(s > 0.0 for s in par_clock.sleeps)
    assert len(par_clock.sleeps) >= 6

    seq_outcome = seq_summary.outcomes[0]
    par_outcome = par_summary.outcomes[0]
    assert par_outcome.backfill_status == seq_outcome.backfill_status == "ok"
    assert par_outcome.request_count == seq_outcome.request_count == 15
    assert par_outcome.ok_count == seq_outcome.ok_count == 15
    assert par_outcome.error_count == seq_outcome.error_count == 0
    assert par_outcome.total_wire_bytes == seq_outcome.total_wire_bytes
    assert par_outcome.written_backfill_rows == seq_outcome.written_backfill_rows == 14
    assert par_outcome.item_count == seq_outcome.item_count == 24
    assert _snapshot_db(par_lake.markets_spool_db_path) == _snapshot_db(seq_lake.markets_spool_db_path)

    before_repeat = len(par_router.requests)
    repeat_summary = run_backfill(
        par_lake,
        sources=["kalshi"],
        watchlist_path=wl_path,
        open_url=par_router.open_url,
        clock=par_clock.monotonic,
        utc_clock=par_clock.utc_now,
        sleep_fn=par_clock.sleep,
        now_utc=start_utc,
        plugins={"kalshi": KalshiSource(max_workers=4)},
    )
    assert not repeat_summary.has_errors
    assert [r for r in par_router.requests[before_repeat:] if r.path.endswith("/candlesticks")] == []

    cd_lake = LakeStore(tmp_path / "cd_lake")
    cd_router = _build_router()
    cd_router.kalshi_status_by_path = {"/candlesticks": 403}
    cd_clock = ThreadSafeClock(start_utc)
    cd_lock = threading.Lock()

    def cd_open_url(request: Any, timeout: float) -> Any:
        with cd_lock:
            return cd_router.open_url(request, timeout)

    with use_execution_budget(ExecutionBudget(max_threads=4), inherit=False):
        cd_summary = run_backfill(
            cd_lake,
            sources=["kalshi"],
            watchlist_path=wl_path,
            open_url=cd_open_url,
            clock=cd_clock.monotonic,
            utc_clock=cd_clock.utc_now,
            sleep_fn=cd_clock.sleep,
            now_utc=start_utc,
            plugins={"kalshi": KalshiSource(max_workers=4)},
        )
    cd_outcome = cd_summary.outcomes[0]
    assert cd_outcome.backfill_status == "cooldown"
    assert cd_outcome.cooldown_until_utc is not None
    candle_reqs_on_cd = [r for r in cd_router.requests if r.path.endswith("/candlesticks")]
    assert 1 <= len(candle_reqs_on_cd) < 12
