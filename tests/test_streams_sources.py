"""Tests for Bovada and Polymarket stream source plugins and runner orchestration."""

from __future__ import annotations

import json
import sqlite3
import urllib.parse
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
import yaml
from conftest import FakeClock, FakeHttpResponse, json_response, make_http_error
from pydantic import ValidationError

from nfl_lake.bronze.streams.cadence import VolatilityBurstTracker
from nfl_lake.bronze.streams.config import PolymarketWatchlistConfig, load_streams_catalog, load_watchlist_catalog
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
)
from nfl_lake.bronze.streams.sources.bovada import BovadaSource
from nfl_lake.bronze.streams.sources.polymarket import (
    PolymarketSource,
    load_polymarket_ws_token_ids,
    parse_clob_token_ids,
)
from nfl_lake.bronze.streams.spool import StreamSpool
from nfl_lake.bronze.streams.transport import HttpTransport
from nfl_lake.platform.query import connect_lake, run_read_only_query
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
    """Configurable offline HTTP router covering Bovada and Polymarket endpoints."""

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
        self.polymarket_prices_history_payload: object = {"data": [{"t": 1796386800, "p": 0.53}]}
        self.polymarket_prices_history_statuses: list[int] = []
        self.enable_conditional_304: bool = False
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
        if "polymarket.com" in rec.host:
            return self.handle_polymarket(rec)
        raise make_http_error(rec.url, 404, b"unknown host")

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
        empty_summary = capture(lake, router, clock, job="snapshot", sources=["bovada"])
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
    before_snap_reqs = len(router.requests)
    snap_summary = capture(lake, router, clock, job="snapshot", sources=["bovada"])
    assert len(router.requests) - before_snap_reqs == 1
    assert set(snap_summary.outcomes[0].job_names) == {"snapshot"}
    assert snap_summary.outcomes[0].request_count == 1

    bf_summary = backfill(lake, router, clock, sources=["bovada"])
    assert bf_summary.outcomes[0].backfill_status == "no_op"
    assert bf_summary.outcomes[0].request_count == 0
    assert bf_summary.outcomes[0].written_backfill_rows == 0


def test_shipped_catalog_polls_only_bovada_while_polymarket_is_paused(lake: LakeStore) -> None:
    router = InMemoryMarketRouter()
    clock = FakeClock()

    captured = capture(lake, router, clock, job="snapshot", streams_catalog_path=None)
    backfilled = backfill(lake, router, clock, streams_catalog_path=None)

    assert not captured.has_errors and not backfilled.has_errors
    assert [outcome.source_name for outcome in captured.outcomes] == ["bovada", "polymarket"]
    assert [outcome.source_name for outcome in backfilled.outcomes] == ["bovada", "polymarket"]
    assert {"www.bovada.lv", "gamma-api.polymarket.com"} <= {request.host for request in router.requests}

    clock.advance(timedelta(days=2).total_seconds())
    two_days_later = get_market_streams_status(lake, now_utc=clock.utc).sources
    for active in ("bovada", "polymarket"):
        assert two_days_later[active].due_jobs and two_days_later[active].backfill_due


def test_polymarket_filtering_token_parsing_and_backfill(lake: LakeStore, tmp_path: Path) -> None:
    assert parse_clob_token_ids(["t1", "t2"]) == ["t1", "t2"]
    assert parse_clob_token_ids('["t3", "t4"]') == ["t3", "t4"]
    assert parse_clob_token_ids(None) == []
    assert parse_clob_token_ids("[invalid json") == []
    assert parse_clob_token_ids("tok_a, tok_b") == ["tok_a", "tok_b"]

    router = InMemoryMarketRouter()
    clock = FakeClock()

    watchlist_path = write_watchlist(
        tmp_path,
        "watchlist_poly.yml",
        polymarket={"pinned_event_ids": ["poly_pinned_1"], "enable_prices_history_backfill": True},
    )
    snap_summary = capture(lake, router, clock, job="snapshot", sources=["polymarket"], watchlist_path=watchlist_path)
    assert not snap_summary.has_errors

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
    assert by_source["polymarket"].capture_status == "ok"
    assert router.requests_for_host("www.bovada.lv") == []

    clock.advance(60.0)
    router.bovada_status = 403
    cooldown_summary = capture(lake, router, clock, job="snapshot")
    by_source_cd = {o.source_name: o for o in cooldown_summary.outcomes}
    assert by_source_cd["bovada"].capture_status == "cooldown"
    assert by_source_cd["bovada"].cooldown_until_utc is not None
    assert len(router.requests_for_host("www.bovada.lv")) == 1
    assert by_source_cd["polymarket"].capture_status == "ok"

    clock.advance(60.0)
    before_second = len(router.requests_for_host("www.bovada.lv"))
    second_summary = capture(lake, router, clock, job="snapshot")
    by_source_second = {o.source_name: o for o in second_summary.outcomes}
    assert by_source_second["bovada"].capture_status == "cooldown"
    assert len(router.requests_for_host("www.bovada.lv")) == before_second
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
    assert post_status.sources["polymarket"].compacted_observation_files >= 1
    assert post_status.sources["polymarket"].latest_compacted_hour == "2026-12-04T15"

    with connect_lake(lake.root_dir) as conn:
        counts = run_read_only_query(
            conn,
            "SELECT source_name, count(*) FROM bronze_markets.observations GROUP BY source_name ORDER BY source_name",
        )
        obs_by_source = dict(counts.rows)
        assert set(obs_by_source) == {"polymarket"}
        assert obs_by_source["polymarket"] >= 2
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
        run_capture(lake, job=None, open_url=router.open_url)
    with pytest.raises(ValueError):
        run_capture(lake, job="invalid_job", open_url=router.open_url)

    streams_data = load_streams_catalog(catalog_with_every_source_on(lake)).model_dump(mode="json")
    streams_data["sources"]["bovada"]["enabled"] = False
    custom_streams_path = tmp_path / "streams_disabled_bovada.yml"
    custom_streams_path.write_text(yaml.safe_dump(streams_data), encoding="utf-8")

    summary = capture(
        lake, router, clock, job="catalog", sources=["bovada", "polymarket"], streams_catalog_path=custom_streams_path
    )
    by_src = {o.source_name: o for o in summary.outcomes}
    assert by_src["bovada"].capture_status == "disabled"
    assert by_src["polymarket"].capture_status == "ok"
    assert router.requests_for_host("www.bovada.lv") == []


def test_polymarket_backfill_304_skips_duplicate_rows_and_counts_not_modified(lake: LakeStore) -> None:
    router = InMemoryMarketRouter()
    router.enable_conditional_304 = True
    clock = FakeClock()

    assert not capture(lake, router, clock, job="catalog", sources=["polymarket"]).has_errors

    clock.advance(60.0)
    first_bf = backfill(lake, router, clock, sources=["polymarket"])
    assert not first_bf.has_errors
    first_by_src = {o.source_name: o for o in first_bf.outcomes}
    assert first_by_src["polymarket"].written_backfill_rows >= 3

    conn = sqlite3.connect(lake.markets_spool_db_path)
    try:
        initial_bf_count = conn.execute("SELECT count(*) FROM spooled_backfill").fetchone()[0]
    finally:
        conn.close()

    clock.advance(120.0)
    second_bf = backfill(lake, router, clock, sources=["polymarket"])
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
    latest_not_modified = {str(src): int(cnt) for src, cnt in cycle_rows}
    assert latest_not_modified["polymarket"] > 0


def test_polymarket_preserves_cursor_on_500_and_propagates_discovery_errors(lake: LakeStore, tmp_path: Path) -> None:
    router = InMemoryMarketRouter()
    clock = FakeClock()

    assert not capture(lake, router, clock, job="snapshot", sources=["polymarket"]).has_errors

    spool = StreamSpool(lake)
    cursor_keys = (
        ("polymarket", "events", "catalog"),
        ("polymarket", "events", "snapshot_cache"),
    )
    cursors_before = {key: spool.get_endpoint_state(*key) for key in cursor_keys}
    assert all(state is not None and state.last_cursor is not None for state in cursors_before.values())

    clock.advance(60.0)
    router.polymarket_status_by_path = {"/events": 500}

    for job_name in ("catalog", "snapshot"):
        res_500 = capture(lake, router, clock, job=job_name, sources=["polymarket"])
        assert res_500.has_errors
        for outcome in res_500.outcomes:
            assert outcome.capture_status == "error"
            assert outcome.completeness_status == "partial"

    for key, before in cursors_before.items():
        after = spool.get_endpoint_state(*key)
        assert after is not None and before is not None and after.last_cursor == before.last_cursor

    fresh_router = InMemoryMarketRouter()
    fresh_router.polymarket_status_by_path = {"/events": 500}

    poly_snap_500 = capture(
        LakeStore(tmp_path / "fresh_poly_snap_500"), fresh_router, clock, job="snapshot", sources=["polymarket"]
    )
    assert poly_snap_500.has_errors
    assert poly_snap_500.outcomes[0].capture_status == "error"
    assert poly_snap_500.outcomes[0].completeness_status == "partial"
    assert poly_snap_500.outcomes[0].error_count >= 1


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


def test_polymarket_shared_events_sweep_for_catalog_and_snapshot(lake: LakeStore, tmp_path: Path) -> None:
    router = InMemoryMarketRouter()
    clock = FakeClock()

    snap_summary = capture(lake, router, clock, job="snapshot", sources=["polymarket"])
    assert not snap_summary.has_errors
    outcome = snap_summary.outcomes[0]
    assert outcome.capture_status == "ok"
    assert outcome.completeness_status == "complete"
    assert outcome.job_names == ("snapshot",)

    gamma_reqs = [r for r in router.requests if r.host == "gamma-api.polymarket.com" and r.path == "/events"]
    assert len(gamma_reqs) == 1
    assert gamma_reqs[0].query.get("limit") == ["100"]
    assert outcome.request_count == 1

    spool = StreamSpool(lake)
    catalog_state = spool.get_endpoint_state("polymarket", "events", "catalog")
    snapshot_state = spool.get_endpoint_state("polymarket", "events", "snapshot_cache")
    assert catalog_state is not None and catalog_state.last_cursor is not None
    assert snapshot_state is not None and snapshot_state.last_cursor is not None
    assert json.loads(catalog_state.last_cursor) == json.loads(snapshot_state.last_cursor)
    assert spool.get_job_watermark("polymarket", "snapshot") is not None
    assert spool.get_job_watermark("polymarket", "catalog") is None

    cd_lake = LakeStore(tmp_path / "cd_shared_lake")
    cd_router = InMemoryMarketRouter()
    cd_router.polymarket_status_by_path = {"/events": 403}
    cd_summary = capture(cd_lake, cd_router, clock, job="snapshot", sources=["polymarket"])
    assert cd_summary.outcomes[0].capture_status == "cooldown"
    assert len([r for r in cd_router.requests if r.path == "/events"]) == 1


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
    bloat_wl = write_watchlist(tmp_path, "wl_bloat.yml", polymarket={"gamma_page_limit": 2})

    assert not capture(
        bloat_lake, bloat_router, clock, job="snapshot", sources=["polymarket"], watchlist_path=bloat_wl
    ).has_errors
    clock.advance(60.0)
    assert not backfill(bloat_lake, bloat_router, clock, sources=["polymarket"], watchlist_path=bloat_wl).has_errors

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

    pm_event_keys = set(by_ep[("polymarket", "events")])
    assert "events" in pm_event_keys and by_ep[("polymarket", "events")]["events"] is not None
    assert not any(":offset:" in k and not k.endswith(":offset:0") for k in pm_event_keys)
    for k, schema_json in by_ep[("polymarket", "events")].items():
        if k != "events":
            assert schema_json is None


def test_polymarket_304_preserves_catalog_and_snapshot_cursors(lake: LakeStore, tmp_path: Path) -> None:
    clock = FakeClock(datetime(2026, 12, 7, 12, 0, 0, tzinfo=UTC))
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


def test_bovada_volatility_extraction_and_clv_completeness_detail(lake: LakeStore) -> None:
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
        assert PolymarketSource().run_jobs(init_ctx, ["snapshot"]).cycle_status == "ok"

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
        assert PolymarketSource().run_jobs(throttled_ctx, ["snapshot"]).cycle_status == "ok"
        throttled_reqs = router.requests[before_throttled:]
        assert [r for r in throttled_reqs if r.host == "gamma-api.polymarket.com" and r.path == "/events"] == []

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


def test_polymarket_ws_retention_cuts_off_15m_post_kickoff(lake: LakeStore) -> None:
    watchlist = load_watchlist_catalog()
    assert watchlist.polymarket.ws_post_kickoff_minutes == 15
    with pytest.raises(ValidationError):
        PolymarketWatchlistConfig(ws_post_kickoff_minutes=16)

    now = datetime(2026, 12, 6, 18, 20, 0, tzinfo=UTC)
    clock = FakeClock(now)
    router = InMemoryMarketRouter()
    router.polymarket_open_events = [
        {
            "id": "pm_live_10m",
            "slug": "nfl-buf-ne-2026-12-06",
            "startTime": (now - timedelta(minutes=10)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "active": True,
            "closed": False,
            "markets": [
                {
                    "conditionId": "c_10m",
                    "active": True,
                    "closed": False,
                    "enableOrderBook": True,
                    "clobTokenIds": ["tok_10m"],
                }
            ],
        },
        {
            "id": "pm_stale_16m",
            "slug": "nfl-kc-la-2026-12-06",
            "startTime": (now - timedelta(minutes=16)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "active": True,
            "closed": False,
            "markets": [
                {
                    "conditionId": "c_16m",
                    "active": True,
                    "closed": False,
                    "enableOrderBook": True,
                    "clobTokenIds": ["tok_16m"],
                }
            ],
        },
    ]

    streams = load_streams_catalog(catalog_with_every_source_on(lake))
    with StreamSpool(lake) as spool:
        transport = HttpTransport(
            streams,
            state_store=spool,
            open_url=router.open_url,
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
            cycle_id="cyc_ws_15m",
            daemon_mode=True,
        )
        assert PolymarketSource().run_jobs(ctx, ["snapshot"]).cycle_status == "ok"
        assert load_polymarket_ws_token_ids(spool, now_utc=now) == ("tok_10m",)
        assert load_polymarket_ws_token_ids(spool, post_kickoff_minutes=5, now_utc=now) == ()
        with pytest.raises(ValueError):
            load_polymarket_ws_token_ids(spool, post_kickoff_minutes=16, now_utc=now)
