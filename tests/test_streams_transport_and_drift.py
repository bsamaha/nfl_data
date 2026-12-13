"""Tests for Bronze stream configuration catalogs, injectable HTTP transport, and JSON structural drift."""

from __future__ import annotations

import hashlib
import http.client
import json
import zlib
from collections.abc import Callable
from datetime import timedelta
from email.utils import format_datetime
from pathlib import Path
from types import MappingProxyType
from typing import Any

import pytest
import yaml
from conftest import FakeClock, FakeHttpResponse, make_http_error
from hypothesis import given
from hypothesis import strategies as st
from pydantic import ValidationError

from nfl_lake.bronze.streams.config import (
    CadenceConfig,
    EndpointConfig,
    PolymarketWatchlistConfig,
    StreamDefaultsConfig,
    StreamsCatalog,
    StreamSourceConfig,
    TieredCadenceConfig,
    WatchlistCatalog,
    WebSocketConfig,
    load_streams_catalog,
    load_watchlist_catalog,
)
from nfl_lake.bronze.streams.drift import (
    detect_schema_drift,
    extract_schema_signature,
    is_empty_payload,
    merge_schema_signatures,
    schema_fingerprint,
)
from nfl_lake.bronze.streams.sources.base import is_cooldown_error
from nfl_lake.bronze.streams.transport import (
    HttpResponseRecord,
    HttpTransport,
    InMemoryTransportStateStore,
    TransportError,
    parse_retry_after,
    truncate_utf8_snippet,
)


def gzip_bytes(raw: bytes) -> bytes:
    compressor = zlib.compressobj(level=9, wbits=16 + zlib.MAX_WBITS)
    return compressor.compress(raw) + compressor.flush()


def request_headers_lower(request: Any) -> dict[str, str]:
    return {key.lower(): value for key, value in request.header_items()}


def make_test_streams_catalog(
    *,
    rate_limit_rps: float = 100.0,
    burst_capacity: int = 10,
    max_retries: int = 2,
    backoff_base_seconds: float = 1.0,
    backoff_max_seconds: float = 8.0,
    cloudflare_403_cooldown_seconds: int = 1800,
    circuit_breaker_failure_threshold: int = 3,
    circuit_breaker_cooldown_seconds: int = 600,
    dlq_snippet_bytes: int = 2048,
    max_response_bytes: int = 65536,
) -> StreamsCatalog:
    return StreamsCatalog.model_validate(
        {
            "defaults": {
                "user_agent": "test-streams/1.0",
                "timeout_seconds": 5.0,
                "max_retries": max_retries,
                "backoff_base_seconds": backoff_base_seconds,
                "backoff_max_seconds": backoff_max_seconds,
                "cloudflare_403_cooldown_seconds": cloudflare_403_cooldown_seconds,
                "circuit_breaker_failure_threshold": circuit_breaker_failure_threshold,
                "circuit_breaker_cooldown_seconds": circuit_breaker_cooldown_seconds,
                "dlq_snippet_bytes": dlq_snippet_bytes,
                "max_response_bytes": max_response_bytes,
            },
            "sources": {
                "alpha": {
                    "enabled": True,
                    "base_url": "https://alpha.example.test",
                    "secondary_base_urls": {"clob": "https://clob.example.test"},
                    "rate_limit_rps": rate_limit_rps,
                    "burst_capacity": burst_capacity,
                    "headers": {"Accept": "application/json"},
                    "endpoints": {
                        "items": {"path": "/items", "method": "GET", "params": {"active": True}},
                        "detail": {"path": "/items/{ticker}/detail", "method": "GET"},
                        "batch_post": {"path": "/books", "method": "POST", "base_url_key": "clob", "batch_size": 50},
                    },
                },
                "beta": {
                    "enabled": True,
                    "base_url": "https://beta.example.test",
                    "rate_limit_rps": rate_limit_rps,
                    "burst_capacity": burst_capacity,
                    "endpoints": {
                        "ping": {"path": "/ping", "method": "GET"},
                    },
                },
            },
        }
    )


def make_opener(handler: Callable[[int, Any], Any]) -> tuple[Callable[..., Any], list[Any]]:
    recorded: list[Any] = []

    def open_url(request: Any, timeout: float) -> Any:
        recorded.append(request)
        return handler(len(recorded), request)

    return open_url, recorded


def make_transport(
    catalog: StreamsCatalog,
    open_url: Callable[..., Any],
    clock: FakeClock,
    *,
    state_store: Any = None,
) -> HttpTransport:
    return HttpTransport(
        catalog,
        state_store=state_store,
        open_url=open_url,
        clock=clock.monotonic,
        utc_clock=clock.utc_now,
        sleep_fn=clock.sleep,
    )


def test_repo_streams_and_watchlist_catalogs_validate_and_resolve_urls(tmp_path: Path) -> None:
    streams = load_streams_catalog()
    watchlist = load_watchlist_catalog()

    assert set(streams.sources) == {"bovada", "kalshi", "polymarket"}
    assert watchlist.sport == "nfl"
    assert watchlist.kalshi.series_prefixes == ("KXNFL",)
    assert watchlist.kalshi.exclude_prefixes == ("KXMVE",)
    assert watchlist.polymarket.books_batch_size == 200
    assert watchlist.polymarket.depth_yes_token_only is True
    assert watchlist.polymarket.enable_prices_history_backfill is False
    assert watchlist.kalshi.max_depth_markets == 50

    kalshi = streams.get_source("kalshi")
    orderbook_url = kalshi.resolve_endpoint_url("orderbook", path_params={"ticker": "KXNFL/A B"})
    assert orderbook_url == "https://api.elections.kalshi.com/trade-api/v2/markets/KXNFL%2FA%20B/orderbook"

    polymarket = streams.get_source("polymarket")
    assert polymarket.base_url_for_endpoint("books") == "https://clob.polymarket.com"
    assert polymarket.base_url_for_endpoint("prices_history") == "https://data-api.polymarket.com"
    assert (
        polymarket.resolve_endpoint_url("prices_history", query_params={"token_id": "t1", "start": 100, "end": 200})
        == "https://data-api.polymarket.com/v2/prices-history?token_id=t1&start=100&end=200"
    )
    events_url = polymarket.resolve_endpoint_url(
        "events", query_params={"active": True, "closed": False, "tag_slug": "nfl"}
    )
    assert events_url == "https://gamma-api.polymarket.com/events?active=true&closed=false&tag_slug=nfl"

    custom_streams = tmp_path / "streams.yml"
    custom_streams.write_text(
        yaml.safe_dump(streams.model_dump(mode="json"), sort_keys=False),
        encoding="utf-8",
    )
    assert load_streams_catalog(custom_streams) == streams


def test_streams_and_watchlist_catalogs_reject_extra_fields_and_invalid_bounds(tmp_path: Path) -> None:
    streams_data = load_streams_catalog().model_dump(mode="json")
    streams_data["unexpected_root_key"] = 1
    bad_streams = tmp_path / "bad_streams.yml"
    bad_streams.write_text(yaml.safe_dump(streams_data), encoding="utf-8")
    with pytest.raises(ValidationError):
        load_streams_catalog(bad_streams)

    watchlist_data = load_watchlist_catalog().model_dump(mode="json")
    watchlist_data["kalshi"]["unexpected_field"] = True
    bad_watchlist = tmp_path / "bad_watchlist.yml"
    bad_watchlist.write_text(yaml.safe_dump(watchlist_data), encoding="utf-8")
    with pytest.raises(ValidationError):
        load_watchlist_catalog(bad_watchlist)

    with pytest.raises(ValidationError):
        CadenceConfig.model_validate({"catalog_interval_seconds": 60, "extra_field": True})
    with pytest.raises(ValidationError):
        StreamDefaultsConfig(user_agent="ua", backoff_base_seconds=10.0, backoff_max_seconds=5.0)
    with pytest.raises(ValidationError):
        EndpointConfig(path="relative/path")
    with pytest.raises(ValidationError):
        StreamSourceConfig(
            base_url="ftp://invalid.example.test",
            rate_limit_rps=1.0,
            endpoints={"e": EndpointConfig(path="/ok")},
        )
    with pytest.raises(ValidationError):
        StreamSourceConfig(
            base_url="https://valid.example.test",
            rate_limit_rps=1.0,
            endpoints={"e": EndpointConfig(path="/ok", base_url_key="missing")},
        )
    with pytest.raises(ValidationError):
        WatchlistCatalog.model_validate({"sport": "nba"})


def test_token_bucket_rate_limiting_uses_burst_then_sleeps_deterministically() -> None:
    catalog = make_test_streams_catalog(rate_limit_rps=2.0, burst_capacity=2)
    clock = FakeClock()
    open_url, requests = make_opener(lambda idx, req: FakeHttpResponse(b"{}"))
    transport = make_transport(catalog, open_url, clock)

    transport.request("alpha", "items")
    transport.request("alpha", "items")
    assert clock.sleeps == []

    transport.request("alpha", "items")
    assert len(clock.sleeps) == 1
    assert clock.sleeps[0] == pytest.approx(0.5)

    clock.advance(1.0)
    transport.request("alpha", "items")
    assert len(clock.sleeps) == 1
    assert len(requests) == 4


def test_wire_byte_tracking_gzip_streaming_and_max_response_bytes_enforcement() -> None:
    raw_payload = json.dumps({"ok": True, "padding": "x" * 1500}).encode("utf-8")
    compressed = gzip_bytes(raw_payload)
    assert len(compressed) < len(raw_payload)

    catalog = make_test_streams_catalog(max_response_bytes=len(raw_payload) + 100)
    clock = FakeClock()
    open_url, _ = make_opener(
        lambda idx, req: FakeHttpResponse(compressed, headers={"Content-Encoding": "gzip", "ETag": '"gz1"'})
    )
    transport = make_transport(catalog, open_url, clock)
    record = transport.request("alpha", "items")
    assert record.wire_bytes == len(compressed)
    assert record.raw_byte_length == len(raw_payload)
    assert record.payload_bytes == raw_payload
    assert record.payload_sha256 == hashlib.sha256(raw_payload).hexdigest()

    tight_catalog = make_test_streams_catalog(max_response_bytes=1024)
    bomb_raw = b'{"z":"' + (b"a" * 4000) + b'"}'
    bomb_gzip = gzip_bytes(bomb_raw)
    assert len(bomb_gzip) < 1024 < len(bomb_raw)

    store = InMemoryTransportStateStore()
    bomb_open_url, _ = make_opener(lambda idx, req: FakeHttpResponse(bomb_gzip, headers={"Content-Encoding": "gzip"}))
    tight_transport = make_transport(tight_catalog, bomb_open_url, clock, state_store=store)
    with pytest.raises(TransportError) as exc_info:
        tight_transport.request("alpha", "items")
    assert exc_info.value.error_kind == "response_too_large"
    assert len(store.dlq_entries) == 1
    assert store.dlq_entries[0].error_kind == "response_too_large"

    oversized_raw_open_url, _ = make_opener(lambda idx, req: FakeHttpResponse(b"a" * 2048))
    raw_transport = make_transport(tight_catalog, oversized_raw_open_url, clock)
    with pytest.raises(TransportError) as raw_exc:
        raw_transport.request("alpha", "items")
    assert raw_exc.value.error_kind == "response_too_large"

    header_too_big_open_url, _ = make_opener(
        lambda idx, req: FakeHttpResponse(b"{}", headers={"Content-Length": "4096"})
    )
    hdr_transport = make_transport(tight_catalog, header_too_big_open_url, clock)
    with pytest.raises(TransportError) as hdr_exc:
        hdr_transport.request("alpha", "items")
    assert hdr_exc.value.error_kind == "response_too_large"


def test_conditional_get_304_heartbeat_and_post_suppresses_if_none_match() -> None:
    catalog = make_test_streams_catalog()
    clock = FakeClock()
    store = InMemoryTransportStateStore()
    body = b'{"events":[{"id":"1"}]}'
    expected_sha = hashlib.sha256(body).hexdigest()

    def handler(attempt: int, request: Any) -> Any:
        headers = request_headers_lower(request)
        if request.get_method() == "POST":
            assert "if-none-match" not in headers
            assert "if-modified-since" not in headers
            return FakeHttpResponse(b"[]", headers={"ETag": '"post-etag"'})
        if attempt == 1:
            assert "if-none-match" not in headers
            return FakeHttpResponse(
                body,
                headers={"ETag": '"etag-1"', "Last-Modified": "Fri, 04 Dec 2026 14:00:00 GMT"},
            )
        assert headers.get("if-none-match") == '"etag-1"'
        assert headers.get("if-modified-since") == "Fri, 04 Dec 2026 14:00:00 GMT"
        raise make_http_error(request.full_url, 304, headers={"ETag": '"etag-1"'})

    open_url, requests = make_opener(handler)
    transport = make_transport(catalog, open_url, clock, state_store=store)

    first = transport.request("alpha", "items")
    assert first.http_status == 200
    assert not first.not_modified
    assert first.payload_sha256 == expected_sha
    assert first.wire_bytes == len(body)

    clock.advance(5.0)
    second = transport.request("alpha", "items")
    assert second.http_status == 304
    assert second.not_modified is True
    assert second.payload_sha256 == expected_sha
    assert second.previous_sha256 == expected_sha
    assert second.wire_bytes == 0
    assert second.raw_byte_length == 0
    assert second.payload_bytes == b""

    transport.request("alpha", "batch_post", json_body=[{"token_id": "t1"}], request_key="batch_1")
    transport.request("alpha", "batch_post", json_body=[{"token_id": "t1"}], request_key="batch_1")
    assert len(requests) == 4


def test_cloudflare_403_triggers_source_wide_cooldown_without_retry_and_isolates_other_sources() -> None:
    catalog = make_test_streams_catalog(cloudflare_403_cooldown_seconds=1800, max_retries=3)
    clock = FakeClock()
    store = InMemoryTransportStateStore()

    def handler(attempt: int, request: Any) -> Any:
        if "alpha.example.test" in request.full_url:
            raise make_http_error(request.full_url, 403, b"Cloudflare block")
        return FakeHttpResponse(b'{"pong":true}')

    open_url, requests = make_opener(handler)
    transport = make_transport(catalog, open_url, clock, state_store=store)

    with pytest.raises(TransportError) as err_403:
        transport.request("alpha", "items")
    assert err_403.value.error_kind == "cloudflare_403"
    assert err_403.value.http_status == 403
    assert err_403.value.retryable is False
    assert len(requests) == 1
    assert clock.sleeps == []
    assert len(store.dlq_entries) == 1
    assert store.dlq_entries[0].http_status == 403

    with pytest.raises(TransportError) as err_cooldown:
        transport.request("alpha", "detail", path_params={"ticker": "KXNFL-1"})
    assert err_cooldown.value.error_kind == "source_cooldown"
    assert len(requests) == 1

    beta_resp = transport.request("beta", "ping")
    assert beta_resp.http_status == 200
    assert len(requests) == 2

    clock.advance(1801.0)
    with pytest.raises(TransportError) as after_expiry:
        transport.request("alpha", "items")
    assert after_expiry.value.error_kind == "cloudflare_403"
    assert len(requests) == 3


def test_circuit_breaker_closed_open_half_open_probe_transitions() -> None:
    catalog = make_test_streams_catalog(
        max_retries=0,
        circuit_breaker_failure_threshold=2,
        circuit_breaker_cooldown_seconds=300,
    )
    clock = FakeClock()
    store = InMemoryTransportStateStore()
    mode = {"items": "fail"}

    def handler(attempt: int, request: Any) -> Any:
        if "/items/T1/detail" in request.full_url:
            return FakeHttpResponse(b'{"detail":1}')
        if mode["items"] == "fail":
            raise make_http_error(request.full_url, 503, b"unavailable")
        return FakeHttpResponse(b'{"ok":true}')

    open_url, requests = make_opener(handler)
    transport = make_transport(catalog, open_url, clock, state_store=store)

    for _ in range(2):
        with pytest.raises(TransportError) as err:
            transport.request("alpha", "items")
        assert err.value.error_kind == "http_server_error"

    breaker = store.get_circuit_breaker("alpha", "items")
    assert breaker is not None
    assert breaker.state == "open"
    assert breaker.consecutive_failures == 2

    with pytest.raises(TransportError) as open_err:
        transport.request("alpha", "items")
    assert open_err.value.error_kind == "circuit_open"
    assert len(requests) == 2

    other_endpoint = transport.request("alpha", "detail", path_params={"ticker": "T1"})
    assert other_endpoint.http_status == 200
    assert len(requests) == 3

    clock.advance(301.0)
    with pytest.raises(TransportError) as canary_fail:
        transport.request("alpha", "items")
    assert canary_fail.value.error_kind == "http_server_error"
    assert len(requests) == 4
    reopened = store.get_circuit_breaker("alpha", "items")
    assert reopened is not None and reopened.state == "open"

    with pytest.raises(TransportError) as blocked_again:
        transport.request("alpha", "items")
    assert blocked_again.value.error_kind == "circuit_open"
    assert len(requests) == 4

    clock.advance(301.0)
    mode["items"] = "ok"
    recovered = transport.request("alpha", "items")
    assert recovered.http_status == 200
    assert len(requests) == 5
    closed = store.get_circuit_breaker("alpha", "items")
    assert closed is not None
    assert closed.state == "closed"
    assert closed.consecutive_failures == 0
    assert closed.open_until_utc is None


def test_429_retry_after_and_5xx_exponential_backoff_and_non_retry_4xx() -> None:
    catalog = make_test_streams_catalog(max_retries=3, backoff_base_seconds=1.0, backoff_max_seconds=6.0)
    clock = FakeClock()
    store = InMemoryTransportStateStore()
    http_date = format_datetime(clock.utc + timedelta(seconds=4), usegmt=True)

    def handler(attempt: int, request: Any) -> Any:
        if attempt == 1:
            raise make_http_error(request.full_url, 429, headers={"Retry-After": "2.5"})
        if attempt == 2:
            raise make_http_error(request.full_url, 429, headers={"Retry-After": http_date})
        if attempt == 3:
            raise make_http_error(request.full_url, 502)
        return FakeHttpResponse(b'{"recovered":true}')

    open_url, requests = make_opener(handler)
    transport = make_transport(catalog, open_url, clock, state_store=store)
    resp = transport.request("alpha", "items")
    assert resp.http_status == 200
    assert len(requests) == 4
    assert clock.sleeps[0] == pytest.approx(2.5)
    assert clock.sleeps[1] == pytest.approx(1.5)
    assert clock.sleeps[2] == pytest.approx(4.0)

    assert parse_retry_after("999", now_utc=clock.utc, max_seconds=6.0) == 6.0
    assert (
        parse_retry_after(
            format_datetime(clock.utc - timedelta(seconds=10), usegmt=True), now_utc=clock.utc, max_seconds=6.0
        )
        == 0.0
    )
    assert parse_retry_after("not-a-date", now_utc=clock.utc, max_seconds=6.0) is None

    net_clock = FakeClock()
    net_open_url, net_requests = make_opener(
        lambda idx, req: (
            (_ for _ in ()).throw(http.client.RemoteDisconnected("drop")) if idx <= 2 else FakeHttpResponse(b"{}")
        )
    )
    net_transport = make_transport(catalog, net_open_url, net_clock)
    assert net_transport.request("alpha", "items").http_status == 200
    assert len(net_requests) == 3
    assert net_clock.sleeps == [1.0, 2.0]

    for status_code in (400, 401, 404, 410):
        err_store = InMemoryTransportStateStore()
        err_clock = FakeClock()
        err_open, err_reqs = make_opener(
            lambda idx, req, code=status_code: (_ for _ in ()).throw(make_http_error(req.full_url, code, b"bad"))
        )
        err_transport = make_transport(catalog, err_open, err_clock, state_store=err_store)
        with pytest.raises(TransportError) as exc_info:
            err_transport.request("alpha", "items")
        assert exc_info.value.http_status == status_code
        assert exc_info.value.error_kind == ("http_gone" if status_code == 410 else "http_client_error")
        assert is_cooldown_error(exc_info.value.error_kind) is False
        assert exc_info.value.retryable is False
        assert len(err_reqs) == 1
        assert err_clock.sleeps == []
        assert len(err_store.dlq_entries) == 1
        assert err_store.dlq_entries[0].error_kind == exc_info.value.error_kind
        assert err_store.get_circuit_breaker("alpha", "items") is None


def test_dlq_truncation_is_utf8_safe_and_bounded_to_2kb() -> None:
    prefix = "a" * 2046
    emoji_text = prefix + "\U0001f3c8" + "trailing"
    truncated = truncate_utf8_snippet(emoji_text, 2048)
    encoded = truncated.encode("utf-8")
    assert len(encoded) <= 2048
    assert encoded.decode("utf-8") == truncated
    assert truncated == prefix

    cjk_text = "\u4e2d" * 1000
    cjk_truncated = truncate_utf8_snippet(cjk_text.encode("utf-8"), 2048)
    assert len(cjk_truncated.encode("utf-8")) <= 2048
    assert cjk_truncated.encode("utf-8").decode("utf-8") == cjk_truncated

    catalog = make_test_streams_catalog(max_retries=0, dlq_snippet_bytes=2048)
    clock = FakeClock()
    store = InMemoryTransportStateStore()
    bad_json = b"{" + b'"x":"' + ("\U0001f3c8" * 900).encode("utf-8")
    open_url, _ = make_opener(lambda idx, req: FakeHttpResponse(bad_json))
    transport = make_transport(catalog, open_url, clock, state_store=store)
    with pytest.raises(TransportError) as exc_info:
        transport.request("alpha", "items")
    assert exc_info.value.error_kind == "invalid_json"
    assert len(store.dlq_entries) == 1
    dlq_entry = store.dlq_entries[0]
    assert dlq_entry.cycle_id is None
    assert len(dlq_entry.body_snippet.encode("utf-8")) <= 2048

    invalid_all_ff = truncate_utf8_snippet(b"\xff" * 2048, 2048)
    assert len(invalid_all_ff.encode("utf-8")) <= 2048
    assert invalid_all_ff.encode("utf-8").decode("utf-8") == invalid_all_ff

    trailing_incomplete = truncate_utf8_snippet((b"a" * 2047) + b"\xc3", 2048)
    assert len(trailing_incomplete.encode("utf-8")) <= 2048
    assert trailing_incomplete == "a" * 2047

    err_store = InMemoryTransportStateStore()
    err_open, _ = make_opener(
        lambda idx, req: (_ for _ in ()).throw(make_http_error(req.full_url, 400, b"\xff" * 2048))
    )
    err_transport = make_transport(catalog, err_open, clock, state_store=err_store)
    with pytest.raises(TransportError):
        err_transport.request("alpha", "items")
    assert len(err_store.dlq_entries) == 1
    assert len(err_store.dlq_entries[0].body_snippet.encode("utf-8")) <= 2048


def test_drift_detection_rules_numbers_bools_arrays_nullability_and_empty_baseline() -> None:
    sig_one = extract_schema_signature({"events": [{"id": 1, "price": 10, "live": False, "note": "a"}]})
    sig_two = extract_schema_signature(
        {
            "events": [
                {"id": 2, "price": 12.5, "live": True, "note": None},
                {"id": 3, "price": 9.25, "live": False, "note": "b"},
            ]
        }
    )
    assert sig_one["$.events[*].price"] == ["number"]
    assert sig_one["$.events[*].live"] == ["bool"]
    assert sig_two["$.events[*].note"] == ["null", "str"]
    assert detect_schema_drift(sig_one, sig_two).has_drift is False
    assert detect_schema_drift(sig_two, sig_one).has_drift is False

    sig_bool_to_num = extract_schema_signature({"events": [{"id": 1, "price": 10, "live": 1, "note": "a"}]})
    bool_drift = detect_schema_drift(sig_one, sig_bool_to_num)
    assert bool_drift.has_drift is True
    assert bool_drift.type_changes == {"$.events[*].live": (("bool",), ("number",))}

    sig_only_null = extract_schema_signature({"events": [{"id": 1, "price": 10, "live": False, "note": None}]})
    null_to_str_drift = detect_schema_drift(sig_only_null, sig_one)
    assert null_to_str_drift.has_drift is True
    assert null_to_str_drift.type_changes == {"$.events[*].note": (("null",), ("str",))}

    sig_added_removed = extract_schema_signature({"events": [{"id": 1, "price": 10, "extra": "x"}]})
    path_drift = detect_schema_drift(sig_one, sig_added_removed)
    assert path_drift.added_paths == ("$.events[*].extra",)
    assert path_drift.removed_paths == ("$.events[*].live", "$.events[*].note")

    assert is_empty_payload({}) and is_empty_payload([])
    empty_sig = extract_schema_signature({})
    assert detect_schema_drift(sig_one, empty_sig, is_empty_valid=True).has_drift is False
    assert detect_schema_drift(sig_one, empty_sig, is_empty_valid=False).has_drift is True


json_primitives = st.one_of(
    st.none(),
    st.booleans(),
    st.integers(min_value=-10000, max_value=10000),
    st.floats(min_value=-10000.0, max_value=10000.0, allow_nan=False, allow_infinity=False),
    st.text(alphabet="abc012_", max_size=8),
)

json_values = st.recursive(
    json_primitives,
    lambda children: st.one_of(
        st.lists(children, min_size=1, max_size=4),
        st.dictionaries(st.text(alphabet="abcxyz", min_size=1, max_size=5), children, min_size=1, max_size=4),
    ),
    max_leaves=15,
)


def _repeat_nonempty_lists(value: object, multiplier: int) -> object:
    if isinstance(value, list):
        transformed = [_repeat_nonempty_lists(item, multiplier) for item in value]
        return transformed * multiplier
    if isinstance(value, dict):
        return {key: _repeat_nonempty_lists(item, multiplier) for key, item in reversed(list(value.items()))}
    return value


def _ints_to_floats(value: object) -> object:
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return float(value) + 0.5
    if isinstance(value, list):
        return [_ints_to_floats(item) for item in value]
    if isinstance(value, dict):
        return {key: _ints_to_floats(item) for key, item in value.items()}
    return value


@given(payload=json_values, multiplier=st.integers(min_value=1, max_value=4))
def test_schema_signature_and_fingerprint_invariant_to_array_length_and_key_order(
    payload: object, multiplier: int
) -> None:
    base_sig = extract_schema_signature(payload)
    repeated_sig = extract_schema_signature(_repeat_nonempty_lists(payload, multiplier))
    float_sig = extract_schema_signature(_ints_to_floats(payload))

    assert base_sig == repeated_sig
    assert schema_fingerprint(base_sig) == schema_fingerprint(repeated_sig)
    assert base_sig == float_sig
    assert schema_fingerprint(base_sig) == schema_fingerprint(float_sig)
    assert all(types == sorted(set(types)) and len(types) >= 1 for types in base_sig.values())


@given(
    payload=st.dictionaries(
        st.text(alphabet="abcdef", min_size=1, max_size=4),
        st.one_of(
            st.booleans(),
            st.integers(-100, 100),
            st.text(alphabet="xyz", max_size=5),
        ),
        min_size=1,
        max_size=5,
    ),
    null_flags=st.lists(st.booleans(), min_size=5, max_size=5),
)
def test_nullability_oscillation_never_triggers_drift_for_typed_fields(
    payload: dict[str, object], null_flags: list[bool]
) -> None:
    baseline_sig = extract_schema_signature([payload])
    toggled = {key: (None if flag else val) for (key, val), flag in zip(payload.items(), null_flags, strict=False)}
    combined_sig = extract_schema_signature([payload, toggled])
    assert detect_schema_drift(baseline_sig, combined_sig).has_drift is False
    assert detect_schema_drift(combined_sig, baseline_sig).has_drift is False


def test_drift_deeply_nested_arrays_with_alternating_null_int_float_bool() -> None:
    inner_a: object = [{"v": [1, None, 2.5]}, {"v": [None, 3]}, {"flag": [True, None, False]}]
    inner_b: object = [{"v": [None, 4.0]}, {"flag": [False, True]}]
    for _ in range(25):
        inner_a = [inner_a]
        inner_b = [inner_b]

    sig_a = extract_schema_signature(inner_a)
    sig_b = extract_schema_signature(inner_b)
    assert detect_schema_drift(sig_a, sig_b).has_drift is False
    assert detect_schema_drift(sig_b, sig_a).has_drift is False

    inner_c: object = [{"v": [True, 1]}]
    for _ in range(25):
        inner_c = [inner_c]
    drift_ac = detect_schema_drift(sig_a, extract_schema_signature(inner_c))
    assert drift_ac.has_drift is True


def test_circuit_breaker_half_open_canary_failure_advances_open_until_in_spool(tmp_path: Path) -> None:
    from nfl_lake.bronze.streams.spool import StreamSpool
    from nfl_lake.platform.store import LakeStore

    catalog = make_test_streams_catalog(
        max_retries=0,
        circuit_breaker_failure_threshold=2,
        circuit_breaker_cooldown_seconds=120,
    )
    clock = FakeClock()
    spool = StreamSpool(LakeStore(tmp_path / "lake"))
    open_url, _ = make_opener(lambda idx, req: (_ for _ in ()).throw(make_http_error(req.full_url, 503, b"down")))
    transport = make_transport(catalog, open_url, clock, state_store=spool)

    for _ in range(2):
        with pytest.raises(TransportError):
            transport.request("alpha", "items")
    first_breaker = spool.get_circuit_breaker("alpha", "items")
    assert first_breaker is not None and first_breaker.state == "open"
    assert first_breaker.open_until_utc is not None

    clock.advance(121.0)
    with pytest.raises(TransportError) as err:
        transport.request("alpha", "items")
    assert err.value.error_kind == "http_server_error"
    reopened = spool.get_circuit_breaker("alpha", "items")
    assert reopened is not None
    assert reopened.state == "open"
    assert reopened.open_until_utc is not None
    assert reopened.open_until_utc > first_breaker.open_until_utc


def test_http_response_record_parse_json_caches_parsed_payload_including_falsy_values() -> None:
    catalog = make_test_streams_catalog()
    clock = FakeClock()

    cases: list[tuple[bytes, Any, bool]] = [
        (b'{"nested":[1,2]}', {"nested": [1, 2]}, True),
        (b"null", None, False),
        (b"false", False, False),
        (b"[]", [], True),
        (b"{}", {}, True),
    ]
    for raw_body, expected, check_container_identity in cases:
        open_url, _ = make_opener(lambda idx, req, body=raw_body: FakeHttpResponse(body))
        transport = make_transport(catalog, open_url, clock)
        record = transport.request("alpha", "items")

        first = record.parse_json()
        second = record.parse_json()
        assert first == expected
        assert first is second
        if check_container_identity:
            assert first is not json.loads(raw_body)

        manual = HttpResponseRecord(
            source_name=record.source_name,
            endpoint_name=record.endpoint_name,
            request_url=record.request_url,
            request_key=record.request_key,
            http_status=record.http_status,
            not_modified=record.not_modified,
            payload_bytes=record.payload_bytes,
            payload_sha256=record.payload_sha256,
            previous_sha256=record.previous_sha256,
            wire_bytes=record.wire_bytes,
            raw_byte_length=record.raw_byte_length,
            elapsed_ms=record.elapsed_ms,
            etag=record.etag,
            last_modified=record.last_modified,
            captured_at_utc=record.captured_at_utc,
        )
        assert manual == record
        assert hash(manual) == hash(record)
        assert manual.parse_json() == expected
        if check_container_identity:
            assert manual.parse_json() is not manual.parse_json()

    open_raw, _ = make_opener(lambda idx, req: FakeHttpResponse(b'{"deferred":1}'))
    deferred = make_transport(catalog, open_raw, clock).request("alpha", "items", expect_json=False)
    assert deferred.parse_json() == {"deferred": 1}
    assert deferred.parse_json() is not deferred.parse_json()


def test_extract_schema_signature_max_array_items_bounds_scan_and_preserves_homogeneous_signatures() -> None:
    homogeneous = {
        "events": [{"id": i, "price": float(i), "tags": ["nfl", "live"]} for i in range(40)],
    }
    full_sig = extract_schema_signature(homogeneous)
    bounded_sig = extract_schema_signature(homogeneous, max_array_items=5)
    assert bounded_sig == full_sig
    assert schema_fingerprint(bounded_sig) == schema_fingerprint(full_sig)

    heterogeneous = [
        *({"val": i} for i in range(5)),
        {"val": "late", "late_key": True},
    ]
    assert extract_schema_signature(heterogeneous, max_array_items=5) == {
        "$": ["array"],
        "$[*]": ["object"],
        "$[*].val": ["number"],
    }
    assert extract_schema_signature(heterogeneous, max_array_items=6) == extract_schema_signature(heterogeneous)
    assert extract_schema_signature(heterogeneous) == {
        "$": ["array"],
        "$[*]": ["object"],
        "$[*].late_key": ["bool"],
        "$[*].val": ["number", "str"],
    }

    tuple_payload = tuple({"k": i} if i < 3 else {"k": "late", "extra": True} for i in range(5))
    assert extract_schema_signature(tuple_payload, max_array_items=3) == {
        "$": ["array"],
        "$[*]": ["object"],
        "$[*].k": ["number"],
    }
    nested = {"outer": [{"inner": [1, 2, "late"]}]}
    assert extract_schema_signature(nested, max_array_items=2)["$.outer[*].inner[*]"] == ["number"]
    assert extract_schema_signature(nested)["$.outer[*].inner[*]"] == ["number", "str"]

    proxy_sig = extract_schema_signature(MappingProxyType({"a": 1, "b": (True, None)}))
    assert proxy_sig == {"$": ["object"], "$.a": ["number"], "$.b": ["array"], "$.b[*]": ["bool", "null"]}
    assert extract_schema_signature([{True: 1}, {1: "x"}]) == {
        "$": ["array"],
        "$[*]": ["object"],
        "$[*].1": ["str"],
        "$[*].True": ["number"],
    }
    assert extract_schema_signature({"a.b": 1, "a": {"b": "x"}}) == {
        "$": ["object"],
        "$.a": ["object"],
        "$.a.b": ["number", "str"],
    }
    assert extract_schema_signature({"custom": [b"raw", "text"]}) == {
        "$": ["object"],
        "$.custom": ["array"],
        "$.custom[*]": ["bytes", "str"],
    }

    for invalid_limit in (0, -1, True, False):
        with pytest.raises(ValueError):
            extract_schema_signature([1, 2], max_array_items=invalid_limit)


def test_websocket_tiered_cadence_and_ws_transport_rejection() -> None:
    ws_cfg = WebSocketConfig(url="wss://ws-subscriptions-clob.polymarket.com/ws/market")
    assert ws_cfg.ping_interval_seconds == 10.0
    assert ws_cfg.flush_interval_seconds == 5.0
    assert ws_cfg.immediate_flush_probability_delta == 0.01
    assert ws_cfg.reconnect_base_seconds == 1.0
    assert ws_cfg.reconnect_max_seconds == 60.0
    assert ws_cfg.max_subscriptions_per_conn == 500
    assert ws_cfg.custom_feature_enabled is True
    assert WebSocketConfig(url="ws://localhost:8080/ws").url == "ws://localhost:8080/ws"

    for bad_ws in (
        {"url": "https://example.test/ws"},
        {"url": "ftp://example.test/ws"},
        {"url": "wss://"},
        {"url": "wss://example.test/ws", "reconnect_base_seconds": 10.0, "reconnect_max_seconds": 5.0},
        {"url": "wss://example.test/ws", "immediate_flush_probability_delta": 0.0},
        {"url": "wss://example.test/ws", "immediate_flush_probability_delta": 1.5},
        {"url": "wss://example.test/ws", "unexpected": 1},
    ):
        with pytest.raises(ValidationError):
            WebSocketConfig.model_validate(bad_ws)

    tiered = TieredCadenceConfig()
    assert isinstance(tiered, CadenceConfig)
    assert tiered.catalog_interval_seconds == 21600
    assert tiered.clv_anchor_offsets_minutes == (90, 30, 10, 2)
    with pytest.raises(ValidationError):
        TieredCadenceConfig(clv_anchor_offsets_minutes=(90, 0))
    with pytest.raises(ValidationError):
        TieredCadenceConfig.model_validate({"extra_field": 1})
    with pytest.raises(ValidationError):
        PolymarketWatchlistConfig(ws_lookahead_days=0)

    ws_source = StreamSourceConfig(
        base_url="https://api.example.test",
        secondary_base_urls={"ws_feed": "wss://ws.example.test"},
        rate_limit_rps=5.0,
        endpoints={"ws_market": EndpointConfig(path="/ws/market", method="WS", base_url_key="ws_feed")},
        websocket=ws_cfg,
    )
    assert ws_source.resolve_endpoint_url("ws_market") == "wss://ws.example.test/ws/market"

    for bad_secondary in (
        {"ws_feed": "https://not-ws.example.test"},
        {"http_feed": "wss://ws-for-http.example.test"},
        {"unused": "wss://unreferenced-ws.example.test"},
        {"ws_feed": "ftp://bad-scheme.example.test"},
    ):
        endpoints = (
            {"ws_market": EndpointConfig(path="/ws", method="WS", base_url_key="ws_feed")}
            if "ws_feed" in bad_secondary
            else {
                "items": EndpointConfig(
                    path="/items", method="GET", base_url_key="http_feed" if "http_feed" in bad_secondary else None
                )
            }
        )
        with pytest.raises(ValidationError):
            StreamSourceConfig(
                base_url="https://api.example.test",
                secondary_base_urls=bad_secondary,
                rate_limit_rps=5.0,
                endpoints=endpoints,
            )

    with pytest.raises(ValidationError):
        StreamSourceConfig(
            base_url="https://api.example.test",
            secondary_base_urls={"shared": "wss://ws.example.test"},
            rate_limit_rps=5.0,
            endpoints={
                "ws_ep": EndpointConfig(path="/ws", method="WS", base_url_key="shared"),
                "http_ep": EndpointConfig(path="/http", method="GET", base_url_key="shared"),
            },
        )

    ws_catalog = StreamsCatalog.model_validate(
        {
            "defaults": {"user_agent": "test/1.0"},
            "sources": {
                "alpha": {
                    "enabled": True,
                    "base_url": "https://api.example.test",
                    "secondary_base_urls": {"ws_feed": "wss://ws.example.test"},
                    "rate_limit_rps": 5.0,
                    "endpoints": {
                        "ws_market": {"path": "/ws/market", "method": "WS", "base_url_key": "ws_feed"},
                    },
                }
            },
        }
    )
    clock = FakeClock()
    open_url, requests = make_opener(lambda idx, req: FakeHttpResponse(b"{}"))
    transport = make_transport(ws_catalog, open_url, clock)
    with pytest.raises(ValueError):
        transport.request("alpha", "ws_market")
    assert requests == []

    shipped_transport = make_transport(load_streams_catalog(), open_url, clock)
    with pytest.raises(ValueError):
        shipped_transport.request("polymarket", "ws_market")
    assert requests == []


def test_union_schema_baseline_suppresses_page_shape_oscillation_while_catching_new_fields_and_type_conflicts() -> None:
    page_a = extract_schema_signature([{"id": "1", "featuredOrder": 1, "note": None}])
    page_b = extract_schema_signature([{"id": "2", "seriesSlug": "nfl", "note": "playoff"}])

    merged = merge_schema_signatures(page_a, page_b)
    assert merged["$[*].featuredOrder"] == ["number"]
    assert merged["$[*].seriesSlug"] == ["str"]
    assert merged["$[*].note"] == ["null", "str"]

    assert detect_schema_drift(merged, page_a, allow_partial_subset=True).has_drift is False
    assert detect_schema_drift(merged, page_b, allow_partial_subset=True).has_drift is False
    kalshi_base = extract_schema_signature({"markets": [{"ticker": "A"}], "cursor": ""})
    assert (
        detect_schema_drift(
            kalshi_base, extract_schema_signature({"markets": [], "cursor": ""}), allow_partial_subset=True
        ).has_drift
        is False
    )

    new_field_page = extract_schema_signature([{"id": "3", "brandNew": True}])
    added_drift = detect_schema_drift(merged, new_field_page, allow_partial_subset=True)
    assert added_drift.has_drift is True
    assert added_drift.added_paths == ("$[*].brandNew",)
    assert added_drift.removed_paths == ()

    bad_type_page = extract_schema_signature([{"id": 999}])
    type_drift = detect_schema_drift(merged, bad_type_page, allow_partial_subset=True)
    assert type_drift.has_drift is True
    assert type_drift.type_changes == {"$[*].id": (("str",), ("number",))}


def test_half_open_canary_probe_serializes_concurrent_workers_without_spurious_rejections() -> None:
    import threading
    from concurrent.futures import ThreadPoolExecutor

    catalog = make_test_streams_catalog(
        max_retries=0,
        circuit_breaker_failure_threshold=2,
        circuit_breaker_cooldown_seconds=300,
    )
    clock = FakeClock()
    store = InMemoryTransportStateStore()
    mode = {"status": "fail"}
    canary_entered = threading.Event()
    release_canary = threading.Event()
    call_count = 0
    call_lock = threading.Lock()

    def handler(attempt: int, request: Any) -> Any:
        nonlocal call_count
        with call_lock:
            call_count += 1
            current = call_count
        if mode["status"] == "fail":
            raise make_http_error(request.full_url, 503, b"unavailable")
        if current == 3:
            canary_entered.set()
            assert release_canary.wait(timeout=5.0)
        return FakeHttpResponse(b'{"ok":true}')

    open_url, _ = make_opener(handler)
    transport = make_transport(catalog, open_url, clock, state_store=store)

    for _ in range(2):
        with pytest.raises(TransportError):
            transport.request("alpha", "items")
    assert store.get_circuit_breaker("alpha", "items").state == "open"

    clock.advance(301.0)
    mode["status"] = "ok"

    def run_req(idx: int) -> int:
        if idx > 0:
            assert canary_entered.wait(timeout=5.0)
        return transport.request("alpha", "items", request_key=f"k{idx}").http_status

    with ThreadPoolExecutor(max_workers=4) as executor:
        futures = [executor.submit(run_req, i) for i in range(4)]
        assert canary_entered.wait(timeout=5.0)
        release_canary.set()
        statuses = [fut.result(timeout=5.0) for fut in futures]

    assert statuses == [200, 200, 200, 200]
    assert store.get_circuit_breaker("alpha", "items").state == "closed"

    fail_clock = FakeClock()
    fail_store = InMemoryTransportStateStore()
    fail_entered = threading.Event()
    fail_release = threading.Event()
    fail_calls = 0

    def failing_canary_handler(attempt: int, request: Any) -> Any:
        nonlocal fail_calls
        with call_lock:
            fail_calls += 1
            current = fail_calls
        if current == 3:
            fail_entered.set()
            assert fail_release.wait(timeout=5.0)
        raise make_http_error(request.full_url, 503, b"still down")

    fail_open_url, fail_requests = make_opener(failing_canary_handler)
    fail_transport = make_transport(catalog, fail_open_url, fail_clock, state_store=fail_store)
    for _ in range(2):
        with pytest.raises(TransportError):
            fail_transport.request("alpha", "items")
    fail_clock.advance(301.0)

    def run_fail_req(idx: int) -> str:
        if idx > 0:
            assert fail_entered.wait(timeout=5.0)
        try:
            fail_transport.request("alpha", "items", request_key=f"f{idx}")
        except TransportError as exc:
            return exc.error_kind
        return "unexpected_ok"

    with ThreadPoolExecutor(max_workers=4) as executor:
        futures = [executor.submit(run_fail_req, i) for i in range(4)]
        assert fail_entered.wait(timeout=5.0)
        fail_release.set()
        outcomes = [fut.result(timeout=5.0) for fut in futures]

    assert sorted(outcomes) == ["circuit_open", "circuit_open", "circuit_open", "http_server_error"]
    assert len(fail_requests) == 3
