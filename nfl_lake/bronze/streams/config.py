"""Configuration schemas and YAML loaders for Bronze market streams and NFL watchlists."""

from __future__ import annotations

import re
import urllib.parse
from collections.abc import Mapping
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

DEFAULT_STREAMS_CATALOG_PATH = Path(__file__).resolve().parent.parent.parent.parent / "catalog" / "streams.yml"
DEFAULT_WATCHLIST_CATALOG_PATH = Path(__file__).resolve().parent.parent.parent.parent / "catalog" / "watchlist.yml"

_SOURCE_NAME_PATTERN = re.compile(r"^[a-z][a-z0-9_]*$")


class _StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


def _require_http_url(url: str, field_name: str) -> None:
    parsed = urllib.parse.urlsplit(url)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError(f"{field_name} must be an http:// or https:// URL, got {url!r}")


class CadenceConfig(_StrictModel):
    """Kickoff-aware polling cadence settings in seconds, minutes, and hours."""

    catalog_interval_seconds: int = Field(21600, ge=60)
    snapshot_far_interval_seconds: int = Field(7200, ge=60)
    snapshot_gameday_interval_seconds: int = Field(1800, ge=60)
    snapshot_prekick_interval_seconds: int = Field(600, ge=60)
    prekick_window_minutes: int = Field(90, ge=1)
    gameday_window_hours: int = Field(24, ge=1)
    fallback_interval_seconds: int = Field(1800, ge=60)
    backfill_interval_seconds: int = Field(86400, ge=300)


class StreamDefaultsConfig(_StrictModel):
    """Global HTTP transport, retry, circuit breaker, and cadence defaults."""

    user_agent: str = Field(min_length=1)
    timeout_seconds: float = Field(20.0, gt=0)
    max_retries: int = Field(3, ge=0)
    backoff_base_seconds: float = Field(1.0, gt=0)
    backoff_max_seconds: float = Field(30.0, gt=0)
    cloudflare_403_cooldown_seconds: int = Field(1800, ge=60)
    circuit_breaker_failure_threshold: int = Field(5, ge=1)
    circuit_breaker_cooldown_seconds: int = Field(600, ge=30)
    dlq_snippet_bytes: int = Field(2048, ge=128)
    max_response_bytes: int = Field(33554432, ge=1024)
    cadence: CadenceConfig = Field(default_factory=CadenceConfig)

    @model_validator(mode="after")
    def _validate_backoff_bounds(self) -> StreamDefaultsConfig:
        if self.backoff_max_seconds < self.backoff_base_seconds:
            raise ValueError("backoff_max_seconds must be >= backoff_base_seconds")
        return self


class EndpointConfig(_StrictModel):
    """Definition of one HTTP endpoint under a configured stream source."""

    path: str = Field(min_length=1)
    method: Literal["GET", "POST"] = "GET"
    base_url_key: str | None = None
    batch_size: int | None = Field(default=None, ge=1)
    params: dict[str, str | int | bool] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _validate_path(self) -> EndpointConfig:
        if not self.path.startswith("/"):
            raise ValueError(f"endpoint path must start with '/': {self.path!r}")
        return self


class StreamSourceConfig(_StrictModel):
    """Per-source rate limits, HTTP overrides, and endpoint definitions."""

    enabled: bool = True
    base_url: str = Field(min_length=1)
    secondary_base_urls: dict[str, str] = Field(default_factory=dict)
    rate_limit_rps: float = Field(gt=0)
    burst_capacity: int = Field(1, ge=1)
    max_workers: int = Field(1, ge=1, le=16)
    timeout_seconds: float | None = Field(default=None, gt=0)
    cloudflare_403_cooldown_seconds: int | None = Field(default=None, ge=60)
    circuit_breaker_failure_threshold: int | None = Field(default=None, ge=1)
    circuit_breaker_cooldown_seconds: int | None = Field(default=None, ge=30)
    headers: dict[str, str] = Field(default_factory=dict)
    endpoints: dict[str, EndpointConfig] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _validate_urls_and_endpoints(self) -> StreamSourceConfig:
        _require_http_url(self.base_url, "base_url")
        for key, url in self.secondary_base_urls.items():
            _require_http_url(url, f"secondary_base_urls[{key!r}]")
        for endpoint_name, endpoint in self.endpoints.items():
            if endpoint.base_url_key is not None and endpoint.base_url_key not in self.secondary_base_urls:
                raise ValueError(
                    f"endpoint {endpoint_name!r} references unknown base_url_key {endpoint.base_url_key!r}"
                )
        return self

    def base_url_for_endpoint(self, endpoint_name: str) -> str:
        endpoint = self.endpoints[endpoint_name]
        if endpoint.base_url_key is not None:
            return self.secondary_base_urls[endpoint.base_url_key]
        return self.base_url

    def resolve_endpoint_url(
        self,
        endpoint_name: str,
        *,
        path_params: Mapping[str, str] | None = None,
        query_params: Mapping[str, str | int | bool | None] | None = None,
    ) -> str:
        """Build a full URL for `endpoint_name` with quoted path parameters and encoded query parameters."""
        endpoint = self.endpoints[endpoint_name]
        base_url = self.base_url_for_endpoint(endpoint_name).rstrip("/")
        path = endpoint.path
        if path_params:
            encoded_path_params = {key: urllib.parse.quote(str(value), safe="") for key, value in path_params.items()}
            path = path.format(**encoded_path_params)
        merged_params: dict[str, str] = {}
        for key, value in endpoint.params.items():
            merged_params[key] = _encode_query_scalar(value)
        if query_params:
            for key, value in query_params.items():
                if value is None:
                    merged_params.pop(key, None)
                else:
                    merged_params[key] = _encode_query_scalar(value)
        full_url = f"{base_url}/{path.lstrip('/')}" if path != "/" else f"{base_url}/"
        if merged_params:
            return f"{full_url}?{urllib.parse.urlencode(merged_params)}"
        return full_url


def _encode_query_scalar(value: str | int | bool) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


class StreamsCatalog(_StrictModel):
    """Top-level `catalog/streams.yml` contract."""

    defaults: StreamDefaultsConfig
    sources: dict[str, StreamSourceConfig]

    @model_validator(mode="after")
    def _validate_sources(self) -> StreamsCatalog:
        if not self.sources:
            raise ValueError("streams catalog must define at least one source")
        invalid = [name for name in self.sources if not _SOURCE_NAME_PATTERN.fullmatch(name)]
        if invalid:
            raise ValueError(f"source names must be lower_snake_case identifiers: {invalid}")
        return self

    def get_source(self, source_name: str) -> StreamSourceConfig:
        if source_name not in self.sources:
            raise KeyError(f"unknown stream source: {source_name!r}")
        return self.sources[source_name]

    def effective_timeout_seconds(self, source_name: str) -> float:
        source = self.get_source(source_name)
        return self.defaults.timeout_seconds if source.timeout_seconds is None else source.timeout_seconds

    def effective_cloudflare_403_cooldown_seconds(self, source_name: str) -> int:
        source = self.get_source(source_name)
        if source.cloudflare_403_cooldown_seconds is not None:
            return source.cloudflare_403_cooldown_seconds
        return self.defaults.cloudflare_403_cooldown_seconds

    def effective_circuit_breaker_failure_threshold(self, source_name: str) -> int:
        source = self.get_source(source_name)
        if source.circuit_breaker_failure_threshold is not None:
            return source.circuit_breaker_failure_threshold
        return self.defaults.circuit_breaker_failure_threshold

    def effective_circuit_breaker_cooldown_seconds(self, source_name: str) -> int:
        source = self.get_source(source_name)
        if source.circuit_breaker_cooldown_seconds is not None:
            return source.circuit_breaker_cooldown_seconds
        return self.defaults.circuit_breaker_cooldown_seconds


class BovadaWatchlistConfig(_StrictModel):
    """NFL-only filtering rules for Bovada coupon capture."""

    coupon_path: str = "/football/nfl"
    query_params: dict[str, str | int | bool] = Field(default_factory=dict)
    pinned_event_ids: tuple[str, ...] = ()


class KalshiWatchlistConfig(_StrictModel):
    """NFL-only discovery and backfill rules for Kalshi."""

    series_category: str = "Sports"
    series_prefixes: tuple[str, ...] = ("KXNFL",)
    snapshot_series_prefixes: tuple[str, ...] = ()
    exclude_prefixes: tuple[str, ...] = ("KXMVE",)
    depth_exclude_suffixes: tuple[str, ...] = ()
    pinned_series_tickers: tuple[str, ...] = ()
    pinned_market_tickers: tuple[str, ...] = ()
    max_depth_markets: int = Field(50, ge=1)
    depth_min_volume: float = Field(0.0, ge=0.0)
    depth_lookahead_days: int | None = Field(default=None, ge=1)
    candlestick_period_interval_minutes: int = Field(60, ge=1)
    backfill_lookback_days: int = Field(7, ge=1)


class PolymarketWatchlistConfig(_StrictModel):
    """NFL-only discovery, order-book batching, and backfill rules for Polymarket."""

    gamma_tag_slug: str = "nfl"
    require_active: bool = True
    require_closed: bool = False
    require_enable_order_book: bool = True
    books_batch_size: int = Field(200, ge=1, le=500)
    game_slug_prefixes: tuple[str, ...] = ()
    depth_yes_token_only: bool = False
    depth_min_volume_usd: float = Field(0.0, ge=0.0)
    depth_require_book_quote: bool = False
    depth_lookahead_days: int | None = Field(default=None, ge=1)
    pinned_event_ids: tuple[str, ...] = ()
    pinned_token_ids: tuple[str, ...] = ()
    prices_history_interval: str = "1h"
    prices_history_fidelity: int = Field(60, ge=1)
    backfill_lookback_days: int = Field(7, ge=1)
    data_api_version: str = "v2"


class WatchlistCatalog(_StrictModel):
    """Top-level `catalog/watchlist.yml` contract."""

    sport: Literal["nfl"] = "nfl"
    bovada: BovadaWatchlistConfig = Field(default_factory=BovadaWatchlistConfig)
    kalshi: KalshiWatchlistConfig = Field(default_factory=KalshiWatchlistConfig)
    polymarket: PolymarketWatchlistConfig = Field(default_factory=PolymarketWatchlistConfig)


def load_streams_catalog(path: Path | str | None = None) -> StreamsCatalog:
    """Load and validate `catalog/streams.yml` or a custom streams YAML path."""
    target = DEFAULT_STREAMS_CATALOG_PATH if path is None else Path(path)
    return StreamsCatalog.model_validate(yaml.safe_load(target.read_text(encoding="utf-8")))


def load_watchlist_catalog(path: Path | str | None = None) -> WatchlistCatalog:
    """Load and validate `catalog/watchlist.yml` or a custom watchlist YAML path."""
    target = DEFAULT_WATCHLIST_CATALOG_PATH if path is None else Path(path)
    return WatchlistCatalog.model_validate(yaml.safe_load(target.read_text(encoding="utf-8")))
