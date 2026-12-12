from pathlib import Path

import pytest
from conftest import STATS_DATASET_SPEC, make_catalog
from pydantic import ValidationError

from nfl_lake.bronze.batch.catalog import Catalog, load_catalog
from nfl_lake.bronze.streams.config import load_streams_catalog, load_watchlist_catalog
from nfl_lake.cli import MAX_SEASON
from nfl_lake.platform.vocabulary import load_vocabulary
from nfl_lake.silver.nfl.core import OPTIONAL_CLEAN_DATASETS, REQUIRED_CLEAN_DATASETS

SINGLE_FILE_SPEC = {"release": "r", "file_pattern": "f.parquet", "key": ["a"]}


def test_repo_catalog_loads_and_no_two_datasets_read_the_same_file():
    catalog = load_catalog(Path(__file__).parents[1] / "catalog" / "datasets.yml")
    upstream_files = [
        (dataset.release, dataset.file_pattern, season)
        for dataset in catalog.select_datasets()
        for season in (
            range(dataset.min_season, (dataset.max_season or MAX_SEASON) + 1) if dataset.is_seasonal else [None]
        )
    ]
    assert len(set(upstream_files)) == len(upstream_files), "two datasets read the same upstream file"
    assert set(REQUIRED_CLEAN_DATASETS) | set(OPTIONAL_CLEAN_DATASETS) == set(catalog.datasets)


@pytest.mark.parametrize(
    "dataset_name, dataset_spec",
    [
        ("stats", {**STATS_DATASET_SPEC, "partitions": ["season"]}),
        ("stats", {**SINGLE_FILE_SPEC, "file_pattern": "f_{season}.parquet"}),
        ("stats", {**SINGLE_FILE_SPEC, "min_season": 2020}),
        ("stats", {**STATS_DATASET_SPEC, "file_pattern": "stats_{season}_{season}.parquet"}),
        ("stats", {**STATS_DATASET_SPEC, "key": []}),
        ("stats", {**STATS_DATASET_SPEC, "key": [""]}),
        ("stats", {**STATS_DATASET_SPEC, "key": ["player_id", "player_id"]}),
        ("stats", {**SINGLE_FILE_SPEC, "file_pattern": "../escape.parquet"}),
        ("stats", {**SINGLE_FILE_SPEC, "release": "bad/release"}),
        ("player-stats", STATS_DATASET_SPEC),
        ("2024_stats", STATS_DATASET_SPEC),
    ],
    ids=[
        "unknown setting",
        "season file without min_season",
        "min_season without a season file",
        "two season markers",
        "empty key",
        "blank key column",
        "key column twice",
        "path in file_pattern",
        "slash in release",
        "hyphen in name",
        "name starts with a digit",
    ],
)
def test_invalid_entry_is_refused(dataset_name, dataset_spec):
    make_catalog(stats=STATS_DATASET_SPEC, one=SINGLE_FILE_SPEC)
    with pytest.raises(ValidationError):
        make_catalog(**{dataset_name: dataset_spec})


def test_repo_that_is_not_owner_and_name_is_refused():
    with pytest.raises(ValidationError):
        Catalog.model_validate({"default_repo": "nflverse-data", "datasets": {"one": SINGLE_FILE_SPEC}})


def test_select_takes_none_for_all_and_refuses_unknown_names():
    catalog = make_catalog(stats=STATS_DATASET_SPEC, one=SINGLE_FILE_SPEC)
    assert [dataset.name for dataset in catalog.select_datasets()] == ["stats", "one"]
    assert [dataset.name for dataset in catalog.select_datasets(["one"])] == ["one"]
    assert catalog.select_datasets([]) == []
    with pytest.raises(ValueError):
        catalog.select_datasets(["nope"])


def test_repo_streams_watchlist_and_vocabulary_include_ws_and_tiered_cadence():
    streams = load_streams_catalog()
    watchlist = load_watchlist_catalog()
    vocab = load_vocabulary()

    assert streams.defaults.cadence.tier1_window_hours == 4.0
    assert streams.defaults.cadence.tier1_bovada_interval_seconds == 180
    assert streams.defaults.cadence.tier1_kalshi_interval_seconds == 300
    assert streams.defaults.cadence.tier1_polymarket_gamma_interval_seconds == 1800
    assert streams.defaults.cadence.tier2_window_days == 7
    assert streams.defaults.cadence.tier2_polymarket_gamma_interval_seconds == 7200
    assert streams.defaults.cadence.tier3_futures_interval_seconds == 21600
    assert streams.defaults.cadence.clv_anchor_offsets_minutes == (90, 30, 10, 2)
    assert streams.defaults.cadence.volatility_probability_delta == 0.015
    assert streams.defaults.cadence.volatility_line_delta == 0.5
    assert streams.defaults.cadence.volatility_burst_duration_seconds == 900
    assert streams.defaults.cadence.volatility_burst_interval_seconds == 90

    polymarket = streams.get_source("polymarket")
    assert polymarket.enabled is False
    assert streams.get_source("kalshi").enabled is False
    assert polymarket.endpoints["ws_market"].method == "WS"
    assert polymarket.endpoints["ws_market"].base_url_key == "clob_ws"
    assert polymarket.resolve_endpoint_url("ws_market") == "wss://ws-subscriptions-clob.polymarket.com/ws/market"
    assert polymarket.websocket is not None
    assert polymarket.websocket.url == "wss://ws-subscriptions-clob.polymarket.com/ws/market"

    assert watchlist.polymarket.ws_lookahead_days == 7
    assert watchlist.polymarket.gamma_rest_tier1_interval_seconds == 1800
    assert watchlist.polymarket.gamma_rest_tier2_interval_seconds == 7200
    assert "bronze.streams.websocket" in vocab.python_audit.infrastructure_modules
