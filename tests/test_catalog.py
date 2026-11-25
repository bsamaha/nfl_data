from pathlib import Path

import pytest
from conftest import STATS_DATASET_SPEC, make_catalog
from pydantic import ValidationError

from nfl_lake.catalog import Catalog, load_catalog
from nfl_lake.core import OPTIONAL_CLEAN_DATASETS, REQUIRED_CLEAN_DATASETS

SINGLE_FILE_SPEC = {"release": "r", "file_pattern": "f.parquet", "key": ["a"]}


def test_repo_catalog_loads_and_no_two_datasets_read_the_same_file():
    catalog = load_catalog(Path(__file__).parents[1] / "catalog" / "datasets.yml")
    # Datasets may share a file pattern when their seasons do not overlap. 2999 is the last season --seasons takes.
    upstream_files = [
        (dataset.release, dataset.file_pattern, season)
        for dataset in catalog.select_datasets()
        for season in (range(dataset.min_season, (dataset.max_season or 2999) + 1) if dataset.is_seasonal else [None])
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
    make_catalog(stats=STATS_DATASET_SPEC, one=SINGLE_FILE_SPEC)  # the two entries the cases start from are valid
    with pytest.raises(ValidationError):
        make_catalog(**{dataset_name: dataset_spec})


def test_repo_that_is_not_owner_and_name_is_refused():
    with pytest.raises(ValidationError):
        Catalog.model_validate({"default_repo": "nflverse-data", "datasets": {"one": SINGLE_FILE_SPEC}})


def test_select_takes_none_for_all_and_refuses_unknown_names():
    catalog = make_catalog(stats=STATS_DATASET_SPEC, one=SINGLE_FILE_SPEC)
    assert [dataset.name for dataset in catalog.select_datasets()] == ["stats", "one"]
    assert [dataset.name for dataset in catalog.select_datasets(["one"])] == ["one"]
    assert catalog.select_datasets([]) == []  # an empty list is no dataset, not every dataset
    with pytest.raises(ValueError):
        catalog.select_datasets(["nope"])
