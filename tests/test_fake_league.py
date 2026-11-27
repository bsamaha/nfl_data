"""The league that fake_league.py generates passes every check of a core and a feature build, with no warning, and
the features of that build show its 2015 lookback as fake_league.py describes it.

Tests built on the league then fail only for their own reason. When a new check fails here, give the league what the
check needs, unless the league shows a case the check gets wrong.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import fake_league
import polars as pl
import pytest
import yaml

from nfl_lake.catalog import Catalog
from nfl_lake.checks import CheckReport
from nfl_lake.core import CoreBuildSummary, build_core_tables
from nfl_lake.features import FeaturesBuildSummary, build_feature_tables
from nfl_lake.ingest import run_update
from nfl_lake.source import LocalFolderSource
from nfl_lake.store import LakeStore

REPO_CATALOG = Path(__file__).parents[1] / "catalog" / "datasets.yml"


@dataclass(frozen=True)
class LeagueBuild:
    lake: LakeStore
    core: CoreBuildSummary
    features: FeaturesBuildSummary


@pytest.fixture(scope="module")
def league_build(tmp_path_factory: pytest.TempPathFactory) -> LeagueBuild:
    """The league ingested by `update` with the repo's catalog, then its core and its features built."""
    root = tmp_path_factory.mktemp("league")
    fake_league.league_files().write_upstream(root / "upstream")
    catalog_spec = yaml.safe_load(REPO_CATALOG.read_text(encoding="utf-8"))
    for dataset_name in fake_league.DATASETS_NOT_GENERATED:
        del catalog_spec["datasets"][dataset_name]
    lake = LakeStore(root / "lake")
    run_update(Catalog.model_validate(catalog_spec), LocalFolderSource(root / "upstream"), lake)
    return LeagueBuild(lake=lake, core=build_core_tables(lake), features=build_feature_tables(lake))


def failing_or_warning(report: CheckReport) -> list[str]:
    return [outcome.name for outcome in report.errors + report.warnings]


def test_build_core_publishes_the_league_with_no_error_or_warning(league_build: LeagueBuild):
    assert league_build.core.published
    assert league_build.core.report.outcomes
    assert failing_or_warning(league_build.core.report) == []


def test_build_features_publishes_the_league_with_no_error_or_warning(league_build: LeagueBuild):
    assert league_build.features.published
    assert league_build.features.report.outcomes
    assert failing_or_warning(league_build.features.report) == []


def test_the_2015_lookback_counts_a_receiver_who_is_a_tight_end_today_as_a_receiver(league_build: LeagueBuild):
    """Every 2015 receiver line is the same, POSITION_TODAY's too, so every team starts 2016 having allowed receivers
    the same DraftKings points a game."""
    team_features = pl.read_parquet(league_build.lake.features_dir / "team_game_features.parquet")
    week_1 = team_features.filter((pl.col("season") == 2016) & (pl.col("week") == 1))
    receiver_points_allowed = week_1["def_wr_draftkings_points_allowed_per_game_l8"]
    assert week_1.height == len(fake_league.TEAMS)
    assert receiver_points_allowed.n_unique() == 1
    assert receiver_points_allowed.min() > 0
