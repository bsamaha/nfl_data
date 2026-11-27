"""The league that fake_league.py generates passes every check of a core and a feature build, with no warning.

Tests built on the league then fail only for their own reason. When a new check fails here, give the league what the
check needs, unless the league shows a case the check gets wrong.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import fake_league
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
    return LeagueBuild(core=build_core_tables(lake), features=build_feature_tables(lake))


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
