"""The league that fake_league.py generates passes every check of a core and a feature build, with no warning.

Tests built on the league then fail only for their own reason. When a new check fails here, give the league what the
check needs, unless the league shows a case the check gets wrong.
"""

from __future__ import annotations

import pytest
from conftest import LeagueBuild

from nfl_lake.silver.nfl.checks import CheckReport


def failing_or_warning(report: CheckReport) -> list[str]:
    return [outcome.name for outcome in report.errors + report.warnings]


@pytest.mark.slow
def test_build_core_publishes_the_league_with_no_error_or_warning(league_build: LeagueBuild):
    assert league_build.core.published
    assert league_build.core.check_report.outcomes
    assert failing_or_warning(league_build.core.check_report) == []


@pytest.mark.slow
def test_build_features_publishes_the_league_with_no_error_or_warning(league_build: LeagueBuild):
    assert league_build.features.published
    assert league_build.features.check_report.outcomes
    assert failing_or_warning(league_build.features.check_report) == []
