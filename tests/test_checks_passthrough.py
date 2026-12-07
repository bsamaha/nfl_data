"""Pass-through coverage, gating, and non-finite float checks on play and player_game. No network."""

from __future__ import annotations

import shutil
from collections.abc import Iterator
from pathlib import Path

import polars as pl
import pytest
from conftest import GAME_1, GAME_2, populate_valid_clean_lake, relative_checksums_under, shared_fixture_dir

from nfl_lake.platform.sql import open_utc_duckdb
from nfl_lake.platform.store import LakeStore
from nfl_lake.silver.nfl.checks import CheckOutcome, build_core_validation_checks, run_checks
from nfl_lake.silver.nfl.core import CORE_TABLE_KEYS, build_silver_nfl_tables


@pytest.fixture(scope="module")
def baseline_passing_epa_build(tmp_path_factory: pytest.TempPathFactory) -> Iterator[LakeStore]:
    def _build(root: Path) -> dict[str, object]:
        lake = LakeStore(root / "lake")
        populate_valid_clean_lake(lake, include_passing_epa=True)
        build_silver_nfl_tables(lake)
        return {"checksums": relative_checksums_under(root)}

    root, metadata = shared_fixture_dir(tmp_path_factory, "baseline_passing_epa_build", _build)
    yield LakeStore(root / "lake")
    assert relative_checksums_under(root) == metadata["checksums"], "a test wrote to baseline_passing_epa_build"


@pytest.fixture
def passing_epa_lake(lake: LakeStore, baseline_passing_epa_build: LakeStore) -> LakeStore:
    shutil.copytree(baseline_passing_epa_build.root_dir, lake.root_dir)
    return lake


def _run_core_checks(lake: LakeStore, *check_names: str) -> dict[str, CheckOutcome]:
    connection = open_utc_duckdb()
    try:
        checks = build_core_validation_checks(
            lake.core_dir, lake.clean_dir, lake.set_aside_dir, CORE_TABLE_KEYS, connection=connection
        )
        if check_names:
            wanted = set(check_names)
            checks = [check for check in checks if check.name in wanted]
            assert {check.name for check in checks} == wanted
        report = run_checks(connection, checks)
    finally:
        connection.close()
    outcomes = {outcome.name: outcome for outcome in report.outcomes}
    assert all(outcome.query_error is None for outcome in outcomes.values())
    return outcomes


def test_nonfinite_float_in_play_or_passthrough_player_game_column_fails_checks(passing_epa_lake: LakeStore):
    lake = passing_epa_lake
    baseline_outcomes = _run_core_checks(lake)
    assert baseline_outcomes["core_no_nonfinite_floats_in_play"].failure_count == 0
    assert baseline_outcomes["core_no_nonfinite_floats_in_player_game"].failure_count == 0

    play_path = lake.core_dir / "play" / "play_2025.parquet"
    pl.read_parquet(play_path).with_columns(
        pl.when((pl.col("game_id") == GAME_1) & (pl.col("play_id") == 1))
        .then(pl.lit(float("nan")))
        .otherwise(pl.col("epa"))
        .alias("epa")
    ).write_parquet(play_path)

    pg_path = lake.core_dir / "player_game.parquet"
    pl.read_parquet(pg_path).with_columns(
        pl.when((pl.col("game_id") == GAME_1) & (pl.col("gsis_id") == "00-LVQB"))
        .then(pl.lit(float("nan")))
        .otherwise(pl.col("pfr_pass_drop_pct"))
        .alias("pfr_pass_drop_pct")
    ).write_parquet(pg_path)

    outcomes = _run_core_checks(lake, "core_no_nonfinite_floats_in_play", "core_no_nonfinite_floats_in_player_game")
    assert outcomes["core_no_nonfinite_floats_in_play"].failure_count == 1
    assert outcomes["core_no_nonfinite_floats_in_player_game"].failure_count == 1


def test_play_pass_through_gating_check_catches_invalid_non_null_values(passing_epa_lake: LakeStore):
    lake = passing_epa_lake
    assert (
        _run_core_checks(lake, "core_play_pass_through_gating_valid")[
            "core_play_pass_through_gating_valid"
        ].failure_count
        == 0
    )

    play_path = lake.core_dir / "play" / "play_2025.parquet"
    plays = pl.read_parquet(play_path)
    bad_kickoff = plays.head(1).with_columns(
        pl.lit(99, dtype=plays.schema["play_id"]).alias("play_id"),
        pl.lit("kickoff").alias("play_type"),
        pl.lit(0.0).alias("qb_dropback"),
        pl.lit(1, dtype=plays.schema["offense_rb_count"]).alias("offense_rb_count"),
        pl.lit(None, dtype=plays.schema["was_pressure"]).alias("was_pressure"),
        pl.lit(None, dtype=plays.schema["ftn_read_thrown"]).alias("ftn_read_thrown"),
        pl.lit(None, dtype=plays.schema["time_to_throw"]).alias("time_to_throw"),
    )
    pl.concat([plays, bad_kickoff]).with_columns(
        pl.when((pl.col("game_id") == GAME_1) & (pl.col("play_id") == 2))
        .then(pl.lit(True))
        .otherwise(pl.col("was_pressure"))
        .alias("was_pressure"),
        pl.when((pl.col("game_id") == GAME_2) & (pl.col("play_id") == 2))
        .then(pl.lit(0.0))
        .otherwise(pl.col("qb_dropback"))
        .alias("qb_dropback"),
        pl.when((pl.col("game_id") == GAME_2) & (pl.col("play_id") == 2))
        .then(pl.lit(2.1))
        .otherwise(pl.col("time_to_throw"))
        .alias("time_to_throw"),
    ).write_parquet(play_path)

    assert (
        _run_core_checks(lake, "core_play_pass_through_gating_valid")[
            "core_play_pass_through_gating_valid"
        ].failure_count
        == 3
    )


def test_play_ftn_coverage_since_2023_flags_missing_play_types_in_charted_games(passing_epa_lake: LakeStore):
    lake = passing_epa_lake
    play_path = lake.core_dir / "play" / "play_2025.parquet"
    base_plays = pl.read_parquet(play_path)
    pass_template = base_plays.filter((pl.col("game_id") == GAME_1) & (pl.col("play_id") == 1))
    charted_rows = []
    for index in range(1, 121):
        play_type = "pass" if index <= 60 else ("run" if index <= 110 else "kickoff")
        charted_rows.append(
            pass_template.with_columns(
                pl.lit(100 + index, dtype=base_plays.schema["play_id"]).alias("play_id"),
                pl.lit(play_type).alias("play_type"),
                pl.lit(1.0 if play_type == "pass" else 0.0).alias("qb_dropback"),
                pl.lit(True).alias("ftn_is_play_action"),
                pl.lit("M").alias("ftn_starting_hash"),
                pl.lit("S").alias("ftn_qb_location"),
                pl.lit("1" if play_type == "pass" else None, dtype=base_plays.schema["ftn_read_thrown"]).alias(
                    "ftn_read_thrown"
                ),
            )
        )
    expanded = pl.concat([base_plays.filter(pl.col("game_id") == GAME_2), *charted_rows])
    expanded.write_parquet(play_path)
    assert (
        _run_core_checks(lake, "core_play_ftn_coverage_since_2023")["core_play_ftn_coverage_since_2023"].failure_count
        == 0
    )

    expanded.with_columns(
        pl.when(pl.col("play_id") == 150)
        .then(pl.lit(None, dtype=pl.String))
        .otherwise(pl.col("ftn_starting_hash"))
        .alias("ftn_starting_hash")
    ).write_parquet(play_path)
    assert (
        _run_core_checks(lake, "core_play_ftn_coverage_since_2023")["core_play_ftn_coverage_since_2023"].failure_count
        == 1
    )

    expanded.with_columns(
        pl.when(pl.col("game_id") == GAME_2)
        .then(pl.lit(None, dtype=base_plays.schema[col]))
        .otherwise(pl.col(col))
        .alias(col)
        for col in ("ftn_is_play_action", "ftn_starting_hash", "ftn_qb_location", "ftn_read_thrown")
    ).write_parquet(play_path)
    assert (
        _run_core_checks(lake, "core_play_ftn_coverage_since_2023")["core_play_ftn_coverage_since_2023"].failure_count
        == 1
    )


def test_play_participation_coverage_protects_populated_seasons_and_allows_absent_2026(passing_epa_lake: LakeStore):
    lake = passing_epa_lake
    play_2025_path = lake.core_dir / "play" / "play_2025.parquet"
    base_plays = pl.read_parquet(play_2025_path)
    template = base_plays.filter((pl.col("game_id") == GAME_1) & (pl.col("play_id") == 1))
    plays_2025 = pl.concat([template] * 1000).with_columns(
        pl.Series("play_id", list(range(1, 1001)), dtype=base_plays.schema["play_id"])
    )
    plays_2025.write_parquet(play_2025_path)

    plays_2025.with_columns(
        pl.lit(2026, dtype=base_plays.schema["season"]).alias("season"),
        *[
            pl.lit(None, dtype=base_plays.schema[col]).alias(col)
            for col in (
                "offense_personnel",
                "defense_personnel",
                "offense_formation",
                "defenders_in_box",
                "offense_players",
                "defense_players",
            )
        ],
    ).write_parquet(lake.core_dir / "play" / "play_2026.parquet")
    assert (
        _run_core_checks(lake, "core_play_participation_coverage")["core_play_participation_coverage"].failure_count
        == 0
    )

    plays_2025.with_columns(
        pl.when(pl.col("play_id") <= 30)
        .then(pl.lit(None, dtype=base_plays.schema["offense_formation"]))
        .otherwise(pl.col("offense_formation"))
        .alias("offense_formation")
    ).write_parquet(play_2025_path)
    assert (
        _run_core_checks(lake, "core_play_participation_coverage")["core_play_participation_coverage"].failure_count
        == 1
    )


def test_player_game_pass_through_coverage_enforces_era_floors_and_snap_alignment(passing_epa_lake: LakeStore):
    lake = passing_epa_lake
    pg_path = lake.core_dir / "player_game.parquet"
    base_pg = pl.read_parquet(pg_path)
    qb_row = base_pg.filter((pl.col("game_id") == GAME_1) & (pl.col("gsis_id") == "00-LVQB"))
    rb_row = base_pg.filter((pl.col("game_id") == GAME_1) & (pl.col("gsis_id") == "00-LVRB"))
    wr_row = base_pg.filter((pl.col("game_id") == GAME_1) & (pl.col("gsis_id") == "00-LVWR"))

    def _season_slice(
        season_value: int, *, include_pfr_and_ryoe: bool, include_ngs_and_expected: bool = True, week: int = 1
    ) -> pl.DataFrame:
        idx_series = pl.Series("idx", list(range(1000)))
        qbs = pl.concat([qb_row] * 50)
        rbs = pl.concat([rb_row] * 250)
        wrs = pl.concat([wr_row] * 700)
        combined = pl.concat([qbs, rbs, wrs]).with_columns(idx_series)
        idx = pl.col("idx")
        return combined.with_columns(
            pl.format(f"{season_value}_{week:02d}_{{}}", idx.cast(pl.String).str.zfill(4)).alias("game_id"),
            pl.format("00-P{}", idx.cast(pl.String).str.zfill(4)).alias("gsis_id"),
            pl.lit(season_value, dtype=base_pg.schema["season"]).alias("season"),
            pl.lit(week, dtype=base_pg.schema["week"]).alias("week"),
            pl.when(idx < 50)
            .then(pl.lit("QB"))
            .when(idx < 300)
            .then(pl.lit("RB"))
            .otherwise(pl.lit("WR"))
            .alias("roster_position"),
            pl.when(pl.lit(include_ngs_and_expected) & (idx < 50))
            .then(0.1)
            .otherwise(None)
            .cast(base_pg.schema["ngs_pass_cpoe"])
            .alias("ngs_pass_cpoe"),
            pl.when(pl.lit(include_ngs_and_expected) & idx.is_between(50, 99))
            .then(1.0)
            .otherwise(None)
            .cast(base_pg.schema["ngs_rush_efficiency"])
            .alias("ngs_rush_efficiency"),
            pl.when(pl.lit(include_ngs_and_expected) & idx.is_between(300, 399))
            .then(2.0)
            .otherwise(None)
            .cast(base_pg.schema["ngs_rec_avg_separation"])
            .alias("ngs_rec_avg_separation"),
            pl.when(pl.lit(include_pfr_and_ryoe) & idx.is_between(50, 99))
            .then(0.5)
            .otherwise(None)
            .cast(base_pg.schema["ngs_rush_ryoe"])
            .alias("ngs_rush_ryoe"),
            pl.when(pl.lit(include_pfr_and_ryoe) & (idx < 50))
            .then(1)
            .otherwise(None)
            .cast(base_pg.schema["pfr_pass_times_pressured"])
            .alias("pfr_pass_times_pressured"),
            pl.when(pl.lit(include_pfr_and_ryoe) & idx.is_between(50, 149))
            .then(5)
            .otherwise(None)
            .cast(base_pg.schema["pfr_rush_yards_before_contact"])
            .alias("pfr_rush_yards_before_contact"),
            pl.when(pl.lit(include_pfr_and_ryoe) & idx.is_between(300, 449))
            .then(1)
            .otherwise(None)
            .cast(base_pg.schema["pfr_rec_drops"])
            .alias("pfr_rec_drops"),
            pl.when(pl.lit(include_pfr_and_ryoe) & idx.is_between(500, 749))
            .then(2)
            .otherwise(None)
            .cast(base_pg.schema["pfr_def_pressures"])
            .alias("pfr_def_pressures"),
        ).drop("idx")

    valid_pg = pl.concat(
        [
            _season_slice(2016, include_pfr_and_ryoe=False),
            _season_slice(2025, include_pfr_and_ryoe=True),
            _season_slice(2026, include_pfr_and_ryoe=False, include_ngs_and_expected=False),
        ]
    )
    valid_pg.write_parquet(pg_path)
    assert (
        _run_core_checks(lake, "core_player_game_pass_through_coverage")[
            "core_player_game_pass_through_coverage"
        ].failure_count
        == 0
    )

    for col in ("pfr_pass_times_pressured", "pfr_def_pressures"):
        valid_pg.with_columns(
            pl.when(pl.col("season") == 2025)
            .then(pl.lit(None, dtype=base_pg.schema[col]))
            .otherwise(pl.col(col))
            .alias(col)
        ).write_parquet(pg_path)
        feed_coverage = _run_core_checks(lake, "core_player_game_feed_coverage_by_week")[
            "core_player_game_feed_coverage_by_week"
        ]
        assert feed_coverage.failure_count == 1
        if col == "pfr_def_pressures":
            assert (
                dict(zip(feed_coverage.columns, feed_coverage.sample_rows[0], strict=True)).get("pct_pfr_def_pressures")
                == 0
            )

    latest_with_feeds = pl.concat([_season_slice(2026, include_pfr_and_ryoe=True, week=w) for w in (2, 3)])
    pl.concat([valid_pg, latest_with_feeds]).write_parquet(pg_path)
    assert (
        _run_core_checks(lake, "core_player_game_feed_coverage_by_week")[
            "core_player_game_feed_coverage_by_week"
        ].failure_count
        == 1
    )

    valid_pg.with_columns(
        pl.when(pl.col("season") == 2026)
        .then(pl.lit(None, dtype=base_pg.schema["roster_position"]))
        .otherwise(pl.col("roster_position"))
        .alias("roster_position")
    ).write_parquet(pg_path)
    assert (
        _run_core_checks(lake, "core_player_game_pass_through_coverage")[
            "core_player_game_pass_through_coverage"
        ].failure_count
        == 1
    )

    valid_pg.with_columns(
        pl.when((pl.col("season") == 2016) & (pl.col("gsis_id") == "00-P0000"))
        .then(pl.lit(None, dtype=base_pg.schema["defense_snaps"]))
        .otherwise(pl.col("defense_snaps"))
        .alias("defense_snaps")
    ).write_parquet(pg_path)
    assert (
        _run_core_checks(lake, "core_player_game_pass_through_coverage")[
            "core_player_game_pass_through_coverage"
        ].failure_count
        == 1
    )


def test_play_tackle_with_assist_consistent_runs_unconditionally(passing_epa_lake: LakeStore):
    lake = passing_epa_lake
    assert (
        _run_core_checks(lake, "core_play_tackle_with_assist_consistent")[
            "core_play_tackle_with_assist_consistent"
        ].failure_count
        == 0
    )

    play_path = lake.core_dir / "play" / "play_2025.parquet"
    plays = pl.read_parquet(play_path)
    with_tackle = plays.with_columns(
        pl.when((pl.col("game_id") == GAME_1) & (pl.col("play_id") == 1.0))
        .then(pl.lit(1.0))
        .when((pl.col("game_id") == GAME_2) & (pl.col("play_id") == 2.0))
        .then(pl.lit(1.0))
        .when(pl.col("play_id") == 3.0)
        .then(pl.lit(None, dtype=pl.Float64))
        .otherwise(pl.lit(0.0))
        .alias("tackle_with_assist"),
        pl.when((pl.col("game_id") == GAME_1) & (pl.col("play_id") == 1.0))
        .then(pl.lit("00-P1"))
        .when((pl.col("game_id") == GAME_2) & (pl.col("play_id") == 2.0))
        .then(pl.lit("00-P2"))
        .otherwise(pl.lit(None, dtype=pl.String))
        .alias("tackle_with_assist_1_player_id"),
    )
    with_tackle.write_parquet(play_path)
    assert (
        _run_core_checks(lake, "core_play_tackle_with_assist_consistent")[
            "core_play_tackle_with_assist_consistent"
        ].failure_count
        == 0
    )

    with_tackle.with_columns(
        pl.when(pl.col("play_id") == 1)
        .then(pl.lit(None, dtype=pl.String))
        .otherwise(pl.col("tackle_with_assist_1_player_id"))
        .alias("tackle_with_assist_1_player_id")
    ).write_parquet(play_path)
    assert (
        _run_core_checks(lake, "core_play_tackle_with_assist_consistent")[
            "core_play_tackle_with_assist_consistent"
        ].failure_count
        == 1
    )

    plays.drop("tackle_with_assist").write_parquet(play_path)
    connection = open_utc_duckdb()
    try:
        checks = build_core_validation_checks(
            lake.core_dir, lake.clean_dir, lake.set_aside_dir, CORE_TABLE_KEYS, connection=connection
        )
        tackle_check = [check for check in checks if check.name == "core_play_tackle_with_assist_consistent"]
        report = run_checks(connection, tackle_check)
    finally:
        connection.close()
    assert not report.passed
    assert report.outcomes[0].query_error is not None


def test_mixed_schema_play_files_check_nonfinite_floats_and_tackle_consistency(passing_epa_lake: LakeStore):
    lake = passing_epa_lake
    play_2025_path = lake.core_dir / "play" / "play_2025.parquet"
    base_plays = pl.read_parquet(play_2025_path)
    personnel_count_columns = (
        "offense_rb_count",
        "offense_te_count",
        "offense_wr_count",
        "defense_dl_count",
        "defense_lb_count",
        "defense_db_count",
    )

    base_plays.filter((pl.col("game_id") == GAME_1) & (pl.col("play_id") == 1)).with_columns(
        pl.lit(2015, dtype=base_plays.schema["season"]).alias("season"),
        pl.lit(10.0, dtype=base_plays.schema["play_id"]).alias("play_id"),
        pl.lit(10.0, dtype=base_plays.schema["order_sequence"]).alias("order_sequence"),
        pl.lit(14.0, dtype=base_plays.schema["total_home_score"]).alias("total_home_score"),
        pl.lit(21.0, dtype=base_plays.schema["total_away_score"]).alias("total_away_score"),
        *[pl.col(col).cast(pl.Int32).alias(col) for col in personnel_count_columns],
    ).write_parquet(lake.core_dir / "play" / "play_2015.parquet")

    base_plays.with_columns(
        *[pl.col(col).cast(pl.Float64).alias(col) for col in personnel_count_columns],
        pl.when((pl.col("game_id") == GAME_1) & (pl.col("play_id") == 1))
        .then(pl.lit(1.0))
        .when((pl.col("game_id") == GAME_2) & (pl.col("play_id") == 2))
        .then(pl.lit(1.0))
        .when(pl.col("play_id") == 3.0)
        .then(pl.lit(None, dtype=pl.Float64))
        .otherwise(pl.lit(0.0))
        .alias("tackle_with_assist"),
        pl.when((pl.col("game_id") == GAME_2) & (pl.col("play_id") == 2))
        .then(pl.lit("00-P2"))
        .otherwise(pl.lit(None, dtype=pl.String))
        .alias("tackle_with_assist_1_player_id"),
        pl.when((pl.col("game_id") == GAME_1) & (pl.col("play_id") == 1))
        .then(pl.lit(float("nan")))
        .otherwise(pl.col("time_to_throw"))
        .alias("time_to_throw"),
    ).write_parquet(play_2025_path)

    outcomes = _run_core_checks(lake, "core_no_nonfinite_floats_in_play", "core_play_tackle_with_assist_consistent")
    assert outcomes["core_no_nonfinite_floats_in_play"].failure_count == 1
    assert outcomes["core_play_tackle_with_assist_consistent"].failure_count == 1
