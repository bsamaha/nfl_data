"""Core tables: what build-core publishes, what blocks it, and what verify reports. No network."""

from __future__ import annotations

import json
import os
import re
import shutil
import socket
import subprocess
import sys
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import duckdb
import polars as pl
import pytest
import yaml
from conftest import (
    GAME_1,
    GAME_2,
    LeagueBuild,
    checksums_of_files_under,
    deserialize_build_summary,
    populate_valid_clean_lake,
    relative_checksums_under,
    rewrite_clean,
    serialize_build_summary,
    shared_fixture_dir,
    words,
    write_clean,
    write_ftn_charting_of_every_play,
)

from nfl_lake.bronze.intake import GAMEDAY_INACTIVES_SCHEMA
from nfl_lake.cli import EXIT_DEFERRED
from nfl_lake.gold.features.builder import (
    FEATURES_LAYER_SPEC,
    build_feature_tables,
    verify_feature_tables,
)
from nfl_lake.platform import layer
from nfl_lake.platform.changes import TableChange, format_table_change
from nfl_lake.platform.sql import ExecutionBudget, use_execution_budget
from nfl_lake.platform.store import (
    CoreTableRecord,
    DfsSilverState,
    LakeLocked,
    LakeStore,
    ProjectionsState,
    compute_file_sha256,
    create_snapshot,
    hash_silver_nfl_code,
    recover_interrupted_layer_publish,
    write_parquet_atomic,
)
from nfl_lake.silver.nfl.checks import build_core_validation_checks, run_checks
from nfl_lake.silver.nfl.core import (
    CORE_TABLE_KEYS,
    CORE_TABLE_SPECS,
    SILVER_NFL_LAYER_SPEC,
    CoreBuildDeferred,
    CoreBuildFailed,
    build_silver_nfl_tables,
    list_changed_clean_inputs,
    verify_silver_nfl_tables,
)


@dataclass(frozen=True)
class BaselineBuild:
    lake_root: Path
    summary: layer.LayerBuildSummary


@pytest.fixture(scope="module")
def baseline_build(tmp_path_factory: pytest.TempPathFactory) -> Iterator[BaselineBuild]:
    def _build(root: Path) -> dict[str, object]:
        lake = LakeStore(root / "lake")
        populate_valid_clean_lake(lake)
        summary = build_silver_nfl_tables(lake)
        return {
            "summary": serialize_build_summary(summary),
            "checksums": relative_checksums_under(root),
        }

    root, metadata = shared_fixture_dir(tmp_path_factory, "baseline_build", _build)
    build = BaselineBuild(root / "lake", deserialize_build_summary(metadata["summary"]))
    yield build
    assert relative_checksums_under(root) == metadata["checksums"], "a test wrote to baseline_build"


@pytest.fixture
def built_lake(lake: LakeStore, baseline_build: BaselineBuild) -> None:
    shutil.copytree(baseline_build.lake_root, lake.root_dir)


def _add_unplayed_game(lake: LakeStore, game_id: str) -> None:
    sched_path = lake.clean_file_path("schedules", "games.parquet")
    games = pl.read_parquet(sched_path)
    _, week, away_team, home_team = game_id.split("_")
    unplayed = games.tail(1).with_columns(
        pl.lit(game_id).alias("game_id"),
        pl.lit(int(week), dtype=games.schema["week"]).alias("week"),
        pl.lit(away_team).alias("away_team"),
        pl.lit(home_team).alias("home_team"),
        pl.lit(None, dtype=games.schema["home_score"]).alias("home_score"),
        pl.lit(None, dtype=games.schema["away_score"]).alias("away_score"),
    )
    pl.concat([games, unplayed]).write_parquet(sched_path)


def _hash_core_files(lake: LakeStore) -> dict[Path, str]:
    return checksums_of_files_under(lake.core_dir)


def _append_clean_rows(
    lake: LakeStore, dataset: str, filename: str, rows: pl.DataFrame, *, how: str = "vertical"
) -> None:
    path = lake.clean_file_path(dataset, filename)
    pl.concat([pl.read_parquet(path), rows], how=how).write_parquet(path)


def _give_a_linemans_pfr_id_to_a_namesake(lake: LakeStore, career_year: int) -> None:
    players_path = lake.clean_file_path("players", "players.parquet")
    players = pl.read_parquet(players_path)
    is_lineman = pl.col("gsis_id") == "00-KCOL1"
    namesake = players.filter(is_lineman).with_columns(
        pl.lit("00-NAMESAKE").alias("gsis_id"),
        pl.lit(None, dtype=pl.String).alias("espn_id"),
        pl.lit(career_year).alias("rookie_season"),
        pl.lit(career_year).alias("last_season"),
    )
    lineman_without_id = players.with_columns(
        pl.when(is_lineman).then(pl.lit(None, dtype=pl.String)).otherwise(pl.col("pfr_id")).alias("pfr_id")
    )
    pl.concat([lineman_without_id, namesake]).write_parquet(players_path)


def _give_the_lineman_an_empty_stat_line_and_his_name_in_snap_counts(
    lake: LakeStore, season: int, game_id: str
) -> None:
    stats_path = lake.clean_file_path("stats_player_week", f"stats_player_week_{season}.parquet")
    stats = pl.read_parquet(stats_path)
    counted = words(
        "completions attempts passing_yards passing_tds passing_interceptions carries rushing_yards rushing_tds "
        "receptions targets receiving_yards receiving_tds"
    )
    lineman_line = stats.filter((pl.col("player_id") == "00-KCRB") & (pl.col("game_id") == game_id)).with_columns(
        pl.lit("00-KCOL1").alias("player_id"),
        pl.lit("KC OL 1").alias("player_display_name"),
        pl.lit("OL").alias("position"),
        pl.lit(0.0).alias("fantasy_points_ppr"),
        *[pl.lit(0, dtype=stats.schema[name]).alias(name) for name in counted],
    )
    pl.concat([stats, lineman_line]).write_parquet(stats_path)
    rewrite_clean(
        lake,
        "snap_counts",
        f"snap_counts_{season}.parquet",
        pl.when(pl.col("pfr_player_id") == "KCOl01")
        .then(pl.lit("KC OL 1"))
        .otherwise(pl.col("player"))
        .alias("player"),
    )


def _play_the_game_again_a_week_later(lake: LakeStore, game_id: str, later_game_id: str) -> None:
    later_week = int(later_game_id.split("_")[1])
    for path in sorted(lake.clean_dir.rglob("*.parquet")):
        frame = pl.read_parquet(path)
        id_col = next((name for name in ("game_id", "nflverse_game_id") if name in frame.columns), None)
        if id_col is None:
            continue
        updates = [pl.lit(later_game_id).alias(id_col)]
        if "week" in frame.columns:
            updates.append(pl.lit(later_week, dtype=frame.schema["week"]).alias("week"))
        updates += [
            (pl.col(name).str.to_date() + pl.duration(days=7)).cast(pl.String).alias(name)
            for name in ("gameday", "game_date")
            if name in frame.columns
        ]
        pl.concat([frame, frame.filter(pl.col(id_col) == game_id).with_columns(updates)]).write_parquet(path)


def _move_the_valid_clean_lake_to(lake: LakeStore, season: int) -> None:
    first_game, second_game = f"{season}_01_KC_OAK", f"{season}_22_LAR_BUF"
    first_gameday, second_gameday = f"{season}-09-07", f"{season + 1}-02-07"
    sched_path = lake.clean_file_path("schedules", "games.parquet")
    pl.read_parquet(sched_path).with_columns(
        pl.when(pl.col("game_id") == GAME_1).then(pl.lit(first_game)).otherwise(pl.lit(second_game)).alias("game_id"),
        pl.lit(season).alias("season"),
        pl.Series("gameday", [first_gameday, second_gameday]),
        pl.Series("temp", [None, 0]),
    ).write_parquet(sched_path)

    for dataset, old_name in (
        ("stats_team_week", "stats_team_week_2025.parquet"),
        ("stats_player_week", "stats_player_week_2025.parquet"),
        ("snap_counts", "snap_counts_2025.parquet"),
        ("pbp", "play_by_play_2025.parquet"),
        ("weekly_rosters", "roster_weekly_2025.parquet"),
        ("injuries", "injuries_2025.parquet"),
        ("ftn_charting", "ftn_charting_2025.parquet"),
        ("pfr_week_pass", "advstats_week_pass_2025.parquet"),
        ("pfr_week_rush", "advstats_week_rush_2025.parquet"),
        ("pfr_week_rec", "advstats_week_rec_2025.parquet"),
        ("pfr_week_def", "advstats_week_def_2025.parquet"),
    ):
        old_path = lake.clean_file_path(dataset, old_name)
        frame = pl.read_parquet(old_path)
        updates = [
            pl.when(pl.col(gid_col) == GAME_1).then(pl.lit(first_game)).otherwise(pl.lit(second_game)).alias(gid_col)
            for gid_col in ("game_id", "nflverse_game_id")
            if gid_col in frame.columns
        ]
        if "season" in frame.columns:
            updates.append(pl.lit(season, dtype=frame.schema["season"]).alias("season"))
        if "game_date" in frame.columns:
            updates.append(
                pl.when(pl.col("game_id") == GAME_1)
                .then(pl.lit(first_gameday))
                .otherwise(pl.lit(second_gameday))
                .alias("game_date")
            )
        if updates:
            frame = frame.with_columns(updates)
        old_path.unlink()
        write_clean(lake, dataset, old_name.replace("2025", str(season)), frame)

    for rel in (
        ("depth_charts_week", "depth_charts_2025.parquet"),
        ("ngs_passing", "ngs_passing.parquet"),
        ("ngs_rushing", "ngs_rushing.parquet"),
        ("ngs_receiving", "ngs_receiving.parquet"),
    ):
        p = lake.clean_file_path(*rel)
        pl.read_parquet(p).clear().write_parquet(p)


@pytest.mark.usefixtures("built_lake")
def test_build_core_publishes_every_table_and_normalizes_sources(lake: LakeStore, baseline_build: BaselineBuild):
    summary = baseline_build.summary
    assert summary.check_report.passed and not summary.check_report.warnings and not list(lake.staging_dir.iterdir())
    assert summary.table_rows == {
        "game": 2,
        "team_game": 4,
        "player": 46,
        "player_game": 44,
        "play": 6,
        "player_week_availability": 6,
        "depth_chart_snapshot": 2,
        "depth_chart_week": 6,
        "game_depth_chart": 5,
    }

    games = pl.read_parquet(lake.core_dir / "game.parquet").sort("game_id")
    assert games["home_team"].to_list() == ["LV", "BUF"] and games["away_team"].to_list() == ["KC", "LA"]
    assert games["box_scores_add_up"].to_list() == [True, True]
    assert games["kickoff_utc"].to_list() == [
        datetime(2025, 9, 7, 17, 0, tzinfo=UTC),
        datetime(2026, 2, 8, 23, 30, tzinfo=UTC),
    ]
    assert games.schema["gameday"] == pl.Date

    team_game = pl.read_parquet(lake.core_dir / "team_game.parquet")
    oak_game = team_game.filter((pl.col("game_id") == GAME_1) & (pl.col("team") == "LV"))
    kc_game = team_game.filter((pl.col("game_id") == GAME_1) & (pl.col("team") == "KC"))
    assert (oak_game["is_designated_home"].item(), oak_game["favored_by"].item()) == (True, -3.5)
    assert (kc_game["is_designated_home"].item(), kc_game["favored_by"].item()) == (False, 3.5)
    assert team_game.filter(pl.col("game_id") == GAME_2)["location"].to_list() == ["Neutral", "Neutral"]

    players = pl.read_parquet(lake.core_dir / "player.parquet")
    lv_qb = players.filter(pl.col("gsis_id") == "00-LVQB")
    la_qb = players.filter(pl.col("gsis_id") == "00-LAQB")
    assert (lv_qb["sleeper_id"].item(), lv_qb["yahoo_id"].item()) == ("NEW_SLP", "NEW_YAH")
    assert (la_qb["latest_team"].item(), la_qb["draft_team"].item()) == ("LA", "LA")

    player_game = pl.read_parquet(lake.core_dir / "player_game.parquet")
    buf_qb_sb = player_game.filter((pl.col("game_id") == GAME_2) & (pl.col("gsis_id") == "00-BUFQB"))
    lv_qb_w1 = player_game.filter((pl.col("game_id") == GAME_1) & (pl.col("gsis_id") == "00-LVQB"))
    assert (
        buf_qb_sb["has_stat_line"].item(),
        buf_qb_sb["offense_snaps"].item(),
        buf_qb_sb["ngs_pass_attempts"].item(),
    ) == (True, 60, 30)
    assert (buf_qb_sb["ngs_pass_expected_completion_pct"].item(), buf_qb_sb["pfr_pass_drops"].item()) == (0.65, 2)
    assert (lv_qb_w1["team"].item(), lv_qb_w1["ngs_pass_attempts"].item(), lv_qb_w1["roster_position"].item()) == (
        "LV",
        30,
        "QB",
    )

    snaps_only = player_game.filter((pl.col("game_id") == GAME_1) & (pl.col("gsis_id") == "00-OAKOL1"))
    assert (snaps_only["has_stat_line"].item(), snaps_only["offense_snaps"].item(), snaps_only["targets"].item()) == (
        False,
        60,
        0,
    )
    assert (
        snaps_only["season_type"].item(),
        snaps_only["team"].item(),
        snaps_only["is_designated_home"].item(),
        snaps_only["career_position"].item(),
    ) == ("REG", "LV", True, "OL")

    la_lineman = player_game.filter((pl.col("game_id") == GAME_2) & (pl.col("gsis_id") == "00-LAROL1"))
    assert (la_lineman["team"].item(), la_lineman["opponent"].item(), la_lineman["is_designated_home"].item()) == (
        "LA",
        "BUF",
        False,
    )

    plays = pl.read_parquet(lake.core_dir / "play" / "play_2025.parquet").sort("game_id", "play_id")
    assert "game_stadium" not in plays.columns
    play_one = plays.filter((pl.col("game_id") == GAME_1) & (pl.col("play_id") == 1.0))
    play_three = plays.filter((pl.col("game_id") == GAME_1) & (pl.col("play_id") == 3.0))
    assert (
        play_one["posteam"].item(),
        play_one["ftn_is_play_action"].item(),
    ) == ("LV", True)
    assert play_three["posteam"].item() is None
    assert plays.schema["play_id"].is_integer() and plays.schema["game_date"] == pl.Date

    injury_only = pl.read_parquet(lake.core_dir / "player_week_availability.parquet").filter(
        pl.col("gsis_id") == "00-INJONLY"
    )
    assert (
        injury_only.height == 1
        and injury_only["report_status"].item() == "Out"
        and injury_only["roster_status"].item() is None
    )
    assert injury_only["injury_report_modified_utc"].item() == datetime(2025, 9, 5, 21, 30, tzinfo=UTC)

    rescued = pl.read_parquet(lake.core_dir / "depth_chart_snapshot.parquet").filter(pl.col("espn_id") == "6001")
    assert (rescued["gsis_id"].item(), rescued["team"].item()) == ("00-RESCUE", "LV")

    depth_week = pl.read_parquet(lake.core_dir / "depth_chart_week.parquet").sort("week", "team", "depth_position")
    assert depth_week.select("week", "team", "depth_position", "depth_rank", "game_id").rows() == [
        (1, "KC", "QB", 1, GAME_1),
        (1, "KC", "TE", 3, GAME_1),
        (1, "LV", "QB", 1, GAME_1),
        (2, "LV", "QB", 1, None),
        (22, "BUF", "QB", 1, GAME_2),
        (22, "LA", "QB", 1, GAME_2),
    ]
    assert verify_silver_nfl_tables(lake, deep=True) == (9, [])


@pytest.mark.slow
def test_dry_run_reports_what_a_build_would_change_and_publishes_nothing(lake: LakeStore, run_cli):
    populate_valid_clean_lake(lake)
    assert run_cli(lake.root_dir, "silver", "build", "nfl", "--dry-run").exit_code == 0
    assert not lake.core_dir.exists() and lake.load_layer_state("core") is None and not list(lake.staging_dir.iterdir())

    build_silver_nfl_tables(lake)
    published = _hash_core_files(lake)
    rewrite_clean(lake, "schedules", "games.parquet", pl.lit("Renamed Stadium").alias("stadium"))
    _add_unplayed_game(lake, "2025_23_LAR_BUF")

    summary = build_silver_nfl_tables(lake, dry_run=True)
    changes = dict(summary.table_changes)
    assert changes
    game_change = changes.pop("game")
    assert (game_change.added_rows, game_change.removed_rows, game_change.changed_rows) == (1, 0, 2)
    assert game_change.changed_columns == {"stadium": 2}
    assert changes.pop("play").changed_columns == {"stadium": 6}
    assert all(c.unchanged for c in changes.values())
    assert not summary.published and _hash_core_files(lake) == published


@pytest.mark.slow
def test_dry_run_reports_a_column_that_one_season_of_play_gains(lake: LakeStore):
    populate_valid_clean_lake(lake)
    write_clean(
        lake,
        "pbp",
        "play_by_play_2024.parquet",
        pl.read_parquet(lake.clean_file_path("pbp", "play_by_play_2025.parquet")).clear(),
    )
    build_silver_nfl_tables(lake)
    rewrite_clean(lake, "pbp", "play_by_play_2024.parquet", pl.lit(1).alias("new_upstream_column"))

    summary = build_silver_nfl_tables(lake, dry_run=True)
    assert summary.table_changes["play"].added_columns == ["new_upstream_column"]
    build_silver_nfl_tables(lake)
    report = lake.load_layer_report("core")
    assert report is not None and "play" in report.table_profiles


@pytest.mark.usefixtures("built_lake")
@pytest.mark.slow
def test_dry_run_column_type_float_epsilon_and_unreadable_table(lake: LakeStore):
    games_path = lake.clean_file_path("schedules", "games.parquet")
    original_games = games_path.read_bytes()
    rewrite_clean(lake, "schedules", "games.parquet", pl.col("spread_line").cast(pl.Float32))
    summary = build_silver_nfl_tables(lake, dry_run=True)
    game_change = summary.table_changes["game"]
    assert game_change.retyped_columns and game_change.changed_rows == 0

    rewrite_clean(
        lake,
        "schedules",
        "games.parquet",
        pl.col("spread_line") * (1 + 1e-15),
        pl.when(pl.col("game_id") == GAME_1).then(None).otherwise(pl.col("total_line") + 0.5).alias("total_line"),
    )
    summary = build_silver_nfl_tables(lake, dry_run=True)
    game_change = summary.table_changes["game"]
    assert game_change.changed_rows == 2
    assert game_change.changed_columns == {"total_line": 2, "home_implied_total": 2, "away_implied_total": 2}

    games_path.write_bytes(original_games)
    (lake.core_dir / "player.parquet").write_bytes(b"not a parquet file")
    rewrite_clean(lake, "schedules", "games.parquet", pl.lit("Renamed Stadium").alias("stadium"))
    summary = build_silver_nfl_tables(lake, dry_run=True)
    changes = summary.table_changes
    assert changes["player"].not_compared and changes["game"].changed_columns == {"stadium": 2}


@pytest.mark.slow
def test_a_share_upstream_could_not_compute_is_empty_in_player_game(lake: LakeStore):
    populate_valid_clean_lake(lake)
    rewrite_clean(
        lake,
        "stats_player_week",
        "stats_player_week_2025.parquet",
        pl.when(pl.col("player_id") == "00-LVQB")
        .then(float("nan"))
        .when(pl.col("player_id") == "00-LVRB")
        .then(float("inf"))
        .otherwise(0.25)
        .alias("target_share"),
    )
    build_silver_nfl_tables(lake)
    pg = pl.read_parquet(lake.core_dir / "player_game.parquet").filter(pl.col("game_id") == GAME_1)
    shares = dict(zip(pg["gsis_id"], pg["target_share"], strict=True))
    assert (shares["00-LVQB"], shares["00-LVRB"], shares["00-LVWR"]) == (None, None, 0.25)


@pytest.mark.slow
def test_text_trimming_weather_backfill_abroad_stadium_and_injury_spelling(lake: LakeStore):
    populate_valid_clean_lake(lake)
    rewrite_clean(
        lake,
        "schedules",
        "games.parquet",
        pl.when(pl.col("game_id") == GAME_1).then(pl.lit("grass ")).otherwise(pl.lit("\n    ")).alias("surface"),
        pl.lit("outdoors").alias("roof"),
        pl.lit(None, dtype=pl.Int64).alias("temp"),
        pl.lit(None, dtype=pl.Int64).alias("wind"),
    )
    game_abroad = "2025_05_KC_OAK"
    _add_unplayed_game(lake, game_abroad)
    rewrite_clean(
        lake,
        "schedules",
        "games.parquet",
        pl.when(pl.col("game_id") == game_abroad).then(pl.lit("REG")).otherwise(pl.col("game_type")).alias("game_type"),
        pl.when(pl.col("game_id") == game_abroad)
        .then(pl.lit("Tottenham Hotspur Stadium"))
        .otherwise(pl.col("stadium"))
        .alias("stadium"),
    )
    rewrite_clean(
        lake,
        "injuries",
        "injuries_2025.parquet",
        pl.when(pl.col("gsis_id") == "00-LVQB")
        .then(pl.lit("right Shoulder"))
        .otherwise(pl.lit("Right Shoulder"))
        .alias("report_primary_injury"),
    )
    build_silver_nfl_tables(lake)

    games = pl.read_parquet(lake.core_dir / "game.parquet").sort("game_id")
    assert games.filter(pl.col("game_id").is_in([GAME_1, GAME_2]))["surface"].to_list() == ["grass", None]
    assert games.filter(pl.col("game_id").is_in([GAME_1, GAME_2]))["temp"].to_list() == [59, 59]
    assert games.filter(pl.col("game_id").is_in([GAME_1, GAME_2]))["wind"].to_list() == [8, 8]
    assert pl.read_parquet(lake.core_dir / "play" / "play_2025.parquet")["temp"].unique().to_list() == [59]
    assert games.filter(pl.col("game_id") == game_abroad).select("stadium_id", "stadium", "roof").rows() == [
        (None, "Tottenham Hotspur Stadium", "outdoors")
    ]
    assert pl.read_parquet(lake.core_dir / "player_week_availability.parquet")[
        "report_primary_injury"
    ].drop_nulls().unique().to_list() == ["Right Shoulder"]


@pytest.mark.slow
def test_a_pfr_id_given_to_a_namesake_reaches_the_player_on_that_weeks_roster(lake: LakeStore):
    populate_valid_clean_lake(lake)
    _give_a_linemans_pfr_id_to_a_namesake(lake, career_year=1980)
    rosters = pl.read_parquet(lake.clean_file_path("weekly_rosters", "roster_weekly_2025.parquet"))
    lineman_on_roster = rosters.filter(pl.col("gsis_id") == "00-KCQB").with_columns(
        pl.lit("00-KCOL1").alias("gsis_id"), pl.lit("KCOl01").alias("pfr_id"), pl.lit("OL").alias("position")
    )
    _append_clean_rows(lake, "weekly_rosters", "roster_weekly_2025.parquet", lineman_on_roster)
    build_silver_nfl_tables(lake)
    pg = pl.read_parquet(lake.core_dir / "player_game.parquet")
    assert pg.filter(pl.col("gsis_id") == "00-KCOL1")["offense_snaps"].to_list() == [60]
    assert pg.filter(pl.col("gsis_id") == "00-NAMESAKE").is_empty()


@pytest.mark.slow
def test_a_pfr_id_that_only_a_retired_namesake_holds_puts_no_snaps_on_him(lake: LakeStore):
    populate_valid_clean_lake(lake)
    _give_a_linemans_pfr_id_to_a_namesake(lake, career_year=2002)
    build_silver_nfl_tables(lake)
    assert pl.read_parquet(lake.core_dir / "player_game.parquet").filter(pl.col("gsis_id") == "00-NAMESAKE").is_empty()


@pytest.mark.slow
def test_snaps_refused_for_a_namesake_reach_the_player_of_that_name_with_a_stat_line(lake: LakeStore):
    populate_valid_clean_lake(lake)
    _give_a_linemans_pfr_id_to_a_namesake(lake, career_year=2002)
    _give_the_lineman_an_empty_stat_line_and_his_name_in_snap_counts(lake, 2025, GAME_1)
    build_silver_nfl_tables(lake)
    pg = pl.read_parquet(lake.core_dir / "player_game.parquet")
    assert pg.filter(pl.col("gsis_id") == "00-KCOL1").select("has_stat_line", "offense_snaps").rows() == [(True, 60)]
    assert pg.filter(pl.col("gsis_id") == "00-NAMESAKE").is_empty()


@pytest.mark.slow
def test_snaps_under_a_namesakes_pfr_id_before_2016_reach_the_player_of_that_name_in_each_game(lake: LakeStore):
    populate_valid_clean_lake(lake)
    _move_the_valid_clean_lake_to(lake, 2015)
    _play_the_game_again_a_week_later(lake, "2015_01_KC_OAK", "2015_02_KC_OAK")
    _give_a_linemans_pfr_id_to_a_namesake(lake, career_year=2015)
    _give_the_lineman_an_empty_stat_line_and_his_name_in_snap_counts(lake, 2015, "2015_01_KC_OAK")
    build_silver_nfl_tables(lake)
    pg = pl.read_parquet(lake.core_dir / "player_game.parquet")
    assert pg.filter(pl.col("gsis_id") == "00-KCOL1").sort("game_id").select(
        "game_id", "has_stat_line", "offense_snaps"
    ).rows() == [
        ("2015_01_KC_OAK", True, 60),
        ("2015_02_KC_OAK", False, 60),
    ]
    assert pg.filter(pl.col("gsis_id") == "00-NAMESAKE").is_empty()


@pytest.mark.slow
def test_a_later_game_leaves_the_player_game_rows_of_an_earlier_game_unchanged(lake: LakeStore):
    populate_valid_clean_lake(lake)
    _move_the_valid_clean_lake_to(lake, 2015)
    rewrite_clean(
        lake,
        "players",
        "players.parquet",
        pl.when(pl.col("gsis_id") == "00-KCOL1")
        .then(pl.lit(None, dtype=pl.String))
        .otherwise(pl.col("pfr_id"))
        .alias("pfr_id"),
    )
    build_silver_nfl_tables(lake)
    first_game_rows = (
        pl.read_parquet(lake.core_dir / "player_game.parquet")
        .filter(pl.col("game_id") == "2015_01_KC_OAK")
        .sort("gsis_id")
    )

    _play_the_game_again_a_week_later(lake, "2015_01_KC_OAK", "2015_02_KC_OAK")
    _give_the_lineman_an_empty_stat_line_and_his_name_in_snap_counts(lake, 2015, "2015_02_KC_OAK")
    build_silver_nfl_tables(lake)

    pg = pl.read_parquet(lake.core_dir / "player_game.parquet")
    assert pg.filter(pl.col("game_id") == "2015_01_KC_OAK").sort("gsis_id").equals(first_game_rows)
    assert pg.filter(pl.col("gsis_id") == "00-KCOL1").select("game_id", "has_stat_line", "offense_snaps").rows() == [
        ("2015_02_KC_OAK", True, 60)
    ]


@pytest.mark.slow
def test_a_later_game_leaves_the_pfr_id_matches_of_an_earlier_game_unchanged(lake: LakeStore):
    populate_valid_clean_lake(lake)
    _move_the_valid_clean_lake_to(lake, 2015)
    _give_a_linemans_pfr_id_to_a_namesake(lake, career_year=2015)
    _give_the_lineman_an_empty_stat_line_and_his_name_in_snap_counts(lake, 2015, "2015_01_KC_OAK")
    rewrite_clean(
        lake,
        "players",
        "players.parquet",
        pl.when(pl.col("gsis_id") == "00-KCOL2").then(2015).otherwise(pl.col("rookie_season")).alias("rookie_season"),
    )
    rewrite_clean(
        lake,
        "snap_counts",
        "snap_counts_2015.parquet",
        pl.when(pl.col("pfr_player_id") == "KCOl02")
        .then(pl.lit("KC OL 2"))
        .otherwise(pl.col("player"))
        .alias("player"),
    )
    _play_the_game_again_a_week_later(lake, "2015_01_KC_OAK", "2015_02_KC_OAK")
    stats_path = lake.clean_file_path("stats_player_week", "stats_player_week_2015.parquet")
    stats = pl.read_parquet(stats_path)
    empty_stat_line = stats.filter((pl.col("player_id") == "00-KCOL1") & (pl.col("game_id") == "2015_02_KC_OAK"))
    first_stat_lines = [
        empty_stat_line.with_columns(pl.lit(pid).alias("player_id"), pl.lit(name).alias("player_display_name"))
        for pid, name in (("00-NAMESAKE", "KC OL 1"), ("00-KCOL2", "KC OL 2"))
    ]
    pl.concat([stats, *first_stat_lines]).write_parquet(stats_path)
    build_silver_nfl_tables(lake)

    pg = pl.read_parquet(lake.core_dir / "player_game.parquet")
    assert pg.filter(
        (pl.col("game_id") == "2015_01_KC_OAK") & pl.col("gsis_id").is_in(["00-KCOL1", "00-KCOL2", "00-NAMESAKE"])
    ).sort("gsis_id").select("gsis_id", "offense_snaps").rows() == [
        ("00-KCOL1", 60),
        ("00-KCOL2", 60),
    ]
    assert pg.filter(
        (pl.col("game_id") == "2015_02_KC_OAK") & pl.col("gsis_id").is_in(["00-KCOL2", "00-NAMESAKE"])
    ).sort("gsis_id").select("gsis_id", "has_stat_line").rows() == [
        ("00-KCOL2", True),
        ("00-NAMESAKE", True),
    ]


@pytest.mark.slow
def test_injury_report_times_through_2020_are_read_as_pacific_clock_time(lake: LakeStore):
    populate_valid_clean_lake(lake)
    injuries_2025 = pl.read_parquet(lake.clean_file_path("injuries", "injuries_2025.parquet"))
    write_clean(
        lake,
        "injuries",
        "injuries_2020.parquet",
        injuries_2025.with_columns(
            pl.lit(2020, dtype=pl.Int64).alias("season"),
            pl.Series("week", [1, 10]),
            pl.Series(
                "date_modified", [datetime(2020, 9, 11, 12, 0, tzinfo=UTC), datetime(2020, 11, 13, 12, 0, tzinfo=UTC)]
            ),
        ),
    )
    build_silver_nfl_tables(lake)
    status_2020 = pl.read_parquet(lake.core_dir / "player_week_availability.parquet").filter(pl.col("season") == 2020)
    assert status_2020.sort("week")["injury_report_modified_utc"].to_list() == [
        datetime(2020, 9, 11, 19, 0, tzinfo=UTC),
        datetime(2020, 11, 13, 20, 0, tzinfo=UTC),
    ]


@pytest.mark.slow
@pytest.mark.parametrize(
    ("setup_fn", "expected_errors", "exact"),
    [
        (
            lambda lake: rewrite_clean(
                lake,
                "injuries",
                "injuries_2025.parquet",
                pl.lit(datetime(2025, 9, 5, 11, 0, tzinfo=UTC)).alias("date_modified"),
            ),
            {"core_injury_report_times_in_the_afternoon"},
            True,
        ),
        (
            lambda lake: rewrite_clean(
                lake,
                "snap_counts",
                "snap_counts_2025.parquet",
                pl.when(pl.col("pfr_player_id") == "LvQb00")
                .then(pl.col("opponent"))
                .otherwise(pl.col("team"))
                .alias("team"),
                pl.when(pl.col("pfr_player_id") == "LvQb00")
                .then(pl.col("team"))
                .otherwise(pl.col("opponent"))
                .alias("opponent"),
            ),
            {"core_snap_teams_consistent_within_game"},
            True,
        ),
        (
            lambda lake: rewrite_clean(
                lake,
                "snap_counts",
                "snap_counts_2025.parquet",
                pl.when(pl.col("team") == "KC").then(70).otherwise(pl.col("offense_snaps")).alias("offense_snaps"),
                pl.when(pl.col("pfr_player_id") == "KCOl01")
                .then(pl.lit("OAK"))
                .otherwise(pl.col("team"))
                .alias("team"),
                pl.when(pl.col("pfr_player_id") == "KCOl01")
                .then(pl.lit("KC"))
                .otherwise(pl.col("opponent"))
                .alias("opponent"),
            ),
            {"core_full_time_offense_one_snap_count"},
            True,
        ),
        (
            lambda lake: rewrite_clean(
                lake,
                "players",
                "players.parquet",
                pl.when(pl.col("gsis_id") == "00-LVRB")
                .then(pl.lit("LvQb00"))
                .otherwise(pl.col("pfr_id"))
                .alias("pfr_id"),
            ),
            {"core_players_bridge_ids_unique"},
            False,
        ),
        (
            lambda lake: rewrite_clean(
                lake,
                "stats_player_week",
                "stats_player_week_2025.parquet",
                pl.when(pl.col("player_id") == "00-LVQB")
                .then(pl.col("attempts") + 5)
                .otherwise(pl.col("completions"))
                .alias("completions"),
            ),
            {"core_stat_ranges_valid"},
            False,
        ),
    ],
    ids=["injury_afternoon", "snap_teams_split", "lineman_moved_team", "duplicate_pfr_id", "impossible_completions"],
)
def test_build_core_blocks_single_rule_failures_without_publishing(
    lake: LakeStore, setup_fn, expected_errors: set[str], exact: bool
):
    populate_valid_clean_lake(lake)
    setup_fn(lake)
    with pytest.raises(CoreBuildFailed) as exc_info:
        build_silver_nfl_tables(lake)
    assert exc_info.value.report is not None
    actual = {outcome.name for outcome in exc_info.value.report.errors}
    assert actual == expected_errors if exact else expected_errors <= actual
    assert not lake.core_dir.exists()


@pytest.mark.slow
@pytest.mark.usefixtures("built_lake")
def test_build_core_blocks_publish_when_a_check_fails(lake: LakeStore):
    published = _hash_core_files(lake)
    rewrite_clean(
        lake,
        "stats_player_week",
        "stats_player_week_2025.parquet",
        pl.when(pl.col("player_id") == "00-LVQB")
        .then(pl.col("passing_yards") + 50)
        .otherwise(pl.col("passing_yards"))
        .alias("passing_yards"),
    )
    with pytest.raises(CoreBuildFailed) as exc_info:
        build_silver_nfl_tables(lake)
    assert exc_info.value.report is not None
    assert "core_player_sums_equal_team" in {o.name for o in exc_info.value.report.errors}
    assert _hash_core_files(lake) == published and not list(lake.staging_dir.iterdir())


@pytest.mark.slow
def test_pinned_anchor_game_without_its_pinned_player_row_blocks_the_build(lake: LakeStore):
    populate_valid_clean_lake(lake)
    for game_id in (
        "2015_01_CIN_OAK",
        "2025_01_ARI_NO",
        "2025_10_BAL_MIN",
        "2024_03_CAR_LV",
        "2024_15_NYJ_JAX",
        "2023_22_SF_KC",
        "2025_10_ARI_SEA",
        "2024_13_CLE_DEN",
        "2024_09_JAX_PHI",
        "2024_01_NYJ_SF",
        "2025_03_NYJ_TB",
    ):
        _add_unplayed_game(lake, game_id)
    with pytest.raises(CoreBuildFailed) as exc_info:
        build_silver_nfl_tables(lake)
    assert exc_info.value.report is not None
    errors_by_name = {o.name: o for o in exc_info.value.report.errors}
    assert set(errors_by_name) == {"core_anchor_games_exact", "dk_anchor_scores_exact"}
    assert errors_by_name["core_anchor_games_exact"].failure_count == 14


@pytest.mark.slow
def test_clean_file_that_core_cannot_read_fails_the_build_without_publishing(lake: LakeStore, run_cli):
    populate_valid_clean_lake(lake)
    ngs_path = lake.clean_file_path("ngs_passing", "ngs_passing.parquet")
    pl.read_parquet(ngs_path).drop("avg_air_distance").write_parquet(ngs_path)
    assert run_cli(lake.root_dir, "silver", "build", "nfl").exit_code == 1
    assert not lake.core_dir.exists()


@pytest.mark.skipif(os.name != "nt", reason="only Windows refuses to move a folder that holds an open file")
@pytest.mark.usefixtures("built_lake")
@pytest.mark.slow
def test_core_file_open_in_another_program_fails_the_build_and_leaves_core_as_it_was(lake: LakeStore):
    published = _hash_core_files(lake)
    rewrite_clean(lake, "schedules", "games.parquet", pl.lit("Renamed Stadium").alias("stadium"))
    with open(lake.core_dir / "player.parquet", "rb"), pytest.raises(CoreBuildFailed):
        build_silver_nfl_tables(lake)
    assert _hash_core_files(lake) == published


def _change_a_value_no_check_reads(lake: LakeStore) -> None:
    game_path = lake.core_dir / "game.parquet"
    pl.read_parquet(game_path).with_columns(pl.lit("Tampered Referee").alias("referee")).write_parquet(game_path)


@pytest.mark.slow
@pytest.mark.parametrize(
    "damage, default_verify_notices",
    [
        (_change_a_value_no_check_reads, False),
        (
            lambda lake: (
                pl.read_parquet(lake.core_dir / "player.parquet")
                .head(10)
                .write_parquet(lake.core_dir / "player.parquet")
            ),
            True,
        ),
        (lambda lake: (lake.core_dir / "team_game.parquet").unlink(), True),
    ],
    ids=["changed value: only --deep", "lost rows", "missing file"],
)
@pytest.mark.usefixtures("built_lake")
def test_verify_core_reports_a_damaged_core_file(lake: LakeStore, damage, default_verify_notices):
    damage(lake)
    assert bool(verify_silver_nfl_tables(lake)[1]) is default_verify_notices
    assert verify_silver_nfl_tables(lake, deep=True)[1]


@pytest.mark.slow
@pytest.mark.usefixtures("built_lake")
def test_verify_core_detects_untracked_play_stale_clean_missing_state_and_stray_file(lake: LakeStore):
    untracked_path = lake.core_dir / "play" / "play_1998.parquet"
    pl.read_parquet(lake.core_dir / "play" / "play_2025.parquet").clear().write_parquet(untracked_path)
    assert verify_silver_nfl_tables(lake, deep=False)[1]
    untracked_path.unlink()

    stray_path = lake.core_dir / "stray.parquet"
    pl.read_parquet(lake.core_dir / "game.parquet").head(1).write_parquet(stray_path)
    assert verify_silver_nfl_tables(lake, deep=False)[1]
    stray_path.unlink()

    rewrite_clean(lake, "schedules", "games.parquet", pl.lit("Renamed Stadium").alias("stadium"))
    assert verify_silver_nfl_tables(lake)[1]
    build_silver_nfl_tables(lake)
    assert verify_silver_nfl_tables(lake) == (9, [])

    (lake.manifest_dir / "core_state.json").unlink()
    assert verify_silver_nfl_tables(lake)[1]


def test_build_core_requires_clean_inputs_and_respects_lock(lake: LakeStore):
    with pytest.raises(CoreBuildFailed):
        build_silver_nfl_tables(lake)
    lake.lock_path("silver_nfl").parent.mkdir(parents=True, exist_ok=True)
    lake.lock_path("silver_nfl").write_text("{}")
    with pytest.raises(LakeLocked):
        build_silver_nfl_tables(lake)


@pytest.mark.slow
def test_cli_build_core_exits_0_when_healthy_and_1_when_blocked(lake: LakeStore, run_cli):
    populate_valid_clean_lake(lake)
    assert run_cli(lake.root_dir, "silver", "build", "nfl").exit_code == 0
    assert (lake.core_dir / "game.parquet").exists() and lake.load_layer_state("core") is not None
    rewrite_clean(lake, "schedules", "games.parquet", pl.lit(99).alias("home_score"))
    assert run_cli(lake.root_dir, "silver", "build", "nfl").exit_code == 1


@pytest.mark.slow
@pytest.mark.usefixtures("built_lake")
def test_a_core_built_by_other_code_is_told_apart(lake: LakeStore):
    state = lake.load_layer_state("core")
    assert state is not None and state.code_sha256 == hash_silver_nfl_code()
    assert layer.layer_needs_rebuild(lake, SILVER_NFL_LAYER_SPEC) is None
    lake.save_layer_state("core", state.model_copy(update={"code_sha256": "0" * 64}))
    assert layer.layer_needs_rebuild(lake, SILVER_NFL_LAYER_SPEC) is not None
    assert verify_silver_nfl_tables(lake)[1]
    assert verify_silver_nfl_tables(lake, snapshot=True)[1] == []


@pytest.mark.slow
def test_core_state_in_the_form_an_earlier_build_core_wrote_is_refused(lake: LakeStore):
    lake.manifest_dir.mkdir(parents=True, exist_ok=True)
    (lake.manifest_dir / "core_state.json").write_text(
        '{"game": {"rows": 2, "files": {"silver/nfl/game.parquet": "abc"}, "built_at": "2026-11-24T18:17:54Z"}}',
        encoding="utf-8",
    )
    with pytest.raises(ValueError):
        lake.load_layer_state("core")


@pytest.mark.slow
def test_stale_starting_qb_and_wrong_rest_are_fixed_in_game(lake: LakeStore):
    populate_valid_clean_lake(lake)
    rewrite_clean(
        lake,
        "schedules",
        "games.parquet",
        pl.when(pl.col("game_id") == GAME_1)
        .then(pl.lit("00-INJONLY"))
        .otherwise(pl.col("home_qb_id"))
        .alias("home_qb_id"),
    )
    sched_path = lake.clean_file_path("schedules", "games.parquet")
    games = pl.read_parquet(sched_path)
    week_2 = games.filter(pl.col("game_id") == GAME_1).with_columns(
        pl.lit("2025_02_KC_BUF").alias("game_id"),
        pl.lit(2, dtype=games.schema["week"]).alias("week"),
        pl.lit("2025-09-14").alias("gameday"),
        pl.lit("BUF").alias("home_team"),
        pl.lit("KC").alias("away_team"),
        pl.lit(None, dtype=games.schema["home_score"]).alias("home_score"),
        pl.lit(None, dtype=games.schema["away_score"]).alias("away_score"),
        pl.lit(3, dtype=games.schema["away_rest"]).alias("away_rest"),
    )
    pl.concat([games, week_2]).write_parquet(sched_path)
    build_silver_nfl_tables(lake)

    built_games = pl.read_parquet(lake.core_dir / "game.parquet")
    g1 = built_games.filter(pl.col("game_id") == GAME_1)
    assert (g1["home_qb_id"].item(), g1["home_qb_name"].item()) == ("00-LVQB", "LV QB")
    assert built_games.filter(pl.col("game_id") == "2025_02_KC_BUF")["away_rest"].item() == 7


@pytest.mark.slow
def test_cross_side_pfr_collision_refused_and_roster_name_rescues_snap(lake: LakeStore):
    populate_valid_clean_lake(lake)
    players_path = lake.clean_file_path("players", "players.parquet")
    players = pl.read_parquet(players_path)
    def_player = players.filter(pl.col("gsis_id") == "00-KCOL1").with_columns(
        pl.lit("00-DEFCB").alias("gsis_id"),
        pl.lit("Def CB").alias("display_name"),
        pl.lit("CB").alias("position"),
        pl.lit(None, dtype=pl.String).alias("espn_id"),
    )
    pl.concat([players, def_player]).with_columns(
        pl.when(pl.col("gsis_id").is_in(["00-KCOL1", "00-OAKOL1"]))
        .then(pl.lit(None, dtype=pl.String))
        .otherwise(pl.col("pfr_id"))
        .alias("pfr_id")
    ).write_parquet(players_path)

    rosters = pl.read_parquet(lake.clean_file_path("weekly_rosters", "roster_weekly_2025.parquet"))
    oak_ol = (
        rosters.filter(pl.col("gsis_id") == "00-LVQB")
        .head(1)
        .with_columns(
            pl.lit("00-OAKOL1").alias("gsis_id"),
            pl.lit("OAK OL 1").alias("full_name"),
            pl.lit("OL").alias("position"),
            pl.lit(None, dtype=pl.String).alias("pfr_id"),
        )
    )
    _append_clean_rows(lake, "weekly_rosters", "roster_weekly_2025.parquet", oak_ol)
    rewrite_clean(
        lake,
        "snap_counts",
        "snap_counts_2025.parquet",
        pl.when(pl.col("pfr_player_id") == "OAKOl01")
        .then(pl.lit("OAK OL 1"))
        .otherwise(pl.col("player"))
        .alias("player"),
    )
    build_silver_nfl_tables(lake)

    pg = pl.read_parquet(lake.core_dir / "player_game.parquet")
    assert pg.filter(pl.col("gsis_id") == "00-DEFCB").is_empty()
    assert pg.filter((pl.col("game_id") == GAME_1) & (pl.col("gsis_id") == "00-OAKOL1"))["offense_snaps"].to_list() == [
        60
    ]


@pytest.mark.slow
def test_wind_outliers_broad_weather_text_and_missing_home_surface_are_fixed(lake: LakeStore):
    populate_valid_clean_lake(lake)
    rewrite_clean(
        lake,
        "schedules",
        "games.parquet",
        pl.when(pl.col("game_id") == GAME_1).then(pl.lit("open")).otherwise(pl.lit("outdoors")).alias("roof"),
        pl.when(pl.col("game_id") == GAME_1).then(pl.lit(70)).otherwise(pl.lit(71)).alias("wind"),
        pl.when(pl.col("game_id") == GAME_1).then(pl.lit("grass")).otherwise(pl.lit("a_turf")).alias("surface"),
    )
    sched_path = lake.clean_file_path("schedules", "games.parquet")
    games = pl.read_parquet(sched_path)
    unplayed_home = games.filter(pl.col("game_id") == GAME_1).with_columns(
        pl.lit("2025_02_KC_OAK").alias("game_id"),
        pl.lit(2, dtype=games.schema["week"]).alias("week"),
        pl.lit("2025-09-14").alias("gameday"),
        pl.lit(None, dtype=games.schema["home_score"]).alias("home_score"),
        pl.lit(None, dtype=games.schema["away_score"]).alias("away_score"),
        pl.lit("a_turf").alias("surface"),
    )
    pl.concat([games, unplayed_home]).write_parquet(sched_path)
    rewrite_clean(
        lake,
        "pbp",
        "play_by_play_2025.parquet",
        pl.when(pl.col("game_id") == GAME_1)
        .then(pl.lit("Cloudy Temp: 65° F, Wind: N/A 21 mph"))
        .otherwise(pl.lit("Cloudy Temp: 43° F, Wind: From SSE 71 mph"))
        .alias("weather"),
    )
    build_silver_nfl_tables(lake)

    built_games = pl.read_parquet(lake.core_dir / "game.parquet")
    assert built_games.filter(pl.col("game_id") == GAME_1)["wind"].item() == 21
    assert built_games.filter(pl.col("game_id") == GAME_2)["wind"].item() is None
    assert built_games.filter(pl.col("game_id") == "2025_02_KC_OAK")["surface"].item() == "grass"


@pytest.mark.slow
def test_snap_pct_above_one_clamped_and_zero_snap_rows_dropped(lake: LakeStore):
    populate_valid_clean_lake(lake)
    stats_path = lake.clean_file_path("stats_player_week", "stats_player_week_2025.parquet")
    stats = pl.read_parquet(stats_path)
    zero_cols = words(
        "completions attempts passing_yards passing_tds passing_interceptions carries rushing_yards rushing_tds "
        "receptions targets receiving_yards receiving_tds"
    )
    stat_only_row = stats.filter(pl.col("player_id") == "00-KCRB").with_columns(
        pl.lit("00-INJONLY").alias("player_id"),
        pl.lit("Injury Only").alias("player_display_name"),
        pl.lit("TE").alias("position"),
        pl.lit(0.0).alias("fantasy_points_ppr"),
        *[pl.lit(0, dtype=stats.schema[name]).alias(name) for name in zero_cols],
    )
    pl.concat([stats, stat_only_row]).write_parquet(stats_path)

    snaps_path = lake.clean_file_path("snap_counts", "snap_counts_2025.parquet")
    snaps = pl.read_parquet(snaps_path)
    zero_row = snaps.head(1).with_columns(
        pl.lit("Rescu00").alias("pfr_player_id"),
        pl.lit("Rescued Player").alias("player"),
        pl.lit(0, dtype=snaps.schema["offense_snaps"]).alias("offense_snaps"),
        pl.lit(0.0).alias("offense_pct"),
        pl.lit(0, dtype=snaps.schema["defense_snaps"]).alias("defense_snaps"),
        pl.lit(0.0).alias("defense_pct"),
        pl.lit(0, dtype=snaps.schema["st_snaps"]).alias("st_snaps"),
        pl.lit(0.0).alias("st_pct"),
    )
    pl.concat([snaps, zero_row]).with_columns(
        pl.when(pl.col("pfr_player_id") == "LvQb00").then(pl.lit(1.01)).otherwise(pl.col("st_pct")).alias("st_pct")
    ).write_parquet(snaps_path)
    build_silver_nfl_tables(lake)

    pg = pl.read_parquet(lake.core_dir / "player_game.parquet")
    assert pg.filter((pl.col("game_id") == GAME_1) & (pl.col("gsis_id") == "00-LVQB"))["st_pct"].item() == 1.0
    assert pg.filter(pl.col("gsis_id") == "00-RESCUE").is_empty()
    assert pg.filter((pl.col("game_id") == GAME_1) & (pl.col("gsis_id") == "00-INJONLY")).select(
        "offense_pct", "defense_pct", "st_pct"
    ).rows() == [(None, None, None)]


@pytest.mark.slow
@pytest.mark.usefixtures("built_lake")
def test_interrupted_core_publish_recovery_paths(lake: LakeStore):
    recorded_files = _hash_core_files(lake)
    shutil.copytree(lake.core_dir, lake.silver_nfl_backup_dir)
    _change_a_value_no_check_reads(lake)
    recover_interrupted_layer_publish(lake, "core")
    assert _hash_core_files(lake) == recorded_files and not lake.silver_nfl_backup_dir.exists()

    os.replace(lake.core_dir, lake.silver_nfl_backup_dir)
    build_silver_nfl_tables(lake, dry_run=True)
    assert not lake.core_dir.exists() and lake.silver_nfl_backup_dir.exists()
    recover_interrupted_layer_publish(lake, "core")
    assert _hash_core_files(lake) == recorded_files and not lake.silver_nfl_backup_dir.exists()

    shutil.copytree(lake.core_dir, lake.silver_nfl_backup_dir)
    recover_interrupted_layer_publish(lake, "core")
    assert _hash_core_files(lake) == recorded_files and not lake.silver_nfl_backup_dir.exists()


@pytest.mark.slow
@pytest.mark.usefixtures("built_lake")
def test_vegas_implied_totals_and_vig_free_probabilities(lake: LakeStore):
    game1 = pl.read_parquet(lake.core_dir / "game.parquet").filter(pl.col("game_id") == GAME_1).row(0, named=True)
    raw_home, raw_away = 100.0 / 240.0, 160.0 / 260.0
    expected_home_prob = raw_home / (raw_home + raw_away)
    assert (game1["home_implied_total"], game1["away_implied_total"]) == pytest.approx((21.0, 24.5))
    assert (game1["home_vig_free_win_probability"], game1["away_vig_free_win_probability"]) == pytest.approx(
        (expected_home_prob, 1.0 - expected_home_prob)
    )

    lv_row = (
        pl.read_parquet(lake.core_dir / "team_game.parquet")
        .filter((pl.col("game_id") == GAME_1) & (pl.col("team") == "LV"))
        .row(0, named=True)
    )
    assert (
        lv_row["team_implied_total"],
        lv_row["opponent_implied_total"],
        lv_row["team_vig_free_win_probability"],
    ) == pytest.approx((21.0, 24.5, expected_home_prob))


@pytest.mark.slow
def test_fumble_recovery_td_split_and_points_allowed_excluding_offense(lake: LakeStore):
    populate_valid_clean_lake(lake)
    rewrite_clean(
        lake,
        "schedules",
        "games.parquet",
        pl.when(pl.col("game_id") == GAME_1).then(pl.lit(21)).otherwise(pl.col("home_score")).alias("home_score"),
        pl.when(pl.col("game_id") == GAME_1).then(pl.lit(27)).otherwise(pl.col("away_score")).alias("away_score"),
    )
    rewrite_clean(
        lake,
        "stats_team_week",
        "stats_team_week_2025.parquet",
        pl.when((pl.col("game_id") == GAME_1) & (pl.col("team") == "OAK"))
        .then(pl.lit(3))
        .otherwise(pl.col("pat_made"))
        .alias("pat_made"),
        pl.when(pl.col("game_id") == GAME_1)
        .then(pl.lit(1))
        .otherwise(pl.col("fumble_recovery_tds"))
        .alias("fumble_recovery_tds"),
    )
    rewrite_clean(
        lake,
        "stats_player_week",
        "stats_player_week_2025.parquet",
        pl.when((pl.col("game_id") == GAME_1) & (pl.col("player_id").is_in(["00-KCWR", "00-LVRB"])))
        .then(pl.lit(1))
        .otherwise(pl.col("fumble_recovery_tds"))
        .alias("fumble_recovery_tds"),
    )
    pbp_path = lake.clean_file_path("pbp", "play_by_play_2025.parquet")
    existing_pbp = pl.read_parquet(pbp_path)
    extra_plays = pl.concat([existing_pbp.head(1)] * 4).with_columns(
        pl.Series("play_id", [5.0, 6.0, 7.0, 8.0]),
        pl.Series("order_sequence", [5.0, 6.0, 7.0, 8.0]),
        pl.Series("posteam", ["KC", "KC", None, "OAK"]),
        pl.Series("defteam", ["OAK", "OAK", None, "KC"]),
        pl.Series("play_type", ["run", "pass", "no_play", "extra_point"]),
        pl.Series("qb_dropback", [0.0, 1.0, 0.0, 0.0]),
        *[pl.Series(c, [0.0] * 4) for c in ("passing_yards", "rushing_yards", "lateral_rushing_yards")],
        *[pl.Series(c, [0, 0, 0, 0]) for c in ("pass_touchdown", "rush_touchdown")],
        pl.Series("touchdown", [1, 1, 0, 0]),
        pl.Series("fumble", [1, 1, 0, 0]),
        pl.Series("td_team", ["KC", "OAK", None, None]),
        pl.Series("td_player_id", ["00-KCWR", "00-LVRB", None, None]),
        pl.Series("fumble_recovery_1_player_id", ["00-KCWR", "00-LVRB", None, None]),
        pl.Series("extra_point_result", [None, None, None, "good"]),
        pl.Series("total_home_score", [14.0, 20.0, 20.0, 21.0]),
        pl.Series("total_away_score", [27.0, 27.0, 27.0, 27.0]),
    )
    pl.concat([existing_pbp, extra_plays], how="vertical_relaxed").write_parquet(pbp_path)
    write_ftn_charting_of_every_play(lake)
    build_silver_nfl_tables(lake)

    pg = pl.read_parquet(lake.core_dir / "player_game.parquet").filter(pl.col("game_id") == GAME_1)
    kc_wr = pg.filter(pl.col("gsis_id") == "00-KCWR").row(0, named=True)
    lv_rb = pg.filter(pl.col("gsis_id") == "00-LVRB").row(0, named=True)
    assert (kc_wr["offensive_fumble_recovery_tds"], kc_wr["defensive_fumble_recovery_tds"]) == (1, 0)
    assert (lv_rb["offensive_fumble_recovery_tds"], lv_rb["defensive_fumble_recovery_tds"]) == (0, 1)

    tg = pl.read_parquet(lake.core_dir / "team_game.parquet").filter(pl.col("game_id") == GAME_1)
    kc_team = tg.filter(pl.col("team") == "KC").row(0, named=True)
    lv_team = tg.filter(pl.col("team") == "LV").row(0, named=True)
    assert (
        kc_team["opponent_defensive_td_points"],
        kc_team["points_allowed_excluding_offense"],
        kc_team["offensive_fumble_recovery_tds"],
        kc_team["defensive_fumble_recovery_tds"],
    ) == (6, 15, 1, 0)
    assert (
        lv_team["opponent_defensive_td_points"],
        lv_team["points_allowed_excluding_offense"],
        lv_team["offensive_fumble_recovery_tds"],
        lv_team["defensive_fumble_recovery_tds"],
    ) == (0, 27, 0, 1)


@pytest.mark.slow
def test_build_core_publishes_a_touchdown_returned_after_the_kicking_teams_fumble(lake: LakeStore):
    populate_valid_clean_lake(lake)
    rewrite_clean(
        lake,
        "schedules",
        "games.parquet",
        pl.when(pl.col("game_id") == GAME_1).then(pl.lit(27)).otherwise(pl.col("away_score")).alias("away_score"),
    )
    rewrite_clean(
        lake,
        "stats_team_week",
        "stats_team_week_2025.parquet",
        pl.when((pl.col("game_id") == GAME_1) & (pl.col("team") == "KC"))
        .then(pl.lit(1))
        .otherwise(pl.col("fumble_recovery_tds"))
        .alias("fumble_recovery_tds"),
    )
    rewrite_clean(
        lake,
        "stats_player_week",
        "stats_player_week_2025.parquet",
        pl.when((pl.col("game_id") == GAME_1) & (pl.col("player_id") == "00-KCRB"))
        .then(pl.lit(1))
        .otherwise(pl.col("fumble_recovery_tds"))
        .alias("fumble_recovery_tds"),
    )
    pbp_path = lake.clean_file_path("pbp", "play_by_play_2025.parquet")
    plays = pl.read_parquet(pbp_path)
    blocked = plays.head(1).with_columns(
        pl.lit(5.0).alias("play_id"),
        pl.lit(5.0).alias("order_sequence"),
        pl.lit("LV").alias("posteam"),
        pl.lit("KC").alias("defteam"),
        pl.lit("punt").alias("play_type"),
        pl.lit(0.0).alias("qb_dropback"),
        pl.lit(None, dtype=pl.String).alias("passer_player_id"),
        pl.lit(0.0).alias("passing_yards"),
        pl.lit(0, dtype=plays.schema["pass_touchdown"]).alias("pass_touchdown"),
        pl.lit(1, dtype=plays.schema["touchdown"]).alias("touchdown"),
        pl.lit(1, dtype=plays.schema["fumble"]).alias("fumble"),
        pl.lit("LV").alias("fumbled_1_team"),
        pl.lit("00-KCRB").alias("fumble_recovery_1_player_id"),
        pl.lit("KC").alias("td_team"),
        pl.lit("00-KCRB").alias("td_player_id"),
        pl.lit(14.0).alias("total_home_score"),
        pl.lit(27.0).alias("total_away_score"),
    )
    pl.concat([plays, blocked]).write_parquet(pbp_path)
    write_ftn_charting_of_every_play(lake)
    build_silver_nfl_tables(lake)

    kc_team = (
        pl.read_parquet(lake.core_dir / "team_game.parquet")
        .filter((pl.col("game_id") == GAME_1) & (pl.col("team") == "KC"))
        .row(0, named=True)
    )
    kc_ret = (
        pl.read_parquet(lake.core_dir / "player_game.parquet")
        .filter((pl.col("game_id") == GAME_1) & (pl.col("gsis_id") == "00-KCRB"))
        .row(0, named=True)
    )
    for row in (kc_team, kc_ret):
        assert (
            row["fumble_recovery_tds"],
            row["offensive_fumble_recovery_tds"],
            row["defensive_fumble_recovery_tds"],
        ) == (1, 0, 0)


@pytest.mark.slow
def test_game_depth_chart_takes_the_last_whole_snapshot_before_kickoff(lake: LakeStore):
    populate_valid_clean_lake(lake)
    players = pl.read_parquet(lake.clean_file_path("players", "players.parquet"))
    _append_clean_rows(
        lake,
        "players",
        "players.parquet",
        players.head(1).with_columns(
            pl.lit("00-LVK").alias("gsis_id"),
            pl.lit("LV K").alias("display_name"),
            pl.lit("K").alias("position"),
            pl.lit("OAK").alias("latest_team"),
            pl.lit("OAK").alias("draft_team"),
            pl.lit("LvK000").alias("pfr_id"),
            pl.lit(None, dtype=pl.String).alias("espn_id"),
        ),
    )
    rosters = pl.read_parquet(lake.clean_file_path("weekly_rosters", "roster_weekly_2025.parquet"))
    _append_clean_rows(
        lake,
        "weekly_rosters",
        "roster_weekly_2025.parquet",
        rosters.head(1).with_columns(
            pl.lit("00-LVK").alias("gsis_id"),
            pl.lit("7001").alias("espn_id"),
            pl.lit("LV K").alias("full_name"),
            pl.lit("LvK000").alias("pfr_id"),
            pl.lit("K").alias("position"),
            pl.lit("K").alias("depth_chart_position"),
            pl.lit(2).alias("jersey_number"),
        ),
        how="vertical_relaxed",
    )
    extra_snaps = pl.DataFrame(
        {
            "dt": ["2025-09-07T15:00:00Z"] * 4 + ["2025-09-07T15:30:00Z", "2025-09-07T17:30:00Z"],
            "team": ["OAK"] * 6,
            "gsis_id": ["", "00-LVRB", "", "", "00-LVQB", "00-LVK"],
            "espn_id": ["7001", "1002", "8001", "8002", "1001", "7001"],
            "player_name": ["", "LV RB", "LV TE", "LV MLB", "LV QB", "Post Kickoff K"],
            "pos_grp_id": ["3", "1", "1", "2", "1", "3"],
            "pos_grp": ["Special Teams", "Offense", "Offense", "Base 4-3 D", "Offense", "Special Teams"],
            "pos_id": ["30", "11", "12", "40", "10", "30"],
            "pos_name": ["Placekicker", "Running Back", "Tight End", "Middle Linebacker", "Quarterback", "Placekicker"],
            "pos_abb": ["PK", "RB", "TE", "MLB", "QB", "PK"],
            "pos_slot": [1] * 6,
            "pos_rank": [1] * 6,
        }
    )
    _append_clean_rows(lake, "depth_charts_snapshot", "depth_charts_2025.parquet", extra_snaps)

    week_dc = pl.read_parquet(lake.clean_file_path("depth_charts_week", "depth_charts_2025.parquet"))
    kc_k_pk = (
        week_dc.filter((pl.col("club_code") == "KC") & (pl.col("gsis_id") == "00-KCQB"))
        .head(1)
        .join(pl.DataFrame({"depth_position_new": ["K", "PK"]}), how="cross")
        .with_columns(
            pl.lit("Special Teams").alias("formation"),
            pl.lit("K").alias("position"),
            pl.col("depth_position_new").alias("depth_position"),
        )
        .drop("depth_position_new")
    )
    _append_clean_rows(lake, "depth_charts_week", "depth_charts_2025.parquet", kc_k_pk, how="vertical_relaxed")
    build_silver_nfl_tables(lake)

    snap_core = pl.read_parquet(lake.core_dir / "depth_chart_snapshot.parquet")
    assert "dt" not in snap_core.columns
    pre_k = snap_core.filter(
        (pl.col("espn_id") == "7001") & (pl.col("snapshot_utc") == datetime(2025, 9, 7, 15, 0, tzinfo=UTC))
    ).row(0, named=True)
    assert (pre_k["gsis_id"], pre_k["full_name"], pre_k["depth_position"], pre_k["pos_rank"]) == (
        "00-LVK",
        "LV K",
        "K",
        1,
    )

    week_core = pl.read_parquet(lake.core_dir / "depth_chart_week.parquet")
    assert week_core.filter(pl.col("depth_position") == "PK").height == 0
    assert (
        week_core.filter(
            (pl.col("team") == "KC") & (pl.col("formation") == "Special Teams") & (pl.col("depth_position") == "K")
        ).height
        == 1
    )

    game_dc = pl.read_parquet(lake.core_dir / "game_depth_chart.parquet")
    lv_dc = game_dc.filter((pl.col("game_id") == GAME_1) & (pl.col("team") == "LV"))
    assert (
        lv_dc.height == 6
        and set(lv_dc["source_kind"].to_list()) == {"snapshot"}
        and "K" in lv_dc["depth_position"].to_list()
    )
    assert lv_dc.filter(pl.col("gsis_id") == "00-LVK")["full_name"].item() == "LV K"
    assert (
        game_dc.filter(
            (pl.col("game_id") == GAME_1)
            & (pl.col("team") == "KC")
            & (pl.col("formation") == "Special Teams")
            & (pl.col("depth_position") == "K")
        ).height
        == 1
    )


@pytest.mark.slow
def test_two_quarterbacks_listed_first_on_a_chart_are_judged_the_same_in_any_row_order(
    league_build: LeagueBuild, tmp_path: Path
):
    lake = league_build.copy_to(tmp_path).lake
    chart_path = lake.core_dir / "game_depth_chart.parquet"
    chart = pl.read_parquet(chart_path)
    weekly_qb2 = (pl.col("source_kind") == "weekly") & (pl.col("depth_position") == "QB") & (pl.col("depth_rank") == 2)
    both_first = chart.with_columns(
        pl.when(weekly_qb2).then(1).otherwise(pl.col("depth_rank")).cast(chart.schema["depth_rank"]).alias("depth_rank")
    )
    place = ["game_id", "team", "formation", "depth_position", "pos_slot", "depth_rank"]
    for higher_id_first in (False, True):
        both_first.sort([*place, "gsis_id"], descending=[*[False] * len(place), higher_id_first]).write_parquet(
            chart_path
        )
        assert verify_silver_nfl_tables(lake)[1] == [], higher_id_first


@pytest.mark.slow
def test_play_gates_ftn_read_thrown_and_cleans_injury_labels(lake: LakeStore):
    populate_valid_clean_lake(lake)
    rewrite_clean(
        lake,
        "injuries",
        "injuries_2025.parquet",
        pl.Series("report_primary_injury", ["--", "Knee"]),
        pl.Series("report_secondary_injury", ["- Resting Veteran", None]),
        pl.Series("practice_primary_injury", ["Not injury related - resting p", "Knee"]),
        pl.Series("practice_secondary_injury", ["right Shoulder", None]),
    )
    build_silver_nfl_tables(lake)

    plays = pl.read_parquet(lake.core_dir / "play" / "play_2025.parquet").filter(pl.col("game_id") == GAME_1)
    run_play = plays.filter(pl.col("play_id") == 2).row(0, named=True)
    pass_play = plays.filter(pl.col("play_id") == 1).row(0, named=True)
    assert (run_play["play_type"], run_play["ftn_read_thrown"]) == ("run", None)
    assert pass_play["ftn_read_thrown"] == "x"

    lv_status = (
        pl.read_parquet(lake.core_dir / "player_week_availability.parquet")
        .filter(pl.col("gsis_id") == "00-LVQB")
        .row(0, named=True)
    )
    assert (
        lv_status["report_primary_injury"],
        lv_status["report_secondary_injury"],
        lv_status["practice_primary_injury"],
    ) == (None, "Resting Veteran", "Not injury related - resting player")


@pytest.mark.slow
@pytest.mark.usefixtures("built_lake")
def test_recent_missing_game_defers_core_build_and_leaves_published_core_untouched(lake: LakeStore):
    published_hashes = _hash_core_files(lake)
    games = pl.read_parquet(lake.clean_file_path("schedules", "games.parquet"))
    recent_missing = games.tail(1).with_columns(
        pl.lit("2025_23_KC_OAK").alias("game_id"),
        pl.lit("2026-02-09").alias("gameday"),
        pl.lit("OAK").alias("home_team"),
        pl.lit("KC").alias("away_team"),
        pl.lit(20).alias("home_score"),
        pl.lit(17).alias("away_score"),
    )
    _append_clean_rows(lake, "schedules", "games.parquet", recent_missing, how="vertical_relaxed")

    with pytest.raises(CoreBuildDeferred):
        build_silver_nfl_tables(lake, as_of_date=date(2026, 2, 10))
    assert _hash_core_files(lake) == published_hashes

    with pytest.raises(CoreBuildFailed):
        build_silver_nfl_tables(lake, as_of_date=date(2026, 2, 15))
    assert _hash_core_files(lake) == published_hashes


@pytest.mark.slow
@pytest.mark.usefixtures("built_lake")
def test_build_core_allow_recent_lag_publishes_when_only_snap_counts_lags(lake: LakeStore):
    snaps_path = lake.clean_file_path("snap_counts", "snap_counts_2025.parquet")
    pl.read_parquet(snaps_path).filter(pl.col("game_id") != GAME_2).write_parquet(snaps_path)

    with pytest.raises(CoreBuildDeferred):
        build_silver_nfl_tables(lake, as_of_date=date(2026, 2, 9))

    lag_allowed = build_silver_nfl_tables(lake, as_of_date=date(2026, 2, 9), allow_recent_lag=True)
    assert lag_allowed.published and lag_allowed.check_report.passed
    assert "clean_played_games_in_core_feeds_recent_lag" in {o.name for o in lag_allowed.check_report.warnings}
    core_state = lake.load_layer_state("core")
    assert core_state is not None
    lake.save_layer_state("core", core_state.model_copy(update={"run_id": "core_20260209T120000Z_0000"}))
    assert verify_silver_nfl_tables(lake) == (9, [])


@pytest.mark.slow
@pytest.mark.usefixtures("built_lake")
def test_build_core_fails_on_a_game_ftn_lacks_after_60_days_and_verify_judges_as_of_the_day_the_build_started(
    lake: LakeStore,
):
    ftn_path = lake.clean_file_path("ftn_charting", "ftn_charting_2025.parquet")
    pl.read_parquet(ftn_path).filter(pl.col("nflverse_game_id") != GAME_2).write_parquet(ftn_path)

    assert build_silver_nfl_tables(lake, as_of_date=date(2026, 4, 9)).published
    core_state = lake.load_layer_state("core")
    assert core_state is not None
    lake.save_layer_state(
        "core",
        core_state.model_copy(update={"run_id": "core_20260409T235930Z_0000", "built_at": "2026-04-10T00:01:10Z"}),
    )
    assert verify_silver_nfl_tables(lake) == (9, [])
    lake.save_layer_state("core", core_state.model_copy(update={"run_id": "core_20260410T000010Z_0000"}))
    checked_files, errors = verify_silver_nfl_tables(lake)
    assert checked_files == 9 and [e.partition(" ")[0] for e in errors] == ["clean_ftn_covers_played_games"]

    published_hashes = _hash_core_files(lake)
    with pytest.raises(CoreBuildFailed) as failure:
        build_silver_nfl_tables(lake, as_of_date=date(2026, 4, 10))
    assert {o.name for o in failure.value.report.errors} == {"clean_ftn_covers_played_games"}
    assert _hash_core_files(lake) == published_hashes


@pytest.mark.slow
def test_sync_rebuilds_a_damaged_core_and_says_when_a_build_is_only_deferred(lake: LakeStore, tmp_path: Path, run_cli):
    populate_valid_clean_lake(lake)
    upstream_dir = tmp_path / "upstream"
    (upstream_dir / "schedules").mkdir(parents=True)
    sched_frame = pl.read_parquet(lake.clean_file_path("schedules", "games.parquet"))
    sched_frame.write_parquet(upstream_dir / "schedules" / "games.parquet")
    catalog_path = tmp_path / "datasets.yml"
    catalog_path.write_text(
        yaml.safe_dump(
            {
                "default_repo": "example/repo",
                "datasets": {
                    "schedules": {"release": "schedules", "file_pattern": "games.parquet", "key": ["game_id"]}
                },
            }
        )
    )

    assert run_cli(lake.root_dir, "sync", "--catalog", str(catalog_path), source_dir=upstream_dir).exit_code == 0
    assert layer.layer_needs_rebuild(lake, SILVER_NFL_LAYER_SPEC) is None and verify_silver_nfl_tables(lake) == (9, [])

    (lake.core_dir / "game.parquet").unlink()
    assert layer.layer_needs_rebuild(lake, SILVER_NFL_LAYER_SPEC) is not None
    assert run_cli(lake.root_dir, "sync", "--catalog", str(catalog_path), source_dir=upstream_dir).exit_code == 0
    assert layer.layer_needs_rebuild(lake, SILVER_NFL_LAYER_SPEC) is None and verify_silver_nfl_tables(lake) == (9, [])

    today_eastern = datetime.now(UTC).astimezone(ZoneInfo("America/New_York")).date().isoformat()
    recent_missing = sched_frame.tail(1).with_columns(
        pl.lit("2025_23_KC_OAK").alias("game_id"),
        pl.lit(today_eastern).alias("gameday"),
        pl.lit("OAK").alias("home_team"),
        pl.lit("KC").alias("away_team"),
        pl.lit(20).alias("home_score"),
        pl.lit(17).alias("away_score"),
    )
    pl.concat([sched_frame, recent_missing], how="vertical_relaxed").write_parquet(
        upstream_dir / "schedules" / "games.parquet"
    )

    published_hashes = _hash_core_files(lake)
    deferred = run_cli(lake.root_dir, "sync", "--catalog", str(catalog_path), source_dir=upstream_dir)
    assert deferred.exit_code == EXIT_DEFERRED == 3
    assert any(
        re.match(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z DEFERRED ", line) for line in deferred.stderr.splitlines()
    )
    assert _hash_core_files(lake) == published_hashes

    (lake.core_dir / "game.parquet").unlink()
    assert run_cli(lake.root_dir, "sync", "--catalog", str(catalog_path), source_dir=upstream_dir).exit_code == 1


@pytest.mark.slow
def test_stray_parquet_in_clean_pbp_and_missing_profiled_column_block_core_build(lake: LakeStore):
    populate_valid_clean_lake(lake)
    pbp_path = lake.clean_file_path("pbp", "play_by_play_2025.parquet")
    pbp_copy = lake.clean_file_path("pbp", "play_by_play_copy.parquet")
    shutil.copyfile(pbp_path, pbp_copy)
    with pytest.raises(CoreBuildFailed):
        build_silver_nfl_tables(lake)
    pbp_copy.unlink()

    pl.read_parquet(pbp_path).drop("epa").write_parquet(pbp_path)
    for dry_run in (True, False):
        with pytest.raises(CoreBuildFailed):
            build_silver_nfl_tables(lake, dry_run=dry_run)
    assert not lake.core_dir.exists()


@pytest.mark.slow
def test_a_published_build_records_its_quality_report_and_a_dry_run_records_none(lake: LakeStore, run_cli):
    populate_valid_clean_lake(lake)
    build_silver_nfl_tables(lake, dry_run=True)
    assert lake.load_layer_report("core") is None

    first_summary = build_silver_nfl_tables(lake)
    report = lake.load_layer_report("core")
    assert report is not None and report.run_id == first_summary.run_id
    assert {c.name for c in report.checks} == {o.name for o in first_summary.check_report.outcomes}
    assert set(report.table_profiles) == set(first_summary.table_rows)
    for spec in CORE_TABLE_SPECS:
        profile = report.table_profiles[spec.name]
        assert set(profile.null_rates) == set(spec.null_rate_columns)
        if spec.name in {"player", "depth_chart_snapshot"}:
            assert (profile.season_min, profile.season_max, profile.latest_season) == (None, None, None)
            assert profile.null_rates_since_2016 == {} and profile.null_rates_latest_season == {}
        else:
            assert profile.latest_season == 2025
            assert (
                set(profile.null_rates_since_2016)
                == set(spec.null_rate_columns)
                == set(profile.null_rates_latest_season)
            )
    assert (report.table_profiles["game"].season_min, report.table_profiles["game"].season_max) == (2025, 2025)
    assert report.table_profiles["game"].null_rates["kickoff_utc"] == 0.0 and report.table_changes is None

    rewrite_clean(lake, "schedules", "games.parquet", pl.lit("Renamed Stadium").alias("stadium"))
    second_summary = build_silver_nfl_tables(lake)
    second_report = lake.load_layer_report("core")
    assert (
        second_report is not None
        and second_report.run_id == second_summary.run_id
        and second_report.table_changes is not None
    )
    assert (
        second_report.table_changes["game"].changed_columns == {"stadium": 2}
        and second_report.table_changes["team_game"].changed_rows == 0
    )

    (lake.manifest_dir / "quality_report.json").write_text("{damaged", encoding="utf-8")
    with pytest.raises(ValueError):
        lake.load_layer_report("core")
    assert run_cli(lake.root_dir, "status").exit_code == 0


@pytest.mark.slow
@pytest.mark.usefixtures("built_lake")
def test_a_players_positions_and_names_have_one_name_in_every_table(lake: LakeStore):
    player = pl.read_parquet(lake.core_dir / "player.parquet").filter(pl.col("gsis_id") == "00-LVQB")
    player_game = pl.read_parquet(lake.core_dir / "player_game.parquet").filter(
        (pl.col("game_id") == GAME_1) & (pl.col("gsis_id") == "00-LVQB")
    )
    availability = pl.read_parquet(lake.core_dir / "player_week_availability.parquet").filter(
        (pl.col("gsis_id") == "00-LVQB") & (pl.col("week") == 1)
    )
    assert player["career_position"].item() == player_game["career_position"].item() == "QB"
    assert availability["roster_position"].item() == player_game["roster_position"].item() == "QB"
    assert availability["roster_depth_chart_position"].item() == "QB"
    assert player["full_name"].item() == player_game["full_name"].item() == "LV QB"
    upstream_names = {"position", "depth_chart_position", "display_name", "player_display_name", "player_name"}
    assert all(not (upstream_names & set(t.columns)) for t in (player, player_game, availability))


def test_a_change_line_keeps_the_longest_table_name_apart_from_its_row_count():
    longest = max(CORE_TABLE_KEYS, key=len)
    for change in (
        TableChange(longest, rows_before=495417, rows_after=495417),
        TableChange(longest, rows_after=495417, added_rows=495417),
        TableChange(longest, not_compared="its key changed"),
    ):
        assert format_table_change(change).split()[0] == longest


@pytest.mark.slow
@pytest.mark.usefixtures("built_lake")
def test_build_core_logs_elapsed_progress_for_checks_tables_and_diffs(lake: LakeStore, run_cli):
    dry_run = run_cli(lake.root_dir, "silver", "build", "nfl", "--dry-run")
    assert dry_run.exit_code == 0
    progress_lines = dry_run.stderr.splitlines()
    assert all(
        re.match(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z \[(?:INFO|WARNING)\] ", line) for line in progress_lines
    )
    timed = [line for line in progress_lines if re.search(r"\d+\.\d+s", line)]
    assert all(any(f"silver_nfl/{spec.name}" in line for line in timed) for spec in CORE_TABLE_SPECS)
    assert len(timed) >= len(CORE_TABLE_SPECS) + 4


@pytest.mark.slow
@pytest.mark.usefixtures("built_lake")
def test_status_names_changed_clean_inputs_and_core_recovery_returns_note(lake: LakeStore, tmp_path: Path, run_cli):
    catalog_path = tmp_path / "datasets.yml"
    catalog_path.write_text(
        (Path(__file__).parents[1] / "catalog" / "datasets.yml").read_text(encoding="utf-8"), encoding="utf-8"
    )
    core_files = list(lake.core_dir.rglob("*.parquet"))
    shutil.copytree(lake.core_dir, lake.silver_nfl_backup_dir)
    note = recover_interrupted_layer_publish(lake, "core")
    assert note is not None and "_silver_nfl_backup" in note and not lake.silver_nfl_backup_dir.exists()

    shutil.copytree(lake.core_dir, lake.silver_nfl_backup_dir)
    core_files[0].write_bytes(b"corrupted")
    restored = recover_interrupted_layer_publish(lake, "core")
    assert restored is not None and "_silver_nfl_backup" in restored and not lake.silver_nfl_backup_dir.exists()

    rewrite_clean(lake, "injuries", "injuries_2025.parquet", pl.lit("OUT").alias("report_status"))
    status = run_cli(lake.root_dir, "status", "--catalog", str(catalog_path))
    assert status.exit_code == 0 and "bronze/nflverse/clean/injuries/injuries_2025.parquet" in status.stdout


@pytest.mark.slow
@pytest.mark.usefixtures("built_lake")
def test_sync_publishes_core_after_partial_update_failure_and_logs_recovery_notes(
    lake: LakeStore, tmp_path: Path, run_cli
):
    upstream_dir = tmp_path / "upstream"
    full_catalog = yaml.safe_load((Path(__file__).parents[1] / "catalog" / "datasets.yml").read_text(encoding="utf-8"))
    datasets = {name: spec for name, spec in full_catalog["datasets"].items() if (lake.clean_dir / name).exists()}
    datasets["depth_charts_week"] = {
        **datasets["depth_charts_week"],
        "release": "depth_charts_week",
        "max_season": None,
    }
    for name, spec in datasets.items():
        release_dir = upstream_dir / spec["release"]
        release_dir.mkdir(parents=True, exist_ok=True)
        for clean_file in (lake.clean_dir / name).glob("*.parquet"):
            shutil.copy2(clean_file, release_dir / clean_file.name)

    (upstream_dir / datasets["ngs_rushing"]["release"] / "ngs_rushing.parquet").write_bytes(b"not a parquet")
    sched_path = upstream_dir / "schedules" / "games.parquet"
    pl.read_parquet(sched_path).with_columns(pl.lit("Updated Stadium").alias("stadium")).write_parquet(sched_path)
    catalog_path = tmp_path / "datasets.yml"
    catalog_path.write_text(yaml.safe_dump({"default_repo": "example/repo", "datasets": datasets}), encoding="utf-8")

    exited = subprocess.Popen([sys.executable, "-c", "pass"])
    exited.wait(timeout=30)
    lake.lock_path("nflverse").parent.mkdir(parents=True, exist_ok=True)
    lake.lock_path("nflverse").write_text(
        json.dumps({"pid": exited.pid, "started": "2026-01-01T00:00:00Z", "host": socket.gethostname()})
    )
    shutil.copytree(lake.core_dir, lake.silver_nfl_backup_dir)

    sync = run_cli(lake.root_dir, "sync", "--catalog", str(catalog_path), source_dir=upstream_dir)
    assert sync.exit_code == 1
    run_record = lake.load_run_records()[-1]
    assert run_record["status"] == "failed" and "schedules/games.parquet" in run_record["published_files"]
    assert len(run_record["notes"]) == 1 and str(exited.pid) in run_record["notes"][0]
    assert any("_silver_nfl_backup" in line for line in sync.stderr.splitlines())
    assert (
        not lake.silver_nfl_backup_dir.exists()
        and run_record["run_id"] in sync.stdout
        and str(exited.pid) in sync.stdout
    )
    assert pl.read_parquet(lake.core_dir / "game.parquet")["stadium"].unique().to_list() == ["Updated Stadium"]
    assert verify_silver_nfl_tables(lake) == (9, [])


def _clone_games_cross(
    source: pl.DataFrame,
    season_value: int,
    weeks: list[int],
    *,
    gameday: str | None = None,
    extra_exprs: list[pl.Expr] | None = None,
) -> pl.DataFrame:
    gid_col = "nflverse_game_id" if "nflverse_game_id" in source.columns else "game_id"
    base = source.filter(pl.col(gid_col) == GAME_1) if gid_col in source.columns else source.filter(pl.col("week") == 1)
    wk_df = pl.DataFrame({"_new_week": pl.Series(weeks, dtype=pl.Int32)})
    cloned = base.join(wk_df, how="cross")
    updates: list[pl.Expr] = []
    if gid_col in source.columns:
        updates.append(pl.format(f"{season_value}_{{}}_KC_OAK", pl.col("_new_week")).alias(gid_col))
    if "season" in source.columns:
        updates.append(pl.lit(season_value, dtype=source.schema["season"]).alias("season"))
    if "week" in source.columns:
        updates.append(pl.col("_new_week").cast(source.schema["week"]).alias("week"))
    if gameday and "gameday" in source.columns:
        updates.append(pl.lit(gameday).alias("gameday"))
    if gameday and "game_date" in source.columns:
        updates.append(pl.lit(gameday).alias("game_date"))
    if extra_exprs:
        updates.extend(extra_exprs)
    return cloned.with_columns(updates).drop("_new_week")


def _to_2026(source: pl.DataFrame, *, extra_exprs: list[pl.Expr] | None = None) -> pl.DataFrame:
    gid_col = "nflverse_game_id" if "nflverse_game_id" in source.columns else "game_id"
    updates: list[pl.Expr] = []
    if gid_col in source.columns:
        updates.append(
            pl.when(pl.col(gid_col) == GAME_1)
            .then(pl.lit("2026_01_KC_OAK"))
            .otherwise(pl.lit("2026_22_LAR_BUF"))
            .alias(gid_col)
        )
    if "season" in source.columns:
        updates.append(pl.lit(2026, dtype=source.schema["season"]).alias("season"))
    if extra_exprs:
        updates.extend(extra_exprs)
    return source.with_columns(updates)


@pytest.mark.slow
def test_quality_report_separates_all_era_since_2016_and_latest_season_null_rates(lake: LakeStore):
    populate_valid_clean_lake(lake)
    sched_path = lake.clean_file_path("schedules", "games.parquet")
    base_sched = pl.read_parquet(sched_path).with_columns(pl.lit(59).alias("temp"), pl.lit(8).alias("wind"))
    weeks_2015, weeks_2025_extra = list(range(101, 357)), list(range(101, 372))

    games_2015 = _clone_games_cross(
        base_sched,
        2015,
        weeks_2015,
        gameday="2015-09-13",
        extra_exprs=[pl.lit(0, dtype=base_sched.schema[c]).alias(c) for c in ("home_rest", "away_rest")]
        + [pl.lit(None, dtype=base_sched.schema[c]).alias(c) for c in ("temp", "wind")],
    )
    extra_2025 = _clone_games_cross(
        base_sched,
        2025,
        weeks_2025_extra,
        gameday="2025-09-14",
        extra_exprs=[pl.lit(0, dtype=base_sched.schema[c]).alias(c) for c in ("home_rest", "away_rest")],
    )
    games_2026 = _to_2026(
        base_sched,
        extra_exprs=[
            pl.Series("gameday", ["2026-09-06", "2027-02-07"]),
            pl.Series("temp", [None, 59], dtype=base_sched.schema["temp"]),
        ],
    )
    pl.concat([base_sched, games_2015, extra_2025, games_2026]).write_parquet(sched_path)

    for dataset, prefix in (
        ("stats_team_week", "stats_team_week"),
        ("stats_player_week", "stats_player_week"),
        ("snap_counts", "snap_counts"),
    ):
        base = pl.read_parquet(lake.clean_file_path(dataset, f"{prefix}_2025.parquet"))
        write_clean(lake, dataset, f"{prefix}_2015.parquet", _clone_games_cross(base, 2015, weeks_2015))
        pl.concat([base, _clone_games_cross(base, 2025, weeks_2025_extra)]).write_parquet(
            lake.clean_file_path(dataset, f"{prefix}_2025.parquet")
        )
        write_clean(lake, dataset, f"{prefix}_2026.parquet", _to_2026(base))

    base_pbp = pl.read_parquet(lake.clean_file_path("pbp", "play_by_play_2025.parquet"))
    write_clean(
        lake,
        "pbp",
        "play_by_play_2015.parquet",
        _clone_games_cross(
            base_pbp, 2015, weeks_2015, gameday="2015-09-13", extra_exprs=[pl.lit(None, dtype=pl.Float64).alias("epa")]
        ),
    )
    pl.concat([base_pbp, _clone_games_cross(base_pbp, 2025, weeks_2025_extra, gameday="2025-09-14")]).write_parquet(
        lake.clean_file_path("pbp", "play_by_play_2025.parquet")
    )
    write_clean(
        lake,
        "pbp",
        "play_by_play_2026.parquet",
        _to_2026(
            base_pbp,
            extra_exprs=[
                pl.when(pl.col("game_id") == GAME_1)
                .then(pl.lit("2026-09-06"))
                .otherwise(pl.lit("2027-02-07"))
                .alias("game_date"),
                pl.when((pl.col("game_id") == GAME_1) & (pl.col("play_id") == 1.0))
                .then(pl.lit(None, dtype=pl.Float64))
                .otherwise(pl.col("epa"))
                .alias("epa"),
            ],
        ),
    )

    ftn_path = lake.clean_file_path("ftn_charting", "ftn_charting_2025.parquet")
    base_ftn = pl.read_parquet(ftn_path)
    pl.concat([base_ftn, _clone_games_cross(base_ftn, 2025, weeks_2025_extra)]).write_parquet(ftn_path)
    write_clean(lake, "ftn_charting", "ftn_charting_2026.parquet", _to_2026(base_ftn))

    rosters_path = lake.clean_file_path("weekly_rosters", "roster_weekly_2025.parquet")
    rosters_base = pl.read_parquet(rosters_path)
    oak_kc_rows = pl.DataFrame(
        [
            ("OAK", "00-LVQB", "LvQb00", "QB", "LV QB"),
            ("OAK", "00-LVRB", "LvRb00", "RB", "LV RB"),
            ("OAK", "00-LVWR", "LvWr00", "WR", "LV WR"),
            ("KC", "00-KCQB", "KcQb00", "QB", "KC QB"),
            ("KC", "00-KCRB", "KcRb00", "RB", "KC RB"),
            ("KC", "00-KCWR", "KcWr00", "WR", "KC WR"),
            *[(t, f"00-{t}OL{s}", f"{t}Ol0{s}", "OL", f"{t} OL {s}") for t in ("OAK", "KC") for s in range(1, 9)],
        ],
        schema=["team", "gsis_id", "pfr_id", "position", "full_name"],
        orient="row",
    ).with_columns(
        pl.lit(2025, dtype=rosters_base.schema["season"]).alias("season"),
        pl.lit("REG").alias("game_type"),
        pl.col("position").alias("depth_chart_position"),
        pl.lit(None, dtype=rosters_base.schema["espn_id"]).alias("espn_id"),
        pl.lit("ACT").alias("status"),
        pl.lit("A01").alias("status_description_abbr"),
        pl.lit(4, dtype=rosters_base.schema["jersey_number"]).alias("jersey_number"),
        pl.lit("S").alias("sleeper_id"),
        pl.lit("Y").alias("yahoo_id"),
    )
    oak_kc_expanded = oak_kc_rows.join(
        pl.DataFrame({"week": pl.Series([1, *weeks_2025_extra], dtype=rosters_base.schema["week"])}), how="cross"
    ).select(rosters_base.columns)
    sb_rows = (
        pl.DataFrame(
            [
                (tc, f"00-{sh}{pos}", f"{sh.title()}{pos.title()}00", pos, f"{sh} {pos}")
                for tc, sh in (("BUF", "BUF"), ("LAR", "LA"))
                for pos in ("QB", "RB", "WR")
            ]
            + [
                (tc, f"00-{tc}OL{s}", f"{tc}Ol0{s}", "OL", f"{tc} OL {s}") for tc in ("BUF", "LAR") for s in range(1, 9)
            ],
            schema=["team", "gsis_id", "pfr_id", "position", "full_name"],
            orient="row",
        )
        .with_columns(
            pl.lit(2025, dtype=rosters_base.schema["season"]).alias("season"),
            pl.lit(22, dtype=rosters_base.schema["week"]).alias("week"),
            pl.lit("SB").alias("game_type"),
            pl.col("position").alias("depth_chart_position"),
            pl.lit(None, dtype=rosters_base.schema["espn_id"]).alias("espn_id"),
            pl.lit("ACT").alias("status"),
            pl.lit("A01").alias("status_description_abbr"),
            pl.lit(4, dtype=rosters_base.schema["jersey_number"]).alias("jersey_number"),
            pl.lit("S").alias("sleeper_id"),
            pl.lit("Y").alias("yahoo_id"),
        )
        .select(rosters_base.columns)
    )
    full_rosters_2025 = pl.concat([rosters_base, oak_kc_expanded, sb_rows]).unique(
        subset=["season", "week", "game_type", "team", "gsis_id"], keep="first"
    )
    full_rosters_2025.write_parquet(rosters_path)
    write_clean(
        lake,
        "weekly_rosters",
        "roster_weekly_2026.parquet",
        full_rosters_2025.with_columns(pl.lit(2026, dtype=rosters_base.schema["season"]).alias("season")),
    )

    inj_2025 = pl.read_parquet(lake.clean_file_path("injuries", "injuries_2025.parquet"))
    write_clean(
        lake,
        "injuries",
        "injuries_2026.parquet",
        inj_2025.with_columns(
            pl.lit(2026, dtype=inj_2025.schema["season"]).alias("season"), pl.col("date_modified").dt.offset_by("1y")
        ),
    )

    dc_week_path = lake.clean_file_path("depth_charts_week", "depth_charts_2025.parquet")
    dc_week_base = pl.read_parquet(dc_week_path)
    dc_week_wk1 = dc_week_base.filter((pl.col("week") == 1) & (pl.col("club_code").is_in(["OAK", "KC"]))).drop("week")
    extra_dc_week = dc_week_wk1.join(
        pl.DataFrame({"week": pl.Series(weeks_2025_extra, dtype=dc_week_base.schema["week"])}), how="cross"
    ).select(dc_week_base.columns)
    pl.concat([dc_week_base, extra_dc_week]).write_parquet(dc_week_path)

    snap_2026 = pl.DataFrame(
        [
            (
                "2026-09-06T15:00:00Z",
                tc,
                qid if idx == 0 else "",
                "" if idx == 0 else str(9100 + idx),
                f"{tc} QB" if idx == 0 else lbl,
                grp[0],
                grp,
                pid_c,
                abb,
                abb,
                1,
                1,
            )
            for tc, qid in (("OAK", "00-LVQB"), ("KC", "00-KCQB"), ("BUF", "00-BUFQB"), ("LAR", "00-LAQB"))
            for idx, (lbl, grp, pid_c, abb) in enumerate(
                (
                    ("QB", "Offense", "10", "QB"),
                    ("RB1", "Offense", "11", "RB"),
                    ("WR1", "Offense", "12", "WR"),
                    ("TE1", "Offense", "13", "TE"),
                    ("K1", "Special Teams", "30", "PK"),
                    ("CB1", "Base 4-3 D", "40", "CB"),
                )
            )
        ],
        schema=words(
            "dt team gsis_id espn_id player_name pos_grp_id pos_grp pos_id pos_name pos_abb pos_slot pos_rank"
        ),
        orient="row",
    )
    _append_clean_rows(lake, "depth_charts_snapshot", "depth_charts_2025.parquet", snap_2026)

    for ngs_name in ("ngs_passing", "ngs_rushing", "ngs_receiving"):
        ngs_path = lake.clean_file_path(ngs_name, f"{ngs_name}.parquet")
        ngs_df = pl.read_parquet(ngs_path)
        ngs_2025_extra = _clone_games_cross(ngs_df, 2025, weeks_2025_extra)
        ngs_2026 = ngs_df.with_columns(pl.lit(2026, dtype=ngs_df.schema["season"]).alias("season"))
        pl.concat([ngs_df, ngs_2025_extra, ngs_2026]).write_parquet(ngs_path)

    for pfr_kind, extra_pids in (
        ("pass", ["LvQb00"]),
        ("rush", ["LvRb00", "KcRb00"]),
        ("rec", ["LvWr00", "KcWr00", "LvRb00"]),
        ("def", ["KcQb00", "KCOl01", "KCOl02", "KCOl03", "KCOl04"]),
    ):
        pfr_path = lake.clean_file_path(f"pfr_week_{pfr_kind}", f"advstats_week_{pfr_kind}_2025.parquet")
        base_pfr = pl.read_parquet(pfr_path)
        pfr_tmpl = base_pfr.filter(pl.col("game_id") == GAME_1).head(1).drop("game_id", "pfr_player_id")
        extra_pfr = (
            pl.DataFrame({"game_id": [f"2025_{w}_KC_OAK" for w in weeks_2025_extra]})
            .join(pl.DataFrame({"pfr_player_id": extra_pids}), how="cross")
            .join(pfr_tmpl, how="cross")
            .select(base_pfr.columns)
        )
        pl.concat([base_pfr, extra_pfr]).write_parquet(pfr_path)
        write_clean(lake, f"pfr_week_{pfr_kind}", f"advstats_week_{pfr_kind}_2026.parquet", _to_2026(base_pfr))

    build_silver_nfl_tables(lake)
    report = lake.load_layer_report("core")
    assert report is not None

    gp = report.table_profiles["game"]
    assert (gp.season_min, gp.season_max, gp.latest_season) == (2015, 2026, 2026)
    assert (gp.null_rates_latest_season["temp"], gp.null_rates_since_2016["temp"], gp.null_rates["temp"]) == (
        0.5,
        round(1 / 275, 6),
        round(257 / 531, 6),
    )

    pp = report.table_profiles["play"]
    assert (pp.season_min, pp.season_max, pp.latest_season) == (2015, 2026, 2026)
    assert (pp.null_rates_latest_season["epa"], pp.null_rates_since_2016["epa"]) == (
        round(1 / 6, 6),
        round(1 / (12 + 271 * 4), 6),
    )
    assert pp.null_rates["epa"] > pp.null_rates_since_2016["epa"] > 0.0

    ap = report.table_profiles["player_week_availability"]
    assert (ap.season_min, ap.latest_season) == (2025, 2026) and ap.null_rates == ap.null_rates_since_2016

    plp = report.table_profiles["player"]
    assert plp.latest_season is None and plp.null_rates_since_2016 == {} and plp.null_rates_latest_season == {}


@pytest.mark.slow
def test_quality_report_handles_pre_2016_lake_without_recent_rows(lake: LakeStore):
    populate_valid_clean_lake(lake)
    _move_the_valid_clean_lake_to(lake, 2015)
    build_silver_nfl_tables(lake)
    report = lake.load_layer_report("core")
    assert report is not None

    gp = report.table_profiles["game"]
    assert (gp.season_min, gp.season_max, gp.latest_season) == (2015, 2015, 2015)
    assert (
        gp.null_rates_since_2016 == {} and gp.null_rates_latest_season == gp.null_rates and gp.null_rates["temp"] == 0.5
    )
    for empty_table in ("player_week_availability", "game_depth_chart"):
        ep = report.table_profiles[empty_table]
        assert (ep.season_min, ep.season_max, ep.latest_season) == (None, None, None)
        assert ep.null_rates == {} and ep.null_rates_since_2016 == {} and ep.null_rates_latest_season == {}


@pytest.mark.slow
@pytest.mark.usefixtures("built_lake")
def test_legacy_quality_report_loads_without_era_fields(lake: LakeStore, run_cli):
    report_path = lake.manifest_dir / "quality_report.json"
    payload = json.loads(report_path.read_text(encoding="utf-8"))
    for profile in payload["table_profiles"].values():
        for k in ("null_rates_since_2016", "latest_season", "null_rates_latest_season"):
            profile.pop(k, None)
    report_path.write_text(json.dumps(payload), encoding="utf-8")

    loaded = lake.load_layer_report("core")
    assert loaded is not None and loaded.table_profiles["game"].latest_season is None
    assert (
        loaded.table_profiles["game"].null_rates_since_2016
        == {}
        == loaded.table_profiles["game"].null_rates_latest_season
    )
    assert run_cli(lake.root_dir, "status").exit_code == 0


@pytest.mark.slow
def test_a_game_listed_as_one_whose_box_scores_do_not_add_up_warns_once_they_do_and_publishes(lake: LakeStore):
    populate_valid_clean_lake(lake)
    listed_game = "2000_03_SD_KC"
    season, week, away_team, home_team = listed_game.split("_")
    _move_the_valid_clean_lake_to(lake, int(season))
    teams_map = {"OAK": home_team, "KC": away_team}
    for dataset_name, filename, changes in (
        (
            "schedules",
            "games.parquet",
            {"gameday": pl.lit(f"{season}-09-21"), "home_team": pl.lit(home_team), "away_team": pl.lit(away_team)},
        ),
        (
            "stats_team_week",
            f"stats_team_week_{season}.parquet",
            {
                "team": pl.col("team").replace_strict(teams_map),
                "opponent_team": pl.col("opponent_team").replace_strict(teams_map),
            },
        ),
    ):
        clean_path = lake.clean_file_path(dataset_name, filename)
        frame = pl.read_parquet(clean_path)
        listed = frame.filter(pl.col("game_id") == f"{season}_01_KC_OAK").with_columns(
            value.cast(frame.schema[name]).alias(name)
            for name, value in {"game_id": pl.lit(listed_game), "week": pl.lit(int(week)), **changes}.items()
        )
        pl.concat([frame, listed]).write_parquet(clean_path)

    summary = build_silver_nfl_tables(lake)
    assert summary.published is True
    assert {o.name: o for o in summary.check_report.warnings}[
        "core_box_scores_of_known_games_still_do_not_add_up"
    ].sample_rows == [(listed_game, int(season))]


@pytest.mark.slow
def test_the_quarterback_who_dropped_back_first_started_and_qb_names_come_from_player(lake: LakeStore):
    populate_valid_clean_lake(lake)
    players = pl.read_parquet(lake.clean_file_path("players", "players.parquet"))
    _append_clean_rows(
        lake,
        "players",
        "players.parquet",
        players.filter(pl.col("gsis_id") == "00-LVQB").with_columns(
            pl.lit("00-LVBAK").alias("gsis_id"),
            pl.lit("LV Backup").alias("display_name"),
            pl.lit("LvBak0").alias("pfr_id"),
            pl.lit(None, dtype=pl.String).alias("espn_id"),
        ),
    )
    rosters = pl.read_parquet(lake.clean_file_path("weekly_rosters", "roster_weekly_2025.parquet"))
    _append_clean_rows(
        lake,
        "weekly_rosters",
        "roster_weekly_2025.parquet",
        rosters.filter(pl.col("gsis_id") == "00-LVQB").with_columns(
            pl.lit("00-LVBAK").alias("gsis_id"),
            pl.lit("LV Backup").alias("full_name"),
            pl.lit("LvBak0").alias("pfr_id"),
        ),
    )
    spw = pl.read_parquet(lake.clean_file_path("stats_player_week", "stats_player_week_2025.parquet"))
    _append_clean_rows(
        lake,
        "stats_player_week",
        "stats_player_week_2025.parquet",
        spw.filter((pl.col("game_id") == GAME_1) & (pl.col("player_id") == "00-LVQB")).with_columns(
            pl.lit("00-LVBAK").alias("player_id"),
            pl.lit("LV Backup").alias("player_display_name"),
            pl.lit(0.0).alias("fantasy_points_ppr"),
            pl.lit(1, dtype=spw.schema["attempts"]).alias("attempts"),
            *[
                pl.lit(0, dtype=spw.schema[c]).alias(c)
                for c in ("completions", "passing_yards", "passing_tds", "passing_interceptions")
            ],
        ),
    )
    snaps = pl.read_parquet(lake.clean_file_path("snap_counts", "snap_counts_2025.parquet"))
    _append_clean_rows(
        lake,
        "snap_counts",
        "snap_counts_2025.parquet",
        snaps.filter(pl.col("pfr_player_id") == "LvQb00").with_columns(
            pl.lit("LvBak0").alias("pfr_player_id"),
            pl.lit("LvBak0").alias("player"),
            pl.lit(5, dtype=snaps.schema["offense_snaps"]).alias("offense_snaps"),
            pl.lit(0.08).alias("offense_pct"),
        ),
    )
    rewrite_clean(
        lake,
        "stats_team_week",
        "stats_team_week_2025.parquet",
        pl.when((pl.col("game_id") == GAME_1) & (pl.col("team") == "OAK"))
        .then(pl.col("attempts") + 1)
        .otherwise(pl.col("attempts"))
        .alias("attempts"),
    )
    pbp = pl.read_parquet(lake.clean_file_path("pbp", "play_by_play_2025.parquet"))
    _append_clean_rows(
        lake,
        "pbp",
        "play_by_play_2025.parquet",
        pbp.filter((pl.col("game_id") == GAME_1) & (pl.col("play_id") == 1.0)).with_columns(
            pl.lit(5.0).alias("play_id"),
            pl.lit(5.0).alias("order_sequence"),
            pl.lit("00-LVBAK").alias("passer_player_id"),
            pl.lit(0.0).alias("passing_yards"),
            pl.lit(0, dtype=pbp.schema["pass_touchdown"]).alias("pass_touchdown"),
        ),
    )
    write_ftn_charting_of_every_play(lake)
    rewrite_clean(
        lake,
        "schedules",
        "games.parquet",
        pl.when(pl.col("game_id") == GAME_1)
        .then(pl.lit("00-LVBAK"))
        .otherwise(pl.col("home_qb_id"))
        .alias("home_qb_id"),
        pl.when(pl.col("game_id") == GAME_1)
        .then(pl.lit("LV Backup"))
        .otherwise(pl.col("home_qb_name"))
        .alias("home_qb_name"),
        pl.when(pl.col("game_id") == GAME_1)
        .then(pl.lit("KC OldSpelling"))
        .otherwise(pl.col("away_qb_name"))
        .alias("away_qb_name"),
    )
    build_silver_nfl_tables(lake)

    g1 = pl.read_parquet(lake.core_dir / "game.parquet").filter(pl.col("game_id") == GAME_1).row(0, named=True)
    assert (g1["home_qb_id"], g1["home_qb_name"], g1["away_qb_id"], g1["away_qb_name"]) == (
        "00-LVQB",
        "LV QB",
        "00-KCQB",
        "KC QB",
    )


@pytest.mark.slow
def test_team_def_sacks_and_cut_roster_exclusion(lake: LakeStore):
    populate_valid_clean_lake(lake)
    stw_schema = pl.read_parquet(lake.clean_file_path("stats_team_week", "stats_team_week_2025.parquet")).schema
    rewrite_clean(
        lake,
        "stats_team_week",
        "stats_team_week_2025.parquet",
        pl.when((pl.col("game_id") == GAME_1) & (pl.col("team") == "OAK"))
        .then(pl.lit(2, dtype=stw_schema["def_sacks"]))
        .otherwise(pl.col("def_sacks"))
        .alias("def_sacks"),
        pl.when((pl.col("game_id") == GAME_1) & (pl.col("team") == "KC"))
        .then(pl.lit(3, dtype=stw_schema["sacks_suffered"]))
        .otherwise(pl.col("sacks_suffered"))
        .alias("sacks_suffered"),
    )
    pbp = pl.read_parquet(lake.clean_file_path("pbp", "play_by_play_2025.parquet"))
    sack_plays = pl.concat(
        [pbp.filter((pl.col("game_id") == GAME_1) & (pl.col("posteam") == "KC")).head(1)] * 3
    ).with_columns(
        pl.Series("play_id", [10.0, 11.0, 12.0]),
        pl.Series("order_sequence", [10.0, 11.0, 12.0]),
        pl.lit("pass").alias("play_type"),
        pl.lit(1.0).alias("sack"),
        *[pl.lit(0.0).alias(c) for c in ("passing_yards", "rushing_yards", "lateral_rushing_yards")],
        *[pl.lit(0, dtype=pbp.schema[c]).alias(c) for c in ("pass_touchdown", "rush_touchdown")],
    )
    _append_clean_rows(lake, "pbp", "play_by_play_2025.parquet", sack_plays)
    write_ftn_charting_of_every_play(lake)

    _give_a_linemans_pfr_id_to_a_namesake(lake, career_year=2025)
    rosters = pl.read_parquet(lake.clean_file_path("weekly_rosters", "roster_weekly_2025.parquet"))
    _append_clean_rows(
        lake,
        "weekly_rosters",
        "roster_weekly_2025.parquet",
        rosters.filter(pl.col("gsis_id") == "00-BUFQB").with_columns(
            pl.lit(1, dtype=rosters.schema["week"]).alias("week"),
            pl.lit("REG").alias("game_type"),
            pl.lit("00-NAMESAKE").alias("gsis_id"),
            pl.lit("Namesake Cut").alias("full_name"),
            pl.lit("KCOl01").alias("pfr_id"),
            pl.lit("OL").alias("position"),
            pl.lit("CUT").alias("status"),
        ),
    )
    build_silver_nfl_tables(lake)

    assert (
        pl.read_parquet(lake.core_dir / "team_game.parquet")
        .filter((pl.col("game_id") == GAME_1) & (pl.col("team") == "LV"))["team_def_sacks"]
        .item()
        == 3
    )
    assert pl.read_parquet(lake.core_dir / "player_game.parquet").filter(pl.col("gsis_id") == "00-NAMESAKE").is_empty()


@pytest.mark.slow
@pytest.mark.usefixtures("built_lake")
def test_checks_catch_empty_columns_and_team_sack_and_fumble_mismatches(lake: LakeStore):
    pg_path = lake.core_dir / "player_game.parquet"
    pg = pl.read_parquet(pg_path)
    pg.with_columns(
        pl.lit(None, dtype=pg.schema[c]).alias(c)
        for c in (
            "ngs_pass_aggressiveness",
            "ngs_pass_expected_completion_pct",
            "ngs_rush_pct_8_box",
            "ngs_rec_intended_air_yards_share",
        )
    ).write_parquet(pg_path)

    pwa_path = lake.core_dir / "player_week_availability.parquet"
    pwa = pl.read_parquet(pwa_path)
    pwa.with_columns(
        pl.lit(2024, dtype=pwa.schema["season"]).alias("season"),
        pl.when(pl.col("gsis_id") == "00-LVQB")
        .then(pl.col("injury_report_modified_utc"))
        .alias("injury_report_modified_utc"),
    ).write_parquet(pwa_path)
    for injuries_path in sorted((lake.clean_dir / "injuries").glob("*.parquet")):
        pl.read_parquet(injuries_path).drop("date_modified").write_parquet(injuries_path)

    tg_path = lake.core_dir / "team_game.parquet"
    tg = pl.read_parquet(tg_path)
    tg.with_columns(
        pl.when((pl.col("game_id") == GAME_1) & (pl.col("team") == "LV"))
        .then(pl.lit(2, dtype=tg.schema["team_def_sacks"]))
        .otherwise(pl.col("team_def_sacks"))
        .alias("team_def_sacks"),
        pl.when((pl.col("game_id") == GAME_1) & (pl.col("team") == "KC"))
        .then(pl.lit(1, dtype=tg.schema["fumble_recovery_tds"]))
        .otherwise(pl.col("fumble_recovery_tds"))
        .alias("fumble_recovery_tds"),
    ).write_parquet(tg_path)

    connection = duckdb.connect(":memory:")
    try:
        checks = build_core_validation_checks(
            lake.core_dir, lake.clean_dir, lake.set_aside_dir, CORE_TABLE_KEYS, connection=connection
        )
        report = run_checks(connection, checks)
    finally:
        connection.close()

    outcomes = {o.name: o for o in report.outcomes}
    for check_name in (
        "core_ngs_percentages_from_0_to_1",
        "core_injury_report_times_in_the_afternoon",
        "core_team_def_sacks_matches_play",
        "core_fumble_recovery_tds_add_up_to_upstream",
    ):
        assert outcomes[check_name].failure_count == 1


@pytest.mark.slow
def test_features_ignores_dfs_game_line_and_clears_legacy_extra_inputs(
    league_build: LeagueBuild, tmp_path: Path, run_cli
):
    build = league_build.copy_to(tmp_path)
    lake = build.lake
    assert lake.load_layer_state("features").extra_inputs == {}
    assert not (lake.root_dir / "_cache" / "gold_features").exists()

    feat_state_path = lake.manifest_dir / "features_state.json"
    legacy_payload = json.loads(feat_state_path.read_text(encoding="utf-8"))
    legacy_payload.pop("extra_inputs", None)
    feat_state_path.write_text(json.dumps(legacy_payload), encoding="utf-8")
    loaded_legacy_features = lake.load_layer_state("features")
    assert loaded_legacy_features is not None and loaded_legacy_features.extra_inputs == {}
    assert layer.layer_needs_rebuild(lake, FEATURES_LAYER_SPEC) is None and verify_feature_tables(lake) == (2, [])

    legacy_proj = ProjectionsState.model_validate_json(
        json.dumps(
            {
                "run_id": "proj_legacy",
                "built_at": "2026-01-01T00:00:00Z",
                "features_run_id": loaded_legacy_features.run_id,
                "features_inputs": {},
                "draftkings_sha256": loaded_legacy_features.draftkings_sha256,
                "model_id": "m",
                "projection_run_id": "p",
                "tables": {},
            }
        )
    )
    assert legacy_proj.extra_inputs == {}

    sample = pl.read_parquet(lake.gold_features_dir / "team_game_features.parquet").row(0, named=True)
    dfs_line_path = lake.silver_dfs_dir / "dfs_game_line.parquet"
    dfs_line_path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {
            "game_id": [sample["game_id"]],
            "captured_at_utc": [datetime(2020, 1, 1, 12, 0, tzinfo=UTC)],
            "line_kind": ["opening"],
        }
    ).write_parquet(dfs_line_path)

    assert layer.layer_needs_rebuild(lake, FEATURES_LAYER_SPEC) is None
    assert verify_feature_tables(lake) == (2, [])
    lake.save_layer_state(
        "dfs_silver",
        DfsSilverState(
            run_id="dfs_probe",
            built_at="2020-01-01T12:00:00Z",
            bronze_stat_api_inputs={},
            silver_nfl_inputs={},
            tables={
                "dfs_game_line": CoreTableRecord(
                    rows=1,
                    files={"silver/dfs/dfs_game_line.parquet": compute_file_sha256(dfs_line_path)},
                )
            },
        ),
    )
    assert create_snapshot(lake, name="ignores_dfs_game_line").snapshot_id == "ignores_dfs_game_line"

    lake.save_layer_state("features", lake.load_layer_state("features").model_copy(update={"code_sha256": "0" * 64}))
    status = run_cli(lake.root_dir, "status", *build.catalog_option)
    assert status.exit_code == 0
    feat_lines = [line for line in status.stdout.splitlines() if "gold/features" in line]
    assert not any("dfs_game_line" in line for line in feat_lines)

    assert build_feature_tables(lake).published
    assert not (lake.root_dir / "_cache" / "gold_features").exists()
    rebuilt_state = lake.load_layer_state("features")
    assert rebuilt_state is not None
    assert rebuilt_state.extra_inputs == {}
    assert layer.layer_needs_rebuild(lake, FEATURES_LAYER_SPEC) is None and verify_feature_tables(lake) == (2, [])

    dfs_line_path.unlink()
    assert layer.layer_needs_rebuild(lake, FEATURES_LAYER_SPEC) is None and verify_feature_tables(lake) == (2, [])


def _play_inodes(lake: LakeStore, seasons: tuple[int, ...] = (2015, 2016, 2025)) -> dict[int, int]:
    return {season: os.stat(lake.core_dir / "play" / f"play_{season}.parquet").st_ino for season in seasons}


def _play_checksums(lake: LakeStore, seasons: tuple[int, ...] = (2015, 2016, 2025)) -> dict[int, str]:
    return {season: compute_file_sha256(lake.core_dir / "play" / f"play_{season}.parquet") for season in seasons}


def _full_rebuild_play_checksums(clean_dir: Path, full_root: Path) -> dict[int, str]:
    full_lake = LakeStore(full_root)
    shutil.copytree(clean_dir, full_lake.clean_dir)
    assert build_silver_nfl_tables(full_lake).published
    return _play_checksums(full_lake)


@pytest.mark.slow
def test_play_tables_reuse_unchanged_seasons_and_rebuild_only_affected_seasons(
    league_build: LeagueBuild, tmp_path: Path
):
    lake = league_build.copy_to(tmp_path / "inc").lake
    initial_inodes = _play_inodes(lake)

    rewrite_clean(
        lake,
        "schedules",
        "games.parquet",
        pl.when(pl.col("season") == 2025)
        .then(pl.lit("Alternate Referee"))
        .otherwise(pl.col("referee"))
        .alias("referee"),
    )
    dry_summary = build_silver_nfl_tables(lake, dry_run=True)
    assert dry_summary.table_changes
    assert _play_inodes(lake) == initial_inodes
    assert build_silver_nfl_tables(lake).published
    assert _play_inodes(lake) == initial_inodes

    rewrite_clean(
        lake,
        "pbp",
        "play_by_play_2025.parquet",
        pl.when((pl.col("posteam") == "DET") & (pl.col("play_id") == 1.0))
        .then(pl.lit("Indoors Temp: 70° F, Wind: Calm 0 mph"))
        .otherwise(pl.col("weather"))
        .alias("weather"),
    )
    assert build_silver_nfl_tables(lake).published
    after_pbp_inodes = _play_inodes(lake)
    assert (after_pbp_inodes[2015], after_pbp_inodes[2016]) == (initial_inodes[2015], initial_inodes[2016])
    assert after_pbp_inodes[2025] != initial_inodes[2025]
    assert _play_checksums(lake) == _full_rebuild_play_checksums(lake.clean_dir, tmp_path / "full_pbp")

    rewrite_clean(
        lake,
        "ftn_charting",
        "ftn_charting_2025.parquet",
        pl.lit("R").alias("starting_hash"),
    )
    assert build_silver_nfl_tables(lake).published
    after_ftn_inodes = _play_inodes(lake)
    assert (after_ftn_inodes[2015], after_ftn_inodes[2016]) == (after_pbp_inodes[2015], after_pbp_inodes[2016])
    assert after_ftn_inodes[2025] != after_pbp_inodes[2025]
    assert _play_checksums(lake) == _full_rebuild_play_checksums(lake.clean_dir, tmp_path / "full_ftn")

    state = lake.load_layer_state("core")
    assert state is not None
    lake.save_layer_state("core", state.model_copy(update={"code_sha256": "0" * 64}))
    assert build_silver_nfl_tables(lake).published
    after_code_inodes = _play_inodes(lake)
    assert all(after_code_inodes[s] != after_ftn_inodes[s] for s in (2015, 2016, 2025))
    assert _play_checksums(lake) == _full_rebuild_play_checksums(lake.clean_dir, tmp_path / "full_code")

    (lake.core_dir / "play" / "play_2015.parquet").write_bytes(b"corrupted")
    assert build_silver_nfl_tables(lake).published
    after_repair_inodes = _play_inodes(lake)
    assert (after_repair_inodes[2016], after_repair_inodes[2025]) == (after_code_inodes[2016], after_code_inodes[2025])
    assert after_repair_inodes[2015] != after_code_inodes[2015]
    assert _play_checksums(lake) == _full_rebuild_play_checksums(lake.clean_dir, tmp_path / "full_repair")


@pytest.mark.slow
@pytest.mark.parametrize(
    ("column", "expr"),
    [
        (
            "stadium",
            pl.when((pl.col("season") == 2025) & (pl.col("home_team") == "BAL"))
            .then(pl.lit("Updated BAL Stadium"))
            .otherwise(pl.col("stadium")),
        ),
        (
            "stadium_id",
            pl.when((pl.col("season") == 2025) & (pl.col("home_team") == "BAL"))
            .then(pl.lit("BAL99"))
            .otherwise(pl.col("stadium_id")),
        ),
        (
            "roof",
            pl.when((pl.col("season") == 2025) & (pl.col("home_team") == "ARI") & (pl.col("week") >= 3))
            .then(pl.lit("dome"))
            .otherwise(pl.col("roof")),
        ),
        (
            "surface",
            pl.when((pl.col("season") == 2025) & (pl.col("home_team") == "BAL"))
            .then(pl.lit("a_turf"))
            .otherwise(pl.col("surface")),
        ),
        (
            "temp",
            pl.when((pl.col("season") == 2025) & (pl.col("home_team") == "BAL"))
            .then(pl.lit(72))
            .otherwise(pl.col("temp")),
        ),
        (
            "wind",
            pl.when((pl.col("season") == 2025) & (pl.col("home_team") == "BAL"))
            .then(pl.lit(12))
            .otherwise(pl.col("wind")),
        ),
    ],
    ids=["stadium", "stadium_id", "roof", "surface", "temp", "wind"],
)
def test_play_tables_rebuild_affected_season_on_each_game_venue_weather_column(
    league_build: LeagueBuild, tmp_path: Path, column: str, expr: pl.Expr
):
    lake = league_build.copy_to(tmp_path / "inc").lake
    before_inodes = _play_inodes(lake)
    rewrite_clean(lake, "schedules", "games.parquet", expr.alias(column))

    assert build_silver_nfl_tables(lake).published
    after_inodes = _play_inodes(lake)
    assert (after_inodes[2015], after_inodes[2016]) == (before_inodes[2015], before_inodes[2016])
    assert after_inodes[2025] != before_inodes[2025]
    assert _play_checksums(lake) == _full_rebuild_play_checksums(lake.clean_dir, tmp_path / "full")


@pytest.mark.slow
def test_play_tables_parallel_rebuild_matches_sequential_bit_for_bit(league_build: LeagueBuild, tmp_path: Path):
    lake_seq = LakeStore(tmp_path / "seq")
    lake_par = LakeStore(tmp_path / "par")
    shutil.copytree(league_build.lake.clean_dir, lake_seq.clean_dir)
    shutil.copytree(league_build.lake.clean_dir, lake_par.clean_dir)

    with use_execution_budget(ExecutionBudget(max_threads=1, duckdb_threads=1), inherit=False):
        assert build_silver_nfl_tables(lake_seq).published
    with use_execution_budget(ExecutionBudget(max_threads=3, duckdb_threads=1), inherit=False):
        assert build_silver_nfl_tables(lake_par).published

    assert _play_checksums(lake_par) == _play_checksums(lake_seq)


@pytest.mark.slow
def test_silver_availability_filters_post_kickoff_inactives_nulls_late_injuries_and_tracks_intake_hashes(
    lake: LakeStore,
) -> None:
    populate_valid_clean_lake(lake, cast_int32=True, include_player_status=True)
    injuries_path = lake.clean_file_path("injuries", "injuries_2025.parquet")
    inj_df = pl.read_parquet(injuries_path).with_columns(
        pl.when(pl.col("gsis_id") == "00-INJONLY")
        .then(pl.lit("Out"))
        .otherwise(pl.col("report_status"))
        .alias("report_status"),
        pl.when(pl.col("gsis_id") == "00-INJONLY")
        .then(pl.lit("Did Not Participate In Practice"))
        .otherwise(pl.col("practice_status"))
        .alias("practice_status"),
        pl.when(pl.col("gsis_id") == "00-INJONLY")
        .then(pl.lit(datetime(2025, 9, 7, 17, 30, tzinfo=UTC)))
        .otherwise(pl.col("date_modified"))
        .alias("date_modified"),
    )
    inj_df.write_parquet(injuries_path)

    inactives_dir = lake.bronze_dir / "intake" / "gameday_inactives" / "season=2025" / "week=01"
    pre_df = pl.DataFrame(
        [
            {
                "game_id": GAME_1,
                "season": 2025,
                "week": 1,
                "team": "LV",
                "player_name": "LV QB",
                "gsis_id": "00-LVQB",
                "espn_id": "1001",
                "game_status": "ACTIVE",
                "published_at_utc": datetime(2025, 9, 7, 15, 25, tzinfo=UTC),
                "captured_at_utc": datetime(2025, 9, 7, 15, 30, tzinfo=UTC),
            }
        ],
        schema=GAMEDAY_INACTIVES_SCHEMA,
    )
    post_df = pl.DataFrame(
        [
            {
                "game_id": GAME_1,
                "season": 2025,
                "week": 1,
                "team": "LV",
                "player_name": "LV QB",
                "gsis_id": "00-LVQB",
                "espn_id": "1001",
                "game_status": "INACTIVE",
                "published_at_utc": datetime(2025, 9, 7, 15, 25, tzinfo=UTC),
                "captured_at_utc": datetime(2025, 9, 7, 17, 5, tzinfo=UTC),
            }
        ],
        schema=GAMEDAY_INACTIVES_SCHEMA,
    )
    write_parquet_atomic(pre_df, inactives_dir / "inactives_20250907T153000Z.parquet")
    write_parquet_atomic(post_df, inactives_dir / "inactives_20250907T170500Z.parquet")

    first = build_silver_nfl_tables(lake)
    assert first.published and first.check_report.passed

    pwa = pl.read_parquet(lake.silver_nfl_dir / "player_week_availability.parquet")
    lv_qb = pwa.filter((pl.col("season") == 2025) & (pl.col("week") == 1) & (pl.col("gsis_id") == "00-LVQB"))
    assert lv_qb["gameday_status"].item() == "ACTIVE"
    assert lv_qb["gameday_status_captured_utc"].item() == datetime(2025, 9, 7, 15, 30, tzinfo=UTC)

    inj_only = pwa.filter((pl.col("season") == 2025) & (pl.col("week") == 1) & (pl.col("gsis_id") == "00-INJONLY"))
    assert inj_only["report_status"].item() is None
    assert inj_only["practice_status"].item() is None
    assert inj_only["injury_report_modified_utc"].item() == datetime(2025, 9, 7, 17, 30, tzinfo=UTC)

    checked, problems = verify_silver_nfl_tables(lake)
    assert checked == 9 and problems == []
    core_state = lake.load_layer_state("core")
    assert core_state is not None
    assert lake.relative_posix_path(inactives_dir / "inactives_20250907T153000Z.parquet") in core_state.clean_inputs
    assert list_changed_clean_inputs(lake, core_state) == []

    later_pre = pre_df.with_columns(
        pl.lit("INACTIVE").alias("game_status"),
        pl.lit(datetime(2025, 9, 7, 16, 0, tzinfo=UTC)).alias("captured_at_utc"),
    )
    write_parquet_atomic(later_pre, inactives_dir / "inactives_20250907T160000Z.parquet")
    assert list_changed_clean_inputs(lake, core_state)
    _, stale_problems = verify_silver_nfl_tables(lake)
    assert stale_problems
    third = build_silver_nfl_tables(lake)
    assert third.published and third.check_report.passed
    assert verify_silver_nfl_tables(lake)[1] == []
    pwa_after = pl.read_parquet(lake.silver_nfl_dir / "player_week_availability.parquet")
    assert (
        pwa_after.filter((pl.col("season") == 2025) & (pl.col("week") == 1) & (pl.col("gsis_id") == "00-LVQB"))[
            "gameday_status"
        ].item()
        == "INACTIVE"
    )


@pytest.mark.slow
def test_silver_clamps_ftn_outliers_disambiguates_depth_espn_and_separates_return_tds(lake: LakeStore) -> None:
    populate_valid_clean_lake(lake, cast_int32=True, include_player_status=True)

    players_path = lake.clean_file_path("players", "players.parquet")
    base_players = pl.read_parquet(players_path)
    extra_players = pl.DataFrame(
        [
            {
                **base_players.row(0, named=True),
                "gsis_id": "00-0031557",
                "display_name": "Jordan Phillips",
                "position": "DT",
                "latest_team": "BUF",
                "draft_team": "MIA",
                "pfr_id": "PhilJo01",
                "espn_id": "2577466",
            },
            {
                **base_players.row(0, named=True),
                "gsis_id": "00-0040175",
                "display_name": "Jordan Phillips",
                "position": "DT",
                "latest_team": "MIA",
                "draft_team": "MIA",
                "pfr_id": "PhilJo02",
                "espn_id": "4837188",
            },
        ],
        schema=base_players.schema,
    )
    pl.concat([base_players, extra_players]).write_parquet(players_path)

    dc_path = lake.clean_file_path("depth_charts_snapshot", "depth_charts_2025.parquet")
    base_dc = pl.read_parquet(dc_path)
    sample_dc = base_dc.head(1).row(0, named=True)
    extra_dc = pl.DataFrame(
        [
            {
                **sample_dc,
                "team": "MIA",
                "player_name": "Jordan Phillips",
                "gsis_id": None,
                "espn_id": "2577466",
                "pos_rank": 9,
            },
            {
                **sample_dc,
                "team": "MIA",
                "player_name": "Jordan Phillips",
                "gsis_id": None,
                "espn_id": "4837188",
                "pos_rank": 10,
            },
        ],
        schema=base_dc.schema,
    )
    pl.concat([base_dc, extra_dc]).write_parquet(dc_path)

    pbp_path = lake.clean_file_path("pbp", "play_by_play_2025.parquet")
    pbp_df = pl.read_parquet(pbp_path).with_columns(
        pl.lit(0).alias("return_touchdown"),
        pl.lit(None, dtype=pl.String).alias("return_team"),
    )
    return_play = pbp_df.filter((pl.col("game_id") == GAME_1) & (pl.col("play_id") == 3.0)).with_columns(
        pl.lit("kickoff").alias("play_type"),
        pl.lit(1).alias("return_touchdown"),
        pl.lit("OAK").alias("td_team"),
        pl.lit("OAK").alias("return_team"),
        pl.lit("00-LVWR").alias("td_player_id"),
        pl.lit(20.0).alias("total_home_score"),
        pl.lit(0.0).alias("total_away_score"),
    )
    non_return_st = pbp_df.filter((pl.col("game_id") == GAME_1) & (pl.col("play_id") == 3.0)).with_columns(
        pl.lit(5.0).alias("play_id"),
        pl.lit(5.0).alias("order_sequence"),
        pl.lit("punt").alias("play_type"),
        pl.lit(0).alias("return_touchdown"),
        pl.lit("KC").alias("td_team"),
        pl.lit("OAK").alias("return_team"),
        pl.lit("00-KCWR").alias("td_player_id"),
        pl.lit(20.0).alias("total_home_score"),
        pl.lit(27.0).alias("total_away_score"),
    )
    pl.concat(
        [pbp_df.filter(~((pl.col("game_id") == GAME_1) & (pl.col("play_id") == 3.0))), return_play, non_return_st]
    ).write_parquet(pbp_path)

    write_ftn_charting_of_every_play(lake)
    ftn_path = lake.clean_file_path("ftn_charting", "ftn_charting_2025.parquet")
    ftn_df = pl.read_parquet(ftn_path).with_columns(
        pl.when(pl.col("nflverse_play_id") == 1.0)
        .then(pl.lit(9))
        .otherwise(pl.col("n_offense_backfield"))
        .alias("n_offense_backfield"),
        pl.when(pl.col("nflverse_play_id") == 1.0)
        .then(pl.lit(12))
        .otherwise(pl.col("n_defense_box"))
        .alias("n_defense_box"),
        pl.when(pl.col("nflverse_play_id") == 1.0).then(pl.lit(63)).otherwise(pl.col("n_blitzers")).alias("n_blitzers"),
        pl.when(pl.col("nflverse_play_id") == 1.0)
        .then(pl.lit(67))
        .otherwise(pl.col("n_pass_rushers"))
        .alias("n_pass_rushers"),
    )
    ftn_df.write_parquet(ftn_path)

    spw_path = lake.clean_file_path("stats_player_week", "stats_player_week_2025.parquet")
    spw_df = pl.read_parquet(spw_path).with_columns(
        pl.when(pl.col("player_id").is_in(["00-LVWR", "00-KCWR"]))
        .then(pl.lit(1))
        .otherwise(pl.col("special_teams_tds"))
        .alias("special_teams_tds"),
        pl.when(pl.col("player_id").is_in(["00-LVWR", "00-KCWR"]))
        .then(pl.col("fantasy_points_ppr") + 6.0)
        .otherwise(pl.col("fantasy_points_ppr"))
        .alias("fantasy_points_ppr"),
    )
    spw_df.write_parquet(spw_path)

    stw_path = lake.clean_file_path("stats_team_week", "stats_team_week_2025.parquet")
    stw_df = pl.read_parquet(stw_path).with_columns(
        pl.when(pl.col("game_id") == GAME_1)
        .then(pl.lit(1))
        .otherwise(pl.col("special_teams_tds"))
        .alias("special_teams_tds"),
    )
    stw_df.write_parquet(stw_path)

    sched_path = lake.clean_file_path("schedules", "games.parquet")
    sched_df = pl.read_parquet(sched_path).with_columns(
        pl.when(pl.col("game_id") == GAME_1)
        .then(pl.col("home_score") + 6)
        .otherwise(pl.col("home_score"))
        .alias("home_score"),
        pl.when(pl.col("game_id") == GAME_1)
        .then(pl.col("away_score") + 6)
        .otherwise(pl.col("away_score"))
        .alias("away_score"),
    )
    sched_df.write_parquet(sched_path)

    built = build_silver_nfl_tables(lake)
    assert built.published and built.check_report.passed

    play_df = pl.read_parquet(lake.silver_nfl_dir / "play" / "play_2025.parquet")
    clamped = play_df.filter((pl.col("game_id") == GAME_1) & (pl.col("play_id") == 1.0)).row(0, named=True)
    assert clamped["ftn_n_offense_backfield"] is None
    assert clamped["ftn_n_defense_box"] is None
    assert clamped["ftn_n_blitzers"] is None
    assert clamped["ftn_n_pass_rushers"] is None

    dc_out = pl.read_parquet(lake.silver_nfl_dir / "depth_chart_snapshot.parquet")
    jp = {
        r["espn_id"]: r["gsis_id"]
        for r in dc_out.filter(pl.col("espn_id").is_in(["2577466", "4837188"])).iter_rows(named=True)
    }
    assert jp == {"2577466": "00-0031557", "4837188": "00-0040175"}

    pg_out = pl.read_parquet(lake.silver_nfl_dir / "player_game.parquet")
    lv_wr = pg_out.filter((pl.col("game_id") == GAME_1) & (pl.col("gsis_id") == "00-LVWR")).row(0, named=True)
    kc_wr = pg_out.filter((pl.col("game_id") == GAME_1) & (pl.col("gsis_id") == "00-KCWR")).row(0, named=True)
    assert lv_wr["special_teams_tds"] == 1 and lv_wr["return_tds"] == 1
    assert kc_wr["special_teams_tds"] == 1 and kc_wr["return_tds"] == 0
