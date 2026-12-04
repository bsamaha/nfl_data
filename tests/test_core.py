"""Core tables: what build-core publishes, what blocks it, and what verify reports. No network."""

from __future__ import annotations

import json
import os
import re
import shutil
import socket
import subprocess
import sys
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import duckdb
import polars as pl
import pytest
import yaml
from conftest import LeagueBuild, filler, words, write_clean

from nfl_lake.cli import EXIT_DEFERRED
from nfl_lake.platform.changes import TableChange, format_table_change
from nfl_lake.platform.store import (
    LakeLocked,
    LakeStore,
    compute_file_sha256,
    hash_core_code,
    recover_interrupted_core_publish,
)
from nfl_lake.silver.nfl.checks import build_core_validation_checks, run_checks
from nfl_lake.silver.nfl.core import (
    CORE_TABLE_KEYS,
    CORE_TABLE_NAMES,
    CORE_TABLE_SPECS,
    BuildSummary,
    CoreBuildDeferred,
    CoreBuildFailed,
    build_core_tables,
    core_needs_rebuild,
    core_was_built_by_this_code,
    verify_core_tables,
)

GAME_1 = "2025_01_KC_OAK"
GAME_2 = "2025_22_LAR_BUF"


def _populate_valid_clean_lake(lake: LakeStore) -> None:
    """Create a small 2025 clean lake that passes every check.

    - Game 1 (`2025_01_KC_OAK`): EDT kickoff (`13:00` -> `17:00Z`), `OAK -> LV`, a lateral rushing play, and a play
      with a blank `posteam`.
    - Game 2 (`2025_22_LAR_BUF`): Super Bowl EST kickoff (`18:30` -> `23:30Z`), `LAR -> LA`, Next Gen Stats rows in
      Super Bowl week 23 (schedule week 22), a `week = 0` season-total row that must not join, and snap counts
      that list every player under the other team, as upstream does for three real Super Bowls.
    - Each team has a QB, RB and WR with stat lines, and 8 linemen who appear only in snap_counts.
    """
    write_clean(
        lake,
        "schedules",
        "games.parquet",
        pl.DataFrame(
            {
                "game_id": [GAME_1, GAME_2],
                "season": [2025, 2025],
                "game_type": ["REG", "SB"],
                "week": [1, 22],
                "gameday": ["2025-09-07", "2026-02-08"],
                "gametime": ["13:00", "18:30"],
                "home_team": ["OAK", "BUF"],
                "away_team": ["KC", "LAR"],
                "home_score": [14, 17],
                "away_score": [21, 10],
                "spread_line": [-3.5, 2.5],
                "location": ["Home", "Neutral"],
                "home_qb_id": ["00-LVQB", "00-BUFQB"],
                "away_qb_id": ["00-KCQB", "00-LAQB"],
                "home_qb_name": ["LV QB", "BUF QB"],
                "away_qb_name": ["KC QB", "LA QB"],
                "home_rest": [7, 7],
                "away_rest": [7, 7],
                "total_line": [45.5, 41.5],
                "home_moneyline": [140, -150],
                "away_moneyline": [-160, 130],
                **filler(
                    "weekday roof surface home_coach away_coach referee stadium_id stadium old_game_id pfr espn",
                    "x",
                    2,
                ),
                **filler(
                    "result total overtime div_game home_spread_odds away_spread_odds over_odds under_odds temp wind",
                    0,
                    2,
                ),
            }
        ),
    )

    write_clean(
        lake,
        "stats_team_week",
        "stats_team_week_2025.parquet",
        pl.DataFrame(
            {
                "game_id": [GAME_1, GAME_1, GAME_2, GAME_2],
                "team": ["OAK", "KC", "BUF", "LAR"],
                "opponent_team": ["KC", "OAK", "LAR", "BUF"],
                "season": [2025, 2025, 2025, 2025],
                "week": [1, 1, 22, 22],
                "season_type": ["REG", "REG", "POST", "POST"],
                "completions": [20, 24, 22, 18],
                "attempts": [30, 32, 30, 28],
                "passing_yards": [210, 280, 240, 195],
                "passing_tds": [1, 2, 1, 1],
                "passing_interceptions": [1, 0, 0, 1],
                "carries": [22, 25, 26, 20],
                "rushing_yards": [105, 120, 115, 88],
                "rushing_tds": [1, 1, 1, 0],
                "receptions": [20, 24, 22, 18],
                "targets": [28, 30, 29, 26],
                "receiving_yards": [210, 280, 240, 195],
                "receiving_tds": [1, 2, 1, 1],
                "fg_made": [0, 0, 1, 1],
                "pat_made": [2, 3, 2, 1],
                **filler(
                    """fg_att pat_att def_tds special_teams_tds fumble_recovery_tds fumble_recovery_opp
                    rushing_2pt_conversions receiving_2pt_conversions def_2pt_made def_safeties def_sacks
                    sacks_suffered def_interceptions def_punt_blocks def_pat_blocks def_fg_blocks""",
                    0,
                    4,
                ),
            }
        ),
    )

    player_rows = [
        (GAME_1, "00-LVQB", 2025, 1, "REG", "OAK", "KC", 20, 30, 210, 1, 1, 0, 0, 0, 0, 0, 0, 0),
        (GAME_1, "00-LVRB", 2025, 1, "REG", "OAK", "KC", 0, 0, 0, 0, 0, 22, 105, 1, 0, 0, 0, 0),
        (GAME_1, "00-LVWR", 2025, 1, "REG", "OAK", "KC", 0, 0, 0, 0, 0, 0, 0, 0, 20, 28, 210, 1),
        (GAME_1, "00-KCQB", 2025, 1, "REG", "KC", "OAK", 24, 32, 280, 2, 0, 0, 0, 0, 0, 0, 0, 0),
        (GAME_1, "00-KCRB", 2025, 1, "REG", "KC", "OAK", 0, 0, 0, 0, 0, 25, 120, 1, 0, 0, 0, 0),
        (GAME_1, "00-KCWR", 2025, 1, "REG", "KC", "OAK", 0, 0, 0, 0, 0, 0, 0, 0, 24, 30, 280, 2),
        (GAME_2, "00-BUFQB", 2025, 22, "POST", "BUF", "LAR", 22, 30, 240, 1, 0, 0, 0, 0, 0, 0, 0, 0),
        (GAME_2, "00-BUFRB", 2025, 22, "POST", "BUF", "LAR", 0, 0, 0, 0, 0, 26, 115, 1, 0, 0, 0, 0),
        (GAME_2, "00-BUFWR", 2025, 22, "POST", "BUF", "LAR", 0, 0, 0, 0, 0, 0, 0, 0, 22, 29, 240, 1),
        (GAME_2, "00-LAQB", 2025, 22, "POST", "LAR", "BUF", 18, 28, 195, 1, 1, 0, 0, 0, 0, 0, 0, 0),
        (GAME_2, "00-LARB", 2025, 22, "POST", "LAR", "BUF", 0, 0, 0, 0, 0, 20, 88, 0, 0, 0, 0, 0),
        (GAME_2, "00-LAWR", 2025, 22, "POST", "LAR", "BUF", 0, 0, 0, 0, 0, 0, 0, 0, 18, 26, 195, 1),
    ]
    full_name_by_stat_player = {
        player_id: f"{player_id[3:-2]} {player_id[-2:]}" for player_id in {row[1] for row in player_rows}
    }
    write_clean(
        lake,
        "stats_player_week",
        "stats_player_week_2025.parquet",
        pl.DataFrame(
            player_rows,
            schema=words(
                """game_id player_id season week season_type team opponent_team completions attempts passing_yards
                passing_tds passing_interceptions carries rushing_yards rushing_tds receptions targets receiving_yards
                receiving_tds"""
            ),
            orient="row",
        )
        .with_columns(
            pl.col("player_id").str.slice(-2).alias("position"),
            pl.col("player_id").replace_strict(full_name_by_stat_player).alias("player_display_name"),
            *[pl.lit(0.0).alias(column_name) for column_name in words("target_share air_yards_share wopr")],
            *[
                pl.lit(0).alias(column_name)
                for column_name in words(
                    """fg_made fg_att pat_made pat_att passing_2pt_conversions rushing_2pt_conversions
                    receiving_2pt_conversions rushing_fumbles_lost sack_fumbles_lost receiving_fumbles_lost
                    fumbles_lost_total fumble_recovery_tds special_teams_tds sack_yards_lost def_sack_yards
                    fg_made_0_19 fg_made_20_29 fg_made_30_39 fg_made_40_49 fg_made_50_59 fg_made_60_"""
                )
            ],
        )
        .with_columns(
            (
                0.04 * pl.col("passing_yards")
                + 4.0 * pl.col("passing_tds")
                - 2.0 * pl.col("passing_interceptions")
                + 0.1 * pl.col("rushing_yards")
                + 6.0 * pl.col("rushing_tds")
                + 0.1 * pl.col("receiving_yards")
                + 6.0 * pl.col("receiving_tds")
                + pl.col("receptions")
            ).alias("fantasy_points_ppr")
        ),
    )

    player_specs = [
        ("00-LVQB", "LV QB", "QB", "OAK", "OAK", "LvQb00", "1001"),
        ("00-LVRB", "LV RB", "RB", "OAK", "OAK", "LvRb00", "1002"),
        ("00-LVWR", "LV WR", "WR", "OAK", "OAK", "LvWr00", "1003"),
        ("00-KCQB", "KC QB", "QB", "KC", "KC", "KcQb00", "2001"),
        ("00-KCRB", "KC RB", "RB", "KC", "KC", "KcRb00", "2002"),
        ("00-KCWR", "KC WR", "WR", "KC", "KC", "KcWr00", "2003"),
        ("00-BUFQB", "BUF QB", "QB", "BUF", "BUF", "BufQb00", "3001"),
        ("00-BUFRB", "BUF RB", "RB", "BUF", "BUF", "BufRb00", "3002"),
        ("00-BUFWR", "BUF WR", "WR", "BUF", "BUF", "BufWr00", "3003"),
        ("00-LAQB", "LA QB", "QB", "LAR", "STL", "LaQb00", "4001"),
        ("00-LARB", "LA RB", "RB", "LAR", "LAR", "LaRb00", "4002"),
        ("00-LAWR", "LA WR", "WR", "LAR", "LAR", "LaWr00", "4003"),
        ("00-INJONLY", "Injury Only", "TE", "KC", "KC", "InjOn00", "5001"),
        ("00-RESCUE", "Rescued Player", "WR", "OAK", "OAK", "Rescu00", "6001"),
    ]
    for team_code in ("OAK", "KC", "BUF", "LAR"):
        for slot in range(1, 9):
            player_specs.append(
                (
                    f"00-{team_code}OL{slot}",
                    f"{team_code} OL {slot}",
                    "OL",
                    team_code,
                    team_code,
                    f"{team_code}Ol0{slot}",
                    f"9{team_code[:1]}{slot}",
                )
            )
    write_clean(
        lake,
        "players",
        "players.parquet",
        pl.DataFrame(
            player_specs,
            schema=["gsis_id", "display_name", "position", "latest_team", "draft_team", "pfr_id", "espn_id"],
            orient="row",
        ).with_columns(
            pl.lit(2020).alias("rookie_season"),
            pl.lit(2025).alias("last_season"),
            pl.lit("1998-05-01").alias("birth_date"),
        ),
    )

    write_clean(
        lake,
        "weekly_rosters",
        "roster_weekly_2025.parquet",
        pl.DataFrame(
            {
                "season": [2025, 2025, 2025, 2025, 2025],
                "week": [1, 2, 1, 22, 22],
                "game_type": ["REG", "REG", "REG", "SB", "SB"],
                "team": ["OAK", "OAK", "KC", "BUF", "LAR"],
                "gsis_id": ["00-LVQB", "00-LVQB", "00-KCQB", "00-BUFQB", "00-LAQB"],
                "espn_id": ["1001", "1001", "2001", "3001", "4001"],
                "full_name": ["LV QB", "LV QB", "KC QB", "BUF QB", "LA QB"],
                "pfr_id": ["LvQb00", "LvQb00", "KcQb00", "BufQb00", "LaQb00"],
                "position": ["QB", "QB", "QB", "QB", "QB"],
                "depth_chart_position": ["QB", "QB", "QB", "QB", "QB"],
                "status": ["ACT", "ACT", "ACT", "ACT", "ACT"],
                "status_description_abbr": ["A01", "A01", "A01", "A01", "A01"],
                "jersey_number": [4, 4, 15, 17, 9],
                "sleeper_id": ["OLD_SLP", "NEW_SLP", "KC_SLP", "BUF_SLP", "LA_SLP"],
                "yahoo_id": ["OLD_YAH", "NEW_YAH", "KC_YAH", "BUF_YAH", "LA_YAH"],
            }
        ),
    )

    write_clean(
        lake,
        "injuries",
        "injuries_2025.parquet",
        pl.DataFrame(
            {
                "season": [2025, 2025],
                "week": [1, 1],
                "game_type": ["REG", "REG"],
                "team": ["OAK", "KC"],
                "gsis_id": ["00-LVQB", "00-INJONLY"],
                "position": ["QB", "TE"],
                "report_primary_injury": ["Ankle", "Knee"],
                "report_secondary_injury": [None, None],
                "report_status": ["Questionable", "Out"],
                "practice_primary_injury": ["Ankle", "Knee"],
                "practice_secondary_injury": [None, None],
                "practice_status": ["Limited Participation in Practice", "Did Not Participate In Practice"],
                "date_modified": [datetime(2025, 9, 5, 20, 0, tzinfo=UTC), datetime(2025, 9, 5, 21, 30, tzinfo=UTC)],
            }
        ),
    )

    snap_rows = []
    for game_id, team_code, opponent_code, skill_pfr_ids in [
        (GAME_1, "OAK", "KC", ("LvQb00", "LvRb00", "LvWr00")),
        (GAME_1, "KC", "OAK", ("KcQb00", "KcRb00", "KcWr00")),
        (GAME_2, "BUF", "LAR", ("BufQb00", "BufRb00", "BufWr00")),
        (GAME_2, "LAR", "BUF", ("LaQb00", "LaRb00", "LaWr00")),
    ]:
        listed_team, listed_opponent = (opponent_code, team_code) if game_id == GAME_2 else (team_code, opponent_code)
        for pfr_player_id, position in zip(skill_pfr_ids, ("QB", "RB", "WR"), strict=True):
            snap_rows.append((game_id, 2025, listed_team, listed_opponent, pfr_player_id, position, 60, 1.0))
        for slot in range(1, 9):
            snap_rows.append((game_id, 2025, listed_team, listed_opponent, f"{team_code}Ol0{slot}", "OL", 60, 1.0))
    write_clean(
        lake,
        "snap_counts",
        "snap_counts_2025.parquet",
        pl.DataFrame(
            snap_rows,
            schema=words("game_id season team opponent pfr_player_id position offense_snaps offense_pct"),
            orient="row",
        ).with_columns(
            pl.col("pfr_player_id").alias("player"),
            pl.lit(0).alias("defense_snaps"),
            pl.lit(0.0).alias("defense_pct"),
            pl.lit(0).alias("st_snaps"),
            pl.lit(0.0).alias("st_pct"),
        ),
    )

    pbp_rows = [
        (GAME_1, 1.0, 2025, 1, "OAK", "KC", "OAK", "KC", 210.0, 0.0, 0.0, 1, 0),
        (GAME_1, 2.0, 2025, 1, "OAK", "KC", "OAK", "KC", 0.0, 95.0, 10.0, 0, 1),
        (GAME_1, 3.0, 2025, 1, "OAK", "KC", "", "", 0.0, 0.0, 0.0, 0, 0),
        (GAME_1, 4.0, 2025, 1, "OAK", "KC", "KC", "OAK", 280.0, 120.0, 0.0, 2, 1),
        (GAME_2, 1.0, 2025, 22, "BUF", "LAR", "BUF", "LAR", 240.0, 115.0, 0.0, 1, 1),
        (GAME_2, 2.0, 2025, 22, "BUF", "LAR", "LAR", "BUF", 195.0, 88.0, 0.0, 1, 0),
    ]
    write_clean(
        lake,
        "pbp",
        "play_by_play_2025.parquet",
        pl.DataFrame(
            pbp_rows,
            schema=words(
                """game_id play_id season week home_team away_team posteam defteam passing_yards rushing_yards
                lateral_rushing_yards pass_touchdown rush_touchdown"""
            ),
            orient="row",
        ).with_columns(
            pl.when(pl.col("passing_yards") > 0).then(pl.lit("pass")).otherwise(pl.lit("run")).alias("play_type"),
            (pl.col("passing_yards") > 0).cast(pl.Float64).alias("qb_dropback"),
            pl.when(pl.col("passing_yards") > 0)
            .then(
                pl.when(pl.col("posteam") == "OAK")
                .then(pl.lit("00-LVQB"))
                .when(pl.col("posteam") == "KC")
                .then(pl.lit("00-KCQB"))
                .when(pl.col("posteam") == "BUF")
                .then(pl.lit("00-BUFQB"))
                .otherwise(pl.lit("00-LAQB"))
            )
            .otherwise(pl.lit(None, dtype=pl.String))
            .alias("passer_player_id"),
            pl.lit(None, dtype=pl.String).alias("rusher_player_id"),
            pl.col("play_id").alias("order_sequence"),
            pl.Series("total_home_score", [7.0, 14.0, 14.0, 14.0, 17.0, 17.0]),
            pl.Series("total_away_score", [0.0, 0.0, 0.0, 21.0, 0.0, 10.0]),
            pl.when(pl.col("game_id") == GAME_1)
            .then(pl.lit("2025-09-07"))
            .otherwise(pl.lit("2026-02-08"))
            .alias("game_date"),
            pl.lit("Cloudy Temp: 59° F, Humidity: 77%, Wind: SSE 8 mph").alias("weather"),
            *[pl.lit("x").alias(name) for name in ("stadium", "game_stadium", "stadium_id", "roof", "surface")],
            pl.lit(0).alias("temp"),
            pl.lit(0).alias("wind"),
            pl.lit(0.0).alias("epa"),
            pl.lit(0.0).alias("sack"),
            pl.lit(0.0).alias("tackle_with_assist"),
            pl.lit(None, dtype=pl.String).alias("tackle_with_assist_1_player_id"),
            pl.lit(0).alias("touchdown"),
            pl.lit(0).alias("fumble"),
            pl.lit(0).alias("interception"),
            pl.lit(0).alias("safety"),
            pl.lit(0).alias("defensive_two_point_conv"),
            *[pl.lit(0).alias(name) for name in ("posteam_score", "posteam_score_post")],
            pl.lit(None, dtype=pl.String).alias("fumble_recovery_1_player_id"),
            pl.lit(None, dtype=pl.String).alias("fumbled_1_team"),
            pl.lit(None, dtype=pl.String).alias("td_team"),
            pl.lit(None, dtype=pl.String).alias("td_player_id"),
            pl.lit(None, dtype=pl.String).alias("interception_player_id"),
            pl.lit(None, dtype=pl.String).alias("extra_point_result"),
            pl.lit(None, dtype=pl.String).alias("two_point_conv_result"),
        ),
    )

    write_clean(
        lake,
        "pbp_participation",
        "pbp_participation_2025.parquet",
        pl.DataFrame(
            {
                "nflverse_game_id": [GAME_1],
                "play_id": [1.0],
                "offense_formation": ["SHOTGUN"],
                "was_pressure": [False],
                **filler(
                    """offense_personnel defense_personnel offense_players defense_players route
                    defense_man_zone_type defense_coverage_type""",
                    "x",
                    1,
                ),
                **filler("defenders_in_box number_of_pass_rushers n_offense n_defense", 11, 1),
                **filler("ngs_air_yards time_to_throw", 2.5, 1),
            }
        ),
    )

    _write_ftn_charting_of_every_play(lake)

    write_clean(
        lake,
        "depth_charts_snapshot",
        "depth_charts_2025.parquet",
        pl.DataFrame(
            {
                "dt": ["2025-09-07T15:00:00Z", "2025-09-07T15:00:00Z"],
                "team": ["OAK", "OAK"],
                "gsis_id": ["00-LVQB", ""],
                "espn_id": ["1001", "6001"],
                "player_name": ["LV QB", "Rescued Player"],
                "pos_grp_id": ["1", "2"],
                "pos_grp": ["Offense", "Offense"],
                "pos_id": ["10", "20"],
                "pos_name": ["Quarterback", "Wide Receiver"],
                "pos_abb": ["QB", "WR"],
                "pos_slot": [1, 2],
                "pos_rank": [1, 1],
            }
        ),
    )

    write_clean(
        lake,
        "depth_charts_week",
        "depth_charts_2025.parquet",
        pl.DataFrame(
            {
                "season": pl.Series([2025] * 7, dtype=pl.Int32),
                "club_code": ["OAK", "KC", "BUF", "LAR", "OAK", "KC", "OAK"],
                "week": pl.Series([1, 1, 22, 22, 2, 1, 1], dtype=pl.Int32),
                "game_type": ["REG", "REG", "SB", "SB", "REG", "REG", "REG"],
                "depth_team": ["1", "1", "1", "1", "1", "3", "1"],
                "formation": ["Offense"] * 7,
                "depth_position": ["QB", "QB", "QB", "QB", "QB", "\n    ", "\n    "],
                "gsis_id": ["00-LVQB", "00-KCQB", "00-BUFQB", "00-LAQB", "00-LVQB", "00-INJONLY", "00-LVQB"],
                "jersey_number": ["4", "15", "17", "9", "4", "88", "4"],
                "position": ["QB", "QB", "QB", "QB", "QB", "TE", "QB"],
                **filler("last_name first_name football_name full_name elias_id", "x", 7),
            }
        ),
    )

    write_clean(
        lake,
        "ngs_passing",
        "ngs_passing.parquet",
        pl.DataFrame(
            {
                "season": [2025, 2025, 2025],
                "season_type": ["REG", "POST", "REG"],
                "week": [1, 23, 0],
                "player_gsis_id": ["00-LVQB", "00-BUFQB", "00-LVQB"],
                "attempts": [30, 30, 500],
                # Next Gen Stats writes its percentages from 0 to 100.
                "aggressiveness": [15.0, 15.0, 15.0],
                "expected_completion_percentage": [65.0, 65.0, 65.0],
                **filler(
                    """avg_time_to_throw avg_completed_air_yards avg_intended_air_yards avg_air_yards_differential
                    max_completed_air_distance avg_air_yards_to_sticks completion_percentage_above_expectation
                    avg_air_distance max_air_distance""",
                    1.5,
                    3,
                ),
            }
        ),
    )
    for dataset_name, player_ids, percentage_column, stat_columns in [
        (
            "ngs_rushing",
            ["00-LVRB", "00-BUFRB"],
            "percent_attempts_gte_eight_defenders",
            """efficiency avg_time_to_los expected_rush_yards rush_yards_over_expected rush_yards_over_expected_per_att
            rush_pct_over_expected""",
        ),
        (
            "ngs_receiving",
            ["00-LVWR", "00-BUFWR"],
            "percent_share_of_intended_air_yards",
            "avg_cushion avg_separation avg_intended_air_yards avg_yac avg_expected_yac avg_yac_above_expectation",
        ),
    ]:
        write_clean(
            lake,
            dataset_name,
            f"{dataset_name}.parquet",
            pl.DataFrame(
                {
                    "season": [2025, 2025],
                    "season_type": ["REG", "POST"],
                    "week": [1, 23],
                    "player_gsis_id": player_ids,
                    percentage_column: [25.0, 25.0],
                    **filler(stat_columns, 1.5, 2),
                }
            ),
        )

    write_clean(
        lake,
        "pfr_week_pass",
        "advstats_week_pass_2025.parquet",
        pl.DataFrame(
            {
                "game_id": [GAME_1, GAME_2],
                "pfr_player_id": ["LvQb00", "BufQb00"],
                "passing_drops": [1, 2],
                **filler(
                    """passing_drop_pct passing_bad_throws passing_bad_throw_pct times_sacked times_blitzed
                    times_hurried times_hit times_pressured times_pressured_pct""",
                    1.0,
                    2,
                ),
            }
        ),
    )
    for stat_kind, pfr_player_id, stat_columns in [
        (
            "rush",
            "LvRb00",
            """rushing_yards_before_contact rushing_yards_before_contact_avg rushing_yards_after_contact
            rushing_yards_after_contact_avg rushing_broken_tackles""",
        ),
        ("rec", "LvWr00", "receiving_broken_tackles receiving_drop receiving_drop_pct receiving_int receiving_rat"),
        (
            "def",
            "KcQb00",
            """def_ints def_targets def_completions_allowed def_completion_pct def_yards_allowed
            def_receiving_td_allowed def_passer_rating_allowed def_adot def_times_blitzed def_times_hurried
            def_times_hitqb def_sacks def_pressures def_tackles_combined def_missed_tackles def_missed_tackle_pct""",
        ),
    ]:
        write_clean(
            lake,
            f"pfr_week_{stat_kind}",
            f"advstats_week_{stat_kind}_2025.parquet",
            pl.DataFrame({"game_id": [GAME_1], "pfr_player_id": [pfr_player_id], **filler(stat_columns, 1.0, 1)}),
        )


@dataclass(frozen=True)
class BaselineBuild:
    lake_root: Path
    summary: BuildSummary


@pytest.fixture(scope="module")
def baseline_build(tmp_path_factory: pytest.TempPathFactory) -> BaselineBuild:
    lake = LakeStore(tmp_path_factory.mktemp("baseline") / "lake")
    _populate_valid_clean_lake(lake)
    return BaselineBuild(lake.root_dir, build_core_tables(lake))


@pytest.fixture
def built_lake(lake: LakeStore, baseline_build: BaselineBuild) -> None:
    shutil.copytree(baseline_build.lake_root, lake.root_dir)


def _rewrite_clean(lake: LakeStore, dataset_name: str, filename: str, *changes: pl.Expr) -> None:
    """Change a clean file in place, as a later update would."""
    clean_path = lake.clean_file_path(dataset_name, filename)
    pl.read_parquet(clean_path).with_columns(*changes).write_parquet(clean_path)


def _add_unplayed_game(lake: LakeStore, game_id: str) -> None:
    """Put one more game on the schedule, in the week and between the teams its id names. A game not yet played needs
    no stats or plays, so no check minds it."""
    sched_path = lake.clean_file_path("schedules", "games.parquet")
    games = pl.read_parquet(sched_path)
    _, week, away_team, home_team = game_id.split("_")
    unplayed_game = games.tail(1).with_columns(
        pl.lit(game_id).alias("game_id"),
        pl.lit(int(week), dtype=games.schema["week"]).alias("week"),
        pl.lit(away_team).alias("away_team"),
        pl.lit(home_team).alias("home_team"),
        pl.lit(None, dtype=games.schema["home_score"]).alias("home_score"),
        pl.lit(None, dtype=games.schema["away_score"]).alias("away_score"),
    )
    pl.concat([games, unplayed_game]).write_parquet(sched_path)


def _hash_core_files(lake: LakeStore) -> dict[Path, str]:
    return {path: compute_file_sha256(path) for path in sorted(lake.core_dir.rglob("*.parquet"))}


def _write_ftn_charting_of_every_play(lake: LakeStore) -> None:
    plays = pl.read_parquet(lake.clean_file_path("pbp", "play_by_play_2025.parquet"))
    write_clean(
        lake,
        "ftn_charting",
        "ftn_charting_2025.parquet",
        pl.DataFrame(
            {
                "nflverse_game_id": plays["game_id"],
                "nflverse_play_id": plays["play_id"].cast(pl.Int64),
                "is_play_action": plays["play_type"] == "pass",
                **filler("starting_hash qb_location read_thrown", "x", plays.height),
                **filler("n_offense_backfield n_defense_box n_blitzers n_pass_rushers", 1, plays.height),
                **filler(
                    """is_no_huddle is_motion is_screen_pass is_rpo is_trick_play is_qb_out_of_pocket
                    is_interception_worthy is_throw_away is_catchable_ball is_contested_ball is_created_reception
                    is_drop is_qb_sneak is_qb_fault_sack""",
                    False,
                    plays.height,
                ),
            }
        ),
    )


@pytest.mark.usefixtures("built_lake")
def test_build_core_publishes_every_table_and_normalizes_sources(lake: LakeStore, baseline_build: BaselineBuild):
    summary = baseline_build.summary

    assert summary.report.passed
    assert not summary.report.warnings
    assert not list(lake.staging_dir.iterdir())
    assert summary.row_counts_by_table == {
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
    assert games["home_team"].to_list() == ["LV", "BUF"]
    assert games["away_team"].to_list() == ["KC", "LA"]
    assert games["box_scores_add_up"].to_list() == [True, True]
    assert games["kickoff_utc"].to_list() == [
        datetime(2025, 9, 7, 17, 0, tzinfo=UTC),
        datetime(2026, 2, 8, 23, 30, tzinfo=UTC),
    ]

    team_game = pl.read_parquet(lake.core_dir / "team_game.parquet")
    oak_game = team_game.filter((pl.col("game_id") == GAME_1) & (pl.col("team") == "LV"))
    kc_game = team_game.filter((pl.col("game_id") == GAME_1) & (pl.col("team") == "KC"))
    assert oak_game["is_designated_home"].item() is True
    assert oak_game["favored_by"].item() == -3.5
    assert kc_game["is_designated_home"].item() is False
    assert kc_game["favored_by"].item() == 3.5
    assert team_game.filter(pl.col("game_id") == GAME_2)["location"].to_list() == ["Neutral", "Neutral"]

    players = pl.read_parquet(lake.core_dir / "player.parquet")
    lv_qb = players.filter(pl.col("gsis_id") == "00-LVQB")
    la_qb = players.filter(pl.col("gsis_id") == "00-LAQB")
    assert lv_qb["sleeper_id"].item() == "NEW_SLP"
    assert lv_qb["yahoo_id"].item() == "NEW_YAH"
    assert la_qb["latest_team"].item() == "LA"
    assert la_qb["draft_team"].item() == "LA"

    player_game = pl.read_parquet(lake.core_dir / "player_game.parquet")
    buf_qb_sb = player_game.filter((pl.col("game_id") == GAME_2) & (pl.col("gsis_id") == "00-BUFQB"))
    lv_qb_w1 = player_game.filter((pl.col("game_id") == GAME_1) & (pl.col("gsis_id") == "00-LVQB"))
    assert buf_qb_sb["has_stat_line"].item() is True
    assert buf_qb_sb["offense_snaps"].item() == 60
    assert buf_qb_sb["ngs_pass_attempts"].item() == 30
    assert buf_qb_sb["ngs_pass_expected_completion_pct"].item() == 0.65
    assert buf_qb_sb["pfr_pass_drops"].item() == 2
    assert lv_qb_w1["team"].item() == "LV"
    assert lv_qb_w1["ngs_pass_attempts"].item() == 30
    assert lv_qb_w1["roster_position"].item() == "QB"

    snaps_only = player_game.filter((pl.col("game_id") == GAME_1) & (pl.col("gsis_id") == "00-OAKOL1"))
    assert snaps_only["has_stat_line"].item() is False
    assert snaps_only["offense_snaps"].item() == 60
    assert snaps_only["targets"].item() == 0
    assert snaps_only["season_type"].item() == "REG"
    assert snaps_only["team"].item() == "LV"
    assert snaps_only["is_designated_home"].item() is True
    assert snaps_only["career_position"].item() == "OL"

    la_lineman = player_game.filter((pl.col("game_id") == GAME_2) & (pl.col("gsis_id") == "00-LAROL1"))
    assert la_lineman["team"].item() == "LA"
    assert la_lineman["opponent"].item() == "BUF"
    assert la_lineman["is_designated_home"].item() is False

    plays = pl.read_parquet(lake.core_dir / "play" / "play_2025.parquet").sort("game_id", "play_id")
    assert "game_stadium" not in plays.columns
    play_one = plays.filter((pl.col("game_id") == GAME_1) & (pl.col("play_id") == 1.0))
    play_three = plays.filter((pl.col("game_id") == GAME_1) & (pl.col("play_id") == 3.0))
    assert play_one["posteam"].item() == "LV"
    assert play_one["offense_formation"].item() == "SHOTGUN"
    assert play_one["ftn_is_play_action"].item() is True
    assert play_three["posteam"].item() is None
    assert plays.schema["play_id"].is_integer() and plays.schema["game_date"] == pl.Date
    assert games.schema["gameday"] == pl.Date

    availability_frame = pl.read_parquet(lake.core_dir / "player_week_availability.parquet")
    injury_only = availability_frame.filter(pl.col("gsis_id") == "00-INJONLY")
    assert injury_only.height == 1
    assert injury_only["report_status"].item() == "Out"
    assert injury_only["roster_status"].item() is None
    assert injury_only["injury_report_modified_utc"].item() == datetime(2025, 9, 5, 21, 30, tzinfo=UTC)

    depth_frame = pl.read_parquet(lake.core_dir / "depth_chart_snapshot.parquet")
    rescued = depth_frame.filter(pl.col("espn_id") == "6001")
    assert rescued["gsis_id"].item() == "00-RESCUE"
    assert rescued["team"].item() == "LV"

    depth_week = pl.read_parquet(lake.core_dir / "depth_chart_week.parquet").sort("week", "team", "depth_position")
    assert depth_week.select("week", "team", "depth_position", "depth_rank", "game_id").rows() == [
        (1, "KC", "QB", 1, GAME_1),
        (1, "KC", "TE", 3, GAME_1),
        (1, "LV", "QB", 1, GAME_1),
        (2, "LV", "QB", 1, None),
        (22, "BUF", "QB", 1, GAME_2),
        (22, "LA", "QB", 1, GAME_2),
    ]

    assert verify_core_tables(lake, deep=True) == (9, [])


def test_dry_run_reports_what_a_build_would_change_and_publishes_nothing(lake: LakeStore, run_cli):
    _populate_valid_clean_lake(lake)

    assert run_cli(lake.root_dir, "silver", "build", "nfl", "--dry-run").exit_code == 0
    assert not lake.core_dir.exists() and lake.load_core_state() is None and not list(lake.staging_dir.iterdir())

    build_core_tables(lake)
    published = _hash_core_files(lake)
    _rewrite_clean(lake, "schedules", "games.parquet", pl.lit("Renamed Stadium").alias("stadium"))
    _add_unplayed_game(lake, "2025_23_LAR_BUF")

    summary = build_core_tables(lake, dry_run=True)

    assert summary.changes is not None
    changes = {change.table_name: change for change in summary.changes}
    game_change = changes.pop("game")
    assert (game_change.added_rows, game_change.removed_rows, game_change.changed_rows) == (1, 0, 2)
    assert game_change.changed_columns == {"stadium": 2}
    assert changes.pop("play").changed_columns == {"stadium": 6}
    assert all(change.unchanged for change in changes.values())
    assert not summary.published and _hash_core_files(lake) == published


def test_dry_run_reports_a_column_that_one_season_of_play_gains(lake: LakeStore):
    _populate_valid_clean_lake(lake)
    plays_2025 = pl.read_parquet(lake.clean_file_path("pbp", "play_by_play_2025.parquet"))
    write_clean(lake, "pbp", "play_by_play_2024.parquet", plays_2025.clear())
    build_core_tables(lake)
    _rewrite_clean(lake, "pbp", "play_by_play_2024.parquet", pl.lit(1).alias("new_upstream_column"))

    summary = build_core_tables(lake, dry_run=True)

    assert summary.changes is not None
    play_change = next(change for change in summary.changes if change.table_name == "play")
    assert play_change.added_columns == ["new_upstream_column"]

    build_core_tables(lake)
    report = lake.load_quality_report()
    assert report is not None and "play" in report.table_profiles


@pytest.mark.usefixtures("built_lake")
def test_dry_run_does_not_count_a_column_that_only_changed_type_as_changed_rows(lake: LakeStore):
    _rewrite_clean(lake, "schedules", "games.parquet", pl.col("spread_line").cast(pl.Float32))

    summary = build_core_tables(lake, dry_run=True)

    assert summary.changes is not None
    game_change = next(change for change in summary.changes if change.table_name == "game")
    assert game_change.retyped_columns and game_change.changed_rows == 0


@pytest.mark.usefixtures("built_lake")
def test_dry_run_reports_a_line_that_moved_or_went_empty_and_not_the_last_digits_of_one_that_did_not(lake: LakeStore):
    _rewrite_clean(
        lake,
        "schedules",
        "games.parquet",
        pl.col("spread_line") * (1 + 1e-15),
        pl.when(pl.col("game_id") == GAME_1).then(None).otherwise(pl.col("total_line") + 0.5).alias("total_line"),
    )

    summary = build_core_tables(lake, dry_run=True)

    assert summary.changes is not None
    game_change = next(change for change in summary.changes if change.table_name == "game")
    assert game_change.changed_rows == 2
    assert game_change.changed_columns == {"total_line": 2, "home_implied_total": 2, "away_implied_total": 2}


@pytest.mark.usefixtures("built_lake")
def test_dry_run_reports_the_other_tables_when_one_cannot_be_compared(lake: LakeStore):
    (lake.core_dir / "player.parquet").write_bytes(b"not a parquet file")
    _rewrite_clean(lake, "schedules", "games.parquet", pl.lit("Renamed Stadium").alias("stadium"))

    summary = build_core_tables(lake, dry_run=True)

    assert summary.changes is not None
    changes = {change.table_name: change for change in summary.changes}
    assert changes["player"].not_compared
    assert changes["game"].changed_columns == {"stadium": 2}


def test_a_share_upstream_could_not_compute_is_empty_in_player_game(lake: LakeStore):
    _populate_valid_clean_lake(lake)
    # Upstream writes NaN or infinity in a share whose divisor is zero.
    _rewrite_clean(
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

    build_core_tables(lake)

    player_game = pl.read_parquet(lake.core_dir / "player_game.parquet").filter(pl.col("game_id") == GAME_1)
    target_shares = dict(zip(player_game["gsis_id"], player_game["target_share"], strict=True))
    assert target_shares["00-LVQB"] is None
    assert target_shares["00-LVRB"] is None
    assert target_shares["00-LVWR"] == 0.25


def test_player_game_carries_expected_fantasy_points_where_ffverse_has_the_player(lake: LakeStore):
    _populate_valid_clean_lake(lake)
    # As ffverse publishes it: season as text, week as a decimal number, teams in today's codes.
    write_clean(
        lake,
        "expected_fantasy_points_week",
        "ep_weekly_2025.parquet",
        pl.DataFrame(
            {
                "season": ["2025", "2025"],
                "week": [1.0, 1.0],
                "game_id": [GAME_1, GAME_1],
                "player_id": ["00-LVWR", "00-KCWR"],
                "posteam": ["LV", "KC"],
                "receptions": [20, 24],
                **filler(
                    """pass_completions_exp pass_yards_gained_exp rec_yards_gained_exp rush_yards_gained_exp
                    pass_touchdown_exp rec_touchdown_exp rush_touchdown_exp pass_two_point_conv_exp
                    rec_two_point_conv_exp rush_two_point_conv_exp pass_first_down_exp rec_first_down_exp
                    rush_first_down_exp pass_interception_exp rec_interception_exp pass_fantasy_points_exp
                    rec_fantasy_points_exp rush_fantasy_points_exp total_yards_gained_exp total_touchdown_exp
                    total_first_down_exp""",
                    0.5,
                    2,
                ),
                "receptions_exp": [17.4, 21.0],
                "total_fantasy_points": [47.0, 64.0],
                "total_fantasy_points_exp": [31.2, 40.8],
            }
        ),
    )

    build_core_tables(lake)

    player_game = pl.read_parquet(lake.core_dir / "player_game.parquet").filter(pl.col("game_id") == GAME_1)
    expected_points = dict(zip(player_game["gsis_id"], player_game["expected_total_fantasy_points"], strict=True))
    expected_receptions = dict(zip(player_game["gsis_id"], player_game["expected_receptions"], strict=True))
    over_expected = dict(zip(player_game["gsis_id"], player_game["total_fantasy_points_over_expected"], strict=True))
    assert (expected_points["00-LVWR"], expected_receptions["00-LVWR"]) == (31.2, 17.4)
    assert (expected_points["00-KCWR"], expected_receptions["00-KCWR"]) == (40.8, 21.0)
    assert (over_expected["00-LVWR"], over_expected["00-KCWR"]) == (47.0 - 31.2, 64.0 - 40.8)
    assert expected_points["00-LVQB"] is None
    assert over_expected["00-LVQB"] is None


def test_padded_and_blank_text_from_upstream_is_trimmed_or_empty_in_core(lake: LakeStore):
    _populate_valid_clean_lake(lake)
    # As upstream writes 'grass ' for 93 games of 2021, and a line break with spaces as a practice status.
    _rewrite_clean(
        lake,
        "schedules",
        "games.parquet",
        pl.when(pl.col("game_id") == GAME_1).then(pl.lit("grass ")).otherwise(pl.lit("\n    ")).alias("surface"),
    )

    build_core_tables(lake)

    games = pl.read_parquet(lake.core_dir / "game.parquet").sort("game_id")
    assert games["surface"].to_list() == ["grass", None]


def test_an_outdoor_game_without_a_temperature_takes_it_from_the_weather_text(lake: LakeStore):
    _populate_valid_clean_lake(lake)
    # Schedules sometimes omits temperature and wind where play-by-play's weather text has both (section 2.13 of docs/DATA_VERIFICATION.md).
    _rewrite_clean(
        lake,
        "schedules",
        "games.parquet",
        pl.lit("outdoors").alias("roof"),
        pl.lit(None, dtype=pl.Int64).alias("temp"),
        pl.lit(None, dtype=pl.Int64).alias("wind"),
    )

    build_core_tables(lake)

    games = pl.read_parquet(lake.core_dir / "game.parquet")
    assert games["temp"].to_list() == [59, 59]
    assert games["wind"].to_list() == [8, 8]
    plays = pl.read_parquet(lake.core_dir / "play" / "play_2025.parquet")
    assert plays["temp"].unique().to_list() == [59]


def test_a_game_abroad_listed_under_the_home_teams_stadium_id_is_outdoors_before_it_is_played(lake: LakeStore):
    _populate_valid_clean_lake(lake)
    # The schedule lists the London game 2026_05_PHI_JAX under Jacksonville's stadium id (section 2.13 of docs/DATA_VERIFICATION.md).
    game_abroad = "2025_05_KC_OAK"
    _add_unplayed_game(lake, game_abroad)
    is_the_game_abroad = pl.col("game_id") == game_abroad
    _rewrite_clean(
        lake,
        "schedules",
        "games.parquet",
        pl.when(is_the_game_abroad).then(pl.lit("REG")).otherwise(pl.col("game_type")).alias("game_type"),
        pl.when(is_the_game_abroad)
        .then(pl.lit("Tottenham Hotspur Stadium"))
        .otherwise(pl.col("stadium"))
        .alias("stadium"),
    )

    build_core_tables(lake)

    games = pl.read_parquet(lake.core_dir / "game.parquet").filter(is_the_game_abroad)
    assert games.select("stadium_id", "stadium", "roof").rows() == [(None, "Tottenham Hotspur Stadium", "outdoors")]


def test_an_injury_label_upstream_spells_two_ways_is_written_one_way(lake: LakeStore):
    _populate_valid_clean_lake(lake)
    _rewrite_clean(
        lake,
        "injuries",
        "injuries_2025.parquet",
        pl.when(pl.col("gsis_id") == "00-LVQB")
        .then(pl.lit("right Shoulder"))
        .otherwise(pl.lit("Right Shoulder"))
        .alias("report_primary_injury"),
    )

    build_core_tables(lake)

    status_frame = pl.read_parquet(lake.core_dir / "player_week_availability.parquet")
    assert status_frame["report_primary_injury"].drop_nulls().unique().to_list() == ["Right Shoulder"]


def _add_participation(lake: LakeStore, play_id: float, **values: str | float | bool) -> None:
    """Add a participation row for another play of Game 1, like the one the clean lake has but for `values`."""
    participation_path = lake.clean_file_path("pbp_participation", "pbp_participation_2025.parquet")
    participation = pl.read_parquet(participation_path)
    added_play = participation.head(1).with_columns(
        pl.lit(play_id).alias("play_id"), *[pl.lit(value).alias(name) for name, value in values.items()]
    )
    pl.concat([participation, added_play]).write_parquet(participation_path)


def test_personnel_counts_read_the_same_from_both_upstream_formats(lake: LakeStore):
    _populate_valid_clean_lake(lake)
    # Through 2022 upstream writes personnel by group, and from 2023 it lists every position.
    _rewrite_clean(
        lake,
        "pbp_participation",
        "pbp_participation_2025.parquet",
        pl.lit("1 RB, 1 TE, 3 WR").alias("offense_personnel"),
        pl.lit("4 DL, 2 LB, 5 DB").alias("defense_personnel"),
    )
    _add_participation(
        lake,
        play_id=4.0,
        offense_personnel="1 C, 2 G, 1 QB, 1 RB, 2 T, 1 TE, 3 WR",
        defense_personnel="2 DE, 2 DT, 1 MLB, 1 OLB, 3 CB, 1 FS, 1 SS",
    )

    build_core_tables(lake)

    plays = pl.read_parquet(lake.core_dir / "play" / "play_2025.parquet")
    personnel = plays.filter(pl.col("offense_personnel").is_not_null()).sort("play_id")
    counts = ["offense_rb_count", "offense_te_count", "offense_wr_count"]
    counts += ["defense_dl_count", "defense_lb_count", "defense_db_count"]
    assert personnel.select(counts).rows() == [(1, 1, 3, 4, 2, 5), (1, 1, 3, 4, 2, 5)]


def test_a_pass_play_field_is_empty_on_a_run_play(lake: LakeStore):
    _populate_valid_clean_lake(lake)
    # From 2023 upstream fills was_pressure on run plays too; through 2022 it is empty there.
    _add_participation(lake, play_id=2.0, was_pressure=False)

    build_core_tables(lake)

    plays = pl.read_parquet(lake.core_dir / "play" / "play_2025.parquet")
    run_play = plays.filter((pl.col("game_id") == GAME_1) & (pl.col("play_id") == 2.0))
    assert run_play["play_type"].item() == "run"
    assert run_play["was_pressure"].item() is None


def _give_a_linemans_pfr_id_to_a_namesake(lake: LakeStore, career_year: int) -> None:
    """Upstream players gives the PFR id of Kansas City's first lineman to an older player of the same name."""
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


def test_a_pfr_id_given_to_a_namesake_reaches_the_player_on_that_weeks_roster(lake: LakeStore):
    _populate_valid_clean_lake(lake)
    # As with Peter Woods in 2026: players gives his PFR id to a Pete Woods who played in 1980, and the weekly
    # roster pairs the id with the player who was on the field.
    _give_a_linemans_pfr_id_to_a_namesake(lake, career_year=1980)
    rosters_path = lake.clean_file_path("weekly_rosters", "roster_weekly_2025.parquet")
    rosters = pl.read_parquet(rosters_path)
    lineman_on_roster = rosters.filter(pl.col("gsis_id") == "00-KCQB").with_columns(
        pl.lit("00-KCOL1").alias("gsis_id"), pl.lit("KCOl01").alias("pfr_id"), pl.lit("OL").alias("position")
    )
    pl.concat([rosters, lineman_on_roster]).write_parquet(rosters_path)

    build_core_tables(lake)

    player_game = pl.read_parquet(lake.core_dir / "player_game.parquet")
    assert player_game.filter(pl.col("gsis_id") == "00-KCOL1")["offense_snaps"].to_list() == [60]
    assert player_game.filter(pl.col("gsis_id") == "00-NAMESAKE").is_empty()


def test_a_pfr_id_that_only_a_retired_namesake_holds_puts_no_snaps_on_him(lake: LakeStore):
    _populate_valid_clean_lake(lake)
    # As with Chris Smith in 2024: players gives a Detroit lineman's PFR id to a tackle who played in 2002, and no
    # roster of that week pairs the id with anyone.
    _give_a_linemans_pfr_id_to_a_namesake(lake, career_year=2002)

    build_core_tables(lake)

    player_game = pl.read_parquet(lake.core_dir / "player_game.parquet")
    assert player_game.filter(pl.col("gsis_id") == "00-NAMESAKE").is_empty()


def _give_the_lineman_an_empty_stat_line_and_his_name_in_snap_counts(
    lake: LakeStore, season: int, game_id: str
) -> None:
    stats_path = lake.clean_file_path("stats_player_week", f"stats_player_week_{season}.parquet")
    stats = pl.read_parquet(stats_path)
    counted = words(
        """completions attempts passing_yards passing_tds passing_interceptions carries rushing_yards rushing_tds
        receptions targets receiving_yards receiving_tds"""
    )
    lineman_line = stats.filter((pl.col("player_id") == "00-KCRB") & (pl.col("game_id") == game_id)).with_columns(
        pl.lit("00-KCOL1").alias("player_id"),
        pl.lit("KC OL 1").alias("player_display_name"),
        pl.lit("OL").alias("position"),
        pl.lit(0.0).alias("fantasy_points_ppr"),
        *[pl.lit(0, dtype=stats.schema[name]).alias(name) for name in counted],
    )
    pl.concat([stats, lineman_line]).write_parquet(stats_path)
    _rewrite_clean(
        lake,
        "snap_counts",
        f"snap_counts_{season}.parquet",
        pl.when(pl.col("pfr_player_id") == "KCOl01")
        .then(pl.lit("KC OL 1"))
        .otherwise(pl.col("player"))
        .alias("player"),
    )


def test_snaps_refused_for_a_namesake_reach_the_player_of_that_name_with_a_stat_line(lake: LakeStore):
    _populate_valid_clean_lake(lake)
    # As with Chris Smith in 2024: players gives a Detroit lineman's PFR id to a tackle who played in 2002, so that
    # match is refused, and the lineman's own stat line in the game has the same name and no snaps.
    _give_a_linemans_pfr_id_to_a_namesake(lake, career_year=2002)
    _give_the_lineman_an_empty_stat_line_and_his_name_in_snap_counts(lake, 2025, GAME_1)

    build_core_tables(lake)

    player_game = pl.read_parquet(lake.core_dir / "player_game.parquet")
    lineman = player_game.filter(pl.col("gsis_id") == "00-KCOL1")
    assert lineman.select("has_stat_line", "offense_snaps").rows() == [(True, 60)]
    assert player_game.filter(pl.col("gsis_id") == "00-NAMESAKE").is_empty()


def _play_the_game_again_a_week_later(lake: LakeStore, game_id: str, later_game_id: str) -> None:
    later_week = int(later_game_id.split("_")[1])
    for path in sorted(lake.clean_dir.rglob("*.parquet")):
        frame = pl.read_parquet(path)
        id_column = next((name for name in ("game_id", "nflverse_game_id") if name in frame.columns), None)
        if id_column is None:
            continue
        later_game = [pl.lit(later_game_id).alias(id_column)]
        if "week" in frame.columns:
            later_game.append(pl.lit(later_week, dtype=frame.schema["week"]).alias("week"))
        later_game += [
            (pl.col(name).str.to_date() + pl.duration(days=7)).cast(pl.String).alias(name)
            for name in ("gameday", "game_date")
            if name in frame.columns
        ]
        pl.concat([frame, frame.filter(pl.col(id_column) == game_id).with_columns(later_game)]).write_parquet(path)


def test_snaps_under_a_namesakes_pfr_id_before_2016_reach_the_player_of_that_name_in_each_game(lake: LakeStore):
    _populate_valid_clean_lake(lake)
    _move_the_valid_clean_lake_to(lake, 2015)
    _play_the_game_again_a_week_later(lake, "2015_01_KC_OAK", "2015_02_KC_OAK")
    # As with Tony Washington in 2015: players gives a Jacksonville receiver's PFR id to a rookie linebacker of the
    # same name, no weekly roster lists either of them, and the receiver has a stat line in only some of his games.
    _give_a_linemans_pfr_id_to_a_namesake(lake, career_year=2015)
    _give_the_lineman_an_empty_stat_line_and_his_name_in_snap_counts(lake, 2015, "2015_01_KC_OAK")

    build_core_tables(lake)

    player_game = pl.read_parquet(lake.core_dir / "player_game.parquet")
    lineman = player_game.filter(pl.col("gsis_id") == "00-KCOL1").sort("game_id")
    assert lineman.select("game_id", "has_stat_line", "offense_snaps").rows() == [
        ("2015_01_KC_OAK", True, 60),
        ("2015_02_KC_OAK", False, 60),
    ]
    assert player_game.filter(pl.col("gsis_id") == "00-NAMESAKE").is_empty()


def test_a_later_game_leaves_the_player_game_rows_of_an_earlier_game_unchanged(lake: LakeStore):
    _populate_valid_clean_lake(lake)
    _move_the_valid_clean_lake_to(lake, 2015)
    # As with Chicago's receiver Chris Williams in 2014 (section 2.8 of docs/DATA_VERIFICATION.md), the lineman has no
    # PFR id in players, is on no weekly roster, and has his first stat line of the season in a game after his first
    # snaps.
    _rewrite_clean(
        lake,
        "players",
        "players.parquet",
        pl.when(pl.col("gsis_id") == "00-KCOL1")
        .then(pl.lit(None, dtype=pl.String))
        .otherwise(pl.col("pfr_id"))
        .alias("pfr_id"),
    )
    build_core_tables(lake)
    first_game_rows = (
        pl.read_parquet(lake.core_dir / "player_game.parquet")
        .filter(pl.col("game_id") == "2015_01_KC_OAK")
        .sort("gsis_id")
    )

    _play_the_game_again_a_week_later(lake, "2015_01_KC_OAK", "2015_02_KC_OAK")
    _give_the_lineman_an_empty_stat_line_and_his_name_in_snap_counts(lake, 2015, "2015_02_KC_OAK")
    build_core_tables(lake)

    player_game = pl.read_parquet(lake.core_dir / "player_game.parquet")
    assert player_game.filter(pl.col("game_id") == "2015_01_KC_OAK").sort("gsis_id").equals(first_game_rows)
    lineman = player_game.filter(pl.col("gsis_id") == "00-KCOL1")
    assert lineman.select("game_id", "has_stat_line", "offense_snaps").rows() == [("2015_02_KC_OAK", True, 60)]


def test_a_later_game_leaves_the_pfr_id_matches_of_an_earlier_game_unchanged(lake: LakeStore):
    _populate_valid_clean_lake(lake)
    _move_the_valid_clean_lake_to(lake, 2015)
    # As with Tony Washington in 2015: players gives the lineman's PFR id to a namesake, and no weekly roster lists
    # either of them.
    _give_a_linemans_pfr_id_to_a_namesake(lake, career_year=2015)
    _give_the_lineman_an_empty_stat_line_and_his_name_in_snap_counts(lake, 2015, "2015_01_KC_OAK")
    # As with Zach Fulton in 2015: players gives another lineman his own PFR id, no weekly roster lists him, and his
    # first stat line of the season comes after his first snaps.
    _rewrite_clean(
        lake,
        "players",
        "players.parquet",
        pl.when(pl.col("gsis_id") == "00-KCOL2").then(2015).otherwise(pl.col("rookie_season")).alias("rookie_season"),
    )
    _rewrite_clean(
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
        empty_stat_line.with_columns(pl.lit(player_id).alias("player_id"), pl.lit(name).alias("player_display_name"))
        for player_id, name in (("00-NAMESAKE", "KC OL 1"), ("00-KCOL2", "KC OL 2"))
    ]
    pl.concat([stats, *first_stat_lines]).write_parquet(stats_path)

    build_core_tables(lake)

    player_game = pl.read_parquet(lake.core_dir / "player_game.parquet")
    linemen = player_game.filter(
        (pl.col("game_id") == "2015_01_KC_OAK") & pl.col("gsis_id").is_in(["00-KCOL1", "00-KCOL2", "00-NAMESAKE"])
    )
    assert linemen.sort("gsis_id").select("gsis_id", "offense_snaps").rows() == [("00-KCOL1", 60), ("00-KCOL2", 60)]
    later_game_lines = player_game.filter(
        (pl.col("game_id") == "2015_02_KC_OAK") & pl.col("gsis_id").is_in(["00-KCOL2", "00-NAMESAKE"])
    )
    assert later_game_lines.sort("gsis_id").select("gsis_id", "has_stat_line").rows() == [
        ("00-KCOL2", True),
        ("00-NAMESAKE", True),
    ]


def test_injury_report_times_through_2020_are_read_as_pacific_clock_time(lake: LakeStore):
    _populate_valid_clean_lake(lake)
    # Upstream marks these as UTC, but noon here is noon in California: 19:00 UTC in September, 20:00 in November.
    injuries_2025 = pl.read_parquet(lake.clean_file_path("injuries", "injuries_2025.parquet"))
    write_clean(
        lake,
        "injuries",
        "injuries_2020.parquet",
        injuries_2025.with_columns(
            pl.lit(2020, dtype=pl.Int64).alias("season"),
            pl.Series("week", [1, 10]),
            pl.Series(
                "date_modified",
                [datetime(2020, 9, 11, 12, 0, tzinfo=UTC), datetime(2020, 11, 13, 12, 0, tzinfo=UTC)],
            ),
        ),
    )

    build_core_tables(lake)

    status_2020 = pl.read_parquet(lake.core_dir / "player_week_availability.parquet").filter(pl.col("season") == 2020)
    assert status_2020.sort("week")["injury_report_modified_utc"].to_list() == [
        datetime(2020, 9, 11, 19, 0, tzinfo=UTC),
        datetime(2020, 11, 13, 20, 0, tzinfo=UTC),
    ]


def test_build_core_blocks_injury_report_times_that_are_not_in_the_afternoon(lake: LakeStore):
    _populate_valid_clean_lake(lake)
    _rewrite_clean(
        lake,
        "injuries",
        "injuries_2025.parquet",
        pl.lit(datetime(2025, 9, 5, 11, 0, tzinfo=UTC)).alias("date_modified"),
    )

    with pytest.raises(CoreBuildFailed) as exc_info:
        build_core_tables(lake)

    assert exc_info.value.report is not None
    assert {outcome.name for outcome in exc_info.value.report.errors} == {"core_injury_report_times_in_the_afternoon"}


def test_build_core_blocks_a_game_that_snap_counts_lists_partly_under_the_other_team(lake: LakeStore):
    _populate_valid_clean_lake(lake)
    is_lv_quarterback = pl.col("pfr_player_id") == "LvQb00"
    _rewrite_clean(
        lake,
        "snap_counts",
        "snap_counts_2025.parquet",
        pl.when(is_lv_quarterback).then(pl.col("opponent")).otherwise(pl.col("team")).alias("team"),
        pl.when(is_lv_quarterback).then(pl.col("team")).otherwise(pl.col("opponent")).alias("opponent"),
    )

    with pytest.raises(CoreBuildFailed) as exc_info:
        build_core_tables(lake)

    assert exc_info.value.report is not None
    assert {outcome.name for outcome in exc_info.value.report.errors} == {"core_snap_teams_consistent_within_game"}


def test_build_core_blocks_a_player_without_a_stat_line_listed_under_the_other_team(lake: LakeStore):
    _populate_valid_clean_lake(lake)
    is_listed_for_kansas_city = pl.col("team") == "KC"
    is_moved_lineman = pl.col("pfr_player_id") == "KCOl01"
    _rewrite_clean(
        lake,
        "snap_counts",
        "snap_counts_2025.parquet",
        pl.when(is_listed_for_kansas_city).then(70).otherwise(pl.col("offense_snaps")).alias("offense_snaps"),
        pl.when(is_moved_lineman).then(pl.lit("OAK")).otherwise(pl.col("team")).alias("team"),
        pl.when(is_moved_lineman).then(pl.lit("KC")).otherwise(pl.col("opponent")).alias("opponent"),
    )

    with pytest.raises(CoreBuildFailed) as exc_info:
        build_core_tables(lake)

    assert exc_info.value.report is not None
    assert {outcome.name for outcome in exc_info.value.report.errors} == {"core_full_time_offense_one_snap_count"}


@pytest.mark.usefixtures("built_lake")
def test_build_core_blocks_publish_when_a_check_fails(lake: LakeStore):
    published = _hash_core_files(lake)

    _rewrite_clean(
        lake,
        "stats_player_week",
        "stats_player_week_2025.parquet",
        pl.when(pl.col("player_id") == "00-LVQB")
        .then(pl.col("passing_yards") + 50)
        .otherwise(pl.col("passing_yards"))
        .alias("passing_yards"),
    )

    with pytest.raises(CoreBuildFailed) as exc_info:
        build_core_tables(lake)

    assert exc_info.value.report is not None
    failed_names = {outcome.name for outcome in exc_info.value.report.errors}
    assert "core_player_sums_equal_team" in failed_names
    assert _hash_core_files(lake) == published
    assert not list(lake.staging_dir.iterdir())


def test_build_core_blocks_duplicate_pfr_bridge_id(lake: LakeStore):
    _populate_valid_clean_lake(lake)
    _rewrite_clean(
        lake,
        "players",
        "players.parquet",
        pl.when(pl.col("gsis_id") == "00-LVRB").then(pl.lit("LvQb00")).otherwise(pl.col("pfr_id")).alias("pfr_id"),
    )

    with pytest.raises(CoreBuildFailed) as exc_info:
        build_core_tables(lake)

    assert exc_info.value.report is not None
    failed_names = {outcome.name for outcome in exc_info.value.report.errors}
    assert "core_players_bridge_ids_unique" in failed_names
    assert not lake.core_dir.exists()


def test_pinned_anchor_game_without_its_pinned_player_row_blocks_the_build(lake: LakeStore):
    _populate_valid_clean_lake(lake)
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
        build_core_tables(lake)

    assert exc_info.value.report is not None
    errors_by_name = {outcome.name: outcome for outcome in exc_info.value.report.errors}
    assert set(errors_by_name) == {"core_anchor_games_exact", "dk_anchor_scores_exact"}
    assert errors_by_name["core_anchor_games_exact"].failure_count == 14


def test_clean_file_that_core_cannot_read_fails_the_build_without_publishing(lake: LakeStore, run_cli):
    _populate_valid_clean_lake(lake)
    ngs_path = lake.clean_file_path("ngs_passing", "ngs_passing.parquet")
    pl.read_parquet(ngs_path).drop("avg_air_distance").write_parquet(ngs_path)

    assert run_cli(lake.root_dir, "silver", "build", "nfl").exit_code == 1
    assert not lake.core_dir.exists()


@pytest.mark.skipif(os.name != "nt", reason="only Windows refuses to move a folder that holds an open file")
@pytest.mark.usefixtures("built_lake")
def test_core_file_open_in_another_program_fails_the_build_and_leaves_core_as_it_was(lake: LakeStore):
    published = _hash_core_files(lake)
    _rewrite_clean(lake, "schedules", "games.parquet", pl.lit("Renamed Stadium").alias("stadium"))

    with open(lake.core_dir / "player.parquet", "rb"), pytest.raises(CoreBuildFailed):
        build_core_tables(lake)

    assert _hash_core_files(lake) == published


def _change_a_value_no_check_reads(lake: LakeStore) -> None:
    game_path = lake.core_dir / "game.parquet"
    pl.read_parquet(game_path).with_columns(pl.lit("Tampered Referee").alias("referee")).write_parquet(game_path)


def _drop_rows(lake: LakeStore) -> None:
    player_path = lake.core_dir / "player.parquet"
    pl.read_parquet(player_path).head(10).write_parquet(player_path)


def _delete_a_table(lake: LakeStore) -> None:
    (lake.core_dir / "team_game.parquet").unlink()


@pytest.mark.parametrize(
    "damage, default_verify_notices",
    [(_change_a_value_no_check_reads, False), (_drop_rows, True), (_delete_a_table, True)],
    ids=["changed value: only --deep", "lost rows", "missing file"],
)
@pytest.mark.usefixtures("built_lake")
def test_verify_core_reports_a_damaged_core_file(lake: LakeStore, damage, default_verify_notices):
    damage(lake)

    _, default_errors = verify_core_tables(lake)
    _, deep_errors = verify_core_tables(lake, deep=True)
    assert bool(default_errors) is default_verify_notices
    assert deep_errors


@pytest.mark.usefixtures("built_lake")
def test_verify_core_detects_untracked_play_parquet(lake: LakeStore):
    untracked_path = lake.core_dir / "play" / "play_1998.parquet"
    pl.read_parquet(lake.core_dir / "play" / "play_2025.parquet").clear().write_parquet(untracked_path)

    _, errors = verify_core_tables(lake, deep=False)
    assert errors


@pytest.mark.usefixtures("built_lake")
def test_verify_core_reports_core_built_from_an_earlier_clean_layer(lake: LakeStore):
    _rewrite_clean(lake, "schedules", "games.parquet", pl.lit("Renamed Stadium").alias("stadium"))

    _, errors = verify_core_tables(lake)
    assert errors

    build_core_tables(lake)
    assert verify_core_tables(lake) == (9, [])


@pytest.mark.usefixtures("built_lake")
def test_verify_core_reports_core_files_that_have_no_record(lake: LakeStore):
    (lake.manifest_dir / "core_state.json").unlink()

    _, errors = verify_core_tables(lake)
    assert errors


def test_build_core_requires_clean_inputs_and_respects_lock(lake: LakeStore):
    with pytest.raises(CoreBuildFailed):
        build_core_tables(lake)

    lake.lock_path("silver_nfl").parent.mkdir(parents=True, exist_ok=True)
    lake.lock_path("silver_nfl").write_text("{}")
    with pytest.raises(LakeLocked):
        build_core_tables(lake)


def test_cli_build_core_exits_0_when_healthy_and_1_when_blocked(lake: LakeStore, run_cli):
    _populate_valid_clean_lake(lake)

    assert run_cli(lake.root_dir, "silver", "build", "nfl").exit_code == 0
    assert (lake.core_dir / "game.parquet").exists()
    assert lake.load_core_state() is not None

    _rewrite_clean(lake, "schedules", "games.parquet", pl.lit(99).alias("home_score"))

    assert run_cli(lake.root_dir, "silver", "build", "nfl").exit_code == 1


@pytest.mark.usefixtures("built_lake")
def test_a_core_built_by_other_code_is_told_apart(lake: LakeStore):
    assert core_was_built_by_this_code(lake.load_core_state())
    assert lake.load_core_state().code_sha256 == hash_core_code()

    lake.save_core_state(lake.load_core_state().model_copy(update={"code_sha256": "0" * 64}))

    assert not core_was_built_by_this_code(lake.load_core_state())


def test_core_state_in_the_form_an_earlier_build_core_wrote_is_refused(lake: LakeStore):
    lake.manifest_dir.mkdir(parents=True, exist_ok=True)
    (lake.manifest_dir / "core_state.json").write_text(
        '{"game": {"rows": 2, "files": {"silver/nfl/game.parquet": "abc"}, "built_at": "2026-11-24T18:17:54Z"}}',
        encoding="utf-8",
    )
    with pytest.raises(ValueError):
        lake.load_core_state()


def test_stale_starting_qb_and_wrong_rest_are_fixed_in_game(lake: LakeStore):
    _populate_valid_clean_lake(lake)
    _rewrite_clean(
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

    build_core_tables(lake)

    built_games = pl.read_parquet(lake.core_dir / "game.parquet")
    g1 = built_games.filter(pl.col("game_id") == GAME_1)
    g2_wk2 = built_games.filter(pl.col("game_id") == "2025_02_KC_BUF")
    assert g1["home_qb_id"].item() == "00-LVQB"
    assert g1["home_qb_name"].item() == "LV QB"
    assert g2_wk2["away_rest"].item() == 7


def test_cross_side_pfr_collision_refused_and_roster_name_rescues_snap(lake: LakeStore):
    _populate_valid_clean_lake(lake)
    players_path = lake.clean_file_path("players", "players.parquet")
    players = pl.read_parquet(players_path)
    def_player = players.filter(pl.col("gsis_id") == "00-KCOL1").with_columns(
        pl.lit("00-DEFCB").alias("gsis_id"),
        pl.lit("Def CB").alias("display_name"),
        pl.lit("CB").alias("position"),
        pl.lit(None, dtype=pl.String).alias("espn_id"),
    )
    players = pl.concat([players, def_player]).with_columns(
        pl.when(pl.col("gsis_id").is_in(["00-KCOL1", "00-OAKOL1"]))
        .then(pl.lit(None, dtype=pl.String))
        .otherwise(pl.col("pfr_id"))
        .alias("pfr_id")
    )
    players.write_parquet(players_path)

    rosters_path = lake.clean_file_path("weekly_rosters", "roster_weekly_2025.parquet")
    rosters = pl.read_parquet(rosters_path)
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
    pl.concat([rosters, oak_ol]).write_parquet(rosters_path)
    _rewrite_clean(
        lake,
        "snap_counts",
        "snap_counts_2025.parquet",
        pl.when(pl.col("pfr_player_id") == "OAKOl01")
        .then(pl.lit("OAK OL 1"))
        .otherwise(pl.col("player"))
        .alias("player"),
    )

    build_core_tables(lake)

    pg = pl.read_parquet(lake.core_dir / "player_game.parquet")
    assert pg.filter(pl.col("gsis_id") == "00-DEFCB").is_empty()
    assert pg.filter((pl.col("game_id") == GAME_1) & (pl.col("gsis_id") == "00-OAKOL1"))["offense_snaps"].to_list() == [
        60
    ]


def test_wind_outliers_broad_weather_text_and_missing_home_surface_are_fixed(lake: LakeStore):
    _populate_valid_clean_lake(lake)
    _rewrite_clean(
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
    _rewrite_clean(
        lake,
        "pbp",
        "play_by_play_2025.parquet",
        pl.when(pl.col("game_id") == GAME_1)
        .then(pl.lit("Cloudy Temp: 65° F, Wind: N/A 21 mph"))
        .otherwise(pl.lit("Cloudy Temp: 43° F, Wind: From SSE 71 mph"))
        .alias("weather"),
    )

    build_core_tables(lake)

    built_games = pl.read_parquet(lake.core_dir / "game.parquet")
    assert built_games.filter(pl.col("game_id") == GAME_1)["wind"].item() == 21
    assert built_games.filter(pl.col("game_id") == GAME_2)["wind"].item() is None
    assert built_games.filter(pl.col("game_id") == "2025_02_KC_OAK")["surface"].item() == "grass"


def test_snap_pct_above_one_clamped_and_zero_snap_rows_dropped(lake: LakeStore):
    _populate_valid_clean_lake(lake)
    stats_path = lake.clean_file_path("stats_player_week", "stats_player_week_2025.parquet")
    stats = pl.read_parquet(stats_path)
    zero_cols = words(
        """completions attempts passing_yards passing_tds passing_interceptions carries rushing_yards rushing_tds
        receptions targets receiving_yards receiving_tds"""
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

    build_core_tables(lake)

    pg = pl.read_parquet(lake.core_dir / "player_game.parquet")
    assert pg.filter((pl.col("game_id") == GAME_1) & (pl.col("gsis_id") == "00-LVQB"))["st_pct"].item() == 1.0
    assert pg.filter(pl.col("gsis_id") == "00-RESCUE").is_empty()
    no_snap_row = pg.filter((pl.col("game_id") == GAME_1) & (pl.col("gsis_id") == "00-INJONLY"))
    assert no_snap_row.select("offense_pct", "defense_pct", "st_pct").rows() == [(None, None, None)]


@pytest.mark.usefixtures("built_lake")
def test_a_publish_killed_before_its_record_was_saved_is_undone(lake: LakeStore):
    recorded_files = _hash_core_files(lake)
    shutil.copytree(lake.core_dir, lake.core_backup_dir)
    _change_a_value_no_check_reads(lake)

    recover_interrupted_core_publish(lake)

    assert _hash_core_files(lake) == recorded_files
    assert not lake.core_backup_dir.exists()


@pytest.mark.usefixtures("built_lake")
def test_a_publish_killed_at_another_point_keeps_the_recorded_tables(lake: LakeStore):
    recorded_files = _hash_core_files(lake)

    os.replace(lake.core_dir, lake.core_backup_dir)
    build_core_tables(lake, dry_run=True)
    assert not lake.core_dir.exists() and lake.core_backup_dir.exists()
    recover_interrupted_core_publish(lake)
    assert _hash_core_files(lake) == recorded_files and not lake.core_backup_dir.exists()

    shutil.copytree(lake.core_dir, lake.core_backup_dir)
    recover_interrupted_core_publish(lake)
    assert _hash_core_files(lake) == recorded_files and not lake.core_backup_dir.exists()


@pytest.mark.usefixtures("built_lake")
def test_verify_core_reports_a_file_in_core_that_is_no_table(lake: LakeStore):
    pl.read_parquet(lake.core_dir / "game.parquet").head(1).write_parquet(lake.core_dir / "stray.parquet")

    _, errors = verify_core_tables(lake, deep=False)
    assert errors


@pytest.mark.usefixtures("built_lake")
def test_vegas_implied_totals_and_vig_free_probabilities(lake: LakeStore):
    games = pl.read_parquet(lake.core_dir / "game.parquet")
    game1 = games.filter(pl.col("game_id") == GAME_1).row(0, named=True)
    raw_home = 100.0 / 240.0
    raw_away = 160.0 / 260.0
    expected_home_prob = raw_home / (raw_home + raw_away)
    assert game1["home_implied_total"] == pytest.approx(21.0)
    assert game1["away_implied_total"] == pytest.approx(24.5)
    assert game1["home_vig_free_win_probability"] == pytest.approx(expected_home_prob)
    assert game1["away_vig_free_win_probability"] == pytest.approx(1.0 - expected_home_prob)

    team_games = pl.read_parquet(lake.core_dir / "team_game.parquet")
    lv_row = team_games.filter((pl.col("game_id") == GAME_1) & (pl.col("team") == "LV")).row(0, named=True)
    assert lv_row["team_implied_total"] == pytest.approx(21.0)
    assert lv_row["opponent_implied_total"] == pytest.approx(24.5)
    assert lv_row["team_vig_free_win_probability"] == pytest.approx(expected_home_prob)


def test_fumble_recovery_td_split_and_points_allowed_excluding_offense(lake: LakeStore):
    _populate_valid_clean_lake(lake)

    sched_path = lake.clean_file_path("schedules", "games.parquet")
    pl.read_parquet(sched_path).with_columns(
        pl.when(pl.col("game_id") == GAME_1).then(pl.lit(21)).otherwise(pl.col("home_score")).alias("home_score"),
        pl.when(pl.col("game_id") == GAME_1).then(pl.lit(27)).otherwise(pl.col("away_score")).alias("away_score"),
    ).write_parquet(sched_path)

    team_stats_path = lake.clean_file_path("stats_team_week", "stats_team_week_2025.parquet")
    pl.read_parquet(team_stats_path).with_columns(
        pl.when((pl.col("game_id") == GAME_1) & (pl.col("team") == "OAK"))
        .then(pl.lit(3))
        .otherwise(pl.col("pat_made"))
        .alias("pat_made"),
        pl.when(pl.col("game_id") == GAME_1)
        .then(pl.lit(1))
        .otherwise(pl.col("fumble_recovery_tds"))
        .alias("fumble_recovery_tds"),
    ).write_parquet(team_stats_path)

    player_stats_path = lake.clean_file_path("stats_player_week", "stats_player_week_2025.parquet")
    pl.read_parquet(player_stats_path).with_columns(
        pl.when((pl.col("game_id") == GAME_1) & (pl.col("player_id").is_in(["00-KCWR", "00-LVRB"])))
        .then(pl.lit(1))
        .otherwise(pl.col("fumble_recovery_tds"))
        .alias("fumble_recovery_tds"),
    ).write_parquet(player_stats_path)

    pbp_path = lake.clean_file_path("pbp", "play_by_play_2025.parquet")
    existing_pbp = pl.read_parquet(pbp_path)
    extra_plays = pl.concat([existing_pbp.head(1)] * 4).with_columns(
        pl.Series("play_id", [5.0, 6.0, 7.0, 8.0]),
        pl.Series("order_sequence", [5.0, 6.0, 7.0, 8.0]),
        pl.Series("posteam", ["KC", "KC", None, "OAK"]),
        pl.Series("defteam", ["OAK", "OAK", None, "KC"]),
        pl.Series("play_type", ["run", "pass", "no_play", "extra_point"]),
        pl.Series("qb_dropback", [0.0, 1.0, 0.0, 0.0]),
        pl.Series("passing_yards", [0.0, 0.0, 0.0, 0.0]),
        pl.Series("rushing_yards", [0.0, 0.0, 0.0, 0.0]),
        pl.Series("lateral_rushing_yards", [0.0, 0.0, 0.0, 0.0]),
        pl.Series("pass_touchdown", [0, 0, 0, 0]),
        pl.Series("rush_touchdown", [0, 0, 0, 0]),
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
    _write_ftn_charting_of_every_play(lake)

    build_core_tables(lake)

    pg = pl.read_parquet(lake.core_dir / "player_game.parquet").filter(pl.col("game_id") == GAME_1)
    kc_wr = pg.filter(pl.col("gsis_id") == "00-KCWR").row(0, named=True)
    lv_rb = pg.filter(pl.col("gsis_id") == "00-LVRB").row(0, named=True)
    assert (kc_wr["offensive_fumble_recovery_tds"], kc_wr["defensive_fumble_recovery_tds"]) == (1, 0)
    assert (lv_rb["offensive_fumble_recovery_tds"], lv_rb["defensive_fumble_recovery_tds"]) == (0, 1)

    tg = pl.read_parquet(lake.core_dir / "team_game.parquet").filter(pl.col("game_id") == GAME_1)
    kc_team = tg.filter(pl.col("team") == "KC").row(0, named=True)
    lv_team = tg.filter(pl.col("team") == "LV").row(0, named=True)
    assert kc_team["opponent_defensive_td_points"] == 6
    assert kc_team["points_allowed_excluding_offense"] == 15
    assert kc_team["offensive_fumble_recovery_tds"] == 1
    assert kc_team["defensive_fumble_recovery_tds"] == 0
    assert lv_team["offensive_fumble_recovery_tds"] == 0
    assert lv_team["defensive_fumble_recovery_tds"] == 1
    assert lv_team["opponent_defensive_td_points"] == 0
    assert lv_team["points_allowed_excluding_offense"] == 27


def test_build_core_publishes_a_touchdown_returned_after_the_kicking_teams_fumble(lake: LakeStore):
    _populate_valid_clean_lake(lake)
    _rewrite_clean(
        lake,
        "schedules",
        "games.parquet",
        pl.when(pl.col("game_id") == GAME_1).then(pl.lit(27)).otherwise(pl.col("away_score")).alias("away_score"),
    )
    _rewrite_clean(
        lake,
        "stats_team_week",
        "stats_team_week_2025.parquet",
        pl.when((pl.col("game_id") == GAME_1) & (pl.col("team") == "KC"))
        .then(pl.lit(1))
        .otherwise(pl.col("fumble_recovery_tds"))
        .alias("fumble_recovery_tds"),
    )
    _rewrite_clean(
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
    blocked_punt_returned_after_the_punters_fumble = plays.head(1).with_columns(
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
    pl.concat([plays, blocked_punt_returned_after_the_punters_fumble]).write_parquet(pbp_path)
    _write_ftn_charting_of_every_play(lake)

    build_core_tables(lake)

    kc_team = (
        pl.read_parquet(lake.core_dir / "team_game.parquet")
        .filter((pl.col("game_id") == GAME_1) & (pl.col("team") == "KC"))
        .row(0, named=True)
    )
    kc_returner = (
        pl.read_parquet(lake.core_dir / "player_game.parquet")
        .filter((pl.col("game_id") == GAME_1) & (pl.col("gsis_id") == "00-KCRB"))
        .row(0, named=True)
    )
    for row in (kc_team, kc_returner):
        assert (
            row["fumble_recovery_tds"],
            row["offensive_fumble_recovery_tds"],
            row["defensive_fumble_recovery_tds"],
        ) == (1, 0, 0)


def test_game_depth_chart_takes_the_last_whole_snapshot_before_kickoff(lake: LakeStore):
    _populate_valid_clean_lake(lake)

    players_path = lake.clean_file_path("players", "players.parquet")
    players = pl.read_parquet(players_path)
    kicker_player = players.head(1).with_columns(
        pl.lit("00-LVK").alias("gsis_id"),
        pl.lit("LV K").alias("display_name"),
        pl.lit("K").alias("position"),
        pl.lit("OAK").alias("latest_team"),
        pl.lit("OAK").alias("draft_team"),
        pl.lit("LvK000").alias("pfr_id"),
        pl.lit(None, dtype=pl.String).alias("espn_id"),
    )
    pl.concat([players, kicker_player]).write_parquet(players_path)

    roster_path = lake.clean_file_path("weekly_rosters", "roster_weekly_2025.parquet")
    rosters = pl.read_parquet(roster_path)
    kicker_roster = rosters.head(1).with_columns(
        pl.lit("00-LVK").alias("gsis_id"),
        pl.lit("7001").alias("espn_id"),
        pl.lit("LV K").alias("full_name"),
        pl.lit("LvK000").alias("pfr_id"),
        pl.lit("K").alias("position"),
        pl.lit("K").alias("depth_chart_position"),
        pl.lit(2).alias("jersey_number"),
    )
    pl.concat([rosters, kicker_roster], how="vertical_relaxed").write_parquet(roster_path)

    snap_path = lake.clean_file_path("depth_charts_snapshot", "depth_charts_2025.parquet")
    snaps = pl.read_parquet(snap_path)
    whole_pre_kickoff_dt = "2025-09-07T15:00:00Z"
    truncated_later_dt = "2025-09-07T15:30:00Z"
    post_kickoff_dt = "2025-09-07T17:30:00Z"
    extra_snaps = pl.DataFrame(
        {
            "dt": [whole_pre_kickoff_dt] * 4 + [truncated_later_dt, post_kickoff_dt],
            "team": ["OAK"] * 6,
            "gsis_id": ["", "00-LVRB", "", "", "00-LVQB", "00-LVK"],
            "espn_id": ["7001", "1002", "8001", "8002", "1001", "7001"],
            "player_name": ["", "LV RB", "LV TE", "LV MLB", "LV QB", "Post Kickoff K"],
            "pos_grp_id": ["3", "1", "1", "2", "1", "3"],
            "pos_grp": ["Special Teams", "Offense", "Offense", "Base 4-3 D", "Offense", "Special Teams"],
            "pos_id": ["30", "11", "12", "40", "10", "30"],
            "pos_name": ["Placekicker", "Running Back", "Tight End", "Middle Linebacker", "Quarterback", "Placekicker"],
            "pos_abb": ["PK", "RB", "TE", "MLB", "QB", "PK"],
            "pos_slot": [1, 1, 1, 1, 1, 1],
            "pos_rank": [1, 1, 1, 1, 1, 1],
        }
    )
    pl.concat([snaps, extra_snaps]).write_parquet(snap_path)

    week_path = lake.clean_file_path("depth_charts_week", "depth_charts_2025.parquet")
    week_dc = pl.read_parquet(week_path)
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
    pl.concat([week_dc, kc_k_pk], how="vertical_relaxed").write_parquet(week_path)

    build_core_tables(lake)

    snap_core = pl.read_parquet(lake.core_dir / "depth_chart_snapshot.parquet")
    assert "dt" not in snap_core.columns
    pre_k = snap_core.filter(
        (pl.col("espn_id") == "7001") & (pl.col("snapshot_utc") == datetime(2025, 9, 7, 15, 0, tzinfo=UTC))
    ).row(0, named=True)
    assert pre_k["gsis_id"] == "00-LVK"
    assert pre_k["full_name"] == "LV K"
    assert pre_k["depth_position"] == "K"
    assert pre_k["pos_rank"] == 1

    week_core = pl.read_parquet(lake.core_dir / "depth_chart_week.parquet")
    assert week_core.filter(pl.col("depth_position") == "PK").height == 0
    assert (
        week_core.filter(
            (pl.col("team") == "KC") & (pl.col("formation") == "Special Teams") & (pl.col("depth_position") == "K")
        ).height
        == 1
    )

    game_dc = pl.read_parquet(lake.core_dir / "game_depth_chart.parquet")
    lv_game_dc = game_dc.filter((pl.col("game_id") == GAME_1) & (pl.col("team") == "LV"))
    assert lv_game_dc.height == 6
    assert set(lv_game_dc["source_kind"].to_list()) == {"snapshot"}
    assert "K" in lv_game_dc["depth_position"].to_list()
    assert lv_game_dc.filter(pl.col("gsis_id") == "00-LVK")["full_name"].item() == "LV K"

    kc_st_k = game_dc.filter(
        (pl.col("game_id") == GAME_1)
        & (pl.col("team") == "KC")
        & (pl.col("formation") == "Special Teams")
        & (pl.col("depth_position") == "K")
    )
    assert kc_st_k.height == 1


def test_two_quarterbacks_listed_first_on_a_chart_are_judged_the_same_in_any_row_order(
    league_build: LeagueBuild, tmp_path: Path
):
    lake = league_build.copy_to(tmp_path).lake
    chart_path = lake.core_dir / "game_depth_chart.parquet"
    chart = pl.read_parquet(chart_path)
    weekly_second_quarterback = (
        (pl.col("source_kind") == "weekly") & (pl.col("depth_position") == "QB") & (pl.col("depth_rank") == 2)
    )
    both_listed_first = chart.with_columns(
        pl.when(weekly_second_quarterback)
        .then(1)
        .otherwise(pl.col("depth_rank"))
        .cast(chart.schema["depth_rank"])
        .alias("depth_rank")
    )
    place = ["game_id", "team", "formation", "depth_position", "pos_slot", "depth_rank"]
    for higher_id_first in (False, True):
        both_listed_first.sort([*place, "gsis_id"], descending=[*[False] * len(place), higher_id_first]).write_parquet(
            chart_path
        )
        assert verify_core_tables(lake)[1] == [], higher_id_first


def test_play_gates_was_pressure_and_ftn_read_thrown_and_cleans_injury_labels(lake: LakeStore):
    _populate_valid_clean_lake(lake)

    part_path = lake.clean_file_path("pbp_participation", "pbp_participation_2025.parquet")
    part = pl.read_parquet(part_path)
    run_part = part.with_columns(pl.lit(2.0).alias("play_id"), pl.lit(True).alias("was_pressure"))
    pl.concat([part, run_part]).write_parquet(part_path)

    inj_path = lake.clean_file_path("injuries", "injuries_2025.parquet")
    pl.read_parquet(inj_path).with_columns(
        pl.Series("report_primary_injury", ["--", "Knee"]),
        pl.Series("report_secondary_injury", ["- Resting Veteran", None]),
        pl.Series("practice_primary_injury", ["Not injury related - resting p", "Knee"]),
        pl.Series("practice_secondary_injury", ["right Shoulder", None]),
    ).write_parquet(inj_path)

    build_core_tables(lake)

    plays = pl.read_parquet(lake.core_dir / "play" / "play_2025.parquet").filter(pl.col("game_id") == GAME_1)
    run_play = plays.filter(pl.col("play_id") == 2).row(0, named=True)
    pass_play = plays.filter(pl.col("play_id") == 1).row(0, named=True)
    assert run_play["play_type"] == "run"
    assert run_play["was_pressure"] is None
    assert run_play["ftn_read_thrown"] is None
    assert pass_play["was_pressure"] is False
    assert pass_play["ftn_read_thrown"] == "x"

    lv_status = (
        pl.read_parquet(lake.core_dir / "player_week_availability.parquet")
        .filter(pl.col("gsis_id") == "00-LVQB")
        .row(0, named=True)
    )
    assert lv_status["report_primary_injury"] is None
    assert lv_status["report_secondary_injury"] == "Resting Veteran"
    assert lv_status["practice_primary_injury"] == "Not injury related - resting player"


@pytest.mark.usefixtures("built_lake")
def test_recent_missing_game_defers_core_build_and_leaves_published_core_untouched(lake: LakeStore):
    published_hashes = _hash_core_files(lake)

    sched_path = lake.clean_file_path("schedules", "games.parquet")
    games = pl.read_parquet(sched_path)
    recent_missing = games.tail(1).with_columns(
        pl.lit("2025_23_KC_OAK").alias("game_id"),
        pl.lit("2026-02-09").alias("gameday"),
        pl.lit("OAK").alias("home_team"),
        pl.lit("KC").alias("away_team"),
        pl.lit(20).alias("home_score"),
        pl.lit(17).alias("away_score"),
    )
    pl.concat([games, recent_missing], how="vertical_relaxed").write_parquet(sched_path)

    with pytest.raises(CoreBuildDeferred):
        build_core_tables(lake, as_of_date=date(2026, 2, 10))
    assert _hash_core_files(lake) == published_hashes

    with pytest.raises(CoreBuildFailed):
        build_core_tables(lake, as_of_date=date(2026, 2, 15))
    assert _hash_core_files(lake) == published_hashes


@pytest.mark.usefixtures("built_lake")
def test_build_core_fails_on_a_game_ftn_lacks_after_60_days_and_verify_judges_as_of_the_day_the_build_started(
    lake: LakeStore,
):
    ftn_path = lake.clean_file_path("ftn_charting", "ftn_charting_2025.parquet")
    pl.read_parquet(ftn_path).filter(pl.col("nflverse_game_id") != GAME_2).write_parquet(ftn_path)

    assert build_core_tables(lake, as_of_date=date(2026, 4, 9)).published
    published_after_midnight = {"run_id": "core_20260409T235930Z_0000", "built_at": "2026-04-10T00:01:10Z"}
    lake.save_core_state(lake.load_core_state().model_copy(update=published_after_midnight))
    assert verify_core_tables(lake) == (9, [])
    started_after_midnight = {"run_id": "core_20260410T000010Z_0000"}
    lake.save_core_state(lake.load_core_state().model_copy(update=started_after_midnight))
    checked_files, errors = verify_core_tables(lake)
    assert checked_files == 9 and [error.partition(" ")[0] for error in errors] == ["clean_ftn_covers_played_games"]

    published_hashes = _hash_core_files(lake)
    with pytest.raises(CoreBuildFailed) as failure:
        build_core_tables(lake, as_of_date=date(2026, 4, 10))
    assert {outcome.name for outcome in failure.value.report.errors} == {"clean_ftn_covers_played_games"}
    assert _hash_core_files(lake) == published_hashes


def test_sync_rebuilds_a_damaged_core_and_says_when_a_build_is_only_deferred(lake: LakeStore, tmp_path: Path, run_cli):
    _populate_valid_clean_lake(lake)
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
                    "schedules": {"release": "schedules", "file_pattern": "games.parquet", "key": ["game_id"]},
                },
            }
        )
    )

    assert run_cli(lake.root_dir, "sync", "--catalog", str(catalog_path), source_dir=upstream_dir).exit_code == 0
    assert core_needs_rebuild(lake) is None
    assert verify_core_tables(lake) == (9, [])

    (lake.core_dir / "game.parquet").unlink()
    assert core_needs_rebuild(lake) is not None
    assert run_cli(lake.root_dir, "sync", "--catalog", str(catalog_path), source_dir=upstream_dir).exit_code == 0
    assert core_needs_rebuild(lake) is None
    assert verify_core_tables(lake) == (9, [])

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
    deferred_stderr = deferred.stderr.splitlines()
    assert any(re.match(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z DEFERRED ", line) for line in deferred_stderr)
    assert _hash_core_files(lake) == published_hashes

    (lake.core_dir / "game.parquet").unlink()
    assert run_cli(lake.root_dir, "sync", "--catalog", str(catalog_path), source_dir=upstream_dir).exit_code == 1


def test_stray_parquet_in_clean_pbp_blocks_core_build(lake: LakeStore):
    _populate_valid_clean_lake(lake)
    shutil.copyfile(
        lake.clean_file_path("pbp", "play_by_play_2025.parquet"),
        lake.clean_file_path("pbp", "play_by_play_copy.parquet"),
    )

    with pytest.raises(CoreBuildFailed):
        build_core_tables(lake)

    assert not lake.core_dir.exists()


def test_a_published_build_records_its_quality_report_and_a_dry_run_records_none(lake: LakeStore, run_cli):
    _populate_valid_clean_lake(lake)

    build_core_tables(lake, dry_run=True)
    assert lake.load_quality_report() is None

    first_summary = build_core_tables(lake)
    report = lake.load_quality_report()
    assert report is not None and report.run_id == first_summary.run_id
    assert {check.name for check in report.checks} == {outcome.name for outcome in first_summary.report.outcomes}
    assert set(report.table_profiles) == set(first_summary.row_counts_by_table)
    for spec in CORE_TABLE_SPECS:
        profile = report.table_profiles[spec.name]
        assert set(profile.null_rates) == set(spec.null_rate_columns)
        if spec.name in {"player", "depth_chart_snapshot"}:
            assert profile.season_min is None and profile.season_max is None
            assert profile.latest_season is None
            assert profile.null_rates_since_2016 == {}
            assert profile.null_rates_latest_season == {}
        else:
            assert profile.latest_season == 2025
            assert set(profile.null_rates_since_2016) == set(spec.null_rate_columns)
            assert set(profile.null_rates_latest_season) == set(spec.null_rate_columns)
    assert (report.table_profiles["game"].season_min, report.table_profiles["game"].season_max) == (2025, 2025)
    assert report.table_profiles["game"].null_rates["kickoff_utc"] == 0.0
    assert report.table_changes is None

    _rewrite_clean(lake, "schedules", "games.parquet", pl.lit("Renamed Stadium").alias("stadium"))
    second_summary = build_core_tables(lake)
    second_report = lake.load_quality_report()
    assert second_report is not None and second_report.run_id == second_summary.run_id
    assert second_report.table_changes is not None
    assert second_report.table_changes["game"].changed_columns == {"stadium": 2}
    assert second_report.table_changes["team_game"].changed_rows == 0

    (lake.manifest_dir / "quality_report.json").write_text("{damaged", encoding="utf-8")
    with pytest.raises(ValueError):
        lake.load_quality_report()
    assert run_cli(lake.root_dir, "status").exit_code == 0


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
    for table in (player, player_game, availability):
        assert not upstream_names & set(table.columns)


def test_a_change_line_keeps_the_longest_table_name_apart_from_its_row_count():
    longest_name = max(CORE_TABLE_NAMES, key=len)
    for change in (
        TableChange(longest_name, rows_before=495417, rows_after=495417),
        TableChange(longest_name, rows_after=495417, added_rows=495417),
        TableChange(longest_name, not_compared="its key changed"),
    ):
        assert format_table_change(change).split()[0] == longest_name


def test_missing_profiled_column_blocks_core_build(lake: LakeStore):
    _populate_valid_clean_lake(lake)
    pbp_path = lake.clean_file_path("pbp", "play_by_play_2025.parquet")
    pl.read_parquet(pbp_path).drop("epa").write_parquet(pbp_path)

    for dry_run in (True, False):
        with pytest.raises(CoreBuildFailed):
            build_core_tables(lake, dry_run=dry_run)
    assert not lake.core_dir.exists()


@pytest.mark.usefixtures("built_lake")
def test_build_core_logs_elapsed_progress_for_checks_tables_and_diffs(lake: LakeStore, run_cli):
    dry_run = run_cli(lake.root_dir, "silver", "build", "nfl", "--dry-run")
    assert dry_run.exit_code == 0
    progress_lines = dry_run.stderr.splitlines()

    assert all(
        re.match(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z \[(?:INFO|WARNING)\] ", line) for line in progress_lines
    )
    timed_lines = [line for line in progress_lines if re.search(r"\d+\.\d+s", line)]
    for spec in CORE_TABLE_SPECS:
        assert any(f"silver_nfl/{spec.name}" in line and re.search(r"\d+\.\d+s", line) for line in timed_lines)
    assert len(timed_lines) >= len(CORE_TABLE_SPECS) + 4


@pytest.mark.usefixtures("built_lake")
def test_status_names_changed_clean_inputs_and_core_recovery_returns_note(lake: LakeStore, tmp_path: Path, run_cli):
    catalog_path = tmp_path / "datasets.yml"
    catalog_path.write_text(
        (Path(__file__).parents[1] / "catalog" / "datasets.yml").read_text(encoding="utf-8"), encoding="utf-8"
    )

    core_files = [path for path in lake.core_dir.rglob("*.parquet")]
    shutil.copytree(lake.core_dir, lake.core_backup_dir)
    leftover_note = recover_interrupted_core_publish(lake)
    assert leftover_note is not None and "_silver_nfl_backup" in leftover_note and not lake.core_backup_dir.exists()

    shutil.copytree(lake.core_dir, lake.core_backup_dir)
    core_files[0].write_bytes(b"corrupted")
    restored_note = recover_interrupted_core_publish(lake)
    assert restored_note is not None and "_silver_nfl_backup" in restored_note and not lake.core_backup_dir.exists()

    inj_path = lake.clean_file_path("injuries", "injuries_2025.parquet")
    injuries = pl.read_parquet(inj_path)
    injuries.with_columns(pl.lit("OUT").alias("report_status")).write_parquet(inj_path)

    status = run_cli(lake.root_dir, "status", "--catalog", str(catalog_path))
    assert status.exit_code == 0
    assert "bronze/nflverse/clean/injuries/injuries_2025.parquet" in status.stdout


@pytest.mark.usefixtures("built_lake")
def test_sync_publishes_core_after_partial_update_failure_and_logs_recovery_notes(
    lake: LakeStore, tmp_path: Path, run_cli
):
    upstream_dir = tmp_path / "upstream"
    full_catalog = yaml.safe_load((Path(__file__).parents[1] / "catalog" / "datasets.yml").read_text(encoding="utf-8"))
    datasets = {
        name: spec
        for name, spec in full_catalog["datasets"].items()
        if (lake.clean_dir / name).exists() or name == "expected_fantasy_points_week"
    }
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

    pl.DataFrame({"game_id": [GAME_1, GAME_1], "player_id": ["00-LVWR", "00-LVWR"]}).write_parquet(
        upstream_dir / "latest-data" / "ep_weekly_2025.parquet"
    )
    sched_path = upstream_dir / "schedules" / "games.parquet"
    pl.read_parquet(sched_path).with_columns(pl.lit("Updated Stadium").alias("stadium")).write_parquet(sched_path)

    catalog_path = tmp_path / "datasets.yml"
    catalog_path.write_text(yaml.safe_dump({"default_repo": "example/repo", "datasets": datasets}), encoding="utf-8")

    exited = subprocess.Popen([sys.executable, "-c", "pass"])
    exited.wait()
    lake.lock_path("nflverse").parent.mkdir(parents=True, exist_ok=True)
    lake.lock_path("nflverse").write_text(
        json.dumps({"pid": exited.pid, "started": "2026-01-01T00:00:00Z", "host": socket.gethostname()})
    )
    shutil.copytree(lake.core_dir, lake.core_backup_dir)

    sync = run_cli(lake.root_dir, "sync", "--catalog", str(catalog_path), source_dir=upstream_dir)
    assert sync.exit_code == 1
    run_record = lake.load_run_records()[-1]
    assert run_record["status"] == "failed"
    assert "schedules/games.parquet" in run_record["published_files"]
    assert len(run_record["notes"]) == 1
    assert any(str(exited.pid) in note for note in run_record["notes"])
    assert any("_silver_nfl_backup" in line for line in sync.stderr.splitlines())
    assert not lake.core_backup_dir.exists()
    assert run_record["run_id"] in sync.stdout and str(exited.pid) in sync.stdout
    assert pl.read_parquet(lake.core_dir / "game.parquet")["stadium"].unique().to_list() == ["Updated Stadium"]
    assert verify_core_tables(lake) == (9, [])


def test_quality_report_separates_all_era_since_2016_and_latest_season_null_rates(lake: LakeStore):
    _populate_valid_clean_lake(lake)

    sched_path = lake.clean_file_path("schedules", "games.parquet")
    base_sched = pl.read_parquet(sched_path).with_columns(pl.lit(59).alias("temp"), pl.lit(8).alias("wind"))
    game_1_sched = base_sched.filter(pl.col("game_id") == GAME_1)
    game_2_sched = base_sched.filter(pl.col("game_id") == GAME_2)

    games_2015 = pl.concat([game_1_sched] * 256).with_columns(
        pl.Series("game_id", [f"2015_{w}_KC_OAK" for w in range(101, 357)]),
        pl.lit(2015, dtype=base_sched.schema["season"]).alias("season"),
        pl.Series("week", list(range(101, 357)), dtype=base_sched.schema["week"]),
        pl.lit("2015-09-13").alias("gameday"),
        pl.lit(0, dtype=base_sched.schema["home_rest"]).alias("home_rest"),
        pl.lit(0, dtype=base_sched.schema["away_rest"]).alias("away_rest"),
        pl.lit(None, dtype=base_sched.schema["temp"]).alias("temp"),
        pl.lit(None, dtype=base_sched.schema["wind"]).alias("wind"),
    )
    extra_2025_games = pl.concat([game_1_sched] * 271).with_columns(
        pl.Series("game_id", [f"2025_{w}_KC_OAK" for w in range(101, 372)]),
        pl.Series("week", list(range(101, 372)), dtype=base_sched.schema["week"]),
        pl.lit("2025-09-14").alias("gameday"),
        pl.lit(0, dtype=base_sched.schema["home_rest"]).alias("home_rest"),
        pl.lit(0, dtype=base_sched.schema["away_rest"]).alias("away_rest"),
    )
    games_2026 = pl.concat([game_1_sched, game_2_sched]).with_columns(
        pl.Series("game_id", ["2026_01_KC_OAK", "2026_22_LAR_BUF"]),
        pl.lit(2026, dtype=base_sched.schema["season"]).alias("season"),
        pl.Series("gameday", ["2026-09-06", "2027-02-07"]),
        pl.Series("temp", [None, 59], dtype=base_sched.schema["temp"]),
    )
    pl.concat([base_sched, games_2015, extra_2025_games, games_2026]).write_parquet(sched_path)

    def _clone_from_frame(
        source: pl.DataFrame,
        season_value: int,
        game_ids: list[str],
        weeks: list[int] | None = None,
        *,
        drop_game_2: bool = True,
        extra_exprs: list[pl.Expr] | None = None,
    ) -> pl.DataFrame:
        gid_col = "nflverse_game_id" if "nflverse_game_id" in source.columns else "game_id"
        if drop_game_2 and gid_col in source.columns:
            source = source.filter(pl.col(gid_col) == GAME_1)
        elif drop_game_2 and "week" in source.columns:
            source = source.filter(pl.col("week") == 1)
        chunks = []
        for idx, gid in enumerate(game_ids):
            chunk = source
            updates: list[pl.Expr] = []
            if gid_col in source.columns:
                if drop_game_2:
                    updates.append(pl.lit(gid).alias(gid_col))
                else:
                    updates.append(
                        pl.when(pl.col(gid_col) == GAME_1)
                        .then(pl.lit("2026_01_KC_OAK"))
                        .otherwise(pl.lit("2026_22_LAR_BUF"))
                        .alias(gid_col)
                    )
            if "season" in source.columns:
                updates.append(pl.lit(season_value, dtype=source.schema["season"]).alias("season"))
            if weeks is not None and "week" in source.columns:
                updates.append(pl.lit(weeks[idx], dtype=source.schema["week"]).alias("week"))
            if extra_exprs:
                updates.extend(extra_exprs)
            if updates:
                chunk = chunk.with_columns(updates)
            chunks.append(chunk)
        return pl.concat(chunks)

    game_ids_2015 = [f"2015_{w}_KC_OAK" for w in range(101, 357)]
    weeks_2015 = list(range(101, 357))
    game_ids_2025_extra = [f"2025_{w}_KC_OAK" for w in range(101, 372)]
    weeks_2025_extra = list(range(101, 372))

    for dataset, prefix in (
        ("stats_team_week", "stats_team_week"),
        ("stats_player_week", "stats_player_week"),
        ("snap_counts", "snap_counts"),
    ):
        base_2025 = pl.read_parquet(lake.clean_file_path(dataset, f"{prefix}_2025.parquet"))
        write_clean(
            lake,
            dataset,
            f"{prefix}_2015.parquet",
            _clone_from_frame(base_2025, 2015, game_ids_2015, weeks_2015),
        )
        extra_2025 = _clone_from_frame(base_2025, 2025, game_ids_2025_extra, weeks_2025_extra)
        pl.concat([base_2025, extra_2025]).write_parquet(lake.clean_file_path(dataset, f"{prefix}_2025.parquet"))
        write_clean(
            lake,
            dataset,
            f"{prefix}_2026.parquet",
            _clone_from_frame(base_2025, 2026, ["2026_01_KC_OAK"], drop_game_2=False),
        )

    base_pbp_2025 = pl.read_parquet(lake.clean_file_path("pbp", "play_by_play_2025.parquet"))
    write_clean(
        lake,
        "pbp",
        "play_by_play_2015.parquet",
        _clone_from_frame(
            base_pbp_2025,
            2015,
            game_ids_2015,
            weeks_2015,
            extra_exprs=[pl.lit("2015-09-13").alias("game_date"), pl.lit(None, dtype=pl.Float64).alias("epa")],
        ),
    )
    extra_pbp_2025 = _clone_from_frame(
        base_pbp_2025,
        2025,
        game_ids_2025_extra,
        weeks_2025_extra,
        extra_exprs=[pl.lit("2025-09-14").alias("game_date")],
    )
    pl.concat([base_pbp_2025, extra_pbp_2025]).write_parquet(lake.clean_file_path("pbp", "play_by_play_2025.parquet"))
    pbp_2026 = base_pbp_2025.with_columns(
        pl.when(pl.col("game_id") == GAME_1)
        .then(pl.lit("2026_01_KC_OAK"))
        .otherwise(pl.lit("2026_22_LAR_BUF"))
        .alias("game_id"),
        pl.lit(2026, dtype=base_pbp_2025.schema["season"]).alias("season"),
        pl.when(pl.col("game_id") == GAME_1)
        .then(pl.lit("2026-09-06"))
        .otherwise(pl.lit("2027-02-07"))
        .alias("game_date"),
        pl.when((pl.col("game_id") == GAME_1) & (pl.col("play_id") == 1.0))
        .then(pl.lit(None, dtype=pl.Float64))
        .otherwise(pl.col("epa"))
        .alias("epa"),
    )
    write_clean(lake, "pbp", "play_by_play_2026.parquet", pbp_2026)
    ftn_2025_path = lake.clean_file_path("ftn_charting", "ftn_charting_2025.parquet")
    base_ftn_2025 = pl.read_parquet(ftn_2025_path)
    pl.concat([base_ftn_2025, _clone_from_frame(base_ftn_2025, 2025, game_ids_2025_extra)]).write_parquet(ftn_2025_path)
    write_clean(
        lake,
        "ftn_charting",
        "ftn_charting_2026.parquet",
        _clone_from_frame(base_ftn_2025, 2026, ["2026_01_KC_OAK"], drop_game_2=False),
    )

    part_2025_path = lake.clean_file_path("pbp_participation", "pbp_participation_2025.parquet")
    part_template = pl.read_parquet(part_2025_path).head(1)
    part_rows_2025 = [
        part_template.with_columns(
            pl.lit(gid).alias("nflverse_game_id"),
            pl.lit(pid).alias("play_id"),
            pl.lit("1 RB, 1 TE, 3 WR" if pid in (1.0, 2.0) else "1 RB, 2 TE, 2 WR").alias("offense_personnel"),
            pl.lit("4 DL, 2 LB, 5 DB").alias("defense_personnel"),
        )
        for gid, pids in [(GAME_1, (1.0, 2.0, 3.0, 4.0)), (GAME_2, (1.0, 2.0))]
        + [(gid, (1.0, 2.0, 3.0, 4.0)) for gid in game_ids_2025_extra]
        for pid in pids
    ]
    pl.concat(part_rows_2025).write_parquet(part_2025_path)

    rosters_path = lake.clean_file_path("weekly_rosters", "roster_weekly_2025.parquet")
    rosters_base = pl.read_parquet(rosters_path)
    roster_template = rosters_base.head(1)
    oak_kc_players = [
        ("OAK", "00-LVQB", "LvQb00", "QB", "LV QB"),
        ("OAK", "00-LVRB", "LvRb00", "RB", "LV RB"),
        ("OAK", "00-LVWR", "LvWr00", "WR", "LV WR"),
        ("KC", "00-KCQB", "KcQb00", "QB", "KC QB"),
        ("KC", "00-KCRB", "KcRb00", "RB", "KC RB"),
        ("KC", "00-KCWR", "KcWr00", "WR", "KC WR"),
    ] + [
        (team_code, f"00-{team_code}OL{slot}", f"{team_code}Ol0{slot}", "OL", f"{team_code} OL {slot}")
        for team_code in ("OAK", "KC")
        for slot in range(1, 9)
    ]
    all_weeks_2025 = [1] + weeks_2025_extra
    roster_2025_rows = [
        roster_template.with_columns(
            pl.lit(w, dtype=rosters_base.schema["week"]).alias("week"),
            pl.lit("REG").alias("game_type"),
            pl.lit(team_code).alias("team"),
            pl.lit(gsis_id).alias("gsis_id"),
            pl.lit(pfr_id).alias("pfr_id"),
            pl.lit(pos).alias("position"),
            pl.lit(pos).alias("depth_chart_position"),
            pl.lit(full_name).alias("full_name"),
            pl.lit(None, dtype=rosters_base.schema["espn_id"]).alias("espn_id"),
        )
        for w in all_weeks_2025
        for team_code, gsis_id, pfr_id, pos, full_name in oak_kc_players
    ]
    sb_roster_rows = [
        roster_template.with_columns(
            pl.lit(22, dtype=rosters_base.schema["week"]).alias("week"),
            pl.lit("SB").alias("game_type"),
            pl.lit(team_code).alias("team"),
            pl.lit(f"00-{short}{pos}").alias("gsis_id"),
            pl.lit(f"{short.title()}{pos.title()}00").alias("pfr_id"),
            pl.lit(pos).alias("position"),
            pl.lit(pos).alias("depth_chart_position"),
            pl.lit(f"{short} {pos}").alias("full_name"),
            pl.lit(None, dtype=rosters_base.schema["espn_id"]).alias("espn_id"),
        )
        for team_code, short in (("BUF", "BUF"), ("LAR", "LA"))
        for pos in ("QB", "RB", "WR")
    ] + [
        roster_template.with_columns(
            pl.lit(22, dtype=rosters_base.schema["week"]).alias("week"),
            pl.lit("SB").alias("game_type"),
            pl.lit(team_code).alias("team"),
            pl.lit(f"00-{team_code}OL{slot}").alias("gsis_id"),
            pl.lit(f"{team_code}Ol0{slot}").alias("pfr_id"),
            pl.lit("OL").alias("position"),
            pl.lit("OL").alias("depth_chart_position"),
            pl.lit(f"{team_code} OL {slot}").alias("full_name"),
            pl.lit(None, dtype=rosters_base.schema["espn_id"]).alias("espn_id"),
        )
        for team_code in ("BUF", "LAR")
        for slot in range(1, 9)
    ]
    full_rosters_2025 = pl.concat([rosters_base, *roster_2025_rows, *sb_roster_rows]).unique(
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
            pl.lit(2026, dtype=inj_2025.schema["season"]).alias("season"),
            pl.col("date_modified").dt.offset_by("1y"),
        ),
    )

    dc_week_path = lake.clean_file_path("depth_charts_week", "depth_charts_2025.parquet")
    dc_week_base = pl.read_parquet(dc_week_path)
    dc_week_wk1 = dc_week_base.filter((pl.col("week") == 1) & (pl.col("club_code").is_in(["OAK", "KC"])))
    extra_dc_week = pl.concat(
        [dc_week_wk1.with_columns(pl.lit(w, dtype=dc_week_base.schema["week"]).alias("week")) for w in weeks_2025_extra]
    )
    pl.concat([dc_week_base, extra_dc_week]).write_parquet(dc_week_path)

    snap_dc_path = lake.clean_file_path("depth_charts_snapshot", "depth_charts_2025.parquet")
    snap_dc_base = pl.read_parquet(snap_dc_path)
    whole_2026_snaps = [
        pl.DataFrame(
            {
                "dt": ["2026-09-06T15:00:00Z"] * 6,
                "team": [team_code] * 6,
                "gsis_id": [qb_id, "", "", "", "", ""],
                "espn_id": ["", "9101", "9102", "9103", "9104", "9105"],
                "player_name": [f"{team_code} QB", "RB1", "WR1", "TE1", "K1", "CB1"],
                "pos_grp_id": ["1", "1", "1", "1", "3", "2"],
                "pos_grp": ["Offense", "Offense", "Offense", "Offense", "Special Teams", "Base 4-3 D"],
                "pos_id": ["10", "11", "12", "13", "30", "40"],
                "pos_name": ["QB", "RB", "WR", "TE", "PK", "CB"],
                "pos_abb": ["QB", "RB", "WR", "TE", "PK", "CB"],
                "pos_slot": [1, 1, 1, 1, 1, 1],
                "pos_rank": [1, 1, 1, 1, 1, 1],
            }
        )
        for team_code, qb_id in (("OAK", "00-LVQB"), ("KC", "00-KCQB"), ("BUF", "00-BUFQB"), ("LAR", "00-LAQB"))
    ]
    pl.concat([snap_dc_base, *whole_2026_snaps]).write_parquet(snap_dc_path)

    for ngs_name in ("ngs_passing", "ngs_rushing", "ngs_receiving"):
        ngs_path = lake.clean_file_path(ngs_name, f"{ngs_name}.parquet")
        ngs_df = pl.read_parquet(ngs_path)
        ngs_2025_extra = _clone_from_frame(ngs_df, 2025, game_ids_2025_extra, weeks_2025_extra)
        ngs_2026 = ngs_df.with_columns(pl.lit(2026, dtype=ngs_df.schema["season"]).alias("season"))
        pl.concat([ngs_df, ngs_2025_extra, ngs_2026]).write_parquet(ngs_path)

    for pfr_kind, extra_pfr_ids in (
        ("pass", ["LvQb00"]),
        ("rush", ["LvRb00", "KcRb00"]),
        ("rec", ["LvWr00", "KcWr00", "LvRb00"]),
        ("def", ["KcQb00", "KCOl01", "KCOl02", "KCOl03", "KCOl04"]),
    ):
        pfr_path = lake.clean_file_path(f"pfr_week_{pfr_kind}", f"advstats_week_{pfr_kind}_2025.parquet")
        base_pfr = pl.read_parquet(pfr_path)
        pfr_tmpl = base_pfr.filter(pl.col("game_id") == GAME_1).head(1)
        extra_pfr = pl.concat(
            [
                pfr_tmpl.with_columns(pl.lit(gid).alias("game_id"), pl.lit(pid).alias("pfr_player_id"))
                for gid in game_ids_2025_extra
                for pid in extra_pfr_ids
            ]
        )
        pl.concat([base_pfr, extra_pfr]).write_parquet(pfr_path)
        write_clean(
            lake,
            f"pfr_week_{pfr_kind}",
            f"advstats_week_{pfr_kind}_2026.parquet",
            _clone_from_frame(base_pfr, 2026, ["2026_01_KC_OAK"], drop_game_2=False),
        )

    build_core_tables(lake)
    report = lake.load_quality_report()
    assert report is not None

    game_profile = report.table_profiles["game"]
    assert (game_profile.season_min, game_profile.season_max, game_profile.latest_season) == (2015, 2026, 2026)
    assert game_profile.null_rates_latest_season["temp"] == 0.5
    assert game_profile.null_rates_since_2016["temp"] == round(1 / 275, 6)
    assert game_profile.null_rates["temp"] == round(257 / 531, 6)

    play_profile = report.table_profiles["play"]
    assert (play_profile.season_min, play_profile.season_max, play_profile.latest_season) == (2015, 2026, 2026)
    assert play_profile.null_rates_latest_season["epa"] == round(1 / 6, 6)
    assert play_profile.null_rates_since_2016["epa"] == round(1 / (12 + 271 * 4), 6)
    assert play_profile.null_rates["epa"] > play_profile.null_rates_since_2016["epa"] > 0.0

    availability_profile = report.table_profiles["player_week_availability"]
    assert availability_profile.season_min == 2025
    assert availability_profile.latest_season == 2026
    assert availability_profile.null_rates == availability_profile.null_rates_since_2016

    player_profile = report.table_profiles["player"]
    assert player_profile.latest_season is None
    assert player_profile.null_rates_since_2016 == {}
    assert player_profile.null_rates_latest_season == {}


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
        ("pbp_participation", "pbp_participation_2025.parquet"),
        ("ftn_charting", "ftn_charting_2025.parquet"),
        ("pfr_week_pass", "advstats_week_pass_2025.parquet"),
        ("pfr_week_rush", "advstats_week_rush_2025.parquet"),
        ("pfr_week_rec", "advstats_week_rec_2025.parquet"),
        ("pfr_week_def", "advstats_week_def_2025.parquet"),
    ):
        old_path = lake.clean_file_path(dataset, old_name)
        frame = pl.read_parquet(old_path)
        updates = []
        for gid_col in ("game_id", "nflverse_game_id"):
            if gid_col in frame.columns:
                updates.append(
                    pl.when(pl.col(gid_col) == GAME_1)
                    .then(pl.lit(first_game))
                    .otherwise(pl.lit(second_game))
                    .alias(gid_col)
                )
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

    dc_week_path = lake.clean_file_path("depth_charts_week", "depth_charts_2025.parquet")
    pl.read_parquet(dc_week_path).clear().write_parquet(dc_week_path)

    for ngs_name in ("ngs_passing", "ngs_rushing", "ngs_receiving"):
        ngs_path = lake.clean_file_path(ngs_name, f"{ngs_name}.parquet")
        pl.read_parquet(ngs_path).clear().write_parquet(ngs_path)


def test_quality_report_handles_pre_2016_lake_without_recent_rows(lake: LakeStore):
    _populate_valid_clean_lake(lake)
    _move_the_valid_clean_lake_to(lake, 2015)

    build_core_tables(lake)
    report = lake.load_quality_report()
    assert report is not None

    game_profile = report.table_profiles["game"]
    assert (game_profile.season_min, game_profile.season_max, game_profile.latest_season) == (2015, 2015, 2015)
    assert game_profile.null_rates_since_2016 == {}
    assert game_profile.null_rates_latest_season == game_profile.null_rates
    assert game_profile.null_rates["temp"] == 0.5

    for empty_table in ("player_week_availability", "game_depth_chart"):
        empty_profile = report.table_profiles[empty_table]
        assert empty_profile.season_min is None
        assert empty_profile.season_max is None
        assert empty_profile.latest_season is None
        assert empty_profile.null_rates == {}
        assert empty_profile.null_rates_since_2016 == {}
        assert empty_profile.null_rates_latest_season == {}


@pytest.mark.usefixtures("built_lake")
def test_legacy_quality_report_loads_without_era_fields(lake: LakeStore, run_cli):
    report_path = lake.manifest_dir / "quality_report.json"
    payload = json.loads(report_path.read_text(encoding="utf-8"))
    for profile in payload["table_profiles"].values():
        profile.pop("null_rates_since_2016", None)
        profile.pop("latest_season", None)
        profile.pop("null_rates_latest_season", None)
    report_path.write_text(json.dumps(payload), encoding="utf-8")

    loaded = lake.load_quality_report()
    assert loaded is not None
    assert loaded.table_profiles["game"].latest_season is None
    assert loaded.table_profiles["game"].null_rates_since_2016 == {}
    assert loaded.table_profiles["game"].null_rates_latest_season == {}
    assert run_cli(lake.root_dir, "status").exit_code == 0


def test_core_stat_ranges_valid_catches_impossible_counts(lake: LakeStore):
    _populate_valid_clean_lake(lake)
    spw_path = lake.clean_file_path("stats_player_week", "stats_player_week_2025.parquet")
    pl.read_parquet(spw_path).with_columns(
        pl.when(pl.col("player_id") == "00-LVQB")
        .then(pl.col("attempts") + 5)
        .otherwise(pl.col("completions"))
        .alias("completions")
    ).write_parquet(spw_path)

    with pytest.raises(CoreBuildFailed) as failure:
        build_core_tables(lake)
    assert failure.value.report is not None
    assert "core_stat_ranges_valid" in {outcome.name for outcome in failure.value.report.errors}


def test_core_participation_lists_eleven_per_side_warns(lake: LakeStore):
    _populate_valid_clean_lake(lake)
    pbp_path = lake.clean_file_path("pbp", "play_by_play_2025.parquet")
    pbp = pl.read_parquet(pbp_path)
    template = pbp.filter((pl.col("game_id") == GAME_1) & (pl.col("play_id") == 1.0))
    extra_plays = pl.concat([template] * 25).with_columns(
        pl.Series("play_id", [float(200 + i) for i in range(25)]),
        pl.lit(0.0).alias("passing_yards"),
        pl.lit(0, dtype=pbp.schema["pass_touchdown"]).alias("pass_touchdown"),
    )
    pl.concat([pbp, extra_plays]).write_parquet(pbp_path)
    _write_ftn_charting_of_every_play(lake)

    part_path = lake.clean_file_path("pbp_participation", "pbp_participation_2025.parquet")
    part = pl.read_parquet(part_path)
    extra_part = pl.concat([part.head(1)] * 25).with_columns(
        pl.Series("play_id", [float(200 + i) for i in range(25)]),
        pl.lit(10, dtype=part.schema["n_offense"]).alias("n_offense"),
    )
    pl.concat([part, extra_part]).write_parquet(part_path)

    summary = build_core_tables(lake)
    assert summary.published is True
    warn_names = {w.name: w for w in summary.report.warnings}
    assert warn_names["core_participation_lists_eleven_per_side"].failure_count == 1
    report = lake.load_quality_report()
    assert report is not None
    assert next(c for c in report.checks if c.name == "core_participation_lists_eleven_per_side").failure_count == 1


def test_a_game_listed_as_one_whose_box_scores_do_not_add_up_warns_once_they_do_and_publishes(lake: LakeStore):
    _populate_valid_clean_lake(lake)
    listed_game = "2000_03_SD_KC"
    season, week, away_team, home_team = listed_game.split("_")
    _move_the_valid_clean_lake_to(lake, int(season))
    teams_of_the_listed_game = {"OAK": home_team, "KC": away_team}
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
                "team": pl.col("team").replace_strict(teams_of_the_listed_game),
                "opponent_team": pl.col("opponent_team").replace_strict(teams_of_the_listed_game),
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

    summary = build_core_tables(lake)

    assert summary.published is True
    warnings = {outcome.name: outcome for outcome in summary.report.warnings}
    assert warnings["core_box_scores_of_known_games_still_do_not_add_up"].sample_rows == [(listed_game, int(season))]


def test_the_quarterback_who_dropped_back_first_started_and_qb_names_come_from_player(lake: LakeStore):
    _populate_valid_clean_lake(lake)
    players_path = lake.clean_file_path("players", "players.parquet")
    players = pl.read_parquet(players_path)
    backup_player = players.filter(pl.col("gsis_id") == "00-LVQB").with_columns(
        pl.lit("00-LVBAK").alias("gsis_id"),
        pl.lit("LV Backup").alias("display_name"),
        pl.lit("LvBak0").alias("pfr_id"),
        pl.lit(None, dtype=pl.String).alias("espn_id"),
    )
    pl.concat([players, backup_player]).write_parquet(players_path)

    rosters_path = lake.clean_file_path("weekly_rosters", "roster_weekly_2025.parquet")
    rosters = pl.read_parquet(rosters_path)
    backup_roster = rosters.filter(pl.col("gsis_id") == "00-LVQB").with_columns(
        pl.lit("00-LVBAK").alias("gsis_id"),
        pl.lit("LV Backup").alias("full_name"),
        pl.lit("LvBak0").alias("pfr_id"),
    )
    pl.concat([rosters, backup_roster]).write_parquet(rosters_path)

    spw_path = lake.clean_file_path("stats_player_week", "stats_player_week_2025.parquet")
    spw = pl.read_parquet(spw_path)
    backup_stat = spw.filter((pl.col("game_id") == GAME_1) & (pl.col("player_id") == "00-LVQB")).with_columns(
        pl.lit("00-LVBAK").alias("player_id"),
        pl.lit("LV Backup").alias("player_display_name"),
        pl.lit(0.0).alias("fantasy_points_ppr"),
        pl.lit(0, dtype=spw.schema["completions"]).alias("completions"),
        pl.lit(1, dtype=spw.schema["attempts"]).alias("attempts"),
        pl.lit(0, dtype=spw.schema["passing_yards"]).alias("passing_yards"),
        pl.lit(0, dtype=spw.schema["passing_tds"]).alias("passing_tds"),
        pl.lit(0, dtype=spw.schema["passing_interceptions"]).alias("passing_interceptions"),
    )
    pl.concat([spw, backup_stat]).write_parquet(spw_path)

    snaps_path = lake.clean_file_path("snap_counts", "snap_counts_2025.parquet")
    snaps = pl.read_parquet(snaps_path)
    backup_snaps = snaps.filter(pl.col("pfr_player_id") == "LvQb00").with_columns(
        pl.lit("LvBak0").alias("pfr_player_id"),
        pl.lit("LvBak0").alias("player"),
        pl.lit(5, dtype=snaps.schema["offense_snaps"]).alias("offense_snaps"),
        pl.lit(0.08).alias("offense_pct"),
    )
    pl.concat([snaps, backup_snaps]).write_parquet(snaps_path)

    stw_path = lake.clean_file_path("stats_team_week", "stats_team_week_2025.parquet")
    pl.read_parquet(stw_path).with_columns(
        pl.when((pl.col("game_id") == GAME_1) & (pl.col("team") == "OAK"))
        .then(pl.col("attempts") + 1)
        .otherwise(pl.col("attempts"))
        .alias("attempts")
    ).write_parquet(stw_path)

    pbp_path = lake.clean_file_path("pbp", "play_by_play_2025.parquet")
    pbp = pl.read_parquet(pbp_path)
    backup_play = pbp.filter((pl.col("game_id") == GAME_1) & (pl.col("play_id") == 1.0)).with_columns(
        pl.lit(5.0).alias("play_id"),
        pl.lit(5.0).alias("order_sequence"),
        pl.lit("00-LVBAK").alias("passer_player_id"),
        pl.lit(0.0).alias("passing_yards"),
        pl.lit(0, dtype=pbp.schema["pass_touchdown"]).alias("pass_touchdown"),
    )
    pl.concat([pbp, backup_play]).write_parquet(pbp_path)
    _write_ftn_charting_of_every_play(lake)

    sched_path = lake.clean_file_path("schedules", "games.parquet")
    pl.read_parquet(sched_path).with_columns(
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
    ).write_parquet(sched_path)

    build_core_tables(lake)

    g1 = pl.read_parquet(lake.core_dir / "game.parquet").filter(pl.col("game_id") == GAME_1).row(0, named=True)
    assert g1["home_qb_id"] == "00-LVQB"
    assert g1["home_qb_name"] == "LV QB"
    assert g1["away_qb_id"] == "00-KCQB"
    assert g1["away_qb_name"] == "KC QB"


def test_team_def_sacks_and_cut_roster_exclusion_and_play_personnel_int32(lake: LakeStore):
    _populate_valid_clean_lake(lake)
    stw_path = lake.clean_file_path("stats_team_week", "stats_team_week_2025.parquet")
    pl.read_parquet(stw_path).with_columns(
        pl.when((pl.col("game_id") == GAME_1) & (pl.col("team") == "OAK"))
        .then(pl.lit(2, dtype=pl.read_parquet(stw_path).schema["def_sacks"]))
        .otherwise(pl.col("def_sacks"))
        .alias("def_sacks"),
        pl.when((pl.col("game_id") == GAME_1) & (pl.col("team") == "KC"))
        .then(pl.lit(3, dtype=pl.read_parquet(stw_path).schema["sacks_suffered"]))
        .otherwise(pl.col("sacks_suffered"))
        .alias("sacks_suffered"),
    ).write_parquet(stw_path)
    pbp_path = lake.clean_file_path("pbp", "play_by_play_2025.parquet")
    pbp = pl.read_parquet(pbp_path)
    sack_plays = pl.concat(
        [pbp.filter((pl.col("game_id") == GAME_1) & (pl.col("posteam") == "KC")).head(1)] * 3
    ).with_columns(
        pl.Series("play_id", [10.0, 11.0, 12.0]),
        pl.Series("order_sequence", [10.0, 11.0, 12.0]),
        pl.lit("pass").alias("play_type"),
        pl.lit(1.0).alias("sack"),
        pl.lit(0.0).alias("passing_yards"),
        pl.lit(0.0).alias("rushing_yards"),
        pl.lit(0.0).alias("lateral_rushing_yards"),
        pl.lit(0, dtype=pbp.schema["pass_touchdown"]).alias("pass_touchdown"),
        pl.lit(0, dtype=pbp.schema["rush_touchdown"]).alias("rush_touchdown"),
    )
    pl.concat([pbp, sack_plays]).write_parquet(pbp_path)
    _write_ftn_charting_of_every_play(lake)

    _give_a_linemans_pfr_id_to_a_namesake(lake, career_year=2025)
    rosters_path = lake.clean_file_path("weekly_rosters", "roster_weekly_2025.parquet")
    rosters = pl.read_parquet(rosters_path)
    cut_on_third_team = rosters.filter(pl.col("gsis_id") == "00-BUFQB").with_columns(
        pl.lit(1, dtype=rosters.schema["week"]).alias("week"),
        pl.lit("REG").alias("game_type"),
        pl.lit("00-NAMESAKE").alias("gsis_id"),
        pl.lit("Namesake Cut").alias("full_name"),
        pl.lit("KCOl01").alias("pfr_id"),
        pl.lit("OL").alias("position"),
        pl.lit("CUT").alias("status"),
    )
    pl.concat([rosters, cut_on_third_team]).write_parquet(rosters_path)

    _rewrite_clean(
        lake,
        "pbp_participation",
        "pbp_participation_2025.parquet",
        pl.lit("1 RB, 1 TE, 3 WR").alias("offense_personnel"),
        pl.lit("4 DL, 2 LB, 5 DB").alias("defense_personnel"),
    )

    build_core_tables(lake)

    lv_tg = pl.read_parquet(lake.core_dir / "team_game.parquet").filter(
        (pl.col("game_id") == GAME_1) & (pl.col("team") == "LV")
    )
    assert lv_tg["team_def_sacks"].item() == 3

    pg = pl.read_parquet(lake.core_dir / "player_game.parquet")
    assert pg.filter(pl.col("gsis_id") == "00-NAMESAKE").is_empty()

    plays_with_part = pl.read_parquet(lake.core_dir / "play" / "play_2025.parquet")
    count_cols = [
        "offense_rb_count",
        "offense_te_count",
        "offense_wr_count",
        "defense_dl_count",
        "defense_lb_count",
        "defense_db_count",
    ]
    assert {col: plays_with_part.schema[col] for col in count_cols} == dict.fromkeys(count_cols, pl.Int32)

    lake.clean_file_path("pbp_participation", "pbp_participation_2025.parquet").unlink()
    build_core_tables(lake)
    plays_without_part = pl.read_parquet(lake.core_dir / "play" / "play_2025.parquet")
    assert {col: plays_without_part.schema[col] for col in count_cols} == dict.fromkeys(count_cols, pl.Int32)


@pytest.mark.usefixtures("built_lake")
def test_checks_catch_empty_columns_and_team_sack_and_fumble_mismatches(lake: LakeStore):
    pg_path = lake.core_dir / "player_game.parquet"
    pg = pl.read_parquet(pg_path)
    pg.with_columns(
        pl.lit(None, dtype=pg.schema["ngs_pass_aggressiveness"]).alias("ngs_pass_aggressiveness"),
        pl.lit(None, dtype=pg.schema["ngs_pass_expected_completion_pct"]).alias("ngs_pass_expected_completion_pct"),
        pl.lit(None, dtype=pg.schema["ngs_rush_pct_8_box"]).alias("ngs_rush_pct_8_box"),
        pl.lit(None, dtype=pg.schema["ngs_rec_intended_air_yards_share"]).alias("ngs_rec_intended_air_yards_share"),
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

    play_path = lake.core_dir / "play" / "play_2025.parquet"
    plays = pl.read_parquet(play_path)
    plays.with_columns(
        pl.lit(None, dtype=plays.schema["offense_rb_count"]).alias("offense_rb_count"),
        pl.lit(None, dtype=plays.schema["defense_db_count"]).alias("defense_db_count"),
    ).write_parquet(play_path)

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

    outcomes = {outcome.name: outcome for outcome in report.outcomes}
    assert outcomes["core_ngs_percentages_from_0_to_1"].failure_count == 1
    assert outcomes["core_injury_report_times_in_the_afternoon"].failure_count == 1
    assert outcomes["core_personnel_counts_steady_across_seasons"].failure_count == 1
    assert outcomes["core_team_def_sacks_matches_play"].failure_count == 1
    assert outcomes["core_fumble_recovery_tds_add_up_to_upstream"].failure_count == 1
