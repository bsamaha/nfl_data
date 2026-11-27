"""Pass-through coverage, gating, and non-finite float checks on play and player_game. No network."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import duckdb
import polars as pl

from nfl_lake.checks import CheckOutcome, build_core_validation_checks, run_checks
from nfl_lake.core import CORE_TABLE_KEYS, build_core_tables
from nfl_lake.store import LakeStore

GAME_1 = "2025_01_KC_OAK"
GAME_2 = "2025_22_LAR_BUF"


def _write_clean(lake: LakeStore, dataset_name: str, filename: str, frame: pl.DataFrame) -> Path:
    dest_path = lake.clean_file_path(dataset_name, filename)
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    frame.write_parquet(dest_path)
    return dest_path


def _filler(column_names: str, value, row_count: int) -> dict[str, list]:
    return {column_name: [value] * row_count for column_name in column_names.split()}


def _build_baseline_lake(lake: LakeStore) -> None:
    _write_clean(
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
                **_filler(
                    "weekday roof surface home_coach away_coach referee stadium_id stadium old_game_id pfr espn",
                    "x",
                    2,
                ),
                **_filler(
                    "result total overtime div_game home_spread_odds away_spread_odds over_odds under_odds temp wind",
                    0,
                    2,
                ),
            }
        ),
    )

    _write_clean(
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
                **_filler(
                    "fg_att pat_att def_tds special_teams_tds fumble_recovery_tds fumble_recovery_opp "
                    "rushing_2pt_conversions receiving_2pt_conversions def_2pt_made def_safeties def_sacks "
                    "sacks_suffered def_interceptions def_punt_blocks def_pat_blocks def_fg_blocks",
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
    names = {row[1]: f"{row[1][3:-2]} {row[1][-2:]}" for row in player_rows}
    _write_clean(
        lake,
        "stats_player_week",
        "stats_player_week_2025.parquet",
        pl.DataFrame(
            player_rows,
            schema=[
                "game_id",
                "player_id",
                "season",
                "week",
                "season_type",
                "team",
                "opponent_team",
                "completions",
                "attempts",
                "passing_yards",
                "passing_tds",
                "passing_interceptions",
                "carries",
                "rushing_yards",
                "rushing_tds",
                "receptions",
                "targets",
                "receiving_yards",
                "receiving_tds",
            ],
            orient="row",
        )
        .with_columns(
            pl.col("player_id").str.slice(-2).alias("position"),
            pl.col("player_id").replace_strict(names).alias("player_display_name"),
            *[pl.lit(0.0).alias(col) for col in ["passing_epa", "target_share", "air_yards_share", "wopr"]],
            *[
                pl.lit(0).alias(col)
                for col in [
                    "fg_made",
                    "fg_att",
                    "pat_made",
                    "pat_att",
                    "passing_2pt_conversions",
                    "rushing_2pt_conversions",
                    "receiving_2pt_conversions",
                    "rushing_fumbles_lost",
                    "sack_fumbles_lost",
                    "receiving_fumbles_lost",
                    "fumbles_lost_total",
                    "fumble_recovery_tds",
                    "special_teams_tds",
                    "sack_yards_lost",
                    "def_sack_yards",
                    "fg_made_0_19",
                    "fg_made_20_29",
                    "fg_made_30_39",
                    "fg_made_40_49",
                    "fg_made_50_59",
                    "fg_made_60_",
                ]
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
                    f"9{team_code[0]}{slot}",
                )
            )
    _write_clean(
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

    _write_clean(
        lake,
        "weekly_rosters",
        "roster_weekly_2025.parquet",
        pl.DataFrame(
            {
                "season": [2025] * 4,
                "week": [1, 1, 22, 22],
                "game_type": ["REG", "REG", "SB", "SB"],
                "team": ["OAK", "KC", "BUF", "LAR"],
                "gsis_id": ["00-LVQB", "00-KCQB", "00-BUFQB", "00-LAQB"],
                "espn_id": ["1001", "2001", "3001", "4001"],
                "full_name": ["LV QB", "KC QB", "BUF QB", "LA QB"],
                "pfr_id": ["LvQb00", "KcQb00", "BufQb00", "LaQb00"],
                "position": ["QB", "QB", "QB", "QB"],
                "depth_chart_position": ["QB", "QB", "QB", "QB"],
                "status": ["ACT"] * 4,
                "status_description_abbr": ["A01"] * 4,
                "jersey_number": [4, 15, 17, 9],
                "sleeper_id": ["S1", "S2", "S3", "S4"],
                "yahoo_id": ["Y1", "Y2", "Y3", "Y4"],
            }
        ),
    )

    _write_clean(
        lake,
        "injuries",
        "injuries_2025.parquet",
        pl.DataFrame(
            {
                "season": [2025],
                "week": [1],
                "game_type": ["REG"],
                "team": ["OAK"],
                "gsis_id": ["00-LVQB"],
                "position": ["QB"],
                "report_primary_injury": ["Ankle"],
                "report_secondary_injury": [None],
                "report_status": ["Questionable"],
                "practice_primary_injury": ["Ankle"],
                "practice_secondary_injury": [None],
                "practice_status": ["Limited Participation in Practice"],
                "date_modified": [datetime(2025, 9, 5, 20, 0, tzinfo=UTC)],
            }
        ),
    )

    snap_rows = []
    for game_id, team_code, opponent_code, skill_pfr_ids in (
        (GAME_1, "OAK", "KC", ("LvQb00", "LvRb00", "LvWr00")),
        (GAME_1, "KC", "OAK", ("KcQb00", "KcRb00", "KcWr00")),
        (GAME_2, "BUF", "LAR", ("BufQb00", "BufRb00", "BufWr00")),
        (GAME_2, "LAR", "BUF", ("LaQb00", "LaRb00", "LaWr00")),
    ):
        for pfr_player_id, position in zip(skill_pfr_ids, ("QB", "RB", "WR"), strict=True):
            snap_rows.append((game_id, 2025, team_code, opponent_code, pfr_player_id, position, 60, 1.0))
        for slot in range(1, 9):
            snap_rows.append((game_id, 2025, team_code, opponent_code, f"{team_code}Ol0{slot}", "OL", 60, 1.0))
    _write_clean(
        lake,
        "snap_counts",
        "snap_counts_2025.parquet",
        pl.DataFrame(
            snap_rows,
            schema=[
                "game_id",
                "season",
                "team",
                "opponent",
                "pfr_player_id",
                "position",
                "offense_snaps",
                "offense_pct",
            ],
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
        (GAME_1, 2.0, 2025, 1, "OAK", "KC", "OAK", "KC", 0.0, 105.0, 0.0, 0, 1),
        (GAME_1, 3.0, 2025, 1, "OAK", "KC", "KC", "OAK", 280.0, 120.0, 0.0, 2, 1),
        (GAME_2, 1.0, 2025, 22, "BUF", "LAR", "BUF", "LAR", 240.0, 115.0, 0.0, 1, 1),
        (GAME_2, 2.0, 2025, 22, "BUF", "LAR", "LAR", "BUF", 195.0, 88.0, 0.0, 1, 0),
    ]
    _write_clean(
        lake,
        "pbp",
        "play_by_play_2025.parquet",
        pl.DataFrame(
            pbp_rows,
            schema=[
                "game_id",
                "play_id",
                "season",
                "week",
                "home_team",
                "away_team",
                "posteam",
                "defteam",
                "passing_yards",
                "rushing_yards",
                "lateral_rushing_yards",
                "pass_touchdown",
                "rush_touchdown",
            ],
            orient="row",
        ).with_columns(
            pl.when(pl.col("passing_yards") > 0).then(pl.lit("pass")).otherwise(pl.lit("run")).alias("play_type"),
            (pl.col("passing_yards") > 0).cast(pl.Float64).alias("qb_dropback"),
            pl.lit("00-LVQB").alias("passer_player_id"),
            pl.lit(None, dtype=pl.String).alias("rusher_player_id"),
            pl.col("play_id").alias("order_sequence"),
            pl.Series("total_home_score", [7.0, 14.0, 14.0, 17.0, 17.0]),
            pl.Series("total_away_score", [0.0, 0.0, 21.0, 0.0, 10.0]),
            pl.when(pl.col("game_id") == GAME_1)
            .then(pl.lit("2025-09-07"))
            .otherwise(pl.lit("2026-02-08"))
            .alias("game_date"),
            pl.lit("Cloudy Temp: 59° F, Humidity: 77%, Wind: SSE 8 mph").alias("weather"),
            *[pl.lit("x").alias(col) for col in ("stadium", "game_stadium", "stadium_id", "roof", "surface")],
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
            pl.lit(0).alias("posteam_score"),
            pl.lit(0).alias("posteam_score_post"),
            pl.lit(None, dtype=pl.String).alias("fumble_recovery_1_player_id"),
            pl.lit(None, dtype=pl.String).alias("fumbled_1_team"),
            pl.lit(None, dtype=pl.String).alias("td_team"),
            pl.lit(None, dtype=pl.String).alias("td_player_id"),
            pl.lit(None, dtype=pl.String).alias("interception_player_id"),
            pl.lit(None, dtype=pl.String).alias("extra_point_result"),
            pl.lit(None, dtype=pl.String).alias("two_point_conv_result"),
        ),
    )

    _write_clean(
        lake,
        "pbp_participation",
        "pbp_participation_2025.parquet",
        pl.DataFrame(
            {
                "nflverse_game_id": [GAME_1],
                "play_id": [1.0],
                "offense_formation": ["SHOTGUN"],
                "was_pressure": [False],
                **_filler(
                    "offense_personnel defense_personnel offense_players defense_players route "
                    "defense_man_zone_type defense_coverage_type",
                    "x",
                    1,
                ),
                **_filler("defenders_in_box number_of_pass_rushers n_offense n_defense", 11, 1),
                **_filler("ngs_air_yards time_to_throw", 2.5, 1),
            }
        ),
    )

    _write_clean(
        lake,
        "ftn_charting",
        "ftn_charting_2025.parquet",
        pl.DataFrame(
            {
                "nflverse_game_id": [GAME_1, GAME_2],
                "nflverse_play_id": [1, 1],
                "is_play_action": [True, False],
                **_filler("starting_hash qb_location read_thrown", "x", 2),
                **_filler("n_offense_backfield n_defense_box n_blitzers n_pass_rushers", 1, 2),
                **_filler(
                    "is_no_huddle is_motion is_screen_pass is_rpo is_trick_play is_qb_out_of_pocket "
                    "is_interception_worthy is_throw_away is_catchable_ball is_contested_ball is_created_reception "
                    "is_drop is_qb_sneak is_qb_fault_sack",
                    False,
                    2,
                ),
            }
        ),
    )

    _write_clean(
        lake,
        "depth_charts_snapshot",
        "depth_charts_2025.parquet",
        pl.DataFrame(
            {
                "dt": ["2025-09-07T15:00:00Z"],
                "team": ["OAK"],
                "gsis_id": ["00-LVQB"],
                "espn_id": ["1001"],
                "player_name": ["LV QB"],
                "pos_grp_id": ["1"],
                "pos_grp": ["Offense"],
                "pos_id": ["10"],
                "pos_name": ["Quarterback"],
                "pos_abb": ["QB"],
                "pos_slot": [1],
                "pos_rank": [1],
            }
        ),
    )

    _write_clean(
        lake,
        "depth_charts_week",
        "depth_charts_2025.parquet",
        pl.DataFrame(
            {
                "season": pl.Series([2025] * 4, dtype=pl.Int32),
                "club_code": ["OAK", "KC", "BUF", "LAR"],
                "week": pl.Series([1, 1, 22, 22], dtype=pl.Int32),
                "game_type": ["REG", "REG", "SB", "SB"],
                "depth_team": ["1"] * 4,
                "formation": ["Offense"] * 4,
                "depth_position": ["QB"] * 4,
                "gsis_id": ["00-LVQB", "00-KCQB", "00-BUFQB", "00-LAQB"],
                "jersey_number": ["4", "15", "17", "9"],
                "position": ["QB"] * 4,
                **_filler("last_name first_name football_name full_name elias_id", "x", 4),
            }
        ),
    )

    _write_clean(
        lake,
        "ngs_passing",
        "ngs_passing.parquet",
        pl.DataFrame(
            {
                "season": [2025],
                "season_type": ["REG"],
                "week": [1],
                "player_gsis_id": ["00-LVQB"],
                "attempts": [30],
                "aggressiveness": [15.0],
                "expected_completion_percentage": [65.0],
                **_filler(
                    "avg_time_to_throw avg_completed_air_yards avg_intended_air_yards avg_air_yards_differential "
                    "max_completed_air_distance avg_air_yards_to_sticks completion_percentage_above_expectation "
                    "avg_air_distance max_air_distance",
                    1.5,
                    1,
                ),
            }
        ),
    )
    _write_clean(
        lake,
        "ngs_rushing",
        "ngs_rushing.parquet",
        pl.DataFrame(
            {
                "season": [2025],
                "season_type": ["REG"],
                "week": [1],
                "player_gsis_id": ["00-LVRB"],
                "percent_attempts_gte_eight_defenders": [25.0],
                **_filler(
                    "efficiency avg_time_to_los expected_rush_yards rush_yards_over_expected "
                    "rush_yards_over_expected_per_att rush_pct_over_expected",
                    1.5,
                    1,
                ),
            }
        ),
    )
    _write_clean(
        lake,
        "ngs_receiving",
        "ngs_receiving.parquet",
        pl.DataFrame(
            {
                "season": [2025],
                "season_type": ["REG"],
                "week": [1],
                "player_gsis_id": ["00-LVWR"],
                "percent_share_of_intended_air_yards": [25.0],
                **_filler(
                    "avg_cushion avg_separation avg_intended_air_yards avg_yac avg_expected_yac "
                    "avg_yac_above_expectation",
                    1.5,
                    1,
                ),
            }
        ),
    )

    _write_clean(
        lake,
        "pfr_week_pass",
        "advstats_week_pass_2025.parquet",
        pl.DataFrame(
            {
                "game_id": [GAME_1],
                "pfr_player_id": ["LvQb00"],
                "passing_drops": [1],
                **_filler(
                    "passing_drop_pct passing_bad_throws passing_bad_throw_pct times_sacked times_blitzed "
                    "times_hurried times_hit times_pressured times_pressured_pct",
                    1.0,
                    1,
                ),
            }
        ),
    )
    for stat_kind, pfr_player_id, stat_columns in (
        (
            "rush",
            "LvRb00",
            (
                "rushing_yards_before_contact rushing_yards_before_contact_avg rushing_yards_after_contact "
                "rushing_yards_after_contact_avg rushing_broken_tackles"
            ),
        ),
        ("rec", "LvWr00", "receiving_broken_tackles receiving_drop receiving_drop_pct receiving_int receiving_rat"),
        (
            "def",
            "KcQb00",
            (
                "def_ints def_targets def_completions_allowed def_completion_pct def_yards_allowed "
                "def_receiving_td_allowed def_passer_rating_allowed def_adot def_times_blitzed def_times_hurried "
                "def_times_hitqb def_sacks def_pressures def_tackles_combined def_missed_tackles def_missed_tackle_pct"
            ),
        ),
    ):
        _write_clean(
            lake,
            f"pfr_week_{stat_kind}",
            f"advstats_week_{stat_kind}_2025.parquet",
            pl.DataFrame({"game_id": [GAME_1], "pfr_player_id": [pfr_player_id], **_filler(stat_columns, 1.0, 1)}),
        )

    build_core_tables(lake)


def _run_core_checks(lake: LakeStore) -> dict[str, CheckOutcome]:
    connection = duckdb.connect(":memory:")
    try:
        checks = build_core_validation_checks(
            lake.core_dir, lake.clean_dir, lake.set_aside_dir, CORE_TABLE_KEYS, connection=connection
        )
        report = run_checks(connection, checks)
    finally:
        connection.close()
    outcomes = {outcome.name: outcome for outcome in report.outcomes}
    assert all(outcome.query_error is None for outcome in outcomes.values())
    return outcomes


def test_nonfinite_float_in_play_or_passthrough_player_game_column_fails_checks(lake: LakeStore):
    _build_baseline_lake(lake)
    assert _run_core_checks(lake)["core_no_nonfinite_floats_in_play"].failure_count == 0
    assert _run_core_checks(lake)["core_no_nonfinite_floats_in_player_game"].failure_count == 0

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

    outcomes = _run_core_checks(lake)
    assert outcomes["core_no_nonfinite_floats_in_play"].failure_count == 1
    assert outcomes["core_no_nonfinite_floats_in_player_game"].failure_count == 1


def test_play_pass_through_gating_check_catches_invalid_non_null_values(lake: LakeStore):
    _build_baseline_lake(lake)
    assert _run_core_checks(lake)["core_play_pass_through_gating_valid"].failure_count == 0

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
    plays = pl.concat([plays, bad_kickoff]).with_columns(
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
    )
    plays.write_parquet(play_path)

    assert _run_core_checks(lake)["core_play_pass_through_gating_valid"].failure_count == 3


def test_play_ftn_coverage_since_2023_flags_missing_play_types_in_charted_games(lake: LakeStore):
    _build_baseline_lake(lake)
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
    assert _run_core_checks(lake)["core_play_ftn_coverage_since_2023"].failure_count == 0

    expanded.with_columns(
        pl.when(pl.col("play_id") == 150)
        .then(pl.lit(None, dtype=pl.String))
        .otherwise(pl.col("ftn_starting_hash"))
        .alias("ftn_starting_hash")
    ).write_parquet(play_path)
    assert _run_core_checks(lake)["core_play_ftn_coverage_since_2023"].failure_count == 1

    expanded.with_columns(
        pl.when(pl.col("game_id") == GAME_1)
        .then(pl.lit(None, dtype=base_plays.schema["ftn_is_play_action"]))
        .otherwise(pl.col("ftn_is_play_action"))
        .alias("ftn_is_play_action"),
        pl.when(pl.col("game_id") == GAME_1)
        .then(pl.lit(None, dtype=pl.String))
        .otherwise(pl.col("ftn_starting_hash"))
        .alias("ftn_starting_hash"),
        pl.when(pl.col("game_id") == GAME_1)
        .then(pl.lit(None, dtype=pl.String))
        .otherwise(pl.col("ftn_qb_location"))
        .alias("ftn_qb_location"),
        pl.when(pl.col("game_id") == GAME_1)
        .then(pl.lit(None, dtype=base_plays.schema["ftn_read_thrown"]))
        .otherwise(pl.col("ftn_read_thrown"))
        .alias("ftn_read_thrown"),
    ).write_parquet(play_path)
    assert _run_core_checks(lake)["core_play_ftn_coverage_since_2023"].failure_count == 1


def test_play_participation_coverage_protects_populated_seasons_and_allows_absent_2026(lake: LakeStore):
    _build_baseline_lake(lake)
    play_2025_path = lake.core_dir / "play" / "play_2025.parquet"
    base_plays = pl.read_parquet(play_2025_path)
    template = base_plays.filter((pl.col("game_id") == GAME_1) & (pl.col("play_id") == 1))
    plays_2025 = pl.concat([template] * 1000).with_columns(
        pl.Series("play_id", list(range(1, 1001)), dtype=base_plays.schema["play_id"])
    )
    plays_2025.write_parquet(play_2025_path)

    plays_2026 = plays_2025.with_columns(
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
    )
    plays_2026.write_parquet(lake.core_dir / "play" / "play_2026.parquet")
    assert _run_core_checks(lake)["core_play_participation_coverage"].failure_count == 0

    plays_2025.with_columns(
        pl.when(pl.col("play_id") <= 30)
        .then(pl.lit(None, dtype=base_plays.schema["offense_formation"]))
        .otherwise(pl.col("offense_formation"))
        .alias("offense_formation")
    ).write_parquet(play_2025_path)
    assert _run_core_checks(lake)["core_play_participation_coverage"].failure_count == 1


def test_player_game_pass_through_coverage_enforces_era_floors_and_snap_alignment(lake: LakeStore):
    _build_baseline_lake(lake)
    pg_path = lake.core_dir / "player_game.parquet"
    base_pg = pl.read_parquet(pg_path)
    qb_row = base_pg.filter((pl.col("game_id") == GAME_1) & (pl.col("gsis_id") == "00-LVQB"))
    rb_row = base_pg.filter((pl.col("game_id") == GAME_1) & (pl.col("gsis_id") == "00-LVRB"))
    wr_row = base_pg.filter((pl.col("game_id") == GAME_1) & (pl.col("gsis_id") == "00-LVWR"))

    def _season_slice(
        season_value: int, *, include_pfr_and_ryoe: bool, include_ngs_and_expected: bool = True, week: int = 1
    ) -> pl.DataFrame:
        rows = []
        for index in range(1000):
            if index < 50:
                base = qb_row
            elif index < 300:
                base = rb_row
            else:
                base = wr_row
            row = base.with_columns(
                pl.lit(f"{season_value}_{week:02d}_{index:04d}").alias("game_id"),
                pl.lit(f"00-P{index:04d}").alias("gsis_id"),
                pl.lit(season_value, dtype=base_pg.schema["season"]).alias("season"),
                pl.lit(week, dtype=base_pg.schema["week"]).alias("week"),
                pl.lit("QB" if index < 50 else ("RB" if index < 300 else "WR")).alias("roster_position"),
                pl.lit(
                    0.1 if include_ngs_and_expected and index < 50 else None, dtype=base_pg.schema["ngs_pass_cpoe"]
                ).alias("ngs_pass_cpoe"),
                pl.lit(
                    1.0 if include_ngs_and_expected and 50 <= index < 100 else None,
                    dtype=base_pg.schema["ngs_rush_efficiency"],
                ).alias("ngs_rush_efficiency"),
                pl.lit(
                    2.0 if include_ngs_and_expected and 300 <= index < 400 else None,
                    dtype=base_pg.schema["ngs_rec_avg_separation"],
                ).alias("ngs_rec_avg_separation"),
                pl.lit(
                    0.5 if include_pfr_and_ryoe and 50 <= index < 100 else None,
                    dtype=base_pg.schema["ngs_rush_ryoe"],
                ).alias("ngs_rush_ryoe"),
                pl.lit(
                    1 if include_pfr_and_ryoe and index < 50 else None,
                    dtype=base_pg.schema["pfr_pass_times_pressured"],
                ).alias("pfr_pass_times_pressured"),
                pl.lit(
                    5 if include_pfr_and_ryoe and 50 <= index < 150 else None,
                    dtype=base_pg.schema["pfr_rush_yards_before_contact"],
                ).alias("pfr_rush_yards_before_contact"),
                pl.lit(
                    1 if include_pfr_and_ryoe and 300 <= index < 450 else None,
                    dtype=base_pg.schema["pfr_rec_drops"],
                ).alias("pfr_rec_drops"),
                pl.lit(
                    2 if include_pfr_and_ryoe and 500 <= index < 750 else None,
                    dtype=base_pg.schema["pfr_def_pressures"],
                ).alias("pfr_def_pressures"),
            )
            rows.append(row)
        return pl.concat(rows)

    valid_pg = pl.concat(
        [
            _season_slice(2016, include_pfr_and_ryoe=False),
            _season_slice(2025, include_pfr_and_ryoe=True),
            _season_slice(2026, include_pfr_and_ryoe=False, include_ngs_and_expected=False),
        ]
    )
    valid_pg.write_parquet(pg_path)
    assert _run_core_checks(lake)["core_player_game_pass_through_coverage"].failure_count == 0

    missing_pfr = valid_pg.with_columns(
        pl.when(pl.col("season") == 2025)
        .then(pl.lit(None, dtype=base_pg.schema["pfr_pass_times_pressured"]))
        .otherwise(pl.col("pfr_pass_times_pressured"))
        .alias("pfr_pass_times_pressured")
    )
    missing_pfr.write_parquet(pg_path)
    assert _run_core_checks(lake)["core_player_game_feed_coverage_by_week"].failure_count == 1

    missing_pfr_defense = valid_pg.with_columns(
        pl.when(pl.col("season") == 2025)
        .then(pl.lit(None, dtype=base_pg.schema["pfr_def_pressures"]))
        .otherwise(pl.col("pfr_def_pressures"))
        .alias("pfr_def_pressures")
    )
    missing_pfr_defense.write_parquet(pg_path)
    feed_coverage = _run_core_checks(lake)["core_player_game_feed_coverage_by_week"]
    assert feed_coverage.failure_count == 1
    assert dict(zip(feed_coverage.columns, feed_coverage.sample_rows[0], strict=True)).get("pct_pfr_def_pressures") == 0

    latest_season_weeks_2_and_3_with_feeds = pl.concat(
        [_season_slice(2026, include_pfr_and_ryoe=True, week=week) for week in (2, 3)]
    )
    pl.concat([valid_pg, latest_season_weeks_2_and_3_with_feeds]).write_parquet(pg_path)
    assert _run_core_checks(lake)["core_player_game_feed_coverage_by_week"].failure_count == 1

    missing_latest_roster = valid_pg.with_columns(
        pl.when(pl.col("season") == 2026)
        .then(pl.lit(None, dtype=base_pg.schema["roster_position"]))
        .otherwise(pl.col("roster_position"))
        .alias("roster_position")
    )
    missing_latest_roster.write_parquet(pg_path)
    assert _run_core_checks(lake)["core_player_game_pass_through_coverage"].failure_count == 1

    misaligned_snaps = valid_pg.with_columns(
        pl.when((pl.col("season") == 2016) & (pl.col("gsis_id") == "00-P0000"))
        .then(pl.lit(None, dtype=base_pg.schema["defense_snaps"]))
        .otherwise(pl.col("defense_snaps"))
        .alias("defense_snaps")
    )
    misaligned_snaps.write_parquet(pg_path)
    assert _run_core_checks(lake)["core_player_game_pass_through_coverage"].failure_count == 1


def test_play_tackle_with_assist_consistent_runs_unconditionally(lake: LakeStore):
    _build_baseline_lake(lake)
    assert _run_core_checks(lake)["core_play_tackle_with_assist_consistent"].failure_count == 0

    play_path = lake.core_dir / "play" / "play_2025.parquet"
    plays = pl.read_parquet(play_path)
    with_tackle = plays.with_columns(
        pl.Series("tackle_with_assist", [1.0, 0.0, None, 0.0, 1.0]),
        pl.Series("tackle_with_assist_1_player_id", ["00-P1", None, None, None, "00-P2"]),
    )
    with_tackle.write_parquet(play_path)
    assert _run_core_checks(lake)["core_play_tackle_with_assist_consistent"].failure_count == 0

    with_tackle.with_columns(
        pl.when(pl.col("play_id") == 1)
        .then(pl.lit(None, dtype=pl.String))
        .otherwise(pl.col("tackle_with_assist_1_player_id"))
        .alias("tackle_with_assist_1_player_id")
    ).write_parquet(play_path)
    assert _run_core_checks(lake)["core_play_tackle_with_assist_consistent"].failure_count == 1

    plays.drop("tackle_with_assist").write_parquet(play_path)
    connection = duckdb.connect(":memory:")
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


def test_mixed_schema_play_files_check_nonfinite_floats_and_tackle_consistency(lake: LakeStore):
    _build_baseline_lake(lake)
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

    play_2015 = base_plays.filter((pl.col("game_id") == GAME_1) & (pl.col("play_id") == 1)).with_columns(
        pl.lit(2015, dtype=base_plays.schema["season"]).alias("season"),
        pl.lit(10.0, dtype=base_plays.schema["play_id"]).alias("play_id"),
        pl.lit(10.0, dtype=base_plays.schema["order_sequence"]).alias("order_sequence"),
        pl.lit(14.0, dtype=base_plays.schema["total_home_score"]).alias("total_home_score"),
        pl.lit(21.0, dtype=base_plays.schema["total_away_score"]).alias("total_away_score"),
        *[pl.col(col).cast(pl.Int32).alias(col) for col in personnel_count_columns],
    )
    play_2015.write_parquet(lake.core_dir / "play" / "play_2015.parquet")

    play_2025 = base_plays.with_columns(
        *[pl.col(col).cast(pl.Float64).alias(col) for col in personnel_count_columns],
        pl.Series("tackle_with_assist", [1.0, 0.0, None, 0.0, 1.0]),
        pl.Series("tackle_with_assist_1_player_id", [None, None, None, None, "00-P2"]),
        pl.when((pl.col("game_id") == GAME_1) & (pl.col("play_id") == 1))
        .then(pl.lit(float("nan")))
        .otherwise(pl.col("time_to_throw"))
        .alias("time_to_throw"),
    )
    play_2025.write_parquet(play_2025_path)

    outcomes = _run_core_checks(lake)
    assert outcomes["core_no_nonfinite_floats_in_play"].failure_count == 1
    assert outcomes["core_play_tackle_with_assist_consistent"].failure_count == 1
