"""Versioned consumer snapshots: creation, isolation across updates, verification, and error handling."""

from __future__ import annotations

import json
import re
import stat
from datetime import UTC, datetime
from pathlib import Path

import polars as pl
import pytest
import yaml

from nfl_lake.cli import main
from nfl_lake.query import connect_lake, run_read_only_query
from nfl_lake.store import (
    LakeStore,
    SnapshotRecord,
    create_snapshot,
    list_snapshots,
    snapshot_store,
    validate_snapshot_id,
    verify_snapshot,
)

GAME_1 = "2025_01_KC_OAK"
GAME_2 = "2025_22_LAR_BUF"


def words(text: str) -> list[str]:
    return text.split()


def filler(column_names: str, value: object, row_count: int) -> dict[str, list[object]]:
    return {column_name: [value] * row_count for column_name in words(column_names)}


def run_cli(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    lake_root: Path,
    source_dir: Path | None,
    *args: str,
) -> tuple[int, str, str]:
    monkeypatch.setenv("NFL_LAKE_ROOT", str(lake_root))
    if source_dir is not None:
        monkeypatch.setenv("NFL_LAKE_SOURCE_DIR", str(source_dir))
    else:
        monkeypatch.delenv("NFL_LAKE_SOURCE_DIR", raising=False)
    monkeypatch.delenv("LOG_LEVEL", raising=False)
    capsys.readouterr()
    exit_code = 0
    try:
        main(list(args))
    except SystemExit as exit_signal:
        exit_code = exit_signal.code if isinstance(exit_signal.code, int) else 1
    captured = capsys.readouterr()
    return exit_code, captured.out, captured.err


def write_upstream_file(upstream_dir: Path, release: str, filename: str, frame: pl.DataFrame) -> Path:
    release_dir = upstream_dir / release
    release_dir.mkdir(parents=True, exist_ok=True)
    path = release_dir / filename
    frame.write_parquet(path)
    return path


def build_upstream_mirror(upstream_dir: Path, catalog_path: Path) -> None:
    full_catalog = yaml.safe_load((Path(__file__).parents[1] / "catalog" / "datasets.yml").read_text(encoding="utf-8"))
    selected_names = {
        "schedules",
        "stats_team_week",
        "stats_player_week",
        "players",
        "weekly_rosters",
        "injuries",
        "snap_counts",
        "pbp",
        "pbp_participation",
        "ftn_charting",
        "depth_charts_snapshot",
        "depth_charts_week",
        "ngs_passing",
        "ngs_rushing",
        "ngs_receiving",
        "pfr_week_pass",
        "pfr_week_rush",
        "pfr_week_rec",
        "pfr_week_def",
        "expected_fantasy_points_week",
    }
    datasets = {name: spec for name, spec in full_catalog["datasets"].items() if name in selected_names}
    datasets["depth_charts_week"] = {
        **datasets["depth_charts_week"],
        "release": "depth_charts_week",
        "max_season": None,
    }
    catalog_path.write_text(
        yaml.safe_dump({"default_repo": "example/repo", "datasets": datasets}),
        encoding="utf-8",
    )

    write_upstream_file(
        upstream_dir,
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
                "stadium": ["Initial Dome", "Initial Bowl"],
                **filler(
                    "weekday roof surface home_coach away_coach referee stadium_id old_game_id pfr espn",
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

    write_upstream_file(
        upstream_dir,
        "stats_team",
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
    write_upstream_file(
        upstream_dir,
        "stats_player",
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
    write_upstream_file(
        upstream_dir,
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

    write_upstream_file(
        upstream_dir,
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

    write_upstream_file(
        upstream_dir,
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
    write_upstream_file(
        upstream_dir,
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
    write_upstream_file(
        upstream_dir,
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
            pl.lit(0.25).alias("epa"),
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
            pl.lit(None, dtype=pl.String).alias("td_team"),
            pl.lit(None, dtype=pl.String).alias("td_player_id"),
            pl.lit(None, dtype=pl.String).alias("interception_player_id"),
            pl.lit(None, dtype=pl.String).alias("extra_point_result"),
            pl.lit(None, dtype=pl.String).alias("two_point_conv_result"),
        ),
    )

    write_upstream_file(
        upstream_dir,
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

    write_upstream_file(
        upstream_dir,
        "ftn_charting",
        "ftn_charting_2025.parquet",
        pl.DataFrame(
            {
                "nflverse_game_id": [GAME_1, GAME_2],
                "nflverse_play_id": [1, 1],
                "is_play_action": [True, False],
                **filler("starting_hash qb_location read_thrown", "x", 2),
                **filler("n_offense_backfield n_defense_box n_blitzers n_pass_rushers", 1, 2),
                **filler(
                    """is_no_huddle is_motion is_screen_pass is_rpo is_trick_play is_qb_out_of_pocket
                    is_interception_worthy is_throw_away is_catchable_ball is_contested_ball is_created_reception
                    is_drop is_qb_sneak is_qb_fault_sack""",
                    False,
                    2,
                ),
            }
        ),
    )

    write_upstream_file(
        upstream_dir,
        "depth_charts",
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

    write_upstream_file(
        upstream_dir,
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

    write_upstream_file(
        upstream_dir,
        "nextgen_stats",
        "ngs_passing.parquet",
        pl.DataFrame(
            {
                "season": [2025, 2025, 2025],
                "season_type": ["REG", "POST", "REG"],
                "week": [1, 23, 0],
                "player_gsis_id": ["00-LVQB", "00-BUFQB", "00-LVQB"],
                "attempts": [30, 30, 500],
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
        write_upstream_file(
            upstream_dir,
            "nextgen_stats",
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

    write_upstream_file(
        upstream_dir,
        "pfr_advstats",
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
        write_upstream_file(
            upstream_dir,
            "pfr_advstats",
            f"advstats_week_{stat_kind}_2025.parquet",
            pl.DataFrame({"game_id": [GAME_1], "pfr_player_id": [pfr_player_id], **filler(stat_columns, 1.0, 1)}),
        )

    ep_stat_columns = words(
        """pass_completions receptions pass_yards_gained rec_yards_gained rush_yards_gained
        pass_touchdown rec_touchdown rush_touchdown pass_two_point_conv rec_two_point_conv
        rush_two_point_conv pass_first_down rec_first_down rush_first_down pass_interception
        rec_interception pass_fantasy_points rec_fantasy_points rush_fantasy_points
        total_yards_gained total_touchdown total_first_down"""
    )
    ep_valid_rows = [
        (GAME_1, "00-LVQB", "OAK", 0),
        (GAME_1, "00-LVRB", "OAK", 0),
        (GAME_1, "00-LVWR", "OAK", 20),
        (GAME_1, "00-KCQB", "KC", 0),
        (GAME_1, "00-KCRB", "KC", 0),
        (GAME_1, "00-KCWR", "KC", 24),
        (GAME_2, "00-BUFQB", "BUF", 0),
        (GAME_2, "00-BUFRB", "BUF", 0),
        (GAME_2, "00-BUFWR", "BUF", 22),
        (GAME_2, "00-LAQB", "LAR", 0),
        (GAME_2, "00-LARB", "LAR", 0),
        (GAME_2, "00-LAWR", "LAR", 18),
        (GAME_1, None, "OAK", 0),
    ]
    ep_row_count = len(ep_valid_rows)
    write_upstream_file(
        upstream_dir,
        "latest-data",
        "ep_weekly_2025.parquet",
        pl.DataFrame(
            {
                "game_id": [row[0] for row in ep_valid_rows],
                "player_id": [row[1] for row in ep_valid_rows],
                "posteam": [row[2] for row in ep_valid_rows],
                "season": [2025] * ep_row_count,
                "total_fantasy_points_exp": [10.0 + idx for idx in range(ep_row_count)],
                **{
                    f"{name}_exp": [float(row[3]) if name == "receptions" else 1.0 for row in ep_valid_rows]
                    for name in ep_stat_columns
                },
                "receptions": [row[3] for row in ep_valid_rows],
            }
        ),
    )


def mutate_upstream_mirror(upstream_dir: Path) -> None:
    sched_path = upstream_dir / "schedules" / "games.parquet"
    pl.read_parquet(sched_path).with_columns(pl.lit("Mutated Stadium").alias("stadium")).write_parquet(sched_path)

    pbp_path = upstream_dir / "pbp" / "play_by_play_2025.parquet"
    pl.read_parquet(pbp_path).with_columns(pl.lit(1.5).alias("epa")).write_parquet(pbp_path)

    ep_path = upstream_dir / "latest-data" / "ep_weekly_2025.parquet"
    ep_existing = pl.read_parquet(ep_path)
    extra_rows = [(GAME_1, f"00-OAKOL{slot}", "OAK", 0) for slot in range(1, 9)] + [
        (GAME_2, "00-BUFOL1", "BUF", 0),
        (GAME_2, "00-BUFOL2", "BUF", 0),
        (GAME_2, None, "BUF", 0),
    ]
    extra_count = len(extra_rows)
    extra_cols = {
        col: [0.0 if col == "receptions_exp" else 1.0] * extra_count
        for col in ep_existing.columns
        if col not in {"game_id", "player_id", "posteam", "season", "total_fantasy_points_exp", "receptions"}
    }
    extra_ep = pl.DataFrame(
        {
            "game_id": [row[0] for row in extra_rows],
            "player_id": [row[1] for row in extra_rows],
            "posteam": [row[2] for row in extra_rows],
            "season": [2025] * extra_count,
            "total_fantasy_points_exp": [50.0 + idx for idx in range(extra_count)],
            **extra_cols,
            "receptions": [row[3] for row in extra_rows],
        }
    ).select(ep_existing.columns)
    pl.concat([ep_existing, extra_ep]).write_parquet(ep_path)


def assert_snapshot_files_writable(snap_dir: Path) -> None:
    for path in snap_dir.rglob("*"):
        if path.is_file():
            assert path.stat().st_mode & stat.S_IWRITE


def test_snapshot_two_cycle_isolation_across_update_and_build_core(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    lake_root = tmp_path / "lake"
    upstream_dir = tmp_path / "upstream"
    catalog_path = tmp_path / "datasets.yml"
    build_upstream_mirror(upstream_dir, catalog_path)

    code, out, err = run_cli(monkeypatch, capsys, lake_root, upstream_dir, "snapshot", "list")
    assert code == 0 and err == ""
    assert out.strip() == "no snapshots"

    code, _, err = run_cli(monkeypatch, capsys, lake_root, upstream_dir, "update", "--catalog", str(catalog_path))
    assert code == 0, err
    code, _, err = run_cli(monkeypatch, capsys, lake_root, upstream_dir, "build-core")
    assert code == 0, err

    code, out, err = run_cli(
        monkeypatch,
        capsys,
        lake_root,
        upstream_dir,
        "snapshot",
        "create",
        "--name",
        "baseline",
        "--note",
        "pre-mutation baseline",
    )
    assert code == 0 and err == "", err
    assert "baseline" in out

    code, auto_out, err = run_cli(monkeypatch, capsys, lake_root, upstream_dir, "snapshot", "create")
    assert code == 0 and err == "", err
    assert auto_out.strip()

    lake = LakeStore(lake_root)
    snapshots = lake.list_snapshots().records
    assert len(snapshots) == 2
    baseline_record = next(item for item in snapshots if item.snapshot_id == "baseline")
    assert baseline_record.note == "pre-mutation baseline"
    assert baseline_record.core_run_id is not None
    assert baseline_record.file_count == len(baseline_record.files)
    assert not (lake_root / "snapshots" / "baseline" / "raw").exists()
    assert_snapshot_files_writable(lake.snapshot_dir("baseline"))

    queries_by_format = (
        ("json", "SELECT game_id, stadium FROM core.game ORDER BY game_id"),
        ("csv", "SELECT game_id, play_id, epa FROM core.play ORDER BY game_id, play_id"),
        ("table", "SELECT count(*) AS ep_count FROM clean.expected_fantasy_points_week"),
        ("json", "SELECT count(*) AS sa_count FROM set_aside.expected_fantasy_points_week"),
    )
    baseline_query_outputs = []
    for output_format, sql in queries_by_format:
        code, q_out, q_err = run_cli(
            monkeypatch,
            capsys,
            lake_root,
            upstream_dir,
            "query",
            sql,
            "--snapshot",
            "baseline",
            "--format",
            output_format,
        )
        assert code == 0 and q_err == "", q_err
        baseline_query_outputs.append(q_out)

    baseline_profiles = []
    for table_name in ("core.play", "clean.expected_fantasy_points_week", "set_aside.expected_fantasy_points_week"):
        code, p_out, p_err = run_cli(
            monkeypatch,
            capsys,
            lake_root,
            upstream_dir,
            "profile",
            table_name,
            "--snapshot",
            "baseline",
            "--format",
            "json",
        )
        assert code == 0 and p_err == "", p_err
        baseline_profiles.append(p_out)

    with connect_lake(lake_root, snapshot="baseline") as conn:
        baseline_direct = run_read_only_query(
            conn,
            "SELECT g.stadium, count(*) AS plays, avg(p.epa) AS avg_epa "
            "FROM core.game AS g JOIN core.play AS p USING (game_id) "
            "GROUP BY g.stadium ORDER BY g.stadium",
        )

    mutate_upstream_mirror(upstream_dir)
    code, _, err = run_cli(monkeypatch, capsys, lake_root, upstream_dir, "update", "--catalog", str(catalog_path))
    assert code == 0, err
    code, _, err = run_cli(monkeypatch, capsys, lake_root, upstream_dir, "build-core")
    assert code == 0, err

    live_query_outputs = []
    for output_format, sql in queries_by_format:
        code, q_out, q_err = run_cli(
            monkeypatch, capsys, lake_root, upstream_dir, "query", sql, "--format", output_format
        )
        assert code == 0 and q_err == "", q_err
        live_query_outputs.append(q_out)

    assert live_query_outputs != baseline_query_outputs
    assert json.loads(live_query_outputs[0])[0]["stadium"] == "Mutated Stadium"
    assert json.loads(live_query_outputs[3]) == [{"sa_count": 2}]

    for index, (output_format, sql) in enumerate(queries_by_format):
        code, q_out, q_err = run_cli(
            monkeypatch,
            capsys,
            lake_root,
            upstream_dir,
            "query",
            sql,
            "--snapshot",
            "baseline",
            "--format",
            output_format,
        )
        assert code == 0 and q_err == "", q_err
        assert q_out == baseline_query_outputs[index]

    for index, table_name in enumerate(
        ("core.play", "clean.expected_fantasy_points_week", "set_aside.expected_fantasy_points_week")
    ):
        code, p_out, p_err = run_cli(
            monkeypatch,
            capsys,
            lake_root,
            upstream_dir,
            "profile",
            table_name,
            "--snapshot",
            "baseline",
            "--format",
            "json",
        )
        assert code == 0 and p_err == "", p_err
        assert p_out == baseline_profiles[index]

    with connect_lake(lake_root, snapshot="baseline") as conn:
        after_direct = run_read_only_query(
            conn,
            "SELECT g.stadium, count(*) AS plays, avg(p.epa) AS avg_epa "
            "FROM core.game AS g JOIN core.play AS p USING (game_id) "
            "GROUP BY g.stadium ORDER BY g.stadium",
        )
        assert after_direct == baseline_direct

    code, list_out, list_err = run_cli(monkeypatch, capsys, lake_root, upstream_dir, "snapshot", "list")
    assert code == 0 and list_err == ""
    assert "baseline" in list_out

    code, verify_out, verify_err = run_cli(
        monkeypatch, capsys, lake_root, upstream_dir, "snapshot", "verify", "baseline"
    )
    assert code == 0 and verify_err == "", verify_err
    assert "baseline" in verify_out

    for verify_args in (
        ("verify", "--catalog", str(catalog_path), "--snapshot", "baseline"),
        ("verify", "--catalog", str(catalog_path), "--snapshot", "baseline", "--deep"),
        ("verify", "--catalog", str(catalog_path), "--snapshot", "baseline", "--datasets", "schedules"),
    ):
        code, _, v_err = run_cli(monkeypatch, capsys, lake_root, upstream_dir, *verify_args)
        assert code == 0, v_err


def test_snapshot_tamper_detection_catches_mutations_deletions_extra_files_and_bad_manifests(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    lake_root = tmp_path / "lake"
    upstream_dir = tmp_path / "upstream"
    catalog_path = tmp_path / "datasets.yml"
    build_upstream_mirror(upstream_dir, catalog_path)

    for args in (
        ("update", "--catalog", str(catalog_path)),
        ("build-core",),
        ("snapshot", "create", "--name", "target"),
    ):
        code, _, err = run_cli(monkeypatch, capsys, lake_root, upstream_dir, *args)
        assert code == 0, err

    lake = LakeStore(lake_root)
    snap_dir = lake.snapshot_dir("target")
    assert lake.verify_snapshot("target").valid

    tamper_targets = [
        snap_dir / "core" / "game.parquet",
        snap_dir / "clean" / "schedules" / "games.parquet",
        snap_dir / "set_aside" / "expected_fantasy_points_week" / "ep_weekly_2025.parquet",
        snap_dir / "manifest" / "core_state.json",
    ]
    for target_file in tamper_targets:
        original_bytes = target_file.read_bytes()
        try:
            target_file.write_bytes(original_bytes[:-1] + bytes([original_bytes[-1] ^ 0xFF]))
            verification = verify_snapshot(lake, "target")
            assert not verification.valid and verification.errors

            for cmd in (
                ("snapshot", "verify", "target"),
                ("verify", "--catalog", str(catalog_path), "--snapshot", "target"),
            ):
                code, _, err = run_cli(monkeypatch, capsys, lake_root, upstream_dir, *cmd)
                assert code == 1
                assert "ERROR" in err and "Traceback" not in err
        finally:
            target_file.write_bytes(original_bytes)

    assert verify_snapshot(lake, "target").valid

    deleted_target = snap_dir / "core" / "player.parquet"
    deleted_bytes = deleted_target.read_bytes()
    deleted_target.unlink()
    try:
        assert not verify_snapshot(lake, "target").valid
        code, _, err = run_cli(monkeypatch, capsys, lake_root, upstream_dir, "snapshot", "verify", "target")
        assert code == 1 and "ERROR" in err and "Traceback" not in err
    finally:
        deleted_target.write_bytes(deleted_bytes)

    extra_file = snap_dir / "core" / "rogue.parquet"
    extra_file.write_bytes(b"rogue")
    try:
        assert not verify_snapshot(lake, "target").valid
        code, _, err = run_cli(
            monkeypatch,
            capsys,
            lake_root,
            upstream_dir,
            "verify",
            "--catalog",
            str(catalog_path),
            "--snapshot",
            "target",
        )
        assert code == 1 and "ERROR" in err and "Traceback" not in err
    finally:
        extra_file.unlink()

    manifest_path = snap_dir / "snapshot.json"
    original_manifest = manifest_path.read_text(encoding="utf-8")
    try:
        manifest_path.write_text("{corrupt json", encoding="utf-8")
        assert not verify_snapshot(lake, "target").valid
        assert list(list_snapshots(lake).unreadable) == ["target"]
        with pytest.raises(ValueError):
            snapshot_store(lake, "target")
        for cmd in (
            ("snapshot", "verify", "target"),
            ("verify", "--catalog", str(catalog_path), "--snapshot", "target"),
            ("query", "SELECT 1", "--snapshot", "target"),
            ("snapshot", "list"),
        ):
            code, _, err = run_cli(monkeypatch, capsys, lake_root, upstream_dir, *cmd)
            assert code == 1 and "ERROR" in err and "Traceback" not in err

        parsed_manifest = json.loads(original_manifest)
        parsed_manifest["file_count"] = 999
        manifest_path.write_text(json.dumps(parsed_manifest), encoding="utf-8")
        assert not verify_snapshot(lake, "target").valid

        parsed_manifest = json.loads(original_manifest)
        parsed_manifest["snapshot_id"] = "other"
        manifest_path.write_text(json.dumps(parsed_manifest), encoding="utf-8")
        assert not verify_snapshot(lake, "target").valid
        with pytest.raises(ValueError):
            snapshot_store(lake, "target")

        parsed_manifest = json.loads(original_manifest)
        parsed_manifest["files"][0]["relative_path"] = "../escape.parquet"
        manifest_path.write_text(json.dumps(parsed_manifest), encoding="utf-8")
        assert not verify_snapshot(lake, "target").valid

        base_manifest = json.loads(original_manifest)
        clean_entry = next(entry for entry in base_manifest["files"] if entry["relative_path"].startswith("clean/"))
        core_game_entry = next(
            entry for entry in base_manifest["files"] if entry["relative_path"] == "core/game.parquet"
        )
        clean_rel = clean_entry["relative_path"]
        clean_dir_prefix, clean_leaf = clean_rel.split("/", 1)
        duplicate_alias_paths = (
            f"{clean_dir_prefix}/./{clean_leaf}",
            f"{clean_dir_prefix}//{clean_leaf}",
            f"{clean_rel}/",
            "CORE/game.parquet",
        )
        for alias_path in duplicate_alias_paths:
            base_entry = core_game_entry if alias_path == "CORE/game.parquet" else clean_entry
            mutated = json.loads(original_manifest)
            mutated["files"].append(
                {
                    "relative_path": alias_path,
                    "size_bytes": base_entry["size_bytes"],
                    "sha256": base_entry["sha256"],
                }
            )
            mutated["file_count"] = len(mutated["files"])
            mutated["total_bytes"] = sum(item["size_bytes"] for item in mutated["files"])
            manifest_path.write_text(json.dumps(mutated), encoding="utf-8")
            assert not verify_snapshot(lake, "target").valid
            code, _, err = run_cli(monkeypatch, capsys, lake_root, upstream_dir, "snapshot", "verify", "target")
            assert code == 1 and "ERROR" in err and "Traceback" not in err

        for replacement_path, target_rel in (
            ("CORE/game.parquet", "core/game.parquet"),
            (f"{clean_rel}/", clean_rel),
        ):
            mutated = json.loads(original_manifest)
            for item in mutated["files"]:
                if item["relative_path"] == target_rel:
                    item["relative_path"] = replacement_path
            manifest_path.write_text(json.dumps(mutated), encoding="utf-8")
            assert not verify_snapshot(lake, "target").valid
    finally:
        manifest_path.write_text(original_manifest, encoding="utf-8")

    assert verify_snapshot(lake, "target").valid


def test_snapshot_list_shows_the_readable_snapshots_and_names_each_unreadable_one(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    lake_root = tmp_path / "lake"
    upstream_dir = tmp_path / "upstream"
    catalog_path = tmp_path / "datasets.yml"
    build_upstream_mirror(upstream_dir, catalog_path)

    for args in (
        ("update", "--catalog", str(catalog_path)),
        ("build-core",),
        ("snapshot", "create", "--name", "first"),
        ("snapshot", "create", "--name", "second"),
    ):
        code, _, err = run_cli(monkeypatch, capsys, lake_root, upstream_dir, *args)
        assert code == 0, err

    lake = LakeStore(lake_root)
    first_manifest = lake.snapshot_dir("first") / "snapshot.json"
    original_manifest = first_manifest.read_text(encoding="utf-8")
    payload = json.loads(original_manifest)
    payload["snapshot_id"] = "second"
    first_manifest.write_text(json.dumps(payload), encoding="utf-8")
    (lake.snapshots_dir / "bad name").mkdir()
    (lake.snapshots_dir / "missing_manifest").mkdir()

    listing = list_snapshots(lake)
    assert [record.snapshot_id for record in listing.records] == ["second"]
    assert sorted(listing.unreadable) == ["bad name", "first", "missing_manifest"]
    code, out, err = run_cli(monkeypatch, capsys, lake_root, upstream_dir, "snapshot", "list")
    assert code == 1 and "Traceback" not in err
    assert [line.split()[0] for line in out.strip().splitlines()[1:]] == ["second"]
    error_lines = [line for line in err.splitlines() if re.match(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z ERROR ", line)]
    assert len(error_lines) == 3

    first_manifest.write_text(original_manifest, encoding="utf-8")
    (lake.snapshots_dir / "bad name").rmdir()
    (lake.snapshots_dir / "missing_manifest").rmdir()
    listing = list_snapshots(lake)
    assert [record.snapshot_id for record in listing.records] == ["first", "second"]
    assert not listing.unreadable
    code, out, err = run_cli(monkeypatch, capsys, lake_root, upstream_dir, "snapshot", "list")
    assert code == 0, err
    assert [line.split()[0] for line in out.strip().splitlines()[1:]] == ["first", "second"]


def test_missing_snapshot_manifest_rejected_by_connect_lake_and_snapshot_store(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    lake_root = tmp_path / "lake"
    upstream_dir = tmp_path / "upstream"
    catalog_path = tmp_path / "datasets.yml"
    build_upstream_mirror(upstream_dir, catalog_path)

    for args in (
        ("update", "--catalog", str(catalog_path)),
        ("build-core",),
        ("snapshot", "create", "--name", "target"),
    ):
        code, _, err = run_cli(monkeypatch, capsys, lake_root, upstream_dir, *args)
        assert code == 0, err

    lake = LakeStore(lake_root)
    with connect_lake(lake_root, snapshot="target") as conn:
        assert run_read_only_query(conn, "SELECT count(*) FROM core.game").rows == ((2,),)
    assert lake.snapshot_store("target").read_only is True

    manifest_path = lake.snapshot_dir("target") / "snapshot.json"
    manifest_path.unlink()

    assert not verify_snapshot(lake, "target").valid
    with pytest.raises(ValueError):
        snapshot_store(lake, "target")
    with pytest.raises(ValueError):
        lake.snapshot_store("target")
    with pytest.raises(ValueError):
        connect_lake(lake_root, snapshot="target")
    assert list(list_snapshots(lake).unreadable) == ["target"]
    for cmd in (
        ("query", "SELECT 1", "--snapshot", "target"),
        ("profile", "core.game", "--snapshot", "target"),
        ("snapshot", "verify", "target"),
        ("snapshot", "list"),
    ):
        code, _, err = run_cli(monkeypatch, capsys, lake_root, upstream_dir, *cmd)
        assert code == 1 and "ERROR" in err and "Traceback" not in err


def test_create_snapshot_rejects_damaged_or_colliding_core_without_backup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    lake_root = tmp_path / "lake"
    upstream_dir = tmp_path / "upstream"
    catalog_path = tmp_path / "datasets.yml"
    build_upstream_mirror(upstream_dir, catalog_path)

    for args in (
        ("update", "--catalog", str(catalog_path)),
        ("build-core",),
    ):
        code, _, err = run_cli(monkeypatch, capsys, lake_root, upstream_dir, *args)
        assert code == 0, err

    lake = LakeStore(lake_root)
    assert not lake.core_backup_dir.exists()

    player_parquet = lake.core_dir / "player.parquet"
    player_bytes = player_parquet.read_bytes()
    player_parquet.unlink()
    try:
        with pytest.raises(ValueError):
            create_snapshot(lake, name="missing_player")
        code, _, err = run_cli(
            monkeypatch, capsys, lake_root, upstream_dir, "snapshot", "create", "--name", "missing_player"
        )
        assert code == 1 and "ERROR" in err and "Traceback" not in err
        assert not (lake.snapshots_dir / "missing_player").exists()
    finally:
        player_parquet.write_bytes(player_bytes)

    game_parquet = lake.core_dir / "game.parquet"
    game_bytes = game_parquet.read_bytes()
    game_parquet.write_bytes(game_bytes[:-1] + bytes([game_bytes[-1] ^ 0xFF]))
    try:
        with pytest.raises(ValueError):
            create_snapshot(lake, name="mutated_game")
        assert not (lake.snapshots_dir / "mutated_game").exists()
    finally:
        game_parquet.write_bytes(game_bytes)

    colliding_dir = lake.core_dir / "game"
    colliding_dir.mkdir(parents=True, exist_ok=True)
    (colliding_dir / "part.parquet").write_bytes(game_bytes)
    try:
        with pytest.raises(ValueError):
            create_snapshot(lake, name="colliding_core")
        assert not (lake.snapshots_dir / "colliding_core").exists()
    finally:
        (colliding_dir / "part.parquet").unlink()
        colliding_dir.rmdir()

    created = create_snapshot(lake, name="intact_after_restore")
    assert created.snapshot_id == "intact_after_restore"
    assert verify_snapshot(lake, "intact_after_restore").valid


def test_snapshot_validation_duplicates_missing_core_and_readonly_guards(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    empty_lake = LakeStore(tmp_path / "empty_lake")
    empty_lake.root_dir.mkdir(parents=True, exist_ok=True)
    with pytest.raises(ValueError):
        create_snapshot(empty_lake, name="no_core")
    code, _, err = run_cli(monkeypatch, capsys, empty_lake.root_dir, None, "snapshot", "create", "--name", "no_core")
    assert code == 1 and "ERROR" in err and "Traceback" not in err

    empty_lake.core_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({"x": [1]}).write_parquet(empty_lake.core_dir / "game.parquet")
    with pytest.raises(ValueError):
        create_snapshot(empty_lake, name="missing_state")

    lake_root = tmp_path / "lake"
    upstream_dir = tmp_path / "upstream"
    catalog_path = tmp_path / "datasets.yml"
    build_upstream_mirror(upstream_dir, catalog_path)
    for args in (
        ("update", "--catalog", str(catalog_path)),
        ("build-core",),
        ("snapshot", "create", "--name", "Alpha"),
    ):
        code, _, err = run_cli(monkeypatch, capsys, lake_root, upstream_dir, *args)
        assert code == 0, err

    lake = LakeStore(lake_root)
    for duplicate_name in ("Alpha", "alpha"):
        with pytest.raises(ValueError):
            lake.create_snapshot(name=duplicate_name)
        code, _, err = run_cli(
            monkeypatch, capsys, lake_root, upstream_dir, "snapshot", "create", "--name", duplicate_name
        )
        assert code == 1 and "ERROR" in err and "Traceback" not in err

    invalid_ids = (
        "",
        ".",
        "..",
        "../escape",
        "a/b",
        "a\\b",
        "C:drive",
        "bad\x00id",
        "   ",
        "Alpha.",
        " Alpha",
        "Alpha ",
        "CON",
        "NUL.txt",
        "com1",
        "x" * 129,
    )
    for bad_id in invalid_ids:
        with pytest.raises(ValueError):
            validate_snapshot_id(bad_id)
        with pytest.raises(ValueError):
            lake.create_snapshot(name=bad_id)
        with pytest.raises(ValueError):
            lake.verify_snapshot(bad_id)
        with pytest.raises(ValueError):
            connect_lake(lake_root, snapshot=bad_id)
        for cli_cmd in (
            ("snapshot", "create", "--name", bad_id),
            ("snapshot", "verify", bad_id),
            ("verify", "--catalog", str(catalog_path), "--snapshot", bad_id),
            ("query", "SELECT 1", "--snapshot", bad_id),
            ("profile", "core.game", "--snapshot", bad_id),
        ):
            code, _, err = run_cli(monkeypatch, capsys, lake_root, upstream_dir, *cli_cmd)
            assert code == 1 and "ERROR" in err and "Traceback" not in err

    missing_verification = lake.verify_snapshot("missing")
    assert not missing_verification.valid
    assert missing_verification.checked_file_count == 0
    with pytest.raises(ValueError):
        connect_lake(lake_root, snapshot="missing")
    for cli_cmd in (
        ("snapshot", "verify", "missing"),
        ("verify", "--catalog", str(catalog_path), "--snapshot", "missing"),
        ("query", "SELECT 1", "--snapshot", "missing"),
        ("profile", "core.game", "--snapshot", "missing"),
    ):
        code, _, err = run_cli(monkeypatch, capsys, lake_root, upstream_dir, *cli_cmd)
        assert code == 1 and "ERROR" in err and "Traceback" not in err

    read_only_snap = lake.snapshot_store("Alpha")
    assert read_only_snap.read_only is True
    with pytest.raises(PermissionError):
        read_only_snap.acquire_lock()
    with pytest.raises(PermissionError):
        read_only_snap.create_snapshot(name="nested")
    with pytest.raises(PermissionError):
        read_only_snap.append_run_record({})
    with pytest.raises(PermissionError):
        read_only_snap.save_ingest_manifest({})
    core_state = read_only_snap.load_core_state()
    assert core_state is not None
    with pytest.raises(PermissionError):
        read_only_snap.save_core_state(core_state)
    quality_report = read_only_snap.load_quality_report()
    assert quality_report is not None
    with pytest.raises(PermissionError):
        read_only_snap.save_quality_report(quality_report)
    assert isinstance(SnapshotRecord.model_validate(lake.list_snapshots().records[0].model_dump()), SnapshotRecord)


def test_create_snapshot_validates_ingest_and_freshness_records_core_code_sha_and_formats_run_width(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    lake_root = tmp_path / "lake"
    upstream_dir = tmp_path / "upstream"
    catalog_path = tmp_path / "datasets.yml"
    build_upstream_mirror(upstream_dir, catalog_path)

    for args in (
        ("update", "--catalog", str(catalog_path)),
        ("build-core",),
    ):
        code, _, err = run_cli(monkeypatch, capsys, lake_root, upstream_dir, *args)
        assert code == 0, err

    lake = LakeStore(lake_root)
    original_core_state = lake.load_core_state()
    assert original_core_state is not None
    custom_core_state = original_core_state.model_copy(update={"code_sha256": "a" * 64})
    lake.save_core_state(custom_core_state)

    report_path = lake.manifest_dir / "quality_report.json"
    original_report = report_path.read_text(encoding="utf-8")
    stale_report = json.loads(original_report)
    stale_report["run_id"] = "core_stale_previous_run"
    report_path.write_text(json.dumps(stale_report), encoding="utf-8")

    untracked_clean = lake.clean_dir / "schedules" / "extra.parquet"
    pl.DataFrame({"x": [1]}).write_parquet(untracked_clean)
    try:
        with pytest.raises(ValueError):
            create_snapshot(lake, name="untracked_clean")
    finally:
        untracked_clean.unlink()

    untracked_sa = lake.set_aside_dir / "schedules" / "extra.parquet"
    untracked_sa.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({"x": [1]}).write_parquet(untracked_sa)
    try:
        with pytest.raises(ValueError):
            create_snapshot(lake, name="untracked_sa")
    finally:
        untracked_sa.unlink()

    sa_file = lake.clean_file_path("expected_fantasy_points_week", "ep_weekly_2025.parquet")
    sa_ep_path = lake.set_aside_file_path("expected_fantasy_points_week", "ep_weekly_2025.parquet")
    sa_bytes = sa_ep_path.read_bytes()
    sa_ep_path.write_bytes(b"corrupt")
    try:
        with pytest.raises(ValueError):
            create_snapshot(lake, name="bad_set_aside")
    finally:
        sa_ep_path.write_bytes(sa_bytes)

    clean_bytes = sa_file.read_bytes()
    sa_file.write_bytes(b"corrupt")
    try:
        with pytest.raises(ValueError):
            create_snapshot(lake, name="bad_clean")
    finally:
        sa_file.write_bytes(clean_bytes)

    stale_core_state = custom_core_state.model_copy(
        update={"clean_inputs": {**custom_core_state.clean_inputs, "clean/schedules/games.parquet": "f" * 64}}
    )
    lake.save_core_state(stale_core_state)
    with pytest.raises(ValueError):
        create_snapshot(lake, name="stale_core")
    lake.save_core_state(custom_core_state)

    created = create_snapshot(lake, name="checked_snap", note="snapshot_note")
    assert created.code_sha256 == "a" * 64
    snap_dir = lake.snapshot_dir("checked_snap")
    assert not (snap_dir / "manifest" / "quality_report.json").exists()
    assert verify_snapshot(lake, "checked_snap").valid

    code, out, err = run_cli(monkeypatch, capsys, lake_root, upstream_dir, "snapshot", "list")
    assert code == 0, err
    lines = out.strip().splitlines()
    assert len(lines) == 2
    run_end = lines[1].index(created.core_run_id) + len(created.core_run_id)
    assert lines[1][run_end:].startswith("  ")
    assert lines[1].endswith("snapshot_note")
