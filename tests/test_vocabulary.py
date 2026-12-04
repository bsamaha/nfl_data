"""Tests for the domain vocabulary contract (`catalog/vocabulary.yml`), schema auditor, and AST model auditor."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import polars as pl
import pytest
import yaml
from pydantic import ValidationError

from nfl_lake.platform.store import LakeStore
from nfl_lake.platform.vocabulary import (
    DEFAULT_VOCABULARY_PATH,
    VocabularyContract,
    analyze_schema_tokens,
    audit_lake_vocabulary,
    audit_python_models,
    audit_schemas,
    extract_python_model_fields,
    format_audit_report,
    format_token_report,
    load_vocabulary,
    main,
)
from nfl_lake.silver.nfl.core import build_core_tables

GAME_1 = "2025_01_KC_OAK"
GAME_2 = "2025_22_LAR_BUF"


def _minimal_contract(*, baseline: dict[str, list[str]] | None = None) -> VocabularyContract:
    payload: dict[str, object] = {
        "contexts": {
            "core": {
                "time_boundary": "mixed_fact",
                "strict_column_audit": False,
                "pass_through_tables": ["play"],
                "owned_column_prefixes": ["expected_", "ngs_", "pfr_", "opponent_", "team_"],
            },
            "features": {
                "time_boundary": "pre_kickoff_and_outcome",
                "strict_column_audit": True,
                "pass_through_tables": [],
            },
            "projections": {
                "time_boundary": "pre_kickoff",
                "strict_column_audit": True,
                "pass_through_tables": [],
            },
            "draftkings_contest": {
                "time_boundary": "pre_slate_lock_and_outcome",
                "strict_column_audit": True,
                "pass_through_tables": [],
            },
        },
        "canonical_keys": {
            "game_id": {"data_type": "VARCHAR", "description": "Game ID."},
            "season": {"data_type": "INTEGER", "description": "Season."},
        },
        "prefixes": {
            "expected_": {
                "meaning": "ffopportunity model",
                "time_boundary": "post_play_model",
                "allowed_schemas": ["core", "features"],
                "forbidden_patterns": ["(^|_)expected_(starting_)?qb_"],
            },
            "target_": {
                "meaning": "pass target stat",
                "time_boundary": "mixed_fact",
                "allowed_schemas": ["core"],
            },
            "projected_": {
                "meaning": "pre-kickoff forecast",
                "time_boundary": "pre_kickoff",
                "allowed_schemas": ["features", "projections"],
            },
            "realized_": {
                "meaning": "post-game outcome",
                "time_boundary": "post_game",
                "allowed_schemas": ["features", "draftkings_contest"],
            },
        },
        "bare_homographs": ["position", "status", "points"],
        "overloaded_columns": {"core.game_depth_chart.depth_rank": "weekly vs snapshot rank"},
        "forbidden_abbreviations": [
            {"pattern": "dk", "canonical": "draftkings", "description": "Spell out draftkings."},
            {"pattern": "opp", "canonical": "opponent", "description": "Spell out opponent."},
            {
                "pattern": "rush_yac",
                "canonical": "rush_yards_after_contact",
                "description": "Avoid overloading yac.",
            },
            {
                "pattern": "per_att",
                "canonical": "per_carry",
                "description": "Spell out attempt or carry.",
                "strict_schemas_only": True,
            },
        ],
        "time_boundary_rules": {
            "enforced_schemas": ["features", "projections"],
            "lookback_suffix_pattern": r"_(l\d+|season|ewma)$",
            "post_kickoff_only": ["home_qb_name", "referee", "status_description_abbr"],
            "today_snapshot_only": ["last_season", "status", "position_group"],
            "post_kickoff_source_tables": {
                "core.team_game": {"pre_kickoff_columns": ["game_id", "team", "opponent", "season"]},
                "core.player_game": {"pre_kickoff_columns": ["game_id", "gsis_id", "season", "roster_position"]},
            },
            "require_lookback_prefixes": ["expected_", "ngs_", "pfr_"],
        },
        "retired_terms": [
            {"pattern": r"\blegacy_metric\b", "replacement": "modern_metric", "reason": "retired test term"},
        ],
        "python_audit": {
            "infrastructure_modules": ["ingest", "store"],
            "module_contexts": {"draftkings": "draftkings_contest"},
        },
    }
    if baseline is not None:
        payload["known_baseline"] = baseline
    return VocabularyContract.model_validate(payload)


def _write_clean(lake: LakeStore, dataset_name: str, filename: str, frame: pl.DataFrame) -> Path:
    dest_path = lake.clean_file_path(dataset_name, filename)
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    int_cols = [pl.col(name).cast(pl.Int32) for name, dtype in frame.schema.items() if dtype == pl.Int64]
    (frame.with_columns(int_cols) if int_cols else frame).write_parquet(dest_path)
    return dest_path


def _names(column_names: str) -> list[str]:
    return column_names.split()


def _filler(column_names: str, value: object, row_count: int) -> dict[str, list[object]]:
    return {column_name: [value] * row_count for column_name in _names(column_names)}


def _populate_valid_clean_lake(lake: LakeStore) -> None:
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
                    """fg_att pat_att penalty_yards def_tds special_teams_tds fumble_recovery_tds fumble_recovery_opp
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
    _write_clean(
        lake,
        "stats_player_week",
        "stats_player_week_2025.parquet",
        pl.DataFrame(
            player_rows,
            schema=_names(
                """game_id player_id season week season_type team opponent_team completions attempts passing_yards
                passing_tds passing_interceptions carries rushing_yards rushing_tds receptions targets receiving_yards
                receiving_tds"""
            ),
            orient="row",
        )
        .with_columns(
            pl.col("player_id").str.slice(-2).alias("position"),
            pl.col("player_id").replace_strict(full_name_by_stat_player).alias("player_display_name"),
            *[pl.lit(0.0).alias(column_name) for column_name in _names("target_share air_yards_share wopr")],
            *[
                pl.lit(0).alias(column_name)
                for column_name in _names(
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
            pl.lit("ACT").alias("status"),
            pl.lit("12").alias("jersey_number"),
        ),
    )

    _write_clean(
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

    _write_clean(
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
    _write_clean(
        lake,
        "snap_counts",
        "snap_counts_2025.parquet",
        pl.DataFrame(
            snap_rows,
            schema=_names("game_id season team opponent pfr_player_id position offense_snaps offense_pct"),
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
    _write_clean(
        lake,
        "pbp",
        "play_by_play_2025.parquet",
        pl.DataFrame(
            pbp_rows,
            schema=_names(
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
            pl.lit(0.0).alias("receiving_yards"),
            pl.lit(0.0).alias("penalty_yards"),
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
                    """offense_personnel defense_personnel offense_players defense_players route
                    defense_man_zone_type defense_coverage_type""",
                    "x",
                    1,
                ),
                **_filler("defenders_in_box number_of_pass_rushers n_offense n_defense", 11, 1),
                **_filler("ngs_air_yards time_to_throw", 2.5, 1),
            }
        ),
    )

    plays = pl.read_parquet(lake.clean_file_path("pbp", "play_by_play_2025.parquet"))
    _write_clean(
        lake,
        "ftn_charting",
        "ftn_charting_2025.parquet",
        pl.DataFrame(
            {
                "nflverse_game_id": plays["game_id"],
                "nflverse_play_id": plays["play_id"].cast(pl.Int64),
                "is_play_action": plays["play_type"] == "pass",
                **_filler("starting_hash qb_location read_thrown", "x", plays.height),
                **_filler("n_offense_backfield n_defense_box n_blitzers n_pass_rushers", 1, plays.height),
                **_filler(
                    """is_no_huddle is_motion is_screen_pass is_rpo is_trick_play is_qb_out_of_pocket
                    is_interception_worthy is_throw_away is_catchable_ball is_contested_ball is_created_reception
                    is_drop is_qb_sneak is_qb_fault_sack""",
                    False,
                    plays.height,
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

    _write_clean(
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
                **_filler("last_name first_name football_name full_name elias_id", "x", 7),
            }
        ),
    )

    _write_clean(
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
                "aggressiveness": [15.0, 15.0, 15.0],
                "expected_completion_percentage": [65.0, 65.0, 65.0],
                **_filler(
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
        _write_clean(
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
                    **_filler(stat_columns, 1.5, 2),
                }
            ),
        )

    _write_clean(
        lake,
        "pfr_week_pass",
        "advstats_week_pass_2025.parquet",
        pl.DataFrame(
            {
                "game_id": [GAME_1, GAME_2],
                "pfr_player_id": ["LvQb00", "BufQb00"],
                "passing_drops": [1, 2],
                **_filler(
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
        _write_clean(
            lake,
            f"pfr_week_{stat_kind}",
            f"advstats_week_{stat_kind}_2025.parquet",
            pl.DataFrame({"game_id": [GAME_1], "pfr_player_id": [pfr_player_id], **_filler(stat_columns, 1.0, 1)}),
        )


def test_repo_vocabulary_loads_and_refuses_invalid_entries():
    vocab = load_vocabulary(DEFAULT_VOCABULARY_PATH)
    assert {
        "bronze_nflverse",
        "bronze_markets",
        "silver",
        "gold",
        "projections",
        "draftkings_contest",
        "simulation",
        "lineup_optimizer",
    } <= set(vocab.contexts)
    assert {
        "game_id",
        "gsis_id",
        "slate_id",
        "draftable_id",
        "lineup_id",
        "entry_id",
        "captured_at_utc",
        "source_name",
        "market_type",
        "american_odds",
        "decimal_odds",
        "implied_probability",
        "vig_free_probability",
        "line_value",
        "bid_price",
        "ask_price",
        "settlement_value",
    } <= set(vocab.canonical_keys)
    assert len(vocab.retired_terms) == 16
    all_baseline_entries = (
        *vocab.known_baseline.homographs,
        *vocab.known_baseline.bare_homographs,
        *vocab.known_baseline.abbreviation_drift,
        *vocab.known_baseline.type_drift,
        *vocab.known_baseline.time_boundary_violations,
        *vocab.known_baseline.retired_terms,
        *vocab.known_baseline.code_fields,
    )
    assert not any(entry.startswith(("features.", "gold.")) for entry in all_baseline_entries)

    base = yaml.safe_load(DEFAULT_VOCABULARY_PATH.read_text(encoding="utf-8"))

    with pytest.raises(ValidationError):
        VocabularyContract.model_validate({**base, "extra_key": True})

    bad_prefixes = {
        **base["prefixes"],
        "broken_": {"meaning": "bad", "time_boundary": "pre_kickoff", "allowed_schemas": ["unknown_schema"]},
    }
    with pytest.raises(ValidationError):
        VocabularyContract.model_validate({**base, "prefixes": bad_prefixes})

    bad_regex_prefixes = {
        **base["prefixes"],
        "broken_": {
            "meaning": "bad",
            "time_boundary": "pre_kickoff",
            "allowed_schemas": ["features"],
            "forbidden_patterns": ["[unclosed"],
        },
    }
    with pytest.raises(ValidationError):
        VocabularyContract.model_validate({**base, "prefixes": bad_regex_prefixes})

    leaking_post_game_prefixes = {
        **base["prefixes"],
        "realized_": {"meaning": "bad", "time_boundary": "post_game", "allowed_schemas": ["projections"]},
    }
    with pytest.raises(ValidationError):
        VocabularyContract.model_validate({**base, "prefixes": leaking_post_game_prefixes})

    with pytest.raises(ValidationError):
        VocabularyContract.model_validate(
            {
                **base,
                "retired_terms": [{"pattern": "[unclosed", "replacement": "fixed", "reason": "bad"}],
            }
        )

    with pytest.raises(ValidationError):
        VocabularyContract.model_validate(
            {
                **base,
                "time_boundary_rules": {
                    **base["time_boundary_rules"],
                    "lookback_suffix_pattern": "[unclosed",
                },
            }
        )

    with pytest.raises(ValidationError):
        VocabularyContract.model_validate(
            {
                **base,
                "time_boundary_rules": {
                    **base["time_boundary_rules"],
                    "post_kickoff_only": ["shared_col"],
                    "today_snapshot_only": ["shared_col"],
                },
            }
        )

    with pytest.raises(ValidationError):
        VocabularyContract.model_validate(
            {
                **base,
                "time_boundary_rules": {
                    **base["time_boundary_rules"],
                    "enforced_schemas": ["unknown_schema"],
                },
            }
        )

    with pytest.raises(ValidationError):
        VocabularyContract.model_validate(
            {
                **base,
                "time_boundary_rules": {
                    **base["time_boundary_rules"],
                    "post_kickoff_source_tables": {"unknown_schema.bad_table": {"pre_kickoff_columns": ["a"]}},
                },
            }
        )

    with pytest.raises(ValidationError):
        VocabularyContract.model_validate(
            {
                **base,
                "python_audit": {
                    "infrastructure_modules": [],
                    "module_contexts": {"draftkings": "unknown_schema"},
                },
            }
        )


def test_audit_detects_homographs_bare_names_abbreviations_type_drift_and_retired_terms():
    contract = _minimal_contract()
    retired_col = f"{'legacy'}_{'metric'}"
    schemas = {
        ("core", "play"): {
            "game_id": "VARCHAR",
            "season": "INTEGER",
            "position": "VARCHAR",
            "passing_yards": "DOUBLE",
        },
        ("core", "game_depth_chart"): {
            "game_id": "VARCHAR",
            "depth_rank": "INTEGER",
            "status": "VARCHAR",
        },
        ("core", "player_game"): {
            "game_id": "VARCHAR",
            "passing_yards": "INTEGER",
            "ngs_rush_ryoe_per_att": "DOUBLE",
            "team_rush_yac_avg": "DOUBLE",
        },
        ("features", "player_game_features"): {
            "game_id": "VARCHAR",
            "season": "DOUBLE",
            "expected_qb_epa": "DOUBLE",
            "target_yards": "DOUBLE",
            "opp_dk_points": "DOUBLE",
            "ngs_rush_ryoe_per_att_l8": "DOUBLE",
            "position": "VARCHAR",
            retired_col: "DOUBLE",
        },
        ("features", retired_col): {
            "game_id": "VARCHAR",
        },
    }
    report = audit_schemas(schemas, contract)
    assert not report.passed
    by_category = {(f.category, f.key) for f in report.unexpected}
    assert ("homographs", "core.game_depth_chart.depth_rank") in by_category
    assert ("homographs", "features.player_game_features.expected_qb_epa") in by_category
    assert ("homographs", "features.player_game_features.target_yards") in by_category
    assert ("bare_homographs", "core.game_depth_chart.status") in by_category
    assert ("bare_homographs", "features.player_game_features.position") in by_category
    assert ("bare_homographs", "core.play.position") not in by_category
    assert ("abbreviation_drift", "features.player_game_features.opp_dk_points") in by_category
    assert ("abbreviation_drift", "features.player_game_features.ngs_rush_ryoe_per_att_l8") in by_category
    assert ("abbreviation_drift", "core.player_game.team_rush_yac_avg") in by_category
    assert ("abbreviation_drift", "core.player_game.ngs_rush_ryoe_per_att") not in by_category
    assert ("type_drift", "passing_yards") in by_category
    assert ("type_drift", "season") in by_category
    assert ("retired_terms", f"features.player_game_features.{retired_col}") in by_category
    assert ("retired_terms", f"features.{retired_col}") in by_category


def test_audit_enforces_time_boundaries_and_lookback_suffixes():
    contract = _minimal_contract()
    passing_schemas = {
        ("core", "team_game"): {
            "game_id": "VARCHAR",
            "team": "VARCHAR",
            "opponent": "VARCHAR",
            "season": "INTEGER",
            "points_allowed_excluding_offense": "INTEGER",
        },
        ("core", "player_game"): {
            "game_id": "VARCHAR",
            "gsis_id": "VARCHAR",
            "season": "INTEGER",
            "roster_position": "VARCHAR",
            "passing_yards": "INTEGER",
            "rushing_yards": "INTEGER",
        },
        ("features", "player_game_features"): {
            "game_id": "VARCHAR",
            "season": "INTEGER",
            "roster_position": "VARCHAR",
            "expected_total_fantasy_points_l8": "DOUBLE",
            "ngs_rec_avg_separation_season": "DOUBLE",
            "pfr_rush_yards_after_contact_avg_ewma": "DOUBLE",
            "realized_draftkings_points": "DOUBLE",
        },
        ("projections", "player_game_projections"): {
            "game_id": "VARCHAR",
            "season": "INTEGER",
            "roster_position": "VARCHAR",
            "projected_draftkings_points": "DOUBLE",
        },
    }
    clean_report = audit_schemas(passing_schemas, contract)
    assert clean_report.passed

    leaking_schemas = {
        **passing_schemas,
        ("features", "leaky_features"): {
            "game_id": "VARCHAR",
            "season": "INTEGER",
            "home_qb_name": "VARCHAR",
            "referee": "VARCHAR",
            "status_description_abbr": "VARCHAR",
            "last_season": "INTEGER",
            "position_group": "VARCHAR",
            "passing_yards": "INTEGER",
            "points_allowed_excluding_offense": "INTEGER",
            "expected_total_fantasy_points": "DOUBLE",
            "ngs_rec_avg_separation": "DOUBLE",
            "pfr_rush_yards_after_contact_avg": "DOUBLE",
        },
        ("projections", "leaky_projections"): {
            "game_id": "VARCHAR",
            "season": "INTEGER",
            "realized_draftkings_points": "DOUBLE",
            "passing_yards": "INTEGER",
        },
    }
    failing_report = audit_schemas(leaking_schemas, contract)
    assert not failing_report.passed
    by_category = {(f.category, f.key) for f in failing_report.unexpected}
    assert ("time_boundary_violations", "features.leaky_features.home_qb_name") in by_category
    assert ("time_boundary_violations", "features.leaky_features.referee") in by_category
    assert ("time_boundary_violations", "features.leaky_features.status_description_abbr") in by_category
    assert ("time_boundary_violations", "features.leaky_features.last_season") in by_category
    assert ("time_boundary_violations", "features.leaky_features.position_group") in by_category
    assert ("time_boundary_violations", "features.leaky_features.passing_yards") in by_category
    assert ("time_boundary_violations", "features.leaky_features.points_allowed_excluding_offense") in by_category
    assert ("time_boundary_violations", "features.leaky_features.expected_total_fantasy_points") in by_category
    assert ("time_boundary_violations", "features.leaky_features.ngs_rec_avg_separation") in by_category
    assert ("time_boundary_violations", "features.leaky_features.pfr_rush_yards_after_contact_avg") in by_category
    assert ("time_boundary_violations", "projections.leaky_projections.passing_yards") in by_category
    assert ("homographs", "projections.leaky_projections.realized_draftkings_points") in by_category


def test_future_step6_and_step7_contexts_accept_canonical_and_reject_traps():
    vocab = load_vocabulary(DEFAULT_VOCABULARY_PATH)
    valid_future_schemas = {
        ("projections", "player_game_projections"): {
            "projection_run_id": "VARCHAR",
            "model_id": "VARCHAR",
            "projection_as_of_utc": "TIMESTAMP WITH TIME ZONE",
            "game_id": "VARCHAR",
            "gsis_id": "VARCHAR",
            "team": "VARCHAR",
            "season": "INTEGER",
            "week": "INTEGER",
            "kickoff_utc": "TIMESTAMP WITH TIME ZONE",
            "classic_position": "VARCHAR",
            "projected_draftkings_points_p50": "DOUBLE",
            "is_projected_starter": "BOOLEAN",
            "implied_team_total": "DOUBLE",
        },
        ("draftkings_contest", "slate_pool"): {
            "slate_id": "VARCHAR",
            "slate_lock_utc": "TIMESTAMP WITH TIME ZONE",
            "draftable_id": "VARCHAR",
            "draftkings_player_id": "VARCHAR",
            "pool_entity_type": "VARCHAR",
            "gsis_id": "VARCHAR",
            "team": "VARCHAR",
            "game_id": "VARCHAR",
            "eligible_positions": "VARCHAR",
            "draftkings_salary": "INTEGER",
        },
        ("draftkings_contest", "contest_ownership"): {
            "contest_id": "VARCHAR",
            "slate_id": "VARCHAR",
            "draftable_id": "VARCHAR",
            "realized_ownership_pct": "DOUBLE",
            "realized_contest_payout_usd": "DOUBLE",
        },
        ("simulation", "player_trial"): {
            "simulation_run_id": "VARCHAR",
            "trial_index": "INTEGER",
            "slate_id": "VARCHAR",
            "draftable_id": "VARCHAR",
            "simulated_draftkings_points": "DOUBLE",
        },
        ("lineup_optimizer", "lineup_slot_pick"): {
            "portfolio_id": "VARCHAR",
            "lineup_id": "VARCHAR",
            "slate_id": "VARCHAR",
            "draftable_id": "VARCHAR",
            "lineup_slot": "VARCHAR",
            "projected_ownership_pct": "DOUBLE",
            "simulated_optimal_rate": "DOUBLE",
            "implied_ownership_leverage_pct": "DOUBLE",
        },
    }
    clean_report = audit_schemas(valid_future_schemas, vocab, check_stale_baseline=False)
    assert clean_report.passed

    trapped_schemas = {
        ("projections", "trapped_projections"): {
            "game_id": "VARCHAR",
            "pred_points": "DOUBLE",
            "proj_yards": "DOUBLE",
            "est_receptions": "DOUBLE",
            "forecast_touchdowns": "DOUBLE",
            "actual_yards": "DOUBLE",
            "label_points": "DOUBLE",
            "outcome_points": "DOUBLE",
            "fpts": "DOUBLE",
            "fp": "DOUBLE",
            "pts": "DOUBLE",
            "yds": "DOUBLE",
            "yd": "DOUBLE",
            "own": "DOUBLE",
            "sim": "DOUBLE",
            "sal": "INTEGER",
            "pos": "VARCHAR",
            "exp": "DOUBLE",
            "cpt": "BOOLEAN",
            "mult": "DOUBLE",
            "corr": "DOUBLE",
            "cov": "DOUBLE",
            "prob": "DOUBLE",
            "var": "DOUBLE",
            "tgt": "DOUBLE",
            "ev": "DOUBLE",
            "realized_points": "DOUBLE",
            "simulated_points": "DOUBLE",
            "expected_ownership_pct": "DOUBLE",
        },
        ("draftkings_contest", "trapped_contest"): {
            "draft_group_id": "VARCHAR",
            "roster_slot_id": "VARCHAR",
            "ownership": "DOUBLE",
            "lineup_ownership_pct": "DOUBLE",
            "salary": "INTEGER",
        },
    }
    trapped_report = audit_schemas(trapped_schemas, vocab, check_stale_baseline=False)
    assert not trapped_report.passed
    flagged_keys = {item.key for item in trapped_report.unexpected}
    for col in trapped_schemas[("projections", "trapped_projections")]:
        if col != "game_id":
            assert f"projections.trapped_projections.{col}" in flagged_keys
    for col in trapped_schemas[("draftkings_contest", "trapped_contest")]:
        assert f"draftkings_contest.trapped_contest.{col}" in flagged_keys


def test_audit_ratchet_suppresses_baseline_and_flags_stale_baseline():
    contract = _minimal_contract(
        baseline={
            "homographs": ["core.game_depth_chart.depth_rank", "features.team_game_features.target_points"],
            "bare_homographs": ["core.player.status"],
            "abbreviation_drift": ["features.team_game_features.opp_points"],
            "type_drift": ["passing_yards"],
        }
    )
    passing_schemas = {
        ("core", "game_depth_chart"): {"game_id": "VARCHAR", "depth_rank": "INTEGER"},
        ("core", "player"): {"game_id": "VARCHAR", "status": "VARCHAR"},
        ("core", "play"): {"game_id": "VARCHAR", "passing_yards": "DOUBLE"},
        ("core", "player_game"): {"game_id": "VARCHAR", "passing_yards": "INTEGER"},
        ("features", "team_game_features"): {
            "game_id": "VARCHAR",
            "target_points": "DOUBLE",
            "opp_points": "DOUBLE",
        },
    }
    passing_report = audit_schemas(passing_schemas, contract)
    assert passing_report.passed
    assert passing_report.unexpected == ()
    assert passing_report.stale_baseline == ()
    assert len(passing_report.baseline) == 5

    core_only_subset = {
        ("core", "game_depth_chart"): {"game_id": "VARCHAR", "depth_rank": "INTEGER"},
        ("core", "player"): {"game_id": "VARCHAR", "status": "VARCHAR"},
        ("core", "play"): {"game_id": "VARCHAR", "passing_yards": "DOUBLE"},
        ("core", "player_game"): {"game_id": "VARCHAR", "passing_yards": "INTEGER"},
    }
    subset_report = audit_schemas(core_only_subset, contract)
    assert subset_report.passed
    assert subset_report.stale_baseline == ()

    stale_and_new_schemas = {
        ("core", "game_depth_chart"): {"game_id": "VARCHAR", "depth_rank": "INTEGER"},
        ("core", "player"): {"game_id": "VARCHAR", "latest_roster_status": "VARCHAR"},
        ("core", "play"): {"game_id": "VARCHAR", "passing_yards": "INTEGER"},
        ("core", "player_game"): {"game_id": "VARCHAR", "passing_yards": "INTEGER"},
        ("features", "team_game_features"): {
            "game_id": "VARCHAR",
            "realized_points": "DOUBLE",
            "opp_points": "DOUBLE",
            "new_dk_metric": "DOUBLE",
        },
    }
    failing_report = audit_schemas(stale_and_new_schemas, contract)
    assert not failing_report.passed
    assert [(f.category, f.key) for f in failing_report.unexpected] == [
        ("abbreviation_drift", "features.team_game_features.new_dk_metric")
    ]
    assert failing_report.stale_baseline == (
        "bare_homographs:core.player.status",
        "homographs:features.team_game_features.target_points",
        "type_drift:passing_yards",
    )

    suppressed_stale = audit_schemas(stale_and_new_schemas, contract, check_stale_baseline=False)
    assert suppressed_stale.stale_baseline == ()
    assert [(f.category, f.key) for f in suppressed_stale.unexpected] == [
        ("abbreviation_drift", "features.team_game_features.new_dk_metric")
    ]


def test_python_ast_model_audit_and_live_package(tmp_path: Path):
    extracted = extract_python_model_fields(
        {
            "base_models": (
                "from pydantic import BaseModel\n"
                "from typing import ClassVar\n"
                "class StrictBase(BaseModel):\n"
                "    model_config = {'frozen': True}\n"
                "    kind: ClassVar[str] = 'base'\n"
            ),
            "domain_models": (
                "from dataclasses import dataclass\n"
                "from typing import NamedTuple, TypedDict\n"
                "from .base_models import StrictBase\n"
                "class ChildModel(StrictBase):\n"
                "    projected_points: float\n"
                "@dataclass(frozen=True)\n"
                "class RowData:\n"
                "    game_id: str\n"
                "    _internal: int\n"
                "class MappingRow(TypedDict):\n"
                "    gsis_id: str\n"
                "class PairRow(NamedTuple):\n"
                "    team: str\n"
            ),
        }
    )
    assert [(item.module, item.class_name, item.field_name, item.model_kind) for item in extracted] == [
        ("domain_models", "ChildModel", "projected_points", "pydantic"),
        ("domain_models", "RowData", "game_id", "dataclass"),
        ("domain_models", "MappingRow", "gsis_id", "typed_dict"),
        ("domain_models", "PairRow", "team", "named_tuple"),
    ]

    retired_token = f"{'legacy'}_{'metric'}"
    pkg_dir = tmp_path / "pkg"
    pkg_dir.mkdir()
    (pkg_dir / "ingest.py").write_text(
        "from dataclasses import dataclass\n@dataclass\nclass PlanSummary:\n    target_file_count: int\n",
        encoding="utf-8",
    )
    (pkg_dir / "draftkings.py").write_text(
        (
            "from pydantic import BaseModel\n"
            "class YardageBonus(BaseModel):\n"
            "    threshold: int\n"
            "    points: float\n"
            "class BadRules(BaseModel):\n"
            "    realized_points: float\n"
            "    projected_points: float\n"
            "    dk_salary: int\n"
            f"    {retired_token}: str\n"
        ),
        encoding="utf-8",
    )
    contract = _minimal_contract(
        baseline={
            "code_fields": [
                "draftkings.YardageBonus.points",
                "draftkings.CaptainMultiplier.points",
                "other_module.SomeModel.points",
            ]
        }
    )
    pkg_report = audit_python_models(pkg_dir, contract)
    assert not pkg_report.passed
    assert [(f.category, f.key) for f in pkg_report.unexpected] == [
        ("abbreviation_drift", "draftkings.BadRules.dk_salary"),
        ("homographs", "draftkings.BadRules.projected_points"),
        ("retired_terms", f"draftkings.BadRules.{retired_token}"),
    ]
    assert [f.key for f in pkg_report.baseline] == ["draftkings.YardageBonus.points"]
    assert pkg_report.stale_baseline == ("code_fields:draftkings.CaptainMultiplier.points",)

    live_report = audit_python_models()
    assert live_report.passed
    assert live_report.unexpected == ()
    assert live_report.stale_baseline == ()
    assert [item.key for item in live_report.baseline] == [
        "platform.draftkings.PointsAllowedBracket.points",
        "platform.draftkings.YardageBonus.points",
    ]


def test_token_discovery_surfaces_short_rare_pairs_and_excludes_pass_through():
    vocab = load_vocabulary(DEFAULT_VOCABULARY_PATH)
    schemas = {
        ("silver", "play"): {"sentinelxyz_metric": "DOUBLE", "play_id": "INTEGER"},
        ("silver", "player_game"): {"rushing_yards": "INTEGER", "touchdown": "INTEGER"},
        ("gold", "player_game_features"): {
            "exp_points_l8": "DOUBLE",
            "expected_points_l8": "DOUBLE",
            "touchdowns_l8": "DOUBLE",
            "dk_tag_metric": "DOUBLE",
            "target_share_l8": "DOUBLE",
            "targat_share_l8": "DOUBLE",
        },
    }
    report = analyze_schema_tokens(schemas, vocab)
    assert report.tables_analyzed == 2
    assert {item.token for item in report.short_tokens} >= {"dk", "exp"}
    assert "sentinelxyz" not in {item.token for item in report.rare_tokens}
    assert any(pair.first == "touchdown" and pair.second == "touchdowns" for pair in report.singular_plural_pairs)
    assert any(pair.first == "exp" and pair.second == "expected" for pair in report.prefix_pairs)
    assert any(pair.first == "targat" and pair.second == "target" for pair in report.near_synonyms)
    assert any(item.token == "dk" for item in report.cross_layer_only_tokens)

    with_pass_through = analyze_schema_tokens(schemas, vocab, include_pass_through=True)
    assert with_pass_through.tables_analyzed == 3
    assert any(item.token == "sentinelxyz" for item in with_pass_through.rare_tokens)

    text_output = format_token_report(report)
    assert "sentinelxyz" not in text_output
    parsed = json.loads(format_token_report(report, as_json=True))
    assert parsed["tables_analyzed"] == 2
    assert parsed["distinct_tokens"] == report.distinct_tokens


def test_cli_and_lake_audit_on_core_tables(tmp_path: Path, capsys: pytest.CaptureFixture[str]):
    lake = LakeStore(tmp_path / "lake")
    _populate_valid_clean_lake(lake)
    summary = build_core_tables(lake)
    assert summary.report.passed

    report = audit_lake_vocabulary(lake.root_dir, schemas=("silver",))
    assert report.passed
    assert report.tables_audited == 9
    assert report.unexpected == ()
    assert report.stale_baseline == ()
    assert len(report.baseline) == 10

    rendered = format_audit_report(report, as_json=True)
    parsed = json.loads(rendered)
    assert parsed["passed"] is True
    assert parsed["tables_audited"] == 9
    assert parsed["unexpected"] == []

    assert main(["--root", str(lake.root_dir), "--schemas", "silver", "--json"]) == 0
    schema_payload = json.loads(capsys.readouterr().out)
    assert schema_payload["passed"] is True
    assert len(schema_payload["baseline"]) == 10

    assert main(["--code", "--json"]) == 0
    code_payload = json.loads(capsys.readouterr().out)
    assert code_payload["passed"] is True
    assert len(code_payload["baseline"]) == 2

    assert main(["--root", str(lake.root_dir), "--schemas", "silver", "--code", "--json"]) == 0
    combined_payload = json.loads(capsys.readouterr().out)
    assert combined_payload["passed"] is True
    assert len(combined_payload["baseline"]) == 12

    assert main(["--root", str(lake.root_dir), "--schemas", "silver", "--tokens", "--json"]) == 0
    token_payload = json.loads(capsys.readouterr().out)
    assert token_payload["tables_analyzed"] == 8

    assert main(["--root", str(tmp_path / "missing_lake")]) == 1
    capsys.readouterr()
