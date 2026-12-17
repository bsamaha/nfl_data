"""Classic feature tables, on the league that fake_league.py generates and on a small lake written here: point-in-time
rows, row-order invariance, candidates, checks, the CLI and snapshots."""

from __future__ import annotations

import errno
import json
import math
import os
import re
import shutil
import threading
from collections.abc import Callable, Iterator
from dataclasses import replace
from datetime import UTC, date, datetime
from pathlib import Path
from typing import NamedTuple
from zoneinfo import ZoneInfo

import fake_league
import polars as pl
import pytest
import yaml
from conftest import (
    REPO_CATALOG,
    CliResult,
    IngestedLake,
    LeagueBuild,
    checksums_of_files_under,
    filler,
    relative_checksums_under,
    shared_fixture_dir,
    words,
    write_clean,
)

from nfl_lake.bronze.batch.catalog import load_catalog
from nfl_lake.bronze.batch.ingest import run_update
from nfl_lake.bronze.batch.source import LocalFolderSource
from nfl_lake.gold.features.builder import (
    FEATURE_TABLE_KEYS,
    FEATURE_TABLE_SPECS,
    FEATURES_LAYER_SPEC,
    FeaturesBuildFailed,
    FeaturesRebuiltBeforeKickoff,
    build_feature_tables,
    build_feature_validation_checks,
    verify_feature_tables,
)
from nfl_lake.platform import layer
from nfl_lake.platform.changes import floats_differ_sql
from nfl_lake.platform.query import connect_lake, run_read_only_query
from nfl_lake.platform.sql import ExecutionBudget, open_utc_duckdb, quote_name, sql_path, use_execution_budget
from nfl_lake.platform.store import LakeStore, compute_file_sha256, list_snapshots
from nfl_lake.platform.vocabulary import audit_lake_vocabulary
from nfl_lake.silver.nfl.checks import CheckOutcome, parquet_column_types
from nfl_lake.silver.nfl.core import build_silver_nfl_tables


def _lit_cols(mapping: dict[str, object], *, dtype: pl.DataType | None = None) -> list[pl.Expr]:
    return [
        pl.lit(val, dtype=dtype).alias(col) if dtype is not None else pl.lit(val).alias(col)
        for col, val in mapping.items()
    ]


def _populate_multiweek_lake(lake: LakeStore) -> None:
    sched_df = pl.DataFrame(
        {
            "game_id": [
                "2025_01_KC_BUF",
                "2025_02_BUF_KC",
                "2025_02_MIA_NYJ",
                "2025_03_KC_BUF",
                "2025_04_KC_MIA",
                "2025_19_BUF_KC",
            ],
            "season": [2025] * 6,
            "game_type": ["REG", "REG", "REG", "REG", "REG", "WC"],
            "week": [1, 2, 2, 3, 4, 19],
            "gameday": ["2025-09-07", "2025-09-14", "2025-09-14", "2025-09-21", "2025-09-28", "2026-01-11"],
            "gametime": ["13:00", "13:00", "13:00", "13:00", "13:00", "16:30"],
            "home_team": ["BUF", "KC", "NYJ", "BUF", "MIA", "KC"],
            "away_team": ["KC", "BUF", "MIA", "KC", "KC", "BUF"],
            "home_score": [17, 21, 14, 20, None, None],
            "away_score": [24, 14, 10, 27, None, None],
            "spread_line": [-2.5, 3.5, 1.5, -1.5, -3.5, 2.5],
            "total_line": [47.5, 45.5, 41.5, 48.5, 46.5, 48.0],
            "home_moneyline": [120, -165, -125, 105, 150, -140],
            "away_moneyline": [-140, 140, 105, -125, -180, 120],
            "home_qb_id": ["00-BUFQB1", "00-KCQB2", "00-NYJQB1", "00-BUFQB1", "00-MIAQB1", "00-KCQB1"],
            "away_qb_id": ["00-KCQB1", "00-BUFQB1", "00-MIAQB1", "00-KCQB1", "00-KCQB1", "00-BUFQB1"],
        }
    ).with_columns(
        pl.col("home_qb_id").alias("home_qb_name"),
        pl.col("away_qb_id").alias("away_qb_name"),
        pl.col("home_team").alias("stadium_id"),
        pl.col("home_team").alias("stadium"),
        pl.when(pl.col("home_score").is_not_null())
        .then(pl.lit(68))
        .otherwise(pl.lit(None, dtype=pl.Int64))
        .alias("temp"),
        pl.when(pl.col("home_score").is_not_null())
        .then(pl.lit(7))
        .otherwise(pl.lit(None, dtype=pl.Int64))
        .alias("wind"),
        *_lit_cols({"location": "Home", "home_rest": 7, "away_rest": 7, "roof": "outdoors", "surface": "grass"}),
        *[pl.lit("x").alias(c) for c in words("weekday home_coach away_coach referee old_game_id pfr espn")],
        *[
            pl.lit(0).alias(c)
            for c in words("result total overtime div_game home_spread_odds away_spread_odds over_odds under_odds")
        ],
    )
    write_clean(lake, "schedules", "games.parquet", sched_df)

    roles = (
        ("QB1", "QB", 1),
        ("QB2", "QB", 2),
        ("RB1", "RB", 3),
        ("RB2", "RB", 4),
        ("WR1", "WR", 5),
        ("WR2", "WR", 6),
        ("TE1", "TE", 7),
    )
    teams = ("KC", "BUF", "MIA", "NYJ")
    player_specs = [
        (f"00-{t}{r}", f"{t} {r}", pos, t, t, f"{t}{r}P", f"8{t[:2]}{i}") for t in teams for r, pos, i in roles
    ] + [(f"00-{t}OL{s}", f"{t} OL{s}", "OL", t, t, f"{t}Ol0{s}", f"9{t[:2]}{s}") for t in teams for s in range(1, 9)]
    write_clean(
        lake,
        "players",
        "players.parquet",
        pl.DataFrame(
            player_specs,
            schema=words("gsis_id display_name position latest_team draft_team pfr_id espn_id"),
            orient="row",
        ).with_columns(
            *_lit_cols(
                {
                    "rookie_season": 2021,
                    "last_season": 2025,
                    "birth_date": "1999-04-15",
                    "draft_round": 2,
                    "draft_pick": 45,
                }
            )
        ),
    )

    played_team_rows = [
        ("2025_01_KC_BUF", 1, "KC", "BUF", 24, "QB1", "RB1", 2, 1, 1, 0),
        ("2025_01_KC_BUF", 1, "BUF", "KC", 17, "QB1", "RB1", 1, 1, 1, 1),
        ("2025_02_BUF_KC", 2, "KC", "BUF", 21, "QB2", "RB2", 2, 1, 0, 0),
        ("2025_02_BUF_KC", 2, "BUF", "KC", 14, "QB1", "RB1", 1, 1, 0, 1),
        ("2025_02_MIA_NYJ", 2, "NYJ", "MIA", 14, "QB1", "RB1", 1, 1, 0, 0),
        ("2025_02_MIA_NYJ", 2, "MIA", "NYJ", 10, "QB1", "RB1", 1, 0, 1, 1),
        ("2025_03_KC_BUF", 3, "KC", "BUF", 27, "QB1", "RB1", 2, 1, 2, 0),
        ("2025_03_KC_BUF", 3, "BUF", "KC", 20, "QB1", "RB1", 1, 1, 2, 1),
    ]
    player_base = {
        **dict.fromkeys(
            words(
                "completions attempts passing_yards passing_tds passing_interceptions carries rushing_yards "
                "rushing_tds receptions targets receiving_yards receiving_tds fg_made pat_made"
            ),
            0,
        ),
        **dict.fromkeys(words("target_share air_yards_share wopr"), 0.0),
    }
    team_records, player_records, snap_records, pbp_records = [], [], [], []
    by_gid_team = {(r[0], r[2]): r for r in played_team_rows}
    for gid, wk, team, opp, pts, qb_r, rb_r, ptd, rtd, fgm, ints in played_team_rows:
        pat = ptd + rtd
        assert 6 * pat + 3 * fgm + pat == pts
        qb, rb, wr, te = f"00-{team}{qb_r}", f"00-{team}{rb_r}", f"00-{team}WR1", f"00-{team}TE1"
        opp_ints = by_gid_team[(gid, opp)][10]
        team_records.append((gid, team, opp, 2025, wk, ptd, ints, rtd, ptd, fgm, pat, opp_ints))
        common = {"game_id": gid, "season": 2025, "week": wk, "season_type": "REG", "team": team, "opponent_team": opp}
        pos_lines = (
            (
                qb,
                "QB",
                {
                    "completions": 22,
                    "attempts": 32,
                    "passing_yards": 250,
                    "passing_tds": ptd,
                    "passing_interceptions": ints,
                    "carries": 2,
                    "rushing_yards": 10,
                },
            ),
            (
                rb,
                "RB",
                {
                    "carries": 22,
                    "rushing_yards": 105,
                    "rushing_tds": rtd,
                    "receptions": 4,
                    "targets": 5,
                    "receiving_yards": 30,
                    "target_share": 5 / 30,
                    "air_yards_share": 0.1,
                    "wopr": 0.3,
                },
            ),
            (
                wr,
                "WR",
                {
                    "receptions": 12,
                    "targets": 17,
                    "receiving_yards": 155,
                    "receiving_tds": ptd,
                    "target_share": 17 / 30,
                    "air_yards_share": 0.65,
                    "wopr": 1.4,
                },
            ),
            (
                te,
                "TE",
                {
                    "receptions": 6,
                    "targets": 8,
                    "receiving_yards": 65,
                    "target_share": 8 / 30,
                    "air_yards_share": 0.25,
                    "wopr": 0.55,
                    "fg_made": fgm,
                    "pat_made": pat,
                },
            ),
        )
        player_records.extend(
            {**player_base, **common, "player_id": pid, "position": pos, **vals} for pid, pos, vals in pos_lines
        )
        snap_records.extend((gid, 2025, team, opp, f"{pid[3:]}P", pos, 60, 1.0) for pid, pos, _ in pos_lines)
        snap_records.extend((gid, 2025, team, opp, f"{team}Ol0{s}", "OL", 60, 1.0) for s in range(1, 9))

    for row in sched_df.filter(pl.col("home_score").is_not_null()).iter_rows(named=True):
        gid, ht, at, gd = row["game_id"], row["home_team"], row["away_team"], row["gameday"]
        hr, ar = by_gid_team[(gid, ht)], by_gid_team[(gid, at)]
        h_pts, a_pts = float(hr[4]), float(ar[4])
        for pid, side, opp, ptype, yl, qtr, hs, as_ in (
            (1.0, hr, ar, "pass", 15.0, 1, 7.0, 0.0),
            (2.0, hr, ar, "run", 4.0, 2, h_pts, 0.0),
            (3.0, ar, hr, "pass", 12.0, 2, h_pts, 7.0),
            (4.0, ar, hr, "run", 8.0, 3, h_pts, a_pts),
        ):
            tm, is_pass = side[2], ptype == "pass"
            pbp_records.append(
                {
                    "game_id": gid,
                    "play_id": pid,
                    "season": 2025,
                    "week": side[1],
                    "home_team": ht,
                    "away_team": at,
                    "posteam": tm,
                    "defteam": opp[2],
                    "passing_yards": 250.0 if is_pass else 0.0,
                    "rushing_yards": 0.0 if is_pass else 115.0,
                    "lateral_rushing_yards": 0.0,
                    "pass_touchdown": side[7] if is_pass else 0,
                    "rush_touchdown": 0 if is_pass else side[8],
                    "play_type": ptype,
                    "qb_dropback": 1.0 if is_pass else 0.0,
                    "passer_player_id": f"00-{tm}{side[5]}" if is_pass else None,
                    "rusher_player_id": None if is_pass else f"00-{tm}{side[6]}",
                    "receiver_player_id": f"00-{tm}WR1" if is_pass else None,
                    "yardline_100": yl,
                    "wp": 0.5,
                    "qtr": qtr,
                    "total_home_score": hs,
                    "total_away_score": as_,
                    "game_date": gd,
                    "sack": 2.0 if is_pass else 0.0,
                    "interception": side[10] if is_pass else 0,
                }
            )

    write_clean(
        lake,
        "stats_team_week",
        "stats_team_week_2025.parquet",
        pl.DataFrame(
            team_records,
            schema=words(
                "game_id team opponent_team season week passing_tds passing_interceptions rushing_tds receiving_tds fg_made pat_made def_interceptions"
            ),
            orient="row",
        ).with_columns(
            pl.col("fg_made").alias("fg_att"),
            pl.col("pat_made").alias("pat_att"),
            *_lit_cols(
                {
                    "season_type": "REG",
                    "completions": 22,
                    "attempts": 32,
                    "passing_yards": 250,
                    "carries": 24,
                    "rushing_yards": 115,
                    "receptions": 22,
                    "targets": 30,
                    "receiving_yards": 250,
                    "sacks_suffered": 2,
                    "passing_epa": 2.0,
                    "rushing_epa": 1.0,
                }
            ),
            *[
                pl.lit(0).alias(c)
                for c in words(
                    "fumbles_lost_total def_tds special_teams_tds fumble_recovery_tds fumble_recovery_opp "
                    "rushing_2pt_conversions receiving_2pt_conversions def_2pt_made def_safeties def_sacks "
                    "def_punt_blocks def_pat_blocks def_fg_blocks sack_fumbles_lost rushing_fumbles_lost receiving_fumbles_lost"
                )
            ],
        ),
    )

    display_by_id = {spec[0]: spec[1] for spec in player_specs}
    write_clean(
        lake,
        "stats_player_week",
        "stats_player_week_2025.parquet",
        pl.DataFrame(player_records)
        .with_columns(
            pl.col("player_id").replace_strict(display_by_id).alias("player_display_name"),
            pl.col("fg_made").alias("fg_att"),
            pl.col("fg_made").alias("fg_made_30_39"),
            pl.col("pat_made").alias("pat_att"),
            *_lit_cols(
                {
                    "sacks_suffered": 2,
                    "sack_yards_lost": -10,
                    "passing_epa": 1.5,
                    "passing_cpoe": 2.0,
                    "rushing_epa": 0.5,
                    "receiving_epa": 1.2,
                    "passing_air_yards": 180.0,
                }
            ),
            *[
                pl.lit(0).alias(c)
                for c in words(
                    "passing_2pt_conversions rushing_2pt_conversions receiving_2pt_conversions "
                    "rushing_fumbles_lost sack_fumbles_lost receiving_fumbles_lost fumbles_lost_total "
                    "fumble_recovery_tds special_teams_tds def_sack_yards fg_made_0_19 fg_made_20_29 fg_made_40_49 fg_made_50_59 fg_made_60_"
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
            ).alias("fantasy_points_ppr"),
        ),
    )

    write_clean(
        lake,
        "snap_counts",
        "snap_counts_2025.parquet",
        pl.DataFrame(
            snap_records,
            schema=words("game_id season team opponent pfr_player_id position offense_snaps offense_pct"),
            orient="row",
        ).with_columns(
            pl.col("pfr_player_id").alias("player"),
            *_lit_cols({"defense_snaps": 0, "defense_pct": 0.0, "st_snaps": 0, "st_pct": 0.0}),
        ),
    )

    write_clean(
        lake,
        "pbp",
        "play_by_play_2025.parquet",
        pl.DataFrame(pbp_records).with_columns(
            pl.col("play_id").alias("order_sequence"),
            (pl.col("play_type") == "pass").cast(pl.Int32).alias("pass_attempt"),
            (pl.col("play_type") == "run").cast(pl.Int32).alias("rush_attempt"),
            pl.col("passer_player_id").alias("passer_id"),
            (pl.col("pass_touchdown") + pl.col("rush_touchdown")).alias("touchdown"),
            pl.col("qb_dropback").alias("pass"),
            pl.col("home_team").alias("stadium"),
            pl.col("home_team").alias("game_stadium"),
            pl.col("home_team").alias("stadium_id"),
            *_lit_cols(
                {
                    "two_point_attempt": 0.0,
                    "qb_kneel": 0.0,
                    "qb_spike": 0.0,
                    "epa": 0.15,
                    "xpass": 0.6,
                    "qb_epa": 0.15,
                    "weather": "Sunny Temp: 68° F, Wind: NW 7 mph",
                    "roof": "outdoors",
                    "surface": "grass",
                    "temp": 68,
                    "wind": 7,
                    "tackle_with_assist": 0.0,
                }
            ),
            *[
                pl.lit(0).alias(c)
                for c in words("fumble safety defensive_two_point_conv posteam_score posteam_score_post")
            ],
            *[
                pl.lit(None, dtype=pl.String).alias(c)
                for c in words(
                    "tackle_with_assist_1_player_id fumble_recovery_1_player_id fumbled_1_team td_team td_player_id interception_player_id extra_point_result two_point_conv_result"
                )
            ],
        ),
    )

    active_weeks = [
        (1, "REG", ("KC", "BUF")),
        (2, "REG", teams),
        (3, "REG", ("KC", "BUF")),
        (4, "REG", ("KC", "MIA")),
        (19, "WC", ("KC", "BUF")),
    ]
    r_rows = [
        (
            2025,
            wk,
            gtype,
            team,
            f"00-{team}{role}",
            f"8{team[:2]}{idx}",
            f"{team} {role}",
            f"{team}{role}P",
            pos,
            pos,
            "INA" if (wk == 2 and team == "KC" and role == "WR2") else "ACT",
            "A01",
            idx,
            f"S{team}{idx}",
            f"Y{team}{idx}",
        )
        for wk, gtype, wk_teams in active_weeks
        for team in wk_teams
        for role, pos, idx in roles
    ]
    write_clean(
        lake,
        "weekly_rosters",
        "roster_weekly_2025.parquet",
        pl.DataFrame(
            r_rows,
            schema=words(
                "season week game_type team gsis_id espn_id full_name pfr_id position depth_chart_position status status_description_abbr jersey_number sleeper_id yahoo_id"
            ),
            orient="row",
        ),
    )

    write_clean(
        lake,
        "injuries",
        "injuries_2025.parquet",
        pl.DataFrame(
            {
                "season": [2025] * 4,
                "week": [2, 2, 2, 4],
                "game_type": ["REG"] * 4,
                "team": ["KC", "KC", "BUF", "KC"],
                "gsis_id": ["00-KCQB1", "00-KCRB1", "00-BUFWR1", "00-KCRB1"],
                "position": ["QB", "RB", "WR", "RB"],
                "report_primary_injury": ["Ankle", "Hamstring", "Knee", "Shoulder"],
                "report_secondary_injury": [None] * 4,
                "report_status": ["Out", "Out", "Questionable", "Questionable"],
                "practice_primary_injury": ["Ankle", "Hamstring", "Not injury related - resting p", "Shoulder"],
                "practice_secondary_injury": [None] * 4,
                "practice_status": ["Did Not Participate In Practice"] * 2 + ["Limited Participation in Practice"] * 2,
                "date_modified": [
                    datetime(2025, 9, 12, 19, 30, tzinfo=UTC),
                    datetime(2025, 9, 12, 19, 30, tzinfo=UTC),
                    datetime(2025, 9, 12, 19, 45, tzinfo=UTC),
                    datetime(2025, 9, 26, 19, 30, tzinfo=UTC),
                ],
            }
        ),
    )

    dc_week_rows = [
        (2025, team, wk, "REG", str(rank), "Offense", pos, f"00-{team}{role}", jersey, pos, f"{team} {role}")
        for wk, wk_teams in ((1, ("KC", "BUF")), (2, teams), (3, ("KC", "BUF")))
        for team in wk_teams
        for rank, pos, role, jersey in (
            *(
                (r, "QB", rl, str(r))
                for r, rl in enumerate(("QB2", "QB1") if (wk == 3 and team == "KC") else ("QB1", "QB2"), 1)
            ),
            *((r, "RB", rl, str(r + 20)) for r, rl in enumerate(("RB1", "RB2"), 1)),
            *((r, "WR", rl, str(r + 80)) for r, rl in enumerate(("WR1", "WR2"), 1)),
            (1, "TE", "TE1", "87"),
        )
    ]
    write_clean(
        lake,
        "depth_charts_week",
        "depth_charts_2025.parquet",
        pl.DataFrame(
            dc_week_rows,
            schema=words(
                "season club_code week game_type depth_team formation depth_position gsis_id jersey_number position full_name"
            ),
            orient="row",
        ).with_columns(
            pl.col("season").cast(pl.Int32),
            pl.col("week").cast(pl.Int32),
            *[pl.lit("x").alias(c) for c in words("last_name first_name football_name elias_id")],
        ),
    )

    snap_slots = [
        ("Offense", "9", "Quarterback", "QB", 9, 1, "QB1", 1),
        ("Offense", "9", "Quarterback", "QB", 9, 2, "QB2", 2),
        ("Offense", "11", "Running Back", "RB", 11, 1, "RB1", 3),
        ("Offense", "11", "Running Back", "RB", 11, 2, "RB2", 4),
        ("Offense", "1", "Wide Receiver", "WR", 1, 1, "WR1", 5),
        ("Offense", "2", "Wide Receiver", "WR", 2, 2, "WR2", 6),
        ("Offense", "10", "Tight End", "TE", 10, 1, "TE1", 7),
        ("Defense", "30", "Cornerback", "CB", 30, 1, "OL1", 11),
        ("Special Teams", "40", "Kicker", "PK", 40, 1, "TE1", 7),
    ]
    snap_dc_rows = [
        (
            dt_str,
            team,
            f"00-{team}{role}",
            f"8{team[:2]}{idx}",
            f"{team} {role}",
            grp[:1],
            grp,
            pid_c,
            pname,
            pabb,
            pslot,
            prank,
        )
        for dt_str, snap_teams in (("2025-09-21T14:00:00Z", ("KC", "BUF")), ("2025-09-26T14:00:00Z", ("KC", "MIA")))
        for team in snap_teams
        for grp, pid_c, pname, pabb, pslot, prank, role, idx in snap_slots
    ]
    write_clean(
        lake,
        "depth_charts_snapshot",
        "depth_charts_2025.parquet",
        pl.DataFrame(
            snap_dc_rows,
            schema=words(
                "dt team gsis_id espn_id player_name pos_grp_id pos_grp pos_id pos_name pos_abb pos_slot pos_rank"
            ),
            orient="row",
        ),
    )

    write_clean(
        lake,
        "ngs_passing",
        "ngs_passing.parquet",
        pl.DataFrame(
            {
                "season": [2025],
                "season_type": ["REG"],
                "week": [1],
                "player_gsis_id": ["00-KCQB1"],
                "attempts": [32],
                "aggressiveness": [15.0],
                "expected_completion_percentage": [66.0],
                **filler(
                    "avg_time_to_throw avg_completed_air_yards avg_intended_air_yards avg_air_yards_differential max_completed_air_distance avg_air_yards_to_sticks completion_percentage_above_expectation avg_air_distance max_air_distance",
                    2.4,
                    1,
                ),
            }
        ),
    )
    write_clean(
        lake,
        "ngs_rushing",
        "ngs_rushing.parquet",
        pl.DataFrame(
            {
                "season": [2025],
                "season_type": ["REG"],
                "week": [1],
                "player_gsis_id": ["00-KCRB1"],
                "percent_attempts_gte_eight_defenders": [20.0],
                **filler(
                    "efficiency avg_time_to_los expected_rush_yards rush_yards_over_expected rush_yards_over_expected_per_att rush_pct_over_expected",
                    0.5,
                    1,
                ),
            }
        ),
    )
    write_clean(
        lake,
        "ngs_receiving",
        "ngs_receiving.parquet",
        pl.DataFrame(
            {
                "season": [2025],
                "season_type": ["REG"],
                "week": [1],
                "player_gsis_id": ["00-KCWR1"],
                "percent_share_of_intended_air_yards": [30.0],
                **filler(
                    "avg_cushion avg_separation avg_intended_air_yards avg_yac avg_expected_yac avg_yac_above_expectation",
                    2.8,
                    1,
                ),
            }
        ),
    )
    for ds_name, pfr_pid, stat_cols in (
        (
            "pfr_week_pass",
            "KCQB1P",
            "passing_drops passing_drop_pct passing_bad_throws passing_bad_throw_pct times_sacked times_blitzed times_hurried times_hit times_pressured times_pressured_pct",
        ),
        (
            "pfr_week_rush",
            "KCRB1P",
            "rushing_yards_before_contact rushing_yards_before_contact_avg rushing_yards_after_contact rushing_yards_after_contact_avg rushing_broken_tackles",
        ),
        (
            "pfr_week_rec",
            "KCWR1P",
            "receiving_broken_tackles receiving_drop receiving_drop_pct receiving_int receiving_rat",
        ),
        (
            "pfr_week_def",
            "KCOl01",
            "def_ints def_targets def_completions_allowed def_completion_pct def_yards_allowed def_receiving_td_allowed def_passer_rating_allowed def_adot def_air_yards_completed def_yards_after_catch def_times_blitzed def_times_hurried def_times_hitqb def_sacks def_pressures def_tackles_combined def_missed_tackles def_missed_tackle_pct",
        ),
    ):
        write_clean(
            lake,
            ds_name,
            f"advstats_{ds_name[4:]}_2025.parquet",
            pl.DataFrame(
                {
                    "game_id": ["2025_01_KC_BUF"],
                    "pfr_player_id": [pfr_pid],
                    "season": [2025],
                    "week": [1],
                    "team": ["KC"],
                    "opponent": ["BUF"],
                    **filler(stat_cols, 0.2, 1),
                }
            ),
        )

    assert build_silver_nfl_tables(lake).published


@pytest.fixture(scope="module")
def multiweek_build(tmp_path_factory: pytest.TempPathFactory) -> Iterator[LakeStore]:
    def _build(root: Path) -> dict[str, object]:
        lake = LakeStore(root / "lake")
        _populate_multiweek_lake(lake)
        assert build_feature_tables(lake).published
        return {"checksums": relative_checksums_under(root)}

    root, metadata = shared_fixture_dir(tmp_path_factory, "multiweek_build", _build)
    yield LakeStore(root / "lake")
    assert relative_checksums_under(root) == metadata["checksums"], "a test wrote to multiweek_build"


@pytest.fixture
def multiweek_lake(tmp_path: Path, multiweek_build: LakeStore) -> LakeStore:
    lake = LakeStore(tmp_path / "lake")
    shutil.copytree(multiweek_build.root_dir, lake.root_dir)
    return lake


def read_features(lake: LakeStore, table_name: str) -> pl.DataFrame:
    return pl.read_parquet(lake.features_dir / f"{table_name}.parquet")


def _share_of_the_snaps_at_his_position(role: str, position: str) -> float:
    shares = fake_league.OFFENSE_SNAP_SHARES
    return shares[role] / sum(shares[playing_role] for playing_role in fake_league.ROLES_THAT_PLAY[position])


def _targets_a_game(season: int, week: int, team: str) -> int:
    roles = fake_league.roles_for(season, week, team)
    return sum(targets for role, (targets, *_) in fake_league.RECEIVING_LINES.items() if role in roles)


VACATED_SHARE_COLUMNS = words(
    "team_vacated_target_share_l4 team_vacated_air_yards_share_l4 team_vacated_carry_share_l4 "
    "same_position_vacated_snap_share_l4"
)


def _write_core_as_it_stood_before(
    league_lake: LakeStore, lake: LakeStore, kickoff_utc: datetime, season: int, week: int
) -> None:
    source_dir, dest_dir = league_lake.core_dir, lake.core_dir
    (dest_dir / "play").mkdir(parents=True)
    shutil.copyfile(source_dir / "player.parquet", dest_dir / "player.parquet")

    listed = (pl.col("season") < season) | ((pl.col("season") == season) & (pl.col("week") <= week))
    on_the_schedule = listed | ((pl.col("season") == season) & (pl.col("game_type") == "REG"))
    not_yet_played = pl.col("kickoff_utc") >= kickoff_utc
    games = pl.read_parquet(source_dir / "game.parquet").filter(on_the_schedule)
    betting_lines = words(
        "spread_line total_line home_implied_total away_implied_total home_moneyline away_moneyline "
        "home_vig_free_win_probability away_vig_free_win_probability home_spread_odds away_spread_odds over_odds under_odds"
    )
    unknown_at_the_cut = (
        (not_yet_played, words("home_score away_score result total overtime box_scores_add_up temp wind")),
        (~listed, betting_lines),
    )
    games = games.with_columns(
        *(
            pl.when(unknown)
            .then(pl.lit(None, dtype=games.schema[column_name]))
            .otherwise(pl.col(column_name))
            .alias(column_name)
            for unknown, column_names in unknown_at_the_cut
            for column_name in column_names
        ),
        *(
            pl.when(not_yet_played).then(pl.lit("00-PREGAME-DUMMY")).otherwise(pl.col(column_name)).alias(column_name)
            for column_name in ("home_qb_id", "away_qb_id")
        ),
        pl.when(not_yet_played & pl.col("roof").is_in(["open", "closed"]))
        .then(pl.lit(None, dtype=games.schema["roof"]))
        .otherwise(pl.col("roof"))
        .alias("roof"),
    )
    games.write_parquet(dest_dir / "game.parquet")

    played_game_ids = games.filter(pl.col("home_score").is_not_null())["game_id"].to_list()
    for table_name in ("team_game", "player_game"):
        pl.read_parquet(source_dir / f"{table_name}.parquet").filter(
            pl.col("game_id").is_in(played_game_ids)
        ).write_parquet(dest_dir / f"{table_name}.parquet")
    for play_path in sorted((source_dir / "play").glob("*.parquet")):
        pl.read_parquet(play_path).filter(pl.col("game_id").is_in(played_game_ids)).write_parquet(
            dest_dir / "play" / play_path.name
        )

    games_to_come = games.filter(listed & not_yet_played)
    teams_to_play = sorted({*games_to_come["home_team"], *games_to_come["away_team"]})
    before_their_game = (pl.col("season") == season) & (pl.col("week") == week) & pl.col("team").is_in(teams_to_play)
    pl.read_parquet(source_dir / "player_week_availability.parquet").filter(listed).with_columns(
        pl.when(before_their_game & (pl.col("roster_status") == "INA"))
        .then(pl.lit("ACT"))
        .otherwise(pl.col("roster_status"))
        .alias("roster_status")
    ).write_parquet(dest_dir / "player_week_availability.parquet")
    pl.read_parquet(source_dir / "game_depth_chart.parquet").filter(
        pl.col("game_id").is_in(games.filter(listed)["game_id"].to_list())
        & (pl.col("snapshot_utc").is_null() | (pl.col("snapshot_utc") < kickoff_utc))
    ).write_parquet(dest_dir / "game_depth_chart.parquet")


def _each_teams_next_game(core_dir: Path) -> pl.DataFrame:
    games = pl.read_parquet(core_dir / "game.parquet")
    team_games = pl.concat(
        games.select(
            "game_id",
            "kickoff_utc",
            (pl.col("div_game") == 1).alias("is_division_game"),
            pl.col(f"{side}_team").alias("team"),
            pl.col(f"{side}_score").alias("points"),
        )
        for side in ("home", "away")
    )
    next_game = pl.col("points", "is_division_game").shift(-1).over("team").name.prefix("next_game_")
    return (
        team_games.sort("kickoff_utc", "game_id")
        .select("game_id", "team", next_game)
        .with_columns(pl.col("next_game_points").fill_null(0))
    )


def _columns_named_by(outcome: CheckOutcome) -> set[tuple[str, str]]:
    rows = [dict(zip(outcome.columns, row, strict=True)) for row in outcome.sample_rows]
    return {(row["table_name"], row["column_name"]) for row in rows}


def _lake_with_the_league_core(league_build: LeagueBuild, tmp_path: Path) -> LakeStore:
    lake = LakeStore(tmp_path / "lake")
    shutil.copytree(league_build.lake.core_dir, lake.core_dir)
    lake.save_layer_state("core", league_build.lake.load_layer_state("core"))
    return lake


@pytest.mark.slow
def test_each_rule_a_table_builder_breaks_fails_its_own_check_and_no_other(league_build: LeagueBuild, tmp_path: Path):
    lake = _lake_with_the_league_core(league_build, tmp_path)
    team_spec, player_spec = FEATURE_TABLE_SPECS
    season_in_progress, config = max(fake_league.SEASONS.items())
    this_season = pl.col("season") == season_in_progress
    at_detroits_stadium = pl.col("game_id").is_in(
        [game.game_id for game in fake_league.schedule() if game.home == "DET"]
    )
    games_to_come = this_season & (pl.col("week") == config.played_weeks + 1)
    kcs_next_game = games_to_come & (pl.col("team") == "KC")

    def build_team_rows_that_break_rules(connection, core_dir: Path, staged_dir: Path) -> int:
        row_count = team_spec.build(connection, core_dir, staged_dir)
        team_path = staged_dir / "team_game_features.parquet"
        pl.read_parquet(team_path).with_columns(
            roof_type=pl.when(at_detroits_stadium).then(None).otherwise(pl.col("roof_type")),
            off_epa_per_play_l8=pl.when(this_season).then(None).otherwise(pl.col("off_epa_per_play_l8")),
            precipitation_probability=pl.when(at_detroits_stadium)
            .then(1.5)
            .otherwise(pl.col("precipitation_probability")),
            def_epa_per_play_allowed_l3=2 * pl.col("def_epa_per_play_allowed_l3"),
        ).write_parquet(team_path)
        return row_count

    def build_player_rows_that_break_rules(connection, core_dir: Path, staged_dir: Path) -> int:
        player_spec.build(connection, core_dir, staged_dir)
        player_path = staged_dir / "player_game_features.parquet"
        player_rows = pl.read_parquet(player_path)
        values_this_season = {
            "ngs_passing_aggressiveness_l8": None,
            "prior_games_with_ngs_passing_l8": 0,
            "prior_games_with_ngs_rushing_l8": 0,
        }
        labels_of_today = pl.read_parquet(core_dir / "player.parquet").select(
            "gsis_id", "latest_team", pl.col("career_position").alias("position_of_today")
        )
        kcs_next_game_but_its_quarterbacks = kcs_next_game & (pl.col("classic_position") != "QB")
        broken_rows = (
            player_rows.join(
                _each_teams_next_game(core_dir).drop("next_game_is_division_game"),
                on=["game_id", "team"],
                how="left",
                maintain_order="left",
            )
            .join(labels_of_today, on="gsis_id", how="left", maintain_order="left")
            .with_columns(
                pl.when(this_season)
                .then(pl.lit(value, dtype=player_rows.schema[column]))
                .otherwise(pl.col(column))
                .alias(column)
                for column, value in values_this_season.items()
            )
            .with_columns(
                pl.when(games_to_come).then(None).otherwise(pl.col(col)).alias(col)
                for col in ("team_off_plays_per_game_l8", "team_off_neutral_pass_rate_l8")
            )
            .remove(kcs_next_game_but_its_quarterbacks)
        )
        a_backups_row_whose_windows_hold_no_game = broken_rows.filter(
            ~pl.col("is_listed_starter") & ~pl.col("is_projected_starting_qb") & (pl.col("prior_offense_games_l8") == 0)
        ).head(1)
        with_a_row_twice = pl.concat([broken_rows, a_backups_row_whose_windows_hold_no_game])
        with_a_row_twice.write_parquet(player_path)
        return with_a_row_twice.height

    misbehaving_specs = (
        replace(team_spec, build=build_team_rows_that_break_rules),
        replace(player_spec, build=build_player_rows_that_break_rules),
    )
    with pytest.raises(FeaturesBuildFailed) as failure:
        build_feature_tables(lake, table_specs=misbehaving_specs)
    errors = {outcome.name: outcome for outcome in failure.value.report.errors}
    assert set(errors) == {
        "features_one_row_per_key",
        "features_one_game_per_player_week",
        "features_one_roof_type_per_venue",
        "features_next_games_filled_like_past_games",
        "features_no_nonfinite_floats_and_valid_ranges",
        "features_windows_hold_their_games",
        "features_known_before_kickoff",
        "features_no_post_kickoff_columns_exposed",
        "features_source_counts_match_their_averages",
        "features_candidates_per_team_game_in_range",
    }
    assert [name for name, outcome in errors.items() if outcome.query_error is not None] == []
    assert _columns_named_by(errors["features_next_games_filled_like_past_games"]) == {
        ("team_game_features", "off_epa_per_play_l8"),
        ("player_game_features", "ngs_passing_aggressiveness_l8"),
        ("player_game_features", "team_off_plays_per_game_l8"),
        ("player_game_features", "team_off_neutral_pass_rate_l8"),
    }
    assert _columns_named_by(errors["features_known_before_kickoff"]) >= {
        ("player_game_features", "next_game_points"),
        ("player_game_features", "position_of_today"),
    }


def _run_broken_team_build(league_build: LeagueBuild, tmp_path: Path, mutate) -> dict[str, CheckOutcome]:
    lake = _lake_with_the_league_core(league_build, tmp_path)
    team_spec, player_spec = FEATURE_TABLE_SPECS

    def build_broken(connection, core_dir: Path, staged_dir: Path) -> int:
        row_count = team_spec.build(connection, core_dir, staged_dir)
        team_path = staged_dir / "team_game_features.parquet"
        mutate(pl.read_parquet(team_path), core_dir).write_parquet(team_path)
        return row_count

    with pytest.raises(FeaturesBuildFailed) as failure:
        build_feature_tables(lake, table_specs=(replace(team_spec, build=build_broken), player_spec))
    return {outcome.name: outcome for outcome in failure.value.report.errors}


def _rebuild_multiweek(multiweek_lake: LakeStore) -> tuple[pl.DataFrame, pl.DataFrame]:
    assert build_silver_nfl_tables(multiweek_lake).published
    assert build_feature_tables(multiweek_lake).published
    return read_features(multiweek_lake, "team_game_features"), read_features(multiweek_lake, "player_game_features")


@pytest.mark.slow
def test_a_team_row_holding_the_future_score_in_rest_days_publishes_nothing(league_build: LeagueBuild, tmp_path: Path):
    errors = _run_broken_team_build(
        league_build,
        tmp_path,
        lambda df, core_dir: (
            df.join(_each_teams_next_game(core_dir), on=["game_id", "team"], how="left", maintain_order="left")
            .with_columns(
                team_rest_days=pl.when(pl.col("next_game_points") > 0)
                .then(pl.col("team_rest_days") + pl.col("next_game_points"))
                .otherwise(pl.col("team_rest_days"))
            )
            .drop("next_game_points", "next_game_is_division_game")
        ),
    )
    assert set(errors) == {"features_known_before_kickoff"}
    assert ("team_game_features", "team_rest_days") in _columns_named_by(errors["features_known_before_kickoff"])


@pytest.mark.slow
def test_a_team_row_counting_its_projected_quarterbacks_starts_twice_publishes_nothing(
    league_build: LeagueBuild, tmp_path: Path
):
    errors = _run_broken_team_build(
        league_build,
        tmp_path,
        lambda df, _core_dir: df.with_columns(
            projected_qb_prior_starts_l16=2 * pl.col("projected_qb_prior_starts_l16")
        ),
    )
    assert set(errors) == {"features_windows_hold_their_games"}
    outcome = errors["features_windows_hold_their_games"]
    rows = [dict(zip(outcome.columns, row, strict=True)) for row in outcome.sample_rows]
    assert {(row["table_name"], *row["columns_that_differ"]) for row in rows} == {
        ("team_game_features", "projected_qb_prior_starts_l16")
    }
    starts = read_features(league_build.lake, "team_game_features")["projected_qb_prior_starts_l16"]
    assert outcome.failure_count == (starts > 0).sum()


def _build_with_a_player_column_emptied(
    league_build: LeagueBuild, lake_dir: Path, column: str, emptied: pl.Expr
) -> layer.LayerBuildSummary:
    team_spec, player_spec = FEATURE_TABLE_SPECS

    def build_player_rows_with_the_column_emptied(connection, core_dir: Path, staged_dir: Path) -> int:
        row_count = player_spec.build(connection, core_dir, staged_dir)
        player_path = staged_dir / "player_game_features.parquet"
        pl.read_parquet(player_path).with_columns(
            pl.when(emptied).then(None).otherwise(pl.col(column)).alias(column)
        ).write_parquet(player_path)
        return row_count

    misbehaving_specs = (team_spec, replace(player_spec, build=build_player_rows_with_the_column_emptied))
    return build_feature_tables(_lake_with_the_league_core(league_build, lake_dir), table_specs=misbehaving_specs)


@pytest.mark.slow
@pytest.mark.parametrize("within_allowance", [True, False], ids=["within_two_se", "beyond_two_se"])
def test_a_next_games_share_short_of_its_margin_publishes_only_while_within_two_standard_errors(
    league_build: LeagueBuild, tmp_path: Path, within_allowance: bool
):
    season_in_progress, config = max(fake_league.SEASONS.items())
    week_to_come = pl.col("week") == config.played_weeks + 1
    next_games = (pl.col("season") == season_in_progress) & week_to_come
    column = "draftkings_offense_points_max_l8"
    published = read_features(league_build.lake, "player_game_features")
    earlier_rows = published.filter(pl.col("is_played") & week_to_come & (pl.col("season") < season_in_progress))
    next_game_rows = published.filter(next_games)
    earlier_share = earlier_rows[column].is_not_null().mean()
    floor = earlier_share - 0.10
    two_standard_errors = 2 * math.sqrt(earlier_share * (1 - earlier_share) / next_game_rows.height)
    fewest_filled_rows_that_pass = math.ceil((floor - two_standard_errors) * next_game_rows.height)
    assert fewest_filled_rows_that_pass < floor * next_game_rows.height
    filled_next_game_row = next_games & pl.col(column).is_not_null()

    def build_with_filled_next_game_rows(filled_rows: int, lake_dir: Path) -> layer.LayerBuildSummary:
        rows_to_empty = next_game_rows[column].is_not_null().sum() - filled_rows
        emptied = filled_next_game_row & (filled_next_game_row.cum_sum() <= rows_to_empty)
        return _build_with_a_player_column_emptied(league_build, lake_dir, column, emptied)

    if within_allowance:
        assert build_with_filled_next_game_rows(
            fewest_filled_rows_that_pass, tmp_path / "within_the_allowance"
        ).published
    else:
        with pytest.raises(FeaturesBuildFailed) as failure:
            build_with_filled_next_game_rows(fewest_filled_rows_that_pass - 1, tmp_path / "beyond_it")
        errors = {outcome.name: outcome for outcome in failure.value.report.errors}
        assert set(errors) == {"features_next_games_filled_like_past_games"}
        assert _columns_named_by(errors["features_next_games_filled_like_past_games"]) == {
            ("player_game_features", column)
        }


@pytest.mark.slow
@pytest.mark.parametrize("at_half", [True, False], ids=["at_half", "under_half"])
def test_a_positions_chart_share_on_the_next_games_publishes_only_while_at_least_half_its_earlier_share(
    league_build: LeagueBuild, tmp_path: Path, at_half: bool
):
    season_in_progress, config = max(fake_league.SEASONS.items())
    tight_ends_of_the_week_to_come = (pl.col("classic_position") == "TE") & (pl.col("week") == config.played_weeks + 1)
    earlier_seasons = pl.col("season") < season_in_progress
    next_games = tight_ends_of_the_week_to_come & ~earlier_seasons
    column = "depth_source_kind"
    published = read_features(league_build.lake, "player_game_features")
    earlier_rows = published.filter(tight_ends_of_the_week_to_come & earlier_seasons & pl.col("is_played"))
    next_game_rows = published.filter(next_games)
    a_chart_listing_no_tight_end = (
        tight_ends_of_the_week_to_come & earlier_seasons & (pl.col("team") == earlier_rows["team"].min())
    )
    earlier_share = earlier_rows.filter(~a_chart_listing_no_tight_end)[column].is_not_null().sum() / earlier_rows.height
    half_the_earlier_share = 0.5 * earlier_share
    two_standard_errors = 2 * math.sqrt(earlier_share * (1 - earlier_share) / next_game_rows.height)
    fewest_filled_rows_that_pass = math.ceil(half_the_earlier_share * next_game_rows.height)
    assert (fewest_filled_rows_that_pass - 1) / next_game_rows.height >= half_the_earlier_share - two_standard_errors
    assert fewest_filled_rows_that_pass / next_game_rows.height < earlier_share - 0.10 - two_standard_errors
    filled_next_game_row = next_games & pl.col(column).is_not_null()

    def build_with_filled_next_game_rows(filled_rows: int, lake_dir: Path) -> layer.LayerBuildSummary:
        rows_to_empty = next_game_rows[column].is_not_null().sum() - filled_rows
        emptied = a_chart_listing_no_tight_end | (
            filled_next_game_row & (filled_next_game_row.cum_sum() <= rows_to_empty)
        )
        return _build_with_a_player_column_emptied(league_build, lake_dir, column, emptied)

    if at_half:
        assert build_with_filled_next_game_rows(fewest_filled_rows_that_pass, tmp_path / "at_half").published
    else:
        with pytest.raises(FeaturesBuildFailed) as failure:
            build_with_filled_next_game_rows(fewest_filled_rows_that_pass - 1, tmp_path / "under_half")
        errors = {outcome.name: outcome for outcome in failure.value.report.errors}
        assert set(errors) == {"features_next_games_filled_like_past_games"}
        outcome = errors["features_next_games_filled_like_past_games"]
        rows = [dict(zip(outcome.columns, row, strict=True)) for row in outcome.sample_rows]
        assert [(row["table_name"], row["column_name"], row["classic_position"]) for row in rows] == [
            ("player_game_features", column, "TE")
        ]


class LeagueAsItStood(NamedTuple):
    kickoff_utc: datetime
    lake: LakeStore


@pytest.fixture(scope="module")
def latest_season_start(
    league_build: LeagueBuild, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[list[LeagueAsItStood]]:
    def _build(root: Path) -> dict[str, object]:
        season = max(fake_league.SEASONS)
        week_1_kickoffs = sorted(
            {game.kickoff_utc for game in fake_league.schedule() if (game.season, game.week) == (season, 1)}
        )
        entries: list[dict[str, str]] = []
        for idx, kickoff_utc in enumerate(week_1_kickoffs[:2]):
            subdir = f"season_start_{idx}"
            lake = LakeStore(root / subdir / "lake")
            _write_core_as_it_stood_before(league_build.lake, lake, kickoff_utc, season, 1)
            build_feature_tables(lake)
            entries.append({"subdir": subdir, "kickoff_utc": kickoff_utc.isoformat()})
        return {"entries": entries, "checksums": relative_checksums_under(root)}

    root, metadata = shared_fixture_dir(tmp_path_factory, "latest_season_start", _build)
    builds = [
        LeagueAsItStood(datetime.fromisoformat(entry["kickoff_utc"]), LakeStore(root / entry["subdir"] / "lake"))
        for entry in metadata["entries"]
    ]
    yield builds
    assert relative_checksums_under(root) == metadata["checksums"], "a test wrote to latest_season_start"


@pytest.mark.slow
def test_build_features_publishes_before_a_season_starts_and_after_its_first_game(
    latest_season_start: list[LeagueAsItStood],
):
    for build in latest_season_start:
        assert set(build.lake.load_layer_state("features").tables) == set(FEATURE_TABLE_KEYS)
        for table_name in FEATURE_TABLE_KEYS:
            games_to_come = read_features(build.lake, table_name).filter(pl.col("kickoff_utc") >= build.kickoff_utc)
            assert games_to_come.height > 0


def _list_the_rosters_of_the_weeks_after(league_lake: LakeStore, lake: LakeStore, season: int, week: int) -> None:
    availability_path = lake.core_dir / "player_week_availability.parquet"
    later_weeks = pl.read_parquet(league_lake.core_dir / "player_week_availability.parquet").filter(
        (pl.col("season") == season) & (pl.col("week") > week)
    )
    injury_report_columns = [
        name
        for name in later_weeks.columns
        if name.startswith(("report_", "practice_")) or name == "injury_report_modified_utc"
    ]
    listed_before_their_games = later_weeks.with_columns(
        *(pl.lit(None, dtype=later_weeks.schema[name]).alias(name) for name in injury_report_columns),
        pl.when(pl.col("roster_status") == "INA")
        .then(pl.lit("ACT"))
        .otherwise(pl.col("roster_status"))
        .alias("roster_status"),
    )
    pl.concat([pl.read_parquet(availability_path), listed_before_their_games]).write_parquet(availability_path)


@pytest.mark.slow
def test_build_features_publishes_before_a_season_starts_whose_later_weeks_rosters_are_out(
    league_build: LeagueBuild, tmp_path: Path
):
    season, config = max(fake_league.SEASONS.items())
    first_kickoff = min(game.kickoff_utc for game in fake_league.schedule() if (game.season, game.week) == (season, 1))
    lake = LakeStore(tmp_path / "lake")
    _write_core_as_it_stood_before(league_build.lake, lake, first_kickoff, season, 1)
    _list_the_rosters_of_the_weeks_after(league_build.lake, lake, season, 1)

    assert build_feature_tables(lake).published
    team_rows = read_features(lake, "team_game_features").filter(pl.col("season") == season)
    assert sorted(team_rows["week"].unique()) == list(range(1, config.roster_weeks + 1))


@pytest.mark.slow
def test_build_features_publishes_after_a_seasons_first_game_with_the_next_weeks_rosters_out(
    league_build: LeagueBuild, tmp_path: Path
):
    season = max(fake_league.SEASONS)
    week_1_kickoffs = sorted(
        {game.kickoff_utc for game in fake_league.schedule() if (game.season, game.week) == (season, 1)}
    )
    lake = LakeStore(tmp_path / "lake")
    _write_core_as_it_stood_before(league_build.lake, lake, week_1_kickoffs[1], season, 2)

    assert build_feature_tables(lake).published
    unplayed = read_features(lake, "team_game_features").filter(~pl.col("is_played"))
    assert sorted(unplayed["week"].unique()) == [1, 2]


@pytest.mark.slow
def test_build_features_publishes_when_every_game_to_come_is_at_a_retractable_stadium(
    league_build: LeagueBuild, tmp_path: Path
):
    """The schedule lists a retractable roof empty until the game is played, so before the last game of a round at
    such a stadium, as before Super Bowl LVII, no game to come has a roof (docs/DATA_VERIFICATION.md 3.4)."""
    last_game = max(
        (game for game in fake_league.schedule() if game.season == 2016 and game.home in fake_league.RETRACTABLE_ROOF),
        key=lambda game: game.kickoff_utc,
    )
    lake = LakeStore(tmp_path / "lake")
    _write_core_as_it_stood_before(league_build.lake, lake, last_game.kickoff_utc, last_game.season, last_game.week)
    game_path = lake.core_dir / "game.parquet"
    pl.read_parquet(game_path).filter(pl.col("kickoff_utc") <= last_game.kickoff_utc).write_parquet(game_path)

    build_feature_tables(lake)

    assert set(lake.load_layer_state("features").tables) == set(FEATURE_TABLE_KEYS)


@pytest.mark.slow
def test_games_added_to_the_core_leave_the_rows_of_the_games_before_them_identical(
    league_build: LeagueBuild, latest_season_start: list[LeagueAsItStood]
):
    for fewer_games in latest_season_start:
        earlier_games = pl.col("kickoff_utc") < fewer_games.kickoff_utc
        for spec in FEATURE_TABLE_SPECS:
            key_columns = list(spec.key_columns)
            with_more_games = read_features(league_build.lake, spec.name).filter(earlier_games).sort(key_columns)
            before_them = read_features(fewer_games.lake, spec.name).filter(earlier_games).sort(key_columns)
            assert before_them.height == with_more_games.height > 0
            assert [
                name for name in with_more_games.columns if not before_them[name].equals(with_more_games[name])
            ] == []


@pytest.mark.slow
def test_row_order_invariance(league_build: LeagueBuild, tmp_path: Path):
    reversed_lake = LakeStore(tmp_path / "reversed_lake")
    for core_path in sorted(league_build.lake.core_dir.rglob("*.parquet")):
        reversed_path = reversed_lake.core_dir / core_path.relative_to(league_build.lake.core_dir)
        reversed_path.parent.mkdir(parents=True, exist_ok=True)
        pl.read_parquet(core_path).reverse().write_parquet(reversed_path)

    assert build_feature_tables(reversed_lake).published
    for table_name in FEATURE_TABLE_KEYS:
        built = read_features(league_build.lake, table_name)
        from_reversed = read_features(reversed_lake, table_name)
        assert (from_reversed.columns, from_reversed.height) == (built.columns, built.height)
        assert [name for name in built.columns if not from_reversed[name].equals(built[name])] == []


SOURCE_INVENTORY = Path(__file__).parents[1] / "docs" / "SOURCE_INVENTORY.md"
ABBREVIATIONS_A_READER_HAS_TO_GUESS = frozenset(
    words("rz20 rz10 rz5 pct exp fp yd yds yac att std dk ryoe wopr cpoe div rec avg opps gl5")
)


def documented_columns(table_name: str) -> list[str]:
    lines = SOURCE_INVENTORY.read_text(encoding="utf-8").splitlines()
    columns = []
    for line in lines[lines.index(f"### Columns of `{table_name}`") + 1 :]:
        if line.startswith("#"):
            break
        if line.startswith("| `"):
            stem, windows = (cell.strip().strip("`") for cell in line.split("|")[1:3])
            columns.extend([stem] if windows == "-" else [f"{stem}_{window}" for window in windows.split()])
    return columns


@pytest.mark.slow
def test_published_feature_columns_are_the_documented_ones(league_build: LeagueBuild):
    published = {table_name: read_features(league_build.lake, table_name).columns for table_name in FEATURE_TABLE_KEYS}
    for table_name, column_names in published.items():
        assert column_names == documented_columns(table_name)
    abbreviated = [
        f"{table_name}.{column_name}"
        for table_name, column_names in published.items()
        for column_name in column_names
        if ABBREVIATIONS_A_READER_HAS_TO_GUESS.intersection(column_name.split("_"))
    ]
    assert abbreviated == []


@pytest.mark.slow
def test_the_backup_is_the_expected_starter_when_the_starter_is_ruled_out(league_build: LeagueBuild):
    case = fake_league.QB_RULED_OUT
    game = fake_league.games_by_team_week()[(case["season"], case["week"], case["team"])]
    teams = read_features(league_build.lake, "team_game_features").filter(pl.col("game_id") == game.game_id)
    team_row = teams.filter(pl.col("team") == case["team"]).row(0, named=True)
    opponent_row = teams.filter(pl.col("team") == game.opponent_of(case["team"])).row(0, named=True)
    assert (team_row["projected_starting_qb_id"], team_row["is_projected_qb_change"]) == (case["backup"], True)
    assert opponent_row["opponent_is_projected_qb_change"] is True

    quarterbacks = read_features(league_build.lake, "player_game_features").filter(
        (pl.col("game_id") == game.game_id) & (pl.col("team") == case["team"]) & (pl.col("classic_position") == "QB")
    )
    starter = quarterbacks.filter(pl.col("gsis_id") == case["starter"]).row(0, named=True)
    backup = quarterbacks.filter(pl.col("gsis_id") == case["backup"]).row(0, named=True)
    assert (starter["in_player_game"], starter["realized_draftkings_offense_points"]) == (False, 0.0)
    assert [starter[name] for name in VACATED_SHARE_COLUMNS] == [0.0] * len(VACATED_SHARE_COLUMNS)
    assert backup["is_projected_starting_qb"] is True
    assert backup["higher_ranked_teammate_out_or_doubtful"] is True
    assert backup["same_position_vacated_snap_share_l4"] == pytest.approx(
        _share_of_the_snaps_at_his_position("QB1", "QB"), abs=0.01
    )


@pytest.mark.slow
def test_receivers_take_the_targets_and_snaps_of_a_receiver_on_reserve(league_build: LeagueBuild):
    case = fake_league.ON_RESERVE
    game = fake_league.games_by_team_week()[(case["season"], case["from_week"], case["team"])]
    team_targets = _targets_a_game(case["season"], case["from_week"] - 1, case["team"])
    his_target_share = fake_league.RECEIVING_LINES["WR1"][0] / team_targets
    receivers = read_features(league_build.lake, "player_game_features").filter(
        (pl.col("game_id") == game.game_id) & (pl.col("team") == case["team"]) & (pl.col("classic_position") == "WR")
    )
    assert receivers.height > 0 and case["player"] not in receivers["gsis_id"].to_list()
    assert receivers["team_vacated_target_share_l4"].to_list() == pytest.approx([his_target_share] * receivers.height)
    assert receivers["same_position_vacated_snap_share_l4"].to_list() == pytest.approx(
        [_share_of_the_snaps_at_his_position("WR1", "WR")] * receivers.height, abs=0.01
    )


@pytest.mark.slow
def test_a_charted_2016_receiver_listed_suspended_who_plays_keeps_his_points_and_is_absent_for_his_teammates(
    league_build: LeagueBuild,
):
    """The 2016 rosters list some players RES, SUS or DEV in a week they play (docs/DATA_VERIFICATION.md 3.4)."""
    case = fake_league.STALE_SUSPENSION
    game = fake_league.games_by_team_week()[(case["season"], case["week"], case["team"])]
    role = fake_league.players()[case["player"]].role
    team_rows = read_features(league_build.lake, "player_game_features").filter(
        (pl.col("game_id") == game.game_id) & (pl.col("team") == case["team"])
    )
    his_row = team_rows.filter(pl.col("gsis_id") == case["player"]).row(0, named=True)
    his_points = fake_league.team_game(game, case["team"]).lines[case["player"]]["fantasy_points_ppr"]
    assert (his_row["on_active_roster"], his_row["in_player_game"]) == (False, True)
    assert his_row["realized_draftkings_offense_points"] == pytest.approx(his_points)
    assert [his_row[name] for name in VACATED_SHARE_COLUMNS] == [0.0] * len(VACATED_SHARE_COLUMNS)

    teammates = team_rows.filter(pl.col("gsis_id") != case["player"])
    his_target_share = fake_league.RECEIVING_LINES[role][0] / _targets_a_game(
        case["season"], case["week"], case["team"]
    )
    assert teammates["team_vacated_target_share_l4"].to_list() == pytest.approx([his_target_share] * teammates.height)
    receivers = teammates.filter(pl.col("classic_position") == "WR")
    assert receivers["same_position_vacated_snap_share_l4"].to_list() == pytest.approx(
        [_share_of_the_snaps_at_his_position(role, "WR")] * receivers.height, abs=0.01
    )


@pytest.mark.slow
def test_a_weekly_roster_pulled_before_the_cut_to_53_gives_candidates_from_the_depth_chart_only(
    league_build: LeagueBuild,
):
    """Most of upstream's 2016 week-1 rosters list 64 or more players ACT or INA (docs/DATA_VERIFICATION.md 3.4)."""
    case = fake_league.PRESEASON_CUTS
    week_rows = read_features(league_build.lake, "player_game_features").filter(
        (pl.col("season") == case["season"]) & (pl.col("week") == case["week"])
    )
    charted = {
        (team, gsis_id)
        for team in fake_league.TEAMS
        for gsis_id in fake_league.skill_players(case["season"], case["week"], team)
    }
    assert set(week_rows.select("team", "gsis_id").iter_rows()) == charted

    cut_players = [fake_league.player_id(team, role) for team in fake_league.TEAMS for role in case["skill_roles"]]
    cut_rows = read_features(league_build.lake, "player_game_features").filter(pl.col("gsis_id").is_in(cut_players))
    assert cut_rows.height == 0


@pytest.mark.slow
def test_a_candidate_whom_no_core_table_names_has_an_empty_full_name(league_build: LeagueBuild):
    rows = read_features(league_build.lake, "player_game_features")
    his_rows = rows.filter(pl.col("gsis_id") == fake_league.NOT_IN_PLAYERS["player"])
    assert his_rows.height > 0
    assert his_rows["full_name"].to_list() == [None] * his_rows.height
    assert rows.filter(pl.col("full_name") == pl.col("gsis_id")).height == 0


@pytest.mark.slow
def test_a_game_day_inactive_is_on_the_active_roster_and_scores_nothing(league_build: LeagueBuild):
    inactive_ids = [fake_league.player_id(team, fake_league.GAME_DAY_INACTIVE) for team in fake_league.TEAMS]
    played_team_games_with_rosters = sum(
        2 for game in fake_league.schedule() if game.played and game.season >= fake_league.FIRST_SEASON_WITH["rosters"]
    )
    inactive_rows = read_features(league_build.lake, "player_game_features").filter(
        pl.col("gsis_id").is_in(inactive_ids) & pl.col("is_played")
    )
    assert inactive_rows.height == played_team_games_with_rosters
    assert inactive_rows["on_active_roster"].all()
    outcomes = inactive_rows.select(pl.col("in_player_game"), pl.col("^realized_.*$")).cast(pl.Float64)
    assert [name for name in outcomes.columns if outcomes[name].ne_missing(0.0).any()] == []


@pytest.mark.slow
def test_rows_of_unplayed_games_have_no_outcomes_and_the_windows_before_kickoff(league_build: LeagueBuild):
    season, config = max(fake_league.SEASONS.items())
    next_week = config.played_weeks + 1
    for table_name in FEATURE_TABLE_KEYS:
        unplayed = read_features(league_build.lake, table_name).filter(~pl.col("is_played"))
        outcome_columns = [
            name for name in unplayed.columns if name.startswith("realized_") or name == "in_player_game"
        ]
        assert unplayed.select(pl.col(outcome_columns).is_null().all()).row(0) == (True,) * len(outcome_columns)
        next_week_teams = set(unplayed.filter((pl.col("season") == season) & (pl.col("week") == next_week))["team"])
        assert next_week_teams == set(fake_league.TEAMS) - fake_league.teams_on_bye(season, next_week)

    receiver = (
        read_features(league_build.lake, "player_game_features")
        .filter(
            (pl.col("gsis_id") == fake_league.player_id("KC", "WR1"))
            & (pl.col("season") == season)
            & (pl.col("week") == next_week)
        )
        .row(0, named=True)
    )
    team_targets = _targets_a_game(season, config.played_weeks, "KC")
    assert receiver["prior_offense_games_l8"] == 8
    assert receiver["receiving_target_share_l8"] == pytest.approx(fake_league.RECEIVING_LINES["WR1"][0] / team_targets)
    assert receiver["draftkings_offense_points_l3"] is not None
    assert receiver["draftkings_offense_points_season"] is not None


@pytest.mark.slow
def test_the_injury_report_flag_is_false_on_the_games_whose_report_is_not_out(league_build: LeagueBuild):
    for table_name in FEATURE_TABLE_KEYS:
        rows = read_features(league_build.lake, table_name)
        flags = rows.group_by("is_played").agg(pl.col("injury_report_has_game_statuses").unique()).sort("is_played")
        assert flags.rows() == [(False, [False]), (True, [True])]


def _team_games_of_the_week_from(season: int, week: int, kickoff_utc: datetime) -> set[tuple[str, str]]:
    return {
        (game.game_id, team)
        for game in fake_league.schedule()
        if (game.season, game.week) == (season, week) and game.kickoff_utc >= kickoff_utc
        for team in (game.home, game.away)
    }


@pytest.mark.slow
def test_games_not_yet_played_have_rows_once_both_teams_rosters_for_their_week_are_out(
    league_build: LeagueBuild, latest_season_start: list[LeagueAsItStood]
):
    season, config = max(fake_league.SEASONS.items())
    week_in_progress = config.played_weeks + 1
    first_kickoff = min(
        game.kickoff_utc for game in fake_league.schedule() if (game.season, game.week) == (season, week_in_progress)
    )
    states = [(league_build.lake, week_in_progress, first_kickoff)]
    states += [(build.lake, 1, build.kickoff_utc) for build in latest_season_start]
    for state_lake, week, kickoff_utc in states:
        for table_name in FEATURE_TABLE_KEYS:
            unplayed = read_features(state_lake, table_name).filter(~pl.col("is_played"))
            assert set(unplayed.select("game_id", "team").iter_rows()) == _team_games_of_the_week_from(
                season, week, kickoff_utc
            )

    case = fake_league.ON_RESERVE
    his_rows = read_features(league_build.lake, "player_game_features").filter(
        (pl.col("gsis_id") == case["player"])
        & (pl.col("season") == case["season"])
        & (pl.col("week") >= case["from_week"])
    )
    assert his_rows.height == 0


def _roof_type_of_the_stadium(game: fake_league.Game) -> str:
    if game.home in fake_league.RETRACTABLE_ROOF:
        return "retractable"
    return "dome" if game.home in fake_league.DOMES else "outdoors"


@pytest.mark.slow
def test_roof_type_is_the_stadiums_whether_or_not_the_game_was_played(league_build: LeagueBuild):
    """The schedule says whether a retractable roof was open or closed only once the game is played
    (docs/DATA_VERIFICATION.md 2.13)."""
    roof_types = {
        (game.game_id, _roof_type_of_the_stadium(game))
        for game in fake_league.schedule()
        if game.season >= 2016 and game.week <= fake_league.SEASONS[game.season].roster_weeks
    }
    team_rows = read_features(league_build.lake, "team_game_features")
    player_rows = read_features(league_build.lake, "player_game_features")
    assert set(team_rows.select("game_id", "roof_type").iter_rows()) == roof_types
    assert set(player_rows.select("game_id", "roof_type").iter_rows()) <= roof_types
    assert "retractable" in team_rows.filter(~pl.col("is_played"))["roof_type"].to_list()
    for features in (team_rows, player_rows):
        text_columns = [name for name, dtype in features.schema.items() if dtype == pl.String]
        assert features.select(pl.col(text_columns).is_in(["open", "closed"]).any()).row(0) == (False,) * len(
            text_columns
        )


@pytest.mark.slow
def test_both_chart_eras_list_one_quarterback_running_back_and_tight_end_and_three_receivers_as_starters(
    league_build: LeagueBuild,
):
    offense_charts = pl.read_parquet(league_build.lake.core_dir / "game_depth_chart.parquet").filter(
        pl.col("formation") == "Offense"
    )
    receivers_at_depth_1 = offense_charts.group_by("game_id", "team").agg(
        pl.col("source_kind").first(),
        (pl.col("depth_position").is_in(["LWR", "RWR", "SWR", "WR"]) & (pl.col("depth_rank") == 1)).sum(),
    )
    assert sorted(set(receivers_at_depth_1.drop("game_id", "team").iter_rows())) == [("snapshot", 3), ("weekly", 2)]
    fullback_listings = offense_charts.filter(pl.col("gsis_id") == fake_league.FULLBACK["player"])
    assert set(fullback_listings.select("source_kind", "depth_position", "depth_rank").iter_rows()) == {
        ("snapshot", "FB", 1),
        ("weekly", "FB", 1),
    }

    rows = read_features(league_build.lake, "player_game_features")
    starters = rows.group_by("game_id", "team").agg(
        pl.col("depth_source_kind").drop_nulls().first(),
        *(
            pl.col("is_listed_starter").filter(pl.col("classic_position") == position).sum().alias(position)
            for position in ("QB", "RB", "WR", "TE")
        ),
    )
    assert sorted(set(starters.drop("game_id", "team").iter_rows())) == [
        ("snapshot", 1, 1, 3, 1),
        ("weekly", 1, 1, 3, 1),
    ]
    fullback = rows.filter(pl.col("gsis_id") == fake_league.FULLBACK["player"])
    assert fullback.height > 0 and not fullback["is_listed_starter"].any()


@pytest.mark.slow
def test_a_game_at_a_neutral_site_is_a_home_game_for_neither_team(league_build: LeagueBuild):
    case = fake_league.NEUTRAL_SITE
    neutral_game = fake_league.games_by_team_week()[(case["season"], case["week"], case["team"])]
    team_rows = read_features(league_build.lake, "team_game_features")
    at_home = team_rows.filter(pl.col("is_designated_home") & ~pl.col("is_neutral_site"))
    other_games = set(team_rows["game_id"]) - {neutral_game.game_id}
    assert sorted(at_home["game_id"]) == sorted(other_games)
    is_that_game = pl.col("game_id") == neutral_game.game_id
    for features in (team_rows, read_features(league_build.lake, "player_game_features")):
        assert features.filter(is_that_game).height > 0
        assert features.select(pl.col("is_neutral_site").eq_missing(is_that_game).all()).item()


@pytest.mark.slow
def test_player_traded_before_his_old_team_redraws_its_depth_chart_has_one_row(league_build: LeagueBuild):
    trade = fake_league.TRADE
    new_team_game = fake_league.games_by_team_week()[(trade["season"], trade["week"], trade["to"])]
    trade_week = read_features(league_build.lake, "player_game_features").filter(
        (pl.col("gsis_id") == trade["player"])
        & (pl.col("season") == trade["season"])
        & (pl.col("week") == trade["week"])
    )
    assert trade_week.select("game_id", "team").rows() == [(new_team_game.game_id, trade["to"])]


@pytest.mark.slow
def test_the_2015_lookback_counts_receivers_by_the_position_they_played_that_season(league_build: LeagueBuild):
    """2015 has no weekly rosters, and upstream lists POSITION_TODAY's receiver as a tight end in every season
    (docs/DATA_VERIFICATION.md 2.9)."""
    week_1 = read_features(league_build.lake, "team_game_features").filter(
        (pl.col("season") == 2016) & (pl.col("week") == 1)
    )
    assert week_1["def_wr_draftkings_points_allowed_per_game_l8"].to_list() == pytest.approx(
        [fake_league.LOOKBACK_WR_POINTS_PER_GAME] * len(fake_league.TEAMS)
    )


@pytest.mark.slow
def test_each_opponent_column_of_a_player_row_holds_one_unit(league_build: LeagueBuild):
    opponent_rows = read_features(league_build.lake, "team_game_features").select(
        "game_id",
        pl.col("team").alias("opponent"),
        pl.col("def_rb_targets_allowed_per_game_l8").alias("RB"),
        pl.col("def_wr_targets_allowed_per_game_l8").alias("WR"),
        pl.col("def_te_targets_allowed_per_game_l8").alias("TE"),
        pl.col("def_rb_rushing_yards_allowed_per_game_l8").alias("rushing_yards_allowed"),
    )
    player_rows = read_features(league_build.lake, "player_game_features")
    rows = player_rows.join(opponent_rows, on=["game_id", "opponent"])
    position = pl.col("classic_position")
    targets_allowed_at_the_position = (
        pl.when(position == "RB")
        .then(pl.col("RB"))
        .when(position == "WR")
        .then(pl.col("WR"))
        .when(position == "TE")
        .then(pl.col("TE"))
    )
    mismatched = rows.filter(
        ~pl.col("opponent_def_same_position_targets_allowed_per_game_l8").eq_missing(targets_allowed_at_the_position)
        | ~pl.col("opponent_def_rb_rushing_yards_allowed_per_game_l8").eq_missing(pl.col("rushing_yards_allowed"))
    )
    assert (rows.height, mismatched.select("game_id", "gsis_id").rows()) == (player_rows.height, [])
    targets_filled = rows.group_by(position).agg(
        pl.col("opponent_def_same_position_targets_allowed_per_game_l8").count()
    )
    filled = dict(targets_filled.rows())
    assert filled["QB"] == 0 and min(filled["RB"], filled["WR"], filled["TE"]) > 0


def _played_games_before(team: str, game: fake_league.Game, games: int) -> list[fake_league.Game]:
    earlier = [
        played
        for played in fake_league.schedule()
        if played.played and team in (played.home, played.away) and played.kickoff_utc < game.kickoff_utc
    ]
    return earlier[-games:]


@pytest.mark.slow
def test_features_count_offensive_plays_and_games_only(league_build: LeagueBuild):
    case = fake_league.TRIES_KNEEL_AND_SPIKE
    fumbles, special_teams_only = fake_league.FUMBLES_LOST, fake_league.SPECIAL_TEAMS_ONLY
    assert fake_league.SCRAMBLE == case == {key: fumbles[key] for key in case}
    assert case == {key: special_teams_only[key] for key in case}
    assert fumbles["muffed_punt"] > 0
    team = case["team"]
    game = fake_league.games_by_team_week()[(case["season"], case["week"], team)]
    only_in_play_by_play = fake_league.plays_only_in_play_by_play(game, team)
    scramble = tuple(play for play in only_in_play_by_play if play["qb_scramble"])
    left_out = [play for play in only_in_play_by_play if not play["qb_scramble"]]
    assert sorted(play["play_type"] for play in left_out) == ["pass", "qb_kneel", "qb_spike", "run"]
    assert all(play["yardline_100"] <= 20 for play in left_out)
    assert [play["yardline_100"] > 20 for play in scramble] == [True]

    def counted_plays(window: list[fake_league.Game], offense: str) -> list[tuple[dict, ...]]:
        return [
            (*fake_league.team_game(played, offense).plays, *(scramble if (played, offense) == (game, team) else ()))
            for played in window
        ]

    def next_game_of(of_team: str) -> fake_league.Game:
        return fake_league.games_by_team_week()[(case["season"], case["week"] + 1, of_team)]

    def rows_of_next_game(table_name: str, of_team: str) -> pl.DataFrame:
        return read_features(league_build.lake, table_name).filter(
            (pl.col("game_id") == next_game_of(of_team).game_id) & (pl.col("team") == of_team)
        )

    window = _played_games_before(team, next_game_of(team), 8)
    assert window[-1] == game
    counted = counted_plays(window, team)
    box_score_passes = [
        play for played in window for play in fake_league.team_game(played, team).plays if play["play_type"] == "pass"
    ]

    def a_game(is_counted: Callable[[dict], bool]) -> float:
        return sum(sum(map(is_counted, game_plays)) for game_plays in counted) / len(counted)

    def epa_per_dropback(games_plays: list[tuple[dict, ...]], *, prior_n: float = 0.0) -> float:
        dropbacks = [play for game_plays in games_plays for play in game_plays if play["qb_dropback"]]
        return sum(play["qb_epa"] for play in dropbacks) / (len(dropbacks) + prior_n)

    plays = counted[-1]
    assert any(play["qb_epa"] != play["epa"] for play in plays if play["qb_dropback"])
    neutral = [play for play in plays if 0.2 <= play["wp"] <= 0.8 and play["qtr"] <= 3]
    sack_rate = sum(play["sack"] for play in box_score_passes) / len(box_score_passes)
    interceptions = sum(fake_league.team_game(played, team).interceptions for played in window)
    fumbles_lost_on_offense = fumbles["sack"] + fumbles["rushing"] + fumbles["receiving"]
    roles = fake_league.roles_for(case["season"], case["week"], team)
    quarterback, running_back, tight_end = roles["QB1"], roles["RB1"], roles["TE1"]
    team_row = rows_of_next_game("team_game_features", team).row(0, named=True)
    assert team_row["projected_starting_qb_id"] == quarterback
    expected_team = {
        "off_plays_per_game_season": len(plays),
        "off_epa_per_play_season": sum(play["epa"] for play in plays) / len(plays),
        "off_neutral_pass_rate_season": sum(play["play_type"] == "pass" for play in neutral) / len(neutral),
        "off_redzone_plays_per_game_l8": a_game(lambda play: play["yardline_100"] <= 20),
        "off_goalline_plays_per_game_l8": a_game(lambda play: play["yardline_100"] <= 5),
        "off_dropbacks_per_game_season": sum(play["qb_dropback"] for play in plays),
        "off_pass_epa_per_dropback_l8": epa_per_dropback(counted),
        "off_sack_rate_suffered_l8": sack_rate,
        "projected_qb_pass_epa_per_dropback_l8": epa_per_dropback(counted),
        "projected_qb_sack_rate_l8": sack_rate,
        "off_turnovers_per_game_l8": (interceptions + fumbles_lost_on_offense) / len(window),
    }
    assert {column: team_row[column] for column in expected_team} == pytest.approx(expected_team)

    opponent = game.opponent_of(team)
    allowed = [
        counted_plays([played], played.opponent_of(opponent))[0]
        for played in _played_games_before(opponent, next_game_of(opponent), 8)
    ]
    passes_faced = [play for game_plays in allowed for play in game_plays if play["play_type"] == "pass"]
    expected_opponent = {
        "def_pass_epa_allowed_per_dropback_l8": epa_per_dropback(allowed),
        "def_sack_rate_forced_l8": sum(play["sack"] for play in passes_faced) / len(passes_faced),
    }
    opponent_row = rows_of_next_game("team_game_features", opponent).row(0, named=True)
    assert {column: opponent_row[column] for column in expected_opponent} == pytest.approx(expected_opponent)

    def opportunities(gsis_id: str, player_column: str, yardline: int) -> float:
        return a_game(
            lambda play: play[player_column] == gsis_id and not play["sack"] and play["yardline_100"] <= yardline
        )

    his_redzone_opportunities = opportunities(running_back, "rusher_player_id", 20) + opportunities(
        running_back, "receiver_player_id", 20
    )
    expected_players = {
        (quarterback, "redzone_pass_attempts_l8"): opportunities(quarterback, "passer_player_id", 20),
        (quarterback, "inside_10_pass_attempts_l8"): opportunities(quarterback, "passer_player_id", 10),
        (quarterback, "redzone_carries_l8"): opportunities(quarterback, "rusher_player_id", 20),
        (quarterback, "passing_epa_per_dropback_l8"): epa_per_dropback(counted, prior_n=30.0),
        (running_back, "redzone_carries_l8"): opportunities(running_back, "rusher_player_id", 20),
        (running_back, "goalline_carries_l8"): opportunities(running_back, "rusher_player_id", 5),
        (tight_end, "redzone_targets_l8"): opportunities(tight_end, "receiver_player_id", 20),
        (tight_end, "inside_10_targets_l8"): opportunities(tight_end, "receiver_player_id", 10),
        (running_back, "team_redzone_opportunity_share_l8"): his_redzone_opportunities
        / a_game(lambda play: not play["sack"] and play["yardline_100"] <= 20),
    }
    rows = {row["gsis_id"]: row for row in rows_of_next_game("player_game_features", team).iter_rows(named=True)}
    assert {key: rows[key[0]][key[1]] for key in expected_players} == pytest.approx(expected_players)

    his_rows = {
        row["game_id"]: row
        for row in read_features(league_build.lake, "player_game_features")
        .filter(pl.col("gsis_id") == special_teams_only["player"])
        .iter_rows(named=True)
    }
    in_that_game = his_rows[game.game_id]
    assert (in_that_game["in_player_game"], in_that_game["realized_played_offense_snap"]) == (True, False)
    after_it = his_rows[next_game_of(team).game_id]
    assert (
        after_it["prior_offense_games_l8"],
        after_it["prior_offense_games_season"],
        after_it["offense_snaps_l1"],
        after_it["prior_candidate_played_offense_rate_l8"],
    ) == (0, 0, None, 0.0)


@pytest.mark.slow
def test_the_pass_rate_over_expected_adds_up_the_plays_of_the_last_8_games(league_build: LeagueBuild):
    played_games: dict[str, list[fake_league.Game]] = {team: [] for team in fake_league.TEAMS}
    for game in fake_league.schedule():
        if game.played:
            played_games[game.home].append(game)
            played_games[game.away].append(game)
    team_rows = read_features(league_build.lake, "team_game_features")
    expected = []
    for team, kickoff_utc in team_rows.select("team", "kickoff_utc").iter_rows():
        last_8 = [game for game in played_games[team] if game.kickoff_utc < kickoff_utc][-8:]
        plays = [play for game in last_8 for play in fake_league.team_game(game, team).plays]
        expected.append(sum(play["pass"] - play["xpass"] for play in plays) / len(plays))
    assert team_rows["off_pass_rate_over_expected_l8"].to_list() == pytest.approx(expected, abs=1e-12)


@pytest.mark.slow
def test_vacated_carries_a_resting_veteran_and_an_unplayed_playoff_game(multiweek_build: LakeStore):
    player_features = read_features(multiweek_build, "player_game_features")
    kc_rb2_wk2 = player_features.filter(
        (pl.col("game_id") == "2025_02_BUF_KC") & (pl.col("gsis_id") == "00-KCRB2")
    ).row(0, named=True)
    assert kc_rb2_wk2["team_vacated_carry_share_l4"] > 0.8

    buf_wr1_wk2 = player_features.filter(
        (pl.col("game_id") == "2025_02_BUF_KC") & (pl.col("gsis_id") == "00-BUFWR1")
    ).row(0, named=True)
    assert buf_wr1_wk2["is_resting_veteran"] is True

    playoff_game = player_features.filter(pl.col("game_id") == "2025_19_BUF_KC")
    assert playoff_game.height > 0
    assert set(playoff_game["game_type"].to_list()) == {"WC"}
    assert playoff_game["realized_draftkings_offense_points"].null_count() == playoff_game.height


@pytest.mark.slow
def test_quarterback_traded_before_his_old_team_redraws_its_chart_is_not_its_expected_starter(
    multiweek_lake: LakeStore,
):
    rosters_path = multiweek_lake.clean_file_path("weekly_rosters", "roster_weekly_2025.parquet")
    traded_to_nyj = (pl.col("week") == 19) & (pl.col("gsis_id") == "00-BUFQB1")
    pl.read_parquet(rosters_path).with_columns(
        pl.when(traded_to_nyj).then(pl.lit("NYJ")).otherwise(pl.col("team")).alias("team")
    ).write_parquet(rosters_path)
    team_features, player_features = _rebuild_multiweek(multiweek_lake)
    buf_game = (pl.col("game_id") == "2025_19_BUF_KC") & (pl.col("team") == "BUF")
    assert team_features.filter(buf_game)["projected_starting_qb_id"].to_list() == ["00-BUFQB2"]
    assert player_features.filter(buf_game & pl.col("is_projected_starting_qb"))["gsis_id"].to_list() == ["00-BUFQB2"]


@pytest.mark.slow
def test_team_whose_charted_quarterbacks_are_all_on_reserve_has_no_expected_starter(multiweek_lake: LakeStore):
    rosters_path = multiweek_lake.clean_file_path("weekly_rosters", "roster_weekly_2025.parquet")
    on_reserve = (pl.col("week") == 19) & pl.col("gsis_id").is_in(["00-BUFQB1", "00-BUFQB2"])
    pl.read_parquet(rosters_path).with_columns(
        pl.when(on_reserve).then(pl.lit("RES")).otherwise(pl.col("status")).alias("status")
    ).write_parquet(rosters_path)
    team_features, player_features = _rebuild_multiweek(multiweek_lake)
    buf_game = (pl.col("game_id") == "2025_19_BUF_KC") & (pl.col("team") == "BUF")
    assert team_features.filter(buf_game)["projected_starting_qb_id"].to_list() == [None]
    assert player_features.filter(buf_game & pl.col("is_projected_starting_qb")).height == 0


@pytest.mark.slow
def test_fullback_listed_beside_the_halfback_ranks_behind_him(multiweek_lake: LakeStore):
    depth_path = multiweek_lake.clean_file_path("depth_charts_week", "depth_charts_2025.parquet")
    kc_week2 = (pl.col("week") == 2) & (pl.col("club_code") == "KC")
    pl.read_parquet(depth_path).with_columns(
        pl.when(kc_week2 & (pl.col("gsis_id") == "00-KCRB1"))
        .then(pl.lit("FB"))
        .otherwise(pl.col("depth_position"))
        .alias("depth_position"),
        pl.when(kc_week2 & (pl.col("gsis_id") == "00-KCRB2"))
        .then(pl.lit("1"))
        .otherwise(pl.col("depth_team"))
        .alias("depth_team"),
    ).write_parquet(depth_path)
    _, player_features = _rebuild_multiweek(multiweek_lake)
    kc_rbs = player_features.filter(
        (pl.col("game_id") == "2025_02_BUF_KC") & (pl.col("team") == "KC") & (pl.col("classic_position") == "RB")
    ).sort("position_order_rank")
    assert kc_rbs.select("gsis_id", "is_listed_starter", "higher_ranked_teammate_out_or_doubtful").rows() == [
        ("00-KCRB2", True, False),
        ("00-KCRB1", False, False),
    ]


@pytest.mark.slow
def test_receivers_listed_at_one_depth_rank_are_ordered_by_their_offense_share_before_kickoff(
    multiweek_lake: LakeStore,
):
    snaps_path = multiweek_lake.clean_file_path("snap_counts", "snap_counts_2025.parquet")
    snaps = pl.read_parquet(snaps_path)
    kc_wr1_week1 = (pl.col("game_id") == "2025_01_KC_BUF") & (pl.col("pfr_player_id") == "KCWR1P")
    kc_wr2_week1 = snaps.filter(kc_wr1_week1).with_columns(
        pl.lit("KCWR2P").alias("pfr_player_id"),
        pl.lit("KCWR2P").alias("player"),
        pl.lit(33, dtype=snaps.schema["offense_snaps"]).alias("offense_snaps"),
        pl.lit(0.55, dtype=snaps.schema["offense_pct"]).alias("offense_pct"),
    )
    pl.concat(
        [
            snaps.with_columns(
                pl.when(kc_wr1_week1).then(27).otherwise(pl.col("offense_snaps")).alias("offense_snaps"),
                pl.when(kc_wr1_week1).then(0.45).otherwise(pl.col("offense_pct")).alias("offense_pct"),
            ),
            kc_wr2_week1,
        ]
    ).write_parquet(snaps_path)
    depth_path = multiweek_lake.clean_file_path("depth_charts_week", "depth_charts_2025.parquet")
    kc_week2 = (pl.col("week") == 2) & (pl.col("club_code") == "KC")
    pl.read_parquet(depth_path).with_columns(
        pl.when(kc_week2 & (pl.col("gsis_id") == "00-KCWR2"))
        .then(pl.lit("1"))
        .otherwise(pl.col("depth_team"))
        .alias("depth_team"),
    ).write_parquet(depth_path)
    _, player_features = _rebuild_multiweek(multiweek_lake)
    kc_wrs = player_features.filter(
        (pl.col("game_id") == "2025_02_BUF_KC") & (pl.col("team") == "KC") & (pl.col("classic_position") == "WR")
    ).sort("position_order_rank")
    assert kc_wrs["gsis_id"].to_list() == ["00-KCWR2", "00-KCWR1"]


@pytest.mark.slow
@pytest.mark.parametrize(
    ("week_1_chart_formation", "week_1_chart_position", "week_1_snap_count_position"),
    [("Defense", "CB", "WR"), ("Offense", "WR", "CB")],
    ids=["a_receiver_in_the_snap_counts_only", "a_receiver_on_the_offensive_chart_only"],
)
def test_a_vacated_teammate_with_no_skill_position_on_the_roster_counts_at_his_position_in_that_game(
    multiweek_lake: LakeStore, week_1_chart_formation: str, week_1_chart_position: str, week_1_snap_count_position: str
):
    in_week_1 = (pl.col("week") == 1) & (pl.col("gsis_id") == "00-KCRB1")
    rosters_path = multiweek_lake.clean_file_path("weekly_rosters", "roster_weekly_2025.parquet")
    pl.read_parquet(rosters_path).with_columns(
        pl.when(in_week_1).then(pl.lit("DB")).otherwise(pl.col("position")).alias("position")
    ).write_parquet(rosters_path)
    depth_path = multiweek_lake.clean_file_path("depth_charts_week", "depth_charts_2025.parquet")
    pl.read_parquet(depth_path).with_columns(
        pl.when(in_week_1).then(pl.lit(week_1_chart_formation)).otherwise(pl.col("formation")).alias("formation"),
        pl.when(in_week_1)
        .then(pl.lit(week_1_chart_position))
        .otherwise(pl.col("depth_position"))
        .alias("depth_position"),
    ).write_parquet(depth_path)
    snaps_path = multiweek_lake.clean_file_path("snap_counts", "snap_counts_2025.parquet")
    in_the_week_1_snap_counts = (pl.col("game_id") == "2025_01_KC_BUF") & (pl.col("pfr_player_id") == "KCRB1P")
    pl.read_parquet(snaps_path).with_columns(
        pl.when(in_the_week_1_snap_counts)
        .then(pl.lit(week_1_snap_count_position))
        .otherwise(pl.col("position"))
        .alias("position")
    ).write_parquet(snaps_path)
    _, player_features = _rebuild_multiweek(multiweek_lake)
    week_2 = player_features.filter(pl.col("game_id") == "2025_02_BUF_KC")
    vacated = dict(zip(week_2["gsis_id"], week_2["same_position_vacated_snap_share_l4"], strict=True))
    assert (vacated["00-KCWR1"], vacated["00-KCRB2"]) == pytest.approx((0.5, 0.0))


@pytest.mark.slow
def test_pbp_opportunity_features_replace_ffopportunity_and_exclude_vegas(multiweek_lake: LakeStore):
    pbp_path = multiweek_lake.clean_file_path("pbp", "play_by_play_2025.parquet")
    pbp_existing = pl.read_parquet(pbp_path).with_columns(
        (pl.col("play_type") == "pass").cast(pl.Float64).alias("complete_pass"),
        pl.when(pl.col("play_type") == "pass").then(120.0).otherwise(0.0).alias("receiving_yards"),
        pl.when(pl.col("play_type") == "pass").then(15.0).otherwise(pl.lit(None, dtype=pl.Float64)).alias("air_yards"),
    )
    pbp_extra_passes = pbp_existing.filter(pl.col("play_type") == "pass").with_columns(
        (pl.col("play_id") + 10.0).alias("play_id"),
        (pl.col("order_sequence") + 10.0).alias("order_sequence"),
        pl.lit(0.0).cast(pbp_existing.schema["sack"]).alias("sack"),
        pl.lit(0.0).cast(pbp_existing.schema["passing_yards"]).alias("passing_yards"),
        pl.lit(0.0).cast(pbp_existing.schema["receiving_yards"]).alias("receiving_yards"),
        pl.lit(0.0).cast(pbp_existing.schema["complete_pass"]).alias("complete_pass"),
        pl.lit(0).cast(pbp_existing.schema["pass_touchdown"]).alias("pass_touchdown"),
        pl.lit(0).cast(pbp_existing.schema["touchdown"]).alias("touchdown"),
        pl.lit(0).cast(pbp_existing.schema["interception"]).alias("interception"),
    )
    pl.concat([pbp_existing, pbp_extra_passes]).write_parquet(pbp_path)

    team_features, player_features = _rebuild_multiweek(multiweek_lake)
    vegas_cols = {
        "favored_by",
        "total_line",
        "team_implied_total",
        "opponent_implied_total",
        "team_vig_free_win_probability",
        "line_as_of_utc",
    }
    ffopp_prefixes = (
        "expected_total_fantasy_points",
        "expected_receptions",
        "expected_total_touchdown",
        "fantasy_points_over_expected",
        "prior_games_with_expected_fantasy_points",
    )
    for cols in (team_features.columns, player_features.columns):
        assert vegas_cols.isdisjoint(cols)
        assert not any(c.startswith(ffopp_prefixes) for c in cols)
    archetype_cols = {
        "offense_snap_share_l8",
        "offense_snap_share_l3",
        "offense_snap_share_ewma",
        "receiving_target_share_l8",
        "receiving_target_share_l3",
        "team_carry_share_l8",
        "team_carry_share_l3",
        "redzone_targets_l8",
        "redzone_carries_l8",
        "goalline_carries_l8",
        "draftkings_offense_points_l8",
        "team_vacated_target_share_l4",
        "team_vacated_carry_share_l4",
        "is_listed_starter",
    }
    assert archetype_cols.issubset(player_features.columns)

    kc_wr1_wk3 = player_features.filter(
        (pl.col("game_id") == "2025_03_KC_BUF") & (pl.col("gsis_id") == "00-KCWR1")
    ).row(0, named=True)
    kc_rb1_wk3 = player_features.filter(
        (pl.col("game_id") == "2025_03_KC_BUF") & (pl.col("gsis_id") == "00-KCRB1")
    ).row(0, named=True)
    assert kc_wr1_wk3["pbp_opportunity_points_l8"] > 0.0
    assert kc_wr1_wk3["pbp_expected_receptions_l8"] > 0.0
    assert kc_wr1_wk3["pbp_expected_tds_l8"] > 0.0
    assert kc_rb1_wk3["pbp_opportunity_points_l8"] > 0.0
    assert kc_wr1_wk3["draftkings_points_over_pbp_opportunity_l8"] == pytest.approx(
        kc_wr1_wk3["draftkings_offense_points_l8"] - kc_wr1_wk3["pbp_opportunity_points_l8"]
    )

    pl.read_parquet(pbp_path).with_columns(
        pl.when(pl.col("game_id") == "2025_03_KC_BUF")
        .then(pl.lit(1.0))
        .otherwise(pl.col("yardline_100"))
        .alias("yardline_100")
    ).write_parquet(pbp_path)
    _, player_after = _rebuild_multiweek(multiweek_lake)
    kc_wr1_wk3_after = player_after.filter(
        (pl.col("game_id") == "2025_03_KC_BUF") & (pl.col("gsis_id") == "00-KCWR1")
    ).row(0, named=True)
    for col in (
        "pbp_opportunity_points_l3",
        "pbp_opportunity_points_l8",
        "pbp_opportunity_points_ewma",
        "pbp_expected_tds_l8",
        "pbp_expected_receptions_l8",
        "draftkings_points_over_pbp_opportunity_l8",
    ):
        assert kc_wr1_wk3_after[col] == pytest.approx(kc_wr1_wk3[col])


class IngestedBuilds(NamedTuple):
    before_features: IngestedLake
    with_features: IngestedLake


@pytest.fixture(scope="module")
def ingested_builds(tmp_path_factory: pytest.TempPathFactory, multiweek_build: LakeStore) -> Iterator[IngestedBuilds]:
    def _build(root: Path) -> dict[str, object]:
        repo_datasets = yaml.safe_load(REPO_CATALOG.read_text(encoding="utf-8"))["datasets"]
        datasets: dict[str, dict] = {}
        for dataset_dir in sorted(path for path in multiweek_build.clean_dir.iterdir() if path.is_dir()):
            datasets[dataset_dir.name] = {**repo_datasets[dataset_dir.name], "release": dataset_dir.name}
            shutil.copytree(dataset_dir, root / "upstream" / dataset_dir.name)
        datasets["depth_charts_week"]["max_season"] = None
        catalog_path = root / "datasets.yml"
        catalog_path.write_text(
            yaml.safe_dump({"default_repo": "example/repo", "datasets": datasets}), encoding="utf-8"
        )

        before_features = IngestedLake(LakeStore(root / "before_features"), root / "upstream", catalog_path)
        run_update(load_catalog(catalog_path), LocalFolderSource(before_features.upstream_dir), before_features.lake)
        assert build_silver_nfl_tables(before_features.lake).published
        with_features = IngestedLake(LakeStore(root / "with_features"), before_features.upstream_dir, catalog_path)
        shutil.copytree(before_features.lake.root_dir, with_features.lake.root_dir)
        assert build_feature_tables(with_features.lake).published
        return {"checksums": relative_checksums_under(root)}

    root, metadata = shared_fixture_dir(tmp_path_factory, "ingested_builds", _build)
    catalog_path = root / "datasets.yml"
    upstream_dir = root / "upstream"
    yield IngestedBuilds(
        IngestedLake(LakeStore(root / "before_features"), upstream_dir, catalog_path),
        IngestedLake(LakeStore(root / "with_features"), upstream_dir, catalog_path),
    )
    assert relative_checksums_under(root) == metadata["checksums"], "a test wrote to ingested_builds"


@pytest.fixture
def lake_before_features(tmp_path: Path, ingested_builds: IngestedBuilds) -> IngestedLake:
    return ingested_builds.before_features.copy_to(tmp_path)


@pytest.fixture
def ingested_lake(tmp_path: Path, ingested_builds: IngestedBuilds) -> IngestedLake:
    return ingested_builds.with_features.copy_to(tmp_path)


def published_features(lake: LakeStore) -> dict[Path, str]:
    manifests = [lake.manifest_dir / name for name in ("features_state.json", "features_quality_report.json")]
    return checksums_of_files_under(lake.features_dir) | {path: compute_file_sha256(path) for path in manifests}


def _change_a_division_flag_upstream(upstream_dir: Path) -> None:
    games_path = upstream_dir / "schedules" / "games.parquet"
    pl.read_parquet(games_path).with_columns(
        pl.when(pl.col("game_id") == "2025_04_KC_MIA").then(1).otherwise(pl.col("div_game")).alias("div_game")
    ).write_parquet(games_path)


def _add_a_game_played_today_missing_from_feeds(upstream_dir: Path) -> None:
    games_path = upstream_dir / "schedules" / "games.parquet"
    games = pl.read_parquet(games_path)
    played_today_missing_from_feeds = games.filter(pl.col("game_id") == "2025_19_BUF_KC").with_columns(
        pl.lit("2025_20_BUF_KC").alias("game_id"),
        pl.lit(20).alias("week"),
        pl.lit("DIV").alias("game_type"),
        pl.lit(datetime.now(UTC).astimezone(ZoneInfo("America/New_York")).date().isoformat()).alias("gameday"),
        pl.lit(24).alias("home_score"),
        pl.lit(20).alias("away_score"),
    )
    pl.concat([games, played_today_missing_from_feeds], how="vertical_relaxed").write_parquet(games_path)


@pytest.mark.slow
def test_a_dry_run_of_build_features_publishes_nothing(
    lake_before_features: IngestedLake, run_cli: Callable[..., CliResult]
):
    lake = lake_before_features.lake
    files_before = checksums_of_files_under(lake.root_dir)
    assert run_cli(lake.root_dir, "gold", "build", "features", "--dry-run").exit_code == 0
    assert checksums_of_files_under(lake.root_dir) == files_before
    assert not lake.features_dir.exists()


@pytest.mark.slow
def test_sync_builds_no_features_until_build_features_has_run(
    lake_before_features: IngestedLake, run_cli: Callable[..., CliResult]
):
    lake = lake_before_features.lake
    sync = run_cli(
        lake.root_dir, "sync", *lake_before_features.catalog_option, source_dir=lake_before_features.upstream_dir
    )
    assert sync.exit_code == 0
    assert not lake.features_dir.exists()


@pytest.mark.slow
def test_a_published_feature_build_verifies_and_can_be_queried(
    lake_before_features: IngestedLake, run_cli: Callable[..., CliResult]
):
    lake, catalog_option = lake_before_features.lake, lake_before_features.catalog_option
    assert run_cli(lake.root_dir, "gold", "build", "features").exit_code == 0
    assert layer.layer_needs_rebuild(lake, FEATURES_LAYER_SPEC) is None
    status = run_cli(lake.root_dir, "status", *catalog_option)
    assert status.exit_code == 0
    assert all(table_name in status.stdout for table_name in FEATURE_TABLE_KEYS)
    assert run_cli(lake.root_dir, "verify", *catalog_option, "--deep").exit_code == 0

    with connect_lake(lake.root_dir) as connection:
        row_counts = {
            table_name: run_read_only_query(connection, f"SELECT count(*) FROM gold.{table_name}").rows[0][0]
            for table_name in FEATURE_TABLE_KEYS
        }
    assert row_counts == {
        table_name: record.rows for table_name, record in lake.load_layer_state("features").tables.items()
    }


@pytest.mark.slow
def test_a_feature_rebuild_from_the_same_core_writes_the_same_files(
    ingested_lake: IngestedLake, run_cli: Callable[..., CliResult]
):
    lake = ingested_lake.lake
    published = checksums_of_files_under(lake.features_dir)
    assert run_cli(lake.root_dir, "gold", "build", "features").exit_code == 0
    assert checksums_of_files_under(lake.features_dir) == published


@pytest.mark.slow
def test_build_core_puts_back_a_damaged_core_file_and_the_features_stay_current(
    ingested_lake: IngestedLake, run_cli: Callable[..., CliResult]
):
    lake, catalog_option = ingested_lake.lake, ingested_lake.catalog_option
    features_run_id = lake.load_layer_state("features").run_id
    game_path = lake.core_dir / "game.parquet"
    recorded_game_sha256 = lake.load_layer_state("core").tables["game"].files[lake.relative_posix_path(game_path)]
    pl.read_parquet(game_path).write_parquet(game_path, compression="uncompressed")
    assert compute_file_sha256(game_path) != recorded_game_sha256
    assert run_cli(lake.root_dir, "verify", *catalog_option).exit_code == 1
    assert "silver/nfl/game.parquet" in run_cli(lake.root_dir, "status", *catalog_option).stdout
    assert layer.layer_needs_rebuild(lake, FEATURES_LAYER_SPEC) is None

    assert run_cli(lake.root_dir, "silver", "build", "nfl").exit_code == 0
    assert compute_file_sha256(game_path) == recorded_game_sha256
    assert run_cli(lake.root_dir, "verify", *catalog_option).exit_code == 0
    assert run_cli(lake.root_dir, "snapshot", "create").exit_code == 0
    assert run_cli(lake.root_dir, "sync", *catalog_option, source_dir=ingested_lake.upstream_dir).exit_code == 0
    assert lake.load_layer_state("features").run_id == features_run_id


@pytest.mark.slow
def test_features_behind_core_fail_verify_and_snapshot_until_sync_rebuilds_them(
    ingested_lake: IngestedLake, run_cli: Callable[..., CliResult]
):
    lake, catalog_option, upstream_dir = ingested_lake.lake, ingested_lake.catalog_option, ingested_lake.upstream_dir
    _change_a_division_flag_upstream(upstream_dir)
    assert run_cli(lake.root_dir, "bronze", "ingest", *catalog_option, source_dir=upstream_dir).exit_code == 0
    assert run_cli(lake.root_dir, "silver", "build", "nfl").exit_code == 0
    assert layer.layer_needs_rebuild(lake, FEATURES_LAYER_SPEC) is not None
    assert run_cli(lake.root_dir, "verify", *catalog_option).exit_code == 1
    assert "silver/nfl/game.parquet" in run_cli(lake.root_dir, "status", *catalog_option).stdout
    assert run_cli(lake.root_dir, "snapshot", "create").exit_code == 1
    assert list_snapshots(lake).records == []

    assert run_cli(lake.root_dir, "sync", *catalog_option, "--dry-run", source_dir=upstream_dir).exit_code == 0
    assert run_cli(lake.root_dir, "sync", *catalog_option, source_dir=upstream_dir).exit_code == 0
    assert layer.layer_needs_rebuild(lake, FEATURES_LAYER_SPEC) is None


@pytest.mark.slow
def test_an_interrupted_feature_publish_is_put_back(ingested_lake: IngestedLake, run_cli: Callable[..., CliResult]):
    lake = ingested_lake.lake
    published = checksums_of_files_under(lake.features_dir)
    shutil.move(lake.features_dir, lake.gold_features_backup_dir)
    sync = run_cli(lake.root_dir, "sync", *ingested_lake.catalog_option, source_dir=ingested_lake.upstream_dir)
    assert sync.exit_code == 0
    assert checksums_of_files_under(lake.features_dir) == published
    assert not lake.gold_features_backup_dir.exists()
    assert any(lake.gold_features_backup_dir.name in line for line in sync.stderr.splitlines())


@pytest.mark.slow
def test_a_dry_run_of_sync_after_an_interrupted_core_publish_says_update_puts_it_back_and_exits_as_sync_does(
    ingested_lake: IngestedLake, run_cli: Callable[..., CliResult]
):
    lake, catalog_option, upstream_dir = ingested_lake.lake, ingested_lake.catalog_option, ingested_lake.upstream_dir
    features_run_id = lake.load_layer_state("features").run_id
    shutil.move(lake.core_dir, lake.silver_nfl_backup_dir)
    files_before = checksums_of_files_under(lake.root_dir)
    dry_run = run_cli(lake.root_dir, "sync", *catalog_option, "--dry-run", source_dir=upstream_dir)
    assert dry_run.exit_code == 0
    assert lake.silver_nfl_backup_dir.name in dry_run.stdout
    assert checksums_of_files_under(lake.root_dir) == files_before
    sync_run = run_cli(lake.root_dir, "sync", *catalog_option, source_dir=upstream_dir)
    assert sync_run.exit_code == 0
    assert not lake.silver_nfl_backup_dir.exists()
    assert lake.load_layer_state("features").run_id == features_run_id

    _add_a_game_played_today_missing_from_feeds(upstream_dir)
    assert run_cli(lake.root_dir, "sync", *catalog_option, source_dir=upstream_dir).exit_code == 3
    shutil.move(lake.core_dir, lake.silver_nfl_backup_dir)
    dry_run_exit_code = run_cli(lake.root_dir, "sync", *catalog_option, "--dry-run", source_dir=upstream_dir).exit_code
    assert dry_run_exit_code == run_cli(lake.root_dir, "sync", *catalog_option, source_dir=upstream_dir).exit_code == 3


@pytest.mark.slow
@pytest.mark.parametrize("damage", ["unreadable", "missing"])
def test_sync_rebuilds_features_whose_record_is_damaged(
    ingested_lake: IngestedLake, run_cli: Callable[..., CliResult], damage: str
):
    lake, catalog_option, upstream_dir = ingested_lake.lake, ingested_lake.catalog_option, ingested_lake.upstream_dir
    features_state_path = lake.manifest_dir / "features_state.json"
    if damage == "missing":
        features_state_path.unlink()
    else:
        features_state_path.write_text("{", encoding="utf-8")
    for dry_run in (("--dry-run",), ()):
        assert run_cli(lake.root_dir, "sync", *catalog_option, *dry_run, source_dir=upstream_dir).exit_code == 0
    assert run_cli(lake.root_dir, "verify", *catalog_option, "--deep").exit_code == 0


@pytest.mark.slow
def test_status_says_both_layers_need_repair_when_their_records_cannot_be_read(
    ingested_lake: IngestedLake, run_cli: Callable[..., CliResult]
):
    lake = ingested_lake.lake
    core_files = [lake.relative_posix_path(path) for path in lake.core_dir.rglob("*.parquet")]
    core_state_path = lake.manifest_dir / "core_state.json"
    core_record = json.loads(core_state_path.read_text(encoding="utf-8"))
    core_state_path.write_text(json.dumps(core_record | {"checks_as_of": "2026-11-27"}), encoding="utf-8")
    status_with_damaged_core = run_cli(lake.root_dir, "status", *ingested_lake.catalog_option)
    assert status_with_damaged_core.exit_code == 0
    assert [core_file for core_file in core_files if core_file in status_with_damaged_core.stdout] == []
    assert layer.layer_needs_rebuild(lake, FEATURES_LAYER_SPEC, after_recovery=True) is None
    lake.save_layer_state("features", lake.load_layer_state("features").model_copy(update={"code_sha256": "a" * 64}))
    status_with_features_of_other_code = run_cli(lake.root_dir, "status", *ingested_lake.catalog_option)
    assert "--dry-run" not in status_with_features_of_other_code.stdout
    (lake.manifest_dir / "features_state.json").write_text("{", encoding="utf-8")
    status = run_cli(lake.root_dir, "status", *ingested_lake.catalog_option)
    assert status.exit_code == 0
    assert "manifest/core_state.json" in status.stdout and "manifest/features_state.json" in status.stdout


@pytest.mark.slow
def test_sync_keeps_the_features_current_while_the_core_build_waits_for_a_recent_game(
    ingested_lake: IngestedLake, run_cli: Callable[..., CliResult]
):
    lake, catalog_option, upstream_dir = ingested_lake.lake, ingested_lake.catalog_option, ingested_lake.upstream_dir
    _change_a_division_flag_upstream(upstream_dir)
    assert run_cli(lake.root_dir, "bronze", "ingest", *catalog_option, source_dir=upstream_dir).exit_code == 0
    assert run_cli(lake.root_dir, "silver", "build", "nfl").exit_code == 0
    assert layer.layer_needs_rebuild(lake, FEATURES_LAYER_SPEC) is not None
    _add_a_game_played_today_missing_from_feeds(upstream_dir)
    assert run_cli(lake.root_dir, "sync", *catalog_option, source_dir=upstream_dir).exit_code == 3
    assert layer.layer_needs_rebuild(lake, FEATURES_LAYER_SPEC) is None
    assert run_cli(lake.root_dir, "sync", *catalog_option, "--dry-run", source_dir=upstream_dir).exit_code == 3

    (lake.features_dir / "team_game_features.parquet").write_bytes(b"damaged")
    assert "gold/features/team_game_features.parquet" in run_cli(lake.root_dir, "status", *catalog_option).stdout
    assert run_cli(lake.root_dir, "sync", *catalog_option, source_dir=upstream_dir).exit_code == 3
    assert layer.layer_needs_rebuild(lake, FEATURES_LAYER_SPEC) is None

    (lake.core_dir / "game.parquet").unlink()
    assert run_cli(lake.root_dir, "sync", *catalog_option, "--dry-run", source_dir=upstream_dir).exit_code == 1


@pytest.mark.slow
def test_a_damaged_core_blocks_the_feature_build(ingested_lake: IngestedLake, run_cli: Callable[..., CliResult]):
    lake = ingested_lake.lake
    published = published_features(lake)
    player_game_path = lake.core_dir / "player_game.parquet"
    player_games = pl.read_parquet(player_game_path)
    player_games.head(player_games.height - 1).write_parquet(player_game_path)
    assert run_cli(lake.root_dir, "gold", "build", "features").exit_code == 1
    assert published_features(lake) == published


@pytest.mark.slow
def test_a_snapshot_records_the_code_each_layer_was_built_by(
    ingested_lake: IngestedLake, run_cli: Callable[..., CliResult]
):
    lake = ingested_lake.lake
    lake.save_layer_state("core", lake.load_layer_state("core").model_copy(update={"code_sha256": "a" * 64}))
    features_state = lake.load_layer_state("features")
    assert run_cli(lake.root_dir, "snapshot", "create", "--name", "both_layers").exit_code == 0
    [record] = list_snapshots(lake).records
    assert (record.code_sha256, record.features_code_sha256) == ("a" * 64, features_state.code_sha256)
    verify = run_cli(lake.root_dir, "verify", *ingested_lake.catalog_option, "--snapshot", "both_layers", "--deep")
    assert verify.exit_code == 0
    with connect_lake(lake.root_dir, snapshot="both_layers") as connection:
        counted = run_read_only_query(connection, "SELECT count(*) FROM gold.player_game_features").rows
    assert counted == ((features_state.tables["player_game_features"].rows,),)


@pytest.mark.slow
def test_verify_refuses_feature_tables_other_code_or_draftkings_rules_built_until_build_features_rebuilds_them(
    ingested_lake: IngestedLake, run_cli: Callable[..., CliResult]
):
    lake, catalog_option = ingested_lake.lake, ingested_lake.catalog_option
    built_here = lake.load_layer_state("features")
    assert run_cli(lake.root_dir, "verify", *catalog_option).exit_code == 0
    for recorded in ("code_sha256", "draftkings_sha256"):
        lake.save_layer_state("features", built_here.model_copy(update={recorded: "a" * 64}))
        assert run_cli(lake.root_dir, "verify", *catalog_option).exit_code == 1, recorded
    assert run_cli(lake.root_dir, "snapshot", "create", "--name", "of_other_rules").exit_code == 0
    assert run_cli(lake.root_dir, "verify", *catalog_option, "--snapshot", "of_other_rules").exit_code == 0
    assert run_cli(lake.root_dir, "gold", "build", "features").exit_code == 0
    assert run_cli(lake.root_dir, "verify", *catalog_option).exit_code == 0


@pytest.mark.slow
def test_a_snapshot_leaves_out_the_quality_report_of_another_feature_build(
    ingested_lake: IngestedLake, run_cli: Callable[..., CliResult]
):
    lake = ingested_lake.lake
    assert run_cli(lake.root_dir, "snapshot", "create", "--name", "with_its_report").exit_code == 0
    report_path = lake.manifest_dir / "features_quality_report.json"
    earlier_report = {**json.loads(report_path.read_text(encoding="utf-8")), "run_id": "feat_of_an_earlier_build"}
    report_path.write_text(json.dumps(earlier_report), encoding="utf-8")
    assert run_cli(lake.root_dir, "snapshot", "create", "--name", "without_it").exit_code == 0

    def manifests(snapshot_id: str) -> set[str]:
        return {path.name for path in (lake.snapshot_dir(snapshot_id) / "manifest").iterdir()}

    assert "features_quality_report.json" in manifests("with_its_report")
    assert manifests("without_it") == manifests("with_its_report") - {"features_quality_report.json"}
    assert run_cli(lake.root_dir, "snapshot", "verify", "without_it").exit_code == 0


@pytest.mark.slow
def test_a_feature_build_that_fails_a_check_publishes_nothing(
    league_build: LeagueBuild, tmp_path: Path, run_cli: Callable[..., CliResult]
):
    """A receiver plays while his roster lists him DEV and no depth chart lists him, as two 2016 players did
    (docs/DATA_VERIFICATION.md 3.4)."""
    league = league_build.copy_to(tmp_path)
    lake, upstream_dir = league.lake, league.upstream_dir
    practice_squad_weeks = (pl.col("gsis_id") == fake_league.player_id("KC", "WR1")) & (pl.col("week") >= 9)
    rosters_path = upstream_dir / "weekly_rosters" / "roster_weekly_2016.parquet"
    pl.read_parquet(rosters_path).with_columns(
        pl.when(practice_squad_weeks).then(pl.lit("DEV")).otherwise(pl.col("status")).alias("status")
    ).write_parquet(rosters_path)
    charts_path = upstream_dir / "depth_charts" / "depth_charts_2016.parquet"
    pl.read_parquet(charts_path).filter(~practice_squad_weeks).write_parquet(charts_path)
    published = published_features(lake)

    sync = run_cli(lake.root_dir, "sync", *league.catalog_option, source_dir=upstream_dir)
    assert sync.exit_code == 1
    assert published_features(lake) == published


@pytest.mark.slow
@pytest.mark.skipif(os.name != "nt", reason="only Windows refuses to move a folder that holds an open file")
def test_a_deferred_sync_whose_feature_build_fails_still_says_the_core_build_waits(
    ingested_lake: IngestedLake, run_cli: Callable[..., CliResult]
):
    lake, catalog_path, upstream_dir = ingested_lake.lake, ingested_lake.catalog_path, ingested_lake.upstream_dir
    published_core = {path: compute_file_sha256(path) for path in lake.core_dir.rglob("*.parquet")}
    _add_a_game_played_today_missing_from_feeds(upstream_dir)
    team_features_path = lake.features_dir / "team_game_features.parquet"
    team_features_path.write_bytes(b"damaged")

    with open(team_features_path, "rb"):
        code, _, stderr = run_cli(lake.root_dir, "sync", "--catalog", str(catalog_path), source_dir=upstream_dir)

    assert code == 1
    assert any(re.match(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z DEFERRED ", line) for line in stderr.splitlines())
    assert {path: compute_file_sha256(path) for path in lake.core_dir.rglob("*.parquet")} == published_core
    assert team_features_path.read_bytes() == b"damaged"


@pytest.mark.slow
@pytest.mark.parametrize(
    "edited_column",
    [
        pl.col("off_plays_per_game_l8") * (1 + 1e-15),
        pl.when(pl.col("realized_dst_safeties") == 0)
        .then(-0.0)
        .otherwise(pl.col("realized_dst_safeties"))
        .alias("realized_dst_safeties"),
    ],
    ids=["one_unit_in_the_last_place", "the_sign_of_a_zero"],
)
def test_a_rebuild_from_the_published_inputs_that_changes_a_table_publishes_nothing(
    multiweek_lake: LakeStore, edited_column: pl.Expr
):
    team_path = multiweek_lake.features_dir / "team_game_features.parquet"
    pl.read_parquet(team_path).with_columns(edited_column).write_parquet(team_path)
    edited_bytes = team_path.read_bytes()
    features_state = multiweek_lake.load_layer_state("features")
    team_record = features_state.tables["team_game_features"]
    edited_files = {rel_path: compute_file_sha256(team_path) for rel_path in team_record.files}
    edited_tables = {
        **features_state.tables,
        "team_game_features": team_record.model_copy(update={"files": edited_files}),
    }
    multiweek_lake.save_layer_state("features", features_state.model_copy(update={"tables": edited_tables}))
    assert layer.layer_needs_rebuild(multiweek_lake, FEATURES_LAYER_SPEC) is None

    for dry_run in (True, False):
        with pytest.raises(FeaturesBuildFailed):
            build_feature_tables(multiweek_lake, dry_run=dry_run)
        assert team_path.read_bytes() == edited_bytes

    multiweek_lake.save_layer_state(
        "features",
        multiweek_lake.load_layer_state("features").model_copy(update={"duckdb_version": "1.5.6"}),
    )
    assert build_feature_tables(multiweek_lake).published
    assert team_path.read_bytes() != edited_bytes


@pytest.mark.slow
def test_a_change_to_only_the_core_tables_the_features_do_not_read_leaves_them_current(multiweek_lake: LakeStore):
    published = {
        name: compute_file_sha256(multiweek_lake.features_dir / f"{name}.parquet") for name in FEATURE_TABLE_KEYS
    }

    core_state = multiweek_lake.load_layer_state("core")
    emptied_tables = {}
    for table_name in ("depth_chart_snapshot", "depth_chart_week"):
        table_record = core_state.tables[table_name]
        assert table_record.rows > 0
        for rel_path in table_record.files:
            pl.read_parquet(multiweek_lake.root_dir / rel_path).clear().write_parquet(
                multiweek_lake.root_dir / rel_path
            )
        emptied_files = {
            rel_path: compute_file_sha256(multiweek_lake.root_dir / rel_path) for rel_path in table_record.files
        }
        emptied_tables[table_name] = table_record.model_copy(update={"rows": 0, "files": emptied_files})
    multiweek_lake.save_layer_state(
        "core", core_state.model_copy(update={"tables": {**core_state.tables, **emptied_tables}})
    )

    assert layer.layer_needs_rebuild(multiweek_lake, FEATURES_LAYER_SPEC) is None
    assert build_feature_tables(multiweek_lake).published
    rebuilt = {
        name: compute_file_sha256(multiweek_lake.features_dir / f"{name}.parquet") for name in FEATURE_TABLE_KEYS
    }
    assert rebuilt == published


@pytest.mark.slow
def test_feature_tables_pass_the_vocabulary_audit_with_no_baseline_entries(league_build: LeagueBuild):
    report = audit_lake_vocabulary(league_build.lake.root_dir, schemas=("gold",))
    assert report.passed
    assert report.findings == ()
    assert report.unexpected == ()
    assert report.baseline == ()
    assert report.stale_baseline == ()


@pytest.mark.slow
def test_week_one_vacated_shares_reset_at_season_boundary_and_small_sample_ratios_shrink(league_build: LeagueBuild):
    player_features = read_features(league_build.lake, "player_game_features")
    week1 = player_features.filter((pl.col("week") == 1) & (pl.col("game_type") == "REG"))
    assert week1.height > 0
    for col in (
        "team_vacated_target_share_l4",
        "team_vacated_air_yards_share_l4",
        "team_vacated_carry_share_l4",
        "same_position_vacated_snap_share_l4",
    ):
        assert week1.select((pl.col(col) == 0.0).all()).item()

    zero_target_rows = player_features.filter((pl.col("prior_offense_games_l8") > 0) & (pl.col("targets_l8") == 0.0))
    if zero_target_rows.height > 0:
        assert zero_target_rows["yards_per_target_l8"].null_count() == zero_target_rows.height

    non_zero_wr = player_features.filter(
        (pl.col("classic_position") == "WR")
        & pl.col("targets_l8").is_not_null()
        & (pl.col("targets_l8") > 0.0)
        & pl.col("yards_per_target_l8").is_not_null()
    )
    assert non_zero_wr.height > 0
    zero_carry_non_rb = player_features.filter((pl.col("prior_offense_games_l8") > 0) & (pl.col("carries_l8") == 0.0))
    if zero_carry_non_rb.height > 0:
        assert zero_carry_non_rb["yards_per_carry_l8"].null_count() == zero_carry_non_rb.height


@pytest.mark.slow
def test_cut_rebuilds_hardlink_historical_play_files_and_fall_back_on_oserror(
    league_build: LeagueBuild, tmp_path: Path
):
    team_spec, player_spec = FEATURE_TABLE_SPECS

    def run_with_cut_observation(
        lake: LakeStore, *, link_file: Callable[[Path, Path], None] = os.link
    ) -> tuple[list[tuple[str, bool, int, bool]], list[tuple[str, bool]]]:
        historical_records: list[tuple[str, bool, int, bool]] = []
        cut_season_records: list[tuple[str, bool]] = []

        def observing_team_build(connection, core_dir: Path, staged_dir: Path) -> int:
            if core_dir != lake.silver_nfl_dir:
                cut_season = int(pl.read_parquet(core_dir / "game.parquet")["season"].max())
                for play_path in sorted((core_dir / "play").glob("*.parquet")):
                    orig_path = lake.silver_nfl_dir / "play" / play_path.name
                    play_season = int(play_path.stem.split("_")[1])
                    same_inode = os.path.samefile(play_path, orig_path)
                    if play_season < cut_season:
                        historical_records.append(
                            (
                                play_path.name,
                                same_inode,
                                play_path.stat().st_nlink,
                                play_path.read_bytes() == orig_path.read_bytes(),
                            )
                        )
                    else:
                        cut_season_records.append((play_path.name, same_inode))
            return team_spec.build(connection, core_dir, staged_dir)

        specs = (replace(team_spec, build=observing_team_build), player_spec)
        assert build_feature_tables(lake, table_specs=specs, link_file=link_file).published
        return historical_records, cut_season_records

    lake_linked = _lake_with_the_league_core(league_build, tmp_path / "linked")
    linked_hist, linked_cut = run_with_cut_observation(lake_linked)
    assert len(linked_hist) >= 2
    assert all(same_inode and nlink >= 2 and same_bytes for _, same_inode, nlink, same_bytes in linked_hist)
    assert len(linked_cut) >= 2
    assert all(not same_inode for _, same_inode in linked_cut)

    link_attempts = 0

    def failing_link(source_path: Path, dest_path: Path) -> None:
        nonlocal link_attempts
        link_attempts += 1
        raise OSError(errno.EXDEV, "simulated cross-volume link failure")

    lake_fallback = _lake_with_the_league_core(league_build, tmp_path / "fallback")
    fallback_hist, fallback_cut = run_with_cut_observation(lake_fallback, link_file=failing_link)
    assert link_attempts == len(fallback_hist) > 0
    assert all((not same_inode) and nlink == 1 and same_bytes for _, same_inode, nlink, same_bytes in fallback_hist)
    assert all(not same_inode for _, same_inode in fallback_cut)
    assert relative_checksums_under(lake_fallback.features_dir) == relative_checksums_under(lake_linked.features_dir)


@pytest.mark.slow
def test_parallel_cut_rebuilds_execute_concurrently_and_match_sequential_bit_for_bit(
    league_build: LeagueBuild, tmp_path: Path
):
    lake_seq = _lake_with_the_league_core(league_build, tmp_path / "seq")
    with use_execution_budget(ExecutionBudget(max_threads=1, duckdb_threads=1), inherit=False):
        assert build_feature_tables(lake_seq).published

    lake_par = _lake_with_the_league_core(league_build, tmp_path / "par")
    team_spec, player_spec = FEATURE_TABLE_SPECS
    barrier = threading.Barrier(2, timeout=10.0)
    cut_thread_ids: list[int] = []
    thread_lock = threading.Lock()

    def concurrent_team_build(connection, core_dir: Path, staged_dir: Path) -> int:
        if core_dir != lake_par.silver_nfl_dir:
            with thread_lock:
                cut_thread_ids.append(threading.get_ident())
            barrier.wait()
        return team_spec.build(connection, core_dir, staged_dir)

    with use_execution_budget(ExecutionBudget(max_threads=2, duckdb_threads=1), inherit=False):
        assert build_feature_tables(
            lake_par, table_specs=(replace(team_spec, build=concurrent_team_build), player_spec)
        ).published

    assert len(cut_thread_ids) == 2
    assert len(set(cut_thread_ids)) == 2
    assert relative_checksums_under(lake_par.features_dir) == relative_checksums_under(lake_seq.features_dir)


@pytest.mark.slow
@pytest.mark.parametrize(
    ("budget_threads", "expected_threads"),
    [(None, 4), (2, 2), (4, 4), (8, 4)],
)
def test_write_feature_parquet_caps_duckdb_threads_at_min_four_and_budget(
    multiweek_lake: LakeStore, tmp_path: Path, budget_threads: int | None, expected_threads: int
):
    lake = LakeStore(tmp_path / f"lake_threads_{budget_threads}")
    shutil.copytree(multiweek_lake.core_dir, lake.core_dir)
    lake.save_layer_state("core", multiweek_lake.load_layer_state("core"))

    observed_threads: list[int] = []

    def wrap_spec(spec):
        def wrapped_build(connection, core_dir: Path, staged_dir: Path) -> int:
            rows = spec.build(connection, core_dir, staged_dir)
            observed_threads.append(int(connection.sql("SELECT current_setting('threads')").fetchall()[0][0]))
            return rows

        return replace(spec, build=wrapped_build)

    specs = tuple(wrap_spec(spec) for spec in FEATURE_TABLE_SPECS)
    with use_execution_budget(ExecutionBudget(max_threads=1, duckdb_threads=budget_threads), inherit=False):
        assert build_feature_tables(lake, table_specs=specs).published

    assert observed_threads and set(observed_threads) == {expected_threads}


def _naive_two_pass_rebuild_diffs(
    connection,
    features_dir: Path,
    rebuilt: FeaturesRebuiltBeforeKickoff,
) -> list[tuple]:
    outcome_cols = frozenset({"is_played", "in_player_game"})
    parts: list[str] = []
    for spec in FEATURE_TABLE_SPECS:
        built = f"read_parquet('{sql_path(features_dir / f'{spec.name}.parquet')}')"
        rebuilt_table = f"read_parquet('{sql_path(rebuilt.features_dir / f'{spec.name}.parquet')}')"
        column_types = parquet_column_types(connection, sql_path(features_dir / f"{spec.name}.parquet"))
        key_list = ", ".join(quote_name(col) for col in spec.key_columns)
        row_key = " || ' ' || ".join(f"CAST({quote_name(col)} AS VARCHAR)" for col in spec.key_columns)
        for games, rows, outcomes_compared in (
            ("of that week", f"season = {rebuilt.season} AND week = {rebuilt.week}", False),
            ("before that week", f"kickoff_utc < {rebuilt.first_kickoff_sql}", True),
        ):
            compared = [
                (col, col_type)
                for col, col_type in column_types.items()
                if col not in spec.key_columns
                and not ((col.startswith("realized_") or col in outcome_cols) and not outcomes_compared)
            ]
            cells = []
            for col, col_type in compared:
                built_value, rebuilt_value = f"built.{quote_name(col)}", f"rebuilt.{quote_name(col)}"
                differs = (
                    floats_differ_sql(built_value, rebuilt_value, 0.0)
                    if col_type in ("FLOAT", "DOUBLE")
                    else f"{built_value} IS DISTINCT FROM {rebuilt_value}"
                )
                cells.append(
                    f"CASE WHEN {differs} THEN {{'column_name': '{col}', "
                    f"'built_value': CAST({built_value} AS VARCHAR), "
                    f"'rebuilt_value': CAST({rebuilt_value} AS VARCHAR)}} END"
                )
            rows_compared = (
                f"(SELECT count(*) FROM (SELECT {key_list} FROM {built} WHERE {rows}) "
                f"JOIN (SELECT {key_list} FROM {rebuilt_table} WHERE {rows}) USING ({key_list}))"
            )
            which = (
                f"'{rebuilt.week_label}' AS rebuilt_before, '{spec.name}' AS table_name, '{games}' AS games, "
                f"{rows_compared} AS rows_compared"
            )
            parts.append(
                f"""
                SELECT {which}, cell.column_name, count(*) AS differing_rows, min(row_key) AS first_row,
                       arg_min(cell.built_value, row_key) AS built_value,
                       arg_min(cell.rebuilt_value, row_key) AS rebuilt_value
                FROM (
                    SELECT {row_key} AS row_key,
                           unnest(list_filter([{", ".join(cells)}], lambda cell: cell IS NOT NULL)) AS cell
                    FROM (SELECT * FROM {built} WHERE {rows}) built
                    JOIN (SELECT * FROM {rebuilt_table} WHERE {rows}) rebuilt USING ({key_list})
                )
                GROUP BY cell.column_name"""
            )
            for col_name, only_in, other in (
                ("(rows only in this build)", built, rebuilt_table),
                ("(rows only in the rebuild)", rebuilt_table, built),
            ):
                parts.append(
                    f"""
                    SELECT {which}, '{col_name}', count(*), min({row_key}), NULL, NULL
                    FROM (SELECT * FROM {only_in} WHERE {rows})
                    ANTI JOIN (SELECT {key_list} FROM {other} WHERE {rows}) USING ({key_list})
                    HAVING count(*) > 0"""
                )
    query = (
        f"SELECT * FROM ({' UNION ALL '.join(parts)}) "
        "ORDER BY games != 'of that week', differing_rows DESC, rebuilt_before, table_name, column_name"
    )
    return connection.sql(query).fetchall()


@pytest.mark.slow
def test_features_known_before_kickoff_single_pass_matches_naive_two_pass_diff(
    league_build: LeagueBuild, tmp_path: Path
):
    cut_season, cut_week = 2016, 9
    week_kickoffs = sorted(
        {game.kickoff_utc for game in fake_league.schedule() if (game.season, game.week) == (2016, 9)}
    )
    first_kickoff = week_kickoffs[0]
    later_kickoff = week_kickoffs[-1]
    assert later_kickoff > first_kickoff

    cut_lake = LakeStore(tmp_path / "cut_lake")
    _write_core_as_it_stood_before(league_build.lake, cut_lake, first_kickoff, cut_season, cut_week)
    assert build_feature_tables(cut_lake).published
    rebuilt = FeaturesRebuiltBeforeKickoff(cut_season, cut_week, first_kickoff, cut_lake.features_dir)

    built_base = tmp_path / "built_base"
    shutil.copytree(league_build.lake.features_dir, built_base)
    team_base = pl.read_parquet(built_base / "team_game_features.parquet")
    player_base = pl.read_parquet(built_base / "player_game_features.parquet")

    rebuilt_team = pl.read_parquet(rebuilt.features_dir / "team_game_features.parquet")
    rebuilt_player = pl.read_parquet(rebuilt.features_dir / "player_game_features.parquet")

    scenarios: dict[str, tuple[pl.DataFrame, pl.DataFrame]] = {
        "exact_match": (
            team_base.with_columns(
                pl.when((pl.col("season") == cut_season) & (pl.col("week") == cut_week))
                .then(pl.col("realized_draftkings_dst_points") + 5.0)
                .otherwise(pl.col("realized_draftkings_dst_points"))
                .alias("realized_draftkings_dst_points"),
            ),
            player_base.with_columns(
                pl.when((pl.col("season") == cut_season) & (pl.col("week") == cut_week))
                .then(pl.col("realized_draftkings_offense_points") + 3.0)
                .otherwise(pl.col("realized_draftkings_offense_points"))
                .alias("realized_draftkings_offense_points")
            ),
        ),
        "week_diff_float_sign_line_and_missing": (
            team_base.with_columns(
                pl.when((pl.col("season") == cut_season) & (pl.col("week") == cut_week))
                .then(pl.col("off_plays_per_game_l8") + 1.5)
                .otherwise(pl.col("off_plays_per_game_l8"))
                .alias("off_plays_per_game_l8"),
            ).filter(~((pl.col("season") == cut_season) & (pl.col("week") == cut_week) & (pl.col("team") == "KC"))),
            player_base.with_columns(
                pl.when((pl.col("season") == cut_season) & (pl.col("week") == cut_week))
                .then(pl.lit(-0.0))
                .otherwise(pl.col("team_vacated_target_share_l4"))
                .alias("team_vacated_target_share_l4")
            ),
        ),
        "before_diff_outcomes_and_sign": (
            team_base.with_columns(
                pl.when(pl.col("kickoff_utc") < first_kickoff)
                .then(pl.col("realized_draftkings_dst_points") + 2.0)
                .otherwise(pl.col("realized_draftkings_dst_points"))
                .alias("realized_draftkings_dst_points")
            ),
            player_base.with_columns(
                pl.when(pl.col("kickoff_utc") < first_kickoff)
                .then(pl.lit(-0.0))
                .otherwise(pl.col("team_vacated_carry_share_l4"))
                .alias("team_vacated_carry_share_l4")
            ).filter(~((pl.col("kickoff_utc") < first_kickoff) & (pl.col("team") == "BUF") & (pl.col("week") == 1))),
        ),
        "both_slices_with_extra_and_duplicate_rows": (
            pl.concat(
                [
                    team_base.with_columns(
                        pl.when((pl.col("season") == cut_season) & (pl.col("week") == cut_week))
                        .then(pl.col("off_plays_per_game_l8") + 2.0)
                        .otherwise(pl.col("off_plays_per_game_l8"))
                        .alias("off_plays_per_game_l8"),
                        pl.when(pl.col("kickoff_utc") < first_kickoff)
                        .then(pl.col("realized_draftkings_dst_points") + 1.0)
                        .otherwise(pl.col("realized_draftkings_dst_points"))
                        .alias("realized_draftkings_dst_points"),
                    ),
                    rebuilt_team.filter((pl.col("season") == cut_season) & (pl.col("week") == cut_week))
                    .head(1)
                    .with_columns(pl.lit("9999_09_EXTRA").alias("game_id")),
                    rebuilt_team.filter(pl.col("kickoff_utc") < first_kickoff).head(1),
                ]
            ),
            rebuilt_player.with_columns(
                pl.when(pl.col("kickoff_utc") < first_kickoff)
                .then(pl.col("offense_snaps_l8") + 0.5)
                .otherwise(pl.col("offense_snaps_l8"))
                .alias("offense_snaps_l8")
            ),
        ),
    }

    with open_utc_duckdb() as connection:
        for scenario_name, (team_df, player_df) in scenarios.items():
            scenario_dir = tmp_path / f"scenario_{scenario_name}"
            scenario_dir.mkdir(parents=True, exist_ok=True)
            team_df.write_parquet(scenario_dir / "team_game_features.parquet")
            player_df.write_parquet(scenario_dir / "player_game_features.parquet")

            checks = build_feature_validation_checks(
                scenario_dir, league_build.lake.silver_nfl_dir, connection, [rebuilt]
            )
            diff_check = next(check for check in checks if check.name == "features_known_before_kickoff")
            single_pass_rows = [row for row in connection.sql(diff_check.query).fetchall() if row[1] != "core.game"]
            naive_rows = _naive_two_pass_rebuild_diffs(connection, scenario_dir, rebuilt)
            assert single_pass_rows == naive_rows, scenario_name
            if scenario_name == "exact_match":
                assert single_pass_rows == []
            else:
                assert len(single_pass_rows) > 0


@pytest.mark.slow
def test_available_ranking_newly_promoted_starter_returning_crowding_and_vacated_carry_gain(multiweek_lake: LakeStore):
    stats_path = multiweek_lake.clean_file_path("stats_player_week", "stats_player_week_2025.parquet")
    snaps_path = multiweek_lake.clean_file_path("snap_counts", "snap_counts_2025.parquet")
    team_path = multiweek_lake.clean_file_path("stats_team_week", "stats_team_week_2025.parquet")
    injuries_path = multiweek_lake.clean_file_path("injuries", "injuries_2025.parquet")

    stats = pl.read_parquet(stats_path)
    kc_rb1_w1 = (pl.col("game_id") == "2025_01_KC_BUF") & (pl.col("player_id") == "00-KCRB1")
    kc_rb2_w1 = stats.filter(kc_rb1_w1).with_columns(
        pl.lit("00-KCRB2").alias("player_id"),
        pl.lit("KC RB2").alias("player_display_name"),
        pl.lit(4, dtype=stats.schema["carries"]).alias("carries"),
        pl.lit(15, dtype=stats.schema["rushing_yards"]).alias("rushing_yards"),
        pl.lit(0, dtype=stats.schema["rushing_tds"]).alias("rushing_tds"),
        pl.lit(0, dtype=stats.schema["receptions"]).alias("receptions"),
        pl.lit(0, dtype=stats.schema["targets"]).alias("targets"),
        pl.lit(0, dtype=stats.schema["receiving_yards"]).alias("receiving_yards"),
        pl.lit(0.0).alias("target_share"),
        pl.lit(0.0).alias("air_yards_share"),
        pl.lit(0.0).alias("wopr"),
        pl.lit(1.5).alias("fantasy_points_ppr"),
    )
    kc_rb1_w3 = (pl.col("game_id") == "2025_03_KC_BUF") & (pl.col("player_id") == "00-KCRB1")
    stats_updated = pl.concat(
        [
            stats.with_columns(
                pl.when(kc_rb1_w1)
                .then(pl.lit(18, dtype=stats.schema["carries"]))
                .otherwise(pl.col("carries"))
                .alias("carries"),
                pl.when(kc_rb1_w1)
                .then(pl.lit(90, dtype=stats.schema["rushing_yards"]))
                .otherwise(pl.col("rushing_yards"))
                .alias("rushing_yards"),
                pl.when(kc_rb1_w1)
                .then(pl.col("fantasy_points_ppr") - 1.5)
                .otherwise(pl.col("fantasy_points_ppr"))
                .alias("fantasy_points_ppr"),
                pl.when(kc_rb1_w3).then(pl.lit("00-KCRB2")).otherwise(pl.col("player_id")).alias("player_id"),
                pl.when(kc_rb1_w3)
                .then(pl.lit("KC RB2"))
                .otherwise(pl.col("player_display_name"))
                .alias("player_display_name"),
            ),
            kc_rb2_w1,
        ]
    )
    stats_updated.write_parquet(stats_path)

    snaps = pl.read_parquet(snaps_path)
    kc_rb1_w1_snap = (pl.col("game_id") == "2025_01_KC_BUF") & (pl.col("pfr_player_id") == "KCRB1P")
    kc_rb1_w3_snap = (pl.col("game_id") == "2025_03_KC_BUF") & (pl.col("pfr_player_id") == "KCRB1P")
    kc_rb2_w1_snap = snaps.filter(kc_rb1_w1_snap).with_columns(
        pl.lit("KCRB2P").alias("pfr_player_id"),
        pl.lit("KCRB2P").alias("player"),
        pl.lit(15, dtype=snaps.schema["offense_snaps"]).alias("offense_snaps"),
        pl.lit(0.25, dtype=snaps.schema["offense_pct"]).alias("offense_pct"),
    )
    pl.concat(
        [
            snaps.with_columns(
                pl.when(kc_rb1_w1_snap)
                .then(pl.lit(45, dtype=snaps.schema["offense_snaps"]))
                .otherwise(pl.col("offense_snaps"))
                .alias("offense_snaps"),
                pl.when(kc_rb1_w1_snap)
                .then(pl.lit(0.75, dtype=snaps.schema["offense_pct"]))
                .otherwise(pl.col("offense_pct"))
                .alias("offense_pct"),
                pl.when(kc_rb1_w3_snap)
                .then(pl.lit("KCRB2P"))
                .otherwise(pl.col("pfr_player_id"))
                .alias("pfr_player_id"),
                pl.when(kc_rb1_w3_snap).then(pl.lit("KCRB2P")).otherwise(pl.col("player")).alias("player"),
            ),
            kc_rb2_w1_snap,
        ]
    ).write_parquet(snaps_path)

    injuries = pl.read_parquet(injuries_path)
    kc_rb1_w3_out = injuries.filter((pl.col("week") == 2) & (pl.col("gsis_id") == "00-KCRB1")).with_columns(
        pl.lit(3, dtype=injuries.schema["week"]).alias("week"),
        pl.lit(datetime(2025, 9, 19, 19, 30, tzinfo=UTC)).alias("date_modified"),
    )
    pl.concat([injuries, kc_rb1_w3_out]).write_parquet(injuries_path)

    pbp_path = multiweek_lake.clean_file_path("pbp", "play_by_play_2025.parquet")
    pl.read_parquet(pbp_path).with_columns(
        pl.when((pl.col("game_id") == "2025_03_KC_BUF") & (pl.col("rusher_player_id") == "00-KCRB1"))
        .then(pl.lit("00-KCRB2"))
        .otherwise(pl.col("rusher_player_id"))
        .alias("rusher_player_id")
    ).write_parquet(pbp_path)
    pl.read_parquet(team_path).write_parquet(team_path)

    _, player_features = _rebuild_multiweek(multiweek_lake)
    by_key = {
        (row["game_id"], row["gsis_id"]): row
        for row in player_features.filter(pl.col("team") == "KC").iter_rows(named=True)
    }

    rb1_w2 = by_key[("2025_02_BUF_KC", "00-KCRB1")]
    rb2_w2 = by_key[("2025_02_BUF_KC", "00-KCRB2")]
    wr1_w2 = by_key[("2025_02_BUF_KC", "00-KCWR1")]
    assert (rb1_w2["position_order_rank"], rb1_w2["is_listed_starter"]) == (1, True)
    assert (
        rb1_w2["available_position_order_rank"],
        rb1_w2["is_available_listed_starter"],
        rb1_w2["is_newly_promoted_starter"],
    ) == (2, False, False)
    assert (rb2_w2["position_order_rank"], rb2_w2["is_listed_starter"]) == (2, False)
    assert (
        rb2_w2["available_position_order_rank"],
        rb2_w2["is_available_listed_starter"],
        rb2_w2["is_newly_promoted_starter"],
    ) == (1, True, True)
    assert rb1_w2["renormalized_vacated_carry_share_gain"] == 0.0
    assert rb2_w2["renormalized_vacated_carry_share_gain"] == pytest.approx(18.0 / 24.0)
    assert wr1_w2["renormalized_vacated_carry_share_gain"] == 0.0

    rb2_w3 = by_key[("2025_03_KC_BUF", "00-KCRB2")]
    assert (rb2_w3["is_available_listed_starter"], rb2_w3["is_newly_promoted_starter"]) == (True, False)

    rb1_w4 = by_key[("2025_04_KC_MIA", "00-KCRB1")]
    rb2_w4 = by_key[("2025_04_KC_MIA", "00-KCRB2")]
    wr1_w4 = by_key[("2025_04_KC_MIA", "00-KCWR1")]
    assert rb1_w4["consecutive_team_games_missed"] == 2
    assert (
        rb1_w4["available_position_order_rank"],
        rb1_w4["is_available_listed_starter"],
        rb1_w4["is_newly_promoted_starter"],
    ) == (1, True, False)
    assert rb1_w4["same_position_returning_carry_share"] == 0.0
    assert rb2_w4["same_position_returning_carry_share"] == pytest.approx(18.0 / 24.0)
    assert rb2_w4["same_position_returning_snap_share"] == pytest.approx(0.75)
    assert rb2_w4["same_position_returning_target_share"] == pytest.approx(5.0 / 30.0)
    assert (
        wr1_w4["same_position_returning_carry_share"],
        wr1_w4["same_position_returning_snap_share"],
        wr1_w4["same_position_returning_target_share"],
    ) == (0.0, 0.0, 0.0)


@pytest.mark.slow
def test_neutral_tempo_ftn_pfr_endzone_adot_weight_and_outlier_bounds(multiweek_lake: LakeStore):
    players_path = multiweek_lake.clean_file_path("players", "players.parquet")
    players_df = pl.read_parquet(players_path)
    players_df = pl.concat(
        [
            players_df.with_columns(
                pl.when(pl.col("gsis_id") == "00-KCTE1")
                .then(pl.lit(255, dtype=pl.Int32))
                .when(pl.col("gsis_id") == "00-KCWR2")
                .then(pl.lit(0, dtype=pl.Int32))
                .otherwise(pl.lit(205, dtype=pl.Int32))
                .alias("weight")
            ),
            pl.DataFrame(
                [
                    (
                        "00-BUFLB1",
                        "BUF LB1",
                        "LB",
                        "BUF",
                        "BUF",
                        "BUFLB1P",
                        "8991",
                        2021,
                        2025,
                        "1999-04-15",
                        2,
                        45,
                        240,
                    ),
                    ("00-BUFS1", "BUF S1", "DB", "BUF", "BUF", "BUFS1P", "8992", 2021, 2025, "1999-04-15", 2, 45, 208),
                    (
                        "00-BUFCB1",
                        "BUF CB1",
                        "DB",
                        "BUF",
                        "BUF",
                        "BUFCB1P",
                        "8993",
                        2021,
                        2025,
                        "1999-04-15",
                        2,
                        45,
                        192,
                    ),
                ],
                schema=players_df.schema | {"weight": pl.Int32},
                orient="row",
            ),
        ]
    )
    players_df.write_parquet(players_path)

    rosters_path = multiweek_lake.clean_file_path("weekly_rosters", "roster_weekly_2025.parquet")
    rosters_df = pl.read_parquet(rosters_path)
    def_roster_rows = pl.DataFrame(
        [
            (
                2025,
                1,
                "REG",
                "BUF",
                "00-BUFLB1",
                "8991",
                "BUF LB1",
                "BUFLB1P",
                "LB",
                "ILB",
                "ACT",
                "A01",
                50,
                "SB1",
                "YB1",
            ),
            (2025, 1, "REG", "BUF", "00-BUFS1", "8992", "BUF S1", "BUFS1P", "DB", "FS", "ACT", "A01", 21, "SB2", "YB2"),
            (
                2025,
                1,
                "REG",
                "BUF",
                "00-BUFCB1",
                "8993",
                "BUF CB1",
                "BUFCB1P",
                "DB",
                "CB",
                "ACT",
                "A01",
                27,
                "SB3",
                "YB3",
            ),
        ],
        schema=rosters_df.schema,
        orient="row",
    )
    pl.concat([rosters_df, def_roster_rows]).write_parquet(rosters_path)

    snaps_path = multiweek_lake.clean_file_path("snap_counts", "snap_counts_2025.parquet")
    snaps_df = pl.read_parquet(snaps_path)
    def_snap_rows = pl.DataFrame(
        [
            ("2025_01_KC_BUF", 2025, "BUF", "KC", "BUFLB1P", "LB", 0, 0.0, "BUFLB1P", 60, 1.0, 0, 0.0),
            ("2025_01_KC_BUF", 2025, "BUF", "KC", "BUFS1P", "FS", 0, 0.0, "BUFS1P", 60, 1.0, 0, 0.0),
            ("2025_01_KC_BUF", 2025, "BUF", "KC", "BUFCB1P", "CB", 0, 0.0, "BUFCB1P", 60, 1.0, 0, 0.0),
        ],
        schema=snaps_df.schema,
        orient="row",
    )
    pl.concat([snaps_df, def_snap_rows]).write_parquet(snaps_path)

    pfr_def_path = multiweek_lake.clean_file_path("pfr_week_def", "advstats_week_def_2025.parquet")
    pfr_def_df = pl.read_parquet(pfr_def_path)
    buf_def_rows = pl.DataFrame(
        {
            "game_id": ["2025_01_KC_BUF"] * 3,
            "pfr_player_id": ["BUFLB1P", "BUFS1P", "BUFCB1P"],
            "season": [2025] * 3,
            "week": [1] * 3,
            "team": ["BUF"] * 3,
            "opponent": ["KC"] * 3,
            **{
                col: [0.0, 0.0, 0.0]
                for col in pfr_def_df.columns
                if col not in ("game_id", "pfr_player_id", "season", "week", "team", "opponent")
            },
        }
    ).with_columns(
        pl.Series("def_yards_allowed", [40.0, 35.0, 90.0]),
        pl.Series("def_pressures", [2.0, 1.0, 0.0]),
    )
    pl.concat([pfr_def_df, buf_def_rows], how="diagonal_relaxed").write_parquet(pfr_def_path)

    pfr_pass_path = multiweek_lake.clean_file_path("pfr_week_pass", "advstats_week_pass_2025.parquet")
    pl.read_parquet(pfr_pass_path).with_columns(pl.lit(1.0).alias("times_pressured")).write_parquet(pfr_pass_path)

    pbp_path = multiweek_lake.clean_file_path("pbp", "play_by_play_2025.parquet")
    pbp_df = pl.read_parquet(pbp_path)
    extra_w1_plays = (
        pbp_df.filter(pl.col("game_id") == "2025_01_KC_BUF")
        .head(4)
        .with_columns(
            pl.Series("play_id", [10.0, 11.0, 12.0, 13.0]),
            pl.Series("order_sequence", [10.0, 11.0, 12.0, 13.0]),
            pl.Series("posteam", ["KC", "KC", "KC", "KC"]),
            pl.Series("defteam", ["BUF", "BUF", "BUF", "BUF"]),
            pl.Series("play_type", ["pass", "pass", "pass", "run"]),
            pl.Series("pass_attempt", [1, 1, 1, 0], dtype=pbp_df.schema["pass_attempt"]),
            pl.Series("rush_attempt", [0, 0, 0, 1], dtype=pbp_df.schema["rush_attempt"]),
            pl.Series("qb_dropback", [1.0, 1.0, 1.0, 0.0]),
            pl.Series("pass", [1.0, 1.0, 1.0, 0.0]),
            pl.Series("sack", [0.0, 0.0, 0.0, 0.0]),
            pl.Series("interception", [0, 0, 0, 0], dtype=pbp_df.schema["interception"]),
            pl.Series("pass_touchdown", [0, 0, 0, 0], dtype=pbp_df.schema["pass_touchdown"]),
            pl.Series("rush_touchdown", [0, 0, 0, 0], dtype=pbp_df.schema["rush_touchdown"]),
            pl.Series("touchdown", [0, 0, 0, 0], dtype=pbp_df.schema["touchdown"]),
            pl.Series("passing_yards", [0.0, 0.0, 0.0, 0.0]),
            pl.Series("rushing_yards", [0.0, 0.0, 0.0, 0.0]),
            pl.Series("passer_player_id", ["00-KCQB1", "00-KCQB1", "00-KCQB1", None]),
            pl.Series("passer_id", ["00-KCQB1", "00-KCQB1", "00-KCQB1", None]),
            pl.Series("rusher_player_id", [None, None, None, "00-KCQB1"]),
            pl.Series("receiver_player_id", ["00-KCWR1", "00-KCWR1", "00-KCTE1", None]),
            pl.Series("yardline_100", [15.0, 30.0, 40.0, 1.0]),
            pl.Series("qtr", [2, 2, 2, 2], dtype=pbp_df.schema["qtr"]),
            pl.Series("wp", [0.5, 0.5, 0.5, 0.5]),
        )
    )
    pbp_aug = pl.concat([pbp_df, extra_w1_plays]).with_columns(
        pl.lit(1.0).alias("fixed_drive"),
        pl.when((pl.col("game_id") == "2025_01_KC_BUF") & (pl.col("play_id") == 3.0))
        .then(pl.lit(2400.0))
        .when((pl.col("game_id") == "2025_01_KC_BUF") & (pl.col("play_id") == 10.0))
        .then(pl.lit(2370.0))
        .when((pl.col("game_id") == "2025_01_KC_BUF") & (pl.col("play_id") == 11.0))
        .then(pl.lit(2346.0))
        .when((pl.col("game_id") == "2025_01_KC_BUF") & (pl.col("play_id") == 12.0))
        .then(pl.lit(2320.0))
        .when((pl.col("game_id") == "2025_01_KC_BUF") & (pl.col("play_id") == 13.0))
        .then(pl.lit(2290.0))
        .when((pl.col("game_id") == "2025_01_KC_BUF") & (pl.col("play_id") == 1.0))
        .then(pl.lit(3500.0))
        .when((pl.col("game_id") == "2025_01_KC_BUF") & (pl.col("play_id") == 2.0))
        .then(pl.lit(2600.0))
        .otherwise(pl.lit(3000.0) - pl.col("play_id") * 25.0)
        .alias("game_seconds_remaining"),
        pl.when((pl.col("game_id") == "2025_01_KC_BUF") & (pl.col("play_id").is_in([10.0, 12.0])))
        .then(pl.lit(1.0))
        .otherwise(pl.lit(0.0))
        .alias("qb_hit"),
        pl.when((pl.col("game_id") == "2025_01_KC_BUF") & (pl.col("play_id") == 10.0))
        .then(pl.lit(18.0))
        .when((pl.col("game_id") == "2025_01_KC_BUF") & (pl.col("play_id") == 11.0))
        .then(pl.lit(6.0))
        .when((pl.col("game_id") == "2025_01_KC_BUF") & (pl.col("play_id") == 12.0))
        .then(pl.lit(-2.0))
        .otherwise(pl.lit(None, dtype=pl.Float64))
        .alias("air_yards"),
    )
    pbp_aug.write_parquet(pbp_path)

    ftn_overrides = {
        ("2025_01_KC_BUF", 10): ("1", 6, 1, 5, False, True, False),
        ("2025_01_KC_BUF", 11): ("DES", 8, 0, 4, True, False, False),
        ("2025_01_KC_BUF", 12): ("CHK", 15, 63, 14, False, False, False),
        ("2025_01_KC_BUF", 13): (None, 0, 0, 4, False, False, True),
    }
    ftn_rows = []
    for play in pbp_aug.iter_rows(named=True):
        key = (play["game_id"], int(play["play_id"]))
        is_pass = play["play_type"] == "pass"
        read_thrown, box, blitz, rushers, is_screen, is_intw, is_sneak = ftn_overrides.get(
            key, ("2" if is_pass else None, 7, 0, 4, False, False, False)
        )
        ftn_rows.append(
            (
                play["game_id"],
                "M",
                "S" if is_pass else "U",
                read_thrown,
                int(play["play_id"]),
                int(play["season"]),
                int(play["week"]),
                1,
                box,
                blitz,
                rushers,
                False,
                False,
                False,
                is_screen,
                False,
                False,
                False,
                is_intw,
                False,
                is_pass,
                False,
                False,
                False,
                is_sneak,
                False,
            )
        )
    write_clean(
        multiweek_lake,
        "ftn_charting",
        "ftn_charting_2025.parquet",
        pl.DataFrame(ftn_rows, schema=fake_league.FTN_SCHEMA, orient="row"),
    )

    team_features, player_features = _rebuild_multiweek(multiweek_lake)
    t_by_key = {(r["game_id"], r["team"]): r for r in team_features.iter_rows(named=True)}
    p_by_key = {(r["game_id"], r["gsis_id"]): r for r in player_features.iter_rows(named=True)}

    kc_w1 = t_by_key[("2025_01_KC_BUF", "KC")]
    assert kc_w1["off_neutral_seconds_per_play_l8"] is None
    assert kc_w1["off_qb_hit_rate_l8"] is None
    assert kc_w1["def_ftn_blitz_rate_l8"] is None
    assert kc_w1["def_pfr_linebacker_safety_yards_allowed_l8"] is None

    kc_w2 = t_by_key[("2025_02_BUF_KC", "KC")]
    buf_w2 = t_by_key[("2025_02_BUF_KC", "BUF")]
    assert kc_w2["off_neutral_seconds_per_play_l8"] == pytest.approx((30.0 + 24.0 + 26.0 + 30.0) / 4.0)
    assert kc_w2["off_qb_hit_rate_l8"] == pytest.approx(2.0 / 4.0)
    assert buf_w2["opponent_off_qb_hit_rate_l8"] == pytest.approx(2.0 / 4.0)
    assert buf_w2["opponent_off_plays_per_game_l8"] == pytest.approx(kc_w2["off_plays_per_game_l8"])
    assert buf_w2["def_ftn_blitz_rate_l8"] == pytest.approx(1.0 / 3.0)
    assert buf_w2["def_ftn_box_defenders_l8"] == pytest.approx((7.0 + 7.0 + 6.0 + 8.0) / 4.0)
    assert buf_w2["def_pfr_linebacker_safety_yards_allowed_l8"] == pytest.approx(75.0)
    assert buf_w2["def_pfr_pressure_rate_l8"] == pytest.approx(1.0 / 4.0)
    assert buf_w2["def_pass_rate_over_expected_faced_l8"] == pytest.approx(kc_w2["off_pass_rate_over_expected_l8"])

    wr1_w2 = p_by_key[("2025_02_BUF_KC", "00-KCWR1")]
    wr2_w2 = p_by_key[("2025_02_BUF_KC", "00-KCWR2")]
    te1_w2 = p_by_key[("2025_02_BUF_KC", "00-KCTE1")]
    qb1_w2 = p_by_key[("2025_02_BUF_KC", "00-KCQB1")]
    assert (te1_w2["player_weight_pounds"], wr2_w2["player_weight_pounds"]) == (255, None)
    assert wr1_w2["endzone_target_share_l8"] == pytest.approx(1.0)
    assert wr1_w2["average_depth_of_target_l8"] == pytest.approx((18.0 + 6.0) / 2.0)
    assert te1_w2["average_depth_of_target_l8"] == pytest.approx(-2.0)
    assert wr1_w2["ftn_first_read_target_share_l8"] == pytest.approx(1.0)
    assert wr1_w2["ftn_screen_target_rate_l8"] == pytest.approx(0.5)
    assert te1_w2["ftn_checkdown_target_rate_l8"] == pytest.approx(1.0)
    assert qb1_w2["ftn_qb_interception_worthy_rate_l8"] == pytest.approx(1.0 / 3.0)
    assert qb1_w2["ftn_qb_sneaks_per_game_l8"] == pytest.approx(1.0)
    assert wr1_w2["team_off_pass_rate_over_expected_l8"] == pytest.approx(kc_w2["off_pass_rate_over_expected_l8"])
    assert wr1_w2["team_off_goalline_plays_per_game_l8"] == pytest.approx(kc_w2["off_goalline_plays_per_game_l8"])
    assert wr1_w2["team_off_neutral_seconds_per_play_l8"] == pytest.approx(kc_w2["off_neutral_seconds_per_play_l8"])
    assert wr1_w2["opponent_def_pass_rate_over_expected_faced_l8"] == pytest.approx(
        buf_w2["def_pass_rate_over_expected_faced_l8"]
    )
    assert wr1_w2["opponent_def_pfr_linebacker_safety_yards_allowed_l8"] == pytest.approx(75.0)
    assert wr1_w2["opponent_def_ftn_blitz_rate_l8"] == pytest.approx(1.0 / 3.0)
    assert wr1_w2["opponent_def_ftn_box_defenders_l8"] == pytest.approx(7.0)
    assert wr1_w2["opponent_def_pfr_pressure_rate_l8"] == pytest.approx(0.25)

    w2_snap_before = player_features.filter(pl.col("game_id") == "2025_02_BUF_KC").drop(
        [c for c in player_features.columns if c.startswith("realized_") or c in ("is_played", "in_player_game")]
    )
    pl.read_parquet(pbp_path).with_columns(
        pl.when(pl.col("game_id") == "2025_02_BUF_KC").then(pl.lit(1.0)).otherwise(pl.col("qb_hit")).alias("qb_hit")
    ).write_parquet(pbp_path)
    _, player_features_after = _rebuild_multiweek(multiweek_lake)
    w2_snap_after = player_features_after.filter(pl.col("game_id") == "2025_02_BUF_KC").drop(
        [c for c in player_features_after.columns if c.startswith("realized_") or c in ("is_played", "in_player_game")]
    )
    assert w2_snap_after.equals(w2_snap_before)


@pytest.mark.slow
def test_ftn_and_pfr_features_are_null_before_onset_and_never_read_pbp_participation(league_build: LeagueBuild):
    team_features = read_features(league_build.lake, "team_game_features")
    player_features = read_features(league_build.lake, "player_game_features")

    team_2016 = team_features.filter(pl.col("season") == 2016)
    player_2016 = player_features.filter(pl.col("season") == 2016)
    for col in (
        "def_ftn_blitz_rate_l8",
        "def_ftn_box_defenders_l8",
        "def_pfr_linebacker_safety_yards_allowed_l8",
        "def_pfr_pressure_rate_l8",
    ):
        assert team_2016[col].null_count() == team_2016.height
    for col in (
        "ftn_first_read_target_share_l8",
        "ftn_checkdown_target_rate_l8",
        "ftn_screen_target_rate_l8",
        "ftn_qb_interception_worthy_rate_l8",
        "ftn_qb_sneaks_per_game_l8",
        "opponent_def_ftn_blitz_rate_l8",
        "opponent_def_ftn_box_defenders_l8",
        "opponent_def_pfr_linebacker_safety_yards_allowed_l8",
        "opponent_def_pfr_pressure_rate_l8",
    ):
        assert player_2016[col].null_count() == player_2016.height

    team_2025_w2 = team_features.filter((pl.col("season") == 2025) & (pl.col("week") >= 2))
    player_2025_w2 = player_features.filter((pl.col("season") == 2025) & (pl.col("week") >= 2))
    assert team_2025_w2["def_ftn_blitz_rate_l8"].is_not_null().all()
    assert team_2025_w2["def_ftn_box_defenders_l8"].is_not_null().all()
    assert player_2025_w2["ftn_first_read_target_share_l8"].is_not_null().any()
    assert player_2025_w2["ftn_qb_sneaks_per_game_l8"].is_not_null().any()

    builder_source = (Path(__file__).parents[1] / "nfl_lake" / "gold" / "features" / "builder.py").read_text(
        encoding="utf-8"
    )
    builder_tokens = set(re.findall(r"[A-Za-z_][A-Za-z0-9_]*", builder_source))
    forbidden_2026_cols = set(
        words(
            "pbp_participation offense_personnel defense_personnel offense_formation defenders_in_box "
            "offense_players defense_players number_of_pass_rushers time_to_throw ngs_air_yards "
            "was_pressure defense_man_zone_type defense_coverage_type play_clock injury_report_modified_utc"
        )
    )
    assert builder_tokens.isdisjoint(forbidden_2026_cols)


@pytest.mark.slow
def test_vegas_or_ffopportunity_columns_fail_validation(league_build: LeagueBuild, tmp_path: Path):
    lake = _lake_with_the_league_core(league_build, tmp_path)
    team_spec, player_spec = FEATURE_TABLE_SPECS

    def build_team_with_vegas(connection, core_dir: Path, staged_dir: Path) -> int:
        row_count = team_spec.build(connection, core_dir, staged_dir)
        team_path = staged_dir / "team_game_features.parquet"
        pl.read_parquet(team_path).with_columns(pl.lit(47.5).alias("total_line")).write_parquet(team_path)
        return row_count

    def build_player_with_ffopp(connection, core_dir: Path, staged_dir: Path) -> int:
        row_count = player_spec.build(connection, core_dir, staged_dir)
        player_path = staged_dir / "player_game_features.parquet"
        pl.read_parquet(player_path).with_columns(pl.lit(12.0).alias("expected_total_fantasy_points_l8")).write_parquet(
            player_path
        )
        return row_count

    with pytest.raises(FeaturesBuildFailed) as failure:
        build_feature_tables(
            lake,
            table_specs=(
                replace(team_spec, build=build_team_with_vegas),
                replace(player_spec, build=build_player_with_ffopp),
            ),
        )
    errors = {outcome.name: outcome for outcome in failure.value.report.errors}
    assert "features_no_vegas_or_ffopportunity_columns" in errors
    rows = [
        dict(zip(errors["features_no_vegas_or_ffopportunity_columns"].columns, row, strict=True))
        for row in errors["features_no_vegas_or_ffopportunity_columns"].sample_rows
    ]
    assert {r["forbidden_column"] for r in rows} == {
        "team_game_features.total_line",
        "player_game_features.expected_total_fantasy_points_l8",
    }


@pytest.mark.slow
def test_weather_intake_trajectory_anatomy_starter_outs_and_qb_gap(multiweek_lake: LakeStore):
    rosters_path = multiweek_lake.clean_file_path("weekly_rosters", "roster_weekly_2025.parquet")
    pl.read_parquet(rosters_path).with_columns(
        pl.when((pl.col("week") == 4) & (pl.col("team") == "KC") & (pl.col("gsis_id") == "00-KCRB2"))
        .then(pl.lit("R48"))
        .when((pl.col("week") == 4) & (pl.col("team") == "MIA") & (pl.col("gsis_id") == "00-MIAWR2"))
        .then(pl.lit("R01"))
        .otherwise(pl.col("status_description_abbr"))
        .alias("status_description_abbr")
    ).write_parquet(rosters_path)

    dc_path = multiweek_lake.clean_file_path("depth_charts_snapshot", "depth_charts_2025.parquet")
    dc_existing = pl.read_parquet(dc_path)
    dc_extra = pl.DataFrame(
        [
            (
                "2025-09-26T14:00:00Z",
                "KC",
                "00-KCOL1",
                "9KC1",
                "KC OL1",
                "O",
                "Offense",
                "70",
                "Left Tackle",
                "OL",
                70,
                1,
            ),
            (
                "2025-09-26T14:00:00Z",
                "MIA",
                "00-MIAEDGE1",
                "9MI1",
                "MIA EDGE1",
                "D",
                "Defense",
                "90",
                "Edge",
                "EDGE",
                90,
                1,
            ),
            (
                "2025-09-26T14:00:00Z",
                "MIA",
                "00-MIACB1",
                "9MI2",
                "MIA CB1",
                "D",
                "Defense",
                "21",
                "Cornerback",
                "CB",
                21,
                1,
            ),
        ],
        schema=dc_existing.schema,
        orient="row",
    )
    pl.concat([dc_existing, dc_extra]).write_parquet(dc_path)

    inj_path = multiweek_lake.clean_file_path("injuries", "injuries_2025.parquet")
    inj_existing = pl.read_parquet(inj_path)
    inj_extra = pl.DataFrame(
        {
            "season": [2025, 2025, 2025],
            "week": [4, 4, 4],
            "game_type": ["REG", "REG", "REG"],
            "team": ["KC", "MIA", "MIA"],
            "gsis_id": ["00-KCOL1", "00-MIAEDGE1", "00-MIACB1"],
            "position": ["OL", "DE", "CB"],
            "report_primary_injury": ["Knee", "Hamstring", "Ankle"],
            "report_secondary_injury": [None, None, None],
            "report_status": ["Out", "Doubtful", "Out"],
            "practice_primary_injury": ["Knee", "Hamstring", "Ankle"],
            "practice_secondary_injury": [None, None, None],
            "practice_status": ["Did Not Participate In Practice"] * 3,
            "date_modified": [datetime(2025, 9, 26, 19, 30, tzinfo=UTC)] * 3,
        },
        schema=inj_existing.schema,
    )
    pl.concat([inj_existing, inj_extra]).write_parquet(inj_path)

    assert build_silver_nfl_tables(multiweek_lake).published

    pwa_path = multiweek_lake.core_dir / "player_week_availability.parquet"
    pl.read_parquet(pwa_path).with_columns(
        pl.when((pl.col("week") == 4) & (pl.col("gsis_id") == "00-KCWR2"))
        .then(pl.lit("INACTIVE"))
        .when((pl.col("week") == 4) & (pl.col("gsis_id") == "00-KCTE1"))
        .then(pl.lit("INACTIVE"))
        .otherwise(pl.lit(None, dtype=pl.String))
        .alias("gameday_status"),
        pl.when((pl.col("week") == 4) & (pl.col("gsis_id") == "00-KCWR2"))
        .then(pl.lit(datetime(2025, 9, 28, 16, 0, tzinfo=UTC)))
        .when((pl.col("week") == 4) & (pl.col("gsis_id") == "00-KCTE1"))
        .then(pl.lit(datetime(2025, 9, 28, 16, 0, tzinfo=UTC)))
        .otherwise(pl.lit(None, dtype=pl.Datetime("us", "UTC")))
        .alias("gameday_status_published_utc"),
        pl.when((pl.col("week") == 4) & (pl.col("gsis_id") == "00-KCWR2"))
        .then(pl.lit(datetime(2025, 9, 28, 16, 0, tzinfo=UTC)))
        .when((pl.col("week") == 4) & (pl.col("gsis_id") == "00-KCTE1"))
        .then(pl.lit(datetime(2025, 9, 28, 18, 0, tzinfo=UTC)))
        .otherwise(pl.lit(None, dtype=pl.Datetime("us", "UTC")))
        .alias("gameday_status_captured_utc"),
    ).write_parquet(pwa_path)
    core_state = multiweek_lake.load_layer_state("core")
    pwa_rec = core_state.tables["player_week_availability"]
    multiweek_lake.save_layer_state(
        "core",
        core_state.model_copy(
            update={
                "tables": {
                    **core_state.tables,
                    "player_week_availability": pwa_rec.model_copy(
                        update={"files": {multiweek_lake.relative_posix_path(pwa_path): compute_file_sha256(pwa_path)}}
                    ),
                }
            }
        ),
    )

    weather_dir = multiweek_lake.bronze_dir / "weather" / "season=2025" / "week=4"
    weather_dir.mkdir(parents=True, exist_ok=True)
    (weather_dir / "MIA_20250928T150000Z.json").write_text(
        json.dumps(
            {
                "captured_at_utc": "2025-09-28T15:00:00Z",
                "team": "MIA",
                "season": 2025,
                "week": 4,
                "properties": {
                    "periods": [
                        {
                            "startTime": "2025-09-28T16:00:00Z",
                            "endTime": "2025-09-28T18:00:00Z",
                            "temperature": 84,
                            "temperatureUnit": "F",
                            "windSpeed": "14 to 18 mph",
                            "windGust": "25 mph",
                            "probabilityOfPrecipitation": {"value": 60},
                        }
                    ]
                },
            }
        ),
        encoding="utf-8",
    )
    (weather_dir / "MIA_20250928T180000Z.json").write_text(
        json.dumps(
            {
                "captured_at_utc": "2025-09-28T18:00:00Z",
                "team": "MIA",
                "season": 2025,
                "week": 4,
                "properties": {
                    "periods": [
                        {
                            "startTime": "2025-09-28T16:00:00Z",
                            "endTime": "2025-09-28T18:00:00Z",
                            "temperature": 30,
                            "temperatureUnit": "F",
                            "windSpeed": "5 mph",
                            "probabilityOfPrecipitation": {"value": 0},
                        }
                    ]
                },
            }
        ),
        encoding="utf-8",
    )

    multiweek_lake.silver_dfs_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {
            "game_id": ["2025_02_BUF_KC", "2025_02_BUF_KC", "2025_02_BUF_KC", "2025_02_MIA_NYJ"],
            "minutes_from_start": [-30, 0, 15, 0],
            "reading_kind": ["pre_kickoff", "at_kickoff", "in_game", "at_kickoff"],
            "recorded_at_utc": [
                datetime(2025, 9, 14, 16, 30, tzinfo=UTC),
                datetime(2025, 9, 14, 17, 0, tzinfo=UTC),
                datetime(2025, 9, 14, 17, 15, tzinfo=UTC),
                datetime(2025, 9, 14, 17, 0, tzinfo=UTC),
            ],
            "temperature": [55.0, 91.0, 99.0, 91.0],
            "wind_speed": [12.0, 2.0, 1.0, 2.0],
            "wind_gust": [19.0, 3.0, 2.0, 3.0],
            "precipitation_probability": [0.25, 0.0, 0.0, 0.0],
            "is_dome": [False, False, False, False],
        }
    ).write_parquet(multiweek_lake.silver_dfs_dir / "dfs_weather.parquet")

    traj_dir = multiweek_lake.bronze_dir / "intake" / "injury_trajectory" / "season=2025" / "week=4"
    traj_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {
            "season": [2025, 2025, 2025, 2025],
            "week": [4, 4, 4, 4],
            "team": ["KC", "KC", "KC", "KC"],
            "gsis_id": ["00-KCWR1", "00-KCWR1", "00-KCWR1", "00-KCRB2"],
            "day_of_week": ["wednesday", "thursday", "friday", "friday"],
            "practice_status": [
                "Did Not Participate In Practice",
                "Limited Participation in Practice",
                "Full Participation in Practice",
                None,
            ],
            "report_status": [None, None, "Questionable", None],
            "status_description_abbr": [None, None, None, "R48"],
            "captured_at_utc": [
                datetime(2025, 9, 24, 20, 0, tzinfo=UTC),
                datetime(2025, 9, 25, 20, 0, tzinfo=UTC),
                datetime(2025, 9, 26, 20, 0, tzinfo=UTC),
                datetime(2025, 9, 26, 20, 0, tzinfo=UTC),
            ],
        }
    ).write_parquet(traj_dir / "snapshot_20250926T200000Z.parquet")
    pl.DataFrame(
        {
            "season": [2025],
            "week": [4],
            "team": ["KC"],
            "gsis_id": ["00-KCWR1"],
            "day_of_week": ["friday"],
            "practice_status": ["Did Not Participate In Practice"],
            "report_status": ["Out"],
            "captured_at_utc": [datetime(2025, 9, 28, 18, 0, tzinfo=UTC)],
        }
    ).write_parquet(traj_dir / "snapshot_20250928T180000Z.parquet")

    assert build_feature_tables(multiweek_lake).published
    assert layer.layer_needs_rebuild(multiweek_lake, FEATURES_LAYER_SPEC) is None
    assert verify_feature_tables(multiweek_lake) == (2, [])

    team_features = read_features(multiweek_lake, "team_game_features")
    player_features = read_features(multiweek_lake, "player_game_features")

    kc_wk4 = team_features.filter((pl.col("game_id") == "2025_04_KC_MIA") & (pl.col("team") == "KC")).row(0, named=True)
    kc_wk2 = team_features.filter((pl.col("game_id") == "2025_02_BUF_KC") & (pl.col("team") == "KC")).row(0, named=True)
    assert not kc_wk4["is_dome"]
    assert kc_wk4["temperature_fahrenheit"] == pytest.approx(84.0)
    assert kc_wk4["wind_speed_mph"] == pytest.approx(16.0)
    assert kc_wk4["wind_gust_mph"] == pytest.approx(25.0)
    assert kc_wk4["precipitation_probability"] == pytest.approx(0.6)
    nyj_wk2 = team_features.filter((pl.col("game_id") == "2025_02_MIA_NYJ") & (pl.col("team") == "NYJ")).row(
        0, named=True
    )
    assert kc_wk2["temperature_fahrenheit"] == pytest.approx(55.0)
    assert kc_wk2["wind_speed_mph"] == pytest.approx(12.0)
    assert kc_wk2["wind_gust_mph"] == pytest.approx(19.0)
    assert kc_wk2["precipitation_probability"] == pytest.approx(0.25)
    assert nyj_wk2["temperature_fahrenheit"] == pytest.approx(91.0)
    assert nyj_wk2["wind_speed_mph"] == pytest.approx(2.0)
    assert kc_wk4["ol_starters_out_or_doubtful_count"] == 1
    assert kc_wk4["opponent_edge_or_dl_starters_out_count"] == 1
    assert kc_wk4["opponent_cb_starters_out_count"] == 1
    assert kc_wk4["projected_qb_rush_yards_per_game_l8"] == pytest.approx(10.0)
    assert kc_wk4["team_regular_qb_pass_epa_per_dropback_l16"] is not None
    assert kc_wk4["team_projected_qb_epa_gap"] == pytest.approx(
        kc_wk4["projected_qb_pass_epa_per_dropback_l8"] - kc_wk4["team_regular_qb_pass_epa_per_dropback_l16"]
    )

    p_wk4 = {
        r["gsis_id"]: r for r in player_features.filter(pl.col("game_id") == "2025_04_KC_MIA").iter_rows(named=True)
    }
    p_wk3 = {
        r["gsis_id"]: r for r in player_features.filter(pl.col("game_id") == "2025_03_KC_BUF").iter_rows(named=True)
    }
    assert p_wk4["00-KCWR1"]["wednesday_practice_status"] == "Did Not Participate In Practice"
    assert p_wk4["00-KCWR1"]["thursday_practice_status"] == "Limited Participation in Practice"
    assert p_wk4["00-KCWR1"]["friday_practice_status"] == "Full Participation in Practice"
    assert p_wk4["00-KCWR1"]["practice_trajectory_score"] == 2
    assert p_wk4["00-KCRB1"]["injury_category"] == "upper_body"
    assert p_wk4["00-KCRB2"]["is_injured_reserve_designated_return"]
    assert "is_injured_reserve" not in player_features.columns
    assert p_wk4["00-KCWR2"]["is_gameday_inactive"]
    assert not p_wk4["00-KCTE1"]["is_gameday_inactive"]
    assert p_wk3["00-KCQB1"]["missed_previous_game_with_injury"]
    assert p_wk3["00-KCQB1"]["games_since_last_injury_absence"] == 1
    assert p_wk3["00-BUFWR1"]["played_on_injury_report_last_week"]
    assert p_wk4["00-KCWR1"]["team_active_offense_candidates"] > 0
    assert p_wk4["00-KCWR1"]["position_active_candidates"] > 0

    (weather_dir / "MIA_20250928T150000Z.json").write_text(
        json.dumps(
            {
                "captured_at_utc": "2025-09-28T15:00:00Z",
                "team": "MIA",
                "season": 2025,
                "week": 4,
                "properties": {"periods": [{"startTime": "2025-09-28T16:00:00Z", "temperature": 77}]},
            }
        ),
        encoding="utf-8",
    )
    assert layer.layer_needs_rebuild(multiweek_lake, FEATURES_LAYER_SPEC) is not None


@pytest.mark.slow
def test_retractable_roof_null_precip_friday_fallback_and_opponent_realized(multiweek_lake: LakeStore):
    sched_path = multiweek_lake.clean_file_path("schedules", "games.parquet")
    sched = pl.read_parquet(sched_path)
    sched.with_columns(
        pl.when(pl.col("home_team") == "KC").then(pl.lit("retractable")).otherwise(pl.col("roof")).alias("roof"),
        pl.when(pl.col("game_id") == "2025_03_KC_BUF")
        .then(pl.col("home_score") + 2)
        .otherwise(pl.col("home_score"))
        .alias("home_score"),
    ).write_parquet(sched_path)

    pbp_path = multiweek_lake.clean_file_path("pbp", "play_by_play_2025.parquet")
    pbp = pl.read_parquet(pbp_path).with_columns(
        pl.lit(1).alias("fixed_drive"),
        pl.when(pl.col("game_id") == "2025_03_KC_BUF").then(pl.lit(1)).otherwise(pl.col("qtr")).alias("qtr"),
        (pl.lit(900.0) - pl.col("play_id") * 25.0).alias("game_seconds_remaining"),
        pl.when(
            (pl.col("game_id") == "2025_03_KC_BUF") & (pl.col("posteam") == "BUF") & (pl.col("play_type") == "pass")
        )
        .then(pl.lit(0.4))
        .otherwise(pl.col("qb_epa"))
        .alias("qb_epa"),
        pl.when(
            (pl.col("game_id") == "2025_03_KC_BUF") & (pl.col("posteam") == "BUF") & (pl.col("play_type") == "pass")
        )
        .then(pl.lit(0.4))
        .otherwise(pl.col("epa"))
        .alias("epa"),
        pl.when((pl.col("game_id") == "2025_03_KC_BUF") & (pl.col("posteam") == "KC"))
        .then(pl.lit(0.25))
        .otherwise(pl.col("xpass"))
        .alias("xpass"),
    )
    write_clean(multiweek_lake, "pbp", "play_by_play_2025.parquet", pbp)

    team_week_path = multiweek_lake.clean_file_path("stats_team_week", "stats_team_week_2025.parquet")
    team_week = pl.read_parquet(team_week_path).with_columns(
        pl.when((pl.col("game_id") == "2025_03_KC_BUF") & (pl.col("team") == "KC"))
        .then(pl.lit(1))
        .otherwise(pl.col("def_fg_blocks"))
        .alias("def_fg_blocks"),
        pl.when((pl.col("game_id") == "2025_03_KC_BUF") & (pl.col("team") == "BUF"))
        .then(pl.lit(1))
        .otherwise(pl.col("def_2pt_made"))
        .alias("def_2pt_made"),
    )
    write_clean(multiweek_lake, "stats_team_week", "stats_team_week_2025.parquet", team_week)

    multiweek_lake.silver_dfs_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {
            "game_id": ["2025_02_BUF_KC", "2025_02_BUF_KC"],
            "minutes_from_start": [-25, -30],
            "reading_kind": ["pre_kickoff", "pre_kickoff"],
            "recorded_at_utc": [
                datetime(2025, 9, 14, 16, 35, tzinfo=UTC),
                datetime(2025, 9, 14, 16, 30, tzinfo=UTC),
            ],
            "temperature": [72.0, 61.0],
            "wind_speed": [0.0, 14.0],
            "wind_gust": [0.0, 21.0],
            "precipitation_probability": [0.0, None],
            "is_dome": [True, False],
        }
    ).write_parquet(multiweek_lake.silver_dfs_dir / "dfs_weather.parquet")

    assert build_silver_nfl_tables(multiweek_lake).published
    team_features, player_features = _rebuild_multiweek(multiweek_lake)

    kc_w2 = team_features.filter((pl.col("game_id") == "2025_02_BUF_KC") & (pl.col("team") == "KC")).row(0, named=True)
    assert not kc_w2["is_dome"]
    assert kc_w2["roof_type"] == "retractable"
    assert kc_w2["temperature_fahrenheit"] == pytest.approx(61.0)
    assert kc_w2["wind_speed_mph"] == pytest.approx(14.0)
    assert kc_w2["precipitation_probability"] > 0.0

    kc_w3 = team_features.filter((pl.col("game_id") == "2025_03_KC_BUF") & (pl.col("team") == "KC")).row(0, named=True)
    buf_w3 = team_features.filter((pl.col("game_id") == "2025_03_KC_BUF") & (pl.col("team") == "BUF")).row(
        0, named=True
    )
    assert kc_w3["opponent_off_points_per_game_l8"] == pytest.approx(buf_w3["off_points_per_game_l8"])
    assert kc_w3["opponent_off_epa_per_play_l8"] == pytest.approx(buf_w3["off_epa_per_play_l8"])
    assert kc_w3["opponent_def_draftkings_dst_points_per_game_l8"] == pytest.approx(
        buf_w3["def_draftkings_dst_points_per_game_l8"]
    )
    assert kc_w3["opponent_def_interceptions_per_game_l8"] == pytest.approx(buf_w3["def_interceptions_per_game_l8"])
    assert kc_w3["realized_team_proe"] == pytest.approx(0.25)
    assert kc_w3["realized_team_seconds_per_play"] is not None
    assert buf_w3["realized_team_pass_epa"] == pytest.approx(0.4)
    assert kc_w3["realized_dst_blocked_kicks"] == 1
    assert buf_w3["realized_dst_two_point_returns"] == 1

    kc_rb1_w4 = player_features.filter((pl.col("game_id") == "2025_04_KC_MIA") & (pl.col("gsis_id") == "00-KCRB1")).row(
        0, named=True
    )
    assert kc_rb1_w4["friday_practice_status"] == "Limited Participation in Practice"


@pytest.mark.slow
def test_cross_season_carryover_and_same_team_flag_in_week_one(league_build: LeagueBuild, tmp_path: Path):
    base_pf = read_features(league_build.lake, "player_game_features")
    w1_any = base_pf.filter((pl.col("season") >= 2016) & (pl.col("week") == 1))
    assert w1_any["is_same_team_as_prior_season"].any()
    assert not w1_any["is_same_team_as_prior_season"].all()
    assert (w1_any["consecutive_team_games_missed"] > 0).any()

    lake = _lake_with_the_league_core(league_build, tmp_path)
    prior_wr = (
        base_pf.filter(
            (pl.col("season") == 2016)
            & (pl.col("week") == 20)
            & (pl.col("classic_position") == "WR")
            & (pl.col("receiving_target_share_l8") > 0.1)
        )
        .sort(["team", "gsis_id"])
        .row(0, named=True)
    )
    pwa_path = lake.core_dir / "player_week_availability.parquet"
    pl.read_parquet(pwa_path).with_columns(
        pl.when((pl.col("season") == 2025) & (pl.col("week") == 1) & (pl.col("gsis_id") == prior_wr["gsis_id"]))
        .then(pl.lit("Out"))
        .otherwise(pl.col("report_status"))
        .alias("report_status")
    ).write_parquet(pwa_path)
    core_state = lake.load_layer_state("core")
    pwa_rec = core_state.tables["player_week_availability"]
    lake.save_layer_state(
        "core",
        core_state.model_copy(
            update={
                "tables": {
                    **core_state.tables,
                    "player_week_availability": pwa_rec.model_copy(
                        update={"files": {lake.relative_posix_path(pwa_path): compute_file_sha256(pwa_path)}}
                    ),
                }
            }
        ),
    )
    assert build_feature_tables(lake).published
    updated_pf = read_features(lake, "player_game_features")
    w1_team = updated_pf.filter(
        (pl.col("season") == 2025)
        & (pl.col("week") == 1)
        & (pl.col("team") == prior_wr["team"])
        & (pl.col("gsis_id") != prior_wr["gsis_id"])
    )
    assert (w1_team["team_vacated_target_share_l4"] > 0).all()


@pytest.mark.slow
def test_dfs_weather_2026_strictly_rejects_at_kickoff_and_prekickoff_at_ko(multiweek_lake: LakeStore) -> None:
    game_path = multiweek_lake.core_dir / "game.parquet"
    game_df = pl.read_parquet(game_path).filter(~pl.col("game_id").is_in(["2025_04_KC_MIA", "2025_19_BUF_KC"]))
    extra_2026_w1 = game_df.filter(pl.col("game_id").is_in(["2025_01_KC_BUF", "2025_02_MIA_NYJ"])).with_columns(
        pl.when(pl.col("game_id") == "2025_01_KC_BUF")
        .then(pl.lit("2026_01_KC_BUF"))
        .otherwise(pl.lit("2026_01_MIA_NYJ"))
        .alias("game_id"),
        pl.lit(2026).cast(game_df.schema["season"]).alias("season"),
        pl.lit(1).cast(game_df.schema["week"]).alias("week"),
        pl.lit(date(2026, 9, 13)).cast(game_df.schema["gameday"]).alias("gameday"),
        pl.lit("13:00").alias("gametime"),
        pl.lit(datetime(2026, 9, 13, 17, 0, tzinfo=UTC)).cast(game_df.schema["kickoff_utc"]).alias("kickoff_utc"),
        pl.lit(None, dtype=game_df.schema["home_score"]).alias("home_score"),
        pl.lit(None, dtype=game_df.schema["away_score"]).alias("away_score"),
        pl.lit(None, dtype=game_df.schema["temp"]).alias("temp"),
        pl.lit(None, dtype=game_df.schema["wind"]).alias("wind"),
    )
    updated_games = pl.concat([game_df, extra_2026_w1])
    updated_games.write_parquet(game_path)

    pwa_path = multiweek_lake.core_dir / "player_week_availability.parquet"
    pwa_df = pl.read_parquet(pwa_path)
    extra_pwa = pwa_df.filter((pl.col("season") == 2025) & (pl.col("week") == 2)).with_columns(
        pl.lit(2026).cast(pwa_df.schema["season"]).alias("season"),
        pl.lit(1).cast(pwa_df.schema["week"]).alias("week"),
    )
    updated_pwa = pl.concat([pwa_df, extra_pwa])
    updated_pwa.write_parquet(pwa_path)

    dc_path = multiweek_lake.core_dir / "game_depth_chart.parquet"
    dc_df = pl.read_parquet(dc_path)
    extra_dc = dc_df.filter(pl.col("game_id").is_in(["2025_02_BUF_KC", "2025_02_MIA_NYJ"])).with_columns(
        pl.when(pl.col("game_id") == "2025_02_BUF_KC")
        .then(pl.lit("2026_01_KC_BUF"))
        .otherwise(pl.lit("2026_01_MIA_NYJ"))
        .alias("game_id"),
        pl.lit(2026).cast(dc_df.schema["season"]).alias("season"),
        pl.lit(1).cast(dc_df.schema["week"]).alias("week"),
    )
    updated_dc = pl.concat([dc_df, extra_dc])
    updated_dc.write_parquet(dc_path)

    core_state = multiweek_lake.load_layer_state("core")
    assert core_state is not None
    multiweek_lake.save_layer_state(
        "core",
        core_state.model_copy(
            update={
                "tables": {
                    **core_state.tables,
                    "game": core_state.tables["game"].model_copy(
                        update={
                            "rows": updated_games.height,
                            "files": {multiweek_lake.relative_posix_path(game_path): compute_file_sha256(game_path)},
                        }
                    ),
                    "player_week_availability": core_state.tables["player_week_availability"].model_copy(
                        update={
                            "rows": updated_pwa.height,
                            "files": {multiweek_lake.relative_posix_path(pwa_path): compute_file_sha256(pwa_path)},
                        }
                    ),
                    "game_depth_chart": core_state.tables["game_depth_chart"].model_copy(
                        update={
                            "rows": updated_dc.height,
                            "files": {multiweek_lake.relative_posix_path(dc_path): compute_file_sha256(dc_path)},
                        }
                    ),
                }
            }
        ),
    )

    multiweek_lake.silver_dfs_dir.mkdir(parents=True, exist_ok=True)
    dfs_weather_path = multiweek_lake.silver_dfs_dir / "dfs_weather.parquet"
    pl.DataFrame(
        {
            "game_id": ["2025_02_MIA_NYJ", "2025_03_KC_BUF", "2026_01_KC_BUF", "2026_01_MIA_NYJ"],
            "minutes_from_start": [0, 0, 0, -30],
            "reading_kind": ["at_kickoff", "at_kickoff", "at_kickoff", "pre_kickoff"],
            "recorded_at_utc": [
                datetime(2025, 9, 14, 17, 0, tzinfo=UTC),
                datetime(2025, 9, 21, 17, 15, tzinfo=UTC),
                datetime(2026, 9, 13, 17, 0, tzinfo=UTC),
                datetime(2026, 9, 13, 17, 0, tzinfo=UTC),
            ],
            "temperature": [91.0, 92.0, 93.0, 94.0],
            "wind_speed": [2.0, 3.0, 4.0, 5.0],
            "wind_gust": [3.0, 4.0, 5.0, 6.0],
            "precipitation_probability": [0.0, 0.0, 0.0, 0.0],
            "is_dome": [False, False, False, False],
        }
    ).write_parquet(dfs_weather_path)

    assert build_feature_tables(multiweek_lake).published
    team_features = read_features(multiweek_lake, "team_game_features")
    by_gt = {(r["game_id"], r["team"]): r for r in team_features.iter_rows(named=True)}

    assert by_gt[("2025_02_MIA_NYJ", "NYJ")]["temperature_fahrenheit"] == pytest.approx(91.0)
    assert by_gt[("2025_03_KC_BUF", "BUF")]["temperature_fahrenheit"] != pytest.approx(92.0)
    assert by_gt[("2026_01_KC_BUF", "BUF")]["temperature_fahrenheit"] != pytest.approx(93.0)
    assert by_gt[("2026_01_MIA_NYJ", "NYJ")]["temperature_fahrenheit"] != pytest.approx(94.0)

    pl.DataFrame(
        {
            "game_id": ["2026_01_KC_BUF"],
            "minutes_from_start": [-30],
            "reading_kind": ["pre_kickoff"],
            "recorded_at_utc": [datetime(2026, 9, 13, 16, 30, tzinfo=UTC)],
            "temperature": [62.0],
            "wind_speed": [11.0],
            "wind_gust": [17.0],
            "precipitation_probability": [0.35],
            "is_dome": [False],
        }
    ).write_parquet(dfs_weather_path)

    assert build_feature_tables(multiweek_lake).published
    team_features_after = read_features(multiweek_lake, "team_game_features")
    buf_2026 = team_features_after.filter((pl.col("game_id") == "2026_01_KC_BUF") & (pl.col("team") == "BUF")).row(
        0, named=True
    )
    assert buf_2026["temperature_fahrenheit"] == pytest.approx(62.0)
    assert buf_2026["wind_speed_mph"] == pytest.approx(11.0)


def test_fullback_rank_ordering_and_special_teams_snap_shares_causal(multiweek_lake: LakeStore):
    pwa_path = multiweek_lake.core_dir / "player_week_availability.parquet"
    dc_path = multiweek_lake.core_dir / "game_depth_chart.parquet"
    pg_path = multiweek_lake.core_dir / "player_game.parquet"

    pwa_df = pl.read_parquet(pwa_path)
    fb_pwa = pwa_df.filter((pl.col("team") == "KC") & (pl.col("gsis_id") == "00-KCRB2")).with_columns(
        pl.lit("00-KCFB1").alias("gsis_id"),
        pl.lit("FB").alias("roster_position"),
        pl.lit("FB").alias("roster_depth_chart_position"),
    )
    updated_pwa = pl.concat([pwa_df, fb_pwa])
    updated_pwa.write_parquet(pwa_path)

    dc_df = pl.read_parquet(dc_path)
    fb_dc = dc_df.filter((pl.col("team") == "KC") & (pl.col("gsis_id") == "00-KCRB1")).with_columns(
        pl.lit("00-KCFB1").alias("gsis_id"),
        pl.lit("KC FB1").alias("full_name"),
        pl.lit("FB").alias("depth_position"),
        pl.lit(1).cast(dc_df.schema["depth_rank"]).alias("depth_rank"),
    )
    updated_dc = pl.concat([dc_df, fb_dc])
    updated_dc.write_parquet(dc_path)

    pg_df = pl.read_parquet(pg_path)
    st_template = pg_df.filter(
        (pl.col("game_id") == "2025_01_KC_BUF") & (pl.col("gsis_id") == "00-KCRB1")
    ).with_columns(
        pl.lit("00-KCRB2").alias("gsis_id"),
        pl.lit("KC RB2").alias("full_name"),
        pl.lit(0).cast(pg_df.schema["offense_snaps"]).alias("offense_snaps"),
        pl.lit(0.0).cast(pg_df.schema["offense_pct"]).alias("offense_pct"),
        pl.lit(22).cast(pg_df.schema["st_snaps"]).alias("st_snaps"),
        pl.lit(0.85).cast(pg_df.schema["st_pct"]).alias("st_pct"),
        pl.lit(0).cast(pg_df.schema["carries"]).alias("carries"),
        pl.lit(0).cast(pg_df.schema["rushing_yards"]).alias("rushing_yards"),
        pl.lit(0).cast(pg_df.schema["rushing_tds"]).alias("rushing_tds"),
        pl.lit(0).cast(pg_df.schema["receptions"]).alias("receptions"),
        pl.lit(0).cast(pg_df.schema["targets"]).alias("targets"),
        pl.lit(0).cast(pg_df.schema["receiving_yards"]).alias("receiving_yards"),
    )
    updated_pg = pl.concat([pg_df, st_template])
    updated_pg.write_parquet(pg_path)

    core_state = multiweek_lake.load_layer_state("core")
    assert core_state is not None
    multiweek_lake.save_layer_state(
        "core",
        core_state.model_copy(
            update={
                "tables": {
                    **core_state.tables,
                    "player_week_availability": core_state.tables["player_week_availability"].model_copy(
                        update={
                            "rows": updated_pwa.height,
                            "files": {multiweek_lake.relative_posix_path(pwa_path): compute_file_sha256(pwa_path)},
                        }
                    ),
                    "game_depth_chart": core_state.tables["game_depth_chart"].model_copy(
                        update={
                            "rows": updated_dc.height,
                            "files": {multiweek_lake.relative_posix_path(dc_path): compute_file_sha256(dc_path)},
                        }
                    ),
                    "player_game": core_state.tables["player_game"].model_copy(
                        update={
                            "rows": updated_pg.height,
                            "files": {multiweek_lake.relative_posix_path(pg_path): compute_file_sha256(pg_path)},
                        }
                    ),
                }
            }
        ),
    )

    summary = build_feature_tables(multiweek_lake)
    assert summary.published and summary.check_report.passed

    tf = read_features(multiweek_lake, "team_game_features")
    assert tf.filter(pl.col("week") == 1)["schedule_adjusted_offense_points_ewma"].is_null().all()
    assert tf.filter(pl.col("week") >= 2)["schedule_adjusted_offense_points_ewma"].is_not_null().all()

    pf = read_features(multiweek_lake, "player_game_features")
    wk1_kc_rbs = pf.filter(
        (pl.col("game_id") == "2025_01_KC_BUF") & (pl.col("team") == "KC") & (pl.col("classic_position") == "RB")
    )
    by_id = {row["gsis_id"]: row for row in wk1_kc_rbs.iter_rows(named=True)}
    assert by_id["00-KCRB1"]["position_order_rank"] == 1
    assert by_id["00-KCRB1"]["is_listed_fullback"] is False
    assert by_id["00-KCRB2"]["position_order_rank"] == 2
    assert by_id["00-KCRB2"]["is_listed_fullback"] is False
    assert by_id["00-KCFB1"]["position_order_rank"] == 3
    assert by_id["00-KCFB1"]["is_listed_fullback"] is True

    assert by_id["00-KCRB2"]["special_teams_snap_share_l8"] is None
    assert by_id["00-KCRB2"]["special_teams_snap_share_ewma"] is None

    wk2_rb2 = pf.filter((pl.col("game_id") == "2025_02_BUF_KC") & (pl.col("gsis_id") == "00-KCRB2")).row(0, named=True)
    assert wk2_rb2["special_teams_snap_share_l8"] == pytest.approx(0.85)
    assert wk2_rb2["special_teams_snap_share_ewma"] == pytest.approx(0.85)


def test_causal_sos_coaching_continuity_and_null_preserving_advanced_lookbacks(
    league_build: LeagueBuild, tmp_path: Path
):
    lake = league_build.copy_to(tmp_path).lake
    tf = read_features(lake, "team_game_features")
    pf = read_features(lake, "player_game_features")

    expected_team_cols = (
        "is_same_head_coach_as_prior_season",
        "opponent_is_same_head_coach_as_prior_season",
        "schedule_adjusted_offense_epa_per_play_ewma",
        "schedule_adjusted_defense_epa_per_play_allowed_ewma",
        "schedule_adjusted_offense_points_ewma",
        "schedule_adjusted_defense_points_allowed_ewma",
        "schedule_adjusted_offense_pass_rate_ewma",
        "schedule_adjusted_offense_sack_rate_ewma",
        "schedule_adjusted_defense_sack_rate_forced_ewma",
        "projected_qb_schedule_adjusted_pass_epa_per_dropback_l8",
        "def_pfr_missed_tackle_rate_l8",
        "off_ftn_play_action_rate_l8",
        "off_ftn_motion_rate_l8",
        "off_ftn_no_huddle_rate_l8",
        "off_ftn_qb_fault_sack_rate_l8",
    )
    expected_player_cols = (
        "is_listed_fullback",
        "special_teams_snap_share_l8",
        "special_teams_snap_share_ewma",
        "is_same_head_coach_as_prior_season",
        "projected_qb_schedule_adjusted_pass_epa_per_dropback_l8",
        "ngs_passing_time_to_throw_seconds_l8",
        "ngs_rushing_expected_yards_l8",
        "ngs_rushing_eight_box_rate_l8",
        "ngs_receiving_cushion_yards_l8",
        "ngs_receiving_expected_yards_after_catch_l8",
        "pfr_passing_bad_throw_rate_l8",
        "pfr_rushing_yards_before_contact_per_carry_l8",
        "ftn_catchable_target_rate_l8",
        "ftn_contested_target_rate_l8",
        "ftn_play_action_pass_rate_l8",
        "ftn_qb_fault_sack_rate_l8",
    )
    for col in expected_team_cols:
        assert col in tf.columns
    for col in expected_player_cols:
        assert col in pf.columns

    min_season = int(tf["season"].min())
    later = tf.filter((pl.col("season") > min_season) & (pl.col("week") >= 2) & pl.col("is_played"))
    assert later["schedule_adjusted_offense_points_ewma"].is_not_null().all()
    assert later["schedule_adjusted_defense_points_allowed_ewma"].is_not_null().all()

    earlier_sos_before = tf.filter(pl.col("season") == min_season).select(
        ["game_id", "team", "schedule_adjusted_offense_points_ewma", "schedule_adjusted_defense_points_allowed_ewma"]
    )

    pg_path = lake.core_dir / "player_game.parquet"
    pg_df = pl.read_parquet(pg_path)
    null_updated_pg = pg_df.with_columns(
        pl.lit(None, dtype=pg_df.schema["ngs_rush_pct_8_box"]).alias("ngs_rush_pct_8_box"),
        pl.lit(None, dtype=pg_df.schema["pfr_pass_bad_throw_pct"]).alias("pfr_pass_bad_throw_pct"),
    )
    null_updated_pg.write_parquet(pg_path)

    game_path = lake.core_dir / "game.parquet"
    game_df = pl.read_parquet(game_path)
    max_played_season = int(game_df.filter(pl.col("home_score").is_not_null())["season"].max())
    mutated_games = game_df.with_columns(
        pl.when((pl.col("season") == max_played_season) & pl.col("home_score").is_not_null())
        .then(pl.col("home_score") + 28)
        .otherwise(pl.col("home_score"))
        .alias("home_score")
    )
    mutated_games.write_parquet(game_path)

    core_state = lake.load_layer_state("core")
    assert core_state is not None
    lake.save_layer_state(
        "core",
        core_state.model_copy(
            update={
                "tables": {
                    **core_state.tables,
                    "game": core_state.tables["game"].model_copy(
                        update={
                            "rows": mutated_games.height,
                            "files": {lake.relative_posix_path(game_path): compute_file_sha256(game_path)},
                        }
                    ),
                    "player_game": core_state.tables["player_game"].model_copy(
                        update={
                            "rows": null_updated_pg.height,
                            "files": {lake.relative_posix_path(pg_path): compute_file_sha256(pg_path)},
                        }
                    ),
                }
            }
        ),
    )
    assert build_feature_tables(lake).published
    tf_after = read_features(lake, "team_game_features")
    earlier_sos_after = tf_after.filter(pl.col("season") == min_season).select(
        ["game_id", "team", "schedule_adjusted_offense_points_ewma", "schedule_adjusted_defense_points_allowed_ewma"]
    )
    assert earlier_sos_after.equals(earlier_sos_before)
    pf_after = read_features(lake, "player_game_features")
    assert pf_after["ngs_rushing_eight_box_rate_l8"].is_null().all()
    assert pf_after["pfr_passing_bad_throw_rate_l8"].is_null().all()

    vocab = audit_lake_vocabulary(lake.root_dir, schemas=("gold",))
    assert vocab.passed and vocab.findings == ()
