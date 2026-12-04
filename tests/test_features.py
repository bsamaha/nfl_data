"""Classic feature tables, on the league that fake_league.py generates and on a small lake written here: point-in-time
rows, row-order invariance, candidates, checks, the CLI and snapshots."""

from __future__ import annotations

import json
import math
import os
import re
import shutil
from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime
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
    words,
    write_clean,
)

from nfl_lake.bronze.batch.catalog import load_catalog
from nfl_lake.bronze.batch.ingest import run_update
from nfl_lake.bronze.batch.source import LocalFolderSource
from nfl_lake.gold.features.builder import (
    FEATURE_TABLE_NAMES,
    FEATURE_TABLE_SPECS,
    FeaturesBuildFailed,
    build_feature_tables,
    features_needs_rebuild,
)
from nfl_lake.platform.query import connect_lake, profile_table, run_read_only_query
from nfl_lake.platform.store import LakeStore, compute_file_sha256, list_snapshots
from nfl_lake.platform.vocabulary import audit_lake_vocabulary
from nfl_lake.silver.nfl.checks import CheckOutcome
from nfl_lake.silver.nfl.core import BuildSummary, build_core_tables


def _populate_multiweek_lake(lake: LakeStore) -> None:
    games = [
        (
            "2025_01_KC_BUF",
            2025,
            "REG",
            1,
            "2025-09-07",
            "13:00",
            "BUF",
            "KC",
            17,
            24,
            -2.5,
            47.5,
            120,
            -140,
            "00-BUFQB1",
            "00-KCQB1",
        ),
        (
            "2025_02_BUF_KC",
            2025,
            "REG",
            2,
            "2025-09-14",
            "13:00",
            "KC",
            "BUF",
            21,
            14,
            3.5,
            45.5,
            -165,
            140,
            "00-KCQB2",
            "00-BUFQB1",
        ),
        (
            "2025_02_MIA_NYJ",
            2025,
            "REG",
            2,
            "2025-09-14",
            "13:00",
            "NYJ",
            "MIA",
            14,
            10,
            1.5,
            41.5,
            -125,
            105,
            "00-NYJQB1",
            "00-MIAQB1",
        ),
        (
            "2025_03_KC_BUF",
            2025,
            "REG",
            3,
            "2025-09-21",
            "13:00",
            "BUF",
            "KC",
            20,
            27,
            -1.5,
            48.5,
            105,
            -125,
            "00-BUFQB1",
            "00-KCQB1",
        ),
        (
            "2025_04_KC_MIA",
            2025,
            "REG",
            4,
            "2025-09-28",
            "13:00",
            "MIA",
            "KC",
            None,
            None,
            -3.5,
            46.5,
            150,
            -180,
            "00-MIAQB1",
            "00-KCQB1",
        ),
        (
            "2025_19_BUF_KC",
            2025,
            "WC",
            19,
            "2026-01-11",
            "16:30",
            "KC",
            "BUF",
            None,
            None,
            2.5,
            48.0,
            -140,
            120,
            "00-KCQB1",
            "00-BUFQB1",
        ),
    ]
    write_clean(
        lake,
        "schedules",
        "games.parquet",
        pl.DataFrame(
            games,
            schema=words(
                """game_id season game_type week gameday gametime home_team away_team home_score away_score
                spread_line total_line home_moneyline away_moneyline home_qb_id away_qb_id"""
            ),
            orient="row",
        ).with_columns(
            pl.lit("Home").alias("location"),
            pl.col("home_qb_id").alias("home_qb_name"),
            pl.col("away_qb_id").alias("away_qb_name"),
            pl.lit(7).alias("home_rest"),
            pl.lit(7).alias("away_rest"),
            pl.lit("outdoors").alias("roof"),
            pl.lit("grass").alias("surface"),
            pl.when(pl.col("home_score").is_not_null())
            .then(pl.lit(68))
            .otherwise(pl.lit(None, dtype=pl.Int64))
            .alias("temp"),
            pl.when(pl.col("home_score").is_not_null())
            .then(pl.lit(7))
            .otherwise(pl.lit(None, dtype=pl.Int64))
            .alias("wind"),
            pl.col("home_team").alias("stadium_id"),
            pl.col("home_team").alias("stadium"),
            *[pl.lit("x").alias(col) for col in words("weekday home_coach away_coach referee old_game_id pfr espn")],
            *[
                pl.lit(0).alias(col)
                for col in words(
                    "result total overtime div_game home_spread_odds away_spread_odds over_odds under_odds"
                )
            ],
        ),
    )

    teams = ("KC", "BUF", "MIA", "NYJ")
    player_specs: list[tuple[str, str, str, str, str, str, str]] = []
    for team in teams:
        for role, pos, idx in (
            ("QB1", "QB", 1),
            ("QB2", "QB", 2),
            ("RB1", "RB", 3),
            ("RB2", "RB", 4),
            ("WR1", "WR", 5),
            ("WR2", "WR", 6),
            ("TE1", "TE", 7),
        ):
            pid = f"00-{team}{role}"
            player_specs.append((pid, f"{team} {role}", pos, team, team, f"{team}{role}P", f"8{team[:2]}{idx}"))
        for slot in range(1, 9):
            player_specs.append(
                (f"00-{team}OL{slot}", f"{team} OL{slot}", "OL", team, team, f"{team}Ol0{slot}", f"9{team[:2]}{slot}")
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
            pl.lit(2021).alias("rookie_season"),
            pl.lit(2025).alias("last_season"),
            pl.lit("1999-04-15").alias("birth_date"),
            pl.lit(2).alias("draft_round"),
            pl.lit(45).alias("draft_pick"),
        ),
    )

    played_team_rows = [
        ("2025_01_KC_BUF", 2025, 1, "KC", "BUF", 24, 17, "00-KCQB1", "00-KCRB1", "00-KCWR1", "00-KCTE1", 2, 1, 1, 0),
        (
            "2025_01_KC_BUF",
            2025,
            1,
            "BUF",
            "KC",
            17,
            24,
            "00-BUFQB1",
            "00-BUFRB1",
            "00-BUFWR1",
            "00-BUFTE1",
            1,
            1,
            1,
            1,
        ),
        ("2025_02_BUF_KC", 2025, 2, "KC", "BUF", 21, 14, "00-KCQB2", "00-KCRB2", "00-KCWR1", "00-KCTE1", 2, 1, 0, 0),
        (
            "2025_02_BUF_KC",
            2025,
            2,
            "BUF",
            "KC",
            14,
            21,
            "00-BUFQB1",
            "00-BUFRB1",
            "00-BUFWR1",
            "00-BUFTE1",
            1,
            1,
            0,
            1,
        ),
        (
            "2025_02_MIA_NYJ",
            2025,
            2,
            "NYJ",
            "MIA",
            14,
            10,
            "00-NYJQB1",
            "00-NYJRB1",
            "00-NYJWR1",
            "00-NYJTE1",
            1,
            1,
            0,
            0,
        ),
        (
            "2025_02_MIA_NYJ",
            2025,
            2,
            "MIA",
            "NYJ",
            10,
            14,
            "00-MIAQB1",
            "00-MIARB1",
            "00-MIAWR1",
            "00-MIATE1",
            1,
            0,
            1,
            1,
        ),
        ("2025_03_KC_BUF", 2025, 3, "KC", "BUF", 27, 20, "00-KCQB1", "00-KCRB1", "00-KCWR1", "00-KCTE1", 2, 1, 2, 0),
        (
            "2025_03_KC_BUF",
            2025,
            3,
            "BUF",
            "KC",
            20,
            27,
            "00-BUFQB1",
            "00-BUFRB1",
            "00-BUFWR1",
            "00-BUFTE1",
            1,
            1,
            2,
            1,
        ),
    ]

    team_records = []
    player_records = []
    snap_records = []
    pbp_records = []
    for (
        game_id,
        yr,
        wk,
        team,
        opp,
        pts,
        _opp_pts,
        qb_id,
        rb_id,
        wr_id,
        te_id,
        pass_tds,
        rush_tds,
        fg_made,
        ints_thrown,
    ) in played_team_rows:
        pat_made = pass_tds + rush_tds
        assert 6 * (pass_tds + rush_tds) + 3 * fg_made + pat_made == pts
        opp_ints = next(r[14] for r in played_team_rows if r[0] == game_id and r[3] == opp)
        team_records.append(
            (
                game_id,
                team,
                opp,
                yr,
                wk,
                "REG",
                22,
                32,
                250,
                pass_tds,
                ints_thrown,
                24,
                115,
                rush_tds,
                22,
                30,
                250,
                pass_tds,
                fg_made,
                pat_made,
                2,
                opp_ints,
            )
        )
        player_records.extend(
            [
                (
                    game_id,
                    qb_id,
                    yr,
                    wk,
                    "REG",
                    team,
                    opp,
                    "QB",
                    22,
                    32,
                    250,
                    pass_tds,
                    ints_thrown,
                    2,
                    10,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0.0,
                    0.0,
                    0.0,
                    0,
                    0,
                ),
                (
                    game_id,
                    rb_id,
                    yr,
                    wk,
                    "REG",
                    team,
                    opp,
                    "RB",
                    0,
                    0,
                    0,
                    0,
                    0,
                    22,
                    105,
                    rush_tds,
                    4,
                    5,
                    30,
                    0,
                    5 / 30,
                    0.1,
                    0.3,
                    0,
                    0,
                ),
                (
                    game_id,
                    wr_id,
                    yr,
                    wk,
                    "REG",
                    team,
                    opp,
                    "WR",
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    12,
                    17,
                    155,
                    pass_tds,
                    17 / 30,
                    0.65,
                    1.4,
                    0,
                    0,
                ),
                (
                    game_id,
                    te_id,
                    yr,
                    wk,
                    "REG",
                    team,
                    opp,
                    "TE",
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    6,
                    8,
                    65,
                    0,
                    8 / 30,
                    0.25,
                    0.55,
                    fg_made,
                    pat_made,
                ),
            ]
        )
        for pid, pos in ((qb_id, "QB"), (rb_id, "RB"), (wr_id, "WR"), (te_id, "TE")):
            snap_records.append((game_id, yr, team, opp, f"{pid[3:]}P", pos, 60, 1.0))
        for slot in range(1, 9):
            snap_records.append((game_id, yr, team, opp, f"{team}Ol0{slot}", "OL", 60, 1.0))

    for game_id in sorted({r[0] for r in played_team_rows}):
        g_rows = [r for r in played_team_rows if r[0] == game_id]
        sched_row = next(g for g in games if g[0] == game_id)
        home_team = sched_row[6]
        home_r = next(r for r in g_rows if r[3] == home_team)
        away_r = next(r for r in g_rows if r[3] != home_team)
        gameday_str = sched_row[4]
        pbp_records.extend(
            [
                (
                    game_id,
                    1.0,
                    2025,
                    home_r[2],
                    home_r[3],
                    away_r[3],
                    home_r[3],
                    away_r[3],
                    250.0,
                    0.0,
                    0.0,
                    home_r[11],
                    0,
                    "pass",
                    1.0,
                    home_r[7],
                    None,
                    home_r[9],
                    15.0,
                    0.5,
                    1,
                    7.0,
                    0.0,
                    gameday_str,
                    2.0,
                    home_r[14],
                ),
                (
                    game_id,
                    2.0,
                    2025,
                    home_r[2],
                    home_r[3],
                    away_r[3],
                    home_r[3],
                    away_r[3],
                    0.0,
                    115.0,
                    0.0,
                    0,
                    home_r[12],
                    "run",
                    0.0,
                    None,
                    home_r[8],
                    None,
                    4.0,
                    0.5,
                    2,
                    float(home_r[5]),
                    0.0,
                    gameday_str,
                    0.0,
                    0,
                ),
                (
                    game_id,
                    3.0,
                    2025,
                    away_r[2],
                    home_r[3],
                    away_r[3],
                    away_r[3],
                    home_r[3],
                    250.0,
                    0.0,
                    0.0,
                    away_r[11],
                    0,
                    "pass",
                    1.0,
                    away_r[7],
                    None,
                    away_r[9],
                    12.0,
                    0.5,
                    2,
                    float(home_r[5]),
                    7.0,
                    gameday_str,
                    2.0,
                    away_r[14],
                ),
                (
                    game_id,
                    4.0,
                    2025,
                    away_r[2],
                    home_r[3],
                    away_r[3],
                    away_r[3],
                    home_r[3],
                    0.0,
                    115.0,
                    0.0,
                    0,
                    away_r[12],
                    "run",
                    0.0,
                    None,
                    away_r[8],
                    None,
                    8.0,
                    0.5,
                    3,
                    float(home_r[5]),
                    float(away_r[5]),
                    gameday_str,
                    0.0,
                    0,
                ),
            ]
        )

    write_clean(
        lake,
        "stats_team_week",
        "stats_team_week_2025.parquet",
        pl.DataFrame(
            team_records,
            schema=words(
                """game_id team opponent_team season week season_type completions attempts passing_yards
                passing_tds passing_interceptions carries rushing_yards rushing_tds receptions targets
                receiving_yards receiving_tds fg_made pat_made sacks_suffered def_interceptions"""
            ),
            orient="row",
        ).with_columns(
            pl.col("fg_made").alias("fg_att"),
            pl.col("pat_made").alias("pat_att"),
            pl.lit(2.0).alias("passing_epa"),
            pl.lit(1.0).alias("rushing_epa"),
            pl.lit(0).alias("fumbles_lost_total"),
            *[
                pl.lit(0).alias(col)
                for col in words(
                    """def_tds special_teams_tds fumble_recovery_tds fumble_recovery_opp
                    rushing_2pt_conversions receiving_2pt_conversions def_2pt_made def_safeties
                    def_sacks def_punt_blocks def_pat_blocks def_fg_blocks
                    sack_fumbles_lost rushing_fumbles_lost receiving_fumbles_lost"""
                )
            ],
        ),
    )

    display_by_id = {spec[0]: spec[1] for spec in player_specs}
    write_clean(
        lake,
        "stats_player_week",
        "stats_player_week_2025.parquet",
        pl.DataFrame(
            player_records,
            schema=words(
                """game_id player_id season week season_type team opponent_team position completions attempts
                passing_yards passing_tds passing_interceptions carries rushing_yards rushing_tds receptions
                targets receiving_yards receiving_tds target_share air_yards_share wopr fg_made pat_made"""
            ),
            orient="row",
        )
        .with_columns(
            pl.col("player_id").replace_strict(display_by_id).alias("player_display_name"),
            pl.col("fg_made").alias("fg_att"),
            pl.col("fg_made").alias("fg_made_30_39"),
            pl.col("pat_made").alias("pat_att"),
            pl.lit(2).alias("sacks_suffered"),
            pl.lit(-10).alias("sack_yards_lost"),
            pl.lit(1.5).alias("passing_epa"),
            pl.lit(2.0).alias("passing_cpoe"),
            pl.lit(0.5).alias("rushing_epa"),
            pl.lit(1.2).alias("receiving_epa"),
            pl.lit(180.0).alias("passing_air_yards"),
            *[
                pl.lit(0).alias(col)
                for col in words(
                    """passing_2pt_conversions rushing_2pt_conversions receiving_2pt_conversions
                    rushing_fumbles_lost sack_fumbles_lost receiving_fumbles_lost fumbles_lost_total
                    fumble_recovery_tds special_teams_tds def_sack_yards
                    fg_made_0_19 fg_made_20_29 fg_made_40_49 fg_made_50_59 fg_made_60_"""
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
            pl.lit(0).alias("defense_snaps"),
            pl.lit(0.0).alias("defense_pct"),
            pl.lit(0).alias("st_snaps"),
            pl.lit(0.0).alias("st_pct"),
        ),
    )

    write_clean(
        lake,
        "pbp",
        "play_by_play_2025.parquet",
        pl.DataFrame(
            pbp_records,
            schema=words(
                """game_id play_id season week home_team away_team posteam defteam passing_yards rushing_yards
                lateral_rushing_yards pass_touchdown rush_touchdown play_type qb_dropback passer_player_id
                rusher_player_id receiver_player_id yardline_100 wp qtr total_home_score total_away_score
                game_date sack interception"""
            ),
            orient="row",
        ).with_columns(
            pl.col("play_id").alias("order_sequence"),
            (pl.col("play_type") == "pass").cast(pl.Int32).alias("pass_attempt"),
            (pl.col("play_type") == "run").cast(pl.Int32).alias("rush_attempt"),
            *[pl.lit(0.0).alias(col) for col in words("two_point_attempt qb_kneel qb_spike")],
            pl.col("passer_player_id").alias("passer_id"),
            (pl.col("pass_touchdown") + pl.col("rush_touchdown")).alias("touchdown"),
            pl.lit(0.15).alias("epa"),
            pl.col("qb_dropback").alias("pass"),
            pl.lit(0.6).alias("xpass"),
            pl.lit(0.15).alias("qb_epa"),
            pl.lit("Sunny Temp: 68° F, Wind: NW 7 mph").alias("weather"),
            pl.col("home_team").alias("stadium"),
            pl.col("home_team").alias("game_stadium"),
            pl.col("home_team").alias("stadium_id"),
            pl.lit("outdoors").alias("roof"),
            pl.lit("grass").alias("surface"),
            pl.lit(68).alias("temp"),
            pl.lit(7).alias("wind"),
            pl.lit(0.0).alias("tackle_with_assist"),
            pl.lit(None, dtype=pl.String).alias("tackle_with_assist_1_player_id"),
            pl.lit(0).alias("fumble"),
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

    r_rows = []
    active_weeks = [
        (1, "REG", ("KC", "BUF")),
        (2, "REG", ("KC", "BUF", "MIA", "NYJ")),
        (3, "REG", ("KC", "BUF")),
        (4, "REG", ("KC", "MIA")),
        (19, "WC", ("KC", "BUF")),
    ]
    for wk, gtype, wk_teams in active_weeks:
        for team in wk_teams:
            for role, pos, idx in (
                ("QB1", "QB", 1),
                ("QB2", "QB", 2),
                ("RB1", "RB", 3),
                ("RB2", "RB", 4),
                ("WR1", "WR", 5),
                ("WR2", "WR", 6),
                ("TE1", "TE", 7),
            ):
                status = "INA" if (wk == 2 and team == "KC" and role == "WR2") else "ACT"
                r_rows.append(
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
                        status,
                        "A01",
                        idx,
                        f"S{team}{idx}",
                        f"Y{team}{idx}",
                    )
                )
    write_clean(
        lake,
        "weekly_rosters",
        "roster_weekly_2025.parquet",
        pl.DataFrame(
            r_rows,
            schema=words(
                """season week game_type team gsis_id espn_id full_name pfr_id position depth_chart_position
                status status_description_abbr jersey_number sleeper_id yahoo_id"""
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
                "season": [2025, 2025, 2025, 2025],
                "week": [2, 2, 2, 4],
                "game_type": ["REG", "REG", "REG", "REG"],
                "team": ["KC", "KC", "BUF", "KC"],
                "gsis_id": ["00-KCQB1", "00-KCRB1", "00-BUFWR1", "00-KCRB1"],
                "position": ["QB", "RB", "WR", "RB"],
                "report_primary_injury": ["Ankle", "Hamstring", "Knee", "Shoulder"],
                "report_secondary_injury": [None, None, None, None],
                "report_status": ["Out", "Out", "Questionable", "Questionable"],
                "practice_primary_injury": ["Ankle", "Hamstring", "Not injury related - resting p", "Shoulder"],
                "practice_secondary_injury": [None, None, None, None],
                "practice_status": [
                    "Did Not Participate In Practice",
                    "Did Not Participate In Practice",
                    "Limited Participation in Practice",
                    "Limited Participation in Practice",
                ],
                "date_modified": [
                    datetime(2025, 9, 12, 19, 30, tzinfo=UTC),
                    datetime(2025, 9, 12, 19, 30, tzinfo=UTC),
                    datetime(2025, 9, 12, 19, 45, tzinfo=UTC),
                    datetime(2025, 9, 26, 19, 30, tzinfo=UTC),
                ],
            }
        ),
    )

    dc_week_rows = []
    for wk, wk_teams in ((1, ("KC", "BUF")), (2, ("KC", "BUF", "MIA", "NYJ")), (3, ("KC", "BUF"))):
        for team in wk_teams:
            qb_order = ("QB2", "QB1") if (wk == 3 and team == "KC") else ("QB1", "QB2")
            for rank, role in enumerate(qb_order, start=1):
                dc_week_rows.append(
                    (
                        2025,
                        team,
                        wk,
                        "REG",
                        str(rank),
                        "Offense",
                        "QB",
                        f"00-{team}{role}",
                        str(rank),
                        "QB",
                        f"{team} {role}",
                    )
                )
            for rank, role in enumerate(("RB1", "RB2"), start=1):
                dc_week_rows.append(
                    (
                        2025,
                        team,
                        wk,
                        "REG",
                        str(rank),
                        "Offense",
                        "RB",
                        f"00-{team}{role}",
                        str(rank + 20),
                        "RB",
                        f"{team} {role}",
                    )
                )
            for rank, role in enumerate(("WR1", "WR2"), start=1):
                dc_week_rows.append(
                    (
                        2025,
                        team,
                        wk,
                        "REG",
                        str(rank),
                        "Offense",
                        "WR",
                        f"00-{team}{role}",
                        str(rank + 80),
                        "WR",
                        f"{team} {role}",
                    )
                )
            dc_week_rows.append(
                (2025, team, wk, "REG", "1", "Offense", "TE", f"00-{team}TE1", "87", "TE", f"{team} TE1")
            )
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
            *[pl.lit("x").alias(col) for col in words("last_name first_name football_name elias_id")],
        ),
    )

    snap_dc_rows = []
    for dt_str, snap_teams in (
        ("2025-09-21T14:00:00Z", ("KC", "BUF")),
        ("2025-09-26T14:00:00Z", ("KC", "MIA")),
    ):
        for team in snap_teams:
            slots = [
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
            for grp, pid_code, pname, pabb, pslot, prank, role, idx in slots:
                snap_dc_rows.append(
                    (
                        dt_str,
                        team,
                        f"00-{team}{role}",
                        f"8{team[:2]}{idx}",
                        f"{team} {role}",
                        grp[:1],
                        grp,
                        pid_code,
                        pname,
                        pabb,
                        pslot,
                        prank,
                    )
                )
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
                    """avg_time_to_throw avg_completed_air_yards avg_intended_air_yards avg_air_yards_differential
                    max_completed_air_distance avg_air_yards_to_sticks completion_percentage_above_expectation
                    avg_air_distance max_air_distance""",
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
                    """efficiency avg_time_to_los expected_rush_yards rush_yards_over_expected
                    rush_yards_over_expected_per_att rush_pct_over_expected""",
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
    for ds_name, pos_code, role, stat_cols in (
        (
            "pfr_week_pass",
            "QB",
            "QB1",
            "passing_drops passing_drop_pct passing_bad_throws passing_bad_throw_pct times_sacked times_blitzed times_hurried times_hit times_pressured times_pressured_pct",
        ),
        (
            "pfr_week_rush",
            "RB",
            "RB1",
            "rushing_yards_before_contact rushing_yards_before_contact_avg rushing_yards_after_contact rushing_yards_after_contact_avg rushing_broken_tackles",
        ),
        (
            "pfr_week_rec",
            "WR",
            "WR1",
            "receiving_broken_tackles receiving_drop receiving_drop_pct receiving_int receiving_rat",
        ),
        (
            "pfr_week_def",
            "OL",
            "OL1",
            "def_ints def_targets def_completions_allowed def_completion_pct def_yards_allowed def_receiving_td_allowed def_passer_rating_allowed def_adot def_air_yards_completed def_yards_after_catch def_times_blitzed def_times_hurried def_times_hitqb def_sacks def_pressures def_tackles_combined def_missed_tackles def_missed_tackle_pct",
        ),
    ):
        pfr_pid = f"KC{role}P" if pos_code != "OL" else "KCOl01"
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

    write_clean(
        lake,
        "expected_fantasy_points_week",
        "ep_weekly_2025.parquet",
        pl.DataFrame(
            {
                "game_id": ["2025_01_KC_BUF", "2025_01_KC_BUF"],
                "player_id": ["00-KCQB1", "00-KCWR1"],
                "season": ["2025", "2025"],
                "week": [1, 1],
                "posteam": ["KC", "KC"],
                "receptions": [0.0, 12.0],
                "receptions_exp": [0.0, 10.5],
                "total_fantasy_points": [19.0, 39.5],
                "total_fantasy_points_exp": [18.5, 21.0],
                "total_touchdown_exp": [1.8, 0.9],
                **filler(
                    """pass_completions_exp pass_yards_gained_exp rec_yards_gained_exp rush_yards_gained_exp
                    pass_touchdown_exp rec_touchdown_exp rush_touchdown_exp pass_two_point_conv_exp
                    rec_two_point_conv_exp rush_two_point_conv_exp pass_first_down_exp rec_first_down_exp
                    rush_first_down_exp pass_interception_exp rec_interception_exp pass_fantasy_points_exp
                    rec_fantasy_points_exp rush_fantasy_points_exp total_yards_gained_exp total_first_down_exp""",
                    1.0,
                    2,
                ),
            }
        ),
    )

    summary = build_core_tables(lake)
    assert summary.published


@pytest.fixture(scope="module")
def multiweek_build(tmp_path_factory: pytest.TempPathFactory) -> LakeStore:
    lake = LakeStore(tmp_path_factory.mktemp("multiweek") / "lake")
    _populate_multiweek_lake(lake)
    assert build_feature_tables(lake).published
    return lake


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
            "total_line",
            pl.col(f"{side}_team").alias("team"),
            pl.col(f"{side}_score").alias("points"),
        )
        for side in ("home", "away")
    )
    next_game = pl.col("points", "total_line").shift(-1).over("team").name.prefix("next_game_")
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
    lake.save_core_state(league_build.lake.load_core_state())
    return lake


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
            team_vig_free_win_probability=pl.when(at_detroits_stadium)
            .then(1.5)
            .otherwise(pl.col("team_vig_free_win_probability")),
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
            "prior_games_with_expected_fantasy_points_l8": 0,
        }
        labels_of_today = pl.read_parquet(core_dir / "player.parquet").select(
            "gsis_id", "latest_team", pl.col("career_position").alias("position_of_today")
        )
        kcs_next_game_but_its_quarterbacks = kcs_next_game & (pl.col("classic_position") != "QB")
        broken_rows = (
            player_rows.join(
                _each_teams_next_game(core_dir).drop("next_game_total_line"),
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
                pl.when(games_to_come).then(None).otherwise(pl.col(line)).alias(line)
                for line in ("favored_by", "total_line")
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
        ("player_game_features", "favored_by"),
        ("player_game_features", "total_line"),
    }
    assert _columns_named_by(errors["features_known_before_kickoff"]) >= {
        ("player_game_features", "next_game_points"),
        ("player_game_features", "position_of_today"),
    }


def test_a_team_row_holding_the_total_line_of_a_later_weeks_game_publishes_nothing(
    league_build: LeagueBuild, tmp_path: Path
):
    lake = _lake_with_the_league_core(league_build, tmp_path)
    team_spec, player_spec = FEATURE_TABLE_SPECS

    def build_team_rows_holding_the_total_line_of_their_next_game(connection, core_dir: Path, staged_dir: Path) -> int:
        row_count = team_spec.build(connection, core_dir, staged_dir)
        team_path = staged_dir / "team_game_features.parquet"
        pl.read_parquet(team_path).join(
            _each_teams_next_game(core_dir), on=["game_id", "team"], how="left", maintain_order="left"
        ).with_columns(total_line=pl.col("next_game_total_line")).drop(
            "next_game_points", "next_game_total_line"
        ).write_parquet(team_path)
        return row_count

    misbehaving_specs = (
        replace(team_spec, build=build_team_rows_holding_the_total_line_of_their_next_game),
        player_spec,
    )
    with pytest.raises(FeaturesBuildFailed) as failure:
        build_feature_tables(lake, table_specs=misbehaving_specs)
    errors = {outcome.name: outcome for outcome in failure.value.report.errors}
    assert set(errors) == {"features_known_before_kickoff"}
    assert ("team_game_features", "total_line") in _columns_named_by(errors["features_known_before_kickoff"])


def test_a_team_row_counting_its_projected_quarterbacks_starts_twice_publishes_nothing(
    league_build: LeagueBuild, tmp_path: Path
):
    lake = _lake_with_the_league_core(league_build, tmp_path)
    team_spec, player_spec = FEATURE_TABLE_SPECS

    def build_team_rows_counting_the_projected_quarterbacks_starts_twice(
        connection, core_dir: Path, staged_dir: Path
    ) -> int:
        row_count = team_spec.build(connection, core_dir, staged_dir)
        team_path = staged_dir / "team_game_features.parquet"
        pl.read_parquet(team_path).with_columns(
            projected_qb_prior_starts_l16=2 * pl.col("projected_qb_prior_starts_l16")
        ).write_parquet(team_path)
        return row_count

    misbehaving_specs = (
        replace(team_spec, build=build_team_rows_counting_the_projected_quarterbacks_starts_twice),
        player_spec,
    )
    with pytest.raises(FeaturesBuildFailed) as failure:
        build_feature_tables(lake, table_specs=misbehaving_specs)
    errors = {outcome.name: outcome for outcome in failure.value.report.errors}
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
) -> BuildSummary:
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


def test_a_next_games_share_short_of_its_margin_publishes_only_while_within_two_standard_errors(
    league_build: LeagueBuild, tmp_path: Path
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

    def build_with_filled_next_game_rows(filled_rows: int, lake_dir: Path) -> BuildSummary:
        rows_to_empty = next_game_rows[column].is_not_null().sum() - filled_rows
        emptied = filled_next_game_row & (filled_next_game_row.cum_sum() <= rows_to_empty)
        return _build_with_a_player_column_emptied(league_build, lake_dir, column, emptied)

    assert build_with_filled_next_game_rows(fewest_filled_rows_that_pass, tmp_path / "within_the_allowance").published
    with pytest.raises(FeaturesBuildFailed) as failure:
        build_with_filled_next_game_rows(fewest_filled_rows_that_pass - 1, tmp_path / "beyond_it")
    errors = {outcome.name: outcome for outcome in failure.value.report.errors}
    assert set(errors) == {"features_next_games_filled_like_past_games"}
    assert _columns_named_by(errors["features_next_games_filled_like_past_games"]) == {("player_game_features", column)}


def test_a_positions_chart_share_on_the_next_games_publishes_only_while_at_least_half_its_earlier_share(
    league_build: LeagueBuild, tmp_path: Path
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

    def build_with_filled_next_game_rows(filled_rows: int, lake_dir: Path) -> BuildSummary:
        rows_to_empty = next_game_rows[column].is_not_null().sum() - filled_rows
        emptied = a_chart_listing_no_tight_end | (
            filled_next_game_row & (filled_next_game_row.cum_sum() <= rows_to_empty)
        )
        return _build_with_a_player_column_emptied(league_build, lake_dir, column, emptied)

    assert build_with_filled_next_game_rows(fewest_filled_rows_that_pass, tmp_path / "at_half").published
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
def latest_season_start(league_build: LeagueBuild, tmp_path_factory: pytest.TempPathFactory) -> list[LeagueAsItStood]:
    season = max(fake_league.SEASONS)
    week_1_kickoffs = sorted(
        {game.kickoff_utc for game in fake_league.schedule() if (game.season, game.week) == (season, 1)}
    )
    builds = []
    for kickoff_utc in week_1_kickoffs[:2]:
        lake = LakeStore(tmp_path_factory.mktemp("season_start") / "lake")
        _write_core_as_it_stood_before(league_build.lake, lake, kickoff_utc, season, 1)
        build_feature_tables(lake)
        builds.append(LeagueAsItStood(kickoff_utc, lake))
    return builds


def test_build_features_publishes_before_a_season_starts_and_after_its_first_game(
    latest_season_start: list[LeagueAsItStood],
):
    for build in latest_season_start:
        assert set(build.lake.load_features_state().tables) == set(FEATURE_TABLE_NAMES)
        for table_name in FEATURE_TABLE_NAMES:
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

    assert set(lake.load_features_state().tables) == set(FEATURE_TABLE_NAMES)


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


def test_row_order_invariance(league_build: LeagueBuild, tmp_path: Path):
    reversed_lake = LakeStore(tmp_path / "reversed_lake")
    for core_path in sorted(league_build.lake.core_dir.rglob("*.parquet")):
        reversed_path = reversed_lake.core_dir / core_path.relative_to(league_build.lake.core_dir)
        reversed_path.parent.mkdir(parents=True, exist_ok=True)
        pl.read_parquet(core_path).reverse().write_parquet(reversed_path)

    assert build_feature_tables(reversed_lake).published
    for table_name in FEATURE_TABLE_NAMES:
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


def test_published_feature_columns_are_the_documented_ones(league_build: LeagueBuild):
    published = {table_name: read_features(league_build.lake, table_name).columns for table_name in FEATURE_TABLE_NAMES}
    for table_name, column_names in published.items():
        assert column_names == documented_columns(table_name)
    abbreviated = [
        f"{table_name}.{column_name}"
        for table_name, column_names in published.items()
        for column_name in column_names
        if ABBREVIATIONS_A_READER_HAS_TO_GUESS.intersection(column_name.split("_"))
    ]
    assert abbreviated == []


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


def test_a_candidate_whom_no_core_table_names_has_an_empty_full_name(league_build: LeagueBuild):
    rows = read_features(league_build.lake, "player_game_features")
    his_rows = rows.filter(pl.col("gsis_id") == fake_league.NOT_IN_PLAYERS["player"])
    assert his_rows.height > 0
    assert his_rows["full_name"].to_list() == [None] * his_rows.height
    assert rows.filter(pl.col("full_name") == pl.col("gsis_id")).height == 0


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


def test_rows_of_unplayed_games_have_no_outcomes_and_the_windows_before_kickoff(league_build: LeagueBuild):
    season, config = max(fake_league.SEASONS.items())
    next_week = config.played_weeks + 1
    for table_name in FEATURE_TABLE_NAMES:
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


def test_the_injury_report_flag_is_false_on_the_games_whose_report_is_not_out(league_build: LeagueBuild):
    for table_name in FEATURE_TABLE_NAMES:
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
        for table_name in FEATURE_TABLE_NAMES:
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


def test_player_traded_before_his_old_team_redraws_its_depth_chart_has_one_row(league_build: LeagueBuild):
    trade = fake_league.TRADE
    new_team_game = fake_league.games_by_team_week()[(trade["season"], trade["week"], trade["to"])]
    trade_week = read_features(league_build.lake, "player_game_features").filter(
        (pl.col("gsis_id") == trade["player"])
        & (pl.col("season") == trade["season"])
        & (pl.col("week") == trade["week"])
    )
    assert trade_week.select("game_id", "team").rows() == [(new_team_game.game_id, trade["to"])]


def test_the_2015_lookback_counts_receivers_by_the_position_they_played_that_season(league_build: LeagueBuild):
    """2015 has no weekly rosters, and upstream lists POSITION_TODAY's receiver as a tight end in every season
    (docs/DATA_VERIFICATION.md 2.9)."""
    week_1 = read_features(league_build.lake, "team_game_features").filter(
        (pl.col("season") == 2016) & (pl.col("week") == 1)
    )
    assert week_1["def_wr_draftkings_points_allowed_per_game_l8"].to_list() == pytest.approx(
        [fake_league.LOOKBACK_WR_POINTS_PER_GAME] * len(fake_league.TEAMS)
    )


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

    def epa_per_dropback(games_plays: list[tuple[dict, ...]]) -> float:
        dropbacks = [play for game_plays in games_plays for play in game_plays if play["qb_dropback"]]
        return sum(play["qb_epa"] for play in dropbacks) / len(dropbacks)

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
        (quarterback, "passing_epa_per_dropback_l8"): epa_per_dropback(counted),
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


def test_quarterback_traded_before_his_old_team_redraws_its_chart_is_not_its_expected_starter(
    multiweek_lake: LakeStore,
):
    rosters_path = multiweek_lake.clean_file_path("weekly_rosters", "roster_weekly_2025.parquet")
    traded_to_nyj = (pl.col("week") == 19) & (pl.col("gsis_id") == "00-BUFQB1")
    pl.read_parquet(rosters_path).with_columns(
        pl.when(traded_to_nyj).then(pl.lit("NYJ")).otherwise(pl.col("team")).alias("team")
    ).write_parquet(rosters_path)
    assert build_core_tables(multiweek_lake).published
    assert build_feature_tables(multiweek_lake).published

    team_features = pl.read_parquet(multiweek_lake.features_dir / "team_game_features.parquet")
    player_features = pl.read_parquet(multiweek_lake.features_dir / "player_game_features.parquet")
    buf_game = (pl.col("game_id") == "2025_19_BUF_KC") & (pl.col("team") == "BUF")
    assert team_features.filter(buf_game)["projected_starting_qb_id"].to_list() == ["00-BUFQB2"]
    assert player_features.filter(buf_game & pl.col("is_projected_starting_qb"))["gsis_id"].to_list() == ["00-BUFQB2"]


def test_team_whose_charted_quarterbacks_are_all_on_reserve_has_no_expected_starter(multiweek_lake: LakeStore):
    rosters_path = multiweek_lake.clean_file_path("weekly_rosters", "roster_weekly_2025.parquet")
    on_reserve = (pl.col("week") == 19) & pl.col("gsis_id").is_in(["00-BUFQB1", "00-BUFQB2"])
    pl.read_parquet(rosters_path).with_columns(
        pl.when(on_reserve).then(pl.lit("RES")).otherwise(pl.col("status")).alias("status")
    ).write_parquet(rosters_path)
    assert build_core_tables(multiweek_lake).published
    assert build_feature_tables(multiweek_lake).published

    team_features = pl.read_parquet(multiweek_lake.features_dir / "team_game_features.parquet")
    player_features = pl.read_parquet(multiweek_lake.features_dir / "player_game_features.parquet")
    buf_game = (pl.col("game_id") == "2025_19_BUF_KC") & (pl.col("team") == "BUF")
    assert team_features.filter(buf_game)["projected_starting_qb_id"].to_list() == [None]
    assert player_features.filter(buf_game & pl.col("is_projected_starting_qb")).height == 0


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
    assert build_core_tables(multiweek_lake).published
    assert build_feature_tables(multiweek_lake).published

    player_features = pl.read_parquet(multiweek_lake.features_dir / "player_game_features.parquet")
    kc_rbs = player_features.filter(
        (pl.col("game_id") == "2025_02_BUF_KC") & (pl.col("team") == "KC") & (pl.col("classic_position") == "RB")
    ).sort("position_order_rank")
    assert kc_rbs.select("gsis_id", "is_listed_starter", "higher_ranked_teammate_out_or_doubtful").rows() == [
        ("00-KCRB2", True, False),
        ("00-KCRB1", False, False),
    ]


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
    assert build_core_tables(multiweek_lake).published
    assert build_feature_tables(multiweek_lake).published

    player_features = pl.read_parquet(multiweek_lake.features_dir / "player_game_features.parquet")
    kc_wrs = player_features.filter(
        (pl.col("game_id") == "2025_02_BUF_KC") & (pl.col("team") == "KC") & (pl.col("classic_position") == "WR")
    ).sort("position_order_rank")
    assert kc_wrs["gsis_id"].to_list() == ["00-KCWR2", "00-KCWR1"]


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
    assert build_core_tables(multiweek_lake).published
    assert build_feature_tables(multiweek_lake).published

    week_2 = pl.read_parquet(multiweek_lake.features_dir / "player_game_features.parquet").filter(
        pl.col("game_id") == "2025_02_BUF_KC"
    )
    vacated = dict(zip(week_2["gsis_id"], week_2["same_position_vacated_snap_share_l4"], strict=True))
    assert (vacated["00-KCWR1"], vacated["00-KCRB2"]) == pytest.approx((0.5, 0.0))


def test_fantasy_points_over_expected_takes_the_actual_points_from_ffverse_too(multiweek_lake: LakeStore):
    expected_points_path = multiweek_lake.clean_file_path("expected_fantasy_points_week", "ep_weekly_2025.parquet")
    ffverse_counts_one_more_passing_yard = pl.col("player_id") == "00-KCQB1"
    pl.read_parquet(expected_points_path).with_columns(
        pl.when(ffverse_counts_one_more_passing_yard)
        .then(pl.col("total_fantasy_points") + 0.04)
        .otherwise(pl.col("total_fantasy_points"))
        .alias("total_fantasy_points")
    ).write_parquet(expected_points_path)
    assert build_core_tables(multiweek_lake).published
    assert build_feature_tables(multiweek_lake).published

    player_features = pl.read_parquet(multiweek_lake.features_dir / "player_game_features.parquet")
    kc_qb1_wk3 = player_features.filter(
        (pl.col("game_id") == "2025_03_KC_BUF") & (pl.col("gsis_id") == "00-KCQB1")
    ).row(0, named=True)
    assert kc_qb1_wk3["prior_games_with_expected_fantasy_points_l8"] == 1
    assert kc_qb1_wk3["fantasy_points_over_expected_l8"] == pytest.approx(19.0 + 0.04 - 18.5)


class IngestedBuilds(NamedTuple):
    before_features: IngestedLake
    with_features: IngestedLake


@pytest.fixture(scope="module")
def ingested_builds(tmp_path_factory: pytest.TempPathFactory, multiweek_build: LakeStore) -> IngestedBuilds:
    root = tmp_path_factory.mktemp("ingested")
    repo_datasets = yaml.safe_load(REPO_CATALOG.read_text(encoding="utf-8"))["datasets"]
    datasets: dict[str, dict] = {}
    for dataset_dir in sorted(path for path in multiweek_build.clean_dir.iterdir() if path.is_dir()):
        datasets[dataset_dir.name] = {**repo_datasets[dataset_dir.name], "release": dataset_dir.name}
        shutil.copytree(dataset_dir, root / "upstream" / dataset_dir.name)
    datasets["depth_charts_week"]["max_season"] = None
    catalog_path = root / "datasets.yml"
    catalog_path.write_text(yaml.safe_dump({"default_repo": "example/repo", "datasets": datasets}), encoding="utf-8")

    before_features = IngestedLake(LakeStore(root / "before_features"), root / "upstream", catalog_path)
    run_update(load_catalog(catalog_path), LocalFolderSource(before_features.upstream_dir), before_features.lake)
    assert build_core_tables(before_features.lake).published
    with_features = IngestedLake(LakeStore(root / "with_features"), before_features.upstream_dir, catalog_path)
    shutil.copytree(before_features.lake.root_dir, with_features.lake.root_dir)
    assert build_feature_tables(with_features.lake).published
    return IngestedBuilds(before_features, with_features)


@pytest.fixture
def lake_before_features(tmp_path: Path, ingested_builds: IngestedBuilds) -> IngestedLake:
    return ingested_builds.before_features.copy_to(tmp_path)


@pytest.fixture
def ingested_lake(tmp_path: Path, ingested_builds: IngestedBuilds) -> IngestedLake:
    return ingested_builds.with_features.copy_to(tmp_path)


def published_features(lake: LakeStore) -> dict[Path, str]:
    manifests = [lake.manifest_dir / name for name in ("features_state.json", "features_quality_report.json")]
    return checksums_of_files_under(lake.features_dir) | {path: compute_file_sha256(path) for path in manifests}


def _change_a_total_line_upstream(upstream_dir: Path) -> None:
    games_path = upstream_dir / "schedules" / "games.parquet"
    pl.read_parquet(games_path).with_columns(
        pl.when(pl.col("game_id") == "2025_04_KC_MIA")
        .then(pl.col("total_line") + 1.0)
        .otherwise(pl.col("total_line"))
        .alias("total_line")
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


def test_a_dry_run_of_build_features_publishes_nothing(
    lake_before_features: IngestedLake, run_cli: Callable[..., CliResult]
):
    lake = lake_before_features.lake
    files_before = checksums_of_files_under(lake.root_dir)
    assert run_cli(lake.root_dir, "gold", "build", "features", "--dry-run").exit_code == 0
    assert checksums_of_files_under(lake.root_dir) == files_before
    assert not lake.features_dir.exists()


def test_sync_builds_no_features_until_build_features_has_run(
    lake_before_features: IngestedLake, run_cli: Callable[..., CliResult]
):
    lake = lake_before_features.lake
    sync = run_cli(
        lake.root_dir, "sync", *lake_before_features.catalog_option, source_dir=lake_before_features.upstream_dir
    )
    assert sync.exit_code == 0
    assert not lake.features_dir.exists()


def test_a_published_feature_build_verifies_and_can_be_queried(
    lake_before_features: IngestedLake, run_cli: Callable[..., CliResult]
):
    lake, catalog_option = lake_before_features.lake, lake_before_features.catalog_option
    assert run_cli(lake.root_dir, "gold", "build", "features").exit_code == 0
    assert features_needs_rebuild(lake) is None
    status = run_cli(lake.root_dir, "status", *catalog_option)
    assert status.exit_code == 0
    assert all(table_name in status.stdout for table_name in FEATURE_TABLE_NAMES)
    assert run_cli(lake.root_dir, "verify", *catalog_option, "--deep").exit_code == 0

    with connect_lake(lake.root_dir) as connection:
        row_counts = {
            table_name: run_read_only_query(connection, f"SELECT count(*) FROM gold.{table_name}").rows[0][0]
            for table_name in FEATURE_TABLE_NAMES
        }
        profile = profile_table(connection, "gold.player_game_features", ["realized_draftkings_offense_points"])
    assert row_counts == {table_name: record.rows for table_name, record in lake.load_features_state().tables.items()}
    seasons = sorted(read_features(lake, "player_game_features")["season"].unique())
    assert [entry.season for entry in profile.entries] == seasons


def test_a_feature_rebuild_from_the_same_core_writes_the_same_files(
    ingested_lake: IngestedLake, run_cli: Callable[..., CliResult]
):
    lake = ingested_lake.lake
    published = checksums_of_files_under(lake.features_dir)
    assert run_cli(lake.root_dir, "gold", "build", "features").exit_code == 0
    assert checksums_of_files_under(lake.features_dir) == published


def test_build_core_puts_back_a_damaged_core_file_and_the_features_stay_current(
    ingested_lake: IngestedLake, run_cli: Callable[..., CliResult]
):
    lake, catalog_option = ingested_lake.lake, ingested_lake.catalog_option
    features_run_id = lake.load_features_state().run_id
    game_path = lake.core_dir / "game.parquet"
    recorded_game_sha256 = lake.load_core_state().tables["game"].files[lake.relative_posix_path(game_path)]
    pl.read_parquet(game_path).write_parquet(game_path, compression="uncompressed")
    assert compute_file_sha256(game_path) != recorded_game_sha256
    assert run_cli(lake.root_dir, "verify", *catalog_option).exit_code == 1
    assert "silver/nfl/game.parquet" in run_cli(lake.root_dir, "status", *catalog_option).stdout
    assert features_needs_rebuild(lake) is None

    assert run_cli(lake.root_dir, "silver", "build", "nfl").exit_code == 0
    assert compute_file_sha256(game_path) == recorded_game_sha256
    assert run_cli(lake.root_dir, "verify", *catalog_option).exit_code == 0
    assert run_cli(lake.root_dir, "snapshot", "create").exit_code == 0
    assert run_cli(lake.root_dir, "sync", *catalog_option, source_dir=ingested_lake.upstream_dir).exit_code == 0
    assert lake.load_features_state().run_id == features_run_id


def test_features_behind_core_fail_verify_and_snapshot_until_sync_rebuilds_them(
    ingested_lake: IngestedLake, run_cli: Callable[..., CliResult]
):
    lake, catalog_option, upstream_dir = ingested_lake.lake, ingested_lake.catalog_option, ingested_lake.upstream_dir
    _change_a_total_line_upstream(upstream_dir)
    assert run_cli(lake.root_dir, "bronze", "ingest", *catalog_option, source_dir=upstream_dir).exit_code == 0
    assert run_cli(lake.root_dir, "silver", "build", "nfl").exit_code == 0
    assert features_needs_rebuild(lake) is not None
    assert run_cli(lake.root_dir, "verify", *catalog_option).exit_code == 1
    assert "silver/nfl/game.parquet" in run_cli(lake.root_dir, "status", *catalog_option).stdout
    assert run_cli(lake.root_dir, "snapshot", "create").exit_code == 1
    assert list_snapshots(lake).records == []

    assert run_cli(lake.root_dir, "sync", *catalog_option, "--dry-run", source_dir=upstream_dir).exit_code == 0
    assert run_cli(lake.root_dir, "sync", *catalog_option, source_dir=upstream_dir).exit_code == 0
    assert features_needs_rebuild(lake) is None


def test_an_interrupted_feature_publish_is_put_back(ingested_lake: IngestedLake, run_cli: Callable[..., CliResult]):
    lake = ingested_lake.lake
    published = checksums_of_files_under(lake.features_dir)
    shutil.move(lake.features_dir, lake.features_backup_dir)
    sync = run_cli(lake.root_dir, "sync", *ingested_lake.catalog_option, source_dir=ingested_lake.upstream_dir)
    assert sync.exit_code == 0
    assert checksums_of_files_under(lake.features_dir) == published
    assert not lake.features_backup_dir.exists()
    assert any(lake.features_backup_dir.name in line for line in sync.stderr.splitlines())


def test_a_dry_run_of_sync_after_an_interrupted_core_publish_says_update_puts_it_back_and_exits_as_sync_does(
    ingested_lake: IngestedLake, run_cli: Callable[..., CliResult]
):
    lake, catalog_option, upstream_dir = ingested_lake.lake, ingested_lake.catalog_option, ingested_lake.upstream_dir
    features_run_id = lake.load_features_state().run_id
    shutil.move(lake.core_dir, lake.core_backup_dir)
    files_before = checksums_of_files_under(lake.root_dir)
    dry_run = run_cli(lake.root_dir, "sync", *catalog_option, "--dry-run", source_dir=upstream_dir)
    assert dry_run.exit_code == 0
    assert lake.core_backup_dir.name in dry_run.stdout
    assert checksums_of_files_under(lake.root_dir) == files_before
    sync_run = run_cli(lake.root_dir, "sync", *catalog_option, source_dir=upstream_dir)
    assert sync_run.exit_code == 0
    assert not lake.core_backup_dir.exists()
    assert lake.load_features_state().run_id == features_run_id

    _add_a_game_played_today_missing_from_feeds(upstream_dir)
    assert run_cli(lake.root_dir, "sync", *catalog_option, source_dir=upstream_dir).exit_code == 3
    shutil.move(lake.core_dir, lake.core_backup_dir)
    dry_run_exit_code = run_cli(lake.root_dir, "sync", *catalog_option, "--dry-run", source_dir=upstream_dir).exit_code
    assert dry_run_exit_code == run_cli(lake.root_dir, "sync", *catalog_option, source_dir=upstream_dir).exit_code == 3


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
    assert features_needs_rebuild(lake, after_recovery=True) is None
    lake.save_features_state(lake.load_features_state().model_copy(update={"code_sha256": "a" * 64}))
    status_with_features_of_other_code = run_cli(lake.root_dir, "status", *ingested_lake.catalog_option)
    assert "--dry-run" not in status_with_features_of_other_code.stdout
    (lake.manifest_dir / "features_state.json").write_text("{", encoding="utf-8")
    status = run_cli(lake.root_dir, "status", *ingested_lake.catalog_option)
    assert status.exit_code == 0
    assert "manifest/core_state.json" in status.stdout and "manifest/features_state.json" in status.stdout


def test_sync_keeps_the_features_current_while_the_core_build_waits_for_a_recent_game(
    ingested_lake: IngestedLake, run_cli: Callable[..., CliResult]
):
    lake, catalog_option, upstream_dir = ingested_lake.lake, ingested_lake.catalog_option, ingested_lake.upstream_dir
    _change_a_total_line_upstream(upstream_dir)
    assert run_cli(lake.root_dir, "bronze", "ingest", *catalog_option, source_dir=upstream_dir).exit_code == 0
    assert run_cli(lake.root_dir, "silver", "build", "nfl").exit_code == 0
    assert features_needs_rebuild(lake) is not None
    _add_a_game_played_today_missing_from_feeds(upstream_dir)
    assert run_cli(lake.root_dir, "sync", *catalog_option, source_dir=upstream_dir).exit_code == 3
    assert features_needs_rebuild(lake) is None
    assert run_cli(lake.root_dir, "sync", *catalog_option, "--dry-run", source_dir=upstream_dir).exit_code == 3

    (lake.features_dir / "team_game_features.parquet").write_bytes(b"damaged")
    assert "gold/features/team_game_features.parquet" in run_cli(lake.root_dir, "status", *catalog_option).stdout
    assert run_cli(lake.root_dir, "sync", *catalog_option, source_dir=upstream_dir).exit_code == 3
    assert features_needs_rebuild(lake) is None

    (lake.core_dir / "game.parquet").unlink()
    assert run_cli(lake.root_dir, "sync", *catalog_option, "--dry-run", source_dir=upstream_dir).exit_code == 1


def test_a_damaged_core_blocks_the_feature_build(ingested_lake: IngestedLake, run_cli: Callable[..., CliResult]):
    lake = ingested_lake.lake
    published = published_features(lake)
    player_game_path = lake.core_dir / "player_game.parquet"
    player_games = pl.read_parquet(player_game_path)
    player_games.head(player_games.height - 1).write_parquet(player_game_path)
    assert run_cli(lake.root_dir, "gold", "build", "features").exit_code == 1
    assert published_features(lake) == published


def test_a_snapshot_records_the_code_each_layer_was_built_by(
    ingested_lake: IngestedLake, run_cli: Callable[..., CliResult]
):
    lake = ingested_lake.lake
    lake.save_core_state(lake.load_core_state().model_copy(update={"code_sha256": "a" * 64}))
    features_state = lake.load_features_state()
    assert run_cli(lake.root_dir, "snapshot", "create", "--name", "both_layers").exit_code == 0
    [record] = list_snapshots(lake).records
    assert (record.code_sha256, record.features_code_sha256) == ("a" * 64, features_state.code_sha256)
    verify = run_cli(lake.root_dir, "verify", *ingested_lake.catalog_option, "--snapshot", "both_layers", "--deep")
    assert verify.exit_code == 0
    with connect_lake(lake.root_dir, snapshot="both_layers") as connection:
        counted = run_read_only_query(connection, "SELECT count(*) FROM gold.player_game_features").rows
    assert counted == ((features_state.tables["player_game_features"].rows,),)


def test_verify_refuses_feature_tables_other_code_or_draftkings_rules_built_until_build_features_rebuilds_them(
    ingested_lake: IngestedLake, run_cli: Callable[..., CliResult]
):
    lake, catalog_option = ingested_lake.lake, ingested_lake.catalog_option
    built_here = lake.load_features_state()
    assert run_cli(lake.root_dir, "verify", *catalog_option).exit_code == 0
    for recorded in ("code_sha256", "draftkings_sha256"):
        lake.save_features_state(built_here.model_copy(update={recorded: "a" * 64}))
        assert run_cli(lake.root_dir, "verify", *catalog_option).exit_code == 1, recorded
    assert run_cli(lake.root_dir, "snapshot", "create", "--name", "of_other_rules").exit_code == 0
    assert run_cli(lake.root_dir, "verify", *catalog_option, "--snapshot", "of_other_rules").exit_code == 0
    assert run_cli(lake.root_dir, "gold", "build", "features").exit_code == 0
    assert run_cli(lake.root_dir, "verify", *catalog_option).exit_code == 0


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


@pytest.mark.parametrize(
    "edited_column",
    [
        pl.col("total_line") * (1 + 1e-15),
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
    features_state = multiweek_lake.load_features_state()
    team_record = features_state.tables["team_game_features"]
    edited_files = {rel_path: compute_file_sha256(team_path) for rel_path in team_record.files}
    edited_tables = {
        **features_state.tables,
        "team_game_features": team_record.model_copy(update={"files": edited_files}),
    }
    multiweek_lake.save_features_state(features_state.model_copy(update={"tables": edited_tables}))
    assert features_needs_rebuild(multiweek_lake) is None

    for dry_run in (True, False):
        with pytest.raises(FeaturesBuildFailed):
            build_feature_tables(multiweek_lake, dry_run=dry_run)
        assert team_path.read_bytes() == edited_bytes

    multiweek_lake.save_features_state(
        multiweek_lake.load_features_state().model_copy(update={"duckdb_version": "1.5.6"})
    )
    assert build_feature_tables(multiweek_lake).published
    assert team_path.read_bytes() != edited_bytes


def test_a_change_to_only_the_core_tables_the_features_do_not_read_leaves_them_current(multiweek_lake: LakeStore):
    published = {
        name: compute_file_sha256(multiweek_lake.features_dir / f"{name}.parquet") for name in FEATURE_TABLE_NAMES
    }

    core_state = multiweek_lake.load_core_state()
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
    multiweek_lake.save_core_state(core_state.model_copy(update={"tables": {**core_state.tables, **emptied_tables}}))

    assert features_needs_rebuild(multiweek_lake) is None
    assert build_feature_tables(multiweek_lake).published
    rebuilt = {
        name: compute_file_sha256(multiweek_lake.features_dir / f"{name}.parquet") for name in FEATURE_TABLE_NAMES
    }
    assert rebuilt == published


def test_feature_tables_pass_the_vocabulary_audit_with_no_baseline_entries(league_build: LeagueBuild):
    report = audit_lake_vocabulary(league_build.lake.root_dir, schemas=("gold",))
    assert report.passed
    assert report.findings == ()
    assert report.unexpected == ()
    assert report.baseline == ()
    assert report.stale_baseline == ()
