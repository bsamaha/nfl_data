"""Classic feature tables: time-travel zero-leakage, row-order invariance, checks, CLI, and snapshots."""

from __future__ import annotations

import os
import re
import shutil
from datetime import UTC, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import duckdb
import polars as pl
import pytest
import yaml

from nfl_lake.checks import run_checks
from nfl_lake.cli import main
from nfl_lake.core import build_core_tables
from nfl_lake.features import (
    FEATURE_TABLE_NAMES,
    FeaturesBuildFailed,
    build_feature_tables,
    build_feature_validation_checks,
    features_needs_rebuild,
    verify_feature_tables,
)
from nfl_lake.query import connect_lake, profile_table, run_read_only_query
from nfl_lake.store import LakeStore, compute_file_sha256, list_snapshots, recover_interrupted_features_publish


def _words(text: str) -> list[str]:
    return text.split()


def _filler(column_names: str, value: object, row_count: int) -> dict[str, list[object]]:
    return {column_name: [value] * row_count for column_name in _words(column_names)}


def _write_clean_parquet(lake: LakeStore, dataset_name: str, filename: str, frame: pl.DataFrame) -> Path:
    dest = lake.clean_file_path(dataset_name, filename)
    dest.parent.mkdir(parents=True, exist_ok=True)
    frame.write_parquet(dest)
    return dest


def _run_cli(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    lake_root: Path,
    *args: str,
    source_dir: Path | None = None,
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
    _write_clean_parquet(
        lake,
        "schedules",
        "games.parquet",
        pl.DataFrame(
            games,
            schema=_words(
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
            *[pl.lit("x").alias(col) for col in _words("weekday home_coach away_coach referee old_game_id pfr espn")],
            *[
                pl.lit(0).alias(col)
                for col in _words(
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
    _write_clean_parquet(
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

    _write_clean_parquet(
        lake,
        "stats_team_week",
        "stats_team_week_2025.parquet",
        pl.DataFrame(
            team_records,
            schema=_words(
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
                for col in _words(
                    """def_tds special_teams_tds fumble_recovery_tds fumble_recovery_opp
                    rushing_2pt_conversions receiving_2pt_conversions def_2pt_made def_safeties
                    def_sacks def_punt_blocks def_pat_blocks def_fg_blocks"""
                )
            ],
        ),
    )

    display_by_id = {spec[0]: spec[1] for spec in player_specs}
    _write_clean_parquet(
        lake,
        "stats_player_week",
        "stats_player_week_2025.parquet",
        pl.DataFrame(
            player_records,
            schema=_words(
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
                for col in _words(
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

    _write_clean_parquet(
        lake,
        "snap_counts",
        "snap_counts_2025.parquet",
        pl.DataFrame(
            snap_records,
            schema=_words("game_id season team opponent pfr_player_id position offense_snaps offense_pct"),
            orient="row",
        ).with_columns(
            pl.col("pfr_player_id").alias("player"),
            pl.lit(0).alias("defense_snaps"),
            pl.lit(0.0).alias("defense_pct"),
            pl.lit(0).alias("st_snaps"),
            pl.lit(0.0).alias("st_pct"),
        ),
    )

    _write_clean_parquet(
        lake,
        "pbp",
        "play_by_play_2025.parquet",
        pl.DataFrame(
            pbp_records,
            schema=_words(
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
            (pl.col("pass_touchdown") + pl.col("rush_touchdown")).alias("touchdown"),
            pl.lit(0.15).alias("epa"),
            pl.lit(1.5).alias("pass_oe"),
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
    _write_clean_parquet(
        lake,
        "weekly_rosters",
        "roster_weekly_2025.parquet",
        pl.DataFrame(
            r_rows,
            schema=_words(
                """season week game_type team gsis_id espn_id full_name pfr_id position depth_chart_position
                status status_description_abbr jersey_number sleeper_id yahoo_id"""
            ),
            orient="row",
        ),
    )

    _write_clean_parquet(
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
    _write_clean_parquet(
        lake,
        "depth_charts_week",
        "depth_charts_2025.parquet",
        pl.DataFrame(
            dc_week_rows,
            schema=_words(
                "season club_code week game_type depth_team formation depth_position gsis_id jersey_number position full_name"
            ),
            orient="row",
        ).with_columns(
            pl.col("season").cast(pl.Int32),
            pl.col("week").cast(pl.Int32),
            *[pl.lit("x").alias(col) for col in _words("last_name first_name football_name elias_id")],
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
    _write_clean_parquet(
        lake,
        "depth_charts_snapshot",
        "depth_charts_2025.parquet",
        pl.DataFrame(
            snap_dc_rows,
            schema=_words(
                "dt team gsis_id espn_id player_name pos_grp_id pos_grp pos_id pos_name pos_abb pos_slot pos_rank"
            ),
            orient="row",
        ),
    )

    _write_clean_parquet(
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
                **_filler(
                    """avg_time_to_throw avg_completed_air_yards avg_intended_air_yards avg_air_yards_differential
                    max_completed_air_distance avg_air_yards_to_sticks completion_percentage_above_expectation
                    avg_air_distance max_air_distance""",
                    2.4,
                    1,
                ),
            }
        ),
    )
    _write_clean_parquet(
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
                **_filler(
                    """efficiency avg_time_to_los expected_rush_yards rush_yards_over_expected
                    rush_yards_over_expected_per_att rush_pct_over_expected""",
                    0.5,
                    1,
                ),
            }
        ),
    )
    _write_clean_parquet(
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
                **_filler(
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
        _write_clean_parquet(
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
                    **_filler(stat_cols, 0.2, 1),
                }
            ),
        )

    _write_clean_parquet(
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
                **_filler(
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


def _truncate_core_at_cutoff(
    src_lake: LakeStore,
    dst_lake: LakeStore,
    cutoff_utc: datetime,
    target_season: int,
    target_week: int,
) -> None:
    dst_core = dst_lake.core_dir
    dst_core.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(src_lake.core_dir / "player.parquet", dst_core / "player.parquet")

    games = pl.read_parquet(src_lake.core_dir / "game.parquet").filter(
        (pl.col("season") < target_season) | ((pl.col("season") == target_season) & (pl.col("week") <= target_week))
    )
    at_or_after = pl.col("kickoff_utc") >= cutoff_utc
    games = games.with_columns(
        pl.when(at_or_after).then(pl.lit(None, dtype=pl.Int64)).otherwise(pl.col("home_score")).alias("home_score"),
        pl.when(at_or_after).then(pl.lit(None, dtype=pl.Int64)).otherwise(pl.col("away_score")).alias("away_score"),
        pl.when(at_or_after).then(pl.lit(None, dtype=pl.Int64)).otherwise(pl.col("result")).alias("result"),
        pl.when(at_or_after).then(pl.lit(None, dtype=pl.Int64)).otherwise(pl.col("total")).alias("total"),
        pl.when(at_or_after).then(pl.lit(None, dtype=pl.Int64)).otherwise(pl.col("overtime")).alias("overtime"),
        pl.when(at_or_after)
        .then(pl.lit(None, dtype=pl.Boolean))
        .otherwise(pl.col("box_scores_add_up"))
        .alias("box_scores_add_up"),
        pl.when(at_or_after).then(pl.lit(None, dtype=pl.Int64)).otherwise(pl.col("temp")).alias("temp"),
        pl.when(at_or_after).then(pl.lit(None, dtype=pl.Int64)).otherwise(pl.col("wind")).alias("wind"),
        pl.when(at_or_after).then(pl.lit("00-PREGAME-DUMMY")).otherwise(pl.col("home_qb_id")).alias("home_qb_id"),
        pl.when(at_or_after).then(pl.lit("00-PREGAME-DUMMY")).otherwise(pl.col("away_qb_id")).alias("away_qb_id"),
    )
    games.write_parquet(dst_core / "game.parquet")
    kept_played_ids = set(games.filter(pl.col("home_score").is_not_null())["game_id"].to_list())

    pl.read_parquet(src_lake.core_dir / "team_game.parquet").filter(
        pl.col("game_id").is_in(kept_played_ids)
    ).write_parquet(dst_core / "team_game.parquet")

    pl.read_parquet(src_lake.core_dir / "player_game.parquet").filter(
        pl.col("game_id").is_in(kept_played_ids)
    ).write_parquet(dst_core / "player_game.parquet")

    dst_play_dir = dst_core / "play"
    dst_play_dir.mkdir(parents=True, exist_ok=True)
    for play_file in sorted((src_lake.core_dir / "play").glob("*.parquet")):
        pl.read_parquet(play_file).filter(pl.col("game_id").is_in(kept_played_ids)).write_parquet(
            dst_play_dir / play_file.name
        )

    pwa = pl.read_parquet(src_lake.core_dir / "player_week_availability.parquet").filter(
        (pl.col("season") < target_season) | ((pl.col("season") == target_season) & (pl.col("week") <= target_week))
    )
    is_target_week = (pl.col("season") == target_season) & (pl.col("week") == target_week)
    pwa = pwa.with_columns(
        pl.when(is_target_week & (pl.col("roster_status") == "INA"))
        .then(pl.lit("ACT"))
        .otherwise(pl.col("roster_status"))
        .alias("roster_status")
    )
    pwa.write_parquet(dst_core / "player_week_availability.parquet")

    kept_scheduled_ids = set(games["game_id"].to_list())
    gdc = pl.read_parquet(src_lake.core_dir / "game_depth_chart.parquet").filter(
        pl.col("game_id").is_in(kept_scheduled_ids)
        & (pl.col("snapshot_utc").is_null() | (pl.col("snapshot_utc") < cutoff_utc))
    )
    gdc.write_parquet(dst_core / "game_depth_chart.parquet")

    shutil.copyfile(src_lake.core_dir / "depth_chart_snapshot.parquet", dst_core / "depth_chart_snapshot.parquet")
    shutil.copyfile(src_lake.core_dir / "depth_chart_week.parquet", dst_core / "depth_chart_week.parquet")


def test_time_travel_zero_leakage_across_weekly_and_snapshot_eras(tmp_path: Path):
    full_lake = LakeStore(tmp_path / "full_lake")
    _populate_multiweek_lake(full_lake)
    full_summary = build_feature_tables(full_lake)
    assert full_summary.published

    full_tf = pl.read_parquet(full_lake.features_dir / "team_game_features.parquet")
    full_pf = pl.read_parquet(full_lake.features_dir / "player_game_features.parquet")

    tf_feature_cols = [c for c in full_tf.columns if not c.startswith("target_") and c != "is_played"]
    pf_feature_cols = [
        c for c in full_pf.columns if not c.startswith("target_") and c not in ("is_played", "in_player_game")
    ]

    cutoffs = [
        ("wk2_weekly", datetime(2025, 9, 14, 17, 0, tzinfo=UTC), 2025, 2),
        ("wk3_snapshot", datetime(2025, 9, 21, 17, 0, tzinfo=UTC), 2025, 3),
    ]
    for label, cutoff_utc, season, week in cutoffs:
        trunc_lake = LakeStore(tmp_path / f"trunc_{label}")
        _truncate_core_at_cutoff(full_lake, trunc_lake, cutoff_utc, season, week)
        trunc_summary = build_feature_tables(trunc_lake)
        assert trunc_summary.published

        trunc_tf = pl.read_parquet(trunc_lake.features_dir / "team_game_features.parquet")
        trunc_pf = pl.read_parquet(trunc_lake.features_dir / "player_game_features.parquet")

        expected_tf = full_tf.filter((pl.col("season") == season) & (pl.col("week") == week)).sort("game_id", "team")
        actual_tf = trunc_tf.filter((pl.col("season") == season) & (pl.col("week") == week)).sort("game_id", "team")
        assert actual_tf.height > 0
        assert actual_tf["is_played"].to_list() == [False] * actual_tf.height
        assert actual_tf.select(tf_feature_cols).equals(expected_tf.select(tf_feature_cols), null_equal=True)

        expected_pf = full_pf.filter((pl.col("season") == season) & (pl.col("week") == week)).sort("game_id", "gsis_id")
        actual_pf = trunc_pf.filter((pl.col("season") == season) & (pl.col("week") == week)).sort("game_id", "gsis_id")
        assert actual_pf.height > 0
        assert actual_pf["is_played"].to_list() == [False] * actual_pf.height
        assert actual_pf.select(pf_feature_cols).equals(expected_pf.select(pf_feature_cols), null_equal=True)


def test_row_order_invariance(tmp_path: Path):
    base_lake = LakeStore(tmp_path / "base_lake")
    _populate_multiweek_lake(base_lake)
    build_feature_tables(base_lake)

    shuffled_lake = LakeStore(tmp_path / "shuffled_lake")
    shuffled_lake.core_dir.mkdir(parents=True, exist_ok=True)
    for parquet_file in sorted(base_lake.core_dir.rglob("*.parquet")):
        rel = parquet_file.relative_to(base_lake.core_dir)
        dest = shuffled_lake.core_dir / rel
        dest.parent.mkdir(parents=True, exist_ok=True)
        pl.read_parquet(parquet_file).reverse().write_parquet(dest)

    build_feature_tables(shuffled_lake)
    for name in FEATURE_TABLE_NAMES:
        base_df = pl.read_parquet(base_lake.features_dir / f"{name}.parquet")
        shuf_df = pl.read_parquet(shuffled_lake.features_dir / f"{name}.parquet")
        assert shuf_df.equals(base_df, null_equal=True)


def test_vacated_opportunity_expected_qb_ina_and_unplayed_slate_semantics(tmp_path: Path):
    lake = LakeStore(tmp_path / "lake")
    _populate_multiweek_lake(lake)
    build_feature_tables(lake)

    tf = pl.read_parquet(lake.features_dir / "team_game_features.parquet")
    pf = pl.read_parquet(lake.features_dir / "player_game_features.parquet")

    kc_wk2_tf = tf.filter((pl.col("game_id") == "2025_02_BUF_KC") & (pl.col("team") == "KC")).row(0, named=True)
    assert kc_wk2_tf["expected_starting_qb_id"] == "00-KCQB2"
    assert kc_wk2_tf["is_expected_qb_change"] is True

    buf_wk2_tf = tf.filter((pl.col("game_id") == "2025_02_BUF_KC") & (pl.col("team") == "BUF")).row(0, named=True)
    assert buf_wk2_tf["opp_is_expected_qb_change"] is True

    kc_rb2_wk2 = pf.filter((pl.col("game_id") == "2025_02_BUF_KC") & (pl.col("gsis_id") == "00-KCRB2")).row(
        0, named=True
    )
    assert kc_rb2_wk2["team_vacated_carry_share_l4"] > 0.8
    assert kc_rb2_wk2["team_vacated_target_share_l4"] > 0.1
    assert kc_rb2_wk2["same_position_vacated_snap_share_l4"] == pytest.approx(1.0)
    assert kc_rb2_wk2["higher_ranked_teammate_out_or_doubtful"] is True

    kc_rb1_wk2 = pf.filter((pl.col("game_id") == "2025_02_BUF_KC") & (pl.col("gsis_id") == "00-KCRB1")).row(
        0, named=True
    )
    assert kc_rb1_wk2["team_vacated_carry_share_l4"] == pytest.approx(2 / 24)
    assert kc_rb1_wk2["same_position_vacated_snap_share_l4"] == pytest.approx(0.0)
    assert kc_rb1_wk2["target_draftkings_offense_points"] == pytest.approx(0.0)
    assert kc_rb1_wk2["target_played_offense_snap"] is False

    kc_wr2_wk2 = pf.filter((pl.col("game_id") == "2025_02_BUF_KC") & (pl.col("gsis_id") == "00-KCWR2")).row(
        0, named=True
    )
    assert kc_wr2_wk2["on_active_roster"] is True
    assert kc_wr2_wk2["in_player_game"] is False
    assert kc_wr2_wk2["target_draftkings_offense_points"] == pytest.approx(0.0)

    buf_wr1_wk2 = pf.filter((pl.col("game_id") == "2025_02_BUF_KC") & (pl.col("gsis_id") == "00-BUFWR1")).row(
        0, named=True
    )
    assert buf_wr1_wk2["is_resting_veteran"] is True

    kc_wr1_wk3 = pf.filter((pl.col("game_id") == "2025_03_KC_BUF") & (pl.col("gsis_id") == "00-KCWR1")).row(
        0, named=True
    )
    assert kc_wr1_wk3["depth_source_kind"] == "snapshot"
    assert kc_wr1_wk3["prior_played_games_l8"] == 2
    assert kc_wr1_wk3["receiving_target_share_l8"] == pytest.approx(17 / 30)

    unplayed_pf = pf.filter(pl.col("game_id").is_in(["2025_04_KC_MIA", "2025_19_BUF_KC"]))
    assert unplayed_pf.height == 28
    assert set(unplayed_pf["game_type"].to_list()) == {"REG", "WC"}
    for col in unplayed_pf.columns:
        if col.startswith("target_") or col == "in_player_game":
            assert unplayed_pf[col].null_count() == unplayed_pf.height
    kc_wr1_wk4 = unplayed_pf.filter((pl.col("game_id") == "2025_04_KC_MIA") & (pl.col("gsis_id") == "00-KCWR1")).row(
        0, named=True
    )
    assert kc_wr1_wk4["draftkings_offense_points_l3"] is not None
    assert kc_wr1_wk4["draftkings_offense_points_season"] is not None


def test_player_traded_before_his_old_team_redraws_its_depth_chart_has_one_row(tmp_path: Path):
    lake = LakeStore(tmp_path / "lake")
    _populate_multiweek_lake(lake)
    rosters_path = lake.clean_file_path("weekly_rosters", "roster_weekly_2025.parquet")
    traded_to_nyj = (pl.col("week") == 2) & (pl.col("gsis_id") == "00-BUFWR2")
    pl.read_parquet(rosters_path).with_columns(
        pl.when(traded_to_nyj).then(pl.lit("NYJ")).otherwise(pl.col("team")).alias("team")
    ).write_parquet(rosters_path)
    assert build_core_tables(lake).published
    assert build_feature_tables(lake).published

    pf = pl.read_parquet(lake.features_dir / "player_game_features.parquet")
    week2_rows = pf.filter((pl.col("gsis_id") == "00-BUFWR2") & (pl.col("week") == 2))
    assert week2_rows.select("game_id", "team").rows() == [("2025_02_MIA_NYJ", "NYJ")]


def test_quarterback_traded_before_his_old_team_redraws_its_chart_is_not_its_expected_starter(lake: LakeStore):
    _populate_multiweek_lake(lake)
    rosters_path = lake.clean_file_path("weekly_rosters", "roster_weekly_2025.parquet")
    traded_to_nyj = (pl.col("week") == 19) & (pl.col("gsis_id") == "00-BUFQB1")
    pl.read_parquet(rosters_path).with_columns(
        pl.when(traded_to_nyj).then(pl.lit("NYJ")).otherwise(pl.col("team")).alias("team")
    ).write_parquet(rosters_path)
    assert build_core_tables(lake).published
    assert build_feature_tables(lake).published

    tf = pl.read_parquet(lake.features_dir / "team_game_features.parquet")
    pf = pl.read_parquet(lake.features_dir / "player_game_features.parquet")
    buf_game = (pl.col("game_id") == "2025_19_BUF_KC") & (pl.col("team") == "BUF")
    assert tf.filter(buf_game)["expected_starting_qb_id"].to_list() == ["00-BUFQB2"]
    assert pf.filter(buf_game & pl.col("is_expected_starting_qb"))["gsis_id"].to_list() == ["00-BUFQB2"]


def test_team_whose_charted_quarterbacks_are_all_on_reserve_has_no_expected_starter(lake: LakeStore):
    _populate_multiweek_lake(lake)
    rosters_path = lake.clean_file_path("weekly_rosters", "roster_weekly_2025.parquet")
    on_reserve = (pl.col("week") == 19) & pl.col("gsis_id").is_in(["00-BUFQB1", "00-BUFQB2"])
    pl.read_parquet(rosters_path).with_columns(
        pl.when(on_reserve).then(pl.lit("RES")).otherwise(pl.col("status")).alias("status")
    ).write_parquet(rosters_path)
    assert build_core_tables(lake).published
    assert build_feature_tables(lake).published

    tf = pl.read_parquet(lake.features_dir / "team_game_features.parquet")
    pf = pl.read_parquet(lake.features_dir / "player_game_features.parquet")
    buf_game = (pl.col("game_id") == "2025_19_BUF_KC") & (pl.col("team") == "BUF")
    assert tf.filter(buf_game)["expected_starting_qb_id"].to_list() == [None]
    assert pf.filter(buf_game & pl.col("is_expected_starting_qb")).height == 0


def test_fullback_listed_beside_the_halfback_ranks_behind_him(tmp_path: Path):
    lake = LakeStore(tmp_path / "lake")
    _populate_multiweek_lake(lake)
    depth_path = lake.clean_file_path("depth_charts_week", "depth_charts_2025.parquet")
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
    assert build_core_tables(lake).published
    assert build_feature_tables(lake).published

    pf = pl.read_parquet(lake.features_dir / "player_game_features.parquet")
    kc_rbs = pf.filter(
        (pl.col("game_id") == "2025_02_BUF_KC") & (pl.col("team") == "KC") & (pl.col("classic_position") == "RB")
    ).sort("position_order_rank")
    assert kc_rbs.select("gsis_id", "slot_depth_rank", "higher_ranked_teammate_out_or_doubtful").rows() == [
        ("00-KCRB2", 1, False),
        ("00-KCRB1", 1, False),
    ]


def test_receivers_listed_at_one_depth_rank_are_ordered_by_their_offense_share_before_kickoff(tmp_path: Path):
    lake = LakeStore(tmp_path / "lake")
    _populate_multiweek_lake(lake)
    snaps_path = lake.clean_file_path("snap_counts", "snap_counts_2025.parquet")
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
    depth_path = lake.clean_file_path("depth_charts_week", "depth_charts_2025.parquet")
    kc_week2 = (pl.col("week") == 2) & (pl.col("club_code") == "KC")
    pl.read_parquet(depth_path).with_columns(
        pl.when(kc_week2 & (pl.col("gsis_id") == "00-KCWR2"))
        .then(pl.lit("1"))
        .otherwise(pl.col("depth_team"))
        .alias("depth_team"),
    ).write_parquet(depth_path)
    assert build_core_tables(lake).published
    assert build_feature_tables(lake).published

    pf = pl.read_parquet(lake.features_dir / "player_game_features.parquet")
    kc_wrs = pf.filter(
        (pl.col("game_id") == "2025_02_BUF_KC") & (pl.col("team") == "KC") & (pl.col("classic_position") == "WR")
    ).sort("position_order_rank")
    assert kc_wrs.select("gsis_id", "slot_depth_rank").rows() == [("00-KCWR2", 1), ("00-KCWR1", 1)]


@pytest.mark.parametrize(
    ("week_1_chart_formation", "week_1_chart_position", "week_1_snap_count_position"),
    [("Defense", "CB", "WR"), ("Offense", "WR", "CB")],
)
def test_a_vacated_teammate_with_no_skill_position_on_the_roster_counts_at_his_position_in_that_game(
    tmp_path: Path, week_1_chart_formation: str, week_1_chart_position: str, week_1_snap_count_position: str
):
    """KC's first back, Out in week 2, is a defensive back on the week-1 roster, while upstream labels him a running
    back today. In week 1 he played as a receiver: KC's offensive chart lists him there, or, when only its defensive
    chart lists him, the snap counts do. So his week-1 snaps are vacated for KC's receivers in week 2, not for its
    backs."""
    lake = LakeStore(tmp_path / "lake")
    _populate_multiweek_lake(lake)
    in_week_1 = (pl.col("week") == 1) & (pl.col("gsis_id") == "00-KCRB1")
    rosters_path = lake.clean_file_path("weekly_rosters", "roster_weekly_2025.parquet")
    pl.read_parquet(rosters_path).with_columns(
        pl.when(in_week_1).then(pl.lit("DB")).otherwise(pl.col("position")).alias("position")
    ).write_parquet(rosters_path)
    depth_path = lake.clean_file_path("depth_charts_week", "depth_charts_2025.parquet")
    pl.read_parquet(depth_path).with_columns(
        pl.when(in_week_1).then(pl.lit(week_1_chart_formation)).otherwise(pl.col("formation")).alias("formation"),
        pl.when(in_week_1)
        .then(pl.lit(week_1_chart_position))
        .otherwise(pl.col("depth_position"))
        .alias("depth_position"),
    ).write_parquet(depth_path)
    snaps_path = lake.clean_file_path("snap_counts", "snap_counts_2025.parquet")
    in_the_week_1_snap_counts = (pl.col("game_id") == "2025_01_KC_BUF") & (pl.col("pfr_player_id") == "KCRB1P")
    pl.read_parquet(snaps_path).with_columns(
        pl.when(in_the_week_1_snap_counts)
        .then(pl.lit(week_1_snap_count_position))
        .otherwise(pl.col("position"))
        .alias("position")
    ).write_parquet(snaps_path)
    assert build_core_tables(lake).published
    assert build_feature_tables(lake).published

    week_2 = pl.read_parquet(lake.features_dir / "player_game_features.parquet").filter(
        pl.col("game_id") == "2025_02_BUF_KC"
    )
    vacated = dict(zip(week_2["gsis_id"], week_2["same_position_vacated_snap_share_l4"], strict=True))
    assert (vacated["00-KCWR1"], vacated["00-KCRB2"]) == pytest.approx((1.0, 0.0))


def test_fantasy_points_over_expected_takes_the_actual_points_from_ffverse_too(tmp_path: Path):
    lake = LakeStore(tmp_path / "lake")
    _populate_multiweek_lake(lake)
    expected_points_path = lake.clean_file_path("expected_fantasy_points_week", "ep_weekly_2025.parquet")
    ffverse_counts_one_more_passing_yard = pl.col("player_id") == "00-KCQB1"
    pl.read_parquet(expected_points_path).with_columns(
        pl.when(ffverse_counts_one_more_passing_yard)
        .then(pl.col("total_fantasy_points") + 0.04)
        .otherwise(pl.col("total_fantasy_points"))
        .alias("total_fantasy_points")
    ).write_parquet(expected_points_path)
    assert build_core_tables(lake).published
    assert build_feature_tables(lake).published

    pf = pl.read_parquet(lake.features_dir / "player_game_features.parquet")
    kc_qb1_wk3 = pf.filter((pl.col("game_id") == "2025_03_KC_BUF") & (pl.col("gsis_id") == "00-KCQB1")).row(
        0, named=True
    )
    assert kc_qb1_wk3["prior_exp_fp_games_l8"] == 1
    assert kc_qb1_wk3["fantasy_points_over_expected_l8"] == pytest.approx(19.0 + 0.04 - 18.5)


def _sync_a_new_lake(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> tuple[LakeStore, Path, Path]:
    seed_lake = LakeStore(tmp_path / "seed_lake")
    _populate_multiweek_lake(seed_lake)

    upstream_dir = tmp_path / "upstream"
    repo_catalog = yaml.safe_load((Path(__file__).parents[1] / "catalog" / "datasets.yml").read_text(encoding="utf-8"))
    selected_datasets: dict[str, dict] = {}
    for ds_dir in sorted(seed_lake.clean_dir.iterdir()):
        if not ds_dir.is_dir():
            continue
        ds_name = ds_dir.name
        spec = dict(repo_catalog["datasets"][ds_name])
        spec["release"] = ds_name
        if ds_name == "depth_charts_week":
            spec["max_season"] = None
        selected_datasets[ds_name] = spec
        for clean_file in sorted(ds_dir.glob("*.parquet")):
            dest_up = upstream_dir / ds_name / clean_file.name
            dest_up.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(clean_file, dest_up)

    catalog_path = tmp_path / "datasets.yml"
    catalog_path.write_text(
        yaml.safe_dump({"default_repo": "example/repo", "datasets": selected_datasets}),
        encoding="utf-8",
    )

    lake = LakeStore(tmp_path / "lake")
    code, _, _ = _run_cli(
        monkeypatch, capsys, lake.root_dir, "sync", "--catalog", str(catalog_path), source_dir=upstream_dir
    )
    assert code == 0
    return lake, catalog_path, upstream_dir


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


def test_cli_build_features_query_profile_snapshot_sync_and_recovery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    lake, catalog_path, upstream_dir = _sync_a_new_lake(tmp_path, monkeypatch, capsys)

    code, _, _ = _run_cli(monkeypatch, capsys, lake.root_dir, "build-features", "--dry-run")
    assert code == 0
    assert not lake.features_dir.exists()
    assert lake.load_features_state() is None

    code, _, _ = _run_cli(monkeypatch, capsys, lake.root_dir, "build-features")
    assert code == 0
    features_state = lake.load_features_state()
    assert features_state is not None
    assert set(features_state.tables) == set(FEATURE_TABLE_NAMES)
    assert features_needs_rebuild(lake) is None

    code, _, _ = _run_cli(monkeypatch, capsys, lake.root_dir, "build-features")
    assert code == 0

    code, status_out, _ = _run_cli(monkeypatch, capsys, lake.root_dir, "status", "--catalog", str(catalog_path))
    assert code == 0
    assert "team_game_features" in status_out
    assert "player_game_features" in status_out

    code, _, _ = _run_cli(monkeypatch, capsys, lake.root_dir, "verify", "--catalog", str(catalog_path), "--deep")
    assert code == 0

    with connect_lake(lake.root_dir) as conn:
        q_res = run_read_only_query(conn, "SELECT count(*) AS n FROM features.team_game_features")
        assert q_res.rows == ((12,),)
        p_res = profile_table(conn, "features.player_game_features", ["target_draftkings_offense_points"])
        assert p_res.table == "features.player_game_features"
        assert [e.season for e in p_res.entries] == [2025]

    lake.save_core_state(lake.load_core_state().model_copy(update={"code_sha256": "a" * 64}))
    code, _, _ = _run_cli(monkeypatch, capsys, lake.root_dir, "snapshot", "create", "--name", "feat_snap_1")
    assert code == 0
    feat_snap = next(record for record in list_snapshots(lake).records if record.snapshot_id == "feat_snap_1")
    assert feat_snap.code_sha256 == "a" * 64
    assert feat_snap.features_code_sha256 == features_state.code_sha256
    code, _, _ = _run_cli(
        monkeypatch,
        capsys,
        lake.root_dir,
        "verify",
        "--catalog",
        str(catalog_path),
        "--snapshot",
        "feat_snap_1",
        "--deep",
    )
    assert code == 0
    with connect_lake(lake.root_dir, snapshot="feat_snap_1") as snap_conn:
        snap_q = run_read_only_query(snap_conn, "SELECT count(*) FROM player_game_features")
        assert snap_q.rows[0][0] > 0

    build_core_tables(lake)
    assert features_needs_rebuild(lake) is None
    code, _, _ = _run_cli(monkeypatch, capsys, lake.root_dir, "verify", "--catalog", str(catalog_path))
    assert code == 0
    code, _, _ = _run_cli(monkeypatch, capsys, lake.root_dir, "snapshot", "create", "--name", "after_unchanged_core")
    assert code == 0

    game_path = lake.core_dir / "game.parquet"
    recorded_game_sha256 = lake.load_core_state().tables["game"].files[lake.relative_posix_path(game_path)]
    pl.read_parquet(game_path).write_parquet(game_path, compression="uncompressed")
    assert compute_file_sha256(game_path) != recorded_game_sha256
    assert features_needs_rebuild(lake) is None
    code, _, _ = _run_cli(monkeypatch, capsys, lake.root_dir, "verify", "--catalog", str(catalog_path))
    assert code == 1
    build_core_tables(lake)
    assert compute_file_sha256(game_path) == recorded_game_sha256
    code, _, _ = _run_cli(monkeypatch, capsys, lake.root_dir, "verify", "--catalog", str(catalog_path))
    assert code == 0

    _change_a_total_line_upstream(upstream_dir)
    for args in (("update", "--catalog", str(catalog_path)), ("build-core",)):
        code, _, _ = _run_cli(monkeypatch, capsys, lake.root_dir, *args, source_dir=upstream_dir)
        assert code == 0
    assert features_needs_rebuild(lake) is not None
    code, _, _ = _run_cli(monkeypatch, capsys, lake.root_dir, "verify", "--catalog", str(catalog_path))
    assert code == 1
    code, _, _ = _run_cli(monkeypatch, capsys, lake.root_dir, "snapshot", "create", "--name", "stale_snap")
    assert code == 1

    code, _, _ = _run_cli(
        monkeypatch, capsys, lake.root_dir, "sync", "--catalog", str(catalog_path), "--dry-run", source_dir=upstream_dir
    )
    assert code == 0
    code, _, _ = _run_cli(
        monkeypatch, capsys, lake.root_dir, "sync", "--catalog", str(catalog_path), source_dir=upstream_dir
    )
    assert code == 0
    assert features_needs_rebuild(lake) is None

    shutil.move(str(lake.features_dir), str(lake.features_backup_dir))
    note = recover_interrupted_features_publish(lake)
    assert note is not None
    assert lake.features_dir.is_dir() and not lake.features_backup_dir.exists()
    assert verify_feature_tables(lake, deep=True)[1] == []

    (lake.manifest_dir / "features_state.json").write_text("{", encoding="utf-8")
    for dry_run in (("--dry-run",), ()):
        code, _, _ = _run_cli(
            monkeypatch,
            capsys,
            lake.root_dir,
            "sync",
            "--catalog",
            str(catalog_path),
            *dry_run,
            source_dir=upstream_dir,
        )
        assert code == 0
    assert features_needs_rebuild(lake) is None

    _change_a_total_line_upstream(upstream_dir)
    for args in (("update", "--catalog", str(catalog_path)), ("build-core",)):
        code, _, _ = _run_cli(monkeypatch, capsys, lake.root_dir, *args, source_dir=upstream_dir)
        assert code == 0
    assert features_needs_rebuild(lake) is not None
    _add_a_game_played_today_missing_from_feeds(upstream_dir)
    code, _, _ = _run_cli(
        monkeypatch, capsys, lake.root_dir, "sync", "--catalog", str(catalog_path), source_dir=upstream_dir
    )
    assert code == 3
    assert features_needs_rebuild(lake) is None
    code, _, _ = _run_cli(
        monkeypatch, capsys, lake.root_dir, "sync", "--catalog", str(catalog_path), "--dry-run", source_dir=upstream_dir
    )
    assert code == 3

    (lake.features_dir / "team_game_features.parquet").write_bytes(b"damaged")
    _, status_out, _ = _run_cli(monkeypatch, capsys, lake.root_dir, "status", "--catalog", str(catalog_path))
    assert "features/team_game_features.parquet" in status_out
    code, _, _ = _run_cli(
        monkeypatch, capsys, lake.root_dir, "sync", "--catalog", str(catalog_path), source_dir=upstream_dir
    )
    assert code == 3
    assert features_needs_rebuild(lake) is None

    (lake.core_dir / "game.parquet").unlink()
    code, _, _ = _run_cli(
        monkeypatch, capsys, lake.root_dir, "sync", "--catalog", str(catalog_path), "--dry-run", source_dir=upstream_dir
    )
    assert code == 1


@pytest.mark.skipif(os.name != "nt", reason="only Windows refuses to move a folder that holds an open file")
def test_a_deferred_sync_whose_feature_build_fails_still_says_the_core_build_waits(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    lake, catalog_path, upstream_dir = _sync_a_new_lake(tmp_path, monkeypatch, capsys)
    code, _, _ = _run_cli(monkeypatch, capsys, lake.root_dir, "build-features")
    assert code == 0
    published_core = {path: compute_file_sha256(path) for path in lake.core_dir.rglob("*.parquet")}
    _add_a_game_played_today_missing_from_feeds(upstream_dir)
    team_features_path = lake.features_dir / "team_game_features.parquet"
    team_features_path.write_bytes(b"damaged")

    with open(team_features_path, "rb"):
        code, _, stderr = _run_cli(
            monkeypatch, capsys, lake.root_dir, "sync", "--catalog", str(catalog_path), source_dir=upstream_dir
        )

    assert code == 1
    assert any(re.match(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z DEFERRED ", line) for line in stderr.splitlines())
    assert {path: compute_file_sha256(path) for path in lake.core_dir.rglob("*.parquet")} == published_core
    assert team_features_path.read_bytes() == b"damaged"


def test_a_rebuild_from_the_published_inputs_that_changes_a_table_publishes_nothing(tmp_path: Path):
    lake = LakeStore(tmp_path / "lake")
    _populate_multiweek_lake(lake)
    build_feature_tables(lake)
    team_path = lake.features_dir / "team_game_features.parquet"
    pl.read_parquet(team_path).with_columns(pl.col("total_line") * (1 + 1e-15)).write_parquet(team_path)
    edited_bytes = team_path.read_bytes()
    features_state = lake.load_features_state()
    team_record = features_state.tables["team_game_features"]
    edited_files = {rel_path: compute_file_sha256(team_path) for rel_path in team_record.files}
    edited_tables = {
        **features_state.tables,
        "team_game_features": team_record.model_copy(update={"files": edited_files}),
    }
    lake.save_features_state(features_state.model_copy(update={"tables": edited_tables}))
    assert features_needs_rebuild(lake) is None

    for dry_run in (True, False):
        with pytest.raises(FeaturesBuildFailed):
            build_feature_tables(lake, dry_run=dry_run)
        assert team_path.read_bytes() == edited_bytes

    lake.save_features_state(lake.load_features_state().model_copy(update={"duckdb_version": "1.5.6"}))
    assert build_feature_tables(lake).published
    assert team_path.read_bytes() != edited_bytes


def test_a_change_to_only_the_core_tables_the_features_do_not_read_leaves_them_current(tmp_path: Path):
    lake = LakeStore(tmp_path / "lake")
    _populate_multiweek_lake(lake)
    assert build_feature_tables(lake).published
    published = {name: compute_file_sha256(lake.features_dir / f"{name}.parquet") for name in FEATURE_TABLE_NAMES}

    core_state = lake.load_core_state()
    emptied_tables = {}
    for table_name in ("depth_chart_snapshot", "depth_chart_week"):
        table_record = core_state.tables[table_name]
        assert table_record.rows > 0
        for rel_path in table_record.files:
            pl.read_parquet(lake.root_dir / rel_path).clear().write_parquet(lake.root_dir / rel_path)
        emptied_files = {rel_path: compute_file_sha256(lake.root_dir / rel_path) for rel_path in table_record.files}
        emptied_tables[table_name] = table_record.model_copy(update={"rows": 0, "files": emptied_files})
    lake.save_core_state(core_state.model_copy(update={"tables": {**core_state.tables, **emptied_tables}}))

    assert features_needs_rebuild(lake) is None
    assert build_feature_tables(lake).published
    rebuilt = {name: compute_file_sha256(lake.features_dir / f"{name}.parquet") for name in FEATURE_TABLE_NAMES}
    assert rebuilt == published


def test_feature_checks_block_bad_publish_and_keep_previous_features(tmp_path: Path):
    lake = LakeStore(tmp_path / "lake")
    _populate_multiweek_lake(lake)
    first = build_feature_tables(lake)
    assert first.published
    original_sha = compute_file_sha256(lake.features_dir / "player_game_features.parquet")

    bad_dir = tmp_path / "bad_features"
    shutil.copytree(lake.features_dir, bad_dir)
    bad_pf = pl.read_parquet(bad_dir / "player_game_features.parquet").with_columns(
        pl.lit(70).alias("temp"),
        pl.lit(1.5).alias("completion_pct_l8"),
    )
    bad_pf.write_parquet(bad_dir / "player_game_features.parquet")

    conn = duckdb.connect(":memory:")
    try:
        report = run_checks(
            conn,
            build_feature_validation_checks(bad_dir, lake.core_dir, conn),
        )
    finally:
        conn.close()
    failing_names = {err.name for err in report.errors}
    assert "features_no_post_kickoff_columns_exposed" in failing_names
    assert "features_no_nonfinite_floats_and_valid_ranges" in failing_names

    (lake.core_dir / "player_game.parquet").unlink()
    with pytest.raises(FeaturesBuildFailed):
        build_feature_tables(lake)
    assert compute_file_sha256(lake.features_dir / "player_game_features.parquet") == original_sha
