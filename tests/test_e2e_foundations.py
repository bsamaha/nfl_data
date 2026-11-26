"""Opaque-box end-to-end tests for nfl_lake querying, profiling, era quality, snapshots, and DraftKings scoring."""

from __future__ import annotations

import csv
import io
import json
import os
import shutil
import subprocess
import sys
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import duckdb
import polars as pl
import pytest
import yaml
from conftest import FakeUpstream

from nfl_lake.catalog import load_catalog
from nfl_lake.checks import CheckOutcome, build_core_validation_checks, run_checks
from nfl_lake.cli import main
from nfl_lake.core import CORE_TABLE_KEYS, CORE_TABLE_NAMES, build_core_tables
from nfl_lake.draftkings import (
    DEFAULT_DRAFTKINGS_PATH,
    bestball_points_expr,
    bestball_round_for_week,
    dst_points_expr,
    dst_points_sql,
    kicker_points_expr,
    kicker_points_sql,
    load_draftkings_rules,
    offense_points_expr,
    offense_points_sql,
    score_bestball,
    score_dst,
    score_kicker,
    score_offense,
    score_showdown,
    showdown_points_expr,
)
from nfl_lake.ingest import run_update
from nfl_lake.query import (
    connect_lake,
    format_query_result,
    format_table_profile,
    profile_table,
    run_read_only_query,
)
from nfl_lake.source import LocalFolderSource
from nfl_lake.sql import NFL_FRANCHISE_CODES
from nfl_lake.store import LakeStore, QualityReport, SnapshotRecord, validate_snapshot_id

REPO_ROOT = Path(__file__).resolve().parents[1]
GAME_2025_1 = "2025_01_KC_OAK"
GAME_2025_2 = "2025_22_LAR_BUF"
GAME_2025_3 = "2025_02_CLE_DEN"
GAME_2025_4 = "2025_03_NYJ_SF"

STAT_KEYS_OFFENSE = (
    "passing_yards",
    "passing_tds",
    "passing_interceptions",
    "rushing_yards",
    "rushing_tds",
    "receiving_yards",
    "receiving_tds",
    "receptions",
    "fumbles_lost_total",
    "passing_2pt_conversions",
    "rushing_2pt_conversions",
    "receiving_2pt_conversions",
    "special_teams_tds",
    "offensive_fumble_recovery_tds",
)
STAT_KEYS_KICKER = (
    "fg_made_0_19",
    "fg_made_20_29",
    "fg_made_30_39",
    "fg_made_40_49",
    "fg_made_50_59",
    "fg_made_60_",
    "pat_made",
)
STAT_KEYS_DST = (
    "def_sacks",
    "def_interceptions",
    "fumble_recovery_opp",
    "def_safeties",
    "def_tds",
    "special_teams_tds",
    "fumble_recovery_tds",
    "def_punt_blocks",
    "def_pat_blocks",
    "def_fg_blocks",
    "def_2pt_made",
    "points_allowed_excluding_offense",
)


def words(text: str) -> list[str]:
    return text.split()


def filler(column_names: str, value: object, row_count: int) -> dict[str, list[object]]:
    return {column_name: [value] * row_count for column_name in words(column_names)}


def run_cli(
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


def run_subprocess_cli(lake_root: Path, *args: str, source_dir: Path | None = None) -> subprocess.CompletedProcess[str]:
    env = dict(os.environ)
    env["NFL_LAKE_ROOT"] = str(lake_root)
    if source_dir is not None:
        env["NFL_LAKE_SOURCE_DIR"] = str(source_dir)
    else:
        env.pop("NFL_LAKE_SOURCE_DIR", None)
    env.pop("LOG_LEVEL", None)
    return subprocess.run(
        [sys.executable, "-m", "nfl_lake", *args],
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


def write_full_catalog(catalog_path: Path) -> None:
    raw_catalog = yaml.safe_load((REPO_ROOT / "catalog" / "datasets.yml").read_text(encoding="utf-8"))
    selected = {
        "schedules",
        "pbp",
        "stats_player_week",
        "stats_team_week",
        "players",
        "weekly_rosters",
        "snap_counts",
        "injuries",
        "depth_charts_snapshot",
        "depth_charts_week",
        "ngs_passing",
        "ngs_rushing",
        "ngs_receiving",
        "pbp_participation",
        "ftn_charting",
        "pfr_week_pass",
        "pfr_week_rush",
        "pfr_week_rec",
        "pfr_week_def",
        "expected_fantasy_points_week",
    }
    datasets = {name: spec for name, spec in raw_catalog["datasets"].items() if name in selected}
    datasets["depth_charts_week"] = {
        **datasets["depth_charts_week"],
        "release": "depth_charts_week",
        "max_season": None,
    }
    catalog_path.write_text(
        yaml.safe_dump({"default_repo": "example/repo", "datasets": datasets}),
        encoding="utf-8",
    )


def compute_nflverse_ppr(row: dict[str, object]) -> float:
    def num(key: str) -> float:
        val = row.get(key)
        return 0.0 if val is None else float(val)

    return (
        0.04 * num("passing_yards")
        + 4.0 * num("passing_tds")
        - 2.0 * num("passing_interceptions")
        + 0.10 * num("rushing_yards")
        + 6.0 * num("rushing_tds")
        + 0.10 * num("receiving_yards")
        + 6.0 * num("receiving_tds")
        + 1.0 * num("receptions")
        - 2.0 * (num("sack_fumbles_lost") + num("rushing_fumbles_lost") + num("receiving_fumbles_lost"))
        + 2.0 * (num("passing_2pt_conversions") + num("rushing_2pt_conversions") + num("receiving_2pt_conversions"))
        + 6.0 * num("special_teams_tds")
    )


def make_stats_player_row(
    game_id: str,
    player_id: str,
    season: int,
    week: int,
    season_type: str,
    team: str,
    opponent_team: str,
    position: str,
    display_name: str,
    **overrides: object,
) -> dict[str, object]:
    row: dict[str, object] = {
        "game_id": game_id,
        "player_id": player_id,
        "season": season,
        "week": week,
        "season_type": season_type,
        "team": team,
        "opponent_team": opponent_team,
        "position": position,
        "player_display_name": display_name,
        "completions": 0,
        "attempts": 0,
        "passing_yards": 0,
        "passing_tds": 0,
        "passing_interceptions": 0,
        "carries": 0,
        "rushing_yards": 0,
        "rushing_tds": 0,
        "receptions": 0,
        "targets": 0,
        "receiving_yards": 0,
        "receiving_tds": 0,
        "passing_epa": 0.0,
        "target_share": 0.0,
        "air_yards_share": 0.0,
        "wopr": 0.0,
        "fg_made": 0,
        "fg_att": 0,
        "pat_made": 0,
        "pat_att": 0,
        "passing_2pt_conversions": 0,
        "rushing_2pt_conversions": 0,
        "receiving_2pt_conversions": 0,
        "sack_fumbles_lost": 0,
        "rushing_fumbles_lost": 0,
        "receiving_fumbles_lost": 0,
        "fumbles_lost_total": 0,
        "special_teams_tds": 0,
        "fumble_recovery_tds": 0,
        "sack_yards_lost": 0,
        "def_safeties": 0,
        "def_sack_yards": 0,
        "fg_made_0_19": 0,
        "fg_made_20_29": 0,
        "fg_made_30_39": 0,
        "fg_made_40_49": 0,
        "fg_made_50_59": 0,
        "fg_made_60_": 0,
    }
    row.update(overrides)
    if "fantasy_points_ppr" not in overrides:
        row["fantasy_points_ppr"] = compute_nflverse_ppr(row)
    return row


def populate_multi_era_upstream(upstream_dir: Path, catalog_path: Path) -> None:
    write_full_catalog(catalog_path)
    up = FakeUpstream(upstream_dir)

    games_2014_specs = [
        (
            idx,
            f"2014_{(idx // 16) + 1:02d}_{NFL_FRANCHISE_CODES[2 * (idx % 16) + 1]}_{NFL_FRANCHISE_CODES[2 * (idx % 16)]}_{idx:03d}",
            (idx // 16) + 1,
            NFL_FRANCHISE_CODES[2 * (idx % 16)],
            NFL_FRANCHISE_CODES[2 * (idx % 16) + 1],
            (date(2014, 9, 7) + timedelta(days=7 * (idx // 16))).isoformat(),
        )
        for idx in range(256)
    ]
    games_2014_rows = [
        {
            "game_id": gid,
            "season": 2014,
            "game_type": "REG",
            "week": wk,
            "gameday": gday,
            "gametime": "13:00",
            "home_team": home_code,
            "away_team": away_code,
            "home_score": 14,
            "away_score": 7,
            "spread_line": 3.0,
            "location": "Home",
            "home_qb_id": f"00-2014HQB{idx:03d}",
            "away_qb_id": f"00-2014AQB{idx:03d}",
            "home_qb_name": f"H14 {idx}",
            "away_qb_name": f"A14 {idx}",
            "home_rest": 7,
            "away_rest": 7,
            "total_line": 44.0,
            "home_moneyline": -150,
            "away_moneyline": 130,
            "weekday": "Sunday",
            "roof": "outdoors",
            "surface": "grass",
            "home_coach": "Coach H",
            "away_coach": "Coach A",
            "referee": "Ref",
            "stadium_id": f"{home_code}00",
            "stadium": "Stadium",
            "old_game_id": f"2014{idx:04d}",
            "pfr": f"2014pfr{idx:03d}",
            "espn": f"4014{idx:04d}",
            "result": 7,
            "total": 21,
            "overtime": 0,
            "div_game": 1,
            "home_spread_odds": -110,
            "away_spread_odds": -110,
            "over_odds": -110,
            "under_odds": -110,
            "temp": None,
            "wind": 6,
        }
        for idx, gid, wk, home_code, away_code, gday in games_2014_specs
    ]

    games_2025_rows = [
        {
            "game_id": GAME_2025_1,
            "season": 2025,
            "game_type": "REG",
            "week": 1,
            "gameday": "2025-09-07",
            "gametime": "13:00",
            "home_team": "OAK",
            "away_team": "KC",
            "home_score": 14,
            "away_score": 21,
            "spread_line": -3.5,
            "location": "Home",
            "home_qb_id": "00-LVQB",
            "away_qb_id": "00-KCQB",
            "home_qb_name": "LV QB",
            "away_qb_name": "KC QB",
            "home_rest": 7,
            "away_rest": 7,
            "total_line": 45.5,
            "home_moneyline": 140,
            "away_moneyline": -160,
            "weekday": "Sunday",
            "roof": "dome",
            "surface": "grass ",
            "home_coach": "Coach LV",
            "away_coach": "Coach KC",
            "referee": "Ref 1",
            "stadium_id": "VEG00",
            "stadium": "Allegiant Stadium",
            "old_game_id": "20250101",
            "pfr": "2025pfr01",
            "espn": "40250101",
            "result": -7,
            "total": 35,
            "overtime": 0,
            "div_game": 1,
            "home_spread_odds": -110,
            "away_spread_odds": -110,
            "over_odds": -110,
            "under_odds": -110,
            "temp": 70,
            "wind": 0,
        },
        {
            "game_id": GAME_2025_2,
            "season": 2025,
            "game_type": "SB",
            "week": 22,
            "gameday": "2026-02-08",
            "gametime": "18:30",
            "home_team": "BUF",
            "away_team": "LAR",
            "home_score": 17,
            "away_score": 10,
            "spread_line": 2.5,
            "location": "Neutral",
            "home_qb_id": "00-BUFQB",
            "away_qb_id": "00-LAQB",
            "home_qb_name": "BUF QB",
            "away_qb_name": "LA QB",
            "home_rest": 14,
            "away_rest": 14,
            "total_line": 41.5,
            "home_moneyline": -150,
            "away_moneyline": 130,
            "weekday": "Sunday",
            "roof": "dome",
            "surface": "turf",
            "home_coach": "Coach BUF",
            "away_coach": "Coach LA",
            "referee": "Ref 2",
            "stadium_id": "SB00",
            "stadium": "Super Bowl Dome",
            "old_game_id": "20252201",
            "pfr": "2025pfr22",
            "espn": "40252201",
            "result": 7,
            "total": 27,
            "overtime": 0,
            "div_game": 0,
            "home_spread_odds": -110,
            "away_spread_odds": -110,
            "over_odds": -110,
            "under_odds": -110,
            "temp": 72,
            "wind": 0,
        },
        {
            "game_id": GAME_2025_3,
            "season": 2025,
            "game_type": "REG",
            "week": 2,
            "gameday": "2025-09-14",
            "gametime": "16:05",
            "home_team": "DEN",
            "away_team": "CLE",
            "home_score": 21,
            "away_score": 14,
            "spread_line": 4.5,
            "location": "Home",
            "home_qb_id": "00-DENQB",
            "away_qb_id": "00-CLEQB",
            "home_qb_name": "DEN QB",
            "away_qb_name": "CLE QB",
            "home_rest": 7,
            "away_rest": 7,
            "total_line": 43.5,
            "home_moneyline": -200,
            "away_moneyline": 170,
            "weekday": "Sunday",
            "roof": "outdoors",
            "surface": "grass",
            "home_coach": "Coach DEN",
            "away_coach": "Coach CLE",
            "referee": "Ref 3",
            "stadium_id": "DEN00",
            "stadium": "Mile High",
            "old_game_id": "20250201",
            "pfr": "2025pfr02",
            "espn": "40250201",
            "result": 7,
            "total": 35,
            "overtime": 0,
            "div_game": 0,
            "home_spread_odds": -110,
            "away_spread_odds": -110,
            "over_odds": -110,
            "under_odds": -110,
            "temp": 68,
            "wind": 5,
        },
        {
            "game_id": GAME_2025_4,
            "season": 2025,
            "game_type": "REG",
            "week": 3,
            "gameday": "2025-09-21",
            "gametime": "16:25",
            "home_team": "SF",
            "away_team": "NYJ",
            "home_score": 26,
            "away_score": 14,
            "spread_line": 6.5,
            "location": "Home",
            "home_qb_id": "00-SFQB",
            "away_qb_id": "00-NYJQB",
            "home_qb_name": "SF QB",
            "away_qb_name": "NYJ QB",
            "home_rest": 7,
            "away_rest": 7,
            "total_line": 44.5,
            "home_moneyline": -260,
            "away_moneyline": 220,
            "weekday": "Sunday",
            "roof": "outdoors",
            "surface": "grass",
            "home_coach": "Coach SF",
            "away_coach": "Coach NYJ",
            "referee": "Ref 4",
            "stadium_id": "SFO01",
            "stadium": "Levis Stadium",
            "old_game_id": "20250301",
            "pfr": "2025pfr03",
            "espn": "40250301",
            "result": 12,
            "total": 40,
            "overtime": 0,
            "div_game": 0,
            "home_spread_odds": -110,
            "away_spread_odds": -110,
            "over_odds": -110,
            "under_odds": -110,
            "temp": 71,
            "wind": 8,
        },
    ]
    up.put("schedules", "games.parquet", pl.DataFrame(games_2014_rows + games_2025_rows, infer_schema_length=None))

    team_rows_2014 = []
    for _idx, gid, wk, home_code, away_code, _gday in games_2014_specs:
        team_rows_2014.extend(
            [
                {
                    "game_id": gid,
                    "team": home_code,
                    "opponent_team": away_code,
                    "season": 2014,
                    "week": wk,
                    "season_type": "REG",
                    "completions": 15,
                    "attempts": 25,
                    "passing_yards": 180,
                    "passing_tds": 1,
                    "passing_interceptions": 0,
                    "carries": 20,
                    "rushing_yards": 90,
                    "rushing_tds": 1,
                    "receptions": 15,
                    "targets": 22,
                    "receiving_yards": 180,
                    "receiving_tds": 1,
                    "fg_made": 0,
                    "fg_att": 0,
                    "pat_made": 2,
                    "pat_att": 2,
                    "def_tds": 0,
                    "special_teams_tds": 0,
                    "fumble_recovery_tds": 0,
                    "rushing_2pt_conversions": 0,
                    "receiving_2pt_conversions": 0,
                    "def_2pt_made": 0,
                    "def_safeties": 0,
                    "def_sacks": 1.0,
                    "def_interceptions": 0,
                    "fumble_recovery_opp": 0,
                    "def_punt_blocks": 0,
                    "def_pat_blocks": 0,
                    "def_fg_blocks": 0,
                },
                {
                    "game_id": gid,
                    "team": away_code,
                    "opponent_team": home_code,
                    "season": 2014,
                    "week": wk,
                    "season_type": "REG",
                    "completions": 12,
                    "attempts": 20,
                    "passing_yards": 140,
                    "passing_tds": 1,
                    "passing_interceptions": 0,
                    "carries": 18,
                    "rushing_yards": 70,
                    "rushing_tds": 0,
                    "receptions": 12,
                    "targets": 18,
                    "receiving_yards": 140,
                    "receiving_tds": 1,
                    "fg_made": 0,
                    "fg_att": 0,
                    "pat_made": 1,
                    "pat_att": 1,
                    "def_tds": 0,
                    "special_teams_tds": 0,
                    "fumble_recovery_tds": 0,
                    "rushing_2pt_conversions": 0,
                    "receiving_2pt_conversions": 0,
                    "def_2pt_made": 0,
                    "def_safeties": 0,
                    "def_sacks": 1.0,
                    "def_interceptions": 0,
                    "fumble_recovery_opp": 0,
                    "def_punt_blocks": 0,
                    "def_pat_blocks": 0,
                    "def_fg_blocks": 0,
                },
            ]
        )
    up.put("stats_team", "stats_team_week_2014.parquet", pl.DataFrame(team_rows_2014))

    team_rows_2025 = [
        {
            "game_id": GAME_2025_1,
            "team": "OAK",
            "opponent_team": "KC",
            "season": 2025,
            "week": 1,
            "season_type": "REG",
            "completions": 20,
            "attempts": 30,
            "passing_yards": 210,
            "passing_tds": 1,
            "passing_interceptions": 1,
            "carries": 22,
            "rushing_yards": 105,
            "rushing_tds": 1,
            "receptions": 20,
            "targets": 28,
            "receiving_yards": 210,
            "receiving_tds": 1,
            "fg_made": 0,
            "fg_att": 0,
            "pat_made": 2,
            "pat_att": 2,
            "def_tds": 0,
            "special_teams_tds": 0,
            "fumble_recovery_tds": 0,
            "rushing_2pt_conversions": 0,
            "receiving_2pt_conversions": 0,
            "def_2pt_made": 0,
            "def_safeties": 0,
            "def_sacks": 1.0,
            "def_interceptions": 0,
            "fumble_recovery_opp": 0,
            "def_punt_blocks": 0,
            "def_pat_blocks": 0,
            "def_fg_blocks": 0,
        },
        {
            "game_id": GAME_2025_1,
            "team": "KC",
            "opponent_team": "OAK",
            "season": 2025,
            "week": 1,
            "season_type": "REG",
            "completions": 24,
            "attempts": 32,
            "passing_yards": 280,
            "passing_tds": 2,
            "passing_interceptions": 0,
            "carries": 25,
            "rushing_yards": 120,
            "rushing_tds": 1,
            "receptions": 24,
            "targets": 30,
            "receiving_yards": 280,
            "receiving_tds": 2,
            "fg_made": 0,
            "fg_att": 0,
            "pat_made": 3,
            "pat_att": 3,
            "def_tds": 0,
            "special_teams_tds": 0,
            "fumble_recovery_tds": 0,
            "rushing_2pt_conversions": 0,
            "receiving_2pt_conversions": 0,
            "def_2pt_made": 0,
            "def_safeties": 0,
            "def_sacks": 2.0,
            "def_interceptions": 1,
            "fumble_recovery_opp": 0,
            "def_punt_blocks": 0,
            "def_pat_blocks": 0,
            "def_fg_blocks": 0,
        },
        {
            "game_id": GAME_2025_2,
            "team": "BUF",
            "opponent_team": "LAR",
            "season": 2025,
            "week": 22,
            "season_type": "POST",
            "completions": 22,
            "attempts": 30,
            "passing_yards": 240,
            "passing_tds": 1,
            "passing_interceptions": 0,
            "carries": 26,
            "rushing_yards": 115,
            "rushing_tds": 1,
            "receptions": 22,
            "targets": 29,
            "receiving_yards": 240,
            "receiving_tds": 1,
            "fg_made": 1,
            "fg_att": 1,
            "pat_made": 2,
            "pat_att": 2,
            "def_tds": 0,
            "special_teams_tds": 0,
            "fumble_recovery_tds": 0,
            "rushing_2pt_conversions": 0,
            "receiving_2pt_conversions": 0,
            "def_2pt_made": 0,
            "def_safeties": 0,
            "def_sacks": 1.0,
            "def_interceptions": 1,
            "fumble_recovery_opp": 0,
            "def_punt_blocks": 0,
            "def_pat_blocks": 0,
            "def_fg_blocks": 0,
        },
        {
            "game_id": GAME_2025_2,
            "team": "LAR",
            "opponent_team": "BUF",
            "season": 2025,
            "week": 22,
            "season_type": "POST",
            "completions": 18,
            "attempts": 28,
            "passing_yards": 195,
            "passing_tds": 1,
            "passing_interceptions": 1,
            "carries": 20,
            "rushing_yards": 88,
            "rushing_tds": 0,
            "receptions": 18,
            "targets": 26,
            "receiving_yards": 195,
            "receiving_tds": 1,
            "fg_made": 1,
            "fg_att": 1,
            "pat_made": 1,
            "pat_att": 1,
            "def_tds": 0,
            "special_teams_tds": 0,
            "fumble_recovery_tds": 0,
            "rushing_2pt_conversions": 0,
            "receiving_2pt_conversions": 0,
            "def_2pt_made": 0,
            "def_safeties": 0,
            "def_sacks": 0.0,
            "def_interceptions": 0,
            "fumble_recovery_opp": 0,
            "def_punt_blocks": 0,
            "def_pat_blocks": 0,
            "def_fg_blocks": 0,
        },
        {
            "game_id": GAME_2025_3,
            "team": "DEN",
            "opponent_team": "CLE",
            "season": 2025,
            "week": 2,
            "season_type": "REG",
            "completions": 20,
            "attempts": 28,
            "passing_yards": 220,
            "passing_tds": 1,
            "passing_interceptions": 0,
            "carries": 22,
            "rushing_yards": 95,
            "rushing_tds": 0,
            "receptions": 20,
            "targets": 26,
            "receiving_yards": 220,
            "receiving_tds": 1,
            "fg_made": 0,
            "fg_att": 0,
            "pat_made": 3,
            "pat_att": 3,
            "def_tds": 1,
            "special_teams_tds": 0,
            "fumble_recovery_tds": 1,
            "rushing_2pt_conversions": 0,
            "receiving_2pt_conversions": 0,
            "def_2pt_made": 0,
            "def_safeties": 0,
            "def_sacks": 3.0,
            "def_interceptions": 1,
            "fumble_recovery_opp": 1,
            "def_punt_blocks": 0,
            "def_pat_blocks": 0,
            "def_fg_blocks": 0,
        },
        {
            "game_id": GAME_2025_3,
            "team": "CLE",
            "opponent_team": "DEN",
            "season": 2025,
            "week": 2,
            "season_type": "REG",
            "completions": 22,
            "attempts": 30,
            "passing_yards": 310,
            "passing_tds": 2,
            "passing_interceptions": 1,
            "carries": 18,
            "rushing_yards": 75,
            "rushing_tds": 0,
            "receptions": 22,
            "targets": 29,
            "receiving_yards": 310,
            "receiving_tds": 2,
            "fg_made": 0,
            "fg_att": 0,
            "pat_made": 2,
            "pat_att": 2,
            "def_tds": 0,
            "special_teams_tds": 0,
            "fumble_recovery_tds": 0,
            "rushing_2pt_conversions": 0,
            "receiving_2pt_conversions": 0,
            "def_2pt_made": 0,
            "def_safeties": 0,
            "def_sacks": 1.0,
            "def_interceptions": 0,
            "fumble_recovery_opp": 0,
            "def_punt_blocks": 0,
            "def_pat_blocks": 0,
            "def_fg_blocks": 0,
        },
        {
            "game_id": GAME_2025_4,
            "team": "SF",
            "opponent_team": "NYJ",
            "season": 2025,
            "week": 3,
            "season_type": "REG",
            "completions": 18,
            "attempts": 26,
            "passing_yards": 205,
            "passing_tds": 1,
            "passing_interceptions": 0,
            "carries": 20,
            "rushing_yards": 110,
            "rushing_tds": 0,
            "receptions": 18,
            "targets": 25,
            "receiving_yards": 205,
            "receiving_tds": 1,
            "fg_made": 6,
            "fg_att": 7,
            "pat_made": 2,
            "pat_att": 2,
            "def_tds": 0,
            "special_teams_tds": 0,
            "fumble_recovery_tds": 0,
            "rushing_2pt_conversions": 0,
            "receiving_2pt_conversions": 0,
            "def_2pt_made": 0,
            "def_safeties": 0,
            "def_sacks": 2.0,
            "def_interceptions": 0,
            "fumble_recovery_opp": 0,
            "def_punt_blocks": 0,
            "def_pat_blocks": 0,
            "def_fg_blocks": 0,
        },
        {
            "game_id": GAME_2025_4,
            "team": "NYJ",
            "opponent_team": "SF",
            "season": 2025,
            "week": 3,
            "season_type": "REG",
            "completions": 19,
            "attempts": 27,
            "passing_yards": 190,
            "passing_tds": 1,
            "passing_interceptions": 0,
            "carries": 21,
            "rushing_yards": 105,
            "rushing_tds": 1,
            "receptions": 19,
            "targets": 26,
            "receiving_yards": 190,
            "receiving_tds": 1,
            "fg_made": 0,
            "fg_att": 0,
            "pat_made": 2,
            "pat_att": 2,
            "def_tds": 0,
            "special_teams_tds": 0,
            "fumble_recovery_tds": 0,
            "rushing_2pt_conversions": 0,
            "receiving_2pt_conversions": 0,
            "def_2pt_made": 0,
            "def_safeties": 0,
            "def_sacks": 1.0,
            "def_interceptions": 0,
            "fumble_recovery_opp": 0,
            "def_punt_blocks": 0,
            "def_pat_blocks": 0,
            "def_fg_blocks": 0,
        },
    ]
    up.put("stats_team", "stats_team_week_2025.parquet", pl.DataFrame(team_rows_2025))

    player_rows_2014 = []
    for idx, gid, wk, home_code, away_code, _gday in games_2014_specs:
        player_rows_2014.append(
            make_stats_player_row(
                gid,
                f"00-2014HQB{idx:03d}",
                2014,
                wk,
                "REG",
                home_code,
                away_code,
                "QB",
                f"H14 {idx}",
                completions=15,
                attempts=25,
                passing_yards=180,
                passing_tds=1,
                receptions=15,
                targets=22,
                receiving_yards=180,
                receiving_tds=1,
                carries=20,
                rushing_yards=90,
                rushing_tds=1,
            )
        )
        player_rows_2014.append(
            make_stats_player_row(
                gid,
                f"00-2014AQB{idx:03d}",
                2014,
                wk,
                "REG",
                away_code,
                home_code,
                "QB",
                f"A14 {idx}",
                completions=12,
                attempts=20,
                passing_yards=140,
                passing_tds=1,
                receptions=12,
                targets=18,
                receiving_yards=140,
                receiving_tds=1,
                carries=18,
                rushing_yards=70,
            )
        )
    up.put("stats_player", "stats_player_week_2014.parquet", pl.DataFrame(player_rows_2014))

    player_rows_2025 = [
        make_stats_player_row(
            GAME_2025_1,
            "00-LVQB",
            2025,
            1,
            "REG",
            "OAK",
            "KC",
            "QB",
            "LV QB",
            completions=20,
            attempts=30,
            passing_yards=210,
            passing_tds=1,
            passing_interceptions=1,
        ),
        make_stats_player_row(
            GAME_2025_1,
            "00-LVRB",
            2025,
            1,
            "REG",
            "OAK",
            "KC",
            "RB",
            "LV RB",
            carries=22,
            rushing_yards=105,
            rushing_tds=1,
        ),
        make_stats_player_row(
            GAME_2025_1,
            "00-LVWR",
            2025,
            1,
            "REG",
            "OAK",
            "KC",
            "WR",
            "LV WR",
            receptions=20,
            targets=28,
            receiving_yards=210,
            receiving_tds=1,
            fumbles_lost_total=1,
        ),
        make_stats_player_row(
            GAME_2025_1,
            "00-KCQB",
            2025,
            1,
            "REG",
            "KC",
            "OAK",
            "QB",
            "KC QB",
            completions=24,
            attempts=32,
            passing_yards=280,
            passing_tds=2,
        ),
        make_stats_player_row(
            GAME_2025_1,
            "00-KCRB",
            2025,
            1,
            "REG",
            "KC",
            "OAK",
            "RB",
            "KC RB",
            carries=25,
            rushing_yards=120,
            rushing_tds=1,
        ),
        make_stats_player_row(
            GAME_2025_1,
            "00-KCWR",
            2025,
            1,
            "REG",
            "KC",
            "OAK",
            "WR",
            "KC WR",
            receptions=24,
            targets=30,
            receiving_yards=280,
            receiving_tds=2,
        ),
        make_stats_player_row(
            GAME_2025_2,
            "00-BUFQB",
            2025,
            22,
            "POST",
            "BUF",
            "LAR",
            "QB",
            "BUF QB",
            completions=22,
            attempts=30,
            passing_yards=240,
            passing_tds=1,
        ),
        make_stats_player_row(
            GAME_2025_2,
            "00-BUFRB",
            2025,
            22,
            "POST",
            "BUF",
            "LAR",
            "RB",
            "BUF RB",
            carries=26,
            rushing_yards=115,
            rushing_tds=1,
        ),
        make_stats_player_row(
            GAME_2025_2,
            "00-BUFWR",
            2025,
            22,
            "POST",
            "BUF",
            "LAR",
            "WR",
            "BUF WR",
            receptions=22,
            targets=29,
            receiving_yards=240,
            receiving_tds=1,
        ),
        make_stats_player_row(
            GAME_2025_2,
            "00-LAQB",
            2025,
            22,
            "POST",
            "LAR",
            "BUF",
            "QB",
            "LA QB",
            completions=18,
            attempts=28,
            passing_yards=195,
            passing_tds=1,
            passing_interceptions=1,
        ),
        make_stats_player_row(
            GAME_2025_2,
            "00-LARB",
            2025,
            22,
            "POST",
            "LAR",
            "BUF",
            "RB",
            "LA RB",
            carries=20,
            rushing_yards=88,
        ),
        make_stats_player_row(
            GAME_2025_2,
            "00-LAWR",
            2025,
            22,
            "POST",
            "LAR",
            "BUF",
            "WR",
            "LA WR",
            receptions=18,
            targets=26,
            receiving_yards=195,
            receiving_tds=1,
        ),
        make_stats_player_row(
            GAME_2025_3,
            "00-DENQB",
            2025,
            2,
            "REG",
            "DEN",
            "CLE",
            "QB",
            "DEN QB",
            completions=20,
            attempts=28,
            passing_yards=220,
            passing_tds=1,
        ),
        make_stats_player_row(
            GAME_2025_3,
            "00-DENRB",
            2025,
            2,
            "REG",
            "DEN",
            "CLE",
            "RB",
            "DEN RB",
            carries=22,
            rushing_yards=95,
            fumble_recovery_tds=1,
        ),
        make_stats_player_row(
            GAME_2025_3,
            "00-DENWR",
            2025,
            2,
            "REG",
            "DEN",
            "CLE",
            "WR",
            "DEN WR",
            receptions=20,
            targets=26,
            receiving_yards=220,
            receiving_tds=1,
        ),
        make_stats_player_row(
            GAME_2025_3,
            "00-CLEQB",
            2025,
            2,
            "REG",
            "CLE",
            "DEN",
            "QB",
            "CLE QB",
            completions=22,
            attempts=30,
            passing_yards=310,
            passing_tds=2,
            passing_interceptions=1,
        ),
        make_stats_player_row(
            GAME_2025_3,
            "00-CLERB",
            2025,
            2,
            "REG",
            "CLE",
            "DEN",
            "RB",
            "CLE RB",
            carries=18,
            rushing_yards=75,
        ),
        make_stats_player_row(
            GAME_2025_3,
            "00-CLEWR",
            2025,
            2,
            "REG",
            "CLE",
            "DEN",
            "WR",
            "CLE WR",
            receptions=22,
            targets=29,
            receiving_yards=310,
            receiving_tds=2,
        ),
        make_stats_player_row(
            GAME_2025_4,
            "00-SFQB",
            2025,
            3,
            "REG",
            "SF",
            "NYJ",
            "QB",
            "SF QB",
            completions=18,
            attempts=26,
            passing_yards=205,
            passing_tds=1,
        ),
        make_stats_player_row(
            GAME_2025_4,
            "00-SFRB",
            2025,
            3,
            "REG",
            "SF",
            "NYJ",
            "RB",
            "SF RB",
            carries=20,
            rushing_yards=110,
        ),
        make_stats_player_row(
            GAME_2025_4,
            "00-SFWR",
            2025,
            3,
            "REG",
            "SF",
            "NYJ",
            "WR",
            "SF WR",
            receptions=18,
            targets=25,
            receiving_yards=205,
            receiving_tds=1,
        ),
        make_stats_player_row(
            GAME_2025_4,
            "00-SFK",
            2025,
            3,
            "REG",
            "SF",
            "NYJ",
            "K",
            "SF K",
            fg_made=6,
            fg_att=7,
            pat_made=2,
            pat_att=2,
            fg_made_0_19=1,
            fg_made_20_29=1,
            fg_made_30_39=0,
            fg_made_40_49=2,
            fg_made_50_59=1,
            fg_made_60_=1,
        ),
        make_stats_player_row(
            GAME_2025_4,
            "00-NYJQB",
            2025,
            3,
            "REG",
            "NYJ",
            "SF",
            "QB",
            "NYJ QB",
            completions=19,
            attempts=27,
            passing_yards=190,
            passing_tds=1,
        ),
        make_stats_player_row(
            GAME_2025_4,
            "00-NYJRB",
            2025,
            3,
            "REG",
            "NYJ",
            "SF",
            "RB",
            "NYJ RB",
            carries=21,
            rushing_yards=105,
            rushing_tds=1,
        ),
        make_stats_player_row(
            GAME_2025_4,
            "00-NYJWR",
            2025,
            3,
            "REG",
            "NYJ",
            "SF",
            "WR",
            "NYJ WR",
            receptions=19,
            targets=26,
            receiving_yards=190,
            receiving_tds=1,
        ),
    ]
    for filler_idx in range(85):
        player_rows_2025.append(
            make_stats_player_row(
                GAME_2025_4,
                f"00-NYJDB{filler_idx:02d}",
                2025,
                3,
                "REG",
                "NYJ",
                "SF",
                "DB",
                f"NYJ DB {filler_idx}",
            )
        )
    player_rows_2025.append(
        make_stats_player_row(
            GAME_2025_1,
            None,
            2025,
            1,
            "REG",
            "OAK",
            "KC",
            None,
            None,
        )
    )
    up.put("stats_player", "stats_player_week_2025.parquet", pl.DataFrame(player_rows_2025))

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
        ("00-DENQB", "DEN QB", "QB", "DEN", "DEN", "DenQb00", "5001"),
        ("00-DENRB", "DEN RB", "RB", "DEN", "DEN", "DenRb00", "5002"),
        ("00-DENWR", "DEN WR", "WR", "DEN", "DEN", "DenWr00", "5003"),
        ("00-CLEQB", "CLE QB", "QB", "CLE", "CLE", "CleQb00", "6001"),
        ("00-CLERB", "CLE RB", "RB", "CLE", "CLE", "CleRb00", "6002"),
        ("00-CLEWR", "CLE WR", "WR", "CLE", "CLE", "CleWr00", "6003"),
        ("00-SFQB", "SF QB", "QB", "SF", "SF", "SfQb00", "7001"),
        ("00-SFRB", "SF RB", "RB", "SF", "SF", "SfRb00", "7002"),
        ("00-SFWR", "SF WR", "WR", "SF", "SF", "SfWr00", "7003"),
        ("00-SFK", "SF K", "K", "SF", "SF", "SfK00", "7004"),
        ("00-NYJQB", "NYJ QB", "QB", "NYJ", "NYJ", "NyjQb00", "8001"),
        ("00-NYJRB", "NYJ RB", "RB", "NYJ", "NYJ", "NyjRb00", "8002"),
        ("00-NYJWR", "NYJ WR", "WR", "NYJ", "NYJ", "NyjWr00", "8003"),
        ("00-INJONLY", "Injury Only", "TE", "KC", "KC", "InjOn00", "9001"),
        ("00-RESCUE", "Rescued Player", "WR", "OAK", "OAK", "Rescu00", "9002"),
    ]
    for idx, _gid, _wk, home_code, away_code, _gday in games_2014_specs:
        player_specs.append(
            (f"00-2014HQB{idx:03d}", f"H14 {idx}", "QB", home_code, home_code, f"H14p{idx:03d}", f"14h{idx:03d}")
        )
        player_specs.append(
            (f"00-2014AQB{idx:03d}", f"A14 {idx}", "QB", away_code, away_code, f"A14p{idx:03d}", f"14a{idx:03d}")
        )
    for filler_idx in range(85):
        player_specs.append(
            (
                f"00-NYJDB{filler_idx:02d}",
                f"NYJ DB {filler_idx}",
                "DB",
                "NYJ",
                "NYJ",
                f"NyjDb{filler_idx:02d}",
                f"85{filler_idx:02d}",
            )
        )
    for team_code in ("OAK", "KC", "BUF", "LAR", "DEN", "CLE", "SF", "NYJ"):
        for slot in range(1, 9):
            player_specs.append(
                (
                    f"00-{team_code}OL{slot}",
                    f"{team_code} OL {slot}",
                    "OL",
                    team_code,
                    team_code,
                    f"{team_code}Ol0{slot}",
                    f"9{team_code}{slot}",
                )
            )
    up.put(
        "players",
        "players.parquet",
        pl.DataFrame(
            player_specs,
            schema=["gsis_id", "display_name", "position", "latest_team", "draft_team", "pfr_id", "espn_id"],
            orient="row",
        ).with_columns(
            pl.lit(2014).alias("rookie_season"),
            pl.lit(2025).alias("last_season"),
            pl.lit("1995-05-01").alias("birth_date"),
        ),
    )

    roster_rows_2025 = [
        (
            2025,
            1,
            "REG",
            "OAK",
            "00-LVQB",
            "1001",
            "LV QB",
            "LvQb00",
            "QB",
            "QB",
            "ACT",
            "A01",
            4,
            "OLD_SLP",
            "OLD_YAH",
        ),
        (
            2025,
            2,
            "REG",
            "OAK",
            "00-LVQB",
            "1001",
            "LV QB",
            "LvQb00",
            "QB",
            "QB",
            "ACT",
            "A01",
            4,
            "NEW_SLP",
            "NEW_YAH",
        ),
        (2025, 1, "REG", "KC", "00-KCQB", "2001", "KC QB", "KcQb00", "QB", "QB", "ACT", "A01", 15, "KC_SLP", "KC_YAH"),
        (
            2025,
            22,
            "SB",
            "BUF",
            "00-BUFQB",
            "3001",
            "BUF QB",
            "BufQb00",
            "QB",
            "QB",
            "ACT",
            "A01",
            17,
            "BUF_SLP",
            "BUF_YAH",
        ),
        (2025, 22, "SB", "LAR", "00-LAQB", "4001", "LA QB", "LaQb00", "QB", "QB", "ACT", "A01", 9, "LA_SLP", "LA_YAH"),
        (
            2025,
            2,
            "REG",
            "DEN",
            "00-DENQB",
            "5001",
            "DEN QB",
            "DenQb00",
            "QB",
            "QB",
            "ACT",
            "A01",
            10,
            "DEN_SLP",
            "DEN_YAH",
        ),
        (
            2025,
            2,
            "REG",
            "CLE",
            "00-CLEQB",
            "6001",
            "CLE QB",
            "CleQb00",
            "QB",
            "QB",
            "ACT",
            "A01",
            5,
            "CLE_SLP",
            "CLE_YAH",
        ),
        (2025, 3, "REG", "SF", "00-SFQB", "7001", "SF QB", "SfQb00", "QB", "QB", "ACT", "A01", 13, "SF_SLP", "SF_YAH"),
        (
            2025,
            3,
            "REG",
            "NYJ",
            "00-NYJQB",
            "8001",
            "NYJ QB",
            "NyjQb00",
            "QB",
            "QB",
            "ACT",
            "A01",
            8,
            "NYJ_SLP",
            "NYJ_YAH",
        ),
    ]
    for wk_num, gt_val, tc, gsis, espn, fname, pfr, pos, jnum in (
        (1, "REG", "OAK", "00-LVRB", "1002", "LV RB", "LvRb00", "RB", 28),
        (1, "REG", "OAK", "00-LVWR", "1003", "LV WR", "LvWr00", "WR", 17),
        (1, "REG", "KC", "00-KCRB", "2002", "KC RB", "KcRb00", "RB", 10),
        (1, "REG", "KC", "00-KCWR", "2003", "KC WR", "KcWr00", "WR", 11),
        (22, "SB", "BUF", "00-BUFRB", "3002", "BUF RB", "BufRb00", "RB", 4),
        (22, "SB", "BUF", "00-BUFWR", "3003", "BUF WR", "BufWr00", "WR", 14),
        (22, "SB", "LAR", "00-LARB", "4002", "LA RB", "LaRb00", "RB", 23),
        (22, "SB", "LAR", "00-LAWR", "4003", "LA WR", "LaWr00", "WR", 17),
        (2, "REG", "DEN", "00-DENRB", "5002", "DEN RB", "DenRb00", "RB", 33),
        (2, "REG", "DEN", "00-DENWR", "5003", "DEN WR", "DenWr00", "WR", 14),
        (2, "REG", "CLE", "00-CLERB", "6002", "CLE RB", "CleRb00", "RB", 24),
        (2, "REG", "CLE", "00-CLEWR", "6003", "CLE WR", "CleWr00", "WR", 2),
        (3, "REG", "SF", "00-SFRB", "7002", "SF RB", "SfRb00", "RB", 23),
        (3, "REG", "SF", "00-SFWR", "7003", "SF WR", "SfWr00", "WR", 19),
        (3, "REG", "SF", "00-SFK", "7004", "SF K", "SfK00", "K", 4),
        (3, "REG", "NYJ", "00-NYJRB", "8002", "NYJ RB", "NyjRb00", "RB", 20),
        (3, "REG", "NYJ", "00-NYJWR", "8003", "NYJ WR", "NyjWr00", "WR", 5),
    ):
        roster_rows_2025.append(
            (2025, wk_num, gt_val, tc, gsis, espn, fname, pfr, pos, pos, "ACT", "A01", jnum, f"{tc}_S", f"{tc}_Y")
        )
    for wk_num, gt_val, tc in (
        (1, "REG", "OAK"),
        (1, "REG", "KC"),
        (22, "SB", "BUF"),
        (22, "SB", "LAR"),
        (2, "REG", "DEN"),
        (2, "REG", "CLE"),
        (3, "REG", "SF"),
        (3, "REG", "NYJ"),
    ):
        for slot in range(1, 9):
            roster_rows_2025.append(
                (
                    2025,
                    wk_num,
                    gt_val,
                    tc,
                    f"00-{tc}OL{slot}",
                    f"9{tc}{slot}",
                    f"{tc} OL {slot}",
                    f"{tc}Ol0{slot}",
                    "OL",
                    "OL",
                    "ACT",
                    "A01",
                    60 + slot,
                    f"{tc}_S",
                    f"{tc}_Y",
                )
            )
    for filler_idx in range(85):
        roster_rows_2025.append(
            (
                2025,
                3,
                "REG",
                "NYJ",
                f"00-NYJDB{filler_idx:02d}",
                f"85{filler_idx:02d}",
                f"NYJ DB {filler_idx}",
                f"NyjDb{filler_idx:02d}",
                "DB",
                "DB",
                "ACT",
                "A01",
                20 + (filler_idx % 30),
                "NYJ_S",
                "NYJ_Y",
            )
        )
    up.put(
        "weekly_rosters",
        "roster_weekly_2025.parquet",
        pl.DataFrame(
            roster_rows_2025,
            schema=words(
                "season week game_type team gsis_id espn_id full_name pfr_id position "
                "depth_chart_position status status_description_abbr jersey_number sleeper_id yahoo_id"
            ),
            orient="row",
        ).with_columns(pl.lit(74, dtype=pl.Int32).alias("height")),
    )

    up.put(
        "injuries",
        "injuries_2014.parquet",
        pl.DataFrame(
            {
                "season": pl.Series([2014.0], dtype=pl.Float64),
                "week": pl.Series([1.0], dtype=pl.Float64),
                "game_type": ["REG"],
                "team": [NFL_FRANCHISE_CODES[0]],
                "gsis_id": ["00-2014HQB000"],
                "position": ["QB"],
                "report_primary_injury": ["Ankle"],
                "report_secondary_injury": [None],
                "report_status": ["Questionable"],
                "practice_primary_injury": ["Ankle"],
                "practice_secondary_injury": [None],
                "practice_status": ["Limited Participation in Practice"],
                "date_modified": [datetime(2014, 9, 5, 12, 0, tzinfo=UTC)],
            }
        ),
    )
    up.put(
        "injuries",
        "injuries_2025.parquet",
        pl.DataFrame(
            {
                "season": pl.Series([2025, 2025], dtype=pl.Int32),
                "week": pl.Series([1, 1], dtype=pl.Int32),
                "game_type": ["REG", "REG"],
                "season_type": ["REG", "REG"],
                "team": ["OAK", "KC"],
                "gsis_id": ["00-LVQB", "00-INJONLY"],
                "position": ["QB", "TE"],
                "report_primary_injury": ["Ankle", "Knee"],
                "report_secondary_injury": [None, None],
                "report_status": ["Questionable", "Out"],
                "practice_primary_injury": ["Ankle", "Knee"],
                "practice_secondary_injury": [None, None],
                "practice_status": ["Limited Participation in Practice", "Did Not Participate In Practice"],
            }
        ),
    )

    snap_2014_rows = []
    for idx, gid, _wk, home_code, away_code, _gday in games_2014_specs:
        snap_2014_rows.append((gid, 2014, home_code, away_code, f"H14p{idx:03d}", "QB", 60, 1.0))
        snap_2014_rows.append((gid, 2014, away_code, home_code, f"A14p{idx:03d}", "QB", 60, 1.0))
    up.put(
        "snap_counts",
        "snap_counts_2014.parquet",
        pl.DataFrame(
            snap_2014_rows,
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

    snap_2025_rows = []
    for game_id, team_code, opponent_code, skill_pfr_ids in [
        (GAME_2025_1, "OAK", "KC", ("LvQb00", "LvRb00", "LvWr00")),
        (GAME_2025_1, "KC", "OAK", ("KcQb00", "KcRb00", "KcWr00")),
        (GAME_2025_2, "BUF", "LAR", ("BufQb00", "BufRb00", "BufWr00")),
        (GAME_2025_2, "LAR", "BUF", ("LaQb00", "LaRb00", "LaWr00")),
        (GAME_2025_3, "DEN", "CLE", ("DenQb00", "DenRb00", "DenWr00")),
        (GAME_2025_3, "CLE", "DEN", ("CleQb00", "CleRb00", "CleWr00")),
        (GAME_2025_4, "SF", "NYJ", ("SfQb00", "SfRb00", "SfWr00")),
        (GAME_2025_4, "NYJ", "SF", ("NyjQb00", "NyjRb00", "NyjWr00")),
    ]:
        listed_team, listed_opponent = (
            (opponent_code, team_code) if game_id == GAME_2025_2 else (team_code, opponent_code)
        )
        for pfr_id, pos in zip(skill_pfr_ids, ("QB", "RB", "WR"), strict=True):
            snap_2025_rows.append((game_id, 2025, listed_team, listed_opponent, pfr_id, pos, 60, 1.0))
        for slot in range(1, 9):
            snap_2025_rows.append((game_id, 2025, listed_team, listed_opponent, f"{team_code}Ol0{slot}", "OL", 60, 1.0))
    up.put(
        "snap_counts",
        "snap_counts_2025.parquet",
        pl.DataFrame(
            snap_2025_rows,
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

    pbp_2014_rows = []
    for _idx, gid, wk, home_code, away_code, gday in games_2014_specs:
        pbp_2014_rows.append(
            (gid, 1.0, 2014, wk, home_code, away_code, home_code, away_code, 180.0, 90.0, 0.0, 1, 1, gday)
        )
        pbp_2014_rows.append(
            (gid, 2.0, 2014, wk, home_code, away_code, away_code, home_code, 140.0, 70.0, 0.0, 1, 0, gday)
        )
    up.put(
        "pbp",
        "play_by_play_2014.parquet",
        pl.DataFrame(
            pbp_2014_rows,
            schema=words(
                "game_id play_id season week home_team away_team posteam defteam "
                "passing_yards rushing_yards lateral_rushing_yards pass_touchdown rush_touchdown game_date"
            ),
            orient="row",
        ).with_columns(
            pl.lit("pass").alias("play_type"),
            pl.lit(1.0).alias("qb_dropback"),
            pl.lit(None, dtype=pl.String).alias("passer_player_id"),
            pl.lit(None, dtype=pl.String).alias("rusher_player_id"),
            pl.col("play_id").alias("order_sequence"),
            pl.lit(7.0).alias("total_home_score"),
            pl.lit(0.0).alias("total_away_score"),
            pl.lit("Clear Temp: 65° F, Wind: N 5 mph").alias("weather"),
            *[pl.lit("x").alias(name) for name in ("stadium", "game_stadium", "stadium_id", "roof", "surface")],
            pl.lit(65).alias("temp"),
            pl.lit(5).alias("wind"),
            pl.lit(None, dtype=pl.Float64).alias("epa"),
            pl.lit(0).alias("touchdown"),
            pl.lit(0).alias("fumble"),
            pl.lit(0).alias("interception"),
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

    pbp_2025_rows = [
        (
            GAME_2025_1,
            1.0,
            2025,
            1,
            "OAK",
            "KC",
            "OAK",
            "KC",
            210.0,
            0.0,
            0.0,
            1,
            0,
            "pass",
            1.0,
            "00-LVQB",
            "2025-09-07",
            0,
            0,
            0,
            0,
            0,
            0,
            None,
            None,
            None,
            None,
        ),
        (
            GAME_2025_1,
            2.0,
            2025,
            1,
            "OAK",
            "KC",
            "OAK",
            "KC",
            0.0,
            95.0,
            10.0,
            0,
            1,
            "run",
            0.0,
            None,
            "2025-09-07",
            0,
            0,
            0,
            0,
            0,
            0,
            None,
            None,
            None,
            None,
        ),
        (
            GAME_2025_1,
            3.0,
            2025,
            1,
            "OAK",
            "KC",
            "",
            "",
            0.0,
            0.0,
            0.0,
            0,
            0,
            "no_play",
            0.0,
            None,
            "2025-09-07",
            0,
            0,
            0,
            0,
            0,
            0,
            None,
            None,
            None,
            None,
        ),
        (
            GAME_2025_1,
            4.0,
            2025,
            1,
            "OAK",
            "KC",
            "KC",
            "OAK",
            280.0,
            120.0,
            0.0,
            2,
            1,
            "pass",
            1.0,
            "00-KCQB",
            "2025-09-07",
            0,
            0,
            0,
            0,
            0,
            0,
            None,
            None,
            None,
            None,
        ),
        (
            GAME_2025_2,
            1.0,
            2025,
            22,
            "BUF",
            "LAR",
            "BUF",
            "LAR",
            240.0,
            115.0,
            0.0,
            1,
            1,
            "pass",
            1.0,
            "00-BUFQB",
            "2026-02-08",
            0,
            0,
            0,
            0,
            0,
            0,
            None,
            None,
            None,
            None,
        ),
        (
            GAME_2025_2,
            2.0,
            2025,
            22,
            "BUF",
            "LAR",
            "LAR",
            "BUF",
            195.0,
            88.0,
            0.0,
            1,
            0,
            "pass",
            1.0,
            "00-LAQB",
            "2026-02-08",
            0,
            0,
            0,
            0,
            0,
            0,
            None,
            None,
            None,
            None,
        ),
        (
            GAME_2025_3,
            1.0,
            2025,
            2,
            "DEN",
            "CLE",
            "DEN",
            "CLE",
            220.0,
            95.0,
            0.0,
            1,
            0,
            "pass",
            1.0,
            "00-DENQB",
            "2025-09-14",
            0,
            0,
            0,
            0,
            0,
            0,
            None,
            None,
            None,
            None,
        ),
        (
            GAME_2025_3,
            2.0,
            2025,
            2,
            "DEN",
            "CLE",
            "DEN",
            "CLE",
            0.0,
            0.0,
            0.0,
            0,
            0,
            "run",
            0.0,
            None,
            "2025-09-14",
            1,
            1,
            0,
            0,
            0,
            0,
            "00-DENRB",
            "DEN",
            "00-DENRB",
            None,
        ),
        (
            GAME_2025_3,
            3.0,
            2025,
            2,
            "DEN",
            "CLE",
            "CLE",
            "DEN",
            310.0,
            75.0,
            0.0,
            2,
            0,
            "pass",
            1.0,
            "00-CLEQB",
            "2025-09-14",
            0,
            0,
            0,
            0,
            0,
            0,
            None,
            None,
            None,
            None,
        ),
        (
            GAME_2025_3,
            4.0,
            2025,
            2,
            "DEN",
            "CLE",
            "CLE",
            "DEN",
            0.0,
            0.0,
            0.0,
            0,
            0,
            "pass",
            1.0,
            "00-CLEQB",
            "2025-09-14",
            1,
            0,
            1,
            0,
            0,
            0,
            None,
            "DEN",
            "00-DENDB1",
            "00-DENDB1",
        ),
        (
            GAME_2025_4,
            1.0,
            2025,
            3,
            "SF",
            "NYJ",
            "SF",
            "NYJ",
            205.0,
            110.0,
            0.0,
            1,
            0,
            "pass",
            1.0,
            "00-SFQB",
            "2025-09-21",
            0,
            0,
            0,
            0,
            0,
            0,
            None,
            None,
            None,
            None,
        ),
        (
            GAME_2025_4,
            2.0,
            2025,
            3,
            "SF",
            "NYJ",
            "NYJ",
            "SF",
            190.0,
            105.0,
            0.0,
            1,
            1,
            "pass",
            1.0,
            "00-NYJQB",
            "2025-09-21",
            0,
            0,
            0,
            0,
            0,
            0,
            None,
            None,
            None,
            None,
        ),
    ]
    up.put(
        "pbp",
        "play_by_play_2025.parquet",
        pl.DataFrame(
            pbp_2025_rows,
            schema=words(
                "game_id play_id season week home_team away_team posteam defteam passing_yards rushing_yards "
                "lateral_rushing_yards pass_touchdown rush_touchdown play_type qb_dropback passer_player_id "
                "game_date touchdown fumble interception safety posteam_score posteam_score_post "
                "fumble_recovery_1_player_id td_team td_player_id interception_player_id"
            ),
            orient="row",
        ).with_columns(
            pl.lit(None, dtype=pl.String).alias("rusher_player_id"),
            pl.col("play_id").alias("order_sequence"),
            pl.lit(0.0).alias("total_home_score"),
            pl.lit(0.0).alias("total_away_score"),
            pl.lit("Cloudy Temp: 59° F, Humidity: 77%, Wind: SSE 8 mph").alias("weather"),
            *[pl.lit("Wrong Stadium").alias(name) for name in ("stadium", "game_stadium")],
            *[pl.lit("x").alias(name) for name in ("stadium_id", "roof", "surface")],
            pl.lit(0).alias("temp"),
            pl.lit(0).alias("wind"),
            pl.lit(0.25).alias("epa"),
            pl.lit(0).alias("defensive_two_point_conv"),
            pl.lit(None, dtype=pl.String).alias("extra_point_result"),
            pl.lit(None, dtype=pl.String).alias("two_point_conv_result"),
        ),
    )

    up.put(
        "pbp_participation",
        "pbp_participation_2025.parquet",
        pl.DataFrame(
            {
                "nflverse_game_id": [GAME_2025_1],
                "play_id": [1.0],
                "offense_formation": ["SHOTGUN"],
                "was_pressure": [False],
                **filler(
                    "offense_personnel defense_personnel offense_players defense_players route "
                    "defense_man_zone_type defense_coverage_type",
                    "x",
                    1,
                ),
                **filler("defenders_in_box number_of_pass_rushers n_offense n_defense", 11, 1),
                **filler("ngs_air_yards time_to_throw", 2.5, 1),
            }
        ),
    )

    up.put(
        "ftn_charting",
        "ftn_charting_2025.parquet",
        pl.DataFrame(
            {
                "nflverse_game_id": [GAME_2025_1, GAME_2025_2, GAME_2025_3, GAME_2025_4],
                "nflverse_play_id": [1, 1, 1, 1],
                "is_play_action": [True, False, False, False],
                **filler("starting_hash qb_location read_thrown", "x", 4),
                **filler("n_offense_backfield n_defense_box n_blitzers n_pass_rushers", 1, 4),
                **filler(
                    "is_no_huddle is_motion is_screen_pass is_rpo is_trick_play is_qb_out_of_pocket "
                    "is_interception_worthy is_throw_away is_catchable_ball is_contested_ball "
                    "is_created_reception is_drop is_qb_sneak is_qb_fault_sack",
                    False,
                    4,
                ),
            }
        ),
    )

    snap_dc_rows = [
        ("2025-09-07T15:00:00Z", "OAK", "00-LVQB", "1001", "LV QB", "1", "Offense", "10", "Quarterback", "QB", 1, 1),
        (
            "2025-09-07T15:00:00Z",
            "OAK",
            "",
            "9002",
            "Rescued Player",
            "1",
            "Offense",
            "20",
            "Wide Receiver",
            "WR",
            1,
            1,
        ),
    ]
    for team_code, qb_id in (
        ("OAK", "00-LVQB"),
        ("KC", "00-KCQB"),
        ("BUF", "00-BUFQB"),
        ("LAR", "00-LAQB"),
        ("DEN", "00-DENQB"),
        ("CLE", "00-CLEQB"),
        ("SF", "00-SFQB"),
        ("NYJ", "00-NYJQB"),
    ):
        dt_str = "2025-09-06T15:00:00Z"
        snap_dc_rows.extend(
            [
                (dt_str, team_code, qb_id, "", f"{team_code} QB", "1", "Offense", "10", "QB", "QB", 1, 1),
                (dt_str, team_code, "", "9101", "RB1", "1", "Offense", "11", "RB", "RB", 1, 1),
                (dt_str, team_code, "", "9102", "WR1", "1", "Offense", "12", "WR", "WR", 1, 1),
                (dt_str, team_code, "", "9103", "TE1", "1", "Offense", "13", "TE", "TE", 1, 1),
                (dt_str, team_code, "", "9104", "K1", "3", "Special Teams", "30", "PK", "PK", 1, 1),
                (dt_str, team_code, "", "9105", "CB1", "2", "Base 4-3 D", "40", "CB", "CB", 1, 1),
            ]
        )
    up.put(
        "depth_charts",
        "depth_charts_2025.parquet",
        pl.DataFrame(
            snap_dc_rows,
            schema=words(
                "dt team gsis_id espn_id player_name pos_grp_id pos_grp pos_id pos_name pos_abb pos_slot pos_rank"
            ),
            orient="row",
        ),
    )

    up.put(
        "depth_charts_week",
        "depth_charts_2025.parquet",
        pl.DataFrame(
            {
                "season": pl.Series([2025] * 10, dtype=pl.Int32),
                "club_code": ["OAK", "KC", "BUF", "LAR", "OAK", "KC", "DEN", "CLE", "SF", "NYJ"],
                "week": pl.Series([1, 1, 22, 22, 2, 1, 2, 2, 3, 3], dtype=pl.Int32),
                "game_type": ["REG", "REG", "SB", "SB", "REG", "REG", "REG", "REG", "REG", "REG"],
                "depth_team": ["1", "1", "1", "1", "1", "3", "1", "1", "1", "1"],
                "formation": ["Offense"] * 10,
                "depth_position": ["QB", "QB", "QB", "QB", "QB", "\n    ", "QB", "QB", "QB", "QB"],
                "gsis_id": [
                    "00-LVQB",
                    "00-KCQB",
                    "00-BUFQB",
                    "00-LAQB",
                    "00-LVQB",
                    "00-INJONLY",
                    "00-DENQB",
                    "00-CLEQB",
                    "00-SFQB",
                    "00-NYJQB",
                ],
                "jersey_number": ["4", "15", "17", "9", "4", "88", "10", "11", "13", "8"],
                "position": ["QB", "QB", "QB", "QB", "QB", "TE", "QB", "QB", "QB", "QB"],
                **filler("last_name first_name football_name full_name elias_id", "x", 10),
            }
        ),
    )

    up.put(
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
                    "avg_time_to_throw avg_completed_air_yards avg_intended_air_yards avg_air_yards_differential "
                    "max_completed_air_distance avg_air_yards_to_sticks completion_percentage_above_expectation "
                    "avg_air_distance max_air_distance",
                    1.5,
                    3,
                ),
            }
        ),
    )
    up.put(
        "nextgen_stats",
        "ngs_rushing.parquet",
        pl.DataFrame(
            {
                "season": [2025, 2025],
                "season_type": ["REG", "POST"],
                "week": [1, 23],
                "player_gsis_id": ["00-LVRB", "00-BUFRB"],
                "percent_attempts_gte_eight_defenders": [25.0, 25.0],
                **filler(
                    "efficiency avg_time_to_los expected_rush_yards rush_yards_over_expected "
                    "rush_yards_over_expected_per_att rush_pct_over_expected",
                    1.5,
                    2,
                ),
            }
        ),
    )
    up.put(
        "nextgen_stats",
        "ngs_receiving.parquet",
        pl.DataFrame(
            {
                "season": [2025, 2025],
                "season_type": ["REG", "POST"],
                "week": [1, 23],
                "player_gsis_id": ["00-LVWR", "00-BUFWR"],
                "percent_share_of_intended_air_yards": [25.0, 25.0],
                **filler(
                    "avg_cushion avg_separation avg_intended_air_yards avg_yac avg_expected_yac "
                    "avg_yac_above_expectation",
                    1.5,
                    2,
                ),
            }
        ),
    )

    up.put(
        "pfr_advstats",
        "advstats_week_pass_2025.parquet",
        pl.DataFrame(
            {
                "game_id": [GAME_2025_1, GAME_2025_2, GAME_2025_3, GAME_2025_4],
                "pfr_player_id": ["LvQb00", "BufQb00", "DenQb00", "SfQb00"],
                "passing_drops": [1, 2, 0, 0],
                **filler(
                    "passing_drop_pct passing_bad_throws passing_bad_throw_pct times_sacked times_blitzed "
                    "times_hurried times_hit times_pressured times_pressured_pct",
                    1.0,
                    4,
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
        up.put(
            "pfr_advstats",
            f"advstats_week_{stat_kind}_2025.parquet",
            pl.DataFrame({"game_id": [GAME_2025_1], "pfr_player_id": [pfr_player_id], **filler(stat_columns, 1.0, 1)}),
        )

    ep_stat_columns = words(
        "pass_completions receptions pass_yards_gained rec_yards_gained rush_yards_gained "
        "pass_touchdown rec_touchdown rush_touchdown pass_two_point_conv rec_two_point_conv "
        "rush_two_point_conv pass_first_down rec_first_down rush_first_down pass_interception "
        "rec_interception pass_fantasy_points rec_fantasy_points rush_fantasy_points "
        "total_yards_gained total_touchdown total_first_down"
    )
    ep_rows = [
        (GAME_2025_1, "00-LVQB", "OAK", 0),
        (GAME_2025_1, "00-LVRB", "OAK", 0),
        (GAME_2025_1, "00-LVWR", "OAK", 20),
        (GAME_2025_1, "00-KCQB", "KC", 0),
        (GAME_2025_1, "00-KCRB", "KC", 0),
        (GAME_2025_1, "00-KCWR", "KC", 24),
        (GAME_2025_2, "00-BUFQB", "BUF", 0),
        (GAME_2025_2, "00-BUFRB", "BUF", 0),
        (GAME_2025_2, "00-BUFWR", "BUF", 22),
        (GAME_2025_2, "00-LAQB", "LAR", 0),
        (GAME_2025_2, "00-LARB", "LAR", 0),
        (GAME_2025_2, "00-LAWR", "LAR", 18),
        (GAME_2025_3, "00-DENQB", "DEN", 0),
        (GAME_2025_4, "00-SFQB", "SF", 0),
        (GAME_2025_1, None, "OAK", 0),
    ]
    ep_count = len(ep_rows)
    up.put(
        "latest-data",
        "ep_weekly_2025.parquet",
        pl.DataFrame(
            {
                "game_id": [row[0] for row in ep_rows],
                "player_id": [row[1] for row in ep_rows],
                "posteam": [row[2] for row in ep_rows],
                "season": ["2025"] * ep_count,
                "total_fantasy_points_exp": [12.5 + idx for idx in range(ep_count)],
                **{
                    f"{col}_exp": [float(row[3]) if col == "receptions" else 1.0 for row in ep_rows]
                    for col in ep_stat_columns
                },
                "receptions": [row[3] for row in ep_rows],
            }
        ),
    )


def write_dk_anchor_lake(root_dir: Path, *, include_anchors: bool = True, season_override: int | None = None) -> None:
    core_dir = root_dir / "core"
    clean_dir = root_dir / "clean"
    set_aside_dir = root_dir / "set_aside"
    core_dir.mkdir(parents=True, exist_ok=True)
    (core_dir / "play").mkdir(parents=True, exist_ok=True)
    set_aside_dir.mkdir(parents=True, exist_ok=True)

    for rel in (
        "schedules/games.parquet",
        "players/players.parquet",
        "depth_charts_snapshot/depth_charts_2025.parquet",
        "depth_charts_week/depth_charts_2024.parquet",
        "pbp/play_by_play_2024.parquet",
        "stats_player_week/stats_player_week_2024.parquet",
        "snap_counts/snap_counts_2024.parquet",
    ):
        (clean_dir / rel).parent.mkdir(parents=True, exist_ok=True)
        pl.DataFrame({"placeholder": [1]}).write_parquet(clean_dir / rel)

    games = (
        [
            ("2024_01_NYJ_SF", 2024, 1, "REG", "SF", "NYJ", 32, 19),
            ("2024_03_CAR_LV", 2024, 3, "REG", "LV", "CAR", 22, 36),
            ("2024_07_NYJ_PIT", 2024, 7, "REG", "PIT", "NYJ", 37, 15),
            ("2024_09_JAX_PHI", 2024, 9, "REG", "PHI", "JAX", 28, 23),
            ("2024_13_CLE_DEN", 2024, 13, "REG", "DEN", "CLE", 41, 32),
            ("2024_15_NYJ_JAX", 2024, 15, "REG", "JAX", "NYJ", 25, 32),
            ("2023_22_SF_KC", 2023, 22, "SB", "KC", "SF", 25, 22),
            ("2025_03_NYJ_TB", 2025, 3, "REG", "TB", "NYJ", 29, 27),
            ("2015_01_CIN_OAK", 2015, 1, "REG", "LV", "CIN", 13, 33),
        ]
        if include_anchors
        else [("2014_01_BUF_CHI", season_override or 2014, 1, "REG", "CHI", "BUF", 20, 23)]
    )
    pl.DataFrame(
        [
            {
                "game_id": gid,
                "season": season_override or ssn,
                "week": wk,
                "game_type": gt,
                "home_team": ht,
                "away_team": at,
                "home_score": hs,
                "away_score": aws,
                "kickoff_utc": datetime(2024, 9, 8, 17, 0, tzinfo=UTC),
            }
            for gid, ssn, wk, gt, ht, at, hs, aws in games
        ]
    ).write_parquet(core_dir / "game.parquet")

    team_rows = (
        [
            {
                "game_id": "2024_13_CLE_DEN",
                "team": "DEN",
                "season": 2024,
                "week": 13,
                "def_sacks": 3.0,
                "def_interceptions": 3,
                "fumble_recovery_opp": 0,
                "def_safeties": 0,
                "def_tds": 2,
                "special_teams_tds": 0,
                "fumble_recovery_tds": 0,
                "def_punt_blocks": 0,
                "def_pat_blocks": 0,
                "def_fg_blocks": 0,
                "def_2pt_made": 0,
                "points_allowed_excluding_offense": 32,
            },
            {
                "game_id": "2024_13_CLE_DEN",
                "team": "CLE",
                "season": 2024,
                "week": 13,
                "def_sacks": 0.0,
                "def_interceptions": 2,
                "fumble_recovery_opp": 0,
                "def_safeties": 0,
                "def_tds": 0,
                "special_teams_tds": 0,
                "fumble_recovery_tds": 0,
                "def_punt_blocks": 0,
                "def_pat_blocks": 0,
                "def_fg_blocks": 0,
                "def_2pt_made": 0,
                "points_allowed_excluding_offense": 29,
            },
        ]
        if include_anchors
        else [
            {
                "game_id": "2014_01_BUF_CHI",
                "team": "CHI",
                "season": season_override or 2014,
                "week": 1,
                "def_sacks": 2.0,
                "def_interceptions": 1,
                "fumble_recovery_opp": 0,
                "def_safeties": 0,
                "def_tds": 0,
                "special_teams_tds": 0,
                "fumble_recovery_tds": 0,
                "def_punt_blocks": 0,
                "def_pat_blocks": 0,
                "def_fg_blocks": 0,
                "def_2pt_made": 0,
                "points_allowed_excluding_offense": 23,
            }
        ]
    )
    pl.DataFrame(team_rows).write_parquet(core_dir / "team_game.parquet")

    def pg_row(game_id: str, gsis_id: str, season: int, team: str, ppr: float, **stats: int) -> dict[str, object]:
        base: dict[str, object] = {
            "game_id": game_id,
            "gsis_id": gsis_id,
            "season": season,
            "team": team,
            "fantasy_points_ppr": ppr,
            "passing_yards": 0,
            "passing_tds": 0,
            "passing_interceptions": 0,
            "rushing_yards": 0,
            "rushing_tds": 0,
            "receiving_yards": 0,
            "receiving_tds": 0,
            "receptions": 0,
            "fumbles_lost_total": 0,
            "sack_fumbles_lost": 0,
            "rushing_fumbles_lost": 0,
            "receiving_fumbles_lost": 0,
            "passing_2pt_conversions": 0,
            "rushing_2pt_conversions": 0,
            "receiving_2pt_conversions": 0,
            "special_teams_tds": 0,
            "offensive_fumble_recovery_tds": 0,
            "fg_made": 0,
            "fg_made_0_19": 0,
            "fg_made_20_29": 0,
            "fg_made_30_39": 0,
            "fg_made_40_49": 0,
            "fg_made_50_59": 0,
            "fg_made_60_": 0,
            "pat_made": 0,
        }
        base.update(stats)
        return base

    player_rows = (
        [
            pg_row("2015_01_CIN_OAK", "00-0031280", 2015, "LV", 3.24, passing_yards=61, rushing_yards=8),
            pg_row(
                "2015_01_CIN_OAK", "00-0027973", 2015, "CIN", 18.86, passing_yards=269, passing_tds=2, rushing_yards=1
            ),
            pg_row("2024_03_CAR_LV", "00-0031381", 2024, "LV", 8.0, receptions=4, receiving_yards=40),
            pg_row("2024_07_NYJ_PIT", "00-0031381", 2024, "NYJ", 6.0, receptions=3, receiving_yards=30),
            pg_row(
                "2024_15_NYJ_JAX",
                "00-0031381",
                2024,
                "NYJ",
                42.8,
                receptions=9,
                receiving_yards=198,
                receiving_tds=2,
                receiving_2pt_conversions=1,
            ),
            pg_row(
                "2023_22_SF_KC",
                "00-0033873",
                2023,
                "KC",
                25.92,
                passing_yards=333,
                passing_tds=2,
                passing_interceptions=1,
                rushing_yards=66,
            ),
            pg_row(
                "2024_13_CLE_DEN",
                "00-0031503",
                2024,
                "CLE",
                32.98,
                passing_yards=497,
                passing_tds=4,
                passing_interceptions=3,
                rushing_yards=11,
                passing_2pt_conversions=1,
            ),
            pg_row(
                "2024_09_JAX_PHI",
                "00-0034844",
                2024,
                "PHI",
                32.9,
                rushing_yards=159,
                rushing_tds=1,
                receptions=3,
                receiving_yards=40,
                receiving_tds=1,
                fumbles_lost_total=1,
                rushing_fumbles_lost=1,
            ),
            pg_row(
                "2024_01_NYJ_SF",
                "00-0038562",
                2024,
                "SF",
                0.0,
                fg_made=6,
                fg_made_20_29=1,
                fg_made_30_39=1,
                fg_made_40_49=2,
                fg_made_50_59=2,
                pat_made=2,
            ),
            pg_row("2025_03_NYJ_TB", "00-0038129", 2025, "TB", 0.0),
        ]
        if include_anchors
        else [pg_row("2014_01_BUF_CHI", "00-0000001", season_override or 2014, "CHI", 10.0, passing_yards=250)]
    )
    pl.DataFrame(player_rows).write_parquet(core_dir / "player_game.parquet")
    pl.DataFrame({"gsis_id": ["00-0031280"]}).write_parquet(core_dir / "player.parquet")
    pl.DataFrame({"game_id": ["2024_01_NYJ_SF"], "play_id": [1]}).write_parquet(core_dir / "play" / "play_2024.parquet")
    pl.DataFrame({"season": [2024], "week": [1], "team": ["SF"], "gsis_id": ["00-0038562"]}).write_parquet(
        core_dir / "player_week_availability.parquet"
    )
    pl.DataFrame(
        {"snapshot_utc": [datetime(2025, 1, 1, tzinfo=UTC)], "team": ["SF"], "pos_id": ["QB"], "pos_rank": [1]}
    ).write_parquet(core_dir / "depth_chart_snapshot.parquet")
    pl.DataFrame(
        {
            "season": [2024],
            "week": [1],
            "game_type": ["REG"],
            "team": ["SF"],
            "gsis_id": ["00-0038562"],
            "formation": ["Special Teams"],
            "depth_position": ["K"],
            "depth_rank": [1],
        }
    ).write_parquet(core_dir / "depth_chart_week.parquet")
    pl.DataFrame(
        {
            "game_id": ["2024_01_NYJ_SF"],
            "team": ["SF"],
            "formation": ["Special Teams"],
            "depth_position": ["K"],
            "pos_slot": [0],
            "depth_rank": [1],
            "player_key": ["00-0038562"],
        }
    ).write_parquet(core_dir / "game_depth_chart.parquet")


def run_core_validation_dict(lake: LakeStore) -> dict[str, CheckOutcome]:
    conn = duckdb.connect(":memory:")
    try:
        checks = build_core_validation_checks(
            lake.core_dir,
            lake.clean_dir,
            lake.set_aside_dir,
            CORE_TABLE_KEYS,
            connection=conn,
        )
        report = run_checks(conn, checks)
    finally:
        conn.close()
    assert all(outcome.query_error is None for outcome in report.outcomes)
    return {outcome.name: outcome for outcome in report.outcomes}


def run_dk_validation_dict(lake: LakeStore) -> dict[str, CheckOutcome]:
    conn = duckdb.connect(":memory:")
    try:
        checks = build_core_validation_checks(
            lake.core_dir,
            lake.clean_dir,
            lake.set_aside_dir,
            CORE_TABLE_KEYS,
            connection=conn,
        )
        dk_checks = [check for check in checks if check.name.startswith("dk_")]
        report = run_checks(conn, dk_checks)
    finally:
        conn.close()
    assert all(outcome.query_error is None for outcome in report.outcomes)
    return {outcome.name: outcome for outcome in report.outcomes}


@pytest.fixture(scope="module")
def shared_built_lake(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, Path, Path]:
    base_dir = tmp_path_factory.mktemp("e2e_shared_lake")
    upstream_dir = base_dir / "upstream"
    lake_dir = base_dir / "lake"
    catalog_path = base_dir / "datasets.yml"
    populate_multi_era_upstream(upstream_dir, catalog_path)

    lake = LakeStore(lake_dir)
    run_update(load_catalog(catalog_path), LocalFolderSource(upstream_dir), lake)
    summary = build_core_tables(lake)
    assert summary.published
    assert summary.report.passed
    return lake_dir, upstream_dir, catalog_path


def copy_shared_lake(shared_built_lake: tuple[Path, Path, Path], tmp_path: Path) -> tuple[Path, Path, Path]:
    src_lake, src_upstream, src_catalog = shared_built_lake
    dst_lake = tmp_path / "lake"
    dst_upstream = tmp_path / "upstream"
    dst_catalog = tmp_path / "datasets.yml"
    shutil.copytree(src_lake, dst_lake)
    shutil.copytree(src_upstream, dst_upstream)
    shutil.copyfile(src_catalog, dst_catalog)
    return dst_lake, dst_upstream, dst_catalog


def test_f1_connect_lake_registers_core_clean_set_aside_views(shared_built_lake: tuple[Path, Path, Path]):
    lake_dir, _, _ = shared_built_lake
    with connect_lake(lake_dir) as conn:
        res = run_read_only_query(
            conn,
            "SELECT table_schema, table_name FROM information_schema.tables "
            "WHERE table_schema IN ('core', 'clean', 'set_aside') ORDER BY table_schema, table_name",
        )
        tables = set(res.rows)
        for core_table in CORE_TABLE_NAMES:
            assert ("core", core_table) in tables
        assert ("clean", "schedules") in tables
        assert ("clean", "injuries") in tables
        assert ("set_aside", "stats_player_week") in tables
        assert ("set_aside", "expected_fantasy_points_week") in tables
        counts = run_read_only_query(conn, "SELECT count(*) FROM core.game").rows[0][0]
        assert counts == 260


def test_f1_connect_lake_reads_partitioned_play_glob(shared_built_lake: tuple[Path, Path, Path]):
    lake_dir, _, _ = shared_built_lake
    with connect_lake(lake_dir) as conn:
        res = run_read_only_query(conn, "SELECT count(*), min(season), max(season) FROM core.play")
        assert res.rows == ((524, 2014, 2025),)


def test_f1_connect_lake_unions_schema_evolving_clean_datasets(shared_built_lake: tuple[Path, Path, Path]):
    lake_dir, _, _ = shared_built_lake
    with connect_lake(lake_dir) as conn:
        res = run_read_only_query(
            conn,
            "SELECT season, season_type, date_modified FROM clean.injuries ORDER BY season, gsis_id",
        )
        assert len(res.rows) == 3
        assert res.rows[0][0] == 2014
        assert res.rows[0][1] is None
        assert res.rows[0][2] is not None
        assert res.rows[1][0] == 2025
        assert res.rows[1][1] == "REG"
        assert res.rows[1][2] is None


def test_f1_connect_lake_enforces_utc_timezone(shared_built_lake: tuple[Path, Path, Path]):
    lake_dir, _, _ = shared_built_lake
    with connect_lake(lake_dir) as conn:
        tz = run_read_only_query(conn, "SELECT current_setting('TimeZone') AS tz")
        assert tz.rows == (("UTC",),)
        kickoffs = run_read_only_query(
            conn,
            f"SELECT strftime(kickoff_utc AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%SZ') "
            f"FROM core.game WHERE game_id IN ('{GAME_2025_1}', '{GAME_2025_2}') ORDER BY game_id",
        )
        assert kickoffs.rows == (("2025-09-07T17:00:00Z",), ("2026-02-08T23:30:00Z",))


def test_f1_connect_lake_honors_nfl_lake_root_env(
    shared_built_lake: tuple[Path, Path, Path], monkeypatch: pytest.MonkeyPatch
):
    lake_dir, _, _ = shared_built_lake
    monkeypatch.setenv("NFL_LAKE_ROOT", str(lake_dir))
    with connect_lake() as conn:
        res = run_read_only_query(conn, f"SELECT home_team FROM core.game WHERE game_id = '{GAME_2025_1}'")
        assert res.rows == (("LV",),)


def test_f1_run_read_only_query_returns_deterministic_result(shared_built_lake: tuple[Path, Path, Path]):
    lake_dir, _, _ = shared_built_lake
    sql = (
        "WITH totals AS (SELECT season, count(*) AS games FROM core.game GROUP BY season) "
        "SELECT season, games FROM totals ORDER BY season"
    )
    with connect_lake(lake_dir) as conn:
        first = run_read_only_query(conn, sql)
        second = run_read_only_query(conn, sql)
        assert first == second
        assert first.columns == ("season", "games")
        assert first.rows == ((2014, 256), (2025, 4))


def test_f2_query_cli_inline_sql_core_table(
    shared_built_lake: tuple[Path, Path, Path], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    lake_dir, _, _ = shared_built_lake
    code, out, err = run_cli(
        monkeypatch,
        capsys,
        lake_dir,
        "query",
        "SELECT game_id, home_score FROM core.game WHERE season = 2025 ORDER BY game_id",
        "--format",
        "json",
    )
    assert code == 0 and err == ""
    payload = json.loads(out)
    assert payload == [
        {"game_id": GAME_2025_1, "home_score": 14},
        {"game_id": GAME_2025_3, "home_score": 21},
        {"game_id": GAME_2025_4, "home_score": 26},
        {"game_id": GAME_2025_2, "home_score": 17},
    ]


def test_f2_query_cli_sql_file_execution(
    shared_built_lake: tuple[Path, Path, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    lake_dir, _, _ = shared_built_lake
    sql = (
        "SELECT g.game_id, i.report_status FROM core.game g "
        "JOIN clean.injuries i ON i.season = g.season WHERE g.game_id = '2025_01_KC_OAK' "
        "ORDER BY i.gsis_id"
    )
    sql_file = tmp_path / "joined.sql"
    sql_file.write_text(sql, encoding="utf-8")

    code_inline, out_inline, err_inline = run_cli(monkeypatch, capsys, lake_dir, "query", sql, "--format", "csv")
    code_file, out_file, err_file = run_cli(
        monkeypatch, capsys, lake_dir, "query", "--file", str(sql_file), "--format", "csv"
    )
    assert code_inline == 0 and code_file == 0
    assert err_inline == "" and err_file == ""
    assert out_file == out_inline
    rows = list(csv.reader(io.StringIO(out_file)))
    assert rows[1:] == [[GAME_2025_1, "Out"], [GAME_2025_1, "Questionable"]]


def test_f2_query_cli_joins_across_core_clean_set_aside(
    shared_built_lake: tuple[Path, Path, Path], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    lake_dir, _, _ = shared_built_lake
    sql = (
        "SELECT pg.game_id, p.display_name, sa.season AS set_aside_season "
        "FROM core.player_game pg "
        "JOIN clean.players p ON p.gsis_id = pg.gsis_id "
        "JOIN set_aside.stats_player_week sa ON sa.game_id = pg.game_id "
        "WHERE pg.gsis_id = '00-LVQB'"
    )
    code, out, err = run_cli(monkeypatch, capsys, lake_dir, "query", sql, "--format", "json")
    assert code == 0 and err == ""
    assert json.loads(out) == [{"game_id": GAME_2025_1, "display_name": "LV QB", "set_aside_season": 2025}]


def test_f2_query_cli_deterministic_repeated_runs(shared_built_lake: tuple[Path, Path, Path]):
    lake_dir, _, _ = shared_built_lake
    sql = "SELECT game_id, home_team, away_team FROM core.game WHERE season = 2025 ORDER BY game_id"
    first = run_subprocess_cli(lake_dir, "query", sql, "--format", "table")
    second = run_subprocess_cli(lake_dir, "query", sql, "--format", "table")
    assert first.returncode == 0 and second.returncode == 0
    assert first.stdout == second.stdout
    assert first.stderr == "" and second.stderr == ""


def test_f2_query_cli_handles_aggregations_and_ctes(
    shared_built_lake: tuple[Path, Path, Path], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    lake_dir, _, _ = shared_built_lake
    sql = (
        "WITH play_sums AS (SELECT game_id, sum(passing_yards) AS p_yds FROM core.play WHERE season = 2025 GROUP BY game_id), "
        "team_sums AS (SELECT game_id, sum(passing_yards) AS t_yds FROM core.team_game WHERE season = 2025 GROUP BY game_id) "
        "SELECT count(*) AS matched FROM play_sums JOIN team_sums USING (game_id) WHERE p_yds = t_yds"
    )
    code, out, err = run_cli(monkeypatch, capsys, lake_dir, "query", sql, "--format", "json")
    assert code == 0 and err == ""
    assert json.loads(out) == [{"matched": 4}]


def test_f3_profile_cli_core_table_all_columns(
    shared_built_lake: tuple[Path, Path, Path], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    lake_dir, _, _ = shared_built_lake
    code, out, err = run_cli(monkeypatch, capsys, lake_dir, "profile", "core.player_game", "--format", "json")
    assert code == 0 and err == ""
    payload = json.loads(out)
    assert payload["table"] == "core.player_game"
    assert payload["has_season"] is True
    seasons = {entry["season"] for entry in payload["entries"]}
    assert seasons == {2014, 2025}
    columns = {entry["column"] for entry in payload["entries"]}
    assert {"passing_yards", "offense_snaps", "expected_total_fantasy_points", "fumbles_lost_total"} <= columns


def test_f3_profile_cli_selected_columns_subset(
    shared_built_lake: tuple[Path, Path, Path], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    lake_dir, _, _ = shared_built_lake
    code, out, err = run_cli(
        monkeypatch,
        capsys,
        lake_dir,
        "profile",
        "core.game",
        "kickoff_utc",
        "spread_line",
        "home_team",
        "--format",
        "json",
    )
    assert code == 0 and err == ""
    payload = json.loads(out)
    assert [entry["column"] for entry in payload["entries"] if entry["season"] == 2025] == [
        "kickoff_utc",
        "spread_line",
        "home_team",
    ]
    for fmt in ("table", "csv"):
        fmt_code, fmt_out, fmt_err = run_cli(
            monkeypatch, capsys, lake_dir, "profile", "core.game", "spread_line", "--format", fmt
        )
        assert fmt_code == 0 and fmt_err == ""
        assert "spread_line" in fmt_out


def test_f3_profile_cli_clean_schema_evolving_table(
    shared_built_lake: tuple[Path, Path, Path], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    lake_dir, _, _ = shared_built_lake
    code, out, err = run_cli(
        monkeypatch, capsys, lake_dir, "profile", "clean.injuries", "date_modified", "season_type", "--format", "json"
    )
    assert code == 0 and err == ""
    entries = {(entry["season"], entry["column"]): entry for entry in json.loads(out)["entries"]}
    assert entries[(2014, "date_modified")]["null_rate"] == 0.0
    assert entries[(2014, "season_type")]["null_rate"] == 1.0
    assert entries[(2025, "date_modified")]["null_rate"] == 1.0
    assert entries[(2025, "season_type")]["null_rate"] == 0.0


def test_f3_profile_cli_unqualified_table_name(
    shared_built_lake: tuple[Path, Path, Path], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    lake_dir, _, _ = shared_built_lake
    code, out, err = run_cli(monkeypatch, capsys, lake_dir, "profile", "game", "home_score", "--format", "json")
    assert code == 0 and err == ""
    payload = json.loads(out)
    assert payload["table"] == "core.game"
    with connect_lake(lake_dir) as conn:
        api_profile = profile_table(conn, "game", ["home_score"])
        assert api_profile.table == "core.game"
        assert [entry.season for entry in api_profile.entries] == [2014, 2025]


def test_f3_profile_api_numeric_vs_nonnumeric_stats(shared_built_lake: tuple[Path, Path, Path]):
    lake_dir, _, _ = shared_built_lake
    with connect_lake(lake_dir) as conn:
        game_prof = profile_table(conn, "core.game", ["spread_line", "game_id"])
        entries = {(e.season, e.column): e for e in game_prof.entries}
        spread_2025 = entries[(2025, "spread_line")]
        assert spread_2025.min_value == -3.5
        assert spread_2025.max_value == 6.5
        assert spread_2025.median_value == 3.5
        gid_2025 = entries[(2025, "game_id")]
        assert gid_2025.min_value is None
        assert gid_2025.median_value is None
        assert gid_2025.max_value is None
        assert gid_2025.distinct_count == 4


def test_f4_quality_report_retains_all_era_and_adds_since_2016(shared_built_lake: tuple[Path, Path, Path]):
    lake_dir, _, _ = shared_built_lake
    report = LakeStore(lake_dir).load_quality_report()
    assert report is not None
    play_prof = report.table_profiles["play"]
    assert play_prof.season_min == 2014
    assert play_prof.season_max == 2025
    assert play_prof.latest_season == 2025
    assert play_prof.null_rates["epa"] > 0.9
    assert play_prof.null_rates_since_2016["epa"] == 0.0
    assert play_prof.null_rates_latest_season["epa"] == 0.0


def test_f4_quality_report_isolates_recent_regression_from_pre_2016_average(
    shared_built_lake: tuple[Path, Path, Path], tmp_path: Path
):
    lake_dir, _, _ = copy_shared_lake(shared_built_lake, tmp_path)
    pbp_2025_path = lake_dir / "clean" / "pbp" / "play_by_play_2025.parquet"
    pbp_2025 = pl.read_parquet(pbp_2025_path)
    pbp_2025.with_columns(
        pl.when(pl.col("game_id") == GAME_2025_1)
        .then(pl.lit(None, dtype=pl.Float64))
        .otherwise(pl.col("epa"))
        .alias("epa")
    ).write_parquet(pbp_2025_path)

    summary = build_core_tables(LakeStore(lake_dir))
    assert summary.published
    report = LakeStore(lake_dir).load_quality_report()
    assert report is not None
    play_prof = report.table_profiles["play"]
    assert play_prof.null_rates_latest_season["epa"] == round(4 / 12, 6)
    assert play_prof.null_rates_since_2016["epa"] == round(4 / 12, 6)
    assert play_prof.null_rates["epa"] > play_prof.null_rates_since_2016["epa"] > 0.0


def _build_two_season_lake(
    base_dir: Path, earlier_season: int, earlier_reg_count: int, latest_season: int
) -> LakeStore:
    lake = LakeStore(base_dir / "lake")

    def put_clean(dataset_name: str, filename: str, frame: pl.DataFrame) -> None:
        dest = lake.clean_file_path(dataset_name, filename)
        dest.parent.mkdir(parents=True, exist_ok=True)
        frame.write_parquet(dest)

    earlier_specs = [
        (
            idx,
            f"{earlier_season}_{(idx // 16) + 1:02d}_{NFL_FRANCHISE_CODES[2 * (idx % 16) + 1]}_{NFL_FRANCHISE_CODES[2 * (idx % 16)]}_{idx:03d}",
            (idx // 16) + 1,
            NFL_FRANCHISE_CODES[2 * (idx % 16)],
            NFL_FRANCHISE_CODES[2 * (idx % 16) + 1],
            (date(earlier_season, 9, 7) + timedelta(days=7 * (idx // 16))).isoformat(),
        )
        for idx in range(earlier_reg_count)
    ]
    latest_spec = (
        0,
        f"{latest_season}_01_{NFL_FRANCHISE_CODES[1]}_{NFL_FRANCHISE_CODES[0]}",
        1,
        NFL_FRANCHISE_CODES[0],
        NFL_FRANCHISE_CODES[1],
        f"{latest_season}-09-07",
    )

    def sched_row(
        gid: str, ssn: int, wk: int, home_code: str, away_code: str, gday: str, temp_val: int | None
    ) -> dict[str, object]:
        return {
            "game_id": gid,
            "season": ssn,
            "game_type": "REG",
            "week": wk,
            "gameday": gday,
            "gametime": "13:00",
            "home_team": home_code,
            "away_team": away_code,
            "home_score": 14,
            "away_score": 7,
            "spread_line": 3.0,
            "location": "Home",
            "home_qb_id": f"00-QB{ssn}{home_code}",
            "away_qb_id": f"00-QB{ssn}{away_code}",
            "home_qb_name": f"{home_code} QB {ssn}",
            "away_qb_name": f"{away_code} QB {ssn}",
            "home_rest": 7,
            "away_rest": 7,
            "total_line": 44.0,
            "home_moneyline": -150,
            "away_moneyline": 130,
            "weekday": "Sunday",
            "roof": "outdoors",
            "surface": "grass",
            "home_coach": "CH",
            "away_coach": "CA",
            "referee": "Ref",
            "stadium_id": f"{home_code}00",
            "stadium": "Stadium",
            "old_game_id": gid,
            "pfr": gid,
            "espn": gid,
            "result": 7,
            "total": 21,
            "overtime": 0,
            "div_game": 1,
            "home_spread_odds": -110,
            "away_spread_odds": -110,
            "over_odds": -110,
            "under_odds": -110,
            "temp": temp_val,
            "wind": 5,
        }

    sched_rows = [
        sched_row(gid, earlier_season, wk, home_code, away_code, gday, 65)
        for _idx, gid, wk, home_code, away_code, gday in earlier_specs
    ] + [sched_row(latest_spec[1], latest_season, 1, latest_spec[3], latest_spec[4], latest_spec[5], None)]
    put_clean("schedules", "games.parquet", pl.DataFrame(sched_rows, infer_schema_length=None))

    all_rosters: list[tuple] = []
    all_injuries: list[dict[str, object]] = []
    all_dc_week: list[tuple] = []
    all_dc_snap: list[tuple] = []

    def write_season_data(ssn: int, specs: list[tuple[int, str, int, str, str, str]]) -> None:
        team_rows = []
        player_rows = []
        snap_rows = []
        pbp_rows = []
        ep_rows = []
        for idx, gid, wk, home_code, away_code, gday in specs:
            hqb = f"00-QB{ssn}{home_code}"
            aqb = f"00-QB{ssn}{away_code}"
            hpfr = f"Qb{ssn}{home_code}"
            apfr = f"Qb{ssn}{away_code}"
            team_rows.extend(
                [
                    {
                        "game_id": gid,
                        "team": home_code,
                        "opponent_team": away_code,
                        "season": ssn,
                        "week": wk,
                        "season_type": "REG",
                        "completions": 15,
                        "attempts": 25,
                        "passing_yards": 180,
                        "passing_tds": 1,
                        "passing_interceptions": 0,
                        "carries": 20,
                        "rushing_yards": 90,
                        "rushing_tds": 1,
                        "receptions": 15,
                        "targets": 22,
                        "receiving_yards": 180,
                        "receiving_tds": 1,
                        "fg_made": 0,
                        "fg_att": 0,
                        "pat_made": 2,
                        "pat_att": 2,
                        "def_tds": 0,
                        "special_teams_tds": 0,
                        "fumble_recovery_tds": 0,
                        "rushing_2pt_conversions": 0,
                        "receiving_2pt_conversions": 0,
                        "def_2pt_made": 0,
                        "def_safeties": 0,
                        "def_sacks": 1.0,
                        "def_interceptions": 0,
                        "fumble_recovery_opp": 0,
                        "def_punt_blocks": 0,
                        "def_pat_blocks": 0,
                        "def_fg_blocks": 0,
                    },
                    {
                        "game_id": gid,
                        "team": away_code,
                        "opponent_team": home_code,
                        "season": ssn,
                        "week": wk,
                        "season_type": "REG",
                        "completions": 12,
                        "attempts": 20,
                        "passing_yards": 140,
                        "passing_tds": 1,
                        "passing_interceptions": 0,
                        "carries": 18,
                        "rushing_yards": 70,
                        "rushing_tds": 0,
                        "receptions": 12,
                        "targets": 18,
                        "receiving_yards": 140,
                        "receiving_tds": 1,
                        "fg_made": 0,
                        "fg_att": 0,
                        "pat_made": 1,
                        "pat_att": 1,
                        "def_tds": 0,
                        "special_teams_tds": 0,
                        "fumble_recovery_tds": 0,
                        "rushing_2pt_conversions": 0,
                        "receiving_2pt_conversions": 0,
                        "def_2pt_made": 0,
                        "def_safeties": 0,
                        "def_sacks": 1.0,
                        "def_interceptions": 0,
                        "fumble_recovery_opp": 0,
                        "def_punt_blocks": 0,
                        "def_pat_blocks": 0,
                        "def_fg_blocks": 0,
                    },
                ]
            )
            player_rows.extend(
                [
                    make_stats_player_row(
                        gid,
                        hqb,
                        ssn,
                        wk,
                        "REG",
                        home_code,
                        away_code,
                        "QB",
                        f"{home_code} QB {ssn}",
                        completions=15,
                        attempts=25,
                        passing_yards=180,
                        passing_tds=1,
                        receptions=15,
                        targets=22,
                        receiving_yards=180,
                        receiving_tds=1,
                        carries=20,
                        rushing_yards=90,
                        rushing_tds=1,
                    ),
                    make_stats_player_row(
                        gid,
                        aqb,
                        ssn,
                        wk,
                        "REG",
                        away_code,
                        home_code,
                        "QB",
                        f"{away_code} QB {ssn}",
                        completions=12,
                        attempts=20,
                        passing_yards=140,
                        passing_tds=1,
                        receptions=12,
                        targets=18,
                        receiving_yards=140,
                        receiving_tds=1,
                        carries=18,
                        rushing_yards=70,
                    ),
                ]
            )
            snap_rows.extend(
                [
                    (gid, ssn, home_code, away_code, hpfr, "QB", 60, 1.0, hpfr, 0, 0.0, 0, 0.0),
                    (gid, ssn, away_code, home_code, apfr, "QB", 60, 1.0, apfr, 0, 0.0, 0, 0.0),
                ]
            )
            if ssn >= 2016:
                for tc, oc in ((home_code, away_code), (away_code, home_code)):
                    for slot in range(1, 11):
                        ol_pfr = f"{tc}Ol{slot:02d}"
                        snap_rows.append((gid, ssn, tc, oc, ol_pfr, "OL", 60, 1.0, ol_pfr, 0, 0.0, 0, 0.0))
            pbp_rows.extend(
                [
                    (gid, 1.0, ssn, wk, home_code, away_code, home_code, away_code, 180.0, 90.0, 0.0, 1, 1, gday),
                    (gid, 2.0, ssn, wk, home_code, away_code, away_code, home_code, 140.0, 70.0, 0.0, 1, 0, gday),
                ]
            )
            if ssn >= 2016:
                all_rosters.extend(
                    [
                        (
                            ssn,
                            wk,
                            "REG",
                            home_code,
                            hqb,
                            f"E{hpfr}",
                            f"{home_code} QB {ssn}",
                            hpfr,
                            "QB",
                            "QB",
                            "ACT",
                            "A01",
                            4,
                            "S",
                            "Y",
                        ),
                        (
                            ssn,
                            wk,
                            "REG",
                            away_code,
                            aqb,
                            f"E{apfr}",
                            f"{away_code} QB {ssn}",
                            apfr,
                            "QB",
                            "QB",
                            "ACT",
                            "A01",
                            15,
                            "S",
                            "Y",
                        ),
                    ]
                )
                for tc in (home_code, away_code):
                    for slot in range(1, 11):
                        ol_pfr = f"{tc}Ol{slot:02d}"
                        all_rosters.append(
                            (
                                ssn,
                                wk,
                                "REG",
                                tc,
                                f"00-{tc}OL{slot:02d}",
                                f"E{ol_pfr}",
                                f"{tc} OL {slot}",
                                ol_pfr,
                                "OL",
                                "OL",
                                "ACT",
                                "A01",
                                60 + slot,
                                "S",
                                "Y",
                            )
                        )
                if ssn <= 2024:
                    all_dc_week.extend(
                        [
                            (ssn, home_code, wk, "REG", "1", "Offense", "QB", hqb, "4", "QB", "x", "x", "x", "x", "x"),
                            (ssn, away_code, wk, "REG", "1", "Offense", "QB", aqb, "15", "QB", "x", "x", "x", "x", "x"),
                        ]
                    )
                if ssn >= 2025 and idx < 16:
                    dt_str = f"{ssn}-09-06T15:00:00Z"
                    for tc, qid in ((home_code, hqb), (away_code, aqb)):
                        all_dc_snap.extend(
                            [
                                (dt_str, tc, qid, "", f"{tc} QB", "1", "Offense", "10", "QB", "QB", 1, 1),
                                (dt_str, tc, "", "9101", "RB1", "1", "Offense", "11", "RB", "RB", 1, 1),
                                (dt_str, tc, "", "9102", "WR1", "1", "Offense", "12", "WR", "WR", 1, 1),
                                (dt_str, tc, "", "9103", "TE1", "1", "Offense", "13", "TE", "TE", 1, 1),
                                (dt_str, tc, "", "9104", "K1", "3", "Special Teams", "30", "PK", "PK", 1, 1),
                                (dt_str, tc, "", "9105", "CB1", "2", "Base 4-3 D", "40", "CB", "CB", 1, 1),
                            ]
                        )
                if idx == 0:
                    all_injuries.append(
                        {
                            "season": ssn,
                            "week": 1,
                            "game_type": "REG",
                            "team": home_code,
                            "gsis_id": hqb,
                            "position": "QB",
                            "report_primary_injury": "Ankle",
                            "report_secondary_injury": None,
                            "report_status": "Questionable",
                            "practice_primary_injury": "Ankle",
                            "practice_secondary_injury": None,
                            "practice_status": "Limited Participation in Practice",
                            "date_modified": datetime(ssn, 9, 5, 19 if ssn >= 2021 else 12, 0, tzinfo=UTC),
                        }
                    )
                ep_rows.extend(
                    [
                        (gid, hqb, home_code, str(ssn), 15.0, 15.0, 15),
                        (gid, aqb, away_code, str(ssn), 12.0, 12.0, 12),
                    ]
                )
                for tc in (home_code, away_code):
                    for slot in range(1, 11):
                        ep_rows.append((gid, f"00-{tc}OL{slot:02d}", tc, str(ssn), 0.0, 0.0, 0))

        put_clean("stats_team_week", f"stats_team_week_{ssn}.parquet", pl.DataFrame(team_rows))
        put_clean("stats_player_week", f"stats_player_week_{ssn}.parquet", pl.DataFrame(player_rows))
        put_clean(
            "snap_counts",
            f"snap_counts_{ssn}.parquet",
            pl.DataFrame(
                snap_rows,
                schema=words(
                    "game_id season team opponent pfr_player_id position offense_snaps offense_pct "
                    "player defense_snaps defense_pct st_snaps st_pct"
                ),
                orient="row",
            ),
        )
        put_clean(
            "pbp",
            f"play_by_play_{ssn}.parquet",
            pl.DataFrame(
                pbp_rows,
                schema=words(
                    "game_id play_id season week home_team away_team posteam defteam "
                    "passing_yards rushing_yards lateral_rushing_yards pass_touchdown rush_touchdown game_date"
                ),
                orient="row",
            ).with_columns(
                pl.lit("pass").alias("play_type"),
                pl.lit(1.0).alias("qb_dropback"),
                pl.lit(None, dtype=pl.String).alias("passer_player_id"),
                pl.lit(None, dtype=pl.String).alias("rusher_player_id"),
                pl.col("play_id").alias("order_sequence"),
                pl.lit(7.0).alias("total_home_score"),
                pl.lit(0.0).alias("total_away_score"),
                pl.lit("Overcast" if ssn == latest_season else "Clear Temp: 65° F, Wind: N 5 mph").alias("weather"),
                *[pl.lit("x").alias(col) for col in ("stadium", "game_stadium", "stadium_id", "roof", "surface")],
                pl.lit(None if ssn == latest_season else 65, dtype=pl.Int64).alias("temp"),
                pl.lit(5).alias("wind"),
                pl.lit(0.0 if ssn >= 2016 else None, dtype=pl.Float64).alias("epa"),
                pl.lit(0).alias("touchdown"),
                pl.lit(0).alias("fumble"),
                pl.lit(0).alias("interception"),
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
        if ep_rows:
            ep_cols = words(
                "pass_completions pass_yards_gained rec_yards_gained rush_yards_gained "
                "pass_touchdown rec_touchdown rush_touchdown pass_two_point_conv rec_two_point_conv "
                "rush_two_point_conv pass_first_down rec_first_down rush_first_down pass_interception "
                "rec_interception pass_fantasy_points rec_fantasy_points rush_fantasy_points "
                "total_yards_gained total_touchdown total_first_down"
            )
            put_clean(
                "expected_fantasy_points_week",
                f"ep_weekly_{ssn}.parquet",
                pl.DataFrame(
                    {
                        "game_id": [r[0] for r in ep_rows],
                        "player_id": [r[1] for r in ep_rows],
                        "posteam": [r[2] for r in ep_rows],
                        "season": [r[3] for r in ep_rows],
                        "total_fantasy_points_exp": [r[4] for r in ep_rows],
                        "receptions_exp": [r[5] for r in ep_rows],
                        **{f"{c}_exp": [1.0] * len(ep_rows) for c in ep_cols},
                        "receptions": [r[6] for r in ep_rows],
                    }
                ),
            )

    write_season_data(earlier_season, earlier_specs)
    write_season_data(latest_season, [latest_spec])

    all_players = []
    seen_qbs: set[str] = set()
    for ssn, specs in ((earlier_season, earlier_specs), (latest_season, [latest_spec])):
        for _idx, _gid, _wk, home_code, away_code, _gday in specs:
            for tc in (home_code, away_code):
                qid = f"00-QB{ssn}{tc}"
                if qid not in seen_qbs:
                    seen_qbs.add(qid)
                    qpfr = f"Qb{ssn}{tc}"
                    all_players.append((qid, f"{tc} QB {ssn}", "QB", tc, tc, qpfr, f"E{qpfr}"))
    if latest_season >= 2016:
        for tc in NFL_FRANCHISE_CODES:
            for slot in range(1, 11):
                ol_pfr = f"{tc}Ol{slot:02d}"
                all_players.append((f"00-{tc}OL{slot:02d}", f"{tc} OL {slot}", "OL", tc, tc, ol_pfr, f"E{ol_pfr}"))
    put_clean(
        "players",
        "players.parquet",
        pl.DataFrame(
            all_players,
            schema=["gsis_id", "display_name", "position", "latest_team", "draft_team", "pfr_id", "espn_id"],
            orient="row",
        ).with_columns(
            pl.lit(earlier_season).alias("rookie_season"),
            pl.lit(latest_season).alias("last_season"),
            pl.lit("1995-05-01").alias("birth_date"),
        ),
    )

    roster_schema = {
        "season": pl.Int64,
        "week": pl.Int64,
        "game_type": pl.String,
        "team": pl.String,
        "gsis_id": pl.String,
        "espn_id": pl.String,
        "full_name": pl.String,
        "pfr_id": pl.String,
        "position": pl.String,
        "depth_chart_position": pl.String,
        "status": pl.String,
        "status_description_abbr": pl.String,
        "jersey_number": pl.Int64,
        "sleeper_id": pl.String,
        "yahoo_id": pl.String,
    }
    put_clean(
        "weekly_rosters",
        "roster_weekly.parquet",
        pl.DataFrame(all_rosters, schema=roster_schema, orient="row"),
    )
    inj_schema = {
        "season": pl.Int64,
        "week": pl.Int64,
        "game_type": pl.String,
        "team": pl.String,
        "gsis_id": pl.String,
        "position": pl.String,
        "report_primary_injury": pl.String,
        "report_secondary_injury": pl.String,
        "report_status": pl.String,
        "practice_primary_injury": pl.String,
        "practice_secondary_injury": pl.String,
        "practice_status": pl.String,
        "date_modified": pl.Datetime("us", "UTC"),
    }
    put_clean(
        "injuries",
        "injuries.parquet",
        pl.DataFrame(all_injuries, schema=inj_schema),
    )
    dc_week_schema = {
        "season": pl.Int32,
        "club_code": pl.String,
        "week": pl.Int32,
        "game_type": pl.String,
        "depth_team": pl.String,
        "formation": pl.String,
        "depth_position": pl.String,
        "gsis_id": pl.String,
        "jersey_number": pl.String,
        "position": pl.String,
        "last_name": pl.String,
        "first_name": pl.String,
        "football_name": pl.String,
        "full_name": pl.String,
        "elias_id": pl.String,
    }
    put_clean(
        "depth_charts_week",
        "depth_charts_week.parquet",
        pl.DataFrame(all_dc_week, schema=dc_week_schema, orient="row"),
    )
    dc_snap_schema = {
        "dt": pl.String,
        "team": pl.String,
        "gsis_id": pl.String,
        "espn_id": pl.String,
        "player_name": pl.String,
        "pos_grp_id": pl.String,
        "pos_grp": pl.String,
        "pos_id": pl.String,
        "pos_name": pl.String,
        "pos_abb": pl.String,
        "pos_slot": pl.Int64,
        "pos_rank": pl.Int64,
    }
    put_clean(
        "depth_charts_snapshot",
        "depth_charts_snapshot.parquet",
        pl.DataFrame(all_dc_snap, schema=dc_snap_schema, orient="row"),
    )

    ngs_pass_cols = words(
        "attempts avg_time_to_throw avg_completed_air_yards avg_intended_air_yards avg_air_yards_differential "
        "aggressiveness max_completed_air_distance avg_air_yards_to_sticks expected_completion_percentage "
        "completion_percentage_above_expectation avg_air_distance max_air_distance"
    )
    ngs_rush_cols = words(
        "efficiency percent_attempts_gte_eight_defenders avg_time_to_los expected_rush_yards "
        "rush_yards_over_expected rush_yards_over_expected_per_att rush_pct_over_expected"
    )
    ngs_rec_cols = words(
        "avg_cushion avg_separation avg_intended_air_yards percent_share_of_intended_air_yards "
        "avg_yac avg_expected_yac avg_yac_above_expectation"
    )
    strict_ngs_keys: list[tuple[int, str, int, str]] = []
    strict_pfr_keys: list[tuple[str, str]] = []
    for ssn, specs in ((earlier_season, earlier_specs), (latest_season, [latest_spec])):
        if ssn < 2016:
            continue
        for _idx, gid, wk, home_code, away_code, _gday in specs:
            strict_ngs_keys.append((ssn, "REG", wk, f"00-QB{ssn}{home_code}"))
            strict_ngs_keys.append((ssn, "REG", wk, f"00-QB{ssn}{away_code}"))
            strict_pfr_keys.extend(
                [
                    (gid, f"Qb{ssn}{home_code}"),
                    (gid, f"Qb{ssn}{away_code}"),
                    (gid, f"{home_code}Ol01"),
                    (gid, f"{home_code}Ol02"),
                    (gid, f"{away_code}Ol01"),
                    (gid, f"{away_code}Ol02"),
                ]
            )

    for ngs_name, ngs_cols in (
        ("ngs_passing", ngs_pass_cols),
        ("ngs_rushing", ngs_rush_cols),
        ("ngs_receiving", ngs_rec_cols),
    ):
        if strict_ngs_keys:
            row_count = len(strict_ngs_keys)
            ngs_data: dict[str, list[object]] = {
                "season": [k[0] for k in strict_ngs_keys],
                "season_type": [k[1] for k in strict_ngs_keys],
                "week": [k[2] for k in strict_ngs_keys],
                "player_gsis_id": [k[3] for k in strict_ngs_keys],
            }
            for col in ngs_cols:
                ngs_data[col] = [
                    25.0
                    if col
                    in {
                        "aggressiveness",
                        "expected_completion_percentage",
                        "percent_attempts_gte_eight_defenders",
                        "percent_share_of_intended_air_yards",
                    }
                    else (25 if col == "attempts" else 1.5)
                ] * row_count
            put_clean(ngs_name, f"{ngs_name}.parquet", pl.DataFrame(ngs_data))
        else:
            ngs_schema = {
                "season": pl.Int64,
                "season_type": pl.String,
                "week": pl.Int64,
                "player_gsis_id": pl.String,
                **{col: (pl.Int64 if col == "attempts" else pl.Float64) for col in ngs_cols},
            }
            put_clean(ngs_name, f"{ngs_name}.parquet", pl.DataFrame(schema=ngs_schema))

    pfr_specs = (
        (
            "pfr_week_pass",
            (
                "passing_drops passing_drop_pct passing_bad_throws passing_bad_throw_pct times_sacked times_blitzed "
                "times_hurried times_hit times_pressured times_pressured_pct"
            ),
        ),
        (
            "pfr_week_rush",
            (
                "rushing_yards_before_contact rushing_yards_before_contact_avg rushing_yards_after_contact "
                "rushing_yards_after_contact_avg rushing_broken_tackles"
            ),
        ),
        ("pfr_week_rec", "receiving_broken_tackles receiving_drop receiving_drop_pct receiving_int receiving_rat"),
        (
            "pfr_week_def",
            (
                "def_ints def_targets def_completions_allowed def_completion_pct def_yards_allowed "
                "def_receiving_td_allowed def_passer_rating_allowed def_adot def_times_blitzed def_times_hurried "
                "def_times_hitqb def_sacks def_pressures def_tackles_combined def_missed_tackles def_missed_tackle_pct"
            ),
        ),
    )
    for pfr_name, pfr_col_str in pfr_specs:
        pfr_cols = words(pfr_col_str)
        if strict_pfr_keys:
            row_count = len(strict_pfr_keys)
            put_clean(
                pfr_name,
                f"{pfr_name}.parquet",
                pl.DataFrame(
                    {
                        "game_id": [k[0] for k in strict_pfr_keys],
                        "pfr_player_id": [k[1] for k in strict_pfr_keys],
                        **{c: [1.0] * row_count for c in pfr_cols},
                    }
                ),
            )
        else:
            put_clean(
                pfr_name,
                f"{pfr_name}.parquet",
                pl.DataFrame(
                    schema={"game_id": pl.String, "pfr_player_id": pl.String, **{c: pl.Float64 for c in pfr_cols}}
                ),
            )

    summary = build_core_tables(lake)
    assert summary.published
    return lake


def test_f4_quality_report_latest_season_matches_max_season(tmp_path: Path):
    lake = _build_two_season_lake(tmp_path, 2025, 272, 2026)
    report = lake.load_quality_report()
    assert report is not None
    game_prof = report.table_profiles["game"]
    assert game_prof.season_min == 2025
    assert game_prof.season_max == 2026
    assert game_prof.latest_season == 2026
    assert game_prof.null_rates_latest_season["temp"] == 1.0
    assert game_prof.null_rates_since_2016["temp"] == round(1 / 273, 6)


def test_f4_quality_report_all_nine_core_tables_profiled(shared_built_lake: tuple[Path, Path, Path]):
    lake_dir, _, _ = shared_built_lake
    report = LakeStore(lake_dir).load_quality_report()
    assert report is not None
    assert set(report.table_profiles) == set(CORE_TABLE_NAMES)
    for prof in report.table_profiles.values():
        for rates in (prof.null_rates, prof.null_rates_since_2016, prof.null_rates_latest_season):
            assert all(0.0 <= rate <= 1.0 for rate in rates.values())


def test_f4_quality_report_strict_pydantic_roundtrip(shared_built_lake: tuple[Path, Path, Path]):
    lake_dir, _, _ = shared_built_lake
    lake = LakeStore(lake_dir)
    loaded = lake.load_quality_report()
    assert loaded is not None
    raw_text = (lake.manifest_dir / "quality_report.json").read_text(encoding="utf-8")
    reparsed = QualityReport.model_validate_json(raw_text)
    assert reparsed == loaded


def test_f5_passthrough_checks_pass_on_valid_multi_era_lake(shared_built_lake: tuple[Path, Path, Path]):
    lake_dir, _, _ = shared_built_lake
    outcomes = run_core_validation_dict(LakeStore(lake_dir))
    for check_name in (
        "core_no_nonfinite_floats_in_play",
        "core_no_nonfinite_floats_in_player_game",
        "core_player_game_pass_through_coverage",
        "core_play_pass_through_gating_valid",
        "core_play_participation_coverage",
        "core_play_ftn_coverage_since_2023",
    ):
        assert outcomes[check_name].failure_count == 0


def test_f5_play_passthrough_stadium_weather_normalization(shared_built_lake: tuple[Path, Path, Path]):
    lake_dir, _, _ = shared_built_lake
    with connect_lake(lake_dir) as conn:
        cols = [row[0] for row in run_read_only_query(conn, "DESCRIBE core.play").rows]
        assert "game_stadium" not in cols
        res = run_read_only_query(
            conn,
            f"SELECT stadium, surface, temp, wind FROM core.play WHERE game_id = '{GAME_2025_1}' LIMIT 1",
        )
        assert res.rows == (("Allegiant Stadium", "grass", 70, 0),)


def test_f5_player_game_passthrough_preserves_ep_ngs_pfr_snap_columns(shared_built_lake: tuple[Path, Path, Path]):
    lake_dir, _, _ = shared_built_lake
    with connect_lake(lake_dir) as conn:
        res = run_read_only_query(
            conn,
            f"SELECT ngs_pass_expected_completion_pct, pfr_pass_drops, expected_receptions, "
            f"fumbles_lost_total, fg_made_40_49 "
            f"FROM core.player_game WHERE game_id = '{GAME_2025_1}' AND gsis_id = '00-LVQB'",
        )
        assert res.rows == ((0.65, 1, 0.0, 0, 0),)
        wr_res = run_read_only_query(
            conn,
            f"SELECT expected_receptions, fumbles_lost_total, pfr_rec_drops "
            f"FROM core.player_game WHERE game_id = '{GAME_2025_1}' AND gsis_id = '00-LVWR'",
        )
        assert wr_res.rows == ((20.0, 1, 1.0),)


def test_f5_passthrough_checks_registered_in_core_validation(shared_built_lake: tuple[Path, Path, Path]):
    lake_dir, _, _ = shared_built_lake
    report = LakeStore(lake_dir).load_quality_report()
    assert report is not None
    checks_by_name = {check.name: check for check in report.checks}
    expected_names = {
        "core_no_nonfinite_floats_in_play",
        "core_no_nonfinite_floats_in_player_game",
        "core_player_game_pass_through_coverage",
        "core_play_pass_through_gating_valid",
        "core_play_participation_coverage",
        "core_play_ftn_coverage_since_2023",
    }
    assert expected_names <= checks_by_name.keys()
    for name in expected_names:
        assert checks_by_name[name].failure_count == 0


def test_f5_pre_2016_legitimate_nulls_do_not_false_fail_checks(shared_built_lake: tuple[Path, Path, Path]):
    lake_dir, _, _ = shared_built_lake
    with connect_lake(lake_dir) as conn:
        nulls_2014 = run_read_only_query(
            conn,
            "SELECT count(*) FILTER (WHERE roster_position IS NULL), "
            "count(*) FILTER (WHERE expected_total_fantasy_points IS NULL) "
            "FROM core.player_game WHERE season = 2014",
        )
        assert nulls_2014.rows == ((512, 512),)
    outcomes = run_core_validation_dict(LakeStore(lake_dir))
    assert outcomes["core_player_game_pass_through_coverage"].failure_count == 0
    assert outcomes["core_no_nonfinite_floats_in_player_game"].failure_count == 0


def test_f6_snapshot_create_writes_manifest_and_copied_files(
    shared_built_lake: tuple[Path, Path, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    lake_dir, _, _ = copy_shared_lake(shared_built_lake, tmp_path)
    code, out, err = run_cli(
        monkeypatch, capsys, lake_dir, "snapshot", "create", "--name", "baseline", "--note", "initial"
    )
    assert code == 0 and err == ""
    assert "baseline" in out
    snap_dir = lake_dir / "snapshots" / "baseline"
    manifest = snap_dir / "snapshot.json"
    assert manifest.is_file()
    record = SnapshotRecord.model_validate_json(manifest.read_text(encoding="utf-8"))
    assert record.snapshot_id == "baseline"
    assert record.note == "initial"
    rel_paths = {entry.relative_path for entry in record.files}
    assert "core/game.parquet" in rel_paths
    assert "clean/schedules/games.parquet" in rel_paths
    assert "set_aside/stats_player_week/stats_player_week_2025.parquet" in rel_paths
    assert "manifest/core_state.json" in rel_paths
    assert "manifest/quality_report.json" in rel_paths


def test_f6_snapshot_list_shows_created_snapshots(
    shared_built_lake: tuple[Path, Path, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    lake_dir, _, _ = copy_shared_lake(shared_built_lake, tmp_path)
    assert run_cli(monkeypatch, capsys, lake_dir, "snapshot", "create", "--name", "snap_alpha")[0] == 0
    assert run_cli(monkeypatch, capsys, lake_dir, "snapshot", "create", "--name", "snap_beta")[0] == 0
    code, out, err = run_cli(monkeypatch, capsys, lake_dir, "snapshot", "list")
    assert code == 0 and err == ""
    assert "snap_alpha" in out
    assert "snap_beta" in out
    listed = LakeStore(lake_dir).list_snapshots()
    assert [item.snapshot_id for item in listed] == ["snap_alpha", "snap_beta"]


def test_f6_snapshot_verify_passes_on_intact_snapshot(
    shared_built_lake: tuple[Path, Path, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    lake_dir, _, _ = copy_shared_lake(shared_built_lake, tmp_path)
    assert run_cli(monkeypatch, capsys, lake_dir, "snapshot", "create", "--name", "intact")[0] == 0
    code, out, err = run_cli(monkeypatch, capsys, lake_dir, "snapshot", "verify", "intact")
    assert code == 0 and err == ""
    assert "intact" in out
    verification = LakeStore(lake_dir).verify_snapshot("intact")
    assert verification.valid is True
    assert verification.errors == []


def test_f6_snapshot_query_reads_frozen_data(
    shared_built_lake: tuple[Path, Path, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    lake_dir, _, _ = copy_shared_lake(shared_built_lake, tmp_path)
    assert run_cli(monkeypatch, capsys, lake_dir, "snapshot", "create", "--name", "frozen_q")[0] == 0
    sql = f"SELECT passing_yards FROM core.player_game WHERE game_id = '{GAME_2025_1}' AND gsis_id = '00-LVQB'"
    code, cli_out, err = run_cli(
        monkeypatch, capsys, lake_dir, "query", sql, "--snapshot", "frozen_q", "--format", "json"
    )
    assert code == 0 and err == ""
    with connect_lake(lake_dir, snapshot="frozen_q") as conn:
        api_res = run_read_only_query(conn, sql)
    assert json.loads(cli_out) == [{"passing_yards": api_res.rows[0][0]}]


def test_f6_snapshot_profile_reads_frozen_data(
    shared_built_lake: tuple[Path, Path, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    lake_dir, _, _ = copy_shared_lake(shared_built_lake, tmp_path)
    assert run_cli(monkeypatch, capsys, lake_dir, "snapshot", "create", "--name", "frozen_p")[0] == 0
    code_live, out_live, _ = run_cli(
        monkeypatch, capsys, lake_dir, "profile", "core.player_game", "passing_yards", "--format", "json"
    )
    code_snap, out_snap, _ = run_cli(
        monkeypatch,
        capsys,
        lake_dir,
        "profile",
        "core.player_game",
        "passing_yards",
        "--snapshot",
        "frozen_p",
        "--format",
        "json",
    )
    assert code_live == 0 and code_snap == 0
    assert out_snap == out_live


def test_f6_snapshot_remains_immutable_after_update_and_build_core(
    shared_built_lake: tuple[Path, Path, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    lake_dir, upstream_dir, catalog_path = copy_shared_lake(shared_built_lake, tmp_path)
    assert run_cli(monkeypatch, capsys, lake_dir, "snapshot", "create", "--name", "s1")[0] == 0
    sql = f"SELECT stadium FROM core.game WHERE game_id = '{GAME_2025_1}'"
    _, before_out, _ = run_cli(monkeypatch, capsys, lake_dir, "query", sql, "--snapshot", "s1", "--format", "json")

    sched_up = upstream_dir / "schedules" / "games.parquet"
    pl.read_parquet(sched_up).with_columns(pl.lit("Updated Venue").alias("stadium")).write_parquet(sched_up)
    assert (
        run_cli(monkeypatch, capsys, lake_dir, "update", "--catalog", str(catalog_path), source_dir=upstream_dir)[0]
        == 0
    )
    assert run_cli(monkeypatch, capsys, lake_dir, "build-core")[0] == 0

    _, live_out, _ = run_cli(monkeypatch, capsys, lake_dir, "query", sql, "--format", "json")
    _, snap_out, _ = run_cli(monkeypatch, capsys, lake_dir, "query", sql, "--snapshot", "s1", "--format", "json")
    assert json.loads(live_out) == [{"stadium": "Updated Venue"}]
    assert snap_out == before_out
    assert LakeStore(lake_dir).verify_snapshot("s1").valid is True


def test_f7_draftkings_yml_contains_resolved_kicker_showdown_bestball_rules():
    rules = load_draftkings_rules(DEFAULT_DRAFTKINGS_PATH)
    assert rules.contest_formats.classic.lineup_slots == {"QB": 1, "RB": 2, "WR": 3, "TE": 1, "FLEX": 1, "DST": 1}
    assert rules.contest_formats.showdown.captain_multiplier.points == 1.5
    assert "K" in rules.contest_formats.showdown.flex_positions
    assert "DST" in rules.contest_formats.showdown.flex_positions
    assert rules.contest_formats.bestball.roster_size == 20
    assert set(rules.contest_formats.bestball.rounds) == {1, 2, 3, 4}
    assert rules.kicker.fg_0_39 == 3.0
    assert rules.kicker.fg_40_49 == 4.0
    assert rules.kicker.fg_50_plus == 5.0
    assert rules.kicker.pat_made == 1.0


def test_f7_return_fumbles_lost_rule_consistent_between_rules_and_scoring(shared_built_lake: tuple[Path, Path, Path]):
    lake_dir, _, _ = shared_built_lake
    with connect_lake(lake_dir) as conn:
        row = run_read_only_query(
            conn,
            f"SELECT receptions, receiving_yards, receiving_tds, rushing_fumbles_lost, fumbles_lost_total, "
            f"fantasy_points_ppr, {offense_points_sql()} AS dk_pts "
            f"FROM core.player_game WHERE game_id = '{GAME_2025_1}' AND gsis_id = '00-LVWR'",
        )
        rec, rec_yds, rec_tds, rush_fl, fl_total, ppr, dk_pts = row.rows[0]
        assert (rec, rec_yds, rec_tds, rush_fl, fl_total) == (20, 210, 1, 0, 1)
        assert ppr == pytest.approx(47.0)
        assert dk_pts == pytest.approx(49.0)


def test_f7_st_fumble_recovery_td_and_offensive_fumble_td_scoring():
    offense_fr_row = {
        **dict.fromkeys(STAT_KEYS_OFFENSE, 0),
        "rushing_yards": 20,
        "offensive_fumble_recovery_tds": 1,
    }
    assert score_offense(offense_fr_row) == pytest.approx(8.0)

    kicking_unit_dst = {
        **dict.fromkeys(STAT_KEYS_DST, 0),
        "fumble_recovery_tds": 1,
        "points_allowed_excluding_offense": 14,
    }
    assert score_dst(kicking_unit_dst, offensive_fumble_recovery_tds=0) == pytest.approx(7.0)
    assert score_dst(kicking_unit_dst, offensive_fumble_recovery_tds=1) == pytest.approx(1.0)


def test_f7_dst_punt_kickoff_safety_and_opponent_defensive_td_points_allowed(tmp_path: Path):
    lake_dir = tmp_path / "lake"
    write_dk_anchor_lake(lake_dir, include_anchors=True)
    with connect_lake(lake_dir) as conn:
        res = run_read_only_query(
            conn,
            "SELECT points_allowed_excluding_offense FROM core.team_game "
            "WHERE game_id = '2024_13_CLE_DEN' AND team = 'CLE'",
        )
        assert res.rows == ((29,),)
    cle_dst = {
        **dict.fromkeys(STAT_KEYS_DST, 0),
        "def_interceptions": 2,
        "points_allowed_excluding_offense": 29,
    }
    assert score_dst(cle_dst) == pytest.approx(3.0)
    punt_safety_dst = {
        **dict.fromkeys(STAT_KEYS_DST, 0),
        "def_safeties": 1,
        "points_allowed_excluding_offense": 6,
    }
    assert score_dst(punt_safety_dst) == pytest.approx(9.0)


def test_f7_showdown_captain_and_bestball_lineup_rules():
    rules = load_draftkings_rules()
    assert rules.contest_formats.bestball.starter_slots == {"QB": 1, "RB": 2, "WR": 3, "TE": 1, "FLEX": 1}
    kicker_row = {
        **dict.fromkeys(STAT_KEYS_OFFENSE, 0),
        **dict.fromkeys(STAT_KEYS_KICKER, 0),
        "fg_made_40_49": 2,
        "pat_made": 2,
    }
    assert score_showdown(kicker_row, rules, is_captain=True) == pytest.approx(15.0)
    dst_row = {**dict.fromkeys(STAT_KEYS_DST, 0), "def_sacks": 4.0, "points_allowed_excluding_offense": 7}
    assert score_showdown(dst_row, rules, is_captain=True, is_dst=True) == pytest.approx(12.0)
    assert bestball_round_for_week(1, rules, season_type="REG") == 1
    assert bestball_round_for_week(15, rules, season_type="REG") == 2
    assert bestball_round_for_week(16, rules, season_type="REG") == 3
    assert bestball_round_for_week(17, rules, season_type="REG") == 4
    assert bestball_round_for_week(18, rules, season_type="REG") is None
    bb_row = {**dict.fromkeys(STAT_KEYS_OFFENSE, 0), "rushing_tds": 1, "week": 17, "season_type": "REG"}
    assert score_bestball(bb_row, rules) == pytest.approx(6.0)
    assert score_bestball({**bb_row, "week": 18}, rules) is None


def test_f8_dk_offense_scoring_all_bonuses_and_penalties():
    row = {
        "passing_yards": 300,
        "passing_tds": 2,
        "passing_interceptions": 1,
        "rushing_yards": 100,
        "rushing_tds": 1,
        "receiving_yards": 100,
        "receiving_tds": 1,
        "receptions": 5,
        "fumbles_lost_total": 1,
        "passing_2pt_conversions": 1,
        "rushing_2pt_conversions": 0,
        "receiving_2pt_conversions": 1,
        "special_teams_tds": 1,
        "offensive_fumble_recovery_tds": 1,
    }
    expected = 12.0 + 8.0 + 3.0 - 1.0 + 10.0 + 6.0 + 3.0 + 10.0 + 6.0 + 3.0 + 5.0 - 1.0 + 4.0 + 6.0 + 6.0
    assert score_offense(row) == pytest.approx(expected)
    assert pl.DataFrame([row]).select(offense_points_expr()).item() == pytest.approx(expected)


def test_f8_dk_kicker_scoring_all_distance_buckets():
    row = {
        "fg_made_0_19": 1,
        "fg_made_20_29": 1,
        "fg_made_30_39": 1,
        "fg_made_40_49": 2,
        "fg_made_50_59": 1,
        "fg_made_60_": 1,
        "pat_made": 3,
        "fg_missed": 2,
    }
    expected = 3 * 3.0 + 2 * 4.0 + 2 * 5.0 + 3 * 1.0
    assert score_kicker(row) == pytest.approx(expected)
    assert pl.DataFrame([row]).select(kicker_points_expr()).item() == pytest.approx(expected)


def test_f8_dk_dst_scoring_all_brackets_and_events():
    expected_brackets = [(0, 10.0), (1, 7.0), (7, 4.0), (14, 1.0), (21, 0.0), (28, -1.0), (35, -4.0)]
    for pa, bracket_pts in expected_brackets:
        row = {
            "def_sacks": 2.0,
            "def_interceptions": 1,
            "fumble_recovery_opp": 1,
            "def_safeties": 1,
            "def_tds": 1,
            "special_teams_tds": 1,
            "fumble_recovery_tds": 0,
            "def_punt_blocks": 1,
            "def_pat_blocks": 0,
            "def_fg_blocks": 1,
            "def_2pt_made": 1,
            "points_allowed_excluding_offense": pa,
        }
        events_pts = 2.0 + 2.0 + 2.0 + 2.0 + 6.0 + 6.0 + 4.0 + 2.0
        assert score_dst(row) == pytest.approx(events_pts + bracket_pts)
        assert pl.DataFrame([row]).select(dst_points_expr()).item() == pytest.approx(events_pts + bracket_pts)


def test_f8_dk_offense_reconciles_ppr_check_passes(shared_built_lake: tuple[Path, Path, Path]):
    lake_dir, _, _ = shared_built_lake
    outcomes = run_core_validation_dict(LakeStore(lake_dir))
    assert outcomes["dk_offense_reconciles_ppr"].failure_count == 0


def test_f8_dk_kicker_buckets_exact_check_passes(shared_built_lake: tuple[Path, Path, Path]):
    lake_dir, _, _ = shared_built_lake
    outcomes = run_core_validation_dict(LakeStore(lake_dir))
    assert outcomes["dk_kicker_buckets_exact"].failure_count == 0


def test_f8_dk_anchor_scores_exact_check_passes_for_section_5_anchors(tmp_path: Path):
    write_dk_anchor_lake(tmp_path, include_anchors=True)
    outcomes = run_dk_validation_dict(LakeStore(tmp_path))
    assert outcomes["dk_anchor_scores_exact"].failure_count == 0
    assert outcomes["dk_offense_reconciles_ppr"].failure_count == 0
    assert outcomes["dk_kicker_buckets_exact"].failure_count == 0


def test_f1_boundary_empty_or_partial_lake_without_set_aside(tmp_path: Path):
    lake = LakeStore(tmp_path / "partial_lake")
    lake.core_dir.mkdir(parents=True)
    pl.DataFrame({"game_id": ["2025_01_KC_LV"], "season": [2025]}).write_parquet(lake.core_dir / "game.parquet")
    with connect_lake(lake.root_dir) as conn:
        schemas = {
            row[0]
            for row in run_read_only_query(
                conn,
                "SELECT table_schema FROM information_schema.tables WHERE table_schema IN ('core', 'clean', 'set_aside')",
            ).rows
        }
        assert schemas == {"core"}
        assert run_read_only_query(conn, "SELECT count(*) FROM core.game").rows == ((1,),)


def test_f1_boundary_rejects_write_and_ddl_sql(shared_built_lake: tuple[Path, Path, Path], tmp_path: Path):
    lake_dir, _, _ = copy_shared_lake(shared_built_lake, tmp_path)
    copy_target = tmp_path / "copy_out.parquet"
    attach_target = tmp_path / "attached.duckdb"
    blocked_sql = [
        "INSERT INTO core.game (game_id) VALUES ('bad')",
        "CREATE TABLE core.evil (x INTEGER)",
        "DROP VIEW core.game",
        f"COPY (SELECT 1 AS a) TO '{copy_target.as_posix()}'",
        f"ATTACH '{attach_target.as_posix()}' AS extra",
    ]
    with connect_lake(lake_dir) as conn:
        for sql in blocked_sql:
            with pytest.raises(ValueError):
                run_read_only_query(conn, sql)
        with pytest.raises(duckdb.Error):
            conn.execute("CREATE TABLE core.raw_evil (x INTEGER)")
    assert not copy_target.exists()
    assert not attach_target.exists()


def test_f1_boundary_rejects_empty_and_multi_statement_sql(shared_built_lake: tuple[Path, Path, Path]):
    lake_dir, _, _ = shared_built_lake
    with connect_lake(lake_dir) as conn:
        for bad_sql in ("", "   ", "-- comment", "SELECT 1; DROP TABLE core.game", "SELECT 1; SELECT 2"):
            with pytest.raises(ValueError):
                run_read_only_query(conn, bad_sql)
        with pytest.raises(duckdb.Error):
            run_read_only_query(conn, "SELECT FROM")


def test_f1_boundary_missing_root_or_missing_snapshot_raises(
    shared_built_lake: tuple[Path, Path, Path], tmp_path: Path
):
    with pytest.raises(FileNotFoundError):
        connect_lake(tmp_path / "missing_lake")
    lake_dir, _, _ = shared_built_lake
    for bad_snap in ("../escape", "missing_snapshot", "a/b", ""):
        with pytest.raises(ValueError):
            connect_lake(lake_dir, snapshot=bad_snap)


def test_f1_boundary_connect_lake_allows_concurrent_readers(shared_built_lake: tuple[Path, Path, Path]):
    lake_dir, _, _ = shared_built_lake
    with connect_lake(lake_dir) as conn_a, connect_lake(lake_dir) as conn_b:
        res_a = run_read_only_query(conn_a, "SELECT count(*) FROM core.game")
        res_b = run_read_only_query(conn_b, "SELECT count(*) FROM core.player_game")
        assert res_a.rows == ((260,),)
        assert res_b.rows[0][0] > 0


def test_f1_boundary_nan_inf_values_readable_via_views(tmp_path: Path):
    lake = LakeStore(tmp_path / "nan_lake")
    clean_dir = lake.clean_dir / "stats"
    clean_dir.mkdir(parents=True)
    pl.DataFrame(
        {
            "season": [2005, 2005, 2005],
            "share": pl.Series([float("nan"), float("inf"), 0.5], dtype=pl.Float64),
        }
    ).write_parquet(clean_dir / "stats_2005.parquet")
    with connect_lake(lake.root_dir) as conn:
        res = run_read_only_query(conn, "SELECT count(*), count(share) FROM clean.stats")
        assert res.rows == ((3, 3),)


def test_f2_boundary_invalid_sql_exits_nonzero(
    shared_built_lake: tuple[Path, Path, Path], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    lake_dir, _, _ = shared_built_lake
    code, _, err = run_cli(monkeypatch, capsys, lake_dir, "query", "SELECT * FROM nonexistent_schema.missing_table")
    assert code == 1
    assert "ERROR" in err
    assert "Traceback" not in err


def test_f2_boundary_mutating_sql_exits_nonzero(
    shared_built_lake: tuple[Path, Path, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    lake_dir, _, _ = copy_shared_lake(shared_built_lake, tmp_path)
    code, _, err = run_cli(monkeypatch, capsys, lake_dir, "query", "CREATE TABLE core.evil AS SELECT 1 AS x")
    assert code == 1
    assert "ERROR" in err
    with connect_lake(lake_dir) as conn:
        tables = {
            row[0]
            for row in run_read_only_query(
                conn, "SELECT table_name FROM information_schema.tables WHERE table_schema = 'core'"
            ).rows
        }
        assert "evil" not in tables


def test_f2_boundary_missing_sql_file_exits_nonzero(
    shared_built_lake: tuple[Path, Path, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    lake_dir, _, _ = shared_built_lake
    code, _, err = run_cli(monkeypatch, capsys, lake_dir, "query", "--file", str(tmp_path / "no_such.sql"))
    assert code == 1
    assert "ERROR" in err


def test_f2_boundary_empty_result_set_exits_zero(
    shared_built_lake: tuple[Path, Path, Path], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    lake_dir, _, _ = shared_built_lake
    code, out, err = run_cli(
        monkeypatch, capsys, lake_dir, "query", "SELECT game_id FROM core.game WHERE 1 = 0", "--format", "json"
    )
    assert code == 0 and err == ""
    assert json.loads(out) == []


def test_f2_boundary_null_and_special_string_rendering(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    lake = LakeStore(tmp_path / "str_lake")
    lake.core_dir.mkdir(parents=True)
    pl.DataFrame(
        {
            "id": [1, 2, 3],
            "name": [None, "", "Amón-Ra St. Brown"],
        }
    ).write_parquet(lake.core_dir / "names.parquet")
    code_json, out_json, _ = run_cli(
        monkeypatch, capsys, lake.root_dir, "query", "SELECT id, name FROM core.names ORDER BY id", "--format", "json"
    )
    assert code_json == 0
    assert json.loads(out_json) == [
        {"id": 1, "name": None},
        {"id": 2, "name": ""},
        {"id": 3, "name": "Amón-Ra St. Brown"},
    ]
    code_csv, out_csv, _ = run_cli(
        monkeypatch, capsys, lake.root_dir, "query", "SELECT id, name FROM core.names ORDER BY id", "--format", "csv"
    )
    assert code_csv == 0
    rows = list(csv.reader(io.StringIO(out_csv)))
    assert rows[1:] == [["1", ""], ["2", ""], ["3", "Amón-Ra St. Brown"]]


def test_f2_boundary_bad_cli_flags_exit_two(
    shared_built_lake: tuple[Path, Path, Path], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    lake_dir, _, _ = shared_built_lake
    code, _, _ = run_cli(monkeypatch, capsys, lake_dir, "query", "SELECT 1", "--bogus")
    assert code == 2


def test_f3_boundary_unknown_table_exits_nonzero(
    shared_built_lake: tuple[Path, Path, Path], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    lake_dir, _, _ = shared_built_lake
    code, _, err = run_cli(monkeypatch, capsys, lake_dir, "profile", "core.does_not_exist")
    assert code == 1
    assert "ERROR" in err


def test_f3_boundary_unknown_column_exits_nonzero(
    shared_built_lake: tuple[Path, Path, Path], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    lake_dir, _, _ = shared_built_lake
    code, _, err = run_cli(monkeypatch, capsys, lake_dir, "profile", "core.game", "nonexistent_col")
    assert code == 1
    assert "ERROR" in err


def test_f3_boundary_table_without_season_column(
    shared_built_lake: tuple[Path, Path, Path], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    lake_dir, _, _ = shared_built_lake
    for table_name in ("core.player", "core.depth_chart_snapshot"):
        code, out, err = run_cli(monkeypatch, capsys, lake_dir, "profile", table_name, "--format", "json")
        assert code == 0 and err == ""
        payload = json.loads(out)
        assert payload["has_season"] is False
        assert all(entry["season"] is None for entry in payload["entries"])


def test_f3_boundary_all_null_column_in_a_season(tmp_path: Path):
    lake = LakeStore(tmp_path / "null_season_lake")
    lake.core_dir.mkdir(parents=True)
    pl.DataFrame(
        {
            "season": [2014, 2014, 2024, 2024],
            "metric": pl.Series([None, None, 10.0, 20.0], dtype=pl.Float64),
        }
    ).write_parquet(lake.core_dir / "metrics.parquet")
    with connect_lake(lake.root_dir) as conn:
        prof = profile_table(conn, "core.metrics", ["metric"])
        by_season = {e.season: e for e in prof.entries}
        s2014 = by_season[2014]
        assert s2014.null_rate == 1.0
        assert s2014.non_null_count == 0
        assert s2014.distinct_count == 0
        assert s2014.min_value is None and s2014.median_value is None and s2014.max_value is None
        s2024 = by_season[2024]
        assert s2024.null_rate == 0.0
        assert s2024.min_value == 10.0 and s2024.median_value == 15.0 and s2024.max_value == 20.0


def test_f3_boundary_single_row_and_constant_column(tmp_path: Path):
    lake = LakeStore(tmp_path / "single_row_lake")
    lake.core_dir.mkdir(parents=True)
    pl.DataFrame({"season": [2025], "val": [42.0]}).write_parquet(lake.core_dir / "single.parquet")
    with connect_lake(lake.root_dir) as conn:
        prof = profile_table(conn, "core.single", ["val"])
        entry = prof.entries[0]
        assert entry.row_count == 1
        assert entry.distinct_count == 1
        assert entry.min_value == entry.median_value == entry.max_value == 42.0


def test_f3_boundary_zero_row_parquet_table(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    lake = LakeStore(tmp_path / "zero_row_lake")
    lake.core_dir.mkdir(parents=True)
    pl.DataFrame({"x": pl.Series([], dtype=pl.Float64)}).write_parquet(lake.core_dir / "empty_tbl.parquet")
    code, out, err = run_cli(monkeypatch, capsys, lake.root_dir, "profile", "core.empty_tbl", "--format", "json")
    assert code == 0 and err == ""
    payload = json.loads(out)
    assert payload["entries"][0]["row_count"] == 0
    assert payload["entries"][0]["null_rate"] == 0.0


def test_f4_boundary_2016_plus_only_lake_matches_since_2016(shared_built_lake: tuple[Path, Path, Path], tmp_path: Path):
    lake_dir, _, _ = copy_shared_lake(shared_built_lake, tmp_path)
    sched_path = lake_dir / "clean" / "schedules" / "games.parquet"
    pl.read_parquet(sched_path).filter(pl.col("season") == 2025).write_parquet(sched_path)
    for rel in (
        "pbp/play_by_play_2014.parquet",
        "stats_team/stats_team_week_2014.parquet",
        "stats_player/stats_player_week_2014.parquet",
        "snap_counts/snap_counts_2014.parquet",
        "injuries/injuries_2014.parquet",
    ):
        dataset, fname = rel.split("/")
        if dataset == "stats_team":
            dataset = "stats_team_week"
        elif dataset == "stats_player":
            dataset = "stats_player_week"
        (lake_dir / "clean" / dataset / fname).unlink()

    lake = LakeStore(lake_dir)
    build_core_tables(lake)
    report = lake.load_quality_report()
    assert report is not None
    for table_name in ("game", "team_game", "player_game", "play"):
        prof = report.table_profiles[table_name]
        assert prof.season_min == 2025
        assert prof.null_rates == prof.null_rates_since_2016 == prof.null_rates_latest_season


def test_f4_boundary_pre_2016_only_lake_has_empty_since_2016(tmp_path: Path):
    lake = _build_two_season_lake(tmp_path, 2014, 256, 2015)
    report = lake.load_quality_report()
    assert report is not None
    game_prof = report.table_profiles["game"]
    assert game_prof.latest_season == 2015
    assert game_prof.null_rates_since_2016 == {}
    assert game_prof.null_rates_latest_season["temp"] == 1.0


def test_f4_boundary_seasonless_tables_have_none_latest_season(shared_built_lake: tuple[Path, Path, Path]):
    lake_dir, _, _ = shared_built_lake
    report = LakeStore(lake_dir).load_quality_report()
    assert report is not None
    for table_name in ("player", "depth_chart_snapshot"):
        prof = report.table_profiles[table_name]
        assert prof.season_min is None
        assert prof.season_max is None
        assert prof.latest_season is None
        assert prof.null_rates_since_2016 == {}
        assert prof.null_rates_latest_season == {}


def test_f4_boundary_exact_2016_cutoff_inclusion(tmp_path: Path):
    lake = _build_two_season_lake(tmp_path, 2015, 256, 2016)
    report = lake.load_quality_report()
    assert report is not None
    pg_prof = report.table_profiles["player_game"]
    assert pg_prof.season_min == 2015
    assert pg_prof.season_max == 2016
    assert pg_prof.latest_season == 2016
    assert pg_prof.null_rates_since_2016["expected_total_fantasy_points"] == 0.0
    assert pg_prof.null_rates["expected_total_fantasy_points"] > 0.9


def test_f4_boundary_all_null_profiled_column_reports_1_0(shared_built_lake: tuple[Path, Path, Path], tmp_path: Path):
    lake_dir, _, _ = copy_shared_lake(shared_built_lake, tmp_path)
    sched_path = lake_dir / "clean" / "schedules" / "games.parquet"
    pl.read_parquet(sched_path).with_columns(
        pl.when(pl.col("season") == 2025).then(pl.lit(None, dtype=pl.Int64)).otherwise(pl.col("temp")).alias("temp")
    ).write_parquet(sched_path)
    pbp_path = lake_dir / "clean" / "pbp" / "play_by_play_2025.parquet"
    pl.read_parquet(pbp_path).with_columns(pl.lit("Overcast").alias("weather")).write_parquet(pbp_path)
    lake = LakeStore(lake_dir)
    build_core_tables(lake)
    report = lake.load_quality_report()
    assert report is not None
    assert report.table_profiles["game"].null_rates_latest_season["temp"] == 1.0


def test_f5_boundary_nonfinite_float_in_player_game_blocks_build(
    shared_built_lake: tuple[Path, Path, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    lake_dir, _, _ = copy_shared_lake(shared_built_lake, tmp_path)
    pfr_path = lake_dir / "clean" / "pfr_week_pass" / "advstats_week_pass_2025.parquet"
    pl.read_parquet(pfr_path).with_columns(pl.lit(float("nan")).alias("passing_drop_pct")).write_parquet(pfr_path)
    code, _, err = run_cli(monkeypatch, capsys, lake_dir, "build-core")
    assert code == 1
    assert "core_no_nonfinite_floats_in_player_game" in err


def test_f5_boundary_sudden_passthrough_null_drop_caught_by_check(
    shared_built_lake: tuple[Path, Path, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    lake_dir, _, _ = copy_shared_lake(shared_built_lake, tmp_path)
    pbp_path = lake_dir / "clean" / "pbp" / "play_by_play_2025.parquet"
    pbp = pl.read_parquet(pbp_path)
    template = pbp.filter((pl.col("game_id") == GAME_2025_1) & (pl.col("play_id") == 1.0))
    extra_plays = pl.concat([template] * 50).with_columns(
        pl.Series("play_id", [float(100 + i) for i in range(50)]),
        pl.lit(0.0).alias("passing_yards"),
        pl.lit(0, dtype=pbp.schema["pass_touchdown"]).alias("pass_touchdown"),
    )
    pl.concat([pbp, extra_plays]).write_parquet(pbp_path)

    ftn_path = lake_dir / "clean" / "ftn_charting" / "ftn_charting_2025.parquet"
    ftn = pl.read_parquet(ftn_path)
    ftn_template = ftn.filter(pl.col("nflverse_game_id") == GAME_2025_1).head(1)
    extra_ftn = pl.concat([ftn_template] * 50).with_columns(
        pl.Series("nflverse_play_id", list(range(100, 150))),
        pl.when(pl.Series([i == 0 for i in range(50)]))
        .then(pl.lit(None, dtype=pl.String))
        .otherwise(pl.col("starting_hash"))
        .alias("starting_hash"),
    )
    pl.concat([ftn, extra_ftn]).write_parquet(ftn_path)

    code, _, err = run_cli(monkeypatch, capsys, lake_dir, "build-core")
    assert code == 1
    assert "core_play_ftn_coverage_since_2023" in err


def test_f5_boundary_player_game_passthrough_coverage_at_thousand_row_threshold(
    shared_built_lake: tuple[Path, Path, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    lake_dir, _, _ = copy_shared_lake(shared_built_lake, tmp_path)
    extra_indices = range(85, 985)

    spw_path = lake_dir / "clean" / "stats_player_week" / "stats_player_week_2025.parquet"
    spw_df = pl.read_parquet(spw_path)
    extra_spw = pl.DataFrame(
        [
            make_stats_player_row(
                GAME_2025_4,
                f"00-NYJDB{idx:04d}",
                2025,
                3,
                "REG",
                "NYJ",
                "SF",
                "DB",
                f"NYJ DB {idx:04d}",
            )
            for idx in extra_indices
        ],
        schema=spw_df.schema,
    )
    pl.concat([spw_df, extra_spw]).write_parquet(spw_path)

    players_path = lake_dir / "clean" / "players" / "players.parquet"
    players_df = pl.read_parquet(players_path)
    extra_players = pl.DataFrame(
        [
            (
                f"00-NYJDB{idx:04d}",
                f"NYJ DB {idx:04d}",
                "DB",
                "NYJ",
                "NYJ",
                f"NyjDb{idx:04d}",
                f"85{idx:04d}",
                2014,
                2025,
                "1995-05-01",
            )
            for idx in extra_indices
        ],
        schema=players_df.schema,
        orient="row",
    )
    pl.concat([players_df, extra_players]).write_parquet(players_path)

    roster_path = lake_dir / "clean" / "weekly_rosters" / "roster_weekly_2025.parquet"
    roster_df = pl.read_parquet(roster_path)
    extra_roster = pl.DataFrame(
        [
            (
                2025,
                3,
                "REG",
                "NYJ",
                f"00-NYJDB{idx:04d}",
                f"85{idx:04d}",
                f"NYJ DB {idx:04d}",
                f"NyjDb{idx:04d}",
                "DB",
                "DB",
                "ACT",
                "A01",
                20 + (idx % 30),
                "NYJ_S",
                "NYJ_Y",
                74,
            )
            for idx in extra_indices
        ],
        schema=roster_df.schema,
        orient="row",
    )
    pl.concat([roster_df, extra_roster]).write_parquet(roster_path)

    snap_path = lake_dir / "clean" / "snap_counts" / "snap_counts_2025.parquet"
    snap_df = pl.read_parquet(snap_path)
    all_db_pfr_ids = [f"NyjDb{idx:02d}" if idx < 85 else f"NyjDb{idx:04d}" for idx in range(985)]
    extra_snaps = pl.DataFrame(
        [(GAME_2025_4, 2025, "NYJ", "SF", pfr_id, "DB", 0, 0.0, pfr_id, 1, 0.1, 0, 0.0) for pfr_id in all_db_pfr_ids],
        schema=snap_df.schema,
        orient="row",
    )
    pl.concat([snap_df, extra_snaps]).write_parquet(snap_path)

    for ngs_name in ("ngs_passing", "ngs_rushing", "ngs_receiving"):
        ngs_path = lake_dir / "clean" / ngs_name / f"{ngs_name}.parquet"
        ngs_df = pl.read_parquet(ngs_path)
        extra_ngs = pl.concat([ngs_df.head(1)] * 10).with_columns(
            pl.lit(2025, dtype=ngs_df.schema["season"]).alias("season"),
            pl.lit("REG", dtype=ngs_df.schema["season_type"]).alias("season_type"),
            pl.lit(3, dtype=ngs_df.schema["week"]).alias("week"),
            pl.Series(
                "player_gsis_id",
                [f"00-NYJDB{idx:04d}" for idx in range(85, 95)],
                dtype=ngs_df.schema["player_gsis_id"],
            ),
        )
        pl.concat([ngs_df, extra_ngs]).write_parquet(ngs_path)

    ep_path = lake_dir / "clean" / "expected_fantasy_points_week" / "ep_weekly_2025.parquet"
    ep_df = pl.read_parquet(ep_path)
    extra_ep = pl.concat([ep_df.filter(pl.col("game_id") == GAME_2025_4).head(1)] * 160).with_columns(
        pl.Series(
            "player_id",
            [f"00-NYJDB{idx:04d}" for idx in range(85, 245)],
            dtype=ep_df.schema["player_id"],
        ),
        pl.lit("NYJ", dtype=ep_df.schema["posteam"]).alias("posteam"),
        pl.lit(0, dtype=ep_df.schema["receptions"]).alias("receptions"),
        pl.lit(0.0, dtype=ep_df.schema["receptions_exp"]).alias("receptions_exp"),
        pl.lit(0.0, dtype=ep_df.schema["total_fantasy_points_exp"]).alias("total_fantasy_points_exp"),
    )
    pl.concat([ep_df, extra_ep]).write_parquet(ep_path)

    for pfr_kind, pfr_count in (("pass", 15), ("rush", 55), ("rec", 110), ("def", 220)):
        pfr_path = lake_dir / "clean" / f"pfr_week_{pfr_kind}" / f"advstats_week_{pfr_kind}_2025.parquet"
        pfr_df = pl.read_parquet(pfr_path)
        extra_pfr = pl.concat([pfr_df.head(1)] * pfr_count).with_columns(
            pl.lit(GAME_2025_4, dtype=pfr_df.schema["game_id"]).alias("game_id"),
            pl.Series(
                "pfr_player_id",
                [f"NyjDb{idx:04d}" for idx in range(85, 85 + pfr_count)],
                dtype=pfr_df.schema["pfr_player_id"],
            ),
        )
        pl.concat([pfr_df, extra_pfr]).write_parquet(pfr_path)

    code, _, _ = run_cli(monkeypatch, capsys, lake_dir, "build-core")
    assert code == 0
    report = LakeStore(lake_dir).load_quality_report()
    assert report is not None
    passthrough_check = next(c for c in report.checks if c.name == "core_player_game_pass_through_coverage")
    assert passthrough_check.failure_count == 0
    pg_2025_count = pl.read_parquet(lake_dir / "core" / "player_game.parquet").filter(pl.col("season") == 2025).height
    assert pg_2025_count >= 1000

    pfr_pass_path = lake_dir / "clean" / "pfr_week_pass" / "advstats_week_pass_2025.parquet"
    pl.read_parquet(pfr_pass_path).with_columns(pl.lit(None, dtype=pl.Float64).alias("times_pressured")).write_parquet(
        pfr_pass_path
    )
    fail_code, _, fail_err = run_cli(monkeypatch, capsys, lake_dir, "build-core")
    assert fail_code == 1
    assert "core_player_game_pass_through_coverage" in fail_err


def test_f5_boundary_participation_eleven_per_side_violated_warns(
    shared_built_lake: tuple[Path, Path, Path], tmp_path: Path
):
    lake_dir, _, _ = copy_shared_lake(shared_built_lake, tmp_path)
    pbp_path = lake_dir / "clean" / "pbp" / "play_by_play_2025.parquet"
    pbp = pl.read_parquet(pbp_path)
    template = pbp.filter((pl.col("game_id") == GAME_2025_1) & (pl.col("play_id") == 1.0))
    extra_plays = pl.concat([template] * 25).with_columns(
        pl.Series("play_id", [float(200 + i) for i in range(25)]),
        pl.lit(0.0).alias("passing_yards"),
        pl.lit(0, dtype=pbp.schema["pass_touchdown"]).alias("pass_touchdown"),
    )
    pl.concat([pbp, extra_plays]).write_parquet(pbp_path)

    part_path = lake_dir / "clean" / "pbp_participation" / "pbp_participation_2025.parquet"
    part = pl.read_parquet(part_path)
    part_template = part.head(1)
    extra_part = pl.concat([part_template] * 25).with_columns(
        pl.Series("play_id", [float(200 + i) for i in range(25)]),
        pl.lit(10, dtype=part.schema["n_offense"]).alias("n_offense"),
    )
    pl.concat([part, extra_part]).write_parquet(part_path)

    lake = LakeStore(lake_dir)
    summary = build_core_tables(lake)
    assert summary.published is True
    warn_names = {w.name: w for w in summary.report.warnings}
    assert "core_participation_lists_eleven_per_side" in warn_names
    assert warn_names["core_participation_lists_eleven_per_side"].failure_count == 1
    report = lake.load_quality_report()
    assert report is not None
    check_rec = next(c for c in report.checks if c.name == "core_participation_lists_eleven_per_side")
    assert check_rec.failure_count == 1


def test_f5_boundary_stats_domain_shift_or_negative_impossible_count_caught(
    shared_built_lake: tuple[Path, Path, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    lake_dir, _, _ = copy_shared_lake(shared_built_lake, tmp_path)
    spw_path = lake_dir / "clean" / "stats_player_week" / "stats_player_week_2025.parquet"
    pl.read_parquet(spw_path).with_columns(
        pl.when(pl.col("player_id") == "00-LVQB")
        .then(pl.col("attempts") + 5)
        .otherwise(pl.col("completions"))
        .alias("completions")
    ).write_parquet(spw_path)
    code, _, err = run_cli(monkeypatch, capsys, lake_dir, "build-core")
    assert code == 1
    assert "core_stat_ranges_valid" in err


def test_f5_boundary_null_optional_ftn_pre_2022_allowed(tmp_path: Path):
    lake = _build_two_season_lake(tmp_path, 2015, 256, 2016)
    outcomes = run_core_validation_dict(lake)
    assert "core_play_ftn_coverage_since_2023" not in outcomes
    assert outcomes["core_play_pass_through_gating_valid"].failure_count == 0


def test_f6_boundary_path_traversal_snapshot_id_rejected(
    shared_built_lake: tuple[Path, Path, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    lake_dir, _, _ = copy_shared_lake(shared_built_lake, tmp_path)
    for bad_id in ("../outside", "a/b", "a\\b", "", "CON"):
        with pytest.raises(ValueError):
            validate_snapshot_id(bad_id)
        with pytest.raises(ValueError):
            connect_lake(lake_dir, snapshot=bad_id)
    for bad_cli_id in ("../outside", "a/b", "a\\b"):
        assert run_cli(monkeypatch, capsys, lake_dir, "snapshot", "verify", bad_cli_id)[0] == 1
        assert run_cli(monkeypatch, capsys, lake_dir, "query", "SELECT 1", "--snapshot", bad_cli_id)[0] == 1
        assert run_cli(monkeypatch, capsys, lake_dir, "profile", "core.game", "--snapshot", bad_cli_id)[0] == 1


def test_f6_boundary_nonexistent_snapshot_id_rejected(
    shared_built_lake: tuple[Path, Path, Path],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    lake_dir, _, _ = shared_built_lake
    assert run_cli(monkeypatch, capsys, lake_dir, "snapshot", "verify", "missing_snap_999")[0] == 1
    assert run_cli(monkeypatch, capsys, lake_dir, "query", "SELECT 1", "--snapshot", "missing_snap_999")[0] == 1
    assert run_cli(monkeypatch, capsys, lake_dir, "profile", "core.game", "--snapshot", "missing_snap_999")[0] == 1


def test_f6_boundary_tampered_snapshot_file_detected_by_verify(
    shared_built_lake: tuple[Path, Path, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    lake_dir, _, _ = copy_shared_lake(shared_built_lake, tmp_path)
    assert run_cli(monkeypatch, capsys, lake_dir, "snapshot", "create", "--name", "tamper_test")[0] == 0
    target = lake_dir / "snapshots" / "tamper_test" / "core" / "game.parquet"
    raw_bytes = bytearray(target.read_bytes())
    raw_bytes[len(raw_bytes) // 2] ^= 0xFF
    target.write_bytes(bytes(raw_bytes))

    code, _, err = run_cli(monkeypatch, capsys, lake_dir, "snapshot", "verify", "tamper_test")
    assert code == 1
    assert "ERROR" in err


def test_f6_boundary_missing_or_extra_file_in_snapshot_detected(
    shared_built_lake: tuple[Path, Path, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    lake_dir, _, _ = copy_shared_lake(shared_built_lake, tmp_path)
    assert run_cli(monkeypatch, capsys, lake_dir, "snapshot", "create", "--name", "missing_file_snap")[0] == 0
    assert run_cli(monkeypatch, capsys, lake_dir, "snapshot", "create", "--name", "extra_file_snap")[0] == 0

    (lake_dir / "snapshots" / "missing_file_snap" / "core" / "player.parquet").unlink()
    assert run_cli(monkeypatch, capsys, lake_dir, "snapshot", "verify", "missing_file_snap")[0] == 1

    (lake_dir / "snapshots" / "extra_file_snap" / "core" / "unexpected.parquet").write_bytes(b"extra")
    assert run_cli(monkeypatch, capsys, lake_dir, "snapshot", "verify", "extra_file_snap")[0] == 1


def test_f6_boundary_duplicate_snapshot_name_or_id_handled(
    shared_built_lake: tuple[Path, Path, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    lake_dir, _, _ = copy_shared_lake(shared_built_lake, tmp_path)
    assert run_cli(monkeypatch, capsys, lake_dir, "snapshot", "create", "--name", "dup_snap")[0] == 0
    code_dup, _, err_dup = run_cli(monkeypatch, capsys, lake_dir, "snapshot", "create", "--name", "dup_snap")
    assert code_dup == 1 and "ERROR" in err_dup
    assert run_cli(monkeypatch, capsys, lake_dir, "snapshot", "create")[0] == 0
    assert run_cli(monkeypatch, capsys, lake_dir, "snapshot", "create")[0] == 0
    assert len(LakeStore(lake_dir).list_snapshots()) == 3


def test_f6_boundary_snapshot_files_removable_on_windows_tmp_path(
    shared_built_lake: tuple[Path, Path, Path], tmp_path: Path
):
    lake_dir, _, _ = copy_shared_lake(shared_built_lake, tmp_path)
    lake = LakeStore(lake_dir)
    rec = lake.create_snapshot(name="removable")
    snap_dir = lake.snapshot_dir(rec.snapshot_id)
    assert snap_dir.exists()
    shutil.rmtree(lake_dir)
    assert not lake_dir.exists()


def test_f7_boundary_zero_stat_and_nan_stat_player_scores_zero(
    shared_built_lake: tuple[Path, Path, Path], tmp_path: Path
):
    empty_row = {key: None for key in STAT_KEYS_OFFENSE}
    assert score_offense(empty_row) == 0.0
    zero_row = dict.fromkeys(STAT_KEYS_OFFENSE, 0)
    assert score_offense(zero_row) == 0.0
    frame = pl.DataFrame(
        [{key: None for key in STAT_KEYS_OFFENSE}], schema={key: pl.Float64 for key in STAT_KEYS_OFFENSE}
    )
    assert frame.select(offense_points_expr()).item() == 0.0

    nan_row = {**dict.fromkeys(STAT_KEYS_OFFENSE, None), "target_share": float("nan")}
    assert score_offense(nan_row) == 0.0
    nan_frame = pl.DataFrame(
        [nan_row],
        schema={**{key: pl.Float64 for key in STAT_KEYS_OFFENSE}, "target_share": pl.Float64},
    )
    assert nan_frame.select(offense_points_expr()).item() == 0.0

    lake_dir, _, _ = copy_shared_lake(shared_built_lake, tmp_path)
    spw_path = lake_dir / "clean" / "stats_player_week" / "stats_player_week_2025.parquet"
    pl.read_parquet(spw_path).with_columns(
        pl.when(pl.col("player_id") == "00-NYJDB00")
        .then(pl.lit(float("nan")))
        .otherwise(pl.col("target_share"))
        .alias("target_share"),
        pl.when(pl.col("player_id") == "00-NYJDB00")
        .then(pl.lit(float("nan")))
        .otherwise(pl.col("air_yards_share"))
        .alias("air_yards_share"),
        pl.when(pl.col("player_id") == "00-NYJDB00").then(pl.lit(float("nan"))).otherwise(pl.col("wopr")).alias("wopr"),
    ).write_parquet(spw_path)
    summary = build_core_tables(LakeStore(lake_dir))
    assert summary.published
    with connect_lake(lake_dir) as conn:
        sql_res = run_read_only_query(
            conn,
            f"SELECT target_share, air_yards_share, wopr, {offense_points_sql()} AS dk_pts "
            f"FROM core.player_game WHERE game_id = '{GAME_2025_4}' AND gsis_id = '00-NYJDB00'",
        )
        assert sql_res.rows == ((None, None, None, 0.0),)
    pg_row = pl.read_parquet(lake_dir / "core" / "player_game.parquet").filter(
        (pl.col("game_id") == GAME_2025_4) & (pl.col("gsis_id") == "00-NYJDB00")
    )
    assert pg_row.select(offense_points_expr()).item() == 0.0


def test_f7_boundary_yardage_bonus_exact_thresholds_299_vs_300_and_99_vs_100():
    base = dict.fromkeys(STAT_KEYS_OFFENSE, 0)
    assert score_offense({**base, "passing_yards": 299}) == pytest.approx(299 * 0.04)
    assert score_offense({**base, "passing_yards": 300}) == pytest.approx(300 * 0.04 + 3.0)
    assert score_offense({**base, "rushing_yards": 99}) == pytest.approx(9.9)
    assert score_offense({**base, "rushing_yards": 100}) == pytest.approx(13.0)
    assert score_offense({**base, "receiving_yards": 99}) == pytest.approx(9.9)
    assert score_offense({**base, "receiving_yards": 100}) == pytest.approx(13.0)


def test_f7_boundary_dst_points_allowed_bracket_boundaries():
    expected = [
        (0, 10.0),
        (1, 7.0),
        (6, 7.0),
        (7, 4.0),
        (13, 4.0),
        (14, 1.0),
        (20, 1.0),
        (21, 0.0),
        (27, 0.0),
        (28, -1.0),
        (34, -1.0),
        (35, -4.0),
    ]
    base = dict.fromkeys(STAT_KEYS_DST, 0)
    for pa, pts in expected:
        assert score_dst({**base, "points_allowed_excluding_offense": pa}) == pytest.approx(pts)


def test_f7_boundary_showdown_captain_half_point_rounding():
    row = {
        **dict.fromkeys(STAT_KEYS_OFFENSE, 0),
        **dict.fromkeys(STAT_KEYS_KICKER, 0),
        "rushing_yards": 55,
        "rushing_tds": 1,
    }
    assert score_offense(row) == pytest.approx(11.5)
    assert score_showdown(row, is_captain=True) == pytest.approx(17.25)


def test_f7_boundary_kicker_blocked_or_missed_fg_scores_zero():
    row = {
        **dict.fromkeys(STAT_KEYS_KICKER, 0),
        "fg_att": 3,
        "fg_made": 0,
        "pat_att": 1,
        "pat_made": 0,
    }
    assert score_kicker(row) == 0.0


def test_f8_boundary_dk_offense_ppr_mismatch_detected(
    shared_built_lake: tuple[Path, Path, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    lake_dir, _, _ = copy_shared_lake(shared_built_lake, tmp_path)
    spw_path = lake_dir / "clean" / "stats_player_week" / "stats_player_week_2025.parquet"
    pl.read_parquet(spw_path).with_columns(
        pl.when(pl.col("player_id") == "00-LVQB")
        .then(pl.col("fantasy_points_ppr") + 5.0)
        .otherwise(pl.col("fantasy_points_ppr"))
        .alias("fantasy_points_ppr")
    ).write_parquet(spw_path)
    code, _, err = run_cli(monkeypatch, capsys, lake_dir, "build-core")
    assert code == 1
    assert "dk_offense_reconciles_ppr" in err


def test_f8_boundary_dk_kicker_bucket_mismatch_detected(
    shared_built_lake: tuple[Path, Path, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    lake_dir, _, _ = copy_shared_lake(shared_built_lake, tmp_path)
    spw_path = lake_dir / "clean" / "stats_player_week" / "stats_player_week_2025.parquet"
    pl.read_parquet(spw_path).with_columns(
        pl.when(pl.col("player_id") == "00-SFK").then(0).otherwise(pl.col("fg_made_60_")).alias("fg_made_60_")
    ).write_parquet(spw_path)
    code, _, err = run_cli(monkeypatch, capsys, lake_dir, "build-core")
    assert code == 1
    assert "dk_kicker_buckets_exact" in err


def test_f8_boundary_dk_anchor_score_mismatch_detected(tmp_path: Path):
    write_dk_anchor_lake(tmp_path, include_anchors=True)
    pg_path = tmp_path / "core" / "player_game.parquet"
    pl.read_parquet(pg_path).with_columns(
        pl.when((pl.col("game_id") == "2024_13_CLE_DEN") & (pl.col("gsis_id") == "00-0031503"))
        .then(496)
        .otherwise(pl.col("passing_yards"))
        .alias("passing_yards")
    ).write_parquet(pg_path)
    outcomes = run_dk_validation_dict(LakeStore(tmp_path))
    assert outcomes["dk_anchor_scores_exact"].failure_count == 1


def test_f8_boundary_missing_draftkings_yml_raises(tmp_path: Path):
    with pytest.raises(FileNotFoundError):
        load_draftkings_rules(tmp_path / "missing_dk.yml")


def test_f8_boundary_negative_rushing_or_passing_yards_exact_math():
    base = dict.fromkeys(STAT_KEYS_OFFENSE, 0)
    qb_neg = {**base, "passing_yards": 100, "rushing_yards": -5}
    rb_neg = {**base, "receptions": 1, "receiving_yards": -3}
    assert score_offense(qb_neg) == pytest.approx(3.5)
    assert score_offense(rb_neg) == pytest.approx(0.7)


def test_f8_boundary_float_precision_004_passing_yards():
    base = dict.fromkeys(STAT_KEYS_OFFENSE, 0)
    winston_pass = {**base, "passing_yards": 497}
    mahomes_pass = {**base, "passing_yards": 333}
    assert abs(score_offense(winston_pass) - (497 * 0.04 + 3.0)) < 1e-9
    assert abs(score_offense(mahomes_pass) - (333 * 0.04 + 3.0)) < 1e-9


def test_cross_f1_f2_connect_lake_and_query_cli_agree(
    shared_built_lake: tuple[Path, Path, Path], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    lake_dir, _, _ = shared_built_lake
    sql = "SELECT season, count(*) AS n, sum(home_score) AS pts FROM core.game GROUP BY season ORDER BY season"
    with connect_lake(lake_dir) as conn:
        api_json = format_query_result(run_read_only_query(conn, sql), "json")
    code, cli_out, err = run_cli(monkeypatch, capsys, lake_dir, "query", sql, "--format", "json")
    assert code == 0 and err == ""
    assert json.loads(cli_out) == json.loads(api_json)


def test_cross_f1_f3_connect_lake_and_profile_cli_agree(
    shared_built_lake: tuple[Path, Path, Path], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    lake_dir, _, _ = shared_built_lake
    with connect_lake(lake_dir) as conn:
        api_json = format_table_profile(profile_table(conn, "core.team_game", ["points_scored", "wind"]), "json")
    code, cli_out, err = run_cli(
        monkeypatch, capsys, lake_dir, "profile", "core.team_game", "points_scored", "wind", "--format", "json"
    )
    assert code == 0 and err == ""
    assert json.loads(cli_out) == json.loads(api_json)


def test_cross_f2_f3_query_validates_profile_aggregates(
    shared_built_lake: tuple[Path, Path, Path], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    lake_dir, _, _ = shared_built_lake
    code_p, out_p, _ = run_cli(
        monkeypatch, capsys, lake_dir, "profile", "core.player_game", "passing_yards", "--format", "json"
    )
    code_q, out_q, _ = run_cli(
        monkeypatch,
        capsys,
        lake_dir,
        "query",
        "SELECT season, count(*) AS row_count, count(passing_yards) AS non_null_count, "
        "count(DISTINCT passing_yards) AS distinct_count, "
        "CAST(min(passing_yards) AS DOUBLE) AS min_val, "
        "CAST(max(passing_yards) AS DOUBLE) AS max_val "
        "FROM core.player_game GROUP BY season ORDER BY season",
        "--format",
        "json",
    )
    assert code_p == 0 and code_q == 0
    prof_by_season = {e["season"]: e for e in json.loads(out_p)["entries"]}
    query_by_season = {r["season"]: r for r in json.loads(out_q)}
    for ssn, q_row in query_by_season.items():
        p_row = prof_by_season[ssn]
        assert p_row["row_count"] == q_row["row_count"]
        assert p_row["non_null_count"] == q_row["non_null_count"]
        assert p_row["distinct_count"] == q_row["distinct_count"]
        assert p_row["min_value"] == q_row["min_val"]
        assert p_row["max_value"] == q_row["max_val"]


def test_cross_f4_f5_build_core_produces_era_report_and_passthrough_checks(
    shared_built_lake: tuple[Path, Path, Path],
):
    lake_dir, _, _ = shared_built_lake
    report = LakeStore(lake_dir).load_quality_report()
    assert report is not None
    checks_by_name = {c.name: c for c in report.checks}
    assert checks_by_name["core_player_game_pass_through_coverage"].failure_count == 0
    assert checks_by_name["core_play_pass_through_gating_valid"].failure_count == 0
    assert report.table_profiles["play"].null_rates["epa"] > 0.0
    assert report.table_profiles["play"].null_rates_since_2016["epa"] == 0.0


def test_cross_f1_f6_connect_lake_snapshot_isolation(shared_built_lake: tuple[Path, Path, Path], tmp_path: Path):
    lake_dir, _, _ = copy_shared_lake(shared_built_lake, tmp_path)
    lake = LakeStore(lake_dir)
    lake.create_snapshot(name="s1")

    sched_path = lake_dir / "clean" / "schedules" / "games.parquet"
    pl.read_parquet(sched_path).with_columns(pl.lit("Live Only Dome").alias("stadium")).write_parquet(sched_path)
    build_core_tables(lake)

    sql = f"SELECT stadium FROM core.game WHERE game_id = '{GAME_2025_1}'"
    with connect_lake(lake_dir) as live_conn, connect_lake(lake_dir, snapshot="s1") as snap_conn:
        assert run_read_only_query(live_conn, sql).rows == (("Live Only Dome",),)
        assert run_read_only_query(snap_conn, sql).rows == (("Allegiant Stadium",),)


def test_cross_f2_f6_query_cli_snapshot_vs_live_after_update(
    shared_built_lake: tuple[Path, Path, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    lake_dir, upstream_dir, catalog_path = copy_shared_lake(shared_built_lake, tmp_path)
    assert run_cli(monkeypatch, capsys, lake_dir, "snapshot", "create", "--name", "s1")[0] == 0

    pbp_up = upstream_dir / "pbp" / "play_by_play_2025.parquet"
    pl.read_parquet(pbp_up).with_columns(pl.lit(1.25).alias("epa")).write_parquet(pbp_up)
    assert (
        run_cli(monkeypatch, capsys, lake_dir, "update", "--catalog", str(catalog_path), source_dir=upstream_dir)[0]
        == 0
    )
    assert run_cli(monkeypatch, capsys, lake_dir, "build-core")[0] == 0

    sql = f"SELECT epa FROM core.play WHERE game_id = '{GAME_2025_1}' AND play_id = 1"
    _, live_out, _ = run_cli(monkeypatch, capsys, lake_dir, "query", sql, "--format", "json")
    _, snap_out, _ = run_cli(monkeypatch, capsys, lake_dir, "query", sql, "--snapshot", "s1", "--format", "json")
    assert json.loads(live_out) == [{"epa": 1.25}]
    assert json.loads(snap_out) == [{"epa": 0.25}]


def test_cross_f3_f6_profile_cli_snapshot_vs_live_after_schema_change(
    shared_built_lake: tuple[Path, Path, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    lake_dir, upstream_dir, catalog_path = copy_shared_lake(shared_built_lake, tmp_path)
    assert run_cli(monkeypatch, capsys, lake_dir, "snapshot", "create", "--name", "s1")[0] == 0

    pbp_up = upstream_dir / "pbp" / "play_by_play_2025.parquet"
    pl.read_parquet(pbp_up).with_columns(
        pl.when(pl.col("game_id") == GAME_2025_1)
        .then(pl.lit(None, dtype=pl.Float64))
        .otherwise(pl.col("epa"))
        .alias("epa")
    ).write_parquet(pbp_up)
    assert (
        run_cli(monkeypatch, capsys, lake_dir, "update", "--catalog", str(catalog_path), source_dir=upstream_dir)[0]
        == 0
    )
    assert run_cli(monkeypatch, capsys, lake_dir, "build-core")[0] == 0

    _, live_prof, _ = run_cli(monkeypatch, capsys, lake_dir, "profile", "core.play", "epa", "--format", "json")
    _, snap_prof, _ = run_cli(
        monkeypatch, capsys, lake_dir, "profile", "core.play", "epa", "--snapshot", "s1", "--format", "json"
    )
    live_2025 = next(e for e in json.loads(live_prof)["entries"] if e["season"] == 2025)
    snap_2025 = next(e for e in json.loads(snap_prof)["entries"] if e["season"] == 2025)
    assert snap_2025["null_rate"] == 0.0
    assert live_2025["null_rate"] > 0.0


def test_cross_f5_f8_passthrough_fumble_and_kicker_columns_feed_dk_checks(
    shared_built_lake: tuple[Path, Path, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    lake_dir, upstream_dir, catalog_path = copy_shared_lake(shared_built_lake, tmp_path)
    spw_up = upstream_dir / "stats_player" / "stats_player_week_2025.parquet"
    pl.read_parquet(spw_up).with_columns(
        pl.when(pl.col("player_id") == "00-SFK").then(2).otherwise(pl.col("fg_made_40_49")).alias("fg_made_40_49"),
        pl.when(pl.col("player_id") == "00-SFK").then(0).otherwise(pl.col("fg_made_30_39")).alias("fg_made_30_39"),
        pl.when(pl.col("player_id") == "00-LVWR")
        .then(2)
        .otherwise(pl.col("fumbles_lost_total"))
        .alias("fumbles_lost_total"),
    ).write_parquet(spw_up)

    assert (
        run_cli(monkeypatch, capsys, lake_dir, "update", "--catalog", str(catalog_path), source_dir=upstream_dir)[0]
        == 0
    )
    assert run_cli(monkeypatch, capsys, lake_dir, "build-core")[0] == 0
    outcomes = run_core_validation_dict(LakeStore(lake_dir))
    assert outcomes["dk_kicker_buckets_exact"].failure_count == 0
    assert outcomes["dk_offense_reconciles_ppr"].failure_count == 0
    assert outcomes["core_no_nonfinite_floats_in_player_game"].failure_count == 0


def test_cross_f4_f6_snapshot_preserves_historical_quality_report_json(
    shared_built_lake: tuple[Path, Path, Path], tmp_path: Path
):
    lake_dir, _, _ = copy_shared_lake(shared_built_lake, tmp_path)
    lake = LakeStore(lake_dir)
    lake.create_snapshot(name="s1")

    pbp_clean = lake_dir / "clean" / "pbp" / "play_by_play_2025.parquet"
    pl.read_parquet(pbp_clean).with_columns(
        pl.when(pl.col("game_id") == GAME_2025_1)
        .then(pl.lit(None, dtype=pl.Float64))
        .otherwise(pl.col("epa"))
        .alias("epa")
    ).write_parquet(pbp_clean)
    build_core_tables(lake)

    live_report = lake.load_quality_report()
    snap_report = lake.snapshot_store("s1").load_quality_report()
    assert live_report is not None and snap_report is not None
    assert snap_report.table_profiles["play"].null_rates_since_2016["epa"] == 0.0
    assert live_report.table_profiles["play"].null_rates_since_2016["epa"] == round(4 / 12, 6)


def test_cross_f7_f8_resolved_edge_cases_drive_dk_offense_dst_kicker_checks(shared_built_lake: tuple[Path, Path, Path]):
    lake_dir, _, _ = shared_built_lake
    rules = load_draftkings_rules()
    with connect_lake(lake_dir) as conn:
        off_res = run_read_only_query(
            conn,
            f"SELECT {offense_points_sql(rules)} FROM core.player_game "
            f"WHERE game_id = '{GAME_2025_3}' AND gsis_id = '00-DENRB'",
        )
        assert off_res.rows[0][0] == pytest.approx(15.5)
        kicker_res = run_read_only_query(
            conn,
            f"SELECT {kicker_points_sql(rules)} FROM core.player_game "
            f"WHERE game_id = '{GAME_2025_4}' AND gsis_id = '00-SFK'",
        )
        assert kicker_res.rows[0][0] == pytest.approx(26.0)
        dst_res = run_read_only_query(
            conn,
            f"SELECT {dst_points_sql(rules, alias='tg', offensive_fumble_recovery_tds_expr='0')} "
            f"FROM core.team_game tg WHERE tg.game_id = '{GAME_2025_3}' AND tg.team = 'DEN'",
        )
        assert dst_res.rows[0][0] == pytest.approx(20.0)


def test_e2e_cold_start_ingest_build_query_profile_and_era_report(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    upstream_dir = tmp_path / "upstream"
    lake_dir = tmp_path / "lake"
    catalog_path = tmp_path / "datasets.yml"
    populate_multi_era_upstream(upstream_dir, catalog_path)

    assert (
        run_cli(monkeypatch, capsys, lake_dir, "update", "--catalog", str(catalog_path), source_dir=upstream_dir)[0]
        == 0
    )
    assert run_cli(monkeypatch, capsys, lake_dir, "build-core")[0] == 0
    assert run_cli(monkeypatch, capsys, lake_dir, "verify", "--catalog", str(catalog_path), "--deep")[0] == 0

    report = LakeStore(lake_dir).load_quality_report()
    assert report is not None
    assert report.table_profiles["play"].null_rates["epa"] > 0.9
    assert report.table_profiles["play"].null_rates_since_2016["epa"] == 0.0

    sql_file = tmp_path / "e2e_join.sql"
    sql_file.write_text(
        f"SELECT pg.game_id, pg.gsis_id, g.stadium FROM core.player_game pg "
        f"JOIN core.game g USING (game_id) WHERE pg.game_id = '{GAME_2025_1}' AND pg.gsis_id = '00-LVQB'",
        encoding="utf-8",
    )
    code_q, out_q, _ = run_cli(monkeypatch, capsys, lake_dir, "query", "--file", str(sql_file), "--format", "json")
    assert code_q == 0
    assert json.loads(out_q) == [{"game_id": GAME_2025_1, "gsis_id": "00-LVQB", "stadium": "Allegiant Stadium"}]

    code_p, out_p, _ = run_cli(
        monkeypatch, capsys, lake_dir, "profile", "clean.injuries", "date_modified", "--format", "json"
    )
    assert code_p == 0
    by_ssn = {e["season"]: e["null_rate"] for e in json.loads(out_p)["entries"]}
    assert by_ssn == {2014: 0.0, 2025: 1.0}


def test_e2e_snapshot_freeze_upstream_recompute_and_reproducibility(
    shared_built_lake: tuple[Path, Path, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    lake_dir, upstream_dir, catalog_path = copy_shared_lake(shared_built_lake, tmp_path)
    assert run_cli(monkeypatch, capsys, lake_dir, "snapshot", "create", "--name", "pinned_v1")[0] == 0
    assert run_cli(monkeypatch, capsys, lake_dir, "snapshot", "verify", "pinned_v1")[0] == 0

    sql = f"SELECT p.epa, pg.passing_yards FROM core.play p JOIN core.player_game pg USING (game_id) WHERE p.game_id = '{GAME_2025_1}' AND p.play_id = 1 AND pg.gsis_id = '00-LVQB'"
    _, snap_q_before, _ = run_cli(
        monkeypatch, capsys, lake_dir, "query", sql, "--snapshot", "pinned_v1", "--format", "json"
    )
    _, snap_p_before, _ = run_cli(
        monkeypatch, capsys, lake_dir, "profile", "core.play", "epa", "--snapshot", "pinned_v1", "--format", "json"
    )

    pbp_up = upstream_dir / "pbp" / "play_by_play_2025.parquet"
    pl.read_parquet(pbp_up).with_columns(pl.lit(-0.75).alias("epa")).write_parquet(pbp_up)
    spw_up = upstream_dir / "stats_player" / "stats_player_week_2025.parquet"
    pl.read_parquet(spw_up).with_columns(
        pl.when(pl.col("player_id") == "00-LVQB")
        .then(4)
        .otherwise(pl.col("passing_2pt_conversions"))
        .alias("passing_2pt_conversions"),
        pl.when(pl.col("player_id") == "00-LVQB")
        .then(pl.col("fantasy_points_ppr") + 8.0)
        .otherwise(pl.col("fantasy_points_ppr"))
        .alias("fantasy_points_ppr"),
    ).write_parquet(spw_up)

    assert (
        run_cli(monkeypatch, capsys, lake_dir, "update", "--catalog", str(catalog_path), source_dir=upstream_dir)[0]
        == 0
    )
    assert run_cli(monkeypatch, capsys, lake_dir, "build-core")[0] == 0

    _, live_q_after, _ = run_cli(monkeypatch, capsys, lake_dir, "query", sql, "--format", "json")
    _, snap_q_after, _ = run_cli(
        monkeypatch, capsys, lake_dir, "query", sql, "--snapshot", "pinned_v1", "--format", "json"
    )
    _, snap_p_after, _ = run_cli(
        monkeypatch, capsys, lake_dir, "profile", "core.play", "epa", "--snapshot", "pinned_v1", "--format", "json"
    )
    assert json.loads(live_q_after) != json.loads(snap_q_before)
    assert snap_q_after == snap_q_before
    assert snap_p_after == snap_p_before
    assert run_cli(monkeypatch, capsys, lake_dir, "snapshot", "verify", "pinned_v1")[0] == 0


def test_e2e_multi_era_schema_evolution_and_pre2016_gap_isolation(
    shared_built_lake: tuple[Path, Path, Path], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    lake_dir, _, _ = shared_built_lake
    code_q, out_q, _ = run_cli(
        monkeypatch,
        capsys,
        lake_dir,
        "query",
        "SELECT season, count(*) AS rows, count(date_modified) AS has_ts, count(season_type) AS has_st "
        "FROM clean.injuries GROUP BY season ORDER BY season",
        "--format",
        "json",
    )
    assert code_q == 0
    assert json.loads(out_q) == [
        {"season": 2014, "rows": 1, "has_ts": 1, "has_st": 0},
        {"season": 2025, "rows": 2, "has_ts": 0, "has_st": 2},
    ]

    code_p, out_p, _ = run_cli(
        monkeypatch,
        capsys,
        lake_dir,
        "profile",
        "core.player_game",
        "roster_position",
        "expected_total_fantasy_points",
        "--format",
        "json",
    )
    assert code_p == 0
    entries = {(e["season"], e["column"]): e["null_rate"] for e in json.loads(out_p)["entries"]}
    assert entries[(2014, "roster_position")] == 1.0
    assert entries[(2025, "roster_position")] == 0.0

    report = LakeStore(lake_dir).load_quality_report()
    assert report is not None
    pg_prof = report.table_profiles["player_game"]
    assert pg_prof.null_rates["roster_position"] > 0.7
    assert pg_prof.null_rates_since_2016["roster_position"] == 0.0
    assert pg_prof.null_rates_latest_season["roster_position"] == 0.0


def test_e2e_draftkings_full_slate_anchors_and_scoring_formats(tmp_path: Path):
    lake_dir = tmp_path / "anchor_lake"
    write_dk_anchor_lake(lake_dir, include_anchors=True)
    outcomes = run_dk_validation_dict(LakeStore(lake_dir))
    assert outcomes["dk_offense_reconciles_ppr"].failure_count == 0
    assert outcomes["dk_kicker_buckets_exact"].failure_count == 0
    assert outcomes["dk_anchor_scores_exact"].failure_count == 0

    with connect_lake(lake_dir) as conn:
        pg_result = run_read_only_query(
            conn,
            "SELECT game_id, gsis_id, season, passing_yards, passing_tds, passing_interceptions, "
            "rushing_yards, rushing_tds, receiving_yards, receiving_tds, receptions, fumbles_lost_total, "
            "passing_2pt_conversions, rushing_2pt_conversions, receiving_2pt_conversions, "
            "special_teams_tds, offensive_fumble_recovery_tds, "
            "fg_made_0_19, fg_made_20_29, fg_made_30_39, fg_made_40_49, fg_made_50_59, fg_made_60_, pat_made "
            "FROM core.player_game ORDER BY game_id, gsis_id",
        )
        pg_frame = pl.DataFrame(pg_result.rows, schema=list(pg_result.columns), orient="row")
        scored = pg_frame.with_columns(
            offense_points_expr().alias("dk_offense"),
            kicker_points_expr().alias("dk_kicker"),
            showdown_points_expr(is_captain=True).alias("dk_cpt"),
            pl.lit(15).alias("week"),
            pl.lit("REG").alias("season_type"),
        ).with_columns(bestball_points_expr().alias("dk_bestball"))

        winston = scored.filter(pl.col("gsis_id") == "00-0031503")
        assert winston["dk_offense"].item() == pytest.approx(38.98)
        assert winston["dk_cpt"].item() == pytest.approx(38.98 * 1.5)
        assert winston["dk_bestball"].item() == pytest.approx(38.98)
        moody = scored.filter(pl.col("gsis_id") == "00-0038562")
        assert moody["dk_kicker"].item() == pytest.approx(26.0)
        assert moody["dk_cpt"].item() == pytest.approx(39.0)


def test_e2e_failed_passthrough_build_preserves_live_core_and_snapshot(
    shared_built_lake: tuple[Path, Path, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    lake_dir, upstream_dir, catalog_path = copy_shared_lake(shared_built_lake, tmp_path)
    assert run_cli(monkeypatch, capsys, lake_dir, "snapshot", "create", "--name", "safe_s1")[0] == 0

    sql = f"SELECT count(*) AS n FROM core.player_game WHERE game_id = '{GAME_2025_1}'"
    _, live_before, _ = run_cli(monkeypatch, capsys, lake_dir, "query", sql, "--format", "json")

    pfr_up = upstream_dir / "pfr_advstats" / "advstats_week_pass_2025.parquet"
    pl.read_parquet(pfr_up).with_columns(pl.lit(float("inf")).alias("passing_drop_pct")).write_parquet(pfr_up)
    assert (
        run_cli(monkeypatch, capsys, lake_dir, "update", "--catalog", str(catalog_path), source_dir=upstream_dir)[0]
        == 0
    )

    code_build, _, err_build = run_cli(monkeypatch, capsys, lake_dir, "build-core")
    assert code_build == 1
    assert "core_no_nonfinite_floats_in_player_game" in err_build

    _, live_after, _ = run_cli(monkeypatch, capsys, lake_dir, "query", sql, "--format", "json")
    _, snap_after, _ = run_cli(monkeypatch, capsys, lake_dir, "query", sql, "--snapshot", "safe_s1", "--format", "json")
    assert live_after == live_before
    assert snap_after == live_before
    assert LakeStore(lake_dir).verify_snapshot("safe_s1").valid is True


def test_e2e_snapshot_tamper_detection_isolated_from_live_lake(
    shared_built_lake: tuple[Path, Path, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    lake_dir, _, catalog_path = copy_shared_lake(shared_built_lake, tmp_path)
    assert run_cli(monkeypatch, capsys, lake_dir, "snapshot", "create", "--name", "tampered_s1")[0] == 0

    corrupt_target = lake_dir / "snapshots" / "tampered_s1" / "core" / "team_game.parquet"
    corrupt_target.write_bytes(b"corrupted_bytes")

    assert run_cli(monkeypatch, capsys, lake_dir, "snapshot", "verify", "tampered_s1")[0] == 1
    assert run_cli(monkeypatch, capsys, lake_dir, "verify", "--catalog", str(catalog_path), "--deep")[0] == 0
    assert run_cli(monkeypatch, capsys, lake_dir, "query", "SELECT count(*) FROM core.team_game")[0] == 0
    assert run_cli(monkeypatch, capsys, lake_dir, "profile", "core.team_game", "points_scored")[0] == 0
