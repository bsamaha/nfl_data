"""Offline tests for Historical Silver DFS tables, at_slate_lock rebuilds, lineup reader, and layer invariants."""

from __future__ import annotations

import hashlib
import json
from compression import zstd
from datetime import UTC, datetime
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from nfl_lake import cli
from nfl_lake.platform.query import connect_lake, run_read_only_query
from nfl_lake.platform.store import (
    LakeStore,
    hash_features_code,
    hash_gold_market_signals_code,
    hash_projections_code,
    hash_silver_markets_code,
    hash_silver_nfl_code,
)
from nfl_lake.platform.vocabulary import audit_lake_vocabulary, audit_python_models
from nfl_lake.silver.dfs import (
    SILVER_DFS_TABLE_NAMES,
    DfsSilverBuildFailed,
    build_silver_dfs_tables,
    find_silver_dfs_damage,
    read_contest_lineups,
    render_silver_dfs_readme,
    silver_dfs_needs_rebuild,
    verify_silver_dfs_tables,
)

BASELINE_LAYER_HASHES = {
    "silver_nfl": "72fe108e322cf7f047f51e38195b914580eb2c4b2efe24b655ead40732f4ec5d",
    "features": "4a927cd3aac754b2edc5e6bdb5573c568db6ccc0f7367a80e3a250fc4ffdb99a",
    "projections": "bbbb90d454359ab1a5498babb7cab7506d206e330cb64fea72f3329a0bcd65c7",
    "silver_markets": "4ce11767c2d0e9831c573d2b71853a4bd70495746ab377388561aa9439a7cc36",
    "gold_market_signals": "be8834390602a51c982fb1b11c7e911eb50bc92cf2970483fdc5347555c7431e",
}

ZERO_COL_STUB_PARQUET_BYTES = b"PAR1\x15\x00\x15\x00\x15\x00,\x15\x00\x15\x00\x15\x00\x15\x00\x00\x00\x15\x04\x19\x00\x00\x00\x16\x00\x1c\x00\x00\x00\x00\x00\x15\x02\x00\x00\x00\x19\x00\x00\x00\x00\x00\x00PAR1"


def _write_zstd_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(zstd.compress(json.dumps(payload).encode("utf-8")))


def _write_zstd_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(zstd.compress(text.encode("utf-8")))


def _seed_silver_nfl(lake: LakeStore) -> None:
    lake.silver_nfl_dir.mkdir(parents=True, exist_ok=True)
    games = [
        ("2026_01_BUF_NE", 2026, 1, "BUF", "NE", 24, 17, datetime(2026, 9, 13, 17, 0, tzinfo=UTC)),
        ("2026_01_KC_LV", 2026, 1, "KC", "LV", 31, 20, datetime(2026, 9, 13, 20, 25, tzinfo=UTC)),
    ]
    pl.DataFrame(
        games,
        schema={
            "game_id": pl.String,
            "season": pl.Int32,
            "week": pl.Int32,
            "away_team": pl.String,
            "home_team": pl.String,
            "away_score": pl.Int32,
            "home_score": pl.Int32,
            "kickoff_utc": pl.Datetime("us", "UTC"),
        },
        orient="row",
    ).write_parquet(lake.silver_nfl_dir / "game.parquet")

    players = [
        (f"00-00300{idx:02d}", f"Player {idx}", f"Player {idx}", f"Player {idx}", team)
        for idx, team in enumerate(["BUF", "BUF", "BUF", "NE", "NE", "NE", "KC", "KC", "KC", "LV", "LV", "LV"], start=1)
    ]
    pl.DataFrame(
        players,
        schema=["gsis_id", "full_name", "display_name", "football_name", "latest_team"],
        orient="row",
    ).write_parquet(lake.silver_nfl_dir / "player.parquet")


def _seed_bronze_stat_api(lake: LakeStore) -> None:
    stat_dir = lake.bronze_dir / "stat_api"
    for rel in (
        "dfs/slate_games_dk",
        "dfs/slate_players_dk",
        "dfs/player_stats_dk",
        "dfs/contests_dk",
        "dfs/contest_payouts_dk",
        "dfs/contest_ownership_dk",
        "dfs/contest_lineups_dk/season=2026",
        "dfs/projections_dk_2026",
        "dfs/projected_ownership_dk_2026",
        "nfl/games",
        "nfl/game_lines",
        "nfl/game_weathers",
        "nfl/game_player_props",
        "nfl/game_team_rosters_pre",
    ):
        (stat_dir / rel).mkdir(parents=True, exist_ok=True)

    pl.DataFrame(
        [
            (1, "ARI", "Arizona Cardinals"),
            (4, "BUF", "Buffalo Bills"),
            (16, "KC", "Kansas City Chiefs"),
            (17, "LV", "Las Vegas Raiders"),
            (22, "NE", "New England Patriots"),
        ],
        schema={"id": pl.Int64, "abbreviation": pl.String, "full_name": pl.String},
        orient="row",
    ).write_parquet(stat_dir / "nfl" / "teams.parquet")

    nfl_players = [
        (100 + idx, f"00-00300{idx:02d}", f"Player {idx}", team_id)
        for idx, team_id in enumerate([4, 4, 4, 22, 22, 22, 16, 16, 16, 17, 17, 17], start=1)
    ]
    pl.DataFrame(
        nfl_players,
        schema={"id": pl.Int64, "gsis_id": pl.String, "full_name": pl.String, "team_id": pl.Int64},
        orient="row",
    ).write_parquet(stat_dir / "nfl" / "players.parquet")

    pl.DataFrame(
        [(1, "1101", 101, "Player 1", "QB")],
        schema={
            "operator_id": pl.Int64,
            "operator_player_id": pl.String,
            "player_id": pl.Int64,
            "player_name": pl.String,
            "position": pl.String,
        },
        orient="row",
    ).write_parquet(stat_dir / "nfl" / "operator_player_lookups_dk.parquet")

    pl.DataFrame(
        [
            (5001, 2026, 1, "BUF", "NE", "2026-09-13T17:00:00+00:00", "regular_season"),
            (5002, 2026, 1, "KC", "OAK", "2026-09-13T20:25:00+00:00", "regular_season"),
        ],
        schema={
            "id": pl.Int64,
            "season_id": pl.Int64,
            "week": pl.Int64,
            "away_team": pl.String,
            "home_team": pl.String,
            "game_time": pl.String,
            "season_type": pl.String,
        },
        orient="row",
    ).write_parquet(stat_dir / "nfl" / "games" / "season=2026.parquet")
    (stat_dir / "nfl" / "games" / "season=2019.parquet").write_bytes(ZERO_COL_STUB_PARQUET_BYTES)

    pl.DataFrame(
        [
            (9001, 151307, "classic", "Sun Main", "2026-09-13", "2026-09-13T17:00:00+00:00", 2, True),
            (9002, 151308, "showdown", "Afternoon Showdown", "2026-09-13", "2026-09-13T20:25:00+00:00", 1, False),
        ],
        schema={
            "id": pl.Int64,
            "external_id": pl.Int64,
            "game_type": pl.String,
            "name": pl.String,
            "date": pl.String,
            "start_time": pl.String,
            "game_count": pl.Int64,
            "main": pl.Boolean,
        },
        orient="row",
    ).write_parquet(stat_dir / "dfs" / "slates_dk.parquet")

    pl.DataFrame(
        [
            (6001, 9001, 5001),
            (6002, 9001, 5002),
            (6003, 9002, 5002),
        ],
        schema={"id": pl.Int64, "slate_id": pl.Int64, "game_id": pl.Int64},
        orient="row",
    ).write_parquet(stat_dir / "dfs" / "slate_games_dk" / "season=2026.parquet")

    positions = ["QB", "RB", "WR", "QB", "RB", "WR", "QB", "RB", "WR", "QB", "RB", "TE"]
    slate_players = []
    for idx in range(1, 13):
        sg_id = 6001 if idx <= 6 else 6002
        team_id = [4, 4, 4, 22, 22, 22, 16, 16, 16, 17, 17, 17][idx - 1]
        slate_players.append(
            (
                7000 + idx,
                9001,
                sg_id,
                100 + idx,
                team_id,
                str(8000 + idx),
                str(1100 + idx),
                f"Player {idx}",
                positions[idx - 1],
                positions[idx - 1],
                5000 + idx * 100,
                12.5,
                None,
                None,
            )
        )
    slate_players.append((7099, 9001, 6001, 999, 4, "8099", "1999", "Bills", "DST", "DST", 3200, 7.0, None, None))
    slate_players.append((7101, 9002, 6003, 107, 16, "8101", "1107", "Player 7", "CPT", "CPT", 15000, 22.5, None, None))
    slate_players.append((7102, 9002, 6003, 107, 16, "8102", "1107", "Player 7", "QB", "QB", 10000, 15.0, None, None))
    pl.DataFrame(
        slate_players,
        schema={
            "id": pl.Int64,
            "slate_id": pl.Int64,
            "slate_game_id": pl.Int64,
            "player_id": pl.Int64,
            "team_id": pl.Int64,
            "export_id": pl.String,
            "external_id": pl.String,
            "display_name": pl.String,
            "position": pl.String,
            "eligible_positions": pl.String,
            "salary": pl.Int64,
            "avg_points": pl.Float64,
            "injury_status": pl.String,
            "injury_details": pl.String,
        },
        orient="row",
    ).write_parquet(stat_dir / "dfs" / "slate_players_dk" / "season=2026.parquet")

    player_stats = [(7000 + idx, 9001, 100 + idx, positions[idx - 1], 10.0 + idx, "2026-09-13") for idx in range(1, 13)]
    player_stats.append((7102, 9002, 107, "QB", 19.5, "2026-09-13"))
    pl.DataFrame(
        player_stats,
        schema={
            "id": pl.Int64,
            "slate_id": pl.Int64,
            "player_id": pl.Int64,
            "position": pl.String,
            "fantasy_pts": pl.Float64,
            "slate_date": pl.String,
        },
        orient="row",
    ).write_parquet(stat_dir / "dfs" / "player_stats_dk" / "season=2026.parquet")

    contests = [
        (
            20001,
            30001,
            9001,
            "NFL $20 Double Up",
            2000,
            40000,
            2,
            23,
            1,
            10,
            4000,
            True,
            False,
            "2026-09-13T17:00:00+00:00",
            "Completed",
            "Completed",
            True,
            False,
        ),
        (
            20002,
            30002,
            9002,
            "NFL Showdown KC vs LV",
            500,
            1000,
            2,
            20,
            1,
            1,
            1000,
            True,
            False,
            "2026-09-13T20:25:00+00:00",
            "Completed",
            "Completed",
            True,
            False,
        ),
        (
            20003,
            30003,
            9001,
            "NFL $5 3-Max",
            500,
            50000,
            100,
            110,
            3,
            20,
            10000,
            True,
            False,
            "2026-09-13T17:00:00+00:00",
            "Completed",
            "Completed",
            False,
            False,
        ),
    ]
    pl.DataFrame(
        contests,
        schema={
            "id": pl.Int64,
            "external_id": pl.Int64,
            "slate_id": pl.Int64,
            "name": pl.String,
            "entry_fee": pl.Int64,
            "prize_pool": pl.Int64,
            "entry_count": pl.Int64,
            "max_entries": pl.Int64,
            "max_entries_per_user": pl.Int64,
            "paid_places": pl.Int64,
            "first_prize": pl.Int64,
            "guaranteed": pl.Boolean,
            "qualifier": pl.Boolean,
            "start_time": pl.String,
            "contest_state": pl.String,
            "status": pl.String,
            "complete_file": pl.Boolean,
            "file_sampled": pl.Boolean,
        },
        orient="row",
    ).write_parquet(stat_dir / "dfs" / "contests_dk" / "season=2026.parquet")

    pl.DataFrame(
        [
            (20001, 9001, 2026, 1, 10, 4000, "cash", 10, None),
            (20003, 9001, 2026, 1, 1, 10000, "cash", 1, None),
            (20003, 9001, 2026, 1, 1, 2500, "ticket", 1, "Satellite Ticket"),
        ],
        schema={
            "contest_id": pl.Int64,
            "slate_id": pl.Int64,
            "season": pl.Int64,
            "min_position": pl.Int64,
            "max_position": pl.Int64,
            "amount": pl.Int64,
            "payout_kind": pl.String,
            "quantity": pl.Int64,
            "description": pl.String,
        },
        orient="row",
    ).write_parquet(stat_dir / "dfs" / "contest_payouts_dk" / "season=2026.parquet")

    pl.DataFrame(
        [
            (20001, 7001, "8001", 101, "Player 1", "BUF", "QB", None, 5100, 1, 2, 2, 0.5, 0.5, 9001, 2026),
            (20002, 7101, "8101", 107, "Player 7", "KC", "CPT", "CPT", 15000, 2, 2, 2, 1.0, 1.0, 9002, 2026),
            (20002, 7102, "8102", 107, "Player 7", "KC", "QB", "FLEX", 10000, 1, 2, 2, 0.5, 1.0, 9002, 2026),
        ],
        schema={
            "contest_id": pl.Int64,
            "slate_player_id": pl.Int64,
            "operator_player_id": pl.String,
            "player_id": pl.Int64,
            "name": pl.String,
            "team": pl.String,
            "position": pl.String,
            "slot": pl.String,
            "salary": pl.Int64,
            "lineups": pl.Int64,
            "lineups_used": pl.Int64,
            "entry_count": pl.Int64,
            "actual_ownership": pl.Float64,
            "total_ownership": pl.Float64,
            "slate_id": pl.Int64,
            "season": pl.Int64,
        },
        orient="row",
    ).write_parquet(stat_dir / "dfs" / "contest_ownership_dk" / "season=2026.parquet")

    classic_csv = (
        "operator,operator_slate_id,slate_id,slate_name,contest_id,contest_name,slate_date,game_type,entry_fee,prize_pool,rank,username,points,payout,QB,RB1,RB2,WR1,WR2,WR3,TE,FLEX,DST,entry_id\n"
        'DraftKings,151307,9001,Sun Main,20001,NFL $20 Double Up,2026-09-13,classic,20.00,400.00,1,alice,140.5,40.00,"Player 1 (id: 8001, salary: 5100, fpts: 22.0, own: 50%)","Player 2 (id: 8002, salary: 5200, fpts: 15.0, own: 10%)","Player 5 (id: 8005, salary: 5500, fpts: 12.0, own: 10%)","Player 3 (id: 8003, salary: 5300, fpts: 18.0, own: 10%)","Player 6 (id: 8006, salary: 5600, fpts: 14.0, own: 10%)","Player 9 (id: 8009, salary: 5900, fpts: 20.0, own: 10%)","Player 12 (id: 8012, salary: 6200, fpts: 15.5, own: 10%)","Player 8 (id: 8008, salary: 5800, fpts: 14.0, own: 10%)","Bills (id: 8099, salary: 3200, fpts: 10.0, own: 10%)",1\n'
        'DraftKings,151307,9001,Sun Main,20001,NFL $20 Double Up,2026-09-13,classic,20.00,400.00,2,bob,120.0,0.00,"Player 4 (id: 8004, salary: 5400, fpts: 10.0, own: 10%)","Player 2 (id: 8002, salary: 5200, fpts: 15.0, own: 10%)","Player 5 (id: 8005, salary: 5500, fpts: 12.0, own: 10%)","Player 3 (id: 8003, salary: 5300, fpts: 18.0, own: 10%)","Player 6 (id: 8006, salary: 5600, fpts: 14.0, own: 10%)","Player 9 (id: 8009, salary: 5900, fpts: 20.0, own: 10%)","Player 12 (id: 8012, salary: 6200, fpts: 15.5, own: 10%)","Player 11 (id: 8011, salary: 6100, fpts: 5.5, own: 10%)","Bills (id: 8099, salary: 3200, fpts: 10.0, own: 10%)",2'
    )
    _write_zstd_text(stat_dir / "dfs" / "contest_lineups_dk" / "season=2026" / "contest_20001.csv.zst", classic_csv)

    showdown_csv = (
        "operator,operator_slate_id,slate_id,slate_name,contest_id,contest_name,slate_date,game_type,entry_fee,prize_pool,rank,username,points,payout,CPT,FLEX1,FLEX2,FLEX3,FLEX4,FLEX5,entry_id\n"
        'DraftKings,151308,9002,Afternoon Showdown,20002,NFL Showdown KC vs LV,2026-09-13,showdown,5.00,10.00,1,charlie,99.5,10.00,"Player 7 (id: 8101, salary: 15000, fpts: 30.0, own: 100%)","Player 8 (id: 8008, salary: 5800, fpts: 15.0, own: 50%)","Player 9 (id: 8009, salary: 5900, fpts: 15.0, own: 50%)","Player 10 (id: 8010, salary: 6000, fpts: 15.0, own: 50%)","Player 11 (id: 8011, salary: 6100, fpts: 12.5, own: 50%)","Player 12 (id: 8012, salary: 6200, fpts: 12.0, own: 50%)",10\n'
        'DraftKings,151308,9002,Afternoon Showdown,20002,NFL Showdown KC vs LV,2026-09-13,showdown,5.00,10.00,2,dana,80.0,0.00,"Player 7 (id: 8101, salary: 15000, fpts: 30.0, own: 100%)","Player 8 (id: 8008, salary: 5800, fpts: 15.0, own: 50%)","Player 9 (id: 8009, salary: 5900, fpts: 15.0, own: 50%)","Player 10 (id: 8010, salary: 6000, fpts: 15.0, own: 50%)","Player 11 (id: 8011, salary: 6100, fpts: 5.0, own: 50%)","Player 12 (id: 8012, salary: 6200, fpts: 0.0, own: 50%)",11'
    )
    _write_zstd_text(stat_dir / "dfs" / "contest_lineups_dk" / "season=2026" / "contest_20002.csv.zst", showdown_csv)

    _write_zstd_json(
        stat_dir / "dfs" / "projected_ownership_dk_2026" / "slate_9001.json.zst",
        {
            "model": "coupled_field@2026-11-05",
            "as_of": "2026-12-03T21:00:00Z",
            "slate": {
                "id": 9001,
                "start_time": "2026-09-13T17:00:00Z",
                "games": [
                    {"game_id": 5001, "kickoff": "2026-09-13T17:00:00Z"},
                    {"game_id": 5002, "kickoff": "2026-09-13T20:25:00Z"},
                ],
            },
            "players": [
                {
                    "player_id": 101,
                    "name": "Player 1",
                    "team": "BUF",
                    "position": "QB",
                    "peak_total_pct": 25.0,
                    "by_group": [{"key": "cash:3-100", "total_pct": 40.0, "captain_pct": None, "flex_pct": 40.0}],
                }
            ],
        },
    )

    quantiles = {f"p{q:02d}": float(q) for q in (5, 10, 15, 25, 50, 75, 85, 90, 95)}
    _write_zstd_json(
        stat_dir / "dfs" / "projections_dk_2026" / "slate_9001.json.zst",
        {
            "projection_status": "available",
            "slate": {"id": 9001, "external_id": "151307", "date": "2026-09-13"},
            "player_stats": [
                {
                    "id": 7001,
                    "slate_player_id": 7001,
                    "player_id": 101,
                    "gsis": "00-0030001",
                    "name": "Player 1",
                    "position": "QB",
                    "team": "BUF",
                    "game_id": 5001,
                    "slate_game_id": 6001,
                    "salary": 5100,
                    "fantasy_pts": 20.5,
                    "baseline_fantasy_pts": 20.5,
                    "floor": 12.0,
                    "ceiling": 30.0,
                    "projected_ownership": 0.18,
                    "std_dev": 6.0,
                    "quantiles": quantiles,
                    "last_update_time": "2026-09-13T16:50:00Z",
                    "update_history": [
                        {
                            "timestamp": "2026-09-13T16:30:00Z",
                            "current_value": {
                                "projection": 20.1,
                                "floor": 11.5,
                                "ceiling": 29.0,
                                "projected_ownership": 0.17,
                            },
                            "previous_value": {
                                "projection": 19.5,
                                "floor": 11.0,
                                "ceiling": 28.0,
                                "projected_ownership": 0.16,
                            },
                        }
                    ],
                },
                {
                    "id": 7007,
                    "slate_player_id": 7007,
                    "player_id": 107,
                    "gsis": "00-0030007",
                    "name": "Player 7",
                    "position": "QB",
                    "team": "KC",
                    "game_id": 5002,
                    "slate_game_id": 6002,
                    "salary": 5700,
                    "fantasy_pts": 24.0,
                    "baseline_fantasy_pts": 24.0,
                    "floor": 14.0,
                    "ceiling": 35.0,
                    "projected_ownership": 0.22,
                    "std_dev": 7.0,
                    "quantiles": quantiles,
                    "last_update_time": "2026-09-13T20:10:00Z",
                    "update_history": [
                        {
                            "timestamp": "2026-09-13T16:45:00Z",
                            "current_value": {
                                "projection": 21.0,
                                "floor": 12.5,
                                "ceiling": 31.0,
                                "projected_ownership": 0.19,
                            },
                            "previous_value": {
                                "projection": 20.0,
                                "floor": 12.0,
                                "ceiling": 30.0,
                                "projected_ownership": 0.18,
                            },
                        },
                        {
                            "timestamp": "2026-09-13T20:10:00Z",
                            "current_value": {
                                "projection": 24.0,
                                "floor": 14.0,
                                "ceiling": 35.0,
                                "projected_ownership": 0.22,
                            },
                            "previous_value": {
                                "projection": 21.0,
                                "floor": 12.5,
                                "ceiling": 31.0,
                                "projected_ownership": 0.19,
                            },
                        },
                    ],
                },
                {
                    "id": 7008,
                    "slate_player_id": 7008,
                    "player_id": 108,
                    "gsis": "00-0030008",
                    "name": "Player 8",
                    "position": "RB",
                    "team": "KC",
                    "game_id": 5002,
                    "slate_game_id": 6002,
                    "salary": 5800,
                    "fantasy_pts": 16.5,
                    "baseline_fantasy_pts": 16.5,
                    "floor": 9.0,
                    "ceiling": 26.0,
                    "projected_ownership": 0.15,
                    "std_dev": 5.0,
                    "quantiles": quantiles,
                    "last_update_time": "2026-09-13T19:30:00Z",
                    "update_history": [
                        {
                            "timestamp": "2026-09-13T19:30:00Z",
                            "current_value": {
                                "projection": 16.5,
                                "floor": 9.0,
                                "ceiling": 26.0,
                                "projected_ownership": 0.15,
                            },
                            "previous_value": {
                                "projection": 14.0,
                                "floor": 8.0,
                                "ceiling": 23.0,
                                "projected_ownership": 0.12,
                            },
                        }
                    ],
                },
                {
                    "id": 7009,
                    "slate_player_id": 7009,
                    "player_id": 109,
                    "gsis": "00-0030009",
                    "name": "Player 9",
                    "position": "WR",
                    "team": "KC",
                    "game_id": 5002,
                    "slate_game_id": 6002,
                    "salary": 5900,
                    "fantasy_pts": 13.5,
                    "baseline_fantasy_pts": 13.5,
                    "floor": 6.0,
                    "ceiling": 22.0,
                    "projected_ownership": 0.11,
                    "std_dev": 4.5,
                    "quantiles": quantiles,
                    "last_update_time": "2026-09-13T19:45:00Z",
                    "update_history": [],
                },
            ],
        },
    )
    _write_zstd_json(
        stat_dir / "dfs" / "projections_dk_2026" / "slate_9002.json.zst",
        {"projection_status": "unavailable", "slate": {"id": 9002}, "player_stats": []},
    )

    pl.DataFrame(
        [
            (5001, 101, 4, "Active", None, True, "QB", 1),
            (5002, 107, 16, "Active", None, True, "QB", 1),
        ],
        schema={
            "game_id": pl.Int64,
            "player_id": pl.Int64,
            "team_id": pl.Int64,
            "status": pl.String,
            "injury_status": pl.String,
            "starter": pl.Boolean,
            "depth_position": pl.String,
            "depth_order": pl.Int64,
        },
        orient="row",
    ).write_parquet(stat_dir / "nfl" / "game_team_rosters_pre" / "season=2026.parquet")

    pl.DataFrame(
        [
            (
                1,
                2026,
                5001,
                101,
                6,
                "passing_yds",
                "player_pass_yds",
                "over_under",
                255.5,
                -110,
                -110,
                None,
                5,
                True,
                "2026-09-10T12:00:00Z",
            ),
            (
                2,
                2026,
                5002,
                107,
                6,
                "anytime_td",
                "player_anytime_td",
                "yes_no",
                None,
                None,
                None,
                130,
                5,
                False,
                "2026-09-13T19:00:00Z",
            ),
        ],
        schema={
            "id": pl.Int64,
            "season_id": pl.Int64,
            "game_id": pl.Int64,
            "player_id": pl.Int64,
            "operator_id": pl.Int64,
            "category": pl.String,
            "market_key": pl.String,
            "outcome_type": pl.String,
            "line": pl.Float64,
            "over_odds": pl.Int64,
            "under_odds": pl.Int64,
            "yes_odds": pl.Int64,
            "book_count": pl.Int64,
            "is_opening": pl.Boolean,
            "captured_at": pl.String,
        },
        orient="row",
    ).write_parquet(stat_dir / "nfl" / "game_player_props" / "season=2026.parquet")
    (stat_dir / "nfl" / "game_player_props" / "season=2022.parquet").write_bytes(ZERO_COL_STUB_PARQUET_BYTES)

    pl.DataFrame(
        [
            (10, 2026, 5001, "opening", 6, True, -3.5, 45.5, -180, 155, 21.0, 24.5, "2026-09-10T12:00:00Z"),
            (11, 2026, 5001, "pregame", 6, False, -3.0, 46.0, -165, 145, 21.5, 24.5, "2026-09-13T16:30:00Z"),
            (12, 2026, 5002, "closing", 6, False, -6.5, 49.5, -280, 230, 28.0, 21.5, "2026-09-13T20:25:00Z"),
        ],
        schema={
            "id": pl.Int64,
            "season_id": pl.Int64,
            "game_id": pl.Int64,
            "source": pl.String,
            "operator_id": pl.Int64,
            "is_opening": pl.Boolean,
            "spread": pl.Float64,
            "total": pl.Float64,
            "moneyline_home": pl.Int64,
            "moneyline_away": pl.Int64,
            "implied_home_score": pl.Float64,
            "implied_away_score": pl.Float64,
            "captured_at": pl.String,
        },
        orient="row",
    ).write_parquet(stat_dir / "nfl" / "game_lines" / "season=2026.parquet")

    pl.DataFrame(
        [
            (20, 5001, -60, 68, 8.5, 12.0, 0.0, 0.1, False, "Open", "CLEAR", "2026-09-13T16:00:00Z"),
            (21, 5002, 0, 74, 0.0, 0.0, 0.0, 0.0, True, "Dome", "INDOOR", "2026-09-13T20:25:00Z"),
            (22, 5002, 30, 74, 0.0, 0.0, 0.0, 0.0, True, "Dome", "INDOOR", "2026-09-13T20:55:00Z"),
        ],
        schema={
            "id": pl.Int64,
            "game_id": pl.Int64,
            "minutes_from_start": pl.Int64,
            "temperature": pl.Int64,
            "wind_speed": pl.Float64,
            "wind_gust": pl.Float64,
            "precipitation": pl.Float64,
            "precipitation_probability": pl.Float64,
            "is_dome": pl.Boolean,
            "roof_status": pl.String,
            "weather_condition": pl.String,
            "recorded_at": pl.String,
        },
        orient="row",
    ).write_parquet(stat_dir / "nfl" / "game_weathers" / "season=2026.parquet")


def test_baseline_layer_code_hashes_unchanged() -> None:
    assert {
        "silver_nfl": hash_silver_nfl_code(),
        "features": hash_features_code(),
        "projections": hash_projections_code(),
        "silver_markets": hash_silver_markets_code(),
        "gold_market_signals": hash_gold_market_signals_code(),
    } == BASELINE_LAYER_HASHES


def test_build_verify_lineups_and_lock_rebuild(tmp_path: Path) -> None:
    lake = LakeStore(tmp_path / "lake")
    _seed_silver_nfl(lake)
    _seed_bronze_stat_api(lake)

    assert verify_silver_dfs_tables(lake, snapshot=True) == (0, [])

    dry_summary = build_silver_dfs_tables(lake, dry_run=True)
    assert dry_summary.dry_run and not dry_summary.published
    assert not (lake.silver_dir / "dfs").exists()

    summary = build_silver_dfs_tables(lake)
    assert summary.published
    assert summary.check_report.passed
    assert set(summary.table_rows) == set(SILVER_DFS_TABLE_NAMES)
    assert summary.table_rows["dfs_contest"] == 3
    assert summary.table_rows["dfs_contest_payout"] == 3
    assert summary.table_rows["dfs_props_consensus"] == 2
    assert summary.table_rows["dfs_game_line"] == 3
    assert summary.table_rows["dfs_weather"] == 3

    checked, errors = verify_silver_dfs_tables(lake, deep=True)
    assert checked == len(SILVER_DFS_TABLE_NAMES)
    assert errors == []
    assert find_silver_dfs_damage(lake) is None
    assert silver_dfs_needs_rebuild(lake) is None

    dfs_dir = lake.silver_dir / "dfs"
    salary_cols = set(pl.read_parquet_schema(dfs_dir / "dfs_salary.parquet"))
    assert "realized_draftkings_points" not in salary_cols
    assert "fantasy_pts" not in salary_cols
    showdown_cap = (
        pl.read_parquet(dfs_dir / "dfs_salary.parquet")
        .filter((pl.col("slate_id") == "9002") & (pl.col("position") == "QB"))
        .select("captain_salary")
        .item()
    )
    assert showdown_cap == 15000

    vp = pl.read_parquet(dfs_dir / "dfs_vendor_projection.parquet").sort("slate_player_id")
    by_pid = {row["slate_player_id"]: row for row in vp.iter_rows(named=True)}
    assert by_pid["7001"]["at_slate_lock_projection"] == 20.5
    assert not by_pid["7001"]["at_slate_lock_fallback_used"]
    assert by_pid["7007"]["at_slate_lock_projection"] == 21.0
    assert by_pid["7007"]["final_pre_kickoff_projection"] == 24.0
    assert not by_pid["7007"]["at_slate_lock_fallback_used"]
    assert by_pid["7008"]["at_slate_lock_projection"] == 14.0
    assert by_pid["7008"]["at_slate_lock_fallback_used"]
    assert by_pid["7009"]["at_slate_lock_projection"] is None

    recomp = pl.read_parquet(dfs_dir / "dfs_contest_projected_ownership_recomputed.parquet")
    assert recomp.height == 2
    assert recomp.select(pl.col("computed_after_slate").all()).item()

    roster = pl.read_parquet(dfs_dir / "dfs_pregame_roster.parquet")
    known_flags = {(row["slate_id"], row["game_id"]): row["known_at_main_lock"] for row in roster.iter_rows(named=True)}
    assert known_flags[("9001", "2026_01_BUF_NE")] is True
    assert known_flags[("9001", "2026_01_KC_LV")] is False
    assert known_flags[("9002", "2026_01_KC_LV")] is True

    classic_lu = read_contest_lineups(lake.root_dir, 20001)
    assert classic_lu.contest_format == "classic"
    assert classic_lu.entry_count == 2
    assert len(classic_lu.slots) == 9
    assert classic_lu.player_ids.shape == (2, 9)
    assert classic_lu.salaries.shape == (2, 9)
    assert np.allclose(classic_lu.lineup_points, [140.5, 120.0])
    assert np.allclose(classic_lu.payouts, [40.0, 0.0])
    assert classic_lu.usernames is None
    assert classic_lu.user_hashes[0] == hashlib.sha256(b"alice").hexdigest()

    showdown_lu = read_contest_lineups(lake.root_dir, "20002", include_usernames=True)
    assert showdown_lu.contest_format == "showdown"
    assert len(showdown_lu.slots) == 6
    assert showdown_lu.player_ids.shape == (2, 6)
    assert showdown_lu.usernames == ("charlie", "dana")

    with connect_lake(lake.root_dir) as conn:
        result = run_read_only_query(conn, "SELECT contest_id, room_label FROM silver.dfs_contest ORDER BY contest_id")
        assert result.rows == (("20001", "cash"), ("20002", "single_entry"), ("20003", "three_max"))

    assert audit_lake_vocabulary(lake.root_dir, schemas=("silver",), check_stale_baseline=False).passed
    assert audit_python_models().passed

    (dfs_dir / "dfs_contest.parquet").write_bytes(b"corrupt")
    _, deep_errors = verify_silver_dfs_tables(lake, deep=True)
    assert deep_errors


def test_cli_silver_build_dfs_and_verify_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    lake = LakeStore(tmp_path / "lake")
    _seed_silver_nfl(lake)
    _seed_bronze_stat_api(lake)
    monkeypatch.setenv("NFL_LAKE_ROOT", str(lake.root_dir))

    cli.main(["silver", "build", "dfs"])
    out = capsys.readouterr().out
    assert "dfs_" in out

    cli.main(["status"])
    status_out = capsys.readouterr().out
    assert "silver/dfs" in status_out

    bad_lineup_path = (
        lake.bronze_dir / "stat_api" / "dfs" / "contest_lineups_dk" / "season=2026" / "contest_20001.csv.zst"
    )
    _write_zstd_text(
        bad_lineup_path,
        "operator,operator_slate_id,slate_id,slate_name,contest_id,contest_name,slate_date,game_type,entry_fee,prize_pool,rank,username,points,payout,QB,RB1,RB2,WR1,WR2,WR3,TE,FLEX,DST,entry_id\n",
    )
    with pytest.raises(DfsSilverBuildFailed):
        build_silver_dfs_tables(lake)

    assert "1,631" in render_silver_dfs_readme()
