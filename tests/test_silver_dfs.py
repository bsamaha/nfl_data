"""Offline tests for Historical Silver DFS tables, at_slate_lock rebuilds, lineup reader, and layer invariants."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
from compression import zstd
from datetime import UTC, datetime, timedelta
from pathlib import Path

import polars as pl
import pytest
import yaml

from nfl_lake import cli
from nfl_lake.platform import layer
from nfl_lake.platform.query import connect_lake, run_read_only_query
from nfl_lake.platform.sql import open_utc_duckdb, sql_path
from nfl_lake.platform.store import (
    CoreState,
    CoreTableRecord,
    LakeStore,
    compute_file_sha256,
    create_snapshot,
    recover_interrupted_layer_publish,
    sha256_cache_path,
    verify_snapshot,
)
from nfl_lake.platform.vocabulary import audit_lake_vocabulary, audit_python_models
from nfl_lake.silver.dfs import (
    SILVER_DFS_LAYER_SPEC,
    SILVER_DFS_TABLE_KEYS,
    DfsSilverBuildFailed,
    build_silver_dfs_tables,
    run_silver_dfs_checks,
    verify_silver_dfs_tables,
)
from nfl_lake.silver.dfs.lineups import CLASSIC_SLOTS, SHOWDOWN_SLOTS, contest_lineup_parquet_schema

ZERO_COL_STUB_PARQUET_BYTES = b"PAR1\x15\x00\x15\x00\x15\x00,\x15\x00\x15\x00\x15\x00\x15\x00\x00\x00\x15\x04\x19\x00\x00\x00\x16\x00\x1c\x00\x00\x00\x00\x00\x15\x02\x00\x00\x00\x19\x00\x00\x00\x00\x00\x00PAR1"

_BRONZE_SUBDIRS = (
    "dfs/slate_games_dk dfs/slate_players_dk dfs/player_stats_dk dfs/contests_dk dfs/contest_payouts_dk "
    "dfs/contest_ownership_dk dfs/contest_lineups_dk dfs/projections_dk_2026 "
    "dfs/projected_ownership_dk_2026 nfl/games nfl/game_lines nfl/game_weathers nfl/game_player_props "
    "nfl/game_team_rosters_pre"
)
_QUANTILES = {f"p{q:02d}": float(q) for q in (5, 10, 15, 25, 50, 75, 85, 90, 95)}
_COLS = {
    "sp": "id slate_id slate_game_id player_id team_id export_id external_id display_name position eligible_positions salary avg_points injury_status injury_details",
    "cf": "id external_id slate_id name entry_fee prize_pool entry_count max_entries max_entries_per_user paid_places first_prize guaranteed qualifier start_time contest_state status complete_file file_sampled",
    "own": "contest_id slate_player_id operator_player_id player_id name team position slot salary lineups lineups_used entry_count actual_ownership total_ownership slate_id season",
    "prop": "id season_id game_id player_id operator_id category market_key outcome_type line over_odds under_odds yes_odds book_count is_opening captured_at",
    "line": "id season_id game_id source operator_id is_opening spread total moneyline_home moneyline_away implied_home_score implied_away_score captured_at",
    "wthr": "id game_id minutes_from_start temperature wind_speed wind_gust precipitation precipitation_probability is_dome roof_status weather_condition recorded_at",
}


def _write_pq(path: Path, rows: list[tuple], cols: str, overrides: dict[str, pl.DataType] | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(rows, schema=cols.split(), schema_overrides=overrides, orient="row").write_parquet(path)


def _write_zstd(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    raw = payload.encode("utf-8") if isinstance(payload, str) else json.dumps(payload).encode("utf-8")
    path.write_bytes(zstd.compress(raw))


def _hist(ts: str, cur: tuple[float, ...], prev: tuple[float, ...]) -> dict[str, object]:
    keys = ("projection", "floor", "ceiling", "projected_ownership")
    return {
        "timestamp": ts,
        "current_value": dict(zip(keys, cur, strict=True)),
        "previous_value": dict(zip(keys, prev, strict=True)),
    }


def _proj_row(
    i: int, pos: str, team: str, gid: int, sg: int, stats: tuple, last_ts: str, history: list[dict[str, object]]
) -> dict[str, object]:
    sal, pts, floor, ceil, own, sd = stats
    return {
        "id": 7000 + i,
        "slate_player_id": 7000 + i,
        "player_id": 100 + i,
        "gsis": f"00-00300{i:02d}",
        "name": f"Player {i}",
        "position": pos,
        "team": team,
        "game_id": gid,
        "slate_game_id": sg,
        "salary": sal,
        "fantasy_pts": pts,
        "baseline_fantasy_pts": pts,
        "floor": floor,
        "ceiling": ceil,
        "projected_ownership": own,
        "std_dev": sd,
        "quantiles": _QUANTILES,
        "last_update_time": last_ts,
        "update_history": history,
    }


def _seed_silver_nfl(lake: LakeStore) -> None:
    games = [
        ("2026_01_BUF_NE", 2026, 1, "BUF", "NE", 24, 17, datetime(2026, 9, 13, 17, 0, tzinfo=UTC)),
        ("2026_01_KC_LV", 2026, 1, "KC", "LV", 31, 20, datetime(2026, 9, 13, 20, 25, tzinfo=UTC)),
    ]
    g_ov = {"season": pl.Int32, "week": pl.Int32, "away_score": pl.Int32, "home_score": pl.Int32}
    _write_pq(
        lake.silver_nfl_dir / "game.parquet",
        games,
        "game_id season week away_team home_team away_score home_score kickoff_utc",
        g_ov,
    )
    teams = ["BUF"] * 3 + ["NE"] * 3 + ["KC"] * 3 + ["LV"] * 3
    players = [(f"00-00300{i:02d}", f"Player {i}", f"Player {i}", f"Player {i}", t) for i, t in enumerate(teams, 1)]
    _write_pq(
        lake.silver_nfl_dir / "player.parquet", players, "gsis_id full_name display_name football_name latest_team"
    )


def _seed_bronze_stat_api(lake: LakeStore) -> None:
    stat = lake.bronze_dir / "stat_api"
    for rel in _BRONZE_SUBDIRS.split():
        (stat / rel).mkdir(parents=True, exist_ok=True)
    t_early, t_late = "2026-09-13T17:00:00+00:00", "2026-09-13T20:25:00+00:00"
    teams = [(1, "ARI", "Arizona Cardinals"), (4, "BUF", "Buffalo Bills"), (16, "KC", "Kansas City Chiefs")]
    teams += [(17, "LV", "Las Vegas Raiders"), (22, "NE", "New England Patriots")]
    _write_pq(stat / "nfl/teams.parquet", teams, "id abbreviation full_name")
    t_ids = [4, 4, 4, 22, 22, 22, 16, 16, 16, 17, 17, 17]
    nfl_p = [(100 + i, f"00-00300{i:02d}", f"Player {i}", tid) for i, tid in enumerate(t_ids, 1)]
    _write_pq(stat / "nfl/players.parquet", nfl_p, "id gsis_id full_name team_id")
    lk_cols = "operator_id operator_player_id player_id player_name position"
    _write_pq(stat / "nfl/operator_player_lookups_dk.parquet", [(1, "1101", 101, "Player 1", "QB")], lk_cols)
    g_rows = [
        (5001, 2026, 1, "BUF", "NE", t_early, "regular_season"),
        (5002, 2026, 1, "KC", "OAK", t_late, "regular_season"),
    ]
    _write_pq(
        stat / "nfl/games/season=2026.parquet", g_rows, "id season_id week away_team home_team game_time season_type"
    )
    (stat / "nfl/games/season=2019.parquet").write_bytes(ZERO_COL_STUB_PARQUET_BYTES)

    sl_rows = [
        (9001, 151307, "classic", "Sun Main", "2026-09-13", t_early, 2, True),
        (9002, 151308, "showdown", "Afternoon Showdown", "2026-09-13", t_late, 1, False),
    ]
    _write_pq(stat / "dfs/slates_dk.parquet", sl_rows, "id external_id game_type name date start_time game_count main")
    sg_rows = [(6001, 9001, 5001), (6002, 9001, 5002), (6003, 9002, 5002)]
    _write_pq(stat / "dfs/slate_games_dk/season=2026.parquet", sg_rows, "id slate_id game_id")

    pos = ["QB", "RB", "WR", "QB", "RB", "WR", "QB", "RB", "WR", "QB", "RB", "TE"]
    sp_rows = [
        (7000 + i, 9001, 6001 if i <= 6 else 6002, 100 + i, t_ids[i - 1], str(8000 + i), str(1100 + i))
        + (f"Player {i}", pos[i - 1], pos[i - 1], 5000 + i * 100, 12.5, None, None)
        for i in range(1, 13)
    ]
    sp_rows += [
        (7099, 9001, 6001, 999, 4, "8099", "1999", "Bills", "DST", "DST", 3200, 7.0, None, None),
        (7101, 9002, 6003, 107, 16, "8101", "1107", "Player 7", "CPT", "CPT", 15000, 22.5, None, None),
        (7102, 9002, 6003, 107, 16, "8102", "1107", "Player 7", "QB", "QB", 10000, 15.0, None, None),
        *[
            (7100 + i - 5, 9002, 6003, 100 + i, t_ids[i - 1], str(8100 + i - 5), str(1100 + i))
            + (f"Player {i}", pos[i - 1], pos[i - 1], 5000 + i * 100, 12.5, None, None)
            for i in range(8, 13)
        ],
    ]
    sp_ov = {"injury_status": pl.String, "injury_details": pl.String}
    _write_pq(stat / "dfs/slate_players_dk/season=2026.parquet", sp_rows, _COLS["sp"], sp_ov)
    ps_rows = [(7000 + i, 9001, 100 + i, pos[i - 1], 10.0 + i, "2026-09-13") for i in range(1, 13)]
    ps_rows.append((7102, 9002, 107, "QB", 19.5, "2026-09-13"))
    _write_pq(
        stat / "dfs/player_stats_dk/season=2026.parquet",
        ps_rows,
        "id slate_id player_id position fantasy_pts slate_date",
    )
    cf_rows = [
        (20001, 30001, 9001, "NFL $20 Double Up", 2000, 40000, 2, 23, 1, 10, 4000)
        + (True, False, t_early, "Completed", "Completed", True, False),
        (20002, 30002, 9002, "NFL Showdown KC vs LV", 500, 1000, 2, 20, 1, 1, 1000)
        + (True, False, t_late, "Completed", "Completed", True, False),
        (20003, 30003, 9001, "NFL $5 3-Max", 500, 50000, 100, 110, 3, 20, 10000)
        + (True, False, t_early, "Completed", "Completed", False, False),
    ]
    _write_pq(stat / "dfs/contests_dk/season=2026.parquet", cf_rows, _COLS["cf"])
    pay_rows = [
        (20001, 9001, 2026, 1, 10, 4000, "cash", 10, None),
        (20003, 9001, 2026, 1, 1, 10000, "cash", 1, None),
        (20003, 9001, 2026, 1, 1, 2500, "ticket", 1, "Satellite Ticket"),
    ]
    pay_cols = "contest_id slate_id season min_position max_position amount payout_kind quantity description"
    _write_pq(stat / "dfs/contest_payouts_dk/season=2026.parquet", pay_rows, pay_cols, {"description": pl.String})
    own_rows = [
        (20001, 7001, "8001", 101, "Player 1", "BUF", "QB", None) + (5100, 1, 2, 2, 0.5, 0.5, 9001, 2026),
        (20002, 7101, "8101", 107, "Player 7", "KC", "CPT", "CPT") + (15000, 2, 2, 2, 1.0, 1.0, 9002, 2026),
        (20002, 7102, "8102", 107, "Player 7", "KC", "QB", "FLEX") + (10000, 1, 2, 2, 0.5, 1.0, 9002, 2026),
    ]
    _write_pq(stat / "dfs/contest_ownership_dk/season=2026.parquet", own_rows, _COLS["own"], {"slot": pl.String})

    classic_rows = [
        ("20001", "9001", 140.5, 40.0, 1, "alice", 8001, 8002, 8005, 8003, 8006, 8009, 8012, 8008, 8099),
        ("20001", "9001", 120.0, 0.0, 2, "bob", 8004, 8002, 8005, 8003, 8006, 8009, 8012, 8011, 8099),
    ]
    pl.DataFrame(classic_rows, schema=contest_lineup_parquet_schema("classic"), orient="row").write_parquet(
        stat / "dfs/contest_lineups_dk/season=2026_classic.parquet"
    )

    sd_rows = [
        ("20002", "9002", 99.5, 10.0, 1, "charlie", 8101, 8103, 8104, 8105, 8106, 8107),
        ("20002", "9002", 80.0, 0.0, 2, "dana", 8101, 8103, 8104, 8105, 8106, 8107),
    ]
    pl.DataFrame(sd_rows, schema=contest_lineup_parquet_schema("showdown"), orient="row").write_parquet(
        stat / "dfs/contest_lineups_dk/season=2026_showdown.parquet"
    )

    own_games = [
        {"game_id": 5001, "kickoff": "2026-09-13T17:00:00Z"},
        {"game_id": 5002, "kickoff": "2026-09-13T20:25:00Z"},
    ]
    own_p = {
        "player_id": 101,
        "name": "Player 1",
        "team": "BUF",
        "position": "QB",
        "peak_total_pct": 25.0,
        "by_group": [{"key": "cash:3-100", "total_pct": 40.0, "captain_pct": None, "flex_pct": 40.0}],
    }
    own_payload = {
        "model": "coupled_field@2026-11-05",
        "as_of": "2026-12-03T21:00:00Z",
        "slate": {"id": 9001, "start_time": "2026-09-13T17:00:00Z", "games": own_games},
        "players": [own_p],
    }
    _write_zstd(stat / "dfs/projected_ownership_dk_2026/slate_9001.json.zst", own_payload)
    h7001 = [_hist("2026-09-13T16:30:00Z", (20.1, 11.5, 29.0, 0.17), (19.5, 11.0, 28.0, 0.16))]
    h7007 = [
        _hist("2026-09-13T16:45:00Z", (21.0, 12.5, 31.0, 0.19), (20.0, 12.0, 30.0, 0.18)),
        _hist("2026-09-13T20:10:00Z", (24.0, 14.0, 35.0, 0.22), (21.0, 12.5, 31.0, 0.19)),
    ]
    h7008 = [_hist("2026-09-13T19:30:00Z", (16.5, 9.0, 26.0, 0.15), (14.0, 8.0, 23.0, 0.12))]
    p_stats = [
        _proj_row(1, "QB", "BUF", 5001, 6001, (5100, 20.5, 12.0, 30.0, 0.18, 6.0), "2026-09-13T16:50:00Z", h7001),
        _proj_row(7, "QB", "KC", 5002, 6002, (5700, 24.0, 14.0, 35.0, 0.22, 7.0), "2026-09-13T20:10:00Z", h7007),
        _proj_row(8, "RB", "KC", 5002, 6002, (5800, 16.5, 9.0, 26.0, 0.15, 5.0), "2026-09-13T19:30:00Z", h7008),
        _proj_row(9, "WR", "KC", 5002, 6002, (5900, 13.5, 6.0, 22.0, 0.11, 4.5), "2026-09-13T19:45:00Z", []),
    ]
    p_sl = {"id": 9001, "external_id": "151307", "date": "2026-09-13"}
    _write_zstd(
        stat / "dfs/projections_dk_2026/slate_9001.json.zst",
        {"projection_status": "available", "slate": p_sl, "player_stats": p_stats},
    )
    _write_zstd(
        stat / "dfs/projections_dk_2026/slate_9002.json.zst",
        {"projection_status": "unavailable", "slate": {"id": 9002}, "player_stats": []},
    )

    ros_rows = [(5001, 101, 4, "Active", None, True, "QB", 1), (5002, 107, 16, "Active", None, True, "QB", 1)]
    ros_cols = "game_id player_id team_id status injury_status starter depth_position depth_order"
    _write_pq(stat / "nfl/game_team_rosters_pre/season=2026.parquet", ros_rows, ros_cols, {"injury_status": pl.String})
    p1_t = (255.5, -110, -110, None, 5, True, "2026-09-10T12:00:00Z")
    p2_t = (None, None, None, 130, 5, False, "2026-09-13T19:00:00Z")
    pr1 = (1, 2026, 5001, 101, 6, "passing_yds", "player_pass_yds", "over_under", *p1_t)
    pr2 = (2, 2026, 5002, 107, 6, "anytime_td", "player_anytime_td", "yes_no", *p2_t)
    pr_ov = {"line": pl.Float64, "over_odds": pl.Int64, "under_odds": pl.Int64, "yes_odds": pl.Int64}
    _write_pq(stat / "nfl/game_player_props/season=2026.parquet", [pr1, pr2], _COLS["prop"], pr_ov)
    (stat / "nfl/game_player_props/season=2022.parquet").write_bytes(ZERO_COL_STUB_PARQUET_BYTES)
    ln_rows = [
        (10, 2026, 5001, "opening", 6, True, -3.5, 45.5, -180, 155, 21.0, 24.5, "2026-09-10T12:00:00Z"),
        (11, 2026, 5001, "pregame", 6, False, -3.0, 46.0, -165, 145, 21.5, 24.5, "2026-09-13T16:30:00Z"),
        (12, 2026, 5002, "closing", 6, False, -6.5, 49.5, -280, 230, 28.0, 21.5, "2026-09-13T20:25:00Z"),
    ]
    _write_pq(stat / "nfl/game_lines/season=2026.parquet", ln_rows, _COLS["line"])
    w_rows = [
        (20, 5001, -60, 68, 8.5, 12.0, 0.0, 10.0, False, "Open", "CLEAR", "2026-09-13T16:00:00Z"),
        (21, 5002, 0, 74, 0.0, 0.0, 0.0, 0.0, True, "Dome", "INDOOR", "2026-09-13T20:25:00Z"),
        (22, 5002, 30, 74, 0.0, 0.0, 0.0, 0.0, True, "Dome", "INDOOR", "2026-09-13T20:55:00Z"),
    ]
    _write_pq(stat / "nfl/game_weathers/season=2026.parquet", w_rows, _COLS["wthr"])


def _seed_and_build(tmp_path: Path, name: str = "lake") -> LakeStore:
    lake = LakeStore(tmp_path / name)
    _seed_silver_nfl(lake)
    _seed_bronze_stat_api(lake)
    assert build_silver_dfs_tables(lake).published
    return lake


def _run_published_checks(lake: LakeStore) -> tuple[set[str], set[str]]:
    con, folder = open_utc_duckdb(), lake.silver_dfs_dir
    try:
        con.execute("CREATE SCHEMA IF NOT EXISTS silver_dfs")
        for tbl in SILVER_DFS_TABLE_KEYS:
            pq = sql_path(folder / f"{tbl}.parquet")
            con.execute(f"CREATE OR REPLACE VIEW silver_dfs.{tbl} AS SELECT * FROM read_parquet('{pq}')")
        rep = run_silver_dfs_checks(con, lake, include_bronze_reconciliation=False)
        return {o.name for o in rep.errors}, {o.name for o in rep.warnings}
    finally:
        con.close()


def test_build_verify_lineups_and_lock_rebuild(tmp_path: Path) -> None:
    lake = LakeStore(tmp_path / "lake")
    _seed_silver_nfl(lake)
    _seed_bronze_stat_api(lake)

    assert verify_silver_dfs_tables(lake, snapshot=True) == (0, [])

    dry_summary = build_silver_dfs_tables(lake, dry_run=True)
    assert dry_summary.dry_run and not dry_summary.published and not lake.silver_dfs_dir.exists()

    summary = build_silver_dfs_tables(lake)
    assert summary.published and summary.check_report.passed
    assert set(summary.table_rows) == set(SILVER_DFS_TABLE_KEYS)
    exp = {"dfs_contest": 3, "dfs_contest_payout": 3, "dfs_props_consensus": 2, "dfs_game_line": 3, "dfs_weather": 3}
    assert {k: summary.table_rows[k] for k in exp} == exp

    checked, errors = verify_silver_dfs_tables(lake, deep=True)
    assert checked == len(SILVER_DFS_TABLE_KEYS) and errors == []
    assert layer.find_layer_damage(lake, SILVER_DFS_LAYER_SPEC) is None
    assert layer.layer_needs_rebuild(lake, SILVER_DFS_LAYER_SPEC) is None

    dfs_dir = lake.silver_dfs_dir
    salary_cols = set(pl.read_parquet_schema(dfs_dir / "dfs_salary.parquet"))
    assert "realized_draftkings_points" not in salary_cols and "fantasy_pts" not in salary_cols
    sal_df = pl.read_parquet(dfs_dir / "dfs_salary.parquet")
    cap_sal = sal_df.filter((pl.col("slate_id") == "9002") & (pl.col("slate_player_id") == "7102")).select(
        "captain_salary"
    )
    assert cap_sal.item() == 15000

    vp = pl.read_parquet(dfs_dir / "dfs_vendor_projection.parquet").sort("slate_player_id")
    by_pid = {row["slate_player_id"]: row for row in vp.iter_rows(named=True)}
    assert by_pid["7001"]["at_slate_lock_projection"] == 20.5 and not by_pid["7001"]["at_slate_lock_fallback_used"]
    assert by_pid["7007"]["at_slate_lock_projection"] == 21.0 and by_pid["7007"]["final_pre_kickoff_projection"] == 24.0
    assert not by_pid["7007"]["at_slate_lock_fallback_used"]
    assert by_pid["7008"]["at_slate_lock_projection"] == 14.0 and by_pid["7008"]["at_slate_lock_fallback_used"]
    assert by_pid["7009"]["at_slate_lock_projection"] is None

    weather_probs = pl.read_parquet(dfs_dir / "dfs_weather.parquet").sort("weather_id")["precipitation_probability"]
    assert weather_probs.to_list() == pytest.approx([0.1, 0.0, 0.0])

    props_df = pl.read_parquet(dfs_dir / "dfs_props_consensus.parquet").sort("prop_id")
    assert props_df["line_kind"].to_list() == ["opening", "pregame"]

    roster = pl.read_parquet(dfs_dir / "dfs_pregame_roster.parquet")
    known = {(r["slate_id"], r["game_id"]): r["known_at_main_lock"] for r in roster.iter_rows(named=True)}
    assert known[("9001", "2026_01_BUF_NE")] is True
    assert known[("9001", "2026_01_KC_LV")] is False
    assert known[("9002", "2026_01_KC_LV")] is True

    assert len(CLASSIC_SLOTS) == 9 and len(SHOWDOWN_SLOTS) == 6
    assert set(contest_lineup_parquet_schema("classic")) >= {"contest_id", "QB", "FLEX"}

    with connect_lake(lake.root_dir) as conn:
        res = run_read_only_query(conn, "SELECT contest_id, room_label FROM silver.dfs_contest ORDER BY contest_id")
        assert res.rows == (("20001", "cash"), ("20002", "single_entry"), ("20003", "three_max"))

    assert audit_lake_vocabulary(lake.root_dir, schemas=("silver",), check_stale_baseline=False).passed
    assert audit_python_models().passed

    (dfs_dir / "dfs_contest.parquet").write_bytes(b"corrupt")
    assert verify_silver_dfs_tables(lake, deep=True)[1]


@pytest.mark.slow
def test_cli_silver_build_dfs_and_verify_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    lake = LakeStore(tmp_path / "lake")
    _seed_silver_nfl(lake)
    _seed_bronze_stat_api(lake)
    monkeypatch.setenv("NFL_LAKE_ROOT", str(lake.root_dir))

    cli.main(["silver", "build", "dfs"])
    assert "dfs_" in capsys.readouterr().out

    cli.main(["status"])
    assert "silver/dfs" in capsys.readouterr().out

    bad_lu = lake.bronze_dir / "stat_api/dfs/contest_lineups_dk/season=2026_classic.parquet"
    pl.read_parquet(bad_lu).head(1).write_parquet(bad_lu)
    with pytest.raises(DfsSilverBuildFailed):
        build_silver_dfs_tables(lake)


@pytest.mark.slow
def test_check_mutations_salary_lock_and_prelock_guards(tmp_path: Path) -> None:
    lake = _seed_and_build(tmp_path)
    dfs_dir = lake.silver_dfs_dir
    sal_p, vp_p = dfs_dir / "dfs_salary.parquet", dfs_dir / "dfs_vendor_projection.parquet"
    sal_orig, vp_orig = sal_p.read_bytes(), vp_p.read_bytes()

    bad_gsis = pl.when(pl.col("slate_player_id").is_in(["7001", "7002"])).then(None).otherwise(pl.col("gsis_id"))
    pl.read_parquet(sal_p).with_columns(bad_gsis.alias("gsis_id")).write_parquet(sal_p)
    errs, warns = _run_published_checks(lake)
    assert "dfs_salary_gsis_resolution_floor" in errs and "dfs_salary_unresolved_players_warn" in warns
    sal_p.write_bytes(sal_orig)

    pl.read_parquet(sal_p).with_columns(pl.lit(10.0).alias("realized_draftkings_points")).write_parquet(sal_p)
    assert "dfs_prelock_tables_no_outcome_columns" in _run_published_checks(lake)[0]
    sal_p.write_bytes(sal_orig)

    pl.read_parquet(vp_p).with_columns(pl.lit(10.0).alias("fantasy_pts")).write_parquet(vp_p)
    assert "dfs_prelock_tables_no_outcome_columns" in _run_published_checks(lake)[0]
    vp_p.write_bytes(vp_orig)

    late_ts = (
        pl.when(pl.col("slate_player_id") == "7001")
        .then(pl.col("slate_start_time_utc") + timedelta(minutes=10))
        .otherwise(pl.col("at_slate_lock_source_timestamp_utc"))
    )
    pl.read_parquet(vp_p).with_columns(late_ts.alias("at_slate_lock_source_timestamp_utc")).write_parquet(vp_p)
    assert "dfs_vendor_projection_lock_timestamp" in _run_published_checks(lake)[0]
    assert verify_silver_dfs_tables(lake)[1]
    vp_p.write_bytes(vp_orig)

    no_late = (
        pl.when(pl.col("kickoff_utc") > pl.col("slate_start_time_utc"))
        .then(pl.col("final_pre_kickoff_projection"))
        .otherwise(pl.col("at_slate_lock_projection"))
    )
    pl.read_parquet(vp_p).with_columns(no_late.alias("at_slate_lock_projection")).write_parquet(vp_p)
    assert "dfs_vendor_projection_lock_diff_sanity" in _run_published_checks(lake)[0]
    vp_p.write_bytes(vp_orig)

    start_diff = (
        pl.when(pl.col("slate_player_id") == "7001")
        .then(pl.col("final_pre_kickoff_projection") - 1.0)
        .otherwise(pl.col("at_slate_lock_projection"))
    )
    pl.read_parquet(vp_p).with_columns(start_diff.alias("at_slate_lock_projection")).write_parquet(vp_p)
    assert "dfs_vendor_projection_lock_diff_sanity" in _run_published_checks(lake)[0]
    vp_p.write_bytes(vp_orig)

    lake_bad = LakeStore(tmp_path / "bad_gsis")
    _seed_silver_nfl(lake_bad)
    _seed_bronze_stat_api(lake_bad)
    sp_p = lake_bad.silver_nfl_dir / "player.parquet"
    pl.read_parquet(sp_p).filter(~pl.col("gsis_id").is_in(["00-0030005", "00-0030006"])).write_parquet(sp_p)
    bp = lake_bad.bronze_dir / "stat_api/nfl/players.parquet"
    pl.read_parquet(bp).filter(~pl.col("id").is_in([105, 106])).write_parquet(bp)
    with pytest.raises(DfsSilverBuildFailed):
        build_silver_dfs_tables(lake_bad)


@pytest.mark.slow
def test_state_recovery_damage_and_rebuild_paths(tmp_path: Path) -> None:
    empty = LakeStore(tmp_path / "empty")
    assert layer.find_layer_damage(empty, SILVER_DFS_LAYER_SPEC) is None
    assert layer.layer_needs_rebuild(empty, SILVER_DFS_LAYER_SPEC) is None

    lake = LakeStore(tmp_path / "lake")
    _seed_silver_nfl(lake)
    _seed_bronze_stat_api(lake)
    assert layer.layer_needs_rebuild(lake, SILVER_DFS_LAYER_SPEC) is not None

    dfs_dir, bak_dir = lake.silver_dfs_dir, lake.silver_dfs_backup_dir
    dfs_dir.mkdir(parents=True, exist_ok=True)
    (dfs_dir / "orphan.parquet").write_bytes(b"x")
    assert layer.find_layer_damage(lake, SILVER_DFS_LAYER_SPEC) is not None and verify_silver_dfs_tables(lake)[1]
    shutil.rmtree(dfs_dir)

    assert build_silver_dfs_tables(lake).published
    state = lake.load_layer_state("dfs_silver")
    assert state is not None and layer.layer_was_built_by_this_code(SILVER_DFS_LAYER_SPEC, state)

    stale = state.model_copy(update={"code_sha256": "0" * 64})
    lake.save_layer_state("dfs_silver", stale)
    assert not layer.layer_was_built_by_this_code(SILVER_DFS_LAYER_SPEC, stale)
    assert layer.layer_needs_rebuild(lake, SILVER_DFS_LAYER_SPEC) is not None
    assert verify_silver_dfs_tables(lake)[1]
    assert verify_silver_dfs_tables(lake, snapshot=True)[1] == []
    lake.save_layer_state("dfs_silver", state)

    teams_p = lake.bronze_dir / "stat_api/nfl/teams.parquet"
    teams_orig = teams_p.read_bytes()
    teams_p.write_bytes(teams_orig + b" ")
    assert layer.layer_needs_rebuild(lake, SILVER_DFS_LAYER_SPEC) is not None
    assert verify_silver_dfs_tables(lake)[1]
    teams_p.write_bytes(teams_orig)

    game_p = lake.silver_nfl_dir / "game.parquet"
    game_orig = game_p.read_bytes()
    game_p.write_bytes(game_orig + b" ")
    assert layer.layer_needs_rebuild(lake, SILVER_DFS_LAYER_SPEC) is not None
    assert verify_silver_dfs_tables(lake)[1]
    game_p.write_bytes(game_orig)

    w_p = dfs_dir / "dfs_weather.parquet"
    w_orig = w_p.read_bytes()
    w_p.unlink()
    assert layer.find_layer_damage(lake, SILVER_DFS_LAYER_SPEC) is not None
    w_p.write_bytes(w_orig)

    shutil.move(dfs_dir, bak_dir)
    assert layer.find_layer_damage(lake, SILVER_DFS_LAYER_SPEC) is not None
    assert recover_interrupted_layer_publish(lake, "dfs_silver") is not None
    assert not bak_dir.exists() and verify_silver_dfs_tables(lake)[1] == []

    shutil.copytree(dfs_dir, bak_dir)
    assert layer.find_layer_damage(lake, SILVER_DFS_LAYER_SPEC) is not None
    assert layer.find_layer_damage(lake, SILVER_DFS_LAYER_SPEC, after_recovery=True) is None
    assert recover_interrupted_layer_publish(lake, "dfs_silver") is not None and not bak_dir.exists()

    shutil.copytree(dfs_dir, bak_dir)
    w_p.unlink()
    assert recover_interrupted_layer_publish(lake, "dfs_silver") is not None
    assert not bak_dir.exists() and w_p.is_file() and verify_silver_dfs_tables(lake)[1] == []


@pytest.mark.slow
def test_unit_range_checks_on_weather_precipitation_and_ownership(tmp_path: Path) -> None:
    lake = _seed_and_build(tmp_path)
    dfs_dir = lake.silver_dfs_dir

    w_p = dfs_dir / "dfs_weather.parquet"
    w_orig = w_p.read_bytes()
    for bad_val in (10.0, -0.1, float("nan")):
        pl.read_parquet(w_p).with_columns(pl.lit(bad_val).alias("precipitation_probability")).write_parquet(w_p)
        assert "dfs_weather_precipitation_probability_range" in _run_published_checks(lake)[0]
    w_p.write_bytes(w_orig)

    own_p = dfs_dir / "dfs_actual_ownership.parquet"
    own_orig = own_p.read_bytes()
    pl.read_parquet(own_p).with_columns(pl.lit(1.0001).alias("total_ownership")).write_parquet(own_p)
    assert "dfs_actual_ownership_range" not in _run_published_checks(lake)[0]
    pl.read_parquet(own_p).with_columns(pl.lit(1.002).alias("total_ownership")).write_parquet(own_p)
    assert "dfs_actual_ownership_range" in _run_published_checks(lake)[0]
    pl.read_parquet(own_p).with_columns(pl.lit(1.05).alias("actual_ownership")).write_parquet(own_p)
    assert "dfs_actual_ownership_range" in _run_published_checks(lake)[0]
    own_p.write_bytes(own_orig)

    vp_p = dfs_dir / "dfs_vendor_projection.parquet"
    vp_orig = vp_p.read_bytes()
    for col in ("at_slate_lock_projected_ownership", "final_pre_kickoff_projected_ownership"):
        pl.read_parquet(vp_p).with_columns(pl.lit(15.0).alias(col)).write_parquet(vp_p)
        assert "dfs_vendor_projection_ownership_range" in _run_published_checks(lake)[0]
    vp_p.write_bytes(vp_orig)


@pytest.mark.slow
def test_snapshot_includes_silver_dfs_and_status_reports_stale_inputs_with_code_mismatch(
    tmp_path: Path, run_cli
) -> None:
    lake = _seed_and_build(tmp_path)
    core_tables = {
        name: CoreTableRecord(
            rows=pl.read_parquet(lake.silver_nfl_dir / f"{name}.parquet").height,
            files={f"silver/nfl/{name}.parquet": compute_file_sha256(lake.silver_nfl_dir / f"{name}.parquet")},
        )
        for name in ("game", "player")
    }
    lake.save_layer_state(
        "core",
        CoreState(
            run_id="core_20260913T120000Z_0001",
            built_at="2026-09-13T12:00:00Z",
            clean_inputs={},
            tables=core_tables,
        ),
    )
    lake.save_ingest_manifest({})

    snap = create_snapshot(lake, name="dfs_included")
    snap_paths = {entry.relative_path for entry in snap.files}
    expected_dfs_paths = {f"silver/dfs/{name}.parquet" for name in SILVER_DFS_TABLE_KEYS} | {
        "manifest/dfs_silver_state.json",
        "manifest/dfs_quality_report.json",
    }
    assert expected_dfs_paths <= snap_paths
    assert verify_snapshot(lake, "dfs_included").valid
    snap_dir = lake.snapshot_dir("dfs_included")
    for rel_path in expected_dfs_paths:
        assert (snap_dir / rel_path).is_file()
    with connect_lake(lake.root_dir, snapshot="dfs_included") as conn:
        assert run_read_only_query(conn, "SELECT count(*) FROM silver.dfs_contest").rows == ((3,),)

    dfs_state_path = lake.manifest_dir / "dfs_silver_state.json"
    saved_state_bytes = dfs_state_path.read_bytes()
    dfs_state_path.unlink()
    with pytest.raises(ValueError):
        create_snapshot(lake, name="untracked_dfs")
    dfs_state_path.write_bytes(saved_state_bytes)

    state = lake.load_layer_state("dfs_silver")
    assert state is not None
    lake.save_layer_state("dfs_silver", state.model_copy(update={"code_sha256": "0" * 64}))
    teams_path = lake.bronze_dir / "stat_api" / "nfl" / "teams.parquet"
    teams_path.write_bytes(teams_path.read_bytes() + b" ")

    catalog_path = tmp_path / "datasets.yml"
    catalog_path.write_text(yaml.safe_dump({"default_repo": "example/repo", "datasets": {}}), encoding="utf-8")
    status = run_cli(lake.root_dir, "status", "--catalog", str(catalog_path))
    assert status.exit_code == 0
    dfs_lines = [line for line in status.stdout.splitlines() if "silver/dfs" in line]
    assert any("bronze/stat_api/nfl/teams.parquet" in line for line in dfs_lines)
    assert any("--dry-run" in line for line in dfs_lines)


@pytest.mark.slow
def test_silver_dfs_damage_verify_hashes_and_stat_cache(tmp_path: Path, run_cli) -> None:
    lake = _seed_and_build(tmp_path)
    dfs_dir = lake.silver_dfs_dir
    w_path = dfs_dir / "dfs_weather.parquet"
    w_orig = w_path.read_bytes()

    pl.read_parquet(w_path).with_columns(pl.lit(99.0).alias("temperature")).write_parquet(w_path)
    assert layer.find_layer_damage(lake, SILVER_DFS_LAYER_SPEC) is None
    assert layer.find_layer_damage(lake, SILVER_DFS_LAYER_SPEC, verify_hashes=True) is not None
    assert verify_silver_dfs_tables(lake, deep=True)[1]
    w_path.write_bytes(w_orig)
    assert layer.find_layer_damage(lake, SILVER_DFS_LAYER_SPEC, verify_hashes=True) is None

    assert layer.layer_needs_rebuild(lake, SILVER_DFS_LAYER_SPEC) is None
    db_path = sha256_cache_path(lake.root_dir)
    assert db_path.is_file()

    teams_path = lake.bronze_dir / "stat_api" / "nfl" / "teams.parquet"
    teams_orig = teams_path.read_bytes()
    st = teams_path.stat()
    teams_path.write_bytes(b" " * len(teams_orig))
    os.utime(teams_path, ns=(st.st_atime_ns, st.st_mtime_ns))
    assert compute_file_sha256(teams_path, lake_root=lake.root_dir) == hashlib.sha256(teams_orig).hexdigest()
    assert layer.layer_needs_rebuild(lake, SILVER_DFS_LAYER_SPEC) is None

    os.utime(teams_path, ns=(st.st_atime_ns, st.st_mtime_ns + 5_000_000))
    assert layer.layer_needs_rebuild(lake, SILVER_DFS_LAYER_SPEC) is not None
    teams_path.write_bytes(teams_orig)
    os.utime(teams_path, ns=(st.st_atime_ns, st.st_mtime_ns))
    assert layer.layer_needs_rebuild(lake, SILVER_DFS_LAYER_SPEC) is None

    catalog_path = tmp_path / "datasets.yml"
    catalog_path.write_text(yaml.safe_dump({"default_repo": "example/repo", "datasets": {}}), encoding="utf-8")
    status = run_cli(lake.root_dir, "status", "--catalog", str(catalog_path))
    assert status.exit_code == 0 and "silver/dfs" in status.stdout

    lu_p = lake.bronze_dir / "stat_api/dfs/contest_lineups_dk/season=2026_classic.parquet"
    orig_df = pl.read_parquet(lu_p)
    orig_df.with_columns(pl.lit(5000, dtype=pl.Int32).alias("QB_salary")).write_parquet(lu_p)
    with pytest.raises(DfsSilverBuildFailed):
        build_silver_dfs_tables(lake)
    orig_df.write_parquet(lu_p)

    legacy_csv = lake.bronze_dir / "stat_api/dfs/contest_lineups_dk/season=2026/contest_20001.csv.zst"
    _write_zstd(legacy_csv, "contest_id\n20001\n")
    with pytest.raises(DfsSilverBuildFailed):
        build_silver_dfs_tables(lake)


@pytest.mark.slow
def test_projection_slate_reconciliation_handles_json_variants(tmp_path: Path) -> None:
    lake = _seed_and_build(tmp_path)
    proj_dir = lake.bronze_dir / "stat_api" / "dfs" / "projections_dk_2026"
    payloads = (
        b'{"projection_status":"available","slate":{"id":1}}',
        b'{"projection_status":"none_by_design","slate":{"id":2}}',
        b'{\n  "projection_status": "available",\n  "slate": {"id": 3}\n}',
        b'{"slate":{"id":4},"projection_status":"available"}',
        b'{"projection_status":"avail\\u0061ble"}',
    )
    for idx, raw in enumerate(payloads):
        (proj_dir / f"slate_{idx}.json.zst").write_bytes(zstd.compress(raw))
    con = open_utc_duckdb()
    try:
        con.execute("CREATE SCHEMA silver_dfs")
        for table in SILVER_DFS_TABLE_KEYS:
            pq = sql_path(lake.silver_dfs_dir / f"{table}.parquet")
            con.execute(f"CREATE OR REPLACE VIEW silver_dfs.{table} AS SELECT * FROM read_parquet('{pq}')")
        recon = next(o for o in run_silver_dfs_checks(con, lake).outcomes if o.name == "dfs_bronze_row_reconciliation")
        assert recon.failure_count == 1 and recon.sample_rows == [("projected_slates", 1, 5)]
    finally:
        con.close()


def test_vendor_projection_ring_overflow_nulls_values_and_preserves_short_history(tmp_path: Path) -> None:
    lake = LakeStore(tmp_path / "lake")
    _seed_silver_nfl(lake)
    _seed_bronze_stat_api(lake)

    h7001 = [_hist("2026-09-13T16:30:00Z", (20.1, 11.5, 29.0, 0.17), (19.5, 11.0, 28.0, 0.16))]
    h7007 = [
        _hist("2026-09-13T16:45:00Z", (21.0, 12.5, 31.0, 0.19), (20.0, 12.0, 30.0, 0.18)),
        *[_hist(f"2026-09-13T18:0{m}:00Z", (24.0, 14.0, 35.0, 0.22), (21.0, 12.5, 31.0, 0.19)) for m in range(1, 5)],
    ]
    h7008 = [
        _hist(f"2026-09-13T18:1{m}:00Z", (16.5 + m, 9.0, 26.0, 0.15), (14.0 + m, 8.0 + m, 23.0 + m, 0.12 + 0.01 * m))
        for m in range(4)
    ]
    h7009 = [
        _hist(f"2026-09-13T18:2{m}:00Z", (15.5 + m, 7.0, 24.0, 0.13), (13.5 + m, 6.0, 22.0, 0.11)) for m in range(5)
    ]
    p_stats = [
        _proj_row(1, "QB", "BUF", 5001, 6001, (5100, 20.5, 12.0, 30.0, 0.18, 6.0), "2026-09-13T16:50:00Z", h7001),
        _proj_row(7, "QB", "KC", 5002, 6002, (5700, 24.0, 14.0, 35.0, 0.22, 7.0), "2026-09-13T20:10:00Z", h7007),
        _proj_row(8, "RB", "KC", 5002, 6002, (5800, 19.5, 9.0, 26.0, 0.15, 5.0), "2026-09-13T19:30:00Z", h7008),
        _proj_row(9, "WR", "KC", 5002, 6002, (5900, 19.5, 7.0, 24.0, 0.13, 4.5), "2026-09-13T19:45:00Z", h7009),
    ]
    _write_zstd(
        lake.bronze_dir / "stat_api/dfs/projections_dk_2026/slate_9001.json.zst",
        {"projection_status": "available", "slate": {"id": 9001, "external_id": "151307"}, "player_stats": p_stats},
    )

    summary = build_silver_dfs_tables(lake)
    assert summary.published and summary.check_report.passed

    vp_p = lake.silver_dfs_dir / "dfs_vendor_projection.parquet"
    vp = pl.read_parquet(vp_p)
    by_pid = {row["slate_player_id"]: row for row in vp.iter_rows(named=True)}

    assert by_pid["7001"]["at_slate_lock_ring_overflow"] is False
    assert by_pid["7001"]["at_slate_lock_projection"] == 20.5

    assert by_pid["7007"]["at_slate_lock_ring_overflow"] is False
    assert by_pid["7007"]["at_slate_lock_fallback_used"] is False
    assert by_pid["7007"]["at_slate_lock_projection"] == 21.0
    assert by_pid["7007"]["at_slate_lock_source_timestamp_utc"] == datetime(2026, 9, 13, 16, 45, tzinfo=UTC)

    assert by_pid["7008"]["at_slate_lock_ring_overflow"] is False
    assert by_pid["7008"]["at_slate_lock_fallback_used"] is True
    assert by_pid["7008"]["at_slate_lock_source_timestamp_utc"] == datetime(2026, 9, 13, 17, 0, tzinfo=UTC)
    assert by_pid["7008"]["at_slate_lock_projection"] == 14.0
    assert by_pid["7008"]["at_slate_lock_floor"] == 8.0
    assert by_pid["7008"]["at_slate_lock_ceiling"] == 23.0
    assert by_pid["7008"]["at_slate_lock_projected_ownership"] == 0.12

    assert by_pid["7009"]["at_slate_lock_ring_overflow"] is True
    assert by_pid["7009"]["at_slate_lock_source_timestamp_utc"] is None
    assert by_pid["7009"]["at_slate_lock_projection"] is None
    assert by_pid["7009"]["at_slate_lock_floor"] is None
    assert by_pid["7009"]["at_slate_lock_ceiling"] is None
    assert by_pid["7009"]["at_slate_lock_projected_ownership"] is None

    vp_orig = vp_p.read_bytes()
    bad_val = (
        pl.when(pl.col("slate_player_id") == "7009")
        .then(13.5)
        .otherwise(pl.col("at_slate_lock_projection"))
        .alias("at_slate_lock_projection")
    )
    vp.with_columns(bad_val).write_parquet(vp_p)
    assert "dfs_vendor_projection_ring_overflow_nulled" in _run_published_checks(lake)[0]
    vp_p.write_bytes(vp_orig)

    bad_ts = (
        pl.when(pl.col("slate_player_id") == "7009")
        .then(pl.col("slate_start_time_utc"))
        .otherwise(pl.col("at_slate_lock_source_timestamp_utc"))
        .alias("at_slate_lock_source_timestamp_utc")
    )
    vp.with_columns(bad_ts).write_parquet(vp_p)
    assert "dfs_vendor_projection_ring_overflow_nulled" in _run_published_checks(lake)[0]
    vp_p.write_bytes(vp_orig)


def test_contest_lineup_score_integrity_classic_showdown_and_anomalies(tmp_path: Path) -> None:
    lake = LakeStore(tmp_path / "lake")
    _seed_silver_nfl(lake)
    _seed_bronze_stat_api(lake)
    stat = lake.bronze_dir / "stat_api"
    t_early, t_late = "2026-09-13T17:00:00+00:00", "2026-09-13T20:25:00+00:00"

    sl_rows = [
        (9001, 151307, "classic", "Sun Main", "2026-09-13", t_early, 2, True),
        (9002, 151308, "showdown", "Afternoon Showdown", "2026-09-13", t_late, 1, False),
        (9003, 151309, "showdown", "Ungradable Showdown", "2026-09-13", t_late, 1, False),
    ]
    _write_pq(stat / "dfs/slates_dk.parquet", sl_rows, "id external_id game_type name date start_time game_count main")

    pos = ["QB", "RB", "WR", "QB", "RB", "WR", "QB", "RB", "WR", "QB", "RB", "TE"]
    ps_rows = [(7000 + i, 9001, 100 + i, pos[i - 1], 10.0 + i, "2026-09-13") for i in range(1, 13)]
    ps_rows.append((7099, 9001, 999, "DST", 7.5, "2026-09-13"))
    ps_rows.append((7102, 9002, 107, "QB", 19.5, "2026-09-13"))
    ps_rows.extend((7100 + i - 5, 9002, 100 + i, pos[i - 1], 10.0 + i, "2026-09-13") for i in range(8, 13))
    _write_pq(
        stat / "dfs/player_stats_dk/season=2026.parquet",
        ps_rows,
        "id slate_id player_id position fantasy_pts slate_date",
    )

    cf_rows = [
        (20001, 30001, 9001, "Clean Classic", 2000, 40000, 20, 23, 1, 10, 4000)
        + (True, False, t_early, "Completed", "Completed", True, False),
        (20002, 30002, 9002, "Clean Showdown", 500, 1000, 2, 20, 1, 1, 1000)
        + (True, False, t_late, "Completed", "Completed", True, False),
        (20003, 30003, 9001, "No Lineups", 500, 50000, 100, 110, 3, 20, 10000)
        + (True, False, t_early, "Completed", "Completed", False, False),
        (20004, 30004, 9001, "Corrupted Classic", 500, 1000, 2, 20, 1, 1, 1000)
        + (True, False, t_early, "Completed", "Completed", True, False),
        (20005, 30005, 9002, "Zero Points Showdown", 500, 1000, 2, 20, 1, 1, 1000)
        + (True, False, t_late, "Completed", "Completed", True, False),
        (20006, 30006, 9003, "No Realized Points", 500, 1000, 2, 20, 1, 1, 1000)
        + (True, False, t_late, "Completed", "Completed", True, False),
    ]
    _write_pq(stat / "dfs/contests_dk/season=2026.parquet", cf_rows, _COLS["cf"])

    classic_rows = [
        (
            "20001",
            "9001",
            136.6 if idx == 0 else 133.5,
            40.0 if idx == 0 else 0.0,
            idx + 1,
            f"u{idx}",
            8001,
            8002,
            8005,
            8003,
            8006,
            8009,
            8012,
            8008,
            8099,
        )
        for idx in range(20)
    ]
    classic_rows.extend(
        [
            ("20004", "9001", 200.0, 10.0, 1, "bad1", 8001, 8002, 8005, 8003, 8006, 8009, 8012, 8008, 8099),
            ("20004", "9001", 190.0, 0.0, 2, "bad2", 8001, 8002, 8005, 8003, 8006, 8009, 8012, 8008, 8099),
        ]
    )
    pl.DataFrame(classic_rows, schema=contest_lineup_parquet_schema("classic"), orient="row").write_parquet(
        stat / "dfs/contest_lineups_dk/season=2026_classic.parquet"
    )

    sd_rows = [
        ("20002", "9002", 129.25, 10.0, 1, "charlie", 8101, 8103, 8104, 8105, 8106, 8107),
        ("20002", "9002", 129.35, 0.0, 2, "dana", 8101, 8103, 8104, 8105, 8106, 8107),
        ("20005", "9002", 0.0, 0.0, 1, "zero1", 8101, 8103, 8104, 8105, 8106, 8107),
        ("20005", "9002", 0.0, 0.0, 2, "zero2", 8101, 8103, 8104, 8105, 8106, 8107),
        ("20006", "9003", 99.0, 10.0, 1, "ungr1", 8101, 8103, 8104, 8105, 8106, 8107),
        ("20006", "9003", 88.0, 0.0, 2, "ungr2", 8101, 8103, 8104, 8105, 8106, 8107),
    ]
    pl.DataFrame(sd_rows, schema=contest_lineup_parquet_schema("showdown"), orient="row").write_parquet(
        stat / "dfs/contest_lineups_dk/season=2026_showdown.parquet"
    )

    summary = build_silver_dfs_tables(lake)
    assert summary.published and summary.check_report.passed

    cf_p = lake.silver_dfs_dir / "dfs_contest.parquet"
    cf_df = pl.read_parquet(cf_p)
    by_cid = {row["contest_id"]: row for row in cf_df.iter_rows(named=True)}

    assert by_cid["20001"]["lineup_score_integrity_ok"] is True
    assert by_cid["20001"]["median_lineup_point_diff"] == pytest.approx(0.0)
    assert by_cid["20001"]["pct_lineups_off_gt_2p5"] == pytest.approx(0.05)

    assert by_cid["20002"]["lineup_score_integrity_ok"] is True
    assert by_cid["20002"]["median_lineup_point_diff"] == pytest.approx(0.05)
    assert by_cid["20002"]["pct_lineups_off_gt_2p5"] == pytest.approx(0.0)

    assert by_cid["20003"]["lineup_score_integrity_ok"] is None
    assert by_cid["20003"]["median_lineup_point_diff"] is None
    assert by_cid["20003"]["pct_lineups_off_gt_2p5"] is None

    assert by_cid["20004"]["lineup_score_integrity_ok"] is False
    assert by_cid["20004"]["median_lineup_point_diff"] == pytest.approx(61.5)
    assert by_cid["20004"]["pct_lineups_off_gt_2p5"] == pytest.approx(1.0)

    assert by_cid["20005"]["lineup_score_integrity_ok"] is False
    assert by_cid["20005"]["median_lineup_point_diff"] == pytest.approx(129.25)

    assert by_cid["20006"]["lineup_score_integrity_ok"] is None
    assert by_cid["20006"]["median_lineup_point_diff"] is None
    assert by_cid["20006"]["pct_lineups_off_gt_2p5"] is None

    cf_orig = cf_p.read_bytes()
    cf_df.with_columns(
        pl.when(pl.col("contest_id") == "20001")
        .then(1.2)
        .otherwise(pl.col("pct_lineups_off_gt_2p5"))
        .alias("pct_lineups_off_gt_2p5")
    ).write_parquet(cf_p)
    assert "dfs_contest_lineup_score_integrity_valid" in _run_published_checks(lake)[0]
    cf_p.write_bytes(cf_orig)

    cf_df.with_columns(
        pl.when(pl.col("contest_id") == "20004")
        .then(True)
        .otherwise(pl.col("lineup_score_integrity_ok"))
        .alias("lineup_score_integrity_ok")
    ).write_parquet(cf_p)
    assert "dfs_contest_lineup_score_integrity_valid" in _run_published_checks(lake)[0]
    cf_p.write_bytes(cf_orig)


def test_dfs_slate_quarantine_columns_cross_week_in_game_and_preseason(tmp_path: Path) -> None:
    lake = LakeStore(tmp_path / "lake")
    _seed_silver_nfl(lake)
    _seed_bronze_stat_api(lake)
    stat = lake.bronze_dir / "stat_api"

    games = [
        ("2026_01_BUF_NE", 2026, "REG", 1, "BUF", "NE", 24, 17, datetime(2026, 9, 13, 17, 0, tzinfo=UTC)),
        ("2026_01_KC_LV", 2026, "REG", 1, "KC", "LV", 31, 20, datetime(2026, 9, 13, 20, 25, tzinfo=UTC)),
        ("2026_02_BUF_KC", 2026, "REG", 2, "BUF", "KC", 28, 24, datetime(2026, 9, 20, 17, 0, tzinfo=UTC)),
    ]
    _write_pq(
        lake.silver_nfl_dir / "game.parquet",
        games,
        "game_id season game_type week away_team home_team away_score home_score kickoff_utc",
        {"season": pl.Int32, "week": pl.Int32, "away_score": pl.Int32, "home_score": pl.Int32},
    )

    t_early = "2026-09-13T17:00:00+00:00"
    t_late = "2026-09-13T20:25:00+00:00"
    t_w2 = "2026-09-20T17:00:00+00:00"
    t_pre = "2026-08-15T20:00:00+00:00"
    g_rows = [
        (5001, 2026, 1, "BUF", "NE", t_early, "regular_season"),
        (5002, 2026, 1, "KC", "OAK", t_late, "regular_season"),
        (5003, 2026, 2, "BUF", "KC", t_w2, "regular_season"),
        (5004, 2026, 1, "ARI", "LV", t_pre, "preseason"),
    ]
    _write_pq(
        stat / "nfl/games/season=2026.parquet", g_rows, "id season_id week away_team home_team game_time season_type"
    )

    sl_rows = [
        (9001, 151307, "classic", "Sun Main", "2026-09-13", t_early, 2, True),
        (9002, 151308, "showdown", "Afternoon Showdown", "2026-09-13", t_late, 1, False),
        (9003, 151309, "classic", "Mon-Thu Cross Week", "2026-09-14", t_early, 2, False),
        (9004, 151310, "In-Game Showdown", "2H KC vs LV", "2026-09-13", t_late, 1, False),
        (9005, 151311, "classic", "Week 1 Classic", "2026-08-15", t_pre, 1, False),
        (9006, 151312, "classic", "Empty Slate", "2026-09-13", t_early, 0, False),
    ]
    _write_pq(stat / "dfs/slates_dk.parquet", sl_rows, "id external_id game_type name date start_time game_count main")
    sg_rows = [
        (6001, 9001, 5001),
        (6002, 9001, 5002),
        (6003, 9002, 5002),
        (6004, 9003, 5001),
        (6005, 9003, 5003),
        (6006, 9004, 5002),
        (6007, 9005, 5004),
    ]
    _write_pq(stat / "dfs/slate_games_dk/season=2026.parquet", sg_rows, "id slate_id game_id")

    summary = build_silver_dfs_tables(lake)
    assert summary.published and summary.check_report.passed

    sl_p = lake.silver_dfs_dir / "dfs_slate.parquet"
    sl_df = pl.read_parquet(sl_p)
    by_sid = {row["slate_id"]: row for row in sl_df.iter_rows(named=True)}

    assert by_sid["9001"]["is_in_game"] is False
    assert by_sid["9001"]["max_game_week"] == 1
    assert by_sid["9001"]["week_span"] == 1
    assert by_sid["9001"]["is_preseason"] is False
    assert by_sid["9001"]["all_games_matched_reg_post"] is True

    assert by_sid["9003"]["week"] == 1
    assert by_sid["9003"]["max_game_week"] == 2
    assert by_sid["9003"]["week_span"] == 2
    assert by_sid["9003"]["is_preseason"] is False
    assert by_sid["9003"]["all_games_matched_reg_post"] is True

    assert by_sid["9004"]["is_in_game"] is True
    assert by_sid["9004"]["max_game_week"] == 1
    assert by_sid["9004"]["week_span"] == 1
    assert by_sid["9004"]["is_preseason"] is False
    assert by_sid["9004"]["all_games_matched_reg_post"] is True

    assert by_sid["9005"]["max_game_week"] is None
    assert by_sid["9005"]["week_span"] == 0
    assert by_sid["9005"]["is_preseason"] is True
    assert by_sid["9005"]["all_games_matched_reg_post"] is False

    assert by_sid["9006"]["max_game_week"] is None
    assert by_sid["9006"]["week_span"] == 0
    assert by_sid["9006"]["is_preseason"] is False
    assert by_sid["9006"]["all_games_matched_reg_post"] is False

    sl_orig = sl_p.read_bytes()
    sl_df.with_columns(
        pl.when(pl.col("slate_id") == "9001").then(-1).otherwise(pl.col("week_span")).alias("week_span")
    ).write_parquet(sl_p)
    assert "dfs_slate_quarantine_columns_valid" in _run_published_checks(lake)[0]
    sl_p.write_bytes(sl_orig)

    sl_df.with_columns(
        pl.when(pl.col("slate_id") == "9005")
        .then(True)
        .otherwise(pl.col("all_games_matched_reg_post"))
        .alias("all_games_matched_reg_post")
    ).write_parquet(sl_p)
    assert "dfs_slate_quarantine_columns_valid" in _run_published_checks(lake)[0]
    sl_p.write_bytes(sl_orig)


def test_dfs_game_line_closing_classification_at_kickoff_and_post_kickoff(tmp_path: Path) -> None:
    lake = LakeStore(tmp_path / "lake")
    _seed_silver_nfl(lake)
    _seed_bronze_stat_api(lake)
    stat = lake.bronze_dir / "stat_api"
    ln_rows = [
        (10, 2026, 5001, "pregame", 6, True, -3.5, 45.5, -180, 155, 21.0, 24.5, "2026-09-10T12:00:00Z"),
        (11, 2026, 5001, "pregame", 6, False, -3.0, 46.0, -165, 145, 21.5, 24.5, "2026-09-13T16:30:00Z"),
        (12, 2026, 5001, "pregame", 6, False, -3.0, 46.0, -165, 145, 21.5, 24.5, "2026-09-13T17:00:00Z"),
        (13, 2026, 5001, "Closing", 6, False, -3.5, 46.5, -175, 150, 21.5, 25.0, "2026-09-13T16:59:00Z"),
        (14, 2026, 5002, "closing", 6, False, -6.5, 49.5, -280, 230, 28.0, 21.5, "2026-09-13T20:25:00Z"),
        (15, 2026, 5002, "closing", 6, False, -7.0, 50.0, -300, 245, 28.5, 21.5, "2026-09-13T20:26:00Z"),
    ]
    _write_pq(stat / "nfl/game_lines/season=2026.parquet", ln_rows, _COLS["line"])
    summary = build_silver_dfs_tables(lake)
    assert summary.published and summary.check_report.passed

    lines = pl.read_parquet(lake.silver_dfs_dir / "dfs_game_line.parquet").sort("line_id")
    by_id = {int(r["line_id"]): r["line_kind"] for r in lines.iter_rows(named=True)}
    assert by_id == {
        10: "opening",
        11: "pregame",
        12: "post_kickoff",
        13: "closing",
        14: "closing",
        15: "post_kickoff",
    }


def test_dfs_actual_ownership_derived_from_contest_lineups_classic_and_showdown(tmp_path: Path) -> None:
    lake = LakeStore(tmp_path / "lake")
    _seed_silver_nfl(lake)
    _seed_bronze_stat_api(lake)
    stat = lake.bronze_dir / "stat_api"
    t_early, t_late = "2026-09-13T17:00:00+00:00", "2026-09-13T20:25:00+00:00"

    cf_rows = [
        (20001, 30001, 9001, "Existing Own Classic", 2000, 40000, 2, 23, 1, 10, 4000)
        + (True, False, t_early, "Completed", "Completed", True, False),
        (20010, 30010, 9001, "NFL $5 20-Max", 500, 5000, 4, 20, 20, 2, 2000)
        + (True, False, t_early, "Completed", "Completed", True, False),
        (20011, 30011, 9001, "NFL $20 Double Up NoOwn", 2000, 4000, 4, 10, 1, 2, 2000)
        + (True, False, t_early, "Completed", "Completed", True, False),
        (20012, 30012, 9002, "NFL Showdown NoOwn", 500, 2000, 4, 20, 1, 1, 1000)
        + (True, False, t_late, "Completed", "Completed", True, False),
    ]
    _write_pq(stat / "dfs/contests_dk/season=2026.parquet", cf_rows, _COLS["cf"])

    own_rows = [
        (20001, 7001, "8001", 101, "Player 1", "BUF", "QB", None) + (5100, 1, 2, 2, 0.5, 0.5, 9001, 2026),
    ]
    _write_pq(stat / "dfs/contest_ownership_dk/season=2026.parquet", own_rows, _COLS["own"], {"slot": pl.String})

    classic_rows = [
        ("20001", "9001", 140.5, 40.0, 1, "alice", 8001, 8002, 8005, 8003, 8006, 8009, 8012, 8008, 8099),
        ("20001", "9001", 120.0, 0.0, 2, "bob", 8004, 8002, 8005, 8003, 8006, 8009, 8012, 8011, 8099),
        ("20010", "9001", 140.0, 10.0, 1, "u1", 8001, 8002, 8005, 8003, 8006, 8009, 8012, 8008, 8099),
        ("20010", "9001", 135.0, 0.0, 2, "u2", 8001, 8002, 8005, 8003, 8006, 8009, 8012, 8011, 8099),
        ("20010", "9001", 130.0, 0.0, 3, "u3", 8004, 8002, 8005, 8003, 8006, 8009, 8012, 8008, 8099),
        ("20010", "9001", 125.0, 0.0, 4, "u4", 8004, 8002, 8005, 8003, 8006, 8009, 8012, 8011, 8099),
        ("20011", "9001", 140.0, 20.0, 1, "c1", 8001, 8002, 8005, 8003, 8006, 8009, 8012, 8008, 8099),
        ("20011", "9001", 135.0, 20.0, 2, "c2", 8001, 8002, 8005, 8003, 8006, 8009, 8012, 8008, 8099),
        ("20011", "9001", 130.0, 0.0, 3, "c3", 8004, 8002, 8005, 8003, 8006, 8009, 8012, 8011, 8099),
        ("20011", "9001", 0.0, 0.0, 4, "c4", -1, -1, -1, -1, -1, -1, -1, -1, -1),
    ]
    pl.DataFrame(classic_rows, schema=contest_lineup_parquet_schema("classic"), orient="row").write_parquet(
        stat / "dfs/contest_lineups_dk/season=2026_classic.parquet"
    )

    sd_rows = [
        ("20012", "9002", 99.5, 10.0, 1, "s1", 8101, 8103, 8104, 8105, 8106, 8107),
        ("20012", "9002", 95.0, 0.0, 2, "s2", 8101, 8103, 8104, 8105, 8106, 8107),
        ("20012", "9002", 90.0, 0.0, 3, "s3", 8103, 8102, 8104, 8105, 8106, 8107),
        ("20012", "9002", 85.0, 0.0, 4, "s4", 8104, 8102, 8103, 8105, 8106, 8107),
    ]
    pl.DataFrame(sd_rows, schema=contest_lineup_parquet_schema("showdown"), orient="row").write_parquet(
        stat / "dfs/contest_lineups_dk/season=2026_showdown.parquet"
    )

    summary = build_silver_dfs_tables(lake)
    assert summary.published and summary.check_report.passed

    own = pl.read_parquet(lake.silver_dfs_dir / "dfs_actual_ownership.parquet")
    assert own.filter(pl.col("contest_id") == "20001").height == 1

    c_20max = own.filter(pl.col("contest_id") == "20010")
    assert set(c_20max["slot"].to_list()) == {"CLASSIC"}
    assert c_20max["actual_ownership"].sum() == pytest.approx(9.0)
    qb1 = c_20max.filter(pl.col("slate_player_id") == "7001").row(0, named=True)
    assert qb1["lineups"] == 2 and qb1["lineups_used"] == 2 and qb1["entry_count"] == 4
    assert qb1["actual_ownership"] == pytest.approx(0.5)
    assert qb1["total_ownership"] == pytest.approx(0.5)

    c_cash = own.filter(pl.col("contest_id") == "20011")
    assert c_cash["actual_ownership"].sum() == pytest.approx(9.0 * 3.0 / 4.0)

    c_sd = own.filter(pl.col("contest_id") == "20012")
    assert c_sd.filter(pl.col("slot") == "CPT")["actual_ownership"].sum() == pytest.approx(1.0)
    assert c_sd.filter(pl.col("slot") == "FLEX")["actual_ownership"].sum() == pytest.approx(5.0)
    assert c_sd["actual_ownership"].sum() == pytest.approx(6.0)
    p7_cpt = c_sd.filter((pl.col("slate_player_id") == "7101") & (pl.col("slot") == "CPT")).row(0, named=True)
    p7_flex = c_sd.filter((pl.col("slate_player_id") == "7102") & (pl.col("slot") == "FLEX")).row(0, named=True)
    assert p7_cpt["actual_ownership"] == pytest.approx(0.5)
    assert p7_flex["actual_ownership"] == pytest.approx(0.5)
    assert p7_cpt["total_ownership"] == pytest.approx(1.0)
    assert p7_flex["total_ownership"] == pytest.approx(1.0)


def test_dfs_actual_ownership_reconciliation_ignores_unmatched_partial_salary_slate(tmp_path: Path) -> None:
    lake = LakeStore(tmp_path / "lake")
    _seed_silver_nfl(lake)
    _seed_bronze_stat_api(lake)
    stat = lake.bronze_dir / "stat_api"
    t_early = "2026-09-13T17:00:00+00:00"

    cf_rows = [
        (20001, 30001, 9001, "Existing Own Classic", 2000, 40000, 2, 23, 1, 10, 4000)
        + (True, False, t_early, "Completed", "Completed", True, False),
        (20020, 30020, 9001, "Unmatched Export IDs Classic", 500, 1000, 2, 20, 1, 1, 1000)
        + (True, False, t_early, "Completed", "Completed", True, False),
    ]
    _write_pq(stat / "dfs/contests_dk/season=2026.parquet", cf_rows, _COLS["cf"])
    own_rows = [
        (20001, 7001, "8001", 101, "Player 1", "BUF", "QB", None) + (5100, 1, 2, 2, 0.5, 0.5, 9001, 2026),
    ]
    _write_pq(stat / "dfs/contest_ownership_dk/season=2026.parquet", own_rows, _COLS["own"], {"slot": pl.String})

    classic_rows = [
        ("20001", "9001", 140.5, 40.0, 1, "alice", 8001, 8002, 8005, 8003, 8006, 8009, 8012, 8008, 8099),
        ("20001", "9001", 120.0, 0.0, 2, "bob", 8004, 8002, 8005, 8003, 8006, 8009, 8012, 8011, 8099),
        ("20020", "9001", 100.0, 10.0, 1, "u1", 99001, 99002, 99003, 99004, 99005, 99006, 99007, 99008, 99009),
        ("20020", "9001", 90.0, 0.0, 2, "u2", 99001, 99002, 99003, 99004, 99005, 99006, 99007, 99008, 99009),
    ]
    pl.DataFrame(classic_rows, schema=contest_lineup_parquet_schema("classic"), orient="row").write_parquet(
        stat / "dfs/contest_lineups_dk/season=2026_classic.parquet"
    )
    (stat / "dfs/contest_lineups_dk/season=2026_showdown.parquet").unlink()

    summary = build_silver_dfs_tables(lake)
    assert summary.published and summary.check_report.passed
    own = pl.read_parquet(lake.silver_dfs_dir / "dfs_actual_ownership.parquet")
    assert set(own["contest_id"].unique().to_list()) == {"20001"}


def test_dfs_weather_historical_at_kickoff_reading_kind(tmp_path: Path) -> None:
    lake = LakeStore(tmp_path / "lake")
    _seed_silver_nfl(lake)
    _seed_bronze_stat_api(lake)
    stat = lake.bronze_dir / "stat_api"

    games = [
        ("2024_01_BUF_NE", 2024, 1, "BUF", "NE", 24, 17, datetime(2024, 9, 8, 17, 0, tzinfo=UTC)),
        ("2026_01_BUF_NE", 2026, 1, "BUF", "NE", 24, 17, datetime(2026, 9, 13, 17, 0, tzinfo=UTC)),
        ("2026_01_KC_LV", 2026, 1, "KC", "LV", 31, 20, datetime(2026, 9, 13, 20, 25, tzinfo=UTC)),
    ]
    _write_pq(
        lake.silver_nfl_dir / "game.parquet",
        games,
        "game_id season week away_team home_team away_score home_score kickoff_utc",
        {"season": pl.Int32, "week": pl.Int32, "away_score": pl.Int32, "home_score": pl.Int32},
    )
    g_2024 = [(4001, 2024, 1, "BUF", "NE", "2024-09-08T17:00:00+00:00", "regular_season")]
    _write_pq(
        stat / "nfl/games/season=2024.parquet", g_2024, "id season_id week away_team home_team game_time season_type"
    )
    w_2024 = [
        (1, 4001, -30, 62, 6.0, 9.0, 0.0, 15.0, False, "Open", "CLEAR", "2024-09-08T16:30:00Z"),
        (2, 4001, 0, 65, 7.0, 10.0, 0.0, 20.0, False, "Open", "CLEAR", "2024-09-08T17:00:00Z"),
        (3, 4001, 30, 67, 8.0, 11.0, 0.0, 25.0, False, "Open", "CLEAR", "2024-09-08T17:30:00Z"),
    ]
    _write_pq(stat / "nfl/game_weathers/season=2024.parquet", w_2024, _COLS["wthr"])

    summary = build_silver_dfs_tables(lake)
    assert summary.published and summary.check_report.passed
    w_df = (
        pl.read_parquet(lake.silver_dfs_dir / "dfs_weather.parquet").filter(pl.col("season") == 2024).sort("weather_id")
    )
    assert w_df["reading_kind"].to_list() == ["pre_kickoff", "at_kickoff", "post_kickoff"]
    assert w_df["minutes_from_start"].to_list() == [-30, 0, 30]
