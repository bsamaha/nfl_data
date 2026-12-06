"""Offline and real-lake parity tests for 2026 DFS contest fill-and-rake summary analysis."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import polars as pl
import pytest
from test_silver_dfs import BASELINE_LAYER_HASHES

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
    build_silver_dfs_tables,
    compute_2026_fill_and_rake_summary,
    compute_2026_room_fee_rake_summary,
    load_dfs_quality_report,
    render_silver_dfs_readme,
    verify_silver_dfs_tables,
)


def _seed_minimal_lake(lake: LakeStore) -> None:
    lake.silver_nfl_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        [("2026_01_BUF_NE", 2026, 1, "BUF", "NE", 24, 17, datetime(2026, 9, 13, 17, 0, tzinfo=UTC))],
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
    pl.DataFrame(
        [("00-0030001", "Player 1", "Player 1", "Player 1", "BUF")],
        schema=["gsis_id", "full_name", "display_name", "football_name", "latest_team"],
        orient="row",
    ).write_parquet(lake.silver_nfl_dir / "player.parquet")

    stat_dir = lake.bronze_dir / "stat_api"
    for rel in (
        "dfs/slate_games_dk",
        "dfs/slate_players_dk",
        "dfs/player_stats_dk",
        "dfs/contests_dk",
        "dfs/contest_payouts_dk",
        "dfs/contest_ownership_dk",
        "dfs/contest_lineups_dk",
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
        [(4, "BUF", "Buffalo Bills")],
        schema={"id": pl.Int64, "abbreviation": pl.String, "full_name": pl.String},
        orient="row",
    ).write_parquet(stat_dir / "nfl" / "teams.parquet")
    pl.DataFrame(
        [(101, "00-0030001", "Player 1", 4)],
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
        [(5001, 2026, 1, "BUF", "NE", "2026-09-13T17:00:00+00:00", "regular_season")],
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
    pl.DataFrame(
        [
            (9001, 151307, "classic", "Sun Main", "2026-09-13", "2026-09-13T17:00:00+00:00", 1, True),
            (9002, 151308, "classic", "Sun Afternoon", "2026-09-13", "2026-09-13T20:25:00+00:00", 1, False),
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
        [(6001, 9001, 5001)],
        schema={"id": pl.Int64, "slate_id": pl.Int64, "game_id": pl.Int64},
        orient="row",
    ).write_parquet(stat_dir / "dfs" / "slate_games_dk" / "season=2026.parquet")
    pl.DataFrame(
        [
            (7001, 9001, 6001, 101, 4, "8001", "1101", "Player 1", "QB", "QB", 6000, 18.0, None, None),
        ],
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
    pl.DataFrame(
        [(7001, 9001, 101, "QB", 22.0, "2026-09-13")],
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
            "NFL $5 Double Up",
            500,
            10000,
            18,
            23,
            1,
            10,
            1000,
            True,
            False,
            "2026-09-13T17:00:00+00:00",
            "Completed",
            "Completed",
            False,
            False,
        ),
        (
            20002,
            30002,
            9001,
            "NFL $5 Double Up",
            500,
            10000,
            23,
            23,
            1,
            10,
            1000,
            True,
            False,
            "2026-09-13T17:00:00+00:00",
            "Completed",
            "Completed",
            False,
            False,
        ),
        (
            20003,
            30003,
            9002,
            "NFL $20 Single Entry",
            2000,
            200000,
            100,
            120,
            1,
            20,
            50000,
            True,
            False,
            "2026-09-13T20:25:00+00:00",
            "Completed",
            "Completed",
            False,
            False,
        ),
        (
            20004,
            30004,
            9001,
            "NFL $5 Head to Head",
            500,
            900,
            2,
            2,
            1,
            1,
            900,
            True,
            False,
            "2026-09-13T17:00:00+00:00",
            "Completed",
            "Completed",
            False,
            False,
        ),
        (
            20005,
            30005,
            9001,
            "NFL $5 Qualifier",
            500,
            10000,
            20,
            25,
            1,
            2,
            5000,
            True,
            True,
            "2026-09-13T17:00:00+00:00",
            "Completed",
            "Completed",
            False,
            False,
        ),
        (
            20006,
            30006,
            9001,
            "NFL Future Week",
            500,
            10000,
            20,
            23,
            1,
            10,
            1000,
            True,
            False,
            "2026-12-06T18:00:00+00:00",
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


def test_rake_summary_build_quality_report_and_baseline_hashes(tmp_path: Path) -> None:
    assert {
        "silver_nfl": hash_silver_nfl_code(),
        "features": hash_features_code(),
        "projections": hash_projections_code(),
        "silver_markets": hash_silver_markets_code(),
        "gold_market_signals": hash_gold_market_signals_code(),
    } == BASELINE_LAYER_HASHES
    assert len(SILVER_DFS_TABLE_NAMES) == 13
    assert SILVER_DFS_TABLE_NAMES[-1] == "dfs_contest_rake_summary_2026"

    lake = LakeStore(tmp_path / "lake")
    _seed_minimal_lake(lake)
    summary = build_silver_dfs_tables(lake)
    assert summary.published
    assert summary.check_report.passed
    assert summary.table_rows["dfs_contest_rake_summary_2026"] == 2

    checked, errors = verify_silver_dfs_tables(lake, deep=True)
    assert checked == 13
    assert errors == []

    summary_df = pl.read_parquet(lake.silver_dir / "dfs" / "dfs_contest_rake_summary_2026.parquet")
    assert summary_df.height == 2
    cash_row = summary_df.filter(pl.col("room_label") == "cash").to_dicts()[0]
    assert cash_row["format"] == "classic"
    assert cash_row["fee_bucket"] == "$1-5"
    assert cash_row["seat_bucket"] == "<50"
    assert cash_row["slate_type"] == "main"
    assert cash_row["start_window"] == "early"
    assert cash_row["contest_count"] == 2
    assert cash_row["filled_rate"] == pytest.approx(0.5)
    assert cash_row["share_true_overlay"] == pytest.approx(0.5)
    assert cash_row["mean_overlay_usd"] == pytest.approx(5.0)

    se_row = summary_df.filter(pl.col("room_label") == "single_entry").to_dicts()[0]
    assert se_row["fee_bucket"] == "$16-33"
    assert se_row["seat_bucket"] == "50-200"
    assert se_row["slate_type"] == "non_main"
    assert se_row["start_window"] == "afternoon"
    assert se_row["median_effective_rake"] == pytest.approx(0.0)

    report = load_dfs_quality_report(lake)
    assert report is not None
    summary_checks = [c for c in report.checks if c.name == "dfs_2026_room_fee_rake_summary"]
    assert len(summary_checks) == 1
    assert summary_checks[0].failure_count == 0
    assert len(summary_checks[0].sample_rows) == 3

    with connect_lake(lake.root_dir) as conn:
        result = run_read_only_query(
            conn,
            "SELECT room_label, contest_count FROM silver.dfs_contest_rake_summary_2026 ORDER BY room_label",
        )
        assert result.rows == (("cash", 2), ("single_entry", 1))
        direct = compute_2026_fill_and_rake_summary(conn)
        assert direct.height == 2
        room_fee = compute_2026_room_fee_rake_summary(conn)
        assert room_fee.height == 3

    assert audit_lake_vocabulary(lake.root_dir, schemas=("silver",), check_stale_baseline=False).passed
    assert audit_python_models().passed
    assert "dfs_contest_rake_summary_2026" in render_silver_dfs_readme()


def test_compute_2026_fill_and_rake_summary_empty_connection() -> None:
    con = duckdb.connect()
    try:
        assert compute_2026_fill_and_rake_summary(con).height == 0
        assert compute_2026_room_fee_rake_summary(con).height == 0
    finally:
        con.close()


def test_real_lake_statapi_overlay_parity() -> None:
    root = Path(__file__).resolve().parents[2] / "nfl_data" / "data"
    contest_pq = root / "silver" / "dfs" / "dfs_contest.parquet"
    summary_pq = root / "silver" / "dfs" / "dfs_contest_rake_summary_2026.parquet"
    quality_path = root / "manifest" / "dfs_quality_report.json"
    if not (contest_pq.is_file() and summary_pq.is_file() and quality_path.is_file()):
        return

    published_summary = pl.read_parquet(summary_pq)
    assert published_summary.height == 526
    rolled = (
        published_summary.filter(pl.col("format") == "classic")
        .group_by(["room_label", "fee_bucket"])
        .agg(pl.col("contest_count").sum().alias("n"))
    )
    counts = {(row["room_label"], row["fee_bucket"]): row["n"] for row in rolled.iter_rows(named=True)}
    assert counts[("cash", "$1-5")] == 8863
    assert counts[("cash", "$6-15")] + counts[("cash", "$16-33")] == 4073
    assert counts[("single_entry", "$1-5")] == 7689
    assert counts[("single_entry", "$16-33")] == 588
    assert counts[("three_max", "$1-5")] == 1320
    assert counts[("four_to_twenty_max", "$1-5")] == 1033

    with connect_lake(root) as conn:
        room_fee = compute_2026_room_fee_rake_summary(conn)

    by_key = {(row["format"], row["room_label"], row["fee_bucket"]): row for row in room_fee.iter_rows(named=True)}

    expected = {
        ("classic", "cash", "$1-5"): (8863, 12.9, 17.3, 7.8),
        ("classic", "cash", "$6-33"): (4073, 9.1, 11.1, 3.9),
        ("classic", "single_entry", "$1-5"): (7689, 12.9, 12.3, 7.8),
        ("classic", "single_entry", "$16-33"): (588, 13.4, 13.3, 8.8),
        ("classic", "three_max", "$1-5"): (1320, 15.3, 11.8, 9.1),
        ("classic", "four_to_twenty_max", "$1-5"): (1033, 15.8, 4.4, 2.9),
    }
    for key, (exp_n, exp_med, exp_lt5, exp_ovl) in expected.items():
        row = by_key[key]
        assert row["contest_count"] == exp_n
        assert 100.0 * row["median_effective_rake"] == pytest.approx(exp_med, abs=0.1)
        assert 100.0 * row["share_under_5pct_rake"] == pytest.approx(exp_lt5, abs=0.1)
        assert 100.0 * row["share_true_overlay"] == pytest.approx(exp_ovl, abs=0.1)

    report = json.loads(quality_path.read_text(encoding="utf-8"))
    summary_entries = [c for c in report["checks"] if c["name"] == "dfs_2026_room_fee_rake_summary"]
    assert len(summary_entries) == 1
    assert summary_entries[0]["failure_count"] == 0
    qr_by_key = {
        (row["format"], row["room_label"], row["fee_bucket"]): row for row in summary_entries[0]["sample_rows"]
    }
    for key, (exp_n, exp_med, exp_lt5, exp_ovl) in expected.items():
        row = qr_by_key[key]
        assert row["contest_count"] == exp_n
        assert 100.0 * row["median_effective_rake"] == pytest.approx(exp_med, abs=0.1)
        assert 100.0 * row["share_under_5pct_rake"] == pytest.approx(exp_lt5, abs=0.1)
        assert 100.0 * row["share_true_overlay"] == pytest.approx(exp_ovl, abs=0.1)
