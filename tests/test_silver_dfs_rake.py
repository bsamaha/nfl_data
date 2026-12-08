"""Offline and real-lake parity tests for 2026 DFS contest fill-and-rake summary analysis."""

from __future__ import annotations

import json
import os
from compression import zstd
from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb
import polars as pl
import pytest

from nfl_lake.platform import store
from nfl_lake.platform.query import connect_lake, run_read_only_query
from nfl_lake.platform.sql import open_utc_duckdb, sql_path
from nfl_lake.platform.vocabulary import audit_lake_vocabulary, audit_python_models
from nfl_lake.silver import dfs as silver_dfs
from nfl_lake.silver.nfl.checks import run_checks

_BRONZE_SUBDIRS = (
    "dfs/slate_games_dk dfs/slate_players_dk dfs/player_stats_dk dfs/contests_dk dfs/contest_payouts_dk "
    "dfs/contest_ownership_dk dfs/contest_lineups_dk dfs/projections_dk_2026 dfs/projected_ownership_dk_2026 "
    "nfl/games nfl/game_lines nfl/game_weathers nfl/game_player_props nfl/game_team_rosters_pre"
)
_CONTEST_COLS = (
    "id external_id slate_id name entry_fee prize_pool entry_count max_entries max_entries_per_user "
    "paid_places first_prize guaranteed qualifier start_time contest_state status complete_file file_sampled"
)
_PLAYER_COLS = (
    "id slate_id slate_game_id player_id team_id export_id external_id display_name "
    "position eligible_positions salary avg_points injury_status injury_details"
)


def _write_pq(path: Path, rows: list[tuple], cols: str, overrides: dict[str, pl.DataType] | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(rows, schema=cols.split(), schema_overrides=overrides, orient="row").write_parquet(path)


def _contest(cid: int, slate: int, name: str, fee: int, pool: int, n: int, cap: int, **kw: object) -> tuple:
    head = (cid, cid + 10000, slate, name, fee, pool, n, cap, 1, kw.get("paid", 10), kw.get("first", 1000), True)
    tail = (kw.get("qual", False), kw.get("start", "2026-09-13T17:00:00+00:00"), "Completed", "Completed", False, False)
    return (*head, *tail)


def _seed_minimal_lake(lake: store.LakeStore) -> None:
    _write_pq(
        lake.silver_nfl_dir / "game.parquet",
        [("2026_01_BUF_NE", 2026, 1, "BUF", "NE", 24, 17, datetime(2026, 9, 13, 17, 0, tzinfo=UTC))],
        "game_id season week away_team home_team away_score home_score kickoff_utc",
        {"season": pl.Int32, "week": pl.Int32, "away_score": pl.Int32, "home_score": pl.Int32},
    )
    _write_pq(
        lake.silver_nfl_dir / "player.parquet",
        [("00-0030001", "Player 1", "Player 1", "Player 1", "BUF")],
        "gsis_id full_name display_name football_name latest_team",
    )
    stat = lake.bronze_dir / "stat_api"
    for rel in _BRONZE_SUBDIRS.split():
        (stat / rel).mkdir(parents=True, exist_ok=True)
    _write_pq(stat / "nfl/teams.parquet", [(4, "BUF", "Buffalo Bills")], "id abbreviation full_name")
    _write_pq(stat / "nfl/players.parquet", [(101, "00-0030001", "Player 1", 4)], "id gsis_id full_name team_id")
    _write_pq(
        stat / "nfl/operator_player_lookups_dk.parquet",
        [(1, "1101", 101, "Player 1", "QB")],
        "operator_id operator_player_id player_id player_name position",
    )
    _write_pq(
        stat / "nfl/games/season=2026.parquet",
        [(5001, 2026, 1, "BUF", "NE", "2026-09-13T17:00:00+00:00", "regular_season")],
        "id season_id week away_team home_team game_time season_type",
    )
    _write_pq(
        stat / "dfs/slates_dk.parquet",
        [
            (9001, 151307, "classic", "Sun Main", "2026-09-13", "2026-09-13T17:00:00+00:00", 1, True),
            (9002, 151308, "classic", "Sun Afternoon", "2026-09-13", "2026-09-13T20:25:00+00:00", 1, False),
        ],
        "id external_id game_type name date start_time game_count main",
    )
    _write_pq(stat / "dfs/slate_games_dk/season=2026.parquet", [(6001, 9001, 5001)], "id slate_id game_id")
    _write_pq(
        stat / "dfs/slate_players_dk/season=2026.parquet",
        [(7001, 9001, 6001, 101, 4, "8001", "1101", "Player 1", "QB", "QB", 6000, 18.0, None, None)],
        _PLAYER_COLS,
        {"injury_status": pl.String, "injury_details": pl.String},
    )
    _write_pq(
        stat / "dfs/player_stats_dk/season=2026.parquet",
        [(7001, 9001, 101, "QB", 22.0, "2026-09-13")],
        "id slate_id player_id position fantasy_pts slate_date",
    )
    se_kw: dict[str, object] = {"paid": 20, "first": 50000, "start": "2026-09-13T20:25:00+00:00"}
    contests = [
        _contest(20001, 9001, "NFL $5 Double Up", 500, 10000, 18, 23),
        _contest(20002, 9001, "NFL $5 Double Up", 500, 10000, 23, 23),
        _contest(20003, 9002, "NFL $20 Single Entry", 2000, 200000, 100, 120, **se_kw),
        _contest(20004, 9001, "NFL $5 Head to Head", 500, 900, 2, 2, paid=1, first=900),
        _contest(20005, 9001, "NFL $5 Qualifier", 500, 10000, 20, 25, paid=2, first=5000, qual=True),
        _contest(
            20006,
            9001,
            "NFL Future Week",
            500,
            10000,
            20,
            23,
            start=(datetime.now(UTC) + timedelta(days=7)).isoformat(),
        ),
    ]
    _write_pq(stat / "dfs/contests_dk/season=2026.parquet", contests, _CONTEST_COLS)


def test_rake_summary_build_and_quality_report(tmp_path: Path) -> None:
    assert len(silver_dfs.SILVER_DFS_TABLE_NAMES) == 13
    assert silver_dfs.SILVER_DFS_TABLE_NAMES[-1] == "dfs_contest_rake_summary_2026"

    lake = store.LakeStore(tmp_path / "lake")
    _seed_minimal_lake(lake)
    summary = silver_dfs.build_silver_dfs_tables(lake)
    assert summary.published and summary.check_report.passed
    assert summary.table_rows["dfs_contest_rake_summary_2026"] == 2
    assert silver_dfs.verify_silver_dfs_tables(lake, deep=True) == (13, [])

    summary_df = pl.read_parquet(lake.silver_dir / "dfs" / "dfs_contest_rake_summary_2026.parquet")
    assert summary_df.height == 2
    rows_by_room = {r["room_label"]: r for r in summary_df.to_dicts()}
    cash, se = rows_by_room["cash"], rows_by_room["single_entry"]
    assert [cash[k] for k in ("format", "fee_bucket", "seat_bucket", "slate_type", "start_window")] == [
        "classic",
        "$1-5",
        "<50",
        "main",
        "early",
    ]
    assert cash["contest_count"] == 2 and cash["filled_rate"] == pytest.approx(0.5)
    assert cash["share_true_overlay"] == pytest.approx(0.5) and cash["mean_overlay_usd"] == pytest.approx(5.0)
    assert [se[k] for k in ("fee_bucket", "seat_bucket", "slate_type", "start_window")] == [
        "$16-33",
        "50-200",
        "non_main",
        "afternoon",
    ]
    assert se["median_effective_rake"] == pytest.approx(0.0)

    report = silver_dfs.load_dfs_quality_report(lake)
    assert report is not None
    summary_checks = [c for c in report.checks if c.name == "dfs_2026_room_fee_rake_summary"]
    assert len(summary_checks) == 1 and summary_checks[0].failure_count == 0 and len(summary_checks[0].sample_rows) == 3

    with connect_lake(lake.root_dir) as conn:
        res = run_read_only_query(
            conn, "SELECT room_label, contest_count FROM silver.dfs_contest_rake_summary_2026 ORDER BY room_label"
        )
        assert res.rows == (("cash", 2), ("single_entry", 1))
        assert silver_dfs.compute_2026_fill_and_rake_summary(conn).height == 2
        assert silver_dfs.compute_2026_room_fee_rake_summary(conn).height == 3

    assert audit_lake_vocabulary(lake.root_dir, schemas=("silver",), check_stale_baseline=False).passed
    assert audit_python_models().passed
    assert "dfs_contest_rake_summary_2026" in silver_dfs.render_silver_dfs_readme()
    repo_readme = Path(__file__).resolve().parents[1] / "nfl_lake" / "silver" / "dfs" / "README.md"
    assert silver_dfs.write_silver_dfs_readme(tmp_path / "README.md").read_bytes() == repo_readme.read_bytes()


def test_compute_2026_fill_and_rake_summary_empty_connection() -> None:
    con = duckdb.connect()
    try:
        assert silver_dfs.compute_2026_fill_and_rake_summary(con).height == 0
        assert silver_dfs.compute_2026_room_fee_rake_summary(con).height == 0
    finally:
        con.close()


def test_rake_summary_valid_rates_check_catches_invalid_rows() -> None:
    check = next(
        c for c in silver_dfs.build_silver_dfs_checks() if c.name == "dfs_contest_rake_summary_2026_valid_rates"
    )
    cols = (
        "format room_label fee_bucket seat_bucket slate_type start_window contest_count filled_rate "
        "mean_fill_ratio median_effective_rake p10_effective_rake share_under_5pct_rake share_true_overlay mean_overlay_usd"
    )
    vals = "'classic' 'cash' '$1-5' '<50' 'main' 'early' 2 0.5 0.8 0.1 0.02 0.2 0.1 5.0"
    valid = dict(zip(cols.split(), vals.split(), strict=True))
    lo = [("contest_count", 0), ("filled_rate", -0.01), ("share_under_5pct_rake", -0.05), ("mean_overlay_usd", -1.0)]
    hi = [("filled_rate", 1.01), ("mean_fill_ratio", 1.1), ("share_true_overlay", 1.5)]
    con = duckdb.connect()
    try:
        con.execute("CREATE SCHEMA silver_dfs")
        for row, expected_failures in [(valid, 0), *((valid | {col: str(val)}, 1) for col, val in (*lo, *hi))]:
            cols_sql = ", ".join(f"{val} AS {col}" for col, val in row.items())
            con.execute(f"CREATE OR REPLACE VIEW silver_dfs.dfs_contest_rake_summary_2026 AS SELECT {cols_sql}")
            outcome = run_checks(con, [check]).outcomes[0]
            assert outcome.failure_count == expected_failures and outcome.severity == "error"
    finally:
        con.close()


def test_projection_slate_reconciliation_handles_json_variants(tmp_path: Path) -> None:
    lake = store.LakeStore(tmp_path / "lake")
    _seed_minimal_lake(lake)
    assert silver_dfs.build_silver_dfs_tables(lake).published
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
        for table in silver_dfs.SILVER_DFS_TABLE_NAMES:
            pq = sql_path(lake.silver_dir / "dfs" / f"{table}.parquet")
            con.execute(f"CREATE OR REPLACE VIEW silver_dfs.{table} AS SELECT * FROM read_parquet('{pq}')")
        recon = next(
            o for o in silver_dfs.run_silver_dfs_checks(con, lake).outcomes if o.name == "dfs_bronze_row_reconciliation"
        )
        assert recon.failure_count == 1 and recon.sample_rows == [("projected_slates", 0, 4)]
    finally:
        con.close()


@pytest.mark.slow
def test_real_lake_statapi_overlay_parity() -> None:
    env_root = os.environ.get("NFL_LAKE_ROOT")
    root = Path(env_root) if env_root else Path(__file__).resolve().parents[2] / "nfl_data" / "data"
    summary_pq = root / "silver/dfs/dfs_contest_rake_summary_2026.parquet"
    quality_path = root / "manifest/dfs_quality_report.json"
    if not ((root / "silver/dfs/dfs_contest.parquet").is_file() and summary_pq.is_file() and quality_path.is_file()):
        pytest.skip("real nfl_data silver/dfs lake not present")

    published = pl.read_parquet(summary_pq)
    assert published.height > 0
    assert published.select((pl.col("contest_count") > 0).all()).item()
    assert published.select(pl.col("filled_rate").is_between(0.0, 1.0).all()).item()
    assert published.select(pl.col("share_under_5pct_rake").is_between(0.0, 1.0).all()).item()
    assert published.select(pl.col("share_true_overlay").is_between(0.0, 1.0).all()).item()

    with connect_lake(root) as conn:
        room_fee = silver_dfs.compute_2026_room_fee_rake_summary(conn)
    assert room_fee.height > 0

    checks = json.loads(quality_path.read_text(encoding="utf-8"))["checks"]
    entries = [c for c in checks if c["name"] == "dfs_2026_room_fee_rake_summary"]
    assert len(entries) == 1 and entries[0]["failure_count"] == 0

    live_by_key = {(r["format"], r["room_label"], r["fee_bucket"]): r for r in room_fee.iter_rows(named=True)}
    report_by_key = {(r["format"], r["room_label"], r["fee_bucket"]): r for r in entries[0]["sample_rows"]}
    assert set(live_by_key) == set(report_by_key)
    for key, live_row in live_by_key.items():
        rep_row = report_by_key[key]
        assert live_row["contest_count"] == rep_row["contest_count"] and live_row["contest_count"] > 0
        assert live_row["median_effective_rake"] == pytest.approx(rep_row["median_effective_rake"], abs=1e-6)
        assert live_row["share_under_5pct_rake"] == pytest.approx(rep_row["share_under_5pct_rake"], abs=1e-6)
        assert live_row["share_true_overlay"] == pytest.approx(rep_row["share_true_overlay"], abs=1e-6)

    published_classic = (
        published.filter(pl.col("format") == "classic")
        .with_columns(
            pl.when((pl.col("room_label") == "cash") & pl.col("fee_bucket").is_in(["$6-15", "$16-33"]))
            .then(pl.lit("$6-33"))
            .otherwise(pl.col("fee_bucket"))
            .alias("rolled_fee_bucket")
        )
        .group_by(["room_label", "rolled_fee_bucket"])
        .agg(pl.col("contest_count").sum().alias("n"))
    )
    published_counts = {
        ("classic", r["room_label"], r["rolled_fee_bucket"]): int(r["n"])
        for r in published_classic.iter_rows(named=True)
    }
    for key, live_row in live_by_key.items():
        if key[0] == "classic" and key in published_counts:
            assert published_counts[key] == live_row["contest_count"]
