"""Publish-time DuckDB and bronze-reconciliation checks for the `silver/dfs` layer."""

from __future__ import annotations

import json
from collections.abc import Sequence
from compression import zstd
from pathlib import Path

import duckdb

from nfl_lake.platform.sql import sql_path
from nfl_lake.platform.store import LakeStore
from nfl_lake.silver.dfs.rake_analysis import compute_2026_room_fee_rake_summary
from nfl_lake.silver.dfs.state import SILVER_DFS_TABLE_KEYS, bronze_stat_api_dir
from nfl_lake.silver.nfl.checks import CheckOutcome, CheckReport, DataCheck, run_checks


def good_parquet_paths(connection: duckdb.DuckDBPyConnection, paths: Sequence[Path]) -> list[Path]:
    """Return parquet files that have at least one readable non-root column."""
    good: list[Path] = []
    for path in sorted(paths):
        if not path.is_file():
            continue
        try:
            cols = connection.execute(f"DESCRIBE SELECT * FROM read_parquet('{sql_path(path)}')").fetchall()
        except duckdb.Error:
            continue
        if cols:
            good.append(path)
    return good


def read_good_parquets_sql(connection: duckdb.DuckDBPyConnection, paths: Sequence[Path]) -> str | None:
    """Return a DuckDB `read_parquet([...], union_by_name=true)` SQL expression skipping 0-column stubs."""
    good = good_parquet_paths(connection, paths)
    if not good:
        return None
    quoted = ", ".join(f"'{sql_path(path)}'" for path in good)
    return f"read_parquet([{quoted}], union_by_name=true)"


def _build_unique_key_check(name: str, schema_table: str, key_columns: tuple[str, ...]) -> DataCheck:
    cols = ", ".join(key_columns)
    group_by = ", ".join(str(idx) for idx in range(1, len(key_columns) + 1))
    null_guard = " OR ".join(f"{col} IS NULL" for col in key_columns)
    table = schema_table.split(".", 1)[1]
    return DataCheck(
        name=name,
        severity="error",
        description=f"Every {table} row has a unique non-null ({cols}).",
        query=(
            f"SELECT {cols}, count(*) AS row_count FROM {schema_table} "
            f"GROUP BY {group_by} HAVING {null_guard} OR count(*) > 1"
        ),
    )


def build_silver_dfs_checks() -> tuple[DataCheck, ...]:
    """Return all SQL DuckDB checks gating publication of `silver_dfs.*` tables."""
    unique_checks = tuple(
        _build_unique_key_check(f"dfs_{table}_unique_non_null_key", f"silver_dfs.{table}", keys)
        for table, keys in SILVER_DFS_TABLE_KEYS.items()
    )
    return (
        *unique_checks,
        DataCheck(
            name="dfs_salary_gsis_resolution_floor",
            severity="error",
            description="Per slate (>=10 non-DST players with salary >= 4000), >=99% resolve to a non-null gsis_id.",
            query=(
                "WITH per_slate AS ("
                "  SELECT slate_id, count(*) AS total_players, "
                "         count(gsis_id) AS matched_players "
                "  FROM silver_dfs.dfs_salary "
                "  WHERE position != 'DST' AND salary >= 4000 "
                "  GROUP BY slate_id"
                ") "
                "SELECT slate_id, total_players, matched_players, "
                "       round(matched_players * 1.0 / total_players, 4) AS match_rate "
                "FROM per_slate "
                "WHERE total_players >= 10 AND matched_players * 1.0 < 0.99 * total_players "
                "ORDER BY match_rate ASC, slate_id"
            ),
        ),
        DataCheck(
            name="dfs_salary_unresolved_players_warn",
            severity="warn",
            description="Non-DST players with salary >= 4000 whose gsis_id did not resolve.",
            query=(
                "SELECT slate_id, slate_player_id, player_name, position, team, salary "
                "FROM silver_dfs.dfs_salary "
                "WHERE position != 'DST' AND salary >= 4000 AND gsis_id IS NULL "
                "ORDER BY slate_id, salary DESC, player_name"
            ),
        ),
        DataCheck(
            name="dfs_vendor_projection_lock_timestamp",
            severity="error",
            description="Every non-null at_slate_lock_projection has a source timestamp <= slate_start_time_utc.",
            query=(
                "SELECT slate_id, slate_player_id, player_name, "
                "       at_slate_lock_source_timestamp_utc, slate_start_time_utc "
                "FROM silver_dfs.dfs_vendor_projection "
                "WHERE at_slate_lock_projection IS NOT NULL "
                "  AND (at_slate_lock_source_timestamp_utc IS NULL "
                "       OR slate_start_time_utc IS NULL "
                "       OR at_slate_lock_source_timestamp_utc > slate_start_time_utc)"
            ),
        ),
        DataCheck(
            name="dfs_vendor_projection_lock_diff_sanity",
            severity="error",
            description=(
                "at_slate_lock_projection differs from final_pre_kickoff_projection for >0 late-game players "
                "and 0 slate-start players whose last update preceded kickoff."
            ),
            query=(
                "WITH stats AS ("
                "  SELECT count(*) AS total_rows, "
                "         count(*) FILTER ("
                "             WHERE kickoff_utc > slate_start_time_utc "
                "               AND at_slate_lock_projection IS NOT NULL "
                "               AND final_pre_kickoff_projection IS NOT NULL "
                "               AND abs(at_slate_lock_projection - final_pre_kickoff_projection) > 1e-6"
                "         ) AS late_diff_count, "
                "         count(*) FILTER ("
                "             WHERE kickoff_utc <= slate_start_time_utc "
                "               AND has_update_history = true "
                "               AND last_update_time_utc <= kickoff_utc "
                "               AND at_slate_lock_projection IS NOT NULL "
                "               AND final_pre_kickoff_projection IS NOT NULL "
                "               AND abs(at_slate_lock_projection - final_pre_kickoff_projection) > 1e-6"
                "         ) AS start_diff_count "
                "  FROM silver_dfs.dfs_vendor_projection"
                ") "
                "SELECT total_rows, late_diff_count, start_diff_count "
                "FROM stats "
                "WHERE total_rows > 0 AND (late_diff_count = 0 OR start_diff_count > 0)"
            ),
        ),
        DataCheck(
            name="dfs_contest_lineup_files_reconcile",
            severity="error",
            description="Every contest with has_lineups=true has a lineup path and matching lineup_entry_count == entry_count.",
            query=(
                "SELECT contest_id, entry_count, lineup_entry_count, complete_file, lineup_file_relative_path "
                "FROM silver_dfs.dfs_contest "
                "WHERE has_lineups = true "
                "  AND (lineup_file_relative_path IS NULL "
                "       OR lineup_entry_count IS NULL "
                "       OR lineup_entry_count != entry_count)"
            ),
        ),
        DataCheck(
            name="dfs_prelock_tables_no_outcome_columns",
            severity="error",
            description="Pre-lock tables dfs_salary and dfs_vendor_projection contain zero realized/outcome columns.",
            query=(
                "SELECT table_name, column_name "
                "FROM duckdb_columns() "
                "WHERE schema_name = 'silver_dfs' "
                "  AND table_name IN ('dfs_salary', 'dfs_vendor_projection') "
                "  AND regexp_matches(lower(column_name), '^(realized_|actual_|fantasy_pts)')"
            ),
        ),
        DataCheck(
            name="dfs_contest_rake_summary_2026_valid_rates",
            severity="error",
            description="Every dfs_contest_rake_summary_2026 row has positive count and valid rates in [0, 1].",
            query=(
                "SELECT format, room_label, fee_bucket, seat_bucket, slate_type, start_window, "
                "       contest_count, filled_rate, mean_fill_ratio, share_under_5pct_rake, share_true_overlay "
                "FROM silver_dfs.dfs_contest_rake_summary_2026 "
                "WHERE contest_count <= 0 "
                "   OR filled_rate < 0.0 OR filled_rate > 1.0 "
                "   OR mean_fill_ratio < 0.0 OR mean_fill_ratio > 1.0 "
                "   OR share_under_5pct_rake < 0.0 OR share_under_5pct_rake > 1.0 "
                "   OR share_true_overlay < 0.0 OR share_true_overlay > 1.0 "
                "   OR mean_overlay_usd < 0.0"
            ),
        ),
    )


def _check_lineup_paths_exist(connection: duckdb.DuckDBPyConnection, lake: LakeStore) -> CheckOutcome:
    rows = connection.execute(
        "SELECT contest_id, lineup_file_relative_path FROM silver_dfs.dfs_contest WHERE has_lineups = true"
    ).fetchall()
    missing: list[tuple[str, str]] = []
    for contest_id, rel_path in rows:
        if not rel_path or not (lake.root_dir / str(rel_path)).is_file():
            missing.append((str(contest_id), str(rel_path)))
    return CheckOutcome(
        name="dfs_contest_lineup_files_exist",
        severity="error",
        description="Every lineup_file_relative_path on has_lineups=true contests exists on disk.",
        failure_count=len(missing),
        columns=["contest_id", "lineup_file_relative_path"],
        sample_rows=missing[:5],
    )


def _parquet_count(connection: duckdb.DuckDBPyConnection, paths: Sequence[Path], expr: str = "count(*)") -> int:
    read_sql = read_good_parquets_sql(connection, paths)
    if read_sql is None:
        return 0
    return int(connection.execute(f"SELECT {expr} FROM {read_sql}").fetchall()[0][0])


def _count_available_projection_slates(proj_dir: Path) -> int:
    if not proj_dir.is_dir():
        return 0
    available = 0
    for path in sorted(proj_dir.glob("*.json.zst")):
        payload = json.loads(zstd.decompress(path.read_bytes()))
        if payload.get("projection_status") == "available":
            available += 1
    return available


def _check_bronze_reconciliation(connection: duckdb.DuckDBPyConnection, lake: LakeStore) -> CheckOutcome:
    stat_dir = bronze_stat_api_dir(lake)
    if not stat_dir.is_dir():
        return CheckOutcome(
            name="dfs_bronze_row_reconciliation",
            severity="error",
            description="Reconcile silver/dfs table and distinct counts against bronze/stat_api files.",
            failure_count=0,
            columns=["metric", "silver_count", "bronze_count"],
            sample_rows=[],
        )

    lineup_dir = stat_dir / "dfs" / "contest_lineups_dk"
    bronze_lineup_files = len(list(lineup_dir.rglob("*.csv.zst"))) if lineup_dir.is_dir() else 0

    bronze_metrics = {
        "slates": _parquet_count(connection, [stat_dir / "dfs" / "slates_dk.parquet"]),
        "contests": _parquet_count(connection, sorted((stat_dir / "dfs" / "contests_dk").glob("*.parquet"))),
        "contest_payouts": _parquet_count(
            connection, sorted((stat_dir / "dfs" / "contest_payouts_dk").glob("*.parquet"))
        ),
        "lineup_files": bronze_lineup_files,
        "ownership_contests": _parquet_count(
            connection,
            sorted((stat_dir / "dfs" / "contest_ownership_dk").glob("*.parquet")),
            "count(DISTINCT contest_id)",
        ),
        "projected_slates": _count_available_projection_slates(stat_dir / "dfs" / "projections_dk_2026"),
        "prop_rows": _parquet_count(connection, sorted((stat_dir / "nfl" / "game_player_props").glob("*.parquet"))),
        "game_lines": _parquet_count(connection, sorted((stat_dir / "nfl" / "game_lines").glob("*.parquet"))),
        "weather_rows": _parquet_count(connection, sorted((stat_dir / "nfl" / "game_weathers").glob("*.parquet"))),
    }

    silver_metrics = {
        "slates": int(connection.execute("SELECT count(*) FROM silver_dfs.dfs_slate").fetchall()[0][0]),
        "contests": int(connection.execute("SELECT count(*) FROM silver_dfs.dfs_contest").fetchall()[0][0]),
        "contest_payouts": int(
            connection.execute("SELECT count(*) FROM silver_dfs.dfs_contest_payout").fetchall()[0][0]
        ),
        "lineup_files": int(
            connection.execute("SELECT count(*) FROM silver_dfs.dfs_contest WHERE has_lineups = true").fetchall()[0][0]
        ),
        "ownership_contests": int(
            connection.execute("SELECT count(DISTINCT contest_id) FROM silver_dfs.dfs_actual_ownership").fetchall()[0][
                0
            ]
        ),
        "projected_slates": int(
            connection.execute("SELECT count(DISTINCT slate_id) FROM silver_dfs.dfs_vendor_projection").fetchall()[0][0]
        ),
        "prop_rows": int(connection.execute("SELECT count(*) FROM silver_dfs.dfs_props_consensus").fetchall()[0][0]),
        "game_lines": int(connection.execute("SELECT count(*) FROM silver_dfs.dfs_game_line").fetchall()[0][0]),
        "weather_rows": int(connection.execute("SELECT count(*) FROM silver_dfs.dfs_weather").fetchall()[0][0]),
    }

    mismatches = [
        (metric, silver_metrics[metric], bronze_metrics[metric])
        for metric in sorted(bronze_metrics)
        if silver_metrics[metric] != bronze_metrics[metric]
    ]
    return CheckOutcome(
        name="dfs_bronze_row_reconciliation",
        severity="error",
        description="Reconcile silver/dfs table and distinct counts against bronze/stat_api files.",
        failure_count=len(mismatches),
        columns=["metric", "silver_count", "bronze_count"],
        sample_rows=mismatches[:5],
    )


def _build_room_fee_summary_outcome(connection: duckdb.DuckDBPyConnection) -> CheckOutcome:
    summary_df = compute_2026_room_fee_rake_summary(connection)
    return CheckOutcome(
        name="dfs_2026_room_fee_rake_summary",
        severity="warn",
        description="2026 guaranteed completed contest room x fee-bucket fill and effective-rake summary.",
        failure_count=0,
        columns=list(summary_df.columns),
        sample_rows=[tuple(row) for row in summary_df.iter_rows()],
    )


def run_silver_dfs_checks(
    connection: duckdb.DuckDBPyConnection,
    lake: LakeStore | None = None,
    *,
    include_bronze_reconciliation: bool = True,
) -> CheckReport:
    """Run all SQL, lineup-file, and bronze-reconciliation checks for `silver_dfs.*`."""
    report = run_checks(connection, build_silver_dfs_checks())
    outcomes = list(report.outcomes)
    if lake is not None:
        outcomes.append(_check_lineup_paths_exist(connection, lake))
        if include_bronze_reconciliation:
            outcomes.append(_check_bronze_reconciliation(connection, lake))
    outcomes.append(_build_room_fee_summary_outcome(connection))
    return CheckReport(outcomes=outcomes)
