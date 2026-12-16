"""Publish-time DuckDB and bronze-reconciliation checks for the `silver/dfs` layer."""

from __future__ import annotations

import json
import re
from collections.abc import Sequence
from compression import zstd
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import duckdb

from nfl_lake.platform.sql import resolve_max_threads, sql_path
from nfl_lake.platform.store import LakeStore
from nfl_lake.silver.dfs.lineups import CLASSIC_SLOTS, SHOWDOWN_SLOTS
from nfl_lake.silver.dfs.state import SILVER_DFS_TABLE_KEYS, bronze_stat_api_dir
from nfl_lake.silver.nfl.checks import CheckOutcome, CheckReport, CheckSeverity, DataCheck, run_checks

_PROJ_STATUS_HEAD_RE = re.compile(rb'^\s*\{\s*"projection_status"\s*:\s*"([^"\\]+)"\s*[,}]')
_SAL_SCOPE = "FROM silver_dfs.dfs_salary WHERE position != 'DST' AND salary >= 4000"
_LOCK_DIFF = (
    "at_slate_lock_projection IS NOT NULL AND final_pre_kickoff_projection IS NOT NULL "
    "AND abs(at_slate_lock_projection - final_pre_kickoff_projection) > 1e-6"
)
_MAX_TOTAL_OWNERSHIP_WITH_ROUNDING = 1.001


def _out_of_range_sql(column: str, *, max_val: float = 1.0) -> str:
    return f"({column} IS NOT NULL AND (NOT isfinite({column}) OR {column} < 0.0 OR {column} > {max_val}))"


def _sql_check(name: str, desc: str, query: str, severity: CheckSeverity = "error") -> DataCheck:
    return DataCheck(name, severity, desc, query)


_SQL_CHECKS: tuple[DataCheck, ...] = (
    _sql_check(
        "dfs_salary_gsis_resolution_floor",
        "Per slate (>=10 non-DST players with salary >= 4000), >=99% resolve to a non-null gsis_id.",
        f"WITH per_slate AS (SELECT slate_id, count(*) AS total_players, count(gsis_id) AS matched_players {_SAL_SCOPE}"
        " GROUP BY slate_id) SELECT slate_id, total_players, matched_players, round(matched_players * 1.0 / "
        "total_players, 4) AS match_rate FROM per_slate WHERE total_players >= 10 AND matched_players * 1.0 < "
        "0.99 * total_players ORDER BY match_rate ASC, slate_id",
    ),
    _sql_check(
        "dfs_salary_unresolved_players_warn",
        "Non-DST players with salary >= 4000 whose gsis_id did not resolve.",
        f"SELECT slate_id, slate_player_id, player_name, position, team, salary {_SAL_SCOPE} AND gsis_id IS NULL "
        "ORDER BY slate_id, salary DESC, player_name",
        "warn",
    ),
    _sql_check(
        "dfs_vendor_projection_lock_timestamp",
        "Every non-null at_slate_lock_projection has a source timestamp <= slate_start_time_utc.",
        "SELECT slate_id, slate_player_id, player_name, at_slate_lock_source_timestamp_utc, slate_start_time_utc "
        "FROM silver_dfs.dfs_vendor_projection WHERE at_slate_lock_projection IS NOT NULL AND ("
        "at_slate_lock_source_timestamp_utc IS NULL OR slate_start_time_utc IS NULL "
        "OR at_slate_lock_source_timestamp_utc > slate_start_time_utc)",
    ),
    _sql_check(
        "dfs_vendor_projection_lock_diff_sanity",
        "at_slate_lock_projection differs from final_pre_kickoff_projection for >0 late-game players "
        "and 0 slate-start players whose last update preceded kickoff.",
        f"WITH stats AS (SELECT count(*) AS total_rows, "
        f"count(*) FILTER (WHERE kickoff_utc > slate_start_time_utc AND {_LOCK_DIFF}) AS late_diff_count, "
        f"count(*) FILTER (WHERE kickoff_utc <= slate_start_time_utc AND has_update_history = true "
        f"AND last_update_time_utc <= kickoff_utc AND {_LOCK_DIFF}) AS start_diff_count "
        "FROM silver_dfs.dfs_vendor_projection) SELECT total_rows, late_diff_count, start_diff_count FROM stats "
        "WHERE total_rows > 0 AND (late_diff_count = 0 OR start_diff_count > 0)",
    ),
    _sql_check(
        "dfs_contest_lineup_files_reconcile",
        "Every contest with has_lineups=true has a lineup path and matching lineup_entry_count == entry_count.",
        "SELECT contest_id, entry_count, lineup_entry_count, complete_file, lineup_file_relative_path "
        "FROM silver_dfs.dfs_contest WHERE has_lineups = true AND (lineup_file_relative_path IS NULL "
        "OR lineup_entry_count IS NULL OR lineup_entry_count != entry_count)",
    ),
    _sql_check(
        "dfs_prelock_tables_no_outcome_columns",
        "Pre-lock tables dfs_salary and dfs_vendor_projection contain zero realized/outcome columns.",
        "SELECT table_name, column_name FROM duckdb_columns() WHERE schema_name = 'silver_dfs' "
        "AND table_name IN ('dfs_salary', 'dfs_vendor_projection') "
        "AND regexp_matches(lower(column_name), '^(realized_|actual_|fantasy_pts)')",
    ),
    _sql_check(
        "dfs_weather_precipitation_probability_range",
        "Every non-null dfs_weather.precipitation_probability is finite and normalized in [0, 1].",
        "SELECT game_id, weather_id, precipitation_probability FROM silver_dfs.dfs_weather "
        f"WHERE {_out_of_range_sql('precipitation_probability')}",
    ),
    _sql_check(
        "dfs_actual_ownership_range",
        f"Non-null actual_ownership is in [0, 1] and total_ownership is in [0, {_MAX_TOTAL_OWNERSHIP_WITH_ROUNDING}].",
        "SELECT contest_id, slate_player_id, slot, actual_ownership, total_ownership "
        f"FROM silver_dfs.dfs_actual_ownership WHERE {_out_of_range_sql('actual_ownership')} "
        f"OR {_out_of_range_sql('total_ownership', max_val=_MAX_TOTAL_OWNERSHIP_WITH_ROUNDING)}",
    ),
    _sql_check(
        "dfs_vendor_projection_ownership_range",
        "Non-null vendor at_slate_lock_projected_ownership and final_pre_kickoff_projected_ownership are finite and in [0, 1].",
        "SELECT slate_id, slate_player_id, at_slate_lock_projected_ownership, final_pre_kickoff_projected_ownership "
        "FROM silver_dfs.dfs_vendor_projection "
        f"WHERE {_out_of_range_sql('at_slate_lock_projected_ownership')} "
        f"OR {_out_of_range_sql('final_pre_kickoff_projected_ownership')}",
    ),
    _sql_check(
        "dfs_vendor_projection_ring_overflow_nulled",
        "at_slate_lock_ring_overflow is non-null and overflow rows have null lock timestamp and lock values.",
        "SELECT slate_id, slate_player_id, at_slate_lock_ring_overflow, at_slate_lock_source_timestamp_utc, "
        "at_slate_lock_projection, at_slate_lock_floor, at_slate_lock_ceiling, at_slate_lock_projected_ownership "
        "FROM silver_dfs.dfs_vendor_projection "
        "WHERE at_slate_lock_ring_overflow IS NULL OR (at_slate_lock_ring_overflow = true AND ("
        "at_slate_lock_source_timestamp_utc IS NOT NULL OR at_slate_lock_projection IS NOT NULL "
        "OR at_slate_lock_floor IS NOT NULL OR at_slate_lock_ceiling IS NOT NULL "
        "OR at_slate_lock_projected_ownership IS NOT NULL))",
    ),
    _sql_check(
        "dfs_contest_lineup_score_integrity_valid",
        "Contest lineup score integrity fields are consistent, bounded, and null when ungradable.",
        "SELECT contest_id, has_lineups, lineup_score_integrity_ok, median_lineup_point_diff, pct_lineups_off_gt_2p5 "
        "FROM silver_dfs.dfs_contest "
        "WHERE (lineup_score_integrity_ok IS NULL) != (median_lineup_point_diff IS NULL) "
        "OR (lineup_score_integrity_ok IS NULL) != (pct_lineups_off_gt_2p5 IS NULL) "
        "OR (NOT coalesce(has_lineups, false) AND lineup_score_integrity_ok IS NOT NULL) "
        "OR (median_lineup_point_diff IS NOT NULL "
        "AND (NOT isfinite(median_lineup_point_diff) OR median_lineup_point_diff < 0.0)) "
        "OR (pct_lineups_off_gt_2p5 IS NOT NULL "
        "AND (NOT isfinite(pct_lineups_off_gt_2p5) OR pct_lineups_off_gt_2p5 < 0.0 OR pct_lineups_off_gt_2p5 > 1.0)) "
        "OR (lineup_score_integrity_ok = true "
        "AND (median_lineup_point_diff > 2.5 OR pct_lineups_off_gt_2p5 > 0.05))",
    ),
    _sql_check(
        "dfs_slate_quarantine_columns_valid",
        "Slate quarantine columns are non-null where required and consistent with matched game weeks.",
        "SELECT slate_id, game_count, week_span, max_game_week, is_in_game, is_preseason, all_games_matched_reg_post "
        "FROM silver_dfs.dfs_slate "
        "WHERE is_in_game IS NULL OR is_preseason IS NULL OR all_games_matched_reg_post IS NULL "
        "OR week_span IS NULL OR week_span < 0 "
        "OR (week_span = 0 AND max_game_week IS NOT NULL) "
        "OR (week_span > 0 AND max_game_week IS NULL) "
        "OR (all_games_matched_reg_post = true "
        "AND (coalesce(game_count, 0) <= 0 OR week_span <= 0 OR max_game_week IS NULL))",
    ),
)

_BRONZE_RECON_SPECS: tuple[tuple[str, str, str, str | tuple[str, ...]], ...] = (
    ("contest_payouts", "dfs_contest_payout", "count(*)", "dfs/contest_payouts_dk/*.parquet"),
    ("contests", "dfs_contest", "count(*)", "dfs/contests_dk/*.parquet"),
    ("game_lines", "dfs_game_line", "count(*)", "nfl/game_lines/*.parquet"),
    (
        "lineup_contests",
        "dfs_contest WHERE has_lineups = true",
        "count(DISTINCT contest_id)",
        "dfs/contest_lineups_dk/*.parquet",
    ),
    (
        "ownership_contests",
        "dfs_actual_ownership",
        "count(DISTINCT contest_id)",
        ("dfs/contest_ownership_dk/*.parquet", "dfs/contest_lineups_dk/*.parquet"),
    ),
    ("projected_slates", "dfs_vendor_projection", "count(DISTINCT slate_id)", "dfs/projections_dk_2026"),
    ("prop_rows", "dfs_props_consensus", "count(*)", "nfl/game_player_props/*.parquet"),
    ("slates", "dfs_slate", "count(*)", "dfs/slates_dk.parquet"),
    ("weather_rows", "dfs_weather", "count(*)", "nfl/game_weathers/*.parquet"),
)


def good_parquet_paths(connection: duckdb.DuckDBPyConnection, paths: Sequence[Path]) -> list[Path]:
    """Return parquet files that have at least one readable non-root column."""
    good: list[Path] = []
    for path in sorted(paths):
        if path.is_file():
            try:
                if connection.execute(f"DESCRIBE SELECT * FROM read_parquet('{sql_path(path)}')").fetchall():
                    good.append(path)
            except duckdb.Error:
                continue
    return good


def read_good_parquets_sql(connection: duckdb.DuckDBPyConnection, paths: Sequence[Path]) -> str | None:
    """Return a DuckDB `read_parquet([...], union_by_name=true)` SQL expression skipping 0-column stubs."""
    good = good_parquet_paths(connection, paths)
    return f"read_parquet([{', '.join(f"'{sql_path(p)}'" for p in good)}], union_by_name=true)" if good else None


def build_silver_dfs_checks() -> tuple[DataCheck, ...]:
    """Return all SQL DuckDB checks gating publication of `silver_dfs.*` tables."""
    unique = (
        _sql_check(
            f"dfs_{table}_unique_non_null_key",
            f"Every {table} row has a unique non-null ({', '.join(keys)}).",
            f"SELECT {', '.join(keys)}, count(*) AS row_count FROM silver_dfs.{table} "
            f"GROUP BY {', '.join(str(i) for i in range(1, len(keys) + 1))} "
            f"HAVING {' OR '.join(f'{c} IS NULL' for c in keys)} OR count(*) > 1",
        )
        for table, keys in SILVER_DFS_TABLE_KEYS.items()
    )
    return (*unique, *_SQL_CHECKS)


def _scalar_int(con: duckdb.DuckDBPyConnection, sql: str) -> int:
    return int(con.execute(sql).fetchall()[0][0])


def _is_available_projection_slate(path: Path) -> bool:
    with zstd.open(path, "rb") as stream:
        head = stream.read(512)
    if (match := _PROJ_STATUS_HEAD_RE.match(head)) is not None:
        return match.group(1) == b"available"
    return json.loads(zstd.decompress(path.read_bytes())).get("projection_status") == "available"


def _count_available_projection_slates(proj_dir: Path) -> int:
    paths = sorted(proj_dir.glob("*.json.zst")) if proj_dir.is_dir() else []
    if len(paths) < 4:
        return sum(_is_available_projection_slate(p) for p in paths)
    workers = resolve_max_threads(len(paths), default_cap=16)
    if workers == 1:
        return sum(_is_available_projection_slate(p) for p in paths)
    with ThreadPoolExecutor(max_workers=workers) as pool:
        return sum(pool.map(_is_available_projection_slate, paths))


def _bronze_ownership_contests_count(con: duckdb.DuckDBPyConnection, stat_dir: Path, sources: tuple[str, ...]) -> int:
    own_sql = read_good_parquets_sql(con, sorted(stat_dir.glob(sources[0])))
    lu_paths = good_parquet_paths(con, sorted(stat_dir.glob(sources[1])))
    parts: list[str] = []
    if own_sql is not None:
        parts.append(
            f"SELECT DISTINCT CAST(contest_id AS VARCHAR) AS contest_id FROM {own_sql} WHERE contest_id IS NOT NULL"
        )
    all_slots = (*CLASSIC_SLOTS, *SHOWDOWN_SLOTS)
    for lu_path in lu_paths:
        cols = {
            str(row[0]) for row in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{sql_path(lu_path)}')").fetchall()
        }
        slots = [slot for slot in all_slots if slot in cols]
        if not slots or "contest_id" not in cols:
            continue
        slot_list = ", ".join(f'CAST(lu."{slot}" AS BIGINT)' for slot in slots)
        parts.append(
            "SELECT DISTINCT u.contest_id FROM ("
            f"SELECT CAST(lu.contest_id AS VARCHAR) AS contest_id, UNNEST([{slot_list}]) AS exp_id "
            f"FROM read_parquet('{sql_path(lu_path)}') lu WHERE lu.contest_id IS NOT NULL"
            ") u "
            "INNER JOIN silver_dfs.dfs_contest cf ON cf.contest_id = u.contest_id "
            "INNER JOIN silver_dfs.dfs_salary sal "
            "ON sal.slate_id = cf.slate_id AND sal.operator_player_export_id = CAST(u.exp_id AS VARCHAR) "
            "WHERE u.exp_id IS NOT NULL AND u.exp_id > 0 "
            "AND cf.has_lineups = true AND cf.entry_count > 0 "
            "AND sal.slate_player_id IS NOT NULL"
        )
    if not parts:
        return 0
    return _scalar_int(con, f"SELECT count(DISTINCT contest_id) FROM ({' UNION '.join(parts)})")


def _bronze_count(con: duckdb.DuckDBPyConnection, stat_dir: Path, source: str | tuple[str, ...], expr: str) -> int:
    if isinstance(source, tuple):
        return _bronze_ownership_contests_count(con, stat_dir, source)
    if source.endswith(".parquet"):
        read_sql = read_good_parquets_sql(con, sorted(stat_dir.glob(source)))
        return _scalar_int(con, f"SELECT {expr} FROM {read_sql}") if read_sql else 0
    return _count_available_projection_slates(stat_dir / source)


def run_silver_dfs_checks(
    connection: duckdb.DuckDBPyConnection,
    lake: LakeStore | None = None,
    *,
    include_bronze_reconciliation: bool = True,
) -> CheckReport:
    """Run all SQL, lineup-file, and bronze-reconciliation checks for `silver_dfs.*`."""
    outcomes = list(run_checks(connection, build_silver_dfs_checks()).outcomes)
    if lake is not None and include_bronze_reconciliation:
        rows = connection.execute(
            "SELECT contest_id, lineup_file_relative_path FROM silver_dfs.dfs_contest WHERE has_lineups = true"
        ).fetchall()
        exists_cache: dict[str, bool] = {}
        missing: list[tuple[str, str]] = []
        for contest_id, rel_path in rows:
            rel_str = str(rel_path or "")
            if not rel_str:
                missing.append((str(contest_id), rel_str))
                continue
            exists = exists_cache.get(rel_str)
            if exists is None:
                exists = (lake.root_dir / rel_str).is_file()
                exists_cache[rel_str] = exists
            if not exists:
                missing.append((str(contest_id), rel_str))
        outcomes.append(
            CheckOutcome(
                "dfs_contest_lineup_files_exist",
                "error",
                "Every lineup_file_relative_path on has_lineups=true contests exists on disk.",
                len(missing),
                ["contest_id", "lineup_file_relative_path"],
                missing[:5],
            )
        )
        stat_dir = bronze_stat_api_dir(lake)
        mismatches = (
            [
                (m, s, b)
                for m, tbl, expr, src in _BRONZE_RECON_SPECS
                if (s := _scalar_int(connection, f"SELECT {expr} FROM silver_dfs.{tbl}"))
                != (b := _bronze_count(connection, stat_dir, src, expr))
            ]
            if stat_dir.is_dir()
            else []
        )
        outcomes.append(
            CheckOutcome(
                "dfs_bronze_row_reconciliation",
                "error",
                "Reconcile silver/dfs table and distinct counts against bronze/stat_api files.",
                len(mismatches),
                ["metric", "silver_count", "bronze_count"],
                mismatches[:5],
            )
        )
    return CheckReport(outcomes=outcomes)
