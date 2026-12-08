"""Tests and offline AST/SQL rules for `nfl_lake.platform.clock.DecisionClock`."""

from __future__ import annotations

import ast
import json
import re
import threading
from compression import zstd
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import polars as pl
import pytest

import nfl_lake
from nfl_lake.gold.features.builder import build_feature_tables
from nfl_lake.gold.market_signals import build_market_signals_tables
from nfl_lake.gold.projections.builder import build_projection_tables
from nfl_lake.gold.projections.comparison import compare_lake_vs_vendor_projections
from nfl_lake.platform.clock import (
    CompletedWeekCutoff,
    LateSwapCutoff,
    PerGameKickoffCutoff,
    SlateLockCutoff,
    as_of_polars_expr,
    as_of_predicate_sql,
    latest_as_of_sql,
    parse_strict_utc,
)
from nfl_lake.platform.sql import ExecutionBudget, open_utc_duckdb, use_execution_budget
from nfl_lake.platform.store import LakeStore
from nfl_lake.silver.dfs import (
    build_silver_dfs_tables,
    compute_2026_fill_and_rake_summary,
    compute_2026_room_fee_rake_summary,
)
from nfl_lake.silver.markets import build_silver_markets_tables
from tests.test_silver_markets import BUF_NE_KICKOFF, bovada_event, bovada_ou, seed_silver_nfl

_HARDCODED_TIMESTAMPTZ_RE = re.compile(r"TIMESTAMPTZ\s+'20\d\d-", re.IGNORECASE)
_FAIL_OPEN_COALESCE_RE = re.compile(
    r"COALESCE\s*\([^)]*(?:captured_at_utc|recorded_at_utc|as_of_utc|start_time_utc|kickoff_utc|"
    r"slate_start_time_utc|last_update_time_utc|modified_utc)[^)]*(?:<=|<|>=|>)[^)]*,\s*TRUE\s*\)",
    re.IGNORECASE,
)
_FAIL_OPEN_IS_NULL_RE = re.compile(
    r"\bIS\s+NULL\s+OR\s+[^)]*(?:captured_at_utc|recorded_at_utc|as_of_utc|"
    r"start_time_utc|kickoff_utc|slate_start_time_utc|last_update_time_utc)\s*(?:<=|<)",
    re.IGNORECASE,
)
_GOVERNED_TS_NAMES = (
    r"captured_at_utc|recorded_at_utc|as_of_utc|at_slate_lock_source_timestamp_utc|"
    r"last_update_time_utc|start_time_utc|kickoff_utc|snapshot_utc|"
    r"injury_report_modified_utc|slate_start_time_utc|projection_as_of_utc"
)
_GOVERNED_TS_SQL_RE = re.compile(
    rf"(?:\b(?:{_GOVERNED_TS_NAMES})\b\s*(?:<=|>=|<|>)"
    rf"|(?:<=|>=|<|>)\s*\b(?:{_GOVERNED_TS_NAMES})\b)"
)
_GOVERNED_AST_VARS = frozenset(
    {
        "captured_at_utc",
        "recorded_at_utc",
        "as_of_utc",
        "at_slate_lock_source_timestamp_utc",
        "last_update_time_utc",
        "start_time_utc",
        "kickoff_utc",
        "snapshot_utc",
        "injury_report_modified_utc",
        "slate_start_time_utc",
        "projection_as_of_utc",
        "ca_c",
        "lu_c",
        "ts_col",
        "ko_c",
        "_hts",
    }
)
_GOVERNED_QUERY_MODULES = frozenset(
    {
        "silver/markets/builder.py",
        "gold/market_signals/builder.py",
        "silver/dfs/builder.py",
        "silver/dfs/rake_analysis.py",
        "gold/features/builder.py",
        "gold/projections/builder.py",
    }
)
_FAIL_OPEN_SQL_EXEMPTIONS: dict[tuple[str, str], str] = {
    ("platform/clock.py", "as_of_predicate_sql"): "Implements explicit allow_null_timestamp=True opt-in predicate.",
    (
        "silver/markets/checks.py",
        "build_silver_markets_checks",
    ): "Negative publish-time check asserting is_pre_kickoff=true has non-null kickoff < captured.",
}
_GOVERNED_TS_SQL_EXEMPTIONS: dict[tuple[str, str], str] = {
    ("platform/clock.py", "PerGameKickoffCutoff"): "Public docstring illustrating timestamp < kickoff_utc.",
    ("platform/clock.py", "as_of_predicate_sql"): "Authoritative DecisionClock SQL predicate builder.",
    (
        "silver/markets/checks.py",
        "build_silver_markets_checks",
    ): "Negative publish-time check detecting post-kickoff rows marked is_pre_kickoff=true.",
    (
        "silver/dfs/checks.py",
        "<module>",
    ): "Negative publish-time checks detecting at_slate_lock_source_timestamp_utc > slate_start_time_utc and lock diffs.",
    (
        "gold/market_signals/builder.py",
        "build_market_signals_checks",
    ): "Negative publish-time check detecting latest_captured_at_utc >= kickoff_utc.",
    (
        "gold/projections/builder.py",
        "build_projection_validation_checks",
    ): "Negative publish-time check detecting projection_as_of_utc >= kickoff_utc.",
    (
        "gold/features/builder.py",
        "_build_team_game_features_table",
    ): "Historical ASOF rolling join comparing prior game kickoff_utc < sched.kickoff_utc.",
    (
        "gold/features/builder.py",
        "_build_player_game_features_table",
    ): "Historical ASOF rolling join comparing prior game kickoff_utc < c.kickoff_utc.",
    (
        "gold/features/builder.py",
        "_average_of_the_last_16_games_sql",
    ): "Feature validation check comparing prior played game kickoff_utc < feature_row.kickoff_utc.",
    (
        "gold/features/builder.py",
        "_projected_quarterbacks_last_games_sql",
    ): "Feature validation check comparing prior played QB game kickoff_utc < feature_row.kickoff_utc.",
    (
        "gold/features/builder.py",
        "_game_columns_emptied_before",
    ): "Before-kickoff rebuild test slice helper filtering kickoff_utc >= first_kickoff.",
    (
        "gold/features/builder.py",
        "_write_core_as_it_stood_before",
    ): "Before-kickoff rebuild test slice helper filtering kickoff_utc < first_kickoff.",
    (
        "gold/features/builder.py",
        "_differences_from_rebuilds_sql",
    ): "Before-kickoff rebuild diff helper filtering kickoff_utc < first_kickoff.",
    (
        "silver/nfl/core.py",
        "_build_game_depth_chart_table",
    ): "As-of snapshot join requiring snapshot_utc < kickoff_utc.",
    (
        "silver/nfl/checks.py",
        "build_silver_nfl_view_checks",
    ): "Anchor check anchor_5_depth_chart_asof verifying snapshot_utc < kickoff_utc.",
}


def _iter_scoped_nodes(node: ast.AST, scope: str = "<module>") -> list[tuple[str, ast.AST]]:
    collected: list[tuple[str, ast.AST]] = [(scope, node)]
    if isinstance(node, ast.JoinedStr):
        for part in node.values:
            if isinstance(part, ast.FormattedValue):
                collected.extend(_iter_scoped_nodes(part.value, scope))
        return collected
    next_scope = (
        node.name
        if scope == "<module>" and isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))
        else scope
    )
    for child in ast.iter_child_nodes(node):
        collected.extend(_iter_scoped_nodes(child, next_scope))
    return collected


def _is_hardcoded_year_datetime_call(node: ast.Call) -> bool:
    func = node.func
    is_datetime = (isinstance(func, ast.Name) and func.id == "datetime") or (
        isinstance(func, ast.Attribute) and func.attr == "datetime"
    )
    if not is_datetime:
        return False
    year_arg = node.args[0] if node.args else next((kw.value for kw in node.keywords if kw.arg == "year"), None)
    return isinstance(year_arg, ast.Constant) and isinstance(year_arg.value, int) and 2020 <= year_arg.value <= 2029


def _is_fail_open_fill_null_true(node: ast.Call) -> bool:
    if not (isinstance(node.func, ast.Attribute) and node.func.attr == "fill_null"):
        return False
    if node.args and isinstance(node.args[0], ast.Constant) and node.args[0].value is True:
        return True
    return any(
        kw.arg == "value" and isinstance(kw.value, ast.Constant) and kw.value.value is True for kw in node.keywords
    )


def _contains_is_null_bitor(node: ast.BinOp) -> bool:
    if not isinstance(node.op, ast.BitOr):
        return False
    has_is_null = False
    has_governed = False
    for child in ast.walk(node):
        if isinstance(child, ast.Attribute) and child.attr == "is_null":
            has_is_null = True
        if isinstance(child, ast.Constant) and child.value in _GOVERNED_AST_VARS | {"is_pre_kickoff"}:
            has_governed = True
    return has_is_null and has_governed


def _compare_uses_governed_var(source: str, node: ast.Compare) -> bool:
    if not any(isinstance(op, (ast.Lt, ast.LtE, ast.Gt, ast.GtE)) for op in node.ops):
        return False
    segment = ast.get_source_segment(source, node) or ""
    return any(re.search(rf"\b{re.escape(name)}\b", segment) for name in _GOVERNED_AST_VARS)


def _imports_clock(tree: ast.AST) -> bool:
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and (node.module or "").endswith("platform.clock"):
            return True
        if isinstance(node, ast.Import) and any(alias.name.endswith("platform.clock") for alias in node.names):
            return True
    return False


def find_decision_clock_violations(source: str, rel_path: str) -> list[tuple[int, str]]:
    """Return `(lineno, rule_code)` for DecisionClock hygiene violations in a module source."""
    tree = ast.parse(source)
    findings: list[tuple[int, str]] = []

    for scope, node in _iter_scoped_nodes(tree):
        text: str | None = None
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            text = node.value
        elif isinstance(node, ast.JoinedStr):
            parts = [
                part.value if isinstance(part, ast.Constant) and isinstance(part.value, str) else "{expr}"
                for part in node.values
            ]
            text = "".join(parts)

        if text is not None:
            if _HARDCODED_TIMESTAMPTZ_RE.search(text):
                findings.append((node.lineno, "hardcoded_timestamptz"))
            if (rel_path, scope) not in _FAIL_OPEN_SQL_EXEMPTIONS and (
                _FAIL_OPEN_COALESCE_RE.search(text) or _FAIL_OPEN_IS_NULL_RE.search(text)
            ):
                findings.append((node.lineno, "fail_open_sql"))
            if (rel_path, scope) not in _GOVERNED_TS_SQL_EXEMPTIONS and _GOVERNED_TS_SQL_RE.search(text):
                findings.append((node.lineno, "ungoverned_timestamp_sql"))

        if rel_path != "platform/clock.py":
            if isinstance(node, ast.BinOp) and _contains_is_null_bitor(node):
                findings.append((node.lineno, "fail_open_polars_or"))
            if isinstance(node, ast.Call) and _is_fail_open_fill_null_true(node):
                findings.append((node.lineno, "fail_open_fill_null_true"))
            if (
                rel_path in _GOVERNED_QUERY_MODULES
                and isinstance(node, ast.Call)
                and _is_hardcoded_year_datetime_call(node)
            ):
                findings.append((node.lineno, "hardcoded_datetime_cutoff"))
            if (
                rel_path in _GOVERNED_QUERY_MODULES
                and isinstance(node, ast.Compare)
                and _compare_uses_governed_var(source, node)
            ):
                findings.append((node.lineno, "ungoverned_timestamp_compare"))

    if rel_path in _GOVERNED_QUERY_MODULES and not _imports_clock(tree):
        findings.append((1, "missing_clock_import"))

    return sorted(findings)


def test_parse_strict_utc_normalizes_aware_and_rejects_naive() -> None:
    est = timezone(timedelta(hours=-5))
    dt = datetime(2026, 9, 13, 12, 0, tzinfo=est)
    assert parse_strict_utc(dt) == datetime(2026, 9, 13, 17, 0, tzinfo=UTC)
    assert parse_strict_utc("2026-09-13T17:00:00Z") == datetime(2026, 9, 13, 17, 0, tzinfo=UTC)
    assert parse_strict_utc("2026-09-13T13:00:00-04:00") == datetime(2026, 9, 13, 17, 0, tzinfo=UTC)

    for bad in (
        datetime(2026, 9, 13, 17, 0),
        "2026-09-13T17:00:00",
        "2026-09-13",
        "",
        "   ",
        12345,
    ):
        with pytest.raises(ValueError):
            parse_strict_utc(bad)  # type: ignore[arg-type]


def test_completed_week_cutoff_before_slate_and_duckdb_filtering() -> None:
    assert CompletedWeekCutoff.before_slate(2026, 1) == CompletedWeekCutoff(max_season=2025, max_week=None)
    assert CompletedWeekCutoff.before_slate(2026, 5, min_season=2016) == CompletedWeekCutoff(
        max_season=2026, max_week=4, min_season=2016
    )
    assert CompletedWeekCutoff.before_slate(2026, 12, min_season=2016, cap_season=2025) == CompletedWeekCutoff(
        max_season=2025, max_week=None, min_season=2016
    )

    clock = CompletedWeekCutoff.before_slate(2026, 3, min_season=2020)
    pred = as_of_predicate_sql(clock, alias="g")
    con = open_utc_duckdb()
    try:
        rows = con.execute(
            f"""
            WITH g AS (
                SELECT * FROM (VALUES
                    (1, 2019, 10),
                    (2, 2020, 1),
                    (3, 2025, 18),
                    (4, 2026, 1),
                    (5, 2026, 2),
                    (6, 2026, 3),
                    (7, 2026, NULL),
                    (8, NULL, 1)
                ) AS t(id, season, week)
            )
            SELECT id FROM g WHERE {pred} ORDER BY id
            """
        ).fetchall()
    finally:
        con.close()
    assert [r[0] for r in rows] == [2, 3, 4, 5]


@pytest.mark.parametrize("allow_null_ts", [False, True])
@pytest.mark.parametrize(
    "clock",
    [
        PerGameKickoffCutoff(strict=True),
        PerGameKickoffCutoff(strict=False),
        SlateLockCutoff(datetime(2026, 9, 13, 13, 0, tzinfo=timezone(timedelta(hours=-4)))),
        SlateLockCutoff(datetime(2026, 9, 13, 17, 0, 0, 500000, tzinfo=UTC), strict_kickoff=False),
        SlateLockCutoff(datetime(2026, 9, 13, 17, 0, tzinfo=UTC), enforce_per_game_kickoff=False),
        LateSwapCutoff(datetime(2026, 9, 13, 18, 0, tzinfo=UTC), strict_kickoff=True),
        LateSwapCutoff(datetime(2026, 9, 13, 18, 0, tzinfo=UTC), strict_kickoff=False),
        LateSwapCutoff(datetime(2026, 9, 13, 18, 0, tzinfo=UTC), enforce_per_game_kickoff=False),
    ],
)
def test_sql_and_polars_parity_across_all_boundary_cases(clock, allow_null_ts: bool, tmp_path: Path) -> None:
    t_ko_early = datetime(2026, 9, 13, 17, 0, tzinfo=UTC)
    t_ko_late = datetime(2026, 9, 13, 20, 25, tzinfo=UTC)
    records = [
        (1, datetime(2026, 9, 13, 16, 59, 59, tzinfo=UTC), t_ko_early),
        (2, t_ko_early, t_ko_early),
        (3, datetime(2026, 9, 13, 17, 0, 0, 500000, tzinfo=UTC), t_ko_late),
        (4, datetime(2026, 9, 13, 18, 0, tzinfo=UTC), t_ko_late),
        (5, t_ko_late, t_ko_late),
        (6, datetime(2026, 9, 13, 21, 0, tzinfo=UTC), t_ko_late),
        (7, None, t_ko_late),
        (8, datetime(2026, 9, 13, 16, 0, tzinfo=UTC), None),
        (9, None, None),
    ]
    df = pl.DataFrame(
        records,
        schema={"id": pl.Int32, "captured_at_utc": pl.Datetime("us", "UTC"), "kickoff_utc": pl.Datetime("us", "UTC")},
        orient="row",
    )
    polars_mask = df.select(as_of_polars_expr(clock, allow_null_timestamp=allow_null_ts).alias("ok"))["ok"].to_list()
    assert all(isinstance(v, bool) for v in polars_mask)

    events_pq = tmp_path / "events.parquet"
    df.write_parquet(events_pq)
    pred = as_of_predicate_sql(clock, allow_null_timestamp=allow_null_ts)
    con = open_utc_duckdb()
    try:
        sql_ids = {
            r[0] for r in con.execute(f"SELECT id FROM read_parquet('{events_pq.as_posix()}') WHERE {pred}").fetchall()
        }
    finally:
        con.close()

    polars_ids = {row["id"] for row, ok in zip(df.iter_rows(named=True), polars_mask, strict=True) if ok}
    assert sql_ids == polars_ids


def test_late_swap_is_locked_and_afternoon_rollback(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        SlateLockCutoff(datetime(2026, 9, 13, 17, 0))
    with pytest.raises(ValueError):
        LateSwapCutoff(datetime(2026, 9, 13, 18, 0))

    swap = LateSwapCutoff(datetime(2026, 9, 13, 18, 0, tzinfo=UTC))
    assert swap.is_locked(None) is True
    assert swap.is_locked(datetime(2026, 9, 13, 18, 0, tzinfo=UTC)) is True
    assert swap.is_locked(datetime(2026, 9, 13, 13, 0, tzinfo=timezone(timedelta(hours=-5)))) is True
    assert swap.is_locked(datetime(2026, 9, 13, 20, 25, tzinfo=UTC)) is False
    with pytest.raises(ValueError):
        swap.is_locked(datetime(2026, 9, 13, 19, 0))

    lock = SlateLockCutoff(datetime(2026, 9, 13, 17, 0, tzinfo=UTC), enforce_per_game_kickoff=True)
    ko_aft = datetime(2026, 9, 13, 20, 25, tzinfo=UTC)
    quotes = pl.DataFrame(
        [
            ("g_aft", datetime(2026, 9, 13, 16, 30, tzinfo=UTC), ko_aft, 250.5),
            ("g_aft", datetime(2026, 9, 13, 17, 0, tzinfo=UTC), ko_aft, 252.5),
            ("g_aft", datetime(2026, 9, 13, 19, 10, tzinfo=UTC), ko_aft, 260.5),
            ("g_aft", datetime(2026, 9, 13, 20, 25, tzinfo=UTC), ko_aft, 270.5),
            ("g_aft", None, ko_aft, 999.0),
        ],
        schema={
            "game_id": pl.String,
            "captured_at_utc": pl.Datetime("us", "UTC"),
            "kickoff_utc": pl.Datetime("us", "UTC"),
            "line_value": pl.Float64,
        },
        orient="row",
    )
    quotes_pq = tmp_path / "quotes.parquet"
    quotes.write_parquet(quotes_pq)
    clause = latest_as_of_sql(lock, partition_by=("game_id",))
    con = open_utc_duckdb()
    try:
        picked = con.execute(
            f"SELECT game_id, line_value, captured_at_utc FROM read_parquet('{quotes_pq.as_posix()}') {clause}"
        ).fetchall()
    finally:
        con.close()
    assert picked == [("g_aft", 252.5, datetime(2026, 9, 13, 17, 0, tzinfo=UTC))]


def test_markets_and_signals_reject_null_and_exact_kickoff_bovada_quotes(tmp_path: Path) -> None:
    lake = LakeStore(tmp_path / "lake")
    seed_silver_nfl(lake, include_kc_la=False)
    bov_dir = lake.markets_dir / "observations" / "source=bovada" / "dt=2026-12-06" / "hr=17"
    blob_dir = lake.markets_dir / "blobs" / "source=bovada" / "dt=2026-12-06" / "hr=17"
    bov_dir.mkdir(parents=True, exist_ok=True)
    blob_dir.mkdir(parents=True, exist_ok=True)

    payload = [
        {
            "events": [
                bovada_event(
                    "bov_buf_ne",
                    "Buffalo Bills @ New England Patriots",
                    BUF_NE_KICKOFF,
                    "Buffalo Bills",
                    "New England Patriots",
                    [
                        (
                            "Passing Yards",
                            bovada_ou("m_py", "Total Passing Yards - Josh Allen (BUF)", "245.5", "-110", "-110"),
                        )
                    ],
                )
            ]
        }
    ]
    raw_zst = zstd.compress(json.dumps(payload).encode("utf-8"))
    sha = "a" * 64
    pl.DataFrame(
        [("bovada", sha, raw_zst, BUF_NE_KICKOFF)],
        schema={
            "source_name": pl.String,
            "payload_sha256": pl.String,
            "payload_zstd": pl.Binary,
            "first_seen_utc": pl.Datetime("us", "UTC"),
        },
        orient="row",
    ).write_parquet(blob_dir / "part_0.parquet")
    pl.DataFrame(
        [
            ("bovada", "coupon", "u", "k", BUF_NE_KICKOFF, 200, False, sha),
        ],
        schema={
            "source_name": pl.String,
            "endpoint_name": pl.String,
            "request_url": pl.String,
            "request_key": pl.String,
            "captured_at_utc": pl.Datetime("us", "UTC"),
            "http_status": pl.Int32,
            "not_modified": pl.Boolean,
            "payload_sha256": pl.String,
        },
        orient="row",
    ).write_parquet(bov_dir / "part_0.parquet")

    assert build_silver_markets_tables(lake).published
    settle = pl.read_parquet(lake.silver_markets_dir / "market_settlement.parquet")
    assert settle.is_empty()
    assert build_market_signals_tables(lake).published
    signals = pl.read_parquet(lake.gold_market_signals_dir / "market_slate_signals.parquet")
    assert signals.is_empty()


def test_silver_dfs_naive_timestamps_null_recomputed_and_classifications(tmp_path: Path) -> None:
    lake = LakeStore(tmp_path / "lake")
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

    stat = lake.bronze_dir / "stat_api"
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
        (stat / rel).mkdir(parents=True, exist_ok=True)
    pl.DataFrame([(4, "BUF", "Buffalo Bills")], schema=["id", "abbreviation", "full_name"], orient="row").write_parquet(
        stat / "nfl/teams.parquet"
    )
    pl.DataFrame(
        [(101, "00-0030001", "Player 1", 4)], schema=["id", "gsis_id", "full_name", "team_id"], orient="row"
    ).write_parquet(stat / "nfl/players.parquet")
    pl.DataFrame(
        [(1, "1101", 101, "Player 1", "QB")],
        schema=["operator_id", "operator_player_id", "player_id", "player_name", "position"],
        orient="row",
    ).write_parquet(stat / "nfl/operator_player_lookups_dk.parquet")
    pl.DataFrame(
        [(5001, 2026, 1, "BUF", "NE", "2026-09-13T17:00:00+00:00", "regular_season")],
        schema=["id", "season_id", "week", "away_team", "home_team", "game_time", "season_type"],
        orient="row",
    ).write_parquet(stat / "nfl/games/season=2026.parquet")
    pl.DataFrame(
        [(9001, 151307, "classic", "Sun Main", "2026-09-13", "2026-09-13T17:00:00+00:00", 1, True)],
        schema=["id", "external_id", "game_type", "name", "date", "start_time", "game_count", "main"],
        orient="row",
    ).write_parquet(stat / "dfs/slates_dk.parquet")
    pl.DataFrame([(6001, 9001, 5001)], schema=["id", "slate_id", "game_id"], orient="row").write_parquet(
        stat / "dfs/slate_games_dk/season=2026.parquet"
    )
    pl.DataFrame(
        [(7001, 9001, 6001, 101, 4, "8001", "1101", "Player 1", "QB", "QB", 6000, 18.0, None, None)],
        schema=[
            "id",
            "slate_id",
            "slate_game_id",
            "player_id",
            "team_id",
            "export_id",
            "external_id",
            "display_name",
            "position",
            "eligible_positions",
            "salary",
            "avg_points",
            "injury_status",
            "injury_details",
        ],
        schema_overrides={"injury_status": pl.String, "injury_details": pl.String},
        orient="row",
    ).write_parquet(stat / "dfs/slate_players_dk/season=2026.parquet")
    pl.DataFrame(
        [(7001, 9001, 101, "QB", 20.0, "2026-09-13")],
        schema=["id", "slate_id", "player_id", "position", "fantasy_pts", "slate_date"],
        orient="row",
    ).write_parquet(stat / "dfs/player_stats_dk/season=2026.parquet")

    own_payload = {
        "model": "coupled_field@2026-11-05",
        "as_of": "2026-09-13T16:00:00",
        "slate": {"id": 9001, "start_time": "2026-09-13T17:00:00Z", "games": []},
        "players": [
            {
                "player_id": 101,
                "name": "Player 1",
                "team": "BUF",
                "position": "QB",
                "peak_total_pct": 25.0,
                "by_group": [],
            }
        ],
    }
    (stat / "dfs/projected_ownership_dk_2026/slate_9001.json.zst").write_bytes(
        zstd.compress(json.dumps(own_payload).encode("utf-8"))
    )

    pl.DataFrame(
        [
            (1, 2026, 5001, "s", 6, False, -3.0, 45.0, -150, 130, 24.0, 21.0, "2026-09-13T16:00:00+00:00"),
            (2, 2026, 5001, "s", 6, False, -3.0, 45.0, -150, 130, 24.0, 21.0, "2026-09-13T17:00:00+00:00"),
            (3, 2026, 5001, "s", 6, False, -3.0, 45.0, -150, 130, 24.0, 21.0, "2026-09-13T16:00:00"),
        ],
        schema=[
            "id",
            "season_id",
            "game_id",
            "source",
            "operator_id",
            "is_opening",
            "spread",
            "total",
            "moneyline_home",
            "moneyline_away",
            "implied_home_score",
            "implied_away_score",
            "captured_at",
        ],
        orient="row",
    ).write_parquet(stat / "nfl/game_lines/season=2026.parquet")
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
                5001,
                101,
                6,
                "passing_yds",
                "player_pass_yds",
                "over_under",
                260.5,
                -110,
                -110,
                None,
                5,
                False,
                "2026-09-13T16:30:00Z",
            ),
            (
                3,
                2026,
                5001,
                101,
                6,
                "passing_yds",
                "player_pass_yds",
                "over_under",
                265.5,
                -110,
                -110,
                None,
                5,
                True,
                "2026-09-13T17:00:00Z",
            ),
            (
                4,
                2026,
                5001,
                101,
                6,
                "passing_yds",
                "player_pass_yds",
                "over_under",
                270.5,
                -110,
                -110,
                None,
                5,
                False,
                None,
            ),
        ],
        schema=[
            "id",
            "season_id",
            "game_id",
            "player_id",
            "operator_id",
            "category",
            "market_key",
            "outcome_type",
            "line",
            "over_odds",
            "under_odds",
            "yes_odds",
            "book_count",
            "is_opening",
            "captured_at",
        ],
        schema_overrides={
            "line": pl.Float64,
            "over_odds": pl.Int64,
            "under_odds": pl.Int64,
            "yes_odds": pl.Int64,
            "captured_at": pl.String,
        },
        orient="row",
    ).write_parquet(stat / "nfl/game_player_props/season=2026.parquet")
    pl.DataFrame(
        [
            (20, 5001, None, 70, 5.0, 8.0, 0.0, 0.1, False, "Open", "CLEAR", "2026-09-13T16:00:00+00:00"),
            (21, 5001, 0, 70, 5.0, 8.0, 0.0, 0.1, False, "Open", "CLEAR", "2026-09-13T17:00:00+00:00"),
        ],
        schema=[
            "id",
            "game_id",
            "minutes_from_start",
            "temperature",
            "wind_speed",
            "wind_gust",
            "precipitation",
            "precipitation_probability",
            "is_dome",
            "roof_status",
            "weather_condition",
            "recorded_at",
        ],
        schema_overrides={"minutes_from_start": pl.Int32},
        orient="row",
    ).write_parquet(stat / "nfl/game_weathers/season=2026.parquet")

    assert build_silver_dfs_tables(lake).published
    recomp = pl.read_parquet(lake.silver_dfs_dir / "dfs_contest_projected_ownership_recomputed.parquet")
    assert recomp["as_of_utc"].to_list() == [None]
    assert recomp["computed_after_slate"].to_list() == [None]

    lines = pl.read_parquet(lake.silver_dfs_dir / "dfs_game_line.parquet").sort("line_id")
    assert lines["line_kind"].to_list() == ["pregame", "post_kickoff", "unknown"]
    assert lines["captured_at_utc"].to_list()[2] is None

    weather = pl.read_parquet(lake.silver_dfs_dir / "dfs_weather.parquet").sort("weather_id")
    assert weather["reading_kind"].to_list() == ["unknown", "at_kickoff"]

    props = pl.read_parquet(lake.silver_dfs_dir / "dfs_props_consensus.parquet").sort("prop_id")
    assert props["line_kind"].to_list() == ["opening", "pregame", "post_kickoff", "unknown"]
    assert props["captured_at_utc"].to_list()[3] is None


def test_rake_analysis_accepts_explicit_decision_clock() -> None:
    con = open_utc_duckdb()
    try:
        con.execute(
            """
            CREATE TABLE dfs_contest AS
            SELECT * FROM (VALUES
                ('c1', 's1', 2026, 'NFL $5 Double Up', 'classic', 'cash', 5.0, 100.0, 20, 20,
                 TRUE, TIMESTAMPTZ '2026-09-13 17:00:00+00', 0.0),
                ('c2', 's2', 2026, 'NFL $5 Double Up', 'classic', 'cash', 5.0, 100.0, 20, 20,
                 TRUE, TIMESTAMPTZ '2026-12-06 18:00:00+00', 0.0)
            ) AS t(contest_id, slate_id, season, contest_name, format, room_label, entry_fee_usd,
                   prize_pool_usd, entry_count, max_entries, is_guaranteed, start_time_utc, effective_rake);
            CREATE TABLE dfs_slate AS
            SELECT * FROM (VALUES
                ('s1', TRUE, 2),
                ('s2', FALSE, 14)
            ) AS t(slate_id, is_main, week);
            """
        )
        early = compute_2026_fill_and_rake_summary(
            con, clock=SlateLockCutoff(datetime(2026, 10, 1, 0, 0, tzinfo=UTC), enforce_per_game_kickoff=False)
        )
        exact_inclusive = compute_2026_fill_and_rake_summary(
            con,
            clock=SlateLockCutoff(datetime(2026, 9, 13, 17, 0, tzinfo=UTC), enforce_per_game_kickoff=False),
            inclusive=True,
        )
        exact_exclusive = compute_2026_fill_and_rake_summary(
            con,
            clock=SlateLockCutoff(datetime(2026, 9, 13, 17, 0, tzinfo=UTC), enforce_per_game_kickoff=False),
            inclusive=False,
        )
        late = compute_2026_room_fee_rake_summary(
            con, clock=SlateLockCutoff(datetime(2026, 12, 7, 0, 0, tzinfo=UTC), enforce_per_game_kickoff=False)
        )
        wk = compute_2026_fill_and_rake_summary(con, clock=CompletedWeekCutoff(max_season=2026, max_week=10))
        strict_now = compute_2026_fill_and_rake_summary(con, clock=PerGameKickoffCutoff(strict=True))
    finally:
        con.close()

    assert early["contest_count"].to_list() == [1]
    assert exact_inclusive["contest_count"].to_list() == [1]
    assert exact_exclusive["contest_count"].to_list() == []
    assert late["contest_count"].to_list() == [2]
    assert wk["contest_count"].to_list() == [1]
    assert strict_now["contest_count"].to_list() == [1, 1]


def test_features_rebuild_cuts_dfs_game_line_at_first_kickoff(league_build, tmp_path: Path) -> None:
    lake = league_build.copy_to(tmp_path).lake
    team_before = pl.read_parquet(lake.gold_features_dir / "team_game_features.parquet")
    latest_season = int(team_before["season"].max())
    latest_week = int(team_before.filter(pl.col("season") == latest_season)["week"].max())
    week_games = (
        team_before.filter((pl.col("season") == latest_season) & (pl.col("week") == latest_week))
        .select(["game_id", "kickoff_utc"])
        .unique()
        .sort("kickoff_utc")
    )
    first_ko = week_games["kickoff_utc"].min()
    assert first_ko is not None

    dfs_dir = lake.root_dir / "silver" / "dfs"
    dfs_dir.mkdir(parents=True, exist_ok=True)
    early_ts = first_ko - timedelta(hours=2)
    after_first_ts = first_ko + timedelta(hours=1)
    later_games = week_games.filter(pl.col("kickoff_utc") > first_ko)
    rows = [{"game_id": week_games.row(0, named=True)["game_id"], "captured_at_utc": early_ts, "line_kind": "opening"}]
    if later_games.height > 0:
        later_gid = later_games.row(0, named=True)["game_id"]
        rows.append({"game_id": later_gid, "captured_at_utc": early_ts, "line_kind": "opening"})
        rows.append({"game_id": later_gid, "captured_at_utc": after_first_ts, "line_kind": "pregame"})
    pl.DataFrame(rows).write_parquet(dfs_dir / "dfs_game_line.parquet")

    summary = build_feature_tables(lake)
    assert summary.published
    team_after = pl.read_parquet(lake.gold_features_dir / "team_game_features.parquet")
    if later_games.height > 0:
        later_gid = later_games.row(0, named=True)["game_id"]
        assert team_after.filter(pl.col("game_id") == later_gid)["line_as_of_utc"].unique().to_list() == [
            after_first_ts
        ]


def test_projections_pregame_roster_ignores_showdown_and_comparison_fails_loudly(league_build, tmp_path: Path) -> None:
    lake_copy = league_build.copy_to(tmp_path / "lake").lake
    assert build_projection_tables(lake_copy).published

    pf = pl.read_parquet(lake_copy.gold_features_dir / "player_game_features.parquet")
    tp = pl.read_parquet(lake_copy.gold_projections_dir / "team_game_projections.parquet")
    pp = pl.read_parquet(lake_copy.gold_projections_dir / "player_game_projections.parquet")
    tf = pl.read_parquet(lake_copy.gold_features_dir / "team_game_features.parquet")
    max_season = int(pf["season"].max())
    max_week = int(pf.filter(pl.col("season") == max_season)["week"].max())
    target = (
        pf.filter(
            (pl.col("season") == max_season)
            & (pl.col("week") == max_week)
            & pl.col("on_active_roster")
            & (pl.col("report_status").fill_null("") != "Out")
        )
        .sort(["game_id", "gsis_id"])
        .row(0, named=True)
    )

    dfs_dir = lake_copy.root_dir / "silver" / "dfs"
    dfs_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        [
            ("main_s", "classic", True),
            ("sd_s", "showdown", False),
        ],
        schema=["slate_id", "format", "is_main"],
        orient="row",
    ).write_parquet(dfs_dir / "dfs_slate.parquet")
    pl.DataFrame(
        [
            ("sd_s", target["game_id"], target["gsis_id"], "Inactive", False, target["kickoff_utc"], True),
            ("main_s", target["game_id"], target["gsis_id"], "Inactive", False, target["kickoff_utc"], False),
        ],
        schema={
            "slate_id": pl.String,
            "game_id": pl.String,
            "gsis_id": pl.String,
            "active_status": pl.String,
            "is_starter": pl.Boolean,
            "kickoff_utc": pl.Datetime("us", "UTC"),
            "known_at_main_lock": pl.Boolean,
        },
        orient="row",
    ).write_parquet(dfs_dir / "dfs_pregame_roster.parquet")

    assert build_projection_tables(lake_copy).published
    pp_after = pl.read_parquet(lake_copy.gold_projections_dir / "player_game_projections.parquet")
    row = pp_after.filter((pl.col("game_id") == target["game_id"]) & (pl.col("gsis_id") == target["gsis_id"])).row(
        0, named=True
    )
    assert row["projected_plays_offense_probability"] > 0.0

    played_p = pp.join(pf.filter(pl.col("is_played")).select(["game_id", "gsis_id"]), on=["game_id", "gsis_id"])
    played_t = tp.join(tf.filter(pl.col("is_played")).select(["game_id", "team"]), on=["game_id", "team"])
    slates = (
        played_t.select(["season", "week"])
        .unique()
        .with_columns(
            pl.lit("main_s").alias("slate_id"),
            pl.lit("classic").alias("format"),
            pl.lit(True).alias("is_main"),
        )
    )
    slates.write_parquet(dfs_dir / "dfs_slate.parquet")
    vendor_only_final = played_p.select(
        [
            pl.lit("main_s").alias("slate_id"),
            pl.col("game_id"),
            pl.col("gsis_id"),
            pl.col("team"),
            pl.col("classic_position").alias("position"),
            (pl.col("projected_draftkings_offense_points") + 1.0).alias("final_pre_kickoff_projection"),
        ]
    )
    vendor_only_final.write_parquet(dfs_dir / "dfs_vendor_projection.parquet")
    with pytest.raises(ValueError):
        compare_lake_vs_vendor_projections(lake_copy)
    assert compare_lake_vs_vendor_projections(lake_copy, use_final_pre_kickoff=True).overall.matched_rows > 0

    vendor_null_lock = vendor_only_final.with_columns(pl.lit(None, dtype=pl.Float64).alias("at_slate_lock_projection"))
    vendor_null_lock.write_parquet(dfs_dir / "dfs_vendor_projection.parquet")
    with pytest.raises(ValueError):
        compare_lake_vs_vendor_projections(lake_copy)
    assert compare_lake_vs_vendor_projections(lake_copy, use_final_pre_kickoff=True).overall.matched_rows > 0

    custom_csv = tmp_path / "custom_vendor.csv"
    played_p.select(
        [
            pl.col("game_id"),
            pl.col("gsis_id"),
            pl.col("team"),
            pl.col("classic_position").alias("position"),
            (pl.col("projected_draftkings_offense_points") + 1.0).alias("vendor_projection"),
        ]
    ).write_csv(custom_csv)
    assert compare_lake_vs_vendor_projections(lake_copy, vendor_path=custom_csv).overall.matched_rows == played_p.height


def test_nfl_lake_passes_decision_clock_ast_and_sql_rules() -> None:
    package_dir = Path(nfl_lake.__file__).parent
    violations = [
        f"{path.relative_to(package_dir).as_posix()}:{line}: {code}"
        for path in sorted(package_dir.rglob("*.py"))
        for line, code in find_decision_clock_violations(
            path.read_text(encoding="utf-8"),
            path.relative_to(package_dir).as_posix(),
        )
    ]
    assert violations == []


def test_decision_clock_ast_rule_catches_synthetic_violations() -> None:
    bad_tz = "SQL = \"SELECT * FROM t WHERE ts < TIMESTAMPTZ '2026-12-04 00:00:00+00'\""
    assert find_decision_clock_violations(bad_tz, "silver/dfs/probe.py") == [(1, "hardcoded_timestamptz")]

    bad_coalesce = 'SQL = "SELECT * FROM t WHERE COALESCE(injury_report_modified_utc <= $cu, TRUE)"'
    assert find_decision_clock_violations(bad_coalesce, "silver/markets/probe.py") == [
        (1, "fail_open_sql"),
        (1, "ungoverned_timestamp_sql"),
    ]

    bad_is_null = 'SQL = "SELECT * FROM t WHERE captured_at_utc IS NULL OR captured_at_utc <= kickoff_utc"'
    assert find_decision_clock_violations(bad_is_null, "silver/markets/probe.py") == [
        (1, "fail_open_sql"),
        (1, "ungoverned_timestamp_sql"),
    ]

    bad_polars = 'EXPR = pl.col("is_pre_kickoff").is_null() | pl.col("is_pre_kickoff")'
    assert find_decision_clock_violations(bad_polars, "silver/markets/probe.py") == [(1, "fail_open_polars_or")]

    bad_governed_cmp = "def f(lu_c, st_c):\n    return lu_c <= st_c\n"
    assert find_decision_clock_violations(bad_governed_cmp, "silver/dfs/builder.py") == [
        (1, "missing_clock_import"),
        (2, "ungoverned_timestamp_compare"),
    ]

    bad_datetime = "from nfl_lake.platform.clock import SlateLockCutoff\nCUTOFF = SlateLockCutoff(datetime(2026, 12, 4, 0, 0, tzinfo=UTC))\n"
    assert find_decision_clock_violations(bad_datetime, "silver/dfs/rake_analysis.py") == [
        (2, "hardcoded_datetime_cutoff")
    ]

    bad_fill_null = 'EXPR = pl.col("known_at_main_lock").fill_null(True)\n'
    assert find_decision_clock_violations(bad_fill_null, "silver/dfs/probe.py") == [(1, "fail_open_fill_null_true")]

    bad_kickoff_sql = 'SQL = "SELECT * FROM t WHERE snapshot_utc < kickoff_utc"\n'
    assert find_decision_clock_violations(bad_kickoff_sql, "gold/projections/probe.py") == [
        (1, "ungoverned_timestamp_sql")
    ]

    second_query_in_checks = (
        "def build_silver_markets_checks():\n"
        '    return "WHERE is_pre_kickoff = true AND (kickoff_utc IS NULL OR captured_at_utc >= kickoff_utc)"\n'
        "def extra_unfiltered_query():\n"
        '    return "SELECT * FROM silver_markets.market_quote WHERE captured_at_utc <= kickoff_utc"\n'
    )
    assert find_decision_clock_violations(second_query_in_checks, "silver/markets/checks.py") == [
        (4, "ungoverned_timestamp_sql")
    ]

    second_query_in_dfs_checks = (
        '_SQL_CHECKS = ("WHERE at_slate_lock_source_timestamp_utc > slate_start_time_utc",)\n'
        "def extra_dfs_query():\n"
        '    return "SELECT * FROM silver_dfs.dfs_vendor_projection WHERE slate_start_time_utc <= kickoff_utc"\n'
    )
    assert find_decision_clock_violations(second_query_in_dfs_checks, "silver/dfs/checks.py") == [
        (3, "ungoverned_timestamp_sql")
    ]


def test_projections_nested_execution_budget_caps_live_worker_threads(league_build, tmp_path: Path) -> None:
    lake_two = league_build.copy_to(tmp_path / "lake_two").lake
    lake_one = league_build.copy_to(tmp_path / "lake_one").lake

    stop_event = threading.Event()
    peak_pool_threads = 0

    def _sample_threads() -> None:
        nonlocal peak_pool_threads
        while not stop_event.is_set():
            live_pool = sum(1 for t in threading.enumerate() if t.name.startswith("ThreadPoolExecutor-"))
            peak_pool_threads = max(peak_pool_threads, live_pool)
            stop_event.wait(0.0005)

    sampler = threading.Thread(target=_sample_threads, daemon=True)
    sampler.start()
    try:
        with use_execution_budget(ExecutionBudget(max_threads=2), inherit=False):
            summary_two = build_projection_tables(lake_two)
    finally:
        stop_event.set()
        sampler.join(timeout=2.0)

    assert summary_two.published
    assert peak_pool_threads <= 2

    with use_execution_budget(ExecutionBudget(max_threads=1), inherit=False):
        summary_one = build_projection_tables(lake_one)
    assert summary_one.published
    proj_two = pl.read_parquet(lake_two.gold_projections_dir / "player_game_projections.parquet").drop(
        "projection_as_of_utc"
    )
    proj_one = pl.read_parquet(lake_one.gold_projections_dir / "player_game_projections.parquet").drop(
        "projection_as_of_utc"
    )
    assert proj_two.equals(proj_one)
