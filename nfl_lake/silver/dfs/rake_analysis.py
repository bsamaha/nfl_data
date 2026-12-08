"""2026 DraftKings contest fill-rate and effective-rake summary analysis."""

from __future__ import annotations

import duckdb
import polars as pl

from nfl_lake.platform.clock import CompletedWeekCutoff, PerGameKickoffCutoff, SlateLockCutoff, as_of_predicate_sql
from nfl_lake.platform.store import utc_now

_FORMAT_SQL = (
    "CASE WHEN lower(coalesce(c.contest_name, '')) LIKE '%showdown%' THEN 'showdown' "
    "WHEN c.contest_name IS NULL OR trim(c.contest_name) = '' THEN coalesce(nullif(lower(c.format), ''), 'classic') "
    "ELSE 'classic' END"
)
_FEE_BUCKET_SQL = (
    "CASE WHEN c.entry_fee_usd < 1.0 THEN '<$1' WHEN c.entry_fee_usd <= 5.0 THEN '$1-5' "
    "WHEN c.entry_fee_usd <= 15.0 THEN '$6-15' WHEN c.entry_fee_usd <= 33.0 THEN '$16-33' "
    "WHEN c.entry_fee_usd <= 150.0 THEN '$34-150' ELSE '>$150' END"
)
_SEAT_BUCKET_SQL = (
    "CASE WHEN c.max_entries < 50 THEN '<50' WHEN c.max_entries <= 200 THEN '50-200' "
    "WHEN c.max_entries <= 1000 THEN '201-1000' WHEN c.max_entries <= 5000 THEN '1001-5000' ELSE '>5000' END"
)
_START_WINDOW_SQL = (
    "CASE WHEN c.start_time_utc IS NULL THEN 'other' "
    "WHEN extract(hour FROM timezone('UTC', c.start_time_utc::TIMESTAMPTZ)) BETWEEN 17 AND 18 THEN 'early' "
    "WHEN extract(hour FROM timezone('UTC', c.start_time_utc::TIMESTAMPTZ)) BETWEEN 20 AND 21 THEN 'afternoon' "
    "WHEN extract(hour FROM timezone('UTC', c.start_time_utc::TIMESTAMPTZ)) BETWEEN 0 AND 3 THEN 'primetime' "
    "ELSE 'other' END"
)
_BASE_WHERE_SQL = (
    "c.season = 2026 AND c.is_guaranteed = TRUE AND c.entry_count > 0 AND c.entry_fee_usd > 0.0 "
    "AND c.prize_pool_usd > 0.0 AND c.room_label NOT IN ('head_to_head', 'satellite') "
    "AND c.max_entries >= 10"
)
_AGG_EXPRS: dict[str, str] = {
    "contest_count": "CAST(count(*) AS INTEGER)",
    "filled_rate": "avg(CASE WHEN entry_count >= max_entries THEN 1.0 ELSE 0.0 END)",
    "mean_fill_ratio": "avg(least(1.0, entry_count * 1.0 / max_entries))",
    "median_effective_rake": "median(effective_rake)",
    "p10_effective_rake": "quantile_cont(effective_rake, 0.10)",
    "share_under_5pct_rake": "avg(CASE WHEN effective_rake < 0.05 THEN 1.0 ELSE 0.0 END)",
    "share_true_overlay": "avg(CASE WHEN prize_pool_usd > entry_count * entry_fee_usd THEN 1.0 ELSE 0.0 END)",
    "mean_overlay_usd": "avg(greatest(0.0, prize_pool_usd - entry_count * entry_fee_usd))",
}


def _schema(cols: str) -> dict[str, pl.DataType]:
    return {c: pl.Int32 if c == "contest_count" else pl.Float64 if c in _AGG_EXPRS else pl.String for c in cols.split()}


RAKE_SUMMARY_SCHEMA: dict[str, pl.DataType] = _schema(
    "format room_label fee_bucket seat_bucket slate_type start_window contest_count filled_rate "
    "mean_fill_ratio median_effective_rake p10_effective_rake share_under_5pct_rake share_true_overlay mean_overlay_usd"
)
ROOM_FEE_SUMMARY_SCHEMA: dict[str, pl.DataType] = _schema(
    "format room_label fee_bucket contest_count filled_rate median_effective_rake "
    "share_under_5pct_rake share_true_overlay p10_effective_rake mean_overlay_usd"
)


def _resolve_table_ref(con: duckdb.DuckDBPyConnection, table: str) -> str | None:
    rows = con.execute("SELECT table_schema FROM information_schema.tables WHERE table_name = ?", [table]).fetchall()
    schemas = {str(row[0]) for row in rows}
    for s in ("silver_dfs", "silver", "main"):
        if s in schemas:
            return table if s == "main" else f"{s}.{table}"
    return f"{min(schemas)}.{table}" if schemas else None


def _rake_clock_sql(
    con: duckdb.DuckDBPyConnection,
    clock: SlateLockCutoff | CompletedWeekCutoff | PerGameKickoffCutoff | None,
    join: str,
    *,
    inclusive: bool = True,
) -> tuple[str, str]:
    if clock is None:
        clock = SlateLockCutoff(utc_now(), enforce_per_game_kickoff=False)
    if isinstance(clock, PerGameKickoffCutoff):
        pred = as_of_predicate_sql(
            SlateLockCutoff(utc_now(), enforce_per_game_kickoff=False),
            alias="c",
            timestamp_col="start_time_utc",
            kickoff_col=None,
        )
        if clock.strict or not inclusive:
            pred = pred.replace(" <= ", " < ")
        return pred, join
    if isinstance(clock, SlateLockCutoff):
        pred = as_of_predicate_sql(clock, alias="c", timestamp_col="start_time_utc", kickoff_col=None)
        if not inclusive:
            pred = pred.replace(" <= ", " < ")
        return pred, join
    if isinstance(clock, CompletedWeekCutoff):
        if clock.max_week is not None:
            if not join:
                slate = _resolve_table_ref(con, "dfs_slate")
                if slate is None:
                    raise ValueError("CompletedWeekCutoff with max_week requires dfs_slate table")
                join = f"LEFT JOIN {slate} s ON c.slate_id = s.slate_id"
            return as_of_predicate_sql(clock, alias="c", season_col="season", week_col="s.week"), join
        return as_of_predicate_sql(clock, alias="c", season_col="season"), join
    raise TypeError(f"unsupported rake analysis clock: {type(clock)!r}")


def _query_rake(
    con: duckdb.DuckDBPyConnection,
    schema: dict[str, pl.DataType],
    body: str,
    clock: SlateLockCutoff | CompletedWeekCutoff | PerGameKickoffCutoff | None = None,
    cols: str = "",
    join: str = "",
    where: str = "",
    *,
    inclusive: bool = True,
) -> pl.DataFrame:
    if (contest_ref := _resolve_table_ref(con, "dfs_contest")) is None:
        return pl.DataFrame(schema=schema)
    clock_sql, resolved_join = _rake_clock_sql(con, clock, join, inclusive=inclusive)
    aggs = ", ".join(f"{_AGG_EXPRS[c]} AS {c}" for c in schema if c in _AGG_EXPRS)
    sql = (
        f"WITH base AS (SELECT {_FORMAT_SQL} AS format, c.room_label AS room_label, {_FEE_BUCKET_SQL} AS fee_bucket"
        f"{cols}, c.entry_count, c.max_entries, c.entry_fee_usd, c.prize_pool_usd, "
        "coalesce(c.effective_rake, 1.0 - c.prize_pool_usd / (c.entry_count * c.entry_fee_usd)) AS effective_rake "
        f"FROM {contest_ref} c {resolved_join} WHERE {_BASE_WHERE_SQL} AND {clock_sql}{where}) {body.format(aggs=aggs)}"
    )
    rows = con.execute(sql).fetchall()
    return pl.DataFrame(rows, schema=schema, orient="row") if rows else pl.DataFrame(schema=schema)


def compute_2026_fill_and_rake_summary(
    connection: duckdb.DuckDBPyConnection,
    clock: SlateLockCutoff | CompletedWeekCutoff | PerGameKickoffCutoff | None = None,
    *,
    inclusive: bool = True,
) -> pl.DataFrame:
    """Compute 2026 guaranteed completed contest fill and effective-rake summary by 6 dimensions."""
    slate = _resolve_table_ref(connection, "dfs_slate")
    join = f"LEFT JOIN {slate} s ON c.slate_id = s.slate_id" if slate else ""
    slate_type = "CASE WHEN coalesce(s.is_main, FALSE) THEN 'main' ELSE 'non_main' END" if slate else "'non_main'"
    cols = f", {_SEAT_BUCKET_SQL} AS seat_bucket, {slate_type} AS slate_type, {_START_WINDOW_SQL} AS start_window"
    body = (
        "SELECT format, room_label, fee_bucket, seat_bucket, slate_type, start_window, {aggs} "
        "FROM base GROUP BY 1, 2, 3, 4, 5, 6 ORDER BY 1, 2, 3, 4, 5, 6"
    )
    return _query_rake(connection, RAKE_SUMMARY_SCHEMA, body, clock=clock, cols=cols, join=join, inclusive=inclusive)


def compute_2026_room_fee_rake_summary(
    connection: duckdb.DuckDBPyConnection,
    clock: SlateLockCutoff | CompletedWeekCutoff | PerGameKickoffCutoff | None = None,
    *,
    inclusive: bool = True,
) -> pl.DataFrame:
    """Compute 2026 format x room_label x fee_bucket summary rows ($1-$33 and combined $6-33)."""
    body = (
        "SELECT * FROM (SELECT format, room_label, fee_bucket, {aggs} FROM base GROUP BY 1, 2, 3 "
        "UNION ALL SELECT format, room_label, '$6-33' AS fee_bucket, {aggs} FROM base "
        "WHERE fee_bucket IN ('$6-15', '$16-33') GROUP BY 1, 2) ORDER BY 1, 2, 3"
    )
    return _query_rake(
        connection,
        ROOM_FEE_SUMMARY_SCHEMA,
        body,
        clock=clock,
        where=" AND c.entry_fee_usd BETWEEN 1.0 AND 33.0",
        inclusive=inclusive,
    )
