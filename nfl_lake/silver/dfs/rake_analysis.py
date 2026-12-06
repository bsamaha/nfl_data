"""2026 DraftKings contest fill-rate and effective-rake summary analysis."""

from __future__ import annotations

import duckdb
import polars as pl

RAKE_SUMMARY_SCHEMA: dict[str, pl.DataType] = {
    "format": pl.String,
    "room_label": pl.String,
    "fee_bucket": pl.String,
    "seat_bucket": pl.String,
    "slate_type": pl.String,
    "start_window": pl.String,
    "contest_count": pl.Int32,
    "filled_rate": pl.Float64,
    "mean_fill_ratio": pl.Float64,
    "median_effective_rake": pl.Float64,
    "p10_effective_rake": pl.Float64,
    "share_under_5pct_rake": pl.Float64,
    "share_true_overlay": pl.Float64,
    "mean_overlay_usd": pl.Float64,
}

ROOM_FEE_SUMMARY_SCHEMA: dict[str, pl.DataType] = {
    "format": pl.String,
    "room_label": pl.String,
    "fee_bucket": pl.String,
    "contest_count": pl.Int32,
    "filled_rate": pl.Float64,
    "median_effective_rake": pl.Float64,
    "share_under_5pct_rake": pl.Float64,
    "share_true_overlay": pl.Float64,
    "p10_effective_rake": pl.Float64,
    "mean_overlay_usd": pl.Float64,
}

_FORMAT_SQL = """
CASE
    WHEN lower(coalesce(c.contest_name, '')) LIKE '%showdown%' THEN 'showdown'
    WHEN c.contest_name IS NULL OR trim(c.contest_name) = '' THEN coalesce(nullif(lower(c.format), ''), 'classic')
    ELSE 'classic'
END
""".strip()

_FEE_BUCKET_SQL = """
CASE
    WHEN c.entry_fee_usd < 1.0 THEN '<$1'
    WHEN c.entry_fee_usd <= 5.0 THEN '$1-5'
    WHEN c.entry_fee_usd <= 15.0 THEN '$6-15'
    WHEN c.entry_fee_usd <= 33.0 THEN '$16-33'
    WHEN c.entry_fee_usd <= 150.0 THEN '$34-150'
    ELSE '>$150'
END
""".strip()

_SEAT_BUCKET_SQL = """
CASE
    WHEN c.max_entries < 50 THEN '<50'
    WHEN c.max_entries <= 200 THEN '50-200'
    WHEN c.max_entries <= 1000 THEN '201-1000'
    WHEN c.max_entries <= 5000 THEN '1001-5000'
    ELSE '>5000'
END
""".strip()

_START_WINDOW_SQL = """
CASE
    WHEN c.start_time_utc IS NULL THEN 'other'
    WHEN extract(hour FROM timezone('UTC', c.start_time_utc::TIMESTAMPTZ)) BETWEEN 17 AND 18 THEN 'early'
    WHEN extract(hour FROM timezone('UTC', c.start_time_utc::TIMESTAMPTZ)) BETWEEN 20 AND 21 THEN 'afternoon'
    WHEN extract(hour FROM timezone('UTC', c.start_time_utc::TIMESTAMPTZ)) BETWEEN 0 AND 3 THEN 'primetime'
    ELSE 'other'
END
""".strip()

_BASE_WHERE_SQL = """
c.season = 2026
AND c.is_guaranteed = TRUE
AND c.entry_count > 0
AND c.entry_fee_usd > 0.0
AND c.prize_pool_usd > 0.0
AND c.room_label NOT IN ('head_to_head', 'satellite')
AND c.start_time_utc < TIMESTAMPTZ '2026-12-04 00:00:00+00'
AND c.max_entries >= 10
""".strip()


def _resolve_table_ref(connection: duckdb.DuckDBPyConnection, table_name: str) -> str | None:
    rows = connection.execute(
        "SELECT table_schema FROM information_schema.tables WHERE table_name = ?",
        [table_name],
    ).fetchall()
    schemas = {str(row[0]) for row in rows}
    for candidate in ("silver_dfs", "silver", "main"):
        if candidate in schemas:
            return table_name if candidate == "main" else f"{candidate}.{table_name}"
    if schemas:
        first_schema = min(schemas)
        return f"{first_schema}.{table_name}"
    return None


def compute_2026_fill_and_rake_summary(connection: duckdb.DuckDBPyConnection) -> pl.DataFrame:
    """Compute 2026 guaranteed completed contest fill and effective-rake summary by 6 dimensions."""
    contest_ref = _resolve_table_ref(connection, "dfs_contest")
    if contest_ref is None:
        return pl.DataFrame(schema=RAKE_SUMMARY_SCHEMA)
    slate_ref = _resolve_table_ref(connection, "dfs_slate")
    if slate_ref is not None:
        slate_join = f"LEFT JOIN {slate_ref} s ON c.slate_id = s.slate_id"
        slate_type_expr = "CASE WHEN coalesce(s.is_main, FALSE) THEN 'main' ELSE 'non_main' END"
    else:
        slate_join = ""
        slate_type_expr = "'non_main'"

    query = f"""
    WITH base AS (
        SELECT
            {_FORMAT_SQL} AS format,
            c.room_label AS room_label,
            {_FEE_BUCKET_SQL} AS fee_bucket,
            {_SEAT_BUCKET_SQL} AS seat_bucket,
            {slate_type_expr} AS slate_type,
            {_START_WINDOW_SQL} AS start_window,
            c.entry_count,
            c.max_entries,
            c.entry_fee_usd,
            c.prize_pool_usd,
            coalesce(
                c.effective_rake,
                1.0 - c.prize_pool_usd / (c.entry_count * c.entry_fee_usd)
            ) AS effective_rake
        FROM {contest_ref} c
        {slate_join}
        WHERE {_BASE_WHERE_SQL}
    )
    SELECT
        format,
        room_label,
        fee_bucket,
        seat_bucket,
        slate_type,
        start_window,
        CAST(count(*) AS INTEGER) AS contest_count,
        avg(CASE WHEN entry_count >= max_entries THEN 1.0 ELSE 0.0 END) AS filled_rate,
        avg(least(1.0, entry_count * 1.0 / max_entries)) AS mean_fill_ratio,
        median(effective_rake) AS median_effective_rake,
        quantile_cont(effective_rake, 0.10) AS p10_effective_rake,
        avg(CASE WHEN effective_rake < 0.05 THEN 1.0 ELSE 0.0 END) AS share_under_5pct_rake,
        avg(CASE WHEN prize_pool_usd > entry_count * entry_fee_usd THEN 1.0 ELSE 0.0 END) AS share_true_overlay,
        avg(greatest(0.0, prize_pool_usd - entry_count * entry_fee_usd)) AS mean_overlay_usd
    FROM base
    GROUP BY 1, 2, 3, 4, 5, 6
    ORDER BY 1, 2, 3, 4, 5, 6
    """
    rows = connection.execute(query).fetchall()
    if not rows:
        return pl.DataFrame(schema=RAKE_SUMMARY_SCHEMA)
    return pl.DataFrame(rows, schema=RAKE_SUMMARY_SCHEMA, orient="row")


def compute_2026_room_fee_rake_summary(connection: duckdb.DuckDBPyConnection) -> pl.DataFrame:
    """Compute 2026 format x room_label x fee_bucket summary rows ($1-$33 and combined $6-33)."""
    contest_ref = _resolve_table_ref(connection, "dfs_contest")
    if contest_ref is None:
        return pl.DataFrame(schema=ROOM_FEE_SUMMARY_SCHEMA)

    query = f"""
    WITH base AS (
        SELECT
            {_FORMAT_SQL} AS format,
            c.room_label AS room_label,
            {_FEE_BUCKET_SQL} AS fee_bucket,
            c.entry_count,
            c.max_entries,
            c.entry_fee_usd,
            c.prize_pool_usd,
            coalesce(
                c.effective_rake,
                1.0 - c.prize_pool_usd / (c.entry_count * c.entry_fee_usd)
            ) AS effective_rake
        FROM {contest_ref} c
        WHERE {_BASE_WHERE_SQL}
          AND c.entry_fee_usd BETWEEN 1.0 AND 33.0
    ),
    bucketed AS (
        SELECT
            format,
            room_label,
            fee_bucket,
            CAST(count(*) AS INTEGER) AS contest_count,
            avg(CASE WHEN entry_count >= max_entries THEN 1.0 ELSE 0.0 END) AS filled_rate,
            median(effective_rake) AS median_effective_rake,
            avg(CASE WHEN effective_rake < 0.05 THEN 1.0 ELSE 0.0 END) AS share_under_5pct_rake,
            avg(CASE WHEN prize_pool_usd > entry_count * entry_fee_usd THEN 1.0 ELSE 0.0 END) AS share_true_overlay,
            quantile_cont(effective_rake, 0.10) AS p10_effective_rake,
            avg(greatest(0.0, prize_pool_usd - entry_count * entry_fee_usd)) AS mean_overlay_usd
        FROM base
        GROUP BY 1, 2, 3
        UNION ALL
        SELECT
            format,
            room_label,
            '$6-33' AS fee_bucket,
            CAST(count(*) AS INTEGER) AS contest_count,
            avg(CASE WHEN entry_count >= max_entries THEN 1.0 ELSE 0.0 END) AS filled_rate,
            median(effective_rake) AS median_effective_rake,
            avg(CASE WHEN effective_rake < 0.05 THEN 1.0 ELSE 0.0 END) AS share_under_5pct_rake,
            avg(CASE WHEN prize_pool_usd > entry_count * entry_fee_usd THEN 1.0 ELSE 0.0 END) AS share_true_overlay,
            quantile_cont(effective_rake, 0.10) AS p10_effective_rake,
            avg(greatest(0.0, prize_pool_usd - entry_count * entry_fee_usd)) AS mean_overlay_usd
        FROM base
        WHERE fee_bucket IN ('$6-15', '$16-33')
        GROUP BY 1, 2
    )
    SELECT *
    FROM bucketed
    ORDER BY 1, 2, 3
    """
    rows = connection.execute(query).fetchall()
    if not rows:
        return pl.DataFrame(schema=ROOM_FEE_SUMMARY_SCHEMA)
    return pl.DataFrame(rows, schema=ROOM_FEE_SUMMARY_SCHEMA, orient="row")
