"""Read-only UTC DuckDB view catalog, SQL query execution, and per-season table profiling."""

from __future__ import annotations

import csv
import io
import json
import math
import os
import re
import shutil
import tempfile
import weakref
from collections.abc import Sequence
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal, Self

import duckdb

from .sql import json_scalar, quote_name, sql_path
from .store import LakeStore

OutputFormat = Literal["table", "csv", "json"]

_LAKE_SCHEMAS = ("silver", "gold", "bronze_nflverse", "bronze_nflverse_set_aside", "bronze_markets")
_SCHEMA_SQL_LIST = ", ".join(f"'{schema}'" for schema in _LAKE_SCHEMAS)
_STATS_BATCH_SIZE = 60
_DISTINCT_BATCH_SIZE = 3
_NUMERIC_BASE_TYPES = frozenset(
    {
        "TINYINT",
        "SMALLINT",
        "INTEGER",
        "BIGINT",
        "HUGEINT",
        "UTINYINT",
        "USMALLINT",
        "UINTEGER",
        "UBIGINT",
        "FLOAT",
        "DOUBLE",
        "DECIMAL",
        "NUMERIC",
        "REAL",
    }
)
_FLOAT_BASE_TYPES = frozenset({"FLOAT", "DOUBLE", "REAL"})
_ASCII_DIGITS = re.compile(r"^[0-9]+$")

_BRONZE_MARKETS_TABLE_COLUMNS: dict[str, tuple[tuple[str, str], ...]] = {
    "observations": (
        ("observation_id", "VARCHAR"),
        ("cycle_id", "VARCHAR"),
        ("source_name", "VARCHAR"),
        ("endpoint_name", "VARCHAR"),
        ("job_name", "VARCHAR"),
        ("request_url", "VARCHAR"),
        ("request_key", "VARCHAR"),
        ("captured_at_utc", "TIMESTAMP WITH TIME ZONE"),
        ("utc_hour", "VARCHAR"),
        ("http_status", "INTEGER"),
        ("not_modified", "BOOLEAN"),
        ("payload_sha256", "VARCHAR"),
        ("previous_sha256", "VARCHAR"),
        ("wire_bytes", "BIGINT"),
        ("raw_byte_length", "BIGINT"),
        ("elapsed_ms", "DOUBLE"),
        ("completeness_status", "VARCHAR"),
        ("completeness_detail", "VARCHAR"),
        ("item_count", "BIGINT"),
        ("schema_fingerprint", "VARCHAR"),
        ("etag", "VARCHAR"),
        ("last_modified", "VARCHAR"),
        ("source", "VARCHAR"),
        ("dt", "VARCHAR"),
        ("hr", "VARCHAR"),
    ),
    "blobs": (
        ("payload_sha256", "VARCHAR"),
        ("raw_byte_length", "BIGINT"),
        ("zstd_byte_length", "BIGINT"),
        ("first_seen_utc", "TIMESTAMP WITH TIME ZONE"),
        ("utc_hour", "VARCHAR"),
        ("source_name", "VARCHAR"),
        ("endpoint_name", "VARCHAR"),
        ("payload_zstd", "BLOB"),
        ("source", "VARCHAR"),
        ("dt", "VARCHAR"),
        ("hr", "VARCHAR"),
    ),
    "cycles": (
        ("cycle_id", "VARCHAR"),
        ("source_name", "VARCHAR"),
        ("job_name", "VARCHAR"),
        ("started_at_utc", "TIMESTAMP WITH TIME ZONE"),
        ("finished_at_utc", "TIMESTAMP WITH TIME ZONE"),
        ("utc_hour", "VARCHAR"),
        ("cycle_status", "VARCHAR"),
        ("request_count", "BIGINT"),
        ("ok_count", "BIGINT"),
        ("not_modified_count", "BIGINT"),
        ("error_count", "BIGINT"),
        ("total_wire_bytes", "BIGINT"),
        ("completeness_status", "VARCHAR"),
        ("detail", "VARCHAR"),
        ("source", "VARCHAR"),
        ("dt", "VARCHAR"),
        ("hr", "VARCHAR"),
    ),
    "backfill": (
        ("backfill_id", "VARCHAR"),
        ("source_name", "VARCHAR"),
        ("entity_key", "VARCHAR"),
        ("endpoint_name", "VARCHAR"),
        ("window_start_utc", "TIMESTAMP WITH TIME ZONE"),
        ("window_end_utc", "TIMESTAMP WITH TIME ZONE"),
        ("captured_at_utc", "TIMESTAMP WITH TIME ZONE"),
        ("utc_hour", "VARCHAR"),
        ("payload_sha256", "VARCHAR"),
        ("completeness_status", "VARCHAR"),
        ("item_count", "BIGINT"),
        ("cursor_value", "VARCHAR"),
        ("source", "VARCHAR"),
        ("dt", "VARCHAR"),
        ("hr", "VARCHAR"),
    ),
    "dlq": (
        ("dlq_id", "VARCHAR"),
        ("cycle_id", "VARCHAR"),
        ("source_name", "VARCHAR"),
        ("endpoint_name", "VARCHAR"),
        ("request_url", "VARCHAR"),
        ("captured_at_utc", "TIMESTAMP WITH TIME ZONE"),
        ("utc_hour", "VARCHAR"),
        ("error_kind", "VARCHAR"),
        ("http_status", "INTEGER"),
        ("error_message", "VARCHAR"),
        ("body_snippet", "VARCHAR"),
        ("source", "VARCHAR"),
        ("dt", "VARCHAR"),
        ("hr", "VARCHAR"),
    ),
    "drift": (
        ("drift_id", "VARCHAR"),
        ("cycle_id", "VARCHAR"),
        ("source_name", "VARCHAR"),
        ("endpoint_name", "VARCHAR"),
        ("detected_at_utc", "TIMESTAMP WITH TIME ZONE"),
        ("utc_hour", "VARCHAR"),
        ("previous_fingerprint", "VARCHAR"),
        ("current_fingerprint", "VARCHAR"),
        ("added_paths_json", "VARCHAR"),
        ("removed_paths_json", "VARCHAR"),
        ("type_changes_json", "VARCHAR"),
        ("source", "VARCHAR"),
        ("dt", "VARCHAR"),
        ("hr", "VARCHAR"),
    ),
}


@dataclass(frozen=True)
class QueryResult:
    columns: tuple[str, ...]
    rows: tuple[tuple[object, ...], ...]


@dataclass(frozen=True)
class ColumnSeasonProfile:
    season: int | str | None
    column: str
    data_type: str
    row_count: int
    non_null_count: int
    null_rate: float
    distinct_count: int
    min_value: float | None = None
    median_value: float | None = None
    max_value: float | None = None


@dataclass(frozen=True)
class TableProfileResult:
    table: str
    has_season: bool
    entries: tuple[ColumnSeasonProfile, ...]


def _register_parquet_view(connection: duckdb.DuckDBPyConnection, schema: str, name: str, parquet_source: Path) -> None:
    connection.execute(
        f"CREATE VIEW {quote_name(schema)}.{quote_name(name)} AS "
        f"SELECT * FROM read_parquet('{sql_path(parquet_source)}', union_by_name=true)"
    )


def _register_hive_parquet_view(
    connection: duckdb.DuckDBPyConnection, schema: str, name: str, parquet_glob: Path
) -> None:
    connection.execute(
        f"CREATE VIEW {quote_name(schema)}.{quote_name(name)} AS "
        f"SELECT * FROM read_parquet('{sql_path(parquet_glob)}', "
        "hive_partitioning=true, union_by_name=true, hive_types_autocast=false)"
    )


def _register_empty_typed_view(
    connection: duckdb.DuckDBPyConnection,
    schema: str,
    name: str,
    columns: Sequence[tuple[str, str]],
) -> None:
    selects = ", ".join(f"CAST(NULL AS {dtype}) AS {quote_name(col)}" for col, dtype in columns)
    connection.execute(f"CREATE VIEW {quote_name(schema)}.{quote_name(name)} AS SELECT {selects} WHERE false")


def _register_model_layer_views(
    connection: duckdb.DuckDBPyConnection,
    schema: str,
    layer_dir: Path,
    registered: set[str],
) -> None:
    if not layer_dir.is_dir():
        return
    for parquet_file in sorted(layer_dir.glob("*.parquet")):
        if parquet_file.is_file():
            view_name = parquet_file.stem
            if view_name in registered:
                raise ValueError(f"duplicate {schema} table name {view_name!r} in {layer_dir}")
            registered.add(view_name)
            _register_parquet_view(connection, schema, view_name, parquet_file)
    for subdir in sorted(layer_dir.iterdir()):
        if subdir.is_dir() and any(path.is_file() for path in subdir.glob("*.parquet")):
            view_name = subdir.name
            if view_name in registered:
                raise ValueError(f"duplicate {schema} table name {view_name!r} in {layer_dir}")
            registered.add(view_name)
            _register_parquet_view(connection, schema, view_name, subdir / "*.parquet")


def _register_lake_views(connection: duckdb.DuckDBPyConnection, lake: LakeStore) -> None:
    for schema in _LAKE_SCHEMAS:
        connection.execute(f"CREATE SCHEMA {quote_name(schema)}")

    silver_registered: set[str] = set()
    _register_model_layer_views(connection, "silver", lake.silver_nfl_dir, silver_registered)
    _register_model_layer_views(connection, "silver", lake.silver_markets_dir, silver_registered)

    gold_registered: set[str] = set()
    _register_model_layer_views(connection, "gold", lake.gold_features_dir, gold_registered)
    _register_model_layer_views(connection, "gold", lake.gold_projections_dir, gold_registered)
    _register_model_layer_views(connection, "gold", lake.gold_market_signals_dir, gold_registered)

    for schema, layer_dir in (("bronze_nflverse", lake.clean_dir), ("bronze_nflverse_set_aside", lake.set_aside_dir)):
        if not layer_dir.is_dir():
            continue
        for subdir in sorted(layer_dir.iterdir()):
            if subdir.is_dir() and any(path.is_file() for path in subdir.glob("*.parquet")):
                _register_parquet_view(connection, schema, subdir.name, subdir / "*.parquet")

    if lake.markets_dir.is_dir():
        for table_name, columns in _BRONZE_MARKETS_TABLE_COLUMNS.items():
            table_dir = lake.markets_dir / table_name
            if table_dir.is_dir() and any(path.is_file() for path in table_dir.rglob("*.parquet")):
                _register_hive_parquet_view(connection, "bronze_markets", table_name, table_dir / "**" / "*.parquet")
            else:
                _register_empty_typed_view(connection, "bronze_markets", table_name, columns)


def _cleanup_catalog(connection: duckdb.DuckDBPyConnection, catalog_dir: Path) -> None:
    try:
        connection.close()
    finally:
        shutil.rmtree(catalog_dir, ignore_errors=True)


class LakeConnection:
    """Read-only UTC DuckDB connection whose temporary catalog directory is deleted on close."""

    def __init__(self, connection: duckdb.DuckDBPyConnection, catalog_dir: Path) -> None:
        self._connection = connection
        self._catalog_dir = catalog_dir
        self._closed = False
        self._finalizer = weakref.finalize(self, _cleanup_catalog, connection, catalog_dir)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._connection, name)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._finalizer.detach()
        _cleanup_catalog(self._connection, self._catalog_dir)

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        self.close()


def connect_lake(root_dir: Path | str | None = None, *, snapshot: str | None = None) -> LakeConnection:
    """Open a read-only UTC DuckDB connection with medallion lake schemas registered."""
    lake = LakeStore(Path(root_dir or os.getenv("NFL_LAKE_ROOT") or "data").resolve())
    if not lake.root_dir.is_dir():
        raise FileNotFoundError(f"lake directory not found: {lake.root_dir}")
    if snapshot is not None:
        lake = lake.snapshot_store(snapshot)

    # DuckDB 2 cannot open `:memory:` with `read_only=True`, so stage views in a temp catalog file and reopen read-only.
    catalog_dir = Path(tempfile.mkdtemp(prefix="nfl_lake_catalog_"))
    catalog_path = catalog_dir / "catalog.duckdb"
    read_conn: duckdb.DuckDBPyConnection | None = None
    try:
        write_conn = duckdb.connect(str(catalog_path))
        try:
            _register_lake_views(write_conn, lake)
        finally:
            write_conn.close()
        read_conn = duckdb.connect(str(catalog_path), read_only=True)
        read_conn.execute("SET TimeZone = 'UTC'")
        read_conn.execute("SET search_path = 'silver,gold,bronze_nflverse,bronze_nflverse_set_aside,bronze_markets'")
    except BaseException:
        if read_conn is not None:
            read_conn.close()
        shutil.rmtree(catalog_dir, ignore_errors=True)
        raise
    return LakeConnection(read_conn, catalog_dir)


def run_read_only_query(connection: duckdb.DuckDBPyConnection | LakeConnection, sql: str) -> QueryResult:
    """Validate and execute a single read-only SELECT statement against the lake connection."""
    if not sql or not sql.strip():
        raise ValueError("SQL query must not be empty")
    statements = duckdb.extract_statements(sql)
    if not statements:
        raise ValueError("SQL query must contain a SELECT statement")
    if len(statements) != 1:
        raise ValueError(f"expected a single SQL statement, got {len(statements)}")
    # A `read_only=True` DuckDB connection still permits `COPY ... TO`, `CREATE TEMP TABLE`, `SET`, and `PRAGMA`.
    if statements[0].type != duckdb.StatementType.SELECT:
        raise ValueError(f"read-only SELECT queries only; {statements[0].type.name} statements are not allowed")
    cursor = connection.execute(statements[0])
    columns = tuple(description[0] for description in (cursor.description or ()))
    rows = tuple(tuple(row) for row in cursor.fetchall())
    return QueryResult(columns=columns, rows=rows)


def _resolve_table(connection: duckdb.DuckDBPyConnection | LakeConnection, table: str) -> tuple[str, str]:
    if not table or not table.strip():
        raise ValueError("table name must not be empty")
    rows = connection.execute(
        f"""
        SELECT schema_name, view_name
        FROM duckdb_views()
        WHERE NOT internal
          AND schema_name IN ({_SCHEMA_SQL_LIST})
        ORDER BY schema_name, view_name
        """
    ).fetchall()
    available = {(str(schema_name), str(view_name)) for schema_name, view_name in rows}
    if "." in table:
        parts = table.split(".")
        if len(parts) != 2 or not parts[0] or not parts[1]:
            raise ValueError(f"invalid table name: {table}")
        schema_name, view_name = parts
        if schema_name not in _LAKE_SCHEMAS or (schema_name, view_name) not in available:
            raise ValueError(f"unknown table: {table}")
        return schema_name, view_name
    for schema_name in _LAKE_SCHEMAS:
        if (schema_name, table) in available:
            return schema_name, table
    raise ValueError(f"unknown table: {table}")


def _base_type(data_type: str) -> str:
    return data_type.upper().split("(", 1)[0].strip()


def _normalize_season(raw_season: object) -> int | str | None:
    if raw_season is None:
        return None
    if isinstance(raw_season, bool):
        return str(raw_season)
    if isinstance(raw_season, int):
        return raw_season
    if isinstance(raw_season, float):
        if math.isfinite(raw_season) and raw_season.is_integer():
            return int(raw_season)
        return str(raw_season)
    if isinstance(raw_season, Decimal):
        if raw_season.is_finite() and raw_season == int(raw_season):
            return int(raw_season)
        return str(raw_season)
    if isinstance(raw_season, str):
        stripped = raw_season.strip()
        if _ASCII_DIGITS.match(stripped):
            return int(stripped)
        return raw_season
    return str(raw_season)


def _season_group_key(raw_season: object) -> tuple[object, ...]:
    if raw_season is None:
        return ("none",)
    if isinstance(raw_season, float) and math.isnan(raw_season):
        return ("nan",)
    return ("value", type(raw_season), raw_season)


def _finite_float(value: object) -> float | None:
    if value is None:
        return None
    number = float(value)
    return number if math.isfinite(number) else None


def _chunked(items: Sequence[str], size: int) -> list[Sequence[str]]:
    return [items[index : index + size] for index in range(0, len(items), size)]


def profile_table(
    connection: duckdb.DuckDBPyConnection | LakeConnection,
    table: str,
    columns: Sequence[str] | None = None,
) -> TableProfileResult:
    """Profile per-season coverage, null rates, numeric summary stats, and distinct counts for a lake table."""
    schema_name, view_name = _resolve_table(connection, table)
    canonical_table = f"{schema_name}.{view_name}"
    qualified_sql = f"{quote_name(schema_name)}.{quote_name(view_name)}"

    describe_rows = connection.execute(f"DESCRIBE {qualified_sql}").fetchall()
    column_types = {str(row[0]): str(row[1]) for row in describe_rows}
    all_columns = [str(row[0]) for row in describe_rows]
    if columns:
        selected_columns: list[str] = []
        seen_columns: set[str] = set()
        for col in columns:
            if col not in column_types:
                raise ValueError(f"unknown column {col!r} in {canonical_table}")
            if col not in seen_columns:
                seen_columns.add(col)
                selected_columns.append(col)
    else:
        selected_columns = all_columns

    has_season = "season" in column_types
    group_select = '"season", ' if has_season else ""
    group_clause = (
        ' GROUP BY "season" ORDER BY TRY_CAST("season" AS INTEGER) NULLS FIRST, "season" NULLS FIRST'
        if has_season
        else ""
    )

    ordered_groups: list[tuple[tuple[object, ...], int | str | None, int]] = []
    stats_by_group: dict[tuple[object, ...], dict[str, tuple[int, float | None, float | None, float | None]]] = {}
    distinct_by_group: dict[tuple[object, ...], dict[str, int]] = {}

    for batch_index, batch_columns in enumerate(_chunked(selected_columns, _STATS_BATCH_SIZE)):
        select_exprs = [f"{group_select}count(*) AS _row_count"]
        numeric_flags: list[bool] = []
        for col_index, col in enumerate(batch_columns):
            col_ident = quote_name(col)
            base = _base_type(column_types[col])
            is_numeric = base in _NUMERIC_BASE_TYPES
            numeric_flags.append(is_numeric)
            select_exprs.append(f"count({col_ident}) AS _non_null_{col_index}")
            if is_numeric:
                metric_expr = (
                    f"CASE WHEN isfinite({col_ident}) THEN {col_ident} END" if base in _FLOAT_BASE_TYPES else col_ident
                )
                select_exprs.append(f"CAST(min({metric_expr}) AS DOUBLE) AS _min_{col_index}")
                select_exprs.append(f"CAST(median({metric_expr}) AS DOUBLE) AS _med_{col_index}")
                select_exprs.append(f"CAST(max({metric_expr}) AS DOUBLE) AS _max_{col_index}")

        sql = f"SELECT {', '.join(select_exprs)} FROM {qualified_sql}{group_clause}"
        rows = connection.execute(sql).fetchall()
        for row in rows:
            offset = 0
            if has_season:
                raw_season = row[0]
                group_key = _season_group_key(raw_season)
                normalized_season = _normalize_season(raw_season)
                offset = 1
            else:
                group_key = ("all",)
                normalized_season = None
            row_count = int(row[offset])
            offset += 1
            if batch_index == 0:
                ordered_groups.append((group_key, normalized_season, row_count))
                stats_by_group[group_key] = {}
                distinct_by_group[group_key] = {}

            group_stats = stats_by_group[group_key]
            for col, is_numeric in zip(batch_columns, numeric_flags, strict=True):
                non_null_count = int(row[offset])
                offset += 1
                if is_numeric:
                    min_val = _finite_float(row[offset])
                    median_val = _finite_float(row[offset + 1])
                    max_val = _finite_float(row[offset + 2])
                    offset += 3
                else:
                    min_val = median_val = max_val = None
                group_stats[col] = (non_null_count, min_val, median_val, max_val)

    if ordered_groups:
        for batch_columns in _chunked(selected_columns, _DISTINCT_BATCH_SIZE):
            select_exprs = []
            if has_season:
                select_exprs.append('"season"')
            for col_index, col in enumerate(batch_columns):
                select_exprs.append(f"count(DISTINCT {quote_name(col)}) AS _distinct_{col_index}")
            sql = f"SELECT {', '.join(select_exprs)} FROM {qualified_sql}{group_clause}"
            for row in connection.execute(sql).fetchall():
                if has_season:
                    group_key = _season_group_key(row[0])
                    distinct_values = row[1:]
                else:
                    group_key = ("all",)
                    distinct_values = row
                group_distincts = distinct_by_group[group_key]
                for col, distinct_val in zip(batch_columns, distinct_values, strict=True):
                    group_distincts[col] = int(distinct_val)

    entries: list[ColumnSeasonProfile] = []
    for group_key, normalized_season, row_count in ordered_groups:
        group_stats = stats_by_group[group_key]
        group_distincts = distinct_by_group[group_key]
        for col in selected_columns:
            non_null_count, min_val, median_val, max_val = group_stats[col]
            null_rate = 0.0 if row_count == 0 else (row_count - non_null_count) / row_count
            entries.append(
                ColumnSeasonProfile(
                    season=normalized_season,
                    column=col,
                    data_type=column_types[col],
                    row_count=row_count,
                    non_null_count=non_null_count,
                    null_rate=null_rate,
                    distinct_count=group_distincts[col],
                    min_value=min_val,
                    median_value=median_val,
                    max_value=max_val,
                )
            )
    return TableProfileResult(table=canonical_table, has_season=has_season, entries=tuple(entries))


def _unique_column_keys(columns: Sequence[str]) -> tuple[str, ...]:
    used: set[str] = set()
    keys: list[str] = []
    for col in columns:
        candidate = col
        suffix = 2
        while candidate in used:
            candidate = f"{col}_{suffix}"
            suffix += 1
        used.add(candidate)
        keys.append(candidate)
    return tuple(keys)


def _format_table_grid(headers: Sequence[str], rows: Sequence[Sequence[str]], right_aligned: Sequence[bool]) -> str:
    widths = [
        max(len(header), *(len(row[col_index]) for row in rows)) if rows else len(header)
        for col_index, header in enumerate(headers)
    ]
    lines = [
        "  ".join(
            header.rjust(widths[col_index]) if right_aligned[col_index] else header.ljust(widths[col_index])
            for col_index, header in enumerate(headers)
        ),
        "  ".join("-" * widths[col_index] for col_index in range(len(headers))),
    ]
    for row in rows:
        lines.append(
            "  ".join(
                cell.rjust(widths[col_index]) if right_aligned[col_index] else cell.ljust(widths[col_index])
                for col_index, cell in enumerate(row)
            )
        )
    return "\n".join(lines)


def _is_numeric_cell(value: object) -> bool:
    return isinstance(value, int | float | Decimal) and not isinstance(value, bool)


def format_query_result(result: QueryResult, output_format: OutputFormat) -> str:
    """Format a QueryResult as a fixed-width table, CSV, or JSON."""
    if output_format == "json":
        keys = _unique_column_keys(result.columns)
        payload = [{key: json_scalar(value) for key, value in zip(keys, row, strict=True)} for row in result.rows]
        return json.dumps(payload, indent=2, allow_nan=False)
    if output_format == "csv":
        buffer = io.StringIO()
        writer = csv.writer(buffer, lineterminator="\n")
        writer.writerow(result.columns)
        for row in result.rows:
            writer.writerow(["" if value is None else str(value) for value in row])
        return buffer.getvalue().rstrip("\n")
    if output_format == "table":
        if not result.columns:
            return ""
        text_rows = [["NULL" if value is None else str(value) for value in row] for row in result.rows]
        right_aligned = [
            any(row[col_index] is not None for row in result.rows)
            and all(row[col_index] is None or _is_numeric_cell(row[col_index]) for row in result.rows)
            for col_index in range(len(result.columns))
        ]
        return _format_table_grid(result.columns, text_rows, right_aligned)
    raise ValueError(f"unsupported output format: {output_format}")


def _format_metric(value: float | None) -> str:
    if value is None:
        return ""
    if value == 0.0:
        return "0"
    if value.is_integer() and abs(value) < 1e12:
        return str(int(value))
    return f"{value:.6g}"


def format_table_profile(profile: TableProfileResult, output_format: OutputFormat) -> str:
    """Format a TableProfileResult as a fixed-width table, CSV, or JSON."""
    if output_format == "json":
        payload = {
            "table": profile.table,
            "has_season": profile.has_season,
            "entries": [
                {
                    "season": json_scalar(entry.season),
                    "column": entry.column,
                    "data_type": entry.data_type,
                    "row_count": entry.row_count,
                    "non_null_count": entry.non_null_count,
                    "null_rate": json_scalar(entry.null_rate),
                    "distinct_count": entry.distinct_count,
                    "min_value": json_scalar(entry.min_value),
                    "median_value": json_scalar(entry.median_value),
                    "max_value": json_scalar(entry.max_value),
                }
                for entry in profile.entries
            ],
        }
        return json.dumps(payload, indent=2, allow_nan=False)

    csv_headers = (
        "season",
        "column",
        "data_type",
        "row_count",
        "non_null_count",
        "null_rate",
        "distinct_count",
        "min_value",
        "median_value",
        "max_value",
    )
    if output_format == "csv":
        buffer = io.StringIO()
        writer = csv.writer(buffer, lineterminator="\n")
        writer.writerow(csv_headers)
        for entry in profile.entries:
            writer.writerow(
                [
                    "" if entry.season is None else str(entry.season),
                    entry.column,
                    entry.data_type,
                    str(entry.row_count),
                    str(entry.non_null_count),
                    str(entry.null_rate),
                    str(entry.distinct_count),
                    "" if entry.min_value is None else str(entry.min_value),
                    "" if entry.median_value is None else str(entry.median_value),
                    "" if entry.max_value is None else str(entry.max_value),
                ]
            )
        return buffer.getvalue().rstrip("\n")

    if output_format == "table":
        table_headers = (
            "season",
            "column",
            "type",
            "rows",
            "non_null",
            "null_rate",
            "distinct",
            "min",
            "median",
            "max",
        )
        rows = [
            [
                "ALL" if not profile.has_season else ("NULL" if entry.season is None else str(entry.season)),
                entry.column,
                entry.data_type,
                f"{entry.row_count:,}",
                f"{entry.non_null_count:,}",
                f"{entry.null_rate:.4f}",
                f"{entry.distinct_count:,}",
                _format_metric(entry.min_value),
                _format_metric(entry.median_value),
                _format_metric(entry.max_value),
            ]
            for entry in profile.entries
        ]
        right_aligned = (True, False, False, True, True, True, True, True, True, True)
        header_line = f"{profile.table} ({len(profile.entries)} entries)"
        return f"{header_line}\n{_format_table_grid(table_headers, rows, right_aligned)}"

    raise ValueError(f"unsupported output format: {output_format}")
