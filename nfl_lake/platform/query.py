"""Read-only UTC DuckDB view catalog and SQL query execution."""

from __future__ import annotations

import csv
import io
import json
import os
import shutil
import tempfile
import weakref
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal, Self

import duckdb

from nfl_lake.bronze.streams.spool import MARKET_TABLE_SPECS

from .sql import duckdb_connect_config, json_scalar, quote_name, sql_path
from .store import LakeStore

OutputFormat = Literal["table", "csv", "json"]

_LAKE_SCHEMAS = ("silver", "gold", "bronze_nflverse", "bronze_nflverse_set_aside", "bronze_markets")
_DUCKDB_MARKET_TYPES = {
    "s": "VARCHAR",
    "t": "TIMESTAMP WITH TIME ZONE",
    "i": "INTEGER",
    "b": "BIGINT",
    "d": "DOUBLE",
    "bool": "BOOLEAN",
    "blob": "BLOB",
}


@dataclass(frozen=True)
class QueryResult:
    columns: tuple[str, ...]
    rows: tuple[tuple[object, ...], ...]


def _register_parquet_view(
    connection: duckdb.DuckDBPyConnection,
    schema: str,
    name: str,
    parquet_source: Path,
    *,
    hive: bool = False,
) -> None:
    options = "hive_partitioning=true, union_by_name=true, hive_types_autocast=false" if hive else "union_by_name=true"
    connection.execute(
        f"CREATE VIEW {quote_name(schema)}.{quote_name(name)} AS "
        f"SELECT * FROM read_parquet('{sql_path(parquet_source)}', {options})"
    )


def _register_model_layer_views(
    connection: duckdb.DuckDBPyConnection,
    schema: str,
    layer_dir: Path,
    registered: set[str],
) -> None:
    if not layer_dir.is_dir():
        return
    candidates: list[tuple[str, Path]] = [
        (parquet_file.stem, parquet_file)
        for parquet_file in sorted(layer_dir.glob("*.parquet"))
        if parquet_file.is_file()
    ] + [
        (subdir.name, subdir / "*.parquet")
        for subdir in sorted(layer_dir.iterdir())
        if subdir.is_dir() and any(path.is_file() for path in subdir.glob("*.parquet"))
    ]
    for view_name, source in candidates:
        if view_name in registered:
            raise ValueError(f"duplicate {schema} table name {view_name!r} in {layer_dir}")
        registered.add(view_name)
        _register_parquet_view(connection, schema, view_name, source)


def _register_lake_views(connection: duckdb.DuckDBPyConnection, lake: LakeStore) -> None:
    for schema in _LAKE_SCHEMAS:
        connection.execute(f"CREATE SCHEMA {quote_name(schema)}")

    silver_registered: set[str] = set()
    _register_model_layer_views(connection, "silver", lake.silver_nfl_dir, silver_registered)
    _register_model_layer_views(connection, "silver", lake.silver_markets_dir, silver_registered)
    _register_model_layer_views(connection, "silver", lake.silver_dir / "dfs", silver_registered)

    gold_registered: set[str] = set()
    for gold_dir in (lake.gold_features_dir, lake.gold_projections_dir, lake.gold_market_signals_dir):
        _register_model_layer_views(connection, "gold", gold_dir, gold_registered)

    for schema, layer_dir in (("bronze_nflverse", lake.clean_dir), ("bronze_nflverse_set_aside", lake.set_aside_dir)):
        if layer_dir.is_dir():
            for subdir in sorted(layer_dir.iterdir()):
                if subdir.is_dir() and any(path.is_file() for path in subdir.glob("*.parquet")):
                    _register_parquet_view(connection, schema, subdir.name, subdir / "*.parquet")

    if lake.markets_dir.is_dir():
        for table_name, spec in MARKET_TABLE_SPECS.items():
            if table_name == "blobs":
                continue
            table_dir = lake.markets_dir / table_name
            if table_dir.is_dir() and any(path.is_file() for path in table_dir.rglob("*.parquet")):
                _register_parquet_view(
                    connection, "bronze_markets", table_name, table_dir / "**" / "*.parquet", hive=True
                )
            else:
                cols = [
                    *((col_name, _DUCKDB_MARKET_TYPES[type_code]) for col_name, type_code, _ in spec.columns),
                    ("source", "VARCHAR"),
                    ("dt", "VARCHAR"),
                    ("hr", "VARCHAR"),
                ]
                selects = ", ".join(f"CAST(NULL AS {dtype}) AS {quote_name(col)}" for col, dtype in cols)
                connection.execute(
                    f"CREATE VIEW {quote_name('bronze_markets')}.{quote_name(table_name)} AS SELECT {selects} WHERE false"
                )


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
    config = duckdb_connect_config()
    connect_kwargs: dict[str, Any] = {"config": config} if config else {}
    try:
        write_conn = duckdb.connect(str(catalog_path), **connect_kwargs)
        try:
            _register_lake_views(write_conn, lake)
        finally:
            write_conn.close()
        read_conn = duckdb.connect(str(catalog_path), read_only=True, **connect_kwargs)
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


def _format_csv(headers: Sequence[str], rows: Iterable[Sequence[str]]) -> str:
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(headers)
    writer.writerows(rows)
    return buffer.getvalue().rstrip("\n")


def _format_table_grid(headers: Sequence[str], rows: Sequence[Sequence[str]], right_aligned: Sequence[bool]) -> str:
    widths = [
        max(len(header), *(len(row[col_index]) for row in rows)) if rows else len(header)
        for col_index, header in enumerate(headers)
    ]

    def _join_row(cells: Sequence[str]) -> str:
        return "  ".join(
            cell.rjust(widths[i]) if right_aligned[i] else cell.ljust(widths[i]) for i, cell in enumerate(cells)
        )

    return "\n".join([_join_row(headers), "  ".join("-" * w for w in widths), *(_join_row(row) for row in rows)])


def _is_numeric_cell(value: object) -> bool:
    return isinstance(value, int | float | Decimal) and not isinstance(value, bool)


def format_query_result(result: QueryResult, output_format: OutputFormat) -> str:
    """Format a QueryResult as a fixed-width table, CSV, or JSON."""
    if output_format == "json":
        keys = _unique_column_keys(result.columns)
        payload = [{key: json_scalar(value) for key, value in zip(keys, row, strict=True)} for row in result.rows]
        return json.dumps(payload, indent=2, allow_nan=False)
    if output_format == "csv":
        return _format_csv(
            result.columns, (["" if value is None else str(value) for value in row] for row in result.rows)
        )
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
