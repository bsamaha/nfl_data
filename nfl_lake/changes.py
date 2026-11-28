"""What a core or feature build changes: a staged table compared with the published one, row by row on its key.

The result is for a person to read before trusting a build; the checks decide whether a build publishes. The one
exception is a feature build from the same core files, code, DraftKings rules and DuckDB version as the published
one: `build_feature_tables` compares it with a tolerance of 0 and publishes nothing when the comparison reports a
change.

Two floating-point values are the same when they differ by at most the tolerance, `SAME_FLOAT_TOLERANCE` unless the
caller passes another, times the larger of 1 and their size, and at a tolerance of 0 when they are equal and have the
same sign. Upstream republishes play-by-play and player stats with sums such as EPA a few units of the last binary
digit apart; section 2.21 of docs/DATA_VERIFICATION.md has the measurements.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from pathlib import Path

import duckdb

from .sql import sql_path
from .store import compute_file_sha256

SAME_FLOAT_TOLERANCE = 1e-9
_FLOAT_TYPES = frozenset({"DOUBLE", "FLOAT"})


def floats_differ_sql(old_value: str, new_value: str, tolerance: float = SAME_FLOAT_TOLERANCE) -> str:
    """A DuckDB condition that two floating-point values differ by more than `tolerance` times the larger of 1 and
    their size. A value against NULL differs, and so does NaN or an infinity against any other value.

    At a tolerance of 0 two values are the same only when they are equal and have the same sign: DuckDB's `=` and
    `IS DISTINCT FROM` take `-0.0` and `0.0` as equal, and here they differ."""
    if tolerance == 0:
        return (
            f"({old_value} IS DISTINCT FROM {new_value} OR signbit({old_value}) IS DISTINCT FROM signbit({new_value}))"
        )
    return (
        f"({old_value} IS DISTINCT FROM {new_value} AND NOT coalesce(isfinite({old_value}) AND isfinite({new_value})"
        f" AND abs({old_value} - {new_value}) <= {tolerance!r} * greatest(1, abs({old_value}), abs({new_value})),"
        " false))"
    )


@dataclass
class TableChange:
    table_name: str
    rows_before: int = 0
    rows_after: int = 0
    added_rows: int = 0
    removed_rows: int = 0
    changed_rows: int = 0
    changed_columns: dict[str, int] = field(default_factory=dict)
    added_columns: list[str] = field(default_factory=list)
    removed_columns: list[str] = field(default_factory=list)
    retyped_columns: list[str] = field(default_factory=list)
    not_compared: str = ""

    @property
    def unchanged(self) -> bool:
        return not (
            self.added_rows
            or self.removed_rows
            or self.changed_rows
            or self.added_columns
            or self.removed_columns
            or self.retyped_columns
            or self.not_compared
        )


def _add_new(known: list[str], found: Iterable[str]) -> None:
    """A table in several files has one list for all of them, with each entry once."""
    known.extend(entry for entry in found if entry not in known)


def _count_rows(connection: duckdb.DuckDBPyConnection, parquet_path: Path) -> int:
    return int(connection.sql(f"SELECT count(*) FROM read_parquet('{sql_path(parquet_path)}')").fetchall()[0][0])


def _column_types(connection: duckdb.DuckDBPyConnection, parquet_path: Path) -> dict[str, str]:
    described = connection.sql(f"DESCRIBE SELECT * FROM read_parquet('{sql_path(parquet_path)}')").fetchall()
    return {column_name: column_type for column_name, column_type, *_ in described}


def compare_table(
    connection: duckdb.DuckDBPyConnection,
    table_name: str,
    key_columns: Sequence[str],
    published_files: Sequence[Path],
    staged_files: Sequence[Path],
    *,
    float_tolerance: float = SAME_FLOAT_TOLERANCE,
) -> TableChange:
    """Compare a table file by file; a table in several files pairs them by name.

    A floating-point value has changed when it moved by more than `float_tolerance` times the larger of 1 and its
    size, so a tolerance of 0 counts every difference, a zero's sign too.
    """
    change = TableChange(table_name)
    published_by_name = {path.name: path for path in published_files}
    staged_by_name = {path.name: path for path in staged_files}
    key_list = ", ".join(f'"{column_name}"' for column_name in key_columns)
    changed_columns: dict[str, int] = {}
    for file_name in sorted(published_by_name.keys() | staged_by_name.keys()):
        published_path, staged_path = published_by_name.get(file_name), staged_by_name.get(file_name)
        if published_path is None or staged_path is None:
            if staged_path is not None:
                row_count = _count_rows(connection, staged_path)
                change.rows_after += row_count
                change.added_rows += row_count
            else:
                row_count = _count_rows(connection, published_path)
                change.rows_before += row_count
                change.removed_rows += row_count
            continue

        try:
            same_bytes = published_path.stat().st_size == staged_path.stat().st_size and compute_file_sha256(
                published_path
            ) == compute_file_sha256(staged_path)
        except OSError:
            same_bytes = False
        if same_bytes:
            row_count = _count_rows(connection, staged_path)
            change.rows_before += row_count
            change.rows_after += row_count
            continue

        published_types, staged_types = (
            _column_types(connection, published_path),
            _column_types(connection, staged_path),
        )
        shared_columns = [column_name for column_name in staged_types if column_name in published_types]
        retyped_columns = [
            column_name for column_name in shared_columns if published_types[column_name] != staged_types[column_name]
        ]
        _add_new(change.added_columns, (name for name in staged_types if name not in published_types))
        _add_new(change.removed_columns, (name for name in published_types if name not in staged_types))
        _add_new(
            change.retyped_columns,
            (f"{name} {published_types[name]} -> {staged_types[name]}" for name in retyped_columns),
        )
        # A column whose type changed is read in its new type on both sides. The same value in another type has
        # another hash, and a value the new type cannot hold reads as empty, which counts as a change.
        published_values = ", ".join(
            f'TRY_CAST("{column_name}" AS {staged_types[column_name]}) AS "{column_name}"'
            if column_name in retyped_columns
            else f'"{column_name}"'
            for column_name in shared_columns
        )
        published_rows = f"(SELECT {published_values} FROM read_parquet('{sql_path(published_path)}'))"
        staged_rows = f"read_parquet('{sql_path(staged_path)}')"
        value_columns = [column_name for column_name in shared_columns if column_name not in key_columns]
        float_columns = [column_name for column_name in value_columns if staged_types[column_name] in _FLOAT_TYPES]
        hashed_list = ", ".join(
            f'"{column_name}"' for column_name in shared_columns if column_name not in float_columns
        )
        float_list = "".join(f', "{column_name}"' for column_name in float_columns)
        row_hashes = f"""
            WITH published AS (
                SELECT {key_list}, hash({hashed_list}) AS row_hash{float_list}, true AS present FROM {published_rows}
            ),
            staged AS (
                SELECT {key_list}, hash({hashed_list}) AS row_hash{float_list}, true AS present FROM {staged_rows}
            )
        """
        row_differs = " OR ".join(
            [
                "published.row_hash != staged.row_hash",
                *(
                    floats_differ_sql(f'published."{column_name}"', f'staged."{column_name}"', float_tolerance)
                    for column_name in float_columns
                ),
            ]
        )
        rows_before, rows_after, added_rows, removed_rows, changed_rows = connection.sql(
            f"""{row_hashes}
            SELECT count(published.present), count(staged.present),
                   count(*) FILTER (WHERE published.present IS NULL),
                   count(*) FILTER (WHERE staged.present IS NULL),
                   count(*) FILTER (WHERE published.present AND staged.present AND ({row_differs}))
            FROM published FULL OUTER JOIN staged USING ({key_list})"""
        ).fetchall()[0]
        change.rows_before += rows_before
        change.rows_after += rows_after
        change.added_rows += added_rows
        change.removed_rows += removed_rows
        change.changed_rows += changed_rows
        if changed_rows and value_columns:
            column_differs: list[str] = []
            for column_name in value_columns:
                old_value, new_value = f'old."{column_name}"', f'new."{column_name}"'
                column_differs.append(
                    floats_differ_sql(old_value, new_value, float_tolerance)
                    if column_name in float_columns
                    else f"{old_value} IS DISTINCT FROM {new_value}"
                )
            differing = ", ".join(f"count(*) FILTER (WHERE {condition})" for condition in column_differs)
            differing_counts = connection.sql(
                f"""{row_hashes},
                changed AS (
                    SELECT {key_list} FROM published JOIN staged USING ({key_list})
                    WHERE {row_differs}
                )
                SELECT {differing}
                FROM changed
                JOIN {published_rows} old USING ({key_list})
                JOIN {staged_rows} new USING ({key_list})"""
            ).fetchall()[0]
            for column_name, differing_rows in zip(value_columns, differing_counts, strict=True):
                if differing_rows:
                    changed_columns[column_name] = changed_columns.get(column_name, 0) + differing_rows
    change.changed_columns = dict(sorted(changed_columns.items(), key=lambda item: (-item[1], item[0])))
    return change


def format_table_change(change: TableChange, column_limit: int = 6) -> str:
    """One line a person can scan: the row counts, then what differs."""
    name_prefix = f"{change.table_name:<25} "
    if change.not_compared:
        return f"{name_prefix}could not be compared: {change.not_compared}"
    if change.rows_before == change.rows_after:
        row_counts = f"{change.rows_after:,} rows"
    else:
        row_counts = f"{change.rows_before:,} -> {change.rows_after:,} rows"
    if change.unchanged:
        return f"{name_prefix}{row_counts}: no change"
    details: list[str] = []
    if change.added_rows:
        details.append(f"{change.added_rows:,} added")
    if change.removed_rows:
        details.append(f"{change.removed_rows:,} removed")
    if change.changed_rows:
        columns = [
            f"{column_name} {count:,}" for column_name, count in list(change.changed_columns.items())[:column_limit]
        ]
        if len(change.changed_columns) > column_limit:
            columns.append(f"and {len(change.changed_columns) - column_limit} more columns")
        details.append(f"{change.changed_rows:,} changed ({', '.join(columns)})")
    if change.added_columns:
        details.append(f"new column(s) {', '.join(change.added_columns)}")
    if change.removed_columns:
        details.append(f"dropped column(s) {', '.join(change.removed_columns)}")
    if change.retyped_columns:
        details.append(f"retyped {', '.join(change.retyped_columns)}")
    return f"{name_prefix}{row_counts}: {'; '.join(details)}"
