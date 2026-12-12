"""What a Silver or Gold build changes: a staged table compared with the published one, row by row on its key.

The result is for a person to read before trusting a build; the checks decide whether a build publishes. The one
exception is a Gold feature build from the same Silver files, code, DraftKings rules and DuckDB version as the
published one: `build_feature_tables` compares it with a tolerance of 0 and publishes nothing when the comparison
reports a change.

Floating-point values are compared with a tolerance (`floats_differ_sql`): upstream republishes play-by-play and
player stats with sums such as EPA a few units of the last binary digit apart; section 2.21 of
docs/DATA_VERIFICATION.md has the measurements.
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
    known.extend(entry for entry in found if entry not in known)


def _count_rows(connection: duckdb.DuckDBPyConnection, parquet_path: Path) -> int:
    return int(connection.sql(f"SELECT count(*) FROM read_parquet('{sql_path(parquet_path)}')").fetchall()[0][0])


def _column_types(connection: duckdb.DuckDBPyConnection, parquet_path: Path) -> dict[str, str]:
    described = connection.sql(f"DESCRIBE SELECT * FROM read_parquet('{sql_path(parquet_path)}')").fetchall()
    return {column_name: column_type for column_name, column_type, *_ in described}


def _same_bytes(first: Path, second: Path) -> bool:
    try:
        return first.stat().st_size == second.stat().st_size and compute_file_sha256(first) == compute_file_sha256(
            second
        )
    except OSError:
        return False


def compare_table(
    connection: duckdb.DuckDBPyConnection,
    table_name: str,
    key_columns: Sequence[str],
    published_files: Sequence[Path],
    staged_files: Sequence[Path],
    *,
    float_tolerance: float = SAME_FLOAT_TOLERANCE,
    ignore_columns: Sequence[str] = (),
) -> TableChange:
    """Compare a table file by file; a table in several files pairs them by name.

    A floating-point value has changed when it moved by more than `float_tolerance` times the larger of 1 and its
    size, so a tolerance of 0 counts every difference, a zero's sign too. Columns listed in `ignore_columns`
    are excluded from schema diffs, row hashing, and per-column change counts.
    """
    change = TableChange(table_name)
    ignored = frozenset(ignore_columns)
    published_by_name = {path.name: path for path in published_files}
    staged_by_name = {path.name: path for path in staged_files}
    key_list = ", ".join(f'"{column_name}"' for column_name in key_columns)
    changed_columns: dict[str, int] = {}

    for file_name in sorted(published_by_name.keys() | staged_by_name.keys()):
        published_path, staged_path = published_by_name.get(file_name), staged_by_name.get(file_name)
        if published_path is None or staged_path is None:
            row_count = _count_rows(connection, staged_path or published_path)
            if staged_path is not None:
                change.rows_after += row_count
                change.added_rows += row_count
            else:
                change.rows_before += row_count
                change.removed_rows += row_count
            continue

        if _same_bytes(published_path, staged_path):
            row_count = _count_rows(connection, staged_path)
            change.rows_before += row_count
            change.rows_after += row_count
            continue

        published_types, staged_types = (
            _column_types(connection, published_path),
            _column_types(connection, staged_path),
        )
        shared_columns = [
            col for col in staged_types if col in published_types and (col in key_columns or col not in ignored)
        ]
        retyped_columns = [col for col in shared_columns if published_types[col] != staged_types[col]]
        _add_new(
            change.added_columns, (name for name in staged_types if name not in published_types and name not in ignored)
        )
        _add_new(
            change.removed_columns,
            (name for name in published_types if name not in staged_types and name not in ignored),
        )
        _add_new(change.retyped_columns, (f"{n} {published_types[n]} -> {staged_types[n]}" for n in retyped_columns))
        # A column whose type changed is read in its new type on both sides. The same value in another type has
        # another hash, and a value the new type cannot hold reads as empty, which counts as a change.
        published_values = ", ".join(
            f'TRY_CAST("{col}" AS {staged_types[col]}) AS "{col}"' if col in retyped_columns else f'"{col}"'
            for col in shared_columns
        )
        published_rows = f"(SELECT {published_values} FROM read_parquet('{sql_path(published_path)}'))"
        staged_rows = f"read_parquet('{sql_path(staged_path)}')"
        value_columns = [col for col in shared_columns if col not in key_columns]
        float_columns = [col for col in value_columns if staged_types[col] in _FLOAT_TYPES]
        hashed_columns = [col for col in shared_columns if col not in float_columns]
        hashed_list = ", ".join(f'"{col}"' for col in hashed_columns)
        hash_expr = f"hash({hashed_list})" if hashed_columns else "0"
        float_list = "".join(f', "{col}"' for col in float_columns)
        diff_terms = [
            *(["published.__compare_row_hash != staged.__compare_row_hash"] if hashed_columns else []),
            *(floats_differ_sql(f'published."{col}"', f'staged."{col}"', float_tolerance) for col in float_columns),
        ]
        row_differs = " OR ".join(diff_terms) if diff_terms else "false"
        temp_table = "_nfl_lake_compare_changed"
        null_key_select = ", ".join(
            f'NULL::{staged_types.get(col, "VARCHAR")} AS "__compare_key_{idx}"' for idx, col in enumerate(key_columns)
        )
        key_alias_select = ", ".join(f'"{col}" AS "__compare_key_{idx}"' for idx, col in enumerate(key_columns))
        changed_key_select = ", ".join(f'"__compare_key_{idx}" AS "{col}"' for idx, col in enumerate(key_columns))
        temp_created = False
        try:
            connection.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE {temp_table} AS
                WITH published AS (
                    SELECT {key_list}, {hash_expr} AS __compare_row_hash{float_list},
                           true AS __compare_present
                    FROM {published_rows}
                ),
                staged AS (
                    SELECT {key_list}, {hash_expr} AS __compare_row_hash{float_list},
                           true AS __compare_present
                    FROM {staged_rows}
                ),
                joined AS MATERIALIZED (
                    SELECT {key_list},
                           published.__compare_present AS __compare_published_present,
                           staged.__compare_present AS __compare_staged_present,
                           coalesce(
                               published.__compare_present AND staged.__compare_present AND ({row_differs}),
                               false
                           ) AS __compare_row_changed
                    FROM published FULL OUTER JOIN staged USING ({key_list})
                )
                SELECT
                    true AS __compare_is_summary,
                    count(__compare_published_present) AS __compare_rows_before,
                    count(__compare_staged_present) AS __compare_rows_after,
                    count(*) FILTER (WHERE __compare_published_present IS NULL) AS __compare_added_rows,
                    count(*) FILTER (WHERE __compare_staged_present IS NULL) AS __compare_removed_rows,
                    count(*) FILTER (WHERE __compare_row_changed) AS __compare_changed_rows,
                    {null_key_select}
                FROM joined
                UNION ALL
                SELECT
                    false AS __compare_is_summary,
                    NULL::BIGINT, NULL::BIGINT, NULL::BIGINT, NULL::BIGINT, NULL::BIGINT,
                    {key_alias_select}
                FROM joined
                WHERE __compare_row_changed
                """
            )
            temp_created = True
            rows_before, rows_after, added_rows, removed_rows, changed_rows = connection.sql(
                f"""
                SELECT __compare_rows_before, __compare_rows_after,
                       __compare_added_rows, __compare_removed_rows, __compare_changed_rows
                FROM {temp_table}
                WHERE __compare_is_summary
                """
            ).fetchall()[0]
            change.rows_before += rows_before
            change.rows_after += rows_after
            change.added_rows += added_rows
            change.removed_rows += removed_rows
            change.changed_rows += changed_rows
            if changed_rows and value_columns:
                column_differs = [
                    floats_differ_sql(f'old."{col}"', f'new."{col}"', float_tolerance)
                    if col in float_columns
                    else f'old."{col}" IS DISTINCT FROM new."{col}"'
                    for col in value_columns
                ]
                differing = ", ".join(f"count(*) FILTER (WHERE {cond})" for cond in column_differs)
                differing_counts = connection.sql(
                    f"""
                    WITH changed AS (
                        SELECT {changed_key_select}
                        FROM {temp_table}
                        WHERE NOT __compare_is_summary
                    )
                    SELECT {differing}
                    FROM changed JOIN {published_rows} old USING ({key_list}) JOIN {staged_rows} new USING ({key_list})
                    """
                ).fetchall()[0]
                for column_name, differing_rows in zip(value_columns, differing_counts, strict=True):
                    if differing_rows:
                        changed_columns[column_name] = changed_columns.get(column_name, 0) + differing_rows
        finally:
            if temp_created:
                connection.execute(f"DROP TABLE IF EXISTS {temp_table}")
    change.changed_columns = dict(sorted(changed_columns.items(), key=lambda item: (-item[1], item[0])))
    return change


def format_table_change(change: TableChange, column_limit: int = 6) -> str:
    """One line a person can scan: the row counts, then what differs."""
    name_prefix = f"{change.table_name:<25} "
    if change.not_compared:
        return f"{name_prefix}could not be compared: {change.not_compared}"
    row_counts = (
        f"{change.rows_after:,} rows"
        if change.rows_before == change.rows_after
        else f"{change.rows_before:,} -> {change.rows_after:,} rows"
    )
    if change.unchanged:
        return f"{name_prefix}{row_counts}: no change"
    details: list[str] = []
    if change.added_rows:
        details.append(f"{change.added_rows:,} added")
    if change.removed_rows:
        details.append(f"{change.removed_rows:,} removed")
    if change.changed_rows:
        columns = [f"{col} {count:,}" for col, count in list(change.changed_columns.items())[:column_limit]]
        if len(change.changed_columns) > column_limit:
            columns.append(f"and {len(change.changed_columns) - column_limit} more columns")
        details.append(f"{change.changed_rows:,} changed ({', '.join(columns)})")
    for label, cols in (
        ("new column(s)", change.added_columns),
        ("dropped column(s)", change.removed_columns),
        ("retyped", change.retyped_columns),
    ):
        if cols:
            details.append(f"{label} {', '.join(cols)}")
    return f"{name_prefix}{row_counts}: {'; '.join(details)}"
