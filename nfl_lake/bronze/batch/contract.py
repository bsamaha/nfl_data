"""Apply a dataset's clean contract to one raw file, or raise ContractError saying why it cannot be published.

The clean file keeps the raw columns and types, sorted by key. Rows that repeat another row in every column
are dropped when the catalog says so, rows with a null or empty key are set aside when it allows it, and
repeated keys are resolved by `keep_last_by`. The contract fails if the key is still not unique and non-null,
or if, against the published version, the file lost more than `max_row_drop_share` of its rows, lost a column or
changed a column type (the last two pass with accept_schema_change).
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import NamedTuple

import polars as pl

from nfl_lake.bronze.batch.catalog import Dataset

CLEAN_BUILD_VERSION = 1
ColumnNameAndDtype = list[str]


class ContractError(Exception):
    pass


class KeyViolationCounts(NamedTuple):
    null_key_rows: int
    duplicate_key_rows: int


@dataclass
class CleanContractResult:
    clean_frame: pl.DataFrame
    set_aside_frame: pl.DataFrame | None
    input_row_count: int
    dropped_duplicate_row_count: int
    resolved_key_conflict_count: int
    column_schema: list[ColumnNameAndDtype]
    notes: list[str]

    @property
    def set_aside_row_count(self) -> int:
        return 0 if self.set_aside_frame is None else self.set_aside_frame.height

    @property
    def deduped_row_count(self) -> int:
        return self.dropped_duplicate_row_count + self.resolved_key_conflict_count


def dataset_clean_contract(dataset: Dataset) -> dict:
    """Rules that shape the clean file; stored in ingest_manifest.json so any change forces a republish."""
    contract = {
        "clean_build_version": CLEAN_BUILD_VERSION,
        "key": list(dataset.key),
        "set_aside_null_keys": dataset.set_aside_null_keys,
        "keep_last_by": dataset.keep_last_by,
    }
    if dataset.drop_exact_duplicates:
        contract["drop_exact_duplicates"] = True
    return contract


def _any_key_is_null_expr(key_columns: Sequence[str]) -> pl.Expr:
    return pl.any_horizontal([pl.col(col_name).is_null() for col_name in key_columns])


def _normalize_blank_key_strings(frame: pl.DataFrame, key_columns: Sequence[str]) -> pl.DataFrame:
    """Treat an empty string in a string key column as a missing (null) key."""
    string_key_columns = [col_name for col_name in key_columns if frame.schema[col_name] == pl.String]
    if not string_key_columns:
        return frame
    return frame.with_columns(
        [
            pl.when(pl.col(col_name) == "").then(None).otherwise(pl.col(col_name)).alias(col_name)
            for col_name in string_key_columns
        ]
    )


def _count_duplicate_keys(non_null_key_frame: pl.DataFrame) -> int:
    """Count rows repeating a key in a frame whose key columns already have no nulls or blanks."""
    return non_null_key_frame.height - non_null_key_frame.n_unique()


def count_key_violations(frame: pl.DataFrame, key_columns: Sequence[str]) -> KeyViolationCounts:
    """Count rows with a null/blank key column, and rows repeating a key among the remaining rows."""
    key_frame = _normalize_blank_key_strings(frame.select(key_columns), key_columns)
    non_null_key_frame = key_frame.filter(~_any_key_is_null_expr(key_columns))
    return KeyViolationCounts(
        null_key_rows=key_frame.height - non_null_key_frame.height,
        duplicate_key_rows=_count_duplicate_keys(non_null_key_frame),
    )


def _enforce_key_rules(raw_frame: pl.DataFrame, dataset: Dataset) -> tuple[pl.DataFrame, pl.DataFrame | None, int, int]:
    """Enforce null-key handling and deduplication.

    Returns (clean_frame, set_aside_frame, dropped_duplicate_row_count, resolved_key_conflict_count).
    """
    key_columns = dataset.key
    missing_key_columns = [col_name for col_name in key_columns if col_name not in raw_frame.columns]
    if missing_key_columns:
        raise ContractError(f"key column(s) missing from the file: {', '.join(missing_key_columns)}")

    clean_frame = raw_frame.unique(maintain_order=True) if dataset.drop_exact_duplicates else raw_frame
    dropped_duplicate_row_count = raw_frame.height - clean_frame.height
    clean_frame = _normalize_blank_key_strings(clean_frame, key_columns)
    null_key_mask = clean_frame.select(_any_key_is_null_expr(key_columns)).to_series()
    null_key_row_count = int(null_key_mask.sum())
    set_aside_frame: pl.DataFrame | None = None
    if null_key_row_count:
        if not dataset.set_aside_null_keys:
            raise ContractError(
                f"{null_key_row_count} row(s) have a null key column ({', '.join(key_columns)}). "
                "Set set_aside_null_keys in the catalog if such rows should be set aside."
            )
        set_aside_share = null_key_row_count / raw_frame.height
        if set_aside_share > dataset.max_set_aside_share:
            raise ContractError(
                f"{null_key_row_count} of {raw_frame.height} rows ({set_aside_share:.1%}) have a null key, "
                f"above the {dataset.max_set_aside_share:.1%} limit"
            )
        set_aside_frame = clean_frame.filter(null_key_mask)
        clean_frame = clean_frame.filter(~null_key_mask)

    order_column = dataset.keep_last_by
    resolved_key_conflict_count = 0
    if order_column and order_column in clean_frame.columns:
        row_count_before_dedup = clean_frame.height
        clean_frame = clean_frame.sort(order_column, nulls_last=False, maintain_order=True).unique(
            subset=key_columns, keep="last", maintain_order=True
        )
        resolved_key_conflict_count = row_count_before_dedup - clean_frame.height
    else:
        duplicate_key_rows = _count_duplicate_keys(clean_frame.select(key_columns))
        if duplicate_key_rows:
            sample_duplicate_keys = (
                clean_frame.filter(pl.struct(key_columns).is_duplicated()).select(key_columns).unique().head(3).rows()
            )
            unused_rule = (
                f". keep_last_by names {order_column!r}, which this file does not have" if order_column else ""
            )
            raise ContractError(
                f"{duplicate_key_rows} row(s) repeat a key ({', '.join(key_columns)}), "
                f"e.g. {sample_duplicate_keys}{unused_rule}"
            )

    if clean_frame.height == 0:
        raise ContractError("no rows left to publish")

    return clean_frame.sort(key_columns), set_aside_frame, dropped_duplicate_row_count, resolved_key_conflict_count


def _canonical_dtype_for_comparison(dtype_text: str) -> str:
    return dtype_text.replace("time_zone='Etc/UTC'", "time_zone='UTC'")


def _guard_against_previous(
    row_count: int,
    column_schema: list[ColumnNameAndDtype],
    dataset: Dataset,
    previous_manifest_entry: dict,
    accept_schema_change: bool,
) -> list[str]:
    """Compare clean rows and schema against the previously published version. Returns schema notes."""
    previous_row_count = previous_manifest_entry["clean_rows"]
    if row_count < previous_row_count * (1 - dataset.max_row_drop_share):
        raise ContractError(
            f"rows fell from {previous_row_count} to {row_count}, more than the "
            f"{dataset.max_row_drop_share:.1%} allowed. Upstream may have published a truncated file."
        )

    previous_column_types = dict(previous_manifest_entry["columns"])
    current_column_types = dict(column_schema)
    removed_columns = [col_name for col_name in previous_column_types if col_name not in current_column_types]
    retyped_columns = [
        f"{col_name} {previous_column_types[col_name]} -> {current_column_types[col_name]}"
        for col_name in current_column_types
        if col_name in previous_column_types
        and _canonical_dtype_for_comparison(previous_column_types[col_name])
        != _canonical_dtype_for_comparison(current_column_types[col_name])
    ]
    added_columns = [col_name for col_name in current_column_types if col_name not in previous_column_types]

    notes: list[str] = []
    if added_columns:
        notes.append(f"new column(s) {', '.join(added_columns)}")
    if removed_columns or retyped_columns:
        schema_change_summary = "; ".join(
            filter(
                None,
                [
                    f"removed: {', '.join(removed_columns)}" if removed_columns else "",
                    f"type changed: {', '.join(retyped_columns)}" if retyped_columns else "",
                ],
            )
        )
        if not accept_schema_change:
            raise ContractError(
                f"schema changed ({schema_change_summary}). Re-run with --accept-schema-change "
                "once downstream code is ready for it."
            )
        notes.append(f"accepted schema change ({schema_change_summary})")
    return notes


def apply_clean_contract(
    raw_frame: pl.DataFrame,
    dataset: Dataset,
    previous_manifest_entry: dict | None,
    accept_schema_change: bool,
) -> CleanContractResult:
    """Apply a dataset's contract to one raw frame.

    `previous_manifest_entry` is the ingest_manifest.json record of the currently published version, if one exists.
    """
    clean_frame, set_aside_frame, dropped_duplicate_row_count, resolved_key_conflict_count = _enforce_key_rules(
        raw_frame, dataset
    )
    column_schema = [[col_name, str(dtype)] for col_name, dtype in clean_frame.schema.items()]
    notes = (
        _guard_against_previous(
            clean_frame.height, column_schema, dataset, previous_manifest_entry, accept_schema_change
        )
        if previous_manifest_entry
        else []
    )
    return CleanContractResult(
        clean_frame=clean_frame,
        set_aside_frame=set_aside_frame,
        input_row_count=raw_frame.height,
        dropped_duplicate_row_count=dropped_duplicate_row_count,
        resolved_key_conflict_count=resolved_key_conflict_count,
        column_schema=column_schema,
        notes=notes,
    )
