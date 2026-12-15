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
    string_cols = [col for col in key_columns if frame.schema[col] == pl.String]
    if not string_cols:
        return frame
    return frame.with_columns(
        [pl.when(pl.col(col) == "").then(None).otherwise(pl.col(col)).alias(col) for col in string_cols]
    )


def count_key_violations(frame: pl.DataFrame, key_columns: Sequence[str]) -> KeyViolationCounts:
    """Count rows with a null/blank key column, and rows repeating a key among the remaining rows."""
    key_frame = _normalize_blank_key_strings(frame.select(key_columns), key_columns)
    non_null = key_frame.filter(~_any_key_is_null_expr(key_columns))
    return KeyViolationCounts(
        null_key_rows=key_frame.height - non_null.height,
        duplicate_key_rows=non_null.height - non_null.n_unique(),
    )


def _enforce_key_rules(raw_frame: pl.DataFrame, dataset: Dataset) -> tuple[pl.DataFrame, pl.DataFrame | None, int, int]:
    key_columns = dataset.key
    if missing_cols := [col for col in key_columns if col not in raw_frame.columns]:
        raise ContractError(f"key column(s) missing from the file: {', '.join(missing_cols)}")

    clean_frame = raw_frame.unique(maintain_order=True) if dataset.drop_exact_duplicates else raw_frame
    dropped_duplicates = raw_frame.height - clean_frame.height
    clean_frame = _normalize_blank_key_strings(clean_frame, key_columns)
    null_key_mask = clean_frame.select(_any_key_is_null_expr(key_columns)).to_series()
    null_key_count = int(null_key_mask.sum())
    set_aside_frame: pl.DataFrame | None = None
    if null_key_count:
        if not dataset.set_aside_null_keys:
            raise ContractError(
                f"{null_key_count} row(s) have a null key column ({', '.join(key_columns)}). "
                "Set set_aside_null_keys in the catalog if such rows should be set aside."
            )
        set_aside_share = null_key_count / raw_frame.height
        if set_aside_share > dataset.max_set_aside_share:
            raise ContractError(
                f"{null_key_count} of {raw_frame.height} rows ({set_aside_share:.1%}) have a null key, "
                f"above the {dataset.max_set_aside_share:.1%} limit"
            )
        set_aside_frame = clean_frame.filter(null_key_mask)
        clean_frame = clean_frame.filter(~null_key_mask)

    order_column = dataset.keep_last_by
    resolved_conflicts = 0
    if order_column and order_column in clean_frame.columns:
        before_dedup = clean_frame.height
        clean_frame = clean_frame.sort(order_column, nulls_last=False, maintain_order=True).unique(
            subset=key_columns, keep="last", maintain_order=True
        )
        resolved_conflicts = before_dedup - clean_frame.height
    else:
        key_frame = clean_frame.select(key_columns)
        if duplicate_key_rows := key_frame.height - key_frame.n_unique():
            sample = (
                clean_frame.filter(pl.struct(key_columns).is_duplicated()).select(key_columns).unique().head(3).rows()
            )
            unused_rule = (
                f". keep_last_by names {order_column!r}, which this file does not have" if order_column else ""
            )
            raise ContractError(
                f"{duplicate_key_rows} row(s) repeat a key ({', '.join(key_columns)}), e.g. {sample}{unused_rule}"
            )

    if clean_frame.height == 0:
        raise ContractError("no rows left to publish")
    return clean_frame.sort(key_columns), set_aside_frame, dropped_duplicates, resolved_conflicts


def _canonical_dtype(dtype_text: str) -> str:
    return dtype_text.replace("time_zone='Etc/UTC'", "time_zone='UTC'")


def _guard_against_previous(
    row_count: int,
    column_schema: list[ColumnNameAndDtype],
    dataset: Dataset,
    previous_manifest_entry: dict,
    accept_schema_change: bool,
    *,
    check_row_drop: bool = True,
) -> list[str]:
    if check_row_drop:
        previous_row_count = previous_manifest_entry["clean_rows"]
        if row_count < previous_row_count * (1 - dataset.max_row_drop_share):
            raise ContractError(
                f"rows fell from {previous_row_count} to {row_count}, more than the "
                f"{dataset.max_row_drop_share:.1%} allowed. Upstream may have published a truncated file."
            )

    previous_types = dict(previous_manifest_entry["columns"])
    current_types = dict(column_schema)
    removed = [col for col in previous_types if col not in current_types]
    retyped = [
        f"{col} {previous_types[col]} -> {current_types[col]}"
        for col in current_types
        if col in previous_types and _canonical_dtype(previous_types[col]) != _canonical_dtype(current_types[col])
    ]
    added = [col for col in current_types if col not in previous_types]

    notes = [f"new column(s) {', '.join(added)}"] if added else []
    if removed or retyped:
        summary = "; ".join(
            part
            for part in (
                f"removed: {', '.join(removed)}" if removed else "",
                f"type changed: {', '.join(retyped)}" if retyped else "",
            )
            if part
        )
        if not accept_schema_change:
            raise ContractError(
                f"schema changed ({summary}). Re-run with --accept-schema-change once downstream code is ready for it."
            )
        notes.append(f"accepted schema change ({summary})")
    return notes


def apply_clean_contract(
    raw_frame: pl.DataFrame,
    dataset: Dataset,
    previous_manifest_entry: dict | None,
    accept_schema_change: bool,
    *,
    schema_reference_entry: dict | None = None,
) -> CleanContractResult:
    """Apply a dataset's contract to one raw frame.

    `previous_manifest_entry` is the ingest_manifest.json record of the currently published version, if one exists.
    `schema_reference_entry` supplies a baseline column schema when staging a first-seen seasonal file.
    """
    clean_frame, set_aside_frame, dropped_duplicates, resolved_conflicts = _enforce_key_rules(raw_frame, dataset)
    column_schema = [[col_name, str(dtype)] for col_name, dtype in clean_frame.schema.items()]
    if previous_manifest_entry:
        notes = _guard_against_previous(
            clean_frame.height,
            column_schema,
            dataset,
            previous_manifest_entry,
            accept_schema_change,
            check_row_drop=True,
        )
    elif schema_reference_entry:
        notes = _guard_against_previous(
            clean_frame.height,
            column_schema,
            dataset,
            schema_reference_entry,
            accept_schema_change,
            check_row_drop=False,
        )
    else:
        notes = []
    return CleanContractResult(
        clean_frame=clean_frame,
        set_aside_frame=set_aside_frame,
        input_row_count=raw_frame.height,
        dropped_duplicate_row_count=dropped_duplicates,
        resolved_key_conflict_count=resolved_conflicts,
        column_schema=column_schema,
        notes=notes,
    )
