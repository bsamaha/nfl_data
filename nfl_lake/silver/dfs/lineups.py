"""Schema contract for consolidated DraftKings contest lineup Parquet files."""

from __future__ import annotations

from collections.abc import Mapping

import polars as pl

CLASSIC_SLOTS: tuple[str, ...] = ("QB", "RB1", "RB2", "WR1", "WR2", "WR3", "TE", "FLEX", "DST")
SHOWDOWN_SLOTS: tuple[str, ...] = ("CPT", "FLEX1", "FLEX2", "FLEX3", "FLEX4", "FLEX5")
_META_SCHEMA: dict[str, pl.DataType] = {
    "contest_id": pl.String,
    "slate_id": pl.String,
    "points": pl.Float64,
    "payout": pl.Float64,
    "rank": pl.Int32,
    "username": pl.String,
}


def contest_lineup_parquet_schema(format_name: str) -> dict[str, pl.DataType]:
    """Return the canonical Polars schema for consolidated `season=<YYYY>_<format>.parquet` lineup files."""
    if format_name == "classic":
        slots = CLASSIC_SLOTS
    elif format_name == "showdown":
        slots = SHOWDOWN_SLOTS
    else:
        raise ValueError(f"unsupported contest lineup format {format_name!r}; expected 'classic' or 'showdown'")
    return {**_META_SCHEMA, **{slot: pl.Int64 for slot in slots}}


def validate_lineup_parquet_schema(
    schema: Mapping[str, pl.DataType],
    *,
    expected_format: str | None = None,
) -> tuple[str, tuple[str, ...]]:
    """Verify a consolidated lineup Parquet carries no salary columns and matches Classic or Showdown slots."""
    cols = set(schema)
    if bad_sal := sorted(c for c in cols if c.endswith(("_salary", "_sal"))):
        raise ValueError(f"contest lineup Parquet must not contain salary columns: {', '.join(bad_sal)}")
    if missing_meta := sorted(k for k in _META_SCHEMA if k not in cols):
        raise ValueError(f"contest lineup Parquet missing required column(s): {', '.join(missing_meta)}")
    if set(CLASSIC_SLOTS).issubset(cols) and not set(SHOWDOWN_SLOTS).intersection(cols):
        fmt, slots = "classic", CLASSIC_SLOTS
    elif set(SHOWDOWN_SLOTS).issubset(cols) and not set(CLASSIC_SLOTS).intersection(cols):
        fmt, slots = "showdown", SHOWDOWN_SLOTS
    else:
        raise ValueError(f"unrecognized contest lineup Parquet columns: {sorted(cols)!r}")
    if expected_format is not None and fmt != expected_format:
        raise ValueError(f"contest lineup Parquet format {fmt!r} does not match expected {expected_format!r}")
    return fmt, slots
