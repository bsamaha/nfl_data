"""Offline reader and schema contract for consolidated DraftKings contest lineup Parquet files."""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

import numpy as np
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
_META_COLS = ("points", "payout", "rank", "username")


@dataclass(frozen=True)
class ContestLineups:
    """Structured arrays of all entries for one DraftKings contest."""

    contest_id: str
    slate_id: str
    contest_format: str
    entry_count: int
    slots: tuple[str, ...]
    player_ids: object
    salaries: object
    lineup_points: object
    payouts: object
    ranks: object
    user_hashes: tuple[str, ...]
    usernames: tuple[str, ...] | None = None


def contest_lineup_parquet_schema(contest_format: str) -> dict[str, pl.DataType]:
    """Return the canonical consolidated Parquet schema for `classic` or `showdown` contest lineups."""
    if contest_format == "classic":
        slots = CLASSIC_SLOTS
    elif contest_format == "showdown":
        slots = SHOWDOWN_SLOTS
    else:
        raise ValueError(f"unsupported contest_format for lineups Parquet: {contest_format!r}")
    return {**_META_SCHEMA, **dict.fromkeys(slots, pl.Int32)}


def validate_lineup_parquet_schema(
    schema: Mapping[str, pl.DataType], expected_format: str | None = None
) -> tuple[str, tuple[str, ...]]:
    """Validate consolidated contest lineup Parquet columns and return `(contest_format, slots)`."""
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


@lru_cache(maxsize=16)
def _contest_index(pq: str, _mt: int, _sz: int) -> tuple[frozenset[str], dict[str, tuple[str, str, str]]]:
    df = pl.read_parquet(pq, columns=["contest_id", "slate_id", "format", "lineup_file_relative_path"])
    lu = df.filter(pl.col("lineup_file_relative_path").is_not_null() & (pl.col("lineup_file_relative_path") != ""))
    return frozenset(df["contest_id"].to_list()), {c: (s or "", f or "classic", r) for c, s, f, r in lu.iter_rows()}


@lru_cache(maxsize=64)
def _slate_salary_map(sal_pq: str, _mt: int, _sz: int, slate_id: str) -> dict[int, int]:
    df = (
        pl.scan_parquet(sal_pq)
        .filter(pl.col("slate_id") == slate_id)
        .select(["operator_player_export_id", "salary"])
        .collect()
    )
    out: dict[int, int] = {}
    for exp_id, salary in df.iter_rows():
        if exp_id is None or salary is None:
            continue
        try:
            pid = int(str(exp_id).strip())
        except ValueError:
            continue
        out[pid] = int(salary)
    return out


def read_contest_lineups(
    lake_root: Path | str, contest_id: str | int, *, include_usernames: bool = False
) -> ContestLineups:
    """Load all entries for `contest_id` from consolidated contest lineup Parquet and join `dfs_salary.parquet`."""
    root, cid = Path(lake_root), str(contest_id)
    contest_pq = root / "silver" / "dfs" / "dfs_contest.parquet"
    if not contest_pq.is_file():
        raise FileNotFoundError(f"missing silver/dfs contest table: {contest_pq}")
    st = contest_pq.stat()
    all_ids, by_cid = _contest_index(str(contest_pq.resolve()), st.st_mtime_ns, st.st_size)
    if cid not in all_ids:
        raise KeyError(f"unknown contest_id: {cid}")
    if (meta := by_cid.get(cid)) is None:
        raise FileNotFoundError(f"contest {cid} has no lineup file")
    slate_id, _fmt, rel_path = meta
    if not (lineup_path := root / rel_path).is_file():
        raise FileNotFoundError(f"lineup file not found: {lineup_path}")

    salary_pq = root / "silver" / "dfs" / "dfs_salary.parquet"
    if not salary_pq.is_file():
        raise FileNotFoundError(f"missing silver/dfs salary table: {salary_pq}")
    sal_st = salary_pq.stat()

    schema = pl.read_parquet_schema(lineup_path)
    fmt, slots = validate_lineup_parquet_schema(schema)
    selected_cols = [*slots, *_META_COLS]
    df = pl.scan_parquet(lineup_path).filter(pl.col("contest_id") == cid).select(selected_cols).collect()
    n, n_slots = df.height, len(slots)
    if n:
        sal_map = _slate_salary_map(str(salary_pq.resolve()), sal_st.st_mtime_ns, sal_st.st_size, slate_id)
        pid_exprs = [pl.col(s).cast(pl.Int64).fill_null(0).alias(f"p{i}") for i, s in enumerate(slots)]
        sal_exprs = [
            pl.col(s)
            .cast(pl.Int64)
            .fill_null(0)
            .replace_strict(sal_map, default=0, return_dtype=pl.Int32)
            .alias(f"s{i}")
            for i, s in enumerate(slots)
        ]
        num_exprs = [
            pl.col("points").cast(pl.Float64).fill_null(0.0).alias("points"),
            pl.col("payout").cast(pl.Float64).fill_null(0.0).alias("payout"),
            pl.col("rank").cast(pl.Int32).fill_null(0).alias("rank"),
        ]
        ex = df.select([*pid_exprs, *sal_exprs, *num_exprs])
        pids = np.ascontiguousarray(ex.select([f"p{i}" for i in range(n_slots)]).to_numpy(), dtype=np.int64)
        sals = np.ascontiguousarray(ex.select([f"s{i}" for i in range(n_slots)]).to_numpy(), dtype=np.int32)
        pts = np.ascontiguousarray(ex["points"].to_numpy(), dtype=np.float64)
        pays = np.ascontiguousarray(ex["payout"].to_numpy(), dtype=np.float64)
        ranks = np.ascontiguousarray(ex["rank"].to_numpy(), dtype=np.int32)
        names = df["username"].cast(pl.String).fill_null("").to_list()
    else:
        pids = np.empty((0, n_slots), dtype=np.int64)
        sals = np.empty((0, n_slots), dtype=np.int32)
        pts = np.empty(0, dtype=np.float64)
        pays = np.empty(0, dtype=np.float64)
        ranks = np.empty(0, dtype=np.int32)
        names = []

    hcache = {u: hashlib.sha256(u.encode("utf-8")).hexdigest() for u in set(names)}
    hashes = tuple(hcache[u] for u in names)
    unames = tuple(names) if include_usernames else None
    return ContestLineups(cid, slate_id, fmt, n, slots, pids, sals, pts, pays, ranks, hashes, unames)
