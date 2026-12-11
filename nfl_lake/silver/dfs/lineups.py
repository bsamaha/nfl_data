"""Offline reader for compressed DraftKings contest lineup CSV files."""

from __future__ import annotations

import csv
import hashlib
import io
from compression import zstd
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import BinaryIO

import numpy as np
import polars as pl

_CLASSIC_SLOTS = ("QB", "RB1", "RB2", "WR1", "WR2", "WR3", "TE", "FLEX", "DST")
_SHOWDOWN_SLOTS = ("CPT", "FLEX1", "FLEX2", "FLEX3", "FLEX4", "FLEX5")
_META_COLS = ("points", "payout", "rank", "username")
_NUM_COLS = (("points", pl.Float64), ("payout", pl.Float64), ("rank", pl.Int32))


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


def _read_csv_bytes(raw: bytes, columns: list[str] | list[int] | None = None) -> pl.DataFrame:
    has_blank = b"\n\n" in raw or b"\r\n\r\n" in raw
    cols = None if (has_blank and columns == [0]) else columns
    df = pl.read_csv(raw, columns=cols, infer_schema_length=0, encoding="utf8-lossy", truncate_ragged_lines=True)
    return df.filter(~pl.all_horizontal(pl.all().is_null())) if has_blank else df


def _count_csv_stream(stream: BinaryIO) -> int | None:
    total = 0
    saw_nonempty = False
    tail = b""
    while chunk := stream.read(262_144):
        if tail:
            chunk = tail + chunk
        parts = chunk.split(b"\n")
        tail = parts.pop()
        for line in parts:
            if line.endswith(b"\r"):
                line = line[:-1]
            if not line or line.isspace() or b"\r" in line or (line.count(34) & 1):
                return None
            saw_nonempty = True
            total += 1
    if tail:
        if tail.endswith(b"\r"):
            tail = tail[:-1]
        if not tail or tail.isspace() or b"\r" in tail or (tail.count(34) & 1):
            return None
        saw_nonempty = True
        total += 1
    return max(total - 1, 0) if saw_nonempty else 0


def count_lineup_csv_bytes(raw_zst: bytes) -> int:
    """Return the exact number of entry rows in compressed `.csv.zst` bytes."""
    with zstd.open(io.BytesIO(raw_zst), "rb") as stream:
        counted = _count_csv_stream(stream)
    if counted is not None:
        return counted
    raw = zstd.decompress(raw_zst)
    return 0 if not raw or raw.isspace() else _read_csv_bytes(raw, [0]).height


def count_lineup_csv_entries(file_path: Path) -> int:
    """Return the exact number of entry rows in a `.csv.zst` lineup file."""
    with zstd.open(file_path, "rb") as stream:
        counted = _count_csv_stream(stream)
    if counted is not None:
        return counted
    raw = zstd.decompress(file_path.read_bytes())
    return 0 if not raw or raw.isspace() else _read_csv_bytes(raw, [0]).height


@lru_cache(maxsize=16)
def _contest_index(pq: str, _mt: int, _sz: int) -> tuple[frozenset[str], dict[str, tuple[str, str, str]]]:
    df = pl.read_parquet(pq, columns=["contest_id", "slate_id", "format", "lineup_file_relative_path"])
    lu = df.filter(pl.col("lineup_file_relative_path").is_not_null() & (pl.col("lineup_file_relative_path") != ""))
    return frozenset(df["contest_id"].to_list()), {c: (s or "", f or "classic", r) for c, s, f, r in lu.iter_rows()}


def read_contest_lineups(
    lake_root: Path | str, contest_id: str | int, *, include_usernames: bool = False
) -> ContestLineups:
    """Load all entries for `contest_id` from `silver/dfs/dfs_contest.parquet` and its `.csv.zst` file."""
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
    slate_id, fmt, rel_path = meta
    if not (lineup_path := root / rel_path).is_file():
        raise FileNotFoundError(f"lineup file not found: {lineup_path}")

    raw = zstd.decompress(lineup_path.read_bytes())
    first = raw.split(b"\n", 1)[0].decode("utf-8", errors="replace").strip("\r\n") if raw.strip() else ""
    header = next(csv.reader([first]), []) if first else []
    hset = set(header)
    if not header:
        slots = _SHOWDOWN_SLOTS if fmt == "showdown" else _CLASSIC_SLOTS
    elif (slots := next((s for s in (_CLASSIC_SLOTS, _SHOWDOWN_SLOTS) if set(s).issubset(hset)), None)) is None:
        raise ValueError(f"unrecognized contest lineup CSV header: {header!r}")
    fmt = "showdown" if slots == _SHOWDOWN_SLOTS else "classic"
    df = _read_csv_bytes(raw, [*slots, *(k for k in _META_COLS if k in hset)]) if header else pl.DataFrame()
    n, n_slots, c = df.height, len(slots), pl.col
    if n:
        cols = set(df.columns)
        specs = (("p", r"\bid:\s*(\d+)", pl.Int64), ("s", r"\bsalary:\s*(\d+)", pl.Int32))
        slot_e = [
            c(s).str.extract(p, 1).cast(t).fill_null(0).alias(f"{k}{i}")
            for k, p, t in specs
            for i, s in enumerate(slots)
        ]
        num_e = [
            (
                c(k).str.strip_chars().cast(pl.Float64, strict=False).cast(t).fill_null(0)
                if k in cols
                else pl.lit(0, t)
            ).alias(k)
            for k, t in _NUM_COLS
        ]
        ex = df.select([*slot_e, *num_e])
        pids = np.ascontiguousarray(ex.select([f"p{i}" for i in range(n_slots)]).to_numpy(), dtype=np.int64)
        sals = np.ascontiguousarray(ex.select([f"s{i}" for i in range(n_slots)]).to_numpy(), dtype=np.int32)
        pts, pays, ranks = ex["points"].to_numpy(), ex["payout"].to_numpy(), ex["rank"].to_numpy()
    else:
        pids, sals = np.empty((0, n_slots), dtype=np.int64), np.empty((0, n_slots), dtype=np.int32)
        pts, pays, ranks = np.empty(0, dtype=np.float64), np.empty(0, dtype=np.float64), np.empty(0, dtype=np.int32)

    names = df["username"].fill_null("").to_list() if n and "username" in df.columns else [""] * n
    hcache = {u: hashlib.sha256(u.encode("utf-8")).hexdigest() for u in set(names)}
    hashes, unames = tuple(hcache[u] for u in names), (tuple(names) if include_usernames else None)
    return ContestLineups(cid, slate_id, fmt, n, slots, pids, sals, pts, pays, ranks, hashes, unames)
