"""Offline reader for compressed DraftKings contest lineup CSV files."""

from __future__ import annotations

import csv
import hashlib
import io
import re
from compression import zstd
from dataclasses import dataclass
from pathlib import Path

import polars as pl

_CLASSIC_SLOTS: tuple[str, ...] = ("QB", "RB1", "RB2", "WR1", "WR2", "WR3", "TE", "FLEX", "DST")
_SHOWDOWN_SLOTS: tuple[str, ...] = ("CPT", "FLEX1", "FLEX2", "FLEX3", "FLEX4", "FLEX5")
_ID_SALARY_RE = re.compile(r"\bid:\s*(\d+)\s*,\s*salary:\s*(\d+)")
_ID_ONLY_RE = re.compile(r"\bid:\s*(\d+)")
_SALARY_ONLY_RE = re.compile(r"\bsalary:\s*(\d+)")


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


def _parse_slot_cell(cell: str) -> tuple[int, int]:
    text = cell.strip()
    if not text:
        return 0, 0
    if (match := _ID_SALARY_RE.search(text)) is not None:
        return int(match.group(1)), int(match.group(2))
    pid_match = _ID_ONLY_RE.search(text)
    sal_match = _SALARY_ONLY_RE.search(text)
    return (int(pid_match.group(1)) if pid_match else 0), (int(sal_match.group(1)) if sal_match else 0)


def _detect_slots(fieldnames: list[str] | None, contest_format: str) -> tuple[str, ...]:
    if not fieldnames:
        return _SHOWDOWN_SLOTS if contest_format == "showdown" else _CLASSIC_SLOTS
    field_set = set(fieldnames)
    if all(slot in field_set for slot in _CLASSIC_SLOTS):
        return _CLASSIC_SLOTS
    if all(slot in field_set for slot in _SHOWDOWN_SLOTS):
        return _SHOWDOWN_SLOTS
    raise ValueError(f"unrecognized contest lineup CSV header: {fieldnames!r}")


def count_lineup_csv_entries(file_path: Path) -> int:
    """Return the exact number of entry rows in a `.csv.zst` lineup file."""
    raw = zstd.decompress(file_path.read_bytes()).decode("utf-8", errors="replace")
    reader = csv.reader(io.StringIO(raw))
    try:
        next(reader)
    except StopIteration:
        return 0
    return sum(1 for row in reader if row)


def _parse_float(raw: str | None) -> float:
    text = (raw or "").strip()
    return float(text) if text else 0.0


def _parse_int(raw: str | None) -> int:
    text = (raw or "").strip()
    return int(float(text)) if text else 0


def read_contest_lineups(
    lake_root: Path | str,
    contest_id: str | int,
    *,
    include_usernames: bool = False,
) -> ContestLineups:
    """Load all entries for `contest_id` from `silver/dfs/dfs_contest.parquet` and its `.csv.zst` file."""
    import numpy as np

    root = Path(lake_root)
    contest_pq = root / "silver" / "dfs" / "dfs_contest.parquet"
    if not contest_pq.is_file():
        raise FileNotFoundError(f"missing silver/dfs contest table: {contest_pq}")

    cid = str(contest_id)
    matches = (
        pl.scan_parquet(contest_pq)
        .filter(pl.col("contest_id") == cid)
        .select("contest_id", "slate_id", "format", "lineup_file_relative_path")
        .collect()
    )
    if matches.is_empty():
        raise KeyError(f"unknown contest_id: {cid}")

    row = matches.row(0, named=True)
    rel_path = row["lineup_file_relative_path"]
    if not rel_path:
        raise FileNotFoundError(f"contest {cid} has no lineup file")

    lineup_path = root / rel_path
    if not lineup_path.is_file():
        raise FileNotFoundError(f"lineup file not found: {lineup_path}")

    raw_text = zstd.decompress(lineup_path.read_bytes()).decode("utf-8", errors="replace")
    reader = csv.DictReader(io.StringIO(raw_text))
    contest_format = str(row["format"] or "classic")
    slots = _detect_slots(list(reader.fieldnames or []), contest_format)
    if slots == _SHOWDOWN_SLOTS:
        contest_format = "showdown"
    elif slots == _CLASSIC_SLOTS:
        contest_format = "classic"

    pids_list: list[list[int]] = []
    sals_list: list[list[int]] = []
    pts_list: list[float] = []
    pays_list: list[float] = []
    ranks_list: list[int] = []
    hashes_list: list[str] = []
    names_list: list[str] = []

    for csv_row in reader:
        if not csv_row:
            continue
        row_pids: list[int] = []
        row_sals: list[int] = []
        for slot in slots:
            pid, sal = _parse_slot_cell(csv_row.get(slot) or "")
            row_pids.append(pid)
            row_sals.append(sal)
        pids_list.append(row_pids)
        sals_list.append(row_sals)
        pts_list.append(_parse_float(csv_row.get("points")))
        pays_list.append(_parse_float(csv_row.get("payout")))
        ranks_list.append(_parse_int(csv_row.get("rank")))
        uname = str(csv_row.get("username") or "")
        hashes_list.append(hashlib.sha256(uname.encode("utf-8")).hexdigest())
        if include_usernames:
            names_list.append(uname)

    n_entries = len(pts_list)
    n_slots = len(slots)
    player_ids = np.array(pids_list, dtype=np.int64) if n_entries else np.empty((0, n_slots), dtype=np.int64)
    salaries = np.array(sals_list, dtype=np.int32) if n_entries else np.empty((0, n_slots), dtype=np.int32)
    lineup_points = np.array(pts_list, dtype=np.float64)
    payouts = np.array(pays_list, dtype=np.float64)
    ranks = np.array(ranks_list, dtype=np.int32)

    return ContestLineups(
        contest_id=cid,
        slate_id=str(row["slate_id"] or ""),
        contest_format=contest_format,
        entry_count=n_entries,
        slots=slots,
        player_ids=player_ids,
        salaries=salaries,
        lineup_points=lineup_points,
        payouts=payouts,
        ranks=ranks,
        user_hashes=tuple(hashes_list),
        usernames=tuple(names_list) if include_usernames else None,
    )
