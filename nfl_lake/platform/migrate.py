"""Wave 3 zero-legacy storage migration across Bronze lineups, stat_api bundles, markets, and raw players."""

from __future__ import annotations

import csv
import re
import shutil
import tarfile
import uuid
from compression import zstd
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

import polars as pl

from nfl_lake.bronze.streams import compact as stream_compact
from nfl_lake.platform.sql import resolve_max_threads
from nfl_lake.silver.dfs.lineups import (
    CLASSIC_SLOTS,
    SHOWDOWN_SLOTS,
    contest_lineup_parquet_schema,
    validate_lineup_parquet_schema,
)

from .store import LakeLocked, LakeStore, replace_with_retry

_BACKUP_DIR_NAMES = (
    "_silver_nfl_backup",
    "_silver_markets_backup",
    "_silver_dfs_backup",
    "_gold_features_backup",
    "_gold_projections_backup",
    "_gold_market_signals_backup",
)
_CONTEST_CSV_RE = re.compile(r"^contest_(\d+)\.csv\.zst$")
_SEASON_DIR_RE = re.compile(r"^season=(\d{4})$")
_STALE_CACHE_SUBDIRS = ("gold_features", "gold_projections")
_STALE_SNAPSHOT_IDS = ("baseline_2026_wk12",)


@dataclass(frozen=True)
class StorageMigrationSummary:
    """Summary of one Wave 3 zero-legacy storage migration or dry run."""

    root_dir: str
    dry_run: bool
    include_open_day: bool
    converted_lineup_files: tuple[str, ...]
    removed_lineup_csv_files: int
    bundled_stat_api_json_dirs: tuple[str, ...]
    removed_stat_api_json_files: int
    removed_raw_player_files: int
    removed_stale_files: tuple[str, ...]
    removed_snapshots: tuple[str, ...]
    market_migration: stream_compact.MarketStorageMigrationSummary | None = None


def _season_from_lineup_path(path: Path) -> int:
    for parent in path.parents:
        if (m := _SEASON_DIR_RE.fullmatch(parent.name)) is not None:
            return int(m.group(1))
    raise ValueError(f"cannot determine season from contest lineup path: {path}")


def _parse_contest_lineup_csv(path: Path) -> tuple[int, str, str, pl.DataFrame]:
    match = _CONTEST_CSV_RE.fullmatch(path.name)
    if match is None:
        raise ValueError(f"unexpected contest lineup filename: {path}")
    contest_id = match.group(1)
    season = _season_from_lineup_path(path)
    raw = zstd.decompress(path.read_bytes())
    if not raw.strip():
        raise ValueError(f"empty contest lineup CSV without header: {path}")
    first_line = raw.split(b"\n", 1)[0].decode("utf-8", errors="replace").strip("\r\n")
    header = next(csv.reader([first_line]), [])
    header_set = set(header)
    if set(CLASSIC_SLOTS).issubset(header_set):
        contest_format, slots = "classic", CLASSIC_SLOTS
    elif set(SHOWDOWN_SLOTS).issubset(header_set):
        contest_format, slots = "showdown", SHOWDOWN_SLOTS
    else:
        raise ValueError(f"unrecognized contest lineup CSV header in {path}: {header!r}")

    schema = contest_lineup_parquet_schema(contest_format)
    want_cols = [c for c in ("slate_id", "points", "payout", "rank", "username", *slots) if c in header_set]
    has_blank = b"\n\n" in raw or b"\r\n\r\n" in raw
    df = pl.read_csv(
        raw,
        columns=None if has_blank else want_cols,
        infer_schema_length=0,
        encoding="utf8-lossy",
        truncate_ragged_lines=True,
    )
    if has_blank:
        df = df.filter(~pl.all_horizontal(pl.all().is_null()))
    if df.is_empty():
        return season, contest_format, contest_id, pl.DataFrame(schema=schema)

    cols = set(df.columns)
    c = pl.col
    slate_expr = (
        c("slate_id").cast(pl.String).str.strip_chars().fill_null("")
        if "slate_id" in cols
        else pl.lit("", dtype=pl.String)
    ).alias("slate_id")
    points_expr = (
        c("points").cast(pl.String).str.strip_chars().cast(pl.Float64, strict=False).fill_null(0.0)
        if "points" in cols
        else pl.lit(0.0, dtype=pl.Float64)
    ).alias("points")
    payout_expr = (
        c("payout").cast(pl.String).str.strip_chars().cast(pl.Float64, strict=False).fill_null(0.0)
        if "payout" in cols
        else pl.lit(0.0, dtype=pl.Float64)
    ).alias("payout")
    rank_expr = (
        c("rank").cast(pl.String).str.strip_chars().cast(pl.Float64, strict=False).cast(pl.Int32).fill_null(0)
        if "rank" in cols
        else pl.lit(0, dtype=pl.Int32)
    ).alias("rank")
    username_expr = (
        c("username").cast(pl.String).fill_null("") if "username" in cols else pl.lit("", dtype=pl.String)
    ).alias("username")
    slot_exprs = [
        c(slot).cast(pl.String).str.extract(r"\bid:\s*(\d+)", 1).cast(pl.Int32).fill_null(0).alias(slot)
        for slot in slots
    ]
    parsed = df.select(
        [
            pl.lit(contest_id, dtype=pl.String).alias("contest_id"),
            slate_expr,
            points_expr,
            payout_expr,
            rank_expr,
            username_expr,
            *slot_exprs,
        ]
    )
    return season, contest_format, contest_id, parsed


def _migrate_contest_lineups(lake: LakeStore, staging_dir: Path, *, dry_run: bool) -> tuple[tuple[str, ...], int]:
    lu_dir = lake.bronze_dir / "stat_api" / "dfs" / "contest_lineups_dk"
    if not lu_dir.is_dir():
        return (), 0
    csv_paths = sorted(p for p in lu_dir.rglob("*.csv.zst") if p.is_file())
    if not csv_paths:
        return (), 0

    workers = resolve_max_threads(len(csv_paths), default_cap=16)
    if workers == 1:
        parsed_items = [_parse_contest_lineup_csv(p) for p in csv_paths]
    else:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            parsed_items = list(pool.map(_parse_contest_lineup_csv, csv_paths))

    grouped: dict[tuple[int, str], list[tuple[str, pl.DataFrame]]] = {}
    for season, fmt, cid, frame in parsed_items:
        grouped.setdefault((season, fmt), []).append((cid, frame))

    converted_rel_paths = tuple(
        sorted(lake.relative_posix_path(lu_dir / f"season={season}_{fmt}.parquet") for season, fmt in grouped)
    )
    if dry_run:
        return converted_rel_paths, len(csv_paths)

    staged_targets: list[tuple[Path, Path, int]] = []
    for (season, fmt), items in sorted(grouped.items()):
        final_pq = lu_dir / f"season={season}_{fmt}.parquet"
        staged_pq = staging_dir / "lineups" / final_pq.name
        staged_pq.parent.mkdir(parents=True, exist_ok=True)
        frames = [frame for _, frame in items]
        new_cids = [cid for cid, _ in items]
        if final_pq.is_file():
            existing = pl.read_parquet(final_pq)
            validate_lineup_parquet_schema(existing.schema, expected_format=fmt)
            kept = existing.filter(~pl.col("contest_id").is_in(pl.Series(new_cids, dtype=pl.String).implode()))
            if not kept.is_empty():
                frames.insert(0, kept.select(list(contest_lineup_parquet_schema(fmt))))
        combined = pl.concat(frames, how="vertical").sort(["contest_id", "rank"])
        expected_rows = combined.height
        combined.write_parquet(staged_pq, compression="zstd")
        validate_lineup_parquet_schema(pl.read_parquet_schema(staged_pq), expected_format=fmt)
        actual_rows = int(pl.scan_parquet(staged_pq).select(pl.len()).collect().item())
        if actual_rows != expected_rows:
            raise ValueError(
                f"lineup Parquet verification failed for {final_pq.name}: expected {expected_rows} rows, got {actual_rows}"
            )
        staged_targets.append((staged_pq, final_pq, expected_rows))

    for staged_pq, final_pq, _ in staged_targets:
        final_pq.parent.mkdir(parents=True, exist_ok=True)
        replace_with_retry(staged_pq, final_pq)
    for csv_path in csv_paths:
        csv_path.unlink(missing_ok=True)
    for child in sorted(lu_dir.iterdir()):
        if child.is_dir() and _SEASON_DIR_RE.fullmatch(child.name) and not any(child.iterdir()):
            child.rmdir()
    return converted_rel_paths, len(csv_paths)


def _bundle_stat_api_standings_jsons(
    lake: LakeStore, staging_dir: Path, *, dry_run: bool
) -> tuple[tuple[str, ...], int]:
    standings_dir = lake.bronze_dir / "stat_api" / "dfs" / "contest_standings_dk"
    if not standings_dir.is_dir():
        return (), 0
    json_paths = sorted(p for p in standings_dir.rglob("*.json") if p.is_file())
    if not json_paths:
        return (), 0
    bundle_path = standings_dir / "contest_meta.tar.zst"
    rel_dirs = (lake.relative_posix_path(standings_dir),)
    if dry_run:
        return rel_dirs, len(json_paths)

    staged_tar = staging_dir / "stat_api" / "contest_meta.tar.zst"
    staged_tar.parent.mkdir(parents=True, exist_ok=True)
    existing_dir = staging_dir / "stat_api" / "existing"
    members: list[tuple[str, Path]] = []
    seen_names: set[str] = set()
    if bundle_path.is_file():
        existing_dir.mkdir(parents=True, exist_ok=True)
        with zstd.open(bundle_path, "rb") as zf, tarfile.open(fileobj=zf, mode="r:") as tf:
            for member in tf.getmembers():
                if member.isfile():
                    extracted = existing_dir / member.name
                    extracted.parent.mkdir(parents=True, exist_ok=True)
                    src = tf.extractfile(member)
                    if src is not None:
                        extracted.write_bytes(src.read())
                        members.append((member.name, extracted))
                        seen_names.add(member.name)
    for jp in json_paths:
        arcname = jp.relative_to(standings_dir).as_posix()
        if arcname not in seen_names:
            members.append((arcname, jp))
            seen_names.add(arcname)

    with zstd.open(staged_tar, "wb") as zf, tarfile.open(fileobj=zf, mode="w") as tf:
        for arcname, src_path in sorted(members, key=lambda item: item[0]):
            tf.add(src_path, arcname=arcname, recursive=False)
    with zstd.open(staged_tar, "rb") as zf, tarfile.open(fileobj=zf, mode="r:") as tf:
        archived_names = {m.name for m in tf.getmembers() if m.isfile()}
    if not seen_names.issubset(archived_names):
        raise ValueError(f"bundled archive {bundle_path} is missing expected JSON members")
    replace_with_retry(staged_tar, bundle_path)
    for jp in json_paths:
        jp.unlink(missing_ok=True)
    for child in sorted(standings_dir.iterdir()):
        if child.is_dir() and _SEASON_DIR_RE.fullmatch(child.name) and not any(child.iterdir()):
            child.rmdir()
    return rel_dirs, len(json_paths)


def _cleanup_raw_players(lake: LakeStore, *, dry_run: bool) -> int:
    raw_players_dir = lake.raw_dir / "players"
    count = sum(1 for p in raw_players_dir.rglob("*") if p.is_file()) if raw_players_dir.is_dir() else 0
    if not dry_run:
        if raw_players_dir.is_dir():
            shutil.rmtree(raw_players_dir)
        manifest_path = lake.manifest_dir / "ingest_manifest.json"
        if manifest_path.is_file():
            manifest = lake.load_ingest_manifest()
            changed = False
            for entry in manifest.values():
                if entry.get("dataset") == "players" and entry.get("raw_path") is not None:
                    entry["raw_path"] = None
                    changed = True
            if changed:
                lake.save_ingest_manifest(manifest)
    return count


def _cleanup_stale_artifacts(lake: LakeStore, *, dry_run: bool) -> tuple[tuple[str, ...], tuple[str, ...]]:
    removed_files: list[str] = []
    for subdir in _STALE_CACHE_SUBDIRS:
        cache_subdir = lake.cache_dir / subdir
        if cache_subdir.is_dir():
            sha_files = sorted(p for p in cache_subdir.glob("*.sha256") if p.is_file())
            for sha_file in sha_files:
                removed_files.append(lake.relative_posix_path(sha_file))
                if not dry_run:
                    sha_file.unlink(missing_ok=True)
            if not dry_run and cache_subdir.is_dir() and not any(cache_subdir.iterdir()):
                cache_subdir.rmdir()
    bak_path = lake.manifest_dir / "ingest_manifest.json.bak"
    if bak_path.is_file():
        removed_files.append(lake.relative_posix_path(bak_path))
        if not dry_run:
            bak_path.unlink(missing_ok=True)

    removed_snapshots: list[str] = []
    for snap_id in _STALE_SNAPSHOT_IDS:
        snap_dir = lake.snapshots_dir / snap_id
        if snap_dir.is_dir():
            removed_snapshots.append(snap_id)
            if not dry_run:
                shutil.rmtree(snap_dir)
    return tuple(sorted(removed_files)), tuple(sorted(removed_snapshots))


def _check_storage_locks_and_backups(lake: LakeStore) -> None:
    if other_locks := [resource for resource in lake.list_active_lock_resources() if resource != "migrate"]:
        raise LakeLocked(f"cannot migrate storage while active lake lock(s) exist: {', '.join(other_locks)}")
    if existing_backups := [name for name in _BACKUP_DIR_NAMES if (lake.root_dir / name).exists()]:
        raise ValueError(
            f"cannot migrate storage while interrupted publish backup directory exists: {', '.join(existing_backups)}"
        )


def _execute_storage_migration(lake: LakeStore, *, include_open_day: bool, dry_run: bool) -> StorageMigrationSummary:
    _check_storage_locks_and_backups(lake)
    staging_dir = lake.staging_dir / f"migrate_storage_{uuid.uuid4().hex[:8]}"
    try:
        converted_lineups, removed_csvs = _migrate_contest_lineups(lake, staging_dir, dry_run=dry_run)
        bundled_dirs, removed_jsons = _bundle_stat_api_standings_jsons(lake, staging_dir, dry_run=dry_run)
        market_migration = stream_compact.migrate_market_storage(
            lake, include_open_day=include_open_day, dry_run=dry_run
        )
        removed_raw_players = _cleanup_raw_players(lake, dry_run=dry_run)
        removed_stale_files, removed_snapshots = _cleanup_stale_artifacts(lake, dry_run=dry_run)
        return StorageMigrationSummary(
            root_dir=str(lake.root_dir),
            dry_run=dry_run,
            include_open_day=include_open_day,
            converted_lineup_files=converted_lineups,
            removed_lineup_csv_files=removed_csvs,
            bundled_stat_api_json_dirs=bundled_dirs,
            removed_stat_api_json_files=removed_jsons,
            removed_raw_player_files=removed_raw_players,
            removed_stale_files=removed_stale_files,
            removed_snapshots=removed_snapshots,
            market_migration=market_migration,
        )
    finally:
        shutil.rmtree(staging_dir, ignore_errors=True)


def migrate_storage(
    lake: LakeStore,
    *,
    include_open_day: bool = False,
    dry_run: bool = False,
) -> StorageMigrationSummary:
    """Execute Wave 3 zero-legacy storage migration across Bronze lineups, markets, raw players, and stale artifacts."""
    if lake.read_only:
        raise PermissionError(f"{lake.root_dir} is a read-only snapshot store")
    if not lake.root_dir.exists():
        return StorageMigrationSummary(
            root_dir=str(lake.root_dir),
            dry_run=dry_run,
            include_open_day=include_open_day,
            converted_lineup_files=(),
            removed_lineup_csv_files=0,
            bundled_stat_api_json_dirs=(),
            removed_stat_api_json_files=0,
            removed_raw_player_files=0,
            removed_stale_files=(),
            removed_snapshots=(),
            market_migration=None,
        )
    if not lake.root_dir.is_dir():
        raise ValueError(f"lake root is not a directory: {lake.root_dir}")
    if dry_run:
        return _execute_storage_migration(lake, include_open_day=include_open_day, dry_run=True)
    with lake.acquire_lock("migrate"):
        return _execute_storage_migration(lake, include_open_day=include_open_day, dry_run=False)
