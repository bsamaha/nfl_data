"""Zero-redownload migration from legacy flat lake directories to the Bronze/Silver/Gold medallion layout."""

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

from .store import (
    CoreState,
    CoreTableRecord,
    FeaturesState,
    LakeLocked,
    LakeStore,
    ProjectionsState,
    SnapshotFileEntry,
    SnapshotRecord,
    _lock_file_is_held,
    compute_file_sha256,
    hash_features_code,
    hash_projections_code,
    hash_silver_nfl_code,
    replace_with_retry,
    validate_snapshot_id,
    write_json_atomic,
)

_LEGACY_LAYOUT_MOVES: tuple[tuple[str, str], ...] = (
    ("raw", "bronze/nflverse/raw"),
    ("clean", "bronze/nflverse/clean"),
    ("set_aside", "bronze/nflverse/set_aside"),
    ("core", "silver/nfl"),
    ("features", "gold/features"),
    ("projections", "gold/projections"),
)
_MEDALLION_CHECK_DIRS = ("bronze/nflverse", "silver/nfl", "gold/features", "gold/projections")
_BACKUP_DIR_NAMES = (
    "_core_backup",
    "_features_backup",
    "_projections_backup",
    "_silver_nfl_backup",
    "_silver_markets_backup",
    "_silver_dfs_backup",
    "_gold_features_backup",
    "_gold_projections_backup",
    "_gold_market_signals_backup",
)
_LEGACY_PREFIXES = tuple(f"{legacy}/" for legacy, _ in _LEGACY_LAYOUT_MOVES)
_CONTEST_CSV_RE = re.compile(r"^contest_(\d+)\.csv\.zst$")
_SEASON_DIR_RE = re.compile(r"^season=(\d{4})$")
_STALE_CACHE_SUBDIRS = ("gold_features", "gold_projections")
_STALE_SNAPSHOT_IDS = ("baseline_2026_wk12",)

type _MigratedState = CoreState | FeaturesState | ProjectionsState


@dataclass(frozen=True)
class MigrationSummary:
    """Summary of one legacy-to-medallion lake migration or dry run."""

    root_dir: str
    dry_run: bool
    already_migrated: bool
    moved_directories: tuple[tuple[str, str], ...]
    created_directories: tuple[str, ...]
    rewritten_manifests: tuple[str, ...]
    migrated_snapshots: tuple[str, ...]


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
    market_migration: object | None = None


def _rewrite_prefix(path_value: str, old_prefix: str, new_prefix: str) -> str:
    return f"{new_prefix}{path_value[len(old_prefix) :]}" if path_value.startswith(old_prefix) else path_value


def _rewrite_legacy_rel_path(rel_path: str) -> str:
    for legacy, medallion in _LEGACY_LAYOUT_MOVES:
        old_prefix = f"{legacy}/"
        if rel_path.startswith(old_prefix):
            return f"{medallion}/{rel_path[len(old_prefix) :]}"
    return rel_path


def _check_locks_and_backups(lake: LakeStore) -> None:
    if other_locks := [resource for resource in lake.list_active_lock_resources() if resource != "migrate"]:
        raise LakeLocked(f"cannot migrate while active lake lock(s) exist: {', '.join(other_locks)}")
    legacy_lock = lake.root_dir / ".lake.lock"
    if _lock_file_is_held(legacy_lock):
        raise LakeLocked(f"cannot migrate while legacy lock {legacy_lock} is held")
    if existing_backups := [name for name in _BACKUP_DIR_NAMES if (lake.root_dir / name).exists()]:
        raise ValueError(
            f"cannot migrate while interrupted publish backup directory exists: {', '.join(existing_backups)}"
        )


def _rewrite_ingest_manifest_payload(ingest_manifest: dict[str, dict]) -> dict[str, dict]:
    rewritten: dict[str, dict] = {}
    for file_id, entry in ingest_manifest.items():
        updated = dict(entry)
        if isinstance(raw_path := updated.get("raw_path"), str):
            updated["raw_path"] = _rewrite_prefix(raw_path, "raw/", "bronze/nflverse/raw/")
        rewritten[file_id] = updated
    return rewritten


def _rewrite_layer_state[StateT: _MigratedState](
    state: StateT,
    input_field: str,
    old_input_prefix: str,
    new_input_prefix: str,
    old_table_prefix: str,
    new_table_prefix: str,
    code_hash: str | None,
) -> StateT:
    rewritten_inputs = {
        _rewrite_prefix(rel_path, old_input_prefix, new_input_prefix): digest
        for rel_path, digest in getattr(state, input_field).items()
    }
    rewritten_tables = {
        table_name: CoreTableRecord(
            rows=table_record.rows,
            files={
                _rewrite_prefix(rel_path, old_table_prefix, new_table_prefix): digest
                for rel_path, digest in table_record.files.items()
            },
        )
        for table_name, table_record in state.tables.items()
    }
    updates: dict[str, object] = {input_field: rewritten_inputs, "tables": rewritten_tables}
    if code_hash is not None:
        updates["code_sha256"] = code_hash
    return state.model_copy(update=updates)


_STATE_LAYER_SPECS = (
    (
        "core_state.json",
        "load_core_state",
        "save_core_state",
        "clean_inputs",
        "clean/",
        "bronze/nflverse/clean/",
        "core/",
        "silver/nfl/",
        hash_silver_nfl_code,
    ),
    (
        "features_state.json",
        "load_features_state",
        "save_features_state",
        "core_inputs",
        "core/",
        "silver/nfl/",
        "features/",
        "gold/features/",
        hash_features_code,
    ),
    (
        "projections_state.json",
        "load_projections_state",
        "save_projections_state",
        "features_inputs",
        "features/",
        "gold/features/",
        "projections/",
        "gold/projections/",
        hash_projections_code,
    ),
)


def _manifest_has_legacy_paths(lake: LakeStore) -> list[str]:
    found: list[str] = []
    if (lake.manifest_dir / "ingest_manifest.json").is_file() and any(
        isinstance(entry.get("raw_path"), str) and entry["raw_path"].startswith("raw/")
        for entry in lake.load_ingest_manifest().values()
    ):
        found.append("ingest_manifest.json")
    for filename, load_attr, _, input_field, old_in, _, old_tbl, _, _ in _STATE_LAYER_SPECS:
        state = getattr(lake, load_attr)()
        if state is not None and (
            any(key.startswith(old_in) for key in getattr(state, input_field))
            or any(key.startswith(old_tbl) for table in state.tables.values() for key in table.files)
        ):
            found.append(filename)
    return found


def _verify_file_checksum(root_dir: Path, rel_path: str, expected_sha256: str | None, manifest_label: str) -> None:
    file_path = root_dir / rel_path
    if not file_path.is_file():
        raise ValueError(f"pre-flight validation failed: missing {rel_path} recorded in {manifest_label}")
    if expected_sha256 and compute_file_sha256(file_path) != expected_sha256:
        raise ValueError(f"pre-flight validation failed: {rel_path} checksum does not match {manifest_label}")


def _validate_legacy_lake_layers(lake: LakeStore) -> tuple[dict[str, dict] | None, list[tuple[tuple, _MigratedState]]]:
    ingest_manifest: dict[str, dict] | None = None
    if (lake.manifest_dir / "ingest_manifest.json").is_file():
        ingest_manifest = lake.load_ingest_manifest()
        for entry in ingest_manifest.values():
            _verify_file_checksum(
                lake.root_dir,
                f"clean/{entry['dataset']}/{entry['filename']}",
                entry.get("clean_sha256"),
                "manifest/ingest_manifest.json",
            )
            if entry.get("set_aside_rows") or entry.get("set_aside_sha256"):
                _verify_file_checksum(
                    lake.root_dir,
                    f"set_aside/{entry['dataset']}/{entry['filename']}",
                    entry.get("set_aside_sha256"),
                    "manifest/ingest_manifest.json",
                )

    loaded_states: list[tuple[tuple, _MigratedState]] = []
    for spec in _STATE_LAYER_SPECS:
        filename, load_attr = spec[0], spec[1]
        state = getattr(lake, load_attr)()
        if state is not None:
            for table_name, table_record in sorted(state.tables.items()):
                for rel_path, expected_sha256 in sorted(table_record.files.items()):
                    file_path = lake.root_dir / rel_path
                    if not file_path.is_file():
                        raise ValueError(
                            f"pre-flight validation failed: missing {rel_path} recorded in manifest/{filename} ({table_name})"
                        )
                    if compute_file_sha256(file_path) != expected_sha256:
                        raise ValueError(
                            f"pre-flight validation failed: {rel_path} checksum does not match manifest/{filename}"
                        )
            loaded_states.append((spec, state))
    return ingest_manifest, loaded_states


def _find_and_validate_legacy_snapshots(lake: LakeStore) -> list[tuple[Path, SnapshotRecord]]:
    if not lake.snapshots_dir.is_dir() or lake.snapshots_dir.is_symlink() or lake.snapshots_dir.is_junction():
        return []

    legacy_snapshots: list[tuple[Path, SnapshotRecord]] = []
    for child in sorted(lake.snapshots_dir.iterdir()):
        if not child.is_dir() or child.is_symlink() or child.is_junction():
            continue
        try:
            validate_snapshot_id(child.name)
            manifest_path = child / "snapshot.json"
            if not manifest_path.is_file():
                continue
            record = SnapshotRecord.model_validate_json(manifest_path.read_text(encoding="utf-8"))
        except OSError, ValueError:
            continue
        if record.snapshot_id != child.name or not (
            any(entry.relative_path.startswith(_LEGACY_PREFIXES) for entry in record.files)
            or any((child / legacy).exists() for legacy, _ in _LEGACY_LAYOUT_MOVES)
        ):
            continue

        for legacy_rel, medallion_rel in _LEGACY_LAYOUT_MOVES:
            if (child / legacy_rel).exists() and (child / medallion_rel).exists():
                raise ValueError(
                    f"snapshot {child.name!r} has conflicting legacy and medallion directories: "
                    f"{legacy_rel} and {medallion_rel}"
                )
        if record.file_count != len(record.files):
            raise ValueError(f"snapshot {child.name!r} failed pre-flight validation: file_count mismatch")
        if record.total_bytes != sum(entry.size_bytes for entry in record.files):
            raise ValueError(f"snapshot {child.name!r} failed pre-flight validation: total_bytes mismatch")
        for entry in record.files:
            file_path = child / entry.relative_path
            if not file_path.is_file():
                raise ValueError(f"snapshot {child.name!r} failed pre-flight validation: missing {entry.relative_path}")
            if file_path.stat().st_size != entry.size_bytes:
                raise ValueError(
                    f"snapshot {child.name!r} failed pre-flight validation: size mismatch for {entry.relative_path}"
                )
            if compute_file_sha256(file_path) != entry.sha256:
                raise ValueError(
                    f"snapshot {child.name!r} failed pre-flight validation: checksum mismatch for {entry.relative_path}"
                )
        legacy_snapshots.append((child, record))
    return legacy_snapshots


def _migrate_one_snapshot(snap_dir: Path, record: SnapshotRecord) -> None:
    for legacy_rel, medallion_rel in _LEGACY_LAYOUT_MOVES:
        src = snap_dir / legacy_rel
        if src.exists():
            dst = snap_dir / medallion_rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            replace_with_retry(src, dst)

    snap_store = LakeStore(snap_dir)
    if (snap_store.manifest_dir / "ingest_manifest.json").is_file():
        write_json_atomic(
            snap_store.manifest_dir / "ingest_manifest.json",
            _rewrite_ingest_manifest_payload(snap_store.load_ingest_manifest()),
        )
    for filename, load_attr, _, input_field, old_in, new_in, old_tbl, new_tbl, _ in _STATE_LAYER_SPECS:
        if (snap_store.manifest_dir / filename).is_file():
            state = getattr(snap_store, load_attr)()
            if state is not None:
                rewritten = _rewrite_layer_state(state, input_field, old_in, new_in, old_tbl, new_tbl, None)
                write_json_atomic(snap_store.manifest_dir / filename, rewritten.model_dump())

    updated_entries: list[SnapshotFileEntry] = []
    bronze_clean_checksums: dict[str, str] = {}
    bronze_set_aside_checksums: dict[str, str] = {}
    for entry in record.files:
        new_rel = _rewrite_legacy_rel_path(entry.relative_path)
        file_path = snap_dir / new_rel
        if new_rel.startswith("manifest/"):
            size_bytes = file_path.stat().st_size
            sha256 = compute_file_sha256(file_path)
        else:
            size_bytes = entry.size_bytes
            sha256 = entry.sha256
        updated_entries.append(SnapshotFileEntry(relative_path=new_rel, size_bytes=size_bytes, sha256=sha256))
        if new_rel.startswith("bronze/nflverse/clean/"):
            bronze_clean_checksums[new_rel] = sha256
        elif new_rel.startswith("bronze/nflverse/set_aside/"):
            bronze_set_aside_checksums[new_rel] = sha256

    updated_entries.sort(key=lambda item: item.relative_path)
    updated_record = record.model_copy(
        update={
            "snapshot_format": "medallion_lean",
            "bronze_clean_checksums": bronze_clean_checksums or dict(record.bronze_clean_checksums),
            "bronze_set_aside_checksums": bronze_set_aside_checksums or dict(record.bronze_set_aside_checksums),
            "bronze_market_watermarks": dict(record.bronze_market_watermarks),
            "file_count": len(updated_entries),
            "total_bytes": sum(item.size_bytes for item in updated_entries),
            "files": updated_entries,
        }
    )
    write_json_atomic(snap_dir / "snapshot.json", updated_record.model_dump())


def _execute_migration(lake: LakeStore, *, dry_run: bool) -> MigrationSummary:
    _check_locks_and_backups(lake)

    if pair_conflicts := [
        f"{legacy} -> {medallion}"
        for legacy, medallion in _LEGACY_LAYOUT_MOVES
        if (lake.root_dir / legacy).exists() and (lake.root_dir / medallion).exists()
    ]:
        raise ValueError(
            f"partial/conflicting lake state: both legacy and medallion directories exist for {', '.join(pair_conflicts)}"
        )

    legacy_present = [legacy for legacy, _ in _LEGACY_LAYOUT_MOVES if (lake.root_dir / legacy).exists()]
    medallion_present = [rel for rel in _MEDALLION_CHECK_DIRS if (lake.root_dir / rel).exists()]
    if legacy_present and medallion_present:
        raise ValueError(
            f"partial/conflicting lake state: legacy directories ({', '.join(legacy_present)}) "
            f"coexist with medallion directories ({', '.join(medallion_present)})"
        )

    legacy_snapshots = _find_and_validate_legacy_snapshots(lake)

    if not legacy_present:
        if legacy_manifests := _manifest_has_legacy_paths(lake):
            raise ValueError(
                "inconsistent lake state: manifest file(s) contain legacy paths without legacy directories "
                f"({', '.join(legacy_manifests)})"
            )
        if not dry_run:
            for snap_dir, record in legacy_snapshots:
                _migrate_one_snapshot(snap_dir, record)
        return MigrationSummary(
            root_dir=str(lake.root_dir),
            dry_run=dry_run,
            already_migrated=not legacy_snapshots,
            moved_directories=(),
            created_directories=(),
            rewritten_manifests=(),
            migrated_snapshots=tuple(record.snapshot_id for _, record in legacy_snapshots),
        )

    ingest_manifest, loaded_states = _validate_legacy_lake_layers(lake)
    planned_moves = tuple(
        (legacy, medallion) for legacy, medallion in _LEGACY_LAYOUT_MOVES if (lake.root_dir / legacy).exists()
    )
    planned_creations = tuple(
        lake.relative_posix_path(path)
        for path in (lake.markets_spool_dir, lake.silver_markets_dir)
        if not path.exists()
    )
    planned_manifests = [
        *(["ingest_manifest.json"] if ingest_manifest is not None else []),
        *(spec[0] for spec, _ in loaded_states),
    ]

    if not dry_run:
        for legacy_rel, medallion_rel in planned_moves:
            dst = lake.root_dir / medallion_rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            replace_with_retry(lake.root_dir / legacy_rel, dst)
        lake.markets_spool_dir.mkdir(parents=True, exist_ok=True)
        lake.silver_markets_dir.mkdir(parents=True, exist_ok=True)
        if ingest_manifest is not None:
            lake.save_ingest_manifest(_rewrite_ingest_manifest_payload(ingest_manifest))
        for spec, state in loaded_states:
            _, _, save_attr, input_field, old_in, new_in, old_tbl, new_tbl, hash_fn = spec
            getattr(lake, save_attr)(
                _rewrite_layer_state(state, input_field, old_in, new_in, old_tbl, new_tbl, hash_fn())
            )
        for snap_dir, record in legacy_snapshots:
            _migrate_one_snapshot(snap_dir, record)

    return MigrationSummary(
        root_dir=str(lake.root_dir),
        dry_run=dry_run,
        already_migrated=False,
        moved_directories=planned_moves,
        created_directories=planned_creations,
        rewritten_manifests=tuple(planned_manifests),
        migrated_snapshots=tuple(record.snapshot_id for _, record in legacy_snapshots),
    )


def migrate(lake: LakeStore, *, dry_run: bool = False) -> MigrationSummary:
    """Migrate a legacy lake directory layout and its manifests/snapshots into the Medallion layout."""
    if lake.read_only:
        raise PermissionError(f"{lake.root_dir} is a read-only snapshot store")
    if not lake.root_dir.exists():
        return MigrationSummary(
            root_dir=str(lake.root_dir),
            dry_run=dry_run,
            already_migrated=True,
            moved_directories=(),
            created_directories=(),
            rewritten_manifests=(),
            migrated_snapshots=(),
        )
    if not lake.root_dir.is_dir():
        raise ValueError(f"lake root is not a directory: {lake.root_dir}")
    if dry_run:
        return _execute_migration(lake, dry_run=True)
    with lake.acquire_lock("migrate"):
        return _execute_migration(lake, dry_run=False)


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
        migrate_market_fn = getattr(stream_compact, "migrate_market_storage", None)
        market_migration = (
            migrate_market_fn(lake, include_open_day=include_open_day, dry_run=dry_run)
            if migrate_market_fn is not None
            else None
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
