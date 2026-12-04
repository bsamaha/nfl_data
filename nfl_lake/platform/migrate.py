"""Zero-redownload migration from legacy flat lake directories to the Bronze/Silver/Gold medallion layout."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from pathlib import Path

from .store import (
    CoreState,
    CoreTableRecord,
    FeaturesState,
    LakeLocked,
    LakeStore,
    ProjectionsState,
    SnapshotFileEntry,
    SnapshotRecord,
    _lock_holder_is_running,
    compute_file_sha256,
    hash_features_code,
    hash_projections_code,
    hash_silver_nfl_code,
    replace_with_retry,
    validate_snapshot_id,
)

_DIR_MOVES: tuple[tuple[str, str], ...] = (
    ("raw", "bronze/nflverse/raw"),
    ("clean", "bronze/nflverse/clean"),
    ("set_aside", "bronze/nflverse/set_aside"),
    ("core", "silver/nfl"),
    ("features", "gold/features"),
    ("projections", "gold/projections"),
)

_SNAPSHOT_DIR_MOVES: tuple[tuple[str, str], ...] = (
    ("raw", "bronze/nflverse/raw"),
    ("clean", "bronze/nflverse/clean"),
    ("set_aside", "bronze/nflverse/set_aside"),
    ("core", "silver/nfl"),
    ("features", "gold/features"),
    ("projections", "gold/projections"),
)

_MEDALLION_CHECK_DIRS: tuple[str, ...] = (
    "bronze/nflverse",
    "silver/nfl",
    "gold/features",
    "gold/projections",
)

_BACKUP_DIR_NAMES: tuple[str, ...] = (
    "_core_backup",
    "_features_backup",
    "_projections_backup",
    "_silver_nfl_backup",
    "_gold_features_backup",
    "_gold_projections_backup",
)

_LEGACY_PATH_REWRITES: tuple[tuple[str, str], ...] = (
    ("raw/", "bronze/nflverse/raw/"),
    ("clean/", "bronze/nflverse/clean/"),
    ("set_aside/", "bronze/nflverse/set_aside/"),
    ("core/", "silver/nfl/"),
    ("features/", "gold/features/"),
    ("projections/", "gold/projections/"),
)

_LEGACY_SNAPSHOT_PREFIXES: tuple[str, ...] = (
    "raw/",
    "clean/",
    "set_aside/",
    "core/",
    "features/",
    "projections/",
)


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


def _rewrite_prefix(path_value: str, old_prefix: str, new_prefix: str) -> str:
    if path_value.startswith(old_prefix):
        return f"{new_prefix}{path_value[len(old_prefix) :]}"
    return path_value


def _rewrite_legacy_rel_path(rel_path: str) -> str:
    for old_prefix, new_prefix in _LEGACY_PATH_REWRITES:
        if rel_path.startswith(old_prefix):
            return f"{new_prefix}{rel_path[len(old_prefix) :]}"
    return rel_path


def _legacy_lock_is_held(lock_file: Path) -> bool:
    if not lock_file.exists():
        return False
    try:
        lock_info = json.loads(lock_file.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return False
    except OSError, ValueError:
        return True
    if not isinstance(lock_info, dict):
        return True
    return _lock_holder_is_running(lock_info)


def _write_json_atomic(dest_path: Path, payload: dict) -> None:
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = dest_path.parent / f"{dest_path.name}.tmp"
    with open(temp_path, "w", encoding="utf-8") as file_handle:
        file_handle.write(json.dumps(payload, indent=1, sort_keys=True))
        file_handle.flush()
        os.fsync(file_handle.fileno())
    replace_with_retry(temp_path, dest_path)


def _check_locks_and_backups(lake: LakeStore) -> None:
    other_locks = [resource for resource in lake.list_active_lock_resources() if resource != "migrate"]
    if other_locks:
        raise LakeLocked(f"cannot migrate while active lake lock(s) exist: {', '.join(other_locks)}")
    legacy_lock = lake.root_dir / ".lake.lock"
    if _legacy_lock_is_held(legacy_lock):
        raise LakeLocked(f"cannot migrate while legacy lock {legacy_lock} is held")
    existing_backups = [name for name in _BACKUP_DIR_NAMES if (lake.root_dir / name).exists()]
    if existing_backups:
        raise ValueError(
            f"cannot migrate while interrupted publish backup directory exists: {', '.join(existing_backups)}"
        )


def _rewrite_ingest_manifest_payload(ingest_manifest: dict[str, dict]) -> dict[str, dict]:
    rewritten: dict[str, dict] = {}
    for file_id, entry in ingest_manifest.items():
        updated = dict(entry)
        raw_path = updated.get("raw_path")
        if isinstance(raw_path, str):
            updated["raw_path"] = _rewrite_prefix(raw_path, "raw/", "bronze/nflverse/raw/")
        rewritten[file_id] = updated
    return rewritten


def _rewrite_core_state(core_state: CoreState, *, update_code_hash: bool) -> CoreState:
    return CoreState(
        run_id=core_state.run_id,
        built_at=core_state.built_at,
        clean_inputs={
            _rewrite_prefix(rel_path, "clean/", "bronze/nflverse/clean/"): digest
            for rel_path, digest in core_state.clean_inputs.items()
        },
        tables={
            table_name: CoreTableRecord(
                rows=table_record.rows,
                files={
                    _rewrite_prefix(rel_path, "core/", "silver/nfl/"): digest
                    for rel_path, digest in table_record.files.items()
                },
            )
            for table_name, table_record in core_state.tables.items()
        },
        code_sha256=hash_silver_nfl_code() if update_code_hash else core_state.code_sha256,
    )


def _rewrite_features_state(features_state: FeaturesState, *, update_code_hash: bool) -> FeaturesState:
    return FeaturesState(
        run_id=features_state.run_id,
        built_at=features_state.built_at,
        core_run_id=features_state.core_run_id,
        core_inputs={
            _rewrite_prefix(rel_path, "core/", "silver/nfl/"): digest
            for rel_path, digest in features_state.core_inputs.items()
        },
        draftkings_sha256=features_state.draftkings_sha256,
        tables={
            table_name: CoreTableRecord(
                rows=table_record.rows,
                files={
                    _rewrite_prefix(rel_path, "features/", "gold/features/"): digest
                    for rel_path, digest in table_record.files.items()
                },
            )
            for table_name, table_record in features_state.tables.items()
        },
        code_sha256=hash_features_code() if update_code_hash else features_state.code_sha256,
        duckdb_version=features_state.duckdb_version,
    )


def _rewrite_projections_state(projections_state: ProjectionsState, *, update_code_hash: bool) -> ProjectionsState:
    return ProjectionsState(
        run_id=projections_state.run_id,
        built_at=projections_state.built_at,
        features_run_id=projections_state.features_run_id,
        features_inputs={
            _rewrite_prefix(rel_path, "features/", "gold/features/"): digest
            for rel_path, digest in projections_state.features_inputs.items()
        },
        draftkings_sha256=projections_state.draftkings_sha256,
        model_id=projections_state.model_id,
        projection_run_id=projections_state.projection_run_id,
        tables={
            table_name: CoreTableRecord(
                rows=table_record.rows,
                files={
                    _rewrite_prefix(rel_path, "projections/", "gold/projections/"): digest
                    for rel_path, digest in table_record.files.items()
                },
            )
            for table_name, table_record in projections_state.tables.items()
        },
        code_sha256=hash_projections_code() if update_code_hash else projections_state.code_sha256,
        numpy_version=projections_state.numpy_version,
    )


def _manifest_has_legacy_paths(lake: LakeStore) -> list[str]:
    found: list[str] = []
    if (lake.manifest_dir / "ingest_manifest.json").is_file():
        ingest_manifest = lake.load_ingest_manifest()
        if any(
            isinstance(entry.get("raw_path"), str) and entry["raw_path"].startswith("raw/")
            for entry in ingest_manifest.values()
        ):
            found.append("ingest_manifest.json")
    core_state = lake.load_core_state()
    if core_state is not None and (
        any(key.startswith("clean/") for key in core_state.clean_inputs)
        or any(key.startswith("core/") for table in core_state.tables.values() for key in table.files)
    ):
        found.append("core_state.json")
    features_state = lake.load_features_state()
    if features_state is not None and (
        any(key.startswith("core/") for key in features_state.core_inputs)
        or any(key.startswith("features/") for table in features_state.tables.values() for key in table.files)
    ):
        found.append("features_state.json")
    projections_state = lake.load_projections_state()
    if projections_state is not None and (
        any(key.startswith("features/") for key in projections_state.features_inputs)
        or any(key.startswith("projections/") for table in projections_state.tables.values() for key in table.files)
    ):
        found.append("projections_state.json")
    return found


def _validate_legacy_lake_layers(
    lake: LakeStore,
) -> tuple[
    dict[str, dict] | None,
    CoreState | None,
    FeaturesState | None,
    ProjectionsState | None,
]:
    ingest_manifest: dict[str, dict] | None = None
    if (lake.manifest_dir / "ingest_manifest.json").is_file():
        ingest_manifest = lake.load_ingest_manifest()
        for entry in ingest_manifest.values():
            clean_rel = f"clean/{entry['dataset']}/{entry['filename']}"
            clean_path = lake.root_dir / clean_rel
            if not clean_path.is_file():
                raise ValueError(
                    f"pre-flight validation failed: missing {clean_rel} recorded in manifest/ingest_manifest.json"
                )
            expected_clean_sha = entry.get("clean_sha256")
            if expected_clean_sha and compute_file_sha256(clean_path) != expected_clean_sha:
                raise ValueError(
                    f"pre-flight validation failed: {clean_rel} checksum does not match manifest/ingest_manifest.json"
                )
            if entry.get("set_aside_rows") or entry.get("set_aside_sha256"):
                set_aside_rel = f"set_aside/{entry['dataset']}/{entry['filename']}"
                set_aside_path = lake.root_dir / set_aside_rel
                if not set_aside_path.is_file():
                    raise ValueError(
                        f"pre-flight validation failed: missing {set_aside_rel} recorded in manifest/ingest_manifest.json"
                    )
                expected_sa_sha = entry.get("set_aside_sha256")
                if expected_sa_sha and compute_file_sha256(set_aside_path) != expected_sa_sha:
                    raise ValueError(
                        f"pre-flight validation failed: {set_aside_rel} checksum does not match manifest/ingest_manifest.json"
                    )

    core_state = lake.load_core_state()
    if core_state is not None:
        for table_name, table_record in sorted(core_state.tables.items()):
            for rel_path, expected_sha256 in sorted(table_record.files.items()):
                file_path = lake.root_dir / rel_path
                if not file_path.is_file():
                    raise ValueError(
                        f"pre-flight validation failed: missing {rel_path} recorded in manifest/core_state.json ({table_name})"
                    )
                if compute_file_sha256(file_path) != expected_sha256:
                    raise ValueError(
                        f"pre-flight validation failed: {rel_path} checksum does not match manifest/core_state.json"
                    )

    features_state = lake.load_features_state()
    if features_state is not None:
        for table_name, table_record in sorted(features_state.tables.items()):
            for rel_path, expected_sha256 in sorted(table_record.files.items()):
                file_path = lake.root_dir / rel_path
                if not file_path.is_file():
                    raise ValueError(
                        f"pre-flight validation failed: missing {rel_path} recorded in manifest/features_state.json ({table_name})"
                    )
                if compute_file_sha256(file_path) != expected_sha256:
                    raise ValueError(
                        f"pre-flight validation failed: {rel_path} checksum does not match manifest/features_state.json"
                    )

    projections_state = lake.load_projections_state()
    if projections_state is not None:
        for table_name, table_record in sorted(projections_state.tables.items()):
            for rel_path, expected_sha256 in sorted(table_record.files.items()):
                file_path = lake.root_dir / rel_path
                if not file_path.is_file():
                    raise ValueError(
                        f"pre-flight validation failed: missing {rel_path} recorded in manifest/projections_state.json ({table_name})"
                    )
                if compute_file_sha256(file_path) != expected_sha256:
                    raise ValueError(
                        f"pre-flight validation failed: {rel_path} checksum does not match manifest/projections_state.json"
                    )

    return ingest_manifest, core_state, features_state, projections_state


def _snapshot_needs_migration(snap_dir: Path, record: SnapshotRecord) -> bool:
    if any(entry.relative_path.startswith(_LEGACY_SNAPSHOT_PREFIXES) for entry in record.files):
        return True
    return any((snap_dir / legacy).exists() for legacy, _ in _SNAPSHOT_DIR_MOVES)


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
        if record.snapshot_id != child.name:
            continue
        if not _snapshot_needs_migration(child, record):
            continue

        for legacy_rel, medallion_rel in _SNAPSHOT_DIR_MOVES:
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
    for legacy_rel, medallion_rel in _SNAPSHOT_DIR_MOVES:
        src = snap_dir / legacy_rel
        if src.exists():
            dst = snap_dir / medallion_rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            replace_with_retry(src, dst)

    snap_store = LakeStore(snap_dir)
    if (snap_store.manifest_dir / "ingest_manifest.json").is_file():
        rewritten_ingest = _rewrite_ingest_manifest_payload(snap_store.load_ingest_manifest())
        _write_json_atomic(snap_store.manifest_dir / "ingest_manifest.json", rewritten_ingest)

    if (snap_store.manifest_dir / "core_state.json").is_file():
        snap_core = snap_store.load_core_state()
        if snap_core is not None:
            rewritten_core = _rewrite_core_state(snap_core, update_code_hash=False)
            _write_json_atomic(snap_store.manifest_dir / "core_state.json", rewritten_core.model_dump())

    if (snap_store.manifest_dir / "features_state.json").is_file():
        snap_features = snap_store.load_features_state()
        if snap_features is not None:
            rewritten_features = _rewrite_features_state(snap_features, update_code_hash=False)
            _write_json_atomic(snap_store.manifest_dir / "features_state.json", rewritten_features.model_dump())

    if (snap_store.manifest_dir / "projections_state.json").is_file():
        snap_projections = snap_store.load_projections_state()
        if snap_projections is not None:
            rewritten_projections = _rewrite_projections_state(snap_projections, update_code_hash=False)
            _write_json_atomic(snap_store.manifest_dir / "projections_state.json", rewritten_projections.model_dump())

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
        updated_entries.append(
            SnapshotFileEntry(
                relative_path=new_rel,
                size_bytes=size_bytes,
                sha256=sha256,
            )
        )
        if new_rel.startswith("bronze/nflverse/clean/"):
            bronze_clean_checksums[new_rel] = sha256
        elif new_rel.startswith("bronze/nflverse/set_aside/"):
            bronze_set_aside_checksums[new_rel] = sha256

    updated_entries.sort(key=lambda item: item.relative_path)
    updated_record = SnapshotRecord(
        snapshot_id=record.snapshot_id,
        created_at=record.created_at,
        snapshot_format="legacy_full",
        core_run_id=record.core_run_id,
        core_built_at=record.core_built_at,
        features_run_id=record.features_run_id,
        features_built_at=record.features_built_at,
        projections_run_id=record.projections_run_id,
        projections_built_at=record.projections_built_at,
        code_sha256=record.code_sha256,
        features_code_sha256=record.features_code_sha256,
        projections_code_sha256=record.projections_code_sha256,
        bronze_clean_checksums=bronze_clean_checksums or dict(record.bronze_clean_checksums),
        bronze_set_aside_checksums=bronze_set_aside_checksums or dict(record.bronze_set_aside_checksums),
        bronze_market_watermarks=dict(record.bronze_market_watermarks),
        note=record.note,
        file_count=len(updated_entries),
        total_bytes=sum(item.size_bytes for item in updated_entries),
        files=updated_entries,
    )
    _write_json_atomic(snap_dir / "snapshot.json", updated_record.model_dump())


def _execute_migration(lake: LakeStore, *, dry_run: bool) -> MigrationSummary:
    _check_locks_and_backups(lake)

    pair_conflicts = [
        f"{legacy} -> {medallion}"
        for legacy, medallion in _DIR_MOVES
        if (lake.root_dir / legacy).exists() and (lake.root_dir / medallion).exists()
    ]
    if pair_conflicts:
        raise ValueError(
            f"partial/conflicting lake state: both legacy and medallion directories exist for {', '.join(pair_conflicts)}"
        )

    legacy_present = [legacy for legacy, _ in _DIR_MOVES if (lake.root_dir / legacy).exists()]
    medallion_present = [rel for rel in _MEDALLION_CHECK_DIRS if (lake.root_dir / rel).exists()]
    if legacy_present and medallion_present:
        raise ValueError(
            f"partial/conflicting lake state: legacy directories ({', '.join(legacy_present)}) "
            f"coexist with medallion directories ({', '.join(medallion_present)})"
        )

    legacy_snapshots = _find_and_validate_legacy_snapshots(lake)

    if not legacy_present:
        legacy_manifests = _manifest_has_legacy_paths(lake)
        if legacy_manifests:
            raise ValueError(
                "inconsistent lake state: manifest file(s) contain legacy paths without legacy directories "
                f"({', '.join(legacy_manifests)})"
            )
        if not legacy_snapshots:
            return MigrationSummary(
                root_dir=str(lake.root_dir),
                dry_run=dry_run,
                already_migrated=True,
                moved_directories=(),
                created_directories=(),
                rewritten_manifests=(),
                migrated_snapshots=(),
            )
        if not dry_run:
            for snap_dir, record in legacy_snapshots:
                _migrate_one_snapshot(snap_dir, record)
        return MigrationSummary(
            root_dir=str(lake.root_dir),
            dry_run=dry_run,
            already_migrated=False,
            moved_directories=(),
            created_directories=(),
            rewritten_manifests=(),
            migrated_snapshots=tuple(record.snapshot_id for _, record in legacy_snapshots),
        )

    ingest_manifest, core_state, features_state, projections_state = _validate_legacy_lake_layers(lake)

    planned_moves = tuple((legacy, medallion) for legacy, medallion in _DIR_MOVES if (lake.root_dir / legacy).exists())
    planned_creations = tuple(
        lake.relative_posix_path(path)
        for path in (lake.markets_spool_dir, lake.silver_markets_dir)
        if not path.exists()
    )
    planned_manifests: list[str] = []
    if ingest_manifest is not None:
        planned_manifests.append("ingest_manifest.json")
    if core_state is not None:
        planned_manifests.append("core_state.json")
    if features_state is not None:
        planned_manifests.append("features_state.json")
    if projections_state is not None:
        planned_manifests.append("projections_state.json")

    if not dry_run:
        for legacy_rel, medallion_rel in planned_moves:
            src = lake.root_dir / legacy_rel
            dst = lake.root_dir / medallion_rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            replace_with_retry(src, dst)

        lake.markets_spool_dir.mkdir(parents=True, exist_ok=True)
        lake.silver_markets_dir.mkdir(parents=True, exist_ok=True)

        if ingest_manifest is not None:
            lake.save_ingest_manifest(_rewrite_ingest_manifest_payload(ingest_manifest))
        if core_state is not None:
            lake.save_core_state(_rewrite_core_state(core_state, update_code_hash=True))
        if features_state is not None:
            lake.save_features_state(_rewrite_features_state(features_state, update_code_hash=True))
        if projections_state is not None:
            lake.save_projections_state(_rewrite_projections_state(projections_state, update_code_hash=True))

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
