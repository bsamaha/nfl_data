"""Zero-redownload migration from legacy flat lake directories to the Bronze/Silver/Gold medallion layout."""

from __future__ import annotations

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
    "_gold_features_backup",
    "_gold_projections_backup",
)
_LEGACY_PREFIXES = tuple(f"{legacy}/" for legacy, _ in _LEGACY_LAYOUT_MOVES)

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
            "snapshot_format": "legacy_full",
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
