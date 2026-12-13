"""Acceptance and regression tests for Medallion migration, per-resource locks, staging isolation,
explicit per-layer code hashing, and leaner consumer snapshots.
"""

from __future__ import annotations

import json
import os
import shutil
import socket
import tarfile
from collections.abc import Iterator
from compression import zstd
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import fake_league
import polars as pl
import pytest
import yaml
from conftest import (
    REPO_CATALOG,
    REPO_ROOT,
    relative_checksums_under,
    shared_fixture_dir,
    spool_observation,
    write_json,
)

from nfl_lake.bronze.batch.catalog import load_catalog
from nfl_lake.bronze.batch.ingest import run_update, verify_lake
from nfl_lake.bronze.batch.source import LocalFolderSource
from nfl_lake.bronze.streams.compact import compact_market_spool
from nfl_lake.bronze.streams.spool import StreamSpool
from nfl_lake.gold.features.builder import build_feature_tables, features_was_built_by_this_code
from nfl_lake.gold.projections.builder import build_projection_tables, projections_was_built_by_this_code
from nfl_lake.platform.migrate import MigrationSummary, StorageMigrationSummary, migrate, migrate_storage
from nfl_lake.platform.store import (
    CoreState,
    CoreTableRecord,
    FeaturesState,
    LakeLocked,
    LakeStore,
    ProjectionsState,
    SnapshotFileEntry,
    SnapshotRecord,
    compute_file_sha256,
    create_snapshot,
    hash_features_code,
    hash_projections_code,
    hash_silver_nfl_code,
    replace_with_retry,
    verify_snapshot,
)
from nfl_lake.silver.nfl.core import (
    build_silver_nfl_tables,
    list_changed_clean_inputs,
    silver_nfl_was_built_by_this_code,
)

LEGACY_CORE_HASH = "0" * 64
LEGACY_FEATURES_HASH = "1" * 64
LEGACY_PROJECTIONS_HASH = "2" * 64


@dataclass(frozen=True)
class FullMedallionLake:
    lake: LakeStore
    upstream_dir: Path
    catalog_path: Path

    def copy_to(self, dest_dir: Path) -> FullMedallionLake:
        shutil.copytree(self.upstream_dir, dest_dir / "upstream")
        shutil.copytree(self.lake.root_dir, dest_dir / "lake")
        return FullMedallionLake(LakeStore(dest_dir / "lake"), dest_dir / "upstream", self.catalog_path)


def _rewrite_prefix(value: str, old_prefix: str, new_prefix: str) -> str:
    return f"{new_prefix}{value[len(old_prefix) :]}" if value.startswith(old_prefix) else value


def _inject_ep_set_aside_row(upstream_dir: Path) -> None:
    ep_path = upstream_dir / "latest-data" / "ep_weekly_2025.parquet"
    frame = pl.read_parquet(ep_path)
    pl.concat([frame, frame.head(1).with_columns(pl.lit(None, dtype=pl.String).alias("player_id"))]).write_parquet(
        ep_path
    )


@pytest.fixture(scope="module")
def full_medallion_lake(tmp_path_factory: pytest.TempPathFactory) -> Iterator[FullMedallionLake]:
    def _build(root: Path) -> dict[str, object]:
        upstream_dir, catalog_path = root / "upstream", root / "datasets.yml"
        fake_league.league_files().write_upstream(upstream_dir)
        _inject_ep_set_aside_row(upstream_dir)
        catalog_spec = yaml.safe_load(REPO_CATALOG.read_text(encoding="utf-8"))
        for dataset_name in fake_league.DATASETS_NOT_GENERATED:
            del catalog_spec["datasets"][dataset_name]
        catalog_path.write_text(yaml.safe_dump(catalog_spec, sort_keys=False), encoding="utf-8")

        lake = LakeStore(root / "lake")
        run_update(load_catalog(catalog_path), LocalFolderSource(upstream_dir), lake)
        assert build_silver_nfl_tables(lake).published
        assert build_feature_tables(lake).published
        assert build_projection_tables(lake).published
        write_json(lake.manifest_dir / "listing_cache.json", {"example/repo": {"etag": '"v1"'}})
        return {"checksums": relative_checksums_under(root)}

    root, metadata = shared_fixture_dir(tmp_path_factory, "full_medallion_lake", _build)
    yield FullMedallionLake(
        lake=LakeStore(root / "lake"), upstream_dir=root / "upstream", catalog_path=root / "datasets.yml"
    )
    assert relative_checksums_under(root) == metadata["checksums"], "a test wrote to full_medallion_lake"


def _legacy_snapshot_entries(snap_dir: Path) -> list[dict[str, object]]:
    return [
        SnapshotFileEntry(
            relative_path=path.relative_to(snap_dir).as_posix(),
            size_bytes=path.stat().st_size,
            sha256=compute_file_sha256(path),
        ).model_dump()
        for path in sorted(snap_dir.rglob("*"))
        if path.is_file() and path.name != "snapshot.json"
    ]


def _convert_medallion_copy_to_legacy(lake: LakeStore, *, include_legacy_snapshot: bool = True) -> None:
    root = lake.root_dir
    if include_legacy_snapshot:
        snap_dir = lake.snapshots_dir / "baseline_legacy"
        snap_dir.mkdir(parents=True, exist_ok=True)
        for src_rel, dst_rel in (
            ("bronze/nflverse/clean", "clean"),
            ("bronze/nflverse/set_aside", "set_aside"),
            ("silver/nfl", "core"),
            ("gold/features", "features"),
            ("gold/projections", "projections"),
        ):
            if (src := root / src_rel).exists():
                shutil.copytree(src, snap_dir / dst_rel)
        snap_manifest_dir = snap_dir / "manifest"
        snap_manifest_dir.mkdir(parents=True, exist_ok=True)
        for filename in (
            "ingest_manifest.json",
            "core_state.json",
            "quality_report.json",
            "features_state.json",
            "features_quality_report.json",
            "projections_state.json",
            "projections_quality_report.json",
        ):
            if (src_manifest := lake.manifest_dir / filename).is_file():
                shutil.copyfile(src_manifest, snap_manifest_dir / filename)

    for src, dst in (
        (lake.raw_dir, root / "raw"),
        (lake.clean_dir, root / "clean"),
        (lake.set_aside_dir, root / "set_aside"),
        (lake.silver_nfl_dir, root / "core"),
        (lake.gold_features_dir, root / "features"),
        (lake.gold_projections_dir, root / "projections"),
    ):
        if src.exists():
            replace_with_retry(src, dst)
    for layer_dir in (lake.bronze_dir, lake.silver_dir, lake.gold_dir):
        if layer_dir.exists():
            shutil.rmtree(layer_dir)

    _rewrite_manifests_to_legacy(lake.manifest_dir)

    if include_legacy_snapshot:
        snap_dir = lake.snapshots_dir / "baseline_legacy"
        _rewrite_manifests_to_legacy(snap_dir / "manifest")
        snap_core = CoreState.model_validate_json(
            (snap_dir / "manifest" / "core_state.json").read_text(encoding="utf-8")
        )
        snap_features = FeaturesState.model_validate_json(
            (snap_dir / "manifest" / "features_state.json").read_text(encoding="utf-8")
        )
        snap_projections = ProjectionsState.model_validate_json(
            (snap_dir / "manifest" / "projections_state.json").read_text(encoding="utf-8")
        )
        entries = _legacy_snapshot_entries(snap_dir)
        write_json(
            snap_dir / "snapshot.json",
            {
                "snapshot_id": "baseline_legacy",
                "created_at": "2026-11-26T12:00:00Z",
                "core_run_id": snap_core.run_id,
                "core_built_at": snap_core.built_at,
                "features_run_id": snap_features.run_id,
                "features_built_at": snap_features.built_at,
                "projections_run_id": snap_projections.run_id,
                "projections_built_at": snap_projections.built_at,
                "code_sha256": LEGACY_CORE_HASH,
                "features_code_sha256": LEGACY_FEATURES_HASH,
                "projections_code_sha256": LEGACY_PROJECTIONS_HASH,
                "note": "legacy snapshot",
                "file_count": len(entries),
                "total_bytes": sum(entry["size_bytes"] for entry in entries),
                "files": entries,
            },
        )


def _rewrite_manifests_to_legacy(manifest_dir: Path) -> None:
    ingest_path = manifest_dir / "ingest_manifest.json"
    if ingest_path.is_file():
        ingest_data = json.loads(ingest_path.read_text(encoding="utf-8"))
        for entry in ingest_data.values():
            if isinstance(entry.get("raw_path"), str):
                entry["raw_path"] = _rewrite_prefix(entry["raw_path"], "bronze/nflverse/raw/", "raw/")
        write_json(ingest_path, ingest_data)

    state_rewrites = (
        (
            "core_state.json",
            CoreState,
            "clean_inputs",
            "bronze/nflverse/clean/",
            "clean/",
            "silver/nfl/",
            "core/",
            LEGACY_CORE_HASH,
        ),
        (
            "features_state.json",
            FeaturesState,
            "core_inputs",
            "silver/nfl/",
            "core/",
            "gold/features/",
            "features/",
            LEGACY_FEATURES_HASH,
        ),
        (
            "projections_state.json",
            ProjectionsState,
            "features_inputs",
            "gold/features/",
            "features/",
            "gold/projections/",
            "projections/",
            LEGACY_PROJECTIONS_HASH,
        ),
    )
    for filename, state_cls, in_key, old_in, new_in, old_tbl, new_tbl, legacy_hash in state_rewrites:
        path = manifest_dir / filename
        if path.is_file():
            state = state_cls.model_validate_json(path.read_text(encoding="utf-8"))
            rewritten = state.model_copy(
                update={
                    in_key: {_rewrite_prefix(k, old_in, new_in): v for k, v in getattr(state, in_key).items()},
                    "tables": {
                        tbl: CoreTableRecord(
                            rows=rec.rows,
                            files={_rewrite_prefix(k, old_tbl, new_tbl): v for k, v in rec.files.items()},
                        )
                        for tbl, rec in state.tables.items()
                    },
                    "code_sha256": legacy_hash,
                }
            )
            write_json(path, rewritten.model_dump())


def test_migrate_dry_run_and_live_with_legacy_snapshot_and_idempotency(
    full_medallion_lake: FullMedallionLake, tmp_path: Path, run_cli
) -> None:
    copy = full_medallion_lake.copy_to(tmp_path)
    lake = copy.lake
    _convert_medallion_copy_to_legacy(lake, include_legacy_snapshot=True)

    before_checksums = relative_checksums_under(lake.root_dir)
    runs_before = (lake.manifest_dir / "runs.jsonl").read_bytes()
    cache_before = (lake.manifest_dir / "listing_cache.json").read_bytes()

    dry_summary = migrate(lake, dry_run=True)
    assert dry_summary == MigrationSummary(
        root_dir=str(lake.root_dir),
        dry_run=True,
        already_migrated=False,
        moved_directories=(
            ("raw", "bronze/nflverse/raw"),
            ("clean", "bronze/nflverse/clean"),
            ("set_aside", "bronze/nflverse/set_aside"),
            ("core", "silver/nfl"),
            ("features", "gold/features"),
            ("projections", "gold/projections"),
        ),
        created_directories=("bronze/markets/_spool", "silver/markets"),
        rewritten_manifests=(
            "ingest_manifest.json",
            "core_state.json",
            "features_state.json",
            "projections_state.json",
        ),
        migrated_snapshots=("baseline_legacy",),
    )
    assert relative_checksums_under(lake.root_dir) == before_checksums

    dry_cli = run_cli(lake.root_dir, "migrate", "--dry-run")
    assert dry_cli.exit_code == 0 and dry_cli.stderr == ""
    assert relative_checksums_under(lake.root_dir) == before_checksums

    live_cli = run_cli(lake.root_dir, "migrate")
    assert live_cli.exit_code == 0, live_cli.stderr
    assert live_cli.stderr == ""

    for legacy_name in ("raw", "clean", "set_aside", "core", "features", "projections"):
        assert not (lake.root_dir / legacy_name).exists()

    assert lake.raw_dir.is_dir()
    assert lake.clean_dir.is_dir()
    assert lake.set_aside_dir.is_dir()
    assert lake.silver_nfl_dir.is_dir()
    assert lake.gold_features_dir.is_dir()
    assert lake.gold_projections_dir.is_dir()
    assert lake.markets_spool_dir.is_dir()
    assert lake.silver_markets_dir.is_dir()
    assert (lake.manifest_dir / "runs.jsonl").read_bytes() == runs_before
    assert (lake.manifest_dir / "listing_cache.json").read_bytes() == cache_before

    ingest_manifest = lake.load_ingest_manifest()
    raw_paths = [entry["raw_path"] for entry in ingest_manifest.values() if entry["raw_path"] is not None]
    assert raw_paths
    assert all(path.startswith("bronze/nflverse/raw/") for path in raw_paths)

    core_state = lake.load_core_state()
    features_state = lake.load_features_state()
    projections_state = lake.load_projections_state()
    assert core_state is not None and features_state is not None and projections_state is not None
    assert silver_nfl_was_built_by_this_code(core_state)
    assert features_was_built_by_this_code(features_state)
    assert projections_was_built_by_this_code(projections_state)
    assert core_state.code_sha256 == hash_silver_nfl_code()
    assert features_state.code_sha256 == hash_features_code()
    assert projections_state.code_sha256 == hash_projections_code()
    assert all(key.startswith("bronze/nflverse/clean/") for key in core_state.clean_inputs)
    assert all(key.startswith("silver/nfl/") for key in features_state.core_inputs)
    assert all(key.startswith("gold/features/") for key in projections_state.features_inputs)

    snap_dir = lake.snapshot_dir("baseline_legacy")
    assert not (snap_dir / "clean").exists()
    assert not (snap_dir / "core").exists()
    assert (snap_dir / "bronze" / "nflverse" / "clean").is_dir()
    assert (snap_dir / "bronze" / "nflverse" / "set_aside").is_dir()
    assert (snap_dir / "silver" / "nfl").is_dir()
    assert (snap_dir / "gold" / "features").is_dir()
    assert (snap_dir / "gold" / "projections").is_dir()
    snap_record = SnapshotRecord.model_validate_json((snap_dir / "snapshot.json").read_text(encoding="utf-8"))
    assert snap_record.snapshot_format == "medallion_lean"
    assert snap_record.code_sha256 == LEGACY_CORE_HASH
    assert snap_record.features_code_sha256 == LEGACY_FEATURES_HASH
    assert snap_record.projections_code_sha256 == LEGACY_PROJECTIONS_HASH
    assert snap_record.bronze_clean_checksums
    assert snap_record.bronze_set_aside_checksums

    status_cli = run_cli(lake.root_dir, "status", "--catalog", str(copy.catalog_path))
    assert status_cli.exit_code == 0, status_cli.stderr
    assert status_cli.stderr == ""

    verify_cli = run_cli(lake.root_dir, "verify", "--catalog", str(copy.catalog_path), "--deep")
    assert verify_cli.exit_code == 0, verify_cli.stderr
    assert verify_cli.stderr == ""

    snap_list_cli = run_cli(lake.root_dir, "snapshot", "list")
    assert snap_list_cli.exit_code == 0, snap_list_cli.stderr
    assert [line.split()[0] for line in snap_list_cli.stdout.strip().splitlines()[1:]] == ["baseline_legacy"]

    snap_verify_cli = run_cli(lake.root_dir, "snapshot", "verify", "baseline_legacy")
    assert snap_verify_cli.exit_code == 0, snap_verify_cli.stderr

    snap_full_verify_cli = run_cli(
        lake.root_dir, "verify", "--catalog", str(copy.catalog_path), "--snapshot", "baseline_legacy"
    )
    assert snap_full_verify_cli.exit_code == 0, snap_full_verify_cli.stderr

    rerun_summary = migrate(lake)
    assert rerun_summary == MigrationSummary(
        root_dir=str(lake.root_dir),
        dry_run=False,
        already_migrated=True,
        moved_directories=(),
        created_directories=(),
        rewritten_manifests=(),
        migrated_snapshots=(),
    )
    rerun_cli = run_cli(lake.root_dir, "migrate")
    assert rerun_cli.exit_code == 0, rerun_cli.stderr


def test_migrate_succeeds_for_behind_clean_deferred_lake(
    full_medallion_lake: FullMedallionLake, tmp_path: Path
) -> None:
    copy = full_medallion_lake.copy_to(tmp_path)
    lake = copy.lake
    _convert_medallion_copy_to_legacy(lake, include_legacy_snapshot=False)

    games_clean_path = lake.root_dir / "clean" / "schedules" / "games.parquet"
    updated_games = pl.read_parquet(games_clean_path).with_columns(pl.lit("Updated Stadium").alias("stadium"))
    updated_games.write_parquet(games_clean_path)
    new_clean_sha = compute_file_sha256(games_clean_path)

    ingest_manifest = lake.load_ingest_manifest()
    ingest_manifest["schedules/games.parquet"]["clean_sha256"] = new_clean_sha
    lake.save_ingest_manifest(ingest_manifest)

    core_before = lake.load_core_state()
    assert core_before is not None
    old_clean_sha = core_before.clean_inputs["clean/schedules/games.parquet"]
    assert old_clean_sha != new_clean_sha

    summary = migrate(lake)
    assert not summary.already_migrated
    assert ("clean", "bronze/nflverse/clean") in summary.moved_directories
    assert ("core", "silver/nfl") in summary.moved_directories

    migrated_core = lake.load_core_state()
    assert migrated_core is not None
    assert migrated_core.clean_inputs["bronze/nflverse/clean/schedules/games.parquet"] == old_clean_sha
    assert list_changed_clean_inputs(lake, migrated_core) == ["bronze/nflverse/clean/schedules/games.parquet"]


@pytest.mark.parametrize(
    ("rel_path", "unlink_only", "extra_absent_dir"),
    [
        ("clean/schedules/games.parquet", False, "bronze"),
        ("core/game.parquet", False, "silver"),
        ("features/team_game_features.parquet", True, None),
        ("projections/team_game_projections.parquet", False, None),
        ("snapshots/baseline_legacy/core/game.parquet", False, None),
    ],
)
def test_migrate_preflight_failures_leave_directories_untouched(
    full_medallion_lake: FullMedallionLake,
    tmp_path: Path,
    run_cli,
    rel_path: str,
    unlink_only: bool,
    extra_absent_dir: str | None,
) -> None:
    lake = full_medallion_lake.copy_to(tmp_path).lake
    _convert_medallion_copy_to_legacy(lake, include_legacy_snapshot=True)
    target = lake.root_dir / rel_path
    if unlink_only:
        target.unlink()
    else:
        target.write_bytes(b"corrupt")
    before = relative_checksums_under(lake.root_dir)
    if rel_path == "core/game.parquet":
        res = run_cli(lake.root_dir, "migrate")
        assert res.exit_code == 1 and "ERROR" in res.stderr and "Traceback" not in res.stderr
    else:
        with pytest.raises(ValueError):
            migrate(lake)
    assert relative_checksums_under(lake.root_dir) == before
    if extra_absent_dir is not None:
        assert not (lake.root_dir / extra_absent_dir).exists()


def test_migrate_rejects_partial_conflicting_and_inconsistent_states(
    full_medallion_lake: FullMedallionLake, tmp_path: Path, run_cli
) -> None:
    overlap_copy = full_medallion_lake.copy_to(tmp_path / "overlap")
    _convert_medallion_copy_to_legacy(overlap_copy.lake, include_legacy_snapshot=False)
    overlap_copy.lake.silver_nfl_dir.mkdir(parents=True, exist_ok=True)
    with pytest.raises(ValueError):
        migrate(overlap_copy.lake)
    assert (overlap_copy.lake.root_dir / "core").is_dir()

    mixed_copy = full_medallion_lake.copy_to(tmp_path / "mixed")
    _convert_medallion_copy_to_legacy(mixed_copy.lake, include_legacy_snapshot=False)
    shutil.rmtree(mixed_copy.lake.root_dir / "core")
    mixed_copy.lake.silver_nfl_dir.mkdir(parents=True, exist_ok=True)
    res = run_cli(mixed_copy.lake.root_dir, "migrate")
    assert res.exit_code == 1
    assert "ERROR" in res.stderr and "Traceback" not in res.stderr
    assert (mixed_copy.lake.root_dir / "clean").is_dir()

    manifest_only_copy = full_medallion_lake.copy_to(tmp_path / "manifest_only")
    _rewrite_manifests_to_legacy(manifest_only_copy.lake.manifest_dir)
    with pytest.raises(ValueError):
        migrate(manifest_only_copy.lake)


def test_migrate_refuses_active_locks_and_backup_directories(
    full_medallion_lake: FullMedallionLake, tmp_path: Path, run_cli
) -> None:
    locked_copy = full_medallion_lake.copy_to(tmp_path / "locked")
    _convert_medallion_copy_to_legacy(locked_copy.lake, include_legacy_snapshot=False)
    with locked_copy.lake.acquire_lock("silver_nfl"):
        with pytest.raises(LakeLocked):
            migrate(locked_copy.lake)
        cli_res = run_cli(locked_copy.lake.root_dir, "migrate")
        assert cli_res.exit_code == 1
        assert "ERROR" in cli_res.stderr and "Traceback" not in cli_res.stderr

    legacy_lock_path = locked_copy.lake.root_dir / ".lake.lock"
    legacy_lock_path.write_text(
        json.dumps({"pid": os.getpid(), "started": "2026-12-04T00:00:00Z", "host": socket.gethostname()}),
        encoding="utf-8",
    )
    try:
        with pytest.raises(LakeLocked):
            migrate(locked_copy.lake)
    finally:
        legacy_lock_path.unlink(missing_ok=True)

    for backup_name in ("_core_backup", "_silver_nfl_backup", "_gold_features_backup", "_gold_projections_backup"):
        backup_dir = locked_copy.lake.root_dir / backup_name
        backup_dir.mkdir()
        try:
            with pytest.raises(ValueError):
                migrate(locked_copy.lake)
        finally:
            backup_dir.rmdir()


def test_per_resource_locks_independence_blocking_stale_cleanup_and_unlock_cli(tmp_path: Path, run_cli) -> None:
    lake = LakeStore(tmp_path / "lake")
    resources = (
        "nflverse",
        "bovada",
        "kalshi",
        "polymarket",
        "compact",
        "silver_nfl",
        "gold_features",
        "gold_projections",
        "snapshot",
    )

    with ExitStack() as stack:
        for resource in resources:
            stack.enter_context(lake.acquire_lock(resource))
        assert lake.list_active_lock_resources() == sorted(resources)
        for resource in resources:
            assert lake.is_lock_held(resource) and lake.lock_path(resource).is_file()
        for blocked in ("bovada", "silver_nfl"):
            with pytest.raises(LakeLocked), lake.acquire_lock(blocked):
                pass

    assert lake.list_active_lock_resources() == []
    for resource in resources:
        assert not lake.is_lock_held(resource)
        assert not lake.lock_path(resource).exists()

    lake.locks_dir.mkdir(parents=True, exist_ok=True)
    stale_payload = {"pid": 999_999_999, "started": "2026-12-01T00:00:00Z", "host": socket.gethostname()}
    lake.lock_path("kalshi").write_text(json.dumps(stale_payload), encoding="utf-8")
    with lake.acquire_lock("kalshi") as lock_note:
        assert lock_note is not None
        assert "kalshi" in lock_note

    for resource in ("bovada", "kalshi", "silver_nfl"):
        lake.lock_path(resource).write_text(json.dumps({"pid": os.getpid(), "resource": resource}), encoding="utf-8")
        lake.lock_takeover_path(resource).write_text("", encoding="utf-8")

    res_one = run_cli(lake.root_dir, "unlock", "--resource", "bovada")
    assert res_one.exit_code == 0, res_one.stderr
    assert not lake.lock_path("bovada").exists()
    assert not lake.lock_takeover_path("bovada").exists()
    assert lake.lock_path("kalshi").is_file()
    assert lake.lock_path("silver_nfl").is_file()

    legacy_lock = lake.root_dir / ".lake.lock"
    legacy_takeover = lake.root_dir / ".lake.lock.takeover"
    legacy_lock.write_text("{}", encoding="utf-8")
    legacy_takeover.write_text("", encoding="utf-8")

    res_all = run_cli(lake.root_dir, "unlock", "--all")
    assert res_all.exit_code == 0, res_all.stderr
    assert not lake.lock_path("kalshi").exists()
    assert not lake.lock_path("silver_nfl").exists()
    assert not legacy_lock.exists()
    assert not legacy_takeover.exists()

    lake.lock_path("compact").write_text("{}", encoding="utf-8")
    legacy_lock.write_text("{}", encoding="utf-8")
    res_bare = run_cli(lake.root_dir, "unlock")
    assert res_bare.exit_code == 0, res_bare.stderr
    assert not lake.lock_path("compact").exists()
    assert not legacy_lock.exists()


def test_create_snapshot_refuses_active_locks_and_backups_without_mutating_backups(
    full_medallion_lake: FullMedallionLake, tmp_path: Path, run_cli
) -> None:
    copy = full_medallion_lake.copy_to(tmp_path)
    lake = copy.lake

    for lock_resource in ("nflverse", "silver_nfl", "gold_features", "gold_projections"):
        with lake.acquire_lock(lock_resource):
            with pytest.raises(LakeLocked):
                create_snapshot(lake, name=f"blocked_{lock_resource}")
            cli_res = run_cli(lake.root_dir, "snapshot", "create", "--name", f"blocked_{lock_resource}")
            assert cli_res.exit_code == 1
            assert not (lake.snapshots_dir / f"blocked_{lock_resource}").exists()

    for backup_dir in (
        lake.silver_nfl_backup_dir,
        lake.gold_features_backup_dir,
        lake.gold_projections_backup_dir,
    ):
        backup_dir.mkdir(parents=True, exist_ok=True)
        sentinel = backup_dir / "sentinel.txt"
        sentinel.write_text("keep_me", encoding="utf-8")
        try:
            with pytest.raises(ValueError):
                create_snapshot(lake, name="blocked_backup")
            cli_res = run_cli(lake.root_dir, "snapshot", "create", "--name", "blocked_backup")
            assert cli_res.exit_code == 1
            assert not (lake.snapshots_dir / "blocked_backup").exists()
            assert sentinel.read_text(encoding="utf-8") == "keep_me"
        finally:
            shutil.rmtree(backup_dir)


@pytest.mark.slow
def test_builds_compaction_and_snapshot_preserve_sibling_staging_directories(
    full_medallion_lake: FullMedallionLake, tmp_path: Path
) -> None:
    copy = full_medallion_lake.copy_to(tmp_path)
    lake = copy.lake

    sibling_dir = lake.staging_dir / "other_active_run"
    sibling_dir.mkdir(parents=True, exist_ok=True)
    sibling_marker = sibling_dir / "marker.txt"
    sibling_marker.write_text("sibling_payload", encoding="utf-8")

    spool = StreamSpool(lake)
    closed_hour_time = datetime(2026, 12, 4, 10, 15, 0, tzinfo=UTC)
    spool_observation(
        spool,
        "cyc_sibling",
        "bovada",
        "coupon",
        b'{"events":[]}',
        closed_hour_time,
        url="https://www.bovada.lv/services/sports/event/coupon/events/A/description/football/nfl",
        items=0,
        request_key="coupon",
    )

    def _assert_sibling_preserved() -> None:
        assert sibling_marker.read_text(encoding="utf-8") == "sibling_payload"
        assert [child.name for child in lake.staging_dir.iterdir()] == ["other_active_run"]

    assert compact_market_spool(lake, now_utc=datetime(2026, 12, 4, 12, 5, 0, tzinfo=UTC)).written_files
    _assert_sibling_preserved()

    run_update(load_catalog(copy.catalog_path), LocalFolderSource(copy.upstream_dir), lake)
    _assert_sibling_preserved()

    for builder in (build_silver_nfl_tables, build_feature_tables, build_projection_tables):
        assert builder(lake).published
        _assert_sibling_preserved()

    assert create_snapshot(lake, name="staging_isolation_snap").snapshot_id == "staging_isolation_snap"
    _assert_sibling_preserved()


def test_explicit_per_layer_code_hashing_isolation(tmp_path: Path) -> None:
    tmp_repo = tmp_path / "repo"
    shutil.copytree(REPO_ROOT / "nfl_lake", tmp_repo / "nfl_lake", ignore=shutil.ignore_patterns("__pycache__"))
    shutil.copytree(REPO_ROOT / "catalog", tmp_repo / "catalog")
    pkg = tmp_repo / "nfl_lake"

    base_silver = hash_silver_nfl_code(pkg)
    base_features = hash_features_code(pkg)
    base_projections = hash_projections_code(pkg)

    (pkg / "bronze" / "streams" / "new_probe_source.py").write_text('"""extra stream"""\n', encoding="utf-8")
    for non_layer_path in (
        pkg / "bronze" / "streams" / "runner.py",
        pkg / "bronze" / "batch" / "ingest.py",
        pkg / "cli.py",
        pkg / "platform" / "migrate.py",
        tmp_repo / "catalog" / "streams.yml",
    ):
        non_layer_path.write_text(non_layer_path.read_text(encoding="utf-8") + "\n", encoding="utf-8")

    assert hash_silver_nfl_code(pkg) == base_silver
    assert hash_features_code(pkg) == base_features
    assert hash_projections_code(pkg) == base_projections

    proj_builder = pkg / "gold" / "projections" / "builder.py"
    proj_builder.write_text(proj_builder.read_text(encoding="utf-8") + "\n# change projections\n", encoding="utf-8")
    after_proj_silver = hash_silver_nfl_code(pkg)
    after_proj_features = hash_features_code(pkg)
    after_proj_projections = hash_projections_code(pkg)
    assert after_proj_silver == base_silver
    assert after_proj_features == base_features
    assert after_proj_projections != base_projections

    feat_builder = pkg / "gold" / "features" / "builder.py"
    feat_builder.write_text(feat_builder.read_text(encoding="utf-8") + "\n# change features\n", encoding="utf-8")
    after_feat_silver = hash_silver_nfl_code(pkg)
    after_feat_features = hash_features_code(pkg)
    after_feat_projections = hash_projections_code(pkg)
    assert after_feat_silver == base_silver
    assert after_feat_features != after_proj_features
    assert after_feat_projections != after_proj_projections

    silver_core = pkg / "silver" / "nfl" / "core.py"
    silver_core.write_text(silver_core.read_text(encoding="utf-8") + "\n# change silver\n", encoding="utf-8")
    after_silver_silver = hash_silver_nfl_code(pkg)
    after_silver_features = hash_features_code(pkg)
    after_silver_projections = hash_projections_code(pkg)
    assert after_silver_silver != after_feat_silver
    assert after_silver_features != after_feat_features
    assert after_silver_projections != after_feat_projections

    dk_rules = tmp_repo / "catalog" / "draftkings.yml"
    dk_rules.write_text(dk_rules.read_text(encoding="utf-8") + "\n# rules tweak\n", encoding="utf-8")
    assert hash_silver_nfl_code(pkg) != after_silver_silver
    assert hash_features_code(pkg) == after_silver_features
    assert hash_projections_code(pkg) == after_silver_projections


def test_medallion_lean_snapshot_allowlist_pins_and_verify(
    full_medallion_lake: FullMedallionLake, tmp_path: Path, run_cli
) -> None:
    copy = full_medallion_lake.copy_to(tmp_path)
    lake = copy.lake

    (lake.manifest_dir / "core_state.json.bak").write_text("backup", encoding="utf-8")
    spool = StreamSpool(lake)
    t_compacted = datetime(2026, 12, 4, 9, 10, 0, tzinfo=UTC)
    t_open = datetime(2026, 12, 4, 11, 20, 0, tzinfo=UTC)
    b1_sha = spool_observation(
        spool,
        "cyc_1",
        "kalshi",
        "markets",
        b'{"events":[{"id":"1"}]}',
        t_compacted,
        url="https://api.elections.kalshi.com/trade-api/v2/markets",
        request_key="open",
    )
    spool.record_cycle(
        cycle_id="cyc_1",
        source_name="kalshi",
        job_name="snapshot",
        started_at_utc=t_compacted,
        finished_at_utc=t_compacted,
        cycle_status="ok",
        request_count=1,
        ok_count=1,
        not_modified_count=0,
        error_count=0,
        total_wire_bytes=24,
        completeness_status="complete",
    )
    compact_market_spool(lake, now_utc=datetime(2026, 12, 4, 11, 0, 0, tzinfo=UTC))
    spool_observation(
        spool,
        "cyc_2",
        "kalshi",
        "markets",
        b'{"events":[{"id":"2"}]}',
        t_open,
        url="https://api.elections.kalshi.com/trade-api/v2/markets",
        request_key="open",
        previous_sha256=b1_sha,
    )
    spool.record_cycle(
        cycle_id="cyc_2",
        source_name="kalshi",
        job_name="snapshot",
        started_at_utc=t_open,
        finished_at_utc=t_open,
        cycle_status="ok",
        request_count=1,
        ok_count=1,
        not_modified_count=0,
        error_count=0,
        total_wire_bytes=24,
        completeness_status="complete",
    )
    spool.upsert_job_watermark(
        source_name="kalshi",
        job_name="snapshot",
        last_run_at_utc=t_open,
        last_success_at_utc=t_open,
        last_completeness_status="complete",
    )

    record = create_snapshot(lake, name="lean_snap", note="medallion lean")
    assert record.snapshot_format == "medallion_lean"

    snap_dir = lake.snapshot_dir("lean_snap")
    assert not (snap_dir / "bronze").exists()
    assert (snap_dir / "silver" / "nfl").is_dir()
    assert (snap_dir / "gold" / "features").is_dir()
    assert (snap_dir / "gold" / "projections").is_dir()

    snap_manifest_names = {path.name for path in (snap_dir / "manifest").iterdir()}
    assert snap_manifest_names == {
        "ingest_manifest.json",
        "core_state.json",
        "quality_report.json",
        "features_state.json",
        "features_quality_report.json",
        "projections_state.json",
        "projections_quality_report.json",
    }
    assert "runs.jsonl" not in snap_manifest_names
    assert "listing_cache.json" not in snap_manifest_names
    assert "core_state.json.bak" not in snap_manifest_names

    expected_clean = {
        lake.relative_posix_path(path): compute_file_sha256(path) for path in sorted(lake.clean_dir.rglob("*.parquet"))
    }
    expected_set_aside = {
        lake.relative_posix_path(path): compute_file_sha256(path)
        for path in sorted(lake.set_aside_dir.rglob("*.parquet"))
    }
    assert record.bronze_clean_checksums == expected_clean
    assert expected_set_aside
    assert record.bronze_set_aside_checksums == expected_set_aside

    assert "kalshi" in record.bronze_market_watermarks
    kalshi_wm = record.bronze_market_watermarks["kalshi"]
    assert kalshi_wm["latest_observation_utc"] == "2026-12-04T11:20:00.000000Z"
    assert kalshi_wm["latest_cycle_utc"] == "2026-12-04T11:20:00.000000Z"
    assert kalshi_wm["compacted_hours"] == ["2026-12-04T09"]
    assert kalshi_wm["latest_compacted_hour"] == "2026-12-04T09"
    assert kalshi_wm["compacted_blob_files"] == 1
    assert kalshi_wm["known_blob_count"] == 2
    assert kalshi_wm["spooled_blob_count"] == 1

    assert verify_snapshot(lake, "lean_snap").valid
    assert run_cli(lake.root_dir, "snapshot", "verify", "lean_snap").exit_code == 0

    verify_snap_cli = run_cli(lake.root_dir, "verify", "--catalog", str(copy.catalog_path), "--snapshot", "lean_snap")
    assert verify_snap_cli.exit_code == 0, verify_snap_cli.stderr

    datasets_err_cli = run_cli(
        lake.root_dir,
        "verify",
        "--catalog",
        str(copy.catalog_path),
        "--snapshot",
        "lean_snap",
        "--datasets",
        "schedules",
    )
    assert datasets_err_cli.exit_code == 1
    assert "ERROR" in datasets_err_cli.stderr and "Traceback" not in datasets_err_cli.stderr

    query_cli = run_cli(
        lake.root_dir,
        "query",
        "SELECT count(*) AS n FROM gold.player_game_projections",
        "--snapshot",
        "lean_snap",
        "--format",
        "json",
    )
    assert query_cli.exit_code == 0, query_cli.stderr
    assert json.loads(query_cli.stdout)[0]["n"] > 0

    profile_cli = run_cli(
        lake.root_dir,
        "profile",
        "gold.player_game_projections",
        "projected_draftkings_offense_points",
        "--snapshot",
        "lean_snap",
        "--format",
        "json",
    )
    assert profile_cli.exit_code == 0, profile_cli.stderr
    assert json.loads(profile_cli.stdout)["table"] == "gold.player_game_projections"

    snap_manifest_path = snap_dir / "snapshot.json"
    tampered = json.loads(snap_manifest_path.read_text(encoding="utf-8"))
    tampered["bronze_clean_checksums"]["bronze/nflverse/clean/schedules/games.parquet"] = "f" * 64
    snap_manifest_path.write_text(json.dumps(tampered, indent=1, sort_keys=True), encoding="utf-8")
    tampered_verify_cli = run_cli(
        lake.root_dir, "verify", "--catalog", str(copy.catalog_path), "--snapshot", "lean_snap"
    )
    assert tampered_verify_cli.exit_code == 1
    assert "ERROR" in tampered_verify_cli.stderr and "Traceback" not in tampered_verify_cli.stderr


def test_migrate_handles_null_raw_path_bak_files_and_snapshot_without_projections(
    full_medallion_lake: FullMedallionLake, tmp_path: Path, run_cli
) -> None:
    copy = full_medallion_lake.copy_to(tmp_path)
    lake = copy.lake
    _convert_medallion_copy_to_legacy(lake, include_legacy_snapshot=True)

    (lake.manifest_dir / "ingest_manifest.json.bak").write_text("legacy backup", encoding="utf-8")
    ingest_data = json.loads((lake.manifest_dir / "ingest_manifest.json").read_text(encoding="utf-8"))
    first_key = min(ingest_data)
    ingest_data[first_key]["raw_path"] = None
    write_json(lake.manifest_dir / "ingest_manifest.json", ingest_data)

    snap_dir = lake.snapshots_dir / "baseline_legacy"
    shutil.rmtree(snap_dir / "projections")
    (snap_dir / "manifest" / "projections_state.json").unlink()
    (snap_dir / "manifest" / "projections_quality_report.json").unlink()
    snap_entries = _legacy_snapshot_entries(snap_dir)
    snap_payload = json.loads((snap_dir / "snapshot.json").read_text(encoding="utf-8"))
    for key in ("projections_run_id", "projections_built_at", "projections_code_sha256"):
        snap_payload.pop(key, None)
    snap_payload.update(
        files=snap_entries, file_count=len(snap_entries), total_bytes=sum(e["size_bytes"] for e in snap_entries)
    )
    write_json(snap_dir / "snapshot.json", snap_payload)

    assert run_cli(lake.root_dir, "migrate", "--dry-run").exit_code == 0
    assert run_cli(lake.root_dir, "migrate").exit_code == 0
    assert (lake.manifest_dir / "ingest_manifest.json.bak").read_text(encoding="utf-8") == "legacy backup"

    migrated_ingest = lake.load_ingest_manifest()
    assert migrated_ingest[first_key]["raw_path"] is None
    assert any(
        isinstance(entry["raw_path"], str) and entry["raw_path"].startswith("bronze/nflverse/raw/")
        for entry in migrated_ingest.values()
    )

    assert run_cli(lake.root_dir, "status", "--catalog", str(copy.catalog_path)).exit_code == 0
    assert run_cli(lake.root_dir, "verify", "--catalog", str(copy.catalog_path)).exit_code == 0
    assert run_cli(lake.root_dir, "snapshot", "list").exit_code == 0
    assert run_cli(lake.root_dir, "snapshot", "verify", "baseline_legacy").exit_code == 0
    assert (
        run_cli(lake.root_dir, "verify", "--catalog", str(copy.catalog_path), "--snapshot", "baseline_legacy").exit_code
        == 0
    )
    query_res = run_cli(lake.root_dir, "query", "SELECT count(*) FROM silver.game", "--format", "json")
    assert query_res.exit_code == 0
    assert json.loads(query_res.stdout)[0]["count_star()"] > 0


def test_collector_lock_paths_allow_snapshot_while_blocking_migrate(
    full_medallion_lake: FullMedallionLake, tmp_path: Path
) -> None:
    lake = LakeStore(tmp_path / "paths_lake")
    assert lake.logs_dir == lake.root_dir / "_logs"
    assert lake.collector_heartbeat_path == lake.root_dir / "_logs" / "collector_heartbeat.json"

    with lake.acquire_lock("collector"):
        assert lake.is_lock_held("collector")
        assert "collector" in lake.list_active_lock_resources()
        with pytest.raises(LakeLocked), lake.acquire_lock("collector"):
            pass
    assert not lake.is_lock_held("collector")

    snap_copy = full_medallion_lake.copy_to(tmp_path / "snap_with_collector")
    with snap_copy.lake.acquire_lock("collector"):
        snap_record = create_snapshot(snap_copy.lake, name="during_collector")
        assert snap_record.snapshot_id == "during_collector"
        assert verify_snapshot(snap_copy.lake, "during_collector").valid

    migrate_copy = full_medallion_lake.copy_to(tmp_path / "migrate_with_collector")
    _convert_medallion_copy_to_legacy(migrate_copy.lake, include_legacy_snapshot=False)
    with migrate_copy.lake.acquire_lock("collector"), pytest.raises(LakeLocked):
        migrate(migrate_copy.lake)


def test_migrate_storage_converts_lineups_bundles_json_cleans_players_and_stale_files(
    full_medallion_lake: FullMedallionLake, tmp_path: Path
) -> None:
    copy = full_medallion_lake.copy_to(tmp_path)
    lake = copy.lake
    stat_dir = lake.bronze_dir / "stat_api"
    lu_dir = stat_dir / "dfs" / "contest_lineups_dk" / "season=2026"
    lu_dir.mkdir(parents=True, exist_ok=True)

    c_hdr = (
        "operator,operator_slate_id,slate_id,slate_name,contest_id,contest_name,slate_date,game_type,"
        "entry_fee,prize_pool,rank,username,points,payout,QB,RB1,RB2,WR1,WR2,WR3,TE,FLEX,DST,entry_id"
    )
    c_mid = ",".join(
        f'"Player {i} (id: {8000 + i}, salary: {5000 + i * 100}, fpts: 12.0, own: 10%)"' for i in (2, 5, 3, 6, 9, 12, 8)
    )
    c1 = f'DraftKings,151307,9001,Sun Main,199990001,Double Up,2026-09-13,classic,20.00,400.00,1,alice,140.5,40.00,"Player 1 (id: 8001, salary: 5100, fpts: 22.0, own: 50%)",{c_mid},"Bills (id: 8099, salary: 3200, fpts: 10.0, own: 10%)",1'
    c2 = f'DraftKings,151307,9001,Sun Main,199990001,Double Up,2026-09-13,classic,20.00,400.00,2,bob,120.0,0.00,"Player 4 (id: 8004, salary: 5400, fpts: 10.0, own: 10%)",{c_mid},"Bills (id: 8099, salary: 3200, fpts: 10.0, own: 10%)",2'
    (lu_dir / "contest_20001.csv.zst").write_bytes(zstd.compress(f"{c_hdr}\n{c1}\n{c2}\n".encode()))

    s_hdr = (
        "operator,operator_slate_id,slate_id,slate_name,contest_id,contest_name,slate_date,game_type,"
        "entry_fee,prize_pool,rank,username,points,payout,CPT,FLEX1,FLEX2,FLEX3,FLEX4,FLEX5,entry_id"
    )
    s_row = (
        "DraftKings,151308,9002,Showdown,199990002,Showdown,2026-09-13,showdown,5.00,10.00,1,charlie,99.5,10.00,"
        '"Player 7 (id: 8101, salary: 15000, fpts: 30.0, own: 100%)","Player 8 (id: 8008, salary: 5800, fpts: 15.0, own: 50%)",'
        '"Player 9 (id: 8009, salary: 5900, fpts: 15.0, own: 50%)","Player 10 (id: 8010, salary: 6000, fpts: 15.0, own: 50%)",'
        '"Player 11 (id: 8011, salary: 6100, fpts: 15.0, own: 50%)","Player 12 (id: 8012, salary: 6200, fpts: 15.0, own: 50%)",10'
    )
    (lu_dir / "contest_20002.csv.zst").write_bytes(zstd.compress(f"{s_hdr}\n{s_row}\n".encode()))
    (lu_dir / "contest_20003.csv.zst").write_bytes(zstd.compress(f"{c_hdr}\n".encode()))

    standings_dir = stat_dir / "dfs" / "contest_standings_dk" / "season=2021"
    standings_dir.mkdir(parents=True, exist_ok=True)
    (standings_dir / "contest_100_meta.json").write_text('{"contest":{"contest_id":100}}', encoding="utf-8")
    proj_dir = stat_dir / "dfs" / "projections_dk_2026"
    proj_dir.mkdir(parents=True, exist_ok=True)
    proj_zst = proj_dir / "slate_9001.json.zst"
    proj_zst.write_bytes(zstd.compress(b'{"projection_status":"available"}'))

    raw_players_file = lake.raw_dir / "players" / "players" / "20261201T000000Z_deadbeef1234.parquet"
    raw_players_file.parent.mkdir(parents=True, exist_ok=True)
    raw_players_file.write_bytes(b"raw_players_stub")
    manifest = lake.load_ingest_manifest()
    manifest["players/players.parquet"]["raw_path"] = lake.relative_posix_path(raw_players_file)
    lake.save_ingest_manifest(manifest)

    for cache_dir, filename in (
        ("gold_features", "dfs_game_line.sha256"),
        ("gold_projections", "dfs_pregame_roster.sha256"),
    ):
        p = lake.cache_dir / cache_dir / filename
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("0" * 64, encoding="utf-8")
    (lake.manifest_dir / "ingest_manifest.json.bak").write_text("bak", encoding="utf-8")
    (lake.snapshots_dir / "baseline_2026_wk12").mkdir(parents=True, exist_ok=True)
    (lake.snapshots_dir / "baseline_2026_wk12" / "snapshot.json").write_text("{}", encoding="utf-8")

    with lake.acquire_lock("silver_dfs"), pytest.raises(LakeLocked):
        migrate_storage(lake)
    lake.silver_dfs_backup_dir.mkdir(parents=True, exist_ok=True)
    with pytest.raises(ValueError):
        migrate_storage(lake)
    lake.silver_dfs_backup_dir.rmdir()

    before_checksums = relative_checksums_under(lake.root_dir)
    dry = migrate_storage(lake, include_open_day=True, dry_run=True)
    assert dry.dry_run and dry.include_open_day
    assert dry.removed_lineup_csv_files == 3
    assert dry.converted_lineup_files == (
        "bronze/stat_api/dfs/contest_lineups_dk/season=2026_classic.parquet",
        "bronze/stat_api/dfs/contest_lineups_dk/season=2026_showdown.parquet",
    )
    assert dry.removed_stat_api_json_files == 1
    assert dry.removed_raw_player_files == 1
    assert dry.removed_snapshots == ("baseline_2026_wk12",)
    assert relative_checksums_under(lake.root_dir) == before_checksums

    res = migrate_storage(lake, include_open_day=True)
    assert not res.dry_run and res.removed_lineup_csv_files == 3
    assert not lu_dir.exists()
    assert not (stat_dir / "dfs" / "contest_standings_dk" / "season=2021" / "contest_100_meta.json").exists()
    assert proj_zst.is_file()
    assert not (lake.raw_dir / "players").exists()
    assert (lake.raw_dir / "schedules").is_dir()
    assert lake.load_ingest_manifest()["players/players.parquet"]["raw_path"] is None
    assert not (lake.cache_dir / "gold_features").exists()
    assert not (lake.cache_dir / "gold_projections").exists()
    assert not (lake.manifest_dir / "ingest_manifest.json.bak").exists()
    assert not (lake.snapshots_dir / "baseline_2026_wk12").exists()

    classic_pq = stat_dir / "dfs" / "contest_lineups_dk" / "season=2026_classic.parquet"
    showdown_pq = stat_dir / "dfs" / "contest_lineups_dk" / "season=2026_showdown.parquet"
    classic_df = pl.read_parquet(classic_pq)
    showdown_df = pl.read_parquet(showdown_pq)
    assert classic_df.schema == {
        "contest_id": pl.String,
        "slate_id": pl.String,
        "points": pl.Float64,
        "payout": pl.Float64,
        "rank": pl.Int32,
        "username": pl.String,
        "QB": pl.Int32,
        "RB1": pl.Int32,
        "RB2": pl.Int32,
        "WR1": pl.Int32,
        "WR2": pl.Int32,
        "WR3": pl.Int32,
        "TE": pl.Int32,
        "FLEX": pl.Int32,
        "DST": pl.Int32,
    }
    assert classic_df["contest_id"].to_list() == ["20001", "20001"]
    assert classic_df["QB"].to_list() == [8001, 8004]
    assert showdown_df.schema == {
        "contest_id": pl.String,
        "slate_id": pl.String,
        "points": pl.Float64,
        "payout": pl.Float64,
        "rank": pl.Int32,
        "username": pl.String,
        "CPT": pl.Int32,
        "FLEX1": pl.Int32,
        "FLEX2": pl.Int32,
        "FLEX3": pl.Int32,
        "FLEX4": pl.Int32,
        "FLEX5": pl.Int32,
    }
    assert showdown_df["contest_id"].to_list() == ["20002"] and showdown_df["CPT"].to_list() == [8101]

    bundle = stat_dir / "dfs" / "contest_standings_dk" / "contest_meta.tar.zst"
    assert bundle.is_file()
    with zstd.open(bundle, "rb") as zf, tarfile.open(fileobj=zf, mode="r:") as tf:
        assert tf.getnames() == ["season=2021/contest_100_meta.json"]

    rerun = migrate_storage(lake, include_open_day=True)
    assert rerun == StorageMigrationSummary(
        root_dir=str(lake.root_dir),
        dry_run=False,
        include_open_day=True,
        converted_lineup_files=(),
        removed_lineup_csv_files=0,
        bundled_stat_api_json_dirs=(),
        removed_stat_api_json_files=0,
        removed_raw_player_files=0,
        removed_stale_files=(),
        removed_snapshots=(),
        market_migration=rerun.market_migration,
    )

    assert load_catalog(REPO_CATALOG).get_dataset("players").raw_history == "none"
    assert verify_lake(load_catalog(copy.catalog_path), lake, dataset_names=["players"], deep=True)[1] == []
