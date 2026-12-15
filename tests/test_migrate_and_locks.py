"""Acceptance and regression tests for per-resource locks, staging isolation,
explicit per-layer code hashing, and leaner consumer snapshots.
"""

from __future__ import annotations

import json
import os
import shutil
import socket
from contextlib import ExitStack
from datetime import UTC, datetime
from pathlib import Path

import pytest
from conftest import (
    REPO_ROOT,
    LeagueBuild,
    build_upstream_mirror,
    spool_observation,
    write_json,
)

from nfl_lake.bronze.batch.catalog import load_catalog
from nfl_lake.bronze.batch.ingest import run_update
from nfl_lake.bronze.batch.source import LocalFolderSource
from nfl_lake.bronze.streams.compact import compact_market_spool
from nfl_lake.bronze.streams.spool import StreamSpool
from nfl_lake.gold.features.builder import build_feature_tables
from nfl_lake.gold.projections.builder import build_projection_tables
from nfl_lake.platform.store import (
    LakeLocked,
    LakeStore,
    compute_file_sha256,
    create_snapshot,
    hash_features_code,
    hash_projections_code,
    hash_silver_nfl_code,
    verify_snapshot,
)
from nfl_lake.silver.nfl.core import build_silver_nfl_tables


def _build_two_game_medallion_lake(root: Path) -> tuple[LakeStore, Path, Path]:
    root.mkdir(parents=True, exist_ok=True)
    upstream_dir, catalog_path = root / "upstream", root / "datasets.yml"
    build_upstream_mirror(upstream_dir, catalog_path)
    lake = LakeStore(root / "lake")
    run_update(load_catalog(catalog_path), LocalFolderSource(upstream_dir), lake)
    assert build_silver_nfl_tables(lake).published
    return lake, upstream_dir, catalog_path


def test_per_resource_locks_independence_blocking_stale_cleanup_and_unlock_cli(tmp_path: Path, run_cli) -> None:
    lake = LakeStore(tmp_path / "lake")
    resources = (
        "nflverse",
        "bovada",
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
    lake.lock_path("polymarket").write_text(json.dumps(stale_payload), encoding="utf-8")
    with lake.acquire_lock("polymarket") as lock_note:
        assert lock_note is not None
        assert "polymarket" in lock_note

    for resource in ("bovada", "polymarket", "silver_nfl"):
        lake.lock_path(resource).write_text(json.dumps({"pid": os.getpid(), "resource": resource}), encoding="utf-8")
        lake.lock_takeover_path(resource).write_text("", encoding="utf-8")

    res_one = run_cli(lake.root_dir, "unlock", "--resource", "bovada")
    assert res_one.exit_code == 0, res_one.stderr
    assert not lake.lock_path("bovada").exists()
    assert not lake.lock_takeover_path("bovada").exists()
    assert lake.lock_path("polymarket").is_file()
    assert lake.lock_path("silver_nfl").is_file()

    res_all = run_cli(lake.root_dir, "unlock", "--all")
    assert res_all.exit_code == 0, res_all.stderr
    assert not lake.lock_path("polymarket").exists()
    assert not lake.lock_path("silver_nfl").exists()

    lake.lock_path("compact").write_text("{}", encoding="utf-8")
    res_bare = run_cli(lake.root_dir, "unlock")
    assert res_bare.exit_code == 0, res_bare.stderr
    assert not lake.lock_path("compact").exists()


@pytest.mark.slow
def test_create_snapshot_refuses_active_locks_and_backups_without_mutating_backups(tmp_path: Path, run_cli) -> None:
    lake, _, _ = _build_two_game_medallion_lake(tmp_path)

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
@pytest.mark.slow
def test_builds_compaction_and_snapshot_preserve_sibling_staging_directories(
    league_build: LeagueBuild, tmp_path: Path
) -> None:
    copy = league_build.copy_to(tmp_path)
    lake = copy.lake
    assert build_projection_tables(lake).published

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
        pkg / "platform" / "vocabulary.py",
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


@pytest.mark.slow
def test_medallion_lean_snapshot_allowlist_pins_and_verify(league_build: LeagueBuild, tmp_path: Path, run_cli) -> None:
    copy = league_build.copy_to(tmp_path)
    lake = copy.lake
    assert build_projection_tables(lake).published
    write_json(lake.manifest_dir / "listing_cache.json", {"example/repo": {"etag": '"v1"'}})

    (lake.manifest_dir / "core_state.json.bak").write_text("backup", encoding="utf-8")
    spool = StreamSpool(lake)
    t_compacted = datetime(2026, 12, 4, 9, 10, 0, tzinfo=UTC)
    t_open = datetime(2026, 12, 4, 11, 20, 0, tzinfo=UTC)
    b1_sha = spool_observation(
        spool,
        "cyc_1",
        "bovada",
        "coupon",
        b'{"events":[{"id":"1"}]}',
        t_compacted,
        url="https://www.bovada.lv/services/sports/event/coupon/events/A/description/football/nfl",
        request_key="open",
    )
    spool.record_cycle(
        cycle_id="cyc_1",
        source_name="bovada",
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
        "bovada",
        "coupon",
        b'{"events":[{"id":"2"}]}',
        t_open,
        url="https://www.bovada.lv/services/sports/event/coupon/events/A/description/football/nfl",
        request_key="open",
        previous_sha256=b1_sha,
    )
    spool.record_cycle(
        cycle_id="cyc_2",
        source_name="bovada",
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
        source_name="bovada",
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
    assert record.bronze_set_aside_checksums == expected_set_aside

    assert "bovada" in record.bronze_market_watermarks
    bovada_wm = record.bronze_market_watermarks["bovada"]
    assert bovada_wm["latest_observation_utc"] == "2026-12-04T11:20:00.000000Z"
    assert bovada_wm["latest_cycle_utc"] == "2026-12-04T11:20:00.000000Z"
    assert bovada_wm["compacted_hours"] == ["2026-12-04T09"]
    assert bovada_wm["latest_compacted_hour"] == "2026-12-04T09"
    assert bovada_wm["compacted_blob_files"] == 1
    assert bovada_wm["known_blob_count"] == 2
    assert bovada_wm["spooled_blob_count"] == 1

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

    snap_manifest_path = snap_dir / "snapshot.json"
    tampered = json.loads(snap_manifest_path.read_text(encoding="utf-8"))
    tampered["bronze_clean_checksums"]["bronze/nflverse/clean/schedules/games.parquet"] = "f" * 64
    snap_manifest_path.write_text(json.dumps(tampered, indent=1, sort_keys=True), encoding="utf-8")
    tampered_verify_cli = run_cli(
        lake.root_dir, "verify", "--catalog", str(copy.catalog_path), "--snapshot", "lean_snap"
    )
    assert tampered_verify_cli.exit_code == 1
    assert "ERROR" in tampered_verify_cli.stderr and "Traceback" not in tampered_verify_cli.stderr


@pytest.mark.slow
def test_collector_lock_paths_allow_snapshot(tmp_path: Path) -> None:
    lake = LakeStore(tmp_path / "paths_lake")
    assert lake.logs_dir == lake.root_dir / "_logs"
    assert lake.collector_heartbeat_path == lake.root_dir / "_logs" / "collector_heartbeat.json"

    with lake.acquire_lock("collector"):
        assert lake.is_lock_held("collector")
        assert "collector" in lake.list_active_lock_resources()
        with pytest.raises(LakeLocked), lake.acquire_lock("collector"):
            pass
    assert not lake.is_lock_held("collector")

    snap_lake, _, _ = _build_two_game_medallion_lake(tmp_path / "snap_with_collector")
    with snap_lake.acquire_lock("collector"):
        snap_record = create_snapshot(snap_lake, name="during_collector")
        assert snap_record.snapshot_id == "during_collector"
        assert verify_snapshot(snap_lake, "during_collector").valid


@pytest.mark.slow
def test_snapshot_holds_all_resource_locks_and_layer_rejects_extra_parquet_files(tmp_path: Path) -> None:
    lake, _, _ = _build_two_game_medallion_lake(tmp_path / "snap_locks")

    with lake.acquire_lock("intake"), pytest.raises(LakeLocked):
        create_snapshot(lake, name="blocked_by_intake")

    observed_during_copy: list[set[str]] = []

    def _recording_link(src: Path, dst: Path) -> None:
        observed_during_copy.append(set(lake.list_active_lock_resources()))
        os.link(src, dst)

    record = create_snapshot(lake, name="holds_all", link_file=_recording_link)
    assert record.snapshot_id == "holds_all"
    assert observed_during_copy
    expected_locks = {
        "snapshot",
        "nflverse",
        "intake",
        "silver_nfl",
        "silver_markets",
        "silver_dfs",
        "gold_features",
        "gold_projections",
        "gold_market_signals",
    }
    assert expected_locks <= observed_during_copy[0]
    assert lake.list_active_lock_resources() == []

    extra_play = lake.core_dir / "play" / "play_extra.parquet"
    shutil.copy2(lake.core_dir / "play" / "play_2025.parquet", extra_play)
    rebuild = build_silver_nfl_tables(lake)
    assert rebuild.published
    assert not extra_play.exists()
