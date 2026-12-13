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
from nfl_lake.gold.features.builder import build_feature_tables
from nfl_lake.gold.projections.builder import build_projection_tables
from nfl_lake.platform.migrate import StorageMigrationSummary, migrate_storage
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


@dataclass(frozen=True)
class FullMedallionLake:
    lake: LakeStore
    upstream_dir: Path
    catalog_path: Path

    def copy_to(self, dest_dir: Path) -> FullMedallionLake:
        shutil.copytree(self.upstream_dir, dest_dir / "upstream")
        shutil.copytree(self.lake.root_dir, dest_dir / "lake")
        return FullMedallionLake(LakeStore(dest_dir / "lake"), dest_dir / "upstream", self.catalog_path)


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

    res_all = run_cli(lake.root_dir, "unlock", "--all")
    assert res_all.exit_code == 0, res_all.stderr
    assert not lake.lock_path("kalshi").exists()
    assert not lake.lock_path("silver_nfl").exists()

    lake.lock_path("compact").write_text("{}", encoding="utf-8")
    res_bare = run_cli(lake.root_dir, "unlock")
    assert res_bare.exit_code == 0, res_bare.stderr
    assert not lake.lock_path("compact").exists()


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


def test_collector_lock_paths_allow_snapshot_while_blocking_migrate_storage(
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
    with migrate_copy.lake.acquire_lock("collector"), pytest.raises(LakeLocked):
        migrate_storage(migrate_copy.lake)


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
