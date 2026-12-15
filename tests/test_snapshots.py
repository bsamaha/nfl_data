"""Versioned consumer snapshots: creation, isolation across updates, verification, and error handling."""

from __future__ import annotations

import json
import os
import re
import shutil
import stat
from collections.abc import Iterator
from pathlib import Path

import polars as pl
import pytest
import yaml
from conftest import (
    GAME_1,
    GAME_2,
    IngestedLake,
    build_upstream_mirror,
    relative_checksums_under,
    shared_fixture_dir,
)

from nfl_lake.bronze.batch.catalog import load_catalog
from nfl_lake.bronze.batch.ingest import run_update
from nfl_lake.bronze.batch.source import LocalFolderSource
from nfl_lake.platform.query import connect_lake, run_read_only_query
from nfl_lake.platform.store import (
    CoreTableRecord,
    DfsSilverState,
    FeaturesState,
    LakeLocked,
    LakeStore,
    ProjectionsState,
    SnapshotRecord,
    compute_file_sha256,
    create_snapshot,
    list_snapshots,
    sha256_cache_path,
    snapshot_store,
    validate_snapshot_id,
    verify_snapshot,
)
from nfl_lake.silver.nfl.core import build_silver_nfl_tables


def mutate_upstream_mirror(upstream_dir: Path) -> None:
    sched_path = upstream_dir / "schedules" / "games.parquet"
    pl.read_parquet(sched_path).with_columns(pl.lit("Mutated Stadium").alias("stadium")).write_parquet(sched_path)

    pbp_path = upstream_dir / "pbp" / "play_by_play_2025.parquet"
    pl.read_parquet(pbp_path).with_columns(pl.lit(1.5).alias("epa")).write_parquet(pbp_path)

    spw_path = upstream_dir / "stats_player" / "stats_player_week_2025.parquet"
    spw_existing = pl.read_parquet(spw_path)
    extra_sa = spw_existing.head(1).with_columns(
        pl.lit(None, dtype=pl.String).alias("player_id"),
        pl.lit(GAME_2).alias("game_id"),
        pl.lit(0, dtype=pl.Int64).alias("def_safeties"),
    )
    pl.concat([spw_existing.with_columns(pl.lit(0, dtype=pl.Int64).alias("def_safeties")), extra_sa]).write_parquet(
        spw_path
    )


@pytest.fixture(scope="module")
def mirror_build(tmp_path_factory: pytest.TempPathFactory) -> Iterator[IngestedLake]:
    def _build(root: Path) -> dict[str, object]:
        build = IngestedLake(LakeStore(root / "lake"), root / "upstream", root / "datasets.yml")
        build_upstream_mirror(build.upstream_dir, build.catalog_path)
        cat_data = yaml.safe_load(build.catalog_path.read_text(encoding="utf-8"))
        cat_data["datasets"]["stats_player_week"]["max_set_aside_share"] = 0.25
        build.catalog_path.write_text(yaml.safe_dump(cat_data), encoding="utf-8")
        spw_path = build.upstream_dir / "stats_player" / "stats_player_week_2025.parquet"
        spw_existing = pl.read_parquet(spw_path)
        seed_sa = spw_existing.head(1).with_columns(
            pl.lit(None, dtype=pl.String).alias("player_id"),
            pl.lit(0, dtype=pl.Int64).alias("def_safeties"),
        )
        pl.concat([spw_existing.with_columns(pl.lit(0, dtype=pl.Int64).alias("def_safeties")), seed_sa]).write_parquet(
            spw_path
        )
        run_update(load_catalog(build.catalog_path), LocalFolderSource(build.upstream_dir), build.lake)
        assert build_silver_nfl_tables(build.lake).published
        return {"checksums": relative_checksums_under(root)}

    root, metadata = shared_fixture_dir(tmp_path_factory, "mirror_build", _build)
    yield IngestedLake(LakeStore(root / "lake"), root / "upstream", root / "datasets.yml")
    assert relative_checksums_under(root) == metadata["checksums"], "a test wrote to mirror_build"


@pytest.fixture
def mirrored_lake(tmp_path: Path, mirror_build: IngestedLake) -> IngestedLake:
    return mirror_build.copy_to(tmp_path)


def _assert_cli_fails(run_cli, lake_root: Path, *args: str) -> None:
    code, _, err = run_cli(lake_root, *args)
    assert code == 1 and "ERROR" in err and "Traceback" not in err


@pytest.mark.slow
def test_snapshot_two_cycle_isolation_across_update_and_build_core(mirrored_lake: IngestedLake, run_cli):
    lake_root = mirrored_lake.lake.root_dir
    upstream_dir, catalog_path = mirrored_lake.upstream_dir, mirrored_lake.catalog_path

    code, out, err = run_cli(lake_root, "snapshot", "list")
    assert code == 0 and err == "" and out.strip() == "no snapshots"

    code, out, err = run_cli(lake_root, "snapshot", "create", "--name", "baseline", "--note", "pre-mutation baseline")
    assert code == 0 and err == "" and "baseline" in out
    code, auto_out, err = run_cli(lake_root, "snapshot", "create")
    assert code == 0 and err == "" and auto_out.strip()

    lake = LakeStore(lake_root)
    snapshots = lake.list_snapshots().records
    assert len(snapshots) == 2
    baseline = next(item for item in snapshots if item.snapshot_id == "baseline")
    assert baseline.snapshot_format == "medallion_lean"
    assert baseline.note == "pre-mutation baseline" and baseline.core_run_id is not None
    assert baseline.file_count == len(baseline.files)
    assert baseline.bronze_clean_checksums and baseline.bronze_set_aside_checksums
    assert not (lake_root / "snapshots" / "baseline" / "bronze").exists()
    assert not (lake_root / "snapshots" / "baseline" / "raw").exists()
    for path in lake.snapshot_dir("baseline").rglob("*"):
        if path.is_file():
            assert path.stat().st_mode & stat.S_IWRITE

    queries = (
        ("json", "SELECT game_id, stadium FROM silver.game ORDER BY game_id"),
        ("csv", "SELECT game_id, play_id, epa FROM silver.play ORDER BY game_id, play_id"),
    )
    baseline_outputs = [
        run_cli(lake_root, "query", sql, "--snapshot", "baseline", "--format", fmt)[1] for fmt, sql in queries
    ]

    agg_sql = "SELECT g.stadium, count(*) AS plays, avg(p.epa) AS avg_epa FROM silver.game AS g JOIN silver.play AS p USING (game_id) GROUP BY g.stadium ORDER BY g.stadium"
    with connect_lake(lake_root, snapshot="baseline") as conn:
        baseline_direct = run_read_only_query(conn, agg_sql)

    mutate_upstream_mirror(upstream_dir)
    assert run_cli(lake_root, "bronze", "ingest", "--catalog", str(catalog_path), source_dir=upstream_dir)[0] == 0
    assert run_cli(lake_root, "silver", "build", "nfl")[0] == 0

    live_outputs = [run_cli(lake_root, "query", sql, "--format", fmt)[1] for fmt, sql in queries]
    assert live_outputs != baseline_outputs and json.loads(live_outputs[0])[0]["stadium"] == "Mutated Stadium"
    code, sa_out, sa_err = run_cli(
        lake_root,
        "query",
        "SELECT count(*) AS sa_count FROM bronze_nflverse_set_aside.stats_player_week",
        "--format",
        "json",
    )
    assert code == 0 and sa_err == "" and json.loads(sa_out) == [{"sa_count": 2}]

    for index, (fmt, sql) in enumerate(queries):
        code, q_out, q_err = run_cli(lake_root, "query", sql, "--snapshot", "baseline", "--format", fmt)
        assert code == 0 and q_err == "" and q_out == baseline_outputs[index]

    with connect_lake(lake_root, snapshot="baseline") as conn:
        assert run_read_only_query(conn, agg_sql) == baseline_direct

    assert "baseline" in run_cli(lake_root, "snapshot", "list")[1]
    assert "baseline" in run_cli(lake_root, "snapshot", "verify", "baseline")[1]
    for verify_args in (
        ("verify", "--catalog", str(catalog_path), "--snapshot", "baseline"),
        ("verify", "--catalog", str(catalog_path), "--snapshot", "baseline", "--deep"),
    ):
        assert run_cli(lake_root, *verify_args)[0] == 0
    _assert_cli_fails(
        run_cli,
        lake_root,
        "verify",
        "--catalog",
        str(catalog_path),
        "--snapshot",
        "baseline",
        "--datasets",
        "schedules",
    )


@pytest.mark.slow
def test_snapshot_tamper_detection_catches_mutations_deletions_extra_files_and_bad_manifests(
    mirrored_lake: IngestedLake, run_cli
):
    lake_root, catalog_path = mirrored_lake.lake.root_dir, mirrored_lake.catalog_path
    assert run_cli(lake_root, "snapshot", "create", "--name", "target")[0] == 0
    lake = LakeStore(lake_root)
    snap_dir = lake.snapshot_dir("target")
    assert lake.verify_snapshot("target").valid

    for target_file in (
        snap_dir / "silver" / "nfl" / "game.parquet",
        snap_dir / "manifest" / "core_state.json",
        snap_dir / "manifest" / "ingest_manifest.json",
    ):
        original_bytes = target_file.read_bytes()
        try:
            target_file.write_bytes(original_bytes[:-1] + bytes([original_bytes[-1] ^ 0xFF]))
            verification = verify_snapshot(lake, "target")
            assert not verification.valid and verification.errors
            _assert_cli_fails(run_cli, lake_root, "snapshot", "verify", "target")
            _assert_cli_fails(run_cli, lake_root, "verify", "--catalog", str(catalog_path), "--snapshot", "target")
        finally:
            target_file.write_bytes(original_bytes)

    deleted_target = snap_dir / "silver" / "nfl" / "player.parquet"
    deleted_bytes = deleted_target.read_bytes()
    deleted_target.unlink()
    try:
        assert not verify_snapshot(lake, "target").valid
        _assert_cli_fails(run_cli, lake_root, "snapshot", "verify", "target")
    finally:
        deleted_target.write_bytes(deleted_bytes)

    extra_file = snap_dir / "silver" / "nfl" / "rogue.parquet"
    extra_file.write_bytes(b"rogue")
    try:
        assert not verify_snapshot(lake, "target").valid
        _assert_cli_fails(run_cli, lake_root, "verify", "--catalog", str(catalog_path), "--snapshot", "target")
    finally:
        extra_file.unlink()

    manifest_path = snap_dir / "snapshot.json"
    original_manifest = manifest_path.read_text(encoding="utf-8")
    try:
        manifest_path.write_text("{corrupt json", encoding="utf-8")
        assert not verify_snapshot(lake, "target").valid
        assert list(list_snapshots(lake).unreadable) == ["target"]
        with pytest.raises(ValueError):
            snapshot_store(lake, "target")
        for cmd in (
            ("snapshot", "verify", "target"),
            ("verify", "--catalog", str(catalog_path), "--snapshot", "target"),
            ("query", "SELECT 1", "--snapshot", "target"),
            ("snapshot", "list"),
        ):
            _assert_cli_fails(run_cli, lake_root, *cmd)

        for field, value in (("file_count", 999), ("snapshot_id", "other")):
            parsed = json.loads(original_manifest)
            parsed[field] = value
            manifest_path.write_text(json.dumps(parsed), encoding="utf-8")
            assert not verify_snapshot(lake, "target").valid
        with pytest.raises(ValueError):
            snapshot_store(lake, "target")

        parsed = json.loads(original_manifest)
        parsed["files"][0]["relative_path"] = "../escape.parquet"
        manifest_path.write_text(json.dumps(parsed), encoding="utf-8")
        assert not verify_snapshot(lake, "target").valid

        base = json.loads(original_manifest)
        entries_by_rel = {entry["relative_path"]: entry for entry in base["files"]}
        manifest_rel = "manifest/ingest_manifest.json"
        prefix, leaf = manifest_rel.split("/", 1)
        for alias_path, base_rel in (
            (f"{prefix}/./{leaf}", manifest_rel),
            (f"{prefix}//{leaf}", manifest_rel),
            (f"{manifest_rel}/", manifest_rel),
            ("SILVER/nfl/game.parquet", "silver/nfl/game.parquet"),
        ):
            ref = entries_by_rel[base_rel]
            mutated = json.loads(original_manifest)
            mutated["files"].append(
                {"relative_path": alias_path, "size_bytes": ref["size_bytes"], "sha256": ref["sha256"]}
            )
            mutated["file_count"] = len(mutated["files"])
            mutated["total_bytes"] = sum(item["size_bytes"] for item in mutated["files"])
            manifest_path.write_text(json.dumps(mutated), encoding="utf-8")
            assert not verify_snapshot(lake, "target").valid
            _assert_cli_fails(run_cli, lake_root, "snapshot", "verify", "target")

        for replacement_path, target_rel in (
            ("SILVER/nfl/game.parquet", "silver/nfl/game.parquet"),
            (f"{manifest_rel}/", manifest_rel),
        ):
            mutated = json.loads(original_manifest)
            for item in mutated["files"]:
                if item["relative_path"] == target_rel:
                    item["relative_path"] = replacement_path
            manifest_path.write_text(json.dumps(mutated), encoding="utf-8")
            assert not verify_snapshot(lake, "target").valid
    finally:
        manifest_path.write_text(original_manifest, encoding="utf-8")

    assert verify_snapshot(lake, "target").valid


@pytest.mark.slow
def test_snapshot_list_shows_the_readable_snapshots_and_names_each_unreadable_one(mirrored_lake: IngestedLake, run_cli):
    lake_root = mirrored_lake.lake.root_dir
    for name in ("first", "second"):
        assert run_cli(lake_root, "snapshot", "create", "--name", name)[0] == 0

    lake = LakeStore(lake_root)
    first_manifest = lake.snapshot_dir("first") / "snapshot.json"
    original_manifest = first_manifest.read_text(encoding="utf-8")
    payload = json.loads(original_manifest)
    payload["snapshot_id"] = "second"
    first_manifest.write_text(json.dumps(payload), encoding="utf-8")
    (lake.snapshots_dir / "bad name").mkdir()
    (lake.snapshots_dir / "missing_manifest").mkdir()

    listing = list_snapshots(lake)
    assert [r.snapshot_id for r in listing.records] == ["second"]
    assert sorted(listing.unreadable) == ["bad name", "first", "missing_manifest"]
    code, out, err = run_cli(lake_root, "snapshot", "list")
    assert code == 1 and "Traceback" not in err
    assert [line.split()[0] for line in out.strip().splitlines()[1:]] == ["second"]
    assert (
        len([line for line in err.splitlines() if re.match(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z ERROR ", line)]) == 3
    )

    first_manifest.write_text(original_manifest, encoding="utf-8")
    (lake.snapshots_dir / "bad name").rmdir()
    (lake.snapshots_dir / "missing_manifest").rmdir()
    listing = list_snapshots(lake)
    assert [r.snapshot_id for r in listing.records] == ["first", "second"] and not listing.unreadable
    code, out, _ = run_cli(lake_root, "snapshot", "list")
    assert code == 0 and [line.split()[0] for line in out.strip().splitlines()[1:]] == ["first", "second"]


@pytest.mark.slow
def test_missing_snapshot_manifest_rejected_by_connect_lake_and_snapshot_store(mirrored_lake: IngestedLake, run_cli):
    lake_root = mirrored_lake.lake.root_dir
    assert run_cli(lake_root, "snapshot", "create", "--name", "target")[0] == 0
    lake = LakeStore(lake_root)
    with connect_lake(lake_root, snapshot="target") as conn:
        assert run_read_only_query(conn, "SELECT count(*) FROM silver.game").rows == ((2,),)
    assert lake.snapshot_store("target").read_only is True

    (lake.snapshot_dir("target") / "snapshot.json").unlink()
    assert not verify_snapshot(lake, "target").valid
    for fn in (
        lambda: snapshot_store(lake, "target"),
        lambda: lake.snapshot_store("target"),
        lambda: connect_lake(lake_root, snapshot="target"),
    ):
        with pytest.raises(ValueError):
            fn()
    assert list(list_snapshots(lake).unreadable) == ["target"]
    for cmd in (
        ("query", "SELECT 1", "--snapshot", "target"),
        ("snapshot", "verify", "target"),
        ("snapshot", "list"),
    ):
        _assert_cli_fails(run_cli, lake_root, *cmd)


@pytest.mark.slow
def test_create_snapshot_rejects_damaged_or_colliding_core_without_backup(mirrored_lake: IngestedLake, run_cli):
    lake_root = mirrored_lake.lake.root_dir
    lake = LakeStore(lake_root)
    assert not lake.silver_nfl_backup_dir.exists()

    player_parquet = lake.core_dir / "player.parquet"
    player_bytes = player_parquet.read_bytes()
    player_parquet.unlink()
    try:
        with pytest.raises(ValueError):
            create_snapshot(lake, name="missing_player")
        _assert_cli_fails(run_cli, lake_root, "snapshot", "create", "--name", "missing_player")
        assert not (lake.snapshots_dir / "missing_player").exists()
    finally:
        player_parquet.write_bytes(player_bytes)

    game_parquet = lake.core_dir / "game.parquet"
    game_bytes = game_parquet.read_bytes()
    game_parquet.write_bytes(game_bytes[:-1] + bytes([game_bytes[-1] ^ 0xFF]))
    try:
        with pytest.raises(ValueError):
            create_snapshot(lake, name="mutated_game")
        assert not (lake.snapshots_dir / "mutated_game").exists()
    finally:
        game_parquet.write_bytes(game_bytes)

    colliding_dir = lake.core_dir / "game"
    colliding_dir.mkdir(parents=True, exist_ok=True)
    (colliding_dir / "part.parquet").write_bytes(game_bytes)
    try:
        with pytest.raises(ValueError):
            create_snapshot(lake, name="colliding_core")
        assert not (lake.snapshots_dir / "colliding_core").exists()
    finally:
        (colliding_dir / "part.parquet").unlink()
        colliding_dir.rmdir()

    created = create_snapshot(lake, name="intact_after_restore")
    assert created.snapshot_id == "intact_after_restore" and verify_snapshot(lake, "intact_after_restore").valid


@pytest.mark.slow
def test_snapshot_validation_duplicates_missing_core_and_readonly_guards(
    tmp_path: Path, mirrored_lake: IngestedLake, run_cli
):
    empty_lake = LakeStore(tmp_path / "empty_lake")
    empty_lake.root_dir.mkdir(parents=True, exist_ok=True)
    with pytest.raises(ValueError):
        create_snapshot(empty_lake, name="no_core")
    _assert_cli_fails(run_cli, empty_lake.root_dir, "snapshot", "create", "--name", "no_core")

    empty_lake.core_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({"x": [1]}).write_parquet(empty_lake.core_dir / "game.parquet")
    with pytest.raises(ValueError):
        create_snapshot(empty_lake, name="missing_state")

    lake_root, catalog_path = mirrored_lake.lake.root_dir, mirrored_lake.catalog_path
    assert run_cli(lake_root, "snapshot", "create", "--name", "Alpha")[0] == 0
    lake = LakeStore(lake_root)
    for duplicate_name in ("Alpha", "alpha"):
        with pytest.raises(ValueError):
            lake.create_snapshot(name=duplicate_name)
        _assert_cli_fails(run_cli, lake_root, "snapshot", "create", "--name", duplicate_name)

    for bad_id in (
        "",
        ".",
        "..",
        "../escape",
        "a/b",
        "a\\b",
        "C:drive",
        "bad\x00id",
        "   ",
        "Alpha.",
        " Alpha",
        "Alpha ",
        "CON",
        "NUL.txt",
        "com1",
        "x" * 129,
    ):
        for fn in (
            lambda b=bad_id: validate_snapshot_id(b),
            lambda b=bad_id: lake.create_snapshot(name=b),
            lambda b=bad_id: lake.verify_snapshot(b),
            lambda b=bad_id: connect_lake(lake_root, snapshot=b),
        ):
            with pytest.raises(ValueError):
                fn()
        for cli_cmd in (
            ("snapshot", "create", "--name", bad_id),
            ("snapshot", "verify", bad_id),
            ("verify", "--catalog", str(catalog_path), "--snapshot", bad_id),
            ("query", "SELECT 1", "--snapshot", bad_id),
        ):
            _assert_cli_fails(run_cli, lake_root, *cli_cmd)

    missing_verification = lake.verify_snapshot("missing")
    assert not missing_verification.valid and missing_verification.checked_file_count == 0
    with pytest.raises(ValueError):
        connect_lake(lake_root, snapshot="missing")
    for cli_cmd in (
        ("snapshot", "verify", "missing"),
        ("verify", "--catalog", str(catalog_path), "--snapshot", "missing"),
        ("query", "SELECT 1", "--snapshot", "missing"),
    ):
        _assert_cli_fails(run_cli, lake_root, *cli_cmd)

    read_only_snap = lake.snapshot_store("Alpha")
    assert read_only_snap.read_only is True
    core_state = read_only_snap.load_layer_state("core")
    quality_report = read_only_snap.load_layer_report("core")
    assert core_state is not None and quality_report is not None
    for fn in (
        read_only_snap.acquire_lock,
        lambda: read_only_snap.create_snapshot(name="nested"),
        lambda: read_only_snap.append_run_record({}),
        lambda: read_only_snap.save_ingest_manifest({}),
        lambda: read_only_snap.save_layer_state("core", core_state),
        lambda: read_only_snap.save_layer_report("core", quality_report),
    ):
        with pytest.raises(PermissionError):
            fn()
    assert isinstance(SnapshotRecord.model_validate(lake.list_snapshots().records[0].model_dump()), SnapshotRecord)


@pytest.mark.slow
def test_create_snapshot_validates_ingest_and_freshness_records_core_code_sha_and_formats_run_width(
    mirrored_lake: IngestedLake, run_cli
):
    lake_root = mirrored_lake.lake.root_dir
    lake = LakeStore(lake_root)
    original_core_state = lake.load_layer_state("core")
    assert original_core_state is not None
    custom_core_state = original_core_state.model_copy(update={"code_sha256": "a" * 64})
    lake.save_layer_state("core", custom_core_state)

    report_path = lake.manifest_dir / "quality_report.json"
    stale_report = {**json.loads(report_path.read_text(encoding="utf-8")), "run_id": "core_stale_previous_run"}
    report_path.write_text(json.dumps(stale_report), encoding="utf-8")

    for untracked_path in (
        lake.clean_dir / "schedules" / "extra.parquet",
        lake.set_aside_dir / "schedules" / "extra.parquet",
    ):
        untracked_path.parent.mkdir(parents=True, exist_ok=True)
        pl.DataFrame({"x": [1]}).write_parquet(untracked_path)
        try:
            with pytest.raises(ValueError):
                create_snapshot(lake, name="untracked")
        finally:
            untracked_path.unlink()

    for target_path in (
        lake.set_aside_file_path("stats_player_week", "stats_player_week_2025.parquet"),
        lake.clean_file_path("stats_player_week", "stats_player_week_2025.parquet"),
    ):
        orig = target_path.read_bytes()
        target_path.write_bytes(b"corrupt")
        try:
            with pytest.raises(ValueError):
                create_snapshot(lake, name="bad_file")
        finally:
            target_path.write_bytes(orig)

    stale_core_state = custom_core_state.model_copy(
        update={
            "clean_inputs": {
                **custom_core_state.clean_inputs,
                "bronze/nflverse/clean/schedules/games.parquet": "f" * 64,
            }
        }
    )
    lake.save_layer_state("core", stale_core_state)
    with pytest.raises(ValueError):
        create_snapshot(lake, name="stale_core")
    lake.save_layer_state("core", custom_core_state)

    created = create_snapshot(lake, name="checked_snap", note="snapshot_note")
    assert created.code_sha256 == "a" * 64
    assert not (lake.snapshot_dir("checked_snap") / "manifest" / "quality_report.json").exists()
    assert verify_snapshot(lake, "checked_snap").valid

    code, out, err = run_cli(lake_root, "snapshot", "list")
    assert code == 0 and err == ""
    lines = out.strip().splitlines()
    assert len(lines) == 2
    run_end = lines[1].index(created.core_run_id) + len(created.core_run_id)
    assert lines[1][run_end:].startswith("  ") and lines[1].endswith("snapshot_note")


def _can_hardlink(folder: Path) -> bool:
    probe_src = folder / "_hardlink_probe_src"
    probe_dst = folder / "_hardlink_probe_dst"
    probe_src.write_bytes(b"1")
    try:
        os.link(probe_src, probe_dst)
    except OSError:
        return False
    finally:
        probe_dst.unlink(missing_ok=True)
        probe_src.unlink(missing_ok=True)
    return True


@pytest.mark.slow
def test_snapshot_hardlinks_same_volume_and_falls_back_on_oserror(mirrored_lake: IngestedLake, tmp_path: Path):
    lake = LakeStore(mirrored_lake.lake.root_dir)
    src_game = lake.core_dir / "game.parquet"

    if _can_hardlink(tmp_path):
        linked = create_snapshot(lake, name="hardlinked")
        assert linked.snapshot_format == "medallion_lean" and verify_snapshot(lake, "hardlinked").valid
        snap_game = lake.snapshot_dir("hardlinked") / "silver" / "nfl" / "game.parquet"
        assert os.stat(snap_game).st_ino == os.stat(src_game).st_ino
    else:
        link_calls: list[tuple[Path, Path]] = []

        def _recording_link(src: Path, dst: Path) -> None:
            link_calls.append((src, dst))
            shutil.copyfile(src, dst)

        linked = create_snapshot(lake, name="hardlinked", link_file=_recording_link)
        assert linked.snapshot_format == "medallion_lean" and verify_snapshot(lake, "hardlinked").valid
        assert len(link_calls) == linked.file_count
        assert any(src == src_game for src, _ in link_calls)

    def _raise_exdev(_src: Path, _dst: Path) -> None:
        raise OSError("cross-device link")

    copied = create_snapshot(lake, name="copied_fallback", link_file=_raise_exdev)
    assert copied.snapshot_format == "medallion_lean" and verify_snapshot(lake, "copied_fallback").valid
    fallback_game = lake.snapshot_dir("copied_fallback") / "silver" / "nfl" / "game.parquet"
    assert os.stat(fallback_game).st_ino != os.stat(src_game).st_ino
    assert fallback_game.read_bytes() == src_game.read_bytes()


@pytest.mark.slow
def test_create_snapshot_and_verify_deep_bypass_sha256_cache_on_silent_corruption(mirrored_lake: IngestedLake, run_cli):
    lake_root, catalog_path = mirrored_lake.lake.root_dir, mirrored_lake.catalog_path
    lake = LakeStore(lake_root)
    assert run_cli(lake_root, "status", "--catalog", str(catalog_path))[0] == 0
    assert sha256_cache_path(lake_root).is_file()

    game_path = lake.core_dir / "game.parquet"
    orig_bytes = game_path.read_bytes()
    orig_sha = compute_file_sha256(game_path, lake_root=lake_root)
    st = game_path.stat()
    game_path.write_bytes(orig_bytes[:-1] + bytes([orig_bytes[-1] ^ 0xFF]))
    os.utime(game_path, ns=(st.st_atime_ns, st.st_mtime_ns))

    assert compute_file_sha256(game_path, lake_root=lake_root) == orig_sha
    with pytest.raises(ValueError):
        create_snapshot(lake, name="silent_corrupt")
    assert not (lake.snapshots_dir / "silent_corrupt").exists()
    _assert_cli_fails(run_cli, lake_root, "verify", "--catalog", str(catalog_path), "--deep")

    game_path.write_bytes(orig_bytes)
    os.utime(game_path, ns=(st.st_atime_ns, st.st_mtime_ns))
    created = create_snapshot(lake, name="restored_snap")
    assert created.snapshot_id == "restored_snap" and verify_snapshot(lake, "restored_snap").valid
    assert run_cli(lake_root, "verify", "--catalog", str(catalog_path), "--deep")[0] == 0


@pytest.mark.slow
def test_create_snapshot_checks_all_features_and_projection_extra_inputs_and_all_locks(mirrored_lake: IngestedLake):
    lake = LakeStore(mirrored_lake.lake.root_dir)
    core_state = lake.load_layer_state("core")
    assert core_state is not None

    lake.silver_dfs_dir.mkdir(parents=True, exist_ok=True)
    roster_path = lake.silver_dfs_dir / "dfs_pregame_roster.parquet"
    weather_path = lake.silver_dfs_dir / "dfs_weather.parquet"
    pl.DataFrame({"game_id": [GAME_1], "v": [1]}).write_parquet(roster_path)
    pl.DataFrame({"game_id": [GAME_1], "v": [1]}).write_parquet(weather_path)
    roster_rel = lake.relative_posix_path(roster_path)
    weather_rel = lake.relative_posix_path(weather_path)
    roster_sha = compute_file_sha256(roster_path)
    weather_sha = compute_file_sha256(weather_path)
    lake.save_layer_state(
        "dfs_silver",
        DfsSilverState(
            run_id="dfs_probe_1",
            built_at="2026-01-01T00:00:00Z",
            bronze_stat_api_inputs={},
            silver_nfl_inputs={},
            tables={
                "dfs_pregame_roster": CoreTableRecord(rows=1, files={roster_rel: roster_sha}),
                "dfs_weather": CoreTableRecord(rows=1, files={weather_rel: weather_sha}),
            },
        ),
    )

    lake.gold_features_dir.mkdir(parents=True, exist_ok=True)
    feat_path = lake.gold_features_dir / "team_game_features.parquet"
    pl.DataFrame({"game_id": [GAME_1]}).write_parquet(feat_path)
    feat_rel = lake.relative_posix_path(feat_path)
    feat_sha = compute_file_sha256(feat_path)
    features_state = FeaturesState(
        run_id="feat_probe",
        built_at="2026-01-01T00:00:00Z",
        core_run_id=core_state.run_id,
        core_inputs=core_state.tables["game"].files,
        draftkings_sha256="a" * 64,
        tables={"team_game_features": CoreTableRecord(rows=1, files={feat_rel: feat_sha})},
        extra_inputs={weather_rel: weather_sha},
    )
    lake.save_layer_state("features", features_state)

    lake.gold_projections_dir.mkdir(parents=True, exist_ok=True)
    proj_path = lake.gold_projections_dir / "player_game_projections.parquet"
    pl.DataFrame({"game_id": [GAME_1]}).write_parquet(proj_path)
    proj_rel = lake.relative_posix_path(proj_path)
    proj_sha = compute_file_sha256(proj_path)
    proj_state = ProjectionsState(
        run_id="proj_probe",
        built_at="2026-01-01T00:00:00Z",
        features_run_id="feat_probe",
        features_inputs={feat_rel: feat_sha},
        draftkings_sha256="a" * 64,
        model_id="m",
        projection_run_id="p",
        tables={"player_game_projections": CoreTableRecord(rows=1, files={proj_rel: proj_sha})},
        extra_inputs={roster_rel: roster_sha},
    )
    lake.save_layer_state("projections", proj_state)

    created = create_snapshot(lake, name="with_dfs_extras")
    assert created.snapshot_id == "with_dfs_extras" and verify_snapshot(lake, "with_dfs_extras").valid

    pl.DataFrame({"game_id": [GAME_1], "v": [2]}).write_parquet(weather_path)
    weather_sha_updated = compute_file_sha256(weather_path)
    lake.save_layer_state(
        "dfs_silver",
        DfsSilverState(
            run_id="dfs_probe_weather",
            built_at="2026-01-01T00:00:30Z",
            bronze_stat_api_inputs={},
            silver_nfl_inputs={},
            tables={
                "dfs_pregame_roster": CoreTableRecord(rows=1, files={roster_rel: roster_sha}),
                "dfs_weather": CoreTableRecord(rows=1, files={weather_rel: weather_sha_updated}),
            },
        ),
    )
    with pytest.raises(ValueError):
        create_snapshot(lake, name="stale_features_weather")
    assert not (lake.snapshots_dir / "stale_features_weather").exists()

    lake.save_layer_state(
        "features", features_state.model_copy(update={"extra_inputs": {weather_rel: weather_sha_updated}})
    )

    traj_path = lake.bronze_dir / "intake" / "injury_trajectory" / "season=2025" / "week=01" / "snapshot.parquet"
    traj_path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({"gsis_id": ["00-1"]}).write_parquet(traj_path)
    with pytest.raises(ValueError):
        create_snapshot(lake, name="untracked_injury_trajectory")
    assert not (lake.snapshots_dir / "untracked_injury_trajectory").exists()

    traj_rel = lake.relative_posix_path(traj_path)
    traj_sha = compute_file_sha256(traj_path)
    lake.save_layer_state(
        "features",
        features_state.model_copy(update={"extra_inputs": {weather_rel: weather_sha_updated, traj_rel: traj_sha}}),
    )

    for resource in (
        "snapshot",
        "nflverse",
        "intake",
        "silver_nfl",
        "silver_markets",
        "silver_dfs",
        "gold_features",
        "gold_projections",
        "gold_market_signals",
    ):
        with lake.acquire_lock(resource), pytest.raises(LakeLocked):
            create_snapshot(lake, name=f"blocked_{resource}")

    pl.DataFrame({"game_id": [GAME_1], "v": [2]}).write_parquet(roster_path)
    roster_sha_updated = compute_file_sha256(roster_path)
    lake.save_layer_state(
        "dfs_silver",
        DfsSilverState(
            run_id="dfs_probe_2",
            built_at="2026-01-01T00:01:00Z",
            bronze_stat_api_inputs={},
            silver_nfl_inputs={},
            tables={
                "dfs_pregame_roster": CoreTableRecord(rows=1, files={roster_rel: roster_sha_updated}),
                "dfs_weather": CoreTableRecord(rows=1, files={weather_rel: weather_sha_updated}),
            },
        ),
    )
    with pytest.raises(ValueError):
        create_snapshot(lake, name="stale_roster")
    assert not (lake.snapshots_dir / "stale_roster").exists()
