"""What an update run guarantees, checked against a fake upstream folder."""

import contextlib
import dataclasses
import hashlib
import json
import os
import socket
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path

import polars as pl
import pytest
import yaml
from conftest import (
    GAMES_DATASET_SPEC,
    GAMES_FILE_ID,
    STATS_DATASET_SPEC,
    STATS_FILE_ID,
    STATS_FILENAME,
    make_catalog,
    make_stats_frame,
)
from polars.testing import assert_frame_equal

from nfl_lake.bronze.batch.contract import CLEAN_BUILD_VERSION
from nfl_lake.bronze.batch.ingest import UpdateFailed, run_update, verify_lake
from nfl_lake.bronze.batch.source import FetchResult, LocalFolderSource, SourceError
from nfl_lake.platform.store import (
    LakeLocked,
    LakeStore,
    compute_file_sha256,
    hash_files_sha256,
    recover_interrupted_layer_publish,
    sha256_cache_path,
    use_sha256_cache,
)


def read_clean_frame(lake, dataset_name="stats", filename=STATS_FILENAME) -> pl.DataFrame:
    return pl.read_parquet(lake.clean_file_path(dataset_name, filename))


def published_targets(lake) -> int:
    """The value a test changes upstream, as the clean layer has it."""
    return read_clean_frame(lake).filter(pl.col("player_id") == "00-001")["targets"].item()


def stored_raw_paths(lake, dataset_name="stats", filename=STATS_FILENAME) -> list[Path]:
    raw_folder = lake.raw_dir / dataset_name / Path(filename).stem
    return sorted(raw_folder.iterdir()) if raw_folder.is_dir() else []


def _id_frame(total: int, *leading: str | None) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "player_id": [*leading, *(f"p{index:03}" for index in range(total - len(leading)))],
            "game_id": ["g1"] * total,
        }
    )


def _write_stale_lock(lake: LakeStore) -> int:
    exited = subprocess.Popen([sys.executable, "-c", "pass"])
    exited.wait(timeout=30)
    lake.lock_path().parent.mkdir(parents=True, exist_ok=True)
    lake.lock_path().write_text(
        json.dumps({"pid": exited.pid, "started": "2026-01-01T00:00:00Z", "host": socket.gethostname()})
    )
    return exited.pid


def test_first_run_publishes_and_an_identical_second_run_changes_nothing(upstream, lake):
    catalog = make_catalog(stats=STATS_DATASET_SPEC)
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame())

    dry_summary = run_update(catalog, upstream.source, lake, dry_run=True)
    assert dry_summary.fetched_file_ids == dry_summary.published_file_ids == [STATS_FILE_ID]
    assert not lake.root_dir.exists()

    first_summary = run_update(catalog, upstream.source, lake)
    assert first_summary.fetched_file_ids == first_summary.published_file_ids == [STATS_FILE_ID]
    assert not lake.raw_dir.exists()
    assert_frame_equal(read_clean_frame(lake), make_stats_frame().sort("player_id", "game_id"))

    clean_file_path = lake.clean_file_path("stats", STATS_FILENAME)
    clean_before = (clean_file_path.read_bytes(), clean_file_path.stat().st_mtime_ns)
    second_summary = run_update(catalog, upstream.source, lake)
    assert second_summary.fetched_file_ids == second_summary.published_file_ids == []
    assert second_summary.skipped_file_count == 1
    assert second_summary.refreshed_file_count == 0
    assert (clean_file_path.read_bytes(), clean_file_path.stat().st_mtime_ns) == clean_before
    assert [run["status"] for run in lake.load_run_records()] == ["ok", "ok"]


def test_correction_replaces_the_clean_file_and_raw_history_decides_which_raw_versions_stay(upstream, lake):
    catalog = make_catalog(stats=STATS_DATASET_SPEC, games={**GAMES_DATASET_SPEC, "raw_history": "all"})

    def make_games_frame(spread):
        return pl.DataFrame({"game_id": ["2024_01_BUF_MIA"], "spread_line": [spread]})

    upstream.put("stats_player", STATS_FILENAME, make_stats_frame(targets=8))
    first_games_upstream = upstream.put("schedules", "games.parquet", make_games_frame(3.0))
    first_games_bytes = first_games_upstream.read_bytes()
    run_update(catalog, upstream.source, lake)

    upstream.put("stats_player", STATS_FILENAME, make_stats_frame(targets=10))
    second_games_upstream = upstream.put("schedules", "games.parquet", make_games_frame(2.5))
    run_update(catalog, upstream.source, lake)

    assert published_targets(lake) == 10 and read_clean_frame(lake).height == 2
    assert stored_raw_paths(lake, "stats", STATS_FILENAME) == []
    games_raw_bytes = {path.read_bytes() for path in stored_raw_paths(lake, "games", "games.parquet")}
    assert games_raw_bytes == {first_games_bytes, second_games_upstream.read_bytes()}


def test_bad_file_fails_the_run_and_keeps_the_published_version(upstream, lake):
    catalog = make_catalog(stats=STATS_DATASET_SPEC)
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame(8))
    run_update(catalog, upstream.source, lake)
    leftover_staging_dir = lake.staging_dir / "run_killed" / "raw"
    leftover_staging_dir.mkdir(parents=True)

    upstream.put("stats_player", STATS_FILENAME, pl.concat([make_stats_frame(10), make_stats_frame(11)]))
    with pytest.raises(UpdateFailed) as failure:
        run_update(catalog, upstream.source, lake)

    assert failure.value.published_file_count == 0 and published_targets(lake) == 8
    last_run = lake.load_run_records()[-1]
    assert (last_run["status"], last_run["published"]) == ("failed", 0)
    assert not lake.lock_path().exists()
    assert leftover_staging_dir.is_dir()
    assert not (lake.staging_dir / last_run["run_id"]).exists()

    upstream.put("stats_player", STATS_FILENAME, make_stats_frame(10))
    run_update(catalog, upstream.source, lake)
    assert published_targets(lake) == 10


def test_one_bad_file_blocks_its_dataset_while_other_datasets_still_publish(upstream, lake):
    catalog = make_catalog(stats=STATS_DATASET_SPEC, games={**GAMES_DATASET_SPEC, "raw_history": "all"})
    stats_2025_filename = "stats_player_week_2025.parquet"

    def make_games_frame(*game_ids):
        return pl.DataFrame({"game_id": list(game_ids)})

    upstream.put("stats_player", STATS_FILENAME, make_stats_frame(8))
    upstream.put("stats_player", stats_2025_filename, make_stats_frame(8))
    upstream.put("schedules", "games.parquet", make_games_frame("g1"))
    run_update(catalog, upstream.source, lake)

    upstream.put("stats_player", STATS_FILENAME, make_stats_frame(10))
    upstream.put("stats_player", stats_2025_filename, pl.concat([make_stats_frame(10), make_stats_frame(11)]))
    upstream.put("schedules", "games.parquet", make_games_frame("g1", "g2"))
    with pytest.raises(UpdateFailed) as first_failure:
        run_update(catalog, upstream.source, lake)
    assert first_failure.value.published_file_count == 1
    assert published_targets(lake) == 8
    assert lake.load_run_records()[-1]["skipped"] == 0
    assert read_clean_frame(lake, "games", "games.parquet").height == 2
    assert len(stored_raw_paths(lake, "games", "games.parquet")) == 2

    upstream.put("stats_player", stats_2025_filename, make_stats_frame(12))
    upstream.put("schedules", "games.parquet", make_games_frame("g1", "g1"))
    with pytest.raises(UpdateFailed) as second_failure:
        run_update(catalog, upstream.source, lake)
    assert second_failure.value.published_file_count == 2
    assert published_targets(lake) == 10
    assert len(stored_raw_paths(lake, "games", "games.parquet")) == 2

    upstream.put("schedules", "games.parquet", make_games_frame("g1", "g2", "g3"))
    summary = run_update(catalog, upstream.source, lake)
    assert summary.fetched_file_ids == summary.published_file_ids == [GAMES_FILE_ID]


def test_metadata_only_upstream_rebuild_skips_rewriting_clean_and_raw(upstream, lake):
    catalog = make_catalog(stats={**STATS_DATASET_SPEC, "raw_history": "all", "set_aside_null_keys": True})
    frame = _id_frame(200, None)

    upstream.put("stats_player", STATS_FILENAME, frame, metadata={"nflverse_timestamp": "2026-11-21 10:00:00 UTC"})
    run_update(catalog, upstream.source, lake)

    clean_path = lake.clean_file_path("stats", STATS_FILENAME)
    set_aside_path = lake.set_aside_file_path("stats", STATS_FILENAME)
    clean_mtime_before = clean_path.stat().st_mtime_ns
    set_aside_mtime_before = set_aside_path.stat().st_mtime_ns
    raw_paths_before = stored_raw_paths(lake)

    upstream.put("stats_player", STATS_FILENAME, frame, metadata={"nflverse_timestamp": "2026-11-22 10:00:00 UTC"})
    refresh_summary = run_update(catalog, upstream.source, lake)
    assert refresh_summary.fetched_file_ids == [STATS_FILE_ID]
    assert refresh_summary.published_file_ids == []
    assert refresh_summary.refreshed_file_ids == [STATS_FILE_ID]
    assert refresh_summary.refreshed_file_count == 1
    assert refresh_summary.skipped_file_count == 0
    assert clean_path.stat().st_mtime_ns == clean_mtime_before
    assert set_aside_path.stat().st_mtime_ns == set_aside_mtime_before
    assert stored_raw_paths(lake) == raw_paths_before
    refreshed_manifest = lake.load_ingest_manifest()[STATS_FILE_ID]
    assert refreshed_manifest["upstream_built_at"] == "2026-11-22 10:00:00 UTC"
    assert refreshed_manifest["refreshed_at"]
    stored_raw = lake.root_dir / refreshed_manifest["raw_path"]
    assert compute_file_sha256(stored_raw) == refreshed_manifest["raw_sha256"]
    assert stored_raw.stat().st_size == refreshed_manifest["raw_size"]
    assert lake.load_run_records()[-1]["refreshed_files"] == [STATS_FILE_ID]
    assert verify_lake(catalog, lake, deep=True) == (1, [])

    followup_summary = run_update(catalog, upstream.source, lake)
    assert followup_summary.fetched_file_ids == followup_summary.published_file_ids == []
    assert followup_summary.skipped_file_count == 1
    assert followup_summary.refreshed_file_count == 0

    clean_path.unlink()
    rebuilt_summary = run_update(catalog, upstream.source, lake)
    assert rebuilt_summary.fetched_file_ids == []
    assert rebuilt_summary.published_file_ids == [STATS_FILE_ID]
    after_rebuild_followup = run_update(catalog, upstream.source, lake)
    assert after_rebuild_followup.skipped_file_count == 1
    assert after_rebuild_followup.fetched_file_ids == []


@pytest.mark.slow
def test_failure_while_publishing_is_counted_and_the_next_run_finishes(upstream, lake):
    catalog = make_catalog(stats=STATS_DATASET_SPEC, games=GAMES_DATASET_SPEC)
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame())
    upstream.put("schedules", "games.parquet", pl.DataFrame({"game_id": ["g1"]}))
    blocking_dir = lake.clean_file_path("stats", STATS_FILENAME)
    blocking_dir.mkdir(parents=True)

    with pytest.raises(UpdateFailed) as failure:
        run_update(catalog, upstream.source, lake)
    assert failure.value.published_file_count == 1 and read_clean_frame(lake, "games", "games.parquet").height == 1
    assert list(lake.load_ingest_manifest()) == [GAMES_FILE_ID]

    blocking_dir.rmdir()
    summary = run_update(catalog, upstream.source, lake)
    assert summary.fetched_file_ids == [STATS_FILE_ID] and summary.published_file_ids == [STATS_FILE_ID]
    assert len(lake.load_ingest_manifest()) == 2


def test_rows_with_no_key_are_set_aside_only_when_the_catalog_allows_it(upstream, lake):
    allowing_null_keys = {**STATS_DATASET_SPEC, "set_aside_null_keys": True}
    set_aside_file_path = lake.set_aside_file_path("stats", STATS_FILENAME)
    upstream.put("stats_player", STATS_FILENAME, _id_frame(200, None, ""))

    with pytest.raises(UpdateFailed):
        run_update(make_catalog(stats=STATS_DATASET_SPEC), upstream.source, lake)
    summary = run_update(make_catalog(stats=allowing_null_keys), upstream.source, lake)
    assert summary.set_aside_rows_by_file == {STATS_FILE_ID: 2}
    assert read_clean_frame(lake).height == 198 and pl.read_parquet(set_aside_file_path).height == 2

    catalog = make_catalog(stats=allowing_null_keys)
    pl.read_parquet(set_aside_file_path).head(1).write_parquet(set_aside_file_path)
    assert verify_lake(catalog, lake) == (1, []) and verify_lake(catalog, lake, deep=True).errors != []
    set_aside_file_path.unlink()
    assert verify_lake(catalog, lake).errors != []
    run_update(catalog, upstream.source, lake)
    assert pl.read_parquet(set_aside_file_path).height == 2 and verify_lake(catalog, lake, deep=True) == (1, [])

    upstream.put("stats_player", STATS_FILENAME, _id_frame(200, None, "", None))
    with pytest.raises(UpdateFailed):
        run_update(make_catalog(stats=allowing_null_keys), upstream.source, lake)
    run_update(make_catalog(stats={**allowing_null_keys, "max_set_aside_share": 0.02}), upstream.source, lake)
    assert read_clean_frame(lake).height == 197

    upstream.put("stats_player", STATS_FILENAME, _id_frame(200))
    run_update(make_catalog(stats=allowing_null_keys), upstream.source, lake)
    assert read_clean_frame(lake).height == 200 and not set_aside_file_path.exists()


def test_keep_last_by_resolves_a_repeated_key(upstream, lake):
    injuries_spec = {
        "release": "injuries",
        "file_pattern": "injuries_{season}.parquet",
        "min_season": 2009,
        "key": ["week", "gsis_id"],
        "keep_last_by": "date_modified",
        "raw_history": "all",
    }
    injuries_frame = pl.DataFrame(
        {
            "week": [15, 15, 15],
            "gsis_id": ["a", "a", "b"],
            "report_status": ["Out", "Questionable", "Out"],
            "date_modified": ["2024-12-15T14:17", "2024-12-15T03:34", "2024-12-14T20:00"],
        }
    )
    upstream.put("injuries", "injuries_2024.parquet", injuries_frame)
    summary = run_update(make_catalog(injuries=injuries_spec), upstream.source, lake)

    clean_injuries = read_clean_frame(lake, "injuries", "injuries_2024.parquet")
    assert summary.resolved_key_conflicts_by_file == {"injuries/injuries_2024.parquet": 1}
    assert summary.dropped_duplicate_rows_by_file == {}
    assert clean_injuries.filter(pl.col("gsis_id") == "a")["report_status"].item() == "Out"

    upstream.put("injuries", "injuries_2024.parquet", injuries_frame.filter(pl.col("report_status") != "Questionable"))
    run_update(make_catalog(injuries=injuries_spec), upstream.source, lake)
    assert len(stored_raw_paths(lake, "injuries", "injuries_2024.parquet")) == 2

    upstream.put("injuries", "injuries_2025.parquet", injuries_frame.drop("date_modified"))
    with pytest.raises(UpdateFailed):
        run_update(make_catalog(injuries=injuries_spec), upstream.source, lake)


def test_file_that_lost_more_rows_than_the_limit_is_refused(upstream, lake):
    catalog = make_catalog(stats=STATS_DATASET_SPEC)
    upstream.put("stats_player", STATS_FILENAME, _id_frame(100))
    run_update(catalog, upstream.source, lake)

    upstream.put("stats_player", STATS_FILENAME, _id_frame(97))
    with pytest.raises(UpdateFailed):
        run_update(catalog, upstream.source, lake)
    assert read_clean_frame(lake).height == 100

    upstream.put("stats_player", STATS_FILENAME, _id_frame(98))
    run_update(catalog, upstream.source, lake)
    assert read_clean_frame(lake).height == 98

    upstream.put("stats_player", STATS_FILENAME, _id_frame(49))
    run_update(make_catalog(stats={**STATS_DATASET_SPEC, "max_row_drop_share": 0.5}), upstream.source, lake)
    assert read_clean_frame(lake).height == 49


@pytest.mark.parametrize(
    "invalid_frame",
    [make_stats_frame().drop("game_id"), make_stats_frame().clear()],
    ids=["no key column", "no rows"],
)
def test_file_without_a_key_column_or_without_rows_is_refused(upstream, lake, invalid_frame):
    upstream.put("stats_player", STATS_FILENAME, invalid_frame)
    with pytest.raises(UpdateFailed):
        run_update(make_catalog(stats=STATS_DATASET_SPEC), upstream.source, lake)
    assert not lake.clean_dir.exists()


def test_schema_change_is_refused_until_accepted(upstream, lake):
    catalog = make_catalog(stats=STATS_DATASET_SPEC)
    frame_with_epa = make_stats_frame().with_columns(pl.lit(1.5).alias("epa"))
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame())
    run_update(catalog, upstream.source, lake)

    upstream.put("stats_player", STATS_FILENAME, frame_with_epa)
    run_update(catalog, upstream.source, lake)
    assert "epa" in read_clean_frame(lake).columns

    upstream.put("stats_player", STATS_FILENAME, make_stats_frame())
    with pytest.raises(UpdateFailed):
        run_update(catalog, upstream.source, lake)

    retyped_frame = frame_with_epa.with_columns(pl.col("targets").cast(pl.Float64))
    upstream.put("stats_player", STATS_FILENAME, retyped_frame)
    with pytest.raises(UpdateFailed):
        run_update(catalog, upstream.source, lake)
    assert read_clean_frame(lake).schema["targets"] == pl.Int64

    run_update(catalog, upstream.source, lake, accept_schema_change=True)
    assert read_clean_frame(lake).schema["targets"] == pl.Float64


def test_equivalent_utc_timezone_aliases_do_not_count_as_schema_change(upstream, lake):
    catalog = make_catalog(stats=STATS_DATASET_SPEC)

    def make_timestamped_frame(dtype: pl.DataType) -> pl.DataFrame:
        return make_stats_frame().with_columns(
            pl.Series("updated_at", [1_700_000_000_000, 1_700_000_001_000], dtype=pl.Int64).cast(dtype)
        )

    upstream.put("stats_player", STATS_FILENAME, make_timestamped_frame(pl.Datetime("us", "UTC")))
    run_update(catalog, upstream.source, lake)
    assert read_clean_frame(lake).schema["updated_at"] == pl.Datetime("us", "UTC")

    upstream.put("stats_player", STATS_FILENAME, make_timestamped_frame(pl.Datetime("us", "Etc/UTC")))
    run_update(catalog, upstream.source, lake)
    assert read_clean_frame(lake).schema["updated_at"] == pl.Datetime("us", "Etc/UTC")

    upstream.put("stats_player", STATS_FILENAME, make_timestamped_frame(pl.Datetime("us", "UTC")))
    run_update(catalog, upstream.source, lake)
    assert read_clean_frame(lake).schema["updated_at"] == pl.Datetime("us", "UTC")

    for incompatible_dtype in (
        pl.Datetime("us", "America/New_York"),
        pl.Datetime("us"),
        pl.Datetime("ms", "UTC"),
    ):
        upstream.put("stats_player", STATS_FILENAME, make_timestamped_frame(incompatible_dtype))
        with pytest.raises(UpdateFailed):
            run_update(catalog, upstream.source, lake)
        assert read_clean_frame(lake).schema["updated_at"] == pl.Datetime("us", "UTC")

    run_update(catalog, upstream.source, lake, accept_schema_change=True)
    assert read_clean_frame(lake).schema["updated_at"] == pl.Datetime("ms", "UTC")


def test_missing_or_deselected_upstream_files_are_errors_not_skips(upstream, lake):
    catalog = make_catalog(stats=STATS_DATASET_SPEC)
    upstream.put("other", "x.parquet", make_stats_frame())
    with pytest.raises(UpdateFailed):
        run_update(catalog, upstream.source, lake)

    upstream.put("schedules", "games.parquet", pl.DataFrame({"game_id": ["g1"]}))
    dry_summary = run_update(
        make_catalog(stats=STATS_DATASET_SPEC, games=GAMES_DATASET_SPEC), upstream.source, lake, dry_run=True
    )
    assert dry_summary.fetched_file_ids == [GAMES_FILE_ID] and len(dry_summary.plan_errors) == 1

    upstream.put("stats_player", "renamed_2024.parquet", make_stats_frame())
    with pytest.raises(UpdateFailed):
        run_update(catalog, upstream.source, lake)

    for season in (2020, 2024, 2025):
        upstream.put("stats_player", f"stats_player_week_{season}.parquet", make_stats_frame())
    run_update(catalog, upstream.source, lake)

    with pytest.raises(UpdateFailed):
        run_update(make_catalog(stats={**STATS_DATASET_SPEC, "min_season": 2022}), upstream.source, lake)

    upstream.remove("stats_player", STATS_FILENAME)
    with pytest.raises(UpdateFailed):
        run_update(catalog, upstream.source, lake)


class TruncatingSource(LocalFolderSource):
    def fetch(self, upstream_file, dest_path):
        data = (self.root_dir / upstream_file.release_tag / upstream_file.filename).read_bytes()
        truncated = data[: len(data) // 2]
        Path(dest_path).write_bytes(truncated)
        return FetchResult(size_bytes=len(truncated), sha256=hashlib.sha256(truncated).hexdigest())


class BitFlippingSource(LocalFolderSource):
    def fetch(self, upstream_file, dest_path):
        data = bytearray((self.root_dir / upstream_file.release_tag / upstream_file.filename).read_bytes())
        data[64] ^= 0xFF  # inside the first column's data; the size and the Parquet footer are untouched
        damaged = bytes(data)
        Path(dest_path).write_bytes(damaged)
        return FetchResult(size_bytes=len(damaged), sha256=hashlib.sha256(damaged).hexdigest())


class NoChecksumsSource(LocalFolderSource):
    """An upstream that publishes no checksum for its files."""

    def list_files(self):
        return {
            release_tag: {
                filename: dataclasses.replace(upstream_file, sha256=None)
                for filename, upstream_file in release_files.items()
            }
            for release_tag, release_files in super().list_files().items()
        }


@pytest.mark.parametrize("damaged_source_cls", [TruncatingSource, BitFlippingSource])
def test_damaged_download_is_refused(upstream, lake, damaged_source_cls):
    large_frame = pl.DataFrame({"player_id": [f"p{index:04}" for index in range(2000)], "game_id": ["g1"] * 2000})
    upstream.put("stats_player", STATS_FILENAME, large_frame)
    with pytest.raises(UpdateFailed):
        run_update(make_catalog(stats=STATS_DATASET_SPEC), damaged_source_cls(upstream.root_dir), lake)
    assert not lake.raw_dir.exists() and not lake.clean_dir.exists()


class StaleListingSource(LocalFolderSource):
    """An upstream whose first `stale_listings` listings describe the files as they were when it was created."""

    def __init__(self, root_dir, stale_listings=1, listing_lag_seconds=0.0):
        super().__init__(root_dir)
        self.listing_at_creation = super().list_files()
        self.stale_listings = stale_listings
        self.listing_lag_seconds = listing_lag_seconds
        self.listings_served = 0

    def list_files(self):
        self.listings_served += 1
        return self.listing_at_creation if self.listings_served <= self.stale_listings else super().list_files()


@pytest.mark.parametrize(
    "replacement, stale_listings, listing_lag_seconds",
    [
        (make_stats_frame(targets=10), 1, 0.0),
        (make_stats_frame(targets=10).head(1), 1, 0.0),
        (make_stats_frame(targets=10), 2, 0.01),
    ],
    ids=["other values", "another size", "listing catches up only after a wait"],
)
def test_file_replaced_upstream_after_the_listing_is_fetched_against_a_new_listing(
    upstream, lake, replacement, stale_listings, listing_lag_seconds
):
    catalog = make_catalog(stats={**STATS_DATASET_SPEC, "raw_history": "all"})
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame(targets=8))
    source = StaleListingSource(upstream.root_dir, stale_listings, listing_lag_seconds)
    upstream_file_path = upstream.put("stats_player", STATS_FILENAME, replacement)

    run_update(catalog, source, lake)

    assert source.listings_served == stale_listings + 1
    (raw_file_path,) = stored_raw_paths(lake)
    assert raw_file_path.read_bytes() == upstream_file_path.read_bytes()
    assert_frame_equal(read_clean_frame(lake), replacement.sort("player_id", "game_id"))


def test_listing_that_never_catches_up_costs_the_run_two_waits_in_all_not_two_per_dataset(upstream, lake):
    catalog = make_catalog(stats=STATS_DATASET_SPEC, games=GAMES_DATASET_SPEC)
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame(targets=8))
    upstream.put("schedules", "games.parquet", pl.DataFrame({"game_id": ["g1"]}))
    source = StaleListingSource(upstream.root_dir, stale_listings=99, listing_lag_seconds=0.01)
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame(targets=10).head(1))
    upstream.put("schedules", "games.parquet", pl.DataFrame({"game_id": ["g1", "g2"]}))

    with pytest.raises(UpdateFailed):
        run_update(catalog, source, lake)
    initial_listing = 1
    stats_relist_attempts = 3
    games_relist_without_waits = 1
    assert source.listings_served == initial_listing + stats_relist_attempts + games_relist_without_waits


def test_failed_second_listing_stops_only_its_own_dataset(upstream, lake):
    class SecondListingFails(StaleListingSource):
        def list_files(self):
            if self.listings_served:
                raise SourceError("rate limit reached")
            return super().list_files()

    catalog = make_catalog(stats=STATS_DATASET_SPEC, games=GAMES_DATASET_SPEC)
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame(targets=8))
    upstream.put("schedules", "games.parquet", pl.DataFrame({"game_id": ["g1"]}))
    source = SecondListingFails(upstream.root_dir)
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame(targets=10).head(1))

    with pytest.raises(UpdateFailed):
        run_update(catalog, source, lake)
    assert list(lake.load_ingest_manifest()) == [GAMES_FILE_ID]


def test_file_that_is_not_parquet_is_refused(upstream, lake):
    damaged_path = upstream.root_dir / "stats_player" / STATS_FILENAME
    damaged_path.parent.mkdir(parents=True)
    damaged_path.write_text("<html>rate limited</html>")
    with pytest.raises(UpdateFailed):
        run_update(make_catalog(stats=STATS_DATASET_SPEC), upstream.source, lake)
    assert not lake.raw_dir.exists() and not lake.clean_dir.exists()


def test_without_an_upstream_checksum_size_and_update_time_decide_what_is_fetched(upstream, lake):
    catalog = make_catalog(stats=STATS_DATASET_SPEC)
    source = NoChecksumsSource(upstream.root_dir)
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame())
    run_update(catalog, source, lake)
    assert run_update(catalog, source, lake).fetched_file_ids == []

    expanded_frame = pl.concat(
        [make_stats_frame(), make_stats_frame().with_columns(pl.lit("2024_02_BUF_NYJ").alias("game_id"))]
    )
    upstream_file_path = upstream.put("stats_player", STATS_FILENAME, expanded_frame)
    assert run_update(catalog, source, lake).fetched_file_ids == [STATS_FILE_ID]

    later_mtime = upstream_file_path.stat().st_mtime + 60
    os.utime(upstream_file_path, (later_mtime, later_mtime))
    assert run_update(catalog, source, lake).fetched_file_ids == [STATS_FILE_ID]


def test_earlier_file_put_back_upstream_keeps_the_raw_file_the_record_points_at(upstream, lake):
    catalog = make_catalog(stats={**STATS_DATASET_SPEC, "raw_history": "all"})
    upstream_file_path = upstream.put("stats_player", STATS_FILENAME, make_stats_frame(8))
    original_bytes = upstream_file_path.read_bytes()
    run_update(catalog, upstream.source, lake)

    upstream.put("stats_player", STATS_FILENAME, pl.concat([make_stats_frame(10), make_stats_frame(11)]))
    with pytest.raises(UpdateFailed):
        run_update(catalog, upstream.source, lake)

    upstream_file_path.write_bytes(original_bytes)
    later_mtime = upstream_file_path.stat().st_mtime + 60
    os.utime(upstream_file_path, (later_mtime, later_mtime))
    run_update(catalog, upstream.source, lake)
    assert verify_lake(catalog, lake, deep=True) == (1, [])


def test_each_dataset_builds_only_the_seasons_in_its_range_and_the_filter(upstream, lake):
    catalog = make_catalog(
        stats={**STATS_DATASET_SPEC, "max_season": 2024},
        stats_later={**STATS_DATASET_SPEC, "min_season": 2025},
    )
    for season in (2019, 2024, 2025):
        upstream.put("stats_player", f"stats_player_week_{season}.parquet", make_stats_frame())

    assert run_update(catalog, upstream.source, lake, season_filter={2025}).published_file_ids == [
        "stats_later/stats_player_week_2025.parquet"
    ]
    assert run_update(catalog, upstream.source, lake).published_file_ids == [STATS_FILE_ID]
    assert not lake.clean_file_path("stats", "stats_player_week_2019.parquet").exists()
    assert not lake.clean_file_path("stats", "stats_player_week_2025.parquet").exists()


def test_second_update_cannot_start_while_one_holds_the_lock(upstream, lake):
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame())
    with lake.acquire_lock(), pytest.raises(LakeLocked):
        run_update(make_catalog(stats=STATS_DATASET_SPEC), upstream.source, lake)
    run_update(make_catalog(stats=STATS_DATASET_SPEC), upstream.source, lake)


def test_changing_a_dataset_rule_rebuilds_from_raw_when_kept_and_refetches_otherwise(upstream, lake):
    frame = pl.DataFrame({"player_id": ["a", "a"], "game_id": ["g1", "g2"], "team": ["BUF", "BUF"]})
    games_frame = pl.DataFrame({"game_id": ["g1"], "season": [2024]})
    upstream.put("stats_player", STATS_FILENAME, frame)
    upstream.put("schedules", "games.parquet", games_frame)
    initial_catalog = make_catalog(stats=STATS_DATASET_SPEC, games={**GAMES_DATASET_SPEC, "raw_history": "all"})
    run_update(initial_catalog, upstream.source, lake)

    rekeyed_catalog = make_catalog(
        stats={**STATS_DATASET_SPEC, "key": ["player_id", "game_id", "team"]},
        games={**GAMES_DATASET_SPEC, "raw_history": "all", "key": ["game_id", "season"]},
    )
    for dry_run in (True, False):
        summary = run_update(rekeyed_catalog, upstream.source, lake, dry_run=dry_run)
        assert summary.fetched_file_ids == [STATS_FILE_ID]
        assert sorted(summary.published_file_ids) == [GAMES_FILE_ID, STATS_FILE_ID]
    assert run_update(rekeyed_catalog, upstream.source, lake).published_file_ids == []


def test_verify_notices_damage_to_published_files(upstream, lake):
    catalog = make_catalog(stats={**STATS_DATASET_SPEC, "raw_history": "all"})
    for targets in (5, 8):
        upstream.put("stats_player", STATS_FILENAME, make_stats_frame(targets))
        run_update(catalog, upstream.source, lake)
    assert verify_lake(catalog, lake, deep=True) == (1, [])

    clean_file_path = lake.clean_file_path("stats", STATS_FILENAME)
    valid_clean_bytes = clean_file_path.read_bytes()
    damaged_frames = [
        make_stats_frame().with_columns(pl.lit("00-001").alias("player_id")),
        make_stats_frame().with_columns(pl.Series("player_id", ["00-002", ""])),
        pl.concat([make_stats_frame(), make_stats_frame().with_columns(pl.lit("g2").alias("game_id"))]),
    ]
    for damaged_frame in damaged_frames:
        damaged_frame.write_parquet(clean_file_path)
        assert verify_lake(catalog, lake).errors != []
    clean_file_path.write_bytes(b"not parquet")
    assert verify_lake(catalog, lake).errors != []
    clean_file_path.unlink()
    assert verify_lake(catalog, lake).errors != []

    make_stats_frame(targets=99).sort("player_id", "game_id").write_parquet(clean_file_path)
    assert verify_lake(catalog, lake) == (1, []) and verify_lake(catalog, lake, deep=True).errors != []

    clean_file_path.write_bytes(valid_clean_bytes)
    for raw_file_path in stored_raw_paths(lake):
        intact_raw_bytes = raw_file_path.read_bytes()
        raw_file_path.write_bytes(b"tampered")
        assert verify_lake(catalog, lake) == (1, []) and verify_lake(catalog, lake, deep=True).errors != []
        raw_file_path.write_bytes(intact_raw_bytes)
    (raw_file_path.parent / "desktop.ini").write_text("a file the lake did not write is not a damaged snapshot")
    assert verify_lake(catalog, lake, deep=True) == (1, [])

    for raw_file_path in stored_raw_paths(lake):
        raw_file_path.unlink()
    assert verify_lake(catalog, lake, deep=True).errors != []


def test_verify_notices_a_changed_contract_and_a_dataset_dropped_from_the_catalog(upstream, lake):
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame())
    upstream.put("schedules", "games.parquet", pl.DataFrame({"game_id": ["g1"]}))
    run_update(make_catalog(stats=STATS_DATASET_SPEC, games=GAMES_DATASET_SPEC), upstream.source, lake)

    rekeyed_catalog = make_catalog(stats={**STATS_DATASET_SPEC, "key": ["player_id"]}, games=GAMES_DATASET_SPEC)
    verification = verify_lake(rekeyed_catalog, lake)
    assert verification.checked_file_count == 2 and len(verification.errors) == 1

    catalog_without_games = make_catalog(stats=STATS_DATASET_SPEC)
    verification = verify_lake(catalog_without_games, lake)
    assert verification.checked_file_count == 1 and len(verification.errors) == 1
    assert verify_lake(catalog_without_games, lake, dataset_names=["stats"]) == (1, [])


def test_damaged_clean_and_set_aside_auto_heal_on_update(upstream, lake):
    catalog = make_catalog(stats={**STATS_DATASET_SPEC, "raw_history": "all", "set_aside_null_keys": True})
    frame = _id_frame(200, None)
    upstream.put("stats_player", STATS_FILENAME, frame, metadata={"nflverse_timestamp": "2026-11-21 10:00:00 UTC"})
    run_update(catalog, upstream.source, lake)

    clean_path = lake.clean_file_path("stats", STATS_FILENAME)
    clean_path.write_bytes(b"damaged")
    healed_from_raw = run_update(catalog, upstream.source, lake)
    assert healed_from_raw.fetched_file_ids == []
    assert healed_from_raw.published_file_ids == [STATS_FILE_ID]
    assert verify_lake(catalog, lake, deep=True) == (1, [])

    clean_path.write_bytes(b"damaged again")
    upstream.put("stats_player", STATS_FILENAME, frame, metadata={"nflverse_timestamp": "2026-11-22 10:00:00 UTC"})
    healed_on_refresh = run_update(catalog, upstream.source, lake)
    assert healed_on_refresh.published_file_ids == [STATS_FILE_ID]
    assert verify_lake(catalog, lake, deep=True) == (1, [])

    none_catalog = make_catalog(stats=STATS_DATASET_SPEC)
    none_lake = LakeStore(lake.root_dir.parent / "lake_none")
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame())
    run_update(none_catalog, upstream.source, none_lake)
    none_lake.clean_file_path("stats", STATS_FILENAME).write_bytes(b"damaged none")
    healed_none = run_update(none_catalog, upstream.source, none_lake)
    assert healed_none.fetched_file_ids == [STATS_FILE_ID]
    assert healed_none.published_file_ids == [STATS_FILE_ID]
    assert verify_lake(none_catalog, none_lake, deep=True) == (1, [])


def test_damaged_raw_snapshot_is_quarantined_and_refetched(upstream, lake):
    catalog = make_catalog(stats={**STATS_DATASET_SPEC, "raw_history": "all"})
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame(8))
    run_update(catalog, upstream.source, lake)

    (raw_path,) = stored_raw_paths(lake)
    raw_path.write_bytes(b"damaged raw")
    lake.clean_file_path("stats", STATS_FILENAME).write_bytes(b"damaged clean")

    upstream.put("stats_player", STATS_FILENAME, make_stats_frame().head(1))
    with pytest.raises(UpdateFailed):
        run_update(catalog, upstream.source, lake)
    assert raw_path.exists()
    assert not lake.quarantine_dir.exists()

    upstream.put("stats_player", STATS_FILENAME, make_stats_frame(8))
    summary = run_update(catalog, upstream.source, lake)
    assert summary.fetched_file_ids == [STATS_FILE_ID]
    assert verify_lake(catalog, lake, deep=True) == (1, [])
    assert list(lake.quarantine_dir.rglob("*.parquet"))


@pytest.mark.slow
def test_failed_clean_publish_restores_previous_set_aside_file(upstream, lake):
    catalog = make_catalog(stats={**STATS_DATASET_SPEC, "set_aside_null_keys": True})
    upstream.put("stats_player", STATS_FILENAME, _id_frame(200, None, ""))
    run_update(catalog, upstream.source, lake)

    set_aside_path = lake.set_aside_file_path("stats", STATS_FILENAME)
    assert pl.read_parquet(set_aside_path).height == 2

    upstream.put("stats_player", STATS_FILENAME, _id_frame(200, None))
    clean_path = lake.clean_file_path("stats", STATS_FILENAME)
    clean_path.unlink()
    clean_path.mkdir()

    with pytest.raises(UpdateFailed):
        run_update(catalog, upstream.source, lake)
    assert pl.read_parquet(set_aside_path).height == 2
    assert not set_aside_path.with_suffix(".parquet.prev").exists()


@pytest.mark.skipif(os.name != "nt", reason="only Windows refuses to move a folder that holds an open file")
def test_locked_silver_nfl_backup_is_not_touched_by_clean_update(upstream, lake):
    lake.silver_nfl_backup_dir.mkdir(parents=True)
    (lake.silver_nfl_backup_dir / "game.parquet").write_bytes(b"locked")
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame())

    with open(lake.silver_nfl_backup_dir / "game.parquet", "rb"):
        summary = run_update(make_catalog(stats=STATS_DATASET_SPEC), upstream.source, lake)

    assert summary.published_file_ids == [STATS_FILE_ID]
    assert summary.notes == []
    assert lake.silver_nfl_backup_dir.is_dir()
    assert lake.load_run_records()[-1]["status"] == "ok"


def test_verify_reports_a_clean_or_set_aside_file_the_lake_did_not_write(upstream, lake):
    catalog = make_catalog(stats=STATS_DATASET_SPEC)
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame(8))
    run_update(catalog, upstream.source, lake)

    for folder in (
        lake.clean_dir / "stats",
        lake.clean_dir / "unknown_dataset",
        lake.set_aside_dir / "stats",
        lake.set_aside_dir / "unknown_dataset",
    ):
        stray_path = folder / "untracked_2025.parquet"
        stray_path.parent.mkdir(parents=True, exist_ok=True)
        make_stats_frame().write_parquet(stray_path)
        assert verify_lake(catalog, lake).errors != []
        stray_path.unlink()


def test_older_clean_build_version_fails_verify_and_republishes_on_update(upstream, lake):
    catalog = make_catalog(stats=STATS_DATASET_SPEC)
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame())
    run_update(catalog, upstream.source, lake)
    manifest = lake.load_ingest_manifest()
    manifest[STATS_FILE_ID]["contract"]["clean_build_version"] = 0
    lake.save_ingest_manifest(manifest)
    assert verify_lake(catalog, lake).errors != []
    summary = run_update(catalog, upstream.source, lake)
    assert summary.published_file_ids == [STATS_FILE_ID] and verify_lake(catalog, lake) == (1, [])


def test_clean_build_version_changes_whenever_the_clean_contract_writes_something_else(upstream, lake):
    schema = pl.Schema({"player_id": pl.String, "game_id": pl.String, "targets": pl.Int32, "modified": pl.Int64})
    raw_rows = [
        ("00-002", "2024_02_BUF_MIA", 5, 20),
        ("00-001", "2024_01_BUF_MIA", 7, None),
        ("00-001", "2024_01_BUF_MIA", 8, 30),
        ("00-001", "2024_01_BUF_MIA", 9, 10),
        ("00-002", "2024_02_BUF_MIA", 5, 20),
        ("", "2024_01_BUF_MIA", 1, 40),
        (None, "2024_03_BUF_MIA", 2, 50),
        ("00-003", "2024_01_BUF_MIA", 4, 60),
        ("00-003", "2024_01_BUF_MIA", 6, 60),
        (None, "2024_03_BUF_MIA", 2, 50),
    ]
    catalog = make_catalog(
        stats={
            **STATS_DATASET_SPEC,
            "drop_exact_duplicates": True,
            "set_aside_null_keys": True,
            "max_set_aside_share": 0.5,
            "keep_last_by": "modified",
        }
    )
    upstream.put("stats_player", STATS_FILENAME, pl.DataFrame(raw_rows, schema=schema, orient="row"))

    run_update(catalog, upstream.source, lake)

    written_frames = [
        pl.read_parquet(path)
        for path in (lake.clean_file_path("stats", STATS_FILENAME), lake.set_aside_file_path("stats", STATS_FILENAME))
    ]
    assert (CLEAN_BUILD_VERSION, [(frame.schema, frame.rows()) for frame in written_frames]) == (
        1,
        [
            (
                schema,
                [
                    ("00-001", "2024_01_BUF_MIA", 8, 30),
                    ("00-002", "2024_02_BUF_MIA", 5, 20),
                    ("00-003", "2024_01_BUF_MIA", 6, 60),
                ],
            ),
            (schema, [(None, "2024_01_BUF_MIA", 1, 40), (None, "2024_03_BUF_MIA", 2, 50)]),
        ],
    ), "raise CLEAN_BUILD_VERSION and change the files expected here together, so update rebuilds every clean file"


def test_runs_jsonl_records_published_files_nonempty_set_aside_and_recovery_notes(upstream, lake):
    catalog = make_catalog(stats={**STATS_DATASET_SPEC, "set_aside_null_keys": True})
    frame_2025 = make_stats_frame()
    upstream.put("stats_player", STATS_FILENAME, _id_frame(200, None))
    upstream.put("stats_player", "stats_player_week_2025.parquet", frame_2025)

    first_summary = run_update(catalog, upstream.source, lake)
    first_record = lake.load_run_records()[-1]
    assert first_summary.published_file_ids == [
        "stats/stats_player_week_2024.parquet",
        "stats/stats_player_week_2025.parquet",
    ]
    assert first_record["published_files"] == first_summary.published_file_ids
    assert first_record["refreshed_files"] == []
    assert first_record["set_aside_rows_by_file"] == {STATS_FILE_ID: 1}

    stale_pid = _write_stale_lock(lake)
    lake.silver_nfl_backup_dir.mkdir(parents=True)
    (lake.silver_nfl_backup_dir / "game.parquet").write_bytes(b"backup")

    upstream.put(
        "stats_player",
        "stats_player_week_2025.parquet",
        frame_2025,
        metadata={"nflverse_timestamp": "2026-11-23 10:00:00 UTC"},
    )
    second_summary = run_update(catalog, upstream.source, lake)
    second_record = lake.load_run_records()[-1]
    assert lake.silver_nfl_backup_dir.exists()
    assert len(second_summary.notes) == 1
    assert any(str(stale_pid) in note for note in second_summary.notes)
    assert second_record["notes"] == second_summary.notes
    assert second_record["published_files"] == []
    assert second_record["refreshed_files"] == ["stats/stats_player_week_2025.parquet"]
    assert second_record["set_aside_rows_by_file"] == {}


def test_partial_failure_attaches_summary_with_run_id_and_notes(upstream, lake):
    catalog = make_catalog(games=GAMES_DATASET_SPEC, stats=STATS_DATASET_SPEC)
    upstream.put("schedules", "games.parquet", pl.DataFrame({"game_id": ["2024_01_BUF_MIA"]}))
    upstream.put("stats_player", STATS_FILENAME, pl.concat([make_stats_frame(), make_stats_frame()]))
    stale_pid = _write_stale_lock(lake)

    with pytest.raises(UpdateFailed) as failure:
        run_update(catalog, upstream.source, lake)
    summary = failure.value.summary
    run_record = lake.load_run_records()[-1]
    assert summary is not None
    assert summary.run_id == run_record["run_id"]
    assert summary.published_file_ids == [GAMES_FILE_ID]
    assert len(summary.notes) == 1 and str(stale_pid) in summary.notes[0]
    assert run_record["published_files"] == [GAMES_FILE_ID]
    assert run_record["notes"] == summary.notes
    assert recover_interrupted_layer_publish(lake, "core") is None


def test_source_error_after_recovery_still_persists_notes_in_runs_jsonl(tmp_path, lake):
    catalog = make_catalog(games=GAMES_DATASET_SPEC)
    stale_pid = _write_stale_lock(lake)

    with pytest.raises(SourceError):
        run_update(catalog, LocalFolderSource(tmp_path / "missing_upstream"), lake)
    run_record = lake.load_run_records()[-1]
    assert run_record["status"] == "failed"
    assert len(run_record["notes"]) == 1
    assert any(str(stale_pid) in note for note in run_record["notes"])


def test_sha256_cache_hits_invalidation_bypass_and_windows_cleanup():
    with tempfile.TemporaryDirectory() as temp_dir:
        temp_lake = LakeStore(Path(temp_dir) / "lake")
        target = temp_lake.silver_nfl_dir / "sample.parquet"
        other = temp_lake.silver_nfl_dir / "other.parquet"
        target.parent.mkdir(parents=True, exist_ok=True)
        original_bytes = b"PAR1-original-payload-bytes"
        corrupted_bytes = b"PAR1-tampered-payload-bytes"
        assert len(original_bytes) == len(corrupted_bytes)
        target.write_bytes(original_bytes)
        other.write_bytes(b"other-content")

        orig_sha = hashlib.sha256(original_bytes).hexdigest()
        corrupt_sha = hashlib.sha256(corrupted_bytes).hexdigest()
        assert orig_sha != corrupt_sha

        assert compute_file_sha256(target, lake_root=temp_lake.root_dir) == orig_sha
        db_path = sha256_cache_path(temp_lake.root_dir)
        assert db_path.is_file()
        with contextlib.closing(sqlite3.connect(str(db_path), timeout=5.0)) as conn:
            rows = conn.execute("SELECT rel_path, sha256 FROM sha256_cache").fetchall()
        assert rows == [("silver/nfl/sample.parquet", orig_sha)]

        st = target.stat()
        target.write_bytes(corrupted_bytes)
        os.utime(target, ns=(st.st_atime_ns, st.st_mtime_ns))

        assert compute_file_sha256(target, lake_root=temp_lake.root_dir) == orig_sha
        batch_cached = hash_files_sha256([target, other], lake_root=temp_lake.root_dir)
        assert batch_cached[target] == orig_sha
        assert batch_cached[other] == hashlib.sha256(b"other-content").hexdigest()

        assert compute_file_sha256(target, lake_root=temp_lake.root_dir, bypass_cache=True) == corrupt_sha
        batch_bypassed = hash_files_sha256([target, other], lake_root=temp_lake.root_dir, bypass_cache=True)
        assert batch_bypassed[target] == corrupt_sha

        os.utime(target, ns=(st.st_atime_ns, st.st_mtime_ns + 5_000_000))
        assert compute_file_sha256(target, lake_root=temp_lake.root_dir) == corrupt_sha

        expanded_bytes = corrupted_bytes + b"-extra"
        target.write_bytes(expanded_bytes)
        assert compute_file_sha256(target, lake_root=temp_lake.root_dir) == hashlib.sha256(expanded_bytes).hexdigest()

        with use_sha256_cache(temp_lake.root_dir):
            assert compute_file_sha256(target) == hashlib.sha256(expanded_bytes).hexdigest()


def test_cli_verify_deep_bypasses_sha256_cache_on_silent_raw_corruption(upstream, tmp_path, run_cli):
    lake = LakeStore(tmp_path / "lake")
    stats_spec = {**STATS_DATASET_SPEC, "raw_history": "all"}
    catalog = make_catalog(stats=stats_spec)
    catalog_path = tmp_path / "datasets.yml"
    catalog_path.write_text(
        yaml.safe_dump({"default_repo": "example/repo", "datasets": {"stats": stats_spec}}),
        encoding="utf-8",
    )
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame(8))
    run_update(catalog, upstream.source, lake)

    assert run_cli(lake.root_dir, "verify", "--catalog", str(catalog_path)).exit_code == 0
    assert run_cli(lake.root_dir, "verify", "--catalog", str(catalog_path), "--deep").exit_code == 0

    (raw_path,) = stored_raw_paths(lake)
    orig_raw = raw_path.read_bytes()
    orig_sha = compute_file_sha256(raw_path, lake_root=lake.root_dir)
    st = raw_path.stat()
    mutated_raw = orig_raw[:-1] + bytes([orig_raw[-1] ^ 0xFF])
    raw_path.write_bytes(mutated_raw)
    os.utime(raw_path, ns=(st.st_atime_ns, st.st_mtime_ns))

    assert compute_file_sha256(raw_path, lake_root=lake.root_dir) == orig_sha
    assert run_cli(lake.root_dir, "verify", "--catalog", str(catalog_path)).exit_code == 0
    assert run_cli(lake.root_dir, "verify", "--catalog", str(catalog_path), "--deep").exit_code == 1

    raw_path.write_bytes(orig_raw)
    os.utime(raw_path, ns=(st.st_atime_ns, st.st_mtime_ns))
    assert run_cli(lake.root_dir, "verify", "--catalog", str(catalog_path), "--deep").exit_code == 0


def test_first_seen_new_season_file_checks_schema_against_latest_published_season(upstream, lake):
    catalog = make_catalog(stats=STATS_DATASET_SPEC)
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame(20))
    run_update(catalog, upstream.source, lake)

    fewer_rows_next_season = make_stats_frame(2).with_columns(pl.lit("2026_01_A_B").alias("game_id"))
    upstream.put("stats_player", "stats_player_week_2026.parquet", fewer_rows_next_season)
    ok_summary = run_update(catalog, upstream.source, lake)
    assert ok_summary.published_file_ids == ["stats/stats_player_week_2026.parquet"]

    retyped_2027 = make_stats_frame(2).with_columns(
        pl.lit("2027_01_A_B").alias("game_id"),
        pl.col("targets").cast(pl.String),
    )
    upstream.put("stats_player", "stats_player_week_2027.parquet", retyped_2027)
    with pytest.raises(UpdateFailed):
        run_update(catalog, upstream.source, lake)

    accepted = run_update(catalog, upstream.source, lake, accept_schema_change=True)
    assert accepted.published_file_ids == ["stats/stats_player_week_2027.parquet"]
