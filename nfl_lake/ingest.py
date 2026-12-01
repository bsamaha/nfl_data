"""One update run: list upstream, fetch what changed, apply clean contracts, publish each dataset that passed.

Each dataset goes through three phases on its own, so one that fails does not hold back the others.

1. Fetch. Every file whose upstream copy changed is downloaded into staging, checked against the size and checksum
   upstream lists, and checked as readable Parquet. A `raw_history: all` file whose contract changed or whose clean
   copy is damaged is rebuilt from its stored raw snapshot instead.
2. Stage. Each file's clean contract is applied into staging. A file whose rows did not change (upstream often
   republishes one with only a new build time) is not rewritten; only its manifest record is refreshed.
3. Publish. Only if every file of the dataset passed are its staged files moved into raw/ (for `raw_history: all`),
   set_aside/, and clean/, file by file.

A dataset that fails to fetch or pass its contract leaves its raw/, clean/ and set_aside/ untouched. A failure while
publishing can leave some of its files published; the next run finishes the rest. Either way the other datasets still
run, and the run ends with UpdateFailed and is recorded as failed in runs.jsonl. A dry run and a held lock record nothing.
"""

from __future__ import annotations

import concurrent.futures as concurrent_futures
import dataclasses
import hashlib
import logging
import re
import shutil
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal, NamedTuple, TypedDict

import polars as pl

from .catalog import Catalog, Dataset
from .contract import ContractError, apply_clean_contract, count_key_violations, dataset_clean_contract
from .source import SourceError, UpstreamFile, UpstreamListing, UpstreamSource
from .store import (
    LakeStore,
    compute_file_sha256,
    format_utc_iso,
    recover_interrupted_core_publish,
    recover_interrupted_features_publish,
    recover_interrupted_projections_publish,
    replace_with_retry,
    utc_now,
)

logger = logging.getLogger("nfl_lake")
MAX_LISTING_WAITS_PER_RUN = 2
LISTING_RECHECKS_PER_DATASET = 1 + MAX_LISTING_WAITS_PER_RUN
# PanicException is not an Exception subclass.
UNREADABLE_PARQUET_ERRORS = (pl.exceptions.PolarsError, pl.exceptions.PanicException, OSError)
_REPAIR_ADVICE = "run update to rebuild it"
_OLD_SNAPSHOT_ADVICE = "if it is not the newest snapshot of its file, delete it; update replaces the newest"


class ListingMismatch(SourceError):
    """The file that was fetched is not the one the listing describes: its size or checksum differs.

    The usual cause is that upstream replaced the file after the listing was made, so the run lists again
    before it gives up.
    """


class UpdateFailed(Exception):
    """`published_file_count` is how many clean files were replaced during the run (0 if none published)."""

    def __init__(self, errors: list[str], published_file_count: int = 0, summary: UpdateSummary | None = None):
        super().__init__("; ".join(errors))
        self.errors = errors
        self.published_file_count = published_file_count
        self.summary = summary


@dataclass(frozen=True)
class IngestTarget:
    dataset: Dataset
    upstream_file: UpstreamFile
    season: int | None

    @property
    def file_id(self) -> str:
        return f"{self.dataset.name}/{self.upstream_file.filename}"


class RawFileMetadata(TypedDict):
    raw_sha256: str | None
    raw_size: int
    raw_path: str | None
    upstream_updated_at: str
    upstream_built_at: str | None


@dataclass(frozen=True)
class FetchedRawFile:
    """One upstream file downloaded into staging and verified intact."""

    staged_path: Path
    raw_metadata: RawFileMetadata


@dataclass(frozen=True)
class StagedCleanFile:
    """One target ready to publish. `staged_clean_path` is None when only upstream metadata changed."""

    target: IngestTarget
    staged_clean_path: Path | None
    staged_set_aside_path: Path | None
    raw_snapshot_to_publish: Path | None
    manifest_entry: dict
    notes: list[str]


@dataclass
class UpdateSummary:
    """Counts, file ids, and notes from `run_update`. When `dry_run` is True, `fetched_file_ids` and `published_file_ids` list what a real run would fetch and publish, and `plan_errors` reports datasets that could not be planned."""

    run_id: str
    dry_run: bool = False
    target_file_count: int = 0
    dataset_count: int = 0
    fetched_file_ids: list[str] = field(default_factory=list)
    published_file_ids: list[str] = field(default_factory=list)
    skipped_file_count: int = 0
    refreshed_file_ids: list[str] = field(default_factory=list)
    bytes_fetched: int = 0
    set_aside_rows_by_file: dict[str, int] = field(default_factory=dict)
    dropped_duplicate_rows_by_file: dict[str, int] = field(default_factory=dict)
    resolved_key_conflicts_by_file: dict[str, int] = field(default_factory=dict)
    notes: list[str] = field(default_factory=list)
    plan_errors: list[str] = field(default_factory=list)
    listing_waits: int = 0

    @property
    def refreshed_file_count(self) -> int:
        return len(self.refreshed_file_ids)


class VerificationResult(NamedTuple):
    checked_file_count: int
    errors: list[str]


@dataclass(frozen=True)
class DatasetStatus:
    dataset_name: str
    file_count: int
    season_span: str
    row_count: int
    set_aside_row_count: int
    latest_upstream_updated_at: str
    latest_published_at: str
    latest_refreshed_at: str | None = None


class LakeStatus(NamedTuple):
    datasets: list[DatasetStatus]
    last_run: dict | None


class TargetDiskIntegrity(NamedTuple):
    published_files_exist: bool
    has_stored_raw: bool
    damaged_raw_path: Path | None = None


TargetAction = Literal["skip", "rebuild_from_raw", "fetch"]


class _HashingWriter:
    """File wrapper that computes SHA-256 while Polars streams Parquet bytes to disk."""

    def __init__(self, file_handle) -> None:
        self._file_handle = file_handle
        self.hasher = hashlib.sha256()

    def write(self, data: bytes | memoryview) -> int:
        self.hasher.update(data)
        return self._file_handle.write(data)

    def flush(self) -> None:
        self._file_handle.flush()


def _write_parquet_and_sha256(frame: pl.DataFrame, dest_path: Path) -> str:
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    with open(dest_path, "wb") as file_handle:
        writer = _HashingWriter(file_handle)
        frame.write_parquet(writer, compression="zstd")
    return writer.hasher.hexdigest()


def format_name_sample(names: list[str], limit: int = 5) -> str:
    return ", ".join(names[:limit]) + (f" and {len(names) - limit} more" if len(names) > limit else "")


def plan_ingest_targets(
    catalog: Catalog,
    listing: UpstreamListing,
    ingest_manifest: dict[str, dict],
    dataset_names: list[str] | None,
    season_filter: set[int] | None,
) -> tuple[list[IngestTarget], list[str]]:
    """Match upstream files to catalog datasets. A dataset with nothing to match is an error, not a skip."""
    targets: list[IngestTarget] = []
    errors: list[str] = []
    for dataset in catalog.select_datasets(dataset_names):
        release_files = listing.get(dataset.release)
        if release_files is None:
            errors.append(f"{dataset.name}: upstream has no release named {dataset.release!r}")
            continue
        matched_files: list[tuple[UpstreamFile, int | None]] = []
        for upstream_file in release_files.values():
            is_match, season = dataset.match_filename(upstream_file.filename)
            if is_match and (
                season is None
                or (season >= dataset.min_season and (dataset.max_season is None or season <= dataset.max_season))
            ):
                matched_files.append((upstream_file, season))
        if not matched_files:
            errors.append(
                f"{dataset.name}: no upstream file matches {dataset.file_pattern!r} in release {dataset.release!r}"
            )
            continue
        selected_filenames = {upstream_file.filename for upstream_file, _ in matched_files}
        published_filenames = sorted(
            manifest_entry["filename"]
            for manifest_entry in ingest_manifest.values()
            if manifest_entry["dataset"] == dataset.name
        )
        missing_upstream_filenames = [name for name in published_filenames if name not in release_files]
        if missing_upstream_filenames:
            errors.append(f"{dataset.name}: upstream no longer lists {format_name_sample(missing_upstream_filenames)}")
            continue
        deselected_published_filenames = [
            name for name in published_filenames if name in release_files and name not in selected_filenames
        ]
        if deselected_published_filenames:
            errors.append(
                f"{dataset.name}: {format_name_sample(deselected_published_filenames)} is published but the catalog "
                "no longer selects it (its seasons or file_pattern changed); restore the catalog entry, or delete the "
                "file from clean/ and set_aside/ and its entry from manifest/ingest_manifest.json"
            )
            continue
        for upstream_file, season in sorted(matched_files, key=lambda pair: pair[0].filename):
            if season_filter and season is not None and season not in season_filter:
                continue
            targets.append(IngestTarget(dataset, upstream_file, season))
    if not errors:
        if not targets:
            errors.append("nothing to update: no upstream file matches the datasets and seasons selected")
        elif season_filter and not any(target.season is not None for target in targets):
            errors.append("nothing to update: no seasonal upstream file matches --seasons")
            targets = []
    return targets, errors


def _upstream_changed(target: IngestTarget, published_entry: dict) -> bool:
    if target.upstream_file.sha256:
        return published_entry["raw_sha256"] != target.upstream_file.sha256
    return (published_entry["raw_size"], published_entry["upstream_updated_at"]) != (
        target.upstream_file.size_bytes,
        target.upstream_file.upstream_updated_at,
    )


def _file_matches_sha256(file_path: Path, expected_sha256: str | None) -> bool:
    if not expected_sha256 or not file_path.exists():
        return False
    try:
        return compute_file_sha256(file_path) == expected_sha256
    except OSError:
        return False


def _is_valid_raw_snapshot(raw_path: Path) -> bool:
    """Verify a stored raw snapshot against the 12-hex checksum in its name and Parquet footer readability.

    Metadata-only upstream refreshes update `raw_sha256` in ingest_manifest.json without writing a second raw file,
    so raw snapshots are always checked against the checksum embedded in their own filename.
    """
    if not raw_path.exists():
        return False
    _, separator, named_checksum = raw_path.stem.rpartition("_")
    if not separator or not re.fullmatch("[0-9a-f]{12}", named_checksum):
        return False
    try:
        if compute_file_sha256(raw_path)[:12] != named_checksum:
            return False
        pl.read_parquet_metadata(raw_path)
    except UNREADABLE_PARQUET_ERRORS:
        return False
    return True


def _has_stored_raw(published_entry: dict | None, lake: LakeStore) -> bool:
    return bool(
        published_entry
        and published_entry.get("raw_path")
        and _is_valid_raw_snapshot(lake.root_dir / published_entry["raw_path"])
    )


def _probe_target_files(published_entry: dict | None, lake: LakeStore) -> TargetDiskIntegrity:
    """Single upfront disk probe for one target so planning and staging decisions stay pure."""
    if published_entry is None:
        return TargetDiskIntegrity(published_files_exist=False, has_stored_raw=False)
    dataset_name, filename = published_entry["dataset"], published_entry["filename"]
    clean_path = lake.clean_file_path(dataset_name, filename)
    set_aside_path = lake.set_aside_file_path(dataset_name, filename)
    clean_ok = _file_matches_sha256(clean_path, published_entry.get("clean_sha256"))
    expects_set_aside = bool(published_entry["set_aside_rows"] or published_entry.get("set_aside_sha256"))
    set_aside_ok = (not expects_set_aside and not set_aside_path.exists()) or (
        expects_set_aside and _file_matches_sha256(set_aside_path, published_entry.get("set_aside_sha256"))
    )
    raw_rel = published_entry.get("raw_path")
    raw_path = (lake.root_dir / raw_rel) if raw_rel else None
    raw_ok = bool(raw_path and _is_valid_raw_snapshot(raw_path))
    damaged_raw = raw_path if (raw_path is not None and raw_path.exists() and not raw_ok) else None
    return TargetDiskIntegrity(
        published_files_exist=clean_ok and set_aside_ok,
        has_stored_raw=raw_ok,
        damaged_raw_path=damaged_raw,
    )


def _decide_target_action(
    target: IngestTarget,
    published_entry: dict | None,
    disk_integrity: TargetDiskIntegrity,
) -> TargetAction:
    if published_entry is None or _upstream_changed(target, published_entry):
        return "fetch"
    needs_republish = (
        not disk_integrity.published_files_exist
        or published_entry["contract"] != dataset_clean_contract(target.dataset)
        or (target.dataset.raw_history == "all" and not disk_integrity.has_stored_raw)
    )
    if not needs_republish:
        return "skip"
    return "rebuild_from_raw" if disk_integrity.has_stored_raw else "fetch"


def _fetch_one_target(
    source: UpstreamSource,
    lake: LakeStore,
    target: IngestTarget,
    staging_dir: Path,
) -> FetchedRawFile:
    """Runs in a worker thread. Shared parent folders already exist; see _fetch_targets."""
    staged_raw_path = staging_dir / "raw" / target.dataset.name / target.upstream_file.filename
    downloaded = source.fetch(target.upstream_file, staged_raw_path)
    if downloaded.size_bytes != target.upstream_file.size_bytes:
        raise ListingMismatch(
            f"downloaded {downloaded.size_bytes} bytes but upstream lists {target.upstream_file.size_bytes}"
        )
    if target.upstream_file.sha256 and downloaded.sha256 != target.upstream_file.sha256:
        raise ListingMismatch("checksum differs from the one upstream publishes")
    try:
        parquet_kv_metadata = pl.read_parquet_metadata(staged_raw_path)
    except UNREADABLE_PARQUET_ERRORS as error:
        raise SourceError(f"not a readable Parquet file ({error})") from error
    raw_path_rel = (
        lake.relative_posix_path(
            lake.raw_file_path(
                target.dataset.name,
                target.upstream_file.filename,
                target.upstream_file.upstream_updated_at,
                downloaded.sha256,
            )
        )
        if target.dataset.raw_history == "all"
        else None
    )
    return FetchedRawFile(
        staged_path=staged_raw_path,
        raw_metadata=RawFileMetadata(
            raw_sha256=downloaded.sha256,
            raw_size=downloaded.size_bytes,
            raw_path=raw_path_rel,
            upstream_updated_at=target.upstream_file.upstream_updated_at,
            upstream_built_at=parquet_kv_metadata.get("nflverse_timestamp"),
        ),
    )


def _fetch_targets(
    source: UpstreamSource,
    lake: LakeStore,
    targets_to_fetch: list[IngestTarget],
    staging_dir: Path,
    summary: UpdateSummary,
    fetched_by_file_id: dict[str, FetchedRawFile],
    workers: int,
) -> tuple[list[str], list[tuple[IngestTarget, str]]]:
    """Fetch files in parallel into staging. Returns (errors, mismatched)."""
    if not targets_to_fetch:
        return [], []
    errors: list[str] = []
    mismatched: list[tuple[IngestTarget, str]] = []
    # The folders that workers share are made here: threads creating one folder at the same moment can fail on Windows.
    for dataset_name in {target.dataset.name for target in targets_to_fetch}:
        (staging_dir / "raw" / dataset_name).mkdir(parents=True, exist_ok=True)
    with concurrent_futures.ThreadPoolExecutor(workers) as executor:
        target_by_future = {
            executor.submit(_fetch_one_target, source, lake, target, staging_dir): target for target in targets_to_fetch
        }
        for future in concurrent_futures.as_completed(target_by_future):
            target = target_by_future[future]
            try:
                fetched_file = future.result()
            except ListingMismatch as mismatch:
                mismatched.append((target, str(mismatch)))
                logger.warning("listing mismatch for %s: %s", target.file_id, mismatch)
            except Exception as error:  # noqa: BLE001 - whatever stops one file is reported and the others go on
                errors.append(f"{target.file_id}: {error}")
                logger.error("fetch failed for %s: %s", target.file_id, error)
            else:
                size_bytes = fetched_file.raw_metadata["raw_size"]
                fetched_by_file_id[target.file_id] = fetched_file
                summary.fetched_file_ids.append(target.file_id)
                summary.bytes_fetched += size_bytes
                logger.info("fetched %s (%.1f MB)", target.file_id, size_bytes / 1e6)
    return errors, mismatched


def _fetch_with_rechecks(
    source: UpstreamSource,
    lake: LakeStore,
    targets: list[IngestTarget],
    targets_to_fetch: list[IngestTarget],
    staging_dir: Path,
    summary: UpdateSummary,
    workers: int,
) -> tuple[list[IngestTarget], dict[str, FetchedRawFile]]:
    """Phase 1: download changed files, listing upstream again if a file was replaced mid-run."""
    megabytes = sum(target.upstream_file.size_bytes for target in targets_to_fetch) / 1e6
    logger.info("fetching %d file(s) (%.1f MB)", len(targets_to_fetch), megabytes)
    fetched_by_file_id: dict[str, FetchedRawFile] = {}
    errors, mismatched = _fetch_targets(
        source, lake, targets_to_fetch, staging_dir, summary, fetched_by_file_id, workers
    )
    refreshed_by_file_id: dict[str, IngestTarget] = {}

    for recheck in range(LISTING_RECHECKS_PER_DATASET):
        if errors or not mismatched:
            break
        if recheck:
            if summary.listing_waits >= MAX_LISTING_WAITS_PER_RUN:
                break
            summary.listing_waits += 1
            logger.info(
                "waiting %.0fs for listing to catch up (%d file(s))", source.listing_lag_seconds, len(mismatched)
            )
            time.sleep(source.listing_lag_seconds)
        fresh_listing = source.list_files()
        relisted: list[IngestTarget] = []
        unchanged: list[tuple[IngestTarget, str]] = []
        for target, mismatch in mismatched:
            fresh_file = fresh_listing.get(target.upstream_file.release_tag, {}).get(target.upstream_file.filename)
            if fresh_file is not None and fresh_file != target.upstream_file:
                updated_target = dataclasses.replace(target, upstream_file=fresh_file)
                relisted.append(updated_target)
                refreshed_by_file_id[updated_target.file_id] = updated_target
            else:
                unchanged.append((target, mismatch))
        more_errors, mismatched_again = _fetch_targets(
            source, lake, relisted, staging_dir, summary, fetched_by_file_id, workers
        )
        errors += more_errors
        mismatched = unchanged + mismatched_again
        if not source.listing_lag_seconds:
            break

    errors += [f"{target.file_id}: {mismatch}" for target, mismatch in mismatched]
    if errors:
        raise UpdateFailed(sorted(errors))
    return [refreshed_by_file_id.get(target.file_id, target) for target in targets], fetched_by_file_id


def _is_unchanged_republish(
    target: IngestTarget,
    previous_manifest_entry: dict | None,
    contract_dict: dict,
    clean_sha256: str,
    set_aside_sha256: str | None,
    deduped_row_count: int,
    disk_integrity: TargetDiskIntegrity,
) -> bool:
    if previous_manifest_entry is None:
        return False
    every_raw_row_is_in_clean_or_set_aside = previous_manifest_entry["deduped_rows"] == deduped_row_count == 0
    return (
        previous_manifest_entry["contract"] == contract_dict
        and previous_manifest_entry["clean_sha256"] == clean_sha256
        and previous_manifest_entry.get("set_aside_sha256") == set_aside_sha256
        and every_raw_row_is_in_clean_or_set_aside
        and disk_integrity.published_files_exist
        and (target.dataset.raw_history != "all" or disk_integrity.has_stored_raw)
    )


def _stage_one_target(
    lake: LakeStore,
    target: IngestTarget,
    fetched: FetchedRawFile | None,
    previous_manifest_entry: dict | None,
    disk_integrity: TargetDiskIntegrity,
    staging_dir: Path,
    accept_schema_change: bool,
) -> StagedCleanFile:
    if fetched is not None:
        source_raw_path = fetched.staged_path
        raw_metadata = fetched.raw_metadata
        raw_snapshot_to_publish = fetched.staged_path if target.dataset.raw_history == "all" else None
    else:
        assert previous_manifest_entry is not None and previous_manifest_entry.get("raw_path")
        source_raw_path = lake.root_dir / previous_manifest_entry["raw_path"]
        raw_metadata = RawFileMetadata(
            raw_sha256=previous_manifest_entry.get("raw_sha256"),
            raw_size=previous_manifest_entry["raw_size"],
            raw_path=previous_manifest_entry.get("raw_path") if target.dataset.raw_history == "all" else None,
            upstream_updated_at=previous_manifest_entry["upstream_updated_at"],
            upstream_built_at=previous_manifest_entry.get("upstream_built_at"),
        )
        raw_snapshot_to_publish = None

    try:
        raw_frame = pl.read_parquet(source_raw_path)
    except UNREADABLE_PARQUET_ERRORS as error:
        if fetched is not None:
            advice = "the downloaded file cannot be read; skip the dataset with --skip until upstream replaces it"
        else:
            advice = f"raw file {source_raw_path} cannot be read; delete it and run update to fetch it again"
        raise ContractError(f"{advice} ({type(error).__name__})") from error

    if fetched is not None and target.dataset.raw_history != "all":
        fetched.staged_path.unlink(missing_ok=True)

    contract_result = apply_clean_contract(raw_frame, target.dataset, previous_manifest_entry, accept_schema_change)
    staged_clean_path = staging_dir / "clean" / target.dataset.name / target.upstream_file.filename
    clean_sha256 = _write_parquet_and_sha256(contract_result.clean_frame, staged_clean_path)

    staged_set_aside_path = set_aside_sha256 = None
    if contract_result.set_aside_frame is not None:
        staged_set_aside_path = staging_dir / "set_aside" / target.dataset.name / target.upstream_file.filename
        set_aside_sha256 = _write_parquet_and_sha256(contract_result.set_aside_frame, staged_set_aside_path)

    contract_dict = dataset_clean_contract(target.dataset)
    if _is_unchanged_republish(
        target,
        previous_manifest_entry,
        contract_dict,
        clean_sha256,
        set_aside_sha256,
        contract_result.deduped_row_count,
        disk_integrity,
    ):
        for staged_path in (staged_clean_path, staged_set_aside_path, raw_snapshot_to_publish):
            if staged_path is not None:
                staged_path.unlink()
        refreshed_fields = ("raw_sha256", "raw_size", "upstream_updated_at", "upstream_built_at")
        refreshed_entry = previous_manifest_entry | {
            field_name: raw_metadata[field_name] for field_name in refreshed_fields
        }
        return StagedCleanFile(target, None, None, None, refreshed_entry, [])

    manifest_entry = {
        **raw_metadata,
        "dataset": target.dataset.name,
        "filename": target.upstream_file.filename,
        "season": target.season,
        "clean_sha256": clean_sha256,
        "set_aside_sha256": set_aside_sha256,
        "clean_rows": contract_result.clean_frame.height,
        "raw_rows": contract_result.input_row_count,
        "set_aside_rows": contract_result.set_aside_row_count,
        "deduped_rows": contract_result.deduped_row_count,
        "dropped_duplicate_rows": contract_result.dropped_duplicate_row_count,
        "resolved_key_conflicts": contract_result.resolved_key_conflict_count,
        "columns": contract_result.column_schema,
        "contract": contract_dict,
    }
    return StagedCleanFile(
        target, staged_clean_path, staged_set_aside_path, raw_snapshot_to_publish, manifest_entry, contract_result.notes
    )


def _stage_clean_targets(
    lake: LakeStore,
    targets_to_stage: list[IngestTarget],
    fetched_by_file_id: dict[str, FetchedRawFile],
    ingest_manifest: dict[str, dict],
    disk_integrity_by_file_id: dict[str, TargetDiskIntegrity],
    staging_dir: Path,
    accept_schema_change: bool,
) -> list[StagedCleanFile]:
    """Phase 2: apply clean contracts into staging for every target that changed or has a new contract."""
    staged_files: list[StagedCleanFile] = []
    errors: list[str] = []
    for target in targets_to_stage:
        try:
            staged_file = _stage_one_target(
                lake,
                target,
                fetched_by_file_id.get(target.file_id),
                ingest_manifest.get(target.file_id),
                disk_integrity_by_file_id[target.file_id],
                staging_dir,
                accept_schema_change,
            )
            staged_files.append(staged_file)
            if staged_file.staged_clean_path is None:
                logger.info("unchanged data %s (upstream metadata refreshed)", target.file_id)
            else:
                logger.info("staged %s (%d rows)", target.file_id, staged_file.manifest_entry["clean_rows"])
        except ContractError as error:
            errors.append(f"{target.file_id}: {error}")
            logger.error("contract failed for %s: %s", target.file_id, error)
    if errors:
        raise UpdateFailed(errors)
    return staged_files


def _publish_staged_files(
    lake: LakeStore,
    staged_files: list[StagedCleanFile],
    ingest_manifest: dict[str, dict],
    summary: UpdateSummary,
    published_at: str,
) -> None:
    """Phase 3: move staged files into raw/ (for `raw_history: all`), set_aside/, and clean/."""
    manifest_updated = False
    try:
        for staged_file in staged_files:
            target = staged_file.target
            if staged_file.staged_clean_path is None:
                ingest_manifest[target.file_id] = {**staged_file.manifest_entry, "refreshed_at": published_at}
                manifest_updated = True
                summary.refreshed_file_ids.append(target.file_id)
                continue
            if staged_file.raw_snapshot_to_publish is not None:
                final_raw_path = lake.root_dir / staged_file.manifest_entry["raw_path"]
                final_raw_path.parent.mkdir(parents=True, exist_ok=True)
                replace_with_retry(staged_file.raw_snapshot_to_publish, final_raw_path)
            final_set_aside_path = lake.set_aside_file_path(target.dataset.name, target.upstream_file.filename)
            set_aside_backup_path = final_set_aside_path.with_suffix(".parquet.prev")
            set_aside_backup_path.unlink(missing_ok=True)
            if final_set_aside_path.exists():
                replace_with_retry(final_set_aside_path, set_aside_backup_path)
            final_clean_path = lake.clean_file_path(target.dataset.name, target.upstream_file.filename)
            final_clean_path.parent.mkdir(parents=True, exist_ok=True)
            try:
                if staged_file.staged_set_aside_path:
                    final_set_aside_path.parent.mkdir(parents=True, exist_ok=True)
                    replace_with_retry(staged_file.staged_set_aside_path, final_set_aside_path)
                replace_with_retry(staged_file.staged_clean_path, final_clean_path)
            except OSError:
                final_set_aside_path.unlink(missing_ok=True)
                if set_aside_backup_path.exists():
                    replace_with_retry(set_aside_backup_path, final_set_aside_path)
                raise
            set_aside_backup_path.unlink(missing_ok=True)
            ingest_manifest[target.file_id] = {
                **staged_file.manifest_entry,
                "published_at": published_at,
                "run_id": summary.run_id,
            }
            manifest_updated = True
            summary.published_file_ids.append(target.file_id)
            if staged_file.manifest_entry["set_aside_rows"]:
                summary.set_aside_rows_by_file[target.file_id] = staged_file.manifest_entry["set_aside_rows"]
            if staged_file.manifest_entry["dropped_duplicate_rows"]:
                summary.dropped_duplicate_rows_by_file[target.file_id] = staged_file.manifest_entry[
                    "dropped_duplicate_rows"
                ]
            if staged_file.manifest_entry["resolved_key_conflicts"]:
                summary.resolved_key_conflicts_by_file[target.file_id] = staged_file.manifest_entry[
                    "resolved_key_conflicts"
                ]
            summary.notes += [f"{target.file_id}: {note}" for note in staged_file.notes]
    finally:
        if manifest_updated:
            lake.save_ingest_manifest(ingest_manifest)


def _note_damage(summary: UpdateSummary, message: str) -> None:
    """Damage found on disk is logged and kept in the run's notes, which the summary prints and runs.jsonl records."""
    logger.warning("%s", message)
    summary.notes.append(message)


def _execute_update(
    catalog: Catalog,
    source: UpstreamSource,
    lake: LakeStore,
    summary: UpdateSummary,
    staging_dir: Path,
    dataset_names: list[str] | None,
    season_filter: set[int] | None,
    accept_schema_change: bool,
    workers: int,
) -> None:
    listing = source.list_files()
    ingest_manifest = lake.load_ingest_manifest()
    targets, summary.plan_errors = plan_ingest_targets(catalog, listing, ingest_manifest, dataset_names, season_filter)
    summary.target_file_count = len(targets)
    summary.dataset_count = len({target.dataset.name for target in targets})

    disk_integrity_by_file_id = {
        target.file_id: _probe_target_files(ingest_manifest.get(target.file_id), lake) for target in targets
    }
    action_by_file_id = {
        target.file_id: _decide_target_action(
            target, ingest_manifest.get(target.file_id), disk_integrity_by_file_id[target.file_id]
        )
        for target in targets
    }

    if summary.dry_run:
        targets_to_fetch = [target for target in targets if action_by_file_id[target.file_id] == "fetch"]
        summary.fetched_file_ids = sorted(target.file_id for target in targets_to_fetch)
        summary.published_file_ids = sorted(
            target.file_id for target in targets if action_by_file_id[target.file_id] != "skip"
        )
        summary.bytes_fetched = sum(target.upstream_file.size_bytes for target in targets_to_fetch)
        summary.skipped_file_count = len(targets) - len(summary.published_file_ids)
        return

    targets_by_dataset: dict[str, list[IngestTarget]] = {}
    for target in targets:
        targets_by_dataset.setdefault(target.dataset.name, []).append(target)

    errors = list(summary.plan_errors)
    for dataset_name, dataset_targets in targets_by_dataset.items():
        dataset_to_fetch = [target for target in dataset_targets if action_by_file_id[target.file_id] == "fetch"]
        dataset_to_stage = [target for target in dataset_targets if action_by_file_id[target.file_id] != "skip"]
        dataset_staging = staging_dir / dataset_name
        try:
            for target in dataset_to_stage:
                if ingest_manifest.get(target.file_id) is not None and not (
                    disk_integrity_by_file_id[target.file_id].published_files_exist
                ):
                    _note_damage(
                        summary,
                        f"{target.file_id}: the published clean or set-aside file was missing or did not match "
                        "its recorded checksum; rebuilding it",
                    )
            if dataset_to_fetch:
                dataset_to_stage, fetched_by_file_id = _fetch_with_rechecks(
                    source, lake, dataset_to_stage, dataset_to_fetch, dataset_staging, summary, workers
                )
            else:
                fetched_by_file_id = {}
            staged_files = _stage_clean_targets(
                lake,
                dataset_to_stage,
                fetched_by_file_id,
                ingest_manifest,
                disk_integrity_by_file_id,
                dataset_staging,
                accept_schema_change,
            )
            for target in dataset_to_fetch:
                damaged_raw_path = disk_integrity_by_file_id[target.file_id].damaged_raw_path
                if damaged_raw_path is not None and damaged_raw_path.exists():
                    quarantine_path = lake.quarantine_dir / damaged_raw_path.relative_to(lake.root_dir)
                    quarantine_path.parent.mkdir(parents=True, exist_ok=True)
                    replace_with_retry(damaged_raw_path, quarantine_path)
                    _note_damage(
                        summary,
                        f"{target.file_id}: its raw snapshot did not match the checksum in its name; moved to "
                        f"{lake.relative_posix_path(quarantine_path)} and fetched again",
                    )
            if staged_files:
                _publish_staged_files(lake, staged_files, ingest_manifest, summary, format_utc_iso(utc_now()))
            summary.skipped_file_count += len(dataset_targets) - len(dataset_to_stage)
        except UpdateFailed as dataset_failure:
            errors += dataset_failure.errors
        except (SourceError, OSError) as error:
            errors.append(f"{dataset_name}: {error}")
        finally:
            shutil.rmtree(dataset_staging, ignore_errors=True)

    summary.fetched_file_ids.sort()
    summary.published_file_ids.sort()
    summary.refreshed_file_ids.sort()
    if errors:
        raise UpdateFailed(errors, published_file_count=len(summary.published_file_ids), summary=summary)


def run_update(
    catalog: Catalog,
    source: UpstreamSource,
    lake: LakeStore,
    *,
    dataset_names: list[str] | None = None,
    season_filter: set[int] | None = None,
    accept_schema_change: bool = False,
    dry_run: bool = False,
    workers: int = 8,
) -> UpdateSummary:
    started_at = utc_now()
    summary = UpdateSummary(run_id=f"run_{started_at:%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:4]}", dry_run=dry_run)
    staging_dir = lake.staging_dir / summary.run_id

    def execute() -> None:
        _execute_update(
            catalog, source, lake, summary, staging_dir, dataset_names, season_filter, accept_schema_change, workers
        )

    def record_run(run_status: str, errors: list[str]) -> None:
        lake.append_run_record(
            {
                "run_id": summary.run_id,
                "status": run_status,
                "errors": errors,
                "started_at": format_utc_iso(started_at),
                "finished_at": format_utc_iso(utc_now()),
                "datasets": dataset_names,
                "seasons": sorted(season_filter) if season_filter else None,
                "targeted": summary.target_file_count,
                "fetched": len(summary.fetched_file_ids),
                "published": len(summary.published_file_ids),
                "published_files": sorted(summary.published_file_ids),
                "skipped": summary.skipped_file_count,
                "refreshed": summary.refreshed_file_count,
                "refreshed_files": sorted(summary.refreshed_file_ids),
                "bytes_fetched": summary.bytes_fetched,
                "set_aside_rows": sum(summary.set_aside_rows_by_file.values()),
                "set_aside_rows_by_file": dict(sorted(summary.set_aside_rows_by_file.items())),
                "dropped_duplicate_rows": sum(summary.dropped_duplicate_rows_by_file.values()),
                "resolved_key_conflicts": sum(summary.resolved_key_conflicts_by_file.values()),
                "notes": summary.notes,
            }
        )

    if dry_run:
        execute()
        return summary

    with lake.acquire_lock() as lock_note:
        if lock_note is not None:
            summary.notes.append(lock_note)
        try:
            core_recovery_note = recover_interrupted_core_publish(lake)
            if core_recovery_note is not None:
                summary.notes.append(core_recovery_note)
        except OSError as error:
            _note_damage(
                summary,
                f"{lake.core_backup_dir} could not be moved back to {lake.core_dir} ({error.strerror or error}); "
                "close any program using a file in it and run build-core",
            )
        try:
            features_recovery_note = recover_interrupted_features_publish(lake)
            if features_recovery_note is not None:
                summary.notes.append(features_recovery_note)
        except OSError as error:
            _note_damage(
                summary,
                f"{lake.features_backup_dir} could not be moved back to {lake.features_dir} "
                f"({error.strerror or error}); close any program using a file in it and run build-features",
            )
        try:
            projections_recovery_note = recover_interrupted_projections_publish(lake)
            if projections_recovery_note is not None:
                summary.notes.append(projections_recovery_note)
        except OSError as error:
            _note_damage(
                summary,
                f"{lake.projections_backup_dir} could not be moved back to {lake.projections_dir} "
                f"({error.strerror or error}); close any program using a file in it and run build-projections",
            )
        shutil.rmtree(lake.staging_dir, ignore_errors=True)
        try:
            execute()
        except UpdateFailed as error:
            record_run("failed", error.errors)
            raise
        except SourceError as error:
            summary.fetched_file_ids.sort()
            summary.published_file_ids.sort()
            summary.refreshed_file_ids.sort()
            record_run("failed", [str(error)])
            raise
        except Exception as error:
            summary.fetched_file_ids.sort()
            summary.published_file_ids.sort()
            summary.refreshed_file_ids.sort()
            errors = [f"{type(error).__name__}: {error}"]
            record_run("failed", errors)
            raise UpdateFailed(errors, published_file_count=len(summary.published_file_ids), summary=summary) from error
        else:
            record_run("ok", [])
        finally:
            shutil.rmtree(lake.staging_dir, ignore_errors=True)
    return summary


def _verify_file_checksum(file_path: Path, expected_sha256: str, label: str, errors: list[str]) -> None:
    try:
        actual_sha256 = compute_file_sha256(file_path)
    except OSError as error:
        errors.append(f"{label} cannot be read ({type(error).__name__}); {_REPAIR_ADVICE}")
        return
    if actual_sha256 != expected_sha256:
        errors.append(f"{label} no longer matches its recorded checksum; {_REPAIR_ADVICE}")


def verify_lake(
    catalog: Catalog,
    lake: LakeStore,
    dataset_names: list[str] | None = None,
    deep: bool = False,
) -> VerificationResult:
    """Re-check every published clean file against its contract, and with `deep` re-hash clean files, set-aside
    files, and every raw snapshot of the selected datasets."""
    ingest_manifest = lake.load_ingest_manifest()
    selected_datasets_by_name = {dataset.name: dataset for dataset in catalog.select_datasets(dataset_names)}
    checked_file_count = 0
    errors: list[str] = []
    expected_clean_by_dataset: dict[str, set[str]] = {}
    expected_set_aside_by_dataset: dict[str, set[str]] = {}
    for file_id, published_entry in sorted(ingest_manifest.items()):
        expected_clean_by_dataset.setdefault(published_entry["dataset"], set()).add(published_entry["filename"])
        if published_entry["set_aside_rows"] or published_entry.get("set_aside_sha256"):
            expected_set_aside_by_dataset.setdefault(published_entry["dataset"], set()).add(published_entry["filename"])
        dataset = selected_datasets_by_name.get(published_entry["dataset"])
        if dataset is None:
            if dataset_names is None:
                errors.append(
                    f"{file_id}: published, but dataset {published_entry['dataset']} is not in the catalog; restore "
                    "the entry, or delete the dataset's folders under clean/, set_aside/ and raw/ and its entries "
                    "in manifest/ingest_manifest.json"
                )
            continue
        checked_file_count += 1
        clean_path = lake.clean_file_path(dataset.name, published_entry["filename"])
        if not clean_path.exists():
            errors.append(f"{file_id}: clean file is missing")
        elif published_entry["contract"] != dataset_clean_contract(dataset):
            errors.append(f"{file_id}: published under an older contract; run update to republish it")
        else:
            try:
                key_frame = pl.read_parquet(clean_path, columns=dataset.key)
            except UNREADABLE_PARQUET_ERRORS as error:
                errors.append(f"{file_id}: clean file cannot be read ({type(error).__name__}); {_REPAIR_ADVICE}")
            else:
                if key_frame.height != published_entry["clean_rows"]:
                    errors.append(
                        f"{file_id}: has {key_frame.height} rows but {published_entry['clean_rows']} were published"
                    )
                violations = count_key_violations(key_frame, dataset.key)
                if violations.null_key_rows or violations.duplicate_key_rows:
                    errors.append(
                        f"{file_id}: {violations.null_key_rows} row(s) with a null key, "
                        f"{violations.duplicate_key_rows} row(s) repeating a key"
                    )
                if deep:
                    _verify_file_checksum(clean_path, published_entry["clean_sha256"], f"{file_id}: clean file", errors)
        set_aside_path = lake.set_aside_file_path(dataset.name, published_entry["filename"])
        recorded_set_aside_sha256 = published_entry.get("set_aside_sha256")
        if (published_entry["set_aside_rows"] or recorded_set_aside_sha256) and not set_aside_path.exists():
            errors.append(f"{file_id}: set-aside file is missing; run update to rebuild it")
        elif deep and recorded_set_aside_sha256:
            _verify_file_checksum(set_aside_path, recorded_set_aside_sha256, f"{file_id}: set-aside file", errors)
        if deep and published_entry.get("raw_path") and not _has_stored_raw(published_entry, lake):
            errors.append(f"{file_id}: raw file {published_entry['raw_path']} is missing or damaged")
    for folder, expected_by_dataset, label in (
        (lake.clean_dir, expected_clean_by_dataset, "clean"),
        (lake.set_aside_dir, expected_set_aside_by_dataset, "set-aside"),
    ):
        candidate_dirs = (
            [path for path in sorted(folder.iterdir()) if path.is_dir()]
            if dataset_names is None and folder.exists()
            else [folder / dataset_name for dataset_name in selected_datasets_by_name]
        )
        for dataset_dir in candidate_dirs:
            expected_names = expected_by_dataset.get(dataset_dir.name, set())
            for disk_path in sorted(dataset_dir.glob("*.parquet")):
                if disk_path.name not in expected_names:
                    errors.append(f"{dataset_dir.name}/{disk_path.name}: untracked {label} file on disk")
    if deep:
        for dataset_name in selected_datasets_by_name:
            for raw_path in sorted((lake.raw_dir / dataset_name).glob("*/*")):
                if not raw_path.is_file():
                    continue
                _, separator, named_checksum = raw_path.stem.rpartition("_")
                if not separator or not re.fullmatch("[0-9a-f]{12}", named_checksum):
                    continue  # not a snapshot: a file the lake did not write, such as desktop.ini
                try:
                    actual_prefix = compute_file_sha256(raw_path)[:12]
                except OSError as error:
                    errors.append(
                        f"raw file {lake.relative_posix_path(raw_path)} cannot be read ({type(error).__name__})"
                    )
                    continue
                if actual_prefix != named_checksum:
                    errors.append(
                        f"raw file {lake.relative_posix_path(raw_path)} no longer matches the checksum in its name; "
                        f"{_OLD_SNAPSHOT_ADVICE}"
                    )
    if not checked_file_count and not errors:
        errors.append("nothing is published for the datasets selected, so nothing was verified")
    return VerificationResult(checked_file_count=checked_file_count, errors=errors)


def get_lake_status(catalog: Catalog, lake: LakeStore) -> LakeStatus:
    """Per-dataset totals of what is published, and the last run record.

    `season_span` is first-last, with a trailing * when a season inside that range is not published.
    """
    ingest_manifest = lake.load_ingest_manifest()
    run_records = lake.load_run_records()
    entries_by_dataset: dict[str, list[dict]] = {}
    for entry in ingest_manifest.values():
        entries_by_dataset.setdefault(entry["dataset"], []).append(entry)

    dataset_summaries: list[DatasetStatus] = []
    for dataset in catalog.select_datasets():
        dataset_entries = entries_by_dataset.get(dataset.name, [])
        seasons = sorted(entry["season"] for entry in dataset_entries if entry["season"] is not None)
        season_span = f"{seasons[0]}-{seasons[-1]}" if seasons else "-"
        if seasons and len(seasons) <= seasons[-1] - seasons[0]:
            season_span += "*"
        dataset_summaries.append(
            DatasetStatus(
                dataset_name=dataset.name,
                file_count=len(dataset_entries),
                season_span=season_span,
                row_count=sum(entry["clean_rows"] for entry in dataset_entries),
                set_aside_row_count=sum(entry["set_aside_rows"] for entry in dataset_entries),
                latest_upstream_updated_at=max(
                    (entry["upstream_updated_at"] for entry in dataset_entries), default="-"
                ),
                latest_published_at=max((entry["published_at"] for entry in dataset_entries), default="-"),
                latest_refreshed_at=max(
                    (entry["refreshed_at"] for entry in dataset_entries if entry.get("refreshed_at")),
                    default=None,
                ),
            )
        )
    return LakeStatus(datasets=dataset_summaries, last_run=(run_records[-1] if run_records else None))
