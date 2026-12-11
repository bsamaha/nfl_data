"""Atomic hourly Hive-partitioned Zstd Parquet compaction for Bronze market streams."""

from __future__ import annotations

import re
import shutil
import uuid
from collections import defaultdict
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import polars as pl

from nfl_lake.bronze.streams.config import ensure_utc
from nfl_lake.bronze.streams.spool import StreamSpool
from nfl_lake.platform.store import LakeStore, replace_with_retry, utc_now

_SAFE_SOURCE_PATTERN = re.compile(r"^[A-Za-z0-9_-]+$")
_UTC_HOUR_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}$")
_EPHEMERAL_STATE_RETENTION = timedelta(hours=24)

OBSERVATIONS_SCHEMA = {
    "observation_id": pl.String,
    "cycle_id": pl.String,
    "source_name": pl.String,
    "endpoint_name": pl.String,
    "job_name": pl.String,
    "request_url": pl.String,
    "request_key": pl.String,
    "captured_at_utc": pl.Datetime("us", "UTC"),
    "utc_hour": pl.String,
    "http_status": pl.Int32,
    "not_modified": pl.Boolean,
    "payload_sha256": pl.String,
    "previous_sha256": pl.String,
    "wire_bytes": pl.Int64,
    "raw_byte_length": pl.Int64,
    "elapsed_ms": pl.Float64,
    "completeness_status": pl.String,
    "completeness_detail": pl.String,
    "item_count": pl.Int64,
    "schema_fingerprint": pl.String,
    "etag": pl.String,
    "last_modified": pl.String,
}

BLOBS_SCHEMA = {
    "payload_sha256": pl.String,
    "raw_byte_length": pl.Int64,
    "zstd_byte_length": pl.Int64,
    "first_seen_utc": pl.Datetime("us", "UTC"),
    "utc_hour": pl.String,
    "source_name": pl.String,
    "endpoint_name": pl.String,
    "payload_zstd": pl.Binary,
}

CYCLES_SCHEMA = {
    "cycle_id": pl.String,
    "source_name": pl.String,
    "job_name": pl.String,
    "started_at_utc": pl.Datetime("us", "UTC"),
    "finished_at_utc": pl.Datetime("us", "UTC"),
    "utc_hour": pl.String,
    "cycle_status": pl.String,
    "request_count": pl.Int64,
    "ok_count": pl.Int64,
    "not_modified_count": pl.Int64,
    "error_count": pl.Int64,
    "total_wire_bytes": pl.Int64,
    "completeness_status": pl.String,
    "detail": pl.String,
}

BACKFILL_SCHEMA = {
    "backfill_id": pl.String,
    "source_name": pl.String,
    "entity_key": pl.String,
    "endpoint_name": pl.String,
    "window_start_utc": pl.Datetime("us", "UTC"),
    "window_end_utc": pl.Datetime("us", "UTC"),
    "captured_at_utc": pl.Datetime("us", "UTC"),
    "utc_hour": pl.String,
    "payload_sha256": pl.String,
    "completeness_status": pl.String,
    "item_count": pl.Int64,
    "cursor_value": pl.String,
}

DLQ_SCHEMA = {
    "dlq_id": pl.String,
    "cycle_id": pl.String,
    "source_name": pl.String,
    "endpoint_name": pl.String,
    "request_url": pl.String,
    "captured_at_utc": pl.Datetime("us", "UTC"),
    "utc_hour": pl.String,
    "error_kind": pl.String,
    "http_status": pl.Int32,
    "error_message": pl.String,
    "body_snippet": pl.String,
}

DRIFT_SCHEMA = {
    "drift_id": pl.String,
    "cycle_id": pl.String,
    "source_name": pl.String,
    "endpoint_name": pl.String,
    "detected_at_utc": pl.Datetime("us", "UTC"),
    "utc_hour": pl.String,
    "previous_fingerprint": pl.String,
    "current_fingerprint": pl.String,
    "added_paths_json": pl.String,
    "removed_paths_json": pl.String,
    "type_changes_json": pl.String,
}


@dataclass(frozen=True)
class CompactionSummary:
    """Summary of one Bronze market spool compaction run."""

    run_id: str
    cutoff_hour: str
    include_open_hour: bool
    compacted_hours: tuple[str, ...]
    table_row_counts: dict[str, int]
    written_files: tuple[str, ...]
    unlinked_blobs: int


def _partition_rel_path(table_name: str, source_name: str, utc_hour: str, run_id: str) -> Path:
    if not _SAFE_SOURCE_PATTERN.fullmatch(source_name):
        raise ValueError(f"invalid source_name for Hive partition: {source_name!r}")
    if not _UTC_HOUR_PATTERN.fullmatch(utc_hour):
        raise ValueError(f"invalid utc_hour for Hive partition: {utc_hour!r}")
    date_part = utc_hour[:10]
    hour_part = utc_hour[11:13]
    return Path(table_name) / f"source={source_name}" / f"dt={date_part}" / f"hr={hour_part}" / f"part_{run_id}.parquet"


def _group_by_partition[RowT](
    rows: Sequence[RowT],
    key_fn: Callable[[RowT], tuple[str, str]],
) -> dict[tuple[str, str], list[RowT]]:
    grouped: dict[tuple[str, str], list[RowT]] = defaultdict(list)
    for row in rows:
        grouped[key_fn(row)].append(row)
    return dict(grouped)


def _stage_partition_parquet(
    *,
    run_staging_dir: Path,
    table_name: str,
    source_name: str,
    utc_hour: str,
    run_id: str,
    records: list[dict[str, object]],
    schema: dict[str, pl.DataType],
) -> tuple[Path, Path]:
    rel_path = _partition_rel_path(table_name, source_name, utc_hour, run_id)
    staged_path = run_staging_dir / "bronze" / "markets" / rel_path
    staged_path.parent.mkdir(parents=True, exist_ok=True)
    frame = pl.DataFrame(records, schema=schema)
    frame.write_parquet(staged_path, compression="zstd")
    return staged_path, rel_path


def compact_market_spool(
    lake: LakeStore,
    *,
    include_open_hour: bool = False,
    now_utc: datetime | None = None,
) -> CompactionSummary:
    """Compact eligible closed UTC hours from the SQLite spool into Zstd Hive-partitioned Parquet."""
    if lake.read_only:
        raise PermissionError(f"{lake.root_dir} is a read-only snapshot store")

    current_utc = ensure_utc(now_utc or utc_now())
    cutoff_hour = current_utc.strftime("%Y-%m-%dT%H")
    run_id = f"compact_{current_utc:%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:8]}"

    def _empty_summary() -> CompactionSummary:
        return CompactionSummary(
            run_id=run_id,
            cutoff_hour=cutoff_hour,
            include_open_hour=include_open_hour,
            compacted_hours=(),
            table_row_counts={},
            written_files=(),
            unlinked_blobs=0,
        )

    with lake.acquire_lock("compact"):
        if not lake.markets_spool_db_path.is_file():
            return _empty_summary()

        with StreamSpool(lake) as spool:
            batch = spool.load_uncompacted_batch(cutoff_hour, include_open_hour=include_open_hour)
            if batch.is_empty:
                spool.prune_ephemeral_endpoint_state(current_utc - _EPHEMERAL_STATE_RETENTION)
                return _empty_summary()

            run_staging_dir = lake.staging_dir / run_id
            staged_pairs: list[tuple[Path, Path]] = []
            compacted_hours: set[str] = set()
            table_row_counts: dict[str, int] = {}

            table_specs: tuple[tuple[str, Sequence[Any], dict[str, pl.DataType]], ...] = (
                ("observations", batch.observations, OBSERVATIONS_SCHEMA),
                ("blobs", batch.blobs, BLOBS_SCHEMA),
                ("cycles", batch.cycles, CYCLES_SCHEMA),
                ("backfill", batch.backfill, BACKFILL_SCHEMA),
                ("dlq", batch.dlq, DLQ_SCHEMA),
                ("drift", batch.drift, DRIFT_SCHEMA),
            )

            try:
                for table_name, rows, schema in table_specs:
                    if not rows:
                        continue
                    table_row_counts[table_name] = len(rows)
                    for (source_name, utc_hour), part_rows in sorted(
                        _group_by_partition(rows, lambda r: (r.source_name, r.utc_hour)).items()
                    ):
                        compacted_hours.add(utc_hour)
                        records: list[dict[str, object]] = []
                        for row in part_rows:
                            record = {col: getattr(row, col) for col in schema if col != "payload_zstd"}
                            if table_name == "blobs":
                                payload_zstd = row.payload_zstd
                                if payload_zstd is None:
                                    blob_path = spool.blob_file_path(row.payload_sha256)
                                    if not blob_path.is_file():
                                        raise FileNotFoundError(
                                            f"missing spooled blob for {row.payload_sha256}: {blob_path}"
                                        )
                                    payload_zstd = blob_path.read_bytes()
                                record["payload_zstd"] = payload_zstd
                            records.append(record)
                        staged_pairs.append(
                            _stage_partition_parquet(
                                run_staging_dir=run_staging_dir,
                                table_name=table_name,
                                source_name=source_name,
                                utc_hour=utc_hour,
                                run_id=run_id,
                                records=records,
                                schema=schema,
                            )
                        )

                written_files: list[str] = []
                for staged_path, rel_path in staged_pairs:
                    target_path = lake.markets_dir / rel_path
                    target_path.parent.mkdir(parents=True, exist_ok=True)
                    replace_with_retry(staged_path, target_path)
                    written_files.append(lake.relative_posix_path(target_path))

                spool.mark_compacted(
                    compacted_at_utc=current_utc,
                    blob_shas=[row.payload_sha256 for row in batch.blobs],
                    observation_ids=[row.observation_id for row in batch.observations],
                    cycle_ids=[row.cycle_id for row in batch.cycles],
                    backfill_ids=[row.backfill_id for row in batch.backfill],
                    dlq_ids=[row.dlq_id for row in batch.dlq],
                    drift_ids=[row.drift_id for row in batch.drift],
                )
                spool.prune_ephemeral_endpoint_state(current_utc - _EPHEMERAL_STATE_RETENTION)

                unlinked_blobs = 0
                for row in batch.blobs:
                    cleared = row.payload_zstd is not None
                    blob_path = spool.blob_file_path(row.payload_sha256)
                    if blob_path.exists():
                        blob_path.unlink(missing_ok=True)
                        cleared = True
                    if cleared:
                        unlinked_blobs += 1

                return CompactionSummary(
                    run_id=run_id,
                    cutoff_hour=cutoff_hour,
                    include_open_hour=include_open_hour,
                    compacted_hours=tuple(sorted(compacted_hours)),
                    table_row_counts=table_row_counts,
                    written_files=tuple(sorted(written_files)),
                    unlinked_blobs=unlinked_blobs,
                )
            finally:
                shutil.rmtree(run_staging_dir, ignore_errors=True)
