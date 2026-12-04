"""Atomic hourly Hive-partitioned Zstd Parquet compaction for Bronze market streams."""

from __future__ import annotations

import re
import shutil
import uuid
from collections import defaultdict
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import polars as pl

from nfl_lake.bronze.streams.spool import StreamSpool
from nfl_lake.platform.store import LakeStore, replace_with_retry, utc_now

_SAFE_SOURCE_PATTERN = re.compile(r"^[A-Za-z0-9_-]+$")
_UTC_HOUR_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}$")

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


def _ensure_utc(timestamp: datetime) -> datetime:
    if timestamp.tzinfo is None:
        return timestamp.replace(tzinfo=UTC)
    return timestamp.astimezone(UTC)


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

    current_utc = _ensure_utc(now_utc or utc_now())
    cutoff_hour = current_utc.strftime("%Y-%m-%dT%H")
    run_id = f"compact_{current_utc:%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:8]}"

    with lake.acquire_lock("compact"):
        if not lake.markets_spool_db_path.is_file():
            return CompactionSummary(
                run_id=run_id,
                cutoff_hour=cutoff_hour,
                include_open_hour=include_open_hour,
                compacted_hours=(),
                table_row_counts={},
                written_files=(),
                unlinked_blobs=0,
            )

        spool = StreamSpool(lake)
        batch = spool.load_uncompacted_batch(cutoff_hour, include_open_hour=include_open_hour)
        if batch.is_empty:
            return CompactionSummary(
                run_id=run_id,
                cutoff_hour=cutoff_hour,
                include_open_hour=include_open_hour,
                compacted_hours=(),
                table_row_counts={},
                written_files=(),
                unlinked_blobs=0,
            )

        run_staging_dir = lake.staging_dir / run_id
        staged_pairs: list[tuple[Path, Path]] = []
        compacted_hours: set[str] = set()
        table_row_counts: dict[str, int] = {}

        try:
            if batch.observations:
                table_row_counts["observations"] = len(batch.observations)
                for (source_name, utc_hour), part_rows in sorted(
                    _group_by_partition(batch.observations, lambda r: (r.source_name, r.utc_hour)).items()
                ):
                    compacted_hours.add(utc_hour)
                    records = [
                        {
                            "observation_id": row.observation_id,
                            "cycle_id": row.cycle_id,
                            "source_name": row.source_name,
                            "endpoint_name": row.endpoint_name,
                            "job_name": row.job_name,
                            "request_url": row.request_url,
                            "request_key": row.request_key,
                            "captured_at_utc": row.captured_at_utc,
                            "utc_hour": row.utc_hour,
                            "http_status": row.http_status,
                            "not_modified": row.not_modified,
                            "payload_sha256": row.payload_sha256,
                            "previous_sha256": row.previous_sha256,
                            "wire_bytes": row.wire_bytes,
                            "raw_byte_length": row.raw_byte_length,
                            "elapsed_ms": row.elapsed_ms,
                            "completeness_status": row.completeness_status,
                            "completeness_detail": row.completeness_detail,
                            "item_count": row.item_count,
                            "schema_fingerprint": row.schema_fingerprint,
                            "etag": row.etag,
                            "last_modified": row.last_modified,
                        }
                        for row in part_rows
                    ]
                    staged_pairs.append(
                        _stage_partition_parquet(
                            run_staging_dir=run_staging_dir,
                            table_name="observations",
                            source_name=source_name,
                            utc_hour=utc_hour,
                            run_id=run_id,
                            records=records,
                            schema=OBSERVATIONS_SCHEMA,
                        )
                    )

            if batch.blobs:
                table_row_counts["blobs"] = len(batch.blobs)
                for (source_name, utc_hour), part_rows in sorted(
                    _group_by_partition(batch.blobs, lambda r: (r.source_name, r.utc_hour)).items()
                ):
                    compacted_hours.add(utc_hour)
                    records = []
                    for row in part_rows:
                        blob_path = spool.blob_file_path(row.payload_sha256)
                        if not blob_path.is_file():
                            raise FileNotFoundError(f"missing spooled blob for {row.payload_sha256}: {blob_path}")
                        records.append(
                            {
                                "payload_sha256": row.payload_sha256,
                                "raw_byte_length": row.raw_byte_length,
                                "zstd_byte_length": row.zstd_byte_length,
                                "first_seen_utc": row.first_seen_utc,
                                "utc_hour": row.utc_hour,
                                "source_name": row.source_name,
                                "endpoint_name": row.endpoint_name,
                                "payload_zstd": blob_path.read_bytes(),
                            }
                        )
                    staged_pairs.append(
                        _stage_partition_parquet(
                            run_staging_dir=run_staging_dir,
                            table_name="blobs",
                            source_name=source_name,
                            utc_hour=utc_hour,
                            run_id=run_id,
                            records=records,
                            schema=BLOBS_SCHEMA,
                        )
                    )

            if batch.cycles:
                table_row_counts["cycles"] = len(batch.cycles)
                for (source_name, utc_hour), part_rows in sorted(
                    _group_by_partition(batch.cycles, lambda r: (r.source_name, r.utc_hour)).items()
                ):
                    compacted_hours.add(utc_hour)
                    records = [
                        {
                            "cycle_id": row.cycle_id,
                            "source_name": row.source_name,
                            "job_name": row.job_name,
                            "started_at_utc": row.started_at_utc,
                            "finished_at_utc": row.finished_at_utc,
                            "utc_hour": row.utc_hour,
                            "cycle_status": row.cycle_status,
                            "request_count": row.request_count,
                            "ok_count": row.ok_count,
                            "not_modified_count": row.not_modified_count,
                            "error_count": row.error_count,
                            "total_wire_bytes": row.total_wire_bytes,
                            "completeness_status": row.completeness_status,
                            "detail": row.detail,
                        }
                        for row in part_rows
                    ]
                    staged_pairs.append(
                        _stage_partition_parquet(
                            run_staging_dir=run_staging_dir,
                            table_name="cycles",
                            source_name=source_name,
                            utc_hour=utc_hour,
                            run_id=run_id,
                            records=records,
                            schema=CYCLES_SCHEMA,
                        )
                    )

            if batch.backfill:
                table_row_counts["backfill"] = len(batch.backfill)
                for (source_name, utc_hour), part_rows in sorted(
                    _group_by_partition(batch.backfill, lambda r: (r.source_name, r.utc_hour)).items()
                ):
                    compacted_hours.add(utc_hour)
                    records = [
                        {
                            "backfill_id": row.backfill_id,
                            "source_name": row.source_name,
                            "entity_key": row.entity_key,
                            "endpoint_name": row.endpoint_name,
                            "window_start_utc": row.window_start_utc,
                            "window_end_utc": row.window_end_utc,
                            "captured_at_utc": row.captured_at_utc,
                            "utc_hour": row.utc_hour,
                            "payload_sha256": row.payload_sha256,
                            "completeness_status": row.completeness_status,
                            "item_count": row.item_count,
                            "cursor_value": row.cursor_value,
                        }
                        for row in part_rows
                    ]
                    staged_pairs.append(
                        _stage_partition_parquet(
                            run_staging_dir=run_staging_dir,
                            table_name="backfill",
                            source_name=source_name,
                            utc_hour=utc_hour,
                            run_id=run_id,
                            records=records,
                            schema=BACKFILL_SCHEMA,
                        )
                    )

            if batch.dlq:
                table_row_counts["dlq"] = len(batch.dlq)
                for (source_name, utc_hour), part_rows in sorted(
                    _group_by_partition(batch.dlq, lambda r: (r.source_name, r.utc_hour)).items()
                ):
                    compacted_hours.add(utc_hour)
                    records = [
                        {
                            "dlq_id": row.dlq_id,
                            "cycle_id": row.cycle_id,
                            "source_name": row.source_name,
                            "endpoint_name": row.endpoint_name,
                            "request_url": row.request_url,
                            "captured_at_utc": row.captured_at_utc,
                            "utc_hour": row.utc_hour,
                            "error_kind": row.error_kind,
                            "http_status": row.http_status,
                            "error_message": row.error_message,
                            "body_snippet": row.body_snippet,
                        }
                        for row in part_rows
                    ]
                    staged_pairs.append(
                        _stage_partition_parquet(
                            run_staging_dir=run_staging_dir,
                            table_name="dlq",
                            source_name=source_name,
                            utc_hour=utc_hour,
                            run_id=run_id,
                            records=records,
                            schema=DLQ_SCHEMA,
                        )
                    )

            if batch.drift:
                table_row_counts["drift"] = len(batch.drift)
                for (source_name, utc_hour), part_rows in sorted(
                    _group_by_partition(batch.drift, lambda r: (r.source_name, r.utc_hour)).items()
                ):
                    compacted_hours.add(utc_hour)
                    records = [
                        {
                            "drift_id": row.drift_id,
                            "cycle_id": row.cycle_id,
                            "source_name": row.source_name,
                            "endpoint_name": row.endpoint_name,
                            "detected_at_utc": row.detected_at_utc,
                            "utc_hour": row.utc_hour,
                            "previous_fingerprint": row.previous_fingerprint,
                            "current_fingerprint": row.current_fingerprint,
                            "added_paths_json": row.added_paths_json,
                            "removed_paths_json": row.removed_paths_json,
                            "type_changes_json": row.type_changes_json,
                        }
                        for row in part_rows
                    ]
                    staged_pairs.append(
                        _stage_partition_parquet(
                            run_staging_dir=run_staging_dir,
                            table_name="drift",
                            source_name=source_name,
                            utc_hour=utc_hour,
                            run_id=run_id,
                            records=records,
                            schema=DRIFT_SCHEMA,
                        )
                    )

            written_files: list[str] = []
            for staged_path, rel_path in staged_pairs:
                target_path = lake.markets_dir / rel_path
                target_path.parent.mkdir(parents=True, exist_ok=True)
                replace_with_retry(staged_path, target_path)
                written_files.append(lake.relative_posix_path(target_path))

            blob_shas = [row.payload_sha256 for row in batch.blobs]
            spool.mark_compacted(
                compacted_at_utc=current_utc,
                blob_shas=blob_shas,
                observation_ids=[row.observation_id for row in batch.observations],
                cycle_ids=[row.cycle_id for row in batch.cycles],
                backfill_ids=[row.backfill_id for row in batch.backfill],
                dlq_ids=[row.dlq_id for row in batch.dlq],
                drift_ids=[row.drift_id for row in batch.drift],
            )

            unlinked_blobs = 0
            for payload_sha256 in blob_shas:
                blob_path = spool.blob_file_path(payload_sha256)
                if blob_path.exists():
                    blob_path.unlink(missing_ok=True)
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
