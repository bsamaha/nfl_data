"""Atomic hourly Hive-partitioned Zstd Parquet compaction for Bronze market streams."""

from __future__ import annotations

import contextlib
import re
import shutil
import uuid
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import polars as pl

from nfl_lake.bronze.streams.config import ensure_utc
from nfl_lake.bronze.streams.spool import MARKET_TABLE_SPECS, StreamSpool
from nfl_lake.platform.store import LakeStore, replace_with_retry, utc_now

_SAFE_SOURCE_PATTERN = re.compile(r"^[A-Za-z0-9_-]+$")
_UTC_HOUR_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}$")
_EPHEMERAL_STATE_RETENTION = timedelta(hours=24)

_POLARS_MARKET_TYPES: dict[str, pl.DataType] = {
    "s": pl.String,
    "t": pl.Datetime("us", "UTC"),
    "i": pl.Int32,
    "b": pl.Int64,
    "d": pl.Float64,
    "bool": pl.Boolean,
    "blob": pl.Binary,
}

MARKET_PARQUET_SCHEMAS: dict[str, dict[str, pl.DataType]] = {
    key: {col_name: _POLARS_MARKET_TYPES[type_code] for col_name, type_code, _ in spec.columns}
    for key, spec in MARKET_TABLE_SPECS.items()
}
OBSERVATIONS_SCHEMA = MARKET_PARQUET_SCHEMAS["observations"]
BLOBS_SCHEMA = MARKET_PARQUET_SCHEMAS["blobs"]
CYCLES_SCHEMA = MARKET_PARQUET_SCHEMAS["cycles"]
BACKFILL_SCHEMA = MARKET_PARQUET_SCHEMAS["backfill"]
DLQ_SCHEMA = MARKET_PARQUET_SCHEMAS["dlq"]
DRIFT_SCHEMA = MARKET_PARQUET_SCHEMAS["drift"]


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


def _stage_partition_parquet(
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
    pl.DataFrame(records, schema=schema).write_parquet(staged_path, compression="zstd")
    return staged_path, rel_path


def _prune_empty_blob_shards(blobs_dir: Path) -> None:
    if not blobs_dir.is_dir():
        return
    for shard in blobs_dir.iterdir():
        if shard.is_dir():
            with contextlib.suppress(OSError):
                shard.rmdir()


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
        return CompactionSummary(run_id, cutoff_hour, include_open_hour, (), {}, (), 0)

    with lake.acquire_lock("compact"):
        if not lake.markets_spool_db_path.is_file():
            return _empty_summary()

        with StreamSpool(lake) as spool:
            batch = spool.load_uncompacted_batch(cutoff_hour, include_open_hour=include_open_hour)
            if batch.is_empty:
                spool.prune_ephemeral_endpoint_state(current_utc - _EPHEMERAL_STATE_RETENTION)
                _prune_empty_blob_shards(spool.blobs_dir)
                return _empty_summary()

            run_staging_dir = lake.staging_dir / run_id
            staged_pairs: list[tuple[Path, Path]] = []
            compacted_hours: set[str] = set()
            table_row_counts: dict[str, int] = {}

            try:
                for table_name, schema in MARKET_PARQUET_SCHEMAS.items():
                    rows = getattr(batch, table_name)
                    if not rows:
                        continue
                    table_row_counts[table_name] = len(rows)
                    grouped: dict[tuple[str, str], list[Any]] = defaultdict(list)
                    for row in rows:
                        grouped[(row.source_name, row.utc_hour)].append(row)
                    for (source_name, utc_hour), part_rows in sorted(grouped.items()):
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
                                run_staging_dir, table_name, source_name, utc_hour, run_id, records, schema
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
                    ids_by_table={
                        key: [getattr(row, spec.primary_key) for row in getattr(batch, key)]
                        for key, spec in MARKET_TABLE_SPECS.items()
                    },
                )
                spool.prune_ephemeral_endpoint_state(current_utc - _EPHEMERAL_STATE_RETENTION)

                has_legacy_blob_files = spool.blobs_dir.is_dir() and any(spool.blobs_dir.iterdir())
                unlinked_blobs = 0
                for row in batch.blobs:
                    cleared = row.payload_zstd is not None
                    if has_legacy_blob_files:
                        blob_path = spool.blob_file_path(row.payload_sha256)
                        if blob_path.exists():
                            blob_path.unlink(missing_ok=True)
                            cleared = True
                    if cleared:
                        unlinked_blobs += 1

                if has_legacy_blob_files:
                    _prune_empty_blob_shards(spool.blobs_dir)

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
