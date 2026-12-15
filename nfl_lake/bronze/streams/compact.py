"""Atomic hourly Hive-partitioned Zstd Parquet compaction and solid LDM bundling for Bronze market streams."""

from __future__ import annotations

import re
import shutil
import uuid
from collections import defaultdict
from collections.abc import Sequence
from compression import zstd
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import polars as pl

from nfl_lake.bronze.streams.spool import MARKET_TABLE_SPECS, StreamSpool
from nfl_lake.platform.clock import ensure_utc
from nfl_lake.platform.store import LakeStore, replace_with_retry, utc_now

_SAFE_SOURCE_PATTERN = re.compile(r"^[A-Za-z0-9_-]+$")
_UTC_HOUR_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}$")
_UTC_DATE_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_EPHEMERAL_STATE_RETENTION = timedelta(hours=24)
_BUNDLE_BLOCK_MAX_RAW_BYTES = 64 * 1024 * 1024
_LDM_ZSTD_OPTIONS = {
    zstd.CompressionParameter.compression_level: 6,
    zstd.CompressionParameter.window_log: 27,
    zstd.CompressionParameter.enable_long_distance_matching: 1,
}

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

BUNDLE_INDEX_SCHEMA: dict[str, pl.DataType] = {
    "source_name": pl.String,
    "endpoint_name": pl.String,
    "request_key": pl.String,
    "payload_sha256": pl.String,
    "raw_byte_length": pl.Int64,
    "first_seen_utc": pl.Datetime("us", "UTC"),
    "utc_hour": pl.String,
    "bundle_rel_path": pl.String,
    "block_offset": pl.Int64,
    "block_length": pl.Int64,
    "item_offset": pl.Int64,
    "item_length": pl.Int64,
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


def _bundle_rel_paths(source_name: str, date_part: str, stem: str) -> tuple[Path, Path]:
    if not _SAFE_SOURCE_PATTERN.fullmatch(source_name):
        raise ValueError(f"invalid source_name for bundle partition: {source_name!r}")
    if not _UTC_DATE_PATTERN.fullmatch(date_part):
        raise ValueError(f"invalid date for bundle partition: {date_part!r}")
    base = Path("bundles") / f"source={source_name}" / f"dt={date_part}"
    return base / f"bundle_{stem}.ldm.zst", base / f"index_{stem}.parquet"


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


def _stage_solid_ldm_bundle(
    run_staging_dir: Path,
    source_name: str,
    date_part: str,
    bundle_stem: str,
    items: Sequence[tuple[str, str, datetime, str, str, bytes]],
) -> list[tuple[Path, Path]]:
    """Write one sorted solid Zstd LDM (`window_log=27`, level 6) bundle and its Parquet index."""
    bundle_rel, index_rel = _bundle_rel_paths(source_name, date_part, bundle_stem)
    staged_bundle = run_staging_dir / "bronze" / "markets" / bundle_rel
    staged_index = run_staging_dir / "bronze" / "markets" / index_rel
    staged_bundle.parent.mkdir(parents=True, exist_ok=True)

    sorted_items = sorted(items, key=lambda item: (item[0], item[1], ensure_utc(item[2]), item[4]))
    blocks: list[list[tuple[str, str, datetime, str, str, bytes]]] = []
    current_block: list[tuple[str, str, datetime, str, str, bytes]] = []
    current_bytes = 0
    for item in sorted_items:
        raw_len = len(item[5])
        if current_block and current_bytes + raw_len > _BUNDLE_BLOCK_MAX_RAW_BYTES:
            blocks.append(current_block)
            current_block = []
            current_bytes = 0
        current_block.append(item)
        current_bytes += raw_len
    if current_block:
        blocks.append(current_block)

    bundle_rel_posix = bundle_rel.as_posix()
    index_rows: list[dict[str, object]] = []
    with open(staged_bundle, "wb") as handle:
        for block in blocks:
            raw_chunks: list[bytes] = []
            item_spans: list[tuple[int, int]] = []
            cursor = 0
            for _, _, _, _, _, raw_bytes in block:
                raw_len = len(raw_bytes)
                raw_chunks.append(raw_bytes)
                item_spans.append((cursor, raw_len))
                cursor += raw_len
            compressor = zstd.ZstdCompressor(options=_LDM_ZSTD_OPTIONS)
            compressed_block = compressor.compress(b"".join(raw_chunks)) + compressor.flush()
            block_offset = handle.tell()
            handle.write(compressed_block)
            block_length = len(compressed_block)
            for (ep, rkey, seen_utc, utc_hour, sha, _), (item_off, item_len) in zip(block, item_spans, strict=True):
                index_rows.append(
                    {
                        "source_name": source_name,
                        "endpoint_name": ep,
                        "request_key": rkey,
                        "payload_sha256": sha,
                        "raw_byte_length": item_len,
                        "first_seen_utc": ensure_utc(seen_utc),
                        "utc_hour": utc_hour,
                        "bundle_rel_path": bundle_rel_posix,
                        "block_offset": block_offset,
                        "block_length": block_length,
                        "item_offset": item_off,
                        "item_length": item_len,
                    }
                )

    pl.DataFrame(index_rows, schema=BUNDLE_INDEX_SCHEMA).write_parquet(staged_index, compression="zstd")
    return [(staged_bundle, bundle_rel), (staged_index, index_rel)]


def _compact_market_spool_locked(
    lake: LakeStore,
    spool: StreamSpool,
    *,
    include_open_hour: bool,
    current_utc: datetime,
) -> CompactionSummary:
    cutoff_hour = current_utc.strftime("%Y-%m-%dT%H")
    run_id = f"compact_{current_utc:%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:8]}"

    def _empty_summary() -> CompactionSummary:
        return CompactionSummary(run_id, cutoff_hour, include_open_hour, (), {}, (), 0)

    batch = spool.load_uncompacted_batch(cutoff_hour, include_open_hour=include_open_hour)
    if batch.is_empty:
        spool.prune_ephemeral_endpoint_state(current_utc - _EPHEMERAL_STATE_RETENTION)
        return _empty_summary()

    blob_sort_meta: dict[str, tuple[str, str]] = {}
    for row in batch.observations:
        if row.payload_sha256 and row.payload_sha256 not in blob_sort_meta:
            blob_sort_meta[row.payload_sha256] = (row.endpoint_name, row.request_key)
    for row in batch.backfill:
        if row.payload_sha256 and row.payload_sha256 not in blob_sort_meta:
            blob_sort_meta[row.payload_sha256] = (row.endpoint_name, row.entity_key)

    run_staging_dir = lake.staging_dir / run_id
    staged_pairs: list[tuple[Path, Path]] = []
    compacted_hours: set[str] = set()
    table_row_counts: dict[str, int] = {}

    try:
        for table_name, schema in MARKET_PARQUET_SCHEMAS.items():
            if table_name == "blobs":
                continue
            rows = getattr(batch, table_name)
            if not rows:
                continue
            table_row_counts[table_name] = len(rows)
            grouped: dict[tuple[str, str], list[Any]] = defaultdict(list)
            for row in rows:
                grouped[(row.source_name, row.utc_hour)].append(row)
            for (source_name, utc_hour), part_rows in sorted(grouped.items()):
                compacted_hours.add(utc_hour)
                records = [{col: getattr(row, col) for col in schema} for row in part_rows]
                staged_pairs.append(
                    _stage_partition_parquet(
                        run_staging_dir, table_name, source_name, utc_hour, run_id, records, schema
                    )
                )

        if batch.blobs:
            table_row_counts["blobs"] = len(batch.blobs)
            blobs_by_day: dict[tuple[str, str], list[tuple[str, str, datetime, str, str, bytes]]] = defaultdict(list)
            for row in batch.blobs:
                compacted_hours.add(row.utc_hour)
                if row.payload_zstd is None:
                    raise FileNotFoundError(f"missing inline spooled blob for {row.payload_sha256}")
                raw_bytes = zstd.decompress(bytes(row.payload_zstd))
                ep, rkey = blob_sort_meta.get(row.payload_sha256, (row.endpoint_name, ""))
                blobs_by_day[(row.source_name, row.utc_hour[:10])].append(
                    (ep, rkey, row.first_seen_utc, row.utc_hour, row.payload_sha256, raw_bytes)
                )
            for (source_name, date_part), day_items in sorted(blobs_by_day.items()):
                staged_pairs.extend(_stage_solid_ldm_bundle(run_staging_dir, source_name, date_part, run_id, day_items))

        written_files: list[str] = []
        for staged_path, rel_path in staged_pairs:
            target_path = lake.markets_dir / rel_path
            target_path.parent.mkdir(parents=True, exist_ok=True)
            replace_with_retry(staged_path, target_path)
            written_files.append(lake.relative_posix_path(target_path))

        has_ws_blobs = any(row.endpoint_name == "ws_market" for row in batch.blobs)
        spool.mark_compacted(
            compacted_at_utc=current_utc,
            ids_by_table={
                key: [getattr(row, spec.primary_key) for row in getattr(batch, key)]
                for key, spec in MARKET_TABLE_SPECS.items()
            },
        )
        spool.prune_ephemeral_endpoint_state(current_utc - _EPHEMERAL_STATE_RETENTION)
        if not include_open_hour and (has_ws_blobs or len(batch.blobs) >= 500) and not lake.is_lock_held("collector"):
            spool.reclaim_space()

        return CompactionSummary(
            run_id=run_id,
            cutoff_hour=cutoff_hour,
            include_open_hour=include_open_hour,
            compacted_hours=tuple(sorted(compacted_hours)),
            table_row_counts=table_row_counts,
            written_files=tuple(sorted(written_files)),
            unlinked_blobs=len(batch.blobs),
        )
    finally:
        shutil.rmtree(run_staging_dir, ignore_errors=True)


def compact_market_spool(
    lake: LakeStore,
    *,
    include_open_hour: bool = False,
    now_utc: datetime | None = None,
) -> CompactionSummary:
    """Compact eligible closed UTC hours from the SQLite spool into Zstd Parquet and solid LDM bundles."""
    if lake.read_only:
        raise PermissionError(f"{lake.root_dir} is a read-only snapshot store")

    current_utc = ensure_utc(now_utc or utc_now())
    with lake.acquire_lock("compact"):
        if not lake.markets_spool_db_path.is_file():
            cutoff_hour = current_utc.strftime("%Y-%m-%dT%H")
            run_id = f"compact_{current_utc:%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:8]}"
            return CompactionSummary(run_id, cutoff_hour, include_open_hour, (), {}, (), 0)
        with StreamSpool(lake) as spool:
            return _compact_market_spool_locked(
                lake,
                spool,
                include_open_hour=include_open_hour,
                current_utc=current_utc,
            )
