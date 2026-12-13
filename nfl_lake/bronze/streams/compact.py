"""Atomic hourly Hive-partitioned Zstd Parquet compaction and solid LDM bundling for Bronze market streams."""

from __future__ import annotations

import contextlib
import hashlib
import json
import re
import shutil
import sqlite3
import uuid
from collections import defaultdict
from collections.abc import Mapping, Sequence
from compression import zstd
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import polars as pl

from nfl_lake.bronze.streams.config import ensure_utc
from nfl_lake.bronze.streams.sources.polymarket import parse_clob_token_ids
from nfl_lake.bronze.streams.spool import MARKET_TABLE_SPECS, StreamSpool
from nfl_lake.bronze.streams.websocket import CoalescedBatch, TickCoalescer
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
OBSERVATIONS_SCHEMA = MARKET_PARQUET_SCHEMAS["observations"]
BLOBS_SCHEMA = MARKET_PARQUET_SCHEMAS["blobs"]
CYCLES_SCHEMA = MARKET_PARQUET_SCHEMAS["cycles"]
BACKFILL_SCHEMA = MARKET_PARQUET_SCHEMAS["backfill"]
DLQ_SCHEMA = MARKET_PARQUET_SCHEMAS["dlq"]
DRIFT_SCHEMA = MARKET_PARQUET_SCHEMAS["drift"]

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


@dataclass(frozen=True)
class MarketStorageMigrationSummary:
    """Summary returned by `migrate_market_storage`."""

    dry_run: bool
    include_open_day: bool
    migrated_bundle_days: int
    written_bundle_files: tuple[str, ...]
    removed_blob_parquet_files: int
    removed_legacy_blob_shards: int
    re_coalesced_ws_hours: int
    ws_observations_before: int
    ws_observations_after: int
    deleted_compacted_ws_known_blobs: int
    removed_legacy_token_index_json: bool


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
        if has_ws_blobs or len(batch.blobs) >= 500:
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


class _BlobLookup:
    """Memory-bounded reader resolving `payload_sha256` across solid LDM bundles and legacy blob Parquets."""

    def __init__(self, markets_dir: Path) -> None:
        self._markets_dir = markets_dir
        self._bundle_locs: dict[tuple[str, str], tuple[str, int, int, int, int]] = {}
        self._parquet_locs: dict[tuple[str, str], Path] = {}
        self._cached_block_key: tuple[str, int] | None = None
        self._cached_block_raw: bytes = b""
        self._cached_pq_path: Path | None = None
        self._cached_pq_map: dict[tuple[str, str], bytes] = {}

        bundles_dir = markets_dir / "bundles"
        if bundles_dir.is_dir():
            for idx_pq in sorted(bundles_dir.rglob("*.parquet")):
                df = pl.read_parquet(
                    idx_pq,
                    columns=[
                        "source_name",
                        "payload_sha256",
                        "bundle_rel_path",
                        "block_offset",
                        "block_length",
                        "item_offset",
                        "item_length",
                    ],
                )
                for src, sha, brel, boff, blen, ioff, ilen in df.iter_rows():
                    if src and sha and brel:
                        self._bundle_locs.setdefault(
                            (str(src), str(sha)),
                            (str(brel), int(boff), int(blen), int(ioff), int(ilen)),
                        )

        blobs_dir = markets_dir / "blobs"
        if blobs_dir.is_dir():
            for blob_pq in sorted(blobs_dir.rglob("*.parquet")):
                df = pl.read_parquet(blob_pq, columns=["source_name", "payload_sha256"])
                for src, sha in df.iter_rows():
                    if src and sha:
                        self._parquet_locs.setdefault((str(src), str(sha)), blob_pq)

    def read_raw(self, source_name: str, payload_sha256: str) -> bytes | None:
        key = (source_name, payload_sha256)
        if (loc := self._bundle_locs.get(key)) is not None:
            brel, boff, blen, ioff, ilen = loc
            block_key = (brel, boff)
            if self._cached_block_key != block_key:
                bundle_path = self._markets_dir / brel
                with open(bundle_path, "rb") as handle:
                    handle.seek(boff)
                    compressed = handle.read(blen)
                self._cached_block_raw = zstd.decompress(compressed)
                self._cached_block_key = block_key
            return self._cached_block_raw[ioff : ioff + ilen]

        if (pq_path := self._parquet_locs.get(key)) is not None:
            if self._cached_pq_path != pq_path:
                df = pl.read_parquet(pq_path, columns=["source_name", "payload_sha256", "payload_zstd"])
                self._cached_pq_map = {
                    (str(s), str(h)): bytes(pz) for s, h, pz in df.iter_rows() if s and h and pz is not None
                }
                self._cached_pq_path = pq_path
            if (raw_zst := self._cached_pq_map.get(key)) is not None:
                return zstd.decompress(raw_zst)
        return None


def _parse_event_ts_utc(raw: object) -> datetime | None:
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, datetime):
        return ensure_utc(raw)
    if isinstance(raw, (int, float)):
        val = float(raw)
        if not (-1e15 < val < 1e15):
            return None
        with contextlib.suppress(OSError, OverflowError, ValueError):
            return datetime.fromtimestamp(val / 1000.0 if abs(val) > 1e11 else val, tz=UTC)
        return None
    if isinstance(raw, str) and (text := raw.strip()):
        with contextlib.suppress(ValueError):
            return ensure_utc(datetime.fromisoformat(text))
        with contextlib.suppress(ValueError, OSError, OverflowError):
            val = float(text)
            return datetime.fromtimestamp(val / 1000.0 if abs(val) > 1e11 else val, tz=UTC)
    return None


def _collect_known_polymarket_tokens(lake: LakeStore, blob_lookup: _BlobLookup) -> set[str]:
    tokens: set[str] = set()

    parquet_index = lake.root_dir / "_cache" / "silver_markets" / "poly_token_index.parquet"
    if parquet_index.is_file():
        with contextlib.suppress(OSError, pl.exceptions.PolarsError):
            df = pl.read_parquet(parquet_index, columns=["token_id"])
            tokens.update(str(t).strip() for t in df.get_column("token_id").to_list() if t)

    json_index = lake.root_dir / "_cache" / "silver_markets" / "poly_token_index.json"
    if json_index.is_file():
        with contextlib.suppress(OSError, json.JSONDecodeError, TypeError):
            parsed = json.loads(json_index.read_text(encoding="utf-8"))
            if isinstance(parsed, Mapping) and isinstance(raw_tok := parsed.get("tokens"), Mapping):
                tokens.update(str(k).strip() for k in raw_tok if k)

    if lake.markets_spool_db_path.is_file():
        with contextlib.suppress(sqlite3.Error, json.JSONDecodeError):
            conn = sqlite3.connect(lake.markets_spool_db_path, timeout=5.0)
            try:
                rows = conn.execute(
                    "SELECT last_cursor FROM endpoint_state WHERE source_name = 'polymarket' AND endpoint_name = 'events'"
                ).fetchall()
                for (raw_cursor,) in rows:
                    if not raw_cursor:
                        continue
                    with contextlib.suppress(json.JSONDecodeError, TypeError):
                        cur = json.loads(str(raw_cursor))
                        if isinstance(cur, Mapping):
                            for key in ("ws_token_ids", "depth_token_ids", "token_ids"):
                                if isinstance(vals := cur.get(key), list):
                                    tokens.update(str(v).strip() for v in vals if v)
            finally:
                conn.close()

    poly_obs_dir = lake.markets_dir / "observations" / "source=polymarket"
    if poly_obs_dir.is_dir():
        obs_pqs = sorted(poly_obs_dir.rglob("*.parquet"))
        if obs_pqs:
            ev_shas = (
                pl.scan_parquet(obs_pqs)
                .filter(
                    (pl.col("endpoint_name") == "events")
                    & (pl.col("http_status") == 200)
                    & (~pl.col("not_modified"))
                    & pl.col("payload_sha256").is_not_null()
                )
                .select("payload_sha256")
                .unique()
                .collect()
                .get_column("payload_sha256")
                .to_list()
            )
            for sha in ev_shas:
                if (raw := blob_lookup.read_raw("polymarket", str(sha))) is None:
                    continue
                with contextlib.suppress(json.JSONDecodeError, UnicodeDecodeError):
                    payload = json.loads(raw.decode("utf-8"))
                    events = payload.get("events") if isinstance(payload, Mapping) else payload
                    if isinstance(events, list):
                        for ev in events:
                            if not isinstance(ev, Mapping):
                                continue
                            for market in ev.get("markets") or ():
                                if isinstance(market, Mapping):
                                    tokens.update(parse_clob_token_ids(market.get("clobTokenIds")))
    return tokens


def _extract_ws_events_for_migration(raw_bytes: bytes) -> list[dict[str, Any]]:
    try:
        payload = json.loads(raw_bytes.decode("utf-8"))
    except UnicodeDecodeError, json.JSONDecodeError:
        return []
    if isinstance(payload, Mapping) and isinstance(raw_events := payload.get("events"), list):
        return [dict(item) for item in raw_events if isinstance(item, Mapping)]
    if isinstance(payload, list):
        return [dict(item) for item in payload if isinstance(item, Mapping)]
    if isinstance(payload, Mapping):
        return [dict(payload)]
    return []


def _recoalesce_ws_hour(
    ws_rows: list[dict[str, Any]],
    blob_lookup: _BlobLookup,
    allowed_tokens: frozenset[str] | None,
) -> tuple[list[dict[str, Any]], dict[str, tuple[str, str, datetime, str, str, bytes]]]:
    sorted_ws = sorted(ws_rows, key=lambda r: (ensure_utc(r["captured_at_utc"]), str(r["observation_id"])))
    template = sorted_ws[0]
    base_dt = ensure_utc(template["captured_at_utc"])
    current_dt = base_dt
    current_mono = 0.0

    coalescer = TickCoalescer(
        flush_interval_seconds=5.0,
        immediate_flush_probability_delta=0.05,
        immediate_flush_max_spread=0.10,
        immediate_flush_cooldown_seconds=1.0,
        clock=lambda: current_mono,
        utc_clock=lambda: current_dt,
        allowed_asset_ids=allowed_tokens,
    )
    batches: list[CoalescedBatch] = []

    for obs in sorted_ws:
        if obs.get("http_status") != 200 or obs.get("not_modified") or not obs.get("payload_sha256"):
            continue
        raw = blob_lookup.read_raw("polymarket", str(obs["payload_sha256"]))
        if raw is None:
            continue
        obs_dt = ensure_utc(obs["captured_at_utc"])
        for ev in _extract_ws_events_for_migration(raw):
            ev_dt = _parse_event_ts_utc(ev.get("timestamp")) or _parse_event_ts_utc(ev.get("received_at_utc")) or obs_dt
            if ev_dt > current_dt:
                current_mono += (ev_dt - current_dt).total_seconds()
                current_dt = ev_dt
            if (due := coalescer.flush_due()) is not None:
                batches.append(due)
            if (imm := coalescer.ingest(ev)) is not None:
                batches.append(imm)
    if (tail := coalescer.flush()) is not None:
        batches.append(tail)

    new_obs_rows: list[dict[str, Any]] = []
    new_blobs: dict[str, tuple[str, str, datetime, str, str, bytes]] = {}
    for seq, batch in enumerate(batches, start=1):
        sha = hashlib.sha256(batch.payload_bytes).hexdigest()
        rkey = f"ws_market:{seq}"
        utc_hour = str(template.get("utc_hour") or batch.flushed_at_utc.strftime("%Y-%m-%dT%H"))
        obs_row = dict(template)
        obs_row.update(
            {
                "observation_id": f"obs_{uuid.uuid4().hex}",
                "request_key": rkey,
                "captured_at_utc": batch.flushed_at_utc,
                "utc_hour": utc_hour,
                "http_status": 200,
                "not_modified": False,
                "payload_sha256": sha,
                "previous_sha256": None,
                "wire_bytes": len(batch.payload_bytes),
                "raw_byte_length": len(batch.payload_bytes),
                "elapsed_ms": 0.0,
                "completeness_status": "complete",
                "completeness_detail": None,
                "item_count": batch.item_count,
                "schema_fingerprint": None,
                "etag": None,
                "last_modified": None,
            }
        )
        new_obs_rows.append({col: obs_row.get(col) for col in OBSERVATIONS_SCHEMA})
        new_blobs.setdefault(sha, ("ws_market", rkey, batch.flushed_at_utc, utc_hour, sha, batch.payload_bytes))
    return new_obs_rows, new_blobs


def _discover_eligible_days(markets_dir: Path, cutoff_date: str | None) -> list[tuple[str, str]]:
    pairs: set[tuple[str, str]] = set()
    for subdir_name in ("observations", "backfill", "blobs", "bundles"):
        root = markets_dir / subdir_name
        if not root.is_dir():
            continue
        for src_dir in root.iterdir():
            if not src_dir.is_dir() or not src_dir.name.startswith("source="):
                continue
            source_name = src_dir.name.removeprefix("source=")
            for dt_dir in src_dir.iterdir():
                if not dt_dir.is_dir() or not dt_dir.name.startswith("dt="):
                    continue
                dt_str = dt_dir.name.removeprefix("dt=")
                if _UTC_DATE_PATTERN.fullmatch(dt_str) and (cutoff_date is None or dt_str < cutoff_date):
                    pairs.add((source_name, dt_str))
    return sorted(pairs)


def _prune_empty_dirs(root: Path) -> None:
    if not root.is_dir():
        return
    for path in sorted(root.rglob("*"), reverse=True):
        if path.is_dir():
            with contextlib.suppress(OSError):
                path.rmdir()
    with contextlib.suppress(OSError):
        root.rmdir()


def migrate_market_storage(
    lake: LakeStore,
    *,
    include_open_day: bool = False,
    dry_run: bool = False,
) -> MarketStorageMigrationSummary:
    """Migrate Bronze market storage to solid Zstd LDM bundles, clean 5s WS batches, and vacuumed SQLite."""
    if lake.read_only:
        raise PermissionError(f"{lake.root_dir} is a read-only snapshot store")

    current_utc = utc_now()
    today_dt = current_utc.strftime("%Y-%m-%d")
    cutoff_date = None if include_open_day else today_dt
    mig_id = f"mig_{current_utc:%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:8]}"

    with lake.acquire_lock("compact"):
        deleted_compacted_ws_known_blobs = 0
        if lake.markets_spool_db_path.is_file():
            if dry_run:
                conn = sqlite3.connect(lake.markets_spool_db_path, timeout=5.0)
                try:
                    deleted_compacted_ws_known_blobs = int(
                        conn.execute(
                            "SELECT count(*) FROM known_blobs WHERE endpoint_name = 'ws_market' "
                            "AND compacted_at_utc IS NOT NULL"
                        ).fetchall()[0][0]
                    )
                except sqlite3.OperationalError:
                    deleted_compacted_ws_known_blobs = 0
                finally:
                    conn.close()
            else:
                with StreamSpool(lake) as spool:
                    _compact_market_spool_locked(
                        lake, spool, include_open_hour=include_open_day, current_utc=current_utc
                    )
                    deleted_compacted_ws_known_blobs = spool.delete_compacted_ws_known_blobs()
                    spool.reclaim_space()

        removed_legacy_blob_shards = 0
        if lake.markets_spool_blobs_dir.is_dir():
            removed_legacy_blob_shards = sum(1 for p in lake.markets_spool_blobs_dir.rglob("*") if p.is_file())
            if not dry_run:
                shutil.rmtree(lake.markets_spool_blobs_dir, ignore_errors=True)

        legacy_token_index_json = lake.root_dir / "_cache" / "silver_markets" / "poly_token_index.json"
        removed_legacy_token_index_json = legacy_token_index_json.is_file()

        blob_lookup = _BlobLookup(lake.markets_dir)
        known_poly_tokens = _collect_known_polymarket_tokens(lake, blob_lookup)
        allowed_ws_tokens = frozenset(known_poly_tokens) if known_poly_tokens else None
        if not dry_run and removed_legacy_token_index_json:
            legacy_token_index_json.unlink(missing_ok=True)

        eligible_days = _discover_eligible_days(lake.markets_dir, cutoff_date)
        re_coalesced_blobs: dict[tuple[str, str], dict[str, tuple[str, str, datetime, str, str, bytes]]] = defaultdict(
            dict
        )
        re_coalesced_ws_hours = 0
        ws_observations_before = 0
        ws_observations_after = 0

        run_staging_dir = lake.staging_dir / mig_id
        try:
            for source_name, dt_str in eligible_days:
                if source_name != "polymarket":
                    continue
                obs_dt_dir = lake.markets_dir / "observations" / "source=polymarket" / f"dt={dt_str}"
                if not obs_dt_dir.is_dir():
                    continue
                for hr_dir in sorted(d for d in obs_dt_dir.iterdir() if d.is_dir() and d.name.startswith("hr=")):
                    hr_parquets = sorted(hr_dir.glob("*.parquet"))
                    if not hr_parquets:
                        continue
                    hr_df = pl.read_parquet(hr_parquets)
                    ws_df = hr_df.filter(pl.col("endpoint_name") == "ws_market")
                    if ws_df.is_empty():
                        continue
                    ws_rows = ws_df.to_dicts()
                    ws_observations_before += len(ws_rows)
                    new_ws_rows, new_blobs = _recoalesce_ws_hour(ws_rows, blob_lookup, allowed_ws_tokens)

                    old_shas = [str(r.get("payload_sha256") or "") for r in ws_rows]
                    new_shas = [str(r.get("payload_sha256") or "") for r in new_ws_rows]
                    if old_shas == new_shas:
                        ws_observations_after += len(ws_rows)
                        continue

                    re_coalesced_ws_hours += 1
                    ws_observations_after += len(new_ws_rows)
                    re_coalesced_blobs[(source_name, dt_str)].update(new_blobs)
                    if not dry_run:
                        other_rows = hr_df.filter(pl.col("endpoint_name") != "ws_market").to_dicts()
                        combined_rows = sorted(
                            [*other_rows, *new_ws_rows],
                            key=lambda r: (ensure_utc(r["captured_at_utc"]), str(r["observation_id"])),
                        )
                        hr_part = hr_dir.name.removeprefix("hr=")
                        staged_obs, rel_obs = _stage_partition_parquet(
                            run_staging_dir,
                            "observations",
                            source_name,
                            f"{dt_str}T{hr_part}",
                            mig_id,
                            combined_rows,
                            OBSERVATIONS_SCHEMA,
                        )
                        target_obs = lake.markets_dir / rel_obs
                        target_obs.parent.mkdir(parents=True, exist_ok=True)
                        replace_with_retry(staged_obs, target_obs)
                        for old_pq in hr_parquets:
                            if old_pq != target_obs:
                                old_pq.unlink(missing_ok=True)

            migrated_bundle_days = 0
            written_bundle_files: list[str] = []
            removed_blob_parquet_files = 0
            files_to_unlink: list[Path] = []

            for source_name, dt_str in eligible_days:
                old_blob_dir = lake.markets_dir / "blobs" / f"source={source_name}" / f"dt={dt_str}"
                old_blob_pqs = sorted(old_blob_dir.rglob("*.parquet")) if old_blob_dir.is_dir() else []
                bundle_dir = lake.markets_dir / "bundles" / f"source={source_name}" / f"dt={dt_str}"
                existing_ldm = sorted(bundle_dir.glob("*.ldm.zst")) if bundle_dir.is_dir() else []
                existing_idx = sorted(bundle_dir.glob("*.parquet")) if bundle_dir.is_dir() else []

                if (
                    not old_blob_pqs
                    and (source_name, dt_str) not in re_coalesced_blobs
                    and len(existing_ldm) <= 1
                    and len(existing_idx) <= 1
                ):
                    continue

                needed_meta: dict[str, tuple[str, str, datetime, str]] = {}
                for table_name, key_col in (("observations", "request_key"), ("backfill", "entity_key")):
                    t_dir = lake.markets_dir / table_name / f"source={source_name}" / f"dt={dt_str}"
                    if not t_dir.is_dir():
                        continue
                    t_pqs = sorted(t_dir.rglob("*.parquet"))
                    if not t_pqs:
                        continue
                    t_cols = set(pl.read_parquet_schema(t_pqs[0]))
                    read_cols = [
                        c
                        for c in ("endpoint_name", key_col, "captured_at_utc", "utc_hour", "payload_sha256")
                        if c in t_cols
                    ]
                    t_df = pl.read_parquet(t_pqs, columns=read_cols).filter(pl.col("payload_sha256").is_not_null())
                    for row_d in t_df.iter_rows(named=True):
                        sha_str = str(row_d["payload_sha256"])
                        ts_utc = ensure_utc(row_d["captured_at_utc"])
                        uhr = str(row_d.get("utc_hour") or ts_utc.strftime("%Y-%m-%dT%H"))
                        prev = needed_meta.get(sha_str)
                        if prev is None or ts_utc < prev[2]:
                            needed_meta[sha_str] = (str(row_d["endpoint_name"]), str(row_d[key_col]), ts_utc, uhr)

                for sha_str, item in re_coalesced_blobs.get((source_name, dt_str), {}).items():
                    needed_meta.setdefault(sha_str, (item[0], item[1], item[2], item[3]))

                removed_blob_parquet_files += len(old_blob_pqs)
                if not needed_meta and not old_blob_pqs and not existing_ldm and not existing_idx:
                    continue

                migrated_bundle_days += 1
                if dry_run:
                    continue

                day_items: list[tuple[str, str, datetime, str, str, bytes]] = []
                day_re = re_coalesced_blobs.get((source_name, dt_str), {})
                for sha_str, (ep, rkey, seen_utc, uhr) in needed_meta.items():
                    if sha_str in day_re:
                        day_items.append(day_re[sha_str])
                    elif (raw := blob_lookup.read_raw(source_name, sha_str)) is not None:
                        day_items.append((ep, rkey, seen_utc, uhr, sha_str, raw))

                if day_items:
                    staged_bundle_pairs = _stage_solid_ldm_bundle(
                        run_staging_dir, source_name, dt_str, mig_id, day_items
                    )
                    expected_shas = {item[4] for item in day_items}
                    staged_idx_path = staged_bundle_pairs[1][0]
                    indexed_shas = set(
                        pl.read_parquet(staged_idx_path, columns=["payload_sha256"])
                        .get_column("payload_sha256")
                        .to_list()
                    )
                    if indexed_shas != expected_shas:
                        raise RuntimeError(
                            f"bundle index SHA verification failed for {source_name}/{dt_str}: "
                            f"missing={len(expected_shas - indexed_shas)}"
                        )
                    new_targets: set[Path] = set()
                    for staged_path, rel_path in staged_bundle_pairs:
                        target_path = lake.markets_dir / rel_path
                        target_path.parent.mkdir(parents=True, exist_ok=True)
                        replace_with_retry(staged_path, target_path)
                        new_targets.add(target_path)
                        written_bundle_files.append(lake.relative_posix_path(target_path))
                    for old_file in (*existing_ldm, *existing_idx):
                        if old_file not in new_targets:
                            files_to_unlink.append(old_file)
                else:
                    files_to_unlink.extend((*existing_ldm, *existing_idx))

                files_to_unlink.extend(old_blob_pqs)

            if not dry_run:
                for old_file in files_to_unlink:
                    old_file.unlink(missing_ok=True)
                _prune_empty_dirs(lake.markets_dir / "blobs")

            return MarketStorageMigrationSummary(
                dry_run=dry_run,
                include_open_day=include_open_day,
                migrated_bundle_days=migrated_bundle_days,
                written_bundle_files=tuple(sorted(written_bundle_files)),
                removed_blob_parquet_files=removed_blob_parquet_files,
                removed_legacy_blob_shards=removed_legacy_blob_shards,
                re_coalesced_ws_hours=re_coalesced_ws_hours,
                ws_observations_before=ws_observations_before,
                ws_observations_after=ws_observations_after,
                deleted_compacted_ws_known_blobs=deleted_compacted_ws_known_blobs,
                removed_legacy_token_index_json=removed_legacy_token_index_json,
            )
        finally:
            shutil.rmtree(run_staging_dir, ignore_errors=True)
