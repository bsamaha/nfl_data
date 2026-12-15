"""Deterministic offline Silver Markets builder (`data/bronze/markets/` -> `data/silver/markets/`)."""

from __future__ import annotations

import gc
import json
from collections import Counter, OrderedDict
from collections.abc import Mapping, Sequence
from collections.abc import Set as AbstractSet
from compression import zstd
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import polars as pl

from nfl_lake.bronze.streams.spool import StreamSpool
from nfl_lake.platform import layer, store
from nfl_lake.platform.clock import ensure_utc
from nfl_lake.platform.sql import open_utc_duckdb, sql_path
from nfl_lake.silver.markets import checks, parsers
from nfl_lake.silver.markets.entities import EntityResolver

_PARTITION_PREFIXES: dict[str, str] = {"market_quote": "quote"}
_TABLE_KEYS: dict[str, tuple[str, ...]] = {
    "market_quote": ("source_name", "source_market_id", "selection_key", "captured_at_utc"),
}
_TABLE_SCHEMAS: dict[str, dict[str, pl.DataType]] = {
    "market_quote": checks.parse_polars_schema(
        "source_name:s source_event_id:s source_market_id:s selection_key:s captured_at_utc:t "
        "game_id:s season:i week:i kickoff_utc:t team:s gsis_id:s player_name:s entity_match_state:s "
        "market_type:s prop_stat:s game_period:s is_alternate:b selection_side:s line_value:f "
        "american_odds:i decimal_odds:f implied_probability:f vig_free_probability:f bid_price:f "
        "ask_price:f bid_ask_spread:f volume_usd:f open_interest_contracts:f is_pre_kickoff:b "
        "last_seen_at_utc:t observation_count:i"
    ),
}
_SCD2_STATE_COLS: tuple[str, ...] = (
    "game_id",
    "team",
    "gsis_id",
    "entity_match_state",
    "market_type",
    "prop_stat",
    "game_period",
    "is_alternate",
    "selection_side",
    "line_value",
    "american_odds",
    "decimal_odds",
    "implied_probability",
    "vig_free_probability",
    "bid_price",
    "ask_price",
    "is_pre_kickoff",
)
_QUOTE_FIRST_COLS: tuple[str, ...] = tuple(
    c
    for c in _TABLE_SCHEMAS["market_quote"]
    if c
    not in {
        "source_name",
        "source_market_id",
        "selection_key",
        "captured_at_utc",
        "last_seen_at_utc",
        "observation_count",
        "volume_usd",
        "open_interest_contracts",
    }
)
_SILVER_NFL_INPUT_TABLES = ("game.parquet", "player.parquet", "player_week_availability.parquet", "player_game.parquet")
_PQ_OPTS = "hive_partitioning=true, union_by_name=true, hive_types_autocast=false"
_CHUNK_FLUSH_ROWS, _BLOCK_CACHE_MAX_BYTES, _DECODED_BLOB_CACHE_MAX = 200_000, 128 * 1024 * 1024, 16
_TOKEN_INDEX_SCHEMA: dict[str, pl.DataType] = {
    "token_id": pl.String,
    "source_name": pl.String,
    "source_event_id": pl.String,
    "source_market_id": pl.String,
    "game_id": pl.String,
    "season": pl.Int32,
    "week": pl.Int32,
    "kickoff_utc": pl.Datetime("us", "UTC"),
    "token_side": pl.String,
    "outcome_index": pl.Int32,
    "selection_key": pl.String,
    "team": pl.String,
    "gsis_id": pl.String,
    "player_name": pl.String,
    "entity_match_state": pl.String,
    "market_type": pl.String,
    "prop_stat": pl.String,
    "game_period": pl.String,
    "is_alternate": pl.Boolean,
    "selection_side": pl.String,
    "line_value": pl.Float64,
}


class SilverMarketsBuildFailed(RuntimeError):
    """Raised when `silver build markets` fails publish-time checks or input reads."""


def _collect_bronze_market_inputs(lake: store.LakeStore) -> dict[str, str]:
    paths: list[Path] = []
    for subdir, pattern in (
        ("observations", "*.parquet"),
        ("bundles", "*.parquet"),
        ("bundles", "*.ldm.zst"),
    ):
        if (root := lake.markets_dir / subdir).is_dir():
            paths.extend(p for p in sorted(root.rglob(pattern)) if p.is_file())
    paths = sorted(set(paths))
    digests = store.hash_files_sha256(paths, lake_root=lake.root_dir, read_only=lake.read_only)
    return {lake.relative_posix_path(pq): digests[pq] for pq in paths}


def _collect_silver_nfl_inputs(lake: store.LakeStore) -> dict[str, str]:
    return checks.hash_existing_files(lake, lake.silver_nfl_dir, _SILVER_NFL_INPUT_TABLES)


SILVER_MARKETS_LAYER_SPEC = layer.LayerSpec(
    layer_key="markets_silver",
    table_heading="silver/markets table",
    table_keys=_TABLE_KEYS,
    code_sha256_fn=store.hash_silver_markets_code,
    input_specs=(
        layer.LayerInputSpec(
            name="bronze/markets",
            list_changed=lambda lake, state: store.list_changed_files(
                _collect_bronze_market_inputs(lake), state.bronze_market_inputs
            ),
            has_inputs=lambda lake: bool(_collect_bronze_market_inputs(lake)),
            snapshot_optional_dir=lambda lake: lake.markets_dir,
        ),
        layer.LayerInputSpec(
            name="silver/nfl",
            list_changed=lambda lake, state: store.list_changed_files(
                _collect_silver_nfl_inputs(lake), state.silver_nfl_inputs
            ),
        ),
    ),
    partitioned_tables=_PARTITION_PREFIXES,
    only_if_primary_inputs_exist=True,
    damage_check_mode="exists",
    register_views_in_verify=True,
    upstream_layer_name="bronze/markets",
    upstream_file_kind="input",
)


_WS_BBO_SCHEMA: dict[str, pl.DataType] = {
    "token_id": pl.String,
    "bbo_ts": pl.Datetime("us", "UTC"),
    "bid_price": pl.Float64,
    "ask_price": pl.Float64,
    "bid_ask_spread": pl.Float64,
}


def _poly_token_index_path(lake: store.LakeStore) -> Path:
    return lake.root_dir / "_cache" / "silver_markets" / "poly_token_index.parquet"


def _poly_ws_bbo_path(lake: store.LakeStore) -> Path:
    return lake.root_dir / "_cache" / "silver_markets" / "poly_ws_bbo.parquet"


def _write_ws_bbo_parquet(
    path: Path,
    ws_latest_bbo: Mapping[str, tuple[datetime, float | None, float | None, float | None]],
    *,
    run_id: str,
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = [
        {
            "token_id": str(token_id),
            "bbo_ts": ensure_utc(bbo_ts),
            "bid_price": bid,
            "ask_price": ask,
            "bid_ask_spread": spread,
        }
        for token_id, (bbo_ts, bid, ask, spread) in sorted(ws_latest_bbo.items())
    ]
    df = pl.DataFrame(rows, schema=_WS_BBO_SCHEMA) if rows else pl.DataFrame(schema=_WS_BBO_SCHEMA)
    tmp_path = path.parent / f"{path.name}.tmp"
    df.write_parquet(tmp_path, compression="zstd", metadata={"run_id": run_id})
    store.replace_with_retry(tmp_path, path)


def _read_ws_bbo_parquet(
    path: Path, expected_run_id: str
) -> dict[str, tuple[datetime, float | None, float | None, float | None]] | None:
    if not path.is_file():
        return None
    meta = pl.read_parquet_metadata(path)
    if meta.get("run_id") != expected_run_id:
        return None
    df = pl.read_parquet(path)
    if df.schema != _WS_BBO_SCHEMA:
        return None
    out: dict[str, tuple[datetime, float | None, float | None, float | None]] = {}
    for row in df.iter_rows(named=True):
        tok = row.get("token_id")
        bbo_ts = row.get("bbo_ts")
        if tok is not None and bbo_ts is not None:
            out[str(tok)] = (ensure_utc(bbo_ts), row.get("bid_price"), row.get("ask_price"), row.get("bid_ask_spread"))
    return out


def _write_token_index_parquet(
    path: Path,
    poly_token_index: Mapping[str, Mapping[str, Any]],
    *,
    run_id: str,
    build_mode: str,
    parsed_obs_count: int,
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    rows: list[dict[str, Any]] = []
    for token_id, meta in sorted(poly_token_index.items()):
        kickoff = meta.get("kickoff_utc")
        rows.append(
            {
                "token_id": str(token_id),
                "source_name": meta.get("source_name"),
                "source_event_id": meta.get("source_event_id"),
                "source_market_id": meta.get("source_market_id"),
                "game_id": meta.get("game_id"),
                "season": meta.get("season"),
                "week": meta.get("week"),
                "kickoff_utc": ensure_utc(kickoff) if kickoff is not None else None,
                "token_side": meta.get("token_side"),
                "outcome_index": meta.get("outcome_index"),
                "selection_key": meta.get("selection_key"),
                "team": meta.get("team"),
                "gsis_id": meta.get("gsis_id"),
                "player_name": meta.get("player_name"),
                "entity_match_state": meta.get("entity_match_state"),
                "market_type": meta.get("market_type"),
                "prop_stat": meta.get("prop_stat"),
                "game_period": meta.get("game_period"),
                "is_alternate": meta.get("is_alternate"),
                "selection_side": meta.get("selection_side"),
                "line_value": meta.get("line_value"),
            }
        )
    df = pl.DataFrame(rows, schema=_TOKEN_INDEX_SCHEMA) if rows else pl.DataFrame(schema=_TOKEN_INDEX_SCHEMA)
    tmp_path = path.parent / f"{path.name}.tmp"
    df.write_parquet(
        tmp_path,
        compression="zstd",
        metadata={
            "run_id": run_id,
            "build_mode": build_mode,
            "parsed_observation_files": str(parsed_obs_count),
        },
    )
    store.replace_with_retry(tmp_path, path)


def _read_token_index_parquet(path: Path, expected_run_id: str) -> dict[str, dict[str, Any]] | None:
    if not path.is_file():
        return None
    meta = pl.read_parquet_metadata(path)
    if meta.get("run_id") != expected_run_id:
        return None
    df = pl.read_parquet(path)
    if df.schema != _TOKEN_INDEX_SCHEMA:
        return None
    out: dict[str, dict[str, Any]] = {}
    for row in df.iter_rows(named=True):
        tok = row.pop("token_id")
        if tok is not None:
            out[str(tok)] = {k: v for k, v in row.items() if v is not None or k in {"kickoff_utc", "line_value"}}
    return out


def _collapse_market_quote_scd2(frame: pl.DataFrame) -> pl.DataFrame:
    if frame.is_empty():
        return pl.DataFrame(schema=_TABLE_SCHEMAS["market_quote"])
    names = set(frame.columns)
    last_seen_expr = (
        (
            pl.col("last_seen_at_utc").fill_null(pl.col("captured_at_utc"))
            if "last_seen_at_utc" in names
            else pl.col("captured_at_utc")
        )
        .cast(pl.Datetime("us", "UTC"))
        .alias("last_seen_at_utc")
    )
    obs_count_expr = (
        (pl.col("observation_count").fill_null(1) if "observation_count" in names else pl.lit(1))
        .cast(pl.Int32)
        .alias("observation_count")
    )
    pk_cols = ["source_name", "source_market_id", "selection_key", "captured_at_utc"]
    series_cols = ["source_name", "source_market_id", "selection_key", "_utc_day"]
    deduped = (
        frame.with_columns(last_seen_expr, obs_count_expr)
        .with_row_index("_ord")
        .sort([*pk_cols, "_ord"])
        .unique(subset=pk_cols, keep="last", maintain_order=True)
        .drop("_ord")
        .with_columns(pl.col("captured_at_utc").dt.date().alias("_utc_day"))
    )
    first_in_series = pl.int_range(pl.len()).over(series_cols) == 0
    state_changed = pl.any_horizontal(
        [pl.col(c).ne_missing(pl.col(c).shift(1).over(series_cols)) for c in _SCD2_STATE_COLS]
    )
    is_new_run = first_in_series | state_changed
    return (
        deduped.with_columns(is_new_run.cum_sum().alias("_run_id"))
        .group_by([*series_cols, "_run_id"])
        .agg(
            pl.col("captured_at_utc").first(),
            pl.col("last_seen_at_utc").max(),
            pl.col("observation_count").sum().cast(pl.Int32),
            *(
                pl.col(c).sort_by(["last_seen_at_utc", "captured_at_utc"]).last()
                for c in ("volume_usd", "open_interest_contracts")
            ),
            *(pl.col(c).first() for c in _QUOTE_FIRST_COLS),
        )
        .select(list(_TABLE_SCHEMAS["market_quote"]))
        .sort(pk_cols)
    )


def _dedup_sorted(frame: pl.DataFrame, keys: list[str]) -> pl.DataFrame:
    return (
        frame.with_row_index("_ord")
        .sort([*keys, "_ord"])
        .unique(subset=keys, keep="last", maintain_order=True)
        .drop("_ord")
        .sort(keys)
    )


def _partition_chunks_by_utc_day(
    table: str, chunks: list[pl.DataFrame], *, collapse_quotes: bool = True
) -> dict[str, pl.DataFrame]:
    if not chunks:
        return {}
    by_day: dict[str, list[pl.DataFrame]] = {}
    for chunk in chunks:
        if chunk.is_empty():
            continue
        partitioned = chunk.with_columns(
            pl.col("captured_at_utc").dt.strftime("%Y-%m-%d").alias("_utc_day")
        ).partition_by("_utc_day", as_dict=True, include_key=False, maintain_order=True)
        for key, part in partitioned.items():
            by_day.setdefault(str(key[0]), []).append(part)
    chunks.clear()
    keys = list(_TABLE_KEYS[table])
    out: dict[str, pl.DataFrame] = {}
    for day_str, parts in sorted(by_day.items()):
        if len(parts) == 1:
            df = parts[0]
            out[day_str] = df if (table == "market_quote" or not collapse_quotes) else df.sort(keys)
        else:
            combined = pl.concat(parts, how="vertical")
            out[day_str] = (
                (_collapse_market_quote_scd2(combined) if collapse_quotes else combined)
                if table == "market_quote"
                else _dedup_sorted(combined, keys)
            )
    return out


def _load_spool_open_observations_and_blobs(
    lake: store.LakeStore,
) -> tuple[list[tuple[Any, ...]], dict[tuple[str, str], bytes]]:
    if not lake.markets_spool_db_path.is_file():
        return [], {}
    with StreamSpool(lake) as spool:
        batch = spool.load_uncompacted_batch("9999-12-31T23", include_open_hour=True)
        obs_rows: list[tuple[Any, ...]] = [
            (
                row.source_name,
                row.endpoint_name,
                row.request_url,
                row.request_key,
                row.captured_at_utc,
                row.payload_sha256,
            )
            for row in batch.observations
            if row.http_status == 200 and not row.not_modified and row.payload_sha256
        ]
        if not obs_rows:
            return [], {}
        needed = {(str(r[0]), str(r[5])) for r in obs_rows}
        inline_blobs: dict[tuple[str, str], bytes] = {}
        for row in batch.blobs:
            key = (row.source_name, row.payload_sha256)
            if key in needed and row.payload_zstd is not None:
                inline_blobs[key] = bytes(row.payload_zstd)
        return obs_rows, inline_blobs


def _has_parquets(root: Path) -> bool:
    return root.is_dir() and any(root.rglob("*.parquet"))


def _load_observations_and_blob_index(
    lake: store.LakeStore,
    obs_paths: Sequence[str] | None,
    *,
    target_utc_dates: AbstractSet[str] | None = None,
    spool_obs: Sequence[tuple[Any, ...]] = (),
    spool_blobs: Mapping[tuple[str, str], bytes] | None = None,
) -> tuple[list[tuple[Any, ...]], Counter[tuple[str, str]], dict[tuple[str, str], tuple[str, Any]]]:
    bundles_dir = lake.markets_dir / "bundles"
    has_bundles = _has_parquets(bundles_dir)
    has_spool = bool(spool_obs)
    if not has_bundles and not (has_spool and spool_blobs):
        return [], Counter(), {}

    observations: list[tuple[Any, ...]] = []
    con = open_utc_duckdb()
    try:
        if obs_paths is None:
            if _has_parquets(obs_dir := lake.markets_dir / "observations"):
                obs_sql = f"'{sql_path(obs_dir / '**' / '*.parquet')}'"
                where_parts = ["http_status = 200", "not_modified = false", "payload_sha256 IS NOT NULL"]
                params: list[Any] = []
                if target_utc_dates is not None:
                    date_list = sorted(target_utc_dates)
                    if not date_list:
                        return [], Counter(), {}
                    ws_prev_dates = sorted(
                        {
                            (datetime.strptime(d, "%Y-%m-%d").replace(tzinfo=UTC) - timedelta(days=1)).strftime(
                                "%Y-%m-%d"
                            )
                            for d in date_list
                        }
                    )
                    ws_window_dates = sorted(set(date_list) | set(ws_prev_dates))
                    where_parts.append(
                        "(strftime(captured_at_utc, '%Y-%m-%d') = ANY(?) OR "
                        "(source_name = 'polymarket' AND endpoint_name = 'ws_market' "
                        "AND strftime(captured_at_utc, '%Y-%m-%d') = ANY(?)))"
                    )
                    params.extend([date_list, ws_window_dates])
                observations.extend(
                    con.execute(
                        f"SELECT source_name, endpoint_name, request_url, request_key, captured_at_utc, payload_sha256 "
                        f"FROM read_parquet({obs_sql}, {_PQ_OPTS}) "
                        f"WHERE {' AND '.join(where_parts)} "
                        "ORDER BY captured_at_utc ASC, source_name ASC, endpoint_name ASC, request_key ASC",
                        params,
                    ).fetchall()
                )
        elif obs_paths:
            obs_sql = "[" + ", ".join(f"'{sql_path(lake.root_dir / rel)}'" for rel in obs_paths) + "]"
            observations.extend(
                con.execute(
                    f"SELECT source_name, endpoint_name, request_url, request_key, captured_at_utc, payload_sha256 "
                    f"FROM read_parquet({obs_sql}, {_PQ_OPTS}) "
                    "WHERE http_status = 200 AND not_modified = false AND payload_sha256 IS NOT NULL "
                    "ORDER BY captured_at_utc ASC, source_name ASC, endpoint_name ASC, request_key ASC"
                ).fetchall()
            )

        if spool_obs:
            if target_utc_dates is not None:
                ws_prev = {
                    (datetime.strptime(d, "%Y-%m-%d").replace(tzinfo=UTC) - timedelta(days=1)).strftime("%Y-%m-%d")
                    for d in target_utc_dates
                }
                ws_allowed = target_utc_dates | ws_prev
                for row in spool_obs:
                    dt_str = ensure_utc(row[4]).strftime("%Y-%m-%d")
                    if dt_str in target_utc_dates or (
                        row[0] == "polymarket" and row[1] == "ws_market" and dt_str in ws_allowed
                    ):
                        observations.append(row)
            else:
                observations.extend(spool_obs)
            observations.sort(key=lambda r: (ensure_utc(r[4]), str(r[0]), str(r[1]), str(r[3])))

        if not (ref_counts := Counter((str(r[0]), str(r[5])) for r in observations if r[0] and r[5])):
            return [], Counter(), {}

        blob_locations: dict[tuple[str, str], tuple[str, Any]] = {}
        if spool_blobs:
            for k, raw_zst in spool_blobs.items():
                if k in ref_counts:
                    blob_locations[k] = ("inline", raw_zst)

        missing_keys = [k for k in ref_counts if k not in blob_locations]
        if missing_keys and has_bundles:
            needed_list = sorted({sha for _, sha in missing_keys})
            rows = con.execute(
                f"WITH needed_shas AS (SELECT unnest(?::VARCHAR[]) AS payload_sha256) "
                f"SELECT b.source_name, b.payload_sha256, b.bundle_rel_path, b.block_offset, b.block_length, "
                f"b.item_offset, b.item_length "
                f"FROM read_parquet('{sql_path(bundles_dir / '**' / '*.parquet')}', {_PQ_OPTS}) b "
                "INNER JOIN needed_shas n ON b.payload_sha256 = n.payload_sha256 "
                "QUALIFY row_number() OVER (PARTITION BY b.source_name, b.payload_sha256 ORDER BY b.first_seen_utc ASC) = 1",
                [needed_list],
            ).fetchall()
            for src, sha, brel, boff, blen, ioff, ilen in rows:
                if src and sha and brel and (k := (str(src), str(sha))) in ref_counts and k not in blob_locations:
                    blob_locations[k] = ("bundle", (str(brel), int(boff), int(blen), int(ioff), int(ilen)))
    finally:
        con.close()

    return observations, ref_counts, blob_locations


def _parse_bronze_markets(
    lake: store.LakeStore,
    poly_token_index: dict[str, dict[str, Any]],
    *,
    obs_paths: Sequence[str] | None = None,
    target_utc_dates: AbstractSet[str] | None = None,
    spool_obs: Sequence[tuple[Any, ...]] = (),
    spool_blobs: Mapping[tuple[str, str], bytes] | None = None,
    collapse_quotes: bool = True,
    ws_latest_bbo: dict[str, tuple[datetime, float | None, float | None, float | None]] | None = None,
) -> dict[str, pl.DataFrame]:
    observations, ref_counts, blob_locations = _load_observations_and_blob_index(
        lake,
        obs_paths,
        target_utc_dates=target_utc_dates,
        spool_obs=spool_obs,
        spool_blobs=spool_blobs,
    )
    if not blob_locations:
        return {}

    def _block_id(key: tuple[str, str]) -> tuple[str, str]:
        kind, spec = blob_locations[key]
        if kind == "bundle":
            return ("bundle", f"{spec[0]}:{spec[1]}")
        return ("inline", f"{key[0]}:{key[1]}")

    def _block_sort_key(key: tuple[str, str]) -> tuple[int, str, int, int]:
        kind, spec = blob_locations[key]
        if kind == "bundle":
            return (0, str(spec[0]), int(spec[1]), int(spec[3]))
        return (1, key[1], 0, 0)

    block_ref_counts: Counter[tuple[str, str]] = Counter()
    for src, _, _, _, _, sha in observations:
        k = (str(src), str(sha))
        if k in blob_locations:
            block_ref_counts[_block_id(k)] += 1

    resolver = EntityResolver.from_silver_nfl_dir(lake.silver_nfl_dir)
    decoded_cache: OrderedDict[tuple[str, str], object] = OrderedDict()
    block_cache: OrderedDict[tuple[str, str], bytes] = OrderedDict()
    block_cache_bytes = 0
    miss = object()

    def _evict_block_cache_if_needed() -> None:
        nonlocal block_cache_bytes
        while block_cache_bytes > _BLOCK_CACHE_MAX_BYTES and block_cache:
            _, evicted = block_cache.popitem(last=False)
            block_cache_bytes -= len(evicted)

    def _drop_block_if_done(bid: tuple[str, str]) -> None:
        nonlocal block_cache_bytes
        if block_ref_counts[bid] <= 0 and bid[0] == "bundle" and (removed := block_cache.pop(bid, None)) is not None:
            block_cache_bytes -= len(removed)

    def _consume(key: tuple[str, str]) -> object:
        nonlocal block_cache_bytes
        if key not in blob_locations:
            return miss
        bid = _block_id(key)
        ref_counts[key] -= 1
        rem_sha = ref_counts[key]
        block_ref_counts[bid] -= 1
        rem_block = block_ref_counts[bid]

        if (payload := decoded_cache.pop(key, miss)) is not miss:
            if rem_sha > 0:
                decoded_cache[key] = payload
            _drop_block_if_done(bid)
            return payload

        kind, spec = blob_locations[key]
        raw_bytes: bytes | None = None
        try:
            if kind == "bundle":
                brel, boff, blen, ioff, ilen = spec
                if (block_raw := block_cache.get(bid)) is None:
                    with open(lake.markets_dir / brel, "rb") as handle:
                        handle.seek(boff)
                        compressed = handle.read(blen)
                    block_raw = zstd.decompress(compressed)
                    if rem_block > 0:
                        block_cache[bid] = block_raw
                        block_cache_bytes += len(block_raw)
                        _evict_block_cache_if_needed()
                else:
                    block_cache.move_to_end(bid)
                raw_bytes = block_raw[ioff : ioff + ilen]
            else:
                raw_bytes = zstd.decompress(spec)
        except ValueError, OSError:
            blob_locations.pop(key, None)
            _drop_block_if_done(bid)
            return miss

        _drop_block_if_done(bid)
        if raw_bytes is None:
            return miss
        try:
            payload = json.loads(raw_bytes)
        except ValueError:
            blob_locations.pop(key, None)
            return miss
        if rem_sha > 0:
            decoded_cache[key] = payload
            if len(decoded_cache) > _DECODED_BLOB_CACHE_MAX:
                decoded_cache.popitem(last=False)
        return payload

    poly_token_ts: dict[str, tuple[datetime, str]] = {}
    quote_buf: list[dict[str, Any]] = []
    quote_chunks: list[pl.DataFrame] = []
    last_quote_ts: datetime | None = None

    pass1_obs: list[tuple[tuple[int, str, int, int], datetime, str, str, str, tuple[str, str]]] = []
    deferred_poly_ws: list[tuple[tuple[int, str, int, int], datetime, tuple[str, str]]] = []

    for src, ep, _url, rkey, captured_raw, sha in observations:
        key = (str(src), str(sha))
        if key not in blob_locations:
            continue
        ts = ensure_utc(captured_raw)
        bsort = _block_sort_key(key)
        if src == "polymarket" and ep == "ws_market":
            deferred_poly_ws.append((bsort, ts, key))
        else:
            pass1_obs.append((bsort, ts, str(src), str(ep), str(rkey or ""), key))

    pass1_obs.sort(key=lambda item: (item[0], item[1], item[2], item[3], item[4]))
    deferred_poly_ws.sort(key=lambda item: (item[1], item[0]))

    def _flush_quotes() -> None:
        if not quote_buf:
            return
        df = pl.DataFrame(quote_buf, schema=_TABLE_SCHEMAS["market_quote"])
        quote_chunks.append(_collapse_market_quote_scd2(df) if collapse_quotes else df)
        quote_buf.clear()

    def _append_quotes(ts: datetime, rows: Sequence[dict[str, Any]]) -> None:
        nonlocal last_quote_ts
        if len(quote_buf) >= _CHUNK_FLUSH_ROWS and last_quote_ts != ts:
            _flush_quotes()
        last_quote_ts = ts
        quote_buf.extend(rows)

    for _, ts, src, ep, rkey, key in pass1_obs:
        if (payload := _consume(key)) is miss:
            continue
        quotes: Sequence[dict[str, Any]] = ()
        if src == "bovada" and ep == "coupon":
            quotes = parsers.parse_bovada_coupon(payload, captured_at_utc=ts, resolver=resolver)
        elif src == "kalshi" and ep == "markets":
            quotes = parsers.parse_kalshi_markets(payload, captured_at_utc=ts, resolver=resolver)
        elif src == "polymarket" and ep == "events":
            quotes, t_idx = parsers.parse_polymarket_events(payload, captured_at_utc=ts, resolver=resolver)
            order_stamp = (ts, rkey)
            for tok, tmeta in t_idx.items():
                prev_stamp = poly_token_ts.get(tok)
                if prev_stamp is None or order_stamp >= prev_stamp:
                    poly_token_ts[tok] = order_stamp
                    poly_token_index[tok] = tmeta
        if quotes:
            _append_quotes(ts, quotes)

    bbo_state = {} if ws_latest_bbo is None else ws_latest_bbo
    for _, ts, key in deferred_poly_ws:
        if (payload := _consume(key)) is miss:
            continue
        if ws_quotes := parsers.parse_polymarket_ws_batch(
            payload, fallback_captured_at_utc=ts, token_index=poly_token_index, latest_bbo=bbo_state
        ):
            _append_quotes(ts, ws_quotes)

    _flush_quotes()
    decoded_cache.clear()
    block_cache.clear()
    gc.collect()
    return _partition_chunks_by_utc_day("market_quote", quote_chunks, collapse_quotes=collapse_quotes)


@dataclass(frozen=True)
class _PartitionedTableBaseline:
    partitions: dict[str, store.MarketPartitionRecord]
    empty_file: tuple[Path, str] | None = None


@dataclass(frozen=True)
class _IncrementalBaseline:
    partitioned: _PartitionedTableBaseline
    poly_token_index: dict[str, dict[str, Any]]
    poly_ws_bbo: dict[str, tuple[datetime, float | None, float | None, float | None]]
    new_obs: list[str]


def _has_out_of_order_late_arrival(existing_day: pl.DataFrame, delta_day: pl.DataFrame) -> bool:
    if delta_day.is_empty() or existing_day.is_empty():
        return False
    series_keys = ["source_name", "source_market_id", "selection_key"]
    max_seen = existing_day.group_by(series_keys).agg(pl.col("last_seen_at_utc").max().alias("_max_seen"))
    min_cap = delta_day.group_by(series_keys).agg(pl.col("captured_at_utc").min().alias("_min_cap"))
    return (
        not min_cap.join(max_seen, on=series_keys, how="inner")
        .filter(pl.col("_min_cap") <= pl.col("_max_seen"))
        .is_empty()
    )


def _write_partition_file(
    lake: store.LakeStore,
    staged_dir: Path,
    name: str,
    prefix: str,
    dt: str,
    part_df: pl.DataFrame,
    known_file_rows: dict[Path, int],
) -> tuple[str, str, store.MarketPartitionRecord]:
    filename = f"{prefix}_{dt}.parquet"
    out_path = staged_dir / name / filename
    out_path.parent.mkdir(parents=True, exist_ok=True)
    part_df.write_parquet(out_path, compression="zstd")
    sha = store.compute_file_sha256(out_path, bypass_cache=True)
    rel = lake.relative_posix_path(lake.silver_markets_dir / name / filename)
    return (
        rel,
        sha,
        store.MarketPartitionRecord(
            dt=dt,
            filename=filename,
            row_count=part_df.height,
            sha256=sha,
        ),
    )


def _stage_partitioned_parts(
    lake: store.LakeStore,
    staged_dir: Path,
    name: str,
    parts: Mapping[str, pl.DataFrame],
    known_file_rows: dict[Path, int],
) -> tuple[store.CoreTableRecord, dict[str, store.MarketPartitionRecord], list[Path]]:
    prefix = _PARTITION_PREFIXES[name]
    non_empty = {dt: df for dt, df in sorted(parts.items()) if not df.is_empty()}
    if not non_empty:
        empty_name = f"{prefix}_empty.parquet"
        out_path = staged_dir / name / empty_name
        out_path.parent.mkdir(parents=True, exist_ok=True)
        pl.DataFrame(schema=_TABLE_SCHEMAS[name]).write_parquet(out_path, compression="zstd")
        sha = store.compute_file_sha256(out_path, bypass_cache=True)
        rel = lake.relative_posix_path(lake.silver_markets_dir / name / empty_name)
        known_file_rows[out_path] = 0
        return store.CoreTableRecord(rows=0, files={rel: sha}), {}, [out_path]

    files: dict[str, str] = {}
    meta_by_dt: dict[str, store.MarketPartitionRecord] = {}
    total_rows = 0
    written_paths: list[Path] = []
    for dt, part_df in non_empty.items():
        rel, sha, meta = _write_partition_file(lake, staged_dir, name, prefix, dt, part_df, known_file_rows)
        files[rel] = sha
        meta_by_dt[dt] = meta
        total_rows += part_df.height
        written_paths.append(staged_dir / name / meta.filename)
    return store.CoreTableRecord(rows=total_rows, files=files), meta_by_dt, written_paths


def _link_existing_partition(
    lake: store.LakeStore,
    staged_dir: Path,
    name: str,
    meta: store.MarketPartitionRecord,
    files: dict[str, str],
    known_file_rows: dict[Path, int],
) -> int:
    src = lake.silver_markets_dir / name / meta.filename
    dst = staged_dir / name / meta.filename
    store.hardlink_or_copyfile(src, dst)
    files[lake.relative_posix_path(src)] = meta.sha256
    known_file_rows[dst] = meta.row_count
    return meta.row_count


def _stage_incremental_partitioned_table(
    lake: store.LakeStore,
    staged_dir: Path,
    name: str,
    base_part: _PartitionedTableBaseline,
    delta_parts: Mapping[str, pl.DataFrame],
    known_file_rows: dict[Path, int],
    *,
    rebuilt_days: Mapping[str, pl.DataFrame] | None = None,
) -> tuple[store.CoreTableRecord, dict[str, store.MarketPartitionRecord], list[Path]]:
    keys = list(_TABLE_KEYS[name])
    prefix = _PARTITION_PREFIXES[name]
    rebuilt = dict(rebuilt_days or {})
    non_empty_deltas = {dt: df for dt, df in delta_parts.items() if not df.is_empty()}
    if not non_empty_deltas and not rebuilt:
        if base_part.partitions:
            files: dict[str, str] = {}
            total_rows = sum(
                _link_existing_partition(lake, staged_dir, name, meta, files, known_file_rows)
                for meta in base_part.partitions.values()
            )
            return store.CoreTableRecord(rows=total_rows, files=files), dict(base_part.partitions), []
        if base_part.empty_file is not None:
            src_empty, empty_sha = base_part.empty_file
            dst_empty = staged_dir / name / src_empty.name
            store.hardlink_or_copyfile(src_empty, dst_empty)
            known_file_rows[dst_empty] = 0
            return store.CoreTableRecord(rows=0, files={lake.relative_posix_path(src_empty): empty_sha}), {}, []
        return _stage_partitioned_parts(lake, staged_dir, name, {}, known_file_rows)

    files = {}
    meta_by_dt: dict[str, store.MarketPartitionRecord] = {}
    total_rows = 0
    dirty_paths: list[Path] = []
    for dt in sorted(base_part.partitions.keys() | non_empty_deltas.keys() | rebuilt.keys()):
        if dt in rebuilt:
            part_df = rebuilt[dt]
            if part_df.is_empty():
                continue
        elif dt not in non_empty_deltas:
            meta = base_part.partitions[dt]
            total_rows += _link_existing_partition(lake, staged_dir, name, meta, files, known_file_rows)
            meta_by_dt[dt] = meta
            continue
        else:
            delta_sub = non_empty_deltas[dt]
            if dt in base_part.partitions:
                existing_dt_df = pl.read_parquet(lake.silver_markets_dir / name / base_part.partitions[dt].filename)
                combined = pl.concat([existing_dt_df, delta_sub], how="vertical")
                part_df = (
                    _collapse_market_quote_scd2(combined) if name == "market_quote" else _dedup_sorted(combined, keys)
                )
            else:
                part_df = _collapse_market_quote_scd2(delta_sub) if name == "market_quote" else delta_sub
        rel, sha, meta = _write_partition_file(lake, staged_dir, name, prefix, dt, part_df, known_file_rows)
        files[rel] = sha
        meta_by_dt[dt] = meta
        total_rows += part_df.height
        dirty_paths.append(staged_dir / name / meta.filename)
    if not files:
        return _stage_partitioned_parts(lake, staged_dir, name, {}, known_file_rows)
    return store.CoreTableRecord(rows=total_rows, files=files), meta_by_dt, dirty_paths


def _try_load_incremental_baseline(
    lake: store.LakeStore, bronze_inputs: Mapping[str, str], silver_nfl_inputs: Mapping[str, str]
) -> _IncrementalBaseline | None:
    obs_pfx, bundle_pfx = "bronze/markets/observations/", "bronze/markets/bundles/"
    try:
        prior = lake.load_layer_state("markets_silver")
        if (
            prior is None
            or layer.find_layer_damage(lake, SILVER_MARKETS_LAYER_SPEC, after_recovery=True) is not None
            or prior.code_sha256 != store.hash_silver_markets_code()
            or prior.silver_nfl_inputs != silver_nfl_inputs
        ):
            return None
        prior_ob = {k: v for k, v in prior.bronze_market_inputs.items() if k.startswith((obs_pfx, bundle_pfx))}
        if not any(k.startswith(obs_pfx) for k in prior_ob) or any(
            bronze_inputs.get(k) != s for k, s in prior_ob.items()
        ):
            return None
        new_obs = sorted(k for k in bronze_inputs if k.startswith(obs_pfx) and k not in prior_ob)
        poly_token_index = _read_token_index_parquet(_poly_token_index_path(lake), prior.run_id)
        poly_ws_bbo = _read_ws_bbo_parquet(_poly_ws_bbo_path(lake), prior.run_id)
        if poly_token_index is None or poly_ws_bbo is None:
            return None
        rec = prior.tables.get("market_quote")
        if not rec or not rec.files:
            return None
        all_paths = [lake.root_dir / rel for rel in rec.files]
        if any(not target.is_file() for target in all_paths):
            return None
        actual_shas = store.hash_files_sha256(all_paths, lake_root=lake.root_dir, read_only=lake.read_only)
        for rel, expected_sha in rec.files.items():
            if actual_shas[lake.root_dir / rel] != expected_sha:
                return None

        for rel in rec.files:
            if pl.read_parquet_schema(lake.root_dir / rel) != _TABLE_SCHEMAS["market_quote"]:
                return None
        if rec.rows == 0:
            if len(rec.files) != 1:
                return None
            rel, sha = next(iter(rec.files.items()))
            empty_path = lake.root_dir / rel
            if pl.read_parquet(empty_path).height != 0:
                return None
            partitioned = _PartitionedTableBaseline(partitions={}, empty_file=(empty_path, sha))
        else:
            part_map = prior.partitions.get("market_quote")
            if not part_map:
                return None
            recorded_part_files = {
                lake.relative_posix_path(lake.silver_markets_dir / "market_quote" / meta.filename): meta.sha256
                for meta in part_map.values()
            }
            if recorded_part_files != dict(rec.files) or sum(m.row_count for m in part_map.values()) != rec.rows:
                return None
            partitioned = _PartitionedTableBaseline(partitions=dict(part_map))
    except OSError, ValueError, TypeError, pl.exceptions.PolarsError:
        return None
    return _IncrementalBaseline(
        partitioned=partitioned,
        poly_token_index=poly_token_index,
        poly_ws_bbo=poly_ws_bbo,
        new_obs=new_obs,
    )


def build_silver_markets_tables(
    lake: store.LakeStore,
    *,
    dry_run: bool = False,
    include_open_hour: bool = False,
) -> layer.LayerBuildSummary:
    """Build, validate, diff, and atomically publish `data/silver/markets/` tables."""

    def _stage(staged_dir: Path) -> layer.StagedLayerTables:
        bronze_inputs, silver_nfl_inputs = _collect_bronze_market_inputs(lake), _collect_silver_nfl_inputs(lake)
        spool_obs, spool_blobs = _load_spool_open_observations_and_blobs(lake) if include_open_hour else ([], {})
        baseline = _try_load_incremental_baseline(lake, bronze_inputs, silver_nfl_inputs)
        known_file_rows: dict[Path, int] = {}

        if baseline is not None:
            poly_token_index = baseline.poly_token_index
            ws_latest_bbo = dict(baseline.poly_ws_bbo)
            new_obs = baseline.new_obs
            delta_days = (
                _parse_bronze_markets(
                    lake,
                    poly_token_index,
                    obs_paths=new_obs,
                    spool_obs=spool_obs,
                    spool_blobs=spool_blobs,
                    collapse_quotes=False,
                    ws_latest_bbo=ws_latest_bbo,
                )
                if (new_obs or spool_obs)
                else {}
            )

            ooo_quote_dts: set[str] = set()
            quote_base = baseline.partitioned
            for dt, delta_sub in delta_days.items():
                if not delta_sub.is_empty() and dt in quote_base.partitions:
                    existing_dt_df = pl.read_parquet(
                        lake.silver_markets_dir / "market_quote" / quote_base.partitions[dt].filename
                    )
                    if _has_out_of_order_late_arrival(existing_dt_df, delta_sub):
                        ooo_quote_dts.add(dt)

            rebuilt_quote_days: dict[str, pl.DataFrame] = {}
            if ooo_quote_dts:
                rebuilt_days = _parse_bronze_markets(
                    lake,
                    poly_token_index,
                    obs_paths=None,
                    target_utc_dates=ooo_quote_dts,
                    spool_obs=spool_obs,
                    spool_blobs=spool_blobs,
                    collapse_quotes=True,
                )
                rebuilt_quote_days = {
                    dt: rebuilt_days.get(dt, pl.DataFrame(schema=_TABLE_SCHEMAS["market_quote"]))
                    for dt in ooo_quote_dts
                }

            rec, part_meta, dirty_paths = _stage_incremental_partitioned_table(
                lake,
                staged_dir,
                "market_quote",
                quote_base,
                delta_days,
                known_file_rows,
                rebuilt_days=rebuilt_quote_days,
            )
            dirty_view_paths: dict[str, list[Path]] | None = {"market_quote": dirty_paths}
            build_mode, parsed_obs_count = "incremental", len(new_obs)
        else:
            poly_token_index = {}
            ws_latest_bbo = {}
            day_maps = _parse_bronze_markets(
                lake,
                poly_token_index,
                spool_obs=spool_obs,
                spool_blobs=spool_blobs,
                ws_latest_bbo=ws_latest_bbo,
            )
            rec, part_meta, _ = _stage_partitioned_parts(lake, staged_dir, "market_quote", day_maps, known_file_rows)
            dirty_view_paths = None
            build_mode = "full"
            parsed_obs_count = sum(1 for k in bronze_inputs if k.startswith("bronze/markets/observations/"))

        def _make_state(run_id: str, built_at: str, tables: dict[str, Any]) -> store.MarketsSilverState:
            return store.MarketsSilverState(
                run_id=run_id,
                built_at=built_at,
                bronze_market_inputs=bronze_inputs,
                silver_nfl_inputs=silver_nfl_inputs,
                tables=tables,
                partitions={"market_quote": part_meta},
                code_sha256=store.hash_silver_markets_code(),
            )

        def _post_publish(run_id: str) -> None:
            _write_token_index_parquet(
                _poly_token_index_path(lake),
                poly_token_index,
                run_id=run_id,
                build_mode=build_mode,
                parsed_obs_count=parsed_obs_count,
            )
            _write_ws_bbo_parquet(_poly_ws_bbo_path(lake), ws_latest_bbo, run_id=run_id)

        return layer.StagedLayerTables(
            table_rows={"market_quote": rec.rows},
            table_records={"market_quote": rec},
            make_state=_make_state,
            post_publish=_post_publish,
            known_file_rows=known_file_rows,
            dirty_view_paths=dirty_view_paths,
        )

    return layer.publish_frame_layer(
        lake,
        SILVER_MARKETS_LAYER_SPEC,
        run_id_prefix="mkt",
        error_type=SilverMarketsBuildFailed,
        summary_type=layer.LayerBuildSummary,
        stage_to_dir=_stage,
        checks_fn=checks.build_silver_markets_checks,
        dry_run=dry_run,
    )


def verify_silver_markets_tables(
    lake: store.LakeStore, *, deep: bool = False, snapshot: bool = False
) -> tuple[int, list[str]]:
    """Verify published `silver/markets/` files and DuckDB checks against `manifest/markets_silver_state.json`."""
    return layer.verify_layer_tables(
        lake,
        SILVER_MARKETS_LAYER_SPEC,
        deep=deep,
        snapshot=snapshot,
        build_checks=lambda _con, _state: checks.build_silver_markets_checks(),
    )
