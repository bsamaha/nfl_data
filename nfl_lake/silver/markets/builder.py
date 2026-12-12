"""Deterministic offline Silver Markets builder (`data/bronze/markets/` -> `data/silver/markets/`)."""

from __future__ import annotations

import gc
import json
import os
import shutil
from collections import Counter, OrderedDict
from collections.abc import Iterable, Mapping, Sequence
from compression import zstd
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import polars as pl

from nfl_lake.platform import layer, store
from nfl_lake.platform.clock import PerGameKickoffCutoff, as_of_polars_expr
from nfl_lake.platform.sql import open_utc_duckdb, sql_path
from nfl_lake.silver.markets import checks, parsers
from nfl_lake.silver.markets.entities import EntityResolver

SILVER_MARKET_TABLE_NAMES: tuple[str, ...] = ("market_event", "market_quote", "market_orderbook", "market_settlement")
_CHUNKED_TABLES: tuple[str, ...] = ("market_quote", "market_orderbook")
_PARTITION_PREFIXES: dict[str, str] = {"market_quote": "quote", "market_orderbook": "orderbook"}
_TABLE_KEYS: dict[str, tuple[str, ...]] = {
    "market_event": ("source_name", "source_event_id"),
    "market_quote": ("source_name", "source_market_id", "selection_key", "captured_at_utc"),
    "market_orderbook": ("source_name", "source_market_id", "token_side", "captured_at_utc"),
    "market_settlement": ("source_name", "source_market_id", "selection_key"),
}
_TABLE_SCHEMAS: dict[str, dict[str, pl.DataType]] = {
    "market_event": checks.parse_polars_schema(
        "source_name:s source_event_id:s event_scope:s event_title:s event_slug:s game_id:s "
        "season:i week:i away_team:s home_team:s kickoff_utc:t first_captured_at_utc:t "
        "latest_captured_at_utc:t entity_match_state:s"
    ),
    "market_quote": checks.parse_polars_schema(
        "source_name:s source_event_id:s source_market_id:s selection_key:s captured_at_utc:t "
        "game_id:s season:i week:i kickoff_utc:t team:s gsis_id:s player_name:s entity_match_state:s "
        "market_type:s prop_stat:s game_period:s is_alternate:b selection_side:s line_value:f "
        "american_odds:i decimal_odds:f implied_probability:f vig_free_probability:f bid_price:f "
        "ask_price:f bid_ask_spread:f volume_usd:f open_interest_contracts:f is_pre_kickoff:b "
        "last_seen_at_utc:t observation_count:i"
    ),
    "market_orderbook": checks.parse_polars_schema(
        "source_name:s source_event_id:s source_market_id:s token_side:s captured_at_utc:t "
        "game_id:s season:i week:i kickoff_utc:t bid_price:f ask_price:f midpoint_probability:f "
        "bid_ask_spread:f bid_level_count:i ask_level_count:i top3_bid_depth_usd:f "
        "top3_ask_depth_usd:f total_book_depth_usd:f is_pre_kickoff:b"
    ),
    "market_settlement": checks.parse_polars_schema(
        "source_name:s source_event_id:s source_market_id:s selection_key:s game_id:s "
        "season:i week:i team:s gsis_id:s market_type:s prop_stat:s line_value:f "
        "settlement_source:s settlement_value:f graded_stat_value:f settled_at_utc:t"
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
_PLAYER_PROP_STAT_TEXT = (
    "passing_yards:passing_yards passing_tds:passing_tds passing_attempts:attempts "
    "passing_completions:completions passing_interceptions:passing_interceptions "
    "rushing_yards:rushing_yards rushing_attempts:carries receiving_yards:receiving_yards receptions:receptions"
)
_PLAYER_PROP_STAT_COL = dict(item.split(":") for item in _PLAYER_PROP_STAT_TEXT.split())
_TD_PROP_STATS = frozenset({"anytime_td", "two_plus_tds", "three_plus_tds", "four_plus_tds"})
_TD_STAT_COLS = ("rushing_tds", "receiving_tds", "special_teams_tds")
_SETTLEMENT_QUOTE_KEYS = tuple(_TABLE_SCHEMAS["market_settlement"])[:12]
_PQ_OPTS = "hive_partitioning=true, union_by_name=true, hive_types_autocast=false"
_CHUNK_FLUSH_ROWS, _DECODED_BLOB_CACHE_MAX = 200_000, 16
_BOVADA_PRE_GAME_EXPR = (
    (pl.col("source_name") == "bovada")
    & (pl.col("game_period") == "game")
    & pl.col("is_pre_kickoff").eq(True).fill_null(False)
    & as_of_polars_expr(PerGameKickoffCutoff(), timestamp_col="captured_at_utc", kickoff_col="kickoff_utc")
)


class SilverMarketsBuildFailed(RuntimeError):
    """Raised when `silver build markets` fails publish-time checks or input reads."""


@dataclass(frozen=True)
class SilverMarketsBuildSummary(layer.LayerBuildSummary):
    """Result summary returned by `build_silver_markets_tables`."""


def _collect_bronze_market_inputs(lake: store.LakeStore) -> dict[str, str]:
    paths = [
        pq
        for subdir in ("observations", "blobs")
        if (root := lake.markets_dir / subdir).is_dir()
        for pq in sorted(root.rglob("*.parquet"))
        if pq.is_file()
    ]
    digests = store.hash_files_sha256(paths, lake_root=lake.root_dir, read_only=lake.read_only)
    return {lake.relative_posix_path(pq): digests[pq] for pq in paths}


def _collect_silver_nfl_inputs(lake: store.LakeStore) -> dict[str, str]:
    return checks.hash_existing_files(lake, lake.silver_nfl_dir, _SILVER_NFL_INPUT_TABLES)


SILVER_MARKETS_LAYER_SPEC = layer.LayerSpec(
    layer_key="markets_silver",
    layer_name="silver/markets",
    state_filename="markets_silver_state.json",
    report_filename="markets_quality_report.json",
    build_command="silver build markets",
    table_heading="silver/markets table",
    table_keys=_TABLE_KEYS,
    load_state_fn=lambda lake: lake.load_markets_silver_state(),
    save_state_fn=lambda lake, state: lake.save_markets_silver_state(state),
    load_report_fn=lambda lake: lake.load_markets_quality_report(),
    save_report_fn=lambda lake, quality: lake.save_markets_quality_report(quality),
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
    forbid_legacy_single_file=True,
    only_if_primary_inputs_exist=True,
    damage_check_mode="exists",
    register_views_in_verify=True,
    upstream_layer_name="bronze/markets",
    upstream_file_kind="input",
)


def _extract_kalshi_orderbook_ticker(request_url: str, request_key: str) -> str:
    if request_key.startswith("orderbook:"):
        return request_key.removeprefix("orderbook:").strip()
    parts = request_url.split("/markets/", 1)
    return parts[1].split("/orderbook", 1)[0].strip() if len(parts) == 2 else ""


def _grade_threshold(stat_val: float, line: float, side: str, *, allow_yes_no: bool = False) -> float | None:
    over, under = ({"over", "yes"}, {"under", "no"}) if allow_yes_no else ({"over"}, {"under"})
    if side not in over and side not in under:
        return None
    if stat_val == line:
        return 0.5
    return (1.0 if stat_val > line else 0.0) if side in over else (1.0 if stat_val < line else 0.0)


def _grade_single_quote(
    q: Mapping[str, Any], g: Mapping[str, Any], player_stats: Mapping[tuple[str, str], Mapping[str, Any]]
) -> tuple[float | None, float | None]:
    away, home = float(g["away_score"]), float(g["home_score"])
    mtype, side, line = q["market_type"], q["selection_side"], q["line_value"]
    if mtype in {"moneyline", "spread"} and side in {"home", "away"}:
        diff = (home - away) if side == "home" else (away - home)
        margin = diff if mtype == "moneyline" else (diff + line if line is not None else None)
        if margin is not None:
            return diff, (1.0 if margin > 0 else 0.5 if margin == 0 else 0.0)
    elif mtype == "total" and line is not None:
        return home + away, _grade_threshold(home + away, line, side)
    elif mtype == "team_prop" and q["prop_stat"] == "team_total" and line is not None and q["team"]:
        pts = home if q["team"] == g["home_team"] else (away if q["team"] == g["away_team"] else None)
        if pts is not None:
            return pts, _grade_threshold(pts, line, side)
    elif (
        mtype == "player_prop"
        and q["gsis_id"]
        and line is not None
        and (ps := player_stats.get((q["game_id"], q["gsis_id"])))
    ):
        prop = q["prop_stat"]
        stat = (
            (float(raw) if (raw := ps.get(_PLAYER_PROP_STAT_COL[prop])) is not None else 0.0)
            if prop in _PLAYER_PROP_STAT_COL
            else (sum(float(ps.get(col) or 0.0) for col in _TD_STAT_COLS) if prop in _TD_PROP_STATS else None)
        )
        if stat is not None:
            return stat, _grade_threshold(stat, line, side, allow_yes_no=True)
    return None, None


def _grade_bovada_settlements(
    lake: store.LakeStore, quote_frames: pl.DataFrame | Iterable[pl.DataFrame]
) -> pl.DataFrame:
    empty = pl.DataFrame(schema=_TABLE_SCHEMAS["market_settlement"])
    if not (game_path := lake.silver_nfl_dir / "game.parquet").is_file():
        return empty
    game_cols = ["game_id", "season", "week", "away_team", "home_team", "away_score", "home_score", "kickoff_utc"]
    played = pl.read_parquet(game_path, columns=game_cols).filter(
        pl.col("home_score").is_not_null() & pl.col("away_score").is_not_null()
    )
    if played.is_empty():
        return empty
    played_games = {str(r["game_id"]): r for r in played.iter_rows(named=True)}
    played_ids = list(played_games)
    frames = (quote_frames,) if isinstance(quote_frames, pl.DataFrame) else quote_frames
    bov_parts = [
        filtered
        for df in frames
        if not df.is_empty()
        and not (filtered := df.filter(_BOVADA_PRE_GAME_EXPR & pl.col("game_id").is_in(played_ids))).is_empty()
    ]
    if not bov_parts:
        return empty
    latest_bov = (
        (bov_parts[0] if len(bov_parts) == 1 else pl.concat(bov_parts, how="vertical"))
        .sort(["last_seen_at_utc", "captured_at_utc"])
        .unique(subset=["source_name", "source_market_id", "selection_key"], keep="last", maintain_order=True)
    )
    if latest_bov.is_empty():
        return empty
    player_stats: dict[tuple[str, str], dict[str, Any]] = {}
    if (pg_path := lake.silver_nfl_dir / "player_game.parquet").is_file():
        pg_schema = set(pl.read_parquet_schema(pg_path))
        wanted = [c for c in ("game_id", "gsis_id", *_PLAYER_PROP_STAT_COL.values(), *_TD_STAT_COLS) if c in pg_schema]
        pg_df = pl.read_parquet(pg_path, columns=wanted).filter(pl.col("game_id").is_in(list(played_games)))
        player_stats = {
            (str(r["game_id"]), str(r["gsis_id"])): r
            for r in pg_df.iter_rows(named=True)
            if r.get("game_id") and r.get("gsis_id")
        }
    graded = [
        {
            **{k: q[k] for k in _SETTLEMENT_QUOTE_KEYS},
            "settlement_source": "silver_nfl_boxscore",
            "settlement_value": settle_val,
            "graded_stat_value": stat_val,
            "settled_at_utc": played_games[q["game_id"]]["kickoff_utc"],
        }
        for q in latest_bov.iter_rows(named=True)
        for stat_val, settle_val in (_grade_single_quote(q, played_games[q["game_id"]], player_stats),)
        if settle_val is not None
    ]
    return pl.DataFrame(graded, schema=_TABLE_SCHEMAS["market_settlement"]) if graded else empty


def _poly_token_index_path(lake: store.LakeStore) -> Path:
    return lake.root_dir / "_cache" / "silver_markets" / "poly_token_index.json"


def _convert_token_index(raw_tokens: Mapping[str, Any], *, serialize: bool) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for token_id, meta in raw_tokens.items():
        if not isinstance(meta, Mapping):
            raise TypeError("corrupt token index entry")
        entry = dict(meta)
        kickoff = entry.get("kickoff_utc")
        if serialize and isinstance(kickoff, datetime):
            entry["kickoff_utc"] = checks.ensure_utc(kickoff).isoformat()
        elif not serialize and kickoff is not None:
            entry["kickoff_utc"] = checks.ensure_utc(kickoff)
        out[str(token_id)] = entry
    return out


def _to_sorted_frame(name: str, rows: Iterable[dict[str, Any]]) -> pl.DataFrame:
    keys, schema = list(_TABLE_KEYS[name]), _TABLE_SCHEMAS[name]
    return pl.DataFrame(row_list, schema=schema).sort(keys) if (row_list := list(rows)) else pl.DataFrame(schema=schema)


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


def _merge_settlement_frames(base: pl.DataFrame, additions: Sequence[pl.DataFrame]) -> pl.DataFrame:
    if not (non_empty := [df for df in additions if not df.is_empty()]):
        return base
    keys = list(_TABLE_KEYS["market_settlement"])
    return (
        pl.concat([base, *non_empty], how="vertical")
        .with_row_index("_ord")
        .sort(["settled_at_utc", "_ord"], nulls_last=False)
        .unique(subset=keys, keep="last", maintain_order=True)
        .drop("_ord")
        .sort(keys)
    )


def _has_parquets(directory: Path) -> bool:
    return directory.is_dir() and any(directory.rglob("*.parquet"))


def _load_observations_and_blob_index(
    lake: store.LakeStore, obs_paths: Sequence[str] | None
) -> tuple[list[tuple[Any, ...]], Counter[tuple[str, str]], dict[tuple[str, str], str]]:
    blobs_dir = lake.markets_dir / "blobs"
    if not _has_parquets(blobs_dir):
        return [], Counter(), {}
    if obs_paths is None:
        if not _has_parquets(obs_dir := lake.markets_dir / "observations"):
            return [], Counter(), {}
        obs_sql = f"'{sql_path(obs_dir / '**' / '*.parquet')}'"
    elif obs_paths:
        obs_sql = "[" + ", ".join(f"'{sql_path(lake.root_dir / rel)}'" for rel in obs_paths) + "]"
    else:
        return [], Counter(), {}

    con = open_utc_duckdb()
    try:
        observations = con.execute(
            f"SELECT source_name, endpoint_name, request_url, request_key, captured_at_utc, payload_sha256 "
            f"FROM read_parquet({obs_sql}, {_PQ_OPTS}) "
            "WHERE http_status = 200 AND not_modified = false AND payload_sha256 IS NOT NULL "
            "ORDER BY captured_at_utc ASC, source_name ASC, endpoint_name ASC, request_key ASC"
        ).fetchall()
        if not (ref_counts := Counter((str(r[0]), str(r[5])) for r in observations if r[0] and r[5])):
            return [], Counter(), {}
        needed_list = sorted({s for _, s in ref_counts})
        rows = con.execute(
            f"WITH needed_shas AS (SELECT unnest(?::VARCHAR[]) AS payload_sha256) "
            f"SELECT b.source_name, b.payload_sha256, b.filename "
            f"FROM read_parquet('{sql_path(blobs_dir / '**' / '*.parquet')}', filename=true, {_PQ_OPTS}) b "
            "INNER JOIN needed_shas n ON b.payload_sha256 = n.payload_sha256 "
            "QUALIFY row_number() OVER (PARTITION BY b.source_name, b.payload_sha256 ORDER BY b.first_seen_utc ASC) = 1",
            [needed_list],
        ).fetchall()
    finally:
        con.close()
    blob_files = {
        k: str(fname) for src, sha, fname in rows if src and sha and fname and (k := (str(src), str(sha))) in ref_counts
    }
    return observations, ref_counts, blob_files


def _parse_bronze_markets(
    lake: store.LakeStore,
    poly_token_index: dict[str, dict[str, Any]],
    *,
    obs_paths: Sequence[str] | None = None,
    collapse_quotes: bool = True,
) -> tuple[dict[str, pl.DataFrame], dict[str, dict[str, pl.DataFrame]]]:
    observations, ref_counts, blob_files = _load_observations_and_blob_index(lake, obs_paths)
    if not blob_files:
        return (
            {name: pl.DataFrame(schema=_TABLE_SCHEMAS[name]) for name in ("market_event", "market_settlement")},
            {name: {} for name in _CHUNKED_TABLES},
        )

    resolver = EntityResolver.from_silver_nfl_dir(lake.silver_nfl_dir)
    decoded_cache: OrderedDict[tuple[str, str], object] = OrderedDict()
    raw_blobs: dict[tuple[str, str], bytes] = {}
    miss = object()

    def _consume(key: tuple[str, str]) -> object:
        ref_counts[key] -= 1
        rem = ref_counts[key]
        if (payload := decoded_cache.pop(key, miss)) is not miss:
            if rem > 0:
                decoded_cache[key] = payload
            else:
                raw_blobs.pop(key, None)
            return payload
        if key not in raw_blobs:
            if (blob_path := blob_files.get(key)) is None:
                return miss
            df = pl.read_parquet(blob_path, columns=["source_name", "payload_sha256", "payload_zstd"])
            for src_v, sha_v, raw_zst in df.iter_rows():
                if raw_zst is not None and src_v is not None and sha_v is not None:
                    k = (str(src_v), str(sha_v))
                    if blob_files.get(k) == blob_path and (k == key or ref_counts.get(k, 0) > 0):
                        raw_blobs[k] = bytes(raw_zst)
        if (raw_zst := raw_blobs.pop(key, None) if rem <= 0 else raw_blobs.get(key)) is None:
            return miss
        try:
            payload = json.loads(zstd.decompress(raw_zst))
        except ValueError, OSError:
            raw_blobs.pop(key, None)
            blob_files.pop(key, None)
            return miss
        if rem > 0:
            decoded_cache[key] = payload
            if len(decoded_cache) > _DECODED_BLOB_CACHE_MAX:
                decoded_cache.popitem(last=False)
        return payload

    events: dict[tuple[str, str], dict[str, Any]] = {}
    settlements: dict[tuple[str, str, str], dict[str, Any]] = {}
    buffers: dict[str, list[dict[str, Any]]] = {t: [] for t in _CHUNKED_TABLES}
    chunks: dict[str, list[pl.DataFrame]] = {t: [] for t in _CHUNKED_TABLES}
    last_ts: dict[str, datetime | None] = dict.fromkeys(_CHUNKED_TABLES)
    deferred_poly_books: list[tuple[datetime, tuple[str, str]]] = []
    deferred_poly_ws: list[tuple[datetime, tuple[str, str]]] = []

    def _record_settlement(row: dict[str, Any]) -> None:
        sk = (row["source_name"], row["source_market_id"], row["selection_key"])
        ex, row_ts = settlements.get(sk), row["settled_at_utc"]
        if ex is None or ex["settled_at_utc"] is None or (row_ts is not None and row_ts >= ex["settled_at_utc"]):
            settlements[sk] = row

    def _flush(table: str) -> None:
        if not (buf := buffers[table]):
            return
        df = pl.DataFrame(buf, schema=_TABLE_SCHEMAS[table])
        if table == "market_quote":
            chunks[table].append(_collapse_market_quote_scd2(df) if collapse_quotes else df)
        else:
            chunks[table].append(df.unique(subset=list(_TABLE_KEYS[table]), keep="last", maintain_order=True))
        buf.clear()

    def _append_chunked(table: str, ts: datetime, rows: Iterable[dict[str, Any]]) -> None:
        buf = buffers[table]
        if len(buf) >= _CHUNK_FLUSH_ROWS and last_ts[table] != ts:
            _flush(table)
        last_ts[table] = ts
        buf.extend(rows)

    for src, ep, url, rkey, captured_raw, sha in observations:
        key = (str(src), str(sha))
        if key not in blob_files:
            continue
        ts = checks.ensure_utc(captured_raw)
        if src == "polymarket" and ep == "books":
            deferred_poly_books.append((ts, key))
            continue
        if src == "polymarket" and ep == "ws_market":
            deferred_poly_ws.append((ts, key))
            continue
        if (payload := _consume(key)) is miss:
            continue
        ev = quotes = settles = ()
        if src == "bovada" and ep == "coupon":
            ev, quotes = parsers.parse_bovada_coupon(payload, captured_at_utc=ts, resolver=resolver)
        elif src == "kalshi" and ep == "markets":
            ev, quotes, settles = parsers.parse_kalshi_markets(payload, captured_at_utc=ts, resolver=resolver)
        elif src == "polymarket" and ep == "events":
            ev, quotes, settles, t_idx = parsers.parse_polymarket_events(payload, captured_at_utc=ts, resolver=resolver)
            poly_token_index.update(t_idx)
        elif (
            src == "kalshi"
            and ep == "orderbook"
            and (ticker := _extract_kalshi_orderbook_ticker(str(url or ""), str(rkey or "")))
            and (ob := parsers.parse_kalshi_orderbook(payload, ticker=ticker, captured_at_utc=ts, resolver=resolver))
        ):
            _append_chunked("market_orderbook", ts, (ob,))
        for row in ev:
            ek = (row["source_name"], row["source_event_id"])
            if (ex := events.get(ek)) is None:
                events[ek] = row
            else:
                first_ts = min(ex["first_captured_at_utc"], row["first_captured_at_utc"])
                if row["latest_captured_at_utc"] >= ex["latest_captured_at_utc"]:
                    ex.update(row)
                ex["first_captured_at_utc"] = first_ts
        if quotes:
            _append_chunked("market_quote", ts, quotes)
        for row in settles:
            _record_settlement(row)

    _flush("market_orderbook")
    last_ts["market_orderbook"] = None
    for ts, key in deferred_poly_books:
        if (payload := _consume(key)) is not miss:
            _append_chunked(
                "market_orderbook",
                ts,
                parsers.parse_polymarket_books(payload, captured_at_utc=ts, token_index=poly_token_index),
            )
    for ts, key in deferred_poly_ws:
        if (payload := _consume(key)) is not miss:
            ws_quotes, ws_orderbooks, ws_settles = parsers.parse_polymarket_ws_batch(
                payload, fallback_captured_at_utc=ts, token_index=poly_token_index
            )
            if ws_quotes:
                _append_chunked("market_quote", ts, ws_quotes)
            if ws_orderbooks:
                _append_chunked("market_orderbook", ts, ws_orderbooks)
            for row in ws_settles:
                _record_settlement(row)
    for t in _CHUNKED_TABLES:
        _flush(t)
    decoded_cache.clear()
    raw_blobs.clear()
    event_df = _to_sorted_frame("market_event", events.values())
    settle_df = _to_sorted_frame("market_settlement", settlements.values())
    events.clear()
    settlements.clear()
    gc.collect()
    return (
        {"market_event": event_df, "market_settlement": settle_df},
        {
            "market_quote": _partition_chunks_by_utc_day(
                "market_quote", chunks["market_quote"], collapse_quotes=collapse_quotes
            ),
            "market_orderbook": _partition_chunks_by_utc_day("market_orderbook", chunks["market_orderbook"]),
        },
    )


@dataclass(frozen=True)
class _PartitionedTableBaseline:
    partitions: dict[str, store.MarketPartitionRecord]
    empty_file: tuple[Path, str] | None = None
    legacy_frame: pl.DataFrame | None = None


@dataclass(frozen=True)
class _IncrementalBaseline:
    single_frames: dict[str, pl.DataFrame]
    partitioned: dict[str, _PartitionedTableBaseline]
    poly_token_index: dict[str, dict[str, Any]]
    new_obs: list[str]


def _hardlink_or_copy(src: Path, dst: Path) -> None:
    dst.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.link(src, dst)
    except OSError:
        shutil.copy2(src, dst)


def _split_by_utc_date(df: pl.DataFrame, table_name: str) -> dict[str, pl.DataFrame]:
    if df.is_empty():
        return {}
    keys = list(_TABLE_KEYS[table_name])
    with_dt = df.with_columns(
        pl.col("captured_at_utc").dt.convert_time_zone("UTC").dt.strftime("%Y-%m-%d").alias("_dt")
    )
    parts = with_dt.partition_by("_dt", as_dict=True, maintain_order=True)
    out: dict[str, pl.DataFrame] = {}
    for dt_key, sub in sorted(parts.items(), key=lambda item: str(item[0])):
        dt_str = str(dt_key[0] if isinstance(dt_key, tuple) else dt_key)
        day_df = sub.drop("_dt")
        out[dt_str] = _collapse_market_quote_scd2(day_df) if table_name == "market_quote" else day_df.sort(keys)
    return out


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
    min_ts = checks.ensure_utc(part_df.get_column("captured_at_utc").min()).isoformat()
    max_ts = checks.ensure_utc(part_df.get_column("captured_at_utc").max()).isoformat()
    known_file_rows[out_path] = part_df.height
    return (
        rel,
        sha,
        store.MarketPartitionRecord(
            dt=dt,
            filename=filename,
            row_count=part_df.height,
            min_captured_at_utc=min_ts,
            max_captured_at_utc=max_ts,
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
    _hardlink_or_copy(src, dst)
    files[lake.relative_posix_path(src)] = meta.sha256
    known_file_rows[dst] = meta.row_count
    return meta.row_count


def _merge_day_frame(
    name: str, existing_df: pl.DataFrame, delta_df: pl.DataFrame, keys: list[str]
) -> pl.DataFrame | None:
    if name == "market_quote":
        if _has_out_of_order_late_arrival(existing_df, delta_df):
            return None
        return _collapse_market_quote_scd2(pl.concat([existing_df, delta_df], how="vertical"))
    return _dedup_sorted(pl.concat([existing_df, delta_df], how="vertical"), keys)


def _stage_incremental_partitioned_table(
    lake: store.LakeStore,
    staged_dir: Path,
    name: str,
    base_part: _PartitionedTableBaseline,
    delta_parts: Mapping[str, pl.DataFrame],
    known_file_rows: dict[Path, int],
) -> tuple[store.CoreTableRecord, dict[str, store.MarketPartitionRecord], list[Path]] | None:
    keys = list(_TABLE_KEYS[name])
    if base_part.legacy_frame is not None:
        existing_parts = _split_by_utc_date(base_part.legacy_frame, name)
        merged_parts: dict[str, pl.DataFrame] = {}
        for dt in sorted(existing_parts.keys() | delta_parts.keys()):
            if dt in existing_parts and dt in delta_parts:
                if (merged := _merge_day_frame(name, existing_parts[dt], delta_parts[dt], keys)) is None:
                    return None
                merged_parts[dt] = merged
            elif dt in existing_parts:
                merged_parts[dt] = existing_parts[dt]
            else:
                d_df = delta_parts[dt]
                merged_parts[dt] = _collapse_market_quote_scd2(d_df) if name == "market_quote" else d_df
        return _stage_partitioned_parts(lake, staged_dir, name, merged_parts, known_file_rows)

    prefix = _PARTITION_PREFIXES[name]
    non_empty_deltas = {dt: df for dt, df in delta_parts.items() if not df.is_empty()}
    if not non_empty_deltas:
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
            _hardlink_or_copy(src_empty, dst_empty)
            known_file_rows[dst_empty] = 0
            return store.CoreTableRecord(rows=0, files={lake.relative_posix_path(src_empty): empty_sha}), {}, []
        return _stage_partitioned_parts(lake, staged_dir, name, {}, known_file_rows)

    files = {}
    meta_by_dt: dict[str, store.MarketPartitionRecord] = {}
    total_rows = 0
    dirty_paths: list[Path] = []
    for dt in sorted(base_part.partitions.keys() | non_empty_deltas.keys()):
        if dt not in non_empty_deltas:
            meta = base_part.partitions[dt]
            total_rows += _link_existing_partition(lake, staged_dir, name, meta, files, known_file_rows)
            meta_by_dt[dt] = meta
            continue
        delta_sub = non_empty_deltas[dt]
        if dt in base_part.partitions:
            existing_dt_df = pl.read_parquet(lake.silver_markets_dir / name / base_part.partitions[dt].filename)
            if (part_df := _merge_day_frame(name, existing_dt_df, delta_sub, keys)) is None:
                return None
        else:
            part_df = _collapse_market_quote_scd2(delta_sub) if name == "market_quote" else delta_sub
        rel, sha, meta = _write_partition_file(lake, staged_dir, name, prefix, dt, part_df, known_file_rows)
        files[rel] = sha
        meta_by_dt[dt] = meta
        total_rows += part_df.height
        dirty_paths.append(staged_dir / name / meta.filename)
    return store.CoreTableRecord(rows=total_rows, files=files), meta_by_dt, dirty_paths


def _try_load_incremental_baseline(
    lake: store.LakeStore, bronze_inputs: Mapping[str, str], silver_nfl_inputs: Mapping[str, str]
) -> _IncrementalBaseline | None:
    obs_pfx, blob_pfx = "bronze/markets/observations/", "bronze/markets/blobs/"
    try:
        prior = lake.load_markets_silver_state()
        if (
            prior is None
            or find_silver_markets_damage(lake, after_recovery=True) is not None
            or prior.code_sha256 != store.hash_silver_markets_code()
            or prior.silver_nfl_inputs != silver_nfl_inputs
        ):
            return None
        prior_ob = {k: v for k, v in prior.bronze_market_inputs.items() if k.startswith((obs_pfx, blob_pfx))}
        if not any(k.startswith(obs_pfx) for k in prior_ob) or any(
            bronze_inputs.get(k) != s for k, s in prior_ob.items()
        ):
            return None
        new_obs = sorted(k for k in bronze_inputs if k.startswith(obs_pfx) and k not in prior_ob)
        sidecar = json.loads(_poly_token_index_path(lake).read_text(encoding="utf-8"))
        if (
            not isinstance(sidecar, Mapping)
            or sidecar.get("run_id") != prior.run_id
            or not isinstance(raw_tok := sidecar.get("tokens"), Mapping)
        ):
            return None
        poly_token_index = _convert_token_index(raw_tok, serialize=False)
        all_paths: list[Path] = []
        for name in SILVER_MARKET_TABLE_NAMES:
            rec = prior.tables.get(name)
            if not rec or not rec.files:
                return None
            for rel in rec.files:
                target = lake.root_dir / rel
                if not target.is_file():
                    return None
                all_paths.append(target)
        actual_shas = store.hash_files_sha256(all_paths, lake_root=lake.root_dir, read_only=lake.read_only)
        for name in SILVER_MARKET_TABLE_NAMES:
            for rel, expected_sha in prior.tables[name].files.items():
                if actual_shas[lake.root_dir / rel] != expected_sha:
                    return None

        single_frames: dict[str, pl.DataFrame] = {}
        partitioned: dict[str, _PartitionedTableBaseline] = {}
        for name in SILVER_MARKET_TABLE_NAMES:
            rec = prior.tables[name]
            if name not in _PARTITION_PREFIXES:
                df = pl.read_parquet(lake.silver_markets_dir / f"{name}.parquet")
                if df.schema != _TABLE_SCHEMAS[name] or df.height != rec.rows:
                    return None
                single_frames[name] = df
                continue

            single_path = lake.silver_markets_dir / f"{name}.parquet"
            single_rel = lake.relative_posix_path(single_path)
            if set(rec.files) == {single_rel} and single_path.is_file():
                df = pl.read_parquet(single_path)
                if df.schema != _TABLE_SCHEMAS[name] or df.height != rec.rows:
                    return None
                partitioned[name] = _PartitionedTableBaseline(partitions={}, legacy_frame=df)
                continue

            for rel in rec.files:
                if pl.read_parquet_schema(lake.root_dir / rel) != _TABLE_SCHEMAS[name]:
                    return None
            if rec.rows == 0:
                if len(rec.files) != 1:
                    return None
                rel, sha = next(iter(rec.files.items()))
                empty_path = lake.root_dir / rel
                if pl.read_parquet(empty_path).height != 0:
                    return None
                partitioned[name] = _PartitionedTableBaseline(partitions={}, empty_file=(empty_path, sha))
                continue

            part_map = prior.partitions.get(name)
            if not part_map:
                return None
            recorded_part_files = {
                lake.relative_posix_path(lake.silver_markets_dir / name / meta.filename): meta.sha256
                for meta in part_map.values()
            }
            if recorded_part_files != dict(rec.files) or sum(m.row_count for m in part_map.values()) != rec.rows:
                return None
            partitioned[name] = _PartitionedTableBaseline(partitions=dict(part_map))
    except OSError, ValueError, TypeError, pl.exceptions.PolarsError:
        return None
    return _IncrementalBaseline(
        single_frames=single_frames,
        partitioned=partitioned,
        poly_token_index=poly_token_index,
        new_obs=new_obs,
    )


def _merge_event_frame(existing_ev: pl.DataFrame, delta_ev: pl.DataFrame) -> pl.DataFrame:
    if delta_ev.is_empty():
        return existing_ev
    comb = pl.concat([existing_ev, delta_ev], how="vertical").with_row_index("_ord")
    first_ts = comb.group_by(["source_name", "source_event_id"]).agg(pl.col("first_captured_at_utc").min())
    return (
        comb.sort(["latest_captured_at_utc", "_ord"])
        .unique(subset=["source_name", "source_event_id"], keep="last", maintain_order=True)
        .drop(["_ord", "first_captured_at_utc"])
        .join(first_ts, on=["source_name", "source_event_id"], how="left")
        .select(list(_TABLE_SCHEMAS["market_event"]))
        .sort(list(_TABLE_KEYS["market_event"]))
    )


def build_silver_markets_tables(lake: store.LakeStore, *, dry_run: bool = False) -> SilverMarketsBuildSummary:
    """Build, validate, diff, and atomically publish `data/silver/markets/` tables."""

    def _stage(staged_dir: Path) -> layer.StagedLayerTables:
        bronze_inputs, silver_nfl_inputs = _collect_bronze_market_inputs(lake), _collect_silver_nfl_inputs(lake)
        baseline = _try_load_incremental_baseline(lake, bronze_inputs, silver_nfl_inputs)
        table_rows: dict[str, int] = {}
        table_records: dict[str, store.CoreTableRecord] = {}
        partitions_by_table: dict[str, dict[str, store.MarketPartitionRecord]] = {}
        known_file_rows: dict[Path, int] = {}
        dirty_view_paths: dict[str, list[Path]] | None = None
        incremental_ok = False

        if baseline is not None:
            poly_token_index = baseline.poly_token_index
            new_obs = baseline.new_obs
            if new_obs:
                delta_single, delta_days = _parse_bronze_markets(
                    lake, poly_token_index, obs_paths=new_obs, collapse_quotes=False
                )
            else:
                delta_single = {
                    n: pl.DataFrame(schema=_TABLE_SCHEMAS[n]) for n in ("market_event", "market_settlement")
                }
                delta_days = {n: {} for n in _CHUNKED_TABLES}
            staged_dirty: dict[str, list[Path]] = {}
            aborted = False
            for name in _CHUNKED_TABLES:
                staged_part = _stage_incremental_partitioned_table(
                    lake, staged_dir, name, baseline.partitioned[name], delta_days[name], known_file_rows
                )
                if staged_part is None:
                    aborted = True
                    break
                rec, part_meta, dirty_paths = staged_part
                table_rows[name] = rec.rows
                table_records[name] = rec
                partitions_by_table[name] = part_meta
                staged_dirty[name] = dirty_paths
            if aborted:
                shutil.rmtree(staged_dir, ignore_errors=True)
                staged_dir.mkdir(parents=True, exist_ok=True)
                table_rows.clear()
                table_records.clear()
                partitions_by_table.clear()
                known_file_rows.clear()
            else:
                incremental_ok = True
                dirty_view_paths = staged_dirty
                event_df = _merge_event_frame(baseline.single_frames["market_event"], delta_single["market_event"])
                delta_quotes = [df for df in delta_days["market_quote"].values() if not df.is_empty()]
                affected_gids = (
                    (delta_quotes[0] if len(delta_quotes) == 1 else pl.concat(delta_quotes, how="vertical"))
                    .filter(_BOVADA_PRE_GAME_EXPR & pl.col("game_id").is_not_null())
                    .get_column("game_id")
                    .unique()
                    .to_list()
                    if delta_quotes
                    else []
                )
                existing_settle = baseline.single_frames["market_settlement"]
                settle_parts: list[pl.DataFrame] = [delta_single["market_settlement"]]
                if affected_gids and (game_path := lake.silver_nfl_dir / "game.parquet").is_file():
                    played_gids = set(
                        pl.read_parquet(game_path, columns=["game_id", "home_score", "away_score"])
                        .filter(pl.col("home_score").is_not_null() & pl.col("away_score").is_not_null())
                        .get_column("game_id")
                        .cast(pl.String)
                        .to_list()
                    )
                    if affected_played_gids := [gid for gid in affected_gids if str(gid) in played_gids]:
                        existing_settle = existing_settle.filter(
                            ~(
                                (pl.col("source_name") == "bovada")
                                & (pl.col("settlement_source") == "silver_nfl_boxscore")
                                & pl.col("game_id").is_in(affected_played_gids)
                            )
                        )
                        staged_quote_files = sorted((staged_dir / "market_quote").glob("*.parquet"))
                        affected_quotes = (
                            pl.scan_parquet(staged_quote_files)
                            .filter(_BOVADA_PRE_GAME_EXPR & pl.col("game_id").is_in(affected_played_gids))
                            .collect()
                        )
                        settle_parts.insert(0, _grade_bovada_settlements(lake, affected_quotes))
                settle_df = _merge_settlement_frames(existing_settle, settle_parts)
                build_mode, parsed_obs_count = "incremental", len(new_obs)

        if not incremental_ok:
            poly_token_index = {}
            single_frames, day_maps = _parse_bronze_markets(lake, poly_token_index)
            event_df = single_frames["market_event"]
            for name in _CHUNKED_TABLES:
                rec, part_meta, _ = _stage_partitioned_parts(lake, staged_dir, name, day_maps[name], known_file_rows)
                table_rows[name] = rec.rows
                table_records[name] = rec
                partitions_by_table[name] = part_meta
            settle_df = _merge_settlement_frames(
                single_frames["market_settlement"],
                (_grade_bovada_settlements(lake, day_maps["market_quote"].values()),),
            )
            dirty_view_paths = None
            build_mode = "full"
            parsed_obs_count = sum(1 for k in bronze_inputs if k.startswith("bronze/markets/observations/"))

        for name, frame in (("market_event", event_df), ("market_settlement", settle_df)):
            out_path = staged_dir / f"{name}.parquet"
            frame.write_parquet(out_path, compression="zstd")
            sha = store.compute_file_sha256(out_path, bypass_cache=True)
            rel = lake.relative_posix_path(lake.silver_markets_dir / f"{name}.parquet")
            table_rows[name] = frame.height
            table_records[name] = store.CoreTableRecord(rows=frame.height, files={rel: sha})
            known_file_rows[out_path] = frame.height

        def _make_state(run_id: str, built_at: str, tables: dict[str, Any]) -> store.MarketsSilverState:
            return store.MarketsSilverState(
                run_id=run_id,
                built_at=built_at,
                bronze_market_inputs=bronze_inputs,
                silver_nfl_inputs=silver_nfl_inputs,
                tables=tables,
                partitions=partitions_by_table,
                code_sha256=store.hash_silver_markets_code(),
            )

        def _post_publish(run_id: str) -> None:
            store.write_json_atomic(
                _poly_token_index_path(lake),
                {
                    "run_id": run_id,
                    "build_mode": build_mode,
                    "parsed_observation_files": parsed_obs_count,
                    "tokens": _convert_token_index(poly_token_index, serialize=True),
                },
            )

        return layer.StagedLayerTables(
            table_rows=table_rows,
            table_records=table_records,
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
        summary_type=SilverMarketsBuildSummary,
        stage_to_dir=_stage,
        checks_fn=checks.build_silver_markets_checks,
        dry_run=dry_run,
    )


def find_silver_markets_damage(lake: store.LakeStore, *, after_recovery: bool = False) -> str | None:
    """Return a concise description if published `silver/markets/` is incomplete or damaged."""
    return layer.find_layer_damage(lake, SILVER_MARKETS_LAYER_SPEC, after_recovery=after_recovery)


def silver_markets_was_built_by_this_code(state: store.MarketsSilverState) -> bool:
    """True when `markets_silver_state.json` matches the current `silver/markets` code hash."""
    return layer.layer_was_built_by_this_code(SILVER_MARKETS_LAYER_SPEC, state)


def list_changed_silver_markets_inputs(lake: store.LakeStore, state: store.MarketsSilverState) -> list[str]:
    """Return sorted Bronze/Silver input paths whose disk SHA-256 differs from `state`."""
    return layer.list_changed_layer_inputs(lake, SILVER_MARKETS_LAYER_SPEC, state)


def silver_markets_needs_rebuild(lake: store.LakeStore, *, after_recovery: bool = False) -> str | None:
    """Return a rebuild reason string when Bronze/Silver inputs, code hash, or published files differ from state."""
    return layer.layer_needs_rebuild(lake, SILVER_MARKETS_LAYER_SPEC, after_recovery=after_recovery)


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
