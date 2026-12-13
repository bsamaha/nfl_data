"""Deterministic offline Silver Markets builder (`data/bronze/markets/` -> `data/silver/markets/`)."""

from __future__ import annotations

import gc
import json
import os
import shutil
from collections import Counter, OrderedDict
from collections.abc import Iterable, Mapping, Sequence
from collections.abc import Set as AbstractSet
from compression import zstd
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import polars as pl

from nfl_lake.bronze.streams.spool import StreamSpool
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
    paths: list[Path] = []
    for subdir, pattern in (
        ("observations", "*.parquet"),
        ("blobs", "*.parquet"),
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
    return lake.root_dir / "_cache" / "silver_markets" / "poly_token_index.parquet"


def _legacy_poly_token_index_json_path(lake: store.LakeStore) -> Path:
    return lake.root_dir / "_cache" / "silver_markets" / "poly_token_index.json"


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
                "kickoff_utc": checks.ensure_utc(kickoff) if kickoff is not None else None,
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
    blobs_dir = lake.markets_dir / "blobs"
    has_bundles = _has_parquets(bundles_dir)
    has_blobs = _has_parquets(blobs_dir)
    has_spool = bool(spool_obs)
    if not has_bundles and not has_blobs and not (has_spool and spool_blobs):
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
                    dt_str = checks.ensure_utc(row[4]).strftime("%Y-%m-%d")
                    if dt_str in target_utc_dates or (
                        row[0] == "polymarket" and row[1] == "ws_market" and dt_str in ws_allowed
                    ):
                        observations.append(row)
            else:
                observations.extend(spool_obs)
            observations.sort(key=lambda r: (checks.ensure_utc(r[4]), str(r[0]), str(r[1]), str(r[3])))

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

        missing_keys = [k for k in ref_counts if k not in blob_locations]
        if missing_keys and has_blobs:
            needed_list = sorted({sha for _, sha in missing_keys})
            rows = con.execute(
                f"WITH needed_shas AS (SELECT unnest(?::VARCHAR[]) AS payload_sha256) "
                f"SELECT b.source_name, b.payload_sha256, b.filename "
                f"FROM read_parquet('{sql_path(blobs_dir / '**' / '*.parquet')}', filename=true, {_PQ_OPTS}) b "
                "INNER JOIN needed_shas n ON b.payload_sha256 = n.payload_sha256 "
                "QUALIFY row_number() OVER (PARTITION BY b.source_name, b.payload_sha256 ORDER BY b.first_seen_utc ASC) = 1",
                [needed_list],
            ).fetchall()
            for src, sha, fname in rows:
                if src and sha and fname and (k := (str(src), str(sha))) in ref_counts and k not in blob_locations:
                    blob_locations[k] = ("parquet", str(fname))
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
) -> tuple[dict[str, pl.DataFrame], dict[str, dict[str, pl.DataFrame]]]:
    observations, ref_counts, blob_locations = _load_observations_and_blob_index(
        lake,
        obs_paths,
        target_utc_dates=target_utc_dates,
        spool_obs=spool_obs,
        spool_blobs=spool_blobs,
    )
    if not blob_locations:
        return (
            {name: pl.DataFrame(schema=_TABLE_SCHEMAS[name]) for name in ("market_event", "market_settlement")},
            {name: {} for name in _CHUNKED_TABLES},
        )

    def _block_id(key: tuple[str, str]) -> tuple[str, str]:
        kind, spec = blob_locations[key]
        if kind == "bundle":
            return ("bundle", f"{spec[0]}:{spec[1]}")
        if kind == "parquet":
            return ("parquet", str(spec))
        return ("inline", f"{key[0]}:{key[1]}")

    def _block_sort_key(key: tuple[str, str]) -> tuple[int, str, int, int]:
        kind, spec = blob_locations[key]
        if kind == "bundle":
            return (0, str(spec[0]), int(spec[1]), int(spec[3]))
        if kind == "parquet":
            return (1, str(spec), 0, 0)
        return (2, key[1], 0, 0)

    block_ref_counts: Counter[tuple[str, str]] = Counter()
    for src, _, _, _, _, sha in observations:
        k = (str(src), str(sha))
        if k in blob_locations:
            block_ref_counts[_block_id(k)] += 1

    resolver = EntityResolver.from_silver_nfl_dir(lake.silver_nfl_dir)
    decoded_cache: OrderedDict[tuple[str, str], object] = OrderedDict()
    block_cache: OrderedDict[tuple[str, str], bytes] = OrderedDict()
    block_cache_bytes = 0
    parquet_blob_cache: dict[str, dict[tuple[str, str], bytes]] = {}
    miss = object()

    def _evict_block_cache_if_needed() -> None:
        nonlocal block_cache_bytes
        while block_cache_bytes > _BLOCK_CACHE_MAX_BYTES and block_cache:
            _, evicted = block_cache.popitem(last=False)
            block_cache_bytes -= len(evicted)

    def _drop_block_if_done(bid: tuple[str, str]) -> None:
        nonlocal block_cache_bytes
        if block_ref_counts[bid] <= 0:
            if bid[0] == "bundle" and (removed := block_cache.pop(bid, None)) is not None:
                block_cache_bytes -= len(removed)
            elif bid[0] == "parquet":
                parquet_blob_cache.pop(bid[1], None)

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
            elif kind == "parquet":
                blob_path = str(spec)
                if (pq_map := parquet_blob_cache.get(blob_path)) is None:
                    df = pl.read_parquet(blob_path, columns=["source_name", "payload_sha256", "payload_zstd"])
                    pq_map = {}
                    for src_v, sha_v, raw_zst in df.iter_rows():
                        if raw_zst is not None and src_v is not None and sha_v is not None:
                            k2 = (str(src_v), str(sha_v))
                            if (
                                (loc := blob_locations.get(k2)) is not None
                                and loc == ("parquet", blob_path)
                                and (k2 == key or ref_counts.get(k2, 0) > 0)
                            ):
                                pq_map[k2] = bytes(raw_zst)
                    parquet_blob_cache[blob_path] = pq_map
                raw_zst = pq_map.pop(key, None) if rem_sha <= 0 else pq_map.get(key)
                if raw_zst is not None:
                    raw_bytes = zstd.decompress(raw_zst)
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

    events: dict[tuple[str, str], dict[str, Any]] = {}
    settlements: dict[tuple[str, str, str], dict[str, Any]] = {}
    poly_token_ts: dict[str, tuple[datetime, str]] = {}
    buffers: dict[str, list[dict[str, Any]]] = {t: [] for t in _CHUNKED_TABLES}
    chunks: dict[str, list[pl.DataFrame]] = {t: [] for t in _CHUNKED_TABLES}
    last_ts: dict[str, datetime | None] = dict.fromkeys(_CHUNKED_TABLES)

    pass1_obs: list[tuple[tuple[int, str, int, int], datetime, str, str, str, str, tuple[str, str]]] = []
    deferred_poly_books: list[tuple[tuple[int, str, int, int], datetime, tuple[str, str]]] = []
    deferred_poly_ws: list[tuple[tuple[int, str, int, int], datetime, tuple[str, str]]] = []

    for src, ep, url, rkey, captured_raw, sha in observations:
        key = (str(src), str(sha))
        if key not in blob_locations:
            continue
        ts = checks.ensure_utc(captured_raw)
        bsort = _block_sort_key(key)
        if src == "polymarket" and ep == "books":
            deferred_poly_books.append((bsort, ts, key))
        elif src == "polymarket" and ep == "ws_market":
            deferred_poly_ws.append((bsort, ts, key))
        else:
            pass1_obs.append((bsort, ts, str(src), str(ep), str(url or ""), str(rkey or ""), key))

    pass1_obs.sort(key=lambda item: (item[0], item[1], item[2], item[3], item[5]))
    deferred_poly_books.sort(key=lambda item: (item[0], item[1]))
    deferred_poly_ws.sort(key=lambda item: (item[0], item[1]))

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

    for _, ts, src, ep, url, rkey, key in pass1_obs:
        if (payload := _consume(key)) is miss:
            continue
        ev = quotes = settles = ()
        if src == "bovada" and ep == "coupon":
            ev, quotes = parsers.parse_bovada_coupon(payload, captured_at_utc=ts, resolver=resolver)
        elif src == "kalshi" and ep == "markets":
            ev, quotes, settles = parsers.parse_kalshi_markets(payload, captured_at_utc=ts, resolver=resolver)
        elif src == "polymarket" and ep == "events":
            ev, quotes, settles, t_idx = parsers.parse_polymarket_events(payload, captured_at_utc=ts, resolver=resolver)
            order_stamp = (ts, rkey)
            for tok, tmeta in t_idx.items():
                prev_stamp = poly_token_ts.get(tok)
                if prev_stamp is None or order_stamp >= prev_stamp:
                    poly_token_ts[tok] = order_stamp
                    poly_token_index[tok] = tmeta
        elif (
            src == "kalshi"
            and ep == "orderbook"
            and (ticker := _extract_kalshi_orderbook_ticker(url, rkey))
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
    for _, ts, key in deferred_poly_books:
        if (payload := _consume(key)) is not miss:
            _append_chunked(
                "market_orderbook",
                ts,
                parsers.parse_polymarket_books(payload, captured_at_utc=ts, token_index=poly_token_index),
            )
    for _, ts, key in deferred_poly_ws:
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
    block_cache.clear()
    parquet_blob_cache.clear()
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
            _hardlink_or_copy(src_empty, dst_empty)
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
    obs_pfx, blob_pfx, bundle_pfx = (
        "bronze/markets/observations/",
        "bronze/markets/blobs/",
        "bronze/markets/bundles/",
    )
    try:
        prior = lake.load_markets_silver_state()
        if (
            prior is None
            or find_silver_markets_damage(lake, after_recovery=True) is not None
            or prior.code_sha256 != store.hash_silver_markets_code()
            or prior.silver_nfl_inputs != silver_nfl_inputs
        ):
            return None
        prior_ob = {
            k: v for k, v in prior.bronze_market_inputs.items() if k.startswith((obs_pfx, blob_pfx, bundle_pfx))
        }
        if not any(k.startswith(obs_pfx) for k in prior_ob) or any(
            bronze_inputs.get(k) != s for k, s in prior_ob.items()
        ):
            return None
        new_obs = sorted(k for k in bronze_inputs if k.startswith(obs_pfx) and k not in prior_ob)
        poly_token_index = _read_token_index_parquet(_poly_token_index_path(lake), prior.run_id)
        if poly_token_index is None:
            return None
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


def build_silver_markets_tables(
    lake: store.LakeStore,
    *,
    dry_run: bool = False,
    include_open_hour: bool = False,
) -> SilverMarketsBuildSummary:
    """Build, validate, diff, and atomically publish `data/silver/markets/` tables."""

    def _stage(staged_dir: Path) -> layer.StagedLayerTables:
        bronze_inputs, silver_nfl_inputs = _collect_bronze_market_inputs(lake), _collect_silver_nfl_inputs(lake)
        spool_obs, spool_blobs = _load_spool_open_observations_and_blobs(lake) if include_open_hour else ([], {})
        baseline = _try_load_incremental_baseline(lake, bronze_inputs, silver_nfl_inputs)
        table_rows: dict[str, int] = {}
        table_records: dict[str, store.CoreTableRecord] = {}
        partitions_by_table: dict[str, dict[str, store.MarketPartitionRecord]] = {}
        known_file_rows: dict[Path, int] = {}
        dirty_view_paths: dict[str, list[Path]] | None = None

        if baseline is not None:
            poly_token_index = baseline.poly_token_index
            new_obs = baseline.new_obs
            if new_obs or spool_obs:
                delta_single, delta_days = _parse_bronze_markets(
                    lake,
                    poly_token_index,
                    obs_paths=new_obs,
                    spool_obs=spool_obs,
                    spool_blobs=spool_blobs,
                    collapse_quotes=False,
                )
            else:
                delta_single = {
                    n: pl.DataFrame(schema=_TABLE_SCHEMAS[n]) for n in ("market_event", "market_settlement")
                }
                delta_days = {n: {} for n in _CHUNKED_TABLES}

            ooo_quote_dts: set[str] = set()
            quote_base = baseline.partitioned["market_quote"]
            for dt, delta_sub in delta_days["market_quote"].items():
                if not delta_sub.is_empty() and dt in quote_base.partitions:
                    existing_dt_df = pl.read_parquet(
                        lake.silver_markets_dir / "market_quote" / quote_base.partitions[dt].filename
                    )
                    if _has_out_of_order_late_arrival(existing_dt_df, delta_sub):
                        ooo_quote_dts.add(dt)

            rebuilt_quote_days: dict[str, pl.DataFrame] = {}
            ooo_settle_parts: list[pl.DataFrame] = []
            if ooo_quote_dts:
                rebuilt_single, rebuilt_days = _parse_bronze_markets(
                    lake,
                    poly_token_index,
                    obs_paths=None,
                    target_utc_dates=ooo_quote_dts,
                    spool_obs=spool_obs,
                    spool_blobs=spool_blobs,
                    collapse_quotes=True,
                )
                rebuilt_quote_days = {
                    dt: rebuilt_days["market_quote"].get(dt, pl.DataFrame(schema=_TABLE_SCHEMAS["market_quote"]))
                    for dt in ooo_quote_dts
                }
                if not rebuilt_single["market_settlement"].is_empty():
                    ooo_settle_parts.append(rebuilt_single["market_settlement"])

            staged_dirty: dict[str, list[Path]] = {}
            for name in _CHUNKED_TABLES:
                rec, part_meta, dirty_paths = _stage_incremental_partitioned_table(
                    lake,
                    staged_dir,
                    name,
                    baseline.partitioned[name],
                    delta_days[name],
                    known_file_rows,
                    rebuilt_days=rebuilt_quote_days if name == "market_quote" else None,
                )
                table_rows[name] = rec.rows
                table_records[name] = rec
                partitions_by_table[name] = part_meta
                staged_dirty[name] = dirty_paths

            dirty_view_paths = staged_dirty
            event_df = _merge_event_frame(baseline.single_frames["market_event"], delta_single["market_event"])
            delta_quotes = [
                df for dt, df in delta_days["market_quote"].items() if not df.is_empty() and dt not in ooo_quote_dts
            ] + [df for df in rebuilt_quote_days.values() if not df.is_empty()]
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
            settle_parts: list[pl.DataFrame] = [delta_single["market_settlement"], *ooo_settle_parts]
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
        else:
            poly_token_index = {}
            single_frames, day_maps = _parse_bronze_markets(
                lake,
                poly_token_index,
                spool_obs=spool_obs,
                spool_blobs=spool_blobs,
            )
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
            _write_token_index_parquet(
                _poly_token_index_path(lake),
                poly_token_index,
                run_id=run_id,
                build_mode=build_mode,
                parsed_obs_count=parsed_obs_count,
            )
            _legacy_poly_token_index_json_path(lake).unlink(missing_ok=True)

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
