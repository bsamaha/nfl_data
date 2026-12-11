"""Deterministic offline Silver Markets builder (`data/bronze/markets/` -> `data/silver/markets/`)."""

from __future__ import annotations

import gc
import json
from collections import Counter, OrderedDict
from collections.abc import Callable, Iterable, Mapping, Sequence
from compression import zstd
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import polars as pl

from nfl_lake.platform import store
from nfl_lake.platform.clock import PerGameKickoffCutoff, as_of_polars_expr
from nfl_lake.platform.sql import open_utc_duckdb, sql_path
from nfl_lake.silver.markets import checks, parsers
from nfl_lake.silver.markets.entities import EntityResolver

SILVER_MARKET_TABLE_NAMES: tuple[str, ...] = ("market_event", "market_quote", "market_orderbook", "market_settlement")
_CHUNKED_TABLES: tuple[str, ...] = ("market_quote", "market_orderbook")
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
        "ask_price:f bid_ask_spread:f volume_usd:f open_interest_contracts:f is_pre_kickoff:b"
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
class SilverMarketsBuildSummary(checks.MarketLayerBuildSummary):
    """Result summary returned by `build_silver_markets_tables`."""


_LAYER_SPEC = checks.MarketLayerSpec(
    layer_name="silver/markets",
    run_id_prefix="mkt",
    build_command="silver build markets",
    state_file="manifest/markets_silver_state.json",
    table_keys=_TABLE_KEYS,
    load_state_fn=lambda lake: lake.load_markets_silver_state(),
    save_state_fn=lambda lake, state: lake.save_markets_silver_state(state),
    save_quality_fn=lambda lake, quality: lake.save_markets_quality_report(quality),
    recover_publish_fn=store.recover_interrupted_markets_silver_publish,
    code_hash_fn=store.hash_silver_markets_code,
    checks_fn=checks.build_silver_markets_checks,
    error_type=SilverMarketsBuildFailed,
    summary_type=SilverMarketsBuildSummary,
    recovery_restores_fn=store.recovery_restores_recorded_markets_silver,
)


def _collect_bronze_market_inputs(lake: store.LakeStore) -> dict[str, str]:
    return {
        lake.relative_posix_path(pq): store.compute_file_sha256(pq)
        for subdir in ("observations", "blobs")
        if (root := lake.markets_dir / subdir).is_dir()
        for pq in sorted(root.rglob("*.parquet"))
        if pq.is_file()
    }


def _collect_silver_nfl_inputs(lake: store.LakeStore) -> dict[str, str]:
    return checks.hash_existing_files(lake, lake.silver_nfl_dir, _SILVER_NFL_INPUT_TABLES)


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


def _grade_bovada_settlements(lake: store.LakeStore, quotes_df: pl.DataFrame) -> pl.DataFrame:
    empty = pl.DataFrame(schema=_TABLE_SCHEMAS["market_settlement"])
    if quotes_df.is_empty() or not (game_path := lake.silver_nfl_dir / "game.parquet").is_file():
        return empty
    game_cols = ["game_id", "season", "week", "away_team", "home_team", "away_score", "home_score", "kickoff_utc"]
    played = pl.read_parquet(game_path, columns=game_cols).filter(
        pl.col("home_score").is_not_null() & pl.col("away_score").is_not_null()
    )
    if played.is_empty():
        return empty
    played_games = {str(r["game_id"]): r for r in played.iter_rows(named=True)}
    latest_bov = (
        quotes_df.filter(_BOVADA_PRE_GAME_EXPR & pl.col("game_id").is_in(list(played_games)))
        .sort("captured_at_utc")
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


def _concat_and_sort(name: str, parts: list[pl.DataFrame]) -> pl.DataFrame:
    if not parts:
        return pl.DataFrame(schema=_TABLE_SCHEMAS[name])
    combined = parts[0] if len(parts) == 1 else pl.concat(parts, how="vertical")
    parts.clear()
    return combined.sort(list(_TABLE_KEYS[name]))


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
        con.execute("CREATE TEMP TABLE needed_shas (payload_sha256 VARCHAR)")
        con.executemany("INSERT INTO needed_shas VALUES (?)", [(sha,) for sha in sorted({s for _, s in ref_counts})])
        rows = con.execute(
            f"SELECT b.source_name, b.payload_sha256, b.filename "
            f"FROM read_parquet('{sql_path(blobs_dir / '**' / '*.parquet')}', filename=true, {_PQ_OPTS}) b "
            "INNER JOIN needed_shas n ON b.payload_sha256 = n.payload_sha256 "
            "QUALIFY row_number() OVER (PARTITION BY b.source_name, b.payload_sha256 ORDER BY b.first_seen_utc ASC) = 1"
        ).fetchall()
    finally:
        con.close()
    blob_files = {
        k: str(fname) for src, sha, fname in rows if src and sha and fname and (k := (str(src), str(sha))) in ref_counts
    }
    return observations, ref_counts, blob_files


def _parse_bronze_markets(
    lake: store.LakeStore, poly_token_index: dict[str, dict[str, Any]], *, obs_paths: Sequence[str] | None = None
) -> dict[str, pl.DataFrame]:
    observations, ref_counts, blob_files = _load_observations_and_blob_index(lake, obs_paths)
    if not blob_files:
        return {name: pl.DataFrame(schema=schema) for name, schema in _TABLE_SCHEMAS.items()}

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

    def _flush(table: str) -> None:
        if not (buf := buffers[table]):
            return
        chunks[table].append(
            pl.DataFrame(buf, schema=_TABLE_SCHEMAS[table]).unique(
                subset=list(_TABLE_KEYS[table]), keep="last", maintain_order=True
            )
        )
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
            sk = (row["source_name"], row["source_market_id"], row["selection_key"])
            ex, row_ts = settlements.get(sk), row["settled_at_utc"]
            if ex is None or ex["settled_at_utc"] is None or (row_ts is not None and row_ts >= ex["settled_at_utc"]):
                settlements[sk] = row

    _flush("market_orderbook")
    last_ts["market_orderbook"] = None
    for ts, key in deferred_poly_books:
        if (payload := _consume(key)) is not miss:
            _append_chunked(
                "market_orderbook",
                ts,
                parsers.parse_polymarket_books(payload, captured_at_utc=ts, token_index=poly_token_index),
            )
    for t in _CHUNKED_TABLES:
        _flush(t)
    decoded_cache.clear()
    raw_blobs.clear()
    event_df = _to_sorted_frame("market_event", events.values())
    settle_df = _to_sorted_frame("market_settlement", settlements.values())
    events.clear()
    settlements.clear()
    gc.collect()
    return {
        "market_event": event_df,
        "market_quote": _concat_and_sort("market_quote", chunks["market_quote"]),
        "market_orderbook": _concat_and_sort("market_orderbook", chunks["market_orderbook"]),
        "market_settlement": settle_df,
    }


def _try_load_incremental_baseline(
    lake: store.LakeStore, bronze_inputs: Mapping[str, str], silver_nfl_inputs: Mapping[str, str]
) -> tuple[dict[str, pl.DataFrame], dict[str, dict[str, Any]], list[str]] | None:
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
        existing_frames: dict[str, pl.DataFrame] = {}
        for name in SILVER_MARKET_TABLE_NAMES:
            rec = prior.tables.get(name)
            if (
                not rec
                or not rec.files
                or any(
                    not (t := lake.root_dir / rel).is_file() or store.compute_file_sha256(t) != s
                    for rel, s in rec.files.items()
                )
            ):
                return None
            df = pl.read_parquet(lake.silver_markets_dir / f"{name}.parquet")
            if df.schema != _TABLE_SCHEMAS[name] or df.height != rec.rows:
                return None
            existing_frames[name] = df
    except OSError, ValueError, TypeError, pl.exceptions.PolarsError:
        return None
    return existing_frames, poly_token_index, new_obs


def _merge_incremental_frames(
    lake: store.LakeStore, existing_frames: Mapping[str, pl.DataFrame], delta_frames: Mapping[str, pl.DataFrame]
) -> dict[str, pl.DataFrame]:
    merged: dict[str, pl.DataFrame] = {}
    if not (delta_ev := delta_frames["market_event"]).is_empty():
        comb = pl.concat([existing_frames["market_event"], delta_ev], how="vertical").with_row_index("_ord")
        first_ts = comb.group_by(["source_name", "source_event_id"]).agg(pl.col("first_captured_at_utc").min())
        merged["market_event"] = (
            comb.sort(["latest_captured_at_utc", "_ord"])
            .unique(subset=["source_name", "source_event_id"], keep="last", maintain_order=True)
            .drop(["_ord", "first_captured_at_utc"])
            .join(first_ts, on=["source_name", "source_event_id"], how="left")
            .select(list(_TABLE_SCHEMAS["market_event"]))
            .sort(list(_TABLE_KEYS["market_event"]))
        )
    else:
        merged["market_event"] = existing_frames["market_event"]

    for name in _CHUNKED_TABLES:
        if not (delta_df := delta_frames[name]).is_empty():
            keys = list(_TABLE_KEYS[name])
            kept = existing_frames[name].join(delta_df.select(keys), on=keys, how="anti")
            merged[name] = pl.concat([kept, delta_df], how="vertical").sort(keys)
        else:
            merged[name] = existing_frames[name]

    affected_gids = (
        delta_frames["market_quote"]
        .filter(_BOVADA_PRE_GAME_EXPR & pl.col("game_id").is_not_null())
        .get_column("game_id")
        .unique()
        .to_list()
    )
    existing_settle, settle_parts = existing_frames["market_settlement"], [delta_frames["market_settlement"]]
    if affected_gids:
        existing_settle = existing_settle.filter(
            ~(
                (pl.col("source_name") == "bovada")
                & (pl.col("settlement_source") == "silver_nfl_boxscore")
                & pl.col("game_id").is_in(affected_gids)
            )
        )
        settle_parts.insert(
            0, _grade_bovada_settlements(lake, merged["market_quote"].filter(pl.col("game_id").is_in(affected_gids)))
        )
    merged["market_settlement"] = _merge_settlement_frames(existing_settle, settle_parts)
    return merged


def build_silver_markets_tables(lake: store.LakeStore, *, dry_run: bool = False) -> SilverMarketsBuildSummary:
    """Build, validate, diff, and atomically publish `data/silver/markets/` tables."""

    def _build() -> tuple[dict[str, pl.DataFrame], Callable[..., Any], Callable[[str], None] | None]:
        bronze_inputs, silver_nfl_inputs = _collect_bronze_market_inputs(lake), _collect_silver_nfl_inputs(lake)
        if (baseline := _try_load_incremental_baseline(lake, bronze_inputs, silver_nfl_inputs)) is not None:
            existing_frames, poly_token_index, new_obs = baseline
            frames = (
                _merge_incremental_frames(
                    lake, existing_frames, _parse_bronze_markets(lake, poly_token_index, obs_paths=new_obs)
                )
                if new_obs
                else dict(existing_frames)
            )
            build_mode, parsed_obs_count = "incremental", len(new_obs)
        else:
            poly_token_index = {}
            frames = _parse_bronze_markets(lake, poly_token_index)
            frames["market_settlement"] = _merge_settlement_frames(
                frames["market_settlement"], (_grade_bovada_settlements(lake, frames["market_quote"]),)
            )
            build_mode = "full"
            parsed_obs_count = sum(1 for k in bronze_inputs if k.startswith("bronze/markets/observations/"))

        def _make_state(run_id: str, built_at: str, tables: dict[str, Any]) -> store.MarketsSilverState:
            return store.MarketsSilverState(
                run_id=run_id,
                built_at=built_at,
                bronze_market_inputs=bronze_inputs,
                silver_nfl_inputs=silver_nfl_inputs,
                tables=tables,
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

        return frames, _make_state, _post_publish

    return checks.publish_market_layer(lake, _LAYER_SPEC, _build, dry_run=dry_run)


def find_silver_markets_damage(lake: store.LakeStore, *, after_recovery: bool = False) -> str | None:
    """Return a concise description if published `silver/markets/` is incomplete or damaged."""
    return checks.find_market_layer_damage(lake, _LAYER_SPEC, after_recovery=after_recovery)


def silver_markets_was_built_by_this_code(state: store.MarketsSilverState) -> bool:
    """True when `markets_silver_state.json` matches the current `silver/markets` code hash."""
    return state.code_sha256 == store.hash_silver_markets_code()


_INPUT_SOURCES = (
    ("bronze/markets", _collect_bronze_market_inputs, lambda s: s.bronze_market_inputs),
    ("silver/nfl", _collect_silver_nfl_inputs, lambda s: s.silver_nfl_inputs),
)


def list_changed_silver_markets_inputs(lake: store.LakeStore, state: store.MarketsSilverState) -> list[str]:
    """Return sorted Bronze/Silver input paths whose disk SHA-256 differs from `state`."""
    return checks.list_changed_market_layer_inputs(lake, state, _INPUT_SOURCES)


def silver_markets_needs_rebuild(lake: store.LakeStore, *, after_recovery: bool = False) -> str | None:
    """Return a rebuild reason string when Bronze/Silver inputs, code hash, or published files differ from state."""
    return checks.market_layer_needs_rebuild(
        lake,
        _LAYER_SPEC,
        _INPUT_SOURCES,
        after_recovery=after_recovery,
        only_if_primary_inputs_exist=True,
    )


def verify_silver_markets_tables(
    lake: store.LakeStore, *, deep: bool = False, snapshot: bool = False
) -> tuple[int, list[str]]:
    """Verify published `silver/markets/` files and DuckDB checks against `manifest/markets_silver_state.json`."""
    return checks.verify_market_layer_tables(lake, _LAYER_SPEC, _INPUT_SOURCES, deep=deep, snapshot=snapshot)
