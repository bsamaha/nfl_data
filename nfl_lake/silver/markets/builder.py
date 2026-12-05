"""Deterministic offline Silver Markets builder (`data/bronze/markets/` -> `data/silver/markets/`)."""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from compression import zstd
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import polars as pl

from nfl_lake.platform.sql import open_utc_duckdb, sql_path
from nfl_lake.platform.store import (
    LakeStore,
    MarketsSilverState,
    compute_file_sha256,
    hash_silver_markets_code,
    recover_interrupted_markets_silver_publish,
)
from nfl_lake.silver.markets import checks, parsers
from nfl_lake.silver.markets.entities import EntityResolver

SILVER_MARKET_TABLE_NAMES: tuple[str, ...] = ("market_event", "market_quote", "market_orderbook", "market_settlement")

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
_PLAYER_PROP_STAT_COL = {
    "passing_yards": "passing_yards",
    "passing_tds": "passing_tds",
    "passing_attempts": "attempts",
    "passing_completions": "completions",
    "passing_interceptions": "passing_interceptions",
    "rushing_yards": "rushing_yards",
    "rushing_attempts": "carries",
    "receiving_yards": "receiving_yards",
    "receptions": "receptions",
}
_TD_PROP_STATS = frozenset({"anytime_td", "two_plus_tds", "three_plus_tds"})
_TD_STAT_COLS = ("rushing_tds", "receiving_tds", "special_teams_tds")
_SETTLEMENT_QUOTE_KEYS = tuple(_TABLE_SCHEMAS["market_settlement"])[:12]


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
    recover_publish_fn=recover_interrupted_markets_silver_publish,
    code_hash_fn=hash_silver_markets_code,
    checks_fn=checks.build_silver_markets_checks,
    error_type=SilverMarketsBuildFailed,
    summary_type=SilverMarketsBuildSummary,
)


def _collect_bronze_market_inputs(lake: LakeStore) -> dict[str, str]:
    return {
        lake.relative_posix_path(pq): compute_file_sha256(pq)
        for subdir in ("observations", "blobs", "backfill")
        if (root := lake.markets_dir / subdir).is_dir()
        for pq in sorted(root.rglob("*.parquet"))
        if pq.is_file()
    }


def _collect_silver_nfl_inputs(lake: LakeStore) -> dict[str, str]:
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
        and (ps := player_stats.get((q["game_id"], q["gsis_id"]))) is not None
    ):
        prop = q["prop_stat"]
        if prop in _PLAYER_PROP_STAT_COL:
            raw = ps.get(_PLAYER_PROP_STAT_COL[prop])
            stat = float(raw) if raw is not None else 0.0
        elif prop in _TD_PROP_STATS:
            stat = sum(float(ps.get(col) or 0.0) for col in _TD_STAT_COLS)
        else:
            stat = None
        if stat is not None:
            return stat, _grade_threshold(stat, line, side, allow_yes_no=True)
    return None, None


def _grade_bovada_settlements(lake: LakeStore, quote_rows: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    if not (game_path := lake.silver_nfl_dir / "game.parquet").is_file():
        return []
    game_cols = ["game_id", "season", "week", "away_team", "home_team", "away_score", "home_score", "kickoff_utc"]
    played = pl.read_parquet(game_path, columns=game_cols).filter(
        pl.col("home_score").is_not_null() & pl.col("away_score").is_not_null()
    )
    if played.is_empty():
        return []
    played_games = {str(r["game_id"]): r for r in played.iter_rows(named=True)}

    latest_pre: dict[tuple[str, str, str], dict[str, Any]] = {}
    for q in quote_rows:
        if (
            q["source_name"] == "bovada"
            and q["game_period"] == "game"
            and q["is_pre_kickoff"] is not False
            and q["game_id"] in played_games
        ):
            key = (q["source_name"], q["source_market_id"], q["selection_key"])
            if key not in latest_pre or q["captured_at_utc"] > latest_pre[key]["captured_at_utc"]:
                latest_pre[key] = q
    if not latest_pre:
        return []

    player_stats: dict[tuple[str, str], dict[str, Any]] = {}
    if (pg_path := lake.silver_nfl_dir / "player_game.parquet").is_file():
        pg_schema = set(pl.read_parquet_schema(pg_path).keys())
        wanted = [c for c in ("game_id", "gsis_id", *_PLAYER_PROP_STAT_COL.values(), *_TD_STAT_COLS) if c in pg_schema]
        pg_df = pl.read_parquet(pg_path, columns=wanted).filter(pl.col("game_id").is_in(list(played_games)))
        player_stats = {
            (str(r["game_id"]), str(r["gsis_id"])): r
            for r in pg_df.iter_rows(named=True)
            if r.get("game_id") and r.get("gsis_id")
        }

    graded: list[dict[str, Any]] = []
    for q in latest_pre.values():
        g = played_games[q["game_id"]]
        stat_val, settle_val = _grade_single_quote(q, g, player_stats)
        if settle_val is not None:
            graded.append(
                {
                    **{k: q[k] for k in _SETTLEMENT_QUOTE_KEYS},
                    "settlement_source": "silver_nfl_boxscore",
                    "settlement_value": settle_val,
                    "graded_stat_value": stat_val,
                    "settled_at_utc": g["kickoff_utc"],
                }
            )
    return graded


def _parse_all_bronze_markets(lake: LakeStore, resolver: EntityResolver) -> dict[str, pl.DataFrame]:
    obs_dir, blobs_dir = lake.markets_dir / "observations", lake.markets_dir / "blobs"
    if not (
        obs_dir.is_dir()
        and any(obs_dir.rglob("*.parquet"))
        and blobs_dir.is_dir()
        and any(blobs_dir.rglob("*.parquet"))
    ):
        return {name: pl.DataFrame(schema=schema) for name, schema in _TABLE_SCHEMAS.items()}

    blob_cache: dict[tuple[str, str], object] = {}
    con = open_utc_duckdb()
    try:
        obs_glob, blobs_glob = sql_path(obs_dir / "**" / "*.parquet"), sql_path(blobs_dir / "**" / "*.parquet")
        pq_opts = "hive_partitioning=true, union_by_name=true, hive_types_autocast=false"
        for src, sha, raw_zst in con.execute(
            f"SELECT source_name, payload_sha256, payload_zstd FROM read_parquet('{blobs_glob}', {pq_opts}) "
            "QUALIFY row_number() OVER (PARTITION BY source_name, payload_sha256 ORDER BY first_seen_utc ASC) = 1"
        ).fetchall():
            if src and sha and raw_zst is not None:
                try:
                    blob_cache[(str(src), str(sha))] = json.loads(zstd.decompress(bytes(raw_zst)))
                except ValueError, OSError:
                    continue
        observations = con.execute(
            f"SELECT source_name, endpoint_name, request_url, request_key, captured_at_utc, payload_sha256 "
            f"FROM read_parquet('{obs_glob}', {pq_opts}) "
            "WHERE http_status = 200 AND not_modified = false AND payload_sha256 IS NOT NULL "
            "ORDER BY captured_at_utc ASC, source_name ASC, endpoint_name ASC, request_key ASC"
        ).fetchall()
    finally:
        con.close()

    rows_by_table: dict[str, dict[tuple[Any, ...], dict[str, Any]]] = {name: {} for name in SILVER_MARKET_TABLE_NAMES}
    poly_token_index: dict[str, dict[str, Any]] = {}
    deferred_poly_books: list[tuple[datetime, object]] = []

    def _put(table: str, rows: Iterable[dict[str, Any]]) -> None:
        store, keys = rows_by_table[table], _TABLE_KEYS[table]
        for row in rows:
            store[tuple(row[k] for k in keys)] = row

    def _merge_events(rows: Iterable[dict[str, Any]]) -> None:
        events = rows_by_table["market_event"]
        for row in rows:
            key = (row["source_name"], row["source_event_id"])
            if (existing := events.get(key)) is None:
                events[key] = row
                continue
            first_ts = min(existing["first_captured_at_utc"], row["first_captured_at_utc"])
            if row["latest_captured_at_utc"] >= existing["latest_captured_at_utc"]:
                existing.update(row)
            existing["first_captured_at_utc"] = first_ts

    for src, ep, url, rkey, captured_raw, sha in observations:
        if (payload := blob_cache.get((str(src), str(sha)))) is None:
            continue
        ts = checks.ensure_utc(captured_raw)
        if src == "bovada" and ep == "coupon":
            ev, quotes = parsers.parse_bovada_coupon(payload, captured_at_utc=ts, resolver=resolver)
            _merge_events(ev)
            _put("market_quote", quotes)
        elif src == "kalshi" and ep == "markets":
            ev, quotes, settles = parsers.parse_kalshi_markets(payload, captured_at_utc=ts, resolver=resolver)
            _merge_events(ev)
            _put("market_quote", quotes)
            _put("market_settlement", settles)
        elif (
            src == "kalshi"
            and ep == "orderbook"
            and (ticker := _extract_kalshi_orderbook_ticker(str(url or ""), str(rkey or "")))
            and (ob := parsers.parse_kalshi_orderbook(payload, ticker=ticker, captured_at_utc=ts, resolver=resolver))
            is not None
        ):
            _put("market_orderbook", (ob,))
        elif src == "polymarket" and ep == "events":
            ev, quotes, settles, t_idx = parsers.parse_polymarket_events(payload, captured_at_utc=ts, resolver=resolver)
            poly_token_index.update(t_idx)
            _merge_events(ev)
            _put("market_quote", quotes)
            _put("market_settlement", settles)
        elif src == "polymarket" and ep == "books":
            deferred_poly_books.append((ts, payload))

    for ts, payload in deferred_poly_books:
        _put(
            "market_orderbook",
            parsers.parse_polymarket_books(payload, captured_at_utc=ts, token_index=poly_token_index),
        )
    _put("market_settlement", _grade_bovada_settlements(lake, rows_by_table["market_quote"].values()))

    return {
        name: (
            pl.DataFrame(list(rows.values()), schema=_TABLE_SCHEMAS[name]).sort(list(_TABLE_KEYS[name]))
            if rows
            else pl.DataFrame(schema=_TABLE_SCHEMAS[name])
        )
        for name, rows in rows_by_table.items()
    }


def build_silver_markets_tables(lake: LakeStore, *, dry_run: bool = False) -> SilverMarketsBuildSummary:
    """Build, validate, diff, and atomically publish `data/silver/markets/` tables."""

    def _build() -> tuple[dict[str, pl.DataFrame], Any]:
        bronze_inputs, silver_nfl_inputs = _collect_bronze_market_inputs(lake), _collect_silver_nfl_inputs(lake)
        frames = _parse_all_bronze_markets(lake, EntityResolver.from_silver_nfl_dir(lake.silver_nfl_dir))
        return frames, lambda run_id, built_at, tables: MarketsSilverState(
            run_id=run_id,
            built_at=built_at,
            bronze_market_inputs=bronze_inputs,
            silver_nfl_inputs=silver_nfl_inputs,
            tables=tables,
            code_sha256=hash_silver_markets_code(),
        )

    return checks.publish_market_layer(lake, _LAYER_SPEC, _build, dry_run=dry_run)


def find_silver_markets_damage(lake: LakeStore, *, after_recovery: bool = False) -> str | None:
    """Return a concise description if published `silver/markets/` is incomplete or damaged."""
    return checks.find_market_layer_damage(lake, _LAYER_SPEC, after_recovery=after_recovery)


def silver_markets_was_built_by_this_code(state: MarketsSilverState) -> bool:
    """True when `markets_silver_state.json` matches the current `silver/markets` code hash."""
    return state.code_sha256 == hash_silver_markets_code()


def silver_markets_needs_rebuild(lake: LakeStore, *, after_recovery: bool = False) -> str | None:
    """Return a rebuild reason string when Bronze/Silver inputs, code hash, or published files differ from state."""
    return checks.market_layer_needs_rebuild(
        lake,
        _LAYER_SPEC,
        (
            ("bronze/markets", _collect_bronze_market_inputs, lambda s: s.bronze_market_inputs),
            ("silver/nfl", _collect_silver_nfl_inputs, lambda s: s.silver_nfl_inputs),
        ),
        after_recovery=after_recovery,
        only_if_primary_inputs_exist=True,
    )


def verify_silver_markets_tables(
    lake: LakeStore, *, deep: bool = False, snapshot: bool = False
) -> tuple[int, list[str]]:
    """Verify published `silver/markets/` files and DuckDB checks against `manifest/markets_silver_state.json`."""
    return checks.verify_market_layer_tables(lake, _LAYER_SPEC, deep=deep, snapshot=snapshot)
