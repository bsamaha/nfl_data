"""Deterministic pre-kickoff Gold Market Signals builder (`data/silver/markets/` -> `data/gold/market_signals/`)."""

from __future__ import annotations

import math
from collections import defaultdict
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import polars as pl

from nfl_lake.platform.store import (
    LakeStore,
    MarketSignalsState,
    hash_gold_market_signals_code,
    recover_interrupted_market_signals_publish,
)
from nfl_lake.silver.markets import checks

GOLD_MARKET_SIGNAL_TABLE_NAMES: tuple[str, ...] = ("market_slate_signals",)
_TABLE_KEYS = {"market_slate_signals": ("game_id", "entity_scope", "entity_key", "prop_stat")}
_SILVER_MARKETS_INPUT_TABLES = ("market_event.parquet", "market_quote.parquet", "market_orderbook.parquet")
_MAX_LIQUID_EXCHANGE_SPREAD = 0.08
_BINARY_PROP_STATS = frozenset(
    {"anytime_td", "two_plus_tds", "three_plus_tds", "four_plus_tds", "first_td", "team_first_td"}
)

_SIGNALS_SCHEMA = checks.parse_polars_schema(
    "game_id:s season:i week:i kickoff_utc:t entity_scope:s entity_key:s team:s gsis_id:s player_name:s prop_stat:s "
    "first_captured_at_utc:t latest_captured_at_utc:t observation_count:i "
    "bovada_opening_line_value:f bovada_latest_line_value:f bovada_line_steam_delta:f "
    "bovada_opening_vig_free_probability:f bovada_latest_vig_free_probability:f bovada_probability_steam_delta:f "
    "bovada_latest_over_american_odds:i bovada_latest_under_american_odds:i "
    "bovada_alternate_line_count:i bovada_max_alternate_line_value:f bovada_max_alternate_implied_probability:f "
    "kalshi_latest_probability:f kalshi_latest_bid_ask_spread:f kalshi_latest_volume_usd:f "
    "polymarket_latest_probability:f polymarket_latest_bid_ask_spread:f polymarket_latest_volume_usd:f "
    "consensus_vig_free_probability:f cross_source_probability_spread:f contributing_source_count:i"
)


class MarketSignalsBuildFailed(RuntimeError):
    """Raised when `gold build market-signals` fails a hard publish-time check or input check."""


@dataclass(frozen=True)
class MarketSignalsBuildSummary(checks.MarketLayerBuildSummary):
    """Result summary for `build_market_signals_tables`."""


def _opt_float(value: object) -> float | None:
    return float(value) if value is not None else None


def _opt_int(value: object) -> int | None:
    return int(value) if value is not None else None


def _effective_prob(row: Mapping[str, Any]) -> float | None:
    for col in ("vig_free_probability", "implied_probability"):
        if (val := row.get(col)) is not None and math.isfinite(fval := float(val)):
            return fval
    return None


def _bucket_key(row: Mapping[str, Any]) -> tuple[str, str, str, str] | None:
    mtype, gid, alt = row["market_type"], str(row["game_id"]), row["is_alternate"]
    if mtype == "moneyline" and row["team"]:
        return (gid, "team", str(row["team"]), "moneyline")
    if mtype == "spread" and row["team"] and not alt:
        return (gid, "team", str(row["team"]), "spread")
    if mtype == "total" and not alt:
        return (gid, "game", gid, "game_total")
    if mtype == "player_prop" and row["gsis_id"] and row["prop_stat"]:
        return (gid, "player", str(row["gsis_id"]), str(row["prop_stat"]))
    return None


def _pick_bovada_snapshot(
    rows: list[dict[str, Any]], primary: str, opposite: str | None
) -> tuple[float | None, float | None, int | None, int | None]:
    by_line: dict[float | None, dict[str, dict[str, Any]]] = defaultdict(dict)
    for row in rows:
        if (side := row.get("selection_side")) in {primary, opposite}:
            by_line[row.get("line_value")][str(side)] = row
    valid = [(line, sides) for line, sides in by_line.items() if primary in sides]
    if not valid:
        return None, None, None, None

    def _key(item: tuple[float | None, dict[str, dict[str, Any]]]) -> tuple[int, float, float]:
        line, sides = item
        p = _effective_prob(sides[primary])
        return (
            0 if opposite and opposite in sides else 1,
            abs((p if p is not None else 0.5) - 0.5),
            line if line is not None else -1e9,
        )

    line, sides = min(valid, key=_key)
    pri, opp = sides[primary], sides.get(opposite) if opposite else None
    return (
        _opt_float(line),
        _effective_prob(pri),
        _opt_int(pri.get("american_odds")),
        _opt_int(opp.get("american_odds")) if opp else None,
    )


def _pick_exchange_quote(
    rows: list[dict[str, Any]], source: str, allowed_sides: set[str], ref_line: float | None, match_line: bool
) -> tuple[float | None, float | None, float | None]:
    src_rows = [
        r
        for r in rows
        if r["source_name"] == source
        and not r["is_alternate"]
        and r.get("selection_side") in allowed_sides
        and _effective_prob(r) is not None
    ]
    if not src_rows:
        return None, None, None
    latest_ts = max(r["captured_at_utc"] for r in src_rows)
    cands = [r for r in src_rows if r["captured_at_utc"] == latest_ts]
    if match_line and ref_line is not None:
        cands = [r for r in cands if r.get("line_value") is not None and abs(float(r["line_value"]) - ref_line) <= 0.51]
    if not cands:
        return None, None, None

    def _rank(row: dict[str, Any]) -> tuple[int, float, float, float]:
        sp = _opt_float(row.get("bid_ask_spread"))
        diff = (
            abs(float(row["line_value"]) - ref_line)
            if (match_line and ref_line is not None and row.get("line_value") is not None)
            else 0.0
        )
        return (
            0 if sp is not None and sp <= _MAX_LIQUID_EXCHANGE_SPREAD else 1,
            diff,
            sp if sp is not None else 9.0,
            -(_opt_float(row.get("volume_usd")) or 0.0),
        )

    best = min(cands, key=_rank)
    return _effective_prob(best), _opt_float(best.get("bid_ask_spread")), _opt_float(best.get("volume_usd"))


def _build_signals_frame(lake: LakeStore) -> pl.DataFrame:
    if not (quote_path := lake.silver_markets_dir / "market_quote.parquet").is_file():
        return pl.DataFrame(schema=_SIGNALS_SCHEMA)

    quotes = pl.read_parquet(quote_path).filter(
        pl.col("is_pre_kickoff").eq(True)
        & pl.col("game_id").is_not_null()
        & pl.col("kickoff_utc").is_not_null()
        & (pl.col("captured_at_utc") < pl.col("kickoff_utc"))
        & (pl.col("game_period") == "game")
    )
    if quotes.is_empty():
        return pl.DataFrame(schema=_SIGNALS_SCHEMA)

    buckets: dict[tuple[str, str, str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in quotes.iter_rows(named=True):
        if checks.ensure_utc(row["captured_at_utc"]) < checks.ensure_utc(row["kickoff_utc"]) and (
            key := _bucket_key(row)
        ):
            buckets[key].append(row)

    spread_rows_by_game: dict[str, dict[str, list[dict[str, Any]]]] = defaultdict(dict)
    for (gid, scope, ek, prop_name), bucket_rows in buckets.items():
        if scope == "team" and prop_name == "spread":
            spread_rows_by_game[gid][ek] = bucket_rows

    output_rows: list[dict[str, Any]] = []
    for key in sorted(buckets):
        rows = buckets[key]
        game_id, scope, entity_key, prop = key
        first = rows[0]
        timestamps = sorted({r["captured_at_utc"] for r in rows})
        bov_rows = [r for r in rows if r["source_name"] == "bovada"]
        bov_main, bov_alt = [r for r in bov_rows if not r["is_alternate"]], [r for r in bov_rows if r["is_alternate"]]

        if prop in {"moneyline", "spread"}:
            sides = {r.get("selection_side") for r in bov_main}
            pri, opp = ("home" if "home" in sides else "away" if "away" in sides else "yes"), None
        else:
            pri, opp = ("yes", "no") if prop in _BINARY_PROP_STATS else ("over", "under")

        if bov_target := (bov_main or (bov_alt if prop in _BINARY_PROP_STATS else [])):
            t0, t1 = min(r["captured_at_utc"] for r in bov_target), max(r["captured_at_utc"] for r in bov_target)
            open_line, open_prob, _, _ = _pick_bovada_snapshot(
                [r for r in bov_target if r["captured_at_utc"] == t0], pri, opp
            )
            lat_line, lat_prob, over_odds, under_odds = _pick_bovada_snapshot(
                [r for r in bov_target if r["captured_at_utc"] == t1], pri, opp
            )
        else:
            open_line = lat_line = open_prob = lat_prob = over_odds = under_odds = None

        alt_ts = max((r["captured_at_utc"] for r in bov_alt), default=None)
        alts = [
            r
            for r in bov_alt
            if r["captured_at_utc"] == alt_ts
            and r.get("selection_side") in {"over", "yes"}
            and r.get("line_value") is not None
        ]
        top_alt = max(alts, key=lambda r: float(r["line_value"]), default=None)

        match_line = prop not in {"moneyline", *_BINARY_PROP_STATS}
        exchange_sides = {"home", "away"} if prop in {"moneyline", "spread"} else {"over", "yes"}
        kal_p, kal_sp, kal_v = _pick_exchange_quote(rows, "kalshi", exchange_sides, lat_line, match_line)
        if prop == "spread" and kal_p is None and lat_line is not None and lat_line > 0.0:
            opp_candidates = [
                opp_rows
                for opp_team, opp_rows in spread_rows_by_game.get(game_id, {}).items()
                if opp_team != entity_key
            ]
            if len(opp_candidates) == 1:
                opp_p, opp_sp, opp_v = _pick_exchange_quote(
                    opp_candidates[0], "kalshi", {"home", "away"}, -lat_line, True
                )
                if opp_p is not None:
                    kal_p, kal_sp, kal_v = 1.0 - opp_p, opp_sp, opp_v
        poly_p, poly_sp, poly_v = _pick_exchange_quote(rows, "polymarket", exchange_sides, lat_line, match_line)
        if all(v is None for v in (lat_prob, lat_line, kal_p, poly_p)):
            continue

        contrib = [
            p
            for p in (
                lat_prob,
                kal_p if kal_sp is not None and kal_sp <= _MAX_LIQUID_EXCHANGE_SPREAD else None,
                poly_p if poly_sp is not None and poly_sp <= _MAX_LIQUID_EXCHANGE_SPREAD else None,
            )
            if p is not None
        ]
        output_rows.append(
            {
                "game_id": game_id,
                "season": _opt_int(first["season"]),
                "week": _opt_int(first["week"]),
                "kickoff_utc": checks.ensure_utc(first["kickoff_utc"]),
                "entity_scope": scope,
                "entity_key": entity_key,
                "team": next((str(r["team"]) for r in rows if r["team"]), None),
                "gsis_id": str(first["gsis_id"]) if first["gsis_id"] else None,
                "player_name": next((str(r["player_name"]) for r in rows if r["player_name"]), None),
                "prop_stat": prop,
                "first_captured_at_utc": timestamps[0],
                "latest_captured_at_utc": timestamps[-1],
                "observation_count": len(timestamps),
                "bovada_opening_line_value": open_line,
                "bovada_latest_line_value": lat_line,
                "bovada_line_steam_delta": lat_line - open_line
                if lat_line is not None and open_line is not None
                else None,
                "bovada_opening_vig_free_probability": open_prob,
                "bovada_latest_vig_free_probability": lat_prob,
                "bovada_probability_steam_delta": lat_prob - open_prob
                if lat_prob is not None and open_prob is not None
                else None,
                "bovada_latest_over_american_odds": over_odds,
                "bovada_latest_under_american_odds": under_odds,
                "bovada_alternate_line_count": len({float(r["line_value"]) for r in alts}),
                "bovada_max_alternate_line_value": float(top_alt["line_value"]) if top_alt else None,
                "bovada_max_alternate_implied_probability": _opt_float(top_alt.get("implied_probability"))
                if top_alt
                else None,
                "kalshi_latest_probability": kal_p,
                "kalshi_latest_bid_ask_spread": kal_sp,
                "kalshi_latest_volume_usd": kal_v,
                "polymarket_latest_probability": poly_p,
                "polymarket_latest_bid_ask_spread": poly_sp,
                "polymarket_latest_volume_usd": poly_v,
                "consensus_vig_free_probability": sum(contrib) / len(contrib) if contrib else None,
                "cross_source_probability_spread": max(contrib) - min(contrib) if contrib else None,
                "contributing_source_count": len(contrib),
            }
        )

    if not output_rows:
        return pl.DataFrame(schema=_SIGNALS_SCHEMA)
    return pl.DataFrame(output_rows, schema=_SIGNALS_SCHEMA).sort(list(_TABLE_KEYS["market_slate_signals"]))


def build_market_signals_checks() -> tuple[checks.DataCheck, ...]:
    """Return publish-time DuckDB data quality checks for `gold/market_signals/`."""
    prob_cols = (
        "bovada_opening_vig_free_probability",
        "bovada_latest_vig_free_probability",
        "bovada_max_alternate_implied_probability",
        "kalshi_latest_probability",
        "polymarket_latest_probability",
        "consensus_vig_free_probability",
    )
    spread_cols = (
        "cross_source_probability_spread",
        "kalshi_latest_bid_ask_spread",
        "polymarket_latest_bid_ask_spread",
    )
    table = "gold_market_signals.market_slate_signals"
    return (
        checks.build_unique_key_check("market_signals_unique_non_null_key", table, _TABLE_KEYS["market_slate_signals"]),
        checks.DataCheck(
            "market_signals_strict_pre_kickoff",
            "error",
            "Every signal row strictly precedes kickoff_utc with first_captured_at_utc <= latest_captured_at_utc.",
            f"SELECT game_id, entity_scope, entity_key, prop_stat, first_captured_at_utc, latest_captured_at_utc, kickoff_utc FROM {table} "
            "WHERE kickoff_utc IS NULL OR first_captured_at_utc IS NULL OR latest_captured_at_utc IS NULL "
            "OR latest_captured_at_utc >= kickoff_utc OR first_captured_at_utc > latest_captured_at_utc",
        ),
        checks.DataCheck(
            "market_signals_valid_probabilities",
            "error",
            "All probabilities in market_slate_signals are finite and in [0.0, 1.0].",
            f"SELECT game_id, entity_key, prop_stat, bovada_latest_vig_free_probability, kalshi_latest_probability, "
            f"polymarket_latest_probability, consensus_vig_free_probability FROM {table} "
            f"WHERE {' OR '.join(checks.bad_unit_float_sql(c, tolerance=0.0) for c in prob_cols)}",
        ),
        checks.DataCheck(
            "market_signals_valid_spreads_and_counts",
            "error",
            "Observation counts, alternate line counts, and spreads are non-negative and bounded.",
            f"SELECT game_id, entity_key, prop_stat, observation_count, contributing_source_count, cross_source_probability_spread FROM {table} "
            "WHERE observation_count < 1 OR bovada_alternate_line_count < 0 OR contributing_source_count < 0 "
            f"OR {' OR '.join(checks.bad_unit_float_sql(c, tolerance=0.0) for c in spread_cols)}",
        ),
    )


_LAYER_SPEC = checks.MarketLayerSpec(
    layer_name="gold/market_signals",
    run_id_prefix="sig",
    build_command="gold build market-signals",
    state_file="manifest/market_signals_state.json",
    table_keys=_TABLE_KEYS,
    load_state_fn=lambda lake: lake.load_market_signals_state(),
    save_state_fn=lambda lake, state: lake.save_market_signals_state(state),
    save_quality_fn=lambda lake, quality: lake.save_market_signals_quality_report(quality),
    recover_publish_fn=recover_interrupted_market_signals_publish,
    code_hash_fn=hash_gold_market_signals_code,
    checks_fn=build_market_signals_checks,
    error_type=MarketSignalsBuildFailed,
    summary_type=MarketSignalsBuildSummary,
)


def _collect_silver_markets_inputs(lake: LakeStore) -> dict[str, str]:
    return checks.hash_existing_files(lake, lake.silver_markets_dir, _SILVER_MARKETS_INPUT_TABLES)


def build_market_signals_tables(lake: LakeStore, *, dry_run: bool = False) -> MarketSignalsBuildSummary:
    """Build, validate, diff, and atomically publish `data/gold/market_signals/`."""

    def _build() -> tuple[dict[str, pl.DataFrame], Any]:
        if not (silver_inputs := _collect_silver_markets_inputs(lake)):
            raise MarketSignalsBuildFailed(
                "silver/markets/ has no published market tables; run `silver build markets` first"
            )
        frames = {"market_slate_signals": _build_signals_frame(lake)}
        return frames, lambda run_id, built_at, tables: MarketSignalsState(
            run_id=run_id,
            built_at=built_at,
            markets_silver_run_id=(s.run_id if (s := lake.load_markets_silver_state()) is not None else ""),
            markets_silver_inputs=silver_inputs,
            tables=tables,
            code_sha256=hash_gold_market_signals_code(),
        )

    return checks.publish_market_layer(lake, _LAYER_SPEC, _build, dry_run=dry_run)


def find_market_signals_damage(lake: LakeStore, *, after_recovery: bool = False) -> str | None:
    """Return a concise description if published `gold/market_signals/` is incomplete or damaged."""
    return checks.find_market_layer_damage(lake, _LAYER_SPEC, after_recovery=after_recovery)


def market_signals_was_built_by_this_code(state: MarketSignalsState) -> bool:
    """Return True when the published Gold market signals state matches the current code hash."""
    return state.code_sha256 == hash_gold_market_signals_code()


def market_signals_needs_rebuild(lake: LakeStore, *, after_recovery: bool = False) -> str | None:
    """Return a rebuild reason string if `gold/market_signals/` is missing, damaged, or stale."""
    return checks.market_layer_needs_rebuild(
        lake,
        _LAYER_SPEC,
        (("silver/markets", _collect_silver_markets_inputs, lambda s: s.markets_silver_inputs),),
        after_recovery=after_recovery,
    )


def verify_market_signals_tables(
    lake: LakeStore, *, deep: bool = False, snapshot: bool = False
) -> tuple[int, list[str]]:
    """Verify published `gold/market_signals/` files against `manifest/market_signals_state.json`."""
    return checks.verify_market_layer_tables(lake, _LAYER_SPEC, deep=deep, snapshot=snapshot)
