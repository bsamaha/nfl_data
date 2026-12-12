"""Deterministic pre-kickoff Gold Market Signals builder (`data/silver/markets/` -> `data/gold/market_signals/`)."""

from __future__ import annotations

import json
import math
from collections import defaultdict
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import polars as pl

from nfl_lake.platform import store
from nfl_lake.platform.clock import PerGameKickoffCutoff, as_of_polars_expr
from nfl_lake.silver.markets import checks

GOLD_MARKET_SIGNAL_TABLE_NAMES: tuple[str, ...] = ("market_slate_signals",)
_TABLE_KEYS = {"market_slate_signals": ("game_id", "entity_scope", "entity_key", "prop_stat")}
_SILVER_INPUT_STATS_REL = Path("_cache") / "gold_market_signals" / "silver_input_stats.json"
_MAX_LIQUID_EXCHANGE_SPREAD = 0.08
_BINARY_PROP_STATS = frozenset(
    {"anytime_td", "two_plus_tds", "three_plus_tds", "four_plus_tds", "first_td", "last_td", "team_first_td"}
)
_QUOTE_SCAN_TEXT = (
    "game_id season week kickoff_utc captured_at_utc is_pre_kickoff game_period source_name market_type prop_stat "
    "is_alternate team gsis_id player_name selection_side line_value american_odds implied_probability "
    "vig_free_probability bid_ask_spread volume_usd"
)
_QUOTE_SCAN_COLUMNS = _QUOTE_SCAN_TEXT.split()
_BOUNDARY_TEXT = (
    "game_id _scope _ekey _prop source_name _alt captured_at_utc last_seen_at_utc selection_side line_value "
    "american_odds implied_probability vig_free_probability bid_ask_spread volume_usd"
)
_BOUNDARY_COLUMNS = _BOUNDARY_TEXT.split()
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


def _effective_prob(row: Mapping[str, Any]) -> float | None:
    for col in ("vig_free_probability", "implied_probability"):
        if (val := row.get(col)) is not None and math.isfinite(fval := float(val)):
            return fval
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
    line, sides = min(
        valid,
        key=lambda item: (
            0 if opposite and opposite in item[1] else 1,
            abs((p if (p := _effective_prob(item[1][primary])) is not None else 0.5) - 0.5),
            item[0] if item[0] is not None else -1e9,
        ),
    )
    pri, opp = sides[primary], sides.get(opposite) if opposite else None
    pri_am, opp_am = pri.get("american_odds"), opp.get("american_odds") if opp else None
    return (
        float(line) if line is not None else None,
        _effective_prob(pri),
        int(pri_am) if pri_am is not None else None,
        int(opp_am) if opp_am is not None else None,
    )


def _pick_exchange_quote(
    rows: list[dict[str, Any]], source: str, ref_line: float | None, match_line: bool
) -> tuple[float | None, float | None, float | None]:
    cands = [r for r in rows if r["source_name"] == source]
    if match_line and ref_line is not None:
        cands = [r for r in cands if r.get("line_value") is not None and abs(float(r["line_value"]) - ref_line) <= 0.51]
    if not cands:
        return None, None, None

    def _rank(row: dict[str, Any]) -> tuple[int, float, float, float]:
        sp = float(raw_sp) if (raw_sp := row.get("bid_ask_spread")) is not None else None
        line_val = row.get("line_value")
        diff = (
            abs(float(line_val) - ref_line) if (match_line and ref_line is not None and line_val is not None) else 0.0
        )
        vol = float(raw_v) if (raw_v := row.get("volume_usd")) is not None else 0.0
        return (0 if sp is not None and sp <= _MAX_LIQUID_EXCHANGE_SPREAD else 1, diff, 9.0 if sp is None else sp, -vol)

    best = min(cands, key=_rank)
    sp, vol = best.get("bid_ask_spread"), best.get("volume_usd")
    return _effective_prob(best), (float(sp) if sp is not None else None), (float(vol) if vol is not None else None)


def _non_empty(col: str) -> pl.Expr:
    return pl.col(col).is_not_null() & (pl.col(col) != "")


def _when_chain(pairs: Sequence[tuple[pl.Expr, pl.Expr]], default: pl.Expr, alias: str) -> pl.Expr:
    expr = pl.when(pairs[0][0]).then(pairs[0][1])
    for cond, val in pairs[1:]:
        expr = expr.when(cond).then(val)
    return expr.otherwise(default).alias(alias)


def _resolve_market_quote_paths(lake: store.LakeStore) -> list[Path]:
    if (qdir := lake.silver_markets_dir / "market_quote").is_dir() and (parts := sorted(qdir.glob("*.parquet"))):
        return parts
    if (qfile := lake.silver_markets_dir / "market_quote.parquet").is_file():
        return [qfile]
    return []


def _build_signals_frame(lake: store.LakeStore) -> pl.DataFrame:
    if not (quote_paths := _resolve_market_quote_paths(lake)):
        return pl.DataFrame(schema=_SIGNALS_SCHEMA)

    lf = pl.scan_parquet(quote_paths)
    schema_names = set(lf.collect_schema().names())
    select_exprs: list[pl.Expr] = [
        *(pl.col(c) for c in _QUOTE_SCAN_COLUMNS),
        (
            pl.col("last_seen_at_utc").fill_null(pl.col("captured_at_utc")).alias("last_seen_at_utc")
            if "last_seen_at_utc" in schema_names
            else pl.col("captured_at_utc").alias("last_seen_at_utc")
        ),
        (
            pl.col("observation_count").fill_null(1).cast(pl.Int32).alias("observation_count")
            if "observation_count" in schema_names
            else pl.lit(1, dtype=pl.Int32).alias("observation_count")
        ),
    ]

    team_ok, is_alt, mtype = _non_empty("team"), pl.col("is_alternate").fill_null(False), pl.col("market_type")
    is_ml, is_sp = (mtype == "moneyline") & team_ok, (mtype == "spread") & team_ok & ~is_alt
    is_tot, is_pp = (
        (mtype == "total") & ~is_alt,
        (mtype == "player_prop") & _non_empty("gsis_id") & _non_empty("prop_stat"),
    )
    open_ts, last_ts = pl.col("captured_at_utc"), pl.col("last_seen_at_utc")
    bucketed = (
        lf.select(select_exprs)
        .filter(
            pl.col("is_pre_kickoff").eq(True).fill_null(False)
            & pl.col("game_id").is_not_null()
            & as_of_polars_expr(PerGameKickoffCutoff(), timestamp_col="captured_at_utc", kickoff_col="kickoff_utc")
            & as_of_polars_expr(PerGameKickoffCutoff(), timestamp_col="last_seen_at_utc", kickoff_col="kickoff_utc")
            & (pl.col("game_period") == "game")
            & (is_ml | is_sp | is_tot | is_pp)
        )
        .with_columns(
            _when_chain([(is_ml | is_sp, pl.lit("team")), (is_tot, pl.lit("game"))], pl.lit("player"), "_scope"),
            _when_chain([(is_ml | is_sp, pl.col("team")), (is_tot, pl.col("game_id"))], pl.col("gsis_id"), "_ekey"),
            _when_chain(
                [(is_ml, pl.lit("moneyline")), (is_sp, pl.lit("spread")), (is_tot, pl.lit("game_total"))],
                pl.col("prop_stat"),
                "_prop",
            ),
            is_alt.alias("_alt"),
        )
    )

    bucket_cols = ["game_id", "_scope", "_ekey", "_prop"]
    bov_main_expr = (pl.col("source_name") == "bovada") & ~pl.col("_alt")
    meta_lf = bucketed.group_by(bucket_cols, maintain_order=True).agg(
        *(pl.col(c).first() for c in ("season", "week", "kickoff_utc", "gsis_id")),
        pl.col("team").filter(team_ok).first().alias("team"),
        pl.col("player_name").filter(_non_empty("player_name")).first().alias("player_name"),
        open_ts.min().alias("first_ts"),
        last_ts.max().alias("latest_ts"),
        pl.col("observation_count").sum().cast(pl.Int32).alias("obs_count"),
        (bov_main_expr & (pl.col("selection_side") == "home")).any().alias("bov_has_home"),
        (bov_main_expr & (pl.col("selection_side") == "away")).any().alias("bov_has_away"),
    )

    has_prob = pl.col("vig_free_probability").is_finite().fill_null(False) | pl.col(
        "implied_probability"
    ).is_finite().fill_null(False)
    exch_side_ok = (
        pl.when(pl.col("_prop").is_in(["moneyline", "spread"]))
        .then(pl.col("selection_side").is_in(["home", "away"]))
        .otherwise(pl.col("selection_side").is_in(["over", "yes"]))
    )
    exch_elig = (pl.col("source_name") != "bovada") & ~pl.col("_alt") & exch_side_ok & has_prob
    part_cols = [*bucket_cols, "source_name", "_alt", "_exch_elig"]
    boundary_lf = (
        bucketed.with_columns(exch_elig.alias("_exch_elig"))
        .filter(
            (
                (pl.col("source_name") == "bovada")
                & ((open_ts == open_ts.min().over(part_cols)) | (last_ts == last_ts.max().over(part_cols)))
            )
            | (pl.col("_exch_elig") & (last_ts == last_ts.max().over(part_cols)))
        )
        .select(_BOUNDARY_COLUMNS)
    )

    meta_df, boundary_df = pl.collect_all([meta_lf, boundary_lf])
    if meta_df.is_empty():
        return pl.DataFrame(schema=_SIGNALS_SCHEMA)

    meta_by_key = {
        (str(r["game_id"]), str(r["_scope"]), str(r["_ekey"]), str(r["_prop"])): r
        for r in meta_df.iter_rows(named=True)
    }
    rows_by_key: dict[tuple[str, str, str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in boundary_df.iter_rows(named=True):
        rows_by_key[(str(row["game_id"]), str(row["_scope"]), str(row["_ekey"]), str(row["_prop"]))].append(row)
    spread_teams_by_game: dict[str, list[str]] = defaultdict(list)
    for gid, scope, ek, prop_name in meta_by_key:
        if scope == "team" and prop_name == "spread":
            spread_teams_by_game[gid].append(ek)

    output_rows: list[dict[str, Any]] = []
    for key in sorted(meta_by_key):
        meta, rows = meta_by_key[key], rows_by_key.get(key, [])
        game_id, scope, entity_key, prop = key
        bov_main = [r for r in rows if r["source_name"] == "bovada" and not r["_alt"]]
        bov_alt = [r for r in rows if r["source_name"] == "bovada" and r["_alt"]]
        if prop in {"moneyline", "spread"}:
            pri, opp = ("home" if meta["bov_has_home"] else "away" if meta["bov_has_away"] else "yes"), None
        else:
            pri, opp = ("yes", "no") if prop in _BINARY_PROP_STATS else ("over", "under")

        if bov_target := (bov_main or (bov_alt if prop in _BINARY_PROP_STATS else [])):
            t0 = min(r["captured_at_utc"] for r in bov_target)
            t1 = max(r["last_seen_at_utc"] for r in bov_target)
            open_line, open_prob, _, _ = _pick_bovada_snapshot(
                [r for r in bov_target if r["captured_at_utc"] == t0], pri, opp
            )
            lat_line, lat_prob, over_odds, under_odds = _pick_bovada_snapshot(
                [r for r in bov_target if r["last_seen_at_utc"] == t1], pri, opp
            )
        else:
            open_line = lat_line = open_prob = lat_prob = over_odds = under_odds = None

        alt_ts = max((r["last_seen_at_utc"] for r in bov_alt), default=None)
        alts = [
            r
            for r in bov_alt
            if r["last_seen_at_utc"] == alt_ts
            and r.get("selection_side") in {"over", "yes"}
            and r.get("line_value") is not None
        ]
        top_alt = max(alts, key=lambda r: float(r["line_value"]), default=None)

        match_line = prop not in {"moneyline", *_BINARY_PROP_STATS}
        kal_p, kal_sp, kal_v = _pick_exchange_quote(rows, "kalshi", lat_line, match_line)
        if prop == "spread" and kal_p is None and lat_line is not None and lat_line > 0.0:
            opp_teams = [t for t in spread_teams_by_game.get(game_id, ()) if t != entity_key]
            if len(opp_teams) == 1:
                opp_rows = rows_by_key.get((game_id, "team", opp_teams[0], "spread"), [])
                opp_p, opp_sp, opp_v = _pick_exchange_quote(opp_rows, "kalshi", -lat_line, True)
                if opp_p is not None:
                    kal_p, kal_sp, kal_v = 1.0 - opp_p, opp_sp, opp_v
        poly_p, poly_sp, poly_v = _pick_exchange_quote(rows, "polymarket", lat_line, match_line)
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
        top_imp = top_alt.get("implied_probability") if top_alt else None
        line_steam = (lat_line - open_line) if (lat_line is not None and open_line is not None) else None
        prob_steam = (lat_prob - open_prob) if (lat_prob is not None and open_prob is not None) else None
        output_rows.append(
            {
                "game_id": game_id,
                "season": int(meta["season"]) if meta["season"] is not None else None,
                "week": int(meta["week"]) if meta["week"] is not None else None,
                "kickoff_utc": checks.ensure_utc(meta["kickoff_utc"]),
                "entity_scope": scope,
                "entity_key": entity_key,
                "team": str(meta["team"]) if meta["team"] else None,
                "gsis_id": str(meta["gsis_id"]) if meta["gsis_id"] else None,
                "player_name": str(meta["player_name"]) if meta["player_name"] else None,
                "prop_stat": prop,
                "first_captured_at_utc": meta["first_ts"],
                "latest_captured_at_utc": meta["latest_ts"],
                "observation_count": int(meta["obs_count"]),
                "bovada_opening_line_value": open_line,
                "bovada_latest_line_value": lat_line,
                "bovada_line_steam_delta": line_steam,
                "bovada_opening_vig_free_probability": open_prob,
                "bovada_latest_vig_free_probability": lat_prob,
                "bovada_probability_steam_delta": prob_steam,
                "bovada_latest_over_american_odds": over_odds,
                "bovada_latest_under_american_odds": under_odds,
                "bovada_alternate_line_count": len({float(r["line_value"]) for r in alts}),
                "bovada_max_alternate_line_value": float(top_alt["line_value"]) if top_alt else None,
                "bovada_max_alternate_implied_probability": float(top_imp) if top_imp is not None else None,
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
    prob_text = (
        "bovada_opening_vig_free_probability bovada_latest_vig_free_probability "
        "bovada_max_alternate_implied_probability kalshi_latest_probability "
        "polymarket_latest_probability consensus_vig_free_probability"
    )
    prob_cols = prob_text.split()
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
    recover_publish_fn=store.recover_interrupted_market_signals_publish,
    code_hash_fn=store.hash_gold_market_signals_code,
    checks_fn=build_market_signals_checks,
    error_type=MarketSignalsBuildFailed,
    summary_type=MarketSignalsBuildSummary,
    recovery_restores_fn=store.recovery_restores_recorded_market_signals,
)


def _is_sha256_hex(value: object) -> bool:
    return isinstance(value, str) and len(value) == 64 and all(ch in "0123456789abcdefABCDEF" for ch in value)


def _read_stat_cache(cache_path: Path) -> dict[str, dict[str, Any]]:
    if not cache_path.is_file():
        return {}
    try:
        payload = json.loads(cache_path.read_text(encoding="utf-8"))
    except OSError, ValueError:
        return {}
    return payload if isinstance(payload, dict) else {}


def _collect_silver_markets_inputs(
    lake: store.LakeStore,
    *,
    bypass_stat_cache: bool = False,
    stats_out: dict[str, dict[str, Any]] | None = None,
) -> dict[str, str]:
    if not (quote_paths := _resolve_market_quote_paths(lake)):
        return {}
    cached = {} if bypass_stat_cache else _read_stat_cache(lake.root_dir / _SILVER_INPUT_STATS_REL)
    hashes: dict[str, str] = {}
    for pq in quote_paths:
        st = pq.stat()
        rel = lake.relative_posix_path(pq)
        entry = cached.get(rel)
        if (
            isinstance(entry, dict)
            and type(entry.get("size")) is int
            and type(entry.get("mtime_ns")) is int
            and entry["size"] == st.st_size
            and entry["mtime_ns"] == st.st_mtime_ns
            and _is_sha256_hex(sha := entry.get("sha256"))
        ):
            digest = sha
        else:
            digest = store.compute_file_sha256(pq)
        hashes[rel] = digest
        if stats_out is not None:
            stats_out[rel] = {"size": st.st_size, "mtime_ns": st.st_mtime_ns, "sha256": digest}
    return hashes


def build_market_signals_tables(lake: store.LakeStore, *, dry_run: bool = False) -> MarketSignalsBuildSummary:
    """Build, validate, diff, and atomically publish `data/gold/market_signals/`."""

    def _build() -> tuple[dict[str, pl.DataFrame], Callable[..., Any], Callable[[str], None]]:
        stats_out: dict[str, dict[str, Any]] = {}
        if not (silver_inputs := _collect_silver_markets_inputs(lake, stats_out=stats_out)):
            raise MarketSignalsBuildFailed(
                "silver/markets/ has no published market tables; run `silver build markets` first"
            )
        frames = {"market_slate_signals": _build_signals_frame(lake)}

        def _make_state(run_id: str, built_at: str, tables: dict[str, Any]) -> store.MarketSignalsState:
            return store.MarketSignalsState(
                run_id=run_id,
                built_at=built_at,
                markets_silver_run_id=(s.run_id if (s := lake.load_markets_silver_state()) is not None else ""),
                markets_silver_inputs=silver_inputs,
                tables=tables,
                code_sha256=store.hash_gold_market_signals_code(),
            )

        def _post_publish(_run_id: str) -> None:
            store.write_json_atomic(lake.root_dir / _SILVER_INPUT_STATS_REL, stats_out)

        return frames, _make_state, _post_publish

    return checks.publish_market_layer(lake, _LAYER_SPEC, _build, dry_run=dry_run)


def find_market_signals_damage(lake: store.LakeStore, *, after_recovery: bool = False) -> str | None:
    """Return a concise description if published `gold/market_signals/` is incomplete or damaged."""
    return checks.find_market_layer_damage(lake, _LAYER_SPEC, after_recovery=after_recovery)


def market_signals_was_built_by_this_code(state: store.MarketSignalsState) -> bool:
    """Return True when the published Gold market signals state matches the current code hash."""
    return state.code_sha256 == store.hash_gold_market_signals_code()


_INPUT_SOURCES = (("silver/markets", _collect_silver_markets_inputs, lambda s: s.markets_silver_inputs),)
_DEEP_INPUT_SOURCES = (
    (
        "silver/markets",
        lambda lake: _collect_silver_markets_inputs(lake, bypass_stat_cache=True),
        lambda s: s.markets_silver_inputs,
    ),
)


def list_changed_market_signals_inputs(lake: store.LakeStore, state: store.MarketSignalsState) -> list[str]:
    """Return sorted `silver/markets` input paths whose disk SHA-256 differs from `state`."""
    return checks.list_changed_market_layer_inputs(lake, state, _INPUT_SOURCES)


def market_signals_needs_rebuild(lake: store.LakeStore, *, after_recovery: bool = False) -> str | None:
    """Return a rebuild reason string if `gold/market_signals/` is missing, damaged, or stale."""
    return checks.market_layer_needs_rebuild(
        lake,
        _LAYER_SPEC,
        _INPUT_SOURCES,
        after_recovery=after_recovery,
    )


def verify_market_signals_tables(
    lake: store.LakeStore, *, deep: bool = False, snapshot: bool = False
) -> tuple[int, list[str]]:
    """Verify published `gold/market_signals/` files against `manifest/market_signals_state.json`."""
    sources = _DEEP_INPUT_SOURCES if deep else _INPUT_SOURCES
    return checks.verify_market_layer_tables(lake, _LAYER_SPEC, sources, deep=deep, snapshot=snapshot)
