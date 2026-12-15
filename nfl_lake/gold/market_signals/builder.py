"""Deterministic pre-kickoff Gold Market Signals builder (`data/silver/markets/` -> `data/gold/market_signals/`)."""

from __future__ import annotations

import hashlib
import json
import math
from collections import defaultdict
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

import polars as pl

from nfl_lake.platform import layer, store
from nfl_lake.platform.clock import PerGameKickoffCutoff, as_of_polars_expr, ensure_utc, parse_strict_utc
from nfl_lake.platform.sql import split_names
from nfl_lake.silver.markets import checks

_TABLE_KEYS = {"market_slate_signals": ("game_id", "entity_scope", "entity_key", "prop_stat")}
_MAX_LIQUID_EXCHANGE_SPREAD = 0.08
_KALSHI_RETIREMENT_CUTOFF_UTC = parse_strict_utc("2026-12-12T14:31:34Z")


@dataclass(frozen=True, slots=True)
class ConsensusSourcePolicy:
    """Date-scoped capture-window and staleness policy for one market consensus source."""

    source_name: str
    enabled_from_utc: datetime | None = None
    enabled_until_utc: datetime | None = None
    max_source_lag_hours: float | None = 24.0


DEFAULT_CONSENSUS_SOURCE_POLICIES: tuple[ConsensusSourcePolicy, ...] = (
    ConsensusSourcePolicy("bovada", max_source_lag_hours=24.0),
    ConsensusSourcePolicy("kalshi", enabled_until_utc=_KALSHI_RETIREMENT_CUTOFF_UTC, max_source_lag_hours=24.0),
    ConsensusSourcePolicy("polymarket", max_source_lag_hours=24.0),
)


def _format_policy_utc(value: datetime | None) -> str | None:
    return ensure_utc(value).strftime("%Y-%m-%dT%H:%M:%SZ") if value is not None else None


def hash_source_policy(policies: Sequence[ConsensusSourcePolicy] = DEFAULT_CONSENSUS_SOURCE_POLICIES) -> str:
    """Compute canonical SHA-256 digest of date-scoped consensus source policies."""
    canonical = [
        {
            "source_name": policy.source_name,
            "enabled_from_utc": _format_policy_utc(policy.enabled_from_utc),
            "enabled_until_utc": _format_policy_utc(policy.enabled_until_utc),
            "max_source_lag_hours": policy.max_source_lag_hours,
        }
        for policy in sorted(policies, key=lambda item: item.source_name)
    ]
    encoded = json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _source_eligible_for_consensus(
    policy: ConsensusSourcePolicy | None,
    capture_ts: datetime | None,
    decision_ts: datetime,
) -> bool:
    if policy is None or capture_ts is None:
        return False
    cap = ensure_utc(capture_ts)
    dec = ensure_utc(decision_ts)
    if policy.enabled_from_utc is not None and cap < ensure_utc(policy.enabled_from_utc):
        return False
    if policy.enabled_until_utc is not None and cap >= ensure_utc(policy.enabled_until_utc):
        return False
    if policy.max_source_lag_hours is not None:
        lag = dec - cap
        if lag < timedelta(0) or lag > timedelta(hours=policy.max_source_lag_hours):
            return False
    return True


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
    "bovada_opening_raw_implied_probability:f bovada_latest_raw_implied_probability:f "
    "bovada_latest_over_american_odds:i bovada_latest_under_american_odds:i "
    "bovada_alternate_line_count:i bovada_max_alternate_line_value:f bovada_max_alternate_implied_probability:f "
    "kalshi_latest_probability:f kalshi_latest_bid_ask_spread:f kalshi_latest_volume_usd:f "
    "polymarket_latest_probability:f polymarket_latest_bid_ask_spread:f polymarket_latest_volume_usd:f "
    "consensus_vig_free_probability:f cross_source_probability_spread:f contributing_source_count:i"
)


class MarketSignalsBuildFailed(RuntimeError):
    """Raised when `gold build market-signals` fails a hard publish-time check or input check."""


def _finite_float(val: Any) -> float | None:
    if val is not None and math.isfinite(fval := float(val)):
        return fval
    return None


def _effective_prob(row: Mapping[str, Any]) -> float | None:
    for col in ("vig_free_probability", "implied_probability"):
        if (fval := _finite_float(row.get(col))) is not None:
            return fval
    return None


def _pick_bovada_snapshot(
    rows: list[dict[str, Any]], primary: str, opposite: str | None
) -> tuple[float | None, float | None, float | None, int | None, int | None]:
    by_line: dict[float | None, dict[str, dict[str, Any]]] = defaultdict(dict)
    for row in rows:
        if (side := row.get("selection_side")) in {primary, opposite}:
            by_line[row.get("line_value")][str(side)] = row
    valid = [(line, sides) for line, sides in by_line.items() if primary in sides]
    if not valid:
        return None, None, None, None, None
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
        _finite_float(pri.get("vig_free_probability")),
        _finite_float(pri.get("implied_probability")),
        int(pri_am) if pri_am is not None else None,
        int(opp_am) if opp_am is not None else None,
    )


def _pick_exchange_quote(
    rows: list[dict[str, Any]], source: str, ref_line: float | None, match_line: bool
) -> tuple[float | None, float | None, float | None, datetime | None]:
    cands = [r for r in rows if r["source_name"] == source]
    if match_line and ref_line is not None:
        cands = [r for r in cands if r.get("line_value") is not None and abs(float(r["line_value"]) - ref_line) <= 0.51]
    if not cands:
        return None, None, None, None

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
    cap_ts = best.get("last_seen_at_utc") or best.get("captured_at_utc")
    return (
        _effective_prob(best),
        (float(sp) if sp is not None else None),
        (float(vol) if vol is not None else None),
        ensure_utc(cap_ts) if cap_ts is not None else None,
    )


def _non_empty(col: str) -> pl.Expr:
    return pl.col(col).is_not_null() & (pl.col(col) != "")


def _when_chain(pairs: Sequence[tuple[pl.Expr, pl.Expr]], default: pl.Expr, alias: str) -> pl.Expr:
    expr = pl.when(pairs[0][0]).then(pairs[0][1])
    for cond, val in pairs[1:]:
        expr = expr.when(cond).then(val)
    return expr.otherwise(default).alias(alias)


def _build_signals_frame(
    lake: store.LakeStore, *, source_policies: Sequence[ConsensusSourcePolicy] | None = None
) -> pl.DataFrame:
    if not (quote_files := checks.resolve_table_parquet_files(lake.silver_markets_dir, "market_quote")):
        return pl.DataFrame(schema=_SIGNALS_SCHEMA)
    effective_policies = DEFAULT_CONSENSUS_SOURCE_POLICIES if source_policies is None else source_policies
    policy_map = {policy.source_name: policy for policy in effective_policies}

    lf = pl.scan_parquet(quote_files)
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
    elig_lf = bucketed.filter((pl.col("source_name") == "bovada") | exch_elig)
    group_cols = [*bucket_cols, "source_name", "_alt", "line_value"]
    ts_bounds_lf = elig_lf.group_by(group_cols).agg(
        open_ts.min().alias("_min_ts"),
        last_ts.max().alias("_max_ts"),
    )
    boundary_lf = (
        elig_lf.join(ts_bounds_lf, on=group_cols, how="inner", nulls_equal=True)
        .filter(
            ((pl.col("source_name") == "bovada") & ((open_ts == pl.col("_min_ts")) | (last_ts == pl.col("_max_ts"))))
            | ((pl.col("source_name") != "bovada") & (last_ts == pl.col("_max_ts")))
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
            open_line, open_prob, open_raw_prob, _, _ = _pick_bovada_snapshot(
                [r for r in bov_target if r["captured_at_utc"] == t0], pri, opp
            )
            lat_line, lat_prob, lat_raw_prob, over_odds, under_odds = _pick_bovada_snapshot(
                [r for r in bov_target if r["last_seen_at_utc"] == t1], pri, opp
            )
            bov_ts = ensure_utc(t1)
        else:
            open_line = lat_line = open_prob = lat_prob = open_raw_prob = lat_raw_prob = over_odds = under_odds = None
            bov_ts = None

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
        kal_p, kal_sp, kal_v, kal_ts = _pick_exchange_quote(rows, "kalshi", lat_line, match_line)
        if prop == "spread" and kal_p is None and lat_line is not None and lat_line > 0.0:
            opp_teams = [t for t in spread_teams_by_game.get(game_id, ()) if t != entity_key]
            if len(opp_teams) == 1:
                opp_rows = rows_by_key.get((game_id, "team", opp_teams[0], "spread"), [])
                opp_p, opp_sp, opp_v, opp_ts = _pick_exchange_quote(opp_rows, "kalshi", -lat_line, True)
                if opp_p is not None:
                    kal_p, kal_sp, kal_v, kal_ts = 1.0 - opp_p, opp_sp, opp_v, opp_ts
        poly_p, poly_sp, poly_v, poly_ts = _pick_exchange_quote(rows, "polymarket", lat_line, match_line)
        if all(v is None for v in (lat_prob, lat_raw_prob, lat_line, kal_p, poly_p)):
            continue

        decision_ts = checks.ensure_utc(meta["latest_ts"])
        contrib = [
            p
            for src, p, src_ts in (
                ("bovada", lat_prob, bov_ts),
                ("kalshi", kal_p if kal_sp is not None and kal_sp <= _MAX_LIQUID_EXCHANGE_SPREAD else None, kal_ts),
                (
                    "polymarket",
                    poly_p if poly_sp is not None and poly_sp <= _MAX_LIQUID_EXCHANGE_SPREAD else None,
                    poly_ts,
                ),
            )
            if p is not None and _source_eligible_for_consensus(policy_map.get(src), src_ts, decision_ts)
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
                "bovada_opening_raw_implied_probability": open_raw_prob,
                "bovada_latest_raw_implied_probability": lat_raw_prob,
                "bovada_latest_over_american_odds": over_odds,
                "bovada_latest_under_american_odds": under_odds,
                "bovada_alternate_line_count": len({float(r["line_value"]) for r in alts}),
                "bovada_max_alternate_line_value": float(top_alt["line_value"]) if top_alt else None,
                "bovada_max_alternate_implied_probability": float(top_imp) if top_imp is not None else None,
                **{
                    f"{src}_latest_{sfx}": val
                    for src, vals in (("kalshi", (kal_p, kal_sp, kal_v)), ("polymarket", (poly_p, poly_sp, poly_v)))
                    for sfx, val in zip(("probability", "bid_ask_spread", "volume_usd"), vals, strict=True)
                },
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
    prob_cols = split_names(
        "bovada_opening_vig_free_probability bovada_latest_vig_free_probability "
        "bovada_opening_raw_implied_probability bovada_latest_raw_implied_probability "
        "bovada_max_alternate_implied_probability kalshi_latest_probability "
        "polymarket_latest_probability consensus_vig_free_probability"
    )
    spread_cols = (
        "cross_source_probability_spread",
        "kalshi_latest_bid_ask_spread",
        "polymarket_latest_bid_ask_spread",
    )
    t = "gold_market_signals.market_slate_signals"
    q_pre = f"SELECT game_id, entity_scope, entity_key, prop_stat, first_captured_at_utc, latest_captured_at_utc, kickoff_utc FROM {t} WHERE kickoff_utc IS NULL OR first_captured_at_utc IS NULL OR latest_captured_at_utc IS NULL OR latest_captured_at_utc >= kickoff_utc OR first_captured_at_utc > latest_captured_at_utc"
    q_prob = f"SELECT game_id, entity_key, prop_stat, bovada_latest_vig_free_probability, kalshi_latest_probability, polymarket_latest_probability, consensus_vig_free_probability FROM {t} WHERE {' OR '.join(checks.bad_unit_float_sql(c, tolerance=0.0) for c in prob_cols)}"
    q_sp = f"SELECT game_id, entity_key, prop_stat, observation_count, contributing_source_count, cross_source_probability_spread FROM {t} WHERE observation_count < 1 OR bovada_alternate_line_count < 0 OR contributing_source_count < 0 OR {' OR '.join(checks.bad_unit_float_sql(c, tolerance=0.0) for c in spread_cols)}"
    return (
        checks.build_unique_key_check("market_signals_unique_non_null_key", t, _TABLE_KEYS["market_slate_signals"]),
        checks.DataCheck("market_signals_strict_pre_kickoff", "error", "Signals strictly precede kickoff_utc.", q_pre),
        checks.DataCheck(
            "market_signals_valid_probabilities", "error", "Signal probabilities finite and in [0, 1].", q_prob
        ),
        checks.DataCheck(
            "market_signals_valid_spreads_and_counts", "error", "Counts and spreads non-negative and bounded.", q_sp
        ),
    )


def _collect_silver_markets_inputs(lake: store.LakeStore) -> dict[str, str]:
    paths = layer.resolve_table_parquet_files(lake.silver_markets_dir, "market_quote")
    digests = store.hash_files_sha256(paths, lake_root=lake.root_dir, read_only=lake.read_only)
    return {lake.relative_posix_path(path): digests[path] for path in paths}


MARKET_SIGNALS_LAYER_SPEC = layer.LayerSpec(
    layer_key="market_signals",
    table_heading="market signals table",
    table_keys=_TABLE_KEYS,
    code_sha256_fn=store.hash_gold_market_signals_code,
    was_built_by_this_code_fn=lambda state: (
        state.code_sha256 == store.hash_gold_market_signals_code()
        and state.source_policy_sha256 == hash_source_policy()
    ),
    input_specs=(
        layer.LayerInputSpec(
            name="silver/markets",
            list_changed=lambda lake, state: store.list_changed_files(
                _collect_silver_markets_inputs(lake), state.markets_silver_inputs
            ),
        ),
    ),
    damage_check_mode="exists",
    register_views_in_verify=True,
    upstream_layer_name="silver/markets",
    upstream_file_kind="input",
)


def build_market_signals_tables(
    lake: store.LakeStore,
    *,
    dry_run: bool = False,
    source_policies: Sequence[ConsensusSourcePolicy] | None = None,
) -> layer.LayerBuildSummary:
    """Build, validate, diff, and atomically publish `data/gold/market_signals/`."""
    effective_policies = DEFAULT_CONSENSUS_SOURCE_POLICIES if source_policies is None else tuple(source_policies)
    policy_sha = hash_source_policy(effective_policies)

    def _build() -> tuple[dict[str, pl.DataFrame], Callable[..., Any], None]:
        if not (silver_inputs := _collect_silver_markets_inputs(lake)):
            raise MarketSignalsBuildFailed(
                "silver/markets/ has no published market tables; run `silver build markets` first"
            )
        frames = {"market_slate_signals": _build_signals_frame(lake, source_policies=effective_policies)}

        def _make_state(run_id: str, built_at: str, tables: dict[str, Any]) -> store.MarketSignalsState:
            return store.MarketSignalsState(
                run_id=run_id,
                built_at=built_at,
                markets_silver_inputs=silver_inputs,
                tables=tables,
                code_sha256=store.hash_gold_market_signals_code(),
                source_policy_sha256=policy_sha,
            )

        return frames, _make_state, None

    return layer.publish_frame_layer(
        lake,
        MARKET_SIGNALS_LAYER_SPEC,
        run_id_prefix="sig",
        error_type=MarketSignalsBuildFailed,
        summary_type=layer.LayerBuildSummary,
        build_frames_and_state=_build,
        checks_fn=build_market_signals_checks,
        dry_run=dry_run,
    )


def verify_market_signals_tables(
    lake: store.LakeStore, *, deep: bool = False, snapshot: bool = False
) -> tuple[int, list[str]]:
    """Verify published `gold/market_signals/` files against `manifest/market_signals_state.json`."""
    return layer.verify_layer_tables(
        lake,
        MARKET_SIGNALS_LAYER_SPEC,
        deep=deep,
        snapshot=snapshot,
        build_checks=lambda _con, _state: build_market_signals_checks(),
    )
