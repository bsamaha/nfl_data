"""Deterministic pre-kickoff Gold Market Signals builder (`data/silver/markets/` -> `data/gold/market_signals/`)."""

from __future__ import annotations

import logging
import math
import shutil
import uuid
from collections import defaultdict
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import polars as pl

from nfl_lake.platform.changes import TableChange, compare_table
from nfl_lake.platform.sql import open_utc_duckdb, sql_path
from nfl_lake.platform.store import (
    CheckResultRecord,
    CoreTableRecord,
    LakeStore,
    MarketSignalsState,
    QualityReport,
    TableChangeRecord,
    compute_file_sha256,
    format_utc_iso,
    hash_gold_market_signals_code,
    list_changed_files,
    recover_interrupted_market_signals_publish,
    replace_with_retry,
    utc_now,
)
from nfl_lake.silver.nfl.checks import CheckReport, DataCheck, run_checks

logger = logging.getLogger("nfl_lake")

GOLD_MARKET_SIGNAL_TABLE_NAMES: tuple[str, ...] = ("market_slate_signals",)

_TABLE_KEYS: dict[str, tuple[str, ...]] = {
    "market_slate_signals": ("game_id", "entity_scope", "entity_key", "prop_stat"),
}

_SILVER_MARKETS_INPUT_TABLES: tuple[str, ...] = (
    "market_event.parquet",
    "market_quote.parquet",
    "market_orderbook.parquet",
)

_MAX_LIQUID_EXCHANGE_SPREAD = 0.08
_BINARY_PROP_STATS = frozenset({"anytime_td", "two_plus_tds", "three_plus_tds", "first_td"})

_SIGNALS_SCHEMA: dict[str, pl.DataType] = {
    "game_id": pl.String,
    "season": pl.Int32,
    "week": pl.Int32,
    "kickoff_utc": pl.Datetime("us", "UTC"),
    "entity_scope": pl.String,
    "entity_key": pl.String,
    "team": pl.String,
    "gsis_id": pl.String,
    "player_name": pl.String,
    "prop_stat": pl.String,
    "first_captured_at_utc": pl.Datetime("us", "UTC"),
    "latest_captured_at_utc": pl.Datetime("us", "UTC"),
    "observation_count": pl.Int32,
    "bovada_opening_line_value": pl.Float64,
    "bovada_latest_line_value": pl.Float64,
    "bovada_line_steam_delta": pl.Float64,
    "bovada_opening_vig_free_probability": pl.Float64,
    "bovada_latest_vig_free_probability": pl.Float64,
    "bovada_probability_steam_delta": pl.Float64,
    "bovada_latest_over_american_odds": pl.Int32,
    "bovada_latest_under_american_odds": pl.Int32,
    "bovada_alternate_line_count": pl.Int32,
    "bovada_max_alternate_line_value": pl.Float64,
    "bovada_max_alternate_implied_probability": pl.Float64,
    "kalshi_latest_probability": pl.Float64,
    "kalshi_latest_bid_ask_spread": pl.Float64,
    "kalshi_latest_volume_usd": pl.Float64,
    "polymarket_latest_probability": pl.Float64,
    "polymarket_latest_bid_ask_spread": pl.Float64,
    "polymarket_latest_volume_usd": pl.Float64,
    "consensus_vig_free_probability": pl.Float64,
    "cross_source_probability_spread": pl.Float64,
    "contributing_source_count": pl.Int32,
}


class MarketSignalsBuildFailed(RuntimeError):
    """Raised when `gold build market-signals` fails a hard publish-time check or input check."""


@dataclass(frozen=True)
class MarketSignalsBuildSummary:
    """Result summary for `build_market_signals_tables`."""

    run_id: str
    published: bool
    dry_run: bool
    table_rows: dict[str, int]
    check_report: CheckReport
    table_changes: dict[str, TableChange]
    recovery_note: str | None = None


def _ensure_utc(value: object) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    return None


def _collect_silver_markets_inputs(lake: LakeStore) -> dict[str, str]:
    inputs: dict[str, str] = {}
    for filename in _SILVER_MARKETS_INPUT_TABLES:
        path = lake.silver_markets_dir / filename
        if path.is_file():
            inputs[lake.relative_posix_path(path)] = compute_file_sha256(path)
    return inputs


def _effective_probability(row: Mapping[str, Any]) -> float | None:
    for col in ("vig_free_probability", "implied_probability"):
        val = row.get(col)
        if val is not None and math.isfinite(float(val)):
            return float(val)
    return None


def _pick_representative_bovada_snapshot(
    rows: list[dict[str, Any]],
    *,
    primary_side: str,
    opposite_side: str | None,
) -> tuple[float | None, float | None, int | None, int | None]:
    by_line: dict[float | None, dict[str, dict[str, Any]]] = defaultdict(dict)
    for row in rows:
        side = row.get("selection_side")
        if side in {primary_side, opposite_side}:
            by_line[row.get("line_value")][str(side)] = row

    candidates: list[tuple[int, float, float | None, dict[str, dict[str, Any]]]] = []
    for line_val, sides in by_line.items():
        primary = sides.get(primary_side)
        if primary is None:
            continue
        has_both = 0 if (opposite_side is not None and opposite_side in sides) else 1
        prob = _effective_probability(primary)
        balance = abs((prob if prob is not None else 0.5) - 0.5)
        candidates.append((has_both, balance, line_val, sides))
    if not candidates:
        return None, None, None, None
    candidates.sort(key=lambda item: (item[0], item[1], item[2] if item[2] is not None else -1e9))
    _, _, chosen_line, chosen_sides = candidates[0]
    primary = chosen_sides[primary_side]
    opposite = chosen_sides.get(opposite_side) if opposite_side is not None else None
    prob = _effective_probability(primary)
    over_odds = int(primary["american_odds"]) if primary.get("american_odds") is not None else None
    under_odds = (
        int(opposite["american_odds"]) if (opposite is not None and opposite.get("american_odds") is not None) else None
    )
    return (float(chosen_line) if chosen_line is not None else None), prob, over_odds, under_odds


def _pick_best_exchange_quote(
    rows: list[dict[str, Any]],
    *,
    reference_line: float | None,
    match_line: bool,
) -> tuple[float | None, float | None, float | None, datetime | None]:
    if not rows:
        return None, None, None, None
    latest_ts = max(r["captured_at_utc"] for r in rows)
    latest_rows = [r for r in rows if r["captured_at_utc"] == latest_ts]
    if match_line and reference_line is not None:
        matched = [
            r
            for r in latest_rows
            if r.get("line_value") is not None and abs(float(r["line_value"]) - reference_line) <= 0.51
        ]
        if not matched:
            return None, None, None, latest_ts
        latest_rows = matched

    def _rank_key(row: dict[str, Any]) -> tuple[int, float, float, float]:
        spread = row.get("bid_ask_spread")
        is_liquid = 0 if (spread is not None and float(spread) <= _MAX_LIQUID_EXCHANGE_SPREAD) else 1
        line_diff = (
            abs(float(row["line_value"]) - reference_line)
            if (match_line and reference_line is not None and row.get("line_value") is not None)
            else 0.0
        )
        spread_val = float(spread) if spread is not None else 9.0
        vol = float(row["volume_usd"]) if row.get("volume_usd") is not None else 0.0
        return (is_liquid, line_diff, spread_val, -vol)

    best = min(latest_rows, key=_rank_key)
    prob = _effective_probability(best)
    spread = float(best["bid_ask_spread"]) if best.get("bid_ask_spread") is not None else None
    vol = float(best["volume_usd"]) if best.get("volume_usd") is not None else None
    return prob, spread, vol, latest_ts


def _build_signals_frame(lake: LakeStore) -> pl.DataFrame:
    quote_path = lake.silver_markets_dir / "market_quote.parquet"
    if not quote_path.is_file():
        return pl.DataFrame(schema=_SIGNALS_SCHEMA)

    quotes = pl.read_parquet(quote_path).filter(
        (pl.col("is_pre_kickoff") == True)
        & pl.col("game_id").is_not_null()
        & pl.col("kickoff_utc").is_not_null()
        & (pl.col("captured_at_utc") < pl.col("kickoff_utc"))
        & (pl.col("game_period") == "game")
    )
    if quotes.is_empty():
        return pl.DataFrame(schema=_SIGNALS_SCHEMA)

    buckets: dict[tuple[str, str, str, str], list[dict[str, Any]]] = defaultdict(list)
    bucket_meta: dict[tuple[str, str, str, str], dict[str, Any]] = {}

    for row in quotes.iter_rows(named=True):
        mtype = row["market_type"]
        prop_stat = row["prop_stat"]
        game_id = str(row["game_id"])
        season = row["season"]
        week = row["week"]
        kickoff_utc = _ensure_utc(row["kickoff_utc"])
        captured_at_utc = _ensure_utc(row["captured_at_utc"])
        if kickoff_utc is None or captured_at_utc is None or captured_at_utc >= kickoff_utc:
            continue

        key: tuple[str, str, str, str] | None = None
        team_val = row["team"]
        gsis_val = row["gsis_id"]
        player_val = row["player_name"]

        if mtype == "moneyline" and team_val:
            key = (game_id, "team", str(team_val), "moneyline")
        elif mtype == "spread" and team_val and not row["is_alternate"]:
            key = (game_id, "team", str(team_val), "spread")
        elif mtype == "total" and not row["is_alternate"]:
            key = (game_id, "game", game_id, "game_total")
        elif mtype == "player_prop" and gsis_val and prop_stat:
            key = (game_id, "player", str(gsis_val), str(prop_stat))

        if key is None:
            continue

        buckets[key].append(row)
        if key not in bucket_meta:
            bucket_meta[key] = {
                "game_id": game_id,
                "season": int(season) if season is not None else None,
                "week": int(week) if week is not None else None,
                "kickoff_utc": kickoff_utc,
                "entity_scope": key[1],
                "entity_key": key[2],
                "team": str(team_val) if team_val else None,
                "gsis_id": str(gsis_val) if gsis_val else None,
                "player_name": str(player_val) if player_val else None,
                "prop_stat": key[3],
            }
        else:
            meta = bucket_meta[key]
            if meta["team"] is None and team_val:
                meta["team"] = str(team_val)
            if meta["player_name"] is None and player_val:
                meta["player_name"] = str(player_val)

    output_rows: list[dict[str, Any]] = []
    for key in sorted(buckets.keys()):
        rows = buckets[key]
        meta = bucket_meta[key]
        prop_stat = meta["prop_stat"]
        entity_scope = meta["entity_scope"]

        all_timestamps = sorted({r["captured_at_utc"] for r in rows})
        first_ts = all_timestamps[0]
        latest_ts = all_timestamps[-1]

        bovada_rows = [r for r in rows if r["source_name"] == "bovada"]
        bovada_main = [r for r in bovada_rows if not r["is_alternate"]]
        bovada_alt = [r for r in bovada_rows if r["is_alternate"]]
        kalshi_rows = [r for r in rows if r["source_name"] == "kalshi" and not r["is_alternate"]]
        poly_rows = [r for r in rows if r["source_name"] == "polymarket" and not r["is_alternate"]]

        if prop_stat in {"moneyline", "spread"}:
            bov_sides = {str(r["selection_side"]) for r in bovada_main if r.get("selection_side")}
            primary_side = "home" if "home" in bov_sides else ("away" if "away" in bov_sides else "yes")
            opposite_side = None
        elif prop_stat in _BINARY_PROP_STATS:
            primary_side = "yes"
            opposite_side = "no"
        else:
            primary_side = "over"
            opposite_side = "under"

        bov_open_line: float | None = None
        bov_latest_line: float | None = None
        bov_open_prob: float | None = None
        bov_latest_prob: float | None = None
        bov_over_odds: int | None = None
        bov_under_odds: int | None = None

        bov_target = bovada_main if bovada_main else (bovada_alt if prop_stat in _BINARY_PROP_STATS else [])
        if bov_target:
            bov_ts_sorted = sorted({r["captured_at_utc"] for r in bov_target})
            first_bov_rows = [r for r in bov_target if r["captured_at_utc"] == bov_ts_sorted[0]]
            latest_bov_rows = [r for r in bov_target if r["captured_at_utc"] == bov_ts_sorted[-1]]
            bov_open_line, bov_open_prob, _, _ = _pick_representative_bovada_snapshot(
                first_bov_rows, primary_side=primary_side, opposite_side=opposite_side
            )
            bov_latest_line, bov_latest_prob, bov_over_odds, bov_under_odds = _pick_representative_bovada_snapshot(
                latest_bov_rows, primary_side=primary_side, opposite_side=opposite_side
            )

        alt_count = 0
        max_alt_line: float | None = None
        max_alt_prob: float | None = None
        if bovada_alt:
            latest_alt_ts = max(r["captured_at_utc"] for r in bovada_alt)
            latest_alts = [
                r
                for r in bovada_alt
                if r["captured_at_utc"] == latest_alt_ts
                and r.get("selection_side") in {"over", "yes"}
                and r.get("line_value") is not None
            ]
            distinct_alt_lines = {float(r["line_value"]) for r in latest_alts}
            alt_count = len(distinct_alt_lines)
            if latest_alts:
                highest_alt = max(latest_alts, key=lambda r: float(r["line_value"]))
                max_alt_line = float(highest_alt["line_value"])
                max_alt_prob = (
                    float(highest_alt["implied_probability"])
                    if highest_alt.get("implied_probability") is not None
                    else None
                )

        match_line = prop_stat not in {"moneyline", *_BINARY_PROP_STATS}
        kalshi_side_rows = (
            [r for r in kalshi_rows if r.get("selection_side") in {"over", "yes", "home", "away"}]
            if kalshi_rows
            else []
        )
        poly_side_rows = (
            [
                r
                for r in poly_rows
                if r.get("selection_side")
                in ({"home", "away"} if prop_stat in {"moneyline", "spread"} else {"over", "yes"})
            ]
            if poly_rows
            else []
        )

        kalshi_prob, kalshi_spread, kalshi_vol, _ = _pick_best_exchange_quote(
            kalshi_side_rows, reference_line=bov_latest_line, match_line=match_line
        )
        poly_prob, poly_spread, poly_vol, _ = _pick_best_exchange_quote(
            poly_side_rows, reference_line=bov_latest_line, match_line=match_line
        )

        contributing_probs: list[float] = []
        if bov_latest_prob is not None:
            contributing_probs.append(bov_latest_prob)
        if kalshi_prob is not None and kalshi_spread is not None and kalshi_spread <= _MAX_LIQUID_EXCHANGE_SPREAD:
            contributing_probs.append(kalshi_prob)
        if poly_prob is not None and poly_spread is not None and poly_spread <= _MAX_LIQUID_EXCHANGE_SPREAD:
            contributing_probs.append(poly_prob)

        if all(v is None for v in (bov_latest_prob, bov_latest_line, kalshi_prob, poly_prob)):
            continue

        consensus_prob = sum(contributing_probs) / len(contributing_probs) if contributing_probs else None
        cross_spread = (
            (max(contributing_probs) - min(contributing_probs))
            if len(contributing_probs) >= 2
            else (0.0 if len(contributing_probs) == 1 else None)
        )

        line_steam = (
            (bov_latest_line - bov_open_line) if (bov_latest_line is not None and bov_open_line is not None) else None
        )
        prob_steam = (
            (bov_latest_prob - bov_open_prob) if (bov_latest_prob is not None and bov_open_prob is not None) else None
        )

        output_rows.append(
            {
                "game_id": meta["game_id"],
                "season": meta["season"],
                "week": meta["week"],
                "kickoff_utc": meta["kickoff_utc"],
                "entity_scope": entity_scope,
                "entity_key": meta["entity_key"],
                "team": meta["team"],
                "gsis_id": meta["gsis_id"],
                "player_name": meta["player_name"],
                "prop_stat": prop_stat,
                "first_captured_at_utc": first_ts,
                "latest_captured_at_utc": latest_ts,
                "observation_count": len(all_timestamps),
                "bovada_opening_line_value": bov_open_line,
                "bovada_latest_line_value": bov_latest_line,
                "bovada_line_steam_delta": line_steam,
                "bovada_opening_vig_free_probability": bov_open_prob,
                "bovada_latest_vig_free_probability": bov_latest_prob,
                "bovada_probability_steam_delta": prob_steam,
                "bovada_latest_over_american_odds": bov_over_odds,
                "bovada_latest_under_american_odds": bov_under_odds,
                "bovada_alternate_line_count": alt_count,
                "bovada_max_alternate_line_value": max_alt_line,
                "bovada_max_alternate_implied_probability": max_alt_prob,
                "kalshi_latest_probability": kalshi_prob,
                "kalshi_latest_bid_ask_spread": kalshi_spread,
                "kalshi_latest_volume_usd": kalshi_vol,
                "polymarket_latest_probability": poly_prob,
                "polymarket_latest_bid_ask_spread": poly_spread,
                "polymarket_latest_volume_usd": poly_vol,
                "consensus_vig_free_probability": consensus_prob,
                "cross_source_probability_spread": cross_spread,
                "contributing_source_count": len(contributing_probs),
            }
        )

    if not output_rows:
        return pl.DataFrame(schema=_SIGNALS_SCHEMA)
    return pl.DataFrame(output_rows, schema=_SIGNALS_SCHEMA).sort(list(_TABLE_KEYS["market_slate_signals"]))


def build_market_signals_checks() -> tuple[DataCheck, ...]:
    """Return publish-time DuckDB data quality checks for `gold/market_signals/`."""
    return (
        DataCheck(
            name="market_signals_unique_non_null_key",
            severity="error",
            description="Every market_slate_signals row has a unique non-null (game_id, entity_scope, entity_key, prop_stat) key.",
            query="""
            SELECT game_id, entity_scope, entity_key, prop_stat, COUNT(*) AS row_count
            FROM gold_market_signals.market_slate_signals
            GROUP BY game_id, entity_scope, entity_key, prop_stat
            HAVING game_id IS NULL OR entity_scope IS NULL OR entity_key IS NULL OR prop_stat IS NULL OR COUNT(*) > 1
            """,
        ),
        DataCheck(
            name="market_signals_strict_pre_kickoff",
            severity="error",
            description="Every signal row strictly precedes kickoff_utc with first_captured_at_utc <= latest_captured_at_utc.",
            query="""
            SELECT game_id, entity_scope, entity_key, prop_stat, first_captured_at_utc, latest_captured_at_utc, kickoff_utc
            FROM gold_market_signals.market_slate_signals
            WHERE kickoff_utc IS NULL
               OR first_captured_at_utc IS NULL
               OR latest_captured_at_utc IS NULL
               OR latest_captured_at_utc >= kickoff_utc
               OR first_captured_at_utc > latest_captured_at_utc
            """,
        ),
        DataCheck(
            name="market_signals_valid_probabilities",
            severity="error",
            description="All probabilities in market_slate_signals are finite and in [0.0, 1.0].",
            query="""
            SELECT game_id, entity_key, prop_stat,
                   bovada_latest_vig_free_probability, kalshi_latest_probability,
                   polymarket_latest_probability, consensus_vig_free_probability
            FROM gold_market_signals.market_slate_signals
            WHERE (bovada_opening_vig_free_probability IS NOT NULL AND (isnan(bovada_opening_vig_free_probability) OR bovada_opening_vig_free_probability < 0.0 OR bovada_opening_vig_free_probability > 1.0))
               OR (bovada_latest_vig_free_probability IS NOT NULL AND (isnan(bovada_latest_vig_free_probability) OR bovada_latest_vig_free_probability < 0.0 OR bovada_latest_vig_free_probability > 1.0))
               OR (bovada_max_alternate_implied_probability IS NOT NULL AND (isnan(bovada_max_alternate_implied_probability) OR bovada_max_alternate_implied_probability < 0.0 OR bovada_max_alternate_implied_probability > 1.0))
               OR (kalshi_latest_probability IS NOT NULL AND (isnan(kalshi_latest_probability) OR kalshi_latest_probability < 0.0 OR kalshi_latest_probability > 1.0))
               OR (polymarket_latest_probability IS NOT NULL AND (isnan(polymarket_latest_probability) OR polymarket_latest_probability < 0.0 OR polymarket_latest_probability > 1.0))
               OR (consensus_vig_free_probability IS NOT NULL AND (isnan(consensus_vig_free_probability) OR consensus_vig_free_probability < 0.0 OR consensus_vig_free_probability > 1.0))
            """,
        ),
        DataCheck(
            name="market_signals_valid_spreads_and_counts",
            severity="error",
            description="Observation counts, alternate line counts, and spreads are non-negative and bounded.",
            query="""
            SELECT game_id, entity_key, prop_stat, observation_count, contributing_source_count, cross_source_probability_spread
            FROM gold_market_signals.market_slate_signals
            WHERE observation_count < 1
               OR bovada_alternate_line_count < 0
               OR contributing_source_count < 0
               OR (cross_source_probability_spread IS NOT NULL AND (isnan(cross_source_probability_spread) OR cross_source_probability_spread < 0.0 OR cross_source_probability_spread > 1.0))
               OR (kalshi_latest_bid_ask_spread IS NOT NULL AND (isnan(kalshi_latest_bid_ask_spread) OR kalshi_latest_bid_ask_spread < 0.0 OR kalshi_latest_bid_ask_spread > 1.0))
               OR (polymarket_latest_bid_ask_spread IS NOT NULL AND (isnan(polymarket_latest_bid_ask_spread) OR polymarket_latest_bid_ask_spread < 0.0 OR polymarket_latest_bid_ask_spread > 1.0))
            """,
        ),
    )


def _register_views(connection: duckdb.DuckDBPyConnection, folder: Path) -> None:
    connection.execute("CREATE SCHEMA IF NOT EXISTS gold_market_signals")
    for table_name in GOLD_MARKET_SIGNAL_TABLE_NAMES:
        pq = folder / f"{table_name}.parquet"
        connection.execute(
            f"CREATE OR REPLACE VIEW gold_market_signals.{table_name} AS SELECT * FROM read_parquet('{sql_path(pq)}')"
        )


def _check_outcomes_to_records(report: CheckReport) -> list[CheckResultRecord]:
    records: list[CheckResultRecord] = []
    for outcome in report.outcomes:
        samples: list[dict[str, bool | int | float | str | None]] = []
        for row in outcome.sample_rows:
            sample_dict: dict[str, bool | int | float | str | None] = {}
            for col_name, value in zip(outcome.columns, row, strict=True):
                if isinstance(value, (bool, int, float, str)) or value is None:
                    sample_dict[col_name] = value
                else:
                    sample_dict[col_name] = str(value)
            samples.append(sample_dict)
        records.append(
            CheckResultRecord(
                name=outcome.name,
                severity=outcome.severity,
                description=outcome.description,
                failure_count=outcome.failure_count,
                sample_rows=samples,
            )
        )
    return records


def _table_changes_to_records(changes: Mapping[str, TableChange]) -> dict[str, TableChangeRecord]:
    return {
        name: TableChangeRecord(
            rows_before=change.rows_before,
            rows_after=change.rows_after,
            added_rows=change.added_rows,
            removed_rows=change.removed_rows,
            changed_rows=change.changed_rows,
            changed_columns=dict(change.changed_columns),
            added_columns=list(change.added_columns),
            removed_columns=list(change.removed_columns),
            retyped_columns=list(change.retyped_columns),
            not_compared=change.not_compared,
        )
        for name, change in changes.items()
    }


def build_market_signals_tables(
    lake: LakeStore,
    *,
    dry_run: bool = False,
) -> MarketSignalsBuildSummary:
    """Build, validate, diff, and atomically publish `data/gold/market_signals/`."""
    if lake.read_only:
        raise PermissionError(f"{lake.root_dir} is a read-only snapshot store")

    started_at = utc_now()
    run_id = f"sig_{started_at:%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:4]}"
    staged_dir = lake.staging_dir / run_id

    with lake.acquire_lock("gold_market_signals"):
        recovery_note = recover_interrupted_market_signals_publish(lake)
        silver_inputs = _collect_silver_markets_inputs(lake)
        if not silver_inputs:
            raise MarketSignalsBuildFailed(
                "silver/markets/ has no published market tables; run `silver build markets` first"
            )

        frame = _build_signals_frame(lake)
        shutil.rmtree(staged_dir, ignore_errors=True)
        staged_dir.mkdir(parents=True, exist_ok=True)
        try:
            table_name = "market_slate_signals"
            out_path = staged_dir / f"{table_name}.parquet"
            frame.write_parquet(out_path, compression="zstd")
            table_rows = {table_name: frame.height}
            rel_path = lake.relative_posix_path(lake.gold_market_signals_dir / f"{table_name}.parquet")
            table_records = {
                table_name: CoreTableRecord(
                    rows=frame.height,
                    files={rel_path: compute_file_sha256(out_path)},
                )
            }

            con = open_utc_duckdb()
            try:
                _register_views(con, staged_dir)
                check_report = run_checks(con, build_market_signals_checks())
                pub_path = lake.gold_market_signals_dir / f"{table_name}.parquet"
                table_changes = {
                    table_name: compare_table(
                        con,
                        table_name,
                        _TABLE_KEYS[table_name],
                        [pub_path] if pub_path.is_file() else [],
                        [out_path],
                    )
                }
            finally:
                con.close()

            if check_report.errors:
                error_names = ", ".join(o.name for o in check_report.errors)
                raise MarketSignalsBuildFailed(f"gold build market-signals failed hard check(s): {error_names}")

            if dry_run:
                return MarketSignalsBuildSummary(
                    run_id=run_id,
                    published=False,
                    dry_run=True,
                    table_rows=table_rows,
                    check_report=check_report,
                    table_changes=table_changes,
                    recovery_note=recovery_note,
                )

            lake.gold_market_signals_dir.parent.mkdir(parents=True, exist_ok=True)
            backup_dir = lake.gold_market_signals_backup_dir
            shutil.rmtree(backup_dir, ignore_errors=True)
            moved_old = False
            if lake.gold_market_signals_dir.exists():
                replace_with_retry(lake.gold_market_signals_dir, backup_dir)
                moved_old = True
            try:
                replace_with_retry(staged_dir, lake.gold_market_signals_dir)
                built_at = format_utc_iso(utc_now())
                markets_silver_state = lake.load_markets_silver_state()
                state = MarketSignalsState(
                    run_id=run_id,
                    built_at=built_at,
                    markets_silver_run_id=markets_silver_state.run_id if markets_silver_state is not None else "",
                    markets_silver_inputs=silver_inputs,
                    tables=table_records,
                    code_sha256=hash_gold_market_signals_code(),
                )
                quality_report = QualityReport(
                    run_id=run_id,
                    checks=_check_outcomes_to_records(check_report),
                    table_profiles={},
                    table_changes=_table_changes_to_records(table_changes),
                )
                lake.save_market_signals_state(state)
                lake.save_market_signals_quality_report(quality_report)
            except BaseException:
                if moved_old and backup_dir.exists() and not lake.gold_market_signals_dir.exists():
                    replace_with_retry(backup_dir, lake.gold_market_signals_dir)
                raise
            finally:
                if backup_dir.exists():
                    shutil.rmtree(backup_dir, ignore_errors=True)

            return MarketSignalsBuildSummary(
                run_id=run_id,
                published=True,
                dry_run=False,
                table_rows=table_rows,
                check_report=check_report,
                table_changes=table_changes,
                recovery_note=recovery_note,
            )
        finally:
            shutil.rmtree(staged_dir, ignore_errors=True)


def find_market_signals_damage(lake: LakeStore, *, after_recovery: bool = False) -> str | None:
    """Return a concise description if published `gold/market_signals/` is incomplete or damaged."""
    if not after_recovery and lake.gold_market_signals_backup_dir.exists():
        return "_gold_market_signals_backup/ left by an interrupted publish"
    state = lake.load_market_signals_state()
    if state is None:
        if lake.gold_market_signals_dir.exists() and any(lake.gold_market_signals_dir.glob("*.parquet")):
            return "gold/market_signals/ has parquet files without manifest/market_signals_state.json"
        return None
    for table_name in GOLD_MARKET_SIGNAL_TABLE_NAMES:
        if table_name not in state.tables:
            return f"manifest/market_signals_state.json is missing {table_name}"
        if not (lake.gold_market_signals_dir / f"{table_name}.parquet").is_file():
            return f"gold/market_signals/{table_name}.parquet is missing"
    return None


def market_signals_was_built_by_this_code(state: MarketSignalsState) -> bool:
    """Return True when the published Gold market signals state matches the current code hash."""
    return state.code_sha256 == hash_gold_market_signals_code()


def market_signals_needs_rebuild(lake: LakeStore, *, after_recovery: bool = False) -> str | None:
    """Return a rebuild reason string if `gold/market_signals/` is missing, damaged, or stale."""
    damage = find_market_signals_damage(lake, after_recovery=after_recovery)
    if damage is not None:
        return damage
    state = lake.load_market_signals_state()
    if state is None:
        return "gold/market_signals/ has not been built yet"
    if not market_signals_was_built_by_this_code(state):
        return "gold/market_signals code changed"
    changed_silver = list_changed_files(_collect_silver_markets_inputs(lake), state.markets_silver_inputs)
    if changed_silver:
        return f"{len(changed_silver)} silver/markets file(s) changed"
    return None


def verify_market_signals_tables(
    lake: LakeStore,
    *,
    deep: bool = False,
    snapshot: bool = False,
) -> tuple[int, list[str]]:
    """Verify published `gold/market_signals/` files against `manifest/market_signals_state.json`."""
    state = lake.load_market_signals_state()
    if state is None:
        if (
            not snapshot
            and lake.gold_market_signals_dir.exists()
            and any(lake.gold_market_signals_dir.glob("*.parquet"))
        ):
            return 0, ["gold/market_signals/ has parquet files without manifest/market_signals_state.json"]
        return 0, []

    errors: list[str] = []
    checked_count = 0
    for table_name in GOLD_MARKET_SIGNAL_TABLE_NAMES:
        record = state.tables.get(table_name)
        if record is None:
            errors.append(f"gold/market_signals: missing state record for {table_name}")
            continue
        for rel_path, expected_sha in record.files.items():
            target = lake.root_dir / rel_path
            if not target.is_file():
                errors.append(f"gold/market_signals: missing file {rel_path}")
                continue
            checked_count += 1
            if deep and compute_file_sha256(target) != expected_sha:
                errors.append(f"gold/market_signals: sha256 mismatch for {rel_path}")

    if not errors:
        con = open_utc_duckdb()
        try:
            _register_views(con, lake.gold_market_signals_dir)
            report = run_checks(con, build_market_signals_checks())
            for err in report.errors:
                errors.append(f"gold/market_signals check {err.name} failed ({err.failure_count} rows)")
        finally:
            con.close()

    return checked_count, errors
