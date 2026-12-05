"""Publish-time DuckDB validation checks for `data/silver/markets/` tables."""

from __future__ import annotations

from collections.abc import Sequence

import duckdb

from nfl_lake.silver.nfl.checks import CheckOutcome, CheckReport, DataCheck, run_checks


def build_silver_markets_checks() -> tuple[DataCheck, ...]:
    """Return all DuckDB checks gating publication of `silver.market_*` tables."""
    return (
        DataCheck(
            name="markets_event_unique_non_null_key",
            severity="error",
            description="Every market_event row has a unique non-null (source_name, source_event_id).",
            query="""
                SELECT source_name, source_event_id, count(*) AS row_count
                FROM silver_markets.market_event
                GROUP BY 1, 2
                HAVING source_name IS NULL OR source_event_id IS NULL OR count(*) > 1
            """,
        ),
        DataCheck(
            name="markets_quote_unique_non_null_key",
            severity="error",
            description="Every market_quote row has a unique non-null (source_name, source_market_id, selection_key, captured_at_utc).",
            query="""
                SELECT source_name, source_market_id, selection_key, captured_at_utc, count(*) AS row_count
                FROM silver_markets.market_quote
                GROUP BY 1, 2, 3, 4
                HAVING source_name IS NULL
                    OR source_market_id IS NULL
                    OR selection_key IS NULL
                    OR captured_at_utc IS NULL
                    OR count(*) > 1
            """,
        ),
        DataCheck(
            name="markets_orderbook_unique_non_null_key",
            severity="error",
            description="Every market_orderbook row has a unique non-null (source_name, source_market_id, token_side, captured_at_utc).",
            query="""
                SELECT source_name, source_market_id, token_side, captured_at_utc, count(*) AS row_count
                FROM silver_markets.market_orderbook
                GROUP BY 1, 2, 3, 4
                HAVING source_name IS NULL
                    OR source_market_id IS NULL
                    OR token_side IS NULL
                    OR captured_at_utc IS NULL
                    OR count(*) > 1
            """,
        ),
        DataCheck(
            name="markets_settlement_unique_non_null_key",
            severity="error",
            description="Every market_settlement row has a unique non-null (source_name, source_market_id, selection_key).",
            query="""
                SELECT source_name, source_market_id, selection_key, count(*) AS row_count
                FROM silver_markets.market_settlement
                GROUP BY 1, 2, 3
                HAVING source_name IS NULL
                    OR source_market_id IS NULL
                    OR selection_key IS NULL
                    OR count(*) > 1
            """,
        ),
        DataCheck(
            name="markets_quote_valid_probabilities_and_odds",
            severity="error",
            description="Quote probabilities lie in [0, 1], decimal_odds >= 1.0, bid_price <= ask_price, and all floats are finite.",
            query="""
                SELECT source_name, source_market_id, selection_key, captured_at_utc,
                       decimal_odds, implied_probability, vig_free_probability, bid_price, ask_price
                FROM silver_markets.market_quote
                WHERE (decimal_odds IS NOT NULL AND (NOT isfinite(decimal_odds) OR decimal_odds < 1.0 - 1e-9))
                   OR (implied_probability IS NOT NULL AND (NOT isfinite(implied_probability) OR implied_probability < -1e-9 OR implied_probability > 1.0 + 1e-9))
                   OR (vig_free_probability IS NOT NULL AND (NOT isfinite(vig_free_probability) OR vig_free_probability < -1e-9 OR vig_free_probability > 1.0 + 1e-9))
                   OR (bid_price IS NOT NULL AND (NOT isfinite(bid_price) OR bid_price < -1e-9 OR bid_price > 1.0 + 1e-9))
                   OR (ask_price IS NOT NULL AND (NOT isfinite(ask_price) OR ask_price < -1e-9 OR ask_price > 1.0 + 1e-9))
                   OR (bid_price IS NOT NULL AND ask_price IS NOT NULL AND bid_price > ask_price + 1e-9)
                   OR (line_value IS NOT NULL AND NOT isfinite(line_value))
                   OR (volume_usd IS NOT NULL AND (NOT isfinite(volume_usd) OR volume_usd < -1e-9))
            """,
        ),
        DataCheck(
            name="markets_orderbook_valid_bounds",
            severity="error",
            description="Orderbook bid/ask/mid lie in [0, 1], bid_price <= ask_price, and depth values are non-negative finite floats.",
            query="""
                SELECT source_name, source_market_id, token_side, captured_at_utc,
                       bid_price, ask_price, midpoint_probability, total_book_depth_usd
                FROM silver_markets.market_orderbook
                WHERE (bid_price IS NOT NULL AND (NOT isfinite(bid_price) OR bid_price < -1e-9 OR bid_price > 1.0 + 1e-9))
                   OR (ask_price IS NOT NULL AND (NOT isfinite(ask_price) OR ask_price < -1e-9 OR ask_price > 1.0 + 1e-9))
                   OR (midpoint_probability IS NOT NULL AND (NOT isfinite(midpoint_probability) OR midpoint_probability < -1e-9 OR midpoint_probability > 1.0 + 1e-9))
                   OR (bid_price IS NOT NULL AND ask_price IS NOT NULL AND bid_price > ask_price + 1e-9)
                   OR (NOT isfinite(top3_bid_depth_usd) OR top3_bid_depth_usd < -1e-9)
                   OR (NOT isfinite(top3_ask_depth_usd) OR top3_ask_depth_usd < -1e-9)
                   OR (NOT isfinite(total_book_depth_usd) OR total_book_depth_usd < -1e-9)
            """,
        ),
        DataCheck(
            name="markets_pre_kickoff_flag_strict",
            severity="error",
            description="Every row marked is_pre_kickoff = true strictly satisfies captured_at_utc < kickoff_utc.",
            query="""
                SELECT source_name, source_market_id, captured_at_utc, kickoff_utc
                FROM silver_markets.market_quote
                WHERE is_pre_kickoff = true AND (kickoff_utc IS NULL OR captured_at_utc >= kickoff_utc)
                UNION ALL
                SELECT source_name, source_market_id, captured_at_utc, kickoff_utc
                FROM silver_markets.market_orderbook
                WHERE is_pre_kickoff = true AND (kickoff_utc IS NULL OR captured_at_utc >= kickoff_utc)
            """,
        ),
        DataCheck(
            name="markets_bovada_game_match_complete",
            severity="error",
            description="Every Bovada NFL game event resolves to a canonical silver.game game_id.",
            query="""
                SELECT source_event_id, event_title, away_team, home_team, kickoff_utc
                FROM silver_markets.market_event
                WHERE source_name = 'bovada'
                  AND event_scope = 'game'
                  AND game_id IS NULL
            """,
        ),
        DataCheck(
            name="markets_bovada_player_resolution_hard_floor",
            severity="error",
            description="At least 85% of full-game Bovada player prop quotes resolve to a canonical gsis_id.",
            query="""
                WITH stats AS (
                    SELECT
                        count(*) AS total_rows,
                        sum(CASE WHEN gsis_id IS NOT NULL THEN 1 ELSE 0 END) AS matched_rows
                    FROM silver_markets.market_quote
                    WHERE source_name = 'bovada'
                      AND market_type = 'player_prop'
                      AND game_period = 'game'
                      AND game_id IS NOT NULL
                )
                SELECT total_rows, matched_rows,
                       round(matched_rows * 1.0 / nullif(total_rows, 0), 4) AS match_rate
                FROM stats
                WHERE total_rows >= 20 AND matched_rows * 1.0 / total_rows < 0.85
            """,
        ),
        DataCheck(
            name="markets_bovada_unresolved_player_props_warn",
            severity="warn",
            description="Distinct full-game Bovada player prop names that did not resolve to a canonical gsis_id.",
            query="""
                SELECT DISTINCT game_id, team, player_name, prop_stat
                FROM silver_markets.market_quote
                WHERE source_name = 'bovada'
                  AND market_type = 'player_prop'
                  AND game_period = 'game'
                  AND game_id IS NOT NULL
                  AND gsis_id IS NULL
                ORDER BY game_id, team, player_name, prop_stat
            """,
        ),
        DataCheck(
            name="markets_settlement_valid_values",
            severity="error",
            description="Every non-null settlement_value lies in [0, 1] and is finite.",
            query="""
                SELECT source_name, source_market_id, selection_key, settlement_value
                FROM silver_markets.market_settlement
                WHERE settlement_value IS NOT NULL
                  AND (NOT isfinite(settlement_value) OR settlement_value < -1e-9 OR settlement_value > 1.0 + 1e-9)
            """,
        ),
    )


def run_silver_markets_checks(
    connection: duckdb.DuckDBPyConnection,
    checks: Sequence[DataCheck] | None = None,
) -> CheckReport:
    """Run all publish-time checks against registered `silver_markets.*` views."""
    return run_checks(connection, build_silver_markets_checks() if checks is None else checks)


__all__ = [
    "CheckOutcome",
    "CheckReport",
    "DataCheck",
    "build_silver_markets_checks",
    "run_silver_markets_checks",
]
