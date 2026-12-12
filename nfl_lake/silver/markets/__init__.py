"""Silver markets normalization layer (`data/silver/markets/` -> DuckDB `silver.market_*`)."""

from __future__ import annotations

from .builder import (
    SILVER_MARKET_TABLE_NAMES,
    SilverMarketsBuildFailed,
    SilverMarketsBuildSummary,
    build_silver_markets_tables,
    find_silver_markets_damage,
    list_changed_silver_markets_inputs,
    silver_markets_needs_rebuild,
    silver_markets_was_built_by_this_code,
    verify_silver_markets_tables,
)
from .checks import build_silver_markets_checks
from .entities import (
    EntityResolver,
    GameMatch,
    extract_player_and_team,
    normalize_player_name,
    normalize_team_code,
    split_concatenated_teams,
)
from .parsers import (
    american_to_decimal,
    decimal_to_implied_probability,
    parse_american_odds,
    parse_bovada_coupon,
    parse_kalshi_markets,
    parse_kalshi_orderbook,
    parse_polymarket_books,
    parse_polymarket_events,
    parse_polymarket_ws_batch,
    shin_devig_two_way,
)

__all__ = [
    "SILVER_MARKET_TABLE_NAMES",
    "EntityResolver",
    "GameMatch",
    "SilverMarketsBuildFailed",
    "SilverMarketsBuildSummary",
    "american_to_decimal",
    "build_silver_markets_checks",
    "build_silver_markets_tables",
    "decimal_to_implied_probability",
    "extract_player_and_team",
    "find_silver_markets_damage",
    "list_changed_silver_markets_inputs",
    "normalize_player_name",
    "normalize_team_code",
    "parse_american_odds",
    "parse_bovada_coupon",
    "parse_kalshi_markets",
    "parse_kalshi_orderbook",
    "parse_polymarket_books",
    "parse_polymarket_events",
    "parse_polymarket_ws_batch",
    "shin_devig_two_way",
    "silver_markets_needs_rebuild",
    "silver_markets_was_built_by_this_code",
    "split_concatenated_teams",
    "verify_silver_markets_tables",
]
