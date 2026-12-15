"""Silver markets normalization layer (`data/silver/markets/` -> DuckDB `silver.market_*`)."""

from __future__ import annotations

from .builder import (
    SilverMarketsBuildFailed,
    build_silver_markets_tables,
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
    parse_polymarket_events,
    parse_polymarket_ws_batch,
    shin_devig_two_way,
)

__all__ = [
    "EntityResolver",
    "GameMatch",
    "SilverMarketsBuildFailed",
    "american_to_decimal",
    "build_silver_markets_checks",
    "build_silver_markets_tables",
    "decimal_to_implied_probability",
    "extract_player_and_team",
    "normalize_player_name",
    "normalize_team_code",
    "parse_american_odds",
    "parse_bovada_coupon",
    "parse_kalshi_markets",
    "parse_polymarket_events",
    "parse_polymarket_ws_batch",
    "shin_devig_two_way",
    "split_concatenated_teams",
    "verify_silver_markets_tables",
]
