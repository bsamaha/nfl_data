"""Gold pre-kickoff market signals layer (`data/gold/market_signals/`)."""

from nfl_lake.gold.market_signals.builder import (
    GOLD_MARKET_SIGNAL_TABLE_NAMES,
    MarketSignalsBuildFailed,
    MarketSignalsBuildSummary,
    build_market_signals_tables,
    find_market_signals_damage,
    list_changed_market_signals_inputs,
    market_signals_needs_rebuild,
    market_signals_was_built_by_this_code,
    verify_market_signals_tables,
)

__all__ = [
    "GOLD_MARKET_SIGNAL_TABLE_NAMES",
    "MarketSignalsBuildFailed",
    "MarketSignalsBuildSummary",
    "build_market_signals_tables",
    "find_market_signals_damage",
    "list_changed_market_signals_inputs",
    "market_signals_needs_rebuild",
    "market_signals_was_built_by_this_code",
    "verify_market_signals_tables",
]
