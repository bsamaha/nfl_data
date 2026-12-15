"""Gold pre-kickoff market signals layer (`data/gold/market_signals/`)."""

from nfl_lake.gold.market_signals.builder import (
    MARKET_SIGNALS_LAYER_SPEC,
    MarketSignalsBuildFailed,
    build_market_signals_tables,
    verify_market_signals_tables,
)

__all__ = [
    "MARKET_SIGNALS_LAYER_SPEC",
    "MarketSignalsBuildFailed",
    "build_market_signals_tables",
    "verify_market_signals_tables",
]
