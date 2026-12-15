"""Gold pre-kickoff market signals layer (`data/gold/market_signals/`)."""

from nfl_lake.gold.market_signals.builder import (
    DEFAULT_CONSENSUS_SOURCE_POLICIES,
    MARKET_SIGNALS_LAYER_SPEC,
    ConsensusSourcePolicy,
    MarketSignalsBuildFailed,
    build_market_signals_tables,
    hash_source_policy,
    verify_market_signals_tables,
)

__all__ = [
    "DEFAULT_CONSENSUS_SOURCE_POLICIES",
    "MARKET_SIGNALS_LAYER_SPEC",
    "ConsensusSourcePolicy",
    "MarketSignalsBuildFailed",
    "build_market_signals_tables",
    "hash_source_policy",
    "verify_market_signals_tables",
]
