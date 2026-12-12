"""Publish-time DuckDB checks and schema helpers for Silver Markets and Gold Market Signals."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path

import polars as pl

from nfl_lake.platform.layer import resolve_table_parquet_files, resolve_table_parquet_source
from nfl_lake.platform.store import LakeStore, hash_files_sha256
from nfl_lake.silver.nfl.checks import CheckOutcome, CheckReport, DataCheck

_POLARS_DTYPES: dict[str, pl.DataType] = {
    "s": pl.String,
    "i": pl.Int32,
    "f": pl.Float64,
    "b": pl.Boolean,
    "t": pl.Datetime("us", "UTC"),
}


def parse_polars_schema(spec: str) -> dict[str, pl.DataType]:
    """Expand a space-separated `column:code` specification (`s/i/f/b/t`) into an ordered Polars schema."""
    return {name: _POLARS_DTYPES[code] for name, code in (token.split(":") for token in spec.split())}


def ensure_utc(value: object) -> datetime:
    """Coerce a datetime or ISO-8601 string to a timezone-aware UTC datetime."""
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    if isinstance(value, datetime):
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    raise ValueError(f"unsupported timestamp value: {value!r}")


def hash_existing_files(lake: LakeStore, base_dir: Path, filenames: Sequence[str]) -> dict[str, str]:
    """Return `{lake_relative_posix: sha256}` for each existing file in `base_dir`."""
    paths = [path for name in filenames if (path := base_dir / name).is_file()]
    digests = hash_files_sha256(paths, lake_root=lake.root_dir, read_only=lake.read_only)
    return {lake.relative_posix_path(path): digests[path] for path in paths}


def build_unique_key_check(name: str, schema_table: str, key_columns: tuple[str, ...]) -> DataCheck:
    """Return a hard DuckDB check asserting `key_columns` are unique and non-null."""
    cols = ", ".join(key_columns)
    group_by = ", ".join(str(i) for i in range(1, len(key_columns) + 1))
    null_guard = " OR ".join(f"{col} IS NULL" for col in key_columns)
    table = schema_table.split(".", 1)[1]
    return DataCheck(
        name=name,
        severity="error",
        description=f"Every {table} row has a unique non-null ({cols}).",
        query=(
            f"SELECT {cols}, count(*) AS row_count FROM {schema_table} "
            f"GROUP BY {group_by} HAVING {null_guard} OR count(*) > 1"
        ),
    )


def bad_unit_float_sql(column: str, *, tolerance: float = 1e-9) -> str:
    """Return a SQL predicate matching non-null values that are non-finite or outside `[0, 1]`."""
    low = f"-{tolerance:g}" if tolerance else "0.0"
    high = f"1.0 + {tolerance:g}" if tolerance else "1.0"
    return f"({column} IS NOT NULL AND (NOT isfinite({column}) OR {column} < {low} OR {column} > {high}))"


def build_silver_markets_checks() -> tuple[DataCheck, ...]:
    """Return all DuckDB checks gating publication of `silver.market_*` tables."""
    unique_specs = (
        ("event", ("source_name", "source_event_id")),
        ("quote", ("source_name", "source_market_id", "selection_key", "captured_at_utc")),
        ("orderbook", ("source_name", "source_market_id", "token_side", "captured_at_utc")),
        ("settlement", ("source_name", "source_market_id", "selection_key")),
    )
    q_unit = " OR ".join(
        bad_unit_float_sql(c) for c in ("implied_probability", "vig_free_probability", "bid_price", "ask_price")
    )
    ob_unit = " OR ".join(bad_unit_float_sql(c) for c in ("bid_price", "ask_price", "midpoint_probability"))
    ob_depth = " OR ".join(
        f"(NOT isfinite({c}) OR {c} < -1e-9)"
        for c in ("top3_bid_depth_usd", "top3_ask_depth_usd", "total_book_depth_usd")
    )
    return (
        *(
            build_unique_key_check(f"markets_{s}_unique_non_null_key", f"silver_markets.market_{s}", k)
            for s, k in unique_specs
        ),
        DataCheck(
            "markets_quote_valid_probabilities_and_odds",
            "error",
            "Quote probabilities lie in [0, 1], decimal_odds >= 1.0, bid_price <= ask_price, and all floats are finite.",
            "SELECT source_name, source_market_id, selection_key, captured_at_utc, "
            "decimal_odds, implied_probability, vig_free_probability, bid_price, ask_price "
            "FROM silver_markets.market_quote "
            f"WHERE (decimal_odds IS NOT NULL AND (NOT isfinite(decimal_odds) OR decimal_odds < 1.0 - 1e-9)) OR {q_unit} "
            "OR (bid_price IS NOT NULL AND ask_price IS NOT NULL AND bid_price > ask_price + 1e-9) "
            "OR (line_value IS NOT NULL AND NOT isfinite(line_value)) "
            "OR (volume_usd IS NOT NULL AND (NOT isfinite(volume_usd) OR volume_usd < -1e-9))",
        ),
        DataCheck(
            "markets_orderbook_valid_bounds",
            "error",
            "Orderbook bid/ask/mid lie in [0, 1], bid_price <= ask_price, and depth values are non-negative finite floats.",
            "SELECT source_name, source_market_id, token_side, captured_at_utc, "
            "bid_price, ask_price, midpoint_probability, total_book_depth_usd "
            f"FROM silver_markets.market_orderbook WHERE {ob_unit} "
            f"OR (bid_price IS NOT NULL AND ask_price IS NOT NULL AND bid_price > ask_price + 1e-9) OR {ob_depth}",
        ),
        DataCheck(
            "markets_pre_kickoff_flag_strict",
            "error",
            "Every row marked is_pre_kickoff = true strictly precedes kickoff_utc.",
            "SELECT source_name, source_market_id, captured_at_utc, kickoff_utc FROM silver_markets.market_quote "
            "WHERE is_pre_kickoff = true AND (kickoff_utc IS NULL OR captured_at_utc >= kickoff_utc "
            "OR last_seen_at_utc >= kickoff_utc) UNION ALL "
            "SELECT source_name, source_market_id, captured_at_utc, kickoff_utc FROM silver_markets.market_orderbook "
            "WHERE is_pre_kickoff = true AND (kickoff_utc IS NULL OR captured_at_utc >= kickoff_utc)",
        ),
        DataCheck(
            "markets_quote_valid_scd2_intervals",
            "error",
            "Every quote interval has valid UTC-day-local last_seen_at_utc >= captured_at_utc and observation_count >= 1.",
            "SELECT source_name, source_market_id, selection_key, captured_at_utc, last_seen_at_utc, observation_count "
            "FROM silver_markets.market_quote "
            "WHERE last_seen_at_utc IS NULL OR last_seen_at_utc < captured_at_utc "
            "OR strftime(captured_at_utc, '%Y-%m-%d') != strftime(last_seen_at_utc, '%Y-%m-%d') "
            "OR observation_count IS NULL OR observation_count < 1",
        ),
        DataCheck(
            "markets_bovada_game_match_complete",
            "error",
            "Every Bovada NFL game event resolves to a canonical silver.game game_id.",
            "SELECT source_event_id, event_title, away_team, home_team, kickoff_utc FROM silver_markets.market_event "
            "WHERE source_name = 'bovada' AND event_scope = 'game' AND game_id IS NULL",
        ),
        DataCheck(
            "markets_bovada_player_resolution_hard_floor",
            "error",
            "At least 85% of full-game Bovada player prop quotes resolve to a canonical gsis_id.",
            "WITH stats AS (SELECT count(*) AS total_rows, sum(CASE WHEN gsis_id IS NOT NULL THEN 1 ELSE 0 END) AS matched_rows "
            "FROM silver_markets.market_quote WHERE source_name = 'bovada' AND market_type = 'player_prop' "
            "AND game_period = 'game' AND game_id IS NOT NULL) "
            "SELECT total_rows, matched_rows, round(matched_rows * 1.0 / nullif(total_rows, 0), 4) AS match_rate "
            "FROM stats WHERE total_rows >= 20 AND matched_rows * 1.0 / total_rows < 0.85",
        ),
        DataCheck(
            "markets_bovada_unresolved_player_props_warn",
            "warn",
            "Distinct full-game Bovada player prop names that did not resolve to a canonical gsis_id.",
            "SELECT DISTINCT game_id, team, player_name, prop_stat FROM silver_markets.market_quote "
            "WHERE source_name = 'bovada' AND market_type = 'player_prop' AND game_period = 'game' "
            "AND game_id IS NOT NULL AND gsis_id IS NULL ORDER BY game_id, team, player_name, prop_stat",
        ),
        DataCheck(
            "markets_settlement_valid_values",
            "error",
            "Every non-null settlement_value lies in [0, 1] and is finite.",
            "SELECT source_name, source_market_id, selection_key, settlement_value "
            f"FROM silver_markets.market_settlement WHERE {bad_unit_float_sql('settlement_value')}",
        ),
    )


__all__ = [
    "CheckOutcome",
    "CheckReport",
    "DataCheck",
    "bad_unit_float_sql",
    "build_silver_markets_checks",
    "build_unique_key_check",
    "ensure_utc",
    "hash_existing_files",
    "parse_polars_schema",
    "resolve_table_parquet_files",
    "resolve_table_parquet_source",
]
