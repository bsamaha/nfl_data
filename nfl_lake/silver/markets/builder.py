"""Deterministic offline Silver Markets builder (`data/bronze/markets/` -> `data/silver/markets/`)."""

from __future__ import annotations

import json
import logging
import shutil
import uuid
from collections.abc import Mapping
from compression import zstd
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
    MarketsSilverState,
    QualityReport,
    TableChangeRecord,
    compute_file_sha256,
    format_utc_iso,
    hash_silver_markets_code,
    list_changed_files,
    recover_interrupted_markets_silver_publish,
    replace_with_retry,
    utc_now,
)
from nfl_lake.silver.markets.checks import CheckReport, run_silver_markets_checks
from nfl_lake.silver.markets.entities import EntityResolver
from nfl_lake.silver.markets.parsers import (
    parse_bovada_coupon,
    parse_kalshi_markets,
    parse_kalshi_orderbook,
    parse_polymarket_books,
    parse_polymarket_events,
)

logger = logging.getLogger("nfl_lake")

SILVER_MARKET_TABLE_NAMES: tuple[str, ...] = (
    "market_event",
    "market_quote",
    "market_orderbook",
    "market_settlement",
)

_TABLE_KEYS: dict[str, tuple[str, ...]] = {
    "market_event": ("source_name", "source_event_id"),
    "market_quote": ("source_name", "source_market_id", "selection_key", "captured_at_utc"),
    "market_orderbook": ("source_name", "source_market_id", "token_side", "captured_at_utc"),
    "market_settlement": ("source_name", "source_market_id", "selection_key"),
}

_MARKET_EVENT_SCHEMA: dict[str, pl.DataType] = {
    "source_name": pl.String,
    "source_event_id": pl.String,
    "event_scope": pl.String,
    "event_title": pl.String,
    "event_slug": pl.String,
    "game_id": pl.String,
    "season": pl.Int32,
    "week": pl.Int32,
    "away_team": pl.String,
    "home_team": pl.String,
    "kickoff_utc": pl.Datetime("us", "UTC"),
    "first_captured_at_utc": pl.Datetime("us", "UTC"),
    "latest_captured_at_utc": pl.Datetime("us", "UTC"),
    "entity_match_state": pl.String,
}

_MARKET_QUOTE_SCHEMA: dict[str, pl.DataType] = {
    "source_name": pl.String,
    "source_event_id": pl.String,
    "source_market_id": pl.String,
    "selection_key": pl.String,
    "captured_at_utc": pl.Datetime("us", "UTC"),
    "game_id": pl.String,
    "season": pl.Int32,
    "week": pl.Int32,
    "kickoff_utc": pl.Datetime("us", "UTC"),
    "team": pl.String,
    "gsis_id": pl.String,
    "player_name": pl.String,
    "entity_match_state": pl.String,
    "market_type": pl.String,
    "prop_stat": pl.String,
    "game_period": pl.String,
    "is_alternate": pl.Boolean,
    "selection_side": pl.String,
    "line_value": pl.Float64,
    "american_odds": pl.Int32,
    "decimal_odds": pl.Float64,
    "implied_probability": pl.Float64,
    "vig_free_probability": pl.Float64,
    "bid_price": pl.Float64,
    "ask_price": pl.Float64,
    "bid_ask_spread": pl.Float64,
    "volume_usd": pl.Float64,
    "open_interest_contracts": pl.Float64,
    "is_pre_kickoff": pl.Boolean,
}

_MARKET_ORDERBOOK_SCHEMA: dict[str, pl.DataType] = {
    "source_name": pl.String,
    "source_event_id": pl.String,
    "source_market_id": pl.String,
    "token_side": pl.String,
    "captured_at_utc": pl.Datetime("us", "UTC"),
    "game_id": pl.String,
    "season": pl.Int32,
    "week": pl.Int32,
    "kickoff_utc": pl.Datetime("us", "UTC"),
    "bid_price": pl.Float64,
    "ask_price": pl.Float64,
    "midpoint_probability": pl.Float64,
    "bid_ask_spread": pl.Float64,
    "bid_level_count": pl.Int32,
    "ask_level_count": pl.Int32,
    "top3_bid_depth_usd": pl.Float64,
    "top3_ask_depth_usd": pl.Float64,
    "total_book_depth_usd": pl.Float64,
    "is_pre_kickoff": pl.Boolean,
}

_MARKET_SETTLEMENT_SCHEMA: dict[str, pl.DataType] = {
    "source_name": pl.String,
    "source_event_id": pl.String,
    "source_market_id": pl.String,
    "selection_key": pl.String,
    "game_id": pl.String,
    "season": pl.Int32,
    "week": pl.Int32,
    "team": pl.String,
    "gsis_id": pl.String,
    "market_type": pl.String,
    "prop_stat": pl.String,
    "line_value": pl.Float64,
    "settlement_source": pl.String,
    "settlement_value": pl.Float64,
    "graded_stat_value": pl.Float64,
    "settled_at_utc": pl.Datetime("us", "UTC"),
}

_TABLE_SCHEMAS: dict[str, dict[str, pl.DataType]] = {
    "market_event": _MARKET_EVENT_SCHEMA,
    "market_quote": _MARKET_QUOTE_SCHEMA,
    "market_orderbook": _MARKET_ORDERBOOK_SCHEMA,
    "market_settlement": _MARKET_SETTLEMENT_SCHEMA,
}

_SILVER_NFL_INPUT_TABLES: tuple[str, ...] = (
    "game.parquet",
    "player.parquet",
    "player_week_availability.parquet",
    "player_game.parquet",
)


class SilverMarketsBuildFailed(RuntimeError):
    """Raised when `silver build markets` fails publish-time checks or input reads."""


@dataclass(frozen=True)
class SilverMarketsBuildSummary:
    """Result summary returned by `build_silver_markets_tables`."""

    run_id: str
    published: bool
    dry_run: bool
    table_rows: dict[str, int]
    check_report: CheckReport
    table_changes: dict[str, TableChange]
    recovery_note: str | None = None


def _ensure_utc(value: object) -> datetime:
    if isinstance(value, datetime):
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    if isinstance(value, str):
        parsed = datetime.fromisoformat(value)
        return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)
    raise ValueError(f"unsupported timestamp value: {value!r}")


def _collect_bronze_market_inputs(lake: LakeStore) -> dict[str, str]:
    inputs: dict[str, str] = {}
    for subdir_name in ("observations", "blobs", "backfill"):
        root = lake.markets_dir / subdir_name
        if not root.is_dir():
            continue
        for parquet_file in sorted(root.rglob("*.parquet")):
            if parquet_file.is_file():
                inputs[lake.relative_posix_path(parquet_file)] = compute_file_sha256(parquet_file)
    return inputs


def _collect_silver_nfl_inputs(lake: LakeStore) -> dict[str, str]:
    inputs: dict[str, str] = {}
    for filename in _SILVER_NFL_INPUT_TABLES:
        path = lake.silver_nfl_dir / filename
        if path.is_file():
            inputs[lake.relative_posix_path(path)] = compute_file_sha256(path)
    return inputs


def _extract_kalshi_orderbook_ticker(request_url: str, request_key: str) -> str:
    if request_key.startswith("orderbook:"):
        return request_key.removeprefix("orderbook:").strip()
    parts = request_url.split("/markets/", 1)
    if len(parts) == 2:
        return parts[1].split("/orderbook", 1)[0].strip()
    return ""


def _frame_from_rows(
    rows: list[dict[str, Any]], schema: Mapping[str, pl.DataType], sort_cols: tuple[str, ...]
) -> pl.DataFrame:
    if not rows:
        return pl.DataFrame(schema=dict(schema))
    frame = pl.DataFrame(rows, schema=dict(schema))
    return frame.sort(list(sort_cols))


def _grade_bovada_settlements(
    lake: LakeStore,
    quote_rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    game_path = lake.silver_nfl_dir / "game.parquet"
    if not game_path.is_file() or not quote_rows:
        return []

    game_frame = pl.read_parquet(
        game_path,
        columns=["game_id", "season", "week", "away_team", "home_team", "away_score", "home_score", "kickoff_utc"],
    ).filter(pl.col("home_score").is_not_null() & pl.col("away_score").is_not_null())
    if game_frame.height == 0:
        return []
    played_games: dict[str, dict[str, Any]] = {str(r["game_id"]): r for r in game_frame.iter_rows(named=True)}

    player_stats: dict[tuple[str, str], dict[str, Any]] = {}
    pg_path = lake.silver_nfl_dir / "player_game.parquet"
    if pg_path.is_file():
        pg_schema = set(pl.read_parquet_schema(pg_path).keys())
        wanted = [
            col
            for col in (
                "game_id",
                "gsis_id",
                "passing_yards",
                "passing_tds",
                "attempts",
                "completions",
                "passing_interceptions",
                "rushing_yards",
                "carries",
                "rushing_tds",
                "receiving_yards",
                "receptions",
                "receiving_tds",
                "special_teams_tds",
            )
            if col in pg_schema
        ]
        pg_frame = pl.read_parquet(pg_path, columns=wanted).filter(pl.col("game_id").is_in(list(played_games.keys())))
        for row in pg_frame.iter_rows(named=True):
            if row.get("game_id") and row.get("gsis_id"):
                player_stats[(str(row["game_id"]), str(row["gsis_id"]))] = row

    latest_pre_quotes: dict[tuple[str, str, str], dict[str, Any]] = {}
    for q in quote_rows:
        if q["source_name"] != "bovada" or q["game_period"] != "game" or q["game_id"] not in played_games:
            continue
        if q["is_pre_kickoff"] is False:
            continue
        key = (q["source_name"], q["source_market_id"], q["selection_key"])
        prev = latest_pre_quotes.get(key)
        if prev is None or q["captured_at_utc"] > prev["captured_at_utc"]:
            latest_pre_quotes[key] = q

    graded: list[dict[str, Any]] = []
    for q in latest_pre_quotes.values():
        g = played_games[q["game_id"]]
        away_score = float(g["away_score"])
        home_score = float(g["home_score"])
        stat_val: float | None = None
        settle_val: float | None = None
        mtype = q["market_type"]
        side = q["selection_side"]
        line = q["line_value"]

        if mtype == "moneyline" and side in {"home", "away"}:
            diff = (home_score - away_score) if side == "home" else (away_score - home_score)
            stat_val = diff
            settle_val = 1.0 if diff > 0 else (0.5 if diff == 0 else 0.0)
        elif mtype == "spread" and side in {"home", "away"} and line is not None:
            margin = ((home_score - away_score) if side == "home" else (away_score - home_score)) + line
            stat_val = (home_score - away_score) if side == "home" else (away_score - home_score)
            settle_val = 1.0 if margin > 0 else (0.5 if margin == 0 else 0.0)
        elif mtype == "total" and side in {"over", "under"} and line is not None:
            tot = home_score + away_score
            stat_val = tot
            if tot == line:
                settle_val = 0.5
            elif side == "over":
                settle_val = 1.0 if tot > line else 0.0
            else:
                settle_val = 1.0 if tot < line else 0.0
        elif mtype == "team_prop" and q["prop_stat"] == "team_total" and line is not None and q["team"]:
            team_pts = (
                home_score if q["team"] == g["home_team"] else (away_score if q["team"] == g["away_team"] else None)
            )
            if team_pts is not None:
                stat_val = team_pts
                if team_pts == line:
                    settle_val = 0.5
                elif side == "over":
                    settle_val = 1.0 if team_pts > line else 0.0
                elif side == "under":
                    settle_val = 1.0 if team_pts < line else 0.0
        elif mtype == "player_prop" and q["gsis_id"]:
            ps = player_stats.get((q["game_id"], q["gsis_id"]))
            if ps is not None:
                stat_val = _extract_player_stat_for_prop(ps, q["prop_stat"])
                if stat_val is not None and line is not None:
                    if stat_val == line:
                        settle_val = 0.5
                    elif side in {"over", "yes"}:
                        settle_val = 1.0 if stat_val > line else 0.0
                    elif side in {"under", "no"}:
                        settle_val = 1.0 if stat_val < line else 0.0

        if settle_val is not None:
            graded.append(
                {
                    "source_name": q["source_name"],
                    "source_event_id": q["source_event_id"],
                    "source_market_id": q["source_market_id"],
                    "selection_key": q["selection_key"],
                    "game_id": q["game_id"],
                    "season": q["season"],
                    "week": q["week"],
                    "team": q["team"],
                    "gsis_id": q["gsis_id"],
                    "market_type": mtype,
                    "prop_stat": q["prop_stat"],
                    "line_value": line,
                    "settlement_source": "silver_nfl_boxscore",
                    "settlement_value": settle_val,
                    "graded_stat_value": stat_val,
                    "settled_at_utc": g["kickoff_utc"],
                }
            )
    return graded


def _extract_player_stat_for_prop(ps: Mapping[str, Any], prop_stat: str | None) -> float | None:
    if not prop_stat:
        return None
    direct_map = {
        "passing_yards": "passing_yards",
        "passing_tds": "passing_tds",
        "passing_attempts": "attempts",
        "passing_completions": "completions",
        "passing_interceptions": "passing_interceptions",
        "rushing_yards": "rushing_yards",
        "rushing_attempts": "carries",
        "receiving_yards": "receiving_yards",
        "receptions": "receptions",
    }
    if prop_stat in direct_map:
        raw = ps.get(direct_map[prop_stat])
        return float(raw) if raw is not None else 0.0
    if prop_stat in {"anytime_td", "two_plus_tds", "three_plus_tds"}:
        rush_td = float(ps.get("rushing_tds") or 0.0)
        rec_td = float(ps.get("receiving_tds") or 0.0)
        st_td = float(ps.get("special_teams_tds") or 0.0)
        return rush_td + rec_td + st_td
    return None


def _parse_all_bronze_markets(
    lake: LakeStore,
    resolver: EntityResolver,
) -> dict[str, pl.DataFrame]:
    obs_dir = lake.markets_dir / "observations"
    blobs_dir = lake.markets_dir / "blobs"
    has_obs = obs_dir.is_dir() and any(obs_dir.rglob("*.parquet"))
    has_blobs = blobs_dir.is_dir() and any(blobs_dir.rglob("*.parquet"))

    if not (has_obs and has_blobs):
        return {name: pl.DataFrame(schema=dict(schema)) for name, schema in _TABLE_SCHEMAS.items()}

    blob_cache: dict[tuple[str, str], object] = {}
    con = open_utc_duckdb()
    try:
        obs_glob = sql_path(obs_dir / "**" / "*.parquet")
        blobs_glob = sql_path(blobs_dir / "**" / "*.parquet")

        blob_rows = con.execute(
            f"""
            SELECT source_name, payload_sha256, payload_zstd
            FROM read_parquet('{blobs_glob}', hive_partitioning=true, union_by_name=true, hive_types_autocast=false)
            QUALIFY row_number() OVER (PARTITION BY source_name, payload_sha256 ORDER BY first_seen_utc ASC) = 1
            """
        ).fetchall()
        for src, sha, raw_zst in blob_rows:
            if src and sha and raw_zst is not None:
                try:
                    blob_cache[(str(src), str(sha))] = json.loads(zstd.decompress(bytes(raw_zst)))
                except ValueError, OSError:
                    continue

        observations = con.execute(
            f"""
            SELECT source_name, endpoint_name, request_url, request_key, captured_at_utc, payload_sha256
            FROM read_parquet('{obs_glob}', hive_partitioning=true, union_by_name=true, hive_types_autocast=false)
            WHERE http_status = 200 AND not_modified = false AND payload_sha256 IS NOT NULL
            ORDER BY captured_at_utc ASC, source_name ASC, endpoint_name ASC, request_key ASC
            """
        ).fetchall()
    finally:
        con.close()

    events_merged: dict[tuple[str, str], dict[str, Any]] = {}
    quotes_by_key: dict[tuple[str, str, str, datetime], dict[str, Any]] = {}
    orderbooks_by_key: dict[tuple[str, str, str, datetime], dict[str, Any]] = {}
    settlements_by_key: dict[tuple[str, str, str], dict[str, Any]] = {}
    polymarket_token_index: dict[str, dict[str, Any]] = {}
    deferred_polymarket_books: list[tuple[datetime, object]] = []

    def _merge_event(row: dict[str, Any]) -> None:
        key = (row["source_name"], row["source_event_id"])
        existing = events_merged.get(key)
        if existing is None:
            events_merged[key] = row
            return
        existing["first_captured_at_utc"] = min(existing["first_captured_at_utc"], row["first_captured_at_utc"])
        if row["latest_captured_at_utc"] >= existing["latest_captured_at_utc"]:
            first_ts = existing["first_captured_at_utc"]
            existing.update(row)
            existing["first_captured_at_utc"] = first_ts

    for source_name, endpoint_name, request_url, request_key, captured_at_raw, payload_sha in observations:
        payload = blob_cache.get((str(source_name), str(payload_sha)))
        if payload is None:
            continue
        captured_at_utc = _ensure_utc(captured_at_raw)

        if source_name == "bovada" and endpoint_name == "coupon":
            ev_rows, q_rows = parse_bovada_coupon(payload, captured_at_utc=captured_at_utc, resolver=resolver)
            for row in ev_rows:
                _merge_event(row)
            for row in q_rows:
                quotes_by_key[
                    (row["source_name"], row["source_market_id"], row["selection_key"], row["captured_at_utc"])
                ] = row

        elif source_name == "kalshi" and endpoint_name == "markets":
            ev_rows, q_rows, s_rows = parse_kalshi_markets(payload, captured_at_utc=captured_at_utc, resolver=resolver)
            for row in ev_rows:
                _merge_event(row)
            for row in q_rows:
                quotes_by_key[
                    (row["source_name"], row["source_market_id"], row["selection_key"], row["captured_at_utc"])
                ] = row
            for row in s_rows:
                settlements_by_key[(row["source_name"], row["source_market_id"], row["selection_key"])] = row

        elif source_name == "kalshi" and endpoint_name == "orderbook":
            ticker = _extract_kalshi_orderbook_ticker(str(request_url or ""), str(request_key or ""))
            if ticker:
                ob_row = parse_kalshi_orderbook(
                    payload, ticker=ticker, captured_at_utc=captured_at_utc, resolver=resolver
                )
                if ob_row is not None:
                    orderbooks_by_key[
                        (
                            ob_row["source_name"],
                            ob_row["source_market_id"],
                            ob_row["token_side"],
                            ob_row["captured_at_utc"],
                        )
                    ] = ob_row

        elif source_name == "polymarket" and endpoint_name == "events":
            ev_rows, q_rows, s_rows, t_idx = parse_polymarket_events(
                payload, captured_at_utc=captured_at_utc, resolver=resolver
            )
            polymarket_token_index.update(t_idx)
            for row in ev_rows:
                _merge_event(row)
            for row in q_rows:
                quotes_by_key[
                    (row["source_name"], row["source_market_id"], row["selection_key"], row["captured_at_utc"])
                ] = row
            for row in s_rows:
                settlements_by_key[(row["source_name"], row["source_market_id"], row["selection_key"])] = row

        elif source_name == "polymarket" and endpoint_name == "books":
            deferred_polymarket_books.append((captured_at_utc, payload))

    for captured_at_utc, payload in deferred_polymarket_books:
        for ob_row in parse_polymarket_books(
            payload, captured_at_utc=captured_at_utc, token_index=polymarket_token_index
        ):
            orderbooks_by_key[
                (ob_row["source_name"], ob_row["source_market_id"], ob_row["token_side"], ob_row["captured_at_utc"])
            ] = ob_row

    for graded_row in _grade_bovada_settlements(lake, list(quotes_by_key.values())):
        settlements_by_key[(graded_row["source_name"], graded_row["source_market_id"], graded_row["selection_key"])] = (
            graded_row
        )

    return {
        "market_event": _frame_from_rows(
            list(events_merged.values()), _MARKET_EVENT_SCHEMA, _TABLE_KEYS["market_event"]
        ),
        "market_quote": _frame_from_rows(
            list(quotes_by_key.values()), _MARKET_QUOTE_SCHEMA, _TABLE_KEYS["market_quote"]
        ),
        "market_orderbook": _frame_from_rows(
            list(orderbooks_by_key.values()), _MARKET_ORDERBOOK_SCHEMA, _TABLE_KEYS["market_orderbook"]
        ),
        "market_settlement": _frame_from_rows(
            list(settlements_by_key.values()), _MARKET_SETTLEMENT_SCHEMA, _TABLE_KEYS["market_settlement"]
        ),
    }


def _register_silver_markets_views(connection: duckdb.DuckDBPyConnection, folder: Path) -> None:
    connection.execute("CREATE SCHEMA IF NOT EXISTS silver_markets")
    for table_name in SILVER_MARKET_TABLE_NAMES:
        pq = folder / f"{table_name}.parquet"
        connection.execute(
            f"CREATE OR REPLACE VIEW silver_markets.{table_name} AS SELECT * FROM read_parquet('{sql_path(pq)}')"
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


def build_silver_markets_tables(
    lake: LakeStore,
    *,
    dry_run: bool = False,
) -> SilverMarketsBuildSummary:
    """Build, validate, diff, and atomically publish `data/silver/markets/` tables."""
    if lake.read_only:
        raise PermissionError(f"{lake.root_dir} is a read-only snapshot store")

    started_at = utc_now()
    run_id = f"mkt_{started_at:%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:4]}"
    staged_dir = lake.staging_dir / run_id

    with lake.acquire_lock("silver_markets"):
        recovery_note = recover_interrupted_markets_silver_publish(lake)
        bronze_inputs = _collect_bronze_market_inputs(lake)
        silver_nfl_inputs = _collect_silver_nfl_inputs(lake)
        resolver = EntityResolver.from_silver_nfl_dir(lake.silver_nfl_dir)
        frames = _parse_all_bronze_markets(lake, resolver)

        shutil.rmtree(staged_dir, ignore_errors=True)
        staged_dir.mkdir(parents=True, exist_ok=True)
        try:
            table_rows: dict[str, int] = {}
            table_records: dict[str, CoreTableRecord] = {}
            for table_name in SILVER_MARKET_TABLE_NAMES:
                frame = frames[table_name]
                out_path = staged_dir / f"{table_name}.parquet"
                frame.write_parquet(out_path, compression="zstd")
                table_rows[table_name] = frame.height
                rel_path = lake.relative_posix_path(lake.silver_markets_dir / f"{table_name}.parquet")
                table_records[table_name] = CoreTableRecord(
                    rows=frame.height,
                    files={rel_path: compute_file_sha256(out_path)},
                )

            con = open_utc_duckdb()
            try:
                _register_silver_markets_views(con, staged_dir)
                check_report = run_silver_markets_checks(con)
                table_changes: dict[str, TableChange] = {}
                for table_name in SILVER_MARKET_TABLE_NAMES:
                    pub_path = lake.silver_markets_dir / f"{table_name}.parquet"
                    staged_path = staged_dir / f"{table_name}.parquet"
                    table_changes[table_name] = compare_table(
                        con,
                        table_name,
                        _TABLE_KEYS[table_name],
                        [pub_path] if pub_path.is_file() else [],
                        [staged_path],
                    )
            finally:
                con.close()

            if check_report.errors:
                error_names = ", ".join(o.name for o in check_report.errors)
                raise SilverMarketsBuildFailed(f"silver build markets failed hard check(s): {error_names}")

            if dry_run:
                return SilverMarketsBuildSummary(
                    run_id=run_id,
                    published=False,
                    dry_run=True,
                    table_rows=table_rows,
                    check_report=check_report,
                    table_changes=table_changes,
                    recovery_note=recovery_note,
                )

            lake.silver_markets_dir.parent.mkdir(parents=True, exist_ok=True)
            backup_dir = lake.silver_markets_backup_dir
            shutil.rmtree(backup_dir, ignore_errors=True)
            moved_old = False
            if lake.silver_markets_dir.exists():
                replace_with_retry(lake.silver_markets_dir, backup_dir)
                moved_old = True
            try:
                replace_with_retry(staged_dir, lake.silver_markets_dir)
                built_at = format_utc_iso(utc_now())
                state = MarketsSilverState(
                    run_id=run_id,
                    built_at=built_at,
                    bronze_market_inputs=bronze_inputs,
                    silver_nfl_inputs=silver_nfl_inputs,
                    tables=table_records,
                    code_sha256=hash_silver_markets_code(),
                )
                quality = QualityReport(
                    run_id=run_id,
                    checks=_check_outcomes_to_records(check_report),
                    table_profiles={},
                    table_changes=_table_changes_to_records(table_changes),
                )
                lake.save_markets_silver_state(state)
                lake.save_markets_quality_report(quality)
            except BaseException:
                if moved_old and backup_dir.exists() and not lake.silver_markets_dir.exists():
                    with_restore = backup_dir
                    replace_with_retry(with_restore, lake.silver_markets_dir)
                raise
            finally:
                if backup_dir.exists():
                    shutil.rmtree(backup_dir, ignore_errors=True)

            return SilverMarketsBuildSummary(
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


def find_silver_markets_damage(lake: LakeStore, *, after_recovery: bool = False) -> str | None:
    """Return a concise description if published `silver/markets/` is incomplete or damaged."""
    if not after_recovery and lake.silver_markets_backup_dir.exists():
        return "_silver_markets_backup/ left by an interrupted publish"
    state = lake.load_markets_silver_state()
    if state is None:
        if lake.silver_markets_dir.exists() and any(lake.silver_markets_dir.glob("*.parquet")):
            return "silver/markets/ has parquet files without manifest/markets_silver_state.json"
        return None
    for table_name in SILVER_MARKET_TABLE_NAMES:
        if table_name not in state.tables:
            return f"manifest/markets_silver_state.json is missing {table_name}"
        if not (lake.silver_markets_dir / f"{table_name}.parquet").is_file():
            return f"silver/markets/{table_name}.parquet is missing"
    return None


def silver_markets_was_built_by_this_code(state: MarketsSilverState) -> bool:
    """True when `markets_silver_state.json` matches the current `silver/markets` code hash."""
    return state.code_sha256 == hash_silver_markets_code()


def silver_markets_needs_rebuild(lake: LakeStore, *, after_recovery: bool = False) -> str | None:
    """Return a rebuild reason string when Bronze/Silver inputs, code hash, or published files differ from state."""
    damage = find_silver_markets_damage(lake, after_recovery=after_recovery)
    if damage is not None:
        return damage
    state = lake.load_markets_silver_state()
    if state is None:
        return "silver/markets/ has not been built yet" if _collect_bronze_market_inputs(lake) else None
    if not silver_markets_was_built_by_this_code(state):
        return "silver/markets code changed"
    changed_bronze = list_changed_files(_collect_bronze_market_inputs(lake), state.bronze_market_inputs)
    if changed_bronze:
        return f"{len(changed_bronze)} bronze/markets file(s) changed"
    changed_nfl = list_changed_files(_collect_silver_nfl_inputs(lake), state.silver_nfl_inputs)
    if changed_nfl:
        return f"{len(changed_nfl)} silver/nfl file(s) changed"
    return None


def verify_silver_markets_tables(
    lake: LakeStore,
    *,
    deep: bool = False,
    snapshot: bool = False,
) -> tuple[int, list[str]]:
    """Verify published `silver/markets/` files and DuckDB checks against `manifest/markets_silver_state.json`."""
    state = lake.load_markets_silver_state()
    if state is None:
        if not snapshot and lake.silver_markets_dir.exists() and any(lake.silver_markets_dir.glob("*.parquet")):
            return 0, ["silver/markets/ has parquet files without manifest/markets_silver_state.json"]
        return 0, []

    errors: list[str] = []
    checked_count = 0
    for table_name in SILVER_MARKET_TABLE_NAMES:
        record = state.tables.get(table_name)
        if record is None:
            errors.append(f"silver/markets: missing state record for {table_name}")
            continue
        for rel_path, expected_sha in record.files.items():
            target = lake.root_dir / rel_path
            if not target.is_file():
                errors.append(f"silver/markets: missing file {rel_path}")
                continue
            checked_count += 1
            if deep and compute_file_sha256(target) != expected_sha:
                errors.append(f"silver/markets: sha256 mismatch for {rel_path}")

    if not errors:
        con = open_utc_duckdb()
        try:
            _register_silver_markets_views(con, lake.silver_markets_dir)
            report = run_silver_markets_checks(con)
            for err in report.errors:
                errors.append(f"silver/markets check {err.name} failed ({err.failure_count} rows)")
        finally:
            con.close()

    return checked_count, errors
