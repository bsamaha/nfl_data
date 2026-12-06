"""Deterministic offline Silver DFS builder (`data/bronze/stat_api/` -> `data/silver/dfs/`)."""

from __future__ import annotations

import json
import re
import shutil
import tempfile
import uuid
from collections import defaultdict
from collections.abc import Sequence
from compression import zstd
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
    QualityReport,
    TableChangeRecord,
    compute_file_sha256,
    format_utc_iso,
    replace_with_retry,
    utc_now,
)
from nfl_lake.silver.dfs.checks import read_good_parquets_sql, run_silver_dfs_checks
from nfl_lake.silver.dfs.lineups import count_lineup_csv_entries
from nfl_lake.silver.dfs.rake_analysis import RAKE_SUMMARY_SCHEMA, compute_2026_fill_and_rake_summary
from nfl_lake.silver.dfs.state import (
    SILVER_DFS_LOCK_RESOURCE,
    SILVER_DFS_TABLE_KEYS,
    SILVER_DFS_TABLE_NAMES,
    DfsSilverBuildFailed,
    DfsSilverBuildSummary,
    DfsSilverState,
    bronze_stat_api_dir,
    collect_bronze_stat_api_inputs,
    collect_silver_nfl_inputs,
    hash_silver_dfs_code,
    load_dfs_silver_state,
    recover_interrupted_silver_dfs_publish,
    save_dfs_quality_report,
    save_dfs_silver_state,
    silver_dfs_backup_dir,
    silver_dfs_dir,
)
from nfl_lake.silver.markets.entities import normalize_player_name, normalize_team_code

_CONTEST_FILE_ID_RE = re.compile(r"contest_(\d+)\.csv\.zst$")

_SCHEMAS: dict[str, dict[str, pl.DataType]] = {
    "dfs_slate": {
        "slate_id": pl.String,
        "draft_group_id": pl.String,
        "format": pl.String,
        "slate_name": pl.String,
        "slate_date": pl.String,
        "start_time_utc": pl.Datetime("us", "UTC"),
        "season": pl.Int32,
        "week": pl.Int32,
        "game_ids": pl.List(pl.String),
        "game_count": pl.Int32,
        "is_main": pl.Boolean,
    },
    "dfs_salary": {
        "slate_id": pl.String,
        "slate_player_id": pl.String,
        "operator_player_export_id": pl.String,
        "operator_player_id": pl.String,
        "stat_api_player_id": pl.Int64,
        "gsis_id": pl.String,
        "player_name": pl.String,
        "position": pl.String,
        "eligible_positions": pl.String,
        "team": pl.String,
        "opponent": pl.String,
        "game_id": pl.String,
        "salary": pl.Int32,
        "captain_salary": pl.Int32,
        "avg_points": pl.Float64,
        "injury_indicator": pl.String,
        "injury_details": pl.String,
    },
    "dfs_realized_points": {
        "slate_id": pl.String,
        "slate_player_id": pl.String,
        "stat_api_player_id": pl.Int64,
        "gsis_id": pl.String,
        "realized_draftkings_points": pl.Float64,
        "slate_date": pl.String,
    },
    "dfs_contest": {
        "contest_id": pl.String,
        "operator_contest_id": pl.String,
        "slate_id": pl.String,
        "season": pl.Int32,
        "contest_name": pl.String,
        "format": pl.String,
        "room_label": pl.String,
        "entry_fee_usd": pl.Float64,
        "prize_pool_usd": pl.Float64,
        "entry_count": pl.Int32,
        "max_entries": pl.Int32,
        "max_entries_per_user": pl.Int32,
        "paid_places": pl.Int32,
        "first_prize_usd": pl.Float64,
        "is_guaranteed": pl.Boolean,
        "is_qualifier": pl.Boolean,
        "filled_flag": pl.Boolean,
        "effective_rake": pl.Float64,
        "posted_rake": pl.Float64,
        "start_time_utc": pl.Datetime("us", "UTC"),
        "contest_state": pl.String,
        "status": pl.String,
        "has_lineups": pl.Boolean,
        "complete_file": pl.Boolean,
        "file_sampled": pl.Boolean,
        "lineup_file_relative_path": pl.String,
        "lineup_entry_count": pl.Int32,
    },
    "dfs_contest_payout": {
        "contest_id": pl.String,
        "slate_id": pl.String,
        "season": pl.Int32,
        "min_position": pl.Int32,
        "max_position": pl.Int32,
        "payout_usd": pl.Float64,
        "payout_kind": pl.String,
        "quantity": pl.Int32,
        "description": pl.String,
    },
    "dfs_actual_ownership": {
        "contest_id": pl.String,
        "slate_id": pl.String,
        "season": pl.Int32,
        "slate_player_id": pl.String,
        "operator_player_id": pl.String,
        "gsis_id": pl.String,
        "player_name": pl.String,
        "team": pl.String,
        "position": pl.String,
        "slot": pl.String,
        "salary": pl.Int32,
        "lineups": pl.Int32,
        "lineups_used": pl.Int32,
        "entry_count": pl.Int32,
        "actual_ownership": pl.Float64,
        "total_ownership": pl.Float64,
    },
    "dfs_vendor_projection": {
        "slate_id": pl.String,
        "slate_player_id": pl.String,
        "operator_player_export_id": pl.String,
        "stat_api_player_id": pl.Int64,
        "gsis_id": pl.String,
        "player_name": pl.String,
        "position": pl.String,
        "team": pl.String,
        "game_id": pl.String,
        "slate_game_id": pl.Int64,
        "salary": pl.Int32,
        "slate_start_time_utc": pl.Datetime("us", "UTC"),
        "kickoff_utc": pl.Datetime("us", "UTC"),
        "final_pre_kickoff_projection": pl.Float64,
        "final_pre_kickoff_floor": pl.Float64,
        "final_pre_kickoff_ceiling": pl.Float64,
        "final_pre_kickoff_projected_ownership": pl.Float64,
        "at_slate_lock_projection": pl.Float64,
        "at_slate_lock_floor": pl.Float64,
        "at_slate_lock_ceiling": pl.Float64,
        "at_slate_lock_projected_ownership": pl.Float64,
        "at_slate_lock_source_timestamp_utc": pl.Datetime("us", "UTC"),
        "last_update_time_utc": pl.Datetime("us", "UTC"),
        "has_update_history": pl.Boolean,
        "at_slate_lock_fallback_used": pl.Boolean,
        "std_dev": pl.Float64,
        "baseline_fantasy_pts": pl.Float64,
        "quantile_p05": pl.Float64,
        "quantile_p10": pl.Float64,
        "quantile_p15": pl.Float64,
        "quantile_p25": pl.Float64,
        "quantile_p50": pl.Float64,
        "quantile_p75": pl.Float64,
        "quantile_p85": pl.Float64,
        "quantile_p90": pl.Float64,
        "quantile_p95": pl.Float64,
    },
    "dfs_contest_projected_ownership_recomputed": {
        "slate_id": pl.String,
        "group_or_contest_key": pl.String,
        "stat_api_player_id": pl.Int64,
        "gsis_id": pl.String,
        "player_name": pl.String,
        "position": pl.String,
        "team": pl.String,
        "as_of_utc": pl.Datetime("us", "UTC"),
        "model_name": pl.String,
        "computed_after_slate": pl.Boolean,
        "projected_ownership": pl.Float64,
        "captain_ownership": pl.Float64,
        "flex_ownership": pl.Float64,
    },
    "dfs_pregame_roster": {
        "slate_id": pl.String,
        "game_id": pl.String,
        "season": pl.Int32,
        "week": pl.Int32,
        "stat_api_player_id": pl.Int64,
        "gsis_id": pl.String,
        "team": pl.String,
        "active_status": pl.String,
        "injury_status": pl.String,
        "is_starter": pl.Boolean,
        "depth_position": pl.String,
        "depth_order": pl.Int32,
        "kickoff_utc": pl.Datetime("us", "UTC"),
        "slate_start_time_utc": pl.Datetime("us", "UTC"),
        "known_at_main_lock": pl.Boolean,
    },
    "dfs_props_consensus": {
        "prop_id": pl.Int64,
        "season": pl.Int32,
        "game_id": pl.String,
        "stat_api_game_id": pl.Int64,
        "stat_api_player_id": pl.Int64,
        "gsis_id": pl.String,
        "operator_id": pl.Int64,
        "category": pl.String,
        "market_key": pl.String,
        "outcome_type": pl.String,
        "line_value": pl.Float64,
        "over_odds": pl.Int32,
        "under_odds": pl.Int32,
        "yes_odds": pl.Int32,
        "book_count": pl.Int32,
        "is_opening": pl.Boolean,
        "line_kind": pl.String,
        "captured_at_utc": pl.Datetime("us", "UTC"),
    },
    "dfs_game_line": {
        "line_id": pl.Int64,
        "season": pl.Int32,
        "game_id": pl.String,
        "source": pl.String,
        "operator_id": pl.Int64,
        "is_opening": pl.Boolean,
        "line_kind": pl.String,
        "spread": pl.Float64,
        "total_line": pl.Float64,
        "moneyline_home": pl.Int32,
        "moneyline_away": pl.Int32,
        "implied_home_score": pl.Float64,
        "implied_away_score": pl.Float64,
        "captured_at_utc": pl.Datetime("us", "UTC"),
    },
    "dfs_weather": {
        "weather_id": pl.Int64,
        "season": pl.Int32,
        "game_id": pl.String,
        "minutes_from_start": pl.Int32,
        "reading_kind": pl.String,
        "temperature": pl.Int32,
        "wind_speed": pl.Float64,
        "wind_gust": pl.Float64,
        "precipitation": pl.Float64,
        "precipitation_probability": pl.Float64,
        "is_dome": pl.Boolean,
        "roof_status": pl.String,
        "weather_condition": pl.String,
        "recorded_at_utc": pl.Datetime("us", "UTC"),
    },
    "dfs_contest_rake_summary_2026": RAKE_SUMMARY_SCHEMA,
}


def _empty_frame(table_name: str) -> pl.DataFrame:
    return pl.DataFrame(schema=_SCHEMAS[table_name])


def _frame_from_rows(table_name: str, rows: list[dict[str, Any]]) -> pl.DataFrame:
    if not rows:
        return _empty_frame(table_name)
    return pl.DataFrame(rows, schema=_SCHEMAS[table_name]).sort(list(SILVER_DFS_TABLE_KEYS[table_name]))


def _parse_utc(value: object) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    text = str(value).strip()
    if not text:
        return None
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)


def _to_float(value: object) -> float | None:
    if value is None or value == "":
        return None
    return float(value)


def _to_int(value: object) -> int | None:
    if value is None or value == "":
        return None
    return int(value)


def _season_from_date_str(date_str: str | None) -> int | None:
    if not date_str or len(date_str) < 7:
        return None
    try:
        year = int(date_str[:4])
        month = int(date_str[5:7])
    except ValueError:
        return None
    return year - 1 if month <= 2 else year


def _query_rows(
    connection: duckdb.DuckDBPyConnection,
    paths: Sequence[Path],
    select_cols: str,
    *,
    where_sql: str = "",
) -> list[tuple[Any, ...]]:
    read_sql = read_good_parquets_sql(connection, paths)
    if read_sql is None:
        return []
    where_clause = f" WHERE {where_sql}" if where_sql else ""
    return connection.execute(f"SELECT {select_cols} FROM {read_sql}{where_clause}").fetchall()


def _build_player_resolver(
    connection: duckdb.DuckDBPyConnection,
    stat_dir: Path,
    silver_nfl_dir: Path,
) -> tuple[dict[int, str], dict[int, str], dict[str, str], dict[tuple[str, str], str], dict[str, str]]:
    team_by_id: dict[int, str] = {}
    for tid, abbr in _query_rows(connection, [stat_dir / "nfl" / "teams.parquet"], "id, abbreviation"):
        if tid is not None and (code := normalize_team_code(abbr)):
            team_by_id[int(tid)] = code

    gsis_by_pid: dict[int, str] = {}
    name_team_gsis: dict[tuple[str, str], str] = {}
    unique_candidates: dict[str, set[str]] = defaultdict(set)

    for pid, gsis, full_name, tid in _query_rows(
        connection, [stat_dir / "nfl" / "players.parquet"], "id, gsis_id, full_name, team_id"
    ):
        if pid is not None and gsis:
            gsis_str = str(gsis).strip()
            gsis_by_pid[int(pid)] = gsis_str
            norm = normalize_player_name(full_name)
            if norm:
                unique_candidates[norm].add(gsis_str)
                team_code = team_by_id.get(int(tid)) if tid is not None else None
                if team_code:
                    name_team_gsis[(norm, team_code)] = gsis_str

    pid_by_ext: dict[str, int] = {}
    for ext_id, pid in _query_rows(
        connection,
        [stat_dir / "nfl" / "operator_player_lookups_dk.parquet"],
        "operator_player_id, player_id",
    ):
        if ext_id is not None and pid is not None:
            pid_by_ext[str(ext_id)] = int(pid)

    silver_player_path = silver_nfl_dir / "player.parquet"
    if silver_player_path.is_file():
        sp_cols = {
            str(row[0])
            for row in connection.execute(
                f"DESCRIBE SELECT * FROM read_parquet('{sql_path(silver_player_path)}')"
            ).fetchall()
        }
        wanted = [
            col
            for col in (
                "gsis_id",
                "full_name",
                "display_name",
                "football_name",
                "first_name",
                "last_name",
                "latest_team",
            )
            if col in sp_cols
        ]
        if "gsis_id" in wanted:
            for row in _query_rows(connection, [silver_player_path], ", ".join(wanted)):
                row_map = dict(zip(wanted, row, strict=True))
                gsis = row_map.get("gsis_id")
                if not gsis:
                    continue
                gsis_str = str(gsis).strip()
                team_code = normalize_team_code(row_map.get("latest_team"))
                raw_names = [str(row_map[c]) for c in ("full_name", "display_name") if row_map.get(c)]
                if last := row_map.get("last_name"):
                    raw_names.extend(f"{row_map[c]} {last}" for c in ("first_name", "football_name") if row_map.get(c))
                for raw_name in raw_names:
                    norm = normalize_player_name(raw_name)
                    if norm:
                        unique_candidates[norm].add(gsis_str)
                        if team_code and (norm, team_code) not in name_team_gsis:
                            name_team_gsis[(norm, team_code)] = gsis_str

    gsis_by_ext = {ext_id: gsis_by_pid[pid] for ext_id, pid in pid_by_ext.items() if pid in gsis_by_pid}
    unique_name_gsis = {name: next(iter(ids)) for name, ids in unique_candidates.items() if len(ids) == 1}
    return team_by_id, gsis_by_pid, gsis_by_ext, name_team_gsis, unique_name_gsis


def _resolve_gsis(
    *,
    position: str | None,
    stat_api_player_id: int | None,
    operator_player_id: str | None,
    player_name: str | None,
    team: str | None,
    gsis_by_pid: dict[int, str],
    gsis_by_ext: dict[str, str],
    name_team_gsis: dict[tuple[str, str], str],
    unique_name_gsis: dict[str, str],
) -> str | None:
    if position == "DST":
        return None
    if stat_api_player_id is not None and (hit := gsis_by_pid.get(stat_api_player_id)):
        return hit
    if operator_player_id is not None and (hit := gsis_by_ext.get(operator_player_id)):
        return hit
    norm = normalize_player_name(player_name)
    if norm and team and (hit := name_team_gsis.get((norm, team))):
        return hit
    if norm and (hit := unique_name_gsis.get(norm)):
        return hit
    return None


def _build_game_lookup(
    connection: duckdb.DuckDBPyConnection,
    stat_dir: Path,
    silver_nfl_dir: Path,
) -> dict[int, tuple[str, int, int, str, str, datetime | None]]:
    silver_by_pair: dict[tuple[int, frozenset[str]], list[tuple[str, int, str, str, datetime | None]]] = defaultdict(
        list
    )
    silver_game_path = silver_nfl_dir / "game.parquet"
    if silver_game_path.is_file():
        for gid, season, week, away, home, kickoff in _query_rows(
            connection,
            [silver_game_path],
            "game_id, season, week, away_team, home_team, kickoff_utc",
        ):
            c_away = normalize_team_code(away)
            c_home = normalize_team_code(home)
            if gid and season is not None and week is not None and c_away and c_home:
                silver_by_pair[(int(season), frozenset({c_away, c_home}))].append(
                    (str(gid), int(week), c_away, c_home, _parse_utc(kickoff))
                )

    game_map: dict[int, tuple[str, int, int, str, str, datetime | None]] = {}
    nfl_games_paths = sorted((stat_dir / "nfl" / "games").glob("*.parquet"))
    for stat_gid, season_id, week, away_raw, home_raw, game_time in _query_rows(
        connection,
        nfl_games_paths,
        "id, season_id, week, away_team, home_team, game_time",
    ):
        if stat_gid is None or season_id is None:
            continue
        season_int = int(season_id)
        week_int = int(week) if week is not None else 0
        c_away = normalize_team_code(away_raw) or str(away_raw or "")
        c_home = normalize_team_code(home_raw) or str(home_raw or "")
        kick_ts = _parse_utc(game_time)

        candidates = silver_by_pair.get((season_int, frozenset({c_away, c_home})), [])
        matched: tuple[str, int, str, str, datetime | None] | None = None
        if candidates and kick_ts is not None:
            close = [
                (abs((cand[4] - kick_ts).total_seconds()), cand)
                for cand in candidates
                if cand[4] is not None and abs((cand[4] - kick_ts).total_seconds()) <= 48 * 3600
            ]
            if close:
                matched = min(close, key=lambda item: item[0])[1]
        if matched is None and candidates:
            same_week = [cand for cand in candidates if cand[1] == week_int]
            if same_week:
                matched = same_week[0]
        if matched is not None:
            gid, s_week, s_away, s_home, s_kick = matched
            game_map[int(stat_gid)] = (gid, season_int, s_week, s_away, s_home, s_kick or kick_ts)
        else:
            fallback_gid = f"{season_int}_{week_int:02d}_{c_away}_{c_home}"
            game_map[int(stat_gid)] = (fallback_gid, season_int, week_int, c_away, c_home, kick_ts)
    return game_map


def _classify_room_label(
    name: str, max_entries: int | None, max_entries_per_user: int | None, is_qualifier: bool
) -> str:
    lower = name.lower()
    if "double up" in lower or "50/50" in lower:
        return "cash"
    if "head to head" in lower or max_entries == 2:
        return "head_to_head"
    if "satellite" in lower or "qualifier" in lower or is_qualifier:
        return "satellite"
    if max_entries_per_user is None:
        return "other"
    if max_entries_per_user == 1:
        return "single_entry"
    if max_entries_per_user <= 3:
        return "three_max"
    if max_entries_per_user <= 20:
        return "four_to_twenty_max"
    return "multi_over_20"


def _compute_at_slate_lock(
    player_payload: dict[str, Any],
    lock_ts: datetime | None,
) -> tuple[dict[str, float | None], datetime | None, bool, bool]:
    final_vals = {
        "projection": _to_float(player_payload.get("fantasy_pts")),
        "floor": _to_float(player_payload.get("floor")),
        "ceiling": _to_float(player_payload.get("ceiling")),
        "projected_ownership": _to_float(player_payload.get("projected_ownership")),
    }
    raw_hist = player_payload.get("update_history") or []
    parsed_hist: list[tuple[datetime, dict[str, Any]]] = []
    for entry in raw_hist:
        if isinstance(entry, dict) and (entry_ts := _parse_utc(entry.get("timestamp"))) is not None:
            parsed_hist.append((entry_ts, entry))
    parsed_hist.sort(key=lambda item: item[0])
    has_history = bool(parsed_hist)
    last_update_ts = _parse_utc(player_payload.get("last_update_time"))

    if lock_ts is not None and last_update_ts is not None and last_update_ts <= lock_ts:
        return final_vals, last_update_ts, has_history, False

    if parsed_hist and lock_ts is not None:
        before = [item for item in parsed_hist if item[0] <= lock_ts]
        if before:
            chosen_ts, chosen_entry = before[-1]
            values = chosen_entry.get("current_value") or {}
            rebuilt = {
                "projection": _to_float(values.get("projection")),
                "floor": _to_float(values.get("floor")),
                "ceiling": _to_float(values.get("ceiling")),
                "projected_ownership": _to_float(values.get("projected_ownership")),
            }
            if rebuilt["projected_ownership"] is None:
                for _, earlier in reversed(before):
                    prev_own = _to_float((earlier.get("current_value") or {}).get("projected_ownership"))
                    if prev_own is not None:
                        rebuilt["projected_ownership"] = prev_own
                        break
            return rebuilt, chosen_ts, True, False

        first_entry = parsed_hist[0][1]
        prev_values = first_entry.get("previous_value") or {}
        rebuilt = {
            "projection": _to_float(prev_values.get("projection")),
            "floor": _to_float(prev_values.get("floor")),
            "ceiling": _to_float(prev_values.get("ceiling")),
            "projected_ownership": _to_float(prev_values.get("projected_ownership")),
        }
        return rebuilt, lock_ts, True, True

    empty_vals: dict[str, float | None] = {
        "projection": None,
        "floor": None,
        "ceiling": None,
        "projected_ownership": None,
    }
    return empty_vals, None, has_history, False


def _build_all_tables(lake: LakeStore) -> dict[str, pl.DataFrame]:
    stat_dir = bronze_stat_api_dir(lake)
    if not stat_dir.is_dir():
        return {name: _empty_frame(name) for name in SILVER_DFS_TABLE_NAMES}

    con = open_utc_duckdb()
    try:
        team_by_id, gsis_by_pid, gsis_by_ext, name_team_gsis, unique_name_gsis = _build_player_resolver(
            con, stat_dir, lake.silver_nfl_dir
        )
        game_map = _build_game_lookup(con, stat_dir, lake.silver_nfl_dir)

        slate_games_by_slate: dict[str, list[tuple[int, int]]] = defaultdict(list)
        sg_by_id: dict[int, tuple[str, int]] = {}
        for sg_id, slate_id, stat_gid in _query_rows(
            con,
            sorted((stat_dir / "dfs" / "slate_games_dk").glob("*.parquet")),
            "id, slate_id, game_id",
        ):
            if slate_id is None or stat_gid is None:
                continue
            sid = str(slate_id)
            gid_int = int(stat_gid)
            slate_games_by_slate[sid].append((int(sg_id) if sg_id is not None else gid_int, gid_int))
            if sg_id is not None:
                sg_by_id[int(sg_id)] = (sid, gid_int)

        slate_rows: list[dict[str, Any]] = []
        slate_meta: dict[str, tuple[str, datetime | None, int | None, int | None]] = {}
        for sid_raw, ext_id, gtype, name, date_str, start_str, is_main in _query_rows(
            con,
            [stat_dir / "dfs" / "slates_dk.parquet"],
            "id, external_id, game_type, name, date, start_time, main",
        ):
            sid = str(sid_raw)
            fmt = str(gtype or "classic").strip().lower()
            start_ts = _parse_utc(start_str)
            mapped_games = [
                game_map[stat_gid] for _, stat_gid in slate_games_by_slate.get(sid, ()) if stat_gid in game_map
            ]
            game_ids = sorted({g[0] for g in mapped_games})
            seasons = sorted({g[1] for g in mapped_games})
            weeks = sorted({g[2] for g in mapped_games if g[2] > 0})
            season_val = seasons[0] if seasons else _season_from_date_str(str(date_str) if date_str else None)
            week_val = weeks[0] if weeks else None
            slate_meta[sid] = (fmt, start_ts, season_val, week_val)
            slate_rows.append(
                {
                    "slate_id": sid,
                    "draft_group_id": str(ext_id) if ext_id is not None else None,
                    "format": fmt,
                    "slate_name": str(name or ""),
                    "slate_date": str(date_str) if date_str is not None else None,
                    "start_time_utc": start_ts,
                    "season": season_val,
                    "week": week_val,
                    "game_ids": game_ids,
                    "game_count": len(game_ids),
                    "is_main": bool(is_main) if is_main is not None else False,
                }
            )

        sp_rows_raw = _query_rows(
            con,
            sorted((stat_dir / "dfs" / "slate_players_dk").glob("*.parquet")),
            "id, slate_id, slate_game_id, player_id, team_id, export_id, external_id, display_name, "
            "position, eligible_positions, salary, avg_points, injury_status, injury_details",
        )
        captain_salary_map: dict[tuple[str, int], int] = {}
        sp_gsis_by_key: dict[tuple[str, str], str] = {}
        sp_export_by_key: dict[tuple[str, str], str] = {}
        for (
            sp_id,
            slate_id,
            _sg_id,
            pid,
            _tid,
            export_id,
            _ext_id,
            _disp,
            pos,
            _elig,
            sal,
            _avg,
            _inj,
            _inj_det,
        ) in sp_rows_raw:
            sid = str(slate_id)
            sp_key = (sid, str(sp_id))
            if export_id is not None:
                sp_export_by_key[sp_key] = str(export_id)
            if pos == "CPT" and pid is not None and sal is not None:
                captain_salary_map[(sid, int(pid))] = int(sal)

        salary_rows: list[dict[str, Any]] = []
        for (
            sp_id,
            slate_id,
            sg_id,
            pid,
            tid,
            export_id,
            ext_id,
            disp_name,
            pos,
            elig_pos,
            sal,
            avg_pts,
            inj_status,
            inj_details,
        ) in sp_rows_raw:
            sid = str(slate_id)
            pid_int = int(pid) if pid is not None else None
            ext_str = str(ext_id) if ext_id is not None else None
            team_code = team_by_id.get(int(tid)) if tid is not None else None
            pos_str = str(pos) if pos is not None else None
            gsis = _resolve_gsis(
                position=pos_str,
                stat_api_player_id=pid_int,
                operator_player_id=ext_str,
                player_name=str(disp_name) if disp_name is not None else None,
                team=team_code,
                gsis_by_pid=gsis_by_pid,
                gsis_by_ext=gsis_by_ext,
                name_team_gsis=name_team_gsis,
                unique_name_gsis=unique_name_gsis,
            )
            if gsis is not None:
                sp_gsis_by_key[(sid, str(sp_id))] = gsis

            canonical_game_id: str | None = None
            opponent_code: str | None = None
            if (
                sg_id is not None
                and (sg_entry := sg_by_id.get(int(sg_id))) is not None
                and (g_info := game_map.get(sg_entry[1])) is not None
            ):
                canonical_game_id, _, _, away_code, home_code, _ = g_info
                if team_code == away_code:
                    opponent_code = home_code
                elif team_code == home_code:
                    opponent_code = away_code

            fmt = slate_meta.get(sid, ("classic", None, None, None))[0]
            cap_sal = captain_salary_map.get((sid, pid_int)) if fmt == "showdown" and pid_int is not None else None
            salary_rows.append(
                {
                    "slate_id": sid,
                    "slate_player_id": str(sp_id),
                    "operator_player_export_id": str(export_id) if export_id is not None else None,
                    "operator_player_id": ext_str,
                    "stat_api_player_id": pid_int,
                    "gsis_id": gsis,
                    "player_name": str(disp_name) if disp_name is not None else None,
                    "position": pos_str,
                    "eligible_positions": str(elig_pos) if elig_pos is not None else None,
                    "team": team_code,
                    "opponent": opponent_code,
                    "game_id": canonical_game_id,
                    "salary": int(sal) if sal is not None else None,
                    "captain_salary": cap_sal,
                    "avg_points": _to_float(avg_pts),
                    "injury_indicator": str(inj_status) if inj_status is not None else None,
                    "injury_details": str(inj_details) if inj_details is not None else None,
                }
            )

        realized_rows: list[dict[str, Any]] = []
        for sid_raw, sp_id, pid, pos, fpts, sdate in _query_rows(
            con,
            sorted((stat_dir / "dfs" / "player_stats_dk").glob("*.parquet")),
            "slate_id, id, player_id, position, fantasy_pts, slate_date",
        ):
            sid = str(sid_raw)
            sp_str = str(sp_id)
            pid_int = int(pid) if pid is not None else None
            gsis = sp_gsis_by_key.get((sid, sp_str))
            if gsis is None and pos != "DST" and pid_int is not None:
                gsis = gsis_by_pid.get(pid_int)
            realized_rows.append(
                {
                    "slate_id": sid,
                    "slate_player_id": sp_str,
                    "stat_api_player_id": pid_int,
                    "gsis_id": gsis,
                    "realized_draftkings_points": _to_float(fpts),
                    "slate_date": str(sdate) if sdate is not None else None,
                }
            )

        lineup_files_by_cid: dict[str, tuple[str, int]] = {}
        lineup_dir = stat_dir / "dfs" / "contest_lineups_dk"
        if lineup_dir.is_dir():
            for path in sorted(lineup_dir.rglob("*.csv.zst")):
                if (match := _CONTEST_FILE_ID_RE.search(path.name)) is not None:
                    cid = match.group(1)
                    rel = lake.relative_posix_path(path)
                    lineup_files_by_cid[cid] = (rel, count_lineup_csv_entries(path))

        contest_rows: list[dict[str, Any]] = []
        for (
            cid_raw,
            ext_id,
            sid_raw,
            name,
            entry_fee,
            prize_pool,
            entry_count,
            max_entries,
            max_per_user,
            paid_places,
            first_prize,
            guaranteed,
            qualifier,
            start_str,
            cstate,
            status,
            complete_file,
            file_sampled,
        ) in _query_rows(
            con,
            sorted((stat_dir / "dfs" / "contests_dk").glob("*.parquet")),
            "id, external_id, slate_id, name, entry_fee, prize_pool, entry_count, max_entries, "
            "max_entries_per_user, paid_places, first_prize, guaranteed, qualifier, start_time, "
            "contest_state, status, complete_file, file_sampled",
        ):
            cid = str(cid_raw)
            sid = str(sid_raw) if sid_raw is not None else None
            cname = str(name or "")
            s_meta = slate_meta.get(sid or "")
            fmt = s_meta[0] if s_meta is not None else ("showdown" if "showdown" in cname.lower() else "classic")
            start_ts = _parse_utc(start_str)
            season_val = (
                s_meta[2]
                if s_meta is not None and s_meta[2] is not None
                else _season_from_date_str(str(start_str) if start_str else None)
            )
            fee_usd = float(entry_fee) / 100.0 if entry_fee is not None else None
            pool_usd = float(prize_pool) / 100.0 if prize_pool is not None else None
            first_usd = float(first_prize) / 100.0 if first_prize is not None else None
            entries_int = int(entry_count) if entry_count is not None else 0
            max_int = int(max_entries) if max_entries is not None else 0
            per_user_int = int(max_per_user) if max_per_user is not None else None
            is_qual = bool(qualifier) if qualifier is not None else False
            filled = bool(max_int > 0 and entries_int >= max_int)
            eff_rake = (
                1.0 - (pool_usd / (entries_int * fee_usd))
                if (pool_usd is not None and fee_usd is not None and fee_usd > 0.0 and entries_int > 0)
                else None
            )
            post_rake = (
                1.0 - (pool_usd / (max_int * fee_usd))
                if (pool_usd is not None and fee_usd is not None and fee_usd > 0.0 and max_int > 0)
                else None
            )
            lineup_info = lineup_files_by_cid.get(cid)
            contest_rows.append(
                {
                    "contest_id": cid,
                    "operator_contest_id": str(ext_id) if ext_id is not None else None,
                    "slate_id": sid,
                    "season": season_val,
                    "contest_name": cname,
                    "format": fmt,
                    "room_label": _classify_room_label(cname, max_int or None, per_user_int, is_qual),
                    "entry_fee_usd": fee_usd,
                    "prize_pool_usd": pool_usd,
                    "entry_count": entries_int,
                    "max_entries": max_int,
                    "max_entries_per_user": per_user_int,
                    "paid_places": int(paid_places) if paid_places is not None else None,
                    "first_prize_usd": first_usd,
                    "is_guaranteed": bool(guaranteed) if guaranteed is not None else False,
                    "is_qualifier": is_qual,
                    "filled_flag": filled,
                    "effective_rake": eff_rake,
                    "posted_rake": post_rake,
                    "start_time_utc": start_ts,
                    "contest_state": str(cstate) if cstate is not None else None,
                    "status": str(status) if status is not None else None,
                    "has_lineups": lineup_info is not None,
                    "complete_file": bool(complete_file) if complete_file is not None else False,
                    "file_sampled": bool(file_sampled) if file_sampled is not None else False,
                    "lineup_file_relative_path": lineup_info[0] if lineup_info is not None else None,
                    "lineup_entry_count": lineup_info[1] if lineup_info is not None else None,
                }
            )

        payout_rows: list[dict[str, Any]] = [
            {
                "contest_id": str(cid),
                "slate_id": str(sid) if sid is not None else None,
                "season": int(season) if season is not None else None,
                "min_position": int(min_p),
                "max_position": int(max_p),
                "payout_usd": float(amt) / 100.0 if amt is not None else None,
                "payout_kind": str(pkind or "cash"),
                "quantity": int(qty) if qty is not None else None,
                "description": str(desc) if desc is not None else None,
            }
            for cid, sid, season, min_p, max_p, amt, pkind, qty, desc in _query_rows(
                con,
                sorted((stat_dir / "dfs" / "contest_payouts_dk").glob("*.parquet")),
                "contest_id, slate_id, season, min_position, max_position, amount, payout_kind, quantity, description",
            )
        ]

        ownership_rows: list[dict[str, Any]] = []
        for (
            cid,
            sid,
            season,
            sp_id,
            op_pid,
            pid,
            pname,
            team_raw,
            pos,
            slot_raw,
            sal,
            lineups_cnt,
            lineups_used,
            entry_cnt,
            act_own,
            tot_own,
        ) in _query_rows(
            con,
            sorted((stat_dir / "dfs" / "contest_ownership_dk").glob("*.parquet")),
            "contest_id, slate_id, season, slate_player_id, operator_player_id, player_id, "
            "name, team, position, slot, salary, lineups, lineups_used, entry_count, actual_ownership, total_ownership",
        ):
            sid_str = str(sid) if sid is not None else ""
            sp_str = str(sp_id)
            pid_int = int(pid) if pid is not None else None
            team_code = normalize_team_code(team_raw)
            op_str = str(op_pid) if op_pid is not None else None
            gsis = sp_gsis_by_key.get((sid_str, sp_str)) or _resolve_gsis(
                position=str(pos) if pos is not None else None,
                stat_api_player_id=pid_int,
                operator_player_id=op_str,
                player_name=str(pname) if pname is not None else None,
                team=team_code,
                gsis_by_pid=gsis_by_pid,
                gsis_by_ext=gsis_by_ext,
                name_team_gsis=name_team_gsis,
                unique_name_gsis=unique_name_gsis,
            )
            ownership_rows.append(
                {
                    "contest_id": str(cid),
                    "slate_id": sid_str or None,
                    "season": int(season) if season is not None else None,
                    "slate_player_id": sp_str,
                    "operator_player_id": op_str,
                    "gsis_id": gsis,
                    "player_name": str(pname) if pname is not None else None,
                    "team": team_code,
                    "position": str(pos) if pos is not None else None,
                    "slot": str(slot_raw) if slot_raw is not None else "CLASSIC",
                    "salary": int(sal) if sal is not None else None,
                    "lineups": int(lineups_cnt) if lineups_cnt is not None else None,
                    "lineups_used": int(lineups_used) if lineups_used is not None else None,
                    "entry_count": int(entry_cnt) if entry_cnt is not None else None,
                    "actual_ownership": _to_float(act_own),
                    "total_ownership": _to_float(tot_own),
                }
            )

        own_json_dir = stat_dir / "dfs" / "projected_ownership_dk_2026"
        own_payload_by_name: dict[str, dict[str, Any]] = {}
        own_slate_kickoffs: dict[str, tuple[datetime | None, dict[int, datetime]]] = {}
        if own_json_dir.is_dir():
            for path in sorted(own_json_dir.glob("*.json.zst")):
                payload = json.loads(zstd.decompress(path.read_bytes()))
                own_payload_by_name[path.name] = payload
                osl = payload.get("slate") or {}
                sid_val = osl.get("id")
                if sid_val is not None:
                    lock_dt = _parse_utc(osl.get("start_time"))
                    gk_map = {
                        int(g["game_id"]): kdt
                        for g in (osl.get("games") or [])
                        if g.get("game_id") is not None and (kdt := _parse_utc(g.get("kickoff"))) is not None
                    }
                    own_slate_kickoffs[str(sid_val)] = (lock_dt, gk_map)

        vendor_proj_rows: list[dict[str, Any]] = []
        proj_json_dir = stat_dir / "dfs" / "projections_dk_2026"
        if proj_json_dir.is_dir():
            for path in sorted(proj_json_dir.glob("*.json.zst")):
                payload = json.loads(zstd.decompress(path.read_bytes()))
                if payload.get("projection_status") != "available":
                    continue
                sl = payload.get("slate") or {}
                sid = str(sl.get("id"))
                own_info = own_slate_kickoffs.get(sid)
                s_meta = slate_meta.get(sid)
                lock_ts = (own_info[0] if own_info and own_info[0] is not None else None) or (
                    s_meta[1] if s_meta is not None else None
                )
                game_kick_map = own_info[1] if own_info is not None else {}

                for p in payload.get("player_stats") or []:
                    sp_id_raw = p.get("slate_player_id") or p.get("id")
                    if sp_id_raw is None:
                        continue
                    sp_str = str(sp_id_raw)
                    pid_int = _to_int(p.get("player_id"))
                    sg_int = _to_int(p.get("slate_game_id"))
                    stat_gid = _to_int(p.get("game_id"))
                    if stat_gid is None and sg_int is not None and sg_int in sg_by_id:
                        stat_gid = sg_by_id[sg_int][1]
                    g_info = game_map.get(stat_gid) if stat_gid is not None else None
                    canonical_gid = g_info[0] if g_info is not None else None
                    ko_ts = game_kick_map.get(stat_gid or -1) or (g_info[5] if g_info is not None else None)
                    team_code = normalize_team_code(p.get("team"))
                    pos_str = str(p.get("position")) if p.get("position") is not None else None
                    gsis_raw = str(p["gsis"]).strip() if p.get("gsis") else None
                    gsis = (
                        None
                        if pos_str == "DST"
                        else (
                            gsis_raw
                            or sp_gsis_by_key.get((sid, sp_str))
                            or _resolve_gsis(
                                position=pos_str,
                                stat_api_player_id=pid_int,
                                operator_player_id=str(p["operator_player_id"])
                                if p.get("operator_player_id") is not None
                                else None,
                                player_name=str(p.get("name")) if p.get("name") is not None else None,
                                team=team_code,
                                gsis_by_pid=gsis_by_pid,
                                gsis_by_ext=gsis_by_ext,
                                name_team_gsis=name_team_gsis,
                                unique_name_gsis=unique_name_gsis,
                            )
                        )
                    )
                    at_lock_vals, at_lock_ts, has_hist, fallback_used = _compute_at_slate_lock(p, lock_ts)
                    quantiles = p.get("quantiles") or {}
                    export_id = p.get("operator_player_export_id") or sp_export_by_key.get((sid, sp_str))
                    vendor_proj_rows.append(
                        {
                            "slate_id": sid,
                            "slate_player_id": sp_str,
                            "operator_player_export_id": str(export_id) if export_id is not None else None,
                            "stat_api_player_id": pid_int,
                            "gsis_id": gsis,
                            "player_name": str(p.get("name")) if p.get("name") is not None else None,
                            "position": pos_str,
                            "team": team_code,
                            "game_id": canonical_gid,
                            "slate_game_id": sg_int,
                            "salary": _to_int(p.get("salary")),
                            "slate_start_time_utc": lock_ts,
                            "kickoff_utc": ko_ts,
                            "final_pre_kickoff_projection": _to_float(p.get("fantasy_pts")),
                            "final_pre_kickoff_floor": _to_float(p.get("floor")),
                            "final_pre_kickoff_ceiling": _to_float(p.get("ceiling")),
                            "final_pre_kickoff_projected_ownership": _to_float(p.get("projected_ownership")),
                            "at_slate_lock_projection": at_lock_vals["projection"],
                            "at_slate_lock_floor": at_lock_vals["floor"],
                            "at_slate_lock_ceiling": at_lock_vals["ceiling"],
                            "at_slate_lock_projected_ownership": at_lock_vals["projected_ownership"],
                            "at_slate_lock_source_timestamp_utc": at_lock_ts,
                            "last_update_time_utc": _parse_utc(p.get("last_update_time")),
                            "has_update_history": has_hist,
                            "at_slate_lock_fallback_used": fallback_used,
                            "std_dev": _to_float(p.get("std_dev")),
                            "baseline_fantasy_pts": _to_float(p.get("baseline_fantasy_pts")),
                            "quantile_p05": _to_float(quantiles.get("p05")),
                            "quantile_p10": _to_float(quantiles.get("p10")),
                            "quantile_p15": _to_float(quantiles.get("p15")),
                            "quantile_p25": _to_float(quantiles.get("p25")),
                            "quantile_p50": _to_float(quantiles.get("p50")),
                            "quantile_p75": _to_float(quantiles.get("p75")),
                            "quantile_p85": _to_float(quantiles.get("p85")),
                            "quantile_p90": _to_float(quantiles.get("p90")),
                            "quantile_p95": _to_float(quantiles.get("p95")),
                        }
                    )

        recomp_rows: list[dict[str, Any]] = []
        for payload in own_payload_by_name.values():
            osl = payload.get("slate") or {}
            sid_val = osl.get("id")
            if sid_val is None:
                continue
            sid = str(sid_val)
            as_of_ts = _parse_utc(payload.get("as_of"))
            slate_start_ts = _parse_utc(osl.get("start_time")) or (slate_meta[sid][1] if sid in slate_meta else None)
            model_name = str(payload.get("model")) if payload.get("model") is not None else None
            computed_after = bool(as_of_ts is not None and slate_start_ts is not None and as_of_ts > slate_start_ts)
            for p in payload.get("players") or []:
                pid_int = _to_int(p.get("player_id"))
                if pid_int is None:
                    continue
                pos_str = str(p.get("position")) if p.get("position") is not None else None
                team_code = normalize_team_code(p.get("team"))
                gsis = (
                    None
                    if pos_str == "DST"
                    else _resolve_gsis(
                        position=pos_str,
                        stat_api_player_id=pid_int,
                        operator_player_id=None,
                        player_name=str(p.get("name")) if p.get("name") is not None else None,
                        team=team_code,
                        gsis_by_pid=gsis_by_pid,
                        gsis_by_ext=gsis_by_ext,
                        name_team_gsis=name_team_gsis,
                        unique_name_gsis=unique_name_gsis,
                    )
                )
                pname = str(p.get("name")) if p.get("name") is not None else None
                peak_pct = _to_float(p.get("peak_total_pct"))
                recomp_rows.append(
                    {
                        "slate_id": sid,
                        "group_or_contest_key": "slate",
                        "stat_api_player_id": pid_int,
                        "gsis_id": gsis,
                        "player_name": pname,
                        "position": pos_str,
                        "team": team_code,
                        "as_of_utc": as_of_ts,
                        "model_name": model_name,
                        "computed_after_slate": computed_after,
                        "projected_ownership": peak_pct / 100.0 if peak_pct is not None else None,
                        "captain_ownership": None,
                        "flex_ownership": None,
                    }
                )
                for grp in p.get("by_group") or []:
                    gkey = str(grp.get("key") or "")
                    if not gkey:
                        continue
                    tot_pct = _to_float(grp.get("total_pct"))
                    cpt_pct = _to_float(grp.get("captain_pct"))
                    flx_pct = _to_float(grp.get("flex_pct"))
                    recomp_rows.append(
                        {
                            "slate_id": sid,
                            "group_or_contest_key": gkey,
                            "stat_api_player_id": pid_int,
                            "gsis_id": gsis,
                            "player_name": pname,
                            "position": pos_str,
                            "team": team_code,
                            "as_of_utc": as_of_ts,
                            "model_name": model_name,
                            "computed_after_slate": computed_after,
                            "projected_ownership": tot_pct / 100.0 if tot_pct is not None else None,
                            "captain_ownership": cpt_pct / 100.0 if cpt_pct is not None else None,
                            "flex_ownership": flx_pct / 100.0 if flx_pct is not None else None,
                        }
                    )

        slates_by_stat_gid: dict[int, list[str]] = defaultdict(list)
        for sid, pairs in slate_games_by_slate.items():
            for _, stat_gid in pairs:
                if sid not in slates_by_stat_gid[stat_gid]:
                    slates_by_stat_gid[stat_gid].append(sid)

        roster_rows: list[dict[str, Any]] = []
        for stat_gid, pid, tid, status, inj_status, starter, dpos, dorder in _query_rows(
            con,
            sorted((stat_dir / "nfl" / "game_team_rosters_pre").glob("*.parquet")),
            "game_id, player_id, team_id, status, injury_status, starter, depth_position, depth_order",
        ):
            if stat_gid is None or pid is None:
                continue
            stat_gid_int = int(stat_gid)
            pid_int = int(pid)
            g_info = game_map.get(stat_gid_int)
            if g_info is None:
                continue
            canonical_gid, season_val, week_val, _, _, kick_ts = g_info
            team_code = team_by_id.get(int(tid)) if tid is not None else None
            gsis = gsis_by_pid.get(pid_int)
            target_slates = slates_by_stat_gid.get(stat_gid_int) or [""]
            for sid in target_slates:
                slate_start = slate_meta[sid][1] if sid in slate_meta else None
                known_at_lock = (
                    bool(kick_ts <= slate_start) if (kick_ts is not None and slate_start is not None) else None
                )
                roster_rows.append(
                    {
                        "slate_id": sid,
                        "game_id": canonical_gid,
                        "season": season_val,
                        "week": week_val,
                        "stat_api_player_id": pid_int,
                        "gsis_id": gsis,
                        "team": team_code,
                        "active_status": str(status) if status is not None else None,
                        "injury_status": str(inj_status) if inj_status is not None else None,
                        "is_starter": bool(starter) if starter is not None else None,
                        "depth_position": str(dpos) if dpos is not None else None,
                        "depth_order": int(dorder) if dorder is not None else None,
                        "kickoff_utc": kick_ts,
                        "slate_start_time_utc": slate_start,
                        "known_at_main_lock": known_at_lock,
                    }
                )

        props_rows: list[dict[str, Any]] = []
        for (
            prop_id,
            season_id,
            stat_gid,
            pid,
            op_id,
            category,
            market_key,
            outcome_type,
            line_val,
            over_odds,
            under_odds,
            yes_odds,
            book_cnt,
            is_open,
            cap_at,
        ) in _query_rows(
            con,
            sorted((stat_dir / "nfl" / "game_player_props").glob("*.parquet")),
            "id, season_id, game_id, player_id, operator_id, category, market_key, outcome_type, "
            "line, over_odds, under_odds, yes_odds, book_count, is_opening, captured_at",
        ):
            stat_gid_int = int(stat_gid)
            g_info = game_map.get(stat_gid_int)
            canonical_gid = g_info[0] if g_info is not None else str(stat_gid_int)
            pid_int = int(pid) if pid is not None else None
            props_rows.append(
                {
                    "prop_id": int(prop_id),
                    "season": int(season_id),
                    "game_id": canonical_gid,
                    "stat_api_game_id": stat_gid_int,
                    "stat_api_player_id": pid_int,
                    "gsis_id": gsis_by_pid.get(pid_int) if pid_int is not None else None,
                    "operator_id": int(op_id) if op_id is not None else None,
                    "category": str(category) if category is not None else None,
                    "market_key": str(market_key) if market_key is not None else None,
                    "outcome_type": str(outcome_type) if outcome_type is not None else None,
                    "line_value": _to_float(line_val),
                    "over_odds": int(over_odds) if over_odds is not None else None,
                    "under_odds": int(under_odds) if under_odds is not None else None,
                    "yes_odds": int(yes_odds) if yes_odds is not None else None,
                    "book_count": int(book_cnt) if book_cnt is not None else None,
                    "is_opening": bool(is_open) if is_open is not None else False,
                    "line_kind": "opening" if is_open else "closing",
                    "captured_at_utc": _parse_utc(cap_at),
                }
            )

        line_rows: list[dict[str, Any]] = []
        for (
            line_id,
            season_id,
            stat_gid,
            source_raw,
            op_id,
            is_open,
            spread,
            total,
            ml_home,
            ml_away,
            imp_home,
            imp_away,
            cap_at,
        ) in _query_rows(
            con,
            sorted((stat_dir / "nfl" / "game_lines").glob("*.parquet")),
            "id, season_id, game_id, source, operator_id, is_opening, spread, total, "
            "moneyline_home, moneyline_away, implied_home_score, implied_away_score, captured_at",
        ):
            stat_gid_int = int(stat_gid)
            g_info = game_map.get(stat_gid_int)
            canonical_gid = g_info[0] if g_info is not None else str(stat_gid_int)
            kick_ts = g_info[5] if g_info is not None else None
            cap_ts = _parse_utc(cap_at)
            if is_open:
                lkind = "opening"
            elif cap_ts is not None and kick_ts is not None and cap_ts < kick_ts:
                lkind = "pregame"
            else:
                lkind = "closing"
            line_rows.append(
                {
                    "line_id": int(line_id),
                    "season": int(season_id),
                    "game_id": canonical_gid,
                    "source": str(source_raw) if source_raw is not None else None,
                    "operator_id": int(op_id) if op_id is not None else None,
                    "is_opening": bool(is_open) if is_open is not None else False,
                    "line_kind": lkind,
                    "spread": _to_float(spread),
                    "total_line": _to_float(total),
                    "moneyline_home": int(ml_home) if ml_home is not None else None,
                    "moneyline_away": int(ml_away) if ml_away is not None else None,
                    "implied_home_score": _to_float(imp_home),
                    "implied_away_score": _to_float(imp_away),
                    "captured_at_utc": cap_ts,
                }
            )

        weather_rows: list[dict[str, Any]] = []
        for (
            weather_id,
            stat_gid,
            mins,
            temp,
            wind_spd,
            wind_gst,
            precip,
            precip_prob,
            is_dome,
            roof,
            cond,
            rec_at,
        ) in _query_rows(
            con,
            sorted((stat_dir / "nfl" / "game_weathers").glob("*.parquet")),
            "id, game_id, minutes_from_start, temperature, wind_speed, wind_gust, "
            "precipitation, precipitation_probability, is_dome, roof_status, weather_condition, recorded_at",
        ):
            stat_gid_int = int(stat_gid)
            g_info = game_map.get(stat_gid_int)
            canonical_gid = g_info[0] if g_info is not None else str(stat_gid_int)
            season_val = g_info[1] if g_info is not None else None
            mins_int = int(mins) if mins is not None else 0
            if mins is None:
                rkind = "at_kickoff"
            elif mins_int < 0:
                rkind = "pre_kickoff"
            elif mins_int == 0:
                rkind = "at_kickoff"
            else:
                rkind = "post_kickoff"
            weather_rows.append(
                {
                    "weather_id": int(weather_id),
                    "season": season_val,
                    "game_id": canonical_gid,
                    "minutes_from_start": int(mins) if mins is not None else None,
                    "reading_kind": rkind,
                    "temperature": int(temp) if temp is not None else None,
                    "wind_speed": _to_float(wind_spd),
                    "wind_gust": _to_float(wind_gst),
                    "precipitation": _to_float(precip),
                    "precipitation_probability": _to_float(precip_prob),
                    "is_dome": bool(is_dome) if is_dome is not None else None,
                    "roof_status": str(roof) if roof is not None else None,
                    "weather_condition": str(cond) if cond is not None else None,
                    "recorded_at_utc": _parse_utc(rec_at),
                }
            )

        slate_frame = _frame_from_rows("dfs_slate", slate_rows)
        contest_frame = _frame_from_rows("dfs_contest", contest_rows)
        with tempfile.TemporaryDirectory(prefix="dfs_rake_") as tmp_dir:
            tmp_path = Path(tmp_dir)
            slate_pq = tmp_path / "dfs_slate.parquet"
            contest_pq = tmp_path / "dfs_contest.parquet"
            slate_frame.write_parquet(slate_pq)
            contest_frame.write_parquet(contest_pq)
            con.execute("CREATE SCHEMA IF NOT EXISTS silver_dfs")
            con.execute(
                f"CREATE OR REPLACE VIEW silver_dfs.dfs_slate AS SELECT * FROM read_parquet('{sql_path(slate_pq)}')"
            )
            con.execute(
                f"CREATE OR REPLACE VIEW silver_dfs.dfs_contest AS SELECT * FROM read_parquet('{sql_path(contest_pq)}')"
            )
            rake_summary_frame = compute_2026_fill_and_rake_summary(con)

        return {
            "dfs_slate": slate_frame,
            "dfs_salary": _frame_from_rows("dfs_salary", salary_rows),
            "dfs_realized_points": _frame_from_rows("dfs_realized_points", realized_rows),
            "dfs_contest": contest_frame,
            "dfs_contest_payout": _frame_from_rows("dfs_contest_payout", payout_rows),
            "dfs_actual_ownership": _frame_from_rows("dfs_actual_ownership", ownership_rows),
            "dfs_vendor_projection": _frame_from_rows("dfs_vendor_projection", vendor_proj_rows),
            "dfs_contest_projected_ownership_recomputed": _frame_from_rows(
                "dfs_contest_projected_ownership_recomputed", recomp_rows
            ),
            "dfs_pregame_roster": _frame_from_rows("dfs_pregame_roster", roster_rows),
            "dfs_props_consensus": _frame_from_rows("dfs_props_consensus", props_rows),
            "dfs_game_line": _frame_from_rows("dfs_game_line", line_rows),
            "dfs_weather": _frame_from_rows("dfs_weather", weather_rows),
            "dfs_contest_rake_summary_2026": rake_summary_frame,
        }
    finally:
        con.close()


def _register_dfs_views(connection: duckdb.DuckDBPyConnection, folder: Path) -> None:
    connection.execute("CREATE SCHEMA IF NOT EXISTS silver_dfs")
    for table_name in SILVER_DFS_TABLE_NAMES:
        pq = sql_path(folder / f"{table_name}.parquet")
        connection.execute(f"CREATE OR REPLACE VIEW silver_dfs.{table_name} AS SELECT * FROM read_parquet('{pq}')")


def _check_outcomes_to_records(outcomes: Sequence[Any]) -> list[CheckResultRecord]:
    return [
        CheckResultRecord(
            name=outcome.name,
            severity=outcome.severity,
            description=outcome.description,
            failure_count=outcome.failure_count,
            sample_rows=[
                {
                    col: (val if isinstance(val, (bool, int, float, str)) or val is None else str(val))
                    for col, val in zip(outcome.columns, row, strict=True)
                }
                for row in outcome.sample_rows
            ],
        )
        for outcome in outcomes
    ]


def _table_changes_to_records(changes: dict[str, TableChange]) -> dict[str, TableChangeRecord]:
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


def build_silver_dfs_tables(lake: LakeStore, *, dry_run: bool = False) -> DfsSilverBuildSummary:
    """Build, validate, diff, and atomically publish `data/silver/dfs/` tables."""
    if lake.read_only:
        raise PermissionError(f"{lake.root_dir} is a read-only snapshot store")

    run_id = f"dfs_{utc_now():%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:4]}"
    staged_dir = lake.staging_dir / run_id
    output_dir = silver_dfs_dir(lake)

    with lake.acquire_lock(SILVER_DFS_LOCK_RESOURCE):
        recovery_note = recover_interrupted_silver_dfs_publish(lake)
        bronze_inputs = collect_bronze_stat_api_inputs(lake)
        silver_nfl_inputs = collect_silver_nfl_inputs(lake)
        frames = _build_all_tables(lake)

        shutil.rmtree(staged_dir, ignore_errors=True)
        staged_dir.mkdir(parents=True, exist_ok=True)
        try:
            table_rows: dict[str, int] = {}
            table_records: dict[str, CoreTableRecord] = {}
            for name in SILVER_DFS_TABLE_NAMES:
                frame = frames[name]
                out_path = staged_dir / f"{name}.parquet"
                frame.write_parquet(out_path, compression="zstd")
                table_rows[name] = frame.height
                rel = lake.relative_posix_path(output_dir / f"{name}.parquet")
                table_records[name] = CoreTableRecord(rows=frame.height, files={rel: compute_file_sha256(out_path)})

            con = open_utc_duckdb()
            try:
                _register_dfs_views(con, staged_dir)
                check_report = run_silver_dfs_checks(con, lake, include_bronze_reconciliation=True)
                table_changes = {
                    name: compare_table(
                        con,
                        name,
                        SILVER_DFS_TABLE_KEYS[name],
                        [pub] if (pub := output_dir / f"{name}.parquet").is_file() else [],
                        [staged_dir / f"{name}.parquet"],
                    )
                    for name in SILVER_DFS_TABLE_NAMES
                }
            finally:
                con.close()

            if check_report.errors:
                names = ", ".join(outcome.name for outcome in check_report.errors)
                raise DfsSilverBuildFailed(f"silver build dfs failed hard check(s): {names}")

            if not dry_run:
                output_dir.parent.mkdir(parents=True, exist_ok=True)
                backup_dir = silver_dfs_backup_dir(lake)
                shutil.rmtree(backup_dir, ignore_errors=True)
                moved_old = output_dir.exists()
                if moved_old:
                    replace_with_retry(output_dir, backup_dir)
                try:
                    replace_with_retry(staged_dir, output_dir)
                    save_dfs_silver_state(
                        lake,
                        DfsSilverState(
                            run_id=run_id,
                            built_at=format_utc_iso(utc_now()),
                            bronze_stat_api_inputs=bronze_inputs,
                            silver_nfl_inputs=silver_nfl_inputs,
                            tables=table_records,
                            code_sha256=hash_silver_dfs_code(),
                        ),
                    )
                    save_dfs_quality_report(
                        lake,
                        QualityReport(
                            run_id=run_id,
                            checks=_check_outcomes_to_records(check_report.outcomes),
                            table_profiles={},
                            table_changes=_table_changes_to_records(table_changes),
                        ),
                    )
                except BaseException:
                    if moved_old and backup_dir.exists() and not output_dir.exists():
                        replace_with_retry(backup_dir, output_dir)
                    raise
                finally:
                    if backup_dir.exists():
                        shutil.rmtree(backup_dir, ignore_errors=True)

            return DfsSilverBuildSummary(
                run_id=run_id,
                published=not dry_run,
                dry_run=dry_run,
                table_rows=table_rows,
                check_report=check_report,
                table_changes=table_changes,
                recovery_note=recovery_note,
            )
        finally:
            shutil.rmtree(staged_dir, ignore_errors=True)


def verify_silver_dfs_tables(
    lake: LakeStore,
    *,
    deep: bool = False,
    snapshot: bool = False,
) -> tuple[int, list[str]]:
    """Verify published `silver/dfs/` files and DuckDB checks against `manifest/dfs_silver_state.json`."""
    output_dir = silver_dfs_dir(lake)
    state = load_dfs_silver_state(lake)
    if state is None:
        if not snapshot and output_dir.exists() and any(output_dir.glob("*.parquet")):
            return 0, ["silver/dfs/ has parquet files without manifest/dfs_silver_state.json"]
        return 0, []

    errors: list[str] = []
    checked_count = 0
    for name in SILVER_DFS_TABLE_NAMES:
        if (record := state.tables.get(name)) is None:
            errors.append(f"silver/dfs: missing state record for {name}")
            continue
        for rel_path, expected_sha in record.files.items():
            if not (target := lake.root_dir / rel_path).is_file():
                errors.append(f"silver/dfs: missing file {rel_path}")
                continue
            checked_count += 1
            if deep and compute_file_sha256(target) != expected_sha:
                errors.append(f"silver/dfs: sha256 mismatch for {rel_path}")

    if not errors:
        con = open_utc_duckdb()
        try:
            _register_dfs_views(con, output_dir)
            report = run_silver_dfs_checks(con, lake, include_bronze_reconciliation=not snapshot)
            errors.extend(
                f"silver/dfs check {outcome.name} failed ({outcome.failure_count} rows)" for outcome in report.errors
            )
        finally:
            con.close()
    return checked_count, errors
