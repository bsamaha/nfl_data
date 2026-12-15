"""Automated public ground-truth intake for injury trajectories, gameday inactives, and NWS weather."""

from __future__ import annotations

import contextlib
import io
import json
import logging
import urllib.error
import urllib.request
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import polars as pl

from nfl_lake.platform.clock import ensure_utc, parse_eastern_schedule_kickoff, parse_optional_utc
from nfl_lake.platform.entities import normalize_player_name, normalize_team_code, normalize_team_expr
from nfl_lake.platform.store import (
    LakeStore,
    format_utc_iso,
    utc_now,
    write_json_atomic,
    write_parquet_atomic,
)

logger = logging.getLogger("nfl_lake")

DEFAULT_USER_AGENT = "nfl-lake-intake/1.0 (local-analytics)"
NFLVERSE_INJURIES_URL_TEMPLATE = (
    "https://github.com/nflverse/nflverse-data/releases/download/injuries/injuries_{season}.parquet"
)
NFLVERSE_WEEKLY_ROSTERS_URL_TEMPLATE = (
    "https://github.com/nflverse/nflverse-data/releases/download/weekly_rosters/roster_weekly_{season}.parquet"
)
ESPN_SUMMARY_URL_TEMPLATE = "https://site.api.espn.com/apis/site/v2/sports/football/nfl/summary?event={event_id}"
ESPN_SCOREBOARD_URL_TEMPLATE = "https://site.api.espn.com/apis/site/v2/sports/football/nfl/scoreboard?dates={season}&seasontype={seasontype}&week={week}"
NWS_POINTS_URL_TEMPLATE = "https://api.weather.gov/points/{lat:.4f},{lon:.4f}"

NFL_STADIUM_COORDINATES: dict[str, tuple[float, float, bool]] = {
    "ARI": (33.5276, -112.2626, True),
    "ATL": (33.7554, -84.4008, True),
    "BAL": (39.2780, -76.6227, False),
    "BUF": (42.7738, -78.7870, False),
    "CAR": (35.2258, -80.8528, False),
    "CHI": (41.8623, -87.6167, False),
    "CIN": (39.0955, -84.5161, False),
    "CLE": (41.5061, -81.6995, False),
    "DAL": (32.7473, -97.0945, True),
    "DEN": (39.7439, -105.0201, False),
    "DET": (42.3400, -83.0456, True),
    "GB": (44.5013, -88.0622, False),
    "HOU": (29.6847, -95.4107, True),
    "IND": (39.7601, -86.1639, True),
    "JAX": (30.3239, -81.6373, False),
    "KC": (39.0489, -94.4839, False),
    "LA": (33.9535, -118.3392, True),
    "LAC": (33.9535, -118.3392, True),
    "LV": (36.0909, -115.1833, True),
    "MIA": (25.9580, -80.2389, False),
    "MIN": (44.9736, -93.2575, True),
    "NE": (42.0909, -71.2643, False),
    "NO": (29.9511, -90.0812, True),
    "NYG": (40.8128, -74.0742, False),
    "NYJ": (40.8128, -74.0742, False),
    "PHI": (39.9008, -75.1675, False),
    "PIT": (40.4468, -80.0158, False),
    "SEA": (47.5952, -122.3316, False),
    "SF": (37.4033, -121.9694, False),
    "TB": (27.9759, -82.5033, False),
    "TEN": (36.1665, -86.7713, False),
    "WAS": (38.9076, -76.8645, False),
}

INJURY_TRAJECTORY_SCHEMA: dict[str, pl.DataType] = {
    "season": pl.Int32,
    "week": pl.Int32,
    "game_type": pl.String,
    "team": pl.String,
    "gsis_id": pl.String,
    "report_status": pl.String,
    "practice_status": pl.String,
    "report_primary_injury": pl.String,
    "report_secondary_injury": pl.String,
    "practice_primary_injury": pl.String,
    "practice_secondary_injury": pl.String,
    "roster_status": pl.String,
    "status_description_abbr": pl.String,
    "captured_at_utc": pl.Datetime("us", "UTC"),
}

GAMEDAY_INACTIVES_SCHEMA: dict[str, pl.DataType] = {
    "season": pl.Int32,
    "week": pl.Int32,
    "game_id": pl.String,
    "team": pl.String,
    "gsis_id": pl.String,
    "player_name": pl.String,
    "game_status": pl.String,
    "published_at_utc": pl.Datetime("us", "UTC"),
    "captured_at_utc": pl.Datetime("us", "UTC"),
}


class IntakeError(RuntimeError):
    """Raised when an automated public ground-truth intake run fails."""


@dataclass(frozen=True)
class InjuryTrajectorySummary:
    season: int
    week: int
    captured_at_utc: datetime
    output_path: Path
    row_count: int


@dataclass(frozen=True)
class GamedayInactivesSummary:
    season: int
    week: int
    captured_at_utc: datetime
    output_path: Path
    game_count: int
    row_count: int
    resolved_count: int
    unresolved_count: int


@dataclass(frozen=True)
class WeatherIntakeSummary:
    season: int
    week: int
    captured_at_utc: datetime
    output_dir: Path
    written_files: tuple[Path, ...]
    teams: tuple[str, ...]
    skipped_teams: tuple[str, ...]


def _normalize_team(raw: object) -> str:
    text = str(raw or "").strip().upper()
    return normalize_team_code(text) or text


def _clean_opt_str(value: object) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _stamp_utc(timestamp: datetime) -> str:
    return ensure_utc(timestamp).strftime("%Y%m%dT%H%M%SZ")


def _fetch_bytes(
    url: str,
    *,
    headers: Mapping[str, str],
    open_url: Callable[..., Any],
    timeout_seconds: float,
    operation: str,
) -> bytes:
    request = urllib.request.Request(url, headers=dict(headers))
    try:
        with open_url(request, timeout=timeout_seconds) as response:
            return response.read()
    except urllib.error.HTTPError as error:
        if error.fp is not None:
            with contextlib.suppress(OSError):
                error.close()
        raise IntakeError(f"HTTP {error.code} while {operation} ({url})") from error
    except OSError as error:
        raise IntakeError(f"network error while {operation} ({url}): {error}") from error


def _fetch_json(
    url: str,
    *,
    headers: Mapping[str, str],
    open_url: Callable[..., Any],
    timeout_seconds: float,
    operation: str,
) -> Any:
    raw = _fetch_bytes(url, headers=headers, open_url=open_url, timeout_seconds=timeout_seconds, operation=operation)
    try:
        return json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as error:
        raise IntakeError(f"invalid JSON while {operation} ({url}): {error}") from error


def _load_schedule_rows(lake: LakeStore) -> list[dict[str, Any]]:
    game_path = lake.silver_nfl_dir / "game.parquet"
    if not game_path.is_file():
        game_path = lake.clean_dir / "schedules" / "games.parquet"
    if not game_path.is_file():
        return []
    schema = pl.read_parquet_schema(game_path)
    wanted = [
        col
        for col in (
            "game_id",
            "season",
            "week",
            "game_type",
            "gameday",
            "gametime",
            "kickoff_utc",
            "home_team",
            "away_team",
            "home_score",
            "location",
            "roof",
            "espn",
        )
        if col in schema
    ]
    if not {"game_id", "season", "week"} <= set(wanted):
        return []
    rows = pl.read_parquet(game_path, columns=wanted).to_dicts()
    for row in rows:
        if row.get("kickoff_utc") is None:
            row["kickoff_utc"] = parse_eastern_schedule_kickoff(row.get("gameday"), row.get("gametime"))
        else:
            row["kickoff_utc"] = parse_optional_utc(row["kickoff_utc"])
        row["home_team"] = _normalize_team(row.get("home_team"))
        row["away_team"] = _normalize_team(row.get("away_team"))
    return rows


def _resolve_target_season_week(
    schedule_rows: Sequence[Mapping[str, Any]],
    *,
    season: int | None,
    week: int | None,
    now_utc: datetime,
) -> tuple[int, int]:
    if season is not None and week is not None:
        return int(season), int(week)
    if not schedule_rows:
        raise IntakeError("cannot infer season and week without schedules; pass --season and --week")

    filtered = [r for r in schedule_rows if season is None or int(r["season"]) == int(season)]
    if not filtered:
        raise IntakeError(f"no schedule rows found for season {season}")

    cutoff = ensure_utc(now_utc) - timedelta(hours=12)
    unplayed_upcoming = [
        r
        for r in filtered
        if r.get("home_score") is None and r.get("kickoff_utc") is not None and r["kickoff_utc"] >= cutoff
    ]
    if unplayed_upcoming:
        chosen = min(unplayed_upcoming, key=lambda r: (int(r["season"]), int(r["week"]), r["kickoff_utc"]))
        return (
            int(season) if season is not None else int(chosen["season"]),
            int(week) if week is not None else int(chosen["week"]),
        )

    unplayed = [r for r in filtered if r.get("home_score") is None]
    if unplayed:
        chosen = min(unplayed, key=lambda r: (int(r["season"]), int(r["week"]), str(r.get("game_id") or "")))
        return (
            int(season) if season is not None else int(chosen["season"]),
            int(week) if week is not None else int(chosen["week"]),
        )

    latest = max(filtered, key=lambda r: (int(r["season"]), int(r["week"]), str(r.get("game_id") or "")))
    return (
        int(season) if season is not None else int(latest["season"]),
        int(week) if week is not None else int(latest["week"]),
    )


def _clean_text_expr(col_name: str, *, available_cols: set[str]) -> pl.Expr:
    if col_name not in available_cols:
        return pl.lit(None, dtype=pl.String).alias(col_name)
    stripped = pl.col(col_name).cast(pl.String).str.strip_chars(" \t\r\n")
    return (
        pl.when(stripped.is_null() | (stripped == "") | (stripped == "--"))
        .then(pl.lit(None, dtype=pl.String))
        .otherwise(stripped)
        .alias(col_name)
    )


def _empty_typed_frame(schema: Mapping[str, pl.DataType]) -> pl.DataFrame:
    return pl.DataFrame(schema=dict(schema))


def capture_injury_trajectory(
    lake: LakeStore,
    *,
    season: int | None = None,
    week: int | None = None,
    open_url: Callable[..., Any] = urllib.request.urlopen,
    utc_clock: Callable[[], datetime] = utc_now,
    timeout_seconds: float = 60.0,
) -> InjuryTrajectorySummary:
    """Fetch nflverse `injuries` and `weekly_rosters` and write an immutable timestamped Parquet snapshot."""
    with lake.acquire_lock("intake"):
        captured_at = ensure_utc(utc_clock())
        schedule_rows = _load_schedule_rows(lake)
        target_season, target_week = _resolve_target_season_week(
            schedule_rows, season=season, week=week, now_utc=captured_at
        )

        headers = {"User-Agent": DEFAULT_USER_AGENT}
        injuries_bytes = _fetch_bytes(
            NFLVERSE_INJURIES_URL_TEMPLATE.format(season=target_season),
            headers=headers,
            open_url=open_url,
            timeout_seconds=timeout_seconds,
            operation=f"downloading nflverse injuries_{target_season}.parquet",
        )
        rosters_bytes = _fetch_bytes(
            NFLVERSE_WEEKLY_ROSTERS_URL_TEMPLATE.format(season=target_season),
            headers=headers,
            open_url=open_url,
            timeout_seconds=timeout_seconds,
            operation=f"downloading nflverse roster_weekly_{target_season}.parquet",
        )

        raw_inj = pl.read_parquet(io.BytesIO(injuries_bytes))
        raw_ros = pl.read_parquet(io.BytesIO(rosters_bytes))
        inj_cols, ros_cols = set(raw_inj.columns), set(raw_ros.columns)

        inj_filter = (
            (pl.col("season").cast(pl.Int32) == target_season)
            & (pl.col("week").cast(pl.Int32) == target_week)
            & pl.col("gsis_id").is_not_null()
            & (pl.col("gsis_id").cast(pl.String).str.strip_chars() != "")
            & pl.col("team").is_not_null()
        )
        inj_sort_cols = ["date_modified"] if "date_modified" in inj_cols else []
        inj_sort_cols.extend(
            c
            for c in (
                "season",
                "week",
                "team",
                "gsis_id",
                "game_type",
                "report_status",
                "practice_status",
                "report_primary_injury",
                "report_secondary_injury",
                "practice_primary_injury",
                "practice_secondary_injury",
            )
            if c in inj_cols and c not in inj_sort_cols
        )
        if inj_sort_cols:
            raw_inj = raw_inj.sort(inj_sort_cols, nulls_last=False, maintain_order=True)
        inj = (
            raw_inj.filter(inj_filter)
            .with_columns(
                pl.col("season").cast(pl.Int32).alias("season"),
                pl.col("week").cast(pl.Int32).alias("week"),
                _clean_text_expr("game_type", available_cols=inj_cols),
                normalize_team_expr(available_cols=inj_cols),
                _clean_text_expr("gsis_id", available_cols=inj_cols),
                _clean_text_expr("report_status", available_cols=inj_cols),
                _clean_text_expr("practice_status", available_cols=inj_cols),
                _clean_text_expr("report_primary_injury", available_cols=inj_cols),
                _clean_text_expr("report_secondary_injury", available_cols=inj_cols),
                _clean_text_expr("practice_primary_injury", available_cols=inj_cols),
                _clean_text_expr("practice_secondary_injury", available_cols=inj_cols),
            )
            .filter(pl.col("team").is_not_null() & pl.col("gsis_id").is_not_null())
            .select(
                "season",
                "week",
                "game_type",
                "team",
                "gsis_id",
                "report_status",
                "practice_status",
                "report_primary_injury",
                "report_secondary_injury",
                "practice_primary_injury",
                "practice_secondary_injury",
            )
            .unique(subset=["season", "week", "team", "gsis_id"], keep="last", maintain_order=True)
        )

        roster_status_src = "status" if "status" in ros_cols else "roster_status"
        ros_filter = (
            (pl.col("season").cast(pl.Int32) == target_season)
            & (pl.col("week").cast(pl.Int32) == target_week)
            & pl.col("gsis_id").is_not_null()
            & (pl.col("gsis_id").cast(pl.String).str.strip_chars() != "")
            & pl.col("team").is_not_null()
        )
        ros = (
            raw_ros.filter(ros_filter)
            .with_columns(
                pl.col("season").cast(pl.Int32).alias("season"),
                pl.col("week").cast(pl.Int32).alias("week"),
                _clean_text_expr("game_type", available_cols=ros_cols).alias("roster_game_type"),
                normalize_team_expr(available_cols=ros_cols),
                _clean_text_expr("gsis_id", available_cols=ros_cols),
                _clean_text_expr(roster_status_src, available_cols=ros_cols).alias("roster_status"),
                _clean_text_expr("status_description_abbr", available_cols=ros_cols),
            )
            .filter(pl.col("team").is_not_null() & pl.col("gsis_id").is_not_null())
            .select(
                "season",
                "week",
                "roster_game_type",
                "team",
                "gsis_id",
                "roster_status",
                "status_description_abbr",
            )
            .unique(subset=["season", "week", "team", "gsis_id"], keep="last", maintain_order=True)
        )

        if inj.is_empty() and ros.is_empty():
            combined = _empty_typed_frame(INJURY_TRAJECTORY_SCHEMA)
        else:
            combined = (
                inj.join(ros, on=["season", "week", "team", "gsis_id"], how="full", coalesce=True)
                .with_columns(
                    pl.coalesce(["game_type", "roster_game_type"]).alias("game_type"),
                    pl.lit(captured_at).cast(pl.Datetime("us", "UTC")).alias("captured_at_utc"),
                )
                .select(list(INJURY_TRAJECTORY_SCHEMA))
                .cast(INJURY_TRAJECTORY_SCHEMA)
                .sort(["team", "gsis_id"])
            )

        out_path = (
            lake.bronze_dir
            / "intake"
            / "injury_trajectory"
            / f"season={target_season}"
            / f"week={target_week:02d}"
            / f"snapshot_{_stamp_utc(captured_at)}.parquet"
        )
        write_parquet_atomic(combined, out_path)
        return InjuryTrajectorySummary(
            season=target_season,
            week=target_week,
            captured_at_utc=captured_at,
            output_path=out_path,
            row_count=combined.height,
        )


def _load_player_resolution_maps(
    lake: LakeStore, *, season: int, week: int
) -> tuple[dict[str, str], dict[tuple[str, str], str]]:
    espn_to_gsis: dict[str, str] = {}
    name_team_candidates: dict[tuple[str, str], set[str]] = {}

    player_path = lake.silver_nfl_dir / "player.parquet"
    if not player_path.is_file():
        player_path = lake.clean_dir / "players" / "players.parquet"
    if player_path.is_file():
        p_schema = pl.read_parquet_schema(player_path)
        name_col = "full_name" if "full_name" in p_schema else ("display_name" if "display_name" in p_schema else None)
        team_col = "latest_team" if "latest_team" in p_schema else None
        cols = [c for c in ("gsis_id", "espn_id", name_col, team_col) if c and c in p_schema]
        if "gsis_id" in cols:
            espn_from_player: dict[str, set[str]] = {}
            for row in pl.read_parquet(player_path, columns=cols).iter_rows(named=True):
                gsis = _clean_opt_str(row.get("gsis_id"))
                if not gsis:
                    continue
                if espn := _clean_opt_str(row.get("espn_id")):
                    espn_from_player.setdefault(espn, set()).add(gsis)
                if name_col and team_col:
                    norm_name = normalize_player_name(row.get(name_col))
                    norm_team = _normalize_team(row.get(team_col))
                    if norm_name and norm_team:
                        name_team_candidates.setdefault((norm_name, norm_team), set()).add(gsis)
            for espn, gsis_set in espn_from_player.items():
                if len(gsis_set) == 1:
                    espn_to_gsis[espn] = next(iter(gsis_set))

    roster_files = sorted((lake.clean_dir / "weekly_rosters").glob("*.parquet"))
    if roster_files:
        espn_candidates: dict[str, set[str]] = {}
        week_name_team: dict[tuple[str, str], set[str]] = {}
        for roster_file in roster_files:
            r_schema = pl.read_parquet_schema(roster_file)
            cols = [c for c in ("season", "week", "team", "gsis_id", "espn_id", "full_name") if c in r_schema]
            if not {"gsis_id", "team"} <= set(cols):
                continue
            df = pl.read_parquet(roster_file, columns=cols)
            for row in df.iter_rows(named=True):
                gsis = _clean_opt_str(row.get("gsis_id"))
                if not gsis:
                    continue
                if espn := _clean_opt_str(row.get("espn_id")):
                    espn_candidates.setdefault(espn, set()).add(gsis)
                norm_name = normalize_player_name(row.get("full_name"))
                norm_team = _normalize_team(row.get("team"))
                if norm_name and norm_team:
                    if row.get("season") == season and row.get("week") == week:
                        week_name_team.setdefault((norm_name, norm_team), set()).add(gsis)
                    else:
                        name_team_candidates.setdefault((norm_name, norm_team), set()).add(gsis)
        for espn, gsis_set in espn_candidates.items():
            if len(gsis_set) == 1 and espn not in espn_to_gsis:
                espn_to_gsis[espn] = next(iter(gsis_set))
        for nt_key, gsis_set in week_name_team.items():
            name_team_candidates[nt_key] = gsis_set

    unique_name_team = {k: next(iter(v)) for k, v in name_team_candidates.items() if len(v) == 1}
    return espn_to_gsis, unique_name_team


def _classify_espn_status(raw_entry: Mapping[str, Any]) -> str | None:
    active_flag = raw_entry.get("active")
    if isinstance(active_flag, bool):
        return "ACTIVE" if active_flag else "INACTIVE"
    status_obj = raw_entry.get("status")
    tokens: list[str] = []
    if isinstance(status_obj, Mapping):
        for key in ("abbreviation", "name", "type", "description"):
            if val := _clean_opt_str(status_obj.get(key)):
                tokens.append(val.upper())
    elif isinstance(status_obj, str) and (val := status_obj.strip()):
        tokens.append(val.upper())
    for tok in tokens:
        if tok in {"INA", "INACTIVE", "OUT"}:
            return "INACTIVE"
        if tok in {"ACT", "ACTIVE"}:
            return "ACTIVE"
    return None


def _parse_espn_summary_statuses(
    payload: Mapping[str, Any],
    *,
    game_id: str,
    season: int,
    week: int,
    captured_at: datetime,
    espn_to_gsis: Mapping[str, str],
    name_team_to_gsis: Mapping[tuple[str, str], str],
) -> list[dict[str, Any]]:
    default_pub = parse_optional_utc(payload.get("publishedAt") or payload.get("timestamp")) or captured_at
    merged: dict[tuple[str, str, str], dict[str, Any]] = {}

    def _record(
        *,
        team_raw: object,
        athlete: Mapping[str, Any],
        game_status: str,
        published_raw: object = None,
    ) -> None:
        team = _normalize_team(team_raw)
        if not team:
            return
        espn_id = _clean_opt_str(athlete.get("id"))
        player_name = _clean_opt_str(athlete.get("displayName") or athlete.get("fullName") or athlete.get("shortName"))
        if not espn_id and not player_name:
            return
        norm_name = normalize_player_name(player_name)
        gsis_id = (espn_to_gsis.get(espn_id) if espn_id else None) or (
            name_team_to_gsis.get((norm_name, team)) if norm_name else None
        )
        dedupe_id = gsis_id or (f"espn:{espn_id}" if espn_id else f"name:{norm_name}")
        pub_dt = parse_optional_utc(published_raw) or default_pub
        key = (game_id, team, dedupe_id)
        existing = merged.get(key)
        if existing is not None and existing["game_status"] == "INACTIVE" and game_status != "INACTIVE":
            return
        merged[key] = {
            "season": int(season),
            "week": int(week),
            "game_id": game_id,
            "team": team,
            "gsis_id": gsis_id,
            "player_name": player_name or "",
            "game_status": game_status,
            "published_at_utc": pub_dt,
            "captured_at_utc": captured_at,
        }

    rosters = payload.get("rosters")
    if isinstance(rosters, list):
        for team_block in rosters:
            if not isinstance(team_block, Mapping):
                continue
            team_abbr = (team_block.get("team") or {}).get("abbreviation")
            roster_entries = team_block.get("roster") or []
            if not isinstance(roster_entries, list):
                continue
            for entry in roster_entries:
                if not isinstance(entry, Mapping):
                    continue
                status = _classify_espn_status(entry)
                athlete = entry.get("athlete")
                if status is not None and isinstance(athlete, Mapping):
                    _record(
                        team_raw=team_abbr,
                        athlete=athlete,
                        game_status=status,
                        published_raw=entry.get("date") or team_block.get("date"),
                    )

    inactives = payload.get("inactives")
    if isinstance(inactives, list):
        for block in inactives:
            if not isinstance(block, Mapping):
                continue
            team_abbr = (block.get("team") or {}).get("abbreviation")
            athletes = block.get("athletes")
            if isinstance(athletes, list):
                for athlete in athletes:
                    if isinstance(athlete, Mapping):
                        _record(
                            team_raw=team_abbr,
                            athlete=athlete,
                            game_status="INACTIVE",
                            published_raw=block.get("date"),
                        )
            elif isinstance(block.get("athlete"), Mapping):
                _record(
                    team_raw=team_abbr,
                    athlete=block["athlete"],
                    game_status="INACTIVE",
                    published_raw=block.get("date"),
                )

    injuries = payload.get("injuries")
    if isinstance(injuries, list):
        for team_block in injuries:
            if not isinstance(team_block, Mapping):
                continue
            team_abbr = (team_block.get("team") or {}).get("abbreviation")
            items = team_block.get("injuries") or []
            if not isinstance(items, list):
                continue
            for item in items:
                if not isinstance(item, Mapping):
                    continue
                status = _classify_espn_status(item)
                athlete = item.get("athlete")
                if status is not None and isinstance(athlete, Mapping):
                    _record(
                        team_raw=team_abbr,
                        athlete=athlete,
                        game_status=status,
                        published_raw=item.get("date") or team_block.get("date"),
                    )

    return list(merged.values())


def _discover_espn_scoreboard_events(
    *,
    season: int,
    week: int,
    seasontype: int,
    open_url: Callable[..., Any],
    timeout_seconds: float,
    captured_at: datetime | None = None,
    include_played: bool = False,
    schedule_kickoff_by_game_id: Mapping[str, datetime | None] | None = None,
) -> list[tuple[str, str]]:
    url = ESPN_SCOREBOARD_URL_TEMPLATE.format(season=season, seasontype=seasontype, week=week)
    payload = _fetch_json(
        url,
        headers={"Accept": "application/json", "User-Agent": DEFAULT_USER_AGENT},
        open_url=open_url,
        timeout_seconds=timeout_seconds,
        operation=f"fetching ESPN scoreboard season={season} week={week}",
    )
    events: list[tuple[str, str]] = []
    for event in payload.get("events") or []:
        if not isinstance(event, Mapping):
            continue
        event_id = _clean_opt_str(event.get("id"))
        if not event_id:
            continue
        competitions = event.get("competitions") or []
        first_comp = competitions[0] if competitions and isinstance(competitions[0], Mapping) else {}
        home_team = away_team = ""
        for comp in first_comp.get("competitors") or []:
            if not isinstance(comp, Mapping):
                continue
            abbr = _normalize_team((comp.get("team") or {}).get("abbreviation"))
            if comp.get("homeAway") == "home":
                home_team = abbr
            elif comp.get("homeAway") == "away":
                away_team = abbr
        game_id = f"{season}_{week:02d}_{away_team}_{home_team}" if away_team and home_team else event_id
        if not include_played:
            status_type = (first_comp.get("status") or {}).get("type") or {}
            state = _clean_opt_str(status_type.get("state"))
            if status_type.get("completed") is True or (state is not None and state.lower() in {"in", "post"}):
                continue
            kickoff_utc = parse_optional_utc(event.get("date") or first_comp.get("date"))
            if kickoff_utc is None and schedule_kickoff_by_game_id is not None:
                kickoff_utc = schedule_kickoff_by_game_id.get(game_id)
            if captured_at is not None and kickoff_utc is not None and kickoff_utc <= captured_at:
                continue
        events.append((game_id, event_id))
    return events


def capture_gameday_inactives(
    lake: LakeStore,
    *,
    season: int | None = None,
    week: int | None = None,
    event_ids: Sequence[str] | None = None,
    include_played: bool = False,
    open_url: Callable[..., Any] = urllib.request.urlopen,
    utc_clock: Callable[[], datetime] = utc_now,
    timeout_seconds: float = 30.0,
) -> GamedayInactivesSummary:
    """Fetch public ESPN game summary active/inactive statuses, resolve `gsis_id`, and write timestamped Parquet."""
    with lake.acquire_lock("intake"):
        captured_at = ensure_utc(utc_clock())
        schedule_rows = _load_schedule_rows(lake)
        target_season, target_week = _resolve_target_season_week(
            schedule_rows, season=season, week=week, now_utc=captured_at
        )

        week_games = [r for r in schedule_rows if int(r["season"]) == target_season and int(r["week"]) == target_week]
        game_kickoff_by_id: dict[str, datetime | None] = {str(r["game_id"]): r.get("kickoff_utc") for r in week_games}
        target_events: list[tuple[str, str]] = []
        if event_ids:
            espn_to_game = {
                str(r["espn"]).strip(): str(r["game_id"]) for r in week_games if _clean_opt_str(r.get("espn"))
            }
            for eid in event_ids:
                eid_str = str(eid).strip()
                if not eid_str:
                    continue
                game_id = espn_to_game.get(eid_str, eid_str)
                kickoff_utc = game_kickoff_by_id.get(game_id)
                if not include_played and kickoff_utc is not None and kickoff_utc <= captured_at:
                    continue
                target_events.append((game_id, eid_str))
        else:
            selected_games = [
                r
                for r in week_games
                if include_played
                or (r.get("home_score") is None and (r.get("kickoff_utc") is None or r["kickoff_utc"] > captured_at))
            ]
            for row in selected_games:
                if espn_id := _clean_opt_str(row.get("espn")):
                    target_events.append((str(row["game_id"]), espn_id))
            if not target_events and selected_games:
                is_post = any(str(r.get("game_type") or "REG") != "REG" for r in selected_games)
                target_events = _discover_espn_scoreboard_events(
                    season=target_season,
                    week=target_week,
                    seasontype=3 if is_post else 2,
                    open_url=open_url,
                    timeout_seconds=timeout_seconds,
                    captured_at=captured_at,
                    include_played=include_played,
                    schedule_kickoff_by_game_id=game_kickoff_by_id,
                )

        espn_to_gsis, name_team_to_gsis = _load_player_resolution_maps(lake, season=target_season, week=target_week)
        headers = {"Accept": "application/json", "User-Agent": DEFAULT_USER_AGENT}
        rows: list[dict[str, Any]] = []
        fetched_event_count = 0
        for game_id, event_id in target_events:
            summary_payload = _fetch_json(
                ESPN_SUMMARY_URL_TEMPLATE.format(event_id=event_id),
                headers=headers,
                open_url=open_url,
                timeout_seconds=timeout_seconds,
                operation=f"fetching ESPN game summary event={event_id}",
            )
            if isinstance(summary_payload, Mapping):
                summary_competitions = ((summary_payload.get("header") or {}).get("competitions")) or []
                summary_kickoff = (
                    parse_optional_utc(summary_competitions[0].get("date"))
                    if summary_competitions and isinstance(summary_competitions[0], Mapping)
                    else None
                )
                if not include_played and summary_kickoff is not None and summary_kickoff <= captured_at:
                    continue
                fetched_event_count += 1
                rows.extend(
                    _parse_espn_summary_statuses(
                        summary_payload,
                        game_id=game_id,
                        season=target_season,
                        week=target_week,
                        captured_at=captured_at,
                        espn_to_gsis=espn_to_gsis,
                        name_team_to_gsis=name_team_to_gsis,
                    )
                )

        if rows:
            frame = pl.DataFrame(rows, schema=GAMEDAY_INACTIVES_SCHEMA).sort(
                ["game_id", "team", "player_name", "gsis_id"]
            )
        else:
            frame = _empty_typed_frame(GAMEDAY_INACTIVES_SCHEMA)

        resolved_count = int(frame.filter(pl.col("gsis_id").is_not_null()).height)
        unresolved_count = int(frame.height - resolved_count)
        out_path = (
            lake.bronze_dir
            / "intake"
            / "gameday_inactives"
            / f"season={target_season}"
            / f"week={target_week:02d}"
            / f"inactives_{_stamp_utc(captured_at)}.parquet"
        )
        write_parquet_atomic(frame, out_path)
        return GamedayInactivesSummary(
            season=target_season,
            week=target_week,
            captured_at_utc=captured_at,
            output_path=out_path,
            game_count=fetched_event_count,
            row_count=frame.height,
            resolved_count=resolved_count,
            unresolved_count=unresolved_count,
        )


def capture_nws_weather(
    lake: LakeStore,
    *,
    season: int | None = None,
    week: int | None = None,
    teams: Sequence[str] | None = None,
    open_url: Callable[..., Any] = urllib.request.urlopen,
    utc_clock: Callable[[], datetime] = utc_now,
    timeout_seconds: float = 30.0,
) -> WeatherIntakeSummary:
    """Fetch pre-lock NOAA NWS hourly forecasts for outdoor NFL stadiums and write timestamped JSON snapshots."""
    with lake.acquire_lock("intake"):
        captured_at = ensure_utc(utc_clock())
        schedule_rows = _load_schedule_rows(lake)
        target_season, target_week = _resolve_target_season_week(
            schedule_rows, season=season, week=week, now_utc=captured_at
        )

        candidate_teams: list[str]
        if teams is not None:
            candidate_teams = []
            for raw_team in teams:
                norm = _normalize_team(raw_team)
                if norm not in NFL_STADIUM_COORDINATES:
                    raise IntakeError(f"unknown NFL team code for weather intake: {raw_team!r}")
                candidate_teams.append(norm)
        else:
            week_games = [
                r for r in schedule_rows if int(r["season"]) == target_season and int(r["week"]) == target_week
            ]
            if week_games:
                active_games = [r for r in week_games if r.get("home_score") is None] or week_games
                candidate_teams = [
                    str(r["home_team"]) for r in active_games if r.get("home_team") in NFL_STADIUM_COORDINATES
                ]
            else:
                candidate_teams = sorted(NFL_STADIUM_COORDINATES)

        seen: set[str] = set()
        outdoor_teams: list[str] = []
        skipped_teams: list[str] = []
        for team in candidate_teams:
            if team in seen:
                continue
            seen.add(team)
            _, _, is_dome = NFL_STADIUM_COORDINATES[team]
            if is_dome:
                skipped_teams.append(team)
            else:
                outdoor_teams.append(team)

        headers = {"Accept": "application/geo+json", "User-Agent": DEFAULT_USER_AGENT}
        out_dir = lake.bronze_dir / "weather" / f"season={target_season}" / f"week={target_week:02d}"
        stamp = _stamp_utc(captured_at)
        captured_iso = format_utc_iso(captured_at)

        written_files: list[Path] = []
        written_teams: list[str] = []
        for team in sorted(outdoor_teams):
            lat, lon, _ = NFL_STADIUM_COORDINATES[team]
            points_payload = _fetch_json(
                NWS_POINTS_URL_TEMPLATE.format(lat=lat, lon=lon),
                headers=headers,
                open_url=open_url,
                timeout_seconds=timeout_seconds,
                operation=f"fetching NOAA NWS points for {team}",
            )
            forecast_url = _clean_opt_str(((points_payload or {}).get("properties") or {}).get("forecastHourly"))
            if not forecast_url:
                raise IntakeError(f"NOAA NWS points response for {team} missing properties.forecastHourly")

            forecast_payload = _fetch_json(
                forecast_url,
                headers=headers,
                open_url=open_url,
                timeout_seconds=timeout_seconds,
                operation=f"fetching NOAA NWS hourly forecast for {team}",
            )
            periods = ((forecast_payload or {}).get("properties") or {}).get("periods")
            if not isinstance(periods, list) or not periods:
                raise IntakeError(f"NOAA NWS hourly forecast for {team} contains no periods")

            snapshot_payload = dict(forecast_payload)
            snapshot_payload["captured_at_utc"] = captured_iso
            snapshot_payload["team"] = team
            snapshot_payload["season"] = target_season
            snapshot_payload["week"] = target_week

            dest_path = out_dir / f"{team}_{stamp}.json"
            write_json_atomic(dest_path, snapshot_payload, indent=2)
            written_files.append(dest_path)
            written_teams.append(team)

        return WeatherIntakeSummary(
            season=target_season,
            week=target_week,
            captured_at_utc=captured_at,
            output_dir=out_dir,
            written_files=tuple(written_files),
            teams=tuple(written_teams),
            skipped_teams=tuple(sorted(skipped_teams)),
        )
