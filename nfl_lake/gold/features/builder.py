"""Build pre-kickoff Classic feature and target tables into `data/gold/features/`, gated by publish checks."""

from __future__ import annotations

import contextvars
import json
import logging
import os
import re
import shutil
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, NamedTuple

import duckdb
import numpy as np
import polars as pl

from nfl_lake.platform import layer
from nfl_lake.platform.changes import SAME_FLOAT_TOLERANCE, floats_differ_sql
from nfl_lake.platform.clock import PerGameKickoffCutoff, as_of_polars_expr, as_of_predicate_sql, parse_strict_utc
from nfl_lake.platform.draftkings import DEFAULT_DRAFTKINGS_PATH, load_draftkings_rules, register_draftkings_macros
from nfl_lake.platform.sql import (
    STRICT_MIN_SEASON,
    duckdb_thread_limit,
    open_utc_duckdb,
    quote_name,
    resolve_max_threads,
    skill_position_sql,
    split_names,
    sql_path,
    write_cleaned_text_parquet,
)
from nfl_lake.platform.store import (
    FeaturesState,
    LakeStore,
    compute_file_sha256,
    format_utc_iso,
    hash_features_code,
    hash_files_sha256,
    list_changed_core_inputs,
    list_changed_extra_inputs,
    recover_interrupted_layer_publish,
    utc_now,
)
from nfl_lake.silver.nfl.checks import CheckSeverity, DataCheck, parquet_column_types
from nfl_lake.silver.nfl.core import (
    CORE_TABLE_SPECS,
    BuildFailed,
    TableSpec,
    build_tables,
    finalize_layer_build,
    find_silver_nfl_damage,
)

logger = logging.getLogger("nfl_lake")

_LOOKBACK_MIN_SEASON = 2015
_CORE_TABLES_READ = split_names("game team_game player player_game play player_week_availability game_depth_chart")


class FeaturesBuildFailed(BuildFailed):
    layer = "gold/features"


def _depth_chart_listing_is_candidate_sql(*, listing: str, season: str, week: str) -> str:
    return (
        f"(availability.roster_status IS NULL OR availability.roster_status IN ('ACT', 'INA') "
        f"OR ({season} = 2016 AND coalesce(availability.report_status, '') != 'Out')) "
        f"AND NOT EXISTS (SELECT 1 FROM core.player_week_availability other "
        f"WHERE other.season = {season} AND other.week = {week} AND other.gsis_id = {listing}.gsis_id "
        f"AND other.team != {listing}.team AND other.roster_status IN ('ACT', 'INA'))"
    )


_LISTED_STARTERS_AT_POSITION = {"QB": 1, "RB": 1, "WR": 3, "TE": 1}


def _listed_starters_at_position_sql(position: str) -> str:
    return (
        f"CASE {position} " + " ".join(f"WHEN '{k}' THEN {v}" for k, v in _LISTED_STARTERS_AT_POSITION.items()) + " END"
    )


_TEAM_GAMES_SQL = " UNION ALL ".join(
    f"""SELECT g.game_id, g.{own}_team AS team, g.{other}_team AS opponent, g.home_team,
               CAST(g.season AS INTEGER) AS season, CAST(g.week AS INTEGER) AS week, g.game_type, g.gameday, g.kickoff_utc,
               (g.home_score IS NOT NULL) AS is_played, {is_home} AS is_designated_home,
               (g.location = 'Neutral') AS is_neutral_site, (coalesce(g.div_game, 0) = 1) AS is_division_game,
               -- Upstream leaves a retractable roof empty until the game (docs/DATA_VERIFICATION.md 2.13).
               CASE WHEN g.roof IN ('dome', 'outdoors') THEN g.roof WHEN g.roof IN ('open', 'closed', 'retractable') OR g.roof IS NULL THEN 'retractable' END AS roof_type,
               g.surface, CAST(g.{own}_rest AS INTEGER) AS team_rest_days, CAST(g.{other}_rest AS INTEGER) AS opponent_rest_days,
               CAST(g.{own}_rest - g.{other}_rest AS INTEGER) AS rest_days_advantage,
               CASE WHEN g.{own}_rest IS NOT NULL THEN g.{own}_rest <= 5 END AS is_short_week,
               CASE WHEN g.{own}_rest IS NOT NULL THEN g.{own}_rest >= 13 END AS is_post_bye,
               g.{own}_coach AS head_coach,
               CASE WHEN g.home_score IS NOT NULL THEN g.{own}_qb_id END AS played_actual_qb_id
        FROM core.game g WHERE g.season >= {_LOOKBACK_MIN_SEASON}"""
    for own, other, is_home in (("home", "away", "true"), ("away", "home", "false"))
)
_NOT_A_TWO_POINT_TRY_SQL = "coalesce(pl.two_point_attempt, 0) = 0"
_QB_DROPBACK_SQL = "coalesce(pl.qb_dropback, 0) = 1"
_PASS_OPPORTUNITY_SQL = f"coalesce(pl.pass_attempt, 0) = 1 AND coalesce(pl.sack, 0) = 0 AND coalesce(pl.qb_spike, 0) = 0 AND {_NOT_A_TWO_POINT_TRY_SQL}"
_RUSH_OPPORTUNITY_SQL = (
    f"coalesce(pl.rush_attempt, 0) = 1 AND coalesce(pl.qb_kneel, 0) = 0 AND {_NOT_A_TWO_POINT_TRY_SQL}"
)
_OFFENSIVE_GAME_SQL = (
    "coalesce(pg.offense_snaps, 0) > 0 "
    "OR coalesce(pg.attempts, 0) + coalesce(pg.sacks_suffered, 0) + coalesce(pg.carries, 0) + coalesce(pg.targets, 0) > 0"
)
_DROPBACKS_BY_PASSER_SQL = (
    f"SELECT pl.game_id, pl.passer_id AS gsis_id, CAST(count(*) AS DOUBLE) AS dropbacks, "
    f"sum(pl.qb_epa ORDER BY pl.play_id) AS qb_epa FROM core.play pl "
    f"WHERE pl.season >= {_LOOKBACK_MIN_SEASON} AND pl.passer_id IS NOT NULL AND {_QB_DROPBACK_SQL} AND {_NOT_A_TWO_POINT_TRY_SQL} "
    f"GROUP BY pl.game_id, pl.passer_id"
)
_GAMES_WITH_BOTH_WEEKLY_ROSTERS_SQL = (
    "SELECT team_game.game_id FROM team_games team_game JOIN roster_team_weeks USING (season, week, team) "
    "GROUP BY team_game.game_id HAVING count(*) = 2"
)
_ROSTER_TEAM_WEEKS_SQL = (
    "SELECT season, week, team, count(*) FILTER (WHERE roster_status IN ('ACT', 'INA')) AS active_roster_size "
    "FROM core.player_week_availability WHERE roster_status IS NOT NULL GROUP BY season, week, team"
)
# Upstream pulled most 2016 week-1 weekly rosters before the cut to 53 (docs/DATA_VERIFICATION.md 3.4).
_PRESEASON_ACTIVE_ROSTER_SIZE = 64


def _recent_games_weighted_average_sql(value: str) -> str:
    w = "pow(2.0, (player_game_seq - 120.0) / 4.0)"
    return f"sum({value} * {w}) OVER w16 / NULLIF(sum({w}) OVER w16, 0)"


_ROLLING_WINDOWS = {"l3": "w3", "l8": "w8", "l16": "w16"}


class _WindowedStat(NamedTuple):
    stem: str
    value: str
    windows: tuple[str, ...]
    per: str | None = None
    aggregate: str = "avg"
    shrink_prior: tuple[float, float] | None = None


def _over_window(aggregate: str, value: str, window: str) -> str:
    if window == "season":
        # DuckDB aggregates frames >16 rows in nondeterministic order under multi-threading; sort into a list first (docs/DATA_VERIFICATION.md 3.4).
        return f"list_{aggregate}(list({value} ORDER BY kickoff_utc, game_id) OVER ws)"
    return f"{aggregate}({value}) OVER {_ROLLING_WINDOWS[window]}"


def _windowed_stat_sql(stat: _WindowedStat, window: str) -> str:
    if window in ("l1", "ewma") and (stat.per is not None or stat.aggregate != "avg"):
        raise ValueError(f"{stat.stem}_{window}: l1/ewma takes no per= or non-avg aggregate")
    if stat.per is not None:
        per_known = f"CASE WHEN {stat.value} IS NOT NULL THEN {stat.per} ELSE 0 END"
        sv, sp = _over_window("sum", stat.value, window), _over_window("sum", per_known, window)
        if stat.shrink_prior is not None:
            pn, pm = stat.shrink_prior
            return f"({sv} + {pn * pm}) / (NULLIF({sp}, 0) + {pn})"
        return f"{sv} / NULLIF({sp}, 0)"
    if window == "l1":
        return stat.value
    if window == "ewma":
        return _recent_games_weighted_average_sql(stat.value)
    w = _over_window(stat.aggregate, stat.value, window)
    return f"CAST({w} AS INTEGER)" if stat.aggregate == "count" else w


def _rolling_window_selects(stats: tuple[_WindowedStat, ...]) -> str:
    return ", ".join(f"{_windowed_stat_sql(s, w)} AS {s.stem}_{w}" for s in stats for w in s.windows if w != "season")


def _season_window_selects(stats: tuple[_WindowedStat, ...]) -> str:
    return ", ".join(f"{_windowed_stat_sql(s, 'season')} AS {s.stem}_season" for s in stats if "season" in s.windows)


def _window_columns(stats: tuple[_WindowedStat, ...], *, rolling: str, season: str) -> str:
    cols = []
    for s in stats:
        for w in s.windows:
            c = f"{season if w == 'season' else rolling}.{s.stem}_{w}"
            cols.append(f"coalesce({c}, 0) AS {s.stem}_{w}" if s.aggregate == "count" else c)
    return ", ".join(cols)


_L38S, _L8S, _L138SE, _L8 = ("l3", "l8", "season"), ("l8", "season"), ("l1", "l3", "l8", "season", "ewma"), ("l8",)
_W = _WindowedStat

_TEAM_WINDOWED_STATS = (
    _W("off_plays_per_game", "off_plays", _L38S),
    _W("off_neutral_pass_rate", "neutral_pass_plays", _L38S, per="neutral_scrimmage_plays"),
    _W("off_neutral_seconds_per_play", "neutral_seconds_elapsed", _L8, per="neutral_timed_plays"),
    _W("off_pass_rate_over_expected", "pass_over_expected", _L38S, per="pass_expected_plays"),
    _W("off_dropbacks_per_game", "off_dropbacks", _L38S),
    _W("off_carries_per_game", "off_carries", _L38S),
    _W("off_redzone_plays_per_game", "off_redzone_plays", _L38S),
    _W("off_goalline_plays_per_game", "off_goalline_plays", _L38S),
    _W("off_epa_per_play", "off_epa_per_play", _L38S),
    _W("off_pass_epa_per_dropback", "off_pass_epa_sum", _L38S, per="off_dropbacks"),
    _W("off_rush_epa_per_carry", "off_rush_epa_sum", _L38S, per="off_carries"),
    _W("off_points_per_game", "off_points", _L38S),
    _W("off_sack_rate_suffered", "off_sacks_suffered", _L38S, per="off_attempts_and_sacks"),
    _W("off_qb_hit_rate", "off_qb_hits_suffered", _L8, per="off_dropbacks"),
    _W("off_interception_rate_thrown", "off_interceptions", _L38S, per="off_attempts"),
    _W("off_turnovers_per_game", "off_turnovers", _L38S),
    _W("def_draftkings_dst_points_per_game", "def_draftkings_dst_points", _L38S),
    _W("def_points_allowed_excluding_offense_per_game", "def_points_allowed_excluding_offense", _L38S),
    _W("def_sacks_per_game", "def_sacks", _L38S),
    _W("def_sack_rate_forced", "def_sacks", _L38S, per="opp_attempts_and_sacks_faced"),
    _W("def_interceptions_per_game", "def_interceptions", _L38S),
    _W("def_fumble_recoveries_per_game", "def_fumble_recoveries", _L38S),
    _W("def_takeaways_per_game", "def_takeaways", _L38S),
    _W("def_td_and_safety_events_per_game", "def_td_and_safety_events", ("l16",)),
    _W("def_epa_per_play_allowed", "def_epa_per_play_allowed", _L38S),
    _W("def_pass_epa_allowed_per_dropback", "def_pass_epa_allowed_sum", _L38S, per="opp_dropbacks_faced"),
    _W("def_rush_epa_allowed_per_carry", "def_rush_epa_allowed_sum", _L38S, per="opp_carries_faced"),
    _W("def_redzone_td_rate_allowed", "def_redzone_tds_allowed", _L38S, per="def_redzone_plays_faced"),
    _W(
        "def_pass_rate_over_expected_faced",
        "def_pass_over_expected_faced",
        _L8,
        per="def_pass_expected_plays_faced",
    ),
    _W("def_pfr_linebacker_safety_yards_allowed", "def_pfr_linebacker_safety_yards_allowed", _L8),
    _W("def_ftn_blitz_rate", "def_ftn_blitz_plays", _L8, per="def_ftn_blitz_dropbacks"),
    _W("def_ftn_box_defenders", "def_ftn_box_sum", _L8, per="def_ftn_box_plays"),
    _W("def_pfr_pressure_rate", "def_pfr_pressures_forced", _L8, per="def_pfr_pressure_dropbacks"),
    _W("def_pfr_missed_tackle_rate", "def_pfr_missed_tackles", _L8, per="def_pfr_tackle_attempts"),
    _W("off_ftn_play_action_rate", "off_ftn_play_action_plays", _L8, per="off_ftn_play_action_dropbacks"),
    _W("off_ftn_motion_rate", "off_ftn_motion_plays", _L8, per="off_ftn_motion_scrimmage_plays"),
    _W("off_ftn_no_huddle_rate", "off_ftn_no_huddle_plays", _L8, per="off_ftn_no_huddle_scrimmage_plays"),
    _W("off_ftn_qb_fault_sack_rate", "off_ftn_qb_fault_sacks", _L8, per="off_ftn_qb_fault_sack_dropbacks"),
    _W("def_qb_draftkings_points_allowed_per_game", "def_qb_draftkings_points_allowed", _L8S),
    _W("def_rb_draftkings_points_allowed_per_game", "def_rb_draftkings_points_allowed", _L8S),
    _W("def_rb_rushing_yards_allowed_per_game", "def_rb_rushing_yards_allowed", _L8S),
    _W("def_rb_targets_allowed_per_game", "def_rb_targets_allowed", _L8S),
    _W("def_wr_draftkings_points_allowed_per_game", "def_wr_draftkings_points_allowed", _L8S),
    _W("def_wr_targets_allowed_per_game", "def_wr_targets_allowed", _L8S),
    _W("def_te_draftkings_points_allowed_per_game", "def_te_draftkings_points_allowed", _L8S),
    _W("def_te_targets_allowed_per_game", "def_te_targets_allowed", _L8S),
)
_PLAYER_WINDOWED_STATS = (
    _W("offense_snaps", "offense_snaps", _L138SE),
    _W("offense_snap_share", "offense_snap_share", _L138SE),
    _W("pass_attempts", "pass_attempts", _L138SE),
    _W("completions", "completions", _L138SE),
    _W("completion_rate", "completions", _L8, per="pass_attempts", shrink_prior=(30.0, 0.625)),
    _W("passing_yards", "passing_yards", _L138SE),
    _W("yards_per_attempt", "passing_yards", _L8, per="pass_attempts", shrink_prior=(30.0, 7.1)),
    _W("passing_tds", "passing_tds", _L138SE),
    _W("passing_interceptions", "passing_interceptions", _L138SE),
    _W("passing_air_yards", "passing_air_yards", _L138SE),
    _W("passing_epa_per_dropback", "passing_epa", _L8, per="dropbacks", shrink_prior=(30.0, 0.0)),
    _W(
        "completion_rate_over_expected",
        "passing_cpoe / 100 * pass_attempts",
        _L8,
        per="pass_attempts",
        shrink_prior=(30.0, 0.0),
    ),
    _W("carries", "carries", _L138SE),
    _W("team_carry_share", "coalesce(team_carry_share, 0.0)", _L138SE),
    _W("rushing_yards", "rushing_yards", _L138SE),
    _W("yards_per_carry", "rushing_yards", _L8, per="carries", shrink_prior=(15.0, 4.1)),
    _W("rushing_tds", "rushing_tds", _L138SE),
    _W("rushing_epa_per_carry", "rushing_epa", _L8, per="carries", shrink_prior=(15.0, 0.0)),
    _W("targets", "targets", _L138SE),
    _W("receiving_target_share", "coalesce(target_share, 0.0)", _L138SE),
    _W("receptions", "receptions", _L138SE),
    _W("catch_rate", "receptions", _L8, per="targets", shrink_prior=(15.0, 0.63)),
    _W("receiving_yards", "receiving_yards", _L138SE),
    _W("yards_per_target", "receiving_yards", _L8, per="targets", shrink_prior=(15.0, 7.1)),
    _W("air_yards_share", "coalesce(air_yards_share, 0.0)", _L138SE),
    _W("weighted_opportunity_rating", "coalesce(weighted_opportunity_rating, 0.0)", _L138SE),
    _W("receiving_tds", "receiving_tds", _L138SE),
    _W("receiving_epa_per_target", "receiving_epa", _L8, per="targets", shrink_prior=(15.0, 0.0)),
    _W("redzone_pass_attempts", "redzone_pass_attempts", _L8),
    _W("inside_10_pass_attempts", "inside_10_pass_attempts", _L8),
    _W("redzone_carries", "redzone_carries", _L8),
    _W("goalline_carries", "goalline_carries", _L8),
    _W("redzone_targets", "redzone_targets", _L8),
    _W("inside_10_targets", "inside_10_targets", _L8),
    _W("endzone_target_share", "endzone_targets", _L8, per="team_endzone_targets"),
    _W("average_depth_of_target", "target_air_yards_sum", _L8, per="target_air_yards_count"),
    _W("team_redzone_opportunity_share", "redzone_opportunities", _L8, per="team_redzone_opportunities"),
    _W("ftn_first_read_target_share", "ftn_first_read_targets", _L8, per="ftn_read_targets"),
    _W("ftn_checkdown_target_rate", "ftn_checkdown_targets", _L8, per="ftn_read_targets"),
    _W("ftn_screen_target_rate", "ftn_screen_targets", _L8, per="ftn_screen_charted_targets"),
    _W("ftn_qb_interception_worthy_rate", "ftn_interception_worthy_passes", _L8, per="ftn_charted_passes"),
    _W("ftn_qb_sneaks_per_game", "ftn_qb_sneaks", _L8),
    _W("ftn_catchable_target_rate", "ftn_catchable_targets", _L8, per="ftn_catchable_charted_targets"),
    _W("ftn_contested_target_rate", "ftn_contested_targets", _L8, per="ftn_contested_charted_targets"),
    _W("ftn_play_action_pass_rate", "ftn_play_action_passes", _L8, per="ftn_play_action_charted_passes"),
    _W("ftn_qb_fault_sack_rate", "ftn_qb_fault_sacks", _L8, per="ftn_qb_fault_sack_dropbacks"),
    _W("pbp_opportunity_points", "pbp_opportunity_points", ("l3", "l8", "ewma")),
    _W("pbp_expected_tds", "pbp_expected_tds", _L8),
    _W("pbp_expected_receptions", "pbp_expected_receptions", _L8),
    _W("draftkings_points_over_pbp_opportunity", "draftkings_points_over_pbp_opportunity", _L8),
    _W("prior_games_with_ngs_passing", "ngs_passing_aggressiveness", _L8, aggregate="count"),
    _W("ngs_passing_aggressiveness", "ngs_passing_aggressiveness", _L8),
    _W("ngs_passing_time_to_throw_seconds", "ngs_passing_time_to_throw_seconds", _L8),
    _W("prior_games_with_ngs_rushing", "ngs_rushing_yards_over_expected_per_carry", _L8, aggregate="count"),
    _W("ngs_rushing_yards_over_expected_per_carry", "ngs_rushing_yards_over_expected_per_carry", _L8),
    _W("ngs_rushing_expected_yards", "ngs_rushing_expected_yards", _L8),
    _W("ngs_rushing_eight_box_rate", "ngs_rushing_eight_box_rate", _L8),
    _W("prior_games_with_ngs_receiving", "ngs_receiving_separation_yards", _L8, aggregate="count"),
    _W("ngs_receiving_separation_yards", "ngs_receiving_separation_yards", _L8),
    _W("ngs_receiving_cushion_yards", "ngs_receiving_cushion_yards", _L8),
    _W("ngs_receiving_expected_yards_after_catch", "ngs_receiving_expected_yards_after_catch", _L8),
    _W("ngs_yards_after_catch_over_expected", "ngs_yards_after_catch_over_expected", _L8),
    _W("prior_games_with_pfr_passing", "pfr_passing_pressure_rate", _L8, aggregate="count"),
    _W("pfr_passing_pressure_rate", "pfr_passing_pressure_rate", _L8),
    _W("pfr_passing_bad_throw_rate", "pfr_passing_bad_throw_rate", _L8),
    _W("prior_games_with_pfr_rushing", "pfr_rushing_yards_after_contact_per_carry", _L8, aggregate="count"),
    _W("pfr_rushing_yards_after_contact_per_carry", "pfr_rushing_yards_after_contact_per_carry", _L8),
    _W("pfr_rushing_yards_before_contact_per_carry", "pfr_rushing_yards_before_contact_per_carry", _L8),
    _W("prior_games_with_pfr_receiving", "pfr_receiving_drop_rate", _L8, aggregate="count"),
    _W("pfr_receiving_drop_rate", "pfr_receiving_drop_rate", _L8),
    _W("draftkings_offense_points", "draftkings_offense_points", _L138SE),
    _W("draftkings_offense_points_standard_deviation", "draftkings_offense_points", _L8, aggregate="stddev_samp"),
    _W("draftkings_offense_points_max", "draftkings_offense_points", _L8, aggregate="max"),
    _W("hit_300_passing_yards_rate", "hit_300_passing_yards", ("l16",)),
    _W("hit_100_rushing_yards_rate", "hit_100_rushing_yards", ("l16",)),
    _W("hit_100_receiving_yards_rate", "hit_100_receiving_yards", ("l16",)),
)

_FEATURE_PARQUET_COMPRESSION: contextvars.ContextVar[str] = contextvars.ContextVar(
    "_FEATURE_PARQUET_COMPRESSION", default="ZSTD"
)
_LAKE_ROOT_CTX: contextvars.ContextVar[Path | None] = contextvars.ContextVar("_LAKE_ROOT_CTX", default=None)

_OL_DEPTH_POSITIONS = ("C", "G", "LG", "RG", "LT", "RT", "LOT", "ROT", "T", "OC", "OL", "OT", "OG")
_DL_EDGE_DEPTH_POSITIONS = (
    "DE",
    "DT",
    "DL",
    "NT",
    "EDGE",
    "LDE",
    "RDE",
    "LE",
    "RE",
    "LDT",
    "RDT",
    "NDT",
    "LEO",
    "JACK",
    "RUSH",
    "UT",
)
_CB_DEPTH_POSITIONS = ("CB", "LCB", "RCB", "NCB", "MCB", "NB", "NICK", "NICKE", "NKL")
_COLD_OUTDOOR_TEAMS = frozenset({"BUF", "CHI", "CLE", "DEN", "GB", "KC", "NE", "NYG", "NYJ", "PIT"})
_MILD_OUTDOOR_TEAMS = frozenset({"BAL", "CIN", "PHI", "SEA", "TEN", "WAS"})
_WIND_NUMBER_RE = re.compile(r"\d+(?:\.\d+)?")
_MONTH_CLIMATE_BASE: dict[str, tuple[float, float, float, float]] = {
    "cold": (44.0, 9.5, 14.0, 0.12),
    "mild": (52.0, 7.5, 11.0, 0.14),
    "warm": (70.0, 6.5, 10.0, 0.12),
}
_MONTH_TEMP_SHIFT: dict[int, float] = {
    1: -14.0,
    2: -10.0,
    8: 18.0,
    9: 14.0,
    10: 5.0,
    11: -5.0,
    12: -12.0,
}


def _resolve_lake_root(core_dir: Path) -> Path | None:
    if (ctx_root := _LAKE_ROOT_CTX.get()) is not None:
        return ctx_root
    if core_dir.name == "nfl" and core_dir.parent.name == "silver":
        return core_dir.parent.parent
    return None


def _collect_bronze_intake_and_weather_inputs(lake: LakeStore) -> dict[str, str]:
    paths: list[Path] = []
    traj_dir = lake.bronze_dir / "intake" / "injury_trajectory"
    if traj_dir.is_dir():
        paths.extend(p for p in sorted(traj_dir.rglob("*.parquet")) if p.is_file())
    weather_dir = lake.bronze_dir / "weather"
    if weather_dir.is_dir():
        paths.extend(p for p in sorted(weather_dir.rglob("*.json")) if p.is_file())
    if not paths:
        return {}
    digests = hash_files_sha256(paths, lake_root=lake.root_dir, read_only=lake.read_only)
    return {lake.relative_posix_path(p): digests[p] for p in paths}


def _collect_dfs_weather_inputs(lake: LakeStore) -> dict[str, str]:
    dfs_weather = lake.silver_dfs_dir / "dfs_weather.parquet"
    if not dfs_weather.is_file():
        return {}
    return {
        lake.relative_posix_path(dfs_weather): compute_file_sha256(
            dfs_weather, lake_root=lake.root_dir, read_only=lake.read_only
        )
    }


def _collect_features_extra_inputs(lake: LakeStore) -> dict[str, str]:
    return _collect_bronze_intake_and_weather_inputs(lake) | _collect_dfs_weather_inputs(lake)


def list_changed_features_bronze_inputs(lake: LakeStore, features_state: FeaturesState | None = None) -> list[str]:
    """Optional `bronze/intake/injury_trajectory` and `bronze/weather` inputs whose digest differs from state."""
    state = lake.load_layer_state("features") if features_state is None else features_state
    recorded = {} if state is None else {k: v for k, v in state.extra_inputs.items() if k.startswith("bronze/")}
    return list_changed_extra_inputs(lake, recorded, _collect_bronze_intake_and_weather_inputs(lake))


def list_changed_features_dfs_weather_inputs(lake: LakeStore, features_state: FeaturesState | None = None) -> list[str]:
    """Optional `silver/dfs/dfs_weather.parquet` input whose digest differs from `features_state.extra_inputs`."""
    state = lake.load_layer_state("features") if features_state is None else features_state
    recorded = {} if state is None else {k: v for k, v in state.extra_inputs.items() if k.startswith("silver/dfs/")}
    return list_changed_extra_inputs(lake, recorded, _collect_dfs_weather_inputs(lake))


def _parse_nws_wind_mph(value: object) -> float | None:
    if value is None:
        return None
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return max(0.0, float(value))
    text = str(value).strip()
    if not text:
        return None
    if text.lower() == "calm":
        return 0.0
    nums = [float(tok) for tok in _WIND_NUMBER_RE.findall(text)]
    if not nums:
        return None
    return max(0.0, sum(nums) / len(nums))


def _parse_nws_precip_prob(value: object) -> float | None:
    raw = value.get("value") if isinstance(value, Mapping) else value
    if raw is None or isinstance(raw, bool):
        return None
    try:
        num = float(raw)
    except TypeError, ValueError:
        return None
    return min(1.0, max(0.0, num / 100.0))


def _parse_nws_temp_f(period: Mapping[str, Any]) -> float | None:
    raw = period.get("temperature")
    if raw is None or isinstance(raw, bool):
        return None
    try:
        temp = float(raw)
    except TypeError, ValueError:
        return None
    if str(period.get("temperatureUnit") or "F").strip().upper() == "C":
        return temp * 9.0 / 5.0 + 32.0
    return temp


def _stadium_climatology(home_team: str, month: int) -> tuple[float, float, float, float]:
    zone = "cold" if home_team in _COLD_OUTDOOR_TEAMS else ("mild" if home_team in _MILD_OUTDOOR_TEAMS else "warm")
    base_temp, wind_spd, wind_gust, precip = _MONTH_CLIMATE_BASE[zone]
    shift = _MONTH_TEMP_SHIFT.get(month, 0.0)
    return base_temp + (0.6 * shift if zone == "warm" else shift), wind_spd, wind_gust, precip


def _load_bronze_nws_snapshots(
    lake_root: Path | None,
) -> dict[tuple[int, int, str], list[tuple[datetime, str, list[Mapping[str, Any]]]]]:
    snapshots: dict[tuple[int, int, str], list[tuple[datetime, str, list[Mapping[str, Any]]]]] = {}
    if lake_root is None:
        return snapshots
    weather_dir = lake_root / "bronze" / "weather"
    if not weather_dir.is_dir():
        return snapshots
    for path in sorted(weather_dir.rglob("*.json")):
        if not path.is_file():
            continue
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except OSError, ValueError:
            continue
        if not isinstance(payload, Mapping):
            continue
        raw_cap = payload.get("captured_at_utc")
        if raw_cap is None:
            continue
        try:
            captured_at = parse_strict_utc(raw_cap)
            season = int(payload["season"])
            week = int(payload["week"])
        except KeyError, TypeError, ValueError:
            continue
        team = str(payload.get("team") or path.name.split("_", 1)[0]).strip().upper()
        periods = (payload.get("properties") or {}).get("periods")
        if not team or not isinstance(periods, list) or not periods:
            continue
        valid_periods = [p for p in periods if isinstance(p, Mapping)]
        if valid_periods:
            snapshots.setdefault((season, week, team), []).append((captured_at, path.name, valid_periods))
    return snapshots


def _select_nws_period(periods: Sequence[Mapping[str, Any]], kickoff_utc: datetime) -> Mapping[str, Any]:
    ko_utc = kickoff_utc.astimezone(UTC)
    best_period = periods[0]
    best_dist = float("inf")
    for period in periods:
        raw_start = period.get("startTime")
        if raw_start is None:
            continue
        try:
            start_dt = parse_strict_utc(raw_start)
        except ValueError:
            continue
        raw_end = period.get("endTime")
        if raw_end is not None:
            try:
                end_dt = parse_strict_utc(raw_end)
                if start_dt <= ko_utc < end_dt:
                    return period
            except ValueError:
                pass
        dist = abs((start_dt - ko_utc).total_seconds())
        if dist < best_dist:
            best_dist = dist
            best_period = period
    return best_period


def _load_dfs_prekickoff_weather_by_game(
    lake_root: Path | None,
    game_kickoffs: Mapping[str, datetime],
    game_seasons: Mapping[str, int] | None = None,
) -> dict[str, dict[str, Any]]:
    if lake_root is None or not game_kickoffs:
        return {}
    weather_path = lake_root / "silver" / "dfs" / "dfs_weather.parquet"
    if not weather_path.is_file():
        return {}
    schema = set(pl.read_parquet_schema(weather_path))
    if not {"game_id", "minutes_from_start", "reading_kind", "recorded_at_utc"}.issubset(schema):
        return {}
    opt_cols = [
        c
        for c in ("temperature", "wind_speed", "wind_gust", "precipitation_probability", "is_dome", "weather_id")
        if c in schema
    ]
    game_ids = list(game_kickoffs)
    ko_data: dict[str, Any] = {
        "game_id": game_ids,
        "_kickoff_utc": list(game_kickoffs.values()),
    }
    ko_schema: dict[str, pl.DataType] = {"game_id": pl.String, "_kickoff_utc": pl.Datetime("us", "UTC")}
    if game_seasons is not None:
        ko_data["_season"] = [int(game_seasons[gid]) for gid in game_ids]
        ko_schema["_season"] = pl.Int32
    ko_df = pl.DataFrame(ko_data, schema=ko_schema)
    read_cols = ["game_id", "minutes_from_start", "reading_kind", "recorded_at_utc", *opt_cols]
    if game_seasons is None and "season" in schema:
        read_cols.append("season")
    w_df = (
        pl.read_parquet(weather_path, columns=read_cols)
        .filter(pl.col("game_id").is_not_null() & pl.col("recorded_at_utc").is_not_null())
        .join(ko_df, on="game_id", how="inner")
    )
    if game_seasons is None:
        season_expr = (
            pl.col("season").cast(pl.Int32) if "season" in schema else pl.col("_kickoff_utc").dt.year().cast(pl.Int32)
        )
        w_df = w_df.with_columns(season_expr.alias("_season"))
    is_pre = (
        (pl.col("reading_kind") == "pre_kickoff")
        & (pl.col("minutes_from_start") < 0)
        & as_of_polars_expr(
            PerGameKickoffCutoff(strict=True), timestamp_col="recorded_at_utc", kickoff_col="_kickoff_utc"
        )
    )
    is_hist_at_kickoff = (
        (pl.col("_season") < 2026)
        & (pl.col("reading_kind") == "at_kickoff")
        & (pl.col("minutes_from_start") == 0)
        & as_of_polars_expr(
            PerGameKickoffCutoff(strict=False), timestamp_col="recorded_at_utc", kickoff_col="_kickoff_utc"
        )
    )
    w_df = w_df.filter(is_pre | is_hist_at_kickoff)
    if "is_dome" in schema:
        w_df = w_df.filter(~pl.col("is_dome").fill_null(False))
    if w_df.is_empty():
        return {}
    w_df = w_df.with_columns((pl.col("reading_kind") == "pre_kickoff").alias("_is_pre"))
    sort_cols = ["game_id", "_is_pre", "recorded_at_utc", "minutes_from_start"] + (
        ["weather_id"] if "weather_id" in schema else []
    )
    sort_desc = [False, True, True, True] + ([True] if "weather_id" in schema else [])
    aggs: list[pl.Expr] = [
        pl.col("is_dome").fill_null(False).first().alias("is_dome")
        if "is_dome" in schema
        else pl.lit(False).alias("is_dome")
    ]
    for col in ("temperature", "wind_speed", "wind_gust", "precipitation_probability"):
        aggs.append(
            pl.col(col).cast(pl.Float64).drop_nulls().first().alias(col)
            if col in schema
            else pl.lit(None, dtype=pl.Float64).alias(col)
        )
    collapsed = w_df.sort(sort_cols, descending=sort_desc).group_by("game_id").agg(aggs)
    return {str(row["game_id"]): row for row in collapsed.iter_rows(named=True)}


def _register_game_weather_table(connection: duckdb.DuckDBPyConnection, lake_root: Path | None) -> None:
    games = connection.sql(
        f"""
        SELECT game_id, CAST(season AS INTEGER) AS season, CAST(week AS INTEGER) AS week,
               home_team, kickoff_utc,
               CASE WHEN roof IN ('dome', 'outdoors') THEN roof
                    WHEN roof IN ('open', 'closed', 'retractable') OR roof IS NULL THEN 'retractable' END AS roof_type
        FROM core.game
        WHERE season >= {_LOOKBACK_MIN_SEASON}
        ORDER BY game_id
        """
    ).fetchall()
    nws_snapshots = _load_bronze_nws_snapshots(lake_root)
    game_kickoffs = {
        str(game_id): (kickoff_utc.astimezone(UTC) if kickoff_utc.tzinfo else kickoff_utc.replace(tzinfo=UTC))
        for game_id, _, _, _, kickoff_utc, _ in games
    }
    game_seasons = {str(game_id): int(season) for game_id, season, _, _, _, _ in games}
    dfs_weather = _load_dfs_prekickoff_weather_by_game(lake_root, game_kickoffs, game_seasons)

    rows: list[tuple[str, bool, float, float, float, float]] = []
    for game_id, season, week, home_team, kickoff_utc, roof_type in games:
        ko_utc = game_kickoffs[str(game_id)]
        clim_temp, clim_wind, clim_gust, clim_precip = _stadium_climatology(str(home_team), ko_utc.month)
        if roof_type == "dome":
            rows.append((str(game_id), True, 70.0, 0.0, 0.0, 0.0))
            continue

        pre_nws = [item for item in nws_snapshots.get((int(season), int(week), str(home_team)), ()) if item[0] < ko_utc]
        if pre_nws:
            _, _, periods = max(pre_nws, key=lambda item: (item[0], item[1]))
            period = _select_nws_period(periods, ko_utc)
            temp_f = _parse_nws_temp_f(period)
            wind_mph = _parse_nws_wind_mph(period.get("windSpeed"))
            gust_mph = _parse_nws_wind_mph(period.get("windGust"))
            precip_nws = _parse_nws_precip_prob(period.get("probabilityOfPrecipitation"))
            eff_temp = clim_temp if temp_f is None else temp_f
            eff_wind = clim_wind if wind_mph is None else wind_mph
            eff_gust = max(eff_wind, gust_mph) if gust_mph is not None else eff_wind
            eff_precip = clim_precip if precip_nws is None else precip_nws
            rows.append((str(game_id), False, eff_temp, eff_wind, eff_gust, eff_precip))
            continue

        dfs_row = dfs_weather.get(str(game_id))
        if dfs_row is not None and not bool(dfs_row["is_dome"]):
            eff_temp = float(dfs_row["temperature"]) if dfs_row["temperature"] is not None else clim_temp
            eff_wind = max(0.0, float(dfs_row["wind_speed"])) if dfs_row["wind_speed"] is not None else clim_wind
            eff_gust = max(eff_wind, float(dfs_row["wind_gust"])) if dfs_row["wind_gust"] is not None else eff_wind
            eff_precip = (
                min(1.0, max(0.0, float(dfs_row["precipitation_probability"])))
                if dfs_row["precipitation_probability"] is not None
                else clim_precip
            )
            rows.append((str(game_id), False, eff_temp, eff_wind, eff_gust, eff_precip))
            continue

        rows.append((str(game_id), False, clim_temp, clim_wind, clim_gust, clim_precip))

    connection.execute(
        """
        CREATE OR REPLACE TEMP TABLE prekickoff_game_weather (
            game_id VARCHAR,
            is_dome BOOLEAN,
            temperature_fahrenheit DOUBLE,
            wind_speed_mph DOUBLE,
            wind_gust_mph DOUBLE,
            precipitation_probability DOUBLE
        )
        """
    )
    if rows:
        connection.executemany("INSERT INTO prekickoff_game_weather VALUES (?, ?, ?, ?, ?, ?)", rows)


def _injury_trajectory_cte_sql(connection: duckdb.DuckDBPyConnection, lake_root: Path | None) -> str:
    traj_files = (
        sorted(p for p in (lake_root / "bronze" / "intake" / "injury_trajectory").rglob("*.parquet") if p.is_file())
        if lake_root is not None and (lake_root / "bronze" / "intake" / "injury_trajectory").is_dir()
        else []
    )
    if not traj_files:
        return """
        SELECT CAST(NULL AS VARCHAR) AS game_id, CAST(NULL AS VARCHAR) AS team, CAST(NULL AS VARCHAR) AS gsis_id,
               false AS has_trajectory_snapshots, CAST(NULL AS VARCHAR) AS wednesday_practice_status,
               CAST(NULL AS VARCHAR) AS thursday_practice_status, CAST(NULL AS VARCHAR) AS friday_practice_status,
               CAST(NULL AS VARCHAR) AS traj_status_description_abbr
        WHERE false
        """
    paths_sql = ", ".join(f"'{sql_path(p)}'" for p in traj_files)
    traj_cols = set(connection.sql(f"SELECT * FROM read_parquet([{paths_sql}], union_by_name=true) LIMIT 0").columns)
    traj_status_abbr_expr = (
        "arg_max(trj.status_description_abbr, (trj.captured_at_utc, trj.status_description_abbr)) "
        "FILTER (WHERE trj.status_description_abbr IS NOT NULL)"
        if "status_description_abbr" in traj_cols
        else "CAST(NULL AS VARCHAR)"
    )
    causal_pred = as_of_predicate_sql(
        PerGameKickoffCutoff(strict=True),
        alias="trj",
        timestamp_col="captured_at_utc",
        kickoff_col="tg.kickoff_utc",
    )
    dow_expr = "date_part('dow', timezone('America/New_York', trj.captured_at_utc))"
    return f"""
        SELECT tg.game_id, tg.team, trj.gsis_id, true AS has_trajectory_snapshots,
               arg_max(trj.practice_status, (trj.captured_at_utc, trj.practice_status))
                   FILTER (WHERE {dow_expr} = 3 AND trj.practice_status IS NOT NULL) AS wednesday_practice_status,
               arg_max(trj.practice_status, (trj.captured_at_utc, trj.practice_status))
                   FILTER (WHERE {dow_expr} = 4 AND trj.practice_status IS NOT NULL) AS thursday_practice_status,
               arg_max(trj.practice_status, (trj.captured_at_utc, trj.practice_status))
                   FILTER (WHERE {dow_expr} = 5 AND trj.practice_status IS NOT NULL) AS friday_practice_status,
               {traj_status_abbr_expr} AS traj_status_description_abbr
        FROM read_parquet([{paths_sql}], union_by_name=true) trj
        JOIN team_games tg ON tg.season = CAST(trj.season AS INTEGER) AND tg.week = CAST(trj.week AS INTEGER) AND tg.team = trj.team
        WHERE trj.gsis_id IS NOT NULL AND {causal_pred}
        GROUP BY tg.game_id, tg.team, trj.gsis_id
    """


def _injury_category_sql(report_inj_expr: str, practice_inj_expr: str) -> str:
    txt = f"lower(coalesce({report_inj_expr}, {practice_inj_expr}, ''))"
    return (
        f"CASE WHEN {txt} = '' THEN 'none' "
        f"WHEN {txt} LIKE '%resting%' OR {txt} LIKE '%illness%' OR {txt} LIKE '%personal%' OR {txt} LIKE '%not injury related%' OR {txt} LIKE '%covid%' OR {txt} LIKE '%veteran%' THEN 'illness_rest' "
        f"WHEN {txt} LIKE '%concussion%' OR {txt} LIKE '%head%' THEN 'concussion' "
        f"WHEN {txt} LIKE '%hamstring%' OR {txt} LIKE '%groin%' OR {txt} LIKE '%calf%' OR {txt} LIKE '%quad%' OR {txt} LIKE '%thigh%' OR {txt} LIKE '%hip%' OR {txt} LIKE '%glute%' OR {txt} LIKE '%adductor%' OR {txt} LIKE '%shin%' THEN 'soft_tissue_lower' "
        f"WHEN {txt} LIKE '%knee%' OR {txt} LIKE '%ankle%' OR {txt} LIKE '%foot%' OR {txt} LIKE '%toe%' OR {txt} LIKE '%achilles%' OR {txt} LIKE '%heel%' OR {txt} LIKE '%fibula%' OR {txt} LIKE '%tibia%' THEN 'joint_lower' "
        f"WHEN {txt} LIKE '%shoulder%' OR {txt} LIKE '%rib%' OR {txt} LIKE '%back%' OR {txt} LIKE '%hand%' OR {txt} LIKE '%wrist%' OR {txt} LIKE '%finger%' OR {txt} LIKE '%thumb%' OR {txt} LIKE '%elbow%' OR {txt} LIKE '%arm%' OR {txt} LIKE '%neck%' OR {txt} LIKE '%chest%' OR {txt} LIKE '%pectoral%' OR {txt} LIKE '%oblique%' OR {txt} LIKE '%abdomen%' OR {txt} LIKE '%clavicle%' OR {txt} LIKE '%collarbone%' OR {txt} LIKE '%bicep%' OR {txt} LIKE '%tricep%' THEN 'upper_body' "
        f"ELSE 'other' END"
    )


def _practice_level_sql(status_expr: str) -> str:
    txt = f"lower(coalesce({status_expr}, ''))"
    return (
        f"CASE WHEN {txt} = '' THEN CAST(NULL AS INTEGER) "
        f"WHEN {txt} LIKE '%did not participate%' OR {txt} = 'dnp' THEN 0 "
        f"WHEN {txt} LIKE '%limited%' OR {txt} = 'lp' THEN 1 "
        f"WHEN {txt} LIKE '%full%' OR {txt} = 'fp' THEN 2 "
        f"ELSE CAST(NULL AS INTEGER) END"
    )


def _write_feature_parquet(connection: duckdb.DuckDBPyConnection, query: str, dest_path: Path) -> int:
    # DuckDB's default thread count can exhaust a 2 GB memory_limit; <= 4 threads stays bounded (docs/DATA_VERIFICATION.md 3.4).
    budget_threads = duckdb_thread_limit()
    connection.execute(f"SET threads = {4 if budget_threads is None else min(4, budget_threads)}")
    return write_cleaned_text_parquet(connection, query, dest_path, compression=_FEATURE_PARQUET_COMPRESSION.get())


def _require_core_inputs(lake: LakeStore) -> None:
    if missing := [
        s.name for s in CORE_TABLE_SPECS if s.name in _CORE_TABLES_READ and not s.list_files(lake.silver_nfl_dir)
    ]:
        raise FeaturesBuildFailed(
            [f"missing silver/nfl table(s) needed to build features: {', '.join(missing)}; run silver build nfl first"]
        )


def _register_core_views(connection: duckdb.DuckDBPyConnection, core_dir: Path) -> None:
    connection.execute("CREATE SCHEMA IF NOT EXISTS core")
    for spec in CORE_TABLE_SPECS:
        if spec.name in _CORE_TABLES_READ:
            union_opt = ", union_by_name=true" if spec.partitioned else ""
            connection.execute(
                f"CREATE OR REPLACE VIEW core.{spec.name} AS SELECT * FROM read_parquet('{sql_path(spec.parquet_glob(core_dir))}'{union_opt})"
            )


def _hash_core_inputs(lake: LakeStore) -> dict[str, str]:
    return {
        lake.relative_posix_path(fp): compute_file_sha256(fp)
        for spec in CORE_TABLE_SPECS
        if spec.name in _CORE_TABLES_READ
        for fp in spec.list_files(lake.silver_nfl_dir)
    }


def features_was_built_by_this_code(features_state: FeaturesState) -> bool:
    return (
        features_state.code_sha256 == hash_features_code()
        and features_state.draftkings_sha256 == compute_file_sha256(DEFAULT_DRAFTKINGS_PATH)
    )


def _solve_causal_ridge_sos(
    off_idx: np.ndarray,
    def_idx: np.ndarray,
    is_home: np.ndarray,
    y: np.ndarray,
    weights: np.ndarray,
    n_teams: int,
    *,
    lam_team: float = 5.0,
    lam_hfa: float = 10.0,
) -> tuple[float, np.ndarray, np.ndarray]:
    w_sum = float(np.sum(weights))
    mu = float(np.dot(weights, y) / w_sum)
    r = y - mu
    h = is_home - 0.5
    dim = 2 * n_teams + 1
    mat = np.zeros((dim, dim), dtype=np.float64)
    rhs = np.zeros(dim, dtype=np.float64)
    off_pos = off_idx
    def_pos = n_teams + def_idx
    hfa_pos = 2 * n_teams

    np.add.at(mat, (off_pos, off_pos), weights)
    np.add.at(mat, (def_pos, def_pos), weights)
    np.add.at(mat, (off_pos, def_pos), weights)
    np.add.at(mat, (def_pos, off_pos), weights)
    wh = weights * h
    np.add.at(mat, (off_pos, hfa_pos), wh)
    np.add.at(mat, (hfa_pos, off_pos), wh)
    np.add.at(mat, (def_pos, hfa_pos), wh)
    np.add.at(mat, (hfa_pos, def_pos), wh)
    mat[hfa_pos, hfa_pos] += float(np.dot(weights, h * h)) + lam_hfa
    diag_idx = np.arange(2 * n_teams, dtype=np.intp)
    mat[diag_idx, diag_idx] += lam_team

    wr = weights * r
    np.add.at(rhs, off_pos, wr)
    np.add.at(rhs, def_pos, wr)
    rhs[hfa_pos] = float(np.dot(wh, r))

    theta = np.linalg.solve(mat, rhs)
    return mu, theta[:n_teams], theta[n_teams : 2 * n_teams]


def _register_causal_sos_ratings_table(connection: duckdb.DuckDBPyConnection) -> None:
    sched_rows = connection.sql(
        f"""
        SELECT game_id, CAST(season AS INTEGER) AS season, CAST(week AS INTEGER) AS week,
               kickoff_utc, home_team, away_team
        FROM core.game
        WHERE season >= {_LOOKBACK_MIN_SEASON}
        ORDER BY season, week, kickoff_utc, game_id
        """
    ).fetchall()
    played_rows = connection.sql(
        f"""
        WITH team_games AS ({_TEAM_GAMES_SQL}),
        play_off AS (
            SELECT pl.game_id, pl.posteam AS team,
                   avg(pl.epa ORDER BY pl.play_id) FILTER (WHERE pl.play_type IN ('pass', 'run')) AS off_epa,
                   sum(pl.qb_epa ORDER BY pl.play_id) FILTER (WHERE {_QB_DROPBACK_SQL})
                       / NULLIF(CAST(count(*) FILTER (WHERE {_QB_DROPBACK_SQL}) AS DOUBLE), 0.0) AS off_pass_epa,
                   CAST(count(*) FILTER (WHERE pl.play_type = 'pass' AND pl.wp BETWEEN 0.20 AND 0.80 AND CAST(pl.qtr AS INTEGER) <= 3) AS DOUBLE)
                       / NULLIF(CAST(count(*) FILTER (WHERE pl.play_type IN ('pass', 'run') AND pl.wp BETWEEN 0.20 AND 0.80 AND CAST(pl.qtr AS INTEGER) <= 3) AS DOUBLE), 0.0) AS neutral_pass_rate,
                   CAST(count(*) FILTER (WHERE {_QB_DROPBACK_SQL}) AS DOUBLE)
                       / NULLIF(CAST(count(*) FILTER (WHERE pl.play_type IN ('pass', 'run')) AS DOUBLE), 0.0) AS all_pass_rate
            FROM core.play pl
            WHERE pl.season >= {_LOOKBACK_MIN_SEASON} AND pl.posteam IS NOT NULL AND {_NOT_A_TWO_POINT_TRY_SQL}
            GROUP BY pl.game_id, pl.posteam
        )
        SELECT tg.season, tg.week, tg.kickoff_utc, tg.game_id, tg.team, tg.opponent,
               CASE WHEN tg.is_designated_home THEN 1.0 ELSE 0.0 END AS is_home,
               po.off_epa,
               po.off_pass_epa,
               CAST(coalesce(opp_ts.points_allowed_excluding_offense, ts.points_scored) AS DOUBLE) AS off_points,
               coalesce(po.neutral_pass_rate, po.all_pass_rate) AS off_pass_rate,
               CAST(coalesce(ts.sacks_suffered, 0) AS DOUBLE)
                   / NULLIF(CAST(coalesce(ts.attempts, 0) + coalesce(ts.sacks_suffered, 0) AS DOUBLE), 0.0) AS off_sack_rate
        FROM team_games tg
        JOIN core.team_game ts ON ts.game_id = tg.game_id AND ts.team = tg.team
        LEFT JOIN core.team_game opp_ts ON opp_ts.game_id = tg.game_id AND opp_ts.team = tg.opponent
        LEFT JOIN play_off po ON po.game_id = tg.game_id AND po.team = tg.team
        WHERE tg.is_played
        ORDER BY tg.kickoff_utc, tg.game_id, tg.team
        """
    ).fetchall()

    week_games: dict[tuple[int, int], list[tuple[str, str, str, datetime]]] = {}
    for game_id, season, week, kickoff_utc, home_team, away_team in sched_rows:
        ko = kickoff_utc.astimezone(UTC) if kickoff_utc.tzinfo else kickoff_utc.replace(tzinfo=UTC)
        week_games.setdefault((int(season), int(week)), []).append((str(game_id), str(home_team), str(away_team), ko))

    n_played = len(played_rows)
    p_season = np.array([int(r[0]) for r in played_rows], dtype=np.int32)
    p_week = np.array([int(r[1]) for r in played_rows], dtype=np.int32)
    p_ko_ts = np.array(
        [(r[2].astimezone(UTC) if r[2].tzinfo else r[2].replace(tzinfo=UTC)).timestamp() for r in played_rows],
        dtype=np.float64,
    )
    p_team = [str(r[4]) for r in played_rows]
    p_opp = [str(r[5]) for r in played_rows]
    p_home = np.array([float(r[6]) for r in played_rows], dtype=np.float64)
    p_metrics = {
        "epa": np.array([np.nan if r[7] is None else float(r[7]) for r in played_rows], dtype=np.float64),
        "pass_epa": np.array([np.nan if r[8] is None else float(r[8]) for r in played_rows], dtype=np.float64),
        "points": np.array([np.nan if r[9] is None else float(r[9]) for r in played_rows], dtype=np.float64),
        "pass_rate": np.array([np.nan if r[10] is None else float(r[10]) for r in played_rows], dtype=np.float64),
        "sack_rate": np.array([np.nan if r[11] is None else float(r[11]) for r in played_rows], dtype=np.float64),
    }

    def _val(
        solved_map: dict[str, tuple[float, dict[str, float], dict[str, float]] | None],
        m_key: str,
        tm: str,
        *,
        side: str,
        clip: tuple[float, float] | None = None,
    ) -> float | None:
        entry = solved_map[m_key]
        if entry is None:
            return None
        mu, off_d, def_d = entry
        raw = mu + (off_d.get(tm, 0.0) if side == "off" else def_d.get(tm, 0.0))
        if clip is not None:
            raw = min(clip[1], max(clip[0], raw))
        return float(raw)

    def _delta(
        solved_map: dict[str, tuple[float, dict[str, float], dict[str, float]] | None],
        m_key: str,
        tm: str,
        *,
        side: str,
    ) -> float | None:
        entry = solved_map[m_key]
        if entry is None:
            return None
        _, off_d, def_d = entry
        return float(off_d.get(tm, 0.0) if side == "off" else def_d.get(tm, 0.0))

    out_rows: list[tuple[Any, ...]] = []
    for (season, week), games_in_week in sorted(week_games.items()):
        week_first_ts = min(item[3].timestamp() for item in games_in_week)
        if n_played > 0:
            base_causal = ((p_season < season) | ((p_season == season) & (p_week < week))) & (p_ko_ts < week_first_ts)
            avail_seasons = np.unique(p_season[base_causal])
            if len(avail_seasons) > 0:
                prior_seasons = avail_seasons[avail_seasons < season]
                min_keep_season = int(prior_seasons[-2]) if len(prior_seasons) >= 2 else int(avail_seasons[0])
                prior_idx = np.flatnonzero(base_causal & (p_season >= min_keep_season))
            else:
                prior_idx = np.empty(0, dtype=np.intp)
        else:
            prior_idx = np.empty(0, dtype=np.intp)

        solved: dict[str, tuple[float, dict[str, float], dict[str, float]] | None] = {}
        if len(prior_idx) >= 2:
            teams_prior = sorted({p_team[i] for i in prior_idx} | {p_opp[i] for i in prior_idx})
            t_map = {tm: idx for idx, tm in enumerate(teams_prior)}
            n_tm = len(teams_prior)
            off_i = np.array([t_map[p_team[i]] for i in prior_idx], dtype=np.intp)
            def_i = np.array([t_map[p_opp[i]] for i in prior_idx], dtype=np.intp)
            h_sub = p_home[prior_idx]
            s_gap = (season - p_season[prior_idx]).astype(np.float64)
            w_gap = np.maximum(1.0, 18.0 * s_gap + (week - p_week[prior_idx]).astype(np.float64))
            base_w = np.power(0.5, w_gap / 10.0) * np.power(0.55, s_gap)
            for m_key, m_arr in p_metrics.items():
                y_sub = m_arr[prior_idx]
                fin = np.isfinite(y_sub)
                if int(np.sum(fin)) < 2:
                    solved[m_key] = None
                    continue
                mu, off_e, def_e = _solve_causal_ridge_sos(
                    off_i[fin], def_i[fin], h_sub[fin], y_sub[fin], base_w[fin], n_tm
                )
                solved[m_key] = (
                    mu,
                    {tm: float(off_e[idx]) for tm, idx in t_map.items()},
                    {tm: float(def_e[idx]) for tm, idx in t_map.items()},
                )
        else:
            for m_key in p_metrics:
                solved[m_key] = None

        for game_id, home_team, away_team, _ in games_in_week:
            for tm in (home_team, away_team):
                out_rows.append(
                    (
                        game_id,
                        tm,
                        _val(solved, "epa", tm, side="off"),
                        _val(solved, "epa", tm, side="def"),
                        _val(solved, "pass_epa", tm, side="off"),
                        _val(solved, "pass_epa", tm, side="def"),
                        _delta(solved, "pass_epa", tm, side="def"),
                        _val(solved, "points", tm, side="off", clip=(0.0, 60.0)),
                        _val(solved, "points", tm, side="def", clip=(0.0, 60.0)),
                        _val(solved, "pass_rate", tm, side="off", clip=(0.0, 1.0)),
                        _val(solved, "sack_rate", tm, side="off", clip=(0.0, 1.0)),
                        _val(solved, "sack_rate", tm, side="def", clip=(0.0, 1.0)),
                    )
                )

    connection.execute(
        """
        CREATE OR REPLACE TEMP TABLE causal_sos_ratings (
            game_id VARCHAR,
            team VARCHAR,
            schedule_adjusted_offense_epa_per_play_ewma DOUBLE,
            schedule_adjusted_defense_epa_per_play_allowed_ewma DOUBLE,
            schedule_adjusted_offense_pass_epa_per_dropback_ewma DOUBLE,
            schedule_adjusted_defense_pass_epa_allowed_per_dropback_ewma DOUBLE,
            def_pass_epa_delta DOUBLE,
            schedule_adjusted_offense_points_ewma DOUBLE,
            schedule_adjusted_defense_points_allowed_ewma DOUBLE,
            schedule_adjusted_offense_pass_rate_ewma DOUBLE,
            schedule_adjusted_offense_sack_rate_ewma DOUBLE,
            schedule_adjusted_defense_sack_rate_forced_ewma DOUBLE
        )
        """
    )
    if out_rows:
        connection.executemany(
            "INSERT INTO causal_sos_ratings VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            out_rows,
        )


def _build_team_game_features_table(
    connection: duckdb.DuckDBPyConnection, core_dir: Path, staged_features_dir: Path
) -> int:
    _register_core_views(connection, core_dir)
    _register_game_weather_table(connection, _resolve_lake_root(core_dir))
    _register_causal_sos_ratings_table(connection)
    register_draftkings_macros(connection)
    play_cols = set(connection.sql("SELECT * FROM core.play LIMIT 0").columns)
    pg_cols = set(connection.sql("SELECT * FROM core.player_game LIMIT 0").columns)
    pwa_cols = set(connection.sql("SELECT * FROM core.player_week_availability LIMIT 0").columns)
    has_tempo = {"game_seconds_remaining", "fixed_drive"}.issubset(play_cols)
    has_qb_hit = "qb_hit" in play_cols
    has_ftn_pa = "ftn_is_play_action" in play_cols
    has_ftn_motion = "ftn_is_motion" in play_cols
    has_ftn_nh = "ftn_is_no_huddle" in play_cols
    has_ftn_qfs = "ftn_is_qb_fault_sack" in play_cols
    has_pfr_mt = {"pfr_def_missed_tackles", "pfr_def_tackles_combined"}.issubset(pg_cols)
    has_gameday = {"gameday_status", "gameday_status_captured_utc"}.issubset(pwa_cols)
    gameday_inactive_cond = (
        "(coalesce(av.gameday_status, '') = 'INACTIVE' AND av.gameday_status_captured_utc IS NOT NULL "
        "AND av.gameday_status_captured_utc < sched.kickoff_utc)"
        if has_gameday
        else "false"
    )
    ol_pos_sql = ", ".join(f"'{p}'" for p in _OL_DEPTH_POSITIONS)
    dl_pos_sql = ", ".join(f"'{p}'" for p in _DL_EDGE_DEPTH_POSITIONS)
    cb_pos_sql = ", ".join(f"'{p}'" for p in _CB_DEPTH_POSITIONS)
    tempo_expr = (
        "lag(CAST(pl.game_seconds_remaining AS DOUBLE)) OVER "
        "(PARTITION BY pl.game_id, pl.posteam, pl.fixed_drive, CAST(pl.qtr AS INTEGER) ORDER BY pl.play_id) "
        "- CAST(pl.game_seconds_remaining AS DOUBLE)"
        if has_tempo
        else "CAST(NULL AS DOUBLE)"
    )
    qb_hit_select = (
        f"sum(CASE WHEN coalesce(pl.qb_hit, 0) > 0 THEN 1.0 ELSE 0.0 END ORDER BY pl.play_id) "
        f"FILTER (WHERE {_QB_DROPBACK_SQL}) AS off_qb_hits_suffered"
        if has_qb_hit
        else "CAST(NULL AS DOUBLE) AS off_qb_hits_suffered"
    )
    off_ftn_pa_select = (
        f"CASE WHEN count(*) FILTER (WHERE {_QB_DROPBACK_SQL} AND pl.ftn_is_play_action IS NOT NULL) > 0 "
        f"THEN CAST(count(*) FILTER (WHERE {_QB_DROPBACK_SQL} AND pl.ftn_is_play_action) AS DOUBLE) END AS off_ftn_play_action_plays, "
        f"CAST(count(*) FILTER (WHERE {_QB_DROPBACK_SQL} AND pl.ftn_is_play_action IS NOT NULL) AS DOUBLE) AS off_ftn_play_action_dropbacks"
        if has_ftn_pa
        else "CAST(NULL AS DOUBLE) AS off_ftn_play_action_plays, 0.0 AS off_ftn_play_action_dropbacks"
    )
    off_ftn_mot_select = (
        "CASE WHEN count(*) FILTER (WHERE pl.play_type IN ('pass', 'run') AND pl.ftn_is_motion IS NOT NULL) > 0 "
        "THEN CAST(count(*) FILTER (WHERE pl.play_type IN ('pass', 'run') AND pl.ftn_is_motion) AS DOUBLE) END AS off_ftn_motion_plays, "
        "CAST(count(*) FILTER (WHERE pl.play_type IN ('pass', 'run') AND pl.ftn_is_motion IS NOT NULL) AS DOUBLE) AS off_ftn_motion_scrimmage_plays"
        if has_ftn_motion
        else "CAST(NULL AS DOUBLE) AS off_ftn_motion_plays, 0.0 AS off_ftn_motion_scrimmage_plays"
    )
    off_ftn_nh_select = (
        "CASE WHEN count(*) FILTER (WHERE pl.play_type IN ('pass', 'run') AND pl.ftn_is_no_huddle IS NOT NULL) > 0 "
        "THEN CAST(count(*) FILTER (WHERE pl.play_type IN ('pass', 'run') AND pl.ftn_is_no_huddle) AS DOUBLE) END AS off_ftn_no_huddle_plays, "
        "CAST(count(*) FILTER (WHERE pl.play_type IN ('pass', 'run') AND pl.ftn_is_no_huddle IS NOT NULL) AS DOUBLE) AS off_ftn_no_huddle_scrimmage_plays"
        if has_ftn_nh
        else "CAST(NULL AS DOUBLE) AS off_ftn_no_huddle_plays, 0.0 AS off_ftn_no_huddle_scrimmage_plays"
    )
    off_ftn_qfs_select = (
        f"CASE WHEN count(*) FILTER (WHERE {_QB_DROPBACK_SQL} AND pl.ftn_is_qb_fault_sack IS NOT NULL) > 0 "
        f"THEN CAST(count(*) FILTER (WHERE {_QB_DROPBACK_SQL} AND pl.ftn_is_qb_fault_sack) AS DOUBLE) END AS off_ftn_qb_fault_sacks, "
        f"CAST(count(*) FILTER (WHERE {_QB_DROPBACK_SQL} AND pl.ftn_is_qb_fault_sack IS NOT NULL) AS DOUBLE) AS off_ftn_qb_fault_sack_dropbacks"
        if has_ftn_qfs
        else "CAST(NULL AS DOUBLE) AS off_ftn_qb_fault_sacks, 0.0 AS off_ftn_qb_fault_sack_dropbacks"
    )
    def_pfr_mt_select = (
        "CASE WHEN count(pg.pfr_def_missed_tackles) FILTER (WHERE pg.pfr_def_tackles_combined IS NOT NULL) > 0 "
        "THEN sum(CAST(greatest(coalesce(pg.pfr_def_missed_tackles, 0), 0) AS DOUBLE) ORDER BY pg.gsis_id) "
        "FILTER (WHERE pg.pfr_def_missed_tackles IS NOT NULL AND pg.pfr_def_tackles_combined IS NOT NULL) END AS def_pfr_missed_tackles, "
        "CASE WHEN count(pg.pfr_def_missed_tackles) FILTER (WHERE pg.pfr_def_tackles_combined IS NOT NULL) > 0 "
        "THEN sum(CAST(greatest(coalesce(pg.pfr_def_tackles_combined, 0), 0) + greatest(coalesce(pg.pfr_def_missed_tackles, 0), 0) AS DOUBLE) ORDER BY pg.gsis_id) "
        "FILTER (WHERE pg.pfr_def_missed_tackles IS NOT NULL AND pg.pfr_def_tackles_combined IS NOT NULL) END AS def_pfr_tackle_attempts"
        if has_pfr_mt
        else "CAST(NULL AS DOUBLE) AS def_pfr_missed_tackles, CAST(NULL AS DOUBLE) AS def_pfr_tackle_attempts"
    )
    qb_cand = _depth_chart_listing_is_candidate_sql(listing="listing", season="listing.season", week="listing.week")
    allowed_names = split_names(
        "qb_draftkings_points_allowed rb_draftkings_points_allowed rb_rushing_yards_allowed rb_targets_allowed "
        "wr_draftkings_points_allowed wr_targets_allowed te_draftkings_points_allowed te_targets_allowed"
    )
    allowed_selects = ", ".join(f"coalesce(allowed.{c}, 0.0) AS def_{c}" for c in allowed_names)
    oc_cols = ", ".join(
        f"oc.{c} AS opponent_{c}"
        for c in split_names(
            "off_plays_per_game_l8 off_neutral_seconds_per_play_l8 off_dropbacks_per_game_l8 "
            "off_sack_rate_suffered_l8 off_qb_hit_rate_l8 off_interception_rate_thrown_l8 "
            "off_turnovers_per_game_l8 off_points_per_game_l8 off_epa_per_play_l8 "
            "off_pass_epa_per_dropback_l8 off_rush_epa_per_carry_l8 "
            "is_projected_qb_change projected_qb_pass_epa_per_dropback_l8 "
            "projected_qb_schedule_adjusted_pass_epa_per_dropback_l8 "
            "projected_qb_sack_rate_l8 projected_qb_interception_rate_l8 "
            "ol_starters_out_or_doubtful_count is_same_head_coach_as_prior_season "
            "schedule_adjusted_offense_epa_per_play_ewma schedule_adjusted_defense_epa_per_play_allowed_ewma "
            "schedule_adjusted_offense_pass_epa_per_dropback_ewma schedule_adjusted_defense_pass_epa_allowed_per_dropback_ewma "
            "schedule_adjusted_offense_points_ewma schedule_adjusted_defense_points_allowed_ewma "
            "schedule_adjusted_offense_pass_rate_ewma schedule_adjusted_offense_sack_rate_ewma "
            "schedule_adjusted_defense_sack_rate_forced_ewma "
            "off_ftn_play_action_rate_l8 off_ftn_qb_fault_sack_rate_l8 "
            "def_draftkings_dst_points_per_game_l8 def_points_allowed_excluding_offense_per_game_l8 "
            "def_sacks_per_game_l8 def_sack_rate_forced_l8 def_interceptions_per_game_l8 "
            "def_fumble_recoveries_per_game_l8 def_takeaways_per_game_l8 def_epa_per_play_allowed_l8 "
            "def_pass_epa_allowed_per_dropback_l8 def_rush_epa_allowed_per_carry_l8 "
            "def_redzone_td_rate_allowed_l8 def_pass_rate_over_expected_faced_l8 "
            "def_pfr_linebacker_safety_yards_allowed_l8 def_ftn_blitz_rate_l8 "
            "def_ftn_box_defenders_l8 def_pfr_pressure_rate_l8 def_pfr_missed_tackle_rate_l8"
        )
    )
    dst_real = ", ".join(
        f"CASE WHEN tc.is_played THEN CAST(ts.{s} AS DOUBLE) END AS realized_dst_{o}"
        for s, o in (
            ("team_def_sacks", "sacks"),
            ("def_interceptions", "interceptions"),
            ("fumble_recovery_opp", "fumble_recoveries"),
            ("def_safeties", "safeties"),
        )
    )
    query = f"""
        WITH team_games AS ({_TEAM_GAMES_SQL}),
        roster_team_weeks AS ({_ROSTER_TEAM_WEEKS_SQL}), rostered_games AS ({_GAMES_WITH_BOTH_WEEKLY_ROSTERS_SQL}),
        depth_chart_quarterbacks AS (
            SELECT listing.game_id, listing.team, listing.gsis_id, min(listing.depth_rank) AS best_rank, availability.roster_status, availability.report_status
            FROM core.game_depth_chart listing
            LEFT JOIN core.player_week_availability availability
              ON availability.season = listing.season AND availability.week = listing.week AND availability.team = listing.team AND availability.gsis_id = listing.gsis_id
            WHERE listing.formation = 'Offense' AND listing.depth_position = 'QB' AND listing.gsis_id IS NOT NULL AND {qb_cand}
            GROUP BY listing.game_id, listing.team, listing.gsis_id, availability.roster_status, availability.report_status
        ),
        projected_qb_by_game AS (
            SELECT game_id, team, arg_min(gsis_id, (
                CASE WHEN coalesce(report_status, '') IN ('Out', 'Doubtful') THEN 2 WHEN roster_status IS NOT NULL AND roster_status NOT IN ('ACT', 'INA') THEN 3 ELSE 1 END,
                best_rank, gsis_id
            )) AS projected_starting_qb_id FROM depth_chart_quarterbacks GROUP BY game_id, team
        ),
        starter_out_counts_by_team AS (
            SELECT game_id, team,
                   CAST(count(*) FILTER (WHERE unit_group = 'OL' AND is_out_or_doubtful) AS INTEGER) AS ol_starters_out_or_doubtful_count,
                   CAST(count(*) FILTER (WHERE unit_group = 'DL' AND is_out_or_doubtful) AS INTEGER) AS edge_or_dl_starters_out_count,
                   CAST(count(*) FILTER (WHERE unit_group = 'CB' AND is_out_or_doubtful) AS INTEGER) AS cb_starters_out_count
            FROM (
                SELECT sched.game_id, sched.team, listing.gsis_id,
                       CASE WHEN listing.formation = 'Offense' AND listing.depth_position IN ({ol_pos_sql}) THEN 'OL'
                            WHEN listing.formation = 'Defense' AND listing.depth_position IN ({dl_pos_sql}) THEN 'DL'
                            WHEN listing.formation = 'Defense' AND listing.depth_position IN ({cb_pos_sql}) THEN 'CB' END AS unit_group,
                       bool_or(coalesce(av.report_status, '') IN ('Out', 'Doubtful') OR {gameday_inactive_cond}) AS is_out_or_doubtful
                FROM team_games sched
                JOIN core.game_depth_chart listing ON listing.game_id = sched.game_id AND listing.team = sched.team
                LEFT JOIN core.player_week_availability av
                  ON av.season = sched.season AND av.week = sched.week AND av.team = sched.team AND av.gsis_id = listing.gsis_id
                WHERE listing.gsis_id IS NOT NULL AND listing.depth_rank = 1
                  AND (
                      (listing.formation = 'Offense' AND listing.depth_position IN ({ol_pos_sql}))
                      OR (listing.formation = 'Defense' AND listing.depth_position IN ({dl_pos_sql}, {cb_pos_sql}))
                  )
                GROUP BY sched.game_id, sched.team, listing.gsis_id, unit_group
            )
            GROUP BY game_id, team
        ),
        team_week_injury_reports AS (
            SELECT season, week, team, bool_or(report_status IN ('Out', 'Doubtful', 'Questionable')) AS has_game_statuses
            FROM core.player_week_availability GROUP BY season, week, team
        ),
        dropbacks_by_passer AS ({_DROPBACKS_BY_PASSER_SQL}),
        qb_played_history AS (
            SELECT pg.gsis_id, sched.kickoff_utc, pg.game_id, coalesce(passer.dropbacks, 0.0) AS dropbacks,
                   CAST(coalesce(pg.attempts, 0) AS DOUBLE) AS attempts, CAST(coalesce(pg.sacks_suffered, 0) AS DOUBLE) AS sacks_suffered,
                   CAST(coalesce(pg.passing_interceptions, 0) AS DOUBLE) AS interceptions, passer.qb_epa AS passing_epa,
                   CASE WHEN passer.qb_epa IS NOT NULL THEN passer.qb_epa - coalesce(passer.dropbacks, 0.0) * coalesce(opp_sos.def_pass_epa_delta, 0.0) END AS sos_adjusted_passing_epa,
                   CAST(coalesce(pg.rushing_yards, 0) AS DOUBLE) AS rushing_yards,
                   (sched.played_actual_qb_id = pg.gsis_id) AS was_starter
            FROM core.player_game pg JOIN team_games sched ON sched.game_id = pg.game_id AND sched.team = pg.team
            LEFT JOIN dropbacks_by_passer passer ON passer.game_id = pg.game_id AND passer.gsis_id = pg.gsis_id
            LEFT JOIN causal_sos_ratings opp_sos ON opp_sos.game_id = pg.game_id AND opp_sos.team = sched.opponent
            WHERE sched.is_played AND (pg.roster_position = 'QB' OR coalesce(pg.attempts, 0) > 0)
        ),
        qb_rolling AS (
            SELECT gsis_id, kickoff_utc, CAST(sum(CASE WHEN was_starter THEN 1 ELSE 0 END) OVER w16 AS INTEGER) AS prior_starts_l16,
                   sum(passing_epa) OVER w8 / NULLIF(sum(CASE WHEN passing_epa IS NOT NULL THEN dropbacks ELSE 0 END) OVER w8, 0) AS pass_epa_per_dropback_l8,
                   sum(sos_adjusted_passing_epa) OVER w8 / NULLIF(sum(CASE WHEN sos_adjusted_passing_epa IS NOT NULL THEN dropbacks ELSE 0 END) OVER w8, 0) AS schedule_adjusted_pass_epa_per_dropback_l8,
                   avg(rushing_yards) OVER w8 AS rush_yards_per_game_l8,
                   sum(sacks_suffered) OVER w8 / NULLIF(sum(attempts + sacks_suffered) OVER w8, 0) AS sack_rate_l8,
                   sum(interceptions) OVER w8 / NULLIF(sum(attempts) OVER w8, 0) AS interception_rate_l8
            FROM qb_played_history
            WINDOW w8 AS (PARTITION BY gsis_id ORDER BY kickoff_utc, game_id ROWS BETWEEN 7 PRECEDING AND CURRENT ROW),
                   w16 AS (PARTITION BY gsis_id ORDER BY kickoff_utc, game_id ROWS BETWEEN 15 PRECEDING AND CURRENT ROW)
        ),
        team_last_coach_by_season AS (
            SELECT team, season, arg_max(head_coach, (kickoff_utc, game_id)) AS last_head_coach
            FROM team_games
            WHERE is_played AND head_coach IS NOT NULL
            GROUP BY team, season
        ),
        play_with_tempo AS (
            SELECT pl.*, {tempo_expr} AS seconds_elapsed
            FROM core.play pl
            WHERE pl.season >= {_LOOKBACK_MIN_SEASON} AND pl.posteam IS NOT NULL AND {_NOT_A_TWO_POINT_TRY_SQL}
        ),
        offense_play_totals AS (
            SELECT pl.game_id, pl.posteam AS team,
                   CAST(count(*) FILTER (WHERE pl.play_type IN ('pass', 'run')) AS DOUBLE) AS scrimmage_plays,
                   CAST(count(*) FILTER (WHERE pl.play_type = 'pass' AND pl.wp BETWEEN 0.20 AND 0.80 AND CAST(pl.qtr AS INTEGER) <= 3) AS DOUBLE) AS neutral_pass_plays,
                   CAST(count(*) FILTER (WHERE pl.play_type IN ('pass', 'run') AND pl.wp BETWEEN 0.20 AND 0.80 AND CAST(pl.qtr AS INTEGER) <= 3) AS DOUBLE) AS neutral_scrimmage_plays,
                   sum(pl.seconds_elapsed ORDER BY pl.play_id) FILTER (WHERE pl.play_type IN ('pass', 'run') AND pl.wp BETWEEN 0.20 AND 0.80 AND CAST(pl.qtr AS INTEGER) <= 3 AND pl.seconds_elapsed BETWEEN 1.0 AND 60.0) AS neutral_seconds_elapsed,
                   CAST(count(*) FILTER (WHERE pl.play_type IN ('pass', 'run') AND pl.wp BETWEEN 0.20 AND 0.80 AND CAST(pl.qtr AS INTEGER) <= 3 AND pl.seconds_elapsed BETWEEN 1.0 AND 60.0) AS DOUBLE) AS neutral_timed_plays,
                   sum(pl."pass" - pl.xpass ORDER BY pl.play_id) FILTER (WHERE pl.play_type IN ('pass', 'run')) AS pass_over_expected,
                   CAST(count(pl."pass" - pl.xpass) FILTER (WHERE pl.play_type IN ('pass', 'run')) AS DOUBLE) AS pass_expected_plays,
                   CAST(count(*) FILTER (WHERE {_QB_DROPBACK_SQL}) AS DOUBLE) AS dropbacks,
                   sum(pl.qb_epa ORDER BY pl.play_id) FILTER (WHERE {_QB_DROPBACK_SQL}) AS dropback_qb_epa,
                   {qb_hit_select},
                   CAST(count(*) FILTER (WHERE pl.play_type IN ('pass', 'run') AND pl.yardline_100 <= 20) AS DOUBLE) AS redzone_plays,
                   CAST(count(*) FILTER (WHERE pl.play_type IN ('pass', 'run') AND pl.yardline_100 <= 5) AS DOUBLE) AS goalline_plays,
                   CAST(count(*) FILTER (WHERE pl.play_type IN ('pass', 'run') AND pl.yardline_100 <= 20 AND coalesce(CAST(pl.touchdown AS INTEGER), 0) = 1) AS DOUBLE) AS redzone_tds,
                   avg(pl.epa ORDER BY pl.play_id) FILTER (WHERE pl.play_type IN ('pass', 'run')) AS epa_per_play,
                   {off_ftn_pa_select},
                   {off_ftn_mot_select},
                   {off_ftn_nh_select},
                   {off_ftn_qfs_select}
            FROM play_with_tempo pl
            GROUP BY pl.game_id, pl.posteam
        ),
        defense_ftn_totals AS (
            SELECT pl.game_id, pl.defteam AS team,
                   CASE WHEN count(*) FILTER (WHERE {_QB_DROPBACK_SQL} AND pl.ftn_n_blitzers BETWEEN 0 AND 7) > 0
                        THEN CAST(count(*) FILTER (WHERE {_QB_DROPBACK_SQL} AND pl.ftn_n_blitzers BETWEEN 1 AND 7) AS DOUBLE) END AS def_ftn_blitz_plays,
                   CAST(count(*) FILTER (WHERE {_QB_DROPBACK_SQL} AND pl.ftn_n_blitzers BETWEEN 0 AND 7) AS DOUBLE) AS def_ftn_blitz_dropbacks,
                   sum(CAST(pl.ftn_n_defense_box AS DOUBLE) ORDER BY pl.play_id) FILTER (WHERE pl.play_type IN ('pass', 'run') AND pl.ftn_n_defense_box BETWEEN 4 AND 11) AS def_ftn_box_sum,
                   CAST(count(*) FILTER (WHERE pl.play_type IN ('pass', 'run') AND pl.ftn_n_defense_box BETWEEN 4 AND 11) AS DOUBLE) AS def_ftn_box_plays
            FROM core.play pl
            WHERE pl.season >= {_LOOKBACK_MIN_SEASON} AND pl.defteam IS NOT NULL AND {_NOT_A_TWO_POINT_TRY_SQL}
            GROUP BY pl.game_id, pl.defteam
        ),
        defense_pfr_totals AS (
            SELECT pg.game_id, pg.team AS def_team,
                   CASE WHEN count(pg.pfr_def_yards_allowed) > 0 THEN coalesce(
                       sum(CAST(pg.pfr_def_yards_allowed AS DOUBLE) ORDER BY pg.gsis_id) FILTER (
                           WHERE pg.roster_position = 'LB'
                              OR pg.snap_count_position IN ('LB', 'ILB', 'OLB', 'MLB', 'S', 'FS', 'SS')
                              OR av.roster_depth_chart_position IN ('LB', 'ILB', 'OLB', 'MLB', 'S', 'FS', 'SS')
                       ), 0.0
                   ) END AS def_pfr_linebacker_safety_yards_allowed,
                   {def_pfr_mt_select}
            FROM core.player_game pg
            LEFT JOIN core.player_week_availability av
              ON av.season = pg.season AND av.week = pg.week AND av.team = pg.team AND av.gsis_id = pg.gsis_id
            WHERE pg.season >= {_LOOKBACK_MIN_SEASON}
            GROUP BY pg.game_id, pg.team
        ),
        defense_pfr_pressures AS (
            SELECT pg.game_id, pg.opponent AS def_team,
                   CASE WHEN count(pg.pfr_pass_times_pressured) > 0
                        THEN sum(CAST(coalesce(pg.pfr_pass_times_pressured, 0) AS DOUBLE) ORDER BY pg.gsis_id) END AS def_pfr_pressures_forced
            FROM core.player_game pg
            WHERE pg.season >= {_LOOKBACK_MIN_SEASON}
            GROUP BY pg.game_id, pg.opponent
        ),
        allowed_by_position AS (
            SELECT game_id, def_team,
                   sum(draftkings_points ORDER BY gsis_id) FILTER (WHERE classic_position = 'QB') AS qb_draftkings_points_allowed,
                   sum(draftkings_points ORDER BY gsis_id) FILTER (WHERE classic_position = 'RB') AS rb_draftkings_points_allowed,
                   sum(rushing_yards) FILTER (WHERE classic_position = 'RB') AS rb_rushing_yards_allowed,
                   sum(targets) FILTER (WHERE classic_position = 'RB') AS rb_targets_allowed,
                   sum(draftkings_points ORDER BY gsis_id) FILTER (WHERE classic_position = 'WR') AS wr_draftkings_points_allowed,
                   sum(targets) FILTER (WHERE classic_position = 'WR') AS wr_targets_allowed,
                   sum(draftkings_points ORDER BY gsis_id) FILTER (WHERE classic_position = 'TE') AS te_draftkings_points_allowed,
                   sum(targets) FILTER (WHERE classic_position = 'TE') AS te_targets_allowed
            FROM (
                SELECT pg.game_id, pg.opponent AS def_team, pg.gsis_id, dk_offense_points_row(pg) AS draftkings_points,
                       CAST(coalesce(pg.rushing_yards, 0) AS DOUBLE) AS rushing_yards, CAST(coalesce(pg.targets, 0) AS DOUBLE) AS targets,
                       coalesce(pg.roster_position, {skill_position_sql("pg.snap_count_position")}) AS classic_position
                FROM core.player_game pg WHERE pg.season >= {_LOOKBACK_MIN_SEASON}
            ) GROUP BY game_id, def_team
        ),
        played_team_stats AS (
            SELECT sched.game_id, sched.team, sched.season, sched.kickoff_utc, sched.played_actual_qb_id,
                   op.scrimmage_plays AS off_plays, op.neutral_pass_plays, op.neutral_scrimmage_plays,
                   op.neutral_seconds_elapsed, op.neutral_timed_plays,
                   op.pass_over_expected, op.pass_expected_plays,
                   op.dropbacks AS off_dropbacks, CAST(coalesce(ts.attempts, 0) + coalesce(ts.sacks_suffered, 0) AS DOUBLE) AS off_attempts_and_sacks,
                   CAST(coalesce(ts.attempts, 0) AS DOUBLE) AS off_attempts, CAST(coalesce(ts.carries, 0) AS DOUBLE) AS off_carries,
                   coalesce(op.redzone_plays, 0.0) AS off_redzone_plays, coalesce(op.goalline_plays, 0.0) AS off_goalline_plays,
                   op.epa_per_play AS off_epa_per_play, op.dropback_qb_epa AS off_pass_epa_sum, ts.rushing_epa AS off_rush_epa_sum,
                   CAST(ts.points_scored AS DOUBLE) AS off_points, CAST(coalesce(ts.sacks_suffered, 0) AS DOUBLE) AS off_sacks_suffered,
                   op.off_qb_hits_suffered,
                   CAST(coalesce(ts.passing_interceptions, 0) AS DOUBLE) AS off_interceptions,
                   CAST(coalesce(ts.passing_interceptions, 0) + coalesce(ts.sack_fumbles_lost, 0) + coalesce(ts.rushing_fumbles_lost, 0) + coalesce(ts.receiving_fumbles_lost, 0) AS DOUBLE) AS off_turnovers,
                   dk_dst_points_row(ts) AS def_draftkings_dst_points, CAST(ts.points_allowed_excluding_offense AS DOUBLE) AS def_points_allowed_excluding_offense,
                   CAST(coalesce(ts.team_def_sacks, 0) AS DOUBLE) AS def_sacks, opp_op.dropbacks AS opp_dropbacks_faced,
                   CAST(coalesce(opp_s.attempts, 0) + coalesce(opp_s.sacks_suffered, 0) AS DOUBLE) AS opp_attempts_and_sacks_faced,
                   CAST(coalesce(ts.def_interceptions, 0) AS DOUBLE) AS def_interceptions, CAST(coalesce(ts.fumble_recovery_opp, 0) AS DOUBLE) AS def_fumble_recoveries,
                   CAST(coalesce(ts.def_interceptions, 0) + coalesce(ts.fumble_recovery_opp, 0) AS DOUBLE) AS def_takeaways,
                   dk_dst_touchdowns_row(ts) + CAST(coalesce(ts.def_safeties, 0) AS DOUBLE) AS def_td_and_safety_events,
                   opp_op.epa_per_play AS def_epa_per_play_allowed, opp_op.dropback_qb_epa AS def_pass_epa_allowed_sum, opp_s.rushing_epa AS def_rush_epa_allowed_sum,
                   CAST(coalesce(opp_s.carries, 0) AS DOUBLE) AS opp_carries_faced, opp_op.redzone_tds AS def_redzone_tds_allowed, opp_op.redzone_plays AS def_redzone_plays_faced,
                   opp_op.pass_over_expected AS def_pass_over_expected_faced, opp_op.pass_expected_plays AS def_pass_expected_plays_faced,
                   dpfr.def_pfr_linebacker_safety_yards_allowed,
                   dpfr.def_pfr_missed_tackles, dpfr.def_pfr_tackle_attempts,
                   op.off_ftn_play_action_plays, op.off_ftn_play_action_dropbacks,
                   op.off_ftn_motion_plays, op.off_ftn_motion_scrimmage_plays,
                   op.off_ftn_no_huddle_plays, op.off_ftn_no_huddle_scrimmage_plays,
                   op.off_ftn_qb_fault_sacks, op.off_ftn_qb_fault_sack_dropbacks,
                   dftn.def_ftn_blitz_plays, dftn.def_ftn_blitz_dropbacks, dftn.def_ftn_box_sum, dftn.def_ftn_box_plays,
                   dpres.def_pfr_pressures_forced,
                   CASE WHEN dpres.def_pfr_pressures_forced IS NOT NULL
                        THEN greatest(coalesce(opp_op.dropbacks, 0.0), dpres.def_pfr_pressures_forced) END AS def_pfr_pressure_dropbacks,
                   {allowed_selects}
            FROM team_games sched
            JOIN core.team_game ts ON ts.game_id = sched.game_id AND ts.team = sched.team
            LEFT JOIN core.team_game opp_s ON opp_s.game_id = sched.game_id AND opp_s.team = sched.opponent
            LEFT JOIN offense_play_totals op ON op.game_id = sched.game_id AND op.team = sched.team
            LEFT JOIN offense_play_totals opp_op ON opp_op.game_id = sched.game_id AND opp_op.team = sched.opponent
            LEFT JOIN defense_ftn_totals dftn ON dftn.game_id = sched.game_id AND dftn.team = sched.team
            LEFT JOIN defense_pfr_totals dpfr ON dpfr.game_id = sched.game_id AND dpfr.def_team = sched.team
            LEFT JOIN defense_pfr_pressures dpres ON dpres.game_id = sched.game_id AND dpres.def_team = sched.team
            LEFT JOIN allowed_by_position allowed ON allowed.game_id = sched.game_id AND allowed.def_team = sched.team
            WHERE sched.is_played
        ),
        team_rolling_cross AS (
            SELECT team, kickoff_utc, played_actual_qb_id AS last_played_qb_id,
                   CAST(count(*) OVER w3 AS INTEGER) AS off_prior_games_l3, CAST(count(*) OVER w8 AS INTEGER) AS off_prior_games_l8,
                   sum(off_pass_epa_sum) OVER w16 / NULLIF(sum(CASE WHEN off_pass_epa_sum IS NOT NULL THEN off_dropbacks ELSE 0 END) OVER w16, 0) AS team_regular_qb_pass_epa_per_dropback_l16,
                   {_rolling_window_selects(_TEAM_WINDOWED_STATS)}
            FROM played_team_stats
            WINDOW w3 AS (PARTITION BY team ORDER BY kickoff_utc, game_id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW),
                   w8 AS (PARTITION BY team ORDER BY kickoff_utc, game_id ROWS BETWEEN 7 PRECEDING AND CURRENT ROW),
                   w16 AS (PARTITION BY team ORDER BY kickoff_utc, game_id ROWS BETWEEN 15 PRECEDING AND CURRENT ROW)
        ),
        team_rolling_season AS (
            SELECT team, season, kickoff_utc, CAST(count(*) OVER ws AS INTEGER) AS off_prior_games_season,
                   {_season_window_selects(_TEAM_WINDOWED_STATS)}
            FROM played_team_stats
            WINDOW ws AS (PARTITION BY team, season ORDER BY kickoff_utc, game_id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
        ),
        own_context AS (
            SELECT sched.game_id, sched.team, sched.opponent, sched.season, sched.week, sched.game_type, sched.kickoff_utc,
                   sched.is_played, sched.is_designated_home, sched.is_neutral_site, sched.is_division_game, sched.roof_type, sched.surface,
                   sched.team_rest_days, sched.opponent_rest_days, sched.rest_days_advantage, sched.is_short_week, sched.is_post_bye,
                   pw.is_dome, pw.temperature_fahrenheit, pw.wind_speed_mph, pw.wind_gust_mph, pw.precipitation_probability,
                   coalesce(tir.has_game_statuses, false) AS injury_report_has_game_statuses,
                   pqb.projected_starting_qb_id,
                   CASE WHEN pqb.projected_starting_qb_id IS NOT NULL AND rw.last_played_qb_id IS NOT NULL THEN pqb.projected_starting_qb_id != rw.last_played_qb_id END AS is_projected_qb_change,
                   coalesce(qh.prior_starts_l16, 0) AS projected_qb_prior_starts_l16,
                   qh.pass_epa_per_dropback_l8 AS projected_qb_pass_epa_per_dropback_l8,
                   qh.schedule_adjusted_pass_epa_per_dropback_l8 AS projected_qb_schedule_adjusted_pass_epa_per_dropback_l8,
                   qh.rush_yards_per_game_l8 AS projected_qb_rush_yards_per_game_l8,
                   qh.sack_rate_l8 AS projected_qb_sack_rate_l8,
                   qh.interception_rate_l8 AS projected_qb_interception_rate_l8,
                   rw.team_regular_qb_pass_epa_per_dropback_l16,
                   (qh.pass_epa_per_dropback_l8 - rw.team_regular_qb_pass_epa_per_dropback_l16) AS team_projected_qb_epa_gap,
                   coalesce(sched.head_coach IS NOT NULL AND prev_coach.last_head_coach = sched.head_coach, false) AS is_same_head_coach_as_prior_season,
                   sos.schedule_adjusted_offense_epa_per_play_ewma,
                   sos.schedule_adjusted_defense_epa_per_play_allowed_ewma,
                   sos.schedule_adjusted_offense_pass_epa_per_dropback_ewma,
                   sos.schedule_adjusted_defense_pass_epa_allowed_per_dropback_ewma,
                   sos.schedule_adjusted_offense_points_ewma,
                   sos.schedule_adjusted_defense_points_allowed_ewma,
                   sos.schedule_adjusted_offense_pass_rate_ewma,
                   sos.schedule_adjusted_offense_sack_rate_ewma,
                   sos.schedule_adjusted_defense_sack_rate_forced_ewma,
                   coalesce(sout.ol_starters_out_or_doubtful_count, 0) AS ol_starters_out_or_doubtful_count,
                   coalesce(rw.off_prior_games_l3, 0) AS off_prior_games_l3, coalesce(rw.off_prior_games_l8, 0) AS off_prior_games_l8,
                   coalesce(sw.off_prior_games_season, 0) AS off_prior_games_season,
                   {_window_columns(_TEAM_WINDOWED_STATS, rolling="rw", season="sw")}
            FROM team_games sched
            LEFT JOIN prekickoff_game_weather pw ON pw.game_id = sched.game_id
            LEFT JOIN causal_sos_ratings sos ON sos.game_id = sched.game_id AND sos.team = sched.team
            LEFT JOIN projected_qb_by_game pqb ON pqb.game_id = sched.game_id AND pqb.team = sched.team
            LEFT JOIN starter_out_counts_by_team sout ON sout.game_id = sched.game_id AND sout.team = sched.team
            LEFT JOIN team_week_injury_reports tir ON tir.season = sched.season AND tir.week = sched.week AND tir.team = sched.team
            ASOF LEFT JOIN team_last_coach_by_season prev_coach ON prev_coach.team = sched.team AND prev_coach.season < sched.season
            ASOF LEFT JOIN team_rolling_cross rw ON rw.team = sched.team AND rw.kickoff_utc < sched.kickoff_utc
            ASOF LEFT JOIN team_rolling_season sw ON sw.team = sched.team AND sw.season = sched.season AND sw.kickoff_utc < sched.kickoff_utc
            ASOF LEFT JOIN qb_rolling qh ON qh.gsis_id = pqb.projected_starting_qb_id AND qh.kickoff_utc < sched.kickoff_utc
            WHERE sched.season >= {STRICT_MIN_SEASON} AND (sched.is_played OR sched.game_id IN (SELECT game_id FROM rostered_games))
        )
        SELECT tc.*, {oc_cols},
               coalesce(opp_sout.edge_or_dl_starters_out_count, 0) AS opponent_edge_or_dl_starters_out_count,
               coalesce(opp_sout.cb_starters_out_count, 0) AS opponent_cb_starters_out_count,
               0.5 * (tc.off_neutral_seconds_per_play_l8 + oc.off_neutral_seconds_per_play_l8) AS combined_neutral_seconds_per_play_l8,
               {dst_real},
               CASE WHEN tc.is_played THEN dk_dst_touchdowns_row(ts) END AS realized_dst_touchdowns,
               CASE WHEN tc.is_played THEN CAST(coalesce(ts.def_punt_blocks, 0) + coalesce(ts.def_pat_blocks, 0) + coalesce(ts.def_fg_blocks, 0) AS DOUBLE) END AS realized_dst_blocked_kicks,
               CASE WHEN tc.is_played THEN CAST(coalesce(ts.def_2pt_made, 0) AS DOUBLE) END AS realized_dst_two_point_returns,
               CASE WHEN tc.is_played THEN CAST(ts.points_allowed_excluding_offense AS DOUBLE) END AS realized_points_allowed_excluding_offense,
               CASE WHEN tc.is_played THEN dk_dst_points_row(ts) END AS realized_draftkings_dst_points,
               CASE WHEN tc.is_played THEN pts.pass_over_expected / NULLIF(pts.pass_expected_plays, 0.0) END AS realized_team_proe,
               CASE WHEN tc.is_played THEN pts.neutral_seconds_elapsed / NULLIF(pts.neutral_timed_plays, 0.0) END AS realized_team_seconds_per_play,
               CASE WHEN tc.is_played THEN pts.off_pass_epa_sum / NULLIF(pts.off_dropbacks, 0.0) END AS realized_team_pass_epa,
               CASE WHEN tc.is_played THEN pts.off_rush_epa_sum / NULLIF(pts.off_carries, 0.0) END AS realized_team_rush_epa
        FROM own_context tc
        LEFT JOIN own_context oc ON oc.game_id = tc.game_id AND oc.team = tc.opponent
        LEFT JOIN starter_out_counts_by_team opp_sout ON opp_sout.game_id = tc.game_id AND opp_sout.team = tc.opponent
        LEFT JOIN core.team_game ts ON tc.is_played AND ts.game_id = tc.game_id AND ts.team = tc.team
        LEFT JOIN played_team_stats pts ON tc.is_played AND pts.game_id = tc.game_id AND pts.team = tc.team
        ORDER BY tc.game_id, tc.team
    """
    return _write_feature_parquet(connection, query, staged_features_dir / "team_game_features.parquet")


def _build_player_game_features_table(
    connection: duckdb.DuckDBPyConnection, core_dir: Path, staged_features_dir: Path
) -> int:
    _register_core_views(connection, core_dir)
    lake_root = _resolve_lake_root(core_dir)
    rules = load_draftkings_rules()
    register_draftkings_macros(connection)
    play_cols = set(connection.sql("SELECT * FROM core.play LIMIT 0").columns)
    pg_cols = set(connection.sql("SELECT * FROM core.player_game LIMIT 0").columns)
    player_cols = set(connection.sql("SELECT * FROM core.player LIMIT 0").columns)
    pwa_cols = set(connection.sql("SELECT * FROM core.player_week_availability LIMIT 0").columns)
    has_air_yards = "air_yards" in play_cols
    has_complete_pass = "complete_pass" in play_cols
    has_receiving_yards = "receiving_yards" in play_cols
    has_ftn_catch = "ftn_is_catchable_ball" in play_cols
    has_ftn_cont = "ftn_is_contested_ball" in play_cols
    has_ftn_pa = "ftn_is_play_action" in play_cols
    has_ftn_qfs = "ftn_is_qb_fault_sack" in play_cols
    has_gameday = {"gameday_status", "gameday_status_captured_utc"}.issubset(pwa_cols)
    ftn_pass_pa_expr = (
        "CAST(count(*) FILTER (WHERE pl.ftn_is_play_action) AS DOUBLE) AS pap, "
        "CAST(count(*) FILTER (WHERE pl.ftn_is_play_action IS NOT NULL) AS DOUBLE) AS pach"
        if has_ftn_pa
        else "0.0 AS pap, 0.0 AS pach"
    )
    ftn_rec_catch_expr = (
        "CAST(count(*) FILTER (WHERE pl.ftn_is_catchable_ball) AS DOUBLE), "
        "CAST(count(*) FILTER (WHERE pl.ftn_is_catchable_ball IS NOT NULL) AS DOUBLE)"
        if has_ftn_catch
        else "0.0, 0.0"
    )
    ftn_rec_cont_expr = (
        "CAST(count(*) FILTER (WHERE pl.ftn_is_contested_ball) AS DOUBLE), "
        "CAST(count(*) FILTER (WHERE pl.ftn_is_contested_ball IS NOT NULL) AS DOUBLE)"
        if has_ftn_cont
        else "0.0, 0.0"
    )
    ftn_qfs_cte = (
        f"SELECT pl.game_id, pl.passer_id AS gsis_id, "
        f"CASE WHEN count(*) FILTER (WHERE pl.ftn_is_qb_fault_sack IS NOT NULL) > 0 "
        f"THEN CAST(count(*) FILTER (WHERE pl.ftn_is_qb_fault_sack) AS DOUBLE) END AS ftn_qb_fault_sacks, "
        f"CAST(count(*) FILTER (WHERE pl.ftn_is_qb_fault_sack IS NOT NULL) AS DOUBLE) AS ftn_qb_fault_sack_dropbacks "
        f"FROM core.play pl WHERE pl.season >= {_LOOKBACK_MIN_SEASON} AND pl.passer_id IS NOT NULL "
        f"AND {_QB_DROPBACK_SQL} AND {_NOT_A_TWO_POINT_TRY_SQL} GROUP BY pl.game_id, pl.passer_id"
        if has_ftn_qfs
        else "SELECT CAST(NULL AS VARCHAR) AS game_id, CAST(NULL AS VARCHAR) AS gsis_id, "
        "CAST(NULL AS DOUBLE) AS ftn_qb_fault_sacks, 0.0 AS ftn_qb_fault_sack_dropbacks WHERE false"
    )
    pg_extra_adv_select = ", ".join(
        [
            "pg.ngs_pass_avg_time_to_throw AS ngs_passing_time_to_throw_seconds"
            if "ngs_pass_avg_time_to_throw" in pg_cols
            else "CAST(NULL AS DOUBLE) AS ngs_passing_time_to_throw_seconds",
            "pg.ngs_rush_expected_yards AS ngs_rushing_expected_yards"
            if "ngs_rush_expected_yards" in pg_cols
            else "CAST(NULL AS DOUBLE) AS ngs_rushing_expected_yards",
            "CASE WHEN pg.ngs_rush_pct_8_box IS NOT NULL THEN least(1.0, greatest(0.0, CAST(pg.ngs_rush_pct_8_box AS DOUBLE))) END AS ngs_rushing_eight_box_rate"
            if "ngs_rush_pct_8_box" in pg_cols
            else "CAST(NULL AS DOUBLE) AS ngs_rushing_eight_box_rate",
            "pg.ngs_rec_avg_cushion AS ngs_receiving_cushion_yards"
            if "ngs_rec_avg_cushion" in pg_cols
            else "CAST(NULL AS DOUBLE) AS ngs_receiving_cushion_yards",
            "pg.ngs_rec_avg_expected_yac AS ngs_receiving_expected_yards_after_catch"
            if "ngs_rec_avg_expected_yac" in pg_cols
            else "CAST(NULL AS DOUBLE) AS ngs_receiving_expected_yards_after_catch",
            "CASE WHEN pg.pfr_pass_bad_throw_pct IS NOT NULL THEN least(1.0, greatest(0.0, CAST(pg.pfr_pass_bad_throw_pct AS DOUBLE))) END AS pfr_passing_bad_throw_rate"
            if "pfr_pass_bad_throw_pct" in pg_cols
            else "CAST(NULL AS DOUBLE) AS pfr_passing_bad_throw_rate",
            "pg.pfr_rush_yards_before_contact_avg AS pfr_rushing_yards_before_contact_per_carry"
            if "pfr_rush_yards_before_contact_avg" in pg_cols
            else "CAST(NULL AS DOUBLE) AS pfr_rushing_yards_before_contact_per_carry",
        ]
    )
    endzone_cond = (
        "pl.yardline_100 <= 10 OR (pl.air_yards IS NOT NULL AND pl.yardline_100 - pl.air_yards <= 0)"
        if has_air_yards
        else "pl.yardline_100 <= 10"
    )
    ay_sum_expr = (
        "sum(CAST(pl.air_yards AS DOUBLE) ORDER BY pl.play_id) FILTER (WHERE pl.air_yards IS NOT NULL)"
        if has_air_yards
        else "CAST(NULL AS DOUBLE)"
    )
    ay_cnt_expr = "CAST(count(pl.air_yards) AS DOUBLE)" if has_air_yards else "0.0"
    ay_bucket_expr = (
        "CASE WHEN pl.air_yards IS NULL THEN 0 WHEN pl.air_yards < 0 THEN 1 "
        "WHEN pl.air_yards < 10 THEN 2 WHEN pl.air_yards < 20 THEN 3 ELSE 4 END"
        if has_air_yards
        else "0"
    )
    rec_comp_expr = (
        "CASE WHEN coalesce(CAST(pl.complete_pass AS INTEGER), 0) = 1 THEN 1.0 ELSE 0.0 END"
        if has_complete_pass
        else "CASE WHEN pl.passing_yards IS NOT NULL THEN 1.0 ELSE 0.0 END"
    )
    rec_yds_expr = (
        f"CASE WHEN ({rec_comp_expr}) > 0 THEN coalesce(CAST(pl.receiving_yards AS DOUBLE), CAST(pl.passing_yards AS DOUBLE), 0.0) ELSE 0.0 END"
        if has_receiving_yards
        else f"CASE WHEN ({rec_comp_expr}) > 0 THEN coalesce(CAST(pl.passing_yards AS DOUBLE), 0.0) ELSE 0.0 END"
    )
    yl_bucket_expr = (
        "CASE WHEN pl.yardline_100 <= 5 THEN 0 WHEN pl.yardline_100 <= 10 THEN 1 "
        "WHEN pl.yardline_100 <= 20 THEN 2 WHEN pl.yardline_100 <= 40 THEN 3 ELSE 4 END"
    )
    weight_expr = (
        "CASE WHEN p.weight > 0 THEN CAST(p.weight AS INTEGER) END"
        if "weight" in player_cols
        else "CAST(NULL AS INTEGER)"
    )
    gameday_inactive_expr = (
        "coalesce(av.gameday_status = 'INACTIVE' AND av.gameday_status_captured_utc IS NOT NULL "
        "AND av.gameday_status_captured_utc < tg.kickoff_utc, false)"
        if has_gameday
        else "false"
    )
    avail_desc_expr = "trj.traj_status_description_abbr"
    traj_cte_sql = _injury_trajectory_cte_sql(connection, lake_root)
    injury_cat_sql = _injury_category_sql("av.report_primary_injury", "av.practice_primary_injury")
    wed_lvl = _practice_level_sql("c.wednesday_practice_status")
    thu_lvl = _practice_level_sql("c.thursday_practice_status")
    fri_lvl = _practice_level_sql("CASE WHEN c.has_trajectory_snapshots THEN c.friday_practice_status END")
    team_features_path = sql_path(staged_features_dir / "team_game_features.parquet")
    listing_is_candidate = _depth_chart_listing_is_candidate_sql(
        listing="listing", season="team_game.season", week="team_game.week"
    )
    realized_pg_selects = ", ".join(
        f"CASE WHEN c.is_played THEN CAST(coalesce(pg.{src}, {dflt}) AS DOUBLE) END AS realized_{out}"
        for src, out, dflt in (
            ("offense_snaps", "offense_snaps", "0"),
            ("offense_pct", "offense_snap_share", "0.0"),
            ("attempts", "pass_attempts", "0"),
            *(
                (n, n, "0")
                for n in split_names(
                    "completions passing_yards passing_tds passing_interceptions carries rushing_yards "
                    "rushing_tds targets receptions receiving_yards receiving_tds fumbles_lost_total"
                )
            ),
        )
    )
    vacated_team_selects = ", ".join(
        f"coalesce(sum(ac.contributor_{m}_l4 ORDER BY ac.absent_gsis_id) FILTER (WHERE ac.absent_gsis_id != c.gsis_id), 0.0) AS team_vacated_{m}_l4"
        for m in ("target_share", "air_yards_share", "carry_share")
    )
    realized_bonus_selects = ", ".join(
        f"CASE WHEN c.is_played THEN coalesce(pg.{col}, 0) >= {thresh} END AS realized_hit_{name}"
        for col, thresh, name in (
            ("passing_yards", rules.offense.passing_300_yards_bonus.threshold, "300_passing_yards"),
            ("rushing_yards", rules.offense.rushing_100_yards_bonus.threshold, "100_rushing_yards"),
            ("receiving_yards", rules.offense.receiving_100_yards_bonus.threshold, "100_receiving_yards"),
        )
    )
    pg_dbl_stats = ", ".join(
        f"CAST(coalesce(pg.{src}, {d}) AS DOUBLE) AS {out}"
        for src, out, d in (
            ("offense_snaps", "offense_snaps", "0"),
            ("offense_pct", "offense_snap_share", "0.0"),
            ("attempts", "pass_attempts", "0"),
            *(
                (n, n, "0")
                for n in split_names(
                    "completions passing_yards passing_tds passing_interceptions carries rushing_yards "
                    "rushing_tds targets receptions receiving_yards receiving_tds"
                )
            ),
        )
    )
    pg_opt_dbl = ", ".join(
        f"CAST(pg.{c} AS DOUBLE) AS {o}"
        for c, o in (
            ("target_share", "target_share"),
            ("air_yards_share", "air_yards_share"),
            ("wopr", "weighted_opportunity_rating"),
        )
    )
    rz_cols = ", ".join(
        f"coalesce(rzp.{c}, 0.0) AS {c}"
        for c in split_names(
            "redzone_pass_attempts inside_10_pass_attempts redzone_carries goalline_carries "
            "redzone_targets inside_10_targets endzone_targets"
        )
    )
    vac_cols = ", ".join(
        f"coalesce(vac.{c}, 0.0) AS {c}"
        for c in split_names(
            "team_vacated_target_share_l4 team_vacated_air_yards_share_l4 team_vacated_carry_share_l4 same_position_vacated_snap_share_l4"
        )
    )
    tr_copy = ", ".join(
        f"tr.{c}"
        for c in split_names(
            "is_designated_home is_neutral_site is_division_game roof_type surface team_rest_days rest_days_advantage "
            "is_dome temperature_fahrenheit wind_speed_mph wind_gust_mph precipitation_probability "
            "is_projected_qb_change projected_qb_pass_epa_per_dropback_l8 "
            "projected_qb_schedule_adjusted_pass_epa_per_dropback_l8 team_regular_qb_pass_epa_per_dropback_l16 "
            "team_projected_qb_epa_gap is_same_head_coach_as_prior_season "
            "ol_starters_out_or_doubtful_count opponent_edge_or_dl_starters_out_count "
            "opponent_cb_starters_out_count combined_neutral_seconds_per_play_l8"
        )
    )
    tr_team = ", ".join(
        f"tr.{c} AS team_{c}"
        for c in split_names(
            "off_plays_per_game_l8 off_neutral_pass_rate_l8 off_neutral_seconds_per_play_l8 "
            "off_pass_rate_over_expected_l8 off_goalline_plays_per_game_l8 off_pass_epa_per_dropback_l8 "
            "off_ftn_play_action_rate_l8 off_ftn_motion_rate_l8 off_ftn_no_huddle_rate_l8 "
            "schedule_adjusted_offense_epa_per_play_ewma schedule_adjusted_offense_pass_epa_per_dropback_ewma "
            "schedule_adjusted_offense_points_ewma schedule_adjusted_offense_pass_rate_ewma "
            "schedule_adjusted_offense_sack_rate_ewma"
        )
    )
    orow_opp = ", ".join(
        f"orow.{c} AS opponent_{c}"
        for c in split_names(
            "def_epa_per_play_allowed_l8 def_pass_epa_allowed_per_dropback_l8 def_rush_epa_allowed_per_carry_l8 "
            "def_sack_rate_forced_l8 def_pass_rate_over_expected_faced_l8 "
            "def_pfr_linebacker_safety_yards_allowed_l8 def_ftn_blitz_rate_l8 "
            "def_ftn_box_defenders_l8 def_pfr_pressure_rate_l8 def_pfr_missed_tackle_rate_l8 "
            "schedule_adjusted_defense_epa_per_play_allowed_ewma "
            "schedule_adjusted_defense_pass_epa_allowed_per_dropback_ewma "
            "schedule_adjusted_defense_points_allowed_ewma schedule_adjusted_defense_sack_rate_forced_ewma"
        )
    )
    query = f"""
        WITH team_games AS ({_TEAM_GAMES_SQL}), roster_team_weeks AS ({_ROSTER_TEAM_WEEKS_SQL}),
        rostered_games AS ({_GAMES_WITH_BOTH_WEEKLY_ROSTERS_SQL}),
        rostered_team_games AS (SELECT * FROM team_games WHERE season >= {STRICT_MIN_SEASON} AND game_id IN (SELECT game_id FROM rostered_games)),
        played_team_seq AS (
            SELECT game_id, team, season, kickoff_utc, row_number() OVER (PARTITION BY team ORDER BY kickoff_utc, game_id) AS team_played_seq
            FROM team_games WHERE is_played
        ),
        target_team_prior_seq AS (
            SELECT tg.game_id, tg.team, tg.season, tg.week, tg.kickoff_utc, ts.team_played_seq AS last_team_seq
            FROM rostered_team_games tg ASOF LEFT JOIN played_team_seq ts ON ts.team = tg.team AND ts.kickoff_utc < tg.kickoff_utc
        ),
        injury_trajectory_as_of AS ({traj_cte_sql}),
        depth_chart_skill_players AS (
            SELECT listing.game_id, listing.team, listing.gsis_id, listing.source_kind AS depth_source_kind,
                   listing.depth_rank AS slot_depth_rank, listing.depth_position = 'FB' AS is_listed_fullback,
                   listing.full_name AS depth_chart_full_name,
                   CASE WHEN listing.depth_position = 'QB' THEN 'QB' WHEN listing.depth_position IN ('RB', 'FB', 'HB') THEN 'RB'
                        WHEN listing.depth_position IN ('WR', 'LWR', 'RWR', 'SWR') THEN 'WR' WHEN listing.depth_position = 'TE' THEN 'TE' END AS depth_chart_classic_position
            FROM core.game_depth_chart listing
            WHERE listing.formation = 'Offense' AND listing.depth_position IN ('QB', 'RB', 'FB', 'HB', 'WR', 'LWR', 'RWR', 'SWR', 'TE') AND listing.gsis_id IS NOT NULL
            QUALIFY row_number() OVER (PARTITION BY listing.game_id, listing.team, listing.gsis_id ORDER BY listing.depth_rank, listing.pos_slot, listing.depth_position) = 1
        ),
        candidate_keys AS (
            SELECT team_game.game_id, team_game.team, availability.gsis_id
            FROM rostered_team_games team_game
            JOIN roster_team_weeks roster_size USING (season, week, team)
            JOIN core.player_week_availability availability USING (season, week, team)
            WHERE roster_size.active_roster_size < {_PRESEASON_ACTIVE_ROSTER_SIZE} AND availability.roster_position IN ('QB', 'RB', 'WR', 'TE') AND availability.roster_status IN ('ACT', 'INA')
            UNION
            SELECT team_game.game_id, team_game.team, listing.gsis_id
            FROM rostered_team_games team_game
            JOIN depth_chart_skill_players listing USING (game_id, team)
            LEFT JOIN core.player_week_availability availability ON availability.season = team_game.season AND availability.week = team_game.week AND availability.team = team_game.team AND availability.gsis_id = listing.gsis_id
            WHERE {listing_is_candidate}
        ),
        candidates_raw AS (
            SELECT tg.game_id, tg.season, tg.week, tg.game_type, tg.gameday, tg.kickoff_utc, tg.team, tg.opponent, tg.is_played, ck.gsis_id,
                   coalesce(CASE WHEN av.roster_position IN ('QB', 'RB', 'WR', 'TE') THEN av.roster_position END, lst.depth_chart_classic_position) AS classic_position,
                   coalesce(av.roster_status IN ('ACT', 'INA'), false) AS on_active_roster, av.report_status, av.practice_status,
                   coalesce(av.practice_primary_injury = 'Not injury related - resting player', false) AS is_resting_veteran,
                   {injury_cat_sql} AS injury_category,
                   coalesce({avail_desc_expr}, '') = 'R48' AS is_injured_reserve_designated_return,
                   {gameday_inactive_expr} AS is_gameday_inactive,
                   coalesce(trj.has_trajectory_snapshots, false) AS has_trajectory_snapshots,
                   trj.wednesday_practice_status, trj.thursday_practice_status,
                   coalesce(trj.friday_practice_status, av.practice_status) AS friday_practice_status,
                   lst.depth_source_kind, lst.slot_depth_rank, coalesce(lst.is_listed_fullback, false) AS is_listed_fullback, lst.depth_chart_full_name
            FROM candidate_keys ck
            JOIN team_games tg ON tg.game_id = ck.game_id AND tg.team = ck.team
            LEFT JOIN core.player_week_availability av ON av.season = tg.season AND av.week = tg.week AND av.team = tg.team AND av.gsis_id = ck.gsis_id
            LEFT JOIN injury_trajectory_as_of trj ON trj.game_id = tg.game_id AND trj.team = tg.team AND trj.gsis_id = ck.gsis_id
            LEFT JOIN depth_chart_skill_players lst ON lst.game_id = ck.game_id AND lst.team = ck.team AND lst.gsis_id = ck.gsis_id
        ),
        pbp_role_plays AS (
            SELECT pl.game_id, pl.play_id, tg.kickoff_utc, 'pass' AS play_role, pl.passer_player_id AS gsis_id,
                   {yl_bucket_expr} AS yardline_bucket, {ay_bucket_expr} AS air_yards_bucket,
                   {rules.offense.passing_yards} * coalesce(CAST(pl.passing_yards AS DOUBLE), 0.0)
                   + {rules.offense.passing_tds} * CASE WHEN coalesce(CAST(pl.pass_touchdown AS DOUBLE), 0.0) > 0 THEN 1.0 ELSE 0.0 END
                   + {rules.offense.passing_interceptions} * coalesce(CAST(pl.interception AS DOUBLE), 0.0) AS play_dk_points,
                   CASE WHEN coalesce(CAST(pl.pass_touchdown AS DOUBLE), 0.0) > 0 THEN 1.0 ELSE 0.0 END AS play_tds,
                   0.0 AS play_receptions
            FROM core.play pl
            JOIN team_games tg ON tg.game_id = pl.game_id AND tg.team = pl.posteam AND tg.is_played
            WHERE pl.season >= {_LOOKBACK_MIN_SEASON} AND {_PASS_OPPORTUNITY_SQL} AND pl.passer_player_id IS NOT NULL
            UNION ALL
            SELECT pl.game_id, pl.play_id, tg.kickoff_utc, 'rec' AS play_role, pl.receiver_player_id AS gsis_id,
                   {yl_bucket_expr} AS yardline_bucket, {ay_bucket_expr} AS air_yards_bucket,
                   {rules.offense.receptions} * ({rec_comp_expr})
                   + {rules.offense.receiving_yards} * ({rec_yds_expr})
                   + {rules.offense.receiving_tds} * CASE WHEN coalesce(CAST(pl.pass_touchdown AS DOUBLE), 0.0) > 0 THEN 1.0 ELSE 0.0 END AS play_dk_points,
                   CASE WHEN coalesce(CAST(pl.pass_touchdown AS DOUBLE), 0.0) > 0 THEN 1.0 ELSE 0.0 END AS play_tds,
                   ({rec_comp_expr}) AS play_receptions
            FROM core.play pl
            JOIN team_games tg ON tg.game_id = pl.game_id AND tg.team = pl.posteam AND tg.is_played
            WHERE pl.season >= {_LOOKBACK_MIN_SEASON} AND {_PASS_OPPORTUNITY_SQL} AND pl.receiver_player_id IS NOT NULL
            UNION ALL
            SELECT pl.game_id, pl.play_id, tg.kickoff_utc, 'rush' AS play_role, pl.rusher_player_id AS gsis_id,
                   {yl_bucket_expr} AS yardline_bucket, 0 AS air_yards_bucket,
                   {rules.offense.rushing_yards} * coalesce(CAST(pl.rushing_yards AS DOUBLE), 0.0)
                   + {rules.offense.rushing_tds} * CASE WHEN coalesce(CAST(pl.rush_touchdown AS DOUBLE), 0.0) > 0 THEN 1.0 ELSE 0.0 END AS play_dk_points,
                   CASE WHEN coalesce(CAST(pl.rush_touchdown AS DOUBLE), 0.0) > 0 THEN 1.0 ELSE 0.0 END AS play_tds,
                   0.0 AS play_receptions
            FROM core.play pl
            JOIN team_games tg ON tg.game_id = pl.game_id AND tg.team = pl.posteam AND tg.is_played
            WHERE pl.season >= {_LOOKBACK_MIN_SEASON} AND {_RUSH_OPPORTUNITY_SQL} AND pl.rusher_player_id IS NOT NULL
        ),
        pbp_bucket_by_kickoff AS (
            SELECT kickoff_utc, play_role, yardline_bucket, air_yards_bucket,
                   CAST(count(*) AS DOUBLE) AS bucket_cnt,
                   sum(play_dk_points ORDER BY game_id, play_id) AS bucket_pts,
                   sum(play_tds ORDER BY game_id, play_id) AS bucket_tds,
                   sum(play_receptions ORDER BY game_id, play_id) AS bucket_recs
            FROM pbp_role_plays
            GROUP BY kickoff_utc, play_role, yardline_bucket, air_yards_bucket
        ),
        pbp_bucket_causal AS (
            SELECT kickoff_utc, play_role, yardline_bucket, air_yards_bucket,
                   (coalesce(list_sum(list(bucket_pts ORDER BY kickoff_utc) OVER w_prior), 0.0) + 20.0 * CASE play_role WHEN 'pass' THEN 0.45 WHEN 'rec' THEN 1.50 ELSE 0.65 END)
                       / (coalesce(list_sum(list(bucket_cnt ORDER BY kickoff_utc) OVER w_prior), 0.0) + 20.0) AS exp_pts,
                   (coalesce(list_sum(list(bucket_tds ORDER BY kickoff_utc) OVER w_prior), 0.0) + 20.0 * CASE play_role WHEN 'pass' THEN 0.045 WHEN 'rec' THEN 0.045 ELSE 0.035 END)
                       / (coalesce(list_sum(list(bucket_cnt ORDER BY kickoff_utc) OVER w_prior), 0.0) + 20.0) AS exp_tds,
                   (coalesce(list_sum(list(bucket_recs ORDER BY kickoff_utc) OVER w_prior), 0.0) + 20.0 * CASE play_role WHEN 'rec' THEN 0.63 ELSE 0.0 END)
                       / (coalesce(list_sum(list(bucket_cnt ORDER BY kickoff_utc) OVER w_prior), 0.0) + 20.0) AS exp_recs
            FROM pbp_bucket_by_kickoff
            WINDOW w_prior AS (PARTITION BY play_role, yardline_bucket, air_yards_bucket ORDER BY kickoff_utc ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)
        ),
        pbp_opportunity_by_player_game AS (
            SELECT rp.game_id, rp.gsis_id,
                   sum(bc.exp_pts ORDER BY rp.play_role, rp.play_id) AS pbp_opportunity_points,
                   sum(bc.exp_tds ORDER BY rp.play_role, rp.play_id) AS pbp_expected_tds,
                   sum(bc.exp_recs ORDER BY rp.play_role, rp.play_id) AS pbp_expected_receptions
            FROM pbp_role_plays rp
            JOIN pbp_bucket_causal bc
              ON bc.kickoff_utc = rp.kickoff_utc
             AND bc.play_role = rp.play_role
             AND bc.yardline_bucket = rp.yardline_bucket
             AND bc.air_yards_bucket = rp.air_yards_bucket
            GROUP BY rp.game_id, rp.gsis_id
        ),
        redzone_player_plays AS (
            SELECT game_id, gsis_id,
                   sum(rzp) AS redzone_pass_attempts, sum(i10p) AS inside_10_pass_attempts,
                   sum(rzc) AS redzone_carries, sum(glc) AS goalline_carries,
                   sum(rzt) AS redzone_targets, sum(i10t) AS inside_10_targets, sum(ezt) AS endzone_targets,
                   sum(ay_sum ORDER BY arm_ord) AS target_air_yards_sum, sum(ay_cnt) AS target_air_yards_count,
                   sum(frt) AS ftn_first_read_targets, sum(chkt) AS ftn_checkdown_targets, sum(rdt) AS ftn_read_targets,
                   sum(scrt) AS ftn_screen_targets, sum(scrd) AS ftn_screen_charted_targets,
                   sum(intw) AS ftn_interception_worthy_passes, sum(chp) AS ftn_charted_passes,
                   sum(snk) AS ftn_qb_sneaks,
                   sum(pap) AS ftn_play_action_passes, sum(pach) AS ftn_play_action_charted_passes,
                   sum(ctch) AS ftn_catchable_targets, sum(ctchd) AS ftn_catchable_charted_targets,
                   sum(cntst) AS ftn_contested_targets, sum(cntstd) AS ftn_contested_charted_targets
            FROM (
                SELECT 1 AS arm_ord, pl.game_id, pl.passer_player_id AS gsis_id,
                       CAST(count(*) FILTER (WHERE pl.yardline_100 <= 20) AS DOUBLE) AS rzp,
                       CAST(count(*) FILTER (WHERE pl.yardline_100 <= 10) AS DOUBLE) AS i10p,
                       0.0 AS rzc, 0.0 AS glc, 0.0 AS rzt, 0.0 AS i10t, 0.0 AS ezt,
                       CAST(NULL AS DOUBLE) AS ay_sum, 0.0 AS ay_cnt,
                       0.0 AS frt, 0.0 AS chkt, 0.0 AS rdt, 0.0 AS scrt, 0.0 AS scrd,
                       CAST(count(*) FILTER (WHERE pl.ftn_is_interception_worthy) AS DOUBLE) AS intw,
                       CAST(count(*) FILTER (WHERE pl.ftn_is_interception_worthy IS NOT NULL) AS DOUBLE) AS chp,
                       0.0 AS snk,
                       {ftn_pass_pa_expr},
                       0.0 AS ctch, 0.0 AS ctchd, 0.0 AS cntst, 0.0 AS cntstd
                FROM core.play pl WHERE pl.season >= {_LOOKBACK_MIN_SEASON} AND {_PASS_OPPORTUNITY_SQL} AND pl.passer_player_id IS NOT NULL GROUP BY pl.game_id, pl.passer_player_id
                UNION ALL
                SELECT 2, pl.game_id, pl.rusher_player_id,
                       0.0, 0.0,
                       CAST(count(*) FILTER (WHERE {_RUSH_OPPORTUNITY_SQL} AND pl.yardline_100 <= 20) AS DOUBLE),
                       CAST(count(*) FILTER (WHERE {_RUSH_OPPORTUNITY_SQL} AND pl.yardline_100 <= 5) AS DOUBLE),
                       0.0, 0.0, 0.0,
                       CAST(NULL AS DOUBLE), 0.0,
                       0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0,
                       CAST(count(*) FILTER (WHERE pl.ftn_is_qb_sneak) AS DOUBLE),
                       0.0, 0.0, 0.0, 0.0, 0.0, 0.0
                FROM core.play pl WHERE pl.season >= {_LOOKBACK_MIN_SEASON} AND {_NOT_A_TWO_POINT_TRY_SQL} AND pl.rusher_player_id IS NOT NULL AND (({_RUSH_OPPORTUNITY_SQL}) OR coalesce(pl.ftn_is_qb_sneak, false)) GROUP BY pl.game_id, pl.rusher_player_id
                UNION ALL
                SELECT 3, pl.game_id, pl.receiver_player_id,
                       0.0, 0.0, 0.0, 0.0,
                       CAST(count(*) FILTER (WHERE pl.yardline_100 <= 20) AS DOUBLE),
                       CAST(count(*) FILTER (WHERE pl.yardline_100 <= 10) AS DOUBLE),
                       CAST(count(*) FILTER (WHERE {endzone_cond}) AS DOUBLE),
                       {ay_sum_expr}, {ay_cnt_expr},
                       CAST(count(*) FILTER (WHERE pl.ftn_read_thrown IN ('1', 'DES')) AS DOUBLE),
                       CAST(count(*) FILTER (WHERE pl.ftn_read_thrown = 'CHK') AS DOUBLE),
                       CAST(count(*) FILTER (WHERE pl.ftn_read_thrown IS NOT NULL) AS DOUBLE),
                       CAST(count(*) FILTER (WHERE pl.ftn_is_screen_pass) AS DOUBLE),
                       CAST(count(*) FILTER (WHERE pl.ftn_is_screen_pass IS NOT NULL) AS DOUBLE),
                       0.0, 0.0, 0.0,
                       0.0, 0.0,
                       {ftn_rec_catch_expr},
                       {ftn_rec_cont_expr}
                FROM core.play pl WHERE pl.season >= {_LOOKBACK_MIN_SEASON} AND {_PASS_OPPORTUNITY_SQL} AND pl.receiver_player_id IS NOT NULL GROUP BY pl.game_id, pl.receiver_player_id
            ) GROUP BY game_id, gsis_id
        ),
        ftn_qb_fault_sack_by_passer AS ({ftn_qfs_cte}),
        redzone_team_plays AS (
            SELECT pl.game_id, pl.posteam AS team,
                   CAST(count(*) FILTER (WHERE pl.yardline_100 <= 20 AND (({_PASS_OPPORTUNITY_SQL}) OR ({_RUSH_OPPORTUNITY_SQL}))) AS DOUBLE) AS team_redzone_opportunities,
                   CAST(count(*) FILTER (WHERE ({_PASS_OPPORTUNITY_SQL}) AND pl.receiver_player_id IS NOT NULL AND ({endzone_cond})) AS DOUBLE) AS team_endzone_targets,
                   bool_or(pl.ftn_is_qb_sneak IS NOT NULL) AS team_has_ftn
            FROM core.play pl WHERE pl.season >= {_LOOKBACK_MIN_SEASON} AND pl.posteam IS NOT NULL GROUP BY pl.game_id, pl.posteam
        ),
        dropbacks_by_passer AS ({_DROPBACKS_BY_PASSER_SQL}),
        player_played_stats AS (
            SELECT pg.game_id, pg.gsis_id, pg.team, CAST(pg.season AS INTEGER) AS season, tg.kickoff_utc, ts.team_played_seq,
                   CASE WHEN pg.roster_position IN ('QB', 'RB', 'WR', 'TE') THEN pg.roster_position WHEN lst.depth_chart_classic_position IS NOT NULL THEN lst.depth_chart_classic_position ELSE {skill_position_sql("pg.snap_count_position")} END AS played_classic_position,
                   row_number() OVER (PARTITION BY pg.gsis_id ORDER BY tg.kickoff_utc, pg.game_id) AS player_game_seq,
                   {pg_dbl_stats}, {pg_opt_dbl}, {rz_cols},
                   CASE WHEN coalesce(rzp.target_air_yards_count, 0.0) > 0.0 THEN rzp.target_air_yards_sum END AS target_air_yards_sum,
                   coalesce(rzp.target_air_yards_count, 0.0) AS target_air_yards_count,
                   CASE WHEN coalesce(rzp.ftn_read_targets, 0.0) > 0.0 THEN rzp.ftn_first_read_targets END AS ftn_first_read_targets,
                   CASE WHEN coalesce(rzp.ftn_read_targets, 0.0) > 0.0 THEN rzp.ftn_checkdown_targets END AS ftn_checkdown_targets,
                   coalesce(rzp.ftn_read_targets, 0.0) AS ftn_read_targets,
                   CASE WHEN coalesce(rzp.ftn_screen_charted_targets, 0.0) > 0.0 THEN rzp.ftn_screen_targets END AS ftn_screen_targets,
                   coalesce(rzp.ftn_screen_charted_targets, 0.0) AS ftn_screen_charted_targets,
                   CASE WHEN coalesce(rzp.ftn_charted_passes, 0.0) > 0.0 THEN rzp.ftn_interception_worthy_passes END AS ftn_interception_worthy_passes,
                   coalesce(rzp.ftn_charted_passes, 0.0) AS ftn_charted_passes,
                   CASE WHEN coalesce(rzt.team_has_ftn, false) THEN coalesce(rzp.ftn_qb_sneaks, 0.0) END AS ftn_qb_sneaks,
                   CASE WHEN coalesce(rzp.ftn_catchable_charted_targets, 0.0) > 0.0 THEN rzp.ftn_catchable_targets END AS ftn_catchable_targets,
                   coalesce(rzp.ftn_catchable_charted_targets, 0.0) AS ftn_catchable_charted_targets,
                   CASE WHEN coalesce(rzp.ftn_contested_charted_targets, 0.0) > 0.0 THEN rzp.ftn_contested_targets END AS ftn_contested_targets,
                   coalesce(rzp.ftn_contested_charted_targets, 0.0) AS ftn_contested_charted_targets,
                   CASE WHEN coalesce(rzp.ftn_play_action_charted_passes, 0.0) > 0.0 THEN rzp.ftn_play_action_passes END AS ftn_play_action_passes,
                   coalesce(rzp.ftn_play_action_charted_passes, 0.0) AS ftn_play_action_charted_passes,
                   qfs.ftn_qb_fault_sacks,
                   coalesce(qfs.ftn_qb_fault_sack_dropbacks, 0.0) AS ftn_qb_fault_sack_dropbacks,
                   coalesce(pbpopp.pbp_opportunity_points, 0.0) AS pbp_opportunity_points,
                   coalesce(pbpopp.pbp_expected_tds, 0.0) AS pbp_expected_tds,
                   coalesce(pbpopp.pbp_expected_receptions, 0.0) AS pbp_expected_receptions,
                   dk_offense_points_row(pg) - coalesce(pbpopp.pbp_opportunity_points, 0.0) AS draftkings_points_over_pbp_opportunity,
                   coalesce(passer.dropbacks, 0.0) AS dropbacks, coalesce(CAST(pg.passing_air_yards AS DOUBLE), 0.0) AS passing_air_yards,
                   passer.qb_epa AS passing_epa, pg.passing_cpoe, pg.rushing_epa, pg.receiving_epa,
                   CAST(coalesce(pg.carries, 0) AS DOUBLE) / NULLIF(CAST(team_s.carries AS DOUBLE), 0.0) AS team_carry_share,
                   coalesce(rzp.redzone_carries, 0.0) + coalesce(rzp.redzone_targets, 0.0) AS redzone_opportunities,
                   coalesce(rzt.team_redzone_opportunities, 0.0) AS team_redzone_opportunities,
                   coalesce(rzt.team_endzone_targets, 0.0) AS team_endzone_targets,
                   pg.ngs_pass_aggressiveness AS ngs_passing_aggressiveness, pg.ngs_rush_ryoe_per_att AS ngs_rushing_yards_over_expected_per_carry,
                   pg.ngs_rec_avg_separation AS ngs_receiving_separation_yards, pg.ngs_rec_avg_yac_above_expectation AS ngs_yards_after_catch_over_expected,
                   pg.pfr_pass_times_pressured_pct AS pfr_passing_pressure_rate, pg.pfr_rush_yards_after_contact_avg AS pfr_rushing_yards_after_contact_per_carry,
                   pg.pfr_rec_drop_pct AS pfr_receiving_drop_rate, {pg_extra_adv_select}, dk_offense_points_row(pg) AS draftkings_offense_points,
                   CASE WHEN coalesce(pg.passing_yards, 0) >= {rules.offense.passing_300_yards_bonus.threshold} THEN 1.0 ELSE 0.0 END AS hit_300_passing_yards,
                   CASE WHEN coalesce(pg.rushing_yards, 0) >= {rules.offense.rushing_100_yards_bonus.threshold} THEN 1.0 ELSE 0.0 END AS hit_100_rushing_yards,
                   CASE WHEN coalesce(pg.receiving_yards, 0) >= {rules.offense.receiving_100_yards_bonus.threshold} THEN 1.0 ELSE 0.0 END AS hit_100_receiving_yards
            FROM core.player_game pg
            JOIN team_games tg ON tg.game_id = pg.game_id AND tg.team = pg.team
            JOIN played_team_seq ts ON ts.game_id = pg.game_id AND ts.team = pg.team
            LEFT JOIN core.team_game team_s ON team_s.game_id = pg.game_id AND team_s.team = pg.team
            LEFT JOIN pbp_opportunity_by_player_game pbpopp ON pbpopp.game_id = pg.game_id AND pbpopp.gsis_id = pg.gsis_id
            LEFT JOIN redzone_player_plays rzp ON rzp.game_id = pg.game_id AND rzp.gsis_id = pg.gsis_id
            LEFT JOIN ftn_qb_fault_sack_by_passer qfs ON qfs.game_id = pg.game_id AND qfs.gsis_id = pg.gsis_id
            LEFT JOIN redzone_team_plays rzt ON rzt.game_id = pg.game_id AND rzt.team = pg.team
            LEFT JOIN dropbacks_by_passer passer ON passer.game_id = pg.game_id AND passer.gsis_id = pg.gsis_id
            LEFT JOIN depth_chart_skill_players lst ON lst.game_id = pg.game_id AND lst.team = pg.team AND lst.gsis_id = pg.gsis_id
            WHERE tg.is_played AND ({_OFFENSIVE_GAME_SQL})
        ),
        player_st_played_stats AS (
            SELECT pg.gsis_id, pg.game_id, tg.kickoff_utc,
                   row_number() OVER (PARTITION BY pg.gsis_id ORDER BY tg.kickoff_utc, pg.game_id) AS player_game_seq,
                   least(1.0, greatest(0.0, CAST(coalesce(pg.st_pct, 0.0) AS DOUBLE))) AS special_teams_snap_share
            FROM core.player_game pg
            JOIN team_games tg ON tg.game_id = pg.game_id AND tg.team = pg.team
            WHERE tg.is_played AND (
                {_OFFENSIVE_GAME_SQL}
                OR coalesce(pg.st_snaps, 0) > 0
                OR coalesce(pg.defense_snaps, 0) > 0
            )
        ),
        player_st_rolling AS (
            SELECT gsis_id, kickoff_utc,
                   avg(special_teams_snap_share) OVER w8 AS special_teams_snap_share_l8,
                   {_recent_games_weighted_average_sql("special_teams_snap_share")} AS special_teams_snap_share_ewma
            FROM player_st_played_stats
            WINDOW w8 AS (PARTITION BY gsis_id ORDER BY kickoff_utc, game_id ROWS BETWEEN 7 PRECEDING AND CURRENT ROW),
                   w16 AS (PARTITION BY gsis_id ORDER BY kickoff_utc, game_id ROWS BETWEEN 15 PRECEDING AND CURRENT ROW)
        ),
        player_last_team_by_season AS (
            SELECT gsis_id, season, arg_max(team, (kickoff_utc, game_id)) AS last_team
            FROM player_played_stats
            GROUP BY gsis_id, season
        ),
        player_rolling_cross AS (
            SELECT gsis_id, kickoff_utc, team AS last_played_team, season AS last_played_season, team_played_seq AS last_played_team_seq,
                   CAST(count(*) OVER w3 AS INTEGER) AS prior_offense_games_l3, CAST(count(*) OVER w8 AS INTEGER) AS prior_offense_games_l8,
                   {_rolling_window_selects(_PLAYER_WINDOWED_STATS)}
            FROM player_played_stats
            WINDOW w3 AS (PARTITION BY gsis_id ORDER BY kickoff_utc, game_id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW),
                   w8 AS (PARTITION BY gsis_id ORDER BY kickoff_utc, game_id ROWS BETWEEN 7 PRECEDING AND CURRENT ROW),
                   w16 AS (PARTITION BY gsis_id ORDER BY kickoff_utc, game_id ROWS BETWEEN 15 PRECEDING AND CURRENT ROW)
        ),
        candidates_one_per_game AS (
            SELECT c.*,
                   c.on_active_roster AND coalesce(c.report_status, '') NOT IN ('Out', 'Doubtful') AS is_available,
                   CAST(count(*) FILTER (WHERE c.on_active_roster AND coalesce(c.report_status, '') NOT IN ('Out', 'Doubtful') AND NOT c.is_gameday_inactive) OVER (PARTITION BY c.game_id, c.team) AS INTEGER) AS team_active_offense_candidates,
                   CAST(count(*) FILTER (WHERE c.on_active_roster AND coalesce(c.report_status, '') NOT IN ('Out', 'Doubtful') AND NOT c.is_gameday_inactive) OVER (PARTITION BY c.game_id, c.team, c.classic_position) AS INTEGER) AS position_active_candidates,
                   CAST(coalesce(({fri_lvl}) - ({wed_lvl}), ({fri_lvl}) - ({thu_lvl}), ({thu_lvl}) - ({wed_lvl}), 0) AS INTEGER) AS practice_trajectory_score,
                   rw.offense_snap_share_l8 AS prior_offense_snap_share_l8,
                   rw.team_carry_share_l8 AS prior_team_carry_share_l8,
                   rw.receiving_target_share_l8 AS prior_receiving_target_share_l8,
                   CASE WHEN rw.last_played_team = c.team AND tg.last_team_seq IS NOT NULL AND rw.last_played_team_seq IS NOT NULL THEN CAST(greatest(tg.last_team_seq - rw.last_played_team_seq, 0) AS INTEGER)
                        ELSE 0 END AS consecutive_team_games_missed,
                   coalesce(plt.last_team = c.team, false) AS is_same_team_as_prior_season
            FROM candidates_raw c
            LEFT JOIN target_team_prior_seq tg ON tg.game_id = c.game_id AND tg.team = c.team
            ASOF LEFT JOIN player_rolling_cross rw ON rw.gsis_id = c.gsis_id AND rw.kickoff_utc < c.kickoff_utc
            ASOF LEFT JOIN player_last_team_by_season plt ON plt.gsis_id = c.gsis_id AND plt.season < c.season
        ),
        candidates_ranked AS (
            SELECT c.*,
                   CAST(row_number() OVER position_order AS INTEGER) AS position_order_rank,
                   CAST(row_number() OVER available_position_order AS INTEGER) AS available_position_order_rank,
                   CAST(count(*) FILTER (WHERE coalesce(c.report_status, '') IN ('Out', 'Doubtful')) OVER (position_order ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) > 0 AS BOOLEAN) AS higher_ranked_teammate_out_or_doubtful
            FROM candidates_one_per_game c
            WINDOW position_order AS (PARTITION BY c.game_id, c.team, c.classic_position ORDER BY (c.slot_depth_rank IS NULL), c.is_listed_fullback, coalesce(c.slot_depth_rank, 99), c.prior_offense_snap_share_l8 DESC NULLS LAST, c.gsis_id),
                   available_position_order AS (PARTITION BY c.game_id, c.team, c.classic_position ORDER BY CASE WHEN c.is_available THEN 0 ELSE 1 END, (c.slot_depth_rank IS NULL), c.is_listed_fullback, coalesce(c.slot_depth_rank, 99), c.prior_offense_snap_share_l8 DESC NULLS LAST, c.gsis_id)
        ),
        candidates AS (
            SELECT c.*,
                   c.is_available AND c.slot_depth_rank IS NOT NULL AND c.available_position_order_rank <= {_listed_starters_at_position_sql("c.classic_position")} AS is_available_listed_starter
            FROM candidates_ranked c
        ),
        available_starter_history AS (
            SELECT gsis_id, kickoff_utc, is_available_listed_starter
            FROM candidates
            WHERE is_available
        ),
        returning_and_active_by_candidate AS (
            SELECT c.game_id, c.gsis_id,
                   least(1.0, coalesce(sum(coalesce(r.prior_team_carry_share_l8, 0.0) ORDER BY r.gsis_id) FILTER (WHERE r.gsis_id != c.gsis_id AND r.is_available AND r.consecutive_team_games_missed >= 2), 0.0)) AS same_position_returning_carry_share,
                   coalesce(sum(coalesce(r.prior_offense_snap_share_l8, 0.0) ORDER BY r.gsis_id) FILTER (WHERE r.gsis_id != c.gsis_id AND r.is_available AND r.consecutive_team_games_missed >= 2), 0.0) AS same_position_returning_snap_share_raw,
                   least(1.0, coalesce(sum(coalesce(r.prior_receiving_target_share_l8, 0.0) ORDER BY r.gsis_id) FILTER (WHERE r.gsis_id != c.gsis_id AND r.is_available AND r.consecutive_team_games_missed >= 2), 0.0)) AS same_position_returning_target_share,
                   coalesce(sum(coalesce(r.prior_team_carry_share_l8, 0.0) ORDER BY r.gsis_id) FILTER (WHERE r.is_available), 0.0) AS pos_active_carry_share
            FROM candidates c
            JOIN candidates r ON r.game_id = c.game_id AND r.team = c.team AND r.classic_position = c.classic_position
            GROUP BY c.game_id, c.gsis_id
        ),
        candidate_played_outcomes AS (
            SELECT c.gsis_id, c.kickoff_utc, c.game_id, ({_OFFENSIVE_GAME_SQL}) AS played_offense,
                   (({_OFFENSIVE_GAME_SQL}) AND (c.report_status IN ('Out', 'Doubtful', 'Questionable') OR c.injury_category NOT IN ('none', 'illness_rest'))) AS played_on_injury_report,
                   ((NOT ({_OFFENSIVE_GAME_SQL})) AND (c.report_status IN ('Out', 'Doubtful', 'Questionable') OR c.injury_category NOT IN ('none', 'illness_rest') OR c.is_gameday_inactive)) AS missed_with_injury
            FROM candidates c JOIN team_games tg ON tg.game_id = c.game_id AND tg.team = c.team
            LEFT JOIN core.player_game pg ON pg.game_id = c.game_id AND pg.gsis_id = c.gsis_id WHERE tg.is_played
        ),
        candidate_offense_rolling AS (
            SELECT gsis_id, kickoff_utc,
                   avg(CASE WHEN played_offense THEN 1.0 ELSE 0.0 END) OVER w_cand8 AS prior_candidate_played_offense_rate_l8,
                   played_on_injury_report AS last_played_on_injury_report,
                   missed_with_injury AS last_missed_with_injury,
                   cand_seq - max(CASE WHEN missed_with_injury THEN cand_seq END) OVER (PARTITION BY gsis_id ORDER BY kickoff_utc, game_id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) + 1 AS games_since_last_injury_absence
            FROM (
                SELECT *, row_number() OVER (PARTITION BY gsis_id ORDER BY kickoff_utc, game_id) AS cand_seq
                FROM candidate_played_outcomes
            )
            WINDOW w_cand8 AS (PARTITION BY gsis_id ORDER BY kickoff_utc, game_id ROWS BETWEEN 7 PRECEDING AND CURRENT ROW)
        ),
        player_rolling_season AS (
            SELECT gsis_id, season, kickoff_utc, CAST(count(*) OVER ws AS INTEGER) AS prior_offense_games_season, {_season_window_selects(_PLAYER_WINDOWED_STATS)}
            FROM player_played_stats
            WINDOW ws AS (PARTITION BY gsis_id, season ORDER BY kickoff_utc, game_id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
        ),
        prior_l4_contributors AS (
            SELECT tg.game_id AS target_game_id, tg.team, tg.season, tg.week, con.gsis_id, max(con.played_classic_position) AS contributor_position,
                   sum(coalesce(con.target_share, 0.0) ORDER BY con.team_played_seq) / least(tg.last_team_seq, 4) AS contributor_target_share_l4,
                   sum(coalesce(con.air_yards_share, 0.0) ORDER BY con.team_played_seq) / least(tg.last_team_seq, 4) AS contributor_air_yards_share_l4,
                   sum(coalesce(con.team_carry_share, 0.0) ORDER BY con.team_played_seq) / least(tg.last_team_seq, 4) AS contributor_carry_share_l4,
                   sum(coalesce(con.offense_snap_share, 0.0) ORDER BY con.team_played_seq) / least(tg.last_team_seq, 4) AS contributor_offense_snap_share_l4
            FROM target_team_prior_seq tg
            JOIN player_played_stats con ON con.team = tg.team AND con.team_played_seq BETWEEN tg.last_team_seq - 3 AND tg.last_team_seq
            WHERE tg.last_team_seq IS NOT NULL GROUP BY tg.game_id, tg.team, tg.season, tg.week, tg.last_team_seq, con.gsis_id
        ),
        absent_l4_contributors AS (
            SELECT con.target_game_id AS game_id, con.team, con.gsis_id AS absent_gsis_id, con.contributor_position,
                   con.contributor_target_share_l4, con.contributor_air_yards_share_l4, con.contributor_carry_share_l4, con.contributor_offense_snap_share_l4
            FROM prior_l4_contributors con
            LEFT JOIN core.player_week_availability av ON av.season = con.season AND av.week = con.week AND av.team = con.team AND av.gsis_id = con.gsis_id
            WHERE av.gsis_id IS NULL OR coalesce(av.report_status, '') IN ('Out', 'Doubtful') OR av.roster_status NOT IN ('ACT', 'INA')
        ),
        position_snap_totals AS (
            SELECT target_game_id AS game_id, team, contributor_position, sum(contributor_offense_snap_share_l4 ORDER BY gsis_id) AS position_offense_snap_share_l4
            FROM prior_l4_contributors WHERE contributor_position IS NOT NULL GROUP BY target_game_id, team, contributor_position
        ),
        vacated_by_candidate AS (
            SELECT c.game_id, c.gsis_id, {vacated_team_selects},
                   coalesce(sum(ac.contributor_carry_share_l4 ORDER BY ac.absent_gsis_id) FILTER (WHERE ac.absent_gsis_id != c.gsis_id AND ac.contributor_position = c.classic_position), 0.0) AS same_position_vacated_carry_share_l4,
                   max(ps.position_offense_snap_share_l4) AS position_offense_snap_share_l4,
                   coalesce(sum(ac.contributor_offense_snap_share_l4 ORDER BY ac.absent_gsis_id) FILTER (WHERE ac.absent_gsis_id != c.gsis_id AND ac.contributor_position = c.classic_position) / NULLIF(max(ps.position_offense_snap_share_l4), 0), 0.0) AS same_position_vacated_snap_share_l4
            FROM candidates c
            LEFT JOIN absent_l4_contributors ac ON ac.game_id = c.game_id AND ac.team = c.team
            LEFT JOIN position_snap_totals ps ON ps.game_id = c.game_id AND ps.team = c.team AND ps.contributor_position = c.classic_position
            GROUP BY c.game_id, c.gsis_id
        )
        SELECT c.game_id, c.gsis_id, coalesce(p.full_name, c.depth_chart_full_name) AS full_name, c.season, c.week, c.game_type,
               c.kickoff_utc, c.team, c.opponent, c.is_played, c.classic_position,
               round(date_diff('day', p.birth_date, c.gameday) / 365.25, 2) AS age_years,
               CASE WHEN p.rookie_season IS NOT NULL THEN greatest(c.season - p.rookie_season, 0) END AS seasons_since_rookie,
               p.draft_round, p.draft_pick, {weight_expr} AS player_weight_pounds,
               c.on_active_roster, c.report_status, c.practice_status, c.is_resting_veteran,
               tr.injury_report_has_game_statuses,
               c.injury_category, c.is_injured_reserve_designated_return, c.is_gameday_inactive,
               c.wednesday_practice_status, c.thursday_practice_status, c.friday_practice_status, c.practice_trajectory_score,
               coalesce(ofr.last_played_on_injury_report, false) AS played_on_injury_report_last_week,
               coalesce(ofr.last_missed_with_injury, false) AS missed_previous_game_with_injury,
               CAST(ofr.games_since_last_injury_absence AS INTEGER) AS games_since_last_injury_absence,
               c.team_active_offense_candidates, c.position_active_candidates,
               c.depth_source_kind, c.position_order_rank, c.is_listed_fullback,
               c.slot_depth_rank IS NOT NULL AND c.position_order_rank <= {_listed_starters_at_position_sql("c.classic_position")} AS is_listed_starter,
               c.available_position_order_rank, c.is_available_listed_starter,
               c.is_available_listed_starter AND coalesce(prev_st.is_available_listed_starter, true) = false AS is_newly_promoted_starter,
               coalesce(tr.projected_starting_qb_id = c.gsis_id, false) AS is_projected_starting_qb, c.higher_ranked_teammate_out_or_doubtful,
               c.consecutive_team_games_missed, c.is_same_team_as_prior_season,
               {vac_cols},
               coalesce(ret.same_position_returning_carry_share, 0.0) AS same_position_returning_carry_share,
               least(1.0, coalesce(ret.same_position_returning_snap_share_raw, 0.0) / greatest(coalesce(vac.position_offense_snap_share_l4, 1.0), 1.0)) AS same_position_returning_snap_share,
               coalesce(ret.same_position_returning_target_share, 0.0) AS same_position_returning_target_share,
               CASE WHEN c.is_available AND coalesce(ret.pos_active_carry_share, 0.0) > 0.0
                    THEN least(greatest(1.0 - coalesce(c.prior_team_carry_share_l8, 0.0), 0.0), coalesce(vac.same_position_vacated_carry_share_l4, 0.0) * (coalesce(c.prior_team_carry_share_l8, 0.0) / ret.pos_active_carry_share))
                    ELSE 0.0 END AS renormalized_vacated_carry_share_gain,
               coalesce(rw.prior_offense_games_l3, 0) AS prior_offense_games_l3, coalesce(rw.prior_offense_games_l8, 0) AS prior_offense_games_l8,
               coalesce(sw.prior_offense_games_season, 0) AS prior_offense_games_season, ofr.prior_candidate_played_offense_rate_l8,
               str.special_teams_snap_share_l8, str.special_teams_snap_share_ewma,
               {_window_columns(_PLAYER_WINDOWED_STATS, rolling="rw", season="sw")},
               {tr_copy}, {tr_team}, {orow_opp},
               CASE c.classic_position WHEN 'QB' THEN orow.def_qb_draftkings_points_allowed_per_game_l8 WHEN 'RB' THEN orow.def_rb_draftkings_points_allowed_per_game_l8
                    WHEN 'WR' THEN orow.def_wr_draftkings_points_allowed_per_game_l8 WHEN 'TE' THEN orow.def_te_draftkings_points_allowed_per_game_l8 END AS opponent_def_same_position_draftkings_points_allowed_per_game_l8,
               CASE c.classic_position WHEN 'RB' THEN orow.def_rb_targets_allowed_per_game_l8 WHEN 'WR' THEN orow.def_wr_targets_allowed_per_game_l8
                    WHEN 'TE' THEN orow.def_te_targets_allowed_per_game_l8 END AS opponent_def_same_position_targets_allowed_per_game_l8,
               orow.def_rb_rushing_yards_allowed_per_game_l8 AS opponent_def_rb_rushing_yards_allowed_per_game_l8,
               CASE WHEN c.is_played THEN (pg.gsis_id IS NOT NULL) END AS in_player_game,
               CASE WHEN c.is_played THEN (coalesce(pg.offense_snaps, 0) > 0) END AS realized_played_offense_snap,
               {realized_pg_selects},
               CASE WHEN c.is_played THEN CAST(coalesce(pg.passing_2pt_conversions, 0) + coalesce(pg.rushing_2pt_conversions, 0) + coalesce(pg.receiving_2pt_conversions, 0) AS DOUBLE) END AS realized_two_point_conversions,
               CASE WHEN c.is_played THEN CAST(coalesce(pg.special_teams_tds, 0) + coalesce(pg.offensive_fumble_recovery_tds, 0) AS DOUBLE) END AS realized_return_and_offensive_fumble_recovery_tds,
               {realized_bonus_selects},
               CASE WHEN c.is_played THEN dk_offense_points_row(pg) END AS realized_draftkings_offense_points
        FROM candidates c
        LEFT JOIN core.player p ON p.gsis_id = c.gsis_id
        LEFT JOIN read_parquet('{team_features_path}') tr ON tr.game_id = c.game_id AND tr.team = c.team
        LEFT JOIN read_parquet('{team_features_path}') orow ON orow.game_id = c.game_id AND orow.team = c.opponent
        ASOF LEFT JOIN player_rolling_cross rw ON rw.gsis_id = c.gsis_id AND rw.kickoff_utc < c.kickoff_utc
        ASOF LEFT JOIN player_st_rolling str ON str.gsis_id = c.gsis_id AND str.kickoff_utc < c.kickoff_utc
        ASOF LEFT JOIN player_rolling_season sw ON sw.gsis_id = c.gsis_id AND sw.season = c.season AND sw.kickoff_utc < c.kickoff_utc
        ASOF LEFT JOIN candidate_offense_rolling ofr ON ofr.gsis_id = c.gsis_id AND ofr.kickoff_utc < c.kickoff_utc
        ASOF LEFT JOIN available_starter_history prev_st ON prev_st.gsis_id = c.gsis_id AND prev_st.kickoff_utc < c.kickoff_utc
        LEFT JOIN returning_and_active_by_candidate ret ON ret.game_id = c.game_id AND ret.gsis_id = c.gsis_id
        LEFT JOIN vacated_by_candidate vac ON vac.game_id = c.game_id AND vac.gsis_id = c.gsis_id
        LEFT JOIN core.player_game pg ON c.is_played AND pg.game_id = c.game_id AND pg.gsis_id = c.gsis_id
        ORDER BY c.game_id, c.gsis_id
    """
    return _write_feature_parquet(connection, query, staged_features_dir / "player_game_features.parquet")


_FORBIDDEN_FEATURE_COLUMNS = frozenset(
    {"career_position", "latest_team", "years_of_experience", "status_description_abbr", "temp", "wind"}
)
_VEGAS_FEATURE_COLUMNS = frozenset(
    split_names(
        "favored_by total_line team_implied_total opponent_implied_total team_vig_free_win_probability line_as_of_utc "
        "spread_line home_implied_total away_implied_total home_moneyline away_moneyline "
        "home_vig_free_win_probability away_vig_free_win_probability home_spread_odds away_spread_odds over_odds under_odds "
        "prior_games_with_expected_fantasy_points_l8 expected_total_fantasy_points_l8 "
        "expected_total_fantasy_points_l3 expected_receptions_l8 expected_total_touchdown_l8 "
        "fantasy_points_over_expected_l8"
    )
)
_UNPLAYED_TEAM_GAMES_SQL = " UNION ALL ".join(
    f"SELECT game_id, season, week, kickoff_utc, {side}_team AS team FROM core.game WHERE season >= {STRICT_MIN_SEASON} AND home_score IS NULL"
    for side in ("home", "away")
)
_GAME_COLUMNS_KNOWN_ONLY_AFTER_KICKOFF = split_names(
    "home_score away_score result total overtime box_scores_add_up temp wind referee home_qb_id away_qb_id home_qb_name away_qb_name"
)
_GAME_BETTING_LINE_COLUMNS = frozenset(
    split_names(
        "spread_line total_line home_implied_total away_implied_total home_moneyline away_moneyline "
        "home_vig_free_win_probability away_vig_free_win_probability home_spread_odds away_spread_odds over_odds under_odds"
    )
)
# A week whose depth charts still list a player who had joined another team (docs/DATA_VERIFICATION.md 3.4).
_WEEKS_REBUILT_BEFORE_KICKOFF = ((2016, 9),)
_PLAYER_COLUMNS_KEPT_FOR_A_CAREER = frozenset(
    split_names(
        "gsis_id full_name common_first_name first_name last_name short_name football_name suffix esb_id nfl_id pfr_id "
        "pff_id otc_id espn_id smart_id sleeper_id yahoo_id birth_date college_name college_conference rookie_season "
        "draft_year draft_round draft_pick draft_team weight"
    )
)
_PLAYER_GAME_LABELS_OF_TODAY = ("career_position", "position_group", "headshot_url")
_OUTCOME_COLUMNS = frozenset({"is_played", "in_player_game"})
_COLUMNS_FILLED_BY_THE_WEEKS_INJURY_REPORTS = frozenset(
    {
        "report_status",
        "practice_status",
        "injury_category",
        "wednesday_practice_status",
        "thursday_practice_status",
        "friday_practice_status",
    }
)
_COLUMNS_FILLED_ONLY_FOR_CANDIDATES_ON_THE_CHART = frozenset({"depth_source_kind"})
_FEWEST_NEXT_GAMES_JUDGED = 18
_PER_GAME_COLUMNS_WITHOUT_A_STEADY_LEAGUE_MEAN = frozenset(
    split_names(
        "def_draftkings_dst_points_per_game_l3 def_draftkings_dst_points_per_game_l8 "
        "def_draftkings_dst_points_per_game_season def_fumble_recoveries_per_game_l3 def_fumble_recoveries_per_game_l8 "
        "def_fumble_recoveries_per_game_season def_interceptions_per_game_l3 def_interceptions_per_game_l8 "
        "def_interceptions_per_game_season def_sacks_per_game_l3 def_sacks_per_game_season def_takeaways_per_game_l3 "
        "def_takeaways_per_game_season def_td_and_safety_events_per_game_l16 "
        "def_te_draftkings_points_allowed_per_game_season off_goalline_plays_per_game_l3 off_goalline_plays_per_game_l8 "
        "off_goalline_plays_per_game_season off_redzone_plays_per_game_season off_turnovers_per_game_l3 "
        "off_turnovers_per_game_season projected_qb_rush_yards_per_game_l8 "
        "opponent_def_draftkings_dst_points_per_game_l8 opponent_def_fumble_recoveries_per_game_l8 "
        "opponent_def_interceptions_per_game_l8"
    )
)
_LEAGUE_MEAN_BAND_FLOOR = 0.75
_SEASON_WINDOW_GAMES_HELD_TO_THE_BAND = 3
_LEAST_SHARE_OF_LISTED_STARTERS_AMONG_THE_SNAP_LEADERS = {"QB": 0.80, "RB": 0.60, "WR": 0.75, "TE": 0.65}
_WORDS_OF_A_FRACTION = ("rate", "share", "probability")
_WORDS_OF_A_RATE_LESS_ITS_EXPECTED_RATE = "rate_over_expected"
_WORDS_OF_A_SHARE_OF_AIR_YARDS = "air_yards_share"
_ROUNDING_ALLOWED_PAST_A_RANGE = 1e-9

_SOURCE_COUNTS: tuple[tuple[str, str, int | None], ...] = (
    ("prior_games_with_ngs_passing_l8", "ngs_passing_aggressiveness_l8", None),
    ("prior_games_with_ngs_rushing_l8", "ngs_rushing_yards_over_expected_per_carry_l8", 2018),
    ("prior_games_with_ngs_receiving_l8", "ngs_receiving_separation_yards_l8", None),
    ("prior_games_with_pfr_passing_l8", "pfr_passing_pressure_rate_l8", 2018),
    ("prior_games_with_pfr_rushing_l8", "pfr_rushing_yards_after_contact_per_carry_l8", 2018),
    ("prior_games_with_pfr_receiving_l8", "pfr_receiving_drop_rate_l8", 2018),
)


def _is_outcome_column(column: str) -> bool:
    return column.startswith("realized_") or column in _OUTCOME_COLUMNS


def _name_has_words(column: str, words: str) -> bool:
    return f"_{words}_" in f"_{column}_"


def _range_its_name_gives(column: str) -> tuple[float, float] | None:
    if _is_outcome_column(column) or _name_has_words(column, _WORDS_OF_A_SHARE_OF_AIR_YARDS):
        return None
    if _name_has_words(column, _WORDS_OF_A_RATE_LESS_ITS_EXPECTED_RATE):
        return (-1.0, 1.0)
    return (0.0, 1.0) if any(_name_has_words(column, w) for w in _WORDS_OF_A_FRACTION) else None


def _float_columns_and_their_ranges_sql(table_name: str, table_path: str, column_types: dict[str, str]) -> str:
    cols = [c for c, dt in column_types.items() if dt in ("FLOAT", "DOUBLE")]
    ranges = [_range_its_name_gives(c) for c in cols]
    return (
        f"SELECT '{table_name}' AS table_name, unnest([{', '.join(f'{c!r}' for c in cols)}]) AS column_name, "
        f"unnest([{', '.join('NULL' if r is None else str(r[0]) for r in ranges)}]::DOUBLE[]) AS lowest_allowed, "
        f"unnest([{', '.join('NULL' if r is None else str(r[1]) for r in ranges)}]::DOUBLE[]) AS highest_allowed, "
        f"unnest(values_not_finite) AS values_not_finite, unnest(lowest_values) AS lowest_value, unnest(highest_values) AS highest_value "
        f"FROM (SELECT [{', '.join(f'count_if(NOT isfinite({quote_name(c)}))' for c in cols)}] AS values_not_finite, "
        f"[{', '.join(f'min({quote_name(c)})' for c in cols)}] AS lowest_values, "
        f"[{', '.join(f'max({quote_name(c)})' for c in cols)}] AS highest_values FROM read_parquet('{table_path}'))"
    )


def _next_games_sql(team_features: str) -> str:
    return f"SELECT game_id, team, season, week FROM read_parquet('{team_features}') WHERE NOT is_played QUALIFY row_number() OVER (PARTITION BY team ORDER BY kickoff_utc, game_id) = 1"


def _columns_filled_less_on_next_games_sql(connection: duckdb.DuckDBPyConnection, features_dir: Path) -> str:
    chart_cols = ", ".join(f"'{c}'" for c in sorted(_COLUMNS_FILLED_ONLY_FOR_CANDIDATES_ON_THE_CHART))
    team_features = sql_path(features_dir / "team_game_features.parquet")
    excluded = _COLUMNS_FILLED_BY_THE_WEEKS_INJURY_REPORTS
    filled_by_group = []
    for spec in FEATURE_TABLE_SPECS:
        tpath = sql_path(features_dir / f"{spec.name}.parquet")
        cols = [c for c in parquet_column_types(connection, tpath) if not _is_outcome_column(c) and c not in excluded]
        for cmp_cols, pos_expr in (
            ([c for c in cols if c not in _COLUMNS_FILLED_ONLY_FOR_CANDIDATES_ON_THE_CHART], "CAST(NULL AS VARCHAR)"),
            ([c for c in cols if c in _COLUMNS_FILLED_ONLY_FOR_CANDIDATES_ON_THE_CHART], "fr.classic_position"),
        ):
            if cmp_cols:
                filled_by_group.append(
                    f"SELECT '{spec.name}' AS table_name, week, played_earlier_this_season, is_next_game, classic_position, row_count, "
                    f"unnest([{', '.join(f'{c!r}' for c in cmp_cols)}]) AS column_name, unnest(filled_counts) AS filled_rows "
                    f"FROM (SELECT tg.week, tg.played_earlier_this_season, tg.is_next_game, {pos_expr} AS classic_position, count(*) AS row_count, "
                    f"[{', '.join(f'count(fr.{quote_name(c)})' for c in cmp_cols)}] AS filled_counts "
                    f"FROM read_parquet('{tpath}') fr JOIN team_games_compared tg USING (game_id, team) GROUP BY ALL)"
                )
    return f"""
        WITH team_games AS (
            SELECT game_id, team, season, week, kickoff_utc, is_played,
                   count(*) FILTER (WHERE is_played) OVER (PARTITION BY season, team ORDER BY kickoff_utc, game_id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) > 0 AS played_earlier_this_season
            FROM read_parquet('{team_features}')
        ),
        next_games AS ({_next_games_sql(team_features)}),
        team_games_compared AS (
            SELECT tg.game_id, tg.team, tg.week, tg.played_earlier_this_season, ng.game_id IS NOT NULL AS is_next_game
            FROM team_games tg LEFT JOIN next_games ng USING (game_id, team)
            WHERE ng.game_id IS NOT NULL OR (tg.is_played AND tg.week IN (SELECT week FROM next_games) AND tg.season < (SELECT min(season) FROM next_games))
        ),
        filled_by_group AS ({" UNION ALL ".join(filled_by_group)}),
        groups_compared AS (
            SELECT table_name, column_name, ng.classic_position, ref.row_count AS reference_rows, ref.filled_rows / ref.row_count AS reference_fill,
                   ng.row_count AS next_game_rows, ng.filled_rows AS next_game_filled_rows
            FROM filled_by_group ng JOIN filled_by_group ref USING (table_name, column_name, week, played_earlier_this_season)
            WHERE ng.is_next_game AND NOT ref.is_next_game AND ng.classic_position IS NOT DISTINCT FROM ref.classic_position
        ),
        compared AS (
            SELECT table_name, column_name, classic_position, sum(reference_rows) AS reference_rows,
                   sum(next_game_rows * reference_fill) / sum(next_game_rows) AS reference_fill,
                   sqrt(sum(next_game_rows * reference_fill * (1 - reference_fill))) / sum(next_game_rows) AS standard_error,
                   sum(next_game_rows) AS next_game_rows, sum(next_game_filled_rows) / sum(next_game_rows) AS next_game_fill
            FROM groups_compared GROUP BY table_name, column_name, classic_position
        ),
        judged AS (
            SELECT *, CASE WHEN reference_fill >= 0.5 AND column_name NOT IN ({chart_cols}) THEN reference_fill - 0.10 WHEN reference_fill >= 0.05 THEN 0.5 * reference_fill END
                      - CASE WHEN column_name IN ({chart_cols}) THEN 0 ELSE 2 * standard_error END AS lowest_passing_fill
            FROM compared
        )
        SELECT table_name, column_name, reference_rows, round(reference_fill, 3) AS reference_fill, next_game_rows,
               round(next_game_fill, 3) AS next_game_fill, round(lowest_passing_fill, 3) AS lowest_passing_fill, classic_position
        FROM judged
        WHERE next_game_fill < lowest_passing_fill
          AND (SELECT count(*) FROM next_games) >= {_FEWEST_NEXT_GAMES_JUDGED}
        ORDER BY reference_fill - next_game_fill DESC, table_name DESC, column_name, classic_position"""


def _stems_published_at_both(columns: Sequence[str], window: str, twin: str) -> list[str]:
    return [
        c.removesuffix(window) for c in columns if c.endswith(window) and f"{c.removesuffix(window)}{twin}" in columns
    ]


def _core_games_played_sql(core_rows: str, columns: str) -> str:
    return f"(SELECT {columns}, game.game_id, game.season, game.kickoff_utc FROM {core_rows} core_row JOIN core.game game USING (game_id) WHERE game.home_score IS NOT NULL AND game.season >= {_LOOKBACK_MIN_SEASON})"


def _games_played_before_kickoff_sql(feature_rows: str, row_key: str, core_rows: str, counts: str) -> str:
    played = _core_games_played_sql(core_rows, f"core_row.{row_key}")
    return (
        f"(SELECT game_id, {row_key}, {counts}_l3, {counts}_l8, {counts}_season, games_played_before, games_played_before_this_season "
        f"FROM (SELECT game_id, {row_key}, {counts}_l3, {counts}_l8, {counts}_season, row_kind, "
        f"coalesce(sum(row_kind) OVER (PARTITION BY {row_key} ORDER BY kickoff_utc ASC NULLS FIRST, row_kind ASC ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), 0) AS games_played_before, "
        f"coalesce(sum(row_kind) OVER (PARTITION BY {row_key}, season ORDER BY kickoff_utc ASC NULLS FIRST, row_kind ASC ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), 0) AS games_played_before_this_season "
        f"FROM (SELECT fr.game_id, fr.{row_key}, fr.season, fr.kickoff_utc, fr.{counts}_l3, fr.{counts}_l8, fr.{counts}_season, 0 AS row_kind FROM {feature_rows} fr "
        f"UNION ALL SELECT CAST(NULL AS VARCHAR), p.{row_key}, p.season, p.kickoff_utc, NULL, NULL, NULL, 1 FROM {played} p WHERE p.kickoff_utc IS NOT NULL)) WHERE row_kind = 0)"
    )


def _average_of_the_last_16_games_sql(
    feature_rows: str, row_key: str, core_rows: str, value: str, column: str, half_life_in_games: int | None
) -> str:
    played = _core_games_played_sql(core_rows, f"core_row.{row_key}, {value} AS game_value")
    if half_life_in_games is None:
        played_avg = f"(SELECT {row_key}, kickoff_utc, avg(game_value) OVER (PARTITION BY {row_key} ORDER BY kickoff_utc ASC, game_id ASC ROWS BETWEEN 15 PRECEDING AND CURRENT ROW) AS average_of_the_last_16_games FROM {played})"
    else:
        played_avg = (
            f"(SELECT {row_key}, kickoff_utc, "
            f"list_sum(list_transform(range(len(vals)), lambda i: vals[len(vals) - i] * pow(2, -i / {half_life_in_games}))) / "
            f"list_sum(list_transform(range(len(vals)), lambda i: pow(2, -i / {half_life_in_games}))) AS average_of_the_last_16_games "
            f"FROM (SELECT {row_key}, kickoff_utc, list(game_value) OVER (PARTITION BY {row_key} ORDER BY kickoff_utc ASC, game_id ASC ROWS BETWEEN 15 PRECEDING AND CURRENT ROW) AS vals FROM {played}))"
        )
    return f"(SELECT fr.game_id, fr.{row_key}, fr.{column}, p.average_of_the_last_16_games FROM {feature_rows} fr ASOF LEFT JOIN {played_avg} p ON fr.{row_key} = p.{row_key} AND fr.kickoff_utc > p.kickoff_utc)"


def _projected_quarterbacks_last_games_sql(team_features: str) -> str:
    qb_games = "(SELECT * FROM core.player_game pg WHERE pg.roster_position = 'QB' OR coalesce(pg.attempts, 0) > 0)"
    started = (
        "core_row.gsis_id = CASE WHEN core_row.team = game.home_team THEN game.home_qb_id ELSE game.away_qb_id END"
    )
    played = _core_games_played_sql(
        qb_games,
        f"core_row.gsis_id, {started} AS was_starter, coalesce(core_row.attempts, 0) AS attempts, coalesce(core_row.sacks_suffered, 0) AS sacks_suffered",
    )
    qb_roll = (
        f"(SELECT gsis_id, kickoff_utc, "
        f"count(*) FILTER (WHERE was_starter) OVER (PARTITION BY gsis_id ORDER BY kickoff_utc ASC, game_id ASC ROWS BETWEEN 15 PRECEDING AND CURRENT ROW) AS starts_in_his_last_16_games, "
        f"sum(sacks_suffered) OVER (PARTITION BY gsis_id ORDER BY kickoff_utc ASC, game_id ASC ROWS BETWEEN 7 PRECEDING AND CURRENT ROW) / "
        f"NULLIF(sum(attempts + sacks_suffered) OVER (PARTITION BY gsis_id ORDER BY kickoff_utc ASC, game_id ASC ROWS BETWEEN 7 PRECEDING AND CURRENT ROW), 0) AS sack_rate_in_his_last_8_games "
        f"FROM {played})"
    )
    return (
        f"(SELECT fr.game_id, fr.team, fr.projected_qb_prior_starts_l16, fr.projected_qb_sack_rate_l8, "
        f"coalesce(p.starts_in_his_last_16_games, 0) AS starts_in_his_last_16_games, p.sack_rate_in_his_last_8_games "
        f"FROM read_parquet('{team_features}') fr ASOF LEFT JOIN {qb_roll} p ON fr.projected_starting_qb_id = p.gsis_id AND fr.kickoff_utc > p.kickoff_utc)"
    )


def _windows_holding_the_same_games_differ_sql(
    team_features: str, team_columns: Sequence[str], player_features: str, player_columns: Sequence[str]
) -> str:
    team, player = (
        ("team_game_features", f"read_parquet('{team_features}')", "team"),
        ("player_game_features", f"read_parquet('{player_features}')", "gsis_id"),
    )
    off_games = f"(SELECT * FROM core.player_game pg WHERE {_OFFENSIVE_GAME_SQL})"
    usage_stems = _stems_published_at_both(player_columns, "_l1", "_ewma")
    rules: list[tuple[tuple[str, str, str], str, str, list[tuple[str, str]]]] = [
        (
            (tn, _games_played_before_kickoff_sql(fr, rk, cr, cnt), rk),
            "true",
            f"{cnt} counts prior played games",
            [
                (f"{cnt}_l3", "least(3, games_played_before)"),
                (f"{cnt}_l8", "least(8, games_played_before)"),
                (f"{cnt}_season", "games_played_before_this_season"),
            ],
        )
        for (tn, fr, rk), cr, cnt in (
            (team, "core.team_game", "off_prior_games"),
            (player, off_games, "prior_offense_games"),
        )
    ]
    rules.extend(
        (
            tbl,
            f"{g_col} = {n_g}",
            f"{win} equals _season after {n_g} season games",
            [(f"{s}{win}", f"{s}_season") for s in _stems_published_at_both(cols, win, "_season")],
        )
        for win, n_g in (("_l3", 3), ("_l8", 8))
        for tbl, cols, g_col in (
            (team, team_columns, "off_prior_games_season"),
            (player, player_columns, "prior_offense_games_season"),
        )
    )
    rules.extend(
        [
            (
                player,
                "prior_offense_games_l8 = 1",
                "_l3/_l8/_ewma equal _l1 after 1 game",
                [(f"{s}{w}", f"{s}_l1") for s in usage_stems for w in ("_l3", "_l8", "_ewma")],
            ),
            (
                player,
                "prior_offense_games_l8 = 2",
                "_ewma matches 2-game half-life=4 weight",
                [
                    (f"{s}_ewma", f"((2 * {s}_l3 - {s}_l1) + pow(2, 1 / 4) * {s}_l1) / (1 + pow(2, 1 / 4))")
                    for s in usage_stems
                ],
            ),
            (
                (
                    "team_game_features",
                    _average_of_the_last_16_games_sql(
                        team[1],
                        "team",
                        "core.team_game",
                        "dk_dst_touchdowns_row(core_row) + CAST(coalesce(core_row.def_safeties, 0) AS DOUBLE)",
                        "def_td_and_safety_events_per_game_l16",
                        None,
                    ),
                    "team",
                ),
                "true",
                "def_td_and_safety_events_per_game_l16 matches last 16 games",
                [("def_td_and_safety_events_per_game_l16", "average_of_the_last_16_games")],
            ),
            (
                (
                    "player_game_features",
                    _average_of_the_last_16_games_sql(
                        player[1],
                        "gsis_id",
                        off_games,
                        "coalesce(CAST(core_row.offense_snaps AS DOUBLE), 0.0)",
                        "offense_snaps_ewma",
                        4,
                    ),
                    "gsis_id",
                ),
                "true",
                "offense_snaps_ewma matches last 16 games half-life=4",
                [("offense_snaps_ewma", "average_of_the_last_16_games")],
            ),
            (
                ("team_game_features", _projected_quarterbacks_last_games_sql(team_features), "team"),
                "true",
                "projected_qb_* windows match QB prior games",
                [
                    ("projected_qb_prior_starts_l16", "starts_in_his_last_16_games"),
                    ("projected_qb_sack_rate_l8", "sack_rate_in_his_last_8_games"),
                ],
            ),
        ]
    )
    parts = [
        f"SELECT '{tn}' AS table_name, '{rule}' AS rule, game_id, {rk} AS team_or_gsis_id, "
        f"list_filter([{', '.join(f'CASE WHEN {floats_differ_sql(exp, col)} THEN {col!r} END' for col, exp in pairs)}], lambda c: c IS NOT NULL) AS columns_that_differ "
        f"FROM {tbl} WHERE {rows}"
        for (tn, tbl, rk), rows, rule, pairs in rules
    ]
    return f"SELECT * FROM ({' UNION ALL '.join(parts)}) WHERE len(columns_that_differ) > 0 ORDER BY table_name DESC, rule, game_id, team_or_gsis_id"


def _source_counts_disagreeing_with_their_averages_sql(player_features: str) -> str:
    def _cond(cnt: str, avg: str, fs: int | None) -> str:
        rule = f"({avg} IS NULL) IS DISTINCT FROM ({cnt} = 0) OR {cnt} > prior_offense_games_l8"
        if fs is not None:
            rule += f" OR (season < {fs} AND {cnt} > 0)"
        return f"CASE WHEN {rule} THEN '{cnt}' END"

    exprs = ", ".join(_cond(cnt, avg, fs) for cnt, avg, fs in _SOURCE_COUNTS)
    return (
        f"SELECT * FROM (SELECT game_id, gsis_id, season, prior_offense_games_l8, "
        f"list_filter([{exprs}], lambda c: c IS NOT NULL) AS counts_that_disagree FROM read_parquet('{player_features}')) "
        f"WHERE len(counts_that_disagree) > 0 ORDER BY game_id, gsis_id"
    )


class FeaturesRebuiltBeforeKickoff(NamedTuple):
    """Feature tables built from core tables as they stood before the first kickoff of a week."""

    season: int
    week: int
    first_kickoff: datetime
    features_dir: Path

    @property
    def week_label(self) -> str:
        return f"{self.season} week {self.week}"

    @property
    def first_kickoff_sql(self) -> str:
        return f"TIMESTAMPTZ '{self.first_kickoff.isoformat()}'"


def _weeks_to_rebuild_before_kickoff(
    connection: duckdb.DuckDBPyConnection, core_dir: Path
) -> dict[tuple[int, int], datetime]:
    rows = connection.sql(
        f"SELECT CAST(season AS INTEGER), CAST(week AS INTEGER), min(kickoff_utc) FROM read_parquet('{sql_path(core_dir / 'game.parquet')}') "
        f"WHERE season >= {STRICT_MIN_SEASON} GROUP BY season, week HAVING bool_and(home_score IS NOT NULL)"
    ).fetchall()
    first_ko = {(s, w): ko for s, w, ko in rows}
    chosen = {wk: first_ko[wk] for wk in _WEEKS_REBUILT_BEFORE_KICKOFF if wk in first_ko}
    if first_ko:
        latest = max(first_ko, key=lambda wk: first_ko[wk])
        chosen[latest] = first_ko[latest]
    return dict(sorted(chosen.items()))


def _labels_rotated_sql(source_sql: str, columns: Sequence[str]) -> str:
    rots = "".join(
        f", rotation_{i} AS (SELECT label, coalesce(lead(label) OVER (ORDER BY label), min(label) OVER ()) AS next_label "
        f"FROM (SELECT DISTINCT {quote_name(c)} AS label FROM source WHERE {quote_name(c)} IS NOT NULL))"
        for i, c in enumerate(columns)
    )
    rotated = ", ".join(f"rotation_{i}.next_label AS {quote_name(c)}" for i, c in enumerate(columns))
    joins = "".join(
        f" LEFT JOIN rotation_{i} ON rotation_{i}.label = source.{quote_name(c)}" for i, c in enumerate(columns)
    )
    return f"WITH source AS ({source_sql}){rots} SELECT source.* REPLACE ({rotated}) FROM source{joins}"


def _game_columns_emptied_before(rebuilt: FeaturesRebuiltBeforeKickoff) -> dict[str, str]:
    from_ko = f"kickoff_utc >= {rebuilt.first_kickoff_sql}"
    return dict.fromkeys(_GAME_COLUMNS_KNOWN_ONLY_AFTER_KICKOFF, from_ko) | {
        "roof": f"{from_ko} AND roof IN ('open', 'closed')"
    }


def _hardlink_or_copyfile(
    source_path: Path, dest_path: Path, *, link_file: Callable[[Path, Path], None] = os.link
) -> None:
    if dest_path.exists():
        dest_path.unlink()
    try:
        link_file(source_path, dest_path)
    except OSError:
        shutil.copyfile(source_path, dest_path)


def _write_core_as_it_stood_before(
    connection: duckdb.DuckDBPyConnection,
    core_dir: Path,
    dest_dir: Path,
    rebuilt: FeaturesRebuiltBeforeKickoff,
    *,
    link_file: Callable[[Path, Path], None] = os.link,
) -> None:
    """Truncate core tables to pre-kickoff state before `rebuilt` (docs/DATA_VERIFICATION.md 3.4)."""
    season, week, kickoff = rebuilt.season, rebuilt.week, rebuilt.first_kickoff_sql
    games = f"read_parquet('{sql_path(core_dir / 'game.parquet')}')"
    games_before = f"(SELECT game_id FROM {games} WHERE kickoff_utc < {kickoff})"
    through_wk = f"(season < {season} OR (season = {season} AND week <= {week}))"
    game_cols = ", ".join(
        f"CASE WHEN {cond} THEN NULL ELSE {quote_name(col)} END AS {quote_name(col)}"
        for col, cond in _game_columns_emptied_before(rebuilt).items()
    )

    def tbl(name: str) -> str:
        return f"read_parquet('{sql_path(core_dir / f'{name}.parquet')}')"

    def cols_of(name: str) -> list[str]:
        return list(parquet_column_types(connection, sql_path(core_dir / f"{name}.parquet")))

    rows_sql = {
        "game": f"SELECT * REPLACE ({game_cols}) FROM {games} WHERE season < {season} OR (season = {season} AND (game_type = 'REG' OR week <= {week}))",
        "team_game": f"SELECT * FROM {tbl('team_game')} WHERE game_id IN {games_before}",
        "player": _labels_rotated_sql(
            f"SELECT * FROM {tbl('player')}",
            [c for c in cols_of("player") if c not in _PLAYER_COLUMNS_KEPT_FOR_A_CAREER],
        ),
        "player_game": _labels_rotated_sql(
            f"SELECT * FROM {tbl('player_game')} WHERE game_id IN {games_before}",
            [c for c in _PLAYER_GAME_LABELS_OF_TODAY if c in cols_of("player_game")],
        ),
        "player_week_availability": f"SELECT * REPLACE (CASE WHEN season = {season} AND week = {week} AND roster_status = 'INA' THEN 'ACT' ELSE roster_status END AS roster_status) FROM {tbl('player_week_availability')} WHERE {through_wk}",
        "game_depth_chart": f"SELECT * FROM {tbl('game_depth_chart')} WHERE {through_wk}",
    }
    for spec in CORE_TABLE_SPECS:
        if spec.name not in _CORE_TABLES_READ:
            continue
        key_order = ", ".join(quote_name(c) for c in spec.key_columns)
        if not spec.partitioned:
            dst = dest_dir / f"{spec.name}.parquet"
            dst.parent.mkdir(parents=True, exist_ok=True)
            connection.execute(
                f"COPY (SELECT * FROM ({rows_sql[spec.name]}) ORDER BY {key_order}) TO '{sql_path(dst)}' (FORMAT PARQUET, COMPRESSION UNCOMPRESSED)"
            )
            continue
        by_file = {
            Path(fn).name: (s0, s1)
            for fn, s0, s1 in connection.sql(
                f"SELECT filename, min(season), max(season) FROM read_parquet('{sql_path(spec.parquet_glob(core_dir))}', filename = true, union_by_name = true) GROUP BY filename"
            ).fetchall()
        }
        for src_p in spec.list_files(core_dir):
            dst = dest_dir / spec.name / src_p.name
            dst.parent.mkdir(parents=True, exist_ok=True)
            fs = by_file.get(src_p.name)
            if fs is None or fs[1] < season:
                _hardlink_or_copyfile(src_p, dst, link_file=link_file)
            elif fs[0] <= season:
                connection.execute(
                    f"COPY (SELECT * FROM read_parquet('{sql_path(src_p)}') WHERE game_id IN {games_before} ORDER BY {key_order}) TO '{sql_path(dst)}' (FORMAT PARQUET, COMPRESSION UNCOMPRESSED)"
                )


def _rebuild_before_kickoffs(
    connection: duckdb.DuckDBPyConnection,
    core_dir: Path,
    run_dir: Path,
    table_specs: Sequence[TableSpec],
    *,
    link_file: Callable[[Path, Path], None] = os.link,
) -> list[FeaturesRebuiltBeforeKickoff]:
    weeks = _weeks_to_rebuild_before_kickoff(connection, core_dir)
    if not weeks:
        return []

    def rebuild_one(season: int, week: int, first_kickoff: datetime) -> FeaturesRebuiltBeforeKickoff:
        folder = f"{season}_week_{week}"
        rebuilt = FeaturesRebuiltBeforeKickoff(season, week, first_kickoff, run_dir / f"features_as_of_{folder}")
        rebuild_root = run_dir / f"core_as_of_{folder}"
        core_copy = rebuild_root / "nfl"
        started = time.monotonic()
        conn = open_utc_duckdb()
        tok = _FEATURE_PARQUET_COMPRESSION.set("UNCOMPRESSED")
        try:
            _write_core_as_it_stood_before(conn, core_dir, core_copy, rebuilt, link_file=link_file)
            for spec in table_specs:
                spec.build(conn, core_copy, rebuilt.features_dir)
        except duckdb.Error as error:
            raise FeaturesBuildFailed(
                [
                    f"features rebuilt from core as it stood before {rebuilt.week_label} could not be built: {str(error).partition(chr(10))[0]}"
                ]
            ) from error
        finally:
            _FEATURE_PARQUET_COMPRESSION.reset(tok)
            conn.close()
            shutil.rmtree(rebuild_root, ignore_errors=True)
        logger.info(
            "rebuilt the feature tables from core as it stood before the first kickoff of %s in %.1fs",
            rebuilt.week_label,
            time.monotonic() - started,
        )
        return rebuilt

    workers = resolve_max_threads(len(weeks), default_cap=2)
    if workers <= 1 or len(weeks) <= 1:
        return [rebuild_one(s, w, ko) for (s, w), ko in weeks.items()]
    with ThreadPoolExecutor(max_workers=workers) as executor:
        return [
            f.result()
            for f in [
                executor.submit(contextvars.copy_context().run, rebuild_one, s, w, ko) for (s, w), ko in weeks.items()
            ]
        ]


def _row_key_sql(spec: TableSpec) -> str:
    return " || ' ' || ".join(f"CAST({quote_name(c)} AS VARCHAR)" for c in spec.key_columns)


def _differences_from_rebuilds_sql(
    connection: duckdb.DuckDBPyConnection,
    features_dir: Path,
    core_dir: Path,
    rebuilds: Sequence[FeaturesRebuiltBeforeKickoff],
) -> str:
    def _slices_match(
        built_sql: str,
        rebuilt_sql: str,
        rebuilt: FeaturesRebuiltBeforeKickoff,
        keys: Sequence[str],
        col_types: Mapping[str, str],
    ) -> tuple[bool, bool]:
        wk_p, bef_p = (
            f"season = {rebuilt.season} AND week = {rebuilt.week}",
            f"kickoff_utc < {rebuilt.first_kickoff_sql}",
        )
        sels, signs = [quote_name(k) for k in keys], []
        for col, ctype in col_types.items():
            if col in keys:
                continue
            q = quote_name(col)
            expr = f"CASE WHEN {bef_p} THEN {q} END" if _is_outcome_column(col) else q
            sels.append(f"{expr} AS {q}" if expr != q else q)
            if ctype in ("FLOAT", "DOUBLE"):
                signs.append(f"signbit({expr})")
        if signs:
            sels.append(f"row({', '.join(signs)}) AS __diff_float_signs")
        sel_list = f"coalesce(({wk_p}), false) AS __diff_in_week, coalesce(({bef_p}), false) AS __diff_in_before, {', '.join(sels)}"
        sql = (
            f"WITH b AS MATERIALIZED (SELECT {sel_list} FROM {built_sql} WHERE ({wk_p}) OR ({bef_p})), "
            f"r AS MATERIALIZED (SELECT {sel_list} FROM {rebuilt_sql} WHERE ({wk_p}) OR ({bef_p})), "
            f"diffs AS (SELECT __diff_in_week, __diff_in_before FROM (SELECT * FROM b EXCEPT ALL SELECT * FROM r) "
            f"UNION ALL SELECT __diff_in_week, __diff_in_before FROM (SELECT * FROM r EXCEPT ALL SELECT * FROM b)) "
            f"SELECT coalesce(bool_or(__diff_in_week), false), coalesce(bool_or(__diff_in_before), false) FROM diffs"
        )
        try:
            wk_diff, bef_diff = connection.sql(sql).fetchall()[0]
        except duckdb.Error:
            return False, False
        return not wk_diff, not bef_diff

    parts: list[str] = []
    for rebuilt in rebuilds:
        wk_w, bef_w = (
            f"season = {rebuilt.season} AND week = {rebuilt.week}",
            f"kickoff_utc < {rebuilt.first_kickoff_sql}",
        )
        for spec in FEATURE_TABLE_SPECS:
            built_sql = f"read_parquet('{sql_path(features_dir / f'{spec.name}.parquet')}')"
            reb_sql = f"read_parquet('{sql_path(rebuilt.features_dir / f'{spec.name}.parquet')}')"
            col_types = parquet_column_types(connection, sql_path(features_dir / f"{spec.name}.parquet"))
            reb_types = parquet_column_types(connection, sql_path(rebuilt.features_dir / f"{spec.name}.parquet"))
            wk_ok, bef_ok = (
                _slices_match(built_sql, reb_sql, rebuilt, spec.key_columns, col_types)
                if col_types == reb_types
                else (False, False)
            )
            if wk_ok and bef_ok:
                continue
            chk_wk, chk_bef = not wk_ok, not bef_ok
            comb_w = f"({wk_w}) OR ({bef_w})" if chk_wk and chk_bef else (wk_w if chk_wk else bef_w)
            cells = []
            for col, ctype in col_types.items():
                if col in spec.key_columns or (_is_outcome_column(col) and not chk_bef):
                    continue
                bv, rv = f"built.{quote_name(col)}", f"rebuilt.{quote_name(col)}"
                diff = floats_differ_sql(bv, rv, 0.0) if ctype in ("FLOAT", "DOUBLE") else f"{bv} IS DISTINCT FROM {rv}"
                if _is_outcome_column(col):
                    diff = f"__diff_games = 'before that week' AND ({diff})"
                cells.append(
                    f"CASE WHEN {diff} THEN {{'column_name': '{col}', 'built_value': CAST({bv} AS VARCHAR), 'rebuilt_value': CAST({rv} AS VARCHAR)}} END"
                )

            def _tag(cte: str, *, iw: bool = chk_wk, ib: bool = chk_bef) -> str:
                if iw and ib:
                    return (
                        f"SELECT * EXCLUDE (__diff_in_week, __diff_in_before), 'of that week' AS __diff_games, true AS __diff_present FROM {cte} WHERE __diff_in_week "
                        f"UNION ALL SELECT * EXCLUDE (__diff_in_week, __diff_in_before), 'before that week', true FROM {cte} WHERE __diff_in_before"
                    )
                return f"SELECT * EXCLUDE (__diff_in_week, __diff_in_before), '{'of that week' if iw else 'before that week'}' AS __diff_games, true AS __diff_present FROM {cte}"

            key_list = ", ".join(quote_name(c) for c in spec.key_columns)
            parts.append(
                f"(WITH built_rows AS MATERIALIZED (SELECT *, coalesce(({wk_w}), false) AS __diff_in_week, coalesce(({bef_w}), false) AS __diff_in_before FROM {built_sql} WHERE {comb_w}), "
                f"rebuilt_rows AS MATERIALIZED (SELECT *, coalesce(({wk_w}), false) AS __diff_in_week, coalesce(({bef_w}), false) AS __diff_in_before FROM {reb_sql} WHERE {comb_w}), "
                f"built_tagged AS ({_tag('built_rows')}), rebuilt_tagged AS ({_tag('rebuilt_rows')}), "
                f"compared_rows AS (SELECT __diff_games, {_row_key_sql(spec)} AS row_key, count(*) FILTER (WHERE built.__diff_present AND rebuilt.__diff_present) OVER (PARTITION BY __diff_games) AS rows_compared, "
                f"CASE WHEN built.__diff_present AND rebuilt.__diff_present THEN list_filter([{', '.join(cells)}], lambda cell: cell IS NOT NULL) "
                f"WHEN built.__diff_present THEN [{{'column_name': '(rows only in this build)', 'built_value': CAST(NULL AS VARCHAR), 'rebuilt_value': CAST(NULL AS VARCHAR)}}] "
                f"ELSE [{{'column_name': '(rows only in the rebuild)', 'built_value': CAST(NULL AS VARCHAR), 'rebuilt_value': CAST(NULL AS VARCHAR)}}] END AS diff_cells "
                f"FROM built_tagged built FULL OUTER JOIN rebuilt_tagged rebuilt USING (__diff_games, {key_list})) "
                f"SELECT '{rebuilt.week_label}' AS rebuilt_before, '{spec.name}' AS table_name, __diff_games AS games, any_value(rows_compared) AS rows_compared, "
                f"cell.column_name, count(*) AS differing_rows, min(row_key) AS first_row, arg_min(cell.built_value, row_key) AS built_value, arg_min(cell.rebuilt_value, row_key) AS rebuilt_value "
                f"FROM (SELECT __diff_games, row_key, rows_compared, unnest(diff_cells) AS cell FROM compared_rows) GROUP BY __diff_games, cell.column_name)"
            )
    games_sql = f"read_parquet('{sql_path(core_dir / 'game.parquet')}')"
    emptied = {col for reb in rebuilds for col in _game_columns_emptied_before(reb)}
    non_emptied = [
        c
        for c in parquet_column_types(connection, sql_path(core_dir / "game.parquet"))
        if c not in emptied and c not in _GAME_BETTING_LINE_COLUMNS
    ]
    if non_emptied:
        parts.append(
            f"SELECT CAST(NULL AS VARCHAR) AS rebuilt_before, 'core.game' AS table_name, 'not yet played' AS games, unplayed_rows AS rows_compared, "
            f"column_name, unplayed_rows AS differing_rows, first_game_id AS first_row, CAST(NULL AS VARCHAR) AS built_value, CAST(NULL AS VARCHAR) AS rebuilt_value "
            f"FROM (SELECT count(*) AS unplayed_rows, min(game_id) AS first_game_id, unnest([{', '.join(f'{c!r}' for c in non_emptied)}]) AS column_name, "
            f"unnest([{', '.join(f'count({quote_name(c)})' for c in non_emptied)}]) AS non_null_count FROM {games_sql} WHERE home_score IS NULL) WHERE unplayed_rows > 0 AND non_null_count = 0"
        )
    if not parts:
        return (
            "SELECT CAST(NULL AS VARCHAR) AS rebuilt_before, CAST(NULL AS VARCHAR) AS table_name, CAST(NULL AS VARCHAR) AS games, "
            "CAST(NULL AS BIGINT) AS rows_compared, CAST(NULL AS VARCHAR) AS column_name, CAST(NULL AS BIGINT) AS differing_rows, "
            "CAST(NULL AS VARCHAR) AS first_row, CAST(NULL AS VARCHAR) AS built_value, CAST(NULL AS VARCHAR) AS rebuilt_value WHERE false"
        )
    return f"SELECT * FROM ({' UNION ALL '.join(parts)}) ORDER BY games != 'of that week', differing_rows DESC, rebuilt_before, table_name, column_name"


def build_feature_validation_checks(
    features_dir: Path,
    core_dir: Path,
    connection: duckdb.DuckDBPyConnection,
    rebuilt_before_kickoff: Sequence[FeaturesRebuiltBeforeKickoff] = (),
) -> list[DataCheck]:
    """Publish-time validation and anti-leakage checks on staged or published `data/gold/features/` tables."""
    _register_core_views(connection, core_dir)
    team_features = sql_path(features_dir / "team_game_features.parquet")
    player_features = sql_path(features_dir / "player_game_features.parquet")
    register_draftkings_macros(connection)
    team_types = parquet_column_types(connection, team_features)
    player_types = parquet_column_types(connection, player_features)

    keys_sql = (
        " UNION ALL ".join(
            f"SELECT '{s.name}' AS table_name, {_row_key_sql(s)} AS row_key, count(*) AS row_count "
            f"FROM read_parquet('{sql_path(features_dir / f'{s.name}.parquet')}') GROUP BY row_key HAVING count(*) > 1"
            for s in FEATURE_TABLE_SPECS
        )
        + " ORDER BY table_name, row_key"
    )
    float_ranges = " UNION ALL ".join(
        _float_columns_and_their_ranges_sql(tn, tp, ct)
        for tn, tp, ct in (
            ("team_game_features", team_features, team_types),
            ("player_game_features", player_features, player_types),
        )
    )
    team_pg_cols = [c for c in team_types if "_per_game_" in c and not c.startswith("projected_qb_")]
    unsteady_sql = ", ".join(f"'{c}'" for c in sorted(_PER_GAME_COLUMNS_WITHOUT_A_STEADY_LEAGUE_MEAN))
    league_mean_ctes = f"""
        WITH team_rows AS (
            SELECT *, count(*) FILTER (WHERE is_played) OVER (PARTITION BY season, team ORDER BY kickoff_utc, game_id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS games_played_earlier_this_season
            FROM read_parquet('{team_features}')
        ),
        weekly_league_means AS (
            SELECT season, week, min(games_played_earlier_this_season) AS fewest_games_played_earlier, max(games_played_earlier_this_season) AS most_games_played_earlier,
                   bool_or(is_played) AS a_game_was_played, {", ".join(f'avg("{c}") AS "{c}"' for c in team_pg_cols)}
            FROM team_rows GROUP BY season, week HAVING count(*) >= 20
        ),
        league_means AS (
            SELECT *, column_name NOT IN ({unsteady_sql}) AND (NOT ends_with(column_name, '_season') OR fewest_games_played_earlier >= {_SEASON_WINDOW_GAMES_HELD_TO_THE_BAND}) AS held_to_the_band
            FROM weekly_league_means UNPIVOT INCLUDE NULLS (league_mean FOR column_name IN (COLUMNS(* EXCLUDE (season, week, fewest_games_played_earlier, most_games_played_earlier, a_game_was_played))))
        ),
        reference_means AS (
            SELECT seasons.season, held.column_name, median(held.league_mean) AS reference_league_mean
            FROM (SELECT DISTINCT season FROM league_means) seasons JOIN league_means held ON held.held_to_the_band AND held.season BETWEEN seasons.season - 2 AND seasons.season
            GROUP BY seasons.season, held.column_name
        ),
        league_mean_ratios AS (SELECT lm.*, r.reference_league_mean, lm.league_mean / r.reference_league_mean AS ratio_to_reference FROM league_means lm LEFT JOIN reference_means r USING (season, column_name))
    """
    forbidden_found = sorted(
        f"{tn}.{c}"
        for tn, cols in (("team_game_features", team_types), ("player_game_features", player_types))
        for c in cols
        if c in _FORBIDDEN_FEATURE_COLUMNS
    )
    forbidden_sql = (
        " UNION ALL ".join(f"SELECT '{item}' AS forbidden_column" for item in forbidden_found)
        if forbidden_found
        else "SELECT CAST(NULL AS VARCHAR) AS forbidden_column WHERE false"
    )
    vegas_found = sorted(
        f"{tn}.{c}"
        for tn, cols in (("team_game_features", team_types), ("player_game_features", player_types))
        for c in cols
        if c in _VEGAS_FEATURE_COLUMNS
    )
    vegas_or_ffopp_sql = (
        " UNION ALL ".join(f"SELECT '{item}' AS forbidden_column" for item in vegas_found)
        if vegas_found
        else "SELECT CAST(NULL AS VARCHAR) AS forbidden_column WHERE false"
    )
    lineup_sql = ", ".join(
        f"('{p}', {_LISTED_STARTERS_AT_POSITION[p]}, {_LEAST_SHARE_OF_LISTED_STARTERS_AMONG_THE_SNAP_LEADERS[p]})"
        for p in _LISTED_STARTERS_AT_POSITION
    )

    checks: list[DataCheck] = []

    def add(name: str, desc: str, query: str, sev: CheckSeverity = "error") -> None:
        checks.append(DataCheck(name=name, severity=sev, description=desc, query=query))

    add("features_one_row_per_key", "Each feature table has one row per primary key", keys_sql)
    q = f"SELECT season, week, gsis_id, list(game_id ORDER BY game_id) AS game_ids FROM read_parquet('{player_features}') GROUP BY season, week, gsis_id HAVING count(*) > 1"
    add("features_one_game_per_player_week", "No player appears in two games of same week", q)
    q = f"SELECT pr.season, count(*) AS played_rows, count(*) FILTER (WHERE pg.offense_snaps > 0 AND NOT coalesce(pr.on_active_roster, false)) AS snap_takers_off_the_active_roster FROM read_parquet('{player_features}') pr LEFT JOIN core.player_game pg USING (game_id, gsis_id) WHERE pr.is_played GROUP BY pr.season HAVING count(*) >= 600 AND snap_takers_off_the_active_roster > 0.005 * count(*)"
    add("features_offensive_snap_takers_on_active_roster", "<=0.5% snap-takers off active roster per season", q)
    q = f"SELECT season, count(*) AS played_team_rows, count(*) FILTER (WHERE injury_report_has_game_statuses) AS rows_with_game_statuses FROM read_parquet('{team_features}') WHERE is_played GROUP BY season HAVING count(*) >= 200 AND rows_with_game_statuses < 0.90 * count(*) ORDER BY season"
    add("features_injury_reports_list_game_statuses", ">=90% played team rows carry injury game statuses", q)
    add(
        "features_no_post_kickoff_columns_exposed",
        f"No: {', '.join(sorted(_FORBIDDEN_FEATURE_COLUMNS))}",
        forbidden_sql,
    )
    add(
        "features_no_vegas_or_ffopportunity_columns",
        "No Vegas betting line or ffopportunity columns in gold/features",
        vegas_or_ffopp_sql,
    )
    q = f"SELECT coalesce(g.stadium_id, g.stadium) AS venue, count(*) AS team_rows, list(DISTINCT coalesce(tr.roof_type, 'empty') ORDER BY coalesce(tr.roof_type, 'empty')) AS roof_types FROM read_parquet('{team_features}') tr JOIN core.game g USING (game_id) GROUP BY venue HAVING count(DISTINCT tr.roof_type) != 1 OR count(tr.roof_type) < count(*) ORDER BY venue"
    add("features_one_roof_type_per_venue", "One non-null roof_type per venue (DATA_VERIFICATION.md 2.13)", q)
    q = _columns_filled_less_on_next_games_sql(connection, features_dir)
    add(
        "features_next_games_filled_like_past_games",
        f"Next-game fills match history (>={_FEWEST_NEXT_GAMES_JUDGED}; DV 3.4)",
        q,
    )
    q = f"WITH utg AS ({_UNPLAYED_TEAM_GAMES_SQL}), ng AS (SELECT team, game_id FROM utg QUALIFY row_number() OVER (PARTITION BY team ORDER BY kickoff_utc, game_id) = 1), ur AS (SELECT 'team_game_features' AS table_name, game_id, team, count(*) AS row_count FROM read_parquet('{team_features}') WHERE NOT is_played GROUP BY ALL UNION ALL SELECT 'player_game_features', game_id, team, count(*) FROM read_parquet('{player_features}') WHERE NOT is_played GROUP BY ALL) SELECT ur.*, ng.game_id AS next_game_id FROM ur LEFT JOIN ng USING (team) WHERE ng.game_id IS DISTINCT FROM ur.game_id ORDER BY ur.game_id, ur.team, ur.table_name DESC"
    add("features_unplayed_rows_are_each_teams_next_game", "Unplayed rows belong to each team's next game", q, "warn")
    q = f"WITH utg AS ({_UNPLAYED_TEAM_GAMES_SQL}), tgw AS (SELECT game_id, season, week, team FROM utg JOIN (SELECT season, week FROM utg ORDER BY kickoff_utc, game_id LIMIT 1) ew USING (season, week)), tr AS (SELECT game_id, team, count(*) AS team_rows FROM read_parquet('{team_features}') GROUP BY ALL), pr AS (SELECT game_id, team, count(*) AS player_rows FROM read_parquet('{player_features}') GROUP BY ALL) SELECT season, week, game_id, team, coalesce(team_rows, 0) AS team_rows, coalesce(player_rows, 0) AS player_rows FROM tgw LEFT JOIN tr USING (game_id, team) LEFT JOIN pr USING (game_id, team) WHERE team_rows IS NULL OR player_rows IS NULL ORDER BY game_id, team"
    add("features_each_game_of_the_earliest_unplayed_week_has_rows", "Earliest unplayed week has rows", q, "warn")
    q = f"WITH ng AS ({_next_games_sql(team_features)}), ctg AS (SELECT game_id, team, season, week FROM read_parquet('{team_features}') WHERE is_played UNION ALL SELECT game_id, team, season, week FROM ng), cc AS (SELECT tg.season, tg.week, tg.game_id, tg.team, count(pr.gsis_id) AS candidates FROM ctg tg LEFT JOIN read_parquet('{player_features}') pr USING (game_id, team) GROUP BY ALL), mc AS (SELECT median(candidates) AS median_candidates FROM cc) SELECT 'team-game' AS scope, season, week, game_id, team, 1 AS team_games, CAST(candidates AS DOUBLE) AS candidates_per_team_game, median_candidates FROM cc, mc WHERE candidates NOT BETWEEN 0.6 * median_candidates AND 1.5 * median_candidates UNION ALL SELECT 'week average', season, week, NULL, NULL, count(*), round(avg(candidates), 3), any_value(median_candidates) FROM cc, mc GROUP BY season, week HAVING count(*) >= 20 AND avg(candidates) NOT BETWEEN 14 AND 18 ORDER BY scope, season, week, game_id, team"
    add("features_candidates_per_team_game_in_range", "Candidates in [0.6, 1.5]x & wk avg [14, 18] (DV 3.4)", q)
    q = f"WITH spg AS (SELECT pg.season, pg.game_id, pg.gsis_id, dk_offense_points_row(pg) AS draftkings_points FROM core.player_game pg WHERE pg.season >= {STRICT_MIN_SEASON} AND pg.roster_position IN ('QB', 'RB', 'WR', 'TE')), bs AS (SELECT sg.season, count(*) AS skill_rows, sum(sg.draftkings_points) AS total_points, sum(sg.draftkings_points) FILTER (WHERE pr.gsis_id IS NOT NULL) AS captured_points FROM spg sg LEFT JOIN read_parquet('{player_features}') pr USING (game_id, gsis_id) GROUP BY sg.season) SELECT season, skill_rows, round(total_points, 2) AS total_points, round(captured_points, 2) AS captured_points FROM bs WHERE skill_rows >= 100 AND total_points > 0 AND captured_points / total_points < CASE WHEN season = 2016 THEN 0.998 ELSE 0.9995 END"
    add("features_candidate_recall_of_draftkings_points", "Skill DK recall >=99.8% (2016) / >=99.95% (2017+)", q)
    q = f"SELECT * FROM ({float_ranges}) WHERE values_not_finite > 0 OR lowest_value < lowest_allowed - {_ROUNDING_ALLOWED_PAST_A_RANGE} OR highest_value > highest_allowed + {_ROUNDING_ALLOWED_PAST_A_RANGE} ORDER BY table_name, column_name"
    add("features_no_nonfinite_floats_and_valid_ranges", "Floats finite & bounded (DATA_VERIFICATION.md 2.12)", q)
    q = f"SELECT 'team rows from week 5' AS scope, season, count(*) AS rows_checked, count(*) FILTER (WHERE off_plays_per_game_l8 IS NULL OR def_draftkings_dst_points_per_game_l8 IS NULL) AS missing_rows FROM read_parquet('{team_features}') WHERE week >= 5 AND is_played GROUP BY season HAVING count(*) >= 200 AND missing_rows > 0 UNION ALL SELECT 'listed starter rows from week 5', season, count(*), count(*) FILTER (WHERE offense_snap_share_l8 IS NULL OR draftkings_offense_points_l8 IS NULL) FROM read_parquet('{player_features}') WHERE week >= 5 AND is_played AND is_listed_starter AND on_active_roster AND coalesce(report_status, '') NOT IN ('Out', 'Doubtful') GROUP BY season HAVING count(*) >= 200 AND count(*) FILTER (WHERE offense_snap_share_l8 IS NULL OR draftkings_offense_points_l8 IS NULL) > 0.10 * count(*)"
    add("features_week5_plus_rolling_coverage", "Week 5+ team l8 100% & starter l8 >=90% filled", q)
    q = _windows_holding_the_same_games_differ_sql(team_features, list(team_types), player_features, list(player_types))
    add("features_windows_hold_their_games", "Rolling/season/EWMA/QB windows match exact core values", q)

    q = _source_counts_disagreeing_with_their_averages_sql(player_features)
    add("features_source_counts_match_their_averages", "8-game source counts match averages & start seasons", q)

    q = f"WITH lineup AS (SELECT * FROM (VALUES {lineup_sql}) AS l(classic_position, starters_listed, least_share_among_snap_leaders)), ctg AS (SELECT game_id, team, min(depth_source_kind) AS depth_source_kind FROM read_parquet('{player_features}') WHERE is_played AND depth_source_kind IS NOT NULL GROUP BY game_id, team), cbs AS (SELECT game_id, team, classic_position, is_listed_starter, rank() OVER (PARTITION BY game_id, team, classic_position ORDER BY realized_offense_snaps DESC) AS snap_rank FROM read_parquet('{player_features}') WHERE is_played), tgs AS (SELECT tg.depth_source_kind, l.classic_position, l.starters_listed, l.least_share_among_snap_leaders, tg.game_id, tg.team, count(*) FILTER (WHERE c.is_listed_starter) AS listed_starters, count(*) FILTER (WHERE c.is_listed_starter AND c.snap_rank <= l.starters_listed) AS listed_starters_among_snap_leaders FROM ctg tg CROSS JOIN lineup l LEFT JOIN cbs c ON c.game_id = tg.game_id AND c.team = tg.team AND c.classic_position = l.classic_position GROUP BY ALL) SELECT depth_source_kind, classic_position, count(*) AS played_team_games, round(avg(listed_starters), 4) AS listed_starters_per_team_game, max(listed_starters) AS most_listed_starters_in_a_team_game, round(sum(listed_starters_among_snap_leaders) / NULLIF(sum(listed_starters), 0), 4) AS share_among_snap_leaders FROM tgs GROUP BY depth_source_kind, classic_position, starters_listed, least_share_among_snap_leaders HAVING count(*) >= 100 AND (max(listed_starters) > starters_listed OR avg(listed_starters) < 0.98 * starters_listed OR sum(listed_starters_among_snap_leaders) < least_share_among_snap_leaders * sum(listed_starters)) ORDER BY depth_source_kind, classic_position"
    add(
        "features_listed_starters_lead_their_position_in_snaps",
        "is_listed_starter respects starter counts & snap shares",
        q,
    )

    q = f"{league_mean_ctes} SELECT season, week, column_name, round(league_mean, 3) AS league_mean, round(reference_league_mean, 3) AS reference_league_mean FROM league_mean_ratios WHERE CASE WHEN held_to_the_band THEN league_mean IS NULL OR league_mean NOT BETWEEN {_LEAGUE_MEAN_BAND_FLOOR} * reference_league_mean AND reference_league_mean / {_LEAGUE_MEAN_BAND_FLOOR} WHEN NOT ends_with(column_name, '_season') OR fewest_games_played_earlier > 0 THEN league_mean IS NULL WHEN most_games_played_earlier = 0 THEN league_mean IS NOT NULL ELSE false END ORDER BY season, week, column_name"
    add(
        "features_per_game_league_means_near_their_median",
        f"Held means in [{_LEAGUE_MEAN_BAND_FLOOR}, {1 / _LEAGUE_MEAN_BAND_FLOOR:.4g}]x median (DATA_VERIFICATION.md 3.4)",
        q,
    )

    q = f"{league_mean_ctes}, pwh AS (SELECT column_name, ratio_to_reference, CASE WHEN NOT ends_with(column_name, '_season') THEN NULL WHEN fewest_games_played_earlier >= 7 THEN '7 or more' WHEN fewest_games_played_earlier >= 3 THEN '3 to 6' ELSE fewest_games_played_earlier::VARCHAR END AS games_every_team_played_earlier FROM league_mean_ratios WHERE held_to_the_band AND a_game_was_played) SELECT column_name, games_every_team_played_earlier, count(ratio_to_reference) AS weeks_held, round(avg(ratio_to_reference), 3) AS mean_ratio, round(stddev_samp(ratio_to_reference), 4) AS sd_of_ratio, round((avg(ratio_to_reference) - {_LEAGUE_MEAN_BAND_FLOOR}) / stddev_samp(ratio_to_reference), 2) AS sds_above_the_floor, round((1 / {_LEAGUE_MEAN_BAND_FLOOR} - avg(ratio_to_reference)) / stddev_samp(ratio_to_reference), 2) AS sds_below_the_ceiling FROM pwh GROUP BY column_name, games_every_team_played_earlier HAVING least(avg(ratio_to_reference) - {_LEAGUE_MEAN_BAND_FLOOR}, 1 / {_LEAGUE_MEAN_BAND_FLOOR} - avg(ratio_to_reference)) < 4 * stddev_samp(ratio_to_reference) ORDER BY column_name, games_every_team_played_earlier"
    add(
        "features_per_game_league_means_four_sd_inside_the_band",
        "Held *_per_game_* ratios >=4 SD inside band",
        q,
        "warn",
    )

    q = f"WITH pq AS (SELECT tr.game_id, tr.season, tr.week, tr.team, tr.kickoff_utc, tr.projected_starting_qb_id, CASE WHEN tr.is_designated_home THEN g.home_qb_id ELSE g.away_qb_id END AS actual_qb_id FROM read_parquet('{team_features}') tr JOIN core.game g USING (game_id) WHERE tr.is_played), wp AS (SELECT *, lag(actual_qb_id) OVER (PARTITION BY season, team ORDER BY kickoff_utc, game_id) AS prev_qb_id FROM pq) SELECT 'low_overall_accuracy' AS issue, count(*) AS games, count(*) FILTER (WHERE projected_starting_qb_id = actual_qb_id) AS matched FROM wp HAVING count(*) >= 200 AND matched < 0.88 * count(*) UNION ALL SELECT 'weekly_era_switch_leakage', count(*), count(*) FILTER (WHERE projected_starting_qb_id = actual_qb_id) FROM wp WHERE season BETWEEN 2016 AND 2024 AND prev_qb_id IS NOT NULL AND actual_qb_id != prev_qb_id HAVING count(*) >= 100 AND count(*) FILTER (WHERE projected_starting_qb_id = actual_qb_id) > 0.60 * count(*)"
    add("features_projected_qb_pregame_integrity", "Projected QB >=88% overall & <=60% on switch weeks", q)

    q = f"WITH flagged AS (SELECT game_id, team, list(gsis_id ORDER BY gsis_id) AS flagged_gsis_ids FROM read_parquet('{player_features}') WHERE is_projected_starting_qb GROUP BY game_id, team) SELECT game_id, team, tr.projected_starting_qb_id, f.flagged_gsis_ids FROM read_parquet('{team_features}') tr FULL OUTER JOIN flagged f USING (game_id, team) WHERE f.flagged_gsis_ids IS DISTINCT FROM CASE WHEN tr.projected_starting_qb_id IS NOT NULL THEN [tr.projected_starting_qb_id] END ORDER BY game_id, team"
    add("features_projected_starting_qb_agrees_across_tables", "is_projected_starting_qb matches team_game_features", q)

    if rebuilt_before_kickoff:
        weeks = ", ".join(r.week_label for r in rebuilt_before_kickoff)
        q = _differences_from_rebuilds_sql(connection, features_dir, core_dir, rebuilt_before_kickoff)
        add("features_known_before_kickoff", f"Matches pre-kickoff rebuilds for {weeks} (DATA_VERIFICATION.md 3.4)", q)
    return checks


FEATURE_TABLE_SPECS: tuple[TableSpec, ...] = (
    TableSpec(
        "team_game_features",
        ("game_id", "team"),
        _build_team_game_features_table,
        split_names(
            "off_epa_per_play_l8 projected_starting_qb_id off_plays_per_game_l8 def_draftkings_dst_points_per_game_l8 realized_draftkings_dst_points"
        ),
    ),
    TableSpec(
        "player_game_features",
        ("game_id", "gsis_id"),
        _build_player_game_features_table,
        split_names(
            "depth_source_kind offense_snap_share_l8 receiving_target_share_l8 pbp_opportunity_points_l8 realized_draftkings_offense_points"
        ),
    ),
)
FEATURE_TABLE_KEYS = {spec.name: spec.key_columns for spec in FEATURE_TABLE_SPECS}


def _silver_nfl_is_damaged(lake: LakeStore, after_recovery: bool) -> bool:
    return find_silver_nfl_damage(lake, after_recovery=after_recovery) is not None


FEATURES_LAYER_SPEC = layer.LayerSpec(
    layer_key="features",
    table_heading="feature table",
    table_keys=FEATURE_TABLE_KEYS,
    code_sha256_fn=hash_features_code,
    was_built_by_this_code_fn=lambda state: (
        state.code_sha256 == hash_features_code()
        and state.draftkings_sha256 == compute_file_sha256(DEFAULT_DRAFTKINGS_PATH)
    ),
    input_specs=(
        layer.LayerInputSpec(
            "silver/nfl",
            list_changed_core_inputs,
            skip_in_rebuild_if_upstream_damaged=_silver_nfl_is_damaged,
            error_name="silver/nfl layer",
        ),
        layer.LayerInputSpec(
            "intake/weather",
            list_changed_features_bronze_inputs,
            snapshot_optional_dir=lambda lake: lake.bronze_dir,
            skip_in_rebuild_if_upstream_damaged=_silver_nfl_is_damaged,
            error_name="bronze intake/weather",
        ),
        layer.LayerInputSpec(
            "silver/dfs",
            list_changed_features_dfs_weather_inputs,
            snapshot_optional_dir=lambda lake: lake.silver_dfs_dir,
            skip_in_rebuild_if_upstream_damaged=_silver_nfl_is_damaged,
            error_name="silver/dfs weather",
        ),
    ),
    upstream_layer_name="silver/nfl",
    upstream_file_kind="silver/nfl",
    code_mismatch_subject="nfl_lake code or DraftKings rules",
)


def build_feature_tables(
    lake: LakeStore,
    *,
    dry_run: bool = False,
    table_specs: Sequence[TableSpec] = FEATURE_TABLE_SPECS,
    link_file: Callable[[Path, Path], None] = os.link,
) -> layer.LayerBuildSummary:
    """Build Classic feature tables into staging, run checks, and publish atomically unless `dry_run`."""
    build_started, started_at = time.monotonic(), utc_now()
    run_id = f"feat_{started_at:%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:4]}"
    run_staging_dir = lake.staging_dir / run_id
    staged_features_dir = run_staging_dir / "gold_features"

    with lake.acquire_lock("gold_features"):
        if not dry_run:
            recover_interrupted_layer_publish(lake, "features")
        if (core_damage := find_silver_nfl_damage(lake)) is not None:
            raise FeaturesBuildFailed(
                [f"data/silver/nfl needs repair before building features ({core_damage}); run silver build nfl"]
            )
        _require_core_inputs(lake)
        core_state = lake.load_layer_state("core")
        core_run_id = core_state.run_id if core_state is not None else ""
        published_state = lake.load_layer_state("features") if find_features_damage(lake) is None else None
        shutil.rmtree(run_staging_dir, ignore_errors=True)
        try:
            core_inputs = _hash_core_inputs(lake)
            extra_inputs = _collect_features_extra_inputs(lake)
            dk_sha, code_sha = compute_file_sha256(DEFAULT_DRAFTKINGS_PATH), hash_features_code()
            rebuilt_same = published_state is not None and (
                published_state.core_inputs,
                published_state.extra_inputs,
                published_state.code_sha256,
                published_state.draftkings_sha256,
                published_state.duckdb_version,
            ) == (core_inputs, extra_inputs, code_sha, dk_sha, duckdb.__version__)
            lake_tok = _LAKE_ROOT_CTX.set(lake.root_dir)
            connection = open_utc_duckdb()
            try:
                row_counts = build_tables(
                    connection, table_specs, lake.silver_nfl_dir, staged_features_dir, FeaturesBuildFailed
                )
                rebuilt_before_kickoff = _rebuild_before_kickoffs(
                    connection, lake.silver_nfl_dir, run_staging_dir, table_specs, link_file=link_file
                )
                feature_checks = build_feature_validation_checks(
                    staged_features_dir, lake.silver_nfl_dir, connection, rebuilt_before_kickoff
                )
            except BaseException:
                connection.close()
                raise
            finally:
                _LAKE_ROOT_CTX.reset(lake_tok)
            return finalize_layer_build(
                connection,
                lake,
                spec=FEATURES_LAYER_SPEC,
                run_id=run_id,
                build_started=build_started,
                check_label="feature",
                specs=table_specs,
                staged_dir=staged_features_dir,
                row_counts=row_counts,
                checks=feature_checks,
                failed=FeaturesBuildFailed,
                dry_run=dry_run,
                build_state=lambda tables: FeaturesState(
                    run_id=run_id,
                    built_at=format_utc_iso(utc_now()),
                    core_run_id=core_run_id,
                    core_inputs=core_inputs,
                    extra_inputs=extra_inputs,
                    draftkings_sha256=dk_sha,
                    tables=tables,
                    code_sha256=code_sha,
                    duckdb_version=duckdb.__version__,
                ),
                float_tolerance=0.0 if rebuilt_same else SAME_FLOAT_TOLERANCE,
                determinism_error_prefix=(
                    "the published feature tables were built from the same silver/nfl files with the same code, DraftKings rules and DuckDB version, so a rebuild must change nothing, but"
                    if rebuilt_same
                    else None
                ),
            )
        finally:
            shutil.rmtree(run_staging_dir, ignore_errors=True)


def find_features_damage(lake: LakeStore, *, after_recovery: bool = False) -> str | None:
    """Return a short reason when `data/gold/features/` does not match `features_state.json`, or None when intact."""
    return layer.find_layer_damage(lake, FEATURES_LAYER_SPEC, after_recovery=after_recovery)


def verify_feature_tables(lake: LakeStore, *, deep: bool = False, snapshot: bool = False) -> tuple[int, list[str]]:
    """Verify published `data/gold/features/` tables against `features_state.json`, `data/silver/nfl/`, and checks."""
    return layer.verify_layer_tables(
        lake,
        FEATURES_LAYER_SPEC,
        deep=deep,
        snapshot=snapshot,
        build_checks=lambda conn, _state: build_feature_validation_checks(
            lake.gold_features_dir, lake.silver_nfl_dir, conn
        ),
        format_check_errors=True,
    )
