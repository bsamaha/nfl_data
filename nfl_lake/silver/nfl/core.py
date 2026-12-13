"""Build normalized Silver NFL tables into `data/silver/nfl/`, publishing only if every check passes."""

from __future__ import annotations

import hashlib
import logging
import math
import os
import re
import shutil
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from datetime import date, datetime
from pathlib import Path

import duckdb

from nfl_lake.platform import layer
from nfl_lake.platform.changes import SAME_FLOAT_TOLERANCE, TableChange, compare_table, format_table_change
from nfl_lake.platform.sql import (
    NGS_WEEK_AS_SCHEDULE_WEEK,
    STRICT_MIN_SEASON,
    TEMPERATURE_IN_WEATHER_TEXT,
    WIND_IN_WEATHER_TEXT,
    ExecutionBudget,
    clean_text_sql,
    depth_chart_slot_sql,
    fumble_recovery_touchdowns_sql,
    normalize_franchise_code_sql,
    open_utc_duckdb,
    resolve_execution_budget,
    resolve_max_threads,
    snap_counts_with_player_sql,
    split_names,
    sql_path,
    write_cleaned_text_parquet,
)
from nfl_lake.platform.store import (
    CoreState,
    CoreTableRecord,
    LakeStore,
    TableQualityRecord,
    compute_file_sha256,
    format_utc_iso,
    hash_silver_nfl_code,
    list_changed_files,
    recover_interrupted_layer_publish,
    utc_now,
)

from .checks import (
    CheckOutcome,
    CheckReport,
    DataCheck,
    build_clean_readiness_checks,
    build_core_validation_checks,
    format_check_outcome,
    run_checks,
)

logger = logging.getLogger("nfl_lake")

OPTIONAL_CLEAN_DATASETS = ("pbp_participation", "ftn_charting", "expected_fantasy_points_week")
_EXPECTED_POINTS_STAT_NAMES = split_names(
    "pass_completions receptions pass_yards_gained rec_yards_gained rush_yards_gained pass_touchdown rec_touchdown "
    "rush_touchdown pass_two_point_conv rec_two_point_conv rush_two_point_conv pass_first_down rec_first_down "
    "rush_first_down pass_interception rec_interception pass_fantasy_points rec_fantasy_points rush_fantasy_points "
    "total_yards_gained total_touchdown total_first_down total_fantasy_points"
)
REQUIRED_CLEAN_DATASETS = split_names(
    "schedules pbp stats_player_week stats_team_week players weekly_rosters snap_counts injuries "
    "depth_charts_snapshot depth_charts_week ngs_passing ngs_rushing ngs_receiving "
    "pfr_week_pass pfr_week_rush pfr_week_rec pfr_week_def"
)

_STAT_KEY_COLUMNS = frozenset({"game_id", "player_id", "season", "week", "season_type", "team", "opponent_team"})
_STAT_PLAYER_FALLBACK_COLUMNS = {
    "player_name": "short_name",
    "player_display_name": "full_name",
    "position": "career_position",
    "position_group": "position_group",
    "headshot_url": "headshot",
}
_STAT_COLUMN_RENAMES = {"position": "career_position", "player_name": "short_name", "player_display_name": "full_name"}
# Upstream names these differently from file to file (docs/DATA_VERIFICATION.md 2.9).
_PLAYER_RENAMES = {"position": "career_position", "display_name": "full_name"}
# Upstream leaves per-attempt/EPA columns NULL rather than 0 without an attempt (docs/DATA_VERIFICATION.md 2.4).
_STAT_COLUMNS_EMPTY_WITHOUT_AN_ATTEMPT = frozenset(
    split_names("passing_epa passing_cpoe pacr rushing_epa receiving_epa racr fg_long fg_pct pat_pct pt_long")
)
_NUMERIC_COLUMN_TYPES = frozenset({"INTEGER", "BIGINT", "DOUBLE"})
_FLOAT_COLUMN_TYPES = frozenset({"FLOAT", "DOUBLE"})
# Last season whose injuries.date_modified holds US Pacific clock time (docs/DATA_VERIFICATION.md 2.7).
_LAST_SEASON_WITH_PACIFIC_REPORT_TIMES = 2020
# Sums pre-2023 group strings and 2023+ individual position lists alike (docs/DATA_VERIFICATION.md 2.11).
_PERSONNEL_COUNTS = {
    "offense_rb_count": ("offense_personnel", "RB|FB"),
    "offense_te_count": ("offense_personnel", "TE"),
    "offense_wr_count": ("offense_personnel", "WR"),
    "defense_dl_count": ("defense_personnel", "DL|DE|DT|NT"),
    "defense_lb_count": ("defense_personnel", "LB|ILB|MLB|OLB"),
    "defense_db_count": ("defense_personnel", "DB|CB|FS|SS|S|SAF"),
}
# Open-air international stadiums where schedules sometimes copy the home team's roof (docs/DATA_VERIFICATION.md 2.13).
_OPEN_AIR_STADIUMS_ABROAD = (
    "Allianz Arena",
    "Arena Corinthians",
    "Azteca Stadium",
    "Croke Park",
    "Estadio Banorte",
    "FC Bayern Munich Stadium",
    "Maracana Stadium",
    "Melbourne Cricket Ground",
    "Olympic Stadium",
    "Stade de France",
    "Tottenham Hotspur Stadium",
    "Tottenham Stadium",
    "Twickenham Stadium",
    "Wembley Stadium",
)
# Abandoned games absent from schedules that still count toward rest days (docs/DATA_VERIFICATION.md 2.13).
_ABANDONED_GAMES = ((2022, "2023-01-02", "BUF"), (2022, "2023-01-02", "CIN"))
_SPECIAL_TEAMS_PLAY_TYPES = "'kickoff', 'punt', 'extra_point', 'field_goal'"

_PFR_SELECT_COLUMNS: tuple[tuple[str, str, bool], ...] = (
    *(
        (f"pfr_pass_{out}", f"pp.{src}", is_int)
        for out, src, is_int in (
            ("drops", "passing_drops", True),
            ("drop_pct", "passing_drop_pct", False),
            ("bad_throws", "passing_bad_throws", True),
            ("bad_throw_pct", "passing_bad_throw_pct", False),
            ("times_sacked", "times_sacked", True),
            ("times_blitzed", "times_blitzed", True),
            ("times_hurried", "times_hurried", True),
            ("times_hit", "times_hit", True),
            ("times_pressured", "times_pressured", True),
            ("times_pressured_pct", "times_pressured_pct", False),
        )
    ),
    *(
        (f"pfr_rush_{col.removeprefix('rushing_')}", f"pru.{col}", not col.endswith("_avg"))
        for col in split_names(
            "rushing_yards_before_contact rushing_yards_before_contact_avg rushing_yards_after_contact "
            "rushing_yards_after_contact_avg rushing_broken_tackles"
        )
    ),
    *(
        (f"pfr_rec_{out}", f"pre.{src}", is_int)
        for out, src, is_int in (
            ("broken_tackles", "receiving_broken_tackles", True),
            ("drops", "receiving_drop", True),
            ("drop_pct", "receiving_drop_pct", False),
            ("int", "receiving_int", True),
            ("target_passer_rating", "receiving_rat", False),
        )
    ),
    *(
        (
            f"pfr_{col}",
            f"pd.{col}",
            not (col.endswith("_pct") or col in ("def_passer_rating_allowed", "def_adot", "def_sacks")),
        )
        for col in split_names(
            "def_ints def_targets def_completions_allowed def_completion_pct def_yards_allowed def_receiving_td_allowed "
            "def_passer_rating_allowed def_adot def_times_blitzed def_times_hurried def_times_hitqb def_sacks "
            "def_pressures def_tackles_combined def_missed_tackles def_missed_tackle_pct"
        )
    ),
)

_PLAY_FTN_COLUMNS: tuple[tuple[str, str, str], ...] = (
    ("ftn_starting_hash", "VARCHAR", "ftn.starting_hash"),
    ("ftn_qb_location", "VARCHAR", "ftn.qb_location"),
    ("ftn_read_thrown", "VARCHAR", "CASE WHEN p.play_type = 'pass' THEN ftn.read_thrown END"),
    *(
        (f"ftn_{c}", "INTEGER", f"ftn.{c}")
        for c in ("n_offense_backfield", "n_defense_box", "n_blitzers", "n_pass_rushers")
    ),
    *(
        (f"ftn_{c}", "BOOLEAN", f"ftn.{c}")
        for c in split_names(
            "is_no_huddle is_motion is_play_action is_screen_pass is_rpo is_trick_play is_qb_out_of_pocket "
            "is_interception_worthy is_throw_away is_catchable_ball is_contested_ball is_created_reception "
            "is_drop is_qb_sneak is_qb_fault_sack"
        )
    ),
)

_NGS_SPECS: tuple[tuple[str, str, tuple[tuple[str, str], ...]], ...] = (
    (
        "ngs_p",
        "passing",
        (
            *(
                (c, c)
                for c in split_names(
                    "attempts avg_time_to_throw avg_completed_air_yards avg_intended_air_yards avg_air_yards_differential"
                )
            ),
            ("aggressiveness / 100", "aggressiveness"),
            ("max_completed_air_distance", "max_completed_air_distance"),
            ("avg_air_yards_to_sticks", "avg_air_yards_to_sticks"),
            ("expected_completion_percentage / 100", "expected_completion_pct"),
            ("completion_percentage_above_expectation", "cpoe"),
            ("avg_air_distance", "avg_air_distance"),
            ("max_air_distance", "max_air_distance"),
        ),
    ),
    (
        "ngs_ru",
        "rushing",
        (
            ("efficiency", "efficiency"),
            ("percent_attempts_gte_eight_defenders / 100", "pct_8_box"),
            ("avg_time_to_los", "avg_time_to_los"),
            ("expected_rush_yards", "expected_yards"),
            ("rush_yards_over_expected", "ryoe"),
            ("rush_yards_over_expected_per_att", "ryoe_per_att"),
            ("rush_pct_over_expected", "pct_over_expected"),
        ),
    ),
    (
        "ngs_re",
        "receiving",
        (
            *((c, c) for c in ("avg_cushion", "avg_separation", "avg_intended_air_yards")),
            ("percent_share_of_intended_air_yards / 100", "intended_air_yards_share"),
            *((c, c) for c in ("avg_yac", "avg_expected_yac", "avg_yac_above_expectation")),
        ),
    ),
)

_RUN_ID_STARTED_AT_FORMAT = "core_%Y%m%dT%H%M%SZ"


def _american_odds_raw_prob_sql(column_expr: str) -> str:
    return (
        f"CASE WHEN {column_expr} < 0 THEN (-{column_expr}) / (-{column_expr} + 100.0) "
        f"WHEN {column_expr} > 0 THEN 100.0 / ({column_expr} + 100.0) END"
    )


def _clean_injury_label_sql(column_expr: str) -> str:
    cleaned = clean_text_sql(column_expr)
    return (
        f"CASE WHEN {cleaned} = '--' THEN NULL "
        f"WHEN {cleaned} = 'Not injury related - resting p' THEN 'Not injury related - resting player' "
        f"ELSE NULLIF(regexp_replace({cleaned}, '^-\\s+', ''), '') END"
    )


class BuildFailed(Exception):
    """A build stopped before publishing anything; `layer` names the layer."""

    layer: str

    def __init__(self, errors: list[str], report: CheckReport | None = None):
        super().__init__("; ".join(errors))
        self.errors = errors
        self.report = report


class CoreBuildFailed(BuildFailed):
    layer = "silver/nfl"


class CoreBuildDeferred(Exception):
    """A game played in the last two days is not in every feed yet, so the build waits for a later run."""

    def __init__(self, reasons: list[str]):
        super().__init__("; ".join(reasons))
        self.reasons = reasons


@dataclass(frozen=True)
class BuildSummary:
    run_id: str
    row_counts_by_table: dict[str, int]
    report: CheckReport
    published: bool
    changes: list[TableChange] | None


def _require_clean_inputs(clean_dir: Path) -> None:
    if missing := [name for name in REQUIRED_CLEAN_DATASETS if not any((clean_dir / name).glob("*.parquet"))]:
        raise CoreBuildFailed(
            [
                f"missing clean dataset(s) needed to build silver/nfl tables: {', '.join(missing)}; run bronze ingest first"
            ]
        )


def _build_game_table(connection: duckdb.DuckDBPyConnection, clean_dir: Path, staged_core_dir: Path) -> int:
    """One row per game from schedules, correcting neutral-site venues, weather, rest days, and starters (docs/DATA_VERIFICATION.md 2.13, 2.18)."""
    schedules = sql_path(clean_dir / "schedules" / "games.parquet")
    pbp = sql_path(clean_dir / "pbp" / "*.parquet")
    players = sql_path(clean_dir / "players" / "players.parquet")
    rosters = sql_path(clean_dir / "weekly_rosters" / "*.parquet")
    team_stats = sql_path(clean_dir / "stats_team_week" / "*.parquet")
    open_air_stadiums = ", ".join(f"'{s}'" for s in _OPEN_AIR_STADIUMS_ABROAD)
    abandoned_games = ", ".join(f"({season}, '{gameday}', '{team}')" for season, gameday, team in _ABANDONED_GAMES)
    home_prob, away_prob = _american_odds_raw_prob_sql("home_moneyline"), _american_odds_raw_prob_sql("away_moneyline")
    query = f"""
        WITH play_venue AS (SELECT game_id, min(stadium) AS stadium, min(weather) AS weather FROM read_parquet('{pbp}') GROUP BY game_id),
        usual_stadium AS (
            SELECT season, home_team, first(stadium_id ORDER BY home_games DESC, stadium_id) AS stadium_id
            FROM (SELECT season, home_team, stadium_id, count(*) AS home_games FROM read_parquet('{schedules}') WHERE location = 'Home' GROUP BY season, home_team, stadium_id)
            GROUP BY season, home_team
        ),
        -- Nearest played Home surface per (season, stadium_id) for missing/stale upstream listings (docs/DATA_VERIFICATION.md 2.13).
        played_surface AS (
            SELECT game_id,
                   last_value(surface IGNORE NULLS) OVER (stadium_season ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS earlier_surface,
                   first_value(surface IGNORE NULLS) OVER (stadium_season ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING) AS later_surface
            FROM (SELECT game_id, season, stadium_id, gameday, CASE WHEN home_score IS NOT NULL THEN {clean_text_sql("surface")} END AS surface
                  FROM read_parquet('{schedules}') WHERE location = 'Home' AND NULLIF(stadium_id, '') IS NOT NULL)
            WINDOW stadium_season AS (PARTITION BY season, stadium_id ORDER BY gameday, game_id)
        ),
        team_dates AS (
            SELECT game_id, season, CAST(gameday AS DATE) AS gameday, {normalize_franchise_code_sql("home_team")} AS team, home_rest AS listed_rest FROM read_parquet('{schedules}')
            UNION ALL SELECT game_id, season, CAST(gameday AS DATE), {normalize_franchise_code_sql("away_team")}, away_rest FROM read_parquet('{schedules}')
            UNION ALL SELECT NULL, season, CAST(gameday AS DATE), team, NULL FROM (VALUES {abandoned_games}) AS abandoned(season, gameday, team)
        ),
        -- Recount rest days; schedules is wrong after Saturday and moved games (docs/DATA_VERIFICATION.md 2.13, 2.18).
        team_rest AS (
            SELECT game_id, team, CAST(coalesce(gameday - lag(gameday) OVER (PARTITION BY season, team ORDER BY gameday), listed_rest) AS INTEGER) AS rest_days FROM team_dates
        ),
        qb_roster AS (
            SELECT DISTINCT CAST(season AS INTEGER) AS season, CAST(week AS INTEGER) AS week, {normalize_franchise_code_sql("team")} AS team, NULLIF(gsis_id, '') AS gsis_id
            FROM read_parquet('{rosters}', union_by_name=true) WHERE position = 'QB' AND NULLIF(gsis_id, '') IS NOT NULL
        ),
        player_qb AS (SELECT gsis_id, display_name, position FROM read_parquet('{players}')),
        team_play AS (
            SELECT game_id, season, week, {normalize_franchise_code_sql("posteam")} AS team, order_sequence, play_id,
                   coalesce(qb_dropback = 1, false) AS dropped_back,
                   CASE WHEN qb_dropback = 1 THEN coalesce(NULLIF(passer_player_id, ''), NULLIF(rusher_player_id, '')) ELSE NULLIF(rusher_player_id, '') END AS player_id
            FROM read_parquet('{pbp}') WHERE NULLIF(posteam, '') IS NOT NULL
        ),
        qb_in_game AS (
            SELECT t.game_id, t.team, t.player_id AS qb_id, count(*) FILTER (WHERE t.dropped_back) AS dropbacks,
                   min((t.order_sequence, t.play_id)) FILTER (WHERE t.dropped_back) AS first_dropback, min((t.order_sequence, t.play_id)) AS first_play
            FROM team_play t JOIN read_parquet('{schedules}') s USING (game_id)
            LEFT JOIN qb_roster r ON r.season = t.season AND r.week = t.week AND r.team = t.team AND r.gsis_id = t.player_id
            LEFT JOIN player_qb pq ON pq.gsis_id = t.player_id
            WHERE r.gsis_id IS NOT NULL OR (t.season < 2016 AND (pq.position = 'QB' OR t.player_id IN (NULLIF(s.home_qb_id, ''), NULLIF(s.away_qb_id, ''))))
            GROUP BY ALL HAVING count(*) FILTER (WHERE t.dropped_back) > 0
        ),
        first_qbs AS (SELECT game_id, team, arg_min(qb_id, first_dropback) AS first_to_drop_back, arg_min(qb_id, first_play) AS first_to_drop_back_or_run FROM qb_in_game GROUP BY ALL),
        starting_qb AS (
            SELECT f.game_id, f.team, CASE WHEN ran_first.dropbacks > dropped_first.dropbacks THEN f.first_to_drop_back_or_run ELSE f.first_to_drop_back END AS qb_id
            FROM first_qbs f
            JOIN qb_in_game dropped_first ON dropped_first.game_id = f.game_id AND dropped_first.team = f.team AND dropped_first.qb_id = f.first_to_drop_back
            JOIN qb_in_game ran_first ON ran_first.game_id = f.game_id AND ran_first.team = f.team AND ran_first.qb_id = f.first_to_drop_back_or_run
        ),
        listed AS (
            SELECT s.* EXCLUDE (stadium_id, stadium, roof, surface, home_rest, away_rest, home_qb_id, away_qb_id),
                   (s.location = 'Neutral' AND s.game_type != 'SB' AND s.stadium_id = usual.stadium_id) AS at_home_stadium_on_paper,
                   s.stadium_id AS listed_stadium_id, s.stadium AS listed_stadium, s.roof AS listed_roof, s.surface AS listed_surface,
                   ps.earlier_surface, ps.later_surface, hr.rest_days AS home_rest, ar.rest_days AS away_rest,
                   CASE WHEN s.home_score IS NOT NULL AND hq.qb_id IS NOT NULL THEN hq.qb_id ELSE s.home_qb_id END AS home_qb_id,
                   CASE WHEN s.home_score IS NOT NULL AND aq.qb_id IS NOT NULL THEN aq.qb_id ELSE s.away_qb_id END AS away_qb_id,
                   play_venue.stadium AS play_stadium,
                   TRY_CAST(regexp_extract(play_venue.weather, '{TEMPERATURE_IN_WEATHER_TEXT}', 1) AS INTEGER) AS text_temp,
                   TRY_CAST(regexp_extract(play_venue.weather, '{WIND_IN_WEATHER_TEXT}', 1) AS INTEGER) AS text_wind
            FROM read_parquet('{schedules}') s
            LEFT JOIN usual_stadium usual USING (season, home_team) LEFT JOIN played_surface ps USING (game_id) LEFT JOIN play_venue USING (game_id)
            LEFT JOIN team_rest hr ON hr.game_id = s.game_id AND hr.team = {normalize_franchise_code_sql("s.home_team")}
            LEFT JOIN team_rest ar ON ar.game_id = s.game_id AND ar.team = {normalize_franchise_code_sql("s.away_team")}
            LEFT JOIN starting_qb hq ON hq.game_id = s.game_id AND hq.team = {normalize_franchise_code_sql("s.home_team")}
            LEFT JOIN starting_qb aq ON aq.game_id = s.game_id AND aq.team = {normalize_franchise_code_sql("s.away_team")}
        ),
        -- Upstream merges 2001-2002 Jacksonville home team stats into the visitor's row (docs/DATA_VERIFICATION.md 2.13).
        box_scores AS (
            SELECT t.game_id, count(*) = 2 AND bool_and(coalesce(
                6 * (coalesce(t.passing_tds, 0) + coalesce(t.rushing_tds, 0) + coalesce(t.def_tds, 0) + coalesce(t.special_teams_tds, 0) + coalesce(t.fumble_recovery_tds, 0))
                + 3 * coalesce(t.fg_made, 0) + coalesce(t.pat_made, 0)
                + 2 * (coalesce(t.rushing_2pt_conversions, 0) + coalesce(t.receiving_2pt_conversions, 0) + coalesce(t.def_2pt_made, 0) + coalesce(t.def_safeties, 0))
                = CASE {normalize_franchise_code_sql("t.team")} WHEN {normalize_franchise_code_sql("s.home_team")} THEN s.home_score WHEN {normalize_franchise_code_sql("s.away_team")} THEN s.away_score END,
                false)) AS add_up
            FROM read_parquet('{team_stats}') t JOIN read_parquet('{schedules}') s USING (game_id) GROUP BY t.game_id
        ),
        sched AS (
            SELECT listed.* EXCLUDE (temp, wind, home_qb_name, away_qb_name),
                   CASE WHEN at_home_stadium_on_paper THEN NULL ELSE listed_stadium_id END AS stadium_id,
                   CASE WHEN at_home_stadium_on_paper THEN coalesce(play_stadium, listed_stadium) ELSE listed_stadium END AS stadium,
                   CASE WHEN location = 'Neutral' AND (CASE WHEN at_home_stadium_on_paper THEN coalesce(play_stadium, listed_stadium) ELSE listed_stadium END) IN ({open_air_stadiums}) THEN 'outdoors'
                        WHEN at_home_stadium_on_paper THEN NULL ELSE listed_roof END AS roof,
                   CASE WHEN at_home_stadium_on_paper THEN NULL
                        WHEN location = 'Home' AND home_score IS NOT NULL THEN coalesce({clean_text_sql("listed_surface")}, earlier_surface, later_surface)
                        WHEN location = 'Home' THEN coalesce(earlier_surface, {clean_text_sql("listed_surface")}) ELSE listed_surface END AS surface,
                   temp AS listed_temp, CASE WHEN wind BETWEEN 0 AND 55 THEN wind END AS listed_wind,
                   coalesce(hp.display_name, listed.home_qb_name) AS home_qb_name, coalesce(ap.display_name, listed.away_qb_name) AS away_qb_name
            FROM listed
            LEFT JOIN player_qb hp ON hp.gsis_id = NULLIF(listed.home_qb_id, '')
            LEFT JOIN player_qb ap ON ap.gsis_id = NULLIF(listed.away_qb_id, '')
        )
        SELECT game_id, season, game_type, week, CAST(sched.gameday AS DATE) AS gameday, weekday, gametime,
               CASE WHEN gametime IS NOT NULL AND gametime != '' THEN timezone('America/New_York', strptime(sched.gameday || ' ' || gametime, '%Y-%m-%d %H:%M')) ELSE NULL END AS kickoff_utc,
               {normalize_franchise_code_sql("home_team")} AS home_team, {normalize_franchise_code_sql("away_team")} AS away_team,
               home_score, away_score, result, total, overtime,
               CASE WHEN home_score IS NOT NULL THEN coalesce(box_scores.add_up, false) END AS box_scores_add_up,
               location, div_game, spread_line, total_line,
               CASE WHEN total_line IS NOT NULL AND spread_line IS NOT NULL THEN (total_line + spread_line) / 2.0 END AS home_implied_total,
               CASE WHEN total_line IS NOT NULL AND spread_line IS NOT NULL THEN (total_line - spread_line) / 2.0 END AS away_implied_total,
               home_moneyline, away_moneyline,
               CASE WHEN {home_prob} IS NOT NULL AND {away_prob} IS NOT NULL THEN {home_prob} / ({home_prob} + {away_prob}) END AS home_vig_free_win_probability,
               CASE WHEN {home_prob} IS NOT NULL AND {away_prob} IS NOT NULL THEN {away_prob} / ({home_prob} + {away_prob}) END AS away_vig_free_win_probability,
               home_spread_odds, away_spread_odds, over_odds, under_odds, home_rest, away_rest, roof, surface,
               coalesce(listed_temp, CASE WHEN roof IN ('outdoors', 'open') THEN text_temp END) AS temp,
               coalesce(listed_wind, CASE WHEN roof IN ('outdoors', 'open') AND text_wind BETWEEN 0 AND 55 THEN text_wind END) AS wind,
               home_qb_id, away_qb_id, home_qb_name, away_qb_name, home_coach, away_coach, referee, stadium_id, stadium, old_game_id, pfr, espn
        FROM sched LEFT JOIN box_scores USING (game_id) ORDER BY game_id
    """
    return write_cleaned_text_parquet(connection, query, staged_core_dir / "game.parquet")


def _build_team_game_table(connection: duckdb.DuckDBPyConnection, clean_dir: Path, staged_core_dir: Path) -> int:
    team_stats = sql_path(clean_dir / "stats_team_week" / "*.parquet")
    pbp = sql_path(clean_dir / "pbp" / "*.parquet")
    game_path = sql_path(staged_core_dir / "game.parquet")
    norm_team, norm_opp = normalize_franchise_code_sql("t.team"), normalize_franchise_code_sql("t.opponent_team")
    is_home = f"{norm_team} = g.home_team"
    ha_selects = ", ".join(
        f"CASE WHEN {is_home} THEN {h} ELSE {a} END AS {alias}"
        for alias, h, a in (
            ("points_scored", "g.home_score", "g.away_score"),
            ("points_allowed", "g.away_score", "g.home_score"),
            ("favored_by", "g.spread_line", "-g.spread_line"),
            ("team_implied_total", "g.home_implied_total", "g.away_implied_total"),
            ("opponent_implied_total", "g.away_implied_total", "g.home_implied_total"),
            ("team_moneyline", "g.home_moneyline", "g.away_moneyline"),
            ("team_vig_free_win_probability", "g.home_vig_free_win_probability", "g.away_vig_free_win_probability"),
            ("team_rest", "g.home_rest", "g.away_rest"),
            ("opponent_rest", "g.away_rest", "g.home_rest"),
        )
    )
    query = f"""
        WITH scoring_play AS (
            SELECT game_id, {normalize_franchise_code_sql("posteam")} AS posteam, {normalize_franchise_code_sql("defteam")} AS defteam,
                   play_type, touchdown, {normalize_franchise_code_sql("td_team")} AS td_team, safety,
                   -- Score delta identifies the scoring team (handles muffed punts recovered in end zone; docs/DATA_VERIFICATION.md 4.2).
                   coalesce(posteam_score_post > posteam_score, false) AS posteam_gained
            FROM read_parquet('{pbp}') WHERE touchdown = 1 OR safety = 1
        ),
        fumble_recovery_td AS (
            SELECT game_id, team, CAST(count(*) FILTER (WHERE by_offense) AS INTEGER) AS offensive_fumble_recovery_tds,
                   CAST(count(*) FILTER (WHERE NOT by_offense) AS INTEGER) AS defensive_fumble_recovery_tds
            FROM ({fumble_recovery_touchdowns_sql(clean_dir)}) GROUP BY game_id, team
        ),
        -- Excluded per catalog/draftkings.yml and docs/DATA_VERIFICATION.md 4.2.
        opponent_points_not_allowed_by_defense AS (
            SELECT game_id, team, CAST(sum(defensive_td_points) AS INTEGER) AS opponent_defensive_td_points,
                   CAST(sum(safety_points) AS INTEGER) AS opponent_safety_points
            FROM (
                SELECT game_id, posteam AS team, 6 AS defensive_td_points, 0 AS safety_points
                FROM scoring_play WHERE touchdown = 1 AND td_team = defteam AND play_type IN ('pass', 'run')
                UNION ALL SELECT game_id, CASE WHEN posteam_gained THEN defteam ELSE posteam END, 0, 2 FROM scoring_play WHERE safety = 1
            ) WHERE team IS NOT NULL GROUP BY game_id, team
        )
        SELECT t.game_id, {norm_team} AS team, {norm_opp} AS opponent, t.season, t.week, g.game_type, t.season_type, g.kickoff_utc,
               ({is_home}) AS is_designated_home, g.location, {ha_selects}, g.total_line,
               g.div_game, g.roof, g.surface, g.temp, g.wind,
               coalesce(fr.offensive_fumble_recovery_tds, 0) AS offensive_fumble_recovery_tds,
               coalesce(fr.defensive_fumble_recovery_tds, 0) AS defensive_fumble_recovery_tds,
               coalesce(ond.opponent_defensive_td_points, 0) AS opponent_defensive_td_points,
               coalesce(ond.opponent_safety_points, 0) AS opponent_safety_points,
               CAST(CASE WHEN {norm_team} = g.home_team THEN g.away_score ELSE g.home_score END
                    - coalesce(ond.opponent_defensive_td_points, 0) - coalesce(ond.opponent_safety_points, 0) AS INTEGER) AS points_allowed_excluding_offense,
               opp.sacks_suffered AS team_def_sacks,
               t.* EXCLUDE (game_id, team, opponent_team, season, week, season_type)
        FROM read_parquet('{team_stats}') t
        JOIN read_parquet('{game_path}') g USING (game_id)
        LEFT JOIN fumble_recovery_td fr ON fr.game_id = t.game_id AND fr.team = {norm_team}
        LEFT JOIN read_parquet('{team_stats}') opp ON opp.game_id = t.game_id AND {normalize_franchise_code_sql("opp.team")} = {norm_opp}
        LEFT JOIN opponent_points_not_allowed_by_defense ond ON ond.game_id = t.game_id AND ond.team = {norm_team}
        ORDER BY t.game_id, team
    """
    return write_cleaned_text_parquet(connection, query, staged_core_dir / "team_game.parquet")


def _build_player_table(connection: duckdb.DuckDBPyConnection, clean_dir: Path, staged_core_dir: Path) -> int:
    players, rosters = (
        sql_path(clean_dir / "players" / "players.parquet"),
        sql_path(clean_dir / "weekly_rosters" / "*.parquet"),
    )
    query = f"""
        WITH roster_ids AS (
            SELECT gsis_id,
                   arg_max(NULLIF(CAST(sleeper_id AS VARCHAR), ''), CAST(season AS INTEGER) * 100 + CAST(week AS INTEGER)) FILTER (WHERE NULLIF(CAST(sleeper_id AS VARCHAR), '') IS NOT NULL) AS sleeper_id,
                   arg_max(NULLIF(CAST(yahoo_id AS VARCHAR), ''), CAST(season AS INTEGER) * 100 + CAST(week AS INTEGER)) FILTER (WHERE NULLIF(CAST(yahoo_id AS VARCHAR), '') IS NOT NULL) AS yahoo_id
            FROM read_parquet('{rosters}', union_by_name=true) GROUP BY gsis_id
        )
        SELECT p.* EXCLUDE (latest_team, draft_team) REPLACE (TRY_CAST(p.birth_date AS DATE) AS birth_date)
                   RENAME ({", ".join(f"{old} AS {new}" for old, new in _PLAYER_RENAMES.items())}),
               {normalize_franchise_code_sql("p.latest_team")} AS latest_team,
               {normalize_franchise_code_sql("p.draft_team")} AS draft_team, r.sleeper_id, r.yahoo_id
        FROM read_parquet('{players}') p LEFT JOIN roster_ids r USING (gsis_id) ORDER BY p.gsis_id
    """
    return write_cleaned_text_parquet(connection, query, staged_core_dir / "player.parquet")


def _player_game_stat_selects(connection: duckdb.DuckDBPyConnection, player_stats: str) -> str:
    """Select list carrying every stats_player_week column into player_game with snap-only zero fills and finite floats."""
    selects: list[str] = []
    for col, col_type, *_ in connection.sql(f"DESCRIBE SELECT * FROM read_parquet('{player_stats}')").fetchall():
        if col in _STAT_KEY_COLUMNS:
            continue
        val = f'CASE WHEN isfinite(s."{col}") THEN s."{col}" END' if col_type in _FLOAT_COLUMN_TYPES else f's."{col}"'
        if col in _STAT_PLAYER_FALLBACK_COLUMNS:
            expr = f"coalesce({val}, p.{_STAT_PLAYER_FALLBACK_COLUMNS[col]})"
        elif col_type in _NUMERIC_COLUMN_TYPES and col not in _STAT_COLUMNS_EMPTY_WITHOUT_AN_ATTEMPT:
            expr = f"CASE WHEN s.player_id IS NULL THEN 0 ELSE {val} END"
        else:
            expr = val
        selects.append(f'{expr} AS "{_STAT_COLUMN_RENAMES.get(col, col)}"')
    return ", ".join(selects)


def _build_player_game_table(connection: duckdb.DuckDBPyConnection, clean_dir: Path, staged_core_dir: Path) -> int:
    """One row per player per game with a stat line or snap, joining NGS, PFR, roster/snap positions, and expected points."""
    player_stats = sql_path(clean_dir / "stats_player_week" / "*.parquet")
    game_path, player_path = sql_path(staged_core_dir / "game.parquet"), sql_path(staged_core_dir / "player.parquet")
    rosters = sql_path(clean_dir / "weekly_rosters" / "*.parquet")
    ngs_paths = {k: sql_path(clean_dir / f"ngs_{k}" / f"ngs_{k}.parquet") for k in ("passing", "rushing", "receiving")}
    pfr_paths = {k: sql_path(clean_dir / f"pfr_week_{k}" / "*.parquet") for k in ("pass", "rush", "rec", "def")}
    game_id, player_id = "coalesce(s.game_id, snap.game_id)", "coalesce(s.player_id, snap.player_id)"
    season, week = "coalesce(s.season, g.season)", "coalesce(s.week, g.week)"
    team = f"coalesce({normalize_franchise_code_sql('s.team')}, snap.team)"
    opponent = f"coalesce({normalize_franchise_code_sql('s.opponent_team')}, snap.opponent)"
    # Prefer snap_counts's PFR id over players.pfr_id for PFR joins (docs/DATA_VERIFICATION.md 2.8).
    pfr_id = "coalesce(snap.pfr_id, NULLIF(p.pfr_id, ''))"
    pfr_selects = ", ".join(
        f"CAST({src} AS INTEGER) AS {out}" if is_int else f"{src} AS {out}" for out, src, is_int in _PFR_SELECT_COLUMNS
    )
    # Scale 0-100 NGS percentages to 0-1; CPOE stays in percentage points (docs/DATA_VERIFICATION.md 2.12).
    ngs_ctes = ", ".join(
        f"{alias} AS (SELECT season, {NGS_WEEK_AS_SCHEDULE_WEEK} AS week, player_gsis_id AS player_id, "
        + ", ".join(
            f"{expr} AS ngs_{kind[:4] if kind != 'passing' else 'pass'}_{out}"
            if kind != "receiving"
            else f"{expr} AS ngs_rec_{out}"
            for expr, out in cols
        )
        + f" FROM read_parquet('{ngs_paths[kind]}') WHERE week > 0)"
        for alias, kind, cols in _NGS_SPECS
    )
    ep_dir = clean_dir / "expected_fantasy_points_week"
    ep_cols = {f"expected_{c}": f"ep.{c}_exp" for c in _EXPECTED_POINTS_STAT_NAMES} | {
        "total_fantasy_points_over_expected": "ep.total_fantasy_points - ep.total_fantasy_points_exp"
    }
    if any(ep_dir.glob("*.parquet")):
        ep_selects = ", ".join(f"{expr} AS {name}" for name, expr in ep_cols.items())
        ep_join = f"LEFT JOIN read_parquet('{sql_path(ep_dir / '*.parquet')}', union_by_name=true) ep ON ep.game_id = g.game_id AND ep.player_id = {player_id}"
    else:
        ep_selects = ", ".join(f"CAST(NULL AS DOUBLE) AS {name}" for name in ep_cols)
        ep_join = ""
    connection.execute(
        f"CREATE OR REPLACE TEMP TABLE _nfl_snap_counts_resolved AS ({snap_counts_with_player_sql(clean_dir, staged_core_dir)})"
    )
    query = f"""
        WITH listed_snap AS (SELECT * EXCLUDE (season, week) FROM _nfl_snap_counts_resolved WHERE player_id IS NOT NULL),
        reversed_game AS (
            SELECT game_id FROM listed_snap JOIN read_parquet('{player_stats}') s USING (game_id, player_id)
            GROUP BY game_id HAVING count(*) FILTER (WHERE {normalize_franchise_code_sql("s.team")} = listed_snap.opponent)
                                  > count(*) FILTER (WHERE {normalize_franchise_code_sql("s.team")} = listed_snap.team)
        ),
        snap AS (
            SELECT listed_snap.* EXCLUDE (team, opponent),
                   CASE WHEN reversed_game.game_id IS NULL THEN team ELSE opponent END AS team,
                   CASE WHEN reversed_game.game_id IS NULL THEN opponent ELSE team END AS opponent
            FROM listed_snap LEFT JOIN reversed_game USING (game_id)
        ),
        {ngs_ctes},
        roster_week AS (
            SELECT CAST(season AS INTEGER) AS season, CAST(week AS INTEGER) AS week,
                   {normalize_franchise_code_sql("team")} AS team, NULLIF(gsis_id, '') AS player_id, min(NULLIF(position, '')) AS roster_position
            FROM read_parquet('{rosters}', union_by_name=true) WHERE NULLIF(gsis_id, '') IS NOT NULL GROUP BY ALL
        ),
        play_fumble_tds AS (
            SELECT game_id, gsis_id AS player_id, team,
                   CAST(count(*) FILTER (WHERE by_offense) AS INTEGER) AS offensive_fumble_recovery_tds,
                   CAST(count(*) FILTER (WHERE NOT by_offense) AS INTEGER) AS defensive_fumble_recovery_tds
            FROM ({fumble_recovery_touchdowns_sql(clean_dir)}) GROUP BY game_id, gsis_id, team
        )
        SELECT {game_id} AS game_id, {player_id} AS gsis_id, {season} AS season, {week} AS week, g.game_type,
               coalesce(s.season_type, CASE WHEN g.game_type = 'REG' THEN 'REG' ELSE 'POST' END) AS season_type,
               g.kickoff_utc, {team} AS team, {opponent} AS opponent, ({team} = g.home_team) AS is_designated_home,
               g.location, (s.player_id IS NOT NULL) AS has_stat_line, rw.roster_position, snap.position AS snap_count_position,
               {_player_game_stat_selects(connection, player_stats)},
               CAST(snap.offense_snaps AS INTEGER) AS offense_snaps,
               CASE WHEN snap.offense_pct > 1.0 THEN 1.0 ELSE snap.offense_pct END AS offense_pct,
               CAST(snap.defense_snaps AS INTEGER) AS defense_snaps,
               CASE WHEN snap.defense_pct > 1.0 THEN 1.0 ELSE snap.defense_pct END AS defense_pct,
               CAST(snap.st_snaps AS INTEGER) AS st_snaps,
               CASE WHEN snap.st_pct > 1.0 THEN 1.0 ELSE snap.st_pct END AS st_pct,
               ngs_p.* EXCLUDE (season, week, player_id), ngs_ru.* EXCLUDE (season, week, player_id), ngs_re.* EXCLUDE (season, week, player_id),
               {pfr_selects},
               coalesce(pft.offensive_fumble_recovery_tds, 0) AS offensive_fumble_recovery_tds,
               coalesce(pft.defensive_fumble_recovery_tds, 0) AS defensive_fumble_recovery_tds, {ep_selects}
        FROM read_parquet('{player_stats}') s
        FULL OUTER JOIN snap ON s.game_id = snap.game_id AND s.player_id = snap.player_id
        JOIN read_parquet('{game_path}') g ON g.game_id = {game_id}
        LEFT JOIN read_parquet('{player_path}') p ON p.gsis_id = {player_id}
        LEFT JOIN roster_week rw ON rw.season = {season} AND rw.week = {week} AND rw.team = {team} AND rw.player_id = {player_id}
        LEFT JOIN play_fumble_tds pft ON pft.game_id = g.game_id AND pft.player_id = {player_id} AND pft.team = {team}
        LEFT JOIN ngs_p ON ngs_p.season = {season} AND ngs_p.week = {week} AND ngs_p.player_id = {player_id}
        LEFT JOIN ngs_ru ON ngs_ru.season = {season} AND ngs_ru.week = {week} AND ngs_ru.player_id = {player_id}
        LEFT JOIN ngs_re ON ngs_re.season = {season} AND ngs_re.week = {week} AND ngs_re.player_id = {player_id}
        LEFT JOIN read_parquet('{pfr_paths["pass"]}') pp ON pp.game_id = g.game_id AND {pfr_id} = NULLIF(pp.pfr_player_id, '')
        LEFT JOIN read_parquet('{pfr_paths["rush"]}') pru ON pru.game_id = g.game_id AND {pfr_id} = NULLIF(pru.pfr_player_id, '')
        LEFT JOIN read_parquet('{pfr_paths["rec"]}') pre ON pre.game_id = g.game_id AND {pfr_id} = NULLIF(pre.pfr_player_id, '')
        LEFT JOIN read_parquet('{pfr_paths["def"]}') pd ON pd.game_id = g.game_id AND {pfr_id} = NULLIF(pd.pfr_player_id, '')
        {ep_join}
        ORDER BY game_id, gsis_id
    """
    return write_cleaned_text_parquet(connection, query, staged_core_dir / "player_game.parquet")


_PLAY_GAME_COLUMNS = ("stadium", "stadium_id", "roof", "surface", "temp", "wind")
_PLAY_PART_COLUMNS: tuple[tuple[str, str, str], ...] = (
    ("offense_formation", "VARCHAR", "part.offense_formation"),
    ("offense_personnel", "VARCHAR", "part.offense_personnel"),
    ("defenders_in_box", "INTEGER", "part.defenders_in_box"),
    ("defense_personnel", "VARCHAR", "part.defense_personnel"),
    *(
        (
            count_col,
            "INTEGER",
            (
                f"CASE WHEN p.play_type IN ({_SPECIAL_TEAMS_PLAY_TYPES}) THEN NULL "
                f"WHEN NULLIF(trim(part.{p_col}), '') IS NOT NULL THEN CAST(coalesce(list_sum(list_transform("
                f"regexp_extract_all(part.{p_col}, '(\\d+) (?:{pos_words})(?:,|$)', 1), "
                f"lambda players: CAST(players AS INTEGER))), 0) AS INTEGER) END"
            ),
        )
        for count_col, (p_col, pos_words) in _PERSONNEL_COUNTS.items()
    ),
    ("number_of_pass_rushers", "INTEGER", "CASE WHEN p.qb_dropback = 1 THEN part.number_of_pass_rushers END"),
    ("n_offense", "INTEGER", "NULLIF(part.n_offense, 0)"),
    ("n_defense", "INTEGER", "NULLIF(part.n_defense, 0)"),
    ("offense_players", "VARCHAR", "part.offense_players"),
    ("defense_players", "VARCHAR", "part.defense_players"),
    ("ngs_air_yards", "DOUBLE", "CASE WHEN p.qb_dropback = 1 THEN part.ngs_air_yards END"),
    ("time_to_throw", "DOUBLE", "CASE WHEN p.qb_dropback = 1 THEN part.time_to_throw END"),
    ("was_pressure", "BOOLEAN", "CASE WHEN p.play_type = 'pass' THEN part.was_pressure END"),
    ("route", "VARCHAR", "CASE WHEN p.qb_dropback = 1 THEN part.route END"),
    ("defense_man_zone_type", "VARCHAR", "CASE WHEN p.play_type = 'pass' THEN part.defense_man_zone_type END"),
    ("defense_coverage_type", "VARCHAR", "CASE WHEN p.play_type = 'pass' THEN part.defense_coverage_type END"),
)


def _optional_play_columns_sql(columns: Sequence[tuple[str, str, str]], available: bool) -> str:
    return ", ".join(
        f"{expr} AS {name}" if available else f"CAST(NULL AS {sql_type}) AS {name}" for name, sql_type, expr in columns
    )


def _encode_digest_value(value: object) -> str:
    if value is None:
        return "N"
    if isinstance(value, bool):
        return f"B:{int(value)}"
    if isinstance(value, int):
        return f"I:{value}"
    if isinstance(value, float):
        return "F:nan" if math.isnan(value) else f"F:{value!r}"
    text = str(value)
    return f"S:{len(text)}:{text}"


def _game_venue_weather_digests(
    connection: duckdb.DuckDBPyConnection, game_parquet_path: Path
) -> tuple[tuple[tuple[str, str], ...], dict[int, str]]:
    col_list = ", ".join(_PLAY_GAME_COLUMNS)
    src = sql_path(game_parquet_path)
    col_types = tuple(
        (str(r[0]), str(r[1]))
        for r in connection.sql(f"DESCRIBE SELECT {col_list} FROM read_parquet('{src}')").fetchall()
    )
    rows = connection.sql(
        f"SELECT season, game_id, {col_list} FROM read_parquet('{src}') ORDER BY season, game_id"
    ).fetchall()
    digests_by_season: dict[int, hashlib._Hash] = {}
    for row in rows:
        if row[0] is not None:
            digests_by_season.setdefault(int(row[0]), hashlib.sha256()).update(
                ("|".join(_encode_digest_value(v) for v in row[1:]) + "\n").encode()
            )
    return col_types, {s: h.hexdigest() for s, h in digests_by_season.items()}


def _link_or_copy_file(src: Path, dst: Path) -> None:
    dst.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.link(src, dst)
    except OSError:
        shutil.copyfile(src, dst)


def _find_reusable_play_seasons(
    connection: duckdb.DuckDBPyConnection,
    season_inputs: Sequence[tuple[int, Path]],
    clean_dir: Path,
    staged_core_dir: Path,
    *,
    lake: LakeStore | None,
    core_state: CoreState | None,
    clean_inputs: Mapping[str, str] | None,
    current_code_sha256: str | None,
) -> dict[int, Path]:
    if (
        lake is None
        or core_state is None
        or clean_inputs is None
        or current_code_sha256 is None
        or core_state.code_sha256 != current_code_sha256
    ):
        return {}
    pub_core = lake.silver_nfl_dir
    pub_game, stg_game = pub_core / "game.parquet", staged_core_dir / "game.parquet"
    game_rec, play_rec = core_state.tables.get("game"), core_state.tables.get("play")
    if game_rec is None or play_rec is None or not pub_game.is_file() or not stg_game.is_file():
        return {}
    expected_game_sha = game_rec.files.get(lake.relative_posix_path(pub_game))
    if expected_game_sha is None:
        return {}
    try:
        if compute_file_sha256(pub_game) != expected_game_sha:
            return {}
        pub_types, pub_digests = _game_venue_weather_digests(connection, pub_game)
        stg_types, stg_digests = _game_venue_weather_digests(connection, stg_game)
    except OSError, duckdb.Error:
        return {}
    if pub_types != stg_types:
        return {}

    candidates: list[tuple[int, Path, str]] = []
    for season, pbp_path in season_inputs:
        pbp_rel = lake.relative_posix_path(pbp_path)
        part_rel = lake.relative_posix_path(clean_dir / "pbp_participation" / f"pbp_participation_{season}.parquet")
        ftn_rel = lake.relative_posix_path(clean_dir / "ftn_charting" / f"ftn_charting_{season}.parquet")
        if (
            pbp_rel not in core_state.clean_inputs
            or any(clean_inputs.get(r) != core_state.clean_inputs.get(r) for r in (pbp_rel, part_rel, ftn_rel))
            or pub_digests.get(season) != stg_digests.get(season)
        ):
            continue
        pub_play = pub_core / "play" / f"play_{season}.parquet"
        expected_play_sha = play_rec.files.get(lake.relative_posix_path(pub_play))
        if expected_play_sha is not None and pub_play.is_file():
            candidates.append((season, pub_play, expected_play_sha))
    if not candidates:
        return {}

    def _verify(item: tuple[int, Path, str]) -> tuple[int, Path] | None:
        season, path, expected = item
        try:
            return (season, path) if compute_file_sha256(path) == expected else None
        except OSError:
            return None

    workers = resolve_max_threads(len(candidates), default_cap=min(os.cpu_count() or 4, 8))
    if workers <= 1 or len(candidates) <= 1:
        verified = [_verify(item) for item in candidates]
    else:
        with ThreadPoolExecutor(max_workers=workers) as executor:
            verified = list(executor.map(_verify, candidates))
    return {pair[0]: pair[1] for pair in verified if pair is not None}


def _play_season_query(clean_dir: Path, game_path: str, season: int, pbp_path: Path) -> str:
    part_path = clean_dir / "pbp_participation" / f"pbp_participation_{season}.parquet"
    ftn_path = clean_dir / "ftn_charting" / f"ftn_charting_{season}.parquet"
    has_part, has_ftn = part_path.exists(), ftn_path.exists()
    part_join = (
        f"LEFT JOIN read_parquet('{sql_path(part_path)}') part ON p.game_id = part.nflverse_game_id AND p.play_id = CAST(part.play_id AS DOUBLE)"
        if has_part
        else ""
    )
    ftn_join = (
        f"LEFT JOIN read_parquet('{sql_path(ftn_path)}') ftn ON p.game_id = ftn.nflverse_game_id AND p.play_id = CAST(ftn.nflverse_play_id AS DOUBLE)"
        if has_ftn
        else ""
    )
    return f"""
        SELECT p.* EXCLUDE (home_team, away_team, posteam, defteam, game_stadium)
               REPLACE (CAST(p.play_id AS INTEGER) AS play_id, CAST(p.game_date AS DATE) AS game_date,
                        g.stadium AS stadium, g.stadium_id AS stadium_id, g.roof AS roof, g.surface AS surface, g.temp AS temp, g.wind AS wind),
               {normalize_franchise_code_sql("p.home_team")} AS home_team, {normalize_franchise_code_sql("p.away_team")} AS away_team,
               {normalize_franchise_code_sql("p.posteam")} AS posteam, {normalize_franchise_code_sql("p.defteam")} AS defteam,
               {_optional_play_columns_sql(_PLAY_PART_COLUMNS, has_part)}, {_optional_play_columns_sql(_PLAY_FTN_COLUMNS, has_ftn)}
        FROM read_parquet('{sql_path(pbp_path)}') p
        LEFT JOIN read_parquet('{game_path}') g ON g.game_id = p.game_id
        {part_join} {ftn_join}
        ORDER BY p.game_id, p.play_id
    """


def _build_play_tables(
    connection: duckdb.DuckDBPyConnection,
    clean_dir: Path,
    staged_core_dir: Path,
    *,
    lake: LakeStore | None = None,
    core_state: CoreState | None = None,
    clean_inputs: Mapping[str, str] | None = None,
    current_code_sha256: str | None = None,
) -> int:
    """Build per-season `play/play_<season>.parquet`, reusing unchanged seasons via hardlinks."""
    season_inputs: list[tuple[int, Path]] = []
    for pbp_path in sorted((clean_dir / "pbp").glob("*.parquet")):
        if (m := re.fullmatch(r"play_by_play_(\d{4})", pbp_path.stem)) is None:
            raise CoreBuildFailed(
                [
                    f"{pbp_path} is not a play-by-play season file; move it out of bronze/nflverse/clean/pbp/ and run silver build nfl again"
                ]
            )
        season_inputs.append((int(m.group(1)), pbp_path))
    season_inputs.sort(key=lambda item: item[0])

    staged_play_dir = staged_core_dir / "play"
    staged_play_dir.mkdir(parents=True, exist_ok=True)
    reusable = _find_reusable_play_seasons(
        connection,
        season_inputs,
        clean_dir,
        staged_core_dir,
        lake=lake,
        core_state=core_state,
        clean_inputs=clean_inputs,
        current_code_sha256=current_code_sha256,
    )
    row_counts_by_season: dict[int, int] = {}
    seasons_to_build: list[tuple[int, Path]] = []
    for season, pbp_path in season_inputs:
        staged_play_path = staged_play_dir / f"play_{season}.parquet"
        if (pub_play := reusable.get(season)) is not None:
            _link_or_copy_file(pub_play, staged_play_path)
            try:
                row_counts_by_season[season] = int(
                    connection.sql(f"SELECT count(*) FROM read_parquet('{sql_path(staged_play_path)}')").fetchall()[0][
                        0
                    ]
                )
                continue
            except duckdb.Error:
                staged_play_path.unlink(missing_ok=True)
        seasons_to_build.append((season, pbp_path))

    if seasons_to_build:
        game_path = sql_path(staged_core_dir / "game.parquet")
        workers = resolve_max_threads(len(seasons_to_build), default_cap=min(os.cpu_count() or 4, 8))
        if workers <= 1 or len(seasons_to_build) <= 1:
            for season, pbp_path in seasons_to_build:
                row_counts_by_season[season] = write_cleaned_text_parquet(
                    connection,
                    _play_season_query(clean_dir, game_path, season, pbp_path),
                    staged_play_dir / f"play_{season}.parquet",
                )
        else:
            pb = resolve_execution_budget()
            wb = ExecutionBudget(
                max_threads=pb.max_threads,
                duckdb_threads=pb.duckdb_threads or 1,
                duckdb_memory_limit=pb.duckdb_memory_limit,
            )

            def _build_one(item: tuple[int, Path]) -> tuple[int, int]:
                s, p = item
                wc = open_utc_duckdb(wb)
                try:
                    return s, write_cleaned_text_parquet(
                        wc, _play_season_query(clean_dir, game_path, s, p), staged_play_dir / f"play_{s}.parquet"
                    )
                finally:
                    wc.close()

            with ThreadPoolExecutor(max_workers=workers) as executor:
                for fut in [executor.submit(_build_one, item) for item in seasons_to_build]:
                    s, rows = fut.result()
                    row_counts_by_season[s] = rows

    logger.info("play seasons: %d reused, %d built", len(season_inputs) - len(seasons_to_build), len(seasons_to_build))
    return sum(row_counts_by_season[season] for season, _ in season_inputs)


def _build_player_week_availability_table(
    connection: duckdb.DuckDBPyConnection, clean_dir: Path, staged_core_dir: Path
) -> int:
    rosters, injuries = (
        sql_path(clean_dir / "weekly_rosters" / "*.parquet"),
        sql_path(clean_dir / "injuries" / "*.parquet"),
    )
    # Upstream dropped date_modified in 2025 and stored Pacific clock time as UTC through 2020 (docs/DATA_VERIFICATION.md 1, 2.7).
    injury_columns = connection.sql(f"SELECT * FROM read_parquet('{injuries}', union_by_name=true) LIMIT 0").columns
    report_modified = (
        f"CASE WHEN CAST(season AS INTEGER) <= {_LAST_SEASON_WITH_PACIFIC_REPORT_TIMES} THEN timezone('America/Los_Angeles', date_modified AT TIME ZONE 'UTC') ELSE date_modified END"
        if "date_modified" in injury_columns
        else "CAST(NULL AS TIMESTAMPTZ)"
    )
    inactives_dir = clean_dir.parent.parent / "intake" / "gameday_inactives"
    inactive_files = sorted(inactives_dir.rglob("*.parquet")) if inactives_dir.is_dir() else []
    if inactive_files:
        inactive_paths_sql = ", ".join(f"'{sql_path(path)}'" for path in inactive_files)
        gameday_cte = f""",
        gameday_inactives AS (
            SELECT CAST(season AS INTEGER) AS season, CAST(week AS INTEGER) AS week, {normalize_franchise_code_sql("team")} AS team,
                   NULLIF(trim(gsis_id), '') AS gsis_id, upper(trim(game_status)) AS gameday_status,
                   coalesce(CAST(published_at_utc AS TIMESTAMPTZ), CAST(captured_at_utc AS TIMESTAMPTZ)) AS gameday_status_published_utc
            FROM read_parquet([{inactive_paths_sql}], union_by_name=true)
            WHERE season IS NOT NULL AND week IS NOT NULL AND NULLIF(trim(team), '') IS NOT NULL AND NULLIF(trim(gsis_id), '') IS NOT NULL
            QUALIFY row_number() OVER (
                PARTITION BY CAST(season AS INTEGER), CAST(week AS INTEGER), {normalize_franchise_code_sql("team")}, NULLIF(trim(gsis_id), '')
                ORDER BY CAST(captured_at_utc AS TIMESTAMPTZ) DESC NULLS LAST, CAST(published_at_utc AS TIMESTAMPTZ) DESC NULLS LAST, (upper(trim(game_status)) = 'INACTIVE') DESC
            ) = 1
        )"""
        gameday_select = ", gi.gameday_status, gi.gameday_status_published_utc"
        gameday_join = (
            "LEFT JOIN gameday_inactives gi ON gi.season = coalesce(wr.season, inj.season) "
            "AND gi.week = coalesce(wr.week, inj.week) AND gi.team = coalesce(wr.team, inj.team) "
            "AND gi.gsis_id = coalesce(wr.gsis_id, inj.gsis_id)"
        )
    else:
        gameday_cte = ""
        gameday_select = (
            ", CAST(NULL AS VARCHAR) AS gameday_status, CAST(NULL AS TIMESTAMPTZ) AS gameday_status_published_utc"
        )
        gameday_join = ""
    query = f"""
        WITH wr AS (
            SELECT CAST(season AS INTEGER) AS season, CAST(week AS INTEGER) AS week, game_type, {normalize_franchise_code_sql("team")} AS team,
                   gsis_id, position, depth_chart_position, status AS roster_status, status_description_abbr, jersey_number
            FROM read_parquet('{rosters}', union_by_name=true) WHERE CAST(season AS INTEGER) >= 2016
        ),
        inj AS (
            SELECT CAST(season AS INTEGER) AS season, CAST(week AS INTEGER) AS week, game_type, {normalize_franchise_code_sql("team")} AS team,
                   gsis_id, position, {_clean_injury_label_sql("report_primary_injury")} AS report_primary_injury,
                   {_clean_injury_label_sql("report_secondary_injury")} AS report_secondary_injury, report_status,
                   {_clean_injury_label_sql("practice_primary_injury")} AS practice_primary_injury,
                   {_clean_injury_label_sql("practice_secondary_injury")} AS practice_secondary_injury,
                   practice_status, {report_modified} AS injury_report_modified_utc
            FROM read_parquet('{injuries}', union_by_name=true) WHERE CAST(season AS INTEGER) >= 2016
        ),
        -- Unify upstream casing variants by frequency, preferring capitalized (docs/DATA_VERIFICATION.md 2.10).
        injury_label AS (
            SELECT lower(label) AS label_key, first(label ORDER BY regexp_matches(label, '^[A-Z]') DESC, uses DESC, label) AS spelling
            FROM (SELECT label, count(*) AS uses FROM (SELECT unnest([report_primary_injury, report_secondary_injury, practice_primary_injury, practice_secondary_injury]) AS label FROM inj) WHERE label IS NOT NULL GROUP BY label)
            GROUP BY lower(label)
        ){gameday_cte}
        SELECT coalesce(wr.season, inj.season) AS season, coalesce(wr.week, inj.week) AS week, coalesce(wr.game_type, inj.game_type) AS game_type,
               coalesce(wr.team, inj.team) AS team, coalesce(wr.gsis_id, inj.gsis_id) AS gsis_id, coalesce(wr.position, inj.position) AS roster_position,
               wr.depth_chart_position AS roster_depth_chart_position, wr.roster_status, wr.status_description_abbr, wr.jersey_number,
               coalesce(rp.spelling, inj.report_primary_injury) AS report_primary_injury, coalesce(rs.spelling, inj.report_secondary_injury) AS report_secondary_injury,
               inj.report_status, coalesce(pp.spelling, inj.practice_primary_injury) AS practice_primary_injury,
               coalesce(ps.spelling, inj.practice_secondary_injury) AS practice_secondary_injury, inj.practice_status, inj.injury_report_modified_utc{gameday_select}
        FROM wr FULL OUTER JOIN inj USING (season, week, team, gsis_id)
        LEFT JOIN injury_label rp ON rp.label_key = lower(inj.report_primary_injury)
        LEFT JOIN injury_label rs ON rs.label_key = lower(inj.report_secondary_injury)
        LEFT JOIN injury_label pp ON pp.label_key = lower(inj.practice_primary_injury)
        LEFT JOIN injury_label ps ON ps.label_key = lower(inj.practice_secondary_injury)
        {gameday_join}
        ORDER BY season, week, team, gsis_id
    """
    return write_cleaned_text_parquet(connection, query, staged_core_dir / "player_week_availability.parquet")


def _build_depth_chart_snapshot_table(
    connection: duckdb.DuckDBPyConnection, clean_dir: Path, staged_core_dir: Path
) -> int:
    dc_path, rosters = (
        sql_path(clean_dir / "depth_charts_snapshot" / "*.parquet"),
        sql_path(clean_dir / "weekly_rosters" / "*.parquet"),
    )
    player_path = sql_path(staged_core_dir / "player.parquet")
    query = f"""
        WITH wr_espn AS (
            SELECT NULLIF(CAST(espn_id AS VARCHAR), '') AS espn_id, min(NULLIF(gsis_id, '')) AS gsis_id,
                   arg_max(NULLIF(trim(full_name), ''), CAST(season AS INTEGER) * 100 + CAST(week AS INTEGER)) FILTER (WHERE NULLIF(trim(full_name), '') IS NOT NULL) AS full_name
            FROM read_parquet('{rosters}', union_by_name=true)
            WHERE NULLIF(CAST(espn_id AS VARCHAR), '') IS NOT NULL AND NULLIF(gsis_id, '') IS NOT NULL
            GROUP BY NULLIF(CAST(espn_id AS VARCHAR), '') HAVING count(DISTINCT NULLIF(gsis_id, '')) = 1
        )
        SELECT CAST(dc.dt AS TIMESTAMPTZ) AS snapshot_utc, {normalize_franchise_code_sql("dc.team")} AS team,
               coalesce(NULLIF(dc.gsis_id, ''), p.gsis_id, w.gsis_id) AS gsis_id, NULLIF(dc.espn_id, '') AS espn_id,
               coalesce({clean_text_sql("dc.player_name")}, p.full_name, w.full_name) AS full_name,
               dc.pos_grp_id, dc.pos_grp, dc.pos_id, dc.pos_name,
               CASE dc.pos_abb WHEN 'PK' THEN 'K' ELSE dc.pos_abb END AS depth_position, dc.pos_slot, dc.pos_rank
        FROM read_parquet('{dc_path}') dc
        LEFT JOIN read_parquet('{player_path}') p ON NULLIF(dc.espn_id, '') = NULLIF(p.espn_id, '')
        LEFT JOIN wr_espn w ON NULLIF(dc.espn_id, '') = w.espn_id
        ORDER BY snapshot_utc, team, dc.pos_id, dc.pos_rank
    """
    return write_cleaned_text_parquet(connection, query, staged_core_dir / "depth_chart_snapshot.parquet")


def _build_depth_chart_week_table(connection: duckdb.DuckDBPyConnection, clean_dir: Path, staged_core_dir: Path) -> int:
    """One row per player/slot of a team's weekly depth chart matched to the game of that week (docs/DATA_VERIFICATION.md 2.15)."""
    dc_path, game_path = (
        sql_path(clean_dir / "depth_charts_week" / "*.parquet"),
        sql_path(staged_core_dir / "game.parquet"),
    )
    query = f"""
        WITH team_game_week AS (
            SELECT game_id, season, week, game_type, home_team AS team FROM read_parquet('{game_path}')
            UNION ALL SELECT game_id, season, week, game_type, away_team FROM read_parquet('{game_path}')
        ),
        dc AS (
            SELECT *, {normalize_franchise_code_sql("club_code")} AS team, {depth_chart_slot_sql("depth_position", "position")} AS slot
            FROM read_parquet('{dc_path}', union_by_name=true)
        )
        SELECT DISTINCT dc.season, dc.week, dc.game_type, dc.team, tgw.game_id, dc.formation, dc.slot AS depth_position,
               CAST(dc.depth_team AS INTEGER) AS depth_rank, dc.gsis_id, dc.position, CAST(dc.jersey_number AS INTEGER) AS jersey_number,
               dc.full_name, dc.first_name, dc.last_name, dc.football_name, dc.elias_id
        FROM dc LEFT JOIN team_game_week tgw USING (season, week, game_type, team)
        ORDER BY season, week, game_type, team, formation, depth_position, depth_rank, gsis_id
    """
    return write_cleaned_text_parquet(connection, query, staged_core_dir / "depth_chart_week.parquet")


def _build_game_depth_chart_table(connection: duckdb.DuckDBPyConnection, clean_dir: Path, staged_core_dir: Path) -> int:
    """One depth chart per game/team: weekly chart (2016-2024) or last whole snapshot before kickoff (docs/DATA_VERIFICATION.md 2.15)."""
    del clean_dir
    game_path = sql_path(staged_core_dir / "game.parquet")
    snap_path = sql_path(staged_core_dir / "depth_chart_snapshot.parquet")
    week_path = sql_path(staged_core_dir / "depth_chart_week.parquet")
    query = f"""
        WITH team_games AS (
            SELECT game_id, season, week, game_type, kickoff_utc, home_team AS team FROM read_parquet('{game_path}') WHERE season >= {STRICT_MIN_SEASON}
            UNION ALL SELECT game_id, season, week, game_type, kickoff_utc, away_team FROM read_parquet('{game_path}') WHERE season >= {STRICT_MIN_SEASON}
        ),
        -- Skip truncated upstream snapshots (docs/DATA_VERIFICATION.md 2.15).
        whole_snapshot AS (
            SELECT team, snapshot_utc FROM read_parquet('{snap_path}') GROUP BY team, snapshot_utc
            HAVING count(DISTINCT depth_position) FILTER (WHERE depth_position IN ('QB', 'RB', 'WR', 'TE')) = 4
               AND bool_or(pos_grp = 'Special Teams') AND bool_or(pos_grp != 'Special Teams' AND pos_grp LIKE '%D%')
        ),
        snap_asof AS (
            SELECT tg.game_id, tg.season, tg.week, tg.game_type, tg.kickoff_utc, tg.team, max(dc.snapshot_utc) AS snapshot_utc
            FROM team_games tg JOIN whole_snapshot dc ON dc.team = tg.team AND dc.snapshot_utc < tg.kickoff_utc
            GROUP BY tg.game_id, tg.season, tg.week, tg.game_type, tg.kickoff_utc, tg.team
        ),
        snap_rows AS (
            SELECT a.game_id, a.season, a.week, a.game_type, a.team, 'snapshot' AS source_kind,
                   CASE WHEN dc.pos_grp = 'Special Teams' THEN 'Special Teams' WHEN dc.pos_grp LIKE '%D%' THEN 'Defense' ELSE 'Offense' END AS formation,
                   dc.depth_position, CAST(dc.pos_slot AS INTEGER) AS pos_slot,
                   CAST(row_number() OVER (PARTITION BY a.game_id, a.team, dc.pos_id, dc.pos_slot ORDER BY dc.pos_rank) AS INTEGER) AS depth_rank,
                   dc.gsis_id, dc.espn_id, coalesce(dc.gsis_id, 'espn:' || dc.espn_id) AS player_key, dc.full_name, a.snapshot_utc,
                   round(date_diff('second', a.snapshot_utc, a.kickoff_utc) / 3600.0, 2) AS lead_hours
            FROM snap_asof a JOIN read_parquet('{snap_path}') dc ON dc.team = a.team AND dc.snapshot_utc = a.snapshot_utc
        ),
        weekly_rows AS (
            SELECT dcw.game_id, dcw.season, dcw.week, dcw.game_type, dcw.team, 'weekly' AS source_kind,
                   dcw.formation, dcw.depth_position, CAST(0 AS INTEGER) AS pos_slot, dcw.depth_rank, dcw.gsis_id,
                   CAST(NULL AS VARCHAR) AS espn_id, dcw.gsis_id AS player_key, dcw.full_name,
                   CAST(NULL AS TIMESTAMPTZ) AS snapshot_utc, CAST(NULL AS DOUBLE) AS lead_hours
            FROM read_parquet('{week_path}') dcw
            WHERE dcw.game_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM snap_asof a WHERE a.game_id = dcw.game_id AND a.team = dcw.team)
        )
        SELECT * FROM weekly_rows UNION ALL SELECT * FROM snap_rows
        ORDER BY game_id, team, formation, depth_position, pos_slot, depth_rank, player_key
    """
    return write_cleaned_text_parquet(connection, query, staged_core_dir / "game_depth_chart.parquet")


@dataclass(frozen=True)
class TableSpec:
    """Table key, builder callable, and null-rate columns tracked in quality reports."""

    name: str
    key_columns: tuple[str, ...]
    build: Callable[[duckdb.DuckDBPyConnection, Path, Path], int]
    null_rate_columns: tuple[str, ...]
    partitioned: bool = False
    ignore_columns: tuple[str, ...] = ()

    def parquet_glob(self, layer_dir: Path) -> Path:
        return layer_dir / self.name / "*.parquet" if self.partitioned else layer_dir / f"{self.name}.parquet"

    def list_files(self, layer_dir: Path) -> list[Path]:
        if self.partitioned:
            return sorted((layer_dir / self.name).glob("*.parquet"))
        single_file = layer_dir / f"{self.name}.parquet"
        return [single_file] if single_file.exists() else []


CORE_TABLE_SPECS: tuple[TableSpec, ...] = tuple(
    TableSpec(name, split_names(keys), fn, split_names(nulls), partitioned=(name == "play"))
    for name, keys, fn, nulls in (
        (
            "game",
            "game_id",
            _build_game_table,
            "kickoff_utc spread_line total_line home_implied_total home_vig_free_win_probability temp wind surface home_qb_id",
        ),
        (
            "team_game",
            "game_id team",
            _build_team_game_table,
            "team_implied_total team_vig_free_win_probability points_allowed_excluding_offense surface wind",
        ),
        ("player", "gsis_id", _build_player_table, "pfr_id espn_id sleeper_id yahoo_id birth_date"),
        (
            "player_game",
            "game_id gsis_id",
            _build_player_game_table,
            "roster_position offense_snaps expected_total_fantasy_points ngs_rec_avg_separation pfr_pass_times_pressured",
        ),
        (
            "play",
            "game_id play_id",
            _build_play_tables,
            "order_sequence epa offense_rb_count was_pressure ftn_read_thrown",
        ),
        (
            "player_week_availability",
            "season week team gsis_id",
            _build_player_week_availability_table,
            "roster_status report_status practice_status injury_report_modified_utc",
        ),
        (
            "depth_chart_snapshot",
            "snapshot_utc team pos_id pos_rank",
            _build_depth_chart_snapshot_table,
            "gsis_id full_name snapshot_utc",
        ),
        (
            "depth_chart_week",
            "season week game_type team gsis_id formation depth_position depth_rank",
            _build_depth_chart_week_table,
            "game_id depth_position jersey_number",
        ),
        (
            "game_depth_chart",
            "game_id team formation depth_position pos_slot depth_rank player_key",
            _build_game_depth_chart_table,
            "gsis_id full_name snapshot_utc lead_hours",
        ),
    )
)
CORE_TABLE_NAMES = tuple(spec.name for spec in CORE_TABLE_SPECS)
CORE_TABLE_KEYS = {spec.name: spec.key_columns for spec in CORE_TABLE_SPECS}


def _hash_clean_inputs(lake: LakeStore) -> dict[str, str]:
    """Checksum of every clean file a core build reads, keyed by lake-relative POSIX path."""
    return {
        lake.relative_posix_path(p): compute_file_sha256(p)
        for ds in REQUIRED_CLEAN_DATASETS + OPTIONAL_CLEAN_DATASETS
        for p in sorted((lake.clean_dir / ds).glob("*.parquet"))
    }


def list_changed_clean_inputs(lake: LakeStore, core_state: CoreState) -> list[str]:
    """Clean files whose SHA-256 differs from `core_state.clean_inputs`."""
    return list_changed_files(_hash_clean_inputs(lake), core_state.clean_inputs)


def silver_nfl_was_built_by_this_code(core_state: CoreState) -> bool:
    """True when `core_state.code_sha256` matches current Silver NFL code and DraftKings rules."""
    return core_state.code_sha256 == hash_silver_nfl_code()


SILVER_NFL_LAYER_SPEC = layer.LayerSpec(
    layer_key="core",
    layer_name="silver/nfl",
    state_filename="core_state.json",
    report_filename="quality_report.json",
    build_command="silver build nfl",
    table_heading="silver/nfl table",
    table_keys=CORE_TABLE_KEYS,
    load_state_fn=lambda lake: lake.load_core_state(),
    save_state_fn=lambda lake, state: lake.save_core_state(state),
    load_report_fn=lambda lake: lake.load_quality_report(),
    save_report_fn=lambda lake, quality_report: lake.save_quality_report(quality_report),
    code_sha256_fn=hash_silver_nfl_code,
    input_specs=(
        layer.LayerInputSpec(
            name="clean",
            list_changed=list_changed_clean_inputs,
            snapshot_optional_dir=lambda lake: lake.clean_dir,
            error_name="clean layer",
        ),
    ),
    partitioned_tables={"play": "play"},
    require_state_if_files_exist=False,
    upstream_layer_name="bronze/nflverse/clean",
    upstream_file_kind="clean",
    code_mismatch_subject="silver/nfl code or DraftKings rules",
)


def build_tables(
    connection: duckdb.DuckDBPyConnection,
    specs: Sequence[TableSpec],
    input_dir: Path,
    staged_dir: Path,
    failed: type[BuildFailed],
) -> dict[str, int]:
    """Build each table of `specs` from `input_dir` into `staged_dir`, raising `failed` on DuckDB error."""
    row_counts: dict[str, int] = {}
    for index, spec in enumerate(specs, start=1):
        logger.info("building %s/%s (%d/%d)", staged_dir.name, spec.name, index, len(specs))
        started = time.monotonic()
        try:
            row_counts[spec.name] = spec.build(connection, input_dir, staged_dir)
        except duckdb.Error as error:
            raise failed(
                [f"{staged_dir.name}/{spec.name} could not be built: {str(error).partition(chr(10))[0]}"]
            ) from error
        logger.info(
            "staged %s/%s (%d rows, %.1fs)",
            staged_dir.name,
            spec.name,
            row_counts[spec.name],
            time.monotonic() - started,
        )
    return row_counts


def record_tables(
    lake: LakeStore, specs: Sequence[TableSpec], staged_dir: Path, published_dir: Path, row_counts: dict[str, int]
) -> dict[str, CoreTableRecord]:
    """Row counts and published file SHA-256 digests for each staged table."""
    return {
        spec.name: CoreTableRecord(
            rows=row_counts[spec.name],
            files={
                lake.relative_posix_path(published_dir / p.relative_to(staged_dir)): compute_file_sha256(p)
                for p in spec.list_files(staged_dir)
            },
        )
        for spec in specs
    }


def _aggregate_null_rates(null_rate_columns: tuple[str, ...], rows: Sequence[tuple]) -> dict[str, float]:
    total_rows = sum(int(row[1]) for row in rows)
    return (
        {col: round(sum(int(row[2 + i]) for row in rows) / total_rows, 6) for i, col in enumerate(null_rate_columns)}
        if total_rows > 0
        else {}
    )


def profile_tables(
    connection: duckdb.DuckDBPyConnection,
    specs: Sequence[TableSpec],
    layer_dir: Path,
    failed: type[BuildFailed],
    *,
    layer_label: str | None = None,
    schema_only: bool = False,
) -> dict[str, TableQualityRecord]:
    """Compute null rates (overall, 2016+, latest season) for each table in `specs`."""
    layer_name = layer_label or layer_dir.name
    profiles: dict[str, TableQualityRecord] = {}
    for spec in specs:
        table_sql = f"read_parquet('{sql_path(spec.parquet_glob(layer_dir))}', union_by_name=true)"
        try:
            columns = [row[0] for row in connection.sql(f"DESCRIBE SELECT * FROM {table_sql}").fetchall()]
            if missing := [c for c in spec.null_rate_columns if c not in columns]:
                raise failed([f"{layer_name}/{spec.name} is missing profiled column(s): {', '.join(missing)}"])
            if schema_only:
                continue
            if "season" not in columns:
                null_exprs = ", ".join(
                    f'avg(CASE WHEN "{c}" IS NULL THEN 1.0 ELSE 0.0 END)' for c in spec.null_rate_columns
                )
                metrics_row = connection.sql(f"SELECT {null_exprs} FROM {table_sql}").fetchall()[0]
                profiles[spec.name] = TableQualityRecord(
                    null_rates={
                        c: round(float(r), 6)
                        for c, r in zip(spec.null_rate_columns, metrics_row, strict=True)
                        if r is not None
                    }
                )
                continue
            null_exprs = "".join(f', sum(CASE WHEN "{c}" IS NULL THEN 1 ELSE 0 END)' for c in spec.null_rate_columns)
            season_rows = connection.sql(
                f"SELECT season, count(*) AS row_count{null_exprs} FROM {table_sql} GROUP BY season"
            ).fetchall()
        except duckdb.Error as error:
            logger.warning(
                "%s/%s is not in the quality report: %s", layer_name, spec.name, str(error).partition("\n")[0]
            )
            continue
        seasons = [int(row[0]) for row in season_rows if row[0] is not None]
        latest = max(seasons) if seasons else None
        profiles[spec.name] = TableQualityRecord(
            season_min=min(seasons) if seasons else None,
            season_max=latest,
            null_rates=_aggregate_null_rates(spec.null_rate_columns, season_rows),
            null_rates_since_2016=_aggregate_null_rates(
                spec.null_rate_columns, [r for r in season_rows if r[0] is not None and int(r[0]) >= STRICT_MIN_SEASON]
            ),
            latest_season=latest,
            null_rates_latest_season=_aggregate_null_rates(
                spec.null_rate_columns,
                [r for r in season_rows if latest is not None and r[0] is not None and int(r[0]) == latest],
            ),
        )
    return profiles


def compare_with_published(
    connection: duckdb.DuckDBPyConnection,
    specs: Sequence[TableSpec],
    published_dir: Path,
    staged_dir: Path,
    *,
    float_tolerance: float = SAME_FLOAT_TOLERANCE,
    layer_label: str | None = None,
) -> list[TableChange] | None:
    """Compare staged tables against published tables, or None when none are published."""
    if not published_dir.exists():
        return None
    layer_name, started = layer_label or published_dir.name, time.monotonic()
    logger.info("comparing %d %s table(s) against published", len(specs), layer_name)
    changes: list[TableChange] = []
    for spec in specs:
        try:
            changes.append(
                compare_table(
                    connection,
                    spec.name,
                    spec.key_columns,
                    spec.list_files(published_dir),
                    spec.list_files(staged_dir),
                    float_tolerance=float_tolerance,
                    ignore_columns=spec.ignore_columns,
                )
            )
        except duckdb.Error as error:
            changes.append(TableChange(spec.name, not_compared=str(error).partition("\n")[0]))
    logger.info("compared %d %s table(s) in %.1fs", len(specs), layer_name, time.monotonic() - started)
    return changes


def check_clean_readiness(
    lake: LakeStore, *, as_of_date: date | None = None, connection: duckdb.DuckDBPyConnection | None = None
) -> CheckReport:
    """Run clean-layer readiness checks; raise `CoreBuildFailed` on errors or `CoreBuildDeferred` on recent lag."""
    owns_conn = connection is None
    conn = open_utc_duckdb() if connection is None else connection
    try:
        clean_checks = build_clean_readiness_checks(lake.clean_dir, as_of_date=as_of_date)
        logger.info("running %d clean readiness check(s)", len(clean_checks))
        started = time.monotonic()
        clean_report = run_checks(conn, clean_checks)
        logger.info(
            "clean readiness checks finished in %.1fs (%d error(s), %d warning(s))",
            time.monotonic() - started,
            len(clean_report.errors),
            len(clean_report.warnings),
        )
    finally:
        if owns_conn:
            conn.close()
    lag_warnings = [o for o in clean_report.warnings if o.name == "clean_played_games_in_core_feeds_recent_lag"]
    for warning in clean_report.warnings:
        logger.warning("%s", format_check_outcome(warning))
    if not clean_report.passed:
        raise CoreBuildFailed([format_check_outcome(err) for err in clean_report.errors], clean_report)
    if lag_warnings:
        raise CoreBuildDeferred([format_check_outcome(o) for o in lag_warnings])
    return clean_report


def finalize_layer_build(
    connection: duckdb.DuckDBPyConnection,
    lake: LakeStore,
    *,
    spec: layer.LayerSpec,
    run_id: str,
    build_started: float,
    check_label: str,
    specs: Sequence[TableSpec],
    staged_dir: Path,
    row_counts: dict[str, int],
    checks: Sequence[DataCheck],
    failed: type[BuildFailed],
    dry_run: bool,
    build_state: Callable[[dict[str, CoreTableRecord]], object],
    prior_outcomes: Sequence[CheckOutcome] = (),
    float_tolerance: float = SAME_FLOAT_TOLERANCE,
    determinism_error_prefix: str | None = None,
) -> BuildSummary:
    """Run layer checks, compare and profile staged tables, and publish atomically unless `dry_run`."""
    published_dir = spec.output_dir(lake)
    try:
        logger.info("running %d %s check(s)", len(checks), check_label)
        checks_started = time.monotonic()
        report = run_checks(connection, checks)
        logger.info(
            "%s checks finished in %.1fs (%d error(s), %d warning(s))",
            check_label,
            time.monotonic() - checks_started,
            len(report.errors),
            len(report.warnings),
        )
        table_changes = (
            compare_with_published(
                connection,
                specs,
                published_dir,
                staged_dir,
                float_tolerance=float_tolerance,
                layer_label=spec.layer_name,
            )
            if report.passed
            else None
        )
        table_profiles = (
            profile_tables(connection, specs, staged_dir, failed, layer_label=spec.layer_name, schema_only=dry_run)
            if report.passed
            else None
        )
    finally:
        connection.close()

    combined_report = CheckReport(outcomes=[*prior_outcomes, *report.outcomes]) if prior_outcomes else report
    for warning in report.warnings:
        logger.warning("%s", format_check_outcome(warning))
    if not report.passed:
        raise failed([format_check_outcome(err) for err in report.errors], combined_report)
    changed_tables = [c for c in table_changes or [] if not c.unchanged]
    if determinism_error_prefix and changed_tables:
        raise failed(
            [
                f"{determinism_error_prefix}: "
                + "; ".join(" ".join(format_table_change(c).split()) for c in changed_tables)
            ]
        )
    if dry_run:
        logger.info("%s dry run finished in %.1fs", run_id, time.monotonic() - build_started)
        return BuildSummary(run_id, row_counts, combined_report, published=False, changes=table_changes)

    layer.publish_staged_layer(
        lake,
        spec,
        run_id=run_id,
        staged_dir=staged_dir,
        state=build_state(record_tables(lake, specs, staged_dir, published_dir, row_counts)),
        report=combined_report,
        table_profiles=table_profiles or {},
        table_changes=table_changes,
        error_type=failed,
        make_error=lambda msg: failed([msg]),
    )
    logger.info("%s published %s tables in %.1fs", run_id, spec.layer_name, time.monotonic() - build_started)
    return BuildSummary(run_id, row_counts, combined_report, published=True, changes=table_changes)


def build_silver_nfl_tables(lake: LakeStore, *, dry_run: bool = False, as_of_date: date | None = None) -> BuildSummary:
    """Build every Silver NFL table into staging, run checks, and publish atomically unless `dry_run`."""
    build_started, started_at = time.monotonic(), utc_now()
    run_id = f"{started_at:{_RUN_ID_STARTED_AT_FORMAT}}_{uuid.uuid4().hex[:4]}"
    checks_as_of = as_of_date or started_at.date()
    run_staging_dir = lake.staging_dir / run_id
    staged_core_dir = run_staging_dir / "silver_nfl"

    with lake.acquire_lock("silver_nfl"):
        if not dry_run:
            recover_interrupted_layer_publish(lake, "core")
        _require_clean_inputs(lake.clean_dir)
        shutil.rmtree(run_staging_dir, ignore_errors=True)
        try:
            clean_inputs, current_code_sha256 = _hash_clean_inputs(lake), hash_silver_nfl_code()
            try:
                published_core_state = lake.load_core_state()
            except ValueError:
                published_core_state = None
            table_specs = tuple(
                replace(
                    spec,
                    build=lambda conn, cdir, sdir: _build_play_tables(
                        conn,
                        cdir,
                        sdir,
                        lake=lake,
                        core_state=published_core_state,
                        clean_inputs=clean_inputs,
                        current_code_sha256=current_code_sha256,
                    ),
                )
                if spec.name == "play"
                else spec
                for spec in CORE_TABLE_SPECS
            )
            connection = open_utc_duckdb()
            try:
                clean_report = check_clean_readiness(lake, as_of_date=checks_as_of, connection=connection)
                row_counts = build_tables(connection, table_specs, lake.clean_dir, staged_core_dir, CoreBuildFailed)
                core_checks = build_core_validation_checks(
                    staged_core_dir,
                    lake.clean_dir,
                    lake.set_aside_dir,
                    table_keys=CORE_TABLE_KEYS,
                    connection=connection,
                    snap_counts_table="_nfl_snap_counts_resolved",
                )
            except BaseException:
                connection.close()
                raise
            return finalize_layer_build(
                connection,
                lake,
                spec=SILVER_NFL_LAYER_SPEC,
                run_id=run_id,
                build_started=build_started,
                check_label="core",
                specs=table_specs,
                staged_dir=staged_core_dir,
                row_counts=row_counts,
                checks=core_checks,
                failed=CoreBuildFailed,
                dry_run=dry_run,
                build_state=lambda tables: CoreState(
                    run_id=run_id,
                    built_at=format_utc_iso(utc_now()),
                    clean_inputs=clean_inputs,
                    tables=tables,
                    code_sha256=current_code_sha256,
                ),
                prior_outcomes=clean_report.outcomes,
            )
        finally:
            shutil.rmtree(run_staging_dir, ignore_errors=True)


def find_silver_nfl_damage(lake: LakeStore, *, after_recovery: bool = False) -> str | None:
    """Return a short reason when `data/silver/nfl/` does not match `core_state.json`, or None when intact."""
    return layer.find_layer_damage(lake, SILVER_NFL_LAYER_SPEC, after_recovery=after_recovery)


def silver_nfl_needs_rebuild(lake: LakeStore, *, after_recovery: bool = False) -> str | None:
    """Return a short reason why `data/silver/nfl/` needs rebuilding, or None when intact and current."""
    return layer.layer_needs_rebuild(lake, SILVER_NFL_LAYER_SPEC, after_recovery=after_recovery)


def verify_silver_nfl_tables(
    lake: LakeStore, *, deep: bool = False, snapshot: bool = False, include_clean_cross_checks: bool = True
) -> tuple[int, list[str]]:
    """Verify published `data/silver/nfl/` tables against `core_state.json`, clean inputs, and core checks."""
    run_clean_cross_checks = include_clean_cross_checks and not (snapshot and not lake.clean_dir.exists())

    def build_checks(connection: duckdb.DuckDBPyConnection, core_state: CoreState) -> list[DataCheck]:
        checks: list[DataCheck] = []
        if run_clean_cross_checks:
            build_started_at = datetime.strptime(core_state.run_id.rpartition("_")[0], _RUN_ID_STARTED_AT_FORMAT)
            checks.extend(build_clean_readiness_checks(lake.clean_dir, as_of_date=build_started_at.date()))
        checks.extend(
            build_core_validation_checks(
                lake.silver_nfl_dir,
                lake.clean_dir,
                lake.set_aside_dir,
                table_keys=CORE_TABLE_KEYS,
                connection=connection,
                include_clean_cross_checks=run_clean_cross_checks,
            )
        )
        return checks

    return layer.verify_layer_tables(
        lake,
        SILVER_NFL_LAYER_SPEC,
        deep=deep,
        snapshot=snapshot,
        skip_input_checks=not run_clean_cross_checks,
        build_checks=build_checks,
        format_check_errors=True,
    )
