"""Build the normalized Silver NFL tables into `data/silver/nfl/`, publishing only if every check passes.

Tables built from `data/bronze/nflverse/clean/`:
- `game.parquet`                      key: game_id
- `team_game.parquet`                 key: game_id, team
- `player.parquet`                    key: gsis_id
- `player_game.parquet`               key: game_id, gsis_id (every player with a stat line or a snap in the game)
- `play/play_<season>.parquet`        key: game_id, play_id (partitioned by season for low RAM and fast reads)
- `player_week_availability.parquet`  key: season, week, team, gsis_id (2016+)
- `depth_chart_snapshot.parquet`      key: snapshot_utc, team, pos_id, pos_rank (2025+)
- `depth_chart_week.parquet`          key: season, week, game_type, team, gsis_id, formation, depth_position, depth_rank
                                      (2016-2024)
- `game_depth_chart.parquet`          key: game_id, team, formation, depth_position, pos_slot, depth_rank, player_key
                                      (2016+)

Every table is built into `_staging/<run_id>/silver_nfl/` first. Only if every `error` check passes is that
folder swapped in for `silver/nfl/` as a whole and recorded in `manifest/core_state.json` and
`manifest/quality_report.json`, together with the checksum of every clean file the build read.
"""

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
    json_scalar,
    normalize_franchise_code_sql,
    open_utc_duckdb,
    resolve_execution_budget,
    resolve_max_threads,
    snap_counts_with_player_sql,
    sql_path,
    write_cleaned_text_parquet,
)
from nfl_lake.platform.store import (
    CheckResultRecord,
    CoreState,
    CoreTableRecord,
    FeaturesState,
    LakeStore,
    ProjectionsState,
    QualityReport,
    TableChangeRecord,
    TableQualityRecord,
    compute_file_sha256,
    format_utc_iso,
    hash_silver_nfl_code,
    list_changed_files,
    publish_layer,
    recover_interrupted_core_publish,
    recovery_restores_recorded_core,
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
_EXPECTED_POINTS_STAT_NAMES = (
    "pass_completions",
    "receptions",
    "pass_yards_gained",
    "rec_yards_gained",
    "rush_yards_gained",
    "pass_touchdown",
    "rec_touchdown",
    "rush_touchdown",
    "pass_two_point_conv",
    "rec_two_point_conv",
    "rush_two_point_conv",
    "pass_first_down",
    "rec_first_down",
    "rush_first_down",
    "pass_interception",
    "rec_interception",
    "pass_fantasy_points",
    "rec_fantasy_points",
    "rush_fantasy_points",
    "total_yards_gained",
    "total_touchdown",
    "total_first_down",
    "total_fantasy_points",
)
REQUIRED_CLEAN_DATASETS = (
    "schedules",
    "pbp",
    "stats_player_week",
    "stats_team_week",
    "players",
    "weekly_rosters",
    "snap_counts",
    "injuries",
    "depth_charts_snapshot",
    "depth_charts_week",
    "ngs_passing",
    "ngs_rushing",
    "ngs_receiving",
    "pfr_week_pass",
    "pfr_week_rush",
    "pfr_week_rec",
    "pfr_week_def",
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
# Upstream names these differently from file to file (Section 2.9 of docs/DATA_VERIFICATION.md).
_PLAYER_RENAMES = {"position": "career_position", "display_name": "full_name"}
# Upstream leaves these per-attempt/EPA columns NULL rather than 0 without an attempt (section 2.4 of docs/DATA_VERIFICATION.md).
_STAT_COLUMNS_EMPTY_WITHOUT_AN_ATTEMPT = frozenset(
    {
        "passing_epa",
        "passing_cpoe",
        "pacr",
        "rushing_epa",
        "receiving_epa",
        "racr",
        "fg_long",
        "fg_pct",
        "pat_pct",
        "pt_long",
    }
)
_NUMERIC_COLUMN_TYPES = frozenset({"INTEGER", "BIGINT", "DOUBLE"})
_FLOAT_COLUMN_TYPES = frozenset({"FLOAT", "DOUBLE"})
# Last season whose injuries.date_modified holds US Pacific clock time (section 2.7 of docs/DATA_VERIFICATION.md).
_LAST_SEASON_WITH_PACIFIC_REPORT_TIMES = 2020
# Sums pre-2023 group strings and 2023+ individual position lists alike (section 2.11 of docs/DATA_VERIFICATION.md).
_PERSONNEL_COUNTS = {
    "offense_rb_count": ("offense_personnel", "RB|FB"),
    "offense_te_count": ("offense_personnel", "TE"),
    "offense_wr_count": ("offense_personnel", "WR"),
    "defense_dl_count": ("defense_personnel", "DL|DE|DT|NT"),
    "defense_lb_count": ("defense_personnel", "LB|ILB|MLB|OLB"),
    "defense_db_count": ("defense_personnel", "DB|CB|FS|SS|S|SAF"),
}
# Open-air international stadiums where schedules sometimes copies the home team's roof (section 2.13 of docs/DATA_VERIFICATION.md).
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
# Abandoned games absent from schedules that still count toward rest days (section 2.13 of docs/DATA_VERIFICATION.md).
_ABANDONED_GAMES = ((2022, "2023-01-02", "BUF"), (2022, "2023-01-02", "CIN"))
# Excluded from personnel counts in all seasons; pre-2023 upstream omits special teams (section 2.11 of docs/DATA_VERIFICATION.md).
_SPECIAL_TEAMS_PLAY_TYPES = "'kickoff', 'punt', 'extra_point', 'field_goal'"
_PFR_SELECT_COLUMNS: tuple[tuple[str, str, bool], ...] = (
    ("pfr_pass_drops", "pp.passing_drops", True),
    ("pfr_pass_drop_pct", "pp.passing_drop_pct", False),
    ("pfr_pass_bad_throws", "pp.passing_bad_throws", True),
    ("pfr_pass_bad_throw_pct", "pp.passing_bad_throw_pct", False),
    ("pfr_pass_times_sacked", "pp.times_sacked", True),
    ("pfr_pass_times_blitzed", "pp.times_blitzed", True),
    ("pfr_pass_times_hurried", "pp.times_hurried", True),
    ("pfr_pass_times_hit", "pp.times_hit", True),
    ("pfr_pass_times_pressured", "pp.times_pressured", True),
    ("pfr_pass_times_pressured_pct", "pp.times_pressured_pct", False),
    ("pfr_rush_yards_before_contact", "pru.rushing_yards_before_contact", True),
    ("pfr_rush_yards_before_contact_avg", "pru.rushing_yards_before_contact_avg", False),
    ("pfr_rush_yards_after_contact", "pru.rushing_yards_after_contact", True),
    ("pfr_rush_yards_after_contact_avg", "pru.rushing_yards_after_contact_avg", False),
    ("pfr_rush_broken_tackles", "pru.rushing_broken_tackles", True),
    ("pfr_rec_broken_tackles", "pre.receiving_broken_tackles", True),
    ("pfr_rec_drops", "pre.receiving_drop", True),
    ("pfr_rec_drop_pct", "pre.receiving_drop_pct", False),
    ("pfr_rec_int", "pre.receiving_int", True),
    ("pfr_rec_target_passer_rating", "pre.receiving_rat", False),
    ("pfr_def_ints", "pd.def_ints", True),
    ("pfr_def_targets", "pd.def_targets", True),
    ("pfr_def_completions_allowed", "pd.def_completions_allowed", True),
    ("pfr_def_completion_pct", "pd.def_completion_pct", False),
    ("pfr_def_yards_allowed", "pd.def_yards_allowed", True),
    ("pfr_def_receiving_td_allowed", "pd.def_receiving_td_allowed", True),
    ("pfr_def_passer_rating_allowed", "pd.def_passer_rating_allowed", False),
    ("pfr_def_adot", "pd.def_adot", False),
    ("pfr_def_times_blitzed", "pd.def_times_blitzed", True),
    ("pfr_def_times_hurried", "pd.def_times_hurried", True),
    ("pfr_def_times_hitqb", "pd.def_times_hitqb", True),
    ("pfr_def_sacks", "pd.def_sacks", False),
    ("pfr_def_pressures", "pd.def_pressures", True),
    ("pfr_def_tackles_combined", "pd.def_tackles_combined", True),
    ("pfr_def_missed_tackles", "pd.def_missed_tackles", True),
    ("pfr_def_missed_tackle_pct", "pd.def_missed_tackle_pct", False),
)
_PLAY_FTN_COLUMNS: tuple[tuple[str, str, str], ...] = (
    ("ftn_starting_hash", "VARCHAR", "ftn.starting_hash"),
    ("ftn_qb_location", "VARCHAR", "ftn.qb_location"),
    ("ftn_n_offense_backfield", "INTEGER", "ftn.n_offense_backfield"),
    ("ftn_n_defense_box", "INTEGER", "ftn.n_defense_box"),
    ("ftn_is_no_huddle", "BOOLEAN", "ftn.is_no_huddle"),
    ("ftn_is_motion", "BOOLEAN", "ftn.is_motion"),
    ("ftn_is_play_action", "BOOLEAN", "ftn.is_play_action"),
    ("ftn_is_screen_pass", "BOOLEAN", "ftn.is_screen_pass"),
    ("ftn_is_rpo", "BOOLEAN", "ftn.is_rpo"),
    ("ftn_is_trick_play", "BOOLEAN", "ftn.is_trick_play"),
    ("ftn_is_qb_out_of_pocket", "BOOLEAN", "ftn.is_qb_out_of_pocket"),
    ("ftn_is_interception_worthy", "BOOLEAN", "ftn.is_interception_worthy"),
    ("ftn_is_throw_away", "BOOLEAN", "ftn.is_throw_away"),
    ("ftn_read_thrown", "VARCHAR", "CASE WHEN p.play_type = 'pass' THEN ftn.read_thrown END"),
    ("ftn_is_catchable_ball", "BOOLEAN", "ftn.is_catchable_ball"),
    ("ftn_is_contested_ball", "BOOLEAN", "ftn.is_contested_ball"),
    ("ftn_is_created_reception", "BOOLEAN", "ftn.is_created_reception"),
    ("ftn_is_drop", "BOOLEAN", "ftn.is_drop"),
    ("ftn_is_qb_sneak", "BOOLEAN", "ftn.is_qb_sneak"),
    ("ftn_n_blitzers", "INTEGER", "ftn.n_blitzers"),
    ("ftn_n_pass_rushers", "INTEGER", "ftn.n_pass_rushers"),
    ("ftn_is_qb_fault_sack", "BOOLEAN", "ftn.is_qb_fault_sack"),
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
    missing = [name for name in REQUIRED_CLEAN_DATASETS if not any((clean_dir / name).glob("*.parquet"))]
    if missing:
        raise CoreBuildFailed(
            [
                f"missing clean dataset(s) needed to build silver/nfl tables: {', '.join(missing)}; run bronze ingest first"
            ]
        )


def _build_game_table(connection: duckdb.DuckDBPyConnection, clean_dir: Path, staged_core_dir: Path) -> int:
    """One row per game from the schedule, with the venue and weather corrected where play-by-play knows better.

    The 2025 schedule puts neutral-site games at the home team's own stadium (the Sao Paulo game at SoFi Stadium);
    play-by-play names the real venue, and the stadium id, roof and surface of such a game are unknown. A
    neutral-site game at an open-air stadium abroad is outdoors whatever the schedule's roof says. Where the
    schedule has no temperature or wind for an outdoor game, play-by-play's weather text often has them.
    Section 2.13 of docs/DATA_VERIFICATION.md has the measurements. The quarterbacks of a played game are the ones
    who started it, read from play-by-play rather than the schedule's listing (section 2.18).
    """
    schedules = sql_path(clean_dir / "schedules" / "games.parquet")
    pbp = sql_path(clean_dir / "pbp" / "*.parquet")
    players = sql_path(clean_dir / "players" / "players.parquet")
    rosters = sql_path(clean_dir / "weekly_rosters" / "*.parquet")
    open_air_stadiums = ", ".join(f"'{stadium}'" for stadium in _OPEN_AIR_STADIUMS_ABROAD)
    abandoned_games = ", ".join(f"({season}, '{gameday}', '{team}')" for season, gameday, team in _ABANDONED_GAMES)
    team_stats = sql_path(clean_dir / "stats_team_week" / "*.parquet")
    home_prob = _american_odds_raw_prob_sql("home_moneyline")
    away_prob = _american_odds_raw_prob_sql("away_moneyline")
    query = f"""
        WITH play_venue AS (
            SELECT game_id, min(stadium) AS stadium, min(weather) AS weather
            FROM read_parquet('{pbp}')
            GROUP BY game_id
        ),
        usual_stadium AS (
            SELECT season, home_team, first(stadium_id ORDER BY home_games DESC, stadium_id) AS stadium_id
            FROM (
                SELECT season, home_team, stadium_id, count(*) AS home_games
                FROM read_parquet('{schedules}')
                WHERE location = 'Home'
                GROUP BY season, home_team, stadium_id
            )
            GROUP BY season, home_team
        ),
        -- Nearest played Home surface per (season, stadium_id) for missing/stale upstream listings (section 2.13 of docs/DATA_VERIFICATION.md).
        played_surface AS (
            SELECT game_id,
                   last_value(surface IGNORE NULLS) OVER (
                       stadium_season ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS earlier_surface,
                   first_value(surface IGNORE NULLS) OVER (
                       stadium_season ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING) AS later_surface
            FROM (
                SELECT game_id, season, stadium_id, gameday,
                       CASE WHEN home_score IS NOT NULL THEN {clean_text_sql("surface")} END AS surface
                FROM read_parquet('{schedules}')
                WHERE location = 'Home' AND NULLIF(stadium_id, '') IS NOT NULL
            )
            WINDOW stadium_season AS (PARTITION BY season, stadium_id ORDER BY gameday, game_id)
        ),
        team_dates AS (
            SELECT game_id, season, CAST(gameday AS DATE) AS gameday, {normalize_franchise_code_sql("home_team")} AS team,
                   home_rest AS listed_rest
            FROM read_parquet('{schedules}')
            UNION ALL
            SELECT game_id, season, CAST(gameday AS DATE) AS gameday, {normalize_franchise_code_sql("away_team")} AS team,
                   away_rest AS listed_rest
            FROM read_parquet('{schedules}')
            UNION ALL
            SELECT NULL, season, CAST(gameday AS DATE), team, NULL
            FROM (VALUES {abandoned_games}) AS abandoned(season, gameday, team)
        ),
        -- Recount rest days; schedules is wrong after Saturday and moved games (sections 2.13 and 2.18 of docs/DATA_VERIFICATION.md).
        team_rest AS (
            SELECT game_id, team,
                   CAST(coalesce(gameday - lag(gameday) OVER (PARTITION BY season, team ORDER BY gameday), listed_rest)
                        AS INTEGER) AS rest_days
            FROM team_dates
        ),
        qb_roster AS (
            SELECT DISTINCT CAST(season AS INTEGER) AS season, CAST(week AS INTEGER) AS week,
                   {normalize_franchise_code_sql("team")} AS team, NULLIF(gsis_id, '') AS gsis_id
            FROM read_parquet('{rosters}', union_by_name=true)
            WHERE position = 'QB' AND NULLIF(gsis_id, '') IS NOT NULL
        ),
        player_qb AS (
            SELECT gsis_id, display_name, position
            FROM read_parquet('{players}')
        ),
        team_play AS (
            SELECT game_id, season, week, {normalize_franchise_code_sql("posteam")} AS team, order_sequence, play_id,
                   coalesce(qb_dropback = 1, false) AS dropped_back,
                   CASE WHEN qb_dropback = 1 THEN coalesce(NULLIF(passer_player_id, ''), NULLIF(rusher_player_id, ''))
                        ELSE NULLIF(rusher_player_id, '') END AS player_id
            FROM read_parquet('{pbp}')
            WHERE NULLIF(posteam, '') IS NOT NULL
        ),
        qb_in_game AS (
            SELECT t.game_id, t.team, t.player_id AS qb_id,
                   count(*) FILTER (WHERE t.dropped_back) AS dropbacks,
                   min((t.order_sequence, t.play_id)) FILTER (WHERE t.dropped_back) AS first_dropback,
                   min((t.order_sequence, t.play_id)) AS first_play
            FROM team_play t
            JOIN read_parquet('{schedules}') s USING (game_id)
            LEFT JOIN qb_roster r
              ON r.season = t.season AND r.week = t.week AND r.team = t.team AND r.gsis_id = t.player_id
            LEFT JOIN player_qb pq ON pq.gsis_id = t.player_id
            WHERE r.gsis_id IS NOT NULL
               OR (t.season < 2016
                   AND (pq.position = 'QB' OR t.player_id IN (NULLIF(s.home_qb_id, ''), NULLIF(s.away_qb_id, ''))))
            GROUP BY ALL
            HAVING count(*) FILTER (WHERE t.dropped_back) > 0
        ),
        first_qbs AS (
            SELECT game_id, team,
                   arg_min(qb_id, first_dropback) AS first_to_drop_back,
                   arg_min(qb_id, first_play) AS first_to_drop_back_or_run
            FROM qb_in_game
            GROUP BY ALL
        ),
        starting_qb AS (
            SELECT f.game_id, f.team,
                   CASE WHEN ran_first.dropbacks > dropped_first.dropbacks THEN f.first_to_drop_back_or_run
                        ELSE f.first_to_drop_back END AS qb_id
            FROM first_qbs f
            JOIN qb_in_game dropped_first
              ON dropped_first.game_id = f.game_id AND dropped_first.team = f.team
             AND dropped_first.qb_id = f.first_to_drop_back
            JOIN qb_in_game ran_first
              ON ran_first.game_id = f.game_id AND ran_first.team = f.team
             AND ran_first.qb_id = f.first_to_drop_back_or_run
        ),
        listed AS (
            SELECT s.* EXCLUDE (stadium_id, stadium, roof, surface, home_rest, away_rest, home_qb_id, away_qb_id),
                   (s.location = 'Neutral' AND s.game_type != 'SB' AND s.stadium_id = usual.stadium_id)
                       AS at_home_stadium_on_paper,
                   s.stadium_id AS listed_stadium_id,
                   s.stadium AS listed_stadium,
                   s.roof AS listed_roof,
                   s.surface AS listed_surface,
                   ps.earlier_surface,
                   ps.later_surface,
                   hr.rest_days AS home_rest,
                   ar.rest_days AS away_rest,
                   CASE WHEN s.home_score IS NOT NULL AND hq.qb_id IS NOT NULL THEN hq.qb_id ELSE s.home_qb_id END
                       AS home_qb_id,
                   CASE WHEN s.home_score IS NOT NULL AND aq.qb_id IS NOT NULL THEN aq.qb_id ELSE s.away_qb_id END
                       AS away_qb_id,
                   play_venue.stadium AS play_stadium,
                   TRY_CAST(regexp_extract(play_venue.weather, '{TEMPERATURE_IN_WEATHER_TEXT}', 1) AS INTEGER) AS text_temp,
                   TRY_CAST(regexp_extract(play_venue.weather, '{WIND_IN_WEATHER_TEXT}', 1) AS INTEGER) AS text_wind
            FROM read_parquet('{schedules}') s
            LEFT JOIN usual_stadium usual USING (season, home_team)
            LEFT JOIN played_surface ps USING (game_id)
            LEFT JOIN play_venue USING (game_id)
            LEFT JOIN team_rest hr ON hr.game_id = s.game_id AND hr.team = {normalize_franchise_code_sql("s.home_team")}
            LEFT JOIN team_rest ar ON ar.game_id = s.game_id AND ar.team = {normalize_franchise_code_sql("s.away_team")}
            LEFT JOIN starting_qb hq ON hq.game_id = s.game_id AND hq.team = {normalize_franchise_code_sql("s.home_team")}
            LEFT JOIN starting_qb aq ON aq.game_id = s.game_id AND aq.team = {normalize_franchise_code_sql("s.away_team")}
        ),
        -- Upstream merges 2001-2002 Jacksonville home team stats into the visitor's row (section 2.13 of docs/DATA_VERIFICATION.md).
        box_scores AS (
            SELECT t.game_id,
                   count(*) = 2 AND bool_and(coalesce(
                       6 * (coalesce(t.passing_tds, 0) + coalesce(t.rushing_tds, 0) + coalesce(t.def_tds, 0)
                            + coalesce(t.special_teams_tds, 0) + coalesce(t.fumble_recovery_tds, 0))
                       + 3 * coalesce(t.fg_made, 0) + coalesce(t.pat_made, 0)
                       + 2 * (coalesce(t.rushing_2pt_conversions, 0) + coalesce(t.receiving_2pt_conversions, 0)
                              + coalesce(t.def_2pt_made, 0) + coalesce(t.def_safeties, 0))
                       = CASE {normalize_franchise_code_sql("t.team")}
                             WHEN {normalize_franchise_code_sql("s.home_team")} THEN s.home_score
                             WHEN {normalize_franchise_code_sql("s.away_team")} THEN s.away_score
                         END,
                       false)) AS add_up
            FROM read_parquet('{team_stats}') t
            JOIN read_parquet('{schedules}') s USING (game_id)
            GROUP BY t.game_id
        ),
        sched AS (
            SELECT listed.* EXCLUDE (temp, wind, home_qb_name, away_qb_name),
                   CASE WHEN at_home_stadium_on_paper THEN NULL ELSE listed_stadium_id END AS stadium_id,
                   CASE WHEN at_home_stadium_on_paper THEN coalesce(play_stadium, listed_stadium)
                        ELSE listed_stadium END AS stadium,
                   CASE WHEN location = 'Neutral'
                         AND (CASE WHEN at_home_stadium_on_paper THEN coalesce(play_stadium, listed_stadium)
                                   ELSE listed_stadium END)
                             IN ({open_air_stadiums}) THEN 'outdoors'
                        WHEN at_home_stadium_on_paper THEN NULL
                        ELSE listed_roof END AS roof,
                   CASE WHEN at_home_stadium_on_paper THEN NULL
                        WHEN location = 'Home' AND home_score IS NOT NULL
                        THEN coalesce({clean_text_sql("listed_surface")}, earlier_surface, later_surface)
                        WHEN location = 'Home' THEN coalesce(earlier_surface, {clean_text_sql("listed_surface")})
                        ELSE listed_surface END AS surface,
                   temp AS listed_temp,
                   CASE WHEN wind BETWEEN 0 AND 55 THEN wind END AS listed_wind,
                   coalesce(hp.display_name, listed.home_qb_name) AS home_qb_name,
                   coalesce(ap.display_name, listed.away_qb_name) AS away_qb_name
            FROM listed
            LEFT JOIN player_qb hp ON hp.gsis_id = NULLIF(listed.home_qb_id, '')
            LEFT JOIN player_qb ap ON ap.gsis_id = NULLIF(listed.away_qb_id, '')
        )
        SELECT
            game_id,
            season,
            game_type,
            week,
            CAST(sched.gameday AS DATE) AS gameday,
            weekday,
            gametime,
            CASE
                WHEN gametime IS NOT NULL AND gametime != ''
                THEN timezone('America/New_York', strptime(sched.gameday || ' ' || gametime, '%Y-%m-%d %H:%M'))
                ELSE NULL
            END AS kickoff_utc,
            {normalize_franchise_code_sql("home_team")} AS home_team,
            {normalize_franchise_code_sql("away_team")} AS away_team,
            home_score,
            away_score,
            result,
            total,
            overtime,
            CASE WHEN home_score IS NOT NULL THEN coalesce(box_scores.add_up, false) END AS box_scores_add_up,
            location,
            div_game,
            spread_line,
            total_line,
            CASE WHEN total_line IS NOT NULL AND spread_line IS NOT NULL
                 THEN (total_line + spread_line) / 2.0 END AS home_implied_total,
            CASE WHEN total_line IS NOT NULL AND spread_line IS NOT NULL
                 THEN (total_line - spread_line) / 2.0 END AS away_implied_total,
            home_moneyline,
            away_moneyline,
            CASE WHEN {home_prob} IS NOT NULL AND {away_prob} IS NOT NULL
                 THEN {home_prob} / ({home_prob} + {away_prob})
            END AS home_vig_free_win_probability,
            CASE WHEN {home_prob} IS NOT NULL AND {away_prob} IS NOT NULL
                 THEN {away_prob} / ({home_prob} + {away_prob})
            END AS away_vig_free_win_probability,
            home_spread_odds,
            away_spread_odds,
            over_odds,
            under_odds,
            home_rest,
            away_rest,
            roof,
            surface,
            coalesce(listed_temp, CASE WHEN roof IN ('outdoors', 'open') THEN text_temp END) AS temp,
            coalesce(listed_wind, CASE WHEN roof IN ('outdoors', 'open') AND text_wind BETWEEN 0 AND 55 THEN text_wind END) AS wind,
            home_qb_id,
            away_qb_id,
            home_qb_name,
            away_qb_name,
            home_coach,
            away_coach,
            referee,
            stadium_id,
            stadium,
            old_game_id,
            pfr,
            espn
        FROM sched
        LEFT JOIN box_scores USING (game_id)
        ORDER BY game_id
    """
    return write_cleaned_text_parquet(connection, query, staged_core_dir / "game.parquet")


def _build_team_game_table(connection: duckdb.DuckDBPyConnection, clean_dir: Path, staged_core_dir: Path) -> int:
    team_stats = sql_path(clean_dir / "stats_team_week" / "*.parquet")
    pbp = sql_path(clean_dir / "pbp" / "*.parquet")
    game_path = sql_path(staged_core_dir / "game.parquet")
    norm_team = normalize_franchise_code_sql("t.team")
    norm_opp = normalize_franchise_code_sql("t.opponent_team")
    norm_posteam = normalize_franchise_code_sql("posteam")
    norm_defteam = normalize_franchise_code_sql("defteam")
    norm_td_team = normalize_franchise_code_sql("td_team")
    query = f"""
        WITH scoring_play AS (
            SELECT game_id,
                   {norm_posteam} AS posteam,
                   {norm_defteam} AS defteam,
                   play_type, touchdown,
                   {norm_td_team} AS td_team,
                   safety,
                   -- Score delta identifies the scoring team (handles muffed punts recovered in the end zone; section 4.2 of docs/DATA_VERIFICATION.md).
                   coalesce(posteam_score_post > posteam_score, false) AS posteam_gained
            FROM read_parquet('{pbp}')
            WHERE touchdown = 1 OR safety = 1
        ),
        fumble_recovery_td AS (
            SELECT game_id, team,
                   CAST(count(*) FILTER (WHERE by_offense) AS INTEGER) AS offensive_fumble_recovery_tds,
                   CAST(count(*) FILTER (WHERE NOT by_offense) AS INTEGER) AS defensive_fumble_recovery_tds
            FROM ({fumble_recovery_touchdowns_sql(clean_dir)})
            GROUP BY game_id, team
        ),
        -- Excluded per catalog/draftkings.yml and section 4.2 of docs/DATA_VERIFICATION.md.
        opponent_points_not_allowed_by_defense AS (
            SELECT game_id, team,
                   CAST(sum(defensive_td_points) AS INTEGER) AS opponent_defensive_td_points,
                   CAST(sum(safety_points) AS INTEGER) AS opponent_safety_points
            FROM (
                SELECT game_id, posteam AS team, 6 AS defensive_td_points, 0 AS safety_points
                FROM scoring_play
                WHERE touchdown = 1 AND td_team = defteam AND play_type IN ('pass', 'run')
                UNION ALL
                SELECT game_id, CASE WHEN posteam_gained THEN defteam ELSE posteam END, 0, 2
                FROM scoring_play
                WHERE safety = 1
            )
            WHERE team IS NOT NULL
            GROUP BY game_id, team
        )
        SELECT
            t.game_id,
            {norm_team} AS team,
            {norm_opp} AS opponent,
            t.season,
            t.week,
            g.game_type,
            t.season_type,
            g.kickoff_utc,
            ({norm_team} = g.home_team) AS is_designated_home,
            g.location,
            CASE WHEN {norm_team} = g.home_team THEN g.home_score ELSE g.away_score END AS points_scored,
            CASE WHEN {norm_team} = g.home_team THEN g.away_score ELSE g.home_score END AS points_allowed,
            CASE WHEN {norm_team} = g.home_team THEN g.spread_line ELSE -g.spread_line END AS favored_by,
            g.total_line,
            CASE WHEN {norm_team} = g.home_team THEN g.home_implied_total ELSE g.away_implied_total END AS team_implied_total,
            CASE WHEN {norm_team} = g.home_team THEN g.away_implied_total ELSE g.home_implied_total END AS opponent_implied_total,
            CASE WHEN {norm_team} = g.home_team THEN g.home_moneyline ELSE g.away_moneyline END AS team_moneyline,
            CASE WHEN {norm_team} = g.home_team THEN g.home_vig_free_win_probability ELSE g.away_vig_free_win_probability END AS team_vig_free_win_probability,
            CASE WHEN {norm_team} = g.home_team THEN g.home_rest ELSE g.away_rest END AS team_rest,
            CASE WHEN {norm_team} = g.home_team THEN g.away_rest ELSE g.home_rest END AS opponent_rest,
            g.div_game,
            g.roof,
            g.surface,
            g.temp,
            g.wind,
            coalesce(fr.offensive_fumble_recovery_tds, 0) AS offensive_fumble_recovery_tds,
            coalesce(fr.defensive_fumble_recovery_tds, 0) AS defensive_fumble_recovery_tds,
            coalesce(ond.opponent_defensive_td_points, 0) AS opponent_defensive_td_points,
            coalesce(ond.opponent_safety_points, 0) AS opponent_safety_points,
            CAST(CASE WHEN {norm_team} = g.home_team THEN g.away_score ELSE g.home_score END
                 - coalesce(ond.opponent_defensive_td_points, 0) - coalesce(ond.opponent_safety_points, 0)
                 AS INTEGER) AS points_allowed_excluding_offense,
            opp.sacks_suffered AS team_def_sacks,
            t.* EXCLUDE (game_id, team, opponent_team, season, week, season_type)
        FROM read_parquet('{team_stats}') t
        JOIN read_parquet('{game_path}') g USING (game_id)
        LEFT JOIN fumble_recovery_td fr ON fr.game_id = t.game_id AND fr.team = {norm_team}
        LEFT JOIN read_parquet('{team_stats}') opp
          ON opp.game_id = t.game_id AND {normalize_franchise_code_sql("opp.team")} = {norm_opp}
        LEFT JOIN opponent_points_not_allowed_by_defense ond ON ond.game_id = t.game_id AND ond.team = {norm_team}
        ORDER BY t.game_id, team
    """
    return write_cleaned_text_parquet(connection, query, staged_core_dir / "team_game.parquet")


def _build_player_table(connection: duckdb.DuckDBPyConnection, clean_dir: Path, staged_core_dir: Path) -> int:
    players = sql_path(clean_dir / "players" / "players.parquet")
    rosters = sql_path(clean_dir / "weekly_rosters" / "*.parquet")
    query = f"""
        WITH roster_ids AS (
            SELECT
                gsis_id,
                arg_max(NULLIF(CAST(sleeper_id AS VARCHAR), ''), CAST(season AS INTEGER) * 100 + CAST(week AS INTEGER))
                    FILTER (WHERE NULLIF(CAST(sleeper_id AS VARCHAR), '') IS NOT NULL) AS sleeper_id,
                arg_max(NULLIF(CAST(yahoo_id AS VARCHAR), ''), CAST(season AS INTEGER) * 100 + CAST(week AS INTEGER))
                    FILTER (WHERE NULLIF(CAST(yahoo_id AS VARCHAR), '') IS NOT NULL) AS yahoo_id
            FROM read_parquet('{rosters}', union_by_name=true)
            GROUP BY gsis_id
        )
        SELECT
            p.* EXCLUDE (latest_team, draft_team) REPLACE (TRY_CAST(p.birth_date AS DATE) AS birth_date)
                RENAME ({", ".join(f"{old} AS {new}" for old, new in _PLAYER_RENAMES.items())}),
            {normalize_franchise_code_sql("p.latest_team")} AS latest_team,
            {normalize_franchise_code_sql("p.draft_team")} AS draft_team,
            r.sleeper_id,
            r.yahoo_id
        FROM read_parquet('{players}') p
        LEFT JOIN roster_ids r USING (gsis_id)
        ORDER BY p.gsis_id
    """
    return write_cleaned_text_parquet(connection, query, staged_core_dir / "player.parquet")


def _player_game_stat_selects(connection: duckdb.DuckDBPyConnection, player_stats: str) -> str:
    """The select list that carries every stats_player_week column into player_game.

    A player who played without recording a stat has no stat line upstream. That row is filled the way upstream
    fills a stat line with nothing in it, and takes the player's name and position from `player`.

    Upstream writes NaN or infinity in a share whose divisor is zero. Either one spoils every sum and average it
    is part of, so both become empty.
    """
    selects: list[str] = []
    for column_name, column_type, *_ in connection.sql(
        f"DESCRIBE SELECT * FROM read_parquet('{player_stats}')"
    ).fetchall():
        if column_name in _STAT_KEY_COLUMNS:
            continue
        stat_value = f's."{column_name}"'
        if column_type in _FLOAT_COLUMN_TYPES:
            stat_value = f"CASE WHEN isfinite({stat_value}) THEN {stat_value} END"
        if column_name in _STAT_PLAYER_FALLBACK_COLUMNS:
            expression = f"coalesce({stat_value}, p.{_STAT_PLAYER_FALLBACK_COLUMNS[column_name]})"
        elif column_type in _NUMERIC_COLUMN_TYPES and column_name not in _STAT_COLUMNS_EMPTY_WITHOUT_AN_ATTEMPT:
            expression = f"CASE WHEN s.player_id IS NULL THEN 0 ELSE {stat_value} END"
        else:
            expression = stat_value
        output_name = _STAT_COLUMN_RENAMES.get(column_name, column_name)
        selects.append(f'{expression} AS "{output_name}"')
    return ",\n            ".join(selects)


def _build_player_game_table(connection: duckdb.DuckDBPyConnection, clean_dir: Path, staged_core_dir: Path) -> int:
    """One row per player per game in which the player has a stat line or played a snap.

    stats_player_week only lists players who recorded a stat, so a receiver who played 60 snaps and was never
    thrown to is missing from it. snap_counts (2013 on) has that game, and a table without it would overstate
    every per-game average built from it.

    snap_counts names players by PFR id, and `snap_counts_with_player_sql` says which player each id is.

    `career_position` comes from upstream player stats, which label every season with the player's position today.
    `roster_position` is the position on that week's roster of his team (2016 on), the one known at the time.
    `snap_count_position` is the position snap_counts lists him at in that game (2013 on).

    snap_counts lists every player of a few games under the other team. The stat lines of the same game show
    which games, and those are turned back, so a player who is only in snap_counts gets the right team.

    The `expected_` columns are ffverse's expected fantasy points (PPR scoring) and their parts, from 2016; they
    are empty for a game it has not published yet. `total_fantasy_points_over_expected` is ffverse's own count of
    the player's points minus its expected points, so both sides are scored alike (section 2.14 of
    docs/DATA_VERIFICATION.md).
    """
    player_stats = sql_path(clean_dir / "stats_player_week" / "*.parquet")
    game_path = sql_path(staged_core_dir / "game.parquet")
    player_path = sql_path(staged_core_dir / "player.parquet")
    rosters = sql_path(clean_dir / "weekly_rosters" / "*.parquet")
    ngs_pass = sql_path(clean_dir / "ngs_passing" / "ngs_passing.parquet")
    ngs_rush = sql_path(clean_dir / "ngs_rushing" / "ngs_rushing.parquet")
    ngs_rec = sql_path(clean_dir / "ngs_receiving" / "ngs_receiving.parquet")
    pfr_pass = sql_path(clean_dir / "pfr_week_pass" / "*.parquet")
    pfr_rush = sql_path(clean_dir / "pfr_week_rush" / "*.parquet")
    pfr_rec = sql_path(clean_dir / "pfr_week_rec" / "*.parquet")
    pfr_def = sql_path(clean_dir / "pfr_week_def" / "*.parquet")
    game_id = "coalesce(s.game_id, snap.game_id)"
    player_id = "coalesce(s.player_id, snap.player_id)"
    season = "coalesce(s.season, g.season)"
    week = "coalesce(s.week, g.week)"
    team = f"coalesce({normalize_franchise_code_sql('s.team')}, snap.team)"
    opponent = f"coalesce({normalize_franchise_code_sql('s.opponent_team')}, snap.opponent)"
    # Prefer snap_counts's PFR id over players.pfr_id for PFR advanced-stats joins (section 2.8 of docs/DATA_VERIFICATION.md).
    pfr_id = "coalesce(snap.pfr_id, NULLIF(p.pfr_id, ''))"
    pfr_selects = ",\n            ".join(
        f"CAST({src} AS INTEGER) AS {out}" if is_int else f"{src} AS {out}" for out, src, is_int in _PFR_SELECT_COLUMNS
    )
    expected_points_dir = clean_dir / "expected_fantasy_points_week"
    expected_points_columns = {f"expected_{column}": f"ep.{column}_exp" for column in _EXPECTED_POINTS_STAT_NAMES} | {
        "total_fantasy_points_over_expected": "ep.total_fantasy_points - ep.total_fantasy_points_exp"
    }
    if any(expected_points_dir.glob("*.parquet")):
        expected_points = sql_path(expected_points_dir / "*.parquet")
        expected_points_selects = ",\n            ".join(
            f"{expression} AS {name}" for name, expression in expected_points_columns.items()
        )
        expected_points_join = (
            f"LEFT JOIN read_parquet('{expected_points}', union_by_name=true) ep "
            f"ON ep.game_id = g.game_id AND ep.player_id = {player_id}"
        )
    else:
        expected_points_selects = ",\n            ".join(
            f"CAST(NULL AS DOUBLE) AS {name}" for name in expected_points_columns
        )
        expected_points_join = ""
    connection.execute(
        f"CREATE OR REPLACE TEMP TABLE _nfl_snap_counts_resolved AS ({snap_counts_with_player_sql(clean_dir, staged_core_dir)})"
    )
    query = f"""
        WITH listed_snap AS (
            SELECT * EXCLUDE (season, week)
            FROM _nfl_snap_counts_resolved
            WHERE player_id IS NOT NULL
        ),
        reversed_game AS (
            SELECT game_id
            FROM listed_snap
            JOIN read_parquet('{player_stats}') s USING (game_id, player_id)
            GROUP BY game_id
            HAVING count(*) FILTER (WHERE {normalize_franchise_code_sql("s.team")} = listed_snap.opponent)
                 > count(*) FILTER (WHERE {normalize_franchise_code_sql("s.team")} = listed_snap.team)
        ),
        snap AS (
            SELECT listed_snap.* EXCLUDE (team, opponent),
                   CASE WHEN reversed_game.game_id IS NULL THEN team ELSE opponent END AS team,
                   CASE WHEN reversed_game.game_id IS NULL THEN opponent ELSE team END AS opponent
            FROM listed_snap
            LEFT JOIN reversed_game USING (game_id)
        ),
        -- Scale the four 0-100 NGS percentages to 0-1; CPOE stays in percentage points (section 2.12 of docs/DATA_VERIFICATION.md).
        ngs_p AS (
            SELECT season, {NGS_WEEK_AS_SCHEDULE_WEEK} AS week, player_gsis_id AS player_id,
                   attempts AS ngs_pass_attempts,
                   avg_time_to_throw AS ngs_pass_avg_time_to_throw,
                   avg_completed_air_yards AS ngs_pass_avg_completed_air_yards,
                   avg_intended_air_yards AS ngs_pass_avg_intended_air_yards,
                   avg_air_yards_differential AS ngs_pass_avg_air_yards_differential,
                   aggressiveness / 100 AS ngs_pass_aggressiveness,
                   max_completed_air_distance AS ngs_pass_max_completed_air_distance,
                   avg_air_yards_to_sticks AS ngs_pass_avg_air_yards_to_sticks,
                   expected_completion_percentage / 100 AS ngs_pass_expected_completion_pct,
                   completion_percentage_above_expectation AS ngs_pass_cpoe,
                   avg_air_distance AS ngs_pass_avg_air_distance,
                   max_air_distance AS ngs_pass_max_air_distance
            FROM read_parquet('{ngs_pass}') WHERE week > 0
        ),
        ngs_ru AS (
            SELECT season, {NGS_WEEK_AS_SCHEDULE_WEEK} AS week, player_gsis_id AS player_id,
                   efficiency AS ngs_rush_efficiency,
                   percent_attempts_gte_eight_defenders / 100 AS ngs_rush_pct_8_box,
                   avg_time_to_los AS ngs_rush_avg_time_to_los,
                   expected_rush_yards AS ngs_rush_expected_yards,
                   rush_yards_over_expected AS ngs_rush_ryoe,
                   rush_yards_over_expected_per_att AS ngs_rush_ryoe_per_att,
                   rush_pct_over_expected AS ngs_rush_pct_over_expected
            FROM read_parquet('{ngs_rush}') WHERE week > 0
        ),
        ngs_re AS (
            SELECT season, {NGS_WEEK_AS_SCHEDULE_WEEK} AS week, player_gsis_id AS player_id,
                   avg_cushion AS ngs_rec_avg_cushion,
                   avg_separation AS ngs_rec_avg_separation,
                   avg_intended_air_yards AS ngs_rec_avg_intended_air_yards,
                   percent_share_of_intended_air_yards / 100 AS ngs_rec_intended_air_yards_share,
                   avg_yac AS ngs_rec_avg_yac,
                   avg_expected_yac AS ngs_rec_avg_expected_yac,
                   avg_yac_above_expectation AS ngs_rec_avg_yac_above_expectation
            FROM read_parquet('{ngs_rec}') WHERE week > 0
        ),
        roster_week AS (
            SELECT CAST(season AS INTEGER) AS season, CAST(week AS INTEGER) AS week,
                   {normalize_franchise_code_sql("team")} AS team, NULLIF(gsis_id, '') AS player_id,
                   min(NULLIF(position, '')) AS roster_position
            FROM read_parquet('{rosters}', union_by_name=true)
            WHERE NULLIF(gsis_id, '') IS NOT NULL
            GROUP BY ALL
        ),
        play_fumble_tds AS (
            SELECT game_id, gsis_id AS player_id, team,
                   CAST(count(*) FILTER (WHERE by_offense) AS INTEGER) AS offensive_fumble_recovery_tds,
                   CAST(count(*) FILTER (WHERE NOT by_offense) AS INTEGER) AS defensive_fumble_recovery_tds
            FROM ({fumble_recovery_touchdowns_sql(clean_dir)})
            GROUP BY game_id, gsis_id, team
        )
        SELECT
            {game_id} AS game_id,
            {player_id} AS gsis_id,
            {season} AS season,
            {week} AS week,
            g.game_type,
            coalesce(s.season_type, CASE WHEN g.game_type = 'REG' THEN 'REG' ELSE 'POST' END) AS season_type,
            g.kickoff_utc,
            {team} AS team,
            {opponent} AS opponent,
            ({team} = g.home_team) AS is_designated_home,
            g.location,
            (s.player_id IS NOT NULL) AS has_stat_line,
            rw.roster_position,
            snap.position AS snap_count_position,
            {_player_game_stat_selects(connection, player_stats)},
            CAST(snap.offense_snaps AS INTEGER) AS offense_snaps,
            CASE WHEN snap.offense_pct > 1.0 THEN 1.0 ELSE snap.offense_pct END AS offense_pct,
            CAST(snap.defense_snaps AS INTEGER) AS defense_snaps,
            CASE WHEN snap.defense_pct > 1.0 THEN 1.0 ELSE snap.defense_pct END AS defense_pct,
            CAST(snap.st_snaps AS INTEGER) AS st_snaps,
            CASE WHEN snap.st_pct > 1.0 THEN 1.0 ELSE snap.st_pct END AS st_pct,
            ngs_p.* EXCLUDE (season, week, player_id),
            ngs_ru.* EXCLUDE (season, week, player_id),
            ngs_re.* EXCLUDE (season, week, player_id),
            {pfr_selects},
            coalesce(pft.offensive_fumble_recovery_tds, 0) AS offensive_fumble_recovery_tds,
            coalesce(pft.defensive_fumble_recovery_tds, 0) AS defensive_fumble_recovery_tds,
            {expected_points_selects}
        FROM read_parquet('{player_stats}') s
        FULL OUTER JOIN snap ON s.game_id = snap.game_id AND s.player_id = snap.player_id
        JOIN read_parquet('{game_path}') g ON g.game_id = {game_id}
        LEFT JOIN read_parquet('{player_path}') p ON p.gsis_id = {player_id}
        LEFT JOIN roster_week rw ON rw.season = {season} AND rw.week = {week} AND rw.team = {team} AND rw.player_id = {player_id}
        LEFT JOIN play_fumble_tds pft ON pft.game_id = g.game_id AND pft.player_id = {player_id} AND pft.team = {team}
        LEFT JOIN ngs_p ON ngs_p.season = {season} AND ngs_p.week = {week} AND ngs_p.player_id = {player_id}
        LEFT JOIN ngs_ru ON ngs_ru.season = {season} AND ngs_ru.week = {week} AND ngs_ru.player_id = {player_id}
        LEFT JOIN ngs_re ON ngs_re.season = {season} AND ngs_re.week = {week} AND ngs_re.player_id = {player_id}
        LEFT JOIN read_parquet('{pfr_pass}') pp
            ON pp.game_id = g.game_id AND {pfr_id} = NULLIF(pp.pfr_player_id, '')
        LEFT JOIN read_parquet('{pfr_rush}') pru
            ON pru.game_id = g.game_id AND {pfr_id} = NULLIF(pru.pfr_player_id, '')
        LEFT JOIN read_parquet('{pfr_rec}') pre
            ON pre.game_id = g.game_id AND {pfr_id} = NULLIF(pre.pfr_player_id, '')
        LEFT JOIN read_parquet('{pfr_def}') pd
            ON pd.game_id = g.game_id AND {pfr_id} = NULLIF(pd.pfr_player_id, '')
        {expected_points_join}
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
            count_column,
            "INTEGER",
            f"""CASE WHEN p.play_type IN ({_SPECIAL_TEAMS_PLAY_TYPES}) THEN NULL
                     WHEN NULLIF(trim(part.{personnel_column}), '') IS NOT NULL THEN CAST(coalesce(list_sum(list_transform(
                         regexp_extract_all(part.{personnel_column}, '(\\d+) (?:{position_words})(?:,|$)', 1),
                         lambda players: CAST(players AS INTEGER))), 0) AS INTEGER)
                END""",
        )
        for count_column, (personnel_column, position_words) in _PERSONNEL_COUNTS.items()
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
    return ",\n                ".join(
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
        if math.isnan(value):
            return "F:nan"
        return f"F:{value!r}"
    text = str(value)
    return f"S:{len(text)}:{text}"


def _game_venue_weather_digests(
    connection: duckdb.DuckDBPyConnection, game_parquet_path: Path
) -> tuple[tuple[tuple[str, str], ...], dict[int, str]]:
    col_list = ", ".join(_PLAY_GAME_COLUMNS)
    col_types = tuple(
        (str(row[0]), str(row[1]))
        for row in connection.sql(
            f"DESCRIBE SELECT {col_list} FROM read_parquet('{sql_path(game_parquet_path)}')"
        ).fetchall()
    )
    rows = connection.sql(
        f"SELECT season, game_id, {col_list} FROM read_parquet('{sql_path(game_parquet_path)}') ORDER BY season, game_id"
    ).fetchall()
    season_digests: dict[int, str] = {}
    current_season: int | None = None
    digest = None
    for row in rows:
        if row[0] is None:
            continue
        season = int(row[0])
        if season != current_season:
            if current_season is not None and digest is not None:
                season_digests[current_season] = digest.hexdigest()
            current_season = season
            digest = hashlib.sha256()
        if digest is not None:
            digest.update(("|".join(_encode_digest_value(val) for val in row[1:]) + "\n").encode())
    if current_season is not None and digest is not None:
        season_digests[current_season] = digest.hexdigest()
    return col_types, season_digests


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
    published_core_dir = lake.silver_nfl_dir
    published_game_path = published_core_dir / "game.parquet"
    staged_game_path = staged_core_dir / "game.parquet"
    game_record = core_state.tables.get("game")
    play_record = core_state.tables.get("play")
    if (
        game_record is None
        or play_record is None
        or not published_game_path.is_file()
        or not staged_game_path.is_file()
    ):
        return {}
    published_game_rel = lake.relative_posix_path(published_game_path)
    expected_game_sha256 = game_record.files.get(published_game_rel)
    if expected_game_sha256 is None:
        return {}
    try:
        if compute_file_sha256(published_game_path) != expected_game_sha256:
            return {}
        published_types, published_digests = _game_venue_weather_digests(connection, published_game_path)
        staged_types, staged_digests = _game_venue_weather_digests(connection, staged_game_path)
    except OSError, duckdb.Error:
        return {}
    if published_types != staged_types:
        return {}

    candidates: list[tuple[int, Path, str]] = []
    for season, pbp_path in season_inputs:
        pbp_rel = lake.relative_posix_path(pbp_path)
        part_rel = lake.relative_posix_path(clean_dir / "pbp_participation" / f"pbp_participation_{season}.parquet")
        ftn_rel = lake.relative_posix_path(clean_dir / "ftn_charting" / f"ftn_charting_{season}.parquet")
        if (
            pbp_rel not in core_state.clean_inputs
            or clean_inputs.get(pbp_rel) != core_state.clean_inputs.get(pbp_rel)
            or clean_inputs.get(part_rel) != core_state.clean_inputs.get(part_rel)
            or clean_inputs.get(ftn_rel) != core_state.clean_inputs.get(ftn_rel)
            or published_digests.get(season) != staged_digests.get(season)
        ):
            continue
        published_play_path = published_core_dir / "play" / f"play_{season}.parquet"
        play_rel = lake.relative_posix_path(published_play_path)
        expected_play_sha256 = play_record.files.get(play_rel)
        if expected_play_sha256 is None or not published_play_path.is_file():
            continue
        candidates.append((season, published_play_path, expected_play_sha256))

    if not candidates:
        return {}

    def _matches_recorded_sha(item: tuple[int, Path, str]) -> tuple[int, Path] | None:
        season, path, expected = item
        try:
            if compute_file_sha256(path) == expected:
                return season, path
        except OSError:
            return None
        return None

    workers = resolve_max_threads(len(candidates), default_cap=min(os.cpu_count() or 4, 8))
    if workers <= 1 or len(candidates) <= 1:
        verified = [_matches_recorded_sha(item) for item in candidates]
    else:
        with ThreadPoolExecutor(max_workers=workers) as executor:
            verified = list(executor.map(_matches_recorded_sha, candidates))
    return {pair[0]: pair[1] for pair in verified if pair is not None}


def _play_season_query(clean_dir: Path, game_path: str, season: int, pbp_path: Path) -> str:
    part_path = clean_dir / "pbp_participation" / f"pbp_participation_{season}.parquet"
    ftn_path = clean_dir / "ftn_charting" / f"ftn_charting_{season}.parquet"
    has_part = part_path.exists()
    has_ftn = ftn_path.exists()
    part_select = _optional_play_columns_sql(_PLAY_PART_COLUMNS, has_part)
    ftn_select = _optional_play_columns_sql(_PLAY_FTN_COLUMNS, has_ftn)
    part_join = (
        f"LEFT JOIN read_parquet('{sql_path(part_path)}') part "
        "ON p.game_id = part.nflverse_game_id AND p.play_id = CAST(part.play_id AS DOUBLE)"
        if has_part
        else ""
    )
    ftn_join = (
        f"LEFT JOIN read_parquet('{sql_path(ftn_path)}') ftn "
        "ON p.game_id = ftn.nflverse_game_id AND p.play_id = CAST(ftn.nflverse_play_id AS DOUBLE)"
        if has_ftn
        else ""
    )
    return f"""
        SELECT
            p.* EXCLUDE (home_team, away_team, posteam, defteam, game_stadium)
                REPLACE (
                    CAST(p.play_id AS INTEGER) AS play_id,
                    CAST(p.game_date AS DATE) AS game_date,
                    g.stadium AS stadium,
                    g.stadium_id AS stadium_id,
                    g.roof AS roof,
                    g.surface AS surface,
                    g.temp AS temp,
                    g.wind AS wind
                ),
            {normalize_franchise_code_sql("p.home_team")} AS home_team,
            {normalize_franchise_code_sql("p.away_team")} AS away_team,
            {normalize_franchise_code_sql("p.posteam")} AS posteam,
            {normalize_franchise_code_sql("p.defteam")} AS defteam,
            {part_select},
            {ftn_select}
        FROM read_parquet('{sql_path(pbp_path)}') p
        LEFT JOIN read_parquet('{game_path}') g ON g.game_id = p.game_id
        {part_join}
        {ftn_join}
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
    """Build per-season `core/play/play_<season>.parquet` so peak RAM stays low.

    Participation changed source with the 2023 season, and these columns are put on one footing: the personnel
    counts read both formats of the personnel strings alike, the fields about a pass are empty on a play that is
    not a dropback (from 2023 upstream fills them on runs too), and a player count of 0, which means not recorded,
    is empty.

    The game's venue and weather (`stadium`, `stadium_id`, `roof`, `surface`, `temp`, `wind`) come from the
    `game` table, so a play agrees with its game after the corrections made there. `game_stadium` is excluded as a
    duplicate of `stadium`.
    """
    season_inputs: list[tuple[int, Path]] = []
    for pbp_path in sorted((clean_dir / "pbp").glob("*.parquet")):
        season_match = re.fullmatch(r"play_by_play_(\d{4})", pbp_path.stem)
        if season_match is None:
            raise CoreBuildFailed(
                [
                    (
                        f"{pbp_path} is not a play-by-play season file; move it out of bronze/nflverse/clean/pbp/ "
                        "and run silver build nfl again"
                    )
                ]
            )
        season_inputs.append((int(season_match.group(1)), pbp_path))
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
        published_play_path = reusable.get(season)
        if published_play_path is not None:
            _link_or_copy_file(published_play_path, staged_play_path)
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
                query = _play_season_query(clean_dir, game_path, season, pbp_path)
                row_counts_by_season[season] = write_cleaned_text_parquet(
                    connection, query, staged_play_dir / f"play_{season}.parquet"
                )
        else:
            parent_budget = resolve_execution_budget()
            worker_budget = ExecutionBudget(
                max_threads=parent_budget.max_threads,
                duckdb_threads=parent_budget.duckdb_threads or 1,
                duckdb_memory_limit=parent_budget.duckdb_memory_limit,
            )

            def _build_one_season(item: tuple[int, Path]) -> tuple[int, int]:
                season, pbp_path = item
                query = _play_season_query(clean_dir, game_path, season, pbp_path)
                worker_conn = open_utc_duckdb(worker_budget)
                try:
                    rows = write_cleaned_text_parquet(worker_conn, query, staged_play_dir / f"play_{season}.parquet")
                finally:
                    worker_conn.close()
                return season, rows

            with ThreadPoolExecutor(max_workers=workers) as executor:
                futures = [executor.submit(_build_one_season, item) for item in seasons_to_build]
                for future in futures:
                    season, rows = future.result()
                    row_counts_by_season[season] = rows

    logger.info(
        "play seasons: %d reused, %d built",
        len(season_inputs) - len(seasons_to_build),
        len(seasons_to_build),
    )
    return sum(row_counts_by_season[season] for season, _ in season_inputs)


def _build_player_week_availability_table(
    connection: duckdb.DuckDBPyConnection, clean_dir: Path, staged_core_dir: Path
) -> int:
    rosters = sql_path(clean_dir / "weekly_rosters" / "*.parquet")
    injuries = sql_path(clean_dir / "injuries" / "*.parquet")
    # Upstream dropped date_modified in 2025 and stored Pacific clock time as UTC through 2020 (sections 1 and 2.7 of docs/DATA_VERIFICATION.md).
    injury_columns = connection.sql(f"SELECT * FROM read_parquet('{injuries}', union_by_name=true) LIMIT 0").columns
    report_modified = (
        f"""CASE WHEN CAST(season AS INTEGER) <= {_LAST_SEASON_WITH_PACIFIC_REPORT_TIMES}
                 THEN timezone('America/Los_Angeles', date_modified AT TIME ZONE 'UTC')
                 ELSE date_modified END"""
        if "date_modified" in injury_columns
        else "CAST(NULL AS TIMESTAMPTZ)"
    )
    query = f"""
        WITH wr AS (
            SELECT
                CAST(season AS INTEGER) AS season,
                CAST(week AS INTEGER) AS week,
                game_type,
                {normalize_franchise_code_sql("team")} AS team,
                gsis_id,
                position,
                depth_chart_position,
                status AS roster_status,
                status_description_abbr,
                jersey_number
            FROM read_parquet('{rosters}', union_by_name=true)
            WHERE CAST(season AS INTEGER) >= 2016
        ),
        inj AS (
            SELECT
                CAST(season AS INTEGER) AS season,
                CAST(week AS INTEGER) AS week,
                game_type,
                {normalize_franchise_code_sql("team")} AS team,
                gsis_id,
                position,
                {_clean_injury_label_sql("report_primary_injury")} AS report_primary_injury,
                {_clean_injury_label_sql("report_secondary_injury")} AS report_secondary_injury,
                report_status,
                {_clean_injury_label_sql("practice_primary_injury")} AS practice_primary_injury,
                {_clean_injury_label_sql("practice_secondary_injury")} AS practice_secondary_injury,
                practice_status,
                {report_modified} AS injury_report_modified_utc
            FROM read_parquet('{injuries}', union_by_name=true)
            WHERE CAST(season AS INTEGER) >= 2016
        ),
        -- Unify upstream casing variants by frequency, preferring capitalized (section 2.10 of docs/DATA_VERIFICATION.md).
        injury_label AS (
            SELECT lower(label) AS label_key,
                   first(label ORDER BY regexp_matches(label, '^[A-Z]') DESC, uses DESC, label) AS spelling
            FROM (
                SELECT label, count(*) AS uses
                FROM (
                    SELECT unnest([report_primary_injury, report_secondary_injury,
                                   practice_primary_injury, practice_secondary_injury]) AS label
                    FROM inj
                )
                WHERE label IS NOT NULL
                GROUP BY label
            )
            GROUP BY lower(label)
        )
        SELECT
            coalesce(wr.season, inj.season) AS season,
            coalesce(wr.week, inj.week) AS week,
            coalesce(wr.game_type, inj.game_type) AS game_type,
            coalesce(wr.team, inj.team) AS team,
            coalesce(wr.gsis_id, inj.gsis_id) AS gsis_id,
            coalesce(wr.position, inj.position) AS roster_position,
            wr.depth_chart_position AS roster_depth_chart_position,
            wr.roster_status,
            wr.status_description_abbr,
            wr.jersey_number,
            coalesce(report_primary.spelling, inj.report_primary_injury) AS report_primary_injury,
            coalesce(report_secondary.spelling, inj.report_secondary_injury) AS report_secondary_injury,
            inj.report_status,
            coalesce(practice_primary.spelling, inj.practice_primary_injury) AS practice_primary_injury,
            coalesce(practice_secondary.spelling, inj.practice_secondary_injury) AS practice_secondary_injury,
            inj.practice_status,
            inj.injury_report_modified_utc
        FROM wr
        FULL OUTER JOIN inj USING (season, week, team, gsis_id)
        LEFT JOIN injury_label report_primary ON report_primary.label_key = lower(inj.report_primary_injury)
        LEFT JOIN injury_label report_secondary ON report_secondary.label_key = lower(inj.report_secondary_injury)
        LEFT JOIN injury_label practice_primary ON practice_primary.label_key = lower(inj.practice_primary_injury)
        LEFT JOIN injury_label practice_secondary
            ON practice_secondary.label_key = lower(inj.practice_secondary_injury)
        ORDER BY season, week, team, gsis_id
    """
    return write_cleaned_text_parquet(connection, query, staged_core_dir / "player_week_availability.parquet")


def _build_depth_chart_snapshot_table(
    connection: duckdb.DuckDBPyConnection, clean_dir: Path, staged_core_dir: Path
) -> int:
    depth_charts = sql_path(clean_dir / "depth_charts_snapshot" / "*.parquet")
    rosters = sql_path(clean_dir / "weekly_rosters" / "*.parquet")
    player_path = sql_path(staged_core_dir / "player.parquet")
    query = f"""
        WITH wr_espn AS (
            SELECT NULLIF(CAST(espn_id AS VARCHAR), '') AS espn_id,
                   min(NULLIF(gsis_id, '')) AS gsis_id,
                   arg_max(NULLIF(trim(full_name), ''), CAST(season AS INTEGER) * 100 + CAST(week AS INTEGER))
                       FILTER (WHERE NULLIF(trim(full_name), '') IS NOT NULL) AS full_name
            FROM read_parquet('{rosters}', union_by_name=true)
            WHERE NULLIF(CAST(espn_id AS VARCHAR), '') IS NOT NULL AND NULLIF(gsis_id, '') IS NOT NULL
            GROUP BY NULLIF(CAST(espn_id AS VARCHAR), '')
            HAVING count(DISTINCT NULLIF(gsis_id, '')) = 1
        )
        SELECT
            CAST(dc.dt AS TIMESTAMPTZ) AS snapshot_utc,
            {normalize_franchise_code_sql("dc.team")} AS team,
            coalesce(NULLIF(dc.gsis_id, ''), p.gsis_id, w.gsis_id) AS gsis_id,
            NULLIF(dc.espn_id, '') AS espn_id,
            coalesce({clean_text_sql("dc.player_name")}, p.full_name, w.full_name) AS full_name,
            dc.pos_grp_id,
            dc.pos_grp,
            dc.pos_id,
            dc.pos_name,
            CASE dc.pos_abb WHEN 'PK' THEN 'K' ELSE dc.pos_abb END AS depth_position,
            dc.pos_slot,
            dc.pos_rank
        FROM read_parquet('{depth_charts}') dc
        LEFT JOIN read_parquet('{player_path}') p
          ON NULLIF(dc.espn_id, '') = NULLIF(p.espn_id, '')
        LEFT JOIN wr_espn w
          ON NULLIF(dc.espn_id, '') = w.espn_id
        ORDER BY snapshot_utc, team, dc.pos_id, dc.pos_rank
    """
    return write_cleaned_text_parquet(connection, query, staged_core_dir / "depth_chart_snapshot.parquet")


def _build_depth_chart_week_table(connection: duckdb.DuckDBPyConnection, clean_dir: Path, staged_core_dir: Path) -> int:
    """One row per player and slot of a team's weekly depth chart, with the game the chart was published before.

    That game is the team's game of the chart's week and game type. The chart reflects the team's previous game, so
    a feature for a game reads the chart of that game, never a later one. The chart of a bye week, of the
    regular-season week after the schedule's last, or of a playoff round the team did not reach has no game. Where
    upstream names no slot, the player's position is the slot, and a player it then lists twice in one slot at one
    depth has one row. Section 2.15 of docs/DATA_VERIFICATION.md has the measurements.
    """
    depth_charts = sql_path(clean_dir / "depth_charts_week" / "*.parquet")
    game_path = sql_path(staged_core_dir / "game.parquet")
    query = f"""
        WITH team_game_week AS (
            SELECT game_id, season, week, game_type, home_team AS team FROM read_parquet('{game_path}')
            UNION ALL
            SELECT game_id, season, week, game_type, away_team FROM read_parquet('{game_path}')
        ),
        dc AS (
            SELECT *,
                   {normalize_franchise_code_sql("club_code")} AS team,
                   {depth_chart_slot_sql("depth_position", "position")} AS slot
            FROM read_parquet('{depth_charts}', union_by_name=true)
        )
        SELECT DISTINCT
            dc.season,
            dc.week,
            dc.game_type,
            dc.team,
            tgw.game_id,
            dc.formation,
            dc.slot AS depth_position,
            CAST(dc.depth_team AS INTEGER) AS depth_rank,
            dc.gsis_id,
            dc.position,
            CAST(dc.jersey_number AS INTEGER) AS jersey_number,
            dc.full_name,
            dc.first_name,
            dc.last_name,
            dc.football_name,
            dc.elias_id
        FROM dc
        LEFT JOIN team_game_week tgw
          ON tgw.season = dc.season AND tgw.week = dc.week AND tgw.game_type = dc.game_type AND tgw.team = dc.team
        ORDER BY season, week, game_type, team, formation, depth_position, depth_rank, gsis_id
    """
    return write_cleaned_text_parquet(connection, query, staged_core_dir / "depth_chart_week.parquet")


def _build_game_depth_chart_table(connection: duckdb.DuckDBPyConnection, clean_dir: Path, staged_core_dir: Path) -> int:
    """One depth chart per game and team: the weekly chart (2016-2024) or the last whole snapshot before kickoff.

    The two sources are laid side by side, not translated into one another. Only the kicker is written one way
    (`K`); the other position words, `pos_slot` and what `depth_rank` counts keep each source's meaning, so
    `source_kind` says how to read a row. A game not yet played has the newest snapshot, which later builds replace.
    Section 2.15 of docs/DATA_VERIFICATION.md has the measurements.
    """
    del clean_dir
    game_path = sql_path(staged_core_dir / "game.parquet")
    snap_path = sql_path(staged_core_dir / "depth_chart_snapshot.parquet")
    week_path = sql_path(staged_core_dir / "depth_chart_week.parquet")
    query = f"""
        WITH team_games AS (
            SELECT game_id, season, week, game_type, kickoff_utc, home_team AS team
            FROM read_parquet('{game_path}')
            WHERE season >= {STRICT_MIN_SEASON}
            UNION ALL
            SELECT game_id, season, week, game_type, kickoff_utc, away_team
            FROM read_parquet('{game_path}')
            WHERE season >= {STRICT_MIN_SEASON}
        ),
        -- Skip truncated upstream snapshots (section 2.15 of docs/DATA_VERIFICATION.md).
        whole_snapshot AS (
            SELECT team, snapshot_utc
            FROM read_parquet('{snap_path}')
            GROUP BY team, snapshot_utc
            HAVING count(DISTINCT depth_position) FILTER (WHERE depth_position IN ('QB', 'RB', 'WR', 'TE')) = 4
               AND bool_or(pos_grp = 'Special Teams')
               AND bool_or(pos_grp != 'Special Teams' AND pos_grp LIKE '%D%')
        ),
        snap_asof AS (
            SELECT tg.game_id, tg.season, tg.week, tg.game_type, tg.kickoff_utc, tg.team,
                   max(dc.snapshot_utc) AS snapshot_utc
            FROM team_games tg
            JOIN whole_snapshot dc
              ON dc.team = tg.team AND dc.snapshot_utc < tg.kickoff_utc
            GROUP BY tg.game_id, tg.season, tg.week, tg.game_type, tg.kickoff_utc, tg.team
        ),
        snap_rows AS (
            SELECT a.game_id, a.season, a.week, a.game_type, a.team,
                   'snapshot' AS source_kind,
                   CASE
                       WHEN dc.pos_grp = 'Special Teams' THEN 'Special Teams'
                       WHEN dc.pos_grp LIKE '%D%' THEN 'Defense'
                       ELSE 'Offense'
                   END AS formation,
                   dc.depth_position,
                   CAST(dc.pos_slot AS INTEGER) AS pos_slot,
                   CAST(row_number() OVER (
                       PARTITION BY a.game_id, a.team, dc.pos_id, dc.pos_slot ORDER BY dc.pos_rank
                   ) AS INTEGER) AS depth_rank,
                   dc.gsis_id,
                   dc.espn_id,
                   coalesce(dc.gsis_id, 'espn:' || dc.espn_id) AS player_key,
                   dc.full_name,
                   a.snapshot_utc,
                   round(date_diff('second', a.snapshot_utc, a.kickoff_utc) / 3600.0, 2) AS lead_hours
            FROM snap_asof a
            JOIN read_parquet('{snap_path}') dc
              ON dc.team = a.team AND dc.snapshot_utc = a.snapshot_utc
        ),
        weekly_rows AS (
            SELECT dcw.game_id, dcw.season, dcw.week, dcw.game_type, dcw.team,
                   'weekly' AS source_kind,
                   dcw.formation,
                   dcw.depth_position,
                   CAST(0 AS INTEGER) AS pos_slot,
                   dcw.depth_rank,
                   dcw.gsis_id,
                   CAST(NULL AS VARCHAR) AS espn_id,
                   dcw.gsis_id AS player_key,
                   dcw.full_name,
                   CAST(NULL AS TIMESTAMPTZ) AS snapshot_utc,
                   CAST(NULL AS DOUBLE) AS lead_hours
            FROM read_parquet('{week_path}') dcw
            WHERE dcw.game_id IS NOT NULL
              AND NOT EXISTS (
                  SELECT 1 FROM snap_asof a WHERE a.game_id = dcw.game_id AND a.team = dcw.team
              )
        )
        SELECT * FROM weekly_rows
        UNION ALL
        SELECT * FROM snap_rows
        ORDER BY game_id, team, formation, depth_position, pos_slot, depth_rank, player_key
    """
    return write_cleaned_text_parquet(connection, query, staged_core_dir / "game_depth_chart.parquet")


@dataclass(frozen=True)
class TableSpec:
    """A table of the core or the feature layer: its key, the function that builds it from the layer below into a
    staging folder, and the columns whose share of empty values the quality report keeps."""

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


CORE_TABLE_SPECS: tuple[TableSpec, ...] = (
    TableSpec(
        name="game",
        key_columns=("game_id",),
        build=_build_game_table,
        null_rate_columns=(
            "kickoff_utc",
            "spread_line",
            "total_line",
            "home_implied_total",
            "home_vig_free_win_probability",
            "temp",
            "wind",
            "surface",
            "home_qb_id",
        ),
    ),
    TableSpec(
        name="team_game",
        key_columns=("game_id", "team"),
        build=_build_team_game_table,
        null_rate_columns=(
            "team_implied_total",
            "team_vig_free_win_probability",
            "points_allowed_excluding_offense",
            "surface",
            "wind",
        ),
    ),
    TableSpec(
        name="player",
        key_columns=("gsis_id",),
        build=_build_player_table,
        null_rate_columns=("pfr_id", "espn_id", "sleeper_id", "yahoo_id", "birth_date"),
    ),
    TableSpec(
        name="player_game",
        key_columns=("game_id", "gsis_id"),
        build=_build_player_game_table,
        null_rate_columns=(
            "roster_position",
            "offense_snaps",
            "expected_total_fantasy_points",
            "ngs_rec_avg_separation",
            "pfr_pass_times_pressured",
        ),
    ),
    TableSpec(
        name="play",
        key_columns=("game_id", "play_id"),
        build=_build_play_tables,
        null_rate_columns=("order_sequence", "epa", "offense_rb_count", "was_pressure", "ftn_read_thrown"),
        partitioned=True,
    ),
    TableSpec(
        name="player_week_availability",
        key_columns=("season", "week", "team", "gsis_id"),
        build=_build_player_week_availability_table,
        null_rate_columns=("roster_status", "report_status", "practice_status", "injury_report_modified_utc"),
    ),
    TableSpec(
        name="depth_chart_snapshot",
        key_columns=("snapshot_utc", "team", "pos_id", "pos_rank"),
        build=_build_depth_chart_snapshot_table,
        null_rate_columns=("gsis_id", "full_name", "snapshot_utc"),
    ),
    TableSpec(
        name="depth_chart_week",
        key_columns=("season", "week", "game_type", "team", "gsis_id", "formation", "depth_position", "depth_rank"),
        build=_build_depth_chart_week_table,
        null_rate_columns=("game_id", "depth_position", "jersey_number"),
    ),
    TableSpec(
        name="game_depth_chart",
        key_columns=("game_id", "team", "formation", "depth_position", "pos_slot", "depth_rank", "player_key"),
        build=_build_game_depth_chart_table,
        null_rate_columns=("gsis_id", "full_name", "snapshot_utc", "lead_hours"),
    ),
)
CORE_TABLE_NAMES = tuple(spec.name for spec in CORE_TABLE_SPECS)
CORE_TABLE_KEYS = {spec.name: spec.key_columns for spec in CORE_TABLE_SPECS}


def _hash_clean_inputs(lake: LakeStore) -> dict[str, str]:
    """The checksum of every clean file a core build reads, by its path under the lake folder."""
    return {
        lake.relative_posix_path(clean_path): compute_file_sha256(clean_path)
        for dataset_name in REQUIRED_CLEAN_DATASETS + OPTIONAL_CLEAN_DATASETS
        for clean_path in sorted((lake.clean_dir / dataset_name).glob("*.parquet"))
    }


def list_changed_clean_inputs(lake: LakeStore, core_state: CoreState) -> list[str]:
    """Clean files that are not the ones the published core tables were built from. Empty when core is current."""
    return list_changed_files(_hash_clean_inputs(lake), core_state.clean_inputs)


def silver_nfl_was_built_by_this_code(core_state: CoreState) -> bool:
    """False when other silver/nfl code or DraftKings rules built the published tables, so a build now could publish
    other tables or fail other checks.
    """
    return core_state.code_sha256 == hash_silver_nfl_code()


core_was_built_by_this_code = silver_nfl_was_built_by_this_code


def build_tables(
    connection: duckdb.DuckDBPyConnection,
    specs: Sequence[TableSpec],
    input_dir: Path,
    staged_dir: Path,
    failed: type[BuildFailed],
) -> dict[str, int]:
    """Build each table of `specs` from `input_dir` into `staged_dir`, and return the rows of each.

    A table that cannot be built raises `failed`.
    """
    row_counts: dict[str, int] = {}
    for index, spec in enumerate(specs, start=1):
        logger.info("building %s/%s (%d/%d)", staged_dir.name, spec.name, index, len(specs))
        table_started = time.monotonic()
        try:
            row_counts[spec.name] = spec.build(connection, input_dir, staged_dir)
        except duckdb.Error as error:
            reason = str(error).partition("\n")[0]
            raise failed([f"{staged_dir.name}/{spec.name} could not be built: {reason}"]) from error
        logger.info(
            "staged %s/%s (%d rows, %.1fs)",
            staged_dir.name,
            spec.name,
            row_counts[spec.name],
            time.monotonic() - table_started,
        )
    return row_counts


def record_tables(
    lake: LakeStore, specs: Sequence[TableSpec], staged_dir: Path, published_dir: Path, row_counts: dict[str, int]
) -> dict[str, CoreTableRecord]:
    """The rows of each staged table and the checksum of each of its files, by the path it is published at."""
    return {
        spec.name: CoreTableRecord(
            rows=row_counts[spec.name],
            files={
                lake.relative_posix_path(published_dir / staged_path.relative_to(staged_dir)): compute_file_sha256(
                    staged_path
                )
                for staged_path in spec.list_files(staged_dir)
            },
        )
        for spec in specs
    }


def publish_staged_tables(
    staged_dir: Path,
    published_dir: Path,
    backup_dir: Path,
    save_state: Callable[[], None],
    save_quality_report: Callable[[], None],
    failed: type[BuildFailed],
    *,
    layer_label: str | None = None,
    state_filename: str | None = None,
) -> None:
    """Swap the staged folder in for the published one as a whole, so that it never holds tables from two builds.

    Windows refuses to move a folder while a file in it is open, so a published file that is open in another
    program fails the first move, before anything has changed. The previous folder sits in `backup_dir`, outside
    `_staging/`, until `save_state` has recorded the new one. If the run dies before that, the next run puts back
    whichever of the two folders the state file records (`recover_interrupted_core_publish`,
    `recover_interrupted_features_publish`, and `recover_interrupted_projections_publish`).
    """
    layer = layer_label or published_dir.name
    state_file = state_filename or f"{published_dir.name}_state.json"
    publish_layer(
        staged_dir=staged_dir,
        published_dir=published_dir,
        backup_dir=backup_dir,
        save_state=save_state,
        save_quality_report=save_quality_report,
        build_error_type=failed,
        layer_name=layer,
        state_filename=state_file,
        make_error=lambda msg: failed([msg]),
    )


def _aggregate_null_rates(null_rate_columns: tuple[str, ...], rows: Sequence[tuple]) -> dict[str, float]:
    total_rows = sum(int(row[1]) for row in rows)
    if total_rows <= 0:
        return {}
    return {
        col: round(sum(int(row[2 + index]) for row in rows) / total_rows, 6)
        for index, col in enumerate(null_rate_columns)
    }


def profile_tables(
    connection: duckdb.DuckDBPyConnection,
    specs: Sequence[TableSpec],
    layer_dir: Path,
    failed: type[BuildFailed],
    *,
    layer_label: str | None = None,
    schema_only: bool = False,
) -> dict[str, TableQualityRecord]:
    """The share of empty values in each table's profiled columns: over all its rows and, for a table with a season
    column, since 2016 and in its latest season. A table that cannot be read is left out with a warning; one that lacks
    a profiled column raises `failed`."""
    layer = layer_label or layer_dir.name
    profiles: dict[str, TableQualityRecord] = {}
    for spec in specs:
        table_sql = f"read_parquet('{sql_path(spec.parquet_glob(layer_dir))}', union_by_name=true)"
        try:
            columns = [row[0] for row in connection.sql(f"DESCRIBE SELECT * FROM {table_sql}").fetchall()]
            missing_columns = [col for col in spec.null_rate_columns if col not in columns]
            if missing_columns:
                raise failed([f"{layer}/{spec.name} is missing profiled column(s): {', '.join(missing_columns)}"])
            if schema_only:
                continue
            if "season" not in columns:
                null_exprs = ", ".join(
                    f'avg(CASE WHEN "{col}" IS NULL THEN 1.0 ELSE 0.0 END)' for col in spec.null_rate_columns
                )
                metrics_row = connection.sql(f"SELECT {null_exprs} FROM {table_sql}").fetchall()[0]
                profiles[spec.name] = TableQualityRecord(
                    null_rates={
                        col: round(float(rate), 6)
                        for col, rate in zip(spec.null_rate_columns, metrics_row, strict=True)
                        if rate is not None
                    }
                )
                continue
            null_count_exprs = "".join(
                f', sum(CASE WHEN "{col}" IS NULL THEN 1 ELSE 0 END)' for col in spec.null_rate_columns
            )
            season_rows = connection.sql(
                f"SELECT season, count(*) AS row_count{null_count_exprs} FROM {table_sql} GROUP BY season"
            ).fetchall()
        except duckdb.Error as error:
            logger.warning("%s/%s is not in the quality report: %s", layer, spec.name, str(error).partition("\n")[0])
            continue
        seasons = [int(row[0]) for row in season_rows if row[0] is not None]
        season_min = min(seasons) if seasons else None
        season_max = max(seasons) if seasons else None
        latest_season = season_max
        since_2016_rows = [row for row in season_rows if row[0] is not None and int(row[0]) >= STRICT_MIN_SEASON]
        latest_rows = (
            [row for row in season_rows if row[0] is not None and int(row[0]) == latest_season]
            if latest_season is not None
            else []
        )
        profiles[spec.name] = TableQualityRecord(
            season_min=season_min,
            season_max=season_max,
            null_rates=_aggregate_null_rates(spec.null_rate_columns, season_rows),
            null_rates_since_2016=_aggregate_null_rates(spec.null_rate_columns, since_2016_rows),
            latest_season=latest_season,
            null_rates_latest_season=_aggregate_null_rates(spec.null_rate_columns, latest_rows),
        )
    return profiles


def assemble_quality_report(
    run_id: str,
    report: CheckReport,
    table_profiles: dict[str, TableQualityRecord],
    table_changes: list[TableChange] | None,
) -> QualityReport:
    checks = [
        CheckResultRecord(
            name=outcome.name,
            severity=outcome.severity,
            description=outcome.description,
            failure_count=outcome.failure_count,
            sample_rows=[
                {col: json_scalar(val) for col, val in zip(outcome.columns, row, strict=True)}
                for row in outcome.sample_rows
            ],
        )
        for outcome in report.outcomes
    ]
    changes_record = (
        {
            change.table_name: TableChangeRecord(
                rows_before=int(change.rows_before),
                rows_after=int(change.rows_after),
                added_rows=int(change.added_rows),
                removed_rows=int(change.removed_rows),
                changed_rows=int(change.changed_rows),
                changed_columns={col: int(count) for col, count in change.changed_columns.items()},
                added_columns=list(change.added_columns),
                removed_columns=list(change.removed_columns),
                retyped_columns=list(change.retyped_columns),
                not_compared=change.not_compared,
            )
            for change in table_changes
        }
        if table_changes is not None
        else None
    )
    return QualityReport(run_id=run_id, checks=checks, table_profiles=table_profiles, table_changes=changes_record)


def compare_with_published(
    connection: duckdb.DuckDBPyConnection,
    specs: Sequence[TableSpec],
    published_dir: Path,
    staged_dir: Path,
    *,
    float_tolerance: float = SAME_FLOAT_TOLERANCE,
    layer_label: str | None = None,
) -> list[TableChange] | None:
    """What publishing the staged tables would change, or None when no tables of this layer are published.

    A table that cannot be compared says so in its own entry and never stops a build: rebuilding is the remedy
    for a published file that cannot be read.
    """
    if not published_dir.exists():
        return None
    layer = layer_label or published_dir.name
    diff_started = time.monotonic()
    logger.info("comparing %d %s table(s) against published", len(specs), layer)
    table_changes: list[TableChange] = []
    for spec in specs:
        table_started = time.monotonic()
        try:
            table_change = compare_table(
                connection,
                spec.name,
                spec.key_columns,
                spec.list_files(published_dir),
                spec.list_files(staged_dir),
                float_tolerance=float_tolerance,
                ignore_columns=spec.ignore_columns,
            )
        except duckdb.Error as error:
            table_change = TableChange(spec.name, not_compared=str(error).partition("\n")[0])
        logger.debug("compared %s/%s in %.2fs", layer, spec.name, time.monotonic() - table_started)
        table_changes.append(table_change)
    logger.info("compared %d %s table(s) in %.1fs", len(specs), layer, time.monotonic() - diff_started)
    return table_changes


def check_clean_readiness(
    lake: LakeStore,
    *,
    as_of_date: date | None = None,
    connection: duckdb.DuckDBPyConnection | None = None,
) -> CheckReport:
    """Run the clean-layer checks that a core build starts with, on the published clean files.

    Raises CoreBuildFailed when one of them fails, and CoreBuildDeferred when a recent game has not reached every
    feed yet, which is when a core build waits.
    """
    owns_connection = connection is None
    active_connection = open_utc_duckdb() if connection is None else connection
    try:
        clean_checks = build_clean_readiness_checks(lake.clean_dir, as_of_date=as_of_date)
        logger.info("running %d clean readiness check(s)", len(clean_checks))
        clean_checks_started = time.monotonic()
        clean_report = run_checks(active_connection, clean_checks)
        logger.info(
            "clean readiness checks finished in %.1fs (%d error(s), %d warning(s))",
            time.monotonic() - clean_checks_started,
            len(clean_report.errors),
            len(clean_report.warnings),
        )
    finally:
        if owns_connection:
            active_connection.close()
    lag_warnings = [
        outcome for outcome in clean_report.warnings if outcome.name == "clean_played_games_in_core_feeds_recent_lag"
    ]
    for warning in clean_report.warnings:
        logger.warning("%s", format_check_outcome(warning))
    if not clean_report.passed:
        raise CoreBuildFailed([format_check_outcome(err) for err in clean_report.errors], clean_report)
    if lag_warnings:
        raise CoreBuildDeferred([format_check_outcome(outcome) for outcome in lag_warnings])
    return clean_report


def finalize_layer_build(
    connection: duckdb.DuckDBPyConnection,
    lake: LakeStore,
    *,
    run_id: str,
    build_started: float,
    check_label: str,
    layer_label: str,
    state_filename: str,
    specs: Sequence[TableSpec],
    published_dir: Path,
    staged_dir: Path,
    backup_dir: Path,
    row_counts: dict[str, int],
    checks: Sequence[DataCheck],
    failed: type[BuildFailed],
    dry_run: bool,
    build_state: Callable[[dict[str, CoreTableRecord]], CoreState | FeaturesState | ProjectionsState],
    save_state: Callable[[CoreState | FeaturesState | ProjectionsState], None],
    save_quality_report: Callable[[QualityReport], None],
    prior_outcomes: Sequence[CheckOutcome] = (),
    float_tolerance: float = SAME_FLOAT_TOLERANCE,
    determinism_error_prefix: str | None = None,
) -> BuildSummary:
    """Run layer checks, compare and profile staged tables, and publish atomically unless `dry_run`."""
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
                connection, specs, published_dir, staged_dir, float_tolerance=float_tolerance, layer_label=layer_label
            )
            if report.passed
            else None
        )
        table_profiles = (
            profile_tables(connection, specs, staged_dir, failed, layer_label=layer_label, schema_only=dry_run)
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
    changed_tables = [change for change in table_changes or [] if not change.unchanged]
    if determinism_error_prefix and changed_tables:
        raise failed(
            [
                f"{determinism_error_prefix}: "
                + "; ".join(" ".join(format_table_change(change).split()) for change in changed_tables)
            ]
        )
    if dry_run:
        logger.info("%s dry run finished in %.1fs", run_id, time.monotonic() - build_started)
        return BuildSummary(run_id, row_counts, combined_report, published=False, changes=table_changes)

    state = build_state(record_tables(lake, specs, staged_dir, published_dir, row_counts))
    quality_report = assemble_quality_report(run_id, combined_report, table_profiles or {}, table_changes)
    publish_staged_tables(
        staged_dir,
        published_dir,
        backup_dir,
        lambda: save_state(state),
        lambda: save_quality_report(quality_report),
        failed,
        layer_label=layer_label,
        state_filename=state_filename,
    )
    logger.info("%s published %s tables in %.1fs", run_id, layer_label, time.monotonic() - build_started)
    return BuildSummary(run_id, row_counts, combined_report, published=True, changes=table_changes)


def build_silver_nfl_tables(lake: LakeStore, *, dry_run: bool = False, as_of_date: date | None = None) -> BuildSummary:
    """Build every Silver NFL table into staging, run the checks, and publish only if all errors pass.

    A dry run builds and checks the same way and stops before publishing. It holds the `silver_nfl` lock while it
    runs, because it builds in the lake's staging folder. The clean-layer checks that depend on the date take
    `as_of_date` as today, or else the UTC day the build started. The run ID records the start, and `verify` judges
    by that day.
    """
    build_started = time.monotonic()
    started_at = utc_now()
    run_id = f"{started_at:{_RUN_ID_STARTED_AT_FORMAT}}_{uuid.uuid4().hex[:4]}"
    checks_as_of = as_of_date or started_at.date()
    run_staging_dir = lake.staging_dir / run_id
    staged_core_dir = run_staging_dir / "silver_nfl"

    with lake.acquire_lock("silver_nfl"):
        if not dry_run:
            recover_interrupted_core_publish(lake)
        _require_clean_inputs(lake.clean_dir)
        shutil.rmtree(run_staging_dir, ignore_errors=True)
        try:
            clean_inputs = _hash_clean_inputs(lake)
            current_code_sha256 = hash_silver_nfl_code()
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
                run_id=run_id,
                build_started=build_started,
                check_label="core",
                layer_label="silver/nfl",
                state_filename="core_state.json",
                specs=table_specs,
                published_dir=lake.silver_nfl_dir,
                staged_dir=staged_core_dir,
                backup_dir=lake.silver_nfl_backup_dir,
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
                save_state=lake.save_core_state,
                save_quality_report=lake.save_quality_report,
                prior_outcomes=clean_report.outcomes,
            )
        finally:
            shutil.rmtree(run_staging_dir, ignore_errors=True)


def layer_needs_rebuild(
    *,
    damage: str | None,
    state: CoreState | FeaturesState | ProjectionsState | None,
    layer_label: str,
    list_changed_inputs: Callable[[], list[str]],
    input_label: str,
    was_built_by_this_code: Callable[[], bool],
    code_mismatch_reason: str,
) -> str | None:
    """Return a short reason why a layer needs rebuilding, or None when intact and current."""
    if damage is not None:
        return damage
    if state is None:
        return f"{layer_label} tables have not been built yet"
    changed_inputs = list_changed_inputs()
    if changed_inputs:
        return f"{len(changed_inputs)} {input_label} input file(s) changed"
    if not was_built_by_this_code():
        return code_mismatch_reason
    return None


def silver_nfl_needs_rebuild(lake: LakeStore, *, after_recovery: bool = False) -> str | None:
    """Return a short reason why `data/silver/nfl/` needs rebuilding, or None when it is intact and current.

    With `after_recovery`, damage that `recover_interrupted_core_publish` repairs is no reason, since `sync` runs that
    recovery before it looks.
    """
    damage = find_silver_nfl_damage(lake, after_recovery=after_recovery)
    core_state = lake.load_core_state() if damage is None else None
    return layer_needs_rebuild(
        damage=damage,
        state=core_state,
        layer_label="silver/nfl",
        list_changed_inputs=lambda: list_changed_clean_inputs(lake, core_state),
        input_label="clean",
        was_built_by_this_code=lambda: silver_nfl_was_built_by_this_code(core_state),
        code_mismatch_reason="silver/nfl was built by other silver/nfl code or DraftKings rules",
    )


def find_layer_damage(
    lake: LakeStore,
    specs: Sequence[TableSpec],
    published_dir: Path,
    backup_dir: Path,
    load_state: Callable[[], CoreState | FeaturesState | ProjectionsState | None],
    *,
    layer_label: str | None = None,
    state_filename: str | None = None,
    require_state_if_files_exist: bool = False,
    after_recovery: bool = False,
    recovery_restores: Callable[[LakeStore], bool] | None = None,
) -> str | None:
    """Return a short reason when `published_dir` is not the files its state file records, or None when it is.

    A layer that is only behind the one below it, or was never built, is not damaged: its readers get what was
    published. A missing or changed file is damage, and waiting for a later build does not make it harmless.
    """
    if after_recovery and recovery_restores is not None and recovery_restores(lake):
        return None
    layer = layer_label or published_dir.name
    state_file = state_filename or f"{published_dir.name}_state.json"
    if not published_dir.exists() and backup_dir.exists():
        return f"an interrupted {layer} swap needs recovery"
    try:
        state = load_state()
    except ValueError:
        return f"manifest/{state_file} is damaged"
    if state is None:
        if require_state_if_files_exist and published_dir.exists() and any(published_dir.rglob("*.parquet")):
            return f"{layer}/ holds files not recorded in manifest/{state_file}"
        return None
    expected_root_files = {
        lake.relative_posix_path(published_dir / f"{spec.name}.parquet") for spec in specs if not spec.partitioned
    }
    if published_dir.exists():
        for root_parquet in sorted(published_dir.glob("*.parquet")):
            if lake.relative_posix_path(root_parquet) not in expected_root_files:
                return f"untracked file {layer}/{root_parquet.name}"
    for spec in specs:
        table_record = state.tables.get(spec.name)
        if table_record is None or not table_record.files:
            return f"{layer}/{spec.name} is missing from {state_file}"
        if spec.partitioned and (published_dir / spec.name).exists():
            actual_partition_files = {lake.relative_posix_path(path) for path in spec.list_files(published_dir)}
            if actual_partition_files - set(table_record.files):
                return f"untracked {layer}/{spec.name} file on disk"
        for rel_path, expected_sha256 in sorted(table_record.files.items()):
            try:
                actual_sha256 = compute_file_sha256(lake.root_dir / rel_path)
            except OSError:
                return f"{rel_path} is missing or unreadable"
            if actual_sha256 != expected_sha256:
                return f"{rel_path} does not match its recorded checksum"
    return None


def find_silver_nfl_damage(lake: LakeStore, *, after_recovery: bool = False) -> str | None:
    """Return a short reason when `data/silver/nfl/` is not the files `core_state.json` records, or None when it is.

    With `after_recovery`, damage that `recover_interrupted_core_publish` repairs is not reported.
    """
    return find_layer_damage(
        lake,
        CORE_TABLE_SPECS,
        lake.silver_nfl_dir,
        lake.silver_nfl_backup_dir,
        lake.load_core_state,
        layer_label="silver/nfl",
        state_filename="core_state.json",
        after_recovery=after_recovery,
        recovery_restores=recovery_restores_recorded_core,
    )


def verify_layer_files(
    lake: LakeStore,
    specs: Sequence[TableSpec],
    published_dir: Path,
    state: CoreState | FeaturesState | ProjectionsState | None,
    *,
    deep: bool,
    build_command: str,
    layer_label: str | None = None,
    state_filename: str | None = None,
) -> tuple[int, list[str]]:
    """The published files against `state`: every recorded file there, no other, and with `deep` each checksum.

    Returns the number of recorded files checked and an error for each problem, which names `build_command`.
    """
    layer = layer_label or published_dir.name
    state_file = state_filename or f"{published_dir.name}_state.json"
    if state is None:
        if published_dir.exists() and any(published_dir.rglob("*.parquet")):
            return 0, [f"{layer}/ holds files that manifest/{state_file} does not record; run {build_command}"]
        return 0, []
    errors: list[str] = []
    checked_files = 0
    expected_root_files = {
        lake.relative_posix_path(published_dir / f"{spec.name}.parquet") for spec in specs if not spec.partitioned
    }
    if published_dir.exists():
        for root_parquet in sorted(published_dir.glob("*.parquet")):
            rel_root_path = lake.relative_posix_path(root_parquet)
            if rel_root_path not in expected_root_files:
                errors.append(f"{rel_root_path}: untracked file on disk; run {build_command} to clean up")
    for spec in specs:
        table_record = state.tables.get(spec.name)
        if table_record is None or not table_record.files:
            errors.append(f"{layer}/{spec.name}: no files recorded in manifest/{state_file}; run {build_command}")
            continue
        if spec.partitioned and (published_dir / spec.name).exists():
            actual_partition_files = {lake.relative_posix_path(path) for path in spec.list_files(published_dir)}
            for extra_path in sorted(actual_partition_files - set(table_record.files)):
                errors.append(f"{extra_path}: untracked file on disk; run {build_command} to clean up")
        for rel_path, expected_sha256 in sorted(table_record.files.items()):
            checked_files += 1
            file_path = lake.root_dir / rel_path
            if not file_path.exists():
                errors.append(f"{rel_path}: file is missing; run {build_command} to rebuild it")
            elif deep:
                try:
                    actual_sha256 = compute_file_sha256(file_path)
                except OSError as error:
                    errors.append(f"{rel_path}: file cannot be read ({type(error).__name__}); run {build_command}")
                else:
                    if actual_sha256 != expected_sha256:
                        errors.append(
                            f"{rel_path}: file no longer matches its recorded checksum; "
                            f"run {build_command} to rebuild it"
                        )
    return checked_files, errors


def verify_layer_rows(
    connection: duckdb.DuckDBPyConnection,
    specs: Sequence[TableSpec],
    published_dir: Path,
    state: CoreState | FeaturesState | ProjectionsState,
    build_command: str,
    *,
    layer_label: str | None = None,
) -> list[str]:
    """An error for each published table whose rows are not the count `state` records, or that cannot be read."""
    layer = layer_label or published_dir.name
    errors: list[str] = []
    for spec in specs:
        recorded_rows = state.tables[spec.name].rows
        try:
            actual_rows = int(
                connection.sql(
                    f"SELECT count(*) FROM read_parquet('{sql_path(spec.parquet_glob(published_dir))}')"
                ).fetchall()[0][0]
            )
        except duckdb.Error as error:
            errors.append(f"{layer}/{spec.name}: cannot be read ({error}); run {build_command}")
            continue
        if actual_rows != recorded_rows:
            errors.append(f"{layer}/{spec.name}: has {actual_rows} rows, recorded {recorded_rows}; run {build_command}")
    return errors


def verify_layer_tables(
    lake: LakeStore,
    specs: Sequence[TableSpec],
    published_dir: Path,
    state: CoreState | FeaturesState | ProjectionsState | None,
    *,
    deep: bool,
    build_command: str,
    layer_label: str,
    state_filename: str,
    preflight_errors: Callable[[CoreState | FeaturesState | ProjectionsState], list[str]],
    build_checks: Callable[
        [duckdb.DuckDBPyConnection, CoreState | FeaturesState | ProjectionsState], Sequence[DataCheck]
    ],
) -> tuple[int, list[str]]:
    """Verify published layer files, row counts, input freshness, code fingerprint, and DuckDB checks."""
    checked_files, errors = verify_layer_files(
        lake,
        specs,
        published_dir,
        state,
        deep=deep,
        build_command=build_command,
        layer_label=layer_label,
        state_filename=state_filename,
    )
    if errors or state is None:
        return checked_files, errors

    connection = open_utc_duckdb()
    try:
        errors = verify_layer_rows(connection, specs, published_dir, state, build_command, layer_label=layer_label)
        if errors:
            return checked_files, errors
        extra_errors = preflight_errors(state)
        if extra_errors:
            return checked_files, extra_errors
        report = run_checks(connection, build_checks(connection, state))
    finally:
        connection.close()
    return checked_files, [format_check_outcome(outcome) for outcome in report.errors]


def verify_silver_nfl_tables(
    lake: LakeStore,
    *,
    deep: bool = False,
    snapshot: bool = False,
    include_clean_cross_checks: bool = True,
) -> tuple[int, list[str]]:
    """Verify published `data/silver/nfl/` tables against `core_state.json`, the clean layer and the core checks.

    The clean checks that depend on the date take as today the UTC day the build started, from the run ID in
    `core_state.json`, so the day a frozen snapshot is verified does not change their answer. When
    `include_clean_cross_checks` is False (or `snapshot=True` on a lean snapshot without `clean_dir`), clean-layer
    cross-checks are skipped and only self-contained `silver/nfl` checks run.
    """
    run_clean_cross_checks = include_clean_cross_checks and not (snapshot and not lake.clean_dir.exists())

    def preflight_errors(core_state: CoreState) -> list[str]:
        if not run_clean_cross_checks:
            return []
        changed_inputs = list_changed_clean_inputs(lake, core_state)
        if not changed_inputs:
            return []
        return [
            (
                f"silver/nfl was built at {core_state.built_at} from an earlier clean layer: "
                f"{len(changed_inputs)} clean file(s) have changed since, such as {changed_inputs[0]}; "
                "run silver build nfl"
            )
        ]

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

    return verify_layer_tables(
        lake,
        CORE_TABLE_SPECS,
        lake.silver_nfl_dir,
        lake.load_core_state(),
        deep=deep,
        build_command="silver build nfl",
        layer_label="silver/nfl",
        state_filename="core_state.json",
        preflight_errors=preflight_errors,
        build_checks=build_checks,
    )
