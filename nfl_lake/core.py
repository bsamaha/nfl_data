"""Build the normalized core tables into `data/core/`, publishing only if every check passes.

Tables built from `data/clean/`:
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

Every table is built into `_staging/<run_id>/core/` first. Only if every `error` check passes is that
folder swapped in for `core/` as a whole and recorded in `manifest/core_state.json` and `manifest/quality_report.json`,
together with the checksum of every clean file the build read.
"""

from __future__ import annotations

import logging
import math
import re
import shutil
import time
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import duckdb

from .changes import TableChange, compare_table
from .checks import (
    CheckReport,
    build_clean_readiness_checks,
    build_core_validation_checks,
    format_check_outcome,
    run_checks,
)
from .sql import (
    NGS_WEEK_AS_SCHEDULE_WEEK,
    STRICT_MIN_SEASON,
    TEMPERATURE_IN_WEATHER_TEXT,
    WIND_IN_WEATHER_TEXT,
    clean_text_sql,
    depth_chart_slot_sql,
    normalize_franchise_code_sql,
    snap_counts_with_player_sql,
    sql_path,
)
from .store import (
    CheckResultRecord,
    CoreState,
    CoreTableRecord,
    LakeStore,
    QualityReport,
    TableChangeRecord,
    TableQualityRecord,
    compute_file_sha256,
    format_utc_iso,
    hash_lake_code,
    recover_interrupted_core_publish,
    replace_with_retry,
    utc_now,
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


class CoreBuildFailed(Exception):
    def __init__(self, errors: list[str], report: CheckReport | None = None):
        super().__init__("; ".join(errors))
        self.errors = errors
        self.report = report


class CoreBuildDeferred(Exception):
    """A game played in the last two days is not in every feed yet, so the build waits for a later run."""

    def __init__(self, reasons: list[str]):
        super().__init__("; ".join(reasons))
        self.reasons = reasons


@dataclass(frozen=True)
class CoreBuildSummary:
    run_id: str
    row_counts_by_table: dict[str, int]
    report: CheckReport
    published: bool
    changes: list[TableChange] | None


def _open_utc_duckdb() -> duckdb.DuckDBPyConnection:
    connection = duckdb.connect()
    connection.execute("SET TimeZone = 'UTC'")
    return connection


def _quote_name(column_name: str) -> str:
    return '"' + column_name.replace('"', '""') + '"'


def _write_cleaned_text_parquet(connection: duckdb.DuckDBPyConnection, query: str, dest_path: Path) -> int:
    """Write the rows of `query` to `dest_path` with every text column cleaned by `clean_text_sql`.

    Upstream pads a few values (`'grass '`, a line break as a practice status) and writes `''` for some empty ones,
    and either splits one value into two groups, so no core table holds them.
    """
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    relation = connection.sql(query)
    selects = ", ".join(
        f"{clean_text_sql(_quote_name(column_name))} AS {_quote_name(column_name)}"
        if str(column_type) == "VARCHAR"
        else _quote_name(column_name)
        for column_name, column_type in zip(relation.columns, relation.types, strict=True)
    )
    connection.execute(
        f"COPY (SELECT {selects} FROM ({query})) TO '{sql_path(dest_path)}' (FORMAT PARQUET, COMPRESSION ZSTD)"
    )
    return int(connection.sql(f"SELECT count(*) FROM read_parquet('{sql_path(dest_path)}')").fetchall()[0][0])


def _require_clean_inputs(clean_dir: Path) -> None:
    missing = [name for name in REQUIRED_CLEAN_DATASETS if not any((clean_dir / name).glob("*.parquet"))]
    if missing:
        raise CoreBuildFailed(
            [f"missing clean dataset(s) needed to build core tables: {', '.join(missing)}; run update first"]
        )


def _build_game_table(connection: duckdb.DuckDBPyConnection, clean_dir: Path, staged_core_dir: Path) -> int:
    """One row per game from the schedule, with the venue and weather corrected where play-by-play knows better.

    The 2025 schedule puts neutral-site games at the home team's own stadium (the Sao Paulo game at SoFi Stadium);
    play-by-play names the real venue, and the stadium id, roof and surface of such a game are unknown. A
    neutral-site game at an open-air stadium abroad is outdoors whatever the schedule's roof says. Where the
    schedule has no temperature or wind for an outdoor game, play-by-play's weather text often has them.
    Section 2.13 of docs/DATA_VERIFICATION.md has the measurements.
    """
    schedules = sql_path(clean_dir / "schedules" / "games.parquet")
    pbp = sql_path(clean_dir / "pbp" / "*.parquet")
    player_stats = sql_path(clean_dir / "stats_player_week" / "*.parquet")
    players = sql_path(clean_dir / "players" / "players.parquet")
    rosters = sql_path(clean_dir / "weekly_rosters" / "*.parquet")
    open_air_stadiums = ", ".join(f"'{stadium}'" for stadium in _OPEN_AIR_STADIUMS_ABROAD)
    abandoned_games = ", ".join(f"({season}, '{gameday}', '{team}')" for season, gameday, team in _ABANDONED_GAMES)
    team_stats = sql_path(clean_dir / "stats_team_week" / "*.parquet")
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
        pbp_first_qb AS (
            SELECT q.game_id, q.team, arg_min(q.pid, (q.order_sequence, q.play_id)) AS qb_id
            FROM (
                SELECT p.game_id, p.season, p.week, {normalize_franchise_code_sql("p.posteam")} AS team,
                       p.order_sequence, p.play_id,
                       coalesce(NULLIF(p.passer_player_id, ''), NULLIF(p.rusher_player_id, '')) AS pid
                FROM read_parquet('{pbp}') p
                WHERE NULLIF(p.posteam, '') IS NOT NULL
                  AND coalesce(NULLIF(p.passer_player_id, ''), NULLIF(p.rusher_player_id, '')) IS NOT NULL
            ) q
            LEFT JOIN qb_roster r
              ON r.season = q.season AND r.week = q.week AND r.team = q.team AND r.gsis_id = q.pid
            LEFT JOIN player_qb pq ON pq.gsis_id = q.pid
            WHERE r.gsis_id IS NOT NULL OR (q.season < 2016 AND pq.position = 'QB')
            GROUP BY q.game_id, q.team
        ),
        stat_qb AS (
            SELECT st.game_id, {normalize_franchise_code_sql("st.team")} AS team,
                   arg_max(
                       st.player_id,
                       (coalesce(st.attempts, 0), coalesce(st.passing_yards, 0), coalesce(st.carries, 0), st.player_id)
                   ) AS qb_id,
                   max(coalesce(st.attempts, 0)) AS max_qb_attempts
            FROM read_parquet('{player_stats}') st
            LEFT JOIN qb_roster r
              ON r.season = st.season AND r.week = st.week
             AND r.team = {normalize_franchise_code_sql("st.team")} AND r.gsis_id = st.player_id
            LEFT JOIN player_qb pq ON pq.gsis_id = st.player_id
            WHERE r.gsis_id IS NOT NULL OR (st.season < 2016 AND pq.position = 'QB') OR st.attempts > 0
            GROUP BY st.game_id, {normalize_franchise_code_sql("st.team")}
        ),
        actual_qb AS (
            SELECT coalesce(p.game_id, s.game_id) AS game_id,
                   coalesce(p.team, s.team) AS team,
                   coalesce(p.qb_id, s.qb_id) AS qb_id,
                   coalesce(pq.display_name, pq.gsis_id) AS qb_name,
                   coalesce(s.max_qb_attempts, 0) AS max_qb_attempts
            FROM pbp_first_qb p
            FULL OUTER JOIN stat_qb s USING (game_id, team)
            LEFT JOIN player_qb pq ON pq.gsis_id = coalesce(p.qb_id, s.qb_id)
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
                   CASE
                       WHEN s.home_score IS NOT NULL
                        AND ha.qb_id IS NOT NULL
                        AND (
                            hs.player_id IS NULL
                            OR (coalesce(hs.attempts, 0) = 0 AND ha.max_qb_attempts > 0)
                            OR (
                                NULLIF(trim(s.home_qb_name), '') IS NOT NULL
                                AND lower(trim(lhp.display_name)) IS DISTINCT FROM lower(trim(s.home_qb_name))
                                AND lower(trim(ha.qb_name)) = lower(trim(s.home_qb_name))
                            )
                        )
                       THEN ha.qb_id ELSE s.home_qb_id
                   END AS home_qb_id,
                   CASE
                       WHEN s.home_score IS NOT NULL
                        AND aa.qb_id IS NOT NULL
                        AND (
                            aws.player_id IS NULL
                            OR (coalesce(aws.attempts, 0) = 0 AND aa.max_qb_attempts > 0)
                            OR (
                                NULLIF(trim(s.away_qb_name), '') IS NOT NULL
                                AND lower(trim(lap.display_name)) IS DISTINCT FROM lower(trim(s.away_qb_name))
                                AND lower(trim(aa.qb_name)) = lower(trim(s.away_qb_name))
                            )
                        )
                       THEN aa.qb_id ELSE s.away_qb_id
                   END AS away_qb_id,
                   play_venue.stadium AS play_stadium,
                   TRY_CAST(regexp_extract(play_venue.weather, '{TEMPERATURE_IN_WEATHER_TEXT}', 1) AS INTEGER) AS text_temp,
                   TRY_CAST(regexp_extract(play_venue.weather, '{WIND_IN_WEATHER_TEXT}', 1) AS INTEGER) AS text_wind
            FROM read_parquet('{schedules}') s
            LEFT JOIN usual_stadium usual USING (season, home_team)
            LEFT JOIN played_surface ps USING (game_id)
            LEFT JOIN play_venue USING (game_id)
            LEFT JOIN team_rest hr ON hr.game_id = s.game_id AND hr.team = {normalize_franchise_code_sql("s.home_team")}
            LEFT JOIN team_rest ar ON ar.game_id = s.game_id AND ar.team = {normalize_franchise_code_sql("s.away_team")}
            LEFT JOIN read_parquet('{player_stats}') hs
              ON hs.game_id = s.game_id AND {normalize_franchise_code_sql("hs.team")} = {normalize_franchise_code_sql("s.home_team")}
             AND hs.player_id = NULLIF(s.home_qb_id, '')
            LEFT JOIN read_parquet('{player_stats}') aws
              ON aws.game_id = s.game_id AND {normalize_franchise_code_sql("aws.team")} = {normalize_franchise_code_sql("s.away_team")}
             AND aws.player_id = NULLIF(s.away_qb_id, '')
            LEFT JOIN player_qb lhp ON lhp.gsis_id = NULLIF(s.home_qb_id, '')
            LEFT JOIN player_qb lap ON lap.gsis_id = NULLIF(s.away_qb_id, '')
            LEFT JOIN actual_qb ha ON ha.game_id = s.game_id AND ha.team = {normalize_franchise_code_sql("s.home_team")}
            LEFT JOIN actual_qb aa ON aa.game_id = s.game_id AND aa.team = {normalize_franchise_code_sql("s.away_team")}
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
                         AND (CASE WHEN at_home_stadium_on_paper THEN play_stadium ELSE listed_stadium END)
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
            CASE WHEN {_american_odds_raw_prob_sql("home_moneyline")} IS NOT NULL
                  AND {_american_odds_raw_prob_sql("away_moneyline")} IS NOT NULL
                 THEN {_american_odds_raw_prob_sql("home_moneyline")}
                      / ({_american_odds_raw_prob_sql("home_moneyline")} + {_american_odds_raw_prob_sql("away_moneyline")})
            END AS home_vig_free_win_probability,
            CASE WHEN {_american_odds_raw_prob_sql("home_moneyline")} IS NOT NULL
                  AND {_american_odds_raw_prob_sql("away_moneyline")} IS NOT NULL
                 THEN {_american_odds_raw_prob_sql("away_moneyline")}
                      / ({_american_odds_raw_prob_sql("home_moneyline")} + {_american_odds_raw_prob_sql("away_moneyline")})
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
    return _write_cleaned_text_parquet(connection, query, staged_core_dir / "game.parquet")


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
                   pass_touchdown, rush_touchdown, fumble, fumble_recovery_1_player_id,
                   td_player_id, interception, interception_player_id, safety,
                   -- Score delta identifies the scoring team (handles muffed punts recovered in the end zone; section 4.2 of docs/DATA_VERIFICATION.md).
                   coalesce(posteam_score_post > posteam_score, false) AS posteam_gained
            FROM read_parquet('{pbp}')
            WHERE touchdown = 1 OR safety = 1
        ),
        def_fr AS (
            SELECT game_id, defteam AS team,
                   CAST(count(*) AS INTEGER) AS defensive_fumble_recovery_tds
            FROM scoring_play
            WHERE defteam IS NOT NULL
              AND touchdown = 1 AND fumble = 1
              AND coalesce(pass_touchdown, 0) = 0 AND coalesce(rush_touchdown, 0) = 0
              AND fumble_recovery_1_player_id IS NOT NULL
              AND play_type IN ('pass', 'run')
              AND td_team = defteam
              AND NOT (coalesce(interception, 0) = 1 AND td_player_id = interception_player_id)
            GROUP BY game_id, defteam
        ),
        off_fr AS (
            SELECT game_id, posteam AS team,
                   CAST(count(*) AS INTEGER) AS offensive_fumble_recovery_tds
            FROM scoring_play
            WHERE posteam IS NOT NULL
              AND touchdown = 1 AND fumble = 1
              AND coalesce(pass_touchdown, 0) = 0 AND coalesce(rush_touchdown, 0) = 0
              AND fumble_recovery_1_player_id IS NOT NULL
              AND td_player_id IS NOT NULL
              AND play_type IN ('pass', 'run')
              AND td_team = posteam
            GROUP BY game_id, posteam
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
            coalesce(ofr.offensive_fumble_recovery_tds, 0) AS offensive_fumble_recovery_tds,
            coalesce(dfr.defensive_fumble_recovery_tds, 0) AS defensive_fumble_recovery_tds,
            coalesce(ond.opponent_defensive_td_points, 0) AS opponent_defensive_td_points,
            coalesce(ond.opponent_safety_points, 0) AS opponent_safety_points,
            CAST(CASE WHEN {norm_team} = g.home_team THEN g.away_score ELSE g.home_score END
                 - coalesce(ond.opponent_defensive_td_points, 0) - coalesce(ond.opponent_safety_points, 0)
                 AS INTEGER) AS points_allowed_excluding_offense,
            opp.sacks_suffered AS team_def_sacks,
            t.* EXCLUDE (game_id, team, opponent_team, season, week, season_type)
        FROM read_parquet('{team_stats}') t
        JOIN read_parquet('{game_path}') g USING (game_id)
        LEFT JOIN off_fr ofr ON ofr.game_id = t.game_id AND ofr.team = {norm_team}
        LEFT JOIN def_fr dfr ON dfr.game_id = t.game_id AND dfr.team = {norm_team}
        LEFT JOIN read_parquet('{team_stats}') opp
          ON opp.game_id = t.game_id AND {normalize_franchise_code_sql("opp.team")} = {norm_opp}
        LEFT JOIN opponent_points_not_allowed_by_defense ond ON ond.game_id = t.game_id AND ond.team = {norm_team}
        ORDER BY t.game_id, team
    """
    return _write_cleaned_text_parquet(connection, query, staged_core_dir / "team_game.parquet")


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
    return _write_cleaned_text_parquet(connection, query, staged_core_dir / "player.parquet")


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
    pbp = sql_path(clean_dir / "pbp" / "*.parquet")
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
    query = f"""
        WITH listed_snap AS (
            SELECT * EXCLUDE (season, week)
            FROM ({snap_counts_with_player_sql(clean_dir, staged_core_dir)})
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
            SELECT game_id, td_player_id AS player_id,
                   {normalize_franchise_code_sql("td_team")} AS team,
                   CAST(count(*) FILTER (
                       WHERE {normalize_franchise_code_sql("td_team")} = {normalize_franchise_code_sql("posteam")}
                         AND play_type IN ('pass', 'run')
                   ) AS INTEGER) AS offensive_fumble_recovery_tds,
                   CAST(count(*) FILTER (
                       WHERE {normalize_franchise_code_sql("td_team")} = {normalize_franchise_code_sql("defteam")}
                         AND play_type IN ('pass', 'run')
                         AND NOT (coalesce(interception, 0) = 1 AND td_player_id = interception_player_id)
                   ) AS INTEGER) AS defensive_fumble_recovery_tds
            FROM read_parquet('{pbp}')
            WHERE touchdown = 1 AND fumble = 1
              AND coalesce(pass_touchdown, 0) = 0 AND coalesce(rush_touchdown, 0) = 0
              AND fumble_recovery_1_player_id IS NOT NULL AND td_player_id IS NOT NULL
            GROUP BY game_id, td_player_id, {normalize_franchise_code_sql("td_team")}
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
            CAST(pp.passing_drops AS INTEGER) AS pfr_pass_drops,
            pp.passing_drop_pct AS pfr_pass_drop_pct,
            CAST(pp.passing_bad_throws AS INTEGER) AS pfr_pass_bad_throws,
            pp.passing_bad_throw_pct AS pfr_pass_bad_throw_pct,
            CAST(pp.times_sacked AS INTEGER) AS pfr_pass_times_sacked,
            CAST(pp.times_blitzed AS INTEGER) AS pfr_pass_times_blitzed,
            CAST(pp.times_hurried AS INTEGER) AS pfr_pass_times_hurried,
            CAST(pp.times_hit AS INTEGER) AS pfr_pass_times_hit,
            CAST(pp.times_pressured AS INTEGER) AS pfr_pass_times_pressured,
            pp.times_pressured_pct AS pfr_pass_times_pressured_pct,
            CAST(pru.rushing_yards_before_contact AS INTEGER) AS pfr_rush_yards_before_contact,
            pru.rushing_yards_before_contact_avg AS pfr_rush_yards_before_contact_avg,
            CAST(pru.rushing_yards_after_contact AS INTEGER) AS pfr_rush_yards_after_contact,
            pru.rushing_yards_after_contact_avg AS pfr_rush_yards_after_contact_avg,
            CAST(pru.rushing_broken_tackles AS INTEGER) AS pfr_rush_broken_tackles,
            CAST(pre.receiving_broken_tackles AS INTEGER) AS pfr_rec_broken_tackles,
            CAST(pre.receiving_drop AS INTEGER) AS pfr_rec_drops,
            pre.receiving_drop_pct AS pfr_rec_drop_pct,
            CAST(pre.receiving_int AS INTEGER) AS pfr_rec_int,
            pre.receiving_rat AS pfr_rec_target_passer_rating,
            CAST(pd.def_ints AS INTEGER) AS pfr_def_ints,
            CAST(pd.def_targets AS INTEGER) AS pfr_def_targets,
            CAST(pd.def_completions_allowed AS INTEGER) AS pfr_def_completions_allowed,
            pd.def_completion_pct AS pfr_def_completion_pct,
            CAST(pd.def_yards_allowed AS INTEGER) AS pfr_def_yards_allowed,
            CAST(pd.def_receiving_td_allowed AS INTEGER) AS pfr_def_receiving_td_allowed,
            pd.def_passer_rating_allowed AS pfr_def_passer_rating_allowed,
            pd.def_adot AS pfr_def_adot,
            CAST(pd.def_times_blitzed AS INTEGER) AS pfr_def_times_blitzed,
            CAST(pd.def_times_hurried AS INTEGER) AS pfr_def_times_hurried,
            CAST(pd.def_times_hitqb AS INTEGER) AS pfr_def_times_hitqb,
            pd.def_sacks AS pfr_def_sacks,
            CAST(pd.def_pressures AS INTEGER) AS pfr_def_pressures,
            CAST(pd.def_tackles_combined AS INTEGER) AS pfr_def_tackles_combined,
            CAST(pd.def_missed_tackles AS INTEGER) AS pfr_def_missed_tackles,
            pd.def_missed_tackle_pct AS pfr_def_missed_tackle_pct,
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
    return _write_cleaned_text_parquet(connection, query, staged_core_dir / "player_game.parquet")


def _build_play_tables(connection: duckdb.DuckDBPyConnection, clean_dir: Path, staged_core_dir: Path) -> int:
    """Build per-season `core/play/play_<season>.parquet` so peak RAM stays low.

    Participation changed source with the 2023 season, and these columns are put on one footing: the personnel
    counts read both formats of the personnel strings alike, the fields about a pass are empty on a play that is
    not a dropback (from 2023 upstream fills them on runs too), and a player count of 0, which means not recorded,
    is empty.

    The game's venue and weather (`stadium`, `stadium_id`, `roof`, `surface`, `temp`, `wind`) come from the
    `game` table, so a play agrees with its game after the corrections made there. `game_stadium` is excluded as a
    duplicate of `stadium`.
    """
    game_path = sql_path(staged_core_dir / "game.parquet")
    total_rows = 0
    for pbp_path in sorted((clean_dir / "pbp").glob("*.parquet")):
        season_match = re.fullmatch(r"play_by_play_(\d{4})", pbp_path.stem)
        if season_match is None:
            raise CoreBuildFailed(
                [f"{pbp_path} is not a play-by-play season file; move it out of clean/pbp/ and run build-core again"]
            )
        season = int(season_match.group(1))
        part_path = clean_dir / "pbp_participation" / f"pbp_participation_{season}.parquet"
        ftn_path = clean_dir / "ftn_charting" / f"ftn_charting_{season}.parquet"

        if part_path.exists():
            personnel_counts = ",\n".join(
                f"""CASE WHEN p.play_type IN ({_SPECIAL_TEAMS_PLAY_TYPES}) THEN NULL
                         WHEN NULLIF(trim(part.{personnel_column}), '') IS NOT NULL THEN CAST(coalesce(list_sum(list_transform(
                             regexp_extract_all(part.{personnel_column}, '(\\d+) (?:{position_words})(?:,|$)', 1),
                             lambda players: CAST(players AS INTEGER))), 0) AS INTEGER)
                    END AS {count_column}"""
                for count_column, (personnel_column, position_words) in _PERSONNEL_COUNTS.items()
            )
            on_dropback = "p.qb_dropback = 1"
            part_select = f"""
                part.offense_formation,
                part.offense_personnel,
                part.defenders_in_box,
                part.defense_personnel,
                {personnel_counts},
                CASE WHEN {on_dropback} THEN part.number_of_pass_rushers END AS number_of_pass_rushers,
                NULLIF(part.n_offense, 0) AS n_offense,
                NULLIF(part.n_defense, 0) AS n_defense,
                part.offense_players,
                part.defense_players,
                CASE WHEN {on_dropback} THEN part.ngs_air_yards END AS ngs_air_yards,
                CASE WHEN {on_dropback} THEN part.time_to_throw END AS time_to_throw,
                CASE WHEN p.play_type = 'pass' THEN part.was_pressure END AS was_pressure,
                CASE WHEN {on_dropback} THEN part.route END AS route,
                CASE WHEN p.play_type = 'pass' THEN part.defense_man_zone_type END AS defense_man_zone_type,
                CASE WHEN p.play_type = 'pass' THEN part.defense_coverage_type END AS defense_coverage_type
            """
            part_join = (
                f"LEFT JOIN read_parquet('{sql_path(part_path)}') part "
                "ON p.game_id = part.nflverse_game_id AND p.play_id = CAST(part.play_id AS DOUBLE)"
            )
        else:
            part_select = """
                CAST(NULL AS VARCHAR) AS offense_formation,
                CAST(NULL AS VARCHAR) AS offense_personnel,
                CAST(NULL AS INTEGER) AS defenders_in_box,
                CAST(NULL AS VARCHAR) AS defense_personnel,
                CAST(NULL AS INTEGER) AS offense_rb_count,
                CAST(NULL AS INTEGER) AS offense_te_count,
                CAST(NULL AS INTEGER) AS offense_wr_count,
                CAST(NULL AS INTEGER) AS defense_dl_count,
                CAST(NULL AS INTEGER) AS defense_lb_count,
                CAST(NULL AS INTEGER) AS defense_db_count,
                CAST(NULL AS INTEGER) AS number_of_pass_rushers,
                CAST(NULL AS INTEGER) AS n_offense,
                CAST(NULL AS INTEGER) AS n_defense,
                CAST(NULL AS VARCHAR) AS offense_players,
                CAST(NULL AS VARCHAR) AS defense_players,
                CAST(NULL AS DOUBLE) AS ngs_air_yards,
                CAST(NULL AS DOUBLE) AS time_to_throw,
                CAST(NULL AS BOOLEAN) AS was_pressure,
                CAST(NULL AS VARCHAR) AS route,
                CAST(NULL AS VARCHAR) AS defense_man_zone_type,
                CAST(NULL AS VARCHAR) AS defense_coverage_type
            """
            part_join = ""

        if ftn_path.exists():
            ftn_select = """
                ftn.starting_hash AS ftn_starting_hash,
                ftn.qb_location AS ftn_qb_location,
                ftn.n_offense_backfield AS ftn_n_offense_backfield,
                ftn.n_defense_box AS ftn_n_defense_box,
                ftn.is_no_huddle AS ftn_is_no_huddle,
                ftn.is_motion AS ftn_is_motion,
                ftn.is_play_action AS ftn_is_play_action,
                ftn.is_screen_pass AS ftn_is_screen_pass,
                ftn.is_rpo AS ftn_is_rpo,
                ftn.is_trick_play AS ftn_is_trick_play,
                ftn.is_qb_out_of_pocket AS ftn_is_qb_out_of_pocket,
                ftn.is_interception_worthy AS ftn_is_interception_worthy,
                ftn.is_throw_away AS ftn_is_throw_away,
                CASE WHEN p.play_type = 'pass' THEN ftn.read_thrown END AS ftn_read_thrown,
                ftn.is_catchable_ball AS ftn_is_catchable_ball,
                ftn.is_contested_ball AS ftn_is_contested_ball,
                ftn.is_created_reception AS ftn_is_created_reception,
                ftn.is_drop AS ftn_is_drop,
                ftn.is_qb_sneak AS ftn_is_qb_sneak,
                ftn.n_blitzers AS ftn_n_blitzers,
                ftn.n_pass_rushers AS ftn_n_pass_rushers,
                ftn.is_qb_fault_sack AS ftn_is_qb_fault_sack
            """
            ftn_join = (
                f"LEFT JOIN read_parquet('{sql_path(ftn_path)}') ftn "
                "ON p.game_id = ftn.nflverse_game_id AND p.play_id = CAST(ftn.nflverse_play_id AS DOUBLE)"
            )
        else:
            ftn_select = """
                CAST(NULL AS VARCHAR) AS ftn_starting_hash,
                CAST(NULL AS VARCHAR) AS ftn_qb_location,
                CAST(NULL AS INTEGER) AS ftn_n_offense_backfield,
                CAST(NULL AS INTEGER) AS ftn_n_defense_box,
                CAST(NULL AS BOOLEAN) AS ftn_is_no_huddle,
                CAST(NULL AS BOOLEAN) AS ftn_is_motion,
                CAST(NULL AS BOOLEAN) AS ftn_is_play_action,
                CAST(NULL AS BOOLEAN) AS ftn_is_screen_pass,
                CAST(NULL AS BOOLEAN) AS ftn_is_rpo,
                CAST(NULL AS BOOLEAN) AS ftn_is_trick_play,
                CAST(NULL AS BOOLEAN) AS ftn_is_qb_out_of_pocket,
                CAST(NULL AS BOOLEAN) AS ftn_is_interception_worthy,
                CAST(NULL AS BOOLEAN) AS ftn_is_throw_away,
                CAST(NULL AS VARCHAR) AS ftn_read_thrown,
                CAST(NULL AS BOOLEAN) AS ftn_is_catchable_ball,
                CAST(NULL AS BOOLEAN) AS ftn_is_contested_ball,
                CAST(NULL AS BOOLEAN) AS ftn_is_created_reception,
                CAST(NULL AS BOOLEAN) AS ftn_is_drop,
                CAST(NULL AS BOOLEAN) AS ftn_is_qb_sneak,
                CAST(NULL AS INTEGER) AS ftn_n_blitzers,
                CAST(NULL AS INTEGER) AS ftn_n_pass_rushers,
                CAST(NULL AS BOOLEAN) AS ftn_is_qb_fault_sack
            """
            ftn_join = ""

        query = f"""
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
        total_rows += _write_cleaned_text_parquet(
            connection, query, staged_core_dir / "play" / f"play_{season}.parquet"
        )
    return total_rows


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
    return _write_cleaned_text_parquet(connection, query, staged_core_dir / "player_week_availability.parquet")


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
    return _write_cleaned_text_parquet(connection, query, staged_core_dir / "depth_chart_snapshot.parquet")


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
    return _write_cleaned_text_parquet(connection, query, staged_core_dir / "depth_chart_week.parquet")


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
    return _write_cleaned_text_parquet(connection, query, staged_core_dir / "game_depth_chart.parquet")


@dataclass(frozen=True)
class CoreTableSpec:
    name: str
    key_columns: tuple[str, ...]
    build: Callable[[duckdb.DuckDBPyConnection, Path, Path], int]
    null_rate_columns: tuple[str, ...]
    partitioned: bool = False

    def parquet_glob(self, core_dir: Path) -> Path:
        return core_dir / self.name / "*.parquet" if self.partitioned else core_dir / f"{self.name}.parquet"

    def list_files(self, core_dir: Path) -> list[Path]:
        if self.partitioned:
            return sorted((core_dir / self.name).glob("*.parquet"))
        single_file = core_dir / f"{self.name}.parquet"
        return [single_file] if single_file.exists() else []


CORE_TABLE_SPECS: tuple[CoreTableSpec, ...] = (
    CoreTableSpec(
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
    CoreTableSpec(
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
    CoreTableSpec(
        name="player",
        key_columns=("gsis_id",),
        build=_build_player_table,
        null_rate_columns=("pfr_id", "espn_id", "sleeper_id", "yahoo_id", "birth_date"),
    ),
    CoreTableSpec(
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
    CoreTableSpec(
        name="play",
        key_columns=("game_id", "play_id"),
        build=_build_play_tables,
        null_rate_columns=("order_sequence", "epa", "offense_rb_count", "was_pressure", "ftn_read_thrown"),
        partitioned=True,
    ),
    CoreTableSpec(
        name="player_week_availability",
        key_columns=("season", "week", "team", "gsis_id"),
        build=_build_player_week_availability_table,
        null_rate_columns=("roster_status", "report_status", "practice_status", "injury_report_modified_utc"),
    ),
    CoreTableSpec(
        name="depth_chart_snapshot",
        key_columns=("snapshot_utc", "team", "pos_id", "pos_rank"),
        build=_build_depth_chart_snapshot_table,
        null_rate_columns=("gsis_id", "full_name", "snapshot_utc"),
    ),
    CoreTableSpec(
        name="depth_chart_week",
        key_columns=("season", "week", "game_type", "team", "gsis_id", "formation", "depth_position", "depth_rank"),
        build=_build_depth_chart_week_table,
        null_rate_columns=("game_id", "depth_position", "jersey_number"),
    ),
    CoreTableSpec(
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
    current_inputs = _hash_clean_inputs(lake)
    return sorted(
        clean_path
        for clean_path in current_inputs.keys() | core_state.clean_inputs.keys()
        if current_inputs.get(clean_path) != core_state.clean_inputs.get(clean_path)
    )


def core_was_built_by_this_code(core_state: CoreState) -> bool:
    """False when the published core tables came from other `nfl_lake` code, so a build now could publish others."""
    return core_state.code_sha256 == hash_lake_code()


def _publish_staged_core(
    lake: LakeStore, staged_core_dir: Path, core_state: CoreState, quality_report: QualityReport
) -> None:
    """Swap the staged folder in for core/ as a whole, so that core/ never holds tables from two builds.

    Windows refuses to move a folder while a file in it is open, so a core file that is open in another program
    fails the first move, before anything has changed. The previous core folder sits in `_core_backup/`, outside
    `_staging/`, until `core_state.json` is saved. If the run dies before that, the next run puts back whichever
    of the two folders `core_state.json` records (`recover_interrupted_core_publish`).
    """
    backup_dir = lake.core_backup_dir
    shutil.rmtree(backup_dir, ignore_errors=True)
    try:
        if lake.core_dir.exists():
            replace_with_retry(lake.core_dir, backup_dir)
        try:
            replace_with_retry(staged_core_dir, lake.core_dir)
        except OSError:
            if backup_dir.exists():
                replace_with_retry(backup_dir, lake.core_dir)
            raise
    except OSError as error:
        reason = error.strerror or error
        raise CoreBuildFailed(
            [f"{lake.core_dir} could not be replaced ({reason}); close any program using a core file and try again"]
        ) from error
    try:
        lake.save_core_state(core_state)
    except OSError as error:
        replace_with_retry(lake.core_dir, staged_core_dir)
        if backup_dir.exists():
            replace_with_retry(backup_dir, lake.core_dir)
        reason = error.strerror or error
        raise CoreBuildFailed(
            [f"manifest/core_state.json could not be written ({reason}); close any program using it and try again"]
        ) from error
    try:
        lake.save_quality_report(quality_report)
    except OSError as error:
        logger.warning("manifest/quality_report.json could not be written (%s)", error.strerror or error)
    shutil.rmtree(backup_dir, ignore_errors=True)


def _json_scalar(value: object) -> bool | int | float | str | None:
    """A value of a failing row as JSON can hold it: dates as text, and NaN or infinity as text too."""
    if value is None or isinstance(value, bool | int | str):
        return value
    if isinstance(value, float) and math.isfinite(value):
        return value
    return str(value)


def _aggregate_null_rates(null_rate_columns: tuple[str, ...], rows: Sequence[tuple]) -> dict[str, float]:
    total_rows = sum(int(row[1]) for row in rows)
    if total_rows <= 0:
        return {}
    return {
        col: round(sum(int(row[2 + index]) for row in rows) / total_rows, 6)
        for index, col in enumerate(null_rate_columns)
    }


def _profile_core_tables(connection: duckdb.DuckDBPyConnection, core_dir: Path) -> dict[str, TableQualityRecord]:
    profiles: dict[str, TableQualityRecord] = {}
    for spec in CORE_TABLE_SPECS:
        table_sql = f"read_parquet('{sql_path(spec.parquet_glob(core_dir))}', union_by_name=true)"
        try:
            columns = [row[0] for row in connection.sql(f"DESCRIBE SELECT * FROM {table_sql}").fetchall()]
            missing_columns = [col for col in spec.null_rate_columns if col not in columns]
            if missing_columns:
                raise CoreBuildFailed([f"core/{spec.name} is missing profiled column(s): {', '.join(missing_columns)}"])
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
            logger.warning("core/%s is not in the quality report: %s", spec.name, str(error).partition("\n")[0])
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


def _assemble_quality_report(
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
                {col: _json_scalar(val) for col, val in zip(outcome.columns, row, strict=True)}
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


def _compare_with_published(
    connection: duckdb.DuckDBPyConnection, lake: LakeStore, staged_core_dir: Path
) -> list[TableChange] | None:
    """What publishing the staged tables would change, or None when no core tables are published.

    A table that cannot be compared says so in its own entry and never stops a build: rebuilding is the remedy
    for a published file that cannot be read.
    """
    if not lake.core_dir.exists():
        return None
    diff_started = time.monotonic()
    logger.info("comparing %d core table(s) against published", len(CORE_TABLE_SPECS))
    table_changes: list[TableChange] = []
    for spec in CORE_TABLE_SPECS:
        table_started = time.monotonic()
        try:
            table_change = compare_table(
                connection,
                spec.name,
                spec.key_columns,
                spec.list_files(lake.core_dir),
                spec.list_files(staged_core_dir),
            )
        except duckdb.Error as error:
            table_change = TableChange(spec.name, not_compared=str(error).partition("\n")[0])
        logger.debug("compared core/%s in %.2fs", spec.name, time.monotonic() - table_started)
        table_changes.append(table_change)
    logger.info("compared %d core table(s) in %.1fs", len(CORE_TABLE_SPECS), time.monotonic() - diff_started)
    return table_changes


def check_clean_readiness(lake: LakeStore, *, as_of_date: date | None = None) -> CheckReport:
    """Run the clean-layer checks that a core build starts with, on the published clean files.

    Raises CoreBuildFailed when one of them fails, and CoreBuildDeferred when a recent game has not reached every
    feed yet, which is when a core build waits.
    """
    connection = _open_utc_duckdb()
    try:
        clean_checks = build_clean_readiness_checks(lake.clean_dir, as_of_date=as_of_date)
        logger.info("running %d clean readiness check(s)", len(clean_checks))
        clean_checks_started = time.monotonic()
        clean_report = run_checks(connection, clean_checks)
        logger.info(
            "clean readiness checks finished in %.1fs (%d error(s), %d warning(s))",
            time.monotonic() - clean_checks_started,
            len(clean_report.errors),
            len(clean_report.warnings),
        )
    finally:
        connection.close()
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


def build_core_tables(lake: LakeStore, *, dry_run: bool = False, as_of_date: date | None = None) -> CoreBuildSummary:
    """Build every core table into staging, run the checks, and publish only if all errors pass.

    A dry run builds and checks the same way and stops before publishing. It holds the lock while it runs,
    because it builds in the lake's staging folder.
    """
    build_started = time.monotonic()
    started_at = utc_now()
    run_id = f"core_{started_at:%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:4]}"
    staged_core_dir = lake.staging_dir / run_id / "core"

    with lake.acquire_lock():
        if not dry_run:
            recover_interrupted_core_publish(lake)
        _require_clean_inputs(lake.clean_dir)
        shutil.rmtree(lake.staging_dir, ignore_errors=True)
        try:
            clean_inputs = _hash_clean_inputs(lake)
            clean_report = check_clean_readiness(lake, as_of_date=as_of_date)
            connection = _open_utc_duckdb()
            try:
                row_counts: dict[str, int] = {}
                for index, spec in enumerate(CORE_TABLE_SPECS, start=1):
                    logger.info("building core/%s (%d/%d)", spec.name, index, len(CORE_TABLE_SPECS))
                    table_started = time.monotonic()
                    try:
                        row_counts[spec.name] = spec.build(connection, lake.clean_dir, staged_core_dir)
                    except duckdb.Error as error:
                        reason = str(error).partition("\n")[0]
                        raise CoreBuildFailed([f"core/{spec.name} could not be built: {reason}"]) from error
                    logger.info(
                        "staged core/%s (%d rows, %.1fs)",
                        spec.name,
                        row_counts[spec.name],
                        time.monotonic() - table_started,
                    )

                core_checks = build_core_validation_checks(
                    staged_core_dir,
                    lake.clean_dir,
                    lake.set_aside_dir,
                    table_keys=CORE_TABLE_KEYS,
                    connection=connection,
                )
                logger.info("running %d core check(s)", len(core_checks))
                core_checks_started = time.monotonic()
                core_report = run_checks(connection, core_checks)
                logger.info(
                    "core checks finished in %.1fs (%d error(s), %d warning(s))",
                    time.monotonic() - core_checks_started,
                    len(core_report.errors),
                    len(core_report.warnings),
                )
                table_changes = (
                    _compare_with_published(connection, lake, staged_core_dir) if core_report.passed else None
                )
                table_profiles = _profile_core_tables(connection, staged_core_dir) if core_report.passed else None
            finally:
                connection.close()

            combined_report = CheckReport(outcomes=clean_report.outcomes + core_report.outcomes)
            for warning in core_report.warnings:
                logger.warning("%s", format_check_outcome(warning))
            if not core_report.passed:
                raise CoreBuildFailed([format_check_outcome(err) for err in core_report.errors], combined_report)
            if dry_run:
                logger.info("%s dry run finished in %.1fs", run_id, time.monotonic() - build_started)
                return CoreBuildSummary(run_id, row_counts, combined_report, published=False, changes=table_changes)

            core_state = CoreState(
                run_id=run_id,
                built_at=format_utc_iso(utc_now()),
                clean_inputs=clean_inputs,
                tables={
                    spec.name: CoreTableRecord(
                        rows=row_counts[spec.name],
                        files={
                            lake.relative_posix_path(
                                lake.core_dir / staged_path.relative_to(staged_core_dir)
                            ): compute_file_sha256(staged_path)
                            for staged_path in spec.list_files(staged_core_dir)
                        },
                    )
                    for spec in CORE_TABLE_SPECS
                },
                code_sha256=hash_lake_code(),
            )
            quality_report = _assemble_quality_report(run_id, combined_report, table_profiles or {}, table_changes)
            _publish_staged_core(lake, staged_core_dir, core_state, quality_report)
            logger.info("%s published core tables in %.1fs", run_id, time.monotonic() - build_started)
            return CoreBuildSummary(run_id, row_counts, combined_report, published=True, changes=table_changes)
        finally:
            shutil.rmtree(lake.staging_dir, ignore_errors=True)


def core_needs_rebuild(lake: LakeStore) -> str | None:
    """Return a short reason why `data/core/` needs rebuilding, or None when it is intact and current."""
    damage = find_core_damage(lake)
    if damage is not None:
        return damage
    core_state = lake.load_core_state()
    if core_state is None:
        return "core tables have not been built yet"
    changed_inputs = list_changed_clean_inputs(lake, core_state)
    if changed_inputs:
        return f"{len(changed_inputs)} clean input file(s) changed"
    if not core_was_built_by_this_code(core_state):
        return "core was built by other nfl_lake code"
    return None


def find_core_damage(lake: LakeStore) -> str | None:
    """Return a short reason when `data/core/` is not the files `core_state.json` records, or None when it is.

    A core that is only behind the clean layer, or was never built, is not damaged: its readers get what was
    published. A missing or changed file is damage, and waiting for a later build does not make it harmless.
    """
    if not lake.core_dir.exists() and lake.core_backup_dir.exists():
        return "an interrupted core swap needs recovery"
    try:
        core_state = lake.load_core_state()
    except ValueError:
        return "manifest/core_state.json is damaged"
    if core_state is None:
        return None
    expected_root_files = {
        lake.relative_posix_path(lake.core_dir / f"{spec.name}.parquet")
        for spec in CORE_TABLE_SPECS
        if not spec.partitioned
    }
    if lake.core_dir.exists():
        for root_parquet in sorted(lake.core_dir.glob("*.parquet")):
            if lake.relative_posix_path(root_parquet) not in expected_root_files:
                return f"untracked core file {root_parquet.name}"
    for spec in CORE_TABLE_SPECS:
        table_record = core_state.tables.get(spec.name)
        if table_record is None or not table_record.files:
            return f"core/{spec.name} is missing from core_state.json"
        if spec.partitioned and (lake.core_dir / spec.name).exists():
            actual_partition_files = {lake.relative_posix_path(path) for path in spec.list_files(lake.core_dir)}
            if actual_partition_files - set(table_record.files):
                return f"untracked core/{spec.name} file on disk"
        for rel_path, expected_sha256 in sorted(table_record.files.items()):
            file_path = lake.root_dir / rel_path
            try:
                actual_sha256 = compute_file_sha256(file_path)
            except OSError:
                return f"{rel_path} is missing or unreadable"
            if actual_sha256 != expected_sha256:
                return f"{rel_path} does not match its recorded checksum"
    return None


def verify_core_tables(lake: LakeStore, *, deep: bool = False) -> tuple[int, list[str]]:
    """Verify published `data/core/` tables against `core_state.json`, the clean layer and the core checks."""
    core_state = lake.load_core_state()
    if core_state is None:
        if any(lake.core_dir.rglob("*.parquet")):
            return 0, ["core/ holds files that manifest/core_state.json does not record; run build-core"]
        return 0, []
    errors: list[str] = []
    checked_files = 0
    expected_root_files = {
        lake.relative_posix_path(lake.core_dir / f"{spec.name}.parquet")
        for spec in CORE_TABLE_SPECS
        if not spec.partitioned
    }
    if lake.core_dir.exists():
        for root_parquet in sorted(lake.core_dir.glob("*.parquet")):
            rel_root_path = lake.relative_posix_path(root_parquet)
            if rel_root_path not in expected_root_files:
                errors.append(f"{rel_root_path}: untracked core file on disk; run build-core to clean up")
    for spec in CORE_TABLE_SPECS:
        table_record = core_state.tables.get(spec.name)
        if table_record is None or not table_record.files:
            errors.append(f"core/{spec.name}: no files recorded in manifest/core_state.json; run build-core")
            continue
        if spec.partitioned and (lake.core_dir / spec.name).exists():
            actual_partition_files = {lake.relative_posix_path(path) for path in spec.list_files(lake.core_dir)}
            for extra_path in sorted(actual_partition_files - set(table_record.files)):
                errors.append(f"{extra_path}: untracked core file on disk; run build-core to clean up")
        for rel_path, expected_sha256 in sorted(table_record.files.items()):
            checked_files += 1
            file_path = lake.root_dir / rel_path
            if not file_path.exists():
                errors.append(f"{rel_path}: core file is missing; run build-core to rebuild it")
            elif deep:
                try:
                    actual_sha256 = compute_file_sha256(file_path)
                except OSError as error:
                    errors.append(f"{rel_path}: core file cannot be read ({type(error).__name__}); run build-core")
                else:
                    if actual_sha256 != expected_sha256:
                        errors.append(
                            f"{rel_path}: core file no longer matches its recorded checksum; run build-core to rebuild it"
                        )
    if errors:
        return checked_files, errors

    connection = _open_utc_duckdb()
    try:
        for spec in CORE_TABLE_SPECS:
            recorded_rows = core_state.tables[spec.name].rows
            try:
                actual_rows = int(
                    connection.sql(
                        f"SELECT count(*) FROM read_parquet('{sql_path(spec.parquet_glob(lake.core_dir))}')"
                    ).fetchall()[0][0]
                )
            except duckdb.Error as error:
                errors.append(f"core/{spec.name}: core parquet cannot be read ({error}); run build-core")
                continue
            if actual_rows != recorded_rows:
                errors.append(f"core/{spec.name}: has {actual_rows} rows, recorded {recorded_rows}; run build-core")
        if errors:
            return checked_files, errors
        changed_inputs = list_changed_clean_inputs(lake, core_state)
        if changed_inputs:
            stale_core = (
                f"core was built at {core_state.built_at} from an earlier clean layer: {len(changed_inputs)} clean "
                f"file(s) have changed since, such as {changed_inputs[0]}; run build-core"
            )
            return checked_files, [stale_core]
        report = run_checks(
            connection,
            build_clean_readiness_checks(lake.clean_dir)
            + build_core_validation_checks(
                lake.core_dir, lake.clean_dir, lake.set_aside_dir, table_keys=CORE_TABLE_KEYS, connection=connection
            ),
        )
    finally:
        connection.close()
    return checked_files, [format_check_outcome(outcome) for outcome in report.errors]
