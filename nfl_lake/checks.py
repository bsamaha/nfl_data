"""The DuckDB check runner, and the checks on the clean layer and the core tables that gate a publish.

Every check is a DuckDB SQL query that returns failing rows (0 rows = pass). Hard rules (`error`) block
publishing; soft rules (`warn`) report anomalies without blocking the build. Rules and thresholds come from
`docs/DATA_VERIFICATION.md`, measured on the full 1999-2026 nflverse lake.
"""

from __future__ import annotations

import logging
import re
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Literal

import duckdb

from .draftkings import (
    DEFAULT_DRAFTKINGS_PATH,
    dst_points_sql,
    kicker_points_sql,
    load_draftkings_rules,
    offense_points_sql,
)
from .sql import (
    NFL_FRANCHISE_CODES,
    NGS_WEEK_AS_SCHEDULE_WEEK,
    STRICT_MIN_SEASON,
    TEMPERATURE_IN_WEATHER_TEXT,
    WIND_IN_WEATHER_TEXT,
    depth_chart_slot_sql,
    normalize_franchise_code_sql,
    snap_counts_with_player_sql,
    sql_path,
)

logger = logging.getLogger("nfl_lake")
CheckSeverity = Literal["error", "warn"]

_TEAM_SQL_LIST = ", ".join(f"'{code}'" for code in NFL_FRANCHISE_CODES)
_HISTORICAL_PLAYLESS_GAMES = "'1999_01_BAL_STL', '2000_03_SD_KC', '2000_06_BUF_MIA'"
# Upstream merges both teams of 16 Jacksonville home games (2001-2002) into the visitor's row and double-counts rushing TDs in 2011_13_DET_NO (section 2.13 of docs/DATA_VERIFICATION.md).
_GAMES_WHOSE_BOX_SCORES_DO_NOT_ADD_UP = (
    _HISTORICAL_PLAYLESS_GAMES
    + ", '2001_01_PIT_JAX', '2001_02_TEN_JAX', '2001_03_CLE_JAX', '2001_06_BUF_JAX', '2001_09_CIN_JAX'"
    + ", '2001_11_BAL_JAX', '2001_12_GB_JAX', '2001_16_KC_JAX', '2002_01_IND_JAX', '2002_04_NYJ_JAX'"
    + ", '2002_05_PHI_JAX', '2002_08_HOU_JAX', '2002_10_WAS_JAX', '2002_13_PIT_JAX', '2002_14_CLE_JAX'"
    + ", '2002_16_TEN_JAX', '2011_13_DET_NO'"
)
# Seasons where upstream participation lists hold other than 11 players on hundreds of plays (section 2.11 of docs/DATA_VERIFICATION.md).
_SEASONS_WITH_PARTICIPATION_COUNTS_OFF = "2016, 2018, 2019"
# No in-season FTN pull of a game came later than 52.5 days after its kickoff (section 2.20 of docs/DATA_VERIFICATION.md).
_DAYS_FTN_MAY_TAKE_TO_CHART_A_GAME = 60
_SAMPLE_ROW_LIMIT = 5


@dataclass(frozen=True)
class DataCheck:
    name: str
    severity: CheckSeverity
    description: str
    query: str


@dataclass(frozen=True)
class CheckOutcome:
    name: str
    severity: CheckSeverity
    description: str
    failure_count: int
    columns: list[str]
    sample_rows: list[tuple]
    query_error: str | None = None


@dataclass(frozen=True)
class CheckReport:
    outcomes: list[CheckOutcome]

    @property
    def errors(self) -> list[CheckOutcome]:
        """Hard checks that found failing rows, and checks of either severity that could not be run."""
        return [
            outcome
            for outcome in self.outcomes
            if outcome.query_error or (outcome.severity == "error" and outcome.failure_count > 0)
        ]

    @property
    def warnings(self) -> list[CheckOutcome]:
        return [
            outcome
            for outcome in self.outcomes
            if not outcome.query_error and outcome.severity == "warn" and outcome.failure_count > 0
        ]

    @property
    def passed(self) -> bool:
        return not self.errors


def run_checks(connection: duckdb.DuckDBPyConnection, checks: Sequence[DataCheck]) -> CheckReport:
    """Execute every check query and capture failing row counts plus a few sample rows.

    A query that cannot be run (a file it reads is unreadable or has lost a column) is recorded on its outcome and
    the remaining checks still run.
    """
    outcomes: list[CheckOutcome] = []
    for check in checks:
        check_started = time.monotonic()
        try:
            relation = connection.sql(check.query)
            failing_rows = relation.fetchall()
            columns = list(relation.columns)
            query_error = None
        except duckdb.Error as error:
            failing_rows, columns, query_error = [], [], str(error).partition("\n")[0]
        logger.debug(
            "check %s (%s) finished in %.2fs (%d failing)",
            check.name,
            check.severity,
            time.monotonic() - check_started,
            len(failing_rows),
        )
        outcomes.append(
            CheckOutcome(
                name=check.name,
                severity=check.severity,
                description=check.description,
                failure_count=len(failing_rows),
                columns=columns,
                sample_rows=failing_rows[:_SAMPLE_ROW_LIMIT],
                query_error=query_error,
            )
        )
    return CheckReport(outcomes=outcomes)


def format_check_outcome(outcome: CheckOutcome) -> str:
    """Format one failing or warning CheckOutcome with its sample rows."""
    if outcome.query_error:
        return f"{outcome.name} could not be run: {outcome.query_error}"
    samples = "; ".join(
        ", ".join(f"{col}={val!r}" for col, val in zip(outcome.columns, row, strict=True))
        for row in outcome.sample_rows
    )
    return f"{outcome.name} ({outcome.failure_count} failing): {outcome.description} [{samples}]"


def build_clean_readiness_checks(clean_dir: Path, *, as_of_date: date | None = None) -> list[DataCheck]:
    """Readiness checks across the datasets in `data/clean/`."""
    today = as_of_date or datetime.now(UTC).date()
    cutoff_sql = (today - timedelta(days=2)).isoformat()
    ftn_cutoff_sql = (today - timedelta(days=_DAYS_FTN_MAY_TAKE_TO_CHART_A_GAME)).isoformat()
    sched = sql_path(clean_dir / "schedules" / "games.parquet")
    pbp = sql_path(clean_dir / "pbp" / "*.parquet")
    player_stats = sql_path(clean_dir / "stats_player_week" / "*.parquet")
    team_stats = sql_path(clean_dir / "stats_team_week" / "*.parquet")
    snaps = sql_path(clean_dir / "snap_counts" / "*.parquet")
    participation = sql_path(clean_dir / "pbp_participation" / "*.parquet")
    ftn = sql_path(clean_dir / "ftn_charting" / "*.parquet")
    pfr_pass = sql_path(clean_dir / "pfr_week_pass" / "*.parquet")
    pfr_rush = sql_path(clean_dir / "pfr_week_rush" / "*.parquet")
    pfr_rec = sql_path(clean_dir / "pfr_week_rec" / "*.parquet")
    pfr_def = sql_path(clean_dir / "pfr_week_def" / "*.parquet")
    expected_points = sql_path(clean_dir / "expected_fantasy_points_week" / "*.parquet")

    checks = [
        DataCheck(
            name="clean_reg_game_counts",
            severity="error",
            description="Completed seasons match expected NFL regular-season game counts (248 / 256 / 272; 271 in 2022)",
            query=f"""
                WITH season_counts AS (
                    SELECT season,
                           count(*) FILTER (WHERE game_type = 'REG') AS reg_total,
                           count(*) FILTER (WHERE game_type = 'REG' AND home_score IS NOT NULL) AS reg_played,
                           max(season) OVER () AS latest_season
                    FROM read_parquet('{sched}')
                    GROUP BY season
                )
                SELECT season, reg_played, reg_total
                FROM season_counts
                WHERE season < latest_season
                  AND (
                      reg_played != reg_total
                      OR reg_total != CASE
                          WHEN season <= 2001 THEN 248
                          WHEN season <= 2020 THEN 256
                          WHEN season = 2022 THEN 271
                          ELSE 272
                      END
                  )
            """,
        ),
        DataCheck(
            name="clean_no_orphan_game_ids",
            severity="error",
            description="Every game_id in pbp, stats_player_week, stats_team_week, snap_counts, and pfr_week_* exists in schedules",
            query=f"""
                WITH all_game_ids AS (
                    SELECT 'pbp' AS source, game_id FROM read_parquet('{pbp}')
                    UNION
                    SELECT 'stats_player_week' AS source, game_id FROM read_parquet('{player_stats}')
                    UNION
                    SELECT 'stats_team_week' AS source, game_id FROM read_parquet('{team_stats}')
                    UNION
                    SELECT 'snap_counts' AS source, game_id FROM read_parquet('{snaps}')
                    UNION
                    SELECT 'pfr_week_pass' AS source, game_id FROM read_parquet('{pfr_pass}')
                    UNION
                    SELECT 'pfr_week_rush' AS source, game_id FROM read_parquet('{pfr_rush}')
                    UNION
                    SELECT 'pfr_week_rec' AS source, game_id FROM read_parquet('{pfr_rec}')
                    UNION
                    SELECT 'pfr_week_def' AS source, game_id FROM read_parquet('{pfr_def}')
                )
                SELECT all_game_ids.source, all_game_ids.game_id
                FROM all_game_ids
                LEFT JOIN read_parquet('{sched}') g USING (game_id)
                WHERE g.game_id IS NULL
            """,
        ),
        DataCheck(
            name="clean_played_games_in_core_feeds",
            severity="error",
            description="Every played game from before the latest season, or played more than two days before today's UTC date, appears in pbp, stats_player_week, stats_team_week, and snap_counts (2013+)",
            query=f"""
                WITH played AS (
                    SELECT game_id, season, CAST(gameday AS DATE) AS gameday,
                           max(season) OVER () AS latest_season
                    FROM read_parquet('{sched}')
                    WHERE home_score IS NOT NULL
                ),
                pbp_games AS (SELECT DISTINCT game_id FROM read_parquet('{pbp}')),
                player_games AS (SELECT DISTINCT game_id FROM read_parquet('{player_stats}')),
                team_games AS (SELECT DISTINCT game_id FROM read_parquet('{team_stats}')),
                snap_games AS (SELECT DISTINCT game_id FROM read_parquet('{snaps}')),
                missing AS (
                    SELECT 'pbp' AS missing_from, p.game_id, p.season, p.gameday, p.latest_season
                    FROM played p LEFT JOIN pbp_games x USING (game_id)
                    WHERE x.game_id IS NULL AND p.game_id NOT IN ({_HISTORICAL_PLAYLESS_GAMES})
                    UNION ALL
                    SELECT 'stats_player_week', p.game_id, p.season, p.gameday, p.latest_season
                    FROM played p LEFT JOIN player_games x USING (game_id)
                    WHERE x.game_id IS NULL AND p.game_id NOT IN ({_HISTORICAL_PLAYLESS_GAMES})
                    UNION ALL
                    SELECT 'stats_team_week', p.game_id, p.season, p.gameday, p.latest_season
                    FROM played p LEFT JOIN team_games x USING (game_id)
                    WHERE x.game_id IS NULL AND p.game_id NOT IN ({_HISTORICAL_PLAYLESS_GAMES})
                    UNION ALL
                    SELECT 'snap_counts', p.game_id, p.season, p.gameday, p.latest_season
                    FROM played p LEFT JOIN snap_games x USING (game_id)
                    WHERE p.season >= 2013 AND x.game_id IS NULL
                )
                SELECT missing_from, game_id
                FROM missing
                WHERE season < latest_season OR gameday < DATE '{cutoff_sql}'
            """,
        ),
        DataCheck(
            name="clean_played_games_in_core_feeds_recent_lag",
            severity="warn",
            description="Latest-season games played today or on the two days before (UTC dates) that are still missing from pbp, stats_player_week, stats_team_week or snap_counts",
            query=f"""
                WITH played AS (
                    SELECT game_id, season, CAST(gameday AS DATE) AS gameday,
                           max(season) OVER () AS latest_season
                    FROM read_parquet('{sched}')
                    WHERE home_score IS NOT NULL
                ),
                pbp_games AS (SELECT DISTINCT game_id FROM read_parquet('{pbp}')),
                player_games AS (SELECT DISTINCT game_id FROM read_parquet('{player_stats}')),
                team_games AS (SELECT DISTINCT game_id FROM read_parquet('{team_stats}')),
                snap_games AS (SELECT DISTINCT game_id FROM read_parquet('{snaps}')),
                missing AS (
                    SELECT 'pbp' AS missing_from, p.game_id, p.season, p.gameday, p.latest_season
                    FROM played p LEFT JOIN pbp_games x USING (game_id)
                    WHERE x.game_id IS NULL AND p.game_id NOT IN ({_HISTORICAL_PLAYLESS_GAMES})
                    UNION ALL
                    SELECT 'stats_player_week', p.game_id, p.season, p.gameday, p.latest_season
                    FROM played p LEFT JOIN player_games x USING (game_id)
                    WHERE x.game_id IS NULL AND p.game_id NOT IN ({_HISTORICAL_PLAYLESS_GAMES})
                    UNION ALL
                    SELECT 'stats_team_week', p.game_id, p.season, p.gameday, p.latest_season
                    FROM played p LEFT JOIN team_games x USING (game_id)
                    WHERE x.game_id IS NULL AND p.game_id NOT IN ({_HISTORICAL_PLAYLESS_GAMES})
                    UNION ALL
                    SELECT 'snap_counts', p.game_id, p.season, p.gameday, p.latest_season
                    FROM played p LEFT JOIN snap_games x USING (game_id)
                    WHERE p.season >= 2013 AND x.game_id IS NULL
                )
                SELECT missing_from, game_id, gameday
                FROM missing
                WHERE season = latest_season AND gameday >= DATE '{cutoff_sql}'
            """,
        ),
    ]

    if any((clean_dir / "pbp_participation").glob("*.parquet")):
        checks.append(
            DataCheck(
                name="clean_participation_no_orphan_game_ids",
                severity="error",
                description="Every nflverse_game_id in pbp_participation exists in schedules",
                query=f"""
                    SELECT DISTINCT src.nflverse_game_id AS game_id
                    FROM read_parquet('{participation}', union_by_name=true) src
                    LEFT JOIN read_parquet('{sched}') g ON src.nflverse_game_id = g.game_id
                    WHERE g.game_id IS NULL
                """,
            )
        )

    if any((clean_dir / "ftn_charting").glob("*.parquet")):
        checks.append(
            DataCheck(
                name="clean_ftn_no_orphan_game_ids",
                severity="error",
                description="Every nflverse_game_id in ftn_charting exists in schedules",
                query=f"""
                    SELECT DISTINCT src.nflverse_game_id AS game_id
                    FROM read_parquet('{ftn}') src
                    LEFT JOIN read_parquet('{sched}') g ON src.nflverse_game_id = g.game_id
                    WHERE g.game_id IS NULL
                """,
            )
        )
        uncharted_games = f"""
            SELECT played.game_id, played.season, played.week, CAST(played.gameday AS DATE) AS gameday
            FROM read_parquet('{sched}') played
            LEFT JOIN (SELECT DISTINCT nflverse_game_id AS game_id FROM read_parquet('{ftn}')) charted USING (game_id)
            WHERE played.season >= 2022 AND played.home_score IS NOT NULL AND charted.game_id IS NULL
        """
        checks.append(
            DataCheck(
                name="clean_ftn_covers_played_games",
                severity="error",
                description=f"Every game since 2022 played more than {_DAYS_FTN_MAY_TAKE_TO_CHART_A_GAME} days before the core build (UTC dates) is in ftn_charting",
                query=f"""
                    SELECT game_id, season, week, gameday
                    FROM ({uncharted_games})
                    WHERE gameday < DATE '{ftn_cutoff_sql}'
                    ORDER BY season, week, game_id
                """,
            )
        )
        checks.append(
            DataCheck(
                name="clean_ftn_in_season_lag",
                severity="warn",
                description=f"Games since 2022 played on the day of the core build or the {_DAYS_FTN_MAY_TAKE_TO_CHART_A_GAME} days before (UTC dates) that ftn_charting does not have yet",
                query=f"""
                    SELECT game_id, season, week, gameday
                    FROM ({uncharted_games})
                    WHERE gameday >= DATE '{ftn_cutoff_sql}'
                    ORDER BY season, week, game_id
                """,
            )
        )

    if any((clean_dir / "expected_fantasy_points_week").glob("*.parquet")):
        checks.append(
            DataCheck(
                name="clean_expected_points_in_season_lag",
                severity="warn",
                description="Played games since 2016 not yet in expected_fantasy_points_week",
                query=f"""
                    SELECT g.game_id, g.season, g.week
                    FROM read_parquet('{sched}') g
                    LEFT JOIN (SELECT DISTINCT game_id FROM read_parquet('{expected_points}', union_by_name=true)) e
                        USING (game_id)
                    WHERE g.season >= 2016 AND g.home_score IS NOT NULL AND e.game_id IS NULL
                    ORDER BY g.season, g.week, g.game_id
                """,
            )
        )

    if any((clean_dir / "pfr_week_pass").glob("*.parquet")):
        checks.append(
            DataCheck(
                name="clean_pfr_in_season_lag",
                severity="warn",
                description="Played games since 2018 not yet published in pfr_week_pass",
                query=f"""
                    SELECT g.game_id, g.season, g.week
                    FROM read_parquet('{sched}') g
                    LEFT JOIN (SELECT DISTINCT game_id FROM read_parquet('{pfr_pass}')) p USING (game_id)
                    WHERE g.season >= 2018 AND g.home_score IS NOT NULL AND p.game_id IS NULL
                    ORDER BY g.season, g.week, g.game_id
                """,
            )
        )

    return checks


_PLAYER_GAME_BASELINE_FLOAT_COLUMNS = (
    "target_share",
    "air_yards_share",
    "wopr",
    "offense_pct",
    "defense_pct",
    "st_pct",
    "expected_total_fantasy_points",
    "expected_receptions",
    "ngs_pass_cpoe",
    "ngs_rush_ryoe",
    "ngs_rec_avg_separation",
)
_PLAY_BASELINE_FLOAT_COLUMNS = ("epa", "wpa", "xpass", "air_yards", "cp", "cpoe")
_FTN_CHARTED_PLAY_TYPES = "'pass', 'run', 'punt', 'field_goal', 'kickoff', 'extra_point', 'qb_kneel', 'qb_spike'"
_DK_OFFENSE_ANCHORS = (
    ("anchor_1_carr_dk", "2015_01_CIN_OAK", "00-0031280", 3.24, 3.24),
    ("anchor_1_dalton_dk", "2015_01_CIN_OAK", "00-0027973", 18.86, 18.86),
    ("anchor_3_adams_wk3_dk", "2024_03_CAR_LV", "00-0031381", 8.0, 8.0),
    ("anchor_3_adams_wk7_dk", "2024_07_NYJ_PIT", "00-0031381", 6.0, 6.0),
    ("anchor_3_adams_wk15_dk", "2024_15_NYJ_JAX", "00-0031381", 42.8, 45.8),
    ("anchor_4_mahomes_dk", "2023_22_SF_KC", "00-0033873", 25.92, 29.92),
    ("anchor_6_winston_dk", "2024_13_CLE_DEN", "00-0031503", 32.98, 38.98),
    ("anchor_7_barkley_dk", "2024_09_JAX_PHI", "00-0034844", 32.9, 36.9),
    ("anchor_10_otton_dk", "2025_03_NYJ_TB", "00-0038129", 0.0, 0.0),
)
_DK_DST_ANCHORS = (
    ("anchor_8_den_dst_dk", "2024_13_CLE_DEN", "DEN", 20.0),
    ("anchor_8_cle_dst_dk", "2024_13_CLE_DEN", "CLE", 3.0),
)


def _describe_parquet_columns(
    connection: duckdb.DuckDBPyConnection | None, parquet_glob: str, *, union_by_name: bool = False
) -> dict[str, str] | None:
    read_options = ", union_by_name=true" if union_by_name else ""
    describe_sql = f"DESCRIBE SELECT * FROM read_parquet('{parquet_glob}'{read_options})"
    own_connection = connection is None
    active_connection = duckdb.connect(":memory:") if own_connection else connection
    try:
        rows = active_connection.sql(describe_sql).fetchall()
    except duckdb.Error:
        return None
    finally:
        if own_connection:
            active_connection.close()
    return {row[0]: row[1] for row in rows}


def _float_columns_for_parquet(columns: Mapping[str, str] | None, fallback_columns: Sequence[str]) -> list[str]:
    if columns is None:
        return list(fallback_columns)
    float_columns = [name for name, col_type in columns.items() if col_type in ("FLOAT", "DOUBLE")]
    return float_columns if float_columns else list(fallback_columns)


def _nonfinite_where_sql(columns: Sequence[str]) -> str:
    return "\n                   OR ".join(f'("{col}" IS NOT NULL AND NOT isfinite("{col}"))' for col in columns)


def build_core_validation_checks(
    core_dir: Path,
    clean_dir: Path,
    set_aside_dir: Path,
    table_keys: Mapping[str, Sequence[str]],
    *,
    connection: duckdb.DuckDBPyConnection | None = None,
) -> list[DataCheck]:
    """The checks a core build must pass, run against staged or published `core/` tables.

    `set_aside_dir` holds the rows ingest set aside, which some checks count with the core tables.
    """
    game = sql_path(core_dir / "game.parquet")
    team_game = sql_path(core_dir / "team_game.parquet")
    player = sql_path(core_dir / "player.parquet")
    player_game = sql_path(core_dir / "player_game.parquet")
    play = sql_path(core_dir / "play" / "*.parquet")
    player_week_availability = sql_path(core_dir / "player_week_availability.parquet")
    depth = sql_path(core_dir / "depth_chart_snapshot.parquet")
    depth_week = sql_path(core_dir / "depth_chart_week.parquet")
    game_depth = sql_path(core_dir / "game_depth_chart.parquet")
    table_paths = {
        "game": game,
        "team_game": team_game,
        "player": player,
        "player_game": player_game,
        "play": play,
        "player_week_availability": player_week_availability,
        "depth_chart_snapshot": depth,
        "depth_chart_week": depth_week,
        "game_depth_chart": game_depth,
    }
    if set(table_keys) != set(table_paths):
        raise ValueError(f"table_keys {sorted(table_keys)} does not match {sorted(table_paths)}")

    clean_schedules = sql_path(clean_dir / "schedules" / "games.parquet")
    clean_players = sql_path(clean_dir / "players" / "players.parquet")
    clean_depth = sql_path(clean_dir / "depth_charts_snapshot" / "*.parquet")
    clean_depth_week = sql_path(clean_dir / "depth_charts_week" / "*.parquet")
    clean_pbp = sql_path(clean_dir / "pbp" / "*.parquet")
    clean_player_stats = sql_path(clean_dir / "stats_player_week" / "*.parquet")
    clean_snaps = sql_path(clean_dir / "snap_counts" / "*.parquet")
    clean_ftn = sql_path(clean_dir / "ftn_charting" / "*.parquet")
    clean_ngs_pass = sql_path(clean_dir / "ngs_passing" / "ngs_passing.parquet")
    clean_ngs_rush = sql_path(clean_dir / "ngs_rushing" / "ngs_rushing.parquet")
    clean_ngs_rec = sql_path(clean_dir / "ngs_receiving" / "ngs_receiving.parquet")
    player_game_columns = _describe_parquet_columns(connection, player_game)
    player_game_float_columns = _float_columns_for_parquet(player_game_columns, _PLAYER_GAME_BASELINE_FLOAT_COLUMNS)
    play_columns = _describe_parquet_columns(connection, play, union_by_name=True)
    play_float_columns = _float_columns_for_parquet(play_columns, _PLAY_BASELINE_FLOAT_COLUMNS)
    participation_seasons = sorted(
        int(match.group(1))
        for path in (clean_dir / "pbp_participation").glob("*.parquet")
        if (match := re.fullmatch(r"pbp_participation_(\d{4})", path.stem)) is not None
    )
    participation_seasons_sql = ", ".join(str(season) for season in participation_seasons)
    has_expected_points = any((clean_dir / "expected_fantasy_points_week").glob("*.parquet"))
    expected_points_coverage_sql = (
        "\n                       OR count(pg.expected_total_fantasy_points) < 0.15 * count(*)"
        if has_expected_points
        else ""
    )

    checks = [
        DataCheck(
            name="core_keys_unique",
            severity="error",
            description="Primary keys are unique and non-null on every core table",
            query=" UNION ALL ".join(
                f"""
                SELECT '{table_name}' AS table_name,
                       count(*) - count(DISTINCT ({", ".join(key_columns)})) AS dups,
                       count(*) FILTER (WHERE {" OR ".join(f"{column} IS NULL" for column in key_columns)}) AS nulls
                FROM read_parquet('{table_paths[table_name]}')
                HAVING dups > 0 OR nulls > 0
                """
                for table_name, key_columns in table_keys.items()
            ),
        ),
        DataCheck(
            name="core_zero_join_fanout",
            severity="error",
            description="Core tables hold exactly the rows of their sources (zero fan-out or accidental row drops)",
            query=f"""
                WITH row_counts AS (
                    SELECT 'game' AS table_name,
                           (SELECT count(*) FROM read_parquet('{game}')) AS core_rows,
                           (SELECT count(*) FROM read_parquet('{clean_schedules}')) AS source_rows
                    UNION ALL
                    SELECT 'player',
                           (SELECT count(*) FROM read_parquet('{player}')),
                           (SELECT count(*) FROM read_parquet('{clean_players}'))
                    UNION ALL
                    SELECT 'player_game_stat_lines',
                           (SELECT count(*) FROM read_parquet('{player_game}') WHERE has_stat_line),
                           (SELECT count(*) FROM read_parquet('{clean_player_stats}'))
                    UNION ALL
                    -- every stat line, plus every snap_counts row whose player can be named and has no stat line there
                    SELECT 'player_game',
                           (SELECT count(*) FROM read_parquet('{player_game}')),
                           (SELECT count(*) FROM (
                                SELECT game_id, player_id FROM read_parquet('{clean_player_stats}')
                                UNION
                                SELECT game_id, player_id FROM ({snap_counts_with_player_sql(clean_dir, core_dir)})
                                WHERE player_id IS NOT NULL
                           ))
                    UNION ALL
                    SELECT 'play',
                           (SELECT count(*) FROM read_parquet('{play}')),
                           (SELECT count(*) FROM read_parquet('{clean_pbp}'))
                    UNION ALL
                    SELECT 'depth_chart_snapshot',
                           (SELECT count(*) FROM read_parquet('{depth}')),
                           (SELECT count(*) FROM read_parquet('{clean_depth}'))
                    UNION ALL
                    -- a player listed twice in one slot at one depth, once with no slot named, has one row
                    SELECT 'depth_chart_week',
                           (SELECT count(*) FROM read_parquet('{depth_week}')),
                           (SELECT count(*) FROM (
                                SELECT DISTINCT season, week, game_type, club_code, gsis_id, formation, depth_team,
                                       {depth_chart_slot_sql("depth_position", "position")}
                                FROM read_parquet('{clean_depth_week}')
                           ))
                    UNION ALL
                    SELECT 'team_game_strict_era',
                           (SELECT count(*) FROM read_parquet('{team_game}') WHERE season >= {STRICT_MIN_SEASON}),
                           2 * (SELECT count(*) FROM read_parquet('{game}') WHERE season >= {STRICT_MIN_SEASON} AND home_score IS NOT NULL)
                )
                SELECT table_name, core_rows, source_rows FROM row_counts WHERE core_rows != source_rows
            """,
        ),
        # Upstream gives a few PFR ids to an older player of the same name (section 2.8 of docs/DATA_VERIFICATION.md).
        DataCheck(
            name="core_one_game_per_player_week",
            severity="error",
            description="No player has player_game rows in two games of the same week",
            query=f"""
                SELECT season, week, gsis_id, list(game_id ORDER BY game_id) AS game_ids
                FROM read_parquet('{player_game}')
                GROUP BY season, week, gsis_id
                HAVING count(*) > 1
            """,
        ),
        DataCheck(
            name="core_passers_are_quarterbacks_on_the_roster",
            severity="error",
            description=f"For {STRICT_MIN_SEASON}+, at least 99% of player_game rows with 10 or more pass attempts have roster_position QB",
            query=f"""
                SELECT count(*) AS passer_rows,
                       count(*) FILTER (WHERE roster_position IS DISTINCT FROM 'QB') AS not_quarterback_on_roster
                FROM read_parquet('{player_game}')
                WHERE season >= {STRICT_MIN_SEASON} AND attempts >= 10
                HAVING count(*) FILTER (WHERE roster_position IS DISTINCT FROM 'QB') > 0.01 * count(*)
            """,
        ),
        # Upstream calls a player's position today and his position that week both `position`; they differ on 53% of
        # rows (Section 2.9 of docs/DATA_VERIFICATION.md).
        DataCheck(
            name="core_player_labels_agree_across_tables",
            severity="error",
            description="player_game's full_name and career_position are player's, and its roster_position is player_week_availability's, on at least 99% of rows",
            query=f"""
                WITH players_on_the_weekly_roster AS (
                    SELECT season, week, team, gsis_id, roster_position
                    FROM read_parquet('{player_week_availability}')
                    WHERE roster_status IS NOT NULL
                )
                SELECT label, rows_compared, rows_differing
                FROM (
                    SELECT 'full_name against player' AS label, count(*) AS rows_compared,
                           count(*) FILTER (WHERE pg.full_name IS DISTINCT FROM p.full_name) AS rows_differing
                    FROM read_parquet('{player_game}') pg JOIN read_parquet('{player}') p USING (gsis_id)
                    UNION ALL
                    SELECT 'career_position against player', count(*),
                           count(*) FILTER (WHERE pg.career_position IS DISTINCT FROM p.career_position)
                    FROM read_parquet('{player_game}') pg JOIN read_parquet('{player}') p USING (gsis_id)
                    UNION ALL
                    SELECT 'roster_position against player_week_availability', count(*),
                           count(*) FILTER (WHERE pg.roster_position IS DISTINCT FROM a.roster_position)
                    FROM read_parquet('{player_game}') pg
                    JOIN players_on_the_weekly_roster a USING (season, week, team, gsis_id)
                )
                WHERE rows_differing > 0.01 * rows_compared
            """,
        ),
        DataCheck(
            name="core_snap_count_position_agrees_with_the_roster",
            severity="error",
            description=(
                "On rows with snap counts, snap_count_position names the roster's QB, RB, WR or TE (FB and HB as RB) on "
                "at least 95% of those rows in each season with 100 or more, and where career_position, the position "
                "today, names another one, it names the roster's more often than career_position's in each season with "
                f"10 or more such rows. From {STRICT_MIN_SEASON} the roster is that week's; before, it is the player's "
                f"first {STRICT_MIN_SEASON} roster row, for players who have one"
            ),
            query=f"""
                WITH first_roster_position AS (
                    SELECT gsis_id, roster_position
                    FROM read_parquet('{player_week_availability}')
                    WHERE season = {STRICT_MIN_SEASON} AND roster_status IS NOT NULL
                    QUALIFY row_number() OVER (PARTITION BY gsis_id ORDER BY week, team, roster_position) = 1
                ),
                rows_with_snap_counts AS (
                    SELECT pg.season, pg.snap_count_position, pg.career_position,
                           CASE WHEN pg.season >= {STRICT_MIN_SEASON} THEN pg.roster_position
                                ELSE first_roster.roster_position
                           END AS roster_position
                    FROM read_parquet('{player_game}') pg
                    LEFT JOIN first_roster_position first_roster ON first_roster.gsis_id = pg.gsis_id
                    WHERE pg.offense_snaps IS NOT NULL
                      AND (pg.season >= {STRICT_MIN_SEASON} OR first_roster.gsis_id IS NOT NULL)
                ),
                skill_positions AS (
                    SELECT season,
                           CASE WHEN roster_position IN ('QB', 'RB', 'WR', 'TE') THEN roster_position END AS on_roster,
                           CASE WHEN snap_count_position IN ('RB', 'FB', 'HB') THEN 'RB'
                                WHEN snap_count_position IN ('QB', 'WR', 'TE') THEN snap_count_position
                           END AS in_snap_counts,
                           CASE WHEN career_position IN ('RB', 'FB', 'HB') THEN 'RB'
                                WHEN career_position IN ('QB', 'WR', 'TE') THEN career_position
                           END AS today
                    FROM rows_with_snap_counts
                )
                SELECT 'snap counts against the roster' AS comparison, season, count(*) AS rows_compared,
                       count(*) FILTER (WHERE in_snap_counts = on_roster) AS rows_naming_the_roster_position,
                       NULL AS rows_naming_the_position_today
                FROM skill_positions
                WHERE on_roster IS NOT NULL
                GROUP BY season
                HAVING count(*) >= 100 AND count(*) FILTER (WHERE in_snap_counts = on_roster) < 0.95 * count(*)
                UNION ALL
                SELECT 'snap counts where the position today is not the roster''s', season, count(*),
                       count(*) FILTER (WHERE in_snap_counts IS NOT DISTINCT FROM on_roster),
                       count(*) FILTER (WHERE in_snap_counts IS NOT DISTINCT FROM today)
                FROM skill_positions
                WHERE today IS DISTINCT FROM on_roster
                GROUP BY season
                HAVING count(*) >= 10
                   AND count(*) FILTER (WHERE in_snap_counts IS NOT DISTINCT FROM on_roster)
                       <= count(*) FILTER (WHERE in_snap_counts IS NOT DISTINCT FROM today)
            """,
        ),
        DataCheck(
            name="core_participation_lists_eleven_per_side",
            severity="warn",
            description=f"Outside {_SEASONS_WITH_PARTICIPATION_COUNTS_OFF}, no team-season has more than 20 pass or run plays whose participation lists other than 11 players on offense or on defense",
            query=f"""
                WITH plays_not_eleven AS (
                    SELECT season, posteam AS team, 'offense' AS side, count(*) AS plays
                    FROM read_parquet('{play}')
                    WHERE play_type IN ('pass', 'run') AND n_offense != 11
                    GROUP BY ALL
                    UNION ALL
                    SELECT season, defteam, 'defense', count(*)
                    FROM read_parquet('{play}')
                    WHERE play_type IN ('pass', 'run') AND n_defense != 11
                    GROUP BY ALL
                )
                SELECT season, team, side, plays
                FROM plays_not_eleven
                WHERE plays > 20 AND season NOT IN ({_SEASONS_WITH_PARTICIPATION_COUNTS_OFF})
            """,
        ),
        # Next Gen Stats publishes these four on a 0-100 scale and player_game divides them by 100 (section 2.12 of docs/DATA_VERIFICATION.md).
        DataCheck(
            name="core_ngs_percentages_from_0_to_1",
            severity="error",
            description=f"For {STRICT_MIN_SEASON}+, the median of each Next Gen Stats percentage in player_game lies between 0.05 and 1",
            query=f"""
                SELECT *
                FROM (
                    SELECT median(ngs_pass_aggressiveness) AS pass_aggressiveness,
                           median(ngs_pass_expected_completion_pct) AS pass_expected_completion,
                           median(ngs_rush_pct_8_box) AS rush_8_in_the_box,
                           median(ngs_rec_intended_air_yards_share) AS receiving_intended_air_yards_share
                    FROM read_parquet('{player_game}')
                    WHERE season >= {STRICT_MIN_SEASON}
                    HAVING count(*) > 0
                )
                WHERE pass_aggressiveness IS NULL OR pass_aggressiveness NOT BETWEEN 0.05 AND 1
                   OR pass_expected_completion IS NULL OR pass_expected_completion NOT BETWEEN 0.05 AND 1
                   OR rush_8_in_the_box IS NULL OR rush_8_in_the_box NOT BETWEEN 0.05 AND 1
                   OR receiving_intended_air_yards_share IS NULL OR receiving_intended_air_yards_share NOT BETWEEN 0.05 AND 1
            """,
        ),
        DataCheck(
            name="core_weather_text_agrees_with_schedule",
            severity="error",
            description="Where the schedule has a temperature, the weather text has one for at least half of the games and agrees within 3 degrees F for at least 95% of those",
            query=f"""
                WITH both_sources AS (
                    SELECT s.temp AS schedule_temp,
                           TRY_CAST(regexp_extract(w.weather, '{TEMPERATURE_IN_WEATHER_TEXT}', 1) AS INTEGER) AS text_temp
                    FROM read_parquet('{clean_schedules}') s
                    JOIN (SELECT game_id, min(weather) AS weather FROM read_parquet('{clean_pbp}') GROUP BY game_id) w
                      USING (game_id)
                    WHERE s.temp IS NOT NULL
                )
                SELECT count(*) AS games_with_schedule_temp, count(text_temp) AS with_text_temp,
                       count(*) FILTER (WHERE abs(schedule_temp - text_temp) <= 3) AS within_3_degrees
                FROM both_sources
                HAVING count(*) >= 100
                   AND (count(text_temp) < 0.5 * count(*)
                        OR count(*) FILTER (WHERE abs(schedule_temp - text_temp) <= 3) < 0.95 * count(text_temp))
            """,
        ),
        DataCheck(
            name="core_box_scores_add_up_except_known_games",
            severity="error",
            description="Every played game's team stats add up to its score, except 20 known games before 2012",
            query=f"""
                SELECT game_id, season
                FROM read_parquet('{game}')
                WHERE box_scores_add_up = false AND game_id NOT IN ({_GAMES_WHOSE_BOX_SCORES_DO_NOT_ADD_UP})
            """,
        ),
        DataCheck(
            name="core_team_game_symmetry",
            severity="error",
            description=f"Every played game ({STRICT_MIN_SEASON}+) has 1 home and 1 away team_game row with matching reciprocal opponents",
            query=f"""
                WITH tg AS (SELECT game_id, team, opponent, is_designated_home FROM read_parquet('{team_game}') WHERE season >= {STRICT_MIN_SEASON})
                SELECT game_id, count(*) AS rows_in_game,
                       count(*) FILTER (WHERE is_designated_home) AS home_rows,
                       count(*) FILTER (WHERE NOT is_designated_home) AS away_rows
                FROM tg
                GROUP BY game_id
                HAVING count(*) != 2 OR count(*) FILTER (WHERE is_designated_home) != 1 OR count(*) FILTER (WHERE NOT is_designated_home) != 1
                UNION ALL
                SELECT a.game_id, 2, 1, 1
                FROM tg a LEFT JOIN tg b ON a.game_id = b.game_id AND a.opponent = b.team AND b.opponent = a.team
                WHERE b.team IS NULL
            """,
        ),
        DataCheck(
            name="core_players_bridge_ids_unique",
            severity="error",
            description="player.pfr_id and player.espn_id are unique among non-null values (safe for 1:1 bridge joins)",
            query=f"""
                SELECT 'pfr_id' AS id_col, pfr_id AS id_val, count(*) AS cnt
                FROM read_parquet('{player}')
                WHERE pfr_id IS NOT NULL AND pfr_id != ''
                GROUP BY pfr_id HAVING count(*) > 1
                UNION ALL
                SELECT 'espn_id', espn_id, count(*)
                FROM read_parquet('{player}')
                WHERE espn_id IS NOT NULL AND espn_id != ''
                GROUP BY espn_id HAVING count(*) > 1
            """,
        ),
        DataCheck(
            name="core_foreign_keys_hold",
            severity="error",
            description=(
                f"Every game_id in team_game/player_game/play/game_depth_chart and every non-null "
                f"depth_chart_week.game_id exists in game, and every {STRICT_MIN_SEASON}+ player_game.gsis_id exists in player"
            ),
            query=f"""
                SELECT 'team_game.game_id' AS fk, tg.game_id AS bad_key
                FROM read_parquet('{team_game}') tg LEFT JOIN read_parquet('{game}') g USING (game_id)
                WHERE g.game_id IS NULL
                UNION ALL
                SELECT 'player_game.game_id', pg.game_id
                FROM read_parquet('{player_game}') pg LEFT JOIN read_parquet('{game}') g USING (game_id)
                WHERE g.game_id IS NULL
                UNION ALL
                SELECT 'play.game_id', pl.game_id
                FROM read_parquet('{play}') pl LEFT JOIN read_parquet('{game}') g USING (game_id)
                WHERE g.game_id IS NULL
                UNION ALL
                SELECT 'depth_chart_week.game_id', dcw.game_id
                FROM read_parquet('{depth_week}') dcw LEFT JOIN read_parquet('{game}') g USING (game_id)
                WHERE dcw.game_id IS NOT NULL AND g.game_id IS NULL
                UNION ALL
                SELECT 'game_depth_chart.game_id', gdc.game_id
                FROM read_parquet('{game_depth}') gdc LEFT JOIN read_parquet('{game}') g USING (game_id)
                WHERE g.game_id IS NULL
                UNION ALL
                SELECT 'player_game.gsis_id', pg.gsis_id
                FROM read_parquet('{player_game}') pg LEFT JOIN read_parquet('{player}') p ON pg.gsis_id = p.gsis_id
                WHERE pg.season >= {STRICT_MIN_SEASON} AND p.gsis_id IS NULL
            """,
        ),
        DataCheck(
            name="core_snap_join_coverage",
            severity="error",
            description=f"At least 99.5% of {STRICT_MIN_SEASON}+ skill-position snap_counts rows resolve to player.gsis_id",
            query=f"""
                WITH mapped AS (
                    SELECT game_id, pfr_id, player_id
                    FROM ({snap_counts_with_player_sql(clean_dir, core_dir)})
                ),
                stats AS (
                    SELECT count(*) AS total_rows,
                           count(*) FILTER (WHERE m.player_id IS NOT NULL) AS matched_rows
                    FROM read_parquet('{clean_snaps}') sn
                    LEFT JOIN mapped m
                      ON m.game_id = sn.game_id AND m.pfr_id = NULLIF(sn.pfr_player_id, '')
                    WHERE sn.season >= {STRICT_MIN_SEASON}
                      AND sn.position IN ('QB', 'RB', 'WR', 'TE')
                      AND coalesce(sn.offense_snaps, 0) + coalesce(sn.defense_snaps, 0) + coalesce(sn.st_snaps, 0) > 0
                )
                SELECT total_rows, matched_rows, round(100.0 * matched_rows / NULLIF(total_rows, 0), 3) AS match_pct
                FROM stats
                WHERE total_rows > 0 AND 1.0 * matched_rows / total_rows < 0.995
            """,
        ),
        DataCheck(
            name="core_snap_rows_not_given_to_a_namesake",
            severity="error",
            description="No player_game row with snaps but no stat line and no roster row of its team that week is of a player with no stat line for that team that season while another player of his name has one",
            query=f"""
                WITH team_season_stat_line AS (
                    SELECT DISTINCT season, team, gsis_id, full_name FROM read_parquet('{player_game}') WHERE has_stat_line
                )
                SELECT pg.season, pg.team, pg.gsis_id, pg.full_name, list(pg.game_id ORDER BY pg.game_id) AS game_ids
                FROM read_parquet('{player_game}') pg
                WHERE NOT pg.has_stat_line AND pg.roster_position IS NULL
                  AND NOT EXISTS (
                      SELECT 1 FROM team_season_stat_line own
                      WHERE own.season = pg.season AND own.team = pg.team AND own.gsis_id = pg.gsis_id
                  )
                  AND EXISTS (
                      SELECT 1 FROM team_season_stat_line other
                      WHERE other.season = pg.season AND other.team = pg.team AND other.full_name = pg.full_name
                        AND other.gsis_id <> pg.gsis_id
                  )
                GROUP BY ALL
            """,
        ),
        DataCheck(
            name="core_depth_chart_week_players_on_the_team",
            severity="error",
            description="Every depth_chart_week player is listed with that team in player_week_availability in the same season",
            query=f"""
                SELECT dcw.season, dcw.team, dcw.gsis_id, count(*) AS chart_rows
                FROM read_parquet('{depth_week}') dcw
                WHERE NOT EXISTS (
                    SELECT 1 FROM read_parquet('{player_week_availability}') s
                    WHERE s.season = dcw.season AND s.team = dcw.team AND s.gsis_id = dcw.gsis_id
                )
                GROUP BY ALL
            """,
        ),
        DataCheck(
            name="core_depth_chart_week_covers_every_game",
            severity="error",
            description="In the seasons depth_chart_week holds, every played team-game has a chart of its own week and game type",
            query=f"""
                WITH played AS (
                    SELECT game_id, season, home_team AS team FROM read_parquet('{game}') WHERE home_score IS NOT NULL
                    UNION ALL
                    SELECT game_id, season, away_team FROM read_parquet('{game}') WHERE home_score IS NOT NULL
                )
                SELECT played.game_id, played.team
                FROM played
                WHERE played.season IN (SELECT DISTINCT season FROM read_parquet('{depth_week}'))
                  AND NOT EXISTS (
                      SELECT 1 FROM read_parquet('{depth_week}') dcw
                      WHERE dcw.game_id = played.game_id AND dcw.team = played.team
                  )
            """,
        ),
        # Weekly depth chart files carry no timestamp; section 2.15 of docs/DATA_VERIFICATION.md shows they reflect pre-game starters.
        DataCheck(
            name="core_depth_chart_week_made_before_its_game",
            severity="error",
            description="Where a team's starting QB changed, the chart of that game lists the previous starter as QB1 more often than the new one",
            query=f"""
                WITH starts AS (
                    SELECT game_id, season, week, home_team AS team, home_qb_id AS qb_id
                    FROM read_parquet('{game}') WHERE home_score IS NOT NULL
                    UNION ALL
                    SELECT game_id, season, week, away_team, away_qb_id
                    FROM read_parquet('{game}') WHERE home_score IS NOT NULL
                ),
                starter_changes AS (
                    SELECT * FROM (
                        SELECT game_id, team, qb_id,
                               lag(qb_id) OVER (PARTITION BY season, team ORDER BY week) AS previous_qb_id
                        FROM starts
                    )
                    WHERE qb_id != previous_qb_id
                )
                SELECT count(*) AS starter_changes,
                       count(*) FILTER (WHERE dcw.gsis_id = sc.qb_id) AS chart_lists_new_starter,
                       count(*) FILTER (WHERE dcw.gsis_id = sc.previous_qb_id) AS chart_lists_previous_starter
                FROM starter_changes sc
                JOIN read_parquet('{depth_week}') dcw
                  ON dcw.game_id = sc.game_id AND dcw.team = sc.team
                 AND dcw.formation = 'Offense' AND dcw.depth_position = 'QB' AND dcw.depth_rank = 1
                HAVING count(*) > 0
                   AND count(*) FILTER (WHERE dcw.gsis_id = sc.qb_id)
                       >= count(*) FILTER (WHERE dcw.gsis_id = sc.previous_qb_id)
            """,
        ),
        # From 2022 upstream play_id is out of chronological order; order_sequence restores play order (section 2.16 of docs/DATA_VERIFICATION.md).
        DataCheck(
            name="core_scores_never_go_down_in_play_order",
            severity="warn",
            description="From 2001, every play has an order_sequence, and within a game, ordered by it and then play_id, no score is lower than on the play before",
            query=f"""
                SELECT game_id, play_id, order_sequence, total_home_score, total_away_score
                FROM (
                    SELECT game_id, play_id, order_sequence, total_home_score, total_away_score,
                           lag(total_home_score) OVER in_play_order AS previous_home_score,
                           lag(total_away_score) OVER in_play_order AS previous_away_score
                    FROM read_parquet('{play}')
                    WHERE season >= 2001
                    WINDOW in_play_order AS (PARTITION BY game_id ORDER BY order_sequence, play_id)
                )
                WHERE order_sequence IS NULL
                   OR total_home_score < previous_home_score
                   OR total_away_score < previous_away_score
            """,
        ),
        DataCheck(
            name="core_only_32_current_teams",
            severity="error",
            description="Every non-null team column across every core table uses only the 32 current NFL team codes",
            query=f"""
                WITH team_vals AS (
                    SELECT 'game.home_team' AS col_name, home_team AS team_code FROM read_parquet('{game}')
                    UNION ALL SELECT 'game.away_team', away_team FROM read_parquet('{game}')
                    UNION ALL SELECT 'team_game.team', team FROM read_parquet('{team_game}')
                    UNION ALL SELECT 'team_game.opponent', opponent FROM read_parquet('{team_game}')
                    UNION ALL SELECT 'player.latest_team', latest_team FROM read_parquet('{player}')
                    UNION ALL SELECT 'player.draft_team', draft_team FROM read_parquet('{player}')
                    UNION ALL SELECT 'player_game.team', team FROM read_parquet('{player_game}')
                    UNION ALL SELECT 'player_game.opponent', opponent FROM read_parquet('{player_game}')
                    UNION ALL SELECT 'play.home_team', home_team FROM read_parquet('{play}')
                    UNION ALL SELECT 'play.away_team', away_team FROM read_parquet('{play}')
                    UNION ALL SELECT 'play.posteam', posteam FROM read_parquet('{play}')
                    UNION ALL SELECT 'play.defteam', defteam FROM read_parquet('{play}')
                    UNION ALL SELECT 'player_week_availability.team', team FROM read_parquet('{player_week_availability}')
                    UNION ALL SELECT 'depth_chart_snapshot.team', team FROM read_parquet('{depth}')
                    UNION ALL SELECT 'depth_chart_week.team', team FROM read_parquet('{depth_week}')
                    UNION ALL SELECT 'game_depth_chart.team', team FROM read_parquet('{game_depth}')
                )
                SELECT col_name, team_code, count(*) AS cnt
                FROM team_vals
                WHERE team_code IS NOT NULL AND team_code NOT IN ({_TEAM_SQL_LIST})
                GROUP BY col_name, team_code
            """,
        ),
        DataCheck(
            name="core_kickoff_utc_valid",
            severity="error",
            description="From 2000 onward, game.kickoff_utc is non-null UTC and never falls in 04:00-12:59 UTC",
            query=f"""
                SELECT game_id, season, gameday, gametime, kickoff_utc
                FROM read_parquet('{game}')
                WHERE season >= 2000
                  AND (kickoff_utc IS NULL OR extract('hour' FROM kickoff_utc AT TIME ZONE 'UTC') BETWEEN 4 AND 12)
            """,
        ),
        DataCheck(
            name="core_injury_report_times_in_the_afternoon",
            severity="error",
            description=(
                f"Every season from {STRICT_MIN_SEASON} to 2024 has injury report times, on at least 99% of its rows "
                "on the injury report (report_status or practice_status filled), and in every season that has them "
                "the median injury_report_modified_utc falls between 13:00 and 18:00 US Eastern"
            ),
            query=f"""
                WITH report_time AS (
                    SELECT season,
                           report_status IS NOT NULL OR practice_status IS NOT NULL AS on_injury_report,
                           injury_report_modified_utc AT TIME ZONE 'America/New_York' AS eastern
                    FROM read_parquet('{player_week_availability}')
                )
                SELECT season,
                       count(*) FILTER (WHERE on_injury_report) AS injury_report_rows,
                       count(eastern) FILTER (WHERE on_injury_report) AS injury_report_rows_with_time,
                       round(median(hour(eastern) + minute(eastern) / 60.0), 2) AS median_eastern_hour
                FROM report_time
                GROUP BY season
                HAVING (count(eastern) > 0 AND median(hour(eastern) + minute(eastern) / 60.0) NOT BETWEEN 13 AND 18)
                    OR (season BETWEEN {STRICT_MIN_SEASON} AND 2024 AND (
                        count(eastern) = 0
                        OR count(eastern) FILTER (WHERE on_injury_report)
                           < 0.99 * count(*) FILTER (WHERE on_injury_report)
                    ))
            """,
        ),
        DataCheck(
            name="core_pass_td_equals_rec_td",
            severity="error",
            description="Within every (game_id, team), sum(player_game.passing_tds) equals sum(player_game.receiving_tds)",
            query=f"""
                SELECT game_id, team, sum(coalesce(passing_tds, 0)) AS pass_tds, sum(coalesce(receiving_tds, 0)) AS rec_tds
                FROM read_parquet('{player_game}')
                GROUP BY game_id, team
                HAVING sum(coalesce(passing_tds, 0)) != sum(coalesce(receiving_tds, 0))
            """,
        ),
        DataCheck(
            name="core_player_sums_equal_team",
            severity="error",
            description=f"For {STRICT_MIN_SEASON}+, sum(player_game) matches team_game across all 12 core offensive stat columns",
            query=f"""
                WITH p AS (
                    SELECT game_id, team,
                           sum(coalesce(completions, 0)) AS completions,
                           sum(coalesce(attempts, 0)) AS attempts,
                           sum(coalesce(passing_yards, 0)) AS passing_yards,
                           sum(coalesce(passing_tds, 0)) AS passing_tds,
                           sum(coalesce(passing_interceptions, 0)) AS passing_interceptions,
                           sum(coalesce(carries, 0)) AS carries,
                           sum(coalesce(rushing_yards, 0)) AS rushing_yards,
                           sum(coalesce(rushing_tds, 0)) AS rushing_tds,
                           sum(coalesce(receptions, 0)) AS receptions,
                           sum(coalesce(targets, 0)) AS targets,
                           sum(coalesce(receiving_yards, 0)) AS receiving_yards,
                           sum(coalesce(receiving_tds, 0)) AS receiving_tds
                    FROM read_parquet('{player_game}')
                    WHERE season >= {STRICT_MIN_SEASON}
                    GROUP BY game_id, team
                )
                SELECT t.game_id, t.team,
                       p.passing_yards - t.passing_yards AS pass_yd_diff,
                       p.rushing_yards - t.rushing_yards AS rush_yd_diff,
                       p.receiving_yards - t.receiving_yards AS rec_yd_diff
                FROM read_parquet('{team_game}') t
                LEFT JOIN p USING (game_id, team)
                WHERE t.season >= {STRICT_MIN_SEASON}
                  AND (
                      coalesce(p.completions, 0) != coalesce(t.completions, 0)
                      OR coalesce(p.attempts, 0) != coalesce(t.attempts, 0)
                      OR coalesce(p.passing_yards, 0) != coalesce(t.passing_yards, 0)
                      OR coalesce(p.passing_tds, 0) != coalesce(t.passing_tds, 0)
                      OR coalesce(p.passing_interceptions, 0) != coalesce(t.passing_interceptions, 0)
                      OR coalesce(p.carries, 0) != coalesce(t.carries, 0)
                      OR coalesce(p.rushing_yards, 0) != coalesce(t.rushing_yards, 0)
                      OR coalesce(p.rushing_tds, 0) != coalesce(t.rushing_tds, 0)
                      OR coalesce(p.receptions, 0) != coalesce(t.receptions, 0)
                      OR coalesce(p.targets, 0) != coalesce(t.targets, 0)
                      OR coalesce(p.receiving_yards, 0) != coalesce(t.receiving_yards, 0)
                      OR coalesce(p.receiving_tds, 0) != coalesce(t.receiving_tds, 0)
                  )
            """,
        ),
        DataCheck(
            name="core_team_points_equal_schedule",
            severity="error",
            description=f"For {STRICT_MIN_SEASON}+, team_game scoring plays add up to game.home_score / away_score",
            query=f"""
                WITH calc AS (
                    SELECT game_id, team, points_scored,
                           6 * (coalesce(passing_tds, 0) + coalesce(rushing_tds, 0) + coalesce(def_tds, 0)
                                + coalesce(special_teams_tds, 0) + coalesce(fumble_recovery_tds, 0))
                           + 3 * coalesce(fg_made, 0)
                           + 1 * coalesce(pat_made, 0)
                           + 2 * (coalesce(rushing_2pt_conversions, 0) + coalesce(receiving_2pt_conversions, 0)
                                  + coalesce(def_2pt_made, 0) + coalesce(def_safeties, 0)) AS derived_points
                    FROM read_parquet('{team_game}')
                    WHERE season >= {STRICT_MIN_SEASON}
                )
                SELECT game_id, team, points_scored, derived_points
                FROM calc
                WHERE points_scored IS NULL OR derived_points != points_scored
            """,
        ),
        DataCheck(
            name="core_pbp_equals_team_boxscore",
            severity="error",
            description=f"For {STRICT_MIN_SEASON}+, play sums (including lateral_rushing_yards) equal team_game passing/rushing yards and TDs",
            query=f"""
                WITH p AS (
                    SELECT game_id, posteam AS team,
                           sum(coalesce(passing_yards, 0)) AS pass_yds,
                           sum(coalesce(rushing_yards, 0) + coalesce(lateral_rushing_yards, 0)) AS rush_yds,
                           sum(coalesce(pass_touchdown, 0)) AS pass_tds,
                           sum(coalesce(rush_touchdown, 0)) AS rush_tds
                    FROM read_parquet('{play}')
                    WHERE season >= {STRICT_MIN_SEASON} AND posteam IS NOT NULL
                    GROUP BY game_id, posteam
                )
                SELECT t.game_id, t.team,
                       t.passing_yards - coalesce(p.pass_yds, 0) AS pass_yd_diff,
                       t.rushing_yards - coalesce(p.rush_yds, 0) AS rush_yd_diff,
                       t.passing_tds - coalesce(p.pass_tds, 0) AS pass_td_diff,
                       t.rushing_tds - coalesce(p.rush_tds, 0) AS rush_td_diff
                FROM read_parquet('{team_game}') t
                LEFT JOIN p USING (game_id, team)
                WHERE t.season >= {STRICT_MIN_SEASON}
                  AND (
                      t.passing_yards IS DISTINCT FROM coalesce(p.pass_yds, 0)
                      OR t.rushing_yards IS DISTINCT FROM coalesce(p.rush_yds, 0)
                      OR t.passing_tds IS DISTINCT FROM coalesce(p.pass_tds, 0)
                      OR t.rushing_tds IS DISTINCT FROM coalesce(p.rush_tds, 0)
                  )
            """,
        ),
        DataCheck(
            name="core_team_def_sacks_matches_play",
            severity="error",
            description=f"For {STRICT_MIN_SEASON}+, team_game.team_def_sacks equals sum(play.sack) for that defense",
            query=f"""
                WITH p AS (
                    SELECT game_id, defteam AS team, CAST(sum(coalesce(sack, 0)) AS INTEGER) AS play_sacks
                    FROM read_parquet('{play}')
                    WHERE season >= {STRICT_MIN_SEASON} AND defteam IS NOT NULL
                    GROUP BY game_id, defteam
                )
                SELECT t.game_id, t.team, t.team_def_sacks, coalesce(p.play_sacks, 0) AS play_sacks
                FROM read_parquet('{team_game}') t
                LEFT JOIN p USING (game_id, team)
                WHERE t.season >= {STRICT_MIN_SEASON}
                  AND t.team_def_sacks IS DISTINCT FROM coalesce(p.play_sacks, 0)
            """,
        ),
        DataCheck(
            name="core_targets_vs_attempts_gap",
            severity="error",
            description=f"For {STRICT_MIN_SEASON}+, team_game.attempts - team_game.targets stays within [0, 15]",
            query=f"""
                SELECT game_id, team, attempts, targets, attempts - targets AS gap
                FROM read_parquet('{team_game}')
                WHERE season >= {STRICT_MIN_SEASON}
                  AND (attempts IS NULL OR targets IS NULL OR attempts - targets < 0 OR attempts - targets > 15)
            """,
        ),
        DataCheck(
            name="core_snap_teams_consistent_within_game",
            severity="error",
            description="Within a game, snap_counts lists every player who has a stat line for one team under one team",
            query=f"""
                SELECT s.game_id, s.team, count(DISTINCT sn.team) AS snap_count_teams
                FROM read_parquet('{clean_player_stats}') s
                JOIN read_parquet('{player}') p ON p.gsis_id = s.player_id
                JOIN read_parquet('{clean_snaps}') sn
                  ON sn.game_id = s.game_id AND NULLIF(sn.pfr_player_id, '') = NULLIF(p.pfr_id, '')
                GROUP BY s.game_id, s.team
                HAVING count(DISTINCT sn.team) > 1
            """,
        ),
        # Guards against upstream snap_counts listing players under the opposing team in Super Bowls (section 2.6 of docs/DATA_VERIFICATION.md).
        DataCheck(
            name="core_full_time_offense_one_snap_count",
            severity="error",
            description="Within a team-game, every player_game row with a 100% offense share has the same offense_snaps",
            query=f"""
                SELECT game_id, team, count(*) AS full_time_players,
                       min(offense_snaps) AS fewest_snaps, max(offense_snaps) AS most_snaps
                FROM read_parquet('{player_game}')
                WHERE offense_pct = 1
                GROUP BY game_id, team
                HAVING min(offense_snaps) != max(offense_snaps)
            """,
        ),
        DataCheck(
            name="core_snap_11_player_physics",
            severity="error",
            description=f"For {STRICT_MIN_SEASON}+, sum(offense_snaps)/max(offense_snaps) per team-game stays within [10.0, 12.0]",
            query=f"""
                SELECT game_id, team,
                       round(sum(offense_snaps) / NULLIF(max(offense_snaps), 0), 3) AS snap_ratio
                FROM read_parquet('{clean_snaps}')
                WHERE season >= {STRICT_MIN_SEASON}
                GROUP BY game_id, team
                HAVING max(offense_snaps) > 0
                   AND (sum(offense_snaps) / max(offense_snaps) < 10.0 OR sum(offense_snaps) / max(offense_snaps) > 12.0)
            """,
        ),
        DataCheck(
            name="core_snap_pct_11_player_warn",
            severity="warn",
            description=f"For {STRICT_MIN_SEASON}+, sum(offense_pct) per team-game outside [10.5, 11.5] (e.g. PFR denominator quirks)",
            query=f"""
                SELECT game_id, team, round(sum(coalesce(offense_pct, 0)), 3) AS offense_pct_sum
                FROM read_parquet('{clean_snaps}')
                WHERE season >= {STRICT_MIN_SEASON}
                GROUP BY game_id, team
                HAVING sum(coalesce(offense_pct, 0)) < 10.5 OR sum(coalesce(offense_pct, 0)) > 11.5
            """,
        ),
        DataCheck(
            name="core_stat_ranges_valid",
            severity="error",
            description=f"For {STRICT_MIN_SEASON}+, completions <= attempts, receptions <= targets, snap shares in [0, 1], and key stats within realistic NFL bounds",
            query=f"""
                SELECT game_id, gsis_id, completions, attempts, receptions, targets,
                       passing_yards, rushing_yards, receiving_yards, offense_pct, defense_pct, st_pct
                FROM read_parquet('{player_game}')
                WHERE season >= {STRICT_MIN_SEASON}
                  AND (
                      completions IS NULL OR attempts IS NULL OR carries IS NULL OR receptions IS NULL OR targets IS NULL
                      OR passing_yards IS NULL OR rushing_yards IS NULL OR receiving_yards IS NULL
                      OR completions < 0 OR attempts < 0 OR carries < 0 OR receptions < 0 OR targets < 0
                      OR completions > attempts
                      OR receptions > targets
                      OR fg_made > fg_att
                      OR pat_made > pat_att
                      OR sack_yards_lost > 0
                      OR def_sack_yards < 0
                      OR passing_yards < -50 OR passing_yards > 650
                      OR rushing_yards < -60 OR rushing_yards > 350
                      OR receiving_yards < -50 OR receiving_yards > 380
                      OR (offense_pct IS NOT NULL AND (offense_pct < 0 OR offense_pct > 1))
                      OR (defense_pct IS NOT NULL AND (defense_pct < 0 OR defense_pct > 1))
                      OR (st_pct IS NOT NULL AND (st_pct < 0 OR st_pct > 1))
                      OR (NOT has_stat_line AND coalesce(offense_snaps, 0) + coalesce(defense_snaps, 0) + coalesce(st_snaps, 0) = 0)
                  )
            """,
        ),
        DataCheck(
            name="core_starting_qb_played",
            severity="error",
            description=f"For {STRICT_MIN_SEASON}+, every played game's home_qb_id and away_qb_id played at least one offensive snap",
            query=f"""
                WITH starters AS (
                    SELECT game_id, home_team AS team, home_qb_id AS qb_id
                    FROM read_parquet('{game}')
                    WHERE season >= {STRICT_MIN_SEASON} AND home_score IS NOT NULL
                    UNION ALL
                    SELECT game_id, away_team, away_qb_id
                    FROM read_parquet('{game}')
                    WHERE season >= {STRICT_MIN_SEASON} AND home_score IS NOT NULL
                )
                SELECT s.game_id, s.team, s.qb_id, pg.offense_snaps
                FROM starters s
                LEFT JOIN read_parquet('{player_game}') pg
                  ON pg.game_id = s.game_id AND pg.team = s.team AND pg.gsis_id = s.qb_id
                WHERE s.qb_id IS NULL OR coalesce(pg.offense_snaps, 0) = 0
            """,
        ),
        DataCheck(
            name="core_rest_days_agree_with_schedule",
            severity="error",
            description="In every season, home_rest and away_rest equal the schedule's own rest for at least 95% of team-games (the build recounts them, and the schedule is wrong only after Saturday and moved games)",
            query=f"""
                WITH team_games AS (
                    SELECT g.season, g.home_rest AS built_rest, s.home_rest AS listed_rest
                    FROM read_parquet('{game}') g JOIN read_parquet('{clean_schedules}') s USING (game_id)
                    UNION ALL
                    SELECT g.season, g.away_rest, s.away_rest
                    FROM read_parquet('{game}') g JOIN read_parquet('{clean_schedules}') s USING (game_id)
                )
                SELECT season, count(*) AS team_games,
                       count(*) FILTER (WHERE built_rest IS DISTINCT FROM listed_rest) AS differ_from_schedule
                FROM team_games
                GROUP BY season
                HAVING count(*) >= 100
                   AND count(*) FILTER (WHERE built_rest IS DISTINCT FROM listed_rest) > 0.05 * count(*)
            """,
        ),
        DataCheck(
            name="core_weather_bounds_valid",
            severity="error",
            description="Every game's temp lies in [-25, 125] F and wind lies in [0, 55] mph",
            query=f"""
                SELECT game_id, season, temp, wind
                FROM read_parquet('{game}')
                WHERE (temp IS NOT NULL AND temp NOT BETWEEN -25 AND 125)
                   OR (wind IS NOT NULL AND wind NOT BETWEEN 0 AND 55)
            """,
        ),
        DataCheck(
            name="core_wind_text_agrees_with_schedule",
            severity="error",
            description="Where the schedule has a valid wind, the weather text has one for at least 75% of games and agrees within 5 mph for at least 95% of those",
            query=f"""
                WITH both_sources AS (
                    SELECT s.wind AS schedule_wind,
                           TRY_CAST(regexp_extract(w.weather, '{WIND_IN_WEATHER_TEXT}', 1) AS INTEGER) AS text_wind
                    FROM read_parquet('{clean_schedules}') s
                    JOIN (SELECT game_id, min(weather) AS weather FROM read_parquet('{clean_pbp}') GROUP BY game_id) w
                      USING (game_id)
                    WHERE s.wind IS NOT NULL AND s.wind BETWEEN 0 AND 55
                )
                SELECT count(*) AS games_with_schedule_wind, count(text_wind) AS with_text_wind,
                       count(*) FILTER (WHERE abs(schedule_wind - text_wind) <= 5) AS within_5_mph
                FROM both_sources
                HAVING count(*) >= 100
                   AND (count(text_wind) < 0.75 * count(*)
                        OR count(*) FILTER (WHERE abs(schedule_wind - text_wind) <= 5) < 0.95 * count(text_wind))
            """,
        ),
        # Stadiums occasionally replace surfaces mid-season and upstream mislabels isolated games, so this warns without blocking (section 2.13 of docs/DATA_VERIFICATION.md).
        DataCheck(
            name="core_home_surface_this_season",
            severity="warn",
            description="In the latest season, a played Home game has no surface, or the played Home games of one stadium list two surfaces",
            query=f"""
                WITH home_games AS (
                    SELECT game_id, season, stadium_id, surface
                    FROM read_parquet('{game}')
                    WHERE location = 'Home' AND home_score IS NOT NULL
                      AND season = (SELECT max(season) FROM read_parquet('{game}') WHERE home_score IS NOT NULL)
                )
                SELECT game_id, season, stadium_id, surface FROM home_games WHERE surface IS NULL
                UNION ALL
                SELECT NULL AS game_id, season, stadium_id, string_agg(DISTINCT surface, ', ' ORDER BY surface) AS surface
                FROM home_games
                WHERE surface IS NOT NULL
                GROUP BY season, stadium_id
                HAVING count(DISTINCT surface) > 1
            """,
        ),
        DataCheck(
            name="core_no_nonfinite_floats_in_player_game",
            severity="error",
            description="No NaN or Infinity values appear in any float column of player_game",
            query=f"""
                SELECT game_id, gsis_id
                FROM read_parquet('{player_game}')
                WHERE {_nonfinite_where_sql(player_game_float_columns)}
            """,
        ),
        DataCheck(
            name="core_no_nonfinite_floats_in_play",
            severity="error",
            description="No NaN or Infinity values appear in any float column of play",
            query=f"""
                SELECT game_id, play_id
                FROM read_parquet('{play}', union_by_name=true)
                WHERE {_nonfinite_where_sql(play_float_columns)}
            """,
        ),
        DataCheck(
            name="core_player_game_pass_through_coverage",
            severity="error",
            description=(
                "Pass-through columns in player_game meet era fill-rate floors (2009+ shares, 2016+ roster/snaps) "
                "and snap counts are null or non-null together"
            ),
            query=f"""
                SELECT season, count(*) AS n_rows,
                       round(100.0 * count(target_share) / count(*), 3) AS pct_target_share,
                       round(100.0 * count(air_yards_share) / count(*), 3) AS pct_air_yards_share,
                       round(100.0 * count(wopr) / count(*), 3) AS pct_wopr,
                       round(100.0 * count(roster_position) / count(*), 3) AS pct_roster_position,
                       round(100.0 * count(offense_snaps) / count(*), 3) AS pct_offense_snaps,
                       round(100.0 * count(defense_snaps) / count(*), 3) AS pct_defense_snaps,
                       round(100.0 * count(st_snaps) / count(*), 3) AS pct_st_snaps
                FROM read_parquet('{player_game}')
                WHERE season >= 2009
                GROUP BY season
                HAVING count(*) >= 1000
                   AND (
                       count(target_share) < 0.99 * count(*)
                       OR count(air_yards_share) < 0.99 * count(*)
                       OR count(wopr) < 0.99 * count(*)
                       OR (season >= {STRICT_MIN_SEASON} AND (
                           count(roster_position) < 0.99 * count(*)
                           OR count(offense_snaps) < 0.99 * count(*)
                           OR count(defense_snaps) < 0.99 * count(*)
                           OR count(st_snaps) < 0.99 * count(*)
                       ))
                   )
                UNION ALL
                SELECT season, count(*) AS n_rows,
                       round(100.0 * count(target_share) / count(*), 3) AS pct_target_share,
                       round(100.0 * count(air_yards_share) / count(*), 3) AS pct_air_yards_share,
                       round(100.0 * count(wopr) / count(*), 3) AS pct_wopr,
                       round(100.0 * count(roster_position) / count(*), 3) AS pct_roster_position,
                       round(100.0 * count(offense_snaps) / count(*), 3) AS pct_offense_snaps,
                       round(100.0 * count(defense_snaps) / count(*), 3) AS pct_defense_snaps,
                       round(100.0 * count(st_snaps) / count(*), 3) AS pct_st_snaps
                FROM read_parquet('{player_game}')
                WHERE (offense_snaps IS NULL) != (defense_snaps IS NULL)
                   OR (offense_snaps IS NULL) != (st_snaps IS NULL)
                GROUP BY season
            """,
        ),
        DataCheck(
            name="core_player_game_feed_coverage_by_week",
            severity="error",
            description=(
                f"For {STRICT_MIN_SEASON}+, every regular-season week and every season's postseason (one period) "
                "with 500+ player_game rows meets the NGS and expected-points fill-rate floors, and from 2018 the RYOE "
                "and PFR ones, leaving out the rows of the latest two played weeks of the latest season"
            ),
            query=f"""
                WITH latest_week AS (
                    SELECT season, week
                    FROM read_parquet('{player_game}')
                    ORDER BY season DESC, week DESC
                    LIMIT 1
                )
                SELECT pg.season,
                       CASE WHEN pg.game_type = 'REG' THEN 'week ' || pg.week ELSE 'postseason' END AS period,
                       count(*) AS n_rows,
                       round(100.0 * count(pg.ngs_pass_cpoe) / count(*), 3) AS pct_ngs_pass_cpoe,
                       round(100.0 * count(pg.ngs_rush_efficiency) / count(*), 3) AS pct_ngs_rush_efficiency,
                       round(100.0 * count(pg.ngs_rec_avg_separation) / count(*), 3) AS pct_ngs_rec_avg_separation,
                       round(100.0 * count(pg.expected_total_fantasy_points) / count(*), 3)
                           AS pct_expected_total_fantasy_points,
                       round(100.0 * count(pg.ngs_rush_ryoe) / count(*), 3) AS pct_ngs_rush_ryoe,
                       round(100.0 * count(pg.pfr_pass_times_pressured) / count(*), 3) AS pct_pfr_pass_times_pressured,
                       round(100.0 * count(pg.pfr_rush_yards_before_contact) / count(*), 3)
                           AS pct_pfr_rush_yards_before_contact,
                       round(100.0 * count(pg.pfr_rec_drops) / count(*), 3) AS pct_pfr_rec_drops,
                       round(100.0 * count(pg.pfr_def_pressures) / count(*), 3) AS pct_pfr_def_pressures
                FROM read_parquet('{player_game}') pg
                CROSS JOIN latest_week
                WHERE pg.season >= {STRICT_MIN_SEASON}
                  AND NOT (pg.season = latest_week.season AND pg.week > latest_week.week - 2)
                GROUP BY pg.season, period
                HAVING count(*) >= 500
                   AND (
                       count(pg.ngs_pass_cpoe) < 0.01 * count(*)
                       OR count(pg.ngs_rush_efficiency) < 0.01 * count(*)
                       OR count(pg.ngs_rec_avg_separation) < 0.01 * count(*){expected_points_coverage_sql}
                       OR (pg.season >= 2018 AND (
                           count(pg.ngs_rush_ryoe) < 0.01 * count(*)
                           OR count(pg.pfr_pass_times_pressured) < 0.01 * count(*)
                           OR count(pg.pfr_rush_yards_before_contact) < 0.05 * count(*)
                           OR count(pg.pfr_rec_drops) < 0.10 * count(*)
                           OR count(pg.pfr_def_pressures) < 0.20 * count(*)
                       ))
                   )
            """,
        ),
        DataCheck(
            name="core_play_pass_through_gating_valid",
            severity="error",
            description="Pass-gated, dropback-gated, and scrimmage-gated columns in play are null outside their valid play types",
            query=f"""
                SELECT game_id, play_id, play_type, qb_dropback
                FROM read_parquet('{play}', union_by_name=true)
                WHERE (play_type IS DISTINCT FROM 'pass'
                       AND (was_pressure IS NOT NULL OR defense_man_zone_type IS NOT NULL
                            OR defense_coverage_type IS NOT NULL OR ftn_read_thrown IS NOT NULL))
                   OR (qb_dropback IS DISTINCT FROM 1
                       AND (number_of_pass_rushers IS NOT NULL OR time_to_throw IS NOT NULL
                            OR route IS NOT NULL OR ngs_air_yards IS NOT NULL))
                   OR (play_type IN ('kickoff', 'punt', 'extra_point', 'field_goal')
                       AND (offense_rb_count IS NOT NULL OR offense_te_count IS NOT NULL
                            OR offense_wr_count IS NOT NULL OR defense_dl_count IS NOT NULL
                            OR defense_lb_count IS NOT NULL OR defense_db_count IS NOT NULL))
            """,
        ),
        DataCheck(
            name="core_snap_only_position_compatible",
            severity="error",
            description=f"For {STRICT_MIN_SEASON}+, snap-only players off the week's roster with >= 20 offensive snaps do not map to defensive players",
            query=f"""
                SELECT game_id, gsis_id, full_name, career_position, offense_snaps
                FROM read_parquet('{player_game}')
                WHERE season >= {STRICT_MIN_SEASON}
                  AND NOT has_stat_line
                  AND roster_position IS NULL
                  AND coalesce(offense_snaps, 0) >= 20
                  AND career_position IN ('CB', 'DB', 'S', 'FS', 'SS', 'SAF', 'LB', 'ILB', 'MLB', 'OLB', 'DE', 'DT', 'NT', 'DL')
            """,
        ),
        DataCheck(
            name="core_betting_columns_point_the_right_way",
            severity="error",
            description="The team the moneyline favours (team_vig_free_win_probability > 0.5) is the one the spread favours in at least 97% of team-games, and a team's points follow its own implied total more closely than its opponent's",
            query=f"""
                WITH favourites AS (
                    SELECT count(*) AS team_games_with_both_lines,
                           count(*) FILTER (WHERE (team_vig_free_win_probability > 0.5) = (favored_by > 0)) AS same_favourite
                    FROM read_parquet('{team_game}')
                    WHERE team_vig_free_win_probability IS NOT NULL AND team_vig_free_win_probability != 0.5
                      AND favored_by IS NOT NULL AND favored_by != 0
                ),
                totals AS (
                    SELECT count(*) AS played_team_games_with_a_total,
                           corr(points_scored, team_implied_total) AS points_with_own_total,
                           corr(points_scored, opponent_implied_total) AS points_with_opponents_total
                    FROM read_parquet('{team_game}')
                    WHERE team_implied_total IS NOT NULL AND points_scored IS NOT NULL
                )
                SELECT team_games_with_both_lines, same_favourite, played_team_games_with_a_total,
                       round(points_with_own_total, 3) AS points_with_own_total,
                       round(points_with_opponents_total, 3) AS points_with_opponents_total
                FROM favourites, totals
                WHERE (team_games_with_both_lines >= 100 AND same_favourite < 0.97 * team_games_with_both_lines)
                   OR (played_team_games_with_a_total >= 100
                       AND coalesce(points_with_own_total <= points_with_opponents_total, true))
            """,
        ),
        DataCheck(
            name="core_fumble_recovery_tds_add_up_to_upstream",
            severity="error",
            description=(
                f"For {STRICT_MIN_SEASON}+, every player's and every team's offensive plus defensive fumble-recovery "
                "touchdowns, plus those scored on a kick after a fumble by the kicking team or by the player who "
                "recovered the kicking team's fumble, equal upstream's fumble_recovery_tds"
            ),
            query=f"""
                WITH kick AS (
                    SELECT game_id, td_team, td_player_id, fumble_recovery_1_player_id, fumbled_1_team,
                           CASE play_type WHEN 'kickoff' THEN defteam ELSE posteam END AS kicking_team
                    FROM read_parquet('{play}', union_by_name=true)
                    WHERE season >= {STRICT_MIN_SEASON} AND touchdown = 1 AND fumble = 1
                      AND play_type IN ('kickoff', 'punt', 'field_goal', 'extra_point')
                ),
                kick_fumble_recovery AS (
                    SELECT game_id, td_team AS team, td_player_id AS gsis_id, count(*) AS kick_fumble_recovery_tds
                    FROM kick
                    WHERE td_team = kicking_team
                       OR (td_player_id = fumble_recovery_1_player_id AND fumbled_1_team = kicking_team)
                    GROUP BY game_id, td_team, td_player_id
                )
                SELECT p.game_id, p.team, p.gsis_id, p.fumble_recovery_tds, p.offensive_fumble_recovery_tds,
                       p.defensive_fumble_recovery_tds, coalesce(k.kick_fumble_recovery_tds, 0) AS kick_fumble_recovery_tds
                FROM read_parquet('{player_game}') p
                LEFT JOIN kick_fumble_recovery k USING (game_id, team, gsis_id)
                WHERE p.season >= {STRICT_MIN_SEASON}
                  AND coalesce(p.fumble_recovery_tds, 0) IS DISTINCT FROM p.offensive_fumble_recovery_tds
                      + p.defensive_fumble_recovery_tds + coalesce(k.kick_fumble_recovery_tds, 0)
                UNION ALL
                SELECT t.game_id, t.team, NULL, t.fumble_recovery_tds, t.offensive_fumble_recovery_tds,
                       t.defensive_fumble_recovery_tds, coalesce(k.kick_fumble_recovery_tds, 0)
                FROM read_parquet('{team_game}') t
                LEFT JOIN (
                    SELECT game_id, team, sum(kick_fumble_recovery_tds) AS kick_fumble_recovery_tds
                    FROM kick_fumble_recovery GROUP BY game_id, team
                ) k USING (game_id, team)
                WHERE t.season >= {STRICT_MIN_SEASON}
                  AND coalesce(t.fumble_recovery_tds, 0) IS DISTINCT FROM t.offensive_fumble_recovery_tds
                      + t.defensive_fumble_recovery_tds + coalesce(k.kick_fumble_recovery_tds, 0)
            """,
        ),
        DataCheck(
            name="core_points_allowed_excluding_offense_agrees_with_opponent_stats",
            severity="error",
            description=f"For {STRICT_MIN_SEASON}+, the opponent defensive touchdowns and safeties that team_game takes off points_allowed equal the opponent's own def_tds + defensive_fumble_recovery_tds and def_safeties, and points_allowed_excluding_offense lies between 0 and points_allowed",
            query=f"""
                SELECT t.game_id, t.team, t.points_allowed, t.points_allowed_excluding_offense,
                       t.opponent_defensive_td_points, o.def_tds, o.defensive_fumble_recovery_tds,
                       t.opponent_safety_points, o.def_safeties
                FROM read_parquet('{team_game}') t
                LEFT JOIN read_parquet('{team_game}') o ON o.game_id = t.game_id AND o.team = t.opponent
                WHERE t.season >= {STRICT_MIN_SEASON}
                  AND (
                      t.opponent_defensive_td_points
                          IS DISTINCT FROM 6 * (o.def_tds + o.defensive_fumble_recovery_tds)
                      OR t.opponent_safety_points IS DISTINCT FROM 2 * o.def_safeties
                      OR t.points_allowed_excluding_offense IS NULL
                      OR t.points_allowed_excluding_offense NOT BETWEEN 0 AND t.points_allowed
                  )
            """,
        ),
        DataCheck(
            name="core_game_depth_chart_covers_played_games",
            severity="error",
            description=f"For {STRICT_MIN_SEASON}+, every played team-game has game_depth_chart rows",
            query=f"""
                WITH played AS (
                    SELECT game_id, home_team AS team FROM read_parquet('{game}')
                    WHERE season >= {STRICT_MIN_SEASON} AND home_score IS NOT NULL
                    UNION ALL
                    SELECT game_id, away_team FROM read_parquet('{game}')
                    WHERE season >= {STRICT_MIN_SEASON} AND home_score IS NOT NULL
                )
                SELECT played.game_id, played.team
                FROM played
                WHERE NOT EXISTS (
                    SELECT 1 FROM read_parquet('{game_depth}') gdc
                    WHERE gdc.game_id = played.game_id AND gdc.team = played.team
                )
            """,
        ),
        DataCheck(
            name="core_game_depth_chart_names_the_starting_quarterback",
            severity="error",
            description="For each kind of chart in game_depth_chart, the quarterback listed first is game.home_qb_id / away_qb_id in at least 75% of played team-games",
            query=f"""
                WITH first_quarterback AS (
                    SELECT game_id, team, source_kind, arg_min(gsis_id, (depth_rank, pos_slot)) AS chart_qb_id
                    FROM read_parquet('{game_depth}')
                    WHERE depth_position = 'QB'
                    GROUP BY game_id, team, source_kind
                ),
                starters AS (
                    SELECT game_id, home_team AS team, home_qb_id AS qb_id FROM read_parquet('{game}')
                    WHERE home_score IS NOT NULL
                    UNION ALL
                    SELECT game_id, away_team, away_qb_id FROM read_parquet('{game}')
                    WHERE home_score IS NOT NULL
                )
                SELECT c.source_kind, count(*) AS played_team_games,
                       count(*) FILTER (WHERE c.chart_qb_id = s.qb_id) AS chart_names_the_starter
                FROM starters s
                JOIN first_quarterback c USING (game_id, team)
                GROUP BY c.source_kind
                HAVING count(*) >= 100 AND count(*) FILTER (WHERE c.chart_qb_id = s.qb_id) < 0.75 * count(*)
            """,
        ),
        DataCheck(
            name="core_anchor_games_exact",
            severity="error",
            description="Pinned real NFL anchor games match measured ground truth (team codes, UTC kickoffs, trades, OT, snaps, NGS, depth charts, starting quarterbacks)",
            query=f"""
                WITH g AS (SELECT * FROM read_parquet('{game}')),
                     tg AS (SELECT * FROM read_parquet('{team_game}')),
                     pg AS (SELECT * FROM read_parquet('{player_game}')),
                     dc AS (SELECT * FROM read_parquet('{depth}'))
                -- Anchor 1: 2015_01_CIN_OAK (OAK -> LV, EDT 16:25 -> 20:25Z, Derek Carr snaps)
                SELECT 'anchor_1_2015_oak_game' AS anchor, g.game_id AS key_id
                FROM g
                WHERE g.game_id = '2015_01_CIN_OAK'
                  AND (
                      g.home_team IS DISTINCT FROM 'LV'
                      OR g.away_team IS DISTINCT FROM 'CIN'
                      OR g.home_score IS DISTINCT FROM 13
                      OR g.away_score IS DISTINCT FROM 33
                      OR strftime(g.kickoff_utc AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%SZ') IS DISTINCT FROM '2015-09-13T20:25:00Z'
                  )
                UNION ALL
                SELECT 'anchor_1_2015_oak_carr', g.game_id
                FROM g
                LEFT JOIN pg ON g.game_id = pg.game_id AND pg.gsis_id = '00-0031280'
                WHERE g.game_id = '2015_01_CIN_OAK'
                  AND (
                      pg.gsis_id IS NULL
                      OR pg.team IS DISTINCT FROM 'LV'
                      OR pg.passing_yards IS DISTINCT FROM 61
                      OR pg.offense_snaps IS DISTINCT FROM 23
                  )
                UNION ALL
                -- Anchor 2a & 2b: EDT (17:00Z) vs EST (18:00Z) for 13:00 ET kickoffs
                SELECT 'anchor_2a_edt_kickoff', g.game_id
                FROM g
                WHERE g.game_id = '2025_01_ARI_NO'
                  AND strftime(g.kickoff_utc AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%SZ') IS DISTINCT FROM '2025-09-07T17:00:00Z'
                UNION ALL
                SELECT 'anchor_2b_est_kickoff', g.game_id
                FROM g
                WHERE g.game_id = '2025_10_BAL_MIN'
                  AND strftime(g.kickoff_utc AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%SZ') IS DISTINCT FROM '2025-11-09T18:00:00Z'
                UNION ALL
                -- Anchor 3: Davante Adams 2024 trade (LV -> NYJ, snaps & stats exact)
                SELECT 'anchor_3_adams_trade', g.game_id
                FROM g
                LEFT JOIN pg ON g.game_id = pg.game_id AND pg.gsis_id = '00-0031381'
                WHERE g.game_id = '2024_03_CAR_LV'
                  AND (
                      pg.gsis_id IS NULL
                      OR pg.team IS DISTINCT FROM 'LV'
                      OR pg.receiving_yards IS DISTINCT FROM 40
                      OR pg.offense_snaps IS DISTINCT FROM 61
                  )
                UNION ALL
                SELECT 'anchor_3_adams_trade', g.game_id
                FROM g
                LEFT JOIN pg ON g.game_id = pg.game_id AND pg.gsis_id = '00-0031381'
                WHERE g.game_id = '2024_15_NYJ_JAX'
                  AND (
                      pg.gsis_id IS NULL
                      OR pg.team IS DISTINCT FROM 'NYJ'
                      OR pg.receiving_yards IS DISTINCT FROM 198
                      OR pg.receiving_tds IS DISTINCT FROM 2
                      OR pg.offense_snaps IS DISTINCT FROM 54
                  )
                UNION ALL
                -- Anchor 4: Super Bowl LVIII OT (2023_22_SF_KC) + NGS SB week 23->22 join
                SELECT 'anchor_4_sb58_mahomes', g.game_id
                FROM g
                LEFT JOIN pg ON g.game_id = pg.game_id AND pg.gsis_id = '00-0033873'
                WHERE g.game_id = '2023_22_SF_KC'
                  AND (
                      pg.gsis_id IS NULL
                      OR pg.passing_yards IS DISTINCT FROM 333
                      OR pg.rushing_yards IS DISTINCT FROM 66
                      OR pg.offense_snaps IS DISTINCT FROM 79
                      OR pg.ngs_pass_attempts IS DISTINCT FROM 46
                  )
                UNION ALL
                -- Anchor 5: 2025 snapshot depth chart strictly before kickoff
                SELECT 'anchor_5_depth_chart_asof', g.game_id
                FROM g
                WHERE g.game_id = '2025_10_ARI_SEA'
                  AND NOT EXISTS (
                      SELECT 1 FROM dc
                      WHERE dc.team = 'SEA' AND dc.depth_position = 'QB' AND dc.pos_rank = 1
                        AND dc.gsis_id = '00-0034869'
                        AND dc.snapshot_utc = (
                            SELECT max(dc2.snapshot_utc) FROM dc dc2
                            WHERE dc2.team = 'SEA' AND dc2.snapshot_utc < g.kickoff_utc
                        )
                  )
                UNION ALL
                -- Anchor 6 & 8: 2024_13_CLE_DEN (Jameis Winston 497 yds + DEN team defense 2 pick-sixes)
                SELECT 'anchor_6_winston_497', g.game_id
                FROM g
                LEFT JOIN pg ON g.game_id = pg.game_id AND pg.gsis_id = '00-0031503'
                WHERE g.game_id = '2024_13_CLE_DEN'
                  AND (
                      pg.gsis_id IS NULL
                      OR pg.passing_yards IS DISTINCT FROM 497
                      OR pg.passing_tds IS DISTINCT FROM 4
                      OR pg.passing_interceptions IS DISTINCT FROM 3
                      OR pg.passing_2pt_conversions IS DISTINCT FROM 1
                  )
                UNION ALL
                SELECT 'anchor_8_den_team_defense', g.game_id
                FROM g
                LEFT JOIN tg ON g.game_id = tg.game_id AND tg.team = 'DEN'
                WHERE g.game_id = '2024_13_CLE_DEN'
                  AND (
                      tg.team IS NULL
                      OR tg.points_scored IS DISTINCT FROM 41
                      OR tg.points_allowed IS DISTINCT FROM 32
                      OR tg.def_sacks IS DISTINCT FROM 3
                      OR tg.def_interceptions IS DISTINCT FROM 3
                      OR tg.def_tds IS DISTINCT FROM 2
                  )
                UNION ALL
                -- Cleveland allowed 41, 12 of them on Denver's two interception returns; the two kicks after count.
                SELECT 'anchor_8_cle_points_allowed_excluding_offense', g.game_id
                FROM g
                LEFT JOIN tg ON g.game_id = tg.game_id AND tg.team = 'CLE'
                WHERE g.game_id = '2024_13_CLE_DEN'
                  AND (
                      tg.points_allowed IS DISTINCT FROM 41
                      OR tg.points_allowed_excluding_offense IS DISTINCT FROM 29
                  )
                UNION ALL
                -- Anchor 7: Saquon Barkley 2024_09_JAX_PHI
                SELECT 'anchor_7_barkley_159', g.game_id
                FROM g
                LEFT JOIN pg ON g.game_id = pg.game_id AND pg.gsis_id = '00-0034844'
                WHERE g.game_id = '2024_09_JAX_PHI'
                  AND (
                      pg.gsis_id IS NULL
                      OR pg.rushing_yards IS DISTINCT FROM 159
                      OR pg.receiving_yards IS DISTINCT FROM 40
                      OR pg.rushing_fumbles_lost IS DISTINCT FROM 1
                  )
                UNION ALL
                -- Anchor 9: Jake Moody 2024_01_NYJ_SF (2 FG in every DK distance bracket + 2 PAT)
                SELECT 'anchor_9_moody_kicker', g.game_id
                FROM g
                LEFT JOIN pg ON g.game_id = pg.game_id AND pg.gsis_id = '00-0038562'
                WHERE g.game_id = '2024_01_NYJ_SF'
                  AND (
                      pg.gsis_id IS NULL
                      OR pg.fg_made IS DISTINCT FROM 6
                      OR pg.pat_made IS DISTINCT FROM 2
                      OR (coalesce(pg.fg_made_0_19, 0) + coalesce(pg.fg_made_20_29, 0) + coalesce(pg.fg_made_30_39, 0)) IS DISTINCT FROM 2
                      OR pg.fg_made_40_49 IS DISTINCT FROM 2
                      OR (coalesce(pg.fg_made_50_59, 0) + coalesce(pg.fg_made_60_, 0)) IS DISTINCT FROM 2
                  )
                UNION ALL
                -- Anchor 10: Cade Otton 2025_03_NYJ_TB (66 snaps, no target: a row that only snap_counts supplies)
                SELECT 'anchor_10_otton_snaps_without_a_stat', g.game_id
                FROM g
                LEFT JOIN pg ON g.game_id = pg.game_id AND pg.gsis_id = '00-0038129'
                WHERE g.game_id = '2025_03_NYJ_TB'
                  AND (
                      pg.gsis_id IS NULL
                      OR pg.team IS DISTINCT FROM 'TB'
                      OR pg.offense_snaps IS DISTINCT FROM 66
                      OR pg.targets IS DISTINCT FROM 0
                  )
                UNION ALL
                SELECT 'anchor_11_brees_started', g.game_id
                FROM g
                WHERE g.game_id = '2019_18_MIN_NO' AND g.home_qb_id IS DISTINCT FROM '00-0020531'
                UNION ALL
                SELECT 'anchor_12_pryor_started', g.game_id
                FROM g
                WHERE g.game_id = '2013_03_OAK_DEN' AND g.away_qb_id IS DISTINCT FROM '00-0028825'
            """,
        ),
    ]

    if (
        (clean_dir / "ngs_passing" / "ngs_passing.parquet").exists()
        and (clean_dir / "ngs_rushing" / "ngs_rushing.parquet").exists()
        and (clean_dir / "ngs_receiving" / "ngs_receiving.parquet").exists()
    ):
        checks.append(
            DataCheck(
                name="core_ngs_weekly_join_complete",
                severity="error",
                description="All weekly NGS rows (after SB week 22->21 / 23->22 mapping) join into player_game with 0 misses",
                query=f"""
                    WITH ngs_all AS (
                        SELECT 'passing' AS kind, season, {NGS_WEEK_AS_SCHEDULE_WEEK} AS week,
                               player_gsis_id AS gsis_id
                        FROM read_parquet('{clean_ngs_pass}') WHERE week > 0
                        UNION ALL
                        SELECT 'rushing', season, {NGS_WEEK_AS_SCHEDULE_WEEK}, player_gsis_id
                        FROM read_parquet('{clean_ngs_rush}') WHERE week > 0
                        UNION ALL
                        SELECT 'receiving', season, {NGS_WEEK_AS_SCHEDULE_WEEK}, player_gsis_id
                        FROM read_parquet('{clean_ngs_rec}') WHERE week > 0
                    )
                    SELECT ngs_all.kind, ngs_all.season, ngs_all.week, ngs_all.gsis_id
                    FROM ngs_all
                    LEFT JOIN read_parquet('{player_game}') pg USING (season, week, gsis_id)
                    WHERE pg.gsis_id IS NULL
                """,
            )
        )

    # expected_fantasy_points_week comes from ffverse's independent play-by-play build, so player_game cross-checks keys, teams, receptions and scoring (section 2.14 of docs/DATA_VERIFICATION.md).
    expected_points_dir = clean_dir / "expected_fantasy_points_week"
    if any(expected_points_dir.glob("*.parquet")):
        clean_expected_points = sql_path(expected_points_dir / "*.parquet")
        checks += [
            DataCheck(
                name="core_expected_points_rows_in_player_game",
                severity="error",
                description="Every expected_fantasy_points_week row has a player_game row of the same player, game and team",
                query=f"""
                    SELECT ep.game_id, ep.player_id AS gsis_id, ep.posteam, pg.team
                    FROM read_parquet('{clean_expected_points}', union_by_name=true) ep
                    LEFT JOIN read_parquet('{player_game}') pg
                      ON pg.game_id = ep.game_id AND pg.gsis_id = ep.player_id
                    WHERE pg.gsis_id IS NULL OR {normalize_franchise_code_sql("ep.posteam")} IS DISTINCT FROM pg.team
                """,
            ),
            DataCheck(
                name="core_expected_points_agree_on_receptions",
                severity="error",
                description="Per season, at least 99.5% of expected_fantasy_points_week rows have player_game's receptions",
                query=f"""
                    SELECT pg.season, count(*) AS matched_rows,
                           count(*) FILTER (WHERE ep.receptions IS DISTINCT FROM pg.receptions) AS receptions_differ
                    FROM read_parquet('{clean_expected_points}', union_by_name=true) ep
                    JOIN read_parquet('{player_game}') pg
                      ON pg.game_id = ep.game_id AND pg.gsis_id = ep.player_id
                    GROUP BY pg.season
                    HAVING count(*) FILTER (WHERE ep.receptions IS DISTINCT FROM pg.receptions) > 0.005 * count(*)
                """,
            ),
            DataCheck(
                name="core_expected_points_actual_agrees_with_ppr",
                severity="error",
                description="Per season, at least 95% of player_game rows with expected points have ffverse's actual points (expected plus over expected) within 0.1 of fantasy_points_ppr",
                query=f"""
                    SELECT season, count(*) AS rows_with_expected_points,
                           count(*) FILTER (WHERE agrees_with_ppr IS NOT TRUE) AS rows_off_ppr
                    FROM (
                        SELECT season,
                               abs(expected_total_fantasy_points + total_fantasy_points_over_expected
                                   - fantasy_points_ppr) <= 0.1 AS agrees_with_ppr
                        FROM read_parquet('{player_game}')
                        WHERE expected_total_fantasy_points IS NOT NULL
                    )
                    GROUP BY season
                    HAVING count(*) FILTER (WHERE agrees_with_ppr IS NOT TRUE) > 0.05 * count(*)
                """,
            ),
        ]

    # From 2001 upstream records team-credited stats (such as penalty safeties) on a null-player row in one game that week, which ingest sets aside (section 2.17 of docs/DATA_VERIFICATION.md).
    set_aside_player_stats_dir = set_aside_dir / "stats_player_week"
    if any(set_aside_player_stats_dir.glob("*.parquet")):
        set_aside_player_stats = sql_path(set_aside_player_stats_dir / "*.parquet")
        checks.append(
            DataCheck(
                name="core_safeties_add_up_each_week",
                severity="warn",
                description="Each week, team_game's safeties equal player_game's plus those of the stat rows set aside for having no player",
                query=f"""
                    WITH team_safeties AS (
                        SELECT season, week, sum(coalesce(def_safeties, 0)) AS safeties
                        FROM read_parquet('{team_game}')
                        GROUP BY ALL
                    ),
                    player_safeties AS (
                        SELECT season, week, sum(coalesce(def_safeties, 0)) AS safeties
                        FROM read_parquet('{player_game}')
                        GROUP BY ALL
                    ),
                    set_aside_safeties AS (
                        SELECT season, week, sum(coalesce(def_safeties, 0)) AS safeties
                        FROM read_parquet('{set_aside_player_stats}', union_by_name=true)
                        GROUP BY ALL
                    )
                    SELECT t.season, t.week, t.safeties AS team_safeties, coalesce(p.safeties, 0) AS player_safeties,
                           coalesce(s.safeties, 0) AS set_aside_safeties
                    FROM team_safeties t
                    LEFT JOIN player_safeties p USING (season, week)
                    LEFT JOIN set_aside_safeties s USING (season, week)
                    WHERE t.safeties != coalesce(p.safeties, 0) + coalesce(s.safeties, 0)
                """,
            )
        )

    if participation_seasons:
        # Upstream switched personnel strings from position groups to individual positions in 2023 (section 2.11 of docs/DATA_VERIFICATION.md).
        checks.extend(
            [
                DataCheck(
                    name="core_personnel_counts_steady_across_seasons",
                    severity="error",
                    description="In every season with participation, 1 RB and 1 TE are on 40-80% of pass and run plays, and defenses average 4.5-5.2 defensive backs",
                    query=f"""
                        WITH season_summary AS (
                            SELECT season, count(*) AS plays,
                                   count(offense_rb_count) AS with_off_rb_count,
                                   count(defense_db_count) AS with_def_db_count,
                                   avg((offense_rb_count = 1 AND offense_te_count = 1)::INTEGER) AS raw_share_1_rb_1_te,
                                   avg(defense_db_count) AS raw_average_defensive_backs
                            FROM read_parquet('{play}', union_by_name=true)
                            WHERE season IN ({participation_seasons_sql}) AND play_type IN ('pass', 'run')
                            GROUP BY season
                        )
                        SELECT season, plays,
                               round(raw_share_1_rb_1_te, 3) AS share_1_rb_1_te,
                               round(raw_average_defensive_backs, 2) AS average_defensive_backs
                        FROM season_summary
                        WHERE with_off_rb_count = 0
                           OR with_def_db_count = 0
                           OR (
                               plays >= 1000
                               AND (
                                   raw_share_1_rb_1_te IS NULL OR raw_share_1_rb_1_te NOT BETWEEN 0.4 AND 0.8
                                   OR raw_average_defensive_backs IS NULL
                                   OR raw_average_defensive_backs NOT BETWEEN 4.5 AND 5.2
                               )
                           )
                    """,
                ),
                DataCheck(
                    name="core_starting_qb_took_the_first_snap",
                    severity="error",
                    description="In seasons with participation, when one quarterback on the team's roster was on the field for its first pass, run, kneel or spike other than a two-point try and dropped back in the game, he is game.home_qb_id / away_qb_id",
                    query=f"""
                        WITH first_snap AS (
                            SELECT game_id, posteam AS team, any_value(season) AS season, any_value(week) AS week,
                                   arg_min(offense_players, (order_sequence, play_id)) AS players
                            FROM read_parquet('{play}', union_by_name=true)
                            WHERE season IN ({participation_seasons_sql})
                              AND play_type IN ('pass', 'run', 'qb_kneel', 'qb_spike') AND offense_players IS NOT NULL
                              AND two_point_conv_result IS NULL
                            GROUP BY game_id, posteam
                        ),
                        on_the_field AS (
                            SELECT game_id, team, season, week, unnest(string_split(players, ';')) AS gsis_id
                            FROM first_snap
                        ),
                        quarterback_on_the_field AS (
                            SELECT f.game_id, f.team, min(r.gsis_id) AS qb_id, count(*) AS quarterbacks
                            FROM on_the_field f
                            JOIN read_parquet('{player_week_availability}') r
                              ON r.season = f.season AND r.week = f.week AND r.team = f.team
                             AND r.gsis_id = f.gsis_id AND r.roster_position = 'QB'
                            GROUP BY f.game_id, f.team
                        ),
                        dropped_back AS (
                            SELECT DISTINCT game_id, posteam AS team, coalesce(passer_player_id, rusher_player_id) AS qb_id
                            FROM read_parquet('{play}', union_by_name=true)
                            WHERE season IN ({participation_seasons_sql}) AND qb_dropback = 1
                        ),
                        starters AS (
                            SELECT game_id, home_team AS team, home_qb_id AS qb_id FROM read_parquet('{game}')
                            WHERE home_score IS NOT NULL
                            UNION ALL
                            SELECT game_id, away_team, away_qb_id FROM read_parquet('{game}')
                            WHERE home_score IS NOT NULL
                        )
                        SELECT q.game_id, q.team, q.qb_id AS quarterback_on_the_field, s.qb_id AS game_qb_id
                        FROM quarterback_on_the_field q
                        JOIN dropped_back d ON d.game_id = q.game_id AND d.team = q.team AND d.qb_id = q.qb_id
                        JOIN starters s ON s.game_id = q.game_id AND s.team = q.team
                        WHERE q.quarterbacks = 1 AND s.qb_id IS DISTINCT FROM q.qb_id
                        ORDER BY q.game_id, q.team
                    """,
                ),
                DataCheck(
                    name="core_play_participation_coverage",
                    severity="error",
                    description="In seasons where pbp_participation is published, at least 98% of pass and run plays carry participation fields and derived counts",
                    query=f"""
                        SELECT season, count(*) AS scrimmage_plays,
                               count(offense_personnel) AS with_off_personnel,
                               count(defense_personnel) AS with_def_personnel,
                               count(offense_formation) AS with_off_formation,
                               count(defenders_in_box) AS with_box,
                               count(offense_players) AS with_off_players,
                               count(defense_players) AS with_def_players,
                               count(offense_rb_count) AS with_off_rb_count,
                               count(defense_db_count) AS with_def_db_count
                        FROM read_parquet('{play}', union_by_name=true)
                        WHERE season IN ({participation_seasons_sql})
                          AND play_type IN ('pass', 'run')
                        GROUP BY season
                        HAVING count(*) >= 1000
                           AND (count(offense_personnel) < 0.98 * count(*)
                                OR count(defense_personnel) < 0.98 * count(*)
                                OR count(offense_formation) < 0.98 * count(*)
                                OR count(defenders_in_box) < 0.98 * count(*)
                                OR count(offense_players) < 0.98 * count(*)
                                OR count(defense_players) < 0.98 * count(*)
                                OR count(offense_rb_count) < 0.98 * count(*)
                                OR count(defense_db_count) < 0.98 * count(*))
                    """,
                ),
            ]
        )

    if any((clean_dir / "ftn_charting").glob("*.parquet")):
        checks.append(
            DataCheck(
                name="core_play_ftn_coverage_since_2023",
                severity="error",
                description="From 2023 onward, games in clean/ftn_charting with 50+ eligible plays fill FTN play-action, hash, and QB location on every eligible play and read_thrown on every pass",
                query=f"""
                    WITH charted_games AS (
                        SELECT DISTINCT nflverse_game_id AS game_id
                        FROM read_parquet('{clean_ftn}', union_by_name=true)
                    )
                    SELECT p.season, p.game_id,
                           count(*) FILTER (WHERE p.play_type IN ({_FTN_CHARTED_PLAY_TYPES})) AS eligible_plays,
                           count(p.ftn_is_play_action) FILTER (WHERE p.play_type IN ({_FTN_CHARTED_PLAY_TYPES})) AS with_pa,
                           count(p.ftn_starting_hash) FILTER (WHERE p.play_type IN ({_FTN_CHARTED_PLAY_TYPES})) AS with_hash,
                           count(p.ftn_qb_location) FILTER (WHERE p.play_type IN ({_FTN_CHARTED_PLAY_TYPES})) AS with_qb_loc,
                           count(*) FILTER (WHERE p.play_type = 'pass') AS pass_plays,
                           count(p.ftn_read_thrown) FILTER (WHERE p.play_type = 'pass') AS with_read_thrown
                    FROM read_parquet('{play}', union_by_name=true) p
                    JOIN charted_games cg USING (game_id)
                    WHERE p.season >= 2023
                    GROUP BY p.season, p.game_id
                    HAVING eligible_plays >= 50
                       AND (
                           with_pa != eligible_plays
                           OR with_hash != eligible_plays
                           OR with_qb_loc != eligible_plays
                           OR with_read_thrown != pass_plays
                       )
                """,
            )
        )

    checks.append(
        DataCheck(
            name="core_play_tackle_with_assist_consistent",
            severity="error",
            description=f"For {STRICT_MIN_SEASON}+, tackle_with_assist = 1 iff tackle_with_assist_1_player_id is non-null",
            query=f"""
                SELECT game_id, play_id, tackle_with_assist, tackle_with_assist_1_player_id
                FROM read_parquet('{play}', union_by_name=true)
                WHERE season >= {STRICT_MIN_SEASON}
                  AND coalesce(tackle_with_assist = 1, false) IS DISTINCT FROM (tackle_with_assist_1_player_id IS NOT NULL)
            """,
        )
    )

    dk_rules = load_draftkings_rules()
    checks.append(
        DataCheck(
            name="dk_kicker_buckets_exact",
            severity="error",
            description=f"For {STRICT_MIN_SEASON}+, player_game.fg_made equals the sum of its six FG distance buckets",
            query=f"""
                SELECT game_id, gsis_id, fg_made,
                       (coalesce(fg_made_0_19, 0) + coalesce(fg_made_20_29, 0) + coalesce(fg_made_30_39, 0)
                        + coalesce(fg_made_40_49, 0) + coalesce(fg_made_50_59, 0)
                        + coalesce(fg_made_60_, 0)) AS bucket_sum
                FROM read_parquet('{player_game}')
                WHERE season >= {STRICT_MIN_SEASON}
                  AND coalesce(fg_made, 0) IS DISTINCT FROM (
                      coalesce(fg_made_0_19, 0) + coalesce(fg_made_20_29, 0) + coalesce(fg_made_30_39, 0)
                      + coalesce(fg_made_40_49, 0) + coalesce(fg_made_50_59, 0) + coalesce(fg_made_60_, 0)
                  )
            """,
        )
    )

    dk_offense_pg_sql = offense_points_sql(dk_rules, alias="pg")
    o = dk_rules.offense
    ppr_expected_dk_sql = (
        f"(CAST(pg.fantasy_points_ppr AS DOUBLE)"
        f" + (CAST({float(o.passing_yards) - 0.04!r} AS DOUBLE) * CAST(coalesce(pg.passing_yards, 0) AS DOUBLE))"
        f" + (CAST({float(o.passing_tds) - 4.0!r} AS DOUBLE) * CAST(coalesce(pg.passing_tds, 0) AS DOUBLE))"
        f" + (CASE WHEN coalesce(pg.passing_yards, 0) >= {o.passing_300_yards_bonus.threshold}"
        f" THEN CAST({float(o.passing_300_yards_bonus.points)!r} AS DOUBLE) ELSE 0.0 END)"
        f" + (CAST({float(o.passing_interceptions) + 2.0!r} AS DOUBLE) * CAST(coalesce(pg.passing_interceptions, 0) AS DOUBLE))"
        f" + (CAST({float(o.rushing_yards) - 0.1!r} AS DOUBLE) * CAST(coalesce(pg.rushing_yards, 0) AS DOUBLE))"
        f" + (CAST({float(o.rushing_tds) - 6.0!r} AS DOUBLE) * CAST(coalesce(pg.rushing_tds, 0) AS DOUBLE))"
        f" + (CASE WHEN coalesce(pg.rushing_yards, 0) >= {o.rushing_100_yards_bonus.threshold}"
        f" THEN CAST({float(o.rushing_100_yards_bonus.points)!r} AS DOUBLE) ELSE 0.0 END)"
        f" + (CAST({float(o.receiving_yards) - 0.1!r} AS DOUBLE) * CAST(coalesce(pg.receiving_yards, 0) AS DOUBLE))"
        f" + (CAST({float(o.receiving_tds) - 6.0!r} AS DOUBLE) * CAST(coalesce(pg.receiving_tds, 0) AS DOUBLE))"
        f" + (CASE WHEN coalesce(pg.receiving_yards, 0) >= {o.receiving_100_yards_bonus.threshold}"
        f" THEN CAST({float(o.receiving_100_yards_bonus.points)!r} AS DOUBLE) ELSE 0.0 END)"
        f" + (CAST({float(o.receptions) - 1.0!r} AS DOUBLE) * CAST(coalesce(pg.receptions, 0) AS DOUBLE))"
        f" + (CAST({float(o.fumbles_lost)!r} AS DOUBLE) * CAST(coalesce(pg.fumbles_lost_total, 0) AS DOUBLE)"
        f"    + 2.0 * CAST(coalesce(pg.sack_fumbles_lost, 0) + coalesce(pg.rushing_fumbles_lost, 0) + coalesce(pg.receiving_fumbles_lost, 0) AS DOUBLE))"
        f" + (CAST({float(o.two_point_conversions) - 2.0!r} AS DOUBLE) * CAST(coalesce(pg.passing_2pt_conversions, 0) + coalesce(pg.rushing_2pt_conversions, 0) + coalesce(pg.receiving_2pt_conversions, 0) AS DOUBLE))"
        f" + (CAST({float(o.return_tds) - 6.0!r} AS DOUBLE) * CAST(coalesce(pg.special_teams_tds, 0) AS DOUBLE))"
        f" + (CAST({float(o.offensive_fumble_recovery_tds)!r} AS DOUBLE) * CAST(coalesce(pg.offensive_fumble_recovery_tds, 0) AS DOUBLE)))"
    )
    checks.append(
        DataCheck(
            name="dk_offense_reconciles_ppr",
            severity="error",
            description=f"For {STRICT_MIN_SEASON}+, DraftKings offensive points match fantasy_points_ppr plus documented rule deltas",
            query=f"""
                SELECT pg.game_id, pg.gsis_id, pg.fantasy_points_ppr,
                       {dk_offense_pg_sql} AS dk_offense_points,
                       {ppr_expected_dk_sql} AS expected_from_ppr
                FROM read_parquet('{player_game}') pg
                WHERE pg.season >= {STRICT_MIN_SEASON}
                  AND (
                      pg.fantasy_points_ppr IS NULL
                      OR abs(({dk_offense_pg_sql}) - ({ppr_expected_dk_sql})) > 1e-6
                  )
            """,
        )
    )

    dk_kicker_pg_sql = kicker_points_sql(dk_rules, alias="pg")
    dk_dst_tg_sql = dst_points_sql(dk_rules, alias="tg")
    offense_anchor_queries = [
        f"""
        SELECT '{label}' AS anchor, g.game_id, '{gsis_id}' AS entity_id,
               pg.fantasy_points_ppr AS actual_ppr,
               {dk_offense_pg_sql} AS actual_dk,
               CAST({expected_dk!r} AS DOUBLE) AS expected_dk
        FROM g
        LEFT JOIN pg ON g.game_id = pg.game_id AND pg.gsis_id = '{gsis_id}'
        WHERE g.game_id = '{game_id}'
          AND (
              pg.gsis_id IS NULL
              OR pg.fantasy_points_ppr IS NULL
              OR abs(CAST(pg.fantasy_points_ppr AS DOUBLE) - CAST({expected_ppr!r} AS DOUBLE)) > 1e-6
              OR abs(({dk_offense_pg_sql}) - CAST({expected_dk!r} AS DOUBLE)) > 1e-6
          )
        """
        for label, game_id, gsis_id, expected_ppr, expected_dk in _DK_OFFENSE_ANCHORS
    ]
    dst_anchor_queries = [
        f"""
        SELECT '{label}' AS anchor, g.game_id, '{team}' AS entity_id,
               CAST(NULL AS DOUBLE) AS actual_ppr,
               {dk_dst_tg_sql} AS actual_dk,
               CAST({expected_dk!r} AS DOUBLE) AS expected_dk
        FROM g
        LEFT JOIN tg ON g.game_id = tg.game_id AND tg.team = '{team}'
        WHERE g.game_id = '{game_id}'
          AND (
              tg.team IS NULL
              OR ({dk_dst_tg_sql}) IS NULL
              OR abs(({dk_dst_tg_sql}) - CAST({expected_dk!r} AS DOUBLE)) > 1e-6
          )
        """
        for label, game_id, team, expected_dk in _DK_DST_ANCHORS
    ]
    kicker_anchor_query = f"""
        SELECT 'anchor_9_moody_dk' AS anchor, g.game_id, '00-0038562' AS entity_id,
               CAST(NULL AS DOUBLE) AS actual_ppr,
               {dk_kicker_pg_sql} AS actual_dk,
               CAST(26.0 AS DOUBLE) AS expected_dk
        FROM g
        LEFT JOIN pg ON g.game_id = pg.game_id AND pg.gsis_id = '00-0038562'
        WHERE g.game_id = '2024_01_NYJ_SF'
          AND (
              pg.gsis_id IS NULL
              OR abs(({dk_kicker_pg_sql}) - 26.0) > 1e-6
          )
    """
    checks.append(
        DataCheck(
            name="dk_anchor_scores_exact",
            severity="error",
            description="Pinned Section 5 anchor games match exact PPR and DraftKings offense, kicker, and DST scores",
            query=f"""
                WITH g AS (SELECT game_id FROM read_parquet('{game}')),
                     pg AS (SELECT * FROM read_parquet('{player_game}')),
                     tg AS (SELECT * FROM read_parquet('{team_game}'))
                {" UNION ALL ".join([*offense_anchor_queries, *dst_anchor_queries, kicker_anchor_query])}
            """,
        )
    )

    return checks


_FORBIDDEN_FEATURE_COLUMNS = frozenset(
    {
        "home_score",
        "away_score",
        "points_scored",
        "points_allowed",
        "result",
        "total",
        "overtime",
        "box_scores_add_up",
        "temp",
        "wind",
        "home_qb_id",
        "away_qb_id",
        "roster_status",
        "career_position",
        "latest_team",
        "years_of_experience",
    }
)
_TEAM_FEATURE_FALLBACK_FLOATS = (
    "team_implied_total",
    "team_vig_free_win_probability",
    "off_plays_per_game_l8",
    "def_draftkings_dst_points_per_game_l8",
    "target_draftkings_dst_points",
)
_PLAYER_FEATURE_FALLBACK_FLOATS = (
    "offense_pct_l8",
    "receiving_target_share_l8",
    "draftkings_offense_points_l8",
    "target_draftkings_offense_points",
)
_PER_GAME_COLUMNS_WITHOUT_A_STEADY_LEAGUE_MEAN = frozenset(
    {
        "def_draftkings_dst_points_per_game_l3",
        "def_draftkings_dst_points_per_game_l8",
        "def_draftkings_dst_points_per_game_season",
        "def_fumble_recoveries_per_game_l8",
        "def_interceptions_per_game_l8",
        "def_sacks_per_game_l3",
        "def_sacks_per_game_season",
        "def_takeaways_per_game_l3",
        "def_takeaways_per_game_season",
        "def_td_and_safety_events_per_game_l16",
        "def_te_draftkings_points_allowed_per_game_season",
        "off_goalline_plays_per_game_l8",
    }
)
_LEAGUE_MEAN_BAND_FLOOR = 0.75
_SEASON_WINDOW_GAMES_HELD_TO_THE_BAND = 3


def build_feature_validation_checks(
    features_dir: Path,
    core_dir: Path,
    table_keys: Mapping[str, Sequence[str]],
    *,
    draftkings_path: Path = DEFAULT_DRAFTKINGS_PATH,
    connection: duckdb.DuckDBPyConnection | None = None,
) -> list[DataCheck]:
    """Publish-time validation and anti-leakage checks on staged or published `data/features/` tables."""
    team_features = sql_path(features_dir / "team_game_features.parquet")
    player_features = sql_path(features_dir / "player_game_features.parquet")
    table_paths = {
        "team_game_features": team_features,
        "player_game_features": player_features,
    }
    if set(table_keys) != set(table_paths):
        raise ValueError(f"table_keys {sorted(table_keys)} does not match {sorted(table_paths)}")

    core_game = sql_path(core_dir / "game.parquet")
    core_player_game = sql_path(core_dir / "player_game.parquet")

    dk_rules = load_draftkings_rules(draftkings_path)
    dk_off_pg_sql = offense_points_sql(dk_rules, alias="pg")

    tf_cols = _describe_parquet_columns(connection, team_features)
    pf_cols = _describe_parquet_columns(connection, player_features)
    tf_floats = _float_columns_for_parquet(tf_cols, _TEAM_FEATURE_FALLBACK_FLOATS)
    pf_floats = _float_columns_for_parquet(pf_cols, _PLAYER_FEATURE_FALLBACK_FLOATS)
    tf_per_game = [col for col in (tf_cols or {}) if "_per_game_" in col]
    unsteady_per_game_sql = ", ".join(f"'{col}'" for col in sorted(_PER_GAME_COLUMNS_WITHOUT_A_STEADY_LEAGUE_MEAN))
    per_game_league_mean_ratios = f"""
        WITH team_rows AS (
            SELECT *,
                   count(*) FILTER (WHERE is_played) OVER (
                       PARTITION BY season, team ORDER BY kickoff_utc, game_id
                       ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
                   ) AS games_played_earlier_this_season
            FROM read_parquet('{team_features}')
        ),
        weekly_league_means AS (
            SELECT season, week,
                   min(games_played_earlier_this_season) AS fewest_games_played_earlier,
                   max(games_played_earlier_this_season) AS most_games_played_earlier,
                   bool_or(is_played) AS a_game_was_played,
                   {", ".join(f'avg("{col}") AS "{col}"' for col in tf_per_game)}
            FROM team_rows
            GROUP BY season, week
            HAVING count(*) >= 20
        ),
        league_means AS (
            SELECT *,
                   column_name NOT IN ({unsteady_per_game_sql}) AND (
                       NOT ends_with(column_name, '_season')
                       OR fewest_games_played_earlier >= {_SEASON_WINDOW_GAMES_HELD_TO_THE_BAND}
                   ) AS held_to_the_band
            FROM weekly_league_means
            UNPIVOT INCLUDE NULLS (
                league_mean FOR column_name IN (COLUMNS(* EXCLUDE (
                    season, week, fewest_games_played_earlier, most_games_played_earlier, a_game_was_played
                )))
            )
        ),
        reference_means AS (
            SELECT seasons.season, held.column_name, median(held.league_mean) AS reference_league_mean
            FROM (SELECT DISTINCT season FROM league_means) seasons
            JOIN league_means held
              ON held.held_to_the_band AND held.season BETWEEN seasons.season - 2 AND seasons.season
            GROUP BY seasons.season, held.column_name
        ),
        league_mean_ratios AS (
            SELECT lm.*, r.reference_league_mean, lm.league_mean / r.reference_league_mean AS ratio_to_reference
            FROM league_means lm
            LEFT JOIN reference_means r USING (season, column_name)
        )
    """

    forbidden_found = sorted(
        f"{table_name}.{col}"
        for table_name, cols in (("team_game_features", tf_cols or {}), ("player_game_features", pf_cols or {}))
        for col in cols
        if col in _FORBIDDEN_FEATURE_COLUMNS
    )
    forbidden_sql = (
        " UNION ALL ".join(f"SELECT '{item}' AS forbidden_column" for item in forbidden_found)
        if forbidden_found
        else "SELECT CAST(NULL AS VARCHAR) AS forbidden_column WHERE false"
    )

    return [
        DataCheck(
            name="features_one_game_per_player_week",
            severity="error",
            description="No player has player_game_features rows in two games of the same week",
            query=f"""
                SELECT season, week, gsis_id, list(game_id ORDER BY game_id) AS game_ids
                FROM read_parquet('{player_features}')
                GROUP BY season, week, gsis_id
                HAVING count(*) > 1
            """,
        ),
        DataCheck(
            name="features_offensive_snap_takers_on_active_roster",
            severity="error",
            description="In each season with >= 200 played player_game_features rows, at most 0.5% of them have on_active_roster false and an offensive snap (core.player_game.offense_snaps > 0)",
            query=f"""
                SELECT pf.season, count(*) AS played_rows,
                       count(*) FILTER (WHERE pg.offense_snaps > 0 AND NOT coalesce(pf.on_active_roster, false))
                           AS snap_takers_off_the_active_roster
                FROM read_parquet('{player_features}') pf
                LEFT JOIN read_parquet('{core_player_game}') pg USING (game_id, gsis_id)
                WHERE pf.is_played
                GROUP BY pf.season
                HAVING count(*) >= 200
                   AND count(*) FILTER (WHERE pg.offense_snaps > 0 AND NOT coalesce(pf.on_active_roster, false)) > 0.005 * count(*)
            """,
        ),
        DataCheck(
            name="features_no_post_kickoff_columns_exposed",
            severity="error",
            description="No post-kickoff game column or today-snapshot player/roster status column is exposed in feature tables",
            query=forbidden_sql,
        ),
        DataCheck(
            name="features_candidate_recall_of_dk_points",
            severity="error",
            description="Per season with >= 100 played skill rows, player_game_features captures >= 99.8% (2016) and >= 99.95% (2017+) of realized skill DraftKings points",
            query=f"""
                WITH pg_skill AS (
                    SELECT pg.season, pg.game_id, pg.gsis_id, {dk_off_pg_sql} AS dk_pts
                    FROM read_parquet('{core_player_game}') pg
                    JOIN read_parquet('{core_game}') g USING (game_id)
                    WHERE pg.season >= {STRICT_MIN_SEASON}
                      AND coalesce(g.box_scores_add_up, false)
                      AND pg.roster_position IN ('QB', 'RB', 'WR', 'TE')
                ),
                by_season AS (
                    SELECT p.season,
                           count(*) AS skill_rows,
                           sum(p.dk_pts) AS total_pts,
                           sum(p.dk_pts) FILTER (WHERE pf.gsis_id IS NOT NULL) AS captured_pts
                    FROM pg_skill p
                    LEFT JOIN read_parquet('{player_features}') pf USING (game_id, gsis_id)
                    GROUP BY p.season
                )
                SELECT season, skill_rows, round(total_pts, 2) AS total_pts, round(captured_pts, 2) AS captured_pts
                FROM by_season
                WHERE skill_rows >= 100
                  AND total_pts > 0
                  AND captured_pts / total_pts < CASE WHEN season = 2016 THEN 0.998 ELSE 0.9995 END
            """,
        ),
        DataCheck(
            name="features_no_nonfinite_floats_and_valid_ranges",
            severity="error",
            description="Zero NaN/Inf across all float feature columns, and bounded rate/probability features lie in [0, 1]",
            query=f"""
                SELECT 'team_nonfinite' AS check_kind, game_id, team AS entity_id
                FROM read_parquet('{team_features}')
                WHERE {_nonfinite_where_sql(tf_floats)}
                UNION ALL
                SELECT 'player_nonfinite', game_id, gsis_id
                FROM read_parquet('{player_features}')
                WHERE {_nonfinite_where_sql(pf_floats)}
                UNION ALL
                SELECT 'team_bounds', game_id, team
                FROM read_parquet('{team_features}')
                WHERE (team_vig_free_win_probability IS NOT NULL AND team_vig_free_win_probability NOT BETWEEN 0.0 AND 1.0)
                   OR (off_neutral_pass_rate_l8 IS NOT NULL AND off_neutral_pass_rate_l8 NOT BETWEEN 0.0 AND 1.0)
                   OR (off_sack_rate_suffered_l8 IS NOT NULL AND off_sack_rate_suffered_l8 NOT BETWEEN 0.0 AND 1.0)
                   OR (def_sack_rate_forced_l8 IS NOT NULL AND def_sack_rate_forced_l8 NOT BETWEEN 0.0 AND 1.0)
                UNION ALL
                SELECT 'player_bounds', game_id, gsis_id
                FROM read_parquet('{player_features}')
                WHERE (prior_candidate_active_rate_l8 IS NOT NULL AND prior_candidate_active_rate_l8 NOT BETWEEN 0.0 AND 1.0)
                   OR (offense_pct_l8 IS NOT NULL AND offense_pct_l8 NOT BETWEEN 0.0 AND 1.000001)
                   OR (offense_pct_ewma IS NOT NULL AND offense_pct_ewma NOT BETWEEN 0.0 AND 1.000001)
                   OR (completion_pct_l8 IS NOT NULL AND completion_pct_l8 NOT BETWEEN 0.0 AND 1.0)
                   OR (catch_rate_l8 IS NOT NULL AND catch_rate_l8 NOT BETWEEN 0.0 AND 1.000001)
                   OR (team_carry_share_l8 IS NOT NULL AND team_carry_share_l8 NOT BETWEEN 0.0 AND 1.000001)
            """,
        ),
        DataCheck(
            name="features_week5_plus_rolling_coverage",
            severity="error",
            description=(
                "In every season with 200+ played team_game_features rows from week 5, off_plays_per_game_l8 and "
                "def_draftkings_dst_points_per_game_l8 are filled on all of them, and in every season with 200+ played "
                "player_game_features rows from week 5 of listed starters on the active roster not ruled Out or "
                "Doubtful, offense_pct_l8 and draftkings_offense_points_l8 are both filled on at least 90% of them"
            ),
            query=f"""
                SELECT 'team_wk5_nulls' AS scope, season, count(*) AS rows_checked,
                       count(*) FILTER (
                           WHERE off_plays_per_game_l8 IS NULL OR def_draftkings_dst_points_per_game_l8 IS NULL
                       ) AS missing_rows
                FROM read_parquet('{team_features}')
                WHERE week >= 5 AND is_played
                GROUP BY season
                HAVING count(*) >= 200 AND missing_rows > 0
                UNION ALL
                SELECT 'starter_wk5_nulls', season, count(*),
                       count(*) FILTER (WHERE offense_pct_l8 IS NULL OR draftkings_offense_points_l8 IS NULL)
                FROM read_parquet('{player_features}')
                WHERE week >= 5 AND is_played AND is_listed_starter AND on_active_roster
                  AND coalesce(report_status, '') NOT IN ('Out', 'Doubtful')
                GROUP BY season
                HAVING count(*) >= 200
                   AND count(*) FILTER (WHERE offense_pct_l8 IS NULL OR draftkings_offense_points_l8 IS NULL) > 0.10 * count(*)
            """,
        ),
        DataCheck(
            name="features_per_game_league_means_near_their_median",
            severity="error",
            description=(
                "On every (season, week) with 20+ team_game_features rows, the league mean of each rolling *_per_game_* "
                "column is filled (a _season window's in a week whose every team played a game earlier that season, "
                "and it is empty in a week whose no team did), and for each column held to the band it lies between "
                f"{_LEAGUE_MEAN_BAND_FLOOR} and 1/{_LEAGUE_MEAN_BAND_FLOOR} times its reference, the median of the "
                "column's weekly league means held to the band in that season and the two before it, so a lake's first "
                "season is compared with itself and its second with the first two. A _season window "
                f"is held to the band from the week whose every team played {_SEASON_WINDOW_GAMES_HELD_TO_THE_BAND} "
                f"games earlier that season. The {len(_PER_GAME_COLUMNS_WITHOUT_A_STEADY_LEAGUE_MEAN)} columns of "
                "_PER_GAME_COLUMNS_WITHOUT_A_STEADY_LEAGUE_MEAN in nfl_lake/checks.py are not held to the band, as "
                "their weekly ratio to the reference did not stay 4 standard deviations inside it when measured "
                "(docs/DATA_VERIFICATION.md 3.4); features_per_game_league_means_four_sd_inside_the_band lists a held "
                "column whose ratio no longer does"
            ),
            query=f"""
                {per_game_league_mean_ratios}
                SELECT season, week, column_name, round(league_mean, 3) AS league_mean,
                       round(reference_league_mean, 3) AS reference_league_mean
                FROM league_mean_ratios
                WHERE CASE
                    WHEN held_to_the_band THEN league_mean IS NULL
                        OR league_mean NOT BETWEEN {_LEAGUE_MEAN_BAND_FLOOR} * reference_league_mean
                                               AND reference_league_mean / {_LEAGUE_MEAN_BAND_FLOOR}
                    WHEN NOT ends_with(column_name, '_season') OR fewest_games_played_earlier > 0
                        THEN league_mean IS NULL
                    WHEN most_games_played_earlier = 0 THEN league_mean IS NOT NULL
                    ELSE false
                END
                ORDER BY season, week, column_name
            """,
        ),
        DataCheck(
            name="features_per_game_league_means_four_sd_inside_the_band",
            severity="warn",
            description=(
                "For each column features_per_game_league_means_near_their_median holds to the band, the band's limits "
                "lie at least 4 standard deviations of the column's weekly ratio to its reference from that ratio's "
                "mean, over the weeks held to the band in which a game was played (a week with none repeats each "
                "team's latest window). A _season window's weeks are judged in groups by the games every team played "
                "earlier that season (1, 2, 3 to 6, 7 or more), as a mean over fewer games spreads more"
            ),
            query=f"""
                {per_game_league_mean_ratios},
                played_weeks_held AS (
                    SELECT column_name, ratio_to_reference,
                           CASE
                               WHEN NOT ends_with(column_name, '_season') THEN NULL
                               WHEN fewest_games_played_earlier >= 7 THEN '7 or more'
                               WHEN fewest_games_played_earlier >= 3 THEN '3 to 6'
                               ELSE fewest_games_played_earlier::VARCHAR
                           END AS games_every_team_played_earlier
                    FROM league_mean_ratios
                    WHERE held_to_the_band AND a_game_was_played
                )
                SELECT column_name, games_every_team_played_earlier, count(ratio_to_reference) AS weeks_held,
                       round(avg(ratio_to_reference), 3) AS mean_ratio,
                       round(stddev_samp(ratio_to_reference), 4) AS sd_of_ratio,
                       round((avg(ratio_to_reference) - {_LEAGUE_MEAN_BAND_FLOOR}) / stddev_samp(ratio_to_reference), 2)
                           AS sds_above_the_floor,
                       round((1 / {_LEAGUE_MEAN_BAND_FLOOR} - avg(ratio_to_reference)) / stddev_samp(ratio_to_reference), 2)
                           AS sds_below_the_ceiling
                FROM played_weeks_held
                GROUP BY column_name, games_every_team_played_earlier
                HAVING least(avg(ratio_to_reference) - {_LEAGUE_MEAN_BAND_FLOOR},
                             1 / {_LEAGUE_MEAN_BAND_FLOOR} - avg(ratio_to_reference))
                       < 4 * stddev_samp(ratio_to_reference)
                ORDER BY column_name, games_every_team_played_earlier
            """,
        ),
        DataCheck(
            name="features_expected_qb_pregame_integrity",
            severity="error",
            description="expected_starting_qb_id matches the actual starter in >= 88% of played team-games (>= 200 games), and in at most 60% of the 2016-2024 team-games whose starter differs from the team's previous game that season (>= 100 games), of which a pick made before kickoff gets about half",
            query=f"""
                WITH played_qbs AS (
                    SELECT tf.game_id, tf.season, tf.week, tf.team, tf.kickoff_utc,
                           tf.expected_starting_qb_id,
                           CASE WHEN tf.is_designated_home THEN g.home_qb_id ELSE g.away_qb_id END AS actual_qb_id
                    FROM read_parquet('{team_features}') tf
                    JOIN read_parquet('{core_game}') g USING (game_id)
                    WHERE tf.is_played
                ),
                with_prev AS (
                    SELECT *,
                           lag(actual_qb_id) OVER (PARTITION BY season, team ORDER BY kickoff_utc, game_id) AS prev_qb_id
                    FROM played_qbs
                )
                SELECT 'low_overall_accuracy' AS issue, count(*) AS games,
                       count(*) FILTER (WHERE expected_starting_qb_id = actual_qb_id) AS matched
                FROM with_prev
                HAVING count(*) >= 200
                   AND count(*) FILTER (WHERE expected_starting_qb_id = actual_qb_id) < 0.88 * count(*)
                UNION ALL
                SELECT 'weekly_era_switch_leakage', count(*),
                       count(*) FILTER (WHERE expected_starting_qb_id = actual_qb_id)
                FROM with_prev
                WHERE season BETWEEN 2016 AND 2024
                  AND prev_qb_id IS NOT NULL AND actual_qb_id != prev_qb_id
                HAVING count(*) >= 100
                   AND count(*) FILTER (WHERE expected_starting_qb_id = actual_qb_id) > 0.60 * count(*)
            """,
        ),
        DataCheck(
            name="features_expected_starting_qb_agrees_across_tables",
            severity="error",
            description="The player_game_features rows of a team-game with is_expected_starting_qb true are exactly the one row of its team_game_features expected_starting_qb_id, and none when that is empty",
            query=f"""
                WITH flagged AS (
                    SELECT game_id, team, list(gsis_id ORDER BY gsis_id) AS flagged_gsis_ids
                    FROM read_parquet('{player_features}')
                    WHERE is_expected_starting_qb
                    GROUP BY game_id, team
                )
                SELECT game_id, team, tf.expected_starting_qb_id, f.flagged_gsis_ids
                FROM read_parquet('{team_features}') tf
                FULL OUTER JOIN flagged f USING (game_id, team)
                WHERE f.flagged_gsis_ids IS DISTINCT FROM
                      CASE WHEN tf.expected_starting_qb_id IS NOT NULL THEN [tf.expected_starting_qb_id] END
                ORDER BY game_id, team
            """,
        ),
    ]
