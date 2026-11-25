"""The DuckDB check runner, and the checks on the clean layer and the core tables that gate a publish.

Every check is a DuckDB SQL query that returns failing rows (0 rows = pass). Hard rules (`error`) block
publishing; soft rules (`warn`) report anomalies without blocking the build. Rules and thresholds come from
`docs/DATA_VERIFICATION.md`, measured on the full 1999-2026 nflverse lake.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Literal

import duckdb

CheckSeverity = Literal["error", "warn"]

NFL_FRANCHISE_CODES = (
    "ARI",
    "ATL",
    "BAL",
    "BUF",
    "CAR",
    "CHI",
    "CIN",
    "CLE",
    "DAL",
    "DEN",
    "DET",
    "GB",
    "HOU",
    "IND",
    "JAX",
    "KC",
    "LA",
    "LAC",
    "LV",
    "MIA",
    "MIN",
    "NE",
    "NO",
    "NYG",
    "NYJ",
    "PHI",
    "PIT",
    "SEA",
    "SF",
    "TB",
    "TEN",
    "WAS",
)
_TEAM_SQL_LIST = ", ".join(f"'{code}'" for code in NFL_FRANCHISE_CODES)
# The columns that identify a row of each core table.
CORE_TABLE_KEYS = {
    "game": ("game_id",),
    "team_game": ("game_id", "team"),
    "player": ("gsis_id",),
    "player_game": ("game_id", "gsis_id"),
    "play": ("game_id", "play_id"),
    "player_week_availability": ("season", "week", "team", "gsis_id"),
    "depth_chart_snapshot": ("snapshot_utc", "team", "pos_id", "pos_rank"),
    "depth_chart_week": ("season", "week", "game_type", "team", "gsis_id", "formation", "depth_position", "depth_rank"),
    "game_depth_chart": ("game_id", "team", "formation", "depth_position", "pos_slot", "depth_rank", "player_key"),
}
_HISTORICAL_PLAYLESS_GAMES = "'1999_01_BAL_STL', '2000_03_SD_KC', '2000_06_BUF_MIA'"
# Played games whose team stats do not add up to the score: the three above have none, upstream merges both teams of
# 16 Jacksonville home games into the visitor's row, and 2011_13_DET_NO counts each team's rushing touchdowns twice.
_GAMES_WHOSE_BOX_SCORES_DO_NOT_ADD_UP = (
    _HISTORICAL_PLAYLESS_GAMES
    + ", '2001_01_PIT_JAX', '2001_02_TEN_JAX', '2001_03_CLE_JAX', '2001_06_BUF_JAX', '2001_09_CIN_JAX'"
    + ", '2001_11_BAL_JAX', '2001_12_GB_JAX', '2001_16_KC_JAX', '2002_01_IND_JAX', '2002_04_NYJ_JAX'"
    + ", '2002_05_PHI_JAX', '2002_08_HOU_JAX', '2002_10_WAS_JAX', '2002_13_PIT_JAX', '2002_14_CLE_JAX'"
    + ", '2002_16_TEN_JAX', '2011_13_DET_NO'"
)
# Seasons whose participation lists hold other than 11 players on hundreds of plays: mostly 9 or 10 in 2016, and a
# twelfth id on most plays of some teams in 2018 and 2019 (section 2.11 of docs/DATA_VERIFICATION.md).
_SEASONS_WITH_PARTICIPATION_COUNTS_OFF = "2016, 2018, 2019"
# The first season in which every cross-source identity holds with no exception; section 6 of
# docs/DATA_VERIFICATION.md gives the measurements.
STRICT_MIN_SEASON = 2016
# Next Gen Stats counts the Pro Bowl week, so it numbers the Super Bowl one week later than the schedule does.
NGS_WEEK_AS_SCHEDULE_WEEK = (
    "CASE WHEN season_type = 'POST' AND ((season <= 2020 AND week = 22) OR (season >= 2021 AND week = 23)) "
    "THEN week - 1 ELSE week END"
)
# Play-by-play's weather text, such as 'Cloudy Temp: 59° F, Humidity: 77%, Wind: SSE 8 mph': degrees and mph.
TEMPERATURE_IN_WEATHER_TEXT = r"Temp: (-?\d+)"
WIND_IN_WEATHER_TEXT = r"Wind:\s*(?:[A-Za-z/-]+(?:\s+[A-Za-z/-]+)*\s+)?(\d+)(?:\s*-\s*\d+)?\s*(?:gusts?[^,]*?)?\s*mph"
_SAMPLE_ROW_LIMIT = 5  # failing rows kept from each check to show what failed


@dataclass(frozen=True)
class DataCheck:
    name: str
    severity: CheckSeverity
    description: str
    query: str  # SQL query returning failing rows; 0 rows means the check passed.


@dataclass(frozen=True)
class CheckOutcome:
    name: str
    severity: CheckSeverity
    description: str
    failure_count: int
    columns: list[str]
    sample_rows: list[tuple]
    query_error: str | None = None  # why the check could not be run, e.g. a file it reads has lost a column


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


def sql_path(path: Path) -> str:
    return path.as_posix().replace("'", "''")


def run_checks(connection: duckdb.DuckDBPyConnection, checks: Sequence[DataCheck]) -> CheckReport:
    """Execute every check query and capture failing row counts plus a few sample rows.

    A query that cannot be run (a file it reads is unreadable or has lost a column) is recorded on its outcome and
    the remaining checks still run.
    """
    outcomes: list[CheckOutcome] = []
    for check in checks:
        try:
            relation = connection.sql(check.query)
            failing_rows = relation.fetchall()
            columns = list(relation.columns)
            query_error = None
        except duckdb.Error as error:
            failing_rows, columns, query_error = [], [], str(error).partition("\n")[0]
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


def clean_text_sql(column_expr: str) -> str:
    """The text without the spaces, tabs and line breaks around it, and NULL where nothing is left."""
    return f"NULLIF(trim({column_expr}, ' ' || chr(9) || chr(10) || chr(13)), '')"


def depth_chart_slot_sql(depth_position_expr: str, position_expr: str) -> str:
    """The slot a weekly depth chart lists a player in: upstream's `depth_position` or the player's position
    where upstream names no slot (a line break and spaces on 1.5% of rows, 2016-2024), with `'PK'` normalized to `'K'`."""
    slot = f"coalesce({clean_text_sql(depth_position_expr)}, {position_expr})"
    return f"CASE {slot} WHEN 'PK' THEN 'K' ELSE {slot} END"


def normalize_franchise_code_sql(column_expr: str) -> str:
    """Normalize every historical/NGS NFL team code to the 32 current codes, turning blanks into NULL."""
    return (
        f"CASE NULLIF({column_expr}, '') "
        "WHEN 'OAK' THEN 'LV' "
        "WHEN 'SD' THEN 'LAC' "
        "WHEN 'STL' THEN 'LA' "
        "WHEN 'LAR' THEN 'LA' "
        f"ELSE NULLIF({column_expr}, '') END"
    )


def snap_counts_with_player_sql(clean_dir: Path, core_dir: Path) -> str:
    """A query of every snap_counts row with the gsis id of the player it is about, NULL where none is safe.

    Each row keeps the PFR id it came with, which is also how PFR's advanced stats name that player in that game.

    snap_counts names a player by PFR id only. Where the weekly roster of that week and team pairs the PFR id with a
    gsis id, the roster decides; the opponent's roster does not, because it can give the id to a namesake on the
    other side. Otherwise player.pfr_id decides, unless it names someone else: upstream gives a few PFR ids to an
    older player of the same name. Such a match is refused when the season falls outside that player's career, or
    when the roster of that week lists the player with a third team and with neither team of the game. A listing as
    cut (`CUT`) does not count, since a released player can sign elsewhere that week.

    A row still without a player goes to the one player of that team in that game with the same name and a stat
    line but no snaps, as the 2024 Detroit snaps of Chris Smith, whose PFR id `players` gives to a tackle of 2002.
    Section 2.8 of docs/DATA_VERIFICATION.md has the measurements.
    """
    snaps = sql_path(clean_dir / "snap_counts" / "*.parquet")
    player_stats = sql_path(clean_dir / "stats_player_week" / "*.parquet")
    rosters = sql_path(clean_dir / "weekly_rosters" / "*.parquet")
    game = sql_path(core_dir / "game.parquet")
    player = sql_path(core_dir / "player.parquet")
    return f"""
        WITH listing AS (
            SELECT sn.game_id, g.season, g.week, NULLIF(sn.pfr_player_id, '') AS pfr_id,
                   {normalize_franchise_code_sql("sn.team")} AS team,
                   {normalize_franchise_code_sql("sn.opponent")} AS opponent,
                   sn.offense_snaps, sn.offense_pct, sn.defense_snaps, sn.defense_pct, sn.st_snaps, sn.st_pct,
                   sn.player AS snap_name, sn.position AS snap_pos
            FROM read_parquet('{snaps}') sn
            JOIN read_parquet('{game}') g USING (game_id)
            WHERE coalesce(sn.offense_snaps, 0) + coalesce(sn.defense_snaps, 0) + coalesce(sn.st_snaps, 0) > 0
        ),
        roster AS (
            SELECT CAST(season AS INTEGER) AS season, CAST(week AS INTEGER) AS week, {normalize_franchise_code_sql("team")} AS team,
                   NULLIF(gsis_id, '') AS gsis_id, NULLIF(pfr_id, '') AS pfr_id, status,
                   NULLIF(trim(full_name), '') AS full_name
            FROM read_parquet('{rosters}', union_by_name=true)
            WHERE NULLIF(gsis_id, '') IS NOT NULL
        ),
        roster_pfr AS (
            SELECT season, week, team, pfr_id, min(gsis_id) AS gsis_id
            FROM roster
            WHERE pfr_id IS NOT NULL
            GROUP BY season, week, team, pfr_id
            HAVING count(DISTINCT gsis_id) = 1
        ),
        named AS (
        SELECT listing.*,
               coalesce(
                   on_team.gsis_id,
                   CASE WHEN listing.season BETWEEN p.rookie_season - 1 AND p.last_season + 1
                         AND (
                             EXISTS (
                                 SELECT 1 FROM roster r
                                 WHERE r.season = listing.season AND r.week = listing.week AND r.gsis_id = p.gsis_id
                                   AND r.team IN (listing.team, listing.opponent)
                             )
                             OR (
                                 NOT EXISTS (
                                     SELECT 1 FROM roster r
                                     WHERE r.season = listing.season AND r.week = listing.week AND r.gsis_id = p.gsis_id
                                       AND r.status IS DISTINCT FROM 'CUT'
                                 )
                                 AND NOT (
                                     listing.season >= {STRICT_MIN_SEASON}
                                     AND listing.snap_pos IN ('C', 'G', 'T', 'OL', 'OT', 'OG')
                                     AND p.career_position IN ('CB', 'DB', 'S', 'FS', 'SS', 'SAF', 'LB', 'ILB', 'MLB', 'OLB', 'DE', 'DT', 'NT', 'DL')
                                 )
                                 AND NOT (
                                     listing.season >= {STRICT_MIN_SEASON}
                                     AND listing.snap_pos IN ('CB', 'DB', 'S', 'FS', 'SS', 'SAF', 'LB', 'ILB', 'MLB', 'OLB', 'DE', 'DT', 'NT', 'DL')
                                     AND p.career_position IN ('C', 'G', 'T', 'OL', 'OT', 'OG')
                                 )
                             )
                         )
                        THEN p.gsis_id
                   END
               ) AS player_id
        FROM listing
        LEFT JOIN roster_pfr on_team
          ON on_team.season = listing.season AND on_team.week = listing.week
         AND on_team.team = listing.team AND on_team.pfr_id = listing.pfr_id
        LEFT JOIN read_parquet('{player}') p ON NULLIF(p.pfr_id, '') = listing.pfr_id
        ),
        rescued AS (
            SELECT named.game_id, named.pfr_id, s.player_id
            FROM named
            JOIN read_parquet('{player_stats}') s
              ON s.game_id = named.game_id AND {normalize_franchise_code_sql("s.team")} = named.team
             AND s.player_display_name = named.snap_name
            WHERE named.player_id IS NULL
              AND NOT EXISTS (
                  SELECT 1 FROM named other WHERE other.game_id = named.game_id AND other.player_id = s.player_id
              )
            QUALIFY count(*) OVER (PARTITION BY named.game_id, named.pfr_id) = 1
                AND count(*) OVER (PARTITION BY named.game_id, s.player_id) = 1
        ),
        after_stat AS (
            SELECT named.*, coalesce(named.player_id, rescued.player_id) AS resolved_player_id
            FROM named
            LEFT JOIN rescued USING (game_id, pfr_id)
        ),
        rescued_roster AS (
            SELECT a.game_id, a.pfr_id, r.gsis_id AS player_id
            FROM after_stat a
            JOIN roster r
              ON r.season = a.season AND r.week = a.week AND r.team = a.team
             AND lower(r.full_name) = lower(trim(a.snap_name))
            WHERE a.resolved_player_id IS NULL
              AND r.full_name IS NOT NULL
              AND NOT EXISTS (
                  SELECT 1 FROM after_stat other
                  WHERE other.game_id = a.game_id AND other.resolved_player_id = r.gsis_id
              )
            QUALIFY count(*) OVER (PARTITION BY a.game_id, a.pfr_id) = 1
                AND count(*) OVER (PARTITION BY a.game_id, r.gsis_id) = 1
        )
        SELECT after_stat.* EXCLUDE (snap_name, snap_pos, player_id, resolved_player_id),
               coalesce(after_stat.resolved_player_id, rescued_roster.player_id) AS player_id
        FROM after_stat
        LEFT JOIN rescued_roster USING (game_id, pfr_id)
    """


def build_clean_readiness_checks(clean_dir: Path, *, as_of_date: date | None = None) -> list[DataCheck]:
    """Readiness checks across the datasets in `data/clean/`."""
    cutoff_date = (as_of_date or datetime.now(UTC).date()) - timedelta(days=2)
    cutoff_sql = cutoff_date.isoformat()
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
        checks.append(
            DataCheck(
                name="clean_ftn_in_season_lag",
                severity="warn",
                description="Played games since 2022 not yet charted in ftn_charting",
                query=f"""
                    SELECT g.game_id, g.season, g.week
                    FROM read_parquet('{sched}') g
                    LEFT JOIN (SELECT DISTINCT nflverse_game_id AS game_id FROM read_parquet('{ftn}')) f USING (game_id)
                    WHERE g.season >= 2022 AND g.home_score IS NOT NULL AND f.game_id IS NULL
                    ORDER BY g.season, g.week, g.game_id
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


def build_core_validation_checks(core_dir: Path, clean_dir: Path, set_aside_dir: Path) -> list[DataCheck]:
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

    clean_schedules = sql_path(clean_dir / "schedules" / "games.parquet")
    clean_players = sql_path(clean_dir / "players" / "players.parquet")
    clean_depth = sql_path(clean_dir / "depth_charts_snapshot" / "*.parquet")
    clean_depth_week = sql_path(clean_dir / "depth_charts_week" / "*.parquet")
    clean_pbp = sql_path(clean_dir / "pbp" / "*.parquet")
    clean_player_stats = sql_path(clean_dir / "stats_player_week" / "*.parquet")
    clean_snaps = sql_path(clean_dir / "snap_counts" / "*.parquet")
    clean_ngs_pass = sql_path(clean_dir / "ngs_passing" / "ngs_passing.parquet")
    clean_ngs_rush = sql_path(clean_dir / "ngs_rushing" / "ngs_rushing.parquet")
    clean_ngs_rec = sql_path(clean_dir / "ngs_receiving" / "ngs_receiving.parquet")

    checks = [
        # 1. Table shape & join safety ---------------------------------------------------------------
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
                for table_name, key_columns in CORE_TABLE_KEYS.items()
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
        # A player is in one game a week, so a second game that week belongs to someone else with the same PFR id.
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
        # A team whose rows miss the roster, or a roster week joined to the wrong game, would show here: every
        # passer with 10 or more attempts from 2016 to 2026 is a QB on that week's roster (6,045 of 6,045).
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
        # Upstream uses `position` for a player's position today (players, player stats) and for his position that
        # week (weekly rosters), and core gives each its own name in every table. Measured on 25 Nov 2026: the names
        # and both positions agree on every row, and the two positions differ from each other on 53% of rows, so a
        # table that carried the wrong one under either name fails here.
        DataCheck(
            name="core_player_labels_agree_across_tables",
            severity="error",
            description="player_game's full_name and career_position are player's, and its roster_position is player_week_availability's, on at least 99% of rows",
            query=f"""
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
                    JOIN read_parquet('{player_week_availability}') a USING (season, week, team, gsis_id)
                    WHERE a.roster_status IS NOT NULL  -- a player only on the injury report has that report's position
                )
                WHERE rows_differing > 0.01 * rows_compared
            """,
        ),
        # Upstream changed the personnel strings in 2023, and a filter on the old string found no play after it. The
        # counts read both formats, so what they say about a season stays in a narrow band (2016-2025: 1 RB and 1 TE
        # on 58.8-64.7% of plays, 4.77-4.89 defensive backs on average).
        DataCheck(
            name="core_personnel_counts_steady_across_seasons",
            severity="error",
            description="In every season with participation, 1 RB and 1 TE are on 40-80% of pass and run plays, and defenses average 4.5-5.2 defensive backs",
            query=f"""
                SELECT season, count(*) AS plays,
                       round(avg((offense_rb_count = 1 AND offense_te_count = 1)::INTEGER), 3) AS share_1_rb_1_te,
                       round(avg(defense_db_count), 2) AS average_defensive_backs
                FROM read_parquet('{play}')
                WHERE play_type IN ('pass', 'run') AND offense_rb_count IS NOT NULL AND defense_db_count IS NOT NULL
                GROUP BY season
                HAVING count(*) >= 1000
                   AND (avg((offense_rb_count = 1 AND offense_te_count = 1)::INTEGER) NOT BETWEEN 0.4 AND 0.8
                        OR avg(defense_db_count) NOT BETWEEN 4.5 AND 5.2)
            """,
        ),
        # A list with a twelfth player, or only 9 or 10, misleads on-field and route features. Upstream's lists are
        # off on hundreds of plays in three seasons; in 2017 and 2020-2025 no team-season has more than 8 such plays.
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
        # Next Gen Stats publishes these four from 0 to 100 and player_game divides them by 100. A median outside
        # 0.05-1 means upstream changed the scale (measured medians 0.152, 0.645, 0.200 and 0.261).
        DataCheck(
            name="core_ngs_percentages_from_0_to_1",
            severity="error",
            description="The median of each Next Gen Stats percentage in player_game lies between 0.05 and 1",
            query=f"""
                SELECT *
                FROM (
                    SELECT median(ngs_pass_aggressiveness) AS pass_aggressiveness,
                           median(ngs_pass_expected_completion_pct) AS pass_expected_completion,
                           median(ngs_rush_pct_8_box) AS rush_8_in_the_box,
                           median(ngs_rec_intended_air_yards_share) AS receiving_intended_air_yards_share
                    FROM read_parquet('{player_game}')
                )
                WHERE NOT (pass_aggressiveness BETWEEN 0.05 AND 1 AND pass_expected_completion BETWEEN 0.05 AND 1
                           AND rush_8_in_the_box BETWEEN 0.05 AND 1 AND receiving_intended_air_yards_share BETWEEN 0.05 AND 1)
            """,
        ),
        # game fills a missing temperature from play-by-play's weather text. Where the schedule has one too, the two
        # agree within 3 degrees in 98.8% of games; a change to the text would show here first.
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
        # A chart listed under the wrong team would show here. Measured 2016-2024: every player of every weekly chart
        # is on that team's weekly roster in the same season.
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
        # The weekly files carry no time, so the order is read from the quarterbacks: when a team starts a new one,
        # the chart of that game still lists the previous starter first (2016-2024: 72.5% of 483 such games, the new
        # starter 23.0%). The chart of the following week, made after the game, lists the new starter first (62.0%
        # against 34.2%), so a join that gave a game a later chart would fail here.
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
        # From 2022 play_id is out of the order of play on enough plays that, sorted by it, a score goes down on
        # 227-275 plays a season. Sorted by order_sequence (filled from 2001) and then play_id, it goes down on none.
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
        # 2. Standardization -------------------------------------------------------------------------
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
            description="In every season, the median injury_report_modified_utc falls between 13:00 and 18:00 US Eastern",
            query=f"""
                WITH report_time AS (
                    SELECT season, injury_report_modified_utc AT TIME ZONE 'America/New_York' AS eastern
                    FROM read_parquet('{player_week_availability}')
                    WHERE injury_report_modified_utc IS NOT NULL
                )
                SELECT season, count(*) AS reports,
                       round(median(hour(eastern) + minute(eastern) / 60.0), 2) AS median_eastern_hour
                FROM report_time
                GROUP BY season
                HAVING median(hour(eastern) + minute(eastern) / 60.0) NOT BETWEEN 13 AND 18
            """,
        ),
        # 3. Totals that must agree across sources -------------------------------------------------------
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
        # A team's players who were on the field for every offensive snap all have that team's snap count. A player
        # put on the other team still has the other team's count.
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
        # 4. Domain sanity bounds --------------------------------------------------------------------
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
        # A warning, not an error: a stadium can change its surface during a season (Gillette in 2006, NRG in 2015),
        # and upstream sometimes labels one game differently (Arrowhead, week 1 of 2020). Neither should stop a build.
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
            description="No NaN or Infinity values appear in player_game share, snap, NGS, or expected columns",
            query=f"""
                SELECT game_id, gsis_id
                FROM read_parquet('{player_game}')
                WHERE (target_share IS NOT NULL AND NOT isfinite(target_share))
                   OR (air_yards_share IS NOT NULL AND NOT isfinite(air_yards_share))
                   OR (wopr IS NOT NULL AND NOT isfinite(wopr))
                   OR (offense_pct IS NOT NULL AND NOT isfinite(offense_pct))
                   OR (defense_pct IS NOT NULL AND NOT isfinite(defense_pct))
                   OR (st_pct IS NOT NULL AND NOT isfinite(st_pct))
                   OR (expected_total_fantasy_points IS NOT NULL AND NOT isfinite(expected_total_fantasy_points))
                   OR (expected_receptions IS NOT NULL AND NOT isfinite(expected_receptions))
                   OR (ngs_pass_cpoe IS NOT NULL AND NOT isfinite(ngs_pass_cpoe))
                   OR (ngs_rush_ryoe IS NOT NULL AND NOT isfinite(ngs_rush_ryoe))
                   OR (ngs_rec_avg_separation IS NOT NULL AND NOT isfinite(ngs_rec_avg_separation))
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
        # What the betting columns mean, not how they were computed: with home and away exchanged, both parts fail.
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
            name="core_fumble_recovery_tds_split_reconciles",
            severity="error",
            description=f"For {STRICT_MIN_SEASON}+, offensive/defensive scrimmage fumble TDs stay within fumble_recovery_tds and reconcile with team_game",
            query=f"""
                SELECT game_id, gsis_id, team, offensive_fumble_recovery_tds, defensive_fumble_recovery_tds,
                       fumble_recovery_tds
                FROM read_parquet('{player_game}')
                WHERE season >= {STRICT_MIN_SEASON}
                  AND (offensive_fumble_recovery_tds < 0 OR defensive_fumble_recovery_tds < 0
                       OR offensive_fumble_recovery_tds + defensive_fumble_recovery_tds
                          > coalesce(fumble_recovery_tds, 0))
                UNION ALL
                SELECT t.game_id, NULL AS gsis_id, t.team,
                       NULL, t.defensive_fumble_recovery_tds, coalesce(p.def_fr, 0)
                FROM read_parquet('{team_game}') t
                LEFT JOIN (
                    SELECT game_id, team, sum(defensive_fumble_recovery_tds) AS def_fr
                    FROM read_parquet('{player_game}')
                    WHERE season >= {STRICT_MIN_SEASON}
                    GROUP BY game_id, team
                ) p USING (game_id, team)
                WHERE t.season >= {STRICT_MIN_SEASON}
                  AND t.defensive_fumble_recovery_tds IS DISTINCT FROM coalesce(p.def_fr, 0)
            """,
        ),
        # The build counts these from play-by-play; the opponent's own team stats count them a second way.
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
        # A chart attached to the wrong game or team would not name that game's quarterback this often
        # (measured on 25 Nov 2026: weekly charts 86 to 92% a season, snapshots 92 to 94%).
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
        # 5. Pinned real anchor games (enforced whenever those games exist in `core/game`) -----------
        # Every comparison uses `IS DISTINCT FROM` + `LEFT JOIN` from `game` so a dropped row or NULL join column
        # always fails instead of silently evaluating to SQL UNKNOWN.
        DataCheck(
            name="core_anchor_games_exact",
            severity="error",
            description="Pinned real NFL anchor games match measured ground truth (team codes, UTC kickoffs, trades, OT, snaps, NGS, depth charts)",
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
            """,
        ),
    ]

    # NGS weekly join completeness (only when NGS files exist)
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

    # Expected points come from another project's own read of play-by-play, so its rows must name the same
    # players, games and teams as player_game, and its actual stats must agree with ours. Measured 2016-2026: every
    # row has a player_game row, the team agrees on all 109,061, and receptions agree on 99.91-100% a season.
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
        ]

    # From 2001 upstream adds one row a week with no player for what it credits to a team, such as a safety from a
    # penalty in the end zone, filed under one of that week's games; ingest sets it aside. With it, safeties add up
    # in every week from 1999 to 2026, though not in every game.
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

    return checks
