"""The DuckDB check runner, and the checks on the clean layer and the core tables that gate a publish.

Every check is a DuckDB SQL query that returns failing rows (0 rows = pass). Hard rules (`error`) block
publishing; soft rules (`warn`) report anomalies without blocking the build. Rules and thresholds come from
`docs/DATA_VERIFICATION.md`, measured on the full 1999-2026 nflverse lake.
"""

from __future__ import annotations

import json
import logging
import re
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Literal

import duckdb

from nfl_lake.platform.draftkings import load_draftkings_rules, register_draftkings_macros
from nfl_lake.platform.sql import (
    NFL_FRANCHISE_CODES,
    NGS_WEEK_AS_SCHEDULE_WEEK,
    STRICT_MIN_SEASON,
    TEMPERATURE_IN_WEATHER_TEXT,
    WIND_IN_WEATHER_TEXT,
    depth_chart_slot_sql,
    normalize_franchise_code_sql,
    skill_position_sql,
    snap_counts_with_player_sql,
    sql_path,
)

logger = logging.getLogger("nfl_lake")

CheckSeverity = Literal["error", "warn"]

SILVER_NFL_TABLE_KEYS: dict[str, tuple[str, ...]] = {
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


@dataclass(frozen=True)
class DataCheck:
    name: str
    severity: CheckSeverity
    description: str
    query: str


_HISTORICAL_PLAYLESS_GAMES = ("1999_01_BAL_STL", "2000_03_SD_KC", "2000_06_BUF_MIA")
_HISTORICAL_PLAYLESS_GAMES_SQL_LIST = ", ".join(f"'{game_id}'" for game_id in _HISTORICAL_PLAYLESS_GAMES)
# Upstream merges both teams of 16 Jacksonville home games (2001-2002) into the visitor's row (section 2.13 of docs/DATA_VERIFICATION.md).
_GAMES_WHOSE_BOX_SCORES_DO_NOT_ADD_UP = (
    *_HISTORICAL_PLAYLESS_GAMES,
    *[
        "2001_01_PIT_JAX",
        "2001_02_TEN_JAX",
        "2001_03_CLE_JAX",
        "2001_06_BUF_JAX",
        "2001_09_CIN_JAX",
        "2001_11_BAL_JAX",
        "2001_12_GB_JAX",
        "2001_16_KC_JAX",
        "2002_01_IND_JAX",
        "2002_04_NYJ_JAX",
        "2002_05_PHI_JAX",
        "2002_08_HOU_JAX",
        "2002_10_WAS_JAX",
        "2002_13_PIT_JAX",
        "2002_14_CLE_JAX",
        "2002_16_TEN_JAX",
    ],
)
_GAMES_WHOSE_BOX_SCORES_DO_NOT_ADD_UP_SQL_LIST = ", ".join(
    f"'{game_id}'" for game_id in _GAMES_WHOSE_BOX_SCORES_DO_NOT_ADD_UP
)
# Seasons where upstream participation lists hold other than 11 players on hundreds of plays (section 2.11 of docs/DATA_VERIFICATION.md).
_SEASONS_WITH_PARTICIPATION_COUNTS_OFF = "2016, 2018, 2019"
# No in-season FTN pull of a game came later than 52.5 days after its kickoff (section 2.20 of docs/DATA_VERIFICATION.md).
_DAYS_FTN_MAY_TAKE_TO_CHART_A_GAME = 60
_SAMPLE_ROW_LIMIT = 5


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


def _orders_its_rows(connection: duckdb.DuckDBPyConnection, query: str) -> bool:
    parsed = json.loads(connection.execute("SELECT json_serialize_sql(?)", [query]).fetchall()[0][0])
    return not parsed["error"] and any(
        modifier["type"] == "ORDER_MODIFIER" for modifier in parsed["statements"][0]["node"]["modifiers"]
    )


def run_checks(connection: duckdb.DuckDBPyConnection, checks: Sequence[DataCheck]) -> CheckReport:
    """Execute every check query and capture failing row counts plus a few sample rows.

    The sample rows are the first rows in the query's own order. A query with no ORDER BY of its own has its rows
    sorted by all their columns before the sample is taken, so the same failing rows give it the same sample. A query
    that cannot be run (a file it reads is unreadable or has lost a column) is recorded on its outcome and the
    remaining checks still run.
    """
    outcomes: list[CheckOutcome] = []
    for check in checks:
        check_started = time.monotonic()
        try:
            relation = connection.sql(check.query)
            failing_rows = relation.fetchall()
            if len(failing_rows) > 1 and not _orders_its_rows(connection, check.query):
                failing_rows = connection.sql(check.query).order("ALL").fetchall()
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
    """Readiness checks across the datasets in `data/bronze/nflverse/clean/`."""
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

    orphan_sources = " UNION ".join(
        f"SELECT '{name}' AS source, game_id FROM read_parquet('{path}')"
        for name, path in (
            ("pbp", pbp),
            ("stats_player_week", player_stats),
            ("stats_team_week", team_stats),
            ("snap_counts", snaps),
            ("pfr_week_pass", pfr_pass),
            ("pfr_week_rush", pfr_rush),
            ("pfr_week_rec", pfr_rec),
            ("pfr_week_def", pfr_def),
        )
    )
    missing_core_feeds_cte = f"""
        WITH played AS (
            SELECT game_id, season, CAST(gameday AS DATE) AS gameday,
                   max(season) OVER () AS latest_season
            FROM read_parquet('{sched}')
            WHERE home_score IS NOT NULL
        ),
        {
        " , ".join(
            f"{alias} AS (SELECT DISTINCT game_id FROM read_parquet('{path}'))"
            for alias, path in (
                ("pbp_games", pbp),
                ("player_games", player_stats),
                ("team_games", team_stats),
                ("snap_games", snaps),
            )
        )
    },
        missing AS (
            {
        " UNION ALL ".join(
            f"SELECT '{name}' AS missing_from, p.game_id, p.season, p.gameday, p.latest_season "
            f"FROM played p LEFT JOIN {alias} x USING (game_id) "
            f"WHERE {cond} AND x.game_id IS NULL"
            for name, alias, cond in (
                ("pbp", "pbp_games", f"p.game_id NOT IN ({_HISTORICAL_PLAYLESS_GAMES_SQL_LIST})"),
                ("stats_player_week", "player_games", f"p.game_id NOT IN ({_HISTORICAL_PLAYLESS_GAMES_SQL_LIST})"),
                ("stats_team_week", "team_games", f"p.game_id NOT IN ({_HISTORICAL_PLAYLESS_GAMES_SQL_LIST})"),
                ("snap_counts", "snap_games", "p.season >= 2013"),
            )
        )
    }
        )
    """

    checks = [
        _check(
            "clean_reg_game_counts",
            "Completed seasons match expected NFL regular-season game counts (248 / 256 / 272; 271 in 2022)",
            f"""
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
        _check(
            "clean_no_orphan_game_ids",
            "Every game_id in pbp, stats_player_week, stats_team_week, snap_counts, and pfr_week_* exists in schedules",
            f"""
                WITH all_game_ids AS ({orphan_sources})
                SELECT all_game_ids.source, all_game_ids.game_id
                FROM all_game_ids
                LEFT JOIN read_parquet('{sched}') g USING (game_id)
                WHERE g.game_id IS NULL
            """,
        ),
        _check(
            "clean_played_games_in_core_feeds",
            "Every played game from before the latest season, or played more than two days before today's UTC date, appears in pbp, stats_player_week, stats_team_week, and snap_counts (2013+)",
            f"{missing_core_feeds_cte} SELECT missing_from, game_id FROM missing WHERE season < latest_season OR gameday < DATE '{cutoff_sql}'",
        ),
        _check(
            "clean_played_games_in_core_feeds_recent_lag",
            "Latest-season games played today or on the two days before (UTC dates) that are still missing from pbp, stats_player_week, stats_team_week or snap_counts",
            f"{missing_core_feeds_cte} SELECT missing_from, game_id, gameday FROM missing WHERE season = latest_season AND gameday >= DATE '{cutoff_sql}'",
            "warn",
        ),
    ]

    for dataset_name, check_name, feed_sql, union_opt in (
        ("pbp_participation", "clean_participation_no_orphan_game_ids", participation, ", union_by_name=true"),
        ("ftn_charting", "clean_ftn_no_orphan_game_ids", ftn, ""),
    ):
        if any((clean_dir / dataset_name).glob("*.parquet")):
            checks.append(
                _check(
                    check_name,
                    f"Every nflverse_game_id in {dataset_name} exists in schedules",
                    f"""
                        SELECT DISTINCT src.nflverse_game_id AS game_id
                        FROM read_parquet('{feed_sql}'{union_opt}) src
                        LEFT JOIN read_parquet('{sched}') g ON src.nflverse_game_id = g.game_id
                        WHERE g.game_id IS NULL
                    """,
                )
            )

    if any((clean_dir / "ftn_charting").glob("*.parquet")):
        uncharted_games = f"""
            SELECT played.game_id, played.season, played.week, CAST(played.gameday AS DATE) AS gameday
            FROM read_parquet('{sched}') played
            LEFT JOIN (SELECT DISTINCT nflverse_game_id AS game_id FROM read_parquet('{ftn}')) charted USING (game_id)
            WHERE played.season >= 2022 AND played.home_score IS NOT NULL AND charted.game_id IS NULL
        """
        checks.append(
            _check(
                "clean_ftn_covers_played_games",
                f"Every game since 2022 played more than {_DAYS_FTN_MAY_TAKE_TO_CHART_A_GAME} days before the core build (UTC dates) is in ftn_charting",
                f"""
                    SELECT game_id, season, week, gameday
                    FROM ({uncharted_games})
                    WHERE gameday < DATE '{ftn_cutoff_sql}'
                    ORDER BY season, week, game_id
                """,
            )
        )
        checks.append(
            _check(
                "clean_ftn_in_season_lag",
                f"Games since 2022 played on the day of the core build or the {_DAYS_FTN_MAY_TAKE_TO_CHART_A_GAME} days before (UTC dates) that ftn_charting does not have yet",
                f"""
                    SELECT game_id, season, week, gameday
                    FROM ({uncharted_games})
                    WHERE gameday >= DATE '{ftn_cutoff_sql}'
                    ORDER BY season, week, game_id
                """,
                "warn",
            )
        )

    for name, min_season, feed_path, feed_name, union_flag in (
        ("clean_expected_points_in_season_lag", 2016, expected_points, "expected_fantasy_points_week", True),
        ("clean_pfr_in_season_lag", 2018, pfr_pass, "pfr_week_pass", False),
    ):
        if any((clean_dir / feed_name).glob("*.parquet")):
            union_opt = ", union_by_name=true" if union_flag else ""
            checks.append(
                _check(
                    name,
                    f"Played games since {min_season} not yet {'in' if union_flag else 'published in'} {feed_name}",
                    f"""
                        SELECT g.game_id, g.season, g.week
                        FROM read_parquet('{sched}') g
                        LEFT JOIN (SELECT DISTINCT game_id FROM read_parquet('{feed_path}'{union_opt})) f USING (game_id)
                        WHERE g.season >= {min_season} AND g.home_score IS NOT NULL AND f.game_id IS NULL
                        ORDER BY g.season, g.week, g.game_id
                    """,
                    "warn",
                )
            )

    return checks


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


_STAT_NONNEG = ("completions", "attempts", "carries", "receptions", "targets")
_STAT_NONNULL = (*_STAT_NONNEG, "passing_yards", "rushing_yards", "receiving_yards")
_STAT_PCT_COLS = ("offense_pct", "defense_pct", "st_pct")
_STAT_RANGE_PREDS = (
    *(f"{col} IS NULL" for col in _STAT_NONNULL),
    *(f"{col} < 0" for col in _STAT_NONNEG),
    "completions > attempts",
    "receptions > targets",
    "fg_made > fg_att",
    "pat_made > pat_att",
    "sack_yards_lost > 0",
    "def_sack_yards < 0",
    "passing_yards < -50 OR passing_yards > 650",
    "rushing_yards < -60 OR rushing_yards > 350",
    "receiving_yards < -50 OR receiving_yards > 380",
    *(f"({col} IS NOT NULL AND ({col} < 0 OR {col} > 1))" for col in _STAT_PCT_COLS),
    "NOT has_stat_line AND coalesce(offense_snaps, 0) + coalesce(defense_snaps, 0) + coalesce(st_snaps, 0) = 0",
)


def register_silver_nfl_views(connection: duckdb.DuckDBPyConnection, core_dir: Path) -> None:
    """Create schema `silver_nfl` and register a DuckDB view for each Silver NFL table under `core_dir`."""
    connection.execute("CREATE SCHEMA IF NOT EXISTS silver_nfl")
    for table_name in SILVER_NFL_TABLE_KEYS:
        if table_name == "play":
            play_dir = core_dir / "play"
            play_glob = (
                play_dir / "play_*.parquet"
                if play_dir.is_dir() and any(play_dir.glob("play_*.parquet"))
                else play_dir / "*.parquet"
            )
            if play_dir.is_dir() and any(play_dir.glob("*.parquet")):
                connection.execute(
                    f"CREATE OR REPLACE VIEW silver_nfl.play AS SELECT * FROM read_parquet('{sql_path(play_glob)}', union_by_name=true)"
                )
            else:
                connection.execute("DROP VIEW IF EXISTS silver_nfl.play")
        elif (table_file := core_dir / f"{table_name}.parquet").is_file():
            connection.execute(
                f"CREATE OR REPLACE VIEW silver_nfl.{table_name} AS SELECT * FROM read_parquet('{sql_path(table_file)}')"
            )
        else:
            connection.execute(f"DROP VIEW IF EXISTS silver_nfl.{table_name}")


def view_column_types(connection: duckdb.DuckDBPyConnection, view_name: str) -> dict[str, str]:
    """Return `{column_name: duckdb_type}` for a registered DuckDB view, or `{}` if unavailable."""
    try:
        rows = connection.sql(f"DESCRIBE SELECT * FROM {view_name}").fetchall()
    except duckdb.Error:
        return {}
    return {str(row[0]): str(row[1]) for row in rows}


def _check(name: str, description: str, query: str, severity: CheckSeverity = "error") -> DataCheck:
    return DataCheck(name=name, severity=severity, description=description, query=query)


def _unique_key_check(table_keys: Mapping[str, Sequence[str]]) -> DataCheck:
    query = " UNION ALL ".join(
        f"""
        SELECT '{table_name}' AS table_name,
               count(*) - count(DISTINCT ({", ".join(key_columns)})) AS dups,
               count(*) FILTER (WHERE {" OR ".join(f"{column} IS NULL" for column in key_columns)}) AS nulls
        FROM silver_nfl.{table_name}
        HAVING dups > 0 OR nulls > 0
        """
        for table_name, key_columns in table_keys.items()
    )
    return DataCheck("core_keys_unique", "error", "Primary keys are unique and non-null on every core table", query)


def _foreign_key_check(name: str, desc: str, refs: Sequence[tuple[str, str, str, str, str, str]]) -> DataCheck:
    query = " UNION ALL ".join(
        f"""
        SELECT '{key_name}' AS fk, c.{child_col} AS bad_key
        FROM silver_nfl.{child_tbl} c LEFT JOIN silver_nfl.{parent_tbl} p
          ON c.{child_col} = p.{parent_col}
        WHERE {extra} p.{parent_col} IS NULL
        """
        for key_name, child_tbl, child_col, parent_tbl, parent_col, extra in refs
    )
    return DataCheck(name, "error", desc, query)


def _enum_domain_check(
    name: str, desc: str, domain_columns: Sequence[tuple[str, str]], allowed_values: Sequence[str]
) -> DataCheck:
    allowed_sql = ", ".join(f"'{code}'" for code in allowed_values)
    unions = "\n                    UNION ALL ".join(
        f"SELECT '{tbl}.{col}' AS col_name, {col} AS team_code FROM silver_nfl.{tbl}" for tbl, col in domain_columns
    )
    query = f"""
        WITH team_vals AS ({unions})
        SELECT col_name, team_code, count(*) AS cnt
        FROM team_vals
        WHERE team_code IS NOT NULL AND team_code NOT IN ({allowed_sql})
        GROUP BY col_name, team_code
    """
    return DataCheck(name, "error", desc, query)


def _gated_nullness_check(
    name: str, desc: str, table: str, select_cols: Sequence[str], rules: Sequence[tuple[str, Sequence[str]]]
) -> DataCheck:
    preds = " OR ".join(
        f"({gate_sql} AND ({' OR '.join(f'{col} IS NOT NULL' for col in cols)}))" for gate_sql, cols in rules
    )
    return DataCheck(name, "error", desc, f"SELECT {', '.join(select_cols)} FROM silver_nfl.{table} WHERE {preds}")


def _nonfinite_float_check(
    connection: duckdb.DuckDBPyConnection, name: str, desc: str, table: str, key_cols: Sequence[str]
) -> DataCheck:
    float_cols = [
        col
        for col, dtype in view_column_types(connection, f"silver_nfl.{table}").items()
        if dtype in ("FLOAT", "DOUBLE")
    ]
    where_sql = (
        "\n                   OR ".join(f'("{col}" IS NOT NULL AND NOT isfinite("{col}"))' for col in float_cols)
        if float_cols
        else "false"
    )
    return DataCheck(name, "error", desc, f"SELECT {', '.join(key_cols)} FROM silver_nfl.{table} WHERE {where_sql}")


def parquet_column_types(
    connection: duckdb.DuckDBPyConnection, parquet_glob: str, *, union_by_name: bool = False
) -> dict[str, str]:
    read_options = ", union_by_name=true" if union_by_name else ""
    rows = connection.sql(f"DESCRIBE SELECT * FROM read_parquet('{parquet_glob}'{read_options})").fetchall()
    return {str(row[0]): str(row[1]) for row in rows}


def _pct_selects(columns: Sequence[str], *, alias: str = "") -> str:
    prefix = f"{alias}." if alias else ""
    return ",\n                       ".join(
        f"round(100.0 * count({prefix}{col}) / count(*), 3) AS pct_{col}" for col in columns
    )


def _coverage_having(pairs: Sequence[tuple[str, float]], *, alias: str = "") -> str:
    prefix = f"{alias}." if alias else ""
    return "\n                       OR ".join(f"count({prefix}{col}) < {floor} * count(*)" for col, floor in pairs)


def _pg_anchor(label: str, game_id: str, gsis_id: str, checks: Sequence[tuple[str, object]]) -> str:
    preds = " OR ".join(f"{expr} IS DISTINCT FROM {repr(val) if isinstance(val, str) else val}" for expr, val in checks)
    return (
        f"SELECT '{label}' AS anchor, g.game_id AS key_id FROM g "
        f"LEFT JOIN pg ON g.game_id = pg.game_id AND pg.gsis_id = '{gsis_id}' "
        f"WHERE g.game_id = '{game_id}' AND (pg.gsis_id IS NULL OR {preds})"
    )


def _tg_anchor(
    label: str, game_id: str, team: str, checks: Sequence[tuple[str, object]], *, check_null: bool = True
) -> str:
    preds = " OR ".join(f"tg.{col} IS DISTINCT FROM {val}" for col, val in checks)
    null_guard = "tg.team IS NULL OR " if check_null else ""
    return (
        f"SELECT '{label}' AS anchor, g.game_id AS key_id FROM g "
        f"LEFT JOIN tg ON g.game_id = tg.game_id AND tg.team = '{team}' "
        f"WHERE g.game_id = '{game_id}' AND ({null_guard}{preds})"
    )


def _ppr_delta(coeff: float, expr: str) -> str:
    return f"(CAST({float(coeff)!r} AS DOUBLE) * CAST({expr} AS DOUBLE))"


def _ppr_bonus(col: str, bonus: object) -> str:
    return (
        f"(CASE WHEN coalesce(pg.{col}, 0) >= {bonus.threshold} "
        f"THEN CAST({float(bonus.points)!r} AS DOUBLE) ELSE 0.0 END)"
    )


def build_silver_nfl_view_checks(
    connection: duckdb.DuckDBPyConnection,
    *,
    clean_dir: Path | None = None,
    set_aside_dir: Path | None = None,
    table_keys: Mapping[str, Sequence[str]] | None = None,
    include_clean_cross_checks: bool = True,
    snap_counts_table: str | None = None,
    core_dir: Path | None = None,
) -> list[DataCheck]:
    """Build Silver NFL validation checks querying registered `silver_nfl.*` views.

    When `include_clean_cross_checks` is False, only self-contained `silver_nfl.*` view checks are returned.
    """
    effective_keys = SILVER_NFL_TABLE_KEYS if table_keys is None else table_keys
    if set(effective_keys) != set(SILVER_NFL_TABLE_KEYS):
        raise ValueError(f"table_keys {sorted(effective_keys)} does not match {sorted(SILVER_NFL_TABLE_KEYS)}")
    if include_clean_cross_checks and (clean_dir is None or set_aside_dir is None):
        raise ValueError("clean_dir and set_aside_dir are required when include_clean_cross_checks is True")

    if include_clean_cross_checks:
        assert clean_dir is not None and set_aside_dir is not None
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
        participation_seasons = sorted(
            int(match.group(1))
            for path in (clean_dir / "pbp_participation").glob("*.parquet")
            if (match := re.fullmatch(r"pbp_participation_(\d{4})", path.stem)) is not None
        )
        has_expected_points = any((clean_dir / "expected_fantasy_points_week").glob("*.parquet"))
    else:
        participation_seasons = []
        pg_types = view_column_types(connection, "silver_nfl.player_game")
        has_expected_points = "expected_total_fantasy_points" in pg_types and bool(
            connection.sql(
                "SELECT 1 FROM silver_nfl.player_game WHERE expected_total_fantasy_points IS NOT NULL LIMIT 1"
            ).fetchall()
        )
    participation_seasons_sql = ", ".join(str(season) for season in participation_seasons)
    expected_points_coverage_sql = (
        "\n                       OR count(pg.expected_total_fantasy_points) < 0.15 * count(*)"
        if has_expected_points
        else ""
    )
    team_sum_cols = [
        "completions",
        "attempts",
        "passing_yards",
        "passing_tds",
        "passing_interceptions",
        "carries",
        "rushing_yards",
        "rushing_tds",
        "receptions",
        "targets",
        "receiving_yards",
        "receiving_tds",
    ]
    pg_pass_through_cols = [
        "target_share",
        "air_yards_share",
        "wopr",
        "roster_position",
        "offense_snaps",
        "defense_snaps",
        "st_snaps",
    ]
    pg_feed_cols = [
        "ngs_pass_cpoe",
        "ngs_rush_efficiency",
        "ngs_rec_avg_separation",
        "expected_total_fantasy_points",
        "ngs_rush_ryoe",
        "pfr_pass_times_pressured",
        "pfr_rush_yards_before_contact",
        "pfr_rec_drops",
        "pfr_def_pressures",
    ]

    season_after_the_known_box_score_games = 1 + max(
        int(game_id.split("_")[0]) for game_id in _GAMES_WHOSE_BOX_SCORES_DO_NOT_ADD_UP
    )
    checks = [
        _unique_key_check(effective_keys),
        # Upstream gives a few PFR ids to another player of the same name (section 2.8 of docs/DATA_VERIFICATION.md).
        _check(
            "core_one_game_per_player_week",
            "No player has player_game rows in two games of the same week",
            """
                SELECT season, week, gsis_id, list(game_id ORDER BY game_id) AS game_ids
                FROM silver_nfl.player_game
                GROUP BY season, week, gsis_id
                HAVING count(*) > 1
            """,
        ),
        _check(
            "core_one_game_per_team_week",
            "No team has played two games in the same week",
            """
                SELECT season, week, team, list(game_id ORDER BY game_id) AS game_ids
                FROM (
                    SELECT season, week, game_id, home_team AS team FROM silver_nfl.game WHERE home_score IS NOT NULL
                    UNION ALL
                    SELECT season, week, game_id, away_team FROM silver_nfl.game WHERE home_score IS NOT NULL
                )
                GROUP BY season, week, team
                HAVING count(*) > 1
            """,
        ),
        _check(
            "core_passers_are_quarterbacks_on_the_roster",
            f"For {STRICT_MIN_SEASON}+, at least 99% of player_game rows with 10 or more pass attempts have roster_position QB",
            f"""
                SELECT count(*) AS passer_rows,
                       count(*) FILTER (WHERE roster_position IS DISTINCT FROM 'QB') AS not_quarterback_on_roster
                FROM silver_nfl.player_game
                WHERE season >= {STRICT_MIN_SEASON} AND attempts >= 10
                HAVING count(*) FILTER (WHERE roster_position IS DISTINCT FROM 'QB') > 0.01 * count(*)
            """,
        ),
        # Upstream calls a player's position today and his position that week both `position`; they differ on 53% of
        # rows (Section 2.9 of docs/DATA_VERIFICATION.md).
        _check(
            "core_player_labels_agree_across_tables",
            "player_game's full_name and career_position are player's, and its roster_position is player_week_availability's, on at least 99% of rows",
            """
                WITH players_on_the_weekly_roster AS (
                    SELECT season, week, team, gsis_id, roster_position
                    FROM silver_nfl.player_week_availability
                    WHERE roster_status IS NOT NULL
                )
                SELECT label, rows_compared, rows_differing
                FROM (
                    SELECT 'full_name against player' AS label, count(*) AS rows_compared,
                           count(*) FILTER (WHERE pg.full_name IS DISTINCT FROM p.full_name) AS rows_differing
                    FROM silver_nfl.player_game pg JOIN silver_nfl.player p USING (gsis_id)
                    UNION ALL
                    SELECT 'career_position against player', count(*),
                           count(*) FILTER (WHERE pg.career_position IS DISTINCT FROM p.career_position)
                    FROM silver_nfl.player_game pg JOIN silver_nfl.player p USING (gsis_id)
                    UNION ALL
                    SELECT 'roster_position against player_week_availability', count(*),
                           count(*) FILTER (WHERE pg.roster_position IS DISTINCT FROM a.roster_position)
                    FROM silver_nfl.player_game pg
                    JOIN players_on_the_weekly_roster a USING (season, week, team, gsis_id)
                )
                WHERE rows_differing > 0.01 * rows_compared
            """,
        ),
        _check(
            "core_snap_count_position_agrees_with_the_roster",
            "On rows with snap counts, snap_count_position names the roster's QB, RB, WR or TE (FB and HB as RB) on "
            "at least 95% of those rows in each season with 100 or more, and where career_position, the position "
            "today, names another one, it names the roster's more often than career_position's in each season with "
            f"10 or more such rows. From {STRICT_MIN_SEASON} the roster is that week's; before, it is the player's "
            f"first {STRICT_MIN_SEASON} roster row, for players who have one",
            f"""
                WITH first_roster_position AS (
                    SELECT gsis_id, roster_position
                    FROM silver_nfl.player_week_availability
                    WHERE season = {STRICT_MIN_SEASON} AND roster_status IS NOT NULL
                    QUALIFY row_number() OVER (PARTITION BY gsis_id ORDER BY week, team, roster_position) = 1
                ),
                rows_with_snap_counts AS (
                    SELECT pg.season, pg.snap_count_position, pg.career_position,
                           CASE WHEN pg.season >= {STRICT_MIN_SEASON} THEN pg.roster_position
                                ELSE first_roster.roster_position
                           END AS roster_position
                    FROM silver_nfl.player_game pg
                    LEFT JOIN first_roster_position first_roster ON first_roster.gsis_id = pg.gsis_id
                    WHERE pg.offense_snaps IS NOT NULL
                      AND (pg.season >= {STRICT_MIN_SEASON} OR first_roster.gsis_id IS NOT NULL)
                ),
                skill_positions AS (
                    SELECT season,
                           CASE WHEN roster_position IN ('QB', 'RB', 'WR', 'TE') THEN roster_position END AS on_roster,
                           {skill_position_sql("snap_count_position")} AS in_snap_counts,
                           {skill_position_sql("career_position")} AS today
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
        _check(
            "core_participation_lists_eleven_per_side",
            f"Outside {_SEASONS_WITH_PARTICIPATION_COUNTS_OFF}, no team-season has more than 20 pass or run plays whose participation lists other than 11 players on offense or on defense",
            f"""
                WITH plays_not_eleven AS (
                    SELECT season, posteam AS team, 'offense' AS side, count(*) AS plays
                    FROM silver_nfl.play
                    WHERE play_type IN ('pass', 'run') AND n_offense != 11
                    GROUP BY ALL
                    UNION ALL
                    SELECT season, defteam, 'defense', count(*)
                    FROM silver_nfl.play
                    WHERE play_type IN ('pass', 'run') AND n_defense != 11
                    GROUP BY ALL
                )
                SELECT season, team, side, plays
                FROM plays_not_eleven
                WHERE plays > 20 AND season NOT IN ({_SEASONS_WITH_PARTICIPATION_COUNTS_OFF})
            """,
            "warn",
        ),
        # Next Gen Stats publishes these four on a 0-100 scale and player_game divides them by 100 (section 2.12 of docs/DATA_VERIFICATION.md).
        _check(
            "core_ngs_percentages_from_0_to_1",
            f"For {STRICT_MIN_SEASON}+, the median of each Next Gen Stats percentage in player_game lies between 0.05 and 1",
            f"""
                SELECT *
                FROM (
                    SELECT median(ngs_pass_aggressiveness) AS pass_aggressiveness,
                           median(ngs_pass_expected_completion_pct) AS pass_expected_completion,
                           median(ngs_rush_pct_8_box) AS rush_8_in_the_box,
                           median(ngs_rec_intended_air_yards_share) AS receiving_intended_air_yards_share
                    FROM silver_nfl.player_game
                    WHERE season >= {STRICT_MIN_SEASON}
                    HAVING count(*) > 0
                )
                WHERE pass_aggressiveness IS NULL OR pass_aggressiveness NOT BETWEEN 0.05 AND 1
                   OR pass_expected_completion IS NULL OR pass_expected_completion NOT BETWEEN 0.05 AND 1
                   OR rush_8_in_the_box IS NULL OR rush_8_in_the_box NOT BETWEEN 0.05 AND 1
                   OR receiving_intended_air_yards_share IS NULL OR receiving_intended_air_yards_share NOT BETWEEN 0.05 AND 1
            """,
        ),
        _check(
            "core_box_scores_add_up_except_known_games",
            f"Every played game's team stats add up to its score, except {len(_GAMES_WHOSE_BOX_SCORES_DO_NOT_ADD_UP)} "
            f"known games before {season_after_the_known_box_score_games}",
            f"""
                SELECT game_id, season
                FROM silver_nfl.game
                WHERE box_scores_add_up = false AND game_id NOT IN ({_GAMES_WHOSE_BOX_SCORES_DO_NOT_ADD_UP_SQL_LIST})
            """,
        ),
        _check(
            "core_box_scores_of_known_games_still_do_not_add_up",
            "Each known game that core_box_scores_add_up_except_known_games allows still has team stats that do not add up to its score",
            f"""
                SELECT game_id, season
                FROM silver_nfl.game
                WHERE box_scores_add_up = true AND game_id IN ({_GAMES_WHOSE_BOX_SCORES_DO_NOT_ADD_UP_SQL_LIST})
            """,
            "warn",
        ),
        _check(
            "core_team_game_symmetry",
            f"Every played game ({STRICT_MIN_SEASON}+) has 1 home and 1 away team_game row with matching reciprocal opponents",
            f"""
                WITH tg AS (SELECT game_id, team, opponent, is_designated_home FROM silver_nfl.team_game WHERE season >= {STRICT_MIN_SEASON})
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
        _check(
            "core_players_bridge_ids_unique",
            "player.pfr_id and player.espn_id are unique among non-null values (safe for 1:1 bridge joins)",
            "\nUNION ALL\n".join(
                f"SELECT '{col}' AS id_col, {col} AS id_val, count(*) AS cnt FROM silver_nfl.player "
                f"WHERE {col} IS NOT NULL AND {col} != '' GROUP BY {col} HAVING count(*) > 1"
                for col in ("pfr_id", "espn_id")
            ),
        ),
        _foreign_key_check(
            "core_foreign_keys_hold",
            (
                f"Every game_id in team_game/player_game/play/game_depth_chart and every non-null "
                f"depth_chart_week.game_id exists in game, and every {STRICT_MIN_SEASON}+ player_game.gsis_id exists in player"
            ),
            (
                ("team_game.game_id", "team_game", "game_id", "game", "game_id", ""),
                ("player_game.game_id", "player_game", "game_id", "game", "game_id", ""),
                ("play.game_id", "play", "game_id", "game", "game_id", ""),
                (
                    "depth_chart_week.game_id",
                    "depth_chart_week",
                    "game_id",
                    "game",
                    "game_id",
                    "c.game_id IS NOT NULL AND",
                ),
                ("game_depth_chart.game_id", "game_depth_chart", "game_id", "game", "game_id", ""),
                (
                    "player_game.gsis_id",
                    "player_game",
                    "gsis_id",
                    "player",
                    "gsis_id",
                    f"c.season >= {STRICT_MIN_SEASON} AND",
                ),
            ),
        ),
        _check(
            "core_snap_rows_not_given_to_a_namesake",
            "No player_game row with snaps but no stat line and no roster row of its team that week is of a player with no stat line for that team that season while another player of his name has one",
            """
                WITH team_season_stat_line AS (
                    SELECT DISTINCT season, team, gsis_id, full_name FROM silver_nfl.player_game WHERE has_stat_line
                )
                SELECT pg.season, pg.team, pg.gsis_id, pg.full_name, list(pg.game_id ORDER BY pg.game_id) AS game_ids
                FROM silver_nfl.player_game pg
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
        _check(
            "core_depth_chart_week_players_on_the_team",
            "Every depth_chart_week player is listed with that team in player_week_availability in the same season",
            """
                SELECT dcw.season, dcw.team, dcw.gsis_id, count(*) AS chart_rows
                FROM silver_nfl.depth_chart_week dcw
                WHERE NOT EXISTS (
                    SELECT 1 FROM silver_nfl.player_week_availability s
                    WHERE s.season = dcw.season AND s.team = dcw.team AND s.gsis_id = dcw.gsis_id
                )
                GROUP BY ALL
            """,
        ),
        _check(
            "core_depth_chart_week_covers_every_game",
            "In the seasons depth_chart_week holds, every played team-game has a chart of its own week and game type",
            """
                WITH played AS (
                    SELECT game_id, season, home_team AS team FROM silver_nfl.game WHERE home_score IS NOT NULL
                    UNION ALL
                    SELECT game_id, season, away_team FROM silver_nfl.game WHERE home_score IS NOT NULL
                )
                SELECT played.game_id, played.team
                FROM played
                WHERE played.season IN (SELECT DISTINCT season FROM silver_nfl.depth_chart_week)
                  AND NOT EXISTS (
                      SELECT 1 FROM silver_nfl.depth_chart_week dcw
                      WHERE dcw.game_id = played.game_id AND dcw.team = played.team
                  )
            """,
        ),
        # Weekly depth chart files carry no timestamp; section 2.15 of docs/DATA_VERIFICATION.md shows they reflect pre-game starters.
        _check(
            "core_depth_chart_week_made_before_its_game",
            "Where a team's starting QB changed, the chart of that game lists the previous starter as QB1 more often than the new one",
            """
                WITH starts AS (
                    SELECT game_id, season, week, home_team AS team, home_qb_id AS qb_id
                    FROM silver_nfl.game WHERE home_score IS NOT NULL
                    UNION ALL
                    SELECT game_id, season, week, away_team, away_qb_id
                    FROM silver_nfl.game WHERE home_score IS NOT NULL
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
                JOIN silver_nfl.depth_chart_week dcw
                  ON dcw.game_id = sc.game_id AND dcw.team = sc.team
                 AND dcw.formation = 'Offense' AND dcw.depth_position = 'QB' AND dcw.depth_rank = 1
                HAVING count(*) > 0
                   AND count(*) FILTER (WHERE dcw.gsis_id = sc.qb_id)
                       >= count(*) FILTER (WHERE dcw.gsis_id = sc.previous_qb_id)
            """,
        ),
        # From 2022 upstream play_id is out of chronological order; order_sequence restores play order (section 2.16 of docs/DATA_VERIFICATION.md).
        _check(
            "core_scores_never_go_down_in_play_order",
            "From 2001, every play has an order_sequence, and within a game, ordered by it and then play_id, no score is lower than on the play before",
            """
                SELECT game_id, play_id, order_sequence, total_home_score, total_away_score
                FROM (
                    SELECT game_id, play_id, order_sequence, total_home_score, total_away_score,
                           lag(total_home_score) OVER in_play_order AS previous_home_score,
                           lag(total_away_score) OVER in_play_order AS previous_away_score
                    FROM silver_nfl.play
                    WHERE season >= 2001
                    WINDOW in_play_order AS (PARTITION BY game_id ORDER BY order_sequence, play_id)
                )
                WHERE order_sequence IS NULL
                   OR total_home_score < previous_home_score
                   OR total_away_score < previous_away_score
            """,
            "warn",
        ),
        _enum_domain_check(
            "core_only_32_current_teams",
            "Every non-null team column across every core table uses only the 32 current NFL team codes",
            tuple(
                (tbl, col)
                for item in [
                    "game.home_team",
                    "game.away_team",
                    "team_game.team",
                    "team_game.opponent",
                    "player.latest_team",
                    "player.draft_team",
                    "player_game.team",
                    "player_game.opponent",
                    "play.home_team",
                    "play.away_team",
                    "play.posteam",
                    "play.defteam",
                    "player_week_availability.team",
                    "depth_chart_snapshot.team",
                    "depth_chart_week.team",
                    "game_depth_chart.team",
                ]
                for tbl, col in (item.split("."),)
            ),
            NFL_FRANCHISE_CODES,
        ),
        _check(
            "core_kickoff_utc_valid",
            "From 2000 onward, game.kickoff_utc is non-null UTC and never falls in 04:00-12:59 UTC",
            """
                SELECT game_id, season, gameday, gametime, kickoff_utc
                FROM silver_nfl.game
                WHERE season >= 2000
                  AND (kickoff_utc IS NULL OR extract('hour' FROM kickoff_utc AT TIME ZONE 'UTC') BETWEEN 4 AND 12)
            """,
        ),
        _check(
            "core_injury_report_times_in_the_afternoon",
            f"Every season from {STRICT_MIN_SEASON} to 2024 has injury report times, on at least 99% of its rows "
            "on the injury report (report_status or practice_status filled), and in every season that has them "
            "the median injury_report_modified_utc falls between 13:00 and 18:00 US Eastern",
            f"""
                WITH report_time AS (
                    SELECT season,
                           report_status IS NOT NULL OR practice_status IS NOT NULL AS on_injury_report,
                           injury_report_modified_utc AT TIME ZONE 'America/New_York' AS eastern
                    FROM silver_nfl.player_week_availability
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
        _check(
            "core_pass_td_equals_rec_td",
            "Within every (game_id, team), sum(player_game.passing_tds) equals sum(player_game.receiving_tds)",
            """
                SELECT game_id, team, sum(coalesce(passing_tds, 0)) AS pass_tds, sum(coalesce(receiving_tds, 0)) AS rec_tds
                FROM silver_nfl.player_game
                GROUP BY game_id, team
                HAVING sum(coalesce(passing_tds, 0)) != sum(coalesce(receiving_tds, 0))
            """,
        ),
        _check(
            "core_player_sums_equal_team",
            f"For {STRICT_MIN_SEASON}+, sum(player_game) matches team_game across all 12 core offensive stat columns",
            f"""
                WITH p AS (
                    SELECT game_id, team,
                           {", ".join(f"sum(coalesce({col}, 0)) AS {col}" for col in team_sum_cols)}
                    FROM silver_nfl.player_game
                    WHERE season >= {STRICT_MIN_SEASON}
                    GROUP BY game_id, team
                )
                SELECT t.game_id, t.team,
                       p.passing_yards - t.passing_yards AS pass_yd_diff,
                       p.rushing_yards - t.rushing_yards AS rush_yd_diff,
                       p.receiving_yards - t.receiving_yards AS rec_yd_diff
                FROM silver_nfl.team_game t
                LEFT JOIN p USING (game_id, team)
                WHERE t.season >= {STRICT_MIN_SEASON}
                  AND ({" OR ".join(f"coalesce(p.{col}, 0) != coalesce(t.{col}, 0)" for col in team_sum_cols)})
            """,
        ),
        _check(
            "core_team_points_equal_schedule",
            f"For {STRICT_MIN_SEASON}+, team_game scoring plays add up to game.home_score / away_score",
            f"""
                WITH calc AS (
                    SELECT game_id, team, points_scored,
                           6 * (coalesce(passing_tds, 0) + coalesce(rushing_tds, 0) + coalesce(def_tds, 0)
                                + coalesce(special_teams_tds, 0) + coalesce(fumble_recovery_tds, 0))
                           + 3 * coalesce(fg_made, 0)
                           + 1 * coalesce(pat_made, 0)
                           + 2 * (coalesce(rushing_2pt_conversions, 0) + coalesce(receiving_2pt_conversions, 0)
                                  + coalesce(def_2pt_made, 0) + coalesce(def_safeties, 0)) AS derived_points
                    FROM silver_nfl.team_game
                    WHERE season >= {STRICT_MIN_SEASON}
                )
                SELECT game_id, team, points_scored, derived_points
                FROM calc
                WHERE points_scored IS NULL OR derived_points != points_scored
            """,
        ),
        _check(
            "core_pbp_equals_team_boxscore",
            f"For {STRICT_MIN_SEASON}+, play sums (including lateral_rushing_yards) equal team_game passing/rushing yards and TDs",
            f"""
                WITH p AS (
                    SELECT game_id, posteam AS team,
                           sum(coalesce(passing_yards, 0)) AS pass_yds,
                           sum(coalesce(rushing_yards, 0) + coalesce(lateral_rushing_yards, 0)) AS rush_yds,
                           sum(coalesce(pass_touchdown, 0)) AS pass_tds,
                           sum(coalesce(rush_touchdown, 0)) AS rush_tds
                    FROM silver_nfl.play
                    WHERE season >= {STRICT_MIN_SEASON} AND posteam IS NOT NULL
                    GROUP BY game_id, posteam
                )
                SELECT t.game_id, t.team,
                       t.passing_yards - coalesce(p.pass_yds, 0) AS pass_yd_diff,
                       t.rushing_yards - coalesce(p.rush_yds, 0) AS rush_yd_diff,
                       t.passing_tds - coalesce(p.pass_tds, 0) AS pass_td_diff,
                       t.rushing_tds - coalesce(p.rush_tds, 0) AS rush_td_diff
                FROM silver_nfl.team_game t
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
        _check(
            "core_team_def_sacks_matches_play",
            f"For {STRICT_MIN_SEASON}+, team_game.team_def_sacks equals sum(play.sack) for that defense",
            f"""
                WITH p AS (
                    SELECT game_id, defteam AS team, CAST(sum(coalesce(sack, 0)) AS INTEGER) AS play_sacks
                    FROM silver_nfl.play
                    WHERE season >= {STRICT_MIN_SEASON} AND defteam IS NOT NULL
                    GROUP BY game_id, defteam
                )
                SELECT t.game_id, t.team, t.team_def_sacks, coalesce(p.play_sacks, 0) AS play_sacks
                FROM silver_nfl.team_game t
                LEFT JOIN p USING (game_id, team)
                WHERE t.season >= {STRICT_MIN_SEASON}
                  AND t.team_def_sacks IS DISTINCT FROM coalesce(p.play_sacks, 0)
            """,
        ),
        _check(
            "core_targets_vs_attempts_gap",
            f"For {STRICT_MIN_SEASON}+, team_game.attempts - team_game.targets stays within [0, 15]",
            f"""
                SELECT game_id, team, attempts, targets, attempts - targets AS gap
                FROM silver_nfl.team_game
                WHERE season >= {STRICT_MIN_SEASON}
                  AND (attempts IS NULL OR targets IS NULL OR attempts - targets < 0 OR attempts - targets > 15)
            """,
        ),
        # Guards against upstream snap_counts listing players under the opposing team in Super Bowls (section 2.6 of docs/DATA_VERIFICATION.md).
        _check(
            "core_full_time_offense_one_snap_count",
            "Within a team-game, every player_game row with a 100% offense share has the same offense_snaps",
            """
                SELECT game_id, team, count(*) AS full_time_players,
                       min(offense_snaps) AS fewest_snaps, max(offense_snaps) AS most_snaps
                FROM silver_nfl.player_game
                WHERE offense_pct = 1
                GROUP BY game_id, team
                HAVING min(offense_snaps) != max(offense_snaps)
            """,
        ),
        _check(
            "core_stat_ranges_valid",
            f"For {STRICT_MIN_SEASON}+, completions <= attempts, receptions <= targets, "
            "snap shares in [0, 1], and key stats within realistic NFL bounds",
            f"""
                SELECT game_id, gsis_id, completions, attempts, receptions, targets,
                       passing_yards, rushing_yards, receiving_yards, offense_pct, defense_pct, st_pct
                FROM silver_nfl.player_game
                WHERE season >= {STRICT_MIN_SEASON}
                  AND ({" OR ".join(f"({pred})" for pred in _STAT_RANGE_PREDS)})
            """,
        ),
        _check(
            "core_starting_qb_played",
            f"For {STRICT_MIN_SEASON}+, every played game's home_qb_id and away_qb_id played at least one offensive snap",
            f"""
                WITH starters AS (
                    SELECT game_id, home_team AS team, home_qb_id AS qb_id
                    FROM silver_nfl.game
                    WHERE season >= {STRICT_MIN_SEASON} AND home_score IS NOT NULL
                    UNION ALL
                    SELECT game_id, away_team, away_qb_id
                    FROM silver_nfl.game
                    WHERE season >= {STRICT_MIN_SEASON} AND home_score IS NOT NULL
                )
                SELECT s.game_id, s.team, s.qb_id, pg.offense_snaps
                FROM starters s
                LEFT JOIN silver_nfl.player_game pg
                  ON pg.game_id = s.game_id AND pg.team = s.team AND pg.gsis_id = s.qb_id
                WHERE s.qb_id IS NULL OR coalesce(pg.offense_snaps, 0) = 0
            """,
        ),
        _check(
            "core_weather_bounds_valid",
            "Every game's temp lies in [-25, 125] F and wind lies in [0, 55] mph",
            """
                SELECT game_id, season, temp, wind
                FROM silver_nfl.game
                WHERE (temp IS NOT NULL AND temp NOT BETWEEN -25 AND 125)
                   OR (wind IS NOT NULL AND wind NOT BETWEEN 0 AND 55)
            """,
        ),
        # Stadiums occasionally replace surfaces mid-season and upstream mislabels isolated games, so this warns without blocking (section 2.13 of docs/DATA_VERIFICATION.md).
        _check(
            "core_home_surface_this_season",
            "In the latest season, a played Home game has no surface, or the played Home games of one stadium list two surfaces",
            """
                WITH home_games AS (
                    SELECT game_id, season, stadium_id, surface
                    FROM silver_nfl.game
                    WHERE location = 'Home' AND home_score IS NOT NULL
                      AND season = (SELECT max(season) FROM silver_nfl.game WHERE home_score IS NOT NULL)
                )
                SELECT game_id, season, stadium_id, surface FROM home_games WHERE surface IS NULL
                UNION ALL
                SELECT NULL AS game_id, season, stadium_id, string_agg(DISTINCT surface, ', ' ORDER BY surface) AS surface
                FROM home_games
                WHERE surface IS NOT NULL
                GROUP BY season, stadium_id
                HAVING count(DISTINCT surface) > 1
            """,
            "warn",
        ),
        _nonfinite_float_check(
            connection,
            "core_no_nonfinite_floats_in_player_game",
            "No NaN or Infinity values appear in any float column of player_game",
            "player_game",
            ("game_id", "gsis_id"),
        ),
        _nonfinite_float_check(
            connection,
            "core_no_nonfinite_floats_in_play",
            "No NaN or Infinity values appear in any float column of play",
            "play",
            ("game_id", "play_id"),
        ),
        _check(
            "core_player_game_pass_through_coverage",
            "Pass-through columns in player_game meet era fill-rate floors (2009+ shares, 2016+ roster/snaps) "
            "and snap counts are null or non-null together",
            f"""
                SELECT season, count(*) AS n_rows,
                       {_pct_selects(pg_pass_through_cols)}
                FROM silver_nfl.player_game
                WHERE season >= 2009
                GROUP BY season
                HAVING count(*) >= 1000
                   AND (
                       {_coverage_having((("target_share", 0.99), ("air_yards_share", 0.99), ("wopr", 0.99)))}
                       OR (season >= {STRICT_MIN_SEASON} AND (
                           {_coverage_having((("roster_position", 0.99), ("offense_snaps", 0.99), ("defense_snaps", 0.99), ("st_snaps", 0.99)))}
                       ))
                   )
                UNION ALL
                SELECT season, count(*) AS n_rows,
                       {_pct_selects(pg_pass_through_cols)}
                FROM silver_nfl.player_game
                WHERE (offense_snaps IS NULL) != (defense_snaps IS NULL)
                   OR (offense_snaps IS NULL) != (st_snaps IS NULL)
                GROUP BY season
            """,
        ),
        _check(
            "core_player_game_feed_coverage_by_week",
            f"For {STRICT_MIN_SEASON}+, every regular-season week and every season's postseason (one period) "
            "with 500+ player_game rows meets the NGS and expected-points fill-rate floors, and from 2018 the RYOE "
            "and PFR ones, leaving out the rows of the latest two played weeks of the latest season",
            f"""
                WITH latest_week AS (
                    SELECT season, week
                    FROM silver_nfl.player_game
                    ORDER BY season DESC, week DESC
                    LIMIT 1
                )
                SELECT pg.season,
                       CASE WHEN pg.game_type = 'REG' THEN 'week ' || pg.week ELSE 'postseason' END AS period,
                       count(*) AS n_rows,
                       {_pct_selects(pg_feed_cols, alias="pg")}
                FROM silver_nfl.player_game pg
                CROSS JOIN latest_week
                WHERE pg.season >= {STRICT_MIN_SEASON}
                  AND NOT (pg.season = latest_week.season AND pg.week > latest_week.week - 2)
                GROUP BY pg.season, period
                HAVING count(*) >= 500
                   AND (
                       {_coverage_having((("ngs_pass_cpoe", 0.01), ("ngs_rush_efficiency", 0.01), ("ngs_rec_avg_separation", 0.01)), alias="pg")}{expected_points_coverage_sql}
                       OR (pg.season >= 2018 AND (
                           {_coverage_having((("ngs_rush_ryoe", 0.01), ("pfr_pass_times_pressured", 0.01), ("pfr_rush_yards_before_contact", 0.05), ("pfr_rec_drops", 0.10), ("pfr_def_pressures", 0.20)), alias="pg")}
                       ))
                   )
            """,
        ),
        _gated_nullness_check(
            "core_play_pass_through_gating_valid",
            "Pass-gated, dropback-gated, and scrimmage-gated columns in play are null outside their valid play types",
            "play",
            ("game_id", "play_id", "play_type", "qb_dropback"),
            (
                (
                    "play_type IS DISTINCT FROM 'pass'",
                    ["was_pressure", "defense_man_zone_type", "defense_coverage_type", "ftn_read_thrown"],
                ),
                (
                    "qb_dropback IS DISTINCT FROM 1",
                    ["number_of_pass_rushers", "time_to_throw", "route", "ngs_air_yards"],
                ),
                (
                    "play_type IN ('kickoff', 'punt', 'extra_point', 'field_goal')",
                    [
                        "offense_rb_count",
                        "offense_te_count",
                        "offense_wr_count",
                        "defense_dl_count",
                        "defense_lb_count",
                        "defense_db_count",
                    ],
                ),
            ),
        ),
        _check(
            "core_snap_only_position_compatible",
            f"For {STRICT_MIN_SEASON}+, snap-only players off the week's roster with >= 20 offensive snaps do not map to defensive players",
            f"""
                SELECT game_id, gsis_id, full_name, career_position, offense_snaps
                FROM silver_nfl.player_game
                WHERE season >= {STRICT_MIN_SEASON}
                  AND NOT has_stat_line
                  AND roster_position IS NULL
                  AND coalesce(offense_snaps, 0) >= 20
                  AND career_position IN ('CB', 'DB', 'S', 'FS', 'SS', 'SAF', 'LB', 'ILB', 'MLB', 'OLB', 'DE', 'DT', 'NT', 'DL')
            """,
        ),
        _check(
            "core_betting_columns_point_the_right_way",
            "The team the moneyline favours (team_vig_free_win_probability > 0.5) is the one the spread favours in at least 97% of team-games, and a team's points follow its own implied total more closely than its opponent's",
            """
                WITH favourites AS (
                    SELECT count(*) AS team_games_with_both_lines,
                           count(*) FILTER (WHERE (team_vig_free_win_probability > 0.5) = (favored_by > 0)) AS same_favourite
                    FROM silver_nfl.team_game
                    WHERE team_vig_free_win_probability IS NOT NULL AND team_vig_free_win_probability != 0.5
                      AND favored_by IS NOT NULL AND favored_by != 0
                ),
                totals AS (
                    SELECT count(*) AS played_team_games_with_a_total,
                           corr(points_scored, team_implied_total) AS points_with_own_total,
                           corr(points_scored, opponent_implied_total) AS points_with_opponents_total
                    FROM silver_nfl.team_game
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
        _check(
            "core_fumble_recovery_tds_add_up_to_upstream",
            f"For {STRICT_MIN_SEASON}+, every player's and every team's offensive plus defensive fumble-recovery "
            "touchdowns, plus those scored on a kick after a fumble by the kicking team or by the player who "
            "recovered the kicking team's fumble, equal upstream's fumble_recovery_tds",
            f"""
                WITH kick AS (
                    SELECT game_id, td_team, td_player_id, fumble_recovery_1_player_id, fumbled_1_team,
                           CASE play_type WHEN 'kickoff' THEN defteam ELSE posteam END AS kicking_team
                    FROM silver_nfl.play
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
                FROM silver_nfl.player_game p
                LEFT JOIN kick_fumble_recovery k USING (game_id, team, gsis_id)
                WHERE p.season >= {STRICT_MIN_SEASON}
                  AND coalesce(p.fumble_recovery_tds, 0) IS DISTINCT FROM p.offensive_fumble_recovery_tds
                      + p.defensive_fumble_recovery_tds + coalesce(k.kick_fumble_recovery_tds, 0)
                UNION ALL
                SELECT t.game_id, t.team, NULL, t.fumble_recovery_tds, t.offensive_fumble_recovery_tds,
                       t.defensive_fumble_recovery_tds, coalesce(k.kick_fumble_recovery_tds, 0)
                FROM silver_nfl.team_game t
                LEFT JOIN (
                    SELECT game_id, team, sum(kick_fumble_recovery_tds) AS kick_fumble_recovery_tds
                    FROM kick_fumble_recovery GROUP BY game_id, team
                ) k USING (game_id, team)
                WHERE t.season >= {STRICT_MIN_SEASON}
                  AND coalesce(t.fumble_recovery_tds, 0) IS DISTINCT FROM t.offensive_fumble_recovery_tds
                      + t.defensive_fumble_recovery_tds + coalesce(k.kick_fumble_recovery_tds, 0)
            """,
        ),
        _check(
            "core_points_allowed_excluding_offense_agrees_with_opponent_stats",
            f"For {STRICT_MIN_SEASON}+, the opponent defensive touchdowns and safeties that team_game takes off points_allowed equal the opponent's own def_tds + defensive_fumble_recovery_tds and def_safeties, and points_allowed_excluding_offense lies between 0 and points_allowed",
            f"""
                SELECT t.game_id, t.team, t.points_allowed, t.points_allowed_excluding_offense,
                       t.opponent_defensive_td_points, o.def_tds, o.defensive_fumble_recovery_tds,
                       t.opponent_safety_points, o.def_safeties
                FROM silver_nfl.team_game t
                LEFT JOIN silver_nfl.team_game o ON o.game_id = t.game_id AND o.team = t.opponent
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
        _check(
            "core_game_depth_chart_covers_played_games",
            f"For {STRICT_MIN_SEASON}+, every played team-game has game_depth_chart rows",
            f"""
                WITH played AS (
                    SELECT game_id, home_team AS team FROM silver_nfl.game
                    WHERE season >= {STRICT_MIN_SEASON} AND home_score IS NOT NULL
                    UNION ALL
                    SELECT game_id, away_team FROM silver_nfl.game
                    WHERE season >= {STRICT_MIN_SEASON} AND home_score IS NOT NULL
                )
                SELECT played.game_id, played.team
                FROM played
                WHERE NOT EXISTS (
                    SELECT 1 FROM silver_nfl.game_depth_chart gdc
                    WHERE gdc.game_id = played.game_id AND gdc.team = played.team
                )
            """,
        ),
        _check(
            "core_game_depth_chart_names_the_starting_quarterback",
            "For each kind of chart in game_depth_chart, the quarterback listed first (by depth_rank, then pos_slot, then gsis_id) is game.home_qb_id / away_qb_id in at least 75% of played team-games",
            """
                WITH first_quarterback AS (
                    SELECT game_id, team, source_kind, arg_min(gsis_id, (depth_rank, pos_slot, gsis_id)) AS chart_qb_id
                    FROM silver_nfl.game_depth_chart
                    WHERE depth_position = 'QB'
                    GROUP BY game_id, team, source_kind
                ),
                starters AS (
                    SELECT game_id, home_team AS team, home_qb_id AS qb_id FROM silver_nfl.game
                    WHERE home_score IS NOT NULL
                    UNION ALL
                    SELECT game_id, away_team, away_qb_id FROM silver_nfl.game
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
        _check(
            "core_anchor_games_exact",
            "Pinned real NFL anchor games match measured ground truth (team codes, UTC kickoffs, trades, OT, snaps, NGS, depth charts, starting quarterbacks)",
            f"""
                WITH g AS (SELECT * FROM silver_nfl.game),
                     tg AS (SELECT * FROM silver_nfl.team_game),
                     pg AS (SELECT * FROM silver_nfl.player_game),
                     dc AS (SELECT * FROM silver_nfl.depth_chart_snapshot)
                SELECT 'anchor_1_2015_oak_game' AS anchor, g.game_id AS key_id
                FROM g
                WHERE g.game_id = '2015_01_CIN_OAK'
                  AND (g.home_team IS DISTINCT FROM 'LV' OR g.away_team IS DISTINCT FROM 'CIN'
                       OR g.home_score IS DISTINCT FROM 13 OR g.away_score IS DISTINCT FROM 33
                       OR strftime(g.kickoff_utc AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%SZ') IS DISTINCT FROM '2015-09-13T20:25:00Z')
                UNION ALL
                {_pg_anchor("anchor_1_2015_oak_carr", "2015_01_CIN_OAK", "00-0031280", (("pg.team", "LV"), ("pg.passing_yards", 61), ("pg.offense_snaps", 23)))}
                UNION ALL
                SELECT 'anchor_2a_edt_kickoff', g.game_id FROM g
                WHERE g.game_id = '2025_01_ARI_NO'
                  AND strftime(g.kickoff_utc AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%SZ') IS DISTINCT FROM '2025-09-07T17:00:00Z'
                UNION ALL
                SELECT 'anchor_2b_est_kickoff', g.game_id FROM g
                WHERE g.game_id = '2025_10_BAL_MIN'
                  AND strftime(g.kickoff_utc AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%SZ') IS DISTINCT FROM '2025-11-09T18:00:00Z'
                UNION ALL
                {_pg_anchor("anchor_3_adams_trade", "2024_03_CAR_LV", "00-0031381", (("pg.team", "LV"), ("pg.receiving_yards", 40), ("pg.offense_snaps", 61)))}
                UNION ALL
                {_pg_anchor("anchor_3_adams_trade", "2024_15_NYJ_JAX", "00-0031381", (("pg.team", "NYJ"), ("pg.receiving_yards", 198), ("pg.receiving_tds", 2), ("pg.offense_snaps", 54)))}
                UNION ALL
                {_pg_anchor("anchor_4_sb58_mahomes", "2023_22_SF_KC", "00-0033873", (("pg.passing_yards", 333), ("pg.rushing_yards", 66), ("pg.offense_snaps", 79), ("pg.ngs_pass_attempts", 46)))}
                UNION ALL
                SELECT 'anchor_5_depth_chart_asof', g.game_id
                FROM g
                WHERE g.game_id = '2025_10_ARI_SEA'
                  AND NOT EXISTS (
                      SELECT 1 FROM dc
                      WHERE dc.team = 'SEA' AND dc.depth_position = 'QB' AND dc.pos_rank = 1 AND dc.gsis_id = '00-0034869'
                        AND dc.snapshot_utc = (
                            SELECT max(dc2.snapshot_utc) FROM dc dc2
                            WHERE dc2.team = 'SEA' AND dc2.snapshot_utc < g.kickoff_utc
                        )
                  )
                UNION ALL
                {_pg_anchor("anchor_6_winston_497", "2024_13_CLE_DEN", "00-0031503", (("pg.passing_yards", 497), ("pg.passing_tds", 4), ("pg.passing_interceptions", 3), ("pg.passing_2pt_conversions", 1)))}
                UNION ALL
                {_tg_anchor("anchor_8_den_team_defense", "2024_13_CLE_DEN", "DEN", (("points_scored", 41), ("points_allowed", 32), ("def_sacks", 3), ("def_interceptions", 3), ("def_tds", 2)))}
                UNION ALL
                {_tg_anchor("anchor_8_cle_points_allowed_excluding_offense", "2024_13_CLE_DEN", "CLE", (("points_allowed", 41), ("points_allowed_excluding_offense", 29)), check_null=False)}
                UNION ALL
                {_pg_anchor("anchor_7_barkley_159", "2024_09_JAX_PHI", "00-0034844", (("pg.rushing_yards", 159), ("pg.receiving_yards", 40), ("pg.rushing_fumbles_lost", 1)))}
                UNION ALL
                {_pg_anchor("anchor_9_moody_kicker", "2024_01_NYJ_SF", "00-0038562", (("pg.fg_made", 6), ("pg.pat_made", 2), ("(coalesce(pg.fg_made_0_19, 0) + coalesce(pg.fg_made_20_29, 0) + coalesce(pg.fg_made_30_39, 0))", 2), ("pg.fg_made_40_49", 2), ("(coalesce(pg.fg_made_50_59, 0) + coalesce(pg.fg_made_60_, 0))", 2)))}
                UNION ALL
                {_pg_anchor("anchor_10_otton_snaps_without_a_stat", "2025_03_NYJ_TB", "00-0038129", (("pg.team", "TB"), ("pg.offense_snaps", 66), ("pg.targets", 0)))}
                UNION ALL
                SELECT 'anchor_11_brees_started', g.game_id FROM g
                WHERE g.game_id = '2019_18_MIN_NO' AND g.home_qb_id IS DISTINCT FROM '00-0020531'
                UNION ALL
                SELECT 'anchor_12_pryor_started', g.game_id FROM g
                WHERE g.game_id = '2013_03_OAK_DEN' AND g.away_qb_id IS DISTINCT FROM '00-0028825'
            """,
        ),
    ]

    def _weather_check(
        name: str, desc: str, col: str, regex: str, extra_filter: str, min_cov: float, tol: int, tol_label: str
    ) -> DataCheck:
        return _check(
            name,
            desc,
            f"""
                WITH both_sources AS (
                    SELECT s.{col} AS schedule_val,
                           TRY_CAST(regexp_extract(w.weather, '{regex}', 1) AS INTEGER) AS text_val
                    FROM read_parquet('{clean_schedules}') s
                    JOIN (SELECT game_id, min(weather) AS weather FROM read_parquet('{clean_pbp}') GROUP BY game_id) w
                      USING (game_id)
                    WHERE s.{col} IS NOT NULL{extra_filter}
                )
                SELECT count(*) AS games_with_schedule_{col}, count(text_val) AS with_text_{col},
                       count(*) FILTER (WHERE abs(schedule_val - text_val) <= {tol}) AS within_{tol_label}
                FROM both_sources
                HAVING count(*) >= 100
                   AND (count(text_val) < {min_cov} * count(*)
                        OR count(*) FILTER (WHERE abs(schedule_val - text_val) <= {tol}) < 0.95 * count(text_val))
            """,
        )

    if include_clean_cross_checks:
        assert clean_dir is not None and set_aside_dir is not None
        fanout_pairs = (
            ("game", clean_schedules, ""),
            ("player", clean_players, ""),
            ("player_game_stat_lines", clean_player_stats, " WHERE has_stat_line"),
            ("play", clean_pbp, ""),
            ("depth_chart_snapshot", clean_depth, ""),
        )
        fanout_unions = "\n                            UNION ALL\n".join(
            f"""                            SELECT '{name}' AS table_name,
                                   (SELECT count(*) FROM silver_nfl.{name.removesuffix("_stat_lines")}{extra}) AS core_rows,
                                   (SELECT count(*) FROM read_parquet('{clean_p}')) AS source_rows"""
            for name, clean_p, extra in fanout_pairs
        )
        if snap_counts_table is not None:
            resolved_snaps_sql = f"SELECT * FROM {snap_counts_table}"
        else:
            if core_dir is None:
                raise ValueError("core_dir or snap_counts_table is required when include_clean_cross_checks is True")
            raw_snaps_sql = snap_counts_with_player_sql(clean_dir, core_dir)
            try:
                connection.execute(f"CREATE OR REPLACE TEMP TABLE _nfl_snap_counts_resolved AS ({raw_snaps_sql})")
                resolved_snaps_sql = "SELECT * FROM _nfl_snap_counts_resolved"
            except duckdb.Error:
                resolved_snaps_sql = raw_snaps_sql
        checks.extend(
            [
                _check(
                    "core_zero_join_fanout",
                    "Core tables hold exactly the rows of their sources (zero fan-out or accidental row drops)",
                    f"""
                        WITH row_counts AS (
{fanout_unions}
                            UNION ALL
                            SELECT 'player_game',
                                   (SELECT count(*) FROM silver_nfl.player_game),
                                   (SELECT count(*) FROM (
                                        SELECT game_id, player_id FROM read_parquet('{clean_player_stats}')
                                        UNION
                                        SELECT game_id, player_id FROM ({resolved_snaps_sql})
                                        WHERE player_id IS NOT NULL
                                   ))
                            UNION ALL
                            SELECT 'depth_chart_week',
                                   (SELECT count(*) FROM silver_nfl.depth_chart_week),
                                   (SELECT count(*) FROM (
                                        SELECT DISTINCT season, week, game_type, club_code, gsis_id, formation, depth_team,
                                               {depth_chart_slot_sql("depth_position", "position")}
                                        FROM read_parquet('{clean_depth_week}')
                                   ))
                            UNION ALL
                            SELECT 'team_game_strict_era',
                                   (SELECT count(*) FROM silver_nfl.team_game WHERE season >= {STRICT_MIN_SEASON}),
                                   2 * (SELECT count(*) FROM silver_nfl.game WHERE season >= {STRICT_MIN_SEASON} AND home_score IS NOT NULL)
                        )
                        SELECT table_name, core_rows, source_rows FROM row_counts WHERE core_rows != source_rows
                    """,
                ),
                _weather_check(
                    "core_weather_text_agrees_with_schedule",
                    "Where the schedule has a temperature, the weather text has one for at least half of the games and agrees within 3 degrees F for at least 95% of those",
                    "temp",
                    TEMPERATURE_IN_WEATHER_TEXT,
                    "",
                    0.5,
                    3,
                    "3_degrees",
                ),
                _check(
                    "core_snap_join_coverage",
                    f"At least 99.5% of {STRICT_MIN_SEASON}+ skill-position snap_counts rows resolve to player.gsis_id",
                    f"""
                        WITH mapped AS (
                            SELECT game_id, pfr_id, player_id
                            FROM ({resolved_snaps_sql})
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
                _check(
                    "core_snap_teams_consistent_within_game",
                    "Within a game, snap_counts lists every player who has a stat line for one team under one team",
                    f"""
                        SELECT s.game_id, s.team, count(DISTINCT sn.team) AS snap_count_teams
                        FROM read_parquet('{clean_player_stats}') s
                        JOIN silver_nfl.player p ON p.gsis_id = s.player_id
                        JOIN read_parquet('{clean_snaps}') sn
                          ON sn.game_id = s.game_id AND NULLIF(sn.pfr_player_id, '') = NULLIF(p.pfr_id, '')
                        GROUP BY s.game_id, s.team
                        HAVING count(DISTINCT sn.team) > 1
                    """,
                ),
                _check(
                    "core_snap_11_player_physics",
                    f"For {STRICT_MIN_SEASON}+, sum(offense_snaps)/max(offense_snaps) per team-game stays within [10.0, 12.0]",
                    f"""
                        SELECT game_id, team,
                               round(sum(offense_snaps) / NULLIF(max(offense_snaps), 0), 3) AS snap_ratio
                        FROM read_parquet('{clean_snaps}')
                        WHERE season >= {STRICT_MIN_SEASON}
                        GROUP BY game_id, team
                        HAVING max(offense_snaps) > 0
                           AND (sum(offense_snaps) / max(offense_snaps) < 10.0 OR sum(offense_snaps) / max(offense_snaps) > 12.0)
                    """,
                ),
                _check(
                    "core_snap_pct_11_player_warn",
                    f"For {STRICT_MIN_SEASON}+, sum(offense_pct) per team-game outside [10.5, 11.5] (e.g. PFR denominator quirks)",
                    f"""
                        SELECT game_id, team, round(sum(coalesce(offense_pct, 0)), 3) AS offense_pct_sum
                        FROM read_parquet('{clean_snaps}')
                        WHERE season >= {STRICT_MIN_SEASON}
                        GROUP BY game_id, team
                        HAVING sum(coalesce(offense_pct, 0)) < 10.5 OR sum(coalesce(offense_pct, 0)) > 11.5
                    """,
                    "warn",
                ),
                _check(
                    "core_rest_days_agree_with_schedule",
                    "In every season, home_rest and away_rest equal the schedule's own rest for at least 95% of team-games (the build recounts them, and the schedule is wrong only after Saturday and moved games)",
                    f"""
                        WITH team_games AS (
                            SELECT g.season, g.home_rest AS built_rest, s.home_rest AS listed_rest
                            FROM silver_nfl.game g JOIN read_parquet('{clean_schedules}') s USING (game_id)
                            UNION ALL
                            SELECT g.season, g.away_rest, s.away_rest
                            FROM silver_nfl.game g JOIN read_parquet('{clean_schedules}') s USING (game_id)
                        )
                        SELECT season, count(*) AS team_games,
                               count(*) FILTER (WHERE built_rest IS DISTINCT FROM listed_rest) AS differ_from_schedule
                        FROM team_games
                        GROUP BY season
                        HAVING count(*) >= 100
                           AND count(*) FILTER (WHERE built_rest IS DISTINCT FROM listed_rest) > 0.05 * count(*)
                    """,
                ),
                _weather_check(
                    "core_wind_text_agrees_with_schedule",
                    "Where the schedule has a valid wind, the weather text has one for at least 75% of games and agrees within 5 mph for at least 95% of those",
                    "wind",
                    WIND_IN_WEATHER_TEXT,
                    " AND s.wind BETWEEN 0 AND 55",
                    0.75,
                    5,
                    "5_mph",
                ),
            ]
        )

    if (
        include_clean_cross_checks
        and clean_dir is not None
        and (clean_dir / "ngs_passing" / "ngs_passing.parquet").exists()
        and (clean_dir / "ngs_rushing" / "ngs_rushing.parquet").exists()
        and (clean_dir / "ngs_receiving" / "ngs_receiving.parquet").exists()
    ):
        checks.append(
            _check(
                "core_ngs_weekly_join_complete",
                "All weekly NGS rows (after SB week 22->21 / 23->22 mapping) join into player_game with 0 misses",
                f"""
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
                    LEFT JOIN silver_nfl.player_game pg USING (season, week, gsis_id)
                    WHERE pg.gsis_id IS NULL
                """,
            )
        )

    # expected_fantasy_points_week comes from ffverse's independent play-by-play build (section 2.14 of docs/DATA_VERIFICATION.md).
    if include_clean_cross_checks and has_expected_points:
        assert clean_dir is not None
        clean_expected_points = sql_path(clean_dir / "expected_fantasy_points_week" / "*.parquet")
        checks += [
            _check(
                "core_expected_points_rows_in_player_game",
                "Every expected_fantasy_points_week row has a player_game row of the same player, game and team",
                f"""
                    SELECT ep.game_id, ep.player_id AS gsis_id, ep.posteam, pg.team
                    FROM read_parquet('{clean_expected_points}', union_by_name=true) ep
                    LEFT JOIN silver_nfl.player_game pg
                      ON pg.game_id = ep.game_id AND pg.gsis_id = ep.player_id
                    WHERE pg.gsis_id IS NULL OR {normalize_franchise_code_sql("ep.posteam")} IS DISTINCT FROM pg.team
                """,
            ),
            _check(
                "core_expected_points_agree_on_receptions",
                "Per season, at least 99.5% of expected_fantasy_points_week rows have player_game's receptions",
                f"""
                    SELECT pg.season, count(*) AS matched_rows,
                           count(*) FILTER (WHERE ep.receptions IS DISTINCT FROM pg.receptions) AS receptions_differ
                    FROM read_parquet('{clean_expected_points}', union_by_name=true) ep
                    JOIN silver_nfl.player_game pg
                      ON pg.game_id = ep.game_id AND pg.gsis_id = ep.player_id
                    GROUP BY pg.season
                    HAVING count(*) FILTER (WHERE ep.receptions IS DISTINCT FROM pg.receptions) > 0.005 * count(*)
                """,
            ),
        ]
    if has_expected_points:
        checks.append(
            _check(
                "core_expected_points_actual_agrees_with_ppr",
                "Per season, at least 95% of player_game rows with expected points have ffverse's actual points (expected plus over expected) within 0.1 of fantasy_points_ppr",
                """
                    SELECT season, count(*) AS rows_with_expected_points,
                           count(*) FILTER (WHERE agrees_with_ppr IS NOT TRUE) AS rows_off_ppr
                    FROM (
                        SELECT season,
                               abs(expected_total_fantasy_points + total_fantasy_points_over_expected
                                   - fantasy_points_ppr) <= 0.1 AS agrees_with_ppr
                        FROM silver_nfl.player_game
                        WHERE expected_total_fantasy_points IS NOT NULL
                    )
                    GROUP BY season
                    HAVING count(*) FILTER (WHERE agrees_with_ppr IS NOT TRUE) > 0.05 * count(*)
                """,
            )
        )

    # From 2001 upstream records team-credited stats (such as penalty safeties) on a null-player row in one game that week, which ingest sets aside (section 2.17 of docs/DATA_VERIFICATION.md).
    if include_clean_cross_checks and set_aside_dir is not None:
        set_aside_player_stats_dir = set_aside_dir / "stats_player_week"
        if any(set_aside_player_stats_dir.glob("*.parquet")):
            set_aside_player_stats = sql_path(set_aside_player_stats_dir / "*.parquet")
            checks.append(
                _check(
                    "core_safeties_add_up_each_week",
                    "Each week, team_game's safeties equal player_game's plus those of the stat rows set aside for having no player",
                    f"""
                        WITH team_safeties AS (
                            SELECT season, week, sum(coalesce(def_safeties, 0)) AS safeties
                            FROM silver_nfl.team_game
                            GROUP BY ALL
                        ),
                        player_safeties AS (
                            SELECT season, week, sum(coalesce(def_safeties, 0)) AS safeties
                            FROM silver_nfl.player_game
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
                    "warn",
                )
            )

    if participation_seasons:
        part_cols = (
            ("offense_personnel", "with_off_personnel"),
            ("defense_personnel", "with_def_personnel"),
            ("offense_formation", "with_off_formation"),
            ("defenders_in_box", "with_box"),
            ("offense_players", "with_off_players"),
            ("defense_players", "with_def_players"),
            ("offense_rb_count", "with_off_rb_count"),
            ("defense_db_count", "with_def_db_count"),
        )
        # Upstream switched personnel strings from position groups to individual positions in 2023 (section 2.11 of docs/DATA_VERIFICATION.md).
        checks.extend(
            [
                _check(
                    "core_personnel_counts_steady_across_seasons",
                    "In every season with participation, 1 RB and 1 TE are on 40-80% of pass and run plays, and defenses average 4.5-5.2 defensive backs",
                    f"""
                        WITH season_summary AS (
                            SELECT season, count(*) AS plays,
                                   count(offense_rb_count) AS with_off_rb_count,
                                   count(defense_db_count) AS with_def_db_count,
                                   avg((offense_rb_count = 1 AND offense_te_count = 1)::INTEGER) AS raw_share_1_rb_1_te,
                                   avg(defense_db_count) AS raw_average_defensive_backs
                            FROM silver_nfl.play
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
                _check(
                    "core_starting_qb_took_the_first_snap",
                    "In seasons with participation, when one quarterback on the team's roster was on the field for its first pass, run, kneel or spike other than a two-point try and dropped back in the game, he is game.home_qb_id / away_qb_id",
                    f"""
                        WITH first_snap AS (
                            SELECT game_id, posteam AS team, any_value(season) AS season, any_value(week) AS week,
                                   arg_min(offense_players, (order_sequence, play_id)) AS players
                            FROM silver_nfl.play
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
                            JOIN silver_nfl.player_week_availability r
                              ON r.season = f.season AND r.week = f.week AND r.team = f.team
                             AND r.gsis_id = f.gsis_id AND r.roster_position = 'QB'
                            GROUP BY f.game_id, f.team
                        ),
                        dropped_back AS (
                            SELECT DISTINCT game_id, posteam AS team, coalesce(passer_player_id, rusher_player_id) AS qb_id
                            FROM silver_nfl.play
                            WHERE season IN ({participation_seasons_sql}) AND qb_dropback = 1
                        ),
                        starters AS (
                            SELECT game_id, home_team AS team, home_qb_id AS qb_id FROM silver_nfl.game
                            WHERE home_score IS NOT NULL
                            UNION ALL
                            SELECT game_id, away_team, away_qb_id FROM silver_nfl.game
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
                _check(
                    "core_play_participation_coverage",
                    "In seasons where pbp_participation is published, at least 98% of pass and run plays carry participation fields and derived counts",
                    f"""
                        SELECT season, count(*) AS scrimmage_plays,
                               {", ".join(f"count({col}) AS {alias}" for col, alias in part_cols)}
                        FROM silver_nfl.play
                        WHERE season IN ({participation_seasons_sql}) AND play_type IN ('pass', 'run')
                        GROUP BY season
                        HAVING count(*) >= 1000 AND ({_coverage_having([(col, 0.98) for col, _ in part_cols])})
                    """,
                ),
            ]
        )

    if include_clean_cross_checks and clean_dir is not None and any((clean_dir / "ftn_charting").glob("*.parquet")):
        ftn_cols = (
            ("ftn_is_play_action", "with_pa"),
            ("ftn_starting_hash", "with_hash"),
            ("ftn_qb_location", "with_qb_loc"),
        )
        ftn_selects = ",\n                           ".join(
            f"count(p.{col}) FILTER (WHERE p.play_type IN ({_FTN_CHARTED_PLAY_TYPES})) AS {alias}"
            for col, alias in ftn_cols
        )
        checks.append(
            _check(
                "core_play_ftn_coverage_since_2023",
                "From 2023 onward, games in bronze/nflverse/clean/ftn_charting fill FTN play-action, hash, and QB location on every eligible play and read_thrown on every pass",
                f"""
                    WITH charted_games AS (
                        SELECT DISTINCT nflverse_game_id AS game_id
                        FROM read_parquet('{clean_ftn}', union_by_name=true)
                    )
                    SELECT p.season, p.game_id,
                           count(*) FILTER (WHERE p.play_type IN ({_FTN_CHARTED_PLAY_TYPES})) AS eligible_plays,
                           {ftn_selects},
                           count(*) FILTER (WHERE p.play_type = 'pass') AS pass_plays,
                           count(p.ftn_read_thrown) FILTER (WHERE p.play_type = 'pass') AS with_read_thrown
                    FROM silver_nfl.play p
                    JOIN charted_games cg USING (game_id)
                    WHERE p.season >= 2023
                    GROUP BY p.season, p.game_id
                    HAVING {" OR ".join(f"{alias} != eligible_plays" for _, alias in ftn_cols)}
                        OR with_read_thrown != pass_plays
                """,
            )
        )

    dk_rules = load_draftkings_rules()
    register_draftkings_macros(connection)
    dk_offense_pg_sql, dk_dst_tg_sql = "dk_offense_points_row(pg)", "dk_dst_points_row(tg)"
    o = dk_rules.offense
    ppr_terms = [
        "CAST(pg.fantasy_points_ppr AS DOUBLE)",
        _ppr_delta(float(o.passing_yards) - 0.04, "coalesce(pg.passing_yards, 0)"),
        _ppr_delta(float(o.passing_tds) - 4.0, "coalesce(pg.passing_tds, 0)"),
        _ppr_bonus("passing_yards", o.passing_300_yards_bonus),
        _ppr_delta(float(o.passing_interceptions) + 2.0, "coalesce(pg.passing_interceptions, 0)"),
        _ppr_delta(float(o.rushing_yards) - 0.1, "coalesce(pg.rushing_yards, 0)"),
        _ppr_delta(float(o.rushing_tds) - 6.0, "coalesce(pg.rushing_tds, 0)"),
        _ppr_bonus("rushing_yards", o.rushing_100_yards_bonus),
        _ppr_delta(float(o.receiving_yards) - 0.1, "coalesce(pg.receiving_yards, 0)"),
        _ppr_delta(float(o.receiving_tds) - 6.0, "coalesce(pg.receiving_tds, 0)"),
        _ppr_bonus("receiving_yards", o.receiving_100_yards_bonus),
        _ppr_delta(float(o.receptions) - 1.0, "coalesce(pg.receptions, 0)"),
        f"({_ppr_delta(float(o.fumbles_lost), 'coalesce(pg.fumbles_lost_total, 0)')} + 2.0 * CAST(coalesce(pg.sack_fumbles_lost, 0) + coalesce(pg.rushing_fumbles_lost, 0) + coalesce(pg.receiving_fumbles_lost, 0) AS DOUBLE))",
        _ppr_delta(
            float(o.two_point_conversions) - 2.0,
            "coalesce(pg.passing_2pt_conversions, 0) + coalesce(pg.rushing_2pt_conversions, 0) + coalesce(pg.receiving_2pt_conversions, 0)",
        ),
        _ppr_delta(float(o.return_tds) - 6.0, "coalesce(pg.special_teams_tds, 0)"),
        _ppr_delta(float(o.offensive_fumble_recovery_tds), "coalesce(pg.offensive_fumble_recovery_tds, 0)"),
    ]
    ppr_expected_dk_sql = f"({' + '.join(ppr_terms)})"
    offense_anchor_values = ",\n                        ".join(
        f"('{label}', '{game_id}', '{gsis_id}', CAST({expected_ppr!r} AS DOUBLE), CAST({expected_dk!r} AS DOUBLE))"
        for label, game_id, gsis_id, expected_ppr, expected_dk in _DK_OFFENSE_ANCHORS
    )
    dst_anchor_values = ",\n                        ".join(
        f"('{label}', '{game_id}', '{team}', CAST({expected_dk!r} AS DOUBLE))"
        for label, game_id, team, expected_dk in _DK_DST_ANCHORS
    )
    checks += [
        _check(
            "core_play_tackle_with_assist_consistent",
            f"For {STRICT_MIN_SEASON}+, tackle_with_assist = 1 iff tackle_with_assist_1_player_id is non-null",
            f"""
                SELECT game_id, play_id, tackle_with_assist, tackle_with_assist_1_player_id
                FROM silver_nfl.play
                WHERE season >= {STRICT_MIN_SEASON}
                  AND coalesce(tackle_with_assist = 1, false) IS DISTINCT FROM (tackle_with_assist_1_player_id IS NOT NULL)
            """,
        ),
        _check(
            "core_fg_made_equals_its_distance_buckets",
            f"For {STRICT_MIN_SEASON}+, player_game.fg_made equals the sum of its six FG distance buckets",
            f"""
                SELECT game_id, gsis_id, fg_made,
                       (coalesce(fg_made_0_19, 0) + coalesce(fg_made_20_29, 0) + coalesce(fg_made_30_39, 0)
                        + coalesce(fg_made_40_49, 0) + coalesce(fg_made_50_59, 0)
                        + coalesce(fg_made_60_, 0)) AS bucket_sum
                FROM silver_nfl.player_game
                WHERE season >= {STRICT_MIN_SEASON}
                  AND coalesce(fg_made, 0) IS DISTINCT FROM (
                      coalesce(fg_made_0_19, 0) + coalesce(fg_made_20_29, 0) + coalesce(fg_made_30_39, 0)
                      + coalesce(fg_made_40_49, 0) + coalesce(fg_made_50_59, 0) + coalesce(fg_made_60_, 0)
                  )
            """,
        ),
        _check(
            "dk_offense_reconciles_ppr",
            f"For {STRICT_MIN_SEASON}+, DraftKings offensive points match fantasy_points_ppr plus documented rule deltas",
            f"""
                SELECT pg.game_id, pg.gsis_id, pg.fantasy_points_ppr,
                       {dk_offense_pg_sql} AS dk_offense_points, {ppr_expected_dk_sql} AS expected_from_ppr
                FROM silver_nfl.player_game pg
                WHERE pg.season >= {STRICT_MIN_SEASON}
                  AND (pg.fantasy_points_ppr IS NULL OR abs(({dk_offense_pg_sql}) - ({ppr_expected_dk_sql})) > 1e-6)
            """,
        ),
        _check(
            "dk_anchor_scores_exact",
            "Pinned Section 5 anchor games match exact PPR and DraftKings offense and DST scores",
            f"""
                WITH g AS (SELECT game_id FROM silver_nfl.game),
                     offense_anchors(anchor, game_id, entity_id, expected_ppr, expected_dk) AS (VALUES {offense_anchor_values}),
                     dst_anchors(anchor, game_id, entity_id, expected_dk) AS (VALUES {dst_anchor_values}),
                     offense_eval AS (
                         SELECT a.anchor, g.game_id, a.entity_id, pg.gsis_id AS matched_id,
                                pg.fantasy_points_ppr AS actual_ppr, {dk_offense_pg_sql} AS actual_dk,
                                a.expected_ppr, a.expected_dk
                         FROM offense_anchors a
                         JOIN g ON g.game_id = a.game_id
                         LEFT JOIN silver_nfl.player_game pg ON pg.game_id = g.game_id AND pg.gsis_id = a.entity_id
                     ),
                     dst_eval AS (
                         SELECT a.anchor, g.game_id, a.entity_id, tg.team AS matched_id,
                                {dk_dst_tg_sql} AS actual_dk, a.expected_dk
                         FROM dst_anchors a
                         JOIN g ON g.game_id = a.game_id
                         LEFT JOIN silver_nfl.team_game tg ON tg.game_id = g.game_id AND tg.team = a.entity_id
                     )
                SELECT anchor, game_id, entity_id, actual_ppr, actual_dk, expected_dk FROM offense_eval
                WHERE matched_id IS NULL OR actual_ppr IS NULL
                   OR abs(CAST(actual_ppr AS DOUBLE) - expected_ppr) > 1e-6 OR abs(actual_dk - expected_dk) > 1e-6
                UNION ALL
                SELECT anchor, game_id, entity_id, CAST(NULL AS DOUBLE) AS actual_ppr, actual_dk, expected_dk FROM dst_eval
                WHERE matched_id IS NULL OR actual_dk IS NULL OR abs(actual_dk - expected_dk) > 1e-6
            """,
        ),
    ]

    return checks


def build_core_validation_checks(
    core_dir: Path,
    clean_dir: Path,
    set_aside_dir: Path,
    table_keys: Mapping[str, Sequence[str]],
    *,
    connection: duckdb.DuckDBPyConnection,
    include_clean_cross_checks: bool = True,
    snap_counts_table: str | None = None,
) -> list[DataCheck]:
    """The checks a silver/nfl build must pass, run against staged or published `silver/nfl/` tables.

    `set_aside_dir` holds the rows ingest set aside, which some checks count with the silver/nfl tables.
    When `include_clean_cross_checks` is False (e.g. verifying a lean medallion snapshot without Bronze files),
    only self-contained `silver/nfl/` checks run.
    """
    register_silver_nfl_views(connection, core_dir)
    return build_silver_nfl_view_checks(
        connection,
        clean_dir=clean_dir,
        set_aside_dir=set_aside_dir,
        table_keys=table_keys,
        include_clean_cross_checks=include_clean_cross_checks,
        snap_counts_table=snap_counts_table,
        core_dir=core_dir,
    )
