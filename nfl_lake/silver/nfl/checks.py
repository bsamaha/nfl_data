"""DuckDB check runner and publish-time checks for Bronze clean and Silver NFL tables.

Every check is a DuckDB SQL query returning failing rows (0 rows = pass). Hard rules (`error`) block
publishing; soft rules (`warn`) report anomalies. Thresholds are documented in `docs/DATA_VERIFICATION.md`.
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
    split_names,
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
_HISTORICAL_PLAYLESS_GAMES_SQL_LIST = ", ".join(f"'{g}'" for g in _HISTORICAL_PLAYLESS_GAMES)
# Upstream merges both teams of 16 Jacksonville home games (2001-2002) into the visitor's row (docs/DATA_VERIFICATION.md 2.13).
_GAMES_WHOSE_BOX_SCORES_DO_NOT_ADD_UP = (
    *_HISTORICAL_PLAYLESS_GAMES,
    *(
        f"{yr}_{wk}_JAX"
        for yr, wks in (
            (2001, ("01_PIT", "02_TEN", "03_CLE", "06_BUF", "09_CIN", "11_BAL", "12_GB", "16_KC")),
            (2002, ("01_IND", "04_NYJ", "05_PHI", "08_HOU", "10_WAS", "13_PIT", "14_CLE", "16_TEN")),
        )
        for wk in wks
    ),
)
_GAMES_WHOSE_BOX_SCORES_DO_NOT_ADD_UP_SQL_LIST = ", ".join(f"'{g}'" for g in _GAMES_WHOSE_BOX_SCORES_DO_NOT_ADD_UP)
# Seasons where upstream participation lists hold != 11 players on hundreds of plays (docs/DATA_VERIFICATION.md 2.11).
_SEASONS_WITH_PARTICIPATION_COUNTS_OFF = "2016, 2018, 2019"
# Max in-season FTN pull lag measured at 52.5 days after kickoff (docs/DATA_VERIFICATION.md 2.20).
_DAYS_FTN_MAY_TAKE_TO_CHART_A_GAME = 60
_SAMPLE_ROW_LIMIT = 5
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

_TEAM_DOMAIN_COLS = tuple(
    (tbl, col)
    for item in split_names(
        "game.home_team game.away_team team_game.team team_game.opponent player.latest_team player.draft_team "
        "player_game.team player_game.opponent play.home_team play.away_team play.posteam play.defteam "
        "player_week_availability.team depth_chart_snapshot.team depth_chart_week.team game_depth_chart.team"
    )
    for tbl, col in (item.split("."),)
)
_TEAM_SUM_COLS = split_names(
    "completions attempts passing_yards passing_tds passing_interceptions carries rushing_yards rushing_tds "
    "receptions targets receiving_yards receiving_tds"
)
_PG_PASS_THROUGH_COLS = split_names(
    "target_share air_yards_share wopr roster_position offense_snaps defense_snaps st_snaps"
)
_PG_FEED_COLS = split_names(
    "ngs_pass_cpoe ngs_rush_efficiency ngs_rec_avg_separation expected_total_fantasy_points ngs_rush_ryoe "
    "pfr_pass_times_pressured pfr_rush_yards_before_contact pfr_rec_drops pfr_def_pressures"
)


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
        return [o for o in self.outcomes if o.query_error or (o.severity == "error" and o.failure_count > 0)]

    @property
    def warnings(self) -> list[CheckOutcome]:
        return [o for o in self.outcomes if not o.query_error and o.severity == "warn" and o.failure_count > 0]

    @property
    def passed(self) -> bool:
        return not self.errors


def _orders_its_rows(connection: duckdb.DuckDBPyConnection, query: str) -> bool:
    parsed = json.loads(connection.execute("SELECT json_serialize_sql(?)", [query]).fetchall()[0][0])
    return not parsed["error"] and any(
        modifier["type"] == "ORDER_MODIFIER" for modifier in parsed["statements"][0]["node"]["modifiers"]
    )


def run_checks(connection: duckdb.DuckDBPyConnection, checks: Sequence[DataCheck]) -> CheckReport:
    """Execute every check query and capture failing row counts plus a deterministic sample."""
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


def _check(name: str, description: str, query: str, severity: CheckSeverity = "error") -> DataCheck:
    return DataCheck(name=name, severity=severity, description=description, query=query)


def _played_teams_sql(extra_cols: str = "", where: str = "") -> str:
    w = f" AND {where}" if where else ""
    hc = f", {extra_cols.replace('SIDE_', 'home_')}" if extra_cols else ""
    ac = f", {extra_cols.replace('SIDE_', 'away_')}" if extra_cols else ""
    return (
        f"SELECT game_id, home_team AS team{hc} FROM silver_nfl.game WHERE home_score IS NOT NULL{w} "
        f"UNION ALL SELECT game_id, away_team{ac} FROM silver_nfl.game WHERE home_score IS NOT NULL{w}"
    )


def _orphan_fk_checks(clean_dir: Path, sched_sql: str, clean_paths: Mapping[str, str]) -> list[DataCheck]:
    srcs = split_names(
        "pbp stats_player_week stats_team_week snap_counts pfr_week_pass pfr_week_rush pfr_week_rec pfr_week_def"
    )
    sources = " UNION ".join(f"SELECT '{n}' AS source, game_id FROM read_parquet('{clean_paths[n]}')" for n in srcs)
    q = f"WITH all_game_ids AS ({sources}) SELECT all_game_ids.source, all_game_ids.game_id FROM all_game_ids LEFT JOIN read_parquet('{sched_sql}') g USING (game_id) WHERE g.game_id IS NULL"
    checks = [_check("clean_no_orphan_game_ids", "All game_ids in pbp, stats, snaps, PFR exist in schedules", q)]
    for ds, name, uopt in (
        ("pbp_participation", "clean_participation_no_orphan_game_ids", ", union_by_name=true"),
        ("ftn_charting", "clean_ftn_no_orphan_game_ids", ""),
    ):
        if any((clean_dir / ds).glob("*.parquet")):
            q = f"SELECT DISTINCT src.nflverse_game_id AS game_id FROM read_parquet('{clean_paths[ds]}'{uopt}) src LEFT JOIN read_parquet('{sched_sql}') g ON src.nflverse_game_id = g.game_id WHERE g.game_id IS NULL"
            checks.append(_check(name, f"nflverse_game_id in {ds} exists in schedules", q))
    return checks


def _lag_warn_checks(
    clean_dir: Path, sched_sql: str, clean_paths: Mapping[str, str], *, cutoff_sql: str, ftn_cutoff_sql: str
) -> list[DataCheck]:
    feeds = (
        ("pbp_games", "pbp"),
        ("player_games", "stats_player_week"),
        ("team_games", "stats_team_week"),
        ("snap_games", "snap_counts"),
    )
    feed_ctes = ", ".join(f"{a} AS (SELECT DISTINCT game_id FROM read_parquet('{clean_paths[d]}'))" for a, d in feeds)
    ex = f"p.game_id NOT IN ({_HISTORICAL_PLAYLESS_GAMES_SQL_LIST})"
    missing_unions = " UNION ALL ".join(
        f"SELECT '{n}' AS missing_from, p.game_id, p.season, p.gameday, p.latest_season FROM played p LEFT JOIN {a} x USING (game_id) WHERE {cond} AND x.game_id IS NULL"
        for n, a, cond in (
            ("pbp", "pbp_games", ex),
            ("stats_player_week", "player_games", ex),
            ("stats_team_week", "team_games", ex),
            ("snap_counts", "snap_games", "p.season >= 2013"),
        )
    )
    m_cte = (
        f"WITH played AS (SELECT game_id, season, CAST(gameday AS DATE) AS gameday, max(season) OVER () AS latest_season "
        f"FROM read_parquet('{sched_sql}') WHERE home_score IS NOT NULL), {feed_ctes}, missing AS ({missing_unions})"
    )
    q1 = f"{m_cte} SELECT missing_from, game_id FROM missing WHERE season < latest_season OR gameday < DATE '{cutoff_sql}'"
    q2 = f"{m_cte} SELECT missing_from, game_id, gameday FROM missing WHERE season = latest_season AND gameday >= DATE '{cutoff_sql}'"
    checks = [
        _check(
            "clean_played_games_in_core_feeds",
            "Played games >2d old appear in core feeds (DATA_VERIFICATION.md 2.1)",
            q1,
        ),
        _check(
            "clean_played_games_in_core_feeds_recent_lag",
            "Latest-season games <=2d old missing from core feeds",
            q2,
            "warn",
        ),
    ]
    if any((clean_dir / "ftn_charting").glob("*.parquet")):
        uncharted = (
            f"SELECT played.game_id, played.season, played.week, CAST(played.gameday AS DATE) AS gameday FROM read_parquet('{sched_sql}') played "
            f"LEFT JOIN (SELECT DISTINCT nflverse_game_id AS game_id FROM read_parquet('{clean_paths['ftn_charting']}')) c USING (game_id) "
            f"WHERE played.season >= 2022 AND played.home_score IS NOT NULL AND c.game_id IS NULL"
        )
        d_lim = _DAYS_FTN_MAY_TAKE_TO_CHART_A_GAME
        for name, op, sev, desc in (
            (
                "clean_ftn_covers_played_games",
                "<",
                "error",
                f"2022+ games >{d_lim}d old appear in ftn_charting (DATA_VERIFICATION.md 2.20)",
            ),
            ("clean_ftn_in_season_lag", ">=", "warn", f"2022+ games <={d_lim}d old missing from ftn_charting"),
        ):
            q = f"SELECT game_id, season, week, gameday FROM ({uncharted}) WHERE gameday {op} DATE '{ftn_cutoff_sql}' ORDER BY season, week, game_id"
            checks.append(_check(name, desc, q, sev))
    for name, ms, ds, uflag in (
        ("clean_expected_points_in_season_lag", 2016, "expected_fantasy_points_week", True),
        ("clean_pfr_in_season_lag", 2018, "pfr_week_pass", False),
    ):
        if any((clean_dir / ds).glob("*.parquet")):
            uo = ", union_by_name=true" if uflag else ""
            q = (
                f"SELECT g.game_id, g.season, g.week FROM read_parquet('{sched_sql}') g "
                f"LEFT JOIN (SELECT DISTINCT game_id FROM read_parquet('{clean_paths[ds]}'{uo})) f USING (game_id) "
                f"WHERE g.season >= {ms} AND g.home_score IS NOT NULL AND f.game_id IS NULL ORDER BY g.season, g.week, g.game_id"
            )
            checks.append(_check(name, f"Played games since {ms} not yet in {ds}", q, "warn"))
    return checks


def build_clean_readiness_checks(clean_dir: Path, *, as_of_date: date | None = None) -> list[DataCheck]:
    """Readiness checks across the datasets in `data/bronze/nflverse/clean/`."""
    today = as_of_date or datetime.now(UTC).date()
    cutoff_sql = (today - timedelta(days=2)).isoformat()
    ftn_cutoff_sql = (today - timedelta(days=_DAYS_FTN_MAY_TAKE_TO_CHART_A_GAME)).isoformat()
    sched = sql_path(clean_dir / "schedules" / "games.parquet")
    clean_paths = {
        name: sql_path(clean_dir / name / "*.parquet")
        for name in (
            "pbp",
            "stats_player_week",
            "stats_team_week",
            "snap_counts",
            "pbp_participation",
            "ftn_charting",
            "pfr_week_pass",
            "pfr_week_rush",
            "pfr_week_rec",
            "pfr_week_def",
            "expected_fantasy_points_week",
        )
    }
    reg_check = _check(
        "clean_reg_game_counts",
        "Completed seasons match expected NFL regular-season game counts (248 / 256 / 272; 271 in 2022)",
        f"WITH season_counts AS (SELECT season, count(*) FILTER (WHERE game_type = 'REG') AS reg_total, "
        f"count(*) FILTER (WHERE game_type = 'REG' AND home_score IS NOT NULL) AS reg_played, "
        f"max(season) OVER () AS latest_season FROM read_parquet('{sched}') GROUP BY season) "
        f"SELECT season, reg_played, reg_total FROM season_counts WHERE season < latest_season AND ("
        f"reg_played != reg_total OR reg_total != CASE WHEN season <= 2001 THEN 248 WHEN season <= 2020 THEN 256 "
        f"WHEN season = 2022 THEN 271 ELSE 272 END)",
    )
    return [
        reg_check,
        *_orphan_fk_checks(clean_dir, sched, clean_paths),
        *_lag_warn_checks(clean_dir, sched, clean_paths, cutoff_sql=cutoff_sql, ftn_cutoff_sql=ftn_cutoff_sql),
    ]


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


def parquet_column_types(
    connection: duckdb.DuckDBPyConnection, parquet_glob: str, *, union_by_name: bool = False
) -> dict[str, str]:
    read_options = ", union_by_name=true" if union_by_name else ""
    rows = connection.sql(f"DESCRIBE SELECT * FROM read_parquet('{parquet_glob}'{read_options})").fetchall()
    return {str(row[0]): str(row[1]) for row in rows}


def _unique_key_check(table_keys: Mapping[str, Sequence[str]]) -> DataCheck:
    query = " UNION ALL ".join(
        f"SELECT '{tbl}' AS table_name, count(*) - count(DISTINCT ({', '.join(cols)})) AS dups, "
        f"count(*) FILTER (WHERE {' OR '.join(f'{c} IS NULL' for c in cols)}) AS nulls "
        f"FROM silver_nfl.{tbl} HAVING dups > 0 OR nulls > 0"
        for tbl, cols in table_keys.items()
    )
    return _check("core_keys_unique", "Primary keys are unique and non-null on every core table", query)


def _foreign_key_check(name: str, desc: str, refs: Sequence[tuple[str, str, str, str, str, str]]) -> DataCheck:
    query = " UNION ALL ".join(
        f"SELECT '{key_name}' AS fk, c.{child_col} AS bad_key "
        f"FROM silver_nfl.{child_tbl} c LEFT JOIN silver_nfl.{parent_tbl} p ON c.{child_col} = p.{parent_col} "
        f"WHERE {extra} p.{parent_col} IS NULL"
        for key_name, child_tbl, child_col, parent_tbl, parent_col, extra in refs
    )
    return _check(name, desc, query)


def _enum_domain_check(
    name: str, desc: str, domain_columns: Sequence[tuple[str, str]], allowed_values: Sequence[str]
) -> DataCheck:
    allowed_sql = ", ".join(f"'{code}'" for code in allowed_values)
    unions = " UNION ALL ".join(
        f"SELECT '{t}.{c}' AS col_name, {c} AS team_code FROM silver_nfl.{t}" for t, c in domain_columns
    )
    return _check(
        name,
        desc,
        f"WITH team_vals AS ({unions}) SELECT col_name, team_code, count(*) AS cnt "
        f"FROM team_vals WHERE team_code IS NOT NULL AND team_code NOT IN ({allowed_sql}) GROUP BY col_name, team_code",
    )


def _gated_nullness_check(
    name: str, desc: str, table: str, select_cols: Sequence[str], rules: Sequence[tuple[str, Sequence[str]]]
) -> DataCheck:
    preds = " OR ".join(f"({gate} AND ({' OR '.join(f'{c} IS NOT NULL' for c in cols)}))" for gate, cols in rules)
    return _check(name, desc, f"SELECT {', '.join(select_cols)} FROM silver_nfl.{table} WHERE {preds}")


def _nonfinite_float_check(
    connection: duckdb.DuckDBPyConnection, name: str, desc: str, table: str, key_cols: Sequence[str]
) -> DataCheck:
    float_cols = [
        c for c, dt in view_column_types(connection, f"silver_nfl.{table}").items() if dt in ("FLOAT", "DOUBLE")
    ]
    where_sql = (
        " OR ".join(f'("{c}" IS NOT NULL AND NOT isfinite("{c}"))' for c in float_cols) if float_cols else "false"
    )
    return _check(name, desc, f"SELECT {', '.join(key_cols)} FROM silver_nfl.{table} WHERE {where_sql}")


def _range_checks() -> list[DataCheck]:
    # Next Gen Stats publishes these four on 0-100 scale and player_game divides by 100 (docs/DATA_VERIFICATION.md 2.12).
    ngs_cols = (
        ("ngs_pass_aggressiveness", "pass_aggressiveness"),
        ("ngs_pass_expected_completion_pct", "pass_expected_completion"),
        ("ngs_rush_pct_8_box", "rush_8_in_the_box"),
        ("ngs_rec_intended_air_yards_share", "receiving_intended_air_yards_share"),
    )
    q1 = (
        f"SELECT * FROM (SELECT {', '.join(f'median({c}) AS {a}' for c, a in ngs_cols)} FROM silver_nfl.player_game "
        f"WHERE season >= {STRICT_MIN_SEASON} HAVING count(*) > 0) WHERE {' OR '.join(f'{a} IS NULL OR {a} NOT BETWEEN 0.05 AND 1' for _, a in ngs_cols)}"
    )
    q2 = f"SELECT game_id, team, attempts, targets, attempts - targets AS gap FROM silver_nfl.team_game WHERE season >= {STRICT_MIN_SEASON} AND (attempts IS NULL OR targets IS NULL OR attempts - targets NOT BETWEEN 0 AND 15)"
    q3 = f"SELECT game_id, gsis_id, completions, attempts, receptions, targets, passing_yards, rushing_yards, receiving_yards, offense_pct, defense_pct, st_pct FROM silver_nfl.player_game WHERE season >= {STRICT_MIN_SEASON} AND ({' OR '.join(f'({p})' for p in _STAT_RANGE_PREDS)})"
    q4 = "SELECT game_id, season, temp, wind FROM silver_nfl.game WHERE (temp IS NOT NULL AND temp NOT BETWEEN -25 AND 125) OR (wind IS NOT NULL AND wind NOT BETWEEN 0 AND 55)"
    return [
        _check(
            "core_ngs_percentages_from_0_to_1",
            f"NGS pct medians in [0.05, 1] for {STRICT_MIN_SEASON}+ (DATA_VERIFICATION.md 2.12)",
            q1,
        ),
        _check("core_targets_vs_attempts_gap", f"team_game attempts - targets in [0, 15] for {STRICT_MIN_SEASON}+", q2),
        _check("core_stat_ranges_valid", f"Stat bounds & snap shares valid for {STRICT_MIN_SEASON}+", q3),
        _check("core_weather_bounds_valid", "Game temp in [-25, 125] F and wind in [0, 55] mph", q4),
    ]


def _pct_selects(columns: Sequence[str], *, alias: str = "") -> str:
    p = f"{alias}." if alias else ""
    return ", ".join(f"round(100.0 * count({p}{c}) / count(*), 3) AS pct_{c}" for c in columns)


def _coverage_having(pairs: Sequence[tuple[str, float]], *, alias: str = "") -> str:
    p = f"{alias}." if alias else ""
    return " OR ".join(f"count({p}{c}) < {floor} * count(*)" for c, floor in pairs)


def _ppr_expected_dk_sql(o: object) -> str:
    def d(c: float, e: str) -> str:
        return f"(CAST({float(c)!r} AS DOUBLE) * CAST({e} AS DOUBLE))"

    def b(col: str, bon: object) -> str:
        return f"(CASE WHEN coalesce(pg.{col}, 0) >= {bon.threshold} THEN CAST({float(bon.points)!r} AS DOUBLE) ELSE 0.0 END)"

    fumbles_2x = "2.0 * CAST(coalesce(pg.sack_fumbles_lost, 0) + coalesce(pg.rushing_fumbles_lost, 0) + coalesce(pg.receiving_fumbles_lost, 0) AS DOUBLE)"
    two_pts = "coalesce(pg.passing_2pt_conversions, 0) + coalesce(pg.rushing_2pt_conversions, 0) + coalesce(pg.receiving_2pt_conversions, 0)"
    terms = [
        "CAST(pg.fantasy_points_ppr AS DOUBLE)",
        d(float(o.passing_yards) - 0.04, "coalesce(pg.passing_yards, 0)"),
        d(float(o.passing_tds) - 4.0, "coalesce(pg.passing_tds, 0)"),
        b("passing_yards", o.passing_300_yards_bonus),
        d(float(o.passing_interceptions) + 2.0, "coalesce(pg.passing_interceptions, 0)"),
        d(float(o.rushing_yards) - 0.1, "coalesce(pg.rushing_yards, 0)"),
        d(float(o.rushing_tds) - 6.0, "coalesce(pg.rushing_tds, 0)"),
        b("rushing_yards", o.rushing_100_yards_bonus),
        d(float(o.receiving_yards) - 0.1, "coalesce(pg.receiving_yards, 0)"),
        d(float(o.receiving_tds) - 6.0, "coalesce(pg.receiving_tds, 0)"),
        b("receiving_yards", o.receiving_100_yards_bonus),
        d(float(o.receptions) - 1.0, "coalesce(pg.receptions, 0)"),
        f"({d(float(o.fumbles_lost), 'coalesce(pg.fumbles_lost_total, 0)')} + {fumbles_2x})",
        d(float(o.two_point_conversions) - 2.0, two_pts),
        d(float(o.return_tds) - 6.0, "coalesce(pg.special_teams_tds, 0)"),
        d(float(o.offensive_fumble_recovery_tds), "coalesce(pg.offensive_fumble_recovery_tds, 0)"),
    ]
    return f"({' + '.join(terms)})"


def _ea(
    label: str, tbl: str, key_col: str, game_id: str, eid: str, vals: Mapping[str, object], check_null: bool = True
) -> str:
    preds = " OR ".join(f"{col} IS DISTINCT FROM {repr(v) if isinstance(v, str) else v}" for col, v in vals.items())
    ng = f"{tbl}.{key_col} IS NULL OR " if check_null else ""
    return f"SELECT '{label}' AS anchor, g.game_id AS key_id FROM g LEFT JOIN {tbl} ON g.game_id = {tbl}.game_id AND {tbl}.{key_col} = '{eid}' WHERE g.game_id = '{game_id}' AND ({ng}{preds})"


def _anchor_queries() -> list[str]:
    fg_0_39 = "(coalesce(pg.fg_made_0_19, 0) + coalesce(pg.fg_made_20_29, 0) + coalesce(pg.fg_made_30_39, 0))"
    fg_50p = "(coalesce(pg.fg_made_50_59, 0) + coalesce(pg.fg_made_60_, 0))"
    pg_rows = (
        (
            "anchor_1_2015_oak_carr",
            "2015_01_CIN_OAK",
            "00-0031280",
            {"pg.team": "LV", "pg.passing_yards": 61, "pg.offense_snaps": 23},
        ),
        (
            "anchor_3_adams_trade",
            "2024_03_CAR_LV",
            "00-0031381",
            {"pg.team": "LV", "pg.receiving_yards": 40, "pg.offense_snaps": 61},
        ),
        (
            "anchor_3_adams_trade",
            "2024_15_NYJ_JAX",
            "00-0031381",
            {"pg.team": "NYJ", "pg.receiving_yards": 198, "pg.receiving_tds": 2, "pg.offense_snaps": 54},
        ),
        (
            "anchor_4_sb58_mahomes",
            "2023_22_SF_KC",
            "00-0033873",
            {"pg.passing_yards": 333, "pg.rushing_yards": 66, "pg.offense_snaps": 79, "pg.ngs_pass_attempts": 46},
        ),
        (
            "anchor_6_winston_497",
            "2024_13_CLE_DEN",
            "00-0031503",
            {
                "pg.passing_yards": 497,
                "pg.passing_tds": 4,
                "pg.passing_interceptions": 3,
                "pg.passing_2pt_conversions": 1,
            },
        ),
        (
            "anchor_7_barkley_159",
            "2024_09_JAX_PHI",
            "00-0034844",
            {"pg.rushing_yards": 159, "pg.receiving_yards": 40, "pg.rushing_fumbles_lost": 1},
        ),
        (
            "anchor_9_moody_kicker",
            "2024_01_NYJ_SF",
            "00-0038562",
            {"pg.fg_made": 6, "pg.pat_made": 2, fg_0_39: 2, "pg.fg_made_40_49": 2, fg_50p: 2},
        ),
        (
            "anchor_10_otton_snaps_without_a_stat",
            "2025_03_NYJ_TB",
            "00-0038129",
            {"pg.team": "TB", "pg.offense_snaps": 66, "pg.targets": 0},
        ),
    )
    return [
        *(_ea(lbl, "pg", "gsis_id", gid, eid, vals) for lbl, gid, eid, vals in pg_rows),
        _ea(
            "anchor_8_den_team_defense",
            "tg",
            "team",
            "2024_13_CLE_DEN",
            "DEN",
            {
                "tg.points_scored": 41,
                "tg.points_allowed": 32,
                "tg.def_sacks": 3,
                "tg.def_interceptions": 3,
                "tg.def_tds": 2,
            },
        ),
        _ea(
            "anchor_8_cle_points_allowed_excluding_offense",
            "tg",
            "team",
            "2024_13_CLE_DEN",
            "CLE",
            {"tg.points_allowed": 41, "tg.points_allowed_excluding_offense": 29},
            check_null=False,
        ),
    ]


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
    """Build Silver NFL validation checks querying registered `silver_nfl.*` views."""
    effective_keys = SILVER_NFL_TABLE_KEYS if table_keys is None else table_keys
    if set(effective_keys) != set(SILVER_NFL_TABLE_KEYS):
        raise ValueError(f"table_keys {sorted(effective_keys)} does not match {sorted(SILVER_NFL_TABLE_KEYS)}")
    if include_clean_cross_checks and (clean_dir is None or set_aside_dir is None):
        raise ValueError("clean_dir and set_aside_dir are required when include_clean_cross_checks is True")

    if include_clean_cross_checks:
        assert clean_dir is not None and set_aside_dir is not None
        c_sched, c_players = (
            sql_path(clean_dir / "schedules" / "games.parquet"),
            sql_path(clean_dir / "players" / "players.parquet"),
        )
        c_depth, c_depth_week = (
            sql_path(clean_dir / "depth_charts_snapshot" / "*.parquet"),
            sql_path(clean_dir / "depth_charts_week" / "*.parquet"),
        )
        c_pbp, c_pstats, c_snaps = (
            sql_path(clean_dir / "pbp" / "*.parquet"),
            sql_path(clean_dir / "stats_player_week" / "*.parquet"),
            sql_path(clean_dir / "snap_counts" / "*.parquet"),
        )
        c_ftn = sql_path(clean_dir / "ftn_charting" / "*.parquet")
        c_ngs = {k: sql_path(clean_dir / f"ngs_{k}" / f"ngs_{k}.parquet") for k in ("passing", "rushing", "receiving")}
        part_seasons = sorted(
            int(m.group(1))
            for p in (clean_dir / "pbp_participation").glob("*.parquet")
            if (m := re.fullmatch(r"pbp_participation_(\d{4})", p.stem)) is not None
        )
        has_ep = any((clean_dir / "expected_fantasy_points_week").glob("*.parquet"))
    else:
        part_seasons = []
        pg_types = view_column_types(connection, "silver_nfl.player_game")
        has_ep = "expected_total_fantasy_points" in pg_types and bool(
            connection.sql(
                "SELECT 1 FROM silver_nfl.player_game WHERE expected_total_fantasy_points IS NOT NULL LIMIT 1"
            ).fetchall()
        )
    part_seasons_sql = ", ".join(str(s) for s in part_seasons)
    ep_cov_sql = " OR count(pg.expected_total_fantasy_points) < 0.15 * count(*)" if has_ep else ""
    season_after_bad_box = 1 + max(int(g.split("_")[0]) for g in _GAMES_WHOSE_BOX_SCORES_DO_NOT_ADD_UP)

    anchor_query = " UNION ALL ".join(
        [
            "SELECT 'anchor_1_2015_oak_game' AS anchor, g.game_id AS key_id FROM g WHERE g.game_id = '2015_01_CIN_OAK' AND (g.home_team IS DISTINCT FROM 'LV' OR g.away_team IS DISTINCT FROM 'CIN' OR g.home_score IS DISTINCT FROM 13 OR g.away_score IS DISTINCT FROM 33 OR strftime(g.kickoff_utc AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%SZ') IS DISTINCT FROM '2015-09-13T20:25:00Z')",
            "SELECT 'anchor_2a_edt_kickoff', g.game_id FROM g WHERE g.game_id = '2025_01_ARI_NO' AND strftime(g.kickoff_utc AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%SZ') IS DISTINCT FROM '2025-09-07T17:00:00Z'",
            "SELECT 'anchor_2b_est_kickoff', g.game_id FROM g WHERE g.game_id = '2025_10_BAL_MIN' AND strftime(g.kickoff_utc AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%SZ') IS DISTINCT FROM '2025-11-09T18:00:00Z'",
            "SELECT 'anchor_5_depth_chart_asof', g.game_id FROM g WHERE g.game_id = '2025_10_ARI_SEA' AND NOT EXISTS (SELECT 1 FROM dc WHERE dc.team = 'SEA' AND dc.depth_position = 'QB' AND dc.pos_rank = 1 AND dc.gsis_id = '00-0034869' AND dc.snapshot_utc = (SELECT max(dc2.snapshot_utc) FROM dc dc2 WHERE dc2.team = 'SEA' AND dc2.snapshot_utc < g.kickoff_utc))",
            "SELECT 'anchor_11_brees_started', g.game_id FROM g WHERE g.game_id = '2019_18_MIN_NO' AND g.home_qb_id IS DISTINCT FROM '00-0020531'",
            "SELECT 'anchor_12_pryor_started', g.game_id FROM g WHERE g.game_id = '2013_03_OAK_DEN' AND g.away_qb_id IS DISTINCT FROM '00-0028825'",
            *_anchor_queries(),
        ]
    )

    dk_rules = load_draftkings_rules()
    register_draftkings_macros(connection)
    dk_offense_pg_sql, dk_dst_tg_sql = "dk_offense_points_row(pg)", "dk_dst_points_row(tg)"
    ppr_expected_dk_sql = _ppr_expected_dk_sql(dk_rules.offense)
    offense_anchor_values = ", ".join(
        f"('{lbl}', '{gid}', '{gsis}', CAST({eppr!r} AS DOUBLE), CAST({edk!r} AS DOUBLE))"
        for lbl, gid, gsis, eppr, edk in _DK_OFFENSE_ANCHORS
    )
    dst_anchor_values = ", ".join(
        f"('{lbl}', '{gid}', '{team}', CAST({edk!r} AS DOUBLE))" for lbl, gid, team, edk in _DK_DST_ANCHORS
    )

    fk_refs = (
        ("team_game.game_id", "team_game", "game_id", "game", "game_id", ""),
        ("player_game.game_id", "player_game", "game_id", "game", "game_id", ""),
        ("play.game_id", "play", "game_id", "game", "game_id", ""),
        ("depth_chart_week.game_id", "depth_chart_week", "game_id", "game", "game_id", "c.game_id IS NOT NULL AND"),
        ("game_depth_chart.game_id", "game_depth_chart", "game_id", "game", "game_id", ""),
        ("player_game.gsis_id", "player_game", "gsis_id", "player", "gsis_id", f"c.season >= {STRICT_MIN_SEASON} AND"),
    )
    gate_rules = (
        (
            "play_type IS DISTINCT FROM 'pass'",
            split_names("was_pressure defense_man_zone_type defense_coverage_type ftn_read_thrown"),
        ),
        ("qb_dropback IS DISTINCT FROM 1", split_names("number_of_pass_rushers time_to_throw route ngs_air_yards")),
        (
            "play_type IN ('kickoff', 'punt', 'extra_point', 'field_goal')",
            split_names(
                "offense_rb_count offense_te_count offense_wr_count defense_dl_count defense_lb_count defense_db_count"
            ),
        ),
    )
    checks: list[DataCheck] = [
        _unique_key_check(effective_keys),
        _foreign_key_check(
            "core_foreign_keys_hold",
            f"game_id FKs in game; {STRICT_MIN_SEASON}+ player_game.gsis_id in player",
            fk_refs,
        ),
        _enum_domain_check(
            "core_only_32_current_teams",
            "Team columns use only the 32 NFL codes",
            _TEAM_DOMAIN_COLS,
            NFL_FRANCHISE_CODES,
        ),
        _nonfinite_float_check(
            connection,
            "core_no_nonfinite_floats_in_player_game",
            "No NaN/Inf in player_game",
            "player_game",
            ("game_id", "gsis_id"),
        ),
        _nonfinite_float_check(
            connection, "core_no_nonfinite_floats_in_play", "No NaN/Inf in play", "play", ("game_id", "play_id")
        ),
        _gated_nullness_check(
            "core_play_pass_through_gating_valid",
            "Play pass/dropback/scrimmage gated columns null outside type",
            "play",
            ("game_id", "play_id", "play_type", "qb_dropback"),
            gate_rules,
        ),
        *_range_checks(),
    ]

    def add(name: str, desc: str, query: str, sev: CheckSeverity = "error") -> None:
        checks.append(_check(name, desc, query, sev))

    q = "SELECT season, week, gsis_id, list(game_id ORDER BY game_id) AS game_ids FROM silver_nfl.player_game GROUP BY season, week, gsis_id HAVING count(*) > 1"
    add("core_one_game_per_player_week", "<=1 game per player per week (DATA_VERIFICATION.md 2.8)", q)

    q = f"SELECT season, week, team, list(game_id ORDER BY game_id) AS game_ids FROM ({_played_teams_sql('season, week')}) GROUP BY season, week, team HAVING count(*) > 1"
    add("core_one_game_per_team_week", "No team plays two games in the same week", q)

    q = f"SELECT count(*) AS passer_rows, count(*) FILTER (WHERE roster_position IS DISTINCT FROM 'QB') AS not_quarterback_on_roster FROM silver_nfl.player_game WHERE season >= {STRICT_MIN_SEASON} AND attempts >= 10 HAVING count(*) FILTER (WHERE roster_position IS DISTINCT FROM 'QB') > 0.01 * count(*)"
    add(
        "core_passers_are_quarterbacks_on_the_roster",
        f">=99% of {STRICT_MIN_SEASON}+ >=10-att passers have QB roster_position",
        q,
    )

    q = (
        "WITH wr AS (SELECT season, week, team, gsis_id, roster_position FROM silver_nfl.player_week_availability WHERE roster_status IS NOT NULL) SELECT label, rows_compared, rows_differing FROM ("
        "SELECT 'full_name against player' AS label, count(*) AS rows_compared, count(*) FILTER (WHERE pg.full_name IS DISTINCT FROM p.full_name) AS rows_differing FROM silver_nfl.player_game pg JOIN silver_nfl.player p USING (gsis_id) UNION ALL "
        "SELECT 'career_position against player', count(*), count(*) FILTER (WHERE pg.career_position IS DISTINCT FROM p.career_position) FROM silver_nfl.player_game pg JOIN silver_nfl.player p USING (gsis_id) UNION ALL "
        "SELECT 'roster_position against player_week_availability', count(*), count(*) FILTER (WHERE pg.roster_position IS DISTINCT FROM a.roster_position) FROM silver_nfl.player_game pg JOIN wr a USING (season, week, team, gsis_id)) WHERE rows_differing > 0.01 * rows_compared"
    )
    add(
        "core_player_labels_agree_across_tables",
        "Player names/positions agree >=99% across tables (DATA_VERIFICATION.md 2.9)",
        q,
    )

    q = (
        f"WITH first_rp AS (SELECT gsis_id, roster_position FROM silver_nfl.player_week_availability WHERE season = {STRICT_MIN_SEASON} AND roster_status IS NOT NULL QUALIFY row_number() OVER (PARTITION BY gsis_id ORDER BY week, team, roster_position) = 1), "
        f"rows_sc AS (SELECT pg.season, pg.snap_count_position, pg.career_position, CASE WHEN pg.season >= {STRICT_MIN_SEASON} THEN pg.roster_position ELSE first_rp.roster_position END AS roster_position FROM silver_nfl.player_game pg LEFT JOIN first_rp ON first_rp.gsis_id = pg.gsis_id WHERE pg.offense_snaps IS NOT NULL AND (pg.season >= {STRICT_MIN_SEASON} OR first_rp.gsis_id IS NOT NULL)), "
        f"sp AS (SELECT season, CASE WHEN roster_position IN ('QB', 'RB', 'WR', 'TE') THEN roster_position END AS on_roster, {skill_position_sql('snap_count_position')} AS in_snap_counts, {skill_position_sql('career_position')} AS today FROM rows_sc) "
        f"SELECT 'snap counts against the roster' AS comparison, season, count(*) AS rows_compared, count(*) FILTER (WHERE in_snap_counts = on_roster) AS rows_naming_the_roster_position, NULL AS rows_naming_the_position_today FROM sp WHERE on_roster IS NOT NULL GROUP BY season HAVING count(*) >= 100 AND count(*) FILTER (WHERE in_snap_counts = on_roster) < 0.95 * count(*) "
        f"UNION ALL SELECT 'snap counts where the position today is not the roster''s', season, count(*), count(*) FILTER (WHERE in_snap_counts IS NOT DISTINCT FROM on_roster), count(*) FILTER (WHERE in_snap_counts IS NOT DISTINCT FROM today) FROM sp WHERE today IS DISTINCT FROM on_roster GROUP BY season HAVING count(*) >= 10 AND count(*) FILTER (WHERE in_snap_counts IS NOT DISTINCT FROM on_roster) <= count(*) FILTER (WHERE in_snap_counts IS NOT DISTINCT FROM today)"
    )
    add(
        "core_snap_count_position_agrees_with_the_roster",
        f"snap_count_position matches roster >=95% ({STRICT_MIN_SEASON}+)",
        q,
    )

    q = f"WITH pne AS (SELECT season, posteam AS team, 'offense' AS side, count(*) AS plays FROM silver_nfl.play WHERE play_type IN ('pass', 'run') AND n_offense != 11 GROUP BY ALL UNION ALL SELECT season, defteam, 'defense', count(*) FROM silver_nfl.play WHERE play_type IN ('pass', 'run') AND n_defense != 11 GROUP BY ALL) SELECT season, team, side, plays FROM pne WHERE plays > 20 AND season NOT IN ({_SEASONS_WITH_PARTICIPATION_COUNTS_OFF})"
    add(
        "core_participation_lists_eleven_per_side",
        f"!=11 players outside {_SEASONS_WITH_PARTICIPATION_COUNTS_OFF} (DATA_VERIFICATION.md 2.11)",
        q,
        "warn",
    )

    q = f"SELECT game_id, season FROM silver_nfl.game WHERE box_scores_add_up = false AND game_id NOT IN ({_GAMES_WHOSE_BOX_SCORES_DO_NOT_ADD_UP_SQL_LIST})"
    add(
        "core_box_scores_add_up_except_known_games",
        f"Box scores sum except {len(_GAMES_WHOSE_BOX_SCORES_DO_NOT_ADD_UP)} pre-{season_after_bad_box} games (DATA_VERIFICATION.md 2.13)",
        q,
    )

    q = f"SELECT game_id, season FROM silver_nfl.game WHERE box_scores_add_up = true AND game_id IN ({_GAMES_WHOSE_BOX_SCORES_DO_NOT_ADD_UP_SQL_LIST})"
    add(
        "core_box_scores_of_known_games_still_do_not_add_up", "Known excepted games still fail box-score sum", q, "warn"
    )

    q = f"WITH tg AS (SELECT game_id, team, opponent, is_designated_home FROM silver_nfl.team_game WHERE season >= {STRICT_MIN_SEASON}) SELECT game_id, count(*) AS rows_in_game, count(*) FILTER (WHERE is_designated_home) AS home_rows, count(*) FILTER (WHERE NOT is_designated_home) AS away_rows FROM tg GROUP BY game_id HAVING count(*) != 2 OR count(*) FILTER (WHERE is_designated_home) != 1 OR count(*) FILTER (WHERE NOT is_designated_home) != 1 UNION ALL SELECT a.game_id, 2, 1, 1 FROM tg a LEFT JOIN tg b ON a.game_id = b.game_id AND a.opponent = b.team AND b.opponent = a.team WHERE b.team IS NULL"
    add("core_team_game_symmetry", f"Reciprocal home/away team_game rows per game ({STRICT_MIN_SEASON}+)", q)

    q = " UNION ALL ".join(
        f"SELECT '{c}' AS id_col, {c} AS id_val, count(*) AS cnt FROM silver_nfl.player WHERE {c} IS NOT NULL AND {c} != '' GROUP BY {c} HAVING count(*) > 1"
        for c in ("pfr_id", "espn_id")
    )
    add("core_players_bridge_ids_unique", "player.pfr_id and player.espn_id unique when non-null", q)

    q = "WITH tss AS (SELECT DISTINCT season, team, gsis_id, full_name FROM silver_nfl.player_game WHERE has_stat_line) SELECT pg.season, pg.team, pg.gsis_id, pg.full_name, list(pg.game_id ORDER BY pg.game_id) AS game_ids FROM silver_nfl.player_game pg WHERE NOT pg.has_stat_line AND pg.roster_position IS NULL AND NOT EXISTS (SELECT 1 FROM tss own WHERE own.season = pg.season AND own.team = pg.team AND own.gsis_id = pg.gsis_id) AND EXISTS (SELECT 1 FROM tss other WHERE other.season = pg.season AND other.team = pg.team AND other.full_name = pg.full_name AND other.gsis_id <> pg.gsis_id) GROUP BY ALL"
    add("core_snap_rows_not_given_to_a_namesake", "Snap-only rows do not misattribute to same-team namesake", q)

    q = "SELECT dcw.season, dcw.team, dcw.gsis_id, count(*) AS chart_rows FROM silver_nfl.depth_chart_week dcw WHERE NOT EXISTS (SELECT 1 FROM silver_nfl.player_week_availability s WHERE s.season = dcw.season AND s.team = dcw.team AND s.gsis_id = dcw.gsis_id) GROUP BY ALL"
    add("core_depth_chart_week_players_on_the_team", "depth_chart_week players listed in player_week_availability", q)

    q = f"WITH played AS ({_played_teams_sql('season')}) SELECT played.game_id, played.team FROM played WHERE played.season IN (SELECT DISTINCT season FROM silver_nfl.depth_chart_week) AND NOT EXISTS (SELECT 1 FROM silver_nfl.depth_chart_week dcw WHERE dcw.game_id = played.game_id AND dcw.team = played.team)"
    add("core_depth_chart_week_covers_every_game", "Every played game in depth_chart_week seasons has chart rows", q)

    q = f"WITH starts AS ({_played_teams_sql('season, week, SIDE_qb_id AS qb_id')}), sc AS (SELECT * FROM (SELECT game_id, team, qb_id, lag(qb_id) OVER (PARTITION BY season, team ORDER BY week) AS previous_qb_id FROM starts) WHERE qb_id != previous_qb_id) SELECT count(*) AS starter_changes, count(*) FILTER (WHERE dcw.gsis_id = sc.qb_id) AS chart_lists_new_starter, count(*) FILTER (WHERE dcw.gsis_id = sc.previous_qb_id) AS chart_lists_previous_starter FROM sc JOIN silver_nfl.depth_chart_week dcw ON dcw.game_id = sc.game_id AND dcw.team = sc.team AND dcw.formation = 'Offense' AND dcw.depth_position = 'QB' AND dcw.depth_rank = 1 HAVING count(*) > 0 AND count(*) FILTER (WHERE dcw.gsis_id = sc.qb_id) >= count(*) FILTER (WHERE dcw.gsis_id = sc.previous_qb_id)"
    add(
        "core_depth_chart_week_made_before_its_game",
        "Weekly depth chart lags QB starter changes (DATA_VERIFICATION.md 2.15)",
        q,
    )

    q = "SELECT game_id, play_id, order_sequence, total_home_score, total_away_score FROM (SELECT game_id, play_id, order_sequence, total_home_score, total_away_score, lag(total_home_score) OVER w AS prev_h, lag(total_away_score) OVER w AS prev_a FROM silver_nfl.play WHERE season >= 2001 WINDOW w AS (PARTITION BY game_id ORDER BY order_sequence, play_id)) WHERE order_sequence IS NULL OR total_home_score < prev_h OR total_away_score < prev_a"
    add(
        "core_scores_never_go_down_in_play_order",
        "2001+ scores non-decreasing in order_sequence (DATA_VERIFICATION.md 2.16)",
        q,
        "warn",
    )

    q = "SELECT game_id, season, gameday, gametime, kickoff_utc FROM silver_nfl.game WHERE season >= 2000 AND (kickoff_utc IS NULL OR extract('hour' FROM kickoff_utc AT TIME ZONE 'UTC') BETWEEN 4 AND 12)"
    add("core_kickoff_utc_valid", "2000+ kickoff_utc non-null and outside 04:00-12:59 UTC", q)

    q = f"WITH rt AS (SELECT season, report_status IS NOT NULL OR practice_status IS NOT NULL AS on_ir, injury_report_modified_utc AT TIME ZONE 'America/New_York' AS eastern FROM silver_nfl.player_week_availability) SELECT season, count(*) FILTER (WHERE on_ir) AS injury_report_rows, count(eastern) FILTER (WHERE on_ir) AS injury_report_rows_with_time, round(median(hour(eastern) + minute(eastern) / 60.0), 2) AS median_eastern_hour FROM rt GROUP BY season HAVING (count(eastern) > 0 AND median(hour(eastern) + minute(eastern) / 60.0) NOT BETWEEN 13 AND 18) OR (season BETWEEN {STRICT_MIN_SEASON} AND 2024 AND (count(eastern) = 0 OR count(eastern) FILTER (WHERE on_ir) < 0.99 * count(*) FILTER (WHERE on_ir)))"
    add(
        "core_injury_report_times_in_the_afternoon",
        f"{STRICT_MIN_SEASON}-2024 injury timestamps in 13-18 ET (DATA_VERIFICATION.md 2.7)",
        q,
    )

    if "gameday_status" in view_column_types(connection, "silver_nfl.player_week_availability"):
        add(
            "core_player_week_availability_gameday_status_valid",
            "gameday_status in {'ACTIVE', 'INACTIVE'} with non-null gameday_status_published_utc",
            "SELECT season, week, team, gsis_id, gameday_status, gameday_status_published_utc "
            "FROM silver_nfl.player_week_availability "
            "WHERE (gameday_status IS NOT NULL AND gameday_status NOT IN ('ACTIVE', 'INACTIVE')) "
            "OR (gameday_status IS NOT NULL AND gameday_status_published_utc IS NULL)",
        )

    q = "SELECT game_id, team, sum(coalesce(passing_tds, 0)) AS pass_tds, sum(coalesce(receiving_tds, 0)) AS rec_tds FROM silver_nfl.player_game GROUP BY game_id, team HAVING sum(coalesce(passing_tds, 0)) != sum(coalesce(receiving_tds, 0))"
    add("core_pass_td_equals_rec_td", "Within team-game, sum(passing_tds) == sum(receiving_tds)", q)

    q = f"WITH p AS (SELECT game_id, team, {', '.join(f'sum(coalesce({c}, 0)) AS {c}' for c in _TEAM_SUM_COLS)} FROM silver_nfl.player_game WHERE season >= {STRICT_MIN_SEASON} GROUP BY game_id, team) SELECT t.game_id, t.team, p.passing_yards - t.passing_yards AS pass_yd_diff, p.rushing_yards - t.rushing_yards AS rush_yd_diff, p.receiving_yards - t.receiving_yards AS rec_yd_diff FROM silver_nfl.team_game t LEFT JOIN p USING (game_id, team) WHERE t.season >= {STRICT_MIN_SEASON} AND ({' OR '.join(f'coalesce(p.{c}, 0) != coalesce(t.{c}, 0)' for c in _TEAM_SUM_COLS)})"
    add("core_player_sums_equal_team", f"sum(player_game) == team_game across 12 stats ({STRICT_MIN_SEASON}+)", q)

    q = f"WITH calc AS (SELECT game_id, team, points_scored, 6 * (coalesce(passing_tds, 0) + coalesce(rushing_tds, 0) + coalesce(def_tds, 0) + coalesce(special_teams_tds, 0) + coalesce(fumble_recovery_tds, 0)) + 3 * coalesce(fg_made, 0) + coalesce(pat_made, 0) + 2 * (coalesce(rushing_2pt_conversions, 0) + coalesce(receiving_2pt_conversions, 0) + coalesce(def_2pt_made, 0) + coalesce(def_safeties, 0)) AS derived_points FROM silver_nfl.team_game WHERE season >= {STRICT_MIN_SEASON}) SELECT game_id, team, points_scored, derived_points FROM calc WHERE points_scored IS NULL OR derived_points != points_scored"
    add("core_team_points_equal_schedule", f"team_game scoring plays sum to points_scored ({STRICT_MIN_SEASON}+)", q)

    q = f"WITH p AS (SELECT game_id, posteam AS team, sum(coalesce(passing_yards, 0)) AS pass_yds, sum(coalesce(rushing_yards, 0) + coalesce(lateral_rushing_yards, 0)) AS rush_yds, sum(coalesce(pass_touchdown, 0)) AS pass_tds, sum(coalesce(rush_touchdown, 0)) AS rush_tds FROM silver_nfl.play WHERE season >= {STRICT_MIN_SEASON} AND posteam IS NOT NULL GROUP BY game_id, posteam) SELECT t.game_id, t.team, t.passing_yards - coalesce(p.pass_yds, 0) AS pass_yd_diff, t.rushing_yards - coalesce(p.rush_yds, 0) AS rush_yd_diff, t.passing_tds - coalesce(p.pass_tds, 0) AS pass_td_diff, t.rushing_tds - coalesce(p.rush_tds, 0) AS rush_td_diff FROM silver_nfl.team_game t LEFT JOIN p USING (game_id, team) WHERE t.season >= {STRICT_MIN_SEASON} AND (t.passing_yards IS DISTINCT FROM coalesce(p.pass_yds, 0) OR t.rushing_yards IS DISTINCT FROM coalesce(p.rush_yds, 0) OR t.passing_tds IS DISTINCT FROM coalesce(p.pass_tds, 0) OR t.rushing_tds IS DISTINCT FROM coalesce(p.rush_tds, 0))"
    add("core_pbp_equals_team_boxscore", f"Play pass/rush yards & TDs match team_game ({STRICT_MIN_SEASON}+)", q)

    q = f"WITH p AS (SELECT game_id, defteam AS team, CAST(sum(coalesce(sack, 0)) AS INTEGER) AS play_sacks FROM silver_nfl.play WHERE season >= {STRICT_MIN_SEASON} AND defteam IS NOT NULL GROUP BY game_id, defteam) SELECT t.game_id, t.team, t.team_def_sacks, coalesce(p.play_sacks, 0) AS play_sacks FROM silver_nfl.team_game t LEFT JOIN p USING (game_id, team) WHERE t.season >= {STRICT_MIN_SEASON} AND t.team_def_sacks IS DISTINCT FROM coalesce(p.play_sacks, 0)"
    add("core_team_def_sacks_matches_play", f"team_def_sacks == sum(play.sack) ({STRICT_MIN_SEASON}+)", q)

    q = "SELECT game_id, team, count(*) AS full_time_players, min(offense_snaps) AS fewest_snaps, max(offense_snaps) AS most_snaps FROM silver_nfl.player_game WHERE offense_pct = 1 GROUP BY game_id, team HAVING min(offense_snaps) != max(offense_snaps)"
    add(
        "core_full_time_offense_one_snap_count", "offense_pct=1 snaps agree per team-game (DATA_VERIFICATION.md 2.6)", q
    )

    q = f"WITH starters AS ({_played_teams_sql('SIDE_qb_id AS qb_id', f'season >= {STRICT_MIN_SEASON}')}) SELECT s.game_id, s.team, s.qb_id, pg.offense_snaps FROM starters s LEFT JOIN silver_nfl.player_game pg ON pg.game_id = s.game_id AND pg.team = s.team AND pg.gsis_id = s.qb_id WHERE s.qb_id IS NULL OR coalesce(pg.offense_snaps, 0) = 0"
    add("core_starting_qb_played", f"Starting QBs took >=1 offensive snap ({STRICT_MIN_SEASON}+)", q)

    q = "WITH hg AS (SELECT game_id, season, stadium_id, surface FROM silver_nfl.game WHERE location = 'Home' AND home_score IS NOT NULL AND season = (SELECT max(season) FROM silver_nfl.game WHERE home_score IS NOT NULL)) SELECT game_id, season, stadium_id, surface FROM hg WHERE surface IS NULL UNION ALL SELECT NULL, season, stadium_id, string_agg(DISTINCT surface, ', ' ORDER BY surface) FROM hg WHERE surface IS NOT NULL GROUP BY season, stadium_id HAVING count(DISTINCT surface) > 1"
    add(
        "core_home_surface_this_season",
        "Latest-season Home surfaces present & consistent (DATA_VERIFICATION.md 2.13)",
        q,
        "warn",
    )

    q = f"SELECT season, count(*) AS n_rows, {_pct_selects(_PG_PASS_THROUGH_COLS)} FROM silver_nfl.player_game WHERE season >= 2009 GROUP BY season HAVING count(*) >= 1000 AND ({_coverage_having((('target_share', 0.99), ('air_yards_share', 0.99), ('wopr', 0.99)))} OR (season >= {STRICT_MIN_SEASON} AND ({_coverage_having((('roster_position', 0.99), ('offense_snaps', 0.99), ('defense_snaps', 0.99), ('st_snaps', 0.99)))}))) UNION ALL SELECT season, count(*) AS n_rows, {_pct_selects(_PG_PASS_THROUGH_COLS)} FROM silver_nfl.player_game WHERE (offense_snaps IS NULL) != (defense_snaps IS NULL) OR (offense_snaps IS NULL) != (st_snaps IS NULL) GROUP BY season"
    add("core_player_game_pass_through_coverage", "player_game pass-through fill floors & snap nullness", q)

    q = f"WITH lw AS (SELECT season, week FROM silver_nfl.player_game ORDER BY season DESC, week DESC LIMIT 1) SELECT pg.season, CASE WHEN pg.game_type = 'REG' THEN 'week ' || pg.week ELSE 'postseason' END AS period, count(*) AS n_rows, {_pct_selects(_PG_FEED_COLS, alias='pg')} FROM silver_nfl.player_game pg CROSS JOIN lw WHERE pg.season >= {STRICT_MIN_SEASON} AND NOT (pg.season = lw.season AND pg.week > lw.week - 2) GROUP BY pg.season, period HAVING count(*) >= 500 AND ({_coverage_having((('ngs_pass_cpoe', 0.01), ('ngs_rush_efficiency', 0.01), ('ngs_rec_avg_separation', 0.01)), alias='pg')}{ep_cov_sql} OR (pg.season >= 2018 AND ({_coverage_having((('ngs_rush_ryoe', 0.01), ('pfr_pass_times_pressured', 0.01), ('pfr_rush_yards_before_contact', 0.05), ('pfr_rec_drops', 0.10), ('pfr_def_pressures', 0.20)), alias='pg')})))"
    add("core_player_game_feed_coverage_by_week", f"Weekly NGS/EP/RYOE/PFR coverage floors ({STRICT_MIN_SEASON}+)", q)

    q = f"SELECT game_id, gsis_id, full_name, career_position, offense_snaps FROM silver_nfl.player_game WHERE season >= {STRICT_MIN_SEASON} AND NOT has_stat_line AND roster_position IS NULL AND coalesce(offense_snaps, 0) >= 20 AND career_position IN ('CB', 'DB', 'S', 'FS', 'SS', 'SAF', 'LB', 'ILB', 'MLB', 'OLB', 'DE', 'DT', 'NT', 'DL')"
    add(
        "core_snap_only_position_compatible",
        f"Snap-only >=20-snap offense rows not defensive pos ({STRICT_MIN_SEASON}+)",
        q,
    )

    q = "WITH fav AS (SELECT count(*) AS team_games_with_both_lines, count(*) FILTER (WHERE (team_vig_free_win_probability > 0.5) = (favored_by > 0)) AS same_favourite FROM silver_nfl.team_game WHERE team_vig_free_win_probability IS NOT NULL AND team_vig_free_win_probability != 0.5 AND favored_by IS NOT NULL AND favored_by != 0), tot AS (SELECT count(*) AS played_team_games_with_a_total, corr(points_scored, team_implied_total) AS points_with_own_total, corr(points_scored, opponent_implied_total) AS points_with_opponents_total FROM silver_nfl.team_game WHERE team_implied_total IS NOT NULL AND points_scored IS NOT NULL) SELECT team_games_with_both_lines, same_favourite, played_team_games_with_a_total, round(points_with_own_total, 3) AS points_with_own_total, round(points_with_opponents_total, 3) AS points_with_opponents_total FROM fav, tot WHERE (team_games_with_both_lines >= 100 AND same_favourite < 0.97 * team_games_with_both_lines) OR (played_team_games_with_a_total >= 100 AND coalesce(points_with_own_total <= points_with_opponents_total, true))"
    add(
        "core_betting_columns_point_the_right_way",
        "Moneyline agrees with spread >=97%; points track own implied total",
        q,
    )

    q = f"WITH kick AS (SELECT game_id, td_team, td_player_id, fumble_recovery_1_player_id, fumbled_1_team, CASE play_type WHEN 'kickoff' THEN defteam ELSE posteam END AS kicking_team FROM silver_nfl.play WHERE season >= {STRICT_MIN_SEASON} AND touchdown = 1 AND fumble = 1 AND play_type IN ('kickoff', 'punt', 'field_goal', 'extra_point')), kfr AS (SELECT game_id, td_team AS team, td_player_id AS gsis_id, count(*) AS kick_fumble_recovery_tds FROM kick WHERE td_team = kicking_team OR (td_player_id = fumble_recovery_1_player_id AND fumbled_1_team = kicking_team) GROUP BY game_id, td_team, td_player_id) SELECT p.game_id, p.team, p.gsis_id, p.fumble_recovery_tds, p.offensive_fumble_recovery_tds, p.defensive_fumble_recovery_tds, coalesce(k.kick_fumble_recovery_tds, 0) AS kick_fumble_recovery_tds FROM silver_nfl.player_game p LEFT JOIN kfr k USING (game_id, team, gsis_id) WHERE p.season >= {STRICT_MIN_SEASON} AND coalesce(p.fumble_recovery_tds, 0) IS DISTINCT FROM p.offensive_fumble_recovery_tds + p.defensive_fumble_recovery_tds + coalesce(k.kick_fumble_recovery_tds, 0) UNION ALL SELECT t.game_id, t.team, NULL, t.fumble_recovery_tds, t.offensive_fumble_recovery_tds, t.defensive_fumble_recovery_tds, coalesce(k.kick_fumble_recovery_tds, 0) FROM silver_nfl.team_game t LEFT JOIN (SELECT game_id, team, sum(kick_fumble_recovery_tds) AS kick_fumble_recovery_tds FROM kfr GROUP BY game_id, team) k USING (game_id, team) WHERE t.season >= {STRICT_MIN_SEASON} AND coalesce(t.fumble_recovery_tds, 0) IS DISTINCT FROM t.offensive_fumble_recovery_tds + t.defensive_fumble_recovery_tds + coalesce(k.kick_fumble_recovery_tds, 0)"
    add(
        "core_fumble_recovery_tds_add_up_to_upstream",
        f"Off+def+kick fumble-recovery TDs match total ({STRICT_MIN_SEASON}+)",
        q,
    )

    q = f"SELECT t.game_id, t.team, t.points_allowed, t.points_allowed_excluding_offense, t.opponent_defensive_td_points, o.def_tds, o.defensive_fumble_recovery_tds, t.opponent_safety_points, o.def_safeties FROM silver_nfl.team_game t LEFT JOIN silver_nfl.team_game o ON o.game_id = t.game_id AND o.team = t.opponent WHERE t.season >= {STRICT_MIN_SEASON} AND (t.opponent_defensive_td_points IS DISTINCT FROM 6 * (o.def_tds + o.defensive_fumble_recovery_tds) OR t.opponent_safety_points IS DISTINCT FROM 2 * o.def_safeties OR t.points_allowed_excluding_offense IS NULL OR t.points_allowed_excluding_offense NOT BETWEEN 0 AND t.points_allowed)"
    add(
        "core_points_allowed_excluding_offense_agrees_with_opponent_stats",
        f"points_allowed_excluding_offense valid ({STRICT_MIN_SEASON}+; DATA_VERIFICATION.md 4.2)",
        q,
    )

    q = f"WITH played AS ({_played_teams_sql(where=f'season >= {STRICT_MIN_SEASON}')}) SELECT played.game_id, played.team FROM played WHERE NOT EXISTS (SELECT 1 FROM silver_nfl.game_depth_chart gdc WHERE gdc.game_id = played.game_id AND gdc.team = played.team)"
    add(
        "core_game_depth_chart_covers_played_games",
        f"Every played team-game has game_depth_chart rows ({STRICT_MIN_SEASON}+)",
        q,
    )

    q = f"WITH fq AS (SELECT game_id, team, source_kind, arg_min(gsis_id, (depth_rank, pos_slot, gsis_id)) AS chart_qb_id FROM silver_nfl.game_depth_chart WHERE depth_position = 'QB' GROUP BY game_id, team, source_kind), st AS ({_played_teams_sql('SIDE_qb_id AS qb_id')}) SELECT c.source_kind, count(*) AS played_team_games, count(*) FILTER (WHERE c.chart_qb_id = s.qb_id) AS chart_names_the_starter FROM st s JOIN fq c USING (game_id, team) GROUP BY c.source_kind HAVING count(*) >= 100 AND count(*) FILTER (WHERE c.chart_qb_id = s.qb_id) < 0.75 * count(*)"
    add(
        "core_game_depth_chart_names_the_starting_quarterback",
        "game_depth_chart QB1 matches starter >=75% (DATA_VERIFICATION.md 2.15)",
        q,
    )

    q = f"WITH g AS (SELECT * FROM silver_nfl.game), tg AS (SELECT * FROM silver_nfl.team_game), pg AS (SELECT * FROM silver_nfl.player_game), dc AS (SELECT * FROM silver_nfl.depth_chart_snapshot) {anchor_query}"
    add("core_anchor_games_exact", "Pinned real NFL anchor games match ground truth", q)

    q = f"SELECT game_id, play_id, tackle_with_assist, tackle_with_assist_1_player_id FROM silver_nfl.play WHERE season >= {STRICT_MIN_SEASON} AND coalesce(tackle_with_assist = 1, false) IS DISTINCT FROM (tackle_with_assist_1_player_id IS NOT NULL)"
    add(
        "core_play_tackle_with_assist_consistent",
        f"tackle_with_assist=1 iff player_id non-null ({STRICT_MIN_SEASON}+)",
        q,
    )

    bsum = " + ".join(f"coalesce(fg_made_{b}, 0)" for b in split_names("0_19 20_29 30_39 40_49 50_59 60_"))
    q = f"SELECT game_id, gsis_id, fg_made, ({bsum}) AS bucket_sum FROM silver_nfl.player_game WHERE season >= {STRICT_MIN_SEASON} AND coalesce(fg_made, 0) IS DISTINCT FROM ({bsum})"
    add("core_fg_made_equals_its_distance_buckets", f"fg_made == sum of 6 distance buckets ({STRICT_MIN_SEASON}+)", q)

    q = f"SELECT pg.game_id, pg.gsis_id, pg.fantasy_points_ppr, {dk_offense_pg_sql} AS dk_offense_points, {ppr_expected_dk_sql} AS expected_from_ppr FROM silver_nfl.player_game pg WHERE pg.season >= {STRICT_MIN_SEASON} AND (pg.fantasy_points_ppr IS NULL OR abs(({dk_offense_pg_sql}) - ({ppr_expected_dk_sql})) > 1e-6)"
    add("dk_offense_reconciles_ppr", f"DK offense pts match PPR + draftkings.yml deltas ({STRICT_MIN_SEASON}+)", q)

    q = f"WITH g AS (SELECT game_id FROM silver_nfl.game), offense_anchors(anchor, game_id, entity_id, expected_ppr, expected_dk) AS (VALUES {offense_anchor_values}), dst_anchors(anchor, game_id, entity_id, expected_dk) AS (VALUES {dst_anchor_values}), offense_eval AS (SELECT a.anchor, g.game_id, a.entity_id, pg.gsis_id AS matched_id, pg.fantasy_points_ppr AS actual_ppr, {dk_offense_pg_sql} AS actual_dk, a.expected_ppr, a.expected_dk FROM offense_anchors a JOIN g ON g.game_id = a.game_id LEFT JOIN silver_nfl.player_game pg ON pg.game_id = g.game_id AND pg.gsis_id = a.entity_id), dst_eval AS (SELECT a.anchor, g.game_id, a.entity_id, tg.team AS matched_id, {dk_dst_tg_sql} AS actual_dk, a.expected_dk FROM dst_anchors a JOIN g ON g.game_id = a.game_id LEFT JOIN silver_nfl.team_game tg ON tg.game_id = g.game_id AND tg.team = a.entity_id) SELECT anchor, game_id, entity_id, actual_ppr, actual_dk, expected_dk FROM offense_eval WHERE matched_id IS NULL OR actual_ppr IS NULL OR abs(CAST(actual_ppr AS DOUBLE) - expected_ppr) > 1e-6 OR abs(actual_dk - expected_dk) > 1e-6 UNION ALL SELECT anchor, game_id, entity_id, CAST(NULL AS DOUBLE), actual_dk, expected_dk FROM dst_eval WHERE matched_id IS NULL OR actual_dk IS NULL OR abs(actual_dk - expected_dk) > 1e-6"
    add("dk_anchor_scores_exact", "Pinned DraftKings offense and DST anchor scores match", q)

    if include_clean_cross_checks:
        assert clean_dir is not None and set_aside_dir is not None
        fanout_unions = " UNION ALL ".join(
            f"SELECT '{name}' AS table_name, (SELECT count(*) FROM silver_nfl.{name.removesuffix('_stat_lines')}{extra}) AS core_rows, (SELECT count(*) FROM read_parquet('{clean_p}')) AS source_rows"
            for name, clean_p, extra in (
                ("game", c_sched, ""),
                ("player", c_players, ""),
                ("player_game_stat_lines", c_pstats, " WHERE has_stat_line"),
                ("play", c_pbp, ""),
                ("depth_chart_snapshot", c_depth, ""),
            )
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

        for w_name, w_desc, w_col, w_rx, w_filt, w_cov, w_tol, w_lbl in (
            (
                "core_weather_text_agrees_with_schedule",
                "Temp matches weather text +-3 F >=95% (>=50% cov)",
                "temp",
                TEMPERATURE_IN_WEATHER_TEXT,
                "",
                0.5,
                3,
                "3_degrees",
            ),
            (
                "core_wind_text_agrees_with_schedule",
                "Wind matches weather text +-5 mph >=95% (>=75% cov)",
                "wind",
                WIND_IN_WEATHER_TEXT,
                " AND s.wind BETWEEN 0 AND 55",
                0.75,
                5,
                "5_mph",
            ),
        ):
            q = f"WITH bs AS (SELECT s.{w_col} AS sv, TRY_CAST(regexp_extract(w.weather, '{w_rx}', 1) AS INTEGER) AS tv FROM read_parquet('{c_sched}') s JOIN (SELECT game_id, min(weather) AS weather FROM read_parquet('{c_pbp}') GROUP BY game_id) w USING (game_id) WHERE s.{w_col} IS NOT NULL{w_filt}) SELECT count(*) AS games_with_schedule_{w_col}, count(tv) AS with_text_{w_col}, count(*) FILTER (WHERE abs(sv - tv) <= {w_tol}) AS within_{w_lbl} FROM bs HAVING count(*) >= 100 AND (count(tv) < {w_cov} * count(*) OR count(*) FILTER (WHERE abs(sv - tv) <= {w_tol}) < 0.95 * count(tv))"
            add(w_name, w_desc, q)

        q = f"WITH rc AS ({fanout_unions} UNION ALL SELECT 'player_game', (SELECT count(*) FROM silver_nfl.player_game), (SELECT count(*) FROM (SELECT game_id, player_id FROM read_parquet('{c_pstats}') UNION SELECT game_id, player_id FROM ({resolved_snaps_sql}) WHERE player_id IS NOT NULL)) UNION ALL SELECT 'depth_chart_week', (SELECT count(*) FROM silver_nfl.depth_chart_week), (SELECT count(*) FROM (SELECT DISTINCT season, week, game_type, club_code, gsis_id, formation, depth_team, {depth_chart_slot_sql('depth_position', 'position')} FROM read_parquet('{c_depth_week}'))) UNION ALL SELECT 'team_game_strict_era', (SELECT count(*) FROM silver_nfl.team_game WHERE season >= {STRICT_MIN_SEASON}), 2 * (SELECT count(*) FROM silver_nfl.game WHERE season >= {STRICT_MIN_SEASON} AND home_score IS NOT NULL)) SELECT table_name, core_rows, source_rows FROM rc WHERE core_rows != source_rows"
        add("core_zero_join_fanout", "Core tables hold exact source row counts (zero fan-out)", q)

        q = f"WITH mapped AS (SELECT game_id, pfr_id, player_id FROM ({resolved_snaps_sql})), stats AS (SELECT count(*) AS total_rows, count(*) FILTER (WHERE m.player_id IS NOT NULL) AS matched_rows FROM read_parquet('{c_snaps}') sn LEFT JOIN mapped m ON m.game_id = sn.game_id AND m.pfr_id = NULLIF(sn.pfr_player_id, '') WHERE sn.season >= {STRICT_MIN_SEASON} AND sn.position IN ('QB', 'RB', 'WR', 'TE') AND coalesce(sn.offense_snaps, 0) + coalesce(sn.defense_snaps, 0) + coalesce(sn.st_snaps, 0) > 0) SELECT total_rows, matched_rows, round(100.0 * matched_rows / NULLIF(total_rows, 0), 3) AS match_pct FROM stats WHERE total_rows > 0 AND 1.0 * matched_rows / total_rows < 0.995"
        add("core_snap_join_coverage", f">=99.5% of {STRICT_MIN_SEASON}+ skill snap_counts resolve to gsis_id", q)

        q = f"SELECT s.game_id, s.team, count(DISTINCT sn.team) AS snap_count_teams FROM read_parquet('{c_pstats}') s JOIN silver_nfl.player p ON p.gsis_id = s.player_id JOIN read_parquet('{c_snaps}') sn ON sn.game_id = s.game_id AND NULLIF(sn.pfr_player_id, '') = NULLIF(p.pfr_id, '') GROUP BY s.game_id, s.team HAVING count(DISTINCT sn.team) > 1"
        add("core_snap_teams_consistent_within_game", "Snap counts list each stat-line player on one team", q)

        q = f"SELECT game_id, team, round(sum(offense_snaps) / NULLIF(max(offense_snaps), 0), 3) AS snap_ratio FROM read_parquet('{c_snaps}') WHERE season >= {STRICT_MIN_SEASON} GROUP BY game_id, team HAVING max(offense_snaps) > 0 AND sum(offense_snaps) / max(offense_snaps) NOT BETWEEN 10.0 AND 12.0"
        add("core_snap_11_player_physics", f"sum/max offense_snaps in [10.0, 12.0] ({STRICT_MIN_SEASON}+)", q)

        q = f"SELECT game_id, team, round(sum(coalesce(offense_pct, 0)), 3) AS offense_pct_sum FROM read_parquet('{c_snaps}') WHERE season >= {STRICT_MIN_SEASON} GROUP BY game_id, team HAVING sum(coalesce(offense_pct, 0)) NOT BETWEEN 10.5 AND 11.5"
        add("core_snap_pct_11_player_warn", f"sum(offense_pct) outside [10.5, 11.5] ({STRICT_MIN_SEASON}+)", q, "warn")

        q = f"WITH tg AS (SELECT g.season, g.home_rest AS built_rest, s.home_rest AS listed_rest FROM silver_nfl.game g JOIN read_parquet('{c_sched}') s USING (game_id) UNION ALL SELECT g.season, g.away_rest, s.away_rest FROM silver_nfl.game g JOIN read_parquet('{c_sched}') s USING (game_id)) SELECT season, count(*) AS team_games, count(*) FILTER (WHERE built_rest IS DISTINCT FROM listed_rest) AS differ_from_schedule FROM tg GROUP BY season HAVING count(*) >= 100 AND count(*) FILTER (WHERE built_rest IS DISTINCT FROM listed_rest) > 0.05 * count(*)"
        add("core_rest_days_agree_with_schedule", "Built rest days match schedule >=95% (DATA_VERIFICATION.md 2.13)", q)

        if all((clean_dir / f"ngs_{k}" / f"ngs_{k}.parquet").exists() for k in ("passing", "rushing", "receiving")):
            ngs_union = " UNION ALL ".join(
                f"SELECT '{k}' AS kind, season, {NGS_WEEK_AS_SCHEDULE_WEEK} AS week, player_gsis_id AS gsis_id FROM read_parquet('{c_ngs[k]}') WHERE week > 0"
                for k in ("passing", "rushing", "receiving")
            )
            q = f"WITH ngs_all AS ({ngs_union}) SELECT n.kind, n.season, n.week, n.gsis_id FROM ngs_all n LEFT JOIN silver_nfl.player_game pg USING (season, week, gsis_id) WHERE pg.gsis_id IS NULL"
            add("core_ngs_weekly_join_complete", "All weekly NGS rows join into player_game", q)
        if has_ep:
            c_ep = sql_path(clean_dir / "expected_fantasy_points_week" / "*.parquet")
            q = f"SELECT ep.game_id, ep.player_id AS gsis_id, ep.posteam, pg.team FROM read_parquet('{c_ep}', union_by_name=true) ep LEFT JOIN silver_nfl.player_game pg ON pg.game_id = ep.game_id AND pg.gsis_id = ep.player_id WHERE pg.gsis_id IS NULL OR {normalize_franchise_code_sql('ep.posteam')} IS DISTINCT FROM pg.team"
            add("core_expected_points_rows_in_player_game", "EP rows match player_game (DATA_VERIFICATION.md 2.14)", q)

            q = f"SELECT pg.season, count(*) AS matched_rows, count(*) FILTER (WHERE ep.receptions IS DISTINCT FROM pg.receptions) AS receptions_differ FROM read_parquet('{c_ep}', union_by_name=true) ep JOIN silver_nfl.player_game pg ON pg.game_id = ep.game_id AND pg.gsis_id = ep.player_id GROUP BY pg.season HAVING count(*) FILTER (WHERE ep.receptions IS DISTINCT FROM pg.receptions) > 0.005 * count(*)"
            add("core_expected_points_agree_on_receptions", "EP matches player_game.receptions >=99.5%", q)
        sa_ps_dir = set_aside_dir / "stats_player_week"
        if any(sa_ps_dir.glob("*.parquet")):
            c_sa = sql_path(sa_ps_dir / "*.parquet")
            q = f"WITH ts AS (SELECT season, week, sum(coalesce(def_safeties, 0)) AS safeties FROM silver_nfl.team_game GROUP BY ALL), ps AS (SELECT season, week, sum(coalesce(def_safeties, 0)) AS safeties FROM silver_nfl.player_game GROUP BY ALL), ss AS (SELECT season, week, sum(coalesce(def_safeties, 0)) AS safeties FROM read_parquet('{c_sa}', union_by_name=true) GROUP BY ALL) SELECT t.season, t.week, t.safeties AS team_safeties, coalesce(p.safeties, 0) AS player_safeties, coalesce(s.safeties, 0) AS set_aside_safeties FROM ts t LEFT JOIN ps p USING (season, week) LEFT JOIN ss s USING (season, week) WHERE t.safeties != coalesce(p.safeties, 0) + coalesce(s.safeties, 0)"
            add(
                "core_safeties_add_up_each_week",
                "Weekly safeties match team_game (DATA_VERIFICATION.md 2.17)",
                q,
                "warn",
            )
        if any((clean_dir / "ftn_charting").glob("*.parquet")):
            ftn_cols = (
                ("ftn_is_play_action", "with_pa"),
                ("ftn_starting_hash", "with_hash"),
                ("ftn_qb_location", "with_qb_loc"),
            )
            ftn_sels = ", ".join(
                f"count(p.{c}) FILTER (WHERE p.play_type IN ({_FTN_CHARTED_PLAY_TYPES})) AS {a}" for c, a in ftn_cols
            )
            q = f"WITH cg AS (SELECT DISTINCT nflverse_game_id AS game_id FROM read_parquet('{c_ftn}', union_by_name=true)) SELECT p.season, p.game_id, count(*) FILTER (WHERE p.play_type IN ({_FTN_CHARTED_PLAY_TYPES})) AS eligible_plays, {ftn_sels}, count(*) FILTER (WHERE p.play_type = 'pass') AS pass_plays, count(p.ftn_read_thrown) FILTER (WHERE p.play_type = 'pass') AS with_read_thrown FROM silver_nfl.play p JOIN cg USING (game_id) WHERE p.season >= 2023 GROUP BY p.season, p.game_id HAVING {' OR '.join(f'{a} != eligible_plays' for _, a in ftn_cols)} OR with_read_thrown != pass_plays"
            add("core_play_ftn_coverage_since_2023", "2023+ charted games fill FTN fields", q)

    if has_ep:
        q = "SELECT season, count(*) AS rows_with_expected_points, count(*) FILTER (WHERE agrees IS NOT TRUE) AS rows_off_ppr FROM (SELECT season, abs(expected_total_fantasy_points + total_fantasy_points_over_expected - fantasy_points_ppr) <= 0.1 AS agrees FROM silver_nfl.player_game WHERE expected_total_fantasy_points IS NOT NULL) GROUP BY season HAVING count(*) FILTER (WHERE agrees IS NOT TRUE) > 0.05 * count(*)"
        add("core_expected_points_actual_agrees_with_ppr", "EP actual matches fantasy_points_ppr +-0.1 >=95%", q)
    if part_seasons:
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
        q = f"WITH ss AS (SELECT season, count(*) AS plays, count(offense_rb_count) AS with_off_rb_count, count(defense_db_count) AS with_def_db_count, avg((offense_rb_count = 1 AND offense_te_count = 1)::INTEGER) AS raw_11, avg(defense_db_count) AS raw_db FROM silver_nfl.play WHERE season IN ({part_seasons_sql}) AND play_type IN ('pass', 'run') GROUP BY season) SELECT season, plays, round(raw_11, 3) AS share_1_rb_1_te, round(raw_db, 2) AS average_defensive_backs FROM ss WHERE with_off_rb_count = 0 OR with_def_db_count = 0 OR (plays >= 1000 AND (raw_11 IS NULL OR raw_11 NOT BETWEEN 0.4 AND 0.8 OR raw_db IS NULL OR raw_db NOT BETWEEN 4.5 AND 5.2))"
        add(
            "core_personnel_counts_steady_across_seasons",
            "11-personnel in [0.4, 0.8] and DBs in [4.5, 5.2] (DATA_VERIFICATION.md 2.11)",
            q,
        )

        q = f"WITH fs AS (SELECT game_id, posteam AS team, any_value(season) AS season, any_value(week) AS week, arg_min(offense_players, (order_sequence, play_id)) AS players FROM silver_nfl.play WHERE season IN ({part_seasons_sql}) AND play_type IN ('pass', 'run', 'qb_kneel', 'qb_spike') AND offense_players IS NOT NULL AND two_point_conv_result IS NULL GROUP BY game_id, posteam), otf AS (SELECT game_id, team, season, week, unnest(string_split(players, ';')) AS gsis_id FROM fs), qof AS (SELECT f.game_id, f.team, min(r.gsis_id) AS qb_id, count(*) AS quarterbacks FROM otf f JOIN silver_nfl.player_week_availability r ON r.season = f.season AND r.week = f.week AND r.team = f.team AND r.gsis_id = f.gsis_id AND r.roster_position = 'QB' GROUP BY f.game_id, f.team), db AS (SELECT DISTINCT game_id, posteam AS team, coalesce(passer_player_id, rusher_player_id) AS qb_id FROM silver_nfl.play WHERE season IN ({part_seasons_sql}) AND qb_dropback = 1), st AS ({_played_teams_sql('SIDE_qb_id AS qb_id')}) SELECT q.game_id, q.team, q.qb_id AS quarterback_on_the_field, s.qb_id AS game_qb_id FROM qof q JOIN db d USING (game_id, team, qb_id) JOIN st s ON s.game_id = q.game_id AND s.team = q.team WHERE q.quarterbacks = 1 AND s.qb_id IS DISTINCT FROM q.qb_id ORDER BY q.game_id, q.team"
        add("core_starting_qb_took_the_first_snap", "Sole first-snap dropback QB matches game starter", q)

        q = f"SELECT season, count(*) AS scrimmage_plays, {', '.join(f'count({c}) AS {a}' for c, a in part_cols)} FROM silver_nfl.play WHERE season IN ({part_seasons_sql}) AND play_type IN ('pass', 'run') GROUP BY season HAVING count(*) >= 1000 AND ({_coverage_having([(c, 0.98) for c, _ in part_cols])})"
        add("core_play_participation_coverage", ">=98% scrimmage plays carry participation & counts", q)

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
    """Build publish-time or verify-time checks against staged or published `silver/nfl/` tables."""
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
