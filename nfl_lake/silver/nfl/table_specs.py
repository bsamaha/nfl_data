"""Declarative Silver NFL table contracts, `silver_nfl.*` DuckDB views, and view-based structural checks."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

import duckdb

from nfl_lake.platform.sql import NFL_FRANCHISE_CODES, STRICT_MIN_SEASON, sql_path

CheckSeverity = Literal["error", "warn"]

_TEAM_SQL_LIST = ", ".join(f"'{code}'" for code in NFL_FRANCHISE_CODES)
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


@dataclass(frozen=True)
class ForeignKeyRef:
    key_name: str
    child_table: str
    child_column: str
    parent_table: str
    parent_column: str
    extra_where: str = ""


@dataclass(frozen=True)
class GatedNullRule:
    gate_sql: str
    columns: tuple[str, ...]


@dataclass(frozen=True)
class TableCheckSpec:
    name: str
    severity: CheckSeverity
    description: str
    kind: Literal[
        "primary_keys",
        "unique_tuple",
        "unique_non_empty_columns",
        "foreign_keys",
        "composite_exists",
        "enum_domain",
        "predicate",
        "gated_nullness",
        "nonfinite_floats",
    ]
    table: str = ""
    select_columns: tuple[str, ...] = ()
    where_sql: str = ""
    group_by_columns: tuple[str, ...] = ()
    aggregate_select_sql: str = ""
    columns: tuple[str, ...] = ()
    foreign_keys: tuple[ForeignKeyRef, ...] = ()
    parent_table: str = ""
    join_columns: tuple[str, ...] = ()
    domain_columns: tuple[tuple[str, str], ...] = ()
    allowed_values: tuple[str, ...] = ()
    gated_rules: tuple[GatedNullRule, ...] = ()
    key_columns: tuple[str, ...] = ()


SILVER_NFL_DECLARATIVE_CHECK_SPECS: tuple[TableCheckSpec, ...] = (
    TableCheckSpec(
        name="core_keys_unique",
        severity="error",
        description="Primary keys are unique and non-null on every core table",
        kind="primary_keys",
    ),
    TableCheckSpec(
        name="core_one_game_per_player_week",
        severity="error",
        description="No player has player_game rows in two games of the same week",
        kind="unique_tuple",
        table="player_game",
        group_by_columns=("season", "week", "gsis_id"),
        aggregate_select_sql="list(game_id ORDER BY game_id) AS game_ids",
    ),
    TableCheckSpec(
        name="core_players_bridge_ids_unique",
        severity="error",
        description="player.pfr_id and player.espn_id are unique among non-null values (safe for 1:1 bridge joins)",
        kind="unique_non_empty_columns",
        table="player",
        columns=("pfr_id", "espn_id"),
    ),
    TableCheckSpec(
        name="core_foreign_keys_hold",
        severity="error",
        description=(
            f"Every game_id in team_game/player_game/play/game_depth_chart and every non-null "
            f"depth_chart_week.game_id exists in game, and every {STRICT_MIN_SEASON}+ player_game.gsis_id exists in player"
        ),
        kind="foreign_keys",
        foreign_keys=(
            ForeignKeyRef("team_game.game_id", "team_game", "game_id", "game", "game_id"),
            ForeignKeyRef("player_game.game_id", "player_game", "game_id", "game", "game_id"),
            ForeignKeyRef("play.game_id", "play", "game_id", "game", "game_id"),
            ForeignKeyRef(
                "depth_chart_week.game_id",
                "depth_chart_week",
                "game_id",
                "game",
                "game_id",
                extra_where="c.game_id IS NOT NULL AND",
            ),
            ForeignKeyRef("game_depth_chart.game_id", "game_depth_chart", "game_id", "game", "game_id"),
            ForeignKeyRef(
                "player_game.gsis_id",
                "player_game",
                "gsis_id",
                "player",
                "gsis_id",
                extra_where=f"c.season >= {STRICT_MIN_SEASON} AND",
            ),
        ),
    ),
    TableCheckSpec(
        name="core_depth_chart_week_players_on_the_team",
        severity="error",
        description="Every depth_chart_week player is listed with that team in player_week_availability in the same season",
        kind="composite_exists",
        table="depth_chart_week",
        parent_table="player_week_availability",
        join_columns=("season", "team", "gsis_id"),
    ),
    TableCheckSpec(
        name="core_only_32_current_teams",
        severity="error",
        description="Every non-null team column across every core table uses only the 32 current NFL team codes",
        kind="enum_domain",
        domain_columns=(
            ("game", "home_team"),
            ("game", "away_team"),
            ("team_game", "team"),
            ("team_game", "opponent"),
            ("player", "latest_team"),
            ("player", "draft_team"),
            ("player_game", "team"),
            ("player_game", "opponent"),
            ("play", "home_team"),
            ("play", "away_team"),
            ("play", "posteam"),
            ("play", "defteam"),
            ("player_week_availability", "team"),
            ("depth_chart_snapshot", "team"),
            ("depth_chart_week", "team"),
            ("game_depth_chart", "team"),
        ),
        allowed_values=NFL_FRANCHISE_CODES,
    ),
    TableCheckSpec(
        name="core_kickoff_utc_valid",
        severity="error",
        description="From 2000 onward, game.kickoff_utc is non-null UTC and never falls in 04:00-12:59 UTC",
        kind="predicate",
        table="game",
        select_columns=("game_id", "season", "gameday", "gametime", "kickoff_utc"),
        where_sql=(
            "season >= 2000 AND (kickoff_utc IS NULL OR extract('hour' FROM kickoff_utc AT TIME ZONE 'UTC') BETWEEN 4 AND 12)"
        ),
    ),
    TableCheckSpec(
        name="core_targets_vs_attempts_gap",
        severity="error",
        description=f"For {STRICT_MIN_SEASON}+, team_game.attempts - team_game.targets stays within [0, 15]",
        kind="predicate",
        table="team_game",
        select_columns=("game_id", "team", "attempts", "targets", "attempts - targets AS gap"),
        where_sql=(
            f"season >= {STRICT_MIN_SEASON} "
            "AND (attempts IS NULL OR targets IS NULL OR attempts - targets < 0 OR attempts - targets > 15)"
        ),
    ),
    TableCheckSpec(
        name="core_stat_ranges_valid",
        severity="error",
        description=(
            f"For {STRICT_MIN_SEASON}+, completions <= attempts, receptions <= targets, "
            "snap shares in [0, 1], and key stats within realistic NFL bounds"
        ),
        kind="predicate",
        table="player_game",
        select_columns=(
            "game_id",
            "gsis_id",
            "completions",
            "attempts",
            "receptions",
            "targets",
            "passing_yards",
            "rushing_yards",
            "receiving_yards",
            "offense_pct",
            "defense_pct",
            "st_pct",
        ),
        where_sql=f"season >= {STRICT_MIN_SEASON} AND ({' OR '.join(f'({pred})' for pred in _STAT_RANGE_PREDS)})",
    ),
    TableCheckSpec(
        name="core_weather_bounds_valid",
        severity="error",
        description="Every game's temp lies in [-25, 125] F and wind lies in [0, 55] mph",
        kind="predicate",
        table="game",
        select_columns=("game_id", "season", "temp", "wind"),
        where_sql="(temp IS NOT NULL AND temp NOT BETWEEN -25 AND 125) OR (wind IS NOT NULL AND wind NOT BETWEEN 0 AND 55)",
    ),
    TableCheckSpec(
        name="core_play_pass_through_gating_valid",
        severity="error",
        description="Pass-gated, dropback-gated, and scrimmage-gated columns in play are null outside their valid play types",
        kind="gated_nullness",
        table="play",
        select_columns=("game_id", "play_id", "play_type", "qb_dropback"),
        gated_rules=(
            GatedNullRule(
                "play_type IS DISTINCT FROM 'pass'",
                ("was_pressure", "defense_man_zone_type", "defense_coverage_type", "ftn_read_thrown"),
            ),
            GatedNullRule(
                "qb_dropback IS DISTINCT FROM 1",
                ("number_of_pass_rushers", "time_to_throw", "route", "ngs_air_yards"),
            ),
            GatedNullRule(
                "play_type IN ('kickoff', 'punt', 'extra_point', 'field_goal')",
                (
                    "offense_rb_count",
                    "offense_te_count",
                    "offense_wr_count",
                    "defense_dl_count",
                    "defense_lb_count",
                    "defense_db_count",
                ),
            ),
        ),
    ),
    TableCheckSpec(
        name="core_no_nonfinite_floats_in_player_game",
        severity="error",
        description="No NaN or Infinity values appear in any float column of player_game",
        kind="nonfinite_floats",
        table="player_game",
        key_columns=("game_id", "gsis_id"),
    ),
    TableCheckSpec(
        name="core_no_nonfinite_floats_in_play",
        severity="error",
        description="No NaN or Infinity values appear in any float column of play",
        kind="nonfinite_floats",
        table="play",
        key_columns=("game_id", "play_id"),
    ),
)


def register_silver_nfl_views(connection: duckdb.DuckDBPyConnection, core_dir: Path) -> None:
    """Create schema `silver_nfl` and register a DuckDB view for each Silver NFL table under `core_dir`."""
    connection.execute("CREATE SCHEMA IF NOT EXISTS silver_nfl")
    for table_name in SILVER_NFL_TABLE_KEYS:
        if table_name == "play":
            play_dir = core_dir / "play"
            if play_dir.is_dir() and any(play_dir.glob("play_*.parquet")):
                play_sql = sql_path(play_dir / "play_*.parquet")
                connection.execute(
                    f"CREATE OR REPLACE VIEW silver_nfl.play AS SELECT * FROM read_parquet('{play_sql}', union_by_name=true)"
                )
            elif play_dir.is_dir() and any(play_dir.glob("*.parquet")):
                play_sql = sql_path(play_dir / "*.parquet")
                connection.execute(
                    f"CREATE OR REPLACE VIEW silver_nfl.play AS SELECT * FROM read_parquet('{play_sql}', union_by_name=true)"
                )
            else:
                connection.execute("DROP VIEW IF EXISTS silver_nfl.play")
        else:
            table_file = core_dir / f"{table_name}.parquet"
            if table_file.is_file():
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


def _nonfinite_where_sql(columns: Sequence[str]) -> str:
    if not columns:
        return "false"
    return "\n                   OR ".join(f'("{col}" IS NOT NULL AND NOT isfinite("{col}"))' for col in columns)


def _compile_table_check_spec(
    connection: duckdb.DuckDBPyConnection,
    spec: TableCheckSpec,
    table_keys: Mapping[str, Sequence[str]],
) -> DataCheck:
    if spec.kind == "primary_keys":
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
    elif spec.kind == "unique_tuple":
        cols = ", ".join(spec.group_by_columns)
        extra = f", {spec.aggregate_select_sql}" if spec.aggregate_select_sql else ""
        query = f"""
            SELECT {cols}{extra}
            FROM silver_nfl.{spec.table}
            GROUP BY {cols}
            HAVING count(*) > 1
        """
    elif spec.kind == "unique_non_empty_columns":
        first, *rest = spec.columns
        parts = [
            (
                f"SELECT '{first}' AS id_col, {first} AS id_val, count(*) AS cnt "
                f"FROM silver_nfl.{spec.table} "
                f"WHERE {first} IS NOT NULL AND {first} != '' "
                f"GROUP BY {first} HAVING count(*) > 1"
            ),
            *(
                f"SELECT '{col}', {col}, count(*) "
                f"FROM silver_nfl.{spec.table} "
                f"WHERE {col} IS NOT NULL AND {col} != '' "
                f"GROUP BY {col} HAVING count(*) > 1"
                for col in rest
            ),
        ]
        query = "\nUNION ALL\n".join(parts)
    elif spec.kind == "foreign_keys":
        query = " UNION ALL ".join(
            f"""
            SELECT '{fk.key_name}' AS fk, c.{fk.child_column} AS bad_key
            FROM silver_nfl.{fk.child_table} c LEFT JOIN silver_nfl.{fk.parent_table} p
              ON c.{fk.child_column} = p.{fk.parent_column}
            WHERE {fk.extra_where} p.{fk.parent_column} IS NULL
            """
            for fk in spec.foreign_keys
        )
    elif spec.kind == "composite_exists":
        cols = ", ".join(f"dcw.{col}" for col in spec.join_columns)
        join_pred = " AND ".join(f"s.{col} = dcw.{col}" for col in spec.join_columns)
        query = f"""
            SELECT {cols}, count(*) AS chart_rows
            FROM silver_nfl.{spec.table} dcw
            WHERE NOT EXISTS (
                SELECT 1 FROM silver_nfl.{spec.parent_table} s
                WHERE {join_pred}
            )
            GROUP BY ALL
        """
    elif spec.kind == "enum_domain":
        allowed_sql = ", ".join(f"'{code}'" for code in spec.allowed_values) if spec.allowed_values else _TEAM_SQL_LIST
        unions = "\n                    UNION ALL ".join(
            f"SELECT '{tbl}.{col}' AS col_name, {col} AS team_code FROM silver_nfl.{tbl}"
            for tbl, col in spec.domain_columns
        )
        query = f"""
            WITH team_vals AS ({unions})
            SELECT col_name, team_code, count(*) AS cnt
            FROM team_vals
            WHERE team_code IS NOT NULL AND team_code NOT IN ({allowed_sql})
            GROUP BY col_name, team_code
        """
    elif spec.kind == "predicate":
        cols = ", ".join(spec.select_columns)
        query = f"""
            SELECT {cols}
            FROM silver_nfl.{spec.table}
            WHERE {spec.where_sql}
        """
    elif spec.kind == "gated_nullness":
        cols = ", ".join(spec.select_columns)
        preds = " OR ".join(
            f"({rule.gate_sql} AND ({' OR '.join(f'{c} IS NOT NULL' for c in rule.columns)}))"
            for rule in spec.gated_rules
        )
        query = f"""
            SELECT {cols}
            FROM silver_nfl.{spec.table}
            WHERE {preds}
        """
    elif spec.kind == "nonfinite_floats":
        float_cols = [
            col
            for col, dtype in view_column_types(connection, f"silver_nfl.{spec.table}").items()
            if dtype in ("FLOAT", "DOUBLE")
        ]
        cols = ", ".join(spec.key_columns)
        query = f"""
            SELECT {cols}
            FROM silver_nfl.{spec.table}
            WHERE {_nonfinite_where_sql(float_cols)}
        """
    else:
        raise ValueError(f"unknown TableCheckSpec kind: {spec.kind!r}")
    return DataCheck(name=spec.name, severity=spec.severity, description=spec.description, query=query)


def build_declarative_silver_nfl_checks(
    connection: duckdb.DuckDBPyConnection,
    *,
    table_keys: Mapping[str, Sequence[str]] | None = None,
    specs: Sequence[TableCheckSpec] = SILVER_NFL_DECLARATIVE_CHECK_SPECS,
) -> dict[str, DataCheck]:
    """Compile declarative `TableCheckSpec`s into `{check_name: DataCheck}` querying `silver_nfl.*` views."""
    resolved_keys = SILVER_NFL_TABLE_KEYS if table_keys is None else table_keys
    return {spec.name: _compile_table_check_spec(connection, spec, resolved_keys) for spec in specs}
