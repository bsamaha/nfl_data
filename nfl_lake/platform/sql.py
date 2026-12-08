"""Shared DuckDB helpers and domain constants for building, checking and querying the Silver and Gold tables."""

from __future__ import annotations

import contextlib
import contextvars
import math
import os
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import duckdb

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
# First season in which every cross-source identity holds with no exception (section 6 of docs/DATA_VERIFICATION.md).
STRICT_MIN_SEASON = 2016
# Next Gen Stats counts the Pro Bowl week, numbering the Super Bowl one week later than schedules (section 2.2 of docs/DATA_VERIFICATION.md).
NGS_WEEK_AS_SCHEDULE_WEEK = (
    "CASE WHEN season_type = 'POST' AND ((season <= 2020 AND week = 22) OR (season >= 2021 AND week = 23)) "
    "THEN week - 1 ELSE week END"
)
# Play-by-play weather text, e.g. 'Cloudy Temp: 59° F, Humidity: 77%, Wind: SSE 8 mph' (section 2.13 of docs/DATA_VERIFICATION.md).
TEMPERATURE_IN_WEATHER_TEXT = r"Temp: (-?\d+)"
WIND_IN_WEATHER_TEXT = r"Wind:\s*(?:[A-Za-z/-]+(?:\s+[A-Za-z/-]+)*\s+)?(\d+)(?:\s*-\s*\d+)?\s*(?:gusts?[^,]*?)?\s*mph"


def sql_path(path: Path) -> str:
    return path.as_posix().replace("'", "''")


def clean_text_sql(column_expr: str) -> str:
    """The text without the spaces, tabs and line breaks around it, and NULL where nothing is left."""
    return f"NULLIF(trim({column_expr}, ' ' || chr(9) || chr(10) || chr(13)), '')"


@dataclass(frozen=True, slots=True)
class ExecutionBudget:
    """Concurrency and DuckDB resource caps for `nfl_lake` builds and queries."""

    max_processes: int | None = None
    max_threads: int | None = None
    duckdb_threads: int | None = None
    duckdb_memory_limit: str | None = None

    def __post_init__(self) -> None:
        for field_name in ("max_processes", "max_threads", "duckdb_threads"):
            value = getattr(self, field_name)
            if value is not None and (isinstance(value, bool) or not isinstance(value, int) or value < 1):
                raise ValueError(f"{field_name} must be a positive integer, got {value!r}")
        if self.duckdb_memory_limit is not None:
            if not isinstance(self.duckdb_memory_limit, str) or not self.duckdb_memory_limit.strip():
                raise ValueError(f"duckdb_memory_limit must be a non-empty string, got {self.duckdb_memory_limit!r}")
            object.__setattr__(self, "duckdb_memory_limit", self.duckdb_memory_limit.strip())


_CONFIGURED_EXECUTION_BUDGET = ExecutionBudget()
_ACTIVE_EXECUTION_BUDGET: contextvars.ContextVar[tuple[ExecutionBudget, bool] | None] = contextvars.ContextVar(
    "_ACTIVE_EXECUTION_BUDGET", default=None
)


def _parse_positive_env_int(name: str) -> int | None:
    raw = os.environ.get(name)
    if raw is not None and raw.strip():
        return max(1, int(raw))
    return None


def _parse_env_str(name: str) -> str | None:
    raw = os.environ.get(name)
    if raw is not None and raw.strip():
        return raw.strip()
    return None


def _env_execution_budget() -> ExecutionBudget:
    return ExecutionBudget(
        max_threads=_parse_positive_env_int("NFL_LAKE_MAX_THREADS"),
        duckdb_threads=_parse_positive_env_int("NFL_LAKE_DUCKDB_THREADS"),
        duckdb_memory_limit=_parse_env_str("NFL_LAKE_DUCKDB_MEMORY_LIMIT"),
    )


def _merge_execution_budgets(primary: ExecutionBudget, fallback: ExecutionBudget) -> ExecutionBudget:
    return ExecutionBudget(
        max_processes=primary.max_processes if primary.max_processes is not None else fallback.max_processes,
        max_threads=primary.max_threads if primary.max_threads is not None else fallback.max_threads,
        duckdb_threads=primary.duckdb_threads if primary.duckdb_threads is not None else fallback.duckdb_threads,
        duckdb_memory_limit=(
            primary.duckdb_memory_limit if primary.duckdb_memory_limit is not None else fallback.duckdb_memory_limit
        ),
    )


def default_execution_budget() -> ExecutionBudget:
    """Return the active execution budget, reading env vars for unset fields and falling back to configured caps."""
    entry = _ACTIVE_EXECUTION_BUDGET.get()
    if entry is not None:
        active, inherit = entry
        base = _merge_execution_budgets(active, _CONFIGURED_EXECUTION_BUDGET) if inherit else active
    else:
        base = _CONFIGURED_EXECUTION_BUDGET
    return _merge_execution_budgets(base, _env_execution_budget())


def configure_execution_budget(budget: ExecutionBudget | None) -> ExecutionBudget:
    """Set the process-wide default `ExecutionBudget` fallback."""
    global _CONFIGURED_EXECUTION_BUDGET
    _CONFIGURED_EXECUTION_BUDGET = budget if budget is not None else ExecutionBudget()
    return _CONFIGURED_EXECUTION_BUDGET


@contextlib.contextmanager
def use_execution_budget(budget: ExecutionBudget | None, *, inherit: bool = True) -> Iterator[ExecutionBudget]:
    """Temporarily apply `budget` in the current contextvar scope."""
    if budget is None:
        yield default_execution_budget()
        return
    entry = _ACTIVE_EXECUTION_BUDGET.get()
    if inherit:
        parent = entry[0] if entry is not None else _CONFIGURED_EXECUTION_BUDGET
        effective_inherit = entry[1] if entry is not None else True
        scoped = (_merge_execution_budgets(budget, parent), effective_inherit)
    else:
        scoped = (budget, False)
    token = _ACTIVE_EXECUTION_BUDGET.set(scoped)
    try:
        yield default_execution_budget()
    finally:
        _ACTIVE_EXECUTION_BUDGET.reset(token)


def resolve_execution_budget(budget: ExecutionBudget | None = None) -> ExecutionBudget:
    """Resolve `budget` by filling unset fields from `default_execution_budget()`."""
    default = default_execution_budget()
    return default if budget is None else _merge_execution_budgets(budget, default)


def resolve_max_threads(
    requested: int, budget: ExecutionBudget | None = None, *, default_cap: int | None = None
) -> int:
    """Cap `requested` worker threads against `budget.max_threads` (or `default_cap` when unset)."""
    cap = resolve_execution_budget(budget).max_threads
    effective_cap = default_cap if cap is None else cap
    return max(1, min(requested, effective_cap) if effective_cap is not None else requested)


def duckdb_thread_limit(budget: ExecutionBudget | None = None) -> int | None:
    """Thread limit for DuckDB connections from `ExecutionBudget` or `NFL_LAKE_DUCKDB_THREADS`."""
    return resolve_execution_budget(budget).duckdb_threads


def duckdb_memory_limit(budget: ExecutionBudget | None = None) -> str | None:
    """Memory limit for DuckDB connections from `ExecutionBudget` or `NFL_LAKE_DUCKDB_MEMORY_LIMIT`."""
    return resolve_execution_budget(budget).duckdb_memory_limit


def duckdb_connect_config(budget: ExecutionBudget | None = None) -> dict[str, int | str]:
    """DuckDB connection config overrides for thread and memory caps."""
    resolved = resolve_execution_budget(budget)
    config: dict[str, int | str] = {}
    if resolved.duckdb_threads is not None:
        config["threads"] = resolved.duckdb_threads
    if resolved.duckdb_memory_limit is not None:
        config["memory_limit"] = resolved.duckdb_memory_limit
    return config


def open_utc_duckdb(budget: ExecutionBudget | None = None) -> duckdb.DuckDBPyConnection:
    """An in-memory DuckDB connection that shows and compares timestamps in UTC."""
    config = duckdb_connect_config(budget)
    connection = duckdb.connect(config=config) if config else duckdb.connect()
    connection.execute("SET TimeZone = 'UTC'")
    return connection


def quote_name(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def json_scalar(value: object) -> bool | int | float | str | None:
    """A value DuckDB returned, as JSON can hold it: None, a boolean, an integer, text or a finite float as it is, and
    any other value, such as a date, a timestamp, a decimal, a list, NaN or an infinity, as its text."""
    if value is None or isinstance(value, bool | int | str):
        return value
    if isinstance(value, float) and math.isfinite(value):
        return value
    return str(value)


def write_cleaned_text_parquet(
    connection: duckdb.DuckDBPyConnection, query: str, dest_path: Path, *, compression: str = "ZSTD"
) -> int:
    """Write the rows of `query` to `dest_path` with every text column cleaned by `clean_text_sql`.

    Upstream pads a few values (`'grass '`, a line break as a practice status) and writes `''` for some empty ones,
    and either splits one value into two groups, so no Silver or Gold table holds them.
    """
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    relation = connection.sql(query)
    selects = ", ".join(
        f"{clean_text_sql(quote_name(column_name))} AS {quote_name(column_name)}"
        if str(column_type) == "VARCHAR"
        else quote_name(column_name)
        for column_name, column_type in zip(relation.columns, relation.types, strict=True)
    )
    connection.execute(
        f"COPY (SELECT {selects} FROM ({query})) TO '{sql_path(dest_path)}' (FORMAT PARQUET, COMPRESSION {compression})"
    )
    return int(connection.sql(f"SELECT count(*) FROM read_parquet('{sql_path(dest_path)}')").fetchall()[0][0])


def depth_chart_slot_sql(depth_position_expr: str, position_expr: str) -> str:
    """The slot a weekly depth chart lists a player in: upstream's `depth_position` or the player's position
    where upstream names no slot (a line break and spaces on 1.5% of rows, 2016-2024), with `'PK'` normalized to `'K'`."""
    slot = f"coalesce({clean_text_sql(depth_position_expr)}, {position_expr})"
    return f"CASE {slot} WHEN 'PK' THEN 'K' ELSE {slot} END"


def skill_position_sql(position_expr: str) -> str:
    return (
        f"CASE WHEN {position_expr} IN ('RB', 'FB', 'HB') THEN 'RB' "
        f"WHEN {position_expr} IN ('QB', 'WR', 'TE') THEN {position_expr} END"
    )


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


_OL_POSITIONS = "('C', 'G', 'T', 'OL', 'OT', 'OG')"
_DEF_POSITIONS = "('CB', 'DB', 'S', 'FS', 'SS', 'SAF', 'LB', 'ILB', 'MLB', 'OLB', 'DE', 'DT', 'NT', 'DL')"


def fumble_recovery_touchdowns_sql(clean_dir: Path) -> str:
    """SQL for one row per touchdown scored on a pass or run play by the player who recovered a fumble.

    Each row has the scorer (`gsis_id`), his `team` and `by_offense`, true when his team had the ball. A touchdown by
    the player who intercepted the pass is an interception return, which upstream counts in `def_tds` and this leaves
    out (section 4.2 of docs/DATA_VERIFICATION.md).
    """
    pbp = sql_path(clean_dir / "pbp" / "*.parquet")
    td_team = normalize_franchise_code_sql("td_team")
    posteam = normalize_franchise_code_sql("posteam")
    defteam = normalize_franchise_code_sql("defteam")
    return f"""
        SELECT game_id, td_player_id AS gsis_id, {td_team} AS team, {td_team} = {posteam} AS by_offense
        FROM read_parquet('{pbp}')
        WHERE touchdown = 1 AND fumble = 1 AND play_type IN ('pass', 'run')
          AND coalesce(pass_touchdown, 0) = 0 AND coalesce(rush_touchdown, 0) = 0
          AND fumble_recovery_1_player_id IS NOT NULL AND td_player_id IS NOT NULL
          AND ({td_team} = {posteam}
               OR ({td_team} = {defteam}
                   AND NOT (coalesce(interception, 0) = 1 AND td_player_id = interception_player_id)))
    """


def snap_counts_with_player_sql(clean_dir: Path, core_dir: Path) -> str:
    """SQL for every non-zero `snap_counts` row with its resolved `player_id` (`gsis_id`, NULL where unsafe).

    Each row keeps its `pfr_id`, which PFR advanced stats also key on. Because upstream `players.pfr_id` reuses a few
    ids across namesakes and opponent rosters can collide, resolution prefers that week's own-team roster, gates
    `player.pfr_id` on career span, third-team roster listings, OL/defense mismatches and, for a player on no roster
    that week, a namesake with the team's stat lines that season up to that game where he has none for either team,
    then falls back to unique same-team name matches in game stats or that week's roster, and last to the player that
    the PFR id's rows of the team's earlier games that season name. No step reads a later game, so a later game never
    changes which player a row goes to (section 2.8 of docs/DATA_VERIFICATION.md).

    Each row also keeps the `position` snap_counts lists the player at in that game.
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
                   sn.player AS snap_name, sn.position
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
        stat_line AS (
            SELECT DISTINCT season, week, {normalize_franchise_code_sql("team")} AS team, player_id, player_display_name
            FROM read_parquet('{player_stats}')
            WHERE player_id IS NOT NULL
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
                                 )
                                 AND NOT (
                                     listing.season >= {STRICT_MIN_SEASON}
                                     AND (
                                         (listing.position IN {_OL_POSITIONS} AND p.career_position IN {_DEF_POSITIONS})
                                         OR (listing.position IN {_DEF_POSITIONS} AND p.career_position IN {_OL_POSITIONS})
                                     )
                                 )
                                 AND (
                                     EXISTS (
                                         SELECT 1 FROM stat_line t
                                         WHERE t.season = listing.season AND t.week <= listing.week
                                           AND t.player_id = p.gsis_id AND t.team IN (listing.team, listing.opponent)
                                     )
                                     OR NOT EXISTS (
                                         SELECT 1 FROM stat_line t
                                         WHERE t.season = listing.season AND t.week <= listing.week
                                           AND t.team = listing.team AND t.player_display_name = listing.snap_name
                                     )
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
        ),
        after_roster AS (
            SELECT after_stat.* EXCLUDE (player_id, resolved_player_id),
                   coalesce(after_stat.resolved_player_id, rescued_roster.player_id) AS player_id
            FROM after_stat
            LEFT JOIN rescued_roster USING (game_id, pfr_id)
        ),
        player_of_pfr_id_in_earlier_games AS (
            SELECT a.game_id, a.pfr_id, a.season, a.week, min(earlier.player_id) AS player_id
            FROM after_roster a
            JOIN after_roster earlier
              ON earlier.season = a.season AND earlier.week < a.week
             AND earlier.team = a.team AND earlier.pfr_id = a.pfr_id
            WHERE a.player_id IS NULL AND earlier.player_id IS NOT NULL
            GROUP BY a.game_id, a.pfr_id, a.season, a.week
            HAVING count(DISTINCT earlier.player_id) = 1
        ),
        rescued_by_pfr_id AS (
            SELECT known.game_id, known.pfr_id, known.player_id
            FROM player_of_pfr_id_in_earlier_games known
            WHERE NOT EXISTS (
                  SELECT 1 FROM after_roster other WHERE other.game_id = known.game_id AND other.player_id = known.player_id
              )
              AND NOT EXISTS (
                  SELECT 1 FROM roster r WHERE r.season = known.season AND r.week = known.week AND r.gsis_id = known.player_id
              )
        )
        SELECT after_roster.* EXCLUDE (snap_name, player_id),
               coalesce(after_roster.player_id, rescued_by_pfr_id.player_id) AS player_id
        FROM after_roster
        LEFT JOIN rescued_by_pfr_id USING (game_id, pfr_id)
    """
