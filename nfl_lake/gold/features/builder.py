"""Build the pre-kickoff Classic feature and target tables into `data/gold/features/`, gated by publish-time checks.

Tables built from `data/silver/nfl/` (`2015` lookback buffer + `2016+` published rows) and `catalog/draftkings.yml`:
- `team_game_features.parquet`    key: game_id, team (2 rows per played 2016+ game and per game not yet played whose
  two teams' weekly rosters for its week are published; Classic DST + team/matchup context)
- `player_game_features.parquet`  key: game_id, gsis_id (pre-kickoff 53-man + depth-chart QB/RB/WR/TE candidates of
  the games whose two teams' weekly rosters for their week are published)

Every table is built into `_staging/<run_id>/gold_features/` first. Only if every `error` check passes is that
folder published, by two renames (`gold/features/` to `_gold_features_backup/`, then the staged folder to
`gold/features/`), and recorded in `manifest/features_state.json`, with the checksums of the files of the
silver/nfl tables the build reads and of the DraftKings rule file, and in `manifest/features_quality_report.json`.
"""

from __future__ import annotations

import contextvars
import logging
import os
import shutil
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from typing import NamedTuple

import duckdb

from nfl_lake.platform.changes import SAME_FLOAT_TOLERANCE, floats_differ_sql
from nfl_lake.platform.clock import PerGameKickoffCutoff, SlateLockCutoff, as_of_predicate_sql
from nfl_lake.platform.draftkings import (
    DEFAULT_DRAFTKINGS_PATH,
    load_draftkings_rules,
    register_draftkings_macros,
)
from nfl_lake.platform.sql import (
    STRICT_MIN_SEASON,
    duckdb_thread_limit,
    open_utc_duckdb,
    quote_name,
    resolve_max_threads,
    skill_position_sql,
    sql_path,
    write_cleaned_text_parquet,
)
from nfl_lake.platform.store import (
    FeaturesState,
    LakeStore,
    compute_file_sha256,
    format_utc_iso,
    hash_features_code,
    list_changed_core_inputs,
    list_changed_extra_inputs,
    recover_interrupted_features_publish,
    recovery_restores_recorded_features,
    utc_now,
)
from nfl_lake.silver.nfl.checks import DataCheck, parquet_column_types
from nfl_lake.silver.nfl.core import (
    CORE_TABLE_SPECS,
    BuildFailed,
    BuildSummary,
    TableSpec,
    build_tables,
    finalize_layer_build,
    find_layer_damage,
    find_silver_nfl_damage,
    layer_needs_rebuild,
    verify_layer_tables,
)

logger = logging.getLogger("nfl_lake")

_LOOKBACK_MIN_SEASON = 2015
_CORE_TABLES_READ = (
    "game",
    "team_game",
    "player",
    "player_game",
    "play",
    "player_week_availability",
    "game_depth_chart",
)


class FeaturesBuildFailed(BuildFailed):
    layer = "gold/features"


def _depth_chart_listing_is_candidate_sql(*, listing: str, season: str, week: str) -> str:
    return f"""(
                availability.roster_status IS NULL
                OR availability.roster_status IN ('ACT', 'INA')
                OR ({season} = 2016 AND coalesce(availability.report_status, '') != 'Out')
            )
              AND NOT EXISTS (
                SELECT 1
                FROM core.player_week_availability other
                WHERE other.season = {season} AND other.week = {week} AND other.gsis_id = {listing}.gsis_id
                  AND other.team != {listing}.team AND other.roster_status IN ('ACT', 'INA')
            )"""


_LISTED_STARTERS_AT_POSITION = {"QB": 1, "RB": 1, "WR": 3, "TE": 1}


def _listed_starters_at_position_sql(position: str) -> str:
    cases = " ".join(f"WHEN '{name}' THEN {starters}" for name, starters in _LISTED_STARTERS_AT_POSITION.items())
    return f"CASE {position} {cases} END"


_TEAM_GAMES_SQL = "\n            UNION ALL".join(
    f"""
            SELECT
                g.game_id,
                g.{own}_team AS team,
                g.{other}_team AS opponent,
                CAST(g.season AS INTEGER) AS season,
                CAST(g.week AS INTEGER) AS week,
                g.game_type,
                g.gameday,
                g.kickoff_utc,
                (g.home_score IS NOT NULL) AS is_played,
                {is_home} AS is_designated_home,
                (g.location = 'Neutral') AS is_neutral_site,
                (coalesce(g.div_game, 0) = 1) AS is_division_game,
                -- Upstream leaves a retractable roof empty until the game (docs/DATA_VERIFICATION.md 2.13).
                CASE WHEN g.roof IN ('dome', 'outdoors') THEN g.roof
                     WHEN g.roof IN ('open', 'closed') OR g.roof IS NULL THEN 'retractable' END AS roof_type,
                g.surface,
                CAST(g.{own}_rest AS INTEGER) AS team_rest_days,
                CAST(g.{other}_rest AS INTEGER) AS opponent_rest_days,
                CAST(g.{own}_rest - g.{other}_rest AS INTEGER) AS rest_days_advantage,
                CASE WHEN g.{own}_rest IS NOT NULL THEN g.{own}_rest <= 5 END AS is_short_week,
                CASE WHEN g.{own}_rest IS NOT NULL THEN g.{own}_rest >= 13 END AS is_post_bye,
                CAST({spread_sign}g.spread_line AS DOUBLE) AS favored_by,
                CAST(g.total_line AS DOUBLE) AS total_line,
                CAST(g.{own}_implied_total AS DOUBLE) AS team_implied_total,
                CAST(g.{other}_implied_total AS DOUBLE) AS opponent_implied_total,
                CAST(g.{own}_vig_free_win_probability AS DOUBLE) AS team_vig_free_win_probability,
                CASE WHEN g.home_score IS NOT NULL THEN g.{own}_qb_id END AS played_actual_qb_id
            FROM core.game g
            WHERE g.season >= {_LOOKBACK_MIN_SEASON}"""
    for own, other, is_home, spread_sign in (("home", "away", "true", ""), ("away", "home", "false", "-"))
)
_NOT_A_TWO_POINT_TRY_SQL = "coalesce(pl.two_point_attempt, 0) = 0"
_QB_DROPBACK_SQL = "coalesce(pl.qb_dropback, 0) = 1"
_PASS_OPPORTUNITY_SQL = (
    "coalesce(pl.pass_attempt, 0) = 1 AND coalesce(pl.sack, 0) = 0 AND coalesce(pl.qb_spike, 0) = 0"
    f" AND {_NOT_A_TWO_POINT_TRY_SQL}"
)
_RUSH_OPPORTUNITY_SQL = (
    f"coalesce(pl.rush_attempt, 0) = 1 AND coalesce(pl.qb_kneel, 0) = 0 AND {_NOT_A_TWO_POINT_TRY_SQL}"
)
_OFFENSIVE_GAME_SQL = (
    "coalesce(pg.offense_snaps, 0) > 0"
    " OR coalesce(pg.attempts, 0) + coalesce(pg.sacks_suffered, 0) + coalesce(pg.carries, 0) + coalesce(pg.targets, 0) > 0"
)
_DROPBACKS_BY_PASSER_SQL = f"""
            SELECT pl.game_id, pl.passer_id AS gsis_id, CAST(count(*) AS DOUBLE) AS dropbacks,
                   sum(pl.qb_epa ORDER BY pl.play_id) AS qb_epa
            FROM core.play pl
            WHERE pl.season >= {_LOOKBACK_MIN_SEASON} AND pl.passer_id IS NOT NULL
              AND {_QB_DROPBACK_SQL} AND {_NOT_A_TWO_POINT_TRY_SQL}
            GROUP BY pl.game_id, pl.passer_id"""
_GAMES_WITH_BOTH_WEEKLY_ROSTERS_SQL = """
            SELECT team_game.game_id
            FROM team_games team_game
            JOIN roster_team_weeks USING (season, week, team)
            GROUP BY team_game.game_id
            HAVING count(*) = 2"""
_ROSTER_TEAM_WEEKS_SQL = """
            SELECT season, week, team, count(*) FILTER (WHERE roster_status IN ('ACT', 'INA')) AS active_roster_size
            FROM core.player_week_availability
            WHERE roster_status IS NOT NULL
            GROUP BY season, week, team"""
# Upstream pulled most 2016 week-1 weekly rosters before the cut to 53 (docs/DATA_VERIFICATION.md 3.4).
_PRESEASON_ACTIVE_ROSTER_SIZE = 64


def _recent_games_weighted_average_sql(value: str) -> str:
    weight_halving_every_four_games_back = "pow(2.0, (player_game_seq - 120.0) / 4.0)"
    return (
        f"sum({value} * {weight_halving_every_four_games_back}) OVER w16"
        f" / NULLIF(sum({weight_halving_every_four_games_back}) OVER w16, 0)"
    )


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
        # DuckDB adds up a window frame of over 16 rows in an order that changes with the thread count and other rows,
        # so a season window aggregates a list of its frame in game order (docs/DATA_VERIFICATION.md 3.4).
        return f"list_{aggregate}(list({value} ORDER BY kickoff_utc, game_id) OVER ws)"
    return f"{aggregate}({value}) OVER {_ROLLING_WINDOWS[window]}"


def _windowed_stat_sql(stat: _WindowedStat, window: str) -> str:
    if window in ("l1", "ewma") and (stat.per is not None or stat.aggregate != "avg"):
        raise ValueError(
            f"{stat.stem}_{window}: an l1 or ewma window averages the value itself, so it takes no per= and no "
            "aggregate other than avg"
        )
    if stat.per is not None:
        per_where_value_known = f"CASE WHEN {stat.value} IS NOT NULL THEN {stat.per} ELSE 0 END"
        sum_val = _over_window("sum", stat.value, window)
        sum_per = _over_window("sum", per_where_value_known, window)
        if stat.shrink_prior is not None:
            prior_n, prior_mean = stat.shrink_prior
            return f"({sum_val} + {prior_n * prior_mean}) / (NULLIF({sum_per}, 0) + {prior_n})"
        return f"{sum_val} / NULLIF({sum_per}, 0)"
    if window == "l1":
        return stat.value
    if window == "ewma":
        return _recent_games_weighted_average_sql(stat.value)
    windowed = _over_window(stat.aggregate, stat.value, window)
    return f"CAST({windowed} AS INTEGER)" if stat.aggregate == "count" else windowed


def _rolling_window_selects(stats: tuple[_WindowedStat, ...]) -> str:
    return ",\n                ".join(
        f"{_windowed_stat_sql(stat, window)} AS {stat.stem}_{window}"
        for stat in stats
        for window in stat.windows
        if window != "season"
    )


def _season_window_selects(stats: tuple[_WindowedStat, ...]) -> str:
    return ",\n                ".join(
        f"{_windowed_stat_sql(stat, 'season')} AS {stat.stem}_season" for stat in stats if "season" in stat.windows
    )


def _window_columns(stats: tuple[_WindowedStat, ...], *, rolling: str, season: str) -> str:
    columns = []
    for stat in stats:
        for window in stat.windows:
            column = f"{season if window == 'season' else rolling}.{stat.stem}_{window}"
            columns.append(f"coalesce({column}, 0) AS {stat.stem}_{window}" if stat.aggregate == "count" else column)
    return ",\n                ".join(columns)


_L38S = ("l3", "l8", "season")
_L8S = ("l8", "season")
_L138SE = ("l1", "l3", "l8", "season", "ewma")
_L8 = ("l8",)

_TEAM_WINDOWED_STATS = (
    _WindowedStat("off_plays_per_game", "off_plays", _L38S),
    _WindowedStat("off_neutral_pass_rate", "neutral_pass_plays", _L38S, per="neutral_scrimmage_plays"),
    _WindowedStat("off_pass_rate_over_expected", "pass_over_expected", _L38S, per="pass_expected_plays"),
    _WindowedStat("off_dropbacks_per_game", "off_dropbacks", _L38S),
    _WindowedStat("off_carries_per_game", "off_carries", _L38S),
    _WindowedStat("off_redzone_plays_per_game", "off_redzone_plays", _L38S),
    _WindowedStat("off_goalline_plays_per_game", "off_goalline_plays", _L38S),
    _WindowedStat("off_epa_per_play", "off_epa_per_play", _L38S),
    _WindowedStat("off_pass_epa_per_dropback", "off_pass_epa_sum", _L38S, per="off_dropbacks"),
    _WindowedStat("off_rush_epa_per_carry", "off_rush_epa_sum", _L38S, per="off_carries"),
    _WindowedStat("off_points_per_game", "off_points", _L38S),
    _WindowedStat("off_sack_rate_suffered", "off_sacks_suffered", _L38S, per="off_attempts_and_sacks"),
    _WindowedStat("off_interception_rate_thrown", "off_interceptions", _L38S, per="off_attempts"),
    _WindowedStat("off_turnovers_per_game", "off_turnovers", _L38S),
    _WindowedStat("def_draftkings_dst_points_per_game", "def_draftkings_dst_points", _L38S),
    _WindowedStat("def_points_allowed_excluding_offense_per_game", "def_points_allowed_excluding_offense", _L38S),
    _WindowedStat("def_sacks_per_game", "def_sacks", _L38S),
    _WindowedStat("def_sack_rate_forced", "def_sacks", _L38S, per="opp_attempts_and_sacks_faced"),
    _WindowedStat("def_interceptions_per_game", "def_interceptions", _L38S),
    _WindowedStat("def_fumble_recoveries_per_game", "def_fumble_recoveries", _L38S),
    _WindowedStat("def_takeaways_per_game", "def_takeaways", _L38S),
    _WindowedStat("def_td_and_safety_events_per_game", "def_td_and_safety_events", ("l16",)),
    _WindowedStat("def_epa_per_play_allowed", "def_epa_per_play_allowed", _L38S),
    _WindowedStat("def_pass_epa_allowed_per_dropback", "def_pass_epa_allowed_sum", _L38S, per="opp_dropbacks_faced"),
    _WindowedStat("def_rush_epa_allowed_per_carry", "def_rush_epa_allowed_sum", _L38S, per="opp_carries_faced"),
    _WindowedStat("def_redzone_td_rate_allowed", "def_redzone_tds_allowed", _L38S, per="def_redzone_plays_faced"),
    _WindowedStat("def_qb_draftkings_points_allowed_per_game", "def_qb_draftkings_points_allowed", _L8S),
    _WindowedStat("def_rb_draftkings_points_allowed_per_game", "def_rb_draftkings_points_allowed", _L8S),
    _WindowedStat("def_rb_rushing_yards_allowed_per_game", "def_rb_rushing_yards_allowed", _L8S),
    _WindowedStat("def_rb_targets_allowed_per_game", "def_rb_targets_allowed", _L8S),
    _WindowedStat("def_wr_draftkings_points_allowed_per_game", "def_wr_draftkings_points_allowed", _L8S),
    _WindowedStat("def_wr_targets_allowed_per_game", "def_wr_targets_allowed", _L8S),
    _WindowedStat("def_te_draftkings_points_allowed_per_game", "def_te_draftkings_points_allowed", _L8S),
    _WindowedStat("def_te_targets_allowed_per_game", "def_te_targets_allowed", _L8S),
)
_PLAYER_WINDOWED_STATS = (
    _WindowedStat("offense_snaps", "offense_snaps", _L138SE),
    _WindowedStat("offense_snap_share", "offense_snap_share", _L138SE),
    _WindowedStat("pass_attempts", "pass_attempts", _L138SE),
    _WindowedStat("completions", "completions", _L138SE),
    _WindowedStat("completion_rate", "completions", _L8, per="pass_attempts", shrink_prior=(30.0, 0.625)),
    _WindowedStat("passing_yards", "passing_yards", _L138SE),
    _WindowedStat("yards_per_attempt", "passing_yards", _L8, per="pass_attempts", shrink_prior=(30.0, 7.1)),
    _WindowedStat("passing_tds", "passing_tds", _L138SE),
    _WindowedStat("passing_interceptions", "passing_interceptions", _L138SE),
    _WindowedStat("passing_air_yards", "passing_air_yards", _L138SE),
    _WindowedStat("passing_epa_per_dropback", "passing_epa", _L8, per="dropbacks", shrink_prior=(30.0, 0.0)),
    _WindowedStat(
        "completion_rate_over_expected",
        "passing_cpoe / 100 * pass_attempts",
        _L8,
        per="pass_attempts",
        shrink_prior=(30.0, 0.0),
    ),
    _WindowedStat("carries", "carries", _L138SE),
    _WindowedStat("team_carry_share", "coalesce(team_carry_share, 0.0)", _L138SE),
    _WindowedStat("rushing_yards", "rushing_yards", _L138SE),
    _WindowedStat("yards_per_carry", "rushing_yards", _L8, per="carries", shrink_prior=(15.0, 4.1)),
    _WindowedStat("rushing_tds", "rushing_tds", _L138SE),
    _WindowedStat("rushing_epa_per_carry", "rushing_epa", _L8, per="carries", shrink_prior=(15.0, 0.0)),
    _WindowedStat("targets", "targets", _L138SE),
    _WindowedStat("receiving_target_share", "coalesce(target_share, 0.0)", _L138SE),
    _WindowedStat("receptions", "receptions", _L138SE),
    _WindowedStat("catch_rate", "receptions", _L8, per="targets", shrink_prior=(15.0, 0.63)),
    _WindowedStat("receiving_yards", "receiving_yards", _L138SE),
    _WindowedStat("yards_per_target", "receiving_yards", _L8, per="targets", shrink_prior=(15.0, 7.1)),
    _WindowedStat("air_yards_share", "coalesce(air_yards_share, 0.0)", _L138SE),
    _WindowedStat("weighted_opportunity_rating", "coalesce(weighted_opportunity_rating, 0.0)", _L138SE),
    _WindowedStat("receiving_tds", "receiving_tds", _L138SE),
    _WindowedStat("receiving_epa_per_target", "receiving_epa", _L8, per="targets", shrink_prior=(15.0, 0.0)),
    _WindowedStat("redzone_pass_attempts", "redzone_pass_attempts", _L8),
    _WindowedStat("inside_10_pass_attempts", "inside_10_pass_attempts", _L8),
    _WindowedStat("redzone_carries", "redzone_carries", _L8),
    _WindowedStat("goalline_carries", "goalline_carries", _L8),
    _WindowedStat("redzone_targets", "redzone_targets", _L8),
    _WindowedStat("inside_10_targets", "inside_10_targets", _L8),
    _WindowedStat("team_redzone_opportunity_share", "redzone_opportunities", _L8, per="team_redzone_opportunities"),
    _WindowedStat("prior_games_with_expected_fantasy_points", "expected_total_fantasy_points", _L8, aggregate="count"),
    _WindowedStat("expected_total_fantasy_points", "expected_total_fantasy_points", ("l3", "l8")),
    _WindowedStat("expected_receptions", "expected_receptions", _L8),
    _WindowedStat("expected_total_touchdown", "expected_total_touchdown", _L8),
    _WindowedStat("fantasy_points_over_expected", "fantasy_points_over_expected", _L8),
    _WindowedStat("prior_games_with_ngs_passing", "ngs_passing_aggressiveness", _L8, aggregate="count"),
    _WindowedStat("ngs_passing_aggressiveness", "ngs_passing_aggressiveness", _L8),
    _WindowedStat("prior_games_with_ngs_rushing", "ngs_rushing_yards_over_expected_per_carry", _L8, aggregate="count"),
    _WindowedStat("ngs_rushing_yards_over_expected_per_carry", "ngs_rushing_yards_over_expected_per_carry", _L8),
    _WindowedStat("prior_games_with_ngs_receiving", "ngs_receiving_separation_yards", _L8, aggregate="count"),
    _WindowedStat("ngs_receiving_separation_yards", "ngs_receiving_separation_yards", _L8),
    _WindowedStat("ngs_yards_after_catch_over_expected", "ngs_yards_after_catch_over_expected", _L8),
    _WindowedStat("prior_games_with_pfr_passing", "pfr_passing_pressure_rate", _L8, aggregate="count"),
    _WindowedStat("pfr_passing_pressure_rate", "pfr_passing_pressure_rate", _L8),
    _WindowedStat("prior_games_with_pfr_rushing", "pfr_rushing_yards_after_contact_per_carry", _L8, aggregate="count"),
    _WindowedStat("pfr_rushing_yards_after_contact_per_carry", "pfr_rushing_yards_after_contact_per_carry", _L8),
    _WindowedStat("prior_games_with_pfr_receiving", "pfr_receiving_drop_rate", _L8, aggregate="count"),
    _WindowedStat("pfr_receiving_drop_rate", "pfr_receiving_drop_rate", _L8),
    _WindowedStat("draftkings_offense_points", "draftkings_offense_points", _L138SE),
    _WindowedStat(
        "draftkings_offense_points_standard_deviation", "draftkings_offense_points", _L8, aggregate="stddev_samp"
    ),
    _WindowedStat("draftkings_offense_points_max", "draftkings_offense_points", _L8, aggregate="max"),
    _WindowedStat("hit_300_passing_yards_rate", "hit_300_passing_yards", ("l16",)),
    _WindowedStat("hit_100_rushing_yards_rate", "hit_100_rushing_yards", ("l16",)),
    _WindowedStat("hit_100_receiving_yards_rate", "hit_100_receiving_yards", ("l16",)),
)


_FEATURE_PARQUET_COMPRESSION: contextvars.ContextVar[str] = contextvars.ContextVar(
    "_FEATURE_PARQUET_COMPRESSION", default="ZSTD"
)


def _write_feature_parquet(connection: duckdb.DuckDBPyConnection, query: str, dest_path: Path) -> int:
    # DuckDB's default thread count can exhaust a 2 GB memory_limit, whereas <= 4 threads stays bounded
    # (docs/DATA_VERIFICATION.md 3.4).
    budget_threads = duckdb_thread_limit()
    target_threads = 4 if budget_threads is None else min(4, budget_threads)
    connection.execute(f"SET threads = {target_threads}")
    return write_cleaned_text_parquet(connection, query, dest_path, compression=_FEATURE_PARQUET_COMPRESSION.get())


def _require_core_inputs(lake: LakeStore) -> None:
    core_dir = lake.silver_nfl_dir
    missing: list[str] = []
    for spec in CORE_TABLE_SPECS:
        if spec.name not in _CORE_TABLES_READ:
            continue
        if not spec.list_files(core_dir):
            missing.append(spec.name)
    if missing:
        raise FeaturesBuildFailed(
            [f"missing silver/nfl table(s) needed to build features: {', '.join(missing)}; run silver build nfl first"]
        )


def _register_core_views(connection: duckdb.DuckDBPyConnection, core_dir: Path) -> None:
    connection.execute("CREATE SCHEMA IF NOT EXISTS core")
    for spec in CORE_TABLE_SPECS:
        if spec.name in _CORE_TABLES_READ:
            union_by_name = ", union_by_name=true" if spec.partitioned else ""
            connection.execute(
                f"CREATE OR REPLACE VIEW core.{spec.name} AS "
                f"SELECT * FROM read_parquet('{sql_path(spec.parquet_glob(core_dir))}'{union_by_name})"
            )


def _hash_core_inputs(lake: LakeStore) -> dict[str, str]:
    return {
        lake.relative_posix_path(file_path): compute_file_sha256(file_path)
        for spec in CORE_TABLE_SPECS
        if spec.name in _CORE_TABLES_READ
        for file_path in spec.list_files(lake.silver_nfl_dir)
    }


def features_was_built_by_this_code(features_state: FeaturesState) -> bool:
    return features_state.code_sha256 == hash_features_code() and (
        features_state.draftkings_sha256 == compute_file_sha256(DEFAULT_DRAFTKINGS_PATH)
    )


def _resolve_dfs_game_line_path(core_dir: Path) -> Path | None:
    candidates = (core_dir.parent / "dfs", *(p / "silver" / "dfs" for p in core_dir.parents[2:3]))
    return next((p / "dfs_game_line.parquet" for p in candidates if (p / "dfs_game_line.parquet").is_file()), None)


def _build_team_game_features_table(
    connection: duckdb.DuckDBPyConnection, core_dir: Path, staged_features_dir: Path
) -> int:
    _register_core_views(connection, core_dir)
    register_draftkings_macros(connection)
    dfs_game_line_path = _resolve_dfs_game_line_path(core_dir)
    pre_ko_line_pred = as_of_predicate_sql(
        PerGameKickoffCutoff(), alias="l", timestamp_col="captured_at_utc", kickoff_col="g.kickoff_utc"
    )
    any_ko_line_pred = as_of_predicate_sql(
        PerGameKickoffCutoff(strict=False), alias="l", timestamp_col="captured_at_utc", kickoff_col="g.kickoff_utc"
    )
    dfs_game_lines_sql = (
        f"""
            SELECT l.game_id,
                   max(l.captured_at_utc) FILTER (WHERE {pre_ko_line_pred}) AS pre_ko_captured_at_utc,
                   max(l.captured_at_utc) FILTER (WHERE {any_ko_line_pred}) AS any_captured_at_utc
            FROM read_parquet('{sql_path(dfs_game_line_path)}') l
            JOIN core.game g USING (game_id)
            GROUP BY l.game_id"""
        if dfs_game_line_path is not None
        else """
            SELECT CAST(NULL AS VARCHAR) AS game_id, CAST(NULL AS TIMESTAMPTZ) AS pre_ko_captured_at_utc,
                   CAST(NULL AS TIMESTAMPTZ) AS any_captured_at_utc WHERE false"""
    )

    draftkings_dst_points_expr = "dk_dst_points_row(team_stats)"
    draftkings_offense_points_expr = "dk_offense_points_row(pg)"
    qb_listing_is_candidate = _depth_chart_listing_is_candidate_sql(
        listing="listing", season="listing.season", week="listing.week"
    )
    allowed_def_selects = ", ".join(
        f"coalesce(allowed.{col}, 0.0) AS def_{col}"
        for col in (
            "qb_draftkings_points_allowed",
            "rb_draftkings_points_allowed",
            "rb_rushing_yards_allowed",
            "rb_targets_allowed",
            "wr_draftkings_points_allowed",
            "wr_targets_allowed",
            "te_draftkings_points_allowed",
            "te_targets_allowed",
        )
    )

    query = f"""
        WITH team_games AS ({_TEAM_GAMES_SQL}),
        dfs_game_lines AS ({dfs_game_lines_sql}),
        roster_team_weeks AS ({_ROSTER_TEAM_WEEKS_SQL}),
        rostered_games AS ({_GAMES_WITH_BOTH_WEEKLY_ROSTERS_SQL}),
        depth_chart_quarterbacks AS (
            SELECT
                listing.game_id,
                listing.team,
                listing.gsis_id,
                min(listing.depth_rank) AS best_rank,
                availability.roster_status,
                availability.report_status
            FROM core.game_depth_chart listing
            LEFT JOIN core.player_week_availability availability
              ON availability.season = listing.season AND availability.week = listing.week
             AND availability.team = listing.team AND availability.gsis_id = listing.gsis_id
            WHERE listing.formation = 'Offense' AND listing.depth_position = 'QB' AND listing.gsis_id IS NOT NULL
              AND {qb_listing_is_candidate}
            GROUP BY listing.game_id, listing.team, listing.gsis_id, availability.roster_status, availability.report_status
        ),
        projected_qb_by_game AS (
            SELECT
                game_id,
                team,
                arg_min(
                    gsis_id,
                    (
                        CASE
                            WHEN coalesce(report_status, '') IN ('Out', 'Doubtful') THEN 2
                            WHEN roster_status IS NOT NULL AND roster_status NOT IN ('ACT', 'INA') THEN 3
                            ELSE 1
                        END,
                        best_rank,
                        gsis_id
                    )
                ) AS projected_starting_qb_id
            FROM depth_chart_quarterbacks
            GROUP BY game_id, team
        ),
        team_week_injury_reports AS (
            SELECT season, week, team,
                   bool_or(report_status IN ('Out', 'Doubtful', 'Questionable')) AS has_game_statuses
            FROM core.player_week_availability
            GROUP BY season, week, team
        ),
        dropbacks_by_passer AS ({_DROPBACKS_BY_PASSER_SQL}),
        qb_played_history AS (
            SELECT
                pg.gsis_id,
                sched.kickoff_utc,
                pg.game_id,
                coalesce(passer.dropbacks, 0.0) AS dropbacks,
                CAST(coalesce(pg.attempts, 0) AS DOUBLE) AS attempts,
                CAST(coalesce(pg.sacks_suffered, 0) AS DOUBLE) AS sacks_suffered,
                CAST(coalesce(pg.passing_interceptions, 0) AS DOUBLE) AS interceptions,
                passer.qb_epa AS passing_epa,
                (sched.played_actual_qb_id = pg.gsis_id) AS was_starter
            FROM core.player_game pg
            JOIN team_games sched ON sched.game_id = pg.game_id AND sched.team = pg.team
            LEFT JOIN dropbacks_by_passer passer ON passer.game_id = pg.game_id AND passer.gsis_id = pg.gsis_id
            WHERE sched.is_played
              AND (pg.roster_position = 'QB' OR coalesce(pg.attempts, 0) > 0)
        ),
        qb_rolling AS (
            SELECT
                gsis_id,
                kickoff_utc,
                CAST(sum(CASE WHEN was_starter THEN 1 ELSE 0 END) OVER w16 AS INTEGER) AS prior_starts_l16,
                sum(passing_epa) OVER w8 / NULLIF(sum(CASE WHEN passing_epa IS NOT NULL THEN dropbacks ELSE 0 END) OVER w8, 0)
                    AS pass_epa_per_dropback_l8,
                sum(sacks_suffered) OVER w8 / NULLIF(sum(attempts + sacks_suffered) OVER w8, 0) AS sack_rate_l8,
                sum(interceptions) OVER w8 / NULLIF(sum(attempts) OVER w8, 0) AS interception_rate_l8
            FROM qb_played_history
            WINDOW
                w8 AS (PARTITION BY gsis_id ORDER BY kickoff_utc, game_id ROWS BETWEEN 7 PRECEDING AND CURRENT ROW),
                w16 AS (PARTITION BY gsis_id ORDER BY kickoff_utc, game_id ROWS BETWEEN 15 PRECEDING AND CURRENT ROW)
        ),
        offense_play_totals AS (
            SELECT
                pl.game_id,
                pl.posteam AS team,
                CAST(count(*) FILTER (WHERE pl.play_type IN ('pass', 'run')) AS DOUBLE) AS scrimmage_plays,
                CAST(count(*) FILTER (
                    WHERE pl.play_type = 'pass' AND pl.wp BETWEEN 0.20 AND 0.80 AND CAST(pl.qtr AS INTEGER) <= 3
                ) AS DOUBLE) AS neutral_pass_plays,
                CAST(count(*) FILTER (
                    WHERE pl.play_type IN ('pass', 'run') AND pl.wp BETWEEN 0.20 AND 0.80 AND CAST(pl.qtr AS INTEGER) <= 3
                ) AS DOUBLE) AS neutral_scrimmage_plays,
                sum(pl."pass" - pl.xpass ORDER BY pl.play_id) FILTER (WHERE pl.play_type IN ('pass', 'run'))
                    AS pass_over_expected,
                CAST(count(pl."pass" - pl.xpass) FILTER (WHERE pl.play_type IN ('pass', 'run')) AS DOUBLE)
                    AS pass_expected_plays,
                CAST(count(*) FILTER (WHERE {_QB_DROPBACK_SQL}) AS DOUBLE) AS dropbacks,
                sum(pl.qb_epa ORDER BY pl.play_id) FILTER (WHERE {_QB_DROPBACK_SQL}) AS dropback_qb_epa,
                CAST(count(*) FILTER (WHERE pl.play_type IN ('pass', 'run') AND pl.yardline_100 <= 20) AS DOUBLE) AS redzone_plays,
                CAST(count(*) FILTER (WHERE pl.play_type IN ('pass', 'run') AND pl.yardline_100 <= 5) AS DOUBLE) AS goalline_plays,
                CAST(count(*) FILTER (WHERE pl.play_type IN ('pass', 'run') AND pl.yardline_100 <= 20 AND coalesce(CAST(pl.touchdown AS INTEGER), 0) = 1) AS DOUBLE) AS redzone_tds,
                avg(pl.epa ORDER BY pl.play_id) FILTER (WHERE pl.play_type IN ('pass', 'run')) AS epa_per_play
            FROM core.play pl
            WHERE pl.season >= {_LOOKBACK_MIN_SEASON} AND pl.posteam IS NOT NULL AND {_NOT_A_TWO_POINT_TRY_SQL}
            GROUP BY pl.game_id, pl.posteam
        ),
        allowed_by_position AS (
            SELECT
                game_id,
                def_team,
                sum(draftkings_points ORDER BY gsis_id) FILTER (WHERE classic_position = 'QB') AS qb_draftkings_points_allowed,
                sum(draftkings_points ORDER BY gsis_id) FILTER (WHERE classic_position = 'RB') AS rb_draftkings_points_allowed,
                sum(rushing_yards) FILTER (WHERE classic_position = 'RB') AS rb_rushing_yards_allowed,
                sum(targets) FILTER (WHERE classic_position = 'RB') AS rb_targets_allowed,
                sum(draftkings_points ORDER BY gsis_id) FILTER (WHERE classic_position = 'WR') AS wr_draftkings_points_allowed,
                sum(targets) FILTER (WHERE classic_position = 'WR') AS wr_targets_allowed,
                sum(draftkings_points ORDER BY gsis_id) FILTER (WHERE classic_position = 'TE') AS te_draftkings_points_allowed,
                sum(targets) FILTER (WHERE classic_position = 'TE') AS te_targets_allowed
            FROM (
                SELECT
                    pg.game_id,
                    pg.opponent AS def_team,
                    pg.gsis_id,
                    {draftkings_offense_points_expr} AS draftkings_points,
                    CAST(coalesce(pg.rushing_yards, 0) AS DOUBLE) AS rushing_yards,
                    CAST(coalesce(pg.targets, 0) AS DOUBLE) AS targets,
                    coalesce(pg.roster_position, {skill_position_sql("pg.snap_count_position")}) AS classic_position
                FROM core.player_game pg
                WHERE pg.season >= {_LOOKBACK_MIN_SEASON}
            )
            GROUP BY game_id, def_team
        ),
        played_team_stats AS (
            SELECT
                sched.game_id,
                sched.team,
                sched.season,
                sched.kickoff_utc,
                sched.played_actual_qb_id,
                offense_plays.scrimmage_plays AS off_plays,
                offense_plays.neutral_pass_plays,
                offense_plays.neutral_scrimmage_plays,
                offense_plays.pass_over_expected,
                offense_plays.pass_expected_plays,
                offense_plays.dropbacks AS off_dropbacks,
                CAST(coalesce(team_stats.attempts, 0) + coalesce(team_stats.sacks_suffered, 0) AS DOUBLE) AS off_attempts_and_sacks,
                CAST(coalesce(team_stats.attempts, 0) AS DOUBLE) AS off_attempts,
                CAST(coalesce(team_stats.carries, 0) AS DOUBLE) AS off_carries,
                coalesce(offense_plays.redzone_plays, 0.0) AS off_redzone_plays,
                coalesce(offense_plays.goalline_plays, 0.0) AS off_goalline_plays,
                offense_plays.epa_per_play AS off_epa_per_play,
                offense_plays.dropback_qb_epa AS off_pass_epa_sum,
                team_stats.rushing_epa AS off_rush_epa_sum,
                CAST(team_stats.points_scored AS DOUBLE) AS off_points,
                CAST(coalesce(team_stats.sacks_suffered, 0) AS DOUBLE) AS off_sacks_suffered,
                CAST(coalesce(team_stats.passing_interceptions, 0) AS DOUBLE) AS off_interceptions,
                CAST(
                    coalesce(team_stats.passing_interceptions, 0) + coalesce(team_stats.sack_fumbles_lost, 0)
                    + coalesce(team_stats.rushing_fumbles_lost, 0) + coalesce(team_stats.receiving_fumbles_lost, 0) AS DOUBLE
                ) AS off_turnovers,
                {draftkings_dst_points_expr} AS def_draftkings_dst_points,
                CAST(team_stats.points_allowed_excluding_offense AS DOUBLE) AS def_points_allowed_excluding_offense,
                CAST(coalesce(team_stats.team_def_sacks, 0) AS DOUBLE) AS def_sacks,
                opponent_offense_plays.dropbacks AS opp_dropbacks_faced,
                CAST(coalesce(opponent_stats.attempts, 0) + coalesce(opponent_stats.sacks_suffered, 0) AS DOUBLE)
                    AS opp_attempts_and_sacks_faced,
                CAST(coalesce(team_stats.def_interceptions, 0) AS DOUBLE) AS def_interceptions,
                CAST(coalesce(team_stats.fumble_recovery_opp, 0) AS DOUBLE) AS def_fumble_recoveries,
                CAST(coalesce(team_stats.def_interceptions, 0) + coalesce(team_stats.fumble_recovery_opp, 0) AS DOUBLE)
                    AS def_takeaways,
                dk_dst_touchdowns_row(team_stats) + CAST(coalesce(team_stats.def_safeties, 0) AS DOUBLE)
                    AS def_td_and_safety_events,
                opponent_offense_plays.epa_per_play AS def_epa_per_play_allowed,
                opponent_offense_plays.dropback_qb_epa AS def_pass_epa_allowed_sum,
                opponent_stats.rushing_epa AS def_rush_epa_allowed_sum,
                CAST(coalesce(opponent_stats.carries, 0) AS DOUBLE) AS opp_carries_faced,
                opponent_offense_plays.redzone_tds AS def_redzone_tds_allowed,
                opponent_offense_plays.redzone_plays AS def_redzone_plays_faced,
                {allowed_def_selects}
            FROM team_games sched
            JOIN core.team_game team_stats
              ON team_stats.game_id = sched.game_id AND team_stats.team = sched.team
            LEFT JOIN core.team_game opponent_stats
              ON opponent_stats.game_id = sched.game_id AND opponent_stats.team = sched.opponent
            LEFT JOIN offense_play_totals offense_plays ON offense_plays.game_id = sched.game_id AND offense_plays.team = sched.team
            LEFT JOIN offense_play_totals opponent_offense_plays ON opponent_offense_plays.game_id = sched.game_id AND opponent_offense_plays.team = sched.opponent
            LEFT JOIN allowed_by_position allowed ON allowed.game_id = sched.game_id AND allowed.def_team = sched.team
            WHERE sched.is_played
        ),
        team_rolling_cross AS (
            SELECT
                team,
                kickoff_utc,
                played_actual_qb_id AS last_played_qb_id,
                CAST(count(*) OVER w3 AS INTEGER) AS off_prior_games_l3,
                CAST(count(*) OVER w8 AS INTEGER) AS off_prior_games_l8,
                {_rolling_window_selects(_TEAM_WINDOWED_STATS)}
            FROM played_team_stats
            WINDOW
                w3 AS (PARTITION BY team ORDER BY kickoff_utc, game_id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW),
                w8 AS (PARTITION BY team ORDER BY kickoff_utc, game_id ROWS BETWEEN 7 PRECEDING AND CURRENT ROW),
                w16 AS (PARTITION BY team ORDER BY kickoff_utc, game_id ROWS BETWEEN 15 PRECEDING AND CURRENT ROW)
        ),
        team_rolling_season AS (
            SELECT
                team,
                season,
                kickoff_utc,
                CAST(count(*) OVER ws AS INTEGER) AS off_prior_games_season,
                {_season_window_selects(_TEAM_WINDOWED_STATS)}
            FROM played_team_stats
            WINDOW ws AS (PARTITION BY team, season ORDER BY kickoff_utc, game_id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
        ),
        own_context AS (
            SELECT
                sched.game_id, sched.team, sched.opponent, sched.season, sched.week, sched.game_type,
                sched.kickoff_utc, sched.is_played, sched.is_designated_home, sched.is_neutral_site,
                sched.is_division_game, sched.roof_type, sched.surface, sched.team_rest_days,
                sched.opponent_rest_days, sched.rest_days_advantage, sched.is_short_week, sched.is_post_bye,
                sched.favored_by, sched.total_line, sched.team_implied_total, sched.opponent_implied_total,
                sched.team_vig_free_win_probability,
                CASE
                    WHEN sched.favored_by IS NULL AND sched.total_line IS NULL THEN CAST(NULL AS TIMESTAMPTZ)
                    ELSE coalesce(dfs_line.pre_ko_captured_at_utc, dfs_line.any_captured_at_utc, sched.kickoff_utc)
                END AS line_as_of_utc,
                coalesce(team_injury_report.has_game_statuses, false) AS injury_report_has_game_statuses,
                projected_qb.projected_starting_qb_id,
                CASE
                    WHEN projected_qb.projected_starting_qb_id IS NOT NULL AND rolling_windows.last_played_qb_id IS NOT NULL
                    THEN projected_qb.projected_starting_qb_id != rolling_windows.last_played_qb_id
                END AS is_projected_qb_change,
                coalesce(qb_history.prior_starts_l16, 0) AS projected_qb_prior_starts_l16,
                qb_history.pass_epa_per_dropback_l8 AS projected_qb_pass_epa_per_dropback_l8,
                qb_history.sack_rate_l8 AS projected_qb_sack_rate_l8,
                qb_history.interception_rate_l8 AS projected_qb_interception_rate_l8,
                coalesce(rolling_windows.off_prior_games_l3, 0) AS off_prior_games_l3,
                coalesce(rolling_windows.off_prior_games_l8, 0) AS off_prior_games_l8,
                coalesce(season_windows.off_prior_games_season, 0) AS off_prior_games_season,
                {_window_columns(_TEAM_WINDOWED_STATS, rolling="rolling_windows", season="season_windows")}
            FROM team_games sched
            LEFT JOIN dfs_game_lines dfs_line ON dfs_line.game_id = sched.game_id
            LEFT JOIN projected_qb_by_game projected_qb ON projected_qb.game_id = sched.game_id AND projected_qb.team = sched.team
            LEFT JOIN team_week_injury_reports team_injury_report
              ON team_injury_report.season = sched.season AND team_injury_report.week = sched.week
             AND team_injury_report.team = sched.team
            ASOF LEFT JOIN team_rolling_cross rolling_windows
              ON rolling_windows.team = sched.team AND rolling_windows.kickoff_utc < sched.kickoff_utc
            ASOF LEFT JOIN team_rolling_season season_windows
              ON season_windows.team = sched.team AND season_windows.season = sched.season
             AND season_windows.kickoff_utc < sched.kickoff_utc
            ASOF LEFT JOIN qb_rolling qb_history
              ON qb_history.gsis_id = projected_qb.projected_starting_qb_id AND qb_history.kickoff_utc < sched.kickoff_utc
            WHERE sched.season >= {STRICT_MIN_SEASON}
              AND (sched.is_played OR sched.game_id IN (SELECT game_id FROM rostered_games))
        )
        SELECT
            team_context.*,
            opponent_context.off_dropbacks_per_game_l8 AS opponent_off_dropbacks_per_game_l8,
            opponent_context.off_sack_rate_suffered_l8 AS opponent_off_sack_rate_suffered_l8,
            opponent_context.off_interception_rate_thrown_l8 AS opponent_off_interception_rate_thrown_l8,
            opponent_context.off_turnovers_per_game_l8 AS opponent_off_turnovers_per_game_l8,
            opponent_context.is_projected_qb_change AS opponent_is_projected_qb_change,
            opponent_context.projected_qb_sack_rate_l8 AS opponent_projected_qb_sack_rate_l8,
            opponent_context.projected_qb_interception_rate_l8 AS opponent_projected_qb_interception_rate_l8,
            CASE WHEN team_context.is_played THEN CAST(team_stats.team_def_sacks AS DOUBLE) END AS realized_dst_sacks,
            CASE WHEN team_context.is_played THEN CAST(team_stats.def_interceptions AS DOUBLE) END AS realized_dst_interceptions,
            CASE WHEN team_context.is_played THEN CAST(team_stats.fumble_recovery_opp AS DOUBLE) END AS realized_dst_fumble_recoveries,
            CASE WHEN team_context.is_played THEN CAST(team_stats.def_safeties AS DOUBLE) END AS realized_dst_safeties,
            CASE WHEN team_context.is_played THEN dk_dst_touchdowns_row(team_stats) END AS realized_dst_touchdowns,
            CASE WHEN team_context.is_played THEN CAST(coalesce(team_stats.def_punt_blocks, 0) + coalesce(team_stats.def_pat_blocks, 0) + coalesce(team_stats.def_fg_blocks, 0) AS DOUBLE) END AS realized_dst_blocked_kicks,
            CASE WHEN team_context.is_played THEN CAST(team_stats.def_2pt_made AS DOUBLE) END AS realized_dst_two_point_returns,
            CASE WHEN team_context.is_played THEN CAST(team_stats.points_allowed_excluding_offense AS DOUBLE) END AS realized_points_allowed_excluding_offense,
            CASE WHEN team_context.is_played THEN {draftkings_dst_points_expr} END AS realized_draftkings_dst_points
        FROM own_context team_context
        LEFT JOIN own_context opponent_context
          ON opponent_context.game_id = team_context.game_id AND opponent_context.team = team_context.opponent
        LEFT JOIN core.team_game team_stats
          ON team_context.is_played AND team_stats.game_id = team_context.game_id AND team_stats.team = team_context.team
        ORDER BY team_context.game_id, team_context.team
    """
    return _write_feature_parquet(connection, query, staged_features_dir / "team_game_features.parquet")


def _build_player_game_features_table(
    connection: duckdb.DuckDBPyConnection, core_dir: Path, staged_features_dir: Path
) -> int:
    _register_core_views(connection, core_dir)
    rules = load_draftkings_rules()
    register_draftkings_macros(connection)
    team_features_path = staged_features_dir / "team_game_features.parquet"

    draftkings_offense_points_expr = "dk_offense_points_row(pg)"
    passing_bonus_threshold = rules.offense.passing_300_yards_bonus.threshold
    rushing_bonus_threshold = rules.offense.rushing_100_yards_bonus.threshold
    receiving_bonus_threshold = rules.offense.receiving_100_yards_bonus.threshold

    listing_is_candidate = _depth_chart_listing_is_candidate_sql(
        listing="listing", season="team_game.season", week="team_game.week"
    )

    realized_pg_selects = ",\n            ".join(
        f"CASE WHEN c.is_played THEN CAST(coalesce(pg.{src}, {default}) AS DOUBLE) END AS realized_{out}"
        for src, out, default in (
            ("offense_snaps", "offense_snaps", "0"),
            ("offense_pct", "offense_snap_share", "0.0"),
            ("attempts", "pass_attempts", "0"),
            ("completions", "completions", "0"),
            ("passing_yards", "passing_yards", "0"),
            ("passing_tds", "passing_tds", "0"),
            ("passing_interceptions", "passing_interceptions", "0"),
            ("carries", "carries", "0"),
            ("rushing_yards", "rushing_yards", "0"),
            ("rushing_tds", "rushing_tds", "0"),
            ("targets", "targets", "0"),
            ("receptions", "receptions", "0"),
            ("receiving_yards", "receiving_yards", "0"),
            ("receiving_tds", "receiving_tds", "0"),
            ("fumbles_lost_total", "fumbles_lost_total", "0"),
        )
    )
    vacated_team_selects = ",\n                ".join(
        f"coalesce(sum(absent_contributor.contributor_{m}_l4 ORDER BY absent_contributor.absent_gsis_id) "
        f"FILTER (WHERE absent_contributor.absent_gsis_id != c.gsis_id), 0.0) AS team_vacated_{m}_l4"
        for m in ("target_share", "air_yards_share", "carry_share")
    )
    realized_bonus_selects = ",\n            ".join(
        f"CASE WHEN c.is_played THEN coalesce(pg.{col}, 0) >= {thresh} END AS realized_hit_{name}"
        for col, thresh, name in (
            ("passing_yards", passing_bonus_threshold, "300_passing_yards"),
            ("rushing_yards", rushing_bonus_threshold, "100_rushing_yards"),
            ("receiving_yards", receiving_bonus_threshold, "100_receiving_yards"),
        )
    )
    query = f"""
        WITH team_games AS ({_TEAM_GAMES_SQL}),
        roster_team_weeks AS ({_ROSTER_TEAM_WEEKS_SQL}),
        rostered_games AS ({_GAMES_WITH_BOTH_WEEKLY_ROSTERS_SQL}),
        rostered_team_games AS (
            SELECT *
            FROM team_games
            WHERE season >= {STRICT_MIN_SEASON} AND game_id IN (SELECT game_id FROM rostered_games)
        ),
        played_team_seq AS (
            SELECT
                game_id,
                team,
                season,
                kickoff_utc,
                row_number() OVER (PARTITION BY team, season ORDER BY kickoff_utc, game_id) AS team_played_seq
            FROM team_games
            WHERE is_played
        ),
        depth_chart_skill_players AS (
            SELECT
                listing.game_id,
                listing.team,
                listing.gsis_id,
                listing.source_kind AS depth_source_kind,
                listing.depth_rank AS slot_depth_rank,
                listing.depth_position = 'FB' AS is_listed_fullback,
                listing.full_name AS depth_chart_full_name,
                CASE
                    WHEN listing.depth_position = 'QB' THEN 'QB'
                    WHEN listing.depth_position IN ('RB', 'FB', 'HB') THEN 'RB'
                    WHEN listing.depth_position IN ('WR', 'LWR', 'RWR', 'SWR') THEN 'WR'
                    WHEN listing.depth_position = 'TE' THEN 'TE'
                END AS depth_chart_classic_position
            FROM core.game_depth_chart listing
            WHERE listing.formation = 'Offense'
              AND listing.depth_position IN ('QB', 'RB', 'FB', 'HB', 'WR', 'LWR', 'RWR', 'SWR', 'TE')
              AND listing.gsis_id IS NOT NULL
            QUALIFY row_number() OVER (
                PARTITION BY listing.game_id, listing.team, listing.gsis_id
                ORDER BY listing.depth_rank, listing.pos_slot, listing.depth_position
            ) = 1
        ),
        candidate_keys AS (
            SELECT team_game.game_id, team_game.team, availability.gsis_id
            FROM rostered_team_games team_game
            JOIN roster_team_weeks roster_size
              ON roster_size.season = team_game.season AND roster_size.week = team_game.week AND roster_size.team = team_game.team
            JOIN core.player_week_availability availability
              ON availability.season = team_game.season AND availability.week = team_game.week AND availability.team = team_game.team
            WHERE roster_size.active_roster_size < {_PRESEASON_ACTIVE_ROSTER_SIZE}
              AND availability.roster_position IN ('QB', 'RB', 'WR', 'TE')
              AND availability.roster_status IN ('ACT', 'INA')
            UNION
            SELECT team_game.game_id, team_game.team, listing.gsis_id
            FROM rostered_team_games team_game
            JOIN depth_chart_skill_players listing
              ON listing.game_id = team_game.game_id AND listing.team = team_game.team
            LEFT JOIN core.player_week_availability availability
              ON availability.season = team_game.season AND availability.week = team_game.week
             AND availability.team = team_game.team AND availability.gsis_id = listing.gsis_id
            WHERE {listing_is_candidate}
        ),
        candidates_raw AS (
            SELECT
                team_game.game_id, team_game.season, team_game.week, team_game.game_type, team_game.gameday,
                team_game.kickoff_utc, team_game.team, team_game.opponent, team_game.is_played, ck.gsis_id,
                coalesce(
                    CASE WHEN availability.roster_position IN ('QB', 'RB', 'WR', 'TE') THEN availability.roster_position END,
                    listing.depth_chart_classic_position
                ) AS classic_position,
                coalesce(availability.roster_status IN ('ACT', 'INA'), false) AS on_active_roster,
                availability.report_status, availability.practice_status,
                coalesce(availability.practice_primary_injury = 'Not injury related - resting player', false) AS is_resting_veteran,
                listing.depth_source_kind, listing.slot_depth_rank,
                coalesce(listing.is_listed_fullback, false) AS is_listed_fullback, listing.depth_chart_full_name
            FROM candidate_keys ck
            JOIN team_games team_game ON team_game.game_id = ck.game_id AND team_game.team = ck.team
            LEFT JOIN core.player_week_availability availability
              ON availability.season = team_game.season AND availability.week = team_game.week
             AND availability.team = team_game.team AND availability.gsis_id = ck.gsis_id
            LEFT JOIN depth_chart_skill_players listing
              ON listing.game_id = ck.game_id AND listing.team = ck.team AND listing.gsis_id = ck.gsis_id
        ),
        redzone_player_plays AS (
            SELECT game_id, gsis_id,
                   sum(redzone_pass_attempts) AS redzone_pass_attempts, sum(inside_10_pass_attempts) AS inside_10_pass_attempts,
                   sum(redzone_carries) AS redzone_carries, sum(goalline_carries) AS goalline_carries,
                   sum(redzone_targets) AS redzone_targets, sum(inside_10_targets) AS inside_10_targets
            FROM (
                SELECT pl.game_id, pl.passer_player_id AS gsis_id,
                       CAST(count(*) FILTER (WHERE pl.yardline_100 <= 20) AS DOUBLE) AS redzone_pass_attempts,
                       CAST(count(*) FILTER (WHERE pl.yardline_100 <= 10) AS DOUBLE) AS inside_10_pass_attempts,
                       0.0 AS redzone_carries, 0.0 AS goalline_carries, 0.0 AS redzone_targets, 0.0 AS inside_10_targets
                FROM core.play pl
                WHERE pl.season >= {_LOOKBACK_MIN_SEASON} AND {_PASS_OPPORTUNITY_SQL} AND pl.passer_player_id IS NOT NULL
                GROUP BY pl.game_id, pl.passer_player_id
                UNION ALL
                SELECT pl.game_id, pl.rusher_player_id AS gsis_id, 0.0, 0.0,
                       CAST(count(*) FILTER (WHERE pl.yardline_100 <= 20) AS DOUBLE),
                       CAST(count(*) FILTER (WHERE pl.yardline_100 <= 5) AS DOUBLE), 0.0, 0.0
                FROM core.play pl
                WHERE pl.season >= {_LOOKBACK_MIN_SEASON} AND {_RUSH_OPPORTUNITY_SQL} AND pl.rusher_player_id IS NOT NULL
                GROUP BY pl.game_id, pl.rusher_player_id
                UNION ALL
                SELECT pl.game_id, pl.receiver_player_id AS gsis_id, 0.0, 0.0, 0.0, 0.0,
                       CAST(count(*) FILTER (WHERE pl.yardline_100 <= 20) AS DOUBLE),
                       CAST(count(*) FILTER (WHERE pl.yardline_100 <= 10) AS DOUBLE)
                FROM core.play pl
                WHERE pl.season >= {_LOOKBACK_MIN_SEASON} AND {_PASS_OPPORTUNITY_SQL} AND pl.receiver_player_id IS NOT NULL
                GROUP BY pl.game_id, pl.receiver_player_id
            )
            GROUP BY game_id, gsis_id
        ),
        redzone_team_plays AS (
            SELECT
                pl.game_id,
                pl.posteam AS team,
                CAST(count(*) FILTER (
                    WHERE pl.yardline_100 <= 20 AND (({_PASS_OPPORTUNITY_SQL}) OR ({_RUSH_OPPORTUNITY_SQL}))
                ) AS DOUBLE) AS team_redzone_opportunities
            FROM core.play pl
            WHERE pl.season >= {_LOOKBACK_MIN_SEASON} AND pl.posteam IS NOT NULL
            GROUP BY pl.game_id, pl.posteam
        ),
        dropbacks_by_passer AS ({_DROPBACKS_BY_PASSER_SQL}),
        player_played_stats AS (
            SELECT
                pg.game_id,
                pg.gsis_id,
                pg.team,
                CAST(pg.season AS INTEGER) AS season,
                team_game.kickoff_utc,
                team_seq.team_played_seq,
                CASE
                    WHEN pg.roster_position IN ('QB', 'RB', 'WR', 'TE') THEN pg.roster_position
                    WHEN listing.depth_chart_classic_position IS NOT NULL THEN listing.depth_chart_classic_position
                    ELSE {skill_position_sql("pg.snap_count_position")}
                END AS played_classic_position,
                row_number() OVER (PARTITION BY pg.gsis_id ORDER BY team_game.kickoff_utc, pg.game_id) AS player_game_seq,
                CAST(coalesce(pg.offense_snaps, 0) AS DOUBLE) AS offense_snaps,
                CAST(coalesce(pg.offense_pct, 0.0) AS DOUBLE) AS offense_snap_share,
                CAST(coalesce(pg.attempts, 0) AS DOUBLE) AS pass_attempts,
                CAST(coalesce(pg.completions, 0) AS DOUBLE) AS completions,
                coalesce(passer.dropbacks, 0.0) AS dropbacks,
                CAST(coalesce(pg.passing_yards, 0) AS DOUBLE) AS passing_yards,
                CAST(coalesce(pg.passing_tds, 0) AS DOUBLE) AS passing_tds,
                CAST(coalesce(pg.passing_interceptions, 0) AS DOUBLE) AS passing_interceptions,
                coalesce(CAST(pg.passing_air_yards AS DOUBLE), 0.0) AS passing_air_yards,
                passer.qb_epa AS passing_epa,
                pg.passing_cpoe AS passing_cpoe,
                CAST(coalesce(pg.carries, 0) AS DOUBLE) AS carries,
                CAST(coalesce(pg.carries, 0) AS DOUBLE) / NULLIF(CAST(team_stats.carries AS DOUBLE), 0.0) AS team_carry_share,
                CAST(coalesce(pg.rushing_yards, 0) AS DOUBLE) AS rushing_yards,
                CAST(coalesce(pg.rushing_tds, 0) AS DOUBLE) AS rushing_tds,
                pg.rushing_epa AS rushing_epa,
                CAST(coalesce(pg.targets, 0) AS DOUBLE) AS targets,
                CAST(pg.target_share AS DOUBLE) AS target_share,
                CAST(coalesce(pg.receptions, 0) AS DOUBLE) AS receptions,
                CAST(coalesce(pg.receiving_yards, 0) AS DOUBLE) AS receiving_yards,
                CAST(pg.air_yards_share AS DOUBLE) AS air_yards_share,
                CAST(pg.wopr AS DOUBLE) AS weighted_opportunity_rating,
                CAST(coalesce(pg.receiving_tds, 0) AS DOUBLE) AS receiving_tds,
                pg.receiving_epa AS receiving_epa,
                coalesce(redzone_player.redzone_pass_attempts, 0.0) AS redzone_pass_attempts,
                coalesce(redzone_player.inside_10_pass_attempts, 0.0) AS inside_10_pass_attempts,
                coalesce(redzone_player.redzone_carries, 0.0) AS redzone_carries,
                coalesce(redzone_player.goalline_carries, 0.0) AS goalline_carries,
                coalesce(redzone_player.redzone_targets, 0.0) AS redzone_targets,
                coalesce(redzone_player.inside_10_targets, 0.0) AS inside_10_targets,
                coalesce(redzone_player.redzone_carries, 0.0) + coalesce(redzone_player.redzone_targets, 0.0) AS redzone_opportunities,
                coalesce(redzone_team.team_redzone_opportunities, 0.0) AS team_redzone_opportunities,
                CAST(pg.expected_total_fantasy_points AS DOUBLE) AS expected_total_fantasy_points,
                CAST(pg.expected_receptions AS DOUBLE) AS expected_receptions,
                CAST(pg.expected_total_touchdown AS DOUBLE) AS expected_total_touchdown,
                CAST(pg.total_fantasy_points_over_expected AS DOUBLE) AS fantasy_points_over_expected,
                pg.ngs_pass_aggressiveness AS ngs_passing_aggressiveness,
                pg.ngs_rush_ryoe_per_att AS ngs_rushing_yards_over_expected_per_carry,
                pg.ngs_rec_avg_separation AS ngs_receiving_separation_yards,
                pg.ngs_rec_avg_yac_above_expectation AS ngs_yards_after_catch_over_expected,
                pg.pfr_pass_times_pressured_pct AS pfr_passing_pressure_rate,
                pg.pfr_rush_yards_after_contact_avg AS pfr_rushing_yards_after_contact_per_carry,
                pg.pfr_rec_drop_pct AS pfr_receiving_drop_rate,
                {draftkings_offense_points_expr} AS draftkings_offense_points,
                CASE WHEN coalesce(pg.passing_yards, 0) >= {passing_bonus_threshold} THEN 1.0 ELSE 0.0 END AS hit_300_passing_yards,
                CASE WHEN coalesce(pg.rushing_yards, 0) >= {rushing_bonus_threshold} THEN 1.0 ELSE 0.0 END AS hit_100_rushing_yards,
                CASE WHEN coalesce(pg.receiving_yards, 0) >= {receiving_bonus_threshold} THEN 1.0 ELSE 0.0 END
                    AS hit_100_receiving_yards
            FROM core.player_game pg
            JOIN team_games team_game ON team_game.game_id = pg.game_id AND team_game.team = pg.team
            JOIN played_team_seq team_seq ON team_seq.game_id = pg.game_id AND team_seq.team = pg.team
            LEFT JOIN core.team_game team_stats ON team_stats.game_id = pg.game_id AND team_stats.team = pg.team
            LEFT JOIN redzone_player_plays redzone_player ON redzone_player.game_id = pg.game_id AND redzone_player.gsis_id = pg.gsis_id
            LEFT JOIN redzone_team_plays redzone_team ON redzone_team.game_id = pg.game_id AND redzone_team.team = pg.team
            LEFT JOIN dropbacks_by_passer passer ON passer.game_id = pg.game_id AND passer.gsis_id = pg.gsis_id
            LEFT JOIN depth_chart_skill_players listing
              ON listing.game_id = pg.game_id AND listing.team = pg.team AND listing.gsis_id = pg.gsis_id
            WHERE team_game.is_played AND ({_OFFENSIVE_GAME_SQL})
        ),
        player_rolling_cross AS (
            SELECT
                gsis_id,
                kickoff_utc,
                team AS last_played_team,
                season AS last_played_season,
                team_played_seq AS last_played_team_seq,
                CAST(count(*) OVER w3 AS INTEGER) AS prior_offense_games_l3,
                CAST(count(*) OVER w8 AS INTEGER) AS prior_offense_games_l8,
                {_rolling_window_selects(_PLAYER_WINDOWED_STATS)}
            FROM player_played_stats
            WINDOW
                w3 AS (PARTITION BY gsis_id ORDER BY kickoff_utc, game_id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW),
                w8 AS (PARTITION BY gsis_id ORDER BY kickoff_utc, game_id ROWS BETWEEN 7 PRECEDING AND CURRENT ROW),
                w16 AS (PARTITION BY gsis_id ORDER BY kickoff_utc, game_id ROWS BETWEEN 15 PRECEDING AND CURRENT ROW)
        ),
        candidates_one_per_game AS (
            SELECT c.*, rolling_windows.offense_snap_share_l8 AS prior_offense_snap_share_l8
            FROM candidates_raw c
            ASOF LEFT JOIN player_rolling_cross rolling_windows
              ON rolling_windows.gsis_id = c.gsis_id AND rolling_windows.kickoff_utc < c.kickoff_utc
        ),
        candidates AS (
            SELECT
                c.*,
                CAST(row_number() OVER position_order AS INTEGER) AS position_order_rank,
                CAST(count(*) FILTER (
                    WHERE coalesce(c.report_status, '') IN ('Out', 'Doubtful')
                ) OVER (position_order ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) > 0 AS BOOLEAN)
                    AS higher_ranked_teammate_out_or_doubtful
            FROM candidates_one_per_game c
            WINDOW position_order AS (
                PARTITION BY c.game_id, c.team, c.classic_position
                ORDER BY coalesce(c.slot_depth_rank, 99), c.is_listed_fullback, c.prior_offense_snap_share_l8 DESC NULLS LAST, c.gsis_id
            )
        ),
        candidate_played_outcomes AS (
            SELECT
                c.gsis_id,
                c.kickoff_utc,
                c.game_id,
                ({_OFFENSIVE_GAME_SQL}) AS played_offense
            FROM candidates c
            JOIN team_games team_game ON team_game.game_id = c.game_id AND team_game.team = c.team
            LEFT JOIN core.player_game pg
              ON pg.game_id = c.game_id AND pg.gsis_id = c.gsis_id
            WHERE team_game.is_played
        ),
        candidate_offense_rolling AS (
            SELECT
                gsis_id,
                kickoff_utc,
                avg(CASE WHEN played_offense THEN 1.0 ELSE 0.0 END) OVER (
                    PARTITION BY gsis_id ORDER BY kickoff_utc, game_id ROWS BETWEEN 7 PRECEDING AND CURRENT ROW
                ) AS prior_candidate_played_offense_rate_l8
            FROM candidate_played_outcomes
        ),
        player_rolling_season AS (
            SELECT
                gsis_id,
                season,
                kickoff_utc,
                CAST(count(*) OVER ws AS INTEGER) AS prior_offense_games_season,
                {_season_window_selects(_PLAYER_WINDOWED_STATS)}
            FROM player_played_stats
            WINDOW ws AS (PARTITION BY gsis_id, season ORDER BY kickoff_utc, game_id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
        ),
        target_team_prior_seq AS (
            SELECT team_game.game_id, team_game.team, team_game.season, team_game.week, team_game.kickoff_utc,
                   team_seq.team_played_seq AS last_team_seq
            FROM rostered_team_games team_game
            ASOF LEFT JOIN played_team_seq team_seq
              ON team_seq.team = team_game.team AND team_seq.season = team_game.season
             AND team_seq.kickoff_utc < team_game.kickoff_utc
        ),
        prior_l4_contributors AS (
            SELECT target_game.game_id AS target_game_id, target_game.team, target_game.season, target_game.week,
                   contributor.gsis_id, max(contributor.played_classic_position) AS contributor_position,
                   sum(coalesce(contributor.target_share, 0.0) ORDER BY contributor.team_played_seq) / least(target_game.last_team_seq, 4) AS contributor_target_share_l4,
                   sum(coalesce(contributor.air_yards_share, 0.0) ORDER BY contributor.team_played_seq) / least(target_game.last_team_seq, 4) AS contributor_air_yards_share_l4,
                   sum(coalesce(contributor.team_carry_share, 0.0) ORDER BY contributor.team_played_seq) / least(target_game.last_team_seq, 4) AS contributor_carry_share_l4,
                   sum(coalesce(contributor.offense_snap_share, 0.0) ORDER BY contributor.team_played_seq) / least(target_game.last_team_seq, 4) AS contributor_offense_snap_share_l4
            FROM target_team_prior_seq target_game
            JOIN player_played_stats contributor
              ON contributor.team = target_game.team AND contributor.season = target_game.season
             AND contributor.team_played_seq BETWEEN target_game.last_team_seq - 3 AND target_game.last_team_seq
            WHERE target_game.last_team_seq IS NOT NULL
            GROUP BY target_game.game_id, target_game.team, target_game.season, target_game.week,
                     target_game.last_team_seq, contributor.gsis_id
        ),
        absent_l4_contributors AS (
            SELECT contributor.target_game_id AS game_id, contributor.team, contributor.gsis_id AS absent_gsis_id,
                   contributor.contributor_position, contributor.contributor_target_share_l4,
                   contributor.contributor_air_yards_share_l4, contributor.contributor_carry_share_l4,
                   contributor.contributor_offense_snap_share_l4
            FROM prior_l4_contributors contributor
            LEFT JOIN core.player_week_availability availability
              ON availability.season = contributor.season AND availability.week = contributor.week
             AND availability.team = contributor.team AND availability.gsis_id = contributor.gsis_id
            WHERE availability.gsis_id IS NULL
               OR coalesce(availability.report_status, '') IN ('Out', 'Doubtful')
               OR availability.roster_status NOT IN ('ACT', 'INA')
        ),
        position_snap_totals AS (
            SELECT
                target_game_id AS game_id,
                team,
                contributor_position,
                sum(contributor_offense_snap_share_l4 ORDER BY gsis_id) AS position_offense_snap_share_l4
            FROM prior_l4_contributors
            WHERE contributor_position IS NOT NULL
            GROUP BY target_game_id, team, contributor_position
        ),
        vacated_by_candidate AS (
            SELECT
                c.game_id,
                c.gsis_id,
                {vacated_team_selects},
                coalesce(sum(absent_contributor.contributor_offense_snap_share_l4 ORDER BY absent_contributor.absent_gsis_id)
                    FILTER (
                        WHERE absent_contributor.absent_gsis_id != c.gsis_id
                          AND absent_contributor.contributor_position = c.classic_position
                    ) / NULLIF(max(position_snaps.position_offense_snap_share_l4), 0), 0.0) AS same_position_vacated_snap_share_l4
            FROM candidates c
            LEFT JOIN absent_l4_contributors absent_contributor
              ON absent_contributor.game_id = c.game_id AND absent_contributor.team = c.team
            LEFT JOIN position_snap_totals position_snaps
              ON position_snaps.game_id = c.game_id AND position_snaps.team = c.team
             AND position_snaps.contributor_position = c.classic_position
            GROUP BY c.game_id, c.gsis_id
        )
        SELECT
            c.game_id,
            c.gsis_id,
            coalesce(p.full_name, c.depth_chart_full_name) AS full_name,
            c.season,
            c.week,
            c.game_type,
            c.kickoff_utc,
            c.team,
            c.opponent,
            c.is_played,
            c.classic_position,
            round(date_diff('day', p.birth_date, c.gameday) / 365.25, 2) AS age_years,
            CASE WHEN p.rookie_season IS NOT NULL THEN greatest(c.season - p.rookie_season, 0) END AS seasons_since_rookie,
            p.draft_round AS draft_round,
            p.draft_pick AS draft_pick,
            c.on_active_roster,
            c.report_status,
            c.practice_status,
            c.is_resting_veteran,
            team_row.injury_report_has_game_statuses,
            c.depth_source_kind,
            c.position_order_rank,
            c.slot_depth_rank IS NOT NULL
                AND c.position_order_rank <= {_listed_starters_at_position_sql("c.classic_position")}
                AS is_listed_starter,
            coalesce(team_row.projected_starting_qb_id = c.gsis_id, false) AS is_projected_starting_qb,
            c.higher_ranked_teammate_out_or_doubtful,
            CASE
                WHEN rolling_windows.last_played_team = c.team AND target_game.last_team_seq IS NOT NULL
                 AND rolling_windows.last_played_season = c.season
                 AND rolling_windows.last_played_team_seq IS NOT NULL
                THEN CAST(greatest(target_game.last_team_seq - rolling_windows.last_played_team_seq, 0) AS INTEGER)
                WHEN rolling_windows.last_played_team = c.team AND target_game.last_team_seq IS NOT NULL
                 AND rolling_windows.last_played_season < c.season
                THEN CAST(target_game.last_team_seq AS INTEGER)
                ELSE 0
            END AS consecutive_team_games_missed,
            coalesce(vacated.team_vacated_target_share_l4, 0.0) AS team_vacated_target_share_l4,
            coalesce(vacated.team_vacated_air_yards_share_l4, 0.0) AS team_vacated_air_yards_share_l4,
            coalesce(vacated.team_vacated_carry_share_l4, 0.0) AS team_vacated_carry_share_l4,
            coalesce(vacated.same_position_vacated_snap_share_l4, 0.0) AS same_position_vacated_snap_share_l4,
            coalesce(rolling_windows.prior_offense_games_l3, 0) AS prior_offense_games_l3,
            coalesce(rolling_windows.prior_offense_games_l8, 0) AS prior_offense_games_l8,
            coalesce(season_windows.prior_offense_games_season, 0) AS prior_offense_games_season,
            offense_rate.prior_candidate_played_offense_rate_l8,
            {_window_columns(_PLAYER_WINDOWED_STATS, rolling="rolling_windows", season="season_windows")},
            team_row.is_designated_home, team_row.is_neutral_site, team_row.is_division_game, team_row.roof_type,
            team_row.surface, team_row.team_rest_days, team_row.rest_days_advantage, team_row.favored_by,
            team_row.total_line, team_row.team_implied_total, team_row.opponent_implied_total,
            team_row.team_vig_free_win_probability, team_row.is_projected_qb_change,
            team_row.projected_qb_pass_epa_per_dropback_l8,
            team_row.off_plays_per_game_l8 AS team_off_plays_per_game_l8,
            team_row.off_neutral_pass_rate_l8 AS team_off_neutral_pass_rate_l8,
            team_row.off_pass_epa_per_dropback_l8 AS team_off_pass_epa_per_dropback_l8,
            opponent_row.def_epa_per_play_allowed_l8 AS opponent_def_epa_per_play_allowed_l8,
            opponent_row.def_pass_epa_allowed_per_dropback_l8 AS opponent_def_pass_epa_allowed_per_dropback_l8,
            opponent_row.def_rush_epa_allowed_per_carry_l8 AS opponent_def_rush_epa_allowed_per_carry_l8,
            opponent_row.def_sack_rate_forced_l8 AS opponent_def_sack_rate_forced_l8,
            CASE c.classic_position
                WHEN 'QB' THEN opponent_row.def_qb_draftkings_points_allowed_per_game_l8
                WHEN 'RB' THEN opponent_row.def_rb_draftkings_points_allowed_per_game_l8
                WHEN 'WR' THEN opponent_row.def_wr_draftkings_points_allowed_per_game_l8
                WHEN 'TE' THEN opponent_row.def_te_draftkings_points_allowed_per_game_l8
            END AS opponent_def_same_position_draftkings_points_allowed_per_game_l8,
            CASE c.classic_position
                WHEN 'RB' THEN opponent_row.def_rb_targets_allowed_per_game_l8
                WHEN 'WR' THEN opponent_row.def_wr_targets_allowed_per_game_l8
                WHEN 'TE' THEN opponent_row.def_te_targets_allowed_per_game_l8
            END AS opponent_def_same_position_targets_allowed_per_game_l8,
            opponent_row.def_rb_rushing_yards_allowed_per_game_l8 AS opponent_def_rb_rushing_yards_allowed_per_game_l8,
            CASE WHEN c.is_played THEN (pg.gsis_id IS NOT NULL) END AS in_player_game,
            CASE WHEN c.is_played THEN (coalesce(pg.offense_snaps, 0) > 0) END AS realized_played_offense_snap,
            {realized_pg_selects},
            CASE WHEN c.is_played THEN CAST(coalesce(pg.passing_2pt_conversions, 0) + coalesce(pg.rushing_2pt_conversions, 0) + coalesce(pg.receiving_2pt_conversions, 0) AS DOUBLE) END AS realized_two_point_conversions,
            CASE WHEN c.is_played THEN CAST(coalesce(pg.special_teams_tds, 0) + coalesce(pg.offensive_fumble_recovery_tds, 0) AS DOUBLE) END AS realized_return_and_offensive_fumble_recovery_tds,
            {realized_bonus_selects},
            CASE WHEN c.is_played THEN {draftkings_offense_points_expr} END AS realized_draftkings_offense_points
        FROM candidates c
        LEFT JOIN core.player p ON p.gsis_id = c.gsis_id
        LEFT JOIN read_parquet('{sql_path(team_features_path)}') team_row
          ON team_row.game_id = c.game_id AND team_row.team = c.team
        LEFT JOIN read_parquet('{sql_path(team_features_path)}') opponent_row
          ON opponent_row.game_id = c.game_id AND opponent_row.team = c.opponent
        LEFT JOIN target_team_prior_seq target_game
          ON target_game.game_id = c.game_id AND target_game.team = c.team
        ASOF LEFT JOIN player_rolling_cross rolling_windows
          ON rolling_windows.gsis_id = c.gsis_id AND rolling_windows.kickoff_utc < c.kickoff_utc
        ASOF LEFT JOIN player_rolling_season season_windows
          ON season_windows.gsis_id = c.gsis_id AND season_windows.season = c.season AND season_windows.kickoff_utc < c.kickoff_utc
        ASOF LEFT JOIN candidate_offense_rolling offense_rate
          ON offense_rate.gsis_id = c.gsis_id AND offense_rate.kickoff_utc < c.kickoff_utc
        LEFT JOIN vacated_by_candidate vacated
          ON vacated.game_id = c.game_id AND vacated.gsis_id = c.gsis_id
        LEFT JOIN core.player_game pg
          ON c.is_played AND pg.game_id = c.game_id AND pg.gsis_id = c.gsis_id
        ORDER BY c.game_id, c.gsis_id
    """
    return _write_feature_parquet(connection, query, staged_features_dir / "player_game_features.parquet")


_FORBIDDEN_FEATURE_COLUMNS = frozenset({"career_position", "latest_team", "years_of_experience"})
_UNPLAYED_TEAM_GAMES_SQL = "\n                    UNION ALL".join(
    f"""
                    SELECT game_id, season, week, kickoff_utc, {side}_team AS team
                    FROM core.game
                    WHERE season >= {STRICT_MIN_SEASON} AND home_score IS NULL"""
    for side in ("home", "away")
)
_GAME_COLUMNS_KNOWN_ONLY_AFTER_KICKOFF = (
    "home_score",
    "away_score",
    "result",
    "total",
    "overtime",
    "box_scores_add_up",
    "temp",
    "wind",
    "referee",
    "home_qb_id",
    "away_qb_id",
    "home_qb_name",
    "away_qb_name",
)
_GAME_BETTING_LINE_COLUMNS = (
    "spread_line",
    "total_line",
    "home_implied_total",
    "away_implied_total",
    "home_moneyline",
    "away_moneyline",
    "home_vig_free_win_probability",
    "away_vig_free_win_probability",
    "home_spread_odds",
    "away_spread_odds",
    "over_odds",
    "under_odds",
)
# A week whose depth charts still list a player who had joined another team (docs/DATA_VERIFICATION.md 3.4).
_WEEKS_REBUILT_BEFORE_KICKOFF = ((2016, 9),)
_PLAYER_COLUMNS_KEPT_FOR_A_CAREER = frozenset(
    {
        "gsis_id",
        "full_name",
        "common_first_name",
        "first_name",
        "last_name",
        "short_name",
        "football_name",
        "suffix",
        "esb_id",
        "nfl_id",
        "pfr_id",
        "pff_id",
        "otc_id",
        "espn_id",
        "smart_id",
        "sleeper_id",
        "yahoo_id",
        "birth_date",
        "college_name",
        "college_conference",
        "rookie_season",
        "draft_year",
        "draft_round",
        "draft_pick",
        "draft_team",
    }
)
_PLAYER_GAME_LABELS_OF_TODAY = ("career_position", "position_group", "headshot_url")
_OUTCOME_COLUMNS = frozenset({"is_played", "in_player_game"})
_COLUMNS_FILLED_BY_THE_WEEKS_INJURY_REPORTS = frozenset({"report_status", "practice_status"})
_BETTING_LINE_COLUMNS = frozenset(
    {
        "favored_by",
        "total_line",
        "team_implied_total",
        "opponent_implied_total",
        "team_vig_free_win_probability",
        "line_as_of_utc",
    }
)
_LINES_SOME_NEXT_GAME_LISTS = frozenset({"favored_by", "total_line"})
_COLUMNS_FILLED_ONLY_FOR_CANDIDATES_ON_THE_CHART = frozenset({"depth_source_kind"})
_FEWEST_NEXT_GAMES_JUDGED = 18
_PER_GAME_COLUMNS_WITHOUT_A_STEADY_LEAGUE_MEAN = frozenset(
    {
        "def_draftkings_dst_points_per_game_l3",
        "def_draftkings_dst_points_per_game_l8",
        "def_draftkings_dst_points_per_game_season",
        "def_fumble_recoveries_per_game_l3",
        "def_fumble_recoveries_per_game_l8",
        "def_fumble_recoveries_per_game_season",
        "def_interceptions_per_game_l3",
        "def_interceptions_per_game_l8",
        "def_interceptions_per_game_season",
        "def_sacks_per_game_l3",
        "def_sacks_per_game_season",
        "def_takeaways_per_game_l3",
        "def_takeaways_per_game_season",
        "def_td_and_safety_events_per_game_l16",
        "def_te_draftkings_points_allowed_per_game_season",
        "off_goalline_plays_per_game_l3",
        "off_goalline_plays_per_game_l8",
        "off_goalline_plays_per_game_season",
        "off_redzone_plays_per_game_season",
        "off_turnovers_per_game_l3",
        "off_turnovers_per_game_season",
    }
)
_LEAGUE_MEAN_BAND_FLOOR = 0.75
_SEASON_WINDOW_GAMES_HELD_TO_THE_BAND = 3
_LEAST_SHARE_OF_LISTED_STARTERS_AMONG_THE_SNAP_LEADERS = {"QB": 0.80, "RB": 0.60, "WR": 0.75, "TE": 0.65}
_WORDS_OF_A_FRACTION = ("rate", "share", "probability")
_WORDS_OF_A_RATE_LESS_ITS_EXPECTED_RATE = "rate_over_expected"
_WORDS_OF_A_SHARE_OF_AIR_YARDS = "air_yards_share"
_ROUNDING_ALLOWED_PAST_A_RANGE = 1e-9


class _SourceCount(NamedTuple):
    count: str
    average: str
    first_season: int | None = None


_SOURCE_COUNTS = (
    _SourceCount("prior_games_with_expected_fantasy_points_l8", "expected_total_fantasy_points_l8"),
    _SourceCount("prior_games_with_ngs_passing_l8", "ngs_passing_aggressiveness_l8"),
    _SourceCount("prior_games_with_ngs_rushing_l8", "ngs_rushing_yards_over_expected_per_carry_l8", 2018),
    _SourceCount("prior_games_with_ngs_receiving_l8", "ngs_receiving_separation_yards_l8"),
    _SourceCount("prior_games_with_pfr_passing_l8", "pfr_passing_pressure_rate_l8", 2018),
    _SourceCount("prior_games_with_pfr_rushing_l8", "pfr_rushing_yards_after_contact_per_carry_l8", 2018),
    _SourceCount("prior_games_with_pfr_receiving_l8", "pfr_receiving_drop_rate_l8", 2018),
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
    if any(_name_has_words(column, word) for word in _WORDS_OF_A_FRACTION):
        return (0.0, 1.0)
    return None


def _float_columns_and_their_ranges_sql(table_name: str, table_path: str, column_types: dict[str, str]) -> str:
    columns = [column for column, column_type in column_types.items() if column_type in ("FLOAT", "DOUBLE")]
    names = [quote_name(column) for column in columns]
    ranges = [_range_its_name_gives(column) for column in columns]
    return f"""
        SELECT '{table_name}' AS table_name,
               unnest([{", ".join(f"'{column}'" for column in columns)}]) AS column_name,
               unnest([{", ".join("NULL" if allowed is None else str(allowed[0]) for allowed in ranges)}]::DOUBLE[])
                   AS lowest_allowed,
               unnest([{", ".join("NULL" if allowed is None else str(allowed[1]) for allowed in ranges)}]::DOUBLE[])
                   AS highest_allowed,
               unnest(values_not_finite) AS values_not_finite,
               unnest(lowest_values) AS lowest_value,
               unnest(highest_values) AS highest_value
        FROM (
            SELECT [{", ".join(f"count_if(NOT isfinite({name}))" for name in names)}] AS values_not_finite,
                   [{", ".join(f"min({name})" for name in names)}] AS lowest_values,
                   [{", ".join(f"max({name})" for name in names)}] AS highest_values
            FROM read_parquet('{table_path}')
        )"""


def _next_games_sql(team_features: str) -> str:
    return f"""
            SELECT game_id, team, season, week
            FROM read_parquet('{team_features}')
            WHERE NOT is_played
            QUALIFY row_number() OVER (PARTITION BY team ORDER BY kickoff_utc, game_id) = 1"""


def _columns_filled_less_on_next_games_sql(connection: duckdb.DuckDBPyConnection, features_dir: Path) -> str:
    chart_columns = ", ".join(f"'{column}'" for column in sorted(_COLUMNS_FILLED_ONLY_FOR_CANDIDATES_ON_THE_CHART))
    line_columns = ", ".join(f"'{column}'" for column in sorted(_LINES_SOME_NEXT_GAME_LISTS))
    team_features = sql_path(features_dir / "team_game_features.parquet")
    lines_not_compared = _BETTING_LINE_COLUMNS - _LINES_SOME_NEXT_GAME_LISTS
    filled_by_group = []
    for spec in FEATURE_TABLE_SPECS:
        table_path = sql_path(features_dir / f"{spec.name}.parquet")
        columns = [
            column
            for column in parquet_column_types(connection, table_path)
            if not _is_outcome_column(column)
            and column not in _COLUMNS_FILLED_BY_THE_WEEKS_INJURY_REPORTS | lines_not_compared
        ]
        for compared_columns, classic_position in (
            (
                [column for column in columns if column not in _COLUMNS_FILLED_ONLY_FOR_CANDIDATES_ON_THE_CHART],
                "CAST(NULL AS VARCHAR)",
            ),
            (
                [column for column in columns if column in _COLUMNS_FILLED_ONLY_FOR_CANDIDATES_ON_THE_CHART],
                "feature_row.classic_position",
            ),
        ):
            if not compared_columns:
                continue
            filled_by_group.append(
                f"""
            SELECT '{spec.name}' AS table_name, week, played_earlier_this_season, is_next_game, classic_position,
                   row_count, unnest([{", ".join(f"'{column}'" for column in compared_columns)}]) AS column_name,
                   unnest(filled_counts) AS filled_rows
            FROM (
                SELECT team_game.week, team_game.played_earlier_this_season, team_game.is_next_game,
                       {classic_position} AS classic_position, count(*) AS row_count,
                       [{", ".join(f"count(feature_row.{quote_name(column)})" for column in compared_columns)}]
                           AS filled_counts
                FROM read_parquet('{table_path}') feature_row
                JOIN team_games_compared team_game USING (game_id, team)
                GROUP BY ALL
            )"""
            )
    return f"""
        WITH team_games AS (
            SELECT game_id, team, season, week, kickoff_utc, is_played,
                   count(*) FILTER (WHERE is_played) OVER (
                       PARTITION BY season, team ORDER BY kickoff_utc, game_id
                       ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
                   ) > 0 AS played_earlier_this_season
            FROM read_parquet('{team_features}')
        ),
        next_games AS ({_next_games_sql(team_features)}),
        team_games_compared AS (
            SELECT team_games.game_id, team_games.team, team_games.week, team_games.played_earlier_this_season,
                   next_games.game_id IS NOT NULL AS is_next_game
            FROM team_games
            LEFT JOIN next_games USING (game_id, team)
            WHERE next_games.game_id IS NOT NULL
               OR (team_games.is_played
                   AND team_games.week IN (SELECT week FROM next_games)
                   AND team_games.season < (SELECT min(season) FROM next_games))
        ),
        filled_by_group AS ({" UNION ALL ".join(filled_by_group)}),
        groups_compared AS (
            SELECT table_name, column_name, next_game.classic_position, reference.row_count AS reference_rows,
                   reference.filled_rows / reference.row_count AS reference_fill,
                   next_game.row_count AS next_game_rows, next_game.filled_rows AS next_game_filled_rows
            FROM filled_by_group next_game
            JOIN filled_by_group reference USING (table_name, column_name, week, played_earlier_this_season)
            WHERE next_game.is_next_game AND NOT reference.is_next_game
              AND next_game.classic_position IS NOT DISTINCT FROM reference.classic_position
        ),
        compared AS (
            SELECT table_name, column_name, classic_position, sum(reference_rows) AS reference_rows,
                   sum(next_game_rows * reference_fill) / sum(next_game_rows) AS reference_fill,
                   sqrt(sum(next_game_rows * reference_fill * (1 - reference_fill))) / sum(next_game_rows)
                       AS standard_error,
                   sum(next_game_rows) AS next_game_rows,
                   sum(next_game_filled_rows) / sum(next_game_rows) AS next_game_fill
            FROM groups_compared
            GROUP BY table_name, column_name, classic_position
        ),
        tables_whose_next_games_list_no_line AS (
            SELECT table_name
            FROM compared
            WHERE column_name IN ({line_columns})
            GROUP BY table_name
            HAVING max(next_game_fill) = 0
        ),
        judged AS (
            SELECT *,
                   CASE WHEN column_name IN ({line_columns}) THEN NULL
                        WHEN reference_fill >= 0.5 AND column_name NOT IN ({chart_columns}) THEN reference_fill - 0.10
                        WHEN reference_fill >= 0.05 THEN 0.5 * reference_fill
                   END - CASE WHEN column_name IN ({chart_columns}) THEN 0 ELSE 2 * standard_error END
                       AS lowest_passing_fill
            FROM compared
        )
        SELECT table_name, column_name, reference_rows, round(reference_fill, 3) AS reference_fill,
               next_game_rows, round(next_game_fill, 3) AS next_game_fill,
               round(lowest_passing_fill, 3) AS lowest_passing_fill, classic_position
        FROM judged
        WHERE (next_game_fill < lowest_passing_fill
               OR (column_name IN ({line_columns})
                   AND table_name IN (SELECT table_name FROM tables_whose_next_games_list_no_line)))
          AND (SELECT count(*) FROM next_games) >= {_FEWEST_NEXT_GAMES_JUDGED}
        ORDER BY reference_fill - next_game_fill DESC, table_name DESC, column_name, classic_position"""


def _stems_published_at_both(columns: Sequence[str], window: str, twin: str) -> list[str]:
    return [
        column.removesuffix(window)
        for column in columns
        if column.endswith(window) and f"{column.removesuffix(window)}{twin}" in columns
    ]


def _core_games_played_sql(core_rows: str, columns: str) -> str:
    return f"""(
                    SELECT {columns}, game.game_id, game.season, game.kickoff_utc
                    FROM {core_rows} core_row
                    JOIN core.game game USING (game_id)
                    WHERE game.home_score IS NOT NULL AND game.season >= {_LOOKBACK_MIN_SEASON}
                )"""


def _games_played_before_kickoff_sql(feature_rows: str, row_key: str, core_rows: str, counts: str) -> str:
    played = _core_games_played_sql(core_rows, f"core_row.{row_key}")
    return f"""(
                SELECT game_id, {row_key}, {counts}_l3, {counts}_l8, {counts}_season,
                       games_played_before, games_played_before_this_season
                FROM (
                    SELECT game_id, {row_key}, {counts}_l3, {counts}_l8, {counts}_season, row_kind,
                           coalesce(
                               sum(row_kind) OVER (
                                   PARTITION BY {row_key}
                                   ORDER BY kickoff_utc ASC NULLS FIRST, row_kind ASC
                                   ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
                               ),
                               0
                           ) AS games_played_before,
                           coalesce(
                               sum(row_kind) OVER (
                                   PARTITION BY {row_key}, season
                                   ORDER BY kickoff_utc ASC NULLS FIRST, row_kind ASC
                                   ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
                               ),
                               0
                           ) AS games_played_before_this_season
                    FROM (
                        SELECT feature_row.game_id, feature_row.{row_key}, feature_row.season,
                               feature_row.kickoff_utc, feature_row.{counts}_l3, feature_row.{counts}_l8,
                               feature_row.{counts}_season, 0 AS row_kind
                        FROM {feature_rows} feature_row
                        UNION ALL
                        SELECT CAST(NULL AS VARCHAR), played.{row_key}, played.season, played.kickoff_utc,
                               NULL, NULL, NULL, 1 AS row_kind
                        FROM {played} played
                        WHERE played.kickoff_utc IS NOT NULL
                    )
                )
                WHERE row_kind = 0
            )"""


def _average_of_the_last_16_games_sql(
    feature_rows: str, row_key: str, core_rows: str, value: str, column: str, half_life_in_games: int | None
) -> str:
    played = _core_games_played_sql(core_rows, f"core_row.{row_key}, {value} AS game_value")
    if half_life_in_games is None:
        played_avg = f"""(
                    SELECT {row_key}, kickoff_utc,
                           avg(game_value) OVER (
                               PARTITION BY {row_key}
                               ORDER BY kickoff_utc ASC, game_id ASC
                               ROWS BETWEEN 15 PRECEDING AND CURRENT ROW
                           ) AS average_of_the_last_16_games
                    FROM {played}
                )"""
    else:
        played_avg = f"""(
                    SELECT {row_key}, kickoff_utc,
                           list_sum(list_transform(
                               range(len(vals)),
                               lambda i: vals[len(vals) - i] * pow(2, -i / {half_life_in_games})
                           )) / list_sum(list_transform(
                               range(len(vals)),
                               lambda i: pow(2, -i / {half_life_in_games})
                           )) AS average_of_the_last_16_games
                    FROM (
                        SELECT {row_key}, kickoff_utc,
                               list(game_value) OVER (
                                   PARTITION BY {row_key}
                                   ORDER BY kickoff_utc ASC, game_id ASC
                                   ROWS BETWEEN 15 PRECEDING AND CURRENT ROW
                               ) AS vals
                        FROM {played}
                    )
                )"""
    return f"""(
                SELECT feature_row.game_id, feature_row.{row_key}, feature_row.{column},
                       played.average_of_the_last_16_games
                FROM {feature_rows} feature_row
                ASOF LEFT JOIN {played_avg} played
                  ON feature_row.{row_key} = played.{row_key}
                 AND feature_row.kickoff_utc > played.kickoff_utc
            )"""


def _projected_quarterbacks_last_games_sql(team_features: str) -> str:
    quarterback_games = (
        "(SELECT * FROM core.player_game pg WHERE pg.roster_position = 'QB' OR coalesce(pg.attempts, 0) > 0)"
    )
    started = (
        "core_row.gsis_id = CASE WHEN core_row.team = game.home_team THEN game.home_qb_id ELSE game.away_qb_id END"
    )
    played = _core_games_played_sql(
        quarterback_games,
        f"core_row.gsis_id, {started} AS was_starter, coalesce(core_row.attempts, 0) AS attempts, "
        "coalesce(core_row.sacks_suffered, 0) AS sacks_suffered",
    )
    qb_rolling = f"""(
                    SELECT gsis_id, kickoff_utc,
                           count(*) FILTER (WHERE was_starter) OVER (
                               PARTITION BY gsis_id
                               ORDER BY kickoff_utc ASC, game_id ASC
                               ROWS BETWEEN 15 PRECEDING AND CURRENT ROW
                           ) AS starts_in_his_last_16_games,
                           sum(sacks_suffered) OVER (
                               PARTITION BY gsis_id
                               ORDER BY kickoff_utc ASC, game_id ASC
                               ROWS BETWEEN 7 PRECEDING AND CURRENT ROW
                           ) / NULLIF(
                               sum(attempts + sacks_suffered) OVER (
                                   PARTITION BY gsis_id
                                   ORDER BY kickoff_utc ASC, game_id ASC
                                   ROWS BETWEEN 7 PRECEDING AND CURRENT ROW
                               ),
                               0
                           ) AS sack_rate_in_his_last_8_games
                    FROM {played}
                )"""
    return f"""(
                SELECT feature_row.game_id, feature_row.team,
                       feature_row.projected_qb_prior_starts_l16,
                       feature_row.projected_qb_sack_rate_l8,
                       coalesce(played.starts_in_his_last_16_games, 0) AS starts_in_his_last_16_games,
                       played.sack_rate_in_his_last_8_games
                FROM read_parquet('{team_features}') feature_row
                ASOF LEFT JOIN {qb_rolling} played
                  ON feature_row.projected_starting_qb_id = played.gsis_id
                 AND feature_row.kickoff_utc > played.kickoff_utc
            )"""


def _windows_holding_the_same_games_differ_sql(
    team_features: str, team_columns: Sequence[str], player_features: str, player_columns: Sequence[str]
) -> str:
    team = ("team_game_features", f"read_parquet('{team_features}')", "team")
    player = ("player_game_features", f"read_parquet('{player_features}')", "gsis_id")
    offensive_games = f"(SELECT * FROM core.player_game pg WHERE {_OFFENSIVE_GAME_SQL})"
    later_game_weight = "pow(2, 1 / 4)"

    def two_game_ewma(stem: str) -> str:
        earlier_game, later_game = f"(2 * {stem}_l3 - {stem}_l1)", f"{stem}_l1"
        return f"({earlier_game} + {later_game_weight} * {later_game}) / (1 + {later_game_weight})"

    usage_stems = _stems_published_at_both(player_columns, "_l1", "_ewma")
    rules = [
        (
            (table_name, _games_played_before_kickoff_sql(feature_rows, row_key, core_rows, counts), row_key),
            "true",
            f"{counts}_l3, _l8 and _season count {games_counted} played before kickoff",
            [
                (f"{counts}_l3", "least(3, games_played_before)"),
                (f"{counts}_l8", "least(8, games_played_before)"),
                (f"{counts}_season", "games_played_before_this_season"),
            ],
        )
        for (table_name, feature_rows, row_key), core_rows, counts, games_counted in (
            (team, "core.team_game", "off_prior_games", "the games"),
            (player, offensive_games, "prior_offense_games", "his offensive games"),
        )
    ]
    rules += [
        (
            table,
            f"{games_this_season} = {games}",
            f"{window} is _season after {games} games that season",
            [(f"{stem}{window}", f"{stem}_season") for stem in _stems_published_at_both(columns, window, "_season")],
        )
        for window, games in (("_l3", 3), ("_l8", 8))
        for table, columns, games_this_season in (
            (team, team_columns, "off_prior_games_season"),
            (player, player_columns, "prior_offense_games_season"),
        )
    ]
    rules.append(
        (
            player,
            "prior_offense_games_l8 = 1",
            "_l3, _l8 and _ewma are _l1 after 1 game",
            [(f"{stem}{window}", f"{stem}_l1") for stem in usage_stems for window in ("_l3", "_l8", "_ewma")],
        )
    )
    rules.append(
        (
            player,
            "prior_offense_games_l8 = 2",
            "_ewma weighs the later of 2 games 2^(1/4) times the earlier",
            [(f"{stem}_ewma", two_game_ewma(stem)) for stem in usage_stems],
        )
    )
    rules += [
        (
            (
                table_name,
                _average_of_the_last_16_games_sql(feature_rows, row_key, core_rows, value, column, half_life_in_games),
                row_key,
            ),
            "true",
            rule,
            [(column, "average_of_the_last_16_games")],
        )
        for (table_name, feature_rows, row_key), core_rows, value, column, half_life_in_games, rule in (
            (
                team,
                "core.team_game",
                "dk_dst_touchdowns_row(core_row) + CAST(coalesce(core_row.def_safeties, 0) AS DOUBLE)",
                "def_td_and_safety_events_per_game_l16",
                None,
                "def_td_and_safety_events_per_game_l16 averages the last 16 games played before kickoff",
            ),
            (
                player,
                offensive_games,
                "coalesce(CAST(core_row.offense_snaps AS DOUBLE), 0.0)",
                "offense_snaps_ewma",
                4,
                "offense_snaps_ewma weighs his last 16 offensive games before kickoff, halving every 4 games back",
            ),
        )
    ]
    rules.append(
        (
            ("team_game_features", _projected_quarterbacks_last_games_sql(team_features), "team"),
            "true",
            "projected_qb_prior_starts_l16 and projected_qb_sack_rate_l8 hold his last 16 and 8 games before kickoff",
            [
                ("projected_qb_prior_starts_l16", "starts_in_his_last_16_games"),
                ("projected_qb_sack_rate_l8", "sack_rate_in_his_last_8_games"),
            ],
        )
    )
    parts = []
    for (table_name, table, row_key), rows, rule, pairs in rules:
        differing = ", ".join(
            f"CASE WHEN {floats_differ_sql(expected, column)} THEN '{column}' END" for column, expected in pairs
        )
        parts.append(
            f"""
            SELECT '{table_name}' AS table_name, '{rule}' AS rule, game_id, {row_key} AS team_or_gsis_id,
                   list_filter([{differing}], lambda column_name: column_name IS NOT NULL) AS columns_that_differ
            FROM {table}
            WHERE {rows}"""
        )
    return f"""
        SELECT * FROM ({" UNION ALL ".join(parts)})
        WHERE len(columns_that_differ) > 0
        ORDER BY table_name DESC, rule, game_id, team_or_gsis_id"""


def _source_counts_disagreeing_with_their_averages_sql(player_features: str) -> str:
    def disagrees(source: _SourceCount) -> str:
        rule = f"({source.average} IS NULL) IS DISTINCT FROM ({source.count} = 0)"
        rule += f" OR {source.count} > prior_offense_games_l8"
        if source.first_season is not None:
            rule += f" OR (season < {source.first_season} AND {source.count} > 0)"
        return f"CASE WHEN {rule} THEN '{source.count}' END"

    return f"""
        SELECT * FROM (
            SELECT game_id, gsis_id, season, prior_offense_games_l8,
                   list_filter([{", ".join(disagrees(source) for source in _SOURCE_COUNTS)}],
                               lambda column_name: column_name IS NOT NULL) AS counts_that_disagree
            FROM read_parquet('{player_features}')
        )
        WHERE len(counts_that_disagree) > 0
        ORDER BY game_id, gsis_id"""


class FeaturesRebuiltBeforeKickoff(NamedTuple):
    """Feature tables built from the core as it stood before the first kickoff of a week."""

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
    weeks = connection.sql(
        f"""
        SELECT CAST(season AS INTEGER), CAST(week AS INTEGER), min(kickoff_utc)
        FROM read_parquet('{sql_path(core_dir / "game.parquet")}')
        WHERE season >= {STRICT_MIN_SEASON}
        GROUP BY season, week
        HAVING bool_and(home_score IS NOT NULL)
        """
    ).fetchall()
    first_kickoffs = {(season, week): first_kickoff for season, week, first_kickoff in weeks}
    chosen = {week: first_kickoffs[week] for week in _WEEKS_REBUILT_BEFORE_KICKOFF if week in first_kickoffs}
    if first_kickoffs:
        latest = max(first_kickoffs, key=lambda week: first_kickoffs[week])
        chosen[latest] = first_kickoffs[latest]
    return dict(sorted(chosen.items()))


def _labels_rotated_sql(source_sql: str, columns: Sequence[str]) -> str:
    rotations = "".join(
        f""",
        rotation_{index} AS (
            SELECT label, coalesce(lead(label) OVER (ORDER BY label), min(label) OVER ()) AS next_label
            FROM (SELECT DISTINCT {quote_name(column)} AS label FROM source WHERE {quote_name(column)} IS NOT NULL)
        )"""
        for index, column in enumerate(columns)
    )
    rotated = ", ".join(f"rotation_{index}.next_label AS {quote_name(column)}" for index, column in enumerate(columns))
    joins = "".join(
        f"\n        LEFT JOIN rotation_{index} ON rotation_{index}.label = source.{quote_name(column)}"
        for index, column in enumerate(columns)
    )
    return f"""
        WITH source AS ({source_sql}){rotations}
        SELECT source.* REPLACE ({rotated})
        FROM source{joins}"""


def _game_columns_emptied_before(rebuilt: FeaturesRebuiltBeforeKickoff) -> dict[str, str]:
    from_that_kickoff = f"kickoff_utc >= {rebuilt.first_kickoff_sql}"
    after_that_week = f"(season > {rebuilt.season} OR (season = {rebuilt.season} AND week > {rebuilt.week}))"
    return (
        dict.fromkeys(_GAME_COLUMNS_KNOWN_ONLY_AFTER_KICKOFF, from_that_kickoff)
        | {"roof": f"{from_that_kickoff} AND roof IN ('open', 'closed')"}
        | dict.fromkeys(_GAME_BETTING_LINE_COLUMNS, after_that_week)
    )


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
    """The schedule lists a game not yet played with no score, weather or referee and a retractable roof empty, and its
    betting lines only from about a week before it, while a feature may read the lines of its own game and of earlier
    weeks' games only (docs/DATA_VERIFICATION.md 3.4). A week's rosters list its game-day inactives `ACT` until the
    inactive list is announced.
    """
    season, week, kickoff = rebuilt.season, rebuilt.week, rebuilt.first_kickoff_sql
    games = f"read_parquet('{sql_path(core_dir / 'game.parquet')}')"
    games_before = f"(SELECT game_id FROM {games} WHERE kickoff_utc < {kickoff})"
    through_that_week = f"(season < {season} OR (season = {season} AND week <= {week}))"
    game_columns_as_they_stood = ", ".join(
        f"CASE WHEN {emptied_on} THEN NULL ELSE {quote_name(column)} END AS {quote_name(column)}"
        for column, emptied_on in _game_columns_emptied_before(rebuilt).items()
    )

    def table(name: str) -> str:
        return f"read_parquet('{sql_path(core_dir / f'{name}.parquet')}')"

    def columns_of(name: str) -> list[str]:
        return list(parquet_column_types(connection, sql_path(core_dir / f"{name}.parquet")))

    rows_as_they_stood = {
        "game": f"""
            SELECT * REPLACE ({game_columns_as_they_stood})
            FROM {games}
            WHERE season < {season} OR (season = {season} AND (game_type = 'REG' OR week <= {week}))""",
        "team_game": f"SELECT * FROM {table('team_game')} WHERE game_id IN {games_before}",
        "player": _labels_rotated_sql(
            f"SELECT * FROM {table('player')}",
            [column for column in columns_of("player") if column not in _PLAYER_COLUMNS_KEPT_FOR_A_CAREER],
        ),
        "player_game": _labels_rotated_sql(
            f"SELECT * FROM {table('player_game')} WHERE game_id IN {games_before}",
            [column for column in _PLAYER_GAME_LABELS_OF_TODAY if column in columns_of("player_game")],
        ),
        "player_week_availability": f"""
            SELECT * REPLACE (
                CASE WHEN season = {season} AND week = {week} AND roster_status = 'INA' THEN 'ACT' ELSE roster_status END
                    AS roster_status
            )
            FROM {table("player_week_availability")}
            WHERE {through_that_week}""",
        "game_depth_chart": f"SELECT * FROM {table('game_depth_chart')} WHERE {through_that_week}",
    }
    for spec in CORE_TABLE_SPECS:
        if spec.name not in _CORE_TABLES_READ:
            continue
        key_order = ", ".join(quote_name(column) for column in spec.key_columns)
        if not spec.partitioned:
            dest_path = dest_dir / f"{spec.name}.parquet"
            dest_path.parent.mkdir(parents=True, exist_ok=True)
            connection.execute(
                f"COPY (SELECT * FROM ({rows_as_they_stood[spec.name]}) ORDER BY {key_order}) "
                f"TO '{sql_path(dest_path)}' (FORMAT PARQUET, COMPRESSION UNCOMPRESSED)"
            )
            continue
        seasons_by_file = {
            Path(file_name).name: (first_season, last_season)
            for file_name, first_season, last_season in connection.sql(
                f"""
                SELECT filename, min(season), max(season)
                FROM read_parquet('{sql_path(spec.parquet_glob(core_dir))}', filename = true, union_by_name = true)
                GROUP BY filename
                """
            ).fetchall()
        }
        for source_path in spec.list_files(core_dir):
            dest_path = dest_dir / spec.name / source_path.name
            dest_path.parent.mkdir(parents=True, exist_ok=True)
            file_seasons = seasons_by_file.get(source_path.name)
            if file_seasons is None or file_seasons[1] < season:
                _hardlink_or_copyfile(source_path, dest_path, link_file=link_file)
            elif file_seasons[0] <= season:
                connection.execute(
                    f"""COPY (
                        SELECT * FROM read_parquet('{sql_path(source_path)}')
                        WHERE game_id IN {games_before}
                        ORDER BY {key_order}
                    ) TO '{sql_path(dest_path)}' (FORMAT PARQUET, COMPRESSION UNCOMPRESSED)"""
                )
    dfs_game_line_path = _resolve_dfs_game_line_path(core_dir)
    if dfs_game_line_path is not None:
        cut_dfs_line_path = dest_dir.parent / "dfs" / "dfs_game_line.parquet"
        cut_dfs_line_path.parent.mkdir(parents=True, exist_ok=True)
        cut_clock = SlateLockCutoff(rebuilt.first_kickoff, enforce_per_game_kickoff=True)
        cut_pred = as_of_predicate_sql(
            cut_clock, alias="l", timestamp_col="captured_at_utc", kickoff_col="g.kickoff_utc"
        )
        connection.execute(
            f"""COPY (
                SELECT l.*
                FROM read_parquet('{sql_path(dfs_game_line_path)}') l
                JOIN {games} g USING (game_id)
                WHERE {cut_pred}
            ) TO '{sql_path(cut_dfs_line_path)}' (FORMAT PARQUET, COMPRESSION UNCOMPRESSED)"""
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
        folder_name = f"{season}_week_{week}"
        rebuilt = FeaturesRebuiltBeforeKickoff(season, week, first_kickoff, run_dir / f"features_as_of_{folder_name}")
        rebuild_root = run_dir / f"core_as_of_{folder_name}"
        core_copy_dir = rebuild_root / "nfl"
        rebuild_started = time.monotonic()
        rebuild_connection = open_utc_duckdb()
        compression_token = _FEATURE_PARQUET_COMPRESSION.set("UNCOMPRESSED")
        try:
            _write_core_as_it_stood_before(rebuild_connection, core_dir, core_copy_dir, rebuilt, link_file=link_file)
            for spec in table_specs:
                spec.build(rebuild_connection, core_copy_dir, rebuilt.features_dir)
        except duckdb.Error as error:
            reason = str(error).partition("\n")[0]
            raise FeaturesBuildFailed(
                [f"features rebuilt from core as it stood before {rebuilt.week_label} could not be built: {reason}"]
            ) from error
        finally:
            _FEATURE_PARQUET_COMPRESSION.reset(compression_token)
            rebuild_connection.close()
            shutil.rmtree(rebuild_root, ignore_errors=True)
        logger.info(
            "rebuilt the feature tables from core as it stood before the first kickoff of %s in %.1fs",
            rebuilt.week_label,
            time.monotonic() - rebuild_started,
        )
        return rebuilt

    workers = resolve_max_threads(len(weeks), default_cap=2)
    if workers <= 1 or len(weeks) <= 1:
        return [rebuild_one(season, week, first_kickoff) for (season, week), first_kickoff in weeks.items()]
    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = [
            executor.submit(contextvars.copy_context().run, rebuild_one, season, week, first_kickoff)
            for (season, week), first_kickoff in weeks.items()
        ]
        return [future.result() for future in futures]


def _row_key_sql(spec: TableSpec) -> str:
    return " || ' ' || ".join(f"CAST({quote_name(column)} AS VARCHAR)" for column in spec.key_columns)


def _keys_with_more_than_one_row_sql(features_dir: Path) -> str:
    keys_of_each_table = " UNION ALL ".join(
        f"""
            SELECT '{spec.name}' AS table_name, {_row_key_sql(spec)} AS row_key, count(*) AS row_count
            FROM read_parquet('{sql_path(features_dir / f"{spec.name}.parquet")}')
            GROUP BY row_key
            HAVING count(*) > 1"""
        for spec in FEATURE_TABLE_SPECS
    )
    return f"{keys_of_each_table}\n            ORDER BY table_name, row_key"


def _differences_from_rebuilds_sql(
    connection: duckdb.DuckDBPyConnection,
    features_dir: Path,
    core_dir: Path,
    rebuilds: Sequence[FeaturesRebuiltBeforeKickoff],
) -> str:
    def slices_match_rebuild(
        built_sql: str,
        rebuilt_sql: str,
        rebuilt: FeaturesRebuiltBeforeKickoff,
        key_columns: Sequence[str],
        column_types: Mapping[str, str],
    ) -> tuple[bool, bool]:
        week_pred = f"season = {rebuilt.season} AND week = {rebuilt.week}"
        before_pred = f"kickoff_utc < {rebuilt.first_kickoff_sql}"
        select_exprs = [quote_name(col) for col in key_columns]
        float_sign_exprs: list[str] = []
        for col, col_type in column_types.items():
            if col in key_columns:
                continue
            quoted = quote_name(col)
            if _is_outcome_column(col):
                expr = f"CASE WHEN {before_pred} THEN {quoted} END"
                select_exprs.append(f"{expr} AS {quoted}")
            elif col == "line_as_of_utc":
                expr = f"CASE WHEN ({before_pred}) OR kickoff_utc <= {rebuilt.first_kickoff_sql} THEN {quoted} END"
                select_exprs.append(f"{expr} AS {quoted}")
            else:
                expr = quoted
                select_exprs.append(quoted)
            if col_type in ("FLOAT", "DOUBLE"):
                float_sign_exprs.append(f"signbit({expr})")
        if float_sign_exprs:
            select_exprs.append(f"row({', '.join(float_sign_exprs)}) AS __diff_float_signs")
        select_list = (
            f"coalesce(({week_pred}), false) AS __diff_in_week, "
            f"coalesce(({before_pred}), false) AS __diff_in_before, " + ", ".join(select_exprs)
        )
        precheck_sql = f"""
            WITH b AS MATERIALIZED (
                SELECT {select_list} FROM {built_sql} WHERE ({week_pred}) OR ({before_pred})
            ),
            r AS MATERIALIZED (
                SELECT {select_list} FROM {rebuilt_sql} WHERE ({week_pred}) OR ({before_pred})
            ),
            diffs AS (
                SELECT __diff_in_week, __diff_in_before FROM (SELECT * FROM b EXCEPT ALL SELECT * FROM r)
                UNION ALL
                SELECT __diff_in_week, __diff_in_before FROM (SELECT * FROM r EXCEPT ALL SELECT * FROM b)
            )
            SELECT coalesce(bool_or(__diff_in_week), false), coalesce(bool_or(__diff_in_before), false)
            FROM diffs
        """
        try:
            week_differs, before_differs = connection.sql(precheck_sql).fetchall()[0]
        except duckdb.Error:
            return False, False
        return not week_differs, not before_differs

    parts: list[str] = []
    for rebuilt in rebuilds:
        week_where = f"season = {rebuilt.season} AND week = {rebuilt.week}"
        before_where = f"kickoff_utc < {rebuilt.first_kickoff_sql}"
        for spec in FEATURE_TABLE_SPECS:
            built = f"read_parquet('{sql_path(features_dir / f'{spec.name}.parquet')}')"
            rebuilt_table = f"read_parquet('{sql_path(rebuilt.features_dir / f'{spec.name}.parquet')}')"
            column_types = parquet_column_types(connection, sql_path(features_dir / f"{spec.name}.parquet"))
            rebuilt_column_types = parquet_column_types(
                connection, sql_path(rebuilt.features_dir / f"{spec.name}.parquet")
            )
            schemas_match = column_types == rebuilt_column_types
            key_list = ", ".join(quote_name(column) for column in spec.key_columns)
            row_key = _row_key_sql(spec)
            week_matches, before_matches = (
                slices_match_rebuild(built, rebuilt_table, rebuilt, spec.key_columns, column_types)
                if schemas_match
                else (False, False)
            )
            if week_matches and before_matches:
                continue
            check_week = not week_matches
            check_before = not before_matches
            combined_where = (
                f"({week_where}) OR ({before_where})"
                if check_week and check_before
                else (week_where if check_week else before_where)
            )
            cells = []
            for column, column_type in column_types.items():
                if column in spec.key_columns:
                    continue
                if _is_outcome_column(column) and not check_before:
                    continue
                built_value, rebuilt_value = f"built.{quote_name(column)}", f"rebuilt.{quote_name(column)}"
                differs = (
                    floats_differ_sql(built_value, rebuilt_value, 0.0)
                    if column_type in ("FLOAT", "DOUBLE")
                    else f"{built_value} IS DISTINCT FROM {rebuilt_value}"
                )
                if _is_outcome_column(column):
                    differs = f"__diff_games = 'before that week' AND ({differs})"
                elif column == "line_as_of_utc":
                    differs = (
                        f"(__diff_games = 'before that week' OR built.kickoff_utc <= {rebuilt.first_kickoff_sql}) "
                        f"AND ({differs})"
                    )
                cells.append(
                    f"CASE WHEN {differs} THEN {{'column_name': '{column}', "
                    f"'built_value': CAST({built_value} AS VARCHAR), "
                    f"'rebuilt_value': CAST({rebuilt_value} AS VARCHAR)}} END"
                )

            def tagged_slice_sql(
                rows_cte: str, *, include_week: bool = check_week, include_before: bool = check_before
            ) -> str:
                if include_week and include_before:
                    return (
                        f"SELECT * EXCLUDE (__diff_in_week, __diff_in_before), 'of that week' AS __diff_games, "
                        f"true AS __diff_present FROM {rows_cte} WHERE __diff_in_week "
                        f"UNION ALL "
                        f"SELECT * EXCLUDE (__diff_in_week, __diff_in_before), 'before that week' AS __diff_games, "
                        f"true AS __diff_present FROM {rows_cte} WHERE __diff_in_before"
                    )
                label = "of that week" if include_week else "before that week"
                return (
                    f"SELECT * EXCLUDE (__diff_in_week, __diff_in_before), '{label}' AS __diff_games, "
                    f"true AS __diff_present FROM {rows_cte}"
                )

            parts.append(
                f"""(
                WITH built_rows AS MATERIALIZED (
                    SELECT *,
                           coalesce(({week_where}), false) AS __diff_in_week,
                           coalesce(({before_where}), false) AS __diff_in_before
                    FROM {built}
                    WHERE {combined_where}
                ),
                rebuilt_rows AS MATERIALIZED (
                    SELECT *,
                           coalesce(({week_where}), false) AS __diff_in_week,
                           coalesce(({before_where}), false) AS __diff_in_before
                    FROM {rebuilt_table}
                    WHERE {combined_where}
                ),
                built_tagged AS ({tagged_slice_sql("built_rows")}),
                rebuilt_tagged AS ({tagged_slice_sql("rebuilt_rows")}),
                compared_rows AS (
                    SELECT __diff_games,
                           {row_key} AS row_key,
                           count(*) FILTER (WHERE built.__diff_present AND rebuilt.__diff_present)
                               OVER (PARTITION BY __diff_games) AS rows_compared,
                           CASE
                               WHEN built.__diff_present AND rebuilt.__diff_present THEN
                                   list_filter([{", ".join(cells)}], lambda cell: cell IS NOT NULL)
                               WHEN built.__diff_present THEN
                                   [{{'column_name': '(rows only in this build)',
                                      'built_value': CAST(NULL AS VARCHAR),
                                      'rebuilt_value': CAST(NULL AS VARCHAR)}}]
                               ELSE
                                   [{{'column_name': '(rows only in the rebuild)',
                                      'built_value': CAST(NULL AS VARCHAR),
                                      'rebuilt_value': CAST(NULL AS VARCHAR)}}]
                           END AS diff_cells
                    FROM built_tagged built
                    FULL OUTER JOIN rebuilt_tagged rebuilt USING (__diff_games, {key_list})
                )
                SELECT '{rebuilt.week_label}' AS rebuilt_before,
                       '{spec.name}' AS table_name,
                       __diff_games AS games,
                       any_value(rows_compared) AS rows_compared,
                       cell.column_name,
                       count(*) AS differing_rows,
                       min(row_key) AS first_row,
                       arg_min(cell.built_value, row_key) AS built_value,
                       arg_min(cell.rebuilt_value, row_key) AS rebuilt_value
                FROM (
                    SELECT __diff_games, row_key, rows_compared, unnest(diff_cells) AS cell
                    FROM compared_rows
                )
                GROUP BY __diff_games, cell.column_name)"""
            )
    games = f"read_parquet('{sql_path(core_dir / 'game.parquet')}')"
    emptied_by_the_rebuilds = {column for rebuilt in rebuilds for column in _game_columns_emptied_before(rebuilt)}
    non_emptied_game_cols = [
        column
        for column in parquet_column_types(connection, sql_path(core_dir / "game.parquet"))
        if column not in emptied_by_the_rebuilds
    ]
    if non_emptied_game_cols:
        col_names_sql = ", ".join(f"'{column}'" for column in non_emptied_game_cols)
        col_counts_sql = ", ".join(f"count({quote_name(column)})" for column in non_emptied_game_cols)
        parts.append(
            f"""
            SELECT CAST(NULL AS VARCHAR) AS rebuilt_before,
                   'core.game' AS table_name,
                   'not yet played' AS games,
                   unplayed_rows AS rows_compared,
                   column_name,
                   unplayed_rows AS differing_rows,
                   first_game_id AS first_row,
                   CAST(NULL AS VARCHAR) AS built_value,
                   CAST(NULL AS VARCHAR) AS rebuilt_value
            FROM (
                SELECT count(*) AS unplayed_rows,
                       min(game_id) AS first_game_id,
                       unnest([{col_names_sql}]) AS column_name,
                       unnest([{col_counts_sql}]) AS non_null_count
                FROM {games}
                WHERE home_score IS NULL
            )
            WHERE unplayed_rows > 0 AND non_null_count = 0"""
        )
    if not parts:
        return """
            SELECT CAST(NULL AS VARCHAR) AS rebuilt_before,
                   CAST(NULL AS VARCHAR) AS table_name,
                   CAST(NULL AS VARCHAR) AS games,
                   CAST(NULL AS BIGINT) AS rows_compared,
                   CAST(NULL AS VARCHAR) AS column_name,
                   CAST(NULL AS BIGINT) AS differing_rows,
                   CAST(NULL AS VARCHAR) AS first_row,
                   CAST(NULL AS VARCHAR) AS built_value,
                   CAST(NULL AS VARCHAR) AS rebuilt_value
            WHERE false"""
    return f"""
        SELECT * FROM ({" UNION ALL ".join(parts)})
        ORDER BY games != 'of that week', differing_rows DESC, rebuilt_before, table_name, column_name"""


def build_feature_validation_checks(
    features_dir: Path,
    core_dir: Path,
    connection: duckdb.DuckDBPyConnection,
    rebuilt_before_kickoff: Sequence[FeaturesRebuiltBeforeKickoff] = (),
) -> list[DataCheck]:
    """Publish-time validation and anti-leakage checks on staged or published `data/gold/features/` tables.

    `features_known_before_kickoff` compares the tables with `rebuilt_before_kickoff`, so it runs only when a build
    passes those rebuilds.
    """
    _register_core_views(connection, core_dir)
    team_features = sql_path(features_dir / "team_game_features.parquet")
    player_features = sql_path(features_dir / "player_game_features.parquet")

    register_draftkings_macros(connection)
    draftkings_offense_points_expr = "dk_offense_points_row(pg)"

    team_column_types = parquet_column_types(connection, team_features)
    player_column_types = parquet_column_types(connection, player_features)
    float_columns_and_their_ranges = " UNION ALL ".join(
        _float_columns_and_their_ranges_sql(table_name, table_path, column_types)
        for table_name, table_path, column_types in (
            ("team_game_features", team_features, team_column_types),
            ("player_game_features", player_features, player_column_types),
        )
    )
    fraction_words = ", ".join(_WORDS_OF_A_FRACTION[:-1]) + f" or {_WORDS_OF_A_FRACTION[-1]}"
    team_per_game_columns = [column for column in team_column_types if "_per_game_" in column]
    unsteady_per_game_sql = ", ".join(
        f"'{column}'" for column in sorted(_PER_GAME_COLUMNS_WITHOUT_A_STEADY_LEAGUE_MEAN)
    )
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
                   {", ".join(f'avg("{column}") AS "{column}"' for column in team_per_game_columns)}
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
        f"{table_name}.{column}"
        for table_name, columns in (
            ("team_game_features", team_column_types),
            ("player_game_features", player_column_types),
        )
        for column in columns
        if column in _FORBIDDEN_FEATURE_COLUMNS
    )
    forbidden_sql = (
        " UNION ALL ".join(f"SELECT '{item}' AS forbidden_column" for item in forbidden_found)
        if forbidden_found
        else "SELECT CAST(NULL AS VARCHAR) AS forbidden_column WHERE false"
    )
    lineup = _LISTED_STARTERS_AT_POSITION
    least_shares = _LEAST_SHARE_OF_LISTED_STARTERS_AMONG_THE_SNAP_LEADERS
    lineup_sql = ", ".join(f"('{position}', {lineup[position]}, {least_shares[position]})" for position in lineup)
    lineup_words = ", ".join(f"{starters} {position}" for position, starters in lineup.items())
    least_share_words = ", ".join(f"{least_shares[position]:.0%} of {position}" for position in lineup)

    checks = [
        DataCheck(
            name="features_one_row_per_key",
            severity="error",
            description=(
                "Each table has one row per key: "
                + " and ".join(f"{spec.name} one per ({', '.join(spec.key_columns)})" for spec in FEATURE_TABLE_SPECS)
                + ". Rows are the keys that have more than one row, with their row counts"
            ),
            query=_keys_with_more_than_one_row_sql(features_dir),
        ),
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
            description=(
                "In each season with >= 600 played player_game_features rows, more than a week's, at most 0.5% of "
                "them have on_active_roster false and an offensive snap (core.player_game.offense_snaps > 0)"
            ),
            query=f"""
                SELECT player_row.season, count(*) AS played_rows,
                       count(*) FILTER (WHERE pg.offense_snaps > 0 AND NOT coalesce(player_row.on_active_roster, false))
                           AS snap_takers_off_the_active_roster
                FROM read_parquet('{player_features}') player_row
                LEFT JOIN core.player_game pg USING (game_id, gsis_id)
                WHERE player_row.is_played
                GROUP BY player_row.season
                HAVING count(*) >= 600
                   AND count(*) FILTER (WHERE pg.offense_snaps > 0 AND NOT coalesce(player_row.on_active_roster, false))
                       > 0.005 * count(*)
            """,
        ),
        DataCheck(
            name="features_injury_reports_list_game_statuses",
            severity="error",
            description=(
                "In every season with 200 or more played team_game_features rows, injury_report_has_game_statuses is "
                "true on at least 90% of them: the team's injury report of that week gives a player Out, Doubtful or "
                "Questionable, as it would not if a season's injury file lost its game statuses"
            ),
            query=f"""
                SELECT season, count(*) AS played_team_rows,
                       count(*) FILTER (WHERE injury_report_has_game_statuses) AS rows_with_game_statuses
                FROM read_parquet('{team_features}')
                WHERE is_played
                GROUP BY season
                HAVING count(*) >= 200
                   AND count(*) FILTER (WHERE injury_report_has_game_statuses) < 0.90 * count(*)
                ORDER BY season
            """,
        ),
        DataCheck(
            name="features_no_post_kickoff_columns_exposed",
            severity="error",
            description=(
                "No feature column has the name of a player label that upstream holds as of today: "
                + ", ".join(sorted(_FORBIDDEN_FEATURE_COLUMNS))
            ),
            query=forbidden_sql,
        ),
        DataCheck(
            name="features_one_roof_type_per_venue",
            severity="error",
            description=(
                "Every venue (core.game.stadium_id, or the stadium where it has none) has one roof_type, never empty, "
                "on all its team_game_features rows, played or not, as the schedule says whether a retractable roof "
                "was open or closed only once its game is played (docs/DATA_VERIFICATION.md 2.13)"
            ),
            query=f"""
                SELECT coalesce(g.stadium_id, g.stadium) AS venue, count(*) AS team_rows,
                       list(DISTINCT coalesce(team_row.roof_type, 'empty') ORDER BY coalesce(team_row.roof_type, 'empty'))
                           AS roof_types
                FROM read_parquet('{team_features}') team_row
                JOIN core.game g USING (game_id)
                GROUP BY venue
                HAVING count(DISTINCT team_row.roof_type) != 1 OR count(team_row.roof_type) < count(*)
                ORDER BY venue
            """,
        ),
        DataCheck(
            name="features_next_games_filled_like_past_games",
            severity="error",
            description=(
                "Every column is filled on the rows of each team's next game not yet played (its earliest "
                "team_game_features row with is_played false, and the player_game_features rows of that game and "
                "team) nearly as often as on the played rows of the same week numbers in the seasons before, compared "
                "week by week and apart for teams that had and had not played a game earlier that season, each part "
                "weighed by its share of the next games' rows: where those rows fill a column on a share of half or "
                "more, the next games' rows fill it on a share at most 0.10 lower, and where they fill it on 5% to "
                "half, on at least half their share, each less two standard errors of the next games' share (the "
                "square root of the sum, over the parts, of the next games' rows times the earlier share times one "
                "less it, divided by the next games' rows), by which the next games' share can fall short by chance. "
                "So a column that the games to come lack, as one from a source with no file for the season in "
                "progress does, fails, and a column the earlier rows fill on every row has no such allowance. The "
                "columns filled only for the candidates the game's depth chart lists ("
                + ", ".join(sorted(_COLUMNS_FILLED_ONLY_FOR_CANDIDATES_ON_THE_CHART))
                + ") are compared within each classic_position and held to half their share however high it is, with "
                "no such allowance: their share falls with no source missing when the rosters take on players the "
                "charts do not list, but far less than half (docs/DATA_VERIFICATION.md 3.4), so a chart that lists no "
                "player of one position fails. The outcomes "
                "(realized_*, is_played and in_player_game) are left out, and so are report_status and "
                "practice_status, which fill as the week's injury reports come out, and the betting lines ("
                + ", ".join(sorted(_BETTING_LINE_COLUMNS))
                + "), which the schedule can take off a game after listing them, but "
                + " and ".join(sorted(_LINES_SOME_NEXT_GAME_LISTS))
                + " fail when both are empty on every next-game row of a table, as when the schedule lists no line "
                "for any game to come. The next games are judged only "
                f"when {_FEWEST_NEXT_GAMES_JUDGED} or more teams have one: once a week's Sunday early games are over, "
                "and in the postseason, fewer nearly always do, and one game's own empty values, such as a new "
                "starting quarterback's rates, move a column's share past the margin (docs/DATA_VERIFICATION.md 3.4). "
                "Rows are the columns that fail, with both shares, the lowest share that passes (none for the lines) "
                "and the classic_position a column is compared within"
            ),
            query=_columns_filled_less_on_next_games_sql(connection, features_dir),
        ),
        DataCheck(
            name="features_unplayed_rows_are_each_teams_next_game",
            severity="warn",
            description=(
                "Every row of either table with is_played false is of its team's next game, the team's earliest "
                "2016+ core.game game with no final score, as a game not yet played has rows only once both teams' "
                "weekly rosters for its week are published. Rows are the team-games of other games, with their row "
                "counts in each table, as when a week's rosters come out while a team still has a game of the week "
                "before to play, or when a postponed game stays in the schedule"
            ),
            query=f"""
                WITH unplayed_team_games AS ({_UNPLAYED_TEAM_GAMES_SQL}),
                next_games AS (
                    SELECT team, game_id
                    FROM unplayed_team_games
                    QUALIFY row_number() OVER (PARTITION BY team ORDER BY kickoff_utc, game_id) = 1
                ),
                unplayed_rows AS (
                    SELECT 'team_game_features' AS table_name, game_id, team, count(*) AS row_count
                    FROM read_parquet('{team_features}')
                    WHERE NOT is_played
                    GROUP BY ALL
                    UNION ALL
                    SELECT 'player_game_features', game_id, team, count(*)
                    FROM read_parquet('{player_features}')
                    WHERE NOT is_played
                    GROUP BY ALL
                )
                SELECT unplayed_rows.*, next_games.game_id AS next_game_id
                FROM unplayed_rows
                LEFT JOIN next_games USING (team)
                WHERE next_games.game_id IS DISTINCT FROM unplayed_rows.game_id
                ORDER BY unplayed_rows.game_id, unplayed_rows.team, unplayed_rows.table_name DESC
            """,
        ),
        DataCheck(
            name="features_each_game_of_the_earliest_unplayed_week_has_rows",
            severity="warn",
            description=(
                "Each 2016+ core.game game with no final score in the week of the earliest such game has both teams' "
                "rows in team_game_features and in player_game_features. Rows are the team-games that lack them, as "
                "before that week's rosters are published: from the week before's last game until upstream adds the "
                "rosters, and between a season's schedule and its week-1 rosters"
            ),
            query=f"""
                WITH unplayed_team_games AS ({_UNPLAYED_TEAM_GAMES_SQL}),
                team_games_of_the_week AS (
                    SELECT game_id, season, week, team
                    FROM unplayed_team_games
                    JOIN (
                        SELECT season, week FROM unplayed_team_games ORDER BY kickoff_utc, game_id LIMIT 1
                    ) earliest_week USING (season, week)
                ),
                team_rows AS (
                    SELECT game_id, team, count(*) AS team_rows FROM read_parquet('{team_features}') GROUP BY ALL
                ),
                player_rows AS (
                    SELECT game_id, team, count(*) AS player_rows FROM read_parquet('{player_features}') GROUP BY ALL
                )
                SELECT season, week, game_id, team, coalesce(team_rows, 0) AS team_rows,
                       coalesce(player_rows, 0) AS player_rows
                FROM team_games_of_the_week
                LEFT JOIN team_rows USING (game_id, team)
                LEFT JOIN player_rows USING (game_id, team)
                WHERE team_rows IS NULL OR player_rows IS NULL
                ORDER BY game_id, team
            """,
        ),
        DataCheck(
            name="features_candidates_per_team_game_in_range",
            severity="error",
            description=(
                "Every played team-game of team_game_features, and each team's next game (its earliest row with "
                "is_played false), has 0.6 to 1.5 times the median number of player_game_features rows of those "
                "team-games, and every (season, week) with 20 or more of them averages 14 to 18 rows a team-game, "
                "about the 16 skill players a team carries, so candidates taken from a roster pulled before the cut "
                "to 53, as upstream's 2016 week-1 rosters were, fail (docs/DATA_VERIFICATION.md 3.4). Rows are the "
                "team-games outside that range and the weeks outside that average, with their counts"
            ),
            query=f"""
                WITH next_games AS ({_next_games_sql(team_features)}),
                checked_team_games AS (
                    SELECT game_id, team, season, week FROM read_parquet('{team_features}') WHERE is_played
                    UNION ALL
                    SELECT game_id, team, season, week FROM next_games
                ),
                candidate_counts AS (
                    SELECT team_game.season, team_game.week, team_game.game_id, team_game.team,
                           count(player_row.gsis_id) AS candidates
                    FROM checked_team_games team_game
                    LEFT JOIN read_parquet('{player_features}') player_row
                      ON player_row.game_id = team_game.game_id AND player_row.team = team_game.team
                    GROUP BY ALL
                ),
                median_count AS (SELECT median(candidates) AS median_candidates FROM candidate_counts)
                SELECT 'team-game' AS scope, season, week, game_id, team, 1 AS team_games,
                       CAST(candidates AS DOUBLE) AS candidates_per_team_game, median_candidates
                FROM candidate_counts, median_count
                WHERE candidates NOT BETWEEN 0.6 * median_candidates AND 1.5 * median_candidates
                UNION ALL
                SELECT 'week average', season, week, NULL, NULL, count(*), round(avg(candidates), 3),
                       any_value(median_candidates)
                FROM candidate_counts, median_count
                GROUP BY season, week
                HAVING count(*) >= 20 AND avg(candidates) NOT BETWEEN 14 AND 18
                ORDER BY scope, season, week, game_id, team
            """,
        ),
        DataCheck(
            name="features_candidate_recall_of_draftkings_points",
            severity="error",
            description="Per season with >= 100 played skill rows, player_game_features captures >= 99.8% (2016) and >= 99.95% (2017+) of realized skill DraftKings points",
            query=f"""
                WITH skill_player_games AS (
                    SELECT pg.season, pg.game_id, pg.gsis_id, {draftkings_offense_points_expr} AS draftkings_points
                    FROM core.player_game pg
                    WHERE pg.season >= {STRICT_MIN_SEASON}
                      AND pg.roster_position IN ('QB', 'RB', 'WR', 'TE')
                ),
                by_season AS (
                    SELECT skill_game.season,
                           count(*) AS skill_rows,
                           sum(skill_game.draftkings_points) AS total_points,
                           sum(skill_game.draftkings_points) FILTER (WHERE player_row.gsis_id IS NOT NULL)
                               AS captured_points
                    FROM skill_player_games skill_game
                    LEFT JOIN read_parquet('{player_features}') player_row USING (game_id, gsis_id)
                    GROUP BY skill_game.season
                )
                SELECT season, skill_rows, round(total_points, 2) AS total_points,
                       round(captured_points, 2) AS captured_points
                FROM by_season
                WHERE skill_rows >= 100
                  AND total_points > 0
                  AND captured_points / total_points < CASE WHEN season = 2016 THEN 0.998 ELSE 0.9995 END
            """,
        ),
        DataCheck(
            name="features_no_nonfinite_floats_and_valid_ranges",
            severity="error",
            description=(
                "No float column of either table holds NaN or an infinity, and every float column but the outcomes "
                f"(realized_*) whose name has the word {fraction_words} lies from 0 to 1, and one with "
                f"{_WORDS_OF_A_RATE_LESS_ITS_EXPECTED_RATE}, a rate less the rate expected, from -1 to 1, within "
                f"{_ROUNDING_ALLOWED_PAST_A_RANGE:g}: the columns and their names are read from each table, so a "
                "column added later is held to the scale its name gives. The shares of air yards (names with "
                f"{_WORDS_OF_A_SHARE_OF_AIR_YARDS}) are left out, as upstream's player_game.air_yards_share runs from "
                "-3 to 4 where a team's air yards are near zero or negative (docs/DATA_VERIFICATION.md 2.12). Rows are "
                "the columns that fail, with their count of values not finite and their lowest and highest value (NaN "
                "above every other)"
            ),
            query=f"""
                SELECT *
                FROM ({float_columns_and_their_ranges})
                WHERE values_not_finite > 0
                   OR lowest_value < lowest_allowed - {_ROUNDING_ALLOWED_PAST_A_RANGE}
                   OR highest_value > highest_allowed + {_ROUNDING_ALLOWED_PAST_A_RANGE}
                ORDER BY table_name, column_name
            """,
        ),
        DataCheck(
            name="features_week5_plus_rolling_coverage",
            severity="error",
            description=(
                "In every season with 200+ played team_game_features rows from week 5, off_plays_per_game_l8 and "
                "def_draftkings_dst_points_per_game_l8 are filled on all of them, and in every season with 200+ played "
                "player_game_features rows from week 5 of listed starters on the active roster not ruled Out "
                "or Doubtful, offense_snap_share_l8 and draftkings_offense_points_l8 are both filled on at least 90% "
                "of them"
            ),
            query=f"""
                SELECT 'team rows from week 5' AS scope, season, count(*) AS rows_checked,
                       count(*) FILTER (
                           WHERE off_plays_per_game_l8 IS NULL OR def_draftkings_dst_points_per_game_l8 IS NULL
                       ) AS missing_rows
                FROM read_parquet('{team_features}')
                WHERE week >= 5 AND is_played
                GROUP BY season
                HAVING count(*) >= 200 AND missing_rows > 0
                UNION ALL
                SELECT 'listed starter rows from week 5', season, count(*),
                       count(*) FILTER (WHERE offense_snap_share_l8 IS NULL OR draftkings_offense_points_l8 IS NULL)
                FROM read_parquet('{player_features}')
                WHERE week >= 5 AND is_played AND is_listed_starter AND on_active_roster
                  AND coalesce(report_status, '') NOT IN ('Out', 'Doubtful')
                GROUP BY season
                HAVING count(*) >= 200
                   AND count(*) FILTER (WHERE offense_snap_share_l8 IS NULL OR draftkings_offense_points_l8 IS NULL) > 0.10 * count(*)
            """,
        ),
        DataCheck(
            name="features_windows_hold_their_games",
            severity="error",
            description=(
                "The windows hold the games their counts say: on each team_game_features row, off_prior_games_l3, "
                "_l8 and _season are the last 3, the last 8 and the same season's of the team's core.team_game rows "
                f"of games with a score in core.game, from {_LOOKBACK_MIN_SEASON} on, that kicked off before the "
                "row's game, counted here from the core, and def_td_and_safety_events_per_game_l16 is the average of "
                "the touchdowns a DraftKings DST scores plus the safeties over the last 16 of them, computed here from "
                "the core, as every _l16 window over the team's own games is taken over the same games, and "
                "projected_qb_prior_starts_l16 and projected_qb_sack_rate_l8 are the games started, and the sacks over "
                "pass attempts and sacks, in the last 16 and the last 8 games of the row's projected_starting_qb_id "
                "(his core.player_game rows as a quarterback or with a pass attempt, of games with a score, from "
                f"{_LOOKBACK_MIN_SEASON} on, that kicked off before the row's game), computed here from the core, as "
                "every projected_qb_* window is taken over the same games of his; and on each "
                "player_game_features row prior_offense_games_l3, _l8 and _season are the same of his offensive games "
                "(his core.player_game rows with an offensive snap, a pass attempt, a sack, a carry or a target), and "
                "offense_snaps_ewma is the average of their offense_snaps (0 when empty) over the last 16 of them, "
                "each weighing 2^(-1/4) times the one after it, computed here from the core, as every _ewma column is "
                "taken over the same games and weights. "
                "Two windows that hold the same games hold the same value (empty alike, and floats within "
                f"{SAME_FLOAT_TOLERANCE} times the larger of 1 and their size), for every stem published at both: "
                "on a team_game_features row whose team played 3 (8) games earlier that season "
                "(off_prior_games_season), each _l3 (_l8) column is its _season column; the same on a "
                "player_game_features row with 3 (8) prior_offense_games_season; and on a player row whose windows "
                "hold one game (prior_offense_games_l8 = 1), each _l3, _l8 and _ewma column of a stem published at "
                "_l1 and _ewma is its _l1, and with two games, its _ewma weighs the later game 2^(1/4) times the "
                "earlier, a half-life of 4 games. The stems are read from the tables' own columns. Rows are the rows "
                "that fail, with their columns that differ"
            ),
            query=_windows_holding_the_same_games_differ_sql(
                team_features, list(team_column_types), player_features, list(player_column_types)
            ),
        ),
        DataCheck(
            name="features_source_counts_match_their_averages",
            severity="error",
            description=(
                "Each count of a player's last 8 offensive games that have a source's value agrees with the average of "
                "that value over the same games: it is 0 exactly when the average is empty, and at most the games his "
                "windows hold (prior_offense_games_l8). The count of a source whose values start in a later season "
                "than the tables, as Pro Football Reference's values and Next Gen Stats' rushing yards over expected "
                "do, is 0 on the rows of the seasons before. The counts, with their averages: "
                + "; ".join(
                    f"{source.count} with {source.average}"
                    + ("" if source.first_season is None else f", 0 before {source.first_season}")
                    for source in _SOURCE_COUNTS
                )
                + ". Rows are the rows that fail, with their counts that disagree"
            ),
            query=_source_counts_disagreeing_with_their_averages_sql(player_features),
        ),
        DataCheck(
            name="features_listed_starters_lead_their_position_in_snaps",
            severity="error",
            description=(
                "For each depth_source_kind with 100 or more played team-games whose chart lists a candidate, "
                f"is_listed_starter is true in each such team-game on at most {lineup_words}, on average on at least "
                f"0.98 times as many, and at least {least_share_words} listed starters were snap leaders at their "
                "position: fewer of their team's candidates there took more offense snaps in that game than starters "
                "are listed there"
            ),
            query=f"""
                WITH lineup AS (
                    SELECT *
                    FROM (VALUES {lineup_sql}) AS lineup(classic_position, starters_listed, least_share_among_snap_leaders)
                ),
                charted_team_games AS (
                    SELECT game_id, team, min(depth_source_kind) AS depth_source_kind
                    FROM read_parquet('{player_features}')
                    WHERE is_played AND depth_source_kind IS NOT NULL
                    GROUP BY game_id, team
                ),
                candidates_by_snaps AS (
                    SELECT game_id, team, classic_position, is_listed_starter,
                           rank() OVER (
                               PARTITION BY game_id, team, classic_position ORDER BY realized_offense_snaps DESC
                           ) AS snap_rank
                    FROM read_parquet('{player_features}')
                    WHERE is_played
                ),
                team_game_starters AS (
                    SELECT team_game.depth_source_kind, lineup.classic_position, lineup.starters_listed,
                           lineup.least_share_among_snap_leaders, team_game.game_id, team_game.team,
                           count(*) FILTER (WHERE c.is_listed_starter) AS listed_starters,
                           count(*) FILTER (WHERE c.is_listed_starter AND c.snap_rank <= lineup.starters_listed)
                               AS listed_starters_among_snap_leaders
                    FROM charted_team_games team_game
                    CROSS JOIN lineup
                    LEFT JOIN candidates_by_snaps c
                      ON c.game_id = team_game.game_id AND c.team = team_game.team AND c.classic_position = lineup.classic_position
                    GROUP BY ALL
                )
                SELECT depth_source_kind, classic_position, count(*) AS played_team_games,
                       round(avg(listed_starters), 4) AS listed_starters_per_team_game,
                       max(listed_starters) AS most_listed_starters_in_a_team_game,
                       round(sum(listed_starters_among_snap_leaders) / NULLIF(sum(listed_starters), 0), 4)
                           AS share_among_snap_leaders
                FROM team_game_starters
                GROUP BY depth_source_kind, classic_position, starters_listed, least_share_among_snap_leaders
                HAVING count(*) >= 100
                   AND (max(listed_starters) > starters_listed
                        OR avg(listed_starters) < 0.98 * starters_listed
                        OR sum(listed_starters_among_snap_leaders)
                           < least_share_among_snap_leaders * sum(listed_starters))
                ORDER BY depth_source_kind, classic_position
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
                "_PER_GAME_COLUMNS_WITHOUT_A_STEADY_LEAGUE_MEAN in nfl_lake/gold/features/builder.py are not held to the band, as "
                "their weekly ratio to the reference did not stay 4 standard deviations inside it when measured, or "
                "would not in the lake states measured (docs/DATA_VERIFICATION.md 3.4); "
                "features_per_game_league_means_four_sd_inside_the_band lists a held column whose ratio no longer does"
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
            name="features_projected_qb_pregame_integrity",
            severity="error",
            description="projected_starting_qb_id matches the actual starter in >= 88% of played team-games (>= 200 games), and in at most 60% of the 2016-2024 team-games whose starter differs from the team's previous game that season (>= 100 games), of which a pick made before kickoff gets about half",
            query=f"""
                WITH played_qbs AS (
                    SELECT team_row.game_id, team_row.season, team_row.week, team_row.team, team_row.kickoff_utc,
                           team_row.projected_starting_qb_id,
                           CASE WHEN team_row.is_designated_home THEN g.home_qb_id ELSE g.away_qb_id END AS actual_qb_id
                    FROM read_parquet('{team_features}') team_row
                    JOIN core.game g USING (game_id)
                    WHERE team_row.is_played
                ),
                with_prev AS (
                    SELECT *,
                           lag(actual_qb_id) OVER (PARTITION BY season, team ORDER BY kickoff_utc, game_id) AS prev_qb_id
                    FROM played_qbs
                )
                SELECT 'low_overall_accuracy' AS issue, count(*) AS games,
                       count(*) FILTER (WHERE projected_starting_qb_id = actual_qb_id) AS matched
                FROM with_prev
                HAVING count(*) >= 200
                   AND count(*) FILTER (WHERE projected_starting_qb_id = actual_qb_id) < 0.88 * count(*)
                UNION ALL
                SELECT 'weekly_era_switch_leakage', count(*),
                       count(*) FILTER (WHERE projected_starting_qb_id = actual_qb_id)
                FROM with_prev
                WHERE season BETWEEN 2016 AND 2024
                  AND prev_qb_id IS NOT NULL AND actual_qb_id != prev_qb_id
                HAVING count(*) >= 100
                   AND count(*) FILTER (WHERE projected_starting_qb_id = actual_qb_id) > 0.60 * count(*)
            """,
        ),
        DataCheck(
            name="features_projected_starting_qb_agrees_across_tables",
            severity="error",
            description="The player_game_features rows of a team-game with is_projected_starting_qb true are exactly the one row of its team_game_features projected_starting_qb_id, and none when that is empty",
            query=f"""
                WITH flagged AS (
                    SELECT game_id, team, list(gsis_id ORDER BY gsis_id) AS flagged_gsis_ids
                    FROM read_parquet('{player_features}')
                    WHERE is_projected_starting_qb
                    GROUP BY game_id, team
                )
                SELECT game_id, team, team_row.projected_starting_qb_id, f.flagged_gsis_ids
                FROM read_parquet('{team_features}') team_row
                FULL OUTER JOIN flagged f USING (game_id, team)
                WHERE f.flagged_gsis_ids IS DISTINCT FROM
                      CASE WHEN team_row.projected_starting_qb_id IS NOT NULL THEN [team_row.projected_starting_qb_id] END
                ORDER BY game_id, team
            """,
        ),
    ]
    if rebuilt_before_kickoff:
        weeks = ", ".join(rebuilt.week_label for rebuilt in rebuilt_before_kickoff)
        checks.append(
            DataCheck(
                name="features_known_before_kickoff",
                severity="error",
                description=(
                    f"Rebuilt from the core as it stood before the first kickoff of {weeks} (games not yet "
                    "scheduled then left out; from then on no score, weather, referee, quarterbacks who played, "
                    "retractable roof state, stat lines or plays; no later rosters, injury reports or depth charts, "
                    "and no betting lines of a later week's games; "
                    "that week's game-day inactives ACT; and each player label that holds the value of today moved "
                    "to another of its values), both tables equal this build exactly, on every column of the rows of "
                    "games before that week and on every column but the outcomes of that week's rows; and every "
                    "core.game column that is empty on all games not yet played is one the rebuilds hide. Rows are "
                    "the columns that differ, the rows in one build only, and such core.game columns, each with the "
                    "number of rows the two builds compared (for a core.game column, the games not yet played)"
                ),
                query=_differences_from_rebuilds_sql(connection, features_dir, core_dir, rebuilt_before_kickoff),
            )
        )
    return checks


FEATURE_TABLE_SPECS: tuple[TableSpec, ...] = (
    TableSpec(
        name="team_game_features",
        key_columns=("game_id", "team"),
        build=_build_team_game_features_table,
        null_rate_columns=(
            "team_implied_total",
            "projected_starting_qb_id",
            "off_plays_per_game_l8",
            "def_draftkings_dst_points_per_game_l8",
            "realized_draftkings_dst_points",
        ),
    ),
    TableSpec(
        name="player_game_features",
        key_columns=("game_id", "gsis_id"),
        build=_build_player_game_features_table,
        null_rate_columns=(
            "depth_source_kind",
            "offense_snap_share_l8",
            "receiving_target_share_l8",
            "expected_total_fantasy_points_l8",
            "realized_draftkings_offense_points",
        ),
    ),
)
FEATURE_TABLE_NAMES = tuple(spec.name for spec in FEATURE_TABLE_SPECS)


def _collect_features_extra_inputs(lake: LakeStore) -> dict[str, str]:
    dfs_game_line_path = lake.silver_dfs_dir / "dfs_game_line.parquet"
    if not dfs_game_line_path.is_file():
        return {}
    return {lake.relative_posix_path(dfs_game_line_path): compute_file_sha256(dfs_game_line_path)}


def list_changed_features_extra_inputs(lake: LakeStore, features_state: FeaturesState | None = None) -> list[str]:
    """Optional `silver/dfs` inputs for `gold/features` whose disk SHA-256 differs from `features_state.extra_inputs`."""
    state = lake.load_features_state() if features_state is None else features_state
    recorded = {} if state is None else state.extra_inputs
    return list_changed_extra_inputs(lake, recorded, _collect_features_extra_inputs(lake))


def build_feature_tables(
    lake: LakeStore,
    *,
    dry_run: bool = False,
    table_specs: Sequence[TableSpec] = FEATURE_TABLE_SPECS,
    link_file: Callable[[Path, Path], None] = os.link,
) -> BuildSummary:
    """Build every Classic feature table into staging, run checks, and publish only if all errors pass.

    `table_specs` build the tables, in the build and in each rebuild before a kickoff.
    """
    build_started = time.monotonic()
    started_at = utc_now()
    run_id = f"feat_{started_at:%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:4]}"
    run_staging_dir = lake.staging_dir / run_id
    staged_features_dir = run_staging_dir / "gold_features"

    with lake.acquire_lock("gold_features"):
        if not dry_run:
            recover_interrupted_features_publish(lake)
        core_damage = find_silver_nfl_damage(lake)
        if core_damage is not None:
            raise FeaturesBuildFailed(
                [f"data/silver/nfl needs repair before building features ({core_damage}); run silver build nfl"]
            )
        _require_core_inputs(lake)
        core_state = lake.load_core_state()
        core_run_id = core_state.run_id if core_state is not None else ""
        published_state = lake.load_features_state() if find_features_damage(lake) is None else None
        shutil.rmtree(run_staging_dir, ignore_errors=True)
        try:
            core_inputs = _hash_core_inputs(lake)
            extra_inputs = _collect_features_extra_inputs(lake)
            draftkings_sha256 = compute_file_sha256(DEFAULT_DRAFTKINGS_PATH)
            code_sha256 = hash_features_code()
            rebuilt_from_published_inputs = published_state is not None and (
                published_state.core_inputs,
                published_state.extra_inputs,
                published_state.code_sha256,
                published_state.draftkings_sha256,
                published_state.duckdb_version,
            ) == (core_inputs, extra_inputs, code_sha256, draftkings_sha256, duckdb.__version__)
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
            summary = finalize_layer_build(
                connection,
                lake,
                run_id=run_id,
                build_started=build_started,
                check_label="feature",
                layer_label="gold/features",
                state_filename="features_state.json",
                specs=table_specs,
                published_dir=lake.gold_features_dir,
                staged_dir=staged_features_dir,
                backup_dir=lake.gold_features_backup_dir,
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
                    draftkings_sha256=draftkings_sha256,
                    tables=tables,
                    code_sha256=code_sha256,
                    duckdb_version=duckdb.__version__,
                ),
                save_state=lake.save_features_state,
                save_quality_report=lake.save_features_quality_report,
                float_tolerance=0.0 if rebuilt_from_published_inputs else SAME_FLOAT_TOLERANCE,
                determinism_error_prefix=(
                    "the published feature tables were built from the same silver/nfl files with the same code, "
                    "DraftKings rules and DuckDB version, so a rebuild must change nothing, but"
                    if rebuilt_from_published_inputs
                    else None
                ),
            )
            return summary
        finally:
            shutil.rmtree(run_staging_dir, ignore_errors=True)


def find_features_damage(lake: LakeStore) -> str | None:
    """Return a short reason when `data/gold/features/` does not match `features_state.json`, or None when intact.

    Unlike a silver/nfl folder, a gold/features folder that holds feature files without a `features_state.json` is
    damaged.
    """
    return find_layer_damage(
        lake,
        FEATURE_TABLE_SPECS,
        lake.gold_features_dir,
        lake.gold_features_backup_dir,
        lake.load_features_state,
        layer_label="gold/features",
        state_filename="features_state.json",
        require_state_if_files_exist=True,
    )


def features_needs_rebuild(lake: LakeStore, *, after_recovery: bool = False) -> str | None:
    """Return a short reason why `data/gold/features/` needs rebuilding, or None when intact and current.

    With `after_recovery`, damage that `recover_interrupted_features_publish` repairs is no reason, since `sync` runs
    that recovery before it looks. While `data/silver/nfl/` needs repair (`find_silver_nfl_damage`, with the same
    `after_recovery`) the silver/nfl inputs are not compared: `silver build nfl` repairs them first, and the features
    are judged against the record it writes.
    """
    damage = find_features_damage(lake)
    if damage is not None and after_recovery and recovery_restores_recorded_features(lake):
        damage = None
    features_state = lake.load_features_state() if damage is None else None
    return layer_needs_rebuild(
        damage=damage,
        state=features_state,
        layer_label="gold/features",
        list_changed_inputs=lambda: (
            []
            if find_silver_nfl_damage(lake, after_recovery=after_recovery) is not None
            else [
                *list_changed_core_inputs(lake, features_state),
                *list_changed_features_extra_inputs(lake, features_state),
            ]
        ),
        input_label="silver/nfl",
        was_built_by_this_code=lambda: features_was_built_by_this_code(features_state),
        code_mismatch_reason="gold/features was built by other nfl_lake code or DraftKings rules",
    )


def verify_feature_tables(lake: LakeStore, *, deep: bool = False, snapshot: bool = False) -> tuple[int, list[str]]:
    """Verify published `data/gold/features/` tables against `features_state.json`, `data/silver/nfl/`, and checks.

    Tables that other `nfl_lake` code or DraftKings rules built are an error unless `snapshot` is set.
    """

    def preflight_errors(features_state: FeaturesState) -> list[str]:
        changed_core = list_changed_core_inputs(lake, features_state)
        if changed_core:
            return [
                (
                    f"gold/features was built at {features_state.built_at} from an earlier silver/nfl layer, "
                    f"such as {changed_core[0]}; run gold build features"
                )
            ]
        changed_extra = list_changed_features_extra_inputs(lake, features_state)
        if changed_extra:
            return [
                (
                    f"gold/features was built at {features_state.built_at} from an earlier silver/dfs input, "
                    f"such as {changed_extra[0]}; run gold build features"
                )
            ]
        if not snapshot and not features_was_built_by_this_code(features_state):
            return [
                (
                    f"gold/features was built at {features_state.built_at} by other nfl_lake code or DraftKings rules "
                    "than this checkout's; run gold build features"
                )
            ]
        return []

    return verify_layer_tables(
        lake,
        FEATURE_TABLE_SPECS,
        lake.gold_features_dir,
        lake.load_features_state(),
        deep=deep,
        build_command="gold build features",
        layer_label="gold/features",
        state_filename="features_state.json",
        preflight_errors=preflight_errors,
        build_checks=lambda conn, _state: build_feature_validation_checks(
            lake.gold_features_dir, lake.silver_nfl_dir, conn
        ),
    )
