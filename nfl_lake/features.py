"""Build the pre-kickoff Classic feature and target tables into `data/features/`, gated by publish-time checks.

Tables built from `data/core/` (`2015` lookback buffer + `2016+` published rows) and `catalog/draftkings.yml`:
- `team_game_features.parquet`    key: game_id, team (2 rows per 2016+ game; Classic DST + team/matchup context)
- `player_game_features.parquet`  key: game_id, gsis_id (pre-kickoff 53-man + depth-chart QB/RB/WR/TE candidates)

Every table is built into `_staging/<run_id>/features/` first. Only if every `error` check passes is that folder
published, by two renames (`features/` to `_features_backup/`, then the staged folder to `features/`), and recorded in
`manifest/features_state.json`, with the checksums of the files of the core tables the build reads and of the
DraftKings rule file, and in `manifest/features_quality_report.json`.
"""

from __future__ import annotations

import logging
import shutil
import time
import uuid
from pathlib import Path
from typing import NamedTuple

import duckdb

from .changes import SAME_FLOAT_TOLERANCE, format_table_change
from .checks import DataCheck, format_check_outcome, run_checks
from .core import (
    CORE_TABLE_SPECS,
    BuildFailed,
    BuildSummary,
    TableSpec,
    assemble_quality_report,
    build_tables,
    compare_with_published,
    find_core_damage,
    find_layer_damage,
    profile_tables,
    publish_staged_tables,
    record_tables,
    verify_layer_files,
    verify_layer_rows,
)
from .draftkings import (
    DEFAULT_DRAFTKINGS_PATH,
    dst_points_sql,
    dst_touchdowns_sql,
    load_draftkings_rules,
    offense_points_sql,
)
from .sql import STRICT_MIN_SEASON, open_utc_duckdb, skill_position_sql, sql_path, write_cleaned_text_parquet
from .store import (
    FeaturesState,
    LakeStore,
    compute_file_sha256,
    format_utc_iso,
    hash_features_code,
    list_changed_core_inputs,
    recover_interrupted_features_publish,
    recovery_restores_recorded_features,
    utc_now,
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
    layer = "features"


def _depth_chart_listing_is_candidate_sql(*, listing: str, season: str, week: str) -> str:
    return f"""(
                pwa.roster_status IS NULL
                OR pwa.roster_status IN ('ACT', 'INA')
                OR ({season} = 2016 AND coalesce(pwa.report_status, '') != 'Out')
            )
              AND NOT EXISTS (
                SELECT 1
                FROM core.player_week_availability other
                WHERE other.season = {season} AND other.week = {week} AND other.gsis_id = {listing}.gsis_id
                  AND other.team != {listing}.team AND other.roster_status IN ('ACT', 'INA')
            )"""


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
                g.location,
                (coalesce(g.div_game, 0) = 1) AS is_division_game,
                g.roof,
                CASE WHEN g.roof IN ('dome', 'closed') THEN true
                     WHEN g.roof IS NOT NULL THEN false END AS is_indoors,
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


def _over_window(aggregate: str, value: str, window: str) -> str:
    if window == "season":
        # DuckDB adds up a window frame of over 16 rows in an order that changes with the thread count and other rows,
        # so a season window aggregates a list of its frame in game order (docs/DATA_VERIFICATION.md 3.4).
        return f"list_{aggregate}(list({value} ORDER BY kickoff_utc, game_id) OVER ws)"
    return f"{aggregate}({value}) OVER {_ROLLING_WINDOWS[window]}"


def _windowed_stat_sql(stat: _WindowedStat, window: str) -> str:
    if stat.per is not None:
        per_where_value_known = f"CASE WHEN {stat.value} IS NOT NULL THEN {stat.per} ELSE 0 END"
        return (
            f"{_over_window('sum', stat.value, window)}"
            f" / NULLIF({_over_window('sum', per_where_value_known, window)}, 0)"
        )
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


_TEAM_WINDOWED_STATS = (
    _WindowedStat("off_plays_per_game", "off_plays", ("l3", "l8", "season")),
    _WindowedStat("off_neutral_pass_rate", "neutral_pass_plays", ("l3", "l8", "season"), per="neutral_scrimmage_plays"),
    _WindowedStat("off_pass_rate_over_expected", "pass_oe_avg", ("l8",)),
    _WindowedStat("off_dropbacks_per_game", "off_dropbacks", ("l3", "l8", "season")),
    _WindowedStat("off_carries_per_game", "off_carries", ("l3", "l8", "season")),
    _WindowedStat("off_redzone_plays_per_game", "off_redzone_plays", ("l8",)),
    _WindowedStat("off_goalline_plays_per_game", "off_goalline_plays", ("l8",)),
    _WindowedStat("off_epa_per_play", "off_epa_per_play", ("l3", "l8", "season")),
    _WindowedStat("off_pass_epa_per_dropback", "off_pass_epa_sum", ("l8",), per="off_dropbacks"),
    _WindowedStat("off_rush_epa_per_carry", "off_rush_epa_sum", ("l8",), per="off_carries"),
    _WindowedStat("off_points_per_game", "off_points", ("l3", "l8", "season")),
    _WindowedStat("off_sack_rate_suffered", "off_sacks_suffered", ("l3", "l8", "season"), per="off_dropbacks"),
    _WindowedStat("off_pressure_rate_allowed", "off_pressured_passes", ("l8",), per="off_charted_pressure_passes"),
    _WindowedStat("off_interception_rate_thrown", "off_interceptions", ("l8",), per="off_attempts"),
    _WindowedStat("off_turnovers_per_game", "off_turnovers", ("l8",)),
    _WindowedStat("def_draftkings_dst_points_per_game", "def_draftkings_dst_points", ("l3", "l8", "season")),
    _WindowedStat(
        "def_points_allowed_excluding_offense_per_game", "def_points_allowed_excluding_offense", ("l3", "l8", "season")
    ),
    _WindowedStat("def_sacks_per_game", "def_sacks", ("l3", "l8", "season")),
    _WindowedStat("def_sack_rate_forced", "def_sacks", ("l8", "season"), per="opp_dropbacks_faced"),
    _WindowedStat("def_pressure_rate_forced", "def_pressures_forced", ("l8",), per="def_charted_pressure_passes"),
    _WindowedStat("def_interceptions_per_game", "def_interceptions", ("l8",)),
    _WindowedStat("def_fumble_recoveries_per_game", "def_fumble_recoveries", ("l8",)),
    _WindowedStat("def_takeaways_per_game", "def_takeaways", ("l3", "l8", "season")),
    _WindowedStat("def_td_and_safety_events_per_game", "def_td_and_safety_events", ("l16",)),
    _WindowedStat("def_epa_per_play_allowed", "def_epa_per_play_allowed", ("l3", "l8", "season")),
    _WindowedStat("def_pass_epa_allowed_per_dropback", "def_pass_epa_allowed_sum", ("l8",), per="opp_dropbacks_faced"),
    _WindowedStat("def_rush_epa_allowed_per_carry", "def_rush_epa_allowed_sum", ("l8",), per="opp_carries_faced"),
    _WindowedStat("def_redzone_td_rate_allowed", "def_redzone_tds_allowed", ("l8",), per="def_redzone_plays_faced"),
    _WindowedStat("def_qb_draftkings_points_allowed_per_game", "def_qb_draftkings_points_allowed", ("l8", "season")),
    _WindowedStat("def_rb_draftkings_points_allowed_per_game", "def_rb_draftkings_points_allowed", ("l8", "season")),
    _WindowedStat("def_rb_rushing_yards_allowed_per_game", "def_rb_rushing_yards_allowed", ("l8",)),
    _WindowedStat("def_rb_targets_allowed_per_game", "def_rb_targets_allowed", ("l8",)),
    _WindowedStat("def_wr_draftkings_points_allowed_per_game", "def_wr_draftkings_points_allowed", ("l8", "season")),
    _WindowedStat("def_wr_targets_allowed_per_game", "def_wr_targets_allowed", ("l8",)),
    _WindowedStat("def_te_draftkings_points_allowed_per_game", "def_te_draftkings_points_allowed", ("l8", "season")),
    _WindowedStat("def_te_targets_allowed_per_game", "def_te_targets_allowed", ("l8",)),
)
_PLAYER_WINDOWED_STATS = (
    _WindowedStat("offense_snaps", "offense_snaps", ("l1", "l3", "l8", "season")),
    _WindowedStat("offense_snap_share", "offense_snap_share", ("l1", "l3", "l8", "season", "ewma")),
    _WindowedStat("pass_attempts", "pass_attempts", ("l1", "l3", "l8", "season")),
    _WindowedStat("completions", "completions", ("l8",)),
    _WindowedStat("completion_rate", "completions", ("l8",), per="pass_attempts"),
    _WindowedStat("passing_yards", "passing_yards", ("l3", "l8", "season")),
    _WindowedStat("yards_per_attempt", "passing_yards", ("l8",), per="pass_attempts"),
    _WindowedStat("passing_tds", "passing_tds", ("l8",)),
    _WindowedStat("passing_interceptions", "passing_interceptions", ("l8",)),
    _WindowedStat("passing_air_yards", "passing_air_yards", ("l8",)),
    _WindowedStat("passing_epa_per_dropback", "passing_epa", ("l8",), per="dropbacks"),
    _WindowedStat("passing_cpoe", "passing_cpoe * pass_attempts", ("l8",), per="pass_attempts"),
    _WindowedStat("carries", "carries", ("l1", "l3", "l8", "season")),
    _WindowedStat("team_carry_share", "coalesce(team_carry_share, 0.0)", ("l3", "l8", "season")),
    _WindowedStat("rushing_yards", "rushing_yards", ("l3", "l8", "season")),
    _WindowedStat("yards_per_carry", "rushing_yards", ("l8",), per="carries"),
    _WindowedStat("rushing_tds", "rushing_tds", ("l8",)),
    _WindowedStat("rushing_epa_per_carry", "rushing_epa", ("l8",), per="carries"),
    _WindowedStat("targets", "targets", ("l1", "l3", "l8", "season")),
    _WindowedStat("receiving_target_share", "coalesce(target_share, 0.0)", ("l1", "l3", "l8", "season", "ewma")),
    _WindowedStat("receptions", "receptions", ("l3", "l8", "season")),
    _WindowedStat("catch_rate", "receptions", ("l8",), per="targets"),
    _WindowedStat("receiving_yards", "receiving_yards", ("l3", "l8", "season")),
    _WindowedStat("yards_per_target", "receiving_yards", ("l8",), per="targets"),
    _WindowedStat("air_yards_share", "coalesce(air_yards_share, 0.0)", ("l8",)),
    _WindowedStat("weighted_opportunity_rating", "coalesce(wopr, 0.0)", ("l8",)),
    _WindowedStat("receiving_tds", "receiving_tds", ("l8",)),
    _WindowedStat("receiving_epa_per_target", "receiving_epa", ("l8",), per="targets"),
    _WindowedStat("redzone_pass_attempts", "redzone_pass_attempts", ("l8",)),
    _WindowedStat("inside_10_pass_attempts", "inside_10_pass_attempts", ("l8",)),
    _WindowedStat("redzone_carries", "redzone_carries", ("l8",)),
    _WindowedStat("goalline_carries", "goalline_carries", ("l8",)),
    _WindowedStat("redzone_targets", "redzone_targets", ("l8",)),
    _WindowedStat("inside_10_targets", "inside_10_targets", ("l8",)),
    _WindowedStat("team_redzone_opportunity_share", "redzone_opportunities", ("l8",), per="team_redzone_opportunities"),
    _WindowedStat(
        "prior_games_with_expected_fantasy_points", "expected_total_fantasy_points", ("l8",), aggregate="count"
    ),
    _WindowedStat("expected_total_fantasy_points", "expected_total_fantasy_points", ("l3", "l8")),
    _WindowedStat("expected_receptions", "expected_receptions", ("l8",)),
    _WindowedStat("expected_total_touchdowns", "expected_total_touchdowns", ("l8",)),
    _WindowedStat("fantasy_points_over_expected", "fantasy_points_over_expected", ("l8",)),
    _WindowedStat("ngs_passing_aggressiveness", "ngs_passing_aggressiveness", ("l8",)),
    _WindowedStat("ngs_rushing_yards_over_expected_per_carry", "ngs_rushing_yards_over_expected_per_carry", ("l8",)),
    _WindowedStat("ngs_receiving_separation_yards", "ngs_receiving_separation_yards", ("l8",)),
    _WindowedStat("ngs_yards_after_catch_over_expected", "ngs_yards_after_catch_over_expected", ("l8",)),
    _WindowedStat("pfr_passing_pressure_rate", "pfr_passing_pressure_rate", ("l8",)),
    _WindowedStat("pfr_rushing_yards_after_contact_per_carry", "pfr_rushing_yards_after_contact_per_carry", ("l8",)),
    _WindowedStat("pfr_receiving_drop_rate", "pfr_receiving_drop_rate", ("l8",)),
    _WindowedStat("draftkings_offense_points", "draftkings_offense_points", ("l1", "l3", "l8", "season", "ewma")),
    _WindowedStat(
        "draftkings_offense_points_standard_deviation", "draftkings_offense_points", ("l8",), aggregate="stddev_samp"
    ),
    _WindowedStat("draftkings_offense_points_max", "draftkings_offense_points", ("l8",), aggregate="max"),
    _WindowedStat("hit_300_passing_yards_rate", "hit_300_passing_yards", ("l16",)),
    _WindowedStat("hit_100_rushing_yards_rate", "hit_100_rushing_yards", ("l16",)),
    _WindowedStat("hit_100_receiving_yards_rate", "hit_100_receiving_yards", ("l16",)),
)


def _write_feature_parquet(connection: duckdb.DuckDBPyConnection, query: str, dest_path: Path) -> int:
    # From DuckDB's default thread count a build can run out of memory under a 2 GB memory_limit, and DuckDB adds up
    # a window frame of over 16 rows in an order that depends on the thread count (docs/DATA_VERIFICATION.md 3.4).
    connection.execute("SET threads = 1")
    return write_cleaned_text_parquet(connection, query, dest_path)


def _require_core_inputs(lake: LakeStore) -> None:
    core_dir = lake.core_dir
    missing: list[str] = []
    for spec in CORE_TABLE_SPECS:
        if spec.name not in _CORE_TABLES_READ:
            continue
        if not spec.list_files(core_dir):
            missing.append(spec.name)
    if missing:
        raise FeaturesBuildFailed(
            [f"missing core table(s) needed to build features: {', '.join(missing)}; run build-core first"]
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
        for file_path in spec.list_files(lake.core_dir)
    }


def features_was_built_by_this_code(features_state: FeaturesState) -> bool:
    if features_state.code_sha256 != hash_features_code():
        return False
    return features_state.draftkings_sha256 == compute_file_sha256(DEFAULT_DRAFTKINGS_PATH)


def _build_team_game_features_table(
    connection: duckdb.DuckDBPyConnection, core_dir: Path, staged_features_dir: Path
) -> int:
    _register_core_views(connection, core_dir)
    rules = load_draftkings_rules()

    draftkings_dst_points_expr = dst_points_sql(rules, alias="tg")
    draftkings_offense_points_expr = offense_points_sql(rules, alias="pg")

    qb_listing_is_candidate = _depth_chart_listing_is_candidate_sql(listing="gdc", season="gdc.season", week="gdc.week")

    query = f"""
        WITH team_games AS ({_TEAM_GAMES_SQL}),
        dc_qbs AS (
            SELECT
                gdc.game_id,
                gdc.team,
                gdc.gsis_id,
                min(gdc.depth_rank) AS best_rank,
                pwa.roster_status,
                pwa.report_status
            FROM core.game_depth_chart gdc
            LEFT JOIN core.player_week_availability pwa
              ON pwa.season = gdc.season AND pwa.week = gdc.week
             AND pwa.team = gdc.team AND pwa.gsis_id = gdc.gsis_id
            WHERE gdc.formation = 'Offense' AND gdc.depth_position = 'QB' AND gdc.gsis_id IS NOT NULL
              AND {qb_listing_is_candidate}
            GROUP BY gdc.game_id, gdc.team, gdc.gsis_id, pwa.roster_status, pwa.report_status
        ),
        expected_qb_by_game AS (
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
                ) AS expected_starting_qb_id
            FROM dc_qbs
            GROUP BY game_id, team
        ),
        qb_played_history AS (
            SELECT
                pg.gsis_id,
                sched.kickoff_utc,
                pg.game_id,
                CAST(coalesce(pg.attempts, 0) + coalesce(pg.sacks_suffered, 0) AS DOUBLE) AS dropbacks,
                CAST(coalesce(pg.attempts, 0) AS DOUBLE) AS attempts,
                CAST(coalesce(pg.sacks_suffered, 0) AS DOUBLE) AS sacks_suffered,
                CAST(coalesce(pg.passing_interceptions, 0) AS DOUBLE) AS interceptions,
                pg.passing_epa AS passing_epa,
                (sched.played_actual_qb_id = pg.gsis_id) AS was_starter
            FROM core.player_game pg
            JOIN team_games sched ON sched.game_id = pg.game_id AND sched.team = pg.team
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
                sum(sacks_suffered) OVER w8 / NULLIF(sum(dropbacks) OVER w8, 0) AS sack_rate_l8,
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
                avg(pl.pass_oe ORDER BY pl.play_id) FILTER (WHERE pl.play_type IN ('pass', 'run')) AS pass_oe_avg,
                CAST(count(*) FILTER (WHERE coalesce(pl.qb_dropback, 0) = 1) AS DOUBLE) AS dropbacks,
                CAST(count(*) FILTER (WHERE pl.play_type IN ('pass', 'run') AND pl.yardline_100 <= 20) AS DOUBLE) AS redzone_plays,
                CAST(count(*) FILTER (WHERE pl.play_type IN ('pass', 'run') AND pl.yardline_100 <= 5) AS DOUBLE) AS goalline_plays,
                CAST(count(*) FILTER (WHERE pl.play_type IN ('pass', 'run') AND pl.yardline_100 <= 20 AND coalesce(CAST(pl.touchdown AS INTEGER), 0) = 1) AS DOUBLE) AS redzone_tds,
                avg(pl.epa ORDER BY pl.play_id) FILTER (WHERE pl.play_type IN ('pass', 'run')) AS epa_per_play,
                CAST(count(*) FILTER (WHERE pl.play_type = 'pass' AND coalesce(pl.was_pressure, false)) AS DOUBLE) AS pressured_passes,
                CAST(count(*) FILTER (WHERE pl.play_type = 'pass' AND pl.was_pressure IS NOT NULL) AS DOUBLE) AS charted_pressure_passes
            FROM core.play pl
            WHERE pl.season >= {_LOOKBACK_MIN_SEASON} AND pl.posteam IS NOT NULL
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
                coalesce(offense_plays.scrimmage_plays, CAST(coalesce(tg.attempts, 0) + coalesce(tg.sacks_suffered, 0) + coalesce(tg.carries, 0) AS DOUBLE)) AS off_plays,
                offense_plays.neutral_pass_plays,
                offense_plays.neutral_scrimmage_plays,
                offense_plays.pass_oe_avg,
                CAST(coalesce(tg.attempts, 0) + coalesce(tg.sacks_suffered, 0) AS DOUBLE) AS off_dropbacks,
                CAST(coalesce(tg.attempts, 0) AS DOUBLE) AS off_attempts,
                CAST(coalesce(tg.carries, 0) AS DOUBLE) AS off_carries,
                coalesce(offense_plays.redzone_plays, 0.0) AS off_redzone_plays,
                coalesce(offense_plays.goalline_plays, 0.0) AS off_goalline_plays,
                offense_plays.epa_per_play AS off_epa_per_play,
                tg.passing_epa AS off_pass_epa_sum,
                tg.rushing_epa AS off_rush_epa_sum,
                CAST(tg.points_scored AS DOUBLE) AS off_points,
                CAST(coalesce(tg.sacks_suffered, 0) AS DOUBLE) AS off_sacks_suffered,
                offense_plays.pressured_passes AS off_pressured_passes,
                offense_plays.charted_pressure_passes AS off_charted_pressure_passes,
                CAST(coalesce(tg.passing_interceptions, 0) AS DOUBLE) AS off_interceptions,
                CAST(coalesce(tg.passing_interceptions, 0) AS DOUBLE) + coalesce(CAST(tg.fumbles_lost_total AS DOUBLE), 0.0) AS off_turnovers,
                {draftkings_dst_points_expr} AS def_draftkings_dst_points,
                CAST(tg.points_allowed_excluding_offense AS DOUBLE) AS def_points_allowed_excluding_offense,
                CAST(coalesce(tg.team_def_sacks, 0) AS DOUBLE) AS def_sacks,
                CAST(coalesce(opp_tg.attempts, 0) + coalesce(opp_tg.sacks_suffered, 0) AS DOUBLE) AS opp_dropbacks_faced,
                opponent_offense_plays.pressured_passes AS def_pressures_forced,
                opponent_offense_plays.charted_pressure_passes AS def_charted_pressure_passes,
                CAST(coalesce(tg.def_interceptions, 0) AS DOUBLE) AS def_interceptions,
                CAST(coalesce(tg.fumble_recovery_opp, 0) AS DOUBLE) AS def_fumble_recoveries,
                CAST(coalesce(tg.def_interceptions, 0) + coalesce(tg.fumble_recovery_opp, 0) AS DOUBLE) AS def_takeaways,
                {dst_touchdowns_sql(alias="tg")} + CAST(coalesce(tg.def_safeties, 0) AS DOUBLE) AS def_td_and_safety_events,
                opponent_offense_plays.epa_per_play AS def_epa_per_play_allowed,
                opp_tg.passing_epa AS def_pass_epa_allowed_sum,
                opp_tg.rushing_epa AS def_rush_epa_allowed_sum,
                CAST(coalesce(opp_tg.carries, 0) AS DOUBLE) AS opp_carries_faced,
                opponent_offense_plays.redzone_tds AS def_redzone_tds_allowed,
                opponent_offense_plays.redzone_plays AS def_redzone_plays_faced,
                coalesce(allowed.qb_draftkings_points_allowed, 0.0) AS def_qb_draftkings_points_allowed,
                coalesce(allowed.rb_draftkings_points_allowed, 0.0) AS def_rb_draftkings_points_allowed,
                coalesce(allowed.rb_rushing_yards_allowed, 0.0) AS def_rb_rushing_yards_allowed,
                coalesce(allowed.rb_targets_allowed, 0.0) AS def_rb_targets_allowed,
                coalesce(allowed.wr_draftkings_points_allowed, 0.0) AS def_wr_draftkings_points_allowed,
                coalesce(allowed.wr_targets_allowed, 0.0) AS def_wr_targets_allowed,
                coalesce(allowed.te_draftkings_points_allowed, 0.0) AS def_te_draftkings_points_allowed,
                coalesce(allowed.te_targets_allowed, 0.0) AS def_te_targets_allowed
            FROM team_games sched
            JOIN core.team_game tg
              ON tg.game_id = sched.game_id AND tg.team = sched.team
            LEFT JOIN core.team_game opp_tg
              ON opp_tg.game_id = sched.game_id AND opp_tg.team = sched.opponent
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
                sched.game_id,
                sched.team,
                sched.opponent,
                sched.season,
                sched.week,
                sched.game_type,
                sched.kickoff_utc,
                sched.is_played,
                sched.is_designated_home,
                sched.location,
                sched.is_division_game,
                sched.roof,
                sched.is_indoors,
                sched.surface,
                sched.team_rest_days,
                sched.opponent_rest_days,
                sched.rest_days_advantage,
                sched.is_short_week,
                sched.is_post_bye,
                sched.favored_by,
                sched.total_line,
                sched.team_implied_total,
                sched.opponent_implied_total,
                sched.team_vig_free_win_probability,
                eqb.expected_starting_qb_id,
                CASE
                    WHEN eqb.expected_starting_qb_id IS NOT NULL AND tc.last_played_qb_id IS NOT NULL
                    THEN eqb.expected_starting_qb_id != tc.last_played_qb_id
                END AS is_expected_qb_change,
                coalesce(qb_history.prior_starts_l16, 0) AS expected_qb_prior_starts_l16,
                qb_history.pass_epa_per_dropback_l8 AS expected_qb_pass_epa_per_dropback_l8,
                qb_history.sack_rate_l8 AS expected_qb_sack_rate_l8,
                qb_history.interception_rate_l8 AS expected_qb_interception_rate_l8,
                coalesce(tc.off_prior_games_l3, 0) AS off_prior_games_l3,
                coalesce(tc.off_prior_games_l8, 0) AS off_prior_games_l8,
                coalesce(ts.off_prior_games_season, 0) AS off_prior_games_season,
                {_window_columns(_TEAM_WINDOWED_STATS, rolling="tc", season="ts")}
            FROM team_games sched
            LEFT JOIN expected_qb_by_game eqb ON eqb.game_id = sched.game_id AND eqb.team = sched.team
            ASOF LEFT JOIN team_rolling_cross tc
              ON tc.team = sched.team AND tc.kickoff_utc < sched.kickoff_utc
            ASOF LEFT JOIN team_rolling_season ts
              ON ts.team = sched.team AND ts.season = sched.season AND ts.kickoff_utc < sched.kickoff_utc
            ASOF LEFT JOIN qb_rolling qb_history
              ON qb_history.gsis_id = eqb.expected_starting_qb_id AND qb_history.kickoff_utc < sched.kickoff_utc
            WHERE sched.season >= {STRICT_MIN_SEASON}
        )
        SELECT
            oc.*,
            opp.off_dropbacks_per_game_l8 AS opp_off_dropbacks_per_game_l8,
            opp.off_sack_rate_suffered_l8 AS opp_off_sack_rate_suffered_l8,
            opp.off_pressure_rate_allowed_l8 AS opp_off_pressure_rate_allowed_l8,
            opp.off_interception_rate_thrown_l8 AS opp_off_interception_rate_thrown_l8,
            opp.off_turnovers_per_game_l8 AS opp_off_turnovers_per_game_l8,
            opp.is_expected_qb_change AS opp_is_expected_qb_change,
            opp.expected_qb_sack_rate_l8 AS opp_expected_qb_sack_rate_l8,
            opp.expected_qb_interception_rate_l8 AS opp_expected_qb_interception_rate_l8,
            CASE WHEN oc.is_played THEN CAST(tg.team_def_sacks AS DOUBLE) END AS target_dst_sacks,
            CASE WHEN oc.is_played THEN CAST(tg.def_interceptions AS DOUBLE) END AS target_dst_interceptions,
            CASE WHEN oc.is_played THEN CAST(tg.fumble_recovery_opp AS DOUBLE) END AS target_dst_fumble_recoveries,
            CASE WHEN oc.is_played THEN CAST(tg.def_safeties AS DOUBLE) END AS target_dst_safeties,
            CASE WHEN oc.is_played THEN {dst_touchdowns_sql(alias="tg")} END AS target_dst_touchdowns,
            CASE WHEN oc.is_played THEN CAST(
                coalesce(tg.def_punt_blocks, 0) + coalesce(tg.def_pat_blocks, 0) + coalesce(tg.def_fg_blocks, 0)
                AS DOUBLE
            ) END AS target_dst_blocked_kicks,
            CASE WHEN oc.is_played THEN CAST(tg.def_2pt_made AS DOUBLE) END AS target_dst_two_point_returns,
            CASE WHEN oc.is_played THEN CAST(tg.points_allowed_excluding_offense AS DOUBLE) END
                AS target_points_allowed_excluding_offense,
            CASE WHEN oc.is_played THEN {draftkings_dst_points_expr} END AS target_draftkings_dst_points
        FROM own_context oc
        LEFT JOIN own_context opp ON opp.game_id = oc.game_id AND opp.team = oc.opponent
        LEFT JOIN core.team_game tg
          ON oc.is_played AND tg.game_id = oc.game_id AND tg.team = oc.team
        ORDER BY oc.game_id, oc.team
    """
    return _write_feature_parquet(connection, query, staged_features_dir / "team_game_features.parquet")


def _build_player_game_features_table(
    connection: duckdb.DuckDBPyConnection, core_dir: Path, staged_features_dir: Path
) -> int:
    _register_core_views(connection, core_dir)
    rules = load_draftkings_rules()
    team_features_path = staged_features_dir / "team_game_features.parquet"

    draftkings_offense_points_expr = offense_points_sql(rules, alias="pg")
    pass_bonus_threshold = rules.offense.passing_300_yards_bonus.threshold
    rush_bonus_threshold = rules.offense.rushing_100_yards_bonus.threshold
    rec_bonus_threshold = rules.offense.receiving_100_yards_bonus.threshold

    listing_is_candidate = _depth_chart_listing_is_candidate_sql(listing="dc", season="tg.season", week="tg.week")

    query = f"""
        WITH team_games AS ({_TEAM_GAMES_SQL}),
        played_team_seq AS (
            SELECT
                game_id,
                team,
                season,
                kickoff_utc,
                row_number() OVER (PARTITION BY team ORDER BY kickoff_utc, game_id) AS team_played_seq
            FROM team_games
            WHERE is_played
        ),
        dc_skill AS (
            SELECT
                gdc.game_id,
                gdc.team,
                gdc.gsis_id,
                gdc.source_kind AS depth_source_kind,
                gdc.depth_rank AS slot_depth_rank,
                gdc.depth_position = 'FB' AS is_listed_fullback,
                gdc.full_name AS depth_chart_full_name,
                CASE
                    WHEN gdc.depth_position = 'QB' THEN 'QB'
                    WHEN gdc.depth_position IN ('RB', 'FB', 'HB') THEN 'RB'
                    WHEN gdc.depth_position IN ('WR', 'LWR', 'RWR', 'SWR') THEN 'WR'
                    WHEN gdc.depth_position = 'TE' THEN 'TE'
                END AS depth_chart_classic_position
            FROM core.game_depth_chart gdc
            WHERE gdc.formation = 'Offense'
              AND gdc.depth_position IN ('QB', 'RB', 'FB', 'HB', 'WR', 'LWR', 'RWR', 'SWR', 'TE')
              AND gdc.gsis_id IS NOT NULL
            QUALIFY row_number() OVER (
                PARTITION BY gdc.game_id, gdc.team, gdc.gsis_id
                ORDER BY gdc.depth_rank, gdc.pos_slot, gdc.depth_position
            ) = 1
        ),
        pwa_team_weeks AS (
            SELECT DISTINCT season, week, team
            FROM core.player_week_availability
        ),
        candidate_keys AS (
            SELECT tg.game_id, tg.team, pwa.gsis_id
            FROM (SELECT game_id, season, week, team FROM team_games WHERE season >= {STRICT_MIN_SEASON}) tg
            JOIN core.player_week_availability pwa
              ON pwa.season = tg.season AND pwa.week = tg.week AND pwa.team = tg.team
            WHERE pwa.roster_position IN ('QB', 'RB', 'WR', 'TE')
              AND pwa.roster_status IN ('ACT', 'INA')
            UNION
            SELECT tg.game_id, tg.team, dc.gsis_id
            FROM (SELECT game_id, season, week, team FROM team_games WHERE season >= {STRICT_MIN_SEASON}) tg
            JOIN dc_skill dc
              ON dc.game_id = tg.game_id AND dc.team = tg.team
            LEFT JOIN core.player_week_availability pwa
              ON pwa.season = tg.season AND pwa.week = tg.week
             AND pwa.team = tg.team AND pwa.gsis_id = dc.gsis_id
            WHERE {listing_is_candidate}
        ),
        candidates_raw AS (
            SELECT
                tg.game_id,
                tg.season,
                tg.week,
                tg.game_type,
                tg.gameday,
                tg.kickoff_utc,
                tg.team,
                tg.opponent,
                tg.is_played,
                ck.gsis_id,
                coalesce(
                    CASE WHEN pwa.roster_position IN ('QB', 'RB', 'WR', 'TE') THEN pwa.roster_position END,
                    dc.depth_chart_classic_position
                ) AS classic_position,
                CASE
                    WHEN ptw.team IS NULL OR pwa.roster_status IN ('ACT', 'INA') THEN true
                    ELSE false
                END AS on_active_roster,
                pwa.report_status,
                pwa.practice_status,
                coalesce(pwa.practice_primary_injury = 'Not injury related - resting player', false) AS is_resting_veteran,
                dc.depth_source_kind,
                dc.slot_depth_rank,
                coalesce(dc.is_listed_fullback, false) AS is_listed_fullback,
                dc.depth_chart_full_name
            FROM candidate_keys ck
            JOIN team_games tg ON tg.game_id = ck.game_id AND tg.team = ck.team
            LEFT JOIN pwa_team_weeks ptw
              ON ptw.season = tg.season AND ptw.week = tg.week AND ptw.team = tg.team
            LEFT JOIN core.player_week_availability pwa
              ON pwa.season = tg.season AND pwa.week = tg.week
             AND pwa.team = tg.team AND pwa.gsis_id = ck.gsis_id
            LEFT JOIN dc_skill dc
              ON dc.game_id = ck.game_id AND dc.team = ck.team AND dc.gsis_id = ck.gsis_id
        ),
        redzone_player_plays AS (
            SELECT game_id, gsis_id,
                   sum(redzone_pass_attempts) AS redzone_pass_attempts,
                   sum(inside_10_pass_attempts) AS inside_10_pass_attempts,
                   sum(redzone_carries) AS redzone_carries,
                   sum(goalline_carries) AS goalline_carries,
                   sum(redzone_targets) AS redzone_targets,
                   sum(inside_10_targets) AS inside_10_targets
            FROM (
                SELECT pl.game_id, pl.passer_player_id AS gsis_id,
                       CAST(count(*) FILTER (WHERE pl.yardline_100 <= 20) AS DOUBLE) AS redzone_pass_attempts,
                       CAST(count(*) FILTER (WHERE pl.yardline_100 <= 10) AS DOUBLE) AS inside_10_pass_attempts,
                       0.0 AS redzone_carries, 0.0 AS goalline_carries, 0.0 AS redzone_targets, 0.0 AS inside_10_targets
                FROM core.play pl
                WHERE pl.season >= {_LOOKBACK_MIN_SEASON}
                  AND coalesce(CAST(pl.pass_attempt AS INTEGER), 0) = 1 AND coalesce(CAST(pl.sack AS INTEGER), 0) = 0 AND pl.passer_player_id IS NOT NULL
                GROUP BY pl.game_id, pl.passer_player_id
                UNION ALL
                SELECT pl.game_id, pl.rusher_player_id AS gsis_id,
                       0.0, 0.0,
                       CAST(count(*) FILTER (WHERE pl.yardline_100 <= 20) AS DOUBLE),
                       CAST(count(*) FILTER (WHERE pl.yardline_100 <= 5) AS DOUBLE),
                       0.0, 0.0
                FROM core.play pl
                WHERE pl.season >= {_LOOKBACK_MIN_SEASON}
                  AND coalesce(CAST(pl.rush_attempt AS INTEGER), 0) = 1 AND pl.rusher_player_id IS NOT NULL
                GROUP BY pl.game_id, pl.rusher_player_id
                UNION ALL
                SELECT pl.game_id, pl.receiver_player_id AS gsis_id,
                       0.0, 0.0, 0.0, 0.0,
                       CAST(count(*) FILTER (WHERE pl.yardline_100 <= 20) AS DOUBLE),
                       CAST(count(*) FILTER (WHERE pl.yardline_100 <= 10) AS DOUBLE)
                FROM core.play pl
                WHERE pl.season >= {_LOOKBACK_MIN_SEASON}
                  AND coalesce(CAST(pl.pass_attempt AS INTEGER), 0) = 1 AND coalesce(CAST(pl.sack AS INTEGER), 0) = 0 AND pl.receiver_player_id IS NOT NULL
                GROUP BY pl.game_id, pl.receiver_player_id
            )
            GROUP BY game_id, gsis_id
        ),
        redzone_team_plays AS (
            SELECT
                pl.game_id,
                pl.posteam AS team,
                CAST(count(*) FILTER (
                    WHERE pl.yardline_100 <= 20
                      AND ((coalesce(CAST(pl.pass_attempt AS INTEGER), 0) = 1 AND coalesce(CAST(pl.sack AS INTEGER), 0) = 0) OR coalesce(CAST(pl.rush_attempt AS INTEGER), 0) = 1)
                ) AS DOUBLE) AS team_redzone_opportunities
            FROM core.play pl
            WHERE pl.season >= {_LOOKBACK_MIN_SEASON} AND pl.posteam IS NOT NULL
            GROUP BY pl.game_id, pl.posteam
        ),
        player_played_stats AS (
            SELECT
                pg.game_id,
                pg.gsis_id,
                pg.team,
                CAST(pg.season AS INTEGER) AS season,
                atg.kickoff_utc,
                team_seq.team_played_seq,
                CASE
                    WHEN pg.roster_position IN ('QB', 'RB', 'WR', 'TE') THEN pg.roster_position
                    WHEN dc.depth_chart_classic_position IS NOT NULL THEN dc.depth_chart_classic_position
                    ELSE {skill_position_sql("pg.snap_count_position")}
                END AS played_classic_position,
                row_number() OVER (PARTITION BY pg.gsis_id ORDER BY atg.kickoff_utc, pg.game_id) AS player_game_seq,
                CAST(coalesce(pg.offense_snaps, 0) AS DOUBLE) AS offense_snaps,
                CAST(coalesce(pg.offense_pct, 0.0) AS DOUBLE) AS offense_snap_share,
                CAST(coalesce(pg.attempts, 0) AS DOUBLE) AS pass_attempts,
                CAST(coalesce(pg.completions, 0) AS DOUBLE) AS completions,
                CAST(coalesce(pg.attempts, 0) + coalesce(pg.sacks_suffered, 0) AS DOUBLE) AS dropbacks,
                CAST(coalesce(pg.passing_yards, 0) AS DOUBLE) AS passing_yards,
                CAST(coalesce(pg.passing_tds, 0) AS DOUBLE) AS passing_tds,
                CAST(coalesce(pg.passing_interceptions, 0) AS DOUBLE) AS passing_interceptions,
                coalesce(CAST(pg.passing_air_yards AS DOUBLE), 0.0) AS passing_air_yards,
                pg.passing_epa AS passing_epa,
                pg.passing_cpoe AS passing_cpoe,
                CAST(coalesce(pg.carries, 0) AS DOUBLE) AS carries,
                CAST(coalesce(pg.carries, 0) AS DOUBLE) / NULLIF(CAST(tg.carries AS DOUBLE), 0.0) AS team_carry_share,
                CAST(coalesce(pg.rushing_yards, 0) AS DOUBLE) AS rushing_yards,
                CAST(coalesce(pg.rushing_tds, 0) AS DOUBLE) AS rushing_tds,
                pg.rushing_epa AS rushing_epa,
                CAST(coalesce(pg.targets, 0) AS DOUBLE) AS targets,
                CAST(pg.target_share AS DOUBLE) AS target_share,
                CAST(coalesce(pg.receptions, 0) AS DOUBLE) AS receptions,
                CAST(coalesce(pg.receiving_yards, 0) AS DOUBLE) AS receiving_yards,
                CAST(pg.air_yards_share AS DOUBLE) AS air_yards_share,
                CAST(pg.wopr AS DOUBLE) AS wopr,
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
                CAST(pg.expected_total_touchdown AS DOUBLE) AS expected_total_touchdowns,
                CAST(pg.total_fantasy_points_over_expected AS DOUBLE) AS fantasy_points_over_expected,
                pg.ngs_pass_aggressiveness AS ngs_passing_aggressiveness,
                pg.ngs_rush_ryoe_per_att AS ngs_rushing_yards_over_expected_per_carry,
                pg.ngs_rec_avg_separation AS ngs_receiving_separation_yards,
                pg.ngs_rec_avg_yac_above_expectation AS ngs_yards_after_catch_over_expected,
                pg.pfr_pass_times_pressured_pct AS pfr_passing_pressure_rate,
                pg.pfr_rush_yards_after_contact_avg AS pfr_rushing_yards_after_contact_per_carry,
                pg.pfr_rec_drop_pct AS pfr_receiving_drop_rate,
                {draftkings_offense_points_expr} AS draftkings_offense_points,
                CASE WHEN coalesce(pg.passing_yards, 0) >= {pass_bonus_threshold} THEN 1.0 ELSE 0.0 END AS hit_300_passing_yards,
                CASE WHEN coalesce(pg.rushing_yards, 0) >= {rush_bonus_threshold} THEN 1.0 ELSE 0.0 END AS hit_100_rushing_yards,
                CASE WHEN coalesce(pg.receiving_yards, 0) >= {rec_bonus_threshold} THEN 1.0 ELSE 0.0 END AS hit_100_receiving_yards
            FROM core.player_game pg
            JOIN team_games atg ON atg.game_id = pg.game_id AND atg.team = pg.team
            JOIN played_team_seq team_seq ON team_seq.game_id = pg.game_id AND team_seq.team = pg.team
            LEFT JOIN core.team_game tg ON tg.game_id = pg.game_id AND tg.team = pg.team
            LEFT JOIN redzone_player_plays redzone_player ON redzone_player.game_id = pg.game_id AND redzone_player.gsis_id = pg.gsis_id
            LEFT JOIN redzone_team_plays redzone_team ON redzone_team.game_id = pg.game_id AND redzone_team.team = pg.team
            LEFT JOIN dc_skill dc ON dc.game_id = pg.game_id AND dc.team = pg.team AND dc.gsis_id = pg.gsis_id
            WHERE atg.is_played
        ),
        player_rolling_cross AS (
            SELECT
                gsis_id,
                kickoff_utc,
                team AS last_played_team,
                team_played_seq AS last_played_team_seq,
                CAST(count(*) OVER w3 AS INTEGER) AS prior_played_games_l3,
                CAST(count(*) OVER w8 AS INTEGER) AS prior_played_games_l8,
                {_rolling_window_selects(_PLAYER_WINDOWED_STATS)}
            FROM player_played_stats
            WINDOW
                w3 AS (PARTITION BY gsis_id ORDER BY kickoff_utc, game_id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW),
                w8 AS (PARTITION BY gsis_id ORDER BY kickoff_utc, game_id ROWS BETWEEN 7 PRECEDING AND CURRENT ROW),
                w16 AS (PARTITION BY gsis_id ORDER BY kickoff_utc, game_id ROWS BETWEEN 15 PRECEDING AND CURRENT ROW)
        ),
        candidates_one_per_game AS (
            SELECT c.*, prc.offense_snap_share_l8 AS prior_offense_snap_share_l8
            FROM candidates_raw c
            ASOF LEFT JOIN player_rolling_cross prc
              ON prc.gsis_id = c.gsis_id AND prc.kickoff_utc < c.kickoff_utc
        ),
        candidates AS (
            SELECT
                c.*,
                CAST(row_number() OVER position_order AS INTEGER) AS position_order_rank,
                coalesce(c.slot_depth_rank = 1, false) AS is_listed_starter,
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
                (coalesce(pg.offense_snaps, 0) > 0 OR coalesce(pg.has_stat_line, false)) AS was_active_offense
            FROM candidates c
            JOIN team_games atg ON atg.game_id = c.game_id AND atg.team = c.team
            LEFT JOIN core.player_game pg
              ON pg.game_id = c.game_id AND pg.gsis_id = c.gsis_id
            WHERE atg.is_played
        ),
        candidate_active_rolling AS (
            SELECT
                gsis_id,
                kickoff_utc,
                avg(CASE WHEN was_active_offense THEN 1.0 ELSE 0.0 END) OVER (
                    PARTITION BY gsis_id ORDER BY kickoff_utc, game_id ROWS BETWEEN 7 PRECEDING AND CURRENT ROW
                ) AS prior_candidate_active_rate_l8
            FROM candidate_played_outcomes
        ),
        player_rolling_season AS (
            SELECT
                gsis_id,
                season,
                kickoff_utc,
                CAST(count(*) OVER ws AS INTEGER) AS prior_played_games_season,
                {_season_window_selects(_PLAYER_WINDOWED_STATS)}
            FROM player_played_stats
            WINDOW ws AS (PARTITION BY gsis_id, season ORDER BY kickoff_utc, game_id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
        ),
        target_team_prior_seq AS (
            SELECT
                tg.game_id,
                tg.team,
                tg.season,
                tg.week,
                tg.kickoff_utc,
                team_seq.team_played_seq AS last_team_seq
            FROM (SELECT * FROM team_games WHERE season >= {STRICT_MIN_SEASON}) tg
            ASOF LEFT JOIN played_team_seq team_seq
              ON team_seq.team = tg.team AND team_seq.kickoff_utc < tg.kickoff_utc
        ),
        prior_l4_contributors AS (
            SELECT
                ttps.game_id AS target_game_id,
                ttps.team,
                ttps.season,
                ttps.week,
                pps.gsis_id,
                max(pps.played_classic_position) AS contributor_position,
                sum(coalesce(pps.target_share, 0.0) ORDER BY pps.team_played_seq) / least(ttps.last_team_seq, 4) AS contributor_target_share_l4,
                sum(coalesce(pps.air_yards_share, 0.0) ORDER BY pps.team_played_seq) / least(ttps.last_team_seq, 4) AS contributor_air_yards_share_l4,
                sum(coalesce(pps.team_carry_share, 0.0) ORDER BY pps.team_played_seq) / least(ttps.last_team_seq, 4) AS contributor_carry_share_l4,
                sum(coalesce(pps.offense_snap_share, 0.0) ORDER BY pps.team_played_seq) / least(ttps.last_team_seq, 4) AS contributor_offense_snap_share_l4
            FROM target_team_prior_seq ttps
            JOIN player_played_stats pps
              ON pps.team = ttps.team
             AND pps.team_played_seq BETWEEN ttps.last_team_seq - 3 AND ttps.last_team_seq
            WHERE ttps.last_team_seq IS NOT NULL
            GROUP BY ttps.game_id, ttps.team, ttps.season, ttps.week, ttps.last_team_seq, pps.gsis_id
        ),
        absent_l4_contributors AS (
            SELECT
                plc.target_game_id AS game_id,
                plc.team,
                plc.gsis_id AS absent_gsis_id,
                plc.contributor_position,
                plc.contributor_target_share_l4,
                plc.contributor_air_yards_share_l4,
                plc.contributor_carry_share_l4,
                plc.contributor_offense_snap_share_l4
            FROM prior_l4_contributors plc
            JOIN pwa_team_weeks ptw
              ON ptw.season = plc.season AND ptw.week = plc.week AND ptw.team = plc.team
            LEFT JOIN core.player_week_availability pwa
              ON pwa.season = plc.season AND pwa.week = plc.week
             AND pwa.team = plc.team AND pwa.gsis_id = plc.gsis_id
            WHERE pwa.gsis_id IS NULL
               OR coalesce(pwa.report_status, '') IN ('Out', 'Doubtful')
               OR pwa.roster_status NOT IN ('ACT', 'INA')
        ),
        vacated_by_candidate AS (
            SELECT
                c.game_id,
                c.gsis_id,
                coalesce(sum(ac.contributor_target_share_l4 ORDER BY ac.absent_gsis_id) FILTER (WHERE ac.absent_gsis_id != c.gsis_id), 0.0)
                    AS team_vacated_target_share_l4,
                coalesce(sum(ac.contributor_air_yards_share_l4 ORDER BY ac.absent_gsis_id) FILTER (WHERE ac.absent_gsis_id != c.gsis_id), 0.0)
                    AS team_vacated_air_yards_share_l4,
                coalesce(sum(ac.contributor_carry_share_l4 ORDER BY ac.absent_gsis_id) FILTER (WHERE ac.absent_gsis_id != c.gsis_id), 0.0)
                    AS team_vacated_carry_share_l4,
                coalesce(sum(ac.contributor_offense_snap_share_l4 ORDER BY ac.absent_gsis_id) FILTER (
                    WHERE ac.absent_gsis_id != c.gsis_id AND ac.contributor_position = c.classic_position
                ), 0.0) AS same_position_vacated_snap_share_l4
            FROM candidates c
            LEFT JOIN absent_l4_contributors ac ON ac.game_id = c.game_id AND ac.team = c.team
            GROUP BY c.game_id, c.gsis_id
        )
        SELECT
            c.game_id,
            c.gsis_id,
            coalesce(p.full_name, c.depth_chart_full_name, c.gsis_id) AS full_name,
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
            c.depth_source_kind,
            c.slot_depth_rank,
            c.position_order_rank,
            c.is_listed_starter,
            coalesce(tf.expected_starting_qb_id = c.gsis_id, false) AS is_expected_starting_qb,
            c.higher_ranked_teammate_out_or_doubtful,
            CASE
                WHEN prc.last_played_team = c.team AND ttps.last_team_seq IS NOT NULL AND prc.last_played_team_seq IS NOT NULL
                THEN CAST(greatest(ttps.last_team_seq - prc.last_played_team_seq, 0) AS INTEGER)
                ELSE 0
            END AS consecutive_team_games_missed,
            coalesce(vac.team_vacated_target_share_l4, 0.0) AS team_vacated_target_share_l4,
            coalesce(vac.team_vacated_air_yards_share_l4, 0.0) AS team_vacated_air_yards_share_l4,
            coalesce(vac.team_vacated_carry_share_l4, 0.0) AS team_vacated_carry_share_l4,
            coalesce(vac.same_position_vacated_snap_share_l4, 0.0) AS same_position_vacated_snap_share_l4,
            coalesce(prc.prior_played_games_l3, 0) AS prior_played_games_l3,
            coalesce(prc.prior_played_games_l8, 0) AS prior_played_games_l8,
            coalesce(prs.prior_played_games_season, 0) AS prior_played_games_season,
            active_rate.prior_candidate_active_rate_l8,
            {_window_columns(_PLAYER_WINDOWED_STATS, rolling="prc", season="prs")},
            tf.is_designated_home,
            tf.location,
            tf.is_division_game,
            tf.is_indoors,
            tf.surface,
            tf.team_rest_days,
            tf.rest_days_advantage,
            tf.favored_by,
            tf.total_line,
            tf.team_implied_total,
            tf.opponent_implied_total,
            tf.team_vig_free_win_probability,
            tf.is_expected_qb_change,
            tf.expected_qb_pass_epa_per_dropback_l8,
            tf.off_plays_per_game_l8 AS team_off_plays_per_game_l8,
            tf.off_neutral_pass_rate_l8 AS team_off_neutral_pass_rate_l8,
            tf.off_pass_epa_per_dropback_l8 AS team_off_pass_epa_per_dropback_l8,
            opp_tf.def_epa_per_play_allowed_l8 AS opp_def_epa_per_play_allowed_l8,
            opp_tf.def_pass_epa_allowed_per_dropback_l8 AS opp_def_pass_epa_allowed_per_dropback_l8,
            opp_tf.def_rush_epa_allowed_per_carry_l8 AS opp_def_rush_epa_allowed_per_carry_l8,
            opp_tf.def_sack_rate_forced_l8 AS opp_def_sack_rate_forced_l8,
            CASE c.classic_position
                WHEN 'QB' THEN opp_tf.def_qb_draftkings_points_allowed_per_game_l8
                WHEN 'RB' THEN opp_tf.def_rb_draftkings_points_allowed_per_game_l8
                WHEN 'WR' THEN opp_tf.def_wr_draftkings_points_allowed_per_game_l8
                WHEN 'TE' THEN opp_tf.def_te_draftkings_points_allowed_per_game_l8
            END AS opp_def_same_position_draftkings_points_allowed_per_game_l8,
            CASE c.classic_position
                WHEN 'QB' THEN opp_tf.def_pass_epa_allowed_per_dropback_l8
                WHEN 'RB' THEN opp_tf.def_rb_rushing_yards_allowed_per_game_l8
                WHEN 'WR' THEN opp_tf.def_wr_targets_allowed_per_game_l8
                WHEN 'TE' THEN opp_tf.def_te_targets_allowed_per_game_l8
            END AS opp_def_positional_volume_or_epa_allowed_l8,
            CASE WHEN c.is_played THEN (pg.gsis_id IS NOT NULL) END AS in_player_game,
            CASE WHEN c.is_played THEN (coalesce(pg.offense_snaps, 0) > 0) END AS target_played_offense_snap,
            CASE WHEN c.is_played THEN CAST(coalesce(pg.offense_snaps, 0) AS DOUBLE) END AS target_offense_snaps,
            CASE WHEN c.is_played THEN CAST(coalesce(pg.offense_pct, 0.0) AS DOUBLE) END AS target_offense_snap_share,
            CASE WHEN c.is_played THEN CAST(coalesce(pg.attempts, 0) AS DOUBLE) END AS target_pass_attempts,
            CASE WHEN c.is_played THEN CAST(coalesce(pg.completions, 0) AS DOUBLE) END AS target_completions,
            CASE WHEN c.is_played THEN CAST(coalesce(pg.passing_yards, 0) AS DOUBLE) END AS target_passing_yards,
            CASE WHEN c.is_played THEN CAST(coalesce(pg.passing_tds, 0) AS DOUBLE) END AS target_passing_tds,
            CASE WHEN c.is_played THEN CAST(coalesce(pg.passing_interceptions, 0) AS DOUBLE) END AS target_passing_interceptions,
            CASE WHEN c.is_played THEN CAST(coalesce(pg.carries, 0) AS DOUBLE) END AS target_carries,
            CASE WHEN c.is_played THEN CAST(coalesce(pg.rushing_yards, 0) AS DOUBLE) END AS target_rushing_yards,
            CASE WHEN c.is_played THEN CAST(coalesce(pg.rushing_tds, 0) AS DOUBLE) END AS target_rushing_tds,
            CASE WHEN c.is_played THEN CAST(coalesce(pg.targets, 0) AS DOUBLE) END AS target_targets,
            CASE WHEN c.is_played THEN CAST(coalesce(pg.receptions, 0) AS DOUBLE) END AS target_receptions,
            CASE WHEN c.is_played THEN CAST(coalesce(pg.receiving_yards, 0) AS DOUBLE) END AS target_receiving_yards,
            CASE WHEN c.is_played THEN CAST(coalesce(pg.receiving_tds, 0) AS DOUBLE) END AS target_receiving_tds,
            CASE WHEN c.is_played THEN CAST(coalesce(pg.fumbles_lost_total, 0) AS DOUBLE) END AS target_fumbles_lost_total,
            CASE WHEN c.is_played THEN CAST(
                coalesce(pg.passing_2pt_conversions, 0)
                + coalesce(pg.rushing_2pt_conversions, 0)
                + coalesce(pg.receiving_2pt_conversions, 0)
                AS DOUBLE
            ) END AS target_two_point_conversions,
            CASE WHEN c.is_played THEN CAST(
                coalesce(pg.special_teams_tds, 0) + coalesce(pg.offensive_fumble_recovery_tds, 0)
                AS DOUBLE
            ) END AS target_return_and_offensive_fumble_recovery_tds,
            CASE WHEN c.is_played THEN coalesce(pg.passing_yards, 0) >= {pass_bonus_threshold} END
                AS target_hit_300_passing_yards,
            CASE WHEN c.is_played THEN coalesce(pg.rushing_yards, 0) >= {rush_bonus_threshold} END
                AS target_hit_100_rushing_yards,
            CASE WHEN c.is_played THEN coalesce(pg.receiving_yards, 0) >= {rec_bonus_threshold} END
                AS target_hit_100_receiving_yards,
            CASE WHEN c.is_played THEN {draftkings_offense_points_expr} END AS target_draftkings_offense_points
        FROM candidates c
        LEFT JOIN core.player p ON p.gsis_id = c.gsis_id
        LEFT JOIN read_parquet('{sql_path(team_features_path)}') tf
          ON tf.game_id = c.game_id AND tf.team = c.team
        LEFT JOIN read_parquet('{sql_path(team_features_path)}') opp_tf
          ON opp_tf.game_id = c.game_id AND opp_tf.team = c.opponent
        LEFT JOIN target_team_prior_seq ttps
          ON ttps.game_id = c.game_id AND ttps.team = c.team
        ASOF LEFT JOIN player_rolling_cross prc
          ON prc.gsis_id = c.gsis_id AND prc.kickoff_utc < c.kickoff_utc
        ASOF LEFT JOIN player_rolling_season prs
          ON prs.gsis_id = c.gsis_id AND prs.season = c.season AND prs.kickoff_utc < c.kickoff_utc
        ASOF LEFT JOIN candidate_active_rolling active_rate
          ON active_rate.gsis_id = c.gsis_id AND active_rate.kickoff_utc < c.kickoff_utc
        LEFT JOIN vacated_by_candidate vac
          ON vac.game_id = c.game_id AND vac.gsis_id = c.gsis_id
        LEFT JOIN core.player_game pg
          ON c.is_played AND pg.game_id = c.game_id AND pg.gsis_id = c.gsis_id
        ORDER BY c.game_id, c.gsis_id
    """
    return _write_feature_parquet(connection, query, staged_features_dir / "player_game_features.parquet")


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


def _parquet_column_types(connection: duckdb.DuckDBPyConnection, parquet_path: str) -> dict[str, str]:
    rows = connection.sql(f"DESCRIBE SELECT * FROM read_parquet('{parquet_path}')").fetchall()
    return {str(row[0]): str(row[1]) for row in rows}


def _any_nonfinite_sql(columns: list[str]) -> str:
    return " OR ".join(f'("{col}" IS NOT NULL AND NOT isfinite("{col}"))' for col in columns)


def build_feature_validation_checks(
    features_dir: Path, core_dir: Path, connection: duckdb.DuckDBPyConnection
) -> list[DataCheck]:
    """Publish-time validation and anti-leakage checks on staged or published `data/features/` tables."""
    _register_core_views(connection, core_dir)
    team_features = sql_path(features_dir / "team_game_features.parquet")
    player_features = sql_path(features_dir / "player_game_features.parquet")

    dk_rules = load_draftkings_rules()
    dk_off_pg_sql = offense_points_sql(dk_rules, alias="pg")

    tf_cols = _parquet_column_types(connection, team_features)
    pf_cols = _parquet_column_types(connection, player_features)
    tf_floats = [col for col, col_type in tf_cols.items() if col_type in ("FLOAT", "DOUBLE")]
    pf_floats = [col for col, col_type in pf_cols.items() if col_type in ("FLOAT", "DOUBLE")]
    tf_per_game = [col for col in tf_cols if "_per_game_" in col]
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
        for table_name, cols in (("team_game_features", tf_cols), ("player_game_features", pf_cols))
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
                LEFT JOIN core.player_game pg USING (game_id, gsis_id)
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
                    FROM core.player_game pg
                    WHERE pg.season >= {STRICT_MIN_SEASON}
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
                WHERE {_any_nonfinite_sql(tf_floats)}
                UNION ALL
                SELECT 'player_nonfinite', game_id, gsis_id
                FROM read_parquet('{player_features}')
                WHERE {_any_nonfinite_sql(pf_floats)}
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
                   OR (offense_snap_share_l8 IS NOT NULL AND offense_snap_share_l8 NOT BETWEEN 0.0 AND 1.000001)
                   OR (offense_snap_share_ewma IS NOT NULL AND offense_snap_share_ewma NOT BETWEEN 0.0 AND 1.000001)
                   OR (completion_rate_l8 IS NOT NULL AND completion_rate_l8 NOT BETWEEN 0.0 AND 1.0)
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
                "player_game_features rows from week 5 of listed starters on the active roster not ruled Out "
                "or Doubtful, offense_snap_share_l8 and draftkings_offense_points_l8 are both filled on at least 90% "
                "of them"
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
                "_PER_GAME_COLUMNS_WITHOUT_A_STEADY_LEAGUE_MEAN in nfl_lake/features.py are not held to the band, as "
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
                    JOIN core.game g USING (game_id)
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


FEATURE_TABLE_SPECS: tuple[TableSpec, ...] = (
    TableSpec(
        name="team_game_features",
        key_columns=("game_id", "team"),
        build=_build_team_game_features_table,
        null_rate_columns=(
            "team_implied_total",
            "expected_starting_qb_id",
            "off_plays_per_game_l8",
            "def_draftkings_dst_points_per_game_l8",
            "target_draftkings_dst_points",
        ),
    ),
    TableSpec(
        name="player_game_features",
        key_columns=("game_id", "gsis_id"),
        build=_build_player_game_features_table,
        null_rate_columns=(
            "slot_depth_rank",
            "offense_snap_share_l8",
            "receiving_target_share_l8",
            "expected_total_fantasy_points_l8",
            "target_draftkings_offense_points",
        ),
    ),
)
FEATURE_TABLE_NAMES = tuple(spec.name for spec in FEATURE_TABLE_SPECS)


def build_feature_tables(lake: LakeStore, *, dry_run: bool = False) -> BuildSummary:
    """Build every Classic feature table into staging, run checks, and publish only if all errors pass."""
    build_started = time.monotonic()
    started_at = utc_now()
    run_id = f"feat_{started_at:%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:4]}"
    staged_features_dir = lake.staging_dir / run_id / "features"

    with lake.acquire_lock():
        if not dry_run:
            recover_interrupted_features_publish(lake)
        core_damage = find_core_damage(lake)
        if core_damage is not None:
            raise FeaturesBuildFailed(
                [f"data/core needs repair before building features ({core_damage}); run build-core"]
            )
        _require_core_inputs(lake)
        core_state = lake.load_core_state()
        core_run_id = core_state.run_id if core_state is not None else ""
        published_state = lake.load_features_state() if find_features_damage(lake) is None else None
        shutil.rmtree(lake.staging_dir, ignore_errors=True)
        try:
            core_inputs = _hash_core_inputs(lake)
            draftkings_sha256 = compute_file_sha256(DEFAULT_DRAFTKINGS_PATH)
            code_sha256 = hash_features_code()
            rebuilt_from_published_inputs = published_state is not None and (
                published_state.core_inputs,
                published_state.code_sha256,
                published_state.draftkings_sha256,
                published_state.duckdb_version,
            ) == (core_inputs, code_sha256, draftkings_sha256, duckdb.__version__)
            connection = open_utc_duckdb()
            try:
                row_counts = build_tables(
                    connection, FEATURE_TABLE_SPECS, lake.core_dir, staged_features_dir, FeaturesBuildFailed
                )
                feature_checks = build_feature_validation_checks(staged_features_dir, lake.core_dir, connection)
                logger.info("running %d feature check(s)", len(feature_checks))
                checks_started = time.monotonic()
                report = run_checks(connection, feature_checks)
                logger.info(
                    "feature checks finished in %.1fs (%d error(s), %d warning(s))",
                    time.monotonic() - checks_started,
                    len(report.errors),
                    len(report.warnings),
                )
                table_changes = (
                    compare_with_published(
                        connection,
                        FEATURE_TABLE_SPECS,
                        lake.features_dir,
                        staged_features_dir,
                        float_tolerance=0.0 if rebuilt_from_published_inputs else SAME_FLOAT_TOLERANCE,
                    )
                    if report.passed
                    else None
                )
                table_profiles = (
                    profile_tables(connection, FEATURE_TABLE_SPECS, staged_features_dir, FeaturesBuildFailed)
                    if report.passed
                    else None
                )
            finally:
                connection.close()

            for warning in report.warnings:
                logger.warning("%s", format_check_outcome(warning))
            if not report.passed:
                raise FeaturesBuildFailed([format_check_outcome(err) for err in report.errors], report)
            changed_tables = [change for change in table_changes or [] if not change.unchanged]
            if rebuilt_from_published_inputs and changed_tables:
                raise FeaturesBuildFailed(
                    [
                        "the published feature tables were built from the same core files with the same code, "
                        "DraftKings rules and DuckDB version, so a rebuild must change nothing, but: "
                        + "; ".join(" ".join(format_table_change(change).split()) for change in changed_tables)
                    ]
                )
            if dry_run:
                logger.info("%s dry run finished in %.1fs", run_id, time.monotonic() - build_started)
                return BuildSummary(run_id, row_counts, report, published=False, changes=table_changes)

            features_state = FeaturesState(
                run_id=run_id,
                built_at=format_utc_iso(utc_now()),
                core_run_id=core_run_id,
                core_inputs=core_inputs,
                draftkings_sha256=draftkings_sha256,
                tables=record_tables(lake, FEATURE_TABLE_SPECS, staged_features_dir, lake.features_dir, row_counts),
                code_sha256=code_sha256,
                duckdb_version=duckdb.__version__,
            )
            quality_report = assemble_quality_report(run_id, report, table_profiles or {}, table_changes)
            publish_staged_tables(
                staged_features_dir,
                lake.features_dir,
                lake.features_backup_dir,
                lambda: lake.save_features_state(features_state),
                lambda: lake.save_features_quality_report(quality_report),
                FeaturesBuildFailed,
            )
            logger.info("%s published feature tables in %.1fs", run_id, time.monotonic() - build_started)
            return BuildSummary(run_id, row_counts, report, published=True, changes=table_changes)
        finally:
            shutil.rmtree(lake.staging_dir, ignore_errors=True)


def find_features_damage(lake: LakeStore) -> str | None:
    """Return a short reason when `data/features/` does not match `features_state.json`, or None when intact.

    Unlike a core folder, a features folder that holds feature files without a `features_state.json` is damaged.
    """
    damage = find_layer_damage(
        lake, FEATURE_TABLE_SPECS, lake.features_dir, lake.features_backup_dir, lake.load_features_state
    )
    if (
        damage is None
        and lake.load_features_state() is None
        and lake.features_dir.exists()
        and any(lake.features_dir.rglob("*.parquet"))
    ):
        return "features/ holds files not recorded in manifest/features_state.json"
    return damage


def features_needs_rebuild(lake: LakeStore, *, after_recovery: bool = False) -> str | None:
    """Return a short reason why `data/features/` needs rebuilding, or None when intact and current.

    With `after_recovery`, damage that `recover_interrupted_features_publish` repairs is no reason, since `update`,
    and so `sync`, runs that recovery before it looks.
    """
    damage = find_features_damage(lake)
    if damage is not None and not (after_recovery and recovery_restores_recorded_features(lake)):
        return damage
    features_state = lake.load_features_state()
    if features_state is None:
        return "feature tables have not been built yet"
    changed_core = list_changed_core_inputs(lake, features_state)
    if changed_core:
        return f"{len(changed_core)} core input file(s) changed"
    if not features_was_built_by_this_code(features_state):
        return "features was built by other nfl_lake code or DraftKings rules"
    return None


def verify_feature_tables(lake: LakeStore, *, deep: bool = False) -> tuple[int, list[str]]:
    """Verify published `data/features/` tables against `features_state.json`, `data/core/`, and feature checks."""
    features_state = lake.load_features_state()
    checked_files, errors = verify_layer_files(
        lake, FEATURE_TABLE_SPECS, lake.features_dir, features_state, deep=deep, build_command="build-features"
    )
    if errors or features_state is None:
        return checked_files, errors

    connection = open_utc_duckdb()
    try:
        errors = verify_layer_rows(connection, FEATURE_TABLE_SPECS, lake.features_dir, features_state, "build-features")
        if errors:
            return checked_files, errors
        changed_core = list_changed_core_inputs(lake, features_state)
        if changed_core:
            built_from_earlier_core = f"features was built at {features_state.built_at} from an earlier core layer"
            return checked_files, [f"{built_from_earlier_core}, such as {changed_core[0]}; run build-features"]
        report = run_checks(
            connection,
            build_feature_validation_checks(lake.features_dir, lake.core_dir, connection),
        )
    finally:
        connection.close()
    return checked_files, [format_check_outcome(outcome) for outcome in report.errors]
