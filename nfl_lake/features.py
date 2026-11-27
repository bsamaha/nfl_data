"""Build the pre-kickoff Classic feature and target tables into `data/features/`, gated by publish-time checks.

Tables built from `data/core/` (`2015` lookback buffer + `2016+` published rows) and `catalog/draftkings.yml`:
- `team_game_features.parquet`    key: game_id, team (2 rows per 2016+ game; Classic DST + team/matchup context)
- `player_game_features.parquet`  key: game_id, gsis_id (pre-kickoff 53-man + depth-chart QB/RB/WR/TE candidates)

Every table is built into `_staging/<run_id>/features/` first. Only if every `error` check passes is that folder
published, by two renames (`features/` to `_features_backup/`, then the staged folder to `features/`), and recorded in
`manifest/features_state.json`, with the checksum of every core file and of the DraftKings rule file, and in
`manifest/features_quality_report.json`.
"""

from __future__ import annotations

import logging
import math
import shutil
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

import duckdb

from .changes import SAME_FLOAT_TOLERANCE, TableChange, compare_table, format_table_change
from .checks import CheckReport, DataCheck, format_check_outcome, run_checks
from .core import CORE_TABLE_SPECS, find_core_damage
from .draftkings import DEFAULT_DRAFTKINGS_PATH, dst_points_sql, load_draftkings_rules, offense_points_sql
from .sql import STRICT_MIN_SEASON, clean_text_sql, sql_path
from .store import (
    CheckResultRecord,
    CoreTableRecord,
    FeaturesState,
    LakeStore,
    QualityReport,
    TableChangeRecord,
    TableQualityRecord,
    compute_file_sha256,
    format_utc_iso,
    hash_features_code,
    list_changed_core_inputs,
    recover_interrupted_features_publish,
    recovery_restores_recorded_features,
    replace_with_retry,
    utc_now,
)

logger = logging.getLogger("nfl_lake")

_LOOKBACK_MIN_SEASON = 2015
_REQUIRED_CORE_TABLES = (
    "game",
    "team_game",
    "player",
    "player_game",
    "play",
    "player_week_availability",
    "game_depth_chart",
)


class FeaturesBuildFailed(Exception):
    def __init__(self, errors: list[str], report: CheckReport | None = None):
        super().__init__("; ".join(errors))
        self.errors = errors
        self.report = report


@dataclass(frozen=True)
class FeaturesBuildSummary:
    run_id: str
    row_counts_by_table: dict[str, int]
    report: CheckReport
    published: bool
    changes: list[TableChange] | None


@dataclass(frozen=True)
class FeatureTableSpec:
    name: str
    key_columns: tuple[str, ...]
    build: Callable[[duckdb.DuckDBPyConnection, Path, Path, Path], int]
    null_rate_columns: tuple[str, ...]

    def parquet_path(self, features_dir: Path) -> Path:
        return features_dir / f"{self.name}.parquet"

    def list_files(self, features_dir: Path) -> list[Path]:
        path = self.parquet_path(features_dir)
        return [path] if path.exists() else []


def _open_utc_duckdb() -> duckdb.DuckDBPyConnection:
    connection = duckdb.connect()
    connection.execute("SET TimeZone = 'UTC'")
    return connection


def _quote_name(column_name: str) -> str:
    return '"' + column_name.replace('"', '""') + '"'


def _describe_columns(
    connection: duckdb.DuckDBPyConnection, parquet_path: Path, *, union_by_name: bool = False
) -> dict[str, str]:
    options = ", union_by_name=true" if union_by_name else ""
    rows = connection.sql(f"DESCRIBE SELECT * FROM read_parquet('{sql_path(parquet_path)}'{options})").fetchall()
    return {str(row[0]): str(row[1]) for row in rows}


def _col_or_null(columns: Mapping[str, str], alias: str, column_name: str, sql_type: str = "DOUBLE") -> str:
    prefix = f"{alias}." if alias else ""
    if column_name in columns:
        return f"CAST({prefix}{_quote_name(column_name)} AS {sql_type})"
    return f"CAST(NULL AS {sql_type})"


def _depth_chart_listing_is_candidate_sql(pwa_path: Path, *, listing: str, season: str, week: str) -> str:
    return f"""(
                pwa.roster_status IS NULL
                OR pwa.roster_status IN ('ACT', 'INA')
                OR ({season} = 2016 AND coalesce(pwa.report_status, '') != 'Out')
            )
              AND NOT EXISTS (
                SELECT 1
                FROM read_parquet('{sql_path(pwa_path)}') other
                WHERE other.season = {season} AND other.week = {week} AND other.gsis_id = {listing}.gsis_id
                  AND other.team != {listing}.team AND other.roster_status IN ('ACT', 'INA')
            )"""


def _write_feature_parquet(connection: duckdb.DuckDBPyConnection, query: str, dest_path: Path) -> int:
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    # DuckDB adds up a window's floats in an order that depends on its thread count (docs/DATA_VERIFICATION.md 3.4).
    connection.execute("SET threads = 1")
    relation = connection.sql(query)
    selects: list[str] = []
    for column_name, column_type in zip(relation.columns, relation.types, strict=True):
        quoted = _quote_name(column_name)
        type_str = str(column_type)
        if type_str == "VARCHAR":
            selects.append(f"{clean_text_sql(quoted)} AS {quoted}")
        elif type_str in ("FLOAT", "DOUBLE", "REAL"):
            selects.append(f"CASE WHEN isfinite({quoted}) THEN {quoted} END AS {quoted}")
        else:
            selects.append(quoted)
    connection.execute(
        f"COPY (SELECT {', '.join(selects)} FROM ({query})) TO '{sql_path(dest_path)}' (FORMAT PARQUET, COMPRESSION ZSTD)"
    )
    return int(connection.sql(f"SELECT count(*) FROM read_parquet('{sql_path(dest_path)}')").fetchall()[0][0])


def _require_core_inputs(lake: LakeStore) -> None:
    core_dir = lake.core_dir
    missing: list[str] = []
    for spec in CORE_TABLE_SPECS:
        if spec.name not in _REQUIRED_CORE_TABLES:
            continue
        if not spec.list_files(core_dir):
            missing.append(spec.name)
    if missing:
        raise FeaturesBuildFailed(
            [f"missing core table(s) needed to build features: {', '.join(missing)}; run build-core first"]
        )


def _hash_core_inputs(lake: LakeStore) -> dict[str, str]:
    hashes: dict[str, str] = {}
    for spec in CORE_TABLE_SPECS:
        for file_path in spec.list_files(lake.core_dir):
            hashes[lake.relative_posix_path(file_path)] = compute_file_sha256(file_path)
    return hashes


def features_was_built_by_this_code(
    features_state: FeaturesState, draftkings_path: Path = DEFAULT_DRAFTKINGS_PATH
) -> bool:
    if features_state.code_sha256 != hash_features_code():
        return False
    try:
        dk_sha = compute_file_sha256(draftkings_path)
    except OSError:
        return False
    return features_state.draftkings_sha256 == dk_sha


def _build_team_game_features_table(
    connection: duckdb.DuckDBPyConnection,
    core_dir: Path,
    staged_features_dir: Path,
    draftkings_path: Path,
) -> int:
    rules = load_draftkings_rules(draftkings_path)
    game_path = core_dir / "game.parquet"
    team_game_path = core_dir / "team_game.parquet"
    player_game_path = core_dir / "player_game.parquet"
    play_glob = core_dir / "play" / "*.parquet"
    pwa_path = core_dir / "player_week_availability.parquet"
    gdc_path = core_dir / "game_depth_chart.parquet"

    tg_cols = _describe_columns(connection, team_game_path)
    play_cols = _describe_columns(connection, play_glob, union_by_name=True)

    dk_dst_expr = dst_points_sql(rules, alias="tg")
    dk_off_expr = offense_points_sql(rules, alias="pg")

    tg_pass_epa = _col_or_null(tg_cols, "tg", "passing_epa")
    tg_rush_epa = _col_or_null(tg_cols, "tg", "rushing_epa")
    tg_fumbles_lost = _col_or_null(tg_cols, "tg", "fumbles_lost_total")

    play_yardline = _col_or_null(play_cols, "pl", "yardline_100")
    play_wp = _col_or_null(play_cols, "pl", "wp")
    play_qtr = _col_or_null(play_cols, "pl", "qtr", "INTEGER")
    play_pass_oe = _col_or_null(play_cols, "pl", "pass_oe")
    play_epa = _col_or_null(play_cols, "pl", "epa")
    play_dropback = _col_or_null(play_cols, "pl", "qb_dropback")
    play_was_pressure = _col_or_null(play_cols, "pl", "was_pressure", "BOOLEAN")
    play_touchdown = _col_or_null(play_cols, "pl", "touchdown", "INTEGER")

    qb_listing_is_candidate = _depth_chart_listing_is_candidate_sql(
        pwa_path, listing="gdc", season="gdc.season", week="gdc.week"
    )

    query = f"""
        WITH scheduled_teams AS (
            SELECT
                g.game_id,
                g.home_team AS team,
                g.away_team AS opponent,
                CAST(g.season AS INTEGER) AS season,
                CAST(g.week AS INTEGER) AS week,
                g.game_type,
                g.kickoff_utc,
                (g.home_score IS NOT NULL) AS is_played,
                coalesce(g.box_scores_add_up, false) AS box_scores_add_up,
                true AS is_designated_home,
                g.location,
                CAST(coalesce(g.div_game, 0) AS INTEGER) AS div_game,
                g.roof,
                CASE WHEN g.roof IN ('dome', 'closed') THEN true
                     WHEN g.roof IS NOT NULL THEN false END AS is_indoors,
                g.surface AS pregame_surface,
                CAST(g.home_rest AS INTEGER) AS team_rest,
                CAST(g.away_rest AS INTEGER) AS opponent_rest,
                CAST(g.home_rest - g.away_rest AS INTEGER) AS rest_advantage,
                CASE WHEN g.home_rest IS NOT NULL THEN g.home_rest <= 5 END AS is_short_week,
                CASE WHEN g.home_rest IS NOT NULL THEN g.home_rest >= 13 END AS is_post_bye,
                CAST(g.spread_line AS DOUBLE) AS favored_by,
                CAST(g.total_line AS DOUBLE) AS total_line,
                CAST(g.home_implied_total AS DOUBLE) AS team_implied_total,
                CAST(g.away_implied_total AS DOUBLE) AS opponent_implied_total,
                CAST(g.home_vig_free_win_probability AS DOUBLE) AS team_vig_free_win_probability,
                CASE WHEN g.home_score IS NOT NULL THEN g.home_qb_id END AS played_actual_qb_id
            FROM read_parquet('{sql_path(game_path)}') g
            WHERE g.season >= {_LOOKBACK_MIN_SEASON}
            UNION ALL
            SELECT
                g.game_id,
                g.away_team AS team,
                g.home_team AS opponent,
                CAST(g.season AS INTEGER) AS season,
                CAST(g.week AS INTEGER) AS week,
                g.game_type,
                g.kickoff_utc,
                (g.home_score IS NOT NULL) AS is_played,
                coalesce(g.box_scores_add_up, false) AS box_scores_add_up,
                false AS is_designated_home,
                g.location,
                CAST(coalesce(g.div_game, 0) AS INTEGER) AS div_game,
                g.roof,
                CASE WHEN g.roof IN ('dome', 'closed') THEN true
                     WHEN g.roof IS NOT NULL THEN false END AS is_indoors,
                g.surface AS pregame_surface,
                CAST(g.away_rest AS INTEGER) AS team_rest,
                CAST(g.home_rest AS INTEGER) AS opponent_rest,
                CAST(g.away_rest - g.home_rest AS INTEGER) AS rest_advantage,
                CASE WHEN g.away_rest IS NOT NULL THEN g.away_rest <= 5 END AS is_short_week,
                CASE WHEN g.away_rest IS NOT NULL THEN g.away_rest >= 13 END AS is_post_bye,
                CAST(-g.spread_line AS DOUBLE) AS favored_by,
                CAST(g.total_line AS DOUBLE) AS total_line,
                CAST(g.away_implied_total AS DOUBLE) AS team_implied_total,
                CAST(g.home_implied_total AS DOUBLE) AS opponent_implied_total,
                CAST(g.away_vig_free_win_probability AS DOUBLE) AS team_vig_free_win_probability,
                CASE WHEN g.home_score IS NOT NULL THEN g.away_qb_id END AS played_actual_qb_id
            FROM read_parquet('{sql_path(game_path)}') g
            WHERE g.season >= {_LOOKBACK_MIN_SEASON}
        ),
        dc_qbs AS (
            SELECT
                gdc.game_id,
                gdc.team,
                gdc.gsis_id,
                min(gdc.depth_rank) AS best_rank,
                pwa.roster_status,
                pwa.report_status
            FROM read_parquet('{sql_path(gdc_path)}') gdc
            LEFT JOIN read_parquet('{sql_path(pwa_path)}') pwa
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
                st.kickoff_utc,
                pg.game_id,
                CAST(coalesce(pg.attempts, 0) + coalesce(pg.sacks_suffered, 0) AS DOUBLE) AS dropbacks,
                CAST(coalesce(pg.attempts, 0) AS DOUBLE) AS attempts,
                CAST(coalesce(pg.sacks_suffered, 0) AS DOUBLE) AS sacks_suffered,
                CAST(coalesce(pg.passing_interceptions, 0) AS DOUBLE) AS interceptions,
                {_col_or_null(_describe_columns(connection, player_game_path), "pg", "passing_epa")} AS passing_epa,
                (st.played_actual_qb_id = pg.gsis_id) AS was_starter
            FROM read_parquet('{sql_path(player_game_path)}') pg
            JOIN scheduled_teams st ON st.game_id = pg.game_id AND st.team = pg.team
            WHERE st.is_played AND st.box_scores_add_up
              AND (pg.roster_position = 'QB' OR coalesce(pg.attempts, 0) > 0)
            QUALIFY row_number() OVER (PARTITION BY pg.gsis_id, st.kickoff_utc ORDER BY pg.game_id DESC) = 1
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
        play_off_agg AS (
            SELECT
                pl.game_id,
                pl.posteam AS team,
                CAST(count(*) FILTER (WHERE pl.play_type IN ('pass', 'run')) AS DOUBLE) AS scrimmage_plays,
                CAST(count(*) FILTER (
                    WHERE pl.play_type = 'pass' AND {play_wp} BETWEEN 0.20 AND 0.80 AND {play_qtr} <= 3
                ) AS DOUBLE) AS neutral_pass_plays,
                CAST(count(*) FILTER (
                    WHERE pl.play_type IN ('pass', 'run') AND {play_wp} BETWEEN 0.20 AND 0.80 AND {play_qtr} <= 3
                ) AS DOUBLE) AS neutral_scrimmage_plays,
                avg({play_pass_oe} ORDER BY pl.play_id) FILTER (WHERE pl.play_type IN ('pass', 'run')) AS pass_oe_avg,
                CAST(count(*) FILTER (WHERE coalesce({play_dropback}, 0) = 1) AS DOUBLE) AS dropbacks,
                CAST(count(*) FILTER (WHERE pl.play_type IN ('pass', 'run') AND {play_yardline} <= 20) AS DOUBLE) AS rz20_plays,
                CAST(count(*) FILTER (WHERE pl.play_type IN ('pass', 'run') AND {play_yardline} <= 5) AS DOUBLE) AS gl5_plays,
                CAST(count(*) FILTER (WHERE pl.play_type IN ('pass', 'run') AND {play_yardline} <= 20 AND coalesce({play_touchdown}, 0) = 1) AS DOUBLE) AS rz20_tds,
                avg({play_epa} ORDER BY pl.play_id) FILTER (WHERE pl.play_type IN ('pass', 'run')) AS epa_per_play,
                CAST(count(*) FILTER (WHERE pl.play_type = 'pass' AND coalesce({play_was_pressure}, false)) AS DOUBLE) AS pressured_passes,
                CAST(count(*) FILTER (WHERE pl.play_type = 'pass' AND {play_was_pressure} IS NOT NULL) AS DOUBLE) AS charted_pressure_passes
            FROM read_parquet('{sql_path(play_glob)}', union_by_name=true) pl
            WHERE pl.season >= {_LOOKBACK_MIN_SEASON} AND pl.posteam IS NOT NULL
            GROUP BY pl.game_id, pl.posteam
        ),
        pos_allowed_agg AS (
            SELECT
                game_id,
                def_team,
                sum(dk_points ORDER BY gsis_id) FILTER (WHERE classic_position = 'QB') AS qb_dk_allowed,
                sum(dk_points ORDER BY gsis_id) FILTER (WHERE classic_position = 'RB') AS rb_dk_allowed,
                sum(rushing_yards) FILTER (WHERE classic_position = 'RB') AS rb_rush_yds_allowed,
                sum(targets) FILTER (WHERE classic_position = 'RB') AS rb_targets_allowed,
                sum(dk_points ORDER BY gsis_id) FILTER (WHERE classic_position = 'WR') AS wr_dk_allowed,
                sum(targets) FILTER (WHERE classic_position = 'WR') AS wr_targets_allowed,
                sum(dk_points ORDER BY gsis_id) FILTER (WHERE classic_position = 'TE') AS te_dk_allowed,
                sum(targets) FILTER (WHERE classic_position = 'TE') AS te_targets_allowed
            FROM (
                SELECT
                    pg.game_id,
                    pg.opponent AS def_team,
                    pg.gsis_id,
                    {dk_off_expr} AS dk_points,
                    CAST(coalesce(pg.rushing_yards, 0) AS DOUBLE) AS rushing_yards,
                    CAST(coalesce(pg.targets, 0) AS DOUBLE) AS targets,
                    CASE
                        WHEN pg.roster_position IS NOT NULL THEN pg.roster_position
                        WHEN pg.snap_count_position IN ('RB', 'FB', 'HB') THEN 'RB'
                        WHEN pg.snap_count_position IN ('QB', 'WR', 'TE') THEN pg.snap_count_position
                    END AS classic_position
                FROM read_parquet('{sql_path(player_game_path)}') pg
                WHERE pg.season >= {_LOOKBACK_MIN_SEASON}
            )
            GROUP BY game_id, def_team
        ),
        played_team_stats AS (
            SELECT
                st.game_id,
                st.team,
                st.season,
                st.kickoff_utc,
                st.played_actual_qb_id,
                coalesce(po.scrimmage_plays, CAST(coalesce(tg.attempts, 0) + coalesce(tg.sacks_suffered, 0) + coalesce(tg.carries, 0) AS DOUBLE)) AS off_plays,
                po.neutral_pass_plays,
                po.neutral_scrimmage_plays,
                po.pass_oe_avg,
                CAST(coalesce(tg.attempts, 0) + coalesce(tg.sacks_suffered, 0) AS DOUBLE) AS off_dropbacks,
                CAST(coalesce(tg.attempts, 0) AS DOUBLE) AS off_attempts,
                CAST(coalesce(tg.carries, 0) AS DOUBLE) AS off_carries,
                coalesce(po.rz20_plays, 0.0) AS off_rz20_plays,
                coalesce(po.gl5_plays, 0.0) AS off_gl5_plays,
                po.epa_per_play AS off_epa_per_play,
                {tg_pass_epa} AS off_pass_epa_sum,
                {tg_rush_epa} AS off_rush_epa_sum,
                CAST(tg.points_scored AS DOUBLE) AS off_points,
                CAST(coalesce(tg.sacks_suffered, 0) AS DOUBLE) AS off_sacks_suffered,
                po.pressured_passes AS off_pressured_passes,
                po.charted_pressure_passes AS off_charted_pressure_passes,
                CAST(coalesce(tg.passing_interceptions, 0) AS DOUBLE) AS off_interceptions,
                CAST(coalesce(tg.passing_interceptions, 0) AS DOUBLE) + coalesce({tg_fumbles_lost}, 0.0) AS off_turnovers,
                {dk_dst_expr} AS def_dk_dst_points,
                CAST(tg.points_allowed_excluding_offense AS DOUBLE) AS def_pa_excl_off,
                CAST(coalesce(tg.team_def_sacks, 0) AS DOUBLE) AS def_sacks,
                CAST(coalesce(opp_tg.attempts, 0) + coalesce(opp_tg.sacks_suffered, 0) AS DOUBLE) AS opp_dropbacks_faced,
                opp_po.pressured_passes AS def_pressures_forced,
                opp_po.charted_pressure_passes AS def_charted_pressure_passes,
                CAST(coalesce(tg.def_interceptions, 0) AS DOUBLE) AS def_interceptions,
                CAST(coalesce(tg.fumble_recovery_opp, 0) AS DOUBLE) AS def_fumble_recoveries,
                CAST(coalesce(tg.def_interceptions, 0) + coalesce(tg.fumble_recovery_opp, 0) AS DOUBLE) AS def_takeaways,
                CAST(
                    coalesce(tg.def_tds, 0)
                    + coalesce(tg.special_teams_tds, 0)
                    + (coalesce(tg.fumble_recovery_tds, 0) - coalesce(tg.offensive_fumble_recovery_tds, 0))
                    + coalesce(tg.def_safeties, 0)
                    AS DOUBLE
                ) AS def_td_and_safety_events,
                opp_po.epa_per_play AS def_epa_per_play_allowed,
                {_col_or_null(tg_cols, "opp_tg", "passing_epa")} AS def_pass_epa_allowed_sum,
                {_col_or_null(tg_cols, "opp_tg", "rushing_epa")} AS def_rush_epa_allowed_sum,
                CAST(coalesce(opp_tg.carries, 0) AS DOUBLE) AS opp_carries_faced,
                opp_po.rz20_tds AS def_rz20_tds_allowed,
                opp_po.rz20_plays AS def_rz20_plays_faced,
                coalesce(pa.qb_dk_allowed, 0.0) AS def_qb_dk_allowed,
                coalesce(pa.rb_dk_allowed, 0.0) AS def_rb_dk_allowed,
                coalesce(pa.rb_rush_yds_allowed, 0.0) AS def_rb_rush_yds_allowed,
                coalesce(pa.rb_targets_allowed, 0.0) AS def_rb_targets_allowed,
                coalesce(pa.wr_dk_allowed, 0.0) AS def_wr_dk_allowed,
                coalesce(pa.wr_targets_allowed, 0.0) AS def_wr_targets_allowed,
                coalesce(pa.te_dk_allowed, 0.0) AS def_te_dk_allowed,
                coalesce(pa.te_targets_allowed, 0.0) AS def_te_targets_allowed
            FROM scheduled_teams st
            JOIN read_parquet('{sql_path(team_game_path)}') tg
              ON tg.game_id = st.game_id AND tg.team = st.team
            LEFT JOIN read_parquet('{sql_path(team_game_path)}') opp_tg
              ON opp_tg.game_id = st.game_id AND opp_tg.team = st.opponent
            LEFT JOIN play_off_agg po ON po.game_id = st.game_id AND po.team = st.team
            LEFT JOIN play_off_agg opp_po ON opp_po.game_id = st.game_id AND opp_po.team = st.opponent
            LEFT JOIN pos_allowed_agg pa ON pa.game_id = st.game_id AND pa.def_team = st.team
            WHERE st.is_played AND st.box_scores_add_up
            QUALIFY row_number() OVER (PARTITION BY st.team, st.kickoff_utc ORDER BY st.game_id DESC) = 1
        ),
        team_rolling_cross AS (
            SELECT
                team,
                kickoff_utc,
                played_actual_qb_id AS last_played_qb_id,
                CAST(count(*) OVER w3 AS INTEGER) AS off_prior_games_l3,
                CAST(count(*) OVER w8 AS INTEGER) AS off_prior_games_l8,
                avg(off_plays) OVER w3 AS off_plays_per_game_l3,
                avg(off_plays) OVER w8 AS off_plays_per_game_l8,
                sum(neutral_pass_plays) OVER w3 / NULLIF(sum(neutral_scrimmage_plays) OVER w3, 0) AS off_neutral_pass_rate_l3,
                sum(neutral_pass_plays) OVER w8 / NULLIF(sum(neutral_scrimmage_plays) OVER w8, 0) AS off_neutral_pass_rate_l8,
                avg(pass_oe_avg) OVER w8 AS off_pass_rate_over_expected_l8,
                avg(off_dropbacks) OVER w3 AS off_dropbacks_per_game_l3,
                avg(off_dropbacks) OVER w8 AS off_dropbacks_per_game_l8,
                avg(off_carries) OVER w3 AS off_carries_per_game_l3,
                avg(off_carries) OVER w8 AS off_carries_per_game_l8,
                avg(off_rz20_plays) OVER w8 AS off_redzone_plays_per_game_l8,
                avg(off_gl5_plays) OVER w8 AS off_goalline_plays_per_game_l8,
                avg(off_epa_per_play) OVER w3 AS off_epa_per_play_l3,
                avg(off_epa_per_play) OVER w8 AS off_epa_per_play_l8,
                sum(off_pass_epa_sum) OVER w8 / NULLIF(sum(CASE WHEN off_pass_epa_sum IS NOT NULL THEN off_dropbacks ELSE 0 END) OVER w8, 0)
                    AS off_pass_epa_per_dropback_l8,
                sum(off_rush_epa_sum) OVER w8 / NULLIF(sum(CASE WHEN off_rush_epa_sum IS NOT NULL THEN off_carries ELSE 0 END) OVER w8, 0)
                    AS off_rush_epa_per_carry_l8,
                avg(off_points) OVER w3 AS off_points_per_game_l3,
                avg(off_points) OVER w8 AS off_points_per_game_l8,
                sum(off_sacks_suffered) OVER w3 / NULLIF(sum(off_dropbacks) OVER w3, 0) AS off_sack_rate_suffered_l3,
                sum(off_sacks_suffered) OVER w8 / NULLIF(sum(off_dropbacks) OVER w8, 0) AS off_sack_rate_suffered_l8,
                sum(off_pressured_passes) OVER w8 / NULLIF(sum(off_charted_pressure_passes) OVER w8, 0) AS off_pressure_rate_allowed_l8,
                sum(off_interceptions) OVER w8 / NULLIF(sum(off_attempts) OVER w8, 0) AS off_interception_rate_thrown_l8,
                avg(off_turnovers) OVER w8 AS off_turnovers_per_game_l8,
                avg(def_dk_dst_points) OVER w3 AS def_draftkings_dst_points_per_game_l3,
                avg(def_dk_dst_points) OVER w8 AS def_draftkings_dst_points_per_game_l8,
                avg(def_pa_excl_off) OVER w3 AS def_points_allowed_excluding_offense_per_game_l3,
                avg(def_pa_excl_off) OVER w8 AS def_points_allowed_excluding_offense_per_game_l8,
                avg(def_sacks) OVER w3 AS def_sacks_per_game_l3,
                avg(def_sacks) OVER w8 AS def_sacks_per_game_l8,
                sum(def_sacks) OVER w8 / NULLIF(sum(opp_dropbacks_faced) OVER w8, 0) AS def_sack_rate_forced_l8,
                sum(def_pressures_forced) OVER w8 / NULLIF(sum(def_charted_pressure_passes) OVER w8, 0) AS def_pressure_rate_forced_l8,
                avg(def_interceptions) OVER w8 AS def_interceptions_per_game_l8,
                avg(def_fumble_recoveries) OVER w8 AS def_fumble_recoveries_per_game_l8,
                avg(def_takeaways) OVER w3 AS def_takeaways_per_game_l3,
                avg(def_takeaways) OVER w8 AS def_takeaways_per_game_l8,
                avg(def_td_and_safety_events) OVER w16 AS def_td_and_safety_events_per_game_l16,
                avg(def_epa_per_play_allowed) OVER w3 AS def_epa_per_play_allowed_l3,
                avg(def_epa_per_play_allowed) OVER w8 AS def_epa_per_play_allowed_l8,
                sum(def_pass_epa_allowed_sum) OVER w8 / NULLIF(sum(CASE WHEN def_pass_epa_allowed_sum IS NOT NULL THEN opp_dropbacks_faced ELSE 0 END) OVER w8, 0)
                    AS def_pass_epa_allowed_l8,
                sum(def_rush_epa_allowed_sum) OVER w8 / NULLIF(sum(CASE WHEN def_rush_epa_allowed_sum IS NOT NULL THEN opp_carries_faced ELSE 0 END) OVER w8, 0)
                    AS def_rush_epa_allowed_l8,
                sum(def_rz20_tds_allowed) OVER w8 / NULLIF(sum(def_rz20_plays_faced) OVER w8, 0) AS def_redzone_td_rate_allowed_l8,
                avg(def_qb_dk_allowed) OVER w8 AS def_qb_draftkings_points_allowed_per_game_l8,
                avg(def_rb_dk_allowed) OVER w8 AS def_rb_draftkings_points_allowed_per_game_l8,
                avg(def_rb_rush_yds_allowed) OVER w8 AS def_rb_rushing_yards_allowed_per_game_l8,
                avg(def_rb_targets_allowed) OVER w8 AS def_rb_targets_allowed_per_game_l8,
                avg(def_wr_dk_allowed) OVER w8 AS def_wr_draftkings_points_allowed_per_game_l8,
                avg(def_wr_targets_allowed) OVER w8 AS def_wr_targets_allowed_per_game_l8,
                avg(def_te_dk_allowed) OVER w8 AS def_te_draftkings_points_allowed_per_game_l8,
                avg(def_te_targets_allowed) OVER w8 AS def_te_targets_allowed_per_game_l8
            FROM played_team_stats
            WINDOW
                w3 AS (PARTITION BY team ORDER BY kickoff_utc, game_id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW),
                w8 AS (PARTITION BY team ORDER BY kickoff_utc, game_id ROWS BETWEEN 7 PRECEDING AND CURRENT ROW),
                w16 AS (PARTITION BY team ORDER BY kickoff_utc, game_id ROWS BETWEEN 15 PRECEDING AND CURRENT ROW)
        ),
        team_rolling_season AS (
            -- DuckDB's avg() OVER, ORDER BY inside or not, adds a frame of over 16 rows in an order that changes with
            -- the thread count and other rows, so these average a list in game order (docs/DATA_VERIFICATION.md 3.4).
            SELECT
                team,
                season,
                kickoff_utc,
                CAST(count(*) OVER ws AS INTEGER) AS off_prior_games_season,
                list_avg(list(off_plays ORDER BY kickoff_utc, game_id) OVER ws) AS off_plays_per_game_season,
                sum(neutral_pass_plays) OVER ws / NULLIF(sum(neutral_scrimmage_plays) OVER ws, 0) AS off_neutral_pass_rate_season,
                list_avg(list(off_dropbacks ORDER BY kickoff_utc, game_id) OVER ws) AS off_dropbacks_per_game_season,
                list_avg(list(off_carries ORDER BY kickoff_utc, game_id) OVER ws) AS off_carries_per_game_season,
                list_avg(list(off_epa_per_play ORDER BY kickoff_utc, game_id) OVER ws) AS off_epa_per_play_season,
                list_avg(list(off_points ORDER BY kickoff_utc, game_id) OVER ws) AS off_points_per_game_season,
                sum(off_sacks_suffered) OVER ws / NULLIF(sum(off_dropbacks) OVER ws, 0) AS off_sack_rate_suffered_season,
                list_avg(list(def_dk_dst_points ORDER BY kickoff_utc, game_id) OVER ws) AS def_draftkings_dst_points_per_game_season,
                list_avg(list(def_pa_excl_off ORDER BY kickoff_utc, game_id) OVER ws) AS def_points_allowed_excluding_offense_per_game_season,
                list_avg(list(def_sacks ORDER BY kickoff_utc, game_id) OVER ws) AS def_sacks_per_game_season,
                sum(def_sacks) OVER ws / NULLIF(sum(opp_dropbacks_faced) OVER ws, 0) AS def_sack_rate_forced_season,
                list_avg(list(def_takeaways ORDER BY kickoff_utc, game_id) OVER ws) AS def_takeaways_per_game_season,
                list_avg(list(def_epa_per_play_allowed ORDER BY kickoff_utc, game_id) OVER ws) AS def_epa_per_play_allowed_season,
                list_avg(list(def_qb_dk_allowed ORDER BY kickoff_utc, game_id) OVER ws) AS def_qb_draftkings_points_allowed_per_game_season,
                list_avg(list(def_rb_dk_allowed ORDER BY kickoff_utc, game_id) OVER ws) AS def_rb_draftkings_points_allowed_per_game_season,
                list_avg(list(def_wr_dk_allowed ORDER BY kickoff_utc, game_id) OVER ws) AS def_wr_draftkings_points_allowed_per_game_season,
                list_avg(list(def_te_dk_allowed ORDER BY kickoff_utc, game_id) OVER ws) AS def_te_draftkings_points_allowed_per_game_season
            FROM played_team_stats
            WINDOW ws AS (PARTITION BY team, season ORDER BY kickoff_utc, game_id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
        ),
        own_context AS (
            SELECT
                st.game_id,
                st.team,
                st.opponent,
                st.season,
                st.week,
                st.game_type,
                st.kickoff_utc,
                st.is_played,
                st.is_designated_home,
                st.location,
                st.div_game,
                st.roof,
                st.is_indoors,
                st.pregame_surface,
                st.team_rest,
                st.opponent_rest,
                st.rest_advantage,
                st.is_short_week,
                st.is_post_bye,
                st.favored_by,
                st.total_line,
                st.team_implied_total,
                st.opponent_implied_total,
                st.team_vig_free_win_probability,
                eqb.expected_starting_qb_id,
                CASE
                    WHEN eqb.expected_starting_qb_id IS NOT NULL AND tc.last_played_qb_id IS NOT NULL
                    THEN eqb.expected_starting_qb_id != tc.last_played_qb_id
                END AS is_expected_qb_change,
                coalesce(qbr.prior_starts_l16, 0) AS expected_qb_prior_starts_l16,
                qbr.pass_epa_per_dropback_l8 AS expected_qb_pass_epa_per_dropback_l8,
                qbr.sack_rate_l8 AS expected_qb_sack_rate_l8,
                qbr.interception_rate_l8 AS expected_qb_interception_rate_l8,
                coalesce(tc.off_prior_games_l3, 0) AS off_prior_games_l3,
                coalesce(tc.off_prior_games_l8, 0) AS off_prior_games_l8,
                coalesce(ts.off_prior_games_season, 0) AS off_prior_games_season,
                tc.off_plays_per_game_l3,
                tc.off_plays_per_game_l8,
                ts.off_plays_per_game_season,
                tc.off_neutral_pass_rate_l3,
                tc.off_neutral_pass_rate_l8,
                ts.off_neutral_pass_rate_season,
                tc.off_pass_rate_over_expected_l8,
                tc.off_dropbacks_per_game_l3,
                tc.off_dropbacks_per_game_l8,
                ts.off_dropbacks_per_game_season,
                tc.off_carries_per_game_l3,
                tc.off_carries_per_game_l8,
                ts.off_carries_per_game_season,
                tc.off_redzone_plays_per_game_l8,
                tc.off_goalline_plays_per_game_l8,
                tc.off_epa_per_play_l3,
                tc.off_epa_per_play_l8,
                ts.off_epa_per_play_season,
                tc.off_pass_epa_per_dropback_l8,
                tc.off_rush_epa_per_carry_l8,
                tc.off_points_per_game_l3,
                tc.off_points_per_game_l8,
                ts.off_points_per_game_season,
                tc.off_sack_rate_suffered_l3,
                tc.off_sack_rate_suffered_l8,
                ts.off_sack_rate_suffered_season,
                tc.off_pressure_rate_allowed_l8,
                tc.off_interception_rate_thrown_l8,
                tc.off_turnovers_per_game_l8,
                tc.def_draftkings_dst_points_per_game_l3,
                tc.def_draftkings_dst_points_per_game_l8,
                ts.def_draftkings_dst_points_per_game_season,
                tc.def_points_allowed_excluding_offense_per_game_l3,
                tc.def_points_allowed_excluding_offense_per_game_l8,
                ts.def_points_allowed_excluding_offense_per_game_season,
                tc.def_sacks_per_game_l3,
                tc.def_sacks_per_game_l8,
                ts.def_sacks_per_game_season,
                tc.def_sack_rate_forced_l8,
                ts.def_sack_rate_forced_season,
                tc.def_pressure_rate_forced_l8,
                tc.def_interceptions_per_game_l8,
                tc.def_fumble_recoveries_per_game_l8,
                tc.def_takeaways_per_game_l3,
                tc.def_takeaways_per_game_l8,
                ts.def_takeaways_per_game_season,
                tc.def_td_and_safety_events_per_game_l16,
                tc.def_epa_per_play_allowed_l3,
                tc.def_epa_per_play_allowed_l8,
                ts.def_epa_per_play_allowed_season,
                tc.def_pass_epa_allowed_l8,
                tc.def_rush_epa_allowed_l8,
                tc.def_redzone_td_rate_allowed_l8,
                tc.def_qb_draftkings_points_allowed_per_game_l8,
                ts.def_qb_draftkings_points_allowed_per_game_season,
                tc.def_rb_draftkings_points_allowed_per_game_l8,
                ts.def_rb_draftkings_points_allowed_per_game_season,
                tc.def_rb_rushing_yards_allowed_per_game_l8,
                tc.def_rb_targets_allowed_per_game_l8,
                tc.def_wr_draftkings_points_allowed_per_game_l8,
                ts.def_wr_draftkings_points_allowed_per_game_season,
                tc.def_wr_targets_allowed_per_game_l8,
                tc.def_te_draftkings_points_allowed_per_game_l8,
                ts.def_te_draftkings_points_allowed_per_game_season,
                tc.def_te_targets_allowed_per_game_l8
            FROM scheduled_teams st
            LEFT JOIN expected_qb_by_game eqb ON eqb.game_id = st.game_id AND eqb.team = st.team
            ASOF LEFT JOIN team_rolling_cross tc
              ON tc.team = st.team AND tc.kickoff_utc < st.kickoff_utc
            ASOF LEFT JOIN team_rolling_season ts
              ON ts.team = st.team AND ts.season = st.season AND ts.kickoff_utc < st.kickoff_utc
            ASOF LEFT JOIN qb_rolling qbr
              ON qbr.gsis_id = eqb.expected_starting_qb_id AND qbr.kickoff_utc < st.kickoff_utc
            WHERE st.season >= {STRICT_MIN_SEASON}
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
            CASE WHEN oc.is_played AND tg.game_id IS NOT NULL THEN CAST(
                coalesce(tg.def_tds, 0)
                + coalesce(tg.special_teams_tds, 0)
                + (coalesce(tg.fumble_recovery_tds, 0) - coalesce(tg.offensive_fumble_recovery_tds, 0))
                AS DOUBLE
            ) END AS target_dst_touchdowns,
            CASE WHEN oc.is_played AND tg.game_id IS NOT NULL THEN CAST(
                coalesce(tg.def_punt_blocks, 0) + coalesce(tg.def_pat_blocks, 0) + coalesce(tg.def_fg_blocks, 0)
                AS DOUBLE
            ) END AS target_dst_blocked_kicks,
            CASE WHEN oc.is_played THEN CAST(tg.def_2pt_made AS DOUBLE) END AS target_dst_two_point_returns,
            CASE WHEN oc.is_played THEN CAST(tg.points_allowed_excluding_offense AS DOUBLE) END
                AS target_points_allowed_excluding_offense,
            CASE WHEN oc.is_played THEN {dk_dst_expr} END AS target_draftkings_dst_points
        FROM own_context oc
        LEFT JOIN own_context opp ON opp.game_id = oc.game_id AND opp.team = oc.opponent
        LEFT JOIN read_parquet('{sql_path(team_game_path)}') tg
          ON oc.is_played AND tg.game_id = oc.game_id AND tg.team = oc.team
        ORDER BY oc.game_id, oc.team
    """
    return _write_feature_parquet(connection, query, staged_features_dir / "team_game_features.parquet")


def _build_player_game_features_table(
    connection: duckdb.DuckDBPyConnection,
    core_dir: Path,
    staged_features_dir: Path,
    draftkings_path: Path,
) -> int:
    rules = load_draftkings_rules(draftkings_path)
    game_path = core_dir / "game.parquet"
    team_game_path = core_dir / "team_game.parquet"
    player_path = core_dir / "player.parquet"
    player_game_path = core_dir / "player_game.parquet"
    play_glob = core_dir / "play" / "*.parquet"
    pwa_path = core_dir / "player_week_availability.parquet"
    gdc_path = core_dir / "game_depth_chart.parquet"
    team_features_path = staged_features_dir / "team_game_features.parquet"

    player_cols = _describe_columns(connection, player_path)
    pg_cols = _describe_columns(connection, player_game_path)
    play_cols = _describe_columns(connection, play_glob, union_by_name=True)

    dk_off_expr = offense_points_sql(rules, alias="pg")
    pass_bonus_threshold = rules.offense.passing_300_yards_bonus.threshold
    rush_bonus_threshold = rules.offense.rushing_100_yards_bonus.threshold
    rec_bonus_threshold = rules.offense.receiving_100_yards_bonus.threshold

    p_draft_round = _col_or_null(player_cols, "p", "draft_round", "INTEGER")
    p_draft_pick = _col_or_null(player_cols, "p", "draft_pick", "INTEGER")
    p_rookie_season = _col_or_null(player_cols, "p", "rookie_season", "INTEGER")

    pg_pass_air = _col_or_null(pg_cols, "pg", "passing_air_yards")
    pg_pass_epa = _col_or_null(pg_cols, "pg", "passing_epa")
    pg_pass_cpoe = _col_or_null(pg_cols, "pg", "passing_cpoe")
    pg_rush_epa = _col_or_null(pg_cols, "pg", "rushing_epa")
    pg_rec_epa = _col_or_null(pg_cols, "pg", "receiving_epa")
    pg_ngs_pass_agg = _col_or_null(pg_cols, "pg", "ngs_pass_aggressiveness")
    pg_ngs_rush_ryoe = _col_or_null(pg_cols, "pg", "ngs_rush_ryoe_per_att")
    pg_ngs_rec_sep = _col_or_null(pg_cols, "pg", "ngs_rec_avg_separation")
    pg_ngs_rec_yace = _col_or_null(pg_cols, "pg", "ngs_rec_avg_yac_above_expectation")
    pg_pfr_press_pct = _col_or_null(pg_cols, "pg", "pfr_pass_times_pressured_pct")
    pg_pfr_rush_yac = _col_or_null(pg_cols, "pg", "pfr_rush_yards_after_contact_avg")
    pg_pfr_rec_drop = _col_or_null(pg_cols, "pg", "pfr_rec_drop_pct")

    pl_yardline = _col_or_null(play_cols, "pl", "yardline_100")
    pl_pass_att = _col_or_null(play_cols, "pl", "pass_attempt", "INTEGER")
    pl_rush_att = _col_or_null(play_cols, "pl", "rush_attempt", "INTEGER")
    pl_sack = _col_or_null(play_cols, "pl", "sack", "INTEGER")
    pl_passer = _col_or_null(play_cols, "pl", "passer_player_id", "VARCHAR")
    pl_rusher = _col_or_null(play_cols, "pl", "rusher_player_id", "VARCHAR")
    pl_receiver = _col_or_null(play_cols, "pl", "receiver_player_id", "VARCHAR")

    listing_is_candidate = _depth_chart_listing_is_candidate_sql(
        pwa_path, listing="dc", season="tg.season", week="tg.week"
    )

    query = f"""
        WITH all_team_games AS (
            SELECT
                g.game_id,
                g.home_team AS team,
                g.away_team AS opponent,
                CAST(g.season AS INTEGER) AS season,
                CAST(g.week AS INTEGER) AS week,
                g.game_type,
                g.gameday,
                g.kickoff_utc,
                (g.home_score IS NOT NULL) AS is_played,
                coalesce(g.box_scores_add_up, false) AS box_scores_add_up
            FROM read_parquet('{sql_path(game_path)}') g
            WHERE g.season >= {_LOOKBACK_MIN_SEASON}
            UNION ALL
            SELECT
                g.game_id,
                g.away_team AS team,
                g.home_team AS opponent,
                CAST(g.season AS INTEGER) AS season,
                CAST(g.week AS INTEGER) AS week,
                g.game_type,
                g.gameday,
                g.kickoff_utc,
                (g.home_score IS NOT NULL) AS is_played,
                coalesce(g.box_scores_add_up, false) AS box_scores_add_up
            FROM read_parquet('{sql_path(game_path)}') g
            WHERE g.season >= {_LOOKBACK_MIN_SEASON}
        ),
        played_team_seq AS (
            SELECT
                game_id,
                team,
                season,
                kickoff_utc,
                row_number() OVER (PARTITION BY team ORDER BY kickoff_utc, game_id) AS team_played_seq
            FROM all_team_games
            WHERE is_played AND box_scores_add_up
            QUALIFY row_number() OVER (PARTITION BY team, kickoff_utc ORDER BY game_id DESC) = 1
        ),
        dc_skill AS (
            SELECT
                gdc.game_id,
                gdc.team,
                gdc.gsis_id,
                gdc.source_kind AS depth_source_kind,
                gdc.depth_rank AS slot_depth_rank,
                gdc.depth_position = 'FB' AS is_listed_fullback,
                gdc.full_name AS dc_full_name,
                CASE
                    WHEN gdc.depth_position = 'QB' THEN 'QB'
                    WHEN gdc.depth_position IN ('RB', 'FB', 'HB') THEN 'RB'
                    WHEN gdc.depth_position IN ('WR', 'LWR', 'RWR', 'SWR') THEN 'WR'
                    WHEN gdc.depth_position = 'TE' THEN 'TE'
                END AS dc_classic_position
            FROM read_parquet('{sql_path(gdc_path)}') gdc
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
            FROM read_parquet('{sql_path(pwa_path)}')
        ),
        candidate_keys AS (
            SELECT tg.game_id, tg.team, pwa.gsis_id
            FROM (SELECT game_id, season, week, team FROM all_team_games WHERE season >= {STRICT_MIN_SEASON}) tg
            JOIN read_parquet('{sql_path(pwa_path)}') pwa
              ON pwa.season = tg.season AND pwa.week = tg.week AND pwa.team = tg.team
            WHERE pwa.roster_position IN ('QB', 'RB', 'WR', 'TE')
              AND pwa.roster_status IN ('ACT', 'INA')
            UNION
            SELECT tg.game_id, tg.team, dc.gsis_id
            FROM (SELECT game_id, season, week, team FROM all_team_games WHERE season >= {STRICT_MIN_SEASON}) tg
            JOIN dc_skill dc
              ON dc.game_id = tg.game_id AND dc.team = tg.team
            LEFT JOIN read_parquet('{sql_path(pwa_path)}') pwa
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
                    dc.dc_classic_position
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
                dc.dc_full_name
            FROM candidate_keys ck
            JOIN all_team_games tg ON tg.game_id = ck.game_id AND tg.team = ck.team
            LEFT JOIN pwa_team_weeks ptw
              ON ptw.season = tg.season AND ptw.week = tg.week AND ptw.team = tg.team
            LEFT JOIN read_parquet('{sql_path(pwa_path)}') pwa
              ON pwa.season = tg.season AND pwa.week = tg.week
             AND pwa.team = tg.team AND pwa.gsis_id = ck.gsis_id
            LEFT JOIN dc_skill dc
              ON dc.game_id = ck.game_id AND dc.team = ck.team AND dc.gsis_id = ck.gsis_id
        ),
        play_rz_player AS (
            SELECT game_id, gsis_id,
                   sum(rz20_pass_att) AS rz20_pass_att,
                   sum(rz10_pass_att) AS rz10_pass_att,
                   sum(rz20_carries) AS rz20_carries,
                   sum(rz5_carries) AS rz5_carries,
                   sum(rz20_targets) AS rz20_targets,
                   sum(rz10_targets) AS rz10_targets
            FROM (
                SELECT pl.game_id, {pl_passer} AS gsis_id,
                       CAST(count(*) FILTER (WHERE {pl_yardline} <= 20) AS DOUBLE) AS rz20_pass_att,
                       CAST(count(*) FILTER (WHERE {pl_yardline} <= 10) AS DOUBLE) AS rz10_pass_att,
                       0.0 AS rz20_carries, 0.0 AS rz5_carries, 0.0 AS rz20_targets, 0.0 AS rz10_targets
                FROM read_parquet('{sql_path(play_glob)}', union_by_name=true) pl
                WHERE pl.season >= {_LOOKBACK_MIN_SEASON}
                  AND coalesce({pl_pass_att}, 0) = 1 AND coalesce({pl_sack}, 0) = 0 AND {pl_passer} IS NOT NULL
                GROUP BY pl.game_id, {pl_passer}
                UNION ALL
                SELECT pl.game_id, {pl_rusher} AS gsis_id,
                       0.0, 0.0,
                       CAST(count(*) FILTER (WHERE {pl_yardline} <= 20) AS DOUBLE),
                       CAST(count(*) FILTER (WHERE {pl_yardline} <= 5) AS DOUBLE),
                       0.0, 0.0
                FROM read_parquet('{sql_path(play_glob)}', union_by_name=true) pl
                WHERE pl.season >= {_LOOKBACK_MIN_SEASON}
                  AND coalesce({pl_rush_att}, 0) = 1 AND {pl_rusher} IS NOT NULL
                GROUP BY pl.game_id, {pl_rusher}
                UNION ALL
                SELECT pl.game_id, {pl_receiver} AS gsis_id,
                       0.0, 0.0, 0.0, 0.0,
                       CAST(count(*) FILTER (WHERE {pl_yardline} <= 20) AS DOUBLE),
                       CAST(count(*) FILTER (WHERE {pl_yardline} <= 10) AS DOUBLE)
                FROM read_parquet('{sql_path(play_glob)}', union_by_name=true) pl
                WHERE pl.season >= {_LOOKBACK_MIN_SEASON}
                  AND coalesce({pl_pass_att}, 0) = 1 AND coalesce({pl_sack}, 0) = 0 AND {pl_receiver} IS NOT NULL
                GROUP BY pl.game_id, {pl_receiver}
            )
            GROUP BY game_id, gsis_id
        ),
        play_rz_team AS (
            SELECT
                pl.game_id,
                pl.posteam AS team,
                CAST(count(*) FILTER (
                    WHERE {pl_yardline} <= 20
                      AND ((coalesce({pl_pass_att}, 0) = 1 AND coalesce({pl_sack}, 0) = 0) OR coalesce({pl_rush_att}, 0) = 1)
                ) AS DOUBLE) AS team_rz20_opps
            FROM read_parquet('{sql_path(play_glob)}', union_by_name=true) pl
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
                pts.team_played_seq,
                CASE
                    WHEN pg.roster_position IN ('QB', 'RB', 'WR', 'TE') THEN pg.roster_position
                    WHEN dc.dc_classic_position IS NOT NULL THEN dc.dc_classic_position
                    WHEN pg.snap_count_position IN ('RB', 'FB', 'HB') THEN 'RB'
                    WHEN pg.snap_count_position IN ('QB', 'WR', 'TE') THEN pg.snap_count_position
                END AS hist_classic_position,
                row_number() OVER (PARTITION BY pg.gsis_id ORDER BY atg.kickoff_utc, pg.game_id) AS player_game_seq,
                CAST(coalesce(pg.offense_snaps, 0) AS DOUBLE) AS offense_snaps,
                CAST(coalesce(pg.offense_pct, 0.0) AS DOUBLE) AS offense_pct,
                CAST(coalesce(pg.attempts, 0) AS DOUBLE) AS pass_attempts,
                CAST(coalesce(pg.completions, 0) AS DOUBLE) AS completions,
                CAST(coalesce(pg.attempts, 0) + coalesce(pg.sacks_suffered, 0) AS DOUBLE) AS dropbacks,
                CAST(coalesce(pg.passing_yards, 0) AS DOUBLE) AS passing_yards,
                CAST(coalesce(pg.passing_tds, 0) AS DOUBLE) AS passing_tds,
                CAST(coalesce(pg.passing_interceptions, 0) AS DOUBLE) AS passing_interceptions,
                coalesce({pg_pass_air}, 0.0) AS passing_air_yards,
                {pg_pass_epa} AS passing_epa,
                {pg_pass_cpoe} AS passing_cpoe,
                CAST(coalesce(pg.carries, 0) AS DOUBLE) AS carries,
                CAST(coalesce(pg.carries, 0) AS DOUBLE) / NULLIF(CAST(tg.carries AS DOUBLE), 0.0) AS team_carry_share,
                CAST(coalesce(pg.rushing_yards, 0) AS DOUBLE) AS rushing_yards,
                CAST(coalesce(pg.rushing_tds, 0) AS DOUBLE) AS rushing_tds,
                {pg_rush_epa} AS rushing_epa,
                CAST(coalesce(pg.targets, 0) AS DOUBLE) AS targets,
                CAST(pg.target_share AS DOUBLE) AS target_share,
                CAST(coalesce(pg.receptions, 0) AS DOUBLE) AS receptions,
                CAST(coalesce(pg.receiving_yards, 0) AS DOUBLE) AS receiving_yards,
                CAST(pg.air_yards_share AS DOUBLE) AS air_yards_share,
                CAST(pg.wopr AS DOUBLE) AS wopr,
                CAST(coalesce(pg.receiving_tds, 0) AS DOUBLE) AS receiving_tds,
                {pg_rec_epa} AS receiving_epa,
                coalesce(rzp.rz20_pass_att, 0.0) AS rz20_pass_att,
                coalesce(rzp.rz10_pass_att, 0.0) AS rz10_pass_att,
                coalesce(rzp.rz20_carries, 0.0) AS rz20_carries,
                coalesce(rzp.rz5_carries, 0.0) AS rz5_carries,
                coalesce(rzp.rz20_targets, 0.0) AS rz20_targets,
                coalesce(rzp.rz10_targets, 0.0) AS rz10_targets,
                coalesce(rzp.rz20_carries, 0.0) + coalesce(rzp.rz20_targets, 0.0) AS rz20_skill_opps,
                coalesce(rzt.team_rz20_opps, 0.0) AS team_rz20_opps,
                CAST(pg.expected_total_fantasy_points AS DOUBLE) AS expected_total_fp,
                CAST(pg.expected_receptions AS DOUBLE) AS expected_receptions,
                CAST(pg.expected_total_touchdown AS DOUBLE) AS expected_total_td,
                CAST(pg.total_fantasy_points_over_expected AS DOUBLE) AS fp_over_expected,
                {pg_ngs_pass_agg} AS ngs_pass_aggressiveness,
                {pg_ngs_rush_ryoe} AS ngs_rush_ryoe_per_att,
                {pg_ngs_rec_sep} AS ngs_rec_avg_separation,
                {pg_ngs_rec_yace} AS ngs_rec_yac_above_expectation,
                {pg_pfr_press_pct} AS pfr_pass_pressured_pct,
                {pg_pfr_rush_yac} AS pfr_rush_yac_per_att,
                {pg_pfr_rec_drop} AS pfr_rec_drop_pct,
                {dk_off_expr} AS dk_offense_points,
                CASE WHEN coalesce(pg.passing_yards, 0) >= {pass_bonus_threshold} THEN 1.0 ELSE 0.0 END AS hit_300_pass,
                CASE WHEN coalesce(pg.rushing_yards, 0) >= {rush_bonus_threshold} THEN 1.0 ELSE 0.0 END AS hit_100_rush,
                CASE WHEN coalesce(pg.receiving_yards, 0) >= {rec_bonus_threshold} THEN 1.0 ELSE 0.0 END AS hit_100_rec
            FROM read_parquet('{sql_path(player_game_path)}') pg
            JOIN all_team_games atg ON atg.game_id = pg.game_id AND atg.team = pg.team
            JOIN played_team_seq pts ON pts.game_id = pg.game_id AND pts.team = pg.team
            LEFT JOIN read_parquet('{sql_path(team_game_path)}') tg ON tg.game_id = pg.game_id AND tg.team = pg.team
            LEFT JOIN play_rz_player rzp ON rzp.game_id = pg.game_id AND rzp.gsis_id = pg.gsis_id
            LEFT JOIN play_rz_team rzt ON rzt.game_id = pg.game_id AND rzt.team = pg.team
            LEFT JOIN dc_skill dc ON dc.game_id = pg.game_id AND dc.team = pg.team AND dc.gsis_id = pg.gsis_id
            WHERE atg.is_played AND atg.box_scores_add_up
            QUALIFY row_number() OVER (PARTITION BY pg.gsis_id, atg.kickoff_utc ORDER BY pg.game_id DESC) = 1
        ),
        player_rolling_cross AS (
            SELECT
                gsis_id,
                kickoff_utc,
                team AS last_played_team,
                team_played_seq AS last_played_team_seq,
                CAST(count(*) OVER w3 AS INTEGER) AS prior_played_games_l3,
                CAST(count(*) OVER w8 AS INTEGER) AS prior_played_games_l8,
                offense_snaps AS offense_snaps_l1,
                avg(offense_snaps) OVER w3 AS offense_snaps_l3,
                avg(offense_snaps) OVER w8 AS offense_snaps_l8,
                offense_pct AS offense_pct_l1,
                avg(offense_pct) OVER w3 AS offense_pct_l3,
                avg(offense_pct) OVER w8 AS offense_pct_l8,
                sum(offense_pct * pow(2.0, (player_game_seq - 120.0) / 4.0)) OVER w16
                    / NULLIF(sum(pow(2.0, (player_game_seq - 120.0) / 4.0)) OVER w16, 0) AS offense_pct_ewma,
                pass_attempts AS pass_attempts_l1,
                avg(pass_attempts) OVER w3 AS pass_attempts_l3,
                avg(pass_attempts) OVER w8 AS pass_attempts_l8,
                avg(completions) OVER w8 AS completions_l8,
                sum(completions) OVER w8 / NULLIF(sum(pass_attempts) OVER w8, 0) AS completion_pct_l8,
                avg(passing_yards) OVER w3 AS passing_yards_l3,
                avg(passing_yards) OVER w8 AS passing_yards_l8,
                sum(passing_yards) OVER w8 / NULLIF(sum(pass_attempts) OVER w8, 0) AS yards_per_attempt_l8,
                avg(passing_tds) OVER w8 AS passing_tds_l8,
                avg(passing_interceptions) OVER w8 AS passing_interceptions_l8,
                avg(passing_air_yards) OVER w8 AS passing_air_yards_l8,
                sum(passing_epa) OVER w8 / NULLIF(sum(CASE WHEN passing_epa IS NOT NULL THEN dropbacks ELSE 0 END) OVER w8, 0)
                    AS passing_epa_per_dropback_l8,
                sum(passing_cpoe * pass_attempts) OVER w8
                    / NULLIF(sum(CASE WHEN passing_cpoe IS NOT NULL THEN pass_attempts ELSE 0 END) OVER w8, 0)
                    AS passing_cpoe_l8,
                carries AS carries_l1,
                avg(carries) OVER w3 AS carries_l3,
                avg(carries) OVER w8 AS carries_l8,
                avg(coalesce(team_carry_share, 0.0)) OVER w3 AS team_carry_share_l3,
                avg(coalesce(team_carry_share, 0.0)) OVER w8 AS team_carry_share_l8,
                avg(rushing_yards) OVER w3 AS rushing_yards_l3,
                avg(rushing_yards) OVER w8 AS rushing_yards_l8,
                sum(rushing_yards) OVER w8 / NULLIF(sum(carries) OVER w8, 0) AS yards_per_carry_l8,
                avg(rushing_tds) OVER w8 AS rushing_tds_l8,
                sum(rushing_epa) OVER w8 / NULLIF(sum(CASE WHEN rushing_epa IS NOT NULL THEN carries ELSE 0 END) OVER w8, 0)
                    AS rushing_epa_per_carry_l8,
                targets AS targets_l1,
                avg(targets) OVER w3 AS targets_l3,
                avg(targets) OVER w8 AS targets_l8,
                coalesce(target_share, 0.0) AS receiving_target_share_l1,
                avg(coalesce(target_share, 0.0)) OVER w3 AS receiving_target_share_l3,
                avg(coalesce(target_share, 0.0)) OVER w8 AS receiving_target_share_l8,
                sum(coalesce(target_share, 0.0) * pow(2.0, (player_game_seq - 120.0) / 4.0)) OVER w16
                    / NULLIF(sum(pow(2.0, (player_game_seq - 120.0) / 4.0)) OVER w16, 0) AS receiving_target_share_ewma,
                avg(receptions) OVER w3 AS receptions_l3,
                avg(receptions) OVER w8 AS receptions_l8,
                sum(receptions) OVER w8 / NULLIF(sum(targets) OVER w8, 0) AS catch_rate_l8,
                avg(receiving_yards) OVER w3 AS receiving_yards_l3,
                avg(receiving_yards) OVER w8 AS receiving_yards_l8,
                sum(receiving_yards) OVER w8 / NULLIF(sum(targets) OVER w8, 0) AS yards_per_target_l8,
                avg(coalesce(air_yards_share, 0.0)) OVER w8 AS air_yards_share_l8,
                avg(coalesce(wopr, 0.0)) OVER w8 AS wopr_l8,
                avg(receiving_tds) OVER w8 AS receiving_tds_l8,
                sum(receiving_epa) OVER w8 / NULLIF(sum(CASE WHEN receiving_epa IS NOT NULL THEN targets ELSE 0 END) OVER w8, 0)
                    AS receiving_epa_per_target_l8,
                avg(rz20_pass_att) OVER w8 AS rz20_pass_attempts_l8,
                avg(rz10_pass_att) OVER w8 AS rz10_pass_attempts_l8,
                avg(rz20_carries) OVER w8 AS rz20_carries_l8,
                avg(rz5_carries) OVER w8 AS rz5_carries_l8,
                avg(rz20_targets) OVER w8 AS rz20_targets_l8,
                avg(rz10_targets) OVER w8 AS rz10_targets_l8,
                sum(rz20_skill_opps) OVER w8 / NULLIF(sum(team_rz20_opps) OVER w8, 0) AS team_rz20_opportunity_share_l8,
                CAST(count(expected_total_fp) OVER w8 AS INTEGER) AS prior_exp_fp_games_l8,
                avg(expected_total_fp) OVER w3 AS expected_total_fantasy_points_l3,
                avg(expected_total_fp) OVER w8 AS expected_total_fantasy_points_l8,
                avg(expected_receptions) OVER w8 AS expected_receptions_l8,
                avg(expected_total_td) OVER w8 AS expected_total_touchdowns_l8,
                avg(fp_over_expected) OVER w8 AS fantasy_points_over_expected_l8,
                avg(ngs_pass_aggressiveness) OVER w8 AS ngs_pass_aggressiveness_l8,
                avg(ngs_rush_ryoe_per_att) OVER w8 AS ngs_rush_ryoe_per_att_l8,
                avg(ngs_rec_avg_separation) OVER w8 AS ngs_rec_avg_separation_l8,
                avg(ngs_rec_yac_above_expectation) OVER w8 AS ngs_rec_yac_above_expectation_l8,
                avg(pfr_pass_pressured_pct) OVER w8 AS pfr_pass_pressured_pct_l8,
                avg(pfr_rush_yac_per_att) OVER w8 AS pfr_rush_yac_per_att_l8,
                avg(pfr_rec_drop_pct) OVER w8 AS pfr_rec_drop_pct_l8,
                dk_offense_points AS draftkings_offense_points_l1,
                avg(dk_offense_points) OVER w3 AS draftkings_offense_points_l3,
                avg(dk_offense_points) OVER w8 AS draftkings_offense_points_l8,
                sum(dk_offense_points * pow(2.0, (player_game_seq - 120.0) / 4.0)) OVER w16
                    / NULLIF(sum(pow(2.0, (player_game_seq - 120.0) / 4.0)) OVER w16, 0) AS draftkings_offense_points_ewma,
                stddev_samp(dk_offense_points) OVER w8 AS draftkings_offense_points_std_l8,
                max(dk_offense_points) OVER w8 AS draftkings_offense_points_max_l8,
                avg(hit_300_pass) OVER w16 AS hit_300_pass_yd_rate_l16,
                avg(hit_100_rush) OVER w16 AS hit_100_rush_yd_rate_l16,
                avg(hit_100_rec) OVER w16 AS hit_100_rec_yd_rate_l16
            FROM player_played_stats
            WINDOW
                w3 AS (PARTITION BY gsis_id ORDER BY kickoff_utc, game_id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW),
                w8 AS (PARTITION BY gsis_id ORDER BY kickoff_utc, game_id ROWS BETWEEN 7 PRECEDING AND CURRENT ROW),
                w16 AS (PARTITION BY gsis_id ORDER BY kickoff_utc, game_id ROWS BETWEEN 15 PRECEDING AND CURRENT ROW)
        ),
        candidates_one_per_game AS (
            SELECT c.*, prc.offense_pct_l8 AS prior_offense_pct_l8
            FROM candidates_raw c
            ASOF LEFT JOIN player_rolling_cross prc
              ON prc.gsis_id = c.gsis_id AND prc.kickoff_utc < c.kickoff_utc
            QUALIFY row_number() OVER (
                PARTITION BY c.game_id, c.gsis_id
                ORDER BY c.on_active_roster DESC, coalesce(c.slot_depth_rank, 99), c.team
            ) = 1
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
                ORDER BY coalesce(c.slot_depth_rank, 99), c.is_listed_fullback, c.prior_offense_pct_l8 DESC NULLS LAST, c.gsis_id
            )
        ),
        candidate_played_outcomes AS (
            SELECT
                c.gsis_id,
                c.kickoff_utc,
                c.game_id,
                (coalesce(pg.offense_snaps, 0) > 0 OR coalesce(pg.has_stat_line, false)) AS was_active_offense
            FROM candidates c
            JOIN all_team_games atg ON atg.game_id = c.game_id AND atg.team = c.team
            LEFT JOIN read_parquet('{sql_path(player_game_path)}') pg
              ON pg.game_id = c.game_id AND pg.gsis_id = c.gsis_id
            WHERE atg.is_played AND atg.box_scores_add_up
            QUALIFY row_number() OVER (PARTITION BY c.gsis_id, c.kickoff_utc ORDER BY c.game_id DESC) = 1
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
            -- DuckDB's avg() OVER, ORDER BY inside or not, adds a frame of over 16 rows in an order that changes with
            -- the thread count and other rows, so these average a list in game order (docs/DATA_VERIFICATION.md 3.4).
            SELECT
                gsis_id,
                season,
                kickoff_utc,
                CAST(count(*) OVER ws AS INTEGER) AS prior_played_games_season,
                list_avg(list(offense_snaps ORDER BY kickoff_utc, game_id) OVER ws) AS offense_snaps_season,
                list_avg(list(offense_pct ORDER BY kickoff_utc, game_id) OVER ws) AS offense_pct_season,
                list_avg(list(pass_attempts ORDER BY kickoff_utc, game_id) OVER ws) AS pass_attempts_season,
                list_avg(list(passing_yards ORDER BY kickoff_utc, game_id) OVER ws) AS passing_yards_season,
                list_avg(list(carries ORDER BY kickoff_utc, game_id) OVER ws) AS carries_season,
                list_avg(list(coalesce(team_carry_share, 0.0) ORDER BY kickoff_utc, game_id) OVER ws) AS team_carry_share_season,
                list_avg(list(rushing_yards ORDER BY kickoff_utc, game_id) OVER ws) AS rushing_yards_season,
                list_avg(list(targets ORDER BY kickoff_utc, game_id) OVER ws) AS targets_season,
                list_avg(list(coalesce(target_share, 0.0) ORDER BY kickoff_utc, game_id) OVER ws) AS receiving_target_share_season,
                list_avg(list(receptions ORDER BY kickoff_utc, game_id) OVER ws) AS receptions_season,
                list_avg(list(receiving_yards ORDER BY kickoff_utc, game_id) OVER ws) AS receiving_yards_season,
                list_avg(list(dk_offense_points ORDER BY kickoff_utc, game_id) OVER ws) AS draftkings_offense_points_season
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
                pts.team_played_seq AS last_team_seq
            FROM (SELECT * FROM all_team_games WHERE season >= {STRICT_MIN_SEASON}) tg
            ASOF LEFT JOIN played_team_seq pts
              ON pts.team = tg.team AND pts.kickoff_utc < tg.kickoff_utc
        ),
        prior_l4_contributors AS (
            SELECT
                ttps.game_id AS target_game_id,
                ttps.team,
                ttps.season,
                ttps.week,
                pps.gsis_id,
                max(pps.hist_classic_position) AS contributor_position,
                sum(coalesce(pps.target_share, 0.0) ORDER BY pps.team_played_seq) / least(ttps.last_team_seq, 4) AS contrib_target_share_l4,
                sum(coalesce(pps.air_yards_share, 0.0) ORDER BY pps.team_played_seq) / least(ttps.last_team_seq, 4) AS contrib_air_yards_share_l4,
                sum(coalesce(pps.team_carry_share, 0.0) ORDER BY pps.team_played_seq) / least(ttps.last_team_seq, 4) AS contrib_carry_share_l4,
                sum(coalesce(pps.offense_pct, 0.0) ORDER BY pps.team_played_seq) / least(ttps.last_team_seq, 4) AS contrib_offense_pct_l4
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
                plc.contrib_target_share_l4,
                plc.contrib_air_yards_share_l4,
                plc.contrib_carry_share_l4,
                plc.contrib_offense_pct_l4
            FROM prior_l4_contributors plc
            JOIN pwa_team_weeks ptw
              ON ptw.season = plc.season AND ptw.week = plc.week AND ptw.team = plc.team
            LEFT JOIN read_parquet('{sql_path(pwa_path)}') pwa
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
                coalesce(sum(ac.contrib_target_share_l4 ORDER BY ac.absent_gsis_id) FILTER (WHERE ac.absent_gsis_id != c.gsis_id), 0.0)
                    AS team_vacated_target_share_l4,
                coalesce(sum(ac.contrib_air_yards_share_l4 ORDER BY ac.absent_gsis_id) FILTER (WHERE ac.absent_gsis_id != c.gsis_id), 0.0)
                    AS team_vacated_air_yards_share_l4,
                coalesce(sum(ac.contrib_carry_share_l4 ORDER BY ac.absent_gsis_id) FILTER (WHERE ac.absent_gsis_id != c.gsis_id), 0.0)
                    AS team_vacated_carry_share_l4,
                coalesce(sum(ac.contrib_offense_pct_l4 ORDER BY ac.absent_gsis_id) FILTER (
                    WHERE ac.absent_gsis_id != c.gsis_id AND ac.contributor_position = c.classic_position
                ), 0.0) AS same_position_vacated_snap_share_l4
            FROM candidates c
            LEFT JOIN absent_l4_contributors ac ON ac.game_id = c.game_id AND ac.team = c.team
            GROUP BY c.game_id, c.gsis_id
        )
        SELECT
            c.game_id,
            c.gsis_id,
            coalesce(p.full_name, c.dc_full_name, c.gsis_id) AS full_name,
            c.season,
            c.week,
            c.game_type,
            c.kickoff_utc,
            c.team,
            c.opponent,
            c.is_played,
            c.classic_position,
            CASE WHEN p.birth_date IS NOT NULL AND c.gameday IS NOT NULL
                 THEN round(date_diff('day', p.birth_date, c.gameday) / 365.25, 2) END AS age_years,
            CASE WHEN {p_rookie_season} IS NOT NULL THEN greatest(c.season - {p_rookie_season}, 0) END AS seasons_since_rookie,
            {p_draft_round} AS draft_round,
            {p_draft_pick} AS draft_pick,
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
            car.prior_candidate_active_rate_l8,
            prc.offense_snaps_l1,
            prc.offense_snaps_l3,
            prc.offense_snaps_l8,
            prs.offense_snaps_season,
            prc.offense_pct_l1,
            prc.offense_pct_l3,
            prc.offense_pct_l8,
            prs.offense_pct_season,
            prc.offense_pct_ewma,
            prc.pass_attempts_l1,
            prc.pass_attempts_l3,
            prc.pass_attempts_l8,
            prs.pass_attempts_season,
            prc.completions_l8,
            prc.completion_pct_l8,
            prc.passing_yards_l3,
            prc.passing_yards_l8,
            prs.passing_yards_season,
            prc.yards_per_attempt_l8,
            prc.passing_tds_l8,
            prc.passing_interceptions_l8,
            prc.passing_air_yards_l8,
            prc.passing_epa_per_dropback_l8,
            prc.passing_cpoe_l8,
            prc.carries_l1,
            prc.carries_l3,
            prc.carries_l8,
            prs.carries_season,
            prc.team_carry_share_l3,
            prc.team_carry_share_l8,
            prs.team_carry_share_season,
            prc.rushing_yards_l3,
            prc.rushing_yards_l8,
            prs.rushing_yards_season,
            prc.yards_per_carry_l8,
            prc.rushing_tds_l8,
            prc.rushing_epa_per_carry_l8,
            prc.targets_l1,
            prc.targets_l3,
            prc.targets_l8,
            prs.targets_season,
            prc.receiving_target_share_l1,
            prc.receiving_target_share_l3,
            prc.receiving_target_share_l8,
            prs.receiving_target_share_season,
            prc.receiving_target_share_ewma,
            prc.receptions_l3,
            prc.receptions_l8,
            prs.receptions_season,
            prc.catch_rate_l8,
            prc.receiving_yards_l3,
            prc.receiving_yards_l8,
            prs.receiving_yards_season,
            prc.yards_per_target_l8,
            prc.air_yards_share_l8,
            prc.wopr_l8,
            prc.receiving_tds_l8,
            prc.receiving_epa_per_target_l8,
            prc.rz20_pass_attempts_l8,
            prc.rz10_pass_attempts_l8,
            prc.rz20_carries_l8,
            prc.rz5_carries_l8,
            prc.rz20_targets_l8,
            prc.rz10_targets_l8,
            prc.team_rz20_opportunity_share_l8,
            coalesce(prc.prior_exp_fp_games_l8, 0) AS prior_exp_fp_games_l8,
            prc.expected_total_fantasy_points_l3,
            prc.expected_total_fantasy_points_l8,
            prc.expected_receptions_l8,
            prc.expected_total_touchdowns_l8,
            prc.fantasy_points_over_expected_l8,
            prc.ngs_pass_aggressiveness_l8,
            prc.ngs_rush_ryoe_per_att_l8,
            prc.ngs_rec_avg_separation_l8,
            prc.ngs_rec_yac_above_expectation_l8,
            prc.pfr_pass_pressured_pct_l8,
            prc.pfr_rush_yac_per_att_l8,
            prc.pfr_rec_drop_pct_l8,
            prc.draftkings_offense_points_l1,
            prc.draftkings_offense_points_l3,
            prc.draftkings_offense_points_l8,
            prs.draftkings_offense_points_season,
            prc.draftkings_offense_points_ewma,
            prc.draftkings_offense_points_std_l8,
            prc.draftkings_offense_points_max_l8,
            prc.hit_300_pass_yd_rate_l16,
            prc.hit_100_rush_yd_rate_l16,
            prc.hit_100_rec_yd_rate_l16,
            tf.is_designated_home,
            tf.location,
            tf.div_game,
            tf.is_indoors,
            tf.pregame_surface,
            tf.team_rest,
            tf.rest_advantage,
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
            opp_tf.def_pass_epa_allowed_l8 AS opp_def_pass_epa_allowed_l8,
            opp_tf.def_rush_epa_allowed_l8 AS opp_def_rush_epa_allowed_l8,
            opp_tf.def_sack_rate_forced_l8 AS opp_def_sack_rate_forced_l8,
            CASE c.classic_position
                WHEN 'QB' THEN opp_tf.def_qb_draftkings_points_allowed_per_game_l8
                WHEN 'RB' THEN opp_tf.def_rb_draftkings_points_allowed_per_game_l8
                WHEN 'WR' THEN opp_tf.def_wr_draftkings_points_allowed_per_game_l8
                WHEN 'TE' THEN opp_tf.def_te_draftkings_points_allowed_per_game_l8
            END AS opp_def_positional_dk_points_allowed_l8,
            CASE c.classic_position
                WHEN 'QB' THEN opp_tf.def_pass_epa_allowed_l8
                WHEN 'RB' THEN opp_tf.def_rb_rushing_yards_allowed_per_game_l8
                WHEN 'WR' THEN opp_tf.def_wr_targets_allowed_per_game_l8
                WHEN 'TE' THEN opp_tf.def_te_targets_allowed_per_game_l8
            END AS opp_def_positional_volume_or_epa_allowed_l8,
            CASE WHEN c.is_played THEN (pg.gsis_id IS NOT NULL) END AS in_player_game,
            CASE WHEN c.is_played THEN (coalesce(pg.offense_snaps, 0) > 0) END AS target_played_offense_snap,
            CASE WHEN c.is_played THEN CAST(coalesce(pg.offense_snaps, 0) AS DOUBLE) END AS target_offense_snaps,
            CASE WHEN c.is_played THEN CAST(coalesce(pg.offense_pct, 0.0) AS DOUBLE) END AS target_offense_pct,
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
            ) END AS target_return_and_offensive_fumble_rec_tds,
            CASE WHEN c.is_played THEN coalesce(pg.passing_yards, 0) >= {pass_bonus_threshold} END
                AS target_hit_300_passing_yards,
            CASE WHEN c.is_played THEN coalesce(pg.rushing_yards, 0) >= {rush_bonus_threshold} END
                AS target_hit_100_rushing_yards,
            CASE WHEN c.is_played THEN coalesce(pg.receiving_yards, 0) >= {rec_bonus_threshold} END
                AS target_hit_100_receiving_yards,
            CASE WHEN c.is_played THEN coalesce({dk_off_expr}, 0.0) END AS target_draftkings_offense_points
        FROM candidates c
        LEFT JOIN read_parquet('{sql_path(player_path)}') p ON p.gsis_id = c.gsis_id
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
        ASOF LEFT JOIN candidate_active_rolling car
          ON car.gsis_id = c.gsis_id AND car.kickoff_utc < c.kickoff_utc
        LEFT JOIN vacated_by_candidate vac
          ON vac.game_id = c.game_id AND vac.gsis_id = c.gsis_id
        LEFT JOIN read_parquet('{sql_path(player_game_path)}') pg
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
    features_dir: Path,
    core_dir: Path,
    table_keys: Mapping[str, Sequence[str]],
    *,
    draftkings_path: Path = DEFAULT_DRAFTKINGS_PATH,
    connection: duckdb.DuckDBPyConnection,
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


FEATURE_TABLE_SPECS: tuple[FeatureTableSpec, ...] = (
    FeatureTableSpec(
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
    FeatureTableSpec(
        name="player_game_features",
        key_columns=("game_id", "gsis_id"),
        build=_build_player_game_features_table,
        null_rate_columns=(
            "slot_depth_rank",
            "offense_pct_l8",
            "receiving_target_share_l8",
            "expected_total_fantasy_points_l8",
            "target_draftkings_offense_points",
        ),
    ),
)
FEATURE_TABLE_NAMES = tuple(spec.name for spec in FEATURE_TABLE_SPECS)
FEATURE_TABLE_KEYS = {spec.name: spec.key_columns for spec in FEATURE_TABLE_SPECS}


def _json_scalar(value: object) -> bool | int | float | str | None:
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


def _profile_feature_tables(connection: duckdb.DuckDBPyConnection, features_dir: Path) -> dict[str, TableQualityRecord]:
    profiles: dict[str, TableQualityRecord] = {}
    for spec in FEATURE_TABLE_SPECS:
        table_sql = f"read_parquet('{sql_path(spec.parquet_path(features_dir))}')"
        columns = [row[0] for row in connection.sql(f"DESCRIBE SELECT * FROM {table_sql}").fetchall()]
        missing_columns = [col for col in spec.null_rate_columns if col not in columns]
        if missing_columns:
            raise FeaturesBuildFailed(
                [f"features/{spec.name} is missing profiled column(s): {', '.join(missing_columns)}"]
            )
        null_count_exprs = "".join(
            f', sum(CASE WHEN "{col}" IS NULL THEN 1 ELSE 0 END)' for col in spec.null_rate_columns
        )
        season_rows = connection.sql(
            f"SELECT season, count(*) AS row_count{null_count_exprs} FROM {table_sql} GROUP BY season"
        ).fetchall()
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
    connection: duckdb.DuckDBPyConnection, lake: LakeStore, staged_features_dir: Path, *, float_tolerance: float
) -> list[TableChange] | None:
    if not lake.features_dir.exists():
        return None
    table_changes: list[TableChange] = []
    for spec in FEATURE_TABLE_SPECS:
        try:
            table_change = compare_table(
                connection,
                spec.name,
                spec.key_columns,
                spec.list_files(lake.features_dir),
                spec.list_files(staged_features_dir),
                float_tolerance=float_tolerance,
            )
        except duckdb.Error as error:
            table_change = TableChange(spec.name, not_compared=str(error).partition("\n")[0])
        table_changes.append(table_change)
    return table_changes


def _publish_staged_features(
    lake: LakeStore,
    staged_features_dir: Path,
    features_state: FeaturesState,
    quality_report: QualityReport,
) -> None:
    backup_dir = lake.features_backup_dir
    shutil.rmtree(backup_dir, ignore_errors=True)
    try:
        if lake.features_dir.exists():
            replace_with_retry(lake.features_dir, backup_dir)
        try:
            replace_with_retry(staged_features_dir, lake.features_dir)
        except OSError:
            if backup_dir.exists():
                replace_with_retry(backup_dir, lake.features_dir)
            raise
    except OSError as error:
        reason = error.strerror or error
        raise FeaturesBuildFailed(
            [
                f"{lake.features_dir} could not be replaced ({reason}); close any program using a feature file and try again"
            ]
        ) from error
    try:
        lake.save_features_state(features_state)
    except OSError as error:
        replace_with_retry(lake.features_dir, staged_features_dir)
        if backup_dir.exists():
            replace_with_retry(backup_dir, lake.features_dir)
        reason = error.strerror or error
        raise FeaturesBuildFailed(
            [f"manifest/features_state.json could not be written ({reason}); close any program using it and try again"]
        ) from error
    try:
        lake.save_features_quality_report(quality_report)
    except OSError as error:
        logger.warning("manifest/features_quality_report.json could not be written (%s)", error.strerror or error)
    shutil.rmtree(backup_dir, ignore_errors=True)


def build_feature_tables(
    lake: LakeStore,
    *,
    dry_run: bool = False,
    draftkings_path: Path = DEFAULT_DRAFTKINGS_PATH,
) -> FeaturesBuildSummary:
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
            draftkings_sha256 = compute_file_sha256(draftkings_path)
            code_sha256 = hash_features_code()
            rebuilt_from_published_inputs = published_state is not None and (
                published_state.core_inputs,
                published_state.code_sha256,
                published_state.draftkings_sha256,
                published_state.duckdb_version,
            ) == (core_inputs, code_sha256, draftkings_sha256, duckdb.__version__)
            connection = _open_utc_duckdb()
            try:
                row_counts: dict[str, int] = {}
                for index, spec in enumerate(FEATURE_TABLE_SPECS, start=1):
                    logger.info("building features/%s (%d/%d)", spec.name, index, len(FEATURE_TABLE_SPECS))
                    table_started = time.monotonic()
                    try:
                        row_counts[spec.name] = spec.build(
                            connection, lake.core_dir, staged_features_dir, draftkings_path
                        )
                    except duckdb.Error as error:
                        reason = str(error).partition("\n")[0]
                        raise FeaturesBuildFailed([f"features/{spec.name} could not be built: {reason}"]) from error
                    logger.info(
                        "staged features/%s (%d rows, %.1fs)",
                        spec.name,
                        row_counts[spec.name],
                        time.monotonic() - table_started,
                    )

                feature_checks = build_feature_validation_checks(
                    staged_features_dir,
                    lake.core_dir,
                    table_keys=FEATURE_TABLE_KEYS,
                    draftkings_path=draftkings_path,
                    connection=connection,
                )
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
                    _compare_with_published(
                        connection,
                        lake,
                        staged_features_dir,
                        float_tolerance=0.0 if rebuilt_from_published_inputs else SAME_FLOAT_TOLERANCE,
                    )
                    if report.passed
                    else None
                )
                table_profiles = _profile_feature_tables(connection, staged_features_dir) if report.passed else None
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
                return FeaturesBuildSummary(run_id, row_counts, report, published=False, changes=table_changes)

            features_state = FeaturesState(
                run_id=run_id,
                built_at=format_utc_iso(utc_now()),
                core_run_id=core_run_id,
                core_inputs=core_inputs,
                draftkings_sha256=draftkings_sha256,
                tables={
                    spec.name: CoreTableRecord(
                        rows=row_counts[spec.name],
                        files={
                            lake.relative_posix_path(
                                lake.features_dir / staged_path.relative_to(staged_features_dir)
                            ): compute_file_sha256(staged_path)
                            for staged_path in spec.list_files(staged_features_dir)
                        },
                    )
                    for spec in FEATURE_TABLE_SPECS
                },
                code_sha256=code_sha256,
                duckdb_version=duckdb.__version__,
            )
            quality_report = _assemble_quality_report(run_id, report, table_profiles or {}, table_changes)
            _publish_staged_features(lake, staged_features_dir, features_state, quality_report)
            logger.info("%s published feature tables in %.1fs", run_id, time.monotonic() - build_started)
            return FeaturesBuildSummary(run_id, row_counts, report, published=True, changes=table_changes)
        finally:
            shutil.rmtree(lake.staging_dir, ignore_errors=True)


def find_features_damage(lake: LakeStore) -> str | None:
    """Return a short reason when `data/features/` does not match `features_state.json`, or None when intact."""
    if not lake.features_dir.exists() and lake.features_backup_dir.exists():
        return "an interrupted features swap needs recovery"
    try:
        features_state = lake.load_features_state()
    except ValueError:
        return "manifest/features_state.json is damaged"
    if features_state is None:
        if lake.features_dir.exists() and any(lake.features_dir.rglob("*.parquet")):
            return "features/ holds files not recorded in manifest/features_state.json"
        return None
    expected_root_files = {
        lake.relative_posix_path(spec.parquet_path(lake.features_dir)) for spec in FEATURE_TABLE_SPECS
    }
    if lake.features_dir.exists():
        for root_parquet in sorted(lake.features_dir.glob("*.parquet")):
            if lake.relative_posix_path(root_parquet) not in expected_root_files:
                return f"untracked feature file {root_parquet.name}"
    for spec in FEATURE_TABLE_SPECS:
        table_record = features_state.tables.get(spec.name)
        if table_record is None or not table_record.files:
            return f"features/{spec.name} is missing from features_state.json"
        for rel_path, expected_sha256 in sorted(table_record.files.items()):
            file_path = lake.root_dir / rel_path
            try:
                actual_sha256 = compute_file_sha256(file_path)
            except OSError:
                return f"{rel_path} is missing or unreadable"
            if actual_sha256 != expected_sha256:
                return f"{rel_path} does not match its recorded checksum"
    return None


def features_needs_rebuild(
    lake: LakeStore, *, draftkings_path: Path = DEFAULT_DRAFTKINGS_PATH, after_recovery: bool = False
) -> str | None:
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
    if not features_was_built_by_this_code(features_state, draftkings_path=draftkings_path):
        return "features was built by other nfl_lake code or DraftKings rules"
    return None


def verify_feature_tables(
    lake: LakeStore,
    *,
    deep: bool = False,
    draftkings_path: Path = DEFAULT_DRAFTKINGS_PATH,
) -> tuple[int, list[str]]:
    """Verify published `data/features/` tables against `features_state.json`, `data/core/`, and feature checks."""
    features_state = lake.load_features_state()
    if features_state is None:
        if lake.features_dir.exists() and any(lake.features_dir.rglob("*.parquet")):
            return 0, ["features/ holds files that manifest/features_state.json does not record; run build-features"]
        return 0, []
    errors: list[str] = []
    checked_files = 0
    expected_root_files = {
        lake.relative_posix_path(spec.parquet_path(lake.features_dir)) for spec in FEATURE_TABLE_SPECS
    }
    if lake.features_dir.exists():
        for root_parquet in sorted(lake.features_dir.glob("*.parquet")):
            rel_root = lake.relative_posix_path(root_parquet)
            if rel_root not in expected_root_files:
                errors.append(f"{rel_root}: untracked feature file on disk; run build-features to clean up")
    for spec in FEATURE_TABLE_SPECS:
        table_record = features_state.tables.get(spec.name)
        if table_record is None or not table_record.files:
            errors.append(
                f"features/{spec.name}: no files recorded in manifest/features_state.json; run build-features"
            )
            continue
        for rel_path, expected_sha256 in sorted(table_record.files.items()):
            checked_files += 1
            file_path = lake.root_dir / rel_path
            if not file_path.exists():
                errors.append(f"{rel_path}: feature file is missing; run build-features to rebuild it")
            elif deep:
                try:
                    actual_sha256 = compute_file_sha256(file_path)
                except OSError as error:
                    errors.append(
                        f"{rel_path}: feature file cannot be read ({type(error).__name__}); run build-features"
                    )
                else:
                    if actual_sha256 != expected_sha256:
                        errors.append(
                            f"{rel_path}: feature file no longer matches its recorded checksum; run build-features"
                        )
    if errors:
        return checked_files, errors

    connection = _open_utc_duckdb()
    try:
        for spec in FEATURE_TABLE_SPECS:
            recorded_rows = features_state.tables[spec.name].rows
            try:
                actual_rows = int(
                    connection.sql(
                        f"SELECT count(*) FROM read_parquet('{sql_path(spec.parquet_path(lake.features_dir))}')"
                    ).fetchall()[0][0]
                )
            except duckdb.Error as error:
                errors.append(f"features/{spec.name}: feature parquet cannot be read ({error}); run build-features")
                continue
            if actual_rows != recorded_rows:
                errors.append(
                    f"features/{spec.name}: has {actual_rows} rows, recorded {recorded_rows}; run build-features"
                )
        if errors:
            return checked_files, errors
        changed_core = list_changed_core_inputs(lake, features_state)
        if changed_core:
            built_from_earlier_core = f"features was built at {features_state.built_at} from an earlier core layer"
            return checked_files, [f"{built_from_earlier_core}, such as {changed_core[0]}; run build-features"]
        report = run_checks(
            connection,
            build_feature_validation_checks(
                lake.features_dir,
                lake.core_dir,
                table_keys=FEATURE_TABLE_KEYS,
                draftkings_path=draftkings_path,
                connection=connection,
            ),
        )
    finally:
        connection.close()
    return checked_files, [format_check_outcome(outcome) for outcome in report.errors]
