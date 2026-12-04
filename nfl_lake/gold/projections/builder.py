"""Build strictly point-in-time, walk-forward DraftKings Classic projection tables into `data/gold/projections/`.

Tables built solely from `data/gold/features/` (`team_game_features.parquet`, `player_game_features.parquet`), with
the checksum of `catalog/draftkings.yml` recorded in `manifest/projections_state.json` for invalidation:
- `team_game_projections.parquet`    key: game_id, team (2018+ played games and unplayed next-game rows; Classic DST
  projections, quantiles, and Vegas-reconciled team skill totals)
- `player_game_projections.parquet`  key: game_id, gsis_id (2018+ played games and unplayed next-game rows; two-stage
  participation probability, conditional expected DraftKings offense points, Vegas-reconciled mean, and mixture
  quantiles for QB, RB, WR, and TE candidates)

Every table is built into `_staging/<run_id>/gold_projections/` first and verified against publish-time checks
(including before-kickoff rebuilds on cut copies of `data/gold/features/` and an out-of-sample walk-forward gate
against a trailing baseline). Only if every `error` check passes is that folder published, by two renames
(`gold/projections/` to `_gold_projections_backup/`, then the staged folder to `gold/projections/`), and recorded in
`manifest/projections_state.json` and `manifest/projections_quality_report.json`.
"""

from __future__ import annotations

import hashlib
import logging
import math
import shutil
import time
import uuid
from collections.abc import Callable, Sequence
from datetime import timedelta
from pathlib import Path

import duckdb
import numpy as np
import polars as pl

from nfl_lake.platform.changes import SAME_FLOAT_TOLERANCE, floats_differ_sql, format_table_change
from nfl_lake.platform.draftkings import DEFAULT_DRAFTKINGS_PATH
from nfl_lake.platform.sql import open_utc_duckdb, quote_name, sql_path
from nfl_lake.platform.store import (
    LakeStore,
    ProjectionsState,
    compute_file_sha256,
    format_utc_iso,
    hash_projections_code,
    list_changed_features_inputs,
    recover_interrupted_projections_publish,
    recovery_restores_recorded_features,
    recovery_restores_recorded_projections,
    utc_now,
)
from nfl_lake.silver.nfl.checks import DataCheck, format_check_outcome, run_checks
from nfl_lake.silver.nfl.core import (
    BuildFailed,
    BuildSummary,
    TableSpec,
    assemble_quality_report,
    compare_with_published,
    find_layer_damage,
    profile_tables,
    publish_staged_tables,
    record_tables,
    verify_layer_files,
    verify_layer_rows,
)

logger = logging.getLogger("nfl_lake")

MODEL_ID = "classic_walk_forward_ridge_v1"
PROJECTION_MIN_SEASON = 2018
_SKILL_POSITIONS = ("QB", "RB", "WR", "TE")
_FEATURES_TABLES_READ = ("team_game_features", "player_game_features")
_RECONCILE_WEIGHT = 0.60
_RECONCILE_MIN_FACTOR = 0.80
_RECONCILE_MAX_FACTOR = 1.25
_DST_HALF_LIFE_SEASONS = 4.0
_STAGE1_L2_PER_ROW = 0.0025
_STAGE2_L2_PER_ROW = 0.025
_REGIME_STD_FLOOR = 0.25
_DST_L2_PER_ROW = 0.12
_MIN_TRAIN_ROWS = 20
_CONSERVATION_RATIO_MIN = 0.75
_CONSERVATION_RATIO_MAX = 1.25
_CONSERVATION_MEAN_MIN = 0.90
_CONSERVATION_MEAN_MAX = 1.10
_CONSERVATION_MAX_OUTSIDE_SHARE = 0.05
_MAX_MEAN_CALIBRATION_BIAS = 0.75
_SQRT_HALF_PI = math.sqrt(math.pi / 2.0)

_STAGE2_COMMON_COLUMNS = (
    "draftkings_offense_points_ewma",
    "draftkings_offense_points_l8",
    "draftkings_offense_points_l3",
    "draftkings_offense_points_season",
    "draftkings_offense_points_standard_deviation_l8",
    "draftkings_offense_points_max_l8",
    "expected_total_fantasy_points_l8",
    "expected_total_fantasy_points_l3",
    "expected_total_touchdown_l8",
    "expected_receptions_l8",
    "fantasy_points_over_expected_l8",
    "offense_snap_share_ewma",
    "offense_snap_share_l8",
    "offense_snap_share_l3",
    "offense_snaps_ewma",
    "team_vacated_target_share_l4",
    "team_vacated_air_yards_share_l4",
    "team_vacated_carry_share_l4",
    "same_position_vacated_snap_share_l4",
    "team_redzone_opportunity_share_l8",
    "redzone_targets_l8",
    "inside_10_targets_l8",
    "redzone_carries_l8",
    "goalline_carries_l8",
    "team_implied_total",
    "opponent_implied_total",
    "total_line",
    "favored_by",
    "team_vig_free_win_probability",
    "team_rest_days",
    "rest_days_advantage",
    "projected_qb_pass_epa_per_dropback_l8",
    "team_off_plays_per_game_l8",
    "team_off_neutral_pass_rate_l8",
    "team_off_pass_epa_per_dropback_l8",
    "opponent_def_epa_per_play_allowed_l8",
    "opponent_def_pass_epa_allowed_per_dropback_l8",
    "opponent_def_rush_epa_allowed_per_carry_l8",
    "opponent_def_sack_rate_forced_l8",
    "opponent_def_same_position_draftkings_points_allowed_per_game_l8",
    "opponent_def_rb_rushing_yards_allowed_per_game_l8",
    "age_years",
    "seasons_since_rookie",
)

_STAGE2_EXTRA_BY_POSITION = {
    "QB": (
        "pass_attempts_ewma",
        "pass_attempts_l8",
        "passing_yards_ewma",
        "passing_yards_l8",
        "passing_tds_ewma",
        "passing_tds_l8",
        "passing_interceptions_l8",
        "passing_epa_per_dropback_l8",
        "completion_rate_over_expected_l8",
        "yards_per_attempt_l8",
        "carries_ewma",
        "rushing_yards_ewma",
        "rushing_tds_ewma",
        "redzone_pass_attempts_l8",
        "inside_10_pass_attempts_l8",
        "hit_300_passing_yards_rate_l16",
        "ngs_passing_aggressiveness_l8",
        "pfr_passing_pressure_rate_l8",
    ),
    "RB": (
        "carries_ewma",
        "carries_l8",
        "team_carry_share_ewma",
        "team_carry_share_l8",
        "rushing_yards_ewma",
        "rushing_tds_ewma",
        "yards_per_carry_l8",
        "rushing_epa_per_carry_l8",
        "targets_ewma",
        "receiving_target_share_ewma",
        "receptions_ewma",
        "receiving_yards_ewma",
        "hit_100_rushing_yards_rate_l16",
        "opponent_def_same_position_targets_allowed_per_game_l8",
        "ngs_rushing_yards_over_expected_per_carry_l8",
        "pfr_rushing_yards_after_contact_per_carry_l8",
    ),
    "WR": (
        "targets_ewma",
        "targets_l8",
        "receiving_target_share_ewma",
        "receiving_target_share_l8",
        "receptions_ewma",
        "receiving_yards_ewma",
        "receiving_tds_ewma",
        "catch_rate_l8",
        "yards_per_target_l8",
        "air_yards_share_ewma",
        "weighted_opportunity_rating_ewma",
        "weighted_opportunity_rating_l8",
        "receiving_epa_per_target_l8",
        "hit_100_receiving_yards_rate_l16",
        "opponent_def_same_position_targets_allowed_per_game_l8",
        "ngs_receiving_separation_yards_l8",
        "ngs_yards_after_catch_over_expected_l8",
        "pfr_receiving_drop_rate_l8",
    ),
    "TE": (
        "targets_ewma",
        "targets_l8",
        "receiving_target_share_ewma",
        "receiving_target_share_l8",
        "receptions_ewma",
        "receiving_yards_ewma",
        "receiving_tds_ewma",
        "catch_rate_l8",
        "yards_per_target_l8",
        "air_yards_share_ewma",
        "weighted_opportunity_rating_ewma",
        "weighted_opportunity_rating_l8",
        "receiving_epa_per_target_l8",
        "hit_100_receiving_yards_rate_l16",
        "opponent_def_same_position_targets_allowed_per_game_l8",
        "ngs_receiving_separation_yards_l8",
        "ngs_yards_after_catch_over_expected_l8",
        "pfr_receiving_drop_rate_l8",
    ),
}

_DST_RAW_COLUMNS = (
    "opponent_implied_total",
    "team_implied_total",
    "favored_by",
    "total_line",
    "team_vig_free_win_probability",
    "team_rest_days",
    "opponent_rest_days",
    "rest_days_advantage",
    "def_draftkings_dst_points_per_game_l3",
    "def_draftkings_dst_points_per_game_l8",
    "def_draftkings_dst_points_per_game_season",
    "def_points_allowed_excluding_offense_per_game_l8",
    "def_sacks_per_game_l8",
    "def_sack_rate_forced_l8",
    "def_interceptions_per_game_l8",
    "def_fumble_recoveries_per_game_l8",
    "def_takeaways_per_game_l8",
    "def_td_and_safety_events_per_game_l16",
    "def_epa_per_play_allowed_l8",
    "def_pass_epa_allowed_per_dropback_l8",
    "def_rush_epa_allowed_per_carry_l8",
    "def_redzone_td_rate_allowed_l8",
    "opponent_off_dropbacks_per_game_l8",
    "opponent_off_sack_rate_suffered_l8",
    "opponent_off_interception_rate_thrown_l8",
    "opponent_off_turnovers_per_game_l8",
    "opponent_projected_qb_sack_rate_l8",
    "opponent_projected_qb_interception_rate_l8",
)

_PLAYER_FEATURE_COLUMNS = tuple(
    dict.fromkeys(
        (
            "game_id",
            "gsis_id",
            "full_name",
            "season",
            "week",
            "game_type",
            "kickoff_utc",
            "team",
            "opponent",
            "is_played",
            "classic_position",
            "on_active_roster",
            "report_status",
            "practice_status",
            "is_resting_veteran",
            "injury_report_has_game_statuses",
            "depth_source_kind",
            "position_order_rank",
            "is_listed_starter",
            "is_projected_starting_qb",
            "higher_ranked_teammate_out_or_doubtful",
            "consecutive_team_games_missed",
            "prior_offense_games_l3",
            "prior_offense_games_l8",
            "prior_candidate_played_offense_rate_l8",
            "offense_snap_share_l1",
            "draft_round",
            "is_designated_home",
            "is_neutral_site",
            "is_division_game",
            "roof_type",
            "is_projected_qb_change",
            "prior_games_with_expected_fantasy_points_l8",
            "realized_played_offense_snap",
            "realized_draftkings_offense_points",
            *_STAGE2_COMMON_COLUMNS,
            *(col for cols in _STAGE2_EXTRA_BY_POSITION.values() for col in cols),
        )
    )
)

_TEAM_FEATURE_COLUMNS = tuple(
    dict.fromkeys(
        (
            "game_id",
            "team",
            "opponent",
            "season",
            "week",
            "game_type",
            "kickoff_utc",
            "is_played",
            "is_designated_home",
            "is_neutral_site",
            "is_division_game",
            "roof_type",
            "opponent_is_projected_qb_change",
            "realized_draftkings_dst_points",
            *_DST_RAW_COLUMNS,
        )
    )
)

ProjectionModelRunner = Callable[[Path, Path, str, str], dict[str, int]]


class ProjectionsBuildFailed(BuildFailed):
    layer = "gold/projections"


def _col_float(df: pl.DataFrame, name: str, fill: float | None = None) -> np.ndarray:
    arr = df[name].to_numpy().astype(np.float64, copy=False)
    if fill is not None:
        return np.where(np.isnan(arr), fill, arr)
    return arr


def _col_bool(df: pl.DataFrame, name: str) -> np.ndarray:
    return df[name].fill_null(False).to_numpy().astype(np.float64)


def _normalize_zero(values: np.ndarray) -> np.ndarray:
    return np.where(values == 0.0, 0.0, values)


def _sigmoid(z: np.ndarray) -> np.ndarray:
    return 1.0 / (1.0 + np.exp(-np.clip(z, -35.0, 35.0)))


def _cum_nan_stats(X: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    valid = ~np.isnan(X)
    return np.cumsum(valid, axis=0), np.cumsum(np.where(valid, X, 0.0), axis=0)


def _mean_from_cum(cum_valid: np.ndarray, cum_sum: np.ndarray, end: int) -> np.ndarray:
    if end <= 0:
        return np.zeros(cum_sum.shape[1], dtype=np.float64)
    counts = cum_valid[end - 1]
    sums = cum_sum[end - 1]
    return np.where(counts > 0, sums / np.maximum(counts, 1), 0.0)


def _fit_logistic_ridge(
    X: np.ndarray,
    y: np.ndarray,
    l2: float,
    *,
    w_init: np.ndarray | None = None,
    max_iter: int = 25,
    std_floor: np.ndarray | None = None,
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    n, p = X.shape
    mean = X.mean(axis=0)
    std = X.std(axis=0)
    std = np.where(std > 1e-8, np.maximum(std, std_floor) if std_floor is not None else std, 1.0)
    Xd = np.empty((n, p + 1), dtype=np.float64)
    Xd[:, 0] = 1.0
    np.subtract(X, mean, out=Xd[:, 1:])
    np.divide(Xd[:, 1:], std, out=Xd[:, 1:])

    reg = np.full(p + 1, l2, dtype=np.float64)
    reg[0] = 1e-6

    def _loss(wv: np.ndarray) -> float:
        z = Xd @ wv
        return float(np.sum(np.logaddexp(0.0, z) - y * z) + 0.5 * np.dot(reg * wv, wv))

    w_fresh = np.zeros(p + 1, dtype=np.float64)
    p0 = float(np.clip(y.mean(), 1e-4, 1.0 - 1e-4))
    w_fresh[0] = math.log(p0 / (1.0 - p0))
    w = (
        w_init.copy()
        if (w_init is not None and w_init.shape == (p + 1,) and _loss(w_init) < _loss(w_fresh))
        else w_fresh
    )
    cur_loss = _loss(w)
    diag_idx = np.diag_indices(p + 1)
    for _ in range(max_iter):
        prob = _sigmoid(Xd @ w)
        wt = np.maximum(prob * (1.0 - prob), 1e-6)
        grad = Xd.T @ (prob - y) + reg * w
        hess = (Xd.T * wt) @ Xd
        hess[diag_idx] += reg
        step = np.linalg.solve(hess, grad)
        slope = float(np.dot(grad, step))
        if slope <= 1e-12:
            break
        alpha = 1.0
        while alpha > 1e-6:
            w_new = w - alpha * step
            new_loss = _loss(w_new)
            if new_loss <= cur_loss - 1e-4 * alpha * slope:
                w = w_new
                cur_loss = new_loss
                break
            alpha *= 0.5
        if float(np.max(np.abs(alpha * step))) < 1e-7:
            break
    return w, mean, std


def _fit_ridge(
    X: np.ndarray,
    y: np.ndarray,
    l2: float,
    *,
    weights: np.ndarray | None = None,
    std_floor: np.ndarray | None = None,
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    n, p = X.shape
    Xd = np.empty((n, p + 1), dtype=np.float64)
    Xd[:, 0] = 1.0
    if weights is None:
        mean = X.mean(axis=0)
        std = X.std(axis=0)
        std = np.where(std > 1e-8, np.maximum(std, std_floor) if std_floor is not None else std, 1.0)
        np.subtract(X, mean, out=Xd[:, 1:])
        np.divide(Xd[:, 1:], std, out=Xd[:, 1:])
        xtx = Xd.T @ Xd
        xty = Xd.T @ y
    else:
        sw = float(weights.sum())
        mean = (weights @ X) / sw
        diff = X - mean
        std = np.sqrt((weights @ (diff * diff)) / sw)
        std = np.where(std > 1e-8, np.maximum(std, std_floor) if std_floor is not None else std, 1.0)
        np.divide(diff, std, out=Xd[:, 1:])
        xtx = (Xd.T * weights) @ Xd
        xty = Xd.T @ (weights * y)
    reg = np.full(p + 1, l2, dtype=np.float64)
    reg[0] = 1e-6
    xtx[np.diag_indices(p + 1)] += reg
    w = np.linalg.solve(xtx, xty)
    return w, mean, std


def _predict_linear(X: np.ndarray, w: np.ndarray, mean: np.ndarray, std: np.ndarray) -> np.ndarray:
    return w[0] + ((X - mean) / std) @ w[1:]


def _fit_scale_and_residuals(y: np.ndarray, yhat: np.ndarray, *, min_sigma: float) -> tuple[float, float, np.ndarray]:
    abs_res = np.abs(y - yhat)
    mu_pos = np.maximum(yhat, 0.0)
    x00 = float(len(mu_pos)) + 1.0
    x01 = float(mu_pos.sum())
    x11 = float((mu_pos * mu_pos).sum()) + 10.0
    b0 = float(abs_res.sum())
    b1 = float((mu_pos * abs_res).sum())
    det = x00 * x11 - x01 * x01
    if det <= 1e-12:
        c0 = max(float(abs_res.mean()) * _SQRT_HALF_PI, min_sigma) if len(abs_res) else min_sigma
        c1 = 0.0
    else:
        c0 = max((x11 * b0 - x01 * b1) / det, 0.5) * _SQRT_HALF_PI
        c1 = max((x00 * b1 - x01 * b0) / det, 0.0) * _SQRT_HALF_PI
    sigma = np.maximum(c0 + c1 * mu_pos, min_sigma)
    z = np.sort((y - yhat) / sigma)
    return c0, c1, z


def _fit_vegas_team_skill_line(implied_total: np.ndarray, realized_skill: np.ndarray) -> tuple[float, float] | None:
    valid = ~np.isnan(implied_total)
    n_valid = int(valid.sum())
    if n_valid < _MIN_TRAIN_ROWS:
        return None
    x = implied_total[valid]
    y = realized_skill[valid]
    x00 = float(n_valid) + 1e-3
    x01 = float(x.sum())
    x11 = float((x * x).sum()) + 1.0
    b0 = float(y.sum())
    b1 = float((x * y).sum())
    det = x00 * x11 - x01 * x01
    if det <= 1e-12:
        return None
    alpha = (x11 * b0 - x01 * b1) / det
    beta = (x00 * b1 - x01 * b0) / det
    return float(alpha), float(beta)


def run_walk_forward_projection_model(
    features_dir: Path,
    staged_projections_dir: Path,
    projection_run_id: str,
    model_id: str = MODEL_ID,
) -> dict[str, int]:
    """Run strictly point-in-time walk-forward projections from `features_dir` into `staged_projections_dir`."""
    staged_projections_dir.mkdir(parents=True, exist_ok=True)
    pf_df = pl.read_parquet(features_dir / "player_game_features.parquet", columns=list(_PLAYER_FEATURE_COLUMNS)).sort(
        ["kickoff_utc", "game_id", "gsis_id"]
    )
    tf_df = pl.read_parquet(features_dir / "team_game_features.parquet", columns=list(_TEAM_FEATURE_COLUMNS)).sort(
        ["kickoff_utc", "game_id", "team"]
    )

    n_p = len(pf_df)
    n_t = len(tf_df)

    p_season = pf_df["season"].to_numpy()
    p_week = pf_df["week"].to_numpy()
    p_ko_sec = pf_df["kickoff_utc"].dt.epoch("s").to_numpy()
    p_played = pf_df["is_played"].fill_null(False).to_numpy()
    p_pos = pf_df["classic_position"].to_numpy()
    p_active = pf_df["on_active_roster"].fill_null(False).to_numpy()
    p_rep = pf_df["report_status"].fill_null("").to_numpy()
    p_prac = pf_df["practice_status"].fill_null("").to_numpy()
    p_roof = pf_df["roof_type"].fill_null("").to_numpy()
    p_eligible = p_active & (p_rep != "Out")
    p_snapped = pf_df["realized_played_offense_snap"].fill_null(False).to_numpy().astype(np.float64)
    p_y = _col_float(pf_df, "realized_draftkings_offense_points", 0.0)
    p_game = pf_df["game_id"].to_numpy()
    p_team = pf_df["team"].to_numpy()
    p_imp = _col_float(pf_df, "team_implied_total")

    is_doubtful = (p_rep == "Doubtful").astype(np.float64)
    is_quest = (p_rep == "Questionable").astype(np.float64)
    is_dnp = (p_prac == "Did Not Participate In Practice").astype(np.float64)
    is_lp = (p_prac == "Limited Participation in Practice").astype(np.float64)
    is_resting = _col_bool(pf_df, "is_resting_veteran")
    has_rep_status = _col_bool(pf_df, "injury_report_has_game_statuses")
    has_chart = pf_df["depth_source_kind"].is_not_null().to_numpy().astype(np.float64)
    is_snapshot = (pf_df["depth_source_kind"].fill_null("").to_numpy() == "snapshot").astype(np.float64)
    rank = _col_float(pf_df, "position_order_rank", 10.0)
    inv_rank = 1.0 / np.maximum(rank, 1.0)
    is_r1 = (rank == 1.0).astype(np.float64)
    is_r2 = (rank == 2.0).astype(np.float64)
    is_r3 = (rank == 3.0).astype(np.float64)
    is_starter = _col_bool(pf_df, "is_listed_starter")
    is_proj_qb = _col_bool(pf_df, "is_projected_starting_qb")
    higher_out = _col_bool(pf_df, "higher_ranked_teammate_out_or_doubtful")
    missed = np.minimum(_col_float(pf_df, "consecutive_team_games_missed", 0.0), 8.0)
    prior_g8 = _col_float(pf_df, "prior_offense_games_l8", 0.0)
    prior_g3 = _col_float(pf_df, "prior_offense_games_l3", 0.0)
    no_prior = (prior_g8 == 0.0).astype(np.float64)
    play_rate = _col_float(pf_df, "prior_candidate_played_offense_rate_l8", 0.5)
    snap_ewma = _col_float(pf_df, "offense_snap_share_ewma", 0.0)
    snap_l1 = _col_float(pf_df, "offense_snap_share_l1", 0.0)
    snap_l8 = _col_float(pf_df, "offense_snap_share_l8", 0.0)
    dk_ewma = _col_float(pf_df, "draftkings_offense_points_ewma", 0.0)
    dk_l8 = _col_float(pf_df, "draftkings_offense_points_l8", 0.0)
    vac_snap = _col_float(pf_df, "same_position_vacated_snap_share_l4", 0.0)
    vac_tgt = _col_float(pf_df, "team_vacated_target_share_l4", 0.0)
    vac_car = _col_float(pf_df, "team_vacated_carry_share_l4", 0.0)
    draft_inv = 1.0 / np.maximum(_col_float(pf_df, "draft_round", 8.0), 1.0)
    is_rookie = (_col_float(pf_df, "seasons_since_rookie", 3.0) == 0.0).astype(np.float64)

    snapshot_features = np.column_stack([is_snapshot, is_snapshot * is_proj_qb, is_snapshot * is_starter])
    n_regime_cols = snapshot_features.shape[1]

    X_stage1 = np.column_stack(
        [
            is_doubtful,
            is_quest,
            is_dnp,
            is_lp,
            is_resting,
            has_rep_status,
            has_chart,
            inv_rank,
            is_r1,
            is_r2,
            is_r3,
            is_starter,
            is_proj_qb,
            higher_out,
            missed,
            (missed == 0.0).astype(np.float64),
            prior_g8 / 8.0,
            prior_g3 / 3.0,
            no_prior,
            play_rate,
            snap_ewma,
            snap_l1,
            snap_l8,
            dk_ewma,
            vac_snap,
            vac_tgt,
            vac_car,
            draft_inv,
            is_rookie,
            is_starter * is_quest,
            is_starter * is_doubtful,
            is_starter * is_dnp,
            is_proj_qb * is_doubtful,
            is_proj_qb * is_quest,
            no_prior * is_starter,
            snap_ewma * (missed == 0.0),
            snapshot_features,
        ]
    )
    stage1_std_floor = np.concatenate(
        [np.zeros(X_stage1.shape[1] - n_regime_cols), np.full(n_regime_cols, _REGIME_STD_FLOOR)]
    )

    imp_filled = np.where(np.isnan(p_imp), 22.5, p_imp)
    carry_sh = _col_float(pf_df, "team_carry_share_ewma", 0.0)
    tgt_sh = _col_float(pf_df, "receiving_target_share_ewma", 0.0)
    wopr_e = _col_float(pf_df, "weighted_opportunity_rating_ewma", 0.0)
    base_indicators = np.column_stack(
        [
            is_doubtful,
            is_quest,
            is_dnp,
            is_lp,
            is_resting,
            has_chart,
            inv_rank,
            is_r1,
            is_r2,
            is_r3,
            is_starter,
            is_proj_qb,
            higher_out,
            missed,
            prior_g8 / 8.0,
            no_prior,
            play_rate,
            draft_inv,
            is_rookie,
            _col_bool(pf_df, "is_designated_home"),
            _col_bool(pf_df, "is_neutral_site"),
            _col_bool(pf_df, "is_division_game"),
            (p_roof == "dome").astype(np.float64),
            (p_roof == "outdoors").astype(np.float64),
            _col_bool(pf_df, "is_projected_qb_change"),
            (_col_float(pf_df, "prior_games_with_expected_fantasy_points_l8", 0.0) > 0.0).astype(np.float64),
            is_proj_qb * imp_filled,
            is_proj_qb * no_prior,
            is_starter * imp_filled,
            is_starter * no_prior,
            snap_ewma * imp_filled,
            carry_sh * imp_filled,
            tgt_sh * imp_filled,
            wopr_e * imp_filled,
            is_starter * vac_snap,
            is_starter * vac_tgt,
            is_starter * vac_car,
            higher_out * is_r2,
        ]
    )

    pos_s1: dict[str, tuple[np.ndarray, np.ndarray, np.ndarray]] = {}
    pos_s2: dict[str, tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray]] = {}
    pos_all_X2: dict[str, np.ndarray] = {}
    pos_s2_std_floor: dict[str, np.ndarray] = {}
    for pos in _SKILL_POSITIONS:
        cols = _STAGE2_COMMON_COLUMNS + _STAGE2_EXTRA_BY_POSITION[pos]
        X2_full = np.column_stack([base_indicators, *(_col_float(pf_df, c) for c in cols), snapshot_features])
        s1_idx = np.where(p_played & p_eligible & (p_pos == pos))[0]
        s2_idx = np.where(p_played & (p_snapped > 0.5) & (p_pos == pos))[0]
        X2_tr_all = X2_full[s2_idx]
        cum_v, cum_s = _cum_nan_stats(X2_tr_all)
        pos_s1[pos] = (p_ko_sec[s1_idx], X_stage1[s1_idx], p_snapped[s1_idx])
        pos_s2[pos] = (p_ko_sec[s2_idx], X2_tr_all, p_y[s2_idx], cum_v, cum_s)
        pos_all_X2[pos] = X2_full
        pos_s2_std_floor[pos] = np.concatenate(
            [np.zeros(X2_full.shape[1] - n_regime_cols), np.full(n_regime_cols, _REGIME_STD_FLOOR)]
        )

    t_season = tf_df["season"].to_numpy()
    t_week = tf_df["week"].to_numpy()
    t_ko_sec = tf_df["kickoff_utc"].dt.epoch("s").to_numpy()
    t_played = tf_df["is_played"].fill_null(False).to_numpy()
    t_y = _col_float(tf_df, "realized_draftkings_dst_points", 0.0)
    t_imp = _col_float(tf_df, "team_implied_total")
    t_game = tf_df["game_id"].to_numpy()
    t_team = tf_df["team"].to_numpy()
    t_roof = tf_df["roof_type"].fill_null("").to_numpy()
    dst_l8 = _col_float(tf_df, "def_draftkings_dst_points_per_game_l8")

    X_dst_all = np.column_stack(
        [
            _col_bool(tf_df, "is_designated_home"),
            _col_bool(tf_df, "is_neutral_site"),
            _col_bool(tf_df, "is_division_game"),
            (t_roof == "dome").astype(np.float64),
            (t_roof == "outdoors").astype(np.float64),
            _col_bool(tf_df, "opponent_is_projected_qb_change"),
            *(_col_float(tf_df, c) for c in _DST_RAW_COLUMNS),
        ]
    )
    t_pl_idx = np.where(t_played)[0]
    t_pl_ko = t_ko_sec[t_pl_idx]
    t_pl_X = X_dst_all[t_pl_idx]
    t_pl_cum_v, t_pl_cum_s = _cum_nan_stats(t_pl_X)
    t_pl_y = t_y[t_pl_idx]
    t_pl_imp = t_imp[t_pl_idx]
    t_pl_season = t_season[t_pl_idx].astype(np.float64)

    team_key_to_idx = {(g, t): i for i, (g, t) in enumerate(zip(t_game, t_team, strict=True))}
    p_team_idx = np.array([team_key_to_idx[(g, t)] for g, t in zip(p_game, p_team, strict=True)], dtype=np.int64)
    team_realized_skill = np.zeros(n_t, dtype=np.float64)
    np.add.at(team_realized_skill, p_team_idx, np.where(p_played, p_y, 0.0))
    t_pl_skill = team_realized_skill[t_pl_idx]

    target_t_mask = (t_season >= PROJECTION_MIN_SEASON) | (~t_played)
    target_p_mask = (p_season >= PROJECTION_MIN_SEASON) | (~p_played)

    t_week_rows: dict[tuple[int, int], list[int]] = {}
    for i in np.where(target_t_mask)[0]:
        t_week_rows.setdefault((int(t_season[i]), int(t_week[i])), []).append(int(i))
    p_week_pos_rows: dict[tuple[int, int, str], list[int]] = {}
    p_week_team_rows: dict[tuple[int, int, int], list[int]] = {}
    for i in np.where(target_p_mask)[0]:
        sw = (int(p_season[i]), int(p_week[i]))
        p_week_pos_rows.setdefault((sw[0], sw[1], str(p_pos[i])), []).append(int(i))
        p_week_team_rows.setdefault((sw[0], sw[1], int(p_team_idx[i])), []).append(int(i))

    sw_pairs = sorted(t_week_rows)

    pred_p_play = np.zeros(n_p, dtype=np.float64)
    pred_cond = np.zeros(n_p, dtype=np.float64)
    pred_rec_factor = np.ones(n_p, dtype=np.float64)
    pred_pts = np.zeros(n_p, dtype=np.float64)
    pred_p50 = np.zeros(n_p, dtype=np.float64)
    pred_p75 = np.zeros(n_p, dtype=np.float64)
    pred_p90 = np.zeros(n_p, dtype=np.float64)
    pred_sd = np.zeros(n_p, dtype=np.float64)
    p_as_of_dt = [None] * n_p

    team_implied_skill = np.full(n_t, np.nan, dtype=np.float64)
    team_proj_skill = np.zeros(n_t, dtype=np.float64)
    team_rec_factor = np.ones(n_t, dtype=np.float64)
    pred_dst = np.zeros(n_t, dtype=np.float64)
    pred_dst_p50 = np.zeros(n_t, dtype=np.float64)
    pred_dst_p75 = np.zeros(n_t, dtype=np.float64)
    pred_dst_p90 = np.zeros(n_t, dtype=np.float64)
    pred_dst_sd = np.zeros(n_t, dtype=np.float64)
    t_as_of_dt = [None] * n_t

    t_ko_list = tf_df["kickoff_utc"].to_list()
    last_w1: dict[str, np.ndarray] = {}

    for season, week in sw_pairs:
        t_idx = np.array(t_week_rows[(season, week)], dtype=np.int64)
        min_ko_sec = int(t_ko_sec[t_idx].min())
        min_ko_dt = min(t_ko_list[int(i)] for i in t_idx)
        week_as_of = min_ko_dt - timedelta(seconds=1)
        for i in t_idx:
            t_as_of_dt[int(i)] = week_as_of

        t_end = int(np.searchsorted(t_pl_ko, min_ko_sec, side="left"))
        vegas_line = _fit_vegas_team_skill_line(t_pl_imp[:t_end], t_pl_skill[:t_end])

        pos_scale: dict[str, tuple[float, float, np.ndarray]] = {}
        week_pos_idx: dict[str, np.ndarray] = {}

        for pos in _SKILL_POSITIONS:
            te_list = p_week_pos_rows.get((season, week, pos))
            if not te_list:
                continue
            te_idx = np.array(te_list, dtype=np.int64)
            week_pos_idx[pos] = te_idx
            for i in te_idx:
                p_as_of_dt[int(i)] = week_as_of
            te_elig = p_eligible[te_idx]

            ko1, X1_all, y1_all = pos_s1[pos]
            e1 = int(np.searchsorted(ko1, min_ko_sec, side="left"))
            if e1 >= _MIN_TRAIN_ROWS and 0.0 < float(y1_all[:e1].mean()) < 1.0:
                stage1_l2 = max(1.0, _STAGE1_L2_PER_ROW * e1)
                w1, m1, s1 = _fit_logistic_ridge(
                    X1_all[:e1],
                    y1_all[:e1],
                    stage1_l2,
                    w_init=last_w1.get(pos),
                    std_floor=stage1_std_floor,
                )
                last_w1[pos] = w1
                p_hat = np.where(te_elig, _sigmoid(_predict_linear(X_stage1[te_idx], w1, m1, s1)), 0.0)
            else:
                fallback_rate = float(y1_all[:e1].mean()) if e1 > 0 else 0.70
                p_hat = np.where(te_elig, np.clip(fallback_rate, 0.0, 1.0), 0.0)
            pred_p_play[te_idx] = np.clip(p_hat, 0.0, 1.0)

            ko2, X2_tr_all, y2_all, cum_v, cum_s = pos_s2[pos]
            e2 = int(np.searchsorted(ko2, min_ko_sec, side="left"))
            if e2 >= _MIN_TRAIN_ROWS:
                col_means = _mean_from_cum(cum_v, cum_s, e2)
                X2_tr_raw = X2_tr_all[:e2]
                X2_tr = np.where(np.isnan(X2_tr_raw), col_means, X2_tr_raw)
                X2_te_raw = pos_all_X2[pos][te_idx]
                X2_te = np.where(np.isnan(X2_te_raw), col_means, X2_te_raw)
                stage2_l2 = max(2.0, _STAGE2_L2_PER_ROW * e2)
                w2, m2, s2 = _fit_ridge(X2_tr, y2_all[:e2], stage2_l2, std_floor=pos_s2_std_floor[pos])
                mu_tr = np.maximum(0.0, _predict_linear(X2_tr, w2, m2, s2))
                mu_te = np.where(te_elig, np.maximum(0.0, _predict_linear(X2_te, w2, m2, s2)), 0.0)
                pos_scale[pos] = _fit_scale_and_residuals(y2_all[:e2], mu_tr, min_sigma=0.75)
            else:
                prior_mean = max(0.0, float(y2_all[:e2].mean())) if e2 > 0 else 6.0
                mu_te = np.where(
                    te_elig, np.where(prior_g8[te_idx] > 0, np.maximum(0.0, dk_l8[te_idx]), prior_mean), 0.0
                )
                z_fallback = np.array([-1.0, -0.5, 0.0, 0.674, 1.282], dtype=np.float64)
                pos_scale[pos] = (2.5, 0.35, z_fallback)
            pred_cond[te_idx] = mu_te

        for ti in t_idx:
            ti_int = int(ti)
            p_list = p_week_team_rows.get((season, week, ti_int))
            imp_val = float(t_imp[ti_int])
            target_skill = math.nan
            if vegas_line is not None and not math.isnan(imp_val):
                target_skill = max(0.0, vegas_line[0] + vegas_line[1] * imp_val)
                team_implied_skill[ti_int] = target_skill
            if not p_list:
                continue
            p_rows = np.array(p_list, dtype=np.int64)
            raw_pts = pred_p_play[p_rows] * pred_cond[p_rows]
            raw_sum = float(raw_pts.sum())
            if not math.isnan(target_skill) and raw_sum > 1e-6:
                reconciled_sum = (1.0 - _RECONCILE_WEIGHT) * raw_sum + _RECONCILE_WEIGHT * target_skill
                factor = max(_RECONCILE_MIN_FACTOR, min(_RECONCILE_MAX_FACTOR, reconciled_sum / raw_sum))
            else:
                factor = 1.0
            team_rec_factor[ti_int] = factor
            pred_rec_factor[p_rows] = factor
            final_pts = raw_pts * factor
            pred_pts[p_rows] = final_pts
            team_proj_skill[ti_int] = float(final_pts.sum())

        for pos, te_idx in week_pos_idx.items():
            c0, c1, z_sorted = pos_scale[pos]
            ph = pred_p_play[te_idx]
            mr = pred_cond[te_idx] * pred_rec_factor[te_idx]
            sg = np.maximum(c0 + c1 * mr, 0.75)
            pred_sd[te_idx] = np.where(ph > 0.0, np.sqrt(ph * sg * sg + ph * (1.0 - ph) * mr * mr), 0.0)
            for tau, out_arr in ((0.50, pred_p50), (0.75, pred_p75), (0.90, pred_p90)):
                q_vals = np.zeros_like(ph)
                active_q = ph > (1.0 - tau) + 1e-9
                if np.any(active_q):
                    tc = np.clip(1.0 - (1.0 - tau) / ph[active_q], 1e-4, 1.0 - 1e-4)
                    q_vals[active_q] = np.maximum(0.0, mr[active_q] + sg[active_q] * np.quantile(z_sorted, tc))
                out_arr[te_idx] = q_vals
            pred_p75[te_idx] = np.maximum(pred_p75[te_idx], pred_p50[te_idx])
            pred_p90[te_idx] = np.maximum(pred_p90[te_idx], pred_p75[te_idx])

        if t_end >= _MIN_TRAIN_ROWS:
            d_means = _mean_from_cum(t_pl_cum_v, t_pl_cum_s, t_end)
            Xd_tr_raw = t_pl_X[:t_end]
            Xd_tr = np.where(np.isnan(Xd_tr_raw), d_means, Xd_tr_raw)
            Xd_te_raw = X_dst_all[t_idx]
            Xd_te = np.where(np.isnan(Xd_te_raw), d_means, Xd_te_raw)
            t_w = np.power(0.5, (season - t_pl_season[:t_end]) / _DST_HALF_LIFE_SEASONS)
            dst_l2 = max(5.0, _DST_L2_PER_ROW * float(t_w.sum()))
            wd, md, sd = _fit_ridge(Xd_tr, t_pl_y[:t_end], dst_l2, weights=t_w)
            dst_tr_hat = _predict_linear(Xd_tr, wd, md, sd)
            dst_te_hat = _predict_linear(Xd_te, wd, md, sd)
            dc0, dc1, dz = _fit_scale_and_residuals(t_pl_y[:t_end], dst_tr_hat, min_sigma=1.0)
        else:
            dst_prior = float(t_pl_y[:t_end].mean()) if t_end > 0 else 6.5
            dst_te_hat = np.where(np.isnan(dst_l8[t_idx]), dst_prior, dst_l8[t_idx])
            dc0, dc1, dz = 4.5, 0.0, np.array([-1.0, -0.5, 0.0, 0.674, 1.282], dtype=np.float64)

        dsigma = np.maximum(dc0 + dc1 * np.maximum(dst_te_hat, 0.0), 1.0)
        pred_dst[t_idx] = dst_te_hat
        pred_dst_sd[t_idx] = dsigma
        pred_dst_p50[t_idx] = dst_te_hat + dsigma * float(np.quantile(dz, 0.50))
        pred_dst_p75[t_idx] = np.maximum(pred_dst_p50[t_idx], dst_te_hat + dsigma * float(np.quantile(dz, 0.75)))
        pred_dst_p90[t_idx] = np.maximum(pred_dst_p75[t_idx], dst_te_hat + dsigma * float(np.quantile(dz, 0.90)))

    t_out_idx = np.where(target_t_mask)[0]
    p_out_idx = np.where(target_p_mask)[0]

    team_sub = tf_df[t_out_idx.tolist()]
    team_out = pl.DataFrame(
        {
            "projection_run_id": pl.Series([projection_run_id] * len(t_out_idx), dtype=pl.String),
            "model_id": pl.Series([model_id] * len(t_out_idx), dtype=pl.String),
            "projection_as_of_utc": pl.Series([t_as_of_dt[int(i)] for i in t_out_idx], dtype=pl.Datetime("us", "UTC")),
            "game_id": team_sub["game_id"].cast(pl.String),
            "team": team_sub["team"].cast(pl.String),
            "opponent": team_sub["opponent"].cast(pl.String),
            "season": team_sub["season"].cast(pl.Int32),
            "week": team_sub["week"].cast(pl.Int32),
            "game_type": team_sub["game_type"].cast(pl.String),
            "kickoff_utc": team_sub["kickoff_utc"].cast(pl.Datetime("us", "UTC")),
            "pool_entity_type": pl.Series(["DST"] * len(t_out_idx), dtype=pl.String),
            "team_implied_total": team_sub["team_implied_total"].cast(pl.Float64),
            "opponent_implied_total": team_sub["opponent_implied_total"].cast(pl.Float64),
            "favored_by": team_sub["favored_by"].cast(pl.Float64),
            "total_line": team_sub["total_line"].cast(pl.Float64),
            "implied_team_skill_draftkings_points": pl.Series(
                _normalize_zero(team_implied_skill[t_out_idx]), dtype=pl.Float64, nan_to_null=True
            ),
            "projected_team_skill_draftkings_points": pl.Series(
                _normalize_zero(team_proj_skill[t_out_idx]), dtype=pl.Float64
            ),
            "projected_team_reconciliation_factor": pl.Series(
                _normalize_zero(team_rec_factor[t_out_idx]), dtype=pl.Float64
            ),
            "projected_draftkings_dst_points": pl.Series(_normalize_zero(pred_dst[t_out_idx]), dtype=pl.Float64),
            "projected_draftkings_dst_points_p50": pl.Series(
                _normalize_zero(pred_dst_p50[t_out_idx]), dtype=pl.Float64
            ),
            "projected_draftkings_dst_points_p75": pl.Series(
                _normalize_zero(pred_dst_p75[t_out_idx]), dtype=pl.Float64
            ),
            "projected_draftkings_dst_points_p90": pl.Series(
                _normalize_zero(pred_dst_p90[t_out_idx]), dtype=pl.Float64
            ),
            "projected_draftkings_dst_points_standard_deviation": pl.Series(
                _normalize_zero(pred_dst_sd[t_out_idx]), dtype=pl.Float64
            ),
        }
    ).sort(["game_id", "team"])

    player_sub = pf_df[p_out_idx.tolist()]
    player_out = pl.DataFrame(
        {
            "projection_run_id": pl.Series([projection_run_id] * len(p_out_idx), dtype=pl.String),
            "model_id": pl.Series([model_id] * len(p_out_idx), dtype=pl.String),
            "projection_as_of_utc": pl.Series([p_as_of_dt[int(i)] for i in p_out_idx], dtype=pl.Datetime("us", "UTC")),
            "game_id": player_sub["game_id"].cast(pl.String),
            "gsis_id": player_sub["gsis_id"].cast(pl.String),
            "full_name": player_sub["full_name"].cast(pl.String),
            "season": player_sub["season"].cast(pl.Int32),
            "week": player_sub["week"].cast(pl.Int32),
            "game_type": player_sub["game_type"].cast(pl.String),
            "kickoff_utc": player_sub["kickoff_utc"].cast(pl.Datetime("us", "UTC")),
            "team": player_sub["team"].cast(pl.String),
            "opponent": player_sub["opponent"].cast(pl.String),
            "classic_position": player_sub["classic_position"].cast(pl.String),
            "pool_entity_type": pl.Series(["PLAYER"] * len(p_out_idx), dtype=pl.String),
            "on_active_roster": player_sub["on_active_roster"].cast(pl.Boolean),
            "report_status": player_sub["report_status"].cast(pl.String),
            "is_listed_starter": player_sub["is_listed_starter"].cast(pl.Boolean),
            "is_projected_starting_qb": player_sub["is_projected_starting_qb"].cast(pl.Boolean),
            "team_implied_total": player_sub["team_implied_total"].cast(pl.Float64),
            "projected_plays_offense_probability": pl.Series(_normalize_zero(pred_p_play[p_out_idx]), dtype=pl.Float64),
            "projected_draftkings_offense_points_if_plays": pl.Series(
                _normalize_zero(pred_cond[p_out_idx]), dtype=pl.Float64
            ),
            "projected_team_reconciliation_factor": pl.Series(
                _normalize_zero(pred_rec_factor[p_out_idx]), dtype=pl.Float64
            ),
            "projected_draftkings_offense_points": pl.Series(_normalize_zero(pred_pts[p_out_idx]), dtype=pl.Float64),
            "projected_draftkings_offense_points_p50": pl.Series(
                _normalize_zero(pred_p50[p_out_idx]), dtype=pl.Float64
            ),
            "projected_draftkings_offense_points_p75": pl.Series(
                _normalize_zero(pred_p75[p_out_idx]), dtype=pl.Float64
            ),
            "projected_draftkings_offense_points_p90": pl.Series(
                _normalize_zero(pred_p90[p_out_idx]), dtype=pl.Float64
            ),
            "projected_draftkings_offense_points_standard_deviation": pl.Series(
                _normalize_zero(pred_sd[p_out_idx]), dtype=pl.Float64
            ),
        }
    ).sort(["game_id", "gsis_id"])

    team_out.write_parquet(staged_projections_dir / "team_game_projections.parquet")
    player_out.write_parquet(staged_projections_dir / "player_game_projections.parquet")
    return {
        "team_game_projections": len(team_out),
        "player_game_projections": len(player_out),
    }


def _noop_table_builder(connection: duckdb.DuckDBPyConnection, source_dir: Path, staged_dir: Path) -> int:
    raise NotImplementedError("projection tables are built together by run_walk_forward_projection_model")


PROJECTION_TABLE_SPECS: tuple[TableSpec, ...] = (
    TableSpec(
        name="team_game_projections",
        key_columns=("game_id", "team"),
        build=_noop_table_builder,
        null_rate_columns=(
            "team_implied_total",
            "implied_team_skill_draftkings_points",
            "projected_team_skill_draftkings_points",
            "projected_draftkings_dst_points",
        ),
    ),
    TableSpec(
        name="player_game_projections",
        key_columns=("game_id", "gsis_id"),
        build=_noop_table_builder,
        null_rate_columns=(
            "report_status",
            "team_implied_total",
            "projected_plays_offense_probability",
            "projected_draftkings_offense_points",
            "projected_draftkings_offense_points_p90",
        ),
    ),
)
PROJECTION_TABLE_NAMES = tuple(spec.name for spec in PROJECTION_TABLE_SPECS)


def _deterministic_projection_run_id(
    model_id: str,
    features_inputs: dict[str, str],
    draftkings_sha256: str,
    code_sha256: str,
) -> str:
    digest = hashlib.sha256()
    digest.update(model_id.encode() + b"\0" + draftkings_sha256.encode() + b"\0" + code_sha256.encode() + b"\0")
    for rel_path, sha in sorted(features_inputs.items()):
        digest.update(rel_path.encode() + b"=" + sha.encode() + b"\0")
    return f"proj_{digest.hexdigest()[:16]}"


def _find_features_input_damage(lake: LakeStore, *, after_recovery: bool = False) -> str | None:
    if after_recovery and recovery_restores_recorded_features(lake):
        return None
    if not lake.gold_features_dir.exists() and lake.gold_features_backup_dir.exists():
        return "an interrupted gold/features swap needs recovery"
    try:
        features_state = lake.load_features_state()
    except ValueError:
        return "manifest/features_state.json is damaged"
    if features_state is None:
        if lake.gold_features_dir.exists() and any(lake.gold_features_dir.rglob("*.parquet")):
            return "gold/features/ holds files not recorded in manifest/features_state.json"
        return None
    expected_root_files = {
        lake.relative_posix_path(lake.gold_features_dir / f"{table_name}.parquet")
        for table_name in _FEATURES_TABLES_READ
    }
    if lake.gold_features_dir.exists():
        for root_parquet in sorted(lake.gold_features_dir.glob("*.parquet")):
            if lake.relative_posix_path(root_parquet) not in expected_root_files:
                return f"untracked file gold/features/{root_parquet.name}"
    for table_name in _FEATURES_TABLES_READ:
        record = features_state.tables.get(table_name)
        if record is None or not record.files:
            return f"gold/features/{table_name} is missing from features_state.json"
        for rel_path, expected_sha in sorted(record.files.items()):
            try:
                actual_sha = compute_file_sha256(lake.root_dir / rel_path)
            except OSError:
                return f"{rel_path} is missing or unreadable"
            if actual_sha != expected_sha:
                return f"{rel_path} does not match its recorded checksum"
    return None


def _hash_features_inputs(lake: LakeStore) -> dict[str, str]:
    inputs: dict[str, str] = {}
    for table_name in _FEATURES_TABLES_READ:
        path = lake.gold_features_dir / f"{table_name}.parquet"
        if not path.is_file():
            raise ProjectionsBuildFailed(
                [
                    (
                        f"missing feature table needed for projections: {lake.relative_posix_path(path)}; "
                        "run gold build features"
                    )
                ]
            )
        inputs[lake.relative_posix_path(path)] = compute_file_sha256(path)
    return inputs


def _parquet_column_types(connection: duckdb.DuckDBPyConnection, parquet_path: str) -> dict[str, str]:
    rows = connection.sql(f"DESCRIBE SELECT * FROM read_parquet('{parquet_path}')").fetchall()
    return {str(row[0]): str(row[1]) for row in rows}


def _nonfinite_float_sql(table_name: str, parquet_path: str, column_types: dict[str, str]) -> str:
    float_cols = [col for col, dtype in column_types.items() if dtype in ("FLOAT", "DOUBLE")]
    checks = [
        f"SELECT '{table_name}' AS table_name, '{col}' AS column_name, count_if(NOT isfinite({quote_name(col)})) AS bad_rows FROM read_parquet('{parquet_path}')"
        for col in float_cols
    ]
    return " UNION ALL ".join(checks)


def _rebuild_before_kickoffs(
    features_dir: Path,
    work_dir: Path,
    model_runner: ProjectionModelRunner,
    projection_run_id: str,
    model_id: str,
) -> list[tuple[str, Path, int, int]]:
    tf = pl.read_parquet(features_dir / "team_game_features.parquet")
    played_targets = tf.filter(pl.col("is_played") & (pl.col("season") >= PROJECTION_MIN_SEASON))
    if played_targets.is_empty():
        return []
    played_weeks = [
        (int(row[0]), int(row[1]))
        for row in played_targets.select(["season", "week"]).unique().sort(["season", "week"]).iter_rows()
    ]
    if len(played_weeks) >= 2:
        chosen_weeks = [played_weeks[(len(played_weeks) - 1) // 2], played_weeks[-1]]
    else:
        chosen_weeks = [played_weeks[0]]

    pf = pl.read_parquet(features_dir / "player_game_features.parquet")
    rebuilds: list[tuple[str, Path, int, int]] = []
    for cut_season, cut_week in chosen_weeks:
        is_cut_week = (pl.col("season") == cut_season) & (pl.col("week") == cut_week)
        min_ko = tf.filter(is_cut_week)["kickoff_utc"].min()

        cut_features_dir = work_dir / f"cut_features_{cut_season}_{cut_week}"
        cut_projections_dir = work_dir / f"cut_projections_{cut_season}_{cut_week}"
        cut_features_dir.mkdir(parents=True, exist_ok=True)
        cut_projections_dir.mkdir(parents=True, exist_ok=True)

        tf_cut = tf.filter((pl.col("kickoff_utc") < min_ko) | is_cut_week)
        tf_mask_exprs = [
            pl.when(is_cut_week).then(pl.lit(False)).otherwise(pl.col("is_played")).alias("is_played"),
            *(
                pl.when(is_cut_week).then(pl.lit(None)).otherwise(pl.col(col)).alias(col)
                for col in tf_cut.columns
                if col.startswith("realized_")
            ),
        ]
        tf_cut.with_columns(tf_mask_exprs).write_parquet(cut_features_dir / "team_game_features.parquet")

        pf_cut = pf.filter((pl.col("kickoff_utc") < min_ko) | is_cut_week)
        pf_mask_exprs = [
            pl.when(is_cut_week).then(pl.lit(False)).otherwise(pl.col("is_played")).alias("is_played"),
            *(
                pl.when(is_cut_week).then(pl.lit(None)).otherwise(pl.col(col)).alias(col)
                for col in pf_cut.columns
                if col.startswith("realized_") or col == "in_player_game"
            ),
        ]
        pf_cut.with_columns(pf_mask_exprs).write_parquet(cut_features_dir / "player_game_features.parquet")

        model_runner(cut_features_dir, cut_projections_dir, f"{projection_run_id}_{cut_season}_{cut_week}", model_id)
        shutil.rmtree(cut_features_dir, ignore_errors=True)
        rebuilds.append((f"{cut_season} week {cut_week}", cut_projections_dir, cut_season, cut_week))
    return rebuilds


def _before_kickoff_diff_sql(
    connection: duckdb.DuckDBPyConnection,
    projections_dir: Path,
    rebuilds: Sequence[tuple[str, Path, int, int]],
) -> str:
    parts: list[str] = []
    for week_label, cut_projections_dir, cut_season, cut_week in rebuilds:
        for spec in PROJECTION_TABLE_SPECS:
            full_path = sql_path(projections_dir / f"{spec.name}.parquet")
            cut_path = sql_path(cut_projections_dir / f"{spec.name}.parquet")
            col_types = _parquet_column_types(connection, full_path)
            join_expr = " AND ".join(f"full_t.{quote_name(k)} = cut_t.{quote_name(k)}" for k in spec.key_columns)
            key_null_full = f"full_t.{quote_name(spec.key_columns[0])} IS NULL"
            key_null_cut = f"cut_t.{quote_name(spec.key_columns[0])} IS NULL"
            compare_cols = [col for col in col_types if col not in (*spec.key_columns, "projection_run_id")]
            diff_exprs = []
            for col in compare_cols:
                dtype = col_types[col]
                qcol = quote_name(col)
                if dtype in ("FLOAT", "DOUBLE"):
                    cond = floats_differ_sql(f"full_t.{qcol}", f"cut_t.{qcol}", 0.0)
                else:
                    cond = f"full_t.{qcol} IS DISTINCT FROM cut_t.{qcol}"
                diff_exprs.append(f"count_if(NOT ({key_null_full}) AND NOT ({key_null_cut}) AND ({cond}))")
            parts.append(
                f"""
                SELECT '{week_label}' AS cutoff_week, '{spec.name}' AS table_name, 'row_presence' AS column_name,
                       count_if(({key_null_full}) OR ({key_null_cut})) AS differing_rows
                FROM (
                    SELECT * FROM read_parquet('{full_path}')
                    WHERE season < {cut_season} OR (season = {cut_season} AND week <= {cut_week})
                ) full_t
                FULL OUTER JOIN read_parquet('{cut_path}') cut_t ON {join_expr}
                HAVING count_if(({key_null_full}) OR ({key_null_cut})) > 0
                UNION ALL
                SELECT '{week_label}' AS cutoff_week, '{spec.name}' AS table_name, column_name, differing_rows
                FROM (
                    SELECT unnest([{", ".join(f"'{col}'" for col in compare_cols)}]) AS column_name,
                           unnest([{", ".join(diff_exprs)}]) AS differing_rows
                    FROM (
                        SELECT * FROM read_parquet('{full_path}')
                        WHERE season < {cut_season} OR (season = {cut_season} AND week <= {cut_week})
                    ) full_t
                    FULL OUTER JOIN read_parquet('{cut_path}') cut_t ON {join_expr}
                )
                WHERE differing_rows > 0"""
            )
    return "\nUNION ALL\n".join(parts) + "\nORDER BY differing_rows DESC, cutoff_week, table_name, column_name"


def build_projection_validation_checks(
    projections_dir: Path,
    features_dir: Path,
    connection: duckdb.DuckDBPyConnection,
    *,
    rebuilt_before_kickoff: Sequence[tuple[str, Path, int, int]] = (),
) -> list[DataCheck]:
    """Return every publish-time and `verify` check for `data/gold/projections/`."""
    team_proj = sql_path(projections_dir / "team_game_projections.parquet")
    player_proj = sql_path(projections_dir / "player_game_projections.parquet")
    team_feat = sql_path(features_dir / "team_game_features.parquet")
    player_feat = sql_path(features_dir / "player_game_features.parquet")

    team_types = _parquet_column_types(connection, team_proj)
    player_types = _parquet_column_types(connection, player_proj)

    checks: list[DataCheck] = [
        DataCheck(
            name="projections_one_row_per_key",
            severity="error",
            description=(
                "Every primary key in team_game_projections (game_id, team) and player_game_projections "
                "(game_id, gsis_id) is non-null, unique, and matches features rows 1-to-1 for all 2018+ and unplayed games"
            ),
            query=f"""
                SELECT 'team_game_projections' AS table_name, 'duplicate_or_null_key' AS issue,
                       game_id, team AS entity_key
                FROM read_parquet('{team_proj}')
                GROUP BY game_id, team
                HAVING game_id IS NULL OR team IS NULL OR count(*) > 1
                UNION ALL
                SELECT 'player_game_projections', 'duplicate_or_null_key', game_id, gsis_id
                FROM read_parquet('{player_proj}')
                GROUP BY game_id, gsis_id
                HAVING game_id IS NULL OR gsis_id IS NULL OR count(*) > 1
                UNION ALL
                SELECT 'team_game_projections', 'key_mismatch_vs_features',
                       coalesce(p.game_id, f.game_id), coalesce(p.team, f.team)
                FROM read_parquet('{team_proj}') p
                FULL OUTER JOIN (
                    SELECT game_id, team
                    FROM read_parquet('{team_feat}')
                    WHERE season >= {PROJECTION_MIN_SEASON} OR NOT is_played
                ) f USING (game_id, team)
                WHERE p.game_id IS NULL OR f.game_id IS NULL
                UNION ALL
                SELECT 'player_game_projections', 'key_mismatch_vs_features',
                       coalesce(p.game_id, f.game_id), coalesce(p.gsis_id, f.gsis_id)
                FROM read_parquet('{player_proj}') p
                FULL OUTER JOIN (
                    SELECT game_id, gsis_id
                    FROM read_parquet('{player_feat}')
                    WHERE season >= {PROJECTION_MIN_SEASON} OR NOT is_played
                ) f USING (game_id, gsis_id)
                WHERE p.game_id IS NULL OR f.game_id IS NULL
                ORDER BY table_name, issue, game_id, entity_key
            """,
        ),
        DataCheck(
            name="projections_inactive_and_bye_zero",
            severity="error",
            description=(
                "Players not on the active roster or ruled Out receive exact 0.0 participation probability, points, "
                "quantiles, and standard deviation, and zero projection rows exist for teams without a scheduled game"
            ),
            query=f"""
                SELECT 'inactive_or_out_nonzero' AS issue, p.game_id, p.team, p.gsis_id,
                       p.projected_plays_offense_probability, p.projected_draftkings_offense_points
                FROM read_parquet('{player_proj}') p
                JOIN read_parquet('{player_feat}') f USING (game_id, gsis_id)
                WHERE (NOT f.on_active_roster OR coalesce(f.report_status, '') = 'Out')
                  AND (
                      p.projected_plays_offense_probability IS DISTINCT FROM 0.0
                      OR p.projected_draftkings_offense_points_if_plays IS DISTINCT FROM 0.0
                      OR p.projected_draftkings_offense_points IS DISTINCT FROM 0.0
                      OR p.projected_draftkings_offense_points_p50 IS DISTINCT FROM 0.0
                      OR p.projected_draftkings_offense_points_p75 IS DISTINCT FROM 0.0
                      OR p.projected_draftkings_offense_points_p90 IS DISTINCT FROM 0.0
                      OR p.projected_draftkings_offense_points_standard_deviation IS DISTINCT FROM 0.0
                  )
                UNION ALL
                SELECT 'bye_or_missing_team_game', p.game_id, p.team, p.gsis_id,
                       p.projected_plays_offense_probability, p.projected_draftkings_offense_points
                FROM read_parquet('{player_proj}') p
                LEFT JOIN read_parquet('{team_feat}') tf USING (game_id, team)
                WHERE tf.game_id IS NULL
                ORDER BY issue, game_id, team, gsis_id
            """,
        ),
        DataCheck(
            name="projections_no_nonfinite_floats_and_valid_ranges",
            severity="error",
            description=(
                "Every projection float is finite, projection_as_of_utc < kickoff_utc, probabilities lie in [0, 1], "
                "quantiles are monotonic (p50 <= p75 <= p90), standard deviations are >= 0, reconciliation factors lie "
                "in [0.80, 1.25], and team skill sums match summed player projections within 1e-6"
            ),
            query=f"""
                SELECT table_name, column_name AS issue, CAST(bad_rows AS VARCHAR) AS detail
                FROM (
                    {_nonfinite_float_sql("team_game_projections", team_proj, team_types)}
                    UNION ALL
                    {_nonfinite_float_sql("player_game_projections", player_proj, player_types)}
                )
                WHERE bad_rows > 0
                UNION ALL
                SELECT 'player_game_projections', 'invalid_range_or_order', game_id || ':' || gsis_id
                FROM read_parquet('{player_proj}')
                WHERE projection_run_id IS NULL
                   OR model_id IS NULL
                   OR classic_position IS NULL
                   OR pool_entity_type IS NULL
                   OR projection_as_of_utc IS NULL
                   OR kickoff_utc IS NULL
                   OR projection_as_of_utc >= kickoff_utc
                   OR projected_plays_offense_probability IS NULL
                   OR projected_plays_offense_probability < 0.0
                   OR projected_plays_offense_probability > 1.0
                   OR projected_draftkings_offense_points_if_plays IS NULL
                   OR projected_draftkings_offense_points_if_plays < 0.0
                   OR projected_draftkings_offense_points IS NULL
                   OR projected_draftkings_offense_points < 0.0
                   OR projected_draftkings_offense_points_p50 IS NULL
                   OR projected_draftkings_offense_points_p50 < 0.0
                   OR projected_draftkings_offense_points_p75 IS NULL
                   OR projected_draftkings_offense_points_p75 < projected_draftkings_offense_points_p50 - 1e-9
                   OR projected_draftkings_offense_points_p90 IS NULL
                   OR projected_draftkings_offense_points_p90 < projected_draftkings_offense_points_p75 - 1e-9
                   OR projected_draftkings_offense_points_standard_deviation IS NULL
                   OR projected_draftkings_offense_points_standard_deviation < 0.0
                   OR projected_team_reconciliation_factor IS NULL
                   OR projected_team_reconciliation_factor < {_RECONCILE_MIN_FACTOR} - 1e-9
                   OR projected_team_reconciliation_factor > {_RECONCILE_MAX_FACTOR} + 1e-9
                   OR abs(
                        projected_draftkings_offense_points
                        - projected_plays_offense_probability
                          * projected_draftkings_offense_points_if_plays
                          * projected_team_reconciliation_factor
                      ) > 1e-6
                UNION ALL
                SELECT 'team_game_projections', 'invalid_range_or_order', game_id || ':' || team
                FROM read_parquet('{team_proj}')
                WHERE projection_run_id IS NULL
                   OR model_id IS NULL
                   OR pool_entity_type IS NULL
                   OR projection_as_of_utc IS NULL
                   OR kickoff_utc IS NULL
                   OR projection_as_of_utc >= kickoff_utc
                   OR projected_team_skill_draftkings_points IS NULL
                   OR projected_team_skill_draftkings_points < 0.0
                   OR projected_draftkings_dst_points IS NULL
                   OR projected_draftkings_dst_points_p50 IS NULL
                   OR projected_draftkings_dst_points_p75 IS NULL
                   OR projected_draftkings_dst_points_p90 IS NULL
                   OR projected_draftkings_dst_points_p75 < projected_draftkings_dst_points_p50 - 1e-9
                   OR projected_draftkings_dst_points_p90 < projected_draftkings_dst_points_p75 - 1e-9
                   OR projected_draftkings_dst_points_standard_deviation IS NULL
                   OR projected_draftkings_dst_points_standard_deviation < 0.0
                   OR projected_team_reconciliation_factor IS NULL
                   OR projected_team_reconciliation_factor < {_RECONCILE_MIN_FACTOR} - 1e-9
                   OR projected_team_reconciliation_factor > {_RECONCILE_MAX_FACTOR} + 1e-9
                UNION ALL
                SELECT 'team_game_projections', 'team_skill_sum_mismatch', t.game_id || ':' || t.team
                FROM read_parquet('{team_proj}') t
                LEFT JOIN (
                    SELECT game_id, team, sum(projected_draftkings_offense_points) AS sum_player_pts
                    FROM read_parquet('{player_proj}')
                    GROUP BY game_id, team
                ) p USING (game_id, team)
                WHERE t.projected_team_skill_draftkings_points IS NULL
                   OR abs(t.projected_team_skill_draftkings_points - coalesce(p.sum_player_pts, 0.0)) > 1e-6
                ORDER BY table_name, issue, detail
            """,
        ),
        DataCheck(
            name="projections_participation_probability_not_saturated",
            severity="error",
            description=(
                "For every season, week, and classic_position with 20 or more eligible players where the position "
                "has mixed historical participation (played snap rate in (0.05, 0.98)), mean "
                "projected_plays_offense_probability stays strictly inside [0.05, 0.995] rather than collapsing to 0 "
                "or saturating at 1"
            ),
            query=f"""
                WITH pos_rates AS (
                    SELECT classic_position,
                           avg(CASE WHEN coalesce(realized_played_offense_snap, false) THEN 1.0 ELSE 0.0 END)
                               AS played_snap_rate
                    FROM read_parquet('{player_feat}')
                    WHERE is_played AND on_active_roster AND coalesce(report_status, '') != 'Out'
                    GROUP BY classic_position
                )
                SELECT p.season, p.week, p.classic_position,
                       count(*) AS eligible_players,
                       round(avg(p.projected_plays_offense_probability), 4) AS mean_play_probability,
                       round(max(r.played_snap_rate), 4) AS position_played_snap_rate
                FROM read_parquet('{player_proj}') p
                JOIN read_parquet('{player_feat}') f USING (game_id, gsis_id)
                JOIN pos_rates r ON r.classic_position = p.classic_position
                WHERE f.on_active_roster AND coalesce(f.report_status, '') != 'Out'
                  AND r.played_snap_rate > 0.05
                  AND r.played_snap_rate < 0.98
                GROUP BY p.season, p.week, p.classic_position
                HAVING count(*) >= 20
                   AND (
                       avg(p.projected_plays_offense_probability) < 0.05
                       OR avg(p.projected_plays_offense_probability) > 0.995
                   )
                ORDER BY p.season, p.week, p.classic_position
            """,
        ),
        DataCheck(
            name="projections_team_conservation",
            severity="warn",
            description=(
                f"Per-team summed projected skill points stay within [{_CONSERVATION_RATIO_MIN:.2f}, "
                f"{_CONSERVATION_RATIO_MAX:.2f}] of the walk-forward Vegas implied team skill total"
            ),
            query=f"""
                SELECT game_id, team, season, week,
                       round(team_implied_total, 2) AS team_implied_total,
                       round(implied_team_skill_draftkings_points, 2) AS implied_team_skill_points,
                       round(projected_team_skill_draftkings_points, 2) AS projected_team_skill_points,
                       round(
                           projected_team_skill_draftkings_points / NULLIF(implied_team_skill_draftkings_points, 0), 3
                       ) AS ratio_to_implied
                FROM read_parquet('{team_proj}')
                WHERE implied_team_skill_draftkings_points > 0
                  AND (
                      projected_team_skill_draftkings_points / implied_team_skill_draftkings_points
                      < {_CONSERVATION_RATIO_MIN}
                      OR projected_team_skill_draftkings_points / implied_team_skill_draftkings_points
                      > {_CONSERVATION_RATIO_MAX}
                  )
                ORDER BY abs(projected_team_skill_draftkings_points / implied_team_skill_draftkings_points - 1.0) DESC,
                         game_id, team
            """,
        ),
        DataCheck(
            name="projections_team_conservation_summary",
            severity="error",
            description=(
                f"Across 100+ team-games with Vegas totals, league-mean projected/implied skill ratio lies in "
                f"[{_CONSERVATION_MEAN_MIN:.2f}, {_CONSERVATION_MEAN_MAX:.2f}] and at most "
                f"{int(_CONSERVATION_MAX_OUTSIDE_SHARE * 100)}% of team-games fall outside "
                f"[{_CONSERVATION_RATIO_MIN:.2f}, {_CONSERVATION_RATIO_MAX:.2f}]"
            ),
            query=f"""
                WITH ratios AS (
                    SELECT projected_team_skill_draftkings_points / implied_team_skill_draftkings_points AS ratio
                    FROM read_parquet('{team_proj}')
                    WHERE implied_team_skill_draftkings_points > 0
                )
                SELECT count(*) AS team_games,
                       round(avg(ratio), 4) AS mean_ratio,
                       round(
                           count_if(ratio < {_CONSERVATION_RATIO_MIN} OR ratio > {_CONSERVATION_RATIO_MAX}) / count(*),
                           4
                       ) AS outside_band_share
                FROM ratios
                HAVING count(*) >= 100
                   AND (
                       avg(ratio) < {_CONSERVATION_MEAN_MIN}
                       OR avg(ratio) > {_CONSERVATION_MEAN_MAX}
                       OR count_if(ratio < {_CONSERVATION_RATIO_MIN} OR ratio > {_CONSERVATION_RATIO_MAX})
                          > {_CONSERVATION_MAX_OUTSIDE_SHARE} * count(*)
                   )
            """,
        ),
        DataCheck(
            name="projections_walk_forward_backtest_gate",
            severity="error",
            description=(
                "Chronological OOS overall skill (>= 200 played rows) and DST (>= 100 played rows) projections must "
                "strictly beat the trailing-8 baseline on MAE and p75/p90 Pinball loss with mean calibration bias "
                f"within +/-{_MAX_MEAN_CALIBRATION_BIAS:.2f} DraftKings points, and each skill position (>= 1,000 "
                "played rows) must strictly beat it on MAE"
            ),
            query=f"""
                WITH pos_priors AS (
                    SELECT classic_position,
                           avg(realized_draftkings_offense_points) AS prior_mean,
                           quantile_cont(
                               realized_draftkings_offense_points
                               - coalesce(draftkings_offense_points_l8, 0.0), 0.75
                           ) AS q75_shift,
                           quantile_cont(
                               realized_draftkings_offense_points
                               - coalesce(draftkings_offense_points_l8, 0.0), 0.90
                           ) AS q90_shift
                    FROM read_parquet('{player_feat}')
                    WHERE is_played AND on_active_roster AND coalesce(report_status, '') != 'Out'
                      AND (
                          season < {PROJECTION_MIN_SEASON}
                          OR NOT EXISTS (
                              SELECT 1 FROM read_parquet('{player_feat}')
                              WHERE is_played AND season < {PROJECTION_MIN_SEASON}
                          )
                      )
                    GROUP BY classic_position
                ),
                skill_eval AS (
                    SELECT p.classic_position,
                           f.realized_draftkings_offense_points AS y,
                           p.projected_draftkings_offense_points AS yhat,
                           p.projected_draftkings_offense_points_p75 AS q75,
                           p.projected_draftkings_offense_points_p90 AS q90,
                           CASE
                               WHEN NOT f.on_active_roster OR coalesce(f.report_status, '') = 'Out' THEN 0.0
                               WHEN f.prior_offense_games_l8 > 0 AND f.draftkings_offense_points_l8 IS NOT NULL
                                   THEN greatest(0.0, f.draftkings_offense_points_l8)
                               ELSE coalesce(pp.prior_mean, 0.0)
                           END AS bhat,
                           coalesce(pp.q75_shift, 0.0) AS bq75_shift,
                           coalesce(pp.q90_shift, 0.0) AS bq90_shift,
                           (f.on_active_roster AND coalesce(f.report_status, '') != 'Out') AS is_eligible
                    FROM read_parquet('{player_proj}') p
                    JOIN read_parquet('{player_feat}') f USING (game_id, gsis_id)
                    LEFT JOIN pos_priors pp ON pp.classic_position = p.classic_position
                    WHERE f.is_played AND p.season >= {PROJECTION_MIN_SEASON}
                ),
                skill_with_base_q AS (
                    SELECT *,
                           CASE WHEN is_eligible THEN greatest(0.0, bhat + bq75_shift) ELSE 0.0 END AS bq75,
                           CASE WHEN is_eligible THEN greatest(0.0, bhat + bq90_shift) ELSE 0.0 END AS bq90
                    FROM skill_eval
                ),
                dst_prior AS (
                    SELECT avg(realized_draftkings_dst_points) AS prior_mean,
                           quantile_cont(
                               realized_draftkings_dst_points
                               - coalesce(def_draftkings_dst_points_per_game_l8, 0.0), 0.75
                           ) AS q75_shift,
                           quantile_cont(
                               realized_draftkings_dst_points
                               - coalesce(def_draftkings_dst_points_per_game_l8, 0.0), 0.90
                           ) AS q90_shift
                    FROM read_parquet('{team_feat}')
                    WHERE is_played
                      AND (
                          season < {PROJECTION_MIN_SEASON}
                          OR NOT EXISTS (
                              SELECT 1 FROM read_parquet('{team_feat}')
                              WHERE is_played AND season < {PROJECTION_MIN_SEASON}
                          )
                      )
                ),
                dst_eval AS (
                    SELECT f.realized_draftkings_dst_points AS y,
                           t.projected_draftkings_dst_points AS yhat,
                           t.projected_draftkings_dst_points_p75 AS q75,
                           t.projected_draftkings_dst_points_p90 AS q90,
                           coalesce(f.def_draftkings_dst_points_per_game_l8, dp.prior_mean, 0.0) AS bhat,
                           coalesce(f.def_draftkings_dst_points_per_game_l8, dp.prior_mean, 0.0)
                               + coalesce(dp.q75_shift, 0.0) AS bq75,
                           coalesce(f.def_draftkings_dst_points_per_game_l8, dp.prior_mean, 0.0)
                               + coalesce(dp.q90_shift, 0.0) AS bq90
                    FROM read_parquet('{team_proj}') t
                    JOIN read_parquet('{team_feat}') f USING (game_id, team)
                    CROSS JOIN dst_prior dp
                    WHERE f.is_played AND t.season >= {PROJECTION_MIN_SEASON}
                ),
                metrics AS (
                    SELECT 'ALL_SKILL' AS segment, count(*) AS rows_evaluated, 200 AS min_rows,
                           avg(abs(y - yhat)) AS model_mae,
                           avg(abs(y - bhat)) AS baseline_mae,
                           avg(yhat - y) AS mean_bias,
                           avg(CASE WHEN y >= q75 THEN 0.75 * (y - q75) ELSE -0.25 * (y - q75) END) AS model_pb75,
                           avg(CASE WHEN y >= bq75 THEN 0.75 * (y - bq75) ELSE -0.25 * (y - bq75) END) AS baseline_pb75,
                           avg(CASE WHEN y >= q90 THEN 0.90 * (y - q90) ELSE -0.10 * (y - q90) END) AS model_pb90,
                           avg(CASE WHEN y >= bq90 THEN 0.90 * (y - bq90) ELSE -0.10 * (y - bq90) END) AS baseline_pb90,
                           true AS check_quantiles_and_bias
                    FROM skill_with_base_q
                    UNION ALL
                    SELECT classic_position, count(*), 1000,
                           avg(abs(y - yhat)), avg(abs(y - bhat)), avg(yhat - y),
                           avg(CASE WHEN y >= q75 THEN 0.75 * (y - q75) ELSE -0.25 * (y - q75) END),
                           avg(CASE WHEN y >= bq75 THEN 0.75 * (y - bq75) ELSE -0.25 * (y - bq75) END),
                           avg(CASE WHEN y >= q90 THEN 0.90 * (y - q90) ELSE -0.10 * (y - q90) END),
                           avg(CASE WHEN y >= bq90 THEN 0.90 * (y - bq90) ELSE -0.10 * (y - bq90) END),
                           false
                    FROM skill_with_base_q
                    GROUP BY classic_position
                    UNION ALL
                    SELECT 'DST', count(*), 100,
                           avg(abs(y - yhat)), avg(abs(y - bhat)), avg(yhat - y),
                           avg(CASE WHEN y >= q75 THEN 0.75 * (y - q75) ELSE -0.25 * (y - q75) END),
                           avg(CASE WHEN y >= bq75 THEN 0.75 * (y - bq75) ELSE -0.25 * (y - bq75) END),
                           avg(CASE WHEN y >= q90 THEN 0.90 * (y - q90) ELSE -0.10 * (y - q90) END),
                           avg(CASE WHEN y >= bq90 THEN 0.90 * (y - bq90) ELSE -0.10 * (y - bq90) END),
                           true
                    FROM dst_eval
                )
                SELECT segment, rows_evaluated,
                       round(model_mae, 4) AS model_mae,
                       round(baseline_mae, 4) AS baseline_mae,
                       round(mean_bias, 4) AS mean_bias,
                       round(model_pb75, 4) AS model_pb75,
                       round(baseline_pb75, 4) AS baseline_pb75,
                       round(model_pb90, 4) AS model_pb90,
                       round(baseline_pb90, 4) AS baseline_pb90
                FROM metrics
                WHERE rows_evaluated >= min_rows
                  AND (
                      model_mae >= baseline_mae
                      OR (
                          check_quantiles_and_bias
                          AND (
                              abs(mean_bias) > {_MAX_MEAN_CALIBRATION_BIAS}
                              OR model_pb75 >= baseline_pb75
                              OR model_pb90 >= baseline_pb90
                          )
                      )
                  )
                ORDER BY segment
            """,
        ),
    ]

    if rebuilt_before_kickoff:
        weeks_desc = " and ".join(week_label for week_label, *_ in rebuilt_before_kickoff)
        checks.append(
            DataCheck(
                name="projections_known_before_kickoff",
                severity="error",
                description=(
                    f"Rebuilt from copies of data/gold/features/ cut before the earliest kickoff of {weeks_desc} "
                    "(later weeks dropped; each cut week's is_played set false and realized_* / in_player_game nulled), "
                    "every row of each cut week and every earlier week matches this build bit for bit on every column "
                    "except projection_run_id"
                ),
                query=_before_kickoff_diff_sql(connection, projections_dir, rebuilt_before_kickoff),
            )
        )
    return checks


def projections_was_built_by_this_code(projections_state: ProjectionsState) -> bool:
    return (
        projections_state.code_sha256 == hash_projections_code()
        and projections_state.draftkings_sha256 == compute_file_sha256(DEFAULT_DRAFTKINGS_PATH)
    )


def find_projections_damage(lake: LakeStore, *, after_recovery: bool = False) -> str | None:
    """Return a short reason when `data/gold/projections/` does not match `projections_state.json`, or None when intact."""
    if after_recovery and recovery_restores_recorded_projections(lake):
        return None
    damage = find_layer_damage(
        lake,
        PROJECTION_TABLE_SPECS,
        lake.gold_projections_dir,
        lake.gold_projections_backup_dir,
        lake.load_projections_state,
        layer_label="gold/projections",
        state_filename="projections_state.json",
    )
    if (
        damage is None
        and lake.load_projections_state() is None
        and lake.gold_projections_dir.exists()
        and any(lake.gold_projections_dir.rglob("*.parquet"))
    ):
        return "gold/projections/ holds files not recorded in manifest/projections_state.json"
    return damage


def projections_needs_rebuild(lake: LakeStore, *, after_recovery: bool = False) -> str | None:
    """Return a short reason why `data/gold/projections/` needs rebuilding, or None when intact and current."""
    damage = find_projections_damage(lake, after_recovery=after_recovery)
    if damage is not None:
        return damage
    projections_state = lake.load_projections_state()
    if projections_state is None:
        return "gold/projections tables have not been built yet"
    features_needs_repair = _find_features_input_damage(lake, after_recovery=after_recovery) is not None
    changed_features = [] if features_needs_repair else list_changed_features_inputs(lake, projections_state)
    if changed_features:
        return f"{len(changed_features)} feature input file(s) changed"
    if not projections_was_built_by_this_code(projections_state):
        return "gold/projections was built by other nfl_lake code or DraftKings rules"
    return None


def build_projection_tables(
    lake: LakeStore,
    *,
    dry_run: bool = False,
    model_runner: ProjectionModelRunner = run_walk_forward_projection_model,
    model_id: str = MODEL_ID,
) -> BuildSummary:
    """Build DraftKings Classic projection tables into staging, run checks, and publish only if all errors pass."""
    build_started = time.monotonic()
    started_at = utc_now()
    run_id = f"proj_{started_at:%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:4]}"
    run_staging_dir = lake.staging_dir / run_id
    staged_projections_dir = run_staging_dir / "gold_projections"

    with lake.acquire_lock("gold_projections"):
        if not dry_run:
            recover_interrupted_projections_publish(lake)
        features_damage = _find_features_input_damage(lake)
        if features_damage is not None:
            raise ProjectionsBuildFailed(
                [
                    (
                        f"data/gold/features needs repair before building projections ({features_damage}); "
                        "run gold build features"
                    )
                ]
            )
        features_state = lake.load_features_state()
        if features_state is None:
            raise ProjectionsBuildFailed(
                [
                    (
                        "data/gold/features has not been built yet (manifest/features_state.json is missing); "
                        "run gold build features"
                    )
                ]
            )
        features_run_id = features_state.run_id
        published_state = lake.load_projections_state() if find_projections_damage(lake) is None else None
        shutil.rmtree(run_staging_dir, ignore_errors=True)
        try:
            features_inputs = _hash_features_inputs(lake)
            draftkings_sha256 = compute_file_sha256(DEFAULT_DRAFTKINGS_PATH)
            code_sha256 = hash_projections_code()
            projection_run_id = _deterministic_projection_run_id(
                model_id, features_inputs, draftkings_sha256, code_sha256
            )
            rebuilt_from_published_inputs = published_state is not None and (
                published_state.features_inputs,
                published_state.code_sha256,
                published_state.draftkings_sha256,
                published_state.model_id,
                published_state.numpy_version,
            ) == (features_inputs, code_sha256, draftkings_sha256, model_id, np.__version__)

            try:
                row_counts = model_runner(lake.gold_features_dir, staged_projections_dir, projection_run_id, model_id)
                rebuilt_before_kickoff = _rebuild_before_kickoffs(
                    lake.gold_features_dir,
                    run_staging_dir,
                    model_runner,
                    f"{projection_run_id}_cut",
                    model_id,
                )
            except (KeyError, ValueError, OSError, pl.exceptions.PolarsError) as error:
                raise ProjectionsBuildFailed([f"projection model failed: {error}"]) from error

            connection = open_utc_duckdb()
            try:
                projection_checks = build_projection_validation_checks(
                    staged_projections_dir,
                    lake.gold_features_dir,
                    connection,
                    rebuilt_before_kickoff=rebuilt_before_kickoff,
                )
                logger.info("running %d projection check(s)", len(projection_checks))
                checks_started = time.monotonic()
                report = run_checks(connection, projection_checks)
                logger.info(
                    "projection checks finished in %.1fs (%d error(s), %d warning(s))",
                    time.monotonic() - checks_started,
                    len(report.errors),
                    len(report.warnings),
                )
                table_changes = (
                    compare_with_published(
                        connection,
                        PROJECTION_TABLE_SPECS,
                        lake.gold_projections_dir,
                        staged_projections_dir,
                        float_tolerance=0.0 if rebuilt_from_published_inputs else SAME_FLOAT_TOLERANCE,
                        layer_label="gold/projections",
                    )
                    if report.passed
                    else None
                )
                table_profiles = (
                    profile_tables(
                        connection,
                        PROJECTION_TABLE_SPECS,
                        staged_projections_dir,
                        ProjectionsBuildFailed,
                        layer_label="gold/projections",
                    )
                    if report.passed
                    else None
                )
            finally:
                connection.close()

            for warning in report.warnings:
                logger.warning("%s", format_check_outcome(warning))
            if not report.passed:
                raise ProjectionsBuildFailed([format_check_outcome(err) for err in report.errors], report)
            changed_tables = [change for change in table_changes or [] if not change.unchanged]
            if rebuilt_from_published_inputs and changed_tables:
                raise ProjectionsBuildFailed(
                    [
                        "the published projection tables were built from the same feature files with the same code, "
                        "DraftKings rules and NumPy version, so a rebuild must change nothing, but: "
                        + "; ".join(" ".join(format_table_change(change).split()) for change in changed_tables)
                    ]
                )
            if dry_run:
                logger.info("%s dry run finished in %.1fs", run_id, time.monotonic() - build_started)
                return BuildSummary(run_id, row_counts, report, published=False, changes=table_changes)

            projections_state = ProjectionsState(
                run_id=run_id,
                built_at=format_utc_iso(utc_now()),
                features_run_id=features_run_id,
                features_inputs=features_inputs,
                draftkings_sha256=draftkings_sha256,
                model_id=model_id,
                projection_run_id=projection_run_id,
                tables=record_tables(
                    lake, PROJECTION_TABLE_SPECS, staged_projections_dir, lake.gold_projections_dir, row_counts
                ),
                code_sha256=code_sha256,
                numpy_version=np.__version__,
            )
            quality_report = assemble_quality_report(run_id, report, table_profiles or {}, table_changes)
            publish_staged_tables(
                staged_projections_dir,
                lake.gold_projections_dir,
                lake.gold_projections_backup_dir,
                lambda: lake.save_projections_state(projections_state),
                lambda: lake.save_projections_quality_report(quality_report),
                ProjectionsBuildFailed,
                layer_label="gold/projections",
                state_filename="projections_state.json",
            )
            logger.info("%s published projection tables in %.1fs", run_id, time.monotonic() - build_started)
            return BuildSummary(run_id, row_counts, report, published=True, changes=table_changes)
        finally:
            shutil.rmtree(run_staging_dir, ignore_errors=True)


def verify_projection_tables(lake: LakeStore, *, deep: bool = False, snapshot: bool = False) -> tuple[int, list[str]]:
    """Verify published `data/gold/projections/` tables against `projections_state.json`, `data/gold/features/`, and checks."""
    projections_state = lake.load_projections_state()
    checked_files, errors = verify_layer_files(
        lake,
        PROJECTION_TABLE_SPECS,
        lake.gold_projections_dir,
        projections_state,
        deep=deep,
        build_command="gold build projections",
        layer_label="gold/projections",
        state_filename="projections_state.json",
    )
    if errors or projections_state is None:
        return checked_files, errors

    connection = open_utc_duckdb()
    try:
        errors = verify_layer_rows(
            connection,
            PROJECTION_TABLE_SPECS,
            lake.gold_projections_dir,
            projections_state,
            "gold build projections",
            layer_label="gold/projections",
        )
        if errors:
            return checked_files, errors
        changed_features = list_changed_features_inputs(lake, projections_state)
        if changed_features:
            built_from_earlier_features = (
                f"gold/projections was built at {projections_state.built_at} from an earlier gold/features layer"
            )
            return checked_files, [
                f"{built_from_earlier_features}, such as {changed_features[0]}; run gold build projections"
            ]
        if not snapshot and not projections_was_built_by_this_code(projections_state):
            built_by_other_code = (
                f"gold/projections was built at {projections_state.built_at} by other nfl_lake code or DraftKings rules "
                "than this checkout's"
            )
            return checked_files, [f"{built_by_other_code}; run gold build projections"]
        report = run_checks(
            connection,
            build_projection_validation_checks(lake.gold_projections_dir, lake.gold_features_dir, connection),
        )
    finally:
        connection.close()
    return checked_files, [format_check_outcome(outcome) for outcome in report.errors]
