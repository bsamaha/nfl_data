"""Build strictly point-in-time, walk-forward DraftKings Classic projections into `data/gold/projections/`."""

from __future__ import annotations

import contextvars
import dataclasses
import hashlib
import itertools
import logging
import math
import shutil
import time
import uuid
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb
import numpy as np
import polars as pl

from nfl_lake.platform import layer
from nfl_lake.platform.changes import SAME_FLOAT_TOLERANCE, floats_differ_sql
from nfl_lake.platform.clock import SlateLockCutoff, as_of_polars_expr
from nfl_lake.platform.draftkings import DEFAULT_DRAFTKINGS_PATH
from nfl_lake.platform.sql import (
    ExecutionBudget,
    open_utc_duckdb,
    quote_name,
    resolve_execution_budget,
    resolve_max_threads,
    split_names,
    sql_path,
    use_execution_budget,
)
from nfl_lake.platform.store import (
    LakeStore,
    ProjectionsState,
    compute_file_sha256,
    format_utc_iso,
    hash_projections_code,
    list_changed_extra_inputs,
    list_changed_features_inputs,
    recover_interrupted_layer_publish,
    utc_now,
)
from nfl_lake.silver.nfl.checks import CheckOutcome, CheckSeverity, DataCheck, parquet_column_types
from nfl_lake.silver.nfl.core import BuildFailed, BuildSummary, TableSpec, finalize_layer_build

logger = logging.getLogger("nfl_lake")

MODEL_ID = "classic_walk_forward_ridge_v1"
PROJECTION_MIN_SEASON = 2018
_SKILL_POSITIONS = ("QB", "RB", "WR", "TE")
_FEATURES_TABLES_READ = ("team_game_features", "player_game_features")
_RECONCILE_WEIGHT = 0.60
_QB_RECONCILE_SCALE = 0.25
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
_CONSERVATION_MEAN_MIN = 0.96
_CONSERVATION_MEAN_MAX = 1.04
_CONSERVATION_MAX_OUTSIDE_SHARE = 0.015
_MAX_MEAN_CALIBRATION_BIAS = 0.35
_MAX_RELEVANT_MEAN_CALIBRATION_BIAS = 0.50
_SQRT_HALF_PI = math.sqrt(math.pi / 2.0)
_SKILL_QUANTILE_BIN_EDGES = np.array([2.0, 5.0, 10.0, 15.0, 20.0], dtype=np.float64)
_DST_QUANTILE_BIN_EDGES = np.array([5.5, 7.0, 8.5], dtype=np.float64)
_MIN_QUANTILE_BIN_RESIDUALS = 60
_QUANTILE_LEVELS = (0.10, 0.25, 0.50, 0.75, 0.90, 0.95)
_QUANTILE_SUFFIXES = ("p10", "p25", "p50", "p75", "p90", "p95")
_FALLBACK_Z = np.array([-1.282, -1.0, -0.5, 0.0, 0.674, 1.282, 1.645], dtype=np.float64)
_UNSET_TIMESTAMP_US = np.iinfo(np.int64).min
_EPOCH_UTC = datetime(1970, 1, 1, tzinfo=UTC)

_STAGE2_COMMON_COLUMNS = split_names(
    "draftkings_offense_points_ewma draftkings_offense_points_l8 draftkings_offense_points_l3 "
    "draftkings_offense_points_season draftkings_offense_points_standard_deviation_l8 draftkings_offense_points_max_l8 "
    "expected_total_fantasy_points_l8 expected_total_fantasy_points_l3 expected_total_touchdown_l8 "
    "expected_receptions_l8 fantasy_points_over_expected_l8 offense_snap_share_ewma offense_snap_share_l8 "
    "offense_snap_share_l3 offense_snaps_ewma team_vacated_target_share_l4 team_vacated_air_yards_share_l4 "
    "team_vacated_carry_share_l4 same_position_vacated_snap_share_l4 team_redzone_opportunity_share_l8 "
    "redzone_targets_l8 inside_10_targets_l8 redzone_carries_l8 goalline_carries_l8 team_implied_total "
    "opponent_implied_total total_line favored_by team_vig_free_win_probability team_rest_days rest_days_advantage "
    "projected_qb_pass_epa_per_dropback_l8 team_off_plays_per_game_l8 team_off_neutral_pass_rate_l8 "
    "team_off_pass_epa_per_dropback_l8 opponent_def_epa_per_play_allowed_l8 "
    "opponent_def_pass_epa_allowed_per_dropback_l8 opponent_def_rush_epa_allowed_per_carry_l8 "
    "opponent_def_sack_rate_forced_l8 opponent_def_same_position_draftkings_points_allowed_per_game_l8 "
    "opponent_def_rb_rushing_yards_allowed_per_game_l8 age_years seasons_since_rookie"
)
_RECEIVER_EXTRA = split_names(
    "targets_ewma targets_l8 receiving_target_share_ewma receiving_target_share_l8 receptions_ewma "
    "receiving_yards_ewma receiving_tds_ewma catch_rate_l8 yards_per_target_l8 air_yards_share_ewma "
    "weighted_opportunity_rating_ewma weighted_opportunity_rating_l8 receiving_epa_per_target_l8 "
    "hit_100_receiving_yards_rate_l16 opponent_def_same_position_targets_allowed_per_game_l8 "
    "ngs_receiving_separation_yards_l8 ngs_yards_after_catch_over_expected_l8 pfr_receiving_drop_rate_l8"
)
_STAGE2_EXTRA_BY_POSITION = {
    "QB": split_names(
        "pass_attempts_ewma pass_attempts_l8 passing_yards_ewma passing_yards_l8 passing_tds_ewma passing_tds_l8 "
        "passing_interceptions_l8 passing_epa_per_dropback_l8 completion_rate_over_expected_l8 yards_per_attempt_l8 "
        "carries_ewma rushing_yards_ewma rushing_tds_ewma redzone_pass_attempts_l8 inside_10_pass_attempts_l8 "
        "hit_300_passing_yards_rate_l16 ngs_passing_aggressiveness_l8 pfr_passing_pressure_rate_l8"
    ),
    "RB": split_names(
        "carries_ewma carries_l8 team_carry_share_ewma team_carry_share_l8 rushing_yards_ewma rushing_tds_ewma "
        "yards_per_carry_l8 rushing_epa_per_carry_l8 targets_ewma receiving_target_share_ewma receptions_ewma "
        "receiving_yards_ewma hit_100_rushing_yards_rate_l16 opponent_def_same_position_targets_allowed_per_game_l8 "
        "ngs_rushing_yards_over_expected_per_carry_l8 pfr_rushing_yards_after_contact_per_carry_l8"
    ),
    "WR": _RECEIVER_EXTRA,
    "TE": _RECEIVER_EXTRA,
}
_DST_RAW_COLUMNS = split_names(
    "opponent_implied_total team_implied_total favored_by total_line team_vig_free_win_probability team_rest_days "
    "opponent_rest_days rest_days_advantage def_draftkings_dst_points_per_game_l3 "
    "def_draftkings_dst_points_per_game_l8 def_draftkings_dst_points_per_game_season "
    "def_points_allowed_excluding_offense_per_game_l8 def_sacks_per_game_l8 def_sack_rate_forced_l8 "
    "def_interceptions_per_game_l8 def_fumble_recoveries_per_game_l8 def_takeaways_per_game_l8 "
    "def_td_and_safety_events_per_game_l16 def_epa_per_play_allowed_l8 def_pass_epa_allowed_per_dropback_l8 "
    "def_rush_epa_allowed_per_carry_l8 def_redzone_td_rate_allowed_l8 opponent_off_dropbacks_per_game_l8 "
    "opponent_off_sack_rate_suffered_l8 opponent_off_interception_rate_thrown_l8 opponent_off_turnovers_per_game_l8 "
    "opponent_projected_qb_sack_rate_l8 opponent_projected_qb_interception_rate_l8"
)
_PLAYER_FEATURE_COLUMNS = tuple(
    dict.fromkeys(
        (
            *split_names(
                "game_id gsis_id full_name season week game_type kickoff_utc team opponent is_played classic_position "
                "on_active_roster report_status practice_status is_resting_veteran injury_report_has_game_statuses "
                "depth_source_kind position_order_rank is_listed_starter is_projected_starting_qb "
                "higher_ranked_teammate_out_or_doubtful consecutive_team_games_missed prior_offense_games_l3 "
                "prior_offense_games_l8 prior_candidate_played_offense_rate_l8 offense_snap_share_l1 draft_round "
                "is_designated_home is_neutral_site is_division_game roof_type is_projected_qb_change "
                "prior_games_with_expected_fantasy_points_l8 realized_played_offense_snap realized_draftkings_offense_points"
            ),
            *_STAGE2_COMMON_COLUMNS,
            *(c for cols in _STAGE2_EXTRA_BY_POSITION.values() for c in cols),
        )
    )
)
_TEAM_FEATURE_COLUMNS = tuple(
    dict.fromkeys(
        (
            *split_names(
                "game_id team opponent season week game_type kickoff_utc is_played injury_report_has_game_statuses "
                "is_designated_home is_neutral_site is_division_game roof_type opponent_is_projected_qb_change "
                "realized_draftkings_dst_points"
            ),
            *_DST_RAW_COLUMNS,
        )
    )
)

ProjectionModelRunner = Callable[[Path, Path, str, str], dict[str, int]]


class ProjectionsBuildFailed(BuildFailed):
    layer = "gold/projections"


def _col_float(df: pl.DataFrame, name: str, fill: float | None = None) -> np.ndarray:
    arr = df[name].to_numpy().astype(np.float64, copy=False)
    return np.where(np.isnan(arr), fill, arr) if fill is not None else arr


def _col_bool(df: pl.DataFrame, name: str) -> np.ndarray:
    return df[name].fill_null(False).to_numpy().astype(np.float64)


def _normalize_zero(values: np.ndarray) -> np.ndarray:
    return np.where(values == 0.0, 0.0, values)


def _sigmoid(z: np.ndarray) -> np.ndarray:
    return 1.0 / (1.0 + np.exp(-np.clip(z, -35.0, 35.0)))


def _solve_spd(a: np.ndarray, b: np.ndarray) -> np.ndarray:
    try:
        chol = np.linalg.cholesky(a)
    except np.linalg.LinAlgError:
        return np.linalg.solve(a, b)
    n = len(b)
    z, x = np.empty(n, dtype=np.float64), np.empty(n, dtype=np.float64)
    for i in range(n):
        z[i] = (b[i] - float(chol[i, :i] @ z[:i])) / float(chol[i, i])
    for i in range(n - 1, -1, -1):
        x[i] = (z[i] - float(chol[i + 1 :, i] @ x[i + 1 :])) / float(chol[i, i])
    return x


class ExpandingRidgeFitter:
    """Incremental cumulative sufficient-statistics Ridge fitter with Cholesky solves across expanding cutoffs."""

    def __init__(
        self,
        X: np.ndarray,
        y: np.ndarray,
        *,
        row_seasons: np.ndarray | None = None,
        half_life_seasons: float | None = None,
        std_floor: np.ndarray | None = None,
    ) -> None:
        x_arr = np.asarray(X, dtype=np.float64)
        self._y = np.asarray(y, dtype=np.float64)
        n_rows, n_features = x_arr.shape
        self._n_rows, self._n_features = n_rows, n_features
        valid = ~np.isnan(x_arr)
        if n_rows > 0 and n_features > 0:
            has_any, first_idx = valid.any(axis=0), np.argmax(valid, axis=0)
            self._x0 = np.where(has_any, x_arr[first_idx, np.arange(n_features)], 0.0)
        else:
            self._x0 = np.zeros(n_features, dtype=np.float64)
        self._z = np.where(valid, x_arr - self._x0, 0.0)
        self._u = (~valid).astype(np.float64)
        self._std_floor = None if std_floor is None else np.asarray(std_floor, dtype=np.float64)
        if row_seasons is not None and half_life_seasons is not None:
            self._base_season, self._half_life = float(PROJECTION_MIN_SEASON), float(half_life_seasons)
            self._base_weights: np.ndarray | None = np.power(
                0.5, (self._base_season - np.asarray(row_seasons, dtype=np.float64)) / self._half_life
            )
        else:
            self._base_season, self._half_life, self._base_weights = 0.0, 0.0, None
        self._reset_state()

    def _reset_state(self) -> None:
        p = self._n_features
        self._cursor, self._any_missing, self._w_sum, self._wy_sum = 0, False, 0.0, 0.0
        self._valid_count = np.zeros(p, dtype=np.int64)
        self._valid_sum, self._zw, self._uw, self._zy, self._uy = (np.zeros(p, dtype=np.float64) for _ in range(5))
        self._gram_zz, self._cross_zu, self._miss_uu = (np.zeros((p, p), dtype=np.float64) for _ in range(3))

    def _advance_to(self, end: int) -> None:
        if end < self._cursor:
            self._reset_state()
        if end == self._cursor:
            return
        start = self._cursor
        z_new, u_new, y_new = self._z[start:end], self._u[start:end], self._y[start:end]
        has_missing = bool(np.any(u_new))
        if has_missing:
            self._any_missing = True
            self._valid_count += (end - start) - u_new.sum(axis=0).astype(np.int64)
        else:
            self._valid_count += end - start
        self._valid_sum += z_new.sum(axis=0)

        if self._base_weights is None:
            self._w_sum, self._wy_sum = float(end), self._wy_sum + float(y_new.sum())
            self._gram_zz += z_new.T @ z_new
            self._zy += z_new.T @ y_new
            if has_missing:
                self._cross_zu += z_new.T @ u_new
                self._miss_uu += u_new.T @ u_new
                self._uy += u_new.T @ y_new
        else:
            w_new = self._base_weights[start:end]
            wy_new, zw_new = w_new * y_new, z_new.T * w_new
            self._w_sum += float(w_new.sum())
            self._wy_sum += float(wy_new.sum())
            self._zw += zw_new.sum(axis=1)
            self._gram_zz += zw_new @ z_new
            self._zy += z_new.T @ wy_new
            if has_missing:
                uw_new = u_new.T * w_new
                self._uw += uw_new.sum(axis=1)
                self._cross_zu += zw_new @ u_new
                self._miss_uu += uw_new @ u_new
                self._uy += u_new.T @ wy_new
        self._cursor = end

    def fit_prefix(
        self,
        end: int,
        *,
        l2_per_row: float,
        min_l2: float,
        target_season: float | None = None,
        compute_train_pred: bool = True,
    ) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
        self._advance_to(end)
        p = self._n_features
        has_valid = self._valid_count > 0
        d_hat = np.where(has_valid, self._valid_sum / np.maximum(self._valid_count, 1), 0.0)
        col_means = np.where(has_valid, self._x0 + d_hat, 0.0)

        if self._base_weights is not None:
            if target_season is None:
                raise ValueError("target_season is required when row_seasons weighting is enabled")
            alpha = 0.5 ** ((float(target_season) - self._base_season) / self._half_life)
            sw = alpha * self._w_sum
            mu_hat = np.where(has_valid, (self._zw + d_hat * self._uw) / self._w_sum, 0.0)
        else:
            alpha, sw, mu_hat = 1.0, float(end), d_hat

        l2 = max(min_l2, l2_per_row * sw)
        if self._any_missing:
            xtx_raw = (
                self._gram_zz
                + self._cross_zu * d_hat[None, :]
                + self._cross_zu.T * d_hat[:, None]
                + self._miss_uu * np.outer(d_hat, d_hat)
            )
            rhs_raw = self._zy + d_hat * self._uy
        else:
            xtx_raw, rhs_raw = self._gram_zz, self._zy
        if alpha != 1.0:
            xtx_raw, rhs_raw = alpha * xtx_raw, alpha * rhs_raw

        centered_gram = 0.5 * ((xtx_raw - sw * np.outer(mu_hat, mu_hat)) + (xtx_raw - sw * np.outer(mu_hat, mu_hat)).T)
        centered_rhs = rhs_raw - mu_hat * (alpha * self._wy_sum)
        std = np.sqrt(np.maximum(0.0, np.diag(centered_gram) / sw))
        sigma = np.where(std > 1e-8, np.maximum(std, self._std_floor) if self._std_floor is not None else std, 1.0)

        a_mat = centered_gram / np.outer(sigma, sigma)
        a_mat[np.diag_indices(p)] += l2
        w_slope = _solve_spd(a_mat, centered_rhs / sigma)
        w_intercept = (alpha * self._wy_sum) / (sw + 1e-6)
        w = np.empty(p + 1, dtype=np.float64)
        w[0], w[1:] = w_intercept, w_slope
        mean = np.where(has_valid, self._x0 + mu_hat, 0.0)

        if compute_train_pred:
            beta = w_slope / sigma
            raw_tr = (w_intercept - float(np.dot(mu_hat, beta))) + self._z[:end] @ beta
            if self._any_missing:
                raw_tr = raw_tr + self._u[:end] @ (d_hat * beta)
        else:
            raw_tr = np.empty(0, dtype=np.float64)
        return w, mean, sigma, raw_tr, col_means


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
    mean, std_raw = X.mean(axis=0), X.std(axis=0)
    std = np.where(std_raw > 1e-8, np.maximum(std_raw, std_floor) if std_floor is not None else std_raw, 1.0)
    Xd = np.empty((n, p + 1), dtype=np.float64)
    Xd[:, 0] = 1.0
    np.divide(X - mean, std, out=Xd[:, 1:])

    reg = np.full(p + 1, l2, dtype=np.float64)
    reg[0] = 1e-6

    def _loss_and_z(wv: np.ndarray) -> tuple[float, np.ndarray]:
        z = Xd @ wv
        return float(np.sum(np.logaddexp(0.0, z) - y * z) + 0.5 * np.dot(reg * wv, wv)), z

    w = np.zeros(p + 1, dtype=np.float64)
    p0 = float(np.clip(y.mean(), 1e-4, 1.0 - 1e-4))
    w[0] = math.log(p0 / (1.0 - p0))
    cur_loss, cur_z = _loss_and_z(w)
    if w_init is not None and w_init.shape == (p + 1,):
        init_loss, init_z = _loss_and_z(w_init)
        if init_loss < cur_loss:
            w, cur_loss, cur_z = w_init.copy(), init_loss, init_z
    diag_idx = np.diag_indices(p + 1)
    for _ in range(max_iter):
        prob = _sigmoid(cur_z)
        wt = np.maximum(prob * (1.0 - prob), 1e-6)
        grad = Xd.T @ (prob - y) + reg * w
        hess = (Xd.T * wt) @ Xd
        hess[diag_idx] += reg
        step = _solve_spd(hess, grad)
        slope = float(np.dot(grad, step))
        if slope <= 1e-12:
            break
        alpha = 1.0
        while alpha > 1e-6:
            w_new = w - alpha * step
            new_loss, new_z = _loss_and_z(w_new)
            if new_loss <= cur_loss - 1e-4 * alpha * slope:
                w, cur_loss, cur_z = w_new, new_loss, new_z
                break
            alpha *= 0.5
        if float(np.max(np.abs(alpha * step))) < 1e-7:
            break
    return w, mean, std


def _predict_linear(X: np.ndarray, w: np.ndarray, mean: np.ndarray, std: np.ndarray) -> np.ndarray:
    return w[0] + ((X - mean) / std) @ w[1:]


def _quantile_sorted_linear(sorted_vals: np.ndarray, q: float | np.ndarray) -> float | np.ndarray:
    n = len(sorted_vals)
    if n == 1:
        return float(sorted_vals[0]) if np.ndim(q) == 0 else np.full_like(q, sorted_vals[0], dtype=np.float64)
    if np.ndim(q) == 0:
        v = (n - 1) * float(q)
        lo = min(math.floor(v), n - 1)
        t = v - lo
        a, b = float(sorted_vals[lo]), float(sorted_vals[min(lo + 1, n - 1)])
        return b - (b - a) * (1.0 - t) if t >= 0.5 else a + (b - a) * t
    v = (n - 1) * q
    lo = np.minimum(np.floor(v).astype(np.intp), n - 1)
    hi = np.minimum(lo + 1, n - 1)
    t = v - lo
    a, b = sorted_vals[lo], sorted_vals[hi]
    diff = b - a
    out = a + diff * t
    np.subtract(b, diff * (1.0 - t), out=out, where=t >= 0.5)
    return out


def _solve_2x2_ols(x: np.ndarray, y: np.ndarray, reg0: float, reg1: float) -> tuple[float, float] | None:
    x00, x01, x11 = float(len(x)) + reg0, float(x.sum()), float((x * x).sum()) + reg1
    b0, b1 = float(y.sum()), float((x * y).sum())
    det = x00 * x11 - x01 * x01
    return None if det <= 1e-12 else (float((x11 * b0 - x01 * b1) / det), float((x00 * b1 - x01 * b0) / det))


def _fit_scale_and_residuals(
    y: np.ndarray, yhat: np.ndarray, *, min_sigma: float
) -> tuple[float, float, np.ndarray, np.ndarray]:
    abs_res, mu_pos = np.abs(y - yhat), np.maximum(yhat, 0.0)
    coeffs = _solve_2x2_ols(mu_pos, abs_res, 1.0, 10.0)
    if coeffs is None:
        c0, c1 = max(float(abs_res.mean()) * _SQRT_HALF_PI, min_sigma) if len(abs_res) else min_sigma, 0.0
    else:
        c0, c1 = max(coeffs[0], 0.5) * _SQRT_HALF_PI, max(coeffs[1], 0.0) * _SQRT_HALF_PI
    return c0, c1, mu_pos, (y - yhat) / np.maximum(c0 + c1 * mu_pos, min_sigma)


def _select_bin_residual_pool(
    bin_idx: int,
    oos_by_bin: Sequence[np.ndarray],
    fb_by_bin: Sequence[np.ndarray],
    *,
    min_count: int = _MIN_QUANTILE_BIN_RESIDUALS,
) -> np.ndarray:
    n_bins, oos_total = len(oos_by_bin), sum(len(a) for a in oos_by_bin)
    if oos_total >= min_count:
        for r in range(n_bins):
            lo, hi = max(0, bin_idx - r), min(n_bins, bin_idx + r + 1)
            if sum(len(oos_by_bin[b]) for b in range(lo, hi)) >= min_count:
                chunks = [oos_by_bin[b] for b in range(lo, hi) if len(oos_by_bin[b])]
                return np.sort(chunks[0] if len(chunks) == 1 else np.concatenate(chunks))
    if sum(len(a) for a in fb_by_bin) > 0:
        oos_all = [a for a in oos_by_bin if len(a)]
        for r in range(n_bins):
            lo, hi = max(0, bin_idx - r), min(n_bins, bin_idx + r + 1)
            if sum(len(fb_by_bin[b]) for b in range(lo, hi)) >= min_count or r == n_bins - 1:
                chunks = [fb_by_bin[b] for b in range(lo, hi) if len(fb_by_bin[b])] + oos_all
                return np.sort(chunks[0] if len(chunks) == 1 else np.concatenate(chunks))
    nonempty = [a for a in (oos_by_bin if oos_total > 0 else fb_by_bin) if len(a)]
    return np.sort(np.concatenate(nonempty)) if nonempty else np.empty(0, dtype=np.float64)


def _compute_binned_quantiles(
    mu: np.ndarray,
    sigma: np.ndarray,
    bin_edges: np.ndarray,
    oos_by_bin: Sequence[np.ndarray],
    fb_mu: np.ndarray,
    fb_z: np.ndarray,
    *,
    play_prob: np.ndarray | None = None,
) -> np.ndarray:
    n_bins = len(bin_edges) + 1
    fb_bins, te_bins = np.digitize(fb_mu, bin_edges), np.digitize(mu, bin_edges)
    fb_by_bin = [fb_z[fb_bins == b] for b in range(n_bins)]
    bin_pools = {int(b): _select_bin_residual_pool(int(b), oos_by_bin, fb_by_bin) for b in np.unique(te_bins)}
    q_mat = np.zeros((len(mu), len(_QUANTILE_LEVELS)), dtype=np.float64)
    for q_i, tau in enumerate(_QUANTILE_LEVELS):
        if play_prob is None:
            for b, pool in bin_pools.items():
                bm = te_bins == b
                q_mat[bm, q_i] = mu[bm] + sigma[bm] * float(_quantile_sorted_linear(pool, tau))
        else:
            active_q = play_prob > (1.0 - tau) + 1e-9
            if np.any(active_q):
                tc = np.clip(1.0 - (1.0 - tau) / play_prob[active_q], 1e-4, 1.0 - 1e-4)
                active_bins, q_active = te_bins[active_q], np.zeros(int(active_q.sum()), dtype=np.float64)
                mu_a, sg_a = mu[active_q], sigma[active_q]
                for b in np.unique(active_bins):
                    bm = active_bins == b
                    q_active[bm] = np.maximum(
                        0.0, mu_a[bm] + sg_a[bm] * _quantile_sorted_linear(bin_pools[int(b)], tc[bm])
                    )
                q_mat[active_q, q_i] = q_active
    np.maximum.accumulate(q_mat, axis=1, out=q_mat)
    return q_mat


def _append_oos_bins(oos_by_bin: list[np.ndarray], bin_edges: np.ndarray, mu: np.ndarray, z: np.ndarray) -> None:
    new_bins = np.digitize(mu, bin_edges)
    for b in np.unique(new_bins):
        oos_by_bin[int(b)] = np.concatenate([oos_by_bin[int(b)], z[new_bins == b]])


def _resolve_pregame_roster_path(features_dir: Path) -> Path | None:
    return next(
        (
            p / "silver" / "dfs" / "dfs_pregame_roster.parquet"
            for p in (features_dir.parents[1], *features_dir.parents[2:3])
            if (p / "silver" / "dfs" / "dfs_pregame_roster.parquet").is_file()
        ),
        None,
    )


def _load_pregame_roster_flags(
    pregame_roster_path: Path | None, game_ids: np.ndarray, gsis_ids: np.ndarray, max_kickoff_utc: datetime
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    zeros = np.zeros(len(game_ids), dtype=np.float64)
    if pregame_roster_path is None or not pregame_roster_path.is_file():
        return zeros, zeros.copy(), zeros.copy()
    roster_schema = set(pl.read_parquet_schema(pregame_roster_path))
    read_cols = ["game_id", "gsis_id", "active_status", "is_starter", "kickoff_utc", "known_at_main_lock"] + (
        ["slate_id"] if "slate_id" in roster_schema else []
    )
    ko_cutoff = as_of_polars_expr(
        SlateLockCutoff(max_kickoff_utc, enforce_per_game_kickoff=False), timestamp_col="kickoff_utc", kickoff_col=None
    )
    ros_df = pl.read_parquet(pregame_roster_path, columns=read_cols).filter(
        pl.col("gsis_id").is_not_null() & pl.col("known_at_main_lock").fill_null(False) & ko_cutoff
    )
    slate_path = pregame_roster_path.parent / "dfs_slate.parquet"
    if "slate_id" in roster_schema and slate_path.is_file():
        slate_cols = [c for c in ("slate_id", "format", "is_main") if c in set(pl.read_parquet_schema(slate_path))]
        if {"slate_id", "is_main"}.issubset(slate_cols):
            main_expr = pl.col("is_main").fill_null(False) & (
                pl.col("format") == "classic" if "format" in slate_cols else True
            )
            ros_df = ros_df.join(
                pl.read_parquet(slate_path, columns=slate_cols).filter(main_expr).select("slate_id").unique(),
                on="slate_id",
                how="inner",
            )
    ros_df = ros_df.group_by(["game_id", "gsis_id"]).agg(
        (pl.col("active_status") == "Active").any().alias("_pg_active"),
        (pl.col("active_status") == "Inactive").any().alias("_pg_inactive"),
        pl.col("is_starter").fill_null(False).any().alias("_pg_starter"),
    )
    if ros_df.is_empty():
        return zeros, zeros.copy(), zeros.copy()
    key_df = pl.DataFrame({"game_id": game_ids, "gsis_id": gsis_ids}).join(
        ros_df, on=["game_id", "gsis_id"], how="left"
    )
    return tuple(
        key_df[c].fill_null(False).to_numpy().astype(np.float64) for c in ("_pg_active", "_pg_inactive", "_pg_starter")
    )  # type: ignore[return-value]


_INJURY_MASKED_KEYS = ("is_doubtful", "is_quest", "is_dnp", "is_lp", "is_resting", "has_rep_status", "higher_out")
_STAGE1_SPEC = (
    "is_doubtful is_quest is_dnp is_lp is_resting has_rep_status has_chart inv_rank is_r1 is_r2 is_r3 "
    "is_starter is_proj_qb is_qb_change is_week1 is_early_weeks is_late_reg is_postseason higher_out "
    "missed zero_missed prior_g8_frac prior_g3_frac no_prior play_rate snap_ewma snap_l1 snap_l8 dk_ewma "
    "vac_snap vac_tgt vac_car draft_inv is_rookie "
    "is_starter*is_quest is_starter*is_doubtful is_starter*is_dnp is_quest*is_dnp is_quest*is_lp "
    "is_starter*is_quest*is_dnp is_starter*is_quest*is_lp is_proj_qb*is_doubtful is_proj_qb*is_quest "
    "is_proj_qb*is_qb_change is_qb_change*no_prior is_starter*is_week1 is_starter*is_late_reg "
    "is_proj_qb*is_late_reg no_prior*is_starter snap_ewma*zero_missed"
)
_BASE_INDICATOR_SPEC = (
    "is_doubtful is_quest is_dnp is_lp is_resting has_chart inv_rank is_r1 is_r2 is_r3 is_starter "
    "is_proj_qb is_week1 is_early_weeks is_late_reg is_postseason higher_out missed prior_g8_frac "
    "no_prior play_rate draft_inv is_rookie is_home is_neutral is_div is_dome is_outdoors is_qb_change "
    "has_ep_prior is_starter*is_quest is_quest*is_dnp is_quest*is_lp is_proj_qb*is_qb_change "
    "is_qb_change*no_prior is_starter*is_week1 is_proj_qb*is_week1 is_starter*is_late_reg "
    "is_proj_qb*is_late_reg is_proj_qb*imp_filled is_proj_qb*no_prior is_starter*imp_filled "
    "is_starter*no_prior snap_ewma*imp_filled carry_sh*imp_filled tgt_sh*imp_filled wopr_e*imp_filled "
    "is_starter*vac_snap is_starter*vac_tgt is_starter*vac_car higher_out*is_r2"
)


def _build_feature_matrix(features: dict[str, np.ndarray], spec: str, *trailing: np.ndarray) -> np.ndarray:
    cols: list[np.ndarray] = []
    for item in spec.split():
        parts = item.split("*")
        val = features[parts[0]]
        for key in parts[1:]:
            val = val * features[key]
        cols.append(val)
    return np.column_stack([*cols, *trailing])


def _fill_as_of_dt(
    out_us: np.ndarray,
    indices: np.ndarray,
    ko_us: np.ndarray,
    played: np.ndarray,
    week_as_of_us: int,
    build_as_of_us: int,
) -> None:
    ko, unplayed = ko_us[indices], ~played[indices]
    out_us[indices] = np.where(
        unplayed & (ko > build_as_of_us),
        build_as_of_us,
        np.where(unplayed & (week_as_of_us >= ko), ko - 1_000_000, week_as_of_us),
    )


def _group_indices_by_season_week(
    indices: np.ndarray, seasons: np.ndarray, weeks: np.ndarray
) -> tuple[list[tuple[int, int]], dict[tuple[int, int], np.ndarray]]:
    if len(indices) == 0:
        return [], {}
    s_sub, w_sub = seasons[indices], weeks[indices]
    order = np.lexsort((indices, w_sub, s_sub))
    sorted_idx, s_sorted, w_sorted = indices[order], s_sub[order], w_sub[order]
    splits = np.flatnonzero((s_sorted[1:] != s_sorted[:-1]) | (w_sorted[1:] != w_sorted[:-1])) + 1
    starts = np.concatenate((np.array([0], dtype=np.intp), splits))
    ends = np.concatenate((splits, np.array([len(sorted_idx)], dtype=np.intp)))
    keys = [(int(s_sorted[st]), int(w_sorted[st])) for st, en in zip(starts, ends, strict=True)]
    return keys, {key: sorted_idx[st:en] for key, st, en in zip(keys, starts, ends, strict=True)}


def _as_of_series(as_of_us: np.ndarray, out_idx: np.ndarray) -> pl.Series:
    vals = as_of_us[out_idx]
    if np.any(vals == _UNSET_TIMESTAMP_US):
        return pl.Series([None if v == _UNSET_TIMESTAMP_US else int(v) for v in vals], dtype=pl.Int64).cast(
            pl.Datetime("us", "UTC")
        )
    return pl.Series(vals, dtype=pl.Int64).cast(pl.Datetime("us", "UTC"))


def _reconcile_team_points(
    raw_pts: np.ndarray, is_qb: np.ndarray, target_skill: float
) -> tuple[np.ndarray, np.ndarray, float]:
    raw_sum = float(raw_pts.sum())
    if not math.isnan(target_skill) and raw_sum > 1e-6:
        reconciled_sum = (1.0 - _RECONCILE_WEIGHT) * raw_sum + _RECONCILE_WEIGHT * target_skill
        base_factor = max(_RECONCILE_MIN_FACTOR, min(_RECONCILE_MAX_FACTOR, reconciled_sum / raw_sum))
    else:
        base_factor = 1.0
    row_factors = np.where(is_qb, 1.0 + _QB_RECONCILE_SCALE * (base_factor - 1.0), base_factor)
    return row_factors, raw_pts * row_factors, raw_sum


_OUT_DTYPES: dict[str, pl.DataType] = {
    "s": pl.String,
    "i": pl.Int32,
    "f": pl.Float64,
    "b": pl.Boolean,
    "t": pl.Datetime("us", "UTC"),
}


def _out_schema(spec: str) -> tuple[tuple[str, pl.DataType], ...]:
    return tuple((c, _OUT_DTYPES[t]) for c, t in (tok.split(":") for tok in spec.split()))


def _run_walk_forward_frames(
    pf_df: pl.DataFrame,
    tf_df: pl.DataFrame,
    staged_projections_dir: Path,
    projection_run_id: str,
    model_id: str = MODEL_ID,
    *,
    live_as_of_utc: datetime | None = None,
    metrics_out: dict[str, float] | None = None,
    pregame_roster_path: Path | None = None,
    budget: ExecutionBudget | None = None,
) -> dict[str, int]:
    staged_projections_dir.mkdir(parents=True, exist_ok=True)
    n_p, n_t = len(pf_df), len(tf_df)

    p_season, p_week = pf_df["season"].to_numpy(), pf_df["week"].to_numpy()
    p_gtype = pf_df["game_type"].fill_null("REG").to_numpy()
    p_ko_us = pf_df["kickoff_utc"].dt.epoch("us").to_numpy()
    p_played = pf_df["is_played"].fill_null(False).to_numpy()
    p_pos = pf_df["classic_position"].to_numpy()
    p_active = pf_df["on_active_roster"].fill_null(False).to_numpy()
    p_rep, p_prac = pf_df["report_status"].fill_null("").to_numpy(), pf_df["practice_status"].fill_null("").to_numpy()
    p_roof = pf_df["roof_type"].fill_null("").to_numpy()
    p_has_final_inj = pf_df["injury_report_has_game_statuses"].fill_null(False).to_numpy()
    p_snapped = pf_df["realized_played_offense_snap"].fill_null(False).to_numpy().astype(np.float64)
    p_y = _col_float(pf_df, "realized_draftkings_offense_points", 0.0)
    p_game, p_gsis, p_team = pf_df["game_id"].to_numpy(), pf_df["gsis_id"].to_numpy(), pf_df["team"].to_numpy()
    p_imp = _col_float(pf_df, "team_implied_total")
    max_ko_dt = pf_df["kickoff_utc"].max()
    pg_active_lock, pg_inactive_lock, pg_starter_lock = (
        _load_pregame_roster_flags(pregame_roster_path, p_game, p_gsis, max_ko_dt)
        if max_ko_dt is not None
        else (np.zeros(n_p, dtype=np.float64), np.zeros(n_p, dtype=np.float64), np.zeros(n_p, dtype=np.float64))
    )
    p_eligible = p_active & (p_rep != "Out") & (pg_inactive_lock < 0.5)

    rank = _col_float(pf_df, "position_order_rank", 10.0)
    missed = np.minimum(_col_float(pf_df, "consecutive_team_games_missed", 0.0), 8.0)
    prior_g8, prior_g3 = (
        _col_float(pf_df, "prior_offense_games_l8", 0.0),
        _col_float(pf_df, "prior_offense_games_l3", 0.0),
    )
    dk_l8 = _col_float(pf_df, "draftkings_offense_points_l8", 0.0)
    is_snapshot = (pf_df["depth_source_kind"].fill_null("").to_numpy() == "snapshot").astype(np.float64)
    feat: dict[str, np.ndarray] = {
        **{
            k: _col_bool(pf_df, col)
            for k, col in (
                ("is_resting", "is_resting_veteran"),
                ("has_rep_status", "injury_report_has_game_statuses"),
                ("is_starter", "is_listed_starter"),
                ("is_proj_qb", "is_projected_starting_qb"),
                ("higher_out", "higher_ranked_teammate_out_or_doubtful"),
                ("is_qb_change", "is_projected_qb_change"),
                ("is_home", "is_designated_home"),
                ("is_neutral", "is_neutral_site"),
                ("is_div", "is_division_game"),
            )
        },
        **{
            k: _col_float(pf_df, col, 0.0)
            for k, col in (
                ("snap_ewma", "offense_snap_share_ewma"),
                ("snap_l1", "offense_snap_share_l1"),
                ("snap_l8", "offense_snap_share_l8"),
                ("dk_ewma", "draftkings_offense_points_ewma"),
                ("vac_snap", "same_position_vacated_snap_share_l4"),
                ("vac_tgt", "team_vacated_target_share_l4"),
                ("vac_car", "team_vacated_carry_share_l4"),
                ("carry_sh", "team_carry_share_ewma"),
                ("tgt_sh", "receiving_target_share_ewma"),
                ("wopr_e", "weighted_opportunity_rating_ewma"),
            )
        },
        "is_doubtful": (p_rep == "Doubtful").astype(np.float64),
        "is_quest": (p_rep == "Questionable").astype(np.float64),
        "is_dnp": (p_prac == "Did Not Participate In Practice").astype(np.float64),
        "is_lp": (p_prac == "Limited Participation in Practice").astype(np.float64),
        "has_chart": pf_df["depth_source_kind"].is_not_null().to_numpy().astype(np.float64),
        "inv_rank": 1.0 / np.maximum(rank, 1.0),
        "is_r1": (rank == 1.0).astype(np.float64),
        "is_r2": (rank == 2.0).astype(np.float64),
        "is_r3": (rank == 3.0).astype(np.float64),
        "missed": missed,
        "zero_missed": (missed == 0.0).astype(np.float64),
        "prior_g8_frac": prior_g8 / 8.0,
        "prior_g3_frac": prior_g3 / 3.0,
        "no_prior": (prior_g8 == 0.0).astype(np.float64),
        "play_rate": _col_float(pf_df, "prior_candidate_played_offense_rate_l8", 0.5),
        "draft_inv": 1.0 / np.maximum(_col_float(pf_df, "draft_round", 8.0), 1.0),
        "is_rookie": (_col_float(pf_df, "seasons_since_rookie", 3.0) == 0.0).astype(np.float64),
        "is_week1": ((p_week == 1) & (p_gtype == "REG")).astype(np.float64),
        "is_early_weeks": ((p_week <= 3) & (p_gtype == "REG")).astype(np.float64),
        "is_late_reg": ((p_week >= 17) & (p_gtype == "REG")).astype(np.float64),
        "is_postseason": (p_gtype != "REG").astype(np.float64),
        "imp_filled": np.where(np.isnan(p_imp), 22.5, p_imp),
        "is_dome": (p_roof == "dome").astype(np.float64),
        "is_outdoors": (p_roof == "outdoors").astype(np.float64),
        "has_ep_prior": (_col_float(pf_df, "prior_games_with_expected_fantasy_points_l8", 0.0) > 0.0).astype(
            np.float64
        ),
    }

    snapshot_features = np.column_stack(
        [is_snapshot, is_snapshot * feat["is_proj_qb"], is_snapshot * feat["is_starter"]]
    )
    pregame_regime_features = np.column_stack(
        [
            pg_active_lock * feat["no_prior"],
            pg_active_lock * feat["is_quest"],
            pg_starter_lock * feat["is_quest"],
            pg_active_lock * feat["is_doubtful"],
        ]
    )
    regime_features = np.column_stack([snapshot_features, pregame_regime_features])
    n_regime_cols, n_snapshot_cols = regime_features.shape[1], snapshot_features.shape[1]

    X_stage1 = _build_feature_matrix(feat, _STAGE1_SPEC, regime_features)
    stage1_std_floor = np.concatenate(
        [np.zeros(X_stage1.shape[1] - n_regime_cols), np.full(n_regime_cols, _REGIME_STD_FLOOR)]
    )
    base_indicators = _build_feature_matrix(feat, _BASE_INDICATOR_SPEC)

    X_stage1_masked: np.ndarray | None = None
    base_indicators_masked: np.ndarray | None = None
    if metrics_out is not None:
        zeros_p = np.zeros(n_p, dtype=np.float64)
        feat_masked = {**feat, **dict.fromkeys(_INJURY_MASKED_KEYS, zeros_p)}
        X_stage1_masked = _build_feature_matrix(
            feat_masked, _STAGE1_SPEC, np.column_stack([snapshot_features, np.zeros_like(pregame_regime_features)])
        )
        base_indicators_masked = _build_feature_matrix(feat_masked, _BASE_INDICATOR_SPEC)

    raw_stage2_cols = {
        col: _col_float(pf_df, col)
        for col in dict.fromkeys(
            (*_STAGE2_COMMON_COLUMNS, *(c for cols in _STAGE2_EXTRA_BY_POSITION.values() for c in cols))
        )
    }
    p_local_idx = np.empty(n_p, dtype=np.int64)
    pos_rows_by_pos: dict[str, np.ndarray] = {}
    pos_s1: dict[str, tuple[np.ndarray, np.ndarray, np.ndarray]] = {}
    pos_s2: dict[str, tuple[np.ndarray, np.ndarray, np.ndarray]] = {}
    pos_X2, pos_X2_masked, pos_s2_std_floor = {}, {}, {}
    for pos in _SKILL_POSITIONS:
        pos_rows = np.flatnonzero(p_pos == pos)
        pos_rows_by_pos[pos] = pos_rows
        p_local_idx[pos_rows] = np.arange(len(pos_rows), dtype=np.int64)
        pos_cols = [raw_stage2_cols[c][pos_rows] for c in (*_STAGE2_COMMON_COLUMNS, *_STAGE2_EXTRA_BY_POSITION[pos])]
        pos_snap = snapshot_features[pos_rows]
        X2_sub = np.column_stack([base_indicators[pos_rows], *pos_cols, pos_snap])
        if base_indicators_masked is not None:
            pos_X2_masked[pos] = np.column_stack([base_indicators_masked[pos_rows], *pos_cols, pos_snap])
        s1_local = np.flatnonzero(p_played[pos_rows] & p_eligible[pos_rows])
        s2_local = np.flatnonzero(p_played[pos_rows] & (p_snapped[pos_rows] > 0.5))
        pos_s1[pos] = (p_ko_us[pos_rows[s1_local]], X_stage1[pos_rows[s1_local]], p_snapped[pos_rows[s1_local]])
        pos_s2[pos] = (p_ko_us[pos_rows[s2_local]], X2_sub[s2_local], p_y[pos_rows[s2_local]])
        pos_X2[pos] = X2_sub
        pos_s2_std_floor[pos] = np.concatenate(
            [np.zeros(X2_sub.shape[1] - n_snapshot_cols), np.full(n_snapshot_cols, _REGIME_STD_FLOOR)]
        )

    t_season, t_week = tf_df["season"].to_numpy(), tf_df["week"].to_numpy()
    t_ko_us = tf_df["kickoff_utc"].dt.epoch("us").to_numpy()
    t_played = tf_df["is_played"].fill_null(False).to_numpy()
    t_y = _col_float(tf_df, "realized_draftkings_dst_points", 0.0)
    t_imp = _col_float(tf_df, "team_implied_total")
    t_game, t_team = tf_df["game_id"].to_numpy(), tf_df["team"].to_numpy()
    t_roof = tf_df["roof_type"].fill_null("").to_numpy()
    t_has_final_inj = tf_df["injury_report_has_game_statuses"].fill_null(False).to_numpy()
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
    t_pl_idx = np.flatnonzero(t_played)
    t_pl_ko, t_pl_X, t_pl_y, t_pl_imp = t_ko_us[t_pl_idx], X_dst_all[t_pl_idx], t_y[t_pl_idx], t_imp[t_pl_idx]
    t_pl_season = t_season[t_pl_idx].astype(np.float64)

    team_key_to_idx = {(g, t): i for i, (g, t) in enumerate(zip(t_game, t_team, strict=True))}
    p_team_idx = np.array([team_key_to_idx[(g, t)] for g, t in zip(p_game, p_team, strict=True)], dtype=np.int64)
    team_realized_skill = np.zeros(n_t, dtype=np.float64)
    np.add.at(team_realized_skill, p_team_idx, np.where(p_played, p_y, 0.0))
    t_pl_skill = team_realized_skill[t_pl_idx]

    target_t_mask = (t_season >= PROJECTION_MIN_SEASON) | (~t_played)
    target_p_mask = (p_season >= PROJECTION_MIN_SEASON) | (~p_played)
    target_t_idx, target_p_idx = np.flatnonzero(target_t_mask), np.flatnonzero(target_p_mask)
    sw_pairs, week_t_idx = _group_indices_by_season_week(target_t_idx, t_season, t_week)
    week_min_ko_us = {sw: int(t_ko_us[idx].min()) for sw, idx in week_t_idx.items()}

    week_pos_idx: dict[tuple[int, int, str], np.ndarray] = {}
    for pos in _SKILL_POSITIONS:
        pos_rows = pos_rows_by_pos[pos]
        _, pos_groups = _group_indices_by_season_week(pos_rows[target_p_mask[pos_rows]], p_season, p_week)
        for sw, idx in pos_groups.items():
            week_pos_idx[(sw[0], sw[1], pos)] = idx

    team_p_rows: dict[int, np.ndarray] = {}
    if len(target_p_idx) > 0:
        pt_sub = p_team_idx[target_p_idx]
        pt_order = np.argsort(pt_sub, kind="stable")
        sorted_p, pt_sorted = target_p_idx[pt_order], pt_sub[pt_order]
        pt_splits = np.flatnonzero(pt_sorted[1:] != pt_sorted[:-1]) + 1
        team_p_rows = {
            int(pt_sorted[st]): sorted_p[st:en]
            for st, en in zip(
                np.concatenate(([0], pt_splits)), np.concatenate((pt_splits, [len(sorted_p)])), strict=True
            )
        }

    pred_p_play, pred_cond, pred_pts = np.zeros(n_p), np.zeros(n_p), np.zeros(n_p)
    pred_rec_factor, pred_sd = np.ones(n_p), np.zeros(n_p)
    pred_q = np.zeros((n_p, len(_QUANTILE_LEVELS)))
    pred_p_play_masked = np.zeros(n_p) if metrics_out is not None else None
    pred_cond_masked = np.zeros(n_p) if metrics_out is not None else None
    pred_pts_masked = np.zeros(n_p) if metrics_out is not None else None
    p_as_of_us = np.full(n_p, _UNSET_TIMESTAMP_US, dtype=np.int64)

    team_implied_skill = np.full(n_t, np.nan)
    team_proj_skill, pred_dst, pred_dst_sd = np.zeros(n_t), np.zeros(n_t), np.zeros(n_t)
    team_rec_factor = np.ones(n_t)
    pred_dst_q = np.zeros((n_t, len(_QUANTILE_LEVELS)))
    t_as_of_us = np.full(n_t, _UNSET_TIMESTAMP_US, dtype=np.int64)

    build_as_of = (live_as_of_utc or utc_now()).replace(microsecond=0)
    build_as_of_us = (build_as_of - _EPOCH_UTC) // timedelta(microseconds=1)
    for sw in sw_pairs:
        wk_as_of = week_min_ko_us[sw] - 1_000_000
        _fill_as_of_dt(t_as_of_us, week_t_idx[sw], t_ko_us, t_played, wk_as_of, build_as_of_us)
        for pos in _SKILL_POSITIONS:
            if (te_idx := week_pos_idx.get((sw[0], sw[1], pos))) is not None:
                _fill_as_of_dt(p_as_of_us, te_idx, p_ko_us, p_played, wk_as_of, build_as_of_us)

    def _run_skill_stage12(pos: str) -> dict[tuple[int, int], tuple[float, float, np.ndarray, np.ndarray]]:
        ko1, X1_all, y1_all = pos_s1[pos]
        ko2, X2_tr_all, y2_all = pos_s2[pos]
        X2_sub, X2_sub_m = pos_X2[pos], pos_X2_masked.get(pos)
        s2_fitter = ExpandingRidgeFitter(X2_tr_all, y2_all, std_floor=pos_s2_std_floor[pos])
        last_w1: np.ndarray | None = None
        scales: dict[tuple[int, int], tuple[float, float, np.ndarray, np.ndarray]] = {}
        for sw in sw_pairs:
            if (te_idx := week_pos_idx.get((sw[0], sw[1], pos))) is None:
                continue
            min_ko_us, te_elig, te_loc = week_min_ko_us[sw], p_eligible[te_idx], p_local_idx[te_idx]
            e1 = int(np.searchsorted(ko1, min_ko_us, side="left"))
            if e1 >= _MIN_TRAIN_ROWS and 0.0 < float(y1_all[:e1].mean()) < 1.0:
                w1, m1, s1 = _fit_logistic_ridge(
                    X1_all[:e1],
                    y1_all[:e1],
                    max(1.0, _STAGE1_L2_PER_ROW * e1),
                    w_init=last_w1,
                    std_floor=stage1_std_floor,
                )
                last_w1 = w1
                p_hat = np.where(te_elig, _sigmoid(_predict_linear(X_stage1[te_idx], w1, m1, s1)), 0.0)
                if pred_p_play_masked is not None and X_stage1_masked is not None:
                    pred_p_play_masked[te_idx] = np.clip(
                        np.where(p_active[te_idx], _sigmoid(_predict_linear(X_stage1_masked[te_idx], w1, m1, s1)), 0.0),
                        0.0,
                        1.0,
                    )
            else:
                fb_rate = float(np.clip(float(y1_all[:e1].mean()) if e1 > 0 else 0.70, 0.0, 1.0))
                p_hat = np.where(te_elig, fb_rate, 0.0)
                if pred_p_play_masked is not None:
                    pred_p_play_masked[te_idx] = np.where(p_active[te_idx], fb_rate, 0.0)
            pred_p_play[te_idx] = np.clip(p_hat, 0.0, 1.0)

            e2 = int(np.searchsorted(ko2, min_ko_us, side="left"))
            if e2 >= _MIN_TRAIN_ROWS:
                w2, m2, s2, raw_tr, col_means = s2_fitter.fit_prefix(e2, l2_per_row=_STAGE2_L2_PER_ROW, min_l2=2.0)
                X2_te = np.where(np.isnan(X2_sub[te_loc]), col_means, X2_sub[te_loc])
                mu_te = np.where(te_elig, np.maximum(0.0, _predict_linear(X2_te, w2, m2, s2)), 0.0)
                if pred_cond_masked is not None and X2_sub_m is not None:
                    X2_m = np.where(np.isnan(X2_sub_m[te_loc]), col_means, X2_sub_m[te_loc])
                    pred_cond_masked[te_idx] = np.where(
                        p_active[te_idx], np.maximum(0.0, _predict_linear(X2_m, w2, m2, s2)), 0.0
                    )
                scales[sw] = _fit_scale_and_residuals(y2_all[:e2], np.maximum(0.0, raw_tr), min_sigma=0.75)
            else:
                prior_mean = max(0.0, float(y2_all[:e2].mean())) if e2 > 0 else 6.0
                fb_pts = np.where(prior_g8[te_idx] > 0, np.maximum(0.0, dk_l8[te_idx]), prior_mean)
                mu_te = np.where(te_elig, fb_pts, 0.0)
                if pred_cond_masked is not None:
                    pred_cond_masked[te_idx] = np.where(p_active[te_idx], fb_pts, 0.0)
                scales[sw] = (2.5, 0.35, np.zeros(len(_FALLBACK_Z), dtype=np.float64), _FALLBACK_Z)
            pred_cond[te_idx] = mu_te
        return scales

    def _run_dst_track() -> None:
        oos_dst = [np.empty(0, dtype=np.float64) for _ in range(len(_DST_QUANTILE_BIN_EDGES) + 1)]
        dst_fitter = ExpandingRidgeFitter(
            t_pl_X, t_pl_y, row_seasons=t_pl_season, half_life_seasons=_DST_HALF_LIFE_SEASONS
        )
        for sw in sw_pairs:
            t_idx = week_t_idx[sw]
            t_end = int(np.searchsorted(t_pl_ko, week_min_ko_us[sw], side="left"))
            if t_end >= _MIN_TRAIN_ROWS:
                wd, md, sd, dst_tr_hat, d_means = dst_fitter.fit_prefix(
                    t_end, l2_per_row=_DST_L2_PER_ROW, min_l2=5.0, target_season=sw[0]
                )
                dst_te_hat = _predict_linear(
                    np.where(np.isnan(X_dst_all[t_idx]), d_means, X_dst_all[t_idx]), wd, md, sd
                )
                dc0, dc1, dfb_mu, dfb_z = _fit_scale_and_residuals(t_pl_y[:t_end], dst_tr_hat, min_sigma=1.0)
            else:
                dst_prior = float(t_pl_y[:t_end].mean()) if t_end > 0 else 6.5
                dst_te_hat = np.where(np.isnan(dst_l8[t_idx]), dst_prior, dst_l8[t_idx])
                dc0, dc1, dfb_mu, dfb_z = 4.5, 0.0, np.full(len(_FALLBACK_Z), 6.5), _FALLBACK_Z
            dsigma = np.maximum(dc0 + dc1 * np.maximum(dst_te_hat, 0.0), 1.0)
            pred_dst[t_idx], pred_dst_sd[t_idx] = dst_te_hat, dsigma
            pred_dst_q[t_idx] = _compute_binned_quantiles(
                dst_te_hat, dsigma, _DST_QUANTILE_BIN_EDGES, oos_dst, dfb_mu, dfb_z
            )
            if np.any(dst_played := t_played[t_idx]):
                _append_oos_bins(
                    oos_dst,
                    _DST_QUANTILE_BIN_EDGES,
                    dst_te_hat[dst_played],
                    (t_y[t_idx][dst_played] - dst_te_hat[dst_played]) / dsigma[dst_played],
                )

    def _run_skill_quantiles(
        pos: str, scales: dict[tuple[int, int], tuple[float, float, np.ndarray, np.ndarray]]
    ) -> None:
        oos_by_bin = [np.empty(0, dtype=np.float64) for _ in range(len(_SKILL_QUANTILE_BIN_EDGES) + 1)]
        for sw in sw_pairs:
            if (te_idx := week_pos_idx.get((sw[0], sw[1], pos))) is None:
                continue
            c0, c1, fb_mu, fb_z = scales[sw]
            ph, mr = pred_p_play[te_idx], pred_cond[te_idx] * pred_rec_factor[te_idx]
            sg = np.maximum(c0 + c1 * mr, 0.75)
            pred_sd[te_idx] = np.where(ph > 0.0, np.sqrt(ph * sg * sg + ph * (1.0 - ph) * mr * mr), 0.0)
            pred_q[te_idx] = _compute_binned_quantiles(
                mr, sg, _SKILL_QUANTILE_BIN_EDGES, oos_by_bin, fb_mu, fb_z, play_prob=ph
            )
            if np.any(played_snapped := p_played[te_idx] & (p_snapped[te_idx] > 0.5)):
                _append_oos_bins(
                    oos_by_bin,
                    _SKILL_QUANTILE_BIN_EDGES,
                    mr[played_snapped],
                    (p_y[te_idx][played_snapped] - mr[played_snapped]) / sg[played_snapped],
                )

    def _reconcile_all_weeks() -> None:
        for sw in sw_pairs:
            t_end = int(np.searchsorted(t_pl_ko, week_min_ko_us[sw], side="left"))
            valid = ~np.isnan(t_pl_imp[:t_end])
            vegas_line = (
                _solve_2x2_ols(t_pl_imp[:t_end][valid], t_pl_skill[:t_end][valid], 1e-3, 1.0)
                if int(valid.sum()) >= _MIN_TRAIN_ROWS
                else None
            )
            for ti in week_t_idx[sw]:
                ti_int, imp_val = int(ti), float(t_imp[int(ti)])
                target_skill = math.nan
                if vegas_line is not None and not math.isnan(imp_val):
                    target_skill = max(0.0, vegas_line[0] + vegas_line[1] * imp_val)
                    team_implied_skill[ti_int] = target_skill
                if (p_rows := team_p_rows.get(ti_int)) is None or len(p_rows) == 0:
                    continue
                is_qb = p_pos[p_rows] == "QB"
                row_factors, final_pts, raw_sum = _reconcile_team_points(
                    pred_p_play[p_rows] * pred_cond[p_rows], is_qb, target_skill
                )
                pred_rec_factor[p_rows], pred_pts[p_rows] = row_factors, final_pts
                final_sum = float(final_pts.sum())
                team_proj_skill[ti_int] = final_sum
                team_rec_factor[ti_int] = (
                    max(_RECONCILE_MIN_FACTOR, min(_RECONCILE_MAX_FACTOR, final_sum / raw_sum))
                    if raw_sum > 1e-6
                    else 1.0
                )
                if pred_pts_masked is not None and pred_p_play_masked is not None and pred_cond_masked is not None:
                    _, pred_pts_masked[p_rows], _ = _reconcile_team_points(
                        pred_p_play_masked[p_rows] * pred_cond_masked[p_rows], is_qb, target_skill
                    )

    workers = resolve_max_threads(5, budget)
    if workers == 1:
        pos_scales = {pos: _run_skill_stage12(pos) for pos in _SKILL_POSITIONS}
        _run_dst_track()
        _reconcile_all_weeks()
        for pos in _SKILL_POSITIONS:
            _run_skill_quantiles(pos, pos_scales[pos])
    else:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            skill_futs = {
                pos: pool.submit(contextvars.copy_context().run, _run_skill_stage12, pos) for pos in _SKILL_POSITIONS
            }
            dst_fut = pool.submit(contextvars.copy_context().run, _run_dst_track)
            pos_scales = {pos: fut.result() for pos, fut in skill_futs.items()}
            dst_fut.result()
            _reconcile_all_weeks()
            for fut in [
                pool.submit(contextvars.copy_context().run, _run_skill_quantiles, pos, pos_scales[pos])
                for pos in _SKILL_POSITIONS
            ]:
                fut.result()

    t_out_idx, p_out_idx = np.flatnonzero(target_t_mask), np.flatnonzero(target_p_mask)

    def _out_frame(
        src_df: pl.DataFrame,
        out_idx: np.ndarray,
        as_of_us: np.ndarray,
        entity_type: str,
        cast_specs: Sequence[tuple[str, pl.DataType]],
        has_inj: np.ndarray,
        float_cols: Sequence[tuple[str, np.ndarray]],
        extra: dict[str, pl.Series] | None = None,
        sort_cols: Sequence[str] = ("game_id", "team"),
    ) -> pl.DataFrame:
        sub = src_df[out_idx.tolist()]
        cols = {
            "projection_run_id": pl.Series([projection_run_id] * len(out_idx), dtype=pl.String),
            "model_id": pl.Series([model_id] * len(out_idx), dtype=pl.String),
            "projection_as_of_utc": _as_of_series(as_of_us, out_idx),
            **{c: sub[c].cast(dt) for c, dt in cast_specs},
            "pool_entity_type": pl.Series([entity_type] * len(out_idx), dtype=pl.String),
            "has_final_injury_report": pl.Series(has_inj[out_idx], dtype=pl.Boolean),
            **(extra or {}),
            **{c: pl.Series(_normalize_zero(arr), dtype=pl.Float64) for c, arr in float_cols},
        }
        return pl.DataFrame(cols).sort(list(sort_cols))

    team_out = _out_frame(
        tf_df,
        t_out_idx,
        t_as_of_us,
        "DST",
        _out_schema(
            "game_id:s team:s opponent:s season:i week:i game_type:s kickoff_utc:t "
            "team_implied_total:f opponent_implied_total:f favored_by:f total_line:f"
        ),
        t_has_final_inj,
        (
            ("projected_team_skill_draftkings_points", team_proj_skill[t_out_idx]),
            ("projected_team_reconciliation_factor", team_rec_factor[t_out_idx]),
            ("projected_draftkings_dst_points", pred_dst[t_out_idx]),
            *(
                (f"projected_draftkings_dst_points_{sfx}", pred_dst_q[t_out_idx, i])
                for i, sfx in enumerate(_QUANTILE_SUFFIXES)
            ),
            ("projected_draftkings_dst_points_standard_deviation", pred_dst_sd[t_out_idx]),
        ),
        extra={
            "implied_team_skill_draftkings_points": pl.Series(
                _normalize_zero(team_implied_skill[t_out_idx]), dtype=pl.Float64, nan_to_null=True
            )
        },
    )
    player_out = _out_frame(
        pf_df,
        p_out_idx,
        p_as_of_us,
        "PLAYER",
        _out_schema(
            "game_id:s gsis_id:s full_name:s season:i week:i game_type:s kickoff_utc:t "
            "team:s opponent:s classic_position:s on_active_roster:b report_status:s "
            "is_listed_starter:b is_projected_starting_qb:b team_implied_total:f"
        ),
        p_has_final_inj,
        (
            ("projected_plays_offense_probability", pred_p_play[p_out_idx]),
            ("projected_draftkings_offense_points_if_plays", pred_cond[p_out_idx]),
            ("projected_team_reconciliation_factor", pred_rec_factor[p_out_idx]),
            ("projected_draftkings_offense_points", pred_pts[p_out_idx]),
            *(
                (f"projected_draftkings_offense_points_{sfx}", pred_q[p_out_idx, i])
                for i, sfx in enumerate(_QUANTILE_SUFFIXES)
            ),
            ("projected_draftkings_offense_points_standard_deviation", pred_sd[p_out_idx]),
        ),
        sort_cols=("game_id", "gsis_id"),
    )

    team_out.write_parquet(staged_projections_dir / "team_game_projections.parquet")
    player_out.write_parquet(staged_projections_dir / "player_game_projections.parquet")
    if metrics_out is not None and pred_pts_masked is not None:
        eval_m = p_played & (p_season >= PROJECTION_MIN_SEASON)
        eval_n = int(eval_m.sum())
        rel_m = eval_m & ((pred_pts >= 8.0) | (pred_pts_masked >= 8.0))
        out_m = eval_m & p_active & (p_rep == "Out")
        n_wks = len({(int(p_season[i]), int(p_week[i])) for i in np.where(eval_m)[0]}) if eval_n else 0
        metrics_out.update(
            {
                "all_n": float(eval_n),
                "all_unmasked_mae": float(np.abs(pred_pts[eval_m] - p_y[eval_m]).mean()) if eval_n else 0.0,
                "all_masked_mae": float(np.abs(pred_pts_masked[eval_m] - p_y[eval_m]).mean()) if eval_n else 0.0,
                "rel_n": float(int(rel_m.sum())),
                "rel_unmasked_mae": float(np.abs(pred_pts[rel_m] - p_y[rel_m]).mean()) if rel_m.any() else 0.0,
                "rel_masked_mae": float(np.abs(pred_pts_masked[rel_m] - p_y[rel_m]).mean()) if rel_m.any() else 0.0,
                "out_n": float(int(out_m.sum())),
                "out_masked_mean_proj": float(pred_pts_masked[out_m].mean()) if out_m.any() else 0.0,
                "out_weekly_mean_count": float(int(out_m.sum()) / n_wks) if n_wks else 0.0,
            }
        )
    return {"team_game_projections": len(team_out), "player_game_projections": len(player_out)}


def _read_sorted_feature_frames(features_dir: Path) -> tuple[pl.DataFrame, pl.DataFrame]:
    return (
        pl.read_parquet(features_dir / "player_game_features.parquet", columns=list(_PLAYER_FEATURE_COLUMNS)).sort(
            ["kickoff_utc", "game_id", "gsis_id"]
        ),
        pl.read_parquet(features_dir / "team_game_features.parquet", columns=list(_TEAM_FEATURE_COLUMNS)).sort(
            ["kickoff_utc", "game_id", "team"]
        ),
    )


def run_walk_forward_projection_model(
    features_dir: Path,
    staged_projections_dir: Path,
    projection_run_id: str,
    model_id: str = MODEL_ID,
    *,
    live_as_of_utc: datetime | None = None,
    metrics_out: dict[str, float] | None = None,
    pregame_roster_path: Path | None = None,
    budget: ExecutionBudget | None = None,
) -> dict[str, int]:
    """Run strictly point-in-time walk-forward projections from `features_dir` into `staged_projections_dir`."""
    pf_df, tf_df = _read_sorted_feature_frames(features_dir)
    return _run_walk_forward_frames(
        pf_df,
        tf_df,
        staged_projections_dir,
        projection_run_id,
        model_id,
        live_as_of_utc=live_as_of_utc,
        metrics_out=metrics_out,
        pregame_roster_path=pregame_roster_path
        if pregame_roster_path is not None
        else _resolve_pregame_roster_path(features_dir),
        budget=budget,
    )


def _noop_table_builder(connection: duckdb.DuckDBPyConnection, source_dir: Path, staged_dir: Path) -> int:
    raise NotImplementedError("projection tables are built together by run_walk_forward_projection_model")


PROJECTION_TABLE_SPECS: tuple[TableSpec, ...] = (
    TableSpec(
        "team_game_projections",
        ("game_id", "team"),
        _noop_table_builder,
        (
            "team_implied_total",
            "implied_team_skill_draftkings_points",
            "projected_team_skill_draftkings_points",
            "projected_draftkings_dst_points",
        ),
        ignore_columns=("projection_run_id",),
    ),
    TableSpec(
        "player_game_projections",
        ("game_id", "gsis_id"),
        _noop_table_builder,
        (
            "report_status",
            "team_implied_total",
            "projected_plays_offense_probability",
            "projected_draftkings_offense_points",
            "projected_draftkings_offense_points_p90",
        ),
        ignore_columns=("projection_run_id",),
    ),
)
PROJECTION_TABLE_NAMES = tuple(spec.name for spec in PROJECTION_TABLE_SPECS)


def _deterministic_projection_run_id(
    model_id: str, features_inputs: dict[str, str], draftkings_sha256: str, code_sha256: str, roster_sha256: str = ""
) -> str:
    digest = hashlib.sha256()
    digest.update(model_id.encode() + b"\0" + draftkings_sha256.encode() + b"\0" + code_sha256.encode() + b"\0")
    for rel_path, sha in sorted(features_inputs.items()):
        digest.update(rel_path.encode() + b"=" + sha.encode() + b"\0")
    if roster_sha256:
        digest.update(b"silver/dfs/dfs_pregame_roster.parquet=" + roster_sha256.encode() + b"\0")
    return f"proj_{digest.hexdigest()[:16]}"


_FEATURES_INPUT_LAYER_SPEC = layer.LayerSpec(
    layer_key="features",
    layer_name="gold/features",
    state_filename="features_state.json",
    report_filename="features_quality_report.json",
    build_command="gold build features",
    table_heading="feature table",
    table_keys={t: () for t in _FEATURES_TABLES_READ},
    load_state_fn=lambda lake: lake.load_features_state(),
    save_state_fn=lambda lake, s: lake.save_features_state(s),
    load_report_fn=lambda lake: lake.load_features_quality_report(),
    save_report_fn=lambda lake, qr: lake.save_features_quality_report(qr),
    code_sha256_fn=lambda: "",
)


def _find_features_input_damage(lake: LakeStore, *, after_recovery: bool = False) -> str | None:
    return layer.find_layer_damage(lake, _FEATURES_INPUT_LAYER_SPEC, after_recovery=after_recovery)


def _hash_features_inputs(lake: LakeStore) -> dict[str, str]:
    inputs: dict[str, str] = {}
    for table_name in _FEATURES_TABLES_READ:
        path = lake.gold_features_dir / f"{table_name}.parquet"
        if not path.is_file():
            raise ProjectionsBuildFailed(
                [
                    f"missing feature table needed for projections: {lake.relative_posix_path(path)}; run gold build features"
                ]
            )
        inputs[lake.relative_posix_path(path)] = compute_file_sha256(path)
    return inputs


def _nonfinite_float_sql(table_name: str, parquet_path: str, column_types: dict[str, str]) -> str:
    float_cols = [c for c, dt in column_types.items() if dt in ("FLOAT", "DOUBLE")]
    if not float_cols:
        return f"SELECT '{table_name}' AS table_name, CAST(NULL AS VARCHAR) AS column_name, CAST(0 AS BIGINT) AS bad_rows WHERE false"
    return (
        f"SELECT '{table_name}' AS table_name, unnest([{', '.join(f'{c!r}' for c in float_cols)}]) AS column_name, unnest(bad_counts) AS bad_rows "
        f"FROM (SELECT [{', '.join(f'count_if(NOT isfinite({quote_name(c)}))' for c in float_cols)}] AS bad_counts FROM read_parquet('{parquet_path}'))"
    )


def _cut_feature_frame(
    df: pl.DataFrame, min_ko: object, cut_season: int, cut_week: int, extra_null: Sequence[str] = ()
) -> pl.DataFrame:
    is_cut = (pl.col("season") == cut_season) & (pl.col("week") == cut_week)
    before_cut = (
        as_of_polars_expr(
            SlateLockCutoff(min_ko - timedelta(microseconds=1), enforce_per_game_kickoff=False),
            timestamp_col="kickoff_utc",
            kickoff_col=None,
        )
        if isinstance(min_ko, datetime)
        else pl.lit(False)
    )
    df_cut = df.filter(before_cut | is_cut)
    return df_cut.with_columns(
        pl.when(is_cut).then(pl.lit(False)).otherwise(pl.col("is_played")).alias("is_played"),
        *(
            pl.when(is_cut).then(pl.lit(None)).otherwise(pl.col(c)).alias(c)
            for c in df_cut.columns
            if c.startswith("realized_") or c in extra_null
        ),
    )


def _prepare_cut_specs(
    tf_df: pl.DataFrame, pf_df: pl.DataFrame, work_dir: Path, *, write_parquets: bool
) -> list[tuple[str, Path, int, int, pl.DataFrame, pl.DataFrame]]:
    played = tf_df.filter(pl.col("is_played") & (pl.col("season") >= PROJECTION_MIN_SEASON))
    if played.is_empty():
        return []
    weeks = [
        (int(r[0]), int(r[1])) for r in played.select(["season", "week"]).unique().sort(["season", "week"]).iter_rows()
    ]
    chosen = [weeks[(len(weeks) - 1) // 2], weeks[-1]] if len(weeks) >= 2 else [weeks[0]]
    specs: list[tuple[str, Path, int, int, pl.DataFrame, pl.DataFrame]] = []
    for cs, cw in chosen:
        min_ko = tf_df.filter((pl.col("season") == cs) & (pl.col("week") == cw))["kickoff_utc"].min()
        cut_proj_dir = work_dir / f"cut_projections_{cs}_{cw}"
        cut_proj_dir.mkdir(parents=True, exist_ok=True)
        pf_cut = _cut_feature_frame(pf_df, min_ko, cs, cw, ("in_player_game",) if write_parquets else ())
        tf_cut = _cut_feature_frame(tf_df, min_ko, cs, cw)
        if write_parquets:
            cut_feat_dir = work_dir / f"cut_features_{cs}_{cw}"
            cut_feat_dir.mkdir(parents=True, exist_ok=True)
            tf_cut.write_parquet(cut_feat_dir / "team_game_features.parquet")
            pf_cut.write_parquet(cut_feat_dir / "player_game_features.parquet")
        specs.append((f"{cs} week {cw}", cut_proj_dir, cs, cw, pf_cut, tf_cut))
    return specs


def _run_model_and_cut_rebuilds(
    features_dir: Path,
    run_staging_dir: Path,
    staged_projections_dir: Path,
    projection_run_id: str,
    model_id: str,
    *,
    model_runner: ProjectionModelRunner,
    live_as_of_utc: datetime,
    masked_metrics: dict[str, float],
    budget: ExecutionBudget,
) -> tuple[dict[str, int], list[tuple[str, Path, int, int]]]:
    if model_runner is not run_walk_forward_projection_model:
        row_counts = model_runner(features_dir, staged_projections_dir, projection_run_id, model_id)
        tf = pl.read_parquet(features_dir / "team_game_features.parquet")
        pf = pl.read_parquet(features_dir / "player_game_features.parquet")
        cut_specs = _prepare_cut_specs(tf, pf, run_staging_dir, write_parquets=True)
        for _, cut_dir, cs, cw, _, _ in cut_specs:
            cut_feat_dir = run_staging_dir / f"cut_features_{cs}_{cw}"
            model_runner(cut_feat_dir, cut_dir, f"{projection_run_id}_cut_{cs}_{cw}", model_id)
            shutil.rmtree(cut_feat_dir, ignore_errors=True)
        return row_counts, [(lbl, cd, cs, cw) for lbl, cd, cs, cw, _, _ in cut_specs]

    pf_df, tf_df = _read_sorted_feature_frames(features_dir)
    roster_path = _resolve_pregame_roster_path(features_dir)
    staged_projections_dir.mkdir(parents=True, exist_ok=True)
    cut_specs = _prepare_cut_specs(tf_df, pf_df, run_staging_dir, write_parquets=False)
    outer_workers = resolve_max_threads(1 + len(cut_specs), budget)
    sub_budget = budget
    if outer_workers > 1 and cut_specs:
        inner_t = (
            max(1, (budget.max_threads - outer_workers) // outer_workers) if budget.max_threads is not None else None
        )
        inner_d = max(1, budget.duckdb_threads // outer_workers) if budget.duckdb_threads is not None else None
        sub_budget = dataclasses.replace(budget, max_threads=inner_t, duckdb_threads=inner_d)

    def _run_sub(
        pf_a: pl.DataFrame, tf_a: pl.DataFrame, out_d: Path, sub_id: str, m_out: dict[str, float] | None = None
    ) -> dict[str, int]:
        with use_execution_budget(sub_budget, inherit=outer_workers == 1 or not cut_specs):
            return _run_walk_forward_frames(
                pf_a,
                tf_a,
                out_d,
                sub_id,
                model_id,
                live_as_of_utc=live_as_of_utc,
                metrics_out=m_out,
                pregame_roster_path=roster_path,
                budget=sub_budget,
            )

    jobs = [
        (pf_df, tf_df, staged_projections_dir, projection_run_id, masked_metrics),
        *(
            (pf_c, tf_c, cut_d, f"{projection_run_id}_cut_{cs}_{cw}", None)
            for _, cut_d, cs, cw, pf_c, tf_c in cut_specs
        ),
    ]
    if outer_workers == 1 or not cut_specs:
        results = [_run_sub(*args) for args in jobs]
    else:
        with ThreadPoolExecutor(max_workers=outer_workers) as pool:
            futs = [pool.submit(contextvars.copy_context().run, _run_sub, *args) for args in jobs]
            results = [f.result() for f in futs]
    row_counts = results[0]
    return row_counts, [(lbl, cd, cs, cw) for lbl, cd, cs, cw, _, _ in cut_specs]


def _before_kickoff_diff_sql(
    connection: duckdb.DuckDBPyConnection, projections_dir: Path, rebuilds: Sequence[tuple[str, Path, int, int]]
) -> str:
    parts: list[str] = []
    for week_label, cut_dir, cs, cw in rebuilds:
        for spec in PROJECTION_TABLE_SPECS:
            full_p, cut_p = (
                sql_path(projections_dir / f"{spec.name}.parquet"),
                sql_path(cut_dir / f"{spec.name}.parquet"),
            )
            col_types = parquet_column_types(connection, full_p)
            join_expr = " AND ".join(f"full_t.{quote_name(k)} = cut_t.{quote_name(k)}" for k in spec.key_columns)
            kn_full, kn_cut = (
                f"full_t.{quote_name(spec.key_columns[0])} IS NULL",
                f"cut_t.{quote_name(spec.key_columns[0])} IS NULL",
            )
            cmp_cols = [c for c in col_types if c not in (*spec.key_columns, "projection_run_id")]
            diff_exprs = [
                f"count_if(NOT ({kn_full}) AND NOT ({kn_cut}) AND ({floats_differ_sql(f'full_t.{quote_name(c)}', f'cut_t.{quote_name(c)}', 0.0) if col_types[c] in ('FLOAT', 'DOUBLE') else f'full_t.{quote_name(c)} IS DISTINCT FROM cut_t.{quote_name(c)}'}))"
                for c in cmp_cols
            ]
            parts.append(
                f"SELECT '{week_label}' AS cutoff_week, '{spec.name}' AS table_name, 'row_presence' AS column_name, count_if(({kn_full}) OR ({kn_cut})) AS differing_rows "
                f"FROM (SELECT * FROM read_parquet('{full_p}') WHERE season < {cs} OR (season = {cs} AND week <= {cw})) full_t "
                f"FULL OUTER JOIN read_parquet('{cut_p}') cut_t ON {join_expr} HAVING count_if(({kn_full}) OR ({kn_cut})) > 0 "
                f"UNION ALL SELECT '{week_label}', '{spec.name}', column_name, differing_rows FROM ("
                f"SELECT unnest([{', '.join(f'{c!r}' for c in cmp_cols)}]) AS column_name, unnest([{', '.join(diff_exprs)}]) AS differing_rows "
                f"FROM (SELECT * FROM read_parquet('{full_p}') WHERE season < {cs} OR (season = {cs} AND week <= {cw})) full_t "
                f"FULL OUTER JOIN read_parquet('{cut_p}') cut_t ON {join_expr}) WHERE differing_rows > 0"
            )
    return " UNION ALL ".join(parts) + " ORDER BY differing_rows DESC, cutoff_week, table_name, column_name"


def _walk_forward_gate_sql(
    player_proj: str,
    player_feat: str,
    team_proj: str,
    team_feat: str,
    *,
    availability_weighted: bool,
    segments: Sequence[tuple[str, int, str, str, str, float]],
) -> str:
    av_m = " * coalesce(prior_candidate_played_offense_rate_l8, 0.5)" if availability_weighted else ""
    av_mf = " * coalesce(f.prior_candidate_played_offense_rate_l8, 0.5)" if availability_weighted else ""

    def _pb(col: str, tau: float) -> str:
        return f"avg(CASE WHEN y >= {col} THEN {tau:.2f} * (y - {col}) ELSE -{1.0 - tau:.2f} * (y - {col}) END)"

    def _prior_guard(path: str) -> str:
        return f"(season < {PROJECTION_MIN_SEASON} OR NOT EXISTS (SELECT 1 FROM read_parquet('{path}') WHERE is_played AND season < {PROJECTION_MIN_SEASON}))"

    metric_unions = " UNION ALL ".join(
        f"SELECT {seg} AS segment, count(*) AS rows_evaluated, {min_r} AS min_rows, avg(abs(y - yhat)) AS model_mae, "
        f"avg(abs(y - bhat)) AS baseline_mae, avg(yhat - y) AS mean_bias, {_pb('q75', 0.75)} AS model_pb75, "
        f"{_pb('bq75', 0.75)} AS baseline_pb75, {_pb('q90', 0.90)} AS model_pb90, {_pb('bq90', 0.90)} AS baseline_pb90, "
        f"{chk_q} AS check_quantiles_and_bias, {max_b} AS max_mean_bias FROM {src}{extra}"
        for seg, min_r, chk_q, src, extra, max_b in segments
    )
    sk_res = f"realized_draftkings_offense_points - coalesce(draftkings_offense_points_l8, 0.0){av_m}"
    dst_base = "coalesce(f.def_draftkings_dst_points_per_game_l8, dp.prior_mean, 0.0)"
    return f"""
        WITH pos_priors AS (
            SELECT classic_position, avg(realized_draftkings_offense_points) AS prior_mean,
                   quantile_cont({sk_res}, 0.75) AS q75_shift, quantile_cont({sk_res}, 0.90) AS q90_shift
            FROM read_parquet('{player_feat}') WHERE is_played AND on_active_roster AND coalesce(report_status, '') != 'Out' AND {_prior_guard(player_feat)} GROUP BY classic_position
        ),
        max_season_cte AS (SELECT max(p.season) AS max_played_season FROM read_parquet('{player_proj}') p JOIN read_parquet('{player_feat}') f USING (game_id, gsis_id) WHERE f.is_played),
        skill_eval AS (
            SELECT p.season, ms.max_played_season, p.classic_position, f.realized_draftkings_offense_points AS y,
                   p.projected_draftkings_offense_points AS yhat, p.projected_draftkings_offense_points_p75 AS q75, p.projected_draftkings_offense_points_p90 AS q90,
                   CASE WHEN NOT f.on_active_roster OR coalesce(f.report_status, '') = 'Out' THEN 0.0
                        WHEN f.prior_offense_games_l8 > 0 AND f.draftkings_offense_points_l8 IS NOT NULL THEN greatest(0.0, f.draftkings_offense_points_l8){av_mf}
                        ELSE coalesce(pp.prior_mean, 0.0){av_mf} END AS bhat,
                   coalesce(pp.q75_shift, 0.0) AS bq75_shift, coalesce(pp.q90_shift, 0.0) AS bq90_shift,
                   (f.on_active_roster AND coalesce(f.report_status, '') != 'Out') AS is_eligible
            FROM read_parquet('{player_proj}') p JOIN read_parquet('{player_feat}') f USING (game_id, gsis_id)
            LEFT JOIN pos_priors pp ON pp.classic_position = p.classic_position CROSS JOIN max_season_cte ms
            WHERE f.is_played AND p.season >= {PROJECTION_MIN_SEASON}
        ),
        skill_with_base_q AS (
            SELECT *, CASE WHEN is_eligible THEN greatest(0.0, bhat + bq75_shift) ELSE 0.0 END AS bq75,
                   CASE WHEN is_eligible THEN greatest(0.0, bhat + bq90_shift) ELSE 0.0 END AS bq90,
                   (yhat >= 8.0 OR bhat >= 8.0) AS is_relevant FROM skill_eval
        ),
        dst_prior AS (
            SELECT avg(realized_draftkings_dst_points) AS prior_mean,
                   quantile_cont(realized_draftkings_dst_points - coalesce(def_draftkings_dst_points_per_game_l8, 0.0), 0.75) AS q75_shift,
                   quantile_cont(realized_draftkings_dst_points - coalesce(def_draftkings_dst_points_per_game_l8, 0.0), 0.90) AS q90_shift
            FROM read_parquet('{team_feat}') WHERE is_played AND {_prior_guard(team_feat)}
        ),
        dst_eval AS (
            SELECT t.season, ms.max_played_season, f.realized_draftkings_dst_points AS y, t.projected_draftkings_dst_points AS yhat,
                   t.projected_draftkings_dst_points_p75 AS q75, t.projected_draftkings_dst_points_p90 AS q90,
                   {dst_base} AS bhat, {dst_base} + coalesce(dp.q75_shift, 0.0) AS bq75, {dst_base} + coalesce(dp.q90_shift, 0.0) AS bq90
            FROM read_parquet('{team_proj}') t JOIN read_parquet('{team_feat}') f USING (game_id, team)
            CROSS JOIN dst_prior dp CROSS JOIN max_season_cte ms WHERE f.is_played AND t.season >= {PROJECTION_MIN_SEASON}
        ),
        metrics AS ({metric_unions})
        SELECT segment, rows_evaluated, round(model_mae, 4) AS model_mae, round(baseline_mae, 4) AS baseline_mae,
               round(mean_bias, 4) AS mean_bias, round(model_pb75, 4) AS model_pb75, round(baseline_pb75, 4) AS baseline_pb75,
               round(model_pb90, 4) AS model_pb90, round(baseline_pb90, 4) AS baseline_pb90
        FROM metrics WHERE rows_evaluated >= min_rows AND (
            model_mae >= baseline_mae OR (check_quantiles_and_bias AND (abs(mean_bias) > max_mean_bias OR model_pb75 >= baseline_pb75 OR model_pb90 >= baseline_pb90))
        ) ORDER BY segment"""


def build_projection_validation_checks(
    projections_dir: Path,
    features_dir: Path,
    connection: duckdb.DuckDBPyConnection,
    *,
    rebuilt_before_kickoff: Sequence[tuple[str, Path, int, int]] = (),
) -> list[DataCheck]:
    """Return every publish-time and `verify` check for `data/gold/projections/`."""
    team_proj, player_proj = (
        sql_path(projections_dir / "team_game_projections.parquet"),
        sql_path(projections_dir / "player_game_projections.parquet"),
    )
    team_feat, player_feat = (
        sql_path(features_dir / "team_game_features.parquet"),
        sql_path(features_dir / "player_game_features.parquet"),
    )
    team_types, player_types = (
        parquet_column_types(connection, team_proj),
        parquet_column_types(connection, player_proj),
    )
    player_q_cols = tuple(f"projected_draftkings_offense_points_{s}" for s in _QUANTILE_SUFFIXES)
    dst_q_cols = tuple(f"projected_draftkings_dst_points_{s}" for s in _QUANTILE_SUFFIXES)

    key_queries = " UNION ALL ".join(
        f"SELECT '{tbl}' AS table_name, 'duplicate_or_null_key' AS issue, game_id, {ent} AS entity_key FROM read_parquet('{pp}') GROUP BY game_id, {ent} HAVING game_id IS NULL OR {ent} IS NULL OR count(*) > 1 "
        f"UNION ALL SELECT '{tbl}', 'key_mismatch_vs_features', coalesce(p.game_id, f.game_id), coalesce(p.{ent}, f.{ent}) FROM read_parquet('{pp}') p "
        f"FULL OUTER JOIN (SELECT game_id, {ent} FROM read_parquet('{fp}') WHERE season >= {PROJECTION_MIN_SEASON} OR NOT is_played) f USING (game_id, {ent}) WHERE p.game_id IS NULL OR f.game_id IS NULL"
        for tbl, ent, pp, fp in (
            ("team_game_projections", "team", team_proj, team_feat),
            ("player_game_projections", "gsis_id", player_proj, player_feat),
        )
    )

    def _range_preds(
        non_null: Sequence[str], non_neg: Sequence[str], quantiles: Sequence[str], extra: Sequence[str] = ()
    ) -> str:
        return " OR ".join(
            [
                *(f"{c} IS NULL" for c in non_null),
                "projection_as_of_utc >= kickoff_utc",
                *(f"{c} < 0.0" for c in non_neg),
                *(f"{hi} < {lo} - 1e-9" for lo, hi in itertools.pairwise(quantiles)),
                f"projected_team_reconciliation_factor < {_RECONCILE_MIN_FACTOR} - 1e-9",
                f"projected_team_reconciliation_factor > {_RECONCILE_MAX_FACTOR} + 1e-9",
                *extra,
            ]
        )

    common_non_null = split_names(
        "projection_run_id model_id pool_entity_type has_final_injury_report projection_as_of_utc kickoff_utc projected_team_reconciliation_factor"
    )
    player_zero_cols = (
        "projected_plays_offense_probability",
        "projected_draftkings_offense_points_if_plays",
        "projected_draftkings_offense_points",
        *player_q_cols,
        "projected_draftkings_offense_points_standard_deviation",
    )
    p_range = _range_preds(
        (*common_non_null, "classic_position", *player_zero_cols),
        player_zero_cols,
        player_q_cols,
        (
            "projected_plays_offense_probability > 1.0",
            "abs(projected_draftkings_offense_points - projected_plays_offense_probability * projected_draftkings_offense_points_if_plays * projected_team_reconciliation_factor) > 1e-6",
        ),
    )
    t_range = _range_preds(
        (
            *common_non_null,
            "projected_team_skill_draftkings_points",
            "projected_draftkings_dst_points",
            *dst_q_cols,
            "projected_draftkings_dst_points_standard_deviation",
        ),
        ("projected_team_skill_draftkings_points", "projected_draftkings_dst_points_standard_deviation"),
        dst_q_cols,
    )

    checks: list[DataCheck] = []

    def add(name: str, desc: str, query: str, sev: CheckSeverity = "error") -> None:
        checks.append(DataCheck(name=name, severity=sev, description=desc, query=query))

    def _wf_check(
        name: str,
        desc: str,
        av_w: bool,
        segs: tuple[tuple[str, int, str, str, str, float], ...],
        sev: CheckSeverity = "error",
    ) -> None:
        q = _walk_forward_gate_sql(
            player_proj, player_feat, team_proj, team_feat, availability_weighted=av_w, segments=segs
        )
        add(name, desc, q, sev)

    add(
        "projections_one_row_per_key",
        "Keys unique & match features 1-to-1 (2018+ & unplayed)",
        f"{key_queries} ORDER BY table_name, issue, game_id, entity_key",
    )

    q = f"SELECT 'inactive_or_out_nonzero' AS issue, p.game_id, p.team, p.gsis_id, p.projected_plays_offense_probability, p.projected_draftkings_offense_points FROM read_parquet('{player_proj}') p JOIN read_parquet('{player_feat}') f USING (game_id, gsis_id) WHERE (NOT f.on_active_roster OR coalesce(f.report_status, '') = 'Out') AND ({' OR '.join(f'p.{c} IS DISTINCT FROM 0.0' for c in player_zero_cols)}) UNION ALL SELECT 'bye_or_missing_team_game', p.game_id, p.team, p.gsis_id, p.projected_plays_offense_probability, p.projected_draftkings_offense_points FROM read_parquet('{player_proj}') p LEFT JOIN read_parquet('{team_feat}') tf USING (game_id, team) WHERE tf.game_id IS NULL ORDER BY issue, game_id, team, gsis_id"
    add("projections_inactive_and_bye_zero", "Inactive/Out players are 0.0; no rows for bye teams", q)

    q = f"SELECT table_name, column_name AS issue, CAST(bad_rows AS VARCHAR) AS detail FROM ({_nonfinite_float_sql('team_game_projections', team_proj, team_types)} UNION ALL {_nonfinite_float_sql('player_game_projections', player_proj, player_types)}) WHERE bad_rows > 0 UNION ALL SELECT 'player_game_projections', 'invalid_range_or_order', game_id || ':' || gsis_id FROM read_parquet('{player_proj}') WHERE {p_range} UNION ALL SELECT 'team_game_projections', 'invalid_range_or_order', game_id || ':' || team FROM read_parquet('{team_proj}') WHERE {t_range} UNION ALL SELECT 'team_game_projections', 'team_skill_sum_mismatch', t.game_id || ':' || t.team FROM read_parquet('{team_proj}') t LEFT JOIN (SELECT game_id, team, sum(projected_draftkings_offense_points) AS sum_player_pts FROM read_parquet('{player_proj}') GROUP BY game_id, team) p USING (game_id, team) WHERE t.projected_team_skill_draftkings_points IS NULL OR abs(t.projected_team_skill_draftkings_points - coalesce(p.sum_player_pts, 0.0)) > 1e-6 ORDER BY table_name, issue, detail"
    add(
        "projections_no_nonfinite_floats_and_valid_ranges",
        "Floats finite, as_of < kickoff, valid bounds & team sums",
        q,
    )

    q = f"WITH pos_rates AS (SELECT classic_position, avg(CASE WHEN coalesce(realized_played_offense_snap, false) THEN 1.0 ELSE 0.0 END) AS played_snap_rate FROM read_parquet('{player_feat}') WHERE is_played AND on_active_roster AND coalesce(report_status, '') != 'Out' GROUP BY classic_position) SELECT p.season, p.week, p.classic_position, count(*) AS eligible_players, round(avg(p.projected_plays_offense_probability), 4) AS mean_play_probability, round(max(r.played_snap_rate), 4) AS position_played_snap_rate FROM read_parquet('{player_proj}') p JOIN read_parquet('{player_feat}') f USING (game_id, gsis_id) JOIN pos_rates r ON r.classic_position = p.classic_position WHERE f.on_active_roster AND coalesce(f.report_status, '') != 'Out' AND r.played_snap_rate > 0.05 AND r.played_snap_rate < 0.98 GROUP BY p.season, p.week, p.classic_position HAVING count(*) >= 20 AND (avg(p.projected_plays_offense_probability) < 0.05 OR avg(p.projected_plays_offense_probability) > 0.995) ORDER BY p.season, p.week, p.classic_position"
    add(
        "projections_participation_probability_not_saturated",
        "Mean play probability per (season, week, pos) in [0.05, 0.995]",
        q,
    )

    q = f"SELECT game_id, team, season, week, round(team_implied_total, 2) AS team_implied_total, round(implied_team_skill_draftkings_points, 2) AS implied_team_skill_points, round(projected_team_skill_draftkings_points, 2) AS projected_team_skill_points, round(projected_team_skill_draftkings_points / NULLIF(implied_team_skill_draftkings_points, 0), 3) AS ratio_to_implied FROM read_parquet('{team_proj}') WHERE implied_team_skill_draftkings_points > 0 AND (projected_team_skill_draftkings_points / implied_team_skill_draftkings_points < {_CONSERVATION_RATIO_MIN} OR projected_team_skill_draftkings_points / implied_team_skill_draftkings_points > {_CONSERVATION_RATIO_MAX}) ORDER BY abs(projected_team_skill_draftkings_points / implied_team_skill_draftkings_points - 1.0) DESC, game_id, team"
    add(
        "projections_team_conservation",
        f"Team skill sum in [{_CONSERVATION_RATIO_MIN:.2f}, {_CONSERVATION_RATIO_MAX:.2f}] of implied total",
        q,
        "warn",
    )

    q = f"WITH ratios AS (SELECT projected_team_skill_draftkings_points / implied_team_skill_draftkings_points AS ratio FROM read_parquet('{team_proj}') WHERE implied_team_skill_draftkings_points > 0) SELECT count(*) AS team_games, round(avg(ratio), 4) AS mean_ratio, round(count_if(ratio < {_CONSERVATION_RATIO_MIN} OR ratio > {_CONSERVATION_RATIO_MAX}) / count(*), 4) AS outside_band_share FROM ratios HAVING count(*) >= 100 AND (avg(ratio) < {_CONSERVATION_MEAN_MIN} OR avg(ratio) > {_CONSERVATION_MEAN_MAX} OR count_if(ratio < {_CONSERVATION_RATIO_MIN} OR ratio > {_CONSERVATION_RATIO_MAX}) > {_CONSERVATION_MAX_OUTSIDE_SHARE} * count(*))"
    add(
        "projections_team_conservation_summary",
        f"Mean ratio in [{_CONSERVATION_MEAN_MIN:.2f}, {_CONSERVATION_MEAN_MAX:.2f}], <={_CONSERVATION_MAX_OUTSIDE_SHARE * 100:.1f}% outside",
        q,
    )

    _wf_check(
        "projections_walk_forward_backtest_gate",
        f"OOS skill/DST beat trailing-8 MAE & p75/p90; bias <=+/-{_MAX_MEAN_CALIBRATION_BIAS:.2f}",
        False,
        (
            ("'ALL_SKILL'", 200, "true", "skill_with_base_q", "", _MAX_MEAN_CALIBRATION_BIAS),
            (
                "classic_position",
                1000,
                "false",
                "skill_with_base_q",
                " GROUP BY classic_position",
                _MAX_MEAN_CALIBRATION_BIAS,
            ),
            ("'DST'", 100, "true", "dst_eval", "", _MAX_MEAN_CALIBRATION_BIAS),
        ),
    )
    _wf_check(
        "projections_walk_forward_upgraded_gate",
        f"Full-history OOS gate vs availability-aware trailing-8 (bias <=+/-{_MAX_MEAN_CALIBRATION_BIAS:.2f}/{_MAX_RELEVANT_MEAN_CALIBRATION_BIAS:.2f})",
        True,
        (
            ("'ALL_SKILL'", 5000, "true", "skill_with_base_q", "", _MAX_MEAN_CALIBRATION_BIAS),
            (
                "classic_position",
                1000,
                "true",
                "skill_with_base_q",
                " GROUP BY classic_position",
                _MAX_MEAN_CALIBRATION_BIAS,
            ),
            (
                "'RELEVANT_SKILL'",
                200,
                "true",
                "skill_with_base_q",
                " WHERE is_relevant",
                _MAX_RELEVANT_MEAN_CALIBRATION_BIAS,
            ),
            ("'DST'", 100, "true", "dst_eval", "", _MAX_MEAN_CALIBRATION_BIAS),
        ),
    )
    _wf_check(
        "projections_walk_forward_latest_season_monitor",
        "Warn-only latest-season OOS monitor vs availability-aware trailing-8",
        True,
        (
            (
                "'LATEST_SEASON_ALL'",
                200,
                "true",
                "skill_with_base_q",
                " WHERE season = max_played_season",
                _MAX_MEAN_CALIBRATION_BIAS,
            ),
            (
                "'LATEST_SEASON_RELEVANT'",
                100,
                "true",
                "skill_with_base_q",
                " WHERE season = max_played_season AND is_relevant",
                _MAX_RELEVANT_MEAN_CALIBRATION_BIAS,
            ),
            (
                "'LATEST_SEASON_DST'",
                30,
                "true",
                "dst_eval",
                " WHERE season = max_played_season",
                _MAX_MEAN_CALIBRATION_BIAS,
            ),
        ),
        "warn",
    )

    q = f"WITH base AS (SELECT p.projected_draftkings_offense_points AS yhat, f.realized_draftkings_offense_points AS y, {', '.join(f'p.projected_draftkings_offense_points_{q} AS q{q[1:]}' for q in _QUANTILE_SUFFIXES)} FROM read_parquet('{player_proj}') p JOIN read_parquet('{player_feat}') f USING (game_id, gsis_id) WHERE f.is_played AND p.season >= {PROJECTION_MIN_SEASON} AND f.on_active_roster AND coalesce(f.report_status, '') != 'Out'), unpiv AS (SELECT CASE WHEN yhat < 2 THEN '<2' WHEN yhat < 5 THEN '2-5' WHEN yhat < 10 THEN '5-10' WHEN yhat < 15 THEN '10-15' WHEN yhat < 20 THEN '15-20' ELSE '20+' END AS bucket, q_name, tau, q_val, y FROM base CROSS JOIN (VALUES ('p10', 0.10), ('p25', 0.25), ('p50', 0.50), ('p75', 0.75), ('p90', 0.90), ('p95', 0.95)) AS levels(q_name, tau), LATERAL (SELECT CASE q_name WHEN 'p10' THEN q10 WHEN 'p25' THEN q25 WHEN 'p50' THEN q50 WHEN 'p75' THEN q75 WHEN 'p90' THEN q90 ELSE q95 END AS q_val) WHERE q_val > 0) SELECT bucket, q_name, count(*) AS rows_evaluated, round(avg(CASE WHEN y <= q_val THEN 1.0 ELSE 0.0 END), 4) AS empirical_coverage, round(tau, 2) AS target_coverage FROM unpiv WHERE bucket IN ('5-10', '10-15', '15-20', '20+') OR (bucket = '2-5' AND tau >= 0.50) OR (bucket = '<2' AND tau >= 0.75) GROUP BY bucket, q_name, tau HAVING count(*) >= 1000 AND abs(avg(CASE WHEN y <= q_val THEN 1.0 ELSE 0.0 END) - tau) > 0.06 ORDER BY bucket, tau"
    add("projections_quantile_bucket_coverage_gate", "Quantile coverage across bins (>=1k rows) within +-0.06", q)

    if rebuilt_before_kickoff:
        weeks_desc = " and ".join(wl for wl, *_ in rebuilt_before_kickoff)
        q = _before_kickoff_diff_sql(connection, projections_dir, rebuilt_before_kickoff)
        add("projections_known_before_kickoff", f"Matches cut rebuilds for {weeks_desc} bit-for-bit", q)

    q = f"SELECT p.season, p.week, count(*) AS unplayed_rows, count_if(p.has_final_injury_report) AS rows_with_final_injury_report, count_if(p.report_status IS NOT NULL) AS rows_with_report_status FROM read_parquet('{player_proj}') p JOIN read_parquet('{player_feat}') f USING (game_id, gsis_id) WHERE NOT f.is_played GROUP BY p.season, p.week HAVING count(*) > 0 AND count_if(p.report_status IS NOT NULL) = 0 ORDER BY p.season, p.week"
    add("projections_unplayed_missing_injury_report", "Unplayed rows carry at least one report_status", q, "warn")
    return checks


def projections_was_built_by_this_code(projections_state: ProjectionsState) -> bool:
    return (
        projections_state.code_sha256 == hash_projections_code()
        and projections_state.draftkings_sha256 == compute_file_sha256(DEFAULT_DRAFTKINGS_PATH)
    )


def _collect_projections_extra_inputs(lake: LakeStore) -> dict[str, str]:
    p = lake.silver_dfs_dir / "dfs_pregame_roster.parquet"
    return {lake.relative_posix_path(p): compute_file_sha256(p)} if p.is_file() else {}


def list_changed_projections_extra_inputs(
    lake: LakeStore, projections_state: ProjectionsState | None = None
) -> list[str]:
    """Optional `silver/dfs` inputs for `gold/projections` whose disk SHA-256 differs from `projections_state.extra_inputs`."""
    state = lake.load_projections_state() if projections_state is None else projections_state
    return list_changed_extra_inputs(
        lake, {} if state is None else state.extra_inputs, _collect_projections_extra_inputs(lake)
    )


def _features_input_is_damaged(lake: LakeStore, after_recovery: bool) -> bool:
    return _find_features_input_damage(lake, after_recovery=after_recovery) is not None


PROJECTIONS_LAYER_SPEC = layer.LayerSpec(
    layer_key="projections",
    layer_name="gold/projections",
    state_filename="projections_state.json",
    report_filename="projections_quality_report.json",
    build_command="gold build projections",
    table_heading="projection table",
    table_keys={s.name: s.key_columns for s in PROJECTION_TABLE_SPECS},
    load_state_fn=lambda lake: lake.load_projections_state(),
    save_state_fn=lambda lake, s: lake.save_projections_state(s),
    load_report_fn=lambda lake: lake.load_projections_quality_report(),
    save_report_fn=lambda lake, qr: lake.save_projections_quality_report(qr),
    code_sha256_fn=hash_projections_code,
    was_built_by_this_code_fn=projections_was_built_by_this_code,
    input_specs=(
        layer.LayerInputSpec(
            "feature",
            list_changed_features_inputs,
            skip_in_rebuild_if_upstream_damaged=_features_input_is_damaged,
            error_name="gold/features layer",
        ),
        layer.LayerInputSpec(
            "silver/dfs",
            list_changed_projections_extra_inputs,
            skip_in_rebuild_if_upstream_damaged=_features_input_is_damaged,
            error_name="silver/dfs input",
        ),
    ),
    upstream_layer_name="gold/features",
    upstream_file_kind="feature",
    code_mismatch_subject="nfl_lake code or DraftKings rules",
)


def find_projections_damage(lake: LakeStore, *, after_recovery: bool = False) -> str | None:
    """Return a short reason when `data/gold/projections/` does not match `projections_state.json`, or None when intact."""
    return layer.find_layer_damage(lake, PROJECTIONS_LAYER_SPEC, after_recovery=after_recovery)


def projections_needs_rebuild(lake: LakeStore, *, after_recovery: bool = False) -> str | None:
    """Return a short reason why `data/gold/projections/` needs rebuilding, or None when intact and current."""
    return layer.layer_needs_rebuild(lake, PROJECTIONS_LAYER_SPEC, after_recovery=after_recovery)


def build_projection_tables(
    lake: LakeStore,
    *,
    dry_run: bool = False,
    model_runner: ProjectionModelRunner = run_walk_forward_projection_model,
    model_id: str = MODEL_ID,
    budget: ExecutionBudget | None = None,
) -> BuildSummary:
    """Build DraftKings Classic projection tables into staging, run checks, and publish atomically unless `dry_run`."""
    resolved_budget = resolve_execution_budget(budget)
    build_started, started_at = time.monotonic(), utc_now().replace(microsecond=0)
    run_id = f"proj_{started_at:%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:4]}"
    run_staging_dir = lake.staging_dir / run_id
    staged_projections_dir = run_staging_dir / "gold_projections"

    with use_execution_budget(resolved_budget), lake.acquire_lock("gold_projections"):
        if not dry_run:
            recover_interrupted_layer_publish(lake, "projections")
        if (features_damage := _find_features_input_damage(lake)) is not None:
            raise ProjectionsBuildFailed(
                [
                    f"data/gold/features needs repair before building projections ({features_damage}); run gold build features"
                ]
            )
        features_state = lake.load_features_state()
        if features_state is None:
            raise ProjectionsBuildFailed(
                [
                    "data/gold/features has not been built yet (manifest/features_state.json is missing); run gold build features"
                ]
            )
        published_state = lake.load_projections_state() if find_projections_damage(lake) is None else None
        shutil.rmtree(run_staging_dir, ignore_errors=True)
        try:
            features_inputs, extra_inputs = _hash_features_inputs(lake), _collect_projections_extra_inputs(lake)
            dk_sha, code_sha = compute_file_sha256(DEFAULT_DRAFTKINGS_PATH), hash_projections_code()
            projection_run_id = _deterministic_projection_run_id(
                model_id,
                features_inputs,
                dk_sha,
                code_sha,
                extra_inputs.get("silver/dfs/dfs_pregame_roster.parquet", ""),
            )
            rebuilt_same = published_state is not None and (
                published_state.features_inputs,
                published_state.extra_inputs,
                published_state.code_sha256,
                published_state.draftkings_sha256,
                published_state.model_id,
                published_state.numpy_version,
            ) == (features_inputs, extra_inputs, code_sha, dk_sha, model_id, np.__version__)
            live_as_of_utc = (
                datetime.fromisoformat(published_state.built_at)
                if rebuilt_same and published_state is not None
                else started_at
            )
            masked_metrics: dict[str, float] = {}

            try:
                row_counts, rebuilt_before_kickoff = _run_model_and_cut_rebuilds(
                    lake.gold_features_dir,
                    run_staging_dir,
                    staged_projections_dir,
                    projection_run_id,
                    model_id,
                    model_runner=model_runner,
                    live_as_of_utc=live_as_of_utc,
                    masked_metrics=masked_metrics,
                    budget=resolved_budget,
                )
            except (KeyError, ValueError, OSError, pl.exceptions.PolarsError) as error:
                raise ProjectionsBuildFailed([f"projection model failed: {error}"]) from error

            prior_outcomes: list[CheckOutcome] = []
            if masked_metrics:
                masked_desc = (
                    f"OOS 2018+ played accuracy with vs without injury statuses (n={int(masked_metrics['all_n'])}): "
                    f"unmasked MAE={masked_metrics['all_unmasked_mae']:.4f}, masked MAE={masked_metrics['all_masked_mae']:.4f}; "
                    f"relevant >=8 (n={int(masked_metrics['rel_n'])}): unmasked MAE={masked_metrics['rel_unmasked_mae']:.4f}, "
                    f"masked MAE={masked_metrics['rel_masked_mae']:.4f}; eventually-Out (n={int(masked_metrics['out_n'])}, "
                    f"{masked_metrics['out_weekly_mean_count']:.1f}/wk): mean masked projection={masked_metrics['out_masked_mean_proj']:.4f}"
                )
                logger.info("%s", masked_desc)
                prior_outcomes.append(
                    CheckOutcome("projections_injury_masked_accuracy_summary", "warn", masked_desc, 0, [], [])
                )

            connection = open_utc_duckdb(resolved_budget)
            try:
                projection_checks = build_projection_validation_checks(
                    staged_projections_dir,
                    lake.gold_features_dir,
                    connection,
                    rebuilt_before_kickoff=rebuilt_before_kickoff,
                )
            except BaseException:
                connection.close()
                raise
            return finalize_layer_build(
                connection,
                lake,
                spec=PROJECTIONS_LAYER_SPEC,
                run_id=run_id,
                build_started=build_started,
                check_label="projection",
                specs=PROJECTION_TABLE_SPECS,
                staged_dir=staged_projections_dir,
                row_counts=row_counts,
                checks=projection_checks,
                failed=ProjectionsBuildFailed,
                dry_run=dry_run,
                build_state=lambda tables: ProjectionsState(
                    run_id=run_id,
                    built_at=format_utc_iso(live_as_of_utc),
                    features_run_id=features_state.run_id,
                    features_inputs=features_inputs,
                    extra_inputs=extra_inputs,
                    draftkings_sha256=dk_sha,
                    model_id=model_id,
                    projection_run_id=projection_run_id,
                    tables=tables,
                    code_sha256=code_sha,
                    numpy_version=np.__version__,
                ),
                prior_outcomes=prior_outcomes,
                float_tolerance=0.0 if rebuilt_same else SAME_FLOAT_TOLERANCE,
                determinism_error_prefix=(
                    "the published projection tables were built from the same feature files with the same code, DraftKings rules and NumPy version, so a rebuild must change nothing, but"
                    if rebuilt_same
                    else None
                ),
            )
        finally:
            shutil.rmtree(run_staging_dir, ignore_errors=True)


def verify_projection_tables(lake: LakeStore, *, deep: bool = False, snapshot: bool = False) -> tuple[int, list[str]]:
    """Verify published `data/gold/projections/` tables against `projections_state.json`, `data/gold/features/`, and checks."""
    return layer.verify_layer_tables(
        lake,
        PROJECTIONS_LAYER_SPEC,
        deep=deep,
        snapshot=snapshot,
        build_checks=lambda conn, _state: build_projection_validation_checks(
            lake.gold_projections_dir, lake.gold_features_dir, conn
        ),
        format_check_errors=True,
    )
