"""Build strictly point-in-time, walk-forward component-stacked DraftKings Classic projections into `data/gold/projections/`."""

from __future__ import annotations

import hashlib
import itertools
import json
import logging
import math
import os
import shutil
import threading
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

for _blas_var in ("OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "MKL_NUM_THREADS"):
    os.environ.setdefault(_blas_var, "1")

import duckdb
import lightgbm
import numpy as np
import polars as pl
import xgboost
from lightgbm import LGBMClassifier, LGBMRegressor
from scipy import optimize, special
from scipy.stats import qmc
from sklearn.linear_model import LogisticRegression, Ridge
from sklearn.preprocessing import StandardScaler
from xgboost import XGBClassifier, XGBRegressor

from nfl_lake.gold.features.builder import find_features_damage
from nfl_lake.gold.projections.comparison import compare_lake_vs_vendor_projections
from nfl_lake.gold.projections.config import ProjectionResearchConfig
from nfl_lake.platform import layer
from nfl_lake.platform.changes import SAME_FLOAT_TOLERANCE
from nfl_lake.platform.clock import (
    LateSwapCutoff,
    PerGameKickoffCutoff,
    as_of_polars_expr,
    ensure_utc,
    parse_strict_utc,
)
from nfl_lake.platform.draftkings import DEFAULT_DRAFTKINGS_PATH, load_draftkings_rules
from nfl_lake.platform.entities import normalize_team_expr
from nfl_lake.platform.sql import (
    ExecutionBudget,
    normalize_franchise_code_sql,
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
    hash_files_sha256,
    hash_projections_code,
    list_changed_extra_inputs,
    list_changed_features_inputs,
    recover_interrupted_layer_publish,
    replace_with_retry,
    utc_now,
)
from nfl_lake.silver.nfl.checks import CheckOutcome, CheckSeverity, DataCheck, parquet_column_types
from nfl_lake.silver.nfl.core import BuildFailed, TableSpec, finalize_layer_build

logger = logging.getLogger("nfl_lake")

MODEL_ID = "classic_walk_forward_component_stack_v2"
PROJECTION_MIN_SEASON = 2018
DEFAULT_HOLDOUT_START_SEASON = 2026
DEFAULT_HOLDOUT_START_WEEK = 13
_SKILL_POSITIONS = ("QB", "RB", "WR", "TE")
_FEATURES_TABLES_READ = ("team_game_features", "player_game_features")
_BEFORE_INACTIVES_POINTS = "projected_before_inactives_draftkings_offense_points"
# NFL clubs name their game-day inactive players 90 minutes before kickoff.
_INACTIVES_KNOWN_MINUTES_BEFORE_KICKOFF = 90
_INACTIVE_LOCK_US_OFFSET = _INACTIVES_KNOWN_MINUTES_BEFORE_KICKOFF * 60_000_000
_ROSTER_MAX_EXPECTED_ACTIVE = 98
_ROSTER_MIN_EXPECTED_ACTIVE_FOR_HIGH_INACTIVE = 80
_ROSTER_MAX_EXPECTED_INACTIVE = 20
_UNSET_TIMESTAMP_US = np.iinfo(np.int64).min
_EPOCH_UTC = datetime(1970, 1, 1, tzinfo=UTC)

_MIN_TRAIN_ROWS = 20
_META_MIN_OOS_ROWS = 200
_EQUAL_META_WEIGHTS = np.array([1.0 / 3.0, 1.0 / 3.0, 1.0 / 3.0], dtype=np.float64)
_POSTSEASON_BLOCK_WEEK = 19

_MAX_MEAN_CALIBRATION_BIAS = 0.35
_MAX_RELEVANT_MEAN_CALIBRATION_BIAS = 0.50
_SQRT_HALF_PI = math.sqrt(math.pi / 2.0)
_QUANTILE_COVERAGE_TOLERANCE = 0.06
_MIN_QUANTILE_COVERAGE_ROWS = 1000
_MIN_NAMED_CELL_COVERAGE_ROWS = 500
_QUANTILE_BUCKET_SLUGS = {"<2": "under_2", "2-5": "2_to_5"}
_QUANTILE_COVERAGE_CELLS_OUTSIDE_TOLERANCE = (
    ("<2", "p10"),
    ("<2", "p25"),
    ("<2", "p50"),
    ("2-5", "p10"),
    ("2-5", "p25"),
)
_QUANTILE_LEVELS = (0.10, 0.25, 0.50, 0.75, 0.90, 0.95)
_QUANTILE_SUFFIXES = ("p10", "p25", "p50", "p75", "p90", "p95")
_STRUCTURAL_ZERO_LOGIT = -20.0
_BERNOULLI_EXACT_MAX_UNCERTAIN = 12
_BERNOULLI_QMC_DRAWS = 1024
_BERNOULLI_MASK_CACHE: dict[int, np.ndarray] = {}
_BERNOULLI_QMC_CACHE: dict[int, np.ndarray] = {}
_BERNOULLI_CACHE_LOCK = threading.Lock()

_FORBIDDEN_LEAKAGE_COLUMNS = frozenset(
    split_names(
        "favored_by total_line team_implied_total opponent_implied_total team_vig_free_win_probability "
        "line_as_of_utc prior_games_with_expected_fantasy_points_l8 expected_total_fantasy_points_l8 "
        "expected_total_fantasy_points_l3 expected_receptions_l8 expected_total_touchdown_l8 "
        "fantasy_points_over_expected_l8"
    )
)

_TEAM_FEATURE_COLUMNS = tuple(
    dict.fromkeys(
        split_names(
            "game_id team opponent season week game_type kickoff_utc is_played is_designated_home is_neutral_site "
            "is_division_game roof_type surface team_rest_days opponent_rest_days rest_days_advantage "
            "is_short_week is_post_bye injury_report_has_game_statuses projected_starting_qb_id "
            "is_projected_qb_change projected_qb_prior_starts_l16 projected_qb_pass_epa_per_dropback_l8 "
            "projected_qb_schedule_adjusted_pass_epa_per_dropback_l8 "
            "projected_qb_rush_yards_per_game_l8 projected_qb_sack_rate_l8 projected_qb_interception_rate_l8 "
            "team_regular_qb_pass_epa_per_dropback_l16 team_projected_qb_epa_gap "
            "is_same_head_coach_as_prior_season "
            "schedule_adjusted_offense_epa_per_play_ewma schedule_adjusted_defense_epa_per_play_allowed_ewma "
            "schedule_adjusted_offense_pass_epa_per_dropback_ewma "
            "schedule_adjusted_defense_pass_epa_allowed_per_dropback_ewma "
            "schedule_adjusted_offense_points_ewma schedule_adjusted_defense_points_allowed_ewma "
            "schedule_adjusted_offense_pass_rate_ewma schedule_adjusted_offense_sack_rate_ewma "
            "schedule_adjusted_defense_sack_rate_forced_ewma "
            "ol_starters_out_or_doubtful_count opponent_edge_or_dl_starters_out_count opponent_cb_starters_out_count "
            "is_dome temperature_fahrenheit wind_speed_mph wind_gust_mph precipitation_probability "
            "off_prior_games_l3 off_prior_games_l8 off_prior_games_season "
            "off_plays_per_game_l3 off_plays_per_game_l8 off_plays_per_game_season "
            "off_neutral_pass_rate_l3 off_neutral_pass_rate_l8 off_neutral_pass_rate_season "
            "off_neutral_seconds_per_play_l8 off_pass_rate_over_expected_l3 off_pass_rate_over_expected_l8 "
            "off_pass_rate_over_expected_season off_dropbacks_per_game_l3 off_dropbacks_per_game_l8 "
            "off_dropbacks_per_game_season off_carries_per_game_l3 off_carries_per_game_l8 "
            "off_carries_per_game_season off_redzone_plays_per_game_l3 off_redzone_plays_per_game_l8 "
            "off_redzone_plays_per_game_season off_goalline_plays_per_game_l3 off_goalline_plays_per_game_l8 "
            "off_goalline_plays_per_game_season off_epa_per_play_l3 off_epa_per_play_l8 off_epa_per_play_season "
            "off_pass_epa_per_dropback_l3 off_pass_epa_per_dropback_l8 off_pass_epa_per_dropback_season "
            "off_rush_epa_per_carry_l3 off_rush_epa_per_carry_l8 off_rush_epa_per_carry_season "
            "off_points_per_game_l3 off_points_per_game_l8 off_points_per_game_season "
            "off_sack_rate_suffered_l3 off_sack_rate_suffered_l8 off_sack_rate_suffered_season off_qb_hit_rate_l8 "
            "off_interception_rate_thrown_l3 off_interception_rate_thrown_l8 off_interception_rate_thrown_season "
            "off_turnovers_per_game_l3 off_turnovers_per_game_l8 off_turnovers_per_game_season "
            "off_ftn_play_action_rate_l8 off_ftn_motion_rate_l8 off_ftn_no_huddle_rate_l8 "
            "off_ftn_qb_fault_sack_rate_l8 "
            "def_draftkings_dst_points_per_game_l3 def_draftkings_dst_points_per_game_l8 "
            "def_draftkings_dst_points_per_game_season def_points_allowed_excluding_offense_per_game_l3 "
            "def_points_allowed_excluding_offense_per_game_l8 def_points_allowed_excluding_offense_per_game_season "
            "def_sacks_per_game_l3 def_sacks_per_game_l8 def_sacks_per_game_season "
            "def_sack_rate_forced_l3 def_sack_rate_forced_l8 def_sack_rate_forced_season "
            "def_interceptions_per_game_l3 def_interceptions_per_game_l8 def_interceptions_per_game_season "
            "def_fumble_recoveries_per_game_l3 def_fumble_recoveries_per_game_l8 def_fumble_recoveries_per_game_season "
            "def_takeaways_per_game_l3 def_takeaways_per_game_l8 def_takeaways_per_game_season "
            "def_td_and_safety_events_per_game_l16 "
            "def_epa_per_play_allowed_l3 def_epa_per_play_allowed_l8 def_epa_per_play_allowed_season "
            "def_pass_epa_allowed_per_dropback_l3 def_pass_epa_allowed_per_dropback_l8 "
            "def_pass_epa_allowed_per_dropback_season def_rush_epa_allowed_per_carry_l3 "
            "def_rush_epa_allowed_per_carry_l8 def_rush_epa_allowed_per_carry_season "
            "def_redzone_td_rate_allowed_l3 def_redzone_td_rate_allowed_l8 def_redzone_td_rate_allowed_season "
            "def_pass_rate_over_expected_faced_l8 def_pfr_linebacker_safety_yards_allowed_l8 "
            "def_ftn_blitz_rate_l8 def_ftn_box_defenders_l8 def_pfr_pressure_rate_l8 "
            "def_pfr_missed_tackle_rate_l8 combined_neutral_seconds_per_play_l8 "
            "opponent_off_plays_per_game_l8 opponent_off_neutral_seconds_per_play_l8 "
            "opponent_off_dropbacks_per_game_l8 opponent_off_sack_rate_suffered_l8 opponent_off_qb_hit_rate_l8 "
            "opponent_off_interception_rate_thrown_l8 opponent_off_turnovers_per_game_l8 "
            "opponent_off_points_per_game_l8 opponent_off_epa_per_play_l8 "
            "opponent_off_pass_epa_per_dropback_l8 opponent_off_rush_epa_per_carry_l8 "
            "opponent_is_projected_qb_change opponent_projected_qb_pass_epa_per_dropback_l8 "
            "opponent_projected_qb_schedule_adjusted_pass_epa_per_dropback_l8 "
            "opponent_projected_qb_sack_rate_l8 opponent_projected_qb_interception_rate_l8 "
            "opponent_ol_starters_out_or_doubtful_count opponent_is_same_head_coach_as_prior_season "
            "opponent_schedule_adjusted_offense_epa_per_play_ewma "
            "opponent_schedule_adjusted_defense_epa_per_play_allowed_ewma "
            "opponent_schedule_adjusted_offense_pass_epa_per_dropback_ewma "
            "opponent_schedule_adjusted_defense_pass_epa_allowed_per_dropback_ewma "
            "opponent_schedule_adjusted_offense_points_ewma opponent_schedule_adjusted_defense_points_allowed_ewma "
            "opponent_schedule_adjusted_offense_pass_rate_ewma opponent_schedule_adjusted_offense_sack_rate_ewma "
            "opponent_schedule_adjusted_defense_sack_rate_forced_ewma "
            "opponent_off_ftn_play_action_rate_l8 opponent_off_ftn_qb_fault_sack_rate_l8 "
            "opponent_def_draftkings_dst_points_per_game_l8 opponent_def_points_allowed_excluding_offense_per_game_l8 "
            "opponent_def_sacks_per_game_l8 opponent_def_sack_rate_forced_l8 opponent_def_interceptions_per_game_l8 "
            "opponent_def_fumble_recoveries_per_game_l8 opponent_def_takeaways_per_game_l8 opponent_def_epa_per_play_allowed_l8 "
            "opponent_def_pass_epa_allowed_per_dropback_l8 opponent_def_rush_epa_allowed_per_carry_l8 "
            "opponent_def_redzone_td_rate_allowed_l8 opponent_def_pass_rate_over_expected_faced_l8 "
            "opponent_def_pfr_linebacker_safety_yards_allowed_l8 opponent_def_ftn_blitz_rate_l8 "
            "opponent_def_ftn_box_defenders_l8 opponent_def_pfr_pressure_rate_l8 opponent_def_pfr_missed_tackle_rate_l8 "
            "realized_dst_sacks realized_dst_interceptions realized_dst_fumble_recoveries realized_dst_safeties "
            "realized_dst_touchdowns realized_dst_blocked_kicks realized_dst_two_point_returns "
            "realized_points_allowed_excluding_offense realized_draftkings_dst_points "
            "realized_team_proe realized_team_seconds_per_play realized_team_pass_epa realized_team_rush_epa"
        )
    )
)

_PLAYER_FEATURE_COLUMNS = tuple(
    dict.fromkeys(
        split_names(
            "game_id gsis_id full_name season week game_type kickoff_utc team opponent is_played classic_position "
            "age_years seasons_since_rookie draft_round draft_pick player_weight_pounds "
            "on_active_roster report_status practice_status is_resting_veteran injury_report_has_game_statuses "
            "injury_category is_injured_reserve_designated_return is_gameday_inactive "
            "wednesday_practice_status thursday_practice_status friday_practice_status practice_trajectory_score "
            "played_on_injury_report_last_week missed_previous_game_with_injury games_since_last_injury_absence "
            "team_active_offense_candidates position_active_candidates "
            "depth_source_kind position_order_rank is_listed_fullback is_listed_starter available_position_order_rank "
            "is_available_listed_starter is_newly_promoted_starter is_projected_starting_qb "
            "higher_ranked_teammate_out_or_doubtful consecutive_team_games_missed is_same_team_as_prior_season "
            "prior_offense_games_l3 prior_offense_games_l8 prior_offense_games_season "
            "prior_candidate_played_offense_rate_l8 special_teams_snap_share_l8 special_teams_snap_share_ewma "
            "offense_snaps_l1 offense_snaps_l3 offense_snaps_l8 offense_snaps_season offense_snaps_ewma "
            "offense_snap_share_l1 offense_snap_share_l3 offense_snap_share_l8 offense_snap_share_season "
            "offense_snap_share_ewma "
            "team_vacated_target_share_l4 team_vacated_air_yards_share_l4 team_vacated_carry_share_l4 "
            "same_position_vacated_snap_share_l4 same_position_returning_carry_share "
            "same_position_returning_snap_share same_position_returning_target_share "
            "renormalized_vacated_carry_share_gain "
            "pass_attempts_l1 pass_attempts_l3 pass_attempts_l8 pass_attempts_season pass_attempts_ewma "
            "completions_l1 completions_l3 completions_l8 completions_season completions_ewma completion_rate_l8 "
            "passing_yards_l1 passing_yards_l3 passing_yards_l8 passing_yards_season passing_yards_ewma "
            "yards_per_attempt_l8 passing_tds_l1 passing_tds_l3 passing_tds_l8 passing_tds_season passing_tds_ewma "
            "passing_interceptions_l1 passing_interceptions_l3 passing_interceptions_l8 passing_interceptions_season "
            "passing_interceptions_ewma passing_air_yards_l1 passing_air_yards_l3 passing_air_yards_l8 "
            "passing_air_yards_season passing_air_yards_ewma passing_epa_per_dropback_l8 "
            "completion_rate_over_expected_l8 carries_l1 carries_l3 carries_l8 carries_season carries_ewma "
            "team_carry_share_l1 team_carry_share_l3 team_carry_share_l8 team_carry_share_season team_carry_share_ewma "
            "rushing_yards_l1 rushing_yards_l3 rushing_yards_l8 rushing_yards_season rushing_yards_ewma "
            "yards_per_carry_l8 rushing_tds_l1 rushing_tds_l3 rushing_tds_l8 rushing_tds_season rushing_tds_ewma "
            "rushing_epa_per_carry_l8 targets_l1 targets_l3 targets_l8 targets_season targets_ewma "
            "receiving_target_share_l1 receiving_target_share_l3 receiving_target_share_l8 "
            "receiving_target_share_season receiving_target_share_ewma "
            "receptions_l1 receptions_l3 receptions_l8 receptions_season receptions_ewma catch_rate_l8 "
            "receiving_yards_l1 receiving_yards_l3 receiving_yards_l8 receiving_yards_season receiving_yards_ewma "
            "yards_per_target_l8 receiving_tds_l1 receiving_tds_l3 receiving_tds_l8 receiving_tds_season "
            "receiving_tds_ewma receiving_epa_per_target_l8 "
            "air_yards_share_l1 air_yards_share_l3 air_yards_share_l8 air_yards_share_season air_yards_share_ewma "
            "weighted_opportunity_rating_l1 weighted_opportunity_rating_l3 weighted_opportunity_rating_l8 "
            "weighted_opportunity_rating_season weighted_opportunity_rating_ewma "
            "redzone_pass_attempts_l8 inside_10_pass_attempts_l8 redzone_carries_l8 goalline_carries_l8 "
            "redzone_targets_l8 inside_10_targets_l8 endzone_target_share_l8 average_depth_of_target_l8 "
            "team_redzone_opportunity_share_l8 ftn_first_read_target_share_l8 ftn_checkdown_target_rate_l8 "
            "ftn_screen_target_rate_l8 ftn_qb_interception_worthy_rate_l8 ftn_qb_sneaks_per_game_l8 "
            "ftn_catchable_target_rate_l8 ftn_contested_target_rate_l8 ftn_play_action_pass_rate_l8 "
            "ftn_qb_fault_sack_rate_l8 "
            "prior_games_with_ngs_passing_l8 ngs_passing_aggressiveness_l8 ngs_passing_time_to_throw_seconds_l8 "
            "prior_games_with_ngs_rushing_l8 ngs_rushing_yards_over_expected_per_carry_l8 "
            "ngs_rushing_expected_yards_l8 ngs_rushing_eight_box_rate_l8 "
            "prior_games_with_ngs_receiving_l8 ngs_receiving_separation_yards_l8 ngs_receiving_cushion_yards_l8 "
            "ngs_receiving_expected_yards_after_catch_l8 ngs_yards_after_catch_over_expected_l8 "
            "prior_games_with_pfr_passing_l8 pfr_passing_pressure_rate_l8 pfr_passing_bad_throw_rate_l8 "
            "prior_games_with_pfr_rushing_l8 pfr_rushing_yards_after_contact_per_carry_l8 "
            "pfr_rushing_yards_before_contact_per_carry_l8 "
            "prior_games_with_pfr_receiving_l8 pfr_receiving_drop_rate_l8 "
            "pbp_opportunity_points_l3 pbp_opportunity_points_l8 pbp_opportunity_points_ewma "
            "pbp_expected_tds_l8 pbp_expected_receptions_l8 draftkings_points_over_pbp_opportunity_l8 "
            "draftkings_offense_points_l1 draftkings_offense_points_l3 draftkings_offense_points_l8 "
            "draftkings_offense_points_season draftkings_offense_points_ewma "
            "draftkings_offense_points_standard_deviation_l8 draftkings_offense_points_max_l8 "
            "hit_300_passing_yards_rate_l16 hit_100_rushing_yards_rate_l16 hit_100_receiving_yards_rate_l16 "
            "is_designated_home is_neutral_site is_division_game roof_type surface team_rest_days rest_days_advantage "
            "is_dome temperature_fahrenheit wind_speed_mph wind_gust_mph precipitation_probability "
            "is_projected_qb_change projected_qb_pass_epa_per_dropback_l8 "
            "projected_qb_schedule_adjusted_pass_epa_per_dropback_l8 "
            "team_regular_qb_pass_epa_per_dropback_l16 team_projected_qb_epa_gap is_same_head_coach_as_prior_season "
            "ol_starters_out_or_doubtful_count opponent_edge_or_dl_starters_out_count "
            "opponent_cb_starters_out_count combined_neutral_seconds_per_play_l8 "
            "team_off_plays_per_game_l8 team_off_neutral_pass_rate_l8 team_off_pass_rate_over_expected_l8 "
            "team_off_pass_epa_per_dropback_l8 team_off_goalline_plays_per_game_l8 "
            "team_off_neutral_seconds_per_play_l8 team_off_ftn_play_action_rate_l8 team_off_ftn_motion_rate_l8 "
            "team_off_ftn_no_huddle_rate_l8 "
            "team_schedule_adjusted_offense_epa_per_play_ewma "
            "team_schedule_adjusted_offense_pass_epa_per_dropback_ewma "
            "team_schedule_adjusted_offense_points_ewma team_schedule_adjusted_offense_pass_rate_ewma "
            "team_schedule_adjusted_offense_sack_rate_ewma "
            "opponent_def_epa_per_play_allowed_l8 opponent_def_pass_epa_allowed_per_dropback_l8 "
            "opponent_def_rush_epa_allowed_per_carry_l8 opponent_def_sack_rate_forced_l8 "
            "opponent_def_pass_rate_over_expected_faced_l8 opponent_def_pfr_pressure_rate_l8 "
            "opponent_def_pfr_missed_tackle_rate_l8 opponent_def_ftn_blitz_rate_l8 opponent_def_ftn_box_defenders_l8 "
            "opponent_def_same_position_draftkings_points_allowed_per_game_l8 "
            "opponent_def_same_position_targets_allowed_per_game_l8 "
            "opponent_def_rb_rushing_yards_allowed_per_game_l8 "
            "opponent_def_pfr_linebacker_safety_yards_allowed_l8 "
            "opponent_schedule_adjusted_defense_epa_per_play_allowed_ewma "
            "opponent_schedule_adjusted_defense_pass_epa_allowed_per_dropback_ewma "
            "opponent_schedule_adjusted_defense_points_allowed_ewma "
            "opponent_schedule_adjusted_defense_sack_rate_forced_ewma "
            "realized_played_offense_snap realized_offense_snaps realized_offense_snap_share "
            "realized_pass_attempts realized_completions realized_passing_yards realized_passing_tds "
            "realized_passing_interceptions realized_carries realized_rushing_yards realized_rushing_tds "
            "realized_targets realized_receptions realized_receiving_yards realized_receiving_tds "
            "realized_fumbles_lost_total realized_two_point_conversions "
            "realized_return_and_offensive_fumble_recovery_tds realized_draftkings_offense_points"
        )
    )
)

_STAGE2_TEAM_FEATURE_COLUMNS = tuple(
    dict.fromkeys(
        split_names(
            "game_id team opponent season week game_type kickoff_utc is_played is_designated_home "
            "is_projected_qb_change def_points_allowed_excluding_offense_per_game_l8 "
            "def_draftkings_dst_points_per_game_l8 realized_points_allowed_excluding_offense "
            "realized_draftkings_dst_points"
        )
    )
)

_STAGE2_PLAYER_FEATURE_COLUMNS = tuple(
    dict.fromkeys(
        split_names(
            "game_id gsis_id full_name team opponent classic_position season week game_type kickoff_utc is_played "
            "on_active_roster report_status injury_report_has_game_statuses is_listed_fullback "
            "prior_offense_games_l8 average_depth_of_target_l8 redzone_targets_l8 goalline_carries_l8 "
            "draftkings_offense_points_l8 realized_played_offense_snap realized_pass_attempts "
            "realized_passing_yards realized_carries realized_rushing_yards realized_targets "
            "realized_receiving_yards realized_draftkings_offense_points"
        )
    )
)


class ProjectionsBuildFailed(BuildFailed):
    """Raised when staged projection checks fail or a build precondition is unmet."""

    layer = "gold/projections"


ProjectionModelRunner = Callable[[Path, Path, str, str], dict[str, int]]


def _col_float(df: pl.DataFrame, name: str, default: float = float("nan")) -> np.ndarray:
    if name not in df.columns:
        return np.full(len(df), default, dtype=np.float64)
    return df[name].cast(pl.Float64).fill_null(default).to_numpy().astype(np.float64, copy=False)


def _col_bool(df: pl.DataFrame, name: str) -> np.ndarray:
    if name not in df.columns:
        return np.zeros(len(df), dtype=np.float64)
    return df[name].fill_null(False).to_numpy().astype(np.float64)


def _col_str(df: pl.DataFrame, name: str, default: str = "") -> np.ndarray:
    if name not in df.columns:
        return np.full(len(df), default, dtype=object)
    return df[name].fill_null(default).to_numpy()


def _normalize_zero(values: np.ndarray) -> np.ndarray:
    arr = np.asarray(values, dtype=np.float64)
    return np.where(arr == 0.0, 0.0, arr)


def _solve_2x2_ols(x: np.ndarray, y: np.ndarray, min_c0: float, l2: float) -> tuple[float, float] | None:
    if len(x) < 10:
        return None
    s00 = float(len(x))
    s01 = float(np.sum(x))
    s11 = float(np.dot(x, x)) + l2
    b0 = float(np.sum(y))
    b1 = float(np.dot(x, y))
    det = s00 * s11 - s01 * s01
    if abs(det) <= 1e-12:
        return None
    c0 = max(min_c0, (s11 * b0 - s01 * b1) / det)
    c1 = max(0.0, (s00 * b1 - s01 * b0) / det)
    return c0, c1


def _compute_effective_depth_features(
    p_game: np.ndarray,
    p_team: np.ndarray,
    p_pos: np.ndarray,
    p_gsis: np.ndarray,
    orig_rank: np.ndarray,
    has_chart: np.ndarray,
    orig_is_starter: np.ndarray,
    orig_is_proj_qb: np.ndarray,
    orig_higher_out: np.ndarray,
    unavail: np.ndarray,
) -> dict[str, np.ndarray]:
    n = len(p_game)
    is_qb = p_pos == "QB"
    starter_slots = np.where(p_pos == "WR", 3.0, 1.0)
    frame = pl.DataFrame(
        {
            "_row": np.arange(n, dtype=np.int64),
            "game_id": p_game,
            "team": p_team,
            "pos": p_pos,
            "gsis_id": p_gsis,
            "orig_rank": orig_rank,
            "has_chart": has_chart > 0.5,
            "orig_starter": orig_is_starter > 0.5,
            "orig_proj_qb": orig_is_proj_qb > 0.5,
            "orig_higher_out": orig_higher_out > 0.5,
            "unavail": unavail,
            "starter_slots": starter_slots,
        }
    )
    frame = frame.with_columns(
        pl.col("has_chart").any().over(["game_id", "team"]).alias("_team_has_chart"),
        (pl.col("orig_proj_qb") & pl.col("unavail")).any().over(["game_id", "team"]).alias("_orig_qb_unavail"),
    )
    ranked = (
        frame.sort(["game_id", "team", "pos", "unavail", "orig_rank", "gsis_id"])
        .with_columns(
            (pl.int_range(pl.len()).over(["game_id", "team", "pos"]) + 1).cast(pl.Float64).alias("_avail_rank")
        )
        .sort(["game_id", "team", "pos", "orig_rank", "gsis_id"])
        .with_columns(
            (
                pl.col("unavail").cast(pl.Int32).cum_sum().shift(1, fill_value=0).over(["game_id", "team", "pos"]) > 0
            ).alias("_higher_unavail")
        )
        .sort("_row")
    )
    avail_rank = ranked["_avail_rank"].to_numpy()
    eff_rank = np.where(unavail, orig_rank, avail_rank)
    team_has_chart = ranked["_team_has_chart"].to_numpy()
    orig_qb_unavail = ranked["_orig_qb_unavail"].to_numpy()
    higher_unavail = ranked["_higher_unavail"].to_numpy()

    eff_is_starter = np.where(
        unavail,
        orig_is_starter > 0.5,
        np.where(team_has_chart, eff_rank <= starter_slots, orig_is_starter > 0.5),
    )
    eff_is_proj_qb = orig_is_proj_qb > 0.5
    promote_backup_qb = is_qb & (~unavail) & orig_qb_unavail & (eff_rank == 1.0)
    eff_is_proj_qb = np.where(promote_backup_qb, True, eff_is_proj_qb)
    eff_is_starter = np.where(promote_backup_qb, True, eff_is_starter)

    eff_higher_out = (orig_higher_out > 0.5) | higher_unavail
    return {
        "eff_rank": eff_rank.astype(np.float64),
        "inv_rank": 1.0 / np.maximum(eff_rank, 1.0),
        "is_r1": (eff_rank == 1.0).astype(np.float64),
        "is_r2": (eff_rank == 2.0).astype(np.float64),
        "is_r3": (eff_rank == 3.0).astype(np.float64),
        "is_starter": eff_is_starter.astype(np.float64),
        "is_proj_qb": eff_is_proj_qb.astype(np.float64),
        "higher_out": eff_higher_out.astype(np.float64),
    }


def _compute_team_change_flags(
    p_gsis: np.ndarray,
    p_team: np.ndarray,
    p_season: np.ndarray,
    p_ko_us: np.ndarray,
    p_played: np.ndarray,
    p_snapped: np.ndarray,
) -> tuple[np.ndarray, np.ndarray]:
    n = len(p_gsis)
    in_season = np.zeros(n, dtype=np.float64)
    offseason = np.zeros(n, dtype=np.float64)
    last_played: dict[str, tuple[int, str, int]] = {}
    for i in range(n):
        gid = str(p_gsis[i])
        team = str(p_team[i])
        season = int(p_season[i])
        ko = int(p_ko_us[i])
        prev = last_played.get(gid)
        if prev is not None and prev[0] < ko and prev[1] != team:
            if prev[2] == season:
                in_season[i] = 1.0
            elif prev[2] < season:
                offseason[i] = 1.0
        if bool(p_played[i]) and p_snapped[i] > 0.5 and (prev is None or ko >= prev[0]):
            last_played[gid] = (ko, team, season)
    return in_season, offseason


@dataclass(frozen=True)
class _WalkForwardBlock:
    season: int
    block_week: int
    is_unplayed: bool
    eval_idx: np.ndarray
    min_ko_us: int


def _build_walk_forward_blocks(
    target_mask: np.ndarray,
    seasons: np.ndarray,
    weeks: np.ndarray,
    game_types: np.ndarray,
    played: np.ndarray,
    ko_us: np.ndarray,
) -> list[_WalkForwardBlock]:
    idx = np.flatnonzero(target_mask)
    if len(idx) == 0:
        return []
    b_season = seasons[idx].astype(np.int64)
    b_week = np.where(game_types[idx] != "REG", _POSTSEASON_BLOCK_WEEK, ((weeks[idx] - 1) // 4) * 4 + 1).astype(
        np.int64
    )
    b_unplayed = (~played[idx]).astype(np.int64)
    order = np.lexsort((idx, b_unplayed, b_week, b_season))
    s_idx = idx[order]
    s_seas, s_wk, s_unp = b_season[order], b_week[order], b_unplayed[order]
    splits = np.flatnonzero((s_seas[1:] != s_seas[:-1]) | (s_wk[1:] != s_wk[:-1]) | (s_unp[1:] != s_unp[:-1])) + 1
    starts = np.concatenate((np.array([0], dtype=np.intp), splits))
    ends = np.concatenate((splits, np.array([len(s_idx)], dtype=np.intp)))
    blocks = [
        _WalkForwardBlock(
            season=int(s_seas[st]),
            block_week=int(s_wk[st]),
            is_unplayed=bool(s_unp[st]),
            eval_idx=np.sort(s_idx[st:en]),
            min_ko_us=int(np.min(ko_us[s_idx[st:en]])),
        )
        for st, en in zip(starts, ends, strict=True)
    ]
    blocks.sort(key=lambda b: (b.min_ko_us, b.season, b.block_week, int(b.is_unplayed)))
    return blocks


def _fit_simplex_meta_weights(
    oos_preds: np.ndarray,
    y_true: np.ndarray,
    *,
    task: str,
    sample_weight: np.ndarray | None = None,
) -> np.ndarray:
    if len(y_true) < _META_MIN_OOS_ROWS:
        return _EQUAL_META_WEIGHTS.copy()
    if sample_weight is not None:
        w_s = np.maximum(np.asarray(sample_weight, dtype=np.float64), 0.0)
        w_sum = float(np.sum(w_s))
        w_norm = (w_s / w_sum) if w_sum > 1e-12 else np.full(len(y_true), 1.0 / len(y_true), dtype=np.float64)
    else:
        w_norm = np.full(len(y_true), 1.0 / len(y_true), dtype=np.float64)
    if task == "binary":

        def _loss(w: np.ndarray) -> float:
            p = np.clip(oos_preds @ w, 1e-6, 1.0 - 1e-6)
            return float(-np.sum(w_norm * (y_true * np.log(p) + (1.0 - y_true) * np.log(1.0 - p))))

    else:

        def _loss(w: np.ndarray) -> float:
            diff = (oos_preds @ w) - y_true
            return float(np.sum(w_norm * diff * diff))

    res = optimize.minimize(
        _loss,
        _EQUAL_META_WEIGHTS.copy(),
        method="SLSQP",
        bounds=[(0.0, 1.0)] * 3,
        constraints=[{"type": "eq", "fun": lambda w: float(np.sum(w) - 1.0)}],
        options={"ftol": 1e-8, "maxiter": 60},
    )
    if not res.success or not np.all(np.isfinite(res.x)):
        return _EQUAL_META_WEIGHTS.copy()
    w = np.maximum(np.asarray(res.x, dtype=np.float64), 0.0)
    total = float(np.sum(w))
    return _EQUAL_META_WEIGHTS.copy() if total <= 1e-12 else w / total


@dataclass
class _StackedWalkForwardResult:
    projected: np.ndarray
    oof_projected: np.ndarray
    oof_valid: np.ndarray
    counterfactual_projected: dict[str, np.ndarray]


@dataclass(frozen=True)
class _TargetFitSpec:
    key: str
    X: np.ndarray
    y: np.ndarray
    ko_us: np.ndarray
    blocks: Sequence[_WalkForwardBlock]
    eligible_train: np.ndarray
    task: str = "regression"
    objective: str = "regression"
    tweedie_variance_power: float = 1.35
    sample_weight: np.ndarray | None = None
    row_seasons: np.ndarray | None = None
    half_life_seasons: float | None = None
    glm_l2_per_row: float = 0.25
    glm_l2_scale: float = 1.0
    monotone: Sequence[int] | None = None
    n_estimators: int = 70
    max_depth: int = 5
    num_leaves: int = 23
    min_child_samples_floor: int | None = None
    reg_lambda_tree: float = 1.0
    learning_rate: float = 0.06
    ridge_only: bool = False
    fallback_value: float = 0.0
    clip_bounds: tuple[float | None, float | None] = (None, None)
    counterfactuals: Mapping[str, tuple[np.ndarray, np.ndarray]] | None = None


@dataclass(frozen=True)
class _BlockBaseFitResult:
    key: str
    block_idx: int
    end: int
    te_idx: np.ndarray
    base_te: np.ndarray | None
    cf_bases: dict[str, tuple[np.ndarray, np.ndarray]]
    cf_positions: dict[str, np.ndarray]
    const_val: float | None


def _clip_with_bounds(arr: np.ndarray, clip_bounds: tuple[float | None, float | None]) -> np.ndarray:
    lo_bound, hi_bound = clip_bounds
    out = arr
    if lo_bound is not None:
        out = np.maximum(out, lo_bound)
    if hi_bound is not None:
        out = np.minimum(out, hi_bound)
    return out


def _fit_single_block_base(
    spec: _TargetFitSpec,
    block_idx: int,
    cf_lookup: Mapping[str, Mapping[int, int]],
) -> _BlockBaseFitResult:
    blk = spec.blocks[block_idx]
    te_idx = blk.eval_idx
    end = int(np.searchsorted(spec.ko_us, blk.min_ko_us, side="left"))
    tr_mask = spec.eligible_train[:end]
    tr_indices = np.flatnonzero(tr_mask)
    n_tr = len(tr_indices)

    cf_slices: dict[str, tuple[np.ndarray, np.ndarray]] = {}
    cf_positions: dict[str, np.ndarray] = {}
    if spec.counterfactuals:
        for cf_name, (_, X_cf) in spec.counterfactuals.items():
            lkp = cf_lookup[cf_name]
            row_pairs = [(i, lkp[int(r)]) for i, r in enumerate(te_idx) if int(r) in lkp]
            if row_pairs:
                cf_pos = np.array([p[1] for p in row_pairs], dtype=np.intp)
                cf_positions[cf_name] = cf_pos
                cf_slices[cf_name] = (cf_pos, X_cf[cf_pos])

    if n_tr < _MIN_TRAIN_ROWS:
        fb = spec.fallback_value
        if n_tr > 0:
            if spec.sample_weight is not None:
                w_sub = np.maximum(spec.sample_weight[tr_indices], 0.0)
                w_sum = float(np.sum(w_sub))
                fb = (
                    float(np.dot(spec.y[tr_indices], w_sub) / w_sum)
                    if w_sum > 0.0
                    else float(np.mean(spec.y[tr_indices]))
                )
            else:
                fb = float(np.mean(spec.y[tr_indices]))
        fb = float(_clip_with_bounds(np.array([fb], dtype=np.float64), spec.clip_bounds)[0])
        return _BlockBaseFitResult(spec.key, block_idx, end, te_idx, None, {}, cf_positions, fb)

    X_tr = spec.X[tr_indices]
    y_tr = spec.y[tr_indices]
    w_tr = (
        np.maximum(spec.sample_weight[tr_indices], 1e-6)
        if spec.sample_weight is not None
        else np.ones(n_tr, dtype=np.float64)
    )
    if spec.row_seasons is not None and spec.half_life_seasons is not None:
        age_s = np.maximum(float(blk.season) - spec.row_seasons[tr_indices].astype(np.float64), 0.0)
        w_tr = w_tr * np.power(0.5, age_s / spec.half_life_seasons)
        w_tr = np.maximum(w_tr / max(float(np.mean(w_tr)), 1e-9), 1e-4)
    w_tr_arg: np.ndarray | None = None if (spec.sample_weight is None and spec.row_seasons is None) else w_tr
    X_te = spec.X[te_idx]

    mono_list = list(spec.monotone) if spec.monotone is not None else None
    mono_tuple = tuple(spec.monotone) if spec.monotone is not None else None
    if spec.task == "binary":
        base_min_child = min(12, max(4, n_tr // 60))
        if spec.min_child_samples_floor is not None:
            min_child = min(max(4, n_tr // 20), max(base_min_child, spec.min_child_samples_floor))
        else:
            min_child = base_min_child
        xgb_mcw = float(min(1.5, max(0.4, float(n_tr) / 2500.0)))
    else:
        base_min_child = min(25, max(4, n_tr // 35))
        if spec.min_child_samples_floor is not None:
            min_child = min(max(4, n_tr // 20), max(base_min_child, spec.min_child_samples_floor))
            xgb_mcw = min(
                max(2.0, float(n_tr) / 30.0),
                max(min(10.0, max(2.0, float(n_tr) / 60.0)), 0.5 * float(spec.min_child_samples_floor)),
            )
        else:
            min_child = base_min_child
            xgb_mcw = float(min(10, max(2, n_tr // 60)))

    fit_kw = {"sample_weight": w_tr_arg} if w_tr_arg is not None else {}

    med = np.zeros(X_tr.shape[1], dtype=np.float64)
    valid_cols = np.any(np.isfinite(X_tr), axis=0)
    if np.any(valid_cols):
        med[valid_cols] = np.nanmedian(X_tr[:, valid_cols], axis=0)
    X_tr_imp = np.where(np.isfinite(X_tr), X_tr, med)
    scaler = StandardScaler()
    scl_clip = 10.0 if spec.task == "binary" else 4.0
    X_tr_scl = np.clip(scaler.fit_transform(X_tr_imp), -scl_clip, scl_clip)

    if spec.task != "binary" and spec.ridge_only:
        glm_m = Ridge(alpha=max(5.0, spec.glm_l2_per_row * spec.glm_l2_scale * n_tr), random_state=42)
        glm_m.fit(X_tr_scl, y_tr, **fit_kw)

        def _predict_ridge(X_ev: np.ndarray) -> np.ndarray:
            X_ev_scl = np.clip(scaler.transform(np.where(np.isfinite(X_ev), X_ev, med)), -scl_clip, scl_clip)
            p3 = _clip_with_bounds(glm_m.predict(X_ev_scl), spec.clip_bounds)
            return np.column_stack([p3, p3, p3]).astype(np.float64)

        base_te = _predict_ridge(X_te)
        cf_bases = {cf_name: (cf_pos, _predict_ridge(X_cf_blk)) for cf_name, (cf_pos, X_cf_blk) in cf_slices.items()}
        return _BlockBaseFitResult(spec.key, block_idx, end, te_idx, base_te, cf_bases, cf_positions, None)

    is_tweedie = spec.task != "binary" and spec.objective == "tweedie"
    if is_tweedie and float(np.max(y_tr)) <= 1e-12:
        const_v = float(_clip_with_bounds(np.array([0.0], dtype=np.float64), spec.clip_bounds)[0])
        return _BlockBaseFitResult(spec.key, block_idx, end, te_idx, None, {}, cf_positions, const_v)

    if spec.task == "binary":
        y_bin = (y_tr > 0.5).astype(np.int32)
        pos_rate = float(np.mean(y_bin))
        if pos_rate <= 0.0 or pos_rate >= 1.0:
            const_p = float(_clip_with_bounds(np.array([pos_rate], dtype=np.float64), spec.clip_bounds)[0])
            return _BlockBaseFitResult(spec.key, block_idx, end, te_idx, None, {}, cf_positions, const_p)
        lgb_m = LGBMClassifier(
            n_estimators=spec.n_estimators,
            learning_rate=spec.learning_rate,
            num_leaves=spec.num_leaves,
            max_depth=spec.max_depth,
            min_child_samples=min_child,
            subsample=0.8,
            subsample_freq=1,
            colsample_bytree=0.8,
            reg_alpha=0.1,
            reg_lambda=spec.reg_lambda_tree,
            monotone_constraints=mono_list,
            deterministic=True,
            force_col_wise=True,
            n_jobs=1,
            random_state=42,
            verbose=-1,
        )
        xgb_m = XGBClassifier(
            n_estimators=spec.n_estimators,
            learning_rate=spec.learning_rate,
            max_depth=max(3, spec.max_depth - 1),
            min_child_weight=xgb_mcw,
            subsample=0.8,
            colsample_bytree=0.8,
            reg_alpha=0.1,
            reg_lambda=max(1.0, spec.reg_lambda_tree),
            monotone_constraints=mono_tuple,
            tree_method="hist",
            eval_metric="logloss",
            nthread=1,
            seed=42,
            verbosity=0,
        )
        glm_m = LogisticRegression(
            alpha=max(0.5, spec.glm_l2_per_row * spec.glm_l2_scale), max_iter=300, solver="lbfgs", random_state=42
        )
        y_fit = y_bin
        y_glm = y_bin
    else:
        y_fit = np.maximum(y_tr, 0.0) if is_tweedie else y_tr
        lgb_kw: dict[str, Any] = {}
        xgb_kw: dict[str, Any] = {}
        if is_tweedie:
            lgb_kw = {"objective": "tweedie", "tweedie_variance_power": spec.tweedie_variance_power}
            xgb_kw = {"objective": "reg:tweedie", "tweedie_variance_power": spec.tweedie_variance_power}
        lgb_m = LGBMRegressor(
            n_estimators=spec.n_estimators,
            learning_rate=spec.learning_rate,
            num_leaves=spec.num_leaves,
            max_depth=spec.max_depth,
            min_child_samples=min_child,
            subsample=0.8,
            subsample_freq=1,
            colsample_bytree=0.8,
            reg_alpha=0.1,
            reg_lambda=spec.reg_lambda_tree,
            monotone_constraints=mono_list,
            deterministic=True,
            force_col_wise=True,
            n_jobs=1,
            random_state=42,
            verbose=-1,
            **lgb_kw,
        )
        xgb_m = XGBRegressor(
            n_estimators=spec.n_estimators,
            learning_rate=spec.learning_rate,
            max_depth=max(3, spec.max_depth - 1),
            min_child_weight=xgb_mcw,
            subsample=0.8,
            colsample_bytree=0.8,
            reg_alpha=0.1,
            reg_lambda=max(2.0, spec.reg_lambda_tree),
            monotone_constraints=mono_tuple,
            tree_method="hist",
            nthread=1,
            seed=42,
            verbosity=0,
            **xgb_kw,
        )
        glm_m = Ridge(alpha=max(3.0, spec.glm_l2_per_row * spec.glm_l2_scale * n_tr), random_state=42)
        y_glm = y_fit

    lgb_m.fit(X_tr, y_fit, **fit_kw)
    xgb_m.fit(X_tr, y_fit, **fit_kw)
    glm_m.fit(X_tr_scl, y_glm, **fit_kw)

    def _predict_base(X_ev: np.ndarray) -> np.ndarray:
        X_ev_scl = np.clip(scaler.transform(np.where(np.isfinite(X_ev), X_ev, med)), -scl_clip, scl_clip)
        if spec.task == "binary":
            p1 = lgb_m.predict_proba(X_ev)[:, 1]
            p2 = xgb_m.predict_proba(X_ev)[:, 1]
            p3 = glm_m.predict_proba(X_ev_scl)[:, 1]
        else:
            p1 = _clip_with_bounds(lgb_m.predict(X_ev), spec.clip_bounds)
            p2 = _clip_with_bounds(xgb_m.predict(X_ev), spec.clip_bounds)
            p3 = _clip_with_bounds(glm_m.predict(X_ev_scl), spec.clip_bounds)
        return np.column_stack([p1, p2, p3]).astype(np.float64)

    base_te = _predict_base(X_te)
    cf_bases = {cf_name: (cf_pos, _predict_base(X_cf_blk)) for cf_name, (cf_pos, X_cf_blk) in cf_slices.items()}
    return _BlockBaseFitResult(spec.key, block_idx, end, te_idx, base_te, cf_bases, cf_positions, None)


def _assemble_target_phase2(
    spec: _TargetFitSpec,
    block_results: Sequence[_BlockBaseFitResult],
) -> _StackedWalkForwardResult:
    n_rows = len(spec.y)
    pred = np.full(n_rows, spec.fallback_value, dtype=np.float64)
    oof_base = np.zeros((n_rows, 3), dtype=np.float64)
    oof_pred = np.full(n_rows, np.nan, dtype=np.float64)
    oof_valid = np.zeros(n_rows, dtype=bool)
    cf_out: dict[str, np.ndarray] = {}
    if spec.counterfactuals:
        for cf_name, (cf_idx, _) in spec.counterfactuals.items():
            cf_out[cf_name] = np.full(len(cf_idx), spec.fallback_value, dtype=np.float64)

    for blk, res in zip(spec.blocks, block_results, strict=True):
        te_idx = res.te_idx
        if res.const_val is not None:
            pred[te_idx] = res.const_val
            for cf_name, cf_pos in res.cf_positions.items():
                cf_out[cf_name][cf_pos] = res.const_val
            continue

        assert res.base_te is not None
        end = res.end
        prior_oos_mask = oof_valid[:end] & spec.eligible_train[:end]
        if blk.season > PROJECTION_MIN_SEASON and int(np.sum(prior_oos_mask)) >= _META_MIN_OOS_ROWS:
            meta_sw = (
                np.maximum(spec.sample_weight[:end][prior_oos_mask], 1e-6)
                if spec.sample_weight is not None
                else np.ones(int(np.sum(prior_oos_mask)), dtype=np.float64)
            )
            if spec.row_seasons is not None and spec.half_life_seasons is not None:
                age_s = np.maximum(float(blk.season) - spec.row_seasons[:end][prior_oos_mask].astype(np.float64), 0.0)
                meta_sw = meta_sw * np.power(0.5, age_s / spec.half_life_seasons)
            meta_w = _fit_simplex_meta_weights(
                oof_base[:end][prior_oos_mask],
                spec.y[:end][prior_oos_mask],
                task=spec.task,
                sample_weight=meta_sw,
            )
        else:
            meta_w = _EQUAL_META_WEIGHTS.copy()

        blend_te = _clip_with_bounds(res.base_te @ meta_w, spec.clip_bounds)
        pred[te_idx] = blend_te

        if not blk.is_unplayed and blk.season >= PROJECTION_MIN_SEASON:
            oof_base[te_idx] = res.base_te
            oof_pred[te_idx] = blend_te
            oof_valid[te_idx] = True

        for cf_name, (cf_pos, base_cf) in res.cf_bases.items():
            cf_out[cf_name][cf_pos] = _clip_with_bounds(base_cf @ meta_w, spec.clip_bounds)

    return _StackedWalkForwardResult(
        projected=pred, oof_projected=oof_pred, oof_valid=oof_valid, counterfactual_projected=cf_out
    )


def _run_targets_two_phase(
    specs: Sequence[_TargetFitSpec],
    max_workers: int,
) -> dict[str, _StackedWalkForwardResult]:
    if not specs:
        return {}
    cf_lookups: dict[str, dict[str, dict[int, int]]] = {}
    tasks: list[tuple[_TargetFitSpec, int, dict[str, dict[int, int]]]] = []
    by_target: dict[str, list[_BlockBaseFitResult | None]] = {}
    for spec in specs:
        lkp = (
            {
                cf_name: {int(row_i): pos for pos, row_i in enumerate(cf_idx)}
                for cf_name, (cf_idx, _) in spec.counterfactuals.items()
            }
            if spec.counterfactuals
            else {}
        )
        cf_lookups[spec.key] = lkp
        by_target[spec.key] = [None] * len(spec.blocks)
        for block_idx in range(len(spec.blocks)):
            tasks.append((spec, block_idx, lkp))

    if max_workers > 1 and len(tasks) > 1:
        with ThreadPoolExecutor(max_workers=max_workers) as pool:
            futs = [pool.submit(_fit_single_block_base, spec, b_idx, lkp) for spec, b_idx, lkp in tasks]
            for fut in futs:
                res = fut.result()
                by_target[res.key][res.block_idx] = res
    else:
        for spec, b_idx, lkp in tasks:
            res = _fit_single_block_base(spec, b_idx, lkp)
            by_target[res.key][res.block_idx] = res

    out: dict[str, _StackedWalkForwardResult] = {}
    for spec in specs:
        block_list = [res for res in by_target[spec.key] if res is not None]
        out[spec.key] = _assemble_target_phase2(spec, block_list)
    return out


def _fit_predict_walk_forward_blocks(
    X: np.ndarray,
    y: np.ndarray,
    ko_us: np.ndarray,
    blocks: Sequence[_WalkForwardBlock],
    eligible_train: np.ndarray,
    *,
    task: str = "regression",
    sample_weight: np.ndarray | None = None,
    row_seasons: np.ndarray | None = None,
    half_life_seasons: float | None = None,
    glm_l2_per_row: float = 0.25,
    glm_l2_scale: float = 1.0,
    monotone: Sequence[int] | None = None,
    n_estimators: int = 70,
    max_depth: int = 5,
    num_leaves: int = 23,
    fallback_value: float = 0.0,
    clip_bounds: tuple[float | None, float | None] = (None, None),
    counterfactuals: Mapping[str, tuple[np.ndarray, np.ndarray]] | None = None,
    max_workers: int = 1,
) -> _StackedWalkForwardResult:
    spec = _TargetFitSpec(
        key="single",
        X=X,
        y=y,
        ko_us=ko_us,
        blocks=blocks,
        eligible_train=eligible_train,
        task=task,
        sample_weight=sample_weight,
        row_seasons=row_seasons,
        half_life_seasons=half_life_seasons,
        glm_l2_per_row=glm_l2_per_row,
        glm_l2_scale=glm_l2_scale,
        monotone=monotone,
        n_estimators=n_estimators,
        max_depth=max_depth,
        num_leaves=num_leaves,
        fallback_value=fallback_value,
        clip_bounds=clip_bounds,
        counterfactuals=counterfactuals,
    )
    return _run_targets_two_phase([spec], max_workers=max_workers)["single"]


def _expected_dk_dst_pa_moments(
    pa_mean: np.ndarray,
    pa_std: np.ndarray,
) -> tuple[np.ndarray, np.ndarray]:
    brackets = load_draftkings_rules(DEFAULT_DRAFTKINGS_PATH).dst.parsed_brackets()
    mu = np.maximum(0.0, pa_mean)
    sd = np.maximum(pa_std, 1.0)
    inv_scale = 1.0 / (sd * math.sqrt(2.0))
    last_pts = float(brackets[-1].points)
    expected = np.full(len(mu), last_pts, dtype=np.float64)
    second_moment = np.full(len(mu), last_pts * last_pts, dtype=np.float64)
    for cur, nxt in itertools.pairwise(brackets):
        assert cur.high is not None
        step1 = float(cur.points - nxt.points)
        step2 = float(cur.points * cur.points - nxt.points * nxt.points)
        z = (float(cur.high) + 0.5 - mu) * inv_scale
        cdf = 0.5 * (1.0 + special.erf(z))
        expected += step1 * cdf
        second_moment += step2 * cdf
    var_pa = np.maximum(second_moment - expected * expected, 0.5)
    return expected, var_pa


def _dst_quantiles_from_moments(
    mu: np.ndarray,
    sd: np.ndarray,
    *,
    blocks: Sequence[_WalkForwardBlock] | None = None,
    ko_us: np.ndarray | None = None,
    y_real: np.ndarray | None = None,
    played_oof: np.ndarray | None = None,
    played_all: np.ndarray | None = None,
    fb_l8: np.ndarray | None = None,
) -> np.ndarray:
    z_levels = np.array([-1.28155, -0.67449, 0.0, 0.67449, 1.28155, 1.64485], dtype=np.float64)
    q = mu[:, None] + sd[:, None] * z_levels[None, :]
    if blocks is not None and ko_us is not None and y_real is not None and played_oof is not None:
        for blk in blocks:
            end = int(np.searchsorted(ko_us, blk.min_ko_us, side="left"))
            tr_m = played_oof[:end] & np.isfinite(y_real[:end]) & np.isfinite(mu[:end])
            if int(np.sum(tr_m)) >= 250:
                raw_oof = y_real[:end][tr_m] - mu[:end][tr_m]
                emp_q_oof = np.quantile(raw_oof, _QUANTILE_LEVELS)
                w_emp = min(1.0, float(len(raw_oof)) / 300.0)
                q[blk.eval_idx] = (1.0 - w_emp) * (
                    mu[blk.eval_idx, None] + sd[blk.eval_idx, None] * z_levels[None, :]
                ) + w_emp * (mu[blk.eval_idx, None] + emp_q_oof[None, :])
            elif fb_l8 is not None and played_all is not None:
                fb_m = played_all[:end] & np.isfinite(fb_l8[:end]) & np.isfinite(y_real[:end])
                if int(np.sum(fb_m)) >= 20:
                    raw_res = 0.4 * (y_real[:end][fb_m] - fb_l8[:end][fb_m]) + 0.6 * (
                        y_real[:end][fb_m] - float(np.mean(y_real[:end][fb_m]))
                    )
                    emp_q = np.quantile(raw_res, _QUANTILE_LEVELS)
                    w_emp = min(1.0, float(len(raw_res)) / 40.0)
                    q[blk.eval_idx] = (
                        mu[blk.eval_idx, None]
                        + (1.0 - w_emp) * sd[blk.eval_idx, None] * z_levels[None, :]
                        + w_emp * emp_q[None, :]
                    )
    q = np.maximum(q, -5.0)
    return np.maximum.accumulate(q, axis=1)


def _gamma_prob_at_least(mean_yards: np.ndarray, var_yards: np.ndarray, threshold: float) -> np.ndarray:
    out = np.zeros(len(mean_yards), dtype=np.float64)
    active = mean_yards > 1e-6
    if not np.any(active):
        return out
    mu = mean_yards[active]
    var = np.maximum(var_yards[active], mu * 1.5 + 1.0)
    shape = np.clip((mu * mu) / var, 0.25, 40.0)
    scale = mu / shape
    out[active] = np.clip(special.gammaincc(shape, np.maximum(threshold, 0.0) / np.maximum(scale, 1e-6)), 0.0, 1.0)
    return out


def _zero_inflated_gamma_quantiles(
    p_active: np.ndarray,
    cond_mean: np.ndarray,
    cond_var: np.ndarray,
    *,
    zero_hurdle: np.ndarray | None = None,
    blocks: Sequence[_WalkForwardBlock] | None = None,
    ko_us: np.ndarray | None = None,
    y_real: np.ndarray | None = None,
    played_active: np.ndarray | None = None,
    played_all_active: np.ndarray | None = None,
    fb_l8: np.ndarray | None = None,
    quantile_levels: Sequence[float] = _QUANTILE_LEVELS,
) -> np.ndarray:
    n = len(p_active)
    m = len(quantile_levels)
    out = np.zeros((n, m), dtype=np.float64)
    p = np.clip(p_active, 0.0, 1.0)
    mu = np.maximum(cond_mean, 0.0)
    var = np.maximum(cond_var, 0.10 * mu * mu + 0.10 * mu + 0.02)
    sd = np.sqrt(var)
    h = np.clip(zero_hurdle, 0.0, 0.90) if zero_hurdle is not None else np.zeros(n, dtype=np.float64)
    surv_h = np.maximum(1.0 - h, 0.10)
    mu_pos = mu / surv_h
    var_pos = np.maximum((var - h * surv_h * (mu_pos**2)) / surv_h, 0.05 * (mu_pos**2) + 0.10 * mu_pos + 0.02)
    alpha = np.clip((mu_pos * mu_pos) / np.maximum(var_pos, 1e-4), 0.30, 30.0)
    scale = mu_pos / alpha
    valid = (p > 1e-6) & (mu > 1e-6)
    zero_mass = np.clip((1.0 - p) + p * h, 0.0, 0.9999)
    pos_mass = np.maximum(1.0 - zero_mass, 1e-6)
    for j, q in enumerate(quantile_levels):
        pos = valid & (q > zero_mass + 1e-9)
        if np.any(pos):
            u = np.clip((q - zero_mass[pos]) / pos_mass[pos], 1e-6, 1.0 - 1e-7)
            vals = special.gammaincinv(alpha[pos], u) * scale[pos]
            out[pos, j] = np.maximum(0.0, vals)

    if blocks is not None and ko_us is not None and y_real is not None and played_active is not None:
        z_all = (y_real - mu) / np.maximum(sd, 0.25)
        z_fb = (y_real - np.maximum(fb_l8, 0.0)) / np.maximum(sd, 0.25) if fb_l8 is not None else None
        fb_m_base = mu if fb_l8 is None else np.maximum(fb_l8, 0.0)
        bin_edges = np.array([2.0, 5.0, 10.0, 15.0, 20.0], dtype=np.float64)
        bin_id = np.digitize(mu, bin_edges)
        bin_id_fb = np.digitize(fb_m_base, bin_edges)
        for blk in blocks:
            end = int(np.searchsorted(ko_us, blk.min_ko_us, side="left"))
            tr_m = played_active[:end] & (mu[:end] > 0.1) & np.isfinite(z_all[:end])
            use_fb = int(np.sum(tr_m)) < 40 and z_fb is not None and played_all_active is not None
            if use_fb:
                tr_m = played_all_active[:end] & (fb_m_base[:end] > 0.1) & np.isfinite(z_fb[:end])
                if int(np.sum(tr_m)) < 40:
                    continue
                z_tr = z_fb[:end][tr_m]
                b_tr = bin_id_fb[:end][tr_m]
                w_scale = 0.10
            elif int(np.sum(tr_m)) < 40:
                continue
            else:
                z_tr = z_all[:end][tr_m]
                b_tr = bin_id[:end][tr_m]
                w_scale = 1.0
            ev_idx = blk.eval_idx
            for b in range(len(bin_edges) + 1):
                sub_ev = ev_idx[(bin_id[ev_idx] == b) & valid[ev_idx]]
                if len(sub_ev) == 0:
                    continue
                pool = z_tr[b_tr == b]
                if len(pool) < 40:
                    pool = z_tr
                w_emp = min(1.0, float(len(pool)) / 60.0) * w_scale
                sorted_pool = np.sort(pool)
                n_pool = len(sorted_pool)
                for j, q in enumerate(quantile_levels):
                    pos = sub_ev[q > zero_mass[sub_ev] + 1e-9]
                    if len(pos) == 0:
                        continue
                    u_emp = np.clip((q - (1.0 - p[pos])) / np.maximum(p[pos], 1e-6), 1e-4, 1.0 - 1e-4)
                    idx_f = u_emp * (n_pool - 1)
                    lo_i = idx_f.astype(np.intp)
                    hi_i = np.minimum(lo_i + 1, n_pool - 1)
                    emp_z = sorted_pool[lo_i] + (idx_f - lo_i) * (sorted_pool[hi_i] - sorted_pool[lo_i])
                    emp_val = np.maximum(0.0, mu[pos] + sd[pos] * emp_z)
                    out[pos, j] = (1.0 - w_emp) * out[pos, j] + w_emp * emp_val
    return np.maximum.accumulate(np.maximum(out, 0.0), axis=1)


def _bernoulli_masks(u: int) -> np.ndarray:
    cached = _BERNOULLI_MASK_CACHE.get(u)
    if cached is not None:
        return cached
    with _BERNOULLI_CACHE_LOCK:
        cached = _BERNOULLI_MASK_CACHE.get(u)
        if cached is not None:
            return cached
        n_states = 1 << u
        bits = ((np.arange(n_states, dtype=np.int64)[:, None] >> np.arange(u, dtype=np.int64)[None, :]) & 1).astype(
            np.float64
        )
        _BERNOULLI_MASK_CACHE[u] = bits
        return bits


def _bernoulli_qmc_draws(u: int) -> np.ndarray:
    cached = _BERNOULLI_QMC_CACHE.get(u)
    if cached is not None:
        return cached
    with _BERNOULLI_CACHE_LOCK:
        cached = _BERNOULLI_QMC_CACHE.get(u)
        if cached is not None:
            return cached
        draws = qmc.Sobol(d=u, scramble=False).random_base2(m=10)
        _BERNOULLI_QMC_CACHE[u] = draws
        return draws


def _compute_bernoulli_conditional_shares(
    team_group_ids: np.ndarray,
    logits: np.ndarray,
    p_active: np.ndarray,
    eligible_mask: np.ndarray,
    *,
    temp: float = 1.0,
) -> np.ndarray:
    """Compute exact/QMC Bernoulli conditional shares conserving `sum(p_active * s_if_active) == 1.0`."""
    n = len(logits)
    out = np.zeros(n, dtype=np.float64)
    if n == 0:
        return out
    inv_t = 1.0 / max(float(temp), 1e-3)
    order = np.argsort(team_group_ids, kind="mergesort")
    sorted_tg = team_group_ids[order]
    splits = np.flatnonzero(sorted_tg[1:] != sorted_tg[:-1]) + 1
    starts = np.concatenate((np.array([0], dtype=np.intp), splits))
    ends = np.concatenate((splits, np.array([n], dtype=np.intp)))
    valid_all = eligible_mask & (p_active > 1e-9)

    for st, en in zip(starts, ends, strict=True):
        idx = order[st:en]
        cands = idx[valid_all[idx]]
        if len(cands) == 0:
            continue
        p_c = np.clip(p_active[cands], 0.0, 1.0)
        scaled = np.clip(logits[cands], -12.0, 6.0) * inv_t
        w_c = np.exp(scaled - float(np.max(scaled)))
        unc_mask = p_c < 1.0 - 1e-6
        unc_pos = np.flatnonzero(unc_mask)
        cert_pos = np.flatnonzero(~unc_mask)
        w_certain = float(np.sum(w_c[cert_pos]))
        u = len(unc_pos)

        raw_s = np.zeros(len(cands), dtype=np.float64)
        if u == 0:
            raw_s = w_c / max(w_certain, 1e-12)
        elif u <= _BERNOULLI_EXACT_MAX_UNCERTAIN:
            masks = _bernoulli_masks(u)
            p_u = p_c[unc_pos]
            w_u = w_c[unc_pos]
            sp = np.ones(1, dtype=np.float64)
            for pk in p_u:
                sp = np.concatenate((sp * (1.0 - pk), sp * pk))
            denom = w_certain + masks @ w_u
            inv_denom = np.zeros_like(denom)
            pos_state = denom > 1e-15
            inv_denom[pos_state] = 1.0 / denom[pos_state]
            w_inv = sp * inv_denom
            if len(cert_pos) > 0:
                raw_s[cert_pos] = w_c[cert_pos] * float(np.sum(w_inv))
            e_inv_u = w_inv @ masks
            pos_p = p_u > 1e-9
            raw_s[unc_pos[pos_p]] = w_u[pos_p] * (e_inv_u[pos_p] / p_u[pos_p])
        else:
            draws = _bernoulli_qmc_draws(u)
            p_u = p_c[unc_pos]
            w_u = w_c[unc_pos]
            masks = (draws < p_u[None, :]).astype(np.float64)
            denom = w_certain + masks @ w_u
            inv_denom = np.zeros_like(denom)
            pos_state = denom > 1e-15
            inv_denom[pos_state] = 1.0 / denom[pos_state]
            if len(cert_pos) > 0:
                raw_s[cert_pos] = w_c[cert_pos] * float(np.mean(inv_denom))
            counts = np.sum(masks, axis=0)
            sums = inv_denom @ masks
            has_cnt = counts > 0.5
            if np.any(has_cnt):
                raw_s[unc_pos[has_cnt]] = w_u[has_cnt] * (sums[has_cnt] / counts[has_cnt])
            if not np.all(has_cnt):
                expected_other = w_certain + float(np.dot(p_u, w_u))
                no_cnt = ~has_cnt
                raw_s[unc_pos[no_cnt]] = w_u[no_cnt] / np.maximum(
                    expected_other - p_u[no_cnt] * w_u[no_cnt] + w_u[no_cnt], 1e-12
                )

        p_sum = float(np.sum(p_c))
        target_mass = min(1.0, p_sum)
        raw_s = np.maximum(raw_s, 1e-12 * w_c / max(float(np.max(w_c)), 1e-12))
        if target_mass >= p_sum - 1e-12:
            out[cands] = 1.0
            continue
        cur_mass = float(np.dot(p_c, raw_s))
        if cur_mass > 1e-15:
            scale = target_mass / cur_mass
            if float(np.max(raw_s)) * scale <= 1.0:
                out[cands] = np.clip(scale * raw_s, 0.0, 1.0)
                continue
        lo, hi = 0.0, float(1.0 / max(float(np.min(raw_s)), 1e-15)) + 2.0
        while float(np.dot(p_c, np.minimum(1.0, hi * raw_s))) < target_mass and hi < 1e12:
            hi *= 2.0
        for _ in range(52):
            mid = 0.5 * (lo + hi)
            if float(np.dot(p_c, np.minimum(1.0, mid * raw_s))) < target_mass:
                lo = mid
            else:
                hi = mid
        out[cands] = np.clip(np.minimum(1.0, 0.5 * (lo + hi) * raw_s), 0.0, 1.0)
    return out


def _compute_availability_weighted_softmax(
    team_group_ids: np.ndarray,
    logits: np.ndarray,
    p_active: np.ndarray,
    eligible_mask: np.ndarray,
    *,
    temp: float = 1.0,
) -> np.ndarray:
    """Compute availability-weighted conditional share `exp(logit/T) / sum_j(p_active_j * exp(logit_j/T))`."""
    n = len(logits)
    inv_t = 1.0 / max(float(temp), 1e-3)
    frame = pl.DataFrame(
        {
            "_row": np.arange(n, dtype=np.int64),
            "tg": team_group_ids,
            "logit": np.where(
                eligible_mask & (p_active > 0.0), np.clip(logits, -12.0, 6.0) * inv_t, _STRUCTURAL_ZERO_LOGIT
            ),
            "p_act": np.where(eligible_mask & (p_active > 0.0), p_active, 0.0),
            "elig": eligible_mask & (p_active > 0.0),
        }
    )
    res = frame.with_columns(pl.col("logit").max().over("tg").alias("_max_l")).with_columns(
        pl.when(pl.col("elig")).then((pl.col("logit") - pl.col("_max_l")).exp()).otherwise(0.0).alias("_ew")
    )
    res = res.with_columns((pl.col("p_act") * pl.col("_ew")).sum().over("tg").alias("_denom"))
    res = res.with_columns(
        pl.when(pl.col("elig") & (pl.col("_denom") > 1e-12))
        .then(pl.col("_ew") / pl.col("_denom"))
        .otherwise(0.0)
        .alias("_cond_share")
    ).sort("_row")
    return res["_cond_share"].to_numpy().astype(np.float64, copy=False)


def _resolve_joint_qb_availability_and_pass_share(
    team_group_ids: np.ndarray,
    is_qb: np.ndarray,
    eligible: np.ndarray,
    raw_share: np.ndarray,
    p_active: np.ndarray,
    is_proj_qb: np.ndarray,
    eff_rank: np.ndarray | None = None,
) -> tuple[np.ndarray, np.ndarray]:
    """Jointly resolve team QB active probabilities (`sum >= 1.0` when QBs eligible) and `pass_attempts_share`."""
    n = len(raw_share)
    p_eff = p_active.copy()
    share = np.zeros(n, dtype=np.float64)
    order = np.argsort(team_group_ids, kind="mergesort")
    sorted_tg = team_group_ids[order]
    splits = np.flatnonzero(sorted_tg[1:] != sorted_tg[:-1]) + 1
    starts = np.concatenate((np.array([0], dtype=np.intp), splits))
    ends = np.concatenate((splits, np.array([n], dtype=np.intp)))
    for st, en in zip(starts, ends, strict=True):
        idx = order[st:en]
        qb_elig = idx[is_qb[idx] & eligible[idx]]
        if len(qb_elig) == 0:
            cands = idx[eligible[idx] & (p_eff[idx] > 1e-9)]
            if len(cands) == 0:
                continue
            p_c = p_eff[cands]
            w = np.maximum(raw_share[cands], 1e-4)
            target_mass = min(1.0, float(np.sum(p_c)))
            if target_mass >= float(np.sum(p_c)) - 1e-12:
                share[cands] = 1.0
                continue
            lo, hi = 0.0, float(1.0 / np.min(p_c * w)) + 2.0
            for _ in range(48):
                mid = 0.5 * (lo + hi)
                if float(np.dot(p_c, np.minimum(1.0, mid * w))) < target_mass:
                    lo = mid
                else:
                    hi = mid
            share[cands] = np.clip(np.minimum(1.0, 0.5 * (lo + hi) * w), 0.0, 1.0)
            continue

        if len(qb_elig) == 1:
            q0 = qb_elig[0]
            p_eff[q0] = 1.0
            share[q0] = 1.0
            continue

        proj_mask = is_proj_qb[qb_elig] > 0.5
        starter_pos = int(np.argmax(proj_mask)) if np.any(proj_mask) else int(np.argmax(p_eff[qb_elig]))
        s_idx = qb_elig[starter_pos]
        b_idx = np.delete(qb_elig, starter_pos)
        p_s = float(np.clip(p_eff[s_idx], 0.0, 1.0))
        p_b = np.clip(p_eff[b_idx], 1e-4, 1.0)
        if float(np.sum(p_b)) < 1.0 - p_s + 1e-9:
            needed = 1.0 - p_s
            if needed >= float(len(b_idx)) - 1e-12:
                p_b = np.ones_like(p_b)
                p_s = max(p_s, 1.0 - float(len(b_idx)))
            else:
                lo, hi = 1.0, float(needed / max(float(np.min(p_b)), 1e-6)) + 2.0
                for _ in range(48):
                    mid = 0.5 * (lo + hi)
                    if float(np.sum(np.minimum(1.0, mid * p_b))) < needed:
                        lo = mid
                    else:
                        hi = mid
                p_b = np.minimum(1.0, 0.5 * (lo + hi) * p_b)
        p_eff[s_idx] = p_s
        p_eff[b_idx] = p_b

        if p_s <= 1e-9:
            share[s_idx] = 0.0
            rem_mass = 1.0
        else:
            starter_floor = 0.98 + 0.015 * float(np.clip((p_s - 0.85) / 0.10, 0.0, 1.0))
            raw_s = float(np.clip(max(raw_share[s_idx], starter_floor), 0.0, 1.0))
            min_s = max(0.0, (1.0 - float(np.sum(p_b))) / p_s)
            share_s = float(np.clip(raw_s, min_s, 1.0))
            share[s_idx] = share_s
            rem_mass = max(0.0, 1.0 - p_s * share_s)

        if rem_mass <= 1e-12:
            share[b_idx] = 0.0
        else:
            rank_w = (
                np.power(0.20, np.maximum(eff_rank[b_idx] - 2.0, 0.0))
                if eff_rank is not None
                else np.ones(len(b_idx), dtype=np.float64)
            )
            w_b = np.maximum(raw_share[b_idx], 1e-3) * rank_w * max(1.0 - p_s, 0.01)
            if rem_mass >= float(np.sum(p_b)) - 1e-12:
                share[b_idx] = 1.0
            else:
                cur_b = float(np.dot(p_b, w_b))
                scale_b = rem_mass / cur_b if cur_b > 1e-15 else 0.0
                if cur_b > 1e-15 and float(np.max(w_b)) * scale_b <= 1.0:
                    share[b_idx] = np.clip(scale_b * w_b, 0.0, 1.0)
                else:
                    lo, hi = 0.0, float(1.0 / max(float(np.min(p_b * w_b)), 1e-15)) + 2.0
                    for _ in range(48):
                        mid = 0.5 * (lo + hi)
                        if float(np.dot(p_b, np.minimum(1.0, mid * w_b))) < rem_mass:
                            lo = mid
                        else:
                            hi = mid
                    share[b_idx] = np.clip(np.minimum(1.0, 0.5 * (lo + hi) * w_b), 0.0, 1.0)
    return p_eff, share


def _as_of_series(as_of_us: np.ndarray, indices: np.ndarray) -> pl.Series:
    raw = as_of_us[indices]
    if np.any(raw == _UNSET_TIMESTAMP_US):
        return pl.Series(raw, dtype=pl.Int64).replace(_UNSET_TIMESTAMP_US, None).cast(pl.Datetime("us", "UTC"))
    return pl.Series(raw, dtype=pl.Int64).cast(pl.Datetime("us", "UTC"))


def timedelta_us(microseconds: int) -> object:
    from datetime import timedelta

    return timedelta(microseconds=microseconds)


def _fill_as_of_dt(
    out_us: np.ndarray,
    before_us: np.ndarray,
    indices: np.ndarray,
    ko_us: np.ndarray,
    played: np.ndarray,
    used_roster_flags: np.ndarray,
    slate_lock_us: np.ndarray,
    build_as_of_us: int,
) -> None:
    ko = ko_us[indices]
    unplayed = ~played[indices]
    inactives_ko_us = ko - _INACTIVE_LOCK_US_OFFSET
    inactives_applied = used_roster_flags[indices] & (~unplayed | (inactives_ko_us <= build_as_of_us))
    proj_ts = np.where(inactives_applied, inactives_ko_us, np.minimum(build_as_of_us, ko - 1_000_000))
    out_us[indices] = proj_ts
    before_us[indices] = np.minimum(
        np.minimum(build_as_of_us, slate_lock_us[indices]),
        np.minimum(ko - 1_000_000, proj_ts),
    )


def _load_slate_lock_us_by_game(
    slate_path: Path | None,
    game_ids: np.ndarray,
    ko_us: np.ndarray,
) -> np.ndarray:
    default_us = ko_us - 1_000_000
    if slate_path is None or not slate_path.is_file():
        return default_us
    slate_schema = set(pl.read_parquet_schema(slate_path))
    if not {"game_ids", "start_time_utc"}.issubset(slate_schema):
        return default_us
    cols = ["game_ids", "start_time_utc"] + (["is_in_game"] if "is_in_game" in slate_schema else [])
    slate_df = pl.read_parquet(slate_path, columns=cols).filter(pl.col("start_time_utc").is_not_null())
    if "is_in_game" in slate_schema:
        slate_df = slate_df.filter(~pl.col("is_in_game").fill_null(False))
    if slate_df.is_empty():
        return default_us
    locks = (
        slate_df.explode("game_ids")
        .rename({"game_ids": "game_id"})
        .filter(pl.col("game_id").is_not_null())
        .group_by("game_id")
        .agg(pl.col("start_time_utc").cast(pl.Datetime("us", "UTC")).dt.epoch("us").min().alias("_slate_lock_us"))
    )
    if locks.is_empty():
        return default_us
    joined = pl.DataFrame({"game_id": game_ids}).join(locks, on="game_id", how="left")
    has_lock = joined["_slate_lock_us"].is_not_null().to_numpy()
    lock_vals = joined["_slate_lock_us"].fill_null(0).to_numpy()
    return np.where(has_lock, lock_vals, default_us)


def _load_gameday_inactives_flags(
    gameday_inactives_dir: Path | None,
    pregame_roster_path: Path | None,
    pf_df: pl.DataFrame,
    p_rep: np.ndarray,
    p_is_gameday_inactive: np.ndarray,
    build_as_of_dt: datetime,
) -> np.ndarray:
    n_p = len(pf_df)
    build_as_of_us = int((build_as_of_dt - _EPOCH_UTC) // timedelta_us(1))
    p_ko_us = pf_df["kickoff_utc"].dt.epoch("us").to_numpy()
    p_played = pf_df["is_played"].fill_null(False).to_numpy()
    pf_inactive_eligible = p_is_gameday_inactive & (p_played | ((p_ko_us - _INACTIVE_LOCK_US_OFFSET) <= build_as_of_us))
    game_meta = pf_df.select(["game_id", "season", "week", "kickoff_utc", "is_played"]).unique(subset=["game_id"])
    pf_inactive_games = set(pf_df.filter(pl.Series("_pf_ina", pf_inactive_eligible))["game_id"].unique().to_list())
    intake_games: set[str] = set()
    intake_inactive = np.zeros(n_p, dtype=bool)
    key_df = pf_df.select(["game_id", "gsis_id", "team"])

    inactive_files = (
        sorted(gameday_inactives_dir.rglob("*.parquet"))
        if gameday_inactives_dir is not None and gameday_inactives_dir.is_dir()
        else []
    )
    if inactive_files:
        raw_frames = [pl.read_parquet(path) for path in inactive_files]
        raw_intake = pl.concat(raw_frames, how="diagonal_relaxed")
        needed = {"season", "week", "game_id", "team", "gsis_id", "game_status", "captured_at_utc"}
        if needed <= set(raw_intake.columns):
            pub_expr = (
                pl.col("published_at_utc").cast(pl.Datetime("us", "UTC"))
                if "published_at_utc" in raw_intake.columns
                else pl.lit(None, dtype=pl.Datetime("us", "UTC"))
            )
            cleaned = (
                raw_intake.select(
                    pl.col("season").cast(pl.Int32).alias("_gi_season"),
                    pl.col("week").cast(pl.Int32).alias("_gi_week"),
                    pl.col("game_id").cast(pl.String).str.strip_chars().alias("game_id"),
                    normalize_team_expr("team").alias("team"),
                    pl.col("gsis_id").cast(pl.String).str.strip_chars().alias("gsis_id"),
                    pl.col("game_status").cast(pl.String).str.strip_chars().str.to_uppercase().alias("_gi_status"),
                    pub_expr.alias("_gi_pub"),
                    pl.col("captured_at_utc").cast(pl.Datetime("us", "UTC")).alias("_gi_cap"),
                )
                .filter(
                    pl.col("game_id").is_not_null()
                    & (pl.col("game_id") != "")
                    & pl.col("team").is_not_null()
                    & (pl.col("team") != "")
                    & pl.col("gsis_id").is_not_null()
                    & (pl.col("gsis_id") != "")
                    & pl.col("_gi_cap").is_not_null()
                )
                .join(game_meta, on="game_id", how="inner")
                .filter(
                    (pl.col("_gi_season") == pl.col("season"))
                    & (pl.col("_gi_week") == pl.col("week"))
                    & pl.when(pl.col("is_played"))
                    .then(
                        as_of_polars_expr(
                            PerGameKickoffCutoff(strict=True),
                            timestamp_col="_gi_cap",
                            kickoff_col="kickoff_utc",
                        )
                    )
                    .otherwise(
                        as_of_polars_expr(
                            LateSwapCutoff(build_as_of_dt, enforce_per_game_kickoff=True, strict_kickoff=True),
                            timestamp_col="_gi_cap",
                            kickoff_col="kickoff_utc",
                        )
                    )
                )
                .with_columns((pl.col("_gi_status") == "INACTIVE").alias("_gi_is_ina"))
                .sort(
                    ["game_id", "gsis_id", "team", "_gi_cap", "_gi_pub", "_gi_is_ina"],
                    descending=[False, False, False, True, True, True],
                    nulls_last=True,
                )
                .unique(subset=["game_id", "gsis_id", "team"], keep="first")
            )
            if not cleaned.is_empty():
                intake_games = set(cleaned["game_id"].unique().to_list())
                ina_rows = cleaned.filter(pl.col("_gi_is_ina")).select(["game_id", "gsis_id", "team", "_gi_is_ina"])
                if not ina_rows.is_empty():
                    intake_inactive = (
                        key_df.join(ina_rows, on=["game_id", "gsis_id", "team"], how="left")["_gi_is_ina"]
                        .fill_null(False)
                        .to_numpy()
                    )

    roster_inactive = np.zeros(n_p, dtype=bool)
    covered_games = intake_games | pf_inactive_games
    if pregame_roster_path is not None and pregame_roster_path.is_file():
        roster_schema = set(pl.read_parquet_schema(pregame_roster_path))
        if {"game_id", "gsis_id", "team", "active_status", "kickoff_utc"}.issubset(roster_schema):
            inactives_delta = timedelta(minutes=_INACTIVES_KNOWN_MINUTES_BEFORE_KICKOFF)
            ros_df = (
                pl.read_parquet(
                    pregame_roster_path,
                    columns=["game_id", "gsis_id", "team", "active_status", "kickoff_utc"],
                )
                .with_columns(
                    pl.col("game_id").cast(pl.String).str.strip_chars(),
                    pl.col("gsis_id").cast(pl.String).str.strip_chars(),
                    normalize_team_expr("team").alias("team"),
                    pl.col("kickoff_utc").cast(pl.Datetime("us", "UTC")).alias("_ros_ko_utc"),
                )
                .filter(
                    pl.col("gsis_id").is_not_null()
                    & (pl.col("gsis_id") != "")
                    & pl.col("team").is_not_null()
                    & (pl.col("team") != "")
                    & (~pl.col("game_id").is_in(list(covered_games)))
                )
                .join(game_meta, on="game_id", how="inner")
                .with_columns((pl.col("kickoff_utc") - inactives_delta).alias("_ros_inactives_at_utc"))
                .filter(
                    (pl.col("_ros_ko_utc") == pl.col("kickoff_utc"))
                    & (
                        pl.col("is_played")
                        | as_of_polars_expr(
                            LateSwapCutoff(build_as_of_dt, enforce_per_game_kickoff=False),
                            timestamp_col="_ros_inactives_at_utc",
                            kickoff_col=None,
                        )
                    )
                )
            )
            if not ros_df.is_empty():
                grouped = ros_df.group_by(["game_id", "gsis_id", "team"]).agg(
                    (pl.col("active_status") == "Active").any().alias("_pg_active"),
                    (pl.col("active_status") == "Inactive").any().alias("_pg_inactive"),
                )
                game_counts = grouped.group_by("game_id").agg(
                    pl.col("_pg_active").sum().alias("_act"),
                    pl.col("_pg_inactive").sum().alias("_ina"),
                )
                flagged = (
                    grouped.join(game_counts, on="game_id", how="left")
                    .with_columns(
                        (
                            (pl.col("_act") > _ROSTER_MAX_EXPECTED_ACTIVE)
                            | (
                                (pl.col("_act") < _ROSTER_MIN_EXPECTED_ACTIVE_FOR_HIGH_INACTIVE)
                                & (pl.col("_ina") > _ROSTER_MAX_EXPECTED_INACTIVE)
                            )
                        ).alias("_pg_anomalous")
                    )
                    .filter(pl.col("_pg_inactive"))
                    .select(["game_id", "gsis_id", "team", "_pg_inactive", "_pg_anomalous"])
                )
                if not flagged.is_empty():
                    joined = key_df.join(flagged, on=["game_id", "gsis_id", "team"], how="left")
                    pg_ina = joined["_pg_inactive"].fill_null(False).to_numpy()
                    pg_anom = joined["_pg_anomalous"].fill_null(False).to_numpy()
                    roster_inactive = pg_ina & (~(pg_anom & (p_rep == "Questionable")))

    return pf_inactive_eligible | intake_inactive | roster_inactive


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


def _out_schema(spec: str) -> list[tuple[str, pl.DataType]]:
    types: dict[str, pl.DataType] = {
        "s": pl.String,
        "i": pl.Int32,
        "f": pl.Float64,
        "b": pl.Boolean,
        "t": pl.Datetime("us", "UTC"),
    }
    return [(k, types[t]) for k, t in (tok.split(":") for tok in spec.split())]


def _read_sorted_feature_frames(
    features_dir: Path,
    *,
    stage2_only: bool = False,
    max_season: int | None = None,
    max_week: int | None = None,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    p_path = features_dir / "player_game_features.parquet"
    t_path = features_dir / "team_game_features.parquet"
    p_schema = set(pl.read_parquet_schema(p_path))
    t_schema = set(pl.read_parquet_schema(t_path))
    want_p = _STAGE2_PLAYER_FEATURE_COLUMNS if stage2_only else _PLAYER_FEATURE_COLUMNS
    want_t = _STAGE2_TEAM_FEATURE_COLUMNS if stage2_only else _TEAM_FEATURE_COLUMNS
    p_cols = [c for c in want_p if c in p_schema]
    t_cols = [c for c in want_t if c in t_schema]
    pf_df = pl.read_parquet(p_path, columns=p_cols)
    tf_df = pl.read_parquet(t_path, columns=t_cols)
    if max_season is not None:
        if max_week is None:
            cutoff_expr = pl.col("season") <= int(max_season)
        else:
            cutoff_expr = (pl.col("season") < int(max_season)) | (
                (pl.col("season") == int(max_season)) & (pl.col("week") <= int(max_week))
            )
        pf_df = pf_df.filter(cutoff_expr)
        tf_df = tf_df.filter(cutoff_expr)
    return (
        pf_df.sort(["kickoff_utc", "game_id", "gsis_id"]),
        tf_df.sort(["kickoff_utc", "game_id", "team"]),
    )


def _assemble_skill_dk_moments(
    *,
    p_active: np.ndarray,
    is_qb: np.ndarray,
    is_rec_elig: np.ndarray,
    team_grp: np.ndarray,
    team_pass_att: np.ndarray,
    team_targets_per_att: np.ndarray,
    team_carries: np.ndarray,
    target_logit: np.ndarray,
    carry_logit: np.ndarray,
    pass_share: np.ndarray,
    catch_rate: np.ndarray,
    ypt: np.ndarray,
    rec_td_rate: np.ndarray,
    ypc: np.ndarray,
    rush_td_rate: np.ndarray,
    ypa: np.ndarray,
    pass_td_rate: np.ndarray,
    int_rate: np.ndarray,
    fumble_rate: np.ndarray,
    two_pt_rate: np.ndarray,
    st_td_rate: np.ndarray,
    injury_drag: np.ndarray,
    off_rules: object,
    share_softmax_temp: float = 1.0,
    var_scale_pass: np.ndarray | None = None,
    var_scale_rush: np.ndarray | None = None,
    var_scale_rec: np.ndarray | None = None,
    precomputed_s_tgt_cond: np.ndarray | None = None,
    precomputed_s_car_cond: np.ndarray | None = None,
) -> dict[str, np.ndarray]:
    adj_tgt_logit = np.where(
        is_rec_elig & (p_active > 0.0), target_logit + np.log(np.maximum(injury_drag, 0.35)), _STRUCTURAL_ZERO_LOGIT
    )
    adj_car_logit = np.where(
        p_active > 0.0, carry_logit + np.log(np.maximum(injury_drag, 0.35)), _STRUCTURAL_ZERO_LOGIT
    )

    s_tgt_cond = (
        precomputed_s_tgt_cond
        if precomputed_s_tgt_cond is not None
        else _compute_bernoulli_conditional_shares(
            team_grp, adj_tgt_logit, p_active, is_rec_elig, temp=share_softmax_temp
        )
    )
    s_car_cond = (
        precomputed_s_car_cond
        if precomputed_s_car_cond is not None
        else _compute_bernoulli_conditional_shares(
            team_grp, adj_car_logit, p_active, np.ones(len(p_active), dtype=bool), temp=share_softmax_temp
        )
    )

    team_targets = np.maximum(team_pass_att * team_targets_per_att, 0.0)
    cond_targets = np.minimum(22.0, team_targets * s_tgt_cond)
    cond_carries = np.minimum(38.0, np.maximum(team_carries, 0.0) * s_car_cond)
    cond_pass_att = np.where(
        is_qb & (p_active > 0.0), np.minimum(65.0, np.maximum(team_pass_att, 0.0) * pass_share), 0.0
    )
    cond_pass_att = np.where(
        (~is_qb) & (pass_share > 1e-6) & (p_active > 0.0),
        np.minimum(65.0, np.maximum(team_pass_att, 0.0) * pass_share),
        cond_pass_att,
    )

    cond_rec = cond_targets * catch_rate
    cond_rec_yds = cond_targets * ypt
    cond_rec_td = cond_targets * rec_td_rate
    cond_rush_yds = cond_carries * ypc
    cond_rush_td = cond_carries * rush_td_rate
    cond_pass_yds = cond_pass_att * ypa
    cond_pass_td = cond_pass_att * pass_td_rate
    cond_int = cond_pass_att * int_rate
    cond_fum = (cond_targets + cond_carries + cond_pass_att) * fumble_rate
    cond_2pt = (cond_rec_td + cond_rush_td + 0.5 * cond_pass_td) * two_pt_rate
    cond_st_td = np.where(p_active > 0.0, st_td_rate, 0.0)

    vsp = 1.0 if var_scale_pass is None else var_scale_pass
    vsr = 1.0 if var_scale_rush is None else var_scale_rush
    vsc = 1.0 if var_scale_rec is None else var_scale_rec
    var_pass_yds = np.where(cond_pass_yds > 1e-4, (0.14 * (cond_pass_yds**2) + 12.0 * cond_pass_yds) * vsp, 0.0)
    var_rush_yds = np.where(cond_rush_yds > 1e-4, (0.36 * (cond_rush_yds**2) + 8.0 * cond_rush_yds) * vsr, 0.0)
    var_rec_yds = np.where(cond_rec_yds > 1e-4, (0.42 * (cond_rec_yds**2) + 9.0 * cond_rec_yds) * vsc, 0.0)

    p_pass300_cond = _gamma_prob_at_least(
        cond_pass_yds, var_pass_yds, float(off_rules.passing_300_yards_bonus.threshold)
    )
    p_rush100_cond = _gamma_prob_at_least(
        cond_rush_yds, var_rush_yds, float(off_rules.rushing_100_yards_bonus.threshold)
    )
    p_rec100_cond = _gamma_prob_at_least(
        cond_rec_yds, var_rec_yds, float(off_rules.receiving_100_yards_bonus.threshold)
    )

    w_pass300 = float(off_rules.passing_300_yards_bonus.points)
    w_rush100 = float(off_rules.rushing_100_yards_bonus.points)
    w_rec100 = float(off_rules.receiving_100_yards_bonus.points)

    pts_if_plays_raw = (
        float(off_rules.passing_yards) * cond_pass_yds
        + float(off_rules.passing_tds) * cond_pass_td
        + float(off_rules.passing_interceptions) * cond_int
        + w_pass300 * p_pass300_cond
        + float(off_rules.rushing_yards) * cond_rush_yds
        + float(off_rules.rushing_tds) * cond_rush_td
        + w_rush100 * p_rush100_cond
        + float(off_rules.receptions) * cond_rec
        + float(off_rules.receiving_yards) * cond_rec_yds
        + float(off_rules.receiving_tds) * cond_rec_td
        + w_rec100 * p_rec100_cond
        + float(off_rules.fumbles_lost) * cond_fum
        + float(off_rules.two_point_conversions) * cond_2pt
        + float(off_rules.return_tds) * cond_st_td
    )
    pts_if_plays = np.where(p_active > 0.0, np.maximum(0.0, pts_if_plays_raw), 0.0)
    pts_expected = p_active * pts_if_plays

    var_cond_analytic = (
        (float(off_rules.passing_yards) ** 2) * var_pass_yds
        + (float(off_rules.passing_tds) ** 2) * (1.15 * cond_pass_td)
        + (float(off_rules.passing_interceptions) ** 2) * (1.10 * cond_int)
        + (w_pass300**2) * p_pass300_cond * (1.0 - p_pass300_cond)
        + (float(off_rules.rushing_yards) ** 2) * var_rush_yds
        + (float(off_rules.rushing_tds) ** 2) * (1.15 * cond_rush_td)
        + (w_rush100**2) * p_rush100_cond * (1.0 - p_rush100_cond)
        + (float(off_rules.receptions) ** 2) * (1.25 * cond_rec)
        + (float(off_rules.receiving_yards) ** 2) * var_rec_yds
        + (float(off_rules.receiving_tds) ** 2) * (1.15 * cond_rec_td)
        + (w_rec100**2) * p_rec100_cond * (1.0 - p_rec100_cond)
        + 2.0
        * float(off_rules.receptions)
        * float(off_rules.receiving_yards)
        * np.sqrt(np.maximum(cond_rec, 0.0) * var_rec_yds)
        * 0.55
        + 2.0
        * float(off_rules.rushing_yards)
        * float(off_rules.receiving_yards)
        * np.sqrt(var_rush_yds * var_rec_yds)
        * 0.10
    )
    var_cond_analytic = np.where(p_active > 0.0, np.maximum(var_cond_analytic, 0.25 + 0.05 * pts_if_plays), 0.0)
    return {
        "pts_if_plays": pts_if_plays,
        "pts_expected": pts_expected,
        "var_cond_analytic": var_cond_analytic,
        "p_pass300": p_active * p_pass300_cond,
        "p_rush100": p_active * p_rush100_cond,
        "p_rec100": p_active * p_rec100_cond,
        "qb_rush_yds_if_plays": np.where(is_qb & (p_active > 0.0), cond_rush_yds, 0.0),
        "qb_rush_td_rate": np.where(is_qb & (p_active > 0.0), rush_td_rate, 0.0),
        "adj_tgt_logit": adj_tgt_logit,
        "adj_car_logit": adj_car_logit,
        "s_tgt_cond": s_tgt_cond,
        "s_car_cond": s_car_cond,
    }


_QB_SENSITIVE_TEAM_BOUNDS: dict[str, tuple[float, float]] = {
    "plays": (40.0, 88.0),
    "pass_rate": (0.25, 0.85),
    "sack_rate": (0.01, 0.25),
    "points": (3.0, 50.0),
    "pass_epa": (-1.2, 1.2),
    "rush_epa": (-1.2, 1.2),
    "int_rate": (0.002, 0.12),
    "pass_ypa": (3.0, 14.0),
    "pass_td_rate": (0.002, 0.18),
    "rush_ypc": (1.5, 9.0),
    "rush_td_rate": (0.002, 0.16),
    "proe": (-0.45, 0.35),
}
_QB_DELTA_TEAM_KEYS = ("plays", "pass_rate", "sack_rate", "points", "pass_epa", "int_rate")
_NON_QB_TEAM_KEYS = (
    "fumble_lost_rate",
    "seconds_per_play",
    "targets_per_att",
    "dst_sacks",
    "dst_ints",
    "dst_fums",
    "dst_tds",
    "dst_saf",
    "dst_blocked_kicks",
    "dst_two_point_returns",
    "dst_pa",
)


def _slice_cols(mat: np.ndarray, col_idx: Mapping[str, int], cols: Sequence[str]) -> np.ndarray:
    indices = [col_idx[c] for c in cols if c in col_idx]
    return mat[:, indices]


def _slice_cf(
    cf: Mapping[str, tuple[np.ndarray, np.ndarray]] | None,
    col_idx: Mapping[str, int],
    cols: Sequence[str],
) -> dict[str, tuple[np.ndarray, np.ndarray]] | None:
    if not cf:
        return None
    indices = [col_idx[c] for c in cols if c in col_idx]
    return {name: (idx, x_cf[:, indices]) for name, (idx, x_cf) in cf.items()}


def _prac_code(arr: np.ndarray) -> np.ndarray:
    lower = np.char.lower(arr.astype(str))
    is_dnp = np.char.find(lower, "did not participate") >= 0
    is_lp = np.char.find(lower, "limited") >= 0
    is_fp = np.char.find(lower, "full") >= 0
    return np.where(is_dnp, -2.0, np.where(is_lp, -1.0, np.where(is_fp, 1.0, 0.0)))


def _depth_prior_arrays(
    p_pos: np.ndarray,
    eff_rank: np.ndarray,
    is_fb: np.ndarray,
    draft_round: np.ndarray,
) -> dict[str, np.ndarray]:
    fb = is_fb > 0.5
    draft_boost = np.where(draft_round <= 1.5, 1.15, np.where(draft_round <= 2.5, 1.08, 1.0))
    wr_tgt = np.where(
        eff_rank <= 1.5,
        0.215,
        np.where(eff_rank <= 2.5, 0.155, np.where(eff_rank <= 3.5, 0.105, np.where(eff_rank <= 4.5, 0.045, 0.018))),
    )
    te_tgt = np.where(eff_rank <= 1.5, 0.145, np.where(eff_rank <= 2.5, 0.055, 0.020))
    rb_tgt = np.where(
        fb,
        0.022,
        np.where(eff_rank <= 1.5, 0.112, np.where(eff_rank <= 2.5, 0.062, np.where(eff_rank <= 3.5, 0.028, 0.012))),
    )
    prior_tgt = np.where(
        p_pos == "WR",
        wr_tgt,
        np.where(p_pos == "TE", te_tgt, np.where(p_pos == "RB", rb_tgt, 0.0)),
    ) * np.where(eff_rank <= 3.5, draft_boost, 1.0)

    rb_car = np.where(
        fb,
        0.022,
        np.where(eff_rank <= 1.5, 0.55, np.where(eff_rank <= 2.5, 0.24, np.where(eff_rank <= 3.5, 0.07, 0.02))),
    )
    qb_car = np.where(eff_rank <= 1.5, 0.13, 0.004)
    prior_car = np.where(p_pos == "RB", rb_car, np.where(p_pos == "QB", qb_car, 0.010))

    prior_snap = np.where(
        p_pos == "QB",
        np.where(eff_rank <= 1.5, 0.96, 0.03),
        np.where(
            p_pos == "RB",
            np.where(
                fb,
                0.20,
                np.where(eff_rank <= 1.5, 0.62, np.where(eff_rank <= 2.5, 0.28, np.where(eff_rank <= 3.5, 0.10, 0.04))),
            ),
            np.where(
                p_pos == "WR",
                np.where(
                    eff_rank <= 1.5,
                    0.84,
                    np.where(
                        eff_rank <= 2.5, 0.76, np.where(eff_rank <= 3.5, 0.58, np.where(eff_rank <= 4.5, 0.24, 0.08))
                    ),
                ),
                np.where(eff_rank <= 1.5, 0.72, np.where(eff_rank <= 2.5, 0.30, 0.10)),
            ),
        ),
    )

    prior_dk = np.where(
        p_pos == "QB",
        np.where(eff_rank <= 1.5, 16.5, 0.3),
        np.where(
            p_pos == "RB",
            np.where(
                fb,
                1.4,
                np.where(eff_rank <= 1.5, 13.0, np.where(eff_rank <= 2.5, 6.0, np.where(eff_rank <= 3.5, 2.3, 0.9))),
            ),
            np.where(
                p_pos == "WR",
                np.where(
                    eff_rank <= 1.5,
                    12.5,
                    np.where(eff_rank <= 2.5, 8.6, np.where(eff_rank <= 3.5, 5.4, np.where(eff_rank <= 4.5, 2.1, 0.8))),
                ),
                np.where(eff_rank <= 1.5, 7.8, np.where(eff_rank <= 2.5, 2.5, 0.8)),
            ),
        ),
    )
    return {"tgt": prior_tgt, "car": prior_car, "snap": prior_snap, "dk": prior_dk}


def _blend_offseason_usage(
    raw_season: np.ndarray,
    raw_ewma: np.ndarray,
    depth_prior: np.ndarray,
    prior_season_g: np.ndarray,
    prior_g8: np.ndarray,
    offseason_tc: np.ndarray,
    decay: float,
) -> np.ndarray:
    n_curr = np.maximum(prior_season_g, 0.0)
    n_prior = np.maximum(prior_g8 - n_curr, 0.0)
    has_curr = (n_curr > 0.0) & np.isfinite(raw_season)
    has_ewma = (prior_g8 > 0.0) & np.isfinite(raw_ewma)
    team_mult = np.where(offseason_tc > 0.5, 0.70, 1.0)
    w_curr = np.where(has_curr, n_curr / (n_curr + 2.5), 0.0)
    w_hist = np.where(
        has_ewma & (n_prior > 0.0),
        (1.0 - w_curr) * np.power(float(decay), 1.0 + 0.25 * n_curr) * team_mult * (n_prior / (n_prior + 1.5)),
        0.0,
    )
    w_depth = np.maximum(1.0 - w_curr - w_hist, 0.0)
    curr_safe = np.where(has_curr, raw_season, depth_prior)
    ewma_safe = np.where(has_ewma, raw_ewma, depth_prior)
    return w_curr * curr_safe + w_hist * ewma_safe + w_depth * depth_prior


def _compute_competition_context(
    p_game: np.ndarray,
    p_team: np.ndarray,
    p_pos: np.ndarray,
    p_gsis: np.ndarray,
    eligible: np.ndarray,
    p_act: np.ndarray,
    eff_rank: np.ndarray,
    blended_tgt: np.ndarray,
    blended_car: np.ndarray,
) -> dict[str, np.ndarray]:
    n = len(p_game)
    is_rec = np.isin(p_pos, ["RB", "WR", "TE"])
    act_w = np.where(eligible, np.clip(p_act, 0.0, 1.0), 0.0)
    tgt_w = np.where(is_rec, act_w * np.maximum(blended_tgt, 0.0), 0.0)
    car_w = act_w * np.maximum(blended_car, 0.0)
    frame = pl.DataFrame(
        {
            "_row": np.arange(n, dtype=np.int64),
            "game_id": p_game,
            "team": p_team,
            "pos": p_pos,
            "gsis_id": p_gsis,
            "eff_rank": eff_rank,
            "tgt_w": tgt_w,
            "car_w": car_w,
            "neg_tgt": -tgt_w,
            "neg_car": -car_w,
        }
    )
    with_sums = frame.with_columns(
        pl.col("tgt_w").sum().over(["game_id", "team"]).alias("_team_tgt_sum"),
        pl.col("car_w").sum().over(["game_id", "team"]).alias("_team_car_sum"),
        pl.col("tgt_w").sum().over(["game_id", "team", "pos"]).alias("_pos_tgt_sum"),
        pl.col("car_w").sum().over(["game_id", "team", "pos"]).alias("_pos_car_sum"),
    )
    ranked = (
        with_sums.sort(["game_id", "team", "neg_tgt", "eff_rank", "gsis_id"])
        .with_columns((pl.int_range(pl.len()).over(["game_id", "team"]) + 1).cast(pl.Float64).alias("_team_tgt_rk"))
        .sort(["game_id", "team", "pos", "neg_tgt", "eff_rank", "gsis_id"])
        .with_columns(
            (pl.int_range(pl.len()).over(["game_id", "team", "pos"]) + 1).cast(pl.Float64).alias("_pos_tgt_rk")
        )
        .sort(["game_id", "team", "neg_car", "eff_rank", "gsis_id"])
        .with_columns((pl.int_range(pl.len()).over(["game_id", "team"]) + 1).cast(pl.Float64).alias("_team_car_rk"))
        .sort(["game_id", "team", "pos", "neg_car", "eff_rank", "gsis_id"])
        .with_columns(
            (pl.int_range(pl.len()).over(["game_id", "team", "pos"]) + 1).cast(pl.Float64).alias("_pos_car_rk")
        )
        .sort("_row")
    )
    team_tgt_sum = ranked["_team_tgt_sum"].to_numpy().astype(np.float64, copy=False)
    team_car_sum = ranked["_team_car_sum"].to_numpy().astype(np.float64, copy=False)
    pos_tgt_sum = ranked["_pos_tgt_sum"].to_numpy().astype(np.float64, copy=False)
    pos_car_sum = ranked["_pos_car_sum"].to_numpy().astype(np.float64, copy=False)
    return {
        "team_tgt_sum": team_tgt_sum,
        "team_car_sum": team_car_sum,
        "pos_tgt_sum": pos_tgt_sum,
        "pos_car_sum": pos_car_sum,
        "rel_tgt_share": np.where(is_rec, blended_tgt / np.maximum(team_tgt_sum, 0.15), 0.0),
        "rel_car_share": blended_car / np.maximum(team_car_sum, 0.15),
        "pos_rel_tgt_share": np.where(is_rec, blended_tgt / np.maximum(pos_tgt_sum, 0.10), 0.0),
        "pos_rel_car_share": blended_car / np.maximum(pos_car_sum, 0.10),
        "team_tgt_rank": ranked["_team_tgt_rk"].to_numpy().astype(np.float64, copy=False),
        "pos_tgt_rank": ranked["_pos_tgt_rk"].to_numpy().astype(np.float64, copy=False),
        "team_car_rank": ranked["_team_car_rk"].to_numpy().astype(np.float64, copy=False),
        "pos_car_rank": ranked["_pos_car_rk"].to_numpy().astype(np.float64, copy=False),
    }


def _run_stage1_fit(
    pf_df: pl.DataFrame,
    tf_df: pl.DataFrame,
    *,
    cfg: ProjectionResearchConfig,
    build_as_of_dt: datetime,
    pregame_roster_path: Path | None,
    gameday_inactives_dir: Path | None,
    max_workers: int,
) -> dict[str, np.ndarray]:
    n_p, n_t = len(pf_df), len(tf_df)

    t_game = tf_df["game_id"].to_numpy()
    t_team = tf_df["team"].to_numpy()
    t_opp = tf_df["opponent"].to_numpy()
    t_season = tf_df["season"].to_numpy()
    t_week = tf_df["week"].to_numpy()
    t_gtype = tf_df["game_type"].fill_null("REG").to_numpy()
    t_ko_us = tf_df["kickoff_utc"].dt.epoch("us").to_numpy()
    t_played = tf_df["is_played"].fill_null(False).to_numpy()
    t_home = _col_bool(tf_df, "is_designated_home") > 0.5
    t_roof = _col_str(tf_df, "roof_type", "")
    t_surf = _col_str(tf_df, "surface", "")

    p_game = pf_df["game_id"].to_numpy()
    p_gsis = pf_df["gsis_id"].to_numpy()
    p_team = pf_df["team"].to_numpy()
    p_season = pf_df["season"].to_numpy()
    p_week = pf_df["week"].to_numpy()
    p_gtype = pf_df["game_type"].fill_null("REG").to_numpy()
    p_ko_us = pf_df["kickoff_utc"].dt.epoch("us").to_numpy()
    p_played = pf_df["is_played"].fill_null(False).to_numpy()
    p_pos = pf_df["classic_position"].to_numpy()
    p_active = pf_df["on_active_roster"].fill_null(False).to_numpy()
    p_rep = _col_str(pf_df, "report_status", "")
    p_prac = _col_str(pf_df, "practice_status", "")
    p_wed = _col_str(pf_df, "wednesday_practice_status", "")
    p_thu = _col_str(pf_df, "thursday_practice_status", "")
    p_fri = _col_str(pf_df, "friday_practice_status", "")
    p_snapped = pf_df["realized_played_offense_snap"].fill_null(False).to_numpy().astype(np.float64)
    p_is_gameday_inactive = _col_bool(pf_df, "is_gameday_inactive") > 0.5
    p_is_fb = _col_bool(pf_df, "is_listed_fullback")

    gameday_inactive_eff = _load_gameday_inactives_flags(
        gameday_inactives_dir,
        pregame_roster_path,
        pf_df,
        p_rep,
        p_is_gameday_inactive,
        build_as_of_dt,
    )
    p_eligible_before = p_active & (p_rep != "Out")
    p_eligible_with = p_eligible_before & (~gameday_inactive_eff)

    team_key_df = pl.DataFrame({"game_id": t_game, "team": t_team, "_t_idx": np.arange(n_t, dtype=np.int64)})
    p_to_t = (
        pl.DataFrame({"game_id": p_game, "team": p_team})
        .join(team_key_df, on=["game_id", "team"], how="left")["_t_idx"]
        .fill_null(-1)
        .to_numpy()
    )
    valid_p_t = p_to_t >= 0
    opp_to_t = (
        pl.DataFrame({"game_id": t_game, "team": t_opp})
        .join(team_key_df, on=["game_id", "team"], how="left")["_t_idx"]
        .fill_null(-1)
        .to_numpy()
    )

    t_used_roster_flags = np.zeros(n_t, dtype=bool)
    if np.any(gameday_inactive_eff & valid_p_t):
        t_used_roster_flags[p_to_t[gameday_inactive_eff & valid_p_t]] = True
    p_used_roster_flags = valid_p_t & t_used_roster_flags[np.maximum(p_to_t, 0)]

    t_is_dome = (t_roof == "dome").astype(np.float64)
    t_is_turf = (np.char.find(np.char.lower(t_surf.astype(str)), "turf") >= 0).astype(np.float64)
    t_temp = _col_float(tf_df, "temperature_fahrenheit")
    t_wind = _col_float(tf_df, "wind_speed_mph")
    t_gust = _col_float(tf_df, "wind_gust_mph")
    t_precip = _col_float(tf_df, "precipitation_probability", 0.0)
    t_temp = np.where(t_is_dome > 0.5, 70.0, np.where(np.isfinite(t_temp), t_temp, 60.0))
    t_wind = np.where(t_is_dome > 0.5, 0.0, np.where(np.isfinite(t_wind), t_wind, 7.5))
    t_gust = np.where(t_is_dome > 0.5, 0.0, np.where(np.isfinite(t_gust), t_gust, t_wind))
    t_precip = np.where(t_is_dome > 0.5, 0.0, np.where(np.isfinite(t_precip), np.clip(t_precip, 0.0, 1.0), 0.10))

    rank = _col_float(pf_df, "position_order_rank", 10.0)
    has_chart = pf_df["depth_source_kind"].is_not_null().to_numpy().astype(np.float64)
    orig_is_starter = _col_bool(pf_df, "is_listed_starter")
    orig_is_proj_qb = _col_bool(pf_df, "is_projected_starting_qb")
    orig_higher_out = _col_bool(pf_df, "higher_ranked_teammate_out_or_doubtful")
    unavail_before = (~p_active) | (p_rep == "Out") | (p_rep == "Doubtful")
    unavail_with = unavail_before | gameday_inactive_eff
    depth_before = _compute_effective_depth_features(
        p_game,
        p_team,
        p_pos,
        p_gsis,
        rank,
        has_chart,
        orig_is_starter,
        orig_is_proj_qb,
        orig_higher_out,
        unavail_before,
    )
    depth_with = _compute_effective_depth_features(
        p_game, p_team, p_pos, p_gsis, rank, has_chart, orig_is_starter, orig_is_proj_qb, orig_higher_out, unavail_with
    )

    in_season_tc, offseason_tc = _compute_team_change_flags(p_gsis, p_team, p_season, p_ko_us, p_played, p_snapped)

    is_qb_p = (p_pos == "QB").astype(np.float64)
    is_rb_p = (p_pos == "RB").astype(np.float64)
    is_wr_p = (p_pos == "WR").astype(np.float64)
    is_te_p = (p_pos == "TE").astype(np.float64)
    inj_cat = _col_str(pf_df, "injury_category", "none")

    missed_games = np.minimum(_col_float(pf_df, "consecutive_team_games_missed", 0.0), 8.0)
    play_rate_l8 = _col_float(pf_df, "prior_candidate_played_offense_rate_l8", 0.5)
    st_share_l8 = _col_float(pf_df, "special_teams_snap_share_l8", 0.0)
    st_share_ewma = _col_float(pf_df, "special_teams_snap_share_ewma", 0.0)
    prac_traj = _col_float(pf_df, "practice_trajectory_score", 0.0)
    wed_code = _prac_code(p_wed)
    thu_code = _prac_code(p_thu)
    fri_code = _prac_code(p_fri)
    is_doubtful = (p_rep == "Doubtful").astype(np.float64)
    is_quest = (p_rep == "Questionable").astype(np.float64)
    is_dnp = (_prac_code(p_prac) < -1.5).astype(np.float64)
    is_lp = ((_prac_code(p_prac) > -1.5) & (_prac_code(p_prac) < -0.5)).astype(np.float64)
    is_rest_vet = _col_bool(pf_df, "is_resting_veteran")
    is_dnp_non_rest = is_dnp * (1.0 - is_rest_vet)
    inj_severity = is_doubtful * 2.0 + is_quest * 1.0 + is_dnp_non_rest * 1.5 + is_lp * 0.5
    is_dnp_soft = is_dnp * (inj_cat == "soft_tissue_lower").astype(np.float64)
    is_dnp_quest = is_dnp * is_quest
    missed_prev_inj = _col_bool(pf_df, "missed_previous_game_with_injury")
    played_on_inj_prev = _col_bool(pf_df, "played_on_injury_report_last_week")
    is_ir_ret = _col_bool(pf_df, "is_injured_reserve_designated_return")
    snap_ewma = _col_float(pf_df, "offense_snap_share_ewma", 0.0)
    snap_l1_f = _col_float(pf_df, "offense_snap_share_l1", 0.0)
    snap_l3_f = _col_float(pf_df, "offense_snap_share_l3", 0.0)
    snap_l8_f = _col_float(pf_df, "offense_snap_share_l8", 0.0)
    snap_seas_f = _col_float(pf_df, "offense_snap_share_season", 0.0)
    is_st_ace = ((st_share_l8 >= 0.40) & (snap_ewma < 0.15)).astype(np.float64)
    is_snapshot = (pf_df["depth_source_kind"].fill_null("").to_numpy() == "snapshot").astype(np.float64)

    real_off_snaps = _col_float(pf_df, "realized_offense_snaps", 0.0)
    real_p_att = _col_float(pf_df, "realized_pass_attempts", 0.0)
    real_p_cmp = _col_float(pf_df, "realized_completions", 0.0)
    real_p_yds = _col_float(pf_df, "realized_passing_yards", 0.0)
    real_p_td = _col_float(pf_df, "realized_passing_tds", 0.0)
    real_p_int = _col_float(pf_df, "realized_passing_interceptions", 0.0)
    real_car = _col_float(pf_df, "realized_carries", 0.0)
    real_ru_yds = _col_float(pf_df, "realized_rushing_yards", 0.0)
    real_ru_td = _col_float(pf_df, "realized_rushing_tds", 0.0)
    real_tgt = _col_float(pf_df, "realized_targets", 0.0)
    real_rec = _col_float(pf_df, "realized_receptions", 0.0)
    real_re_yds = _col_float(pf_df, "realized_receiving_yards", 0.0)
    real_re_td = _col_float(pf_df, "realized_receiving_tds", 0.0)
    real_fum = _col_float(pf_df, "realized_fumbles_lost_total", 0.0)
    p_meaningful_qb = ((p_snapped > 0.5) & ((real_off_snaps >= 3.0) | ((real_p_att + real_car) >= 1.0))).astype(
        np.float64
    )

    def _avail_matrix(
        depth: dict[str, np.ndarray], roster_flag: np.ndarray | None
    ) -> tuple[np.ndarray, tuple[int, ...]]:
        cols_with_mono: list[tuple[np.ndarray, int]] = [
            (play_rate_l8, +1),
            (depth["is_starter"], +1),
            (depth["is_proj_qb"], +1),
            (snap_ewma, +1),
            (missed_games, -1),
            (is_doubtful, -1),
            (missed_prev_inj, -1),
            (st_share_l8, -1),
            (st_share_ewma, 0),
            (is_st_ace, -1),
            (p_is_fb, 0),
            (is_dnp, 0),
            (is_dnp_non_rest, 0),
            (inj_severity, 0),
            (is_dnp_soft, 0),
            (is_dnp_quest, 0),
            (_prac_code(p_prac), 0),
            (wed_code, 0),
            (thu_code, 0),
            (fri_code, 0),
            (prac_traj, 0),
            (snap_l1_f, 0),
            (snap_l3_f, 0),
            (snap_l8_f, 0),
            (snap_seas_f, 0),
            (_col_float(pf_df, "offense_snaps_l1", 0.0), 0),
            (_col_float(pf_df, "offense_snaps_ewma", 0.0), 0),
            (is_quest, 0),
            (is_lp, 0),
            (is_rest_vet, 0),
            (_col_bool(pf_df, "injury_report_has_game_statuses"), 0),
            (has_chart, 0),
            (depth["inv_rank"], 0),
            (depth["is_r1"], 0),
            (depth["is_r2"], 0),
            (depth["is_r3"], 0),
            (depth["higher_out"], 0),
            (is_ir_ret, 0),
            (played_on_inj_prev, 0),
            (_col_float(pf_df, "games_since_last_injury_absence", 10.0), 0),
            ((inj_cat == "soft_tissue_lower").astype(np.float64), 0),
            ((inj_cat == "joint_lower").astype(np.float64), 0),
            ((inj_cat == "upper_body").astype(np.float64), 0),
            ((inj_cat == "concussion").astype(np.float64), 0),
            ((inj_cat == "illness_rest").astype(np.float64), 0),
            (_col_float(pf_df, "prior_offense_games_l8", 0.0) / 8.0, 0),
            ((_col_float(pf_df, "prior_offense_games_l8", 0.0) == 0.0).astype(np.float64), 0),
            (1.0 / np.maximum(_col_float(pf_df, "draft_round", 8.0), 1.0), 0),
            ((_col_float(pf_df, "seasons_since_rookie", 3.0) == 0.0).astype(np.float64), 0),
            (_col_float(pf_df, "team_active_offense_candidates", 12.0), 0),
            (_col_float(pf_df, "position_active_candidates", 3.0), 0),
            (_col_bool(pf_df, "is_same_head_coach_as_prior_season"), 0),
            (is_snapshot, 0),
            (in_season_tc, 0),
            (offseason_tc, 0),
        ]
        if roster_flag is not None:
            cols_with_mono.append((roster_flag.astype(np.float64), +1))
        mat = np.column_stack([c for c, _ in cols_with_mono]).astype(np.float64)
        mono = tuple(m for _, m in cols_with_mono)
        return mat, mono

    X_avail_before, avail_mono_before = _avail_matrix(depth_before, None)
    X_avail_with, avail_mono_with = _avail_matrix(depth_with, p_used_roster_flags)

    p_target_mask = (p_season >= PROJECTION_MIN_SEASON) | (~p_played)
    t_target_mask = (t_season >= PROJECTION_MIN_SEASON) | (~t_played)
    p_blocks = _build_walk_forward_blocks(p_target_mask, p_season, p_week, p_gtype, p_played, p_ko_us)
    t_blocks = _build_walk_forward_blocks(t_target_mask, t_season, t_week, t_gtype, t_played, t_ko_us)
    flagged_p_idx = np.flatnonzero(p_used_roster_flags)

    realized_snap_share = _col_float(pf_df, "realized_offense_snap_share", 0.0)
    y_drag_target = np.clip(realized_snap_share / np.maximum(snap_ewma, 0.15), 0.35, 1.25)
    drag_train_mask = p_played & p_eligible_with & (p_snapped > 0.5) & (snap_ewma > 0.15)
    X_drag = np.column_stack(
        [
            is_quest,
            is_doubtful,
            is_dnp,
            is_lp,
            (inj_cat == "soft_tissue_lower").astype(np.float64),
            (inj_cat == "joint_lower").astype(np.float64),
            (inj_cat == "upper_body").astype(np.float64),
            (inj_cat == "concussion").astype(np.float64),
            played_on_inj_prev,
            missed_prev_inj,
            is_ir_ret,
            depth_with["is_starter"],
            is_qb_p,
            is_rb_p,
            is_wr_p,
            is_te_p,
            prac_traj,
        ]
    ).astype(np.float64)
    X_drag_healthy = X_drag.copy()
    X_drag_healthy[:, :11] = 0.0
    X_drag_healthy[:, 16] = 0.0
    cf_drag: dict[str, tuple[np.ndarray, np.ndarray]] = {"healthy": (np.arange(n_p, dtype=np.intp), X_drag_healthy)}
    if len(flagged_p_idx) > 0:
        X_drag_before = X_drag[flagged_p_idx].copy()
        X_drag_before[:, 11] = depth_before["is_starter"][flagged_p_idx]
        cf_drag["before"] = (flagged_p_idx, X_drag_before)

    avail_specs: list[_TargetFitSpec] = []
    avail_n_est = max(15, round(85 * cfg.tree_complexity_scale))
    for pos in _SKILL_POSITIONS:
        pos_mask = p_pos == pos
        y_av = p_meaningful_qb if pos == "QB" else p_snapped
        clip_hi = 0.996 if pos == "QB" else 0.995
        fb_av = 0.45 if pos == "QB" else 0.72
        avail_specs.append(
            _TargetFitSpec(
                key=f"avail_before__{pos}",
                X=X_avail_before,
                y=y_av,
                ko_us=p_ko_us,
                blocks=p_blocks,
                eligible_train=p_played & p_eligible_before & pos_mask,
                task="binary",
                row_seasons=p_season,
                half_life_seasons=1.25 * cfg.recency_half_life_seasons,
                glm_l2_per_row=1.5,
                glm_l2_scale=cfg.glm_l2_scale,
                monotone=avail_mono_before,
                n_estimators=avail_n_est,
                max_depth=4,
                num_leaves=15,
                reg_lambda_tree=1.0,
                learning_rate=0.08,
                fallback_value=fb_av,
                clip_bounds=(1e-4, clip_hi),
            )
        )
        if len(flagged_p_idx) > 0:
            avail_specs.append(
                _TargetFitSpec(
                    key=f"avail_with__{pos}",
                    X=X_avail_with,
                    y=y_av,
                    ko_us=p_ko_us,
                    blocks=p_blocks,
                    eligible_train=p_played & p_eligible_with & pos_mask,
                    task="binary",
                    row_seasons=p_season,
                    half_life_seasons=1.25 * cfg.recency_half_life_seasons,
                    glm_l2_per_row=1.5,
                    glm_l2_scale=cfg.glm_l2_scale,
                    monotone=avail_mono_with,
                    n_estimators=avail_n_est,
                    max_depth=4,
                    num_leaves=15,
                    reg_lambda_tree=1.0,
                    learning_rate=0.08,
                    fallback_value=fb_av,
                    clip_bounds=(1e-4, clip_hi),
                )
            )
    avail_specs.append(
        _TargetFitSpec(
            key="drag",
            X=X_drag,
            y=y_drag_target,
            ko_us=p_ko_us,
            blocks=p_blocks,
            eligible_train=drag_train_mask,
            task="regression",
            row_seasons=p_season,
            half_life_seasons=1.25 * cfg.recency_half_life_seasons,
            glm_l2_scale=cfg.glm_l2_scale,
            n_estimators=max(10, round(45 * cfg.tree_complexity_scale)),
            max_depth=4,
            num_leaves=15,
            fallback_value=1.0,
            clip_bounds=(0.45, 1.15),
            counterfactuals=cf_drag,
        )
    )
    avail_drag_results = _run_targets_two_phase(avail_specs, max_workers)
    drag_res = avail_drag_results["drag"]

    before_p_active = np.zeros(n_p, dtype=np.float64)
    pred_p_active = np.zeros(n_p, dtype=np.float64)
    for pos in _SKILL_POSITIONS:
        pm = p_pos == pos
        bef_sub = avail_drag_results[f"avail_before__{pos}"].projected
        before_p_active = np.where(pm, bef_sub, before_p_active)
        if len(flagged_p_idx) > 0:
            with_sub = avail_drag_results[f"avail_with__{pos}"].projected
            pred_p_active = np.where(pm, np.where(p_used_roster_flags, with_sub, bef_sub), pred_p_active)
        else:
            pred_p_active = np.where(pm, bef_sub, pred_p_active)
    before_p_active = np.where(p_eligible_before, before_p_active, 0.0)
    pred_p_active = np.where(p_eligible_with, pred_p_active, 0.0)

    has_injury_concern = (
        (is_quest > 0.5)
        | (is_doubtful > 0.5)
        | (is_dnp > 0.5)
        | (is_lp > 0.5)
        | (missed_prev_inj > 0.5)
        | (~np.isin(inj_cat, ["none", "illness_rest"]))
    )
    healthy_drag_denom = np.maximum(drag_res.counterfactual_projected["healthy"], 0.85)
    pred_injury_drag = np.where(has_injury_concern, np.clip(drag_res.projected / healthy_drag_denom, 0.55, 0.99), 1.0)
    drag_proj_before = drag_res.projected.copy()
    if len(flagged_p_idx) > 0:
        drag_proj_before[flagged_p_idx] = drag_res.counterfactual_projected["before"]
    before_injury_drag = np.where(has_injury_concern, np.clip(drag_proj_before / healthy_drag_denom, 0.55, 0.99), 1.0)

    p_agg_df = (
        pl.DataFrame(
            {
                "game_id": p_game,
                "team": p_team,
                "y_att": real_p_att,
                "y_cmp": real_p_cmp,
                "y_pyds": real_p_yds,
                "y_ptd": real_p_td,
                "y_pint": real_p_int,
                "y_car": real_car,
                "y_ruyds": real_ru_yds,
                "y_rutd": real_ru_td,
                "y_tgt": real_tgt,
                "y_rec": real_rec,
                "y_reyds": real_re_yds,
                "y_retd": real_re_td,
                "y_fum": real_fum,
                "agg_tgt_ewma": np.where(
                    p_eligible_with, pred_p_active * _col_float(pf_df, "receiving_target_share_ewma", 0.0), 0.0
                ),
                "agg_car_ewma": np.where(
                    p_eligible_with, pred_p_active * _col_float(pf_df, "team_carry_share_ewma", 0.0), 0.0
                ),
                "agg_tgt_ewma_before": np.where(
                    p_eligible_before, before_p_active * _col_float(pf_df, "receiving_target_share_ewma", 0.0), 0.0
                ),
                "agg_car_ewma_before": np.where(
                    p_eligible_before, before_p_active * _col_float(pf_df, "team_carry_share_ewma", 0.0), 0.0
                ),
                "qb_p_act": np.where(depth_with["is_proj_qb"] > 0.5, pred_p_active, 0.0),
                "qb_p_act_before": np.where(depth_before["is_proj_qb"] > 0.5, before_p_active, 0.0),
                "qb_p_act_feat": np.where(
                    depth_before["is_proj_qb"] > 0.5,
                    np.where(p_eligible_before, np.maximum(play_rate_l8, 0.5), 0.0),
                    0.0,
                ),
                "qb2_epa": np.where(
                    (is_qb_p > 0.5) & (depth_with["is_r2"] > 0.5),
                    _col_float(pf_df, "passing_epa_per_dropback_l8", np.nan),
                    np.nan,
                ),
                "qb2_starts": np.where(
                    (is_qb_p > 0.5) & (depth_with["is_r2"] > 0.5),
                    _col_float(pf_df, "prior_offense_games_l8", np.nan),
                    np.nan,
                ),
                "qb2_int": np.where(
                    (is_qb_p > 0.5) & (depth_with["is_r2"] > 0.5),
                    _col_float(pf_df, "passing_interceptions_l8", np.nan)
                    / np.maximum(_col_float(pf_df, "pass_attempts_l8", 25.0), 10.0),
                    np.nan,
                ),
                "qb2_rush_yds": np.where(
                    (is_qb_p > 0.5) & (depth_with["is_r2"] > 0.5),
                    _col_float(pf_df, "rushing_yards_l8", np.nan),
                    np.nan,
                ),
            }
        )
        .group_by(["game_id", "team"])
        .agg(
            pl.col("y_att").sum(),
            pl.col("y_cmp").sum(),
            pl.col("y_pyds").sum(),
            pl.col("y_ptd").sum(),
            pl.col("y_pint").sum(),
            pl.col("y_car").sum(),
            pl.col("y_ruyds").sum(),
            pl.col("y_rutd").sum(),
            pl.col("y_tgt").sum(),
            pl.col("y_rec").sum(),
            pl.col("y_reyds").sum(),
            pl.col("y_retd").sum(),
            pl.col("y_fum").sum(),
            pl.col("agg_tgt_ewma").sum(),
            pl.col("agg_car_ewma").sum(),
            pl.col("agg_tgt_ewma_before").sum(),
            pl.col("agg_car_ewma_before").sum(),
            pl.col("qb_p_act").max(),
            pl.col("qb_p_act_before").max(),
            pl.col("qb_p_act_feat").max(),
            pl.col("qb2_epa").drop_nulls().first(),
            pl.col("qb2_starts").drop_nulls().first(),
            pl.col("qb2_int").drop_nulls().first(),
            pl.col("qb2_rush_yds").drop_nulls().first(),
        )
    )
    t_joined = pl.DataFrame({"game_id": t_game, "team": t_team}).join(p_agg_df, on=["game_id", "team"], how="left")
    y_t_att = t_joined["y_att"].fill_null(0.0).to_numpy()
    y_t_pyds = t_joined["y_pyds"].fill_null(0.0).to_numpy()
    y_t_ptd = t_joined["y_ptd"].fill_null(0.0).to_numpy()
    y_t_car = t_joined["y_car"].fill_null(0.0).to_numpy()
    y_t_ruyds = t_joined["y_ruyds"].fill_null(0.0).to_numpy()
    y_t_rutd = t_joined["y_rutd"].fill_null(0.0).to_numpy()
    y_t_tgt = t_joined["y_tgt"].fill_null(0.0).to_numpy()
    y_t_int = t_joined["y_pint"].fill_null(0.0).to_numpy()
    y_t_fum = t_joined["y_fum"].fill_null(0.0).to_numpy()
    t_qb_p_act = t_joined["qb_p_act"].fill_null(0.95).to_numpy()
    t_qb_p_act_before = t_joined["qb_p_act_before"].fill_null(0.95).to_numpy()
    t_qb_p_act_feat = t_joined["qb_p_act_feat"].fill_null(0.95).to_numpy()
    t_agg_tgt_ewma = t_joined["agg_tgt_ewma"].fill_null(0.9).to_numpy()
    t_agg_car_ewma = t_joined["agg_car_ewma"].fill_null(0.9).to_numpy()
    t_agg_tgt_before = t_joined["agg_tgt_ewma_before"].fill_null(0.9).to_numpy()
    t_agg_car_before = t_joined["agg_car_ewma_before"].fill_null(0.9).to_numpy()

    opp_idx_safe = np.maximum(opp_to_t, 0)
    has_opp = opp_to_t >= 0
    y_dst_sacks = _col_float(tf_df, "realized_dst_sacks", 0.0)
    y_dst_ints = _col_float(tf_df, "realized_dst_interceptions", 0.0)
    y_dst_fums = _col_float(tf_df, "realized_dst_fumble_recoveries", 0.0)
    y_dst_tds = _col_float(tf_df, "realized_dst_touchdowns", 0.0)
    y_dst_saf = _col_float(tf_df, "realized_dst_safeties", 0.0)
    y_dst_blk = _col_float(tf_df, "realized_dst_blocked_kicks", 0.0)
    y_dst_ret2 = _col_float(tf_df, "realized_dst_two_point_returns", 0.0)
    y_dst_pa = _col_float(tf_df, "realized_points_allowed_excluding_offense", 21.0)
    y_t_pass_epa = _col_float(tf_df, "realized_team_pass_epa")
    y_t_rush_epa = _col_float(tf_df, "realized_team_rush_epa")
    y_t_proe = _col_float(tf_df, "realized_team_proe")
    y_t_sec = _col_float(tf_df, "realized_team_seconds_per_play")

    y_t_sacks_suffered = np.where(has_opp, y_dst_sacks[opp_idx_safe], 2.2)
    y_t_points_scored = np.where(has_opp, y_dst_pa[opp_idx_safe], 22.0)
    y_t_dropbacks = np.maximum(y_t_att + y_t_sacks_suffered, 1.0)
    y_t_plays = np.maximum(y_t_dropbacks + y_t_car, 1.0)
    y_t_pass_rate = np.clip(y_t_dropbacks / y_t_plays, 0.20, 0.90)
    y_t_sack_rate = np.clip(y_t_sacks_suffered / y_t_dropbacks, 0.0, 0.30)
    y_t_int_rate = np.clip(y_t_int / np.maximum(y_t_att, 1.0), 0.0, 0.20)

    t_qb_prior_starts = _col_float(tf_df, "projected_qb_prior_starts_l16", 8.0)
    t_qb_epa = _col_float(tf_df, "projected_qb_pass_epa_per_dropback_l8", 0.05)
    t_qb_sos_epa = _col_float(tf_df, "projected_qb_schedule_adjusted_pass_epa_per_dropback_l8", 0.05)
    t_reg_qb_epa = _col_float(tf_df, "team_regular_qb_pass_epa_per_dropback_l16", 0.05)
    t_qb_epa_gap = _col_float(tf_df, "team_projected_qb_epa_gap", 0.0)
    t_qb_sack = _col_float(tf_df, "projected_qb_sack_rate_l8", 0.065)
    t_qb_int = _col_float(tf_df, "projected_qb_interception_rate_l8", 0.023)
    t_qb_chg = _col_bool(tf_df, "is_projected_qb_change")
    t_qb_rush_yds = _col_float(tf_df, "projected_qb_rush_yards_per_game_l8", 12.0)

    def _t_feat_arr(col: str) -> np.ndarray:
        arr = _col_float(tf_df, col)
        for sfx in ("_season", "_l3"):
            if col.endswith(sfx):
                l8_col = f"{col[: -len(sfx)]}_l8"
                if l8_col in tf_df.columns:
                    l8 = _col_float(tf_df, l8_col)
                    return np.where(np.isfinite(arr), arr, l8)
        return arr

    sos_off_epa = _col_float(tf_df, "schedule_adjusted_offense_epa_per_play_ewma")
    sos_def_epa = _col_float(tf_df, "schedule_adjusted_defense_epa_per_play_allowed_ewma")
    sos_off_pepa = _col_float(tf_df, "schedule_adjusted_offense_pass_epa_per_dropback_ewma")
    sos_def_pepa = _col_float(tf_df, "schedule_adjusted_defense_pass_epa_allowed_per_dropback_ewma")
    sos_off_pts = _col_float(tf_df, "schedule_adjusted_offense_points_ewma")
    sos_def_pts = _col_float(tf_df, "schedule_adjusted_defense_points_allowed_ewma")
    sos_off_pr = _col_float(tf_df, "schedule_adjusted_offense_pass_rate_ewma")
    sos_off_sr = _col_float(tf_df, "schedule_adjusted_offense_sack_rate_ewma")
    sos_def_sr = _col_float(tf_df, "schedule_adjusted_defense_sack_rate_forced_ewma")
    opp_sos_off_epa = _col_float(tf_df, "opponent_schedule_adjusted_offense_epa_per_play_ewma")
    opp_sos_def_epa = _col_float(tf_df, "opponent_schedule_adjusted_defense_epa_per_play_allowed_ewma")
    opp_sos_off_pepa = _col_float(tf_df, "opponent_schedule_adjusted_offense_pass_epa_per_dropback_ewma")
    opp_sos_def_pepa = _col_float(tf_df, "opponent_schedule_adjusted_defense_pass_epa_allowed_per_dropback_ewma")
    opp_sos_off_pts = _col_float(tf_df, "opponent_schedule_adjusted_offense_points_ewma")
    opp_sos_def_pts = _col_float(tf_df, "opponent_schedule_adjusted_defense_points_allowed_ewma")
    opp_sos_off_pr = _col_float(tf_df, "opponent_schedule_adjusted_offense_pass_rate_ewma")
    opp_sos_off_sr = _col_float(tf_df, "opponent_schedule_adjusted_offense_sack_rate_ewma")
    opp_sos_def_sr = _col_float(tf_df, "opponent_schedule_adjusted_defense_sack_rate_forced_ewma")

    sos_net_epa = sos_off_epa - opp_sos_def_epa
    sos_opp_net_epa = opp_sos_off_epa - sos_def_epa
    sos_game_diff = sos_net_epa - sos_opp_net_epa
    sos_net_pts = 0.5 * (sos_off_pts + opp_sos_def_pts)
    sos_opp_net_pts = 0.5 * (opp_sos_off_pts + sos_def_pts)

    t_named_cols: list[tuple[str, np.ndarray]] = [
        ("is_home", t_home.astype(np.float64)),
        ("is_neutral", _col_bool(tf_df, "is_neutral_site")),
        ("is_div", _col_bool(tf_df, "is_division_game")),
        ("rest", _col_float(tf_df, "team_rest_days", 7.0)),
        ("opp_rest", _col_float(tf_df, "opponent_rest_days", 7.0)),
        ("rest_adv", _col_float(tf_df, "rest_days_advantage", 0.0)),
        ("short_wk", _col_bool(tf_df, "is_short_week")),
        ("post_bye", _col_bool(tf_df, "is_post_bye")),
        ("postseason", (t_gtype != "REG").astype(np.float64)),
        ("is_dome", t_is_dome),
        ("is_turf", t_is_turf),
        ("temp", t_temp),
        ("cold", (t_temp <= 35.0).astype(np.float64)),
        ("wind", t_wind),
        ("windy", (t_wind >= 15.0).astype(np.float64)),
        ("gust", t_gust),
        ("precip", t_precip),
        ("same_hc", _col_bool(tf_df, "is_same_head_coach_as_prior_season")),
        ("opp_same_hc", _col_bool(tf_df, "opponent_is_same_head_coach_as_prior_season")),
        ("ol_out", _col_float(tf_df, "ol_starters_out_or_doubtful_count", 0.0)),
        ("opp_dl_out", _col_float(tf_df, "opponent_edge_or_dl_starters_out_count", 0.0)),
        ("opp_cb_out", _col_float(tf_df, "opponent_cb_starters_out_count", 0.0)),
        ("opp_ol_out", _col_float(tf_df, "opponent_ol_starters_out_or_doubtful_count", 0.0)),
        ("opp_qb_chg", _col_bool(tf_df, "opponent_is_projected_qb_change")),
        ("opp_qb_epa", _col_float(tf_df, "opponent_projected_qb_pass_epa_per_dropback_l8", 0.05)),
        ("opp_qb_sos_epa", _col_float(tf_df, "opponent_projected_qb_schedule_adjusted_pass_epa_per_dropback_l8", 0.05)),
        ("opp_qb_sack", _col_float(tf_df, "opponent_projected_qb_sack_rate_l8", 0.065)),
        ("opp_qb_int", _col_float(tf_df, "opponent_projected_qb_interception_rate_l8", 0.023)),
        ("agg_tgt_ewma", t_agg_tgt_ewma),
        ("agg_car_ewma", t_agg_car_ewma),
        ("qb_p_act_feat", t_qb_p_act_feat),
        ("sos_off_epa", sos_off_epa),
        ("sos_def_epa", sos_def_epa),
        ("sos_off_pepa", sos_off_pepa),
        ("sos_def_pepa", sos_def_pepa),
        ("sos_off_pts", sos_off_pts),
        ("sos_def_pts", sos_def_pts),
        ("sos_off_pr", sos_off_pr),
        ("sos_off_sr", sos_off_sr),
        ("sos_def_sr", sos_def_sr),
        ("opp_sos_off_epa", opp_sos_off_epa),
        ("opp_sos_def_epa", opp_sos_def_epa),
        ("opp_sos_off_pepa", opp_sos_off_pepa),
        ("opp_sos_def_pepa", opp_sos_def_pepa),
        ("opp_sos_off_pts", opp_sos_off_pts),
        ("opp_sos_def_pts", opp_sos_def_pts),
        ("opp_sos_off_pr", opp_sos_off_pr),
        ("opp_sos_off_sr", opp_sos_off_sr),
        ("opp_sos_def_sr", opp_sos_def_sr),
        ("sos_net_epa", sos_net_epa),
        ("sos_opp_net_epa", sos_opp_net_epa),
        ("sos_game_diff", sos_game_diff),
        ("sos_net_pts", sos_net_pts),
        ("sos_opp_net_pts", sos_opp_net_pts),
        *(
            (c, _t_feat_arr(c))
            for c in split_names(
                "off_plays_per_game_l3 off_plays_per_game_l8 off_plays_per_game_season "
                "off_neutral_pass_rate_l3 off_neutral_pass_rate_l8 off_neutral_pass_rate_season "
                "off_neutral_seconds_per_play_l8 off_pass_rate_over_expected_l3 off_pass_rate_over_expected_l8 "
                "off_pass_rate_over_expected_season off_dropbacks_per_game_l3 off_dropbacks_per_game_l8 "
                "off_dropbacks_per_game_season off_carries_per_game_l3 off_carries_per_game_l8 "
                "off_carries_per_game_season off_redzone_plays_per_game_l3 off_redzone_plays_per_game_l8 "
                "off_goalline_plays_per_game_l3 off_goalline_plays_per_game_l8 "
                "off_epa_per_play_l3 off_epa_per_play_l8 off_epa_per_play_season "
                "off_pass_epa_per_dropback_l3 off_pass_epa_per_dropback_l8 off_pass_epa_per_dropback_season "
                "off_rush_epa_per_carry_l3 off_rush_epa_per_carry_l8 off_rush_epa_per_carry_season "
                "off_points_per_game_l3 off_points_per_game_l8 off_points_per_game_season "
                "off_sack_rate_suffered_l3 off_sack_rate_suffered_l8 off_sack_rate_suffered_season off_qb_hit_rate_l8 "
                "off_interception_rate_thrown_l3 off_interception_rate_thrown_l8 off_interception_rate_thrown_season "
                "off_turnovers_per_game_l3 off_turnovers_per_game_l8 off_turnovers_per_game_season "
                "off_ftn_play_action_rate_l8 off_ftn_motion_rate_l8 off_ftn_no_huddle_rate_l8 "
                "off_ftn_qb_fault_sack_rate_l8 "
                "def_epa_per_play_allowed_l3 def_epa_per_play_allowed_l8 def_epa_per_play_allowed_season "
                "def_pass_epa_allowed_per_dropback_l3 def_pass_epa_allowed_per_dropback_l8 "
                "def_pass_epa_allowed_per_dropback_season def_rush_epa_allowed_per_carry_l3 "
                "def_rush_epa_allowed_per_carry_l8 def_rush_epa_allowed_per_carry_season "
                "def_points_allowed_excluding_offense_per_game_l3 def_points_allowed_excluding_offense_per_game_l8 "
                "def_points_allowed_excluding_offense_per_game_season "
                "def_sacks_per_game_l3 def_sacks_per_game_l8 def_sacks_per_game_season "
                "def_sack_rate_forced_l3 def_sack_rate_forced_l8 def_sack_rate_forced_season "
                "def_interceptions_per_game_l3 def_interceptions_per_game_l8 def_interceptions_per_game_season "
                "def_fumble_recoveries_per_game_l8 def_fumble_recoveries_per_game_season "
                "def_takeaways_per_game_l3 def_takeaways_per_game_l8 def_takeaways_per_game_season "
                "def_td_and_safety_events_per_game_l16 "
                "def_redzone_td_rate_allowed_l3 def_redzone_td_rate_allowed_l8 def_redzone_td_rate_allowed_season "
                "def_pass_rate_over_expected_faced_l8 def_ftn_blitz_rate_l8 def_ftn_box_defenders_l8 "
                "def_pfr_pressure_rate_l8 def_pfr_missed_tackle_rate_l8 combined_neutral_seconds_per_play_l8 "
                "opponent_off_plays_per_game_l8 opponent_off_neutral_seconds_per_play_l8 "
                "opponent_off_dropbacks_per_game_l8 opponent_off_sack_rate_suffered_l8 opponent_off_qb_hit_rate_l8 "
                "opponent_off_interception_rate_thrown_l8 opponent_off_turnovers_per_game_l8 "
                "opponent_off_points_per_game_l8 opponent_off_epa_per_play_l8 "
                "opponent_off_pass_epa_per_dropback_l8 opponent_off_rush_epa_per_carry_l8 "
                "opponent_off_ftn_play_action_rate_l8 opponent_off_ftn_qb_fault_sack_rate_l8 "
                "opponent_def_draftkings_dst_points_per_game_l8 opponent_def_points_allowed_excluding_offense_per_game_l8 "
                "opponent_def_sacks_per_game_l8 opponent_def_sack_rate_forced_l8 opponent_def_interceptions_per_game_l8 "
                "opponent_def_fumble_recoveries_per_game_l8 opponent_def_takeaways_per_game_l8 "
                "opponent_def_epa_per_play_allowed_l8 opponent_def_pass_epa_allowed_per_dropback_l8 "
                "opponent_def_rush_epa_allowed_per_carry_l8 opponent_def_redzone_td_rate_allowed_l8 "
                "opponent_def_pass_rate_over_expected_faced_l8 opponent_def_pfr_linebacker_safety_yards_allowed_l8 "
                "opponent_def_ftn_blitz_rate_l8 opponent_def_ftn_box_defenders_l8 opponent_def_pfr_pressure_rate_l8 "
                "opponent_def_pfr_missed_tackle_rate_l8 "
                "def_draftkings_dst_points_per_game_l3 def_draftkings_dst_points_per_game_l8 "
                "def_draftkings_dst_points_per_game_season"
            )
        ),
        ("qb_rush_yards", t_qb_rush_yds),
        ("qb_prior_starts", t_qb_prior_starts),
        ("qb_epa", t_qb_epa),
        ("qb_sos_epa", t_qb_sos_epa),
        ("qb_epa_gap", t_qb_epa_gap),
        ("qb_sack", t_qb_sack),
        ("qb_int", t_qb_int),
        ("qb_chg", t_qb_chg),
    ]
    t_col_idx = {name: i for i, (name, _) in enumerate(t_named_cols)}
    X_team = np.column_stack([arr for _, arr in t_named_cols]).astype(np.float64)

    qb2_epa_arr = t_joined["qb2_epa"].to_numpy().astype(np.float64)
    qb2_starts_arr = t_joined["qb2_starts"].to_numpy().astype(np.float64)
    qb2_int_arr = t_joined["qb2_int"].to_numpy().astype(np.float64)
    qb2_rush_arr = t_joined["qb2_rush_yds"].to_numpy().astype(np.float64)
    qb1_epa_ref = np.where(np.isfinite(t_reg_qb_epa), t_reg_qb_epa, 0.05)
    fb_qb2_epa = np.where(np.isfinite(qb2_epa_arr), qb2_epa_arr, qb1_epa_ref - 0.14)
    fb_qb2_starts = np.where(np.isfinite(qb2_starts_arr), qb2_starts_arr, 2.0)
    fb_qb2_sack = np.minimum(0.15, np.where(np.isfinite(t_qb_sack), t_qb_sack + 0.025, 0.090))
    fb_qb2_int = np.where(
        np.isfinite(qb2_int_arr),
        np.clip(qb2_int_arr, 0.01, 0.08),
        np.minimum(0.06, np.where(np.isfinite(t_qb_int), t_qb_int + 0.012, 0.035)),
    )
    fb_qb2_rush = np.where(np.isfinite(qb2_rush_arr), qb2_rush_arr, 6.0)

    def _apply_qb_out_cols(mat: np.ndarray, idx_slice: np.ndarray | None = None) -> None:
        sl = slice(None) if idx_slice is None else idx_slice
        mat[:, t_col_idx["qb_rush_yards"]] = fb_qb2_rush[sl]
        mat[:, t_col_idx["qb_prior_starts"]] = fb_qb2_starts[sl]
        mat[:, t_col_idx["qb_epa"]] = fb_qb2_epa[sl]
        mat[:, t_col_idx["qb_sos_epa"]] = fb_qb2_epa[sl]
        mat[:, t_col_idx["qb_epa_gap"]] = (fb_qb2_epa - qb1_epa_ref)[sl]
        mat[:, t_col_idx["qb_sack"]] = fb_qb2_sack[sl]
        mat[:, t_col_idx["qb_int"]] = fb_qb2_int[sl]
        mat[:, t_col_idx["qb_chg"]] = 1.0

    X_team_qb1_in = X_team.copy()
    X_team_qb1_in[:, t_col_idx["qb_chg"]] = 0.0
    X_team_qb1_out = X_team.copy()
    _apply_qb_out_cols(X_team_qb1_out)

    X_team_before = X_team.copy()
    X_team_before[:, t_col_idx["agg_tgt_ewma"]] = t_agg_tgt_before
    X_team_before[:, t_col_idx["agg_car_ewma"]] = t_agg_car_before
    X_team_before[:, t_col_idx["qb_p_act_feat"]] = np.where(t_qb_p_act_before > 0.05, t_qb_p_act_feat, 0.0)

    all_t_idx = np.arange(n_t, dtype=np.intp)
    flagged_t_idx = np.flatnonzero(t_used_roster_flags)
    cf_team_all: dict[str, tuple[np.ndarray, np.ndarray]] = {
        "qb1_in": (all_t_idx, X_team_qb1_in),
        "qb1_out": (all_t_idx, X_team_qb1_out),
    }
    if len(flagged_t_idx) > 0:
        X_team_qb1_in_before = X_team_before[flagged_t_idx].copy()
        X_team_qb1_in_before[:, t_col_idx["qb_chg"]] = 0.0
        X_team_qb1_out_before = X_team_before[flagged_t_idx].copy()
        _apply_qb_out_cols(X_team_qb1_out_before, flagged_t_idx)
        cf_team_all["before"] = (flagged_t_idx, X_team_before[flagged_t_idx])
        cf_team_all["qb1_in_before"] = (flagged_t_idx, X_team_qb1_in_before)
        cf_team_all["qb1_out_before"] = (flagged_t_idx, X_team_qb1_out_before)
    cf_team_before = {"before": (flagged_t_idx, X_team_before[flagged_t_idx])} if len(flagged_t_idx) > 0 else None

    t_common = split_names(
        "is_home is_neutral is_div rest opp_rest rest_adv short_wk post_bye postseason "
        "is_dome is_turf temp cold wind windy gust precip same_hc opp_same_hc"
    )
    t_qb_own = split_names(
        "qb_rush_yards qb_prior_starts qb_epa qb_sos_epa qb_epa_gap qb_sack qb_int qb_chg ol_out qb_p_act_feat"
    )
    t_qb_opp = split_names("opp_qb_chg opp_qb_epa opp_qb_sos_epa opp_qb_sack opp_qb_int opp_ol_out")
    t_sos_all = split_names(
        "sos_off_epa sos_def_epa sos_off_pepa sos_def_pepa sos_off_pts sos_def_pts sos_off_pr sos_off_sr sos_def_sr "
        "opp_sos_off_epa opp_sos_def_epa opp_sos_off_pepa opp_sos_def_pepa opp_sos_off_pts opp_sos_def_pts "
        "opp_sos_off_pr opp_sos_off_sr opp_sos_def_sr sos_net_epa sos_opp_net_epa sos_game_diff sos_net_pts sos_opp_net_pts"
    )
    t_cols_pace = tuple(
        dict.fromkeys(
            [
                *t_common,
                *t_qb_own,
                *split_names(
                    "sos_off_epa sos_off_pts sos_off_pr opp_sos_off_epa opp_sos_def_epa sos_game_diff "
                    "off_plays_per_game_l3 off_plays_per_game_l8 off_plays_per_game_season "
                    "off_neutral_seconds_per_play_l8 combined_neutral_seconds_per_play_l8 "
                    "off_neutral_pass_rate_l3 off_neutral_pass_rate_l8 off_neutral_pass_rate_season "
                    "off_pass_rate_over_expected_l3 off_pass_rate_over_expected_l8 off_pass_rate_over_expected_season "
                    "off_dropbacks_per_game_l3 off_dropbacks_per_game_l8 off_dropbacks_per_game_season "
                    "off_carries_per_game_l3 off_carries_per_game_l8 off_carries_per_game_season "
                    "off_ftn_no_huddle_rate_l8 off_ftn_motion_rate_l8 opponent_off_plays_per_game_l8 "
                    "opponent_off_neutral_seconds_per_play_l8 agg_tgt_ewma agg_car_ewma"
                ),
            ]
        )
    )
    t_cols_off = tuple(
        dict.fromkeys(
            [
                *t_common,
                *t_qb_own,
                *t_sos_all,
                *split_names(
                    "opp_dl_out opp_cb_out agg_tgt_ewma agg_car_ewma "
                    "off_points_per_game_l3 off_points_per_game_l8 off_points_per_game_season "
                    "off_epa_per_play_l3 off_epa_per_play_l8 off_epa_per_play_season "
                    "off_pass_epa_per_dropback_l3 off_pass_epa_per_dropback_l8 off_pass_epa_per_dropback_season "
                    "off_rush_epa_per_carry_l3 off_rush_epa_per_carry_l8 off_rush_epa_per_carry_season "
                    "off_neutral_pass_rate_l3 off_neutral_pass_rate_l8 off_neutral_pass_rate_season "
                    "off_pass_rate_over_expected_l3 off_pass_rate_over_expected_l8 off_pass_rate_over_expected_season "
                    "off_redzone_plays_per_game_l3 off_redzone_plays_per_game_l8 "
                    "off_goalline_plays_per_game_l3 off_goalline_plays_per_game_l8 "
                    "off_ftn_play_action_rate_l8 off_ftn_motion_rate_l8 "
                    "opponent_def_epa_per_play_allowed_l8 opponent_def_pass_epa_allowed_per_dropback_l8 "
                    "opponent_def_rush_epa_allowed_per_carry_l8 opponent_def_points_allowed_excluding_offense_per_game_l8 "
                    "opponent_def_redzone_td_rate_allowed_l8 opponent_def_pass_rate_over_expected_faced_l8 "
                    "opponent_def_pfr_pressure_rate_l8 opponent_def_ftn_blitz_rate_l8 "
                    "opponent_def_ftn_box_defenders_l8 opponent_def_pfr_missed_tackle_rate_l8"
                ),
            ]
        )
    )
    t_cols_sack_int = tuple(
        dict.fromkeys(
            split_names(
                "is_home is_dome wind windy cold precip ol_out opp_dl_out opp_cb_out "
                "qb_prior_starts qb_epa qb_sos_epa qb_epa_gap qb_sack qb_int qb_chg qb_rush_yards "
                "sos_off_sr opp_sos_def_sr sos_off_pepa opp_sos_def_pepa sos_game_diff "
                "off_sack_rate_suffered_l3 off_sack_rate_suffered_l8 off_sack_rate_suffered_season off_qb_hit_rate_l8 "
                "off_interception_rate_thrown_l3 off_interception_rate_thrown_l8 off_interception_rate_thrown_season "
                "off_ftn_qb_fault_sack_rate_l8 off_ftn_play_action_rate_l8 "
                "opponent_def_sack_rate_forced_l8 opponent_def_sacks_per_game_l8 opponent_def_interceptions_per_game_l8 "
                "opponent_def_pfr_pressure_rate_l8 opponent_def_ftn_blitz_rate_l8"
            )
        )
    )
    t_cols_dst_pa = tuple(
        dict.fromkeys(
            [
                *t_common,
                *t_qb_opp,
                *t_sos_all,
                *split_names(
                    "def_points_allowed_excluding_offense_per_game_l3 def_points_allowed_excluding_offense_per_game_l8 "
                    "def_points_allowed_excluding_offense_per_game_season "
                    "def_epa_per_play_allowed_l3 def_epa_per_play_allowed_l8 def_epa_per_play_allowed_season "
                    "def_pass_epa_allowed_per_dropback_l3 def_pass_epa_allowed_per_dropback_l8 "
                    "def_pass_epa_allowed_per_dropback_season def_rush_epa_allowed_per_carry_l3 "
                    "def_rush_epa_allowed_per_carry_l8 def_rush_epa_allowed_per_carry_season "
                    "def_redzone_td_rate_allowed_l3 def_redzone_td_rate_allowed_l8 def_redzone_td_rate_allowed_season "
                    "def_sacks_per_game_l8 def_takeaways_per_game_l8 def_pfr_pressure_rate_l8 "
                    "def_pfr_missed_tackle_rate_l8 opponent_off_points_per_game_l8 opponent_off_epa_per_play_l8 "
                    "opponent_off_pass_epa_per_dropback_l8 opponent_off_rush_epa_per_carry_l8 "
                    "opponent_off_plays_per_game_l8 opponent_off_turnovers_per_game_l8"
                ),
            ]
        )
    )
    t_cols_dst_sk_int = tuple(
        dict.fromkeys(
            split_names(
                "is_home is_dome wind windy cold precip opp_ol_out opp_qb_chg opp_qb_epa opp_qb_sos_epa "
                "opp_qb_sack opp_qb_int sos_def_sr opp_sos_off_sr sos_def_pepa opp_sos_off_pepa sos_game_diff "
                "def_sacks_per_game_l3 def_sacks_per_game_l8 def_sacks_per_game_season "
                "def_sack_rate_forced_l3 def_sack_rate_forced_l8 def_sack_rate_forced_season "
                "def_interceptions_per_game_l3 def_interceptions_per_game_l8 def_interceptions_per_game_season "
                "def_takeaways_per_game_l8 def_pfr_pressure_rate_l8 def_ftn_blitz_rate_l8 "
                "opponent_off_dropbacks_per_game_l8 opponent_off_sack_rate_suffered_l8 opponent_off_qb_hit_rate_l8 "
                "opponent_off_interception_rate_thrown_l8 opponent_off_turnovers_per_game_l8 "
                "opponent_off_ftn_qb_fault_sack_rate_l8 opponent_off_ftn_play_action_rate_l8"
            )
        )
    )
    t_cols_dst_ints = tuple(
        dict.fromkeys(
            split_names(
                "opp_qb_int opponent_off_interception_rate_thrown_l8 opponent_off_turnovers_per_game_l8 "
                "opponent_off_dropbacks_per_game_l8 opp_qb_chg opp_qb_epa opp_qb_sos_epa "
                "def_interceptions_per_game_l8 def_takeaways_per_game_l8 def_pfr_pressure_rate_l8 "
                "sos_def_pepa opp_sos_off_pepa is_home is_dome wind"
            )
        )
    )
    t_cols_dst_fums = tuple(
        dict.fromkeys(
            split_names(
                "def_pfr_pressure_rate_l8 opponent_off_qb_hit_rate_l8 def_sacks_per_game_l8 "
                "opp_qb_chg sos_def_sr opp_sos_off_sr opp_qb_sack opponent_off_sack_rate_suffered_l8"
            )
        )
    )
    t_cols_dst_rare = tuple(
        dict.fromkeys(
            split_names(
                "is_home is_dome wind precip opp_ol_out opp_qb_chg opp_qb_epa opp_qb_sack opp_qb_int "
                "sos_def_epa opp_sos_off_epa sos_game_diff def_fumble_recoveries_per_game_l8 "
                "def_fumble_recoveries_per_game_season def_takeaways_per_game_l8 def_takeaways_per_game_season "
                "def_td_and_safety_events_per_game_l16 def_sacks_per_game_l8 def_pfr_pressure_rate_l8 "
                "opponent_off_turnovers_per_game_l8 opponent_off_sack_rate_suffered_l8 off_turnovers_per_game_l8"
            )
        )
    )

    t_valid_play = t_played & (y_t_plays >= 20.0)
    t_fit_configs: list[
        tuple[str, np.ndarray, np.ndarray, float, tuple[float, float], dict | None, Sequence[str], dict[str, Any]]
    ] = [
        ("plays", y_t_plays, t_valid_play, 63.0, _QB_SENSITIVE_TEAM_BOUNDS["plays"], cf_team_all, t_cols_pace, {}),
        (
            "pass_rate",
            y_t_pass_rate,
            t_valid_play,
            0.58,
            _QB_SENSITIVE_TEAM_BOUNDS["pass_rate"],
            cf_team_all,
            t_cols_off,
            {},
        ),
        (
            "sack_rate",
            y_t_sack_rate,
            t_valid_play,
            0.066,
            _QB_SENSITIVE_TEAM_BOUNDS["sack_rate"],
            cf_team_all,
            t_cols_sack_int,
            {
                "max_depth": 3,
                "num_leaves": 7,
                "min_child_samples_floor": 40,
                "reg_lambda_tree": 5.0,
                "glm_l2_per_row": 2.0,
            },
        ),
        (
            "points",
            y_t_points_scored,
            t_played & has_opp,
            22.0,
            _QB_SENSITIVE_TEAM_BOUNDS["points"],
            cf_team_all,
            t_cols_off,
            {},
        ),
        (
            "pass_epa",
            np.where(np.isfinite(y_t_pass_epa), y_t_pass_epa, 0.0),
            t_valid_play & np.isfinite(y_t_pass_epa),
            0.0,
            _QB_SENSITIVE_TEAM_BOUNDS["pass_epa"],
            cf_team_all,
            t_cols_off,
            {},
        ),
        (
            "rush_epa",
            np.where(np.isfinite(y_t_rush_epa), y_t_rush_epa, 0.0),
            t_valid_play & np.isfinite(y_t_rush_epa),
            0.0,
            _QB_SENSITIVE_TEAM_BOUNDS["rush_epa"],
            cf_team_all,
            t_cols_off,
            {
                "max_depth": 3,
                "num_leaves": 7,
                "min_child_samples_floor": 45,
                "reg_lambda_tree": 8.0,
                "glm_l2_per_row": 3.0,
            },
        ),
        (
            "int_rate",
            y_t_int_rate,
            t_valid_play & (y_t_att >= 5.0),
            0.023,
            _QB_SENSITIVE_TEAM_BOUNDS["int_rate"],
            cf_team_all,
            t_cols_sack_int,
            {
                "max_depth": 3,
                "num_leaves": 7,
                "min_child_samples_floor": 60,
                "reg_lambda_tree": 15.0,
                "learning_rate": 0.04,
                "glm_l2_per_row": 10.0,
                "n_estimators": 35,
            },
        ),
        (
            "pass_ypa",
            y_t_pyds / np.maximum(y_t_att, 1.0),
            t_valid_play & (y_t_att >= 5.0),
            7.1,
            _QB_SENSITIVE_TEAM_BOUNDS["pass_ypa"],
            cf_team_all,
            t_cols_off,
            {
                "max_depth": 3,
                "num_leaves": 7,
                "min_child_samples_floor": 40,
                "reg_lambda_tree": 5.0,
                "glm_l2_per_row": 2.0,
            },
        ),
        (
            "pass_td_rate",
            np.maximum(y_t_ptd, 0.0) / np.maximum(y_t_att, 1.0),
            t_valid_play & (y_t_att >= 5.0),
            0.044,
            _QB_SENSITIVE_TEAM_BOUNDS["pass_td_rate"],
            cf_team_all,
            t_cols_off,
            {
                "max_depth": 3,
                "num_leaves": 7,
                "min_child_samples_floor": 50,
                "reg_lambda_tree": 8.0,
                "glm_l2_per_row": 4.0,
            },
        ),
        (
            "rush_ypc",
            y_t_ruyds / np.maximum(y_t_car, 1.0),
            t_valid_play & (y_t_car >= 5.0),
            4.2,
            _QB_SENSITIVE_TEAM_BOUNDS["rush_ypc"],
            cf_team_all,
            t_cols_off,
            {
                "max_depth": 3,
                "num_leaves": 7,
                "min_child_samples_floor": 50,
                "reg_lambda_tree": 8.0,
                "glm_l2_per_row": 4.0,
            },
        ),
        (
            "rush_td_rate",
            np.maximum(y_t_rutd, 0.0) / np.maximum(y_t_car, 1.0),
            t_valid_play & (y_t_car >= 5.0),
            0.032,
            _QB_SENSITIVE_TEAM_BOUNDS["rush_td_rate"],
            cf_team_all,
            t_cols_off,
            {
                "max_depth": 3,
                "num_leaves": 7,
                "min_child_samples_floor": 55,
                "reg_lambda_tree": 10.0,
                "glm_l2_per_row": 6.0,
            },
        ),
        (
            "proe",
            np.where(np.isfinite(y_t_proe), y_t_proe, 0.0),
            t_valid_play & np.isfinite(y_t_proe),
            0.0,
            _QB_SENSITIVE_TEAM_BOUNDS["proe"],
            cf_team_all,
            t_cols_off,
            {},
        ),
        (
            "fumble_lost_rate",
            np.maximum(y_t_fum, 0.0) / np.maximum(y_t_att + y_t_car + y_t_tgt, 1.0),
            t_valid_play & ((y_t_att + y_t_car + y_t_tgt) >= 10.0),
            0.006,
            (0.0, 0.08),
            cf_team_before,
            t_cols_dst_rare,
            {"ridge_only": True, "glm_l2_per_row": 20.0},
        ),
        (
            "seconds_per_play",
            np.where(np.isfinite(y_t_sec), y_t_sec, 28.0),
            t_valid_play & np.isfinite(y_t_sec) & (y_t_sec >= 15.0) & (y_t_sec <= 45.0),
            28.0,
            (20.0, 38.0),
            cf_team_before,
            t_cols_pace,
            {},
        ),
        (
            "targets_per_att",
            np.clip(y_t_tgt / np.maximum(y_t_att, 1.0), 0.70, 1.08),
            t_valid_play & (y_t_att >= 5.0),
            0.94,
            (0.80, 1.05),
            cf_team_before,
            t_cols_pace,
            {
                "max_depth": 3,
                "num_leaves": 7,
                "min_child_samples_floor": 45,
                "reg_lambda_tree": 6.0,
                "glm_l2_per_row": 3.0,
            },
        ),
        (
            "dst_sacks",
            y_dst_sacks,
            t_played,
            2.3,
            (0.0, 8.0),
            cf_team_before,
            t_cols_dst_sk_int,
            {
                "max_depth": 3,
                "num_leaves": 7,
                "min_child_samples_floor": 45,
                "reg_lambda_tree": 6.0,
                "glm_l2_per_row": 3.0,
            },
        ),
        (
            "dst_ints",
            y_dst_ints,
            t_played,
            0.85,
            (0.0, 3.5),
            cf_team_before,
            t_cols_dst_ints,
            {"ridge_only": True, "glm_l2_per_row": 1.2, "half_life_mult": 1.0},
        ),
        (
            "dst_fums",
            y_dst_fums,
            t_played,
            0.55,
            (0.0, 2.5),
            cf_team_before,
            t_cols_dst_fums,
            {"ridge_only": True, "glm_l2_per_row": 2.0, "half_life_mult": 2.0},
        ),
        (
            "dst_tds",
            y_dst_tds,
            t_played,
            0.16,
            (0.0, 1.2),
            cf_team_before,
            t_cols_dst_rare,
            {"ridge_only": True, "glm_l2_per_row": 35.0},
        ),
        (
            "dst_saf",
            y_dst_saf,
            t_played,
            0.01,
            (0.0, 0.4),
            cf_team_before,
            t_cols_dst_rare,
            {"ridge_only": True, "glm_l2_per_row": 40.0},
        ),
        (
            "dst_blocked_kicks",
            y_dst_blk,
            t_played,
            0.02,
            (0.0, 0.5),
            cf_team_before,
            t_cols_dst_rare,
            {"ridge_only": True, "glm_l2_per_row": 40.0},
        ),
        (
            "dst_two_point_returns",
            y_dst_ret2,
            t_played,
            0.002,
            (0.0, 0.2),
            cf_team_before,
            t_cols_dst_rare,
            {"ridge_only": True, "glm_l2_per_row": 40.0},
        ),
        (
            "dst_pa",
            y_dst_pa,
            t_played,
            22.0,
            (3.0, 48.0),
            cf_team_before,
            t_cols_dst_pa,
            {
                "max_depth": 3,
                "num_leaves": 7,
                "min_child_samples_floor": 40,
                "reg_lambda_tree": 5.0,
                "glm_l2_per_row": 2.0,
            },
        ),
    ]

    t_fit_specs = [
        _TargetFitSpec(
            key=k,
            X=_slice_cols(X_team, t_col_idx, cols),
            y=y_arr,
            ko_us=t_ko_us,
            blocks=t_blocks,
            eligible_train=mask,
            task="regression",
            row_seasons=t_season,
            half_life_seasons=float(extra.get("half_life_mult", 0.75 if k.startswith("dst_") else 1.0))
            * cfg.recency_half_life_seasons,
            glm_l2_per_row=float(extra.get("glm_l2_per_row", 2.50 if k.startswith("dst_") else 1.0)),
            glm_l2_scale=cfg.glm_l2_scale,
            n_estimators=max(
                10,
                round(int(extra.get("n_estimators", 45 if k.startswith("dst_") else 55)) * cfg.tree_complexity_scale),
            ),
            max_depth=int(extra.get("max_depth", 3 if k.startswith("dst_") else 4)),
            num_leaves=int(extra.get("num_leaves", 7 if k.startswith("dst_") else 15)),
            min_child_samples_floor=extra.get("min_child_samples_floor"),
            reg_lambda_tree=float(extra.get("reg_lambda_tree", 2.0)),
            learning_rate=float(extra.get("learning_rate", 0.06)),
            ridge_only=bool(extra.get("ridge_only", False)),
            fallback_value=fb,
            clip_bounds=bounds,
            counterfactuals=_slice_cf(cfs, t_col_idx, cols),
        )
        for k, y_arr, mask, fb, bounds, cfs, cols, extra in t_fit_configs
    ]
    team_results = _run_targets_two_phase(t_fit_specs, max_workers)

    def _base_team_blend(key: str) -> tuple[np.ndarray, np.ndarray]:
        proj = team_results[key].projected.copy()
        ambig = (t_qb_chg < 0.5) & (t_qb_p_act < 0.95)
        if np.any(ambig):
            w_in = np.clip(t_qb_p_act[ambig], 0.0, 1.0)
            proj[ambig] = (
                w_in * team_results[key].counterfactual_projected["qb1_in"][ambig]
                + (1.0 - w_in) * team_results[key].counterfactual_projected["qb1_out"][ambig]
            )
        bef = proj.copy()
        if len(flagged_t_idx) > 0:
            bef[flagged_t_idx] = team_results[key].counterfactual_projected["before"]
            ambig_b = (t_qb_chg[flagged_t_idx] < 0.5) & (t_qb_p_act_before[flagged_t_idx] < 0.95)
            if np.any(ambig_b):
                b_pos = np.flatnonzero(ambig_b)
                b_idx = flagged_t_idx[b_pos]
                w_in_b = np.clip(t_qb_p_act_before[b_idx], 0.0, 1.0)
                bef[b_idx] = (
                    w_in_b * team_results[key].counterfactual_projected["qb1_in_before"][b_pos]
                    + (1.0 - w_in_b) * team_results[key].counterfactual_projected["qb1_out_before"][b_pos]
                )
        return proj, bef

    t_plays_base, t_plays_base_b = _base_team_blend("plays")
    t_pr_base, t_pr_base_b = _base_team_blend("pass_rate")
    t_sr_base, t_sr_base_b = _base_team_blend("sack_rate")
    t_pts_base, t_pts_base_b = _base_team_blend("points")
    t_pepa_base, t_pepa_base_b = _base_team_blend("pass_epa")
    t_repa_base, t_repa_base_b = _base_team_blend("rush_epa")
    t_ir_base, t_ir_base_b = _base_team_blend("int_rate")

    prior_g8 = _col_float(pf_df, "prior_offense_games_l8", 0.0)
    prior_g3 = _col_float(pf_df, "prior_offense_games_l3", 0.0)
    prior_season_g = _col_float(pf_df, "prior_offense_games_season", 0.0)
    no_prior_p = (prior_g8 == 0.0).astype(np.float64)
    draft_rd_p = _col_float(pf_df, "draft_round", 8.0)

    t_idx_safe = np.maximum(p_to_t, 0)
    p_wind_t = t_wind[t_idx_safe]
    p_gust_t = t_gust[t_idx_safe]
    p_temp_t = t_temp[t_idx_safe]
    p_dome_t = t_is_dome[t_idx_safe]
    p_turf_t = t_is_turf[t_idx_safe]
    p_precip_t = t_precip[t_idx_safe]

    snap_l1_raw, snap_l8_raw = _col_float(pf_df, "offense_snap_share_l1"), _col_float(pf_df, "offense_snap_share_l8")
    ay_l3_raw, ay_l8_raw = _col_float(pf_df, "air_yards_share_l3"), _col_float(pf_df, "air_yards_share_l8")
    tgt_l3_raw, tgt_l8_raw = (
        _col_float(pf_df, "receiving_target_share_l3"),
        _col_float(pf_df, "receiving_target_share_l8"),
    )
    off_snaps_l8_arr = _col_float(pf_df, "offense_snaps_l8", 0.0)
    team_npr_l8 = np.clip(_col_float(pf_df, "team_off_neutral_pass_rate_l8", 0.56), 0.35, 0.75)
    est_routes_l8 = np.maximum(off_snaps_l8_arr * team_npr_l8, 1.0)
    tprr_proxy_l8 = np.where(off_snaps_l8_arr >= 5.0, _col_float(pf_df, "targets_l8", 0.0) / est_routes_l8, np.nan)
    yprr_proxy_l8 = np.where(
        off_snaps_l8_arr >= 5.0, _col_float(pf_df, "receiving_yards_l8", 0.0) / est_routes_l8, np.nan
    )
    carries_per_snap_l8 = np.where(
        off_snaps_l8_arr >= 5.0, _col_float(pf_df, "carries_l8", 0.0) / np.maximum(off_snaps_l8_arr, 1.0), np.nan
    )

    def _nz(col: str) -> np.ndarray:
        return np.where(no_prior_p > 0.5, 0.0, _col_float(pf_df, col, 0.0))

    def _raw_nan(col: str) -> np.ndarray:
        return np.where(no_prior_p > 0.5, np.nan, _col_float(pf_df, col))

    raw_tgt_seas = _col_float(pf_df, "receiving_target_share_season")
    raw_tgt_ewma = _col_float(pf_df, "receiving_target_share_ewma")
    raw_car_seas = _col_float(pf_df, "team_carry_share_season")
    raw_car_ewma = _col_float(pf_df, "team_carry_share_ewma")
    raw_snap_seas = _col_float(pf_df, "offense_snap_share_season")
    raw_snap_ewma = _col_float(pf_df, "offense_snap_share_ewma")
    raw_dk_seas = _col_float(pf_df, "draftkings_offense_points_season")
    raw_dk_ewma = _col_float(pf_df, "draftkings_offense_points_ewma")

    def _player_named_matrix(
        depth: dict[str, np.ndarray],
        elig: np.ndarray,
        p_act_est: np.ndarray,
        inj_drag: np.ndarray,
        t_plays_arr: np.ndarray,
        t_pr_arr: np.ndarray,
        t_sr_arr: np.ndarray,
        t_pts_arr: np.ndarray,
        t_pepa_arr: np.ndarray,
        t_repa_arr: np.ndarray,
        t_ir_arr: np.ndarray,
    ) -> tuple[np.ndarray, dict[str, int]]:
        priors = _depth_prior_arrays(p_pos, depth["eff_rank"], p_is_fb, draft_rd_p)
        blend_tgt = _blend_offseason_usage(
            raw_tgt_seas, raw_tgt_ewma, priors["tgt"], prior_season_g, prior_g8, offseason_tc, cfg.offseason_ewma_decay
        )
        blend_car = _blend_offseason_usage(
            raw_car_seas, raw_car_ewma, priors["car"], prior_season_g, prior_g8, offseason_tc, cfg.offseason_ewma_decay
        )
        blend_snap = _blend_offseason_usage(
            raw_snap_seas,
            raw_snap_ewma,
            priors["snap"],
            prior_season_g,
            prior_g8,
            offseason_tc,
            cfg.offseason_ewma_decay,
        )
        blend_dk = _blend_offseason_usage(
            raw_dk_seas, raw_dk_ewma, priors["dk"], prior_season_g, prior_g8, offseason_tc, cfg.offseason_ewma_decay
        )
        comp = _compute_competition_context(
            p_game, p_team, p_pos, p_gsis, elig, p_act_est, depth["eff_rank"], blend_tgt, blend_car
        )
        named: list[tuple[str, np.ndarray]] = [
            ("is_qb", is_qb_p),
            ("is_rb", is_rb_p),
            ("is_wr", is_wr_p),
            ("is_te", is_te_p),
            ("is_fb", p_is_fb),
            ("st_share_l8", st_share_l8),
            ("st_share_ewma", st_share_ewma),
            ("is_st_ace", is_st_ace),
            ("inv_rank", depth["inv_rank"]),
            ("eff_rank", depth["eff_rank"]),
            ("is_r1", depth["is_r1"]),
            ("is_r2", depth["is_r2"]),
            ("is_r3", depth["is_r3"]),
            ("is_starter", depth["is_starter"]),
            ("is_proj_qb", depth["is_proj_qb"]),
            ("higher_out", depth["higher_out"]),
            ("is_newly_promoted", _col_bool(pf_df, "is_newly_promoted_starter")),
            ("is_proj_qb_chg", _col_bool(pf_df, "is_projected_qb_change")),
            ("inj_drag", inj_drag),
            ("is_quest", is_quest),
            ("is_doubtful", is_doubtful),
            ("is_dnp", is_dnp),
            ("is_lp", is_lp),
            ("is_rest_vet", is_rest_vet),
            ("is_dnp_non_rest", is_dnp_non_rest),
            ("inj_severity", inj_severity),
            ("wed_code", wed_code),
            ("thu_code", thu_code),
            ("fri_code", fri_code),
            ("prac_traj", prac_traj),
            ("played_on_inj_prev", played_on_inj_prev),
            ("missed_prev_inj", missed_prev_inj),
            ("games_since_inj", _col_float(pf_df, "games_since_last_injury_absence", 10.0)),
            ("missed_games", missed_games),
            ("prior_g8_frac", prior_g8 / 8.0),
            ("prior_g3_frac", prior_g3 / 3.0),
            ("prior_seas_frac", prior_season_g / 17.0),
            ("no_prior", no_prior_p),
            ("play_rate_l8", play_rate_l8),
            ("inv_draft_rd", 1.0 / np.maximum(draft_rd_p, 1.0)),
            ("draft_pick", _col_float(pf_df, "draft_pick", 260.0)),
            ("is_rookie", (_col_float(pf_df, "seasons_since_rookie", 3.0) == 0.0).astype(np.float64)),
            ("same_team_prior_s", _col_bool(pf_df, "is_same_team_as_prior_season")),
            ("same_hc", _col_bool(pf_df, "is_same_head_coach_as_prior_season")),
            ("age", _col_float(pf_df, "age_years", 26.0)),
            ("weight", _col_float(pf_df, "player_weight_pounds", 210.0)),
            ("is_home", _col_bool(pf_df, "is_designated_home")),
            ("is_neutral", _col_bool(pf_df, "is_neutral_site")),
            ("is_div", _col_bool(pf_df, "is_division_game")),
            ("rest", _col_float(pf_df, "team_rest_days", 7.0)),
            ("rest_adv", _col_float(pf_df, "rest_days_advantage", 0.0)),
            ("is_dome", p_dome_t),
            ("is_turf", p_turf_t),
            ("temp", p_temp_t),
            ("wind", p_wind_t),
            ("gust", p_gust_t),
            ("precip", p_precip_t),
            ("is_wk1", ((p_week == 1) & (p_gtype == "REG")).astype(np.float64)),
            ("is_late_reg", ((p_week >= 17) & (p_gtype == "REG")).astype(np.float64)),
            ("is_postseason", (p_gtype != "REG").astype(np.float64)),
            ("in_season_tc", in_season_tc),
            ("offseason_tc", offseason_tc),
            ("blend_tgt", blend_tgt),
            ("blend_car", blend_car),
            ("blend_snap", blend_snap),
            ("blend_dk", blend_dk),
            ("prior_tgt_role", priors["tgt"]),
            ("prior_car_role", priors["car"]),
            ("team_tgt_sum", comp["team_tgt_sum"]),
            ("team_car_sum", comp["team_car_sum"]),
            ("pos_tgt_sum", comp["pos_tgt_sum"]),
            ("pos_car_sum", comp["pos_car_sum"]),
            ("rel_tgt_share", comp["rel_tgt_share"]),
            ("rel_car_share", comp["rel_car_share"]),
            ("pos_rel_tgt_share", comp["pos_rel_tgt_share"]),
            ("pos_rel_car_share", comp["pos_rel_car_share"]),
            ("team_tgt_rank", comp["team_tgt_rank"]),
            ("pos_tgt_rank", comp["pos_tgt_rank"]),
            ("team_car_rank", comp["team_car_rank"]),
            ("pos_car_rank", comp["pos_car_rank"]),
            ("tprr_proxy_l8", tprr_proxy_l8),
            ("yprr_proxy_l8", yprr_proxy_l8),
            ("carries_per_snap_l8", carries_per_snap_l8),
            (
                "snap_delta_l1_l8",
                np.where(np.isnan(snap_l1_raw) | np.isnan(snap_l8_raw), 0.0, snap_l1_raw - snap_l8_raw),
            ),
            ("ay_delta_l3_l8", np.where(np.isnan(ay_l3_raw) | np.isnan(ay_l8_raw), 0.0, ay_l3_raw - ay_l8_raw)),
            ("tgt_delta_l3_l8", np.where(np.isnan(tgt_l3_raw) | np.isnan(tgt_l8_raw), 0.0, tgt_l3_raw - tgt_l8_raw)),
            *(
                (c, _nz(c))
                for c in split_names(
                    "offense_snap_share_l1 offense_snap_share_l3 offense_snap_share_l8 offense_snap_share_season "
                    "offense_snap_share_ewma offense_snaps_l1 offense_snaps_l3 offense_snaps_l8 offense_snaps_season "
                    "offense_snaps_ewma draftkings_offense_points_l1 draftkings_offense_points_l3 "
                    "draftkings_offense_points_l8 draftkings_offense_points_season draftkings_offense_points_ewma "
                    "draftkings_offense_points_standard_deviation_l8 draftkings_offense_points_max_l8 "
                    "hit_300_passing_yards_rate_l16 hit_100_rushing_yards_rate_l16 hit_100_receiving_yards_rate_l16 "
                    "pbp_opportunity_points_l3 pbp_opportunity_points_l8 pbp_opportunity_points_ewma "
                    "pbp_expected_tds_l8 pbp_expected_receptions_l8 draftkings_points_over_pbp_opportunity_l8 "
                    "targets_l1 targets_l3 targets_l8 targets_season targets_ewma "
                    "receiving_target_share_l1 receiving_target_share_l3 receiving_target_share_l8 "
                    "receiving_target_share_season receiving_target_share_ewma "
                    "receptions_l1 receptions_l3 receptions_l8 receptions_season receptions_ewma "
                    "receiving_yards_l1 receiving_yards_l3 receiving_yards_l8 receiving_yards_season receiving_yards_ewma "
                    "receiving_tds_l1 receiving_tds_l3 receiving_tds_l8 receiving_tds_season receiving_tds_ewma "
                    "air_yards_share_l1 air_yards_share_l3 air_yards_share_l8 air_yards_share_season air_yards_share_ewma "
                    "weighted_opportunity_rating_l1 weighted_opportunity_rating_l3 weighted_opportunity_rating_l8 "
                    "weighted_opportunity_rating_season weighted_opportunity_rating_ewma "
                    "redzone_targets_l8 inside_10_targets_l8 endzone_target_share_l8 team_redzone_opportunity_share_l8 "
                    "carries_l1 carries_l3 carries_l8 carries_season carries_ewma "
                    "team_carry_share_l1 team_carry_share_l3 team_carry_share_l8 team_carry_share_season team_carry_share_ewma "
                    "rushing_yards_l1 rushing_yards_l3 rushing_yards_l8 rushing_yards_season rushing_yards_ewma "
                    "rushing_tds_l1 rushing_tds_l3 rushing_tds_l8 rushing_tds_season rushing_tds_ewma "
                    "redzone_carries_l8 goalline_carries_l8 "
                    "pass_attempts_l1 pass_attempts_l3 pass_attempts_l8 pass_attempts_season pass_attempts_ewma "
                    "completions_l1 completions_l3 completions_l8 completions_season completions_ewma "
                    "passing_yards_l1 passing_yards_l3 passing_yards_l8 passing_yards_season passing_yards_ewma "
                    "passing_tds_l1 passing_tds_l3 passing_tds_l8 passing_tds_season passing_tds_ewma "
                    "passing_interceptions_l1 passing_interceptions_l3 passing_interceptions_l8 "
                    "passing_interceptions_season passing_interceptions_ewma "
                    "passing_air_yards_l1 passing_air_yards_l3 passing_air_yards_l8 passing_air_yards_season "
                    "passing_air_yards_ewma redzone_pass_attempts_l8 inside_10_pass_attempts_l8"
                )
            ),
            *(
                (c, _raw_nan(c))
                for c in split_names(
                    "catch_rate_l8 yards_per_target_l8 receiving_epa_per_target_l8 average_depth_of_target_l8 "
                    "yards_per_carry_l8 rushing_epa_per_carry_l8 "
                    "completion_rate_l8 yards_per_attempt_l8 passing_epa_per_dropback_l8 completion_rate_over_expected_l8 "
                    "ftn_first_read_target_share_l8 ftn_checkdown_target_rate_l8 ftn_screen_target_rate_l8 "
                    "ftn_qb_interception_worthy_rate_l8 ftn_qb_sneaks_per_game_l8 ftn_catchable_target_rate_l8 "
                    "ftn_contested_target_rate_l8 ftn_play_action_pass_rate_l8 ftn_qb_fault_sack_rate_l8 "
                    "ngs_passing_aggressiveness_l8 ngs_passing_time_to_throw_seconds_l8 "
                    "ngs_rushing_yards_over_expected_per_carry_l8 ngs_rushing_expected_yards_l8 "
                    "ngs_rushing_eight_box_rate_l8 ngs_receiving_separation_yards_l8 ngs_receiving_cushion_yards_l8 "
                    "ngs_receiving_expected_yards_after_catch_l8 ngs_yards_after_catch_over_expected_l8 "
                    "pfr_passing_pressure_rate_l8 pfr_passing_bad_throw_rate_l8 "
                    "pfr_rushing_yards_after_contact_per_carry_l8 pfr_rushing_yards_before_contact_per_carry_l8 "
                    "pfr_receiving_drop_rate_l8"
                )
            ),
            *(
                (c, _col_float(pf_df, c, 0.0))
                for c in split_names(
                    "team_vacated_target_share_l4 team_vacated_air_yards_share_l4 team_vacated_carry_share_l4 "
                    "same_position_vacated_snap_share_l4 same_position_returning_target_share "
                    "same_position_returning_carry_share same_position_returning_snap_share "
                    "renormalized_vacated_carry_share_gain ol_starters_out_or_doubtful_count "
                    "opponent_edge_or_dl_starters_out_count opponent_cb_starters_out_count"
                )
            ),
            *(
                (c, _col_float(pf_df, c))
                for c in split_names(
                    "projected_qb_pass_epa_per_dropback_l8 projected_qb_schedule_adjusted_pass_epa_per_dropback_l8 "
                    "team_regular_qb_pass_epa_per_dropback_l16 team_projected_qb_epa_gap "
                    "combined_neutral_seconds_per_play_l8 team_off_plays_per_game_l8 team_off_neutral_pass_rate_l8 "
                    "team_off_pass_rate_over_expected_l8 team_off_pass_epa_per_dropback_l8 "
                    "team_off_goalline_plays_per_game_l8 team_off_neutral_seconds_per_play_l8 "
                    "team_off_ftn_play_action_rate_l8 team_off_ftn_motion_rate_l8 team_off_ftn_no_huddle_rate_l8 "
                    "team_schedule_adjusted_offense_epa_per_play_ewma "
                    "team_schedule_adjusted_offense_pass_epa_per_dropback_ewma "
                    "team_schedule_adjusted_offense_points_ewma team_schedule_adjusted_offense_pass_rate_ewma "
                    "team_schedule_adjusted_offense_sack_rate_ewma "
                    "opponent_def_epa_per_play_allowed_l8 opponent_def_pass_epa_allowed_per_dropback_l8 "
                    "opponent_def_rush_epa_allowed_per_carry_l8 opponent_def_sack_rate_forced_l8 "
                    "opponent_def_pass_rate_over_expected_faced_l8 opponent_def_pfr_pressure_rate_l8 "
                    "opponent_def_pfr_missed_tackle_rate_l8 opponent_def_ftn_blitz_rate_l8 "
                    "opponent_def_ftn_box_defenders_l8 "
                    "opponent_def_same_position_draftkings_points_allowed_per_game_l8 "
                    "opponent_def_same_position_targets_allowed_per_game_l8 "
                    "opponent_def_rb_rushing_yards_allowed_per_game_l8 "
                    "opponent_def_pfr_linebacker_safety_yards_allowed_l8 "
                    "opponent_schedule_adjusted_defense_epa_per_play_allowed_ewma "
                    "opponent_schedule_adjusted_defense_pass_epa_allowed_per_dropback_ewma "
                    "opponent_schedule_adjusted_defense_points_allowed_ewma "
                    "opponent_schedule_adjusted_defense_sack_rate_forced_ewma"
                )
            ),
            ("t_proj_plays", np.where(valid_p_t, t_plays_arr[t_idx_safe], 63.0)),
            ("t_proj_pass_rate", np.where(valid_p_t, t_pr_arr[t_idx_safe], 0.58)),
            ("t_proj_sack_rate", np.where(valid_p_t, t_sr_arr[t_idx_safe], 0.066)),
            ("t_proj_pts", np.where(valid_p_t, t_pts_arr[t_idx_safe], 22.0)),
            ("t_proj_pass_epa", np.where(valid_p_t, t_pepa_arr[t_idx_safe], 0.0)),
            ("t_proj_rush_epa", np.where(valid_p_t, t_repa_arr[t_idx_safe], 0.0)),
            ("t_proj_int_rate", np.where(valid_p_t, t_ir_arr[t_idx_safe], 0.023)),
        ]
        idx_map = {name: i for i, (name, _) in enumerate(named)}
        return np.column_stack([arr for _, arr in named]).astype(np.float64), idx_map

    X_player_with, p_col_idx = _player_named_matrix(
        depth_with,
        p_eligible_with,
        pred_p_active,
        pred_injury_drag,
        t_plays_base,
        t_pr_base,
        t_sr_base,
        t_pts_base,
        t_pepa_base,
        t_repa_base,
        t_ir_base,
    )
    X_player_before, _ = _player_named_matrix(
        depth_before,
        p_eligible_before,
        before_p_active,
        before_injury_drag,
        t_plays_base_b,
        t_pr_base_b,
        t_sr_base_b,
        t_pts_base_b,
        t_pepa_base_b,
        t_repa_base_b,
        t_ir_base_b,
    )
    cf_player = {"before": (flagged_p_idx, X_player_before[flagged_p_idx])} if len(flagged_p_idx) > 0 else None

    p_team_tgt_sum = np.where(valid_p_t, y_t_tgt[t_idx_safe], 0.0)
    p_team_car_sum = np.where(valid_p_t, y_t_car[t_idx_safe], 0.0)
    p_team_att_sum = np.where(valid_p_t, y_t_att[t_idx_safe], 0.0)
    active_snapped = p_played & p_eligible_with & (p_snapped > 0.5)

    y_tgt_share = np.clip(real_tgt / np.maximum(p_team_tgt_sum, 1.0), 0.0, 1.0)
    y_car_share = np.clip(real_car / np.maximum(p_team_car_sum, 1.0), 0.0, 1.0)
    y_pass_share = np.clip(real_p_att / np.maximum(p_team_att_sum, 1.0), 0.0, 1.0)
    y_catch_rate = np.clip(real_rec / np.maximum(real_tgt, 1.0), 0.0, 1.0)
    y_ypt = real_re_yds / np.maximum(real_tgt, 1.0)
    y_rec_td_rate = np.maximum(real_re_td, 0.0) / np.maximum(real_tgt, 1.0)
    y_ypc = real_ru_yds / np.maximum(real_car, 1.0)
    y_rush_td_rate = np.maximum(real_ru_td, 0.0) / np.maximum(real_car, 1.0)
    y_ypa = real_p_yds / np.maximum(real_p_att, 1.0)
    y_pass_td_rate = np.maximum(real_p_td, 0.0) / np.maximum(real_p_att, 1.0)
    y_int_rate = np.maximum(real_p_int, 0.0) / np.maximum(real_p_att, 1.0)
    touches_p = real_tgt + real_car + real_p_att
    y_fum_rate = np.maximum(real_fum, 0.0) / np.maximum(touches_p, 1.0)
    y_zero_touch = (touches_p < 0.5).astype(np.float64)

    p_cols_tgt_share = tuple(
        dict.fromkeys(
            split_names(
                "is_fb st_share_l8 st_share_ewma is_st_ace inv_rank eff_rank is_r1 is_r2 is_r3 is_starter "
                "higher_out is_newly_promoted is_proj_qb_chg inj_drag is_quest is_doubtful is_dnp is_lp "
                "inj_severity prac_traj played_on_inj_prev missed_prev_inj missed_games prior_g8_frac prior_g3_frac "
                "prior_seas_frac no_prior play_rate_l8 inv_draft_rd draft_pick is_rookie same_team_prior_s same_hc "
                "age weight is_wk1 in_season_tc offseason_tc blend_tgt blend_snap blend_dk prior_tgt_role "
                "team_tgt_sum pos_tgt_sum rel_tgt_share pos_rel_tgt_share team_tgt_rank pos_tgt_rank "
                "tprr_proxy_l8 yprr_proxy_l8 snap_delta_l1_l8 ay_delta_l3_l8 tgt_delta_l3_l8 "
                "offense_snap_share_l1 offense_snap_share_l3 offense_snap_share_l8 offense_snap_share_season "
                "offense_snap_share_ewma offense_snaps_l1 offense_snaps_l8 offense_snaps_ewma "
                "receiving_target_share_l1 receiving_target_share_l3 receiving_target_share_l8 "
                "receiving_target_share_season receiving_target_share_ewma "
                "targets_l1 targets_l3 targets_l8 targets_season targets_ewma "
                "air_yards_share_l1 air_yards_share_l3 air_yards_share_l8 air_yards_share_season air_yards_share_ewma "
                "weighted_opportunity_rating_l1 weighted_opportunity_rating_l3 weighted_opportunity_rating_l8 "
                "weighted_opportunity_rating_season weighted_opportunity_rating_ewma "
                "receptions_l8 receptions_ewma receiving_yards_l8 receiving_yards_ewma "
                "draftkings_offense_points_l8 draftkings_offense_points_ewma pbp_opportunity_points_ewma "
                "team_vacated_target_share_l4 team_vacated_air_yards_share_l4 same_position_vacated_snap_share_l4 "
                "same_position_returning_target_share same_position_returning_snap_share "
                "ftn_first_read_target_share_l8 ftn_checkdown_target_rate_l8 ftn_screen_target_rate_l8 "
                "ngs_receiving_separation_yards_l8 ngs_receiving_cushion_yards_l8 "
                "t_proj_plays t_proj_pass_rate t_proj_pts team_off_ftn_motion_rate_l8 "
                "opponent_def_same_position_targets_allowed_per_game_l8"
            )
        )
    )
    p_cols_car_share = tuple(
        dict.fromkeys(
            split_names(
                "is_qb is_rb is_wr is_te is_fb st_share_l8 st_share_ewma is_st_ace inv_rank eff_rank is_r1 is_r2 is_r3 "
                "is_starter is_proj_qb higher_out is_newly_promoted inj_drag is_quest is_doubtful is_dnp is_lp "
                "inj_severity prac_traj missed_prev_inj missed_games prior_g8_frac prior_g3_frac prior_seas_frac "
                "no_prior play_rate_l8 inv_draft_rd draft_pick is_rookie same_team_prior_s same_hc age weight "
                "is_wk1 in_season_tc offseason_tc blend_car blend_snap blend_dk prior_car_role "
                "team_car_sum pos_car_sum rel_car_share pos_rel_car_share team_car_rank pos_car_rank "
                "carries_per_snap_l8 snap_delta_l1_l8 "
                "offense_snap_share_l1 offense_snap_share_l3 offense_snap_share_l8 offense_snap_share_season "
                "offense_snap_share_ewma offense_snaps_l1 offense_snaps_l8 offense_snaps_ewma "
                "team_carry_share_l1 team_carry_share_l3 team_carry_share_l8 team_carry_share_season team_carry_share_ewma "
                "carries_l1 carries_l3 carries_l8 carries_season carries_ewma "
                "rushing_yards_l3 rushing_yards_l8 rushing_yards_season rushing_yards_ewma "
                "pass_attempts_l8 redzone_carries_l8 goalline_carries_l8 ftn_qb_sneaks_per_game_l8 "
                "team_vacated_carry_share_l4 same_position_vacated_snap_share_l4 same_position_returning_carry_share "
                "same_position_returning_snap_share renormalized_vacated_carry_share_gain "
                "ngs_rushing_expected_yards_l8 ngs_rushing_eight_box_rate_l8 "
                "draftkings_offense_points_l8 pbp_opportunity_points_ewma "
                "t_proj_plays t_proj_pass_rate t_proj_pts t_proj_rush_epa"
            )
        )
    )
    p_cols_pass_share = tuple(
        dict.fromkeys(
            split_names(
                "inv_rank eff_rank is_r1 is_r2 is_starter is_proj_qb higher_out is_newly_promoted is_proj_qb_chg "
                "inj_drag is_quest is_doubtful is_dnp is_lp inj_severity prac_traj missed_games play_rate_l8 "
                "prior_g8_frac prior_seas_frac no_prior offense_snap_share_l1 offense_snap_share_l3 "
                "offense_snap_share_l8 offense_snap_share_ewma pass_attempts_l1 pass_attempts_l3 "
                "pass_attempts_l8 pass_attempts_season pass_attempts_ewma t_proj_plays t_proj_pass_rate"
            )
        )
    )
    p_cols_rec_rate = tuple(
        dict.fromkeys(
            split_names(
                "is_fb eff_rank inv_rank age weight inv_draft_rd is_dome is_turf wind temp precip is_home "
                "catch_rate_l8 yards_per_target_l8 receiving_epa_per_target_l8 average_depth_of_target_l8 "
                "air_yards_share_l8 receiving_target_share_ewma redzone_targets_l8 inside_10_targets_l8 "
                "endzone_target_share_l8 team_redzone_opportunity_share_l8 yprr_proxy_l8 "
                "receiving_tds_l8 receiving_tds_ewma pbp_expected_tds_l8 "
                "ngs_receiving_separation_yards_l8 ngs_receiving_cushion_yards_l8 "
                "ngs_receiving_expected_yards_after_catch_l8 ngs_yards_after_catch_over_expected_l8 "
                "pfr_receiving_drop_rate_l8 ftn_catchable_target_rate_l8 ftn_contested_target_rate_l8 "
                "ftn_screen_target_rate_l8 ftn_first_read_target_share_l8 "
                "projected_qb_pass_epa_per_dropback_l8 projected_qb_schedule_adjusted_pass_epa_per_dropback_l8 "
                "t_proj_pass_epa t_proj_pts opponent_schedule_adjusted_defense_pass_epa_allowed_per_dropback_ewma "
                "opponent_def_pfr_missed_tackle_rate_l8 opponent_cb_starters_out_count"
            )
        )
    )
    p_cols_rb_catch = tuple(
        dict.fromkeys(
            split_names(
                "catch_rate_l8 average_depth_of_target_l8 receiving_target_share_ewma "
                "ftn_screen_target_rate_l8 pfr_receiving_drop_rate_l8 "
                "projected_qb_pass_epa_per_dropback_l8 is_dome"
            )
        )
    )
    p_cols_rec_rate_compact = tuple(
        dict.fromkeys(
            split_names(
                "is_fb eff_rank age is_dome wind catch_rate_l8 yards_per_target_l8 receiving_epa_per_target_l8 "
                "average_depth_of_target_l8 redzone_targets_l8 inside_10_targets_l8 endzone_target_share_l8 "
                "receiving_target_share_ewma ngs_receiving_separation_yards_l8 "
                "ngs_receiving_expected_yards_after_catch_l8 ngs_yards_after_catch_over_expected_l8 "
                "pfr_receiving_drop_rate_l8 ftn_catchable_target_rate_l8 ftn_screen_target_rate_l8 "
                "t_proj_pass_epa t_proj_pts opponent_schedule_adjusted_defense_pass_epa_allowed_per_dropback_ewma "
                "opponent_def_pfr_missed_tackle_rate_l8"
            )
        )
    )
    p_cols_rush_rate = tuple(
        dict.fromkeys(
            split_names(
                "is_fb eff_rank inv_rank age weight inv_draft_rd is_dome is_turf wind is_home "
                "yards_per_carry_l8 rushing_epa_per_carry_l8 team_carry_share_ewma carries_l8 "
                "redzone_carries_l8 goalline_carries_l8 ftn_qb_sneaks_per_game_l8 carries_per_snap_l8 "
                "ngs_rushing_yards_over_expected_per_carry_l8 ngs_rushing_expected_yards_l8 ngs_rushing_eight_box_rate_l8 "
                "pfr_rushing_yards_after_contact_per_carry_l8 pfr_rushing_yards_before_contact_per_carry_l8 "
                "ol_starters_out_or_doubtful_count opponent_edge_or_dl_starters_out_count "
                "team_off_goalline_plays_per_game_l8 t_proj_rush_epa t_proj_pts "
                "opponent_def_rush_epa_allowed_per_carry_l8 opponent_def_ftn_box_defenders_l8 "
                "opponent_def_pfr_missed_tackle_rate_l8 opponent_schedule_adjusted_defense_epa_per_play_allowed_ewma"
            )
        )
    )
    p_cols_pass_rate = tuple(
        dict.fromkeys(
            split_names(
                "eff_rank is_proj_qb age is_home is_dome is_turf temp wind windy precip same_hc "
                "yards_per_attempt_l8 completion_rate_l8 completion_rate_over_expected_l8 "
                "passing_epa_per_dropback_l8 projected_qb_schedule_adjusted_pass_epa_per_dropback_l8 "
                "passing_tds_l8 passing_interceptions_l8 pass_attempts_l8 redzone_pass_attempts_l8 "
                "inside_10_pass_attempts_l8 passing_air_yards_ewma "
                "ngs_passing_aggressiveness_l8 ngs_passing_time_to_throw_seconds_l8 "
                "pfr_passing_pressure_rate_l8 pfr_passing_bad_throw_rate_l8 "
                "ftn_qb_interception_worthy_rate_l8 ftn_play_action_pass_rate_l8 ftn_qb_fault_sack_rate_l8 "
                "ol_starters_out_or_doubtful_count opponent_cb_starters_out_count "
                "t_proj_pass_epa t_proj_pts t_proj_int_rate "
                "opponent_schedule_adjusted_defense_pass_epa_allowed_per_dropback_ewma "
                "opponent_def_sack_rate_forced_l8 opponent_def_ftn_blitz_rate_l8"
            )
        )
    )
    p_cols_fum = tuple(
        dict.fromkeys(
            split_names(
                "is_qb is_rb is_wr is_te is_dome wind precip ol_starters_out_or_doubtful_count "
                "carries_ewma targets_ewma pass_attempts_ewma t_proj_sack_rate "
                "opponent_def_sack_rate_forced_l8 opponent_def_pfr_pressure_rate_l8"
            )
        )
    )
    p_cols_zero_hurdle = tuple(
        dict.fromkeys(
            split_names(
                "is_rb is_wr is_te is_fb st_share_l8 is_st_ace inv_rank eff_rank is_r1 is_r2 is_r3 is_starter "
                "higher_out inj_drag is_quest missed_games play_rate_l8 prior_g8_frac no_prior "
                "blend_tgt blend_car blend_snap rel_tgt_share rel_car_share team_tgt_rank team_car_rank "
                "offense_snap_share_l1 offense_snap_share_l8 offense_snap_share_ewma "
                "receiving_target_share_ewma team_carry_share_ewma targets_l8 carries_l8"
            )
        )
    )

    share_bounds = (1e-5, 0.99)
    p_fit_configs: list[
        tuple[
            str,
            str,
            np.ndarray,
            np.ndarray,
            np.ndarray | None,
            int,
            float,
            tuple[float, float],
            dict | None,
            Sequence[str],
            dict[str, Any],
        ]
    ] = [
        (
            "target_share__WR",
            "regression",
            y_tgt_share,
            active_snapped & (p_pos == "WR") & (p_team_tgt_sum > 0.5),
            None,
            75,
            0.10,
            share_bounds,
            cf_player,
            p_cols_tgt_share,
            {"objective": "tweedie", "tweedie_variance_power": 1.35, "max_depth": 5, "num_leaves": 23},
        ),
        (
            "target_share__TE",
            "regression",
            y_tgt_share,
            active_snapped & (p_pos == "TE") & (p_team_tgt_sum > 0.5),
            None,
            65,
            0.07,
            share_bounds,
            cf_player,
            p_cols_tgt_share,
            {"objective": "tweedie", "tweedie_variance_power": 1.35, "max_depth": 4, "num_leaves": 15},
        ),
        (
            "target_share__RB",
            "regression",
            y_tgt_share,
            active_snapped & (p_pos == "RB") & (p_team_tgt_sum > 0.5),
            None,
            65,
            0.05,
            share_bounds,
            cf_player,
            p_cols_tgt_share,
            {"objective": "tweedie", "tweedie_variance_power": 1.35, "max_depth": 4, "num_leaves": 15},
        ),
        (
            "carry_share__RB",
            "regression",
            y_car_share,
            active_snapped & (p_pos == "RB") & (p_team_car_sum > 0.5),
            None,
            75,
            0.16,
            share_bounds,
            cf_player,
            p_cols_car_share,
            {"objective": "tweedie", "tweedie_variance_power": 1.35, "max_depth": 5, "num_leaves": 23},
        ),
        (
            "carry_share__QB",
            "regression",
            y_car_share,
            active_snapped & (p_pos == "QB") & (p_team_car_sum > 0.5),
            None,
            60,
            0.10,
            share_bounds,
            cf_player,
            p_cols_car_share,
            {"max_depth": 4, "num_leaves": 15},
        ),
        (
            "carry_share__WR_TE",
            "regression",
            y_car_share,
            active_snapped & np.isin(p_pos, ["WR", "TE"]) & (p_team_car_sum > 0.5),
            None,
            45,
            0.006,
            share_bounds,
            cf_player,
            p_cols_car_share,
            {"max_depth": 3, "num_leaves": 7, "min_child_samples_floor": 45, "reg_lambda_tree": 6.0},
        ),
        (
            "pass_share",
            "regression",
            y_pass_share,
            active_snapped & (p_pos == "QB") & (p_team_att_sum > 0.5),
            None,
            50,
            0.05,
            (0.0, 1.0),
            cf_player,
            p_cols_pass_share,
            {"max_depth": 4, "num_leaves": 15},
        ),
        (
            "catch_rate__RB",
            "regression",
            y_catch_rate,
            active_snapped & (p_pos == "RB") & (real_tgt >= 1.0),
            real_tgt,
            35,
            0.76,
            (0.20, 0.95),
            cf_player,
            p_cols_rb_catch,
            {"ridge_only": True, "glm_l2_per_row": 0.6},
        ),
        (
            "catch_rate__WR",
            "regression",
            y_catch_rate,
            active_snapped & (p_pos == "WR") & (real_tgt >= 1.0),
            real_tgt,
            55,
            0.63,
            (0.20, 0.92),
            cf_player,
            p_cols_rec_rate,
            {
                "max_depth": 4,
                "num_leaves": 15,
                "min_child_samples_floor": 25,
                "reg_lambda_tree": 2.5,
                "glm_l2_per_row": 1.5,
            },
        ),
        (
            "catch_rate__TE",
            "regression",
            y_catch_rate,
            active_snapped & (p_pos == "TE") & (real_tgt >= 1.0),
            real_tgt,
            40,
            0.69,
            (0.20, 0.94),
            cf_player,
            p_cols_rec_rate_compact,
            {
                "max_depth": 3,
                "num_leaves": 7,
                "min_child_samples_floor": 50,
                "reg_lambda_tree": 10.0,
                "learning_rate": 0.04,
                "glm_l2_per_row": 6.0,
            },
        ),
        (
            "ypt__RB",
            "regression",
            y_ypt,
            active_snapped & (p_pos == "RB") & (real_tgt >= 1.0),
            real_tgt,
            35,
            5.8,
            (1.5, 22.0),
            cf_player,
            p_cols_rec_rate_compact,
            {"ridge_only": True, "glm_l2_per_row": 15.0},
        ),
        (
            "ypt__WR",
            "regression",
            y_ypt,
            active_snapped & (p_pos == "WR") & (real_tgt >= 1.0),
            real_tgt,
            55,
            8.1,
            (1.5, 22.0),
            cf_player,
            p_cols_rec_rate,
            {
                "max_depth": 4,
                "num_leaves": 15,
                "min_child_samples_floor": 25,
                "reg_lambda_tree": 2.5,
                "glm_l2_per_row": 1.5,
            },
        ),
        (
            "ypt__TE",
            "regression",
            y_ypt,
            active_snapped & (p_pos == "TE") & (real_tgt >= 1.0),
            real_tgt,
            40,
            7.3,
            (1.5, 22.0),
            cf_player,
            p_cols_rec_rate_compact,
            {
                "max_depth": 3,
                "num_leaves": 7,
                "min_child_samples_floor": 50,
                "reg_lambda_tree": 10.0,
                "learning_rate": 0.04,
                "glm_l2_per_row": 6.0,
            },
        ),
        (
            "rec_td_rate__RB",
            "regression",
            y_rec_td_rate,
            active_snapped & (p_pos == "RB") & (real_tgt >= 1.0),
            real_tgt,
            30,
            0.025,
            (0.0, 0.35),
            cf_player,
            p_cols_rec_rate_compact,
            {"ridge_only": True, "glm_l2_per_row": 25.0},
        ),
        (
            "rec_td_rate__WR",
            "regression",
            y_rec_td_rate,
            active_snapped & (p_pos == "WR") & (real_tgt >= 1.0),
            real_tgt,
            45,
            0.048,
            (0.0, 0.35),
            cf_player,
            p_cols_rec_rate,
            {
                "max_depth": 3,
                "num_leaves": 7,
                "min_child_samples_floor": 35,
                "reg_lambda_tree": 6.0,
                "learning_rate": 0.05,
                "glm_l2_per_row": 4.0,
            },
        ),
        (
            "rec_td_rate__TE",
            "regression",
            y_rec_td_rate,
            active_snapped & (p_pos == "TE") & (real_tgt >= 1.0),
            real_tgt,
            30,
            0.055,
            (0.0, 0.35),
            cf_player,
            p_cols_rec_rate_compact,
            {"ridge_only": True, "glm_l2_per_row": 20.0},
        ),
        (
            "ypc__RB",
            "regression",
            y_ypc,
            active_snapped & (p_pos == "RB") & (real_car >= 1.0),
            real_car,
            45,
            4.2,
            (1.2, 12.0),
            cf_player,
            p_cols_rush_rate,
            {
                "max_depth": 3,
                "num_leaves": 7,
                "min_child_samples_floor": 50,
                "reg_lambda_tree": 8.0,
                "glm_l2_per_row": 5.0,
            },
        ),
        (
            "ypc__QB",
            "regression",
            y_ypc,
            active_snapped & (p_pos == "QB") & (real_car >= 1.0),
            real_car,
            50,
            5.2,
            (1.2, 12.0),
            cf_player,
            p_cols_rush_rate,
            {
                "max_depth": 4,
                "num_leaves": 15,
                "min_child_samples_floor": 25,
                "reg_lambda_tree": 2.5,
                "glm_l2_per_row": 1.5,
            },
        ),
        (
            "ypc__WR_TE",
            "regression",
            y_ypc,
            active_snapped & np.isin(p_pos, ["WR", "TE"]) & (real_car >= 1.0),
            real_car,
            30,
            4.8,
            (1.2, 12.0),
            cf_player,
            p_cols_rush_rate,
            {"ridge_only": True, "glm_l2_per_row": 20.0},
        ),
        (
            "rush_td_rate__RB",
            "regression",
            y_rush_td_rate,
            active_snapped & (p_pos == "RB") & (real_car >= 1.0),
            real_car,
            40,
            0.032,
            (0.0, 0.30),
            cf_player,
            p_cols_rush_rate,
            {
                "max_depth": 3,
                "num_leaves": 7,
                "min_child_samples_floor": 55,
                "reg_lambda_tree": 10.0,
                "learning_rate": 0.04,
                "glm_l2_per_row": 8.0,
            },
        ),
        (
            "rush_td_rate__QB",
            "regression",
            y_rush_td_rate,
            active_snapped & (p_pos == "QB") & (real_car >= 1.0),
            real_car,
            35,
            0.040,
            (0.0, 0.30),
            cf_player,
            p_cols_rush_rate,
            {
                "max_depth": 3,
                "num_leaves": 7,
                "min_child_samples_floor": 55,
                "reg_lambda_tree": 12.0,
                "learning_rate": 0.04,
                "glm_l2_per_row": 10.0,
            },
        ),
        (
            "rush_td_rate__WR_TE",
            "regression",
            y_rush_td_rate,
            active_snapped & np.isin(p_pos, ["WR", "TE"]) & (real_car >= 1.0),
            real_car,
            30,
            0.025,
            (0.0, 0.30),
            cf_player,
            p_cols_rush_rate,
            {"ridge_only": True, "glm_l2_per_row": 25.0},
        ),
        (
            "ypa",
            "regression",
            y_ypa,
            active_snapped & (p_pos == "QB") & (real_p_att >= 1.0),
            real_p_att,
            50,
            7.1,
            (3.0, 14.0),
            cf_player,
            p_cols_pass_rate,
            {
                "max_depth": 4,
                "num_leaves": 15,
                "min_child_samples_floor": 35,
                "reg_lambda_tree": 5.0,
                "glm_l2_per_row": 2.5,
            },
        ),
        (
            "pass_td_rate",
            "regression",
            y_pass_td_rate,
            active_snapped & (p_pos == "QB") & (real_p_att >= 1.0),
            real_p_att,
            45,
            0.044,
            (0.002, 0.18),
            cf_player,
            p_cols_pass_rate,
            {
                "max_depth": 3,
                "num_leaves": 7,
                "min_child_samples_floor": 45,
                "reg_lambda_tree": 8.0,
                "learning_rate": 0.04,
                "glm_l2_per_row": 5.0,
            },
        ),
        (
            "int_rate",
            "regression",
            y_int_rate,
            active_snapped & (p_pos == "QB") & (real_p_att >= 1.0),
            real_p_att,
            35,
            0.024,
            (0.002, 0.12),
            cf_player,
            p_cols_pass_rate,
            {
                "max_depth": 3,
                "num_leaves": 7,
                "min_child_samples_floor": 60,
                "reg_lambda_tree": 15.0,
                "learning_rate": 0.04,
                "glm_l2_per_row": 12.0,
            },
        ),
        (
            "fum_rate",
            "regression",
            y_fum_rate,
            active_snapped & (touches_p >= 1.0),
            touches_p,
            30,
            0.008,
            (0.0, 0.10),
            None,
            p_cols_fum,
            {"ridge_only": True, "glm_l2_per_row": 25.0},
        ),
        (
            "zero_touch_hurdle",
            "binary",
            y_zero_touch,
            active_snapped & (p_pos != "QB"),
            None,
            50,
            0.25,
            (0.01, 0.85),
            None,
            p_cols_zero_hurdle,
            {"max_depth": 4, "num_leaves": 15, "glm_l2_per_row": 4.0},
        ),
    ]

    p_fit_specs = [
        _TargetFitSpec(
            key=k,
            X=_slice_cols(X_player_with, p_col_idx, cols),
            y=y_arr,
            ko_us=p_ko_us,
            blocks=p_blocks,
            eligible_train=mask,
            task=task_kind,
            objective=str(extra.get("objective", "regression")),
            tweedie_variance_power=float(extra.get("tweedie_variance_power", 1.35)),
            sample_weight=wt,
            row_seasons=p_season,
            half_life_seasons=1.25 * cfg.recency_half_life_seasons,
            glm_l2_per_row=float(extra.get("glm_l2_per_row", 0.50)),
            glm_l2_scale=cfg.glm_l2_scale,
            n_estimators=max(10, round(n_est * cfg.tree_complexity_scale)),
            max_depth=int(extra.get("max_depth", 5)),
            num_leaves=int(extra.get("num_leaves", 23)),
            min_child_samples_floor=extra.get("min_child_samples_floor"),
            reg_lambda_tree=float(extra.get("reg_lambda_tree", 1.5)),
            learning_rate=float(extra.get("learning_rate", 0.06)),
            ridge_only=bool(extra.get("ridge_only", False)),
            fallback_value=fb,
            clip_bounds=bounds,
            counterfactuals=_slice_cf(cfs, p_col_idx, cols),
        )
        for k, task_kind, y_arr, mask, wt, n_est, fb, bounds, cfs, cols, extra in p_fit_configs
    ]
    player_results = _run_targets_two_phase(p_fit_specs, max_workers)

    def _p_with_and_before(key: str) -> tuple[np.ndarray, np.ndarray]:
        w_arr = player_results[key].projected.copy()
        b_arr = w_arr.copy()
        if len(flagged_p_idx) > 0:
            b_arr[flagged_p_idx] = player_results[key].counterfactual_projected["before"]
        return w_arr, b_arr

    def _p_by_pos(prefix: str, groups: Sequence[tuple[str, np.ndarray]]) -> tuple[np.ndarray, np.ndarray]:
        w_arr = np.zeros(n_p, dtype=np.float64)
        b_arr = np.zeros(n_p, dtype=np.float64)
        for sfx, mask in groups:
            w_sub, b_sub = _p_with_and_before(f"{prefix}__{sfx}")
            w_arr = np.where(mask, w_sub, w_arr)
            b_arr = np.where(mask, b_sub, b_arr)
        return w_arr, b_arr

    rec_groups = (("RB", p_pos == "RB"), ("WR", p_pos == "WR"), ("TE", p_pos == "TE"))
    rush_groups = (("RB", p_pos == "RB"), ("QB", p_pos == "QB"), ("WR_TE", np.isin(p_pos, ["WR", "TE"])))

    raw_tgt_sh_w, raw_tgt_sh_b = _p_by_pos("target_share", rec_groups)
    raw_car_sh_w, raw_car_sh_b = _p_by_pos("carry_share", rush_groups)
    raw_pass_sh_w, raw_pass_sh_b = _p_with_and_before("pass_share")
    catch_w, catch_b = _p_by_pos("catch_rate", rec_groups)
    ypt_w, ypt_b = _p_by_pos("ypt", rec_groups)
    rec_td_w, rec_td_b = _p_by_pos("rec_td_rate", rec_groups)
    ypc_w, ypc_b = _p_by_pos("ypc", rush_groups)
    rush_td_w, rush_td_b = _p_by_pos("rush_td_rate", rush_groups)
    ypa_w, ypa_b = _p_with_and_before("ypa")
    pass_td_w, pass_td_b = _p_with_and_before("pass_td_rate")
    int_w, int_b = _p_with_and_before("int_rate")
    fum_w = player_results["fum_rate"].projected
    pred_zero_touch = player_results["zero_touch_hurdle"].projected
    p_oof_ok = (
        player_results["target_share__WR"].oof_valid
        | player_results["target_share__TE"].oof_valid
        | player_results["target_share__RB"].oof_valid
        | player_results["pass_share"].oof_valid
    )

    p_team_grp_s1 = np.where(valid_p_t, t_idx_safe, -1)
    is_qb_bool_s1 = p_pos == "QB"
    pred_p_active_res, pass_share_w_res = _resolve_joint_qb_availability_and_pass_share(
        p_team_grp_s1,
        is_qb_bool_s1,
        p_eligible_with,
        raw_pass_sh_w,
        pred_p_active,
        depth_with["is_proj_qb"],
        eff_rank=depth_with["eff_rank"],
    )
    before_p_active_res, pass_share_b_res = _resolve_joint_qb_availability_and_pass_share(
        p_team_grp_s1,
        is_qb_bool_s1,
        p_eligible_before,
        raw_pass_sh_b,
        before_p_active,
        depth_before["is_proj_qb"],
        eff_rank=depth_before["eff_rank"],
    )

    arrays: dict[str, np.ndarray] = {
        "p_eligible_before": p_eligible_before,
        "p_eligible_with": p_eligible_with,
        "p_used_roster_flags": p_used_roster_flags,
        "t_used_roster_flags": t_used_roster_flags,
        "depth_with_eff_rank": depth_with["eff_rank"],
        "depth_before_eff_rank": depth_before["eff_rank"],
        "depth_with_is_starter": depth_with["is_starter"],
        "depth_with_is_proj_qb": depth_with["is_proj_qb"],
        "depth_before_is_proj_qb": depth_before["is_proj_qb"],
        "pred_p_active": pred_p_active_res,
        "before_p_active": before_p_active_res,
        "pass_share_w": pass_share_w_res,
        "pass_share_b": pass_share_b_res,
        "pred_injury_drag": pred_injury_drag,
        "before_injury_drag": before_injury_drag,
        "t_qb_p_act": t_qb_p_act,
        "t_qb_p_act_before": t_qb_p_act_before,
        "raw_tgt_sh_w": raw_tgt_sh_w,
        "raw_tgt_sh_b": raw_tgt_sh_b,
        "raw_car_sh_w": raw_car_sh_w,
        "raw_car_sh_b": raw_car_sh_b,
        "catch_w": catch_w,
        "catch_b": catch_b,
        "ypt_w": ypt_w,
        "ypt_b": ypt_b,
        "rec_td_w": rec_td_w,
        "rec_td_b": rec_td_b,
        "ypc_w": ypc_w,
        "ypc_b": ypc_b,
        "rush_td_w": rush_td_w,
        "rush_td_b": rush_td_b,
        "ypa_w": ypa_w,
        "ypa_b": ypa_b,
        "pass_td_w": pass_td_w,
        "pass_td_b": pass_td_b,
        "int_w": int_w,
        "int_b": int_b,
        "fum_w": fum_w,
        "pred_zero_touch": pred_zero_touch,
        "p_oof_ok": p_oof_ok,
        "dst_pa_oof": team_results["dst_pa"].oof_projected,
        "dst_pa_oof_ok": team_results["dst_pa"].oof_valid,
    }
    for k in _QB_SENSITIVE_TEAM_BOUNDS:
        res = team_results[k]
        arrays[f"t__{k}__proj"] = res.projected
        arrays[f"t__{k}__qb1_in"] = res.counterfactual_projected["qb1_in"]
        arrays[f"t__{k}__qb1_out"] = res.counterfactual_projected["qb1_out"]
        if len(flagged_t_idx) > 0:
            arrays[f"t__{k}__before"] = res.counterfactual_projected["before"]
            arrays[f"t__{k}__qb1_in_before"] = res.counterfactual_projected["qb1_in_before"]
            arrays[f"t__{k}__qb1_out_before"] = res.counterfactual_projected["qb1_out_before"]
    for k in _NON_QB_TEAM_KEYS:
        res = team_results[k]
        arrays[f"t__{k}__proj"] = res.projected
        if len(flagged_t_idx) > 0:
            arrays[f"t__{k}__before"] = res.counterfactual_projected["before"]
    return arrays


def _run_stage2_assemble(
    pf_df: pl.DataFrame,
    tf_df: pl.DataFrame,
    stage1: Mapping[str, np.ndarray],
    *,
    cfg: ProjectionResearchConfig,
    staged_projections_dir: Path,
    projection_run_id: str,
    model_id: str,
    build_as_of_dt: datetime,
    slate_path: Path | None,
) -> dict[str, int]:
    staged_projections_dir.mkdir(parents=True, exist_ok=True)
    dk_rules = load_draftkings_rules(DEFAULT_DRAFTKINGS_PATH)
    off_rules = dk_rules.offense
    dst_rules = dk_rules.dst
    build_as_of_us = int((build_as_of_dt - _EPOCH_UTC) // timedelta_us(1))

    n_p, n_t = len(pf_df), len(tf_df)
    t_game = tf_df["game_id"].to_numpy()
    t_team = tf_df["team"].to_numpy()
    t_opp = tf_df["opponent"].to_numpy()
    t_season = tf_df["season"].to_numpy()
    t_week = tf_df["week"].to_numpy()
    t_gtype = tf_df["game_type"].fill_null("REG").to_numpy()
    t_ko_us = tf_df["kickoff_utc"].dt.epoch("us").to_numpy()
    t_played = tf_df["is_played"].fill_null(False).to_numpy()
    t_qb_chg = _col_bool(tf_df, "is_projected_qb_change")

    p_game = pf_df["game_id"].to_numpy()
    p_team = pf_df["team"].to_numpy()
    p_season = pf_df["season"].to_numpy()
    p_week = pf_df["week"].to_numpy()
    p_gtype = pf_df["game_type"].fill_null("REG").to_numpy()
    p_ko_us = pf_df["kickoff_utc"].dt.epoch("us").to_numpy()
    p_played = pf_df["is_played"].fill_null(False).to_numpy()
    p_pos = pf_df["classic_position"].to_numpy()
    p_has_final_inj = pf_df["injury_report_has_game_statuses"].fill_null(False).to_numpy()
    p_snapped = pf_df["realized_played_offense_snap"].fill_null(False).to_numpy().astype(np.float64)
    p_is_fb = _col_bool(pf_df, "is_listed_fullback") > 0.5
    prior_g8 = _col_float(pf_df, "prior_offense_games_l8", 0.0)

    p_eligible_before = stage1["p_eligible_before"].astype(bool, copy=False)
    p_eligible_with = stage1["p_eligible_with"].astype(bool, copy=False)
    p_used_roster_flags = stage1["p_used_roster_flags"].astype(bool, copy=False)
    t_used_roster_flags = stage1["t_used_roster_flags"].astype(bool, copy=False)
    depth_with_eff_rank = stage1["depth_with_eff_rank"]
    depth_before_eff_rank = stage1["depth_before_eff_rank"]
    depth_with_is_starter = stage1["depth_with_is_starter"]
    depth_with_is_proj_qb = stage1["depth_with_is_proj_qb"]
    depth_before_is_proj_qb = stage1["depth_before_is_proj_qb"]
    pred_p_active = stage1["pred_p_active"].copy()
    before_p_active = stage1["before_p_active"].copy()
    pass_share_w = stage1["pass_share_w"].copy()
    pass_share_b = stage1["pass_share_b"].copy()
    pred_injury_drag = stage1["pred_injury_drag"].copy()
    before_injury_drag = stage1["before_injury_drag"].copy()
    t_qb_p_act = stage1["t_qb_p_act"]
    t_qb_p_act_before = stage1["t_qb_p_act_before"]

    team_key_df = pl.DataFrame({"game_id": t_game, "team": t_team, "_t_idx": np.arange(n_t, dtype=np.int64)})
    p_to_t = (
        pl.DataFrame({"game_id": p_game, "team": p_team})
        .join(team_key_df, on=["game_id", "team"], how="left")["_t_idx"]
        .fill_null(-1)
        .to_numpy()
    )
    valid_p_t = p_to_t >= 0
    t_idx_safe = np.maximum(p_to_t, 0)
    opp_to_t = (
        pl.DataFrame({"game_id": t_game, "team": t_opp})
        .join(team_key_df, on=["game_id", "team"], how="left")["_t_idx"]
        .fill_null(-1)
        .to_numpy()
    )
    opp_idx_safe = np.maximum(opp_to_t, 0)
    has_opp = opp_to_t >= 0

    p_target_mask = (p_season >= PROJECTION_MIN_SEASON) | (~p_played)
    t_target_mask = (t_season >= PROJECTION_MIN_SEASON) | (~t_played)
    p_blocks = _build_walk_forward_blocks(p_target_mask, p_season, p_week, p_gtype, p_played, p_ko_us)
    t_blocks = _build_walk_forward_blocks(t_target_mask, t_season, t_week, t_gtype, t_played, t_ko_us)
    flagged_t_idx = np.flatnonzero(t_used_roster_flags)
    flagged_p_idx = np.flatnonzero(p_used_roster_flags)

    ambig_qb = ((t_qb_p_act > 0.05) & (t_qb_p_act < 0.95)) | (t_qb_chg > 0.5)
    ambig_qb_before = ((t_qb_p_act_before > 0.05) & (t_qb_p_act_before < 0.95)) | (t_qb_chg > 0.5)

    def _blend_qb_team(key: str) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
        bounds = _QB_SENSITIVE_TEAM_BOUNDS[key]
        proj = stage1[f"t__{key}__proj"].copy()
        cf_in = stage1[f"t__{key}__qb1_in"]
        cf_out_unit = stage1[f"t__{key}__qb1_out"]
        cf_out = _clip_with_bounds(cf_in + cfg.qb_out_epa_scale * (cf_out_unit - cf_in), bounds)
        ambig = (t_qb_chg < 0.5) & (t_qb_p_act < 0.95)
        if np.any(ambig):
            w_in = np.clip(t_qb_p_act[ambig], 0.0, 1.0)
            proj[ambig] = w_in * cf_in[ambig] + (1.0 - w_in) * cf_out[ambig]
        delta_w = np.where(ambig_qb, cf_out - cf_in, 0.0)

        bef = proj.copy()
        delta_b = np.where(ambig_qb_before, cf_out - cf_in, 0.0)
        if len(flagged_t_idx) > 0:
            bef[flagged_t_idx] = stage1[f"t__{key}__before"]
            cf_in_b = stage1[f"t__{key}__qb1_in_before"]
            cf_out_b_unit = stage1[f"t__{key}__qb1_out_before"]
            cf_out_b = _clip_with_bounds(cf_in_b + cfg.qb_out_epa_scale * (cf_out_b_unit - cf_in_b), bounds)
            ambig_b = (t_qb_chg[flagged_t_idx] < 0.5) & (t_qb_p_act_before[flagged_t_idx] < 0.95)
            if np.any(ambig_b):
                b_pos = np.flatnonzero(ambig_b)
                b_idx = flagged_t_idx[b_pos]
                w_in_b = np.clip(t_qb_p_act_before[b_idx], 0.0, 1.0)
                bef[b_idx] = w_in_b * cf_in_b[b_pos] + (1.0 - w_in_b) * cf_out_b[b_pos]
            delta_b[flagged_t_idx] = np.where(ambig_qb_before[flagged_t_idx], cf_out_b - cf_in_b, 0.0)
        return proj, bef, delta_w, delta_b

    def _before_team_only(key: str) -> tuple[np.ndarray, np.ndarray]:
        proj = stage1[f"t__{key}__proj"].copy()
        bef = proj.copy()
        if len(flagged_t_idx) > 0:
            bef[flagged_t_idx] = stage1[f"t__{key}__before"]
        return proj, bef

    t_plays, t_plays_before, qb_delta_plays, qb_delta_plays_before = _blend_qb_team("plays")
    t_pass_rate, t_pass_rate_before, qb_delta_pass_rate, qb_delta_pass_rate_before = _blend_qb_team("pass_rate")
    t_sack_rate, t_sack_rate_before, qb_delta_sack_rate, qb_delta_sack_rate_before = _blend_qb_team("sack_rate")
    t_pts, t_pts_before, qb_delta_pts, qb_delta_pts_before = _blend_qb_team("points")
    t_pass_epa, t_pass_epa_before, qb_delta_pass_epa, qb_delta_pass_epa_before = _blend_qb_team("pass_epa")
    t_rush_epa, t_rush_epa_before, _, _ = _blend_qb_team("rush_epa")
    t_int_rate, t_int_rate_before, qb_delta_int_rate, qb_delta_int_rate_before = _blend_qb_team("int_rate")
    t_pass_ypa, t_pass_ypa_before, _, _ = _blend_qb_team("pass_ypa")
    t_pass_td_rate, t_pass_td_rate_before, _, _ = _blend_qb_team("pass_td_rate")
    t_rush_ypc, t_rush_ypc_before, _, _ = _blend_qb_team("rush_ypc")
    t_rush_td_rate, t_rush_td_rate_before, _, _ = _blend_qb_team("rush_td_rate")
    t_proe, t_proe_before, _, _ = _blend_qb_team("proe")
    t_fum_rate, t_fum_rate_before = _before_team_only("fumble_lost_rate")
    t_sec_per_play, t_sec_per_play_before = _before_team_only("seconds_per_play")
    t_tgt_per_att, t_tgt_per_att_before = _before_team_only("targets_per_att")
    dst_sacks, dst_sacks_before = _before_team_only("dst_sacks")
    dst_ints, dst_ints_before = _before_team_only("dst_ints")
    dst_fums, dst_fums_before = _before_team_only("dst_fums")
    dst_tds, dst_tds_before = _before_team_only("dst_tds")
    dst_saf, dst_saf_before = _before_team_only("dst_saf")
    dst_blk, dst_blk_before = _before_team_only("dst_blocked_kicks")
    dst_ret2, dst_ret2_before = _before_team_only("dst_two_point_returns")
    dst_pa_raw, dst_pa_raw_before = _before_team_only("dst_pa")
    t_opp_pts = np.where(has_opp, t_pts[opp_idx_safe], dst_pa_raw)
    t_opp_pts_before = np.where(has_opp, t_pts_before[opp_idx_safe], dst_pa_raw_before)

    t_dropbacks = t_plays * t_pass_rate
    t_pass_att = t_dropbacks * (1.0 - t_sack_rate)
    t_carries = t_plays * (1.0 - t_pass_rate)
    t_pass_att_before = t_plays_before * t_pass_rate_before * (1.0 - t_sack_rate_before)
    t_carries_before = t_plays_before * (1.0 - t_pass_rate_before)

    y_dst_pa = _col_float(tf_df, "realized_points_allowed_excluding_offense", 21.0)
    y_dst_dk = _col_float(tf_df, "realized_draftkings_dst_points", 6.5)
    dst_pa_pred = 0.5 * dst_pa_raw + 0.5 * t_opp_pts
    dst_pa_pred_before = 0.5 * dst_pa_raw_before + 0.5 * t_opp_pts_before
    dst_pa_oof = stage1["dst_pa_oof"]
    dst_pa_oof_ok = stage1["dst_pa_oof_ok"].astype(bool, copy=False)
    def_pa_l8_col = _col_float(tf_df, "def_points_allowed_excluding_offense_per_game_l8", 22.0)
    dst_pa_sd = np.full(n_t, 9.0, dtype=np.float64)
    dst_pa_sd_before = np.full(n_t, 9.0, dtype=np.float64)
    for blk in t_blocks:
        end = int(np.searchsorted(t_ko_us, blk.min_ko_us, side="left"))
        mask = dst_pa_oof_ok[:end] & t_played[:end]
        if int(np.sum(mask)) >= 30:
            c0, c1 = _solve_2x2_ols(
                np.maximum(dst_pa_oof[:end][mask], 0.0),
                np.abs(y_dst_pa[:end][mask] - dst_pa_oof[:end][mask]),
                1.5,
                10.0,
            ) or (6.0, 0.0)
            dst_pa_sd[blk.eval_idx] = np.clip(
                c0 * _SQRT_HALF_PI + c1 * _SQRT_HALF_PI * np.maximum(dst_pa_pred[blk.eval_idx], 0.0), 1.5, 16.0
            )
            dst_pa_sd_before[blk.eval_idx] = np.clip(
                c0 * _SQRT_HALF_PI + c1 * _SQRT_HALF_PI * np.maximum(dst_pa_pred_before[blk.eval_idx], 0.0), 1.5, 16.0
            )
        elif int(np.sum(t_played[:end])) >= 20:
            fb_pa_sd = (
                float(np.mean(np.abs(y_dst_pa[:end][t_played[:end]] - def_pa_l8_col[:end][t_played[:end]])))
                * _SQRT_HALF_PI
            )
            dst_pa_sd[blk.eval_idx] = float(np.clip(fb_pa_sd, 1.5, 14.0))
            dst_pa_sd_before[blk.eval_idx] = dst_pa_sd[blk.eval_idx]
        else:
            dst_pa_sd[blk.eval_idx] = 8.5
            dst_pa_sd_before[blk.eval_idx] = 8.5

    def_dst_l8_col = _col_float(tf_df, "def_draftkings_dst_points_per_game_l8", 6.5)

    def _dst_summary(
        sacks: np.ndarray,
        ints: np.ndarray,
        fums: np.ndarray,
        tds: np.ndarray,
        saf: np.ndarray,
        blk_kicks: np.ndarray,
        ret2: np.ndarray,
        pa_pred: np.ndarray,
        pa_sd: np.ndarray,
    ) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
        exp_pa_pts, var_pa_pts = _expected_dk_dst_pa_moments(pa_pred, pa_sd)
        pts_d = (
            float(dst_rules.sacks) * sacks
            + float(dst_rules.interceptions) * ints
            + float(dst_rules.fumble_recoveries) * fums
            + float(dst_rules.defensive_tds) * tds
            + float(dst_rules.safeties) * saf
            + float(dst_rules.blocked_kicks) * blk_kicks
            + float(dst_rules.two_point_returns) * ret2
            + exp_pa_pts
        )
        analytic_var = (
            (float(dst_rules.sacks) ** 2) * (1.15 * sacks)
            + (float(dst_rules.interceptions) ** 2) * (1.20 * ints)
            + (float(dst_rules.fumble_recoveries) ** 2) * (1.20 * fums)
            + (float(dst_rules.defensive_tds) ** 2) * (1.30 * tds)
            + (float(dst_rules.safeties) ** 2) * (1.05 * saf)
            + (float(dst_rules.blocked_kicks) ** 2) * (1.05 * blk_kicks)
            + (float(dst_rules.two_point_returns) ** 2) * (1.05 * ret2)
            + var_pa_pts
        )
        sd_d = np.sqrt(np.maximum(analytic_var, 1.5))
        for blk in t_blocks:
            end = int(np.searchsorted(t_ko_us, blk.min_ko_us, side="left"))
            oof_m = dst_pa_oof_ok[:end] & t_played[:end]
            if int(np.sum(oof_m)) >= 250:
                emp_dst_sd = float(np.mean(np.abs(y_dst_dk[:end][oof_m] - pts_d[:end][oof_m]))) * _SQRT_HALF_PI
                sd_d[blk.eval_idx] = float(np.clip(emp_dst_sd, 1.0, 12.0))
            elif int(np.sum(t_played[:end])) >= 20:
                emp_dst_sd = (
                    float(np.mean(np.abs(y_dst_dk[:end][t_played[:end]] - def_dst_l8_col[:end][t_played[:end]])))
                    * _SQRT_HALF_PI
                )
                sd_d[blk.eval_idx] = float(np.clip(emp_dst_sd, 1.0, 12.0))
        q_d = _dst_quantiles_from_moments(
            pts_d,
            sd_d,
            blocks=t_blocks,
            ko_us=t_ko_us,
            y_real=y_dst_dk,
            played_oof=t_played & dst_pa_oof_ok,
            played_all=t_played,
            fb_l8=def_dst_l8_col,
        )
        return pts_d, sd_d, q_d

    pred_dst_pts, pred_dst_sd, pred_dst_q = _dst_summary(
        dst_sacks, dst_ints, dst_fums, dst_tds, dst_saf, dst_blk, dst_ret2, dst_pa_pred, dst_pa_sd
    )
    pred_dst_pts_before, pred_dst_sd_before, pred_dst_q_before = _dst_summary(
        dst_sacks_before,
        dst_ints_before,
        dst_fums_before,
        dst_tds_before,
        dst_saf_before,
        dst_blk_before,
        dst_ret2_before,
        dst_pa_pred_before,
        dst_pa_sd_before,
    )

    p_team_grp = np.where(valid_p_t, t_idx_safe, -1)
    p_t_pass_att = np.where(valid_p_t, t_pass_att[t_idx_safe], 32.0)
    p_t_carries = np.where(valid_p_t, t_carries[t_idx_safe], 25.0)
    p_t_tgt_per_att = np.where(valid_p_t, t_tgt_per_att[t_idx_safe], 0.94)
    p_t_pass_att_before = np.where(valid_p_t, t_pass_att_before[t_idx_safe], 32.0)
    p_t_carries_before = np.where(valid_p_t, t_carries_before[t_idx_safe], 25.0)
    p_t_tgt_per_att_before = np.where(valid_p_t, t_tgt_per_att_before[t_idx_safe], 0.94)

    is_qb_bool = p_pos == "QB"
    is_rb_bool = p_pos == "RB"
    is_rec_elig = np.isin(p_pos, ["RB", "WR", "TE"])

    p_qb1_out_risk_w = np.clip(1.0 - np.where(valid_p_t, t_qb_p_act[t_idx_safe], 0.98), 0.0, 1.0)
    p_qb1_out_risk_b = np.clip(1.0 - np.where(valid_p_t, t_qb_p_act_before[t_idx_safe], 0.98), 0.0, 1.0)
    backup_qb_w = is_qb_bool & (depth_with_is_proj_qb < 0.5)
    backup_qb_b = is_qb_bool & (depth_before_is_proj_qb < 0.5)

    raw_tgt_sh_w = stage1["raw_tgt_sh_w"]
    raw_tgt_sh_b = stage1["raw_tgt_sh_b"]
    raw_car_sh_w = np.where(
        backup_qb_w, stage1["raw_car_sh_w"] * np.clip(p_qb1_out_risk_w + 0.18, 0.18, 1.0), stage1["raw_car_sh_w"]
    )
    raw_car_sh_b = np.where(
        backup_qb_b, stage1["raw_car_sh_b"] * np.clip(p_qb1_out_risk_b + 0.18, 0.18, 1.0), stage1["raw_car_sh_b"]
    )

    tgt_floor_w = np.where(is_rec_elig & (~p_is_fb) & (depth_with_eff_rank <= 4.0), cfg.bench_tail_share_floor, 1e-5)
    tgt_floor_b = np.where(is_rec_elig & (~p_is_fb) & (depth_before_eff_rank <= 4.0), cfg.bench_tail_share_floor, 1e-5)
    car_floor_w = np.where(is_rb_bool & (~p_is_fb) & (depth_with_eff_rank <= 3.0), cfg.bench_tail_share_floor, 1e-5)
    car_floor_b = np.where(is_rb_bool & (~p_is_fb) & (depth_before_eff_rank <= 3.0), cfg.bench_tail_share_floor, 1e-5)
    raw_tgt_logit_w = np.log(np.clip(np.maximum(raw_tgt_sh_w, tgt_floor_w), 1e-5, 0.99))
    raw_tgt_logit_b = np.log(np.clip(np.maximum(raw_tgt_sh_b, tgt_floor_b), 1e-5, 0.99))
    raw_car_logit_w = np.log(np.clip(np.maximum(raw_car_sh_w, car_floor_w), 1e-5, 0.99))
    raw_car_logit_b = np.log(np.clip(np.maximum(raw_car_sh_b, car_floor_b), 1e-5, 0.99))

    catch_w, catch_b = stage1["catch_w"], stage1["catch_b"]
    ypt_w, ypt_b = stage1["ypt_w"], stage1["ypt_b"]
    rec_td_w, rec_td_b = stage1["rec_td_w"], stage1["rec_td_b"]
    ypc_w, ypc_b = stage1["ypc_w"], stage1["ypc_b"]
    rush_td_w, rush_td_b = stage1["rush_td_w"], stage1["rush_td_b"]
    ypa_w, ypa_b = stage1["ypa_w"], stage1["ypa_b"]
    pass_td_w, pass_td_b = stage1["pass_td_w"], stage1["pass_td_b"]
    int_w, int_b = stage1["int_w"], stage1["int_b"]
    fum_w = stage1["fum_w"]
    pred_zero_touch = stage1["pred_zero_touch"]
    p_oof_ok = stage1["p_oof_ok"].astype(bool, copy=False)

    two_pt_prior = np.where(is_qb_bool, 0.04, np.where(p_pos == "TE", 0.03, 0.025))
    st_td_prior = np.where(is_qb_bool, 0.0005, np.where(p_pos == "WR", 0.0035, 0.0020))
    adot_raw = _col_float(pf_df, "average_depth_of_target_l8")
    adot_est = np.where(
        is_qb_bool,
        0.0,
        np.clip(
            np.where(np.isfinite(adot_raw), adot_raw, np.where(p_pos == "WR", 10.5, np.where(p_pos == "TE", 7.2, 1.8))),
            -2.0,
            24.0,
        ),
    )
    yac_per_rec = np.where(is_qb_bool, 0.0, np.maximum(0.5, ypt_w / np.maximum(catch_w, 0.25) - 0.80 * adot_est))

    adj_tgt_pre = np.where(
        is_rec_elig & (pred_p_active > 0.0),
        raw_tgt_logit_w + np.log(np.maximum(pred_injury_drag, 0.35)),
        _STRUCTURAL_ZERO_LOGIT,
    )
    adj_car_pre = np.where(
        pred_p_active > 0.0, raw_car_logit_w + np.log(np.maximum(pred_injury_drag, 0.35)), _STRUCTURAL_ZERO_LOGIT
    )
    p_target_idx = np.flatnonzero(p_target_mask)
    pre_target_idx = np.flatnonzero(~p_target_mask)
    s_tgt_w = np.zeros(n_p, dtype=np.float64)
    s_car_w = np.zeros(n_p, dtype=np.float64)
    if len(pre_target_idx) > 0:
        s_tgt_w[pre_target_idx] = _compute_availability_weighted_softmax(
            p_team_grp[pre_target_idx],
            adj_tgt_pre[pre_target_idx],
            pred_p_active[pre_target_idx],
            is_rec_elig[pre_target_idx],
            temp=cfg.share_softmax_temp,
        )
        s_car_w[pre_target_idx] = _compute_availability_weighted_softmax(
            p_team_grp[pre_target_idx],
            adj_car_pre[pre_target_idx],
            pred_p_active[pre_target_idx],
            np.ones(len(pre_target_idx), dtype=bool),
            temp=cfg.share_softmax_temp,
        )
    if len(p_target_idx) > 0:
        s_tgt_w[p_target_idx] = _compute_bernoulli_conditional_shares(
            p_team_grp[p_target_idx],
            adj_tgt_pre[p_target_idx],
            pred_p_active[p_target_idx],
            is_rec_elig[p_target_idx],
            temp=cfg.share_softmax_temp,
        )
        s_car_w[p_target_idx] = _compute_bernoulli_conditional_shares(
            p_team_grp[p_target_idx],
            adj_car_pre[p_target_idx],
            pred_p_active[p_target_idx],
            np.ones(len(p_target_idx), dtype=bool),
            temp=cfg.share_softmax_temp,
        )
    s_tgt_b = s_tgt_w.copy()
    s_car_b = s_car_w.copy()
    flagged_p_target_idx = flagged_p_idx[p_target_mask[flagged_p_idx]] if len(flagged_p_idx) > 0 else flagged_p_idx
    if len(flagged_p_target_idx) > 0:
        adj_tgt_b_f = np.where(
            is_rec_elig[flagged_p_target_idx] & (before_p_active[flagged_p_target_idx] > 0.0),
            raw_tgt_logit_b[flagged_p_target_idx] + np.log(np.maximum(before_injury_drag[flagged_p_target_idx], 0.35)),
            _STRUCTURAL_ZERO_LOGIT,
        )
        adj_car_b_f = np.where(
            before_p_active[flagged_p_target_idx] > 0.0,
            raw_car_logit_b[flagged_p_target_idx] + np.log(np.maximum(before_injury_drag[flagged_p_target_idx], 0.35)),
            _STRUCTURAL_ZERO_LOGIT,
        )
        s_tgt_b[flagged_p_target_idx] = _compute_bernoulli_conditional_shares(
            p_team_grp[flagged_p_target_idx],
            adj_tgt_b_f,
            before_p_active[flagged_p_target_idx],
            is_rec_elig[flagged_p_target_idx],
            temp=cfg.share_softmax_temp,
        )
        s_car_b[flagged_p_target_idx] = _compute_bernoulli_conditional_shares(
            p_team_grp[flagged_p_target_idx],
            adj_car_b_f,
            before_p_active[flagged_p_target_idx],
            np.ones(len(flagged_p_target_idx), dtype=bool),
            temp=cfg.share_softmax_temp,
        )

    pre_cond_tgt = np.minimum(22.0, np.maximum(p_t_pass_att * p_t_tgt_per_att, 0.0) * s_tgt_w)
    pre_cond_car = np.minimum(38.0, np.maximum(p_t_carries, 0.0) * s_car_w)
    pre_cond_att = np.where(
        (is_qb_bool | (pass_share_w > 1e-6)) & (pred_p_active > 0.0),
        np.minimum(65.0, np.maximum(p_t_pass_att, 0.0) * pass_share_w),
        0.0,
    )
    pre_pass_yds = pre_cond_att * ypa_w
    pre_rush_yds = pre_cond_car * ypc_w
    pre_rec_yds = pre_cond_tgt * ypt_w
    base_v_pass = np.where(pre_pass_yds > 1e-4, 0.14 * (pre_pass_yds**2) + 12.0 * pre_pass_yds, 0.0)
    base_v_rush = np.where(pre_rush_yds > 1e-4, 0.36 * (pre_rush_yds**2) + 8.0 * pre_rush_yds, 0.0)
    base_v_rec = np.where(pre_rec_yds > 1e-4, 0.42 * (pre_rec_yds**2) + 9.0 * pre_rec_yds, 0.0)

    real_p_att = _col_float(pf_df, "realized_pass_attempts", 0.0)
    real_p_yds = _col_float(pf_df, "realized_passing_yards", 0.0)
    real_car = _col_float(pf_df, "realized_carries", 0.0)
    real_ru_yds = _col_float(pf_df, "realized_rushing_yards", 0.0)
    real_tgt = _col_float(pf_df, "realized_targets", 0.0)
    real_re_yds = _col_float(pf_df, "realized_receiving_yards", 0.0)
    real_p_dk = _col_float(pf_df, "realized_draftkings_offense_points", 0.0)

    def _causal_yds_var_scale(
        real_y: np.ndarray, pred_y: np.ndarray, base_v: np.ndarray, mask: np.ndarray
    ) -> np.ndarray:
        scales = np.ones(n_p, dtype=np.float64)
        for blk in p_blocks:
            end = int(np.searchsorted(p_ko_us, blk.min_ko_us, side="left"))
            tr_m = mask[:end] & (base_v[:end] > 1.0)
            if int(np.sum(tr_m)) >= 40:
                emp_sd = float(np.mean(np.abs(real_y[:end][tr_m] - pred_y[:end][tr_m]))) * _SQRT_HALF_PI
                base_sd = float(np.mean(np.sqrt(base_v[:end][tr_m])))
                ratio = float(np.clip(emp_sd / max(base_sd, 1.0), 0.50, 1.80))
                scales[blk.eval_idx] = ratio * ratio
        return scales

    var_scale_pass = _causal_yds_var_scale(
        real_p_yds, pre_pass_yds, base_v_pass, p_oof_ok & p_played & (p_snapped > 0.5) & (real_p_att >= 5.0)
    )
    var_scale_rush = _causal_yds_var_scale(
        real_ru_yds, pre_rush_yds, base_v_rush, p_oof_ok & p_played & (p_snapped > 0.5) & (real_car >= 3.0)
    )
    var_scale_rec = _causal_yds_var_scale(
        real_re_yds, pre_rec_yds, base_v_rec, p_oof_ok & p_played & (p_snapped > 0.5) & (real_tgt >= 2.0)
    )

    asm_w = _assemble_skill_dk_moments(
        p_active=pred_p_active,
        is_qb=is_qb_bool,
        is_rec_elig=is_rec_elig,
        team_grp=p_team_grp,
        team_pass_att=p_t_pass_att,
        team_targets_per_att=p_t_tgt_per_att,
        team_carries=p_t_carries,
        target_logit=raw_tgt_logit_w,
        carry_logit=raw_car_logit_w,
        pass_share=pass_share_w,
        catch_rate=catch_w,
        ypt=ypt_w,
        rec_td_rate=rec_td_w,
        ypc=ypc_w,
        rush_td_rate=rush_td_w,
        ypa=ypa_w,
        pass_td_rate=pass_td_w,
        int_rate=int_w,
        fumble_rate=fum_w,
        two_pt_rate=two_pt_prior,
        st_td_rate=st_td_prior,
        injury_drag=pred_injury_drag,
        off_rules=off_rules,
        share_softmax_temp=cfg.share_softmax_temp,
        var_scale_pass=var_scale_pass,
        var_scale_rush=var_scale_rush,
        var_scale_rec=var_scale_rec,
        precomputed_s_tgt_cond=s_tgt_w,
        precomputed_s_car_cond=s_car_w,
    )
    asm_b = _assemble_skill_dk_moments(
        p_active=before_p_active,
        is_qb=is_qb_bool,
        is_rec_elig=is_rec_elig,
        team_grp=p_team_grp,
        team_pass_att=p_t_pass_att_before,
        team_targets_per_att=p_t_tgt_per_att_before,
        team_carries=p_t_carries_before,
        target_logit=raw_tgt_logit_b,
        carry_logit=raw_car_logit_b,
        pass_share=pass_share_b,
        catch_rate=catch_b,
        ypt=ypt_b,
        rec_td_rate=rec_td_b,
        ypc=ypc_b,
        rush_td_rate=rush_td_b,
        ypa=ypa_b,
        pass_td_rate=pass_td_b,
        int_rate=int_b,
        fumble_rate=fum_w,
        two_pt_rate=two_pt_prior,
        st_td_rate=st_td_prior,
        injury_drag=before_injury_drag,
        off_rules=off_rules,
        share_softmax_temp=cfg.share_softmax_temp,
        var_scale_pass=var_scale_pass,
        var_scale_rush=var_scale_rush,
        var_scale_rec=var_scale_rec,
        precomputed_s_tgt_cond=s_tgt_b,
        precomputed_s_car_cond=s_car_b,
    )

    raw_ay_logit = np.where(
        is_rec_elig & (pred_p_active > 0.0),
        asm_w["adj_tgt_logit"] + np.log(np.maximum(adot_est, 1.5)),
        _STRUCTURAL_ZERO_LOGIT,
    )
    ay_share_cond = _compute_availability_weighted_softmax(
        p_team_grp, raw_ay_logit, pred_p_active, is_rec_elig, temp=cfg.share_softmax_temp
    )
    ay_share = np.clip(pred_p_active * ay_share_cond, 0.0, 1.0)

    rz_tgt_prior = np.log(np.maximum(_col_float(pf_df, "redzone_targets_l8", 0.3), 0.15))
    raw_rz_logit = np.where(
        is_rec_elig & (pred_p_active > 0.0), 0.6 * asm_w["adj_tgt_logit"] + 0.4 * rz_tgt_prior, _STRUCTURAL_ZERO_LOGIT
    )
    rz_share = np.clip(
        pred_p_active
        * _compute_availability_weighted_softmax(
            p_team_grp, raw_rz_logit, pred_p_active, is_rec_elig, temp=cfg.share_softmax_temp
        ),
        0.0,
        1.0,
    )

    gl_car_prior = np.log(np.maximum(_col_float(pf_df, "goalline_carries_l8", 0.15), 0.08))
    raw_gl_logit = np.where(
        pred_p_active > 0.0,
        0.55 * asm_w["adj_car_logit"] + 0.45 * gl_car_prior + np.where(is_rb_bool, 0.6, 0.0),
        _STRUCTURAL_ZERO_LOGIT,
    )
    gl_share = np.clip(
        pred_p_active
        * _compute_availability_weighted_softmax(
            p_team_grp, raw_gl_logit, pred_p_active, np.ones(n_p, dtype=bool), temp=cfg.share_softmax_temp
        ),
        0.0,
        1.0,
    )

    cond_var_eff_w = asm_w["var_cond_analytic"].copy()
    cond_var_eff_b = asm_b["var_cond_analytic"].copy()
    pts_if_plays_w = asm_w["pts_if_plays"]
    pts_if_plays_b = asm_b["pts_if_plays"]
    dk_l8_p = _col_float(pf_df, "draftkings_offense_points_l8", 0.0)
    for pos in _SKILL_POSITIONS:
        pos_oof_mask = (p_pos == pos) & p_oof_ok & p_played & (p_snapped > 0.5) & (pts_if_plays_w > 0.5)
        pos_fb_mask = (p_pos == pos) & p_played & (p_snapped > 0.5) & (prior_g8 > 0.0)
        scale_pos = np.ones(n_p, dtype=np.float64)
        for blk in p_blocks:
            end = int(np.searchsorted(p_ko_us, blk.min_ko_us, side="left"))
            tr_m = pos_oof_mask[:end]
            te_pos = blk.eval_idx[p_pos[blk.eval_idx] == pos]
            if len(te_pos) == 0:
                continue
            if int(np.sum(tr_m)) >= 40:
                abs_res = np.abs(real_p_dk[:end][tr_m] - pts_if_plays_w[:end][tr_m])
                emp_sd = float(np.mean(abs_res)) * _SQRT_HALF_PI
                analytic_sd = float(np.mean(np.sqrt(cond_var_eff_w[:end][tr_m])))
                ratio = float(np.clip(emp_sd / max(analytic_sd, 0.5), 0.45, 1.50))
                scale_pos[te_pos] = ratio * ratio
            elif int(np.sum(pos_fb_mask[:end])) >= 30:
                fb_m = pos_fb_mask[:end]
                emp_sd = float(np.mean(np.abs(real_p_dk[:end][fb_m] - dk_l8_p[:end][fb_m]))) * _SQRT_HALF_PI
                analytic_sd = float(np.mean(np.sqrt(np.maximum(cond_var_eff_w[:end][fb_m], 0.5))))
                ratio = float(np.clip(emp_sd / max(analytic_sd, 0.5), 0.45, 1.50))
                scale_pos[te_pos] = ratio * ratio
        cond_var_eff_w = np.where(
            p_pos == pos, np.maximum(cond_var_eff_w * scale_pos, 0.30 + 0.12 * pts_if_plays_w), cond_var_eff_w
        )
        cond_var_eff_b = np.where(
            p_pos == pos, np.maximum(cond_var_eff_b * scale_pos, 0.30 + 0.12 * pts_if_plays_b), cond_var_eff_b
        )

    pred_pts = asm_w["pts_expected"]
    before_pts = asm_b["pts_expected"].copy()
    pred_sd = np.sqrt(
        np.maximum(pred_p_active * cond_var_eff_w + pred_p_active * (1.0 - pred_p_active) * (pts_if_plays_w**2), 0.0)
    )
    before_sd = np.sqrt(
        np.maximum(
            before_p_active * cond_var_eff_b + before_p_active * (1.0 - before_p_active) * (pts_if_plays_b**2), 0.0
        )
    )
    played_active_oof_mask = p_oof_ok & p_played & (p_snapped > 0.5)
    played_all_active_mask = p_played & (p_snapped > 0.5) & (prior_g8 > 0.0)
    zero_hurdle_eff = np.where((pts_if_plays_w < 5.0) & (~is_qb_bool) & p_eligible_with, pred_zero_touch, 0.0)
    zero_hurdle_before = np.where((pts_if_plays_b < 5.0) & (~is_qb_bool) & p_eligible_before, pred_zero_touch, 0.0)
    pred_q = _zero_inflated_gamma_quantiles(
        pred_p_active,
        pts_if_plays_w,
        cond_var_eff_w,
        zero_hurdle=zero_hurdle_eff,
        blocks=p_blocks,
        ko_us=p_ko_us,
        y_real=real_p_dk,
        played_active=played_active_oof_mask,
        played_all_active=played_all_active_mask,
        fb_l8=dk_l8_p,
    )
    before_q = _zero_inflated_gamma_quantiles(
        before_p_active,
        pts_if_plays_b,
        cond_var_eff_b,
        zero_hurdle=zero_hurdle_before,
        blocks=p_blocks,
        ko_us=p_ko_us,
        y_real=real_p_dk,
        played_active=played_active_oof_mask,
        played_all_active=played_all_active_mask,
        fb_l8=dk_l8_p,
    )

    pred_q = np.where(p_eligible_with[:, None], pred_q, 0.0)
    pred_sd = np.where(p_eligible_with, pred_sd, 0.0)
    before_q = np.where(p_eligible_before[:, None], before_q, 0.0)
    before_sd = np.where(p_eligible_before, before_sd, 0.0)

    before_adj_tgt_logit = asm_b["adj_tgt_logit"].copy()
    before_adj_car_logit = asm_b["adj_car_logit"].copy()
    before_s_tgt_cond = asm_b["s_tgt_cond"].copy()
    before_s_car_cond = asm_b["s_car_cond"].copy()
    before_pts_if_plays = pts_if_plays_b.copy()

    unflagged_p = ~p_used_roster_flags
    if np.any(unflagged_p):
        before_p_active[unflagged_p] = pred_p_active[unflagged_p]
        before_injury_drag[unflagged_p] = pred_injury_drag[unflagged_p]
        before_adj_tgt_logit[unflagged_p] = asm_w["adj_tgt_logit"][unflagged_p]
        before_adj_car_logit[unflagged_p] = asm_w["adj_car_logit"][unflagged_p]
        before_s_tgt_cond[unflagged_p] = asm_w["s_tgt_cond"][unflagged_p]
        before_s_car_cond[unflagged_p] = asm_w["s_car_cond"][unflagged_p]
        pass_share_b[unflagged_p] = pass_share_w[unflagged_p]
        before_pts_if_plays[unflagged_p] = pts_if_plays_w[unflagged_p]
        before_pts[unflagged_p] = pred_pts[unflagged_p]
        before_q[unflagged_p] = pred_q[unflagged_p]
        before_sd[unflagged_p] = pred_sd[unflagged_p]

    # Sorted single-order bincount avoids Polars multi-threaded float reduction jitter.
    team_proj_skill = np.bincount(p_to_t[valid_p_t], weights=pred_pts[valid_p_t], minlength=n_t).astype(np.float64)
    team_proj_skill_before = np.bincount(p_to_t[valid_p_t], weights=before_pts[valid_p_t], minlength=n_t).astype(
        np.float64
    )

    t_game_used_roster_flags = t_used_roster_flags | (has_opp & t_used_roster_flags[opp_idx_safe])
    unflagged_t = ~t_used_roster_flags
    if np.any(unflagged_t):
        t_plays_before[unflagged_t] = t_plays[unflagged_t]
        t_pass_rate_before[unflagged_t] = t_pass_rate[unflagged_t]
        t_pass_att_before[unflagged_t] = t_pass_att[unflagged_t]
        t_sack_rate_before[unflagged_t] = t_sack_rate[unflagged_t]
        t_carries_before[unflagged_t] = t_carries[unflagged_t]
        t_pts_before[unflagged_t] = t_pts[unflagged_t]
        t_pass_ypa_before[unflagged_t] = t_pass_ypa[unflagged_t]
        t_pass_td_rate_before[unflagged_t] = t_pass_td_rate[unflagged_t]
        t_int_rate_before[unflagged_t] = t_int_rate[unflagged_t]
        t_rush_ypc_before[unflagged_t] = t_rush_ypc[unflagged_t]
        t_rush_td_rate_before[unflagged_t] = t_rush_td_rate[unflagged_t]
        t_fum_rate_before[unflagged_t] = t_fum_rate[unflagged_t]
        t_tgt_per_att_before[unflagged_t] = t_tgt_per_att[unflagged_t]
        t_proe_before[unflagged_t] = t_proe[unflagged_t]
        t_sec_per_play_before[unflagged_t] = t_sec_per_play[unflagged_t]
        t_pass_epa_before[unflagged_t] = t_pass_epa[unflagged_t]
        t_rush_epa_before[unflagged_t] = t_rush_epa[unflagged_t]
        qb_delta_plays_before[unflagged_t] = qb_delta_plays[unflagged_t]
        qb_delta_pass_rate_before[unflagged_t] = qb_delta_pass_rate[unflagged_t]
        qb_delta_sack_rate_before[unflagged_t] = qb_delta_sack_rate[unflagged_t]
        qb_delta_pts_before[unflagged_t] = qb_delta_pts[unflagged_t]
        qb_delta_pass_epa_before[unflagged_t] = qb_delta_pass_epa[unflagged_t]
        qb_delta_int_rate_before[unflagged_t] = qb_delta_int_rate[unflagged_t]
        team_proj_skill_before[unflagged_t] = team_proj_skill[unflagged_t]
    unflagged_tg = ~t_game_used_roster_flags
    if np.any(unflagged_tg):
        t_opp_pts_before[unflagged_tg] = t_opp_pts[unflagged_tg]
        dst_sacks_before[unflagged_tg] = dst_sacks[unflagged_tg]
        dst_ints_before[unflagged_tg] = dst_ints[unflagged_tg]
        dst_fums_before[unflagged_tg] = dst_fums[unflagged_tg]
        dst_tds_before[unflagged_tg] = dst_tds[unflagged_tg]
        dst_saf_before[unflagged_tg] = dst_saf[unflagged_tg]
        dst_blk_before[unflagged_tg] = dst_blk[unflagged_tg]
        dst_ret2_before[unflagged_tg] = dst_ret2[unflagged_tg]
        dst_pa_pred_before[unflagged_tg] = dst_pa_pred[unflagged_tg]
        dst_pa_sd_before[unflagged_tg] = dst_pa_sd[unflagged_tg]
        pred_dst_pts_before[unflagged_tg] = pred_dst_pts[unflagged_tg]
        pred_dst_q_before[unflagged_tg] = pred_dst_q[unflagged_tg]
        pred_dst_sd_before[unflagged_tg] = pred_dst_sd[unflagged_tg]

    p_as_of_us = np.full(n_p, _UNSET_TIMESTAMP_US, dtype=np.int64)
    p_before_as_of_us = np.full(n_p, _UNSET_TIMESTAMP_US, dtype=np.int64)
    t_as_of_us = np.full(n_t, _UNSET_TIMESTAMP_US, dtype=np.int64)
    t_before_as_of_us = np.full(n_t, _UNSET_TIMESTAMP_US, dtype=np.int64)
    p_slate_lock_us = _load_slate_lock_us_by_game(slate_path, p_game, p_ko_us)
    t_slate_lock_us = _load_slate_lock_us_by_game(slate_path, t_game, t_ko_us)
    p_all_idx = np.flatnonzero(p_target_mask)
    t_all_idx = np.flatnonzero(t_target_mask)
    _fill_as_of_dt(
        p_as_of_us,
        p_before_as_of_us,
        p_all_idx,
        p_ko_us,
        p_played,
        p_used_roster_flags,
        p_slate_lock_us,
        build_as_of_us,
    )
    if len(t_all_idx) > 0:
        _fill_as_of_dt(
            t_as_of_us,
            t_before_as_of_us,
            t_all_idx,
            t_ko_us,
            t_played,
            t_game_used_roster_flags,
            t_slate_lock_us,
            build_as_of_us,
        )

    t_has_inj_map = (
        pl.DataFrame({"game_id": p_game, "team": p_team, "has_inj": p_has_final_inj})
        .group_by(["game_id", "team"])
        .agg(pl.col("has_inj").any().alias("_t_inj"))
    )
    t_has_final_inj = (
        pl.DataFrame({"game_id": t_game, "team": t_team})
        .join(t_has_inj_map, on=["game_id", "team"], how="left")["_t_inj"]
        .fill_null(False)
        .to_numpy()
    )

    t_out_idx = t_all_idx
    p_out_idx = p_all_idx

    def _out_frame(
        src_df: pl.DataFrame,
        out_idx: np.ndarray,
        as_of_us: np.ndarray,
        before_as_of_us: np.ndarray,
        entity_type: str,
        cast_specs: Sequence[tuple[str, pl.DataType]],
        has_inj: np.ndarray,
        float_cols: Sequence[tuple[str, np.ndarray]],
        sort_cols: Sequence[str],
        bool_cols: Sequence[tuple[str, np.ndarray]] = (),
    ) -> pl.DataFrame:
        sub = src_df[out_idx.tolist()]
        cols = {
            "projection_run_id": pl.Series([projection_run_id] * len(out_idx), dtype=pl.String),
            "model_id": pl.Series([model_id] * len(out_idx), dtype=pl.String),
            "projection_as_of_utc": _as_of_series(as_of_us, out_idx),
            "before_inactives_as_of_utc": _as_of_series(before_as_of_us, out_idx),
            **{c: sub[c].cast(dt) for c, dt in cast_specs},
            "pool_entity_type": pl.Series([entity_type] * len(out_idx), dtype=pl.String),
            "has_final_injury_report": pl.Series(has_inj[out_idx], dtype=pl.Boolean),
            **{c: pl.Series(arr, dtype=pl.Boolean) for c, arr in bool_cols},
            **{c: pl.Series(_normalize_zero(arr), dtype=pl.Float64) for c, arr in float_cols},
        }
        return pl.DataFrame(cols).sort(list(sort_cols))

    team_out = _out_frame(
        tf_df,
        t_out_idx,
        t_as_of_us,
        t_before_as_of_us,
        "DST",
        _out_schema("game_id:s team:s opponent:s season:i week:i game_type:s kickoff_utc:t is_designated_home:b"),
        t_has_final_inj,
        (
            ("projected_team_plays", t_plays[t_out_idx]),
            ("projected_team_pass_rate", t_pass_rate[t_out_idx]),
            ("projected_team_pass_attempts", t_pass_att[t_out_idx]),
            ("projected_team_sack_rate", t_sack_rate[t_out_idx]),
            ("projected_team_carries", t_carries[t_out_idx]),
            ("projected_team_points", t_pts[t_out_idx]),
            ("projected_opponent_points", t_opp_pts[t_out_idx]),
            ("projected_team_pass_yards_per_attempt", t_pass_ypa[t_out_idx]),
            ("projected_team_pass_td_rate", t_pass_td_rate[t_out_idx]),
            ("projected_team_interception_rate", t_int_rate[t_out_idx]),
            ("projected_team_rush_yards_per_carry", t_rush_ypc[t_out_idx]),
            ("projected_team_rush_td_rate", t_rush_td_rate[t_out_idx]),
            ("projected_team_fumble_lost_rate", t_fum_rate[t_out_idx]),
            ("projected_team_targets_per_attempt", t_tgt_per_att[t_out_idx]),
            ("projected_team_pass_rate_over_expected", t_proe[t_out_idx]),
            ("projected_team_seconds_per_play", t_sec_per_play[t_out_idx]),
            ("projected_team_pass_epa", t_pass_epa[t_out_idx]),
            ("projected_team_rushing_epa_per_carry", t_rush_epa[t_out_idx]),
            ("projected_qb_out_team_plays_delta", qb_delta_plays[t_out_idx]),
            ("projected_qb_out_team_pass_rate_delta", qb_delta_pass_rate[t_out_idx]),
            ("projected_qb_out_team_sack_rate_delta", qb_delta_sack_rate[t_out_idx]),
            ("projected_qb_out_team_offense_points_delta", qb_delta_pts[t_out_idx]),
            ("projected_qb_out_team_passing_epa_delta", qb_delta_pass_epa[t_out_idx]),
            ("projected_qb_out_team_interception_rate_delta", qb_delta_int_rate[t_out_idx]),
            ("projected_team_skill_draftkings_points", team_proj_skill[t_out_idx]),
            ("projected_dst_sacks", dst_sacks[t_out_idx]),
            ("projected_dst_interceptions", dst_ints[t_out_idx]),
            ("projected_dst_fumble_recoveries", dst_fums[t_out_idx]),
            ("projected_dst_touchdowns", dst_tds[t_out_idx]),
            ("projected_dst_safeties", dst_saf[t_out_idx]),
            ("projected_dst_blocked_kicks", dst_blk[t_out_idx]),
            ("projected_dst_two_point_returns", dst_ret2[t_out_idx]),
            ("projected_dst_points_allowed", dst_pa_pred[t_out_idx]),
            ("projected_dst_points_allowed_standard_deviation", dst_pa_sd[t_out_idx]),
            ("projected_draftkings_dst_points", pred_dst_pts[t_out_idx]),
            *(
                (f"projected_draftkings_dst_points_{sfx}", pred_dst_q[t_out_idx, i])
                for i, sfx in enumerate(_QUANTILE_SUFFIXES)
            ),
            ("projected_draftkings_dst_points_standard_deviation", pred_dst_sd[t_out_idx]),
            ("projected_before_inactives_team_plays", t_plays_before[t_out_idx]),
            ("projected_before_inactives_team_pass_rate", t_pass_rate_before[t_out_idx]),
            ("projected_before_inactives_team_pass_attempts", t_pass_att_before[t_out_idx]),
            ("projected_before_inactives_team_sack_rate", t_sack_rate_before[t_out_idx]),
            ("projected_before_inactives_team_carries", t_carries_before[t_out_idx]),
            ("projected_before_inactives_team_points", t_pts_before[t_out_idx]),
            ("projected_before_inactives_opponent_points", t_opp_pts_before[t_out_idx]),
            ("projected_before_inactives_team_pass_yards_per_attempt", t_pass_ypa_before[t_out_idx]),
            ("projected_before_inactives_team_pass_td_rate", t_pass_td_rate_before[t_out_idx]),
            ("projected_before_inactives_team_interception_rate", t_int_rate_before[t_out_idx]),
            ("projected_before_inactives_team_rush_yards_per_carry", t_rush_ypc_before[t_out_idx]),
            ("projected_before_inactives_team_rush_td_rate", t_rush_td_rate_before[t_out_idx]),
            ("projected_before_inactives_team_fumble_lost_rate", t_fum_rate_before[t_out_idx]),
            ("projected_before_inactives_team_targets_per_attempt", t_tgt_per_att_before[t_out_idx]),
            ("projected_before_inactives_team_pass_rate_over_expected", t_proe_before[t_out_idx]),
            ("projected_before_inactives_team_seconds_per_play", t_sec_per_play_before[t_out_idx]),
            ("projected_before_inactives_team_pass_epa", t_pass_epa_before[t_out_idx]),
            ("projected_before_inactives_team_rushing_epa_per_carry", t_rush_epa_before[t_out_idx]),
            ("projected_before_inactives_qb_out_team_plays_delta", qb_delta_plays_before[t_out_idx]),
            ("projected_before_inactives_qb_out_team_pass_rate_delta", qb_delta_pass_rate_before[t_out_idx]),
            ("projected_before_inactives_qb_out_team_sack_rate_delta", qb_delta_sack_rate_before[t_out_idx]),
            ("projected_before_inactives_qb_out_team_offense_points_delta", qb_delta_pts_before[t_out_idx]),
            ("projected_before_inactives_qb_out_team_passing_epa_delta", qb_delta_pass_epa_before[t_out_idx]),
            ("projected_before_inactives_qb_out_team_interception_rate_delta", qb_delta_int_rate_before[t_out_idx]),
            ("projected_before_inactives_team_skill_draftkings_points", team_proj_skill_before[t_out_idx]),
            ("projected_before_inactives_dst_sacks", dst_sacks_before[t_out_idx]),
            ("projected_before_inactives_dst_interceptions", dst_ints_before[t_out_idx]),
            ("projected_before_inactives_dst_fumble_recoveries", dst_fums_before[t_out_idx]),
            ("projected_before_inactives_dst_touchdowns", dst_tds_before[t_out_idx]),
            ("projected_before_inactives_dst_safeties", dst_saf_before[t_out_idx]),
            ("projected_before_inactives_dst_blocked_kicks", dst_blk_before[t_out_idx]),
            ("projected_before_inactives_dst_two_point_returns", dst_ret2_before[t_out_idx]),
            ("projected_before_inactives_dst_points_allowed", dst_pa_pred_before[t_out_idx]),
            ("projected_before_inactives_dst_points_allowed_standard_deviation", dst_pa_sd_before[t_out_idx]),
            ("projected_before_inactives_draftkings_dst_points", pred_dst_pts_before[t_out_idx]),
            *(
                (f"projected_before_inactives_draftkings_dst_points_{sfx}", pred_dst_q_before[t_out_idx, i])
                for i, sfx in enumerate(_QUANTILE_SUFFIXES)
            ),
            ("projected_before_inactives_draftkings_dst_points_standard_deviation", pred_dst_sd_before[t_out_idx]),
        ),
        sort_cols=("game_id", "team"),
    )

    player_out = _out_frame(
        pf_df,
        p_out_idx,
        p_as_of_us,
        p_before_as_of_us,
        "PLAYER",
        _out_schema(
            "game_id:s gsis_id:s full_name:s team:s opponent:s classic_position:s season:i week:i "
            "game_type:s kickoff_utc:t on_active_roster:b report_status:s"
        ),
        p_has_final_inj,
        (
            ("projected_plays_offense_probability", pred_p_active[p_out_idx]),
            ("projected_before_inactives_plays_offense_probability", before_p_active[p_out_idx]),
            ("projected_injury_drag_multiplier", pred_injury_drag[p_out_idx]),
            ("projected_before_inactives_injury_drag_multiplier", before_injury_drag[p_out_idx]),
            ("projected_target_share_logit", asm_w["adj_tgt_logit"][p_out_idx]),
            ("projected_before_inactives_target_share_logit", before_adj_tgt_logit[p_out_idx]),
            ("projected_carry_share_logit", asm_w["adj_car_logit"][p_out_idx]),
            ("projected_before_inactives_carry_share_logit", before_adj_car_logit[p_out_idx]),
            ("projected_target_share_if_active", asm_w["s_tgt_cond"][p_out_idx]),
            ("projected_before_inactives_target_share_if_active", before_s_tgt_cond[p_out_idx]),
            ("projected_carry_share_if_active", asm_w["s_car_cond"][p_out_idx]),
            ("projected_before_inactives_carry_share_if_active", before_s_car_cond[p_out_idx]),
            ("projected_air_yards_share", ay_share[p_out_idx]),
            ("projected_air_yards_per_target", np.where(p_eligible_with[p_out_idx], adot_est[p_out_idx], 0.0)),
            (
                "projected_yards_after_catch_per_reception",
                np.where(p_eligible_with[p_out_idx], yac_per_rec[p_out_idx], 0.0),
            ),
            ("projected_redzone_target_share", rz_share[p_out_idx]),
            ("projected_goalline_carry_share", gl_share[p_out_idx]),
            (
                "projected_catch_rate",
                np.where(p_eligible_with[p_out_idx] & is_rec_elig[p_out_idx], catch_w[p_out_idx], 0.0),
            ),
            (
                "projected_yards_per_target",
                np.where(p_eligible_with[p_out_idx] & is_rec_elig[p_out_idx], ypt_w[p_out_idx], 0.0),
            ),
            (
                "projected_receiving_td_per_target",
                np.where(p_eligible_with[p_out_idx] & is_rec_elig[p_out_idx], rec_td_w[p_out_idx], 0.0),
            ),
            ("projected_yards_per_carry", np.where(p_eligible_with[p_out_idx], ypc_w[p_out_idx], 0.0)),
            ("projected_rushing_td_per_carry", np.where(p_eligible_with[p_out_idx], rush_td_w[p_out_idx], 0.0)),
            ("projected_qb_rushing_yards_if_plays", asm_w["qb_rush_yds_if_plays"][p_out_idx]),
            ("projected_qb_rushing_touchdown_rate_per_carry", asm_w["qb_rush_td_rate"][p_out_idx]),
            ("projected_pass_attempts_share", pass_share_w[p_out_idx]),
            ("projected_before_inactives_pass_attempts_share", pass_share_b[p_out_idx]),
            (
                "projected_yards_per_attempt",
                np.where(p_eligible_with[p_out_idx] & is_qb_bool[p_out_idx], ypa_w[p_out_idx], 0.0),
            ),
            (
                "projected_passing_td_per_attempt",
                np.where(p_eligible_with[p_out_idx] & is_qb_bool[p_out_idx], pass_td_w[p_out_idx], 0.0),
            ),
            (
                "projected_interception_per_attempt",
                np.where(p_eligible_with[p_out_idx] & is_qb_bool[p_out_idx], int_w[p_out_idx], 0.0),
            ),
            ("projected_fumble_lost_rate", np.where(p_eligible_with[p_out_idx], fum_w[p_out_idx], 0.0)),
            ("projected_two_point_rate", np.where(p_eligible_with[p_out_idx], two_pt_prior[p_out_idx], 0.0)),
            ("projected_special_teams_td_rate", np.where(p_eligible_with[p_out_idx], st_td_prior[p_out_idx], 0.0)),
            ("projected_hit_300_passing_yards_probability", asm_w["p_pass300"][p_out_idx]),
            ("projected_hit_100_rushing_yards_probability", asm_w["p_rush100"][p_out_idx]),
            ("projected_hit_100_receiving_yards_probability", asm_w["p_rec100"][p_out_idx]),
            ("projected_draftkings_offense_points_if_plays", pts_if_plays_w[p_out_idx]),
            ("projected_before_inactives_draftkings_offense_points_if_plays", before_pts_if_plays[p_out_idx]),
            ("projected_draftkings_offense_points", pred_pts[p_out_idx]),
            *(
                (f"projected_draftkings_offense_points_{sfx}", pred_q[p_out_idx, i])
                for i, sfx in enumerate(_QUANTILE_SUFFIXES)
            ),
            ("projected_draftkings_offense_points_standard_deviation", pred_sd[p_out_idx]),
            (_BEFORE_INACTIVES_POINTS, before_pts[p_out_idx]),
            *(
                (f"projected_before_inactives_draftkings_offense_points_{sfx}", before_q[p_out_idx, i])
                for i, sfx in enumerate(_QUANTILE_SUFFIXES)
            ),
            ("projected_before_inactives_draftkings_offense_points_standard_deviation", before_sd[p_out_idx]),
        ),
        sort_cols=("game_id", "gsis_id"),
        bool_cols=(
            ("is_listed_starter", depth_with_is_starter[p_out_idx] > 0.5),
            ("is_projected_starting_qb", depth_with_is_proj_qb[p_out_idx] > 0.5),
        ),
    )
    lead_cols = split_names(
        "projection_run_id model_id projection_as_of_utc before_inactives_as_of_utc game_id gsis_id full_name team opponent classic_position "
        "season week game_type kickoff_utc pool_entity_type on_active_roster report_status has_final_injury_report "
        "is_listed_starter is_projected_starting_qb"
    )
    rest_cols = [c for c in player_out.columns if c not in lead_cols]
    player_out = player_out.select([*lead_cols, *rest_cols])

    tmp_suffix = f".tmp.{uuid.uuid4().hex[:8]}"
    team_dst = staged_projections_dir / "team_game_projections.parquet"
    player_dst = staged_projections_dir / "player_game_projections.parquet"
    team_tmp = staged_projections_dir / f"team_game_projections.parquet{tmp_suffix}"
    player_tmp = staged_projections_dir / f"player_game_projections.parquet{tmp_suffix}"
    try:
        team_out.write_parquet(team_tmp)
        player_out.write_parquet(player_tmp)
        replace_with_retry(team_tmp, team_dst)
        replace_with_retry(player_tmp, player_dst)
    except BaseException:
        team_tmp.unlink(missing_ok=True)
        player_tmp.unlink(missing_ok=True)
        raise
    return {"team_game_projections": len(team_out), "player_game_projections": len(player_out)}


def _run_walk_forward_frames(
    pf_df: pl.DataFrame,
    tf_df: pl.DataFrame,
    staged_projections_dir: Path,
    projection_run_id: str,
    model_id: str = MODEL_ID,
    *,
    live_as_of_utc: datetime | None = None,
    pregame_roster_path: Path | None = None,
    slate_path: Path | None = None,
    gameday_inactives_dir: Path | None = None,
    budget: ExecutionBudget | None = None,
    config: ProjectionResearchConfig | None = None,
) -> dict[str, int]:
    cfg = ProjectionResearchConfig() if config is None else config
    max_workers = resolve_max_threads(8, budget)
    build_as_of_dt = ensure_utc(live_as_of_utc) if live_as_of_utc is not None else utc_now()
    stage1 = _run_stage1_fit(
        pf_df,
        tf_df,
        cfg=cfg,
        build_as_of_dt=build_as_of_dt,
        pregame_roster_path=pregame_roster_path,
        gameday_inactives_dir=gameday_inactives_dir,
        max_workers=max_workers,
    )
    return _run_stage2_assemble(
        pf_df,
        tf_df,
        stage1,
        cfg=cfg,
        staged_projections_dir=staged_projections_dir,
        projection_run_id=projection_run_id,
        model_id=model_id,
        build_as_of_dt=build_as_of_dt,
        slate_path=slate_path,
    )


def run_walk_forward_projection_model(
    features_dir: Path,
    staged_projections_dir: Path,
    projection_run_id: str,
    model_id: str = MODEL_ID,
    *,
    live_as_of_utc: datetime | None = None,
    pregame_roster_path: Path | None = None,
    slate_path: Path | None = None,
    gameday_inactives_dir: Path | None = None,
    budget: ExecutionBudget | None = None,
    config: ProjectionResearchConfig | None = None,
) -> dict[str, int]:
    """Run strictly point-in-time walk-forward projections from `features_dir` into `staged_projections_dir`."""
    lake_root = features_dir.parent.parent if features_dir.parent.name == "gold" else None
    resolved_roster = (
        lake_root / "silver" / "dfs" / "dfs_pregame_roster.parquet"
        if pregame_roster_path is None and lake_root is not None
        else pregame_roster_path
    )
    resolved_slate = (
        lake_root / "silver" / "dfs" / "dfs_slate.parquet"
        if slate_path is None and lake_root is not None
        else slate_path
    )
    resolved_intake = (
        lake_root / "bronze" / "intake" / "gameday_inactives"
        if gameday_inactives_dir is None and lake_root is not None
        else gameday_inactives_dir
    )
    pf_df, tf_df = _read_sorted_feature_frames(features_dir)
    return _run_walk_forward_frames(
        pf_df,
        tf_df,
        staged_projections_dir,
        projection_run_id,
        model_id,
        live_as_of_utc=live_as_of_utc,
        pregame_roster_path=resolved_roster,
        slate_path=resolved_slate,
        gameday_inactives_dir=resolved_intake,
        budget=budget,
        config=config,
    )


def _hash_features_inputs_read_only(lake: LakeStore) -> dict[str, str]:
    return {
        lake.relative_posix_path(p): compute_file_sha256(p, lake_root=lake.root_dir, bypass_cache=True, read_only=True)
        for name in _FEATURES_TABLES_READ
        for p in (lake.gold_features_dir / f"{name}.parquet",)
    }


def _collect_projections_extra_inputs_read_only(lake: LakeStore) -> dict[str, str]:
    paths: list[Path] = []
    for filename in ("dfs_pregame_roster.parquet", "dfs_slate.parquet"):
        p = lake.silver_dfs_dir / filename
        if p.is_file():
            paths.append(p)
    inactives_dir = lake.bronze_dir / "intake" / "gameday_inactives"
    if inactives_dir.is_dir():
        paths.extend(p for p in sorted(inactives_dir.rglob("*.parquet")) if p.is_file())
    if not paths:
        return {}
    digests = hash_files_sha256(paths, lake_root=lake.root_dir, bypass_cache=True, read_only=True)
    return {lake.relative_posix_path(p): digests[p] for p in paths}


def _research_fit_cache_key(
    cfg: ProjectionResearchConfig,
    *,
    features_inputs: Mapping[str, str],
    extra_inputs: Mapping[str, str],
    draftkings_sha256: str,
    code_sha256: str,
    max_season: int,
    max_week: int | None,
) -> str:
    payload = {
        "fit_knobs": {
            "recency_half_life_seasons": cfg.recency_half_life_seasons,
            "offseason_ewma_decay": cfg.offseason_ewma_decay,
            "tree_complexity_scale": cfg.tree_complexity_scale,
            "glm_l2_scale": cfg.glm_l2_scale,
        },
        "features_inputs": dict(sorted(features_inputs.items())),
        "extra_inputs": dict(sorted(extra_inputs.items())),
        "draftkings_sha256": draftkings_sha256,
        "code_sha256": code_sha256,
        "max_season": int(max_season),
        "max_week": None if max_week is None else int(max_week),
        "numpy_version": np.__version__,
        "lightgbm_version": lightgbm.__version__,
        "xgboost_version": xgboost.__version__,
    }
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]


def build_research_projections(
    lake: LakeStore | Path,
    *,
    config: ProjectionResearchConfig,
    output_dir: Path,
    max_season: int = 2026,
    max_week: int | None = 12,
    fit_cache_dir: Path | None = None,
    max_workers: int | None = None,
) -> dict[str, Any]:
    """Read-only two-stage projection builder writing strictly to `output_dir` (no lake locks or `_writer.json` checks).

    Filters `gold/features` in-memory to `(season < max_season) OR (season == max_season AND week <= max_week)` and
    refuses `2026` week `13+` when `DFS_ENGINE_FORBID_HOLDOUT=1`. Caches base-learner fit arrays in
    `fit_cache_dir` keyed on the four fit-time knobs so sweeping post-fit knobs (`share_softmax_temp`,
    `bench_tail_share_floor`, `qb_out_epa_scale`) reassembles identical parquets in under two seconds.
    """
    forbid_holdout = os.getenv("DFS_ENGINE_FORBID_HOLDOUT", "").strip().lower() in {"1", "true", "yes"}
    if forbid_holdout and (
        max_season > DEFAULT_HOLDOUT_START_SEASON
        or (max_season == DEFAULT_HOLDOUT_START_SEASON and (max_week is None or max_week >= DEFAULT_HOLDOUT_START_WEEK))
    ):
        raise ValueError(f"DFS_ENGINE_FORBID_HOLDOUT=1 forbids projecting season={max_season} week={max_week}")

    t_total_start = time.monotonic()
    ro_lake = LakeStore(lake.root_dir if isinstance(lake, LakeStore) else lake, read_only=True)
    resolved_out = Path(output_dir)
    resolved_out.mkdir(parents=True, exist_ok=True)
    for name in _FEATURES_TABLES_READ:
        req = ro_lake.gold_features_dir / f"{name}.parquet"
        if not req.is_file():
            raise FileNotFoundError(f"required Gold feature table not found: {req}")

    features_inputs = _hash_features_inputs_read_only(ro_lake)
    extra_inputs = _collect_projections_extra_inputs_read_only(ro_lake)
    dk_sha = compute_file_sha256(DEFAULT_DRAFTKINGS_PATH, bypass_cache=True, read_only=True)
    code_sha = hash_projections_code()
    config_sha = config.sha256()
    lgb_ver, xgb_ver = lightgbm.__version__, xgboost.__version__
    fit_cache_key = _research_fit_cache_key(
        config,
        features_inputs=features_inputs,
        extra_inputs=extra_inputs,
        draftkings_sha256=dk_sha,
        code_sha256=code_sha,
        max_season=max_season,
        max_week=max_week,
    )
    window_tag = f"s{int(max_season)}_w{'all' if max_week is None else int(max_week)}"
    projection_run_id = _deterministic_projection_run_id(
        MODEL_ID,
        features_inputs,
        dk_sha,
        code_sha,
        {**extra_inputs, "_window": window_tag},
        config_sha256=config_sha,
        lightgbm_version=lgb_ver,
        xgboost_version=xgb_ver,
    )

    features_state = ro_lake.load_layer_state("features")
    build_as_of_dt = (
        parse_strict_utc(features_state.built_at)
        if features_state is not None
        else datetime(int(max_season) + 1, 3, 1, tzinfo=UTC)
    )
    resolved_roster = ro_lake.silver_dfs_dir / "dfs_pregame_roster.parquet"
    resolved_slate = ro_lake.silver_dfs_dir / "dfs_slate.parquet"
    resolved_intake = ro_lake.bronze_dir / "intake" / "gameday_inactives"
    resolved_workers = resolve_max_threads(8 if max_workers is None else int(max_workers))

    cache_path = Path(fit_cache_dir) / f"fit_{fit_cache_key}.npz" if fit_cache_dir is not None else None
    fit_cache_hit = False
    t_s1_start = time.monotonic()
    if cache_path is not None and cache_path.is_file():
        with np.load(cache_path, allow_pickle=False) as loaded:
            stage1 = {k: loaded[k] for k in loaded.files}
        fit_cache_hit = True
        stage1_seconds = time.monotonic() - t_s1_start
        t_s2_start = time.monotonic()
        pf_df, tf_df = _read_sorted_feature_frames(
            ro_lake.gold_features_dir, stage2_only=True, max_season=max_season, max_week=max_week
        )
    else:
        pf_df, tf_df = _read_sorted_feature_frames(
            ro_lake.gold_features_dir, stage2_only=False, max_season=max_season, max_week=max_week
        )
        stage1 = _run_stage1_fit(
            pf_df,
            tf_df,
            cfg=config,
            build_as_of_dt=build_as_of_dt,
            pregame_roster_path=resolved_roster if resolved_roster.is_file() else None,
            gameday_inactives_dir=resolved_intake if resolved_intake.is_dir() else None,
            max_workers=resolved_workers,
        )
        if cache_path is not None:
            cache_path.parent.mkdir(parents=True, exist_ok=True)
            tmp_npz = cache_path.parent / f"fit_{fit_cache_key}.{uuid.uuid4().hex[:8]}.tmp.npz"
            try:
                np.savez(tmp_npz, **stage1)
                replace_with_retry(tmp_npz, cache_path)
            except BaseException:
                tmp_npz.unlink(missing_ok=True)
                raise
        stage1_seconds = time.monotonic() - t_s1_start
        t_s2_start = time.monotonic()

    row_counts = _run_stage2_assemble(
        pf_df,
        tf_df,
        stage1,
        cfg=config,
        staged_projections_dir=resolved_out,
        projection_run_id=projection_run_id,
        model_id=MODEL_ID,
        build_as_of_dt=build_as_of_dt,
        slate_path=resolved_slate if resolved_slate.is_file() else None,
    )
    stage2_seconds = time.monotonic() - t_s2_start
    elapsed_seconds = time.monotonic() - t_total_start

    meta: dict[str, Any] = {
        "projection_run_id": projection_run_id,
        "model_id": MODEL_ID,
        "config": config.model_dump(mode="json"),
        "config_sha256": config_sha,
        "fit_cache_key": fit_cache_key,
        "fit_cache_hit": fit_cache_hit,
        "max_season": int(max_season),
        "max_week": None if max_week is None else int(max_week),
        "features_inputs": features_inputs,
        "projections_code_sha256": code_sha,
        "output_dir": str(resolved_out),
        "rows": row_counts,
        "stage1_seconds": round(stage1_seconds, 4),
        "stage2_seconds": round(stage2_seconds, 4),
        "elapsed_seconds": round(elapsed_seconds, 4),
    }
    meta_dst = resolved_out / "research_meta.json"
    meta_tmp = resolved_out / f"research_meta.json.tmp.{uuid.uuid4().hex[:8]}"
    try:
        meta_tmp.write_text(json.dumps(meta, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        replace_with_retry(meta_tmp, meta_dst)
    except BaseException:
        meta_tmp.unlink(missing_ok=True)
        raise
    return meta


def _table_spec_builder(connection: duckdb.DuckDBPyConnection, source_dir: Path, staged_dir: Path) -> int:
    raise NotImplementedError("projection tables are built together by run_walk_forward_projection_model")


PROJECTION_TABLE_SPECS: tuple[TableSpec, ...] = (
    TableSpec(
        "team_game_projections",
        ("game_id", "team"),
        _table_spec_builder,
        (
            "before_inactives_as_of_utc",
            "projected_team_points",
            "projected_team_pass_attempts",
            "projected_team_targets_per_attempt",
            "projected_draftkings_dst_points",
            "projected_before_inactives_team_points",
            "projected_before_inactives_draftkings_dst_points",
        ),
        ignore_columns=("projection_run_id",),
    ),
    TableSpec(
        "player_game_projections",
        ("game_id", "gsis_id"),
        _table_spec_builder,
        (
            "before_inactives_as_of_utc",
            "report_status",
            "projected_plays_offense_probability",
            "projected_draftkings_offense_points",
            "projected_draftkings_offense_points_p90",
            "projected_before_inactives_draftkings_offense_points",
        ),
        ignore_columns=("projection_run_id",),
    ),
)


def _deterministic_projection_run_id(
    model_id: str,
    features_inputs: dict[str, str],
    draftkings_sha256: str,
    code_sha256: str,
    extra_inputs: Mapping[str, str] | None = None,
    *,
    config_sha256: str = "",
    lightgbm_version: str = "",
    xgboost_version: str = "",
) -> str:
    digest = hashlib.sha256()
    digest.update(
        model_id.encode()
        + b"\0"
        + draftkings_sha256.encode()
        + b"\0"
        + code_sha256.encode()
        + b"\0"
        + config_sha256.encode()
        + b"\0"
        + lightgbm_version.encode()
        + b"\0"
        + xgboost_version.encode()
        + b"\0"
    )
    for rel_path, sha in sorted(features_inputs.items()):
        digest.update(rel_path.encode() + b"=" + sha.encode() + b"\0")
    for rel_path, sha in sorted((extra_inputs or {}).items()):
        if sha:
            digest.update(rel_path.encode() + b"=" + sha.encode() + b"\0")
    return f"proj_{digest.hexdigest()[:16]}"


def _hash_features_inputs(lake: LakeStore) -> dict[str, str]:
    return {
        lake.relative_posix_path(p): compute_file_sha256(p)
        for name in _FEATURES_TABLES_READ
        for p in (lake.gold_features_dir / f"{name}.parquet",)
    }


def _nonfinite_float_sql(table: str, parquet_path: str, types: Mapping[str, str]) -> str:
    float_cols = [c for c, t in types.items() if t in ("DOUBLE", "FLOAT")]
    if not float_cols:
        return f"SELECT '{table}' AS table_name, 'no_float_columns' AS column_name, 0 AS bad_rows"
    return " UNION ALL ".join(
        f"SELECT '{table}' AS table_name, {c!r} AS column_name, count_if(NOT isfinite({quote_name(c)})) AS bad_rows FROM read_parquet('{parquet_path}')"
        for c in float_cols
    )


def _holdout_fence_sql(
    alias: str,
    *,
    holdout_start_season: int = DEFAULT_HOLDOUT_START_SEASON,
    holdout_start_week: int | None = DEFAULT_HOLDOUT_START_WEEK,
    max_eval_week: int | None = None,
) -> str:
    fence = (
        f"({alias}.season < {int(holdout_start_season)} OR {alias}.week < {int(holdout_start_week)})"
        if holdout_start_week is not None
        else "TRUE"
    )
    if max_eval_week is not None:
        return f"({fence} AND {alias}.week <= {int(max_eval_week)})"
    return fence


def _walk_forward_gate_sql(
    player_proj: str,
    player_feat: str,
    team_proj: str,
    team_feat: str,
    *,
    availability_weighted: bool,
    segments: Sequence[tuple[str, int, str, str, str, float]],
    holdout_start_season: int = DEFAULT_HOLDOUT_START_SEASON,
    holdout_start_week: int | None = DEFAULT_HOLDOUT_START_WEEK,
    max_eval_week: int | None = None,
) -> str:
    av_m = " * coalesce(prior_candidate_played_offense_rate_l8, 0.5)" if availability_weighted else ""
    av_mf = " * coalesce(f.prior_candidate_played_offense_rate_l8, 0.5)" if availability_weighted else ""
    p_fence = _holdout_fence_sql(
        "p",
        holdout_start_season=holdout_start_season,
        holdout_start_week=holdout_start_week,
        max_eval_week=max_eval_week,
    )
    t_fence = _holdout_fence_sql(
        "t",
        holdout_start_season=holdout_start_season,
        holdout_start_week=holdout_start_week,
        max_eval_week=max_eval_week,
    )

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
        max_season_cte AS (SELECT max(p.season) AS max_played_season FROM read_parquet('{player_proj}') p JOIN read_parquet('{player_feat}') f USING (game_id, gsis_id) WHERE f.is_played AND {p_fence}),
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
            WHERE f.is_played AND p.season >= {PROJECTION_MIN_SEASON} AND {p_fence}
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
            CROSS JOIN dst_prior dp CROSS JOIN max_season_cte ms WHERE f.is_played AND t.season >= {PROJECTION_MIN_SEASON} AND {t_fence}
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
    holdout_start_season: int = DEFAULT_HOLDOUT_START_SEASON,
    holdout_start_week: int | None = DEFAULT_HOLDOUT_START_WEEK,
    max_eval_week: int | None = None,
    pregame_roster_path: Path | None = None,
    gameday_inactives_dir: Path | None = None,
    build_as_of_utc: datetime | None = None,
) -> list[DataCheck]:
    """Return every publish-time and `verify` check for `data/gold/projections/`."""
    lake_root = features_dir.parent.parent if features_dir.parent.name == "gold" else None
    resolved_roster = (
        lake_root / "silver" / "dfs" / "dfs_pregame_roster.parquet"
        if pregame_roster_path is None and lake_root is not None
        else pregame_roster_path
    )
    resolved_intake = (
        lake_root / "bronze" / "intake" / "gameday_inactives"
        if gameday_inactives_dir is None and lake_root is not None
        else gameday_inactives_dir
    )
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
    player_before_q_cols = tuple(
        f"projected_before_inactives_draftkings_offense_points_{s}" for s in _QUANTILE_SUFFIXES
    )
    points_cols = (
        "projected_draftkings_offense_points",
        *player_q_cols,
        "projected_draftkings_offense_points_standard_deviation",
    )
    before_points_cols = (
        _BEFORE_INACTIVES_POINTS,
        *player_before_q_cols,
        "projected_before_inactives_draftkings_offense_points_standard_deviation",
    )
    dst_q_cols = tuple(f"projected_draftkings_dst_points_{s}" for s in _QUANTILE_SUFFIXES)
    dst_before_q_cols = tuple(f"projected_before_inactives_draftkings_dst_points_{s}" for s in _QUANTILE_SUFFIXES)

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
                "before_inactives_as_of_utc >= kickoff_utc",
                "before_inactives_as_of_utc > projection_as_of_utc",
                *(f"{c} < 0.0" for c in non_neg),
                *(f"{hi} < {lo} - 1e-9" for lo, hi in itertools.pairwise(quantiles)),
                *extra,
            ]
        )

    common_non_null = split_names(
        "projection_run_id model_id pool_entity_type has_final_injury_report "
        "projection_as_of_utc before_inactives_as_of_utc kickoff_utc"
    )
    player_prob_cols = split_names(
        "projected_plays_offense_probability projected_before_inactives_plays_offense_probability "
        "projected_target_share_if_active projected_before_inactives_target_share_if_active "
        "projected_carry_share_if_active projected_before_inactives_carry_share_if_active "
        "projected_air_yards_share projected_redzone_target_share projected_goalline_carry_share "
        "projected_catch_rate projected_receiving_td_per_target projected_rushing_td_per_carry "
        "projected_qb_rushing_touchdown_rate_per_carry "
        "projected_pass_attempts_share projected_before_inactives_pass_attempts_share "
        "projected_passing_td_per_attempt projected_interception_per_attempt projected_fumble_lost_rate "
        "projected_two_point_rate projected_special_teams_td_rate "
        "projected_hit_300_passing_yards_probability projected_hit_100_rushing_yards_probability "
        "projected_hit_100_receiving_yards_probability"
    )
    player_before_zero_cols = (
        "projected_before_inactives_plays_offense_probability",
        "projected_before_inactives_draftkings_offense_points_if_plays",
        *before_points_cols,
    )
    player_zero_cols = (
        "projected_plays_offense_probability",
        "projected_hit_300_passing_yards_probability",
        "projected_hit_100_rushing_yards_probability",
        "projected_hit_100_receiving_yards_probability",
        "projected_draftkings_offense_points_if_plays",
        *points_cols,
        *player_before_zero_cols,
    )
    p_range = _range_preds(
        (
            *common_non_null,
            "classic_position",
            "projected_injury_drag_multiplier",
            "projected_before_inactives_injury_drag_multiplier",
            "projected_target_share_logit",
            "projected_before_inactives_target_share_logit",
            "projected_carry_share_logit",
            "projected_before_inactives_carry_share_logit",
            *player_prob_cols,
            *player_zero_cols,
        ),
        (
            "projected_yards_after_catch_per_reception",
            "projected_yards_per_target",
            "projected_yards_per_carry",
            "projected_qb_rushing_yards_if_plays",
            "projected_yards_per_attempt",
            *player_prob_cols,
            *player_zero_cols,
        ),
        player_q_cols,
        (
            *(f"{hi} < {lo} - 1e-9" for lo, hi in itertools.pairwise(player_before_q_cols)),
            "projected_air_yards_per_target < -2.0 - 1e-9",
            *(f"{c} > 1.0 + 1e-9" for c in player_prob_cols),
            "projected_injury_drag_multiplier <= 0.0",
            "projected_injury_drag_multiplier > 1.0 + 1e-9",
            "projected_before_inactives_injury_drag_multiplier <= 0.0",
            "projected_before_inactives_injury_drag_multiplier > 1.0 + 1e-9",
            "abs(projected_draftkings_offense_points - projected_plays_offense_probability * projected_draftkings_offense_points_if_plays) > 1e-6",
            f"abs({_BEFORE_INACTIVES_POINTS} - projected_before_inactives_plays_offense_probability * projected_before_inactives_draftkings_offense_points_if_plays) > 1e-6",
        ),
    )
    team_prob_cols = split_names(
        "projected_team_pass_rate projected_team_sack_rate "
        "projected_team_pass_td_rate projected_team_interception_rate "
        "projected_team_rush_td_rate projected_team_fumble_lost_rate "
        "projected_before_inactives_team_pass_rate projected_before_inactives_team_sack_rate "
        "projected_before_inactives_team_pass_td_rate projected_before_inactives_team_interception_rate "
        "projected_before_inactives_team_rush_td_rate projected_before_inactives_team_fumble_lost_rate"
    )
    team_non_neg = split_names(
        "projected_team_plays projected_team_pass_rate projected_team_pass_attempts projected_team_sack_rate "
        "projected_team_carries projected_team_points projected_opponent_points "
        "projected_team_pass_yards_per_attempt projected_team_pass_td_rate projected_team_interception_rate "
        "projected_team_rush_yards_per_carry projected_team_rush_td_rate projected_team_fumble_lost_rate "
        "projected_team_targets_per_attempt projected_team_seconds_per_play "
        "projected_team_skill_draftkings_points "
        "projected_dst_sacks projected_dst_interceptions projected_dst_fumble_recoveries projected_dst_touchdowns "
        "projected_dst_safeties projected_dst_blocked_kicks projected_dst_two_point_returns "
        "projected_dst_points_allowed projected_dst_points_allowed_standard_deviation "
        "projected_draftkings_dst_points_standard_deviation "
        "projected_before_inactives_team_plays projected_before_inactives_team_pass_rate "
        "projected_before_inactives_team_pass_attempts projected_before_inactives_team_sack_rate "
        "projected_before_inactives_team_carries projected_before_inactives_team_points "
        "projected_before_inactives_opponent_points projected_before_inactives_team_pass_yards_per_attempt "
        "projected_before_inactives_team_pass_td_rate projected_before_inactives_team_interception_rate "
        "projected_before_inactives_team_rush_yards_per_carry projected_before_inactives_team_rush_td_rate "
        "projected_before_inactives_team_fumble_lost_rate projected_before_inactives_team_targets_per_attempt "
        "projected_before_inactives_team_seconds_per_play projected_before_inactives_team_skill_draftkings_points "
        "projected_before_inactives_dst_sacks projected_before_inactives_dst_interceptions "
        "projected_before_inactives_dst_fumble_recoveries projected_before_inactives_dst_touchdowns "
        "projected_before_inactives_dst_safeties projected_before_inactives_dst_blocked_kicks "
        "projected_before_inactives_dst_two_point_returns projected_before_inactives_dst_points_allowed "
        "projected_before_inactives_dst_points_allowed_standard_deviation "
        "projected_before_inactives_draftkings_dst_points_standard_deviation"
    )
    team_signed_non_null = split_names(
        "projected_team_pass_rate_over_expected projected_team_pass_epa projected_team_rushing_epa_per_carry "
        "projected_qb_out_team_plays_delta projected_qb_out_team_pass_rate_delta "
        "projected_qb_out_team_sack_rate_delta projected_qb_out_team_offense_points_delta "
        "projected_qb_out_team_passing_epa_delta projected_qb_out_team_interception_rate_delta "
        "projected_draftkings_dst_points "
        "projected_before_inactives_team_pass_rate_over_expected projected_before_inactives_team_pass_epa "
        "projected_before_inactives_team_rushing_epa_per_carry "
        "projected_before_inactives_qb_out_team_plays_delta "
        "projected_before_inactives_qb_out_team_pass_rate_delta "
        "projected_before_inactives_qb_out_team_sack_rate_delta "
        "projected_before_inactives_qb_out_team_offense_points_delta "
        "projected_before_inactives_qb_out_team_passing_epa_delta "
        "projected_before_inactives_qb_out_team_interception_rate_delta "
        "projected_before_inactives_draftkings_dst_points"
    )
    t_range = _range_preds(
        (
            *common_non_null,
            "is_designated_home",
            *team_non_neg,
            *team_signed_non_null,
            *dst_q_cols,
            *dst_before_q_cols,
        ),
        team_non_neg,
        dst_q_cols,
        (
            *(f"{hi} < {lo} - 1e-9" for lo, hi in itertools.pairwise(dst_before_q_cols)),
            *(f"{c} > 1.0 + 1e-9" for c in team_prob_cols),
        ),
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
            player_proj,
            player_feat,
            team_proj,
            team_feat,
            availability_weighted=av_w,
            segments=segs,
            holdout_start_season=holdout_start_season,
            holdout_start_week=holdout_start_week,
            max_eval_week=max_eval_week,
        )
        add(name, desc, q, sev)

    add(
        "projections_one_row_per_key",
        "Keys unique & match features 1-to-1 (2018+ & unplayed)",
        f"{key_queries} ORDER BY table_name, issue, game_id, entity_key",
    )

    leakage_found = sorted(
        {
            *(col for col in team_types if col in _FORBIDDEN_LEAKAGE_COLUMNS),
            *(col for col in player_types if col in _FORBIDDEN_LEAKAGE_COLUMNS),
        }
    )
    leak_sql = (
        " UNION ALL ".join(f"SELECT '{c}' AS forbidden_column" for c in leakage_found)
        if leakage_found
        else "SELECT CAST(NULL AS VARCHAR) AS forbidden_column WHERE false"
    )
    add(
        "projections_no_vegas_or_ffopportunity_leakage",
        "Zero Vegas betting line or ffopportunity columns in gold/projections",
        leak_sql,
    )

    player_after_inactive_zero_cols = tuple(
        c for c in player_zero_cols if not c.startswith("projected_before_inactives_")
    )
    q = (
        f"SELECT 'inactive_or_out_nonzero' AS issue, p.game_id, p.team, p.gsis_id, p.projected_plays_offense_probability, p.projected_draftkings_offense_points "
        f"FROM read_parquet('{player_proj}') p JOIN read_parquet('{player_feat}') f USING (game_id, gsis_id) "
        f"WHERE ((NOT f.on_active_roster OR coalesce(f.report_status, '') = 'Out') AND ({' OR '.join(f'p.{c} IS DISTINCT FROM 0.0' for c in player_zero_cols)})) "
        f"OR (coalesce(f.is_gameday_inactive, false) AND ({' OR '.join(f'p.{c} IS DISTINCT FROM 0.0' for c in player_after_inactive_zero_cols)})) "
        f"UNION ALL SELECT 'bye_or_missing_team_game', p.game_id, p.team, p.gsis_id, p.projected_plays_offense_probability, p.projected_draftkings_offense_points "
        f"FROM read_parquet('{player_proj}') p LEFT JOIN read_parquet('{team_feat}') tf USING (game_id, team) WHERE tf.game_id IS NULL ORDER BY issue, game_id, team, gsis_id"
    )
    add("projections_inactive_and_bye_zero", "Inactive/Out/Gameday-inactive players are 0.0; no rows for bye teams", q)

    q = (
        f"SELECT table_name, column_name AS issue, CAST(bad_rows AS VARCHAR) AS detail FROM ({_nonfinite_float_sql('team_game_projections', team_proj, team_types)} "
        f"UNION ALL {_nonfinite_float_sql('player_game_projections', player_proj, player_types)}) WHERE bad_rows > 0 "
        f"UNION ALL SELECT 'player_game_projections', 'invalid_range_or_order', game_id || ':' || gsis_id FROM read_parquet('{player_proj}') WHERE {p_range} "
        f"UNION ALL SELECT 'team_game_projections', 'invalid_range_or_order', game_id || ':' || team FROM read_parquet('{team_proj}') WHERE {t_range} "
        f"UNION ALL SELECT 'team_game_projections', 'opponent_points_mismatch', t.game_id || ':' || t.team FROM read_parquet('{team_proj}') t JOIN read_parquet('{team_proj}') opp ON opp.game_id = t.game_id AND opp.team = t.opponent WHERE abs(t.projected_opponent_points - opp.projected_team_points) > 1e-6 "
        f"UNION ALL SELECT 'team_game_projections', 'before_inactives_opponent_points_mismatch', t.game_id || ':' || t.team FROM read_parquet('{team_proj}') t JOIN read_parquet('{team_proj}') opp ON opp.game_id = t.game_id AND opp.team = t.opponent WHERE abs(t.projected_before_inactives_opponent_points - opp.projected_before_inactives_team_points) > 1e-6 "
        f"UNION ALL SELECT 'team_game_projections', 'team_skill_sum_mismatch', t.game_id || ':' || t.team FROM read_parquet('{team_proj}') t "
        f"LEFT JOIN (SELECT game_id, team, sum(projected_draftkings_offense_points) AS sum_player_pts, sum({_BEFORE_INACTIVES_POINTS}) AS sum_player_before_pts FROM read_parquet('{player_proj}') GROUP BY game_id, team) p USING (game_id, team) "
        f"WHERE t.projected_team_skill_draftkings_points IS NULL OR abs(t.projected_team_skill_draftkings_points - coalesce(p.sum_player_pts, 0.0)) > 1e-6 "
        f"OR t.projected_before_inactives_team_skill_draftkings_points IS NULL OR abs(t.projected_before_inactives_team_skill_draftkings_points - coalesce(p.sum_player_before_pts, 0.0)) > 1e-6 "
        f"ORDER BY table_name, issue, detail"
    )
    add(
        "projections_no_nonfinite_floats_and_valid_ranges",
        "Floats finite, dual timestamps < kickoff, valid bounds, opponent symmetry & team sums",
        q,
    )

    q = f"""
        WITH team_shares AS (
            SELECT game_id, team,
                   sum(CASE WHEN classic_position IN ('RB', 'WR', 'TE') THEN projected_plays_offense_probability ELSE 0.0 END) AS rec_p_sum,
                   sum(CASE WHEN classic_position IN ('RB', 'WR', 'TE') THEN projected_plays_offense_probability * projected_target_share_if_active ELSE 0.0 END) AS tgt_share_sum,
                   sum(projected_plays_offense_probability * projected_carry_share_if_active) AS car_share_sum,
                   sum(projected_plays_offense_probability * projected_pass_attempts_share) AS pass_share_sum,
                   sum(CASE WHEN classic_position != 'QB' THEN projected_pass_attempts_share ELSE 0.0 END) AS non_qb_pass_share_sum,
                   sum(CASE WHEN classic_position = 'QB' THEN projected_plays_offense_probability ELSE 0.0 END) AS qb_p_sum,
                   sum(projected_plays_offense_probability) AS all_p_sum
            FROM read_parquet('{player_proj}')
            GROUP BY game_id, team
        )
        SELECT 'target_share_conservation' AS issue, game_id, team, round(tgt_share_sum, 8) AS measured
        FROM team_shares
        WHERE rec_p_sum >= 1.0 - 1e-6 AND abs(tgt_share_sum - 1.0) > 1e-6
        UNION ALL
        SELECT 'carry_share_conservation', game_id, team, round(car_share_sum, 8)
        FROM team_shares
        WHERE all_p_sum >= 1.0 - 1e-6 AND abs(car_share_sum - 1.0) > 1e-6
        UNION ALL
        SELECT 'pass_attempts_share_conservation', game_id, team, round(pass_share_sum, 8)
        FROM team_shares
        WHERE qb_p_sum > 0.0 AND (abs(pass_share_sum - 1.0) > 1e-6 OR non_qb_pass_share_sum > 1e-9)
        ORDER BY issue, game_id, team"""
    add(
        "projections_share_conservation",
        "Bernoulli conditional target/carry shares & joint QB passer shares conserve 1.0 per team-game",
        q,
    )

    q = f"WITH pos_rates AS (SELECT classic_position, avg(CASE WHEN coalesce(realized_played_offense_snap, false) THEN 1.0 ELSE 0.0 END) AS played_snap_rate FROM read_parquet('{player_feat}') WHERE is_played AND on_active_roster AND coalesce(report_status, '') != 'Out' GROUP BY classic_position) SELECT p.season, p.week, p.classic_position, count(*) AS eligible_players, round(avg(p.projected_plays_offense_probability), 4) AS mean_play_probability, round(max(r.played_snap_rate), 4) AS position_played_snap_rate FROM read_parquet('{player_proj}') p JOIN read_parquet('{player_feat}') f USING (game_id, gsis_id) JOIN pos_rates r ON r.classic_position = p.classic_position WHERE f.on_active_roster AND coalesce(f.report_status, '') != 'Out' AND NOT coalesce(f.is_gameday_inactive, false) AND r.played_snap_rate > 0.05 AND r.played_snap_rate < 0.98 GROUP BY p.season, p.week, p.classic_position HAVING count(*) >= 20 AND (avg(p.projected_plays_offense_probability) < 0.05 OR avg(p.projected_plays_offense_probability) > 0.995) ORDER BY p.season, p.week, p.classic_position"
    add(
        "projections_participation_probability_not_saturated",
        "Mean play probability per (season, week, pos) in [0.05, 0.995]",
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

    cov_fence = _holdout_fence_sql(
        "p",
        holdout_start_season=holdout_start_season,
        holdout_start_week=holdout_start_week,
        max_eval_week=max_eval_week,
    )

    def _coverage_sql(cells: str, min_rows: int) -> str:
        return (
            f"WITH base AS (SELECT p.projected_draftkings_offense_points AS yhat, f.realized_draftkings_offense_points AS y, "
            f"{', '.join(f'p.projected_draftkings_offense_points_{q} AS q{q[1:]}' for q in _QUANTILE_SUFFIXES)} "
            f"FROM read_parquet('{player_proj}') p JOIN read_parquet('{player_feat}') f USING (game_id, gsis_id) "
            f"WHERE f.is_played AND p.season >= {PROJECTION_MIN_SEASON} AND {cov_fence} AND f.on_active_roster AND coalesce(f.report_status, '') != 'Out'), "
            f"unpiv AS (SELECT CASE WHEN yhat < 2 THEN '<2' WHEN yhat < 5 THEN '2-5' WHEN yhat < 10 THEN '5-10' WHEN yhat < 15 THEN '10-15' WHEN yhat < 20 THEN '15-20' ELSE '20+' END AS bucket, q_name, tau, q_val, y "
            f"FROM base CROSS JOIN (VALUES ('p10', 0.10), ('p25', 0.25), ('p50', 0.50), ('p75', 0.75), ('p90', 0.90), ('p95', 0.95)) AS levels(q_name, tau), "
            f"LATERAL (SELECT CASE q_name WHEN 'p10' THEN q10 WHEN 'p25' THEN q25 WHEN 'p50' THEN q50 WHEN 'p75' THEN q75 WHEN 'p90' THEN q90 ELSE q95 END AS q_val) WHERE q_val > 0) "
            f"SELECT bucket, q_name, count(*) AS rows_evaluated, round(avg(CASE WHEN y <= q_val THEN 1.0 ELSE 0.0 END), 4) AS empirical_coverage, round(tau, 2) AS target_coverage "
            f"FROM unpiv WHERE {cells} GROUP BY bucket, q_name, tau HAVING count(*) >= {min_rows} AND abs(avg(CASE WHEN y <= q_val THEN 1.0 ELSE 0.0 END) - tau) > {_QUANTILE_COVERAGE_TOLERANCE} ORDER BY bucket, tau"
        )

    add(
        "projections_quantile_bucket_coverage_gate",
        f"Quantile coverage of every bin and level (>={_MIN_QUANTILE_COVERAGE_ROWS} rows) within +-{_QUANTILE_COVERAGE_TOLERANCE}, but the cells warned of by name",
        _coverage_sql(
            " AND ".join(
                f"NOT (bucket = '{bucket}' AND q_name = '{level}')"
                for bucket, level in _QUANTILE_COVERAGE_CELLS_OUTSIDE_TOLERANCE
            ),
            _MIN_QUANTILE_COVERAGE_ROWS,
        ),
    )
    for bucket, level in _QUANTILE_COVERAGE_CELLS_OUTSIDE_TOLERANCE:
        add(
            f"projections_quantile_coverage_{_QUANTILE_BUCKET_SLUGS[bucket]}_{level}",
            f"Coverage of {level} where the projection is {bucket} points (>={_MIN_NAMED_CELL_COVERAGE_ROWS} rows) within +-{_QUANTILE_COVERAGE_TOLERANCE}",
            _coverage_sql(f"bucket = '{bucket}' AND q_name = '{level}'", _MIN_NAMED_CELL_COVERAGE_ROWS),
            "warn",
        )

    intake_files = (
        sorted(resolved_intake.rglob("*.parquet")) if resolved_intake is not None and resolved_intake.is_dir() else []
    )
    intake_cte = (
        "SELECT CAST(NULL AS VARCHAR) AS game_id, CAST(NULL AS VARCHAR) AS gsis_id, "
        "CAST(NULL AS VARCHAR) AS team, FALSE AS is_ina WHERE false"
    )
    if intake_files:
        intake_cols = set().union(*(pl.read_parquet_schema(p).keys() for p in intake_files))
        if {"season", "week", "game_id", "team", "gsis_id", "game_status", "captured_at_utc"}.issubset(intake_cols):
            intake_list = ", ".join(f"'{sql_path(p)}'" for p in intake_files)
            pub_col = (
                "CAST(published_at_utc AS TIMESTAMPTZ)"
                if "published_at_utc" in intake_cols
                else "CAST(NULL AS TIMESTAMPTZ)"
            )
            unplayed_intake_cap_sql = (
                f"CAST(r.captured_at_utc AS TIMESTAMPTZ) <= to_timestamp({parse_strict_utc(build_as_of_utc).timestamp():.6f})"
                if build_as_of_utc is not None
                else f"((p.projection_as_of_utc >= f.kickoff_utc - INTERVAL {_INACTIVES_KNOWN_MINUTES_BEFORE_KICKOFF} MINUTE) "
                f"OR CAST(r.captured_at_utc AS TIMESTAMPTZ) <= p.projection_as_of_utc)"
            )
            intake_cte = (
                f"SELECT gi.game_id, gi.gsis_id, gi.team, bool_or(gi.is_ina) AS is_ina FROM ("
                f"SELECT trim(CAST(r.game_id AS VARCHAR)) AS game_id, "
                f"trim(CAST(r.gsis_id AS VARCHAR)) AS gsis_id, "
                f"{normalize_franchise_code_sql('r.team')} AS team, "
                f"(upper(trim(CAST(r.game_status AS VARCHAR))) = 'INACTIVE') AS is_ina, "
                f"row_number() OVER (PARTITION BY trim(CAST(r.game_id AS VARCHAR)), trim(CAST(r.gsis_id AS VARCHAR)), {normalize_franchise_code_sql('r.team')} "
                f"ORDER BY CAST(r.captured_at_utc AS TIMESTAMPTZ) DESC NULLS LAST, {pub_col} DESC NULLS LAST, (upper(trim(CAST(r.game_status AS VARCHAR))) = 'INACTIVE') DESC) AS rn "
                f"FROM read_parquet([{intake_list}], union_by_name=true) r "
                f"JOIN read_parquet('{player_proj}') p ON p.game_id = trim(CAST(r.game_id AS VARCHAR)) AND p.gsis_id = trim(CAST(r.gsis_id AS VARCHAR)) AND p.team = {normalize_franchise_code_sql('r.team')} "
                f"JOIN read_parquet('{player_feat}') f ON f.game_id = p.game_id AND f.gsis_id = p.gsis_id "
                f"WHERE CAST(r.season AS INTEGER) = f.season AND CAST(r.week AS INTEGER) = f.week "
                f"AND CAST(r.captured_at_utc AS TIMESTAMPTZ) IS NOT NULL "
                f"AND CAST(r.captured_at_utc AS TIMESTAMPTZ) < f.kickoff_utc "
                f"AND (f.is_played OR {unplayed_intake_cap_sql})"
                f") gi WHERE gi.rn = 1 GROUP BY gi.game_id, gi.gsis_id, gi.team"
            )

    roster_cte = (
        "SELECT CAST(NULL AS VARCHAR) AS game_id, CAST(NULL AS VARCHAR) AS gsis_id, "
        "CAST(NULL AS VARCHAR) AS team, FALSE AS is_ina WHERE false"
    )
    if resolved_roster is not None and resolved_roster.is_file():
        roster_cols = set(pl.read_parquet_schema(resolved_roster))
        if {"game_id", "gsis_id", "team", "active_status", "kickoff_utc"}.issubset(roster_cols):
            roster_sql_path = sql_path(resolved_roster)
            roster_cte = (
                f"WITH game_meta AS (SELECT DISTINCT game_id, kickoff_utc, is_played FROM read_parquet('{player_feat}')), "
                f"ros_grouped AS ("
                f"SELECT gm.game_id AS game_id, "
                f"trim(CAST(r.gsis_id AS VARCHAR)) AS gsis_id, "
                f"{normalize_franchise_code_sql('r.team')} AS team, "
                f"bool_or(r.active_status = 'Active') AS pg_act, "
                f"bool_or(r.active_status = 'Inactive') AS pg_ina "
                f"FROM read_parquet('{roster_sql_path}') r "
                f"JOIN game_meta gm ON gm.game_id = trim(CAST(r.game_id AS VARCHAR)) "
                f"JOIN (SELECT game_id, max(projection_as_of_utc) AS max_as_of FROM read_parquet('{player_proj}') GROUP BY game_id) p_gm ON p_gm.game_id = gm.game_id "
                f"WHERE CAST(r.kickoff_utc AS TIMESTAMPTZ) = gm.kickoff_utc "
                f"AND (gm.is_played OR gm.kickoff_utc - INTERVAL {_INACTIVES_KNOWN_MINUTES_BEFORE_KICKOFF} MINUTE <= p_gm.max_as_of) "
                f"GROUP BY gm.game_id, trim(CAST(r.gsis_id AS VARCHAR)), {normalize_franchise_code_sql('r.team')}), "
                f"ros_counts AS (SELECT game_id, sum(CASE WHEN pg_act THEN 1 ELSE 0 END) AS act_cnt, sum(CASE WHEN pg_ina THEN 1 ELSE 0 END) AS ina_cnt FROM ros_grouped GROUP BY game_id) "
                f"SELECT rg.game_id, rg.gsis_id, rg.team, "
                f"(rg.pg_ina AND NOT (((rc.act_cnt > {_ROSTER_MAX_EXPECTED_ACTIVE}) OR (rc.act_cnt < {_ROSTER_MIN_EXPECTED_ACTIVE_FOR_HIGH_INACTIVE} AND rc.ina_cnt > {_ROSTER_MAX_EXPECTED_INACTIVE})) AND coalesce(f.report_status, '') = 'Questionable')) AS is_ina "
                f"FROM ros_grouped rg JOIN ros_counts rc USING (game_id) JOIN read_parquet('{player_feat}') f ON f.game_id = rg.game_id AND f.gsis_id = rg.gsis_id AND f.team = rg.team WHERE rg.pg_ina"
            )

    differs = f"p.{_BEFORE_INACTIVES_POINTS} IS DISTINCT FROM p.projected_draftkings_offense_points"
    stamped_early = (
        f"p.projection_as_of_utc < p.kickoff_utc - INTERVAL {_INACTIVES_KNOWN_MINUTES_BEFORE_KICKOFF} MINUTE"
    )
    stamped_not_lock = (
        f"p.projection_as_of_utc != p.kickoff_utc - INTERVAL {_INACTIVES_KNOWN_MINUTES_BEFORE_KICKOFF} MINUTE"
    )
    q = (
        f"WITH pf_ina AS (SELECT game_id, gsis_id, team, coalesce(is_gameday_inactive, false) AS is_ina FROM read_parquet('{player_feat}')), "
        f"intake_ina AS ({intake_cte}), "
        f"roster_ina AS ({roster_cte}), "
        f"covered_games AS (SELECT game_id FROM pf_ina WHERE is_ina UNION SELECT game_id FROM intake_ina), "
        f"eff_ina AS ("
        f"SELECT pf.game_id, pf.gsis_id, pf.team, "
        f"(pf.is_ina OR coalesce(ii.is_ina, false) OR (pf.game_id NOT IN (SELECT game_id FROM covered_games) AND coalesce(ri.is_ina, false))) AS is_eff_inactive "
        f"FROM pf_ina pf "
        f"LEFT JOIN intake_ina ii ON ii.game_id = pf.game_id AND ii.gsis_id = pf.gsis_id AND ii.team = pf.team "
        f"LEFT JOIN roster_ina ri ON ri.game_id = pf.game_id AND ri.gsis_id = pf.gsis_id AND ri.team = pf.team"
        f"), "
        f"team_inactives AS (SELECT game_id, team, bool_or(is_eff_inactive) AS has_inactive FROM eff_ina GROUP BY game_id, team) "
        f"SELECT 'as_of_earlier_than_the_roster_flags_it_used' AS issue, 'player_game_projections' AS table_name, p.game_id || ':' || p.gsis_id AS detail "
        f"FROM read_parquet('{player_proj}') p JOIN read_parquet('{player_feat}') f USING (game_id, gsis_id) WHERE f.is_played AND ({differs}) AND {stamped_early} "
        f"UNION ALL SELECT 'row_moved_without_gameday_inactive', 'player_game_projections', p.game_id || ':' || p.gsis_id "
        f"FROM read_parquet('{player_proj}') p JOIN team_inactives ti USING (game_id, team) WHERE NOT ti.has_inactive AND ({differs}) "
        f"UNION ALL SELECT 'gameday_inactive_wrong_stamp_or_nonzero', 'player_game_projections', p.game_id || ':' || p.gsis_id "
        f"FROM read_parquet('{player_proj}') p JOIN read_parquet('{player_feat}') f USING (game_id, gsis_id) JOIN eff_ina ei USING (game_id, gsis_id) "
        f"WHERE ei.is_eff_inactive AND f.on_active_roster AND coalesce(f.report_status, '') != 'Out' AND ({stamped_not_lock} OR p.projected_draftkings_offense_points IS DISTINCT FROM 0.0) "
        f"UNION ALL SELECT 'starter_inactive_did_not_diverge', 'player_game_projections', p.game_id || ':' || p.gsis_id "
        f"FROM read_parquet('{player_proj}') p JOIN read_parquet('{player_feat}') f USING (game_id, gsis_id) JOIN eff_ina ei USING (game_id, gsis_id) "
        f"WHERE ei.is_eff_inactive AND f.is_listed_starter AND f.on_active_roster AND coalesce(f.report_status, '') != 'Out' "
        f"AND p.{_BEFORE_INACTIVES_POINTS} > 0.0 AND NOT ({differs}) "
        "ORDER BY issue, table_name, detail"
    )
    add(
        "projections_roster_flags_used_only_at_their_lock",
        f"Rows moved by game-day inactives belong to teams with gameday inactives and stamp at {_INACTIVES_KNOWN_MINUTES_BEFORE_KICKOFF} minutes before kickoff",
        q,
    )

    q = f"SELECT p.season, p.week, count(*) AS unplayed_rows, count_if(p.has_final_injury_report) AS rows_with_final_injury_report, count_if(p.report_status IS NOT NULL) AS rows_with_report_status FROM read_parquet('{player_proj}') p JOIN read_parquet('{player_feat}') f USING (game_id, gsis_id) WHERE NOT f.is_played GROUP BY p.season, p.week HAVING count(*) > 0 AND count_if(p.report_status IS NOT NULL) = 0 ORDER BY p.season, p.week"
    add("projections_unplayed_missing_injury_report", "Unplayed rows carry at least one report_status", q, "warn")
    return checks


def projections_was_built_by_this_code(projections_state: ProjectionsState) -> bool:
    return (
        projections_state.code_sha256 == hash_projections_code()
        and projections_state.draftkings_sha256 == compute_file_sha256(DEFAULT_DRAFTKINGS_PATH)
    )


def _collect_projections_extra_inputs(lake: LakeStore) -> dict[str, str]:
    paths: list[Path] = []
    for filename in ("dfs_pregame_roster.parquet", "dfs_slate.parquet"):
        p = lake.silver_dfs_dir / filename
        if p.is_file():
            paths.append(p)
    inactives_dir = lake.bronze_dir / "intake" / "gameday_inactives"
    if inactives_dir.is_dir():
        paths.extend(p for p in sorted(inactives_dir.rglob("*.parquet")) if p.is_file())
    if not paths:
        return {}
    digests = hash_files_sha256(paths, lake_root=lake.root_dir)
    return {lake.relative_posix_path(p): digests[p] for p in paths}


def list_changed_projections_extra_inputs(
    lake: LakeStore, projections_state: ProjectionsState | None = None
) -> list[str]:
    """Optional `silver/dfs` inputs for `gold/projections` whose disk SHA-256 differs from `projections_state.extra_inputs`."""
    state = lake.load_layer_state("projections") if projections_state is None else projections_state
    return list_changed_extra_inputs(
        lake, {} if state is None else state.extra_inputs, _collect_projections_extra_inputs(lake)
    )


def _features_input_is_damaged(lake: LakeStore, after_recovery: bool) -> bool:
    return find_features_damage(lake, after_recovery=after_recovery) is not None


PROJECTIONS_LAYER_SPEC = layer.LayerSpec(
    layer_key="projections",
    table_heading="projection table",
    table_keys={s.name: s.key_columns for s in PROJECTION_TABLE_SPECS},
    code_sha256_fn=hash_projections_code,
    was_built_by_this_code_fn=lambda s: (
        s.code_sha256 == hash_projections_code() and s.draftkings_sha256 == compute_file_sha256(DEFAULT_DRAFTKINGS_PATH)
    ),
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


def _accuracy_with_and_before_inactives(
    connection: duckdb.DuckDBPyConnection,
    projections_dir: Path,
    features_dir: Path,
    *,
    holdout_start_season: int = DEFAULT_HOLDOUT_START_SEASON,
    holdout_start_week: int | None = DEFAULT_HOLDOUT_START_WEEK,
    max_eval_week: int | None = None,
) -> CheckOutcome:
    name = "projections_before_inactives_accuracy_summary"
    realized = "f.realized_draftkings_offense_points"
    fence = _holdout_fence_sql(
        "p",
        holdout_start_season=holdout_start_season,
        holdout_start_week=holdout_start_week,
        max_eval_week=max_eval_week,
    )
    sql = f"""
        WITH scored AS (
            SELECT p.season, abs(p.projected_draftkings_offense_points - {realized}) AS abs_err,
                   abs(p.{_BEFORE_INACTIVES_POINTS} - {realized}) AS before_abs_err,
                   (p.projected_draftkings_offense_points >= 8.0 OR p.{_BEFORE_INACTIVES_POINTS} >= 8.0) AS is_relevant,
                   p.projected_draftkings_offense_points IS DISTINCT FROM p.{_BEFORE_INACTIVES_POINTS} AS is_moved
            FROM read_parquet('{sql_path(projections_dir / "player_game_projections.parquet")}') p
            JOIN read_parquet('{sql_path(features_dir / "player_game_features.parquet")}') f USING (game_id, gsis_id)
            WHERE f.is_played AND p.season >= {PROJECTION_MIN_SEASON} AND {fence} AND {realized} IS NOT NULL
        )
        SELECT segment, count(*) AS rows_evaluated, round(avg(abs_err), 4) AS projection_mean_absolute_error,
               round(avg(before_abs_err), 4) AS before_inactives_mean_absolute_error
        FROM (
            SELECT 'ALL_SKILL' AS segment, 0 AS segment_order, * FROM scored
            UNION ALL SELECT 'RELEVANT_SKILL', 1, * FROM scored WHERE is_relevant
            UNION ALL SELECT 'MOVED_BY_ROSTER_FLAGS', 2, * FROM scored WHERE is_moved
            UNION ALL SELECT 'LATEST_SEASON_ALL', 3, * FROM scored WHERE season = (SELECT max(season) FROM scored)
        )
        GROUP BY segment, segment_order ORDER BY segment_order"""
    try:
        relation = connection.sql(sql)
        rows, columns = relation.fetchall(), list(relation.columns)
    except duckdb.Error as error:
        return CheckOutcome(name, "warn", "Walk-forward accuracy of both projections", 0, [], [], str(error))
    description = "Walk-forward MAE on played rows, with the game-day roster flags and before them: " + (
        "; ".join(f"{segment} (n={n}) {with_flags} and {before}" for segment, n, with_flags, before in rows)
        or "no played rows"
    )
    return CheckOutcome(name, "warn", description, 0, columns, rows)


def _vendor_comparison_outcomes(
    lake: LakeStore,
    projections_dir: Path,
    *,
    holdout_start_season: int = DEFAULT_HOLDOUT_START_SEASON,
    holdout_start_week: int | None = DEFAULT_HOLDOUT_START_WEEK,
    max_eval_week: int | None = None,
) -> list[CheckOutcome]:
    name = "projections_vendor_comparison"
    if not (lake.silver_dfs_dir / "dfs_vendor_projection.parquet").is_file():
        return []
    try:
        reports = [
            (
                column,
                compare_lake_vs_vendor_projections(
                    lake,
                    projections_dir=projections_dir,
                    before_inactives=before,
                    holdout_start_season=holdout_start_season,
                    holdout_start_week=holdout_start_week,
                    max_eval_week=max_eval_week,
                ),
            )
            for column, before in (("projected_draftkings_offense_points", False), (_BEFORE_INACTIVES_POINTS, True))
        ]
    except (ValueError, duckdb.Error) as error:
        return [CheckOutcome(name, "warn", f"Lake and vendor projections could not be compared: {error}", 1, [], [])]
    columns = split_names(
        "skill_projection_column segment matched_rows lake_mean_absolute_error vendor_mean_absolute_error "
        "mean_absolute_error_delta mean_absolute_error_delta_standard_error"
    )
    rows = [
        (
            column,
            row.segment,
            row.matched_rows,
            round(row.lake_mean_absolute_error, 4),
            round(row.vendor_mean_absolute_error, 4),
            round(row.mean_absolute_error_delta, 4),
            round(row.mean_absolute_error_delta_standard_error, 4),
        )
        for column, report in reports
        for row in (report.overall, *report.by_position)
    ]
    (_, with_flags), (_, before) = ((column, report.overall) for column, report in reports)
    description = (
        f"Lake MAE against the vendor's at slate lock on {with_flags.matched_rows} matched played rows: "
        f"{with_flags.lake_mean_absolute_error:.3f} against {with_flags.vendor_mean_absolute_error:.3f} "
        f"(difference {with_flags.mean_absolute_error_delta:+.3f}, standard error "
        f"{with_flags.mean_absolute_error_delta_standard_error:.3f}); before inactives "
        f"{before.lake_mean_absolute_error:.3f} (difference {before.mean_absolute_error_delta:+.3f}, standard error "
        f"{before.mean_absolute_error_delta_standard_error:.3f})"
    )
    return [CheckOutcome(name, "warn", description, sum(1 for row in rows if row[5] > 0.0), columns, rows)]


def build_projection_tables(
    lake: LakeStore,
    *,
    dry_run: bool = False,
    model_runner: ProjectionModelRunner = run_walk_forward_projection_model,
    model_id: str = MODEL_ID,
    budget: ExecutionBudget | None = None,
    config: ProjectionResearchConfig | None = None,
    holdout_start_season: int = DEFAULT_HOLDOUT_START_SEASON,
    holdout_start_week: int | None = DEFAULT_HOLDOUT_START_WEEK,
    max_eval_week: int | None = None,
) -> layer.LayerBuildSummary:
    """Build DraftKings Classic projection tables into staging, run checks, and publish atomically unless `dry_run`."""
    resolved_budget = resolve_execution_budget(budget)
    resolved_config = ProjectionResearchConfig() if config is None else config
    config_sha = resolved_config.sha256()
    lgb_ver, xgb_ver = lightgbm.__version__, xgboost.__version__
    build_started, started_at = time.monotonic(), utc_now().replace(microsecond=0)
    run_id = f"proj_{started_at:%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:4]}"
    run_staging_dir = lake.staging_dir / run_id
    staged_projections_dir = run_staging_dir / "gold_projections"

    with use_execution_budget(resolved_budget), lake.acquire_lock("gold_projections"):
        if not dry_run:
            recover_interrupted_layer_publish(lake, "projections")
        if (features_damage := find_features_damage(lake)) is not None:
            raise ProjectionsBuildFailed(
                [
                    f"data/gold/features needs repair before building projections ({features_damage}); run gold build features"
                ]
            )
        features_state = lake.load_layer_state("features")
        if features_state is None:
            raise ProjectionsBuildFailed(
                [
                    "data/gold/features has not been built yet (manifest/features_state.json is missing); run gold build features"
                ]
            )
        published_state = lake.load_layer_state("projections") if find_projections_damage(lake) is None else None
        shutil.rmtree(run_staging_dir, ignore_errors=True)
        try:
            features_inputs, extra_inputs = _hash_features_inputs(lake), _collect_projections_extra_inputs(lake)
            dk_sha, code_sha = compute_file_sha256(DEFAULT_DRAFTKINGS_PATH), hash_projections_code()
            projection_run_id = _deterministic_projection_run_id(
                model_id,
                features_inputs,
                dk_sha,
                code_sha,
                extra_inputs,
                config_sha256=config_sha,
                lightgbm_version=lgb_ver,
                xgboost_version=xgb_ver,
            )
            rebuilt_same = published_state is not None and (
                published_state.features_inputs,
                published_state.extra_inputs,
                published_state.code_sha256,
                published_state.draftkings_sha256,
                published_state.model_id,
                published_state.numpy_version,
                published_state.lightgbm_version,
                published_state.xgboost_version,
                published_state.config_sha256,
            ) == (
                features_inputs,
                extra_inputs,
                code_sha,
                dk_sha,
                model_id,
                np.__version__,
                lgb_ver,
                xgb_ver,
                config_sha,
            )
            live_as_of_utc = (
                datetime.fromisoformat(published_state.built_at)
                if rebuilt_same and published_state is not None
                else started_at
            )
            try:
                row_counts = (
                    run_walk_forward_projection_model(
                        lake.gold_features_dir,
                        staged_projections_dir,
                        projection_run_id,
                        model_id,
                        live_as_of_utc=live_as_of_utc,
                        pregame_roster_path=lake.silver_dfs_dir / "dfs_pregame_roster.parquet",
                        slate_path=lake.silver_dfs_dir / "dfs_slate.parquet",
                        gameday_inactives_dir=lake.bronze_dir / "intake" / "gameday_inactives",
                        budget=resolved_budget,
                        config=resolved_config,
                    )
                    if model_runner is run_walk_forward_projection_model
                    else model_runner(lake.gold_features_dir, staged_projections_dir, projection_run_id, model_id)
                )
            except (KeyError, ValueError, OSError, pl.exceptions.PolarsError) as error:
                raise ProjectionsBuildFailed([f"projection model failed: {error}"]) from error

            connection = open_utc_duckdb(resolved_budget)
            try:
                prior_outcomes = [
                    _accuracy_with_and_before_inactives(
                        connection,
                        staged_projections_dir,
                        lake.gold_features_dir,
                        holdout_start_season=holdout_start_season,
                        holdout_start_week=holdout_start_week,
                        max_eval_week=max_eval_week,
                    ),
                    *_vendor_comparison_outcomes(
                        lake,
                        staged_projections_dir,
                        holdout_start_season=holdout_start_season,
                        holdout_start_week=holdout_start_week,
                        max_eval_week=max_eval_week,
                    ),
                ]
                for outcome in prior_outcomes:
                    logger.info("%s: %s", outcome.name, outcome.description)
                projection_checks = build_projection_validation_checks(
                    staged_projections_dir,
                    lake.gold_features_dir,
                    connection,
                    holdout_start_season=holdout_start_season,
                    holdout_start_week=holdout_start_week,
                    max_eval_week=max_eval_week,
                    pregame_roster_path=lake.silver_dfs_dir / "dfs_pregame_roster.parquet",
                    gameday_inactives_dir=lake.bronze_dir / "intake" / "gameday_inactives",
                    build_as_of_utc=live_as_of_utc,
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
                    lightgbm_version=lgb_ver,
                    xgboost_version=xgb_ver,
                    config_sha256=config_sha,
                ),
                prior_outcomes=prior_outcomes,
                float_tolerance=0.0 if rebuilt_same else SAME_FLOAT_TOLERANCE,
                determinism_error_prefix=(
                    "the published projection tables were built from the same feature files with the same code, DraftKings rules, config and solver versions, so a rebuild must change nothing, but"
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
        build_checks=lambda conn, state: build_projection_validation_checks(
            lake.gold_projections_dir,
            lake.gold_features_dir,
            conn,
            build_as_of_utc=parse_strict_utc(state.built_at) if isinstance(state, ProjectionsState) else None,
        ),
        format_check_errors=True,
    )
