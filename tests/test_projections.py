"""Walk-forward DraftKings Classic projection tables: determinism, point-in-time isolation, adversarial fault
injection, vocabulary compliance, CLI lifecycle, and frozen snapshots."""

from __future__ import annotations

import ast
import itertools
import json
import shutil
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import lightgbm as lgb
import numpy as np
import polars as pl
import polars.testing as pl_testing
import pytest
import xgboost as xgb
from conftest import CliResult, LeagueBuild, relative_checksums_under, shared_fixture_dir
from pydantic import ValidationError

import nfl_lake
from nfl_lake.gold.projections.builder import (
    MODEL_ID,
    PROJECTION_MIN_SEASON,
    PROJECTION_TABLE_SPECS,
    PROJECTIONS_LAYER_SPEC,
    ProjectionsBuildFailed,
    build_projection_tables,
    build_research_projections,
    run_walk_forward_projection_model,
    verify_projection_tables,
)
from nfl_lake.gold.projections.comparison import (
    compare_lake_vs_vendor_projections,
    format_vendor_comparison_report,
)
from nfl_lake.gold.projections.config import ProjectionResearchConfig
from nfl_lake.platform import layer
from nfl_lake.platform.query import connect_lake, run_read_only_query
from nfl_lake.platform.sql import ExecutionBudget
from nfl_lake.platform.store import (
    CoreTableRecord,
    DfsSilverState,
    LakeStore,
    ProjectionsState,
    compute_file_sha256,
    create_snapshot,
    recover_interrupted_layer_publish,
)
from nfl_lake.platform.vocabulary import audit_lake_vocabulary
from nfl_lake.silver.dfs import hash_silver_dfs_code

PROJECTION_TABLE_NAMES = tuple(spec.name for spec in PROJECTION_TABLE_SPECS)


@pytest.fixture(scope="module")
def baseline_projections_lake(
    league_build: LeagueBuild, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[LakeStore]:
    def _build(root: Path) -> dict[str, object]:
        lake = league_build.copy_to(root).lake
        summary = build_projection_tables(lake)
        assert summary.published and summary.check_report.passed
        return {"checksums": relative_checksums_under(lake.root_dir)}

    root, metadata = shared_fixture_dir(tmp_path_factory, "baseline_projections_lake", _build)
    lake = LakeStore(root / "lake")
    yield lake
    assert relative_checksums_under(lake.root_dir) == metadata["checksums"], "a test mutated baseline_projections_lake"


def _copy_lake(source: LakeStore, dest_dir: Path) -> LakeStore:
    dest_root = dest_dir / "lake"
    shutil.copytree(source.root_dir, dest_root)
    return LakeStore(dest_root)


def _failed_check_names(error: ProjectionsBuildFailed) -> set[str]:
    assert error.report is not None
    return {outcome.name for outcome in error.report.errors}


def _resave_features_state(lake) -> None:
    feat_state = lake.load_layer_state("features")
    assert feat_state is not None
    updated_tables = dict(feat_state.tables)
    for name in ("team_game_features", "player_game_features"):
        path = lake.features_dir / f"{name}.parquet"
        rel = lake.relative_posix_path(path)
        updated_tables[name] = feat_state.tables[name].model_copy(
            update={"files": {rel: compute_file_sha256(path)}, "rows": len(pl.read_parquet(path))}
        )
    lake.save_layer_state("features", feat_state.model_copy(update={"tables": updated_tables}))


def _edit_features(lake, edit_team=None, edit_player=None) -> None:
    for name, fn in (("team_game_features", edit_team), ("player_game_features", edit_player)):
        if fn is not None:
            path = lake.features_dir / f"{name}.parquet"
            fn(pl.read_parquet(path)).write_parquet(path)
    _resave_features_state(lake)


def _mark_one_player_out(lake) -> None:
    def _edit(pf: pl.DataFrame) -> pl.DataFrame:
        row = pf.filter(pl.col("season") >= PROJECTION_MIN_SEASON).head(1)
        return pf.with_columns(
            pl.when((pl.col("game_id") == str(row["game_id"][0])) & (pl.col("gsis_id") == str(row["gsis_id"][0])))
            .then(pl.lit("Out"))
            .otherwise(pl.col("report_status"))
            .alias("report_status")
        )

    _edit_features(lake, edit_player=_edit)


def _copy_baseline_projections_runner(baseline_projections_lake: LakeStore):
    def runner(features_dir: Path, staged_dir: Path, projection_run_id: str, model_id: str) -> dict[str, int]:
        staged_dir.mkdir(parents=True, exist_ok=True)
        counts: dict[str, int] = {}
        for name, feat_name, keys in (
            ("team_game_projections", "team_game_features", ["game_id", "team"]),
            ("player_game_projections", "player_game_features", ["game_id", "gsis_id"]),
        ):
            feat_keys = pl.read_parquet(features_dir / f"{feat_name}.parquet").select(keys)
            frame = (
                pl.read_parquet(baseline_projections_lake.gold_projections_dir / f"{name}.parquet")
                .join(feat_keys, on=keys, how="semi")
                .with_columns(pl.lit(projection_run_id).alias("projection_run_id"), pl.lit(model_id).alias("model_id"))
            )
            frame.write_parquet(staged_dir / f"{name}.parquet")
            counts[name] = len(frame)
        return counts

    return runner


def _run_expecting_failure(lake, mutate_staged, *, base_runner=run_walk_forward_projection_model) -> set[str]:
    def runner(features_dir: Path, staged_dir: Path, projection_run_id: str, model_id: str) -> dict[str, int]:
        counts = base_runner(features_dir, staged_dir, projection_run_id, model_id)
        return mutate_staged(features_dir, staged_dir, counts)

    with pytest.raises(ProjectionsBuildFailed) as exc_info:
        build_projection_tables(lake, model_runner=runner)
    assert not lake.projections_dir.exists()
    return _failed_check_names(exc_info.value)


@pytest.mark.slow
def test_build_projections_dry_run_publish_determinism_and_vocabulary(league_build: LeagueBuild, tmp_path: Path):
    copy = league_build.copy_to(tmp_path)
    lake = copy.lake

    dry_summary = build_projection_tables(lake, dry_run=True)
    assert not dry_summary.published
    assert dry_summary.check_report.passed
    assert not lake.projections_dir.exists()
    assert not (lake.manifest_dir / "projections_state.json").exists()

    summary = build_projection_tables(lake)
    assert summary.published
    assert summary.check_report.passed
    assert set(summary.table_rows) == set(PROJECTION_TABLE_NAMES)
    assert lake.projections_dir.is_dir()
    assert not list(lake.staging_dir.iterdir())
    assert not lake.gold_projections_backup_dir.exists()

    state = lake.load_layer_state("projections")
    assert state is not None
    assert state.run_id == summary.run_id
    assert state.model_id == MODEL_ID
    assert state.features_run_id == league_build.features.run_id
    assert layer.layer_needs_rebuild(lake, PROJECTIONS_LAYER_SPEC) is None
    assert layer.find_layer_damage(lake, PROJECTIONS_LAYER_SPEC) is None

    quality = lake.load_layer_report("projections")
    assert quality is not None
    assert quality.run_id == summary.run_id

    first_hashes = {
        name: compute_file_sha256(lake.projections_dir / f"{name}.parquet") for name in PROJECTION_TABLE_NAMES
    }

    rebuild_summary = build_projection_tables(lake)
    assert rebuild_summary.published
    assert rebuild_summary.table_changes
    assert all(change.unchanged for change in rebuild_summary.table_changes.values())
    second_hashes = {
        name: compute_file_sha256(lake.projections_dir / f"{name}.parquet") for name in PROJECTION_TABLE_NAMES
    }
    assert second_hashes == first_hashes

    player_proj = pl.read_parquet(lake.projections_dir / "player_game_projections.parquet")
    player_feat = pl.read_parquet(lake.features_dir / "player_game_features.parquet").filter(
        (pl.col("season") >= PROJECTION_MIN_SEASON) | (~pl.col("is_played"))
    )
    assert len(player_proj) == len(player_feat)

    out_or_inactive = player_proj.filter((~pl.col("on_active_roster")) | (pl.col("report_status") == "Out"))
    for col in (
        "projected_plays_offense_probability",
        "projected_draftkings_offense_points_if_plays",
        "projected_draftkings_offense_points",
        "projected_draftkings_offense_points_p10",
        "projected_draftkings_offense_points_p25",
        "projected_draftkings_offense_points_p50",
        "projected_draftkings_offense_points_p75",
        "projected_draftkings_offense_points_p90",
        "projected_draftkings_offense_points_p95",
        "projected_draftkings_offense_points_standard_deviation",
    ):
        assert out_or_inactive.is_empty() or out_or_inactive[col].abs().max() == 0.0

    unplayed_rows = player_proj.join(
        player_feat.filter(~pl.col("is_played")).select(["game_id", "gsis_id"]),
        on=["game_id", "gsis_id"],
        how="inner",
    )
    assert len(unplayed_rows) > 0
    assert unplayed_rows.filter(pl.col("projected_draftkings_offense_points") > 0.0).height > 0

    vocab_report = audit_lake_vocabulary(lake.root_dir, schemas=("gold",))
    assert vocab_report.passed
    assert vocab_report.findings == ()
    assert vocab_report.unexpected == ()
    assert vocab_report.baseline == ()
    assert vocab_report.stale_baseline == ()


_ROSTER_SCHEMA = {
    "game_id": pl.String,
    "gsis_id": pl.String,
    "team": pl.String,
    "active_status": pl.String,
    "is_starter": pl.Boolean,
    "kickoff_utc": pl.Datetime("us", "UTC"),
    "slate_start_time_utc": pl.Datetime("us", "UTC"),
    "known_at_main_lock": pl.Boolean,
}


def _roster_row(feature_row: dict, *, known_at_main_lock: bool = True) -> dict:
    kickoff = feature_row["kickoff_utc"]
    slate_start_of_a_late_game = kickoff - timedelta(hours=3)
    return {
        "game_id": feature_row["game_id"],
        "gsis_id": feature_row["gsis_id"],
        "team": feature_row["team"],
        "active_status": "Inactive",
        "is_starter": False,
        "kickoff_utc": kickoff,
        "slate_start_time_utc": kickoff if known_at_main_lock else slate_start_of_a_late_game,
        "known_at_main_lock": known_at_main_lock,
    }


def _write_roster(lake: LakeStore, rows: list[dict]) -> Path:
    roster_path = lake.silver_dfs_dir / "dfs_pregame_roster.parquet"
    roster_path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(rows, schema=_ROSTER_SCHEMA).write_parquet(roster_path)
    return roster_path


def _eligible_rows_of_last_played_week(player_features: pl.DataFrame) -> pl.DataFrame:
    played = player_features.filter(pl.col("is_played"))
    last = played.sort(["season", "week"]).tail(1)
    return played.filter(
        (pl.col("season") == last["season"][0])
        & (pl.col("week") == last["week"][0])
        & pl.col("on_active_roster")
        & (pl.col("report_status").fill_null("") != "Out")
    ).sort(["kickoff_utc", "game_id", "gsis_id"])


_FIXED_AS_OF = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)


def _run_model(features_dir: Path, out_dir: Path, roster_path: Path | None = None) -> dict[str, pl.DataFrame]:
    run_walk_forward_projection_model(
        features_dir, out_dir, "run_fixed", live_as_of_utc=_FIXED_AS_OF, pregame_roster_path=roster_path
    )
    return {name: pl.read_parquet(out_dir / f"{name}.parquet") for name in PROJECTION_TABLE_NAMES}


def _rows_that_differ(first: dict[str, pl.DataFrame], second: dict[str, pl.DataFrame], rows: pl.Expr) -> int:
    differing = 0
    for name in PROJECTION_TABLE_NAMES:
        left, right = first[name].filter(rows), second[name].filter(rows)
        assert left.height == right.height
        differing += pl.concat([left, right]).unique().height - left.height
    return differing


def _features_with_one_games_results_changed(
    features_dir: Path, dest_dir: Path, game_id: str, *, leak_results_into_a_feature: bool
) -> Path:
    dest_dir.mkdir(parents=True)
    in_game = pl.col("game_id") == game_id
    team = pl.read_parquet(features_dir / "team_game_features.parquet").with_columns(
        pl.when(in_game)
        .then(pl.col("realized_dst_sacks").fill_null(0.0) + 9.0)
        .otherwise(pl.col("realized_dst_sacks"))
        .alias("realized_dst_sacks"),
        pl.when(in_game)
        .then(pl.col("realized_draftkings_dst_points") + 9.0)
        .otherwise(pl.col("realized_draftkings_dst_points"))
        .alias("realized_draftkings_dst_points"),
    )
    player = pl.read_parquet(features_dir / "player_game_features.parquet").with_columns(
        pl.when(in_game)
        .then(pl.col("realized_receiving_yards").fill_null(0.0) + 250.0)
        .otherwise(pl.col("realized_receiving_yards"))
        .alias("realized_receiving_yards"),
        pl.when(in_game)
        .then(pl.col("realized_passing_yards").fill_null(0.0) + 625.0)
        .otherwise(pl.col("realized_passing_yards"))
        .alias("realized_passing_yards"),
        pl.when(in_game)
        .then(pl.col("realized_draftkings_offense_points") + 25.0)
        .otherwise(pl.col("realized_draftkings_offense_points"))
        .alias("realized_draftkings_offense_points"),
        pl.when(in_game)
        .then(~pl.col("realized_played_offense_snap"))
        .otherwise(pl.col("realized_played_offense_snap"))
        .alias("realized_played_offense_snap"),
    )
    if leak_results_into_a_feature:
        player = player.with_columns(
            pl.col("realized_draftkings_offense_points").fill_null(0.0).alias("draftkings_offense_points_ewma")
        )
    team.write_parquet(dest_dir / "team_game_features.parquet")
    player.write_parquet(dest_dir / "player_game_features.parquet")
    return dest_dir


def _a_game_in_the_middle_of_the_projected_seasons(features_dir: Path) -> dict:
    played = (
        pl.read_parquet(features_dir / "team_game_features.parquet")
        .filter(pl.col("is_played") & (pl.col("season") >= PROJECTION_MIN_SEASON))
        .sort(["kickoff_utc", "game_id"])
    )
    return played.row(played.height // 2, named=True)


@pytest.mark.slow
def test_a_games_results_and_roster_flags_change_no_projection_of_that_game_or_an_earlier_one(
    league_build: LeagueBuild, tmp_path: Path
):
    features_dir = league_build.lake.features_dir
    game = _a_game_in_the_middle_of_the_projected_seasons(features_dir)
    at_or_before, after = pl.col("kickoff_utc") <= game["kickoff_utc"], pl.col("kickoff_utc") > game["kickoff_utc"]

    built = _run_model(features_dir, tmp_path / "built")
    changed_features = _features_with_one_games_results_changed(
        features_dir, tmp_path / "changed_features", game["game_id"], leak_results_into_a_feature=False
    )
    with_other_results = _run_model(changed_features, tmp_path / "other_results")
    assert _rows_that_differ(built, with_other_results, at_or_before) == 0
    assert _rows_that_differ(built, with_other_results, after) > 0

    target = (
        pl.read_parquet(features_dir / "player_game_features.parquet")
        .filter(
            (pl.col("game_id") == game["game_id"])
            & pl.col("on_active_roster")
            & (pl.col("report_status").fill_null("") != "Out")
        )
        .sort(["team", "gsis_id"])
        .row(0, named=True)
    )
    inactive_feat_dir = tmp_path / "inactive_features"
    inactive_feat_dir.mkdir()
    pl.read_parquet(features_dir / "team_game_features.parquet").write_parquet(
        inactive_feat_dir / "team_game_features.parquet"
    )
    pl.read_parquet(features_dir / "player_game_features.parquet").with_columns(
        pl.when((pl.col("game_id") == target["game_id"]) & (pl.col("gsis_id") == target["gsis_id"]))
        .then(pl.lit(True))
        .otherwise(pl.col("is_gameday_inactive"))
        .alias("is_gameday_inactive")
    ).write_parquet(inactive_feat_dir / "player_game_features.parquet")
    with_roster_flags = _run_model(inactive_feat_dir, tmp_path / "roster_flags")
    in_other_games = at_or_before & (pl.col("game_id") != game["game_id"])
    assert _rows_that_differ(built, with_roster_flags, in_other_games) == 0
    assert _rows_that_differ(built, with_roster_flags, pl.col("game_id") == game["game_id"]) > 0

    other_pace_dir = tmp_path / "other_pace_features"
    other_pace_dir.mkdir()
    pl.read_parquet(features_dir / "team_game_features.parquet").with_columns(
        pl.when(pl.col("game_id") == game["game_id"])
        .then(pl.col("off_plays_per_game_l8") + 12.0)
        .otherwise(pl.col("off_plays_per_game_l8"))
        .alias("off_plays_per_game_l8")
    ).write_parquet(other_pace_dir / "team_game_features.parquet")
    pl.read_parquet(features_dir / "player_game_features.parquet").with_columns(
        pl.when(pl.col("game_id") == game["game_id"])
        .then(pl.col("team_off_plays_per_game_l8") + 12.0)
        .otherwise(pl.col("team_off_plays_per_game_l8"))
        .alias("team_off_plays_per_game_l8")
    ).write_parquet(other_pace_dir / "player_game_features.parquet")
    with_other_pace = _run_model(other_pace_dir, tmp_path / "other_pace")
    assert _rows_that_differ(built, with_other_pace, in_other_games) == 0
    assert _rows_that_differ(built, with_other_pace, pl.col("game_id") == game["game_id"]) > 0


@pytest.mark.slow
def test_a_feature_holding_the_games_own_points_is_caught_by_changing_that_games_results(
    league_build: LeagueBuild, tmp_path: Path
):
    features_dir = league_build.lake.features_dir
    game = _a_game_in_the_middle_of_the_projected_seasons(features_dir)
    leaky = _features_with_one_games_results_changed(
        features_dir, tmp_path / "leaky", "no such game", leak_results_into_a_feature=True
    )
    leaky_changed = _features_with_one_games_results_changed(
        features_dir, tmp_path / "leaky_changed", game["game_id"], leak_results_into_a_feature=True
    )
    assert (
        _rows_that_differ(
            _run_model(leaky, tmp_path / "leaky_out"),
            _run_model(leaky_changed, tmp_path / "leaky_changed_out"),
            pl.col("kickoff_utc") <= game["kickoff_utc"],
        )
        > 0
    )


@pytest.mark.slow
def test_nonzero_ruled_out_projection_fails_inactive_and_bye_zero_and_publishes_nothing(
    league_build: LeagueBuild, tmp_path: Path
):
    lake = league_build.copy_to(tmp_path).lake
    _mark_one_player_out(lake)

    def mutate(_features_dir: Path, staged_dir: Path, counts: dict[str, int]) -> dict[str, int]:
        pp_path = staged_dir / "player_game_projections.parquet"
        pl.read_parquet(pp_path).with_columns(
            pl.when(pl.col("report_status") == "Out")
            .then(pl.lit(1.5))
            .otherwise(pl.col("projected_draftkings_offense_points"))
            .alias("projected_draftkings_offense_points")
        ).write_parquet(pp_path)
        return counts

    assert "projections_inactive_and_bye_zero" in _run_expecting_failure(lake, mutate)


@pytest.mark.slow
def test_worse_than_baseline_model_fails_walk_forward_gate_and_publishes_nothing(
    league_build: LeagueBuild, baseline_projections_lake: LakeStore, tmp_path: Path
):
    lake = league_build.copy_to(tmp_path).lake

    def mutate(_features_dir: Path, staged_dir: Path, counts: dict[str, int]) -> dict[str, int]:
        pp_path, tp_path = staged_dir / "player_game_projections.parquet", staged_dir / "team_game_projections.parquet"
        is_elig = pl.col("on_active_roster") & (pl.col("report_status").fill_null("") != "Out")
        bad_pp = pl.read_parquet(pp_path).with_columns(
            pl.when(is_elig).then(pl.lit(1.0)).otherwise(pl.lit(0.0)).alias("projected_plays_offense_probability"),
            *[
                pl.when(is_elig).then(pl.lit(0.5)).otherwise(pl.lit(0.0)).alias(col)
                for col in (
                    "projected_draftkings_offense_points_if_plays",
                    "projected_draftkings_offense_points",
                    "projected_draftkings_offense_points_p10",
                    "projected_draftkings_offense_points_p25",
                    "projected_draftkings_offense_points_p50",
                    "projected_draftkings_offense_points_p75",
                    "projected_draftkings_offense_points_p90",
                    "projected_draftkings_offense_points_p95",
                )
            ],
        )
        team_sums = bad_pp.group_by(["game_id", "team"]).agg(
            pl.col("projected_draftkings_offense_points").sum().alias("sum_pts")
        )
        tp = (
            pl.read_parquet(tp_path)
            .join(team_sums, on=["game_id", "team"], how="left")
            .with_columns(
                pl.col("sum_pts").fill_null(0.0).alias("projected_team_skill_draftkings_points"),
                *[
                    pl.lit(-5.0).alias(col)
                    for col in (
                        "projected_draftkings_dst_points",
                        "projected_draftkings_dst_points_p10",
                        "projected_draftkings_dst_points_p25",
                        "projected_draftkings_dst_points_p50",
                        "projected_draftkings_dst_points_p75",
                        "projected_draftkings_dst_points_p90",
                        "projected_draftkings_dst_points_p95",
                    )
                ],
            )
            .drop("sum_pts")
        )
        bad_pp.write_parquet(pp_path)
        tp.write_parquet(tp_path)
        return counts

    assert "projections_walk_forward_backtest_gate" in _run_expecting_failure(
        lake, mutate, base_runner=_copy_baseline_projections_runner(baseline_projections_lake)
    )


@pytest.mark.slow
def test_broken_team_conservation_and_duplicate_keys_fail_and_publish_nothing(
    league_build: LeagueBuild, baseline_projections_lake: LakeStore, tmp_path: Path
):
    lake = league_build.copy_to(tmp_path).lake

    def mutate(_features_dir: Path, staged_dir: Path, _counts: dict[str, int]) -> dict[str, int]:
        pp_path, tp_path = staged_dir / "player_game_projections.parquet", staged_dir / "team_game_projections.parquet"
        pp = pl.read_parquet(pp_path).with_columns(
            (pl.col("projected_draftkings_offense_points_if_plays") * 2.0).alias(
                "projected_draftkings_offense_points_if_plays"
            ),
            (pl.col("projected_draftkings_offense_points") * 2.0).alias("projected_draftkings_offense_points"),
            pl.lit(-20.0).alias("projected_target_share_logit"),
        )
        team_sums = pp.group_by(["game_id", "team"]).agg(
            pl.col("projected_draftkings_offense_points").sum().alias("sum_pts")
        )
        tp = (
            pl.read_parquet(tp_path)
            .join(team_sums, on=["game_id", "team"], how="left")
            .with_columns(pl.col("sum_pts").fill_null(0.0).alias("projected_team_skill_draftkings_points"))
            .drop("sum_pts")
        )
        dup_pp = pl.concat([pp, pp.head(1)])
        dup_pp.write_parquet(pp_path)
        tp.write_parquet(tp_path)
        return {"team_game_projections": len(tp), "player_game_projections": len(dup_pp)}

    failed = _run_expecting_failure(
        lake, mutate, base_runner=_copy_baseline_projections_runner(baseline_projections_lake)
    )
    assert {"projections_one_row_per_key", "projections_share_conservation"} <= failed


@pytest.mark.slow
def test_null_projections_fail_inactive_and_range_checks_and_publish_nothing(league_build: LeagueBuild, tmp_path: Path):
    lake = league_build.copy_to(tmp_path).lake
    _mark_one_player_out(lake)

    def mutate(_features_dir: Path, staged_dir: Path, counts: dict[str, int]) -> dict[str, int]:
        pp_path, tp_path = staged_dir / "player_game_projections.parquet", staged_dir / "team_game_projections.parquet"
        pl.read_parquet(pp_path).with_row_index("row_idx").with_columns(
            pl.when(pl.col("report_status") == "Out")
            .then(pl.lit(None, dtype=pl.Float64))
            .otherwise(pl.col("projected_draftkings_offense_points"))
            .alias("projected_draftkings_offense_points"),
            pl.when(pl.col("row_idx") == 0)
            .then(pl.lit(None, dtype=pl.Float64))
            .otherwise(pl.col("projected_draftkings_offense_points_p90"))
            .alias("projected_draftkings_offense_points_p90"),
        ).drop("row_idx").write_parquet(pp_path)
        pl.read_parquet(tp_path).with_row_index("row_idx").with_columns(
            *[
                pl.when(pl.col("row_idx") == 0).then(pl.lit(None, dtype=pl.Float64)).otherwise(pl.col(col)).alias(col)
                for col in ("projected_team_skill_draftkings_points", "projected_draftkings_dst_points_p90")
            ]
        ).drop("row_idx").write_parquet(tp_path)
        return counts

    failed = _run_expecting_failure(lake, mutate)
    assert {"projections_inactive_and_bye_zero", "projections_no_nonfinite_floats_and_valid_ranges"} <= failed


@pytest.mark.slow
def test_projections_needs_rebuild_after_features_recovery_and_when_features_missing(
    baseline_projections_lake: LakeStore, tmp_path: Path
):
    lake = _copy_lake(baseline_projections_lake, tmp_path)
    _edit_features(
        lake,
        edit_team=lambda df: df.with_columns((pl.col("off_plays_per_game_l8") + 0.0001).alias("off_plays_per_game_l8")),
    )
    shutil.move(str(lake.features_dir), str(lake.gold_features_backup_dir))

    assert layer.layer_needs_rebuild(lake, PROJECTIONS_LAYER_SPEC) is None
    assert layer.layer_needs_rebuild(lake, PROJECTIONS_LAYER_SPEC, after_recovery=True) is not None

    shutil.rmtree(lake.gold_features_backup_dir)
    (lake.manifest_dir / "features_state.json").unlink()
    assert layer.layer_needs_rebuild(lake, PROJECTIONS_LAYER_SPEC) is not None


@pytest.mark.slow
def test_zero_draft_round_and_missing_optional_features_build_cleanly(league_build: LeagueBuild, tmp_path: Path):
    lake = league_build.copy_to(tmp_path).lake
    optional_cols = ("off_neutral_seconds_per_play_l8", "average_depth_of_target_l8")
    _edit_features(
        lake,
        edit_team=lambda df: df.with_columns(
            [pl.lit(None, dtype=pl.Float64).alias(c) for c in optional_cols if c in df.columns]
        ),
        edit_player=lambda df: (
            df.with_row_index("row_idx")
            .with_columns(
                *[pl.lit(None, dtype=pl.Float64).alias(c) for c in optional_cols if c in df.columns],
                pl.when(pl.col("row_idx") == 0)
                .then(pl.lit(0, dtype=df["draft_round"].dtype))
                .otherwise(pl.col("draft_round"))
                .alias("draft_round"),
            )
            .drop("row_idx")
        ),
    )
    summary = build_projection_tables(lake)
    assert summary.published and summary.check_report.passed and summary.table_rows["player_game_projections"] > 0


@pytest.mark.slow
def test_small_warmup_with_negative_mean_points_clamps_prior_nonnegative(league_build: LeagueBuild, tmp_path: Path):
    lake = league_build.copy_to(tmp_path).lake
    tf = pl.read_parquet(lake.features_dir / "team_game_features.parquet")
    warmup_game = str(tf.filter((pl.col("season") < PROJECTION_MIN_SEASON) & pl.col("is_played"))["game_id"][0])
    target_game = str(tf.filter(pl.col("season") >= PROJECTION_MIN_SEASON)["game_id"][0])
    _edit_features(
        lake,
        edit_team=lambda df: df.filter(pl.col("game_id").is_in([warmup_game, target_game])),
        edit_player=lambda df: df.filter(pl.col("game_id").is_in([warmup_game, target_game])).with_columns(
            pl.when(pl.col("game_id") == warmup_game)
            .then(pl.lit(-2.0))
            .otherwise(pl.col("realized_draftkings_offense_points"))
            .alias("realized_draftkings_offense_points"),
            pl.when(pl.col("game_id") == warmup_game)
            .then(pl.lit(2.0))
            .otherwise(pl.col("realized_fumbles_lost_total"))
            .alias("realized_fumbles_lost_total"),
            pl.when(pl.col("game_id") == warmup_game)
            .then(pl.lit(0.0))
            .otherwise(pl.col("realized_passing_yards"))
            .alias("realized_passing_yards"),
            pl.when(pl.col("game_id") == warmup_game)
            .then(pl.lit(0.0))
            .otherwise(pl.col("realized_rushing_yards"))
            .alias("realized_rushing_yards"),
            pl.when(pl.col("game_id") == warmup_game)
            .then(pl.lit(0.0))
            .otherwise(pl.col("realized_receiving_yards"))
            .alias("realized_receiving_yards"),
            pl.when(pl.col("game_id") == target_game)
            .then(pl.lit(0))
            .otherwise(pl.col("prior_offense_games_l8"))
            .alias("prior_offense_games_l8"),
        ),
    )
    summary = build_projection_tables(lake)
    assert summary.published and summary.check_report.passed
    pp = pl.read_parquet(lake.projections_dir / "player_game_projections.parquet")
    assert len(pp) > 0
    assert float(pp["projected_draftkings_offense_points_if_plays"].min()) >= 0.0
    assert float(pp["projected_draftkings_offense_points"].min()) >= 0.0


@pytest.mark.slow
def test_projections_cli_query_verify_sync_recovery_and_snapshot(league_build: LeagueBuild, tmp_path: Path, run_cli):
    copy = league_build.copy_to(tmp_path)
    lake = copy.lake

    res: CliResult = run_cli(lake.root_dir, "gold", "build", "projections")
    assert res.exit_code == 0

    status_res: CliResult = run_cli(lake.root_dir, "status", *copy.catalog_option)
    assert status_res.exit_code == 0
    assert "player_game_projections" in status_res.stdout
    assert "team_game_projections" in status_res.stdout

    verify_res: CliResult = run_cli(lake.root_dir, "verify", "--deep", *copy.catalog_option)
    assert verify_res.exit_code == 0
    checked_count, verify_errors = verify_projection_tables(lake, deep=True)
    assert checked_count == 2
    assert not verify_errors

    with connect_lake(lake.root_dir) as conn:
        query_result = run_read_only_query(
            conn,
            "SELECT count(*) AS n, min(season) AS min_s FROM gold.player_game_projections",
        )
        assert int(query_result.rows[0][0]) > 0
        assert int(query_result.rows[0][1]) >= PROJECTION_MIN_SEASON

    snap_res: CliResult = run_cli(lake.root_dir, "snapshot", "create", "--name", "proj_snap_v1")
    assert snap_res.exit_code == 0
    snap_verify: CliResult = run_cli(lake.root_dir, "verify", "--snapshot", "proj_snap_v1", *copy.catalog_option)
    assert snap_verify.exit_code == 0
    snap_query: CliResult = run_cli(
        lake.root_dir,
        "query",
        "--snapshot",
        "proj_snap_v1",
        "SELECT count(*) FROM gold.team_game_projections",
    )
    assert snap_query.exit_code == 0

    shutil.move(str(lake.projections_dir), str(lake.gold_projections_backup_dir))
    assert layer.find_layer_damage(lake, PROJECTIONS_LAYER_SPEC) is not None
    assert layer.find_layer_damage(lake, PROJECTIONS_LAYER_SPEC, after_recovery=True) is None
    assert layer.layer_needs_rebuild(lake, PROJECTIONS_LAYER_SPEC, after_recovery=True) is None

    sync_dry: CliResult = run_cli(
        lake.root_dir, "sync", "--dry-run", *copy.catalog_option, source_dir=copy.upstream_dir
    )
    assert sync_dry.exit_code == 0
    assert not lake.projections_dir.exists()

    recovered_note = recover_interrupted_layer_publish(lake, "projections")
    assert recovered_note is not None
    assert lake.projections_dir.is_dir()
    assert not lake.gold_projections_backup_dir.exists()

    (lake.projections_dir / "team_game_projections.parquet").unlink()
    assert layer.find_layer_damage(lake, PROJECTIONS_LAYER_SPEC) is not None
    sync_res: CliResult = run_cli(lake.root_dir, "sync", *copy.catalog_option, source_dir=copy.upstream_dir)
    assert sync_res.exit_code == 0
    assert (lake.projections_dir / "team_game_projections.parquet").is_file()
    assert layer.find_layer_damage(lake, PROJECTIONS_LAYER_SPEC) is None


@pytest.mark.slow
def test_saturated_participation_probability_fails_publish_check(league_build: LeagueBuild, tmp_path: Path):
    lake = league_build.copy_to(tmp_path).lake
    pf = pl.read_parquet(lake.features_dir / "player_game_features.parquet")
    played_te = pf.filter(
        pl.col("is_played")
        & (pl.col("season") >= PROJECTION_MIN_SEASON)
        & (pl.col("classic_position") == "TE")
        & pl.col("on_active_roster")
        & (pl.col("report_status").fill_null("") != "Out")
    )
    target_season = int(played_te["season"].max())
    target_week = int(played_te.filter(pl.col("season") == target_season)["week"].max())
    _edit_features(
        lake,
        edit_player=lambda df: (
            df.with_row_index("row_idx")
            .with_columns(
                pl.when(
                    pl.col("is_played")
                    & (pl.col("classic_position") == "TE")
                    & pl.col("on_active_roster")
                    & (pl.col("report_status").fill_null("") != "Out")
                    & (pl.col("row_idx") % 4 == 0)
                )
                .then(pl.lit(False))
                .otherwise(pl.col("realized_played_offense_snap"))
                .alias("realized_played_offense_snap")
            )
            .drop("row_idx")
        ),
    )

    def mutate(_features_dir: Path, staged_dir: Path, counts: dict[str, int]) -> dict[str, int]:
        pp_path = staged_dir / "player_game_projections.parquet"
        is_target_te = (
            (pl.col("season") == target_season)
            & (pl.col("week") == target_week)
            & (pl.col("classic_position") == "TE")
            & pl.col("on_active_roster")
            & (pl.col("report_status").fill_null("") != "Out")
        )
        pl.read_parquet(pp_path).with_columns(
            pl.when(is_target_te)
            .then(pl.lit(1.0))
            .otherwise(pl.col("projected_plays_offense_probability"))
            .alias("projected_plays_offense_probability")
        ).write_parquet(pp_path)
        return counts

    assert "projections_participation_probability_not_saturated" in _run_expecting_failure(lake, mutate)


@pytest.mark.slow
def test_snapshot_regime_adapts_backup_qb_projections_without_lookahead(league_build: LeagueBuild, tmp_path: Path):
    lake = league_build.copy_to(tmp_path).lake
    pf = pl.read_parquet(lake.features_dir / "player_game_features.parquet")
    target_season = int(pf.filter(pl.col("season") >= PROJECTION_MIN_SEASON)["season"].max())
    season_weeks = sorted(int(w) for w in pf.filter(pl.col("season") == target_season)["week"].unique().to_list())
    snap_start_week = season_weeks[len(season_weeks) // 2]
    is_snapshot_window = (pl.col("season") == target_season) & (pl.col("week") >= snap_start_week)
    is_backup_qb = (
        (pl.col("classic_position") == "QB")
        & (~pl.col("is_projected_starting_qb").fill_null(False))
        & pl.col("on_active_roster")
        & (pl.col("report_status").fill_null("") != "Out")
    )
    _edit_features(
        lake,
        edit_player=lambda df: df.with_columns(
            pl.when(is_snapshot_window).then(pl.lit("snapshot")).otherwise(pl.lit("weekly")).alias("depth_source_kind"),
            pl.when(is_backup_qb & pl.col("is_played") & pl.col("realized_played_offense_snap").fill_null(False))
            .then(pl.when(is_snapshot_window).then(pl.lit(2.0)).otherwise(pl.lit(25.0)))
            .otherwise(pl.col("realized_pass_attempts"))
            .alias("realized_pass_attempts"),
            pl.when(is_backup_qb & pl.col("is_played") & pl.col("realized_played_offense_snap").fill_null(False))
            .then(pl.when(is_snapshot_window).then(pl.lit(12.5)).otherwise(pl.lit(200.0)))
            .otherwise(pl.col("realized_passing_yards"))
            .alias("realized_passing_yards"),
            pl.when(is_backup_qb & pl.col("is_played") & pl.col("realized_played_offense_snap").fill_null(False))
            .then(pl.when(is_snapshot_window).then(pl.lit(0.0)).otherwise(pl.lit(1.0)))
            .otherwise(pl.col("realized_passing_tds"))
            .alias("realized_passing_tds"),
            pl.when(is_backup_qb & pl.col("is_played") & pl.col("realized_played_offense_snap").fill_null(False))
            .then(pl.when(is_snapshot_window).then(pl.lit(0.5)).otherwise(pl.lit(12.0)))
            .otherwise(pl.col("realized_draftkings_offense_points"))
            .alias("realized_draftkings_offense_points"),
        ),
    )

    out_dir = tmp_path / "snap_out"
    run_walk_forward_projection_model(lake.features_dir, out_dir, "run_snap")

    backup_qbs = pl.read_parquet(out_dir / "player_game_projections.parquet").filter(
        (pl.col("season") == target_season) & is_backup_qb
    )
    weekly_mean = float(
        backup_qbs.filter(pl.col("week") == snap_start_week - 1)["projected_draftkings_offense_points"].mean()
    )
    snapshot_late_mean = float(
        backup_qbs.filter(pl.col("week") == season_weeks[-1])["projected_draftkings_offense_points"].mean()
    )
    assert snapshot_late_mean < weekly_mean


@pytest.mark.slow
def test_live_as_of_timestamp_injury_flag_masked_accuracy_and_missing_injury_warning(
    league_build: LeagueBuild, baseline_projections_lake: LakeStore, tmp_path: Path, run_cli
):
    lake = baseline_projections_lake

    quality = lake.load_layer_report("projections")
    assert quality is not None
    by_name = {check.name: check for check in quality.checks}
    accuracy = by_name["projections_before_inactives_accuracy_summary"]
    assert accuracy.failure_count == 0
    assert accuracy.severity == "warn"
    all_skill = next(row for row in accuracy.sample_rows if row["segment"] == "ALL_SKILL")
    assert all_skill["rows_evaluated"] > 0
    assert all_skill["projection_mean_absolute_error"] == all_skill["before_inactives_mean_absolute_error"] > 0.0
    assert "projections_vendor_comparison" not in by_name

    pp = pl.read_parquet(lake.projections_dir / "player_game_projections.parquet")
    tp = pl.read_parquet(lake.projections_dir / "team_game_projections.parquet")
    pf = pl.read_parquet(lake.features_dir / "player_game_features.parquet")
    tf = pl.read_parquet(lake.features_dir / "team_game_features.parquet")
    assert (
        pp.join(pf.select(["game_id", "gsis_id", "injury_report_has_game_statuses"]), on=["game_id", "gsis_id"])
        .select((pl.col("has_final_injury_report") == pl.col("injury_report_has_game_statuses")).all())
        .item()
    )
    assert (
        tp.join(tf.select(["game_id", "team", "injury_report_has_game_statuses"]), on=["game_id", "team"])
        .select((pl.col("has_final_injury_report") == pl.col("injury_report_has_game_statuses")).all())
        .item()
    )

    future_lake = LakeStore(tmp_path / "future_lake")
    shutil.copytree(lake.root_dir, future_lake.root_dir)
    shift = timedelta(days=3650)
    _edit_features(
        future_lake,
        edit_team=lambda df: df.with_columns(
            pl.when(~pl.col("is_played"))
            .then(pl.col("kickoff_utc") + shift)
            .otherwise(pl.col("kickoff_utc"))
            .alias("kickoff_utc")
        ),
        edit_player=lambda df: df.with_columns(
            pl.when(~pl.col("is_played"))
            .then(pl.col("kickoff_utc") + shift)
            .otherwise(pl.col("kickoff_utc"))
            .alias("kickoff_utc"),
            pl.when(~pl.col("is_played"))
            .then(pl.lit(None, dtype=pl.String))
            .otherwise(pl.col("report_status"))
            .alias("report_status"),
        ),
    )
    future_summary = build_projection_tables(future_lake)
    assert future_summary.published

    future_state = future_lake.load_layer_state("projections")
    assert future_state is not None
    expected_live_as_of = datetime.fromisoformat(future_state.built_at)
    f_pp = pl.read_parquet(future_lake.projections_dir / "player_game_projections.parquet")
    f_pf = pl.read_parquet(future_lake.features_dir / "player_game_features.parquet")
    unplayed_ts = (
        f_pp.join(f_pf.filter(~pl.col("is_played")).select(["game_id", "gsis_id"]), on=["game_id", "gsis_id"])[
            "projection_as_of_utc"
        ]
        .unique()
        .to_list()
    )
    assert unplayed_ts == [expected_live_as_of]

    future_quality = future_lake.load_layer_report("projections")
    assert future_quality is not None
    future_checks = {c.name: c for c in future_quality.checks}
    assert future_checks["projections_unplayed_missing_injury_report"].failure_count > 0
    assert future_checks["projections_unplayed_missing_injury_report"].severity == "warn"

    status_res: CliResult = run_cli(future_lake.root_dir, "status", "--catalog", str(league_build.catalog_path))
    assert status_res.exit_code == 0
    assert "WARNING:" in status_res.stdout
    assert "report_status" in status_res.stdout

    rebuilt = build_projection_tables(future_lake)
    assert rebuilt.table_changes
    assert all(change.unchanged for change in rebuilt.table_changes.values())


@pytest.mark.slow
def test_published_quantiles_include_p10_p25_p95_and_monotonic(baseline_projections_lake: LakeStore):
    lake = baseline_projections_lake
    pp = pl.read_parquet(lake.projections_dir / "player_game_projections.parquet")
    tp = pl.read_parquet(lake.projections_dir / "team_game_projections.parquet")
    p_cols = [f"projected_draftkings_offense_points_p{q}" for q in (10, 25, 50, 75, 90, 95)]
    t_cols = [f"projected_draftkings_dst_points_p{q}" for q in (10, 25, 50, 75, 90, 95)]
    for col in p_cols:
        assert col in pp.columns
    for col in t_cols:
        assert col in tp.columns
    for a, b in itertools.pairwise(p_cols):
        assert pp.select((pl.col(a) <= pl.col(b) + 1e-9).all()).item()
    for a, b in itertools.pairwise(t_cols):
        assert tp.select((pl.col(a) <= pl.col(b) + 1e-9).all()).item()


@pytest.mark.slow
def test_exact_softmax_share_conservation_and_active_expectation_identity(
    baseline_projections_lake: LakeStore,
):
    lake = baseline_projections_lake
    pp = pl.read_parquet(lake.projections_dir / "player_game_projections.parquet")
    tp = pl.read_parquet(lake.projections_dir / "team_game_projections.parquet")

    assert pp.filter(pl.col("model_id") == MODEL_ID).height == pp.height
    assert tp.filter(pl.col("model_id") == MODEL_ID).height == tp.height

    forbidden = {
        "favored_by",
        "total_line",
        "team_implied_total",
        "opponent_implied_total",
        "team_vig_free_win_probability",
        "expected_total_fantasy_points_l8",
    }
    assert not (forbidden & set(pp.columns))
    assert not (forbidden & set(tp.columns))

    max_identity_err = pp.select(
        (
            pl.col("projected_draftkings_offense_points")
            - pl.col("projected_plays_offense_probability") * pl.col("projected_draftkings_offense_points_if_plays")
        )
        .abs()
        .max()
    ).item()
    assert max_identity_err < 1e-6

    team_shares = pp.group_by(["game_id", "team"]).agg(
        (
            pl.when(
                pl.col("classic_position").is_in(["RB", "WR", "TE"])
                & (pl.col("projected_plays_offense_probability") > 0.0)
            )
            .then(pl.col("projected_plays_offense_probability") * pl.col("projected_target_share_logit").exp())
            .otherwise(0.0)
            .sum()
            / pl.when(pl.col("projected_plays_offense_probability") > 0.0)
            .then(pl.col("projected_plays_offense_probability") * pl.col("projected_target_share_logit").exp())
            .otherwise(0.0)
            .sum()
        ).alias("tgt_rec_ratio"),
        (pl.col("projected_plays_offense_probability") * pl.col("projected_pass_attempts_share"))
        .sum()
        .alias("pass_sum"),
        pl.when(pl.col("classic_position") == "QB")
        .then(pl.col("projected_plays_offense_probability"))
        .otherwise(0.0)
        .sum()
        .alias("qb_p"),
        pl.col("projected_plays_offense_probability").sum().alias("all_p"),
    )
    assert (
        team_shares.filter(pl.col("tgt_rec_ratio").is_not_null())
        .select((pl.col("tgt_rec_ratio") - 1.0).abs().max())
        .item()
        < 1e-6
    )
    assert (
        team_shares.filter((pl.col("qb_p") > 0.0) & (pl.col("all_p") >= 1.0 - 1e-6))
        .select((pl.col("pass_sum") - 1.0).abs().max())
        .item()
        < 1e-6
    )

    opp_sym = tp.join(
        tp.select(["game_id", "team", "projected_team_points"]).rename(
            {"team": "opponent", "projected_team_points": "opp_pts"}
        ),
        on=["game_id", "opponent"],
    )
    assert opp_sym.select((pl.col("projected_opponent_points") - pl.col("opp_pts")).abs().max()).item() < 1e-6


@pytest.mark.slow
def test_game_day_roster_flags_inform_only_their_own_played_game_and_stamp_it_just_before_kickoff(
    league_build: LeagueBuild, tmp_path: Path
):
    lake = league_build.copy_to(tmp_path).lake
    pf = pl.read_parquet(lake.features_dir / "player_game_features.parquet")
    starters = (
        _eligible_rows_of_last_played_week(pf)
        .filter(pl.col("is_listed_starter"))
        .unique(subset=["game_id"], keep="first", maintain_order=True)
    )
    assert starters.height >= 3
    late_game_target, moved_game_target = starters.row(0, named=True), starters.row(1, named=True)
    inactive_target = starters.row(starters.height - 1, named=True)
    week_ahead = starters["kickoff_utc"].min() - timedelta(seconds=1)
    at_inactives_lock = inactive_target["kickoff_utc"] - timedelta(minutes=90)
    assert at_inactives_lock - week_ahead > timedelta(seconds=1)
    unplayed_target = (
        pf.filter(~pl.col("is_played") & pl.col("on_active_roster") & (pl.col("report_status").fill_null("") != "Out"))
        .sort(["game_id", "gsis_id"])
        .row(0, named=True)
    )

    _edit_features(
        lake,
        edit_player=lambda df: df.with_columns(
            pl.when(
                ((pl.col("game_id") == inactive_target["game_id"]) & (pl.col("gsis_id") == inactive_target["gsis_id"]))
                | (
                    (pl.col("game_id") == unplayed_target["game_id"])
                    & (pl.col("gsis_id") == unplayed_target["gsis_id"])
                )
            )
            .then(pl.lit(True))
            .otherwise(pl.col("is_gameday_inactive"))
            .alias("is_gameday_inactive")
        ),
    )
    inactive_team_game = (pl.col("game_id") == inactive_target["game_id"]) & (pl.col("team") == inactive_target["team"])
    unplayed_inactive_team = (pl.col("game_id") == unplayed_target["game_id"]) & (
        pl.col("team") == unplayed_target["team"]
    )

    def stamp_week_ahead(_features_dir: Path, staged_dir: Path, counts: dict[str, int]) -> dict[str, int]:
        path = staged_dir / "player_game_projections.parquet"
        pl.read_parquet(path).with_columns(
            pl.when(inactive_team_game)
            .then(pl.lit(week_ahead))
            .otherwise(pl.col("projection_as_of_utc"))
            .alias("projection_as_of_utc"),
            pl.when(inactive_team_game)
            .then(pl.min_horizontal("before_inactives_as_of_utc", pl.lit(week_ahead)))
            .otherwise(pl.col("before_inactives_as_of_utc"))
            .alias("before_inactives_as_of_utc"),
        ).write_parquet(path)
        return counts

    assert _run_expecting_failure(lake, stamp_week_ahead) == {"projections_roster_flags_used_only_at_their_lock"}

    assert build_projection_tables(lake).published
    pp = pl.read_parquet(lake.projections_dir / "player_game_projections.parquet")
    tp = pl.read_parquet(lake.projections_dir / "team_game_projections.parquet")

    def projected(target: dict) -> dict:
        return pp.filter((pl.col("game_id") == target["game_id"]) & (pl.col("gsis_id") == target["gsis_id"])).row(
            0, named=True
        )

    inactive = projected(inactive_target)
    assert inactive["projected_plays_offense_probability"] == 0.0
    assert inactive["projected_draftkings_offense_points"] == 0.0
    assert inactive["projected_before_inactives_draftkings_offense_points"] > 0.0
    assert pp.filter(inactive_team_game)["projection_as_of_utc"].unique().to_list() == [at_inactives_lock]
    team_row = tp.filter(inactive_team_game).row(0, named=True)
    assert team_row["projection_as_of_utc"] == at_inactives_lock
    assert team_row["before_inactives_as_of_utc"] <= team_row["projection_as_of_utc"]

    unplayed_inj = projected(unplayed_target)
    assert unplayed_inj["projected_plays_offense_probability"] == 0.0
    assert unplayed_inj["projected_draftkings_offense_points"] == 0.0
    assert unplayed_inj["projected_before_inactives_draftkings_offense_points"] > 0.0

    for untouched_target in (late_game_target, moved_game_target):
        untouched = projected(untouched_target)
        assert untouched["projected_plays_offense_probability"] > 0.0
        assert untouched["projection_as_of_utc"] == untouched_target["kickoff_utc"] - timedelta(seconds=1)

    other_played_rows = pp.join(
        pf.filter(pl.col("is_played")).select(["game_id", "gsis_id"]), on=["game_id", "gsis_id"]
    ).filter(~inactive_team_game & ~unplayed_inactive_team)
    with_flags = "projected_draftkings_offense_points"
    before = "projected_before_inactives_draftkings_offense_points"
    assert other_played_rows[with_flags].to_list() == other_played_rows[before].to_list()


@pytest.mark.slow
def test_upgraded_publish_gates_are_blocking_and_reject_degraded_quantiles_and_scaling(
    league_build: LeagueBuild, baseline_projections_lake: LakeStore, tmp_path: Path
):
    quality = baseline_projections_lake.load_layer_report("projections")
    assert quality is not None
    checks = {c.name: c for c in quality.checks}
    assert checks["projections_walk_forward_upgraded_gate"].severity == "error"
    assert checks["projections_quantile_bucket_coverage_gate"].severity == "error"
    assert checks["projections_walk_forward_latest_season_monitor"].severity == "warn"

    base_runner = _copy_baseline_projections_runner(baseline_projections_lake)

    lake2 = league_build.copy_to(tmp_path / "degraded").lake
    base_pp = pl.read_parquet(baseline_projections_lake.gold_projections_dir / "player_game_projections.parquet")
    base_pf = pl.read_parquet(lake2.features_dir / "player_game_features.parquet")
    base_tf = pl.read_parquet(lake2.features_dir / "team_game_features.parquet")
    played_pf = base_pf.filter(pl.col("is_played") & (pl.col("season") >= PROJECTION_MIN_SEASON)).join(
        base_pp.select(
            [
                "game_id",
                "gsis_id",
                pl.col("projected_draftkings_offense_points").alias("_yhat"),
                *[
                    pl.col(f"projected_draftkings_offense_points_p{q}").alias(f"_p{q}")
                    for q in (10, 25, 50, 75, 90, 95)
                ],
            ]
        ),
        on=["game_id", "gsis_id"],
    )
    is_elig_cal = pl.col("on_active_roster") & (pl.col("report_status").fill_null("") != "Out")
    cal_pf = (
        played_pf.with_row_index("_ri")
        .with_columns(
            pl.when(is_elig_cal)
            .then(
                pl.when((pl.col("_ri") % 20) < 2)
                .then(pl.col("_p10") * 0.5)
                .when((pl.col("_ri") % 20) < 5)
                .then((pl.col("_p10") + pl.col("_p25")) * 0.5)
                .when((pl.col("_ri") % 20) < 10)
                .then((pl.col("_p25") + pl.col("_p50")) * 0.5)
                .when((pl.col("_ri") % 20) < 15)
                .then((pl.col("_p50") + pl.col("_p75")) * 0.5)
                .when((pl.col("_ri") % 20) < 18)
                .then((pl.col("_p75") + pl.col("_p90")) * 0.5)
                .when((pl.col("_ri") % 20) < 19)
                .then((pl.col("_p90") + pl.col("_p95")) * 0.5)
                .otherwise(pl.col("_p95") + 8.0)
            )
            .otherwise(pl.col("realized_draftkings_offense_points"))
            .alias("realized_draftkings_offense_points"),
            pl.lit(None, dtype=pl.Float64).alias("draftkings_offense_points_l8"),
            pl.lit(0, dtype=base_pf["prior_offense_games_l8"].dtype).alias("prior_offense_games_l8"),
        )
        .drop(["_ri", "_yhat", "_p10", "_p25", "_p50", "_p75", "_p90", "_p95"])
    )
    played_tf = base_tf.filter(pl.col("is_played") & (pl.col("season") >= PROJECTION_MIN_SEASON))
    extra_pf = [
        cal_pf.with_columns(
            (pl.lit(f"cal{k}_") + pl.col("game_id")).alias("game_id"),
            pl.lit(2025 - k, dtype=base_pf["season"].dtype).alias("season"),
            (pl.col("kickoff_utc") - timedelta(days=365 * k)).alias("kickoff_utc"),
        )
        for k in (1, 2)
    ]
    extra_tf = [
        played_tf.with_columns(
            (pl.lit(f"cal{k}_") + pl.col("game_id")).alias("game_id"),
            pl.lit(2025 - k, dtype=base_tf["season"].dtype).alias("season"),
            (pl.col("kickoff_utc") - timedelta(days=365 * k)).alias("kickoff_utc"),
        )
        for k in (1, 2)
    ]
    _edit_features(
        lake2,
        edit_team=lambda df: pl.concat([df, *extra_tf]),
        edit_player=lambda df: pl.concat([df, *extra_pf]),
    )

    def cal_runner(features_dir: Path, staged_dir: Path, projection_run_id: str, model_id: str) -> dict[str, int]:
        staged_dir.mkdir(parents=True, exist_ok=True)
        counts: dict[str, int] = {}
        for name, feat_name, keys in (
            ("team_game_projections", "team_game_features", ["game_id", "team"]),
            ("player_game_projections", "player_game_features", ["game_id", "gsis_id"]),
        ):
            feat_df = (
                pl.read_parquet(features_dir / f"{feat_name}.parquet")
                .select([*keys, "season", "kickoff_utc"])
                .with_columns(pl.col("game_id").str.replace(r"^cal[12]_", "").alias("_src_game_id"))
            )
            src_keys = ["_src_game_id", *keys[1:]]
            base_df = (
                pl.read_parquet(baseline_projections_lake.gold_projections_dir / f"{name}.parquet")
                .rename({"game_id": "_src_game_id"})
                .drop(["season", "kickoff_utc"])
            )
            frame = (
                feat_df.join(base_df, on=src_keys, how="inner")
                .drop("_src_game_id")
                .with_columns(
                    pl.lit(projection_run_id).alias("projection_run_id"),
                    pl.lit(model_id).alias("model_id"),
                    pl.when(pl.col("game_id").str.starts_with("cal"))
                    .then(pl.col("kickoff_utc") - timedelta(seconds=1))
                    .otherwise(pl.col("projection_as_of_utc"))
                    .alias("projection_as_of_utc"),
                    pl.when(pl.col("game_id").str.starts_with("cal"))
                    .then(pl.col("kickoff_utc") - timedelta(seconds=1))
                    .otherwise(pl.col("before_inactives_as_of_utc"))
                    .alias("before_inactives_as_of_utc"),
                )
                .select(
                    pl.read_parquet_schema(baseline_projections_lake.gold_projections_dir / f"{name}.parquet").names()
                )
            )
            frame.write_parquet(staged_dir / f"{name}.parquet")
            counts[name] = len(frame)
        return counts

    assert build_projection_tables(lake2, model_runner=cal_runner).published
    shutil.rmtree(lake2.gold_projections_dir)
    (lake2.manifest_dir / "projections_state.json").unlink()

    def degrade_runner(features_dir: Path, staged_dir: Path, projection_run_id: str, model_id: str) -> dict[str, int]:
        counts = cal_runner(features_dir, staged_dir, projection_run_id, model_id)
        staged_pp = staged_dir / "player_game_projections.parquet"
        pl.read_parquet(staged_pp).with_columns(
            pl.when(pl.col("projected_draftkings_offense_points") >= 5.0)
            .then(pl.col("projected_draftkings_offense_points_p25"))
            .otherwise(pl.col("projected_draftkings_offense_points_p50"))
            .alias("projected_draftkings_offense_points_p50")
        ).write_parquet(staged_pp)
        return counts

    with pytest.raises(ProjectionsBuildFailed) as exc_info:
        build_projection_tables(lake2, model_runner=degrade_runner)
    assert not lake2.projections_dir.exists()
    assert "projections_quantile_bucket_coverage_gate" in _failed_check_names(exc_info.value)

    def degrade_a_cell_warned_of_by_name(
        features_dir: Path, staged_dir: Path, projection_run_id: str, model_id: str
    ) -> dict[str, int]:
        counts = cal_runner(features_dir, staged_dir, projection_run_id, model_id)
        staged_pp = staged_dir / "player_game_projections.parquet"
        pl.read_parquet(staged_pp).with_columns(
            pl.when(pl.col("projected_draftkings_offense_points") < 2.0)
            .then(pl.col("projected_draftkings_offense_points_p50"))
            .otherwise(pl.col("projected_draftkings_offense_points_p25"))
            .alias("projected_draftkings_offense_points_p25")
        ).write_parquet(staged_pp)
        return counts

    warned = build_projection_tables(lake2, model_runner=degrade_a_cell_warned_of_by_name)
    assert warned.published
    under_2_p25 = next(w for w in warned.check_report.warnings if w.name == "projections_quantile_coverage_under_2_p25")
    assert under_2_p25.severity == "warn"
    assert [(row[0], row[1]) for row in under_2_p25.sample_rows] == [("<2", "p25")]
    assert abs(under_2_p25.sample_rows[0][3] - 0.25) > 0.06

    for label, scale in (("up_10pct", 1.10), ("down_10pct", 0.90)):
        scaled_lake = league_build.copy_to(tmp_path / label).lake

        def scaled_runner(
            features_dir: Path,
            staged_dir: Path,
            projection_run_id: str,
            model_id: str,
            *,
            _scale: float = scale,
        ) -> dict[str, int]:
            counts = base_runner(features_dir, staged_dir, projection_run_id, model_id)
            pp_path = staged_dir / "player_game_projections.parquet"
            tp_path = staged_dir / "team_game_projections.parquet"
            scaled_pp = pl.read_parquet(pp_path).with_columns(
                (pl.col("projected_draftkings_offense_points_if_plays") * _scale).alias(
                    "projected_draftkings_offense_points_if_plays"
                ),
                (pl.col("projected_draftkings_offense_points") * _scale).alias("projected_draftkings_offense_points"),
                *[
                    (pl.col(f"projected_draftkings_offense_points_p{q}") * _scale).alias(
                        f"projected_draftkings_offense_points_p{q}"
                    )
                    for q in (10, 25, 50, 75, 90, 95)
                ],
            )
            team_sums = scaled_pp.group_by(["game_id", "team"]).agg(
                pl.col("projected_draftkings_offense_points").sum().alias("sum_pts")
            )
            scaled_tp = (
                pl.read_parquet(tp_path)
                .join(team_sums, on=["game_id", "team"], how="left")
                .with_columns(pl.col("sum_pts").fill_null(0.0).alias("projected_team_skill_draftkings_points"))
                .drop("sum_pts")
            )
            scaled_pp.write_parquet(pp_path)
            scaled_tp.write_parquet(tp_path)
            return counts

        with pytest.raises(ProjectionsBuildFailed) as scaled_exc:
            build_projection_tables(scaled_lake, model_runner=scaled_runner)
        assert not scaled_lake.projections_dir.exists()
        assert {
            "projections_walk_forward_upgraded_gate",
        } <= _failed_check_names(scaled_exc.value)

    neg_tail_lake = league_build.copy_to(tmp_path / "neg_tail").lake

    def neg_tail_runner(features_dir: Path, staged_dir: Path, projection_run_id: str, model_id: str) -> dict[str, int]:
        counts = base_runner(features_dir, staged_dir, projection_run_id, model_id)
        pp_path = staged_dir / "player_game_projections.parquet"
        pl.read_parquet(pp_path).with_row_index("row_idx").with_columns(
            pl.when(pl.col("row_idx") == 0)
            .then(pl.lit(-0.1))
            .otherwise(pl.col("projected_draftkings_offense_points_p90"))
            .alias("projected_draftkings_offense_points_p90")
        ).drop("row_idx").write_parquet(pp_path)
        return counts

    with pytest.raises(ProjectionsBuildFailed) as neg_exc:
        build_projection_tables(neg_tail_lake, model_runner=neg_tail_runner)
    assert "projections_no_nonfinite_floats_and_valid_ranges" in _failed_check_names(neg_exc.value)


@pytest.mark.slow
def test_vendor_head_to_head_comparison_report_and_cli(baseline_projections_lake: LakeStore, tmp_path: Path, run_cli):
    lake = _copy_lake(baseline_projections_lake, tmp_path)

    pp = pl.read_parquet(lake.gold_projections_dir / "player_game_projections.parquet")
    tp = pl.read_parquet(lake.gold_projections_dir / "team_game_projections.parquet")
    pf = pl.read_parquet(lake.gold_features_dir / "player_game_features.parquet")
    tf = pl.read_parquet(lake.gold_features_dir / "team_game_features.parquet")

    played_p = pp.join(pf.filter(pl.col("is_played")).select(["game_id", "gsis_id"]), on=["game_id", "gsis_id"])
    played_t = tp.join(tf.filter(pl.col("is_played")).select(["game_id", "team"]), on=["game_id", "team"])
    slates = (
        played_t.select(["season", "week"])
        .unique()
        .sort(["season", "week"])
        .with_columns(
            (
                pl.lit("classic_") + pl.col("season").cast(pl.String) + pl.lit("_w") + pl.col("week").cast(pl.String)
            ).alias("slate_id"),
            pl.lit("classic").alias("format"),
            pl.lit(True).alias("is_main"),
        )
    )
    skill_vendor = played_p.join(slates.select(["season", "week", "slate_id"]), on=["season", "week"]).select(
        [
            pl.col("slate_id"),
            pl.col("game_id"),
            pl.col("gsis_id"),
            pl.col("team"),
            pl.col("classic_position").alias("position"),
            (pl.col("projected_draftkings_offense_points") + 1.0).alias("at_slate_lock_projection"),
        ]
    )
    dst_vendor = played_t.join(slates.select(["season", "week", "slate_id"]), on=["season", "week"]).select(
        [
            pl.col("slate_id"),
            pl.col("game_id"),
            pl.lit(None, dtype=pl.String).alias("gsis_id"),
            pl.col("team"),
            pl.lit("DST").alias("position"),
            (pl.col("projected_draftkings_dst_points") + 1.0).alias("at_slate_lock_projection"),
        ]
    )
    dfs_dir = lake.root_dir / "silver" / "dfs"
    dfs_dir.mkdir(parents=True, exist_ok=True)
    slates.write_parquet(dfs_dir / "dfs_slate.parquet")
    pl.concat([skill_vendor, dst_vendor]).write_parquet(dfs_dir / "dfs_vendor_projection.parquet")

    report = compare_lake_vs_vendor_projections(lake)
    assert report.overall.matched_rows == played_p.height + played_t.height
    assert {r.segment for r in report.by_position} == {"QB", "RB", "WR", "TE", "DST"}
    assert len(report.by_week) == slates.height
    formatted = format_vendor_comparison_report(report)
    assert "ALL" in formatted

    csv_path = tmp_path / "external_vendor.csv"
    skill_vendor.write_csv(csv_path)
    csv_report = compare_lake_vs_vendor_projections(lake, vendor_path=csv_path)
    assert csv_report.overall.matched_rows == played_p.height

    cli_res: CliResult = run_cli(lake.root_dir, "gold", "compare-vendor", "--json")
    assert cli_res.exit_code == 0
    assert "lake_mean_absolute_error" in cli_res.stdout


@pytest.mark.slow
def test_each_build_records_how_both_projections_did_against_the_vendor_and_status_shows_it(
    league_build: LeagueBuild, tmp_path: Path, run_cli
):
    lake = league_build.copy_to(tmp_path).lake
    pf = pl.read_parquet(lake.gold_features_dir / "player_game_features.parquet")
    played = pf.filter(pl.col("is_played") & (pl.col("season") >= PROJECTION_MIN_SEASON))
    inactive_target = _eligible_rows_of_last_played_week(pf).filter(pl.col("is_listed_starter")).row(0, named=True)
    _edit_features(
        lake,
        edit_player=lambda df: df.with_columns(
            pl.when(
                (pl.col("game_id") == inactive_target["game_id"]) & (pl.col("gsis_id") == inactive_target["gsis_id"])
            )
            .then(pl.lit(True))
            .otherwise(pl.col("is_gameday_inactive"))
            .alias("is_gameday_inactive")
        ),
    )
    lake.silver_dfs_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({"slate_id": ["main"], "format": ["classic"], "is_main": [True]}).write_parquet(
        lake.silver_dfs_dir / "dfs_slate.parquet"
    )
    played.select(
        pl.lit("main").alias("slate_id"),
        pl.col("game_id"),
        pl.col("gsis_id"),
        pl.col("team"),
        pl.col("classic_position").alias("position"),
        (pl.col("realized_draftkings_offense_points") + 0.25).alias("at_slate_lock_projection"),
    ).write_parquet(lake.silver_dfs_dir / "dfs_vendor_projection.parquet")

    assert build_projection_tables(lake).published
    quality = lake.load_layer_report("projections")
    assert quality is not None
    vendor_check = next(check for check in quality.checks if check.name == "projections_vendor_comparison")
    assert vendor_check.severity == "warn"
    rows = {(row["skill_projection_column"], row["segment"]): row for row in vendor_check.sample_rows}
    assert {segment for _, segment in rows} == {"ALL", "QB", "RB", "WR", "TE"}
    assert vendor_check.failure_count == len(rows) == 10
    with_flags = rows[("projected_draftkings_offense_points", "ALL")]
    before = rows[("projected_before_inactives_draftkings_offense_points", "ALL")]
    published = compare_lake_vs_vendor_projections(lake).overall
    published_before = compare_lake_vs_vendor_projections(lake, before_inactives=True).overall
    assert with_flags["matched_rows"] == before["matched_rows"] == published.matched_rows == played.height
    assert with_flags["vendor_mean_absolute_error"] == before["vendor_mean_absolute_error"] == 0.25
    assert with_flags["lake_mean_absolute_error"] == round(published.lake_mean_absolute_error, 4)
    assert with_flags["mean_absolute_error_delta"] == round(published.mean_absolute_error_delta, 4) > 0.0
    assert with_flags["mean_absolute_error_delta_standard_error"] > 0.0
    assert before["lake_mean_absolute_error"] == round(published_before.lake_mean_absolute_error, 4)
    assert published_before.lake_mean_absolute_error != published.lake_mean_absolute_error

    status: CliResult = run_cli(lake.root_dir, "status", "--catalog", str(league_build.catalog_path))
    assert status.exit_code == 0
    assert "projections_vendor_comparison" in status.stdout

    pl.read_parquet(lake.silver_dfs_dir / "dfs_vendor_projection.parquet").rename(
        {"at_slate_lock_projection": "final_pre_kickoff_projection"}
    ).write_parquet(lake.silver_dfs_dir / "dfs_vendor_projection.parquet")
    assert build_projection_tables(lake).published
    quality = lake.load_layer_report("projections")
    assert quality is not None
    unusable = next(check for check in quality.checks if check.name == "projections_vendor_comparison")
    assert (unusable.severity, unusable.failure_count, unusable.sample_rows) == ("warn", 1, [])


@pytest.mark.slow
def test_build_projections_tracks_dfs_pregame_roster_changes_without_features_rebuild(
    baseline_projections_lake: LakeStore, tmp_path: Path
):
    lake = _copy_lake(baseline_projections_lake, tmp_path)
    initial_state = lake.load_layer_state("projections")
    assert initial_state is not None and initial_state.extra_inputs == {}
    assert not (lake.root_dir / "_cache" / "gold_projections").exists()
    assert layer.layer_needs_rebuild(lake, PROJECTIONS_LAYER_SPEC) is None
    assert verify_projection_tables(lake) == (2, [])

    proj_state_path = lake.manifest_dir / "projections_state.json"
    legacy_payload = json.loads(proj_state_path.read_text(encoding="utf-8"))
    legacy_payload.pop("extra_inputs", None)
    proj_state_path.write_text(json.dumps(legacy_payload), encoding="utf-8")
    loaded_legacy = lake.load_layer_state("projections")
    assert isinstance(loaded_legacy, ProjectionsState) and loaded_legacy.extra_inputs == {}
    assert layer.layer_needs_rebuild(lake, PROJECTIONS_LAYER_SPEC) is None
    assert verify_projection_tables(lake) == (2, [])

    pf = pl.read_parquet(lake.features_dir / "player_game_features.parquet")
    eligible_last = _eligible_rows_of_last_played_week(pf)
    assert len(eligible_last) >= 2
    first_target = eligible_last.row(0, named=True)
    second_target = eligible_last.row(1, named=True)
    roster_path = _write_roster(lake, [_roster_row(first_target)])

    assert layer.layer_needs_rebuild(lake, PROJECTIONS_LAYER_SPEC) is not None
    assert verify_projection_tables(lake)[1]
    with pytest.raises(ValueError):
        create_snapshot(lake, name="blocked_proj_extra")
    summary2 = build_projection_tables(lake)
    assert summary2.published
    assert not (lake.root_dir / "_cache" / "gold_projections").exists()
    assert summary2.table_changes
    assert all("projection_run_id" not in change.changed_columns for change in summary2.table_changes.values())
    state2 = lake.load_layer_state("projections")
    assert state2 is not None
    assert state2.extra_inputs == {"silver/dfs/dfs_pregame_roster.parquet": compute_file_sha256(roster_path)}
    assert layer.layer_needs_rebuild(lake, PROJECTIONS_LAYER_SPEC) is None
    assert verify_projection_tables(lake) == (2, [])

    pp2 = pl.read_parquet(lake.gold_projections_dir / "player_game_projections.parquet")
    row_first = pp2.filter(
        (pl.col("game_id") == first_target["game_id"]) & (pl.col("gsis_id") == first_target["gsis_id"])
    ).row(0, named=True)
    assert row_first["projected_draftkings_offense_points"] == 0.0
    assert row_first["projected_before_inactives_draftkings_offense_points"] > 0.0
    assert row_first["projection_as_of_utc"] == first_target["kickoff_utc"] - timedelta(minutes=90)

    _write_roster(lake, [_roster_row(first_target), _roster_row(second_target)])

    assert layer.layer_needs_rebuild(lake, PROJECTIONS_LAYER_SPEC) is not None
    assert verify_projection_tables(lake)[1]
    summary3 = build_projection_tables(lake)
    assert summary3.published
    assert layer.layer_needs_rebuild(lake, PROJECTIONS_LAYER_SPEC) is None
    assert verify_projection_tables(lake) == (2, [])
    state3 = lake.load_layer_state("projections")
    assert state3 is not None
    assert state3.extra_inputs == {"silver/dfs/dfs_pregame_roster.parquet": compute_file_sha256(roster_path)}

    slate_path = lake.silver_dfs_dir / "dfs_slate.parquet"
    pl.DataFrame({"slate_id": ["main"], "format": ["classic"], "is_main": [True]}).write_parquet(slate_path)
    assert layer.layer_needs_rebuild(lake, PROJECTIONS_LAYER_SPEC) is not None
    assert verify_projection_tables(lake)[1]
    assert build_projection_tables(lake).published
    state4 = lake.load_layer_state("projections")
    assert state4 is not None
    assert state4.extra_inputs == {
        "silver/dfs/dfs_pregame_roster.parquet": compute_file_sha256(roster_path),
        "silver/dfs/dfs_slate.parquet": compute_file_sha256(slate_path),
    }

    roster_path.unlink()
    slate_path.unlink()
    assert layer.layer_needs_rebuild(lake, PROJECTIONS_LAYER_SPEC) is not None
    assert verify_projection_tables(lake)[1]


@pytest.mark.slow
def test_create_snapshot_blocks_when_dfs_pregame_roster_added_with_valid_dfs_state(
    baseline_projections_lake: LakeStore, tmp_path: Path
):
    lake = _copy_lake(baseline_projections_lake, tmp_path)
    initial_state = lake.load_layer_state("projections")
    assert initial_state is not None and initial_state.extra_inputs == {}

    pf = pl.read_parquet(lake.features_dir / "player_game_features.parquet")
    roster_path = _write_roster(lake, [_roster_row(_eligible_rows_of_last_played_week(pf).row(0, named=True))])
    lake.save_layer_state(
        "dfs_silver",
        DfsSilverState(
            run_id="dfs_valid_1",
            built_at="2026-12-03T12:00:00Z",
            bronze_stat_api_inputs={},
            silver_nfl_inputs={},
            tables={
                "dfs_pregame_roster": CoreTableRecord(
                    rows=1,
                    files={"silver/dfs/dfs_pregame_roster.parquet": compute_file_sha256(roster_path)},
                )
            },
            code_sha256=hash_silver_dfs_code(),
        ),
    )

    with pytest.raises(ValueError) as exc_info:
        create_snapshot(lake, name="blocked_valid_dfs_state")
    assert "dfs_pregame_roster.parquet" in str(exc_info.value)

    summary = build_projection_tables(lake)
    assert summary.published
    snap = create_snapshot(lake, name="unblocked_valid_dfs_state")
    assert snap.snapshot_id == "unblocked_valid_dfs_state"


@pytest.mark.slow
def test_nonfinite_float_in_team_or_player_projections_fails_check(
    league_build: LeagueBuild, baseline_projections_lake: LakeStore, tmp_path: Path
):
    base_runner = _copy_baseline_projections_runner(baseline_projections_lake)
    for table_file, column, bad_value, expected_table in (
        ("team_game_projections.parquet", "projected_draftkings_dst_points", float("nan"), "team_game_projections"),
        (
            "player_game_projections.parquet",
            "projected_draftkings_offense_points",
            float("inf"),
            "player_game_projections",
        ),
    ):
        case_lake = league_build.copy_to(tmp_path / expected_table).lake

        def runner(
            features_dir: Path,
            staged_dir: Path,
            projection_run_id: str,
            model_id: str,
            *,
            _table_file: str = table_file,
            _column: str = column,
            _bad_value: float = bad_value,
        ) -> dict[str, int]:
            counts = base_runner(features_dir, staged_dir, projection_run_id, model_id)
            target_path = staged_dir / _table_file
            pl.read_parquet(target_path).with_row_index("row_idx").with_columns(
                pl.when(pl.col("row_idx") == 0)
                .then(pl.lit(_bad_value, dtype=pl.Float64))
                .otherwise(pl.col(_column))
                .alias(_column)
            ).drop("row_idx").write_parquet(target_path)
            return counts

        with pytest.raises(ProjectionsBuildFailed) as exc_info:
            build_projection_tables(case_lake, model_runner=runner)
        assert exc_info.value.layer == "gold/projections"
        assert not case_lake.projections_dir.exists()
        assert exc_info.value.report is not None
        range_outcomes = [
            outcome
            for outcome in exc_info.value.report.errors
            if outcome.name == "projections_no_nonfinite_floats_and_valid_ranges"
        ]
        assert len(range_outcomes) == 1
        assert (expected_table, column, "1") in range_outcomes[0].sample_rows


@pytest.mark.slow
def test_projections_multi_worker_budget_matches_single_worker_bit_for_bit(league_build: LeagueBuild, tmp_path: Path):
    fixed_as_of = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
    seq_dir = tmp_path / "wf_seq"
    par_dir = tmp_path / "wf_par"
    run_walk_forward_projection_model(
        league_build.lake.features_dir,
        seq_dir,
        "run_parity",
        live_as_of_utc=fixed_as_of,
        budget=ExecutionBudget(max_threads=1),
    )
    run_walk_forward_projection_model(
        league_build.lake.features_dir,
        par_dir,
        "run_parity",
        live_as_of_utc=fixed_as_of,
        budget=ExecutionBudget(max_threads=2),
    )
    for table_name in PROJECTION_TABLE_NAMES:
        seq_path = seq_dir / f"{table_name}.parquet"
        par_path = par_dir / f"{table_name}.parquet"
        assert compute_file_sha256(seq_path) == compute_file_sha256(par_path)
        pl_testing.assert_frame_equal(pl.read_parquet(seq_path), pl.read_parquet(par_path))

    lake_seq = league_build.copy_to(tmp_path / "lake_seq").lake
    lake_par = league_build.copy_to(tmp_path / "lake_par").lake
    summary_seq = build_projection_tables(lake_seq, budget=ExecutionBudget(max_threads=1))
    summary_par = build_projection_tables(lake_par, budget=ExecutionBudget(max_threads=2))
    assert summary_seq.published and summary_seq.check_report.passed
    assert summary_par.published and summary_par.check_report.passed
    for table_name in PROJECTION_TABLE_NAMES:
        frame_seq = pl.read_parquet(lake_seq.projections_dir / f"{table_name}.parquet").drop(
            ["projection_as_of_utc", "before_inactives_as_of_utc"]
        )
        frame_par = pl.read_parquet(lake_par.projections_dir / f"{table_name}.parquet").drop(
            ["projection_as_of_utc", "before_inactives_as_of_utc"]
        )
        pl_testing.assert_frame_equal(frame_seq, frame_par)


def _find_xdist_worker_refs(source: str) -> list[int]:
    lines = {
        node.lineno
        for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.Constant) and isinstance(node.value, str) and "PYTEST_XDIST_WORKER" in node.value
    }
    for lineno, line in enumerate(source.splitlines(), start=1):
        if "PYTEST_XDIST_WORKER" in line:
            lines.add(lineno)
    return sorted(lines)


def test_no_pytest_xdist_worker_references_in_nfl_lake():
    package_dir = Path(nfl_lake.__file__).parent
    offenders: list[str] = []
    for module_path in sorted(package_dir.rglob("*.py")):
        lines = _find_xdist_worker_refs(module_path.read_text(encoding="utf-8"))
        for lineno in lines:
            offenders.append(f"{module_path.relative_to(package_dir.parent).as_posix()}:{lineno}")
    assert not offenders
    assert _find_xdist_worker_refs('worker = os.environ.get("PYTEST_XDIST_WORKER")\n') == [1]


@pytest.mark.slow
def test_component_contract_columns_qb_deltas_injury_drag_and_bonus_probabilities(
    baseline_projections_lake: LakeStore,
):
    lake = baseline_projections_lake
    tp = pl.read_parquet(lake.projections_dir / "team_game_projections.parquet")
    pp = pl.read_parquet(lake.projections_dir / "player_game_projections.parquet")

    expected_team_cols = {
        "is_designated_home",
        "projected_team_plays",
        "projected_team_pass_rate",
        "projected_team_pass_attempts",
        "projected_team_sack_rate",
        "projected_team_carries",
        "projected_team_points",
        "projected_opponent_points",
        "projected_qb_out_team_plays_delta",
        "projected_qb_out_team_pass_rate_delta",
        "projected_qb_out_team_sack_rate_delta",
        "projected_qb_out_team_offense_points_delta",
        "projected_dst_sacks",
        "projected_dst_interceptions",
        "projected_dst_fumble_recoveries",
        "projected_dst_touchdowns",
        "projected_dst_safeties",
        "projected_dst_points_allowed",
        "projected_dst_points_allowed_standard_deviation",
        "projected_draftkings_dst_points",
        "projected_draftkings_dst_points_standard_deviation",
    }
    assert expected_team_cols <= set(tp.columns)

    expected_player_cols = {
        "projected_plays_offense_probability",
        "projected_before_inactives_plays_offense_probability",
        "projected_injury_drag_multiplier",
        "projected_target_share_logit",
        "projected_carry_share_logit",
        "projected_air_yards_share",
        "projected_air_yards_per_target",
        "projected_yards_after_catch_per_reception",
        "projected_redzone_target_share",
        "projected_goalline_carry_share",
        "projected_catch_rate",
        "projected_yards_per_target",
        "projected_receiving_td_per_target",
        "projected_yards_per_carry",
        "projected_rushing_td_per_carry",
        "projected_qb_rushing_yards_if_plays",
        "projected_qb_rushing_touchdown_rate_per_carry",
        "projected_pass_attempts_share",
        "projected_yards_per_attempt",
        "projected_passing_td_per_attempt",
        "projected_interception_per_attempt",
        "projected_fumble_lost_rate",
        "projected_two_point_rate",
        "projected_special_teams_td_rate",
        "projected_hit_300_passing_yards_probability",
        "projected_hit_100_rushing_yards_probability",
        "projected_hit_100_receiving_yards_probability",
        "projected_draftkings_offense_points_if_plays",
        "projected_draftkings_offense_points",
        "projected_before_inactives_draftkings_offense_points",
    }
    assert expected_player_cols <= set(pp.columns)

    assert pp.select(pl.col("projected_injury_drag_multiplier").min()).item() > 0.0
    assert pp.select(pl.col("projected_injury_drag_multiplier").max()).item() <= 1.0
    assert (
        pp.filter(pl.col("classic_position") != "QB")
        .select(pl.col("projected_qb_rushing_yards_if_plays").abs().max())
        .item()
        == 0.0
    )
    assert (
        pp.filter(pl.col("classic_position") == "QB")
        .select(pl.col("projected_hit_300_passing_yards_probability").max())
        .item()
        > 0.0
    )
    assert (
        pp.filter(pl.col("classic_position").is_in(["WR", "TE"]))
        .select(pl.col("projected_hit_100_receiving_yards_probability").max())
        .item()
        > 0.0
    )
    assert (
        pp.filter(pl.col("classic_position") == "RB")
        .select(pl.col("projected_hit_100_rushing_yards_probability").max())
        .item()
        > 0.0
    )


@pytest.mark.slow
def test_comparison_deduplicates_multi_slate_entities_and_computes_week_clustered_se(
    baseline_projections_lake: LakeStore, tmp_path: Path
):
    lake = _copy_lake(baseline_projections_lake, tmp_path)
    pp = pl.read_parquet(lake.gold_projections_dir / "player_game_projections.parquet")
    tp = pl.read_parquet(lake.gold_projections_dir / "team_game_projections.parquet")
    pf = pl.read_parquet(lake.gold_features_dir / "player_game_features.parquet")
    tf = pl.read_parquet(lake.gold_features_dir / "team_game_features.parquet")

    played_p = pp.join(
        pf.filter(pl.col("is_played")).select(["game_id", "gsis_id", "realized_draftkings_offense_points"]),
        on=["game_id", "gsis_id"],
    )
    played_t = tp.join(
        tf.filter(pl.col("is_played")).select(["game_id", "team", "realized_draftkings_dst_points"]),
        on=["game_id", "team"],
    )
    weeks = played_t.select(["season", "week"]).unique().sort(["season", "week"])
    assert weeks.height >= 2

    slates = pl.concat(
        [
            weeks.with_columns(
                (
                    pl.lit(f"{prefix}_")
                    + pl.col("season").cast(pl.String)
                    + pl.lit("_w")
                    + pl.col("week").cast(pl.String)
                ).alias("slate_id"),
                pl.lit("classic").alias("format"),
                pl.lit(is_main).alias("is_main"),
            )
            for prefix, is_main in (("main", True), ("early", False), ("afternoon", False))
        ]
    )

    vendor_frames: list[pl.DataFrame] = []
    for prefix, shift in (("main", 0.5), ("early", 5.0), ("afternoon", 9.0)):
        sub_slates = slates.filter(pl.col("slate_id").str.starts_with(f"{prefix}_")).select(
            ["season", "week", "slate_id"]
        )
        vendor_frames.append(
            played_p.join(sub_slates, on=["season", "week"]).select(
                pl.col("slate_id"),
                pl.col("game_id"),
                pl.col("gsis_id"),
                pl.col("team"),
                pl.col("classic_position").alias("position"),
                (pl.col("realized_draftkings_offense_points") + pl.col("week").cast(pl.Float64) * 0.1 + shift).alias(
                    "at_slate_lock_projection"
                ),
            )
        )
        vendor_frames.append(
            played_t.join(sub_slates, on=["season", "week"]).select(
                pl.col("slate_id"),
                pl.col("game_id"),
                pl.lit(None, dtype=pl.String).alias("gsis_id"),
                pl.col("team"),
                pl.lit("DST").alias("position"),
                (pl.col("realized_draftkings_dst_points") + pl.col("week").cast(pl.Float64) * 0.1 + shift).alias(
                    "at_slate_lock_projection"
                ),
            )
        )

    dfs_dir = lake.silver_dfs_dir
    dfs_dir.mkdir(parents=True, exist_ok=True)
    slates.write_parquet(dfs_dir / "dfs_slate.parquet")
    pl.concat(vendor_frames).write_parquet(dfs_dir / "dfs_vendor_projection.parquet")

    main_report = compare_lake_vs_vendor_projections(lake, main_slate_only=True)
    all_report = compare_lake_vs_vendor_projections(lake, main_slate_only=False)
    expected_rows = played_p.height + played_t.height
    assert main_report.overall.matched_rows == expected_rows
    assert all_report.overall.matched_rows == expected_rows
    assert all_report.overall.vendor_mean_absolute_error == pytest.approx(
        main_report.overall.vendor_mean_absolute_error, abs=1e-12
    )

    skill_deltas = played_p.select(
        pl.col("season"),
        pl.col("week"),
        (
            (pl.col("projected_draftkings_offense_points") - pl.col("realized_draftkings_offense_points")).abs()
            - (pl.col("week").cast(pl.Float64) * 0.1 + 0.5).abs()
        ).alias("delta"),
    )
    dst_deltas = played_t.select(
        pl.col("season"),
        pl.col("week"),
        (
            (pl.col("projected_draftkings_dst_points") - pl.col("realized_draftkings_dst_points")).abs()
            - (pl.col("week").cast(pl.Float64) * 0.1 + 0.5).abs()
        ).alias("delta"),
    )
    all_deltas = pl.concat([skill_deltas, dst_deltas])
    mean_d = float(all_deltas["delta"].mean())
    n_total = float(all_deltas.height)
    clusters = all_deltas.group_by(["season", "week"]).agg(
        pl.len().alias("ng"),
        pl.col("delta").sum().alias("sg"),
    )
    g_count = float(clusters.height)
    centered_sq = float(clusters.select(((pl.col("sg") - pl.col("ng").cast(pl.Float64) * mean_d) ** 2).sum()).item())
    expected_se = float(np.sqrt((g_count / (g_count - 1.0)) * centered_sq / (n_total * n_total)))
    assert all_report.overall.mean_absolute_error_delta_standard_error == pytest.approx(expected_se, abs=1e-10)
    assert all(row.mean_absolute_error_delta_standard_error > 0.0 for row in all_report.by_week)


@pytest.mark.slow
def test_roster_anomalous_count_guard_and_qb_only_starter_lock_override(league_build: LeagueBuild, tmp_path: Path):
    lake = league_build.copy_to(tmp_path).lake
    pf = pl.read_parquet(lake.features_dir / "player_game_features.parquet")
    last_week = _eligible_rows_of_last_played_week(pf)
    wrs = last_week.filter((pl.col("classic_position") == "WR") & pl.col("is_listed_starter")).unique(
        subset=["game_id"], keep="first", maintain_order=True
    )
    assert wrs.height >= 2
    anomalous_wr, normal_wr = wrs.row(0, named=True), wrs.row(1, named=True)

    last_week_updated = last_week
    qb_game_rows = last_week_updated.filter(
        (pl.col("classic_position") == "QB")
        & (~pl.col("game_id").is_in([anomalous_wr["game_id"], normal_wr["game_id"]]))
    ).sort(["game_id", "team", "position_order_rank", "gsis_id"])
    qb_team = (
        qb_game_rows.group_by(["game_id", "team"])
        .agg(pl.len().alias("n"), pl.col("is_projected_starting_qb").any().alias("has_starter"))
        .filter((pl.col("n") >= 2) & pl.col("has_starter"))
        .sort(["game_id", "team"])
        .row(0, named=True)
    )
    team_qbs = qb_game_rows.filter((pl.col("game_id") == qb_team["game_id"]) & (pl.col("team") == qb_team["team"]))
    qb_starter = team_qbs.filter(pl.col("is_projected_starting_qb")).row(0, named=True)
    qb_backup = team_qbs.filter(~pl.col("is_projected_starting_qb")).row(0, named=True)

    rb_game_rows = last_week_updated.filter(
        (pl.col("classic_position") == "RB")
        & (pl.col("report_status").is_null())
        & (pl.col("prior_offense_games_l8") > 0)
        & (~pl.col("game_id").is_in([anomalous_wr["game_id"], normal_wr["game_id"], qb_team["game_id"]]))
    ).sort(["game_id", "team", "position_order_rank", "gsis_id"])
    rb_team = (
        rb_game_rows.group_by(["game_id", "team"])
        .agg(pl.len().alias("n"), pl.col("is_listed_starter").any().alias("has_starter"))
        .filter((pl.col("n") >= 2) & pl.col("has_starter"))
        .sort(["game_id", "team"])
        .row(0, named=True)
    )
    team_rbs = rb_game_rows.filter((pl.col("game_id") == rb_team["game_id"]) & (pl.col("team") == rb_team["team"]))
    rb_starter = team_rbs.filter(pl.col("is_listed_starter")).row(0, named=True)
    rb_backup = team_rbs.filter(~pl.col("is_listed_starter")).row(0, named=True)

    earlier_qbs = pf.filter(
        pl.col("is_played")
        & (pl.col("season") >= PROJECTION_MIN_SEASON)
        & (pl.col("kickoff_utc") < last_week_updated["kickoff_utc"].min())
        & (pl.col("classic_position") == "QB")
    ).select(
        pl.col("game_id"),
        pl.col("gsis_id"),
        pl.col("team"),
        pl.when(pl.col("realized_played_offense_snap").fill_null(False))
        .then(pl.lit("Active"))
        .otherwise(pl.lit("Inactive"))
        .alias("active_status"),
        pl.col("is_projected_starting_qb").fill_null(False).alias("is_starter"),
        pl.col("kickoff_utc"),
        pl.col("kickoff_utc").alias("slate_start_time_utc"),
        pl.lit(True).alias("known_at_main_lock"),
    )

    anomalous_filler = [
        {
            "game_id": anomalous_wr["game_id"],
            "gsis_id": f"SYN-ACT-{i:03d}",
            "team": anomalous_wr["team"],
            "active_status": "Active",
            "is_starter": False,
            "kickoff_utc": anomalous_wr["kickoff_utc"],
            "slate_start_time_utc": anomalous_wr["kickoff_utc"],
            "known_at_main_lock": True,
        }
        for i in range(100)
    ]

    _edit_features(
        lake,
        edit_player=lambda df: df.with_columns(
            pl.when(
                ((pl.col("game_id") == anomalous_wr["game_id"]) & (pl.col("gsis_id") == anomalous_wr["gsis_id"]))
                | ((pl.col("game_id") == normal_wr["game_id"]) & (pl.col("gsis_id") == normal_wr["gsis_id"]))
            )
            .then(pl.lit("Questionable"))
            .otherwise(pl.col("report_status"))
            .alias("report_status"),
            pl.when((pl.col("game_id") == normal_wr["game_id"]) & (pl.col("gsis_id") == normal_wr["gsis_id"]))
            .then(pl.lit(True))
            .when((pl.col("game_id") == qb_starter["game_id"]) & (pl.col("gsis_id") == qb_starter["gsis_id"]))
            .then(pl.lit(True))
            .otherwise(pl.col("is_gameday_inactive"))
            .alias("is_gameday_inactive"),
            pl.when((pl.col("game_id") == normal_wr["game_id"]) & (pl.col("gsis_id") == normal_wr["gsis_id"]))
            .then(pl.lit(0.0))
            .otherwise(pl.col("realized_draftkings_offense_points"))
            .alias("realized_draftkings_offense_points"),
            pl.when((pl.col("game_id") == normal_wr["game_id"]) & (pl.col("gsis_id") == normal_wr["gsis_id"]))
            .then(pl.lit(False))
            .otherwise(pl.col("realized_played_offense_snap"))
            .alias("realized_played_offense_snap"),
        ),
    )

    _write_roster(
        lake,
        [
            *earlier_qbs.to_dicts(),
            *anomalous_filler,
            _roster_row(anomalous_wr),
            {**_roster_row(rb_starter), "active_status": "Active", "is_starter": False},
            {**_roster_row(rb_backup), "active_status": "Active", "is_starter": True},
        ],
    )

    summary = build_projection_tables(lake)
    assert summary.published and summary.check_report.passed
    pp = pl.read_parquet(lake.projections_dir / "player_game_projections.parquet")

    def row_of(target: dict) -> dict:
        return pp.filter((pl.col("game_id") == target["game_id"]) & (pl.col("gsis_id") == target["gsis_id"])).row(
            0, named=True
        )

    anomalous_proj = row_of(anomalous_wr)
    normal_proj = row_of(normal_wr)
    assert anomalous_proj["projected_draftkings_offense_points"] > 0.0
    assert normal_proj["projected_draftkings_offense_points"] == 0.0
    assert normal_proj["projected_before_inactives_draftkings_offense_points"] > 0.0

    qb_starter_proj = row_of(qb_starter)
    qb_backup_proj = row_of(qb_backup)
    assert qb_starter_proj["projected_draftkings_offense_points"] == 0.0
    assert qb_starter_proj["projected_before_inactives_draftkings_offense_points"] > 0.0
    qb_team_qbs = pp.filter(
        (pl.col("game_id") == qb_team["game_id"])
        & (pl.col("team") == qb_team["team"])
        & (pl.col("classic_position") == "QB")
    )
    assert float(qb_team_qbs["projected_plays_offense_probability"].sum()) >= 1.0 - 1e-6
    assert float(
        (qb_team_qbs["projected_plays_offense_probability"] * qb_team_qbs["projected_pass_attempts_share"]).sum()
    ) == pytest.approx(1.0, abs=1e-6)
    assert qb_backup_proj["projected_plays_offense_probability"] >= 0.98
    assert qb_backup_proj["projected_pass_attempts_share"] >= 0.98
    assert (
        qb_backup_proj["projected_draftkings_offense_points"]
        > (qb_backup_proj["projected_before_inactives_draftkings_offense_points"])
    )

    rb_starter_proj = row_of(rb_starter)
    rb_backup_proj = row_of(rb_backup)
    assert rb_starter_proj["projected_draftkings_offense_points"] == pytest.approx(
        rb_starter_proj["projected_before_inactives_draftkings_offense_points"], abs=1e-12
    )
    assert rb_backup_proj["projected_draftkings_offense_points"] == pytest.approx(
        rb_backup_proj["projected_before_inactives_draftkings_offense_points"], abs=1e-12
    )


@pytest.mark.slow
def test_available_effective_ranking_promotes_backup_when_starter_inactive(league_build: LeagueBuild, tmp_path: Path):
    lake = league_build.copy_to(tmp_path).lake
    pf = pl.read_parquet(lake.features_dir / "player_game_features.parquet")
    last_week = _eligible_rows_of_last_played_week(pf)
    rbs = last_week.filter(pl.col("classic_position") == "RB").sort(
        ["game_id", "team", "position_order_rank", "gsis_id"]
    )
    rb_team = (
        rbs.group_by(["game_id", "team"])
        .agg(pl.len().alias("n"), pl.col("is_listed_starter").any().alias("has_starter"))
        .filter((pl.col("n") >= 2) & pl.col("has_starter"))
        .sort(["game_id", "team"])
        .row(0, named=True)
    )
    team_rbs = rbs.filter((pl.col("game_id") == rb_team["game_id"]) & (pl.col("team") == rb_team["team"]))
    rb1 = team_rbs.filter(pl.col("is_listed_starter")).row(0, named=True)
    rb2 = team_rbs.filter(~pl.col("is_listed_starter")).row(0, named=True)

    _edit_features(
        lake,
        edit_player=lambda df: df.with_columns(
            pl.when((pl.col("game_id") == rb1["game_id"]) & (pl.col("gsis_id") == rb1["gsis_id"]))
            .then(pl.lit(True))
            .otherwise(pl.col("is_gameday_inactive"))
            .alias("is_gameday_inactive")
        ),
    )
    summary = build_projection_tables(lake)
    assert summary.published and summary.check_report.passed
    pp = pl.read_parquet(lake.projections_dir / "player_game_projections.parquet")

    rb1_proj = pp.filter((pl.col("game_id") == rb1["game_id"]) & (pl.col("gsis_id") == rb1["gsis_id"])).row(
        0, named=True
    )
    rb2_proj = pp.filter((pl.col("game_id") == rb2["game_id"]) & (pl.col("gsis_id") == rb2["gsis_id"])).row(
        0, named=True
    )
    assert rb1_proj["projected_draftkings_offense_points"] == 0.0
    assert (
        rb2_proj["projected_draftkings_offense_points"]
        > (rb2_proj["projected_before_inactives_draftkings_offense_points"])
    )


@pytest.mark.slow
def test_four_week_block_walk_forward_respects_block_boundaries_and_prior_oos_meta_weights(
    league_build: LeagueBuild, tmp_path: Path
):
    features_dir = league_build.lake.features_dir
    tf = pl.read_parquet(features_dir / "team_game_features.parquet")
    block_w1_game = (
        tf.filter(pl.col("is_played") & (pl.col("season") == 2025) & (pl.col("week") == 1))
        .sort(["kickoff_utc", "game_id"])
        .row(0, named=True)
    )
    changed_dir = _features_with_one_games_results_changed(
        features_dir, tmp_path / "changed_w1", block_w1_game["game_id"], leak_results_into_a_feature=False
    )
    base_out = _run_model(features_dir, tmp_path / "base_out")
    changed_out = _run_model(changed_dir, tmp_path / "changed_out")

    same_block_rows = (pl.col("season") == 2025) & (pl.col("week").is_in([1, 2, 3, 4]))
    assert _rows_that_differ(base_out, changed_out, same_block_rows) == 0

    next_block_rows = (pl.col("season") == 2025) & (pl.col("week") >= 5)
    assert _rows_that_differ(base_out, changed_out, next_block_rows) > 0


@pytest.mark.slow
def test_negative_checkdown_air_yards_per_target_builds_and_handles_cli_error(
    league_build: LeagueBuild, tmp_path: Path, run_cli
):
    lake = league_build.copy_to(tmp_path / "neg_adot").lake
    _edit_features(
        lake,
        edit_player=lambda df: df.with_columns(
            pl.when(
                (pl.col("classic_position") == "RB")
                & pl.col("on_active_roster")
                & (pl.col("report_status").fill_null("") != "Out")
            )
            .then(pl.lit(-1.5))
            .otherwise(pl.col("average_depth_of_target_l8"))
            .alias("average_depth_of_target_l8")
        ),
    )
    summary = build_projection_tables(lake)
    assert summary.published and summary.check_report.passed
    pp = pl.read_parquet(lake.projections_dir / "player_game_projections.parquet")
    assert float(pp["projected_air_yards_per_target"].min()) == pytest.approx(-1.5)

    empty_lake = tmp_path / "empty_lake"
    empty_lake.mkdir()
    cli_fail: CliResult = run_cli(empty_lake, "gold", "build", "projections")
    assert cli_fail.exit_code == 1
    assert "gold/projections" in cli_fail.output


def test_projection_research_config_validation_bounds_and_sha256():
    cfg = ProjectionResearchConfig()
    assert cfg.recency_half_life_seasons == 2.0
    assert cfg.offseason_ewma_decay == 0.65
    assert cfg.tree_complexity_scale == 1.0
    assert cfg.glm_l2_scale == 1.0
    assert cfg.share_softmax_temp == 1.0
    assert cfg.bench_tail_share_floor == 0.005
    assert cfg.qb_out_epa_scale == 1.0

    base_sha = cfg.sha256()
    assert len(base_sha) == 64
    assert base_sha == ProjectionResearchConfig().sha256()

    with pytest.raises(ValidationError):
        cfg.glm_l2_scale = 2.0
    with pytest.raises(ValidationError):
        ProjectionResearchConfig(unknown_knob=1.0)
    with pytest.raises(ValidationError):
        ProjectionResearchConfig(recency_half_life_seasons="2.0")

    knobs = {
        "recency_half_life_seasons": (1.5, 0.5, 6.0),
        "offseason_ewma_decay": (0.75, 0.2, 0.95),
        "tree_complexity_scale": (0.8, 0.4, 1.6),
        "glm_l2_scale": (2.5, 0.1, 6.0),
        "share_softmax_temp": (1.2, 0.5, 1.8),
        "bench_tail_share_floor": (0.01, 0.0005, 0.03),
        "qb_out_epa_scale": (1.25, 0.4, 1.6),
    }
    for field, (valid, too_low, too_high) in knobs.items():
        assert ProjectionResearchConfig(**{field: valid}).sha256() != base_sha
        with pytest.raises(ValidationError):
            ProjectionResearchConfig(**{field: too_low})
        with pytest.raises(ValidationError):
            ProjectionResearchConfig(**{field: too_high})


def test_vendor_comparison_holdout_fence_and_ring_overflow_exclusion(tmp_path: Path):
    lake = LakeStore(tmp_path / "lake")
    lake.gold_features_dir.mkdir(parents=True, exist_ok=True)
    lake.gold_projections_dir.mkdir(parents=True, exist_ok=True)
    lake.silver_dfs_dir.mkdir(parents=True, exist_ok=True)

    ko_w12 = datetime(2026, 11, 29, 18, 0, tzinfo=UTC)
    ko_w13 = datetime(2026, 12, 6, 18, 0, tzinfo=UTC)
    pl.DataFrame(
        {
            "game_id": ["2026_12_A_B", "2026_13_C_D"],
            "team": ["A", "C"],
            "opponent": ["B", "D"],
            "season": [2026, 2026],
            "week": [12, 13],
            "game_type": ["REG", "REG"],
            "kickoff_utc": [ko_w12, ko_w13],
            "is_played": [True, True],
            "realized_draftkings_dst_points": [8.0, 6.0],
        }
    ).write_parquet(lake.gold_features_dir / "team_game_features.parquet")
    pl.DataFrame(
        {
            "game_id": ["2026_12_A_B", "2026_13_C_D"],
            "team": ["A", "C"],
            "season": [2026, 2026],
            "week": [12, 13],
            "projected_draftkings_dst_points": [7.5, 6.5],
        }
    ).write_parquet(lake.gold_projections_dir / "team_game_projections.parquet")

    pl.DataFrame(
        {
            "game_id": ["2026_12_A_B", "2026_12_A_B", "2026_13_C_D"],
            "gsis_id": ["00-P1", "00-P2", "00-P3"],
            "team": ["A", "A", "C"],
            "classic_position": ["WR", "WR", "WR"],
            "season": [2026, 2026, 2026],
            "week": [12, 12, 13],
            "is_played": [True, True, True],
            "on_active_roster": [True, True, True],
            "report_status": [None, None, None],
            "is_gameday_inactive": [False, False, False],
            "realized_draftkings_offense_points": [10.0, 10.0, 10.0],
        }
    ).write_parquet(lake.gold_features_dir / "player_game_features.parquet")
    pl.DataFrame(
        {
            "game_id": ["2026_12_A_B", "2026_12_A_B", "2026_13_C_D"],
            "gsis_id": ["00-P1", "00-P2", "00-P3"],
            "classic_position": ["WR", "WR", "WR"],
            "season": [2026, 2026, 2026],
            "week": [12, 12, 13],
            "projected_draftkings_offense_points": [10.0, 10.0, 20.0],
            "projected_before_inactives_draftkings_offense_points": [10.0, 10.0, 20.0],
        }
    ).write_parquet(lake.gold_projections_dir / "player_game_projections.parquet")

    pl.DataFrame({"slate_id": ["w12", "w13"], "format": ["classic", "classic"], "is_main": [True, True]}).write_parquet(
        lake.silver_dfs_dir / "dfs_slate.parquet"
    )
    pl.DataFrame(
        {
            "slate_id": ["w12", "w12", "w13"],
            "game_id": ["2026_12_A_B", "2026_12_A_B", "2026_13_C_D"],
            "gsis_id": ["00-P1", "00-P2", "00-P3"],
            "team": ["A", "A", "C"],
            "position": ["WR", "WR", "WR"],
            "at_slate_lock_projection": [12.0, 100.0, 10.0],
            "at_slate_lock_ring_overflow": [False, True, False],
        }
    ).write_parquet(lake.silver_dfs_dir / "dfs_vendor_projection.parquet")

    sealed = compare_lake_vs_vendor_projections(lake)
    assert sealed.overall.matched_rows == 1
    assert sealed.overall.lake_mean_absolute_error == pytest.approx(0.0)
    assert sealed.overall.vendor_mean_absolute_error == pytest.approx(2.0)
    assert [row.segment for row in sealed.by_week] == ["2026_W12"]

    with pytest.raises(ValueError):
        compare_lake_vs_vendor_projections(lake, max_eval_week=11)

    unsealed = compare_lake_vs_vendor_projections(lake, holdout_start_week=None)
    assert unsealed.overall.matched_rows == 2
    assert [row.segment for row in unsealed.by_week] == ["2026_W12", "2026_W13"]


@pytest.mark.slow
def test_config_two_phase_determinism_bernoulli_shares_joint_qb_and_holdout_fence(
    league_build: LeagueBuild, tmp_path: Path
):
    lake = league_build.copy_to(tmp_path / "base").lake
    pf = pl.read_parquet(lake.features_dir / "player_game_features.parquet")
    unplayed_rows = pf.filter(
        ~pl.col("is_played") & pl.col("on_active_roster") & (pl.col("report_status").fill_null("") != "Out")
    )
    unplayed_teams = (
        unplayed_rows.select(["game_id", "team"]).unique(maintain_order=True).sort(["game_id", "team"]).to_dicts()
    )
    assert len(unplayed_teams) >= 4
    team_u12, team_u13, zero_team, qb_uncertain_team = unplayed_teams[:4]
    target_unplayed = (
        unplayed_rows.filter(
            (pl.col("game_id") == team_u12["game_id"])
            & (pl.col("team") == team_u12["team"])
            & (pl.col("classic_position") == "WR")
        )
        .sort("gsis_id")
        .row(0, named=True)
    )

    def _expand_receivers_to(team_key: dict, target_count: int, prefix: str) -> list[pl.DataFrame]:
        cur = unplayed_rows.filter(
            (pl.col("game_id") == team_key["game_id"])
            & (pl.col("team") == team_key["team"])
            & pl.col("classic_position").is_in(["RB", "WR", "TE"])
        ).height
        template = pf.filter(
            (pl.col("game_id") == team_key["game_id"])
            & (pl.col("team") == team_key["team"])
            & (pl.col("classic_position") == "WR")
        ).head(1)
        return [
            template.with_columns(
                pl.lit(f"00-{prefix}{idx:02d}").alias("gsis_id"),
                pl.lit(f"Syn {prefix} {idx:02d}").alias("full_name"),
                pl.lit(False).alias("is_listed_starter"),
                pl.lit(10 + idx).cast(pf.schema["position_order_rank"]).alias("position_order_rank"),
            )
            for idx in range(max(0, target_count - cur))
        ]

    extra_wrs = [
        *_expand_receivers_to(team_u12, 12, "U12"),
        *_expand_receivers_to(team_u13, 13, "U13"),
    ]
    qb_uncertain_row = (
        unplayed_rows.filter(
            (pl.col("game_id") == qb_uncertain_team["game_id"])
            & (pl.col("team") == qb_uncertain_team["team"])
            & (pl.col("classic_position") == "QB")
            & pl.col("is_projected_starting_qb")
        )
        .sort("gsis_id")
        .row(0, named=True)
    )
    _edit_features(
        lake,
        edit_player=lambda df: pl.concat(
            [
                df.with_columns(
                    pl.when(
                        (
                            (pl.col("game_id") == target_unplayed["game_id"])
                            & (pl.col("gsis_id") == target_unplayed["gsis_id"])
                        )
                        | ((pl.col("game_id") == zero_team["game_id"]) & (pl.col("team") == zero_team["team"]))
                    )
                    .then(pl.lit(True))
                    .otherwise(pl.col("is_gameday_inactive"))
                    .alias("is_gameday_inactive"),
                    pl.when(
                        (pl.col("game_id") == qb_uncertain_row["game_id"])
                        & (pl.col("gsis_id") == qb_uncertain_row["gsis_id"])
                    )
                    .then(pl.lit("Doubtful"))
                    .otherwise(pl.col("report_status"))
                    .alias("report_status"),
                    pl.when(
                        (pl.col("game_id") == qb_uncertain_row["game_id"])
                        & (pl.col("team") == qb_uncertain_row["team"])
                    )
                    .then(pl.lit(True))
                    .otherwise(pl.col("injury_report_has_game_statuses"))
                    .alias("injury_report_has_game_statuses"),
                    pl.when(
                        (pl.col("game_id") == qb_uncertain_row["game_id"])
                        & (pl.col("gsis_id") == qb_uncertain_row["gsis_id"])
                    )
                    .then(pl.lit("Did Not Participate In Practice"))
                    .otherwise(pl.col("practice_status"))
                    .alias("practice_status"),
                    pl.when(
                        (pl.col("game_id") == qb_uncertain_row["game_id"])
                        & (pl.col("team") == qb_uncertain_row["team"])
                        & (pl.col("classic_position") == "QB")
                    )
                    .then(pl.lit(False))
                    .otherwise(pl.col("is_listed_starter"))
                    .alias("is_listed_starter"),
                    pl.when(
                        (pl.col("game_id") == qb_uncertain_row["game_id"])
                        & (pl.col("team") == qb_uncertain_row["team"])
                        & (pl.col("classic_position") == "QB")
                    )
                    .then(pl.lit(0))
                    .otherwise(pl.col("prior_offense_games_l8"))
                    .alias("prior_offense_games_l8"),
                    pl.when(
                        (pl.col("game_id") == qb_uncertain_row["game_id"])
                        & (pl.col("team") == qb_uncertain_row["team"])
                        & (pl.col("classic_position") == "QB")
                    )
                    .then(pl.lit(0.0))
                    .otherwise(pl.col("offense_snap_share_l8"))
                    .alias("offense_snap_share_l8"),
                ),
                *extra_wrs,
            ]
        ),
    )

    lake.silver_dfs_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({"slate_id": ["main"], "format": ["classic"], "is_main": [True]}).write_parquet(
        lake.silver_dfs_dir / "dfs_slate.parquet"
    )

    unplayed_min_ko = unplayed_rows["kickoff_utc"].min()
    live_as_of = unplayed_min_ko - timedelta(hours=2)
    default_cfg = ProjectionResearchConfig()
    summary_4 = build_projection_tables(
        lake,
        budget=ExecutionBudget(max_threads=4),
        config=default_cfg,
    )
    assert summary_4.published and summary_4.check_report.passed

    state_4 = lake.load_layer_state("projections")
    assert state_4 is not None
    assert state_4.config_sha256 == default_cfg.sha256()
    assert state_4.lightgbm_version == lgb.__version__
    assert state_4.xgboost_version == xgb.__version__
    assert "silver/dfs/dfs_slate.parquet" in state_4.extra_inputs

    acc_outcome = next(
        o for o in summary_4.check_report.outcomes if o.name == "projections_before_inactives_accuracy_summary"
    )
    assert all(row[1] > 0 for row in acc_outcome.sample_rows)

    pp = pl.read_parquet(lake.projections_dir / "player_game_projections.parquet")
    tp = pl.read_parquet(lake.projections_dir / "team_game_projections.parquet")
    assert (tp["projected_dst_blocked_kicks"] >= 0.0).all()
    assert (tp["projected_dst_two_point_returns"] >= 0.0).all()

    unplayed_inactive_row = pp.filter(
        (pl.col("game_id") == target_unplayed["game_id"]) & (pl.col("gsis_id") == target_unplayed["gsis_id"])
    ).row(0, named=True)
    assert unplayed_inactive_row["projected_draftkings_offense_points"] == 0.0
    assert unplayed_inactive_row["projected_before_inactives_draftkings_offense_points"] > 0.0

    zero_team_rows = pp.filter((pl.col("game_id") == zero_team["game_id"]) & (pl.col("team") == zero_team["team"]))
    assert (zero_team_rows["projected_target_share_if_active"] == 0.0).all()
    assert (zero_team_rows["projected_carry_share_if_active"] == 0.0).all()
    assert (zero_team_rows["projected_draftkings_offense_points"] == 0.0).all()

    qb_unc_proj = pp.filter(
        (pl.col("game_id") == qb_uncertain_row["game_id"]) & (pl.col("gsis_id") == qb_uncertain_row["gsis_id"])
    ).row(0, named=True)
    assert qb_unc_proj["projected_plays_offense_probability"] < 0.99

    rec_sums = (
        pp.filter(
            pl.col("classic_position").is_in(["RB", "WR", "TE"])
            & ~((pl.col("game_id") == zero_team["game_id"]) & (pl.col("team") == zero_team["team"]))
        )
        .group_by(["game_id", "team"])
        .agg(
            (pl.col("projected_plays_offense_probability") * pl.col("projected_target_share_if_active"))
            .sum()
            .alias("s")
        )
    )
    assert float((rec_sums["s"] - 1.0).abs().max()) < 1e-6

    car_sums = (
        pp.filter(~((pl.col("game_id") == zero_team["game_id"]) & (pl.col("team") == zero_team["team"])))
        .group_by(["game_id", "team"])
        .agg(
            (pl.col("projected_plays_offense_probability") * pl.col("projected_carry_share_if_active")).sum().alias("s")
        )
    )
    assert float((car_sums["s"] - 1.0).abs().max()) < 1e-6

    qb_sums = (
        pp.filter(
            (pl.col("classic_position") == "QB")
            & ~((pl.col("game_id") == zero_team["game_id"]) & (pl.col("team") == zero_team["team"]))
        )
        .group_by(["game_id", "team"])
        .agg(
            pl.col("projected_plays_offense_probability").sum().alias("p_sum"),
            (pl.col("projected_plays_offense_probability") * pl.col("projected_pass_attempts_share"))
            .sum()
            .alias("sh_sum"),
        )
    )
    assert float(qb_sums["p_sum"].min()) >= 1.0 - 1e-6
    assert float((qb_sums["sh_sum"] - 1.0).abs().max()) < 1e-6

    out_1 = tmp_path / "run_t1"
    out_4 = tmp_path / "run_t4"
    run_walk_forward_projection_model(
        lake.gold_features_dir,
        out_1,
        "det_run_1",
        MODEL_ID,
        live_as_of_utc=live_as_of,
        budget=ExecutionBudget(max_threads=1),
        config=default_cfg,
    )
    run_walk_forward_projection_model(
        lake.gold_features_dir,
        out_4,
        "det_run_1",
        MODEL_ID,
        live_as_of_utc=live_as_of,
        budget=ExecutionBudget(max_threads=4),
        config=default_cfg,
    )
    pl_testing.assert_frame_equal(
        pl.read_parquet(out_1 / "team_game_projections.parquet"),
        pl.read_parquet(out_4 / "team_game_projections.parquet"),
    )
    pl_testing.assert_frame_equal(
        pl.read_parquet(out_1 / "player_game_projections.parquet"),
        pl.read_parquet(out_4 / "player_game_projections.parquet"),
    )

    pf_check = pl.read_parquet(out_1 / "player_game_projections.parquet").join(
        pl.read_parquet(lake.gold_features_dir / "player_game_features.parquet").select(
            ["game_id", "gsis_id", "is_played"]
        ),
        on=["game_id", "gsis_id"],
    )
    unplayed_as_of = pf_check.filter(~pl.col("is_played"))["projection_as_of_utc"].unique().to_list()
    assert unplayed_as_of == [live_as_of]
    played_diff = pf_check.filter(pl.col("is_played")).select(
        (pl.col("kickoff_utc") - pl.col("projection_as_of_utc")).dt.total_seconds().alias("dt_s")
    )
    assert (played_diff["dt_s"] == 1).all()

    tuned_cfg = ProjectionResearchConfig(
        recency_half_life_seasons=1.5,
        offseason_ewma_decay=0.5,
        tree_complexity_scale=0.8,
        glm_l2_scale=2.0,
        share_softmax_temp=1.35,
        bench_tail_share_floor=0.015,
        qb_out_epa_scale=0.8,
    )
    out_tuned_1 = tmp_path / "run_tuned_t1"
    out_tuned_4 = tmp_path / "run_tuned_t4"
    run_walk_forward_projection_model(
        lake.gold_features_dir,
        out_tuned_1,
        "det_run_tuned",
        MODEL_ID,
        live_as_of_utc=live_as_of,
        budget=ExecutionBudget(max_threads=1),
        config=tuned_cfg,
    )
    run_walk_forward_projection_model(
        lake.gold_features_dir,
        out_tuned_4,
        "det_run_tuned",
        MODEL_ID,
        live_as_of_utc=live_as_of,
        budget=ExecutionBudget(max_threads=4),
        config=tuned_cfg,
    )
    pl_testing.assert_frame_equal(
        pl.read_parquet(out_tuned_1 / "team_game_projections.parquet"),
        pl.read_parquet(out_tuned_4 / "team_game_projections.parquet"),
    )
    pl_testing.assert_frame_equal(
        pl.read_parquet(out_tuned_1 / "player_game_projections.parquet"),
        pl.read_parquet(out_tuned_4 / "player_game_projections.parquet"),
    )
    pp_tuned = pl.read_parquet(out_tuned_4 / "player_game_projections.parquet")
    assert not pp_tuned["projected_target_share_if_active"].equals(pp["projected_target_share_if_active"])


def test_w13_outcome_mutation_invariance_on_vendor_comparison(tmp_path: Path):
    def _build_and_score(w13_realized: float, tag: str):
        lake = LakeStore(tmp_path / tag)
        lake.gold_features_dir.mkdir(parents=True, exist_ok=True)
        lake.gold_projections_dir.mkdir(parents=True, exist_ok=True)
        lake.silver_dfs_dir.mkdir(parents=True, exist_ok=True)
        ko_w12 = datetime(2026, 11, 29, 18, 0, tzinfo=UTC)
        ko_w13 = datetime(2026, 12, 6, 18, 0, tzinfo=UTC)
        pl.DataFrame(
            {
                "game_id": ["2026_12_A_B", "2026_13_C_D"],
                "team": ["A", "C"],
                "opponent": ["B", "D"],
                "season": [2026, 2026],
                "week": [12, 13],
                "game_type": ["REG", "REG"],
                "kickoff_utc": [ko_w12, ko_w13],
                "is_played": [True, True],
                "realized_draftkings_dst_points": [8.0, w13_realized],
            }
        ).write_parquet(lake.gold_features_dir / "team_game_features.parquet")
        pl.DataFrame(
            {
                "game_id": ["2026_12_A_B", "2026_13_C_D"],
                "team": ["A", "C"],
                "season": [2026, 2026],
                "week": [12, 13],
                "projected_draftkings_dst_points": [7.5, 6.5],
            }
        ).write_parquet(lake.gold_projections_dir / "team_game_projections.parquet")
        pl.DataFrame(
            {
                "game_id": ["2026_12_A_B", "2026_13_C_D"],
                "gsis_id": ["00-P1", "00-P3"],
                "team": ["A", "C"],
                "classic_position": ["WR", "WR"],
                "season": [2026, 2026],
                "week": [12, 13],
                "is_played": [True, True],
                "on_active_roster": [True, True],
                "report_status": [None, None],
                "is_gameday_inactive": [False, False],
                "realized_draftkings_offense_points": [10.0, w13_realized],
            }
        ).write_parquet(lake.gold_features_dir / "player_game_features.parquet")
        pl.DataFrame(
            {
                "game_id": ["2026_12_A_B", "2026_13_C_D"],
                "gsis_id": ["00-P1", "00-P3"],
                "classic_position": ["WR", "WR"],
                "season": [2026, 2026],
                "week": [12, 13],
                "projected_draftkings_offense_points": [11.0, 20.0],
                "projected_before_inactives_draftkings_offense_points": [11.0, 20.0],
            }
        ).write_parquet(lake.gold_projections_dir / "player_game_projections.parquet")
        pl.DataFrame(
            {"slate_id": ["w12", "w13"], "format": ["classic", "classic"], "is_main": [True, True]}
        ).write_parquet(lake.silver_dfs_dir / "dfs_slate.parquet")
        pl.DataFrame(
            {
                "slate_id": ["w12", "w13"],
                "game_id": ["2026_12_A_B", "2026_13_C_D"],
                "gsis_id": ["00-P1", "00-P3"],
                "team": ["A", "C"],
                "position": ["WR", "WR"],
                "at_slate_lock_projection": [12.0, 10.0],
            }
        ).write_parquet(lake.silver_dfs_dir / "dfs_vendor_projection.parquet")
        return compare_lake_vs_vendor_projections(lake)

    rep_a = _build_and_score(0.0, "a")
    rep_b = _build_and_score(99.0, "b")
    assert rep_a == rep_b


@pytest.mark.slow
def test_w13_outcome_mutation_leaves_pre_holdout_projections_and_checks_identical(
    league_build: LeagueBuild, tmp_path: Path
):
    def _build_with_w13_realized(w13_realized: float, tag: str):
        lake = league_build.copy_to(tmp_path / tag).lake
        tf = pl.read_parquet(lake.features_dir / "team_game_features.parquet")
        pf = pl.read_parquet(lake.features_dir / "player_game_features.parquet")
        tf_w13 = tf.filter((pl.col("season") == 2025) & (pl.col("week") == 6))
        pf_w13 = pf.filter((pl.col("season") == 2025) & (pl.col("week") == 6))

        def _shift_2026(frame: pl.DataFrame, is_team: bool) -> pl.DataFrame:
            shifted = frame.with_columns(
                pl.lit(2026).cast(frame.schema["season"]).alias("season"),
                pl.lit(13).cast(frame.schema["week"]).alias("week"),
                pl.col("game_id").str.replace("^2025_06_", "2026_13_").alias("game_id"),
                (pl.col("kickoff_utc") + timedelta(days=364)).alias("kickoff_utc"),
            )
            if is_team:
                return shifted.with_columns(pl.lit(w13_realized).alias("realized_draftkings_dst_points"))
            return shifted.with_columns(pl.lit(w13_realized).alias("realized_draftkings_offense_points"))

        _edit_features(
            lake,
            edit_team=lambda df: pl.concat([df, _shift_2026(tf_w13, True)]),
            edit_player=lambda df: pl.concat([df, _shift_2026(pf_w13, False)]),
        )
        lake.silver_dfs_dir.mkdir(parents=True, exist_ok=True)
        pl.DataFrame({"slate_id": ["main"], "format": ["classic"], "is_main": [True]}).write_parquet(
            lake.silver_dfs_dir / "dfs_slate.parquet"
        )
        pf_after = pl.read_parquet(lake.features_dir / "player_game_features.parquet")
        pf_after.filter(pl.col("is_played") & (pl.col("season") >= PROJECTION_MIN_SEASON)).select(
            pl.lit("main").alias("slate_id"),
            pl.col("game_id"),
            pl.col("gsis_id"),
            pl.col("team"),
            pl.col("classic_position").alias("position"),
            pl.when((pl.col("season") == 2026) & (pl.col("week") == 13))
            .then(pl.lit(10.0))
            .otherwise(pl.col("realized_draftkings_offense_points") * 0.5 + 2.0)
            .alias("at_slate_lock_projection"),
        ).write_parquet(lake.silver_dfs_dir / "dfs_vendor_projection.parquet")
        summary = build_projection_tables(lake)
        assert summary.published and summary.check_report.passed
        tp_pre = (
            pl.read_parquet(lake.projections_dir / "team_game_projections.parquet")
            .filter((pl.col("season") < 2026) | (pl.col("week") < 13))
            .drop(["projection_run_id", "projection_as_of_utc", "before_inactives_as_of_utc"])
        )
        pp_pre = (
            pl.read_parquet(lake.projections_dir / "player_game_projections.parquet")
            .filter((pl.col("season") < 2026) | (pl.col("week") < 13))
            .drop(["projection_run_id", "projection_as_of_utc", "before_inactives_as_of_utc"])
        )
        outcomes = {
            o.name: o.sample_rows
            for o in summary.check_report.outcomes
            if o.name in ("projections_before_inactives_accuracy_summary", "projections_vendor_comparison")
        }
        return tp_pre, pp_pre, outcomes

    tp_a, pp_a, out_a = _build_with_w13_realized(0.0, "mut_a")
    tp_b, pp_b, out_b = _build_with_w13_realized(99.0, "mut_b")
    pl_testing.assert_frame_equal(tp_a, tp_b)
    pl_testing.assert_frame_equal(pp_a, pp_b)
    assert out_a == out_b
    lake_a = LakeStore(tmp_path / "mut_a" / "lake")
    rep_sealed = compare_lake_vs_vendor_projections(lake_a)
    rep_unsealed = compare_lake_vs_vendor_projections(lake_a, holdout_start_week=None)
    assert rep_unsealed.overall.matched_rows > rep_sealed.overall.matched_rows


@pytest.mark.slow
def test_m1b_dual_timestamp_slate_lock_and_team_rates_vocabulary(league_build: LeagueBuild, tmp_path: Path):
    lake = league_build.copy_to(tmp_path).lake
    pf = pl.read_parquet(lake.features_dir / "player_game_features.parquet")
    tf = pl.read_parquet(lake.features_dir / "team_game_features.parquet")

    last_played_games = (
        tf.filter(pl.col("is_played") & (pl.col("season") == pf["season"].max()))
        .select(["game_id", "season", "week", "kickoff_utc"])
        .unique(subset=["game_id"])
        .sort(["kickoff_utc", "game_id"])
    )
    assert last_played_games.height >= 2
    early_game = last_played_games.row(0, named=True)
    late_game_row = last_played_games.row(last_played_games.height - 1, named=True)
    early_lock = early_game["kickoff_utc"]
    shifted_late_ko = last_played_games["kickoff_utc"].max() + timedelta(hours=3, minutes=25)
    assert shifted_late_ko > early_lock

    inactive_starter = (
        pf.filter(
            (pl.col("game_id") == late_game_row["game_id"])
            & pl.col("on_active_roster")
            & (pl.col("report_status").fill_null("") != "Out")
            & pl.col("is_projected_starting_qb")
        )
        .sort("gsis_id")
        .row(0, named=True)
    )
    unplayed_game = (
        tf.filter(~pl.col("is_played"))
        .select(["game_id", "kickoff_utc"])
        .unique()
        .sort("kickoff_utc")
        .row(0, named=True)
    )
    live_as_of = unplayed_game["kickoff_utc"] - timedelta(hours=6)

    _edit_features(
        lake,
        edit_team=lambda df: df.with_columns(
            pl.when(pl.col("game_id") == late_game_row["game_id"])
            .then(pl.lit(shifted_late_ko))
            .otherwise(pl.col("kickoff_utc"))
            .alias("kickoff_utc"),
            pl.when(pl.col("game_id") == unplayed_game["game_id"])
            .then(pl.lit(True))
            .otherwise(pl.col("injury_report_has_game_statuses"))
            .alias("injury_report_has_game_statuses"),
        ),
        edit_player=lambda df: df.with_columns(
            pl.when(pl.col("game_id") == late_game_row["game_id"])
            .then(pl.lit(shifted_late_ko))
            .otherwise(pl.col("kickoff_utc"))
            .alias("kickoff_utc"),
            pl.when(pl.col("game_id") == unplayed_game["game_id"])
            .then(pl.lit(True))
            .otherwise(pl.col("injury_report_has_game_statuses"))
            .alias("injury_report_has_game_statuses"),
            pl.when(
                (pl.col("game_id") == inactive_starter["game_id"]) & (pl.col("gsis_id") == inactive_starter["gsis_id"])
            )
            .then(pl.lit(True))
            .otherwise(pl.col("is_gameday_inactive"))
            .alias("is_gameday_inactive"),
            pl.when(
                (pl.col("game_id") == inactive_starter["game_id"]) & (pl.col("gsis_id") == inactive_starter["gsis_id"])
            )
            .then(pl.lit(0.0))
            .otherwise(pl.col("realized_draftkings_offense_points"))
            .alias("realized_draftkings_offense_points"),
            pl.when(
                (pl.col("game_id") == inactive_starter["game_id"]) & (pl.col("gsis_id") == inactive_starter["gsis_id"])
            )
            .then(pl.lit(False))
            .otherwise(pl.col("realized_played_offense_snap"))
            .alias("realized_played_offense_snap"),
        ),
    )

    lake.silver_dfs_dir.mkdir(parents=True, exist_ok=True)
    slate_path = lake.silver_dfs_dir / "dfs_slate.parquet"
    pl.DataFrame(
        {
            "slate_id": ["main_late_played"],
            "format": ["classic"],
            "is_main": [True],
            "is_in_game": [False],
            "start_time_utc": [early_lock],
            "game_ids": [[early_game["game_id"], late_game_row["game_id"]]],
        }
    ).write_parquet(slate_path)

    staged = tmp_path / "staged_m1b"
    pf_mod, tf_mod = (
        pl.read_parquet(lake.features_dir / "player_game_features.parquet"),
        pl.read_parquet(lake.features_dir / "team_game_features.parquet"),
    )
    assert build_projection_tables(lake).published
    run_walk_forward_projection_model(
        lake.features_dir,
        staged,
        "m1b_clock_check",
        live_as_of_utc=live_as_of,
    )
    tp = pl.read_parquet(staged / "team_game_projections.parquet")
    pp = pl.read_parquet(staged / "player_game_projections.parquet")

    early_pp = pp.filter(pl.col("game_id") == early_game["game_id"])
    late_pp = pp.filter(pl.col("game_id") == late_game_row["game_id"])
    assert (early_pp["before_inactives_as_of_utc"] <= early_lock).all()
    assert (late_pp["before_inactives_as_of_utc"] <= early_lock).all()
    assert (late_pp["before_inactives_as_of_utc"] <= late_pp["projection_as_of_utc"]).all()
    assert (late_pp["projection_as_of_utc"] < late_pp["kickoff_utc"]).all()

    inactive_team_pp = late_pp.filter(pl.col("team") == inactive_starter["team"])
    other_team_pp = late_pp.filter(pl.col("team") != inactive_starter["team"])
    assert inactive_team_pp["projection_as_of_utc"].unique().to_list() == [shifted_late_ko - timedelta(minutes=90)]
    assert other_team_pp["projection_as_of_utc"].unique().to_list() == [shifted_late_ko - timedelta(seconds=1)]

    unplayed_tp = tp.filter(pl.col("game_id") == unplayed_game["game_id"])
    assert (unplayed_tp["has_final_injury_report"]).all()
    assert unplayed_tp["projection_as_of_utc"].unique().to_list() == [live_as_of]

    team_optional_and_before = (
        "projected_team_pass_yards_per_attempt",
        "projected_team_pass_td_rate",
        "projected_team_interception_rate",
        "projected_team_rush_yards_per_carry",
        "projected_team_rush_td_rate",
        "projected_team_fumble_lost_rate",
        "projected_team_targets_per_attempt",
        "projected_team_pass_rate_over_expected",
        "projected_team_seconds_per_play",
        "projected_team_pass_epa",
        "projected_team_rushing_epa_per_carry",
        "projected_qb_out_team_passing_epa_delta",
        "projected_qb_out_team_interception_rate_delta",
        "projected_dst_blocked_kicks",
        "projected_dst_two_point_returns",
        "projected_before_inactives_team_pass_yards_per_attempt",
        "projected_before_inactives_team_pass_td_rate",
        "projected_before_inactives_team_interception_rate",
        "projected_before_inactives_team_rush_yards_per_carry",
        "projected_before_inactives_team_rush_td_rate",
        "projected_before_inactives_team_fumble_lost_rate",
        "projected_before_inactives_team_targets_per_attempt",
        "projected_before_inactives_team_pass_rate_over_expected",
        "projected_before_inactives_team_seconds_per_play",
        "projected_before_inactives_team_pass_epa",
        "projected_before_inactives_team_rushing_epa_per_carry",
        "projected_before_inactives_qb_out_team_passing_epa_delta",
        "projected_before_inactives_qb_out_team_interception_rate_delta",
        "projected_before_inactives_dst_blocked_kicks",
        "projected_before_inactives_dst_two_point_returns",
        "projected_before_inactives_draftkings_dst_points",
        "projected_before_inactives_team_skill_draftkings_points",
        "before_inactives_as_of_utc",
    )
    assert set(team_optional_and_before) <= set(tp.columns)
    for col in team_optional_and_before:
        assert tp[col].null_count() == 0

    assert (
        {
            "projected_before_inactives_injury_drag_multiplier",
            "projected_before_inactives_target_share_logit",
            "projected_before_inactives_carry_share_logit",
            "projected_before_inactives_target_share_if_active",
            "projected_before_inactives_carry_share_if_active",
            "projected_before_inactives_pass_attempts_share",
            "projected_before_inactives_draftkings_offense_points_if_plays",
            "projected_before_inactives_draftkings_offense_points_p50",
            "projected_before_inactives_draftkings_offense_points_standard_deviation",
            "before_inactives_as_of_utc",
        }
        <= set(pp.columns)
        and pf_mod.filter((pl.col("season") >= PROJECTION_MIN_SEASON) | ~pl.col("is_played")).height == pp.height
        and tf_mod.filter((pl.col("season") >= PROJECTION_MIN_SEASON) | ~pl.col("is_played")).height == tp.height
    )

    vocab_report = audit_lake_vocabulary(lake.root_dir, schemas=("gold",))
    assert vocab_report.findings == ()
    assert vocab_report.unexpected == ()
    assert vocab_report.stale_baseline == ()


@pytest.mark.slow
def test_m1b_gameday_inactives_primary_and_team_scoped_roster_fallback(league_build: LeagueBuild, tmp_path: Path):
    lake = league_build.copy_to(tmp_path).lake
    pf = pl.read_parquet(lake.features_dir / "player_game_features.parquet")
    starters = (
        _eligible_rows_of_last_played_week(pf)
        .filter(pl.col("is_listed_starter"))
        .unique(subset=["game_id"], keep="first", maintain_order=True)
    )
    assert starters.height >= 4
    intake_target = starters.row(0, named=True)
    intake_primary_other = (
        pf.filter(
            (pl.col("game_id") == intake_target["game_id"])
            & (pl.col("team") != intake_target["team"])
            & pl.col("on_active_roster")
            & (pl.col("report_status").fill_null("") != "Out")
            & pl.col("is_listed_starter")
        )
        .sort("gsis_id")
        .row(0, named=True)
    )
    roster_fallback_target = starters.row(1, named=True)
    wrong_team_target = starters.row(2, named=True)
    late_capture_target = starters.row(3, named=True)
    unplayed_target = (
        pf.filter(~pl.col("is_played") & pl.col("on_active_roster") & (pl.col("report_status").fill_null("") != "Out"))
        .sort(["game_id", "gsis_id"])
        .row(0, named=True)
    )

    intake_dir = lake.bronze_dir / "intake" / "gameday_inactives"
    intake_dir.mkdir(parents=True, exist_ok=True)
    intake_file = intake_dir / "week_inactives.parquet"
    pl.DataFrame(
        {
            "season": [
                intake_target["season"],
                intake_primary_other["season"],
                late_capture_target["season"],
            ],
            "week": [
                intake_target["week"],
                intake_primary_other["week"],
                late_capture_target["week"],
            ],
            "game_id": [
                intake_target["game_id"],
                intake_primary_other["game_id"],
                late_capture_target["game_id"],
            ],
            "team": [
                intake_target["team"],
                intake_primary_other["team"],
                late_capture_target["team"],
            ],
            "gsis_id": [
                intake_target["gsis_id"],
                intake_primary_other["gsis_id"],
                late_capture_target["gsis_id"],
            ],
            "game_status": ["INACTIVE", "ACTIVE", "INACTIVE"],
            "captured_at_utc": [
                intake_target["kickoff_utc"] - timedelta(minutes=85),
                intake_primary_other["kickoff_utc"] - timedelta(minutes=85),
                late_capture_target["kickoff_utc"] + timedelta(minutes=5),
            ],
        }
    ).write_parquet(intake_file)

    other_team_code = "BUF" if wrong_team_target["team"] != "BUF" else "MIA"
    _write_roster(
        lake,
        [
            _roster_row(intake_primary_other),
            _roster_row(roster_fallback_target),
            {**_roster_row(wrong_team_target), "team": other_team_code},
            _roster_row(unplayed_target),
        ],
    )

    summary = build_projection_tables(lake)
    assert summary.published and summary.check_report.passed
    assert verify_projection_tables(lake) == (2, [])
    state = lake.load_layer_state("projections")
    assert state is not None
    assert "bronze/intake/gameday_inactives/week_inactives.parquet" in state.extra_inputs

    pp = pl.read_parquet(lake.projections_dir / "player_game_projections.parquet")
    tp = pl.read_parquet(lake.projections_dir / "team_game_projections.parquet")

    def proj_row(target: dict) -> dict:
        return pp.filter((pl.col("game_id") == target["game_id"]) & (pl.col("gsis_id") == target["gsis_id"])).row(
            0, named=True
        )

    intake_proj = proj_row(intake_target)
    assert intake_proj["projected_draftkings_offense_points"] == 0.0
    assert intake_proj["projected_before_inactives_draftkings_offense_points"] > 0.0
    assert intake_proj["projection_as_of_utc"] == intake_target["kickoff_utc"] - timedelta(minutes=90)

    primary_other_proj = proj_row(intake_primary_other)
    assert primary_other_proj["projected_draftkings_offense_points"] > 0.0

    late_cap_proj = proj_row(late_capture_target)
    assert late_cap_proj["projected_draftkings_offense_points"] > 0.0

    fallback_proj = proj_row(roster_fallback_target)
    assert fallback_proj["projected_draftkings_offense_points"] == 0.0
    assert fallback_proj["projected_before_inactives_draftkings_offense_points"] > 0.0
    assert fallback_proj["projection_as_of_utc"] == roster_fallback_target["kickoff_utc"] - timedelta(minutes=90)

    fallback_team_row = tp.filter(
        (pl.col("game_id") == roster_fallback_target["game_id"]) & (pl.col("team") == roster_fallback_target["team"])
    ).row(0, named=True)
    fallback_opp_row = tp.filter(
        (pl.col("game_id") == roster_fallback_target["game_id"])
        & (pl.col("team") == roster_fallback_target["opponent"])
    ).row(0, named=True)
    assert fallback_team_row["projection_as_of_utc"] == roster_fallback_target["kickoff_utc"] - timedelta(minutes=90)
    assert np.isfinite(fallback_opp_row["projected_before_inactives_draftkings_dst_points"])
    assert (
        fallback_team_row["projected_before_inactives_team_skill_draftkings_points"]
        != fallback_team_row["projected_team_skill_draftkings_points"]
    )

    wrong_team_proj = proj_row(wrong_team_target)
    assert wrong_team_proj["projected_draftkings_offense_points"] > 0.0

    pit_staged = tmp_path / "pit_before_lock"
    run_walk_forward_projection_model(
        lake.features_dir,
        pit_staged,
        "pit_before_unplayed_lock",
        live_as_of_utc=unplayed_target["kickoff_utc"] - timedelta(hours=3),
    )
    pit_pp = pl.read_parquet(pit_staged / "player_game_projections.parquet")
    unplayed_pit_proj = pit_pp.filter(
        (pl.col("game_id") == unplayed_target["game_id"]) & (pl.col("gsis_id") == unplayed_target["gsis_id"])
    ).row(0, named=True)
    assert unplayed_pit_proj["projected_draftkings_offense_points"] > 0.0

    intake_file.unlink()
    assert layer.layer_needs_rebuild(lake, PROJECTIONS_LAYER_SPEC) is not None
    assert verify_projection_tables(lake)[1]


def test_m1b_zero_hurdle_quantile_consistency(baseline_projections_lake: LakeStore):
    pp = pl.read_parquet(baseline_projections_lake.projections_dir / "player_game_projections.parquet")
    for sfx, tau in (("p10", 0.10), ("p25", 0.25), ("p50", 0.50), ("p75", 0.75), ("p90", 0.90), ("p95", 0.95)):
        col = f"projected_draftkings_offense_points_{sfx}"
        below_hurdle = pp.filter((1.0 - pl.col("projected_plays_offense_probability")) >= (tau - 1e-9))
        assert (below_hurdle[col] == 0.0).all()
        before_col = f"projected_before_inactives_draftkings_offense_points_{sfx}"
        before_below = pp.filter((1.0 - pl.col("projected_before_inactives_plays_offense_probability")) >= (tau - 1e-9))
        assert (before_below[before_col] == 0.0).all()


@pytest.mark.slow
def test_m1b_before_inactives_injury_drag_and_ambiguous_qb_counterfactual_isolation(
    league_build: LeagueBuild, tmp_path: Path
):
    base_lake = league_build.copy_to(tmp_path / "base").lake
    flagged_lake = league_build.copy_to(tmp_path / "flagged").lake
    pf = pl.read_parquet(base_lake.features_dir / "player_game_features.parquet")
    last_week = _eligible_rows_of_last_played_week(pf)

    wr_pair = (
        last_week.filter(
            (pl.col("classic_position") == "WR")
            & (pl.col("prior_offense_games_l8") > 0)
            & (pl.col("report_status").is_null())
        )
        .group_by(["game_id", "team"])
        .agg(
            pl.col("is_listed_starter").any().alias("has_s"),
            (~pl.col("is_listed_starter")).any().alias("has_b"),
        )
        .filter(pl.col("has_s") & pl.col("has_b"))
        .sort(["game_id", "team"])
        .row(0, named=True)
    )
    team_wrs = last_week.filter(
        (pl.col("game_id") == wr_pair["game_id"])
        & (pl.col("team") == wr_pair["team"])
        & (pl.col("classic_position") == "WR")
        & (pl.col("prior_offense_games_l8") > 0)
        & (pl.col("report_status").is_null())
    ).sort(["position_order_rank", "gsis_id"])
    starter = team_wrs.filter(pl.col("is_listed_starter")).row(0, named=True)
    backup = team_wrs.filter(~pl.col("is_listed_starter")).row(0, named=True)
    qb1 = (
        last_week.filter(
            (pl.col("game_id") == wr_pair["game_id"])
            & (pl.col("team") == wr_pair["team"])
            & pl.col("is_projected_starting_qb")
        )
        .sort("gsis_id")
        .row(0, named=True)
    )

    def _inject_concerns(df: pl.DataFrame) -> pl.DataFrame:
        is_backup = (pl.col("game_id") == backup["game_id"]) & (pl.col("gsis_id") == backup["gsis_id"])
        is_qb1 = (pl.col("game_id") == qb1["game_id"]) & (pl.col("gsis_id") == qb1["gsis_id"])
        return df.with_columns(
            pl.when(is_backup | is_qb1)
            .then(pl.lit("Questionable"))
            .otherwise(pl.col("report_status"))
            .alias("report_status"),
            pl.when(is_backup)
            .then(pl.lit("Did Not Participate"))
            .otherwise(pl.col("practice_status"))
            .alias("practice_status"),
        )

    _edit_features(base_lake, edit_player=_inject_concerns)
    _edit_features(flagged_lake, edit_player=_inject_concerns)
    _write_roster(flagged_lake, [_roster_row(starter)])

    fixed_as_of = last_week["kickoff_utc"].max() + timedelta(hours=1)
    base_out = tmp_path / "base_out"
    flagged_out = tmp_path / "flagged_out"
    run_walk_forward_projection_model(base_lake.features_dir, base_out, "base_inj_qb", live_as_of_utc=fixed_as_of)
    run_walk_forward_projection_model(flagged_lake.features_dir, flagged_out, "flag_inj_qb", live_as_of_utc=fixed_as_of)

    base_pp = pl.read_parquet(base_out / "player_game_projections.parquet")
    flag_pp = pl.read_parquet(flagged_out / "player_game_projections.parquet")
    base_tp = pl.read_parquet(base_out / "team_game_projections.parquet")
    flag_tp = pl.read_parquet(flagged_out / "team_game_projections.parquet")

    base_b = base_pp.filter((pl.col("game_id") == backup["game_id"]) & (pl.col("gsis_id") == backup["gsis_id"])).row(
        0, named=True
    )
    flag_b = flag_pp.filter((pl.col("game_id") == backup["game_id"]) & (pl.col("gsis_id") == backup["gsis_id"])).row(
        0, named=True
    )
    assert flag_b["projected_before_inactives_injury_drag_multiplier"] == pytest.approx(
        base_b["projected_injury_drag_multiplier"], abs=1e-9
    )
    assert flag_b["projected_before_inactives_draftkings_offense_points"] == pytest.approx(
        base_b["projected_draftkings_offense_points"], abs=1e-9
    )
    assert (
        flag_b["projected_draftkings_offense_points"] > flag_b["projected_before_inactives_draftkings_offense_points"]
    )

    base_t = base_tp.filter((pl.col("game_id") == wr_pair["game_id"]) & (pl.col("team") == wr_pair["team"])).row(
        0, named=True
    )
    flag_t = flag_tp.filter((pl.col("game_id") == wr_pair["game_id"]) & (pl.col("team") == wr_pair["team"])).row(
        0, named=True
    )
    for col_suffix in (
        "team_points",
        "team_plays",
        "qb_out_team_offense_points_delta",
        "qb_out_team_plays_delta",
    ):
        assert flag_t[f"projected_before_inactives_{col_suffix}"] == pytest.approx(
            base_t[f"projected_{col_suffix}"], abs=1e-9
        )


def test_healthy_qb1_pass_share_floor_and_backup_qb_carry_gating(baseline_projections_lake: LakeStore):
    pp = pl.read_parquet(baseline_projections_lake.projections_dir / "player_game_projections.parquet")
    pf = pl.read_parquet(baseline_projections_lake.features_dir / "player_game_features.parquet")
    joined = pp.join(
        pf.select(["game_id", "gsis_id", "is_projected_starting_qb", "position_order_rank"]),
        on=["game_id", "gsis_id"],
        how="inner",
    )

    healthy_qb1 = joined.filter(
        (pl.col("classic_position") == "QB")
        & pl.col("is_projected_starting_qb")
        & (pl.col("projected_plays_offense_probability") >= 0.95)
    )
    assert healthy_qb1.height > 0
    assert float(healthy_qb1["projected_pass_attempts_share"].min()) >= 0.995 - 1e-9

    qb_team_pass_sums = (
        joined.filter(pl.col("classic_position") == "QB")
        .group_by(["game_id", "team"])
        .agg(
            pl.col("projected_plays_offense_probability").sum().alias("p_sum"),
            (pl.col("projected_plays_offense_probability") * pl.col("projected_pass_attempts_share")).sum().alias("s"),
        )
        .filter(pl.col("p_sum") > 0.0)
    )
    assert float((qb_team_pass_sums["s"] - 1.0).abs().max()) < 1e-6

    healthy_qb_teams = healthy_qb1.select(["game_id", "team"]).unique()
    backup_qbs = joined.join(healthy_qb_teams, on=["game_id", "team"], how="semi").filter(
        (pl.col("classic_position") == "QB")
        & (~pl.col("is_projected_starting_qb"))
        & (pl.col("projected_plays_offense_probability") > 0.0)
    )
    rb1s = joined.join(healthy_qb_teams, on=["game_id", "team"], how="semi").filter(
        (pl.col("classic_position") == "RB") & (pl.col("position_order_rank") == 1)
    )
    if backup_qbs.height > 0 and rb1s.height > 0:
        assert float(backup_qbs["projected_carry_share_if_active"].mean()) < float(
            rb1s["projected_carry_share_if_active"].mean()
        )
        assert float(backup_qbs["projected_carry_share_if_active"].mean()) < 0.05


@pytest.mark.slow
def test_offseason_ewma_decay_changes_early_season_projections(baseline_projections_lake: LakeStore, tmp_path: Path):
    pf = pl.read_parquet(baseline_projections_lake.features_dir / "player_game_features.parquet")
    max_s = int(pf["season"].max())
    out_lo = tmp_path / "decay_lo"
    out_hi = tmp_path / "decay_hi"

    meta_lo = build_research_projections(
        baseline_projections_lake,
        config=ProjectionResearchConfig(offseason_ewma_decay=0.40),
        output_dir=out_lo,
        max_season=max_s,
        max_week=2,
        max_workers=2,
    )
    meta_hi = build_research_projections(
        baseline_projections_lake,
        config=ProjectionResearchConfig(offseason_ewma_decay=0.85),
        output_dir=out_hi,
        max_season=max_s,
        max_week=2,
        max_workers=2,
    )
    assert meta_lo["fit_cache_key"] != meta_hi["fit_cache_key"]
    pp_lo = pl.read_parquet(out_lo / "player_game_projections.parquet").filter(pl.col("week") <= 2)
    pp_hi = pl.read_parquet(out_hi / "player_game_projections.parquet").filter(pl.col("week") <= 2)
    max_diff = float(
        (pp_lo["projected_draftkings_offense_points"] - pp_hi["projected_draftkings_offense_points"]).abs().max()
    )
    assert max_diff > 1e-4


@pytest.mark.slow
def test_project_research_cli_read_only_holdout_seal_and_fit_cache_parity(
    baseline_projections_lake: LakeStore,
    tmp_path: Path,
    run_cli,
    monkeypatch: pytest.MonkeyPatch,
):
    before_sums = relative_checksums_under(baseline_projections_lake.root_dir)
    monkeypatch.setenv("DFS_ENGINE_FORBID_HOLDOUT", "1")

    holdout_out = tmp_path / "out_holdout"
    holdout_res: CliResult = run_cli(
        baseline_projections_lake.root_dir,
        "gold",
        "project-research",
        "--output-dir",
        str(holdout_out),
        "--max-season",
        "2026",
        "--max-week",
        "13",
    )
    assert holdout_res.exit_code == 1
    assert not (holdout_out / "player_game_projections.parquet").exists()

    cache_dir = tmp_path / "fit_cache"
    cfg_default = tmp_path / "cfg_default.json"
    cfg_swept = tmp_path / "cfg_swept.json"
    cfg_default.write_text(json.dumps({}), encoding="utf-8")
    cfg_swept.write_text(
        json.dumps(
            {
                "share_softmax_temp": 1.20,
                "bench_tail_share_floor": 0.010,
                "qb_out_epa_scale": 0.85,
            }
        ),
        encoding="utf-8",
    )

    out_cold_default = tmp_path / "out_cold_default"
    res_cold_def: CliResult = run_cli(
        baseline_projections_lake.root_dir,
        "gold",
        "project-research",
        "--config-json",
        str(cfg_default),
        "--output-dir",
        str(out_cold_default),
        "--max-season",
        "2026",
        "--max-week",
        "12",
        "--fit-cache-dir",
        str(cache_dir),
        "--max-workers",
        "2",
    )
    assert res_cold_def.exit_code == 0
    lines_def = [ln for ln in res_cold_def.stdout.splitlines() if ln.strip()]
    assert len(lines_def) == 1
    meta_def = json.loads(lines_def[0])
    assert meta_def["fit_cache_hit"] is False
    assert (out_cold_default / "research_meta.json").is_file()

    out_warm_swept = tmp_path / "out_warm_swept"
    res_warm: CliResult = run_cli(
        baseline_projections_lake.root_dir,
        "gold",
        "project-research",
        "--config-json",
        str(cfg_swept),
        "--output-dir",
        str(out_warm_swept),
        "--max-season",
        "2026",
        "--max-week",
        "12",
        "--fit-cache-dir",
        str(cache_dir),
        "--max-workers",
        "2",
    )
    assert res_warm.exit_code == 0
    meta_warm = json.loads(res_warm.stdout.strip())
    assert meta_warm["fit_cache_hit"] is True
    assert meta_warm["fit_cache_key"] == meta_def["fit_cache_key"]
    assert meta_warm["stage2_seconds"] < 2.0

    out_cold_swept = tmp_path / "out_cold_swept"
    res_cold_sw: CliResult = run_cli(
        baseline_projections_lake.root_dir,
        "gold",
        "project-research",
        "--config-json",
        str(cfg_swept),
        "--output-dir",
        str(out_cold_swept),
        "--max-season",
        "2026",
        "--max-week",
        "12",
        "--max-workers",
        "2",
    )
    assert res_cold_sw.exit_code == 0
    meta_cold_sw = json.loads(res_cold_sw.stdout.strip())
    assert meta_cold_sw["fit_cache_hit"] is False
    assert meta_cold_sw["projection_run_id"] == meta_warm["projection_run_id"]

    for tbl in PROJECTION_TABLE_NAMES:
        warm_df = pl.read_parquet(out_warm_swept / f"{tbl}.parquet")
        cold_df = pl.read_parquet(out_cold_swept / f"{tbl}.parquet")
        pl_testing.assert_frame_equal(warm_df, cold_df, check_exact=True)
        assert (
            warm_df.filter((pl.col("season") > 2026) | ((pl.col("season") == 2026) & (pl.col("week") > 12))).height == 0
        )

    pp_def = pl.read_parquet(out_cold_default / "player_game_projections.parquet")
    pp_warm = pl.read_parquet(out_warm_swept / "player_game_projections.parquet")
    assert (
        float(
            (pp_def["projected_draftkings_offense_points"] - pp_warm["projected_draftkings_offense_points"]).abs().max()
        )
        > 1e-3
    )

    assert relative_checksums_under(baseline_projections_lake.root_dir) == before_sums
