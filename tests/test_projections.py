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

import numpy as np
import polars as pl
import polars.testing as pl_testing
import pytest
from conftest import CliResult, LeagueBuild, relative_checksums_under, shared_fixture_dir

import nfl_lake
from nfl_lake.gold.projections.builder import (
    MODEL_ID,
    PROJECTION_MIN_SEASON,
    PROJECTION_TABLE_NAMES,
    ExpandingRidgeFitter,
    ProjectionsBuildFailed,
    build_projection_tables,
    find_projections_damage,
    projections_needs_rebuild,
    run_walk_forward_projection_model,
    verify_projection_tables,
)
from nfl_lake.gold.projections.comparison import (
    compare_lake_vs_vendor_projections,
    format_vendor_comparison_report,
)
from nfl_lake.platform.query import connect_lake, profile_table, run_read_only_query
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


@pytest.fixture(scope="module")
def baseline_projections_lake(
    league_build: LeagueBuild, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[LakeStore]:
    def _build(root: Path) -> dict[str, object]:
        lake = league_build.copy_to(root).lake
        summary = build_projection_tables(lake)
        assert summary.published and summary.report.passed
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
    feat_state = lake.load_features_state()
    assert feat_state is not None
    updated_tables = dict(feat_state.tables)
    for name in ("team_game_features", "player_game_features"):
        path = lake.features_dir / f"{name}.parquet"
        rel = lake.relative_posix_path(path)
        updated_tables[name] = feat_state.tables[name].model_copy(
            update={"files": {rel: compute_file_sha256(path)}, "rows": len(pl.read_parquet(path))}
        )
    lake.save_features_state(feat_state.model_copy(update={"tables": updated_tables}))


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


def test_build_projections_dry_run_publish_determinism_and_vocabulary(league_build: LeagueBuild, tmp_path: Path):
    copy = league_build.copy_to(tmp_path)
    lake = copy.lake

    dry_summary = build_projection_tables(lake, dry_run=True)
    assert not dry_summary.published
    assert dry_summary.report.passed
    assert not lake.projections_dir.exists()
    assert not (lake.manifest_dir / "projections_state.json").exists()

    summary = build_projection_tables(lake)
    assert summary.published
    assert summary.report.passed
    assert set(summary.row_counts_by_table) == set(PROJECTION_TABLE_NAMES)
    assert lake.projections_dir.is_dir()
    assert not list(lake.staging_dir.iterdir())
    assert not lake.projections_backup_dir.exists()

    state = lake.load_projections_state()
    assert state is not None
    assert state.run_id == summary.run_id
    assert state.model_id == MODEL_ID
    assert state.features_run_id == league_build.features.run_id
    assert projections_needs_rebuild(lake) is None
    assert find_projections_damage(lake) is None

    quality = lake.load_projections_quality_report()
    assert quality is not None
    assert quality.run_id == summary.run_id

    first_hashes = {
        name: compute_file_sha256(lake.projections_dir / f"{name}.parquet") for name in PROJECTION_TABLE_NAMES
    }

    rebuild_summary = build_projection_tables(lake)
    assert rebuild_summary.published
    assert rebuild_summary.changes is not None
    assert all(change.unchanged for change in rebuild_summary.changes)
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


def test_leaking_realized_points_fails_known_before_kickoff_and_publishes_nothing(
    league_build: LeagueBuild, tmp_path: Path
):
    lake = league_build.copy_to(tmp_path).lake

    def mutate(features_dir: Path, staged_dir: Path, counts: dict[str, int]) -> dict[str, int]:
        pf = pl.read_parquet(features_dir / "player_game_features.parquet").select(
            ["game_id", "gsis_id", "realized_draftkings_offense_points"]
        )
        pp = pl.read_parquet(staged_dir / "player_game_projections.parquet").join(pf, on=["game_id", "gsis_id"])
        pp.with_columns(
            pl.when(pl.col("realized_draftkings_offense_points").is_not_null())
            .then(pl.col("projected_draftkings_offense_points") + 0.05 * pl.col("realized_draftkings_offense_points"))
            .otherwise(pl.col("projected_draftkings_offense_points"))
            .alias("projected_draftkings_offense_points")
        ).drop("realized_draftkings_offense_points").write_parquet(staged_dir / "player_game_projections.parquet")
        return counts

    assert "projections_known_before_kickoff" in _run_expecting_failure(lake, mutate)
    assert lake.load_projections_state() is None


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


def test_worse_than_baseline_model_fails_walk_forward_gate_and_publishes_nothing(
    league_build: LeagueBuild, baseline_projections_lake: LakeStore, tmp_path: Path
):
    lake = league_build.copy_to(tmp_path).lake

    def mutate(_features_dir: Path, staged_dir: Path, counts: dict[str, int]) -> dict[str, int]:
        pp_path, tp_path = staged_dir / "player_game_projections.parquet", staged_dir / "team_game_projections.parquet"
        is_elig = pl.col("on_active_roster") & (pl.col("report_status").fill_null("") != "Out")
        bad_pp = pl.read_parquet(pp_path).with_columns(
            pl.when(is_elig).then(pl.lit(1.0)).otherwise(pl.lit(0.0)).alias("projected_plays_offense_probability"),
            pl.lit(1.0).alias("projected_team_reconciliation_factor"),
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
                pl.lit(1.0).alias("projected_team_reconciliation_factor"),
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
    assert {"projections_one_row_per_key", "projections_team_conservation_summary"} <= failed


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


def test_global_future_feature_leakage_on_all_played_lake_fails_known_before_kickoff(
    league_build: LeagueBuild, tmp_path: Path
):
    lake = league_build.copy_to(tmp_path).lake
    tf_played = pl.read_parquet(lake.features_dir / "team_game_features.parquet").filter(pl.col("is_played"))
    last_row = tf_played.sort(["season", "week"]).tail(1)
    is_last_week = (pl.col("season") == int(last_row["season"][0])) & (pl.col("week") == int(last_row["week"][0]))
    _edit_features(
        lake,
        edit_team=lambda df: df.filter(pl.col("is_played")).with_columns(
            pl.when(is_last_week)
            .then(pl.col("team_implied_total") + 2.0)
            .otherwise(pl.col("team_implied_total"))
            .alias("team_implied_total")
        ),
        edit_player=lambda df: df.filter(pl.col("is_played")).with_columns(
            pl.when(is_last_week)
            .then(pl.col("team_implied_total") + 2.0)
            .otherwise(pl.col("team_implied_total"))
            .alias("team_implied_total")
        ),
    )

    def mutate(features_dir: Path, staged_dir: Path, counts: dict[str, int]) -> dict[str, int]:
        global_imp_mean = float(
            pl.read_parquet(features_dir / "team_game_features.parquet")["team_implied_total"].drop_nulls().mean()
        )
        tp_path = staged_dir / "team_game_projections.parquet"
        pl.read_parquet(tp_path).with_columns(
            *[
                (pl.col(col) + 0.01 * global_imp_mean).alias(col)
                for col in (
                    "projected_draftkings_dst_points",
                    "projected_draftkings_dst_points_p10",
                    "projected_draftkings_dst_points_p25",
                    "projected_draftkings_dst_points_p50",
                    "projected_draftkings_dst_points_p75",
                    "projected_draftkings_dst_points_p90",
                    "projected_draftkings_dst_points_p95",
                )
            ]
        ).write_parquet(tp_path)
        return counts

    assert "projections_known_before_kickoff" in _run_expecting_failure(lake, mutate)


def test_projections_needs_rebuild_after_features_recovery_and_when_features_missing(
    baseline_projections_lake: LakeStore, tmp_path: Path
):
    lake = _copy_lake(baseline_projections_lake, tmp_path)
    _edit_features(
        lake, edit_team=lambda df: df.with_columns((pl.col("team_implied_total") + 0.0001).alias("team_implied_total"))
    )
    shutil.move(str(lake.features_dir), str(lake.features_backup_dir))

    assert projections_needs_rebuild(lake) is None
    assert projections_needs_rebuild(lake, after_recovery=True) is not None

    shutil.rmtree(lake.features_backup_dir)
    (lake.manifest_dir / "features_state.json").unlink()
    assert projections_needs_rebuild(lake) is not None


def test_zero_draft_round_and_missing_vegas_lines_build_cleanly(league_build: LeagueBuild, tmp_path: Path):
    lake = league_build.copy_to(tmp_path).lake
    vegas_cols = ("team_implied_total", "opponent_implied_total", "favored_by", "total_line")
    _edit_features(
        lake,
        edit_team=lambda df: df.with_columns(
            [pl.lit(None, dtype=pl.Float64).alias(c) for c in vegas_cols if c in df.columns]
        ),
        edit_player=lambda df: (
            df.with_row_index("row_idx")
            .with_columns(
                *[pl.lit(None, dtype=pl.Float64).alias(c) for c in vegas_cols if c in df.columns],
                pl.when(pl.col("row_idx") == 0)
                .then(pl.lit(0, dtype=df["draft_round"].dtype))
                .otherwise(pl.col("draft_round"))
                .alias("draft_round"),
            )
            .drop("row_idx")
        ),
    )
    summary = build_projection_tables(lake)
    assert summary.published and summary.report.passed and summary.row_counts_by_table["player_game_projections"] > 0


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
            pl.when(pl.col("game_id") == target_game)
            .then(pl.lit(0))
            .otherwise(pl.col("prior_offense_games_l8"))
            .alias("prior_offense_games_l8"),
        ),
    )
    summary = build_projection_tables(lake)
    assert summary.published and summary.report.passed
    pp = pl.read_parquet(lake.projections_dir / "player_game_projections.parquet")
    assert len(pp) > 0
    assert float(pp["projected_draftkings_offense_points_if_plays"].min()) >= 0.0
    assert float(pp["projected_draftkings_offense_points"].min()) >= 0.0


@pytest.mark.slow
def test_projections_cli_query_profile_verify_sync_recovery_and_snapshot(
    league_build: LeagueBuild, tmp_path: Path, run_cli
):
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
        profile_result = profile_table(conn, "gold.team_game_projections", ["projected_draftkings_dst_points"])
        assert profile_result.table == "gold.team_game_projections"
        assert len(profile_result.entries) >= 1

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

    shutil.move(str(lake.projections_dir), str(lake.projections_backup_dir))
    assert find_projections_damage(lake) is not None
    assert find_projections_damage(lake, after_recovery=True) is None
    assert projections_needs_rebuild(lake, after_recovery=True) is None

    sync_dry: CliResult = run_cli(
        lake.root_dir, "sync", "--dry-run", *copy.catalog_option, source_dir=copy.upstream_dir
    )
    assert sync_dry.exit_code == 0
    assert not lake.projections_dir.exists()

    recovered_note = recover_interrupted_layer_publish(lake, "projections")
    assert recovered_note is not None
    assert lake.projections_dir.is_dir()
    assert not lake.projections_backup_dir.exists()

    (lake.projections_dir / "team_game_projections.parquet").unlink()
    assert find_projections_damage(lake) is not None
    sync_res: CliResult = run_cli(lake.root_dir, "sync", *copy.catalog_option, source_dir=copy.upstream_dir)
    assert sync_res.exit_code == 0
    assert (lake.projections_dir / "team_game_projections.parquet").is_file()
    assert find_projections_damage(lake) is None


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


def test_live_as_of_timestamp_injury_flag_masked_accuracy_and_missing_injury_warning(
    league_build: LeagueBuild, baseline_projections_lake: LakeStore, tmp_path: Path, run_cli
):
    lake = baseline_projections_lake

    quality = lake.load_projections_quality_report()
    assert quality is not None
    by_name = {check.name: check for check in quality.checks}
    assert "projections_injury_masked_accuracy_summary" in by_name
    assert by_name["projections_injury_masked_accuracy_summary"].failure_count == 0
    assert by_name["projections_injury_masked_accuracy_summary"].severity == "warn"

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

    future_state = future_lake.load_projections_state()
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

    future_quality = future_lake.load_projections_quality_report()
    assert future_quality is not None
    future_checks = {c.name: c for c in future_quality.checks}
    assert future_checks["projections_unplayed_missing_injury_report"].failure_count > 0
    assert future_checks["projections_unplayed_missing_injury_report"].severity == "warn"

    status_res: CliResult = run_cli(future_lake.root_dir, "status", "--catalog", str(league_build.catalog_path))
    assert status_res.exit_code == 0
    assert "WARNING:" in status_res.stdout
    assert "report_status" in status_res.stdout

    rebuilt = build_projection_tables(future_lake)
    assert rebuilt.changes is not None
    assert all(change.unchanged for change in rebuilt.changes)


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


def test_position_aware_vegas_reconciliation_damps_qb_and_keeps_product_identity(
    baseline_projections_lake: LakeStore,
):
    lake = baseline_projections_lake
    pp = pl.read_parquet(lake.projections_dir / "player_game_projections.parquet")
    tp = pl.read_parquet(lake.projections_dir / "team_game_projections.parquet")
    joined = pp.join(
        tp.select(["game_id", "team", "projected_team_reconciliation_factor"]).rename(
            {"projected_team_reconciliation_factor": "team_factor"}
        ),
        on=["game_id", "team"],
    )
    qb_dev = (
        joined.filter((pl.col("classic_position") == "QB") & ((pl.col("team_factor") - 1.0).abs() > 0.02))
        .select(((pl.col("projected_team_reconciliation_factor") - 1.0).abs()).mean())
        .item()
    )
    non_qb_dev = (
        joined.filter((pl.col("classic_position") != "QB") & ((pl.col("team_factor") - 1.0).abs() > 0.02))
        .select(((pl.col("projected_team_reconciliation_factor") - 1.0).abs()).mean())
        .item()
    )
    assert qb_dev is not None and non_qb_dev is not None
    assert qb_dev < non_qb_dev
    max_identity_err = pp.select(
        (
            pl.col("projected_draftkings_offense_points")
            - pl.col("projected_plays_offense_probability")
            * pl.col("projected_draftkings_offense_points_if_plays")
            * pl.col("projected_team_reconciliation_factor")
        )
        .abs()
        .max()
    ).item()
    assert max_identity_err < 1e-6


def test_pregame_roster_inactives_and_activations_respect_main_lock(league_build: LeagueBuild, tmp_path: Path):
    lake = league_build.copy_to(tmp_path).lake
    pf = pl.read_parquet(lake.features_dir / "player_game_features.parquet")
    max_season = int(pf["season"].max())
    max_week = int(pf.filter(pl.col("season") == max_season)["week"].max())

    eligible_last = pf.filter(
        (pl.col("season") == max_season)
        & (pl.col("week") == max_week)
        & pl.col("on_active_roster")
        & (pl.col("report_status").fill_null("") != "Out")
    ).sort(["game_id", "gsis_id"])
    assert len(eligible_last) >= 2
    inactive_target = eligible_last.row(0, named=True)
    not_known_target = eligible_last.row(1, named=True)

    prior_rows = pf.filter(
        (pl.col("season") >= PROJECTION_MIN_SEASON) & ((pl.col("season") < max_season) | (pl.col("week") < max_week))
    )
    roster_rows = prior_rows.select(
        [
            pl.col("game_id"),
            pl.col("gsis_id"),
            pl.when(pl.col("realized_played_offense_snap").fill_null(False))
            .then(pl.lit("Active"))
            .otherwise(pl.lit("Inactive"))
            .alias("active_status"),
            pl.col("is_listed_starter").fill_null(False).alias("is_starter"),
            pl.col("kickoff_utc"),
            pl.lit(True).alias("known_at_main_lock"),
        ]
    )
    last_overrides = pl.DataFrame(
        [
            {
                "game_id": inactive_target["game_id"],
                "gsis_id": inactive_target["gsis_id"],
                "active_status": "Inactive",
                "is_starter": False,
                "kickoff_utc": inactive_target["kickoff_utc"],
                "known_at_main_lock": True,
            },
            {
                "game_id": not_known_target["game_id"],
                "gsis_id": not_known_target["gsis_id"],
                "active_status": "Inactive",
                "is_starter": False,
                "kickoff_utc": not_known_target["kickoff_utc"],
                "known_at_main_lock": False,
            },
        ],
        schema=roster_rows.schema,
    )
    roster_path = lake.root_dir / "silver" / "dfs" / "dfs_pregame_roster.parquet"
    roster_path.parent.mkdir(parents=True, exist_ok=True)
    pl.concat([roster_rows, last_overrides]).write_parquet(roster_path)

    out_dir = tmp_path / "pg_out"
    run_walk_forward_projection_model(lake.features_dir, out_dir, "run_pg", pregame_roster_path=roster_path)
    pp = pl.read_parquet(out_dir / "player_game_projections.parquet")

    row_inact = pp.filter(
        (pl.col("game_id") == inactive_target["game_id"]) & (pl.col("gsis_id") == inactive_target["gsis_id"])
    ).row(0, named=True)
    row_unknown = pp.filter(
        (pl.col("game_id") == not_known_target["game_id"]) & (pl.col("gsis_id") == not_known_target["gsis_id"])
    ).row(0, named=True)
    assert row_inact["projected_plays_offense_probability"] == 0.0
    assert row_inact["projected_draftkings_offense_points"] == 0.0
    assert row_unknown["projected_plays_offense_probability"] > 0.0

    summary = build_projection_tables(lake)
    assert summary.published


def test_upgraded_publish_gates_are_blocking_and_reject_degraded_quantiles_and_scaling(
    league_build: LeagueBuild, baseline_projections_lake: LakeStore, tmp_path: Path
):
    quality = baseline_projections_lake.load_projections_quality_report()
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
            "projections_team_conservation_summary",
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


def test_build_projections_tracks_dfs_pregame_roster_changes_without_features_rebuild(
    baseline_projections_lake: LakeStore, tmp_path: Path
):
    lake = _copy_lake(baseline_projections_lake, tmp_path)
    initial_state = lake.load_projections_state()
    assert initial_state is not None and initial_state.extra_inputs == {}
    assert not (lake.root_dir / "_cache" / "gold_projections").exists()
    assert projections_needs_rebuild(lake) is None
    assert verify_projection_tables(lake) == (2, [])

    proj_state_path = lake.manifest_dir / "projections_state.json"
    legacy_payload = json.loads(proj_state_path.read_text(encoding="utf-8"))
    legacy_payload.pop("extra_inputs", None)
    proj_state_path.write_text(json.dumps(legacy_payload), encoding="utf-8")
    loaded_legacy = lake.load_projections_state()
    assert isinstance(loaded_legacy, ProjectionsState) and loaded_legacy.extra_inputs == {}
    assert projections_needs_rebuild(lake) is None
    assert verify_projection_tables(lake) == (2, [])

    pf = pl.read_parquet(lake.features_dir / "player_game_features.parquet")
    max_season = int(pf["season"].max())
    max_week = int(pf.filter(pl.col("season") == max_season)["week"].max())
    eligible_last = pf.filter(
        (pl.col("season") == max_season)
        & (pl.col("week") == max_week)
        & pl.col("on_active_roster")
        & (pl.col("report_status").fill_null("") != "Out")
    ).sort(["game_id", "gsis_id"])
    assert len(eligible_last) >= 2
    first_target = eligible_last.row(0, named=True)
    second_target = eligible_last.row(1, named=True)

    roster_schema = {
        "game_id": pl.String,
        "gsis_id": pl.String,
        "active_status": pl.String,
        "is_starter": pl.Boolean,
        "kickoff_utc": pl.Datetime("us", "UTC"),
        "known_at_main_lock": pl.Boolean,
    }
    roster_path = lake.root_dir / "silver" / "dfs" / "dfs_pregame_roster.parquet"
    roster_path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        [
            {
                "game_id": first_target["game_id"],
                "gsis_id": first_target["gsis_id"],
                "active_status": "Inactive",
                "is_starter": False,
                "kickoff_utc": first_target["kickoff_utc"],
                "known_at_main_lock": True,
            }
        ],
        schema=roster_schema,
    ).write_parquet(roster_path)

    assert projections_needs_rebuild(lake) is not None
    assert verify_projection_tables(lake)[1]
    with pytest.raises(ValueError):
        create_snapshot(lake, name="blocked_proj_extra")
    summary2 = build_projection_tables(lake)
    assert summary2.published
    assert not (lake.root_dir / "_cache" / "gold_projections").exists()
    assert summary2.changes is not None
    assert all("projection_run_id" not in change.changed_columns for change in summary2.changes)
    state2 = lake.load_projections_state()
    assert state2 is not None
    assert state2.extra_inputs == {"silver/dfs/dfs_pregame_roster.parquet": compute_file_sha256(roster_path)}
    assert projections_needs_rebuild(lake) is None
    assert verify_projection_tables(lake) == (2, [])

    pp2 = pl.read_parquet(lake.gold_projections_dir / "player_game_projections.parquet")
    row_first = pp2.filter(
        (pl.col("game_id") == first_target["game_id"]) & (pl.col("gsis_id") == first_target["gsis_id"])
    ).row(0, named=True)
    assert row_first["projected_draftkings_offense_points"] == 0.0

    pl.DataFrame(
        [
            {
                "game_id": first_target["game_id"],
                "gsis_id": first_target["gsis_id"],
                "active_status": "Inactive",
                "is_starter": False,
                "kickoff_utc": first_target["kickoff_utc"],
                "known_at_main_lock": True,
            },
            {
                "game_id": second_target["game_id"],
                "gsis_id": second_target["gsis_id"],
                "active_status": "Inactive",
                "is_starter": False,
                "kickoff_utc": second_target["kickoff_utc"],
                "known_at_main_lock": True,
            },
        ],
        schema=roster_schema,
    ).write_parquet(roster_path)

    assert projections_needs_rebuild(lake) is not None
    assert verify_projection_tables(lake)[1]
    summary3 = build_projection_tables(lake)
    assert summary3.published
    assert projections_needs_rebuild(lake) is None
    assert verify_projection_tables(lake) == (2, [])
    state3 = lake.load_projections_state()
    assert state3 is not None
    assert state3.extra_inputs == {"silver/dfs/dfs_pregame_roster.parquet": compute_file_sha256(roster_path)}
    pp3 = pl.read_parquet(lake.gold_projections_dir / "player_game_projections.parquet")
    row_second = pp3.filter(
        (pl.col("game_id") == second_target["game_id"]) & (pl.col("gsis_id") == second_target["gsis_id"])
    ).row(0, named=True)
    assert row_second["projected_draftkings_offense_points"] == 0.0

    roster_path.unlink()
    assert projections_needs_rebuild(lake) is not None
    assert verify_projection_tables(lake)[1]


def test_create_snapshot_blocks_when_dfs_pregame_roster_added_with_valid_dfs_state(
    baseline_projections_lake: LakeStore, tmp_path: Path
):
    lake = _copy_lake(baseline_projections_lake, tmp_path)
    initial_state = lake.load_projections_state()
    assert initial_state is not None and initial_state.extra_inputs == {}

    pf = pl.read_parquet(lake.features_dir / "player_game_features.parquet")
    max_season = int(pf["season"].max())
    max_week = int(pf.filter(pl.col("season") == max_season)["week"].max())
    target = (
        pf.filter(
            (pl.col("season") == max_season)
            & (pl.col("week") == max_week)
            & pl.col("on_active_roster")
            & (pl.col("report_status").fill_null("") != "Out")
        )
        .sort(["game_id", "gsis_id"])
        .row(0, named=True)
    )

    roster_path = lake.silver_dfs_dir / "dfs_pregame_roster.parquet"
    roster_path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        [
            {
                "game_id": target["game_id"],
                "gsis_id": target["gsis_id"],
                "active_status": "Inactive",
                "is_starter": False,
                "kickoff_utc": target["kickoff_utc"],
                "known_at_main_lock": True,
            }
        ],
        schema={
            "game_id": pl.String,
            "gsis_id": pl.String,
            "active_status": pl.String,
            "is_starter": pl.Boolean,
            "kickoff_utc": pl.Datetime("us", "UTC"),
            "known_at_main_lock": pl.Boolean,
        },
    ).write_parquet(roster_path)
    lake.save_dfs_silver_state(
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
        )
    )

    with pytest.raises(ValueError) as exc_info:
        create_snapshot(lake, name="blocked_valid_dfs_state")
    assert "dfs_pregame_roster.parquet" in str(exc_info.value)

    summary = build_projection_tables(lake)
    assert summary.published
    snap = create_snapshot(lake, name="unblocked_valid_dfs_state")
    assert snap.snapshot_id == "unblocked_valid_dfs_state"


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
        assert not case_lake.projections_dir.exists()
        assert exc_info.value.report is not None
        range_outcomes = [
            outcome
            for outcome in exc_info.value.report.errors
            if outcome.name == "projections_no_nonfinite_floats_and_valid_ranges"
        ]
        assert len(range_outcomes) == 1
        assert (expected_table, column, "1") in range_outcomes[0].sample_rows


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
    assert summary_seq.published and summary_seq.report.passed
    assert summary_par.published and summary_par.report.passed
    for table_name in PROJECTION_TABLE_NAMES:
        frame_seq = pl.read_parquet(lake_seq.projections_dir / f"{table_name}.parquet").drop("projection_as_of_utc")
        frame_par = pl.read_parquet(lake_par.projections_dir / f"{table_name}.parquet").drop("projection_as_of_utc")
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


def _dense_naive_ridge(
    x_raw: np.ndarray,
    y: np.ndarray,
    l2_per_row: float,
    min_l2: float,
    *,
    weights: np.ndarray | None = None,
    std_floor: np.ndarray | None = None,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    counts = np.sum(~np.isnan(x_raw), axis=0)
    sums = np.nansum(x_raw, axis=0)
    col_means = np.where(counts > 0, sums / np.maximum(counts, 1), 0.0)
    x_imp = np.where(np.isnan(x_raw), col_means, x_raw)
    n, p = x_imp.shape
    xd = np.empty((n, p + 1), dtype=np.float64)
    xd[:, 0] = 1.0
    if weights is None:
        sw = float(n)
        mean = x_imp.mean(axis=0)
        std = x_imp.std(axis=0)
        std = np.where(std > 1e-8, np.maximum(std, std_floor) if std_floor is not None else std, 1.0)
        xd[:, 1:] = (x_imp - mean) / std
        xtx = xd.T @ xd
        xty = xd.T @ y
    else:
        sw = float(weights.sum())
        mean = (weights @ x_imp) / sw
        diff = x_imp - mean
        std = np.sqrt((weights @ (diff * diff)) / sw)
        std = np.where(std > 1e-8, np.maximum(std, std_floor) if std_floor is not None else std, 1.0)
        xd[:, 1:] = diff / std
        xtx = (xd.T * weights) @ xd
        xty = xd.T @ (weights * y)
    reg = np.full(p + 1, max(min_l2, l2_per_row * sw), dtype=np.float64)
    reg[0] = 1e-6
    xtx[np.diag_indices(p + 1)] += reg
    w = np.linalg.solve(xtx, xty)
    return w, mean, std, w[0] + xd[:, 1:] @ w[1:], col_means


def test_expanding_ridge_incremental_cholesky_matches_dense_naive_ridge():
    rng = np.random.default_rng(42)
    n_rows, n_features = 260, 24
    x = rng.normal(loc=12.0, scale=4.5, size=(n_rows, n_features))
    x[:, 0] = 7.5
    x[:90, 1] = np.nan
    for col in range(2, n_features - 2):
        nan_mask = rng.random(n_rows) < 0.14
        x[nan_mask, col] = np.nan
    x_test = rng.normal(loc=12.0, scale=4.5, size=(32, n_features))
    x_test[rng.random(x_test.shape) < 0.2] = np.nan

    true_beta = rng.normal(0.0, 0.4, size=n_features)
    y_skill = np.maximum(0.0, 8.0 + np.where(np.isnan(x), 12.0, x) @ true_beta + rng.normal(0.0, 2.5, size=n_rows))
    std_floor = np.concatenate([np.zeros(n_features - 3), np.full(3, 0.25)])

    skill_fitter = ExpandingRidgeFitter(x, y_skill, std_floor=std_floor)
    for cutoff in (25, 45, 80, 110, 155, 210, 260):
        w_inc, m_inc, s_inc, raw_inc, cm_inc = skill_fitter.fit_prefix(cutoff, l2_per_row=0.025, min_l2=2.0)
        w_ref, m_ref, s_ref, raw_ref, cm_ref = _dense_naive_ridge(
            x[:cutoff], y_skill[:cutoff], 0.025, 2.0, std_floor=std_floor
        )
        np.testing.assert_allclose(cm_inc, cm_ref, atol=1e-10, rtol=0.0)
        np.testing.assert_allclose(m_inc, m_ref, atol=1e-10, rtol=0.0)
        np.testing.assert_allclose(s_inc, s_ref, atol=1e-10, rtol=0.0)
        np.testing.assert_allclose(w_inc, w_ref, atol=1e-10, rtol=0.0)
        np.testing.assert_allclose(raw_inc, raw_ref, atol=1e-10, rtol=0.0)
        te_inc = w_inc[0] + ((np.where(np.isnan(x_test), cm_inc, x_test) - m_inc) / s_inc) @ w_inc[1:]
        te_ref = w_ref[0] + ((np.where(np.isnan(x_test), cm_ref, x_test) - m_ref) / s_ref) @ w_ref[1:]
        np.testing.assert_allclose(te_inc, te_ref, atol=1e-10, rtol=0.0)

    row_seasons = np.repeat(np.arange(2016, 2026), 26).astype(np.float64)
    y_dst = 6.5 + np.where(np.isnan(x), 12.0, x) @ (0.25 * true_beta) + rng.normal(0.0, 3.0, size=n_rows)
    dst_fitter = ExpandingRidgeFitter(x, y_dst, row_seasons=row_seasons, half_life_seasons=4.0)
    for cutoff, target_season in ((30, 2018), (78, 2019), (130, 2021), (182, 2023), (234, 2025), (260, 2026)):
        weights = np.power(0.5, (target_season - row_seasons[:cutoff]) / 4.0)
        w_inc, m_inc, s_inc, raw_inc, cm_inc = dst_fitter.fit_prefix(
            cutoff, l2_per_row=0.12, min_l2=5.0, target_season=target_season
        )
        w_ref, m_ref, s_ref, raw_ref, cm_ref = _dense_naive_ridge(
            x[:cutoff], y_dst[:cutoff], 0.12, 5.0, weights=weights
        )
        np.testing.assert_allclose(cm_inc, cm_ref, atol=1e-10, rtol=0.0)
        np.testing.assert_allclose(m_inc, m_ref, atol=1e-10, rtol=0.0)
        np.testing.assert_allclose(s_inc, s_ref, atol=1e-10, rtol=0.0)
        np.testing.assert_allclose(w_inc, w_ref, atol=1e-10, rtol=0.0)
        np.testing.assert_allclose(raw_inc, raw_ref, atol=1e-10, rtol=0.0)
        te_inc = w_inc[0] + ((np.where(np.isnan(x_test), cm_inc, x_test) - m_inc) / s_inc) @ w_inc[1:]
        te_ref = w_ref[0] + ((np.where(np.isnan(x_test), cm_ref, x_test) - m_ref) / s_ref) @ w_ref[1:]
        np.testing.assert_allclose(te_inc, te_ref, atol=1e-10, rtol=0.0)
