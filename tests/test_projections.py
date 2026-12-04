"""Walk-forward DraftKings Classic projection tables: determinism, point-in-time isolation, adversarial fault
injection, vocabulary compliance, CLI lifecycle, and frozen snapshots."""

from __future__ import annotations

import shutil
from pathlib import Path

import polars as pl
import pytest
from conftest import CliResult, LeagueBuild

from nfl_lake.gold.projections.builder import (
    MODEL_ID,
    PROJECTION_MIN_SEASON,
    PROJECTION_TABLE_NAMES,
    ProjectionsBuildFailed,
    build_projection_tables,
    find_projections_damage,
    projections_needs_rebuild,
    run_walk_forward_projection_model,
    verify_projection_tables,
)
from nfl_lake.platform.query import connect_lake, profile_table, run_read_only_query
from nfl_lake.platform.store import compute_file_sha256, recover_interrupted_projections_publish
from nfl_lake.platform.vocabulary import audit_lake_vocabulary


def _failed_check_names(error: ProjectionsBuildFailed) -> set[str]:
    assert error.report is not None
    return {outcome.name for outcome in error.report.errors}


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
        "projected_draftkings_offense_points_p50",
        "projected_draftkings_offense_points_p75",
        "projected_draftkings_offense_points_p90",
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
    copy = league_build.copy_to(tmp_path)
    lake = copy.lake

    def leaky_runner(features_dir: Path, staged_dir: Path, projection_run_id: str, model_id: str) -> dict[str, int]:
        counts = run_walk_forward_projection_model(features_dir, staged_dir, projection_run_id, model_id)
        pf = pl.read_parquet(features_dir / "player_game_features.parquet").select(
            ["game_id", "gsis_id", "realized_draftkings_offense_points"]
        )
        pp = pl.read_parquet(staged_dir / "player_game_projections.parquet").join(pf, on=["game_id", "gsis_id"])
        leaked = pp.with_columns(
            pl.when(pl.col("realized_draftkings_offense_points").is_not_null())
            .then(pl.col("projected_draftkings_offense_points") + 0.05 * pl.col("realized_draftkings_offense_points"))
            .otherwise(pl.col("projected_draftkings_offense_points"))
            .alias("projected_draftkings_offense_points")
        ).drop("realized_draftkings_offense_points")
        leaked.write_parquet(staged_dir / "player_game_projections.parquet")
        return counts

    with pytest.raises(ProjectionsBuildFailed) as exc_info:
        build_projection_tables(lake, model_runner=leaky_runner)

    assert "projections_known_before_kickoff" in _failed_check_names(exc_info.value)
    assert not lake.projections_dir.exists()
    assert lake.load_projections_state() is None


def test_nonzero_ruled_out_projection_fails_inactive_and_bye_zero_and_publishes_nothing(
    league_build: LeagueBuild, tmp_path: Path
):
    copy = league_build.copy_to(tmp_path)
    lake = copy.lake
    pf_path = lake.features_dir / "player_game_features.parquet"
    pf = pl.read_parquet(pf_path)
    target_row = pf.filter(pl.col("season") >= PROJECTION_MIN_SEASON).head(1)
    target_game = str(target_row["game_id"][0])
    target_gsis = str(target_row["gsis_id"][0])
    updated_pf = pf.with_columns(
        pl.when((pl.col("game_id") == target_game) & (pl.col("gsis_id") == target_gsis))
        .then(pl.lit("Out"))
        .otherwise(pl.col("report_status"))
        .alias("report_status")
    )
    updated_pf.write_parquet(pf_path)
    feat_state = lake.load_features_state()
    assert feat_state is not None
    updated_tables = dict(feat_state.tables)
    pf_rel = lake.relative_posix_path(pf_path)
    updated_tables["player_game_features"] = feat_state.tables["player_game_features"].model_copy(
        update={"files": {pf_rel: compute_file_sha256(pf_path)}}
    )
    lake.save_features_state(feat_state.model_copy(update={"tables": updated_tables}))

    def out_nonzero_runner(
        features_dir: Path, staged_dir: Path, projection_run_id: str, model_id: str
    ) -> dict[str, int]:
        counts = run_walk_forward_projection_model(features_dir, staged_dir, projection_run_id, model_id)
        pp = pl.read_parquet(staged_dir / "player_game_projections.parquet")
        broken = pp.with_columns(
            pl.when(pl.col("report_status") == "Out")
            .then(pl.lit(1.5))
            .otherwise(pl.col("projected_draftkings_offense_points"))
            .alias("projected_draftkings_offense_points")
        )
        broken.write_parquet(staged_dir / "player_game_projections.parquet")
        return counts

    with pytest.raises(ProjectionsBuildFailed) as exc_info:
        build_projection_tables(lake, model_runner=out_nonzero_runner)

    assert "projections_inactive_and_bye_zero" in _failed_check_names(exc_info.value)
    assert not lake.projections_dir.exists()


def test_worse_than_baseline_model_fails_walk_forward_gate_and_publishes_nothing(
    league_build: LeagueBuild, tmp_path: Path
):
    copy = league_build.copy_to(tmp_path)
    lake = copy.lake

    def bad_model_runner(features_dir: Path, staged_dir: Path, projection_run_id: str, model_id: str) -> dict[str, int]:
        counts = run_walk_forward_projection_model(features_dir, staged_dir, projection_run_id, model_id)
        pp = pl.read_parquet(staged_dir / "player_game_projections.parquet")
        is_elig = pl.col("on_active_roster") & (pl.col("report_status").fill_null("") != "Out")
        bad_pp = pp.with_columns(
            pl.when(is_elig).then(pl.lit(1.0)).otherwise(pl.lit(0.0)).alias("projected_plays_offense_probability"),
            pl.when(is_elig)
            .then(pl.lit(0.5))
            .otherwise(pl.lit(0.0))
            .alias("projected_draftkings_offense_points_if_plays"),
            pl.lit(1.0).alias("projected_team_reconciliation_factor"),
            pl.when(is_elig).then(pl.lit(0.5)).otherwise(pl.lit(0.0)).alias("projected_draftkings_offense_points"),
            pl.when(is_elig).then(pl.lit(0.5)).otherwise(pl.lit(0.0)).alias("projected_draftkings_offense_points_p50"),
            pl.when(is_elig).then(pl.lit(0.5)).otherwise(pl.lit(0.0)).alias("projected_draftkings_offense_points_p75"),
            pl.when(is_elig).then(pl.lit(0.5)).otherwise(pl.lit(0.0)).alias("projected_draftkings_offense_points_p90"),
        )
        team_sums = bad_pp.group_by(["game_id", "team"]).agg(
            pl.col("projected_draftkings_offense_points").sum().alias("sum_pts")
        )
        tp = (
            pl.read_parquet(staged_dir / "team_game_projections.parquet")
            .join(team_sums, on=["game_id", "team"], how="left")
            .with_columns(
                pl.col("sum_pts").fill_null(0.0).alias("projected_team_skill_draftkings_points"),
                pl.lit(1.0).alias("projected_team_reconciliation_factor"),
                pl.lit(-5.0).alias("projected_draftkings_dst_points"),
                pl.lit(-5.0).alias("projected_draftkings_dst_points_p50"),
                pl.lit(-5.0).alias("projected_draftkings_dst_points_p75"),
                pl.lit(-5.0).alias("projected_draftkings_dst_points_p90"),
            )
            .drop("sum_pts")
        )
        bad_pp.write_parquet(staged_dir / "player_game_projections.parquet")
        tp.write_parquet(staged_dir / "team_game_projections.parquet")
        return counts

    with pytest.raises(ProjectionsBuildFailed) as exc_info:
        build_projection_tables(lake, model_runner=bad_model_runner)

    failed = _failed_check_names(exc_info.value)
    assert "projections_walk_forward_backtest_gate" in failed
    assert not lake.projections_dir.exists()


def test_broken_team_conservation_and_duplicate_keys_fail_and_publish_nothing(
    league_build: LeagueBuild, tmp_path: Path
):
    copy = league_build.copy_to(tmp_path)
    lake = copy.lake

    def inflated_runner(features_dir: Path, staged_dir: Path, projection_run_id: str, model_id: str) -> dict[str, int]:
        run_walk_forward_projection_model(features_dir, staged_dir, projection_run_id, model_id)
        pp = pl.read_parquet(staged_dir / "player_game_projections.parquet").with_columns(
            (pl.col("projected_draftkings_offense_points_if_plays") * 2.0).alias(
                "projected_draftkings_offense_points_if_plays"
            ),
            (pl.col("projected_draftkings_offense_points") * 2.0).alias("projected_draftkings_offense_points"),
        )
        team_sums = pp.group_by(["game_id", "team"]).agg(
            pl.col("projected_draftkings_offense_points").sum().alias("sum_pts")
        )
        tp = (
            pl.read_parquet(staged_dir / "team_game_projections.parquet")
            .join(team_sums, on=["game_id", "team"], how="left")
            .with_columns(pl.col("sum_pts").fill_null(0.0).alias("projected_team_skill_draftkings_points"))
            .drop("sum_pts")
        )
        dup_pp = pl.concat([pp, pp.head(1)])
        dup_pp.write_parquet(staged_dir / "player_game_projections.parquet")
        tp.write_parquet(staged_dir / "team_game_projections.parquet")
        return {"team_game_projections": len(tp), "player_game_projections": len(dup_pp)}

    with pytest.raises(ProjectionsBuildFailed) as exc_info:
        build_projection_tables(lake, model_runner=inflated_runner)

    failed = _failed_check_names(exc_info.value)
    assert "projections_one_row_per_key" in failed
    assert "projections_team_conservation_summary" in failed
    assert not lake.projections_dir.exists()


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


def test_null_projections_fail_inactive_and_range_checks_and_publish_nothing(league_build: LeagueBuild, tmp_path: Path):
    copy = league_build.copy_to(tmp_path)
    lake = copy.lake
    pf_path = lake.features_dir / "player_game_features.parquet"
    pf = pl.read_parquet(pf_path)
    target_row = pf.filter(pl.col("season") >= PROJECTION_MIN_SEASON).head(1)
    target_game = str(target_row["game_id"][0])
    target_gsis = str(target_row["gsis_id"][0])
    pf.with_columns(
        pl.when((pl.col("game_id") == target_game) & (pl.col("gsis_id") == target_gsis))
        .then(pl.lit("Out"))
        .otherwise(pl.col("report_status"))
        .alias("report_status")
    ).write_parquet(pf_path)
    _resave_features_state(lake)

    def null_runner(features_dir: Path, staged_dir: Path, projection_run_id: str, model_id: str) -> dict[str, int]:
        counts = run_walk_forward_projection_model(features_dir, staged_dir, projection_run_id, model_id)
        pp = (
            pl.read_parquet(staged_dir / "player_game_projections.parquet")
            .with_row_index("row_idx")
            .with_columns(
                pl.when(pl.col("report_status") == "Out")
                .then(pl.lit(None, dtype=pl.Float64))
                .otherwise(pl.col("projected_draftkings_offense_points"))
                .alias("projected_draftkings_offense_points"),
                pl.when(pl.col("row_idx") == 0)
                .then(pl.lit(None, dtype=pl.Float64))
                .otherwise(pl.col("projected_draftkings_offense_points_p90"))
                .alias("projected_draftkings_offense_points_p90"),
            )
            .drop("row_idx")
        )
        pp.write_parquet(staged_dir / "player_game_projections.parquet")
        tp = (
            pl.read_parquet(staged_dir / "team_game_projections.parquet")
            .with_row_index("row_idx")
            .with_columns(
                pl.when(pl.col("row_idx") == 0)
                .then(pl.lit(None, dtype=pl.Float64))
                .otherwise(pl.col("projected_team_skill_draftkings_points"))
                .alias("projected_team_skill_draftkings_points"),
                pl.when(pl.col("row_idx") == 0)
                .then(pl.lit(None, dtype=pl.Float64))
                .otherwise(pl.col("projected_draftkings_dst_points_p90"))
                .alias("projected_draftkings_dst_points_p90"),
            )
            .drop("row_idx")
        )
        tp.write_parquet(staged_dir / "team_game_projections.parquet")
        return counts

    with pytest.raises(ProjectionsBuildFailed) as exc_info:
        build_projection_tables(lake, model_runner=null_runner)

    failed = _failed_check_names(exc_info.value)
    assert "projections_inactive_and_bye_zero" in failed
    assert "projections_no_nonfinite_floats_and_valid_ranges" in failed
    assert not lake.projections_dir.exists()


def test_global_future_feature_leakage_on_all_played_lake_fails_known_before_kickoff(
    league_build: LeagueBuild, tmp_path: Path
):
    copy = league_build.copy_to(tmp_path)
    lake = copy.lake
    tf_path = lake.features_dir / "team_game_features.parquet"
    tf_played = pl.read_parquet(tf_path).filter(pl.col("is_played"))
    last_row = tf_played.sort(["season", "week"]).tail(1)
    last_season, last_week = int(last_row["season"][0]), int(last_row["week"][0])
    is_last_week = (pl.col("season") == last_season) & (pl.col("week") == last_week)
    tf_played.with_columns(
        pl.when(is_last_week)
        .then(pl.col("team_implied_total") + 2.0)
        .otherwise(pl.col("team_implied_total"))
        .alias("team_implied_total")
    ).write_parquet(tf_path)
    pf_path = lake.features_dir / "player_game_features.parquet"
    pl.read_parquet(pf_path).filter(pl.col("is_played")).with_columns(
        pl.when(is_last_week)
        .then(pl.col("team_implied_total") + 2.0)
        .otherwise(pl.col("team_implied_total"))
        .alias("team_implied_total")
    ).write_parquet(pf_path)
    _resave_features_state(lake)

    def future_feature_leaky_runner(
        features_dir: Path, staged_dir: Path, projection_run_id: str, model_id: str
    ) -> dict[str, int]:
        counts = run_walk_forward_projection_model(features_dir, staged_dir, projection_run_id, model_id)
        tf = pl.read_parquet(features_dir / "team_game_features.parquet")
        global_imp_mean = float(tf["team_implied_total"].drop_nulls().mean())
        tp = pl.read_parquet(staged_dir / "team_game_projections.parquet").with_columns(
            (pl.col("projected_draftkings_dst_points") + 0.01 * global_imp_mean).alias(
                "projected_draftkings_dst_points"
            ),
            (pl.col("projected_draftkings_dst_points_p50") + 0.01 * global_imp_mean).alias(
                "projected_draftkings_dst_points_p50"
            ),
            (pl.col("projected_draftkings_dst_points_p75") + 0.01 * global_imp_mean).alias(
                "projected_draftkings_dst_points_p75"
            ),
            (pl.col("projected_draftkings_dst_points_p90") + 0.01 * global_imp_mean).alias(
                "projected_draftkings_dst_points_p90"
            ),
        )
        tp.write_parquet(staged_dir / "team_game_projections.parquet")
        return counts

    with pytest.raises(ProjectionsBuildFailed) as exc_info:
        build_projection_tables(lake, model_runner=future_feature_leaky_runner)

    assert "projections_known_before_kickoff" in _failed_check_names(exc_info.value)
    assert not lake.projections_dir.exists()


def test_projections_needs_rebuild_after_features_recovery_and_when_features_missing(
    league_build: LeagueBuild, tmp_path: Path
):
    copy = league_build.copy_to(tmp_path)
    lake = copy.lake
    build_projection_tables(lake)

    tf_path = lake.features_dir / "team_game_features.parquet"
    pl.read_parquet(tf_path).with_columns(
        (pl.col("team_implied_total") + 0.0001).alias("team_implied_total")
    ).write_parquet(tf_path)
    _resave_features_state(lake)
    shutil.move(str(lake.features_dir), str(lake.features_backup_dir))

    assert projections_needs_rebuild(lake) is None
    assert projections_needs_rebuild(lake, after_recovery=True) is not None

    shutil.rmtree(lake.features_backup_dir)
    (lake.manifest_dir / "features_state.json").unlink()
    assert projections_needs_rebuild(lake) is not None


def test_zero_draft_round_and_missing_vegas_lines_build_cleanly(league_build: LeagueBuild, tmp_path: Path):
    copy = league_build.copy_to(tmp_path)
    lake = copy.lake
    for fname in ("team_game_features.parquet", "player_game_features.parquet"):
        path = lake.features_dir / fname
        df = pl.read_parquet(path)
        null_cols = [
            col
            for col in ("team_implied_total", "opponent_implied_total", "favored_by", "total_line")
            if col in df.columns
        ]
        updated = df.with_columns([pl.lit(None, dtype=pl.Float64).alias(col) for col in null_cols])
        if fname == "player_game_features.parquet":
            draft_dtype = updated["draft_round"].dtype
            updated = (
                updated.with_row_index("row_idx")
                .with_columns(
                    pl.when(pl.col("row_idx") == 0)
                    .then(pl.lit(0, dtype=draft_dtype))
                    .otherwise(pl.col("draft_round"))
                    .alias("draft_round")
                )
                .drop("row_idx")
            )
        updated.write_parquet(path)
    _resave_features_state(lake)

    summary = build_projection_tables(lake)
    assert summary.published
    assert summary.report.passed
    assert summary.row_counts_by_table["player_game_projections"] > 0


def test_small_warmup_with_negative_mean_points_clamps_prior_nonnegative(league_build: LeagueBuild, tmp_path: Path):
    copy = league_build.copy_to(tmp_path)
    lake = copy.lake
    tf_path = lake.features_dir / "team_game_features.parquet"
    pf_path = lake.features_dir / "player_game_features.parquet"
    tf = pl.read_parquet(tf_path)
    pf = pl.read_parquet(pf_path)

    warmup_game = str(tf.filter((pl.col("season") < PROJECTION_MIN_SEASON) & pl.col("is_played"))["game_id"][0])
    target_game = str(tf.filter(pl.col("season") >= PROJECTION_MIN_SEASON)["game_id"][0])
    tf.filter(pl.col("game_id").is_in([warmup_game, target_game])).write_parquet(tf_path)
    pf.filter(pl.col("game_id").is_in([warmup_game, target_game])).with_columns(
        pl.when(pl.col("game_id") == warmup_game)
        .then(pl.lit(-2.0))
        .otherwise(pl.col("realized_draftkings_offense_points"))
        .alias("realized_draftkings_offense_points"),
        pl.when(pl.col("game_id") == target_game)
        .then(pl.lit(0))
        .otherwise(pl.col("prior_offense_games_l8"))
        .alias("prior_offense_games_l8"),
    ).write_parquet(pf_path)
    _resave_features_state(lake)

    summary = build_projection_tables(lake)
    assert summary.published
    assert summary.report.passed
    pp = pl.read_parquet(lake.projections_dir / "player_game_projections.parquet")
    assert len(pp) > 0
    assert float(pp["projected_draftkings_offense_points_if_plays"].min()) >= 0.0
    assert float(pp["projected_draftkings_offense_points"].min()) >= 0.0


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

    recovered_note = recover_interrupted_projections_publish(lake)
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
    copy = league_build.copy_to(tmp_path)
    lake = copy.lake
    pf_path = lake.features_dir / "player_game_features.parquet"
    pf = pl.read_parquet(pf_path)
    played_te = pf.filter(
        pl.col("is_played")
        & (pl.col("season") >= PROJECTION_MIN_SEASON)
        & (pl.col("classic_position") == "TE")
        & pl.col("on_active_roster")
        & (pl.col("report_status").fill_null("") != "Out")
    )
    target_season = int(played_te["season"].max())
    target_week = int(played_te.filter(pl.col("season") == target_season)["week"].max())
    updated_pf = (
        pf.with_row_index("row_idx")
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
    )
    updated_pf.write_parquet(pf_path)
    _resave_features_state(lake)

    def saturated_runner(features_dir: Path, staged_dir: Path, projection_run_id: str, model_id: str) -> dict[str, int]:
        counts = run_walk_forward_projection_model(features_dir, staged_dir, projection_run_id, model_id)
        is_target_te = (
            (pl.col("season") == target_season)
            & (pl.col("week") == target_week)
            & (pl.col("classic_position") == "TE")
            & pl.col("on_active_roster")
            & (pl.col("report_status").fill_null("") != "Out")
        )
        pp = pl.read_parquet(staged_dir / "player_game_projections.parquet").with_columns(
            pl.when(is_target_te)
            .then(pl.lit(1.0))
            .otherwise(pl.col("projected_plays_offense_probability"))
            .alias("projected_plays_offense_probability"),
        )
        pp.write_parquet(staged_dir / "player_game_projections.parquet")
        return counts

    with pytest.raises(ProjectionsBuildFailed) as exc_info:
        build_projection_tables(lake, model_runner=saturated_runner)

    assert "projections_participation_probability_not_saturated" in _failed_check_names(exc_info.value)
    assert not lake.projections_dir.exists()


def test_snapshot_regime_adapts_backup_qb_projections_without_lookahead(league_build: LeagueBuild, tmp_path: Path):
    copy = league_build.copy_to(tmp_path)
    lake = copy.lake
    pf_path = lake.features_dir / "player_game_features.parquet"
    pf = pl.read_parquet(pf_path)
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
    updated = pf.with_columns(
        pl.when(is_snapshot_window).then(pl.lit("snapshot")).otherwise(pl.lit("weekly")).alias("depth_source_kind"),
        pl.when(is_backup_qb & pl.col("is_played") & pl.col("realized_played_offense_snap").fill_null(False))
        .then(pl.when(is_snapshot_window).then(pl.lit(0.5)).otherwise(pl.lit(12.0)))
        .otherwise(pl.col("realized_draftkings_offense_points"))
        .alias("realized_draftkings_offense_points"),
    )
    updated.write_parquet(pf_path)
    _resave_features_state(lake)

    summary = build_projection_tables(lake)
    assert summary.published
    assert summary.report.passed

    pp = pl.read_parquet(lake.projections_dir / "player_game_projections.parquet")
    backup_qbs = pp.filter(
        (pl.col("season") == target_season)
        & (pl.col("classic_position") == "QB")
        & (~pl.col("is_projected_starting_qb").fill_null(False))
        & pl.col("on_active_roster")
        & (pl.col("report_status").fill_null("") != "Out")
    )
    weekly_mean = float(
        backup_qbs.filter(pl.col("week") == snap_start_week - 1)["projected_draftkings_offense_points"].mean()
    )
    snapshot_late_mean = float(
        backup_qbs.filter(pl.col("week") == season_weeks[-1])["projected_draftkings_offense_points"].mean()
    )
    assert snapshot_late_mean < weekly_mean
