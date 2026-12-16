"""Challenger boundary and regression tests for Wave H1 (Silver DFS, Gold Features/Projections, Stream Collector)."""

from __future__ import annotations

import asyncio
import json
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import polars as pl
import pytest
from conftest import LeagueBuild

from nfl_lake.bronze.streams.runner import StreamCollectorDaemon
from nfl_lake.gold.features.builder import build_feature_tables
from nfl_lake.gold.projections.builder import (
    build_projection_tables,
    run_walk_forward_projection_model,
)
from nfl_lake.platform.store import LakeLocked, LakeStore, compute_file_sha256
from nfl_lake.silver.dfs import DfsSilverBuildFailed, build_silver_dfs_tables
from nfl_lake.silver.dfs.lineups import contest_lineup_parquet_schema


def _write_pq(path: Path, rows: list[tuple], cols: str, overrides: dict[str, pl.DataType] | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(rows, schema=cols.split(), schema_overrides=overrides, orient="row").write_parquet(path)


def _resave_features_state(lake: LakeStore) -> None:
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


def _seed_minimal_silver_dfs_inputs(lake: LakeStore) -> None:
    stat = lake.bronze_dir / "stat_api"
    for rel in (
        "dfs/slate_games_dk",
        "dfs/slate_players_dk",
        "dfs/player_stats_dk",
        "dfs/contests_dk",
        "dfs/contest_payouts_dk",
        "dfs/contest_ownership_dk",
        "dfs/contest_lineups_dk",
        "dfs/projections_dk_2026",
        "dfs/projected_ownership_dk_2026",
        "nfl/games",
        "nfl/game_lines",
        "nfl/game_weathers",
        "nfl/game_player_props",
        "nfl/game_team_rosters_pre",
    ):
        (stat / rel).mkdir(parents=True, exist_ok=True)

    t_early = "2026-09-13T17:00:00+00:00"
    t_late = "2026-09-13T20:25:00+00:00"
    _write_pq(
        lake.silver_nfl_dir / "game.parquet",
        [
            ("2026_01_BUF_NE", 2026, 1, "BUF", "NE", 24, 17, datetime(2026, 9, 13, 17, 0, tzinfo=UTC)),
            ("2026_01_KC_LV", 2026, 1, "KC", "LV", 31, 20, datetime(2026, 9, 13, 20, 25, tzinfo=UTC)),
        ],
        "game_id season week away_team home_team away_score home_score kickoff_utc",
        {"season": pl.Int32, "week": pl.Int32, "away_score": pl.Int32, "home_score": pl.Int32},
    )
    teams = ["BUF"] * 3 + ["NE"] * 3 + ["KC"] * 3 + ["LV"] * 3
    _write_pq(
        lake.silver_nfl_dir / "player.parquet",
        [(f"00-00300{i:02d}", f"Player {i}", f"Player {i}", f"Player {i}", t) for i, t in enumerate(teams, 1)],
        "gsis_id full_name display_name football_name latest_team",
    )
    _write_pq(
        stat / "nfl/teams.parquet",
        [
            (4, "BUF", "Buffalo Bills"),
            (16, "KC", "Kansas City Chiefs"),
            (17, "LV", "Las Vegas Raiders"),
            (22, "NE", "New England Patriots"),
        ],
        "id abbreviation full_name",
    )
    t_ids = [4, 4, 4, 22, 22, 22, 16, 16, 16, 17, 17, 17]
    _write_pq(
        stat / "nfl/players.parquet",
        [(100 + i, f"00-00300{i:02d}", f"Player {i}", tid) for i, tid in enumerate(t_ids, 1)],
        "id gsis_id full_name team_id",
    )
    _write_pq(
        stat / "nfl/operator_player_lookups_dk.parquet",
        [(1, "1101", 101, "Player 1", "QB")],
        "operator_id operator_player_id player_id player_name position",
    )
    _write_pq(
        stat / "nfl/games/season=2026.parquet",
        [
            (5001, 2026, 1, "BUF", "NE", t_early, "regular_season"),
            (5002, 2026, 1, "KC", "OAK", t_late, "regular_season"),
        ],
        "id season_id week away_team home_team game_time season_type",
    )
    _write_pq(
        stat / "dfs/slates_dk.parquet",
        [
            (9001, 151307, "classic", "Sun Main", "2026-09-13", t_early, 2, True),
            (9002, 151308, "showdown", "Afternoon Showdown", "2026-09-13", t_late, 1, False),
        ],
        "id external_id game_type name date start_time game_count main",
    )
    _write_pq(
        stat / "dfs/slate_games_dk/season=2026.parquet",
        [(6001, 9001, 5001), (6002, 9001, 5002), (6003, 9002, 5002)],
        "id slate_id game_id",
    )
    pos = ["QB", "RB", "WR", "QB", "RB", "WR", "QB", "RB", "WR", "QB", "RB", "TE"]
    sp_rows = [
        (7000 + i, 9001, 6001 if i <= 6 else 6002, 100 + i, t_ids[i - 1], str(8000 + i), str(1100 + i))
        + (f"Player {i}", pos[i - 1], pos[i - 1], 5000 + i * 100, 12.5, None, None)
        for i in range(1, 13)
    ]
    sp_rows += [
        (7099, 9001, 6001, 999, 4, "8099", "1999", "Bills", "DST", "DST", 3200, 7.0, None, None),
        (7101, 9002, 6003, 107, 16, "8101", "1107", "Player 7", "CPT", "CPT", 15000, 22.5, None, None),
        (7102, 9002, 6003, 107, 16, "8102", "1107", "Player 7", "QB", "QB", 10000, 15.0, None, None),
        (7198, 9002, 6003, 998, 16, "8198", "", "Chiefs", "CPT", "CPT", 6000, 10.5, None, None),
        (7199, 9002, 6003, 998, 16, "8199", "", "Chiefs", "DST", "DST", 4000, 7.0, None, None),
        *[
            (7100 + i - 5, 9002, 6003, 100 + i, t_ids[i - 1], str(8100 + i - 5), str(1100 + i))
            + (f"Player {i}", pos[i - 1], pos[i - 1], 5000 + i * 100, 12.5, None, None)
            for i in range(8, 13)
        ],
    ]
    _write_pq(
        stat / "dfs/slate_players_dk/season=2026.parquet",
        sp_rows,
        "id slate_id slate_game_id player_id team_id export_id external_id display_name position eligible_positions salary avg_points injury_status injury_details",
        {"injury_status": pl.String, "injury_details": pl.String},
    )


def test_m1a_dfs_game_line_mixed_case_null_and_opening_at_kickoff(tmp_path: Path) -> None:
    lake = LakeStore(tmp_path / "lake")
    _seed_minimal_silver_dfs_inputs(lake)
    stat = lake.bronze_dir / "stat_api"
    ln_rows = [
        (10, 2026, 5001, None, 6, True, -3.5, 45.5, -180, 155, 21.0, 24.5, "2026-09-13T17:00:00Z"),
        (11, 2026, 5001, " closing ", 6, True, -3.0, 46.0, -165, 145, 21.5, 24.5, "2026-09-13T17:00:00Z"),
        (12, 2026, 5001, "Closing", 6, False, -3.0, 46.0, -165, 145, 21.5, 24.5, "2026-09-13T16:59:59Z"),
        (13, 2026, 5001, None, 6, False, -3.0, 46.0, -165, 145, 21.5, 24.5, "2026-09-13T16:59:59Z"),
        (14, 2026, 5001, "Closing", 6, False, -3.0, 46.0, -165, 145, 21.5, 24.5, "2026-09-13T17:00:01Z"),
    ]
    _write_pq(
        stat / "nfl/game_lines/season=2026.parquet",
        ln_rows,
        "id season_id game_id source operator_id is_opening spread total moneyline_home moneyline_away implied_home_score implied_away_score captured_at",
        {"source": pl.String},
    )
    summary = build_silver_dfs_tables(lake)
    assert summary.published and summary.check_report.passed
    lines = pl.read_parquet(lake.silver_dfs_dir / "dfs_game_line.parquet").sort("line_id")
    by_id = {int(r["line_id"]): r["line_kind"] for r in lines.iter_rows(named=True)}
    assert by_id == {
        10: "post_kickoff",
        11: "closing",
        12: "closing",
        13: "pregame",
        14: "post_kickoff",
    }


def test_m1a_showdown_dst_cpt_flex_and_zero_entry_count_rejection(tmp_path: Path) -> None:
    lake = LakeStore(tmp_path / "lake")
    _seed_minimal_silver_dfs_inputs(lake)
    stat = lake.bronze_dir / "stat_api"
    t_late = "2026-09-13T20:25:00+00:00"
    _write_pq(
        stat / "dfs/contests_dk/season=2026.parquet",
        [
            (20012, 30012, 9002, "NFL Showdown Chiefs DST", 500, 2000, 4, 20, 1, 1, 1000)
            + (True, False, t_late, "Completed", "Completed", True, False),
        ],
        "id external_id slate_id name entry_fee prize_pool entry_count max_entries max_entries_per_user paid_places first_prize guaranteed qualifier start_time contest_state status complete_file file_sampled",
    )
    sd_rows = [
        ("20012", "9002", 99.5, 10.0, 1, "s1", 8101, 8199, 8104, 8105, 8106, 8107),
        ("20012", "9002", 95.0, 0.0, 2, "s2", 8198, 8102, 8104, 8105, 8106, 8107),
        ("20012", "9002", 90.0, 0.0, 3, "s3", 8103, 8102, 8104, 8105, 8106, 8107),
        ("20012", "9002", 85.0, 0.0, 4, "s4", 8104, 8103, 8105, 8106, 8107, 8199),
    ]
    pl.DataFrame(sd_rows, schema=contest_lineup_parquet_schema("showdown"), orient="row").write_parquet(
        stat / "dfs/contest_lineups_dk/season=2026_showdown.parquet"
    )
    summary = build_silver_dfs_tables(lake)
    assert summary.published and summary.check_report.passed

    own = pl.read_parquet(lake.silver_dfs_dir / "dfs_actual_ownership.parquet")
    assert own["actual_ownership"].sum() == pytest.approx(6.0)
    dst_cpt = own.filter((pl.col("slate_player_id") == "7198") & (pl.col("slot") == "CPT")).row(0, named=True)
    dst_flex = own.filter((pl.col("slate_player_id") == "7199") & (pl.col("slot") == "FLEX")).row(0, named=True)
    assert dst_cpt["actual_ownership"] == pytest.approx(0.25)
    assert dst_flex["actual_ownership"] == pytest.approx(0.50)
    assert dst_cpt["total_ownership"] == pytest.approx(0.75)
    assert dst_flex["total_ownership"] == pytest.approx(0.75)

    _write_pq(
        stat / "dfs/contests_dk/season=2026.parquet",
        [
            (20012, 30012, 9002, "Zero Entries", 500, 0, 0, 20, 1, 1, 1000)
            + (True, False, t_late, "Completed", "Completed", True, False),
        ],
        "id external_id slate_id name entry_fee prize_pool entry_count max_entries max_entries_per_user paid_places first_prize guaranteed qualifier start_time contest_state status complete_file file_sampled",
    )
    with pytest.raises(DfsSilverBuildFailed):
        build_silver_dfs_tables(lake)


@pytest.mark.slow
def test_m1a_dfs_weather_2025_prefers_prekickoff_over_at_kickoff(league_build: LeagueBuild, tmp_path: Path) -> None:
    lake = league_build.copy_to(tmp_path).lake
    tf = pl.read_parquet(lake.features_dir / "team_game_features.parquet")
    played_2025 = tf.filter(pl.col("is_played") & (pl.col("season") == 2025)).sort("kickoff_utc")
    game_ids = played_2025["game_id"].unique(maintain_order=True).to_list()
    assert len(game_ids) >= 2
    gid_both, gid_at_only = game_ids[0], game_ids[1]
    ko_both = played_2025.filter(pl.col("game_id") == gid_both)["kickoff_utc"][0]
    ko_at = played_2025.filter(pl.col("game_id") == gid_at_only)["kickoff_utc"][0]

    lake.silver_dfs_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {
            "game_id": [gid_both, gid_both, gid_at_only],
            "minutes_from_start": [-30, 0, 0],
            "reading_kind": ["pre_kickoff", "at_kickoff", "at_kickoff"],
            "recorded_at_utc": [ko_both - timedelta(minutes=30), ko_both, ko_at],
            "temperature": [41.0, 77.0, 82.0],
            "wind_speed": [12.0, 2.0, 9.0],
            "wind_gust": [18.0, 3.0, 14.0],
            "precipitation_probability": [0.2, 0.0, 0.4],
            "is_dome": [False, False, False],
        }
    ).write_parquet(lake.silver_dfs_dir / "dfs_weather.parquet")

    assert build_feature_tables(lake).published
    tf_out = pl.read_parquet(lake.features_dir / "team_game_features.parquet")
    assert tf_out.filter(pl.col("game_id") == gid_both)["temperature_fahrenheit"].unique().to_list() == [
        pytest.approx(41.0)
    ]
    assert tf_out.filter(pl.col("game_id") == gid_at_only)["temperature_fahrenheit"].unique().to_list() == [
        pytest.approx(82.0)
    ]


@pytest.mark.slow
def test_m1b_unplayed_intake_captured_after_90m_lock_publishes_cleanly(
    league_build: LeagueBuild, tmp_path: Path
) -> None:
    lake = league_build.copy_to(tmp_path).lake
    pf = pl.read_parquet(lake.features_dir / "player_game_features.parquet")
    unplayed = (
        pf.filter(
            ~pl.col("is_played")
            & pl.col("on_active_roster")
            & (pl.col("report_status").fill_null("") != "Out")
            & pl.col("is_listed_starter")
        )
        .sort(["game_id", "gsis_id"])
        .row(0, named=True)
    )
    future_ko = datetime.now(UTC) + timedelta(minutes=60)
    for name in ("team_game_features", "player_game_features"):
        path = lake.features_dir / f"{name}.parquet"
        pl.read_parquet(path).with_columns(
            pl.when(~pl.col("is_played")).then(pl.lit(future_ko)).otherwise(pl.col("kickoff_utc")).alias("kickoff_utc")
        ).write_parquet(path)
    _resave_features_state(lake)

    intake_dir = lake.bronze_dir / "intake" / "gameday_inactives"
    intake_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {
            "season": [unplayed["season"]],
            "week": [unplayed["week"]],
            "game_id": [unplayed["game_id"]],
            "team": [unplayed["team"]],
            "gsis_id": [unplayed["gsis_id"]],
            "game_status": ["INACTIVE"],
            "captured_at_utc": [future_ko - timedelta(minutes=85)],
        }
    ).write_parquet(intake_dir / "week_inactives.parquet")

    summary = build_projection_tables(lake)
    assert summary.published and summary.check_report.passed
    pp = pl.read_parquet(lake.projections_dir / "player_game_projections.parquet")
    row = pp.filter((pl.col("game_id") == unplayed["game_id"]) & (pl.col("gsis_id") == unplayed["gsis_id"])).row(
        0, named=True
    )
    assert row["projection_as_of_utc"] == future_ko - timedelta(minutes=90)
    assert row["projected_draftkings_offense_points"] == 0.0
    assert row["projected_before_inactives_draftkings_offense_points"] > 0.0


@pytest.mark.slow
def test_m1b_dual_timestamp_early_late_main_slate_and_trade_isolation(
    league_build: LeagueBuild, tmp_path: Path
) -> None:
    lake = league_build.copy_to(tmp_path).lake
    pf = pl.read_parquet(lake.features_dir / "player_game_features.parquet")
    tf = pl.read_parquet(lake.features_dir / "team_game_features.parquet")
    played_games = (
        tf.filter(pl.col("is_played") & (pl.col("season") == pf["season"].max()))
        .select(["game_id", "kickoff_utc"])
        .unique(subset=["game_id"])
        .sort(["kickoff_utc", "game_id"])
    )
    assert played_games.height >= 2
    early_gid = played_games.row(0, named=True)["game_id"]
    early_lock = played_games.row(0, named=True)["kickoff_utc"]
    late_gid = played_games.row(played_games.height - 1, named=True)["game_id"]
    late_ko = played_games["kickoff_utc"].max() + timedelta(hours=3, minutes=25)

    late_starter = (
        pf.filter(
            (pl.col("game_id") == late_gid)
            & pl.col("on_active_roster")
            & (pl.col("report_status").fill_null("") != "Out")
            & pl.col("is_listed_starter")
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
    unplayed_starter = (
        pf.filter(
            (pl.col("game_id") == unplayed_game["game_id"])
            & pl.col("on_active_roster")
            & (pl.col("report_status").fill_null("") != "Out")
            & pl.col("is_listed_starter")
        )
        .sort("gsis_id")
        .row(0, named=True)
    )

    for name in ("team_game_features", "player_game_features"):
        path = lake.features_dir / f"{name}.parquet"
        pl.read_parquet(path).with_columns(
            pl.when(pl.col("game_id") == late_gid)
            .then(pl.lit(late_ko))
            .otherwise(pl.col("kickoff_utc"))
            .alias("kickoff_utc")
        ).write_parquet(path)
    _resave_features_state(lake)

    lake.silver_dfs_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {
            "slate_id": ["main"],
            "format": ["classic"],
            "is_main": [True],
            "is_in_game": [False],
            "start_time_utc": [early_lock],
            "game_ids": [[early_gid, late_gid]],
        }
    ).write_parquet(lake.silver_dfs_dir / "dfs_slate.parquet")

    base_out = tmp_path / "base_out"
    live_as_of = unplayed_game["kickoff_utc"] - timedelta(hours=3)
    run_walk_forward_projection_model(lake.features_dir, base_out, "base_run", live_as_of_utc=live_as_of)
    base_late = pl.read_parquet(base_out / "player_game_projections.parquet").filter(pl.col("game_id") == late_gid)

    other_team = "BUF" if early_gid != late_gid and late_starter["team"] != "BUF" else "MIA"
    early_active = (
        pf.filter(
            (pl.col("game_id") == early_gid)
            & pl.col("on_active_roster")
            & (pl.col("report_status").fill_null("") != "Out")
            & pl.col("is_listed_starter")
        )
        .sort("gsis_id")
        .row(0, named=True)
    )
    pl.DataFrame(
        {
            "game_id": [late_gid, late_gid, unplayed_starter["game_id"]],
            "gsis_id": [late_starter["gsis_id"], early_active["gsis_id"], unplayed_starter["gsis_id"]],
            "team": [late_starter["team"], other_team, unplayed_starter["team"]],
            "active_status": ["Inactive", "Inactive", "Inactive"],
            "kickoff_utc": [late_ko, late_ko, unplayed_game["kickoff_utc"]],
        }
    ).write_parquet(lake.silver_dfs_dir / "dfs_pregame_roster.parquet")

    ina_out = tmp_path / "ina_out"
    run_walk_forward_projection_model(lake.features_dir, ina_out, "ina_run", live_as_of_utc=live_as_of)
    ina_pp = pl.read_parquet(ina_out / "player_game_projections.parquet")

    ina_late = ina_pp.filter(pl.col("game_id") == late_gid)
    assert (ina_late["before_inactives_as_of_utc"] <= early_lock).all()
    late_team = ina_late.filter(pl.col("team") == late_starter["team"])
    assert late_team["projection_as_of_utc"].unique().to_list() == [late_ko - timedelta(minutes=90)]
    assert (late_team["before_inactives_as_of_utc"] < late_team["projection_as_of_utc"]).all()
    assert (
        late_team.filter(pl.col("gsis_id") == late_starter["gsis_id"])["projected_draftkings_offense_points"].item()
        == 0.0
    )
    assert late_team["projected_before_inactives_draftkings_offense_points"].to_list() == pytest.approx(
        base_late.filter(pl.col("team") == late_starter["team"])[
            "projected_before_inactives_draftkings_offense_points"
        ].to_list()
    )

    unplayed_row = ina_pp.filter(
        (pl.col("game_id") == unplayed_starter["game_id"]) & (pl.col("gsis_id") == unplayed_starter["gsis_id"])
    ).row(0, named=True)
    assert unplayed_row["projection_as_of_utc"] == live_as_of
    assert unplayed_row["projected_draftkings_offense_points"] > 0.0


def test_m1c_collector_dead_pid_corrupt_lock_and_live_pid(tmp_path: Path) -> None:
    lake = LakeStore(tmp_path / "lake")
    lake.locks_dir.mkdir(parents=True, exist_ok=True)
    dead_proc = subprocess.Popen([sys.executable, "-c", "pass"])
    dead_pid = dead_proc.pid
    dead_proc.wait()

    lake.lock_path("collector").write_text(
        json.dumps({"pid": dead_pid, "started": "2026-12-16T00:00:00Z"}),
        encoding="utf-8",
    )

    async def _run_stopped_with_dead_lock() -> object:
        stop_event = asyncio.Event()
        stop_event.set()
        return await StreamCollectorDaemon(lake, once=False, dry_run=False, exit_zero_if_locked=True).run(
            stop_event=stop_event
        )

    summary_dead = asyncio.run(_run_stopped_with_dead_lock())
    assert summary_dead.state == "stopped"

    lake.lock_path("collector").write_text("{corrupt", encoding="utf-8")
    with pytest.raises(LakeLocked):
        asyncio.run(StreamCollectorDaemon(lake, once=True, dry_run=False, exit_zero_if_locked=True).run())
    lake.lock_path("collector").unlink()

    with lake.acquire_lock("collector"):
        summary_live = asyncio.run(
            StreamCollectorDaemon(lake, once=True, dry_run=False, exit_zero_if_locked=True).run()
        )
        assert summary_live.state == "already_running"
        with pytest.raises(LakeLocked):
            asyncio.run(StreamCollectorDaemon(lake, once=True, dry_run=False, exit_zero_if_locked=False).run())
