"""Regression tests for `store.publish_layer` rollback/recovery and `silver_nfl.*` view-based checks."""

from __future__ import annotations

import json
import shutil
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import polars as pl
import pytest
from conftest import GAME_1, populate_valid_clean_lake, relative_checksums_under, spool_observation

from nfl_lake.bronze.streams.compact import compact_market_spool
from nfl_lake.bronze.streams.spool import StreamSpool
from nfl_lake.gold.market_signals.builder import MarketSignalsBuildFailed, build_market_signals_tables
from nfl_lake.platform.changes import compare_table
from nfl_lake.platform.sql import open_utc_duckdb
from nfl_lake.platform.store import (
    CoreState,
    DfsSilverState,
    LakeLocked,
    LakeStore,
    MarketSignalsState,
    MarketsSilverState,
    ProjectionsState,
    compute_file_sha256,
    create_snapshot,
    publish_layer,
    recover_interrupted_layer_publish,
    replace_with_retry,
    snapshot_store,
    verify_snapshot,
)
from nfl_lake.silver.dfs.builder import build_silver_dfs_tables, verify_silver_dfs_tables
from nfl_lake.silver.dfs.state import (
    DfsSilverBuildFailed,
    collect_silver_nfl_inputs,
    find_silver_dfs_damage,
    silver_dfs_backup_dir,
    silver_dfs_dir,
)
from nfl_lake.silver.markets.builder import SilverMarketsBuildFailed, build_silver_markets_tables
from nfl_lake.silver.nfl.checks import build_silver_nfl_view_checks, register_silver_nfl_views, run_checks
from nfl_lake.silver.nfl.core import CoreBuildFailed, build_silver_nfl_tables
from tests.test_silver_markets import (
    BUF_NE_KICKOFF,
    bovada_event,
    bovada_market,
    bovada_ou,
    kalshi_market,
)
from tests.test_silver_markets import (
    seed_silver_nfl as seed_markets_silver_nfl,
)


class _DummyBuildError(RuntimeError):
    pass


class _FailingCoreStateStore(LakeStore):
    def save_core_state(self, core_state: CoreState) -> None:
        raise OSError("injected core_state write failure")


class _FailingMarketsStateStore(LakeStore):
    def save_markets_silver_state(self, state: MarketsSilverState) -> None:
        raise OSError("injected markets_silver_state write failure")


class _FailingSignalsStateStore(LakeStore):
    def save_market_signals_state(self, state: MarketSignalsState) -> None:
        raise OSError("injected market_signals_state write failure")


class _FailingDfsStateStore(LakeStore):
    def save_dfs_silver_state(self, state: DfsSilverState) -> None:
        raise OSError("injected dfs_silver_state write failure")


def _seed_market_stream(lake: LakeStore, *, extra_ts: datetime | None = None) -> None:
    seed_markets_silver_nfl(lake, include_kc_la=False)
    spool = StreamSpool(lake)
    t1 = datetime(2026, 12, 5, 14, 0, tzinfo=UTC)
    t2 = datetime(2026, 12, 6, 17, 0, tzinfo=UTC)
    for idx, (ts, line) in enumerate([(t1, "245.5"), *([(extra_ts, "252.5")] if extra_ts else [])]):
        payload = [
            {
                "events": [
                    bovada_event(
                        "bov_buf_ne",
                        "Buffalo Bills @ New England Patriots",
                        BUF_NE_KICKOFF,
                        "Buffalo Bills",
                        "New England Patriots",
                        [
                            (
                                "Game Lines",
                                bovada_market(
                                    "m_ml",
                                    "Moneyline",
                                    [
                                        ("o_a", "Buffalo Bills", "-350", "A"),
                                        ("o_h", "New England Patriots", "+280", "H"),
                                    ],
                                ),
                            ),
                            (
                                "Passing Yards",
                                bovada_ou("m_py", "Total Passing Yards - Josh Allen (BUF)", line, "-110", "-110"),
                            ),
                        ],
                    )
                ]
            }
        ]
        spool_observation(spool, f"c_bov_{idx}_{line}", "bovada", "coupon", payload, ts)
    kal_payload = {
        "markets": [
            kalshi_market(
                "KXNFLGAME-26DEC06BUFNE-BUF", "Buffalo at New England Winner", "0.79", "0.81", volume_fp="10000.0"
            )
        ]
    }
    spool_observation(spool, "c_kal", "kalshi", "markets", kal_payload, t2)
    compact_market_spool(lake, include_open_hour=True, now_utc=datetime(2026, 12, 6, 17, 30, tzinfo=UTC))


def _seed_minimal_dfs_lake(lake: LakeStore) -> None:
    pl.DataFrame(
        [("2026_01_BUF_NE", 2026, 1, "BUF", "NE", 24, 17, datetime(2026, 9, 13, 17, 0, tzinfo=UTC))],
        schema=["game_id", "season", "week", "away_team", "home_team", "away_score", "home_score", "kickoff_utc"],
        schema_overrides={"season": pl.Int32, "week": pl.Int32, "away_score": pl.Int32, "home_score": pl.Int32},
        orient="row",
    ).write_parquet(lake.silver_nfl_dir / "game.parquet")
    (lake.silver_nfl_dir / "player.parquet").parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        [("00-0030001", "Player 1", "Player 1", "Player 1", "BUF")],
        schema=["gsis_id", "full_name", "display_name", "football_name", "latest_team"],
        orient="row",
    ).write_parquet(lake.silver_nfl_dir / "player.parquet")

    stat = lake.bronze_dir / "stat_api"
    for rel in (
        "dfs/slate_games_dk",
        "dfs/slate_players_dk",
        "dfs/player_stats_dk",
        "dfs/contests_dk",
        "dfs/contest_payouts_dk",
        "dfs/contest_ownership_dk",
        "dfs/contest_lineups_dk/season=2026",
        "dfs/projections_dk_2026",
        "dfs/projected_ownership_dk_2026",
        "nfl/games",
        "nfl/game_lines",
        "nfl/game_weathers",
        "nfl/game_player_props",
        "nfl/game_team_rosters_pre",
    ):
        (stat / rel).mkdir(parents=True, exist_ok=True)

    pl.DataFrame(
        [(4, "BUF", "Buffalo Bills"), (22, "NE", "New England Patriots")],
        schema=["id", "abbreviation", "full_name"],
        orient="row",
    ).write_parquet(stat / "nfl/teams.parquet")
    pl.DataFrame(
        [(101, "00-0030001", "Player 1", 4)], schema=["id", "gsis_id", "full_name", "team_id"], orient="row"
    ).write_parquet(stat / "nfl/players.parquet")
    pl.DataFrame(
        [(1, "1101", 101, "Player 1", "QB")],
        schema=["operator_id", "operator_player_id", "player_id", "player_name", "position"],
        orient="row",
    ).write_parquet(stat / "nfl/operator_player_lookups_dk.parquet")
    pl.DataFrame(
        [(5001, 2026, 1, "BUF", "NE", "2026-09-13T17:00:00+00:00", "regular_season")],
        schema=["id", "season_id", "week", "away_team", "home_team", "game_time", "season_type"],
        orient="row",
    ).write_parquet(stat / "nfl/games/season=2026.parquet")
    pl.DataFrame(
        [(9001, 151307, "classic", "Sun Main", "2026-09-13", "2026-09-13T17:00:00+00:00", 1, True)],
        schema=["id", "external_id", "game_type", "name", "date", "start_time", "game_count", "main"],
        orient="row",
    ).write_parquet(stat / "dfs/slates_dk.parquet")
    pl.DataFrame([(1, 9001, 5001)], schema=["id", "slate_id", "game_id"], orient="row").write_parquet(
        stat / "dfs/slate_games_dk/season=2026.parquet"
    )
    pl.DataFrame(
        [(7001, 9001, 1, 101, 4, "exp1", "1101", "Player 1", "QB", "QB", 8000, 20.0, None, None)],
        schema=[
            "id",
            "slate_id",
            "slate_game_id",
            "player_id",
            "team_id",
            "export_id",
            "external_id",
            "display_name",
            "position",
            "eligible_positions",
            "salary",
            "avg_points",
            "injury_status",
            "injury_details",
        ],
        orient="row",
    ).write_parquet(stat / "dfs/slate_players_dk/season=2026.parquet")
    pl.DataFrame(
        [
            (
                1001,
                "ext1",
                9001,
                "NFL $5 Double Up",
                500,
                100000,
                200,
                200,
                1,
                100,
                1000,
                True,
                False,
                "2026-09-13T17:00:00+00:00",
                "settled",
                "completed",
                True,
                False,
            )
        ],
        schema=[
            "id",
            "external_id",
            "slate_id",
            "name",
            "entry_fee",
            "prize_pool",
            "entry_count",
            "max_entries",
            "max_entries_per_user",
            "paid_places",
            "first_prize",
            "guaranteed",
            "qualifier",
            "start_time",
            "contest_state",
            "status",
            "complete_file",
            "file_sampled",
        ],
        orient="row",
    ).write_parquet(stat / "dfs/contests_dk/season=2026.parquet")
    pl.DataFrame(
        [
            (9101, 5001, -30, 72, 6.0, 10.0, 0.0, 0.25, False, "outdoors", "Clear", "2026-09-13T16:30:00+00:00"),
            (9102, 5001, 0, 73, 5.0, 8.0, 0.0, 0.20, False, "outdoors", "Clear", "2026-09-13T17:00:00+00:00"),
        ],
        schema=[
            "id",
            "game_id",
            "minutes_from_start",
            "temperature",
            "wind_speed",
            "wind_gust",
            "precipitation",
            "precipitation_probability",
            "is_dome",
            "roof_status",
            "weather_condition",
            "recorded_at",
        ],
        orient="row",
    ).write_parquet(stat / "nfl/game_weathers/season=2026.parquet")


def test_publish_layer_two_step_rollback_and_warnings(tmp_path: Path) -> None:
    published_dir = tmp_path / "published"
    staged_dir = tmp_path / "staged"
    backup_dir = tmp_path / "_backup"
    published_dir.mkdir()
    (published_dir / "data.txt").write_text("old", encoding="utf-8")
    staged_dir.mkdir()
    (staged_dir / "data.txt").write_text("new", encoding="utf-8")
    backup_dir.mkdir()
    (backup_dir / "stale.txt").write_text("stale", encoding="utf-8")

    calls: list[tuple[Path, Path]] = []

    def fail_second_swap(src: Path, dst: Path) -> None:
        calls.append((src, dst))
        if len(calls) == 2:
            raise OSError(13, "locked")
        replace_with_retry(src, dst)

    state_called = False

    def mark_state() -> None:
        nonlocal state_called
        state_called = True

    with pytest.raises(_DummyBuildError):
        publish_layer(
            staged_dir=staged_dir,
            published_dir=published_dir,
            backup_dir=backup_dir,
            save_state=mark_state,
            save_quality_report=lambda: None,
            build_error_type=_DummyBuildError,
            layer_name="test/layer",
            state_filename="test_state.json",
            replace_fn=fail_second_swap,
        )
    assert not state_called
    assert (published_dir / "data.txt").read_text(encoding="utf-8") == "old"
    assert (staged_dir / "data.txt").read_text(encoding="utf-8") == "new"
    assert not backup_dir.exists()

    post_called = False

    def mark_post() -> None:
        nonlocal post_called
        post_called = True

    def fail_save_state() -> None:
        raise OSError(28, "no space")

    with pytest.raises(CoreBuildFailed):
        publish_layer(
            staged_dir=staged_dir,
            published_dir=published_dir,
            backup_dir=backup_dir,
            save_state=fail_save_state,
            save_quality_report=lambda: None,
            build_error_type=CoreBuildFailed,
            layer_name="silver/nfl",
            state_filename="core_state.json",
            make_error=lambda msg: CoreBuildFailed([msg]),
            post_publish=mark_post,
        )
    assert not post_called
    assert (published_dir / "data.txt").read_text(encoding="utf-8") == "old"
    assert (staged_dir / "data.txt").read_text(encoding="utf-8") == "new"
    assert not backup_dir.exists()

    def interrupt_save_state() -> None:
        raise KeyboardInterrupt()

    with pytest.raises(KeyboardInterrupt):
        publish_layer(
            staged_dir=staged_dir,
            published_dir=published_dir,
            backup_dir=backup_dir,
            save_state=interrupt_save_state,
            save_quality_report=lambda: None,
            build_error_type=_DummyBuildError,
            layer_name="test/layer",
            state_filename="test_state.json",
        )
    assert (published_dir / "data.txt").read_text(encoding="utf-8") == "old"
    assert (staged_dir / "data.txt").read_text(encoding="utf-8") == "new"
    assert not backup_dir.exists()

    replace_calls: list[tuple[Path, Path]] = []

    def fail_rollback_swap(src: Path, dst: Path) -> None:
        replace_calls.append((src, dst))
        if len(replace_calls) == 3:
            raise OSError(13, "rollback blocked")
        replace_with_retry(src, dst)

    with pytest.raises(_DummyBuildError):
        publish_layer(
            staged_dir=staged_dir,
            published_dir=published_dir,
            backup_dir=backup_dir,
            save_state=fail_save_state,
            save_quality_report=lambda: None,
            build_error_type=_DummyBuildError,
            layer_name="test/layer",
            state_filename="test_state.json",
            replace_fn=fail_rollback_swap,
        )
    assert backup_dir.exists()
    assert (backup_dir / "data.txt").read_text(encoding="utf-8") == "old"
    shutil.rmtree(backup_dir)

    pub_swap = tmp_path / "pub_swap"
    stg_swap = tmp_path / "stg_swap"
    bak_swap = tmp_path / "_bak_swap"
    pub_swap.mkdir()
    (pub_swap / "data.txt").write_text("old", encoding="utf-8")
    stg_swap.mkdir()
    (stg_swap / "data.txt").write_text("new", encoding="utf-8")
    swap_rollback_calls: list[tuple[Path, Path]] = []

    def fail_swap_and_rollback(src: Path, dst: Path) -> None:
        swap_rollback_calls.append((src, dst))
        if len(swap_rollback_calls) in (2, 3):
            raise OSError(13, "locked")
        replace_with_retry(src, dst)

    with pytest.raises(_DummyBuildError):
        publish_layer(
            staged_dir=stg_swap,
            published_dir=pub_swap,
            backup_dir=bak_swap,
            save_state=mark_state,
            save_quality_report=lambda: None,
            build_error_type=_DummyBuildError,
            layer_name="test/layer",
            state_filename="test_state.json",
            replace_fn=fail_swap_and_rollback,
        )
    assert not state_called
    assert bak_swap.exists()
    assert (bak_swap / "data.txt").read_text(encoding="utf-8") == "old"
    shutil.rmtree(bak_swap)

    staged_ok = tmp_path / "staged_ok"
    staged_ok.mkdir()
    (staged_ok / "data.txt").write_text("committed", encoding="utf-8")
    post_runs = 0

    def run_post() -> None:
        nonlocal post_runs
        post_runs += 1

    def fail_quality() -> None:
        raise OSError(13, "report locked")

    publish_layer(
        staged_dir=staged_ok,
        published_dir=published_dir,
        backup_dir=backup_dir,
        save_state=lambda: None,
        save_quality_report=fail_quality,
        build_error_type=_DummyBuildError,
        layer_name="test/layer",
        state_filename="test_state.json",
        post_publish=run_post,
    )
    assert post_runs == 1
    assert (published_dir / "data.txt").read_text(encoding="utf-8") == "committed"
    assert not backup_dir.exists()

    staged_post_fail = tmp_path / "staged_post_fail"
    staged_post_fail.mkdir()
    (staged_post_fail / "data.txt").write_text("committed-despite-post-error", encoding="utf-8")
    state_committed = False

    def commit_state() -> None:
        nonlocal state_committed
        state_committed = True

    def fail_post() -> None:
        raise OSError(13, "sidecar write failed")

    publish_layer(
        staged_dir=staged_post_fail,
        published_dir=published_dir,
        backup_dir=backup_dir,
        save_state=commit_state,
        save_quality_report=lambda: None,
        build_error_type=_DummyBuildError,
        layer_name="test/layer",
        state_filename="test_state.json",
        post_publish=fail_post,
    )
    assert state_committed
    assert (published_dir / "data.txt").read_text(encoding="utf-8") == "committed-despite-post-error"
    assert not backup_dir.exists()


def test_publish_layer_post_publish_oserror_allows_snapshot(tmp_path: Path) -> None:
    lake = LakeStore(tmp_path / "snap_post_fail")
    populate_valid_clean_lake(lake)
    assert build_silver_nfl_tables(lake).published
    core_state = lake.load_core_state()
    assert core_state is not None
    ingest_manifest = {}
    for rel_path, sha in core_state.clean_inputs.items():
        parts = Path(rel_path).parts
        dataset, filename = parts[-2], parts[-1]
        ingest_manifest[f"{dataset}/{filename}"] = {
            "dataset": dataset,
            "filename": filename,
            "season": None,
            "clean_rows": 1,
            "raw_rows": 1,
            "set_aside_rows": 0,
            "deduped_rows": 0,
            "columns": [],
            "contract": {},
            "clean_sha256": sha,
            "set_aside_sha256": None,
            "raw_sha256": sha,
            "raw_size": 1,
            "raw_path": None,
            "upstream_updated_at": "2026-01-01T00:00:00Z",
            "upstream_built_at": "2026-01-01T00:00:00Z",
            "published_at": "2026-01-01T00:00:00Z",
            "run_id": "test_run",
        }
    lake.save_ingest_manifest(ingest_manifest)

    lake.silver_markets_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({"id": [1]}).write_parquet(lake.silver_markets_dir / "market_event.parquet")

    staged = tmp_path / "staged_markets"
    staged.mkdir()
    new_pq = staged / "market_event.parquet"
    pl.DataFrame({"id": [2]}).write_parquet(new_pq)
    state = MarketsSilverState(
        run_id="mkt_post_err",
        built_at="2026-12-08T00:00:00Z",
        bronze_market_inputs={},
        silver_nfl_inputs={},
        tables={
            "market_event": {
                "rows": 1,
                "files": {"silver/markets/market_event.parquet": compute_file_sha256(new_pq)},
            }
        },
        code_sha256="0" * 64,
    )

    def fail_post() -> None:
        raise OSError(13, "sidecar write failed")

    publish_layer(
        staged_dir=staged,
        published_dir=lake.silver_markets_dir,
        backup_dir=lake.silver_markets_backup_dir,
        save_state=lambda: lake.save_markets_silver_state(state),
        save_quality_report=lambda: None,
        build_error_type=SilverMarketsBuildFailed,
        layer_name="silver/markets",
        state_filename="markets_silver_state.json",
        post_publish=fail_post,
    )
    assert not lake.silver_markets_backup_dir.exists()
    loaded = lake.load_markets_silver_state()
    assert loaded is not None and loaded.run_id == "mkt_post_err"
    snap = create_snapshot(lake, name="snap_after_post_err")
    assert snap.snapshot_id == "snap_after_post_err"


def test_silver_nfl_rollback_and_dry_run_preserves_backup(tmp_path: Path) -> None:
    lake = LakeStore(tmp_path / "lake")
    populate_valid_clean_lake(lake)
    assert build_silver_nfl_tables(lake).published

    before_core = relative_checksums_under(lake.silver_nfl_dir)
    before_state = (lake.manifest_dir / "core_state.json").read_bytes()

    lake.silver_nfl_backup_dir.mkdir()
    (lake.silver_nfl_backup_dir / "sentinel.txt").write_text("keep", encoding="utf-8")
    assert not build_silver_nfl_tables(lake, dry_run=True).published
    assert (lake.silver_nfl_backup_dir / "sentinel.txt").is_file()
    shutil.rmtree(lake.silver_nfl_backup_dir)

    sched_path = lake.clean_dir / "schedules" / "games.parquet"
    pl.read_parquet(sched_path).with_columns(pl.lit("Updated Stadium").alias("stadium")).write_parquet(sched_path)

    failing_lake = _FailingCoreStateStore(lake.root_dir)
    with pytest.raises(CoreBuildFailed):
        build_silver_nfl_tables(failing_lake)

    assert relative_checksums_under(lake.silver_nfl_dir) == before_core
    assert (lake.manifest_dir / "core_state.json").read_bytes() == before_state
    assert not lake.silver_nfl_backup_dir.exists()


def test_markets_and_signals_rollback_sidecar_and_dry_run(tmp_path: Path) -> None:
    lake = LakeStore(tmp_path / "lake")
    _seed_market_stream(lake)
    assert build_silver_markets_tables(lake).published
    assert build_market_signals_tables(lake).published

    before_markets = relative_checksums_under(lake.silver_markets_dir)
    before_markets_state = (lake.manifest_dir / "markets_silver_state.json").read_bytes()
    sidecar_path = lake.root_dir / "_cache" / "silver_markets" / "poly_token_index.parquet"
    assert sidecar_path.is_file()
    before_sidecar = sidecar_path.read_bytes()

    before_signals = relative_checksums_under(lake.gold_market_signals_dir)
    before_signals_state = (lake.manifest_dir / "market_signals_state.json").read_bytes()

    lake.silver_markets_backup_dir.mkdir()
    (lake.silver_markets_backup_dir / "sentinel.txt").write_text("keep", encoding="utf-8")
    assert not build_silver_markets_tables(lake, dry_run=True).published
    assert (lake.silver_markets_backup_dir / "sentinel.txt").is_file()
    assert sidecar_path.read_bytes() == before_sidecar
    shutil.rmtree(lake.silver_markets_backup_dir)

    lake.gold_market_signals_backup_dir.mkdir()
    (lake.gold_market_signals_backup_dir / "sentinel.txt").write_text("keep", encoding="utf-8")
    assert not build_market_signals_tables(lake, dry_run=True).published
    assert (lake.gold_market_signals_backup_dir / "sentinel.txt").is_file()
    shutil.rmtree(lake.gold_market_signals_backup_dir)

    _seed_market_stream(lake, extra_ts=datetime(2026, 12, 6, 17, 15, tzinfo=UTC))
    with pytest.raises(SilverMarketsBuildFailed):
        build_silver_markets_tables(_FailingMarketsStateStore(lake.root_dir))
    assert relative_checksums_under(lake.silver_markets_dir) == before_markets
    assert (lake.manifest_dir / "markets_silver_state.json").read_bytes() == before_markets_state
    assert sidecar_path.read_bytes() == before_sidecar
    assert not lake.silver_markets_backup_dir.exists()

    with pytest.raises(MarketSignalsBuildFailed):
        build_market_signals_tables(_FailingSignalsStateStore(lake.root_dir))
    assert relative_checksums_under(lake.gold_market_signals_dir) == before_signals
    assert (lake.manifest_dir / "market_signals_state.json").read_bytes() == before_signals_state
    assert not lake.gold_market_signals_backup_dir.exists()


def test_silver_dfs_rollback_sha256_recovery_damage_and_snapshot_guard(tmp_path: Path) -> None:
    lake = LakeStore(tmp_path / "lake")
    populate_valid_clean_lake(lake)
    assert build_silver_nfl_tables(lake).published
    _seed_minimal_dfs_lake(lake)
    assert build_silver_dfs_tables(lake).published

    dfs_state_path = lake.manifest_dir / "dfs_silver_state.json"
    before_dfs = relative_checksums_under(lake.silver_dfs_dir)
    before_state = dfs_state_path.read_bytes()

    lake.silver_dfs_backup_dir.mkdir()
    (lake.silver_dfs_backup_dir / "sentinel.txt").write_text("keep", encoding="utf-8")
    assert not build_silver_dfs_tables(lake, dry_run=True).published
    assert (lake.silver_dfs_backup_dir / "sentinel.txt").is_file()
    shutil.rmtree(lake.silver_dfs_backup_dir)

    with pytest.raises(DfsSilverBuildFailed):
        build_silver_dfs_tables(_FailingDfsStateStore(lake.root_dir))
    assert relative_checksums_under(lake.silver_dfs_dir) == before_dfs
    assert dfs_state_path.read_bytes() == before_state
    assert not silver_dfs_backup_dir(lake).exists()

    shutil.copytree(silver_dfs_dir(lake), silver_dfs_backup_dir(lake))
    weather_path = silver_dfs_dir(lake) / "dfs_weather.parquet"
    weather_orig = weather_path.read_bytes()
    weather_path.write_bytes(b"corrupted-bytes-same-filename")
    assert find_silver_dfs_damage(lake) is not None
    assert find_silver_dfs_damage(lake, after_recovery=True) is None
    note = recover_interrupted_layer_publish(lake, "dfs_silver")
    assert note is not None and not silver_dfs_backup_dir(lake).exists()
    assert compute_file_sha256(weather_path) == compute_file_sha256(silver_dfs_dir(lake) / "dfs_weather.parquet")
    assert weather_path.read_bytes() == weather_orig
    assert find_silver_dfs_damage(lake) is None
    assert verify_silver_dfs_tables(lake, deep=True)[1] == []

    weather_path.write_bytes(b"corrupted-no-backup")
    assert find_silver_dfs_damage(lake) is not None
    assert find_silver_dfs_damage(lake, after_recovery=True) is not None
    weather_path.write_bytes(weather_orig)

    for rel_extra in (Path("extra.parquet"), Path("nested") / "extra.parquet"):
        extra = silver_dfs_dir(lake) / rel_extra
        extra.parent.mkdir(parents=True, exist_ok=True)
        pl.DataFrame({"probe": [1]}).write_parquet(extra)
        assert find_silver_dfs_damage(lake) is not None
        assert verify_silver_dfs_tables(lake, deep=False)[1]
        extra.unlink()
        if extra.parent != silver_dfs_dir(lake):
            extra.parent.rmdir()

    weather_df = pl.read_parquet(weather_path)
    assert weather_df.height >= 2
    weather_df.head(weather_df.height - 1).write_parquet(weather_path)
    assert find_silver_dfs_damage(lake) is not None
    assert verify_silver_dfs_tables(lake, deep=False)[1]
    weather_path.write_bytes(weather_orig)
    assert verify_silver_dfs_tables(lake, deep=True)[1] == []

    snap_lake = LakeStore(tmp_path / "snap_lake")
    populate_valid_clean_lake(snap_lake)
    assert build_silver_nfl_tables(snap_lake).published
    shutil.copytree(lake.silver_dfs_dir, snap_lake.silver_dfs_dir)
    copied_dfs_state = DfsSilverState.model_validate_json(dfs_state_path.read_text(encoding="utf-8")).model_copy(
        update={"silver_nfl_inputs": collect_silver_nfl_inputs(snap_lake)}
    )
    snap_lake.save_dfs_silver_state(copied_dfs_state)
    core_state = snap_lake.load_core_state()
    assert core_state is not None
    ingest_manifest = {}
    for rel_path, sha in core_state.clean_inputs.items():
        parts = Path(rel_path).parts
        dataset, filename = parts[-2], parts[-1]
        ingest_manifest[f"{dataset}/{filename}"] = {
            "dataset": dataset,
            "filename": filename,
            "season": None,
            "clean_rows": 1,
            "raw_rows": 1,
            "set_aside_rows": 0,
            "deduped_rows": 0,
            "columns": [],
            "contract": {},
            "clean_sha256": sha,
            "set_aside_sha256": None,
            "raw_sha256": sha,
            "raw_size": 1,
            "raw_path": None,
            "upstream_updated_at": "2026-01-01T00:00:00Z",
            "upstream_built_at": "2026-01-01T00:00:00Z",
            "published_at": "2026-01-01T00:00:00Z",
            "run_id": "test_run",
        }
    snap_lake.save_ingest_manifest(ingest_manifest)
    with snap_lake.acquire_lock("silver_dfs"), pytest.raises(LakeLocked):
        create_snapshot(snap_lake, name="snap_blocked_lock")
    snap_lake.silver_dfs_backup_dir.mkdir()
    with pytest.raises(ValueError):
        create_snapshot(snap_lake, name="snap_blocked_backup")
    shutil.rmtree(snap_lake.silver_dfs_backup_dir)

    snap = create_snapshot(snap_lake, name="snap_with_dfs_present")
    snap_paths = {entry.relative_path for entry in snap.files}
    assert any(path.startswith("silver/dfs/") for path in snap_paths)
    assert (snap_lake.snapshot_dir("snap_with_dfs_present") / "silver" / "dfs").is_dir()
    assert verify_snapshot(snap_lake, "snap_with_dfs_present").valid
    snap_store_ro = snapshot_store(snap_lake, "snap_with_dfs_present")
    assert verify_silver_dfs_tables(snap_store_ro, snapshot=True)[1] == []

    contest_pq = snap_store_ro.silver_dfs_dir / "dfs_contest.parquet"
    pl.read_parquet(contest_pq).with_columns(
        pl.lit(True).alias("has_lineups"),
        pl.lit("bronze/stat_api/dfs/contest_lineups_dk/missing.csv.zst").alias("lineup_file_relative_path"),
        pl.col("entry_count").alias("lineup_entry_count"),
    ).write_parquet(contest_pq)
    assert verify_silver_dfs_tables(snap_store_ro, snapshot=True)[1] == []
    assert verify_silver_dfs_tables(snap_store_ro, snapshot=False)[1]


def test_compare_table_ignore_columns_and_projections_extra_inputs_snapshot(tmp_path: Path) -> None:
    old_dir = tmp_path / "old"
    new_dir = tmp_path / "new"
    old_dir.mkdir()
    new_dir.mkdir()
    old_pq = old_dir / "tbl.parquet"
    new_pq = new_dir / "tbl.parquet"
    pl.DataFrame(
        {
            "game_id": ["g1", "g2"],
            "projection_run_id": ["run_a", "run_a"],
            "value": [10.0, 20.0],
        }
    ).write_parquet(old_pq)
    pl.DataFrame(
        {
            "game_id": ["g1", "g2"],
            "projection_run_id": ["run_b", "run_b"],
            "value": [10.0, 20.0],
        }
    ).write_parquet(new_pq)

    conn = open_utc_duckdb()
    try:
        with_run_id = compare_table(conn, "tbl", ("game_id",), [old_pq], [new_pq])
        assert not with_run_id.unchanged
        assert with_run_id.changed_rows == 2
        assert with_run_id.changed_columns == {"projection_run_id": 2}

        ignored_only = compare_table(
            conn, "tbl", ("game_id",), [old_pq], [new_pq], ignore_columns=("projection_run_id",)
        )
        assert ignored_only.unchanged
        assert ignored_only.changed_rows == 0
        assert ignored_only.changed_columns == {}

        pl.DataFrame(
            {
                "game_id": ["g1", "g2"],
                "projection_run_id": ["run_b", "run_b"],
                "value": [10.0, 25.0],
                "ignored_float": [1.0, 2.0],
            }
        ).write_parquet(new_pq)
        partial_diff = compare_table(
            conn, "tbl", ("game_id",), [old_pq], [new_pq], ignore_columns=("projection_run_id", "ignored_float")
        )
        assert not partial_diff.unchanged
        assert partial_diff.changed_rows == 1
        assert partial_diff.changed_columns == {"value": 1}
        assert partial_diff.added_columns == []
    finally:
        conn.close()

    legacy_proj = ProjectionsState.model_validate_json(
        json.dumps(
            {
                "run_id": "proj_legacy",
                "built_at": "2026-01-01T00:00:00Z",
                "features_run_id": "feat_1",
                "features_inputs": {},
                "draftkings_sha256": "0" * 64,
                "model_id": "m",
                "projection_run_id": "p",
                "tables": {},
            }
        )
    )
    assert legacy_proj.extra_inputs == {}


class _RecordingDuckDBConnection:
    def __init__(self, conn: duckdb.DuckDBPyConnection) -> None:
        self.conn = conn
        self.queries: list[str] = []

    def sql(self, query: str):
        self.queries.append(query)
        return self.conn.sql(query)

    def execute(self, query: str):
        self.queries.append(query)
        return self.conn.execute(query)


def _has_sql_keywords(query: str, *keywords: str) -> bool:
    tokens = query.upper().split()
    return all(keyword in tokens for keyword in keywords)


def test_compare_table_single_pass_temp_table_and_cleanup(tmp_path: Path) -> None:
    old_dir = tmp_path / "old"
    new_dir = tmp_path / "new"
    old_dir.mkdir()
    new_dir.mkdir()
    old_pq = old_dir / "tbl.parquet"
    new_pq = new_dir / "tbl.parquet"

    pl.DataFrame(
        {
            "game_id": ["g1", "g1", "g2", "g3"],
            "player_id": ["p1", "p2", "p3", "p4"],
            "projection_run_id": ["r1", "r1", "r1", "r1"],
            "row_hash": [1.0, 2.0, 3.0, 4.0],
            "present": [10, 20, 30, 40],
        }
    ).write_parquet(old_pq)
    pl.DataFrame(
        {
            "game_id": ["g1", "g1", "g2", "g4"],
            "player_id": ["p1", "p2", "p3", "p5"],
            "projection_run_id": ["r2", "r2", "r2", "r2"],
            "row_hash": [1.0, 2.5, 3.0, 5.0],
            "present": [10, 20, 35, 50],
        }
    ).write_parquet(new_pq)

    conn = open_utc_duckdb()
    try:
        recorder = _RecordingDuckDBConnection(conn)
        result = compare_table(
            recorder,
            "tbl",
            ("game_id", "player_id"),
            [old_pq],
            [new_pq],
            ignore_columns=("projection_run_id",),
        )
        assert result.rows_before == 4
        assert result.rows_after == 4
        assert result.added_rows == 1
        assert result.removed_rows == 1
        assert result.changed_rows == 2
        assert result.changed_columns == {"present": 1, "row_hash": 1}
        assert result.added_columns == []
        assert result.removed_columns == []

        create_temp_queries = [q for q in recorder.queries if _has_sql_keywords(q, "CREATE", "TEMP", "TABLE")]
        drop_temp_queries = [q for q in recorder.queries if _has_sql_keywords(q, "DROP", "TABLE", "EXISTS")]
        full_join_queries = [q for q in recorder.queries if _has_sql_keywords(q, "FULL", "OUTER", "JOIN")]
        col_diff_queries = [
            q for q in recorder.queries if _has_sql_keywords(q, "CHANGED", "OLD") and "FULL" not in q.upper().split()
        ]
        assert len(create_temp_queries) == 1
        assert len(drop_temp_queries) == 1
        assert len(full_join_queries) == 1
        assert len(col_diff_queries) == 1
        assert conn.execute("SELECT table_name FROM duckdb_tables() WHERE temporary = true").fetchall() == []

        repeated = compare_table(
            conn,
            "tbl",
            ("game_id", "player_id"),
            [old_pq],
            [new_pq],
            ignore_columns=("projection_run_id",),
        )
        assert repeated == result
        assert conn.execute("SELECT table_name FROM duckdb_tables() WHERE temporary = true").fetchall() == []

        fresh_conn = open_utc_duckdb()
        try:
            fresh_result = compare_table(
                fresh_conn,
                "tbl",
                ("game_id", "player_id"),
                [old_pq],
                [new_pq],
                ignore_columns=("projection_run_id",),
            )
            assert fresh_result == result
            assert fresh_conn.execute("SELECT table_name FROM duckdb_tables() WHERE temporary = true").fetchall() == []
        finally:
            fresh_conn.close()

        with pytest.raises(duckdb.Error):
            compare_table(conn, "tbl", ("missing_key",), [old_pq], [new_pq])
        assert conn.execute("SELECT table_name FROM duckdb_tables() WHERE temporary = true").fetchall() == []
        after_err = compare_table(
            conn,
            "tbl",
            ("game_id", "player_id"),
            [old_pq],
            [new_pq],
            ignore_columns=("projection_run_id",),
        )
        assert after_err == result
    finally:
        conn.close()


def test_compare_table_float_edge_cases_retyped_keys_and_multi_file_parity(tmp_path: Path) -> None:
    old_dir = tmp_path / "old"
    new_dir = tmp_path / "new"
    old_dir.mkdir()
    new_dir.mkdir()

    same_old = old_dir / "part_same.parquet"
    same_new = new_dir / "part_same.parquet"
    same_df = pl.DataFrame({"k": [1, 2], "v": [1.0, 2.0]}).with_columns(pl.col("k").cast(pl.Int32))
    same_df.write_parquet(same_old)
    same_df.write_parquet(same_new)

    diff_old = old_dir / "part_diff.parquet"
    diff_new = new_dir / "part_diff.parquet"
    pl.DataFrame(
        {
            "k": pl.Series([1, 2, 3, 4, 5, 6, 7, 8], dtype=pl.Int32),
            "ignored_meta": ["a"] * 8,
            "score": [
                float("nan"),
                float("nan"),
                float("inf"),
                float("inf"),
                -0.0,
                1.0,
                None,
                None,
            ],
            "tag": ["x", "y", "z", "w", "m", "n", "p", "q"],
            "legacy_only": [1] * 8,
        }
    ).write_parquet(diff_old)
    pl.DataFrame(
        {
            "k": pl.Series([1, 2, 3, 4, 5, 6, 7, 9], dtype=pl.Int64),
            "ignored_meta": ["b"] * 8,
            "score": [
                float("nan"),
                1.0,
                float("inf"),
                float("-inf"),
                0.0,
                1.0 + 1e-12,
                None,
                0.0,
            ],
            "tag": ["x", "y", "z", "w", "m", "n", "changed_tag", "added_tag"],
            "staged_only": [2] * 8,
        }
    ).write_parquet(diff_new)

    removed_old = old_dir / "part_removed.parquet"
    pl.DataFrame({"k": [100, 101], "score": [1.0, 2.0]}).write_parquet(removed_old)

    added_new = new_dir / "part_added.parquet"
    pl.DataFrame({"k": [200], "score": [3.0]}).write_parquet(added_new)

    conn = open_utc_duckdb()
    try:
        tol_change = compare_table(
            conn,
            "multi",
            ("k",),
            [same_old, diff_old, removed_old],
            [same_new, diff_new, added_new],
            ignore_columns=("ignored_meta",),
        )
        assert tol_change.rows_before == 12
        assert tol_change.rows_after == 11
        assert tol_change.added_rows == 2
        assert tol_change.removed_rows == 3
        assert tol_change.changed_rows == 3
        assert tol_change.changed_columns == {"score": 2, "tag": 1}
        assert tol_change.added_columns == ["staged_only"]
        assert tol_change.removed_columns == ["legacy_only"]
        assert tol_change.retyped_columns == ["k INTEGER -> BIGINT"]

        exact_change = compare_table(
            conn,
            "multi",
            ("k",),
            [same_old, diff_old, removed_old],
            [same_new, diff_new, added_new],
            float_tolerance=0.0,
            ignore_columns=("ignored_meta",),
        )
        assert exact_change.rows_before == 12
        assert exact_change.rows_after == 11
        assert exact_change.added_rows == 2
        assert exact_change.removed_rows == 3
        assert exact_change.changed_rows == 5
        assert exact_change.changed_columns == {"score": 4, "tag": 1}
        assert conn.execute("SELECT table_name FROM duckdb_tables() WHERE temporary = true").fetchall() == []
    finally:
        conn.close()


def _create_synthetic_silver_nfl_views(conn) -> None:
    conn.execute("CREATE SCHEMA IF NOT EXISTS silver_nfl")
    conn.execute(
        """
        CREATE OR REPLACE VIEW silver_nfl.game AS
        SELECT * FROM (VALUES
            ('2025_01_BUF_NE', 2025, 'REG', 1, DATE '2025-09-07', 'Sunday', '13:00',
             TIMESTAMPTZ '2025-09-07 17:00:00+00', 'NE', 'BUF', 17, 24, -7, 41, 0, true,
             'Home', 1, -3.5, 44.5, 20.5, 24.0, -150, 130, 0.58, 0.42, -110, -110, -110, -110,
             7, 7, 'outdoors', 'grass', 72, 8, '00-QBNE', '00-QBBUF', 'NE QB', 'BUF QB',
             'Coach A', 'Coach B', 'Ref A', 'STAD1', 'Gillette Stadium', '1', 'pfr1', 'espn1')
        ) AS t(game_id, season, game_type, week, gameday, weekday, gametime, kickoff_utc,
               home_team, away_team, home_score, away_score, result, total, overtime, box_scores_add_up,
               location, div_game, spread_line, total_line, home_implied_total, away_implied_total,
               home_moneyline, away_moneyline, home_vig_free_win_probability, away_vig_free_win_probability,
               home_spread_odds, away_spread_odds, over_odds, under_odds, home_rest, away_rest,
               roof, surface, temp, wind, home_qb_id, away_qb_id, home_qb_name, away_qb_name,
               home_coach, away_coach, referee, stadium_id, stadium, old_game_id, pfr, espn)
        """
    )
    conn.execute(
        """
        CREATE OR REPLACE VIEW silver_nfl.team_game AS
        SELECT * FROM (VALUES
            ('2025_01_BUF_NE', 'NE', 'BUF', 2025, 1, 'REG', 'REG', TIMESTAMPTZ '2025-09-07 17:00:00+00',
             true, 'Home', 17, 24, 3.5, 44.5, 20.5, 24.0, -150, 0.58, 7, 7, 1, 'outdoors', 'grass', 72, 8,
             0, 0, 0, 0, 24, 2,
             18, 28, 200, 1, 1, 20, 100, 1, 18, 24, 200, 1, 1, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0),
            ('2025_01_BUF_NE', 'BUF', 'NE', 2025, 1, 'REG', 'REG', TIMESTAMPTZ '2025-09-07 17:00:00+00',
             false, 'Home', 24, 17, -3.5, 44.5, 24.0, 20.5, 130, 0.42, 7, 7, 1, 'outdoors', 'grass', 72, 8,
             0, 0, 0, 0, 17, 1,
             20, 25, 220, 2, 0, 25, 110, 1, 20, 22, 220, 2, 1, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0)
        ) AS t(game_id, team, opponent, season, week, game_type, season_type, kickoff_utc,
               is_designated_home, location, points_scored, points_allowed, favored_by, total_line,
               team_implied_total, opponent_implied_total, team_moneyline, team_vig_free_win_probability,
               team_rest, opponent_rest, div_game, roof, surface, temp, wind,
               offensive_fumble_recovery_tds, defensive_fumble_recovery_tds, opponent_defensive_td_points,
               opponent_safety_points, points_allowed_excluding_offense, team_def_sacks,
               completions, attempts, passing_yards, passing_tds, passing_interceptions,
               carries, rushing_yards, rushing_tds, receptions, targets, receiving_yards, receiving_tds,
               fg_made, pat_made, def_tds, special_teams_tds, fumble_recovery_tds,
               rushing_2pt_conversions, receiving_2pt_conversions, def_2pt_made, def_safeties,
               passing_2pt_conversions, def_sacks, def_interceptions,
               fumble_recovery_opp, def_punt_blocks, def_pat_blocks, def_fg_blocks)
        """
    )
    conn.execute(
        """
        CREATE OR REPLACE VIEW silver_nfl.player AS
        SELECT * FROM (VALUES
            ('00-QBNE', 'NE QB', 'QB', 'NE', 'NE', 'pfr_qbne', 'espn_qbne'),
            ('00-WRNE', 'NE WR', 'WR', 'NE', 'NE', 'pfr_wrne', 'espn_wrne'),
            ('00-QBBUF', 'BUF QB', 'QB', 'BUF', 'BUF', 'pfr_qbbuf', 'espn_qbbuf'),
            ('00-WRBUF', 'BUF WR', 'WR', 'BUF', 'BUF', 'pfr_wrbuf', 'espn_wrbuf')
        ) AS t(gsis_id, full_name, career_position, latest_team, draft_team, pfr_id, espn_id)
        """
    )
    conn.execute(
        """
        CREATE OR REPLACE VIEW silver_nfl.player_game AS
        SELECT '2025_01_BUF_NE' AS game_id, '00-QBNE' AS gsis_id, 2025 AS season, 1 AS week, 'REG' AS game_type,
               'NE' AS team, 'BUF' AS opponent, 'NE QB' AS full_name, 'QB' AS career_position, 'QB' AS roster_position,
               'QB' AS snap_count_position, true AS has_stat_line,
               18 AS completions, 28 AS attempts, 200 AS passing_yards, 1 AS passing_tds, 1 AS passing_interceptions,
               20 AS carries, 100 AS rushing_yards, 1 AS rushing_tds, 0 AS receptions, 0 AS targets,
               0 AS receiving_yards, 0 AS receiving_tds, 1 AS fg_made, 2 AS pat_made, 1 AS fg_att, 2 AS pat_att,
               1 AS fg_made_0_19, 0 AS fg_made_20_29, 0 AS fg_made_30_39, 0 AS fg_made_40_49, 0 AS fg_made_50_59,
               0 AS fg_made_60_, 0 AS sack_yards_lost, 0 AS def_sack_yards, 0 AS sack_fumbles_lost,
               0 AS rushing_fumbles_lost, 0 AS receiving_fumbles_lost, 0 AS fumbles_lost_total,
               0 AS passing_2pt_conversions, 0 AS rushing_2pt_conversions, 0 AS receiving_2pt_conversions,
               0 AS special_teams_tds, 0 AS fumble_recovery_tds, 0 AS offensive_fumble_recovery_tds,
               0 AS defensive_fumble_recovery_tds, 50 AS offense_snaps, 0 AS defense_snaps, 0 AS st_snaps,
               1.0::DOUBLE AS offense_pct, 0.0::DOUBLE AS defense_pct, 0.0::DOUBLE AS st_pct,
               0.0::DOUBLE AS target_share, 0.0::DOUBLE AS air_yards_share, 0.0::DOUBLE AS wopr,
               26.0::DOUBLE AS fantasy_points_ppr, 0.2::DOUBLE AS ngs_pass_aggressiveness,
               0.65::DOUBLE AS ngs_pass_expected_completion_pct, 0.25::DOUBLE AS ngs_rush_pct_8_box,
               0.30::DOUBLE AS ngs_rec_intended_air_yards_share, 28::INTEGER AS ngs_pass_attempts,
               NULL::DOUBLE AS ngs_pass_cpoe, NULL::DOUBLE AS ngs_rush_efficiency,
               NULL::DOUBLE AS ngs_rec_avg_separation, NULL::DOUBLE AS expected_total_fantasy_points,
               NULL::DOUBLE AS ngs_rush_ryoe, NULL::INTEGER AS pfr_pass_times_pressured,
               NULL::INTEGER AS pfr_rush_yards_before_contact, NULL::INTEGER AS pfr_rec_drops,
               NULL::INTEGER AS pfr_def_pressures
        UNION ALL
        SELECT '2025_01_BUF_NE', '00-WRNE', 2025, 1, 'REG', 'NE', 'BUF', 'NE WR', 'WR', 'WR', 'WR', true,
               0, 0, 0, 0, 0, 0, 0, 0, 18, 24, 200, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
               0, 0, 0, 0, 0, 0, 0, 50, 0, 0,
               1.0::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE, 0.4::DOUBLE, 0.5::DOUBLE, 1.35::DOUBLE,
               44.0::DOUBLE, 0.2::DOUBLE, 0.65::DOUBLE, 0.25::DOUBLE, 0.30::DOUBLE, NULL::INTEGER,
               NULL::DOUBLE, NULL::DOUBLE, NULL::DOUBLE, NULL::DOUBLE, NULL::DOUBLE,
               NULL::INTEGER, NULL::INTEGER, NULL::INTEGER, NULL::INTEGER
        UNION ALL
        SELECT '2025_01_BUF_NE', '00-QBBUF', 2025, 1, 'REG', 'BUF', 'NE', 'BUF QB', 'QB', 'QB', 'QB', true,
               20, 25, 220, 2, 0, 25, 110, 1, 0, 0, 0, 0, 1, 3, 1, 3, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
               0, 0, 0, 0, 0, 0, 0, 50, 0, 0,
               1.0::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE,
               33.8::DOUBLE, 0.2::DOUBLE, 0.65::DOUBLE, 0.25::DOUBLE, 0.30::DOUBLE, 25::INTEGER,
               NULL::DOUBLE, NULL::DOUBLE, NULL::DOUBLE, NULL::DOUBLE, NULL::DOUBLE,
               NULL::INTEGER, NULL::INTEGER, NULL::INTEGER, NULL::INTEGER
        UNION ALL
        SELECT '2025_01_BUF_NE', '00-WRBUF', 2025, 1, 'REG', 'BUF', 'NE', 'BUF WR', 'WR', 'WR', 'WR', true,
               0, 0, 0, 0, 0, 0, 0, 0, 20, 22, 220, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
               0, 0, 0, 0, 0, 0, 0, 50, 0, 0,
               1.0::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE, 0.4::DOUBLE, 0.5::DOUBLE, 1.35::DOUBLE,
               54.0::DOUBLE, 0.2::DOUBLE, 0.65::DOUBLE, 0.25::DOUBLE, 0.30::DOUBLE, NULL::INTEGER,
               NULL::DOUBLE, NULL::DOUBLE, NULL::DOUBLE, NULL::DOUBLE, NULL::DOUBLE,
               NULL::INTEGER, NULL::INTEGER, NULL::INTEGER, NULL::INTEGER
        """
    )
    conn.execute(
        """
        CREATE OR REPLACE VIEW silver_nfl.depth_chart_snapshot AS
        SELECT * FROM (VALUES
            (TIMESTAMPTZ '2025-09-06 16:00:00+00', 'NE', 'QB', 1, 'QB', '00-QBNE'),
            (TIMESTAMPTZ '2025-09-06 16:00:00+00', 'BUF', 'QB', 1, 'QB', '00-QBBUF')
        ) AS t(snapshot_utc, team, pos_id, pos_rank, depth_position, gsis_id)
        """
    )
    conn.execute(
        """
        CREATE OR REPLACE VIEW silver_nfl.depth_chart_week AS
        SELECT * FROM (VALUES
            (2025, 1, 'REG', 'NE', '00-QBNE', 'Offense', 'QB', 1, '2025_01_BUF_NE'),
            (2025, 1, 'REG', 'BUF', '00-QBBUF', 'Offense', 'QB', 1, '2025_01_BUF_NE')
        ) AS t(season, week, game_type, team, gsis_id, formation, depth_position, depth_rank, game_id)
        """
    )
    conn.execute(
        """
        CREATE OR REPLACE VIEW silver_nfl.game_depth_chart AS
        SELECT * FROM (VALUES
            ('2025_01_BUF_NE', 'NE', 'Offense', 'QB', 1, 1, '00-QBNE', '00-QBNE', 'snapshot'),
            ('2025_01_BUF_NE', 'BUF', 'Offense', 'QB', 1, 1, '00-QBBUF', '00-QBBUF', 'snapshot')
        ) AS t(game_id, team, formation, depth_position, pos_slot, depth_rank, player_key, gsis_id, source_kind)
        """
    )
    conn.execute(
        """
        CREATE OR REPLACE VIEW silver_nfl.player_week_availability AS
        SELECT * FROM (VALUES
            (2025, 1, 'NE', '00-QBNE', 'QB', 'ACT', NULL, NULL, TIMESTAMPTZ '2025-09-05 19:00:00+00'),
            (2025, 1, 'NE', '00-WRNE', 'WR', 'ACT', NULL, NULL, TIMESTAMPTZ '2025-09-05 19:00:00+00'),
            (2025, 1, 'BUF', '00-QBBUF', 'QB', 'ACT', NULL, NULL, TIMESTAMPTZ '2025-09-05 19:00:00+00'),
            (2025, 1, 'BUF', '00-WRBUF', 'WR', 'ACT', NULL, NULL, TIMESTAMPTZ '2025-09-05 19:00:00+00')
        ) AS t(season, week, team, gsis_id, roster_position, roster_status, report_status, practice_status, injury_report_modified_utc)
        """
    )
    conn.execute(
        """
        CREATE OR REPLACE VIEW silver_nfl.play AS
        SELECT * FROM (VALUES
            ('2025_01_BUF_NE', 1, 2025, 1, 'NE', 'BUF', 'NE', 'BUF', 'pass', 1, 1,
             200, 0, 0, 1, 0, 0, 0, 0, 11, 11, 7, 7,
             true, 'MAN', 'COVER_1', '1', 4, 2.5, 'GO', 15.0,
             1, 1, 1, 3, 2, 4, 0, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR),
            ('2025_01_BUF_NE', 2, 2025, 1, 'NE', 'BUF', 'NE', 'BUF', 'run', 2, 0,
             0, 100, 0, 0, 1, 1, 0, 0, 11, 11, 14, 7,
             NULL::BOOLEAN, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::INTEGER, NULL::DOUBLE, NULL::VARCHAR, NULL::DOUBLE,
             1, 1, 1, 3, 2, 4, 0, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR),
            ('2025_01_BUF_NE', 3, 2025, 1, 'NE', 'BUF', 'BUF', 'NE', 'pass', 3, 1,
             220, 0, 0, 2, 0, 2, 0, 0, 11, 11, 14, 14,
             false, 'ZONE', 'COVER_2', '2', 4, 2.2, 'SLANT', 10.0,
             1, 1, 1, 3, 2, 4, 0, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR),
            ('2025_01_BUF_NE', 4, 2025, 1, 'NE', 'BUF', 'BUF', 'NE', 'run', 4, 0,
             0, 110, 0, 0, 1, 0, 0, 0, 11, 11, 14, 24,
             NULL::BOOLEAN, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::INTEGER, NULL::DOUBLE, NULL::VARCHAR, NULL::DOUBLE,
             1, 1, 1, 3, 2, 4, 0, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR)
        ) AS t(game_id, play_id, season, week, home_team, away_team, posteam, defteam, play_type, order_sequence,
               qb_dropback, passing_yards, rushing_yards, lateral_rushing_yards, pass_touchdown, rush_touchdown,
               sack, touchdown, fumble, n_offense, n_defense, total_home_score, total_away_score,
               was_pressure, defense_man_zone_type, defense_coverage_type, ftn_read_thrown,
               number_of_pass_rushers, time_to_throw, route, ngs_air_yards,
               offense_rb_count, offense_te_count, offense_wr_count, defense_dl_count, defense_lb_count,
               defense_db_count, tackle_with_assist, tackle_with_assist_1_player_id,
               td_team, td_player_id, fumble_recovery_1_player_id, fumbled_1_team)
        """
    )


def test_view_checks_run_against_in_memory_values_views_and_catch_injected_faults() -> None:
    conn = open_utc_duckdb()
    try:
        _create_synthetic_silver_nfl_views(conn)
        checks = build_silver_nfl_view_checks(conn, include_clean_cross_checks=False)
        assert checks
        assert all("read_parquet" not in check.query for check in checks)

        baseline = run_checks(conn, checks)
        assert all(outcome.query_error is None for outcome in baseline.outcomes), [
            (o.name, o.query_error) for o in baseline.outcomes if o.query_error
        ]
        assert baseline.errors == [], [(o.name, o.failure_count, o.sample_rows) for o in baseline.errors]

        def run_one(name: str) -> int:
            selected = [
                c for c in build_silver_nfl_view_checks(conn, include_clean_cross_checks=False) if c.name == name
            ]
            assert len(selected) == 1
            (outcome,) = run_checks(conn, selected).outcomes
            assert outcome.query_error is None, outcome.query_error
            return outcome.failure_count

        conn.execute(
            """
            CREATE OR REPLACE VIEW silver_nfl.depth_chart_snapshot AS
            SELECT TIMESTAMPTZ '2025-09-06 16:00:00+00' AS snapshot_utc, 'OAK' AS team,
                   'QB' AS pos_id, 1 AS pos_rank, 'QB' AS depth_position, '00-QBNE' AS gsis_id
            """
        )
        assert run_one("core_only_32_current_teams") == 1

        conn.execute(
            """
            CREATE OR REPLACE VIEW silver_nfl.game AS
            SELECT '2025_01_BUF_NE' AS game_id, 2025 AS season, 'REG' AS game_type, 1 AS week,
                   DATE '2025-09-07' AS gameday, 'Sunday' AS weekday, '13:00' AS gametime,
                   TIMESTAMPTZ '2025-09-07 17:00:00+00' AS kickoff_utc, 'NE' AS home_team, 'BUF' AS away_team,
                   17 AS home_score, 24 AS away_score, -7 AS result, 41 AS total, 0 AS overtime,
                   true AS box_scores_add_up, 'Home' AS location, 1 AS div_game, -3.5 AS spread_line,
                   44.5 AS total_line, 20.5 AS home_implied_total, 24.0 AS away_implied_total,
                   -150 AS home_moneyline, 130 AS away_moneyline, 0.58 AS home_vig_free_win_probability,
                   0.42 AS away_vig_free_win_probability, -110 AS home_spread_odds, -110 AS away_spread_odds,
                   -110 AS over_odds, -110 AS under_odds, 7 AS home_rest, 7 AS away_rest,
                   'outdoors' AS roof, 'grass' AS surface, 200 AS temp, 8 AS wind,
                   '00-QBNE' AS home_qb_id, '00-QBBUF' AS away_qb_id, 'NE QB' AS home_qb_name,
                   'BUF QB' AS away_qb_name, 'Coach A' AS home_coach, 'Coach B' AS away_coach,
                   'Ref A' AS referee, 'STAD1' AS stadium_id, 'Gillette Stadium' AS stadium,
                   '1' AS old_game_id, 'pfr1' AS pfr, 'espn1' AS espn
            """
        )
        assert run_one("core_weather_bounds_valid") == 1

        conn.execute(
            """
            CREATE OR REPLACE VIEW silver_nfl.player_game AS
            SELECT '2025_01_BUF_NE' AS game_id, '00-QBNE' AS gsis_id, 2025 AS season, 1 AS week, 'REG' AS game_type,
                   'NE' AS team, 'BUF' AS opponent, 'NE QB' AS full_name, 'QB' AS career_position, 'QB' AS roster_position,
                   'QB' AS snap_count_position, true AS has_stat_line,
                   18 AS completions, 28 AS attempts, 200 AS passing_yards, 2 AS passing_tds, 1 AS passing_interceptions,
                   20 AS carries, 100 AS rushing_yards, 1 AS rushing_tds, 0 AS receptions, 0 AS targets,
                   0 AS receiving_yards, 0 AS receiving_tds, 1 AS fg_made, 2 AS pat_made, 1 AS fg_att, 2 AS pat_att,
                   1 AS fg_made_0_19, 0 AS fg_made_20_29, 0 AS fg_made_30_39, 0 AS fg_made_40_49, 0 AS fg_made_50_59,
                   0 AS fg_made_60_, 0 AS sack_yards_lost, 0 AS def_sack_yards, 0 AS sack_fumbles_lost,
                   0 AS rushing_fumbles_lost, 0 AS receiving_fumbles_lost, 0 AS fumbles_lost_total,
                   0 AS passing_2pt_conversions, 0 AS rushing_2pt_conversions, 0 AS receiving_2pt_conversions,
                   0 AS special_teams_tds, 0 AS fumble_recovery_tds, 0 AS offensive_fumble_recovery_tds,
                   0 AS defensive_fumble_recovery_tds, 50 AS offense_snaps, 0 AS defense_snaps, 0 AS st_snaps,
                   'NaN'::DOUBLE AS offense_pct, 0.0::DOUBLE AS defense_pct, 0.0::DOUBLE AS st_pct,
                   0.0::DOUBLE AS target_share, 0.0::DOUBLE AS air_yards_share, 0.0::DOUBLE AS wopr,
                   28.0::DOUBLE AS fantasy_points_ppr, 0.2::DOUBLE AS ngs_pass_aggressiveness,
                   0.65::DOUBLE AS ngs_pass_expected_completion_pct, 0.25::DOUBLE AS ngs_rush_pct_8_box,
                   0.30::DOUBLE AS ngs_rec_intended_air_yards_share
            """
        )
        assert run_one("core_no_nonfinite_floats_in_player_game") == 1

        conn.execute(
            """
            CREATE OR REPLACE VIEW silver_nfl.play AS
            SELECT '2025_01_BUF_NE' AS game_id, 2 AS play_id, 2025 AS season, 1 AS week,
                   'NE' AS home_team, 'BUF' AS away_team, 'NE' AS posteam, 'BUF' AS defteam,
                   'run' AS play_type, 2 AS order_sequence, 0 AS qb_dropback,
                   true AS was_pressure, NULL::VARCHAR AS defense_man_zone_type, NULL::VARCHAR AS defense_coverage_type,
                   NULL::VARCHAR AS ftn_read_thrown, NULL::INTEGER AS number_of_pass_rushers,
                   NULL::DOUBLE AS time_to_throw, NULL::VARCHAR AS route, NULL::DOUBLE AS ngs_air_yards,
                   1 AS offense_rb_count, 1 AS offense_te_count, 1 AS offense_wr_count,
                   3 AS defense_dl_count, 2 AS defense_lb_count, 4 AS defense_db_count
            """
        )
        assert run_one("core_play_pass_through_gating_valid") == 1
    finally:
        conn.close()


def test_register_silver_nfl_views_registers_all_tables_on_built_lake(tmp_path: Path) -> None:
    lake = LakeStore(tmp_path / "lake")
    populate_valid_clean_lake(lake)
    assert build_silver_nfl_tables(lake).published

    conn = open_utc_duckdb()
    try:
        register_silver_nfl_views(conn, lake.silver_nfl_dir)
        views = {
            row[0]
            for row in conn.execute("SELECT view_name FROM duckdb_views() WHERE schema_name = 'silver_nfl'").fetchall()
        }
        assert views == {
            "game",
            "team_game",
            "player",
            "player_game",
            "play",
            "player_week_availability",
            "depth_chart_snapshot",
            "depth_chart_week",
            "game_depth_chart",
        }
        assert conn.execute("SELECT count(*) FROM silver_nfl.game WHERE game_id = ?", [GAME_1]).fetchall()[0][0] == 1
    finally:
        conn.close()
