"""Shared fixtures, synthetic lake/upstream builders, HTTP/clock test doubles, and CLI runners."""

from __future__ import annotations

import contextlib
import io
import json
import os
import shutil
import sys
import time
import urllib.error
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from email.message import Message
from pathlib import Path
from typing import NamedTuple

os.environ.setdefault("POLARS_MAX_THREADS", "1")
os.environ.setdefault("OPENBLAS_NUM_THREADS", "1")
os.environ.setdefault("OMP_NUM_THREADS", "1")

import fake_league
import polars as pl
import pytest
import yaml
from hypothesis import settings

from nfl_lake.bronze.batch.catalog import Catalog, load_catalog
from nfl_lake.bronze.batch.ingest import run_update
from nfl_lake.bronze.batch.source import LocalFolderSource
from nfl_lake.bronze.streams.spool import StreamSpool
from nfl_lake.cli import main
from nfl_lake.gold.features.builder import build_feature_tables
from nfl_lake.platform.sql import ExecutionBudget, configure_execution_budget, json_scalar
from nfl_lake.platform.store import LakeLocked, LakeStore, compute_file_sha256, replace_with_retry
from nfl_lake.silver.nfl.checks import CheckOutcome, CheckReport
from nfl_lake.silver.nfl.core import BuildSummary, build_silver_nfl_tables

if os.environ.get("PYTEST_XDIST_WORKER"):
    configure_execution_budget(
        ExecutionBudget(max_processes=1, max_threads=1, duckdb_threads=1, duckdb_memory_limit="2GB")
    )

settings.register_profile("nfl_lake", deadline=None)
settings.load_profile("nfl_lake")

for _setting_name in ("NFL_LAKE_ROOT", "NFL_LAKE_SOURCE_DIR", "LOG_LEVEL", "GITHUB_TOKEN"):
    os.environ.pop(_setting_name, None)

LOCAL_HOSTS = {None, "localhost", "127.0.0.1", "::1", b"localhost", b"127.0.0.1"}
network_attempts: list[str] = []


def refuse_network(event: str, args: tuple) -> None:
    """Block all non-local socket connections during tests."""
    if event == "socket.getaddrinfo":
        host = args[0]
    elif event == "socket.connect":
        address = args[1]
        host = address[0] if isinstance(address, tuple) else address
    else:
        return
    if host not in LOCAL_HOSTS:
        network_attempts.append(str(host))
        raise RuntimeError(f"tests do not reach the network ({host})")


sys.addaudithook(refuse_network)


@pytest.fixture(autouse=True)
def no_network_reached():
    network_attempts.clear()
    yield
    assert not network_attempts, f"the test tried to reach {sorted(set(network_attempts))}"


class FakeUpstream:
    """A folder of <release>/<file> that a test writes to, changes and breaks."""

    def __init__(self, root_dir: Path):
        self.root_dir = root_dir

    def put(
        self,
        release_tag: str,
        filename: str,
        frame: pl.DataFrame,
        metadata: dict[str, str] | None = None,
    ) -> Path:
        file_path = self.root_dir / release_tag / filename
        file_path.parent.mkdir(parents=True, exist_ok=True)
        frame.write_parquet(file_path, metadata=metadata)
        return file_path

    def remove(self, release_tag: str, filename: str) -> None:
        (self.root_dir / release_tag / filename).unlink()

    @property
    def source(self) -> LocalFolderSource:
        return LocalFolderSource(self.root_dir)


@pytest.fixture
def upstream(tmp_path: Path) -> FakeUpstream:
    return FakeUpstream(tmp_path / "upstream")


@pytest.fixture
def lake(tmp_path: Path) -> LakeStore:
    return LakeStore(tmp_path / "lake")


REPO_ROOT = Path(__file__).parents[1]
REPO_CATALOG = REPO_ROOT / "catalog" / "datasets.yml"


@dataclass(frozen=True)
class IngestedLake:
    lake: LakeStore
    upstream_dir: Path
    catalog_path: Path

    @property
    def catalog_option(self) -> tuple[str, str]:
        return ("--catalog", str(self.catalog_path))

    def copy_to(self, dest_dir: Path) -> IngestedLake:
        shutil.copytree(self.upstream_dir, dest_dir / "upstream")
        shutil.copytree(self.lake.root_dir, dest_dir / "lake")
        return IngestedLake(LakeStore(dest_dir / "lake"), dest_dir / "upstream", self.catalog_path)


@dataclass(frozen=True)
class LeagueBuild(IngestedLake):
    core: BuildSummary
    features: BuildSummary


def checksums_of_files_under(root_dir: Path) -> dict[Path, str]:
    return {path: compute_file_sha256(path) for path in sorted(root_dir.rglob("*")) if path.is_file()}


def relative_checksums_under(root_dir: Path) -> dict[str, str]:
    return {
        path.relative_to(root_dir).as_posix(): compute_file_sha256(path)
        for path in sorted(root_dir.rglob("*"))
        if path.is_file()
    }


def serialize_build_summary(summary: BuildSummary) -> dict[str, object]:
    return {
        "run_id": summary.run_id,
        "row_counts_by_table": dict(summary.row_counts_by_table),
        "published": summary.published,
        "outcomes": [
            {
                "name": outcome.name,
                "severity": outcome.severity,
                "description": outcome.description,
                "failure_count": outcome.failure_count,
                "columns": list(outcome.columns),
                "sample_rows": [[json_scalar(value) for value in row] for row in outcome.sample_rows],
                "query_error": outcome.query_error,
            }
            for outcome in summary.report.outcomes
        ],
    }


def deserialize_build_summary(payload: dict[str, object]) -> BuildSummary:
    outcomes = [
        CheckOutcome(
            name=str(item["name"]),
            severity=item["severity"],
            description=str(item["description"]),
            failure_count=int(item["failure_count"]),
            columns=list(item["columns"]),
            sample_rows=[tuple(row) for row in item["sample_rows"]],
            query_error=item["query_error"],
        )
        for item in payload["outcomes"]
    ]
    return BuildSummary(
        run_id=str(payload["run_id"]),
        row_counts_by_table={str(key): int(val) for key, val in payload["row_counts_by_table"].items()},
        report=CheckReport(outcomes=outcomes),
        published=bool(payload["published"]),
        changes=None,
    )


def shared_fixture_dir(
    tmp_path_factory: pytest.TempPathFactory,
    name: str,
    builder: Callable[[Path], dict[str, object]],
    *,
    timeout_seconds: float = 300.0,
) -> tuple[Path, dict[str, object]]:
    """Build a read-only fixture directory once across pytest-xdist workers and return `(dir, metadata)`."""
    base = tmp_path_factory.getbasetemp()
    cache_root = (base.parent if os.environ.get("PYTEST_XDIST_WORKER") else base) / "shared_fixtures"
    cache_root.mkdir(parents=True, exist_ok=True)
    fixture_dir = cache_root / name
    ready_path = cache_root / f"{name}.ready.json"
    lock_store = LakeStore(cache_root)

    deadline = time.monotonic() + timeout_seconds
    while True:
        if ready_path.is_file():
            return fixture_dir, json.loads(ready_path.read_text(encoding="utf-8"))
        try:
            if lock_store.is_lock_held(name):
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"timed out waiting for shared fixture {name}") from None
                time.sleep(0.05)
                continue
        except PermissionError:
            if time.monotonic() >= deadline:
                raise TimeoutError(f"timed out waiting for shared fixture {name}") from None
            time.sleep(0.05)
            continue
        with contextlib.ExitStack() as stack:
            try:
                stack.enter_context(lock_store.acquire_lock(name))
            except LakeLocked, PermissionError:
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"timed out waiting for shared fixture {name}") from None
                time.sleep(0.05)
                continue
            if ready_path.is_file():
                return fixture_dir, json.loads(ready_path.read_text(encoding="utf-8"))
            staging_dir = cache_root / f"{name}.staging.{os.getpid()}"
            shutil.rmtree(staging_dir, ignore_errors=True)
            shutil.rmtree(fixture_dir, ignore_errors=True)
            staging_dir.mkdir(parents=True, exist_ok=True)
            metadata = builder(staging_dir)
            replace_with_retry(staging_dir, fixture_dir)
            tmp_ready = cache_root / f"{name}.ready.{os.getpid()}.tmp"
            tmp_ready.write_text(json.dumps(metadata, sort_keys=True), encoding="utf-8")
            replace_with_retry(tmp_ready, ready_path)
            return fixture_dir, metadata


@pytest.fixture(scope="session")
def league_build(tmp_path_factory: pytest.TempPathFactory) -> Iterator[LeagueBuild]:
    def _build(root: Path) -> dict[str, object]:
        upstream_dir, catalog_path = root / "upstream", root / "datasets.yml"
        fake_league.league_files().write_upstream(upstream_dir)
        catalog_spec = yaml.safe_load(REPO_CATALOG.read_text(encoding="utf-8"))
        for dataset_name in fake_league.DATASETS_NOT_GENERATED:
            del catalog_spec["datasets"][dataset_name]
        catalog_path.write_text(yaml.safe_dump(catalog_spec, sort_keys=False), encoding="utf-8")
        lake = LakeStore(root / "lake")
        run_update(load_catalog(catalog_path), LocalFolderSource(upstream_dir), lake)
        core_summary = build_silver_nfl_tables(lake)
        features_summary = build_feature_tables(lake)
        return {
            "core": serialize_build_summary(core_summary),
            "features": serialize_build_summary(features_summary),
            "checksums": relative_checksums_under(root),
        }

    root, metadata = shared_fixture_dir(tmp_path_factory, "league_build", _build)
    build = LeagueBuild(
        LakeStore(root / "lake"),
        root / "upstream",
        root / "datasets.yml",
        deserialize_build_summary(metadata["core"]),
        deserialize_build_summary(metadata["features"]),
    )
    yield build
    assert relative_checksums_under(root) == metadata["checksums"], "a test wrote to the league every test shares"


def make_catalog(**datasets: dict) -> Catalog:
    return Catalog.model_validate({"default_repo": "example/repo", "datasets": datasets})


class CliResult(NamedTuple):
    exit_code: int
    stdout: str
    stderr: str

    @property
    def output(self) -> str:
        return self.stdout + self.stderr


@pytest.fixture
def run_cli(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]):
    """Run one `python -m nfl_lake` command in this process against `lake_root`."""

    def run(lake_root: Path, *args: str, source_dir: Path | None = None) -> CliResult:
        monkeypatch.setenv("NFL_LAKE_ROOT", str(lake_root))
        if source_dir is None:
            monkeypatch.delenv("NFL_LAKE_SOURCE_DIR", raising=False)
        else:
            monkeypatch.setenv("NFL_LAKE_SOURCE_DIR", str(source_dir))
        monkeypatch.delenv("LOG_LEVEL", raising=False)
        capsys.readouterr()
        exit_code = 0
        try:
            main(list(args))
        except SystemExit as exit_signal:
            exit_code = exit_signal.code if isinstance(exit_signal.code, int) else 1
        captured = capsys.readouterr()
        return CliResult(exit_code, captured.out, captured.err)

    return run


def words(text: str) -> list[str]:
    return text.split()


def filler(column_names: str, value: object, row_count: int) -> dict[str, list[object]]:
    return {column_name: [value] * row_count for column_name in words(column_names)}


def write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=1, sort_keys=True), encoding="utf-8")


def write_clean(lake: LakeStore, dataset_name: str, filename: str, frame: pl.DataFrame) -> None:
    dest_path = lake.clean_file_path(dataset_name, filename)
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    frame.write_parquet(dest_path)


def rewrite_clean(lake: LakeStore, dataset_name: str, filename: str, *changes: pl.Expr) -> None:
    clean_path = lake.clean_file_path(dataset_name, filename)
    pl.read_parquet(clean_path).with_columns(*changes).write_parquet(clean_path)


def write_ftn_charting_of_every_play(lake: LakeStore) -> None:
    plays = pl.read_parquet(lake.clean_file_path("pbp", "play_by_play_2025.parquet"))
    write_clean(
        lake,
        "ftn_charting",
        "ftn_charting_2025.parquet",
        pl.DataFrame(
            {
                "nflverse_game_id": plays["game_id"],
                "nflverse_play_id": plays["play_id"].cast(pl.Int64),
                "is_play_action": plays["play_type"] == "pass",
                **filler("starting_hash qb_location read_thrown", "x", plays.height),
                **filler("n_offense_backfield n_defense_box n_blitzers n_pass_rushers", 1, plays.height),
                **filler(
                    "is_no_huddle is_motion is_screen_pass is_rpo is_trick_play is_qb_out_of_pocket "
                    "is_interception_worthy is_throw_away is_catchable_ball is_contested_ball is_created_reception "
                    "is_drop is_qb_sneak is_qb_fault_sack",
                    False,
                    plays.height,
                ),
            }
        ),
    )


STATS_DATASET_SPEC = {
    "release": "stats_player",
    "file_pattern": "stats_player_week_{season}.parquet",
    "min_season": 2020,
    "key": ["player_id", "game_id"],
}
STATS_FILENAME = "stats_player_week_2024.parquet"
STATS_FILE_ID = f"stats/{STATS_FILENAME}"

GAMES_DATASET_SPEC = {"release": "schedules", "file_pattern": "games.parquet", "key": ["game_id"]}
GAMES_FILE_ID = "games/games.parquet"


def make_stats_frame(targets: int = 8) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "player_id": ["00-002", "00-001"],
            "game_id": ["2024_01_BUF_MIA", "2024_01_BUF_MIA"],
            "targets": [3, targets],
            "week": pl.Series([1, 1], dtype=pl.Int32),
            "draft_number": pl.Series([12, None], dtype=pl.Int64),
        }
    )


GAME_1 = "2025_01_KC_OAK"
GAME_2 = "2025_22_LAR_BUF"

_TWO_GAME_RELEASES = {
    "schedules": "schedules",
    "stats_team_week": "stats_team",
    "stats_player_week": "stats_player",
    "players": "players",
    "weekly_rosters": "weekly_rosters",
    "injuries": "injuries",
    "snap_counts": "snap_counts",
    "pbp": "pbp",
    "pbp_participation": "pbp_participation",
    "ftn_charting": "ftn_charting",
    "depth_charts_snapshot": "depth_charts",
    "depth_charts_week": "depth_charts_week",
    "ngs_passing": "nextgen_stats",
    "ngs_rushing": "nextgen_stats",
    "ngs_receiving": "nextgen_stats",
    "pfr_week_pass": "pfr_advstats",
    "pfr_week_rush": "pfr_advstats",
    "pfr_week_rec": "pfr_advstats",
    "pfr_week_def": "pfr_advstats",
    "expected_fantasy_points_week": "latest-data",
}


def build_two_game_frames(
    *,
    include_expected_points: bool = False,
    include_player_status: bool = False,
    include_passing_epa: bool = False,
) -> list[tuple[str, str, pl.DataFrame]]:
    """Canonical two-game (2025 W1 KC@OAK + 2025 SB LAR@BUF) input frames."""
    files: list[tuple[str, str, pl.DataFrame]] = []

    files.append(
        (
            "schedules",
            "games.parquet",
            pl.DataFrame(
                {
                    "game_id": [GAME_1, GAME_2],
                    "season": [2025, 2025],
                    "game_type": ["REG", "SB"],
                    "week": [1, 22],
                    "gameday": ["2025-09-07", "2026-02-08"],
                    "gametime": ["13:00", "18:30"],
                    "home_team": ["OAK", "BUF"],
                    "away_team": ["KC", "LAR"],
                    "home_score": [14, 17],
                    "away_score": [21, 10],
                    "spread_line": [-3.5, 2.5],
                    "location": ["Home", "Neutral"],
                    "home_qb_id": ["00-LVQB", "00-BUFQB"],
                    "away_qb_id": ["00-KCQB", "00-LAQB"],
                    "home_qb_name": ["LV QB", "BUF QB"],
                    "away_qb_name": ["KC QB", "LA QB"],
                    "home_rest": [7, 7],
                    "away_rest": [7, 7],
                    "total_line": [45.5, 41.5],
                    "home_moneyline": [140, -150],
                    "away_moneyline": [-160, 130],
                    "stadium": ["Initial Dome", "Initial Bowl"],
                    **filler(
                        "weekday roof surface home_coach away_coach referee stadium_id old_game_id pfr espn", "x", 2
                    ),
                    **filler(
                        "result total overtime div_game home_spread_odds away_spread_odds over_odds under_odds temp wind",
                        0,
                        2,
                    ),
                }
            ),
        )
    )

    files.append(
        (
            "stats_team_week",
            "stats_team_week_2025.parquet",
            pl.DataFrame(
                {
                    "game_id": [GAME_1, GAME_1, GAME_2, GAME_2],
                    "team": ["OAK", "KC", "BUF", "LAR"],
                    "opponent_team": ["KC", "OAK", "LAR", "BUF"],
                    "season": [2025, 2025, 2025, 2025],
                    "week": [1, 1, 22, 22],
                    "season_type": ["REG", "REG", "POST", "POST"],
                    "completions": [20, 24, 22, 18],
                    "attempts": [30, 32, 30, 28],
                    "passing_yards": [210, 280, 240, 195],
                    "passing_tds": [1, 2, 1, 1],
                    "passing_interceptions": [1, 0, 0, 1],
                    "carries": [22, 25, 26, 20],
                    "rushing_yards": [105, 120, 115, 88],
                    "rushing_tds": [1, 1, 1, 0],
                    "receptions": [20, 24, 22, 18],
                    "targets": [28, 30, 29, 26],
                    "receiving_yards": [210, 280, 240, 195],
                    "receiving_tds": [1, 2, 1, 1],
                    "fg_made": [0, 0, 1, 1],
                    "pat_made": [2, 3, 2, 1],
                    **filler(
                        "fg_att pat_att penalty_yards def_tds special_teams_tds fumble_recovery_tds fumble_recovery_opp "
                        "rushing_2pt_conversions receiving_2pt_conversions def_2pt_made def_safeties def_sacks "
                        "sacks_suffered def_interceptions def_punt_blocks def_pat_blocks def_fg_blocks",
                        0,
                        4,
                    ),
                }
            ),
        )
    )

    player_rows = [
        (GAME_1, "00-LVQB", 2025, 1, "REG", "OAK", "KC", 20, 30, 210, 1, 1, 0, 0, 0, 0, 0, 0, 0),
        (GAME_1, "00-LVRB", 2025, 1, "REG", "OAK", "KC", 0, 0, 0, 0, 0, 22, 105, 1, 0, 0, 0, 0),
        (GAME_1, "00-LVWR", 2025, 1, "REG", "OAK", "KC", 0, 0, 0, 0, 0, 0, 0, 0, 20, 28, 210, 1),
        (GAME_1, "00-KCQB", 2025, 1, "REG", "KC", "OAK", 24, 32, 280, 2, 0, 0, 0, 0, 0, 0, 0, 0),
        (GAME_1, "00-KCRB", 2025, 1, "REG", "KC", "OAK", 0, 0, 0, 0, 0, 25, 120, 1, 0, 0, 0, 0),
        (GAME_1, "00-KCWR", 2025, 1, "REG", "KC", "OAK", 0, 0, 0, 0, 0, 0, 0, 0, 24, 30, 280, 2),
        (GAME_2, "00-BUFQB", 2025, 22, "POST", "BUF", "LAR", 22, 30, 240, 1, 0, 0, 0, 0, 0, 0, 0, 0),
        (GAME_2, "00-BUFRB", 2025, 22, "POST", "BUF", "LAR", 0, 0, 0, 0, 0, 26, 115, 1, 0, 0, 0, 0),
        (GAME_2, "00-BUFWR", 2025, 22, "POST", "BUF", "LAR", 0, 0, 0, 0, 0, 0, 0, 0, 22, 29, 240, 1),
        (GAME_2, "00-LAQB", 2025, 22, "POST", "LAR", "BUF", 18, 28, 195, 1, 1, 0, 0, 0, 0, 0, 0, 0),
        (GAME_2, "00-LARB", 2025, 22, "POST", "LAR", "BUF", 0, 0, 0, 0, 0, 20, 88, 0, 0, 0, 0, 0),
        (GAME_2, "00-LAWR", 2025, 22, "POST", "LAR", "BUF", 0, 0, 0, 0, 0, 0, 0, 0, 18, 26, 195, 1),
    ]
    names_map = {pid: f"{pid[3:-2]} {pid[-2:]}" for pid in {row[1] for row in player_rows}}
    float_zero_cols = words("target_share air_yards_share wopr") + (["passing_epa"] if include_passing_epa else [])
    spw_frame = (
        pl.DataFrame(
            player_rows,
            schema=words(
                "game_id player_id season week season_type team opponent_team completions attempts passing_yards "
                "passing_tds passing_interceptions carries rushing_yards rushing_tds receptions targets "
                "receiving_yards receiving_tds"
            ),
            orient="row",
        )
        .with_columns(
            pl.col("player_id").str.slice(-2).alias("position"),
            pl.col("player_id").replace_strict(names_map).alias("player_display_name"),
            *[pl.lit(0.0).alias(col) for col in float_zero_cols],
            *[
                pl.lit(0).alias(col)
                for col in words(
                    "fg_made fg_att pat_made pat_att passing_2pt_conversions rushing_2pt_conversions "
                    "receiving_2pt_conversions rushing_fumbles_lost sack_fumbles_lost receiving_fumbles_lost "
                    "fumbles_lost_total fumble_recovery_tds special_teams_tds sack_yards_lost def_sack_yards "
                    "fg_made_0_19 fg_made_20_29 fg_made_30_39 fg_made_40_49 fg_made_50_59 fg_made_60_"
                )
            ],
        )
        .with_columns(
            (
                0.04 * pl.col("passing_yards")
                + 4.0 * pl.col("passing_tds")
                - 2.0 * pl.col("passing_interceptions")
                + 0.1 * pl.col("rushing_yards")
                + 6.0 * pl.col("rushing_tds")
                + 0.1 * pl.col("receiving_yards")
                + 6.0 * pl.col("receiving_tds")
                + pl.col("receptions")
            ).alias("fantasy_points_ppr")
        )
    )
    files.append(("stats_player_week", "stats_player_week_2025.parquet", spw_frame))

    player_specs = [
        ("00-LVQB", "LV QB", "QB", "OAK", "OAK", "LvQb00", "1001"),
        ("00-LVRB", "LV RB", "RB", "OAK", "OAK", "LvRb00", "1002"),
        ("00-LVWR", "LV WR", "WR", "OAK", "OAK", "LvWr00", "1003"),
        ("00-KCQB", "KC QB", "QB", "KC", "KC", "KcQb00", "2001"),
        ("00-KCRB", "KC RB", "RB", "KC", "KC", "KcRb00", "2002"),
        ("00-KCWR", "KC WR", "WR", "KC", "KC", "KcWr00", "2003"),
        ("00-BUFQB", "BUF QB", "QB", "BUF", "BUF", "BufQb00", "3001"),
        ("00-BUFRB", "BUF RB", "RB", "BUF", "BUF", "BufRb00", "3002"),
        ("00-BUFWR", "BUF WR", "WR", "BUF", "BUF", "BufWr00", "3003"),
        ("00-LAQB", "LA QB", "QB", "LAR", "STL", "LaQb00", "4001"),
        ("00-LARB", "LA RB", "RB", "LAR", "LAR", "LaRb00", "4002"),
        ("00-LAWR", "LA WR", "WR", "LAR", "LAR", "LaWr00", "4003"),
        ("00-INJONLY", "Injury Only", "TE", "KC", "KC", "InjOn00", "5001"),
        ("00-RESCUE", "Rescued Player", "WR", "OAK", "OAK", "Rescu00", "6001"),
    ] + [
        (f"00-{team}OL{slot}", f"{team} OL {slot}", "OL", team, team, f"{team}Ol0{slot}", f"9{team[:1]}{slot}")
        for team in ("OAK", "KC", "BUF", "LAR")
        for slot in range(1, 9)
    ]
    players_frame = pl.DataFrame(
        player_specs,
        schema=["gsis_id", "display_name", "position", "latest_team", "draft_team", "pfr_id", "espn_id"],
        orient="row",
    ).with_columns(
        pl.lit(2020).alias("rookie_season"), pl.lit(2025).alias("last_season"), pl.lit("1998-05-01").alias("birth_date")
    )
    if include_player_status:
        players_frame = players_frame.with_columns(pl.lit("ACT").alias("status"), pl.lit("12").alias("jersey_number"))
    files.append(("players", "players.parquet", players_frame))

    files.append(
        (
            "weekly_rosters",
            "roster_weekly_2025.parquet",
            pl.DataFrame(
                {
                    "season": [2025, 2025, 2025, 2025, 2025],
                    "week": [1, 2, 1, 22, 22],
                    "game_type": ["REG", "REG", "REG", "SB", "SB"],
                    "team": ["OAK", "OAK", "KC", "BUF", "LAR"],
                    "gsis_id": ["00-LVQB", "00-LVQB", "00-KCQB", "00-BUFQB", "00-LAQB"],
                    "espn_id": ["1001", "1001", "2001", "3001", "4001"],
                    "full_name": ["LV QB", "LV QB", "KC QB", "BUF QB", "LA QB"],
                    "pfr_id": ["LvQb00", "LvQb00", "KcQb00", "BufQb00", "LaQb00"],
                    "position": ["QB", "QB", "QB", "QB", "QB"],
                    "depth_chart_position": ["QB", "QB", "QB", "QB", "QB"],
                    "status": ["ACT", "ACT", "ACT", "ACT", "ACT"],
                    "status_description_abbr": ["A01", "A01", "A01", "A01", "A01"],
                    "jersey_number": [4, 4, 15, 17, 9],
                    "sleeper_id": ["OLD_SLP", "NEW_SLP", "KC_SLP", "BUF_SLP", "LA_SLP"],
                    "yahoo_id": ["OLD_YAH", "NEW_YAH", "KC_YAH", "BUF_YAH", "LA_YAH"],
                }
            ),
        )
    )

    files.append(
        (
            "injuries",
            "injuries_2025.parquet",
            pl.DataFrame(
                {
                    "season": [2025, 2025],
                    "week": [1, 1],
                    "game_type": ["REG", "REG"],
                    "team": ["OAK", "KC"],
                    "gsis_id": ["00-LVQB", "00-INJONLY"],
                    "position": ["QB", "TE"],
                    "report_primary_injury": ["Ankle", "Knee"],
                    "report_secondary_injury": [None, None],
                    "report_status": ["Questionable", "Out"],
                    "practice_primary_injury": ["Ankle", "Knee"],
                    "practice_secondary_injury": [None, None],
                    "practice_status": ["Limited Participation in Practice", "Did Not Participate In Practice"],
                    "date_modified": [
                        datetime(2025, 9, 5, 20, 0, tzinfo=UTC),
                        datetime(2025, 9, 5, 21, 30, tzinfo=UTC),
                    ],
                }
            ),
        )
    )

    snap_rows = []
    for game_id, team_code, opp_code, skill_pfr_ids in (
        (GAME_1, "OAK", "KC", ("LvQb00", "LvRb00", "LvWr00")),
        (GAME_1, "KC", "OAK", ("KcQb00", "KcRb00", "KcWr00")),
        (GAME_2, "BUF", "LAR", ("BufQb00", "BufRb00", "BufWr00")),
        (GAME_2, "LAR", "BUF", ("LaQb00", "LaRb00", "LaWr00")),
    ):
        listed_team, listed_opp = (opp_code, team_code) if game_id == GAME_2 else (team_code, opp_code)
        for pfr_player_id, position in zip(skill_pfr_ids, ("QB", "RB", "WR"), strict=True):
            snap_rows.append((game_id, 2025, listed_team, listed_opp, pfr_player_id, position, 60, 1.0))
        for slot in range(1, 9):
            snap_rows.append((game_id, 2025, listed_team, listed_opp, f"{team_code}Ol0{slot}", "OL", 60, 1.0))
    files.append(
        (
            "snap_counts",
            "snap_counts_2025.parquet",
            pl.DataFrame(
                snap_rows,
                schema=words("game_id season team opponent pfr_player_id position offense_snaps offense_pct"),
                orient="row",
            ).with_columns(
                pl.col("pfr_player_id").alias("player"),
                pl.lit(0).alias("defense_snaps"),
                pl.lit(0.0).alias("defense_pct"),
                pl.lit(0).alias("st_snaps"),
                pl.lit(0.0).alias("st_pct"),
            ),
        )
    )

    pbp_rows = [
        (GAME_1, 1.0, 2025, 1, "OAK", "KC", "OAK", "KC", 210.0, 0.0, 0.0, 1, 0),
        (GAME_1, 2.0, 2025, 1, "OAK", "KC", "OAK", "KC", 0.0, 95.0, 10.0, 0, 1),
        (GAME_1, 3.0, 2025, 1, "OAK", "KC", "", "", 0.0, 0.0, 0.0, 0, 0),
        (GAME_1, 4.0, 2025, 1, "OAK", "KC", "KC", "OAK", 280.0, 120.0, 0.0, 2, 1),
        (GAME_2, 1.0, 2025, 22, "BUF", "LAR", "BUF", "LAR", 240.0, 115.0, 0.0, 1, 1),
        (GAME_2, 2.0, 2025, 22, "BUF", "LAR", "LAR", "BUF", 195.0, 88.0, 0.0, 1, 0),
    ]
    pbp_frame = pl.DataFrame(
        pbp_rows,
        schema=words(
            "game_id play_id season week home_team away_team posteam defteam passing_yards rushing_yards "
            "lateral_rushing_yards pass_touchdown rush_touchdown"
        ),
        orient="row",
    ).with_columns(
        pl.when(pl.col("passing_yards") > 0).then(pl.lit("pass")).otherwise(pl.lit("run")).alias("play_type"),
        (pl.col("passing_yards") > 0).cast(pl.Float64).alias("qb_dropback"),
        pl.when(pl.col("passing_yards") > 0)
        .then(
            pl.col("posteam").replace_strict(
                {"OAK": "00-LVQB", "KC": "00-KCQB", "BUF": "00-BUFQB", "LAR": "00-LAQB"}, default="00-LAQB"
            )
        )
        .otherwise(pl.lit(None, dtype=pl.String))
        .alias("passer_player_id"),
        pl.lit(None, dtype=pl.String).alias("rusher_player_id"),
        pl.col("play_id").alias("order_sequence"),
        pl.Series("total_home_score", [7.0, 14.0, 14.0, 14.0, 17.0, 17.0]),
        pl.Series("total_away_score", [0.0, 0.0, 0.0, 21.0, 0.0, 10.0]),
        pl.when(pl.col("game_id") == GAME_1)
        .then(pl.lit("2025-09-07"))
        .otherwise(pl.lit("2026-02-08"))
        .alias("game_date"),
        pl.lit("Cloudy Temp: 59° F, Humidity: 77%, Wind: SSE 8 mph").alias("weather"),
        *[pl.lit("x").alias(name) for name in ("stadium", "game_stadium", "stadium_id", "roof", "surface")],
        *[pl.lit(0.0).alias(name) for name in ("receiving_yards", "penalty_yards", "sack", "tackle_with_assist")],
        pl.lit(0.25).alias("epa"),
        *[
            pl.lit(0).alias(name)
            for name in words(
                "temp wind touchdown fumble interception safety defensive_two_point_conv posteam_score posteam_score_post"
            )
        ],
        *[
            pl.lit(None, dtype=pl.String).alias(name)
            for name in words(
                "tackle_with_assist_1_player_id fumble_recovery_1_player_id fumbled_1_team "
                "td_team td_player_id interception_player_id extra_point_result two_point_conv_result"
            )
        ],
    )
    files.append(("pbp", "play_by_play_2025.parquet", pbp_frame))

    files.append(
        (
            "pbp_participation",
            "pbp_participation_2025.parquet",
            pl.DataFrame(
                {
                    "nflverse_game_id": [GAME_1],
                    "play_id": [1.0],
                    "offense_formation": ["SHOTGUN"],
                    "was_pressure": [False],
                    **filler(
                        "offense_personnel defense_personnel offense_players defense_players route "
                        "defense_man_zone_type defense_coverage_type",
                        "x",
                        1,
                    ),
                    **filler("defenders_in_box number_of_pass_rushers n_offense n_defense", 11, 1),
                    **filler("ngs_air_yards time_to_throw", 2.5, 1),
                }
            ),
        )
    )

    files.append(
        (
            "ftn_charting",
            "ftn_charting_2025.parquet",
            pl.DataFrame(
                {
                    "nflverse_game_id": pbp_frame["game_id"],
                    "nflverse_play_id": pbp_frame["play_id"].cast(pl.Int64),
                    "is_play_action": pbp_frame["play_type"] == "pass",
                    **filler("starting_hash qb_location read_thrown", "x", pbp_frame.height),
                    **filler("n_offense_backfield n_defense_box n_blitzers n_pass_rushers", 1, pbp_frame.height),
                    **filler(
                        "is_no_huddle is_motion is_screen_pass is_rpo is_trick_play is_qb_out_of_pocket "
                        "is_interception_worthy is_throw_away is_catchable_ball is_contested_ball is_created_reception "
                        "is_drop is_qb_sneak is_qb_fault_sack",
                        False,
                        pbp_frame.height,
                    ),
                }
            ),
        )
    )

    files.append(
        (
            "depth_charts_snapshot",
            "depth_charts_2025.parquet",
            pl.DataFrame(
                {
                    "dt": ["2025-09-07T15:00:00Z", "2025-09-07T15:00:00Z"],
                    "team": ["OAK", "OAK"],
                    "gsis_id": ["00-LVQB", ""],
                    "espn_id": ["1001", "6001"],
                    "player_name": ["LV QB", "Rescued Player"],
                    "pos_grp_id": ["1", "2"],
                    "pos_grp": ["Offense", "Offense"],
                    "pos_id": ["10", "20"],
                    "pos_name": ["Quarterback", "Wide Receiver"],
                    "pos_abb": ["QB", "WR"],
                    "pos_slot": [1, 2],
                    "pos_rank": [1, 1],
                }
            ),
        )
    )

    files.append(
        (
            "depth_charts_week",
            "depth_charts_2025.parquet",
            pl.DataFrame(
                {
                    "season": pl.Series([2025] * 7, dtype=pl.Int32),
                    "club_code": ["OAK", "KC", "BUF", "LAR", "OAK", "KC", "OAK"],
                    "week": pl.Series([1, 1, 22, 22, 2, 1, 1], dtype=pl.Int32),
                    "game_type": ["REG", "REG", "SB", "SB", "REG", "REG", "REG"],
                    "depth_team": ["1", "1", "1", "1", "1", "3", "1"],
                    "formation": ["Offense"] * 7,
                    "depth_position": ["QB", "QB", "QB", "QB", "QB", "\n    ", "\n    "],
                    "gsis_id": ["00-LVQB", "00-KCQB", "00-BUFQB", "00-LAQB", "00-LVQB", "00-INJONLY", "00-LVQB"],
                    "jersey_number": ["4", "15", "17", "9", "4", "88", "4"],
                    "position": ["QB", "QB", "QB", "QB", "QB", "TE", "QB"],
                    **filler("last_name first_name football_name full_name elias_id", "x", 7),
                }
            ),
        )
    )

    files.append(
        (
            "ngs_passing",
            "ngs_passing.parquet",
            pl.DataFrame(
                {
                    "season": [2025, 2025, 2025],
                    "season_type": ["REG", "POST", "REG"],
                    "week": [1, 23, 0],
                    "player_gsis_id": ["00-LVQB", "00-BUFQB", "00-LVQB"],
                    "attempts": [30, 30, 500],
                    "aggressiveness": [15.0, 15.0, 15.0],
                    "expected_completion_percentage": [65.0, 65.0, 65.0],
                    **filler(
                        "avg_time_to_throw avg_completed_air_yards avg_intended_air_yards avg_air_yards_differential "
                        "max_completed_air_distance avg_air_yards_to_sticks completion_percentage_above_expectation "
                        "avg_air_distance max_air_distance",
                        1.5,
                        3,
                    ),
                }
            ),
        )
    )
    for ds_name, pids, pct_col, stat_cols in (
        (
            "ngs_rushing",
            ["00-LVRB", "00-BUFRB"],
            "percent_attempts_gte_eight_defenders",
            "efficiency avg_time_to_los expected_rush_yards rush_yards_over_expected rush_yards_over_expected_per_att rush_pct_over_expected",
        ),
        (
            "ngs_receiving",
            ["00-LVWR", "00-BUFWR"],
            "percent_share_of_intended_air_yards",
            "avg_cushion avg_separation avg_intended_air_yards avg_yac avg_expected_yac avg_yac_above_expectation",
        ),
    ):
        files.append(
            (
                ds_name,
                f"{ds_name}.parquet",
                pl.DataFrame(
                    {
                        "season": [2025, 2025],
                        "season_type": ["REG", "POST"],
                        "week": [1, 23],
                        "player_gsis_id": pids,
                        pct_col: [25.0, 25.0],
                        **filler(stat_cols, 1.5, 2),
                    }
                ),
            )
        )

    files.append(
        (
            "pfr_week_pass",
            "advstats_week_pass_2025.parquet",
            pl.DataFrame(
                {
                    "game_id": [GAME_1, GAME_2],
                    "pfr_player_id": ["LvQb00", "BufQb00"],
                    "passing_drops": [1, 2],
                    **filler(
                        "passing_drop_pct passing_bad_throws passing_bad_throw_pct times_sacked times_blitzed "
                        "times_hurried times_hit times_pressured times_pressured_pct",
                        1.0,
                        2,
                    ),
                }
            ),
        )
    )
    for stat_kind, pfr_pid, stat_cols in (
        (
            "rush",
            "LvRb00",
            "rushing_yards_before_contact rushing_yards_before_contact_avg rushing_yards_after_contact rushing_yards_after_contact_avg rushing_broken_tackles",
        ),
        ("rec", "LvWr00", "receiving_broken_tackles receiving_drop receiving_drop_pct receiving_int receiving_rat"),
        (
            "def",
            "KcQb00",
            (
                "def_ints def_targets def_completions_allowed def_completion_pct def_yards_allowed def_receiving_td_allowed "
                "def_passer_rating_allowed def_adot def_times_blitzed def_times_hurried def_times_hitqb def_sacks "
                "def_pressures def_tackles_combined def_missed_tackles def_missed_tackle_pct"
            ),
        ),
    ):
        files.append(
            (
                f"pfr_week_{stat_kind}",
                f"advstats_week_{stat_kind}_2025.parquet",
                pl.DataFrame({"game_id": [GAME_1], "pfr_player_id": [pfr_pid], **filler(stat_cols, 1.0, 1)}),
            )
        )

    if include_expected_points:
        ep_stat_columns = words(
            "pass_completions receptions pass_yards_gained rec_yards_gained rush_yards_gained "
            "pass_touchdown rec_touchdown rush_touchdown pass_two_point_conv rec_two_point_conv "
            "rush_two_point_conv pass_first_down rec_first_down rush_first_down pass_interception "
            "rec_interception pass_fantasy_points rec_fantasy_points rush_fantasy_points "
            "total_yards_gained total_touchdown total_first_down"
        )
        ep_valid_rows = [
            (GAME_1, "00-LVQB", "OAK", 0),
            (GAME_1, "00-LVRB", "OAK", 0),
            (GAME_1, "00-LVWR", "OAK", 20),
            (GAME_1, "00-KCQB", "KC", 0),
            (GAME_1, "00-KCRB", "KC", 0),
            (GAME_1, "00-KCWR", "KC", 24),
            (GAME_2, "00-BUFQB", "BUF", 0),
            (GAME_2, "00-BUFRB", "BUF", 0),
            (GAME_2, "00-BUFWR", "BUF", 22),
            (GAME_2, "00-LAQB", "LAR", 0),
            (GAME_2, "00-LARB", "LAR", 0),
            (GAME_2, "00-LAWR", "LAR", 18),
            (GAME_1, None, "OAK", 0),
        ]
        ppr_by_player = dict(spw_frame.select("player_id", "fantasy_points_ppr").iter_rows())
        ep_frame = pl.DataFrame(
            {
                "game_id": [r[0] for r in ep_valid_rows],
                "player_id": [r[1] for r in ep_valid_rows],
                "posteam": [r[2] for r in ep_valid_rows],
                "season": [2025] * len(ep_valid_rows),
                "total_fantasy_points": [ppr_by_player.get(r[1], 0.0) for r in ep_valid_rows],
                "total_fantasy_points_exp": [10.0 + idx for idx in range(len(ep_valid_rows))],
                **{
                    f"{name}_exp": [float(r[3]) if name == "receptions" else 1.0 for r in ep_valid_rows]
                    for name in ep_stat_columns
                },
                "receptions": [r[3] for r in ep_valid_rows],
            }
        )
        files.append(("expected_fantasy_points_week", "ep_weekly_2025.parquet", ep_frame))

    return files


def populate_valid_clean_lake(
    lake: LakeStore,
    *,
    cast_int32: bool = False,
    include_player_status: bool = False,
    include_passing_epa: bool = False,
) -> None:
    """Populate a small 2025 clean lake that passes every Silver NFL check."""
    frames = build_two_game_frames(
        include_expected_points=False,
        include_player_status=include_player_status,
        include_passing_epa=include_passing_epa,
    )
    for dataset_name, filename, frame in frames:
        if cast_int32:
            int_cols = [pl.col(name).cast(pl.Int32) for name, dtype in frame.schema.items() if dtype == pl.Int64]
            if int_cols:
                frame = frame.with_columns(int_cols)
        write_clean(lake, dataset_name, filename, frame)


def build_upstream_mirror(upstream_dir: Path, catalog_path: Path) -> None:
    """Write the two-game synthetic lake as an upstream release mirror + trimmed catalog."""
    full_catalog = yaml.safe_load(REPO_CATALOG.read_text(encoding="utf-8"))
    datasets = {name: spec for name, spec in full_catalog["datasets"].items() if name in _TWO_GAME_RELEASES}
    datasets["depth_charts_week"] = {
        **datasets["depth_charts_week"],
        "release": "depth_charts_week",
        "max_season": None,
    }
    catalog_path.write_text(yaml.safe_dump({"default_repo": "example/repo", "datasets": datasets}), encoding="utf-8")

    for dataset_name, filename, frame in build_two_game_frames(include_expected_points=True):
        out_path = upstream_dir / _TWO_GAME_RELEASES[dataset_name] / filename
        out_path.parent.mkdir(parents=True, exist_ok=True)
        frame.write_parquet(out_path)


class FakeClock:
    """Deterministic monotonic/UTC clock with sleep tracking."""

    def __init__(self, start_utc: datetime | None = None, start_mono: float = 1000.0) -> None:
        self.utc = start_utc or datetime(2026, 12, 4, 15, 0, 0, tzinfo=UTC)
        self.mono = start_mono
        self.sleeps: list[float] = []

    def monotonic(self) -> float:
        return self.mono

    def utc_now(self) -> datetime:
        return self.utc

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.advance(seconds)

    def advance(self, seconds: float) -> None:
        self.mono += seconds
        self.utc = self.utc + timedelta(seconds=seconds)


class FakeHttpResponse(io.BytesIO):
    def __init__(self, body: bytes, *, status: int = 200, headers: dict[str, str] | None = None) -> None:
        super().__init__(body)
        self.status = status
        self.headers = dict(headers or {})


def make_http_error(
    url: str, status: int, body: bytes = b"", headers: dict[str, str] | None = None
) -> urllib.error.HTTPError:
    message = Message()
    for key, value in (headers or {}).items():
        message[key] = value
    return urllib.error.HTTPError(url, status, f"HTTP {status}", message, io.BytesIO(body))


def json_response(payload: object, *, headers: dict[str, str] | None = None) -> FakeHttpResponse:
    return FakeHttpResponse(json.dumps(payload).encode("utf-8"), status=200, headers=headers)


def spool_observation(
    spool: StreamSpool,
    cid: str,
    src: str,
    ep: str,
    payload: object,
    ts: datetime,
    job: str = "snapshot",
    url: str = "",
    items: int = 1,
    request_key: str = "",
    previous_sha256: str | None = None,
) -> str:
    raw = payload if isinstance(payload, bytes) else json.dumps(payload).encode("utf-8")
    blob = spool.write_blob_if_new(raw, source_name=src, endpoint_name=ep, first_seen_utc=ts)
    spool.record_observation(
        cycle_id=cid,
        source_name=src,
        endpoint_name=ep,
        job_name=job,
        request_url=url or f"https://example.invalid/{src}/{ep}",
        request_key=request_key or f"{src}_{ep}_{cid}",
        captured_at_utc=ts,
        http_status=200,
        not_modified=False,
        payload_sha256=blob.payload_sha256,
        previous_sha256=previous_sha256,
        wire_bytes=len(raw),
        raw_byte_length=len(raw),
        elapsed_ms=5.0,
        completeness_status="complete",
        item_count=items,
    )
    return blob.payload_sha256
