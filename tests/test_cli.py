"""The command line: exit codes and what ends up on disk. A scheduled job acts on the exit code."""

import contextlib
import io
import json
import os
import re
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import polars as pl
import pytest
import yaml
from conftest import (
    GAMES_DATASET_SPEC,
    REPO_ROOT,
    STATS_DATASET_SPEC,
    STATS_FILE_ID,
    STATS_FILENAME,
    CliResult,
    make_catalog,
    make_stats_frame,
)

from nfl_lake.bronze.batch.ingest import run_update
from nfl_lake.cli import main
from nfl_lake.platform.store import LakeLocked, LakeStore, compute_file_sha256

SINGLE_WORD_CATALOG_COMMANDS = {"sync", "status", "verify"}


@pytest.fixture
def make_cli(tmp_path, upstream, lake, monkeypatch, capsys):
    """Build a CLI runner for a catalog of the given datasets, pointed at the test lake and upstream."""

    def create_cli(**datasets):
        catalog_path = tmp_path / "datasets.yml"
        catalog_path.write_text(yaml.safe_dump(make_catalog(**datasets).model_dump(mode="json")))
        monkeypatch.setenv("NFL_LAKE_ROOT", str(lake.root_dir))
        monkeypatch.setenv("NFL_LAKE_SOURCE_DIR", str(upstream.root_dir))
        monkeypatch.delenv("LOG_LEVEL", raising=False)

        def invoke(*args: str) -> CliResult:
            capsys.readouterr()
            exit_code = 0
            cli_args = list(args)
            if cli_args and cli_args[0] in SINGLE_WORD_CATALOG_COMMANDS and "--catalog" not in cli_args:
                cli_args = [cli_args[0], "--catalog", str(catalog_path), *cli_args[1:]]
            elif len(cli_args) >= 2 and cli_args[:2] == ["bronze", "ingest"] and "--catalog" not in cli_args:
                cli_args = [*cli_args[:2], "--catalog", str(catalog_path), *cli_args[2:]]
            try:
                main(cli_args)
            except SystemExit as exit_signal:
                exit_code = exit_signal.code if isinstance(exit_signal.code, int) else 1
            captured = capsys.readouterr()
            return CliResult(exit_code=exit_code, stdout=captured.out, stderr=captured.err)

        return invoke

    return create_cli


@pytest.fixture
def cli(make_cli):
    return make_cli(stats=STATS_DATASET_SPEC)


def command_succeeded(result: CliResult) -> bool:
    return result.exit_code == 0


def command_refused(result: CliResult, exit_code: int = 1) -> bool:
    return result.exit_code == exit_code


def test_update_publishes_where_the_readme_says_and_a_dry_run_writes_nothing(cli, upstream, lake):
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame())
    assert command_succeeded(cli("bronze", "ingest", "--dry-run")) and not lake.root_dir.exists()

    for command in (("bronze", "ingest"), ("bronze", "ingest"), ("status",), ("verify", "--deep")):
        result = cli(*command)
        assert command_succeeded(result), result.output
    assert (lake.root_dir / "bronze" / "nflverse" / "clean" / "stats" / STATS_FILENAME).exists()
    assert [run["fetched"] for run in lake.load_run_records()] == [1, 0]


def test_progress_still_reaches_stderr_after_a_command_has_finished(cli, upstream, lake, capsys):
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame())
    temporary_stderr = io.StringIO()
    with contextlib.redirect_stderr(temporary_stderr):
        assert command_succeeded(cli("bronze", "ingest", "--dry-run"))
    temporary_stderr.close()

    run_update(make_catalog(stats=STATS_DATASET_SPEC), upstream.source, lake)

    progress = capsys.readouterr().err
    assert progress and "Traceback" not in progress


def test_failed_update_exits_1_and_status_still_exits_0(cli, upstream, lake, monkeypatch):
    upstream.put("stats_player", STATS_FILENAME, pl.concat([make_stats_frame(), make_stats_frame()]))
    result = cli("bronze", "ingest")
    assert command_refused(result), result.output
    assert not lake.clean_dir.exists()

    invalid_log_level = "BASIC_FORMAT"
    monkeypatch.setenv("LOG_LEVEL", invalid_log_level)
    result = cli("status")
    assert command_succeeded(result), result.output


def test_run_log_line_cut_short_by_a_kill_costs_only_that_line(cli, upstream, lake):
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame())
    assert command_succeeded(cli("bronze", "ingest"))
    with open(lake.manifest_dir / "runs.jsonl", "a") as run_log:
        run_log.write('{"run_id": "run_cut_short", "status": "o')

    assert command_succeeded(cli("bronze", "ingest")) and command_succeeded(cli("status"))
    assert [run["fetched"] for run in lake.load_run_records()] == [1, 0]


@pytest.mark.parametrize("damaged_manifest", ["[]", '{"stats/a.parquet": {}}'], ids=["not entries", "an emptied entry"])
def test_ingest_manifest_of_the_wrong_shape_is_refused_by_every_command_that_reads_it(
    cli, upstream, lake, damaged_manifest
):
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame())
    assert command_succeeded(cli("bronze", "ingest"))
    (lake.manifest_dir / "ingest_manifest.json").write_text(damaged_manifest)
    for command in (("status",), ("verify",), ("bronze", "ingest", "--dry-run"), ("bronze", "ingest")):
        result = cli(*command)
        assert command_refused(result), (command, result.output)


def test_selection_that_matches_nothing_is_an_error_not_a_success(make_cli, upstream, lake):
    cli = make_cli(stats=STATS_DATASET_SPEC, games=GAMES_DATASET_SPEC)
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame())
    upstream.put("schedules", "games.parquet", pl.DataFrame({"game_id": ["g1"]}))
    assert command_refused(cli("verify"))
    for dry_run_option in ((), ("--dry-run",)):
        assert command_refused(cli("bronze", "ingest", "--seasons", "2062", *dry_run_option))
        assert command_refused(cli("bronze", "ingest", "--datasets", "games", "--seasons", "2024", *dry_run_option))
    assert not lake.clean_dir.exists()


def test_dry_run_exits_1_when_a_dataset_cannot_be_planned(make_cli, upstream, lake):
    cli = make_cli(stats=STATS_DATASET_SPEC, games=GAMES_DATASET_SPEC)
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame())
    assert command_refused(cli("bronze", "ingest", "--dry-run")) and not lake.root_dir.exists()


def test_bad_arguments_are_refused(cli, upstream, lake):
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame())
    invalid_invocations = [
        (),
        ("bronze", "ingest", "--dry"),
        ("bronze", "ingest", "--seasons", "last-year"),
        ("bronze", "ingest", "--datasets", ","),
        ("bronze", "ingest", "--skip", " "),
        ("bronze", "ingest", "--workers", "0"),
        ("verify", "--datasets", ","),
        ("silver", "build", "nfl", "--catalog", "catalog/datasets.yml"),
        ("unlock", "--catalog", "catalog/datasets.yml"),
    ]
    for args in invalid_invocations:
        result = cli(*args)
        assert command_refused(result, exit_code=2), (args, result.output)

    result = cli("bronze", "ingest", "--datasets", "nope")
    assert command_refused(result), result.output
    assert lake.load_run_records() == [] and not lake.clean_dir.exists()


def test_seasons_option_limits_the_run(cli, upstream, lake):
    for season in (2023, 2024, 2025):
        upstream.put("stats_player", f"stats_player_week_{season}.parquet", make_stats_frame())
    result = cli("bronze", "ingest", "--seasons", "2023,2025")
    assert command_succeeded(result), result.output
    published_filenames = {path.name for path in (lake.clean_dir / "stats").iterdir()}
    assert published_filenames == {"stats_player_week_2023.parquet", "stats_player_week_2025.parquet"}


def test_datasets_and_skip_options_limit_the_run(make_cli, upstream, lake):
    cli = make_cli(stats=STATS_DATASET_SPEC, games=GAMES_DATASET_SPEC)

    def published_datasets():
        return sorted(path.name for path in lake.clean_dir.iterdir())

    upstream.put("stats_player", STATS_FILENAME, make_stats_frame(targets=8))
    upstream.put("schedules", "games.parquet", pl.DataFrame({"game_id": ["g1", "g1"]}))

    assert command_refused(cli("bronze", "ingest", "--skip", "games,stats")) and not lake.clean_dir.exists()
    result = cli("bronze", "ingest", "--skip", "games")
    assert command_succeeded(result), result.output
    assert published_datasets() == ["stats"]

    upstream.put("stats_player", STATS_FILENAME, make_stats_frame(targets=10))
    assert command_refused(cli("bronze", "ingest"))
    assert published_datasets() == ["stats"]
    clean_stats = pl.read_parquet(lake.clean_file_path("stats", STATS_FILENAME))
    assert clean_stats.filter(pl.col("player_id") == "00-001")["targets"].item() == 10

    upstream.put("schedules", "games.parquet", pl.DataFrame({"game_id": ["g1"]}))
    upstream.put("stats_player", STATS_FILENAME, pl.concat([make_stats_frame(), make_stats_frame()]))
    result = cli("bronze", "ingest", "--datasets", "games")
    assert command_succeeded(result), result.output
    assert published_datasets() == ["games", "stats"]


def test_schema_change_needs_the_accept_option(cli, upstream, lake):
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame())
    assert command_succeeded(cli("bronze", "ingest"))

    upstream.put("stats_player", STATS_FILENAME, make_stats_frame().with_columns(pl.col("targets").cast(pl.Float64)))
    assert command_refused(cli("bronze", "ingest"))
    result = cli("bronze", "ingest", "--accept-schema-change")
    assert command_succeeded(result), result.output
    assert pl.read_parquet_schema(lake.clean_file_path("stats", STATS_FILENAME))["targets"] == pl.Float64


def test_verify_exits_1_on_damage(cli, upstream, lake):
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame())
    assert command_succeeded(cli("bronze", "ingest"))
    make_stats_frame(targets=99).sort("player_id", "game_id").write_parquet(
        lake.clean_file_path("stats", STATS_FILENAME)
    )

    result = cli("verify")
    assert command_succeeded(result), result.output
    assert command_refused(cli("verify", "--deep"))
    assert command_refused(cli("verify", "--datasets", "nope"))


@pytest.mark.parametrize(
    "damaged_catalog",
    [
        lambda catalog_path: catalog_path.unlink(),
        lambda catalog_path: catalog_path.write_text("datasets: [unclosed"),
        lambda catalog_path: catalog_path.write_text(catalog_path.read_text() + "root: elsewhere\n"),
    ],
    ids=["no such file", "not YAML", "an unknown setting"],
)
def test_unreadable_catalog_stops_every_command_that_reads_it(make_cli, tmp_path, lake, damaged_catalog):
    cli = make_cli(stats=STATS_DATASET_SPEC)
    damaged_catalog(tmp_path / "datasets.yml")
    for command in (("bronze", "ingest"), ("status",), ("verify",)):
        result = cli(*command)
        assert command_refused(result), (command, result.output)

    lake.lock_path("nflverse").parent.mkdir(parents=True, exist_ok=True)
    lake.lock_path("nflverse").write_text("{}")
    result = cli("unlock")
    assert command_succeeded(result), result.output
    assert not lake.lock_path("nflverse").exists()


def test_stale_lock_stops_an_update_until_unlock(cli, upstream, lake):
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame())
    lake.lock_path("nflverse").parent.mkdir(parents=True, exist_ok=True)
    lake.lock_path("nflverse").write_text("{}")

    assert command_refused(cli("bronze", "ingest")) and not lake.clean_dir.exists()
    assert command_succeeded(cli("unlock", "--resource", "nflverse")) and not lake.lock_path("nflverse").exists()
    result = cli("bronze", "ingest")
    assert command_succeeded(result), result.output


def test_missing_source_folder_is_an_error_and_a_relative_one_works(cli, upstream, lake, tmp_path, monkeypatch):
    assert command_refused(cli("bronze", "ingest", "--dry-run")) and command_refused(cli("bronze", "ingest"))
    assert [run["status"] for run in lake.load_run_records()] == ["failed"]

    upstream.put("stats_player", STATS_FILENAME, make_stats_frame())
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("NFL_LAKE_SOURCE_DIR", upstream.root_dir.name)
    result = cli("bronze", "ingest", "--dry-run")
    assert command_succeeded(result), result.output


DIE_HOLDING_THE_LOCK = """\
import os
import signal
import sys
from pathlib import Path

from nfl_lake.platform.store import LakeStore

with LakeStore(Path(sys.argv[1])).acquire_lock():
    os.kill(os.getpid(), signal.SIGTERM)
"""


def kill_a_process_holding_the_lock(lake: LakeStore) -> int:
    subprocess.run(
        [sys.executable, "-c", DIE_HOLDING_THE_LOCK, str(lake.root_dir)],
        cwd=REPO_ROOT,
        check=False,
        timeout=30,
    )
    return json.loads(lake.lock_path().read_text())["pid"]


def test_lock_of_an_exited_process_is_cleared_and_a_running_one_is_kept(lake: LakeStore):
    kill_a_process_holding_the_lock(lake)

    with lake.acquire_lock():
        with pytest.raises(LakeLocked), LakeStore(lake.root_dir).acquire_lock():
            pass
        assert lake.lock_path().exists()
    assert not lake.lock_path().exists()


WRITING_COMMANDS = (
    ("bronze", "ingest"),
    ("sync",),
    ("bronze", "capture", "--job", "snapshot"),
    ("bronze", "backfill"),
    ("bronze", "compact"),
    ("silver", "build", "nfl"),
    ("silver", "build", "markets", "--dry-run"),
    ("gold", "build", "features"),
    ("markets", "refresh"),
    ("snapshot", "create"),
    ("unlock",),
    ("bronze", "intake", "injuries", "--season", "2026", "--week", "15"),
    ("bronze", "intake", "inactives", "--season", "2026", "--week", "15"),
    ("bronze", "intake", "weather", "--season", "2026", "--week", "15", "--teams", "BUF"),
)


def test_only_the_checkout_named_in_the_writer_marker_writes_the_lake(cli, upstream, lake, tmp_path):
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame())
    lake.root_dir.mkdir()
    lake.writer_marker_path.write_text(json.dumps({"checkout": str(tmp_path / "another_checkout")}))

    for command in WRITING_COMMANDS:
        refused = cli(*command)
        assert command_refused(refused), (command, refused.output)
        assert [path.name for path in lake.root_dir.rglob("*")] == [lake.writer_marker_path.name], command
    reading = cli("status")
    assert command_succeeded(reading), reading.output

    lake.writer_marker_path.write_text(json.dumps({"checkout": str(REPO_ROOT.resolve()).upper()}))
    assert command_succeeded(cli("bronze", "ingest"))
    assert (lake.clean_dir / "stats" / STATS_FILENAME).exists()

    lake.lock_path().write_text("{}")
    lake.writer_marker_path.write_text("{}")
    assert command_refused(cli("unlock")) and lake.lock_path().exists()
    lake.writer_marker_path.unlink()
    assert command_succeeded(cli("unlock")) and not lake.lock_path().exists()
    assert command_succeeded(cli("bronze", "ingest"))


@pytest.mark.skipif(os.name != "nt", reason="a process's start time is recorded on Windows only")
def test_lock_whose_process_id_went_to_another_program_is_cleared(lake: LakeStore):
    with lake.acquire_lock():
        own_lock = json.loads(lake.lock_path().read_text())
    lake.lock_path().write_text(json.dumps(own_lock | {"process_created_100ns": own_lock["process_created_100ns"] - 1}))

    with lake.acquire_lock() as lock_note:
        assert lock_note is not None and str(own_lock["pid"]) in lock_note
        assert json.loads(lake.lock_path().read_text())["process_created_100ns"] == own_lock["process_created_100ns"]


def test_sync_dry_run_succeeds_and_continues_past_single_dataset_failure(make_cli, upstream, lake):
    cli = make_cli(stats=STATS_DATASET_SPEC, games=GAMES_DATASET_SPEC)
    upstream.put("stats_player", STATS_FILENAME, pl.concat([make_stats_frame(), make_stats_frame()]))
    upstream.put(
        "schedules",
        "games.parquet",
        pl.DataFrame({"game_id": ["2024_01_BUF_MIA"], "season": [2024], "week": [1]}),
    )

    dry_result = cli("sync", "--dry-run")
    assert command_succeeded(dry_result), dry_result.output

    sync_result = cli("sync")
    assert command_refused(sync_result, 1)
    assert (lake.clean_dir / "games" / "games.parquet").exists()
    assert not (lake.clean_dir / "stats" / STATS_FILENAME).exists()


def test_stderr_logs_and_errors_carry_full_utc_timestamps(cli, upstream):
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame())
    ok_result = cli("bronze", "ingest")
    assert command_succeeded(ok_result), ok_result.output
    info_lines = [line for line in ok_result.stderr.splitlines() if line]
    assert info_lines and all(re.match(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z \[INFO\] ", line) for line in info_lines)

    upstream.put("stats_player", STATS_FILENAME, pl.concat([make_stats_frame(), make_stats_frame()]))
    fail_result = cli("bronze", "ingest")
    assert command_refused(fail_result)
    assert any(
        re.match(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z ERROR ", line) for line in fail_result.stderr.splitlines()
    )


def test_partial_failure_reports_run_id_and_notes_on_update_and_sync(make_cli, upstream, lake):
    cli = make_cli(stats=STATS_DATASET_SPEC, games=GAMES_DATASET_SPEC)
    upstream.put("schedules", "games.parquet", pl.DataFrame({"game_id": ["2024_01_BUF_MIA"]}))
    upstream.put("stats_player", STATS_FILENAME, pl.concat([make_stats_frame(), make_stats_frame()]))

    update_pid = kill_a_process_holding_the_lock(lake)
    update_result = cli("bronze", "ingest")
    assert command_refused(update_result)
    assert "[WARNING]" in update_result.stderr
    update_run = lake.load_run_records()[-1]
    assert update_run["run_id"] in update_result.stdout
    assert str(update_pid) in update_result.stdout
    assert any(update_run["run_id"] in line and "failed" in line for line in update_result.stdout.splitlines())

    status_result = cli("status")
    assert command_succeeded(status_result)
    assert any("note:" in line and str(update_pid) in line for line in status_result.stdout.splitlines())

    upstream.put("schedules", "games.parquet", pl.DataFrame({"game_id": ["2024_01_BUF_MIA", "2024_01_KC_BAL"]}))
    sync_pid = kill_a_process_holding_the_lock(lake)
    sync_result = cli("sync")
    assert command_refused(sync_result)
    assert "[WARNING]" in sync_result.stderr
    sync_run = lake.load_run_records()[-1]
    assert sync_run["run_id"] in sync_result.stdout
    assert str(sync_pid) in sync_result.stdout
    assert any(sync_run["run_id"] in line and "failed" in line for line in sync_result.stdout.splitlines())


def test_status_shows_scope_notes_and_refresh_verification_time(make_cli, upstream, lake):
    cli = make_cli(stats=STATS_DATASET_SPEC, games=GAMES_DATASET_SPEC)
    frame = make_stats_frame()
    upstream.put("stats_player", STATS_FILENAME, frame)
    upstream.put("stats_player", "stats_player_week_2025.parquet", frame)
    upstream.put("schedules", "games.parquet", pl.DataFrame({"game_id": ["g1"]}))

    assert command_succeeded(cli("bronze", "ingest", "--datasets", "stats", "--seasons", "2024"))
    scoped_status = cli("status")
    assert command_succeeded(scoped_status)
    last_run_line = next(line for line in scoped_status.stdout.splitlines() if line.startswith("last run "))
    assert "datasets=stats" in last_run_line and "seasons=2024" in last_run_line

    refreshed_path = upstream.put(
        "stats_player", STATS_FILENAME, frame, metadata={"nflverse_timestamp": "2099-01-01 00:00:00 UTC"}
    )
    future_epoch = 4_102_444_800
    os.utime(refreshed_path, (future_epoch, future_epoch))
    assert command_succeeded(cli("bronze", "ingest", "--datasets", "stats", "--seasons", "2024"))

    refreshed_at = lake.load_ingest_manifest()[STATS_FILE_ID]["refreshed_at"]
    refreshed_status = cli("status")
    assert command_succeeded(refreshed_status)
    stats_line = next(line for line in refreshed_status.stdout.splitlines() if line.startswith("stats "))
    assert refreshed_at in stats_line and "(refreshed" in stats_line

    upstream.put("stats_player", STATS_FILENAME, make_stats_frame(targets=99))
    assert command_succeeded(cli("bronze", "ingest", "--datasets", "stats", "--seasons", "2024"))
    assert lake.load_ingest_manifest()[STATS_FILE_ID].get("refreshed_at") is None
    republished_status = cli("status")
    stats_after_publish = next(line for line in republished_status.stdout.splitlines() if line.startswith("stats "))
    assert "(refreshed" not in stats_after_publish

    legacy_record = {
        "run_id": "run_legacy",
        "status": "ok",
        "finished_at": "2026-01-01T00:00:00Z",
        "targeted": 1,
        "fetched": 0,
        "published": 0,
        "skipped": 1,
        "refreshed": 0,
        "errors": [],
    }
    (lake.manifest_dir / "runs.jsonl").write_text(json.dumps(legacy_record) + "\n", encoding="utf-8")
    legacy_status = cli("status")
    assert command_succeeded(legacy_status)
    assert "run_legacy" in legacy_status.stdout


@pytest.mark.slow
def test_python_module_entrypoint_runs_cli(tmp_path, lake, upstream):
    catalog_path = tmp_path / "datasets.yml"
    catalog_path.write_text(yaml.safe_dump(make_catalog(stats=STATS_DATASET_SPEC).model_dump(mode="json")))
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame())
    env = {k: v for k, v in os.environ.items() if k not in ("NFL_LAKE_ROOT", "NFL_LAKE_SOURCE_DIR", "LOG_LEVEL")}
    env["NFL_LAKE_ROOT"] = str(lake.root_dir)
    env["NFL_LAKE_SOURCE_DIR"] = str(upstream.root_dir)

    proc = subprocess.run(
        [sys.executable, "-m", "nfl_lake", "bronze", "ingest", "--catalog", str(catalog_path)],
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert proc.returncode == 0, proc.stderr
    assert (lake.root_dir / "bronze" / "nflverse" / "clean" / "stats" / STATS_FILENAME).exists()


def test_status_prints_scheduled_jobs_from_job_status_json(cli, upstream, lake):
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame())
    assert command_succeeded(cli("bronze", "ingest"))

    now = datetime.now(UTC)
    capture_ts = (now - timedelta(minutes=5)).strftime("%Y-%m-%dT%H:%M:%SZ")
    daily_ts = (now - timedelta(hours=2)).strftime("%Y-%m-%dT%H:%M:%SZ")
    logs_dir = lake.root_dir / "_logs"
    logs_dir.mkdir(parents=True, exist_ok=True)
    (logs_dir / "job_status.json").write_text(
        json.dumps(
            {
                "NFLData_BronzeCapture": {
                    "job_name": "NFLData_BronzeCapture",
                    "started_at_utc": capture_ts,
                    "finished_at_utc": capture_ts,
                    "duration_seconds": 1.5,
                    "exit_code": 0,
                    "log_path": str(logs_dir / "NFLData_BronzeCapture" / "today.log"),
                    "checkout_ref": "main@abc1234",
                },
                "NFLData_DailyBackfillAndSync": {
                    "job_name": "NFLData_DailyBackfillAndSync",
                    "started_at_utc": daily_ts,
                    "finished_at_utc": daily_ts,
                    "duration_seconds": 12.0,
                    "exit_code": 0,
                    "log_path": str(logs_dir / "NFLData_DailyBackfillAndSync" / "today.log"),
                    "checkout_ref": "main@abc1234",
                },
            }
        ),
        encoding="utf-8",
    )

    result = cli("status")
    assert command_succeeded(result), result.output
    capture_row = next(line for line in result.stdout.splitlines() if line.startswith("NFLData_BronzeCapture"))
    daily_row = next(line for line in result.stdout.splitlines() if line.startswith("NFLData_DailyBackfillAndSync"))
    assert capture_row.split()[:3] == ["NFLData_BronzeCapture", capture_ts, "0"]
    assert daily_row.split()[:3] == ["NFLData_DailyBackfillAndSync", daily_ts, "0"]
    assert not any(
        line.strip().startswith("WARN") and ("NFLData_BronzeCapture" in line or "NFLData_DailyBackfillAndSync" in line)
        for line in result.stdout.splitlines()
    )


def test_status_warns_on_stale_job_heartbeats_and_nonzero_exit(make_cli, upstream, lake):
    cli = make_cli(stats=STATS_DATASET_SPEC, schedules=GAMES_DATASET_SPEC)
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame())
    upcoming_et = datetime.now(ZoneInfo("America/New_York")) + timedelta(minutes=30)
    upstream.put(
        "schedules",
        "games.parquet",
        pl.DataFrame(
            {
                "game_id": ["2026_14_BUF_MIA"],
                "home_score": [None],
                "gameday": [upcoming_et.strftime("%Y-%m-%d")],
                "gametime": [upcoming_et.strftime("%H:%M")],
            }
        ).with_columns(pl.col("home_score").cast(pl.Int64)),
    )
    assert command_succeeded(cli("bronze", "ingest"))

    now = datetime.now(UTC)
    stale_hb_ts = (now - timedelta(minutes=10)).strftime("%Y-%m-%dT%H:%M:%SZ")
    stale_daily_ts = (now - timedelta(hours=28)).strftime("%Y-%m-%dT%H:%M:%SZ")
    compact_ts = (now - timedelta(minutes=10)).strftime("%Y-%m-%dT%H:%M:%SZ")
    logs_dir = lake.root_dir / "_logs"
    logs_dir.mkdir(parents=True, exist_ok=True)
    (logs_dir / "job_status.json").write_text(
        json.dumps(
            {
                "NFLData_BronzeCompact": {
                    "job_name": "NFLData_BronzeCompact",
                    "started_at_utc": compact_ts,
                    "finished_at_utc": compact_ts,
                    "duration_seconds": 2.0,
                    "exit_code": 2,
                    "log_path": "compact.log",
                    "checkout_ref": "main@abc1234",
                },
                "NFLData_DailyBackfillAndSync": {
                    "job_name": "NFLData_DailyBackfillAndSync",
                    "started_at_utc": stale_daily_ts,
                    "finished_at_utc": stale_daily_ts,
                    "duration_seconds": 9.0,
                    "exit_code": 0,
                    "log_path": "daily.log",
                    "checkout_ref": "main@abc1234",
                },
            }
        ),
        encoding="utf-8",
    )
    (logs_dir / "collector_heartbeat.json").write_text(
        json.dumps(
            {
                "pid": 9999,
                "state": "running",
                "started_at_utc": stale_hb_ts,
                "updated_at_utc": stale_hb_ts,
                "sources": ["bovada"],
                "ws_connected": False,
                "last_ws_frame_utc": None,
                "ws_batches_written": 0,
                "rest_cycles_completed": 1,
                "clv_anchors_fired": 0,
                "bursts_active": 0,
                "clock_jumps_detected": 0,
                "last_error": None,
            }
        ),
        encoding="utf-8",
    )

    result = cli("status")
    assert command_succeeded(result), result.output
    warn_lines = [line for line in result.stdout.splitlines() if line.strip().startswith("WARN")]
    assert any("NFLData_DailyBackfillAndSync" in line and "26h" in line for line in warn_lines)
    assert any("NFLData_StreamCollector" in line and "5m" in line for line in warn_lines)
    assert any("NFLData_BronzeCompact" in line and "2" in line for line in warn_lines)


def test_bronze_stream_dry_run_and_bad_args(cli, lake, tmp_path):
    dry_default = cli("bronze", "stream", "--dry-run")
    assert command_succeeded(dry_default), dry_default.output
    assert "sources=bovada,polymarket" in dry_default.stdout
    assert "ws_enabled=True" in dry_default.stdout
    assert not lake.collector_heartbeat_path.exists()
    assert not lake.is_lock_held("collector")

    custom_catalog = yaml.safe_load((REPO_ROOT / "catalog" / "streams.yml").read_text(encoding="utf-8"))
    custom_catalog["sources"]["polymarket"]["enabled"] = False
    custom_path = tmp_path / "streams_bovada_only.yml"
    custom_path.write_text(yaml.safe_dump(custom_catalog, sort_keys=False), encoding="utf-8")

    dry_bovada_only = cli(
        "bronze",
        "stream",
        "--streams-catalog",
        str(custom_path),
        "--once",
        "--dry-run",
    )
    assert command_succeeded(dry_bovada_only), dry_bovada_only.output
    assert "sources=bovada" in dry_bovada_only.stdout
    assert "ws_enabled=False" in dry_bovada_only.stdout

    assert command_refused(cli("bronze", "stream", "--max-seconds", "0"), exit_code=2)
    assert command_refused(cli("bronze", "stream", "--max-seconds", "-5"), exit_code=2)


@pytest.mark.slow
def test_bronze_stream_once_against_loopback_http_server(cli, lake, tmp_path):
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    payload = json.dumps(
        [
            {
                "events": [
                    {
                        "id": "evt_loopback_1",
                        "displayGroups": [{"id": "dg_1", "markets": [{"id": "mkt_1", "outcomes": [{"id": "o1"}]}]}],
                    }
                ]
            }
        ]
    ).encode("utf-8")

    class LoopbackHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, format: str, *args: object) -> None:
            del format, args

    server = ThreadingHTTPServer(("127.0.0.1", 0), LoopbackHandler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        custom_catalog = yaml.safe_load((REPO_ROOT / "catalog" / "streams.yml").read_text(encoding="utf-8"))
        custom_catalog["sources"]["bovada"]["base_url"] = f"http://127.0.0.1:{port}"
        catalog_path = tmp_path / "streams_loopback.yml"
        catalog_path.write_text(yaml.safe_dump(custom_catalog, sort_keys=False), encoding="utf-8")

        result = cli("bronze", "stream", "--streams-catalog", str(catalog_path), "--sources", "bovada", "--once")
        assert command_succeeded(result), result.output
        assert "state=stopped" in result.stdout
        assert "rest_cycles=1" in result.stdout
        assert lake.collector_heartbeat_path.is_file()
        hb = json.loads(lake.collector_heartbeat_path.read_text(encoding="utf-8"))
        assert hb["state"] == "stopped"
        assert hb["rest_cycles_completed"] == 1
        assert not lake.is_lock_held("collector")

        max_res = cli(
            "bronze",
            "stream",
            "--streams-catalog",
            str(catalog_path),
            "--sources",
            "bovada",
            "--max-seconds",
            "0.2",
        )
        assert command_succeeded(max_res), max_res.output
        assert "state=stopped" in max_res.stdout
        assert "rest_cycles=1" in max_res.stdout
        max_hb = json.loads(lake.collector_heartbeat_path.read_text(encoding="utf-8"))
        assert max_hb["state"] == "stopped"
        assert max_hb["rest_cycles_completed"] >= 1
        assert not lake.is_lock_held("collector")
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5.0)


def test_status_surfaces_collector_heartbeat_valid_missing_and_malformed(cli, upstream, lake):
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame())
    assert command_succeeded(cli("bronze", "ingest"))

    missing_res = cli("status")
    assert command_succeeded(missing_res), missing_res.output
    assert any(line.startswith("stream collector:") for line in missing_res.stdout.splitlines())

    now = datetime.now(UTC)
    updated_ts = (now - timedelta(seconds=20)).strftime("%Y-%m-%dT%H:%M:%SZ")
    lake.logs_dir.mkdir(parents=True, exist_ok=True)
    lake.collector_heartbeat_path.write_text(
        json.dumps(
            {
                "pid": 4321,
                "state": "running",
                "started_at_utc": updated_ts,
                "updated_at_utc": updated_ts,
                "sources": ["bovada", "polymarket"],
                "ws_connected": True,
                "last_ws_frame_utc": updated_ts,
                "ws_batches_written": 3,
                "rest_cycles_completed": 5,
                "clv_anchors_fired": 1,
                "bursts_active": 0,
                "clock_jumps_detected": 2,
                "last_error": None,
            }
        ),
        encoding="utf-8",
    )
    valid_res = cli("status")
    assert command_succeeded(valid_res), valid_res.output
    collector_line = next(line for line in valid_res.stdout.splitlines() if line.startswith("stream collector:"))
    assert "state=running" in collector_line
    assert f"updated_at_utc={updated_ts}" in collector_line
    assert "ws_connected=True" in collector_line
    assert "sources=bovada,polymarket" in collector_line
    assert "clock_jumps_detected=2" in collector_line
    assert "last_error=none" in collector_line

    lake.collector_heartbeat_path.write_text("{not-json", encoding="utf-8")
    bad_res = cli("status")
    assert command_succeeded(bad_res), bad_res.output
    assert any(line.startswith("stream collector:") and "unreadable" in line for line in bad_res.stdout.splitlines())


@pytest.mark.slow
@pytest.mark.skipif(os.name != "nt", reason="scheduled job scripts target Windows PowerShell")
def test_scheduled_job_wrapper_and_heartbeat_scripts(tmp_path):
    common = REPO_ROOT / "scripts" / "_job_common.ps1"
    wrapper = REPO_ROOT / "scripts" / "run_scheduled_job.ps1"
    heartbeat = REPO_ROOT / "scripts" / "check_job_heartbeat.ps1"
    installer = REPO_ROOT / "scripts" / "install_tasks.ps1"
    uninstaller = REPO_ROOT / "scripts" / "uninstall_tasks.ps1"

    parse_cmd = "$errors = $null; " + "; ".join(
        f"[void][System.Management.Automation.Language.Parser]::ParseFile('{path}', [ref]$null, [ref]$errors); "
        "if ($errors.Count -gt 0) { exit 1 }"
        for path in (common, wrapper, heartbeat, installer, uninstaller)
    )
    parse_proc = subprocess.run(
        ["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", parse_cmd],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert parse_proc.returncode == 0, parse_proc.stderr

    temp_lake = tmp_path / "lake"
    temp_lake.mkdir()

    standalone_repo = tmp_path / "standalone_checkout"
    standalone_scripts = standalone_repo / "scripts"
    standalone_scripts.mkdir(parents=True)
    for script_file in (common, wrapper, installer):
        (standalone_scripts / script_file.name).write_bytes(script_file.read_bytes())

    clean_env = {key: value for key, value in os.environ.items() if key != "NFL_LAKE_ROOT"}
    default_root_proc = subprocess.run(
        [
            "powershell.exe",
            "-NoProfile",
            "-NonInteractive",
            "-ExecutionPolicy",
            "Bypass",
            "-File",
            str(standalone_scripts / "run_scheduled_job.ps1"),
            "-JobName",
            "NFLData_BronzeCapture",
            "-InlineScript",
            'Write-Output ("DEFAULT_LAKE=" + $env:NFL_LAKE_ROOT); exit 0',
        ],
        cwd=standalone_repo,
        env=clean_env,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert default_root_proc.returncode == 0, default_root_proc.stderr
    assert f"DEFAULT_LAKE={standalone_repo / 'data'}" in default_root_proc.stdout
    assert (standalone_repo / "data" / "_logs" / "job_status.json").is_file()

    install_missing_venv = subprocess.run(
        [
            "powershell.exe",
            "-NoProfile",
            "-NonInteractive",
            "-ExecutionPolicy",
            "Bypass",
            "-File",
            str(standalone_scripts / "install_tasks.ps1"),
        ],
        cwd=standalone_repo,
        env=clean_env,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert install_missing_venv.returncode != 0
    unwrapped_stderr = "".join(install_missing_venv.stderr.split())
    assert str(standalone_repo / ".venv" / "Scripts" / "python.exe") in unwrapped_stderr
    assert "nfl_data-prod" not in unwrapped_stderr

    ok_proc = subprocess.run(
        [
            "powershell.exe",
            "-NoProfile",
            "-NonInteractive",
            "-ExecutionPolicy",
            "Bypass",
            "-File",
            str(wrapper),
            "-JobName",
            "NFLData_BronzeCapture",
            "-RepoRoot",
            str(REPO_ROOT),
            "-LakeRoot",
            str(temp_lake),
            "-InlineScript",
            'Write-Output ("LAKE=" + $env:NFL_LAKE_ROOT); [Console]::Error.WriteLine("STDERR_OK"); exit 0',
        ],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert ok_proc.returncode == 0, ok_proc.stderr
    assert f"LAKE={temp_lake}" in ok_proc.stdout
    assert "STDERR_OK" in ok_proc.stderr

    status_path = temp_lake / "_logs" / "job_status.json"
    assert status_path.is_file()
    status_data = json.loads(status_path.read_text(encoding="utf-8-sig"))
    capture_entry = status_data["NFLData_BronzeCapture"]
    assert capture_entry["job_name"] == "NFLData_BronzeCapture"
    assert capture_entry["exit_code"] == 0
    assert capture_entry["duration_seconds"] >= 0
    assert capture_entry["checkout_ref"] and capture_entry["checkout_ref"] != "unknown"
    assert (temp_lake / "_logs" / "NFLData_BronzeCapture" / f"{capture_entry['started_at_utc'][:10]}.log").is_file()
    log_contents = (
        temp_lake / "_logs" / "NFLData_BronzeCapture" / f"{capture_entry['started_at_utc'][:10]}.log"
    ).read_text(encoding="utf-8")
    assert "STDERR_OK" in log_contents

    allowed_proc = subprocess.run(
        [
            "powershell.exe",
            "-NoProfile",
            "-NonInteractive",
            "-ExecutionPolicy",
            "Bypass",
            "-File",
            str(wrapper),
            "-JobName",
            "NFLData_DailyBackfillAndSync",
            "-RepoRoot",
            str(REPO_ROOT),
            "-LakeRoot",
            str(temp_lake),
            "-AllowedExitCodes",
            "0,3",
            "-InlineScript",
            "exit 3",
        ],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert allowed_proc.returncode == 0, allowed_proc.stderr

    fail_proc = subprocess.run(
        [
            "powershell.exe",
            "-NoProfile",
            "-NonInteractive",
            "-ExecutionPolicy",
            "Bypass",
            "-File",
            str(wrapper),
            "-JobName",
            "NFLData_BronzeCapture",
            "-RepoRoot",
            str(REPO_ROOT),
            "-LakeRoot",
            str(temp_lake),
            "-InlineScript",
            "exit 2",
        ],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert fail_proc.returncode == 2
    assert "ALERT:" in fail_proc.stderr
    status_after_fail = json.loads(status_path.read_text(encoding="utf-8-sig"))
    assert status_after_fail["NFLData_BronzeCapture"]["exit_code"] == 2
    assert status_after_fail["NFLData_BronzeCapture"]["last_success_at_utc"] == capture_entry["finished_at_utc"]

    heartbeat_path = temp_lake / "_logs" / "collector_heartbeat.json"
    now = datetime.now(UTC)
    fresh_collector = (now - timedelta(minutes=2)).strftime("%Y-%m-%dT%H:%M:%SZ")
    fresh_compact = (now - timedelta(minutes=20)).strftime("%Y-%m-%dT%H:%M:%SZ")
    fresh_daily = (now - timedelta(hours=2)).strftime("%Y-%m-%dT%H:%M:%SZ")
    stale_collector = (now - timedelta(minutes=10)).strftime("%Y-%m-%dT%H:%M:%SZ")
    stale_daily = (now - timedelta(hours=28)).strftime("%Y-%m-%dT%H:%M:%SZ")

    missing_intake_status = {
        "NFLData_BronzeCompact": {"finished_at_utc": fresh_compact, "exit_code": 0},
        "NFLData_DailyBackfillAndSync": {"finished_at_utc": fresh_daily, "exit_code": 0},
    }
    status_path.write_text(json.dumps(missing_intake_status), encoding="utf-8")
    heartbeat_path.write_text(
        json.dumps({"state": "running", "updated_at_utc": fresh_collector, "last_error": None}),
        encoding="utf-8",
    )
    hb_missing_intake = subprocess.run(
        [
            "powershell.exe",
            "-NoProfile",
            "-NonInteractive",
            "-ExecutionPolicy",
            "Bypass",
            "-File",
            str(heartbeat),
            "-RepoRoot",
            str(REPO_ROOT),
            "-LakeRoot",
            str(temp_lake),
            "-ActiveGameWindow",
        ],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert hb_missing_intake.returncode == 1
    assert "ALERT:" in hb_missing_intake.stderr
    assert "NFLData_InjuryTrajectory" in hb_missing_intake.stderr

    hb_opt_out = subprocess.run(
        [
            "powershell.exe",
            "-NoProfile",
            "-NonInteractive",
            "-ExecutionPolicy",
            "Bypass",
            "-File",
            str(heartbeat),
            "-RepoRoot",
            str(REPO_ROOT),
            "-LakeRoot",
            str(temp_lake),
            "-ActiveGameWindow",
            "-AllowMissingIntakeJobs",
        ],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert hb_opt_out.returncode == 0, hb_opt_out.stderr

    all_five_status = {
        **missing_intake_status,
        "NFLData_InjuryTrajectory": {"finished_at_utc": fresh_daily, "exit_code": 0},
        "NFLData_GamedayInactives": {"finished_at_utc": fresh_daily, "exit_code": 0},
        "NFLData_NwsWeather": {"finished_at_utc": fresh_daily, "exit_code": 0},
    }
    status_path.write_text(json.dumps(all_five_status), encoding="utf-8")
    hb_ok = subprocess.run(
        [
            "powershell.exe",
            "-NoProfile",
            "-NonInteractive",
            "-ExecutionPolicy",
            "Bypass",
            "-File",
            str(heartbeat),
            "-RepoRoot",
            str(REPO_ROOT),
            "-LakeRoot",
            str(temp_lake),
            "-ActiveGameWindow",
        ],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert hb_ok.returncode == 0, hb_ok.stderr

    heartbeat_path.write_text(
        json.dumps({"state": "running", "updated_at_utc": stale_collector, "last_error": None}),
        encoding="utf-8",
    )
    hb_off = subprocess.run(
        [
            "powershell.exe",
            "-NoProfile",
            "-NonInteractive",
            "-ExecutionPolicy",
            "Bypass",
            "-File",
            str(heartbeat),
            "-RepoRoot",
            str(REPO_ROOT),
            "-LakeRoot",
            str(temp_lake),
            "-InactiveGameWindow",
        ],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert hb_off.returncode == 0, hb_off.stderr

    hb_stale_cap = subprocess.run(
        [
            "powershell.exe",
            "-NoProfile",
            "-NonInteractive",
            "-ExecutionPolicy",
            "Bypass",
            "-File",
            str(heartbeat),
            "-RepoRoot",
            str(REPO_ROOT),
            "-LakeRoot",
            str(temp_lake),
            "-ActiveGameWindow",
        ],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert hb_stale_cap.returncode != 0
    assert "ALERT:" in hb_stale_cap.stderr
    assert "NFLData_StreamCollector" in hb_stale_cap.stderr

    heartbeat_path.write_text(
        json.dumps({"state": "running", "updated_at_utc": fresh_collector, "last_error": None}),
        encoding="utf-8",
    )
    status_path.write_text(
        json.dumps(
            {
                **all_five_status,
                "NFLData_DailyBackfillAndSync": {"finished_at_utc": stale_daily, "exit_code": 0},
            }
        ),
        encoding="utf-8",
    )
    hb_stale_daily = subprocess.run(
        [
            "powershell.exe",
            "-NoProfile",
            "-NonInteractive",
            "-ExecutionPolicy",
            "Bypass",
            "-File",
            str(heartbeat),
            "-RepoRoot",
            str(REPO_ROOT),
            "-LakeRoot",
            str(temp_lake),
            "-InactiveGameWindow",
        ],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert hb_stale_daily.returncode != 0
    assert "ALERT:" in hb_stale_daily.stderr
    assert "NFLData_DailyBackfillAndSync" in hb_stale_daily.stderr


def test_bronze_intake_cli_validation_and_error_exits(cli, lake):
    assert command_refused(cli("bronze", "intake"), exit_code=2)
    assert command_refused(cli("bronze", "intake", "injuries", "--season", "bad"), exit_code=2)
    assert command_refused(cli("bronze", "intake", "weather", "--teams", ","), exit_code=2)

    assert command_refused(cli("bronze", "intake", "injuries"), exit_code=1)
    assert command_refused(cli("bronze", "intake", "inactives"), exit_code=1)
    assert command_refused(
        cli("bronze", "intake", "weather", "--season", "2026", "--week", "15", "--teams", "BAD"),
        exit_code=1,
    )
    assert not lake.is_lock_held("intake")


def test_verify_deep_allows_retired_nflverse_datasets_and_rejects_corrupt_or_unknown(cli, upstream, lake):
    upstream.put("stats_player", STATS_FILENAME, make_stats_frame())
    assert command_succeeded(cli("bronze", "ingest"))

    retired_clean = lake.clean_file_path("pbp_participation", "pbp_participation_2025.parquet")
    retired_clean.parent.mkdir(parents=True, exist_ok=True)
    retired_df = pl.DataFrame({"nflverse_game_id": ["2025_01_KC_LV"], "play_id": [1]})
    retired_df.write_parquet(retired_clean)
    retired_sha = compute_file_sha256(retired_clean)

    manifest = lake.load_ingest_manifest()
    sample_entry = next(iter(manifest.values()))
    manifest["pbp_participation/pbp_participation_2025.parquet"] = {
        **sample_entry,
        "dataset": "pbp_participation",
        "filename": "pbp_participation_2025.parquet",
        "clean_sha256": retired_sha,
        "set_aside_sha256": None,
        "clean_rows": 1,
        "raw_rows": 1,
        "set_aside_rows": 0,
        "deduped_rows": 0,
        "raw_path": None,
    }
    lake.save_ingest_manifest(manifest)

    assert command_succeeded(cli("verify", "--deep"))

    pl.DataFrame({"nflverse_game_id": ["2025_01_KC_LV"], "play_id": [99]}).write_parquet(retired_clean)
    assert command_refused(cli("verify", "--deep"))

    retired_df.write_parquet(retired_clean)
    assert command_succeeded(cli("verify", "--deep"))

    unknown_clean = lake.clean_file_path("unknown_dataset", "unknown_2025.parquet")
    unknown_clean.parent.mkdir(parents=True, exist_ok=True)
    retired_df.write_parquet(unknown_clean)
    manifest["unknown_dataset/unknown_2025.parquet"] = {
        **manifest["pbp_participation/pbp_participation_2025.parquet"],
        "dataset": "unknown_dataset",
        "filename": "unknown_2025.parquet",
        "clean_sha256": compute_file_sha256(unknown_clean),
    }
    lake.save_ingest_manifest(manifest)
    assert command_refused(cli("verify", "--deep"))


def test_silver_build_nfl_allow_recent_lag_flag(cli):
    assert command_refused(cli("silver", "build", "nfl", "--allow-recent-lag", "--dry-run"), exit_code=1)
    assert command_refused(cli("silver", "build", "nfl", "--unknown-lag-flag"), exit_code=2)


def test_bronze_stream_lock_contention_interactive_vs_watchdog(cli, lake, monkeypatch):
    with lake.acquire_lock("collector"):
        interactive = cli("bronze", "stream", "--once")
        assert command_refused(interactive, exit_code=1)
        assert lake.is_lock_held("collector")

        flagged = cli("bronze", "stream", "--once", "--exit-zero-if-locked")
        assert command_succeeded(flagged), flagged.output
        assert "state=already_running" in flagged.stdout
        assert lake.is_lock_held("collector")

        monkeypatch.setenv("NFL_LAKE_STREAM_WATCHDOG", "1")
        env_watchdog = cli("bronze", "stream", "--once")
        assert command_succeeded(env_watchdog), env_watchdog.output
        assert "state=already_running" in env_watchdog.stdout
        assert lake.is_lock_held("collector")

    lake.lock_path("collector").write_text("{}", encoding="utf-8")
    corrupt_lock = cli("bronze", "stream", "--once", "--exit-zero-if-locked")
    assert command_refused(corrupt_lock, exit_code=1)
    lake.lock_path("collector").unlink()

    with lake.acquire_lock("nflverse"):
        non_collector = cli("bronze", "ingest")
        assert command_refused(non_collector, exit_code=1)
