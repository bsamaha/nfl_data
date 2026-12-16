"""Offline PowerShell verification tests for scheduled job wrapper and heartbeat monitoring."""

from __future__ import annotations

import base64
import ctypes
import json
import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

from nfl_lake.platform.store import LakeStore, LakeWriterMismatch

REPO_ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = REPO_ROOT / "scripts"
PS_BASE = ["powershell.exe", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass"]

pytestmark = pytest.mark.skipif(os.name != "nt", reason="scheduled job scripts target Windows PowerShell")


def _encode_ps(script: str) -> str:
    return base64.b64encode(script.encode("utf-16-le")).decode("ascii")


def _parse_status_lines(stdout: str) -> dict[str, str]:
    statuses: dict[str, str] = {}
    for line in stdout.splitlines():
        if line.startswith("STATUS:"):
            parts = line.split()
            if len(parts) >= 2:
                statuses[parts[1]] = line
    return statuses


def _run_heartbeat(lake_dir: Path, as_of_utc: str, *extra_args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [
            *PS_BASE,
            "-File",
            str(SCRIPTS_DIR / "check_job_heartbeat.ps1"),
            "-RepoRoot",
            str(REPO_ROOT),
            "-LakeRoot",
            str(lake_dir),
            "-AsOfUtc",
            as_of_utc,
            *extra_args,
        ],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )


@pytest.mark.slow
def test_scheduled_job_suppresses_clixml_progress_noise(tmp_path):
    lake_dir = tmp_path / "lake"
    lake_dir.mkdir()
    wrapper = SCRIPTS_DIR / "run_scheduled_job.ps1"

    inline_proc = subprocess.run(
        [
            *PS_BASE,
            "-File",
            str(wrapper),
            "-JobName",
            "NFLData_StreamCollector",
            "-RepoRoot",
            str(REPO_ROOT),
            "-LakeRoot",
            str(lake_dir),
            "-InlineScript",
            'Write-Progress -Activity "Poll" -Status "Running" -PercentComplete 50; Write-Output "DONE_INLINE"; exit 0',
        ],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert inline_proc.returncode == 0, inline_proc.stderr
    assert "DONE_INLINE" in inline_proc.stdout
    assert "CLIXML" not in inline_proc.stderr
    assert re.search(r'S="progress"', inline_proc.stderr) is None

    raw_encoded = _encode_ps(
        'Write-Progress -Activity "Poll" -Status "Busy" -PercentComplete 25; '
        '[Console]::Error.WriteLine("REAL_STDERR_LINE"); '
        'Write-Output "DONE_ENCODED"; '
        "exit 0"
    )
    encoded_proc = subprocess.run(
        [
            *PS_BASE,
            "-File",
            str(wrapper),
            "-JobName",
            "NFLData_BronzeCompact",
            "-RepoRoot",
            str(REPO_ROOT),
            "-LakeRoot",
            str(lake_dir),
            "-EncodedScript",
            raw_encoded,
        ],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert encoded_proc.returncode == 0, encoded_proc.stderr
    assert "DONE_ENCODED" in encoded_proc.stdout
    assert "REAL_STDERR_LINE" in encoded_proc.stderr
    assert "CLIXML" not in encoded_proc.stderr
    assert re.search(r'S="progress"', encoded_proc.stderr) is None

    status_data = json.loads((lake_dir / "_logs" / "job_status.json").read_text(encoding="utf-8-sig"))
    compact_log = Path(status_data["NFLData_BronzeCompact"]["log_path"]).read_text(encoding="utf-8")
    assert "REAL_STDERR_LINE" in compact_log
    assert "CLIXML" not in compact_log
    assert re.search(r'S="progress"', compact_log) is None


@pytest.mark.slow
def test_job_common_clixml_filter_and_silent_progress_prefix():
    common = SCRIPTS_DIR / "_job_common.ps1"
    ps_script = f"""
. '{common}'
$sample = @(
    'PLAIN_BEFORE',
    '#< CLIXML',
    '<Objs Version="1.1.0.1" xmlns="http://schemas.microsoft.com/powershell/2004/04"><Obj S="progress" RefId="0"><MS><S N="T">Completed</S></MS></Obj></Objs>',
    '#< CLIXML',
    '<Objs Version="1.1.0.1" xmlns="http://schemas.microsoft.com/powershell/2004/04"><Obj S="progress" RefId="0"><MS><S N="T">Completed</S></MS></Obj><S S="Error">REAL_ERR_MSG_x000D__x000A_</S></Objs>'
) -join "`n"
$cleaned = Remove-ClixmlNoise -Text $sample
Write-Output $cleaned

$prefixedOnce = Add-SilentProgressPreference -ScriptText 'Write-Output "ok"'
$prefixedTwice = Add-SilentProgressPreference -ScriptText $prefixedOnce
$count = ([regex]::Matches($prefixedTwice, 'SilentlyContinue')).Count
Write-Output "SILENT_COUNT=$count"
"""
    proc = subprocess.run(
        [*PS_BASE, "-Command", ps_script],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert proc.returncode == 0, proc.stderr
    assert "PLAIN_BEFORE" in proc.stdout
    assert "REAL_ERR_MSG" in proc.stdout
    assert "CLIXML" not in proc.stdout
    assert 'S="progress"' not in proc.stdout
    assert "SILENT_COUNT=1" in proc.stdout


@pytest.mark.slow
def test_heartbeat_monitors_all_three_jobs_and_fails_immediately_on_errors(tmp_path):
    lake_dir = tmp_path / "lake"
    logs_dir = lake_dir / "_logs"
    logs_dir.mkdir(parents=True)
    status_path = logs_dir / "job_status.json"
    heartbeat_path = logs_dir / "collector_heartbeat.json"
    as_of = "2026-10-18T18:00:00Z"

    healthy_status = {
        "NFLData_BronzeCompact": {
            "finished_at_utc": "2026-10-18T17:30:00Z",
            "last_success_at_utc": "2026-10-18T17:30:00Z",
            "exit_code": 0,
            "succeeded": True,
        },
        "NFLData_DailyBackfillAndSync": {
            "finished_at_utc": "2026-10-18T16:00:00Z",
            "last_success_at_utc": "2026-10-18T16:00:00Z",
            "exit_code": 0,
            "succeeded": True,
        },
        "NFLData_InjuryTrajectory": {
            "finished_at_utc": "2026-10-16T22:00:00Z",
            "last_success_at_utc": "2026-10-16T22:00:00Z",
            "exit_code": 0,
            "succeeded": True,
        },
        "NFLData_GamedayInactives": {
            "finished_at_utc": "2026-10-18T16:30:00Z",
            "last_success_at_utc": "2026-10-18T16:30:00Z",
            "exit_code": 0,
            "succeeded": True,
        },
        "NFLData_NwsWeather": {
            "finished_at_utc": "2026-10-18T15:30:00Z",
            "last_success_at_utc": "2026-10-18T15:30:00Z",
            "exit_code": 0,
            "succeeded": True,
        },
    }
    healthy_heartbeat = {
        "pid": 4321,
        "state": "running",
        "started_at_utc": "2026-10-18T14:00:00Z",
        "updated_at_utc": "2026-10-18T17:58:00Z",
        "sources": ["bovada"],
        "ws_connected": False,
        "last_error": None,
    }
    status_path.write_text(json.dumps(healthy_status), encoding="utf-8")
    heartbeat_path.write_text(json.dumps(healthy_heartbeat), encoding="utf-8")

    healthy_proc = _run_heartbeat(lake_dir, as_of, "-ActiveGameWindow")
    assert healthy_proc.returncode == 0, healthy_proc.stderr
    healthy_statuses = _parse_status_lines(healthy_proc.stdout)
    assert set(healthy_statuses) == {
        "NFLData_StreamCollector",
        "NFLData_BronzeCompact",
        "NFLData_DailyBackfillAndSync",
        "NFLData_InjuryTrajectory",
        "NFLData_GamedayInactives",
        "NFLData_NwsWeather",
    }
    assert all("state=healthy" in line for line in healthy_statuses.values())

    missing_intake_status = {
        k: v
        for k, v in healthy_status.items()
        if k not in {"NFLData_InjuryTrajectory", "NFLData_GamedayInactives", "NFLData_NwsWeather"}
    }
    status_path.write_text(json.dumps(missing_intake_status), encoding="utf-8")
    missing_intake_proc = _run_heartbeat(lake_dir, as_of, "-ActiveGameWindow")
    assert missing_intake_proc.returncode == 1
    assert "NFLData_InjuryTrajectory" in missing_intake_proc.stderr
    assert "NFLData_GamedayInactives" in missing_intake_proc.stderr
    assert "NFLData_NwsWeather" in missing_intake_proc.stderr
    missing_intake_lines = _parse_status_lines(missing_intake_proc.stdout)
    assert all(
        "state=missing" in missing_intake_lines[k]
        for k in ("NFLData_InjuryTrajectory", "NFLData_GamedayInactives", "NFLData_NwsWeather")
    )

    intake_fail_status = dict(healthy_status)
    intake_fail_status["NFLData_NwsWeather"] = {
        "finished_at_utc": "2026-10-18T17:45:00Z",
        "last_success_at_utc": "2026-10-18T15:30:00Z",
        "exit_code": 1,
        "succeeded": False,
    }
    status_path.write_text(json.dumps(intake_fail_status), encoding="utf-8")
    intake_fail_proc = _run_heartbeat(lake_dir, as_of, "-ActiveGameWindow")
    assert intake_fail_proc.returncode == 1
    assert "NFLData_NwsWeather" in intake_fail_proc.stderr
    assert "state=failed" in _parse_status_lines(intake_fail_proc.stdout)["NFLData_NwsWeather"]

    status_path.write_text(json.dumps(healthy_status), encoding="utf-8")

    recent_fail_payload = dict(healthy_status)
    recent_fail_payload["NFLData_DailyBackfillAndSync"] = {
        "finished_at_utc": "2026-10-18T17:55:00Z",
        "last_success_at_utc": "2026-10-18T16:00:00Z",
        "exit_code": 1,
        "succeeded": False,
    }
    status_path.write_text(json.dumps(recent_fail_payload), encoding="utf-8")
    recent_fail_proc = _run_heartbeat(lake_dir, as_of, "-ActiveGameWindow")
    assert recent_fail_proc.returncode == 1
    assert "ALERT:" in recent_fail_proc.stderr
    assert "NFLData_DailyBackfillAndSync" in recent_fail_proc.stderr
    assert "state=failed" in _parse_status_lines(recent_fail_proc.stdout)["NFLData_DailyBackfillAndSync"]

    missing_compact_payload = {k: v for k, v in healthy_status.items() if k != "NFLData_BronzeCompact"}
    status_path.write_text(json.dumps(missing_compact_payload), encoding="utf-8")
    missing_compact_proc = _run_heartbeat(lake_dir, as_of, "-ActiveGameWindow")
    assert missing_compact_proc.returncode == 1
    assert "NFLData_BronzeCompact" in missing_compact_proc.stderr
    assert "state=missing" in _parse_status_lines(missing_compact_proc.stdout)["NFLData_BronzeCompact"]

    stale_compact_payload = dict(healthy_status)
    stale_compact_payload["NFLData_BronzeCompact"] = {
        "finished_at_utc": "2026-10-18T16:20:00Z",
        "last_success_at_utc": "2026-10-18T16:20:00Z",
        "exit_code": 0,
        "succeeded": True,
    }
    status_path.write_text(json.dumps(stale_compact_payload), encoding="utf-8")
    stale_compact_proc = _run_heartbeat(lake_dir, as_of, "-ActiveGameWindow")
    assert stale_compact_proc.returncode == 1
    assert "NFLData_BronzeCompact" in stale_compact_proc.stderr
    assert "state=stale" in _parse_status_lines(stale_compact_proc.stdout)["NFLData_BronzeCompact"]

    status_path.write_text(json.dumps(healthy_status), encoding="utf-8")
    stale_hb = dict(healthy_heartbeat, updated_at_utc="2026-10-18T17:54:00Z")
    heartbeat_path.write_text(json.dumps(stale_hb), encoding="utf-8")
    stale_hb_proc = _run_heartbeat(lake_dir, as_of, "-ActiveGameWindow")
    assert stale_hb_proc.returncode == 1
    assert "NFLData_StreamCollector" in stale_hb_proc.stderr
    assert "state=stale" in _parse_status_lines(stale_hb_proc.stdout)["NFLData_StreamCollector"]

    error_hb = dict(healthy_heartbeat, state="error", last_error="boom")
    heartbeat_path.write_text(json.dumps(error_hb), encoding="utf-8")
    for window_flag in ("-ActiveGameWindow", "-InactiveGameWindow"):
        err_proc = _run_heartbeat(lake_dir, as_of, window_flag)
        assert err_proc.returncode == 1
        assert "NFLData_StreamCollector" in err_proc.stderr
        assert "state=failed" in _parse_status_lines(err_proc.stdout)["NFLData_StreamCollector"]

    heartbeat_path.write_text(json.dumps(healthy_heartbeat), encoding="utf-8")
    newer_fail_status = dict(healthy_status)
    newer_fail_status["NFLData_StreamCollector"] = {
        "finished_at_utc": "2026-10-18T17:59:00Z",
        "last_success_at_utc": "2026-10-18T14:00:00Z",
        "exit_code": 2,
        "succeeded": False,
    }
    status_path.write_text(json.dumps(newer_fail_status), encoding="utf-8")
    for window_flag in ("-ActiveGameWindow", "-InactiveGameWindow"):
        newer_fail_proc = _run_heartbeat(lake_dir, as_of, window_flag)
        assert newer_fail_proc.returncode == 1
        assert "NFLData_StreamCollector" in newer_fail_proc.stderr
        assert "state=failed" in _parse_status_lines(newer_fail_proc.stdout)["NFLData_StreamCollector"]

    older_fail_status = dict(healthy_status)
    older_fail_status["NFLData_StreamCollector"] = {
        "finished_at_utc": "2026-10-18T17:40:00Z",
        "last_success_at_utc": "2026-10-18T14:00:00Z",
        "exit_code": 2,
        "succeeded": False,
    }
    status_path.write_text(json.dumps(older_fail_status), encoding="utf-8")
    recovered_proc = _run_heartbeat(lake_dir, as_of, "-ActiveGameWindow")
    assert recovered_proc.returncode == 0, recovered_proc.stderr
    assert "state=healthy" in _parse_status_lines(recovered_proc.stdout)["NFLData_StreamCollector"]

    status_path.write_text(json.dumps(healthy_status), encoding="utf-8")
    off_window_running_proc = _run_heartbeat(lake_dir, as_of, "-InactiveGameWindow")
    assert off_window_running_proc.returncode == 0, off_window_running_proc.stderr
    assert "state=off_window_ok" in _parse_status_lines(off_window_running_proc.stdout)["NFLData_StreamCollector"]

    stopped_hb = dict(healthy_heartbeat, state="stopped")
    heartbeat_path.write_text(json.dumps(stopped_hb), encoding="utf-8")
    off_window_stopped_proc = _run_heartbeat(lake_dir, as_of, "-InactiveGameWindow")
    assert off_window_stopped_proc.returncode == 0, off_window_stopped_proc.stderr
    assert "state=off_window_idle" in _parse_status_lines(off_window_stopped_proc.stdout)["NFLData_StreamCollector"]

    heartbeat_path.unlink()
    missing_active_proc = _run_heartbeat(lake_dir, as_of, "-ActiveGameWindow")
    assert missing_active_proc.returncode == 1
    assert "NFLData_StreamCollector" in missing_active_proc.stderr
    assert "state=missing" in _parse_status_lines(missing_active_proc.stdout)["NFLData_StreamCollector"]

    off_window_absent_proc = _run_heartbeat(lake_dir, as_of, "-InactiveGameWindow")
    assert off_window_absent_proc.returncode == 0, off_window_absent_proc.stderr
    assert "state=off_window_idle" in _parse_status_lines(off_window_absent_proc.stdout)["NFLData_StreamCollector"]


@pytest.mark.slow
def test_install_and_uninstall_scripts_parse_cleanly_and_register_stream_collector():
    script_names = ("install_tasks.ps1", "uninstall_tasks.ps1", "check_job_heartbeat.ps1", "promote_release.ps1")
    parse_checks = "\n".join(
        [
            f"$errs = $null; $null = [System.Management.Automation.Language.Parser]::ParseFile('{SCRIPTS_DIR / name}', [ref]$null, [ref]$errs); "
            f"if ($errs.Count -gt 0) {{ throw '{name} parse error: ' + ($errs[0].Message) }}"
            for name in script_names
        ]
    )
    parse_proc = subprocess.run(
        [*PS_BASE, "-Command", parse_checks],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert parse_proc.returncode == 0, parse_proc.stderr

    install_text = (SCRIPTS_DIR / "install_tasks.ps1").read_text(encoding="utf-8")
    assert re.search(r'Register-NflTask\s+-TaskName\s+"NFLData_StreamCollector"', install_text)
    assert re.search(r'Register-NflTask\s+-TaskName\s+"NFLData_BronzeCapture"', install_text) is None
    assert re.search(r'Unregister-ScheduledTask\s+-TaskName\s+"NFLData_BronzeCapture"', install_text)
    assert re.search(r"New-ScheduledTaskTrigger\s+-AtLogOn", install_text)
    assert re.search(r"-RepetitionInterval\s+\(New-TimeSpan\s+-Minutes\s+15\)", install_text)
    assert re.search(r"MultipleInstances\s*=\s*\"IgnoreNew\"", install_text)
    assert re.search(r"-TimeLimit\s+\(\[TimeSpan\]::Zero\)", install_text)
    assert re.search(r"-RestartCount\s+999", install_text)
    assert re.search(r"-RestartInterval\s+\(New-TimeSpan\s+-Minutes\s+1\)", install_text)
    assert re.search(r"-m\s+nfl_lake\s+bronze\s+stream", install_text)
    for kept_task in (
        "NFLData_BronzeCompact",
        "NFLData_DailyBackfillAndSync",
        "NFLData_InjuryTrajectory",
        "NFLData_GamedayInactives",
        "NFLData_NwsWeather",
        "NFLData_JobHeartbeat",
    ):
        assert kept_task in install_text
    assert re.search(r"-m\s+nfl_lake\s+bronze\s+intake\s+injuries", install_text)
    assert re.search(r"-m\s+nfl_lake\s+bronze\s+intake\s+inactives", install_text)
    assert re.search(r"-m\s+nfl_lake\s+bronze\s+intake\s+weather", install_text)

    promote_text = (SCRIPTS_DIR / "promote_release.ps1").read_text(encoding="utf-8")
    assert "NFLData_StreamCollector" in promote_text
    assert "Stop-ScheduledTask" in promote_text
    assert "Start-ScheduledTask" in promote_text
    assert "IncludeBronzeMarkets" in promote_text

    uninstall_text = (SCRIPTS_DIR / "uninstall_tasks.ps1").read_text(encoding="utf-8")
    for removed_task in (
        "NFLData_StreamCollector",
        "NFLData_BronzeCapture",
        "NFLData_BronzeCompact",
        "NFLData_DailyBackfillAndSync",
        "NFLData_InjuryTrajectory",
        "NFLData_GamedayInactives",
        "NFLData_NwsWeather",
        "NFLData_JobHeartbeat",
    ):
        assert removed_task in uninstall_text


@pytest.mark.slow
def test_writer_marker_written_when_jobs_are_installed_lets_only_that_checkout_take_a_lock(tmp_path):
    lake = LakeStore(tmp_path / "lake")

    def write_marker_for(checkout: Path) -> None:
        write_marker = (
            f". '{SCRIPTS_DIR / '_job_common.ps1'}'; "
            f"Write-LakeWriterMarker -LakeRoot '{lake.root_dir}' -CheckoutRoot '{checkout}'"
        )
        subprocess.run([*PS_BASE, "-Command", write_marker], cwd=REPO_ROOT, check=True, timeout=60)

    write_marker_for(tmp_path / "another_checkout")
    with pytest.raises(LakeWriterMismatch):
        lake.acquire_lock()
    assert not lake.locks_dir.exists()

    write_marker_for(REPO_ROOT)
    with lake.acquire_lock():
        assert lake.lock_path().exists()


def _environment_without_git_variables() -> dict[str, str]:
    """A commit hook exports GIT_DIR and GIT_INDEX_FILE, which would point these commands at the real repo."""
    return {name: value for name, value in os.environ.items() if not name.startswith("GIT_")}


def _git(folder: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-c", "user.name=test", "-c", "user.email=test@example.invalid", "-C", str(folder), *args],
        capture_output=True,
        text=True,
        check=True,
        env=_environment_without_git_variables(),
    ).stdout.strip()


def _repo_with_release_one_commit_behind_master(tmp_path: Path) -> tuple[Path, Path, str, str]:
    repo, release = tmp_path / "repo", tmp_path / "release"
    repo.mkdir()
    _git(repo, "init", "--quiet", "--initial-branch=master")
    (repo / "version.txt").write_text("first\n", encoding="utf-8")
    _git(repo, "add", "version.txt")
    _git(repo, "commit", "--quiet", "-m", "first")
    first_commit = _git(repo, "rev-parse", "HEAD")
    _git(repo, "worktree", "add", "--quiet", str(release), "-b", "release")
    (repo / "version.txt").write_text("second\n", encoding="utf-8")
    _git(repo, "commit", "--quiet", "-am", "second")
    return repo, release, first_commit, _git(repo, "rev-parse", "HEAD")


def _run_promote(
    tmp_path: Path, repo: Path, checks: list[str], after_promote: str = "exit 0", git_dir: Path | None = None
) -> subprocess.CompletedProcess[str]:
    environment = _environment_without_git_variables()
    if git_dir is not None:
        environment["GIT_DIR"] = str(git_dir)
    checks_file = tmp_path / "checks.txt"
    checks_file.write_text("\n".join(checks) + "\n", encoding="utf-8")
    return subprocess.run(
        [
            *PS_BASE,
            "-File",
            str(SCRIPTS_DIR / "promote_release.ps1"),
            "-RepoRoot",
            str(repo),
            "-LakeRoot",
            str(tmp_path / "lake"),
            "-ScratchRoot",
            str(tmp_path / "scratch"),
            "-ChecksFile",
            str(checks_file),
            "-AfterPromote",
            after_promote,
            "-TaskNamePattern",
            "NoScheduledTaskHasThisName_*",
        ],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
        timeout=180,
        env=environment,
    )


@pytest.mark.slow
def test_promote_moves_release_to_master_when_every_check_passes(tmp_path):
    repo, release, _, master_commit = _repo_with_release_one_commit_behind_master(tmp_path)

    promoted = _run_promote(tmp_path, repo, ["exit 0"])

    assert promoted.returncode == 0, promoted.stdout + promoted.stderr
    assert _git(release, "rev-parse", "HEAD") == master_commit
    assert (release / "version.txt").read_text(encoding="utf-8") == "second\n"
    assert len((tmp_path / "lake" / "_logs" / "promotions.log").read_text(encoding="utf-8").splitlines()) == 1

    nothing_left = _run_promote(tmp_path, repo, ["exit 1"])
    assert nothing_left.returncode == 0, nothing_left.stdout + nothing_left.stderr


@pytest.mark.slow
def test_promote_leaves_release_alone_when_a_check_fails(tmp_path):
    repo, release, first_commit, _ = _repo_with_release_one_commit_behind_master(tmp_path)
    ran_after_the_failure = tmp_path / "ran_after_the_failure.txt"

    refused = _run_promote(
        tmp_path, repo, ["exit 0", "exit 7", f"Set-Content -LiteralPath '{ran_after_the_failure}' -Value ran"]
    )

    assert refused.returncode == 1
    assert _git(release, "rev-parse", "HEAD") == first_commit
    assert (release / "version.txt").read_text(encoding="utf-8") == "first\n"
    assert not ran_after_the_failure.exists()


@pytest.mark.slow
def test_promote_ships_the_commit_it_checked_when_master_moves_during_the_run(tmp_path):
    repo, release, _, checked_commit = _repo_with_release_one_commit_behind_master(tmp_path)
    merge_during_the_run = (
        f"git -c user.name=test -c user.email=test@example.invalid -C '{repo}' "
        "commit --quiet --allow-empty -m later; exit $LASTEXITCODE"
    )

    promoted = _run_promote(tmp_path, repo, [merge_during_the_run])

    assert promoted.returncode == 0, promoted.stdout + promoted.stderr
    assert _git(repo, "rev-parse", "master") != checked_commit
    assert _git(release, "rev-parse", "HEAD") == checked_commit


@pytest.mark.slow
def test_promote_checks_write_to_a_scratch_copy_of_the_lake(tmp_path):
    repo, _, _, _ = _repo_with_release_one_commit_behind_master(tmp_path)
    live_table = tmp_path / "lake" / "silver" / "table.txt"
    live_table.parent.mkdir(parents=True)
    live_table.write_text("live\n", encoding="utf-8")
    (tmp_path / "lake" / "_writer.json").write_text('{"checkout": "the release checkout"}', encoding="utf-8")
    overwrite_the_table = (
        "$table = Join-Path $env:NFL_LAKE_ROOT 'silver/table.txt'; "
        "if ((Get-Content -LiteralPath $table) -ne 'live') { exit 4 }; "
        "if (Test-Path -LiteralPath (Join-Path $env:NFL_LAKE_ROOT '_writer.json')) { exit 5 }; "
        "Set-Content -LiteralPath $table -Value overwritten"
    )

    promoted = _run_promote(tmp_path, repo, [overwrite_the_table])

    assert promoted.returncode == 0, promoted.stdout + promoted.stderr
    assert live_table.read_text(encoding="utf-8") == "live\n"


@pytest.mark.slow
def test_promote_puts_release_back_when_its_environment_cannot_be_rebuilt(tmp_path):
    repo, release, first_commit, _ = _repo_with_release_one_commit_behind_master(tmp_path)

    refused = _run_promote(tmp_path, repo, ["exit 0"], after_promote="exit 5")

    assert refused.returncode == 1
    assert _git(release, "rev-parse", "HEAD") == first_commit
    assert (release / "version.txt").read_text(encoding="utf-8") == "first\n"


@pytest.mark.slow
def test_promote_works_on_its_own_repo_when_the_environment_names_another(tmp_path):
    repo, release, _, master_commit = _repo_with_release_one_commit_behind_master(tmp_path)
    other_repo = tmp_path / "other_repo"
    other_repo.mkdir()
    _git(other_repo, "init", "--quiet", "--initial-branch=master")
    _git(other_repo, "commit", "--quiet", "--allow-empty", "-m", "only")
    other_refs_before = _git(other_repo, "for-each-ref")

    promoted = _run_promote(tmp_path, repo, ["exit 0"], git_dir=other_repo / ".git")

    assert promoted.returncode == 0, promoted.stdout + promoted.stderr
    assert _git(release, "rev-parse", "HEAD") == master_commit
    assert _git(other_repo, "for-each-ref") == other_refs_before
    assert len(_git(other_repo, "worktree", "list").splitlines()) == 1


@pytest.mark.slow
def test_promote_copies_bronze_markets_only_when_include_bronze_markets_is_set(tmp_path):
    repo, release, _, master_commit = _repo_with_release_one_commit_behind_master(tmp_path)
    market_marker = tmp_path / "lake" / "bronze" / "markets" / "bundles" / "sample.txt"
    market_marker.parent.mkdir(parents=True)
    market_marker.write_text("bundle\n", encoding="utf-8")

    check_without = (
        "if (Test-Path -LiteralPath (Join-Path $env:NFL_LAKE_ROOT 'bronze/markets/bundles/sample.txt')) { exit 6 }"
    )
    res_without = _run_promote(tmp_path, repo, [check_without])
    assert res_without.returncode == 0, res_without.stdout + res_without.stderr
    assert _git(release, "rev-parse", "HEAD") == master_commit

    (repo / "version.txt").write_text("third\n", encoding="utf-8")
    _git(repo, "commit", "--quiet", "-am", "third")
    third_commit = _git(repo, "rev-parse", "HEAD")

    checks_file = tmp_path / "checks_with_markets.txt"
    checks_file.write_text(
        "if (-not (Test-Path -LiteralPath (Join-Path $env:NFL_LAKE_ROOT 'bronze/markets/bundles/sample.txt'))) { exit 7 }\n",
        encoding="utf-8",
    )
    res_with = subprocess.run(
        [
            *PS_BASE,
            "-File",
            str(SCRIPTS_DIR / "promote_release.ps1"),
            "-RepoRoot",
            str(repo),
            "-LakeRoot",
            str(tmp_path / "lake"),
            "-ScratchRoot",
            str(tmp_path / "scratch_with"),
            "-ChecksFile",
            str(checks_file),
            "-AfterPromote",
            "exit 0",
            "-TaskNamePattern",
            "NoScheduledTaskHasThisName_*",
            "-IncludeBronzeMarkets",
        ],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
        timeout=180,
        env=_environment_without_git_variables(),
    )
    assert res_with.returncode == 0, res_with.stdout + res_with.stderr
    assert _git(release, "rev-parse", "HEAD") == third_commit


def test_install_tasks_and_promote_script_contracts():
    install_text = (SCRIPTS_DIR / "install_tasks.ps1").read_text(encoding="utf-8")
    assert re.search(
        r"NFLData_InjuryTrajectory.*?Wednesday,Thursday,Friday,Saturday",
        install_text,
        re.DOTALL,
    )
    inactives_block = install_text[install_text.index("$InactivesTriggers") : install_text.index("NFLData_NwsWeather")]
    for day in ("Sunday", "Thursday", "Saturday", "Monday"):
        assert re.search(rf"\b{day}\b", inactives_block)
    weather_block = install_text[install_text.index("$WeatherTriggers") : install_text.index("NFLData_JobHeartbeat")]
    for day in ("Sunday", "Thursday", "Saturday", "Monday"):
        assert re.search(rf"\b{day}\b", weather_block)

    promote_text = (SCRIPTS_DIR / "promote_release.ps1").read_text(encoding="utf-8")
    assert re.search(r"silver\s+build\s+markets", promote_text)
    assert re.search(r"gold\s+build\s+market-signals", promote_text)


@pytest.mark.slow
def test_promote_propagates_invoke_in_folder_failure_and_copies_market_diffs(tmp_path):
    repo, release, first_commit, _ = _repo_with_release_one_commit_behind_master(tmp_path)
    market_marker = tmp_path / "lake" / "bronze" / "markets" / "bundles" / "sample.txt"
    market_marker.parent.mkdir(parents=True)
    market_marker.write_text("bundle\n", encoding="utf-8")

    (repo / "catalog").mkdir(parents=True, exist_ok=True)
    (repo / "catalog" / "streams.yml").write_text("sources: {}\n", encoding="utf-8")
    _git(repo, "add", "catalog/streams.yml")
    _git(repo, "commit", "--quiet", "-m", "touch streams catalog")
    candidate_commit = _git(repo, "rev-parse", "HEAD")

    market_check = "if (-not (Test-Path -LiteralPath (Join-Path $env:NFL_LAKE_ROOT 'bronze/markets/bundles/sample.txt'))) { exit 7 }"
    promoted = _run_promote(tmp_path, repo, [market_check])
    assert promoted.returncode == 0, promoted.stdout + promoted.stderr
    assert _git(release, "rev-parse", "HEAD") == candidate_commit

    (repo / "version.txt").write_text("fourth\n", encoding="utf-8")
    _git(repo, "commit", "--quiet", "-am", "fourth")
    refused = _run_promote(tmp_path, repo, ["exit 0"], after_promote="cmd /c exit 7; Write-Output 'masked'")
    assert refused.returncode == 1
    assert _git(release, "rev-parse", "HEAD") == candidate_commit
    assert _git(release, "rev-parse", "HEAD") != first_commit


@pytest.mark.slow
def test_scheduled_job_streams_output_live_before_exit(tmp_path):
    lake_dir = tmp_path / "lake"
    lake_dir.mkdir()
    sentinel = tmp_path / "release_child.txt"
    wrapper = SCRIPTS_DIR / "run_scheduled_job.ps1"
    inline_cmd = (
        'Write-Output "STREAM_FIRST_LINE"; '
        f"while (-not (Test-Path -LiteralPath '{sentinel}')) {{ Start-Sleep -Milliseconds 100 }}; "
        'Write-Output "STREAM_SECOND_LINE"; '
        "exit 0"
    )
    proc = subprocess.Popen(
        [
            *PS_BASE,
            "-File",
            str(wrapper),
            "-JobName",
            "NFLData_BronzeCompact",
            "-RepoRoot",
            str(REPO_ROOT),
            "-LakeRoot",
            str(lake_dir),
            "-InlineScript",
            inline_cmd,
        ],
        cwd=REPO_ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    assert proc.stdout is not None
    try:
        seen_first = False
        while True:
            line = proc.stdout.readline()
            if not line:
                break
            if "STREAM_FIRST_LINE" in line:
                seen_first = True
                assert proc.poll() is None
                sentinel.write_text("go\n", encoding="utf-8")
                break
        rest_stdout, rest_stderr = proc.communicate(timeout=30)
        assert seen_first
        assert "STREAM_SECOND_LINE" in rest_stdout
        assert proc.returncode == 0, rest_stderr
    finally:
        sentinel.write_text("go\n", encoding="utf-8")
        if proc.poll() is None:
            proc.kill()


@pytest.mark.slow
def test_promote_non_elevated_skips_task_cmdlets_and_warns_once(tmp_path):
    if ctypes.windll.shell32.IsUserAnAdmin():
        pytest.skip("requires non-elevated process")
    repo, release, _, master_commit = _repo_with_release_one_commit_behind_master(tmp_path)
    checks_file = tmp_path / "checks.txt"
    checks_file.write_text("exit 0\n", encoding="utf-8")
    calls_log = tmp_path / "task_calls.log"
    promote_script = SCRIPTS_DIR / "promote_release.ps1"
    ps_script = f"""
$ErrorActionPreference = 'Continue'
$logPath = '{calls_log}'
foreach ($fn in @('Get-ScheduledTask', 'Disable-ScheduledTask', 'Stop-ScheduledTask', 'Enable-ScheduledTask', 'Start-ScheduledTask')) {{
    Set-Item -Path "function:global:$fn" -Value ({{ Add-Content -LiteralPath $logPath -Value $MyInvocation.MyCommand.Name }}.GetNewClosure())
}}
& '{promote_script}' `
    -RepoRoot '{repo}' `
    -LakeRoot '{tmp_path / "lake"}' `
    -ScratchRoot '{tmp_path / "scratch"}' `
    -ChecksFile '{checks_file}' `
    -AfterPromote 'exit 0' `
    -TaskNamePattern 'NFLData_*'
exit $LASTEXITCODE
"""
    proc = subprocess.run(
        [*PS_BASE, "-Command", ps_script],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
        timeout=180,
        env=_environment_without_git_variables(),
    )
    combined = proc.stdout + "\n" + proc.stderr
    assert proc.returncode == 0, combined
    assert not calls_log.exists()
    warning_lines = [line for line in combined.splitlines() if line.startswith("WARNING:")]
    assert len(warning_lines) == 1, combined
    normalized_output = " ".join(combined.split())
    assert "NFLData_*" in normalized_output
    assert "NFLData_StreamCollector" in normalized_output
    assert "CimException" not in combined
    assert re.search(r"Access\s+is\s+denied", combined, re.IGNORECASE) is None
    assert _git(release, "rev-parse", "HEAD") == master_commit


@pytest.mark.slow
def test_scheduled_job_stream_collector_watchdog_handles_active_and_non_collector_locks(tmp_path):
    lake_dir = tmp_path / "lake"
    lake = LakeStore(lake_dir)
    wrapper = SCRIPTS_DIR / "run_scheduled_job.ps1"
    heartbeat_payload = {
        "pid": os.getpid(),
        "state": "running",
        "started_at_utc": "2026-12-16T10:00:00Z",
        "updated_at_utc": "2026-12-16T10:01:00Z",
        "sources": ["bovada", "polymarket"],
        "ws_connected": True,
        "last_error": None,
    }
    lake.logs_dir.mkdir(parents=True, exist_ok=True)
    lake.collector_heartbeat_path.write_text(json.dumps(heartbeat_payload), encoding="utf-8")

    env = _environment_without_git_variables()
    env["PYTHONPATH"] = str(REPO_ROOT)

    with lake.acquire_lock("collector"):
        collector_cmd = f'& "{sys.executable}" -m nfl_lake bronze stream --once; exit $LASTEXITCODE'
        watchdog_proc = subprocess.run(
            [
                *PS_BASE,
                "-File",
                str(wrapper),
                "-JobName",
                "NFLData_StreamCollector",
                "-RepoRoot",
                str(REPO_ROOT),
                "-LakeRoot",
                str(lake_dir),
                "-InlineScript",
                collector_cmd,
            ],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            check=False,
            timeout=60,
            env=env,
        )
        assert watchdog_proc.returncode == 0, watchdog_proc.stdout + watchdog_proc.stderr
        assert "state=already_running" in watchdog_proc.stdout
        assert lake.is_lock_held("collector")
        assert json.loads(lake.collector_heartbeat_path.read_text(encoding="utf-8")) == heartbeat_payload

    status_data = json.loads((lake.logs_dir / "job_status.json").read_text(encoding="utf-8-sig"))
    assert status_data["NFLData_StreamCollector"]["exit_code"] == 0
    assert status_data["NFLData_StreamCollector"]["succeeded"] is True

    env_with_watchdog = dict(env)
    env_with_watchdog["NFL_LAKE_STREAM_WATCHDOG"] = "1"
    with lake.acquire_lock("compact"):
        compact_cmd = f'& "{sys.executable}" -m nfl_lake bronze compact; exit $LASTEXITCODE'
        compact_proc = subprocess.run(
            [
                *PS_BASE,
                "-File",
                str(wrapper),
                "-JobName",
                "NFLData_BronzeCompact",
                "-RepoRoot",
                str(REPO_ROOT),
                "-LakeRoot",
                str(lake_dir),
                "-InlineScript",
                compact_cmd,
            ],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            check=False,
            timeout=60,
            env=env_with_watchdog,
        )
        assert compact_proc.returncode == 1, compact_proc.stdout + compact_proc.stderr
        assert "ALERT:" in compact_proc.stderr

    status_after_compact = json.loads((lake.logs_dir / "job_status.json").read_text(encoding="utf-8-sig"))
    assert status_after_compact["NFLData_BronzeCompact"]["exit_code"] == 1
    assert status_after_compact["NFLData_BronzeCompact"]["succeeded"] is False
