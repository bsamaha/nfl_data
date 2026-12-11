"""Offline PowerShell verification tests for scheduled job wrapper and heartbeat monitoring."""

from __future__ import annotations

import base64
import json
import os
import re
import subprocess
from pathlib import Path

import pytest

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
            "NFLData_BronzeCapture",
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


def test_heartbeat_monitors_all_three_jobs_and_fails_immediately_on_errors(tmp_path):
    lake_dir = tmp_path / "lake"
    logs_dir = lake_dir / "_logs"
    logs_dir.mkdir(parents=True)
    status_path = logs_dir / "job_status.json"
    as_of = "2026-10-18T18:00:00Z"

    healthy_payload = {
        "NFLData_BronzeCapture": {
            "finished_at_utc": "2026-10-18T17:50:00Z",
            "last_success_at_utc": "2026-10-18T17:50:00Z",
            "exit_code": 0,
            "succeeded": True,
        },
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
    }
    status_path.write_text(json.dumps(healthy_payload), encoding="utf-8")
    healthy_proc = _run_heartbeat(lake_dir, as_of, "-ActiveGameWindow")
    assert healthy_proc.returncode == 0, healthy_proc.stderr
    healthy_statuses = _parse_status_lines(healthy_proc.stdout)
    assert set(healthy_statuses) == {
        "NFLData_BronzeCapture",
        "NFLData_BronzeCompact",
        "NFLData_DailyBackfillAndSync",
    }
    assert all("state=healthy" in line for line in healthy_statuses.values())

    recent_fail_payload = dict(healthy_payload)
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

    missing_compact_payload = {
        "NFLData_BronzeCapture": healthy_payload["NFLData_BronzeCapture"],
        "NFLData_DailyBackfillAndSync": healthy_payload["NFLData_DailyBackfillAndSync"],
    }
    status_path.write_text(json.dumps(missing_compact_payload), encoding="utf-8")
    missing_compact_proc = _run_heartbeat(lake_dir, as_of, "-ActiveGameWindow")
    assert missing_compact_proc.returncode == 1
    assert "NFLData_BronzeCompact" in missing_compact_proc.stderr
    assert "state=missing" in _parse_status_lines(missing_compact_proc.stdout)["NFLData_BronzeCompact"]

    stale_compact_payload = dict(healthy_payload)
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

    off_window_ok_payload = dict(healthy_payload)
    off_window_ok_payload["NFLData_BronzeCapture"] = {
        "finished_at_utc": "2026-10-18T17:00:00Z",
        "last_success_at_utc": "2026-10-18T17:00:00Z",
        "exit_code": 0,
        "succeeded": True,
    }
    status_path.write_text(json.dumps(off_window_ok_payload), encoding="utf-8")
    off_window_ok_proc = _run_heartbeat(lake_dir, as_of, "-InactiveGameWindow")
    assert off_window_ok_proc.returncode == 0, off_window_ok_proc.stderr
    assert "state=off_window_ok" in _parse_status_lines(off_window_ok_proc.stdout)["NFLData_BronzeCapture"]

    off_window_failed_capture = dict(healthy_payload)
    off_window_failed_capture["NFLData_BronzeCapture"] = {
        "finished_at_utc": "2026-10-18T17:55:00Z",
        "last_success_at_utc": "2026-10-18T17:00:00Z",
        "exit_code": 2,
        "succeeded": False,
    }
    status_path.write_text(json.dumps(off_window_failed_capture), encoding="utf-8")
    off_window_fail_proc = _run_heartbeat(lake_dir, as_of, "-InactiveGameWindow")
    assert off_window_fail_proc.returncode == 1
    assert "NFLData_BronzeCapture" in off_window_fail_proc.stderr
    assert "state=failed" in _parse_status_lines(off_window_fail_proc.stdout)["NFLData_BronzeCapture"]
