"""Where things live on disk, and the manifest that records them.

<root>/raw/<dataset>/<file stem>/<upstream time>_<sha12>.parquet   raw snapshots, kept only for `raw_history: all` datasets
<root>/clean/<dataset>/<file name>                                 latest version, contract applied
<root>/set_aside/<dataset>/<file name>                             rows set aside for a null key
<root>/core/                                                       joined, normalized core tables
<root>/manifest/ingest_manifest.json                               what each clean file was built from
<root>/manifest/core_state.json                                    the published core build: tables, checksums, clean inputs
<root>/manifest/quality_report.json                                cached checks, table profiles, and table changes from the last core build
<root>/manifest/listing_cache.json                                 cached GitHub release pages with ETags
<root>/manifest/runs.jsonl                                         one line per update run
<root>/_staging/<run_id>/                                          files being fetched and staged; removed after the run
<root>/.lake.lock                                                  present while an update or core build runs
"""

from __future__ import annotations

import contextlib
import ctypes
import hashlib
import json
import os
import re
import shutil
import socket
import time
import uuid
from collections.abc import Callable, Iterator, Sequence
from datetime import UTC, datetime
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field

# What every ingest_manifest.json entry holds, whichever version of the code wrote it.
_INGEST_MANIFEST_FIELDS = frozenset(
    {
        "dataset",
        "filename",
        "season",
        "clean_rows",
        "raw_rows",
        "set_aside_rows",
        "deduped_rows",
        "columns",
        "contract",
        "clean_sha256",
        "set_aside_sha256",
        "raw_sha256",
        "raw_size",
        "raw_path",
        "upstream_updated_at",
        "upstream_built_at",
        "published_at",
        "run_id",
    }
)
# Fields status expects in a complete runs.jsonl line.
_RUN_RECORD_FIELDS = frozenset(
    {"run_id", "status", "finished_at", "targeted", "fetched", "published", "skipped", "refreshed", "errors"}
)


class LakeLocked(RuntimeError):
    pass


def compute_file_sha256(file_path: Path) -> str:
    with open(file_path, "rb") as file_handle:
        return hashlib.file_digest(file_handle, "sha256").hexdigest()


class _CoreRecord(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)


class CoreTableRecord(_CoreRecord):
    rows: int = Field(ge=0)
    files: dict[str, str]  # path under the lake folder -> SHA-256


class CoreState(_CoreRecord):
    """What `manifest/core_state.json` holds: one core build, what it read and what it published."""

    run_id: str
    built_at: str
    clean_inputs: dict[str, str]  # every clean file the build read: path under the lake folder -> SHA-256
    tables: dict[str, CoreTableRecord]
    code_sha256: str = ""  # of the nfl_lake code that built it; empty in a core built before this was recorded


class CheckResultRecord(_CoreRecord):
    name: str
    severity: str
    outcome: str  # 'pass', 'warn', or 'fail'
    description: str
    failure_count: int = Field(ge=0)
    sample_rows: list[dict[str, bool | int | float | str | None]] = Field(default_factory=list)
    query_error: str | None = None


class TableQualityRecord(_CoreRecord):
    rows: int = Field(ge=0)
    files: int = Field(ge=0)
    season_min: int | None = None
    season_max: int | None = None
    columns: list[str]
    null_rates: dict[str, float] = Field(default_factory=dict)


class TableChangeRecord(_CoreRecord):
    rows_before: int = Field(ge=0)
    rows_after: int = Field(ge=0)
    added_rows: int = Field(ge=0)
    removed_rows: int = Field(ge=0)
    changed_rows: int = Field(ge=0)
    changed_columns: dict[str, int] = Field(default_factory=dict)
    added_columns: list[str] = Field(default_factory=list)
    removed_columns: list[str] = Field(default_factory=list)
    retyped_columns: list[str] = Field(default_factory=list)
    not_compared: str = ""


class QualityReport(_CoreRecord):
    """What `manifest/quality_report.json` holds: the checks, table profiles, and table changes of the last core build."""

    run_id: str
    generated_at: str
    code_sha256: str
    passed: bool
    checks_run: int = Field(ge=0)
    error_count: int = Field(ge=0)
    warning_count: int = Field(ge=0)
    checks: list[CheckResultRecord]
    table_profiles: dict[str, TableQualityRecord]
    table_changes: dict[str, TableChangeRecord] | None = None


def utc_now() -> datetime:
    return datetime.now(UTC)


def format_utc_iso(timestamp: datetime) -> str:
    return timestamp.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


class _Win32FileTime(ctypes.Structure):
    _fields_ = [("dwLowDateTime", ctypes.c_uint32), ("dwHighDateTime", ctypes.c_uint32)]


def _win32_kernel32() -> ctypes.WinDLL:
    """Return kernel32 with explicit 64-bit HANDLE signatures so ctypes never truncates process handles."""
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.GetCurrentProcess.argtypes = []
    kernel32.GetCurrentProcess.restype = ctypes.c_void_p
    kernel32.OpenProcess.argtypes = [ctypes.c_uint32, ctypes.c_int, ctypes.c_uint32]
    kernel32.OpenProcess.restype = ctypes.c_void_p
    kernel32.GetExitCodeProcess.argtypes = [ctypes.c_void_p, ctypes.POINTER(ctypes.c_uint32)]
    kernel32.GetExitCodeProcess.restype = ctypes.c_int
    kernel32.GetProcessTimes.argtypes = [
        ctypes.c_void_p,
        ctypes.POINTER(_Win32FileTime),
        ctypes.POINTER(_Win32FileTime),
        ctypes.POINTER(_Win32FileTime),
        ctypes.POINTER(_Win32FileTime),
    ]
    kernel32.GetProcessTimes.restype = ctypes.c_int
    kernel32.CloseHandle.argtypes = [ctypes.c_void_p]
    kernel32.CloseHandle.restype = ctypes.c_int
    return kernel32


def _win32_process_created_100ns(kernel32: ctypes.WinDLL, handle: int) -> int | None:
    created, exited, kernel, user = _Win32FileTime(), _Win32FileTime(), _Win32FileTime(), _Win32FileTime()
    if not kernel32.GetProcessTimes(
        handle, ctypes.byref(created), ctypes.byref(exited), ctypes.byref(kernel), ctypes.byref(user)
    ):
        return None
    return (created.dwHighDateTime << 32) | created.dwLowDateTime


def _current_process_created_100ns() -> int | None:
    """Process creation timestamp in 100ns ticks on Windows so PID reuse cannot fool lock checks."""
    if os.name != "nt":
        return None
    kernel32 = _win32_kernel32()
    return _win32_process_created_100ns(kernel32, kernel32.GetCurrentProcess())


def is_local_process_alive(lock_info: dict) -> bool:
    """True unless the recorded local process has demonstrably exited (or its PID was reused)."""
    pid = lock_info.get("pid")
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
        return True
    host = lock_info.get("host")
    if isinstance(host, str) and host and host != socket.gethostname():
        return True
    if os.name == "nt":
        kernel32 = _win32_kernel32()
        handle = kernel32.OpenProcess(0x1000, False, pid)
        if not handle:
            return ctypes.get_last_error() != 87  # ERROR_INVALID_PARAMETER -> dead PID; access denied -> alive
        try:
            exit_code = ctypes.c_uint32()
            if kernel32.GetExitCodeProcess(handle, ctypes.byref(exit_code)) and exit_code.value != 259:
                return False
            recorded_created = lock_info.get("process_created_100ns")
            if isinstance(recorded_created, int) and not isinstance(recorded_created, bool):
                actual_created = _win32_process_created_100ns(kernel32, handle)
                if actual_created is not None and actual_created != recorded_created:
                    return False
            return True
        finally:
            kernel32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


class LakeStore:
    def __init__(
        self,
        root_dir: str | Path,
        *,
        is_lock_holder_alive: Callable[[dict], bool] | None = None,
    ):
        self.root_dir = Path(root_dir)
        self.raw_dir = self.root_dir / "raw"
        self.clean_dir = self.root_dir / "clean"
        self.set_aside_dir = self.root_dir / "set_aside"
        self.core_dir = self.root_dir / "core"
        self.manifest_dir = self.root_dir / "manifest"
        self.staging_dir = self.root_dir / "_staging"
        self.core_backup_dir = self.root_dir / "_core_backup"
        self.quarantine_dir = self.root_dir / "_quarantine"
        self.lock_path = self.root_dir / ".lake.lock"
        self._is_lock_holder_alive = is_lock_holder_alive or is_local_process_alive

    # paths ---------------------------------------------------------------------------------
    def raw_file_path(self, dataset_name: str, filename: str, upstream_updated_at: str, sha256: str) -> Path:
        file_path = Path(filename)
        compact_timestamp = re.sub(r"[^0-9TZ]", "", upstream_updated_at)  # 2026-11-21T16:46:06Z -> 20261121T164606Z
        return self.raw_dir / dataset_name / file_path.stem / f"{compact_timestamp}_{sha256[:12]}{file_path.suffix}"

    def clean_file_path(self, dataset_name: str, filename: str) -> Path:
        return self.clean_dir / dataset_name / filename

    def set_aside_file_path(self, dataset_name: str, filename: str) -> Path:
        return self.set_aside_dir / dataset_name / filename

    def relative_posix_path(self, path: Path) -> str:
        return path.relative_to(self.root_dir).as_posix()

    # manifest ------------------------------------------------------------------------------
    # A write that was killed can leave a last line of runs.jsonl with no end. The next record starts a new line so
    # that it is not joined to it, and a line that cannot be read is passed over when loading.
    def append_run_record(self, record: dict) -> None:
        self.manifest_dir.mkdir(parents=True, exist_ok=True)
        with open(self.manifest_dir / "runs.jsonl", "a+b") as file_handle:
            if file_handle.seek(0, os.SEEK_END):
                file_handle.seek(-1, os.SEEK_END)
                if file_handle.read(1) != b"\n":
                    file_handle.write(b"\n")
            file_handle.write((json.dumps(record, sort_keys=True) + "\n").encode())
            file_handle.flush()
            os.fsync(file_handle.fileno())

    def load_run_records(self) -> list[dict]:
        runs_path = self.manifest_dir / "runs.jsonl"
        if not runs_path.exists():
            return []
        run_records = []
        with open(runs_path, encoding="utf-8", errors="replace") as file_handle:
            for line in file_handle:
                with contextlib.suppress(ValueError):
                    record = json.loads(line)
                    if isinstance(record, dict) and _RUN_RECORD_FIELDS <= record.keys():
                        run_records.append(record)
        return run_records

    def load_ingest_manifest(self) -> dict[str, dict]:
        """The record of every published file. Hand edits are expected, so its shape is checked, not only its JSON."""
        manifest_path = self.manifest_dir / "ingest_manifest.json"
        if not manifest_path.exists():
            return {}
        try:
            ingest_manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            for file_id, entry in ingest_manifest.items():
                if missing_fields := _INGEST_MANIFEST_FIELDS - entry.keys():
                    raise ValueError(f"the entry for {file_id} lacks {', '.join(sorted(missing_fields))}")
        except (ValueError, AttributeError) as error:  # AttributeError: not an object of objects
            raise ValueError(f"{manifest_path} is damaged: {error}") from error
        return ingest_manifest

    def save_ingest_manifest(self, ingest_manifest: dict[str, dict]) -> None:
        self._write_json_manifest("ingest_manifest.json", ingest_manifest)

    def load_core_state(self) -> CoreState | None:
        """The record of the published core build, or None when core tables have not been built."""
        state_path = self.manifest_dir / "core_state.json"
        if not state_path.exists():
            return None
        try:
            return CoreState.model_validate_json(state_path.read_text(encoding="utf-8"))
        except ValueError as error:
            raise ValueError(
                f"{state_path} is not a record that build-core writes; run build-core to replace it"
            ) from error

    def save_core_state(self, core_state: CoreState) -> None:
        self._write_json_manifest("core_state.json", core_state.model_dump())

    def load_quality_report(self) -> QualityReport | None:
        """The quality report written by the last published core build, or None when absent."""
        report_path = self.manifest_dir / "quality_report.json"
        if not report_path.exists():
            return None
        try:
            return QualityReport.model_validate_json(report_path.read_text(encoding="utf-8"))
        except ValueError as error:
            raise ValueError(
                f"{report_path} is not a quality report written by build-core; run build-core to replace it"
            ) from error

    def save_quality_report(self, quality_report: QualityReport) -> None:
        self._write_json_manifest("quality_report.json", quality_report.model_dump())

    def _write_json_manifest(self, filename: str, payload: dict) -> None:
        self.manifest_dir.mkdir(parents=True, exist_ok=True)
        dest_path = self.manifest_dir / filename
        if filename == "ingest_manifest.json" and dest_path.exists():
            backup_tmp = self.manifest_dir / f"{filename}.bak.tmp"
            shutil.copy2(dest_path, backup_tmp)
            replace_with_retry(backup_tmp, self.manifest_dir / f"{filename}.bak")
        temp_path = self.manifest_dir / f"{filename}.tmp"
        with open(temp_path, "w", encoding="utf-8") as file_handle:
            file_handle.write(json.dumps(payload, indent=1, sort_keys=True))
            file_handle.flush()
            os.fsync(file_handle.fileno())
        replace_with_retry(temp_path, dest_path)

    # lock ----------------------------------------------------------------------------------
    def _format_lock_holder(self) -> str:
        """' (pid N since T)' as written by the process holding the lock, or '' if the file does not say."""
        try:
            lock_info = json.loads(self.lock_path.read_text(encoding="utf-8"))
            return f" (pid {lock_info['pid']} since {lock_info['started']})"
        except OSError, ValueError, KeyError, TypeError:
            return ""

    def _try_clear_stale_lock(self) -> bool:
        try:
            lock_info = json.loads(self.lock_path.read_text(encoding="utf-8"))
        except OSError, ValueError:
            return False
        if not isinstance(lock_info, dict):
            return False
        pid = lock_info.get("pid")
        if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
            return False
        if self._is_lock_holder_alive(lock_info):
            return False
        stale_path = self.lock_path.with_name(f".lake.lock.stale.{uuid.uuid4().hex[:6]}")
        try:
            os.replace(self.lock_path, stale_path)
        except OSError:
            return False
        stale_path.unlink(missing_ok=True)
        return True

    @contextlib.contextmanager
    def acquire_lock(self) -> Iterator[None]:
        self.root_dir.mkdir(parents=True, exist_ok=True)
        lock_fd: int | None = None
        for attempt in range(2):
            try:
                lock_fd = os.open(self.lock_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
                break
            except FileExistsError:
                if attempt == 0 and self._try_clear_stale_lock():
                    continue
                raise LakeLocked(
                    f"{self.lock_path} exists{self._format_lock_holder()}: another update or core build is running, "
                    "or one was killed. If none is running, clear it with `python -m nfl_lake unlock`."
                ) from None
        assert lock_fd is not None
        try:
            with os.fdopen(lock_fd, "w") as lock_file:
                payload: dict[str, object] = {
                    "pid": os.getpid(),
                    "started": format_utc_iso(utc_now()),
                    "host": socket.gethostname(),
                }
                created_100ns = _current_process_created_100ns()
                if created_100ns is not None:
                    payload["process_created_100ns"] = created_100ns
                lock_file.write(json.dumps(payload))
            yield
        finally:
            self.lock_path.unlink(missing_ok=True)


def replace_with_retry(src: Path, dst: Path, delays: Sequence[float] = (0.1, 0.3, 0.8)) -> None:
    """Move `src` onto `dst`, retrying briefly on transient Windows sharing locks (`PermissionError`)."""
    for delay in delays:
        try:
            os.replace(src, dst)
            return
        except PermissionError:
            time.sleep(delay)
    os.replace(src, dst)


def recover_interrupted_core_publish(lake: LakeStore) -> bool:
    """Restore a backed-up `core/` folder if a previous `build-core` died mid-swap, or remove a finished backup."""
    if not lake.core_dir.exists() and lake.core_backup_dir.exists():
        replace_with_retry(lake.core_backup_dir, lake.core_dir)
        return True
    if lake.core_dir.exists() and lake.core_backup_dir.exists():
        shutil.rmtree(lake.core_backup_dir, ignore_errors=True)
    return False
