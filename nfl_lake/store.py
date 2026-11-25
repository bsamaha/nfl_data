"""Where things live on disk, and the manifest that records them.

<root>/raw/<dataset>/<file stem>/<upstream time>_<sha12>.parquet   raw snapshots, kept only for `history: all` datasets
<root>/clean/<dataset>/<file name>                                 latest version, contract applied
<root>/rejects/<dataset>/<file name>                               rows set aside for a null key
<root>/core/                                                       joined, normalized core tables
<root>/manifest/clean_state.json                                   what each clean file was built from
<root>/manifest/core_state.json                                    the published core build: tables, checksums, clean inputs
<root>/manifest/listing_cache.json                                 cached GitHub release pages with ETags
<root>/manifest/runs.jsonl                                         one line per update run
<root>/_staging/<run_id>/                                          files being fetched and built; removed after the run
<root>/.update.lock                                                present while an update or core build runs
"""

from __future__ import annotations

import contextlib
import ctypes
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

# What every clean_state.json entry holds, whichever version of the code wrote it.
_CLEAN_STATE_FIELDS = frozenset(
    {
        "dataset",
        "asset",
        "season",
        "rows",
        "rejected_rows",
        "deduped_rows",
        "columns",
        "contract",
        "clean_sha256",
        "raw_sha256",
        "raw_size",
        "upstream_updated_at",
        "built_at",
    }
)
# Fields status expects in a complete runs.jsonl line.
_RUN_RECORD_FIELDS = frozenset({"run_id", "status", "finished_at", "fetched", "built", "errors"})


class LakeLocked(RuntimeError):
    pass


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


def utc_now() -> datetime:
    return datetime.now(UTC)


def format_utc_iso(timestamp: datetime) -> str:
    return timestamp.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _current_process_created_100ns() -> int | None:
    """Process creation timestamp in 100ns ticks on Windows so PID reuse cannot fool lock checks."""
    if os.name != "nt":
        return None

    class _FileTime(ctypes.Structure):
        _fields_ = [("dwLowDateTime", ctypes.c_uint32), ("dwHighDateTime", ctypes.c_uint32)]

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    created, exited, kernel, user = _FileTime(), _FileTime(), _FileTime(), _FileTime()
    if not kernel32.GetProcessTimes(
        kernel32.GetCurrentProcess(),
        ctypes.byref(created),
        ctypes.byref(exited),
        ctypes.byref(kernel),
        ctypes.byref(user),
    ):
        return None
    return (created.dwHighDateTime << 32) | created.dwLowDateTime


def is_local_process_alive(lock_info: dict) -> bool:
    """True unless the recorded local process has demonstrably exited (or its PID was reused)."""
    pid = lock_info.get("pid")
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
        return True
    host = lock_info.get("host")
    if isinstance(host, str) and host and host != socket.gethostname():
        return True
    if os.name == "nt":

        class _FileTime(ctypes.Structure):
            _fields_ = [("dwLowDateTime", ctypes.c_uint32), ("dwHighDateTime", ctypes.c_uint32)]

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        handle = kernel32.OpenProcess(0x1000, False, pid)
        if not handle:
            return ctypes.get_last_error() != 87  # ERROR_INVALID_PARAMETER -> dead PID; access denied -> alive
        try:
            exit_code = ctypes.c_uint32()
            if kernel32.GetExitCodeProcess(handle, ctypes.byref(exit_code)) and exit_code.value != 259:
                return False
            recorded_created = lock_info.get("process_created_100ns")
            if isinstance(recorded_created, int) and not isinstance(recorded_created, bool):
                created, exited, kernel, user = _FileTime(), _FileTime(), _FileTime(), _FileTime()
                if kernel32.GetProcessTimes(
                    handle, ctypes.byref(created), ctypes.byref(exited), ctypes.byref(kernel), ctypes.byref(user)
                ):
                    actual_created = (created.dwHighDateTime << 32) | created.dwLowDateTime
                    if actual_created != recorded_created:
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
        self.rejects_dir = self.root_dir / "rejects"
        self.core_dir = self.root_dir / "core"
        self.manifest_dir = self.root_dir / "manifest"
        self.staging_dir = self.root_dir / "_staging"
        self.core_backup_dir = self.root_dir / "_core_backup"
        self.quarantine_dir = self.root_dir / "_quarantine"
        self.lock_path = self.root_dir / ".update.lock"
        self._is_lock_holder_alive = is_lock_holder_alive or is_local_process_alive

    # paths ---------------------------------------------------------------------------------
    def raw_file_path(self, dataset_name: str, asset_filename: str, updated_at: str, sha256: str) -> Path:
        asset_path = Path(asset_filename)
        compact_timestamp = re.sub(r"[^0-9TZ]", "", updated_at)  # 2026-11-21T16:46:06Z -> 20261121T164606Z
        return self.raw_dir / dataset_name / asset_path.stem / f"{compact_timestamp}_{sha256[:12]}{asset_path.suffix}"

    def clean_file_path(self, dataset_name: str, asset_filename: str) -> Path:
        return self.clean_dir / dataset_name / asset_filename

    def rejects_file_path(self, dataset_name: str, asset_filename: str) -> Path:
        return self.rejects_dir / dataset_name / asset_filename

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

    def load_clean_state(self) -> dict[str, dict]:
        """The record of every published file. Hand edits are expected, so its shape is checked, not only its JSON."""
        state_path = self.manifest_dir / "clean_state.json"
        if not state_path.exists():
            return {}
        try:
            clean_state = json.loads(state_path.read_text(encoding="utf-8"))
            for file_id, entry in clean_state.items():
                if missing_fields := _CLEAN_STATE_FIELDS - entry.keys():
                    raise ValueError(f"the entry for {file_id} lacks {', '.join(sorted(missing_fields))}")
        except (ValueError, AttributeError) as error:  # AttributeError: not an object of objects
            raise ValueError(f"{state_path} is damaged: {error}") from error
        return clean_state

    def save_clean_state(self, clean_state: dict[str, dict]) -> None:
        self._write_json_manifest("clean_state.json", clean_state)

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

    def _write_json_manifest(self, filename: str, payload: dict) -> None:
        self.manifest_dir.mkdir(parents=True, exist_ok=True)
        dest_path = self.manifest_dir / filename
        if filename == "clean_state.json" and dest_path.exists():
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
        """' (pid N since T)' as written by the update holding the lock, or '' if the file does not say."""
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
        stale_path = self.lock_path.with_name(f".update.lock.stale.{uuid.uuid4().hex[:6]}")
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
                    f"{self.lock_path} exists{self._format_lock_holder()}: another update is running, or one was killed. "
                    "If none is running, clear it with `python -m nfl_lake unlock`."
                ) from None
        assert lock_fd is not None
        try:
            payload: dict[str, object] = {
                "pid": os.getpid(),
                "started": format_utc_iso(utc_now()),
                "host": socket.gethostname(),
            }
            created_100ns = _current_process_created_100ns()
            if created_100ns is not None:
                payload["process_created_100ns"] = created_100ns
            with os.fdopen(lock_fd, "w") as lock_file:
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
