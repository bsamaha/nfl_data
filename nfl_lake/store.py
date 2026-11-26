"""Where things live on disk, and the manifest that records them.

<root>/raw/<dataset>/<file stem>/<upstream time>_<sha12>.parquet   raw snapshots, kept only for `raw_history: all` datasets
<root>/clean/<dataset>/<file name>                                 latest version, contract applied
<root>/set_aside/<dataset>/<file name>                             rows set aside for a null key
<root>/core/                                                       joined, normalized core tables
<root>/manifest/ingest_manifest.json                               what each clean file was built from
<root>/manifest/core_state.json                                    the published core build: tables, checksums, clean inputs
<root>/manifest/quality_report.json                                checks, empty-value shares and changes of the published core build
<root>/manifest/listing_cache.json                                 cached GitHub release pages with ETags
<root>/manifest/runs.jsonl                                         one line per update run
<root>/_staging/<run_id>/                                          files being fetched and built; removed after the run
<root>/_core_backup/                                               the previous core tables while a build is publishing
<root>/_quarantine/raw/...                                         damaged raw snapshots that update moved aside
<root>/.lake.lock                                                  present while an update or core build runs
"""

from __future__ import annotations

import contextlib
import ctypes
import hashlib
import json
import logging
import os
import re
import shutil
import socket
import time
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field

logger = logging.getLogger("nfl_lake")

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
_RUN_RECORD_FIELDS = frozenset(
    {"run_id", "status", "finished_at", "targeted", "fetched", "published", "skipped", "refreshed", "errors"}
)

LakeRelativePath = str
Sha256Hex = str


class LakeLocked(RuntimeError):
    pass


def compute_file_sha256(file_path: Path) -> str:
    with open(file_path, "rb") as file_handle:
        return hashlib.file_digest(file_handle, "sha256").hexdigest()


class _CoreRecord(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)


class CoreTableRecord(_CoreRecord):
    rows: int = Field(ge=0)
    files: dict[LakeRelativePath, Sha256Hex]


class CoreState(_CoreRecord):
    """What `manifest/core_state.json` holds: one core build, what it read and what it published."""

    run_id: str
    built_at: str
    clean_inputs: dict[LakeRelativePath, Sha256Hex]
    tables: dict[str, CoreTableRecord]
    code_sha256: Sha256Hex = ""


class CheckResultRecord(_CoreRecord):
    """One check of a published build. Only a `warn` check can have failing rows: a failing `error` check stops
    the build before anything is recorded."""

    name: str
    severity: str
    description: str
    failure_count: int = Field(ge=0)
    sample_rows: list[dict[str, bool | int | float | str | None]] = Field(default_factory=list)


class TableQualityRecord(_CoreRecord):
    season_min: int | None = None
    season_max: int | None = None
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
    """What `manifest/quality_report.json` holds about the published core build (`run_id` is that of
    `core_state.json`): its checks, the share of empty values in chosen columns, and what it changed against the
    build published before it. A dry run or a build that fails its checks writes none."""

    run_id: str
    checks: list[CheckResultRecord]
    table_profiles: dict[str, TableQualityRecord]
    table_changes: dict[str, TableChangeRecord] | None = None


def utc_now() -> datetime:
    return datetime.now(UTC)


def format_utc_iso(timestamp: datetime) -> str:
    return timestamp.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _windows_process_state(pid: int) -> tuple[bool, int | None]:
    """Whether the Windows process with this id is running, and when it started (100 ns ticks, None if unknown).

    The handle types are declared: left to ctypes' default 32-bit int, a 64-bit handle is cut short and the calls fail.
    """
    from ctypes import wintypes

    PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
    STILL_ACTIVE = 259
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.OpenProcess.restype = wintypes.HANDLE
    kernel32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    kernel32.GetExitCodeProcess.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
    kernel32.GetProcessTimes.argtypes = [wintypes.HANDLE] + [ctypes.POINTER(wintypes.FILETIME)] * 4
    kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
    handle = kernel32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, pid)
    if not handle:
        # Error 87 means no process has this id. Any other refusal, such as access denied, is a running process.
        return ctypes.get_last_error() != 87, None
    try:
        exit_code = wintypes.DWORD()
        if kernel32.GetExitCodeProcess(handle, ctypes.byref(exit_code)) and exit_code.value != STILL_ACTIVE:
            return False, None
        created, exited, kernel_time, user_time = (wintypes.FILETIME() for _ in range(4))
        if not kernel32.GetProcessTimes(
            handle, ctypes.byref(created), ctypes.byref(exited), ctypes.byref(kernel_time), ctypes.byref(user_time)
        ):
            return True, None
        return True, (created.dwHighDateTime << 32) | created.dwLowDateTime
    finally:
        kernel32.CloseHandle(handle)


def _lock_holder_is_running(lock_info: dict) -> bool:
    """False only when the process that wrote the lock has exited, or its id now belongs to another process.

    Anything that cannot be told (another host, no process id, a process this user may not look at) counts as running.
    """
    pid = lock_info.get("pid")
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
        return True
    host = lock_info.get("host")
    if isinstance(host, str) and host and host != socket.gethostname():
        return True
    if os.name == "nt":
        running, created_100ns = _windows_process_state(pid)
        recorded_created_100ns = lock_info.get("process_created_100ns")
        id_was_reused = (
            isinstance(recorded_created_100ns, int)
            and created_100ns is not None
            and created_100ns != recorded_created_100ns
        )
        return running and not id_was_reused
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


class LakeStore:
    def __init__(self, root_dir: str | Path):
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
        self.lock_takeover_path = self.root_dir / ".lake.lock.takeover"

    def raw_file_path(self, dataset_name: str, filename: str, upstream_updated_at: str, sha256: str) -> Path:
        file_path = Path(filename)
        compact_timestamp = re.sub(r"[^0-9TZ]", "", upstream_updated_at)
        return self.raw_dir / dataset_name / file_path.stem / f"{compact_timestamp}_{sha256[:12]}{file_path.suffix}"

    def clean_file_path(self, dataset_name: str, filename: str) -> Path:
        return self.clean_dir / dataset_name / filename

    def set_aside_file_path(self, dataset_name: str, filename: str) -> Path:
        return self.set_aside_dir / dataset_name / filename

    def relative_posix_path(self, path: Path) -> str:
        return path.relative_to(self.root_dir).as_posix()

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
            if not isinstance(ingest_manifest, dict):
                raise TypeError("expected a JSON object")
            for file_id, entry in ingest_manifest.items():
                if not isinstance(entry, dict):
                    raise TypeError(f"the entry for {file_id} is not an object")
                if missing_fields := _INGEST_MANIFEST_FIELDS - entry.keys():
                    raise ValueError(f"the entry for {file_id} lacks {', '.join(sorted(missing_fields))}")
        except (ValueError, TypeError) as error:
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
        """The quality report of the published core build, or None when there is none."""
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
        temp_path = self.manifest_dir / f"{filename}.tmp"
        with open(temp_path, "w", encoding="utf-8") as file_handle:
            file_handle.write(json.dumps(payload, indent=1, sort_keys=True))
            file_handle.flush()
            os.fsync(file_handle.fileno())
        replace_with_retry(temp_path, dest_path)

    def _format_lock_holder(self) -> str:
        """' (pid N since T)' as written by the process holding the lock, or '' if the file does not say."""
        try:
            lock_info = json.loads(self.lock_path.read_text(encoding="utf-8"))
            return f" (pid {lock_info['pid']} since {lock_info['started']})"
        except OSError, ValueError, KeyError, TypeError:
            return ""

    def _clear_lock_of_exited_process(self) -> str | None:
        """Remove the lock when the process that wrote it has exited, returning a note when cleared.

        Two starters that both find such a lock must not both remove "it": the second would remove the lock the
        first has just written. So the lock is read and removed only while holding a second file that one starter
        at a time can create. A starter that finds that file taken does not clear anything.
        """
        try:
            os.close(os.open(self.lock_takeover_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY))
        except FileExistsError:
            return None
        try:
            lock_info = json.loads(self.lock_path.read_text(encoding="utf-8"))
            if not isinstance(lock_info, dict) or not isinstance(lock_info.get("pid"), int):
                return None
            if _lock_holder_is_running(lock_info):
                return None
            self.lock_path.unlink(missing_ok=True)
            started = lock_info.get("started")
            since = f" since {started}" if isinstance(started, str) and started else ""
            note = f"cleared stale lock left by exited process (pid {lock_info['pid']}{since})"
            logger.warning("%s", note)
            return note
        except OSError, ValueError:
            return None
        finally:
            self.lock_takeover_path.unlink(missing_ok=True)

    @contextlib.contextmanager
    def acquire_lock(self) -> Iterator[str | None]:
        """Acquire the exclusive lake lock, yielding a recovery note if an exited holder's lock was cleared."""
        self.root_dir.mkdir(parents=True, exist_ok=True)
        lock_note: str | None = None
        try:
            lock_fd = os.open(self.lock_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        except FileExistsError:
            try:
                lock_note = self._clear_lock_of_exited_process()
                if lock_note is None:
                    raise FileExistsError
                lock_fd = os.open(self.lock_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            except FileExistsError:
                raise LakeLocked(
                    f"{self.lock_path} exists{self._format_lock_holder()}: another update or core build is running, "
                    "or one was killed. If none is running, clear it with `python -m nfl_lake unlock`."
                ) from None
        try:
            with os.fdopen(lock_fd, "w") as lock_file:
                payload: dict[str, object] = {
                    "pid": os.getpid(),
                    "started": format_utc_iso(utc_now()),
                    "host": socket.gethostname(),
                }
                if os.name == "nt":
                    _, created_100ns = _windows_process_state(os.getpid())
                    if created_100ns is not None:
                        payload["process_created_100ns"] = created_100ns
                lock_file.write(json.dumps(payload))
            yield lock_note
        finally:
            self.lock_path.unlink(missing_ok=True)


def replace_with_retry(src: Path, dst: Path) -> None:
    """Move `src` onto `dst`, retrying briefly on transient Windows sharing locks (`PermissionError`)."""
    for delay in (0.1, 0.3, 0.8):
        try:
            os.replace(src, dst)
            return
        except PermissionError:
            time.sleep(delay)
    os.replace(src, dst)


def _holds_recorded_core(lake: LakeStore, folder: Path) -> bool:
    """True when `folder` holds every file `core_state.json` records, each with its recorded checksum."""
    try:
        core_state = lake.load_core_state()
    except ValueError:
        return False
    if core_state is None:
        return False
    for table_record in core_state.tables.values():
        for rel_path, recorded_sha256 in table_record.files.items():
            try:
                if compute_file_sha256(folder / Path(rel_path).relative_to(lake.core_dir.name)) != recorded_sha256:
                    return False
            except OSError:
                return False
    return True


def recover_interrupted_core_publish(lake: LakeStore) -> str | None:
    """Put back the `core/` folder that `core_state.json` records when a `build-core` died while publishing.

    `_core_backup/` exists only between the first move of a publish and its last step. With `core/` missing, the
    run died between the two moves. With both present, it died before `core_state.json` was saved (the backup is
    the recorded build, so it goes back) or after (`core/` is the recorded build, so the backup goes).
    Returns a recovery note when `_core_backup/` was restored or cleaned up, or None otherwise.
    """
    if not lake.core_backup_dir.exists():
        return None
    if lake.core_dir.exists():
        if _holds_recorded_core(lake, lake.core_dir) or not _holds_recorded_core(lake, lake.core_backup_dir):
            shutil.rmtree(lake.core_backup_dir, ignore_errors=True)
            note = f"removed leftover {lake.core_backup_dir.name}/ from an interrupted core publish"
            logger.warning("%s", note)
            return note
        unrecorded_dir = lake.staging_dir / "unrecorded_core"
        shutil.rmtree(unrecorded_dir, ignore_errors=True)
        unrecorded_dir.parent.mkdir(parents=True, exist_ok=True)
        replace_with_retry(lake.core_dir, unrecorded_dir)
        try:
            replace_with_retry(lake.core_backup_dir, lake.core_dir)
        finally:
            shutil.rmtree(unrecorded_dir, ignore_errors=True)
        note = f"restored {lake.core_dir.name}/ from {lake.core_backup_dir.name}/ after interrupted core publish"
        logger.warning("%s", note)
        return note
    replace_with_retry(lake.core_backup_dir, lake.core_dir)
    note = f"restored {lake.core_dir.name}/ from {lake.core_backup_dir.name}/ after interrupted core publish"
    logger.warning("%s", note)
    return note
