"""Where things live on disk, and the manifest that records them.

<root>/raw/<dataset>/<file stem>/<upstream time>_<sha12>.parquet   raw snapshots, kept only for `raw_history: all` datasets
<root>/clean/<dataset>/<file name>                                 latest version, contract applied
<root>/set_aside/<dataset>/<file name>                             rows set aside for a null key
<root>/core/                                                       joined, normalized core tables
<root>/features/                                                   pre-kickoff feature and target tables
<root>/projections/                                                walk-forward pre-kickoff Classic projections
<root>/snapshots/<snapshot_id>/                                    frozen, immutable consumer snapshots
<root>/manifest/ingest_manifest.json                               what each clean file was built from
<root>/manifest/core_state.json                                    the published core build: tables, checksums, clean inputs
<root>/manifest/quality_report.json                                checks, empty-value shares and changes of the published core build
<root>/manifest/features_state.json                                the published features build: tables, checksums, core inputs
<root>/manifest/features_quality_report.json                       checks, empty-value shares and changes of the published features build
<root>/manifest/projections_state.json                             the published projections build: tables, checksums, feature inputs
<root>/manifest/projections_quality_report.json                    checks, empty-value shares and changes of the published projections build
<root>/manifest/listing_cache.json                                 cached GitHub release pages with ETags
<root>/manifest/runs.jsonl                                         one line per update run
<root>/_staging/<run_id>/                                          files being fetched and built; removed after the run
<root>/_core_backup/                                               the previous core tables while a build is publishing
<root>/_features_backup/                                           the previous feature tables while a build is publishing
<root>/_projections_backup/                                        the previous projection tables while a build is publishing
<root>/_quarantine/raw/...                                         damaged raw snapshots that update moved aside
<root>/.lake.lock                                                  present while an update, core, feature, or projection build runs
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
import uuid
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
_SNAPSHOT_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$", re.ASCII)
_MAX_SNAPSHOT_ID_LENGTH = 128
_WINDOWS_RESERVED_STEMS = frozenset(
    {"CON", "PRN", "AUX", "NUL", *(f"COM{i}" for i in range(1, 10)), *(f"LPT{i}" for i in range(1, 10))}
)
_SNAPSHOT_MANIFEST_FILES = ("core_state.json", "ingest_manifest.json", "quality_report.json")
_PACKAGE_DIR = Path(__file__).parent

LakeRelativePath = str
Sha256Hex = str


class LakeLocked(RuntimeError):
    pass


def compute_file_sha256(file_path: Path) -> str:
    with open(file_path, "rb") as file_handle:
        return hashlib.file_digest(file_handle, "sha256").hexdigest()


def _hash_files(file_paths: list[Path]) -> str:
    digest = hashlib.sha256()
    for file_path in sorted(file_paths):
        digest.update(file_path.name.encode() + b"\0" + file_path.read_bytes().replace(b"\r\n", b"\n") + b"\0")
    return digest.hexdigest()


def hash_core_code(package_dir: Path = _PACKAGE_DIR) -> str:
    """One SHA-256 over what a core build runs, the same in every checkout of the same code: the modules but
    `features.py` and `projections.py`, and the DraftKings rules in `catalog/draftkings.yml`, with which its checks
    score the core tables.

    Editing `features.py`, `projections.py`, `catalog/datasets.yml` or `catalog/vocabulary.yml` leaves core current.
    """
    core_modules = [path for path in package_dir.glob("*.py") if path.name not in {"features.py", "projections.py"}]
    return _hash_files([*core_modules, package_dir.parent / "catalog" / "draftkings.yml"])


def hash_features_code(package_dir: Path = _PACKAGE_DIR) -> str:
    """One SHA-256 over every `nfl_lake` module but `projections.py`: a feature build runs `features.py` and the core
    code it imports, so editing `projections.py` leaves features current."""
    feature_modules = [path for path in package_dir.glob("*.py") if path.name != "projections.py"]
    return _hash_files(feature_modules)


def hash_projections_code(package_dir: Path = _PACKAGE_DIR) -> str:
    """One SHA-256 over every `nfl_lake` module: a projection build runs `projections.py` and the lake code it imports."""
    return _hash_files(list(package_dir.glob("*.py")))


def validate_snapshot_id(snapshot_id: str) -> str:
    """Validate that `snapshot_id` is a safe single path segment on both POSIX and Windows."""
    if (
        not isinstance(snapshot_id, str)
        or not snapshot_id
        or len(snapshot_id) > _MAX_SNAPSHOT_ID_LENGTH
        or not _SNAPSHOT_ID_PATTERN.fullmatch(snapshot_id)
        or ".." in snapshot_id
        or snapshot_id.endswith(".")
        or snapshot_id.split(".", 1)[0].upper() in _WINDOWS_RESERVED_STEMS
    ):
        raise ValueError(f"invalid snapshot id: {snapshot_id!r}")
    return snapshot_id


class _CoreRecord(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)


class CoreTableRecord(_CoreRecord):
    rows: int = Field(ge=0)
    files: dict[LakeRelativePath, Sha256Hex]


class CoreState(_CoreRecord):
    """What `manifest/core_state.json` holds: one core build, what it read and what it published.

    `run_id` starts with `core_` and the UTC time the build started, and `built_at` is when it published. The
    clean-layer checks that depend on the date take the day the build started as today, and `verify` runs them as of
    that day too.
    """

    run_id: str
    built_at: str
    clean_inputs: dict[LakeRelativePath, Sha256Hex]
    tables: dict[str, CoreTableRecord]
    code_sha256: Sha256Hex = ""


class FeaturesState(_CoreRecord):
    """What `manifest/features_state.json` holds: one feature build, the checksums of the files of the core tables
    the build reads as they were when it ran, of the DraftKings rules and of the `nfl_lake` code, the DuckDB version
    that built it, and what it published.

    `core_run_id` is the core run that was published when the features were built. Whether they are behind the core
    tables is judged by `core_inputs`, not by it, because a `build-core` that rewrites the same files publishes them
    under a new run ID.
    """

    run_id: str
    built_at: str
    core_run_id: str
    core_inputs: dict[LakeRelativePath, Sha256Hex]
    draftkings_sha256: Sha256Hex
    tables: dict[str, CoreTableRecord]
    code_sha256: Sha256Hex = ""
    duckdb_version: str = ""


class ProjectionsState(_CoreRecord):
    """What `manifest/projections_state.json` holds: one projection build, the checksums of the feature files it read,
    the DraftKings rules and `nfl_lake` code fingerprints, model identity, NumPy version, and what it published.
    """

    run_id: str
    built_at: str
    features_run_id: str
    features_inputs: dict[LakeRelativePath, Sha256Hex]
    draftkings_sha256: Sha256Hex
    model_id: str
    projection_run_id: str
    tables: dict[str, CoreTableRecord]
    code_sha256: Sha256Hex = ""
    numpy_version: str = ""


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
    null_rates_since_2016: dict[str, float] = Field(default_factory=dict)
    latest_season: int | None = None
    null_rates_latest_season: dict[str, float] = Field(default_factory=dict)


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


class SnapshotFileEntry(_CoreRecord):
    relative_path: LakeRelativePath
    size_bytes: int = Field(ge=0)
    sha256: Sha256Hex


class SnapshotRecord(_CoreRecord):
    snapshot_id: str
    created_at: str
    core_run_id: str | None = None
    core_built_at: str | None = None
    features_run_id: str | None = None
    features_built_at: str | None = None
    projections_run_id: str | None = None
    projections_built_at: str | None = None
    code_sha256: Sha256Hex = ""
    features_code_sha256: Sha256Hex | None = None
    projections_code_sha256: Sha256Hex | None = None
    note: str | None = None
    file_count: int = Field(ge=0)
    total_bytes: int = Field(ge=0)
    files: list[SnapshotFileEntry]


class SnapshotListing(_CoreRecord):
    """What `list_snapshots` found: the readable snapshots, and in `unreadable` each other folder of `snapshots/` with
    what is wrong with it."""

    records: list[SnapshotRecord]
    unreadable: dict[str, str] = Field(default_factory=dict)


class SnapshotVerification(_CoreRecord):
    snapshot_id: str
    valid: bool
    checked_file_count: int = Field(ge=0)
    errors: list[str] = Field(default_factory=list)
    record: SnapshotRecord | None = None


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
    def __init__(self, root_dir: str | Path, read_only: bool = False):
        self.root_dir = Path(root_dir)
        self.read_only = read_only
        self.raw_dir = self.root_dir / "raw"
        self.clean_dir = self.root_dir / "clean"
        self.set_aside_dir = self.root_dir / "set_aside"
        self.core_dir = self.root_dir / "core"
        self.features_dir = self.root_dir / "features"
        self.projections_dir = self.root_dir / "projections"
        self.snapshots_dir = self.root_dir / "snapshots"
        self.manifest_dir = self.root_dir / "manifest"
        self.staging_dir = self.root_dir / "_staging"
        self.core_backup_dir = self.root_dir / "_core_backup"
        self.features_backup_dir = self.root_dir / "_features_backup"
        self.projections_backup_dir = self.root_dir / "_projections_backup"
        self.quarantine_dir = self.root_dir / "_quarantine"
        self.lock_path = self.root_dir / ".lake.lock"
        self.lock_takeover_path = self.root_dir / ".lake.lock.takeover"

    def _require_writable(self) -> None:
        if self.read_only:
            raise PermissionError(f"{self.root_dir} is a read-only snapshot store")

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
        self._require_writable()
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
        self._require_writable()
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
        self._require_writable()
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
        self._require_writable()
        self._write_json_manifest("quality_report.json", quality_report.model_dump())

    def load_features_state(self) -> FeaturesState | None:
        """The record of the published feature build, or None when feature tables have not been built."""
        state_path = self.manifest_dir / "features_state.json"
        if not state_path.exists():
            return None
        try:
            return FeaturesState.model_validate_json(state_path.read_text(encoding="utf-8"))
        except ValueError as error:
            raise ValueError(
                f"{state_path} is not a record that build-features writes; run build-features to replace it"
            ) from error

    def save_features_state(self, features_state: FeaturesState) -> None:
        self._require_writable()
        self._write_json_manifest("features_state.json", features_state.model_dump())

    def load_features_quality_report(self) -> QualityReport | None:
        """The quality report of the published feature build, or None when there is none."""
        report_path = self.manifest_dir / "features_quality_report.json"
        if not report_path.exists():
            return None
        try:
            return QualityReport.model_validate_json(report_path.read_text(encoding="utf-8"))
        except ValueError as error:
            raise ValueError(
                f"{report_path} is not a quality report written by build-features; run build-features to replace it"
            ) from error

    def save_features_quality_report(self, quality_report: QualityReport) -> None:
        self._require_writable()
        self._write_json_manifest("features_quality_report.json", quality_report.model_dump())

    def load_projections_state(self) -> ProjectionsState | None:
        """The record of the published projection build, or None when projection tables have not been built."""
        state_path = self.manifest_dir / "projections_state.json"
        if not state_path.exists():
            return None
        try:
            return ProjectionsState.model_validate_json(state_path.read_text(encoding="utf-8"))
        except ValueError as error:
            raise ValueError(
                f"{state_path} is not a record that build-projections writes; run build-projections to replace it"
            ) from error

    def save_projections_state(self, projections_state: ProjectionsState) -> None:
        self._require_writable()
        self._write_json_manifest("projections_state.json", projections_state.model_dump())

    def load_projections_quality_report(self) -> QualityReport | None:
        """The quality report of the published projection build, or None when there is none."""
        report_path = self.manifest_dir / "projections_quality_report.json"
        if not report_path.exists():
            return None
        try:
            return QualityReport.model_validate_json(report_path.read_text(encoding="utf-8"))
        except ValueError as error:
            raise ValueError(
                f"{report_path} is not a quality report written by build-projections; run build-projections to replace it"
            ) from error

    def save_projections_quality_report(self, quality_report: QualityReport) -> None:
        self._require_writable()
        self._write_json_manifest("projections_quality_report.json", quality_report.model_dump())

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
        # Hold an exclusive takeover file while clearing the stale lock so two starters cannot race and delete
        # the new lock the winner just created.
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

    def acquire_lock(self) -> contextlib.AbstractContextManager[str | None]:
        """Acquire the exclusive lake lock, yielding a recovery note if an exited holder's lock was cleared."""
        self._require_writable()
        return self._acquire_lock_context()

    @contextlib.contextmanager
    def _acquire_lock_context(self) -> Iterator[str | None]:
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

    def snapshot_dir(self, snapshot_id: str) -> Path:
        validate_snapshot_id(snapshot_id)
        snap_dir = _exact_snapshot_dir(self, snapshot_id)
        if snap_dir is None:
            raise ValueError(f"snapshot not found: {snapshot_id}")
        return snap_dir

    def snapshot_store(self, snapshot_id: str) -> LakeStore:
        return snapshot_store(self, snapshot_id)

    def create_snapshot(self, name: str | None = None, note: str | None = None) -> SnapshotRecord:
        return create_snapshot(self, name=name, note=note)

    def list_snapshots(self) -> SnapshotListing:
        return list_snapshots(self)

    def verify_snapshot(self, snapshot_id: str) -> SnapshotVerification:
        return verify_snapshot(self, snapshot_id)


def replace_with_retry(src: Path, dst: Path) -> None:
    """Move `src` onto `dst`, retrying briefly on transient Windows sharing locks (`PermissionError`)."""
    for delay in (0.1, 0.3, 0.8):
        try:
            os.replace(src, dst)
            return
        except PermissionError:
            time.sleep(delay)
    os.replace(src, dst)


def _holds_recorded_tables(folder: Path, layer_name: str, tables: dict[str, CoreTableRecord]) -> bool:
    for table_record in tables.values():
        for rel_path, recorded_sha256 in table_record.files.items():
            try:
                if compute_file_sha256(folder / Path(rel_path).relative_to(layer_name)) != recorded_sha256:
                    return False
            except OSError:
                return False
    return True


def _holds_recorded_core(lake: LakeStore, folder: Path) -> bool:
    """True when `folder` holds every file `core_state.json` records, each with its recorded checksum."""
    try:
        core_state = lake.load_core_state()
    except ValueError:
        return False
    if core_state is None:
        return False
    return _holds_recorded_tables(folder, lake.core_dir.name, core_state.tables)


def _holds_recorded_features(lake: LakeStore, folder: Path) -> bool:
    try:
        features_state = lake.load_features_state()
    except ValueError:
        return False
    if features_state is None:
        return False
    return _holds_recorded_tables(folder, lake.features_dir.name, features_state.tables)


def _holds_recorded_projections(lake: LakeStore, folder: Path) -> bool:
    try:
        projections_state = lake.load_projections_state()
    except ValueError:
        return False
    if projections_state is None:
        return False
    return _holds_recorded_tables(folder, lake.projections_dir.name, projections_state.tables)


def _recover_interrupted_layer_publish(
    lake: LakeStore,
    layer_dir: Path,
    backup_dir: Path,
    layer_label: str,
    holds_recorded,
) -> str | None:
    if not backup_dir.exists():
        return None
    if layer_dir.exists():
        if holds_recorded(lake, layer_dir) or not holds_recorded(lake, backup_dir):
            shutil.rmtree(backup_dir, ignore_errors=True)
            note = f"removed leftover {backup_dir.name}/ from an interrupted {layer_label} publish"
            logger.warning("%s", note)
            return note
        unrecorded_dir = lake.staging_dir / f"unrecorded_{layer_label}"
        shutil.rmtree(unrecorded_dir, ignore_errors=True)
        unrecorded_dir.parent.mkdir(parents=True, exist_ok=True)
        replace_with_retry(layer_dir, unrecorded_dir)
        try:
            replace_with_retry(backup_dir, layer_dir)
        finally:
            shutil.rmtree(unrecorded_dir, ignore_errors=True)
        note = f"restored {layer_dir.name}/ from {backup_dir.name}/ after interrupted {layer_label} publish"
        logger.warning("%s", note)
        return note
    replace_with_retry(backup_dir, layer_dir)
    note = f"restored {layer_dir.name}/ from {backup_dir.name}/ after interrupted {layer_label} publish"
    logger.warning("%s", note)
    return note


def recover_interrupted_core_publish(lake: LakeStore) -> str | None:
    """Put back the `core/` folder that `core_state.json` records when a `build-core` died while publishing."""
    return _recover_interrupted_layer_publish(lake, lake.core_dir, lake.core_backup_dir, "core", _holds_recorded_core)


def recover_interrupted_features_publish(lake: LakeStore) -> str | None:
    """Put back the `features/` folder that `features_state.json` records when a `build-features` died while publishing."""
    return _recover_interrupted_layer_publish(
        lake, lake.features_dir, lake.features_backup_dir, "features", _holds_recorded_features
    )


def recover_interrupted_projections_publish(lake: LakeStore) -> str | None:
    """Put back the `projections/` folder that `projections_state.json` records when a `build-projections` died while
    publishing."""
    return _recover_interrupted_layer_publish(
        lake, lake.projections_dir, lake.projections_backup_dir, "projections", _holds_recorded_projections
    )


def _recovery_restores_recorded_layer(
    lake: LakeStore, layer_dir: Path, backup_dir: Path, holds_recorded, load_state
) -> bool:
    if not backup_dir.exists() or not holds_recorded(lake, backup_dir):
        return False
    recorded = {rel_path for table in load_state().tables.values() for rel_path in table.files}
    backup_folders = {backup_dir} | {
        backup_dir / Path(rel_path).relative_to(layer_dir.name).parent for rel_path in recorded
    }
    backup_files = {
        lake.relative_posix_path(layer_dir / path.relative_to(backup_dir))
        for folder in backup_folders
        for path in folder.glob("*.parquet")
    }
    if not backup_files <= recorded:
        return False
    return not layer_dir.exists() or not holds_recorded(lake, layer_dir)


def recovery_restores_recorded_core(lake: LakeStore) -> bool:
    """True when `recover_interrupted_core_publish` would put back `_core_backup/` and it holds every file
    `core_state.json` records and no other parquet file at its top level or beside a recorded file, so that `core/` is
    intact once the recovery has run."""
    return _recovery_restores_recorded_layer(
        lake, lake.core_dir, lake.core_backup_dir, _holds_recorded_core, lake.load_core_state
    )


def recovery_restores_recorded_features(lake: LakeStore) -> bool:
    """True when `recover_interrupted_features_publish` would put back `_features_backup/` and it holds every file
    `features_state.json` records and no other parquet file at its top level, so that `features/` is intact once the
    recovery has run."""
    return _recovery_restores_recorded_layer(
        lake, lake.features_dir, lake.features_backup_dir, _holds_recorded_features, lake.load_features_state
    )


def recovery_restores_recorded_projections(lake: LakeStore) -> bool:
    """True when `recover_interrupted_projections_publish` would put back `_projections_backup/` and it holds every
    file `projections_state.json` records and no other parquet file at its top level, so that `projections/` is intact
    once the recovery has run."""
    return _recovery_restores_recorded_layer(
        lake,
        lake.projections_dir,
        lake.projections_backup_dir,
        _holds_recorded_projections,
        lake.load_projections_state,
    )


def list_changed_files(current: dict[str, str], recorded: dict[str, str]) -> list[str]:
    return sorted(path for path in current.keys() | recorded.keys() if current.get(path) != recorded.get(path))


def list_changed_core_inputs(lake: LakeStore, features_state: FeaturesState) -> list[str]:
    """The core files whose checksum in `core_state.json` is not the one `features_state.json` records, sorted.

    Empty when `core_state.json` records the checksums the features were built with, whatever run published them.
    Only the core tables of which `features_state.json` records a file are compared, so a core table it records no file
    of, such as one added after the build, does not count, while a new or missing file of a recorded table does. A core
    file that no longer matches `core_state.json` is damage of the core layer, not a change of it, so it is left to
    `find_core_damage`. A `core_state.json` that cannot be read records no file, so every input counts as changed.
    """
    try:
        core_state = lake.load_core_state()
    except ValueError:
        core_state = None
    published: dict[str, str] = {}
    if core_state is not None:
        for table_record in core_state.tables.values():
            if table_record.files.keys() & features_state.core_inputs.keys():
                published.update(table_record.files)
    return list_changed_files(published, features_state.core_inputs)


def list_changed_features_inputs(lake: LakeStore, projections_state: ProjectionsState) -> list[str]:
    """The feature files whose checksum in `features_state.json` is not the one `projections_state.json` records, sorted."""
    try:
        features_state = lake.load_features_state()
    except ValueError:
        features_state = None
    published: dict[str, str] = {}
    if features_state is not None:
        for table_record in features_state.tables.values():
            if table_record.files.keys() & projections_state.features_inputs.keys():
                published.update(table_record.files)
    return list_changed_files(published, projections_state.features_inputs)


def _is_reparse_link(path: Path) -> bool:
    return path.is_symlink() or path.is_junction()


def _exact_snapshot_dir(lake: LakeStore, snapshot_id: str) -> Path | None:
    if _is_reparse_link(lake.snapshots_dir) or not lake.snapshots_dir.is_dir():
        return None
    for entry in lake.snapshots_dir.iterdir():
        if entry.name == snapshot_id:
            if _is_reparse_link(entry) or not entry.is_dir():
                return None
            return entry
    return None


def _snapshot_id_collides(lake: LakeStore, snapshot_id: str) -> bool:
    if not lake.snapshots_dir.is_dir():
        return False
    if (lake.snapshots_dir / snapshot_id).exists():
        return True
    lowered = snapshot_id.lower()
    return any(entry.name.lower() == lowered for entry in lake.snapshots_dir.iterdir())


def _validate_published_layer_matches_state(
    lake: LakeStore,
    layer_dir: Path,
    tables: dict[str, CoreTableRecord],
    manifest_rel_path: str,
    build_command: str,
) -> list[Path]:
    layer_name = layer_dir.name
    if _is_reparse_link(layer_dir):
        raise ValueError(f"cannot create snapshot: {layer_name}/ is a symlink or junction")
    if not layer_dir.is_dir():
        raise ValueError(f"cannot create snapshot: {layer_name}/ directory is missing; run {build_command} first")
    if not tables:
        raise ValueError(f"cannot create snapshot: {manifest_rel_path} records no {layer_name} tables")

    actual_files: dict[str, Path] = {}
    for path in sorted(layer_dir.rglob("*")):
        rel_posix = lake.relative_posix_path(path)
        if _is_reparse_link(path):
            raise ValueError(f"cannot create snapshot: {rel_posix} is a symlink or junction")
        if path.is_file() and path.suffix == ".parquet":
            actual_files[rel_posix] = path

    if not actual_files:
        raise ValueError(f"cannot create snapshot: {layer_name}/ contains no parquet files; run {build_command} first")

    root_table_names = {path.stem for path in layer_dir.glob("*.parquet") if path.is_file()}
    dir_table_names = {
        subdir.name
        for subdir in layer_dir.iterdir()
        if subdir.is_dir() and any(path.is_file() for path in subdir.glob("*.parquet"))
    }
    if colliding_names := sorted(root_table_names & dir_table_names):
        raise ValueError(f"cannot create snapshot: colliding {layer_name} table name(s): {', '.join(colliding_names)}")

    recorded_files: dict[str, str] = {}
    for table_name, table_record in sorted(tables.items()):
        if not table_record.files:
            raise ValueError(f"cannot create snapshot: {layer_name}/{table_name} has no files in {manifest_rel_path}")
        recorded_files.update(table_record.files)

    for rel_path, expected_sha256 in sorted(recorded_files.items()):
        file_path = actual_files.get(rel_path)
        if file_path is None:
            raise ValueError(f"cannot create snapshot: {rel_path} is missing from {layer_name}/")
        try:
            actual_sha256 = compute_file_sha256(file_path)
        except OSError as error:
            raise ValueError(f"cannot create snapshot: {rel_path} cannot be read ({type(error).__name__})") from error
        if actual_sha256 != expected_sha256:
            raise ValueError(f"cannot create snapshot: {rel_path} does not match {manifest_rel_path}")

    untracked_files = sorted(actual_files.keys() - recorded_files.keys())
    if untracked_files:
        raise ValueError(f"cannot create snapshot: untracked file(s) on disk: {', '.join(untracked_files)}")

    return [actual_files[rel_path] for rel_path in sorted(actual_files)]


def _validate_snapshot_manifest(manifest_path: Path, snapshot_id: str) -> SnapshotRecord:
    if not manifest_path.is_file():
        raise ValueError(f"{manifest_path} is missing")
    try:
        record = SnapshotRecord.model_validate_json(manifest_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        raise ValueError(f"{manifest_path} is damaged: {error}") from error
    if record.snapshot_id != snapshot_id:
        raise ValueError(f"{manifest_path} snapshot_id {record.snapshot_id!r} does not match {snapshot_id!r}")
    return record


def snapshot_store(lake: LakeStore, snapshot_id: str) -> LakeStore:
    """Return a read-only `LakeStore` rooted inside `snapshots/<snapshot_id>/`."""
    snap_dir = lake.snapshot_dir(snapshot_id)
    _validate_snapshot_manifest(snap_dir / "snapshot.json", snapshot_id)
    return LakeStore(snap_dir, read_only=True)


def _validate_ingest_layer(
    layer_dir: Path,
    expected_hashes: dict[str, str | None],
    lake: LakeStore,
) -> tuple[dict[str, str], list[Path]]:
    if _is_reparse_link(layer_dir):
        raise ValueError(f"cannot create snapshot: {layer_dir.name}/ is a symlink or junction")
    actual_files: dict[str, Path] = {}
    if layer_dir.is_dir():
        for path in sorted(layer_dir.rglob("*")):
            rel_posix = lake.relative_posix_path(path)
            if _is_reparse_link(path):
                raise ValueError(f"cannot create snapshot: {rel_posix} is a symlink or junction")
            if path.is_file() and path.suffix == ".parquet":
                actual_files[rel_posix] = path

    actual_hashes: dict[str, str] = {}
    verified_paths: list[Path] = []
    for rel_path, expected_sha256 in sorted(expected_hashes.items()):
        file_path = actual_files.get(rel_path)
        if file_path is None:
            raise ValueError(f"cannot create snapshot: {rel_path} is missing from {layer_dir.name}/")
        try:
            actual_sha256 = compute_file_sha256(file_path)
        except OSError as error:
            raise ValueError(f"cannot create snapshot: {rel_path} cannot be read ({type(error).__name__})") from error
        if expected_sha256 is not None and actual_sha256 != expected_sha256:
            raise ValueError(f"cannot create snapshot: {rel_path} does not match manifest/ingest_manifest.json")
        actual_hashes[rel_path] = actual_sha256
        verified_paths.append(file_path)

    untracked_files = sorted(actual_files.keys() - expected_hashes.keys())
    if untracked_files:
        raise ValueError(f"cannot create snapshot: untracked file(s) on disk: {', '.join(untracked_files)}")
    return actual_hashes, verified_paths


def create_snapshot(lake: LakeStore, name: str | None = None, note: str | None = None) -> SnapshotRecord:
    """Create an immutable consumer snapshot under `snapshots/<snapshot_id>/`."""
    if lake.read_only:
        raise PermissionError(f"{lake.root_dir} is a read-only snapshot store")
    if name is not None:
        validate_snapshot_id(name)
    if not lake.root_dir.is_dir():
        raise ValueError(f"lake directory not found: {lake.root_dir}")

    created_at = utc_now()
    with lake.acquire_lock():
        recover_interrupted_core_publish(lake)
        recover_interrupted_features_publish(lake)
        recover_interrupted_projections_publish(lake)
        if _is_reparse_link(lake.snapshots_dir):
            raise ValueError(f"{lake.snapshots_dir} is a symlink or junction")
        core_state = lake.load_core_state()
        if core_state is None:
            raise ValueError("cannot create snapshot: manifest/core_state.json is missing; run build-core first")
        core_parquet_files = _validate_published_layer_matches_state(
            lake, lake.core_dir, core_state.tables, "manifest/core_state.json", "build-core"
        )

        if _is_reparse_link(lake.features_dir):
            raise ValueError(f"cannot create snapshot: {lake.features_dir.name}/ is a symlink or junction")
        features_state = lake.load_features_state()
        features_parquet_files: list[Path] = []
        include_features_quality_report = False
        if features_state is not None:
            features_parquet_files = _validate_published_layer_matches_state(
                lake, lake.features_dir, features_state.tables, "manifest/features_state.json", "build-features"
            )
            stale_core_inputs = list_changed_core_inputs(lake, features_state)
            if stale_core_inputs:
                raise ValueError(
                    f"cannot create snapshot: features/ is behind core/ ({', '.join(stale_core_inputs)}); "
                    "run build-features first"
                )
            features_quality_report = lake.load_features_quality_report()
            include_features_quality_report = (
                features_quality_report is not None and features_quality_report.run_id == features_state.run_id
            )
        elif lake.features_dir.is_dir() and any(lake.features_dir.rglob("*.parquet")):
            raise ValueError(
                "cannot create snapshot: features/ holds files that manifest/features_state.json does not record; "
                "run build-features first"
            )

        if _is_reparse_link(lake.projections_dir):
            raise ValueError(f"cannot create snapshot: {lake.projections_dir.name}/ is a symlink or junction")
        projections_state = lake.load_projections_state()
        projections_parquet_files: list[Path] = []
        include_projections_quality_report = False
        if projections_state is not None:
            if features_state is None:
                raise ValueError(
                    "cannot create snapshot: projections/ is present without manifest/features_state.json; "
                    "run build-features and build-projections first"
                )
            projections_parquet_files = _validate_published_layer_matches_state(
                lake,
                lake.projections_dir,
                projections_state.tables,
                "manifest/projections_state.json",
                "build-projections",
            )
            stale_features_inputs = list_changed_features_inputs(lake, projections_state)
            if stale_features_inputs:
                raise ValueError(
                    f"cannot create snapshot: projections/ is behind features/ ({', '.join(stale_features_inputs)}); "
                    "run build-projections first"
                )
            projections_quality_report = lake.load_projections_quality_report()
            include_projections_quality_report = (
                projections_quality_report is not None and projections_quality_report.run_id == projections_state.run_id
            )
        elif lake.projections_dir.is_dir() and any(lake.projections_dir.rglob("*.parquet")):
            raise ValueError(
                "cannot create snapshot: projections/ holds files that manifest/projections_state.json does not record; "
                "run build-projections first"
            )

        ingest_manifest_path = lake.manifest_dir / "ingest_manifest.json"
        if not ingest_manifest_path.is_file():
            raise ValueError("cannot create snapshot: manifest/ingest_manifest.json is missing; run update first")
        ingest_manifest = lake.load_ingest_manifest()
        expected_clean: dict[str, str | None] = {}
        expected_set_aside: dict[str, str | None] = {}
        for entry in ingest_manifest.values():
            clean_rel = f"{lake.clean_dir.name}/{entry['dataset']}/{entry['filename']}"
            expected_clean[clean_rel] = entry["clean_sha256"]
            if entry["set_aside_rows"] or entry.get("set_aside_sha256"):
                set_aside_rel = f"{lake.set_aside_dir.name}/{entry['dataset']}/{entry['filename']}"
                expected_set_aside[set_aside_rel] = entry.get("set_aside_sha256") or None

        actual_clean_hashes, clean_files = _validate_ingest_layer(lake.clean_dir, expected_clean, lake)
        _, set_aside_files = _validate_ingest_layer(lake.set_aside_dir, expected_set_aside, lake)
        stale_clean_inputs = list_changed_files(actual_clean_hashes, core_state.clean_inputs)
        if stale_clean_inputs:
            raise ValueError(
                f"cannot create snapshot: core/ is behind clean/ ({', '.join(stale_clean_inputs)}); run build-core first"
            )

        quality_report = lake.load_quality_report()
        include_quality_report = quality_report is not None and quality_report.run_id == core_state.run_id

        if name is not None:
            snapshot_id = name
            if _snapshot_id_collides(lake, snapshot_id):
                raise ValueError(f"snapshot {snapshot_id!r} already exists")
        else:
            snapshot_id = ""
            for _ in range(16):
                candidate = f"snap_{created_at:%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:4]}"
                if not _snapshot_id_collides(lake, candidate):
                    snapshot_id = candidate
                    break
            if not snapshot_id:
                raise ValueError("could not allocate a unique snapshot id")

        source_files: list[Path] = [
            *core_parquet_files,
            *features_parquet_files,
            *projections_parquet_files,
            *clean_files,
            *set_aside_files,
        ]
        manifest_names_to_copy = list(_SNAPSHOT_MANIFEST_FILES)
        if features_state is not None:
            manifest_names_to_copy.append("features_state.json")
            if include_features_quality_report:
                manifest_names_to_copy.append("features_quality_report.json")
        if projections_state is not None:
            manifest_names_to_copy.append("projections_state.json")
            if include_projections_quality_report:
                manifest_names_to_copy.append("projections_quality_report.json")
        for manifest_name in manifest_names_to_copy:
            if manifest_name == "quality_report.json" and not include_quality_report:
                continue
            manifest_path = lake.manifest_dir / manifest_name
            if manifest_path.is_file():
                source_files.append(manifest_path)

        shutil.rmtree(lake.staging_dir, ignore_errors=True)
        staged_dir = lake.staging_dir / f"snap_{created_at:%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:4]}"
        try:
            staged_dir.mkdir(parents=True, exist_ok=True)
            entries: list[SnapshotFileEntry] = []
            for src_path in source_files:
                rel_posix = lake.relative_posix_path(src_path)
                dst_path = staged_dir / rel_posix
                dst_path.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(src_path, dst_path)
                entries.append(
                    SnapshotFileEntry(
                        relative_path=rel_posix,
                        size_bytes=dst_path.stat().st_size,
                        sha256=compute_file_sha256(dst_path),
                    )
                )
            entries.sort(key=lambda entry: entry.relative_path)
            record = SnapshotRecord(
                snapshot_id=snapshot_id,
                created_at=format_utc_iso(created_at),
                core_run_id=core_state.run_id,
                core_built_at=core_state.built_at,
                features_run_id=features_state.run_id if features_state is not None else None,
                features_built_at=features_state.built_at if features_state is not None else None,
                projections_run_id=projections_state.run_id if projections_state is not None else None,
                projections_built_at=projections_state.built_at if projections_state is not None else None,
                code_sha256=core_state.code_sha256,
                features_code_sha256=features_state.code_sha256 if features_state is not None else None,
                projections_code_sha256=projections_state.code_sha256 if projections_state is not None else None,
                note=note,
                file_count=len(entries),
                total_bytes=sum(entry.size_bytes for entry in entries),
                files=entries,
            )
            snapshot_manifest_path = staged_dir / "snapshot.json"
            with open(snapshot_manifest_path, "w", encoding="utf-8") as file_handle:
                file_handle.write(json.dumps(record.model_dump(), indent=1, sort_keys=True))
                file_handle.flush()
                os.fsync(file_handle.fileno())
            lake.snapshots_dir.mkdir(parents=True, exist_ok=True)
            replace_with_retry(staged_dir, lake.snapshots_dir / snapshot_id)
        finally:
            shutil.rmtree(lake.staging_dir, ignore_errors=True)
    if not include_quality_report:
        logger.warning(
            "snapshot %s holds no quality report: manifest/quality_report.json is not the one core run %s wrote",
            snapshot_id,
            core_state.run_id,
        )
    if features_state is not None and not include_features_quality_report:
        logger.warning(
            "snapshot %s holds no features quality report: manifest/features_quality_report.json is not the one "
            "features run %s wrote",
            snapshot_id,
            features_state.run_id,
        )
    if projections_state is not None and not include_projections_quality_report:
        logger.warning(
            "snapshot %s holds no projections quality report: manifest/projections_quality_report.json is not the one "
            "projections run %s wrote",
            snapshot_id,
            projections_state.run_id,
        )
    return record


def list_snapshots(lake: LakeStore) -> SnapshotListing:
    """The snapshots in `snapshots/` sorted by `(created_at, snapshot_id)`, and each folder there that cannot be read
    as one, with the reason. Raises only when `snapshots/` is a symlink or junction."""
    if _is_reparse_link(lake.snapshots_dir):
        raise ValueError(f"{lake.snapshots_dir} is a symlink or junction")
    if not lake.snapshots_dir.is_dir():
        return SnapshotListing(records=[])
    records: list[SnapshotRecord] = []
    unreadable: dict[str, str] = {}
    for child in sorted(lake.snapshots_dir.iterdir()):
        if not child.is_dir() or _is_reparse_link(child):
            continue
        try:
            validate_snapshot_id(child.name)
            records.append(_validate_snapshot_manifest(child / "snapshot.json", child.name))
        except ValueError as error:
            unreadable[child.name] = str(error)
    records.sort(key=lambda item: (item.created_at, item.snapshot_id))
    return SnapshotListing(records=records, unreadable=unreadable)


def verify_snapshot(lake: LakeStore, snapshot_id: str) -> SnapshotVerification:
    """Verify `snapshots/<snapshot_id>/` against its `snapshot.json` manifest and checksums."""
    validate_snapshot_id(snapshot_id)
    snap_dir = _exact_snapshot_dir(lake, snapshot_id)
    if snap_dir is None:
        return SnapshotVerification(
            snapshot_id=snapshot_id,
            valid=False,
            checked_file_count=0,
            errors=[f"snapshot {snapshot_id!r} does not exist"],
        )
    manifest_path = snap_dir / "snapshot.json"
    if not manifest_path.is_file():
        return SnapshotVerification(
            snapshot_id=snapshot_id,
            valid=False,
            checked_file_count=0,
            errors=[f"snapshot {snapshot_id!r} is missing snapshot.json"],
        )
    try:
        record = SnapshotRecord.model_validate_json(manifest_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        return SnapshotVerification(
            snapshot_id=snapshot_id,
            valid=False,
            checked_file_count=0,
            errors=[f"snapshot {snapshot_id!r} has corrupt snapshot.json: {error}"],
        )

    errors: list[str] = []
    if record.snapshot_id != snapshot_id:
        errors.append(f"snapshot.json records snapshot_id {record.snapshot_id!r}, expected {snapshot_id!r}")
    if record.file_count != len(record.files):
        errors.append(f"snapshot.json records file_count={record.file_count}, found {len(record.files)} entries")
    actual_total_bytes = sum(entry.size_bytes for entry in record.files)
    if record.total_bytes != actual_total_bytes:
        errors.append(f"snapshot.json records total_bytes={record.total_bytes}, sum is {actual_total_bytes}")

    actual_files: dict[str, Path] = {}
    reparse_links: set[str] = set()
    for path in sorted(snap_dir.rglob("*")):
        rel_posix = path.relative_to(snap_dir).as_posix()
        if _is_reparse_link(path):
            reparse_links.add(rel_posix)
            errors.append(f"{rel_posix}: symlink or junction is not allowed in snapshot")
        elif path.is_file() and rel_posix != "snapshot.json":
            actual_files[rel_posix] = path

    for entry in record.files:
        file_path = actual_files.get(entry.relative_path)
        if file_path is None:
            if entry.relative_path not in reparse_links:
                if _is_reparse_link(snap_dir / entry.relative_path):
                    errors.append(f"{entry.relative_path}: symlink or junction is not allowed in snapshot")
                else:
                    errors.append(f"{entry.relative_path}: missing file in snapshot")
            continue
        try:
            actual_size = file_path.stat().st_size
            actual_sha256 = compute_file_sha256(file_path)
        except OSError as error:
            errors.append(f"{entry.relative_path}: file cannot be read ({type(error).__name__})")
            continue
        if actual_size != entry.size_bytes:
            errors.append(f"{entry.relative_path}: size {actual_size} bytes does not match recorded {entry.size_bytes}")
        if actual_sha256 != entry.sha256:
            errors.append(f"{entry.relative_path}: checksum does not match recorded sha256")

    for rel_posix in sorted(actual_files.keys() - {entry.relative_path for entry in record.files}):
        errors.append(f"{rel_posix}: unexpected file in snapshot")

    return SnapshotVerification(
        snapshot_id=snapshot_id,
        valid=not errors,
        checked_file_count=len(record.files),
        errors=errors,
        record=record,
    )
