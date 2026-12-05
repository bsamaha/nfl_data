"""Where things live on disk, per-resource locks, code fingerprints, and consumer snapshots.

<root>/bronze/nflverse/raw/<dataset>/<stem>/<upstream time>_<sha12>.parquet   raw snapshots (`raw_history: all`)
<root>/bronze/nflverse/clean/<dataset>/<filename>                              latest version, contract applied
<root>/bronze/nflverse/set_aside/<dataset>/<filename>                          rows set aside for a null key
<root>/bronze/markets/_spool/capture.sqlite                                    hot SQLite WAL spool for market streams
<root>/bronze/markets/_spool/blobs/<sha[:2]>/<sha>.zst                         content-addressed Zstd payload blobs
<root>/bronze/markets/<table>/source=<src>/dt=<YYYY-MM-DD>/hr=<HH>/part_*.parquet  compacted market stream tables
<root>/silver/nfl/                                                             joined, normalized Silver NFL tables
<root>/silver/markets/                                                         normalized Silver market tables
<root>/gold/features/                                                          pre-kickoff feature and target tables
<root>/gold/projections/                                                       walk-forward pre-kickoff projections
<root>/snapshots/<snapshot_id>/                                                frozen, immutable consumer snapshots
<root>/manifest/ingest_manifest.json                                           what each clean file was built from
<root>/manifest/core_state.json                                                published Silver NFL build record
<root>/manifest/quality_report.json                                            checks and changes of Silver NFL build
<root>/manifest/features_state.json                                            published Gold features build record
<root>/manifest/features_quality_report.json                                   checks and changes of Gold features build
<root>/manifest/projections_state.json                                         published Gold projections build record
<root>/manifest/projections_quality_report.json                                checks and changes of Gold projections
<root>/manifest/listing_cache.json                                             cached GitHub release pages with ETags
<root>/manifest/runs.jsonl                                                     one line per ingest run
<root>/_locks/<resource>.lock                                                  per-resource PID lock
<root>/_staging/<run_id>/                                                      per-run staging directory
<root>/_silver_nfl_backup/                                                     previous Silver NFL tables during swap
<root>/_gold_features_backup/                                                  previous Gold feature tables during swap
<root>/_gold_projections_backup/                                               previous Gold projections during swap
<root>/_quarantine/raw/...                                                     damaged raw snapshots moved aside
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
import sqlite3
import time
import uuid
from collections.abc import Iterator, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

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
_LOCK_RESOURCE_PATTERN = re.compile(r"^[a-z0-9_]+$")
_SNAPSHOT_MANIFEST_FILES = ("core_state.json", "ingest_manifest.json", "quality_report.json")
_PACKAGE_DIR = Path(__file__).resolve().parent.parent

LakeRelativePath = str
Sha256Hex = str


class LakeLocked(RuntimeError):
    pass


def compute_file_sha256(file_path: Path) -> str:
    with open(file_path, "rb") as file_handle:
        return hashlib.file_digest(file_handle, "sha256").hexdigest()


def _hash_relative_files(package_dir: Path, file_paths: Sequence[Path]) -> str:
    repo_root = package_dir.parent
    digest = hashlib.sha256()
    for file_path in sorted(set(file_paths), key=lambda path: path.relative_to(repo_root).as_posix()):
        rel_posix = file_path.relative_to(repo_root).as_posix()
        digest.update(rel_posix.encode() + b"\0" + file_path.read_bytes().replace(b"\r\n", b"\n") + b"\0")
    return digest.hexdigest()


def SILVER_NFL_CODE_PATHS(package_dir: Path = _PACKAGE_DIR) -> tuple[Path, ...]:
    """Ordered paths hashed for `silver/nfl` builds: Silver NFL modules, shared platform modules, and DraftKings rules."""
    paths: list[Path] = [
        *sorted((package_dir / "silver" / "nfl").glob("*.py")),
        *(package_dir / "platform" / name for name in ("sql.py", "store.py", "changes.py", "draftkings.py")),
        package_dir.parent / "catalog" / "draftkings.yml",
    ]
    return tuple(sorted(set(paths), key=lambda path: path.relative_to(package_dir.parent).as_posix()))


def GOLD_FEATURES_CODE_PATHS(package_dir: Path = _PACKAGE_DIR) -> tuple[Path, ...]:
    """Ordered paths hashed for `gold/features` builds (`draftkings.yml` is tracked separately in `FeaturesState`)."""
    silver_py = [path for path in SILVER_NFL_CODE_PATHS(package_dir) if path.suffix == ".py"]
    feature_py = sorted((package_dir / "gold" / "features").glob("*.py"))
    return tuple(sorted({*silver_py, *feature_py}, key=lambda path: path.relative_to(package_dir.parent).as_posix()))


def GOLD_PROJECTIONS_CODE_PATHS(package_dir: Path = _PACKAGE_DIR) -> tuple[Path, ...]:
    """Ordered paths hashed for `gold/projections` builds."""
    feature_py = list(GOLD_FEATURES_CODE_PATHS(package_dir))
    projection_py = sorted((package_dir / "gold" / "projections").glob("*.py"))
    return tuple(
        sorted({*feature_py, *projection_py}, key=lambda path: path.relative_to(package_dir.parent).as_posix())
    )


def SILVER_MARKETS_CODE_PATHS(package_dir: Path = _PACKAGE_DIR) -> tuple[Path, ...]:
    """Ordered paths hashed for `silver/markets` builds (decoupled from `bronze/streams` and `silver/nfl`)."""
    market_py = sorted((package_dir / "silver" / "markets").glob("*.py"))
    shared_py = [package_dir / "platform" / name for name in ("sql.py", "store.py", "changes.py")]
    return tuple(sorted({*market_py, *shared_py}, key=lambda path: path.relative_to(package_dir.parent).as_posix()))


def GOLD_MARKET_SIGNALS_CODE_PATHS(package_dir: Path = _PACKAGE_DIR) -> tuple[Path, ...]:
    """Ordered paths hashed for `gold/market_signals` builds."""
    silver_py = list(SILVER_MARKETS_CODE_PATHS(package_dir))
    signals_py = sorted((package_dir / "gold" / "market_signals").glob("*.py"))
    return tuple(sorted({*silver_py, *signals_py}, key=lambda path: path.relative_to(package_dir.parent).as_posix()))


def hash_silver_nfl_code(package_dir: Path = _PACKAGE_DIR) -> str:
    """SHA-256 over Silver NFL modules, shared platform runtime helpers, and `catalog/draftkings.yml`."""
    return _hash_relative_files(package_dir, SILVER_NFL_CODE_PATHS(package_dir))


hash_core_code = hash_silver_nfl_code


def hash_features_code(package_dir: Path = _PACKAGE_DIR) -> str:
    """SHA-256 over the modules executed by `gold build features`."""
    return _hash_relative_files(package_dir, GOLD_FEATURES_CODE_PATHS(package_dir))


def hash_projections_code(package_dir: Path = _PACKAGE_DIR) -> str:
    """SHA-256 over the modules executed by `gold build projections`."""
    return _hash_relative_files(package_dir, GOLD_PROJECTIONS_CODE_PATHS(package_dir))


def hash_silver_markets_code(package_dir: Path = _PACKAGE_DIR) -> str:
    """SHA-256 over the modules executed by `silver build markets`."""
    return _hash_relative_files(package_dir, SILVER_MARKETS_CODE_PATHS(package_dir))


def hash_gold_market_signals_code(package_dir: Path = _PACKAGE_DIR) -> str:
    """SHA-256 over the modules executed by `gold build market-signals`."""
    return _hash_relative_files(package_dir, GOLD_MARKET_SIGNALS_CODE_PATHS(package_dir))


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


def _validate_lock_resource(resource: str) -> str:
    if not isinstance(resource, str) or not _LOCK_RESOURCE_PATTERN.fullmatch(resource):
        raise ValueError(f"invalid lock resource: {resource!r}")
    return resource


class _CoreRecord(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)


class CoreTableRecord(_CoreRecord):
    rows: int = Field(ge=0)
    files: dict[LakeRelativePath, Sha256Hex]


class CoreState(_CoreRecord):
    """What `manifest/core_state.json` holds: one Silver NFL build, what it read and what it published.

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
    """What `manifest/features_state.json` holds: one Gold feature build, the checksums of the Silver NFL files it read,
    of the DraftKings rules and of the feature code, the DuckDB version that built it, and what it published.

    `core_run_id` is the Silver NFL run that was published when the features were built. Whether they are behind the
    Silver NFL tables is judged by `core_inputs`, not by it, because a rebuild that rewrites the same files publishes
    them under a new run ID.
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
    """What `manifest/projections_state.json` holds: one Gold projection build, the checksums of the feature files it
    read, the DraftKings rules and projection code fingerprints, model identity, NumPy version, and what it published.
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


class MarketsSilverState(_CoreRecord):
    """What `manifest/markets_silver_state.json` holds: one Silver markets build, its Bronze/Silver NFL inputs, and tables."""

    run_id: str
    built_at: str
    bronze_market_inputs: dict[LakeRelativePath, Sha256Hex]
    silver_nfl_inputs: dict[LakeRelativePath, Sha256Hex]
    tables: dict[str, CoreTableRecord]
    code_sha256: Sha256Hex = ""


class MarketSignalsState(_CoreRecord):
    """What `manifest/market_signals_state.json` holds: one Gold market signals build, its Silver inputs, and tables."""

    run_id: str
    built_at: str
    markets_silver_run_id: str
    markets_silver_inputs: dict[LakeRelativePath, Sha256Hex]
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
    """What a `*_quality_report.json` manifest holds about the published build: its checks, the share of empty values in
    chosen columns, and what it changed against the build published before it.
    """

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
    snapshot_format: Literal["legacy_full", "medallion_lean"] = "medallion_lean"
    core_run_id: str | None = None
    core_built_at: str | None = None
    features_run_id: str | None = None
    features_built_at: str | None = None
    projections_run_id: str | None = None
    projections_built_at: str | None = None
    code_sha256: Sha256Hex = ""
    features_code_sha256: Sha256Hex | None = None
    projections_code_sha256: Sha256Hex | None = None
    bronze_clean_checksums: dict[LakeRelativePath, Sha256Hex] = Field(default_factory=dict)
    bronze_set_aside_checksums: dict[LakeRelativePath, Sha256Hex] = Field(default_factory=dict)
    bronze_market_watermarks: dict[str, dict[str, object]] = Field(default_factory=dict)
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
        self.bronze_dir = self.root_dir / "bronze"
        self.bronze_nflverse_dir = self.bronze_dir / "nflverse"
        self.raw_dir = self.bronze_nflverse_dir / "raw"
        self.clean_dir = self.bronze_nflverse_dir / "clean"
        self.set_aside_dir = self.bronze_nflverse_dir / "set_aside"
        self.markets_dir = self.bronze_dir / "markets"
        self.markets_spool_dir = self.markets_dir / "_spool"
        self.markets_spool_db_path = self.markets_spool_dir / "capture.sqlite"
        self.markets_spool_blobs_dir = self.markets_spool_dir / "blobs"
        self.silver_dir = self.root_dir / "silver"
        self.silver_nfl_dir = self.silver_dir / "nfl"
        self.silver_markets_dir = self.silver_dir / "markets"
        self.gold_dir = self.root_dir / "gold"
        self.gold_features_dir = self.gold_dir / "features"
        self.gold_projections_dir = self.gold_dir / "projections"
        self.gold_market_signals_dir = self.gold_dir / "market_signals"
        self.snapshots_dir = self.root_dir / "snapshots"
        self.manifest_dir = self.root_dir / "manifest"
        self.locks_dir = self.root_dir / "_locks"
        self.staging_dir = self.root_dir / "_staging"
        self.silver_nfl_backup_dir = self.root_dir / "_silver_nfl_backup"
        self.silver_markets_backup_dir = self.root_dir / "_silver_markets_backup"
        self.gold_features_backup_dir = self.root_dir / "_gold_features_backup"
        self.gold_projections_backup_dir = self.root_dir / "_gold_projections_backup"
        self.gold_market_signals_backup_dir = self.root_dir / "_gold_market_signals_backup"
        self.quarantine_dir = self.root_dir / "_quarantine"

    @property
    def core_dir(self) -> Path:
        return self.silver_nfl_dir

    @property
    def features_dir(self) -> Path:
        return self.gold_features_dir

    @property
    def projections_dir(self) -> Path:
        return self.gold_projections_dir

    @property
    def core_backup_dir(self) -> Path:
        return self.silver_nfl_backup_dir

    @property
    def features_backup_dir(self) -> Path:
        return self.gold_features_backup_dir

    @property
    def projections_backup_dir(self) -> Path:
        return self.gold_projections_backup_dir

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

    def lock_path(self, resource: str = "nflverse") -> Path:
        return self.locks_dir / f"{_validate_lock_resource(resource)}.lock"

    def lock_takeover_path(self, resource: str = "nflverse") -> Path:
        return self.locks_dir / f"{_validate_lock_resource(resource)}.lock.takeover"

    def is_lock_held(self, resource: str) -> bool:
        lock_file = self.lock_path(resource)
        if not lock_file.exists():
            return False
        try:
            lock_info = json.loads(lock_file.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return False
        except OSError, ValueError:
            return True
        if not isinstance(lock_info, dict):
            return True
        return _lock_holder_is_running(lock_info)

    def list_active_lock_resources(self) -> list[str]:
        if not self.locks_dir.is_dir():
            return []
        active: list[str] = []
        for entry in sorted(self.locks_dir.glob("*.lock")):
            resource = entry.stem
            if _LOCK_RESOURCE_PATTERN.fullmatch(resource) and self.is_lock_held(resource):
                active.append(resource)
        return active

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
        """The record of the published Silver NFL build, or None when Silver NFL tables have not been built."""
        state_path = self.manifest_dir / "core_state.json"
        if not state_path.exists():
            return None
        try:
            return CoreState.model_validate_json(state_path.read_text(encoding="utf-8"))
        except ValueError as error:
            raise ValueError(
                f"{state_path} is not a record that silver build nfl writes; run silver build nfl to replace it"
            ) from error

    def save_core_state(self, core_state: CoreState) -> None:
        self._require_writable()
        self._write_json_manifest("core_state.json", core_state.model_dump())

    def load_quality_report(self) -> QualityReport | None:
        """The quality report of the published Silver NFL build, or None when there is none."""
        report_path = self.manifest_dir / "quality_report.json"
        if not report_path.exists():
            return None
        try:
            return QualityReport.model_validate_json(report_path.read_text(encoding="utf-8"))
        except ValueError as error:
            raise ValueError(
                f"{report_path} is not a quality report written by silver build nfl; run silver build nfl to replace it"
            ) from error

    def save_quality_report(self, quality_report: QualityReport) -> None:
        self._require_writable()
        self._write_json_manifest("quality_report.json", quality_report.model_dump())

    def load_features_state(self) -> FeaturesState | None:
        """The record of the published Gold feature build, or None when Gold feature tables have not been built."""
        state_path = self.manifest_dir / "features_state.json"
        if not state_path.exists():
            return None
        try:
            return FeaturesState.model_validate_json(state_path.read_text(encoding="utf-8"))
        except ValueError as error:
            raise ValueError(
                f"{state_path} is not a record that gold build features writes; run gold build features to replace it"
            ) from error

    def save_features_state(self, features_state: FeaturesState) -> None:
        self._require_writable()
        self._write_json_manifest("features_state.json", features_state.model_dump())

    def load_features_quality_report(self) -> QualityReport | None:
        """The quality report of the published Gold feature build, or None when there is none."""
        report_path = self.manifest_dir / "features_quality_report.json"
        if not report_path.exists():
            return None
        try:
            return QualityReport.model_validate_json(report_path.read_text(encoding="utf-8"))
        except ValueError as error:
            raise ValueError(
                f"{report_path} is not a quality report written by gold build features; "
                "run gold build features to replace it"
            ) from error

    def save_features_quality_report(self, quality_report: QualityReport) -> None:
        self._require_writable()
        self._write_json_manifest("features_quality_report.json", quality_report.model_dump())

    def load_projections_state(self) -> ProjectionsState | None:
        """The record of the published Gold projection build, or None when Gold projection tables have not been built."""
        state_path = self.manifest_dir / "projections_state.json"
        if not state_path.exists():
            return None
        try:
            return ProjectionsState.model_validate_json(state_path.read_text(encoding="utf-8"))
        except ValueError as error:
            raise ValueError(
                f"{state_path} is not a record that gold build projections writes; "
                "run gold build projections to replace it"
            ) from error

    def save_projections_state(self, projections_state: ProjectionsState) -> None:
        self._require_writable()
        self._write_json_manifest("projections_state.json", projections_state.model_dump())

    def load_projections_quality_report(self) -> QualityReport | None:
        """The quality report of the published Gold projection build, or None when there is none."""
        report_path = self.manifest_dir / "projections_quality_report.json"
        if not report_path.exists():
            return None
        try:
            return QualityReport.model_validate_json(report_path.read_text(encoding="utf-8"))
        except ValueError as error:
            raise ValueError(
                f"{report_path} is not a quality report written by gold build projections; "
                "run gold build projections to replace it"
            ) from error

    def save_projections_quality_report(self, quality_report: QualityReport) -> None:
        self._require_writable()
        self._write_json_manifest("projections_quality_report.json", quality_report.model_dump())

    def load_markets_silver_state(self) -> MarketsSilverState | None:
        """The record of the published Silver markets build, or None when Silver markets have not been built."""
        state_path = self.manifest_dir / "markets_silver_state.json"
        if not state_path.exists():
            return None
        try:
            return MarketsSilverState.model_validate_json(state_path.read_text(encoding="utf-8"))
        except ValueError as error:
            raise ValueError(
                f"{state_path} is not a record written by silver build markets; run silver build markets to replace it"
            ) from error

    def save_markets_silver_state(self, state: MarketsSilverState) -> None:
        self._require_writable()
        self._write_json_manifest("markets_silver_state.json", state.model_dump())

    def load_markets_quality_report(self) -> QualityReport | None:
        """The quality report of the published Silver markets build, or None when absent."""
        report_path = self.manifest_dir / "markets_quality_report.json"
        if not report_path.exists():
            return None
        try:
            return QualityReport.model_validate_json(report_path.read_text(encoding="utf-8"))
        except ValueError as error:
            raise ValueError(
                f"{report_path} is not a quality report written by silver build markets; "
                "run silver build markets to replace it"
            ) from error

    def save_markets_quality_report(self, quality_report: QualityReport) -> None:
        self._require_writable()
        self._write_json_manifest("markets_quality_report.json", quality_report.model_dump())

    def load_market_signals_state(self) -> MarketSignalsState | None:
        """The record of the published Gold market signals build, or None when not yet built."""
        state_path = self.manifest_dir / "market_signals_state.json"
        if not state_path.exists():
            return None
        try:
            return MarketSignalsState.model_validate_json(state_path.read_text(encoding="utf-8"))
        except ValueError as error:
            raise ValueError(
                f"{state_path} is not a record written by gold build market-signals; "
                "run gold build market-signals to replace it"
            ) from error

    def save_market_signals_state(self, state: MarketSignalsState) -> None:
        self._require_writable()
        self._write_json_manifest("market_signals_state.json", state.model_dump())

    def load_market_signals_quality_report(self) -> QualityReport | None:
        """The quality report of the published Gold market signals build, or None when absent."""
        report_path = self.manifest_dir / "market_signals_quality_report.json"
        if not report_path.exists():
            return None
        try:
            return QualityReport.model_validate_json(report_path.read_text(encoding="utf-8"))
        except ValueError as error:
            raise ValueError(
                f"{report_path} is not a quality report written by gold build market-signals; "
                "run gold build market-signals to replace it"
            ) from error

    def save_market_signals_quality_report(self, quality_report: QualityReport) -> None:
        self._require_writable()
        self._write_json_manifest("market_signals_quality_report.json", quality_report.model_dump())

    def _write_json_manifest(self, filename: str, payload: dict) -> None:
        self.manifest_dir.mkdir(parents=True, exist_ok=True)
        dest_path = self.manifest_dir / filename
        temp_path = self.manifest_dir / f"{filename}.tmp"
        with open(temp_path, "w", encoding="utf-8") as file_handle:
            file_handle.write(json.dumps(payload, indent=1, sort_keys=True))
            file_handle.flush()
            os.fsync(file_handle.fileno())
        replace_with_retry(temp_path, dest_path)

    def _format_lock_holder(self, resource: str) -> str:
        """' (pid N since T)' as written by the process holding the lock, or '' if the file does not say."""
        try:
            lock_info = json.loads(self.lock_path(resource).read_text(encoding="utf-8"))
            return f" (pid {lock_info['pid']} since {lock_info['started']})"
        except OSError, ValueError, KeyError, TypeError:
            return ""

    def _clear_lock_of_exited_process(self, resource: str) -> str | None:
        # Hold an exclusive takeover file while clearing the stale lock so two starters cannot race and delete
        # the new lock the winner just created.
        takeover_path = self.lock_takeover_path(resource)
        lock_file_path = self.lock_path(resource)
        try:
            os.close(os.open(takeover_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY))
        except FileExistsError:
            return None
        try:
            lock_info = json.loads(lock_file_path.read_text(encoding="utf-8"))
            if not isinstance(lock_info, dict) or not isinstance(lock_info.get("pid"), int):
                return None
            if _lock_holder_is_running(lock_info):
                return None
            lock_file_path.unlink(missing_ok=True)
            started = lock_info.get("started")
            since = f" since {started}" if isinstance(started, str) and started else ""
            note = f"cleared stale {resource} lock left by exited process (pid {lock_info['pid']}{since})"
            logger.warning("%s", note)
            return note
        except OSError, ValueError:
            return None
        finally:
            takeover_path.unlink(missing_ok=True)

    def acquire_lock(self, resource: str = "nflverse") -> contextlib.AbstractContextManager[str | None]:
        """Acquire the exclusive lock for `resource`, yielding a note if an exited holder's lock was cleared."""
        self._require_writable()
        _validate_lock_resource(resource)
        return self._acquire_lock_context(resource)

    @contextlib.contextmanager
    def _acquire_lock_context(self, resource: str) -> Iterator[str | None]:
        self.locks_dir.mkdir(parents=True, exist_ok=True)
        lock_file_path = self.lock_path(resource)
        lock_note: str | None = None
        try:
            lock_fd = os.open(lock_file_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        except FileExistsError:
            try:
                lock_note = self._clear_lock_of_exited_process(resource)
                if lock_note is None:
                    raise FileExistsError
                lock_fd = os.open(lock_file_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            except FileExistsError:
                raise LakeLocked(
                    f"{lock_file_path} exists{self._format_lock_holder(resource)}: another {resource} operation is "
                    f"running, or one was killed. If none is running, clear it with "
                    f"`python -m nfl_lake unlock --resource {resource}`."
                ) from None
        try:
            with os.fdopen(lock_fd, "w") as lock_file:
                payload: dict[str, object] = {
                    "pid": os.getpid(),
                    "started": format_utc_iso(utc_now()),
                    "host": socket.gethostname(),
                    "resource": resource,
                }
                if os.name == "nt":
                    _, created_100ns = _windows_process_state(os.getpid())
                    if created_100ns is not None:
                        payload["process_created_100ns"] = created_100ns
                lock_file.write(json.dumps(payload))
            yield lock_note
        finally:
            lock_file_path.unlink(missing_ok=True)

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


def _holds_recorded_tables(folder: Path, layer_rel_prefix: str, tables: dict[str, CoreTableRecord]) -> bool:
    for table_record in tables.values():
        for rel_path, recorded_sha256 in table_record.files.items():
            try:
                relative_file = Path(rel_path).relative_to(layer_rel_prefix)
                if compute_file_sha256(folder / relative_file) != recorded_sha256:
                    return False
            except OSError, ValueError:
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
    return _holds_recorded_tables(folder, lake.relative_posix_path(lake.silver_nfl_dir), core_state.tables)


def _holds_recorded_features(lake: LakeStore, folder: Path) -> bool:
    try:
        features_state = lake.load_features_state()
    except ValueError:
        return False
    if features_state is None:
        return False
    return _holds_recorded_tables(folder, lake.relative_posix_path(lake.gold_features_dir), features_state.tables)


def _holds_recorded_projections(lake: LakeStore, folder: Path) -> bool:
    try:
        projections_state = lake.load_projections_state()
    except ValueError:
        return False
    if projections_state is None:
        return False
    return _holds_recorded_tables(folder, lake.relative_posix_path(lake.gold_projections_dir), projections_state.tables)


def _holds_recorded_markets_silver(lake: LakeStore, folder: Path) -> bool:
    try:
        state = lake.load_markets_silver_state()
    except ValueError:
        return False
    if state is None:
        return False
    return _holds_recorded_tables(folder, lake.relative_posix_path(lake.silver_markets_dir), state.tables)


def _holds_recorded_market_signals(lake: LakeStore, folder: Path) -> bool:
    try:
        state = lake.load_market_signals_state()
    except ValueError:
        return False
    if state is None:
        return False
    return _holds_recorded_tables(folder, lake.relative_posix_path(lake.gold_market_signals_dir), state.tables)


def _recover_interrupted_layer_publish(
    lake: LakeStore,
    layer_dir: Path,
    backup_dir: Path,
    layer_label: str,
    holds_recorded,
) -> str | None:
    if not backup_dir.exists():
        return None
    layer_rel = lake.relative_posix_path(layer_dir)
    if layer_dir.exists():
        if holds_recorded(lake, layer_dir) or not holds_recorded(lake, backup_dir):
            shutil.rmtree(backup_dir, ignore_errors=True)
            note = f"removed leftover {backup_dir.name}/ from an interrupted {layer_label} publish"
            logger.warning("%s", note)
            return note
        unrecorded_dir = lake.staging_dir / f"unrecorded_{layer_label.replace('/', '_')}_{uuid.uuid4().hex[:8]}"
        shutil.rmtree(unrecorded_dir, ignore_errors=True)
        unrecorded_dir.parent.mkdir(parents=True, exist_ok=True)
        replace_with_retry(layer_dir, unrecorded_dir)
        try:
            replace_with_retry(backup_dir, layer_dir)
        finally:
            shutil.rmtree(unrecorded_dir, ignore_errors=True)
        note = f"restored {layer_rel}/ from {backup_dir.name}/ after interrupted {layer_label} publish"
        logger.warning("%s", note)
        return note
    layer_dir.parent.mkdir(parents=True, exist_ok=True)
    replace_with_retry(backup_dir, layer_dir)
    note = f"restored {layer_rel}/ from {backup_dir.name}/ after interrupted {layer_label} publish"
    logger.warning("%s", note)
    return note


def recover_interrupted_core_publish(lake: LakeStore) -> str | None:
    """Put back `silver/nfl/` recorded in `core_state.json` when `silver build nfl` died while publishing."""
    return _recover_interrupted_layer_publish(
        lake, lake.silver_nfl_dir, lake.silver_nfl_backup_dir, "silver/nfl", _holds_recorded_core
    )


recover_interrupted_silver_nfl_publish = recover_interrupted_core_publish


def recover_interrupted_features_publish(lake: LakeStore) -> str | None:
    """Put back `gold/features/` recorded in `features_state.json` when `gold build features` died while publishing."""
    return _recover_interrupted_layer_publish(
        lake, lake.gold_features_dir, lake.gold_features_backup_dir, "gold/features", _holds_recorded_features
    )


def recover_interrupted_projections_publish(lake: LakeStore) -> str | None:
    """Put back `gold/projections/` recorded in `projections_state.json` when `gold build projections` died while
    publishing."""
    return _recover_interrupted_layer_publish(
        lake,
        lake.gold_projections_dir,
        lake.gold_projections_backup_dir,
        "gold/projections",
        _holds_recorded_projections,
    )


def recover_interrupted_markets_silver_publish(lake: LakeStore) -> str | None:
    """Put back `silver/markets/` recorded in `markets_silver_state.json` when `silver build markets` died mid-publish."""
    return _recover_interrupted_layer_publish(
        lake,
        lake.silver_markets_dir,
        lake.silver_markets_backup_dir,
        "silver/markets",
        _holds_recorded_markets_silver,
    )


def recover_interrupted_market_signals_publish(lake: LakeStore) -> str | None:
    """Put back `gold/market_signals/` recorded in `market_signals_state.json` when `gold build market-signals` died."""
    return _recover_interrupted_layer_publish(
        lake,
        lake.gold_market_signals_dir,
        lake.gold_market_signals_backup_dir,
        "gold/market_signals",
        _holds_recorded_market_signals,
    )


def _recovery_restores_recorded_layer(
    lake: LakeStore,
    layer_dir: Path,
    backup_dir: Path,
    holds_recorded,
    load_state,
    state_filename: str,
) -> bool:
    if (
        not backup_dir.exists()
        or not (lake.manifest_dir / state_filename).is_file()
        or not holds_recorded(lake, backup_dir)
    ):
        return False
    state = load_state()
    if state is None:
        return False
    layer_rel_prefix = lake.relative_posix_path(layer_dir)
    recorded = {rel_path for table in state.tables.values() for rel_path in table.files}
    try:
        backup_folders = {backup_dir} | {
            backup_dir / Path(rel_path).relative_to(layer_rel_prefix).parent for rel_path in recorded
        }
    except ValueError:
        return False
    backup_files = {
        lake.relative_posix_path(layer_dir / path.relative_to(backup_dir))
        for folder in backup_folders
        for path in folder.glob("*.parquet")
    }
    if not backup_files <= recorded:
        return False
    return not layer_dir.exists() or not holds_recorded(lake, layer_dir)


def recovery_restores_recorded_core(lake: LakeStore) -> bool:
    """True when `recover_interrupted_core_publish` would put back `_silver_nfl_backup/` and it holds every file
    `core_state.json` records and no other parquet file at its top level or beside a recorded file."""
    return _recovery_restores_recorded_layer(
        lake,
        lake.silver_nfl_dir,
        lake.silver_nfl_backup_dir,
        _holds_recorded_core,
        lake.load_core_state,
        "core_state.json",
    )


recovery_restores_recorded_silver_nfl = recovery_restores_recorded_core


def recovery_restores_recorded_features(lake: LakeStore) -> bool:
    """True when `recover_interrupted_features_publish` would put back `_gold_features_backup/` and it holds every
    file `features_state.json` records and no other parquet file at its top level."""
    return _recovery_restores_recorded_layer(
        lake,
        lake.gold_features_dir,
        lake.gold_features_backup_dir,
        _holds_recorded_features,
        lake.load_features_state,
        "features_state.json",
    )


def recovery_restores_recorded_projections(lake: LakeStore) -> bool:
    """True when `recover_interrupted_projections_publish` would put back `_gold_projections_backup/` and it holds
    every file `projections_state.json` records and no other parquet file at its top level."""
    return _recovery_restores_recorded_layer(
        lake,
        lake.gold_projections_dir,
        lake.gold_projections_backup_dir,
        _holds_recorded_projections,
        lake.load_projections_state,
        "projections_state.json",
    )


def list_changed_files(current: dict[str, str], recorded: dict[str, str]) -> list[str]:
    return sorted(path for path in current.keys() | recorded.keys() if current.get(path) != recorded.get(path))


def list_changed_core_inputs(lake: LakeStore, features_state: FeaturesState) -> list[str]:
    """The Silver NFL files whose checksum in `core_state.json` is not the one `features_state.json` records, sorted.

    Empty when `core_state.json` records the checksums the features were built with, whatever run published them.
    Only the Silver NFL tables of which `features_state.json` records a file are compared, so a table it records no
    file of does not count, while a new or missing file of a recorded table does.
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
    """The Gold feature files whose checksum in `features_state.json` is not the one `projections_state.json` records,
    sorted."""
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
    layer_rel = lake.relative_posix_path(layer_dir)
    if _is_reparse_link(layer_dir):
        raise ValueError(f"cannot create snapshot: {layer_rel}/ is a symlink or junction")
    if not layer_dir.is_dir():
        raise ValueError(f"cannot create snapshot: {layer_rel}/ directory is missing; run {build_command} first")
    if not tables:
        raise ValueError(f"cannot create snapshot: {manifest_rel_path} records no {layer_rel} tables")

    actual_files: dict[str, Path] = {}
    for path in sorted(layer_dir.rglob("*")):
        rel_posix = lake.relative_posix_path(path)
        if _is_reparse_link(path):
            raise ValueError(f"cannot create snapshot: {rel_posix} is a symlink or junction")
        if path.is_file() and path.suffix == ".parquet":
            actual_files[rel_posix] = path

    if not actual_files:
        raise ValueError(f"cannot create snapshot: {layer_rel}/ contains no parquet files; run {build_command} first")

    root_table_names = {path.stem for path in layer_dir.glob("*.parquet") if path.is_file()}
    dir_table_names = {
        subdir.name
        for subdir in layer_dir.iterdir()
        if subdir.is_dir() and any(path.is_file() for path in subdir.glob("*.parquet"))
    }
    if colliding_names := sorted(root_table_names & dir_table_names):
        raise ValueError(f"cannot create snapshot: colliding {layer_rel} table name(s): {', '.join(colliding_names)}")

    recorded_files: dict[str, str] = {}
    for table_name, table_record in sorted(tables.items()):
        if not table_record.files:
            raise ValueError(f"cannot create snapshot: {layer_rel}/{table_name} has no files in {manifest_rel_path}")
        recorded_files.update(table_record.files)

    for rel_path, expected_sha256 in sorted(recorded_files.items()):
        file_path = actual_files.get(rel_path)
        if file_path is None:
            raise ValueError(f"cannot create snapshot: {rel_path} is missing from {layer_rel}/")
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
    layer_rel = lake.relative_posix_path(layer_dir)
    if _is_reparse_link(layer_dir):
        raise ValueError(f"cannot create snapshot: {layer_rel}/ is a symlink or junction")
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
            raise ValueError(f"cannot create snapshot: {rel_path} is missing from {layer_rel}/")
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


def _collect_bronze_market_watermarks(lake: LakeStore) -> dict[str, dict[str, object]]:
    """Summarize market stream watermarks and blob counts from spool SQLite and compacted partitions."""
    by_source: dict[str, dict[str, object]] = {}

    def _source_entry(source_name: str) -> dict[str, object]:
        entry = by_source.get(source_name)
        if entry is None:
            entry = {
                "latest_observation_utc": None,
                "latest_cycle_utc": None,
                "job_watermarks": {},
                "compacted_hours": [],
                "latest_compacted_hour": None,
                "compacted_blob_files": 0,
                "known_blob_count": 0,
                "spooled_blob_count": 0,
            }
            by_source[source_name] = entry
        return entry

    if lake.markets_spool_db_path.is_file():
        connection = sqlite3.connect(str(lake.markets_spool_db_path), timeout=5.0)
        try:
            connection.execute("PRAGMA query_only = ON")
            table_names = {
                row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()
            }
            if "spooled_observations" in table_names:
                for source_name, latest_obs in connection.execute(
                    "SELECT source_name, MAX(captured_at_utc) FROM spooled_observations GROUP BY source_name"
                ).fetchall():
                    if isinstance(source_name, str) and source_name:
                        _source_entry(source_name)["latest_observation_utc"] = latest_obs
            if "spooled_cycles" in table_names:
                for source_name, latest_cycle in connection.execute(
                    "SELECT source_name, MAX(COALESCE(finished_at_utc, started_at_utc)) "
                    "FROM spooled_cycles GROUP BY source_name"
                ).fetchall():
                    if isinstance(source_name, str) and source_name:
                        _source_entry(source_name)["latest_cycle_utc"] = latest_cycle
            if "job_watermarks" in table_names:
                for source_name, job_name, last_run, last_success, last_status in connection.execute(
                    "SELECT source_name, job_name, last_run_at_utc, last_success_at_utc, last_completeness_status "
                    "FROM job_watermarks ORDER BY source_name, job_name"
                ).fetchall():
                    if isinstance(source_name, str) and source_name:
                        watermarks = _source_entry(source_name)["job_watermarks"]
                        assert isinstance(watermarks, dict)
                        watermarks[str(job_name)] = {
                            "last_run_at_utc": last_run,
                            "last_success_at_utc": last_success,
                            "last_completeness_status": last_status,
                        }
            if "known_blobs" in table_names:
                for source_name, total_blobs, uncompacted_blobs in connection.execute(
                    "SELECT source_name, COUNT(*), SUM(CASE WHEN compacted_at_utc IS NULL THEN 1 ELSE 0 END) "
                    "FROM known_blobs GROUP BY source_name"
                ).fetchall():
                    if isinstance(source_name, str) and source_name:
                        entry = _source_entry(source_name)
                        entry["known_blob_count"] = int(total_blobs or 0)
                        entry["spooled_blob_count"] = int(uncompacted_blobs or 0)
        finally:
            connection.close()

    if lake.markets_dir.is_dir():
        compacted_hours_by_source: dict[str, set[str]] = {}
        for table_dir in sorted(lake.markets_dir.iterdir()):
            if not table_dir.is_dir() or table_dir.name.startswith("_"):
                continue
            for source_dir in sorted(table_dir.glob("source=*")):
                if not source_dir.is_dir():
                    continue
                source_name = source_dir.name.removeprefix("source=")
                if not source_name:
                    continue
                for dt_dir in sorted(source_dir.glob("dt=*")):
                    if not dt_dir.is_dir():
                        continue
                    dt_value = dt_dir.name.removeprefix("dt=")
                    for hr_dir in sorted(dt_dir.glob("hr=*")):
                        if not hr_dir.is_dir():
                            continue
                        parquet_files = [path for path in hr_dir.glob("*.parquet") if path.is_file()]
                        if not parquet_files:
                            continue
                        hr_value = hr_dir.name.removeprefix("hr=")
                        compacted_hours_by_source.setdefault(source_name, set()).add(f"{dt_value}T{hr_value}")
                        if table_dir.name == "blobs":
                            entry = _source_entry(source_name)
                            entry["compacted_blob_files"] = int(entry["compacted_blob_files"]) + len(parquet_files)
        for source_name, hours in compacted_hours_by_source.items():
            sorted_hours = sorted(hours)
            entry = _source_entry(source_name)
            entry["compacted_hours"] = sorted_hours
            entry["latest_compacted_hour"] = sorted_hours[-1] if sorted_hours else None

    return {source_name: by_source[source_name] for source_name in sorted(by_source)}


def create_snapshot(lake: LakeStore, name: str | None = None, note: str | None = None) -> SnapshotRecord:
    """Create a lean immutable consumer snapshot under `snapshots/<snapshot_id>/`."""
    if lake.read_only:
        raise PermissionError(f"{lake.root_dir} is a read-only snapshot store")
    if name is not None:
        validate_snapshot_id(name)
    if not lake.root_dir.is_dir():
        raise ValueError(f"lake directory not found: {lake.root_dir}")

    created_at = utc_now()
    with lake.acquire_lock("snapshot"):
        active_locks = [
            resource
            for resource in (
                "nflverse",
                "silver_nfl",
                "silver_markets",
                "gold_features",
                "gold_projections",
                "gold_market_signals",
            )
            if lake.is_lock_held(resource)
        ]
        if active_locks:
            raise LakeLocked(
                "cannot create snapshot while a build/ingest lock is active or an interrupted publish backup exists "
                f"(active locks: {', '.join(active_locks)})"
            )
        existing_backups = [
            backup_dir.name
            for backup_dir in (
                lake.silver_nfl_backup_dir,
                lake.silver_markets_backup_dir,
                lake.gold_features_backup_dir,
                lake.gold_projections_backup_dir,
                lake.gold_market_signals_backup_dir,
            )
            if backup_dir.exists()
        ]
        if existing_backups:
            raise ValueError(
                "cannot create snapshot while a build/ingest lock is active or an interrupted publish backup exists "
                f"(backup directories: {', '.join(existing_backups)})"
            )
        if _is_reparse_link(lake.snapshots_dir):
            raise ValueError(f"{lake.snapshots_dir} is a symlink or junction")
        if _is_reparse_link(lake.silver_dir):
            raise ValueError("cannot create snapshot: silver/ is a symlink or junction")
        if _is_reparse_link(lake.gold_dir):
            raise ValueError("cannot create snapshot: gold/ is a symlink or junction")

        core_state = lake.load_core_state()
        if core_state is None:
            raise ValueError("cannot create snapshot: manifest/core_state.json is missing; run silver build nfl first")
        silver_nfl_parquet_files = _validate_published_layer_matches_state(
            lake, lake.silver_nfl_dir, core_state.tables, "manifest/core_state.json", "silver build nfl"
        )

        silver_markets_parquet_files: list[Path] = []
        if _is_reparse_link(lake.silver_markets_dir):
            raise ValueError("cannot create snapshot: silver/markets/ is a symlink or junction")
        if lake.silver_markets_dir.is_dir():
            for path in sorted(lake.silver_markets_dir.rglob("*")):
                if _is_reparse_link(path):
                    raise ValueError(
                        f"cannot create snapshot: {lake.relative_posix_path(path)} is a symlink or junction"
                    )
                if path.is_file() and path.suffix == ".parquet":
                    silver_markets_parquet_files.append(path)

        if _is_reparse_link(lake.gold_features_dir):
            raise ValueError("cannot create snapshot: gold/features/ is a symlink or junction")
        features_state = lake.load_features_state()
        features_parquet_files: list[Path] = []
        include_features_quality_report = False
        if features_state is not None:
            features_parquet_files = _validate_published_layer_matches_state(
                lake,
                lake.gold_features_dir,
                features_state.tables,
                "manifest/features_state.json",
                "gold build features",
            )
            stale_core_inputs = list_changed_core_inputs(lake, features_state)
            if stale_core_inputs:
                raise ValueError(
                    f"cannot create snapshot: gold/features/ is behind silver/nfl/ ({', '.join(stale_core_inputs)}); "
                    "run gold build features first"
                )
            features_quality_report = lake.load_features_quality_report()
            include_features_quality_report = (
                features_quality_report is not None and features_quality_report.run_id == features_state.run_id
            )
        elif lake.gold_features_dir.is_dir() and any(lake.gold_features_dir.rglob("*.parquet")):
            raise ValueError(
                "cannot create snapshot: gold/features/ holds files that manifest/features_state.json does not record; "
                "run gold build features first"
            )

        if _is_reparse_link(lake.gold_projections_dir):
            raise ValueError("cannot create snapshot: gold/projections/ is a symlink or junction")
        projections_state = lake.load_projections_state()
        projections_parquet_files: list[Path] = []
        include_projections_quality_report = False
        if projections_state is not None:
            if features_state is None:
                raise ValueError(
                    "cannot create snapshot: gold/projections/ is present without manifest/features_state.json; "
                    "run gold build features and gold build projections first"
                )
            projections_parquet_files = _validate_published_layer_matches_state(
                lake,
                lake.gold_projections_dir,
                projections_state.tables,
                "manifest/projections_state.json",
                "gold build projections",
            )
            stale_features_inputs = list_changed_features_inputs(lake, projections_state)
            if stale_features_inputs:
                raise ValueError(
                    f"cannot create snapshot: gold/projections/ is behind gold/features/ "
                    f"({', '.join(stale_features_inputs)}); run gold build projections first"
                )
            projections_quality_report = lake.load_projections_quality_report()
            include_projections_quality_report = (
                projections_quality_report is not None and projections_quality_report.run_id == projections_state.run_id
            )
        elif lake.gold_projections_dir.is_dir() and any(lake.gold_projections_dir.rglob("*.parquet")):
            raise ValueError(
                "cannot create snapshot: gold/projections/ holds files that manifest/projections_state.json does not "
                "record; run gold build projections first"
            )

        ingest_manifest_path = lake.manifest_dir / "ingest_manifest.json"
        if not ingest_manifest_path.is_file():
            raise ValueError(
                "cannot create snapshot: manifest/ingest_manifest.json is missing; run bronze ingest first"
            )
        ingest_manifest = lake.load_ingest_manifest()
        expected_clean: dict[str, str | None] = {}
        expected_set_aside: dict[str, str | None] = {}
        for entry in ingest_manifest.values():
            clean_rel = lake.relative_posix_path(lake.clean_file_path(entry["dataset"], entry["filename"]))
            expected_clean[clean_rel] = entry["clean_sha256"]
            if entry["set_aside_rows"] or entry.get("set_aside_sha256"):
                set_aside_rel = lake.relative_posix_path(lake.set_aside_file_path(entry["dataset"], entry["filename"]))
                expected_set_aside[set_aside_rel] = entry.get("set_aside_sha256") or None

        actual_clean_hashes, _ = _validate_ingest_layer(lake.clean_dir, expected_clean, lake)
        actual_set_aside_hashes, _ = _validate_ingest_layer(lake.set_aside_dir, expected_set_aside, lake)
        stale_clean_inputs = list_changed_files(actual_clean_hashes, core_state.clean_inputs)
        if stale_clean_inputs:
            raise ValueError(
                f"cannot create snapshot: silver/nfl/ is behind bronze/nflverse/clean/ "
                f"({', '.join(stale_clean_inputs)}); run silver build nfl first"
            )
        bronze_market_watermarks = _collect_bronze_market_watermarks(lake)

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

        gold_market_signals_parquet_files: list[Path] = []
        if _is_reparse_link(lake.gold_market_signals_dir):
            raise ValueError("cannot create snapshot: gold/market_signals/ is a symlink or junction")
        market_signals_state = lake.load_market_signals_state()
        include_market_signals_quality_report = False
        if market_signals_state is not None:
            gold_market_signals_parquet_files = _validate_published_layer_matches_state(
                lake,
                lake.gold_market_signals_dir,
                market_signals_state.tables,
                "manifest/market_signals_state.json",
                "gold build market-signals",
            )
            ms_report = lake.load_market_signals_quality_report()
            include_market_signals_quality_report = (
                ms_report is not None and ms_report.run_id == market_signals_state.run_id
            )

        markets_silver_state = lake.load_markets_silver_state()
        include_markets_quality_report = False
        if markets_silver_state is not None:
            silver_markets_parquet_files = _validate_published_layer_matches_state(
                lake,
                lake.silver_markets_dir,
                markets_silver_state.tables,
                "manifest/markets_silver_state.json",
                "silver build markets",
            )
            m_report = lake.load_markets_quality_report()
            include_markets_quality_report = m_report is not None and m_report.run_id == markets_silver_state.run_id

        source_files: list[Path] = [
            *silver_nfl_parquet_files,
            *silver_markets_parquet_files,
            *features_parquet_files,
            *projections_parquet_files,
            *gold_market_signals_parquet_files,
        ]
        manifest_names_to_copy = list(_SNAPSHOT_MANIFEST_FILES)
        if markets_silver_state is not None:
            manifest_names_to_copy.append("markets_silver_state.json")
            if include_markets_quality_report:
                manifest_names_to_copy.append("markets_quality_report.json")
        if features_state is not None:
            manifest_names_to_copy.append("features_state.json")
            if include_features_quality_report:
                manifest_names_to_copy.append("features_quality_report.json")
        if projections_state is not None:
            manifest_names_to_copy.append("projections_state.json")
            if include_projections_quality_report:
                manifest_names_to_copy.append("projections_quality_report.json")
        if market_signals_state is not None:
            manifest_names_to_copy.append("market_signals_state.json")
            if include_market_signals_quality_report:
                manifest_names_to_copy.append("market_signals_quality_report.json")
        for manifest_name in manifest_names_to_copy:
            if manifest_name == "quality_report.json" and not include_quality_report:
                continue
            manifest_path = lake.manifest_dir / manifest_name
            if manifest_path.is_file():
                source_files.append(manifest_path)

        snap_staging_id = f"snap_{created_at:%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:8]}"
        staged_dir = lake.staging_dir / snap_staging_id
        shutil.rmtree(staged_dir, ignore_errors=True)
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
                snapshot_format="medallion_lean",
                core_run_id=core_state.run_id,
                core_built_at=core_state.built_at,
                features_run_id=features_state.run_id if features_state is not None else None,
                features_built_at=features_state.built_at if features_state is not None else None,
                projections_run_id=projections_state.run_id if projections_state is not None else None,
                projections_built_at=projections_state.built_at if projections_state is not None else None,
                code_sha256=core_state.code_sha256,
                features_code_sha256=features_state.code_sha256 if features_state is not None else None,
                projections_code_sha256=projections_state.code_sha256 if projections_state is not None else None,
                bronze_clean_checksums=actual_clean_hashes,
                bronze_set_aside_checksums=actual_set_aside_hashes,
                bronze_market_watermarks=bronze_market_watermarks,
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
            shutil.rmtree(staged_dir, ignore_errors=True)
    if not include_quality_report:
        logger.warning(
            "snapshot %s holds no quality report: manifest/quality_report.json is not the one silver/nfl run %s wrote",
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
