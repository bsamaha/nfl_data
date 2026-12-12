"""Where things live on disk, per-resource locks, code fingerprints, and consumer snapshots.

<root>/bronze/nflverse/raw/<dataset>/<stem>/<upstream time>_<sha12>.parquet   raw snapshots (`raw_history: all`)
<root>/bronze/nflverse/clean/<dataset>/<filename>                              latest version, contract applied
<root>/bronze/nflverse/set_aside/<dataset>/<filename>                          rows set aside for a null key
<root>/bronze/markets/_spool/capture.sqlite                                    hot SQLite WAL spool for market streams
<root>/bronze/markets/_spool/blobs/<sha[:2]>/<sha>.zst                         content-addressed Zstd payload blobs
<root>/bronze/markets/<table>/source=<src>/dt=<YYYY-MM-DD>/hr=<HH>/part_*.parquet  compacted market stream tables
<root>/bronze/stat_api/...                                                     stat/DFS vendor Parquet, JSON & CSV inputs
<root>/silver/nfl/                                                             joined, normalized Silver NFL tables
<root>/silver/markets/                                                         normalized Silver market tables
<root>/silver/dfs/                                                             Silver DFS slates, contests & lines
<root>/gold/features/                                                          pre-kickoff feature and target tables
<root>/gold/projections/                                                       walk-forward pre-kickoff projections
<root>/gold/market_signals/                                                    pre-kickoff market slate signals
<root>/snapshots/<snapshot_id>/                                                frozen, immutable consumer snapshots
<root>/manifest/ingest_manifest.json                                           what each clean file was built from
<root>/manifest/core_state.json                                                published Silver NFL build record
<root>/manifest/quality_report.json                                            checks and changes of Silver NFL build
<root>/manifest/markets_silver_state.json                                      published Silver markets build record
<root>/manifest/dfs_silver_state.json                                          published Silver DFS build record
<root>/manifest/dfs_quality_report.json                                        checks and changes of Silver DFS build
<root>/manifest/features_state.json                                            published Gold features build record
<root>/manifest/features_quality_report.json                                   checks and changes of Gold features build
<root>/manifest/projections_state.json                                         published Gold projections build record
<root>/manifest/projections_quality_report.json                                checks and changes of Gold projections
<root>/manifest/market_signals_state.json                                      published Gold market signals record
<root>/manifest/listing_cache.json                                             cached GitHub release pages with ETags
<root>/manifest/runs.jsonl                                                     one line per ingest run
<root>/_locks/<resource>.lock                                                  per-resource PID lock
<root>/_staging/<run_id>/                                                      per-run staging directory
<root>/_silver_nfl_backup/                                                     previous Silver NFL tables during swap
<root>/_silver_markets_backup/                                                 previous Silver markets during swap
<root>/_silver_dfs_backup/                                                     previous Silver DFS tables during swap
<root>/_gold_features_backup/                                                  previous Gold feature tables during swap
<root>/_gold_projections_backup/                                               previous Gold projections during swap
<root>/_gold_market_signals_backup/                                            previous Gold market signals during swap
<root>/_quarantine/raw/...                                                     damaged raw snapshots moved aside

Layer code fingerprints also track `catalog/draftkings.yml` and `catalog/draftkings_macros.sql` where used.
"""

from __future__ import annotations

import contextlib
import contextvars
import ctypes
import hashlib
import json
import logging
import os
import re
import shutil
import socket
import sqlite3
import threading
import time
import uuid
from collections.abc import Callable, Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from nfl_lake.platform.sql import resolve_max_threads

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
_SHA256_CACHE_SUBDIR = "_cache"
_SHA256_CACHE_FILENAME = "sha256_cache.sqlite"
_SHA256_CACHE_SCHEMA_SQL = (
    "CREATE TABLE IF NOT EXISTS sha256_cache ("
    "rel_path TEXT PRIMARY KEY, "
    "st_size INTEGER NOT NULL, "
    "st_mtime_ns INTEGER NOT NULL, "
    "sha256 TEXT NOT NULL)"
)
_SHA256_CACHE_UPSERT_SQL = (
    "INSERT INTO sha256_cache (rel_path, st_size, st_mtime_ns, sha256) VALUES (?, ?, ?, ?) "
    "ON CONFLICT(rel_path) DO UPDATE SET "
    "st_size = excluded.st_size, st_mtime_ns = excluded.st_mtime_ns, sha256 = excluded.sha256"
)
_SHA256_DB_LOCK = threading.Lock()


@dataclass
class _Sha256CacheContext:
    lake_root: Path | None
    bypass_cache: bool
    read_only: bool
    lock: threading.Lock
    entries: dict[str, tuple[int, int, str]]
    dirty: dict[str, tuple[int, int, str]]


_ACTIVE_SHA256_CACHE: contextvars.ContextVar[_Sha256CacheContext | None] = contextvars.ContextVar(
    "_ACTIVE_SHA256_CACHE", default=None
)

LakeRelativePath = str
Sha256Hex = str


class LakeLocked(RuntimeError):
    pass


def sha256_cache_path(lake_root: Path) -> Path:
    return Path(lake_root) / _SHA256_CACHE_SUBDIR / _SHA256_CACHE_FILENAME


def _digest_file_sha256(file_path: Path) -> str:
    with open(file_path, "rb") as file_handle:
        return hashlib.file_digest(file_handle, "sha256").hexdigest()


def _resolve_cache_rel_path(file_path: Path, lake_root: Path) -> str | None:
    try:
        rel_posix = file_path.relative_to(lake_root).as_posix()
    except ValueError:
        try:
            rel_posix = file_path.resolve().relative_to(lake_root.resolve()).as_posix()
        except ValueError:
            return None
    if not rel_posix or rel_posix.startswith(f"{_SHA256_CACHE_SUBDIR}/"):
        return None
    return rel_posix


def _same_root(first: Path, second: Path) -> bool:
    return first == second or first.resolve() == second.resolve()


def _load_sha256_cache_entries(db_path: Path) -> dict[str, tuple[int, int, str]]:
    if not db_path.is_file():
        return {}
    connection = sqlite3.connect(str(db_path), timeout=5.0)
    try:
        connection.execute("PRAGMA query_only = ON")
        connection.execute("PRAGMA busy_timeout = 5000")
        rows = connection.execute("SELECT rel_path, st_size, st_mtime_ns, sha256 FROM sha256_cache").fetchall()
        return {str(rel): (int(sz), int(mt), str(sha)) for rel, sz, mt, sha in rows}
    except sqlite3.Error:
        return {}
    finally:
        connection.close()


def _lookup_sha256_cache_entry(db_path: Path, rel_path: str, st_size: int, st_mtime_ns: int) -> str | None:
    if not db_path.is_file():
        return None
    connection = sqlite3.connect(str(db_path), timeout=5.0)
    try:
        connection.execute("PRAGMA query_only = ON")
        connection.execute("PRAGMA busy_timeout = 5000")
        rows = connection.execute(
            "SELECT sha256 FROM sha256_cache WHERE rel_path = ? AND st_size = ? AND st_mtime_ns = ?",
            (rel_path, st_size, st_mtime_ns),
        ).fetchall()
        return str(rows[0][0]) if rows else None
    except sqlite3.Error:
        return None
    finally:
        connection.close()


def _remove_corrupt_cache_db(db_path: Path) -> None:
    for suffix in ("", "-wal", "-shm"):
        Path(f"{db_path}{suffix}").unlink(missing_ok=True)


def _upsert_sha256_cache_entries(db_path: Path, entries: Mapping[str, tuple[int, int, str]]) -> None:
    if not entries:
        return
    rows = [(rel, sz, mt, sha) for rel, (sz, mt, sha) in entries.items()]
    with _SHA256_DB_LOCK:
        for attempt in range(2):
            db_path.parent.mkdir(parents=True, exist_ok=True)
            connection = sqlite3.connect(str(db_path), timeout=5.0)
            try:
                connection.execute("PRAGMA journal_mode = WAL")
                connection.execute("PRAGMA synchronous = NORMAL")
                connection.execute("PRAGMA busy_timeout = 5000")
                connection.execute(_SHA256_CACHE_SCHEMA_SQL)
                connection.executemany(_SHA256_CACHE_UPSERT_SQL, rows)
                connection.commit()
                return
            except sqlite3.DatabaseError:
                connection.close()
                if attempt == 0:
                    _remove_corrupt_cache_db(db_path)
                    continue
                raise
            finally:
                with contextlib.suppress(sqlite3.Error):
                    connection.close()


@contextlib.contextmanager
def use_sha256_cache(
    lake_root: Path | None = None,
    *,
    bypass_cache: bool = False,
    read_only: bool = False,
) -> Iterator[None]:
    """Scope `_cache/sha256_cache.sqlite` stat-cache lookups or `bypass_cache=True` overrides cleanly."""
    resolved_root = Path(lake_root).resolve() if lake_root is not None else None
    entries: dict[str, tuple[int, int, str]] = {}
    if not bypass_cache and resolved_root is not None and resolved_root.is_dir():
        entries = _load_sha256_cache_entries(sha256_cache_path(resolved_root))
    ctx = _Sha256CacheContext(
        lake_root=resolved_root,
        bypass_cache=bypass_cache,
        read_only=read_only,
        lock=threading.Lock(),
        entries=entries,
        dirty={},
    )
    token = _ACTIVE_SHA256_CACHE.set(ctx)
    try:
        yield
    finally:
        _ACTIVE_SHA256_CACHE.reset(token)
        if not bypass_cache and not read_only and resolved_root is not None and ctx.dirty and resolved_root.is_dir():
            _upsert_sha256_cache_entries(sha256_cache_path(resolved_root), ctx.dirty)


def compute_file_sha256(
    file_path: Path,
    *,
    lake_root: Path | None = None,
    bypass_cache: bool = False,
    read_only: bool = False,
) -> str:
    ctx = _ACTIVE_SHA256_CACHE.get()
    if bypass_cache or (ctx is not None and ctx.bypass_cache):
        return _digest_file_sha256(file_path)
    effective_root = Path(lake_root) if lake_root is not None else (ctx.lake_root if ctx is not None else None)
    if effective_root is None:
        return _digest_file_sha256(file_path)
    effective_read_only = read_only or (ctx is not None and ctx.read_only)
    rel_path = _resolve_cache_rel_path(file_path, effective_root)
    if rel_path is None:
        return _digest_file_sha256(file_path)
    st = file_path.stat()
    stat_size, stat_mtime_ns = int(st.st_size), int(st.st_mtime_ns)
    if ctx is not None and ctx.lake_root is not None and _same_root(effective_root, ctx.lake_root):
        with ctx.lock:
            cached = ctx.entries.get(rel_path)
            if cached is not None and cached[0] == stat_size and cached[1] == stat_mtime_ns:
                return cached[2]
        digest = _digest_file_sha256(file_path)
        entry = (stat_size, stat_mtime_ns, digest)
        with ctx.lock:
            ctx.entries[rel_path] = entry
            if not effective_read_only:
                ctx.dirty[rel_path] = entry
        return digest
    db_path = sha256_cache_path(effective_root)
    if (cached_sha := _lookup_sha256_cache_entry(db_path, rel_path, stat_size, stat_mtime_ns)) is not None:
        return cached_sha
    digest = _digest_file_sha256(file_path)
    if not effective_read_only and effective_root.is_dir():
        _upsert_sha256_cache_entries(db_path, {rel_path: (stat_size, stat_mtime_ns, digest)})
    return digest


def hash_files_sha256(
    paths: Sequence[Path],
    *,
    lake_root: Path | None = None,
    bypass_cache: bool = False,
    read_only: bool = False,
) -> dict[Path, str]:
    """Compute SHA-256 digests for `paths`, consulting `_cache/sha256_cache.sqlite` and bounded worker threads."""
    unique_paths = list(dict.fromkeys(paths))
    if not unique_paths:
        return {}
    ctx = _ACTIVE_SHA256_CACHE.get()
    effective_bypass = bypass_cache or (ctx is not None and ctx.bypass_cache)
    effective_root = Path(lake_root) if lake_root is not None else (ctx.lake_root if ctx is not None else None)
    effective_read_only = read_only or (ctx is not None and ctx.read_only)

    if effective_bypass or effective_root is None:
        workers = resolve_max_threads(len(unique_paths), default_cap=16)
        if workers == 1:
            digests = [_digest_file_sha256(path) for path in unique_paths]
        else:
            with ThreadPoolExecutor(max_workers=workers) as pool:
                digests = list(pool.map(_digest_file_sha256, unique_paths))
        return dict(zip(unique_paths, digests, strict=True))

    resolved_root = effective_root.resolve()
    use_session = ctx is not None and ctx.lake_root is not None and ctx.lake_root == resolved_root
    if use_session:
        assert ctx is not None
        with ctx.lock:
            cached_entries = dict(ctx.entries)
    else:
        cached_entries = _load_sha256_cache_entries(sha256_cache_path(resolved_root))

    results: dict[Path, str] = {}
    misses: list[tuple[Path, str | None, int, int]] = []
    for path in unique_paths:
        rel_path = _resolve_cache_rel_path(path, resolved_root)
        if rel_path is None:
            misses.append((path, None, 0, 0))
            continue
        st = path.stat()
        stat_size, stat_mtime_ns = int(st.st_size), int(st.st_mtime_ns)
        cached = cached_entries.get(rel_path)
        if cached is not None and cached[0] == stat_size and cached[1] == stat_mtime_ns:
            results[path] = cached[2]
        else:
            misses.append((path, rel_path, stat_size, stat_mtime_ns))

    if misses:
        miss_paths = [item[0] for item in misses]
        workers = resolve_max_threads(len(miss_paths), default_cap=16)
        if workers == 1:
            miss_digests = [_digest_file_sha256(path) for path in miss_paths]
        else:
            with ThreadPoolExecutor(max_workers=workers) as pool:
                miss_digests = list(pool.map(_digest_file_sha256, miss_paths))
        updates: dict[str, tuple[int, int, str]] = {}
        for (path, rel_path, stat_size, stat_mtime_ns), digest in zip(misses, miss_digests, strict=True):
            results[path] = digest
            if rel_path is not None:
                updates[rel_path] = (stat_size, stat_mtime_ns, digest)
        if updates:
            if use_session:
                assert ctx is not None
                with ctx.lock:
                    ctx.entries.update(updates)
                    if not effective_read_only:
                        ctx.dirty.update(updates)
            elif not effective_read_only and resolved_root.is_dir():
                _upsert_sha256_cache_entries(sha256_cache_path(resolved_root), updates)
    return results


def _hash_relative_files(package_dir: Path, file_paths: Sequence[Path]) -> str:
    repo_root = package_dir.parent
    digest = hashlib.sha256()
    for file_path in sorted(set(file_paths), key=lambda path: path.relative_to(repo_root).as_posix()):
        rel_posix = file_path.relative_to(repo_root).as_posix()
        digest.update(rel_posix.encode() + b"\0" + file_path.read_bytes().replace(b"\r\n", b"\n") + b"\0")
    return digest.hexdigest()


_SHARED_PLATFORM_MODULES = ("sql.py", "store.py", "changes.py", "clock.py")


def _sorted_unique_paths(package_dir: Path, paths: Sequence[Path]) -> tuple[Path, ...]:
    repo_root = package_dir.parent
    return tuple(sorted(set(paths), key=lambda path: path.relative_to(repo_root).as_posix()))


def SILVER_NFL_CODE_PATHS(package_dir: Path = _PACKAGE_DIR) -> tuple[Path, ...]:
    """Ordered paths hashed for `silver/nfl` builds: Silver NFL modules, shared platform modules, and DraftKings rules."""
    return _sorted_unique_paths(
        package_dir,
        [
            *(package_dir / "silver" / "nfl").glob("*.py"),
            *(package_dir / "platform" / name for name in (*_SHARED_PLATFORM_MODULES, "draftkings.py")),
            package_dir.parent / "catalog" / "draftkings.yml",
            package_dir.parent / "catalog" / "draftkings_macros.sql",
        ],
    )


def GOLD_FEATURES_CODE_PATHS(package_dir: Path = _PACKAGE_DIR) -> tuple[Path, ...]:
    """Ordered paths hashed for `gold/features` builds (`draftkings.yml` is tracked separately in `FeaturesState`)."""
    return _sorted_unique_paths(
        package_dir,
        [
            *(path for path in SILVER_NFL_CODE_PATHS(package_dir) if path.suffix == ".py"),
            package_dir.parent / "catalog" / "draftkings_macros.sql",
            *(package_dir / "gold" / "features").glob("*.py"),
        ],
    )


def GOLD_PROJECTIONS_CODE_PATHS(package_dir: Path = _PACKAGE_DIR) -> tuple[Path, ...]:
    """Ordered paths hashed for `gold/projections` builds."""
    return _sorted_unique_paths(
        package_dir,
        [*GOLD_FEATURES_CODE_PATHS(package_dir), *(package_dir / "gold" / "projections").glob("*.py")],
    )


def SILVER_MARKETS_CODE_PATHS(package_dir: Path = _PACKAGE_DIR) -> tuple[Path, ...]:
    """Ordered paths hashed for `silver/markets` builds (decoupled from `bronze/streams` and `silver/nfl`)."""
    return _sorted_unique_paths(
        package_dir,
        [
            *(package_dir / "silver" / "markets").glob("*.py"),
            *(package_dir / "platform" / name for name in _SHARED_PLATFORM_MODULES),
        ],
    )


def GOLD_MARKET_SIGNALS_CODE_PATHS(package_dir: Path = _PACKAGE_DIR) -> tuple[Path, ...]:
    """Ordered paths hashed for `gold/market_signals` builds."""
    return _sorted_unique_paths(
        package_dir,
        [*SILVER_MARKETS_CODE_PATHS(package_dir), *(package_dir / "gold" / "market_signals").glob("*.py")],
    )


def hash_silver_nfl_code(package_dir: Path = _PACKAGE_DIR) -> str:
    """SHA-256 over Silver NFL modules, shared helpers, `catalog/draftkings.yml`, and `catalog/draftkings_macros.sql`."""
    return _hash_relative_files(package_dir, SILVER_NFL_CODE_PATHS(package_dir))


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
    extra_inputs: dict[LakeRelativePath, Sha256Hex] = Field(default_factory=dict)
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
    extra_inputs: dict[LakeRelativePath, Sha256Hex] = Field(default_factory=dict)
    code_sha256: Sha256Hex = ""
    numpy_version: str = ""


class MarketPartitionRecord(_CoreRecord):
    dt: str
    filename: str
    row_count: int = Field(ge=0)
    min_captured_at_utc: str
    max_captured_at_utc: str
    sha256: Sha256Hex


class MarketsSilverState(_CoreRecord):
    """What `manifest/markets_silver_state.json` holds: one Silver markets build, its Bronze/Silver NFL inputs, and tables."""

    run_id: str
    built_at: str
    bronze_market_inputs: dict[LakeRelativePath, Sha256Hex]
    silver_nfl_inputs: dict[LakeRelativePath, Sha256Hex]
    tables: dict[str, CoreTableRecord]
    partitions: dict[str, dict[str, MarketPartitionRecord]] = Field(default_factory=dict)
    code_sha256: Sha256Hex = ""


class MarketSignalsState(_CoreRecord):
    """What `manifest/market_signals_state.json` holds: one Gold market signals build, its Silver inputs, and tables."""

    run_id: str
    built_at: str
    markets_silver_run_id: str
    markets_silver_inputs: dict[LakeRelativePath, Sha256Hex]
    tables: dict[str, CoreTableRecord]
    code_sha256: Sha256Hex = ""


class DfsSilverState(_CoreRecord):
    """What `manifest/dfs_silver_state.json` holds: one Silver DFS build, its Bronze/Silver NFL inputs, and tables."""

    run_id: str
    built_at: str
    bronze_stat_api_inputs: dict[LakeRelativePath, Sha256Hex]
    silver_nfl_inputs: dict[LakeRelativePath, Sha256Hex]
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


def _lock_file_is_held(lock_file: Path) -> bool:
    if not lock_file.exists():
        return False
    try:
        lock_info = json.loads(lock_file.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return False
    except OSError, ValueError:
        return True
    return not isinstance(lock_info, dict) or _lock_holder_is_running(lock_info)


def write_json_atomic(dest_path: Path, payload: dict) -> None:
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = dest_path.parent / f"{dest_path.name}.tmp"
    with open(temp_path, "w", encoding="utf-8") as file_handle:
        file_handle.write(json.dumps(payload, indent=1, sort_keys=True))
        file_handle.flush()
        os.fsync(file_handle.fileno())
    replace_with_retry(temp_path, dest_path)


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
        self.silver_dfs_dir = self.silver_dir / "dfs"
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
        self.silver_dfs_backup_dir = self.root_dir / "_silver_dfs_backup"
        self.gold_features_backup_dir = self.root_dir / "_gold_features_backup"
        self.gold_projections_backup_dir = self.root_dir / "_gold_projections_backup"
        self.gold_market_signals_backup_dir = self.root_dir / "_gold_market_signals_backup"
        self.quarantine_dir = self.root_dir / "_quarantine"
        self.cache_dir = self.root_dir / _SHA256_CACHE_SUBDIR
        self.sha256_cache_path = self.cache_dir / _SHA256_CACHE_FILENAME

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
        return _lock_file_is_held(self.lock_path(resource))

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

    def _load_manifest_model[T: BaseModel](self, filename: str, model: type[T], error_detail: str) -> T | None:
        manifest_path = self.manifest_dir / filename
        if not manifest_path.exists():
            return None
        try:
            return model.model_validate_json(manifest_path.read_text(encoding="utf-8"))
        except ValueError as error:
            raise ValueError(f"{manifest_path} {error_detail}") from error

    def _save_manifest_model(self, filename: str, record: BaseModel) -> None:
        self._require_writable()
        self._write_json_manifest(filename, record.model_dump())

    def _load_state[T: BaseModel](self, filename: str, model: type[T], build_cmd: str) -> T | None:
        return self._load_manifest_model(
            filename, model, f"is not a record written by {build_cmd}; run {build_cmd} to replace it"
        )

    def _load_quality_report(self, filename: str, build_cmd: str) -> QualityReport | None:
        return self._load_manifest_model(
            filename, QualityReport, f"is not a quality report written by {build_cmd}; run {build_cmd} to replace it"
        )

    def load_core_state(self) -> CoreState | None:
        """The record of the published Silver NFL build, or None when Silver NFL tables have not been built."""
        return self._load_state("core_state.json", CoreState, "silver build nfl")

    def save_core_state(self, core_state: CoreState) -> None:
        self._save_manifest_model("core_state.json", core_state)

    def load_quality_report(self) -> QualityReport | None:
        """The quality report of the published Silver NFL build, or None when there is none."""
        return self._load_quality_report("quality_report.json", "silver build nfl")

    def save_quality_report(self, quality_report: QualityReport) -> None:
        self._save_manifest_model("quality_report.json", quality_report)

    def load_features_state(self) -> FeaturesState | None:
        """The record of the published Gold feature build, or None when Gold feature tables have not been built."""
        return self._load_state("features_state.json", FeaturesState, "gold build features")

    def save_features_state(self, features_state: FeaturesState) -> None:
        self._save_manifest_model("features_state.json", features_state)

    def load_features_quality_report(self) -> QualityReport | None:
        """The quality report of the published Gold feature build, or None when there is none."""
        return self._load_quality_report("features_quality_report.json", "gold build features")

    def save_features_quality_report(self, quality_report: QualityReport) -> None:
        self._save_manifest_model("features_quality_report.json", quality_report)

    def load_projections_state(self) -> ProjectionsState | None:
        """The record of the published Gold projection build, or None when Gold projection tables have not been built."""
        return self._load_state("projections_state.json", ProjectionsState, "gold build projections")

    def save_projections_state(self, projections_state: ProjectionsState) -> None:
        self._save_manifest_model("projections_state.json", projections_state)

    def load_projections_quality_report(self) -> QualityReport | None:
        """The quality report of the published Gold projection build, or None when there is none."""
        return self._load_quality_report("projections_quality_report.json", "gold build projections")

    def save_projections_quality_report(self, quality_report: QualityReport) -> None:
        self._save_manifest_model("projections_quality_report.json", quality_report)

    def load_markets_silver_state(self) -> MarketsSilverState | None:
        """The record of the published Silver markets build, or None when Silver markets have not been built."""
        return self._load_state("markets_silver_state.json", MarketsSilverState, "silver build markets")

    def save_markets_silver_state(self, state: MarketsSilverState) -> None:
        self._save_manifest_model("markets_silver_state.json", state)

    def load_markets_quality_report(self) -> QualityReport | None:
        """The quality report of the published Silver markets build, or None when absent."""
        return self._load_quality_report("markets_quality_report.json", "silver build markets")

    def save_markets_quality_report(self, quality_report: QualityReport) -> None:
        self._save_manifest_model("markets_quality_report.json", quality_report)

    def load_market_signals_state(self) -> MarketSignalsState | None:
        """The record of the published Gold market signals build, or None when not yet built."""
        return self._load_state("market_signals_state.json", MarketSignalsState, "gold build market-signals")

    def save_market_signals_state(self, state: MarketSignalsState) -> None:
        self._save_manifest_model("market_signals_state.json", state)

    def load_market_signals_quality_report(self) -> QualityReport | None:
        """The quality report of the published Gold market signals build, or None when absent."""
        return self._load_quality_report("market_signals_quality_report.json", "gold build market-signals")

    def save_market_signals_quality_report(self, quality_report: QualityReport) -> None:
        self._save_manifest_model("market_signals_quality_report.json", quality_report)

    def load_dfs_silver_state(self) -> DfsSilverState | None:
        """The record of the published Silver DFS build, or None when Silver DFS has not been built."""
        return self._load_state("dfs_silver_state.json", DfsSilverState, "silver build dfs")

    def save_dfs_silver_state(self, state: DfsSilverState) -> None:
        self._save_manifest_model("dfs_silver_state.json", state)

    def load_dfs_quality_report(self) -> QualityReport | None:
        """The quality report of the published Silver DFS build, or None when absent."""
        return self._load_quality_report("dfs_quality_report.json", "silver build dfs")

    def save_dfs_quality_report(self, quality_report: QualityReport) -> None:
        self._save_manifest_model("dfs_quality_report.json", quality_report)

    def _write_json_manifest(self, filename: str, payload: dict) -> None:
        write_json_atomic(self.manifest_dir / filename, payload)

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


def publish_layer(
    *,
    staged_dir: Path,
    published_dir: Path,
    backup_dir: Path,
    save_state: Callable[[], None],
    save_quality_report: Callable[[], None],
    build_error_type: type[Exception],
    layer_name: str,
    state_filename: str,
    make_error: Callable[[str], Exception] | None = None,
    post_publish: Callable[[], None] | None = None,
    replace_fn: Callable[[Path, Path], None] = replace_with_retry,
) -> None:
    """Atomically swap `staged_dir` into `published_dir`, persist `save_state()`, and clean up `backup_dir`."""
    build_error = make_error or build_error_type
    if backup_dir.exists():
        try:
            shutil.rmtree(backup_dir, ignore_errors=False)
        except OSError as error:
            reason = error.strerror or error
            raise build_error(
                f"{published_dir} could not be replaced ({reason}); close any program using a file in it and try again"
            ) from error
    moved_old = False
    try:
        published_dir.parent.mkdir(parents=True, exist_ok=True)
        if published_dir.exists():
            replace_fn(published_dir, backup_dir)
            moved_old = True
        try:
            replace_fn(staged_dir, published_dir)
        except OSError as swap_error:
            if moved_old and backup_dir.exists():
                try:
                    replace_fn(backup_dir, published_dir)
                except OSError as rollback_error:
                    swap_reason = swap_error.strerror or swap_error
                    rollback_reason = rollback_error.strerror or rollback_error
                    raise build_error(
                        f"{published_dir} could not be replaced ({swap_reason}) and rollback failed "
                        f"({rollback_reason}); backup remains in {backup_dir}"
                    ) from swap_error
            raise
    except OSError as error:
        reason = error.strerror or error
        raise build_error(
            f"{published_dir} could not be replaced ({reason}); close any program using a file in it and try again"
        ) from error

    def _restore_after_state_failure() -> None:
        if published_dir.exists():
            replace_fn(published_dir, staged_dir)
        if moved_old and backup_dir.exists():
            replace_fn(backup_dir, published_dir)

    try:
        save_state()
    except BaseException as exc:
        if isinstance(exc, (KeyboardInterrupt, SystemExit)):
            try:
                _restore_after_state_failure()
            except OSError as rollback_error:
                logger.warning("rollback after interrupt failed (%s)", rollback_error.strerror or rollback_error)
            raise
        try:
            _restore_after_state_failure()
        except OSError as rollback_error:
            reason = rollback_error.strerror or rollback_error
            raise build_error(
                f"manifest/{state_filename} could not be written ({exc}) and rollback failed ({reason}); "
                f"backup remains in {backup_dir}"
            ) from exc
        if isinstance(exc, build_error_type):
            raise
        reason = exc.strerror or exc if isinstance(exc, OSError) else exc
        raise build_error(
            f"manifest/{state_filename} could not be written ({reason}); close any program using it and try again"
        ) from exc

    if backup_dir.exists():
        try:
            shutil.rmtree(backup_dir, ignore_errors=False)
        except OSError as error:
            logger.warning("backup directory %s could not be removed (%s)", backup_dir, error.strerror or error)

    try:
        save_quality_report()
    except OSError as error:
        logger.warning(
            "the quality report of %s/ could not be written (%s)",
            layer_name,
            error.strerror or error,
        )

    if post_publish is not None:
        try:
            post_publish()
        except OSError as error:
            logger.warning("post-publish step for %s/ failed (%s)", layer_name, error.strerror or error)


def _holds_recorded_tables(
    folder: Path,
    layer_rel_prefix: str,
    tables: dict[str, CoreTableRecord],
    *,
    bypass_cache: bool = False,
) -> bool:
    for table_record in tables.values():
        for rel_path, recorded_sha256 in table_record.files.items():
            try:
                relative_file = Path(rel_path).relative_to(layer_rel_prefix)
                if compute_file_sha256(folder / relative_file, bypass_cache=bypass_cache) != recorded_sha256:
                    return False
            except OSError, ValueError:
                return False
    return True


type _PublishedLayerState = (
    CoreState | FeaturesState | ProjectionsState | MarketsSilverState | MarketSignalsState | DfsSilverState
)


@dataclass(frozen=True)
class _LayerSpec:
    layer_path: str
    backup_name: str
    state_filename: str
    report_filename: str
    build_command: str
    lock_resource: str
    load_state: Callable[[LakeStore], _PublishedLayerState | None]
    load_report: Callable[[LakeStore], QualityReport | None]


_LAYER_SPECS: dict[str, _LayerSpec] = {
    "core": _LayerSpec(
        "silver/nfl",
        "_silver_nfl_backup",
        "core_state.json",
        "quality_report.json",
        "silver build nfl",
        "silver_nfl",
        lambda lake: lake.load_core_state(),
        lambda lake: lake.load_quality_report(),
    ),
    "features": _LayerSpec(
        "gold/features",
        "_gold_features_backup",
        "features_state.json",
        "features_quality_report.json",
        "gold build features",
        "gold_features",
        lambda lake: lake.load_features_state(),
        lambda lake: lake.load_features_quality_report(),
    ),
    "projections": _LayerSpec(
        "gold/projections",
        "_gold_projections_backup",
        "projections_state.json",
        "projections_quality_report.json",
        "gold build projections",
        "gold_projections",
        lambda lake: lake.load_projections_state(),
        lambda lake: lake.load_projections_quality_report(),
    ),
    "markets_silver": _LayerSpec(
        "silver/markets",
        "_silver_markets_backup",
        "markets_silver_state.json",
        "markets_quality_report.json",
        "silver build markets",
        "silver_markets",
        lambda lake: lake.load_markets_silver_state(),
        lambda lake: lake.load_markets_quality_report(),
    ),
    "market_signals": _LayerSpec(
        "gold/market_signals",
        "_gold_market_signals_backup",
        "market_signals_state.json",
        "market_signals_quality_report.json",
        "gold build market-signals",
        "gold_market_signals",
        lambda lake: lake.load_market_signals_state(),
        lambda lake: lake.load_market_signals_quality_report(),
    ),
    "dfs_silver": _LayerSpec(
        "silver/dfs",
        "_silver_dfs_backup",
        "dfs_silver_state.json",
        "dfs_quality_report.json",
        "silver build dfs",
        "silver_dfs",
        lambda lake: lake.load_dfs_silver_state(),
        lambda lake: lake.load_dfs_quality_report(),
    ),
}


def _holds_recorded_layer(lake: LakeStore, folder: Path, spec: _LayerSpec) -> bool:
    try:
        state = spec.load_state(lake)
    except ValueError:
        return False
    return state is not None and _holds_recorded_tables(folder, spec.layer_path, state.tables)


def _recover_interrupted_layer_publish(lake: LakeStore, layer_key: str) -> str | None:
    spec = _LAYER_SPECS[layer_key]
    layer_dir = lake.root_dir / spec.layer_path
    backup_dir = lake.root_dir / spec.backup_name
    if not backup_dir.exists():
        return None
    if layer_dir.exists():
        if _holds_recorded_layer(lake, layer_dir, spec) or not _holds_recorded_layer(lake, backup_dir, spec):
            shutil.rmtree(backup_dir, ignore_errors=True)
            note = f"removed leftover {backup_dir.name}/ from an interrupted {spec.layer_path} publish"
            logger.warning("%s", note)
            return note
        unrecorded_dir = lake.staging_dir / f"unrecorded_{spec.layer_path.replace('/', '_')}_{uuid.uuid4().hex[:8]}"
        shutil.rmtree(unrecorded_dir, ignore_errors=True)
        unrecorded_dir.parent.mkdir(parents=True, exist_ok=True)
        replace_with_retry(layer_dir, unrecorded_dir)
        try:
            replace_with_retry(backup_dir, layer_dir)
        finally:
            shutil.rmtree(unrecorded_dir, ignore_errors=True)
    else:
        layer_dir.parent.mkdir(parents=True, exist_ok=True)
        replace_with_retry(backup_dir, layer_dir)
    note = f"restored {spec.layer_path}/ from {backup_dir.name}/ after interrupted {spec.layer_path} publish"
    logger.warning("%s", note)
    return note


def recover_interrupted_core_publish(lake: LakeStore) -> str | None:
    """Put back `silver/nfl/` recorded in `core_state.json` when `silver build nfl` died while publishing."""
    return _recover_interrupted_layer_publish(lake, "core")


def recover_interrupted_features_publish(lake: LakeStore) -> str | None:
    """Put back `gold/features/` recorded in `features_state.json` when `gold build features` died while publishing."""
    return _recover_interrupted_layer_publish(lake, "features")


def recover_interrupted_projections_publish(lake: LakeStore) -> str | None:
    """Put back `gold/projections/` recorded in `projections_state.json` when `gold build projections` died while
    publishing."""
    return _recover_interrupted_layer_publish(lake, "projections")


def recover_interrupted_markets_silver_publish(lake: LakeStore) -> str | None:
    """Put back `silver/markets/` recorded in `markets_silver_state.json` when `silver build markets` died mid-publish."""
    return _recover_interrupted_layer_publish(lake, "markets_silver")


def recover_interrupted_market_signals_publish(lake: LakeStore) -> str | None:
    """Put back `gold/market_signals/` recorded in `market_signals_state.json` when `gold build market-signals` died."""
    return _recover_interrupted_layer_publish(lake, "market_signals")


def recover_interrupted_dfs_silver_publish(lake: LakeStore) -> str | None:
    """Put back `silver/dfs/` recorded in `dfs_silver_state.json` when `silver build dfs` died mid-publish."""
    return _recover_interrupted_layer_publish(lake, "dfs_silver")


def _recovery_restores_recorded_layer(lake: LakeStore, layer_key: str) -> bool:
    spec = _LAYER_SPECS[layer_key]
    layer_dir = lake.root_dir / spec.layer_path
    backup_dir = lake.root_dir / spec.backup_name
    if (
        not backup_dir.exists()
        or not (lake.manifest_dir / spec.state_filename).is_file()
        or not _holds_recorded_layer(lake, backup_dir, spec)
    ):
        return False
    state = spec.load_state(lake)
    if state is None:
        return False
    recorded = {rel_path for table in state.tables.values() for rel_path in table.files}
    backup_files = {
        lake.relative_posix_path(layer_dir / path.relative_to(backup_dir))
        for path in backup_dir.rglob("*.parquet")
        if path.is_file()
    }
    return backup_files <= recorded and (not layer_dir.exists() or not _holds_recorded_layer(lake, layer_dir, spec))


def recovery_restores_recorded_core(lake: LakeStore) -> bool:
    """True when `recover_interrupted_core_publish` would put back `_silver_nfl_backup/` and it holds every file
    `core_state.json` records and no other parquet file at its top level or beside a recorded file."""
    return _recovery_restores_recorded_layer(lake, "core")


def recovery_restores_recorded_features(lake: LakeStore) -> bool:
    """True when `recover_interrupted_features_publish` would put back `_gold_features_backup/` and it holds every
    file `features_state.json` records and no other parquet file at its top level."""
    return _recovery_restores_recorded_layer(lake, "features")


def recovery_restores_recorded_projections(lake: LakeStore) -> bool:
    """True when `recover_interrupted_projections_publish` would put back `_gold_projections_backup/` and it holds
    every file `projections_state.json` records and no other parquet file at its top level."""
    return _recovery_restores_recorded_layer(lake, "projections")


def recovery_restores_recorded_markets_silver(lake: LakeStore) -> bool:
    """True when `recover_interrupted_markets_silver_publish` would put back `_silver_markets_backup/` and it holds
    every file `markets_silver_state.json` records and no other parquet file at its top level."""
    return _recovery_restores_recorded_layer(lake, "markets_silver")


def recovery_restores_recorded_market_signals(lake: LakeStore) -> bool:
    """True when `recover_interrupted_market_signals_publish` would put back `_gold_market_signals_backup/` and it
    holds every file `market_signals_state.json` records and no other parquet file at its top level."""
    return _recovery_restores_recorded_layer(lake, "market_signals")


def recovery_restores_recorded_dfs_silver(lake: LakeStore) -> bool:
    """True when `recover_interrupted_dfs_silver_publish` would put back `_silver_dfs_backup/` and it holds every
    file `dfs_silver_state.json` records and no other parquet file at its top level."""
    return _recovery_restores_recorded_layer(lake, "dfs_silver")


def list_changed_files(current: dict[str, str], recorded: dict[str, str]) -> list[str]:
    return sorted(path for path in current.keys() | recorded.keys() if current.get(path) != recorded.get(path))


def _list_changed_recorded_inputs(
    load_upstream_state: Callable[[], _PublishedLayerState | None],
    recorded_inputs: dict[str, str],
) -> list[str]:
    try:
        upstream_state = load_upstream_state()
    except ValueError:
        upstream_state = None
    published: dict[str, str] = {}
    if upstream_state is not None:
        for table_record in upstream_state.tables.values():
            if table_record.files.keys() & recorded_inputs.keys():
                published.update(table_record.files)
    return list_changed_files(published, recorded_inputs)


def list_changed_core_inputs(lake: LakeStore, features_state: FeaturesState) -> list[str]:
    """The Silver NFL files whose checksum in `core_state.json` is not the one `features_state.json` records, sorted.

    Empty when `core_state.json` records the checksums the features were built with, whatever run published them.
    Only the Silver NFL tables of which `features_state.json` records a file are compared, so a table it records no
    file of does not count, while a new or missing file of a recorded table does.
    """
    return _list_changed_recorded_inputs(lake.load_core_state, features_state.core_inputs)


def list_changed_features_inputs(lake: LakeStore, projections_state: ProjectionsState) -> list[str]:
    """The Gold feature files whose checksum in `features_state.json` is not the one `projections_state.json` records,
    sorted."""
    return _list_changed_recorded_inputs(lake.load_features_state, projections_state.features_inputs)


def list_changed_extra_inputs(
    lake: LakeStore,
    recorded_extra_inputs: Mapping[str, str],
    current_extra_inputs: Mapping[str, str] | None = None,
    *,
    bypass_cache: bool = False,
) -> list[str]:
    """Extra input files whose disk SHA-256 differs from `recorded_extra_inputs`."""
    if current_extra_inputs is None:
        existing = [
            (rel_path, file_path)
            for rel_path in recorded_extra_inputs
            if (file_path := lake.root_dir / rel_path).is_file()
        ]
        digests = hash_files_sha256(
            [file_path for _, file_path in existing],
            lake_root=lake.root_dir,
            bypass_cache=bypass_cache,
            read_only=lake.read_only,
        )
        current = {rel_path: digests[file_path] for rel_path, file_path in existing}
    else:
        current = dict(current_extra_inputs)
    return list_changed_files(current, dict(recorded_extra_inputs))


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


def _scan_and_verify_parquet_layer(
    lake: LakeStore,
    layer_dir: Path,
    expected_hashes: dict[str, str | None],
    manifest_label: str,
    *,
    bypass_cache: bool = False,
) -> tuple[dict[str, str], list[Path]]:
    layer_rel = lake.relative_posix_path(layer_dir)
    if _is_reparse_link(layer_dir):
        raise ValueError(f"cannot create snapshot: {layer_rel}/ is a symlink or junction")
    actual_files: dict[str, Path] = {}
    if layer_dir.is_dir():
        for path in sorted(layer_dir.rglob("*")):
            if _is_reparse_link(path):
                raise ValueError(f"cannot create snapshot: {lake.relative_posix_path(path)} is a symlink or junction")
            if path.is_file() and path.suffix == ".parquet":
                actual_files[lake.relative_posix_path(path)] = path

    ordered_expected: list[tuple[str, str | None, Path]] = []
    for rel_path, expected_sha256 in sorted(expected_hashes.items()):
        file_path = actual_files.get(rel_path)
        if file_path is None:
            raise ValueError(f"cannot create snapshot: {rel_path} is missing from {layer_rel}/")
        ordered_expected.append((rel_path, expected_sha256, file_path))

    try:
        digests = hash_files_sha256(
            [file_path for _, _, file_path in ordered_expected],
            lake_root=lake.root_dir,
            bypass_cache=bypass_cache,
            read_only=lake.read_only,
        )
    except OSError:
        digests = {}
        for rel_path, _, file_path in ordered_expected:
            try:
                digests[file_path] = compute_file_sha256(
                    file_path,
                    lake_root=lake.root_dir,
                    bypass_cache=bypass_cache,
                    read_only=lake.read_only,
                )
            except OSError as error:
                raise ValueError(
                    f"cannot create snapshot: {rel_path} cannot be read ({type(error).__name__})"
                ) from error

    actual_hashes: dict[str, str] = {}
    verified_paths: list[Path] = []
    for rel_path, expected_sha256, file_path in ordered_expected:
        actual_sha256 = digests[file_path]
        if expected_sha256 is not None and actual_sha256 != expected_sha256:
            raise ValueError(f"cannot create snapshot: {rel_path} does not match {manifest_label}")
        actual_hashes[rel_path] = actual_sha256
        verified_paths.append(file_path)

    untracked_files = sorted(actual_files.keys() - expected_hashes.keys())
    if untracked_files:
        raise ValueError(f"cannot create snapshot: untracked file(s) on disk: {', '.join(untracked_files)}")
    return actual_hashes, verified_paths


def _validate_published_layer_matches_state(
    lake: LakeStore,
    spec: _LayerSpec,
    tables: dict[str, CoreTableRecord],
    *,
    bypass_cache: bool = False,
) -> list[Path]:
    layer_dir = lake.root_dir / spec.layer_path
    manifest_rel = f"manifest/{spec.state_filename}"
    if _is_reparse_link(layer_dir):
        raise ValueError(f"cannot create snapshot: {spec.layer_path}/ is a symlink or junction")
    if not layer_dir.is_dir():
        raise ValueError(
            f"cannot create snapshot: {spec.layer_path}/ directory is missing; run {spec.build_command} first"
        )
    if not tables:
        raise ValueError(f"cannot create snapshot: {manifest_rel} records no {spec.layer_path} tables")

    root_table_names = {path.stem for path in layer_dir.glob("*.parquet") if path.is_file()}
    dir_table_names = {
        subdir.name
        for subdir in layer_dir.iterdir()
        if subdir.is_dir() and any(path.is_file() for path in subdir.glob("*.parquet"))
    }
    if colliding_names := sorted(root_table_names & dir_table_names):
        raise ValueError(
            f"cannot create snapshot: colliding {spec.layer_path} table name(s): {', '.join(colliding_names)}"
        )

    expected_hashes: dict[str, str | None] = {}
    for table_name, table_record in sorted(tables.items()):
        if not table_record.files:
            raise ValueError(f"cannot create snapshot: {spec.layer_path}/{table_name} has no files in {manifest_rel}")
        expected_hashes.update(table_record.files)
    if not expected_hashes:
        raise ValueError(
            f"cannot create snapshot: {spec.layer_path}/ contains no parquet files; run {spec.build_command} first"
        )

    _, verified_paths = _scan_and_verify_parquet_layer(
        lake, layer_dir, expected_hashes, manifest_rel, bypass_cache=bypass_cache
    )
    return verified_paths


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


def _collect_bronze_market_watermarks(lake: LakeStore) -> dict[str, dict[str, object]]:
    """Summarize market stream watermarks and blob counts from spool SQLite and compacted partitions."""
    by_source: dict[str, dict[str, object]] = {}

    def _source_entry(source_name: str) -> dict[str, object]:
        return by_source.setdefault(
            source_name,
            {
                "latest_observation_utc": None,
                "latest_cycle_utc": None,
                "job_watermarks": {},
                "compacted_hours": [],
                "latest_compacted_hour": None,
                "compacted_blob_files": 0,
                "known_blob_count": 0,
                "spooled_blob_count": 0,
            },
        )

    if lake.markets_spool_db_path.is_file():
        connection = sqlite3.connect(str(lake.markets_spool_db_path), timeout=5.0)
        try:
            connection.execute("PRAGMA query_only = ON")
            tables = {
                row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()
            }
            if "spooled_observations" in tables:
                for source_name, latest_obs in connection.execute(
                    "SELECT source_name, MAX(captured_at_utc) FROM spooled_observations GROUP BY source_name"
                ).fetchall():
                    if isinstance(source_name, str) and source_name:
                        _source_entry(source_name)["latest_observation_utc"] = latest_obs
            if "spooled_cycles" in tables:
                for source_name, latest_cycle in connection.execute(
                    "SELECT source_name, MAX(COALESCE(finished_at_utc, started_at_utc)) "
                    "FROM spooled_cycles GROUP BY source_name"
                ).fetchall():
                    if isinstance(source_name, str) and source_name:
                        _source_entry(source_name)["latest_cycle_utc"] = latest_cycle
            if "job_watermarks" in tables:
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
            if "known_blobs" in tables:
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
        compacted_hours: dict[str, set[str]] = {}
        for table_dir in sorted(p for p in lake.markets_dir.iterdir() if p.is_dir() and not p.name.startswith("_")):
            for hr_dir in sorted(table_dir.glob("source=*/dt=*/hr=*")):
                if not hr_dir.is_dir():
                    continue
                parquet_count = sum(1 for p in hr_dir.iterdir() if p.is_file() and p.suffix == ".parquet")
                if not parquet_count:
                    continue
                source_name = hr_dir.parent.parent.name.removeprefix("source=")
                if not source_name:
                    continue
                dt_value = hr_dir.parent.name.removeprefix("dt=")
                hr_value = hr_dir.name.removeprefix("hr=")
                compacted_hours.setdefault(source_name, set()).add(f"{dt_value}T{hr_value}")
                if table_dir.name == "blobs":
                    entry = _source_entry(source_name)
                    entry["compacted_blob_files"] = int(entry["compacted_blob_files"]) + parquet_count
        for source_name, hours in compacted_hours.items():
            sorted_hours = sorted(hours)
            entry = _source_entry(source_name)
            entry["compacted_hours"] = sorted_hours
            entry["latest_compacted_hour"] = sorted_hours[-1] if sorted_hours else None

    return {source_name: by_source[source_name] for source_name in sorted(by_source)}


def _collect_optional_snapshot_layer(
    lake: LakeStore,
    layer_key: str,
    *,
    reject_untracked_without_state: bool = False,
    allow_raw_parquets_without_state: bool = False,
    missing_prerequisite_error: str | None = None,
    bypass_cache: bool = False,
) -> tuple[_PublishedLayerState | None, list[Path], list[str], bool]:
    spec = _LAYER_SPECS[layer_key]
    layer_dir = lake.root_dir / spec.layer_path
    if _is_reparse_link(layer_dir):
        raise ValueError(f"cannot create snapshot: {spec.layer_path}/ is a symlink or junction")
    state = spec.load_state(lake)
    if state is not None:
        if missing_prerequisite_error is not None:
            raise ValueError(missing_prerequisite_error)
        parquet_files = _validate_published_layer_matches_state(lake, spec, state.tables, bypass_cache=bypass_cache)
        report = spec.load_report(lake)
        include_report = report is not None and report.run_id == state.run_id
        manifest_names = [spec.state_filename, *([spec.report_filename] if include_report else [])]
        return state, parquet_files, manifest_names, include_report
    if reject_untracked_without_state and layer_dir.is_dir() and any(layer_dir.rglob("*.parquet")):
        raise ValueError(
            f"cannot create snapshot: {spec.layer_path}/ holds files that manifest/{spec.state_filename} does not "
            f"record; run {spec.build_command} first"
        )
    if allow_raw_parquets_without_state and layer_dir.is_dir():
        parquet_files = []
        for path in sorted(layer_dir.rglob("*")):
            if _is_reparse_link(path):
                raise ValueError(f"cannot create snapshot: {lake.relative_posix_path(path)} is a symlink or junction")
            if path.is_file() and path.suffix == ".parquet":
                parquet_files.append(path)
        return None, parquet_files, [], False
    return None, [], [], False


def create_snapshot(lake: LakeStore, name: str | None = None, note: str | None = None) -> SnapshotRecord:
    """Create a lean immutable consumer snapshot under `snapshots/<snapshot_id>/`."""
    lake._require_writable()
    if name is not None:
        validate_snapshot_id(name)
    if not lake.root_dir.is_dir():
        raise ValueError(f"lake directory not found: {lake.root_dir}")

    created_at = utc_now()
    with lake.acquire_lock("snapshot"), use_sha256_cache(lake.root_dir, bypass_cache=True):
        lock_resources = ("nflverse", *(spec.lock_resource for spec in _LAYER_SPECS.values()))
        if active_locks := [resource for resource in lock_resources if lake.is_lock_held(resource)]:
            raise LakeLocked(
                "cannot create snapshot while a build/ingest lock is active or an interrupted publish backup exists "
                f"(active locks: {', '.join(active_locks)})"
            )
        if existing_backups := [
            spec.backup_name for spec in _LAYER_SPECS.values() if (lake.root_dir / spec.backup_name).exists()
        ]:
            raise ValueError(
                "cannot create snapshot while a build/ingest lock is active or an interrupted publish backup exists "
                f"(backup directories: {', '.join(existing_backups)})"
            )
        for path, label in (
            (lake.snapshots_dir, str(lake.snapshots_dir)),
            (lake.silver_dir, "cannot create snapshot: silver/"),
            (lake.gold_dir, "cannot create snapshot: gold/"),
        ):
            if _is_reparse_link(path):
                raise ValueError(f"{label} is a symlink or junction")

        core_spec = _LAYER_SPECS["core"]
        core_state = lake.load_core_state()
        if core_state is None:
            raise ValueError("cannot create snapshot: manifest/core_state.json is missing; run silver build nfl first")
        silver_nfl_files = _validate_published_layer_matches_state(
            lake, core_spec, core_state.tables, bypass_cache=True
        )

        features_state, features_files, features_manifests, include_features_report = _collect_optional_snapshot_layer(
            lake, "features", reject_untracked_without_state=True, bypass_cache=True
        )
        assert features_state is None or isinstance(features_state, FeaturesState)
        if features_state is not None:
            features_extra_current = (
                {
                    "silver/dfs/dfs_game_line.parquet": compute_file_sha256(
                        dfs_game_line_path, lake_root=lake.root_dir, bypass_cache=True
                    )
                }
                if (dfs_game_line_path := lake.silver_dfs_dir / "dfs_game_line.parquet").is_file()
                else {}
            )
            if stale := [
                *list_changed_core_inputs(lake, features_state),
                *list_changed_extra_inputs(
                    lake, features_state.extra_inputs, features_extra_current, bypass_cache=True
                ),
            ]:
                raise ValueError(
                    f"cannot create snapshot: gold/features/ is behind silver/nfl/ ({', '.join(stale)}); "
                    "run gold build features first"
                )

        projections_state, projections_files, projections_manifests, include_projections_report = (
            _collect_optional_snapshot_layer(
                lake,
                "projections",
                reject_untracked_without_state=True,
                missing_prerequisite_error=(
                    "cannot create snapshot: gold/projections/ is present without manifest/features_state.json; "
                    "run gold build features and gold build projections first"
                    if features_state is None
                    else None
                ),
                bypass_cache=True,
            )
        )
        assert projections_state is None or isinstance(projections_state, ProjectionsState)
        if projections_state is not None:
            projections_extra_current = (
                {
                    "silver/dfs/dfs_pregame_roster.parquet": compute_file_sha256(
                        roster_path, lake_root=lake.root_dir, bypass_cache=True
                    )
                }
                if (roster_path := lake.silver_dfs_dir / "dfs_pregame_roster.parquet").is_file()
                else {}
            )
            if stale := [
                *list_changed_features_inputs(lake, projections_state),
                *list_changed_extra_inputs(
                    lake, projections_state.extra_inputs, projections_extra_current, bypass_cache=True
                ),
            ]:
                raise ValueError(
                    f"cannot create snapshot: gold/projections/ is behind gold/features/ ({', '.join(stale)}); "
                    "run gold build projections first"
                )

        _, silver_markets_files, markets_manifests, _ = _collect_optional_snapshot_layer(
            lake, "markets_silver", allow_raw_parquets_without_state=True, bypass_cache=True
        )
        _, silver_dfs_files, dfs_manifests, _ = _collect_optional_snapshot_layer(
            lake, "dfs_silver", reject_untracked_without_state=True, bypass_cache=True
        )
        _, gold_market_signals_files, signals_manifests, _ = _collect_optional_snapshot_layer(
            lake, "market_signals", bypass_cache=True
        )

        if not (lake.manifest_dir / "ingest_manifest.json").is_file():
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
                sa_rel = lake.relative_posix_path(lake.set_aside_file_path(entry["dataset"], entry["filename"]))
                expected_set_aside[sa_rel] = entry.get("set_aside_sha256") or None

        actual_clean_hashes, _ = _scan_and_verify_parquet_layer(
            lake, lake.clean_dir, expected_clean, "manifest/ingest_manifest.json", bypass_cache=True
        )
        actual_set_aside_hashes, _ = _scan_and_verify_parquet_layer(
            lake, lake.set_aside_dir, expected_set_aside, "manifest/ingest_manifest.json", bypass_cache=True
        )
        if stale_clean := list_changed_files(actual_clean_hashes, core_state.clean_inputs):
            raise ValueError(
                f"cannot create snapshot: silver/nfl/ is behind bronze/nflverse/clean/ ({', '.join(stale_clean)}); "
                "run silver build nfl first"
            )
        bronze_market_watermarks = _collect_bronze_market_watermarks(lake)

        quality_report = lake.load_quality_report()
        include_quality_report = quality_report is not None and quality_report.run_id == core_state.run_id

        if name is not None:
            snapshot_id = name
            if _snapshot_id_collides(lake, snapshot_id):
                raise ValueError(f"snapshot {snapshot_id!r} already exists")
        else:
            snapshot_id = next(
                (
                    candidate
                    for _ in range(16)
                    if not _snapshot_id_collides(
                        lake, candidate := f"snap_{created_at:%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:4]}"
                    )
                ),
                "",
            )
            if not snapshot_id:
                raise ValueError("could not allocate a unique snapshot id")

        source_files: list[Path] = [
            *silver_nfl_files,
            *silver_markets_files,
            *silver_dfs_files,
            *features_files,
            *projections_files,
            *gold_market_signals_files,
        ]
        manifest_names = [
            *_SNAPSHOT_MANIFEST_FILES,
            *markets_manifests,
            *dfs_manifests,
            *features_manifests,
            *projections_manifests,
            *signals_manifests,
        ]
        for manifest_name in manifest_names:
            if manifest_name == "quality_report.json" and not include_quality_report:
                continue
            manifest_path = lake.manifest_dir / manifest_name
            if manifest_path.is_file():
                source_files.append(manifest_path)

        staged_dir = lake.staging_dir / f"snap_{created_at:%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:8]}"
        shutil.rmtree(staged_dir, ignore_errors=True)
        try:
            staged_dir.mkdir(parents=True, exist_ok=True)
            copied_paths: list[tuple[str, Path]] = []
            for src_path in source_files:
                rel_posix = lake.relative_posix_path(src_path)
                dst_path = staged_dir / rel_posix
                dst_path.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(src_path, dst_path)
                copied_paths.append((rel_posix, dst_path))
            digests = hash_files_sha256([dst_path for _, dst_path in copied_paths], bypass_cache=True)
            entries = [
                SnapshotFileEntry(
                    relative_path=rel_posix,
                    size_bytes=dst_path.stat().st_size,
                    sha256=digests[dst_path],
                )
                for rel_posix, dst_path in copied_paths
            ]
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
            write_json_atomic(staged_dir / "snapshot.json", record.model_dump())
            lake.snapshots_dir.mkdir(parents=True, exist_ok=True)
            replace_with_retry(staged_dir, lake.snapshots_dir / snapshot_id)
        finally:
            shutil.rmtree(staged_dir, ignore_errors=True)
    for missing, label, spec, state in (
        (not include_quality_report, "quality report", core_spec, core_state),
        (
            features_state is not None and not include_features_report,
            "features quality report",
            _LAYER_SPECS["features"],
            features_state,
        ),
        (
            projections_state is not None and not include_projections_report,
            "projections quality report",
            _LAYER_SPECS["projections"],
            projections_state,
        ),
    ):
        if missing and state is not None:
            logger.warning(
                "snapshot %s holds no %s: manifest/%s is not the one %s run %s wrote",
                snapshot_id,
                label,
                spec.report_filename,
                spec.layer_path if spec.layer_path == "silver/nfl" else spec.layer_path.split("/")[-1],
                state.run_id,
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

    def _invalid(message: str) -> SnapshotVerification:
        return SnapshotVerification(snapshot_id=snapshot_id, valid=False, checked_file_count=0, errors=[message])

    snap_dir = _exact_snapshot_dir(lake, snapshot_id)
    if snap_dir is None:
        return _invalid(f"snapshot {snapshot_id!r} does not exist")
    manifest_path = snap_dir / "snapshot.json"
    if not manifest_path.is_file():
        return _invalid(f"snapshot {snapshot_id!r} is missing snapshot.json")
    try:
        record = SnapshotRecord.model_validate_json(manifest_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        return _invalid(f"snapshot {snapshot_id!r} has corrupt snapshot.json: {error}")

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

    present_entries: list[tuple[SnapshotFileEntry, Path]] = []
    for entry in record.files:
        file_path = actual_files.get(entry.relative_path)
        if file_path is None:
            if entry.relative_path not in reparse_links:
                if _is_reparse_link(snap_dir / entry.relative_path):
                    errors.append(f"{entry.relative_path}: symlink or junction is not allowed in snapshot")
                else:
                    errors.append(f"{entry.relative_path}: missing file in snapshot")
            continue
        present_entries.append((entry, file_path))

    try:
        digests = hash_files_sha256([file_path for _, file_path in present_entries], bypass_cache=True)
    except OSError:
        digests = {}

    for entry, file_path in present_entries:
        try:
            actual_size = file_path.stat().st_size
            actual_sha256 = digests.get(file_path) or compute_file_sha256(file_path, bypass_cache=True)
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
