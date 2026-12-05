"""SQLite WAL spool and content-addressed Zstd blob storage for Bronze market streams."""

from __future__ import annotations

import contextlib
import hashlib
import os
import random
import sqlite3
import threading
import time
import uuid
from collections.abc import Iterator, Sequence
from compression import zstd
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

from nfl_lake.bronze.streams.transport import CircuitBreakerState, DlqWriteRecord, EndpointValidators
from nfl_lake.platform.store import LakeStore, replace_with_retry, utc_now

CompletenessStatus = Literal["complete", "partial"]
_VALID_COMPLETENESS = frozenset({"complete", "partial"})
_SQLITE_CHUNK_SIZE = 500

_DDL_STATEMENTS = (
    """
    CREATE TABLE IF NOT EXISTS known_blobs (
        payload_sha256 TEXT PRIMARY KEY,
        raw_byte_length INTEGER NOT NULL,
        zstd_byte_length INTEGER NOT NULL,
        first_seen_utc TEXT NOT NULL,
        utc_hour TEXT NOT NULL,
        source_name TEXT NOT NULL,
        endpoint_name TEXT NOT NULL,
        compacted_at_utc TEXT
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_known_blobs_compaction
    ON known_blobs (compacted_at_utc, utc_hour)
    """,
    """
    CREATE TABLE IF NOT EXISTS spooled_observations (
        observation_id TEXT PRIMARY KEY,
        cycle_id TEXT NOT NULL,
        source_name TEXT NOT NULL,
        endpoint_name TEXT NOT NULL,
        job_name TEXT NOT NULL,
        request_url TEXT NOT NULL,
        request_key TEXT NOT NULL,
        captured_at_utc TEXT NOT NULL,
        utc_hour TEXT NOT NULL,
        http_status INTEGER NOT NULL,
        not_modified INTEGER NOT NULL,
        payload_sha256 TEXT,
        previous_sha256 TEXT,
        wire_bytes INTEGER NOT NULL,
        raw_byte_length INTEGER NOT NULL,
        elapsed_ms REAL NOT NULL,
        completeness_status TEXT NOT NULL,
        completeness_detail TEXT,
        item_count INTEGER NOT NULL,
        schema_fingerprint TEXT,
        etag TEXT,
        last_modified TEXT,
        compacted INTEGER NOT NULL DEFAULT 0
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_spooled_observations_compaction
    ON spooled_observations (compacted, utc_hour)
    """,
    """
    CREATE TABLE IF NOT EXISTS spooled_cycles (
        cycle_id TEXT PRIMARY KEY,
        source_name TEXT NOT NULL,
        job_name TEXT NOT NULL,
        started_at_utc TEXT NOT NULL,
        finished_at_utc TEXT NOT NULL,
        utc_hour TEXT NOT NULL,
        cycle_status TEXT NOT NULL,
        request_count INTEGER NOT NULL,
        ok_count INTEGER NOT NULL,
        not_modified_count INTEGER NOT NULL,
        error_count INTEGER NOT NULL,
        total_wire_bytes INTEGER NOT NULL,
        completeness_status TEXT NOT NULL,
        detail TEXT,
        compacted INTEGER NOT NULL DEFAULT 0
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_spooled_cycles_compaction
    ON spooled_cycles (compacted, utc_hour)
    """,
    """
    CREATE TABLE IF NOT EXISTS spooled_backfill (
        backfill_id TEXT PRIMARY KEY,
        source_name TEXT NOT NULL,
        entity_key TEXT NOT NULL,
        endpoint_name TEXT NOT NULL,
        window_start_utc TEXT NOT NULL,
        window_end_utc TEXT NOT NULL,
        captured_at_utc TEXT NOT NULL,
        utc_hour TEXT NOT NULL,
        payload_sha256 TEXT NOT NULL,
        completeness_status TEXT NOT NULL,
        item_count INTEGER NOT NULL,
        cursor_value TEXT,
        compacted INTEGER NOT NULL DEFAULT 0
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_spooled_backfill_compaction
    ON spooled_backfill (compacted, utc_hour)
    """,
    """
    CREATE TABLE IF NOT EXISTS spooled_dlq (
        dlq_id TEXT PRIMARY KEY,
        cycle_id TEXT,
        source_name TEXT NOT NULL,
        endpoint_name TEXT NOT NULL,
        request_url TEXT NOT NULL,
        captured_at_utc TEXT NOT NULL,
        utc_hour TEXT NOT NULL,
        error_kind TEXT NOT NULL,
        http_status INTEGER,
        error_message TEXT NOT NULL,
        body_snippet TEXT NOT NULL,
        compacted INTEGER NOT NULL DEFAULT 0
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_spooled_dlq_compaction
    ON spooled_dlq (compacted, utc_hour)
    """,
    """
    CREATE TABLE IF NOT EXISTS spooled_drift (
        drift_id TEXT PRIMARY KEY,
        cycle_id TEXT NOT NULL,
        source_name TEXT NOT NULL,
        endpoint_name TEXT NOT NULL,
        detected_at_utc TEXT NOT NULL,
        utc_hour TEXT NOT NULL,
        previous_fingerprint TEXT,
        current_fingerprint TEXT NOT NULL,
        added_paths_json TEXT NOT NULL,
        removed_paths_json TEXT NOT NULL,
        type_changes_json TEXT NOT NULL,
        compacted INTEGER NOT NULL DEFAULT 0
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_spooled_drift_compaction
    ON spooled_drift (compacted, utc_hour)
    """,
    """
    CREATE TABLE IF NOT EXISTS endpoint_state (
        source_name TEXT NOT NULL,
        endpoint_name TEXT NOT NULL,
        request_key TEXT NOT NULL,
        last_payload_sha256 TEXT,
        etag TEXT,
        last_modified TEXT,
        last_schema_fingerprint TEXT,
        last_schema_json TEXT,
        last_captured_at_utc TEXT,
        last_cursor TEXT,
        PRIMARY KEY (source_name, endpoint_name, request_key)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS circuit_breakers (
        source_name TEXT NOT NULL,
        endpoint_name TEXT NOT NULL,
        state TEXT NOT NULL,
        consecutive_failures INTEGER NOT NULL,
        open_until_utc TEXT,
        cooldown_until_utc TEXT,
        last_error TEXT,
        updated_at_utc TEXT NOT NULL,
        PRIMARY KEY (source_name, endpoint_name)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS job_watermarks (
        source_name TEXT NOT NULL,
        job_name TEXT NOT NULL,
        last_run_at_utc TEXT NOT NULL,
        last_success_at_utc TEXT,
        last_completeness_status TEXT NOT NULL,
        PRIMARY KEY (source_name, job_name)
    )
    """,
)


def _ensure_utc(timestamp: datetime) -> datetime:
    if timestamp.tzinfo is None:
        return timestamp.replace(tzinfo=UTC)
    return timestamp.astimezone(UTC)


def _format_sqlite_utc(timestamp: datetime) -> str:
    return _ensure_utc(timestamp).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _parse_sqlite_utc(raw: str | None) -> datetime | None:
    if raw is None or not raw:
        return None
    parsed = datetime.fromisoformat(raw)
    return _ensure_utc(parsed)


def _utc_hour_key(timestamp: datetime) -> str:
    return _ensure_utc(timestamp).strftime("%Y-%m-%dT%H")


def _chunked(values: Sequence[str], size: int = _SQLITE_CHUNK_SIZE) -> Iterator[Sequence[str]]:
    for start in range(0, len(values), size):
        yield values[start : start + size]


def _mkdir_concurrent_safe(path: Path) -> None:
    for delay in (0.005, 0.01, 0.02, 0.05):
        try:
            path.mkdir(parents=True, exist_ok=True)
            return
        except PermissionError:
            if path.is_dir():
                return
            time.sleep(delay)
    path.mkdir(parents=True, exist_ok=True)


@dataclass(frozen=True)
class BlobWriteResult:
    """Result of content-addressed Zstd blob storage."""

    payload_sha256: str
    raw_byte_length: int
    zstd_byte_length: int
    was_new: bool


@dataclass(frozen=True)
class EndpointStateRecord:
    """Persisted validator, schema baseline, and cursor state for one endpoint request key."""

    source_name: str
    endpoint_name: str
    request_key: str
    last_payload_sha256: str | None
    etag: str | None
    last_modified: str | None
    last_schema_fingerprint: str | None
    last_schema_json: str | None
    last_captured_at_utc: datetime | None
    last_cursor: str | None


@dataclass(frozen=True)
class JobWatermarkRecord:
    """Persisted cadence watermark for one `(source_name, job_name)` pair."""

    source_name: str
    job_name: str
    last_run_at_utc: datetime
    last_success_at_utc: datetime | None
    last_completeness_status: str


@dataclass(frozen=True)
class SpooledObservationRow:
    observation_id: str
    cycle_id: str
    source_name: str
    endpoint_name: str
    job_name: str
    request_url: str
    request_key: str
    captured_at_utc: datetime
    utc_hour: str
    http_status: int
    not_modified: bool
    payload_sha256: str | None
    previous_sha256: str | None
    wire_bytes: int
    raw_byte_length: int
    elapsed_ms: float
    completeness_status: str
    completeness_detail: str | None
    item_count: int
    schema_fingerprint: str | None
    etag: str | None
    last_modified: str | None


@dataclass(frozen=True)
class KnownBlobRow:
    payload_sha256: str
    raw_byte_length: int
    zstd_byte_length: int
    first_seen_utc: datetime
    utc_hour: str
    source_name: str
    endpoint_name: str


@dataclass(frozen=True)
class SpooledCycleRow:
    cycle_id: str
    source_name: str
    job_name: str
    started_at_utc: datetime
    finished_at_utc: datetime
    utc_hour: str
    cycle_status: str
    request_count: int
    ok_count: int
    not_modified_count: int
    error_count: int
    total_wire_bytes: int
    completeness_status: str
    detail: str | None


@dataclass(frozen=True)
class SpooledBackfillRow:
    backfill_id: str
    source_name: str
    entity_key: str
    endpoint_name: str
    window_start_utc: datetime
    window_end_utc: datetime
    captured_at_utc: datetime
    utc_hour: str
    payload_sha256: str
    completeness_status: str
    item_count: int
    cursor_value: str | None


@dataclass(frozen=True)
class SpooledDlqRow:
    dlq_id: str
    cycle_id: str | None
    source_name: str
    endpoint_name: str
    request_url: str
    captured_at_utc: datetime
    utc_hour: str
    error_kind: str
    http_status: int | None
    error_message: str
    body_snippet: str


@dataclass(frozen=True)
class SpooledDriftRow:
    drift_id: str
    cycle_id: str
    source_name: str
    endpoint_name: str
    detected_at_utc: datetime
    utc_hour: str
    previous_fingerprint: str | None
    current_fingerprint: str
    added_paths_json: str
    removed_paths_json: str
    type_changes_json: str


@dataclass(frozen=True)
class UncompactedSpoolBatch:
    """Snapshot of eligible uncompacted rows ready for Parquet compaction."""

    observations: tuple[SpooledObservationRow, ...]
    blobs: tuple[KnownBlobRow, ...]
    cycles: tuple[SpooledCycleRow, ...]
    backfill: tuple[SpooledBackfillRow, ...]
    dlq: tuple[SpooledDlqRow, ...]
    drift: tuple[SpooledDriftRow, ...]

    @property
    def is_empty(self) -> bool:
        return not (self.observations or self.blobs or self.cycles or self.backfill or self.dlq or self.drift)


@dataclass(frozen=True)
class SourceSpoolSummary:
    """Per-source spool, cooldown, circuit breaker, and watermark summary."""

    source_name: str
    uncompacted_observations: int
    uncompacted_cycles: int
    uncompacted_backfill: int
    uncompacted_dlq: int
    uncompacted_drift: int
    uncompacted_blobs: int
    latest_observation_utc: datetime | None
    cooldown_until_utc: datetime | None
    open_circuit_breakers: int
    job_watermarks: dict[str, JobWatermarkRecord]


@dataclass(frozen=True)
class SpoolStatusSummary:
    """Aggregate Bronze market stream spool status for status reporting and snapshots."""

    uncompacted_observations: int
    uncompacted_blobs: int
    uncompacted_cycles: int
    uncompacted_backfill: int
    uncompacted_dlq: int
    uncompacted_drift: int
    total_known_blobs: int
    sources: dict[str, SourceSpoolSummary]
    circuit_breakers: tuple[CircuitBreakerState, ...]


class StreamSpool:
    """SQLite WAL spool and content-addressed Zstd blob store for Bronze market streams."""

    def __init__(self, lake: LakeStore) -> None:
        self.lake = lake
        self.db_path: Path = lake.markets_spool_db_path
        self.blobs_dir: Path = lake.markets_spool_blobs_dir
        self._schema_ready = False
        self._write_lock = threading.RLock()

    def _require_writable(self) -> None:
        if self.lake.read_only:
            raise PermissionError(f"{self.lake.root_dir} is a read-only snapshot store")

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.db_path, timeout=15.0, isolation_level=None)
        connection.execute("PRAGMA busy_timeout=15000")
        connection.execute("PRAGMA synchronous=NORMAL")
        return connection

    def ensure_schema(self) -> None:
        """Create the spool database, enable WAL mode, and ensure all 9 tables exist."""
        with self._write_lock:
            if self._schema_ready and self.db_path.is_file():
                return
            self._require_writable()
            _mkdir_concurrent_safe(self.db_path.parent)
            _mkdir_concurrent_safe(self.blobs_dir)
            deadline = time.monotonic() + 15.0
            backoff = 0.01
            while True:
                connection: sqlite3.Connection | None = None
                committed = False
                try:
                    connection = self._connect()
                    mode_row = connection.execute("PRAGMA journal_mode").fetchone()
                    current_mode = str(mode_row[0]).lower() if mode_row is not None else ""
                    if current_mode != "wal":
                        connection.execute("PRAGMA journal_mode=WAL")
                    connection.execute("BEGIN IMMEDIATE")
                    for ddl in _DDL_STATEMENTS:
                        connection.execute(ddl)
                    connection.execute("COMMIT")
                    committed = True
                    self._schema_ready = True
                    return
                except sqlite3.OperationalError as error:
                    message = str(error).lower()
                    if ("locked" not in message and "busy" not in message) or time.monotonic() >= deadline:
                        raise
                finally:
                    if connection is not None:
                        if not committed:
                            with contextlib.suppress(sqlite3.Error):
                                connection.execute("ROLLBACK")
                        connection.close()
                time.sleep(backoff + random.uniform(0.0, 0.015))
                backoff = min(0.1, backoff * 1.5)

    @contextlib.contextmanager
    def _write_transaction(self) -> Iterator[sqlite3.Connection]:
        with self._write_lock:
            self.ensure_schema()
            connection = self._connect()
            committed = False
            try:
                connection.execute("BEGIN IMMEDIATE")
                yield connection
                connection.execute("COMMIT")
                committed = True
            finally:
                if not committed:
                    with contextlib.suppress(sqlite3.Error):
                        connection.execute("ROLLBACK")
                connection.close()

    @contextlib.contextmanager
    def _read_connection(self) -> Iterator[sqlite3.Connection | None]:
        if not self.db_path.is_file():
            yield None
            return
        if not self.lake.read_only and not self._schema_ready:
            self.ensure_schema()
        connection = self._connect()
        try:
            yield connection
        finally:
            connection.close()

    def blob_file_path(self, payload_sha256: str) -> Path:
        """Return the `_spool/blobs/<sha[:2]>/<sha>.zst` path for a SHA-256 hex digest."""
        return self.blobs_dir / payload_sha256[:2] / f"{payload_sha256}.zst"

    def read_blob_bytes(self, payload_sha256: str) -> bytes:
        """Read and decompress a spooled Zstd blob by its SHA-256 hex digest."""
        return zstd.decompress(self.blob_file_path(payload_sha256).read_bytes())

    def write_blob_if_new(
        self,
        payload_bytes: bytes,
        *,
        source_name: str,
        endpoint_name: str,
        first_seen_utc: datetime | None = None,
    ) -> BlobWriteResult:
        """Store a Zstd-compressed blob under `_spool/blobs/` and record it in `known_blobs` if unseen."""
        self._require_writable()
        self.ensure_schema()
        payload_sha256 = hashlib.sha256(payload_bytes).hexdigest()
        raw_byte_length = len(payload_bytes)

        with self._read_connection() as connection:
            if connection is not None:
                row = connection.execute(
                    "SELECT raw_byte_length, zstd_byte_length FROM known_blobs WHERE payload_sha256 = ?",
                    (payload_sha256,),
                ).fetchone()
                if row is not None:
                    return BlobWriteResult(
                        payload_sha256=payload_sha256,
                        raw_byte_length=int(row[0]),
                        zstd_byte_length=int(row[1]),
                        was_new=False,
                    )

        compressed = zstd.compress(payload_bytes)
        zstd_byte_length = len(compressed)
        blob_path = self.blob_file_path(payload_sha256)
        _mkdir_concurrent_safe(blob_path.parent)
        if not blob_path.is_file():
            temp_path = blob_path.parent / f".{payload_sha256}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp"
            try:
                with open(temp_path, "wb") as file_handle:
                    file_handle.write(compressed)
                    file_handle.flush()
                    os.fsync(file_handle.fileno())
                replace_with_retry(temp_path, blob_path)
            finally:
                temp_path.unlink(missing_ok=True)

        seen_at = _ensure_utc(first_seen_utc or utc_now())
        with self._write_transaction() as connection:
            cursor = connection.execute(
                """
                INSERT OR IGNORE INTO known_blobs (
                    payload_sha256, raw_byte_length, zstd_byte_length,
                    first_seen_utc, utc_hour, source_name, endpoint_name, compacted_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, NULL)
                """,
                (
                    payload_sha256,
                    raw_byte_length,
                    zstd_byte_length,
                    _format_sqlite_utc(seen_at),
                    _utc_hour_key(seen_at),
                    source_name,
                    endpoint_name,
                ),
            )
            was_new = cursor.rowcount == 1
        return BlobWriteResult(
            payload_sha256=payload_sha256,
            raw_byte_length=raw_byte_length,
            zstd_byte_length=zstd_byte_length,
            was_new=was_new,
        )

    def get_source_cooldown_until(self, source_name: str) -> datetime | None:
        """Return the latest source-wide cooldown timestamp across all endpoints for `source_name`."""
        with self._read_connection() as connection:
            if connection is None:
                return None
            try:
                row = connection.execute(
                    "SELECT MAX(cooldown_until_utc) FROM circuit_breakers WHERE source_name = ?",
                    (source_name,),
                ).fetchone()
            except sqlite3.OperationalError:
                return None
            if row is None:
                return None
            return _parse_sqlite_utc(row[0])

    def set_source_cooldown(
        self,
        source_name: str,
        endpoint_name: str,
        cooldown_until_utc: datetime,
        last_error: str,
        updated_at_utc: datetime,
    ) -> None:
        """Persist a source-wide HTTP 403 cooldown on `(source_name, endpoint_name)`."""
        with self._write_transaction() as connection:
            connection.execute(
                """
                INSERT INTO circuit_breakers (
                    source_name, endpoint_name, state, consecutive_failures,
                    open_until_utc, cooldown_until_utc, last_error, updated_at_utc
                ) VALUES (?, ?, 'closed', 0, NULL, ?, ?, ?)
                ON CONFLICT(source_name, endpoint_name) DO UPDATE SET
                    cooldown_until_utc = excluded.cooldown_until_utc,
                    last_error = excluded.last_error,
                    updated_at_utc = excluded.updated_at_utc
                """,
                (
                    source_name,
                    endpoint_name,
                    _format_sqlite_utc(cooldown_until_utc),
                    last_error,
                    _format_sqlite_utc(updated_at_utc),
                ),
            )

    def get_circuit_breaker(self, source_name: str, endpoint_name: str) -> CircuitBreakerState | None:
        """Load the persisted circuit breaker row for `(source_name, endpoint_name)`."""
        with self._read_connection() as connection:
            if connection is None:
                return None
            try:
                row = connection.execute(
                    """
                    SELECT source_name, endpoint_name, state, consecutive_failures,
                           open_until_utc, cooldown_until_utc, last_error, updated_at_utc
                    FROM circuit_breakers
                    WHERE source_name = ? AND endpoint_name = ?
                    """,
                    (source_name, endpoint_name),
                ).fetchone()
            except sqlite3.OperationalError:
                return None
            if row is None:
                return None
            updated_at = _parse_sqlite_utc(row[7])
            if updated_at is None:
                raise ValueError(f"corrupt circuit_breakers.updated_at_utc for {source_name}.{endpoint_name}")
            return CircuitBreakerState(
                source_name=str(row[0]),
                endpoint_name=str(row[1]),
                state=str(row[2]),
                consecutive_failures=int(row[3]),
                open_until_utc=_parse_sqlite_utc(row[4]),
                cooldown_until_utc=_parse_sqlite_utc(row[5]),
                last_error=row[6],
                updated_at_utc=updated_at,
            )

    def upsert_circuit_breaker(self, record: CircuitBreakerState) -> None:
        """Insert or update a circuit breaker state row."""
        with self._write_transaction() as connection:
            connection.execute(
                """
                INSERT INTO circuit_breakers (
                    source_name, endpoint_name, state, consecutive_failures,
                    open_until_utc, cooldown_until_utc, last_error, updated_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(source_name, endpoint_name) DO UPDATE SET
                    state = excluded.state,
                    consecutive_failures = excluded.consecutive_failures,
                    open_until_utc = excluded.open_until_utc,
                    cooldown_until_utc = excluded.cooldown_until_utc,
                    last_error = excluded.last_error,
                    updated_at_utc = excluded.updated_at_utc
                """,
                (
                    record.source_name,
                    record.endpoint_name,
                    record.state,
                    record.consecutive_failures,
                    _format_sqlite_utc(record.open_until_utc) if record.open_until_utc is not None else None,
                    _format_sqlite_utc(record.cooldown_until_utc) if record.cooldown_until_utc is not None else None,
                    record.last_error,
                    _format_sqlite_utc(record.updated_at_utc),
                ),
            )

    def get_endpoint_validators(
        self, source_name: str, endpoint_name: str, request_key: str
    ) -> EndpointValidators | None:
        """Load cached HTTP conditional validators (`ETag`, `Last-Modified`, SHA-256) for one request key."""
        with self._read_connection() as connection:
            if connection is None:
                return None
            try:
                row = connection.execute(
                    """
                    SELECT etag, last_modified, last_payload_sha256
                    FROM endpoint_state
                    WHERE source_name = ? AND endpoint_name = ? AND request_key = ?
                    """,
                    (source_name, endpoint_name, request_key),
                ).fetchone()
            except sqlite3.OperationalError:
                return None
            if row is None:
                return None
            return EndpointValidators(etag=row[0], last_modified=row[1], last_payload_sha256=row[2])

    def record_dlq(self, entry: DlqWriteRecord) -> None:
        """Append a dead-letter error record with bounded body snippet to `spooled_dlq`."""
        dlq_id = f"dlq_{uuid.uuid4().hex}"
        captured_utc = _ensure_utc(entry.captured_at_utc)
        with self._write_transaction() as connection:
            connection.execute(
                """
                INSERT INTO spooled_dlq (
                    dlq_id, cycle_id, source_name, endpoint_name, request_url,
                    captured_at_utc, utc_hour, error_kind, http_status,
                    error_message, body_snippet, compacted
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)
                """,
                (
                    dlq_id,
                    entry.cycle_id,
                    entry.source_name,
                    entry.endpoint_name,
                    entry.request_url,
                    _format_sqlite_utc(captured_utc),
                    _utc_hour_key(captured_utc),
                    entry.error_kind,
                    entry.http_status,
                    entry.error_message,
                    entry.body_snippet,
                ),
            )

    def record_observation(
        self,
        *,
        cycle_id: str,
        source_name: str,
        endpoint_name: str,
        job_name: str,
        request_url: str,
        request_key: str,
        captured_at_utc: datetime,
        http_status: int,
        not_modified: bool,
        payload_sha256: str | None,
        previous_sha256: str | None,
        wire_bytes: int,
        raw_byte_length: int,
        elapsed_ms: float,
        completeness_status: CompletenessStatus,
        completeness_detail: str | None = None,
        item_count: int = 0,
        schema_fingerprint: str | None = None,
        etag: str | None = None,
        last_modified: str | None = None,
        observation_id: str | None = None,
    ) -> str:
        """Append a captured HTTP observation or 304 heartbeat to `spooled_observations`."""
        if completeness_status not in _VALID_COMPLETENESS:
            raise ValueError(f"invalid completeness_status: {completeness_status!r}")
        obs_id = observation_id or f"obs_{uuid.uuid4().hex}"
        captured_utc = _ensure_utc(captured_at_utc)
        with self._write_transaction() as connection:
            connection.execute(
                """
                INSERT INTO spooled_observations (
                    observation_id, cycle_id, source_name, endpoint_name, job_name,
                    request_url, request_key, captured_at_utc, utc_hour,
                    http_status, not_modified, payload_sha256, previous_sha256,
                    wire_bytes, raw_byte_length, elapsed_ms, completeness_status,
                    completeness_detail, item_count, schema_fingerprint,
                    etag, last_modified, compacted
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)
                """,
                (
                    obs_id,
                    cycle_id,
                    source_name,
                    endpoint_name,
                    job_name,
                    request_url,
                    request_key,
                    _format_sqlite_utc(captured_utc),
                    _utc_hour_key(captured_utc),
                    http_status,
                    1 if not_modified else 0,
                    payload_sha256,
                    previous_sha256,
                    wire_bytes,
                    raw_byte_length,
                    elapsed_ms,
                    completeness_status,
                    completeness_detail,
                    item_count,
                    schema_fingerprint,
                    etag,
                    last_modified,
                ),
            )
        return obs_id

    def record_cycle(
        self,
        *,
        cycle_id: str,
        source_name: str,
        job_name: str,
        started_at_utc: datetime,
        finished_at_utc: datetime,
        cycle_status: str,
        request_count: int,
        ok_count: int,
        not_modified_count: int,
        error_count: int,
        total_wire_bytes: int,
        completeness_status: CompletenessStatus,
        detail: str | None = None,
    ) -> str:
        """Record a polling cycle summary in `spooled_cycles`."""
        if completeness_status not in _VALID_COMPLETENESS:
            raise ValueError(f"invalid completeness_status: {completeness_status!r}")
        started_utc = _ensure_utc(started_at_utc)
        finished_utc = _ensure_utc(finished_at_utc)
        with self._write_transaction() as connection:
            connection.execute(
                """
                INSERT INTO spooled_cycles (
                    cycle_id, source_name, job_name, started_at_utc, finished_at_utc,
                    utc_hour, cycle_status, request_count, ok_count, not_modified_count,
                    error_count, total_wire_bytes, completeness_status, detail, compacted
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)
                """,
                (
                    cycle_id,
                    source_name,
                    job_name,
                    _format_sqlite_utc(started_utc),
                    _format_sqlite_utc(finished_utc),
                    _utc_hour_key(finished_utc),
                    cycle_status,
                    request_count,
                    ok_count,
                    not_modified_count,
                    error_count,
                    total_wire_bytes,
                    completeness_status,
                    detail,
                ),
            )
        return cycle_id

    def record_backfill(
        self,
        *,
        source_name: str,
        entity_key: str,
        endpoint_name: str,
        window_start_utc: datetime,
        window_end_utc: datetime,
        captured_at_utc: datetime,
        payload_sha256: str,
        completeness_status: CompletenessStatus,
        item_count: int,
        cursor_value: str | None = None,
        backfill_id: str | None = None,
    ) -> str:
        """Record an incremental historical backfill capture in `spooled_backfill`."""
        if completeness_status not in _VALID_COMPLETENESS:
            raise ValueError(f"invalid completeness_status: {completeness_status!r}")
        record_id = backfill_id or f"bf_{uuid.uuid4().hex}"
        captured_utc = _ensure_utc(captured_at_utc)
        with self._write_transaction() as connection:
            connection.execute(
                """
                INSERT INTO spooled_backfill (
                    backfill_id, source_name, entity_key, endpoint_name,
                    window_start_utc, window_end_utc, captured_at_utc, utc_hour,
                    payload_sha256, completeness_status, item_count, cursor_value, compacted
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)
                """,
                (
                    record_id,
                    source_name,
                    entity_key,
                    endpoint_name,
                    _format_sqlite_utc(window_start_utc),
                    _format_sqlite_utc(window_end_utc),
                    _format_sqlite_utc(captured_utc),
                    _utc_hour_key(captured_utc),
                    payload_sha256,
                    completeness_status,
                    item_count,
                    cursor_value,
                ),
            )
        return record_id

    def record_drift(
        self,
        *,
        cycle_id: str,
        source_name: str,
        endpoint_name: str,
        detected_at_utc: datetime,
        previous_fingerprint: str | None,
        current_fingerprint: str,
        added_paths_json: str,
        removed_paths_json: str,
        type_changes_json: str,
        drift_id: str | None = None,
    ) -> str:
        """Record a structural JSON schema drift event in `spooled_drift`."""
        record_id = drift_id or f"drift_{uuid.uuid4().hex}"
        detected_utc = _ensure_utc(detected_at_utc)
        with self._write_transaction() as connection:
            connection.execute(
                """
                INSERT INTO spooled_drift (
                    drift_id, cycle_id, source_name, endpoint_name, detected_at_utc,
                    utc_hour, previous_fingerprint, current_fingerprint,
                    added_paths_json, removed_paths_json, type_changes_json, compacted
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)
                """,
                (
                    record_id,
                    cycle_id,
                    source_name,
                    endpoint_name,
                    _format_sqlite_utc(detected_utc),
                    _utc_hour_key(detected_utc),
                    previous_fingerprint,
                    current_fingerprint,
                    added_paths_json,
                    removed_paths_json,
                    type_changes_json,
                ),
            )
        return record_id

    def get_endpoint_state(self, source_name: str, endpoint_name: str, request_key: str) -> EndpointStateRecord | None:
        """Load the persisted state row for `(source_name, endpoint_name, request_key)`."""
        with self._read_connection() as connection:
            if connection is None:
                return None
            try:
                row = connection.execute(
                    """
                    SELECT source_name, endpoint_name, request_key, last_payload_sha256,
                           etag, last_modified, last_schema_fingerprint, last_schema_json,
                           last_captured_at_utc, last_cursor
                    FROM endpoint_state
                    WHERE source_name = ? AND endpoint_name = ? AND request_key = ?
                    """,
                    (source_name, endpoint_name, request_key),
                ).fetchone()
            except sqlite3.OperationalError:
                return None
            if row is None:
                return None
            return EndpointStateRecord(
                source_name=str(row[0]),
                endpoint_name=str(row[1]),
                request_key=str(row[2]),
                last_payload_sha256=row[3],
                etag=row[4],
                last_modified=row[5],
                last_schema_fingerprint=row[6],
                last_schema_json=row[7],
                last_captured_at_utc=_parse_sqlite_utc(row[8]),
                last_cursor=row[9],
            )

    def upsert_endpoint_state(
        self,
        *,
        source_name: str,
        endpoint_name: str,
        request_key: str,
        last_payload_sha256: str | None = None,
        etag: str | None = None,
        last_modified: str | None = None,
        last_schema_fingerprint: str | None = None,
        last_schema_json: str | None = None,
        last_captured_at_utc: datetime | None = None,
        last_cursor: str | None = None,
    ) -> None:
        """Insert or update persisted validators, schema baseline, and cursor for an endpoint request key."""
        with self._write_transaction() as connection:
            connection.execute(
                """
                INSERT INTO endpoint_state (
                    source_name, endpoint_name, request_key, last_payload_sha256,
                    etag, last_modified, last_schema_fingerprint, last_schema_json,
                    last_captured_at_utc, last_cursor
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(source_name, endpoint_name, request_key) DO UPDATE SET
                    last_payload_sha256 = excluded.last_payload_sha256,
                    etag = excluded.etag,
                    last_modified = excluded.last_modified,
                    last_schema_fingerprint = excluded.last_schema_fingerprint,
                    last_schema_json = excluded.last_schema_json,
                    last_captured_at_utc = excluded.last_captured_at_utc,
                    last_cursor = excluded.last_cursor
                """,
                (
                    source_name,
                    endpoint_name,
                    request_key,
                    last_payload_sha256,
                    etag,
                    last_modified,
                    last_schema_fingerprint,
                    last_schema_json,
                    _format_sqlite_utc(last_captured_at_utc) if last_captured_at_utc is not None else None,
                    last_cursor,
                ),
            )

    def get_job_watermark(self, source_name: str, job_name: str) -> JobWatermarkRecord | None:
        """Load the cadence watermark for `(source_name, job_name)`."""
        with self._read_connection() as connection:
            if connection is None:
                return None
            try:
                row = connection.execute(
                    """
                    SELECT source_name, job_name, last_run_at_utc, last_success_at_utc, last_completeness_status
                    FROM job_watermarks
                    WHERE source_name = ? AND job_name = ?
                    """,
                    (source_name, job_name),
                ).fetchone()
            except sqlite3.OperationalError:
                return None
            if row is None:
                return None
            last_run = _parse_sqlite_utc(row[2])
            if last_run is None:
                raise ValueError(f"corrupt job_watermarks.last_run_at_utc for {source_name}.{job_name}")
            return JobWatermarkRecord(
                source_name=str(row[0]),
                job_name=str(row[1]),
                last_run_at_utc=last_run,
                last_success_at_utc=_parse_sqlite_utc(row[3]),
                last_completeness_status=str(row[4]),
            )

    def upsert_job_watermark(
        self,
        *,
        source_name: str,
        job_name: str,
        last_run_at_utc: datetime,
        last_success_at_utc: datetime | None = None,
        last_completeness_status: str,
    ) -> None:
        """Insert or update a job cadence watermark, preserving prior `last_success_at_utc` if omitted."""
        with self._write_transaction() as connection:
            connection.execute(
                """
                INSERT INTO job_watermarks (
                    source_name, job_name, last_run_at_utc, last_success_at_utc, last_completeness_status
                ) VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(source_name, job_name) DO UPDATE SET
                    last_run_at_utc = excluded.last_run_at_utc,
                    last_success_at_utc = COALESCE(excluded.last_success_at_utc, job_watermarks.last_success_at_utc),
                    last_completeness_status = excluded.last_completeness_status
                """,
                (
                    source_name,
                    job_name,
                    _format_sqlite_utc(last_run_at_utc),
                    _format_sqlite_utc(last_success_at_utc) if last_success_at_utc is not None else None,
                    last_completeness_status,
                ),
            )

    def load_uncompacted_batch(self, cutoff_utc_hour: str, *, include_open_hour: bool) -> UncompactedSpoolBatch:
        """Read all eligible uncompacted rows from the 6 spooled tables without holding a write lock."""
        operator = "<=" if include_open_hour else "<"
        with self._read_connection() as connection:
            if connection is None:
                return UncompactedSpoolBatch((), (), (), (), (), ())

            obs_rows = tuple(
                SpooledObservationRow(
                    observation_id=str(row[0]),
                    cycle_id=str(row[1]),
                    source_name=str(row[2]),
                    endpoint_name=str(row[3]),
                    job_name=str(row[4]),
                    request_url=str(row[5]),
                    request_key=str(row[6]),
                    captured_at_utc=_require_utc_datetime(row[7], "spooled_observations.captured_at_utc"),
                    utc_hour=str(row[8]),
                    http_status=int(row[9]),
                    not_modified=bool(row[10]),
                    payload_sha256=row[11],
                    previous_sha256=row[12],
                    wire_bytes=int(row[13]),
                    raw_byte_length=int(row[14]),
                    elapsed_ms=float(row[15]),
                    completeness_status=str(row[16]),
                    completeness_detail=row[17],
                    item_count=int(row[18]),
                    schema_fingerprint=row[19],
                    etag=row[20],
                    last_modified=row[21],
                )
                for row in connection.execute(
                    f"""
                    SELECT observation_id, cycle_id, source_name, endpoint_name, job_name,
                           request_url, request_key, captured_at_utc, utc_hour,
                           http_status, not_modified, payload_sha256, previous_sha256,
                           wire_bytes, raw_byte_length, elapsed_ms, completeness_status,
                           completeness_detail, item_count, schema_fingerprint, etag, last_modified
                    FROM spooled_observations
                    WHERE compacted = 0 AND utc_hour {operator} ?
                    ORDER BY captured_at_utc, observation_id
                    """,
                    (cutoff_utc_hour,),
                ).fetchall()
            )

            blob_rows = tuple(
                KnownBlobRow(
                    payload_sha256=str(row[0]),
                    raw_byte_length=int(row[1]),
                    zstd_byte_length=int(row[2]),
                    first_seen_utc=_require_utc_datetime(row[3], "known_blobs.first_seen_utc"),
                    utc_hour=str(row[4]),
                    source_name=str(row[5]),
                    endpoint_name=str(row[6]),
                )
                for row in connection.execute(
                    f"""
                    SELECT payload_sha256, raw_byte_length, zstd_byte_length,
                           first_seen_utc, utc_hour, source_name, endpoint_name
                    FROM known_blobs
                    WHERE compacted_at_utc IS NULL AND utc_hour {operator} ?
                    ORDER BY first_seen_utc, payload_sha256
                    """,
                    (cutoff_utc_hour,),
                ).fetchall()
            )

            cycle_rows = tuple(
                SpooledCycleRow(
                    cycle_id=str(row[0]),
                    source_name=str(row[1]),
                    job_name=str(row[2]),
                    started_at_utc=_require_utc_datetime(row[3], "spooled_cycles.started_at_utc"),
                    finished_at_utc=_require_utc_datetime(row[4], "spooled_cycles.finished_at_utc"),
                    utc_hour=str(row[5]),
                    cycle_status=str(row[6]),
                    request_count=int(row[7]),
                    ok_count=int(row[8]),
                    not_modified_count=int(row[9]),
                    error_count=int(row[10]),
                    total_wire_bytes=int(row[11]),
                    completeness_status=str(row[12]),
                    detail=row[13],
                )
                for row in connection.execute(
                    f"""
                    SELECT cycle_id, source_name, job_name, started_at_utc, finished_at_utc,
                           utc_hour, cycle_status, request_count, ok_count, not_modified_count,
                           error_count, total_wire_bytes, completeness_status, detail
                    FROM spooled_cycles
                    WHERE compacted = 0 AND utc_hour {operator} ?
                    ORDER BY finished_at_utc, cycle_id
                    """,
                    (cutoff_utc_hour,),
                ).fetchall()
            )

            backfill_rows = tuple(
                SpooledBackfillRow(
                    backfill_id=str(row[0]),
                    source_name=str(row[1]),
                    entity_key=str(row[2]),
                    endpoint_name=str(row[3]),
                    window_start_utc=_require_utc_datetime(row[4], "spooled_backfill.window_start_utc"),
                    window_end_utc=_require_utc_datetime(row[5], "spooled_backfill.window_end_utc"),
                    captured_at_utc=_require_utc_datetime(row[6], "spooled_backfill.captured_at_utc"),
                    utc_hour=str(row[7]),
                    payload_sha256=str(row[8]),
                    completeness_status=str(row[9]),
                    item_count=int(row[10]),
                    cursor_value=row[11],
                )
                for row in connection.execute(
                    f"""
                    SELECT backfill_id, source_name, entity_key, endpoint_name,
                           window_start_utc, window_end_utc, captured_at_utc, utc_hour,
                           payload_sha256, completeness_status, item_count, cursor_value
                    FROM spooled_backfill
                    WHERE compacted = 0 AND utc_hour {operator} ?
                    ORDER BY captured_at_utc, backfill_id
                    """,
                    (cutoff_utc_hour,),
                ).fetchall()
            )

            dlq_rows = tuple(
                SpooledDlqRow(
                    dlq_id=str(row[0]),
                    cycle_id=row[1],
                    source_name=str(row[2]),
                    endpoint_name=str(row[3]),
                    request_url=str(row[4]),
                    captured_at_utc=_require_utc_datetime(row[5], "spooled_dlq.captured_at_utc"),
                    utc_hour=str(row[6]),
                    error_kind=str(row[7]),
                    http_status=int(row[8]) if row[8] is not None else None,
                    error_message=str(row[9]),
                    body_snippet=str(row[10]),
                )
                for row in connection.execute(
                    f"""
                    SELECT dlq_id, cycle_id, source_name, endpoint_name, request_url,
                           captured_at_utc, utc_hour, error_kind, http_status, error_message, body_snippet
                    FROM spooled_dlq
                    WHERE compacted = 0 AND utc_hour {operator} ?
                    ORDER BY captured_at_utc, dlq_id
                    """,
                    (cutoff_utc_hour,),
                ).fetchall()
            )

            drift_rows = tuple(
                SpooledDriftRow(
                    drift_id=str(row[0]),
                    cycle_id=str(row[1]),
                    source_name=str(row[2]),
                    endpoint_name=str(row[3]),
                    detected_at_utc=_require_utc_datetime(row[4], "spooled_drift.detected_at_utc"),
                    utc_hour=str(row[5]),
                    previous_fingerprint=row[6],
                    current_fingerprint=str(row[7]),
                    added_paths_json=str(row[8]),
                    removed_paths_json=str(row[9]),
                    type_changes_json=str(row[10]),
                )
                for row in connection.execute(
                    f"""
                    SELECT drift_id, cycle_id, source_name, endpoint_name, detected_at_utc,
                           utc_hour, previous_fingerprint, current_fingerprint,
                           added_paths_json, removed_paths_json, type_changes_json
                    FROM spooled_drift
                    WHERE compacted = 0 AND utc_hour {operator} ?
                    ORDER BY detected_at_utc, drift_id
                    """,
                    (cutoff_utc_hour,),
                ).fetchall()
            )

        return UncompactedSpoolBatch(
            observations=obs_rows,
            blobs=blob_rows,
            cycles=cycle_rows,
            backfill=backfill_rows,
            dlq=dlq_rows,
            drift=drift_rows,
        )

    def mark_compacted(
        self,
        *,
        compacted_at_utc: datetime,
        blob_shas: Sequence[str],
        observation_ids: Sequence[str],
        cycle_ids: Sequence[str],
        backfill_ids: Sequence[str],
        dlq_ids: Sequence[str],
        drift_ids: Sequence[str],
    ) -> None:
        """Atomically mark compacted blobs (retaining `known_blobs` rows) and delete compacted spool rows."""
        compacted_iso = _format_sqlite_utc(compacted_at_utc)
        with self._write_transaction() as connection:
            for chunk in _chunked(blob_shas):
                placeholders = ",".join("?" for _ in chunk)
                connection.execute(
                    f"UPDATE known_blobs SET compacted_at_utc = ? WHERE payload_sha256 IN ({placeholders})",
                    (compacted_iso, *chunk),
                )
            for table_name, id_col, ids in (
                ("spooled_observations", "observation_id", observation_ids),
                ("spooled_cycles", "cycle_id", cycle_ids),
                ("spooled_backfill", "backfill_id", backfill_ids),
                ("spooled_dlq", "dlq_id", dlq_ids),
                ("spooled_drift", "drift_id", drift_ids),
            ):
                for chunk in _chunked(ids):
                    placeholders = ",".join("?" for _ in chunk)
                    connection.execute(
                        f"DELETE FROM {table_name} WHERE {id_col} IN ({placeholders})",
                        tuple(chunk),
                    )

    def get_status_summary(self) -> SpoolStatusSummary:
        """Return aggregate and per-source spool backlog, circuit breaker, cooldown, and watermark status."""
        with self._read_connection() as connection:
            if connection is None:
                return SpoolStatusSummary(
                    uncompacted_observations=0,
                    uncompacted_blobs=0,
                    uncompacted_cycles=0,
                    uncompacted_backfill=0,
                    uncompacted_dlq=0,
                    uncompacted_drift=0,
                    total_known_blobs=0,
                    sources={},
                    circuit_breakers=(),
                )

            obs_counts = _count_by_source(connection, "spooled_observations", "compacted = 0")
            cycle_counts = _count_by_source(connection, "spooled_cycles", "compacted = 0")
            backfill_counts = _count_by_source(connection, "spooled_backfill", "compacted = 0")
            dlq_counts = _count_by_source(connection, "spooled_dlq", "compacted = 0")
            drift_counts = _count_by_source(connection, "spooled_drift", "compacted = 0")
            blob_counts = _count_by_source(connection, "known_blobs", "compacted_at_utc IS NULL")
            total_known_blobs = int(connection.execute("SELECT count(*) FROM known_blobs").fetchone()[0])

            latest_obs: dict[str, datetime] = {}
            for src, ts_raw in connection.execute(
                "SELECT source_name, MAX(captured_at_utc) FROM spooled_observations GROUP BY source_name"
            ).fetchall():
                parsed = _parse_sqlite_utc(ts_raw)
                if parsed is not None:
                    latest_obs[str(src)] = parsed
            for src, ts_raw in connection.execute(
                "SELECT source_name, MAX(last_captured_at_utc) FROM endpoint_state GROUP BY source_name"
            ).fetchall():
                parsed = _parse_sqlite_utc(ts_raw)
                if parsed is not None and (str(src) not in latest_obs or parsed > latest_obs[str(src)]):
                    latest_obs[str(src)] = parsed

            breakers: list[CircuitBreakerState] = []
            for row in connection.execute(
                """
                SELECT source_name, endpoint_name, state, consecutive_failures,
                       open_until_utc, cooldown_until_utc, last_error, updated_at_utc
                FROM circuit_breakers
                ORDER BY source_name, endpoint_name
                """
            ).fetchall():
                updated_at = _require_utc_datetime(row[7], "circuit_breakers.updated_at_utc")
                breakers.append(
                    CircuitBreakerState(
                        source_name=str(row[0]),
                        endpoint_name=str(row[1]),
                        state=str(row[2]),
                        consecutive_failures=int(row[3]),
                        open_until_utc=_parse_sqlite_utc(row[4]),
                        cooldown_until_utc=_parse_sqlite_utc(row[5]),
                        last_error=row[6],
                        updated_at_utc=updated_at,
                    )
                )

            watermarks_by_source: dict[str, dict[str, JobWatermarkRecord]] = {}
            for row in connection.execute(
                """
                SELECT source_name, job_name, last_run_at_utc, last_success_at_utc, last_completeness_status
                FROM job_watermarks
                ORDER BY source_name, job_name
                """
            ).fetchall():
                src = str(row[0])
                job = str(row[1])
                watermarks_by_source.setdefault(src, {})[job] = JobWatermarkRecord(
                    source_name=src,
                    job_name=job,
                    last_run_at_utc=_require_utc_datetime(row[2], "job_watermarks.last_run_at_utc"),
                    last_success_at_utc=_parse_sqlite_utc(row[3]),
                    last_completeness_status=str(row[4]),
                )

            all_sources = (
                set(obs_counts)
                | set(cycle_counts)
                | set(backfill_counts)
                | set(dlq_counts)
                | set(drift_counts)
                | set(blob_counts)
                | set(latest_obs)
                | {b.source_name for b in breakers}
                | set(watermarks_by_source)
            )
            sources_summary: dict[str, SourceSpoolSummary] = {}
            for src in sorted(all_sources):
                src_breakers = [b for b in breakers if b.source_name == src]
                cooldowns = [b.cooldown_until_utc for b in src_breakers if b.cooldown_until_utc is not None]
                sources_summary[src] = SourceSpoolSummary(
                    source_name=src,
                    uncompacted_observations=obs_counts.get(src, 0),
                    uncompacted_cycles=cycle_counts.get(src, 0),
                    uncompacted_backfill=backfill_counts.get(src, 0),
                    uncompacted_dlq=dlq_counts.get(src, 0),
                    uncompacted_drift=drift_counts.get(src, 0),
                    uncompacted_blobs=blob_counts.get(src, 0),
                    latest_observation_utc=latest_obs.get(src),
                    cooldown_until_utc=max(cooldowns) if cooldowns else None,
                    open_circuit_breakers=sum(1 for b in src_breakers if b.state != "closed"),
                    job_watermarks=watermarks_by_source.get(src, {}),
                )

            return SpoolStatusSummary(
                uncompacted_observations=sum(obs_counts.values()),
                uncompacted_blobs=sum(blob_counts.values()),
                uncompacted_cycles=sum(cycle_counts.values()),
                uncompacted_backfill=sum(backfill_counts.values()),
                uncompacted_dlq=sum(dlq_counts.values()),
                uncompacted_drift=sum(drift_counts.values()),
                total_known_blobs=total_known_blobs,
                sources=sources_summary,
                circuit_breakers=tuple(breakers),
            )


def _require_utc_datetime(raw: str | None, field_label: str) -> datetime:
    parsed = _parse_sqlite_utc(raw)
    if parsed is None:
        raise ValueError(f"missing required UTC timestamp in {field_label}")
    return parsed


def _count_by_source(connection: sqlite3.Connection, table_name: str, where_clause: str) -> dict[str, int]:
    rows = connection.execute(
        f"SELECT source_name, count(*) FROM {table_name} WHERE {where_clause} GROUP BY source_name"
    ).fetchall()
    return {str(src): int(count) for src, count in rows}
