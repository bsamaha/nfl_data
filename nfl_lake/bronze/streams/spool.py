"""SQLite WAL spool and content-addressed Zstd blob storage for Bronze market streams."""

from __future__ import annotations

import contextlib
import hashlib
import random
import sqlite3
import threading
import time
import uuid
from collections.abc import Iterator, Mapping, Sequence
from compression import zstd
from dataclasses import dataclass, fields
from datetime import datetime
from pathlib import Path
from typing import Any, Literal, Self

from nfl_lake.bronze.streams.config import ensure_utc
from nfl_lake.bronze.streams.transport import CircuitBreakerState, DlqWriteRecord, EndpointValidators
from nfl_lake.platform.store import LakeStore, utc_now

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
        compacted_at_utc TEXT,
        payload_zstd BLOB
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


def _format_sqlite_utc(timestamp: datetime) -> str:
    return ensure_utc(timestamp).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _format_optional_sqlite_utc(timestamp: datetime | None) -> str | None:
    return _format_sqlite_utc(timestamp) if timestamp is not None else None


def _parse_sqlite_utc(raw: str | None) -> datetime | None:
    if raw is None or not raw:
        return None
    return ensure_utc(datetime.fromisoformat(raw))


def _validate_completeness(completeness_status: str) -> None:
    if completeness_status not in _VALID_COMPLETENESS:
        raise ValueError(f"invalid completeness_status: {completeness_status!r}")


def _row_to_circuit_breaker(row: Sequence[Any]) -> CircuitBreakerState:
    source_name, endpoint_name = str(row[0]), str(row[1])
    updated_at = _parse_sqlite_utc(row[7])
    if updated_at is None:
        raise ValueError(f"corrupt circuit_breakers.updated_at_utc for {source_name}.{endpoint_name}")
    return CircuitBreakerState(
        source_name=source_name,
        endpoint_name=endpoint_name,
        state=str(row[2]),
        consecutive_failures=int(row[3]),
        open_until_utc=_parse_sqlite_utc(row[4]),
        cooldown_until_utc=_parse_sqlite_utc(row[5]),
        last_error=row[6],
        updated_at_utc=updated_at,
    )


def _row_to_job_watermark(row: Sequence[Any]) -> JobWatermarkRecord:
    source_name, job_name = str(row[0]), str(row[1])
    last_run = _parse_sqlite_utc(row[2])
    if last_run is None:
        raise ValueError(f"corrupt job_watermarks.last_run_at_utc for {source_name}.{job_name}")
    return JobWatermarkRecord(
        source_name=source_name,
        job_name=job_name,
        last_run_at_utc=last_run,
        last_success_at_utc=_parse_sqlite_utc(row[3]),
        last_completeness_status=str(row[4]),
    )


def _utc_hour_key(timestamp: datetime) -> str:
    return ensure_utc(timestamp).strftime("%Y-%m-%dT%H")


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
class DriftWriteRecord:
    """Structural JSON schema drift payload for atomic capture persistence."""

    previous_fingerprint: str | None
    current_fingerprint: str
    added_paths_json: str
    removed_paths_json: str
    type_changes_json: str
    drift_id: str | None = None


@dataclass(frozen=True)
class CaptureBatchResult:
    """Result of atomically persisting one capture batch in a single SQLite transaction."""

    observation_id: str
    blob_result: BlobWriteResult | None
    drift_id: str | None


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
    payload_zstd: bytes | None = None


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
        self._conn_lock = threading.Lock()
        self._local = threading.local()
        self._connections: set[sqlite3.Connection] = set()
        self._pool_generation = 0

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def __del__(self) -> None:
        connections = getattr(self, "_connections", None)
        if not connections:
            return
        for connection in tuple(connections):
            with contextlib.suppress(sqlite3.Error):
                connection.close()
        connections.clear()

    def _require_writable(self) -> None:
        if self.lake.read_only:
            raise PermissionError(f"{self.lake.root_dir} is a read-only snapshot store")

    def _connect(self) -> sqlite3.Connection:
        # Each connection is confined to one thread via `_local`; disabling SQLite's
        # thread check allows `close()` to release worker connections from any thread.
        connection = sqlite3.connect(
            self.db_path,
            timeout=15.0,
            isolation_level=None,
            check_same_thread=False,
        )
        connection.execute("PRAGMA busy_timeout=15000")
        connection.execute("PRAGMA synchronous=NORMAL")
        return connection

    def _get_connection(self) -> sqlite3.Connection:
        connection: sqlite3.Connection | None = getattr(self._local, "connection", None)
        generation: int = getattr(self._local, "generation", -1)
        if connection is not None and generation == self._pool_generation:
            return connection
        with self._conn_lock:
            connection = getattr(self._local, "connection", None)
            generation = getattr(self._local, "generation", -1)
            if connection is not None and generation == self._pool_generation:
                return connection
            new_connection = self._connect()
            self._connections.add(new_connection)
            self._local.connection = new_connection
            self._local.generation = self._pool_generation
            return new_connection

    def close(self) -> None:
        """Close all pooled SQLite connections across threads."""
        with self._conn_lock:
            self._pool_generation += 1
            connections = tuple(self._connections)
            self._connections.clear()
        self._local.connection = None
        for connection in connections:
            with contextlib.suppress(sqlite3.Error):
                connection.close()

    def ensure_schema(self) -> None:
        """Create the spool database, enable WAL mode, ensure all 9 tables exist, and apply idempotent migrations."""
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
                    connection = self._get_connection()
                    mode_rows = connection.execute("PRAGMA journal_mode").fetchall()
                    current_mode = str(mode_rows[0][0]).lower() if mode_rows else ""
                    if current_mode != "wal":
                        connection.execute("PRAGMA journal_mode=WAL").fetchall()
                    connection.execute("BEGIN IMMEDIATE")
                    for ddl in _DDL_STATEMENTS:
                        connection.execute(ddl)
                    known_blob_columns = {
                        str(row[1]) for row in connection.execute("PRAGMA table_info(known_blobs)").fetchall()
                    }
                    if "payload_zstd" not in known_blob_columns:
                        connection.execute("ALTER TABLE known_blobs ADD COLUMN payload_zstd BLOB")
                    connection.execute("COMMIT")
                    committed = True
                    self._schema_ready = True
                    return
                except sqlite3.OperationalError as error:
                    message = str(error).lower()
                    if ("locked" not in message and "busy" not in message) or time.monotonic() >= deadline:
                        raise
                finally:
                    if connection is not None and not committed:
                        with contextlib.suppress(sqlite3.Error):
                            connection.execute("ROLLBACK")
                time.sleep(backoff + random.uniform(0.0, 0.015))
                backoff = min(0.1, backoff * 1.5)

    @contextlib.contextmanager
    def _write_transaction(self) -> Iterator[sqlite3.Connection]:
        with self._write_lock:
            self.ensure_schema()
            connection = self._get_connection()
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

    @contextlib.contextmanager
    def _read_connection(self) -> Iterator[sqlite3.Connection | None]:
        if not self.db_path.is_file():
            yield None
            return
        if not self.lake.read_only and not self._schema_ready:
            self.ensure_schema()
        yield self._get_connection()

    def blob_file_path(self, payload_sha256: str) -> Path:
        """Return the `_spool/blobs/<sha[:2]>/<sha>.zst` path for a SHA-256 hex digest."""
        return self.blobs_dir / payload_sha256[:2] / f"{payload_sha256}.zst"

    def read_blob_bytes(self, payload_sha256: str) -> bytes:
        """Read and decompress a spooled Zstd blob from `known_blobs.payload_zstd` or a legacy `.zst` file."""
        row = self._fetch_one(
            "SELECT payload_zstd FROM known_blobs WHERE payload_sha256 = ?",
            (payload_sha256,),
        )
        if row is not None and row[0] is not None:
            return zstd.decompress(bytes(row[0]))
        return zstd.decompress(self.blob_file_path(payload_sha256).read_bytes())

    def _lookup_known_blob(self, payload_sha256: str) -> BlobWriteResult | None:
        row = self._fetch_one(
            "SELECT raw_byte_length, zstd_byte_length FROM known_blobs WHERE payload_sha256 = ?",
            (payload_sha256,),
        )
        if row is None:
            return None
        return BlobWriteResult(
            payload_sha256=payload_sha256,
            raw_byte_length=int(row[0]),
            zstd_byte_length=int(row[1]),
            was_new=False,
        )

    def _insert_known_blob_in_tx(
        self,
        connection: sqlite3.Connection,
        *,
        payload_sha256: str,
        raw_byte_length: int,
        compressed: bytes,
        source_name: str,
        endpoint_name: str,
        first_seen_utc: datetime,
    ) -> BlobWriteResult:
        zstd_byte_length = len(compressed)
        cursor = connection.execute(
            """
            INSERT OR IGNORE INTO known_blobs (
                payload_sha256, raw_byte_length, zstd_byte_length,
                first_seen_utc, utc_hour, source_name, endpoint_name, compacted_at_utc, payload_zstd
            ) VALUES (?, ?, ?, ?, ?, ?, ?, NULL, ?)
            """,
            (
                payload_sha256,
                raw_byte_length,
                zstd_byte_length,
                _format_sqlite_utc(first_seen_utc),
                _utc_hour_key(first_seen_utc),
                source_name,
                endpoint_name,
                sqlite3.Binary(compressed),
            ),
        )
        was_new = cursor.rowcount == 1
        if not was_new:
            rows = connection.execute(
                "SELECT raw_byte_length, zstd_byte_length FROM known_blobs WHERE payload_sha256 = ?",
                (payload_sha256,),
            ).fetchall()
            if rows:
                raw_byte_length, zstd_byte_length = int(rows[0][0]), int(rows[0][1])
        return BlobWriteResult(
            payload_sha256=payload_sha256,
            raw_byte_length=raw_byte_length,
            zstd_byte_length=zstd_byte_length,
            was_new=was_new,
        )

    def write_blob_if_new(
        self,
        payload_bytes: bytes,
        *,
        source_name: str,
        endpoint_name: str,
        first_seen_utc: datetime | None = None,
    ) -> BlobWriteResult:
        """Compress an unseen payload with Zstd and store it inline in `known_blobs`."""
        self._require_writable()
        self.ensure_schema()
        payload_sha256 = hashlib.sha256(payload_bytes).hexdigest()
        existing = self._lookup_known_blob(payload_sha256)
        if existing is not None:
            return existing

        compressed = zstd.compress(payload_bytes)
        seen_at = ensure_utc(first_seen_utc or utc_now())
        with self._write_transaction() as connection:
            return self._insert_known_blob_in_tx(
                connection,
                payload_sha256=payload_sha256,
                raw_byte_length=len(payload_bytes),
                compressed=compressed,
                source_name=source_name,
                endpoint_name=endpoint_name,
                first_seen_utc=seen_at,
            )

    def _fetch_one(self, sql: str, params: tuple[object, ...] = ()) -> tuple[Any, ...] | None:
        with self._read_connection() as connection:
            if connection is None:
                return None
            try:
                rows = connection.execute(sql, params).fetchall()
                return rows[0] if rows else None
            except sqlite3.OperationalError:
                return None

    def get_source_cooldown_until(self, source_name: str) -> datetime | None:
        """Return the latest source-wide cooldown timestamp across all endpoints for `source_name`."""
        row = self._fetch_one(
            "SELECT MAX(cooldown_until_utc) FROM circuit_breakers WHERE source_name = ?",
            (source_name,),
        )
        return _parse_sqlite_utc(row[0]) if row is not None else None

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
        row = self._fetch_one(
            """
            SELECT source_name, endpoint_name, state, consecutive_failures,
                   open_until_utc, cooldown_until_utc, last_error, updated_at_utc
            FROM circuit_breakers
            WHERE source_name = ? AND endpoint_name = ?
            """,
            (source_name, endpoint_name),
        )
        return _row_to_circuit_breaker(row) if row is not None else None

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
                    _format_optional_sqlite_utc(record.open_until_utc),
                    _format_optional_sqlite_utc(record.cooldown_until_utc),
                    record.last_error,
                    _format_sqlite_utc(record.updated_at_utc),
                ),
            )

    def get_endpoint_validators(
        self, source_name: str, endpoint_name: str, request_key: str
    ) -> EndpointValidators | None:
        """Load cached HTTP conditional validators (`ETag`, `Last-Modified`, SHA-256) for one request key."""
        row = self._fetch_one(
            """
            SELECT etag, last_modified, last_payload_sha256
            FROM endpoint_state
            WHERE source_name = ? AND endpoint_name = ? AND request_key = ?
            """,
            (source_name, endpoint_name, request_key),
        )
        if row is None:
            return None
        return EndpointValidators(etag=row[0], last_modified=row[1], last_payload_sha256=row[2])

    @staticmethod
    def _insert_spooled_in_tx(connection: sqlite3.Connection, table: str, values: Mapping[str, object]) -> None:
        cols = ", ".join(values)
        placeholders = ", ".join("?" for _ in values)
        connection.execute(
            f"INSERT INTO {table} ({cols}, compacted) VALUES ({placeholders}, 0)",
            tuple(values.values()),
        )

    def _insert_spooled(self, table: str, values: Mapping[str, object]) -> None:
        with self._write_transaction() as connection:
            self._insert_spooled_in_tx(connection, table, values)

    def record_dlq(self, entry: DlqWriteRecord) -> None:
        """Append a dead-letter error record with bounded body snippet to `spooled_dlq`."""
        captured_utc = ensure_utc(entry.captured_at_utc)
        self._insert_spooled(
            "spooled_dlq",
            {
                "dlq_id": f"dlq_{uuid.uuid4().hex}",
                "cycle_id": entry.cycle_id,
                "source_name": entry.source_name,
                "endpoint_name": entry.endpoint_name,
                "request_url": entry.request_url,
                "captured_at_utc": _format_sqlite_utc(captured_utc),
                "utc_hour": _utc_hour_key(captured_utc),
                "error_kind": entry.error_kind,
                "http_status": entry.http_status,
                "error_message": entry.error_message,
                "body_snippet": entry.body_snippet,
            },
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
        return self.record_capture_batch(
            cycle_id=cycle_id,
            source_name=source_name,
            endpoint_name=endpoint_name,
            job_name=job_name,
            request_url=request_url,
            request_key=request_key,
            captured_at_utc=captured_at_utc,
            http_status=http_status,
            not_modified=not_modified,
            payload_sha256=payload_sha256,
            previous_sha256=previous_sha256,
            wire_bytes=wire_bytes,
            raw_byte_length=raw_byte_length,
            elapsed_ms=elapsed_ms,
            completeness_status=completeness_status,
            completeness_detail=completeness_detail,
            item_count=item_count,
            schema_fingerprint=schema_fingerprint,
            etag=etag,
            last_modified=last_modified,
            observation_id=observation_id,
            persist_endpoint_state=False,
        ).observation_id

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
        _validate_completeness(completeness_status)
        finished_utc = ensure_utc(finished_at_utc)
        self._insert_spooled(
            "spooled_cycles",
            {
                "cycle_id": cycle_id,
                "source_name": source_name,
                "job_name": job_name,
                "started_at_utc": _format_sqlite_utc(ensure_utc(started_at_utc)),
                "finished_at_utc": _format_sqlite_utc(finished_utc),
                "utc_hour": _utc_hour_key(finished_utc),
                "cycle_status": cycle_status,
                "request_count": request_count,
                "ok_count": ok_count,
                "not_modified_count": not_modified_count,
                "error_count": error_count,
                "total_wire_bytes": total_wire_bytes,
                "completeness_status": completeness_status,
                "detail": detail,
            },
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
        _validate_completeness(completeness_status)
        record_id = backfill_id or f"bf_{uuid.uuid4().hex}"
        captured_utc = ensure_utc(captured_at_utc)
        self._insert_spooled(
            "spooled_backfill",
            {
                "backfill_id": record_id,
                "source_name": source_name,
                "entity_key": entity_key,
                "endpoint_name": endpoint_name,
                "window_start_utc": _format_sqlite_utc(window_start_utc),
                "window_end_utc": _format_sqlite_utc(window_end_utc),
                "captured_at_utc": _format_sqlite_utc(captured_utc),
                "utc_hour": _utc_hour_key(captured_utc),
                "payload_sha256": payload_sha256,
                "completeness_status": completeness_status,
                "item_count": item_count,
                "cursor_value": cursor_value,
            },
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
        detected_utc = ensure_utc(detected_at_utc)
        self._insert_spooled(
            "spooled_drift",
            {
                "drift_id": record_id,
                "cycle_id": cycle_id,
                "source_name": source_name,
                "endpoint_name": endpoint_name,
                "detected_at_utc": _format_sqlite_utc(detected_utc),
                "utc_hour": _utc_hour_key(detected_utc),
                "previous_fingerprint": previous_fingerprint,
                "current_fingerprint": current_fingerprint,
                "added_paths_json": added_paths_json,
                "removed_paths_json": removed_paths_json,
                "type_changes_json": type_changes_json,
            },
        )
        return record_id

    def get_endpoint_state(self, source_name: str, endpoint_name: str, request_key: str) -> EndpointStateRecord | None:
        """Load the persisted state row for `(source_name, endpoint_name, request_key)`."""
        row = self._fetch_one(
            """
            SELECT source_name, endpoint_name, request_key, last_payload_sha256,
                   etag, last_modified, last_schema_fingerprint, last_schema_json,
                   last_captured_at_utc, last_cursor
            FROM endpoint_state
            WHERE source_name = ? AND endpoint_name = ? AND request_key = ?
            """,
            (source_name, endpoint_name, request_key),
        )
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

    @staticmethod
    def _upsert_endpoint_state_in_tx(
        connection: sqlite3.Connection,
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
                _format_optional_sqlite_utc(last_captured_at_utc),
                last_cursor,
            ),
        )

    @staticmethod
    def _upsert_schema_baseline_in_tx(
        connection: sqlite3.Connection,
        *,
        source_name: str,
        endpoint_name: str,
        request_key: str,
        last_schema_fingerprint: str | None,
        last_schema_json: str | None,
        last_captured_at_utc: datetime,
    ) -> None:
        connection.execute(
            """
            INSERT INTO endpoint_state (
                source_name, endpoint_name, request_key, last_payload_sha256,
                etag, last_modified, last_schema_fingerprint, last_schema_json,
                last_captured_at_utc, last_cursor
            ) VALUES (?, ?, ?, NULL, NULL, NULL, ?, ?, ?, NULL)
            ON CONFLICT(source_name, endpoint_name, request_key) DO UPDATE SET
                last_schema_fingerprint = excluded.last_schema_fingerprint,
                last_schema_json = excluded.last_schema_json,
                last_captured_at_utc = excluded.last_captured_at_utc
            """,
            (
                source_name,
                endpoint_name,
                request_key,
                last_schema_fingerprint,
                last_schema_json,
                _format_sqlite_utc(last_captured_at_utc),
            ),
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
            self._upsert_endpoint_state_in_tx(
                connection,
                source_name=source_name,
                endpoint_name=endpoint_name,
                request_key=request_key,
                last_payload_sha256=last_payload_sha256,
                etag=etag,
                last_modified=last_modified,
                last_schema_fingerprint=last_schema_fingerprint,
                last_schema_json=last_schema_json,
                last_captured_at_utc=last_captured_at_utc,
                last_cursor=last_cursor,
            )

    def record_capture_batch(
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
        payload_bytes: bytes | None = None,
        payload_sha256: str | None = None,
        previous_sha256: str | None = None,
        wire_bytes: int = 0,
        raw_byte_length: int | None = None,
        elapsed_ms: float = 0.0,
        completeness_status: CompletenessStatus = "complete",
        completeness_detail: str | None = None,
        item_count: int = 0,
        schema_fingerprint: str | None = None,
        etag: str | None = None,
        last_modified: str | None = None,
        observation_id: str | None = None,
        drift: DriftWriteRecord | None = None,
        persist_endpoint_state: bool = True,
        state_schema_fingerprint: str | None = None,
        state_schema_json: str | None = None,
        last_cursor: str | None = None,
        schema_scope_key: str | None = None,
    ) -> CaptureBatchResult:
        """Atomically persist blob, observation, optional drift, and endpoint state in one SQLite transaction."""
        self._require_writable()
        _validate_completeness(completeness_status)
        captured_utc = ensure_utc(captured_at_utc)
        captured_iso = _format_sqlite_utc(captured_utc)
        utc_hour = _utc_hour_key(captured_utc)
        obs_id = observation_id or f"obs_{uuid.uuid4().hex}"
        drift_id = (drift.drift_id or f"drift_{uuid.uuid4().hex}") if drift is not None else None

        blob_result: BlobWriteResult | None = None
        compressed_payload: bytes | None = None
        effective_sha = payload_sha256
        if payload_bytes is not None:
            if effective_sha is None:
                effective_sha = hashlib.sha256(payload_bytes).hexdigest()
            existing_blob = self._lookup_known_blob(effective_sha)
            if existing_blob is not None:
                blob_result = existing_blob
            else:
                compressed_payload = zstd.compress(payload_bytes)

        effective_raw_bytes = (
            raw_byte_length if raw_byte_length is not None else (len(payload_bytes) if payload_bytes is not None else 0)
        )
        has_separate_schema_scope = schema_scope_key is not None and schema_scope_key != request_key

        with self._write_transaction() as connection:
            if payload_bytes is not None and compressed_payload is not None and effective_sha is not None:
                blob_result = self._insert_known_blob_in_tx(
                    connection,
                    payload_sha256=effective_sha,
                    raw_byte_length=len(payload_bytes),
                    compressed=compressed_payload,
                    source_name=source_name,
                    endpoint_name=endpoint_name,
                    first_seen_utc=captured_utc,
                )
            self._insert_spooled_in_tx(
                connection,
                "spooled_observations",
                {
                    "observation_id": obs_id,
                    "cycle_id": cycle_id,
                    "source_name": source_name,
                    "endpoint_name": endpoint_name,
                    "job_name": job_name,
                    "request_url": request_url,
                    "request_key": request_key,
                    "captured_at_utc": captured_iso,
                    "utc_hour": utc_hour,
                    "http_status": http_status,
                    "not_modified": 1 if not_modified else 0,
                    "payload_sha256": effective_sha,
                    "previous_sha256": previous_sha256,
                    "wire_bytes": wire_bytes,
                    "raw_byte_length": effective_raw_bytes,
                    "elapsed_ms": elapsed_ms,
                    "completeness_status": completeness_status,
                    "completeness_detail": completeness_detail,
                    "item_count": item_count,
                    "schema_fingerprint": schema_fingerprint,
                    "etag": etag,
                    "last_modified": last_modified,
                },
            )
            if drift is not None and drift_id is not None:
                self._insert_spooled_in_tx(
                    connection,
                    "spooled_drift",
                    {
                        "drift_id": drift_id,
                        "cycle_id": cycle_id,
                        "source_name": source_name,
                        "endpoint_name": endpoint_name,
                        "detected_at_utc": captured_iso,
                        "utc_hour": utc_hour,
                        "previous_fingerprint": drift.previous_fingerprint,
                        "current_fingerprint": drift.current_fingerprint,
                        "added_paths_json": drift.added_paths_json,
                        "removed_paths_json": drift.removed_paths_json,
                        "type_changes_json": drift.type_changes_json,
                    },
                )
            if persist_endpoint_state:
                self._upsert_endpoint_state_in_tx(
                    connection,
                    source_name=source_name,
                    endpoint_name=endpoint_name,
                    request_key=request_key,
                    last_payload_sha256=effective_sha,
                    etag=etag,
                    last_modified=last_modified,
                    last_schema_fingerprint=None if has_separate_schema_scope else state_schema_fingerprint,
                    last_schema_json=None if has_separate_schema_scope else state_schema_json,
                    last_captured_at_utc=captured_utc,
                    last_cursor=last_cursor,
                )
            if (
                schema_scope_key is not None
                and (has_separate_schema_scope or not persist_endpoint_state)
                and (state_schema_fingerprint is not None or state_schema_json is not None)
            ):
                self._upsert_schema_baseline_in_tx(
                    connection,
                    source_name=source_name,
                    endpoint_name=endpoint_name,
                    request_key=schema_scope_key,
                    last_schema_fingerprint=state_schema_fingerprint,
                    last_schema_json=state_schema_json,
                    last_captured_at_utc=captured_utc,
                )
        return CaptureBatchResult(observation_id=obs_id, blob_result=blob_result, drift_id=drift_id)

    def prune_ephemeral_endpoint_state(self, older_than_utc: datetime) -> int:
        """Delete stale ephemeral `endpoint_state` rows older than `older_than_utc` and return deleted count."""
        self._require_writable()
        if not self.db_path.is_file():
            return 0
        cutoff_iso = _format_sqlite_utc(older_than_utc)
        with self._write_transaction() as connection:
            cursor = connection.execute(
                """
                DELETE FROM endpoint_state
                WHERE last_captured_at_utc IS NOT NULL
                  AND last_captured_at_utc < ?
                  AND (
                      request_key LIKE 'books:%'
                      OR request_key LIKE '%:cursor:%'
                      OR request_key LIKE '%:offset:%'
                  )
                """,
                (cutoff_iso,),
            )
            return max(0, int(cursor.rowcount))

    def get_job_watermark(self, source_name: str, job_name: str) -> JobWatermarkRecord | None:
        """Load the cadence watermark for `(source_name, job_name)`."""
        row = self._fetch_one(
            """
            SELECT source_name, job_name, last_run_at_utc, last_success_at_utc, last_completeness_status
            FROM job_watermarks
            WHERE source_name = ? AND job_name = ?
            """,
            (source_name, job_name),
        )
        return _row_to_job_watermark(row) if row is not None else None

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
                    _format_optional_sqlite_utc(last_success_at_utc),
                    last_completeness_status,
                ),
            )

    def load_uncompacted_batch(self, cutoff_utc_hour: str, *, include_open_hour: bool) -> UncompactedSpoolBatch:
        """Read all eligible uncompacted rows from the 6 spooled tables without holding a write lock."""
        operator = "<=" if include_open_hour else "<"
        with self._read_connection() as connection:
            if connection is None:
                return UncompactedSpoolBatch((), (), (), (), (), ())

            return UncompactedSpoolBatch(
                observations=_load_uncompacted_rows(
                    connection,
                    SpooledObservationRow,
                    "spooled_observations",
                    "compacted = 0",
                    "captured_at_utc, observation_id",
                    cutoff_utc_hour,
                    operator,
                ),
                blobs=_load_uncompacted_rows(
                    connection,
                    KnownBlobRow,
                    "known_blobs",
                    "compacted_at_utc IS NULL",
                    "first_seen_utc, payload_sha256",
                    cutoff_utc_hour,
                    operator,
                ),
                cycles=_load_uncompacted_rows(
                    connection,
                    SpooledCycleRow,
                    "spooled_cycles",
                    "compacted = 0",
                    "finished_at_utc, cycle_id",
                    cutoff_utc_hour,
                    operator,
                ),
                backfill=_load_uncompacted_rows(
                    connection,
                    SpooledBackfillRow,
                    "spooled_backfill",
                    "compacted = 0",
                    "captured_at_utc, backfill_id",
                    cutoff_utc_hour,
                    operator,
                ),
                dlq=_load_uncompacted_rows(
                    connection,
                    SpooledDlqRow,
                    "spooled_dlq",
                    "compacted = 0",
                    "captured_at_utc, dlq_id",
                    cutoff_utc_hour,
                    operator,
                ),
                drift=_load_uncompacted_rows(
                    connection,
                    SpooledDriftRow,
                    "spooled_drift",
                    "compacted = 0",
                    "detected_at_utc, drift_id",
                    cutoff_utc_hour,
                    operator,
                ),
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
                    f"UPDATE known_blobs SET compacted_at_utc = ?, payload_zstd = NULL "
                    f"WHERE payload_sha256 IN ({placeholders})",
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

            counts = {
                name: _count_by_source(connection, f"spooled_{name}", "compacted = 0")
                for name in ("observations", "cycles", "backfill", "dlq", "drift")
            }
            obs_counts, cycle_counts, backfill_counts, dlq_counts, drift_counts = (
                counts["observations"],
                counts["cycles"],
                counts["backfill"],
                counts["dlq"],
                counts["drift"],
            )
            blob_counts = _count_by_source(connection, "known_blobs", "compacted_at_utc IS NULL")
            total_known_blobs = int(connection.execute("SELECT count(*) FROM known_blobs").fetchall()[0][0])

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

            breakers = [
                _row_to_circuit_breaker(row)
                for row in connection.execute(
                    """
                    SELECT source_name, endpoint_name, state, consecutive_failures,
                           open_until_utc, cooldown_until_utc, last_error, updated_at_utc
                    FROM circuit_breakers
                    ORDER BY source_name, endpoint_name
                    """
                ).fetchall()
            ]

            watermarks_by_source: dict[str, dict[str, JobWatermarkRecord]] = {}
            for row in connection.execute(
                """
                SELECT source_name, job_name, last_run_at_utc, last_success_at_utc, last_completeness_status
                FROM job_watermarks
                ORDER BY source_name, job_name
                """
            ).fetchall():
                wm = _row_to_job_watermark(row)
                watermarks_by_source.setdefault(wm.source_name, {})[wm.job_name] = wm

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


def _coerce_spool_field(value: Any, field_type: object, label: str) -> Any:
    if field_type == "str":
        return str(value)
    if field_type == "int":
        return int(value)
    if field_type == "float":
        return float(value)
    if field_type == "bool":
        return bool(value)
    if field_type == "datetime":
        return _require_utc_datetime(value, label)
    if field_type == "int | None":
        return int(value) if value is not None else None
    if field_type == "bytes | None":
        return bytes(value) if value is not None else None
    return value


def _load_uncompacted_rows(
    connection: sqlite3.Connection,
    row_cls: type[Any],
    table_name: str,
    where_clause: str,
    order_by: str,
    cutoff_utc_hour: str,
    operator: str,
) -> tuple[Any, ...]:
    cls_fields = fields(row_cls)
    cols = ", ".join(f.name for f in cls_fields)
    raw_rows = connection.execute(
        f"SELECT {cols} FROM {table_name} WHERE {where_clause} AND utc_hour {operator} ? ORDER BY {order_by}",
        (cutoff_utc_hour,),
    ).fetchall()
    return tuple(
        row_cls(
            *(
                _coerce_spool_field(val, f.type, f"{table_name}.{f.name}")
                for f, val in zip(cls_fields, row, strict=True)
            )
        )
        for row in raw_rows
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
