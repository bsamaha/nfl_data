"""SQLite WAL spool and content-addressed Zstd blob storage for Bronze market streams."""

from __future__ import annotations

import contextlib
import hashlib
import json
import random
import sqlite3
import threading
import time
import uuid
from collections.abc import Iterator, Mapping, Sequence
from compression import zstd
from dataclasses import asdict, dataclass, field, make_dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Literal, Self

from nfl_lake.bronze.streams.config import ensure_utc
from nfl_lake.bronze.streams.drift import (
    merge_schema_signatures,
)
from nfl_lake.bronze.streams.drift import (
    schema_fingerprint as compute_schema_fingerprint,
)
from nfl_lake.bronze.streams.transport import CircuitBreakerState, DlqWriteRecord, EndpointValidators
from nfl_lake.platform.store import LakeStore, utc_now

CompletenessStatus = Literal["complete", "partial"]
_VALID_COMPLETENESS = frozenset({"complete", "partial"})
_SQLITE_CHUNK_SIZE = 500
_MARKET_TYPES: dict[str, tuple[str, type[Any]]] = {
    "s": ("TEXT", str),
    "t": ("TEXT", datetime),
    "i": ("INTEGER", int),
    "b": ("INTEGER", int),
    "d": ("REAL", float),
    "bool": ("INTEGER", bool),
    "blob": ("BLOB", bytes),
}


def _parse_market_columns(spec_text: str) -> tuple[tuple[str, str, bool], ...]:
    cols: list[tuple[str, str, bool]] = []
    for token in spec_text.split():
        nullable = token.endswith("?")
        clean = token[:-1] if nullable else token
        col_name, _, type_code = clean.partition(":")
        cols.append((col_name, type_code or "s", nullable))
    return tuple(cols)


@dataclass(frozen=True, slots=True)
class MarketTableSpec:
    """Declarative schema specification for one Bronze market stream table."""

    table_key: str
    sqlite_table: str
    primary_key: str
    id_prefix: str | None
    utc_hour_column: str
    uncompacted_where: str
    order_by: str
    index_columns: str
    columns: tuple[tuple[str, str, bool], ...]
    row_class: type[Any]
    extra_sqlite_columns: tuple[str, ...] = ()

    @property
    def column_names(self) -> tuple[str, ...]:
        return tuple(col_name for col_name, _, _ in self.columns)

    def sqlite_ddl(self) -> tuple[str, str]:
        col_defs = [
            f"{col_name} {_MARKET_TYPES[type_code][0]} PRIMARY KEY"
            if col_name == self.primary_key
            else f"{col_name} {_MARKET_TYPES[type_code][0]}{'' if nullable else ' NOT NULL'}"
            for col_name, type_code, nullable in self.columns
        ]
        col_defs.extend(self.extra_sqlite_columns)
        return (
            f"CREATE TABLE IF NOT EXISTS {self.sqlite_table} ({', '.join(col_defs)})",
            f"CREATE INDEX IF NOT EXISTS idx_{self.sqlite_table}_compaction ON {self.sqlite_table} ({self.index_columns})",
        )


def _make_market_spec(
    table_key: str,
    sqlite_table: str,
    row_class_name: str,
    columns_spec: str,
    *,
    id_prefix: str | None,
    utc_hour_column: str,
    order_by: str,
    is_blob_table: bool = False,
) -> MarketTableSpec:
    cols = _parse_market_columns(columns_spec)
    dc_fields: list[Any] = [
        (
            col_name,
            (_MARKET_TYPES[type_code][1] | None) if nullable else _MARKET_TYPES[type_code][1],
            field(default=None),
        )
        if col_name == "payload_zstd"
        else (col_name, (_MARKET_TYPES[type_code][1] | None) if nullable else _MARKET_TYPES[type_code][1])
        for col_name, type_code, nullable in cols
    ]
    row_cls = make_dataclass(row_class_name, dc_fields, frozen=True, slots=True)
    return MarketTableSpec(
        table_key=table_key,
        sqlite_table=sqlite_table,
        primary_key=cols[0][0],
        id_prefix=id_prefix,
        utc_hour_column=utc_hour_column,
        uncompacted_where="compacted_at_utc IS NULL" if is_blob_table else "compacted = 0",
        order_by=order_by,
        index_columns="compacted_at_utc, utc_hour" if is_blob_table else "compacted, utc_hour",
        columns=cols,
        row_class=row_cls,
        extra_sqlite_columns=("compacted_at_utc TEXT",) if is_blob_table else ("compacted INTEGER NOT NULL DEFAULT 0",),
    )


MARKET_TABLE_SPECS: dict[str, MarketTableSpec] = {
    spec.table_key: spec
    for spec in (
        _make_market_spec(
            "observations",
            "spooled_observations",
            "SpooledObservationRow",
            "observation_id cycle_id source_name endpoint_name job_name request_url request_key "
            "captured_at_utc:t utc_hour http_status:i not_modified:bool payload_sha256? previous_sha256? "
            "wire_bytes:b raw_byte_length:b elapsed_ms:d completeness_status completeness_detail? "
            "item_count:b schema_fingerprint? etag? last_modified?",
            id_prefix="obs",
            utc_hour_column="captured_at_utc",
            order_by="captured_at_utc, observation_id",
        ),
        _make_market_spec(
            "blobs",
            "known_blobs",
            "KnownBlobRow",
            "payload_sha256 raw_byte_length:b zstd_byte_length:b first_seen_utc:t utc_hour "
            "source_name endpoint_name payload_zstd:blob?",
            id_prefix=None,
            utc_hour_column="first_seen_utc",
            order_by="first_seen_utc, payload_sha256",
            is_blob_table=True,
        ),
        _make_market_spec(
            "cycles",
            "spooled_cycles",
            "SpooledCycleRow",
            "cycle_id source_name job_name started_at_utc:t finished_at_utc:t utc_hour cycle_status "
            "request_count:b ok_count:b not_modified_count:b error_count:b total_wire_bytes:b "
            "completeness_status detail?",
            id_prefix="cyc",
            utc_hour_column="finished_at_utc",
            order_by="finished_at_utc, cycle_id",
        ),
        _make_market_spec(
            "backfill",
            "spooled_backfill",
            "SpooledBackfillRow",
            "backfill_id source_name entity_key endpoint_name window_start_utc:t window_end_utc:t "
            "captured_at_utc:t utc_hour payload_sha256 completeness_status item_count:b cursor_value?",
            id_prefix="bf",
            utc_hour_column="captured_at_utc",
            order_by="captured_at_utc, backfill_id",
        ),
        _make_market_spec(
            "dlq",
            "spooled_dlq",
            "SpooledDlqRow",
            "dlq_id cycle_id? source_name endpoint_name request_url captured_at_utc:t utc_hour "
            "error_kind http_status:i? error_message body_snippet",
            id_prefix="dlq",
            utc_hour_column="captured_at_utc",
            order_by="captured_at_utc, dlq_id",
        ),
        _make_market_spec(
            "drift",
            "spooled_drift",
            "SpooledDriftRow",
            "drift_id cycle_id source_name endpoint_name detected_at_utc:t utc_hour "
            "previous_fingerprint? current_fingerprint added_paths_json removed_paths_json type_changes_json",
            id_prefix="drift",
            utc_hour_column="detected_at_utc",
            order_by="detected_at_utc, drift_id",
        ),
    )
}

_STATE_DDL_STATEMENTS = (
    """CREATE TABLE IF NOT EXISTS endpoint_state (
        source_name TEXT NOT NULL, endpoint_name TEXT NOT NULL, request_key TEXT NOT NULL,
        last_payload_sha256 TEXT, etag TEXT, last_modified TEXT, last_schema_fingerprint TEXT,
        last_schema_json TEXT, last_captured_at_utc TEXT, last_cursor TEXT,
        PRIMARY KEY (source_name, endpoint_name, request_key))""",
    """CREATE TABLE IF NOT EXISTS circuit_breakers (
        source_name TEXT NOT NULL, endpoint_name TEXT NOT NULL, state TEXT NOT NULL,
        consecutive_failures INTEGER NOT NULL, open_until_utc TEXT, cooldown_until_utc TEXT,
        last_error TEXT, updated_at_utc TEXT NOT NULL,
        PRIMARY KEY (source_name, endpoint_name))""",
    """CREATE TABLE IF NOT EXISTS job_watermarks (
        source_name TEXT NOT NULL, job_name TEXT NOT NULL, last_run_at_utc TEXT NOT NULL,
        last_success_at_utc TEXT, last_completeness_status TEXT NOT NULL,
        PRIMARY KEY (source_name, job_name))""",
)

_DDL_STATEMENTS = (
    *(stmt for spec in MARKET_TABLE_SPECS.values() for stmt in spec.sqlite_ddl()),
    *_STATE_DDL_STATEMENTS,
)


def _format_sqlite_utc(timestamp: datetime) -> str:
    return ensure_utc(timestamp).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _format_optional_sqlite_utc(timestamp: datetime | None) -> str | None:
    return _format_sqlite_utc(timestamp) if timestamp is not None else None


def _parse_sqlite_utc(raw: str | None) -> datetime | None:
    return ensure_utc(datetime.fromisoformat(raw)) if raw else None


def _validate_completeness(completeness_status: str) -> None:
    if completeness_status not in _VALID_COMPLETENESS:
        raise ValueError(f"invalid completeness_status: {completeness_status!r}")


_BREAKER_COLS = "source_name, endpoint_name, state, consecutive_failures, open_until_utc, cooldown_until_utc, last_error, updated_at_utc"
_WATERMARK_COLS = "source_name, job_name, last_run_at_utc, last_success_at_utc, last_completeness_status"


def _row_to_circuit_breaker(row: Sequence[Any]) -> CircuitBreakerState:
    source_name, endpoint_name = str(row[0]), str(row[1])
    if (updated_at := _parse_sqlite_utc(row[7])) is None:
        raise ValueError(f"corrupt circuit_breakers.updated_at_utc for {source_name}.{endpoint_name}")
    return CircuitBreakerState(
        source_name,
        endpoint_name,
        str(row[2]),
        int(row[3]),
        _parse_sqlite_utc(row[4]),
        _parse_sqlite_utc(row[5]),
        row[6],
        updated_at,
    )


def _row_to_job_watermark(row: Sequence[Any]) -> JobWatermarkRecord:
    source_name, job_name = str(row[0]), str(row[1])
    if (last_run := _parse_sqlite_utc(row[2])) is None:
        raise ValueError(f"corrupt job_watermarks.last_run_at_utc for {source_name}.{job_name}")
    return JobWatermarkRecord(source_name, job_name, last_run, _parse_sqlite_utc(row[3]), str(row[4]))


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


@dataclass(frozen=True, slots=True)
class BlobWriteResult:
    """Result of content-addressed Zstd blob storage."""

    payload_sha256: str
    raw_byte_length: int
    zstd_byte_length: int
    was_new: bool


@dataclass(frozen=True, slots=True)
class DriftWriteRecord:
    """Structural JSON schema drift payload for atomic capture persistence."""

    previous_fingerprint: str | None
    current_fingerprint: str
    added_paths_json: str
    removed_paths_json: str
    type_changes_json: str
    drift_id: str | None = None


@dataclass(frozen=True, slots=True)
class CaptureBatchResult:
    """Result of atomically persisting one capture batch in a single SQLite transaction."""

    observation_id: str
    blob_result: BlobWriteResult | None
    drift_id: str | None


@dataclass(frozen=True, slots=True)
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


@dataclass(frozen=True, slots=True)
class JobWatermarkRecord:
    """Persisted cadence watermark for one `(source_name, job_name)` pair."""

    source_name: str
    job_name: str
    last_run_at_utc: datetime
    last_success_at_utc: datetime | None
    last_completeness_status: str


@dataclass(frozen=True, slots=True)
class UncompactedSpoolBatch:
    """Snapshot of eligible uncompacted rows ready for Parquet compaction."""

    observations: tuple[Any, ...] = ()
    blobs: tuple[Any, ...] = ()
    cycles: tuple[Any, ...] = ()
    backfill: tuple[Any, ...] = ()
    dlq: tuple[Any, ...] = ()
    drift: tuple[Any, ...] = ()

    @property
    def is_empty(self) -> bool:
        return not any(getattr(self, key) for key in MARKET_TABLE_SPECS)


@dataclass(frozen=True, slots=True)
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


@dataclass(frozen=True, slots=True)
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
        self._schema_ready = False
        self._write_lock = threading.RLock()
        self._conn_lock = threading.Lock()
        self._cache_lock = threading.Lock()
        self._local = threading.local()
        self._connections: set[sqlite3.Connection] = set()
        self._pool_generation = 0
        self._known_blobs: dict[str, tuple[int, int]] = {}
        self._schema_cache: dict[tuple[str, str, str], tuple[str | None, str | None, dict[str, Any] | None]] = {}
        self._schema_version = 0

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
        connection = sqlite3.connect(self.db_path, timeout=15.0, isolation_level=None, check_same_thread=False)
        connection.execute("PRAGMA busy_timeout=15000")
        connection.execute("PRAGMA synchronous=NORMAL")
        return connection

    def _get_connection(self) -> sqlite3.Connection:
        connection: sqlite3.Connection | None = getattr(self._local, "connection", None)
        if connection is not None and getattr(self._local, "generation", -1) == self._pool_generation:
            return connection
        with self._conn_lock:
            connection = getattr(self._local, "connection", None)
            if connection is not None and getattr(self._local, "generation", -1) == self._pool_generation:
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
        with self._cache_lock:
            self._known_blobs.clear()
            self._schema_cache.clear()
            self._schema_version += 1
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
            deadline = time.monotonic() + 15.0
            backoff = 0.01
            while True:
                connection: sqlite3.Connection | None = None
                committed = False
                try:
                    connection = self._get_connection()
                    mode_rows = connection.execute("PRAGMA journal_mode").fetchall()
                    if not mode_rows or str(mode_rows[0][0]).lower() != "wal":
                        connection.execute("PRAGMA journal_mode=WAL").fetchall()
                    connection.execute("BEGIN IMMEDIATE")
                    for ddl in _DDL_STATEMENTS:
                        connection.execute(ddl)
                    if "payload_zstd" not in {
                        str(r[1]) for r in connection.execute("PRAGMA table_info(known_blobs)").fetchall()
                    }:
                        connection.execute("ALTER TABLE known_blobs ADD COLUMN payload_zstd BLOB")
                    connection.execute("COMMIT")
                    committed = True
                    self._schema_ready = True
                    return
                except sqlite3.OperationalError as error:
                    msg = str(error).lower()
                    if ("locked" not in msg and "busy" not in msg) or time.monotonic() >= deadline:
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

    def _fetch_one(self, sql: str, params: tuple[object, ...] = ()) -> tuple[Any, ...] | None:
        with self._read_connection() as connection:
            if connection is None:
                return None
            try:
                rows = connection.execute(sql, params).fetchall()
                return rows[0] if rows else None
            except sqlite3.OperationalError:
                return None

    def read_blob_bytes(self, payload_sha256: str) -> bytes:
        """Read and decompress a spooled Zstd blob from `known_blobs.payload_zstd`."""
        row = self._fetch_one("SELECT payload_zstd FROM known_blobs WHERE payload_sha256 = ?", (payload_sha256,))
        if row is None or row[0] is None:
            raise FileNotFoundError(f"missing spooled blob for {payload_sha256}")
        return zstd.decompress(bytes(row[0]))

    def _lookup_known_blob(self, payload_sha256: str) -> BlobWriteResult | None:
        with self._cache_lock:
            cached = self._known_blobs.get(payload_sha256)
        if cached is not None:
            return BlobWriteResult(payload_sha256, cached[0], cached[1], False)
        row = self._fetch_one(
            "SELECT raw_byte_length, zstd_byte_length FROM known_blobs WHERE payload_sha256 = ?",
            (payload_sha256,),
        )
        if row is None:
            return None
        raw_len, zstd_len = int(row[0]), int(row[1])
        with self._cache_lock:
            self._known_blobs[payload_sha256] = (raw_len, zstd_len)
        return BlobWriteResult(payload_sha256, raw_len, zstd_len, False)

    def _insert_known_blob_in_tx(
        self,
        connection: sqlite3.Connection,
        payload_sha256: str,
        raw_byte_length: int,
        compressed: bytes,
        source_name: str,
        endpoint_name: str,
        first_seen_utc: datetime,
    ) -> BlobWriteResult:
        zstd_byte_length = len(compressed)
        cursor = connection.execute(
            """INSERT OR IGNORE INTO known_blobs (
                payload_sha256, raw_byte_length, zstd_byte_length, first_seen_utc,
                utc_hour, source_name, endpoint_name, compacted_at_utc, payload_zstd
            ) VALUES (?, ?, ?, ?, ?, ?, ?, NULL, ?)""",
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
        return BlobWriteResult(payload_sha256, raw_byte_length, zstd_byte_length, was_new)

    def write_blob_if_new(
        self,
        payload_bytes: bytes,
        *,
        source_name: str,
        endpoint_name: str,
        first_seen_utc: datetime | None = None,
        payload_sha256: str | None = None,
    ) -> BlobWriteResult:
        """Compress an unseen payload with Zstd and store it inline in `known_blobs`."""
        self._require_writable()
        self.ensure_schema()
        effective_sha = payload_sha256 or hashlib.sha256(payload_bytes).hexdigest()
        if (existing := self._lookup_known_blob(effective_sha)) is not None:
            return existing
        compressed = zstd.compress(payload_bytes)
        seen_at = ensure_utc(first_seen_utc or utc_now())
        with self._write_lock:
            with self._write_transaction() as connection:
                result = self._insert_known_blob_in_tx(
                    connection, effective_sha, len(payload_bytes), compressed, source_name, endpoint_name, seen_at
                )
            with self._cache_lock:
                self._known_blobs[result.payload_sha256] = (result.raw_byte_length, result.zstd_byte_length)
        return result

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
                "INSERT INTO circuit_breakers (source_name, endpoint_name, state, consecutive_failures, open_until_utc, cooldown_until_utc, last_error, updated_at_utc) "
                "VALUES (?, ?, 'closed', 0, NULL, ?, ?, ?) ON CONFLICT(source_name, endpoint_name) DO UPDATE SET "
                "cooldown_until_utc = excluded.cooldown_until_utc, last_error = excluded.last_error, updated_at_utc = excluded.updated_at_utc",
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
            f"SELECT {_BREAKER_COLS} FROM circuit_breakers WHERE source_name = ? AND endpoint_name = ?",
            (source_name, endpoint_name),
        )
        return _row_to_circuit_breaker(row) if row is not None else None

    def upsert_circuit_breaker(self, record: CircuitBreakerState) -> None:
        """Insert or update a circuit breaker state row."""
        r = record
        with self._write_transaction() as connection:
            connection.execute(
                "INSERT INTO circuit_breakers (source_name, endpoint_name, state, consecutive_failures, open_until_utc, cooldown_until_utc, last_error, updated_at_utc) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(source_name, endpoint_name) DO UPDATE SET "
                "state = excluded.state, consecutive_failures = excluded.consecutive_failures, open_until_utc = excluded.open_until_utc, "
                "cooldown_until_utc = excluded.cooldown_until_utc, last_error = excluded.last_error, updated_at_utc = excluded.updated_at_utc",
                (
                    r.source_name,
                    r.endpoint_name,
                    r.state,
                    r.consecutive_failures,
                    _format_optional_sqlite_utc(r.open_until_utc),
                    _format_optional_sqlite_utc(r.cooldown_until_utc),
                    r.last_error,
                    _format_sqlite_utc(r.updated_at_utc),
                ),
            )

    def get_endpoint_validators(
        self, source_name: str, endpoint_name: str, request_key: str
    ) -> EndpointValidators | None:
        """Load cached HTTP conditional validators (`ETag`, `Last-Modified`, SHA-256) for one request key."""
        row = self._fetch_one(
            """SELECT etag, last_modified, last_payload_sha256 FROM endpoint_state
               WHERE source_name = ? AND endpoint_name = ? AND request_key = ?""",
            (source_name, endpoint_name, request_key),
        )
        return EndpointValidators(etag=row[0], last_modified=row[1], last_payload_sha256=row[2]) if row else None

    def get_schema_baseline(
        self, source_name: str, endpoint_name: str, scope_key: str
    ) -> tuple[str | None, str | None, dict[str, Any] | None]:
        """Return cached `(fingerprint, schema_json, parsed_signature)` for `(source_name, endpoint_name, scope_key)`."""
        cache_key = (source_name, endpoint_name, scope_key)
        with self._cache_lock:
            if (cached := self._schema_cache.get(cache_key)) is not None:
                return cached
            seen_version = self._schema_version
        row = self._fetch_one(
            """SELECT last_schema_fingerprint, last_schema_json FROM endpoint_state
               WHERE source_name = ? AND endpoint_name = ? AND request_key = ?""",
            cache_key,
        )
        if row is None or (row[0] is None and row[1] is None):
            return None, None, None
        fp, raw_json = row[0], row[1]
        parsed: dict[str, Any] | None = None
        if raw_json:
            try:
                loaded = json.loads(raw_json)
                if isinstance(loaded, dict):
                    parsed = loaded
            except json.JSONDecodeError:
                parsed = None
        entry = (fp, raw_json, parsed)
        with self._cache_lock:
            if self._schema_version == seen_version:
                self._schema_cache[cache_key] = entry
        return entry

    @staticmethod
    def _insert_market_row_in_tx(
        connection: sqlite3.Connection, spec: MarketTableSpec, serialized: Sequence[object]
    ) -> None:
        cols = ", ".join(spec.column_names)
        placeholders = ", ".join("?" for _ in spec.columns)
        extra_col = "compacted_at_utc" if spec.table_key == "blobs" else "compacted"
        extra_val = "NULL" if spec.table_key == "blobs" else "0"
        connection.execute(
            f"INSERT INTO {spec.sqlite_table} ({cols}, {extra_col}) VALUES ({placeholders}, {extra_val})",
            tuple(serialized),
        )

    def record_row(
        self,
        table_key: str,
        values: Mapping[str, object],
        *,
        connection: sqlite3.Connection | None = None,
    ) -> str:
        """Validate, serialize, and insert one row into a spooled market stream table."""
        spec = MARKET_TABLE_SPECS[table_key]
        if (completeness := values.get("completeness_status")) is not None:
            _validate_completeness(str(completeness))
        row_id = str(values.get(spec.primary_key) or f"{spec.id_prefix}_{uuid.uuid4().hex}")
        utc_hour = values.get("utc_hour")
        if utc_hour is None:
            hour_source = values.get(spec.utc_hour_column)
            if not isinstance(hour_source, datetime):
                raise TypeError(f"{table_key}.{spec.utc_hour_column} must be a datetime")
            utc_hour = _utc_hour_key(hour_source)
        unexpected = set(values) - set(spec.column_names)
        if unexpected:
            raise TypeError(f"unexpected field(s) for {table_key}: {sorted(unexpected)}")
        serialized: list[object] = []
        for col_name, type_code, nullable in spec.columns:
            if col_name == spec.primary_key:
                serialized.append(row_id)
                continue
            if col_name == "utc_hour":
                serialized.append(utc_hour)
                continue
            raw = values.get(col_name)
            if raw is None:
                if not nullable:
                    raise TypeError(f"missing required field {table_key}.{col_name}")
                serialized.append(None)
            elif type_code == "t":
                if not isinstance(raw, datetime):
                    raise TypeError(f"{table_key}.{col_name} must be a datetime")
                serialized.append(_format_sqlite_utc(raw))
            elif type_code == "bool":
                serialized.append(1 if raw else 0)
            elif type_code == "blob":
                if not isinstance(raw, (bytes, bytearray, memoryview)):
                    raise TypeError(f"{table_key}.{col_name} must be bytes-like")
                serialized.append(sqlite3.Binary(bytes(raw)))
            else:
                serialized.append(raw)
        if connection is None:
            with self._write_transaction() as tx:
                self._insert_market_row_in_tx(tx, spec, serialized)
        else:
            self._insert_market_row_in_tx(connection, spec, serialized)
        return row_id

    def record_dlq(self, entry: DlqWriteRecord) -> None:
        """Append a dead-letter error record with bounded body snippet to `spooled_dlq`."""
        self.record_row("dlq", asdict(entry))

    def record_observation(self, **kwargs: Any) -> str:
        """Append a captured HTTP observation or 304 heartbeat to `spooled_observations`."""
        return self.record_capture_batch(**kwargs, persist_endpoint_state=False).observation_id

    def record_cycle(self, **values: object) -> str:
        """Record a polling cycle summary in `spooled_cycles`."""
        return self.record_row("cycles", values)

    def record_backfill(self, **values: object) -> str:
        """Record an incremental historical backfill capture in `spooled_backfill`."""
        return self.record_row("backfill", values)

    def record_drift(self, **values: object) -> str:
        """Record a structural JSON schema drift event in `spooled_drift`."""
        return self.record_row("drift", values)

    def get_endpoint_state(self, source_name: str, endpoint_name: str, request_key: str) -> EndpointStateRecord | None:
        """Load the persisted state row for `(source_name, endpoint_name, request_key)`."""
        row = self._fetch_one(
            """SELECT source_name, endpoint_name, request_key, last_payload_sha256,
                      etag, last_modified, last_schema_fingerprint, last_schema_json,
                      last_captured_at_utc, last_cursor
               FROM endpoint_state WHERE source_name = ? AND endpoint_name = ? AND request_key = ?""",
            (source_name, endpoint_name, request_key),
        )
        if row is None:
            return None
        return EndpointStateRecord(str(row[0]), str(row[1]), str(row[2]), *row[3:8], _parse_sqlite_utc(row[8]), row[9])

    @staticmethod
    def _upsert_endpoint_state_in_tx(connection: sqlite3.Connection, params: tuple[object, ...]) -> None:
        connection.execute(
            """INSERT INTO endpoint_state (
                source_name, endpoint_name, request_key, last_payload_sha256, etag,
                last_modified, last_schema_fingerprint, last_schema_json, last_captured_at_utc, last_cursor
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(source_name, endpoint_name, request_key) DO UPDATE SET
                last_payload_sha256 = excluded.last_payload_sha256, etag = excluded.etag,
                last_modified = excluded.last_modified, last_schema_fingerprint = excluded.last_schema_fingerprint,
                last_schema_json = excluded.last_schema_json, last_captured_at_utc = excluded.last_captured_at_utc,
                last_cursor = excluded.last_cursor""",
            params,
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
        params = (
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
        )
        with self._write_lock:
            with self._write_transaction() as connection:
                self._upsert_endpoint_state_in_tx(connection, params)
            with self._cache_lock:
                self._schema_cache.pop((source_name, endpoint_name, request_key), None)
                self._schema_version += 1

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
        state_schema_parsed: dict[str, Any] | None = None,
        last_cursor: str | None = None,
        schema_scope_key: str | None = None,
        merge_schema_baseline: bool = False,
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
        write_shared_schema = (
            schema_scope_key is not None
            and (has_separate_schema_scope or not persist_endpoint_state)
            and (state_schema_fingerprint is not None or state_schema_json is not None)
        )

        blob_meta = {"source_name": source_name, "endpoint_name": endpoint_name, "captured_at_utc": captured_utc}
        effective_schema_fp = state_schema_fingerprint
        effective_schema_json = state_schema_json
        effective_schema_parsed = state_schema_parsed
        with self._write_lock:
            if (
                write_shared_schema
                and schema_scope_key is not None
                and merge_schema_baseline
                and effective_schema_parsed is not None
            ):
                _, _, latest_parsed = self.get_schema_baseline(source_name, endpoint_name, schema_scope_key)
                if latest_parsed is not None:
                    merged_sig = merge_schema_signatures(latest_parsed, effective_schema_parsed)
                    if merged_sig != effective_schema_parsed:
                        effective_schema_parsed = merged_sig
                        effective_schema_fp = compute_schema_fingerprint(merged_sig)
                        effective_schema_json = json.dumps(merged_sig, sort_keys=True, separators=(",", ":"))
            with self._write_transaction() as connection:
                if payload_bytes is not None and compressed_payload is not None and effective_sha is not None:
                    blob_result = self._insert_known_blob_in_tx(
                        connection,
                        effective_sha,
                        len(payload_bytes),
                        compressed_payload,
                        source_name,
                        endpoint_name,
                        captured_utc,
                    )
                self.record_row(
                    "observations",
                    {
                        **blob_meta,
                        "observation_id": obs_id,
                        "cycle_id": cycle_id,
                        "job_name": job_name,
                        "request_url": request_url,
                        "request_key": request_key,
                        "utc_hour": utc_hour,
                        "http_status": http_status,
                        "not_modified": not_modified,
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
                    connection=connection,
                )
                if drift is not None and drift_id is not None:
                    self.record_row(
                        "drift",
                        {
                            **asdict(drift),
                            "drift_id": drift_id,
                            "cycle_id": cycle_id,
                            "source_name": source_name,
                            "endpoint_name": endpoint_name,
                            "detected_at_utc": captured_utc,
                            "utc_hour": utc_hour,
                        },
                        connection=connection,
                    )
                if persist_endpoint_state:
                    self._upsert_endpoint_state_in_tx(
                        connection,
                        (
                            source_name,
                            endpoint_name,
                            request_key,
                            effective_sha,
                            etag,
                            last_modified,
                            None if has_separate_schema_scope else effective_schema_fp,
                            None if has_separate_schema_scope else effective_schema_json,
                            captured_iso,
                            last_cursor,
                        ),
                    )
                if write_shared_schema and schema_scope_key is not None:
                    connection.execute(
                        "INSERT INTO endpoint_state (source_name, endpoint_name, request_key, last_payload_sha256, etag, last_modified, last_schema_fingerprint, last_schema_json, last_captured_at_utc, last_cursor) "
                        "VALUES (?, ?, ?, NULL, NULL, NULL, ?, ?, ?, NULL) ON CONFLICT(source_name, endpoint_name, request_key) DO UPDATE SET "
                        "last_schema_fingerprint = excluded.last_schema_fingerprint, last_schema_json = excluded.last_schema_json, last_captured_at_utc = excluded.last_captured_at_utc",
                        (
                            source_name,
                            endpoint_name,
                            schema_scope_key,
                            effective_schema_fp,
                            effective_schema_json,
                            captured_iso,
                        ),
                    )

            with self._cache_lock:
                if blob_result is not None:
                    self._known_blobs[blob_result.payload_sha256] = (
                        blob_result.raw_byte_length,
                        blob_result.zstd_byte_length,
                    )
                schema_target = (
                    schema_scope_key
                    if write_shared_schema
                    else (request_key if persist_endpoint_state and not has_separate_schema_scope else None)
                )
                if schema_target is not None:
                    cache_key = (source_name, endpoint_name, schema_target)
                    if effective_schema_parsed is not None:
                        self._schema_cache[cache_key] = (
                            effective_schema_fp,
                            effective_schema_json,
                            effective_schema_parsed,
                        )
                    else:
                        self._schema_cache.pop(cache_key, None)
                    self._schema_version += 1
                if persist_endpoint_state and has_separate_schema_scope:
                    self._schema_cache.pop((source_name, endpoint_name, request_key), None)
                    self._schema_version += 1
        return CaptureBatchResult(observation_id=obs_id, blob_result=blob_result, drift_id=drift_id)

    def prune_ephemeral_endpoint_state(self, older_than_utc: datetime) -> int:
        """Delete stale ephemeral `endpoint_state` rows older than `older_than_utc` and return deleted count."""
        self._require_writable()
        if not self.db_path.is_file():
            return 0
        with self._write_lock:
            with self._write_transaction() as connection:
                cursor = connection.execute(
                    """DELETE FROM endpoint_state
                       WHERE last_captured_at_utc IS NOT NULL AND last_captured_at_utc < ?
                         AND (request_key LIKE 'books:%' OR request_key LIKE '%:cursor:%' OR request_key LIKE '%:offset:%')""",
                    (_format_sqlite_utc(older_than_utc),),
                )
                deleted = max(0, int(cursor.rowcount))
            with self._cache_lock:
                self._schema_cache.clear()
                self._schema_version += 1
        return deleted

    def get_job_watermark(self, source_name: str, job_name: str) -> JobWatermarkRecord | None:
        """Load the cadence watermark for `(source_name, job_name)`."""
        row = self._fetch_one(
            f"SELECT {_WATERMARK_COLS} FROM job_watermarks WHERE source_name = ? AND job_name = ?",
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
                """INSERT INTO job_watermarks (
                    source_name, job_name, last_run_at_utc, last_success_at_utc, last_completeness_status
                ) VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(source_name, job_name) DO UPDATE SET
                    last_run_at_utc = excluded.last_run_at_utc,
                    last_success_at_utc = COALESCE(excluded.last_success_at_utc, job_watermarks.last_success_at_utc),
                    last_completeness_status = excluded.last_completeness_status""",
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
                return UncompactedSpoolBatch()
            return UncompactedSpoolBatch(
                **{
                    key: _load_uncompacted_rows(connection, spec, cutoff_utc_hour, operator)
                    for key, spec in MARKET_TABLE_SPECS.items()
                }
            )

    def mark_compacted(self, *, compacted_at_utc: datetime, ids_by_table: Mapping[str, Sequence[str]]) -> None:
        """Delete compacted `ws_market` blobs, null non-WS blob payloads, and clear compacted spool rows."""
        compacted_iso = _format_sqlite_utc(compacted_at_utc)
        deleted_ws_shas: list[str] = []
        with self._write_lock:
            with self._write_transaction() as connection:
                for chunk in _chunked(ids_by_table.get("blobs", ())):
                    placeholders = ",".join("?" for _ in chunk)
                    ws_rows = connection.execute(
                        f"SELECT payload_sha256 FROM known_blobs "
                        f"WHERE endpoint_name = 'ws_market' AND payload_sha256 IN ({placeholders})",
                        tuple(chunk),
                    ).fetchall()
                    deleted_ws_shas.extend(str(r[0]) for r in ws_rows)
                    if ws_rows:
                        connection.execute(
                            f"DELETE FROM known_blobs WHERE endpoint_name = 'ws_market' "
                            f"AND payload_sha256 IN ({placeholders})",
                            tuple(chunk),
                        )
                    connection.execute(
                        f"UPDATE known_blobs SET compacted_at_utc = ?, payload_zstd = NULL "
                        f"WHERE endpoint_name != 'ws_market' AND payload_sha256 IN ({placeholders})",
                        (compacted_iso, *chunk),
                    )
                for key, spec in MARKET_TABLE_SPECS.items():
                    if key == "blobs":
                        continue
                    for chunk in _chunked(ids_by_table.get(key, ())):
                        placeholders = ",".join("?" for _ in chunk)
                        connection.execute(
                            f"DELETE FROM {spec.sqlite_table} WHERE {spec.primary_key} IN ({placeholders})",
                            tuple(chunk),
                        )
            if deleted_ws_shas:
                with self._cache_lock:
                    for sha in deleted_ws_shas:
                        self._known_blobs.pop(sha, None)

    def delete_compacted_ws_known_blobs(self) -> int:
        """Delete already-compacted `ws_market` rows from `known_blobs` and return deleted count."""
        self._require_writable()
        if not self.db_path.is_file():
            return 0
        with self._write_lock:
            with self._write_transaction() as connection:
                ws_shas = [
                    str(r[0])
                    for r in connection.execute(
                        "SELECT payload_sha256 FROM known_blobs "
                        "WHERE endpoint_name = 'ws_market' AND compacted_at_utc IS NOT NULL"
                    ).fetchall()
                ]
                cursor = connection.execute(
                    "DELETE FROM known_blobs WHERE endpoint_name = 'ws_market' AND compacted_at_utc IS NOT NULL"
                )
                deleted = max(0, int(cursor.rowcount))
            if ws_shas:
                with self._cache_lock:
                    for sha in ws_shas:
                        self._known_blobs.pop(sha, None)
        return deleted

    def reclaim_space(self) -> None:
        """Truncate the SQLite WAL and `VACUUM` the spool database to reclaim freed pages."""
        self._require_writable()
        if not self.db_path.is_file():
            return
        with self._write_lock:
            self.close()
            connection = self._connect()
            try:
                connection.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchall()
                connection.execute("VACUUM")
                connection.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchall()
            finally:
                connection.close()

    def get_status_summary(self) -> SpoolStatusSummary:
        """Return aggregate and per-source spool backlog, circuit breaker, cooldown, and watermark status."""
        with self._read_connection() as connection:
            if connection is None:
                return SpoolStatusSummary(0, 0, 0, 0, 0, 0, 0, {}, ())

            counts = {
                key: _count_by_source(connection, spec.sqlite_table, spec.uncompacted_where)
                for key, spec in MARKET_TABLE_SPECS.items()
            }
            total_known_blobs = int(connection.execute("SELECT count(*) FROM known_blobs").fetchall()[0][0])

            latest_obs: dict[str, datetime] = {}
            for table, ts_col in (
                ("spooled_observations", "captured_at_utc"),
                ("endpoint_state", "last_captured_at_utc"),
            ):
                for src, ts_raw in connection.execute(
                    f"SELECT source_name, MAX({ts_col}) FROM {table} GROUP BY source_name"
                ).fetchall():
                    if (parsed := _parse_sqlite_utc(ts_raw)) is not None:
                        src_str = str(src)
                        if src_str not in latest_obs or parsed > latest_obs[src_str]:
                            latest_obs[src_str] = parsed

            breakers = [
                _row_to_circuit_breaker(row)
                for row in connection.execute(
                    f"SELECT {_BREAKER_COLS} FROM circuit_breakers ORDER BY source_name, endpoint_name"
                ).fetchall()
            ]
            watermarks_by_source: dict[str, dict[str, JobWatermarkRecord]] = {}
            for row in connection.execute(
                f"SELECT {_WATERMARK_COLS} FROM job_watermarks ORDER BY source_name, job_name"
            ).fetchall():
                wm = _row_to_job_watermark(row)
                watermarks_by_source.setdefault(wm.source_name, {})[wm.job_name] = wm

            all_sources = (
                set(latest_obs)
                | {b.source_name for b in breakers}
                | set(watermarks_by_source)
                | set().union(*counts.values())
            )
            sources_summary: dict[str, SourceSpoolSummary] = {}
            for src in sorted(all_sources):
                src_breakers = [b for b in breakers if b.source_name == src]
                cooldowns = [b.cooldown_until_utc for b in src_breakers if b.cooldown_until_utc is not None]
                sources_summary[src] = SourceSpoolSummary(
                    src,
                    *(counts[k].get(src, 0) for k in ("observations", "cycles", "backfill", "dlq", "drift", "blobs")),
                    latest_obs.get(src),
                    max(cooldowns) if cooldowns else None,
                    sum(1 for b in src_breakers if b.state != "closed"),
                    watermarks_by_source.get(src, {}),
                )
            return SpoolStatusSummary(
                *(sum(counts[k].values()) for k in ("observations", "blobs", "cycles", "backfill", "dlq", "drift")),
                total_known_blobs,
                sources_summary,
                tuple(breakers),
            )


def _coerce_spool_field(value: Any, type_code: str, nullable: bool, label: str) -> Any:
    if value is None:
        if type_code == "t":
            raise ValueError(f"missing required UTC timestamp in {label}")
        if nullable:
            return None
        raise ValueError(f"missing required value in {label}")
    if type_code == "t":
        if (parsed := _parse_sqlite_utc(value)) is None:
            raise ValueError(f"missing required UTC timestamp in {label}")
        return parsed
    return _MARKET_TYPES[type_code][1](value)


def _load_uncompacted_rows(
    connection: sqlite3.Connection,
    spec: MarketTableSpec,
    cutoff_utc_hour: str,
    operator: str,
) -> tuple[Any, ...]:
    cols = ", ".join(spec.column_names)
    raw_rows = connection.execute(
        f"SELECT {cols} FROM {spec.sqlite_table} WHERE {spec.uncompacted_where} AND utc_hour {operator} ? "
        f"ORDER BY {spec.order_by}",
        (cutoff_utc_hour,),
    ).fetchall()
    return tuple(
        spec.row_class(
            *(
                _coerce_spool_field(val, type_code, nullable, f"{spec.sqlite_table}.{col_name}")
                for (col_name, type_code, nullable), val in zip(spec.columns, row, strict=True)
            )
        )
        for row in raw_rows
    )


def _count_by_source(connection: sqlite3.Connection, table_name: str, where_clause: str) -> dict[str, int]:
    rows = connection.execute(
        f"SELECT source_name, count(*) FROM {table_name} WHERE {where_clause} GROUP BY source_name"
    ).fetchall()
    return {str(src): int(count) for src, count in rows}
