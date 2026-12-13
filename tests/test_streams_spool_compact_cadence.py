"""Tests for Bronze market SQLite WAL spool, Zstd blob dedupe, hourly Parquet compaction, and kickoff cadence."""

from __future__ import annotations

import hashlib
import json
import multiprocessing
import sqlite3
from compression import zstd
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from conftest import spool_observation
from hypothesis import given
from hypothesis import strategies as st

from nfl_lake.bronze.streams.cadence import (
    ClvAnchorTracker,
    GameKickoffWindow,
    VolatilityBurstTracker,
    classify_market_tier,
    compute_snapshot_interval_seconds,
    evaluate_due_jobs,
    find_nearest_upcoming_kickoff,
    is_backfill_due,
    load_upcoming_kickoffs,
)
from nfl_lake.bronze.streams.compact import (
    BUNDLE_INDEX_SCHEMA,
    OBSERVATIONS_SCHEMA,
    compact_market_spool,
    migrate_market_storage,
)
from nfl_lake.bronze.streams.config import (
    CadenceConfig,
    TieredCadenceConfig,
    load_streams_catalog,
    load_watchlist_catalog,
)
from nfl_lake.bronze.streams.sources.base import StreamRunContext, record_cycle_and_watermark
from nfl_lake.bronze.streams.spool import DriftWriteRecord, StreamSpool
from nfl_lake.bronze.streams.transport import DlqWriteRecord, HttpTransport
from nfl_lake.platform.query import connect_lake, format_table_profile, profile_table, run_read_only_query
from nfl_lake.platform.store import LakeStore


@pytest.fixture
def lake(tmp_path: Path) -> LakeStore:
    return LakeStore(tmp_path / "lake")


def _read_sqlite_journal_mode(db_path: Path) -> str:
    conn = sqlite3.connect(db_path)
    try:
        return str(conn.execute("PRAGMA journal_mode").fetchone()[0]).lower()
    finally:
        conn.close()


def _sqlite_row_counts(db_path: Path) -> dict[str, int]:
    conn = sqlite3.connect(db_path)
    try:
        tables = (
            "known_blobs",
            "spooled_observations",
            "spooled_cycles",
            "spooled_backfill",
            "spooled_dlq",
            "spooled_drift",
        )
        return {tbl: int(conn.execute(f"SELECT count(*) FROM {tbl}").fetchone()[0]) for tbl in tables}
    finally:
        conn.close()


def _known_blob_payloads(db_path: Path) -> dict[str, bytes | None]:
    conn = sqlite3.connect(db_path)
    try:
        rows = conn.execute("SELECT payload_sha256, payload_zstd FROM known_blobs").fetchall()
        return {str(sha): (bytes(raw) if raw is not None else None) for sha, raw in rows}
    finally:
        conn.close()


def test_spool_wal_mode_cross_source_blob_dedupe_and_304_heartbeat(lake: LakeStore) -> None:
    spool = StreamSpool(lake)
    t0 = datetime(2026, 12, 4, 13, 15, 0, tzinfo=UTC)
    t1 = datetime(2026, 12, 4, 13, 25, 0, tzinfo=UTC)
    empty_payload = b"{}"
    event_payload = json.dumps({"events": [{"id": "evt_1"}]}).encode("utf-8")

    first_empty = spool.write_blob_if_new(
        empty_payload,
        source_name="bovada",
        endpoint_name="coupon",
        first_seen_utc=t0,
    )
    second_empty = spool.write_blob_if_new(
        empty_payload,
        source_name="polymarket",
        endpoint_name="events",
        first_seen_utc=t1,
    )
    event_blob = spool.write_blob_if_new(
        event_payload,
        source_name="kalshi",
        endpoint_name="markets",
        first_seen_utc=t0,
    )

    assert _read_sqlite_journal_mode(lake.markets_spool_db_path) == "wal"
    assert first_empty.was_new is True
    assert second_empty.was_new is False
    assert second_empty.payload_sha256 == first_empty.payload_sha256
    assert event_blob.was_new is True
    assert spool.read_blob_bytes(first_empty.payload_sha256) == empty_payload
    assert spool.read_blob_bytes(event_blob.payload_sha256) == event_payload

    assert not lake.markets_spool_blobs_dir.exists()
    stored_payloads = _known_blob_payloads(lake.markets_spool_db_path)
    assert len(stored_payloads) == 2
    assert stored_payloads[first_empty.payload_sha256] is not None
    assert stored_payloads[event_blob.payload_sha256] is not None
    assert zstd.decompress(stored_payloads[first_empty.payload_sha256]) == empty_payload
    assert zstd.decompress(stored_payloads[event_blob.payload_sha256]) == event_payload

    obs_200 = spool.record_observation(
        cycle_id="cyc_1",
        source_name="kalshi",
        endpoint_name="markets",
        job_name="snapshot",
        request_url="https://api.elections.kalshi.com/trade-api/v2/markets",
        request_key="markets:open:KXNFL",
        captured_at_utc=t0,
        http_status=200,
        not_modified=False,
        payload_sha256=event_blob.payload_sha256,
        previous_sha256=None,
        wire_bytes=42,
        raw_byte_length=len(event_payload),
        elapsed_ms=12.5,
        completeness_status="complete",
        item_count=1,
        etag='"etag-1"',
    )
    spool.upsert_endpoint_state(
        source_name="kalshi",
        endpoint_name="markets",
        request_key="markets:open:KXNFL",
        last_payload_sha256=event_blob.payload_sha256,
        etag='"etag-1"',
        last_modified=None,
        last_schema_fingerprint="fp1",
        last_schema_json='{"$":["object"]}',
        last_captured_at_utc=t0,
    )
    obs_304 = spool.record_observation(
        cycle_id="cyc_2",
        source_name="kalshi",
        endpoint_name="markets",
        job_name="snapshot",
        request_url="https://api.elections.kalshi.com/trade-api/v2/markets",
        request_key="markets:open:KXNFL",
        captured_at_utc=t1,
        http_status=304,
        not_modified=True,
        payload_sha256=event_blob.payload_sha256,
        previous_sha256=event_blob.payload_sha256,
        wire_bytes=0,
        raw_byte_length=0,
        elapsed_ms=4.0,
        completeness_status="complete",
        item_count=0,
        etag='"etag-1"',
    )

    assert obs_200 != obs_304
    assert not lake.markets_spool_blobs_dir.exists()
    assert len(_known_blob_payloads(lake.markets_spool_db_path)) == 2

    batch = spool.load_uncompacted_batch("2026-12-04T13", include_open_hour=True)
    assert len(batch.observations) == 2
    assert batch.observations[1].http_status == 304
    assert batch.observations[1].not_modified is True
    assert batch.observations[1].wire_bytes == 0
    assert batch.observations[1].raw_byte_length == 0
    assert batch.observations[1].payload_sha256 == event_blob.payload_sha256

    read_only_spool = StreamSpool(LakeStore(lake.root_dir, read_only=True))
    with pytest.raises(PermissionError):
        read_only_spool.write_blob_if_new(b"[]", source_name="bovada", endpoint_name="coupon", first_seen_utc=t0)


def test_compact_closed_vs_open_hour_preserves_staging_retains_known_blobs_and_queries_duckdb(
    lake: LakeStore,
) -> None:
    spool = StreamSpool(lake)
    closed_hour_ts = datetime(2026, 12, 4, 13, 20, 0, tzinfo=UTC)
    open_hour_ts = datetime(2026, 12, 4, 14, 10, 0, tzinfo=UTC)

    closed_payload = b'{"games":[{"id":"g1"}]}'
    open_payload = b'{"games":[{"id":"g2"}]}'
    closed_sha = spool_observation(
        spool,
        "cyc_closed",
        "bovada",
        "coupon",
        closed_payload,
        closed_hour_ts,
        url="https://www.bovada.lv/coupon",
        request_key="coupon",
    )
    open_sha = spool_observation(
        spool,
        "cyc_open",
        "bovada",
        "coupon",
        open_payload,
        open_hour_ts,
        url="https://www.bovada.lv/coupon",
        request_key="coupon",
        previous_sha256=closed_sha,
    )
    spool.record_cycle(
        cycle_id="cyc_closed",
        source_name="bovada",
        job_name="snapshot",
        started_at_utc=closed_hour_ts,
        finished_at_utc=closed_hour_ts + timedelta(seconds=1),
        cycle_status="ok",
        request_count=1,
        ok_count=1,
        not_modified_count=0,
        error_count=0,
        total_wire_bytes=len(closed_payload),
        completeness_status="complete",
    )
    spool.record_backfill(
        source_name="kalshi",
        entity_key="KXNFL-1",
        endpoint_name="candlesticks",
        window_start_utc=closed_hour_ts - timedelta(days=1),
        window_end_utc=closed_hour_ts,
        captured_at_utc=closed_hour_ts,
        payload_sha256=closed_sha,
        completeness_status="complete",
        item_count=5,
        cursor_value="1796390400",
    )
    spool.record_dlq(
        DlqWriteRecord(
            cycle_id=None,
            source_name="polymarket",
            endpoint_name="books",
            request_url="https://clob.polymarket.com/books",
            captured_at_utc=closed_hour_ts,
            error_kind="http_server_error",
            http_status=503,
            error_message="service unavailable",
            body_snippet="upstream busy",
        )
    )
    spool.record_drift(
        cycle_id="cyc_closed",
        source_name="kalshi",
        endpoint_name="markets",
        detected_at_utc=closed_hour_ts,
        previous_fingerprint="fp_old",
        current_fingerprint="fp_new",
        added_paths_json='["$.markets[*].new_field"]',
        removed_paths_json="[]",
        type_changes_json="{}",
    )

    sibling_staging = lake.staging_dir / "other_active_build" / "marker.txt"
    sibling_staging.parent.mkdir(parents=True, exist_ok=True)
    sibling_staging.write_text("keep", encoding="utf-8")

    pre_compact_blobs = _known_blob_payloads(lake.markets_spool_db_path)
    assert pre_compact_blobs[closed_sha] is not None
    assert pre_compact_blobs[open_sha] is not None
    assert not lake.markets_spool_blobs_dir.exists()

    summary_closed = compact_market_spool(lake, include_open_hour=False, now_utc=open_hour_ts)
    assert summary_closed.compacted_hours == ("2026-12-04T13",)
    assert summary_closed.table_row_counts == {
        "observations": 1,
        "blobs": 1,
        "cycles": 1,
        "backfill": 1,
        "dlq": 1,
        "drift": 1,
    }
    assert summary_closed.unlinked_blobs == 1
    assert sibling_staging.read_text(encoding="utf-8") == "keep"
    assert [p.name for p in lake.staging_dir.iterdir()] == ["other_active_build"]

    post_closed_blobs = _known_blob_payloads(lake.markets_spool_db_path)
    assert post_closed_blobs[closed_sha] is None
    assert post_closed_blobs[open_sha] is not None
    assert not lake.markets_spool_blobs_dir.exists()

    dedupe_after_compact = spool.write_blob_if_new(
        closed_payload,
        source_name="polymarket",
        endpoint_name="events",
        first_seen_utc=open_hour_ts,
    )
    assert dedupe_after_compact.was_new is False
    assert _known_blob_payloads(lake.markets_spool_db_path)[closed_sha] is None
    assert not lake.markets_spool_blobs_dir.exists()

    obs_parquet = next((lake.markets_dir / "observations").rglob("*.parquet"))
    obs_frame = pl.read_parquet(obs_parquet)
    assert obs_frame.schema["captured_at_utc"] == pl.Datetime("us", "UTC")

    index_parquet = next((lake.markets_dir / "bundles").rglob("index_*.parquet"))
    index_frame = pl.read_parquet(index_parquet)
    assert index_frame.schema == BUNDLE_INDEX_SCHEMA
    assert index_frame.schema["first_seen_utc"] == pl.Datetime("us", "UTC")
    idx_row = index_frame.to_dicts()[0]
    bundle_file = lake.markets_dir / idx_row["bundle_rel_path"]
    with open(bundle_file, "rb") as handle:
        handle.seek(int(idx_row["block_offset"]))
        raw_block = zstd.decompress(handle.read(int(idx_row["block_length"])))
    item_bytes = raw_block[int(idx_row["item_offset"]) : int(idx_row["item_offset"]) + int(idx_row["item_length"])]
    assert item_bytes == closed_payload

    cycles_frame = pl.read_parquet(next((lake.markets_dir / "cycles").rglob("*.parquet")))
    assert cycles_frame.schema["started_at_utc"] == pl.Datetime("us", "UTC")
    assert cycles_frame.schema["finished_at_utc"] == pl.Datetime("us", "UTC")

    backfill_frame = pl.read_parquet(next((lake.markets_dir / "backfill").rglob("*.parquet")))
    assert backfill_frame.schema["window_start_utc"] == pl.Datetime("us", "UTC")
    assert backfill_frame.schema["window_end_utc"] == pl.Datetime("us", "UTC")
    assert backfill_frame.schema["captured_at_utc"] == pl.Datetime("us", "UTC")

    dlq_frame = pl.read_parquet(next((lake.markets_dir / "dlq").rglob("*.parquet")))
    assert dlq_frame.schema["captured_at_utc"] == pl.Datetime("us", "UTC")

    drift_frame = pl.read_parquet(next((lake.markets_dir / "drift").rglob("*.parquet")))
    assert drift_frame.schema["detected_at_utc"] == pl.Datetime("us", "UTC")

    # Idempotency check on closed hours.
    repeat_closed = compact_market_spool(lake, include_open_hour=False, now_utc=open_hour_ts)
    assert repeat_closed.written_files == ()
    assert repeat_closed.table_row_counts == {}
    assert repeat_closed.unlinked_blobs == 0

    # Open hour remains until include_open_hour=True.
    summary_open = compact_market_spool(lake, include_open_hour=True, now_utc=open_hour_ts)
    assert summary_open.compacted_hours == ("2026-12-04T14",)
    assert summary_open.table_row_counts == {"observations": 1, "blobs": 1}
    assert summary_open.unlinked_blobs == 1
    assert _known_blob_payloads(lake.markets_spool_db_path)[open_sha] is None
    assert not lake.markets_spool_blobs_dir.exists()

    counts = _sqlite_row_counts(lake.markets_spool_db_path)
    assert counts["known_blobs"] == 2
    assert counts["spooled_observations"] == 0
    assert counts["spooled_cycles"] == 0
    assert counts["spooled_backfill"] == 0
    assert counts["spooled_dlq"] == 0
    assert counts["spooled_drift"] == 0

    # DuckDB catalog queryability across all 6 bronze_markets tables + column type verification.
    with connect_lake(lake.root_dir) as conn:
        obs_res = run_read_only_query(
            conn,
            "SELECT source, dt, hr, http_status FROM bronze_markets.observations ORDER BY hr",
        )
        assert obs_res.rows == (("bovada", "2026-12-04", "13", 200), ("bovada", "2026-12-04", "14", 200))

        type_checks = run_read_only_query(
            conn,
            """
            SELECT 'observations' AS table_name, column_name, column_type
            FROM (DESCRIBE bronze_markets.observations)
            WHERE column_name = 'captured_at_utc'
            UNION ALL
            SELECT 'blobs', column_name, column_type
            FROM (DESCRIBE bronze_markets.blobs)
            WHERE column_name IN ('first_seen_utc', 'payload_zstd')
            UNION ALL
            SELECT 'cycles', column_name, column_type
            FROM (DESCRIBE bronze_markets.cycles)
            WHERE column_name IN ('started_at_utc', 'finished_at_utc')
            UNION ALL
            SELECT 'backfill', column_name, column_type
            FROM (DESCRIBE bronze_markets.backfill)
            WHERE column_name IN ('window_start_utc', 'window_end_utc', 'captured_at_utc')
            UNION ALL
            SELECT 'dlq', column_name, column_type
            FROM (DESCRIBE bronze_markets.dlq)
            WHERE column_name = 'captured_at_utc'
            UNION ALL
            SELECT 'drift', column_name, column_type
            FROM (DESCRIBE bronze_markets.drift)
            WHERE column_name = 'detected_at_utc'
            ORDER BY 1, 2
            """,
        )
        type_map = {(row[0], row[1]): str(row[2]).upper() for row in type_checks.rows}
        assert type_map[("blobs", "payload_zstd")] == "BLOB"
        for (tbl, col), dtype in type_map.items():
            if col.endswith("_utc"):
                assert dtype == "TIMESTAMP WITH TIME ZONE", (tbl, col, dtype)


def test_compact_empty_spool_and_duckdb_empty_fallback_views(lake: LakeStore) -> None:
    empty_summary = compact_market_spool(lake, now_utc=datetime(2026, 12, 4, 15, 0, tzinfo=UTC))
    assert empty_summary.written_files == ()
    assert empty_summary.table_row_counts == {}

    spool = StreamSpool(lake)
    t0 = datetime(2026, 12, 4, 12, 0, 0, tzinfo=UTC)
    spool_observation(
        spool,
        "c1",
        "bovada",
        "coupon",
        b"{}",
        t0,
        job="catalog",
        url="https://www.bovada.lv/coupon",
        request_key="coupon",
        items=0,
    )
    compact_market_spool(lake, include_open_hour=False, now_utc=t0 + timedelta(hours=2))

    with connect_lake(lake.root_dir) as conn:
        for table_name in ("blobs", "cycles", "backfill", "dlq", "drift"):
            empty_res = run_read_only_query(conn, f"SELECT count(*) FROM bronze_markets.{table_name}")
            assert empty_res.rows == ((0,),)
    index_df = pl.read_parquet(list((lake.markets_dir / "bundles").rglob("index_*.parquet")))
    assert index_df["payload_sha256"].to_list() == [hashlib.sha256(b"{}").hexdigest()]


def test_cadence_kickoff_source_priority_and_windows(lake: LakeStore) -> None:
    now = datetime(2026, 12, 6, 16, 0, 0, tzinfo=UTC)
    config = CadenceConfig()

    # Fallback when neither silver/nfl/game.parquet nor clean schedules exist.
    kickoff, source_label = find_nearest_upcoming_kickoff(lake, now_utc=now)
    assert kickoff is None
    assert source_label == "fallback"
    assert compute_snapshot_interval_seconds(kickoff, config, now_utc=now) == 1800

    # Fallback to clean schedules converting America/New_York (EST in Dec -> UTC+5) to UTC.
    schedules_path = lake.clean_file_path("schedules", "games.parquet")
    schedules_path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {
            "home_score": [24, None, None],
            "gameday": ["2026-12-03", "2026-12-06", "2026-12-10"],
            "gametime": ["20:15", "13:00", "20:15"],
        }
    ).write_parquet(schedules_path)

    sched_kickoff, sched_label = find_nearest_upcoming_kickoff(lake, now_utc=now)
    assert sched_label == "clean_schedule"
    assert sched_kickoff == datetime(2026, 12, 6, 18, 0, 0, tzinfo=UTC)

    # Silver game.parquet takes priority over clean schedules.
    lake.silver_nfl_dir.mkdir(parents=True, exist_ok=True)
    silver_kickoff_dt = datetime(2026, 12, 6, 17, 0, 0, tzinfo=UTC)
    pl.DataFrame(
        {
            "home_score": pl.Series([21, None], dtype=pl.Int64),
            "kickoff_utc": pl.Series(
                [datetime(2026, 12, 6, 10, 0, 0, tzinfo=UTC), silver_kickoff_dt],
                dtype=pl.Datetime("us", "UTC"),
            ),
        }
    ).write_parquet(lake.silver_nfl_dir / "game.parquet")

    silver_kickoff, silver_label = find_nearest_upcoming_kickoff(lake, now_utc=now)
    assert silver_label == "silver_game"
    assert silver_kickoff == silver_kickoff_dt

    # Window intervals: 10m (<=90m or live [-4h,0]), 30m (<=24h), 2h (>24h).
    assert compute_snapshot_interval_seconds(now + timedelta(minutes=60), config, now_utc=now) == 600
    assert compute_snapshot_interval_seconds(now - timedelta(hours=2), config, now_utc=now) == 600
    assert compute_snapshot_interval_seconds(now + timedelta(hours=10), config, now_utc=now) == 1800
    assert compute_snapshot_interval_seconds(now + timedelta(hours=48), config, now_utc=now) == 7200

    # Evaluate due jobs and backfill 86400s watermark.
    spool = StreamSpool(lake)
    for job, age in (("catalog", 3600), ("snapshot", 700), ("depth", 100)):
        ts = now - timedelta(seconds=age)
        spool.upsert_job_watermark(
            source_name="bovada",
            job_name=job,
            last_run_at_utc=ts,
            last_success_at_utc=ts,
            last_completeness_status="complete",
        )
    eval_res = evaluate_due_jobs(lake, spool, config, now_utc=now, sources=("bovada",))
    assert eval_res.snapshot_interval_seconds == 600
    assert eval_res.due_jobs_by_source["bovada"] == ("snapshot",)
    assert eval_res.is_due("bovada", "snapshot") is True
    assert eval_res.is_due("bovada", "catalog") is False
    assert eval_res.is_due("bovada", "depth") is False

    assert is_backfill_due(spool, "bovada", config, now_utc=now) is True
    spool.upsert_job_watermark(
        source_name="bovada",
        job_name="backfill",
        last_run_at_utc=now - timedelta(seconds=43200),
        last_success_at_utc=now - timedelta(seconds=43200),
        last_completeness_status="complete",
    )
    assert is_backfill_due(spool, "bovada", config, now_utc=now) is False
    assert is_backfill_due(spool, "bovada", config, now_utc=now + timedelta(seconds=43200)) is True


def test_two_hour_and_prekick_cadence_measure_nominal_intervals_on_ten_minute_ticks(lake: LakeStore) -> None:
    config = CadenceConfig()
    spool = StreamSpool(lake)
    start = datetime(2026, 12, 3, 12, 0, 0, tzinfo=UTC)
    lake.silver_nfl_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {
            "home_score": pl.Series([None], dtype=pl.Int64),
            "kickoff_utc": pl.Series([start + timedelta(days=3)], dtype=pl.Datetime("us", "UTC")),
        }
    ).write_parquet(lake.silver_nfl_dir / "game.parquet")

    streams_cat = load_streams_catalog()
    ctx = StreamRunContext(
        lake=lake,
        streams_catalog=streams_cat,
        watchlist=load_watchlist_catalog(),
        spool=spool,
        transport=HttpTransport(streams_cat, state_store=spool),
        utc_clock=lambda: start,
        cycle_id="cyc_cadence_1",
    )
    record_cycle_and_watermark(
        ctx,
        source_name="polymarket",
        job_name="snapshot",
        cycle_id="cyc_cadence_1",
        started_at_utc=start,
        finished_at_utc=start + timedelta(seconds=90),
        cycle_status="ok",
        request_count=1,
        ok_count=1,
        not_modified_count=0,
        error_count=0,
        total_wire_bytes=100,
        completeness_status="complete",
    )
    wm = spool.get_job_watermark("polymarket", "snapshot")
    assert wm is not None and wm.last_run_at_utc == start and wm.last_success_at_utc == start + timedelta(seconds=90)

    run_times: list[datetime] = []
    for tick_idx in range(144):
        tick_utc = start + timedelta(minutes=10 * tick_idx)
        eval_res = evaluate_due_jobs(lake, spool, config, now_utc=tick_utc, sources=("bovada",))
        if eval_res.is_due("bovada", "snapshot"):
            run_times.append(tick_utc)
            spool.upsert_job_watermark(
                source_name="bovada",
                job_name="snapshot",
                last_run_at_utc=tick_utc,
                last_success_at_utc=tick_utc + timedelta(seconds=90),
                last_completeness_status="complete",
            )
    gaps_minutes = [(run_times[i] - run_times[i - 1]).total_seconds() / 60.0 for i in range(1, len(run_times))]
    assert len(run_times) == 12
    assert all(110.0 <= gap <= 130.0 for gap in gaps_minutes)

    prekick_now = start + timedelta(days=3) - timedelta(minutes=30)
    spool.upsert_job_watermark(
        source_name="kalshi",
        job_name="snapshot",
        last_run_at_utc=prekick_now - timedelta(seconds=545),
        last_success_at_utc=prekick_now - timedelta(seconds=455),
        last_completeness_status="complete",
    )
    prekick_eval = evaluate_due_jobs(lake, spool, config, now_utc=prekick_now, sources=("kalshi",))
    assert prekick_eval.snapshot_interval_seconds == 600
    assert prekick_eval.is_due("kalshi", "snapshot") is True


@given(
    lead_minutes=st.integers(min_value=-240, max_value=10000),
    prekick_minutes=st.integers(min_value=30, max_value=180),
    gameday_hours=st.integers(min_value=4, max_value=48),
)
def test_compute_snapshot_interval_is_monotonic_with_kickoff_lead_time(
    lead_minutes: int, prekick_minutes: int, gameday_hours: int
) -> None:
    config = CadenceConfig(
        prekick_window_minutes=prekick_minutes,
        gameday_window_hours=gameday_hours,
        snapshot_prekick_interval_seconds=600,
        snapshot_gameday_interval_seconds=1800,
        snapshot_far_interval_seconds=7200,
        fallback_interval_seconds=1800,
    )
    now = datetime(2026, 12, 6, 12, 0, 0, tzinfo=UTC)
    kickoff = now + timedelta(minutes=lead_minutes)
    interval = compute_snapshot_interval_seconds(kickoff, config, now_utc=now)

    if lead_minutes <= prekick_minutes:
        assert interval == 600
    elif lead_minutes <= gameday_hours * 60:
        assert interval == 1800
    else:
        assert interval == 7200


def test_profile_mixed_populated_and_empty_bronze_markets_tables(lake: LakeStore) -> None:
    spool = StreamSpool(lake)
    t_early = datetime(2026, 12, 4, 11, 15, 0, tzinfo=UTC)
    t_late = datetime(2026, 12, 4, 12, 45, 0, tzinfo=UTC)
    for idx, ts in enumerate((t_early, t_late)):
        spool_observation(
            spool,
            f"cyc_{idx}",
            "kalshi",
            "markets",
            {"seq": idx},
            ts,
            url="https://api.elections.kalshi.com/trade-api/v2/markets",
            request_key="markets:open",
        )
    summary = compact_market_spool(lake, include_open_hour=False, now_utc=t_late + timedelta(hours=1))
    assert summary.compacted_hours == ("2026-12-04T11", "2026-12-04T12")

    with connect_lake(lake.root_dir) as conn:
        for table_name in ("observations", "blobs", "cycles", "backfill", "dlq", "drift"):
            profile = profile_table(conn, f"bronze_markets.{table_name}")
            assert profile.table == f"bronze_markets.{table_name}"
            assert profile.has_season is False
            assert profile.entries
            expected_rows = 2 if table_name == "observations" else 0
            assert all(entry.row_count == expected_rows for entry in profile.entries)
            formatted = format_table_profile(profile, "json")
            assert json.loads(formatted)["table"] == f"bronze_markets.{table_name}"
        obs_types = dict(
            run_read_only_query(
                conn, "SELECT column_name, column_type FROM (DESCRIBE bronze_markets.observations)"
            ).rows
        )
        assert obs_types["dt"] == "VARCHAR"
        assert obs_types["hr"] == "VARCHAR"


def concurrent_spool_worker(root_dir_str: str, worker_index: int, barrier: Any, error_queue: Any) -> None:
    try:
        worker_lake = LakeStore(Path(root_dir_str))
        with StreamSpool(worker_lake) as spool:
            ts = datetime(2026, 12, 4, 16, 0, 0, tzinfo=UTC)
            barrier.wait(timeout=15.0)
            spool.ensure_schema()
            spool.write_blob_if_new(
                b'{"shared":"payload"}',
                source_name="bovada",
                endpoint_name="coupon",
                first_seen_utc=ts,
            )
            spool.write_blob_if_new(
                json.dumps({"worker": worker_index}).encode("utf-8"),
                source_name="kalshi",
                endpoint_name="markets",
                first_seen_utc=ts,
            )
    except (sqlite3.Error, OSError, ValueError, RuntimeError) as exc:
        error_queue.put((worker_index, repr(exc)))


@pytest.mark.slow
def test_concurrent_multiprocess_spool_initialization_and_blob_dedupe(tmp_path: Path) -> None:
    fresh_root = tmp_path / "concurrent_lake"
    ctx = multiprocessing.get_context("spawn")
    worker_count = 4
    barrier = ctx.Barrier(worker_count)
    error_queue = ctx.Queue()
    processes = [
        ctx.Process(
            target=concurrent_spool_worker,
            args=(str(fresh_root), idx, barrier, error_queue),
        )
        for idx in range(worker_count)
    ]
    try:
        for proc in processes:
            proc.start()
        for proc in processes:
            proc.join(timeout=30.0)
            assert proc.exitcode == 0
    finally:
        for proc in processes:
            if proc.is_alive():
                proc.terminate()
                proc.join(timeout=5.0)

    errors: list[tuple[int, str]] = []
    while not error_queue.empty():
        errors.append(error_queue.get_nowait())
    assert errors == []

    with StreamSpool(LakeStore(fresh_root)) as spool:
        summary = spool.get_status_summary()
        assert summary.total_known_blobs == 1 + worker_count
        assert summary.uncompacted_blobs == 1 + worker_count
        assert not fresh_root.joinpath("bronze", "markets", "_spool", "blobs").exists()
        inline_blobs = _known_blob_payloads(spool.db_path)
        assert len(inline_blobs) == 1 + worker_count
        assert all(raw is not None for raw in inline_blobs.values())
        assert _read_sqlite_journal_mode(spool.db_path) == "wal"


def test_ws_market_compaction_deletes_known_blobs_and_reclaims_space(lake: LakeStore) -> None:
    t0 = datetime(2026, 12, 4, 10, 15, 0, tzinfo=UTC)
    with StreamSpool(lake) as spool:
        bov_sha = spool_observation(
            spool,
            "cyc_bov",
            "bovada",
            "coupon",
            {"events": [{"id": "g1"}]},
            t0,
            request_key="coupon",
        )
        ws_sha = spool_observation(
            spool,
            "cyc_ws",
            "polymarket",
            "ws_market",
            [{"event_type": "best_bid_ask", "asset_id": "tok_1", "best_bid": "0.49", "best_ask": "0.51"}],
            t0,
            job="stream",
            request_key="ws_market:1",
        )

    summary = compact_market_spool(lake, include_open_hour=False, now_utc=t0 + timedelta(hours=2))
    assert summary.table_row_counts == {"observations": 2, "blobs": 2}
    remaining = _known_blob_payloads(lake.markets_spool_db_path)
    assert bov_sha in remaining and remaining[bov_sha] is None
    assert ws_sha not in remaining


def test_migrate_market_storage_dry_run_and_live_migration(lake: LakeStore) -> None:
    t_day = datetime(2026, 12, 4, 13, 0, 0, tzinfo=UTC)
    bov_payload = b'{"events":[{"id":"bov_1"}]}'
    bov_sha = hashlib.sha256(bov_payload).hexdigest()
    bov_blobs_path = lake.markets_dir / "blobs" / "source=bovada" / "dt=2026-12-04" / "hr=13" / "part_old.parquet"
    bov_blobs_path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        [
            {
                "payload_sha256": bov_sha,
                "source_name": "bovada",
                "endpoint_name": "coupon",
                "raw_byte_length": len(bov_payload),
                "zstd_byte_length": len(zstd.compress(bov_payload)),
                "first_seen_utc": t_day,
                "payload_zstd": zstd.compress(bov_payload),
            }
        ],
        schema={
            "payload_sha256": pl.String,
            "source_name": pl.String,
            "endpoint_name": pl.String,
            "raw_byte_length": pl.Int64,
            "zstd_byte_length": pl.Int64,
            "first_seen_utc": pl.Datetime("us", "UTC"),
            "payload_zstd": pl.Binary,
        },
    ).write_parquet(bov_blobs_path, compression="zstd")
    bov_obs_path = lake.markets_dir / "observations" / "source=bovada" / "dt=2026-12-04" / "hr=13" / "part_old.parquet"
    bov_obs_path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        [
            {
                "observation_id": "bov_obs_0",
                "cycle_id": "bov_cyc_0",
                "source_name": "bovada",
                "endpoint_name": "coupon",
                "job_name": "snapshot",
                "request_url": "https://www.bovada.lv/coupon",
                "request_key": "coupon",
                "captured_at_utc": t_day,
                "utc_hour": t_day.strftime("%Y-%m-%dT%H"),
                "http_status": 200,
                "not_modified": False,
                "payload_sha256": bov_sha,
                "previous_sha256": None,
                "wire_bytes": len(bov_payload),
                "raw_byte_length": len(bov_payload),
                "elapsed_ms": 0.0,
                "completeness_status": "complete",
                "completeness_detail": None,
                "item_count": 1,
                "schema_fingerprint": None,
                "etag": None,
                "last_modified": None,
            }
        ],
        schema=OBSERVATIONS_SCHEMA,
    ).write_parquet(bov_obs_path, compression="zstd")

    ws_events = [
        (t_day + timedelta(seconds=1), [{"event_type": "new_market", "asset_id": "tok_spam"}]),
        (
            t_day + timedelta(seconds=2),
            [{"event_type": "best_bid_ask", "asset_id": "tok_a", "best_bid": "0.49", "best_ask": "0.51"}],
        ),
        (
            t_day + timedelta(seconds=3),
            [{"event_type": "best_bid_ask", "asset_id": "tok_a", "best_bid": "0.49", "best_ask": "0.51"}],
        ),
        (
            t_day + timedelta(seconds=4),
            [{"event_type": "best_bid_ask", "asset_id": "tok_a", "best_bid": "0.50", "best_ask": "0.52"}],
        ),
    ]
    ws_obs_rows: list[dict[str, object]] = []
    ws_blob_rows: list[dict[str, object]] = []
    for idx, (ts, batch_ev) in enumerate(ws_events):
        raw = json.dumps(batch_ev).encode("utf-8")
        sha = hashlib.sha256(raw).hexdigest()
        comp = zstd.compress(raw)
        ws_obs_rows.append(
            {
                "observation_id": f"ws_obs_{idx}",
                "cycle_id": f"ws_cyc_{idx}",
                "source_name": "polymarket",
                "endpoint_name": "ws_market",
                "job_name": "stream",
                "request_url": "wss://ws-subscriptions-clob.polymarket.com/ws/market",
                "request_key": f"ws_market:{idx}",
                "captured_at_utc": ts,
                "utc_hour": ts.strftime("%Y-%m-%dT%H"),
                "http_status": 200,
                "not_modified": False,
                "payload_sha256": sha,
                "previous_sha256": None,
                "wire_bytes": len(raw),
                "raw_byte_length": len(raw),
                "elapsed_ms": 0.0,
                "completeness_status": "complete",
                "completeness_detail": None,
                "item_count": len(batch_ev),
                "schema_fingerprint": None,
                "etag": None,
                "last_modified": None,
            }
        )
        ws_blob_rows.append(
            {
                "payload_sha256": sha,
                "source_name": "polymarket",
                "endpoint_name": "ws_market",
                "raw_byte_length": len(raw),
                "zstd_byte_length": len(comp),
                "first_seen_utc": ts,
                "payload_zstd": comp,
            }
        )
    ws_obs_path = (
        lake.markets_dir / "observations" / "source=polymarket" / "dt=2026-12-04" / "hr=13" / "part_old.parquet"
    )
    ws_obs_path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(ws_obs_rows).with_columns(pl.col("captured_at_utc").cast(pl.Datetime("us", "UTC"))).write_parquet(
        ws_obs_path
    )
    ws_blobs_path = lake.markets_dir / "blobs" / "source=polymarket" / "dt=2026-12-04" / "hr=13" / "part_old.parquet"
    ws_blobs_path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(ws_blob_rows).with_columns(pl.col("first_seen_utc").cast(pl.Datetime("us", "UTC"))).write_parquet(
        ws_blobs_path
    )

    legacy_shard = lake.markets_spool_blobs_dir / bov_sha[:2] / f"{bov_sha}.zst"
    legacy_shard.parent.mkdir(parents=True, exist_ok=True)
    legacy_shard.write_bytes(zstd.compress(bov_payload))
    legacy_sidecar = lake.root_dir / "_cache" / "silver_markets" / "poly_token_index.json"
    legacy_sidecar.parent.mkdir(parents=True, exist_ok=True)
    legacy_sidecar.write_text("{}", encoding="utf-8")

    dry = migrate_market_storage(lake, include_open_day=True, dry_run=True)
    assert dry.dry_run is True
    assert dry.removed_blob_parquet_files == 2
    assert dry.removed_legacy_blob_shards == 1
    assert dry.removed_legacy_token_index_json is True
    assert legacy_shard.is_file() and legacy_sidecar.is_file() and bov_blobs_path.is_file()

    live = migrate_market_storage(lake, include_open_day=True, dry_run=False)
    assert live.dry_run is False
    assert live.migrated_bundle_days == 2
    assert live.ws_observations_before == 4
    assert live.ws_observations_after == 1
    assert not legacy_shard.exists() and not legacy_sidecar.exists()
    assert not (lake.markets_dir / "blobs").exists()

    bundles_dir = lake.markets_dir / "bundles"
    idx_frames = pl.read_parquet(list(bundles_dir.rglob("index_*.parquet")))
    assert set(idx_frames["source_name"].to_list()) == {"bovada", "polymarket"}
    migrated_obs = pl.read_parquet(list((lake.markets_dir / "observations" / "source=polymarket").rglob("*.parquet")))
    assert migrated_obs.height == 1
    ws_idx = idx_frames.filter(pl.col("source_name") == "polymarket").to_dicts()[0]
    assert migrated_obs["payload_sha256"][0] == ws_idx["payload_sha256"]
    with open(lake.markets_dir / ws_idx["bundle_rel_path"], "rb") as handle:
        handle.seek(int(ws_idx["block_offset"]))
        block = zstd.decompress(handle.read(int(ws_idx["block_length"])))
    ws_raw = block[int(ws_idx["item_offset"]) : int(ws_idx["item_offset"]) + int(ws_idx["item_length"])]
    decoded = json.loads(ws_raw.decode("utf-8"))
    events = decoded["events"]
    assert len(events) == 1 and events[0]["best_bid"] == "0.50" and events[0]["best_ask"] == "0.52"


def test_record_capture_batch_atomicity_shared_schema_scope_and_rollback(lake: LakeStore) -> None:
    t0 = datetime(2026, 12, 4, 15, 0, 0, tzinfo=UTC)
    t1 = datetime(2026, 12, 4, 15, 5, 0, tzinfo=UTC)
    payload_a = b'{"book":{"bids":[[0.45,100]]}}'
    payload_b = b'{"book":{"bids":[[0.46,200]]}}'

    with StreamSpool(lake) as spool:
        first = spool.record_capture_batch(
            cycle_id="cyc_batch_1",
            source_name="polymarket",
            endpoint_name="books",
            job_name="depth",
            request_url="https://clob.polymarket.com/books",
            request_key="books:tok_1",
            captured_at_utc=t0,
            http_status=200,
            not_modified=False,
            payload_bytes=payload_a,
            wire_bytes=len(payload_a),
            elapsed_ms=9.5,
            completeness_status="complete",
            item_count=1,
            schema_fingerprint="fp_books_v1",
            observation_id="obs_fixed_1",
            drift=DriftWriteRecord(
                previous_fingerprint=None,
                current_fingerprint="fp_books_v1",
                added_paths_json='["$.book.bids"]',
                removed_paths_json="[]",
                type_changes_json="{}",
            ),
            persist_endpoint_state=False,
            state_schema_fingerprint="fp_books_v1",
            state_schema_json='{"$.book.bids":["array"]}',
            schema_scope_key="books",
        )
        assert first.observation_id == "obs_fixed_1"
        assert first.blob_result is not None and first.blob_result.was_new is True
        assert first.drift_id is not None
        assert spool.read_blob_bytes(first.blob_result.payload_sha256) == payload_a
        assert spool.get_endpoint_state("polymarket", "books", "books:tok_1") is None

        shared_state = spool.get_endpoint_state("polymarket", "books", "books")
        assert shared_state is not None
        assert shared_state.last_schema_fingerprint == "fp_books_v1"
        assert shared_state.last_schema_json == '{"$.book.bids":["array"]}'
        assert shared_state.last_captured_at_utc == t0

        spool.upsert_endpoint_state(
            source_name="kalshi",
            endpoint_name="markets",
            request_key="markets:open:KXNFL",
            last_payload_sha256="sha_page0",
            etag='"etag-page0"',
            last_modified="Fri, 04 Dec 2026 15:00:00 GMT",
            last_schema_fingerprint="fp_m1",
            last_schema_json='{"$.markets":["array"]}',
            last_captured_at_utc=t0,
            last_cursor="cur_0",
        )
        page1 = spool.record_capture_batch(
            cycle_id="cyc_batch_2",
            source_name="kalshi",
            endpoint_name="markets",
            job_name="snapshot",
            request_url="https://api.elections.kalshi.com/trade-api/v2/markets?cursor=cur_0",
            request_key="markets:open:KXNFL:cursor:cur_0",
            captured_at_utc=t1,
            http_status=200,
            not_modified=False,
            payload_bytes=payload_a,
            wire_bytes=len(payload_a),
            elapsed_ms=5.0,
            completeness_status="complete",
            item_count=1,
            schema_fingerprint="fp_m2",
            etag='"etag-page1"',
            persist_endpoint_state=True,
            state_schema_fingerprint="fp_m2",
            state_schema_json='{"$.markets":["array"],"$.cursor":["string"]}',
            last_cursor="cur_1",
            schema_scope_key="markets:open:KXNFL",
        )
        assert page1.blob_result is not None and page1.blob_result.was_new is False
        page1_state = spool.get_endpoint_state("kalshi", "markets", "markets:open:KXNFL:cursor:cur_0")
        assert page1_state is not None
        assert page1_state.etag == '"etag-page1"'
        assert page1_state.last_cursor == "cur_1"
        assert page1_state.last_schema_json is None

        root_state = spool.get_endpoint_state("kalshi", "markets", "markets:open:KXNFL")
        assert root_state is not None
        assert root_state.etag == '"etag-page0"'
        assert root_state.last_cursor == "cur_0"
        assert root_state.last_payload_sha256 == "sha_page0"
        assert root_state.last_schema_fingerprint == "fp_m2"
        assert root_state.last_schema_json == '{"$.markets":["array"],"$.cursor":["string"]}'

        with pytest.raises(sqlite3.IntegrityError):
            spool.record_capture_batch(
                cycle_id="cyc_batch_fail",
                source_name="polymarket",
                endpoint_name="books",
                job_name="depth",
                request_url="https://clob.polymarket.com/books",
                request_key="books:tok_rollback",
                captured_at_utc=t1,
                http_status=200,
                not_modified=False,
                payload_bytes=payload_b,
                wire_bytes=len(payload_b),
                elapsed_ms=4.0,
                completeness_status="complete",
                item_count=1,
                observation_id="obs_fixed_1",
                drift=DriftWriteRecord(
                    previous_fingerprint="fp_books_v1",
                    current_fingerprint="fp_books_v2",
                    added_paths_json='["$.book.asks"]',
                    removed_paths_json="[]",
                    type_changes_json="{}",
                ),
                persist_endpoint_state=True,
                state_schema_fingerprint="fp_books_v2",
                state_schema_json='{"$.book.asks":["array"]}',
            )

        counts = _sqlite_row_counts(lake.markets_spool_db_path)
        assert counts["known_blobs"] == 1
        assert counts["spooled_observations"] == 2
        assert counts["spooled_drift"] == 1
        assert spool.get_endpoint_state("polymarket", "books", "books:tok_rollback") is None


def test_prune_ephemeral_endpoint_state_direct_and_during_compaction(lake: LakeStore) -> None:
    now = datetime(2026, 12, 6, 18, 0, 0, tzinfo=UTC)
    stale_ts = now - timedelta(hours=30)
    fresh_ts = now - timedelta(hours=6)

    with StreamSpool(lake) as spool:
        for src, ep, key, ts in (
            ("polymarket", "books", "books:tok_old", stale_ts),
            ("kalshi", "markets", "markets:open:KXNFL:cursor:old_cur", stale_ts),
            ("polymarket", "events", "events:offset:100", stale_ts),
            ("polymarket", "books", "books:tok_fresh", fresh_ts),
            ("polymarket", "books", "books", stale_ts),
            ("bovada", "coupon", "coupon", stale_ts),
        ):
            spool.upsert_endpoint_state(
                source_name=src,
                endpoint_name=ep,
                request_key=key,
                last_captured_at_utc=ts,
            )

        deleted = spool.prune_ephemeral_endpoint_state(now - timedelta(hours=24))
        assert deleted == 3
        assert spool.get_endpoint_state("polymarket", "books", "books:tok_old") is None
        assert spool.get_endpoint_state("kalshi", "markets", "markets:open:KXNFL:cursor:old_cur") is None
        assert spool.get_endpoint_state("polymarket", "events", "events:offset:100") is None
        assert spool.get_endpoint_state("polymarket", "books", "books:tok_fresh") is not None
        assert spool.get_endpoint_state("polymarket", "books", "books") is not None
        assert spool.get_endpoint_state("bovada", "coupon", "coupon") is not None

        spool.upsert_endpoint_state(
            source_name="polymarket",
            endpoint_name="books",
            request_key="books:tok_compact_prune",
            last_captured_at_utc=stale_ts,
        )

    compact_market_spool(lake, include_open_hour=False, now_utc=now)
    with StreamSpool(lake) as spool:
        assert spool.get_endpoint_state("polymarket", "books", "books:tok_compact_prune") is None
        assert spool.get_endpoint_state("bovada", "coupon", "coupon") is not None


def test_multithreaded_pooled_spool_writes_and_close(lake: LakeStore) -> None:
    ts = datetime(2026, 12, 4, 17, 0, 0, tzinfo=UTC)
    worker_count = 6
    writes_per_worker = 8

    spool = StreamSpool(lake)

    def _worker(worker_idx: int) -> list[str]:
        obs_ids: list[str] = []
        for item_idx in range(writes_per_worker):
            payload = json.dumps({"worker": worker_idx, "item": item_idx}).encode("utf-8")
            schema_fp = f"fp_mt_{worker_idx}_{item_idx}"
            schema_dict = {"$": ["object"], f"$.w_{worker_idx}_{item_idx}": ["number"]}
            result = spool.record_capture_batch(
                cycle_id=f"cyc_mt_{worker_idx}",
                source_name="kalshi",
                endpoint_name="markets",
                job_name="snapshot",
                request_url=f"https://api.elections.kalshi.com/trade-api/v2/markets/{worker_idx}/{item_idx}",
                request_key=f"markets:mt:{worker_idx}:{item_idx}",
                captured_at_utc=ts + timedelta(seconds=worker_idx * 10 + item_idx),
                http_status=200,
                not_modified=False,
                payload_bytes=payload,
                wire_bytes=len(payload),
                elapsed_ms=1.5,
                completeness_status="complete",
                item_count=1,
                schema_fingerprint=schema_fp,
                state_schema_fingerprint=schema_fp,
                state_schema_json=json.dumps(schema_dict, sort_keys=True, separators=(",", ":")),
                state_schema_parsed=schema_dict,
                schema_scope_key="markets",
            )
            spool.get_schema_baseline("kalshi", "markets", "markets")
            obs_ids.append(result.observation_id)
        return obs_ids

    with ThreadPoolExecutor(max_workers=worker_count) as executor:
        all_ids = [obs_id for batch_ids in executor.map(_worker, range(worker_count)) for obs_id in batch_ids]

    cached_fp, cached_json, cached_parsed = spool.get_schema_baseline("kalshi", "markets", "markets")
    db_state = spool.get_endpoint_state("kalshi", "markets", "markets")
    assert db_state is not None
    assert cached_fp == db_state.last_schema_fingerprint
    assert cached_json == db_state.last_schema_json
    assert cached_parsed == json.loads(db_state.last_schema_json or "{}")
    spool.close()
    assert len(set(all_ids)) == worker_count * writes_per_worker

    summary = spool.get_status_summary()
    spool.close()
    assert summary.uncompacted_observations == worker_count * writes_per_worker
    assert summary.total_known_blobs == worker_count * writes_per_worker
    assert not lake.markets_spool_blobs_dir.exists()


def test_load_upcoming_kickoffs_and_three_tier_classification(lake: LakeStore) -> None:
    now = datetime(2026, 12, 6, 16, 0, 0, tzinfo=UTC)
    assert load_upcoming_kickoffs(lake, lookahead_days=7, now_utc=now) == ()

    schedules_path = lake.clean_file_path("schedules", "games.parquet")
    schedules_path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {
            "game_id": ["2026_14_BUF_NE", "2026_14_KC_LAC", "2026_16_PHI_DAL"],
            "season": [2026, 2026, 2026],
            "week": [14, 14, 16],
            "home_score": [24, None, None],
            "gameday": ["2026-12-03", "2026-12-06", "2026-12-20"],
            "gametime": ["20:15", "13:00", "13:00"],
        }
    ).write_parquet(schedules_path)

    sched_windows = load_upcoming_kickoffs(lake, lookahead_days=7, now_utc=now)
    assert len(sched_windows) == 1
    assert sched_windows[0].game_id == "2026_14_KC_LAC"
    assert sched_windows[0].season == 2026
    assert sched_windows[0].week == 14
    assert sched_windows[0].kickoff_utc == datetime(2026, 12, 6, 18, 0, 0, tzinfo=UTC)

    lake.silver_nfl_dir.mkdir(parents=True, exist_ok=True)
    ko_live = now - timedelta(hours=2)
    ko_tier1 = now + timedelta(hours=3)
    ko_tier2 = now + timedelta(days=4)
    ko_far = now + timedelta(days=10)
    pl.DataFrame(
        {
            "game_id": ["g_done", "g_live", "g_t1", "g_t2", "g_far"],
            "season": [2026, 2026, 2026, 2026, 2026],
            "week": [14, 14, 14, 15, 16],
            "home_score": pl.Series([21, None, None, None, None], dtype=pl.Int64),
            "kickoff_utc": pl.Series(
                [now - timedelta(days=1), ko_live, ko_tier1, ko_tier2, ko_far],
                dtype=pl.Datetime("us", "UTC"),
            ),
        }
    ).write_parquet(lake.silver_nfl_dir / "game.parquet")

    silver_windows = load_upcoming_kickoffs(lake, lookahead_days=7, now_utc=now)
    assert [w.game_id for w in silver_windows] == ["g_live", "g_t1", "g_t2"]

    config = TieredCadenceConfig()
    assert classify_market_tier(None, now_utc=now, config=config) == "tier3"
    assert classify_market_tier(ko_live, now_utc=now, config=config) == "tier1"
    assert classify_market_tier(ko_tier1, now_utc=now, config=config) == "tier1"
    assert classify_market_tier(now + timedelta(hours=4), now_utc=now, config=config) == "tier1"
    assert classify_market_tier(ko_tier2, now_utc=now, config=config) == "tier2"
    assert classify_market_tier(now + timedelta(days=7), now_utc=now, config=config) == "tier2"
    assert classify_market_tier(ko_far, now_utc=now, config=config) == "tier3"
    assert classify_market_tier(now - timedelta(hours=5), now_utc=now, config=config) == "tier3"


def test_clv_anchor_tracker_single_fire_grace_window_and_stale_skip() -> None:
    kickoff_dt = datetime(2026, 12, 6, 18, 0, 0, tzinfo=UTC)
    kickoffs = (GameKickoffWindow(game_id="2026_14_KC_LAC", season=2026, week=14, kickoff_utc=kickoff_dt),)
    tracker = ClvAnchorTracker(offsets_minutes=(90, 30, 10, 2), grace_window_seconds=180.0)

    assert tracker.evaluate(kickoff_dt - timedelta(minutes=95), kickoffs) == ()

    fired_90 = tracker.evaluate(kickoff_dt - timedelta(minutes=88), kickoffs)
    assert len(fired_90) == 1
    assert fired_90[0].offset_minutes == 90
    assert fired_90[0].completeness_detail == "clv_anchor:T-90m"

    assert tracker.evaluate(kickoff_dt - timedelta(minutes=87), kickoffs) == ()

    assert tracker.evaluate(kickoff_dt - timedelta(minutes=25), kickoffs) == ()
    assert ("2026_14_KC_LAC", kickoff_dt, 30) in tracker.skipped_anchors

    fired_10 = tracker.evaluate(kickoff_dt - timedelta(minutes=9, seconds=30), kickoffs)
    assert [e.completeness_detail for e in fired_10] == ["clv_anchor:T-10m"]

    fired_2 = tracker.evaluate(kickoff_dt - timedelta(minutes=1), kickoffs)
    assert [e.completeness_detail for e in fired_2] == ["clv_anchor:T-2m"]
    assert ("2026_14_KC_LAC", kickoff_dt, 30) not in tracker.fired_anchors


def test_volatility_burst_tracker_probability_line_deltas_and_expiry() -> None:
    config = TieredCadenceConfig()
    mono = 1000.0
    tracker = VolatilityBurstTracker(config, clock=lambda: mono)

    assert not tracker.observe("bovada", "mkt_1", line_value=-3.5, implied_probability=0.515, now_monotonic=mono)
    assert not tracker.is_burst_active("bovada", now_monotonic=mono)
    assert tracker.effective_interval_seconds("bovada", 180.0, now_monotonic=mono) == 180.0

    mono += 30.0
    assert not tracker.observe("bovada", "mkt_1", line_value=-3.5, implied_probability=0.520, now_monotonic=mono)
    assert tracker.active_burst_count(now_monotonic=mono) == 0

    mono += 10.0
    assert tracker.observe("bovada", "mkt_1", line_value=-3.5, implied_probability=0.535, now_monotonic=mono)
    assert tracker.is_burst_active("bovada", now_monotonic=mono)
    assert tracker.active_burst_count(now_monotonic=mono) == 1
    assert tracker.effective_interval_seconds("bovada", 180.0, now_monotonic=mono) == 90.0

    assert not tracker.is_burst_active("bovada", now_monotonic=mono + 900.0)
    assert tracker.active_burst_count(now_monotonic=mono + 900.0) == 0
    assert tracker.effective_interval_seconds("bovada", 180.0, now_monotonic=mono + 900.0) == 180.0

    mono += 1000.0
    assert not tracker.observe("kalshi", "KXNFLGAME-1", line_value=44.5, implied_probability=0.50, now_monotonic=mono)
    assert tracker.observe("kalshi", "KXNFLGAME-1", line_value=45.0, implied_probability=0.50, now_monotonic=mono + 5.0)
    assert tracker.is_burst_active("kalshi", now_monotonic=mono + 10.0)

    assert not tracker.observe_probability_delta("polymarket", "tok_1", 0.010, now_monotonic=mono + 10.0)
    assert tracker.observe_probability_delta("polymarket", "tok_1", 0.015, now_monotonic=mono + 10.0)
    assert tracker.is_burst_active("polymarket", now_monotonic=mono + 20.0)
    assert tracker.active_burst_count(now_monotonic=mono + 20.0) == 2
