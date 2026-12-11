"""Tests for Bronze market SQLite WAL spool, Zstd blob dedupe, hourly Parquet compaction, and kickoff cadence."""

from __future__ import annotations

import hashlib
import json
import multiprocessing
import sqlite3
import threading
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
    compute_snapshot_interval_seconds,
    evaluate_due_jobs,
    find_nearest_upcoming_kickoff,
    is_backfill_due,
)
from nfl_lake.bronze.streams.compact import compact_market_spool
from nfl_lake.bronze.streams.config import CadenceConfig, load_streams_catalog, load_watchlist_catalog
from nfl_lake.bronze.streams.sources.base import StreamRunContext, record_cycle_and_watermark
from nfl_lake.bronze.streams.spool import StreamSpool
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

    zst_files = list(lake.markets_spool_blobs_dir.rglob("*.zst"))
    assert len(zst_files) == 2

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
    assert len(list(lake.markets_spool_blobs_dir.rglob("*.zst"))) == 2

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

    assert not spool.blob_file_path(closed_sha).exists()
    assert spool.blob_file_path(open_sha).is_file()

    dedupe_after_compact = spool.write_blob_if_new(
        closed_payload,
        source_name="polymarket",
        endpoint_name="events",
        first_seen_utc=open_hour_ts,
    )
    assert dedupe_after_compact.was_new is False
    assert not spool.blob_file_path(closed_sha).exists()

    # Verify Parquet schemas: Datetime('us', 'UTC') for all *_utc columns and Binary for payload_zstd.
    obs_parquet = next((lake.markets_dir / "observations").rglob("*.parquet"))
    obs_frame = pl.read_parquet(obs_parquet)
    assert obs_frame.schema["captured_at_utc"] == pl.Datetime("us", "UTC")

    blobs_parquet = next((lake.markets_dir / "blobs").rglob("*.parquet"))
    blobs_frame = pl.read_parquet(blobs_parquet)
    assert blobs_frame.schema["first_seen_utc"] == pl.Datetime("us", "UTC")
    assert blobs_frame.schema["payload_zstd"] == pl.Binary
    assert zstd.decompress(blobs_frame["payload_zstd"][0]) == closed_payload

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
    assert not spool.blob_file_path(open_sha).exists()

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
        for table_name in ("cycles", "backfill", "dlq", "drift"):
            empty_res = run_read_only_query(conn, f"SELECT count(*) FROM bronze_markets.{table_name}")
            assert empty_res.rows == ((0,),)
        blobs_res = run_read_only_query(conn, "SELECT payload_sha256 FROM bronze_markets.blobs")
        assert blobs_res.rows == ((hashlib.sha256(b"{}").hexdigest(),),)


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
            expected_rows = 2 if table_name in {"observations", "blobs"} else 0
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
        spool = StreamSpool(worker_lake)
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

    spool = StreamSpool(LakeStore(fresh_root))
    summary = spool.get_status_summary()
    assert summary.total_known_blobs == 1 + worker_count
    assert summary.uncompacted_blobs == 1 + worker_count
    assert len(list(spool.blobs_dir.rglob("*.zst"))) == 1 + worker_count
    assert _read_sqlite_journal_mode(spool.db_path) == "wal"


def test_stream_spool_reuses_persistent_connection_is_thread_safe_and_closes_cleanly(lake: LakeStore) -> None:
    open_count = 0
    close_count = 0
    count_lock = threading.Lock()

    class TrackingConnection(sqlite3.Connection):
        def close(self) -> None:
            nonlocal close_count
            with count_lock:
                close_count += 1
            super().close()

    def connect_tracker(db_path: Path) -> sqlite3.Connection:
        nonlocal open_count
        with count_lock:
            open_count += 1
        return sqlite3.connect(
            db_path,
            timeout=15.0,
            isolation_level=None,
            check_same_thread=False,
            factory=TrackingConnection,
        )

    t0 = datetime(2026, 12, 5, 14, 15, 0, tzinfo=UTC)
    with StreamSpool(lake, connect_fn=connect_tracker) as spool:
        spool.ensure_schema()
        spool.ensure_schema()
        first = spool.write_blob_if_new(b'{"a":1}', source_name="kalshi", endpoint_name="markets", first_seen_utc=t0)
        dup = spool.write_blob_if_new(b'{"a":1}', source_name="kalshi", endpoint_name="markets", first_seen_utc=t0)
        assert first.was_new is True
        assert dup.was_new is False
        assert spool.read_blob_bytes(first.payload_sha256) == b'{"a":1}'
        assert list(spool.blobs_dir.rglob("*.tmp")) == []

        spool.record_observation(
            cycle_id="cyc_reuse",
            source_name="kalshi",
            endpoint_name="markets",
            job_name="snapshot",
            request_url="https://api.elections.kalshi.com/trade-api/v2/markets",
            request_key="markets:open:KXNFL",
            captured_at_utc=t0,
            http_status=200,
            not_modified=False,
            payload_sha256=first.payload_sha256,
            previous_sha256=None,
            wire_bytes=7,
            raw_byte_length=7,
            elapsed_ms=1.5,
            completeness_status="complete",
            item_count=1,
        )
        spool.upsert_endpoint_state(
            source_name="kalshi",
            endpoint_name="markets",
            request_key="markets:open:KXNFL",
            last_payload_sha256=first.payload_sha256,
            last_captured_at_utc=t0,
            last_cursor="cur_1",
        )
        state = spool.get_endpoint_state("kalshi", "markets", "markets:open:KXNFL")
        assert state is not None and state.last_cursor == "cur_1"
        summary = spool.get_status_summary()
        assert summary.total_known_blobs == 1
        assert summary.uncompacted_observations == 1
        batch = spool.load_uncompacted_batch("2026-12-05T14", include_open_hour=True)
        assert len(batch.observations) == 1
        assert open_count == 1
        assert close_count == 0

    assert open_count == 1
    assert close_count == 1
    spool.close()
    assert close_count == 1
    lake.markets_spool_db_path.unlink()
    assert not lake.markets_spool_db_path.exists()

    threaded_lake = LakeStore(lake.root_dir / "threaded")
    thread_open_count = 0
    thread_close_count = 0

    class ThreadTrackingConnection(sqlite3.Connection):
        def close(self) -> None:
            nonlocal thread_close_count
            with count_lock:
                thread_close_count += 1
            super().close()

    def thread_connect(db_path: Path) -> sqlite3.Connection:
        nonlocal thread_open_count
        with count_lock:
            thread_open_count += 1
        return sqlite3.connect(
            db_path,
            timeout=15.0,
            isolation_level=None,
            check_same_thread=False,
            factory=ThreadTrackingConnection,
        )

    with StreamSpool(threaded_lake, connect_fn=thread_connect) as shared_spool:
        shared_spool.ensure_schema()

        def _worker(idx: int) -> str:
            payload = json.dumps({"worker": idx}).encode("utf-8")
            blob = shared_spool.write_blob_if_new(
                payload,
                source_name="kalshi",
                endpoint_name="candlesticks",
                first_seen_utc=t0,
            )
            req_key = f"candlesticks:KXNFLGAME:M-{idx}"
            shared_spool.record_observation(
                cycle_id=f"cyc_thr_{idx}",
                source_name="kalshi",
                endpoint_name="candlesticks",
                job_name="backfill",
                request_url=f"https://api.elections.kalshi.com/trade-api/v2/series/KXNFLGAME/markets/M-{idx}/candlesticks",
                request_key=req_key,
                captured_at_utc=t0,
                http_status=200,
                not_modified=False,
                payload_sha256=blob.payload_sha256,
                previous_sha256=None,
                wire_bytes=len(payload),
                raw_byte_length=len(payload),
                elapsed_ms=1.0,
                completeness_status="complete",
                item_count=1,
            )
            shared_spool.upsert_endpoint_state(
                source_name="kalshi",
                endpoint_name="candlesticks",
                request_key=req_key,
                last_payload_sha256=blob.payload_sha256,
                last_captured_at_utc=t0,
                last_cursor=str(idx),
            )
            loaded = shared_spool.get_endpoint_state("kalshi", "candlesticks", req_key)
            assert loaded is not None and loaded.last_cursor == str(idx)
            return blob.payload_sha256

        with ThreadPoolExecutor(max_workers=6) as executor:
            shas = list(executor.map(_worker, range(18)))

        assert len(set(shas)) == 18
        status = shared_spool.get_status_summary()
        assert status.total_known_blobs == 18
        assert status.uncompacted_observations == 18
        assert thread_open_count == 1
        assert thread_close_count == 0

    assert thread_close_count == 1
    threaded_lake.markets_spool_db_path.unlink()
