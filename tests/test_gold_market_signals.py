"""Offline tests for Gold Market Signals, pre-kickoff leakage guards, cross-source consensus, and CLI workflows."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import polars as pl
import pytest

from nfl_lake.bronze.streams.compact import compact_market_spool
from nfl_lake.bronze.streams.spool import StreamSpool
from nfl_lake.cli import main as cli_main
from nfl_lake.gold.market_signals import (
    GOLD_MARKET_SIGNAL_TABLE_NAMES,
    build_market_signals_tables,
    find_market_signals_damage,
    market_signals_needs_rebuild,
    verify_market_signals_tables,
)
from nfl_lake.platform.query import connect_lake
from nfl_lake.platform.store import CoreState, CoreTableRecord, LakeStore, compute_file_sha256, hash_silver_nfl_code
from nfl_lake.silver.markets import build_silver_markets_tables


def _seed_two_timestamp_lake(lake: LakeStore) -> None:
    lake.silver_nfl_dir.mkdir(parents=True, exist_ok=True)
    kickoff = datetime(2026, 12, 6, 18, 0, tzinfo=UTC)
    pl.DataFrame(
        {
            "game_id": ["2026_13_BUF_NE"],
            "season": [2026],
            "week": [13],
            "away_team": ["BUF"],
            "home_team": ["NE"],
            "away_score": pl.Series([None], dtype=pl.Int32),
            "home_score": pl.Series([None], dtype=pl.Int32),
            "kickoff_utc": [kickoff],
        }
    ).write_parquet(lake.silver_nfl_dir / "game.parquet")

    pl.DataFrame(
        {
            "gsis_id": ["00-0034857"],
            "full_name": ["Josh Allen"],
            "football_name": ["Josh"],
            "first_name": ["Josh"],
            "last_name": ["Allen"],
            "latest_team": ["BUF"],
            "last_season": [2026],
        }
    ).write_parquet(lake.silver_nfl_dir / "player.parquet")

    pl.DataFrame(
        {
            "season": [2026],
            "week": [13],
            "team": ["BUF"],
            "gsis_id": ["00-0034857"],
            "full_name": ["Josh Allen"],
        }
    ).write_parquet(lake.silver_nfl_dir / "player_week_availability.parquet")

    def _bovada_doc(allen_line: str, over_odds: str, under_odds: str, buf_ml: str, ne_ml: str) -> bytes:
        return json.dumps(
            [
                {
                    "events": [
                        {
                            "id": "bov_buf_ne",
                            "description": "Buffalo Bills @ New England Patriots",
                            "startTime": int(kickoff.timestamp() * 1000),
                            "competitors": [
                                {"name": "Buffalo Bills", "home": False},
                                {"name": "New England Patriots", "home": True},
                            ],
                            "displayGroups": [
                                {
                                    "description": "Game Lines",
                                    "markets": [
                                        {
                                            "id": "m_ml",
                                            "description": "Moneyline",
                                            "period": {"description": "Game"},
                                            "outcomes": [
                                                {
                                                    "id": "o_a",
                                                    "description": "Buffalo Bills",
                                                    "type": "A",
                                                    "status": "O",
                                                    "price": {"american": buf_ml},
                                                },
                                                {
                                                    "id": "o_h",
                                                    "description": "New England Patriots",
                                                    "type": "H",
                                                    "status": "O",
                                                    "price": {"american": ne_ml},
                                                },
                                            ],
                                        }
                                    ],
                                },
                                {
                                    "description": "Passing Yards",
                                    "markets": [
                                        {
                                            "id": "m_py",
                                            "description": "Total Passing Yards - Josh Allen (BUF)",
                                            "period": {"description": "Game"},
                                            "outcomes": [
                                                {
                                                    "id": "o_o",
                                                    "description": "Over",
                                                    "type": "O",
                                                    "status": "O",
                                                    "price": {"american": over_odds, "handicap": allen_line},
                                                },
                                                {
                                                    "id": "o_u",
                                                    "description": "Under",
                                                    "type": "U",
                                                    "status": "O",
                                                    "price": {"american": under_odds, "handicap": allen_line},
                                                },
                                            ],
                                        },
                                        {
                                            "id": "m_py_alt",
                                            "description": "Alternate Passing Yards - Josh Allen (BUF)",
                                            "period": {"description": "Game"},
                                            "outcomes": [
                                                {
                                                    "id": "o_275",
                                                    "description": "275+ Yards",
                                                    "type": "O",
                                                    "status": "O",
                                                    "price": {"american": "+140"},
                                                },
                                                {
                                                    "id": "o_300",
                                                    "description": "300+ Yards",
                                                    "type": "O",
                                                    "status": "O",
                                                    "price": {"american": "+220"},
                                                },
                                            ],
                                        },
                                    ],
                                },
                            ],
                        }
                    ]
                }
            ]
        ).encode("utf-8")

    spool = StreamSpool(lake)

    t1 = datetime(2026, 12, 5, 14, 0, tzinfo=UTC)
    t2 = datetime(2026, 12, 6, 17, 45, tzinfo=UTC)
    t_post = datetime(2026, 12, 6, 18, 30, tzinfo=UTC)

    for idx, (ts, line, o_odds, u_odds, buf_ml, ne_ml) in enumerate(
        [
            (t1, "245.5", "-110", "-110", "-350", "+280"),
            (t2, "252.5", "-125", "+100", "-400", "+320"),
            (t_post, "320.5", "-200", "+150", "-900", "+600"),
        ]
    ):
        raw = _bovada_doc(line, o_odds, u_odds, buf_ml, ne_ml)
        blob = spool.write_blob_if_new(raw, source_name="bovada", endpoint_name="coupon", first_seen_utc=ts)
        spool.record_observation(
            cycle_id=f"c_bov_{idx}",
            source_name="bovada",
            endpoint_name="coupon",
            job_name="snapshot",
            request_url="https://example.invalid/bovada",
            request_key=f"bov_{idx}",
            captured_at_utc=ts,
            http_status=200,
            not_modified=False,
            payload_sha256=blob.payload_sha256,
            previous_sha256=None,
            wire_bytes=len(raw),
            raw_byte_length=len(raw),
            elapsed_ms=5.0,
            completeness_status="complete",
            item_count=1,
        )

    kal_raw = json.dumps(
        {
            "markets": [
                {
                    "ticker": "KXNFLGAME-26DEC06BUFNE-BUF",
                    "event_ticker": "KXNFLGAME-26DEC06BUFNE",
                    "title": "Buffalo at New England Winner",
                    "yes_bid_dollars": "0.79",
                    "yes_ask_dollars": "0.81",
                    "volume_fp": "50000.0",
                    "status": "active",
                },
                {
                    "ticker": "KXNFLPASSYDS-26DEC06BUFNE-BUFJA17-253",
                    "event_ticker": "KXNFLPASSYDS-26DEC06BUFNE",
                    "title": "Josh Allen: 253+ Passing Yards",
                    "yes_bid_dollars": "0.38",
                    "yes_ask_dollars": "0.62",
                    "volume_fp": "12.0",
                    "status": "active",
                },
            ]
        }
    ).encode("utf-8")
    kal_blob = spool.write_blob_if_new(kal_raw, source_name="kalshi", endpoint_name="markets", first_seen_utc=t2)
    spool.record_observation(
        cycle_id="c_kal_1",
        source_name="kalshi",
        endpoint_name="markets",
        job_name="snapshot",
        request_url="https://example.invalid/kalshi",
        request_key="kal_1",
        captured_at_utc=t2,
        http_status=200,
        not_modified=False,
        payload_sha256=kal_blob.payload_sha256,
        previous_sha256=None,
        wire_bytes=len(kal_raw),
        raw_byte_length=len(kal_raw),
        elapsed_ms=5.0,
        completeness_status="complete",
        item_count=2,
    )

    poly_raw = json.dumps(
        [
            {
                "id": "poly_ev_1",
                "slug": "nfl-buf-ne-2026-12-06",
                "title": "Bills vs Patriots",
                "startTime": "2026-12-06T18:00:00Z",
                "markets": [
                    {
                        "conditionId": "0xml1",
                        "question": "Bills vs Patriots Moneyline",
                        "sportsMarketType": "moneyline",
                        "outcomes": '["Bills", "Patriots"]',
                        "outcomePrices": '["0.80", "0.20"]',
                        "clobTokenIds": '["tok_buf", "tok_ne"]',
                        "bestBid": 0.79,
                        "bestAsk": 0.81,
                        "volumeNum": 75000.0,
                        "closed": False,
                    }
                ],
            }
        ]
    ).encode("utf-8")
    poly_blob = spool.write_blob_if_new(poly_raw, source_name="polymarket", endpoint_name="events", first_seen_utc=t2)
    spool.record_observation(
        cycle_id="c_poly_1",
        source_name="polymarket",
        endpoint_name="events",
        job_name="snapshot",
        request_url="https://example.invalid/poly",
        request_key="poly_1",
        captured_at_utc=t2,
        http_status=200,
        not_modified=False,
        payload_sha256=poly_blob.payload_sha256,
        previous_sha256=None,
        wire_bytes=len(poly_raw),
        raw_byte_length=len(poly_raw),
        elapsed_ms=5.0,
        completeness_status="complete",
        item_count=1,
    )

    compact_market_spool(lake, include_open_hour=True, now_utc=datetime(2026, 12, 6, 19, 0, tzinfo=UTC))


def test_gold_market_signals_strict_pre_kickoff_steam_and_consensus(tmp_path: Path) -> None:
    lake = LakeStore(tmp_path)
    _seed_two_timestamp_lake(lake)

    build_silver_markets_tables(lake, dry_run=False)
    dry_summary = build_market_signals_tables(lake, dry_run=True)
    assert not dry_summary.published
    assert not (lake.gold_market_signals_dir / "market_slate_signals.parquet").exists()

    summary = build_market_signals_tables(lake, dry_run=False)
    assert summary.published
    assert not summary.check_report.errors
    assert find_market_signals_damage(lake) is None
    assert market_signals_needs_rebuild(lake) is None

    checked, errors = verify_market_signals_tables(lake, deep=True)
    assert checked == len(GOLD_MARKET_SIGNAL_TABLE_NAMES)
    assert not errors

    signals = pl.read_parquet(lake.gold_market_signals_dir / "market_slate_signals.parquet")
    kickoff = datetime(2026, 12, 6, 18, 0, tzinfo=UTC)
    assert signals.filter(pl.col("latest_captured_at_utc") >= kickoff).is_empty()

    allen = signals.filter(
        (pl.col("entity_scope") == "player")
        & (pl.col("gsis_id") == "00-0034857")
        & (pl.col("prop_stat") == "passing_yards")
    ).to_dicts()
    assert len(allen) == 1
    row = allen[0]
    assert row["bovada_opening_line_value"] == 245.5
    assert row["bovada_latest_line_value"] == 252.5
    assert row["bovada_line_steam_delta"] == 7.0
    assert row["bovada_probability_steam_delta"] > 0.0
    assert row["bovada_alternate_line_count"] == 2
    assert row["bovada_max_alternate_line_value"] == 299.5
    assert row["kalshi_latest_bid_ask_spread"] == pytest.approx(0.24, abs=1e-6)
    assert row["contributing_source_count"] == 1
    assert row["consensus_vig_free_probability"] == pytest.approx(row["bovada_latest_vig_free_probability"], abs=1e-9)

    buf_ml = signals.filter(
        (pl.col("entity_scope") == "team") & (pl.col("entity_key") == "BUF") & (pl.col("prop_stat") == "moneyline")
    ).to_dicts()
    assert len(buf_ml) == 1
    ml_row = buf_ml[0]
    assert ml_row["contributing_source_count"] == 3
    assert ml_row["kalshi_latest_probability"] == pytest.approx(0.80, abs=1e-6)
    assert ml_row["polymarket_latest_probability"] == pytest.approx(0.80, abs=1e-6)
    assert 0.75 < ml_row["consensus_vig_free_probability"] < 0.85

    first_sha = compute_file_sha256(lake.gold_market_signals_dir / "market_slate_signals.parquet")
    build_market_signals_tables(lake, dry_run=False)
    second_sha = compute_file_sha256(lake.gold_market_signals_dir / "market_slate_signals.parquet")
    assert first_sha == second_sha

    with connect_lake(lake.root_dir) as con:
        sig_count = con.execute("SELECT COUNT(*) FROM gold.market_slate_signals").fetchall()[0][0]
    assert sig_count == signals.height


def test_cli_silver_gold_markets_and_snapshot_roundtrip(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    lake = LakeStore(tmp_path)
    _seed_two_timestamp_lake(lake)
    monkeypatch.setenv("NFL_LAKE_ROOT", str(tmp_path))

    cli_main(["silver", "build", "markets", "--dry-run"])
    assert not (lake.silver_markets_dir / "market_quote.parquet").exists()

    cli_main(["silver", "build", "markets"])
    assert (lake.silver_markets_dir / "market_quote.parquet").is_file()

    cli_main(["gold", "build", "market-signals", "--dry-run"])
    assert not (lake.gold_market_signals_dir / "market_slate_signals.parquet").exists()

    cli_main(["gold", "build", "market-signals"])
    assert (lake.gold_market_signals_dir / "market_slate_signals.parquet").is_file()

    cli_main(["markets", "refresh", "--dry-run"])

    lake.save_ingest_manifest({})
    lake.save_core_state(
        CoreState(
            run_id="core_test_1",
            built_at="2026-12-03T12:00:00Z",
            clean_inputs={},
            tables={
                name: CoreTableRecord(
                    rows=1,
                    files={f"silver/nfl/{name}.parquet": compute_file_sha256(lake.silver_nfl_dir / f"{name}.parquet")},
                )
                for name in ("game", "player", "player_week_availability")
            },
            code_sha256=hash_silver_nfl_code(),
        )
    )
    snap = lake.create_snapshot(name="snap_m2", note="milestone2")
    assert snap.snapshot_id == "snap_m2"
    snap_verification = lake.verify_snapshot("snap_m2")
    assert not snap_verification.errors

    with connect_lake(lake.root_dir, snapshot="snap_m2") as con:
        snap_count = con.execute("SELECT COUNT(*) FROM gold.market_slate_signals").fetchall()[0][0]
    assert snap_count >= 3
