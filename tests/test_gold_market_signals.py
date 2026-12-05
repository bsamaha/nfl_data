"""Offline tests for Gold Market Signals, pre-kickoff leakage guards, cross-source consensus, and CLI workflows."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import polars as pl
import pytest
from conftest import spool_observation

from nfl_lake.bronze.streams.compact import compact_market_spool
from nfl_lake.bronze.streams.spool import StreamSpool
from nfl_lake.cli import main as cli_main
from nfl_lake.gold import market_signals
from nfl_lake.platform import store
from nfl_lake.platform.query import connect_lake
from nfl_lake.silver.markets import build_silver_markets_tables
from tests.test_silver_markets import (
    BUF_NE_KICKOFF,
    bovada_event,
    bovada_market,
    bovada_ou,
    kalshi_market,
    polymarket_event,
    seed_silver_nfl,
)


def _bovada_snapshot(line: str, over: str, under: str, buf_ml: str, ne_ml: str) -> list[dict]:
    items = [
        (
            "Game Lines",
            bovada_market(
                "m_ml",
                "Moneyline",
                [("o_a", "Buffalo Bills", buf_ml, "A"), ("o_h", "New England Patriots", ne_ml, "H")],
            ),
        ),
        ("Passing Yards", bovada_ou("m_py", "Total Passing Yards - Josh Allen (BUF)", line, over, under)),
        (
            "Passing Yards",
            bovada_market(
                "m_py_alt",
                "Alternate Passing Yards - Josh Allen (BUF)",
                [("o_275", "275+ Yards", "+140", "O"), ("o_300", "300+ Yards", "+220", "O")],
            ),
        ),
    ]
    return [
        {
            "events": [
                bovada_event(
                    "bov_buf_ne",
                    "Buffalo Bills @ New England Patriots",
                    BUF_NE_KICKOFF,
                    "Buffalo Bills",
                    "New England Patriots",
                    items,
                )
            ]
        }
    ]


def _seed_two_timestamp_lake(lake: store.LakeStore) -> None:
    seed_silver_nfl(lake, include_kc_la=False)
    spool = StreamSpool(lake)
    t1, t2, t_post = (
        datetime(2026, 12, 5, 14, 0, tzinfo=UTC),
        datetime(2026, 12, 6, 17, 45, tzinfo=UTC),
        datetime(2026, 12, 6, 18, 30, tzinfo=UTC),
    )
    snaps = [
        (t1, "245.5", "-110", "-110", "-350", "+280"),
        (t2, "252.5", "-125", "+100", "-400", "+320"),
        (t_post, "320.5", "-200", "+150", "-900", "+600"),
    ]
    for idx, (ts, *args) in enumerate(snaps):
        spool_observation(spool, f"c_bov_{idx}", "bovada", "coupon", _bovada_snapshot(*args), ts)

    kal_payload = {
        "markets": [
            kalshi_market(
                "KXNFLGAME-26DEC06BUFNE-BUF", "Buffalo at New England Winner", "0.79", "0.81", volume_fp="50000.0"
            ),
            kalshi_market(
                "KXNFLPASSYDS-26DEC06BUFNE-BUFJA17-253",
                "Josh Allen: 253+ Passing Yards",
                "0.38",
                "0.62",
                volume_fp="12.0",
            ),
        ]
    }
    poly_ev = polymarket_event(
        "0xml1",
        "Bills vs Patriots Moneyline",
        "moneyline",
        '["0.80", "0.20"]',
        '["tok_buf", "tok_ne"]',
        0.79,
        0.81,
        75000.0,
    )
    spool_observation(spool, "c_kal_1", "kalshi", "markets", kal_payload, t2, items=2)
    spool_observation(spool, "c_poly_1", "polymarket", "events", poly_ev, t2)
    compact_market_spool(lake, include_open_hour=True, now_utc=datetime(2026, 12, 6, 19, 0, tzinfo=UTC))


def test_gold_market_signals_strict_pre_kickoff_steam_and_consensus(tmp_path: Path) -> None:
    lake = store.LakeStore(tmp_path)
    _seed_two_timestamp_lake(lake)
    build_silver_markets_tables(lake, dry_run=False)

    sig_path = lake.gold_market_signals_dir / "market_slate_signals.parquet"
    assert not market_signals.build_market_signals_tables(lake, dry_run=True).published and not sig_path.exists()

    summary = market_signals.build_market_signals_tables(lake, dry_run=False)
    assert summary.published and not summary.check_report.errors
    assert (
        market_signals.find_market_signals_damage(lake) is None
        and market_signals.market_signals_needs_rebuild(lake) is None
    )
    assert market_signals.verify_market_signals_tables(lake, deep=True) == (
        len(market_signals.GOLD_MARKET_SIGNAL_TABLE_NAMES),
        [],
    )

    signals = pl.read_parquet(sig_path)
    assert signals.filter(pl.col("latest_captured_at_utc") >= BUF_NE_KICKOFF).is_empty()

    allen = signals.filter(
        (pl.col("entity_scope") == "player")
        & (pl.col("gsis_id") == "00-0034857")
        & (pl.col("prop_stat") == "passing_yards")
    ).to_dicts()
    assert len(allen) == 1
    row = allen[0]
    assert (row["bovada_opening_line_value"], row["bovada_latest_line_value"], row["bovada_line_steam_delta"]) == (
        245.5,
        252.5,
        7.0,
    )
    assert row["bovada_probability_steam_delta"] > 0.0
    assert (row["bovada_alternate_line_count"], row["bovada_max_alternate_line_value"]) == (2, 299.5)
    assert row["kalshi_latest_bid_ask_spread"] == pytest.approx(0.24, abs=1e-6)
    assert row["contributing_source_count"] == 1
    assert row["consensus_vig_free_probability"] == pytest.approx(row["bovada_latest_vig_free_probability"], abs=1e-9)

    buf_ml = signals.filter(
        (pl.col("entity_scope") == "team") & (pl.col("entity_key") == "BUF") & (pl.col("prop_stat") == "moneyline")
    ).to_dicts()
    assert len(buf_ml) == 1
    ml = buf_ml[0]
    assert ml["contributing_source_count"] == 3 and 0.75 < ml["consensus_vig_free_probability"] < 0.85
    assert ml["kalshi_latest_probability"] == pytest.approx(0.80, abs=1e-6)
    assert ml["polymarket_latest_probability"] == pytest.approx(0.80, abs=1e-6)

    first_sha = store.compute_file_sha256(sig_path)
    market_signals.build_market_signals_tables(lake, dry_run=False)
    assert store.compute_file_sha256(sig_path) == first_sha
    with connect_lake(lake.root_dir) as con:
        assert con.execute("SELECT COUNT(*) FROM gold.market_slate_signals").fetchall()[0][0] == signals.height


def test_cli_silver_gold_markets_and_snapshot_roundtrip(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    lake = store.LakeStore(tmp_path)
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
    core_tables = {
        n: store.CoreTableRecord(
            rows=1, files={f"silver/nfl/{n}.parquet": store.compute_file_sha256(lake.silver_nfl_dir / f"{n}.parquet")}
        )
        for n in ("game", "player", "player_week_availability")
    }
    lake.save_core_state(
        store.CoreState(
            run_id="core_test_1",
            built_at="2026-12-03T12:00:00Z",
            clean_inputs={},
            tables=core_tables,
            code_sha256=store.hash_silver_nfl_code(),
        )
    )
    assert lake.create_snapshot(name="snap_m2", note="milestone2").snapshot_id == "snap_m2"
    assert not lake.verify_snapshot("snap_m2").errors
    with connect_lake(lake.root_dir, snapshot="snap_m2") as con:
        assert con.execute("SELECT COUNT(*) FROM gold.market_slate_signals").fetchall()[0][0] >= 3
