"""Offline tests for Gold Market Signals, pre-kickoff leakage guards, cross-source consensus, and CLI workflows."""

from __future__ import annotations

import ast
import contextlib
import os
import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path

import polars as pl
import pytest
import yaml
from conftest import spool_observation

from nfl_lake.bronze.streams.compact import compact_market_spool
from nfl_lake.bronze.streams.config import load_streams_catalog
from nfl_lake.bronze.streams.spool import StreamSpool
from nfl_lake.cli import main as cli_main
from nfl_lake.gold import market_signals
from nfl_lake.gold.market_signals.builder import (
    MARKET_SIGNALS_LAYER_SPEC,
    ConsensusSourcePolicy,
    hash_source_policy,
)
from nfl_lake.platform import layer, store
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
        layer.find_layer_damage(lake, MARKET_SIGNALS_LAYER_SPEC) is None
        and layer.layer_needs_rebuild(lake, MARKET_SIGNALS_LAYER_SPEC) is None
    )
    assert market_signals.verify_market_signals_tables(lake, deep=True) == (1, [])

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


@pytest.mark.slow
def test_cli_silver_gold_markets_and_snapshot_roundtrip(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    lake = store.LakeStore(tmp_path)
    _seed_two_timestamp_lake(lake)
    monkeypatch.setenv("NFL_LAKE_ROOT", str(tmp_path))

    cli_main(["silver", "build", "markets", "--dry-run"])
    assert not (lake.silver_markets_dir / "market_quote").exists()
    assert not (lake.silver_markets_dir / "market_quote.parquet").exists()
    cli_main(["silver", "build", "markets"])
    assert (lake.silver_markets_dir / "market_quote").is_dir()
    assert any((lake.silver_markets_dir / "market_quote").glob("quote_*.parquet"))
    assert not (lake.silver_markets_dir / "market_quote.parquet").exists()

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
    lake.save_layer_state(
        "core",
        store.CoreState(
            run_id="core_test_1",
            built_at="2026-12-03T12:00:00Z",
            clean_inputs={},
            tables=core_tables,
            code_sha256=store.hash_silver_nfl_code(),
        ),
    )
    assert store.create_snapshot(lake, name="snap_m2", note="milestone2").snapshot_id == "snap_m2"
    assert not store.verify_snapshot(lake, "snap_m2").errors
    assert market_signals.verify_market_signals_tables(
        store.snapshot_store(lake, "snap_m2"), deep=True, snapshot=True
    ) == (
        1,
        [],
    )
    with connect_lake(lake.root_dir, snapshot="snap_m2") as con:
        assert con.execute("SELECT COUNT(*) FROM gold.market_slate_signals").fetchall()[0][0] >= 3


def test_gold_spread_underdog_matches_kalshi_opponent_complement(tmp_path: Path) -> None:
    lake = store.LakeStore(tmp_path)
    seed_silver_nfl(lake, include_kc_la=False)
    spool = StreamSpool(lake)
    t_pre = datetime(2026, 12, 6, 17, 0, tzinfo=UTC)

    bov_payload = [
        {
            "events": [
                bovada_event(
                    "bov_buf_ne",
                    "Buffalo Bills @ New England Patriots",
                    BUF_NE_KICKOFF,
                    "Buffalo Bills",
                    "New England Patriots",
                    [
                        (
                            "Game Lines",
                            bovada_market(
                                "m_sp",
                                "Point Spread",
                                [
                                    ("o_sa", "Buffalo Bills", "-110", "A", "-8.5"),
                                    ("o_sh", "New England Patriots", "-110", "H", "8.5"),
                                ],
                            ),
                        )
                    ],
                )
            ]
        }
    ]
    kal_payload = {
        "markets": [
            kalshi_market(
                "KXNFLSPREAD-26DEC06BUFNE-BUF9",
                "Buffalo wins by over 8.5 points?",
                "0.51",
                "0.53",
                volume_fp="10000.0",
            ),
            kalshi_market(
                "KXNFLSPREAD-26DEC06BUFNE-NE3",
                "New England wins by over 2.5 points?",
                "0.18",
                "0.22",
                volume_fp="2000.0",
            ),
        ]
    }
    spool_observation(spool, "c_bov", "bovada", "coupon", bov_payload, t_pre)
    spool_observation(spool, "c_kal", "kalshi", "markets", kal_payload, t_pre, items=2)
    compact_market_spool(lake, include_open_hour=True, now_utc=t_pre + timedelta(minutes=10))

    assert build_silver_markets_tables(lake).published
    assert market_signals.build_market_signals_tables(lake).published

    signals = pl.read_parquet(lake.gold_market_signals_dir / "market_slate_signals.parquet")
    spreads = {
        r["entity_key"]: r
        for r in signals.filter((pl.col("entity_scope") == "team") & (pl.col("prop_stat") == "spread")).to_dicts()
    }
    assert spreads["BUF"]["bovada_latest_line_value"] == -8.5
    assert spreads["BUF"]["kalshi_latest_probability"] == pytest.approx(0.52, abs=1e-6)
    assert spreads["NE"]["bovada_latest_line_value"] == 8.5
    assert spreads["NE"]["kalshi_latest_probability"] == pytest.approx(0.48, abs=1e-6)
    assert spreads["NE"]["kalshi_latest_bid_ask_spread"] == pytest.approx(0.02, abs=1e-6)
    assert spreads["NE"]["contributing_source_count"] == 2

    post_cutoff_policies = (
        ConsensusSourcePolicy("bovada"),
        ConsensusSourcePolicy("kalshi", enabled_until_utc=datetime(2026, 12, 5, 0, 0, tzinfo=UTC)),
    )
    assert market_signals.build_market_signals_tables(lake, source_policies=post_cutoff_policies).published
    cutoff_signals = pl.read_parquet(lake.gold_market_signals_dir / "market_slate_signals.parquet")
    ne_after_cutoff = cutoff_signals.filter(
        (pl.col("entity_scope") == "team") & (pl.col("entity_key") == "NE") & (pl.col("prop_stat") == "spread")
    ).to_dicts()[0]
    assert ne_after_cutoff["contributing_source_count"] == 1


def test_cli_markets_refresh_exits_nonzero_when_source_skipped(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    lake = store.LakeStore(tmp_path)
    seed_silver_nfl(lake, include_kc_la=False)
    monkeypatch.setenv("NFL_LAKE_ROOT", str(lake.root_dir))

    with lake.acquire_lock("bovada"):
        with pytest.raises(SystemExit) as locked_exc:
            cli_main(["markets", "refresh", "--sources", "bovada"])
        assert locked_exc.value.code != 0

    streams_data = load_streams_catalog().model_dump(mode="json")
    streams_data["sources"]["bovada"]["enabled"] = False
    disabled_catalog = tmp_path / "streams_disabled.yml"
    disabled_catalog.write_text(yaml.safe_dump(streams_data), encoding="utf-8")
    with pytest.raises(SystemExit) as disabled_exc:
        cli_main(["markets", "refresh", "--sources", "bovada", "--streams-catalog", str(disabled_catalog)])
    assert disabled_exc.value.code != 0

    spool = StreamSpool(lake)
    spool.set_source_cooldown(
        "bovada",
        "coupon",
        datetime(2099, 1, 1, 0, 0, tzinfo=UTC),
        "403",
        datetime(2026, 12, 6, 12, 0, tzinfo=UTC),
    )
    with pytest.raises(SystemExit) as cooldown_exc:
        cli_main(["markets", "refresh", "--sources", "bovada"])
    assert cooldown_exc.value.code != 0


@pytest.mark.slow
def test_market_signals_detects_untracked_parquet_and_row_count_tampering(tmp_path: Path) -> None:
    lake = store.LakeStore(tmp_path)
    _seed_two_timestamp_lake(lake)
    assert build_silver_markets_tables(lake, dry_run=False).published
    assert market_signals.build_market_signals_tables(lake, dry_run=False).published
    assert layer.find_layer_damage(lake, MARKET_SIGNALS_LAYER_SPEC) is None
    assert layer.layer_needs_rebuild(lake, MARKET_SIGNALS_LAYER_SPEC) is None
    assert market_signals.verify_market_signals_tables(lake, deep=False) == (1, [])

    for rel_extra in (Path("extra.parquet"), Path("sub") / "extra.parquet"):
        extra = lake.gold_market_signals_dir / rel_extra
        extra.parent.mkdir(parents=True, exist_ok=True)
        pl.DataFrame({"probe": [1]}).write_parquet(extra)
        assert layer.find_layer_damage(lake, MARKET_SIGNALS_LAYER_SPEC) is not None
        assert layer.layer_needs_rebuild(lake, MARKET_SIGNALS_LAYER_SPEC) is not None
        checked, errors = market_signals.verify_market_signals_tables(lake, deep=False)
        assert checked == 1
        assert len(errors) == 1
        extra.unlink()
        if extra.parent != lake.gold_market_signals_dir:
            extra.parent.rmdir()

    sig_path = lake.gold_market_signals_dir / "market_slate_signals.parquet"
    sig_df = pl.read_parquet(sig_path)
    assert sig_df.height >= 2
    sig_df.head(sig_df.height - 1).write_parquet(sig_path)
    checked, errors = market_signals.verify_market_signals_tables(lake, deep=False)
    assert checked == 1
    assert len(errors) == 1


@pytest.mark.slow
def test_market_signals_tracks_only_market_quote_and_verifies_code_and_upstream_freshness(tmp_path: Path) -> None:
    lake = store.LakeStore(tmp_path)
    _seed_two_timestamp_lake(lake)
    assert build_silver_markets_tables(lake, dry_run=False).published
    assert market_signals.build_market_signals_tables(lake, dry_run=False).published

    state = lake.load_layer_state("market_signals")
    assert state is not None
    expected_quote_inputs = {
        lake.relative_posix_path(p) for p in sorted((lake.silver_markets_dir / "market_quote").glob("quote_*.parquet"))
    }
    assert expected_quote_inputs == {
        "silver/markets/market_quote/quote_2026-12-05.parquet",
        "silver/markets/market_quote/quote_2026-12-06.parquet",
    }
    assert set(state.markets_silver_inputs) == expected_quote_inputs
    assert layer.layer_needs_rebuild(lake, MARKET_SIGNALS_LAYER_SPEC) is None
    assert market_signals.verify_market_signals_tables(lake, deep=False) == (1, [])

    lake.save_layer_state("market_signals", state.model_copy(update={"code_sha256": "0" * 64}))
    checked_code, errors_code = market_signals.verify_market_signals_tables(lake, deep=False)
    assert checked_code == 1 and len(errors_code) == 1
    assert market_signals.verify_market_signals_tables(lake, deep=False, snapshot=True) == (1, [])
    lake.save_layer_state("market_signals", state)

    q_path = min((lake.silver_markets_dir / "market_quote").glob("quote_*.parquet"))
    pl.read_parquet(q_path).write_parquet(q_path, compression="uncompressed")
    assert layer.layer_needs_rebuild(lake, MARKET_SIGNALS_LAYER_SPEC) is not None
    checked_q, errors_q = market_signals.verify_market_signals_tables(lake, deep=False)
    assert checked_q == 1 and len(errors_q) == 1
    checked_q_snap, errors_q_snap = market_signals.verify_market_signals_tables(lake, deep=False, snapshot=True)
    assert checked_q_snap == 1 and len(errors_q_snap) == 1


@pytest.mark.slow
def test_status_reports_upstream_staleness_with_code_mismatch_for_market_layers(tmp_path: Path, run_cli) -> None:
    lake = store.LakeStore(tmp_path)
    _seed_two_timestamp_lake(lake)
    assert build_silver_markets_tables(lake, dry_run=False).published
    assert market_signals.build_market_signals_tables(lake, dry_run=False).published

    ms_state = lake.load_layer_state("markets_silver")
    assert ms_state is not None
    lake.save_layer_state("markets_silver", ms_state.model_copy(update={"code_sha256": "0" * 64}))
    obs_files = sorted((lake.markets_dir / "observations").rglob("*.parquet"))
    assert obs_files
    obs_target = obs_files[0]
    pl.read_parquet(obs_target).write_parquet(obs_target, compression="uncompressed")
    obs_rel = lake.relative_posix_path(obs_target)

    sig_state = lake.load_layer_state("market_signals")
    assert sig_state is not None
    lake.save_layer_state("market_signals", sig_state.model_copy(update={"code_sha256": "0" * 64}))
    q_path = min((lake.silver_markets_dir / "market_quote").glob("quote_*.parquet"))
    pl.read_parquet(q_path).write_parquet(q_path, compression="uncompressed")

    catalog_path = tmp_path / "datasets.yml"
    catalog_path.write_text(yaml.safe_dump({"default_repo": "example/repo", "datasets": {}}), encoding="utf-8")
    status = run_cli(lake.root_dir, "status", "--catalog", str(catalog_path))
    assert status.exit_code == 0

    mkt_lines = [line for line in status.stdout.splitlines() if line.startswith("silver/markets")]
    assert any("bronze/markets" in line and "input" in line and obs_rel in line for line in mkt_lines)
    assert any("--dry-run" in line for line in mkt_lines)

    sig_lines = [line for line in status.stdout.splitlines() if line.startswith("gold/market_signals")]
    assert any("silver/markets" in line and "input" in line and q_path.name in line for line in sig_lines)
    assert any("--dry-run" in line for line in sig_lines)


def test_gold_market_signals_scd2_boundary_staggered_sides_and_obs_count(tmp_path: Path) -> None:
    lake = store.LakeStore(tmp_path)
    seed_silver_nfl(lake, include_kc_la=False)
    spool = StreamSpool(lake)

    t1 = datetime(2026, 12, 5, 14, 0, tzinfo=UTC)
    t2 = datetime(2026, 12, 6, 16, 0, tzinfo=UTC)
    t3 = datetime(2026, 12, 6, 17, 0, tzinfo=UTC)
    t4 = datetime(2026, 12, 6, 17, 30, tzinfo=UTC)

    snaps = [
        (t1, "245.5", "-110", "-110", "-350", "+280"),
        (t2, "252.5", "-110", "-110", "-400", "+320"),
        (t3, "252.5", "-120", "-110", "-400", "+320"),
        (t4, "252.5", "-120", "-110", "-400", "+320"),
    ]
    for idx, (ts, *args) in enumerate(snaps):
        spool_observation(spool, f"c_bov_{idx}", "bovada", "coupon", _bovada_snapshot(*args), ts)
    compact_market_spool(lake, include_open_hour=True, now_utc=t4 + timedelta(minutes=15))

    assert build_silver_markets_tables(lake, dry_run=False).published
    assert market_signals.build_market_signals_tables(lake, dry_run=False).published

    signals = pl.read_parquet(lake.gold_market_signals_dir / "market_slate_signals.parquet")
    allen = signals.filter(
        (pl.col("entity_scope") == "player")
        & (pl.col("gsis_id") == "00-0034857")
        & (pl.col("prop_stat") == "passing_yards")
    ).to_dicts()
    assert len(allen) == 1
    row = allen[0]
    assert row["first_captured_at_utc"] == t1
    assert row["latest_captured_at_utc"] == t4
    assert row["bovada_opening_line_value"] == 245.5
    assert row["bovada_latest_line_value"] == 252.5
    assert row["bovada_line_steam_delta"] == 7.0
    assert row["bovada_latest_over_american_odds"] == -120
    assert row["bovada_latest_under_american_odds"] == -110
    assert row["observation_count"] == 16


def test_gold_market_signals_legacy_single_file_market_quote_fallback(tmp_path: Path) -> None:
    lake = store.LakeStore(tmp_path)
    lake.silver_markets_dir.mkdir(parents=True, exist_ok=True)
    t_open = datetime(2026, 12, 6, 14, 0, tzinfo=UTC)
    t_latest = datetime(2026, 12, 6, 17, 30, tzinfo=UTC)

    legacy_schema = {
        "source_name": pl.String,
        "source_event_id": pl.String,
        "source_market_id": pl.String,
        "selection_key": pl.String,
        "captured_at_utc": pl.Datetime("us", "UTC"),
        "game_id": pl.String,
        "season": pl.Int32,
        "week": pl.Int32,
        "kickoff_utc": pl.Datetime("us", "UTC"),
        "team": pl.String,
        "gsis_id": pl.String,
        "player_name": pl.String,
        "entity_match_state": pl.String,
        "market_type": pl.String,
        "prop_stat": pl.String,
        "game_period": pl.String,
        "is_alternate": pl.Boolean,
        "selection_side": pl.String,
        "line_value": pl.Float64,
        "american_odds": pl.Int32,
        "decimal_odds": pl.Float64,
        "implied_probability": pl.Float64,
        "vig_free_probability": pl.Float64,
        "bid_price": pl.Float64,
        "ask_price": pl.Float64,
        "bid_ask_spread": pl.Float64,
        "volume_usd": pl.Float64,
        "open_interest_contracts": pl.Float64,
        "is_pre_kickoff": pl.Boolean,
    }
    legacy_rows = [
        (
            "bovada",
            "ev_1",
            "m_py",
            "over:245.5",
            t_open,
            "2026_13_BUF_NE",
            2026,
            13,
            BUF_NE_KICKOFF,
            "BUF",
            "00-0034857",
            "Josh Allen",
            "matched",
            "player_prop",
            "passing_yards",
            "game",
            False,
            "over",
            245.5,
            -110,
            1.909091,
            0.52381,
            0.50,
            None,
            None,
            None,
            None,
            None,
            True,
        ),
        (
            "bovada",
            "ev_1",
            "m_py",
            "under:245.5",
            t_open,
            "2026_13_BUF_NE",
            2026,
            13,
            BUF_NE_KICKOFF,
            "BUF",
            "00-0034857",
            "Josh Allen",
            "matched",
            "player_prop",
            "passing_yards",
            "game",
            False,
            "under",
            245.5,
            -110,
            1.909091,
            0.52381,
            0.50,
            None,
            None,
            None,
            None,
            None,
            True,
        ),
        (
            "bovada",
            "ev_1",
            "m_py",
            "over:255.5",
            t_latest,
            "2026_13_BUF_NE",
            2026,
            13,
            BUF_NE_KICKOFF,
            "BUF",
            "00-0034857",
            "Josh Allen",
            "matched",
            "player_prop",
            "passing_yards",
            "game",
            False,
            "over",
            255.5,
            -120,
            1.833333,
            0.545455,
            0.52,
            None,
            None,
            None,
            None,
            None,
            True,
        ),
        (
            "bovada",
            "ev_1",
            "m_py",
            "under:255.5",
            t_latest,
            "2026_13_BUF_NE",
            2026,
            13,
            BUF_NE_KICKOFF,
            "BUF",
            "00-0034857",
            "Josh Allen",
            "matched",
            "player_prop",
            "passing_yards",
            "game",
            False,
            "under",
            255.5,
            100,
            2.0,
            0.50,
            0.48,
            None,
            None,
            None,
            None,
            None,
            True,
        ),
    ]
    legacy_path = lake.silver_markets_dir / "market_quote.parquet"
    pl.DataFrame(legacy_rows, schema=legacy_schema, orient="row").write_parquet(legacy_path)

    summary = market_signals.build_market_signals_tables(lake, dry_run=False)
    assert summary.published and not summary.check_report.errors
    assert market_signals.verify_market_signals_tables(lake, deep=True) == (1, [])
    state = lake.load_layer_state("market_signals")
    assert state is not None
    assert set(state.markets_silver_inputs) == {"silver/markets/market_quote.parquet"}

    signals = pl.read_parquet(lake.gold_market_signals_dir / "market_slate_signals.parquet")
    assert signals.height == 1
    row = signals.to_dicts()[0]
    assert row["first_captured_at_utc"] == t_open
    assert row["latest_captured_at_utc"] == t_latest
    assert row["observation_count"] == 4
    assert row["bovada_opening_line_value"] == 245.5
    assert row["bovada_latest_line_value"] == 255.5
    assert row["bovada_line_steam_delta"] == 10.0


@pytest.mark.slow
def test_gold_market_signals_stat_cache_and_deep_tamper_detection(tmp_path: Path) -> None:
    lake = store.LakeStore(tmp_path)
    _seed_two_timestamp_lake(lake)
    assert build_silver_markets_tables(lake, dry_run=False).published

    q_part = lake.silver_markets_dir / "market_quote" / "quote_2026-12-06.parquet"
    pl.read_parquet(q_part).write_parquet(q_part, compression="uncompressed")

    stat_cache = store.sha256_cache_path(lake.root_dir)
    stat_cache.unlink(missing_ok=True)
    assert market_signals.build_market_signals_tables(lake, dry_run=True).dry_run
    assert not stat_cache.exists()

    assert market_signals.build_market_signals_tables(lake, dry_run=False).published
    assert stat_cache.is_file()
    q_rel = lake.relative_posix_path(q_part)
    with contextlib.closing(sqlite3.connect(str(stat_cache), timeout=5.0)) as conn:
        cached_rows = conn.execute("SELECT rel_path, sha256 FROM sha256_cache WHERE rel_path = ?", (q_rel,)).fetchall()
    assert len(cached_rows) == 1

    stat_cache.unlink()
    assert market_signals.verify_market_signals_tables(lake, deep=False) == (1, [])
    assert not stat_cache.exists()

    assert market_signals.build_market_signals_tables(lake, dry_run=False).published
    assert stat_cache.is_file()

    orig_stat = q_part.stat()
    pl.read_parquet(q_part).with_columns(
        pl.when(pl.col("player_name") == "Josh Allen")
        .then(pl.lit("Josh Bllen"))
        .otherwise(pl.col("player_name"))
        .alias("player_name")
    ).write_parquet(q_part, compression="uncompressed")
    os.utime(q_part, ns=(orig_stat.st_atime_ns, orig_stat.st_mtime_ns))
    tampered_stat = q_part.stat()
    assert tampered_stat.st_size == orig_stat.st_size
    assert tampered_stat.st_mtime_ns == orig_stat.st_mtime_ns

    assert market_signals.verify_market_signals_tables(lake, deep=False) == (1, [])
    checked_deep, errors_deep = market_signals.verify_market_signals_tables(lake, deep=True)
    assert checked_deep == 1
    assert len(errors_deep) == 1 and q_rel in errors_deep[0]


@pytest.mark.slow
def test_gold_market_signals_partitioned_single_file_parity_and_refresh_dry_run(tmp_path: Path, run_cli) -> None:
    part_lake = store.LakeStore(tmp_path / "part")
    _seed_two_timestamp_lake(part_lake)
    assert build_silver_markets_tables(part_lake, dry_run=False).published
    assert len(sorted((part_lake.silver_markets_dir / "market_quote").glob("quote_*.parquet"))) == 2
    assert market_signals.build_market_signals_tables(part_lake, dry_run=False).published
    part_df = pl.read_parquet(part_lake.gold_market_signals_dir / "market_slate_signals.parquet")

    refresh_dry = run_cli(part_lake.root_dir, "markets", "refresh", "--dry-run")
    assert refresh_dry.exit_code == 0
    assert any("gold/market_signals" in line for line in refresh_dry.stdout.splitlines())

    single_lake = store.LakeStore(tmp_path / "single")
    single_lake.silver_markets_dir.mkdir(parents=True, exist_ok=True)
    quote_parts = sorted((part_lake.silver_markets_dir / "market_quote").glob("*.parquet"))
    pl.read_parquet(quote_parts).write_parquet(single_lake.silver_markets_dir / "market_quote.parquet")
    assert market_signals.build_market_signals_tables(single_lake, dry_run=False).published
    single_df = pl.read_parquet(single_lake.gold_market_signals_dir / "market_slate_signals.parquet")
    assert single_df.equals(part_df)


def test_gold_yes_only_td_props_and_paused_kalshi_consensus(tmp_path: Path) -> None:
    lake = store.LakeStore(tmp_path / "lake")
    seed_silver_nfl(lake, include_kc_la=False)
    spool = StreamSpool(lake)
    t_open = datetime(2026, 12, 6, 15, 0, tzinfo=UTC)
    t_latest = datetime(2026, 12, 6, 17, 0, tzinfo=UTC)

    for cid, ts, td_odds in (("c_td_1", t_open, "-110"), ("c_td_2", t_latest, "-120")):
        bov_td = [
            {
                "events": [
                    bovada_event(
                        "bov_buf_ne",
                        "Buffalo Bills @ New England Patriots",
                        BUF_NE_KICKOFF,
                        "Buffalo Bills",
                        "New England Patriots",
                        [
                            (
                                "Game Lines",
                                bovada_market(
                                    "m_ml",
                                    "Moneyline",
                                    [
                                        ("o_a", "Buffalo Bills", "-400", "A"),
                                        ("o_h", "New England Patriots", "+300", "H"),
                                    ],
                                ),
                            ),
                            (
                                "Touchdown Scorers",
                                bovada_market(
                                    "m_atd",
                                    "Anytime Touchdown Scorer",
                                    [("o_atd", "Josh Allen (BUF)", td_odds, "Y")],
                                ),
                            ),
                        ],
                    )
                ]
            }
        ]
        spool_observation(spool, cid, "bovada", "coupon", bov_td, ts, items=2)

    kal_payload = {
        "markets": [
            kalshi_market(
                "KXNFLGAME-26DEC06BUFNE-BUF",
                "Buffalo at New England Winner",
                "0.79",
                "0.81",
                volume_fp="5000.0",
            )
        ]
    }
    spool_observation(spool, "c_kal", "kalshi", "markets", kal_payload, t_latest, items=1)
    compact_market_spool(lake, include_open_hour=True, now_utc=t_latest + timedelta(minutes=10))
    assert build_silver_markets_tables(lake).published
    assert market_signals.build_market_signals_tables(lake).published

    signals = pl.read_parquet(lake.gold_market_signals_dir / "market_slate_signals.parquet")
    td_rows = signals.filter((pl.col("gsis_id") == "00-0034857") & (pl.col("prop_stat") == "anytime_td")).to_dicts()
    assert len(td_rows) == 1
    td = td_rows[0]
    assert td["bovada_opening_vig_free_probability"] is None
    assert td["bovada_latest_vig_free_probability"] is None
    assert td["bovada_probability_steam_delta"] is None
    assert td["bovada_opening_raw_implied_probability"] == pytest.approx(110.0 / 210.0, abs=1e-5)
    assert td["bovada_latest_raw_implied_probability"] == pytest.approx(120.0 / 220.0, abs=1e-5)
    assert td["consensus_vig_free_probability"] is None
    assert td["contributing_source_count"] == 0

    ml_active = signals.filter(
        (pl.col("entity_scope") == "team") & (pl.col("entity_key") == "BUF") & (pl.col("prop_stat") == "moneyline")
    ).to_dicts()[0]
    assert ml_active["kalshi_latest_probability"] == pytest.approx(0.80, abs=1e-6)
    assert ml_active["contributing_source_count"] == 2
    assert ml_active["consensus_vig_free_probability"] == pytest.approx(
        0.5 * (ml_active["bovada_latest_vig_free_probability"] + 0.80), abs=1e-9
    )

    paused_policies = (
        ConsensusSourcePolicy("bovada"),
        ConsensusSourcePolicy("kalshi", enabled_until_utc=datetime(2026, 12, 6, 16, 0, tzinfo=UTC)),
        ConsensusSourcePolicy("polymarket"),
    )
    assert market_signals.build_market_signals_tables(lake, source_policies=paused_policies).published
    signals_paused = pl.read_parquet(lake.gold_market_signals_dir / "market_slate_signals.parquet")
    ml_paused = signals_paused.filter(
        (pl.col("entity_scope") == "team") & (pl.col("entity_key") == "BUF") & (pl.col("prop_stat") == "moneyline")
    ).to_dicts()[0]
    assert ml_paused["contributing_source_count"] == 1
    assert ml_paused["consensus_vig_free_probability"] == pytest.approx(
        ml_paused["bovada_latest_vig_free_probability"], abs=1e-9
    )


def test_gold_polymarket_multiline_keeps_bovada_matching_line_despite_newer_alt_line(tmp_path: Path) -> None:
    lake = store.LakeStore(tmp_path)
    seed_silver_nfl(lake, include_kc_la=False)
    spool = StreamSpool(lake)

    t_bov = datetime(2026, 12, 6, 17, 30, tzinfo=UTC)
    t_poly_match = datetime(2026, 12, 6, 17, 20, tzinfo=UTC)
    t_poly_newer_other = datetime(2026, 12, 6, 17, 45, tzinfo=UTC)

    bov_payload = [
        {
            "events": [
                bovada_event(
                    "bov_buf_ne",
                    "Buffalo Bills @ New England Patriots",
                    BUF_NE_KICKOFF,
                    "Buffalo Bills",
                    "New England Patriots",
                    [
                        (
                            "Game Lines",
                            bovada_market(
                                "m_sp",
                                "Point Spread",
                                [
                                    ("o_sa", "Buffalo Bills", "-110", "A", "-8.5"),
                                    ("o_sh", "New England Patriots", "-110", "H", "8.5"),
                                ],
                            ),
                        )
                    ],
                )
            ]
        }
    ]
    poly_match = polymarket_event(
        "0xsp_85",
        "Spread: Bills (-8.5)",
        "spreads",
        '["0.54", "0.46"]',
        '["tok_85_a", "tok_85_h"]',
        0.53,
        0.55,
        8000.0,
        line=-8.5,
    )
    poly_other = polymarket_event(
        "0xsp_35",
        "Spread: Bills (-3.5)",
        "spreads",
        '["0.72", "0.28"]',
        '["tok_35_a", "tok_35_h"]',
        0.71,
        0.73,
        9000.0,
        line=-3.5,
    )
    spool_observation(spool, "c_bov", "bovada", "coupon", bov_payload, t_bov)
    spool_observation(spool, "c_poly_1", "polymarket", "events", poly_match, t_poly_match)
    spool_observation(spool, "c_poly_2", "polymarket", "events", poly_other, t_poly_newer_other)
    compact_market_spool(lake, include_open_hour=True, now_utc=t_poly_newer_other + timedelta(minutes=5))

    assert build_silver_markets_tables(lake).published
    assert market_signals.build_market_signals_tables(lake).published

    signals = pl.read_parquet(lake.gold_market_signals_dir / "market_slate_signals.parquet")
    buf_sp = signals.filter(
        (pl.col("entity_scope") == "team") & (pl.col("entity_key") == "BUF") & (pl.col("prop_stat") == "spread")
    ).to_dicts()[0]
    assert buf_sp["bovada_latest_line_value"] == -8.5
    assert buf_sp["polymarket_latest_probability"] == pytest.approx(0.54, abs=1e-6)
    assert buf_sp["polymarket_latest_bid_ask_spread"] == pytest.approx(0.02, abs=1e-6)
    assert buf_sp["contributing_source_count"] == 2
    assert buf_sp["consensus_vig_free_probability"] == pytest.approx(0.52, abs=1e-6)


def test_gold_date_scoped_lag_policy_state_digest_and_import_closure(tmp_path: Path) -> None:
    lake = store.LakeStore(tmp_path)
    seed_silver_nfl(lake, include_kc_la=False)
    spool = StreamSpool(lake)

    t_stale_kal = datetime(2026, 12, 4, 12, 0, tzinfo=UTC)
    t_fresh_bov = datetime(2026, 12, 6, 17, 30, tzinfo=UTC)
    bov_payload = _bovada_snapshot("245.5", "-110", "-110", "-400", "+320")
    kal_payload = {
        "markets": [
            kalshi_market(
                "KXNFLGAME-26DEC06BUFNE-BUF", "Buffalo at New England Winner", "0.79", "0.81", volume_fp="50000.0"
            )
        ]
    }
    spool_observation(spool, "c_kal_old", "kalshi", "markets", kal_payload, t_stale_kal)
    spool_observation(spool, "c_bov_new", "bovada", "coupon", bov_payload, t_fresh_bov)
    compact_market_spool(lake, include_open_hour=True, now_utc=t_fresh_bov + timedelta(minutes=10))

    assert build_silver_markets_tables(lake).published
    assert market_signals.build_market_signals_tables(lake).published

    signals = pl.read_parquet(lake.gold_market_signals_dir / "market_slate_signals.parquet")
    ml = signals.filter(
        (pl.col("entity_scope") == "team") & (pl.col("entity_key") == "BUF") & (pl.col("prop_stat") == "moneyline")
    ).to_dicts()[0]
    assert ml["kalshi_latest_probability"] == pytest.approx(0.80, abs=1e-6)
    assert ml["contributing_source_count"] == 1

    state = lake.load_layer_state("market_signals")
    assert state is not None
    assert state.source_policy_sha256 == hash_source_policy()
    assert len(state.source_policy_sha256) == 64

    lake.save_layer_state("market_signals", state.model_copy(update={"source_policy_sha256": "0" * 64}))
    assert layer.layer_needs_rebuild(lake, MARKET_SIGNALS_LAYER_SPEC) is not None
    assert len(market_signals.verify_market_signals_tables(lake, deep=False)[1]) == 1

    pkg_dir = Path(__file__).resolve().parents[1] / "nfl_lake"

    def _nfl_imports(path: Path) -> set[str]:
        found: set[str] = set()
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name.startswith("nfl_lake"):
                        found.add(alias.name)
            elif isinstance(node, ast.ImportFrom) and node.module and node.module.startswith("nfl_lake"):
                found.add(node.module)
                for alias in node.names:
                    cand = f"{node.module}.{alias.name}"
                    if (pkg_dir / (cand.removeprefix("nfl_lake.").replace(".", "/") + ".py")).is_file():
                        found.add(cand)
        return found

    seen: set[str] = set()
    stack = ["nfl_lake.gold.market_signals.builder"]
    while stack:
        mod = stack.pop()
        if mod in seen:
            continue
        seen.add(mod)
        rel = mod.removeprefix("nfl_lake.").replace(".", "/")
        mod_path = pkg_dir / f"{rel}.py"
        if not mod_path.is_file():
            mod_path = pkg_dir / rel / "__init__.py"
        if mod_path.is_file():
            for dep in _nfl_imports(mod_path):
                if dep not in seen:
                    stack.append(dep)

    assert not any(m.startswith("nfl_lake.bronze") for m in seen)
    covered = {
        ("nfl_lake." + p.relative_to(pkg_dir).with_suffix("").as_posix().replace("/", ".")).removesuffix(".__init__")
        for p in store.GOLD_MARKET_SIGNALS_CODE_PATHS()
    }
    direct = _nfl_imports(pkg_dir / "gold" / "market_signals" / "builder.py")
    shared_infra = {
        "nfl_lake.platform",
        "nfl_lake.platform.layer",
        "nfl_lake.platform.draftkings",
        "nfl_lake.silver.nfl.checks",
    }
    assert (direct - shared_infra) <= covered
    assert (seen - shared_infra) <= covered
