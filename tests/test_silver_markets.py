"""Offline tests for Silver Markets entity resolution, source parsers, boxscore grading, and atomic publication."""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import shutil
import sqlite3
from collections import defaultdict
from compression import zstd
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from conftest import relative_checksums_under, spool_observation

from nfl_lake.bronze.streams.compact import BUNDLE_INDEX_SCHEMA, compact_market_spool
from nfl_lake.bronze.streams.spool import StreamSpool
from nfl_lake.gold.market_signals import build_market_signals_tables
from nfl_lake.gold.market_signals.builder import MARKET_SIGNALS_LAYER_SPEC
from nfl_lake.platform import layer, store
from nfl_lake.platform.query import connect_lake
from nfl_lake.silver import markets
from nfl_lake.silver.markets import entities, parsers
from nfl_lake.silver.markets.builder import SILVER_MARKETS_LAYER_SPEC

BUF_NE_KICKOFF = datetime(2026, 12, 6, 18, 0, tzinfo=UTC)
_KC_LA_KICKOFF = datetime(2026, 12, 4, 1, 15, tzinfo=UTC)


def _sidecar_path(lake: store.LakeStore) -> Path:
    return lake.root_dir / "_cache" / "silver_markets" / "poly_token_index.parquet"


def _sidecar_meta(lake: store.LakeStore) -> dict[str, Any]:
    meta = pl.read_parquet_metadata(_sidecar_path(lake))
    return {
        "build_mode": meta["build_mode"],
        "parsed_observation_files": int(meta["parsed_observation_files"]),
    }


def _write_extra_bundle(lake: store.LakeStore, dt_str: str, seen_ts: datetime, stem: str, payload: bytes) -> None:
    bundle_dir = lake.markets_dir / "bundles" / "source=kalshi" / f"dt={dt_str}"
    bundle_dir.mkdir(parents=True, exist_ok=True)
    comp = zstd.compress(payload)
    bundle_rel = f"bundles/source=kalshi/dt={dt_str}/bundle_{stem}.ldm.zst"
    (bundle_dir / f"bundle_{stem}.ldm.zst").write_bytes(comp)
    pl.DataFrame(
        [
            {
                "source_name": "kalshi",
                "endpoint_name": "markets",
                "request_key": f"extra:{stem}",
                "payload_sha256": hashlib.sha256(payload).hexdigest(),
                "raw_byte_length": len(payload),
                "first_seen_utc": seen_ts,
                "utc_hour": seen_ts.strftime("%Y-%m-%dT%H"),
                "bundle_rel_path": bundle_rel,
                "block_offset": 0,
                "block_length": len(comp),
                "item_offset": 0,
                "item_length": len(payload),
            }
        ],
        schema=BUNDLE_INDEX_SCHEMA,
    ).write_parquet(bundle_dir / f"index_{stem}.parquet")


def silver_market_table_files(lake: store.LakeStore, table_name: str) -> list[Path]:
    assert table_name == "market_quote"
    table_dir = lake.silver_markets_dir / table_name
    return sorted(table_dir.glob("quote_*.parquet")) if table_dir.is_dir() else []


def read_silver_market_table(lake: store.LakeStore, table_name: str) -> pl.DataFrame:
    files = silver_market_table_files(lake, table_name)
    assert files, table_name
    return pl.read_parquet(files)


def _can_hardlink(directory: Path) -> bool:
    probe_a, probe_b = directory / "_link_probe_a", directory / "_link_probe_b"
    probe_a.write_bytes(b"ok")
    try:
        os.link(probe_a, probe_b)
        return True
    except OSError:
        return False
    finally:
        probe_b.unlink(missing_ok=True)
        probe_a.unlink(missing_ok=True)


def seed_silver_nfl(lake: store.LakeStore, *, include_kc_la: bool = True) -> None:
    lake.silver_nfl_dir.mkdir(parents=True, exist_ok=True)
    games = [("2026_13_BUF_NE", 2026, 13, "BUF", "NE", None, None, BUF_NE_KICKOFF)]
    if include_kc_la:
        games.append(("2026_13_KC_LA", 2026, 13, "KC", "LA", 27, 24, _KC_LA_KICKOFF))
    g_schema = {
        "game_id": pl.String,
        "season": pl.Int32,
        "week": pl.Int32,
        "away_team": pl.String,
        "home_team": pl.String,
        "away_score": pl.Int32,
        "home_score": pl.Int32,
        "kickoff_utc": pl.Datetime("us", "UTC"),
    }
    pl.DataFrame(games, schema=g_schema, orient="row").write_parquet(lake.silver_nfl_dir / "game.parquet")

    players = [
        ("00-0034857", "Josh Allen", "Josh", "Joshua", "Allen", "BUF", 2026),
        ("00-0037809", "Chig Okonkwo", "Chigoziem", "Chigoziem", "Okonkwo", "NE", 2026),
        ("00-0041106", "C.J. Williams", "C.J.", "Christian", "Williams", "NE", 2026),
        ("00-0033873", "Patrick Mahomes", "Patrick", "Patrick", "Mahomes", "KC", 2026),
    ]
    if not include_kc_la:
        players = players[:1]
    p_cols = ["gsis_id", "full_name", "football_name", "first_name", "last_name", "latest_team", "last_season"]
    pl.DataFrame(players, schema=p_cols, orient="row").write_parquet(lake.silver_nfl_dir / "player.parquet")
    avail = [(2026, 13, p[5], p[0], p[1]) for p in players]
    a_cols = ["season", "week", "team", "gsis_id", "full_name"]
    pl.DataFrame(avail, schema=a_cols, orient="row").write_parquet(
        lake.silver_nfl_dir / "player_week_availability.parquet"
    )
    if include_kc_la:
        pg_cols = [
            "game_id",
            "gsis_id",
            "passing_yards",
            "passing_tds",
            "passing_interceptions",
            "rushing_yards",
            "receiving_yards",
            "receptions",
            "rushing_tds",
            "receiving_tds",
        ]
        pg = [("2026_13_KC_LA", "00-0033873", 285.0, 2.0, 1.0, 24.0, 0.0, 0.0, 0.0, 0.0)]
        pl.DataFrame(pg, schema=pg_cols, orient="row").write_parquet(lake.silver_nfl_dir / "player_game.parquet")


def bovada_market(mid: str, desc: str, specs: list[tuple[Any, ...]], period: str = "Game") -> dict:
    outs = []
    for oid, od, am, *rest in specs:
        otype, hc, dec = (*rest, None, None, None)[:3]
        price = {"american": am, **({"handicap": hc} if hc else {}), **({"decimal": dec} if dec else {})}
        outs.append({"id": oid, "description": od, "status": "O", "price": price, **({"type": otype} if otype else {})})
    return {"id": mid, "description": desc, "period": {"description": period}, "outcomes": outs}


def bovada_ou(mid: str, desc: str, hc: str, over: str, under: str) -> dict:
    return bovada_market(mid, desc, [(f"{mid}_o", "Over", over, "O", hc), (f"{mid}_u", "Under", under, "U", hc)])


def bovada_event(
    eid: str, desc: str, kickoff: datetime, away: str, home: str, items: list[tuple[str, dict]], link: str = ""
) -> dict:
    grouped: dict[str, list[dict]] = defaultdict(list)
    for g, m in items:
        grouped[g].append(m)
    return {
        "id": eid,
        "description": desc,
        "link": link,
        "startTime": int(kickoff.timestamp() * 1000),
        "competitors": [{"name": away, "home": False}, {"name": home, "home": True}],
        "displayGroups": [{"description": g, "markets": ms} for g, ms in grouped.items()],
    }


def kalshi_market(ticker: str, title: str, bid: str, ask: str, **extra: object) -> dict:
    return {
        "ticker": ticker,
        "event_ticker": ticker.rsplit("-", 1)[0],
        "title": title,
        "yes_bid_dollars": bid,
        "yes_ask_dollars": ask,
        "status": "active",
        **extra,
    }


def polymarket_event(
    cid: str, question: str, mtype: str, prices: str, tokens: str, bid: float, ask: float, vol: float, **extra: object
) -> list[dict]:
    mkt = {
        "conditionId": cid,
        "question": question,
        "sportsMarketType": mtype,
        "outcomes": '["Bills", "Patriots"]',
        "outcomePrices": prices,
        "clobTokenIds": tokens,
        "bestBid": bid,
        "bestAsk": ask,
        "volumeNum": vol,
        "closed": False,
        **extra,
    }
    return [
        {
            "id": "poly_ev_1",
            "slug": "nfl-buf-ne-2026-12-06",
            "title": "Bills vs Patriots",
            "startTime": "2026-12-06T18:00:00Z",
            "markets": [mkt],
        }
    ]


def _sample_bovada_payload() -> list[dict]:
    ou_specs = [
        ("Game Lines", "m_tot", "Total", "44.5", "-110", "-110"),
        ("Passing Yards", "m_allen_py", "Total Passing Yards - Josh Allen (BUF)", "245.5", "-115", "-115"),
        ("Passing Props", "m_allen_int", "Total Interceptions Thrown - Josh Allen (BUF)", "0.5", "EVEN", "-130"),
        ("Receiving Props", "m_chig_rec", "Total Receptions - Chigoziem Okonkwo (NE)", "3.5", "EVEN", "-130"),
    ]
    ml = [
        ("o_a", "Buffalo Bills", "-400", "A", None, "1.25"),
        ("o_h", "New England Patriots", "+320", "H", None, "4.20"),
    ]
    sp = [("o_sa", "Buffalo Bills", "-110", "A", "-8.5"), ("o_sh", "New England Patriots", "-110", "H", "8.5")]
    atd = [
        ("o_cj", "CJ Williams (NE)", "+450"),
        ("o_cj1h", "CJ Williams (NE) - 1H", "+800"),
        ("o_def", "Houston Texas Defense", "+600"),
        ("o_notd", "No Touchdown Scorer", "+5000"),
    ]
    buf_items = [
        ("Game Lines", bovada_market("m_ml", "Moneyline", ml)),
        ("Game Lines", bovada_market("m_sp", "Point Spread", sp)),
        *[(g, bovada_ou(mid, d, hc, o, u)) for g, mid, d, hc, o, u in ou_specs],
        (
            "Passing Yards",
            bovada_market(
                "m_1q", "Total Passing Yards - Josh Allen (BUF)", [("o_1q", "Over", "-110", "O", "55.5")], "1st Quarter"
            ),
        ),
        (
            "Passing Yards",
            bovada_market(
                "m_alt", "Alternate Passing Yards - Josh Allen (BUF)", [("o_300", "300+ Yards", "+210", "O")]
            ),
        ),
        ("TD Scorer Props", bovada_market("m_atd", "Anytime Touchdown Scorer", atd)),
        (
            "TD Scorer Props",
            bovada_market("m_2td", "Player to Score 2 or More Touchdowns", [("o_2td", "Josh Allen (BUF)", "+450")]),
        ),
    ]
    kc_items = [
        ("Passing Yards", bovada_ou("m_mahomes", "Total Passing Yards - Patrick Mahomes (KC)", "275.5", "-110", "-110"))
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
                    buf_items,
                    "/football/nfl/buffalo-bills-new-england-patriots",
                ),
                bovada_event(
                    "bov_kc_la",
                    "Kansas City Chiefs @ Los Angeles Rams",
                    _KC_LA_KICKOFF,
                    "Kansas City Chiefs",
                    "Los Angeles Rams",
                    kc_items,
                    "/football/nfl/kc-la",
                ),
            ]
        }
    ]


def test_odds_devig_and_entity_helpers(tmp_path: Path) -> None:
    assert [parsers.parse_american_odds(x) for x in ("EVEN", "-110", "+250", "bad", 50)] == [100, -110, 250, None, None]
    assert abs(parsers.american_to_decimal(100) - 2.0) < 1e-12 and abs(parsers.american_to_decimal(-200) - 1.5) < 1e-12
    p0, p1 = parsers.shin_devig_two_way(
        1.0 / parsers.american_to_decimal(-110), 1.0 / parsers.american_to_decimal(-110)
    )
    assert abs(p0 - 0.5) < 1e-9 and abs(p1 - 0.5) < 1e-9 and abs(p0 + p1 - 1.0) < 1e-12
    assert [entities.normalize_team_code(s) for s in ("JAC", "LAR", "Houston Texas")] == ["JAX", "LA", "HOU"]
    assert [entities.split_concatenated_teams(s) for s in ("KCLAR", "BUFNE", "TENJAC")] == [
        ("KC", "LA"),
        ("BUF", "NE"),
        ("TEN", "JAX"),
    ]
    assert entities.normalize_player_name("C.J. Williams Jr.") == entities.normalize_player_name("CJ Williams")

    lake = store.LakeStore(tmp_path)
    seed_silver_nfl(lake)
    resolver = entities.EntityResolver.from_silver_nfl_dir(lake.silver_nfl_dir)
    game = resolver.resolve_game("BUF", "NE", BUF_NE_KICKOFF)
    assert game is not None and game.game_id == "2026_13_BUF_NE"
    assert resolver.resolve_player("Chigoziem Okonkwo", team="NE", game=game)[:2] == ("00-0037809", "NE")
    assert resolver.resolve_player("CJ Williams", team="NE", game=game)[:2] == ("00-0041106", "NE")


def test_source_parsers_handle_quirks(tmp_path: Path) -> None:
    lake = store.LakeStore(tmp_path)
    seed_silver_nfl(lake)
    resolver = entities.EntityResolver.from_silver_nfl_dir(lake.silver_nfl_dir)
    ts = datetime(2026, 12, 5, 16, 0, tzinfo=UTC)

    q_rows = parsers.parse_bovada_coupon(_sample_bovada_payload(), captured_at_utc=ts, resolver=resolver)
    assert len(q_rows) >= 2 and all(row["game_id"] is not None for row in q_rows)
    int_over = [r for r in q_rows if r["prop_stat"] == "passing_interceptions" and r["selection_side"] == "over"]
    assert len(int_over) == 1 and int_over[0]["american_odds"] == 100 and int_over[0]["gsis_id"] == "00-0034857"
    assert int_over[0]["vig_free_probability"] is not None
    assert len([r for r in q_rows if r["gsis_id"] == "00-0037809"]) == 2
    assert len([r for r in q_rows if r["gsis_id"] == "00-0041106" and r["game_period"] == "first_half"]) == 1
    assert len([r for r in q_rows if r["prop_stat"] == "passing_yards" and r["game_period"] == "first_quarter"]) == 1
    assert len([r for r in q_rows if r["is_alternate"] and r["line_value"] == 299.5]) == 1
    assert len([r for r in q_rows if r["market_type"] == "team_prop" and r["team"] == "HOU"]) == 1
    assert len([r for r in q_rows if r["market_type"] == "game_prop"]) == 1

    kal_specs = [
        (
            "KXNFLGAME-26DEC06BUFNE-BUF",
            "Buffalo at New England Winner",
            "0.79",
            "0.81",
            {"volume_fp": "12500.0", "open_interest_fp": "4000.0"},
        ),
        ("KXNFL2QSPREAD-26DEC06BUFNE-BUF4", "Buffalo wins 2Q by over 3.5", "0.40", "0.44", {}),
        (
            "KXNFLGAME-26DEC03KCLAR-KC",
            "Kansas City at Los Angeles R Winner",
            "0.55",
            "0.57",
            {"status": "settled", "result": "yes", "updated_time": "2026-12-04T05:00:00Z"},
        ),
    ]
    k_q = parsers.parse_kalshi_markets(
        {"markets": [kalshi_market(t, ti, b, a, **ex) for t, ti, b, a, ex in kal_specs]},
        captured_at_utc=ts,
        resolver=resolver,
    )
    assert len(k_q) == 3
    assert [r["game_period"] for r in k_q if r["source_market_id"].startswith("KXNFL2QSPREAD")] == ["second_quarter"]
    sp_2q = next(r for r in k_q if r["source_market_id"].startswith("KXNFL2QSPREAD"))
    assert sp_2q["line_value"] == -3.5 and sp_2q["selection_side"] == "away" and sp_2q["team"] == "BUF"

    poly_ev = polymarket_event(
        "0xsp1",
        "Spread: Bills (-8.5)",
        "spreads",
        '["0.52", "0.48"]',
        '["tok_yes", "tok_no"]',
        0.51,
        0.53,
        5000.0,
        line=-8.5,
    )
    p_q, p_idx = parsers.parse_polymarket_events(poly_ev, captured_at_utc=ts, resolver=resolver)
    by_side = {r["selection_side"]: r for r in p_q}
    assert by_side["away"]["line_value"] == -8.5 and by_side["home"]["line_value"] == 8.5
    assert "tok_yes" in p_idx and "tok_no" in p_idx


def test_build_silver_markets_end_to_end_and_code_hash_isolation(tmp_path: Path) -> None:
    lake = store.LakeStore(tmp_path)
    seed_silver_nfl(lake)
    spool = StreamSpool(lake)
    ts_pre = datetime(2026, 12, 3, 20, 0, tzinfo=UTC)
    kal_mkts = {
        "markets": [
            kalshi_market(
                "KXNFLGAME-26DEC06BUFNE-BUF", "Buffalo at New England Winner", "0.80", "0.81", volume_fp="10000.0"
            )
        ]
    }

    spool_observation(spool, "c1", "bovada", "coupon", _sample_bovada_payload(), ts_pre, items=2)
    spool_observation(spool, "c2", "kalshi", "markets", kal_mkts, ts_pre)
    compact_market_spool(lake, include_open_hour=True, now_utc=datetime(2026, 12, 3, 21, 0, tzinfo=UTC))

    dry = markets.build_silver_markets_tables(lake, dry_run=True)
    assert not dry.published and dry.dry_run
    assert not (lake.silver_markets_dir / "market_quote").exists()
    assert not (lake.silver_markets_dir / "market_quote.parquet").exists()

    summary = markets.build_silver_markets_tables(lake, dry_run=False)
    assert summary.published and not summary.check_report.errors
    assert not (lake.silver_markets_dir / "market_quote.parquet").exists()
    assert (lake.silver_markets_dir / "market_quote" / "quote_2026-12-03.parquet").is_file()
    expected_file_count = len(silver_market_table_files(lake, "market_quote"))
    assert (
        layer.find_layer_damage(lake, SILVER_MARKETS_LAYER_SPEC) is None
        and layer.layer_needs_rebuild(lake, SILVER_MARKETS_LAYER_SPEC) is None
    )
    assert markets.verify_silver_markets_tables(lake, deep=True) == (expected_file_count, [])

    q_df = read_silver_market_table(lake, "market_quote")
    assert {"last_seen_at_utc", "observation_count"} <= set(q_df.columns)
    assert (q_df["last_seen_at_utc"] >= q_df["captured_at_utc"]).all()
    assert (q_df["observation_count"] >= 1).all()

    first_hashes = relative_checksums_under(lake.silver_markets_dir)
    q_part_path = lake.silver_markets_dir / "market_quote" / "quote_2026-12-03.parquet"
    q_stat_before = os.stat(q_part_path)
    markets.build_silver_markets_tables(lake, dry_run=False)
    assert relative_checksums_under(lake.silver_markets_dir) == first_hashes
    q_stat_after = os.stat(q_part_path)
    if _can_hardlink(tmp_path):
        assert q_stat_after.st_ino == q_stat_before.st_ino
    assert q_stat_after.st_mtime_ns == q_stat_before.st_mtime_ns

    with connect_lake(lake.root_dir) as con:
        assert con.execute("SELECT COUNT(*) FROM silver.market_quote").fetchall()[0][0] > 10

    assert len(store.hash_silver_markets_code()) == 64 and len(store.hash_gold_market_signals_code()) == 64
    assert all("bronze/streams" not in p.as_posix() for p in store.SILVER_MARKETS_CODE_PATHS())
    assert all("bronze/streams" not in p.as_posix() for p in store.GOLD_MARKET_SIGNALS_CODE_PATHS())


def test_kalshi_n_plus_tds_team_first_td_signed_spread_and_polymarket_td_empty_books(tmp_path: Path) -> None:
    lake = store.LakeStore(tmp_path)
    seed_silver_nfl(lake)
    resolver = entities.EntityResolver.from_silver_nfl_dir(lake.silver_nfl_dir)
    ts = datetime(2026, 12, 5, 16, 0, tzinfo=UTC)

    kal_specs = [
        ("KXNFLTD-26DEC06BUFNE-BUFJA17-1", "Josh Allen: 1+ touchdowns", "0.45", "0.49", {}),
        ("KXNFLTD-26DEC06BUFNE-BUFJA17-2", "Josh Allen: 2+ touchdowns", "0.14", "0.17", {}),
        ("KXNFLTD-26DEC06BUFNE-BUFJA17-3", "Josh Allen: 3+ touchdowns", "0.03", "0.05", {}),
        ("KXNFLTD-26DEC06BUFNE-BUFJA17-4", "Josh Allen: 4+ touchdowns", "0.01", "0.02", {}),
        ("KXNFLFIRSTTDTEAM-26DEC06BUFNE-BUF", "Buffalo scores first TD", "0.58", "0.62", {}),
        ("KXNFLFIRSTTD-26DEC06BUFNE-BUFJA17", "Josh Allen: 1st Touchdown", "0.11", "0.14", {}),
        ("KXNFLSPREAD-26DEC06BUFNE-BUF9", "Buffalo wins by over 8.5 points?", "0.49", "0.52", {}),
    ]
    k_q = parsers.parse_kalshi_markets(
        {"markets": [kalshi_market(t, ti, b, a, **ex) for t, ti, b, a, ex in kal_specs]},
        captured_at_utc=ts,
        resolver=resolver,
    )
    by_id = {r["source_market_id"]: r for r in k_q}
    assert (
        by_id["KXNFLTD-26DEC06BUFNE-BUFJA17-1"]["prop_stat"],
        by_id["KXNFLTD-26DEC06BUFNE-BUFJA17-1"]["is_alternate"],
        by_id["KXNFLTD-26DEC06BUFNE-BUFJA17-1"]["line_value"],
    ) == ("anytime_td", False, 0.5)
    assert (
        by_id["KXNFLTD-26DEC06BUFNE-BUFJA17-2"]["prop_stat"],
        by_id["KXNFLTD-26DEC06BUFNE-BUFJA17-2"]["is_alternate"],
        by_id["KXNFLTD-26DEC06BUFNE-BUFJA17-2"]["line_value"],
    ) == ("two_plus_tds", True, 1.5)
    assert (
        by_id["KXNFLTD-26DEC06BUFNE-BUFJA17-3"]["prop_stat"],
        by_id["KXNFLTD-26DEC06BUFNE-BUFJA17-3"]["is_alternate"],
        by_id["KXNFLTD-26DEC06BUFNE-BUFJA17-3"]["line_value"],
    ) == ("three_plus_tds", True, 2.5)
    assert (
        by_id["KXNFLTD-26DEC06BUFNE-BUFJA17-4"]["prop_stat"],
        by_id["KXNFLTD-26DEC06BUFNE-BUFJA17-4"]["is_alternate"],
        by_id["KXNFLTD-26DEC06BUFNE-BUFJA17-4"]["line_value"],
    ) == ("four_plus_tds", True, 3.5)

    team_ftd = by_id["KXNFLFIRSTTDTEAM-26DEC06BUFNE-BUF"]
    assert team_ftd["market_type"] == "team_prop" and team_ftd["prop_stat"] == "first_td" and team_ftd["team"] == "BUF"
    player_ftd = by_id["KXNFLFIRSTTD-26DEC06BUFNE-BUFJA17"]
    assert player_ftd["market_type"] == "player_prop" and player_ftd["prop_stat"] == "first_td"

    k_spread = by_id["KXNFLSPREAD-26DEC06BUFNE-BUF9"]
    assert k_spread["market_type"] == "spread" and k_spread["line_value"] == -8.5
    assert k_spread["selection_side"] == "away" and k_spread["team"] == "BUF"

    poly_markets = [
        {
            "conditionId": "c_atd",
            "question": "Josh Allen: Anytime Touchdown",
            "groupItemTitle": "Josh Allen: Anytime Touchdown",
            "sportsMarketType": "anytime_touchdowns",
            "outcomes": '["Yes", "No"]',
            "outcomePrices": '["0.46", "0.54"]',
            "clobTokenIds": '["t_atd_y", "t_atd_n"]',
            "bestBid": 0.45,
            "bestAsk": 0.47,
            "volumeNum": 1200.0,
            "closed": False,
        },
        {
            "conditionId": "c_ftd",
            "question": "Will Josh Allen score the first touchdown?",
            "groupItemTitle": "Josh Allen",
            "sportsMarketType": "first_touchdowns",
            "outcomes": '["Yes", "No"]',
            "outcomePrices": '["0.12", "0.88"]',
            "clobTokenIds": '["t_ftd_y", "t_ftd_n"]',
            "bestBid": None,
            "bestAsk": 0.24,
            "volumeNum": None,
            "closed": False,
        },
        {
            "conditionId": "c_2td",
            "question": "Josh Allen: 2+ Touchdowns",
            "groupItemTitle": "Josh Allen: 2+ Touchdowns",
            "sportsMarketType": "two_plus_touchdowns",
            "outcomes": '["Yes", "No"]',
            "outcomePrices": '["0.15", "0.85"]',
            "clobTokenIds": '["t_2td_y", "t_2td_n"]',
            "bestBid": 0.14,
            "bestAsk": 0.16,
            "volumeNum": 300.0,
            "closed": False,
        },
        {
            "conditionId": "c_3td_empty",
            "question": "C.J. Williams: 3+ Touchdowns",
            "groupItemTitle": "C.J. Williams: 3+ Touchdowns",
            "sportsMarketType": "three_plus_touchdowns",
            "outcomes": '["Yes", "No"]',
            "outcomePrices": '["0.5", "0.5"]',
            "clobTokenIds": '["t_3td_y", "t_3td_n"]',
            "bestBid": None,
            "bestAsk": 1.0,
            "volumeNum": None,
            "closed": False,
        },
        {
            "conditionId": "c_empty_zero_bid",
            "question": "Chig Okonkwo: Anytime Touchdown",
            "groupItemTitle": "Chig Okonkwo: Anytime Touchdown",
            "sportsMarketType": "anytime_touchdowns",
            "outcomes": '["Yes", "No"]',
            "outcomePrices": '["0.5", "0.5"]',
            "clobTokenIds": '["t_e_y", "t_e_n"]',
            "bestBid": 0.0,
            "bestAsk": 1.0,
            "volumeNum": 0.0,
            "lastTradePrice": 0.0,
            "closed": False,
        },
    ]
    p_q, _ = parsers.parse_polymarket_events(
        [
            {
                "id": "poly_ev_td",
                "slug": "nfl-buf-ne-2026-12-06",
                "title": "Bills vs Patriots",
                "startTime": "2026-12-06T18:00:00Z",
                "markets": poly_markets,
            }
        ],
        captured_at_utc=ts,
        resolver=resolver,
    )
    p_yes = {r["source_market_id"]: r for r in p_q if r["selection_side"] == "yes"}
    assert p_yes["c_atd"]["prop_stat"] == "anytime_td" and p_yes["c_atd"]["gsis_id"] == "00-0034857"
    assert p_yes["c_atd"]["implied_probability"] == 0.46 and not p_yes["c_atd"]["is_alternate"]
    assert p_yes["c_ftd"]["prop_stat"] == "first_td" and p_yes["c_ftd"]["implied_probability"] == 0.12
    assert p_yes["c_2td"]["prop_stat"] == "two_plus_tds" and p_yes["c_2td"]["is_alternate"]
    assert p_yes["c_2td"]["line_value"] == 1.5
    assert p_yes["c_3td_empty"]["prop_stat"] == "three_plus_tds" and p_yes["c_3td_empty"]["is_alternate"]
    assert p_yes["c_3td_empty"]["line_value"] == 2.5
    for cid in ("c_3td_empty", "c_empty_zero_bid"):
        for row in [r for r in p_q if r["source_market_id"] == cid]:
            assert row["implied_probability"] is None
            assert row["vig_free_probability"] is None
            assert row["decimal_odds"] is None


@pytest.mark.slow
def test_incremental_silver_markets_matches_full_rebuild_and_auto_fallbacks(tmp_path: Path) -> None:
    inc_lake = store.LakeStore(tmp_path / "inc")
    full_lake = store.LakeStore(tmp_path / "full")
    seed_silver_nfl(inc_lake)
    seed_silver_nfl(full_lake)

    t1 = datetime(2026, 12, 3, 20, 15, tzinfo=UTC)
    t2 = datetime(2026, 12, 3, 21, 15, tzinfo=UTC)
    poly_ev = polymarket_event(
        "0xsp1",
        "Spread: Bills (-8.5)",
        "spreads",
        '["0.52", "0.48"]',
        '["tok_yes", "tok_no"]',
        0.51,
        0.53,
        5000.0,
        line=-8.5,
    )
    kal_mkts_1 = {
        "markets": [
            kalshi_market("KXNFLGAME-26DEC06BUFNE-BUF", "Buffalo at New England Winner", "0.78", "0.80"),
        ]
    }
    kal_mkts_2 = {
        "markets": [
            kalshi_market("KXNFLGAME-26DEC06BUFNE-BUF", "Buffalo at New England Winner", "0.80", "0.82"),
        ]
    }
    poly_ev_2 = polymarket_event(
        "0xsp1",
        "Spread: Bills (-8.5)",
        "spreads",
        '["0.53", "0.47"]',
        '["tok_yes", "tok_no"]',
        0.52,
        0.54,
        5100.0,
        line=-8.5,
    )
    bov_2 = [
        {
            "events": [
                bovada_event(
                    "bov_kc_la",
                    "Kansas City Chiefs @ Los Angeles Rams",
                    _KC_LA_KICKOFF,
                    "Kansas City Chiefs",
                    "Los Angeles Rams",
                    [
                        (
                            "Passing Yards",
                            bovada_ou(
                                "m_mahomes", "Total Passing Yards - Patrick Mahomes (KC)", "280.5", "-120", "+100"
                            ),
                        )
                    ],
                )
            ]
        }
    ]

    def _seed_hour1(lake: store.LakeStore) -> None:
        sp = StreamSpool(lake)
        spool_observation(sp, "c1", "bovada", "coupon", _sample_bovada_payload(), t1)
        spool_observation(sp, "c2", "kalshi", "markets", kal_mkts_1, t1)
        spool_observation(sp, "c3", "polymarket", "events", poly_ev, t1)
        compact_market_spool(lake, include_open_hour=True, now_utc=t1 + timedelta(minutes=30))

    def _seed_hour2(lake: store.LakeStore) -> None:
        sp = StreamSpool(lake)
        spool_observation(sp, "c4", "bovada", "coupon", bov_2, t2)
        spool_observation(sp, "c5", "kalshi", "markets", kal_mkts_2, t2)
        spool_observation(sp, "c6", "polymarket", "events", poly_ev_2, t2)
        compact_market_spool(lake, include_open_hour=True, now_utc=t2 + timedelta(minutes=30))

    _seed_hour1(inc_lake)
    assert markets.build_silver_markets_tables(inc_lake).published
    sidecar = _sidecar_path(inc_lake)
    assert sidecar.is_file()
    assert _sidecar_meta(inc_lake)["build_mode"] == "full"

    _seed_hour2(inc_lake)
    assert markets.build_silver_markets_tables(inc_lake).published
    inc_meta = _sidecar_meta(inc_lake)
    assert inc_meta["build_mode"] == "incremental"
    assert inc_meta["parsed_observation_files"] == 3

    _seed_hour1(full_lake)
    _seed_hour2(full_lake)
    assert markets.build_silver_markets_tables(full_lake).published

    inc_files = [pq.name for pq in silver_market_table_files(inc_lake, "market_quote")]
    full_files = [pq.name for pq in silver_market_table_files(full_lake, "market_quote")]
    assert inc_files == full_files
    assert read_silver_market_table(inc_lake, "market_quote").equals(
        read_silver_market_table(full_lake, "market_quote")
    )

    inc_lake.save_ingest_manifest({})
    core_tables = {
        n: store.CoreTableRecord(
            rows=1,
            files={f"silver/nfl/{n}.parquet": store.compute_file_sha256(inc_lake.silver_nfl_dir / f"{n}.parquet")},
        )
        for n in ("game", "player", "player_week_availability", "player_game")
    }
    inc_lake.save_layer_state(
        "core",
        store.CoreState(
            run_id="core_inc_test",
            built_at="2026-12-03T12:00:00Z",
            clean_inputs={},
            tables=core_tables,
            code_sha256=store.hash_silver_nfl_code(),
        ),
    )
    assert inc_lake.create_snapshot(name="snap_inc").snapshot_id == "snap_inc"
    assert not inc_lake.verify_snapshot("snap_inc").errors

    sidecar.unlink()
    assert markets.build_silver_markets_tables(inc_lake).published
    assert _sidecar_meta(inc_lake)["build_mode"] == "full"

    state = inc_lake.load_layer_state("markets_silver")
    assert state is not None
    inc_lake.save_layer_state("markets_silver", state.model_copy(update={"code_sha256": "0" * 64}))
    assert markets.build_silver_markets_tables(inc_lake).published
    assert _sidecar_meta(inc_lake)["build_mode"] == "full"


@pytest.mark.slow
def test_modified_bronze_blob_forces_full_rebuild_instead_of_stale_incremental(tmp_path: Path) -> None:
    lake = store.LakeStore(tmp_path)
    seed_silver_nfl(lake)
    t1 = datetime(2026, 12, 3, 20, 15, tzinfo=UTC)
    spool = StreamSpool(lake)
    spool_observation(
        spool,
        "c1",
        "kalshi",
        "markets",
        {"markets": [kalshi_market("KXNFLGAME-26DEC06BUFNE-BUF", "Buffalo at New England Winner", "0.60", "0.62")]},
        t1,
    )
    compact_market_spool(lake, include_open_hour=True, now_utc=t1 + timedelta(minutes=30))

    assert markets.build_silver_markets_tables(lake).published
    assert _sidecar_meta(lake)["build_mode"] == "full"
    q_before = read_silver_market_table(lake, "market_quote")
    assert q_before.get_column("bid_price").to_list() == [0.60]

    index_files = sorted((lake.markets_dir / "bundles").rglob("index_*.parquet"))
    assert len(index_files) == 1
    index_df = pl.read_parquet(index_files[0])
    bundle_path = lake.markets_dir / index_df["bundle_rel_path"][0]
    updated_payload = json.dumps(
        {"markets": [kalshi_market("KXNFLGAME-26DEC06BUFNE-BUF", "Buffalo at New England Winner", "0.72", "0.74")]}
    ).encode("utf-8")
    updated_block = zstd.compress(updated_payload)
    bundle_path.write_bytes(updated_block)
    index_df.with_columns(
        pl.lit(len(updated_payload), dtype=pl.Int64).alias("raw_byte_length"),
        pl.lit(0, dtype=pl.Int64).alias("block_offset"),
        pl.lit(len(updated_block), dtype=pl.Int64).alias("block_length"),
        pl.lit(0, dtype=pl.Int64).alias("item_offset"),
        pl.lit(len(updated_payload), dtype=pl.Int64).alias("item_length"),
    ).write_parquet(index_files[0])

    assert layer.layer_needs_rebuild(lake, SILVER_MARKETS_LAYER_SPEC) is not None
    assert markets.build_silver_markets_tables(lake).published
    assert _sidecar_meta(lake)["build_mode"] == "full"
    q_after = read_silver_market_table(lake, "market_quote")
    assert q_after.get_column("bid_price").to_list() == [0.72]


def test_kalshi_spread_wins_split_is_case_insensitive(tmp_path: Path) -> None:
    lake = store.LakeStore(tmp_path)
    seed_silver_nfl(lake)
    resolver = entities.EntityResolver.from_silver_nfl_dir(lake.silver_nfl_dir)
    ts = datetime(2026, 12, 5, 16, 0, tzinfo=UTC)
    quotes = parsers.parse_kalshi_markets(
        {
            "markets": [
                kalshi_market("KXNFLSPREAD-26DEC06BUFNE-4", "Buffalo Wins by over 3.5", "0.48", "0.52"),
                kalshi_market("KXNFLSPREAD-26DEC06BUFNE-7", "New England WINS by over 6.5", "0.30", "0.34"),
            ]
        },
        captured_at_utc=ts,
        resolver=resolver,
    )
    by_id = {row["source_market_id"]: row for row in quotes}
    assert (
        by_id["KXNFLSPREAD-26DEC06BUFNE-4"]["team"],
        by_id["KXNFLSPREAD-26DEC06BUFNE-4"]["selection_side"],
        by_id["KXNFLSPREAD-26DEC06BUFNE-4"]["line_value"],
    ) == ("BUF", "away", -3.5)
    assert (
        by_id["KXNFLSPREAD-26DEC06BUFNE-7"]["team"],
        by_id["KXNFLSPREAD-26DEC06BUFNE-7"]["selection_side"],
        by_id["KXNFLSPREAD-26DEC06BUFNE-7"]["line_value"],
    ) == ("NE", "home", -6.5)


def test_silver_markets_detects_untracked_parquet_and_row_count_tampering(tmp_path: Path) -> None:
    lake = store.LakeStore(tmp_path)
    seed_silver_nfl(lake)
    spool = StreamSpool(lake)
    t_pre = datetime(2026, 12, 3, 20, 0, tzinfo=UTC)
    spool_observation(spool, "c1", "bovada", "coupon", _sample_bovada_payload(), t_pre, items=2)
    compact_market_spool(lake, include_open_hour=True, now_utc=t_pre + timedelta(minutes=30))
    assert markets.build_silver_markets_tables(lake, dry_run=False).published
    expected_file_count = len(silver_market_table_files(lake, "market_quote"))

    for rel_extra in (
        Path("extra.parquet"),
        Path("sub") / "extra.parquet",
        Path("market_quote.parquet"),
        Path("market_quote") / "orphan.parquet",
    ):
        extra = lake.silver_markets_dir / rel_extra
        extra.parent.mkdir(parents=True, exist_ok=True)
        pl.DataFrame({"probe": [1]}).write_parquet(extra)
        assert layer.find_layer_damage(lake, SILVER_MARKETS_LAYER_SPEC) is not None
        assert layer.layer_needs_rebuild(lake, SILVER_MARKETS_LAYER_SPEC) is not None
        checked, errors = markets.verify_silver_markets_tables(lake, deep=False)
        assert checked == expected_file_count
        assert len(errors) >= 1
        extra.unlink()
        if extra.parent != lake.silver_markets_dir and extra.parent.name != "market_quote":
            extra.parent.rmdir()


def test_market_layers_handle_corrupt_state_json_and_after_recovery(tmp_path: Path) -> None:
    lake = store.LakeStore(tmp_path)
    seed_silver_nfl(lake)
    spool = StreamSpool(lake)
    t_pre = datetime(2026, 12, 3, 20, 0, tzinfo=UTC)
    spool_observation(spool, "c1", "bovada", "coupon", _sample_bovada_payload(), t_pre, items=2)
    compact_market_spool(lake, include_open_hour=True, now_utc=t_pre + timedelta(minutes=30))
    assert markets.build_silver_markets_tables(lake).published
    assert build_market_signals_tables(lake).published

    shutil.copytree(lake.silver_markets_dir, lake.silver_markets_backup_dir)
    q_path = silver_market_table_files(lake, "market_quote")[0]
    q_orig = q_path.read_bytes()
    q_path.unlink()
    assert layer.find_layer_damage(lake, SILVER_MARKETS_LAYER_SPEC) is not None
    assert layer.find_layer_damage(lake, SILVER_MARKETS_LAYER_SPEC, after_recovery=True) is None
    assert store.recover_interrupted_layer_publish(lake, "markets_silver") is not None
    assert q_path.read_bytes() == q_orig
    assert layer.find_layer_damage(lake, SILVER_MARKETS_LAYER_SPEC) is None

    shutil.copytree(lake.gold_market_signals_dir, lake.gold_market_signals_backup_dir)
    sig_path = lake.gold_market_signals_dir / "market_slate_signals.parquet"
    sig_orig = sig_path.read_bytes()
    sig_path.unlink()
    assert layer.find_layer_damage(lake, MARKET_SIGNALS_LAYER_SPEC) is not None
    assert layer.find_layer_damage(lake, MARKET_SIGNALS_LAYER_SPEC, after_recovery=True) is None
    assert store.recover_interrupted_layer_publish(lake, "market_signals") is not None
    assert sig_path.read_bytes() == sig_orig
    assert layer.find_layer_damage(lake, MARKET_SIGNALS_LAYER_SPEC) is None

    mkt_state_path = lake.manifest_dir / "markets_silver_state.json"
    mkt_state_orig = mkt_state_path.read_bytes()
    mkt_state_path.write_text("{broken", encoding="utf-8")
    assert layer.find_layer_damage(lake, SILVER_MARKETS_LAYER_SPEC) is not None
    mkt_state_path.write_bytes(mkt_state_orig)

    sig_state_path = lake.manifest_dir / "market_signals_state.json"
    sig_state_orig = sig_state_path.read_bytes()
    sig_state_path.write_text("{broken", encoding="utf-8")
    assert layer.find_layer_damage(lake, MARKET_SIGNALS_LAYER_SPEC) is not None
    sig_state_path.write_bytes(sig_state_orig)

    expected_file_count = len(silver_market_table_files(lake, "market_quote"))
    assert layer.find_layer_damage(lake, SILVER_MARKETS_LAYER_SPEC) is None
    assert markets.verify_silver_markets_tables(lake, deep=False) == (expected_file_count, [])

    q_df = pl.read_parquet(q_path)
    assert q_df.height >= 2
    q_df.head(q_df.height - 1).write_parquet(q_path)
    checked, errors = markets.verify_silver_markets_tables(lake, deep=False)
    assert checked == expected_file_count
    assert len(errors) >= 1

    (lake.manifest_dir / "markets_silver_state.json").unlink()
    nested = lake.silver_markets_dir / "nested" / "orphan.parquet"
    nested.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({"probe": [1]}).write_parquet(nested)
    for pq in sorted(lake.silver_markets_dir.rglob("*.parquet")):
        if pq != nested:
            pq.unlink()
    assert layer.find_layer_damage(lake, SILVER_MARKETS_LAYER_SPEC) is not None
    assert layer.layer_needs_rebuild(lake, SILVER_MARKETS_LAYER_SPEC) is not None
    checked_no_state, errors_no_state = markets.verify_silver_markets_tables(lake, deep=False)
    assert checked_no_state == 0 and len(errors_no_state) == 1
    assert markets.verify_silver_markets_tables(lake, deep=False, snapshot=True) == (0, [])


def test_bovada_to_score_prefix_and_last_td_parsing(tmp_path: Path) -> None:
    lake = store.LakeStore(tmp_path)
    seed_silver_nfl(lake)
    g_path = lake.silver_nfl_dir / "game.parquet"
    g_extra = pl.DataFrame(
        [("2026_13_IND_HOU", 2026, 13, "IND", "HOU", None, None, BUF_NE_KICKOFF)],
        schema=pl.read_parquet_schema(g_path),
        orient="row",
    )
    pl.concat([pl.read_parquet(g_path), g_extra], how="vertical").write_parquet(g_path)

    p_path = lake.silver_nfl_dir / "player.parquet"
    p_extra = pl.DataFrame(
        [
            ("00-0040049", "Josh Kelly", "Josh", "Josh", "Kelly", "HOU", 2026),
            ("00-0037292", "Andrew Ogletree", "Andrew", "Andrew", "Ogletree", "IND", 2026),
        ],
        schema=pl.read_parquet_schema(p_path),
        orient="row",
    )
    pl.concat([pl.read_parquet(p_path), p_extra], how="vertical").write_parquet(p_path)

    a_path = lake.silver_nfl_dir / "player_week_availability.parquet"
    a_extra = pl.DataFrame(
        [
            (2026, 13, "HOU", "00-0040049", "Josh Kelly"),
            (2026, 13, "IND", "00-0037292", "Andrew Ogletree"),
        ],
        schema=pl.read_parquet_schema(a_path),
        orient="row",
    )
    pl.concat([pl.read_parquet(a_path), a_extra], how="vertical").write_parquet(a_path)

    resolver = entities.EntityResolver.from_silver_nfl_dir(lake.silver_nfl_dir)
    ts = datetime(2026, 12, 5, 16, 0, tzinfo=UTC)
    payload = [
        {
            "events": [
                bovada_event(
                    "bov_ind_hou",
                    "Indianapolis Colts @ Houston Texans",
                    BUF_NE_KICKOFF,
                    "Indianapolis Colts",
                    "Houston Texans",
                    [
                        (
                            "TD Scorer Props",
                            bovada_market(
                                "m_atd",
                                "Anytime Touchdown Scorer",
                                [
                                    ("o_jk", "To Score Last Goal Josh Kelly", "+450"),
                                    ("o_do", "Drew Ogletree", "+380"),
                                    ("o_def", "Houston Texas Defense", "+650"),
                                    ("o_notd", "No Touchdown Scorer", "+4000"),
                                ],
                            ),
                        ),
                        (
                            "TD Scorer Props",
                            bovada_market(
                                "m_ftd_1h",
                                "First Touchdown Scorer - 1st Half",
                                [("o_ftd", "To Score First Touchdown Drew Ogletree (IND)", "+1200")],
                                period="First Half",
                            ),
                        ),
                        (
                            "TD Scorer Props",
                            bovada_market(
                                "m_ltd",
                                "Last Touchdown Scorer - 1H",
                                [("o_ltd", "To Score Anytime Goal Josh Kelly", "+900")],
                            ),
                        ),
                    ],
                )
            ]
        }
    ]
    quotes = parsers.parse_bovada_coupon(payload, captured_at_utc=ts, resolver=resolver)
    by_sel = {r["selection_key"]: r for r in quotes}
    assert by_sel["o_jk"]["market_type"] == "player_prop"
    assert by_sel["o_jk"]["prop_stat"] == "anytime_td"
    assert by_sel["o_jk"]["player_name"] == "Josh Kelly"
    assert by_sel["o_jk"]["gsis_id"] == "00-0040049"
    assert by_sel["o_jk"]["team"] == "HOU"
    assert by_sel["o_do"]["gsis_id"] == "00-0037292"
    assert by_sel["o_do"]["team"] == "IND"
    assert by_sel["o_def"]["market_type"] == "team_prop" and by_sel["o_def"]["team"] == "HOU"
    assert by_sel["o_notd"]["market_type"] == "game_prop" and by_sel["o_notd"]["player_name"] is None
    assert by_sel["o_ftd"]["prop_stat"] == "first_td"
    assert by_sel["o_ftd"]["game_period"] == "first_half"
    assert by_sel["o_ftd"]["gsis_id"] == "00-0037292"
    assert by_sel["o_ltd"]["prop_stat"] == "last_td"
    assert by_sel["o_ltd"]["game_period"] == "first_half"
    assert by_sel["o_ltd"]["gsis_id"] == "00-0040049"


def test_team_scoped_nickname_fallback_and_ambiguity_guards(tmp_path: Path) -> None:
    lake = store.LakeStore(tmp_path)
    lake.silver_nfl_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        [
            ("2026_13_IND_BUF", 2026, 13, "IND", "BUF", None, None, BUF_NE_KICKOFF),
            ("2026_13_NE_SEA", 2026, 13, "NE", "SEA", None, None, BUF_NE_KICKOFF),
            ("2026_13_BUF_NE", 2026, 13, "BUF", "NE", None, None, BUF_NE_KICKOFF),
        ],
        schema={
            "game_id": pl.String,
            "season": pl.Int32,
            "week": pl.Int32,
            "away_team": pl.String,
            "home_team": pl.String,
            "away_score": pl.Int32,
            "home_score": pl.Int32,
            "kickoff_utc": pl.Datetime("us", "UTC"),
        },
        orient="row",
    ).write_parquet(lake.silver_nfl_dir / "game.parquet")

    players = [
        ("00-0037292", "Andrew Ogletree", "Andrew", "Andrew", "Ogletree", "IND", 2026),
        ("00-0036900", "Gabriel Davis", "Gabriel", "Gabriel", "Davis", "BUF", 2026),
        ("00-0038123", "Kenneth Walker", "Kenneth", "Kenneth", "Walker", "SEA", 2026),
        ("00-0090001", "William Smith", "William", "William", "Smith", "NE", 2026),
        ("00-0090002", "Bill Smith", "Bill", "Bill", "Smith", "NE", 2026),
        ("00-0090003", "Michael Brown", "Michael", "Michael", "Brown", "BUF", 2026),
        ("00-0090004", "Michael Brown", "Michael", "Michael", "Brown", "NE", 2026),
    ]
    pl.DataFrame(
        players,
        schema=["gsis_id", "full_name", "football_name", "first_name", "last_name", "latest_team", "last_season"],
        orient="row",
    ).write_parquet(lake.silver_nfl_dir / "player.parquet")
    pl.DataFrame(
        [(2026, 13, p[5], p[0], p[1]) for p in players],
        schema=["season", "week", "team", "gsis_id", "full_name"],
        orient="row",
    ).write_parquet(lake.silver_nfl_dir / "player_week_availability.parquet")

    resolver = entities.EntityResolver.from_silver_nfl_dir(lake.silver_nfl_dir)
    ind_buf = resolver.resolve_game("IND", "BUF", BUF_NE_KICKOFF)
    ne_sea = resolver.resolve_game("NE", "SEA", BUF_NE_KICKOFF)
    buf_ne = resolver.resolve_game("BUF", "NE", BUF_NE_KICKOFF)
    assert ind_buf is not None and ne_sea is not None and buf_ne is not None

    assert resolver.resolve_player("Drew Ogletree", team="IND", game=ind_buf)[:2] == ("00-0037292", "IND")
    assert resolver.resolve_player("Drew Ogletree", game=ind_buf)[:2] == ("00-0037292", "IND")
    assert resolver.resolve_player("Gabe Davis", team="BUF", game=ind_buf)[:2] == ("00-0036900", "BUF")
    assert resolver.resolve_player("Ken Walker", team="SEA", game=ne_sea)[:2] == ("00-0038123", "SEA")
    assert resolver.resolve_player("Drew Ogletree") == (None, None, "unresolved")
    assert resolver.resolve_player("Will Smith", team="NE", game=buf_ne) == (None, "NE", "unresolved")
    assert resolver.resolve_player("Mike Brown", game=buf_ne) == (None, None, "unresolved")
    assert resolver.resolve_player("Mike Brown", team="BUF", game=buf_ne)[:2] == ("00-0090003", "BUF")


@pytest.mark.slow
def test_silver_markets_ignores_backfill_reuses_baseline_without_new_obs_and_verifies_freshness(
    tmp_path: Path,
) -> None:
    lake = store.LakeStore(tmp_path)
    seed_silver_nfl(lake)
    t_pre = datetime(2026, 12, 3, 20, 15, tzinfo=UTC)
    spool = StreamSpool(lake)
    spool_observation(spool, "c1", "bovada", "coupon", _sample_bovada_payload(), t_pre, items=2)
    compact_market_spool(lake, include_open_hour=True, now_utc=t_pre + timedelta(minutes=30))
    assert markets.build_silver_markets_tables(lake).published
    expected_file_count = len(silver_market_table_files(lake, "market_quote"))

    backfill_pq = lake.markets_dir / "backfill" / "source=polymarket" / "dt=2026-12-03" / "hr=20" / "part-00000.parquet"
    backfill_pq.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({"source_name": ["polymarket"], "value": [1]}).write_parquet(backfill_pq)
    assert layer.layer_needs_rebuild(lake, SILVER_MARKETS_LAYER_SPEC) is None
    assert markets.verify_silver_markets_tables(lake, deep=False) == (expected_file_count, [])
    state = lake.load_layer_state("markets_silver")
    assert state is not None
    assert all("/backfill/" not in rel for rel in state.bronze_market_inputs)

    _write_extra_bundle(lake, "2026-12-03", t_pre, "extra", b"{}")
    assert layer.layer_needs_rebuild(lake, SILVER_MARKETS_LAYER_SPEC) is not None
    assert len(markets.verify_silver_markets_tables(lake, deep=False)[1]) == 1

    assert markets.build_silver_markets_tables(lake).published
    sidecar = _sidecar_meta(lake)
    assert sidecar["build_mode"] == "incremental"
    assert sidecar["parsed_observation_files"] == 0
    assert markets.verify_silver_markets_tables(lake, deep=False) == (expected_file_count, [])

    state_after = lake.load_layer_state("markets_silver")
    assert state_after is not None
    lake.save_layer_state("markets_silver", state_after.model_copy(update={"code_sha256": "0" * 64}))
    checked_code, errors_code = markets.verify_silver_markets_tables(lake, deep=False)
    assert checked_code == expected_file_count and len(errors_code) == 1
    assert markets.verify_silver_markets_tables(lake, deep=False, snapshot=True) == (expected_file_count, [])
    lake.save_layer_state("markets_silver", state_after)

    g_path = lake.silver_nfl_dir / "game.parquet"
    pl.read_parquet(g_path).write_parquet(g_path, compression="uncompressed")
    checked_nfl, errors_nfl = markets.verify_silver_markets_tables(lake, deep=False)
    assert checked_nfl == expected_file_count and len(errors_nfl) == 1


@pytest.mark.slow
def test_scd2_associativity_multi_day_and_out_of_order(tmp_path: Path) -> None:
    inc_lake = store.LakeStore(tmp_path / "inc")
    full_lake = store.LakeStore(tmp_path / "full")
    seed_silver_nfl(inc_lake)
    seed_silver_nfl(full_lake)

    d1_h1 = datetime(2026, 12, 3, 22, 10, tzinfo=UTC)
    d1_h2 = datetime(2026, 12, 3, 23, 15, tzinfo=UTC)
    d1_late_backfill = datetime(2026, 12, 3, 22, 35, tzinfo=UTC)
    d2_h1 = datetime(2026, 12, 4, 0, 15, tzinfo=UTC)
    d2_h2 = datetime(2026, 12, 4, 1, 15, tzinfo=UTC)

    def _kal_payload(bid: str, ask: str, vol: str, oi: str) -> dict[str, Any]:
        return {
            "markets": [
                kalshi_market(
                    "KXNFLGAME-26DEC06BUFNE-BUF",
                    "Buffalo at New England Winner",
                    bid,
                    ask,
                    volume_fp=vol,
                    open_interest_fp=oi,
                )
            ]
        }

    def _compact_at(lake: store.LakeStore, ts: datetime) -> None:
        compact_market_spool(lake, include_open_hour=True, now_utc=ts + timedelta(minutes=10))

    for lk in (inc_lake, full_lake):
        sp = StreamSpool(lk)
        spool_observation(sp, "c_d1_1", "kalshi", "markets", _kal_payload("0.78", "0.80", "1000.0", "200.0"), d1_h1)
        _compact_at(lk, d1_h1)

    assert markets.build_silver_markets_tables(inc_lake).published

    for lk in (inc_lake, full_lake):
        sp = StreamSpool(lk)
        spool_observation(sp, "c_d1_2", "kalshi", "markets", _kal_payload("0.78", "0.80", "1500.0", "250.0"), d1_h2)
        _compact_at(lk, d1_h2)
    assert markets.build_silver_markets_tables(inc_lake).published

    for lk in (inc_lake, full_lake):
        sp = StreamSpool(lk)
        spool_observation(
            sp, "c_d1_ooo", "kalshi", "markets", _kal_payload("0.78", "0.80", "1250.0", "225.0"), d1_late_backfill
        )
        spool_observation(sp, "c_d2_1", "kalshi", "markets", _kal_payload("0.78", "0.80", "1600.0", "260.0"), d2_h1)
        _compact_at(lk, d2_h1)
    assert markets.build_silver_markets_tables(inc_lake).published

    for lk in (inc_lake, full_lake):
        sp = StreamSpool(lk)
        spool_observation(sp, "c_d2_2", "kalshi", "markets", _kal_payload("0.81", "0.83", "2100.0", "310.0"), d2_h2)
        _compact_at(lk, d2_h2)

    assert markets.build_silver_markets_tables(inc_lake).published
    sidecar = _sidecar_meta(inc_lake)
    assert sidecar["build_mode"] == "incremental"
    assert (inc_lake.silver_markets_dir / "market_quote" / "quote_2026-12-04.parquet").is_file()

    _write_extra_bundle(inc_lake, "2026-12-04", d2_h2, "extra", b"{}")
    _write_extra_bundle(full_lake, "2026-12-04", d2_h2, "extra", b"{}")
    assert markets.build_silver_markets_tables(inc_lake).published
    sidecar_blob = _sidecar_meta(inc_lake)
    assert sidecar_blob["build_mode"] == "incremental"
    assert sidecar_blob["parsed_observation_files"] == 0

    assert markets.build_silver_markets_tables(full_lake).published
    inc_files = [pq.name for pq in silver_market_table_files(inc_lake, "market_quote")]
    full_files = [pq.name for pq in silver_market_table_files(full_lake, "market_quote")]
    assert inc_files == full_files
    assert read_silver_market_table(inc_lake, "market_quote").equals(
        read_silver_market_table(full_lake, "market_quote")
    )

    q_rows = read_silver_market_table(inc_lake, "market_quote").sort("captured_at_utc").to_dicts()
    assert len(q_rows) == 3
    assert q_rows[0]["captured_at_utc"] == d1_h1
    assert q_rows[0]["last_seen_at_utc"] == d1_h2
    assert q_rows[0]["observation_count"] == 3
    assert q_rows[0]["volume_usd"] == 1500.0
    assert q_rows[0]["open_interest_contracts"] == 250.0
    assert q_rows[1]["captured_at_utc"] == d2_h1
    assert q_rows[1]["last_seen_at_utc"] == d2_h1
    assert q_rows[1]["observation_count"] == 1
    assert q_rows[2]["captured_at_utc"] == d2_h2
    assert q_rows[2]["last_seen_at_utc"] == d2_h2
    assert q_rows[2]["observation_count"] == 1


@pytest.mark.slow
def test_scd2_pre_kickoff_boundary_split_and_tamper_checks(tmp_path: Path) -> None:
    lake = store.LakeStore(tmp_path)
    seed_silver_nfl(lake, include_kc_la=False)
    spool = StreamSpool(lake)

    pre_1 = datetime(2026, 12, 6, 17, 30, tzinfo=UTC)
    pre_2 = datetime(2026, 12, 6, 17, 50, tzinfo=UTC)
    post_1 = datetime(2026, 12, 6, 18, 10, tzinfo=UTC)
    post_2 = datetime(2026, 12, 6, 18, 30, tzinfo=UTC)
    kal_same = {
        "markets": [
            kalshi_market(
                "KXNFLGAME-26DEC06BUFNE-BUF", "Buffalo at New England Winner", "0.78", "0.80", volume_fp="3000.0"
            )
        ]
    }
    for idx, ts in enumerate((pre_1, pre_2, post_1, post_2)):
        spool_observation(spool, f"c_{idx}", "kalshi", "markets", kal_same, ts)
    compact_market_spool(lake, include_open_hour=True, now_utc=post_2 + timedelta(minutes=10))

    assert markets.build_silver_markets_tables(lake).published
    q_df = read_silver_market_table(lake, "market_quote").sort("captured_at_utc")
    assert q_df.height == 2
    rows = q_df.to_dicts()
    assert rows[0]["is_pre_kickoff"] is True
    assert rows[0]["captured_at_utc"] == pre_1
    assert rows[0]["last_seen_at_utc"] == pre_2
    assert rows[0]["last_seen_at_utc"] < BUF_NE_KICKOFF
    assert rows[0]["observation_count"] == 2
    assert rows[1]["is_pre_kickoff"] is False
    assert rows[1]["captured_at_utc"] == post_1
    assert rows[1]["last_seen_at_utc"] == post_2
    assert rows[1]["observation_count"] == 2

    q_path = silver_market_table_files(lake, "market_quote")[0]
    orig_bytes = q_path.read_bytes()

    tampered_ko = q_df.with_columns(
        pl.when(pl.col("is_pre_kickoff"))
        .then(pl.lit(BUF_NE_KICKOFF))
        .otherwise(pl.col("last_seen_at_utc"))
        .alias("last_seen_at_utc")
    )
    tampered_ko.write_parquet(q_path)
    _, errs_ko = markets.verify_silver_markets_tables(lake, deep=False)
    assert any("markets_pre_kickoff_flag_strict" in e for e in errs_ko)

    q_df.with_columns(pl.lit(0, dtype=pl.Int32).alias("observation_count")).write_parquet(q_path)
    _, errs_scd = markets.verify_silver_markets_tables(lake, deep=False)
    assert any("markets_quote_valid_scd2_intervals" in e for e in errs_scd)

    q_path.write_bytes(orig_bytes)
    assert markets.verify_silver_markets_tables(lake, deep=False)[1] == []


@pytest.mark.slow
def test_incremental_hardlinks_untouched_historical_partitions(tmp_path: Path) -> None:
    lake = store.LakeStore(tmp_path)
    seed_silver_nfl(lake, include_kc_la=False)

    d1 = datetime(2026, 12, 3, 20, 15, tzinfo=UTC)
    d2 = datetime(2026, 12, 4, 20, 15, tzinfo=UTC)
    kal_1 = {"markets": [kalshi_market("KXNFLGAME-26DEC06BUFNE-BUF", "Buffalo at New England Winner", "0.78", "0.80")]}
    kal_2 = {"markets": [kalshi_market("KXNFLGAME-26DEC06BUFNE-BUF", "Buffalo at New England Winner", "0.80", "0.82")]}

    sp1 = StreamSpool(lake)
    spool_observation(sp1, "c1", "kalshi", "markets", kal_1, d1)
    compact_market_spool(lake, include_open_hour=True, now_utc=d1 + timedelta(minutes=15))
    assert markets.build_silver_markets_tables(lake).published

    d1_part = lake.silver_markets_dir / "market_quote" / "quote_2026-12-03.parquet"
    assert d1_part.is_file()
    d1_stat = d1_part.stat()
    d1_ino = d1_stat.st_ino
    d1_mtime_ns = d1_stat.st_mtime_ns
    d1_sha = store.compute_file_sha256(d1_part)
    probe_a, probe_b = tmp_path / "link_probe_a", tmp_path / "link_probe_b"
    probe_a.write_bytes(b"ok")
    can_hardlink = True
    try:
        os.link(probe_a, probe_b)
    except OSError:
        can_hardlink = False

    sp2 = StreamSpool(lake)
    spool_observation(sp2, "c2", "kalshi", "markets", kal_2, d2)
    compact_market_spool(lake, include_open_hour=True, now_utc=d2 + timedelta(minutes=15))
    summary = markets.build_silver_markets_tables(lake)
    assert summary.published

    d2_part = lake.silver_markets_dir / "market_quote" / "quote_2026-12-04.parquet"
    assert d1_part.is_file() and d2_part.is_file()
    sidecar = _sidecar_meta(lake)
    assert sidecar["build_mode"] == "incremental"
    assert sidecar["parsed_observation_files"] == 1
    if can_hardlink:
        assert d1_part.stat().st_ino == d1_ino
    assert d1_part.stat().st_mtime_ns == d1_mtime_ns
    assert store.compute_file_sha256(d1_part) == d1_sha
    assert summary.table_changes["market_quote"].rows_before == 1
    assert summary.table_changes["market_quote"].rows_after == 2
    assert summary.table_changes["market_quote"].added_rows == 1


@pytest.mark.slow
def test_bronze_stat_cache_hits_and_verify_deep_catches_same_size_same_mtime_tamper(tmp_path: Path) -> None:
    lake = store.LakeStore(tmp_path)
    seed_silver_nfl(lake, include_kc_la=False)
    t1 = datetime(2026, 12, 3, 20, 15, tzinfo=UTC)
    spool = StreamSpool(lake)
    spool_observation(
        spool,
        "c1",
        "kalshi",
        "markets",
        {"markets": [kalshi_market("KXNFLGAME-26DEC06BUFNE-BUF", "Buffalo at New England Winner", "0.60", "0.62")]},
        t1,
    )
    compact_market_spool(lake, include_open_hour=True, now_utc=t1 + timedelta(minutes=15))

    obs_pq = min((lake.markets_dir / "observations").rglob("*.parquet"))
    pl.read_parquet(obs_pq).write_parquet(obs_pq, compression="uncompressed")

    stat_cache = store.sha256_cache_path(lake.root_dir)
    assert markets.build_silver_markets_tables(lake, dry_run=True).dry_run
    assert not stat_cache.exists()

    assert markets.build_silver_markets_tables(lake, dry_run=False).published
    assert stat_cache.is_file()
    obs_rel = lake.relative_posix_path(obs_pq)
    with contextlib.closing(sqlite3.connect(str(stat_cache), timeout=5.0)) as conn:
        cached_rows = conn.execute(
            "SELECT rel_path, sha256 FROM sha256_cache WHERE rel_path = ?", (obs_rel,)
        ).fetchall()
    assert len(cached_rows) == 1

    stat_cache.unlink()
    assert markets.verify_silver_markets_tables(lake, deep=False)[1] == []
    assert not stat_cache.exists()

    assert markets.build_silver_markets_tables(lake, dry_run=False).published
    assert stat_cache.is_file()

    orig_stat = obs_pq.stat()
    pl.read_parquet(obs_pq).with_columns(pl.lit("c2").alias("cycle_id")).write_parquet(
        obs_pq, compression="uncompressed"
    )
    os.utime(obs_pq, ns=(orig_stat.st_atime_ns, orig_stat.st_mtime_ns))
    tampered_stat = obs_pq.stat()
    assert tampered_stat.st_size == orig_stat.st_size
    assert tampered_stat.st_mtime_ns == orig_stat.st_mtime_ns

    expected_count = len(silver_market_table_files(lake, "market_quote"))
    assert markets.verify_silver_markets_tables(lake, deep=False) == (expected_count, [])
    checked_deep, errors_deep = markets.verify_silver_markets_tables(lake, deep=True)
    assert checked_deep == expected_count
    assert len(errors_deep) >= 1 and any(obs_rel in err for err in errors_deep)


@pytest.mark.slow
def test_partitioned_snapshot_create_verify_and_query(tmp_path: Path) -> None:
    lake = store.LakeStore(tmp_path)
    seed_silver_nfl(lake)
    t1 = datetime(2026, 12, 3, 20, 15, tzinfo=UTC)
    spool = StreamSpool(lake)
    spool_observation(spool, "c1", "bovada", "coupon", _sample_bovada_payload(), t1, items=2)
    compact_market_spool(lake, include_open_hour=True, now_utc=t1 + timedelta(minutes=15))
    assert markets.build_silver_markets_tables(lake).published

    lake.save_ingest_manifest({})
    core_tables = {
        n: store.CoreTableRecord(
            rows=1,
            files={f"silver/nfl/{n}.parquet": store.compute_file_sha256(lake.silver_nfl_dir / f"{n}.parquet")},
        )
        for n in ("game", "player", "player_week_availability", "player_game")
    }
    lake.save_layer_state(
        "core",
        store.CoreState(
            run_id="core_snap_part",
            built_at="2026-12-03T12:00:00Z",
            clean_inputs={},
            tables=core_tables,
            code_sha256=store.hash_silver_nfl_code(),
        ),
    )
    record = lake.create_snapshot(name="snap_part")
    assert record.snapshot_id == "snap_part"
    assert not lake.verify_snapshot("snap_part").errors
    snap_lake = lake.snapshot_store("snap_part")
    expected_count = len(silver_market_table_files(lake, "market_quote"))
    assert markets.verify_silver_markets_tables(snap_lake, deep=True, snapshot=True) == (expected_count, [])
    with connect_lake(lake.root_dir, snapshot="snap_part") as con:
        assert con.execute("SELECT COUNT(*) FROM silver.market_quote").fetchall()[0][0] > 0


def test_corrupt_published_partition_recovers_cleanly_on_rebuild(tmp_path: Path) -> None:
    lake = store.LakeStore(tmp_path)
    seed_silver_nfl(lake, include_kc_la=False)
    t1 = datetime(2026, 12, 3, 20, 15, tzinfo=UTC)
    spool = StreamSpool(lake)
    spool_observation(
        spool,
        "c1",
        "kalshi",
        "markets",
        {"markets": [kalshi_market("KXNFLGAME-26DEC06BUFNE-BUF", "Buffalo at New England Winner", "0.78", "0.80")]},
        t1,
    )
    compact_market_spool(lake, include_open_hour=True, now_utc=t1 + timedelta(minutes=15))
    assert markets.build_silver_markets_tables(lake).published
    orig_df = read_silver_market_table(lake, "market_quote")

    q_part = lake.silver_markets_dir / "market_quote" / "quote_2026-12-03.parquet"
    q_part.write_bytes(b"NOT_A_PARQUET_FILE")
    assert markets.build_silver_markets_tables(lake).published
    assert read_silver_market_table(lake, "market_quote").equals(orig_df)
    expected_count = len(silver_market_table_files(lake, "market_quote"))
    assert markets.verify_silver_markets_tables(lake, deep=True) == (expected_count, [])


@pytest.mark.slow
def test_out_of_order_late_arrival_inside_collapsed_interval_matches_full_rebuild(tmp_path: Path) -> None:
    inc_lake = store.LakeStore(tmp_path / "inc")
    full_lake = store.LakeStore(tmp_path / "full")
    seed_silver_nfl(inc_lake, include_kc_la=False)
    seed_silver_nfl(full_lake, include_kc_la=False)

    t_1000 = datetime(2026, 12, 5, 10, 0, tzinfo=UTC)
    t_1002 = datetime(2026, 12, 5, 10, 2, tzinfo=UTC)
    t_1005 = datetime(2026, 12, 5, 10, 5, tzinfo=UTC)

    def _bov_payload(over_odds: str, under_odds: str) -> list[dict[str, Any]]:
        return [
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
                                "Passing Yards",
                                bovada_ou(
                                    "m_allen_py",
                                    "Total Passing Yards - Josh Allen (BUF)",
                                    "245.5",
                                    over_odds,
                                    under_odds,
                                ),
                            )
                        ],
                    )
                ]
            }
        ]

    for lk in (inc_lake, full_lake):
        sp = StreamSpool(lk)
        spool_observation(sp, "c1", "bovada", "coupon", _bov_payload("-110", "-110"), t_1000)
        spool_observation(sp, "c2", "bovada", "coupon", _bov_payload("-110", "-110"), t_1005)
        compact_market_spool(lk, include_open_hour=True, now_utc=t_1005 + timedelta(minutes=10))

    assert markets.build_silver_markets_tables(inc_lake).published
    pre_over = (
        read_silver_market_table(inc_lake, "market_quote")
        .filter(pl.col("selection_side") == "over")
        .sort("captured_at_utc")
        .to_dicts()
    )
    assert len(pre_over) == 1
    assert pre_over[0]["captured_at_utc"] == t_1000
    assert pre_over[0]["last_seen_at_utc"] == t_1005
    assert pre_over[0]["observation_count"] == 2

    for lk in (inc_lake, full_lake):
        sp = StreamSpool(lk)
        spool_observation(sp, "c3_late", "bovada", "coupon", _bov_payload("-115", "-105"), t_1002)
        compact_market_spool(lk, include_open_hour=True, now_utc=t_1005 + timedelta(minutes=20))

    assert markets.build_silver_markets_tables(inc_lake).published
    assert markets.build_silver_markets_tables(full_lake).published

    assert read_silver_market_table(inc_lake, "market_quote").equals(
        read_silver_market_table(full_lake, "market_quote")
    )

    post_over = (
        read_silver_market_table(inc_lake, "market_quote")
        .filter(pl.col("selection_side") == "over")
        .sort("captured_at_utc")
        .to_dicts()
    )
    assert [r["captured_at_utc"] for r in post_over] == [t_1000, t_1002, t_1005]
    assert [r["american_odds"] for r in post_over] == [-110, -115, -110]
    assert [r["observation_count"] for r in post_over] == [1, 1, 1]


@pytest.mark.slow
def test_partitioned_utc_date_hardlink_reuse(tmp_path: Path) -> None:
    lake = store.LakeStore(tmp_path / "part")
    seed_silver_nfl(lake)
    t_day1 = datetime(2026, 12, 3, 23, 55, tzinfo=UTC)
    t_day2 = datetime(2026, 12, 4, 0, 5, tzinfo=UTC)

    sp1 = StreamSpool(lake)
    spool_observation(sp1, "c1", "bovada", "coupon", _sample_bovada_payload(), t_day1, items=2)
    compact_market_spool(lake, include_open_hour=True, now_utc=t_day1 + timedelta(minutes=30))
    first = markets.build_silver_markets_tables(lake)
    assert first.published

    q_day1_path = lake.silver_markets_dir / "market_quote" / "quote_2026-12-03.parquet"
    assert q_day1_path.is_file()
    q_day1_stat = os.stat(q_day1_path)

    state1 = lake.load_layer_state("markets_silver")
    assert state1 is not None
    assert sorted(state1.partitions["market_quote"]) == ["2026-12-03"]
    assert state1.partitions["market_quote"]["2026-12-03"].row_count == state1.tables["market_quote"].rows

    sp2 = StreamSpool(lake)
    spool_observation(
        sp2,
        "c3",
        "kalshi",
        "markets",
        {"markets": [kalshi_market("KXNFLGAME-26DEC06BUFNE-BUF", "Buffalo at New England Winner", "0.82", "0.84")]},
        t_day2,
    )
    compact_market_spool(lake, include_open_hour=True, now_utc=t_day2 + timedelta(minutes=30))
    second = markets.build_silver_markets_tables(lake)
    assert second.published
    q_day2_path = lake.silver_markets_dir / "market_quote" / "quote_2026-12-04.parquet"
    assert q_day2_path.is_file()

    if _can_hardlink(tmp_path):
        assert os.stat(q_day1_path).st_ino == q_day1_stat.st_ino
    assert os.stat(q_day1_path).st_mtime_ns == q_day1_stat.st_mtime_ns
    assert second.table_changes["market_quote"].rows_before == state1.tables["market_quote"].rows
    assert second.table_changes["market_quote"].added_rows == 1
    assert second.table_changes["market_quote"].removed_rows == 0

    q_day2_df = pl.read_parquet(q_day2_path)
    assert q_day2_df.height == 1
    assert markets.verify_silver_markets_tables(lake, deep=True) == (2, [])

    orphan_part = lake.silver_markets_dir / "market_quote" / "quote_2099-01-01.parquet"
    pl.DataFrame({"probe": [1]}).write_parquet(orphan_part)
    assert layer.find_layer_damage(lake, SILVER_MARKETS_LAYER_SPEC) is not None
    orphan_part.unlink()


def test_polymarket_events_enriches_token_index_per_outcome(tmp_path: Path) -> None:
    lake = store.LakeStore(tmp_path)
    seed_silver_nfl(lake)
    resolver = entities.EntityResolver.from_silver_nfl_dir(lake.silver_nfl_dir)
    ts = datetime(2026, 12, 5, 16, 0, tzinfo=UTC)

    payload = [
        {
            "id": "poly_ev_enriched",
            "slug": "nfl-buf-ne-2026-12-06",
            "title": "Bills vs Patriots",
            "startTime": "2026-12-06T18:00:00Z",
            "markets": [
                {
                    "conditionId": "c_spread",
                    "question": "Spread: Bills (-8.5)",
                    "sportsMarketType": "spreads",
                    "outcomes": '["Bills", "Patriots"]',
                    "outcomePrices": '["0.52", "0.48"]',
                    "clobTokenIds": '["tok_sp_0", "tok_sp_1"]',
                    "bestBid": 0.51,
                    "bestAsk": 0.53,
                    "volumeNum": 5000.0,
                    "line": -8.5,
                    "closed": False,
                },
                {
                    "conditionId": "c_total",
                    "question": "Total: O/U 44.5",
                    "sportsMarketType": "totals",
                    "outcomes": '["Over", "Under"]',
                    "outcomePrices": '["0.50", "0.50"]',
                    "clobTokenIds": '["tok_tot_0", "tok_tot_1"]',
                    "bestBid": 0.49,
                    "bestAsk": 0.51,
                    "volumeNum": 3000.0,
                    "line": 44.5,
                    "closed": False,
                },
                {
                    "conditionId": "c_ml",
                    "question": "Bills vs Patriots",
                    "sportsMarketType": "moneyline",
                    "outcomes": '["Bills", "Patriots"]',
                    "outcomePrices": '["0.75", "0.25"]',
                    "clobTokenIds": '["tok_ml_0", "tok_ml_1"]',
                    "bestBid": 0.74,
                    "bestAsk": 0.76,
                    "volumeNum": 8000.0,
                    "closed": False,
                },
                {
                    "conditionId": "c_prop",
                    "question": "Josh Allen: Passing Yards O/U 245.5",
                    "sportsMarketType": "passing_yards",
                    "outcomes": '["Over", "Under"]',
                    "outcomePrices": '["0.53", "0.47"]',
                    "clobTokenIds": '["tok_pr_0", "tok_pr_1"]',
                    "bestBid": 0.52,
                    "bestAsk": 0.54,
                    "volumeNum": 1500.0,
                    "closed": False,
                },
            ],
        }
    ]
    _, token_index = parsers.parse_polymarket_events(payload, captured_at_utc=ts, resolver=resolver)

    assert token_index["tok_sp_0"]["outcome_index"] == 0
    assert token_index["tok_sp_0"]["token_side"] == "yes"
    assert token_index["tok_sp_0"]["selection_key"] == "0:away"
    assert token_index["tok_sp_0"]["selection_side"] == "away"
    assert token_index["tok_sp_0"]["team"] == "BUF"
    assert token_index["tok_sp_0"]["line_value"] == -8.5
    assert token_index["tok_sp_0"]["market_type"] == "spread"

    assert token_index["tok_sp_1"]["outcome_index"] == 1
    assert token_index["tok_sp_1"]["token_side"] == "no"
    assert token_index["tok_sp_1"]["selection_key"] == "1:home"
    assert token_index["tok_sp_1"]["selection_side"] == "home"
    assert token_index["tok_sp_1"]["team"] == "NE"
    assert token_index["tok_sp_1"]["line_value"] == 8.5

    assert token_index["tok_tot_0"]["selection_key"] == "0:over"
    assert token_index["tok_tot_0"]["line_value"] == 44.5
    assert token_index["tok_tot_1"]["selection_key"] == "1:under"
    assert token_index["tok_tot_1"]["line_value"] == 44.5
    assert token_index["tok_tot_1"]["market_type"] == "total"

    assert token_index["tok_ml_0"]["selection_key"] == "0:away"
    assert token_index["tok_ml_0"]["team"] == "BUF"
    assert token_index["tok_ml_0"]["line_value"] is None
    assert token_index["tok_ml_1"]["selection_key"] == "1:home"
    assert token_index["tok_ml_1"]["team"] == "NE"
    assert token_index["tok_ml_1"]["market_type"] == "moneyline"

    assert token_index["tok_pr_0"]["gsis_id"] == "00-0034857"
    assert token_index["tok_pr_0"]["player_name"] == "Josh Allen"
    assert token_index["tok_pr_0"]["prop_stat"] == "passing_yards"
    assert token_index["tok_pr_0"]["game_period"] == "game"
    assert token_index["tok_pr_0"]["is_alternate"] is False
    assert token_index["tok_pr_0"]["entity_match_state"] == "matched_team_week"
    assert token_index["tok_pr_1"]["selection_key"] == "1:under"
    assert token_index["tok_pr_1"]["line_value"] == 245.5


def test_parse_polymarket_ws_batch_handles_events_and_guards(tmp_path: Path) -> None:
    lake = store.LakeStore(tmp_path)
    seed_silver_nfl(lake)
    resolver = entities.EntityResolver.from_silver_nfl_dir(lake.silver_nfl_dir)
    ev_ts = datetime(2026, 12, 5, 16, 0, tzinfo=UTC)
    poly_ev = polymarket_event(
        "0xsp1",
        "Spread: Bills (-8.5)",
        "spreads",
        '["0.52", "0.48"]',
        '["tok_yes", "tok_no"]',
        0.51,
        0.53,
        5000.0,
        line=-8.5,
    )
    _, token_index = parsers.parse_polymarket_events(poly_ev, captured_at_utc=ev_ts, resolver=resolver)

    fallback_ts = datetime(2026, 12, 6, 17, 50, tzinfo=UTC)
    pre_ms = str(int(datetime(2026, 12, 6, 17, 59, 0, tzinfo=UTC).timestamp() * 1000))
    kickoff_s = int(BUF_NE_KICKOFF.timestamp())
    post_iso = datetime(2026, 12, 6, 18, 5, 0, tzinfo=UTC).isoformat()

    envelope = {
        "schema_version": 1,
        "source": "polymarket",
        "flushed_at_utc": fallback_ts.isoformat(),
        "events": [
            {"event_type": "new_market", "market": "0xnew", "timestamp": pre_ms},
            {"event_type": "book", "asset_id": "unknown_tok", "bids": [{"price": "0.5", "size": "10"}], "asks": []},
            {
                "event_type": "book",
                "asset_id": "tok_yes",
                "market": "0xsp1",
                "bids": [{"price": "0.51", "size": "50"}, {"price": "0.49", "size": "100"}],
                "asks": [{"price": "0.53", "size": "40"}],
                "timestamp": pre_ms,
            },
            {
                "event_type": "book",
                "asset_id": "tok_no",
                "market": "0xsp1",
                "bids": [],
                "asks": [],
            },
            {
                "event_type": "price_change",
                "market": "0xsp1",
                "timestamp": kickoff_s,
                "price_changes": [
                    {"asset_id": "tok_yes", "price": "0.54", "best_bid": "0.52", "best_ask": "0.56"},
                    {"asset_id": "tok_no", "price": "0.0", "best_bid": "0.0", "best_ask": "0.0"},
                    {"asset_id": "unknown_tok", "price": "0.5"},
                ],
            },
            {
                "event_type": "price_change",
                "asset_id": "tok_no",
                "price": "0.45",
                "received_at_utc": post_iso,
            },
            {
                "event_type": "best_bid_ask",
                "asset_id": "tok_yes",
                "best_bid": "0.60",
                "best_ask": "0.55",
                "timestamp": pre_ms,
            },
            {
                "event_type": "last_trade_price",
                "asset_id": "tok_yes",
                "price": "0.58",
                "received_at_utc": post_iso,
            },
            {
                "event_type": "last_trade_price",
                "asset_id": "tok_yes",
                "price": "1.25",
            },
            {
                "event_type": "market_resolved",
                "market": "0xsp1",
                "assets_ids": ["tok_yes", "tok_no"],
                "outcomes": ["Bills", "Patriots"],
                "winning_asset_id": "tok_yes",
                "timestamp": str(int(datetime(2026, 12, 6, 21, 30, tzinfo=UTC).timestamp() * 1000)),
            },
        ],
    }

    quotes = markets.parse_polymarket_ws_batch(envelope, fallback_captured_at_utc=fallback_ts, token_index=token_index)

    assert len(quotes) == 5
    book_q, pc_yes_q, pc_zero_q, pc_flat_q, trade_q = quotes

    assert book_q["selection_key"] == "0:away"
    assert book_q["team"] == "BUF" and book_q["line_value"] == -8.5
    assert abs(book_q["implied_probability"] - 0.52) < 1e-9
    assert abs(book_q["decimal_odds"] - (1.0 / 0.52)) < 1e-9
    assert book_q["is_pre_kickoff"] is True

    assert pc_yes_q["captured_at_utc"] == BUF_NE_KICKOFF
    assert pc_yes_q["is_pre_kickoff"] is False
    assert abs(pc_yes_q["implied_probability"] - 0.54) < 1e-9

    assert pc_zero_q["selection_key"] == "1:home"
    assert pc_zero_q["line_value"] == 8.5
    assert pc_zero_q["implied_probability"] == 0.0
    assert pc_zero_q["decimal_odds"] is None

    assert pc_flat_q["captured_at_utc"] == datetime(2026, 12, 6, 18, 5, 0, tzinfo=UTC)
    assert pc_flat_q["is_pre_kickoff"] is False
    assert pc_flat_q["implied_probability"] == 0.45

    assert trade_q["implied_probability"] == 0.58
    assert trade_q["bid_price"] == 0.52 and trade_q["ask_price"] == 0.56
    assert trade_q["bid_ask_spread"] == pytest.approx(0.04)
    assert trade_q["is_pre_kickoff"] is False

    single_quotes = parsers.parse_polymarket_ws_batch(
        {
            "event_type": "best_bid_ask",
            "asset_id": "tok_yes",
            "best_bid": "0.49",
            "best_ask": "0.51",
        },
        fallback_captured_at_utc=fallback_ts,
        token_index=token_index,
    )
    assert len(single_quotes) == 1
    assert abs(single_quotes[0]["implied_probability"] - 0.5) < 1e-9

    raw_list_quotes = parsers.parse_polymarket_ws_batch(
        [
            {
                "event_type": "market_resolved",
                "assets_ids": ["tok_yes", "tok_no"],
                "outcomes": ["Bills", "Patriots"],
                "winning_outcome": "Patriots",
            }
        ],
        fallback_captured_at_utc=fallback_ts,
        token_index=token_index,
    )
    assert raw_list_quotes == []


@pytest.mark.slow
def test_build_silver_markets_with_polymarket_ws_market_deferred_and_scd2(tmp_path: Path) -> None:
    inc_lake = store.LakeStore(tmp_path / "inc")
    full_lake = store.LakeStore(tmp_path / "full")
    seed_silver_nfl(inc_lake, include_kc_la=False)
    seed_silver_nfl(full_lake, include_kc_la=False)

    t_ws_early = datetime(2026, 12, 6, 17, 10, tzinfo=UTC)
    t_gamma = datetime(2026, 12, 6, 17, 15, tzinfo=UTC)
    t_ws_day2 = datetime(2026, 12, 7, 1, 10, tzinfo=UTC)

    poly_ev = polymarket_event(
        "0xsp1",
        "Spread: Bills (-8.5)",
        "spreads",
        '["0.52", "0.48"]',
        '["tok_yes", "tok_no"]',
        0.51,
        0.53,
        5000.0,
        line=-8.5,
    )
    ws_batch_early = {
        "schema_version": 1,
        "source": "polymarket",
        "flushed_at_utc": t_ws_early.isoformat(),
        "events": [
            {
                "event_type": "book",
                "asset_id": "tok_yes",
                "market": "0xsp1",
                "bids": [{"price": "0.50", "size": "100"}],
                "asks": [{"price": "0.52", "size": "80"}],
                "timestamp": int(datetime(2026, 12, 6, 17, 5, tzinfo=UTC).timestamp() * 1000),
            },
            {
                "event_type": "best_bid_ask",
                "asset_id": "tok_yes",
                "best_bid": "0.50",
                "best_ask": "0.52",
                "timestamp": int(datetime(2026, 12, 6, 17, 8, tzinfo=UTC).timestamp() * 1000),
            },
            {
                "event_type": "price_change",
                "market": "0xsp1",
                "timestamp": int(datetime(2026, 12, 6, 17, 12, tzinfo=UTC).timestamp() * 1000),
                "price_changes": [
                    {"asset_id": "tok_yes", "price": "0.53", "best_bid": "0.52", "best_ask": "0.54"},
                ],
            },
        ],
    }
    ws_batch_day2 = {
        "schema_version": 1,
        "source": "polymarket",
        "flushed_at_utc": t_ws_day2.isoformat(),
        "events": [
            {
                "event_type": "last_trade_price",
                "asset_id": "tok_yes",
                "price": "0.99",
                "timestamp": int(datetime(2026, 12, 7, 1, 5, tzinfo=UTC).timestamp() * 1000),
            },
            {
                "event_type": "market_resolved",
                "market": "0xsp1",
                "assets_ids": ["tok_yes", "tok_no"],
                "outcomes": ["Bills", "Patriots"],
                "winning_asset_id": "tok_yes",
                "timestamp": int(datetime(2026, 12, 7, 1, 10, tzinfo=UTC).timestamp() * 1000),
            },
        ],
    }

    for lk in (inc_lake, full_lake):
        sp = StreamSpool(lk)
        spool_observation(sp, "c_ws_early", "polymarket", "ws_market", ws_batch_early, t_ws_early, job="stream")
        spool_observation(sp, "c_gamma", "polymarket", "events", poly_ev, t_gamma)
        compact_market_spool(lk, include_open_hour=True, now_utc=t_gamma + timedelta(minutes=20))

    assert markets.build_silver_markets_tables(inc_lake).published
    assert (inc_lake.silver_markets_dir / "market_quote" / "quote_2026-12-06.parquet").is_file()

    q_day1 = (
        read_silver_market_table(inc_lake, "market_quote")
        .filter(pl.col("selection_key") == "0:away")
        .sort("captured_at_utc")
        .to_dicts()
    )
    assert len(q_day1) == 3
    assert q_day1[0]["captured_at_utc"] == datetime(2026, 12, 6, 17, 5, tzinfo=UTC)
    assert q_day1[0]["last_seen_at_utc"] == datetime(2026, 12, 6, 17, 8, tzinfo=UTC)
    assert q_day1[0]["observation_count"] == 2
    assert q_day1[1]["captured_at_utc"] == datetime(2026, 12, 6, 17, 12, tzinfo=UTC)
    assert q_day1[2]["captured_at_utc"] == t_gamma

    for lk in (inc_lake, full_lake):
        sp = StreamSpool(lk)
        spool_observation(sp, "c_ws_day2", "polymarket", "ws_market", ws_batch_day2, t_ws_day2, job="stream")
        compact_market_spool(lk, include_open_hour=True, now_utc=t_ws_day2 + timedelta(minutes=20))

    assert markets.build_silver_markets_tables(inc_lake).published
    assert markets.build_silver_markets_tables(full_lake).published

    assert read_silver_market_table(inc_lake, "market_quote").equals(
        read_silver_market_table(full_lake, "market_quote")
    )

    expected_files = len(silver_market_table_files(inc_lake, "market_quote"))
    assert markets.verify_silver_markets_tables(inc_lake, deep=True) == (expected_files, [])
    assert all("bronze/streams" not in p.as_posix() for p in store.SILVER_MARKETS_CODE_PATHS())


@pytest.mark.slow
def test_out_of_order_late_arrival_rebuilds_only_affected_day_partitions(tmp_path: Path) -> None:
    lake = store.LakeStore(tmp_path)
    seed_silver_nfl(lake)
    t_day1 = datetime(2026, 12, 3, 20, 0, tzinfo=UTC)
    t_day2_late = datetime(2026, 12, 4, 15, 0, tzinfo=UTC)
    t_day2_early = datetime(2026, 12, 4, 8, 0, tzinfo=UTC)

    sp1 = StreamSpool(lake)
    spool_observation(sp1, "c1", "bovada", "coupon", _sample_bovada_payload(), t_day1, items=2)
    spool_observation(
        sp1,
        "c2",
        "kalshi",
        "markets",
        {"markets": [kalshi_market("KXNFLGAME-26DEC06BUFNE-BUF", "Buffalo at New England Winner", "0.70", "0.72")]},
        t_day2_late,
    )
    compact_market_spool(lake, include_open_hour=True, now_utc=t_day2_late + timedelta(minutes=20))
    assert markets.build_silver_markets_tables(lake).published

    day1_path = lake.silver_markets_dir / "market_quote" / "quote_2026-12-03.parquet"
    day2_path = lake.silver_markets_dir / "market_quote" / "quote_2026-12-04.parquet"
    day1_stat = os.stat(day1_path)
    day1_sha = store.compute_file_sha256(day1_path)

    sp2 = StreamSpool(lake)
    spool_observation(
        sp2,
        "c3",
        "kalshi",
        "markets",
        {"markets": [kalshi_market("KXNFLGAME-26DEC06BUFNE-BUF", "Buffalo at New England Winner", "0.65", "0.67")]},
        t_day2_early,
    )
    compact_market_spool(lake, include_open_hour=True, now_utc=t_day2_late + timedelta(hours=1))
    assert markets.build_silver_markets_tables(lake).published

    if _can_hardlink(tmp_path):
        assert os.stat(day1_path).st_ino == day1_stat.st_ino
    assert os.stat(day1_path).st_mtime_ns == day1_stat.st_mtime_ns
    assert store.compute_file_sha256(day1_path) == day1_sha
    day2_df = pl.read_parquet(day2_path).sort("captured_at_utc")
    assert day2_df.get_column("bid_price").to_list() == [0.65, 0.70]


def test_build_silver_markets_include_open_hour_reads_uncompacted_spool(tmp_path: Path) -> None:
    lake = store.LakeStore(tmp_path)
    seed_silver_nfl(lake)
    t1 = datetime(2026, 12, 3, 20, 15, tzinfo=UTC)
    t2 = datetime(2026, 12, 4, 1, 10, tzinfo=UTC)

    sp1 = StreamSpool(lake)
    spool_observation(sp1, "c1", "bovada", "coupon", _sample_bovada_payload(), t1, items=2)
    compact_market_spool(lake, include_open_hour=True, now_utc=t1 + timedelta(minutes=20))
    assert markets.build_silver_markets_tables(lake).published
    rows_compacted_only = read_silver_market_table(lake, "market_quote").height

    sp2 = StreamSpool(lake)
    spool_observation(
        sp2,
        "c2",
        "kalshi",
        "markets",
        {"markets": [kalshi_market("KXNFLGAME-26DEC06BUFNE-BUF", "Buffalo at New England Winner", "0.79", "0.81")]},
        t2,
    )
    assert markets.build_silver_markets_tables(lake, include_open_hour=False).published
    assert read_silver_market_table(lake, "market_quote").height == rows_compacted_only

    assert markets.build_silver_markets_tables(lake, include_open_hour=True).published
    with_open = read_silver_market_table(lake, "market_quote")
    assert with_open.height == rows_compacted_only + 1
    assert any(r["source_name"] == "kalshi" and r["bid_price"] == 0.79 for r in with_open.to_dicts())
    assert sp2.get_status_summary().uncompacted_observations == 1


def test_ws_last_trade_bbo_carryforward_and_lagging_timestamp_fallback(tmp_path: Path) -> None:
    lake = store.LakeStore(tmp_path)
    seed_silver_nfl(lake, include_kc_la=False)
    resolver = entities.EntityResolver.from_silver_nfl_dir(lake.silver_nfl_dir)
    ev_ts = datetime(2026, 12, 5, 16, 0, tzinfo=UTC)
    poly_ev = polymarket_event(
        "0xsp1",
        "Spread: Bills (-8.5)",
        "spreads",
        '["0.52", "0.48"]',
        '["tok_yes", "tok_no"]',
        0.51,
        0.53,
        5000.0,
        line=-8.5,
    )
    _, token_index = parsers.parse_polymarket_events(poly_ev, captured_at_utc=ev_ts, resolver=resolver)

    rec_dt = datetime(2026, 12, 6, 18, 2, 0, tzinfo=UTC)
    lag_301_ms = str(int((rec_dt - timedelta(seconds=301)).timestamp() * 1000))
    lag_300_ms = str(int((rec_dt - timedelta(seconds=300)).timestamp() * 1000))
    envelope = {
        "events": [
            {
                "event_type": "last_trade_price",
                "asset_id": "tok_no",
                "price": "0.47",
                "timestamp": lag_300_ms,
                "received_at_utc": rec_dt.isoformat(),
            },
            {
                "event_type": "best_bid_ask",
                "asset_id": "tok_yes",
                "best_bid": "0.53",
                "best_ask": "0.55",
                "timestamp": lag_301_ms,
                "received_at_utc": rec_dt.isoformat(),
            },
            {
                "event_type": "last_trade_price",
                "asset_id": "tok_yes",
                "price": "0.54",
                "timestamp": lag_300_ms,
                "received_at_utc": rec_dt.isoformat(),
            },
        ]
    }
    quotes = parsers.parse_polymarket_ws_batch(envelope, fallback_captured_at_utc=rec_dt, token_index=token_index)
    assert len(quotes) == 3
    no_trade_q, bbo_lag_q, yes_trade_q = quotes

    assert no_trade_q["bid_price"] is None and no_trade_q["ask_price"] is None and no_trade_q["bid_ask_spread"] is None
    assert no_trade_q["captured_at_utc"] == rec_dt - timedelta(seconds=300)

    assert bbo_lag_q["captured_at_utc"] == rec_dt
    assert bbo_lag_q["is_pre_kickoff"] is False

    assert yes_trade_q["captured_at_utc"] == rec_dt - timedelta(seconds=300)
    assert yes_trade_q["bid_price"] == 0.53 and yes_trade_q["ask_price"] == 0.55
    assert yes_trade_q["bid_ask_spread"] == pytest.approx(0.02)


def test_bovada_rush_attempts_alt_spread_devig_and_team_total_is_alt(tmp_path: Path) -> None:
    lake = store.LakeStore(tmp_path)
    seed_silver_nfl(lake, include_kc_la=False)
    resolver = entities.EntityResolver.from_silver_nfl_dir(lake.silver_nfl_dir)
    ts = datetime(2026, 12, 5, 16, 0, tzinfo=UTC)

    payload = [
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
                            "Alternate Lines",
                            bovada_market(
                                "m_alt_sp",
                                "Point Spread",
                                [
                                    ("o_a_neg", "Buffalo Bills", "-110", "A", "-3.5"),
                                    ("o_h_pos", "New England Patriots", "-110", "H", "3.5"),
                                    ("o_a_pos", "Buffalo Bills", "+180", "A", "3.5"),
                                    ("o_h_neg", "New England Patriots", "-220", "H", "-3.5"),
                                ],
                            ),
                        ),
                        (
                            "Team Props",
                            bovada_ou("m_tt_main", "Total Points - Buffalo Bills", "24.5", "-110", "-110"),
                        ),
                        (
                            "Team Props",
                            bovada_market(
                                "m_tt_alt",
                                "Total Points - Buffalo Bills",
                                [
                                    ("tt_20_o", "Over", "-180", "O", "20.5"),
                                    ("tt_20_u", "Under", "+145", "U", "20.5"),
                                    ("tt_27_o", "Over", "+140", "O", "27.5"),
                                    ("tt_27_u", "Under", "-175", "U", "27.5"),
                                ],
                            ),
                        ),
                        (
                            "Rushing Props",
                            bovada_ou("m_ra_tot", "Total Rush Attempts - Josh Allen (BUF)", "6.5", "-115", "-115"),
                        ),
                        (
                            "Rushing Props",
                            bovada_market(
                                "m_ra_alt",
                                "Alternate Rush Attempts - Josh Allen (BUF)",
                                [("ra_8", "8+ Rush Attempts", "+150", "O")],
                            ),
                        ),
                    ],
                )
            ]
        }
    ]

    quotes = parsers.parse_bovada_coupon(payload, captured_at_utc=ts, resolver=resolver)
    alt_spreads = [r for r in quotes if r["source_market_id"] == "m_alt_sp"]
    assert len(alt_spreads) == 4
    assert all(r["vig_free_probability"] is not None for r in alt_spreads)
    by_sel = {r["selection_key"]: r for r in alt_spreads}
    assert by_sel["away:-3.5"]["vig_free_probability"] + by_sel["home:3.5"]["vig_free_probability"] == pytest.approx(
        1.0
    )
    assert by_sel["away:3.5"]["vig_free_probability"] + by_sel["home:-3.5"]["vig_free_probability"] == pytest.approx(
        1.0
    )

    tt_main = [r for r in quotes if r["source_market_id"] == "m_tt_main"]
    assert len(tt_main) == 2 and all(r["prop_stat"] == "team_total" and not r["is_alternate"] for r in tt_main)
    tt_alt = [r for r in quotes if r["source_market_id"] == "m_tt_alt"]
    assert len(tt_alt) == 4 and all(r["prop_stat"] == "team_total" and r["is_alternate"] for r in tt_alt)
    assert all(r["vig_free_probability"] is not None for r in tt_alt)

    ra_main = [r for r in quotes if r["source_market_id"] == "m_ra_tot"]
    assert len(ra_main) == 2 and all(r["prop_stat"] == "rushing_attempts" and not r["is_alternate"] for r in ra_main)
    ra_alt = [r for r in quotes if r["source_market_id"] == "m_ra_alt"]
    assert len(ra_alt) == 1 and ra_alt[0]["prop_stat"] == "rushing_attempts" and ra_alt[0]["is_alternate"]
    assert ra_alt[0]["line_value"] == 7.5 and ra_alt[0]["gsis_id"] == "00-0034857"


def test_market_entity_suffixes_hyphen_traded_priority_and_poly_placeholders(tmp_path: Path) -> None:
    lake = store.LakeStore(tmp_path)
    lake.silver_nfl_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        [("2026_13_BUF_NE", 2026, 13, "BUF", "NE", None, None, BUF_NE_KICKOFF)],
        schema={
            "game_id": pl.String,
            "season": pl.Int32,
            "week": pl.Int32,
            "away_team": pl.String,
            "home_team": pl.String,
            "away_score": pl.Int32,
            "home_score": pl.Int32,
            "kickoff_utc": pl.Datetime("us", "UTC"),
        },
        orient="row",
    ).write_parquet(lake.silver_nfl_dir / "game.parquet")

    players = [
        ("00-0038543", "Jaxon Smith-Njigba", "Jaxon", "Jaxon", "Smith-Njigba", "BUF", 2026),
        ("00-0039167", "Traded Receiver", "Traded", "Traded", "Receiver", "BUF", 2026),
        ("00-0039001", "Ray-Ray McCloud", "Ray-Ray", "Ray-Ray", "McCloud", "NE", 2026),
    ]
    pl.DataFrame(
        players,
        schema=["gsis_id", "full_name", "football_name", "first_name", "last_name", "latest_team", "last_season"],
        orient="row",
    ).write_parquet(lake.silver_nfl_dir / "player.parquet")
    pl.DataFrame(
        [
            (2026, 13, "BUF", "00-0038543", "Jaxon Smith-Njigba"),
            (2026, 12, "KC", "00-0039167", "Traded Receiver"),
            (2026, 13, "BUF", "00-0039167", "Traded Receiver"),
            (2026, 13, "NE", "00-0039001", "Ray-Ray McCloud"),
        ],
        schema=["season", "week", "team", "gsis_id", "full_name"],
        orient="row",
    ).write_parquet(lake.silver_nfl_dir / "player_week_availability.parquet")

    resolver = entities.EntityResolver.from_silver_nfl_dir(lake.silver_nfl_dir)
    game = resolver.resolve_game("BUF", "NE", BUF_NE_KICKOFF)
    assert game is not None

    assert entities.normalize_player_name("Jaxon Smith-Njigba WR") == "jaxon smith njigba"
    assert entities.extract_player_and_team("Traded Receiver WR (KC)") == ("Traded Receiver", "KC")
    assert resolver.resolve_player("Jaxon Smith-Njigba WR", team="BUF", game=game)[:2] == ("00-0038543", "BUF")
    assert resolver.resolve_player("Jaxon Smith", team="BUF", game=game)[:2] == ("00-0038543", "BUF")
    assert resolver.resolve_player("Jaxon Njigba", team="BUF", game=game)[:2] == ("00-0038543", "BUF")
    assert resolver.resolve_player("Jaxon SmithNjigba", team="BUF", game=game)[:2] == ("00-0038543", "BUF")
    assert resolver.resolve_player("Ray McCloud RB", team="NE", game=game)[:2] == ("00-0039001", "NE")

    assert resolver.resolve_player("Traded Receiver", team="KC", game=game) == (
        "00-0039167",
        "BUF",
        "matched_team_week",
    )

    for placeholder in ("Other", "Player A", "Player B"):
        assert resolver.resolve_player(placeholder, game=game) == (None, None, "unresolved")

    ts = datetime(2026, 12, 5, 16, 0, tzinfo=UTC)
    poly_payload = [
        {
            "id": "poly_ev_ph",
            "slug": "nfl-buf-ne-2026-12-06",
            "title": "Bills vs Patriots",
            "startTime": "2026-12-06T18:00:00Z",
            "markets": [
                {
                    "conditionId": "c_real",
                    "question": "Will Jaxon Smith-Njigba WR score a touchdown?",
                    "groupItemTitle": "Jaxon Smith-Njigba WR",
                    "sportsMarketType": "anytime_touchdowns",
                    "outcomes": '["Yes", "No"]',
                    "outcomePrices": '["0.40", "0.60"]',
                    "clobTokenIds": '["t_real_y", "t_real_n"]',
                    "bestBid": 0.39,
                    "bestAsk": 0.41,
                    "volumeNum": 500.0,
                    "closed": False,
                },
                {
                    "conditionId": "c_other",
                    "question": "Will Other score the first touchdown?",
                    "groupItemTitle": "Other",
                    "sportsMarketType": "first_touchdowns",
                    "outcomes": '["Yes", "No"]',
                    "outcomePrices": '["0.10", "0.90"]',
                    "clobTokenIds": '["t_oth_y", "t_oth_n"]',
                    "bestBid": 0.09,
                    "bestAsk": 0.11,
                    "volumeNum": 100.0,
                    "closed": False,
                },
                {
                    "conditionId": "c_pa",
                    "question": "Player A: Anytime Touchdown",
                    "groupItemTitle": "Player A",
                    "sportsMarketType": "anytime_touchdowns",
                    "outcomes": '["Yes", "No"]',
                    "outcomePrices": '["0.05", "0.95"]',
                    "clobTokenIds": '["t_pa_y", "t_pa_n"]',
                    "bestBid": 0.04,
                    "bestAsk": 0.06,
                    "volumeNum": 10.0,
                    "closed": False,
                },
                {
                    "conditionId": "c_pb",
                    "question": "Will Player B score a touchdown?",
                    "groupItemTitle": "Player B",
                    "sportsMarketType": "anytime_touchdowns",
                    "outcomes": '["Yes", "No"]',
                    "outcomePrices": '["0.05", "0.95"]',
                    "clobTokenIds": '["t_pb_y", "t_pb_n"]',
                    "bestBid": 0.04,
                    "bestAsk": 0.06,
                    "volumeNum": 10.0,
                    "closed": False,
                },
            ],
        }
    ]
    p_quotes, p_idx = parsers.parse_polymarket_events(poly_payload, captured_at_utc=ts, resolver=resolver)
    assert {r["source_market_id"] for r in p_quotes} == {"c_real"}
    assert p_quotes[0]["gsis_id"] == "00-0038543"
    assert set(p_idx) == {"t_real_y", "t_real_n"}


def test_build_silver_markets_carries_forward_ws_bbo_across_batches(tmp_path: Path) -> None:
    inc_lake = store.LakeStore(tmp_path / "inc")
    full_lake = store.LakeStore(tmp_path / "full")
    seed_silver_nfl(inc_lake, include_kc_la=False)
    seed_silver_nfl(full_lake, include_kc_la=False)

    t_gamma = datetime(2026, 12, 6, 16, 59, 0, tzinfo=UTC)
    t1 = datetime(2026, 12, 6, 17, 0, 0, tzinfo=UTC)
    t2 = datetime(2026, 12, 6, 17, 0, 5, tzinfo=UTC)
    t3 = datetime(2026, 12, 6, 17, 1, 0, tzinfo=UTC)
    t4 = datetime(2026, 12, 6, 17, 1, 5, tzinfo=UTC)
    t5 = datetime(2026, 12, 6, 17, 2, 0, tzinfo=UTC)
    t6 = datetime(2026, 12, 6, 18, 5, 0, tzinfo=UTC)

    poly_ev = polymarket_event(
        "0xsp1",
        "Spread: Bills (-8.5)",
        "spreads",
        '["0.52", "0.48"]',
        '["tok_yes", "tok_no"]',
        0.51,
        0.53,
        5000.0,
        line=-8.5,
    )
    batch_t1 = {
        "schema_version": 1,
        "source": "polymarket",
        "flushed_at_utc": t1.isoformat(),
        "events": [
            {
                "event_type": "book",
                "asset_id": "tok_yes",
                "market": "0xsp1",
                "bids": [{"price": "0.50", "size": "100"}],
                "asks": [{"price": "0.52", "size": "80"}],
                "timestamp": int(t1.timestamp() * 1000),
            }
        ],
    }
    batch_t2 = {
        "schema_version": 1,
        "source": "polymarket",
        "flushed_at_utc": t2.isoformat(),
        "events": [
            {
                "event_type": "last_trade_price",
                "asset_id": "tok_yes",
                "price": "0.52",
                "timestamp": int(t2.timestamp() * 1000),
            },
            {
                "event_type": "last_trade_price",
                "asset_id": "tok_no",
                "price": "0.49",
                "timestamp": int(t2.timestamp() * 1000),
            },
        ],
    }
    batch_t3 = {
        "schema_version": 1,
        "source": "polymarket",
        "flushed_at_utc": t3.isoformat(),
        "events": [
            {
                "event_type": "best_bid_ask",
                "asset_id": "tok_yes",
                "best_bid": "0.60",
                "best_ask": "0.55",
                "timestamp": int(t3.timestamp() * 1000),
            }
        ],
    }
    batch_t4 = {
        "schema_version": 1,
        "source": "polymarket",
        "flushed_at_utc": t4.isoformat(),
        "events": [
            {
                "event_type": "last_trade_price",
                "asset_id": "tok_yes",
                "price": "0.55",
                "timestamp": int(t4.timestamp() * 1000),
            }
        ],
    }
    batch_t5 = {
        "schema_version": 1,
        "source": "polymarket",
        "flushed_at_utc": t5.isoformat(),
        "events": [
            {
                "event_type": "book",
                "asset_id": "tok_yes",
                "market": "0xsp1",
                "bids": [{"price": "0.54", "size": "50"}],
                "asks": [{"price": "0.56", "size": "50"}],
                "timestamp": int(t5.timestamp() * 1000),
            }
        ],
    }
    batch_t6 = {
        "schema_version": 1,
        "source": "polymarket",
        "flushed_at_utc": t6.isoformat(),
        "events": [
            {
                "event_type": "last_trade_price",
                "asset_id": "tok_yes",
                "price": "0.57",
                "timestamp": int(t6.timestamp() * 1000),
            }
        ],
    }

    sp_inc = StreamSpool(inc_lake)
    spool_observation(sp_inc, "c_gamma", "polymarket", "events", poly_ev, t_gamma)
    spool_observation(sp_inc, "c_t1", "polymarket", "ws_market", batch_t1, t1, job="stream")
    compact_market_spool(inc_lake, include_open_hour=True, now_utc=t1 + timedelta(minutes=20))
    assert markets.build_silver_markets_tables(inc_lake).published

    for cid, ts, payload in [
        ("c_t2", t2, batch_t2),
        ("c_t3", t3, batch_t3),
        ("c_t4", t4, batch_t4),
        ("c_t5", t5, batch_t5),
        ("c_t6", t6, batch_t6),
    ]:
        spool_observation(sp_inc, cid, "polymarket", "ws_market", payload, ts, job="stream")
    compact_market_spool(inc_lake, include_open_hour=True, now_utc=t6 + timedelta(minutes=20))
    assert markets.build_silver_markets_tables(inc_lake).published

    sp_full = StreamSpool(full_lake)
    spool_observation(sp_full, "c_gamma", "polymarket", "events", poly_ev, t_gamma)
    for cid, ts, payload in [
        ("c_t1", t1, batch_t1),
        ("c_t2", t2, batch_t2),
        ("c_t3", t3, batch_t3),
        ("c_t4", t4, batch_t4),
        ("c_t5", t5, batch_t5),
        ("c_t6", t6, batch_t6),
    ]:
        spool_observation(sp_full, cid, "polymarket", "ws_market", payload, ts, job="stream")
    compact_market_spool(full_lake, include_open_hour=True, now_utc=t6 + timedelta(minutes=20))
    assert markets.build_silver_markets_tables(full_lake).published

    inc_df = read_silver_market_table(inc_lake, "market_quote")
    full_df = read_silver_market_table(full_lake, "market_quote")
    assert inc_df.equals(full_df)

    by_sel_ts = {(r["selection_key"], r["captured_at_utc"]): r for r in full_df.to_dicts()}
    t2_yes = by_sel_ts[("0:away", t2)]
    assert t2_yes["implied_probability"] == 0.52
    assert t2_yes["bid_price"] == 0.50 and t2_yes["ask_price"] == 0.52
    assert t2_yes["bid_ask_spread"] == pytest.approx(0.02)

    t2_no = by_sel_ts[("1:home", t2)]
    assert t2_no["implied_probability"] == 0.49
    assert t2_no["bid_price"] is None and t2_no["ask_price"] is None and t2_no["bid_ask_spread"] is None

    t4_yes = by_sel_ts[("0:away", t4)]
    assert t4_yes["implied_probability"] == 0.55
    assert t4_yes["bid_price"] is None and t4_yes["ask_price"] is None and t4_yes["bid_ask_spread"] is None

    t6_yes = by_sel_ts[("0:away", t6)]
    assert t6_yes["implied_probability"] == 0.57
    assert t6_yes["bid_price"] is None and t6_yes["ask_price"] is None and t6_yes["bid_ask_spread"] is None
