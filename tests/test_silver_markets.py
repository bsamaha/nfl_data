"""Offline tests for Silver Markets entity resolution, source parsers, boxscore grading, and atomic publication."""

from __future__ import annotations

import json
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import polars as pl

from nfl_lake.bronze.streams.compact import compact_market_spool
from nfl_lake.bronze.streams.spool import StreamSpool
from nfl_lake.platform import store
from nfl_lake.platform.query import connect_lake
from nfl_lake.silver import markets
from nfl_lake.silver.markets import entities, parsers

BUF_NE_KICKOFF = datetime(2026, 12, 6, 18, 0, tzinfo=UTC)
_KC_LA_KICKOFF = datetime(2026, 12, 4, 1, 15, tzinfo=UTC)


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


def spool_observation(
    spool: StreamSpool,
    cid: str,
    src: str,
    ep: str,
    payload: object,
    ts: datetime,
    job: str = "snapshot",
    url: str = "",
    items: int = 1,
) -> None:
    raw = json.dumps(payload).encode("utf-8")
    blob = spool.write_blob_if_new(raw, source_name=src, endpoint_name=ep, first_seen_utc=ts)
    spool.record_observation(
        cycle_id=cid,
        source_name=src,
        endpoint_name=ep,
        job_name=job,
        request_url=url or f"https://example.invalid/{src}/{ep}",
        request_key=f"{src}_{ep}_{cid}",
        captured_at_utc=ts,
        http_status=200,
        not_modified=False,
        payload_sha256=blob.payload_sha256,
        previous_sha256=None,
        wire_bytes=len(raw),
        raw_byte_length=len(raw),
        elapsed_ms=5.0,
        completeness_status="complete",
        item_count=items,
    )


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

    ev_rows, q_rows = parsers.parse_bovada_coupon(_sample_bovada_payload(), captured_at_utc=ts, resolver=resolver)
    assert len(ev_rows) == 2 and all(row["game_id"] is not None for row in ev_rows)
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
    k_ev, k_q, k_s = parsers.parse_kalshi_markets(
        {"markets": [kalshi_market(t, ti, b, a, **ex) for t, ti, b, a, ex in kal_specs]},
        captured_at_utc=ts,
        resolver=resolver,
    )
    assert (len(k_ev), len(k_q), len(k_s)) == (3, 3, 1)
    assert k_s[0]["game_id"] == "2026_13_KC_LA" and k_s[0]["settlement_value"] == 1.0
    assert [r["game_period"] for r in k_q if r["source_market_id"].startswith("KXNFL2QSPREAD")] == ["second_quarter"]

    ob = parsers.parse_kalshi_orderbook(
        {"orderbook_fp": {"yes_dollars": [["0.79", "100"]], "no_dollars": [["0.19", "200"]]}},
        ticker="KXNFLGAME-26DEC06BUFNE-BUF",
        captured_at_utc=ts,
        resolver=resolver,
    )
    assert ob is not None and abs(ob["bid_price"] - 0.79) < 1e-9 and abs(ob["ask_price"] - 0.81) < 1e-9
    assert abs(ob["bid_ask_spread"] - 0.02) < 1e-9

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
    p_ev, p_q, p_s, p_idx = parsers.parse_polymarket_events(poly_ev, captured_at_utc=ts, resolver=resolver)
    assert len(p_ev) == 1 and len(p_s) == 0
    by_side = {r["selection_side"]: r for r in p_q}
    assert by_side["away"]["line_value"] == -8.5 and by_side["home"]["line_value"] == 8.5

    books = parsers.parse_polymarket_books(
        [{"asset_id": "tok_yes", "bids": [{"price": "0.51", "size": "50"}], "asks": [{"price": "0.53", "size": "40"}]}],
        captured_at_utc=ts,
        token_index=p_idx,
    )
    assert len(books) == 1 and books[0]["game_id"] == "2026_13_BUF_NE" and abs(books[0]["bid_ask_spread"] - 0.02) < 1e-9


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
    kal_ob = {"orderbook_fp": {"yes_dollars": [["0.80", "50"]], "no_dollars": [["0.19", "60"]]}}

    spool_observation(spool, "c1", "bovada", "coupon", _sample_bovada_payload(), ts_pre, items=2)
    spool_observation(spool, "c2", "kalshi", "markets", kal_mkts, ts_pre)
    spool_observation(
        spool,
        "c3",
        "kalshi",
        "orderbook",
        kal_ob,
        ts_pre,
        "depth",
        "https://example.invalid/markets/KXNFLGAME-26DEC06BUFNE-BUF/orderbook",
    )
    compact_market_spool(lake, include_open_hour=True, now_utc=datetime(2026, 12, 3, 21, 0, tzinfo=UTC))

    dry = markets.build_silver_markets_tables(lake, dry_run=True)
    assert not dry.published and dry.dry_run and not (lake.silver_markets_dir / "market_quote.parquet").exists()

    summary = markets.build_silver_markets_tables(lake, dry_run=False)
    assert summary.published and not summary.check_report.errors
    assert all((lake.silver_markets_dir / f"{n}.parquet").is_file() for n in markets.SILVER_MARKET_TABLE_NAMES)
    assert markets.find_silver_markets_damage(lake) is None and markets.silver_markets_needs_rebuild(lake) is None
    assert markets.verify_silver_markets_tables(lake, deep=True) == (4, [])

    bov_graded = pl.read_parquet(lake.silver_markets_dir / "market_settlement.parquet").filter(
        (pl.col("source_name") == "bovada") & (pl.col("settlement_source") == "silver_nfl_boxscore")
    )
    assert bov_graded.height == 2
    by_sel = {r["selection_key"]: r for r in bov_graded.to_dicts()}
    assert by_sel["over:275.5"]["settlement_value"] == 1.0 and by_sel["over:275.5"]["graded_stat_value"] == 285.0
    assert by_sel["under:275.5"]["settlement_value"] == 0.0

    first_hashes = {
        n: store.compute_file_sha256(lake.silver_markets_dir / f"{n}.parquet")
        for n in markets.SILVER_MARKET_TABLE_NAMES
    }
    markets.build_silver_markets_tables(lake, dry_run=False)
    assert {
        n: store.compute_file_sha256(lake.silver_markets_dir / f"{n}.parquet")
        for n in markets.SILVER_MARKET_TABLE_NAMES
    } == first_hashes

    with connect_lake(lake.root_dir) as con:
        assert con.execute("SELECT COUNT(*) FROM silver.market_event").fetchall()[0][0] >= 3
        assert con.execute("SELECT COUNT(*) FROM silver.market_quote").fetchall()[0][0] > 10

    assert len(store.hash_silver_markets_code()) == 64 and len(store.hash_gold_market_signals_code()) == 64
    assert all("bronze/streams" not in p.as_posix() for p in store.SILVER_MARKETS_CODE_PATHS())
    assert all("bronze/streams" not in p.as_posix() for p in store.GOLD_MARKET_SIGNALS_CODE_PATHS())
