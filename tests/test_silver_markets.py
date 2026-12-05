"""Offline tests for Silver Markets entity resolution, source parsers, boxscore grading, and atomic publication."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import polars as pl

from nfl_lake.bronze.streams.compact import compact_market_spool
from nfl_lake.bronze.streams.spool import StreamSpool
from nfl_lake.platform.query import connect_lake
from nfl_lake.platform.store import (
    GOLD_MARKET_SIGNALS_CODE_PATHS,
    SILVER_MARKETS_CODE_PATHS,
    LakeStore,
    compute_file_sha256,
    hash_gold_market_signals_code,
    hash_silver_markets_code,
)
from nfl_lake.silver.markets import (
    SILVER_MARKET_TABLE_NAMES,
    build_silver_markets_tables,
    find_silver_markets_damage,
    silver_markets_needs_rebuild,
    verify_silver_markets_tables,
)
from nfl_lake.silver.markets.entities import (
    EntityResolver,
    normalize_player_name,
    normalize_team_code,
    split_concatenated_teams,
)
from nfl_lake.silver.markets.parsers import (
    american_to_decimal,
    parse_american_odds,
    parse_bovada_coupon,
    parse_kalshi_markets,
    parse_kalshi_orderbook,
    parse_polymarket_books,
    parse_polymarket_events,
    shin_devig_two_way,
)


def _seed_silver_nfl(lake: LakeStore) -> None:
    lake.silver_nfl_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {
            "game_id": ["2026_13_BUF_NE", "2026_13_KC_LA"],
            "season": [2026, 2026],
            "week": [13, 13],
            "away_team": ["BUF", "KC"],
            "home_team": ["NE", "LA"],
            "away_score": [None, 27],
            "home_score": [None, 24],
            "kickoff_utc": [
                datetime(2026, 12, 6, 18, 0, tzinfo=UTC),
                datetime(2026, 12, 4, 1, 15, tzinfo=UTC),
            ],
        }
    ).write_parquet(lake.silver_nfl_dir / "game.parquet")

    pl.DataFrame(
        {
            "gsis_id": ["00-0034857", "00-0037809", "00-0041106", "00-0033873"],
            "full_name": ["Josh Allen", "Chig Okonkwo", "C.J. Williams", "Patrick Mahomes"],
            "football_name": ["Josh", "Chigoziem", "C.J.", "Patrick"],
            "first_name": ["Joshua", "Chigoziem", "Christian", "Patrick"],
            "last_name": ["Allen", "Okonkwo", "Williams", "Mahomes"],
            "latest_team": ["BUF", "NE", "NE", "KC"],
            "last_season": [2026, 2026, 2026, 2026],
        }
    ).write_parquet(lake.silver_nfl_dir / "player.parquet")

    pl.DataFrame(
        {
            "season": [2026, 2026, 2026, 2026],
            "week": [13, 13, 13, 13],
            "team": ["BUF", "NE", "NE", "KC"],
            "gsis_id": ["00-0034857", "00-0037809", "00-0041106", "00-0033873"],
            "full_name": ["Josh Allen", "Chig Okonkwo", "C.J. Williams", "Patrick Mahomes"],
        }
    ).write_parquet(lake.silver_nfl_dir / "player_week_availability.parquet")

    pl.DataFrame(
        {
            "game_id": ["2026_13_KC_LA"],
            "gsis_id": ["00-0033873"],
            "passing_yards": [285.0],
            "passing_tds": [2.0],
            "passing_interceptions": [1.0],
            "rushing_yards": [24.0],
            "receiving_yards": [0.0],
            "receptions": [0.0],
            "rushing_tds": [0.0],
            "receiving_tds": [0.0],
        }
    ).write_parquet(lake.silver_nfl_dir / "player_game.parquet")


def _sample_bovada_payload(*, allen_line: str = "245.5", allen_over: str = "-115") -> list[dict]:
    return [
        {
            "events": [
                {
                    "id": "bov_buf_ne",
                    "description": "Buffalo Bills @ New England Patriots",
                    "link": "/football/nfl/buffalo-bills-new-england-patriots",
                    "startTime": int(datetime(2026, 12, 6, 18, 0, tzinfo=UTC).timestamp() * 1000),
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
                                            "id": "o_ml_a",
                                            "description": "Buffalo Bills",
                                            "type": "A",
                                            "status": "O",
                                            "price": {"american": "-400", "decimal": "1.25"},
                                        },
                                        {
                                            "id": "o_ml_h",
                                            "description": "New England Patriots",
                                            "type": "H",
                                            "status": "O",
                                            "price": {"american": "+320", "decimal": "4.20"},
                                        },
                                    ],
                                },
                                {
                                    "id": "m_sp",
                                    "description": "Point Spread",
                                    "period": {"description": "Game"},
                                    "outcomes": [
                                        {
                                            "id": "o_sp_a",
                                            "description": "Buffalo Bills",
                                            "type": "A",
                                            "status": "O",
                                            "price": {"american": "-110", "handicap": "-8.5"},
                                        },
                                        {
                                            "id": "o_sp_h",
                                            "description": "New England Patriots",
                                            "type": "H",
                                            "status": "O",
                                            "price": {"american": "-110", "handicap": "8.5"},
                                        },
                                    ],
                                },
                                {
                                    "id": "m_tot",
                                    "description": "Total",
                                    "period": {"description": "Game"},
                                    "outcomes": [
                                        {
                                            "id": "o_tot_o",
                                            "description": "Over",
                                            "type": "O",
                                            "status": "O",
                                            "price": {"american": "-110", "handicap": "44.5"},
                                        },
                                        {
                                            "id": "o_tot_u",
                                            "description": "Under",
                                            "type": "U",
                                            "status": "O",
                                            "price": {"american": "-110", "handicap": "44.5"},
                                        },
                                    ],
                                },
                            ],
                        },
                        {
                            "description": "Passing Yards",
                            "markets": [
                                {
                                    "id": "m_allen_py",
                                    "description": "Total Passing Yards - Josh Allen (BUF)",
                                    "period": {"description": "Game"},
                                    "outcomes": [
                                        {
                                            "id": "o_ap_o",
                                            "description": "Over",
                                            "type": "O",
                                            "status": "O",
                                            "price": {"american": allen_over, "handicap": allen_line},
                                        },
                                        {
                                            "id": "o_ap_u",
                                            "description": "Under",
                                            "type": "U",
                                            "status": "O",
                                            "price": {"american": "-115", "handicap": allen_line},
                                        },
                                    ],
                                },
                                {
                                    "id": "m_allen_py_1q",
                                    "description": "Total Passing Yards - Josh Allen (BUF)",
                                    "period": {"description": "1st Quarter"},
                                    "outcomes": [
                                        {
                                            "id": "o_ap_1q",
                                            "description": "Over",
                                            "type": "O",
                                            "status": "O",
                                            "price": {"american": "-110", "handicap": "55.5"},
                                        }
                                    ],
                                },
                                {
                                    "id": "m_allen_alt",
                                    "description": "Alternate Passing Yards - Josh Allen (BUF)",
                                    "period": {"description": "Game"},
                                    "outcomes": [
                                        {
                                            "id": "o_alt_300",
                                            "description": "300+ Yards",
                                            "type": "O",
                                            "status": "O",
                                            "price": {"american": "+210"},
                                        }
                                    ],
                                },
                            ],
                        },
                        {
                            "description": "Passing Props",
                            "markets": [
                                {
                                    "id": "m_allen_int",
                                    "description": "Total Interceptions Thrown - Josh Allen (BUF)",
                                    "period": {"description": "Game"},
                                    "outcomes": [
                                        {
                                            "id": "o_int_o",
                                            "description": "Over",
                                            "type": "O",
                                            "status": "O",
                                            "price": {"american": "EVEN", "handicap": "0.5"},
                                        },
                                        {
                                            "id": "o_int_u",
                                            "description": "Under",
                                            "type": "U",
                                            "status": "O",
                                            "price": {"american": "-130", "handicap": "0.5"},
                                        },
                                    ],
                                }
                            ],
                        },
                        {
                            "description": "Receiving Props",
                            "markets": [
                                {
                                    "id": "m_chig_rec",
                                    "description": "Total Receptions - Chigoziem Okonkwo (NE)",
                                    "period": {"description": "Game"},
                                    "outcomes": [
                                        {
                                            "id": "o_chig_o",
                                            "description": "Over",
                                            "type": "O",
                                            "status": "O",
                                            "price": {"american": "EVEN", "handicap": "3.5"},
                                        },
                                        {
                                            "id": "o_chig_u",
                                            "description": "Under",
                                            "type": "U",
                                            "status": "O",
                                            "price": {"american": "-130", "handicap": "3.5"},
                                        },
                                    ],
                                }
                            ],
                        },
                        {
                            "description": "TD Scorer Props",
                            "markets": [
                                {
                                    "id": "m_atd",
                                    "description": "Anytime Touchdown Scorer",
                                    "period": {"description": "Game"},
                                    "outcomes": [
                                        {
                                            "id": "o_cj_atd",
                                            "description": "CJ Williams (NE)",
                                            "status": "O",
                                            "price": {"american": "+450"},
                                        },
                                        {
                                            "id": "o_cj_1h",
                                            "description": "CJ Williams (NE) - 1H",
                                            "status": "O",
                                            "price": {"american": "+800"},
                                        },
                                        {
                                            "id": "o_def_atd",
                                            "description": "Houston Texas Defense",
                                            "status": "O",
                                            "price": {"american": "+600"},
                                        },
                                        {
                                            "id": "o_notd",
                                            "description": "No Touchdown Scorer",
                                            "status": "O",
                                            "price": {"american": "+5000"},
                                        },
                                    ],
                                },
                                {
                                    "id": "m_2td",
                                    "description": "Player to Score 2 or More Touchdowns",
                                    "period": {"description": "Game"},
                                    "outcomes": [
                                        {
                                            "id": "o_allen_2td",
                                            "description": "Josh Allen (BUF)",
                                            "status": "O",
                                            "price": {"american": "+450"},
                                        }
                                    ],
                                },
                            ],
                        },
                    ],
                },
                {
                    "id": "bov_kc_la",
                    "description": "Kansas City Chiefs @ Los Angeles Rams",
                    "link": "/football/nfl/kc-la",
                    "startTime": int(datetime(2026, 12, 4, 1, 15, tzinfo=UTC).timestamp() * 1000),
                    "competitors": [
                        {"name": "Kansas City Chiefs", "home": False},
                        {"name": "Los Angeles Rams", "home": True},
                    ],
                    "displayGroups": [
                        {
                            "description": "Passing Yards",
                            "markets": [
                                {
                                    "id": "m_mahomes_py",
                                    "description": "Total Passing Yards - Patrick Mahomes (KC)",
                                    "period": {"description": "Game"},
                                    "outcomes": [
                                        {
                                            "id": "o_mp_o",
                                            "description": "Over",
                                            "type": "O",
                                            "status": "O",
                                            "price": {"american": "-110", "handicap": "275.5"},
                                        },
                                        {
                                            "id": "o_mp_u",
                                            "description": "Under",
                                            "type": "U",
                                            "status": "O",
                                            "price": {"american": "-110", "handicap": "275.5"},
                                        },
                                    ],
                                }
                            ],
                        }
                    ],
                },
            ]
        }
    ]


def test_odds_devig_and_entity_helpers(tmp_path: Path) -> None:
    assert parse_american_odds("EVEN") == 100
    assert parse_american_odds("-110") == -110
    assert parse_american_odds("+250") == 250
    assert parse_american_odds("bad") is None
    assert parse_american_odds(50) is None
    assert abs(american_to_decimal(100) - 2.0) < 1e-12
    assert abs(american_to_decimal(-200) - 1.5) < 1e-12

    p0, p1 = shin_devig_two_way(1.0 / american_to_decimal(-110), 1.0 / american_to_decimal(-110))
    assert abs(p0 - 0.5) < 1e-9
    assert abs(p1 - 0.5) < 1e-9
    assert abs(p0 + p1 - 1.0) < 1e-12

    assert normalize_team_code("JAC") == "JAX"
    assert normalize_team_code("LAR") == "LA"
    assert normalize_team_code("Houston Texas") == "HOU"
    assert split_concatenated_teams("KCLAR") == ("KC", "LA")
    assert split_concatenated_teams("BUFNE") == ("BUF", "NE")
    assert split_concatenated_teams("TENJAC") == ("TEN", "JAX")
    assert normalize_player_name("C.J. Williams Jr.") == normalize_player_name("CJ Williams")

    lake = LakeStore(tmp_path)
    _seed_silver_nfl(lake)
    resolver = EntityResolver.from_silver_nfl_dir(lake.silver_nfl_dir)
    game = resolver.resolve_game("BUF", "NE", datetime(2026, 12, 6, 18, 0, tzinfo=UTC))
    assert game is not None
    assert game.game_id == "2026_13_BUF_NE"

    chig_id, chig_team, _ = resolver.resolve_player("Chigoziem Okonkwo", team="NE", game=game)
    assert chig_id == "00-0037809"
    assert chig_team == "NE"

    cj_id, cj_team, _ = resolver.resolve_player("CJ Williams", team="NE", game=game)
    assert cj_id == "00-0041106"
    assert cj_team == "NE"


def test_source_parsers_handle_quirks(tmp_path: Path) -> None:
    lake = LakeStore(tmp_path)
    _seed_silver_nfl(lake)
    resolver = EntityResolver.from_silver_nfl_dir(lake.silver_nfl_dir)
    ts = datetime(2026, 12, 5, 16, 0, tzinfo=UTC)

    ev_rows, q_rows = parse_bovada_coupon(_sample_bovada_payload(), captured_at_utc=ts, resolver=resolver)
    assert len(ev_rows) == 2
    assert all(row["game_id"] is not None for row in ev_rows)

    int_over = [r for r in q_rows if r["prop_stat"] == "passing_interceptions" and r["selection_side"] == "over"]
    assert len(int_over) == 1
    assert int_over[0]["american_odds"] == 100
    assert int_over[0]["gsis_id"] == "00-0034857"
    assert int_over[0]["vig_free_probability"] is not None

    chig_rows = [r for r in q_rows if r["gsis_id"] == "00-0037809"]
    assert len(chig_rows) == 2

    cj_1h = [r for r in q_rows if r["gsis_id"] == "00-0041106" and r["game_period"] == "first_half"]
    assert len(cj_1h) == 1

    def_rows = [r for r in q_rows if r["market_type"] == "team_prop" and r["team"] == "HOU"]
    assert len(def_rows) == 1
    no_td_rows = [r for r in q_rows if r["market_type"] == "game_prop"]
    assert len(no_td_rows) == 1

    kalshi_payload = {
        "markets": [
            {
                "ticker": "KXNFLGAME-26DEC06BUFNE-BUF",
                "event_ticker": "KXNFLGAME-26DEC06BUFNE",
                "title": "Buffalo at New England Winner",
                "yes_bid_dollars": "0.79",
                "yes_ask_dollars": "0.81",
                "volume_fp": "12500.0",
                "open_interest_fp": "4000.0",
                "status": "active",
            },
            {
                "ticker": "KXNFL2QSPREAD-26DEC06BUFNE-BUF4",
                "event_ticker": "KXNFL2QSPREAD-26DEC06BUFNE",
                "title": "Buffalo wins 2Q by over 3.5",
                "yes_bid_dollars": "0.40",
                "yes_ask_dollars": "0.44",
                "status": "active",
            },
            {
                "ticker": "KXNFLGAME-26DEC03KCLAR-KC",
                "event_ticker": "KXNFLGAME-26DEC03KCLAR",
                "title": "Kansas City at Los Angeles R Winner",
                "yes_bid_dollars": "0.55",
                "yes_ask_dollars": "0.57",
                "status": "settled",
                "result": "yes",
                "updated_time": "2026-12-04T05:00:00Z",
            },
        ]
    }
    k_ev, k_q, k_s = parse_kalshi_markets(kalshi_payload, captured_at_utc=ts, resolver=resolver)
    assert len(k_ev) == 3
    assert len(k_q) == 3
    assert len(k_s) == 1
    assert k_s[0]["game_id"] == "2026_13_KC_LA"
    assert k_s[0]["settlement_value"] == 1.0
    q2_rows = [r for r in k_q if r["source_market_id"].startswith("KXNFL2QSPREAD")]
    assert q2_rows[0]["game_period"] == "second_quarter"

    ob_row = parse_kalshi_orderbook(
        {"orderbook_fp": {"yes_dollars": [["0.79", "100"]], "no_dollars": [["0.19", "200"]]}},
        ticker="KXNFLGAME-26DEC06BUFNE-BUF",
        captured_at_utc=ts,
        resolver=resolver,
    )
    assert ob_row is not None
    assert abs(ob_row["bid_price"] - 0.79) < 1e-9
    assert abs(ob_row["ask_price"] - 0.81) < 1e-9
    assert abs(ob_row["bid_ask_spread"] - 0.02) < 1e-9

    poly_payload = [
        {
            "id": "poly_ev_1",
            "slug": "nfl-buf-ne-2026-12-06",
            "title": "Bills vs Patriots",
            "startTime": "2026-12-06T18:00:00Z",
            "markets": [
                {
                    "conditionId": "0xsp1",
                    "question": "Spread: Bills (-8.5)",
                    "sportsMarketType": "spreads",
                    "line": -8.5,
                    "outcomes": '["Bills", "Patriots"]',
                    "outcomePrices": '["0.52", "0.48"]',
                    "clobTokenIds": '["tok_yes", "tok_no"]',
                    "bestBid": 0.51,
                    "bestAsk": 0.53,
                    "volumeNum": 5000.0,
                    "closed": False,
                }
            ],
        }
    ]
    p_ev, p_q, p_s, p_idx = parse_polymarket_events(poly_payload, captured_at_utc=ts, resolver=resolver)
    assert len(p_ev) == 1
    assert len(p_s) == 0
    by_side = {r["selection_side"]: r for r in p_q}
    assert by_side["away"]["line_value"] == -8.5
    assert by_side["home"]["line_value"] == 8.5

    books = parse_polymarket_books(
        [{"asset_id": "tok_yes", "bids": [{"price": "0.51", "size": "50"}], "asks": [{"price": "0.53", "size": "40"}]}],
        captured_at_utc=ts,
        token_index=p_idx,
    )
    assert len(books) == 1
    assert books[0]["game_id"] == "2026_13_BUF_NE"
    assert abs(books[0]["bid_ask_spread"] - 0.02) < 1e-9


def test_build_silver_markets_end_to_end_and_code_hash_isolation(tmp_path: Path) -> None:
    lake = LakeStore(tmp_path)
    _seed_silver_nfl(lake)

    spool = StreamSpool(lake)
    ts_pre = datetime(2026, 12, 3, 20, 0, tzinfo=UTC)
    bov_bytes = json.dumps(_sample_bovada_payload()).encode("utf-8")
    kal_bytes = json.dumps(
        {
            "markets": [
                {
                    "ticker": "KXNFLGAME-26DEC06BUFNE-BUF",
                    "event_ticker": "KXNFLGAME-26DEC06BUFNE",
                    "title": "Buffalo at New England Winner",
                    "yes_bid_dollars": "0.80",
                    "yes_ask_dollars": "0.81",
                    "volume_fp": "10000.0",
                    "status": "active",
                }
            ]
        }
    ).encode("utf-8")
    ob_bytes = json.dumps({"orderbook_fp": {"yes_dollars": [["0.80", "50"]], "no_dollars": [["0.19", "60"]]}}).encode(
        "utf-8"
    )

    for cycle_id, src, ep, job, url, key, raw, items in (
        ("c1", "bovada", "coupon", "snapshot", "https://example.invalid/bovada", "bovada_coupon", bov_bytes, 2),
        (
            "c2",
            "kalshi",
            "markets",
            "snapshot",
            "https://example.invalid/kalshi/markets",
            "kalshi_markets",
            kal_bytes,
            1,
        ),
        (
            "c3",
            "kalshi",
            "orderbook",
            "depth",
            "https://example.invalid/markets/KXNFLGAME-26DEC06BUFNE-BUF/orderbook",
            "kalshi_ob_buf",
            ob_bytes,
            1,
        ),
    ):
        blob = spool.write_blob_if_new(raw, source_name=src, endpoint_name=ep, first_seen_utc=ts_pre)
        spool.record_observation(
            cycle_id=cycle_id,
            source_name=src,
            endpoint_name=ep,
            job_name=job,
            request_url=url,
            request_key=key,
            captured_at_utc=ts_pre,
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
    compact_market_spool(lake, include_open_hour=True, now_utc=datetime(2026, 12, 3, 21, 0, tzinfo=UTC))

    dry_summary = build_silver_markets_tables(lake, dry_run=True)
    assert not dry_summary.published
    assert dry_summary.dry_run
    assert not (lake.silver_markets_dir / "market_quote.parquet").exists()

    summary = build_silver_markets_tables(lake, dry_run=False)
    assert summary.published
    assert not summary.check_report.errors
    for table_name in SILVER_MARKET_TABLE_NAMES:
        assert (lake.silver_markets_dir / f"{table_name}.parquet").is_file()

    assert find_silver_markets_damage(lake) is None
    assert silver_markets_needs_rebuild(lake) is None

    checked, errors = verify_silver_markets_tables(lake, deep=True)
    assert checked == 4
    assert not errors

    settlements = pl.read_parquet(lake.silver_markets_dir / "market_settlement.parquet")
    bov_graded = settlements.filter(
        (pl.col("source_name") == "bovada") & (pl.col("settlement_source") == "silver_nfl_boxscore")
    )
    assert bov_graded.height == 2
    by_sel = {r["selection_key"]: r for r in bov_graded.to_dicts()}
    assert by_sel["over:275.5"]["settlement_value"] == 1.0
    assert by_sel["over:275.5"]["graded_stat_value"] == 285.0
    assert by_sel["under:275.5"]["settlement_value"] == 0.0

    first_hashes = {
        name: compute_file_sha256(lake.silver_markets_dir / f"{name}.parquet") for name in SILVER_MARKET_TABLE_NAMES
    }
    build_silver_markets_tables(lake, dry_run=False)
    second_hashes = {
        name: compute_file_sha256(lake.silver_markets_dir / f"{name}.parquet") for name in SILVER_MARKET_TABLE_NAMES
    }
    assert first_hashes == second_hashes

    with connect_lake(lake.root_dir) as con:
        event_count = con.execute("SELECT COUNT(*) FROM silver.market_event").fetchall()[0][0]
        quote_count = con.execute("SELECT COUNT(*) FROM silver.market_quote").fetchall()[0][0]
    assert event_count >= 3
    assert quote_count > 10

    assert len(hash_silver_markets_code()) == 64
    assert len(hash_gold_market_signals_code()) == 64
    assert all("bronze/streams" not in p.as_posix() for p in SILVER_MARKETS_CODE_PATHS())
    assert all("bronze/streams" not in p.as_posix() for p in GOLD_MARKET_SIGNALS_CODE_PATHS())
