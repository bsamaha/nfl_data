"""Offline Bronze-to-Silver market parsers for Bovada, Kalshi, and Polymarket NFL payloads."""

from __future__ import annotations

import json
import math
import re
from collections import defaultdict
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any

from nfl_lake.silver.markets.entities import (
    EntityResolver,
    extract_player_and_team,
    normalize_team_code,
    split_concatenated_teams,
)

_MONTH_MAP: dict[str, int] = {
    "JAN": 1,
    "FEB": 2,
    "MAR": 3,
    "APR": 4,
    "MAY": 5,
    "JUN": 6,
    "JUL": 7,
    "AUG": 8,
    "SEP": 9,
    "OCT": 10,
    "NOV": 11,
    "DEC": 12,
}

_BOVADA_PLAYER_PROP_PREFIXES: tuple[tuple[str, str, bool], ...] = (
    ("total passing yards -", "passing_yards", False),
    ("alternate passing yards -", "passing_yards", True),
    ("total passing touchdowns -", "passing_tds", False),
    ("alternate passing touchdowns -", "passing_tds", True),
    ("total passing attempts -", "passing_attempts", False),
    ("total pass attempts -", "passing_attempts", False),
    ("total completions -", "passing_completions", False),
    ("total passing completions -", "passing_completions", False),
    ("alternate passing completions -", "passing_completions", True),
    ("total interceptions thrown -", "passing_interceptions", False),
    ("total interceptions -", "passing_interceptions", False),
    ("total passing interceptions -", "passing_interceptions", False),
    ("total passing & rushing yards o/u -", "passing_rushing_yards", False),
    ("total rushing & receiving yards -", "rushing_receiving_yards", False),
    ("alternate rushing & receiving yards -", "rushing_receiving_yards", True),
    ("total rushing yards -", "rushing_yards", False),
    ("alternate rushing yards -", "rushing_yards", True),
    ("total rushing attempts -", "rushing_attempts", False),
    ("total carries -", "rushing_attempts", False),
    ("total receiving yards -", "receiving_yards", False),
    ("alternate receiving yards -", "receiving_yards", True),
    ("total receptions -", "receptions", False),
    ("alternate receptions -", "receptions", True),
)

_MILESTONE_PLUS_PATTERN = re.compile(r"(?:to record\s+)?(\d+(?:\.\d+)?)\+\s*", re.IGNORECASE)
_PERIOD_SUFFIX_PATTERN = re.compile(r"\s*-\s*(1h|2h|1q|2q|3q|4q)\s*$", re.IGNORECASE)
_KALSHI_MATCHUP_PATTERN = re.compile(r"^(KXNFL[A-Z0-9]+)-(\d{2})([A-Z]{3})(\d{2})([A-Z]{4,6})(?:-(.*))?$")
_KALSHI_PLAYER_TITLE_PATTERN = re.compile(r"^(.+?):\s*(\d+(?:\.\d+)?)\+\s+(.+?)(?:\s*\(protected\))?$", re.IGNORECASE)
_POLY_SLUG_GAME_PATTERN = re.compile(r"^nfl-([a-z]{2,3})-([a-z]{2,3})-(\d{4}-\d{2}-\d{2})(?:-(.+))?$")
_POLY_PROP_OU_PATTERN = re.compile(r"^(.+?):\s*([A-Za-z\s]+?)\s+O/U\s+(\d+(?:\.\d+)?)$", re.IGNORECASE)
_POLY_FIRST_TD_PATTERN = re.compile(r"^will\s+(.+?)\s+score\s+the\s+first\s+touchdown\??$", re.IGNORECASE)
_POLY_ANYTIME_TD_PATTERN = re.compile(r"^will\s+(.+?)\s+score\s+a\s+touchdown\??$", re.IGNORECASE)

_POLY_SPORTS_MARKET_MAP: dict[str, tuple[str, str | None, str]] = {
    "moneyline": ("moneyline", None, "game"),
    "spreads": ("spread", None, "game"),
    "totals": ("total", None, "game"),
    "first_half_moneyline": ("moneyline", None, "first_half"),
    "second_half_moneyline": ("moneyline", None, "second_half"),
    "first_half_spreads": ("spread", None, "first_half"),
    "second_half_spreads": ("spread", None, "second_half"),
    "first_half_totals": ("total", None, "first_half"),
    "second_half_totals": ("total", None, "second_half"),
    "passing_yards": ("player_prop", "passing_yards", "game"),
    "passing_touchdowns": ("player_prop", "passing_tds", "game"),
    "rushing_yards": ("player_prop", "rushing_yards", "game"),
    "receiving_yards": ("player_prop", "receiving_yards", "game"),
    "receptions": ("player_prop", "receptions", "game"),
    "anytime_touchdown": ("player_prop", "anytime_td", "game"),
    "first_touchdown": ("player_prop", "first_td", "game"),
    "team_totals": ("team_prop", "team_total", "game"),
}


def parse_american_odds(raw: object) -> int | None:
    """Parse American odds including Bovada's `'EVEN'` string into an integer."""
    if raw is None or isinstance(raw, bool):
        return None
    text = str(raw).strip().upper()
    if not text:
        return None
    if text in {"EVEN", "EV"}:
        return 100
    try:
        value = int(float(text))
    except ValueError:
        return None
    if abs(value) < 100:
        return None
    return value


def american_to_decimal(american: int) -> float:
    """Convert American odds (`<= -100` or `>= +100`) to decimal odds."""
    if american > 0:
        return 1.0 + american / 100.0
    return 1.0 + 100.0 / abs(american)


def decimal_to_implied_probability(decimal_odds: float) -> float | None:
    """Convert decimal odds (`>= 1.0`) to raw implied probability in `[0.0, 1.0]`."""
    if not math.isfinite(decimal_odds) or decimal_odds < 1.0:
        return None
    return 1.0 / decimal_odds


def shin_devig_two_way(prob_a: float, prob_b: float) -> tuple[float, float]:
    """De-vig a two-way probability pair via Shin (1993) bisection (exact to `1e-12`)."""
    total = prob_a + prob_b
    if total <= 0.0:
        return 0.5, 0.5
    if total <= 1.0 + 1e-12:
        return prob_a / total, prob_b / total
    lo = 0.0
    hi = 1.0 - 1e-9
    for _ in range(48):
        mid = 0.5 * (lo + hi)
        denom = 2.0 * (1.0 - mid)
        pa = (math.sqrt(mid * mid + 4.0 * (1.0 - mid) * prob_a * prob_a / total) - mid) / denom
        pb = (math.sqrt(mid * mid + 4.0 * (1.0 - mid) * prob_b * prob_b / total) - mid) / denom
        if pa + pb > 1.0:
            lo = mid
        else:
            hi = mid
    z = 0.5 * (lo + hi)
    denom = 2.0 * (1.0 - z)
    fair_a = (math.sqrt(z * z + 4.0 * (1.0 - z) * prob_a * prob_a / total) - z) / denom
    fair_b = (math.sqrt(z * z + 4.0 * (1.0 - z) * prob_b * prob_b / total) - z) / denom
    fair_sum = fair_a + fair_b
    return fair_a / fair_sum, fair_b / fair_sum


def _safe_float(raw: object) -> float | None:
    if raw is None or isinstance(raw, bool):
        return None
    try:
        value = float(str(raw).strip())
    except ValueError:
        return None
    return value if math.isfinite(value) else None


def _parse_utc(raw: object) -> datetime | None:
    if raw is None:
        return None
    if isinstance(raw, datetime):
        return raw.replace(tzinfo=UTC) if raw.tzinfo is None else raw.astimezone(UTC)
    if isinstance(raw, (int, float)) and not isinstance(raw, bool):
        seconds = float(raw) / 1000.0 if abs(float(raw)) > 1e11 else float(raw)
        try:
            return datetime.fromtimestamp(seconds, tz=UTC)
        except OSError, OverflowError, ValueError:
            return None
    if isinstance(raw, str) and raw.strip():
        try:
            parsed = datetime.fromisoformat(raw.strip())
        except ValueError:
            return None
        return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)
    return None


def _parse_json_list(raw: object) -> list[Any]:
    if isinstance(raw, list):
        return raw
    if isinstance(raw, str) and raw.strip().startswith("["):
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            return []
        return parsed if isinstance(parsed, list) else []
    return []


def _bovada_game_period(period_obj: object, market_desc: str, outcome_desc: str = "") -> str:
    p_desc = ""
    if isinstance(period_obj, Mapping):
        p_desc = str(period_obj.get("description") or "").strip().lower()
    if p_desc in {"first half", "1st half"}:
        return "first_half"
    if p_desc in {"second half", "2nd half"}:
        return "second_half"
    if p_desc in {"1st quarter", "first quarter"}:
        return "first_quarter"
    if p_desc and p_desc not in {"game", "match", "regulation"}:
        return "other"
    for text in (market_desc, outcome_desc):
        suffix_match = _PERIOD_SUFFIX_PATTERN.search(text.strip())
        if suffix_match is not None:
            tag = suffix_match.group(1).lower()
            if tag == "1h":
                return "first_half"
            if tag == "2h":
                return "second_half"
            if tag == "1q":
                return "first_quarter"
            return "other"
    return "game"


def _is_pre_kickoff(captured_at_utc: datetime, kickoff_utc: datetime | None) -> bool | None:
    if kickoff_utc is None:
        return None
    return captured_at_utc < kickoff_utc


def parse_bovada_coupon(
    payload: object,
    *,
    captured_at_utc: datetime,
    resolver: EntityResolver,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Parse one Bovada NFL coupon JSON payload into `(event_rows, quote_rows)`."""
    if not isinstance(payload, list):
        return [], []

    event_rows: list[dict[str, Any]] = []
    quote_rows: list[dict[str, Any]] = []

    for group in payload:
        if not isinstance(group, Mapping):
            continue
        for event in group.get("events") or ():
            if not isinstance(event, Mapping):
                continue
            source_event_id = str(event.get("id") or "").strip()
            if not source_event_id:
                continue
            event_title = str(event.get("description") or "").strip()
            event_slug = str(event.get("link") or "").strip() or None
            start_utc = _parse_utc(event.get("startTime"))

            away_raw: str | None = None
            home_raw: str | None = None
            competitors = event.get("competitors")
            if isinstance(competitors, list):
                for comp in competitors:
                    if not isinstance(comp, Mapping):
                        continue
                    c_name = str(comp.get("name") or "").strip()
                    if comp.get("home") is True:
                        home_raw = c_name
                    elif comp.get("home") is False:
                        away_raw = c_name
            if (away_raw is None or home_raw is None) and " @ " in event_title:
                left, right = event_title.split(" @ ", 1)
                away_raw = away_raw or left.strip()
                home_raw = home_raw or right.strip()

            away_team = normalize_team_code(away_raw)
            home_team = normalize_team_code(home_raw)
            game = resolver.resolve_game(away_team, home_team, start_utc)
            kickoff_utc = game.kickoff_utc if game is not None else start_utc

            event_rows.append(
                {
                    "source_name": "bovada",
                    "source_event_id": source_event_id,
                    "event_scope": "game" if (away_team and home_team) else "other",
                    "event_title": event_title,
                    "event_slug": event_slug,
                    "game_id": game.game_id if game else None,
                    "season": game.season if game else None,
                    "week": game.week if game else None,
                    "away_team": game.away_team if game else away_team,
                    "home_team": game.home_team if game else home_team,
                    "kickoff_utc": kickoff_utc,
                    "first_captured_at_utc": captured_at_utc,
                    "latest_captured_at_utc": captured_at_utc,
                    "entity_match_state": "matched_game" if game else "unmatched_game",
                }
            )

            for display_group in event.get("displayGroups") or ():
                if not isinstance(display_group, Mapping):
                    continue
                dg_name = str(display_group.get("description") or "").strip()
                dg_lower = dg_name.lower()
                for market in display_group.get("markets") or ():
                    if not isinstance(market, Mapping):
                        continue
                    source_market_id = str(market.get("id") or "").strip()
                    market_desc = str(market.get("description") or "").strip()
                    market_lower = market_desc.lower()
                    outcomes = market.get("outcomes")
                    if not source_market_id or not isinstance(outcomes, list) or not outcomes:
                        continue

                    period_obj = market.get("period")
                    base_period = _bovada_game_period(period_obj, market_desc)
                    parsed_market = _classify_bovada_market(dg_lower, market_desc, market_lower)
                    if parsed_market is None:
                        continue
                    market_type, prop_stat, is_alternate, header_player, header_team = parsed_market

                    pending: list[dict[str, Any]] = []
                    for out in outcomes:
                        if not isinstance(out, Mapping):
                            continue
                        if str(out.get("status") or "O").upper() != "O":
                            continue
                        out_desc = str(out.get("description") or "").strip()
                        price_obj = out.get("price")
                        if not isinstance(price_obj, Mapping):
                            continue
                        american = parse_american_odds(price_obj.get("american"))
                        dec_raw = _safe_float(price_obj.get("decimal"))
                        decimal_odds = (
                            dec_raw
                            if (dec_raw is not None and dec_raw >= 1.0)
                            else (american_to_decimal(american) if american is not None else None)
                        )
                        if decimal_odds is None:
                            continue
                        implied_prob = decimal_to_implied_probability(decimal_odds)
                        if implied_prob is None:
                            continue

                        out_period = _bovada_game_period(period_obj, market_desc, out_desc)
                        effective_period = out_period if out_period != "game" else base_period
                        line_val = _safe_float(price_obj.get("handicap"))
                        out_type = str(out.get("type") or "").strip().upper()
                        player_name = header_player
                        team_code = header_team
                        selection_side = "other"

                        row_market_type = market_type
                        if market_type in {"moneyline", "spread"}:
                            team_code = normalize_team_code(out_desc)
                            if out_type == "H" or (game and team_code == game.home_team):
                                selection_side = "home"
                            elif out_type == "A" or (game and team_code == game.away_team):
                                selection_side = "away"
                            selection_key = selection_side if line_val is None else f"{selection_side}:{line_val:g}"
                        elif market_type in {"total", "team_prop"}:
                            if out_type == "O" or out_desc.lower().startswith("over"):
                                selection_side = "over"
                            elif out_type == "U" or out_desc.lower().startswith("under"):
                                selection_side = "under"
                            selection_key = selection_side if line_val is None else f"{selection_side}:{line_val:g}"
                        elif prop_stat in {"anytime_td", "two_plus_tds", "three_plus_tds", "first_td"}:
                            cleaned_out = _PERIOD_SUFFIX_PATTERN.sub("", out_desc).strip()
                            player_name, parsed_team = extract_player_and_team(cleaned_out)
                            team_code = parsed_team or team_code
                            selection_side = "yes"
                            line_val = (
                                0.5
                                if prop_stat in {"anytime_td", "first_td"}
                                else (1.5 if prop_stat == "two_plus_tds" else 2.5)
                            )
                            selection_key = str(out.get("id") or f"{player_name}:{prop_stat}").strip()
                            lower_player = (player_name or "").strip().lower()
                            if lower_player in {"no touchdown scorer", "no td scorer"}:
                                row_market_type = "game_prop"
                                player_name = None
                            elif lower_player.endswith((" defense", " defense/st", " d/st")):
                                row_market_type = "team_prop"
                                stripped_team = re.sub(
                                    r"\s+(?:defense/st|defense|d/st)$", "", player_name or "", flags=re.IGNORECASE
                                ).strip()
                                team_code = normalize_team_code(stripped_team) or team_code
                                player_name = None
                        else:
                            if out_type == "O" or out_desc.lower().startswith("over"):
                                selection_side = "over"
                            elif out_type == "U" or out_desc.lower().startswith("under"):
                                selection_side = "under"
                            if line_val is None:
                                milestone = _MILESTONE_PLUS_PATTERN.search(out_desc)
                                if milestone is not None:
                                    if selection_side == "other":
                                        selection_side = "over"
                                    line_val = float(milestone.group(1)) - 0.5
                            if selection_side in {"over", "under"} and line_val is not None:
                                selection_key = f"{selection_side}:{line_val:g}"
                            else:
                                selection_key = str(out.get("id") or out_desc).strip()

                        gsis_id: str | None = None
                        match_state = "not_applicable"
                        if row_market_type == "player_prop" and player_name:
                            gsis_id, resolved_team, match_state = resolver.resolve_player(
                                player_name, team=team_code, game=game
                            )
                            if resolved_team:
                                team_code = resolved_team

                        pending.append(
                            {
                                "source_name": "bovada",
                                "source_event_id": source_event_id,
                                "source_market_id": source_market_id,
                                "selection_key": selection_key,
                                "captured_at_utc": captured_at_utc,
                                "game_id": game.game_id if game else None,
                                "season": game.season if game else None,
                                "week": game.week if game else None,
                                "kickoff_utc": kickoff_utc,
                                "team": team_code,
                                "gsis_id": gsis_id,
                                "player_name": player_name,
                                "entity_match_state": match_state,
                                "market_type": row_market_type,
                                "prop_stat": prop_stat,
                                "game_period": effective_period,
                                "is_alternate": is_alternate,
                                "selection_side": selection_side,
                                "line_value": line_val,
                                "american_odds": american,
                                "decimal_odds": decimal_odds,
                                "implied_probability": implied_prob,
                                "vig_free_probability": None,
                                "bid_price": None,
                                "ask_price": None,
                                "bid_ask_spread": None,
                                "volume_usd": None,
                                "open_interest_contracts": None,
                                "is_pre_kickoff": _is_pre_kickoff(captured_at_utc, kickoff_utc),
                            }
                        )

                    _apply_two_way_shin_devig(pending)
                    quote_rows.extend(pending)

    return event_rows, quote_rows


def _classify_bovada_market(
    dg_lower: str,
    market_desc: str,
    market_lower: str,
) -> tuple[str, str | None, bool, str | None, str | None] | None:
    is_alt_group = "alternate" in dg_lower
    if market_lower == "moneyline":
        return "moneyline", None, is_alt_group, None, None
    if market_lower in {"point spread", "spread"}:
        return "spread", None, is_alt_group, None, None
    if market_lower in {"total", "total points"}:
        return "total", None, is_alt_group, None, None
    if market_lower.startswith("total points -"):
        team_part = market_desc.split("-", 1)[1].strip()
        team_code = normalize_team_code(team_part)
        if team_code:
            return "team_prop", "team_total", is_alt_group, None, team_code
    if market_lower == "anytime touchdown scorer":
        return "player_prop", "anytime_td", False, None, None
    if market_lower in {
        "player to score 2 or more touchdowns",
        "to score 2 or more touchdowns",
        "2+ touchdowns",
        "to score 2+ touchdowns",
    }:
        return "player_prop", "two_plus_tds", True, None, None
    if market_lower in {
        "player to score 3 or more touchdowns",
        "to score 3 or more touchdowns",
        "3+ touchdowns",
        "to score 3+ touchdowns",
    }:
        return "player_prop", "three_plus_tds", True, None, None
    if market_lower == "first touchdown scorer":
        return "player_prop", "first_td", False, None, None

    for prefix, prop_stat, is_alt in _BOVADA_PLAYER_PROP_PREFIXES:
        if market_lower.startswith(prefix):
            tail = market_desc[len(prefix) :].strip()
            player_name, team_code = extract_player_and_team(tail)
            if player_name:
                return "player_prop", prop_stat, is_alt or is_alt_group, player_name, team_code
    return None


def _apply_two_way_shin_devig(rows: list[dict[str, Any]]) -> None:
    by_line: dict[tuple[str, float | None], list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        side = row["selection_side"]
        if side in {"over", "under"}:
            by_line[("ou", row["line_value"])].append(row)
        elif side in {"home", "away"}:
            abs_line = abs(row["line_value"]) if row["line_value"] is not None else None
            by_line[("ah", abs_line)].append(row)
    for pair in by_line.values():
        if len(pair) == 2 and pair[0]["selection_side"] != pair[1]["selection_side"]:
            p0 = pair[0]["implied_probability"]
            p1 = pair[1]["implied_probability"]
            if p0 is not None and p1 is not None:
                f0, f1 = shin_devig_two_way(p0, p1)
                pair[0]["vig_free_probability"] = f0
                pair[1]["vig_free_probability"] = f1


def _parse_kalshi_ticker_matchup(ticker: str) -> tuple[str, datetime | None, str | None, str | None, str | None]:
    match = _KALSHI_MATCHUP_PATTERN.match(ticker.strip().upper())
    if match is None:
        prefix = ticker.split("-", 1)[0].upper()
        return prefix, None, None, None, None
    series_code, yy, mon, dd, teams_raw, tail = match.groups()
    month_num = _MONTH_MAP.get(mon)
    hint_dt: datetime | None = None
    if month_num is not None:
        try:
            hint_dt = datetime(2000 + int(yy), month_num, int(dd), 18, 0, tzinfo=UTC)
        except ValueError:
            hint_dt = None
    team_pair = split_concatenated_teams(teams_raw)
    if team_pair is None:
        return series_code, hint_dt, None, None, tail
    return series_code, hint_dt, team_pair[0], team_pair[1], tail


def _classify_kalshi_series(series_code: str, title: str) -> tuple[str, str | None, str, bool]:
    upper = series_code.upper()
    is_alt = upper.endswith("PROT")
    base = upper.removesuffix("PROT")
    game_period = "game"
    if "1H" in base:
        game_period = "first_half"
    elif "2H" in base:
        game_period = "second_half"
    elif "1Q" in base:
        game_period = "first_quarter"
    elif "2Q" in base:
        game_period = "second_quarter"
    elif "3Q" in base:
        game_period = "third_quarter"
    elif "4Q" in base:
        game_period = "fourth_quarter"

    if base in {"KXNFLGAME", "KXNFL1HGAME", "KXNFL2HGAME"}:
        return "moneyline", None, game_period, is_alt
    if "SPREAD" in base:
        return "spread", None, game_period, is_alt
    if "TEAMTOTAL" in base:
        return "team_prop", "team_total", game_period, is_alt
    if "TEAMSACK" in base:
        return "team_prop", "team_sacks", game_period, is_alt
    if "TOTAL" in base:
        return "total", None, game_period, is_alt or ("PRECISE" in base)
    if "PASSYDS" in base:
        return "player_prop", "passing_yards", game_period, is_alt
    if "PASSTD" in base:
        return "player_prop", "passing_tds", game_period, is_alt
    if "RSHYDS" in base or "RUSHYDS" in base:
        return "player_prop", "rushing_yards", game_period, is_alt
    if "RECYDS" in base:
        return "player_prop", "receiving_yards", game_period, is_alt
    if base in {"KXNFLREC", "KXNFLRECEPTIONS"}:
        return "player_prop", "receptions", game_period, is_alt
    if "FIRSTTD" in base:
        return "player_prop", "first_td", game_period, is_alt
    if "ANYTD" in base or base == "KXNFLTD":
        prop = "two_plus_tds" if "2+" in title else "anytime_td"
        return "player_prop", prop, game_period, is_alt
    return "future", None, game_period, is_alt


def parse_kalshi_markets(
    payload: object,
    *,
    captured_at_utc: datetime,
    resolver: EntityResolver,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """Parse one Kalshi `/markets` payload into `(event_rows, quote_rows, settlement_rows)`."""
    if not isinstance(payload, Mapping):
        return [], [], []
    markets = payload.get("markets")
    if not isinstance(markets, list):
        return [], [], []

    events_by_id: dict[str, dict[str, Any]] = {}
    quote_rows: list[dict[str, Any]] = []
    settlement_rows: list[dict[str, Any]] = []

    for market in markets:
        if not isinstance(market, Mapping):
            continue
        ticker = str(market.get("ticker") or "").strip()
        if not ticker:
            continue
        event_ticker = str(market.get("event_ticker") or ticker.rsplit("-", 1)[0]).strip()
        title = str(market.get("title") or "").strip()
        series_code, hint_dt, away_team, home_team, tail = _parse_kalshi_ticker_matchup(ticker)
        close_utc = _parse_utc(market.get("close_time") or market.get("expected_expiration_time"))
        game = resolver.resolve_game(away_team, home_team, hint_dt or close_utc)
        kickoff_utc = game.kickoff_utc if game is not None else hint_dt
        market_type, prop_stat, game_period, is_alt = _classify_kalshi_series(series_code, title)
        event_scope = "game" if (away_team and home_team) else "season_future"
        if event_scope == "season_future":
            market_type = "future"

        if event_ticker not in events_by_id:
            events_by_id[event_ticker] = {
                "source_name": "kalshi",
                "source_event_id": event_ticker,
                "event_scope": event_scope,
                "event_title": title,
                "event_slug": None,
                "game_id": game.game_id if game else None,
                "season": game.season if game else None,
                "week": game.week if game else None,
                "away_team": game.away_team if game else away_team,
                "home_team": game.home_team if game else home_team,
                "kickoff_utc": kickoff_utc,
                "first_captured_at_utc": captured_at_utc,
                "latest_captured_at_utc": captured_at_utc,
                "entity_match_state": (
                    "matched_game"
                    if game
                    else ("season_future" if event_scope == "season_future" else "unmatched_game")
                ),
            }

        yes_bid = _safe_float(market.get("yes_bid_dollars"))
        yes_ask = _safe_float(market.get("yes_ask_dollars"))
        last_price = _safe_float(market.get("last_price_dollars"))
        if yes_bid is not None and not (0.0 <= yes_bid <= 1.0):
            yes_bid = None
        if yes_ask is not None and not (0.0 <= yes_ask <= 1.0):
            yes_ask = None
        if yes_bid is not None and yes_ask is not None and yes_bid > yes_ask:
            yes_bid, yes_ask = None, None

        spread = (yes_ask - yes_bid) if (yes_bid is not None and yes_ask is not None) else None
        mid_prob = (
            0.5 * (yes_bid + yes_ask)
            if (yes_bid is not None and yes_ask is not None and (yes_bid > 0.0 or yes_ask < 1.0))
            else (last_price if (last_price is not None and 0.0 <= last_price <= 1.0) else None)
        )
        volume_usd = _safe_float(market.get("volume_fp"))
        open_interest = _safe_float(market.get("open_interest_fp"))

        team_code: str | None = None
        player_name: str | None = None
        gsis_id: str | None = None
        match_state = "not_applicable"
        line_value: float | None = None
        selection_side = "yes"

        if market_type == "moneyline" and tail:
            team_code = normalize_team_code(tail)
            if game and team_code == game.home_team:
                selection_side = "home"
            elif game and team_code == game.away_team:
                selection_side = "away"
        elif market_type in {"spread", "total", "team_prop"}:
            num_match = re.search(r"over\s+(\d+(?:\.\d+)?)", title, re.IGNORECASE)
            if num_match:
                line_value = float(num_match.group(1))
                selection_side = "over"
            if tail:
                prefix_team = re.match(r"^([A-Z]{2,3})", tail)
                if prefix_team:
                    team_code = normalize_team_code(prefix_team.group(1))
        elif market_type == "player_prop":
            p_match = _KALSHI_PLAYER_TITLE_PATTERN.match(title)
            if p_match:
                player_name = p_match.group(1).strip()
                line_value = float(p_match.group(2)) - 0.5
                selection_side = "over"
            elif ":" in title:
                player_name = title.split(":", 1)[0].strip()
            if player_name:
                gsis_id, team_code, match_state = resolver.resolve_player(player_name, team=team_code, game=game)

        quote_rows.append(
            {
                "source_name": "kalshi",
                "source_event_id": event_ticker,
                "source_market_id": ticker,
                "selection_key": "yes",
                "captured_at_utc": captured_at_utc,
                "game_id": game.game_id if game else None,
                "season": game.season if game else None,
                "week": game.week if game else None,
                "kickoff_utc": kickoff_utc,
                "team": team_code,
                "gsis_id": gsis_id,
                "player_name": player_name,
                "entity_match_state": match_state,
                "market_type": market_type,
                "prop_stat": prop_stat,
                "game_period": game_period,
                "is_alternate": is_alt,
                "selection_side": selection_side,
                "line_value": line_value,
                "american_odds": None,
                "decimal_odds": (1.0 / mid_prob) if (mid_prob is not None and mid_prob > 0.0) else None,
                "implied_probability": mid_prob,
                "vig_free_probability": mid_prob,
                "bid_price": yes_bid,
                "ask_price": yes_ask,
                "bid_ask_spread": spread,
                "volume_usd": volume_usd,
                "open_interest_contracts": open_interest,
                "is_pre_kickoff": _is_pre_kickoff(captured_at_utc, kickoff_utc),
            }
        )

        status_str = str(market.get("status") or "").strip().lower()
        result_str = str(market.get("result") or "").strip().lower()
        if status_str in {"settled", "finalized"} and result_str in {"yes", "no"}:
            settlement_rows.append(
                {
                    "source_name": "kalshi",
                    "source_event_id": event_ticker,
                    "source_market_id": ticker,
                    "selection_key": "yes",
                    "game_id": game.game_id if game else None,
                    "season": game.season if game else None,
                    "week": game.week if game else None,
                    "team": team_code,
                    "gsis_id": gsis_id,
                    "market_type": market_type,
                    "prop_stat": prop_stat,
                    "line_value": line_value,
                    "settlement_source": "exchange_settled",
                    "settlement_value": 1.0 if result_str == "yes" else 0.0,
                    "graded_stat_value": None,
                    "settled_at_utc": _parse_utc(market.get("updated_time")) or close_utc or captured_at_utc,
                }
            )

    return list(events_by_id.values()), quote_rows, settlement_rows


def parse_kalshi_orderbook(
    payload: object,
    *,
    ticker: str,
    captured_at_utc: datetime,
    resolver: EntityResolver,
) -> dict[str, Any] | None:
    """Parse one Kalshi `/orderbook` (`orderbook_fp`) payload into a `silver.market_orderbook` row."""
    if not isinstance(payload, Mapping):
        return None
    book = payload.get("orderbook_fp") or payload.get("orderbook")
    if not isinstance(book, Mapping):
        return None

    def _parse_levels(raw_levels: object) -> list[tuple[float, float]]:
        levels: list[tuple[float, float]] = []
        if not isinstance(raw_levels, list):
            return levels
        for item in raw_levels:
            if not isinstance(item, list) or len(item) < 2:
                continue
            price = _safe_float(item[0])
            size = _safe_float(item[1])
            if price is None or size is None or size <= 0.0:
                continue
            if price > 1.0:
                price = price / 100.0
            if 0.0 <= price <= 1.0:
                levels.append((price, size))
        return levels

    # Kalshi returns resting YES bids and resting NO bids; YES asks are implicit `1.0 - NO bid`.
    yes_bids = sorted(_parse_levels(book.get("yes_dollars") or book.get("yes")), key=lambda x: x[0], reverse=True)
    no_bids = sorted(_parse_levels(book.get("no_dollars") or book.get("no")), key=lambda x: x[0], reverse=True)
    yes_asks = sorted([(1.0 - p, qty) for p, qty in no_bids], key=lambda x: x[0])

    best_bid = yes_bids[0][0] if yes_bids else None
    best_ask = yes_asks[0][0] if yes_asks else None
    if best_bid is not None and best_ask is not None and best_bid > best_ask:
        best_bid, best_ask = None, None
    midpoint = 0.5 * (best_bid + best_ask) if (best_bid is not None and best_ask is not None) else None
    spread = (best_ask - best_bid) if (best_bid is not None and best_ask is not None) else None

    top3_bid_usd = sum(p * q for p, q in yes_bids[:3])
    top3_ask_usd = sum(p * q for p, q in yes_asks[:3])
    total_depth_usd = sum(p * q for p, q in yes_bids) + sum(p * q for p, q in yes_asks)

    _, hint_dt, away_team, home_team, _ = _parse_kalshi_ticker_matchup(ticker)
    game = resolver.resolve_game(away_team, home_team, hint_dt)
    kickoff_utc = game.kickoff_utc if game is not None else hint_dt
    event_ticker = ticker.rsplit("-", 1)[0] if "-" in ticker else None

    return {
        "source_name": "kalshi",
        "source_event_id": event_ticker,
        "source_market_id": ticker,
        "token_side": "yes",
        "captured_at_utc": captured_at_utc,
        "game_id": game.game_id if game else None,
        "season": game.season if game else None,
        "week": game.week if game else None,
        "kickoff_utc": kickoff_utc,
        "bid_price": best_bid,
        "ask_price": best_ask,
        "midpoint_probability": midpoint,
        "bid_ask_spread": spread,
        "bid_level_count": len(yes_bids),
        "ask_level_count": len(yes_asks),
        "top3_bid_depth_usd": top3_bid_usd,
        "top3_ask_depth_usd": top3_ask_usd,
        "total_book_depth_usd": total_depth_usd,
        "is_pre_kickoff": _is_pre_kickoff(captured_at_utc, kickoff_utc),
    }


def parse_polymarket_events(
    payload: object,
    *,
    captured_at_utc: datetime,
    resolver: EntityResolver,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]], dict[str, dict[str, Any]]]:
    """Parse one Polymarket Gamma `/events` page into `(events, quotes, settlements, token_index)`."""
    if isinstance(payload, Mapping):
        events = payload.get("events")
    else:
        events = payload
    if not isinstance(events, list):
        return [], [], [], {}

    event_rows: list[dict[str, Any]] = []
    quote_rows: list[dict[str, Any]] = []
    settlement_rows: list[dict[str, Any]] = []
    token_index: dict[str, dict[str, Any]] = {}

    for event in events:
        if not isinstance(event, Mapping):
            continue
        source_event_id = str(event.get("id") or "").strip()
        if not source_event_id:
            continue
        slug = str(event.get("slug") or "").strip().lower()
        title = str(event.get("title") or "").strip()
        start_utc = _parse_utc(event.get("startTime") or event.get("endDate"))

        away_team: str | None = None
        home_team: str | None = None
        slug_match = _POLY_SLUG_GAME_PATTERN.match(slug)
        if slug_match is not None:
            away_team = normalize_team_code(slug_match.group(1))
            home_team = normalize_team_code(slug_match.group(2))
            if start_utc is None:
                start_utc = _parse_utc(f"{slug_match.group(3)}T18:00:00Z")

        game = resolver.resolve_game(away_team, home_team, start_utc)
        kickoff_utc = game.kickoff_utc if game is not None else start_utc
        event_scope = (
            "game" if slug_match is not None else ("season_future" if slug.startswith("pro-football-") else "other")
        )

        event_rows.append(
            {
                "source_name": "polymarket",
                "source_event_id": source_event_id,
                "event_scope": event_scope,
                "event_title": title,
                "event_slug": slug or None,
                "game_id": game.game_id if game else None,
                "season": game.season if game else None,
                "week": game.week if game else None,
                "away_team": game.away_team if game else away_team,
                "home_team": game.home_team if game else home_team,
                "kickoff_utc": kickoff_utc,
                "first_captured_at_utc": captured_at_utc,
                "latest_captured_at_utc": captured_at_utc,
                "entity_match_state": (
                    "matched_game"
                    if game
                    else ("season_future" if event_scope == "season_future" else "unmatched_game")
                ),
            }
        )

        for market in event.get("markets") or ():
            if not isinstance(market, Mapping):
                continue
            source_market_id = str(market.get("conditionId") or market.get("id") or "").strip()
            if not source_market_id:
                continue
            question = str(market.get("question") or "").strip()
            group_item = str(market.get("groupItemTitle") or "").strip()
            sports_type = str(market.get("sportsMarketType") or "").strip().lower()
            outcomes = [str(o).strip() for o in _parse_json_list(market.get("outcomes"))]
            prices = [_safe_float(p) for p in _parse_json_list(market.get("outcomePrices"))]
            tokens = [str(t).strip() for t in _parse_json_list(market.get("clobTokenIds")) if str(t).strip()]

            market_type, prop_stat, game_period = _POLY_SPORTS_MARKET_MAP.get(
                sports_type,
                ("future" if event_scope == "season_future" else "binary_contract", None, "game"),
            )
            line_value = _safe_float(market.get("line"))
            player_name: str | None = None
            team_code: str | None = None
            gsis_id: str | None = None
            match_state = "not_applicable"

            first_td_match = _POLY_FIRST_TD_PATTERN.match(question)
            anytime_td_match = _POLY_ANYTIME_TD_PATTERN.match(question)
            ou_match = _POLY_PROP_OU_PATTERN.match(question)
            if first_td_match is not None:
                market_type, prop_stat = "player_prop", "first_td"
                player_name = group_item or first_td_match.group(1).strip()
                line_value = 0.5
            elif anytime_td_match is not None:
                market_type, prop_stat = "player_prop", "anytime_td"
                player_name = group_item or anytime_td_match.group(1).strip()
                line_value = 0.5
            elif ou_match is not None and market_type == "player_prop":
                player_name = ou_match.group(1).strip()
                if line_value is None:
                    line_value = _safe_float(ou_match.group(3))

            if market_type == "player_prop" and player_name:
                gsis_id, team_code, match_state = resolver.resolve_player(player_name, team=team_code, game=game)

            best_bid = _safe_float(market.get("bestBid"))
            best_ask = _safe_float(market.get("bestAsk"))
            if best_bid is not None and not (0.0 <= best_bid <= 1.0):
                best_bid = None
            if best_ask is not None and not (0.0 <= best_ask <= 1.0):
                best_ask = None
            if best_bid is not None and best_ask is not None and best_bid > best_ask:
                best_bid, best_ask = None, None
            spread = (best_ask - best_bid) if (best_bid is not None and best_ask is not None) else None
            volume_usd = _safe_float(market.get("volumeNum"))
            if volume_usd is None:
                volume_usd = _safe_float(market.get("volume"))

            for token_idx, token_id in enumerate(tokens):
                token_index[token_id] = {
                    "source_event_id": source_event_id,
                    "source_market_id": source_market_id,
                    "token_side": "yes" if token_idx == 0 else "no",
                    "game_id": game.game_id if game else None,
                    "season": game.season if game else None,
                    "week": game.week if game else None,
                    "kickoff_utc": kickoff_utc,
                }

            for idx, outcome_text in enumerate(outcomes):
                prob = prices[idx] if idx < len(prices) else None
                if prob is not None and not (0.0 <= prob <= 1.0):
                    prob = None
                out_lower = outcome_text.lower()
                sel_team = team_code
                if out_lower in {"yes", "no", "over", "under"}:
                    selection_side = out_lower
                else:
                    parsed_team = normalize_team_code(outcome_text)
                    if parsed_team:
                        sel_team = parsed_team
                        if game and parsed_team == game.home_team:
                            selection_side = "home"
                        elif game and parsed_team == game.away_team:
                            selection_side = "away"
                        else:
                            selection_side = "other"
                    else:
                        selection_side = "other"
                sel_key = f"{idx}:{selection_side}"
                row_line = (
                    -line_value if (market_type == "spread" and line_value is not None and idx == 1) else line_value
                )
                row_bid = best_bid if idx == 0 else ((1.0 - best_ask) if best_ask is not None else None)
                row_ask = best_ask if idx == 0 else ((1.0 - best_bid) if best_bid is not None else None)
                if row_bid is not None and row_ask is not None and row_bid > row_ask:
                    row_bid, row_ask = None, None
                row_spread = (row_ask - row_bid) if (row_bid is not None and row_ask is not None) else spread

                quote_rows.append(
                    {
                        "source_name": "polymarket",
                        "source_event_id": source_event_id,
                        "source_market_id": source_market_id,
                        "selection_key": sel_key,
                        "captured_at_utc": captured_at_utc,
                        "game_id": game.game_id if game else None,
                        "season": game.season if game else None,
                        "week": game.week if game else None,
                        "kickoff_utc": kickoff_utc,
                        "team": sel_team,
                        "gsis_id": gsis_id,
                        "player_name": player_name,
                        "entity_match_state": match_state,
                        "market_type": market_type,
                        "prop_stat": prop_stat,
                        "game_period": game_period,
                        "is_alternate": False,
                        "selection_side": selection_side,
                        "line_value": row_line,
                        "american_odds": None,
                        "decimal_odds": (1.0 / prob) if (prob is not None and prob > 0.0) else None,
                        "implied_probability": prob,
                        "vig_free_probability": prob,
                        "bid_price": row_bid,
                        "ask_price": row_ask,
                        "bid_ask_spread": row_spread,
                        "volume_usd": volume_usd,
                        "open_interest_contracts": None,
                        "is_pre_kickoff": _is_pre_kickoff(captured_at_utc, kickoff_utc),
                    }
                )

                if bool(market.get("closed", False)) and prob is not None and prob in {0.0, 1.0} and idx == 0:
                    settlement_rows.append(
                        {
                            "source_name": "polymarket",
                            "source_event_id": source_event_id,
                            "source_market_id": source_market_id,
                            "selection_key": sel_key,
                            "game_id": game.game_id if game else None,
                            "season": game.season if game else None,
                            "week": game.week if game else None,
                            "team": sel_team,
                            "gsis_id": gsis_id,
                            "market_type": market_type,
                            "prop_stat": prop_stat,
                            "line_value": line_value,
                            "settlement_source": "exchange_settled",
                            "settlement_value": prob,
                            "graded_stat_value": None,
                            "settled_at_utc": _parse_utc(market.get("closedTime") or event.get("endDate"))
                            or captured_at_utc,
                        }
                    )

    return event_rows, quote_rows, settlement_rows, token_index


def parse_polymarket_books(
    payload: object,
    *,
    captured_at_utc: datetime,
    token_index: Mapping[str, Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Parse one Polymarket CLOB `POST /books` batch into `silver.market_orderbook` rows."""
    if isinstance(payload, Mapping):
        books = payload.get("books") if isinstance(payload.get("books"), list) else [payload]
    elif isinstance(payload, list):
        books = payload
    else:
        return []

    rows: list[dict[str, Any]] = []
    for book in books:
        if not isinstance(book, Mapping):
            continue
        asset_id = str(book.get("asset_id") or "").strip()
        market_id = str(book.get("market") or "").strip()
        meta = token_index.get(asset_id, {})
        source_market_id = str(meta.get("source_market_id") or market_id or asset_id).strip()
        if not source_market_id:
            continue

        bids: list[tuple[float, float]] = []
        for level in book.get("bids") or ():
            if isinstance(level, Mapping):
                p = _safe_float(level.get("price"))
                s = _safe_float(level.get("size"))
                if p is not None and s is not None and s > 0.0 and 0.0 <= p <= 1.0:
                    bids.append((p, s))
        asks: list[tuple[float, float]] = []
        for level in book.get("asks") or ():
            if isinstance(level, Mapping):
                p = _safe_float(level.get("price"))
                s = _safe_float(level.get("size"))
                if p is not None and s is not None and s > 0.0 and 0.0 <= p <= 1.0:
                    asks.append((p, s))

        bids.sort(key=lambda x: x[0], reverse=True)
        asks.sort(key=lambda x: x[0])
        best_bid = bids[0][0] if bids else None
        best_ask = asks[0][0] if asks else None
        if best_bid is not None and best_ask is not None and best_bid > best_ask:
            best_bid, best_ask = None, None
        midpoint = 0.5 * (best_bid + best_ask) if (best_bid is not None and best_ask is not None) else None
        spread = (best_ask - best_bid) if (best_bid is not None and best_ask is not None) else None

        kickoff_utc = meta.get("kickoff_utc")
        rows.append(
            {
                "source_name": "polymarket",
                "source_event_id": meta.get("source_event_id"),
                "source_market_id": source_market_id,
                "token_side": str(meta.get("token_side") or "asset"),
                "captured_at_utc": captured_at_utc,
                "game_id": meta.get("game_id"),
                "season": meta.get("season"),
                "week": meta.get("week"),
                "kickoff_utc": kickoff_utc,
                "bid_price": best_bid,
                "ask_price": best_ask,
                "midpoint_probability": midpoint,
                "bid_ask_spread": spread,
                "bid_level_count": len(bids),
                "ask_level_count": len(asks),
                "top3_bid_depth_usd": sum(p * q for p, q in bids[:3]),
                "top3_ask_depth_usd": sum(p * q for p, q in asks[:3]),
                "total_book_depth_usd": sum(p * q for p, q in bids) + sum(p * q for p, q in asks),
                "is_pre_kickoff": _is_pre_kickoff(captured_at_utc, kickoff_utc),
            }
        )
    return rows
