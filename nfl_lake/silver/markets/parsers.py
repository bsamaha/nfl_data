"""Offline Bronze-to-Silver market parsers for Bovada, Kalshi, and Polymarket NFL payloads."""

from __future__ import annotations

import json
import math
import re
from collections import defaultdict
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from functools import lru_cache
from operator import itemgetter
from typing import Any

from nfl_lake.silver.markets.entities import (
    EntityResolver,
    GameMatch,
    _ensure_utc,
    extract_player_and_team,
    normalize_team_code,
    split_concatenated_teams,
)

_MONTHS = ("JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC")
_MONTH_MAP = {month: idx for idx, month in enumerate(_MONTHS, start=1)}
_TD_LINES = {"anytime_td": 0.5, "first_td": 0.5, "last_td": 0.5, "two_plus_tds": 1.5, "three_plus_tds": 2.5}
_BOVADA_EXACT_MARKETS: dict[str, tuple[str, str | None, bool | None]] = {
    "moneyline": ("moneyline", None, None),
    "point spread": ("spread", None, None),
    "spread": ("spread", None, None),
    "total": ("total", None, None),
    "total points": ("total", None, None),
    "anytime touchdown scorer": ("player_prop", "anytime_td", False),
    "first touchdown scorer": ("player_prop", "first_td", False),
    "last touchdown scorer": ("player_prop", "last_td", False),
}
_BOVADA_PROPS_TEXT = """
passing_yards:passing yards:passing yards; passing_tds:passing touchdowns:passing touchdowns;
passing_attempts:passing attempts|pass attempts:;
passing_completions:completions|passing completions:passing completions;
passing_interceptions:interceptions thrown|interceptions|passing interceptions:;
passing_rushing_yards:passing & rushing yards o/u:;
rushing_receiving_yards:rushing & receiving yards:rushing & receiving yards;
rushing_yards:rushing yards:rushing yards; rushing_attempts:rushing attempts|carries:;
receiving_yards:receiving yards:receiving yards; receptions:receptions:receptions
"""
_BOVADA_PROP_HEADS: dict[str, tuple[str, bool]] = {
    f"{prefix} {phrase.strip()}": (stat.strip(), is_alt)
    for entry in _BOVADA_PROPS_TEXT.split(";")
    if entry.strip()
    for stat, totals, alts in (entry.split(":"),)
    for prefix, group, is_alt in (("total", totals, False), ("alternate", alts, True))
    for phrase in group.split("|")
    if phrase.strip()
}
_BOVADA_PERIOD_TEXT = (
    "first half:first_half;1st half:first_half;second half:second_half;"
    "2nd half:second_half;first quarter:first_quarter;1st quarter:first_quarter"
)
_BOVADA_PERIODS = dict(item.split(":") for item in _BOVADA_PERIOD_TEXT.split(";"))
_BOVADA_SUFFIX_PERIODS = {"1h": "first_half", "2h": "second_half", "1q": "first_quarter"}
_KALSHI_PERIODS_TEXT = (
    "1H:first_half 2H:second_half 1Q:first_quarter 2Q:second_quarter 3Q:third_quarter 4Q:fourth_quarter"
)
_KALSHI_PERIODS = tuple(tuple(item.split(":")) for item in _KALSHI_PERIODS_TEXT.split())
_KALSHI_RULES_TEXT = (
    "SPREAD:spread: TEAMTOTAL:team_prop:team_total TEAMSACK:team_prop:team_sacks TOTAL:total: "
    "PASSYDS:player_prop:passing_yards PASSTD:player_prop:passing_tds RSHYDS:player_prop:rushing_yards "
    "RUSHYDS:player_prop:rushing_yards RECYDS:player_prop:receiving_yards FIRSTTD:player_prop:first_td"
)
_KALSHI_SERIES_RULES = tuple(
    (tok, mtype, stat or None) for item in _KALSHI_RULES_TEXT.split() for tok, mtype, stat in (item.split(":"),)
)
_KALSHI_TD_STATS = {1: "anytime_td", 2: "two_plus_tds", 3: "three_plus_tds", 4: "four_plus_tds"}
_KALSHI_TD_COUNT_RE = re.compile(r"\b(\d+)\+\s")
_POLY_CORE_TYPES = {"moneyline": "moneyline", "spreads": "spread", "totals": "total"}
_POLY_PROPS_TEXT = (
    "passing_yards:passing_yards passing_touchdowns:passing_tds rushing_yards:rushing_yards "
    "receiving_yards:receiving_yards receptions:receptions "
    "anytime_touchdown:anytime_td anytime_touchdowns:anytime_td "
    "first_touchdown:first_td first_touchdowns:first_td "
    "two_plus_touchdowns:two_plus_tds three_plus_touchdowns:three_plus_tds"
)
_POLY_PROP_STATS = dict(item.split(":") for item in _POLY_PROPS_TEXT.split())
_SETTLEMENT_KEYS_TEXT = (
    "source_name source_event_id source_market_id selection_key game_id season week team gsis_id "
    "market_type prop_stat line_value"
)
_SETTLEMENT_KEYS = tuple(_SETTLEMENT_KEYS_TEXT.split())

_BOVADA_MULTI_TD_RE = re.compile(r"^(?:(?:player )?to score ([23]) or more|(?:to score )?([23])\+) touchdowns$")
_TO_SCORE_PREFIX_RE = re.compile(r"^to\s+score\s+(?:first|last|anytime)\s+(?:goal|touchdown)\s+", re.IGNORECASE)
_MILESTONE_PLUS_RE = re.compile(r"(?:to record\s+)?(\d+(?:\.\d+)?)\+\s*", re.IGNORECASE)
_PERIOD_SUFFIX_RE = re.compile(r"\s*-\s*(1h|2h|1q|2q|3q|4q)\s*$", re.IGNORECASE)
_DEFENSE_SUFFIX_RE = re.compile(r"\s+(?:defense/st|defense|d/st)$", re.IGNORECASE)
_OVER_NUMBER_RE = re.compile(r"over\s+(\d+(?:\.\d+)?)", re.IGNORECASE)
_LEADING_TEAM_RE = re.compile(r"^([A-Z]{2,3})")
_KALSHI_MATCHUP_RE = re.compile(r"^(KXNFL[A-Z0-9]+)-(\d{2})([A-Z]{3})(\d{2})([A-Z]{4,6})(?:-(.*))?$")
_KALSHI_PLAYER_TITLE_RE = re.compile(r"^(.+?):\s*(\d+(?:\.\d+)?)\+\s+(.+?)(?:\s*\(protected\))?$", re.IGNORECASE)
_KALSHI_WINS_SPLIT_RE = re.compile(r"\s+wins\s+", re.IGNORECASE)
_POLY_SLUG_GAME_RE = re.compile(r"^nfl-([a-z]{2,3})-([a-z]{2,3})-(\d{4}-\d{2}-\d{2})(?:-(.+))?$")
_POLY_PROP_OU_RE = re.compile(r"^(.+?):\s*([A-Za-z\s]+?)\s+O/U\s+(\d+(?:\.\d+)?)$", re.IGNORECASE)
_POLY_TD_RES = (
    (re.compile(r"^will\s+(.+?)\s+score\s+the\s+first\s+touchdown\??$", re.IGNORECASE), "first_td"),
    (re.compile(r"^will\s+(.+?)\s+score\s+a\s+touchdown\??$", re.IGNORECASE), "anytime_td"),
)


@lru_cache(maxsize=4096)
def parse_american_odds(raw: object) -> int | None:
    """Parse American odds including Bovada's `'EVEN'` string into an integer."""
    if raw is None or isinstance(raw, bool):
        return None
    text = str(raw).strip().upper()
    if text in {"EVEN", "EV"}:
        return 100
    try:
        value = int(float(text))
    except ValueError:
        return None
    return value if abs(value) >= 100 else None


@lru_cache(maxsize=4096)
def american_to_decimal(american: int) -> float:
    """Convert American odds (`<= -100` or `>= +100`) to decimal odds."""
    return 1.0 + (american / 100.0 if american > 0 else 100.0 / abs(american))


def decimal_to_implied_probability(decimal_odds: float) -> float | None:
    """Convert decimal odds (`>= 1.0`) to raw implied probability in `[0.0, 1.0]`."""
    return 1.0 / decimal_odds if math.isfinite(decimal_odds) and decimal_odds >= 1.0 else None


@lru_cache(maxsize=65536)
def shin_devig_two_way(prob_a: float, prob_b: float) -> tuple[float, float]:
    """De-vig a two-way probability pair via Shin (1993) bisection (exact to `1e-12`)."""
    total = prob_a + prob_b
    if total <= 0.0:
        return 0.5, 0.5
    if total <= 1.0 + 1e-12:
        return prob_a / total, prob_b / total

    def _shin(z: float) -> tuple[float, float]:
        denom = 2.0 * (1.0 - z)
        return (
            (math.sqrt(z * z + 4.0 * (1.0 - z) * prob_a * prob_a / total) - z) / denom,
            (math.sqrt(z * z + 4.0 * (1.0 - z) * prob_b * prob_b / total) - z) / denom,
        )

    lo, hi = 0.0, 1.0 - 1e-9
    for _ in range(48):
        mid = 0.5 * (lo + hi)
        pa, pb = _shin(mid)
        lo, hi = (mid, hi) if pa + pb > 1.0 else (lo, mid)
    fair_a, fair_b = _shin(0.5 * (lo + hi))
    fair_sum = fair_a + fair_b
    return fair_a / fair_sum, fair_b / fair_sum


def _text(mapping: Mapping[str, Any], key: str) -> str:
    val = mapping.get(key)
    if type(val) is str:
        return val.strip()
    return str(val).strip() if val else ""


def _safe_float(raw: object, *, unit: bool = False) -> float | None:
    t = type(raw)
    if t is float:
        return raw if math.isfinite(raw) and (not unit or 0.0 <= raw <= 1.0) else None
    if t is int:
        value = float(raw)
        return value if (not unit or 0.0 <= value <= 1.0) else None
    if raw is None or t is bool:
        return None
    try:
        value = float(raw)
    except ValueError, TypeError:
        return None
    return value if math.isfinite(value) and (not unit or 0.0 <= value <= 1.0) else None


def _clean_bid_ask(raw_bid: object, raw_ask: object) -> tuple[float | None, float | None, float | None]:
    bid, ask = _safe_float(raw_bid, unit=True), _safe_float(raw_ask, unit=True)
    if bid is not None and ask is not None:
        return (None, None, None) if bid > ask else (bid, ask, ask - bid)
    return bid, ask, None


@lru_cache(maxsize=8192)
def _parse_utc_str(text: str) -> datetime | None:
    if ("-" in text or ":" in text) and (dt := _ensure_utc(text)) is not None:
        return dt
    try:
        val = float(text)
    except ValueError:
        return _ensure_utc(text)
    if not math.isfinite(val):
        return None
    try:
        return datetime.fromtimestamp(val / 1000.0 if abs(val) > 1e11 else val, tz=UTC)
    except OSError, OverflowError, ValueError:
        return None


def _parse_utc(raw: object) -> datetime | None:
    t = type(raw)
    if t is datetime:
        return raw if raw.tzinfo is UTC else _ensure_utc(raw)
    if t is str:
        return _parse_utc_str(text) if (text := raw.strip()) else None
    if t is int or t is float:
        val = float(raw)
        if not math.isfinite(val):
            return None
        try:
            return datetime.fromtimestamp(val / 1000.0 if abs(val) > 1e11 else val, tz=UTC)
        except OSError, OverflowError, ValueError:
            return None
    return _ensure_utc(raw)


@lru_cache(maxsize=4096)
def _parse_json_str(raw: str) -> tuple[Any, ...]:
    try:
        return tuple(parsed) if raw.strip().startswith("[") and isinstance(parsed := json.loads(raw), list) else ()
    except json.JSONDecodeError:
        return ()


def _parse_json_list(raw: object) -> Sequence[Any]:
    return raw if isinstance(raw, list) else (_parse_json_str(raw) if isinstance(raw, str) else ())


def _team_side(team: str | None, game: GameMatch | None, default: str = "other") -> str:
    return "home" if (game and team == game.home_team) else ("away" if (game and team == game.away_team) else default)


def _ou_side(out_type: str, out_desc: str) -> str:
    lower = out_desc.lower()
    if out_type == "O" or lower.startswith("over"):
        return "over"
    return "under" if (out_type == "U" or lower.startswith("under")) else "other"


class _EventContext:
    __slots__ = ("base", "captured_at_utc", "game", "kickoff_utc")

    def __init__(
        self,
        source_name: str,
        source_event_id: str,
        game: GameMatch | None,
        kickoff_hint_utc: datetime | None,
        captured_at_utc: datetime,
    ) -> None:
        kickoff_utc = game.kickoff_utc if game is not None else kickoff_hint_utc
        self.game, self.kickoff_utc, self.captured_at_utc = game, kickoff_utc, captured_at_utc
        self.base: dict[str, Any] = {
            "source_name": source_name,
            "source_event_id": source_event_id,
            "game_id": game.game_id if game else None,
            "season": game.season if game else None,
            "week": game.week if game else None,
            "kickoff_utc": kickoff_utc,
        }

    def event_row(self, scope: str, title: str, slug: str | None, away: str | None, home: str | None) -> dict[str, Any]:
        state = "matched_game" if self.game else ("season_future" if scope == "season_future" else "unmatched_game")
        return {
            **self.base,
            "event_scope": scope,
            "event_title": title,
            "event_slug": slug,
            "away_team": self.game.away_team if self.game else away,
            "home_team": self.game.home_team if self.game else home,
            "first_captured_at_utc": self.captured_at_utc,
            "latest_captured_at_utc": self.captured_at_utc,
            "entity_match_state": state,
        }

    def quote_row(
        self,
        market_id: str,
        sel_key: str,
        spec: tuple[str, str | None, str, bool],
        side: str,
        line_value: float | None,
        entity: tuple[str | None, str | None, str | None, str],
        *,
        bovada: tuple[int | None, float | None, float | None] | None = None,
        exchange: tuple[float | None, float | None, float | None, float | None, float | None, float | None]
        | None = None,
    ) -> dict[str, Any]:
        market_type, prop_stat, game_period, is_alt = spec
        team, gsis_id, player_name, match_state = entity
        american, dec_odds, implied, vig_free = (*bovada, None) if bovada else (None, None, None, None)
        bid, ask, spread, vol, oi = None, None, None, None, None
        if exchange is not None:
            prob, bid, ask, spread, vol, oi = exchange
            dec_odds = (1.0 / prob) if prob is not None and prob > 0.0 else None
            implied = vig_free = prob
        b = self.base
        kickoff = self.kickoff_utc
        captured = self.captured_at_utc
        return {
            "source_name": b["source_name"],
            "source_event_id": b["source_event_id"],
            "source_market_id": market_id,
            "selection_key": sel_key,
            "captured_at_utc": captured,
            "game_id": b["game_id"],
            "season": b["season"],
            "week": b["week"],
            "kickoff_utc": kickoff,
            "team": team,
            "gsis_id": gsis_id,
            "player_name": player_name,
            "entity_match_state": match_state,
            "market_type": market_type,
            "prop_stat": prop_stat,
            "game_period": game_period,
            "is_alternate": is_alt,
            "selection_side": side,
            "line_value": line_value,
            "american_odds": american,
            "decimal_odds": dec_odds,
            "implied_probability": implied,
            "vig_free_probability": vig_free,
            "bid_price": bid,
            "ask_price": ask,
            "bid_ask_spread": spread,
            "volume_usd": vol,
            "open_interest_contracts": oi,
            "is_pre_kickoff": None if kickoff is None else captured < kickoff,
        }


def _settlement_from_quote(quote: Mapping[str, Any], value: float, settled_at_utc: datetime) -> dict[str, Any]:
    row = {k: quote[k] for k in _SETTLEMENT_KEYS}
    row["settlement_source"] = "exchange_settled"
    row["settlement_value"] = value
    row["graded_stat_value"] = None
    row["settled_at_utc"] = settled_at_utc
    return row


def _parse_book_levels(raw_levels: object, *, scale_cents: bool = False) -> list[tuple[float, float]]:
    if not isinstance(raw_levels, list):
        return []
    out: list[tuple[float, float]] = []
    for item in raw_levels:
        if type(item) is dict or isinstance(item, Mapping):
            p, s = _safe_float(item.get("price")), _safe_float(item.get("size"))
        elif isinstance(item, list) and len(item) >= 2:
            p, s = _safe_float(item[0]), _safe_float(item[1])
        else:
            continue
        if p is not None and s is not None and s > 0.0:
            if scale_cents:
                p /= 100.0
            if 0.0 <= p <= 1.0:
                out.append((p, s))
    return out


def _orderbook_row(
    source_name: str,
    source_market_id: str,
    captured_at_utc: datetime,
    meta: Mapping[str, Any],
    bids: list[tuple[float, float]],
    asks: list[tuple[float, float]],
    *,
    kickoff_override: datetime | None = None,
    has_kickoff_override: bool = False,
) -> dict[str, Any]:
    s_bids = sorted(bids, key=itemgetter(0), reverse=True)
    s_asks = sorted(asks, key=itemgetter(0))
    bid = s_bids[0][0] if s_bids else None
    ask = s_asks[0][0] if s_asks else None
    if bid is not None and ask is not None:
        if bid > ask:
            bid = ask = spread = None
        else:
            spread = ask - bid
    else:
        spread = None
    if has_kickoff_override:
        kickoff = kickoff_override
    else:
        raw_ko = meta.get("kickoff_utc")
        kickoff = raw_ko if isinstance(raw_ko, datetime) and raw_ko.tzinfo is UTC else _parse_utc(raw_ko)
    return {
        "source_name": source_name,
        "source_market_id": source_market_id,
        "token_side": str(meta.get("token_side") or "asset"),
        "captured_at_utc": captured_at_utc,
        "source_event_id": meta.get("source_event_id"),
        "game_id": meta.get("game_id"),
        "season": meta.get("season"),
        "week": meta.get("week"),
        "kickoff_utc": kickoff,
        "bid_price": bid,
        "ask_price": ask,
        "midpoint_probability": 0.5 * (bid + ask) if bid is not None and ask is not None else None,
        "bid_ask_spread": spread,
        "bid_level_count": len(s_bids),
        "ask_level_count": len(s_asks),
        "top3_bid_depth_usd": sum(p * q for p, q in s_bids[:3]),
        "top3_ask_depth_usd": sum(p * q for p, q in s_asks[:3]),
        "total_book_depth_usd": sum(p * q for p, q in s_bids) + sum(p * q for p, q in s_asks),
        "is_pre_kickoff": None if kickoff is None else captured_at_utc < kickoff,
    }


def _bovada_game_period(period_obj: object, market_desc: str, outcome_desc: str = "") -> str:
    p_desc = _text(period_obj, "description").lower() if isinstance(period_obj, Mapping) else ""
    if p_desc in _BOVADA_PERIODS:
        return _BOVADA_PERIODS[p_desc]
    if p_desc and p_desc not in {"game", "match", "regulation"}:
        return "other"
    for text in (market_desc, outcome_desc):
        if match := _PERIOD_SUFFIX_RE.search(text.strip()):
            return _BOVADA_SUFFIX_PERIODS.get(match.group(1).lower(), "other")
    if " -" in market_desc and (tail := market_desc.partition(" -")[2].strip().lower()) in _BOVADA_PERIODS:
        return _BOVADA_PERIODS[tail]
    return "game"


@lru_cache(maxsize=16384)
def _classify_bovada_market(
    dg_lower: str, market_desc: str
) -> tuple[str, str | None, bool, str | None, str | None] | None:
    is_alt_group = "alternate" in dg_lower
    base_desc = _PERIOD_SUFFIX_RE.sub("", market_desc).strip()
    market_lower = base_desc.lower()
    if exact := _BOVADA_EXACT_MARKETS.get(market_lower):
        mtype, stat, alt_override = exact
        return mtype, stat, (is_alt_group if alt_override is None else alt_override), None, None
    if td_match := _BOVADA_MULTI_TD_RE.match(market_lower):
        td_stat = "two_plus_tds" if (td_match.group(1) or td_match.group(2)) == "2" else "three_plus_tds"
        return "player_prop", td_stat, True, None, None
    if " -" in market_lower:
        head, _, tail = base_desc.partition(" -")
        head_lower, tail = head.lower(), tail.strip()
        if (exact := _BOVADA_EXACT_MARKETS.get(head_lower)) and tail.lower() in _BOVADA_PERIODS:
            mtype, stat, alt_override = exact
            return mtype, stat, (is_alt_group if alt_override is None else alt_override), None, None
        if head_lower == "total points" and (team_code := normalize_team_code(tail)):
            return "team_prop", "team_total", is_alt_group, None, team_code
        if prop_entry := _BOVADA_PROP_HEADS.get(head_lower):
            prop_stat, is_alt = prop_entry
            player_name, team_code = extract_player_and_team(tail)
            if player_name:
                return "player_prop", prop_stat, is_alt or is_alt_group, player_name, team_code
    return None


def _apply_two_way_shin_devig(rows: list[dict[str, Any]]) -> None:
    if len(rows) == 2:
        r0, r1 = rows[0], rows[1]
        s0, s1 = r0["selection_side"], r1["selection_side"]
        if s0 != s1 and (
            (s0 in {"over", "under"} and s1 in {"over", "under"} and r0["line_value"] == r1["line_value"])
            or (
                s0 in {"home", "away"}
                and s1 in {"home", "away"}
                and (
                    (l0 := r0["line_value"]) is None
                    and r1["line_value"] is None
                    or (l0 is not None and (l1 := r1["line_value"]) is not None and abs(l0) == abs(l1))
                )
            )
        ):
            p0, p1 = r0["implied_probability"], r1["implied_probability"]
            if p0 is not None and p1 is not None:
                r0["vig_free_probability"], r1["vig_free_probability"] = shin_devig_two_way(p0, p1)
        return
    by_line: dict[tuple[str, float | None], list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        side = row["selection_side"]
        if side in {"over", "under"}:
            by_line[("ou", row["line_value"])].append(row)
        elif side in {"home", "away"}:
            by_line[("ah", abs(row["line_value"]) if row["line_value"] is not None else None)].append(row)
    for pair in by_line.values():
        if len(pair) == 2 and pair[0]["selection_side"] != pair[1]["selection_side"]:
            p0, p1 = pair[0]["implied_probability"], pair[1]["implied_probability"]
            if p0 is not None and p1 is not None:
                pair[0]["vig_free_probability"], pair[1]["vig_free_probability"] = shin_devig_two_way(p0, p1)


def _parse_bovada_market(
    market: Mapping[str, Any], dg_lower: str, ctx: _EventContext, resolver: EntityResolver
) -> list[dict[str, Any]]:
    source_market_id, market_desc, outcomes = _text(market, "id"), _text(market, "description"), market.get("outcomes")
    if not source_market_id or not isinstance(outcomes, list) or not outcomes:
        return []
    if (parsed := _classify_bovada_market(dg_lower, market_desc)) is None:
        return []
    market_type, prop_stat, is_alt, header_player, header_team = parsed
    period_obj = market.get("period")
    base_period = _bovada_game_period(period_obj, market_desc)

    pending: list[dict[str, Any]] = []
    for out in outcomes:
        if (
            not isinstance(out, Mapping)
            or str(out.get("status") or "O").upper() != "O"
            or not isinstance(price_obj := out.get("price"), Mapping)
        ):
            continue
        american, dec_raw = parse_american_odds(price_obj.get("american")), _safe_float(price_obj.get("decimal"))
        dec = (
            dec_raw
            if dec_raw is not None and dec_raw >= 1.0
            else (american_to_decimal(american) if american is not None else None)
        )
        if dec is None or (implied := decimal_to_implied_probability(dec)) is None:
            continue

        out_desc, out_type = _text(out, "description"), _text(out, "type").upper()
        eff_period = (
            _BOVADA_SUFFIX_PERIODS.get(m.group(1).lower(), "other")
            if base_period == "game" and (m := _PERIOD_SUFFIX_RE.search(out_desc.strip()))
            else base_period
        )
        line_val = _safe_float(price_obj.get("handicap"))
        player_name, team_code, row_market_type, side = header_player, header_team, market_type, "other"

        if market_type in {"moneyline", "spread", "total", "team_prop"}:
            if market_type in {"moneyline", "spread"}:
                team_code = normalize_team_code(out_desc)
                side = (
                    "home"
                    if out_type == "H" or (ctx.game and team_code == ctx.game.home_team)
                    else ("away" if out_type == "A" or (ctx.game and team_code == ctx.game.away_team) else "other")
                )
            else:
                side = _ou_side(out_type, out_desc)
            sel_key = side if line_val is None else f"{side}:{line_val:g}"
        elif prop_stat in _TD_LINES:
            cleaned_desc = _TO_SCORE_PREFIX_RE.sub("", _PERIOD_SUFFIX_RE.sub("", out_desc).strip()).strip()
            player_name, parsed_team = extract_player_and_team(cleaned_desc)
            team_code, side, line_val = parsed_team or team_code, "yes", _TD_LINES[prop_stat]
            sel_key = _text(out, "id") or f"{player_name}:{prop_stat}"
            lower_player = (player_name or "").strip().lower()
            if lower_player in {"no touchdown scorer", "no td scorer"}:
                row_market_type, player_name = "game_prop", None
            elif lower_player.endswith((" defense", " defense/st", " d/st")):
                row_market_type, player_name = "team_prop", None
                team_code = normalize_team_code(_DEFENSE_SUFFIX_RE.sub("", lower_player).strip()) or team_code
        else:
            side = _ou_side(out_type, out_desc)
            if line_val is None and (milestone := _MILESTONE_PLUS_RE.search(out_desc)):
                side, line_val = ("over" if side == "other" else side), float(milestone.group(1)) - 0.5
            sel_key = (
                f"{side}:{line_val:g}"
                if side in {"over", "under"} and line_val is not None
                else (_text(out, "id") or out_desc)
            )

        gsis_id, match_state = None, "not_applicable"
        if row_market_type == "player_prop" and player_name:
            gsis_id, resolved_team, match_state = resolver.resolve_player(player_name, team=team_code, game=ctx.game)
            team_code = resolved_team or team_code
        spec = (row_market_type, prop_stat, eff_period, is_alt)
        entity = (team_code, gsis_id, player_name, match_state)
        pending.append(
            ctx.quote_row(source_market_id, sel_key, spec, side, line_val, entity, bovada=(american, dec, implied))
        )
    _apply_two_way_shin_devig(pending)
    return pending


def parse_bovada_coupon(
    payload: object, *, captured_at_utc: datetime, resolver: EntityResolver
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Parse one Bovada NFL coupon JSON payload into `(event_rows, quote_rows)`."""
    if not isinstance(payload, list):
        return [], []
    event_rows, quote_rows = [], []
    for group in payload:
        if not isinstance(group, Mapping):
            continue
        for event in group.get("events") or ():
            if not isinstance(event, Mapping) or not (source_event_id := _text(event, "id")):
                continue
            event_title, start_utc = _text(event, "description"), _parse_utc(event.get("startTime"))
            comps = event.get("competitors")
            comp_list = comps if isinstance(comps, list) else ()
            by_home = {
                c["home"]: _text(c, "name")
                for c in comp_list
                if isinstance(c, Mapping) and isinstance(c.get("home"), bool)
            }
            away_raw, home_raw = by_home.get(False), by_home.get(True)
            if (away_raw is None or home_raw is None) and " @ " in event_title:
                left, right = event_title.split(" @ ", 1)
                away_raw, home_raw = away_raw or left.strip(), home_raw or right.strip()
            away_team, home_team = normalize_team_code(away_raw), normalize_team_code(home_raw)
            ctx = _EventContext(
                "bovada",
                source_event_id,
                resolver.resolve_game(away_team, home_team, start_utc),
                start_utc,
                captured_at_utc,
            )
            event_rows.append(
                ctx.event_row(
                    "game" if (away_team and home_team) else "other",
                    event_title,
                    _text(event, "link") or None,
                    away_team,
                    home_team,
                )
            )
            for dg in event.get("displayGroups") or ():
                if isinstance(dg, Mapping):
                    dg_lower = _text(dg, "description").lower()
                    for market in dg.get("markets") or ():
                        if isinstance(market, Mapping):
                            quote_rows.extend(_parse_bovada_market(market, dg_lower, ctx, resolver))
    return event_rows, quote_rows


@lru_cache(maxsize=32768)
def _parse_kalshi_ticker_matchup(ticker: str) -> tuple[str, datetime | None, str | None, str | None, str | None]:
    if (match := _KALSHI_MATCHUP_RE.match(ticker.strip().upper())) is None:
        return ticker.split("-", 1)[0].upper(), None, None, None, None
    series_code, yy, mon, dd, teams_raw, tail = match.groups()
    hint_dt: datetime | None = None
    if (month_num := _MONTH_MAP.get(mon)) is not None:
        try:
            hint_dt = datetime(2000 + int(yy), month_num, int(dd), 18, 0, tzinfo=UTC)
        except ValueError:
            hint_dt = None
    pair = split_concatenated_teams(teams_raw)
    return series_code, hint_dt, (pair[0] if pair else None), (pair[1] if pair else None), tail


@lru_cache(maxsize=16384)
def _classify_kalshi_series(series_code: str, title: str) -> tuple[str, str | None, str, bool]:
    upper = series_code.upper()
    is_alt, base = upper.endswith("PROT"), upper.removesuffix("PROT")
    period = next((p for tok, p in _KALSHI_PERIODS if tok in base), "game")
    if base in {"KXNFLGAME", "KXNFL1HGAME", "KXNFL2HGAME"}:
        return "moneyline", None, period, is_alt
    if base in {"KXNFLREC", "KXNFLRECEPTIONS"}:
        return "player_prop", "receptions", period, is_alt
    if "FIRSTTDTEAM" in base:
        return "team_prop", "first_td", period, is_alt
    if "TEAMFIRSTTD" in base:
        return "player_prop", "team_first_td", period, is_alt
    for token, mtype, stat in _KALSHI_SERIES_RULES:
        if token in base:
            return mtype, stat, period, is_alt or (mtype == "total" and "PRECISE" in base)
    if "ANYTD" in base or base == "KXNFLTD":
        td_count = int(td_match.group(1)) if (td_match := _KALSHI_TD_COUNT_RE.search(title)) else 1
        td_stat = _KALSHI_TD_STATS.get(td_count, f"{td_count}_plus_tds")
        return "player_prop", td_stat, period, is_alt or td_count >= 2
    return "future", None, period, is_alt


def parse_kalshi_markets(
    payload: object, *, captured_at_utc: datetime, resolver: EntityResolver
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """Parse one Kalshi `/markets` payload into `(event_rows, quote_rows, settlement_rows)`."""
    if not isinstance(payload, Mapping) or not isinstance(markets := payload.get("markets"), list):
        return [], [], []
    events_by_id: dict[str, dict[str, Any]] = {}
    quote_rows, settlement_rows = [], []

    for market in markets:
        if not isinstance(market, Mapping) or not (ticker := _text(market, "ticker")):
            continue
        event_ticker, title = _text(market, "event_ticker") or ticker.rsplit("-", 1)[0], _text(market, "title")
        series_code, hint_dt, away_team, home_team, tail = _parse_kalshi_ticker_matchup(ticker)
        close_utc = _parse_utc(market.get("close_time") or market.get("expected_expiration_time"))
        game = resolver.resolve_game(away_team, home_team, hint_dt or close_utc)
        market_type, prop_stat, game_period, is_alt = _classify_kalshi_series(series_code, title)
        event_scope = "game" if (away_team and home_team) else "season_future"
        market_type = "future" if event_scope == "season_future" else market_type

        ctx = _EventContext("kalshi", event_ticker, game, hint_dt, captured_at_utc)
        events_by_id.setdefault(event_ticker, ctx.event_row(event_scope, title, None, away_team, home_team))
        yes_bid, yes_ask, spread = _clean_bid_ask(market.get("yes_bid_dollars"), market.get("yes_ask_dollars"))
        mid_prob = (
            0.5 * (yes_bid + yes_ask)
            if yes_bid is not None and yes_ask is not None and (yes_bid > 0.0 or yes_ask < 1.0)
            else _safe_float(market.get("last_price_dollars"), unit=True)
        )

        team_code, player_name, gsis_id, line_value, match_state, side = None, None, None, None, "not_applicable", "yes"
        if market_type == "moneyline" and tail:
            team_code = normalize_team_code(tail)
            side = _team_side(team_code, game, default="yes")
        elif market_type in {"spread", "total", "team_prop"}:
            if tail and (prefix_team := _LEADING_TEAM_RE.match(tail)):
                team_code = normalize_team_code(prefix_team.group(1))
            if (
                team_code is None
                and market_type == "spread"
                and len(wins_parts := _KALSHI_WINS_SPLIT_RE.split(title, maxsplit=1)) == 2
            ):
                team_code = normalize_team_code(wins_parts[0])
            if num_match := _OVER_NUMBER_RE.search(title):
                raw_line = float(num_match.group(1))
                line_value, side = (
                    (-raw_line, _team_side(team_code, game)) if market_type == "spread" else (raw_line, "over")
                )
        elif market_type == "player_prop":
            if p_match := _KALSHI_PLAYER_TITLE_RE.match(title):
                player_name, line_value, side = p_match.group(1).strip(), float(p_match.group(2)) - 0.5, "over"
            elif ":" in title:
                player_name = title.split(":", 1)[0].strip()
            if player_name:
                gsis_id, team_code, match_state = resolver.resolve_player(player_name, team=team_code, game=game)

        spec = (market_type, prop_stat, game_period, is_alt)
        entity = (team_code, gsis_id, player_name, match_state)
        vol, oi = _safe_float(market.get("volume_fp")), _safe_float(market.get("open_interest_fp"))
        quote = ctx.quote_row(
            ticker, "yes", spec, side, line_value, entity, exchange=(mid_prob, yes_bid, yes_ask, spread, vol, oi)
        )
        quote_rows.append(quote)
        status, res = _text(market, "status").lower(), _text(market, "result").lower()
        if status in {"settled", "finalized"} and res in {"yes", "no"}:
            settled_at = _parse_utc(market.get("updated_time")) or close_utc or captured_at_utc
            settlement_rows.append(_settlement_from_quote(quote, 1.0 if res == "yes" else 0.0, settled_at))
    return list(events_by_id.values()), quote_rows, settlement_rows


def parse_kalshi_orderbook(
    payload: object, *, ticker: str, captured_at_utc: datetime, resolver: EntityResolver
) -> dict[str, Any] | None:
    """Parse one Kalshi `/orderbook` (`orderbook_fp`) payload into a `silver.market_orderbook` row."""
    if not isinstance(payload, Mapping) or not isinstance(
        book := (payload.get("orderbook_fp") or payload.get("orderbook")), Mapping
    ):
        return None
    # Kalshi returns resting YES bids and resting NO bids; YES asks are implicit `1.0 - NO bid`.
    raw_yes, raw_no = book.get("yes_dollars"), book.get("no_dollars")
    yes_bids = _parse_book_levels(book.get("yes") if raw_yes is None else raw_yes, scale_cents=raw_yes is None)
    yes_asks = [
        (1.0 - p, q)
        for p, q in _parse_book_levels(book.get("no") if raw_no is None else raw_no, scale_cents=raw_no is None)
    ]
    _, hint_dt, away_team, home_team, _ = _parse_kalshi_ticker_matchup(ticker)
    game = resolver.resolve_game(away_team, home_team, hint_dt)
    event_id = ticker.rsplit("-", 1)[0] if "-" in ticker else ""
    ctx = _EventContext("kalshi", event_id, game, hint_dt, captured_at_utc)
    meta = {**ctx.base, "source_event_id": event_id or None, "token_side": "yes"}
    return _orderbook_row("kalshi", ticker, captured_at_utc, meta, yes_bids, yes_asks)


@lru_cache(maxsize=1024)
def _classify_poly_market(sports_type: str, event_scope: str) -> tuple[str, str | None, str]:
    period, key = "game", sports_type
    for prefix, mapped in (("first_half_", "first_half"), ("second_half_", "second_half")):
        if sports_type.startswith(prefix):
            period, key = mapped, sports_type.removeprefix(prefix)
            break
    if key in _POLY_CORE_TYPES:
        return _POLY_CORE_TYPES[key], None, period
    if sports_type in _POLY_PROP_STATS:
        return "player_prop", _POLY_PROP_STATS[sports_type], "game"
    if sports_type == "team_totals":
        return "team_prop", "team_total", "game"
    return ("future" if event_scope == "season_future" else "binary_contract"), None, "game"


def parse_polymarket_events(
    payload: object, *, captured_at_utc: datetime, resolver: EntityResolver
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]], dict[str, dict[str, Any]]]:
    """Parse one Polymarket Gamma `/events` page into `(events, quotes, settlements, token_index)`."""
    events = payload.get("events") if isinstance(payload, Mapping) else payload
    if not isinstance(events, list):
        return [], [], [], {}
    event_rows, quote_rows, settlement_rows, token_index = [], [], [], {}

    for event in events:
        if not isinstance(event, Mapping) or not (source_event_id := _text(event, "id")):
            continue
        slug, title = _text(event, "slug").lower(), _text(event, "title")
        start_utc = _parse_utc(event.get("startTime") or event.get("endDate"))
        away_team, home_team = None, None
        if slug_match := _POLY_SLUG_GAME_RE.match(slug):
            away_team, home_team = normalize_team_code(slug_match.group(1)), normalize_team_code(slug_match.group(2))
            start_utc = start_utc or _parse_utc(f"{slug_match.group(3)}T18:00:00Z")
        game = resolver.resolve_game(away_team, home_team, start_utc)
        event_scope = "game" if slug_match else ("season_future" if slug.startswith("pro-football-") else "other")
        ctx = _EventContext("polymarket", source_event_id, game, start_utc, captured_at_utc)
        event_rows.append(ctx.event_row(event_scope, title, slug or None, away_team, home_team))

        for market in event.get("markets") or ():
            if not isinstance(market, Mapping):
                continue
            if not (source_market_id := _text(market, "conditionId") or _text(market, "id")):
                continue
            question, group_item = _text(market, "question"), _text(market, "groupItemTitle")
            outcomes = [str(o).strip() for o in _parse_json_list(market.get("outcomes"))]
            prices = [_safe_float(p, unit=True) for p in _parse_json_list(market.get("outcomePrices"))]
            tokens = [t for raw in _parse_json_list(market.get("clobTokenIds")) if (t := str(raw).strip())]

            sports_type = _text(market, "sportsMarketType").lower()
            market_type, prop_stat, game_period = _classify_poly_market(sports_type, event_scope)
            line_value = _safe_float(market.get("line"))
            player_name, team_code, gsis_id, match_state = None, None, None, "not_applicable"
            is_alt = False
            for td_re, td_stat in _POLY_TD_RES:
                if td_match := td_re.match(question):
                    market_type, prop_stat, line_value = "player_prop", td_stat, _TD_LINES[td_stat]
                    player_name = group_item or td_match.group(1).strip()
                    break
            else:
                if market_type == "player_prop" and prop_stat in _TD_LINES:
                    line_value = _TD_LINES[prop_stat] if line_value is None else line_value
                    is_alt = prop_stat in {"two_plus_tds", "three_plus_tds"}
                    if src_text := (question if ":" in question else group_item):
                        player_name = src_text.split(":", 1)[0].strip()
                elif market_type == "player_prop" and (ou_match := _POLY_PROP_OU_RE.match(question)):
                    player_name = ou_match.group(1).strip()
                    line_value = _safe_float(ou_match.group(3)) if line_value is None else line_value
            if market_type == "player_prop" and player_name:
                gsis_id, team_code, match_state = resolver.resolve_player(player_name, team=team_code, game=game)

            best_bid, best_ask, spread = _clean_bid_ask(market.get("bestBid"), market.get("bestAsk"))
            vol_num = _safe_float(market.get("volumeNum"))
            volume_usd = vol_num if vol_num is not None else _safe_float(market.get("volume"))
            last_trade = _safe_float(market.get("lastTradePrice"), unit=True)
            empty_book = (
                (best_bid is None or best_bid <= 0.0)
                and (best_ask is None or best_ask >= 1.0)
                and not ((volume_usd is not None and volume_usd > 0.0) or (last_trade is not None and last_trade > 0.0))
            )
            base_token = {**ctx.base, "source_market_id": source_market_id}
            spec = (market_type, prop_stat, game_period, is_alt)
            for idx, outcome_text in enumerate(outcomes):
                raw_prob = prices[idx] if idx < len(prices) else None
                prob = None if empty_book else raw_prob
                out_lower, sel_team = outcome_text.lower(), team_code
                if out_lower in {"yes", "no", "over", "under"}:
                    side = out_lower
                elif parsed_team := normalize_team_code(outcome_text):
                    sel_team, side = parsed_team, _team_side(parsed_team, game)
                else:
                    side = "other"
                row_line = (
                    -line_value if (market_type == "spread" and line_value is not None and idx == 1) else line_value
                )
                if idx == 0:
                    row_bid, row_ask, row_spread = best_bid, best_ask, spread
                else:
                    row_bid, row_ask, row_spread = _clean_bid_ask(
                        None if best_ask is None else 1.0 - best_ask, None if best_bid is None else 1.0 - best_bid
                    )
                    row_spread = spread if row_spread is None else row_spread

                entity = (sel_team, gsis_id, player_name, match_state)
                exch = (prob, row_bid, row_ask, row_spread, volume_usd, None)
                quote = ctx.quote_row(source_market_id, f"{idx}:{side}", spec, side, row_line, entity, exchange=exch)
                quote_rows.append(quote)
                if idx < len(tokens):
                    token_index[tokens[idx]] = {
                        **base_token,
                        "token_side": "yes" if idx == 0 else "no",
                        "outcome_index": idx,
                        "selection_key": quote["selection_key"],
                        "team": sel_team,
                        "gsis_id": gsis_id,
                        "player_name": player_name,
                        "entity_match_state": match_state,
                        "market_type": market_type,
                        "prop_stat": prop_stat,
                        "game_period": game_period,
                        "is_alternate": is_alt,
                        "selection_side": side,
                        "line_value": row_line,
                    }
                if bool(market.get("closed", False)) and raw_prob in {0.0, 1.0} and idx == 0:
                    closed_at = _parse_utc(market.get("closedTime") or event.get("endDate")) or captured_at_utc
                    settlement_rows.append(_settlement_from_quote(quote, raw_prob, closed_at))
            for token_idx in range(len(outcomes), len(tokens)):
                token_index[tokens[token_idx]] = {
                    **base_token,
                    "token_side": "yes" if token_idx == 0 else "no",
                    "outcome_index": token_idx,
                }
    return event_rows, quote_rows, settlement_rows, token_index


def _poly_book_orderbook(
    book: Mapping[str, Any],
    *,
    captured_at_utc: datetime,
    meta: Mapping[str, Any],
    asset_id: str,
) -> dict[str, Any] | None:
    if not (market_id := str(meta.get("source_market_id") or _text(book, "market") or asset_id).strip()):
        return None
    raw_bids = book.get("bids") if book.get("bids") is not None else book.get("buys")
    raw_asks = book.get("asks") if book.get("asks") is not None else book.get("sells")
    return _orderbook_row(
        str(meta.get("source_name") or "polymarket"),
        market_id,
        captured_at_utc,
        meta,
        _parse_book_levels(raw_bids),
        _parse_book_levels(raw_asks),
    )


def parse_polymarket_books(
    payload: object, *, captured_at_utc: datetime, token_index: Mapping[str, Mapping[str, Any]]
) -> list[dict[str, Any]]:
    """Parse one Polymarket CLOB `POST /books` batch into `silver.market_orderbook` rows."""
    raw_books = payload.get("books") if isinstance(payload, Mapping) else payload
    books = raw_books if isinstance(raw_books, list) else ([payload] if isinstance(payload, Mapping) else None)
    if books is None:
        return []
    rows: list[dict[str, Any]] = []
    for book in books:
        if not isinstance(book, Mapping):
            continue
        asset_id = _text(book, "asset_id")
        if (
            ob := _poly_book_orderbook(
                book, captured_at_utc=captured_at_utc, meta=token_index.get(asset_id, {}), asset_id=asset_id
            )
        ) is not None:
            rows.append(ob)
    return rows


def _resolve_ws_timestamp(raw_ts: object, raw_received: object, fallback_utc: datetime) -> datetime:
    return _parse_utc(raw_ts) or _parse_utc(raw_received) or fallback_utc


def _normalize_ws_meta(
    meta: Mapping[str, Any], asset_id: str, outer_market: str
) -> tuple[str, dict[str, Any], datetime | None]:
    market_id = str(meta.get("source_market_id") or outer_market or asset_id).strip()
    raw_ko = meta.get("kickoff_utc")
    kickoff = raw_ko if isinstance(raw_ko, datetime) and raw_ko.tzinfo is UTC else _parse_utc(raw_ko)
    template = {
        "source_name": str(meta.get("source_name") or "polymarket"),
        "source_event_id": meta.get("source_event_id"),
        "source_market_id": market_id,
        "selection_key": str(meta.get("selection_key") or meta.get("token_side") or asset_id),
        "game_id": meta.get("game_id"),
        "season": meta.get("season"),
        "week": meta.get("week"),
        "kickoff_utc": kickoff,
        "team": meta.get("team"),
        "gsis_id": meta.get("gsis_id"),
        "player_name": meta.get("player_name"),
        "entity_match_state": str(meta.get("entity_match_state") or "not_applicable"),
        "market_type": str(meta.get("market_type") or "binary_contract"),
        "prop_stat": meta.get("prop_stat"),
        "game_period": str(meta.get("game_period") or "game"),
        "is_alternate": bool(meta.get("is_alternate")) if meta.get("is_alternate") is not None else False,
        "selection_side": str(meta.get("selection_side") or "other"),
        "line_value": _safe_float(meta.get("line_value")),
        "american_odds": None,
        "volume_usd": None,
        "open_interest_contracts": None,
    }
    return market_id, template, kickoff


def _ws_quote_from_template(
    template: dict[str, Any],
    kickoff: datetime | None,
    captured_at_utc: datetime,
    prob: float | None,
    bid: float | None,
    ask: float | None,
    spread: float | None,
) -> dict[str, Any]:
    row = template.copy()
    row["captured_at_utc"] = captured_at_utc
    row["decimal_odds"] = (1.0 / prob) if (prob is not None and prob > 0.0) else None
    row["implied_probability"] = prob
    row["vig_free_probability"] = prob
    row["bid_price"] = bid
    row["ask_price"] = ask
    row["bid_ask_spread"] = spread
    row["is_pre_kickoff"] = None if kickoff is None else captured_at_utc < kickoff
    return row


def _ws_settlement_rows(
    event: Mapping[str, Any],
    *,
    settled_at_utc: datetime,
    token_index: Mapping[str, Mapping[str, Any]],
) -> list[dict[str, Any]]:
    raw_assets = _parse_json_list(
        event.get("assets_ids") if event.get("assets_ids") is not None else event.get("asset_ids")
    )
    raw_outcomes = [str(o).strip().lower() for o in _parse_json_list(event.get("outcomes"))]
    outcome_by_asset = {
        aid: raw_outcomes[i]
        for i, raw_aid in enumerate(raw_assets)
        if i < len(raw_outcomes) and (aid := str(raw_aid).strip())
    }
    winning_asset_id = _text(event, "winning_asset_id")
    winning_outcome = _text(event, "winning_outcome").lower()
    candidates: list[str] = []
    seen: set[str] = set()
    for raw_aid in (*raw_assets, event.get("asset_id"), winning_asset_id):
        if (aid := str(raw_aid or "").strip()) and aid not in seen:
            seen.add(aid)
            candidates.append(aid)

    out: list[dict[str, Any]] = []
    outer_market = _text(event, "market")
    for aid in candidates:
        if (meta := token_index.get(aid)) is None:
            continue
        if winning_asset_id:
            val = 1.0 if aid == winning_asset_id else 0.0
        elif winning_outcome:
            outcome_name = outcome_by_asset.get(aid)
            sel_side = str(meta.get("selection_side") or "").lower()
            tok_side = str(meta.get("token_side") or "").lower()
            if outcome_name:
                val = 1.0 if outcome_name == winning_outcome else 0.0
            elif sel_side and sel_side != "other":
                val = 1.0 if sel_side == winning_outcome else 0.0
            elif tok_side:
                val = 1.0 if tok_side == winning_outcome else 0.0
            else:
                continue
        else:
            continue
        _, template, _ = _normalize_ws_meta(meta, aid, outer_market)
        out.append(_settlement_from_quote(template, val, settled_at_utc))
    return out


def parse_polymarket_ws_batch(
    payload: Any,
    *,
    fallback_captured_at_utc: datetime,
    token_index: Mapping[str, Mapping[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """Parse a Polymarket CLOB WebSocket `ws_market` envelope or event list into `(quotes, orderbooks, settlements)`."""
    if isinstance(payload, Mapping) and isinstance(raw_events := payload.get("events"), list):
        events = raw_events
    elif isinstance(payload, list):
        events = payload
    elif isinstance(payload, Mapping):
        events = [payload]
    else:
        return [], [], []

    fallback_utc = _ensure_utc(fallback_captured_at_utc) or fallback_captured_at_utc
    quotes: list[dict[str, Any]] = []
    orderbooks: list[dict[str, Any]] = []
    settlements: list[dict[str, Any]] = []
    meta_cache: dict[tuple[str, str], tuple[str, dict[str, Any], datetime | None]] = {}

    def _get_resolved(
        meta: Mapping[str, Any], asset_id: str, outer_market: str
    ) -> tuple[str, dict[str, Any], datetime | None]:
        key = (asset_id, outer_market)
        if (cached := meta_cache.get(key)) is None:
            cached = _normalize_ws_meta(meta, asset_id, outer_market)
            meta_cache[key] = cached
        return cached

    for event in events:
        if not isinstance(event, Mapping):
            continue
        event_type = (_text(event, "event_type") or _text(event, "type")).lower()
        if event_type == "new_market":
            continue
        raw_ev_ts = event.get("timestamp")
        raw_ev_rec = event.get("received_at_utc")
        event_ts = _resolve_ws_timestamp(raw_ev_ts, raw_ev_rec, fallback_utc)

        if event_type == "book":
            asset_id = _text(event, "asset_id")
            if (meta := token_index.get(asset_id)) is None:
                continue
            market_id, template, kickoff = _get_resolved(meta, asset_id, _text(event, "market"))
            if not market_id:
                continue
            raw_bids = event.get("bids") if event.get("bids") is not None else event.get("buys")
            raw_asks = event.get("asks") if event.get("asks") is not None else event.get("sells")
            ob = _orderbook_row(
                template["source_name"],
                market_id,
                event_ts,
                meta,
                _parse_book_levels(raw_bids),
                _parse_book_levels(raw_asks),
                kickoff_override=kickoff,
                has_kickoff_override=True,
            )
            orderbooks.append(ob)
            if (prob := ob["midpoint_probability"]) is not None:
                quotes.append(
                    _ws_quote_from_template(
                        template, kickoff, event_ts, prob, ob["bid_price"], ob["ask_price"], ob["bid_ask_spread"]
                    )
                )
        elif event_type in {"price_change", "best_bid_ask"}:
            changes = event.get("price_changes") if event_type == "price_change" else None
            items = changes if isinstance(changes, list) and changes else (event,)
            outer_market = _text(event, "market")
            for item in items:
                if not isinstance(item, Mapping):
                    continue
                asset_id = _text(item, "asset_id")
                if (meta := token_index.get(asset_id)) is None:
                    continue
                market_id, template, kickoff = _get_resolved(meta, asset_id, outer_market)
                if not market_id:
                    continue
                raw_item_ts = item.get("timestamp")
                item_ts = (
                    event_ts
                    if raw_item_ts is None or raw_item_ts == raw_ev_ts
                    else _resolve_ws_timestamp(raw_item_ts, raw_ev_rec, fallback_utc)
                )
                raw_bid = item.get("best_bid") if item.get("best_bid") is not None else item.get("bid")
                raw_ask = item.get("best_ask") if item.get("best_ask") is not None else item.get("ask")
                bid, ask, spread = _clean_bid_ask(raw_bid, raw_ask)
                prob = (
                    0.5 * (bid + ask)
                    if (bid is not None and ask is not None)
                    else _safe_float(item.get("price"), unit=True)
                )
                if prob is None and bid is None and ask is None:
                    continue
                quotes.append(_ws_quote_from_template(template, kickoff, item_ts, prob, bid, ask, spread))
        elif event_type == "last_trade_price":
            asset_id = _text(event, "asset_id")
            if (meta := token_index.get(asset_id)) is None:
                continue
            if (prob := _safe_float(event.get("price"), unit=True)) is None:
                continue
            market_id, template, kickoff = _get_resolved(meta, asset_id, _text(event, "market"))
            if market_id:
                quotes.append(_ws_quote_from_template(template, kickoff, event_ts, prob, None, None, None))
        elif event_type == "market_resolved":
            settlements.extend(_ws_settlement_rows(event, settled_at_utc=event_ts, token_index=token_index))

    return quotes, orderbooks, settlements
