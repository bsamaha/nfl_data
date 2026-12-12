"""Kalshi NFL (`KXNFL*`) market stream source plugin."""

from __future__ import annotations

import re
import threading
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta

from nfl_lake.bronze.streams.cadence import (
    GameKickoffWindow,
    MarketTier,
    classify_market_tier,
    load_upcoming_kickoffs,
)
from nfl_lake.bronze.streams.config import KalshiWatchlistConfig, TieredCadenceConfig

from .base import (
    BackfillTracker,
    CapturedEndpointResult,
    CompletenessAssessment,
    SourceBackfillResult,
    SourceJobResult,
    StreamRunContext,
    capture_batch_items,
    collect_worker_results,
    cooldown_backfill_result,
    cooldown_job_result,
    finalize_job_result,
    load_cached_json_cursor,
    load_or_run_discovery,
    paginate_endpoint,
    parse_optional_float,
    parse_utc_iso,
    record_volatility_observations,
    resolve_entity_backfill_window,
    run_ordered_source_jobs,
    run_workers,
    save_cached_json_cursor,
    source_max_workers,
    summarize_endpoint_results,
    update_endpoint_cursor,
)

_MAX_PAGINATION_PAGES = 200
_MAX_BACKFILL_CANDLESTICKS = 200
_SETTLED_OVERLAP_SECONDS = 900
_SERIES_CATALOG_KEY = "catalog"
_MARKETS_SNAPSHOT_CACHE_KEY = "snapshot_cache"
_MONTH_MAP = {
    m: i for i, m in enumerate(("JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"), 1)
}
_KALSHI_TICKER_DATE_RE = re.compile(r"^KXNFL[A-Z0-9]+-(\d{2})([A-Z]{3})(\d{2})([A-Z]{4,6})?(?:-|$)")


def _is_excluded_ticker(ticker: str, watchlist: KalshiWatchlistConfig) -> bool:
    return bool(watchlist.exclude_prefixes and ticker.startswith(watchlist.exclude_prefixes))


def _has_excluded_suffix(ticker: str, watchlist: KalshiWatchlistConfig) -> bool:
    return bool(watchlist.depth_exclude_suffixes and ticker.endswith(watchlist.depth_exclude_suffixes))


def _is_allowed_series(ticker: str, watchlist: KalshiWatchlistConfig) -> bool:
    if not ticker or _is_excluded_ticker(ticker, watchlist):
        return False
    if ticker in watchlist.pinned_series_tickers:
        return True
    return bool(watchlist.series_prefixes and ticker.startswith(watchlist.series_prefixes))


def _select_snapshot_series(series_tickers: Sequence[str], watchlist: KalshiWatchlistConfig) -> list[str]:
    pinned = {t.strip() for t in watchlist.pinned_series_tickers if t.strip()}
    ordered = sorted(set(series_tickers) | pinned)
    if not watchlist.snapshot_series_prefixes:
        return ordered
    selected = [
        ticker
        for ticker in ordered
        if not _is_excluded_ticker(ticker, watchlist)
        and (
            ticker in pinned
            or (not _has_excluded_suffix(ticker, watchlist) and ticker.startswith(watchlist.snapshot_series_prefixes))
        )
    ]
    return selected or [t for t in sorted(set(series_tickers)) if not _is_excluded_ticker(t, watchlist)]


def _merge_allowed_series(raw_tickers: object, watchlist: KalshiWatchlistConfig) -> list[str]:
    candidates = {t.strip() for t in watchlist.pinned_series_tickers if t.strip()}
    if isinstance(raw_tickers, list):
        candidates.update(t.strip() for t in raw_tickers if isinstance(t, str) and t.strip())
    return sorted(t for t in candidates if not _is_excluded_ticker(t, watchlist))


def _assess_mapping_list(
    payload: object, key: str, missing_detail: str, *, allow_top_list: bool = False
) -> CompletenessAssessment:
    if allow_top_list and isinstance(payload, list):
        return CompletenessAssessment("complete", len(payload), f"{key}={len(payload)}")
    if not isinstance(payload, Mapping):
        return CompletenessAssessment("partial", 0, f"unexpected_payload_type:{type(payload).__name__}")
    items = payload.get(key)
    if not isinstance(items, list):
        return CompletenessAssessment("partial", 0, missing_detail)
    return CompletenessAssessment("complete", len(items), f"{key}={len(items)}")


def _assess_series_payload(payload: object) -> CompletenessAssessment:
    return _assess_mapping_list(payload, "series", "missing_series_list", allow_top_list=True)


def _assess_markets_payload(payload: object) -> CompletenessAssessment:
    return _assess_mapping_list(payload, "markets", "missing_markets_list")


def _assess_orderbook_payload(payload: object) -> CompletenessAssessment:
    if not isinstance(payload, Mapping):
        return CompletenessAssessment("partial", 0, f"unexpected_payload_type:{type(payload).__name__}")
    book = payload.get("orderbook_fp") or payload.get("orderbook")
    if isinstance(book, Mapping):
        keys: tuple[str, ...] = ("yes", "no", "yes_dollars", "no_dollars")
    elif "yes" in payload or "no" in payload:
        book, keys = payload, ("yes", "no")
    else:
        return CompletenessAssessment("partial", 0, "missing_orderbook_payload")
    levels = sum(len(book[k]) for k in keys if isinstance(book.get(k), list))
    return CompletenessAssessment("complete", levels, f"levels={levels}")


def _assess_candlesticks_payload(payload: object) -> CompletenessAssessment:
    return _assess_mapping_list(payload, "candlesticks", "missing_candlesticks_list")


def _extract_mapping_list(payload: object, key: str, *, allow_top_list: bool = False) -> list[Mapping[str, object]]:
    items = (
        payload
        if allow_top_list and isinstance(payload, list)
        else (payload.get(key) if isinstance(payload, Mapping) else None)
    )
    return [item for item in items if isinstance(item, Mapping)] if isinstance(items, list) else []


def _build_kickoff_team_lookup(kickoffs: Sequence[GameKickoffWindow]) -> dict[str, list[datetime]]:
    by_teams: dict[str, list[datetime]] = {}
    for kickoff in kickoffs:
        parts = kickoff.game_id.split("_")
        if len(parts) == 4:
            away, home = parts[2].strip().upper(), parts[3].strip().upper()
            if away and home:
                by_teams.setdefault(f"{away}{home}", []).append(kickoff.kickoff_utc)
    return by_teams


def _parse_ticker_date_and_teams(ticker: str) -> tuple[datetime | None, str | None]:
    match = _KALSHI_TICKER_DATE_RE.match(ticker.strip().upper())
    if match is None:
        return None, None
    yy, mon, dd, teams_raw = match.groups()
    month_num = _MONTH_MAP.get(mon)
    hint_dt: datetime | None = None
    if month_num is not None:
        try:
            hint_dt = datetime(2000 + int(yy), month_num, int(dd), 18, 0, tzinfo=UTC)
        except ValueError:
            hint_dt = None
    return hint_dt, teams_raw


def _resolve_kalshi_market_kickoff_utc(
    entry: Mapping[str, object],
    kickoff_by_teams: Mapping[str, Sequence[datetime]],
) -> datetime | None:
    ticker = str(entry.get("ticker") or "").strip()
    hint_dt, teams_raw = _parse_ticker_date_and_teams(ticker) if ticker else (None, None)
    if teams_raw and teams_raw in kickoff_by_teams:
        candidates = kickoff_by_teams[teams_raw]
        if hint_dt is not None:
            for ko in candidates:
                if abs((ko - hint_dt).total_seconds()) <= 48 * 3600:
                    return ko
        if candidates:
            return candidates[0]
    explicit_dt = parse_utc_iso(entry.get("expected_expiration_time") or entry.get("close_time"))
    if explicit_dt is not None:
        return explicit_dt
    return hint_dt


def classify_kalshi_market_tier(
    entry: Mapping[str, object],
    *,
    now_utc: datetime,
    config: TieredCadenceConfig,
    kickoff_by_teams: Mapping[str, Sequence[datetime]] = (),
) -> MarketTier:
    """Classify one Kalshi market dict into `tier1`, `tier2`, or `tier3`."""
    market_dt = _resolve_kalshi_market_kickoff_utc(entry, kickoff_by_teams)
    return classify_market_tier(market_dt, now_utc=now_utc, config=config)


def _kalshi_unit_price(market: Mapping[str, object], dollar_key: str, cent_key: str) -> float | None:
    dollars = parse_optional_float(market.get(dollar_key))
    if dollars is not None and 0.0 <= dollars <= 1.0:
        return dollars
    cents = parse_optional_float(market.get(cent_key))
    if cents is None:
        return None
    scaled = cents / 100.0
    return scaled if 0.0 <= scaled <= 1.0 else None


def _extract_kalshi_volatility_observations(
    markets: Sequence[Mapping[str, object]],
    *,
    watchlist: KalshiWatchlistConfig,
    now_utc: datetime,
    cadence: TieredCadenceConfig,
    target_tiers: frozenset[str] | None,
    kickoff_by_teams: Mapping[str, Sequence[datetime]],
) -> list[tuple[str, float | None, float | None]]:
    observations: list[tuple[str, float | None, float | None]] = []
    for market in markets:
        ticker = str(market.get("ticker") or "").strip()
        if not ticker or _is_excluded_ticker(ticker, watchlist):
            continue
        if target_tiers is not None:
            tier = classify_kalshi_market_tier(
                market, now_utc=now_utc, config=cadence, kickoff_by_teams=kickoff_by_teams
            )
            if tier not in target_tiers:
                continue
        yes_bid = _kalshi_unit_price(market, "yes_bid_dollars", "yes_bid")
        yes_ask = _kalshi_unit_price(market, "yes_ask_dollars", "yes_ask")
        last_price = _kalshi_unit_price(market, "last_price_dollars", "last_price")
        if yes_bid is not None and yes_ask is not None and yes_bid <= yes_ask and (yes_bid > 0.0 or yes_ask < 1.0):
            implied_probability: float | None = 0.5 * (yes_bid + yes_ask)
        else:
            implied_probability = last_price
        line_value = parse_optional_float(
            market.get("floor_strike") if market.get("floor_strike") is not None else market.get("cap_strike")
        )
        if line_value is None and market.get("strike_value") is not None:
            line_value = parse_optional_float(market.get("strike_value"))
        if line_value is None and implied_probability is None:
            continue
        observations.append((ticker, line_value, implied_probability))
    return observations


def _append_cached_series_markets(
    previous_by_series: Mapping[str, Sequence[dict[str, object]]],
    series_ticker: str,
    seen_market_tickers: set[str],
    discovered_markets: list[dict[str, object]],
) -> None:
    for prev_entry in previous_by_series.get(series_ticker, ()):
        m_ticker = str(prev_entry.get("ticker") or "")
        if m_ticker and m_ticker not in seen_market_tickers:
            seen_market_tickers.add(m_ticker)
            discovered_markets.append(prev_entry)


def _parse_kalshi_settled_ts(market: Mapping[str, object]) -> int | None:
    for key in ("settlement_ts", "close_time", "expiration_time"):
        raw = market.get(key)
        if isinstance(raw, (int, float)) and not isinstance(raw, bool):
            val = float(raw)
            return int(val / 1000.0 if abs(val) > 1e11 else val)
        if (parsed := parse_utc_iso(raw)) is not None:
            return int(parsed.timestamp())
    return None


def _iter_cached_markets(
    cache: Mapping[str, object] | None, watchlist: KalshiWatchlistConfig
) -> list[tuple[str, str, dict[str, object]]]:
    if cache is None:
        return []
    items: list[tuple[str, str, dict[str, object]]] = []
    for entry in cache.get("markets", []):
        if isinstance(entry, Mapping):
            s_ticker = str(entry.get("series_ticker") or "").strip()
            m_ticker = str(entry.get("ticker") or "").strip()
            if s_ticker and m_ticker and not _is_excluded_ticker(m_ticker, watchlist):
                items.append((s_ticker, m_ticker, dict(entry)))
    return items


class KalshiSource:
    """Kalshi `KXNFL*` NFL market discovery, snapshot, orderbook depth, and backfill plugin."""

    source_name = "kalshi"

    def run_jobs(self, context: StreamRunContext, job_names: Sequence[str]) -> SourceJobResult:
        """Execute one or more due capture jobs in dependency order (`catalog` -> `snapshot` -> `depth`)."""
        return run_ordered_source_jobs(
            self.source_name,
            context,
            job_names,
            {"catalog": self._run_catalog, "snapshot": self._run_snapshot, "depth": self._run_depth},
        )

    def _run_catalog(self, context: StreamRunContext) -> SourceJobResult:
        started_at_utc = context.now_utc()
        wl = context.watchlist.kalshi
        previous_cache = load_cached_json_cursor(context.spool, self.source_name, "series", _SERIES_CATALOG_KEY)
        previous_tickers = (
            [str(t) for t in previous_cache.get("series_tickers", [])] if previous_cache is not None else []
        )

        endpoint_results, page_notes, page_partial = paginate_endpoint(
            context,
            source_name=self.source_name,
            endpoint_name="series",
            job_name="catalog",
            base_query={"category": wl.series_category},
            base_request_key=_SERIES_CATALOG_KEY,
            assess_payload=_assess_series_payload,
            max_pages=_MAX_PAGINATION_PAGES,
            repeat_note="repeating_series_cursor",
            truncated_note="series_pagination_truncated",
            schema_scope_key="series",
        )
        completeness, blocked, cooldown_until_utc, detail_notes = collect_worker_results(endpoint_results)
        if page_partial:
            completeness = "partial"
        detail_notes.extend(page_notes)

        used_not_modified = bool(endpoint_results and endpoint_results[0].not_modified)
        discovered: set[str] = set(previous_tickers) if used_not_modified else set()
        if not used_not_modified:
            for result in endpoint_results:
                if not result.succeeded or result.not_modified:
                    continue
                for item in _extract_mapping_list(result.payload, "series", allow_top_list=True):
                    ticker = str(item.get("ticker") or item.get("series_ticker") or "").strip()
                    if _is_allowed_series(ticker, wl):
                        discovered.add(ticker)

        merged_series = _merge_allowed_series(list(discovered), wl)
        finished_at_utc = context.now_utc()
        ok_count, not_modified_count, _, _, _ = summarize_endpoint_results(endpoint_results)
        if (
            not blocked
            and (ok_count > 0 or not_modified_count > 0)
            and (not used_not_modified or previous_cache is not None)
        ):
            save_cached_json_cursor(
                context.spool,
                self.source_name,
                "series",
                _SERIES_CATALOG_KEY,
                {"series_tickers": merged_series},
                captured_at_utc=finished_at_utc,
            )

        return finalize_job_result(
            context,
            source_name=self.source_name,
            job_name="catalog",
            started_at_utc=started_at_utc,
            finished_at_utc=finished_at_utc,
            endpoint_results=endpoint_results,
            discovery_results=(),
            discovery_label="",
            completeness=completeness,
            blocked=blocked,
            cooldown_until_utc=cooldown_until_utc,
            detail_notes=detail_notes,
            default_detail=f"series_tickers={len(merged_series)}",
            item_count=len(merged_series),
        )

    def _load_or_discover_series(
        self, context: StreamRunContext
    ) -> tuple[list[str], list[CapturedEndpointResult], datetime | None]:
        wl = context.watchlist.kalshi
        return load_or_run_discovery(
            context,
            source_name=self.source_name,
            endpoint_name="series",
            cache_keys=(_SERIES_CATALOG_KEY,),
            extract=lambda c: _merge_allowed_series(c.get("series_tickers", []), wl),
            run_discovery=self._run_catalog,
            discovery_job_name="catalog",
            fallback=_merge_allowed_series([], wl),
        )

    def _run_snapshot(self, context: StreamRunContext) -> SourceJobResult:
        started_at_utc = context.now_utc()
        wl = context.watchlist.kalshi
        cadence = context.streams_catalog.defaults.cadence
        series_tickers, discovery_results, discovery_cooldown = self._load_or_discover_series(context)
        if discovery_cooldown is not None:
            return cooldown_job_result(
                self.source_name, "snapshot", discovery_results, discovery_cooldown, "catalog_autodiscover_cooldown"
            )

        snapshot_series = _select_snapshot_series(series_tickers, wl)
        previous_snapshot = load_cached_json_cursor(
            context.spool, self.source_name, "markets", _MARKETS_SNAPSHOT_CACHE_KEY
        )
        previous_by_series: dict[str, list[dict[str, object]]] = {}
        for s_ticker, _, entry in _iter_cached_markets(previous_snapshot, wl):
            previous_by_series.setdefault(s_ticker, []).append(entry)

        kickoff_by_teams: dict[str, list[datetime]] = {}
        if context.target_tiers is not None or context.volatility_tracker is not None:
            kickoffs = load_upcoming_kickoffs(
                context.lake, lookahead_days=cadence.tier2_window_days, now_utc=started_at_utc
            )
            kickoff_by_teams = _build_kickoff_team_lookup(kickoffs)

        active_series: list[str] = []
        skipped_series: list[str] = []
        if context.target_tiers is not None:
            for series_ticker in snapshot_series:
                cached_entries = previous_by_series.get(series_ticker)
                if cached_entries and all(
                    classify_kalshi_market_tier(
                        entry, now_utc=started_at_utc, config=cadence, kickoff_by_teams=kickoff_by_teams
                    )
                    not in context.target_tiers
                    for entry in cached_entries
                ):
                    skipped_series.append(series_ticker)
                else:
                    active_series.append(series_ticker)
        else:
            active_series = snapshot_series

        stop_event = threading.Event()

        def _fetch_one_series(
            series_ticker: str,
        ) -> tuple[str, list[CapturedEndpointResult], list[str], bool]:
            results, notes, partial = paginate_endpoint(
                context,
                source_name=self.source_name,
                endpoint_name="markets",
                job_name="snapshot",
                base_query={"series_ticker": series_ticker, "status": "open", "limit": 1000},
                base_request_key=f"markets:open:{series_ticker}",
                assess_payload=_assess_markets_payload,
                max_pages=_MAX_PAGINATION_PAGES,
                repeat_note=f"repeating_markets_cursor:{series_ticker}",
                truncated_note=f"markets_pagination_truncated:{series_ticker}",
                schema_scope_key="markets",
                stop_event=stop_event,
            )
            return series_ticker, results, notes, partial

        series_outputs = run_workers(
            active_series, _fetch_one_series, source_max_workers(context, self.source_name), stop_event
        )

        endpoint_results: list[CapturedEndpointResult] = []
        discovered_markets: list[dict[str, object]] = []
        seen_market_tickers: set[str] = set()
        page_notes: list[str] = []
        page_partial = False
        volatility_observations: list[tuple[str, float | None, float | None]] = []

        for skipped_ticker in skipped_series:
            _append_cached_series_markets(previous_by_series, skipped_ticker, seen_market_tickers, discovered_markets)

        for series_ticker, s_results, s_notes, s_partial in series_outputs:
            endpoint_results.extend(s_results)
            if s_partial:
                page_partial = True
            page_notes.extend(s_notes)
            if s_results and s_results[0].not_modified:
                _append_cached_series_markets(
                    previous_by_series, series_ticker, seen_market_tickers, discovered_markets
                )
                continue
            for result in s_results:
                if not result.succeeded or result.not_modified:
                    continue
                markets_list = _extract_mapping_list(result.payload, "markets")
                if context.volatility_tracker is not None and markets_list:
                    volatility_observations.extend(
                        _extract_kalshi_volatility_observations(
                            markets_list,
                            watchlist=wl,
                            now_utc=started_at_utc,
                            cadence=cadence,
                            target_tiers=context.target_tiers,
                            kickoff_by_teams=kickoff_by_teams,
                        )
                    )
                for market in markets_list:
                    m_ticker = str(market.get("ticker") or "").strip()
                    if not m_ticker or _is_excluded_ticker(m_ticker, wl) or m_ticker in seen_market_tickers:
                        continue
                    seen_market_tickers.add(m_ticker)
                    entry_payload: dict[str, object] = {"series_ticker": series_ticker, "ticker": m_ticker}
                    if (vol_24h := parse_optional_float(market.get("volume_24h_fp"))) is not None:
                        entry_payload["volume_24h"] = vol_24h
                    if (vol_tot := parse_optional_float(market.get("volume_fp"))) is not None:
                        entry_payload["volume"] = vol_tot
                    close_time = market.get("close_time") or market.get("expected_expiration_time")
                    if isinstance(close_time, str) and close_time.strip():
                        entry_payload["close_time"] = close_time.strip()
                    exp_time = market.get("expected_expiration_time")
                    if isinstance(exp_time, str) and exp_time.strip():
                        entry_payload["expected_expiration_time"] = exp_time.strip()
                    discovered_markets.append(entry_payload)

        if volatility_observations:
            record_volatility_observations(context, self.source_name, volatility_observations)

        completeness, blocked, cooldown_until_utc, detail_notes = collect_worker_results(endpoint_results)
        if page_partial:
            completeness = "partial"
        detail_notes.extend(page_notes)

        finished_at_utc = context.now_utc()
        ok_count, not_modified_count, _, _, _ = summarize_endpoint_results(endpoint_results)
        if not blocked and (ok_count > 0 or not_modified_count > 0):
            save_cached_json_cursor(
                context.spool,
                self.source_name,
                "markets",
                _MARKETS_SNAPSHOT_CACHE_KEY,
                {"markets": discovered_markets},
                captured_at_utc=finished_at_utc,
            )

        return finalize_job_result(
            context,
            source_name=self.source_name,
            job_name="snapshot",
            started_at_utc=started_at_utc,
            finished_at_utc=finished_at_utc,
            endpoint_results=endpoint_results,
            discovery_results=discovery_results,
            discovery_label="catalog",
            completeness=completeness,
            blocked=blocked,
            cooldown_until_utc=cooldown_until_utc,
            detail_notes=detail_notes,
            default_detail=f"open_markets={len(discovered_markets)}",
            item_count=len(discovered_markets),
        )

    def _load_or_discover_open_markets(
        self, context: StreamRunContext
    ) -> tuple[list[dict[str, object]], list[CapturedEndpointResult], datetime | None]:
        return load_or_run_discovery(
            context,
            source_name=self.source_name,
            endpoint_name="markets",
            cache_keys=(_MARKETS_SNAPSHOT_CACHE_KEY,),
            extract=lambda c: [dict(e) for e in c.get("markets", []) if isinstance(e, Mapping) and e.get("ticker")],
            run_discovery=self._run_snapshot,
            discovery_job_name="snapshot",
            fallback=[],
        )

    def _run_depth(self, context: StreamRunContext) -> SourceJobResult:
        started_at_utc = context.now_utc()
        wl = context.watchlist.kalshi
        cadence = context.streams_catalog.defaults.cadence
        open_entries, discovery_results, discovery_cooldown = self._load_or_discover_open_markets(context)
        if discovery_cooldown is not None:
            return cooldown_job_result(
                self.source_name, "depth", discovery_results, discovery_cooldown, "snapshot_autodiscover_cooldown"
            )

        kickoff_by_teams: dict[str, list[datetime]] = {}
        if context.target_tiers is not None:
            kickoffs = load_upcoming_kickoffs(
                context.lake, lookahead_days=cadence.tier2_window_days, now_utc=started_at_utc
            )
            kickoff_by_teams = _build_kickoff_team_lookup(kickoffs)

        entries_by_ticker = {
            str(entry.get("ticker") or "").strip(): entry
            for entry in open_entries
            if str(entry.get("ticker") or "").strip()
        }

        pinned_tickers = [
            cleaned
            for cleaned in dict.fromkeys(
                raw.strip()
                for raw in wl.pinned_market_tickers
                if raw.strip() and not _is_excluded_ticker(raw.strip(), wl)
            )
            if context.target_tiers is None
            or classify_kalshi_market_tier(
                entries_by_ticker.get(cleaned, {"ticker": cleaned}),
                now_utc=started_at_utc,
                config=cadence,
                kickoff_by_teams=kickoff_by_teams,
            )
            in context.target_tiers
        ]
        seen = set(pinned_tickers)

        has_any_volume_metadata = any(
            entry.get("volume_24h") is not None or entry.get("volume") is not None for entry in open_entries
        )
        window_start = started_at_utc - timedelta(hours=6)
        window_end = (
            started_at_utc + timedelta(days=wl.depth_lookahead_days) if wl.depth_lookahead_days is not None else None
        )

        ranked_candidates: list[tuple[float, float, str]] = []
        for entry in open_entries:
            ticker = str(entry.get("ticker") or "").strip()
            series_ticker = str(entry.get("series_ticker") or "").strip()
            if not ticker or ticker in seen or _is_excluded_ticker(ticker, wl):
                continue
            if _has_excluded_suffix(series_ticker or ticker, wl):
                continue
            if not (
                _is_allowed_series(series_ticker or ticker, wl)
                or (wl.series_prefixes and ticker.startswith(wl.series_prefixes))
            ):
                continue
            if context.target_tiers is not None:
                tier = classify_kalshi_market_tier(
                    entry, now_utc=started_at_utc, config=cadence, kickoff_by_teams=kickoff_by_teams
                )
                if tier not in context.target_tiers:
                    continue
            close_dt = parse_utc_iso(entry.get("expected_expiration_time") or entry.get("close_time"))
            if window_end is not None and close_dt is not None and not (window_start <= close_dt <= window_end):
                continue
            vol_24h = parse_optional_float(entry.get("volume_24h")) or 0.0
            vol_tot = parse_optional_float(entry.get("volume")) or 0.0
            if has_any_volume_metadata and wl.depth_min_volume > 0.0 and max(vol_24h, vol_tot) < wl.depth_min_volume:
                continue
            seen.add(ticker)
            ranked_candidates.append((vol_24h, vol_tot, ticker))

        ranked_candidates.sort(key=lambda item: (-item[0], -item[1], item[2]))
        target_tickers = (pinned_tickers + [item[2] for item in ranked_candidates])[: wl.max_depth_markets]

        endpoint_results = [
            result
            for _, result in capture_batch_items(
                context,
                target_tickers,
                lambda ticker: {
                    "source_name": self.source_name,
                    "endpoint_name": "orderbook",
                    "job_name": "depth",
                    "path_params": {"ticker": ticker},
                    "request_key": f"orderbook:{ticker}",
                    "assess_payload": _assess_orderbook_payload,
                    "is_empty_valid": False,
                    "schema_scope_key": "orderbook",
                },
                max_workers=source_max_workers(context, self.source_name),
            )
        ]
        completeness, blocked, cooldown_until_utc, detail_notes = collect_worker_results(endpoint_results)

        return finalize_job_result(
            context,
            source_name=self.source_name,
            job_name="depth",
            started_at_utc=started_at_utc,
            finished_at_utc=context.now_utc(),
            endpoint_results=endpoint_results,
            discovery_results=discovery_results,
            discovery_label="discovery",
            completeness=completeness,
            blocked=blocked,
            cooldown_until_utc=cooldown_until_utc,
            detail_notes=detail_notes,
            default_detail=f"orderbook_markets={len(target_tickers)}",
            item_count=sum(r.item_count for r in endpoint_results),
        )

    def run_backfill(self, context: StreamRunContext) -> SourceBackfillResult:
        """Incrementally backfill settled Kalshi NFL markets and historical candlesticks."""
        started_at_utc = context.now_utc()
        wl = context.watchlist.kalshi
        series_tickers, discovery_results, discovery_cooldown = self._load_or_discover_series(context)
        if discovery_cooldown is not None:
            return cooldown_backfill_result(
                self.source_name, discovery_results, discovery_cooldown, "catalog_autodiscover_cooldown"
            )

        window_end_utc = started_at_utc
        end_ts = int(window_end_utc.timestamp())
        end_ts_str = str(end_ts)
        default_start_utc = window_end_utc - timedelta(days=wl.backfill_lookback_days)
        default_start_ts = int(default_start_utc.timestamp())

        tracker = BackfillTracker(context, self.source_name, started_at_utc, window_end_utc, discovery_results)
        stop_event = threading.Event()
        max_workers = source_max_workers(context, self.source_name)

        series_tasks: list[tuple[str, datetime, int]] = []
        for series_ticker in series_tickers:
            window = resolve_entity_backfill_window(
                context.spool,
                self.source_name,
                "markets",
                f"backfill:settled:{series_ticker}",
                default_start_utc=default_start_utc,
                end_ts=end_ts,
            )
            if window is None:
                continue
            query_min_settled_ts = max(default_start_ts, window[0] - _SETTLED_OVERLAP_SECONDS)
            series_tasks.append(
                (series_ticker, datetime.fromtimestamp(query_min_settled_ts, tz=UTC), query_min_settled_ts)
            )

        def _fetch_settled_series(
            task: tuple[str, datetime, int],
        ) -> tuple[str, datetime, list[CapturedEndpointResult], list[str], bool]:
            series_ticker, series_start_utc, min_settled_ts = task
            results, notes, partial = paginate_endpoint(
                context,
                source_name=self.source_name,
                endpoint_name="markets",
                job_name="backfill",
                base_query={
                    "series_ticker": series_ticker,
                    "status": "settled",
                    "min_settled_ts": min_settled_ts,
                    "limit": 1000,
                },
                base_request_key=f"backfill:settled:{series_ticker}",
                assess_payload=_assess_markets_payload,
                max_pages=_MAX_PAGINATION_PAGES,
                repeat_note=f"repeating_settled_cursor:{series_ticker}",
                truncated_note=f"settled_pagination_truncated:{series_ticker}",
                schema_scope_key="markets",
                stop_event=stop_event,
            )
            return series_ticker, series_start_utc, results, notes, partial

        settled_markets: list[tuple[str, str]] = []
        settled_markets_by_series: dict[str, set[str]] = {}
        settled_closed_ts: dict[tuple[str, str], int] = {}
        settled_ok_series: set[str] = set()
        seen_pairs: set[tuple[str, str]] = set()
        for series_ticker, series_start_utc, steps, notes, partial in run_workers(
            series_tasks, _fetch_settled_series, max_workers, stop_event
        ):
            series_succeeded = bool(steps) and not partial
            for step in steps:
                if not tracker.record_step("markets", series_ticker, series_start_utc, step, end_ts_str):
                    series_succeeded = False
                    break
                if step.completeness_status == "partial":
                    series_succeeded = False
                if step.not_modified:
                    continue
                for market in _extract_mapping_list(step.payload, "markets"):
                    m_ticker = str(market.get("ticker") or "").strip()
                    pair = (series_ticker, m_ticker)
                    if m_ticker and not _is_excluded_ticker(m_ticker, wl):
                        settled_markets_by_series.setdefault(series_ticker, set()).add(m_ticker)
                        if (closed_ts := _parse_kalshi_settled_ts(market)) is not None:
                            prev_closed = settled_closed_ts.get(pair)
                            if prev_closed is None or closed_ts > prev_closed:
                                settled_closed_ts[pair] = closed_ts
                        if pair not in seen_pairs:
                            seen_pairs.add(pair)
                            settled_markets.append(pair)
            if series_succeeded and any(not step.not_modified for step in steps):
                settled_ok_series.add(series_ticker)
            if partial:
                tracker.completeness = "partial"
            tracker.detail_notes.extend(notes)

        if not tracker.blocked:
            open_markets: list[tuple[str, str]] = []
            snapshot_cache = load_cached_json_cursor(
                context.spool, self.source_name, "markets", _MARKETS_SNAPSHOT_CACHE_KEY
            )
            for s_ticker, m_ticker, _ in _iter_cached_markets(snapshot_cache, wl):
                pair = (s_ticker, m_ticker)
                if pair not in seen_pairs:
                    seen_pairs.add(pair)
                    open_markets.append(pair)

            settled_by_ticker = {m_ticker: s_ticker for s_ticker, m_ticker in settled_markets}
            pinned_pairs: list[tuple[str, str]] = []
            pinned_tickers: set[str] = set()
            for pinned_ticker in wl.pinned_market_tickers:
                cleaned = pinned_ticker.strip()
                if not cleaned or _is_excluded_ticker(cleaned, wl):
                    continue
                pinned_tickers.add(cleaned)
                matched_series = settled_by_ticker.get(cleaned) or (
                    cleaned.split("-", 1)[0] if "-" in cleaned else (series_tickers[0] if series_tickers else "")
                )
                if matched_series:
                    pinned_pairs.append((matched_series, cleaned))

            priority_prefixes = wl.snapshot_series_prefixes
            sorted_settled = sorted(
                settled_markets,
                key=lambda pair: (
                    0 if (priority_prefixes and pair[0].startswith(priority_prefixes)) else 1,
                    pair[0],
                    pair[1],
                ),
            )
            ordered_markets = list(dict.fromkeys([*pinned_pairs, *sorted_settled, *sorted(open_markets)]))

            already_complete_pairs: set[tuple[str, str]] = set()
            eligible_tasks: list[tuple[str, str, int, datetime]] = []
            for series_ticker, market_ticker in ordered_markets:
                pair = (series_ticker, market_ticker)
                window = resolve_entity_backfill_window(
                    context.spool,
                    self.source_name,
                    "candlesticks",
                    f"candlesticks:{series_ticker}:{market_ticker}",
                    default_start_utc=default_start_utc,
                    end_ts=end_ts,
                    closed_ts=settled_closed_ts.get(pair),
                    is_pinned=market_ticker in pinned_tickers,
                )
                if window is None:
                    already_complete_pairs.add(pair)
                    continue
                eligible_tasks.append((series_ticker, market_ticker, window[0], window[1]))

            candle_tasks = eligible_tasks[:_MAX_BACKFILL_CANDLESTICKS]
            if len(eligible_tasks) > len(candle_tasks):
                tracker.completeness = "partial"
                tracker.detail_notes.append(f"candlesticks_truncated:{len(candle_tasks)}/{len(eligible_tasks)}")

            before_candle_results = len(tracker.results)
            tracker.record_batch(
                candle_tasks,
                endpoint_name="candlesticks",
                describe=lambda task: (
                    f"{task[0]}:{task[1]}",
                    task[3],
                    {
                        "source_name": self.source_name,
                        "endpoint_name": "candlesticks",
                        "job_name": "backfill",
                        "path_params": {"series_ticker": task[0], "ticker": task[1]},
                        "query_params": {
                            "start_ts": task[2],
                            "end_ts": end_ts,
                            "period_interval": wl.candlestick_period_interval_minutes,
                        },
                        "request_key": f"candlesticks:{task[0]}:{task[1]}",
                        "assess_payload": _assess_candlesticks_payload,
                        "is_empty_valid": False,
                        "next_cursor": end_ts_str,
                        "schema_scope_key": "candlesticks",
                    },
                ),
                cursor_value=end_ts_str,
                max_workers=max_workers,
                stop_event=stop_event,
            )

            candle_results = tracker.results[before_candle_results:]
            failed_candle_keys = {
                res.entity_key for res in candle_results if res.endpoint_name == "candlesticks" and not res.succeeded
            }
            succeeded_candle_keys = {
                res.entity_key for res in candle_results if res.endpoint_name == "candlesticks" and res.succeeded
            }
            selected_candle_pairs = {(task[0], task[1]) for task in candle_tasks}
            for series_ticker in sorted(settled_ok_series):
                markets_in_series = settled_markets_by_series.get(series_ticker, ())
                series_complete = True
                for m_ticker in markets_in_series:
                    pair = (series_ticker, m_ticker)
                    if pair in already_complete_pairs:
                        continue
                    entity_key = f"{series_ticker}:{m_ticker}"
                    if pair not in selected_candle_pairs or entity_key in failed_candle_keys:
                        series_complete = False
                        break
                    if (tracker.blocked or stop_event.is_set()) and entity_key not in succeeded_candle_keys:
                        series_complete = False
                        break
                if series_complete:
                    update_endpoint_cursor(
                        context.spool,
                        self.source_name,
                        "markets",
                        f"backfill:settled:{series_ticker}",
                        end_ts_str,
                        captured_at_utc=window_end_utc,
                    )

        return tracker.finalize()


__all__ = ["KalshiSource", "classify_kalshi_market_tier"]
