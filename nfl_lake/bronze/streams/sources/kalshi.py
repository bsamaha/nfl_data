"""Kalshi NFL (`KXNFL*`) market stream source plugin."""

from __future__ import annotations

import threading
from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import UTC, datetime, timedelta

from nfl_lake.bronze.streams.config import KalshiWatchlistConfig

from .base import (
    BackfillTracker,
    CapturedEndpointResult,
    CompletenessAssessment,
    SourceBackfillResult,
    SourceJobResult,
    StreamRunContext,
    capture_endpoint_json,
    collect_worker_results,
    cooldown_job_result,
    finalize_job_result,
    is_cooldown_error,
    load_cached_json_cursor,
    parse_int_cursor,
    parse_optional_float,
    parse_utc_iso,
    run_ordered_source_jobs,
    run_workers,
    save_cached_json_cursor,
    summarize_endpoint_results,
)

_MAX_PAGINATION_PAGES = 200
_MAX_BACKFILL_CANDLESTICKS = 200
_SERIES_CATALOG_KEY = "catalog"
_MARKETS_SNAPSHOT_CACHE_KEY = "snapshot_cache"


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
        levels = sum(len(book[k]) for k in ("yes", "no", "yes_dollars", "no_dollars") if isinstance(book.get(k), list))
        return CompletenessAssessment("complete", levels, f"levels={levels}")
    if "yes" in payload or "no" in payload:
        levels = sum(len(payload[k]) for k in ("yes", "no") if isinstance(payload.get(k), list))
        return CompletenessAssessment("complete", levels, f"levels={levels}")
    return CompletenessAssessment("partial", 0, "missing_orderbook_payload")


def _assess_candlesticks_payload(payload: object) -> CompletenessAssessment:
    return _assess_mapping_list(payload, "candlesticks", "missing_candlesticks_list")


def _extract_mapping_list(payload: object, key: str, *, allow_top_list: bool = False) -> list[Mapping[str, object]]:
    items = (
        payload
        if allow_top_list and isinstance(payload, list)
        else (payload.get(key) if isinstance(payload, Mapping) else None)
    )
    return [item for item in items if isinstance(item, Mapping)] if isinstance(items, list) else []


def _next_cursor_step(
    payload: object,
    seen_cursors: set[str],
    repeat_note: str,
    notes: list[str],
) -> tuple[str | None, bool]:
    next_cursor = payload.get("cursor") if isinstance(payload, Mapping) else None
    if not isinstance(next_cursor, str) or not next_cursor.strip():
        return None, False
    if next_cursor in seen_cursors:
        notes.append(repeat_note)
        return None, True
    seen_cursors.add(next_cursor)
    return next_cursor, False


class KalshiSource:
    """Kalshi `KXNFL*` NFL market discovery, snapshot, orderbook depth, and backfill plugin."""

    source_name = "kalshi"

    def __init__(self, *, max_workers: int | None = None) -> None:
        self._max_workers = max_workers

    def _resolve_worker_count(self, context: StreamRunContext) -> int:
        if self._max_workers is not None:
            return max(1, self._max_workers)
        source_cfg = context.streams_catalog.get_source(self.source_name)
        return source_cfg.max_workers if context.transport.uses_live_pool else 1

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

        discovered: set[str] = set()
        endpoint_results: list[CapturedEndpointResult] = []
        seen_cursors: set[str] = set()
        cursor: str | None = None
        completeness = "complete"
        detail_notes: list[str] = []
        cooldown_until_utc: datetime | None = None
        blocked = False
        used_not_modified = False

        for page_index in range(_MAX_PAGINATION_PAGES):
            query_params: dict[str, str | int | bool | None] = {"category": wl.series_category}
            request_key = _SERIES_CATALOG_KEY if page_index == 0 else f"{_SERIES_CATALOG_KEY}:cursor:{cursor}"
            if cursor:
                query_params["cursor"] = cursor

            result = capture_endpoint_json(
                context,
                source_name=self.source_name,
                endpoint_name="series",
                job_name="catalog",
                query_params=query_params,
                request_key=request_key,
                assess_payload=_assess_series_payload,
                is_empty_valid=False,
            )
            endpoint_results.append(result)

            if not result.succeeded:
                completeness = "partial"
                if result.error_message:
                    detail_notes.append(result.error_message)
                if is_cooldown_error(result.error_kind):
                    cooldown_until_utc = result.cooldown_until_utc
                    blocked = True
                break
            if result.not_modified:
                if page_index == 0:
                    used_not_modified = True
                    discovered.update(previous_tickers)
                break
            if result.completeness_status == "partial":
                completeness = "partial"
                if result.completeness_detail:
                    detail_notes.append(result.completeness_detail)

            for item in _extract_mapping_list(result.payload, "series", allow_top_list=True):
                ticker = str(item.get("ticker") or item.get("series_ticker") or "").strip()
                if _is_allowed_series(ticker, wl):
                    discovered.add(ticker)

            cursor, repeated = _next_cursor_step(result.payload, seen_cursors, "repeating_series_cursor", detail_notes)
            if repeated:
                completeness = "partial"
            if cursor is None:
                break
        else:
            completeness = "partial"
            detail_notes.append("series_pagination_truncated")

        merged_series = sorted(
            t for t in (discovered | set(wl.pinned_series_tickers)) if not _is_excluded_ticker(t, wl)
        )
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
        cached = load_cached_json_cursor(context.spool, self.source_name, "series", _SERIES_CATALOG_KEY)
        if cached is not None:
            return _merge_allowed_series(cached.get("series_tickers", []), wl), [], None

        catalog_result = self._run_catalog(replace(context, cycle_id=f"{context.cycle_id}_catalog"))
        if catalog_result.cycle_status == "cooldown":
            return [], list(catalog_result.endpoint_results), catalog_result.cooldown_until_utc
        refreshed = load_cached_json_cursor(context.spool, self.source_name, "series", _SERIES_CATALOG_KEY)
        raw_tickers = refreshed.get("series_tickers", []) if refreshed is not None else []
        return _merge_allowed_series(raw_tickers, wl), list(catalog_result.endpoint_results), None

    def _run_snapshot(self, context: StreamRunContext) -> SourceJobResult:
        started_at_utc = context.now_utc()
        wl = context.watchlist.kalshi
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
        if previous_snapshot is not None:
            for entry in previous_snapshot.get("markets", []):
                if isinstance(entry, Mapping):
                    s_ticker = str(entry.get("series_ticker") or "")
                    m_ticker = str(entry.get("ticker") or "")
                    if s_ticker and m_ticker and not _is_excluded_ticker(m_ticker, wl):
                        previous_by_series.setdefault(s_ticker, []).append(dict(entry))

        stop_event = threading.Event()
        max_workers = self._resolve_worker_count(context)

        def _fetch_one_series(
            series_ticker: str,
        ) -> tuple[list[CapturedEndpointResult], list[dict[str, object]], str, list[str], datetime | None, bool]:
            s_results: list[CapturedEndpointResult] = []
            s_markets: list[dict[str, object]] = []
            s_seen: set[str] = set()
            s_completeness = "complete"
            s_notes: list[str] = []
            s_cooldown: datetime | None = None
            s_blocked = False
            seen_cursors: set[str] = set()
            cursor: str | None = None
            if stop_event.is_set():
                return s_results, s_markets, "partial", s_notes, None, False
            for page_index in range(_MAX_PAGINATION_PAGES):
                if stop_event.is_set():
                    s_completeness = "partial"
                    break
                query_params: dict[str, str | int | bool | None] = {
                    "series_ticker": series_ticker,
                    "status": "open",
                    "limit": 1000,
                }
                request_key = (
                    f"markets:open:{series_ticker}"
                    if page_index == 0
                    else f"markets:open:{series_ticker}:cursor:{cursor}"
                )
                if cursor:
                    query_params["cursor"] = cursor

                result = capture_endpoint_json(
                    context,
                    source_name=self.source_name,
                    endpoint_name="markets",
                    job_name="snapshot",
                    query_params=query_params,
                    request_key=request_key,
                    assess_payload=_assess_markets_payload,
                    is_empty_valid=False,
                )
                s_results.append(result)

                if not result.succeeded:
                    s_completeness = "partial"
                    if result.error_message:
                        s_notes.append(result.error_message)
                    if is_cooldown_error(result.error_kind):
                        s_cooldown = result.cooldown_until_utc
                        s_blocked = True
                        stop_event.set()
                    break
                if result.not_modified:
                    if page_index == 0:
                        for prev_entry in previous_by_series.get(series_ticker, []):
                            m_ticker = str(prev_entry.get("ticker") or "")
                            if m_ticker and m_ticker not in s_seen:
                                s_seen.add(m_ticker)
                                s_markets.append(prev_entry)
                    break
                if result.completeness_status == "partial":
                    s_completeness = "partial"
                    if result.completeness_detail:
                        s_notes.append(result.completeness_detail)

                for market in _extract_mapping_list(result.payload, "markets"):
                    m_ticker = str(market.get("ticker") or "").strip()
                    if not m_ticker or _is_excluded_ticker(m_ticker, wl) or m_ticker in s_seen:
                        continue
                    s_seen.add(m_ticker)
                    entry_payload: dict[str, object] = {"series_ticker": series_ticker, "ticker": m_ticker}
                    if (vol_24h := parse_optional_float(market.get("volume_24h_fp"))) is not None:
                        entry_payload["volume_24h"] = vol_24h
                    if (vol_tot := parse_optional_float(market.get("volume_fp"))) is not None:
                        entry_payload["volume"] = vol_tot
                    close_time = market.get("close_time") or market.get("expected_expiration_time")
                    if isinstance(close_time, str) and close_time.strip():
                        entry_payload["close_time"] = close_time.strip()
                    s_markets.append(entry_payload)

                cursor, repeated = _next_cursor_step(
                    result.payload, seen_cursors, f"repeating_markets_cursor:{series_ticker}", s_notes
                )
                if repeated:
                    s_completeness = "partial"
                if cursor is None:
                    break
            else:
                s_completeness = "partial"
                s_notes.append(f"markets_pagination_truncated:{series_ticker}")
            return s_results, s_markets, s_completeness, s_notes, s_cooldown, s_blocked

        series_outputs = run_workers(snapshot_series, _fetch_one_series, max_workers, stop_event)

        endpoint_results: list[CapturedEndpointResult] = []
        discovered_markets: list[dict[str, object]] = []
        seen_market_tickers: set[str] = set()
        completeness = "complete"
        detail_notes: list[str] = []
        cooldown_until_utc: datetime | None = None
        blocked = False

        for s_res, s_mkts, s_comp, s_notes, s_cd, s_blk in series_outputs:
            endpoint_results.extend(s_res)
            for item in s_mkts:
                m_ticker = str(item.get("ticker") or "")
                if m_ticker and m_ticker not in seen_market_tickers:
                    seen_market_tickers.add(m_ticker)
                    discovered_markets.append(item)
            if s_comp == "partial":
                completeness = "partial"
            detail_notes.extend(s_notes)
            if s_blk:
                blocked = True
                if s_cd is not None and (cooldown_until_utc is None or s_cd > cooldown_until_utc):
                    cooldown_until_utc = s_cd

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
        cached = load_cached_json_cursor(context.spool, self.source_name, "markets", _MARKETS_SNAPSHOT_CACHE_KEY)
        if cached is not None:
            entries = [dict(e) for e in cached.get("markets", []) if isinstance(e, Mapping) and e.get("ticker")]
            return entries, [], None

        snapshot_result = self._run_snapshot(replace(context, cycle_id=f"{context.cycle_id}_snapshot"))
        if snapshot_result.cycle_status == "cooldown":
            return [], list(snapshot_result.endpoint_results), snapshot_result.cooldown_until_utc
        refreshed = load_cached_json_cursor(context.spool, self.source_name, "markets", _MARKETS_SNAPSHOT_CACHE_KEY)
        entries = (
            [dict(e) for e in refreshed.get("markets", []) if isinstance(e, Mapping) and e.get("ticker")]
            if refreshed is not None
            else []
        )
        return entries, list(snapshot_result.endpoint_results), None

    def _run_depth(self, context: StreamRunContext) -> SourceJobResult:
        started_at_utc = context.now_utc()
        wl = context.watchlist.kalshi
        open_entries, discovery_results, discovery_cooldown = self._load_or_discover_open_markets(context)
        if discovery_cooldown is not None:
            return cooldown_job_result(
                self.source_name, "depth", discovery_results, discovery_cooldown, "snapshot_autodiscover_cooldown"
            )

        pinned_tickers: list[str] = []
        seen: set[str] = set()
        for pinned_ticker in wl.pinned_market_tickers:
            cleaned = pinned_ticker.strip()
            if cleaned and cleaned not in seen and not _is_excluded_ticker(cleaned, wl):
                seen.add(cleaned)
                pinned_tickers.append(cleaned)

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
            close_dt = parse_utc_iso(entry.get("close_time"))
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

        stop_event = threading.Event()
        max_workers = self._resolve_worker_count(context)

        def _fetch_one_book(ticker: str) -> CapturedEndpointResult | None:
            if stop_event.is_set():
                return None
            result = capture_endpoint_json(
                context,
                source_name=self.source_name,
                endpoint_name="orderbook",
                job_name="depth",
                path_params={"ticker": ticker},
                request_key=f"orderbook:{ticker}",
                assess_payload=_assess_orderbook_payload,
                is_empty_valid=False,
            )
            if not result.succeeded and is_cooldown_error(result.error_kind):
                stop_event.set()
            return result

        endpoint_results = [
            r for r in run_workers(target_tickers, _fetch_one_book, max_workers, stop_event) if r is not None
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
            ok_c, _, err_c, wire_b, _ = summarize_endpoint_results(discovery_results)
            return SourceBackfillResult(
                source_name=self.source_name,
                cycle_status="cooldown",
                completeness_status="partial",
                request_count=len(discovery_results),
                ok_count=ok_c,
                error_count=err_c,
                total_wire_bytes=wire_b,
                written_backfill_rows=0,
                item_count=0,
                detail="catalog_autodiscover_cooldown",
                cooldown_until_utc=discovery_cooldown,
            )

        window_end_utc = started_at_utc
        end_ts = int(window_end_utc.timestamp())
        default_start_utc = window_end_utc - timedelta(days=wl.backfill_lookback_days)
        default_start_ts = int(default_start_utc.timestamp())

        tracker = BackfillTracker(context, self.source_name, started_at_utc, window_end_utc, discovery_results)
        settled_markets: list[tuple[str, str]] = []
        seen_pairs: set[tuple[str, str]] = set()

        for series_ticker in series_tickers:
            settled_key = f"backfill:settled:{series_ticker}"
            settled_state = context.spool.get_endpoint_state(self.source_name, "markets", settled_key)
            prev_settled_ts = parse_int_cursor(settled_state.last_cursor if settled_state is not None else None)
            series_start_utc = (
                datetime.fromtimestamp(max(default_start_ts, prev_settled_ts), tz=UTC)
                if prev_settled_ts is not None
                else default_start_utc
            )

            seen_cursors: set[str] = set()
            cursor: str | None = None
            for page_index in range(_MAX_PAGINATION_PAGES):
                query_params: dict[str, str | int | bool | None] = {
                    "series_ticker": series_ticker,
                    "status": "settled",
                    "limit": 1000,
                }
                request_key = settled_key if page_index == 0 else f"{settled_key}:cursor:{cursor}"
                if cursor:
                    query_params["cursor"] = cursor

                result = capture_endpoint_json(
                    context,
                    source_name=self.source_name,
                    endpoint_name="markets",
                    job_name="backfill",
                    query_params=query_params,
                    request_key=request_key,
                    assess_payload=_assess_markets_payload,
                    is_empty_valid=False,
                    next_cursor=str(end_ts) if page_index == 0 else None,
                )
                if not tracker.record_step("markets", series_ticker, series_start_utc, result, str(end_ts)):
                    break

                for market in _extract_mapping_list(result.payload, "markets"):
                    m_ticker = str(market.get("ticker") or "").strip()
                    pair = (series_ticker, m_ticker)
                    if m_ticker and not _is_excluded_ticker(m_ticker, wl) and pair not in seen_pairs:
                        seen_pairs.add(pair)
                        settled_markets.append(pair)

                cursor, repeated = _next_cursor_step(
                    result.payload, seen_cursors, f"repeating_settled_cursor:{series_ticker}", tracker.detail_notes
                )
                if repeated:
                    tracker.completeness = "partial"
                if cursor is None:
                    break
            else:
                tracker.completeness = "partial"
                tracker.detail_notes.append(f"settled_pagination_truncated:{series_ticker}")

            if tracker.blocked:
                break

        if not tracker.blocked:
            snapshot_cache = load_cached_json_cursor(
                context.spool, self.source_name, "markets", _MARKETS_SNAPSHOT_CACHE_KEY
            )
            if snapshot_cache is not None:
                for entry in snapshot_cache.get("markets", []):
                    if isinstance(entry, Mapping):
                        s_ticker = str(entry.get("series_ticker") or "").strip()
                        m_ticker = str(entry.get("ticker") or "").strip()
                        pair = (s_ticker, m_ticker)
                        if s_ticker and m_ticker and not _is_excluded_ticker(m_ticker, wl) and pair not in seen_pairs:
                            seen_pairs.add(pair)
                            settled_markets.append(pair)

            settled_by_ticker = {m_ticker: s_ticker for s_ticker, m_ticker in settled_markets}
            ordered_markets: list[tuple[str, str]] = []
            seen_ordered: set[tuple[str, str]] = set()
            for pinned_ticker in wl.pinned_market_tickers:
                cleaned = pinned_ticker.strip()
                if not cleaned or _is_excluded_ticker(cleaned, wl):
                    continue
                matched_series = settled_by_ticker.get(cleaned) or (
                    cleaned.split("-", 1)[0] if "-" in cleaned else (series_tickers[0] if series_tickers else "")
                )
                pair = (matched_series, cleaned)
                if matched_series and pair not in seen_ordered:
                    seen_ordered.add(pair)
                    ordered_markets.append(pair)
            for pair in sorted(settled_markets):
                if pair not in seen_ordered:
                    seen_ordered.add(pair)
                    ordered_markets.append(pair)

            candle_targets: list[tuple[str, str, str, int, datetime]] = []
            for series_ticker, market_ticker in ordered_markets:
                candle_key = f"candlesticks:{series_ticker}:{market_ticker}"
                candle_state = context.spool.get_endpoint_state(self.source_name, "candlesticks", candle_key)
                prev_end_ts = parse_int_cursor(candle_state.last_cursor if candle_state is not None else None)
                start_ts = max(default_start_ts, prev_end_ts) if prev_end_ts is not None else default_start_ts
                if start_ts >= end_ts:
                    continue
                candle_targets.append(
                    (series_ticker, market_ticker, candle_key, start_ts, datetime.fromtimestamp(start_ts, tz=UTC))
                )
                if len(candle_targets) >= _MAX_BACKFILL_CANDLESTICKS:
                    break

            stop_event = threading.Event()
            max_workers = self._resolve_worker_count(context)

            def _fetch_one_candlestick(
                target: tuple[str, str, str, int, datetime],
            ) -> tuple[str, str, datetime, CapturedEndpointResult] | None:
                if stop_event.is_set():
                    return None
                series_ticker, market_ticker, candle_key, start_ts, entity_start_utc = target
                result = capture_endpoint_json(
                    context,
                    source_name=self.source_name,
                    endpoint_name="candlesticks",
                    job_name="backfill",
                    path_params={"series_ticker": series_ticker, "ticker": market_ticker},
                    query_params={
                        "start_ts": start_ts,
                        "end_ts": end_ts,
                        "period_interval": wl.candlestick_period_interval_minutes,
                    },
                    request_key=candle_key,
                    assess_payload=_assess_candlesticks_payload,
                    is_empty_valid=False,
                    next_cursor=str(end_ts),
                )
                if not result.succeeded and is_cooldown_error(result.error_kind):
                    stop_event.set()
                return series_ticker, market_ticker, entity_start_utc, result

            for item_output in run_workers(candle_targets, _fetch_one_candlestick, max_workers, stop_event):
                if item_output is None:
                    continue
                series_ticker, market_ticker, entity_start_utc, result = item_output
                if (
                    not tracker.record_step(
                        "candlesticks",
                        f"{series_ticker}:{market_ticker}",
                        entity_start_utc,
                        result,
                        str(end_ts),
                    )
                    and tracker.blocked
                ):
                    break

        return tracker.finalize()


__all__ = ["KalshiSource"]
