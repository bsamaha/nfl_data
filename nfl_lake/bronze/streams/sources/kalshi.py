"""Kalshi NFL (`KXNFL*`) market stream source plugin."""

from __future__ import annotations

import threading
from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from datetime import UTC, datetime, timedelta

from nfl_lake.bronze.streams.config import KalshiWatchlistConfig
from nfl_lake.bronze.streams.spool import EndpointStateRecord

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


def _paginate_endpoint(
    context: StreamRunContext,
    *,
    source_name: str,
    endpoint_name: str,
    job_name: str,
    base_query: Mapping[str, str | int | bool | None],
    base_request_key: str,
    assess_payload: Callable[[object], CompletenessAssessment],
    repeat_note: str,
    truncated_note: str,
    first_page_cursor: str | None = None,
    schema_scope_key: str | None = None,
    stop_event: threading.Event | None = None,
) -> tuple[list[CapturedEndpointResult], list[str], bool]:
    results: list[CapturedEndpointResult] = []
    notes: list[str] = []
    seen_cursors: set[str] = set()
    cursor: str | None = None
    if stop_event is not None and stop_event.is_set():
        return results, notes, True

    def _page0_cursor(payload: object, existing: EndpointStateRecord | None) -> str | None:
        raw_next = payload.get("cursor") if isinstance(payload, Mapping) else None
        if isinstance(raw_next, str) and raw_next.strip():
            return existing.last_cursor if existing is not None else None
        return first_page_cursor

    for page_index in range(_MAX_PAGINATION_PAGES):
        if stop_event is not None and stop_event.is_set():
            return results, notes, True
        query_params = dict(base_query)
        request_key = base_request_key if page_index == 0 else f"{base_request_key}:cursor:{cursor}"
        if cursor:
            query_params["cursor"] = cursor

        result = capture_endpoint_json(
            context,
            source_name=source_name,
            endpoint_name=endpoint_name,
            job_name=job_name,
            query_params=query_params,
            request_key=request_key,
            assess_payload=assess_payload,
            is_empty_valid=False,
            compute_cursor=_page0_cursor if first_page_cursor is not None and page_index == 0 else None,
            schema_scope_key=schema_scope_key,
            persist_endpoint_state=page_index == 0,
        )
        results.append(result)

        if not result.succeeded:
            if stop_event is not None and is_cooldown_error(result.error_kind):
                stop_event.set()
            return results, notes, False
        if result.not_modified:
            return results, notes, False

        cursor, repeated = _next_cursor_step(result.payload, seen_cursors, repeat_note, notes)
        if repeated:
            return results, notes, True
        if cursor is None:
            if first_page_cursor is not None and page_index > 0:
                existing_base = context.spool.get_endpoint_state(source_name, endpoint_name, base_request_key)
                if existing_base is not None:
                    context.spool.upsert_endpoint_state(
                        source_name=source_name,
                        endpoint_name=endpoint_name,
                        request_key=base_request_key,
                        last_payload_sha256=existing_base.last_payload_sha256,
                        etag=existing_base.etag,
                        last_modified=existing_base.last_modified,
                        last_schema_fingerprint=existing_base.last_schema_fingerprint,
                        last_schema_json=existing_base.last_schema_json,
                        last_captured_at_utc=existing_base.last_captured_at_utc,
                        last_cursor=first_page_cursor,
                    )
            return results, notes, False

    notes.append(truncated_note)
    return results, notes, True


class KalshiSource:
    """Kalshi `KXNFL*` NFL market discovery, snapshot, orderbook depth, and backfill plugin."""

    source_name = "kalshi"

    def _max_workers(self, context: StreamRunContext) -> int:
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

        endpoint_results, page_notes, page_partial = _paginate_endpoint(
            context,
            source_name=self.source_name,
            endpoint_name="series",
            job_name="catalog",
            base_query={"category": wl.series_category},
            base_request_key=_SERIES_CATALOG_KEY,
            assess_payload=_assess_series_payload,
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
        stop_event = threading.Event()

        def _fetch_one_series(
            series_ticker: str,
        ) -> tuple[str, list[CapturedEndpointResult], list[str], bool]:
            results, notes, partial = _paginate_endpoint(
                context,
                source_name=self.source_name,
                endpoint_name="markets",
                job_name="snapshot",
                base_query={"series_ticker": series_ticker, "status": "open", "limit": 1000},
                base_request_key=f"markets:open:{series_ticker}",
                assess_payload=_assess_markets_payload,
                repeat_note=f"repeating_markets_cursor:{series_ticker}",
                truncated_note=f"markets_pagination_truncated:{series_ticker}",
                schema_scope_key="markets",
                stop_event=stop_event,
            )
            return series_ticker, results, notes, partial

        series_outputs = run_workers(snapshot_series, _fetch_one_series, self._max_workers(context), stop_event)

        previous_by_series: dict[str, list[dict[str, object]]] = {}
        if any(s_results and s_results[0].not_modified for _, s_results, _, _ in series_outputs):
            previous_snapshot = load_cached_json_cursor(
                context.spool, self.source_name, "markets", _MARKETS_SNAPSHOT_CACHE_KEY
            )
            for s_ticker, _, entry in _iter_cached_markets(previous_snapshot, wl):
                previous_by_series.setdefault(s_ticker, []).append(entry)

        endpoint_results: list[CapturedEndpointResult] = []
        discovered_markets: list[dict[str, object]] = []
        seen_market_tickers: set[str] = set()
        page_notes: list[str] = []
        page_partial = False

        for series_ticker, s_results, s_notes, s_partial in series_outputs:
            endpoint_results.extend(s_results)
            if s_partial:
                page_partial = True
            page_notes.extend(s_notes)
            if s_results and s_results[0].not_modified:
                for prev_entry in previous_by_series.get(series_ticker, ()):
                    m_ticker = str(prev_entry.get("ticker") or "")
                    if m_ticker and m_ticker not in seen_market_tickers:
                        seen_market_tickers.add(m_ticker)
                        discovered_markets.append(prev_entry)
                continue
            for result in s_results:
                if not result.succeeded or result.not_modified:
                    continue
                for market in _extract_mapping_list(result.payload, "markets"):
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
                    discovered_markets.append(entry_payload)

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
        def _extract_cached() -> list[dict[str, object]] | None:
            cached = load_cached_json_cursor(context.spool, self.source_name, "markets", _MARKETS_SNAPSHOT_CACHE_KEY)
            if cached is None:
                return None
            return [dict(e) for e in cached.get("markets", []) if isinstance(e, Mapping) and e.get("ticker")]

        if (entries := _extract_cached()) is not None:
            return entries, [], None

        snapshot_result = self._run_snapshot(replace(context, cycle_id=f"{context.cycle_id}_snapshot"))
        if snapshot_result.cycle_status == "cooldown":
            return [], list(snapshot_result.endpoint_results), snapshot_result.cooldown_until_utc
        return _extract_cached() or [], list(snapshot_result.endpoint_results), None

    def _run_depth(self, context: StreamRunContext) -> SourceJobResult:
        started_at_utc = context.now_utc()
        wl = context.watchlist.kalshi
        open_entries, discovery_results, discovery_cooldown = self._load_or_discover_open_markets(context)
        if discovery_cooldown is not None:
            return cooldown_job_result(
                self.source_name, "depth", discovery_results, discovery_cooldown, "snapshot_autodiscover_cooldown"
            )

        pinned_tickers = list(
            dict.fromkeys(
                cleaned
                for raw in wl.pinned_market_tickers
                if (cleaned := raw.strip()) and not _is_excluded_ticker(cleaned, wl)
            )
        )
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
                schema_scope_key="orderbook",
            )
            if not result.succeeded and is_cooldown_error(result.error_kind):
                stop_event.set()
            return result

        endpoint_results = [
            r
            for r in run_workers(target_tickers, _fetch_one_book, self._max_workers(context), stop_event)
            if r is not None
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
                self.source_name,
                "cooldown",
                "partial",
                len(discovery_results),
                ok_c,
                err_c,
                wire_b,
                0,
                0,
                "catalog_autodiscover_cooldown",
                discovery_cooldown,
            )

        window_end_utc = started_at_utc
        end_ts = int(window_end_utc.timestamp())
        end_ts_str = str(end_ts)
        default_start_utc = window_end_utc - timedelta(days=wl.backfill_lookback_days)
        default_start_ts = int(default_start_utc.timestamp())

        tracker = BackfillTracker(context, self.source_name, started_at_utc, window_end_utc, discovery_results)
        stop_event = threading.Event()
        max_workers = self._max_workers(context)

        series_tasks: list[tuple[str, datetime, int]] = []
        for series_ticker in series_tickers:
            settled_state = context.spool.get_endpoint_state(
                self.source_name, "markets", f"backfill:settled:{series_ticker}"
            )
            prev_settled_ts = parse_int_cursor(settled_state.last_cursor if settled_state is not None else None)
            series_start_ts = (
                max(default_start_ts, prev_settled_ts) if prev_settled_ts is not None else default_start_ts
            )
            series_start_utc = (
                datetime.fromtimestamp(series_start_ts, tz=UTC) if prev_settled_ts is not None else default_start_utc
            )
            if series_start_ts >= end_ts or series_start_utc >= window_end_utc:
                continue
            series_tasks.append((series_ticker, series_start_utc, series_start_ts))

        def _fetch_settled_series(
            task: tuple[str, datetime, int],
        ) -> tuple[str, datetime, list[CapturedEndpointResult], list[str], bool]:
            series_ticker, series_start_utc, min_settled_ts = task
            results, notes, partial = _paginate_endpoint(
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
                repeat_note=f"repeating_settled_cursor:{series_ticker}",
                truncated_note=f"settled_pagination_truncated:{series_ticker}",
                first_page_cursor=end_ts_str,
                schema_scope_key="markets",
                stop_event=stop_event,
            )
            return series_ticker, series_start_utc, results, notes, partial

        settled_markets: list[tuple[str, str]] = []
        seen_pairs: set[tuple[str, str]] = set()
        for series_ticker, series_start_utc, steps, notes, partial in run_workers(
            series_tasks, _fetch_settled_series, max_workers, stop_event
        ):
            for step in steps:
                if not tracker.record_step("markets", series_ticker, series_start_utc, step, end_ts_str):
                    break
                if step.not_modified:
                    continue
                for market in _extract_mapping_list(step.payload, "markets"):
                    m_ticker = str(market.get("ticker") or "").strip()
                    pair = (series_ticker, m_ticker)
                    if m_ticker and not _is_excluded_ticker(m_ticker, wl) and pair not in seen_pairs:
                        seen_pairs.add(pair)
                        settled_markets.append(pair)
            if partial:
                tracker.completeness = "partial"
            tracker.detail_notes.extend(notes)

        if not tracker.blocked:
            snapshot_cache = load_cached_json_cursor(
                context.spool, self.source_name, "markets", _MARKETS_SNAPSHOT_CACHE_KEY
            )
            for s_ticker, m_ticker, _ in _iter_cached_markets(snapshot_cache, wl):
                pair = (s_ticker, m_ticker)
                if pair not in seen_pairs:
                    seen_pairs.add(pair)
                    settled_markets.append(pair)

            settled_by_ticker = {m_ticker: s_ticker for s_ticker, m_ticker in settled_markets}
            pinned_pairs: list[tuple[str, str]] = []
            for pinned_ticker in wl.pinned_market_tickers:
                cleaned = pinned_ticker.strip()
                if not cleaned or _is_excluded_ticker(cleaned, wl):
                    continue
                matched_series = settled_by_ticker.get(cleaned) or (
                    cleaned.split("-", 1)[0] if "-" in cleaned else (series_tickers[0] if series_tickers else "")
                )
                if matched_series:
                    pinned_pairs.append((matched_series, cleaned))
            ordered_markets = list(dict.fromkeys([*pinned_pairs, *sorted(settled_markets)]))

            candle_tasks: list[tuple[str, str, int, datetime]] = []
            for series_ticker, market_ticker in ordered_markets:
                candle_key = f"candlesticks:{series_ticker}:{market_ticker}"
                candle_state = context.spool.get_endpoint_state(self.source_name, "candlesticks", candle_key)
                prev_end_ts = parse_int_cursor(candle_state.last_cursor if candle_state is not None else None)
                start_ts = max(default_start_ts, prev_end_ts) if prev_end_ts is not None else default_start_ts
                if start_ts >= end_ts:
                    continue
                candle_tasks.append((series_ticker, market_ticker, start_ts, datetime.fromtimestamp(start_ts, tz=UTC)))
                if len(candle_tasks) >= _MAX_BACKFILL_CANDLESTICKS:
                    break

            def _fetch_one_candlestick(
                task: tuple[str, str, int, datetime],
            ) -> tuple[str, str, datetime, CapturedEndpointResult] | None:
                if stop_event.is_set():
                    return None
                series_ticker, market_ticker, start_ts, entity_start_utc = task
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
                    request_key=f"candlesticks:{series_ticker}:{market_ticker}",
                    assess_payload=_assess_candlesticks_payload,
                    is_empty_valid=False,
                    next_cursor=end_ts_str,
                    schema_scope_key="candlesticks",
                )
                if not result.succeeded and is_cooldown_error(result.error_kind):
                    stop_event.set()
                return series_ticker, market_ticker, entity_start_utc, result

            for item in run_workers(candle_tasks, _fetch_one_candlestick, max_workers, stop_event):
                if item is not None:
                    series_ticker, market_ticker, entity_start_utc, result = item
                    tracker.record_step(
                        "candlesticks", f"{series_ticker}:{market_ticker}", entity_start_utc, result, end_ts_str
                    )

        return tracker.finalize()


__all__ = ["KalshiSource"]
