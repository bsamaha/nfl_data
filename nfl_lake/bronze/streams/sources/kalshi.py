"""Kalshi NFL (`KXNFL*`) market stream source plugin."""

from __future__ import annotations

import threading
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import UTC, datetime, timedelta

from nfl_lake.bronze.streams.cadence import CAPTURE_JOB_NAMES
from nfl_lake.bronze.streams.config import KalshiWatchlistConfig
from nfl_lake.bronze.streams.spool import CompletenessStatus

from .base import (
    BackfillEndpointResult,
    CapturedEndpointResult,
    CompletenessAssessment,
    SourceBackfillResult,
    SourceJobResult,
    StreamRunContext,
    capture_endpoint_json,
    is_cooldown_error,
    load_cached_json_cursor,
    record_cycle_and_watermark,
    save_cached_json_cursor,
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


def _parse_float(value: object) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return float(str(value).strip())
    except ValueError:
        return None


def _parse_utc_iso(value: object) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.strip())
    except ValueError:
        return None
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)


def _parse_int_cursor(raw_cursor: str | None) -> int | None:
    if not raw_cursor:
        return None
    try:
        return int(raw_cursor)
    except ValueError:
        return None


def _merge_allowed_series(raw_tickers: object, watchlist: KalshiWatchlistConfig) -> list[str]:
    candidates = {t.strip() for t in watchlist.pinned_series_tickers if t.strip()}
    if isinstance(raw_tickers, list):
        candidates.update(t.strip() for t in raw_tickers if isinstance(t, str) and t.strip())
    return sorted(t for t in candidates if not _is_excluded_ticker(t, watchlist))


def _assess_series_payload(payload: object) -> CompletenessAssessment:
    if isinstance(payload, list):
        return CompletenessAssessment("complete", len(payload), f"series={len(payload)}")
    if not isinstance(payload, Mapping):
        return CompletenessAssessment("partial", 0, f"unexpected_payload_type:{type(payload).__name__}")
    series_items = payload.get("series")
    if not isinstance(series_items, list):
        return CompletenessAssessment("partial", 0, "missing_series_list")
    return CompletenessAssessment("complete", len(series_items), f"series={len(series_items)}")


def _assess_markets_payload(payload: object) -> CompletenessAssessment:
    if not isinstance(payload, Mapping):
        return CompletenessAssessment("partial", 0, f"unexpected_payload_type:{type(payload).__name__}")
    markets = payload.get("markets")
    if not isinstance(markets, list):
        return CompletenessAssessment("partial", 0, "missing_markets_list")
    return CompletenessAssessment("complete", len(markets), f"markets={len(markets)}")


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
    if not isinstance(payload, Mapping):
        return CompletenessAssessment("partial", 0, f"unexpected_payload_type:{type(payload).__name__}")
    candles = payload.get("candlesticks")
    if isinstance(candles, list):
        return CompletenessAssessment("complete", len(candles), f"candlesticks={len(candles)}")
    return CompletenessAssessment("partial", 0, "missing_candlesticks_list")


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


def _run_workers[T, R](
    items: Sequence[T],
    worker: Callable[[T], R],
    max_workers: int,
    stop_event: threading.Event,
) -> list[R]:
    if max_workers > 1 and len(items) > 1:
        with ThreadPoolExecutor(max_workers=min(max_workers, len(items))) as executor:
            return list(executor.map(worker, items))
    outputs: list[R] = []
    for item in items:
        outputs.append(worker(item))
        if stop_event.is_set():
            break
    return outputs


def _summarize_results(results: Sequence[CapturedEndpointResult]) -> tuple[int, int, int, int, int]:
    ok_count = sum(1 for r in results if r.succeeded and not r.not_modified)
    not_modified_count = sum(1 for r in results if r.not_modified)
    error_count = sum(1 for r in results if not r.succeeded)
    total_wire_bytes = sum(r.wire_bytes for r in results)
    drift_count = sum(1 for r in results if r.has_drift)
    return ok_count, not_modified_count, error_count, total_wire_bytes, drift_count


def _cooldown_job_result(
    source_name: str,
    job_name: str,
    discovery_results: Sequence[CapturedEndpointResult],
    cooldown_until_utc: datetime,
    detail: str,
) -> SourceJobResult:
    ok_count, not_modified_count, error_count, total_wire_bytes, drift_count = _summarize_results(discovery_results)
    return SourceJobResult(
        source_name=source_name,
        job_names=(job_name,),
        cycle_status="cooldown",
        completeness_status="partial",
        request_count=len(discovery_results),
        ok_count=ok_count,
        not_modified_count=not_modified_count,
        error_count=error_count,
        total_wire_bytes=total_wire_bytes,
        item_count=0,
        drift_count=drift_count,
        detail=detail,
        cooldown_until_utc=cooldown_until_utc,
        endpoint_results=tuple(discovery_results),
    )


def _finalize_job(
    context: StreamRunContext,
    *,
    source_name: str,
    job_name: str,
    started_at_utc: datetime,
    finished_at_utc: datetime,
    endpoint_results: Sequence[CapturedEndpointResult],
    discovery_results: Sequence[CapturedEndpointResult],
    discovery_label: str,
    completeness: str,
    blocked: bool,
    cooldown_until_utc: datetime | None,
    detail_notes: list[str],
    default_detail: str,
    item_count: int,
) -> SourceJobResult:
    ok_count, not_modified_count, error_count, total_wire_bytes, _ = _summarize_results(endpoint_results)
    disc_ok, disc_nm, disc_errors, _, _ = _summarize_results(discovery_results)
    disc_partial = any(r.completeness_status == "partial" for r in discovery_results)
    for disc_result in discovery_results:
        if not disc_result.succeeded and disc_result.error_message:
            detail_notes.append(f"{discovery_label}:{disc_result.error_message}")

    is_partial = completeness == "partial" or error_count > 0 or disc_errors > 0 or disc_partial
    if blocked:
        status_label = "cooldown"
    elif (endpoint_results and error_count > 0 and ok_count == 0 and not_modified_count == 0) or (
        not endpoint_results and disc_errors > 0 and disc_ok == 0 and disc_nm == 0
    ):
        status_label = "error"
    elif is_partial:
        status_label = "partial"
    else:
        status_label = "ok"

    final_completeness: CompletenessStatus = "partial" if is_partial else "complete"
    detail_text = "; ".join(detail_notes) if detail_notes else default_detail

    record_cycle_and_watermark(
        context,
        source_name=source_name,
        job_name=job_name,
        cycle_id=context.cycle_id,
        started_at_utc=started_at_utc,
        finished_at_utc=finished_at_utc,
        cycle_status=status_label,
        request_count=len(endpoint_results),
        ok_count=ok_count,
        not_modified_count=not_modified_count,
        error_count=error_count,
        total_wire_bytes=total_wire_bytes,
        completeness_status=final_completeness,
        detail=detail_text,
        update_watermark=not blocked,
    )

    combined = tuple(discovery_results) + tuple(endpoint_results)
    c_ok, c_nm, c_err, c_bytes, c_drift = _summarize_results(combined)
    return SourceJobResult(
        source_name=source_name,
        job_names=(job_name,),
        cycle_status=status_label,
        completeness_status=final_completeness,
        request_count=len(combined),
        ok_count=c_ok,
        not_modified_count=c_nm,
        error_count=c_err,
        total_wire_bytes=c_bytes,
        item_count=item_count,
        drift_count=c_drift,
        detail=detail_text,
        cooldown_until_utc=cooldown_until_utc,
        endpoint_results=combined,
    )


class KalshiSource:
    """Kalshi `KXNFL*` NFL market discovery, snapshot, orderbook depth, and backfill plugin."""

    source_name = "kalshi"

    def run_jobs(self, context: StreamRunContext, job_names: Sequence[str]) -> SourceJobResult:
        """Execute one or more due capture jobs in dependency order (`catalog` -> `snapshot` -> `depth`)."""
        ordered_jobs = tuple(job for job in CAPTURE_JOB_NAMES if job in job_names)
        if not ordered_jobs:
            raise ValueError(f"unsupported kalshi capture job(s): {list(job_names)!r}")

        handlers = {"catalog": self._run_catalog, "snapshot": self._run_snapshot, "depth": self._run_depth}
        all_endpoint_results: list[CapturedEndpointResult] = []
        total_requests = total_ok = total_not_modified = total_errors = total_wire_bytes = total_items = total_drift = 0
        overall_completeness: CompletenessStatus = "complete"
        overall_status = "ok"
        cooldown_until_utc: datetime | None = None
        details: list[str] = []

        for index, job_name in enumerate(ordered_jobs):
            job_cycle_id = (
                context.cycle_id if len(ordered_jobs) == 1 and index == 0 else f"{context.cycle_id}_{job_name}"
            )
            job_result = handlers[job_name](replace(context, cycle_id=job_cycle_id))

            all_endpoint_results.extend(job_result.endpoint_results)
            total_requests += job_result.request_count
            total_ok += job_result.ok_count
            total_not_modified += job_result.not_modified_count
            total_errors += job_result.error_count
            total_wire_bytes += job_result.total_wire_bytes
            total_items += job_result.item_count
            total_drift += job_result.drift_count
            if job_result.completeness_status == "partial":
                overall_completeness = "partial"
            if job_result.detail:
                details.append(f"{job_name}:{job_result.detail}")
            if job_result.cycle_status == "cooldown":
                overall_status = "cooldown"
                cooldown_until_utc = job_result.cooldown_until_utc
                break
            if job_result.cycle_status in {"error", "partial"} and overall_status == "ok":
                overall_status = job_result.cycle_status

        if overall_status == "ok" and overall_completeness == "partial":
            overall_status = "partial"

        return SourceJobResult(
            source_name=self.source_name,
            job_names=ordered_jobs,
            cycle_status=overall_status,
            completeness_status=overall_completeness,
            request_count=total_requests,
            ok_count=total_ok,
            not_modified_count=total_not_modified,
            error_count=total_errors,
            total_wire_bytes=total_wire_bytes,
            item_count=total_items,
            drift_count=total_drift,
            detail="; ".join(details) if details else None,
            cooldown_until_utc=cooldown_until_utc,
            endpoint_results=tuple(all_endpoint_results),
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
        ok_count, not_modified_count, _, _, _ = _summarize_results(endpoint_results)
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

        return _finalize_job(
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
            return _cooldown_job_result(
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
        source_cfg = context.streams_catalog.get_source(self.source_name)
        max_workers = source_cfg.max_workers if context.transport.uses_live_pool else 1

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
                    if (vol_24h := _parse_float(market.get("volume_24h_fp"))) is not None:
                        entry_payload["volume_24h"] = vol_24h
                    if (vol_tot := _parse_float(market.get("volume_fp"))) is not None:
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

        series_outputs = _run_workers(snapshot_series, _fetch_one_series, max_workers, stop_event)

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
        ok_count, not_modified_count, _, _, _ = _summarize_results(endpoint_results)
        if not blocked and (ok_count > 0 or not_modified_count > 0):
            save_cached_json_cursor(
                context.spool,
                self.source_name,
                "markets",
                _MARKETS_SNAPSHOT_CACHE_KEY,
                {"markets": discovered_markets},
                captured_at_utc=finished_at_utc,
            )

        return _finalize_job(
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
            return _cooldown_job_result(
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
            close_dt = _parse_utc_iso(entry.get("close_time"))
            if window_end is not None and close_dt is not None and not (window_start <= close_dt <= window_end):
                continue
            vol_24h = _parse_float(entry.get("volume_24h")) or 0.0
            vol_tot = _parse_float(entry.get("volume")) or 0.0
            if has_any_volume_metadata and wl.depth_min_volume > 0.0 and max(vol_24h, vol_tot) < wl.depth_min_volume:
                continue
            seen.add(ticker)
            ranked_candidates.append((vol_24h, vol_tot, ticker))

        ranked_candidates.sort(key=lambda item: (-item[0], -item[1], item[2]))
        target_tickers = (pinned_tickers + [item[2] for item in ranked_candidates])[: wl.max_depth_markets]

        stop_event = threading.Event()
        source_cfg = context.streams_catalog.get_source(self.source_name)
        max_workers = source_cfg.max_workers if context.transport.uses_live_pool else 1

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
            r for r in _run_workers(target_tickers, _fetch_one_book, max_workers, stop_event) if r is not None
        ]
        cooldown_until_utc: datetime | None = None
        blocked = False
        completeness = "complete"
        detail_notes: list[str] = []

        for result in endpoint_results:
            if not result.succeeded:
                completeness = "partial"
                if result.error_message:
                    detail_notes.append(result.error_message)
                if is_cooldown_error(result.error_kind):
                    blocked = True
                    if result.cooldown_until_utc is not None and (
                        cooldown_until_utc is None or result.cooldown_until_utc > cooldown_until_utc
                    ):
                        cooldown_until_utc = result.cooldown_until_utc
            elif result.completeness_status == "partial":
                completeness = "partial"
                if result.completeness_detail:
                    detail_notes.append(result.completeness_detail)

        return _finalize_job(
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
            ok_c, _, err_c, wire_b, _ = _summarize_results(discovery_results)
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

        ok_count, not_modified_count, error_count, total_wire_bytes, _ = _summarize_results(discovery_results)
        request_count = len(discovery_results)
        written_backfill_rows = 0
        total_items = 0
        blocked = False
        cooldown_until_utc: datetime | None = None
        completeness = (
            "partial"
            if (error_count > 0 or any(r.completeness_status == "partial" for r in discovery_results))
            else "complete"
        )
        detail_notes = [f"catalog:{r.error_message}" for r in discovery_results if not r.succeeded and r.error_message]
        backfill_results: list[BackfillEndpointResult] = []
        settled_markets: list[tuple[str, str]] = []
        seen_pairs: set[tuple[str, str]] = set()

        def _record_step(
            endpoint_name: str,
            entity_key: str,
            window_start_utc: datetime,
            result: CapturedEndpointResult,
        ) -> bool:
            nonlocal request_count, ok_count, not_modified_count, error_count, total_wire_bytes
            nonlocal written_backfill_rows, total_items, blocked, cooldown_until_utc, completeness
            request_count += 1
            total_wire_bytes += result.wire_bytes
            if not result.succeeded:
                error_count += 1
                completeness = "partial"
                if result.error_message:
                    detail_notes.append(result.error_message)
                backfill_results.append(
                    BackfillEndpointResult(
                        source_name=self.source_name,
                        endpoint_name=endpoint_name,
                        entity_key=entity_key,
                        window_start_utc=window_start_utc,
                        window_end_utc=window_end_utc,
                        payload_sha256=None,
                        wire_bytes=result.wire_bytes,
                        completeness_status="partial",
                        item_count=0,
                        cursor_value=None,
                        error_kind=result.error_kind,
                        error_message=result.error_message,
                        cooldown_until_utc=result.cooldown_until_utc,
                    )
                )
                if is_cooldown_error(result.error_kind):
                    blocked = True
                    cooldown_until_utc = result.cooldown_until_utc
                return False

            if result.not_modified:
                not_modified_count += 1
            else:
                ok_count += 1
            total_items += result.item_count
            if result.completeness_status == "partial":
                completeness = "partial"
            if result.payload_sha256 is not None and not result.not_modified:
                backfill_id = context.spool.record_backfill(
                    source_name=self.source_name,
                    entity_key=entity_key,
                    endpoint_name=endpoint_name,
                    window_start_utc=window_start_utc,
                    window_end_utc=window_end_utc,
                    captured_at_utc=context.now_utc(),
                    payload_sha256=result.payload_sha256,
                    completeness_status=result.completeness_status,
                    item_count=result.item_count,
                    cursor_value=str(end_ts),
                )
                written_backfill_rows += 1
                backfill_results.append(
                    BackfillEndpointResult(
                        source_name=self.source_name,
                        endpoint_name=endpoint_name,
                        entity_key=entity_key,
                        window_start_utc=window_start_utc,
                        window_end_utc=window_end_utc,
                        payload_sha256=result.payload_sha256,
                        wire_bytes=result.wire_bytes,
                        completeness_status=result.completeness_status,
                        item_count=result.item_count,
                        cursor_value=str(end_ts),
                        backfill_id=backfill_id,
                    )
                )
            return True

        for series_ticker in series_tickers:
            settled_key = f"backfill:settled:{series_ticker}"
            settled_state = context.spool.get_endpoint_state(self.source_name, "markets", settled_key)
            prev_settled_ts = _parse_int_cursor(settled_state.last_cursor if settled_state is not None else None)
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
                if not _record_step("markets", series_ticker, series_start_utc, result):
                    break

                for market in _extract_mapping_list(result.payload, "markets"):
                    m_ticker = str(market.get("ticker") or "").strip()
                    pair = (series_ticker, m_ticker)
                    if m_ticker and not _is_excluded_ticker(m_ticker, wl) and pair not in seen_pairs:
                        seen_pairs.add(pair)
                        settled_markets.append(pair)

                cursor, repeated = _next_cursor_step(
                    result.payload, seen_cursors, f"repeating_settled_cursor:{series_ticker}", detail_notes
                )
                if repeated:
                    completeness = "partial"
                if cursor is None:
                    break
            else:
                completeness = "partial"
                detail_notes.append(f"settled_pagination_truncated:{series_ticker}")

            if blocked:
                break

        if not blocked:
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

            attempted_candlesticks = 0
            for series_ticker, market_ticker in ordered_markets:
                candle_key = f"candlesticks:{series_ticker}:{market_ticker}"
                candle_state = context.spool.get_endpoint_state(self.source_name, "candlesticks", candle_key)
                prev_end_ts = _parse_int_cursor(candle_state.last_cursor if candle_state is not None else None)
                start_ts = max(default_start_ts, prev_end_ts) if prev_end_ts is not None else default_start_ts
                if start_ts >= end_ts:
                    continue
                if attempted_candlesticks >= _MAX_BACKFILL_CANDLESTICKS:
                    break
                attempted_candlesticks += 1
                entity_start_utc = datetime.fromtimestamp(start_ts, tz=UTC)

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
                if (
                    not _record_step("candlesticks", f"{series_ticker}:{market_ticker}", entity_start_utc, result)
                    and blocked
                ):
                    break

        finished_at_utc = context.now_utc()
        if blocked:
            status_label = "cooldown"
        elif request_count > 0 and error_count == request_count:
            status_label = "error"
        elif completeness == "partial" or error_count > 0:
            status_label = "partial"
        else:
            status_label = "ok"

        final_completeness: CompletenessStatus = (
            "partial" if completeness == "partial" or error_count > 0 else "complete"
        )
        detail_text = "; ".join(detail_notes) if detail_notes else f"backfill_rows={written_backfill_rows}"

        record_cycle_and_watermark(
            context,
            source_name=self.source_name,
            job_name="backfill",
            cycle_id=context.cycle_id,
            started_at_utc=started_at_utc,
            finished_at_utc=finished_at_utc,
            cycle_status=status_label,
            request_count=request_count,
            ok_count=ok_count,
            not_modified_count=not_modified_count,
            error_count=error_count,
            total_wire_bytes=total_wire_bytes,
            completeness_status=final_completeness,
            detail=detail_text,
            update_watermark=not blocked,
        )

        return SourceBackfillResult(
            source_name=self.source_name,
            cycle_status=status_label,
            completeness_status=final_completeness,
            request_count=request_count,
            ok_count=ok_count,
            error_count=error_count,
            total_wire_bytes=total_wire_bytes,
            written_backfill_rows=written_backfill_rows,
            item_count=total_items,
            detail=detail_text,
            cooldown_until_utc=cooldown_until_utc,
            endpoint_results=tuple(backfill_results),
        )


__all__ = ["KalshiSource"]
