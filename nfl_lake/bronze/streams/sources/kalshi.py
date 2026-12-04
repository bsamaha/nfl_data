"""Kalshi NFL (`KXNFL*`) market stream source plugin."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta

from nfl_lake.bronze.streams.cadence import CAPTURE_JOB_NAMES
from nfl_lake.bronze.streams.config import KalshiWatchlistConfig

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


def _is_allowed_series(ticker: str, watchlist: KalshiWatchlistConfig) -> bool:
    if not ticker:
        return False
    if watchlist.exclude_prefixes and ticker.startswith(watchlist.exclude_prefixes):
        return False
    if ticker in watchlist.pinned_series_tickers:
        return True
    return bool(watchlist.series_prefixes and ticker.startswith(watchlist.series_prefixes))


def _is_excluded_ticker(ticker: str, watchlist: KalshiWatchlistConfig) -> bool:
    return bool(watchlist.exclude_prefixes and ticker.startswith(watchlist.exclude_prefixes))


def _merge_allowed_series(raw_tickers: object, watchlist: KalshiWatchlistConfig) -> list[str]:
    candidates: set[str] = set()
    if isinstance(raw_tickers, list):
        candidates.update(t.strip() for t in raw_tickers if isinstance(t, str) and t.strip())
    candidates.update(t.strip() for t in watchlist.pinned_series_tickers if t.strip())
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
        levels = 0
        for side_key in ("yes", "no", "yes_dollars", "no_dollars"):
            side = book.get(side_key)
            if isinstance(side, list):
                levels += len(side)
        return CompletenessAssessment("complete", levels, f"levels={levels}")
    if "yes" in payload or "no" in payload:
        yes_side = payload.get("yes")
        no_side = payload.get("no")
        levels = (len(yes_side) if isinstance(yes_side, list) else 0) + (
            len(no_side) if isinstance(no_side, list) else 0
        )
        return CompletenessAssessment("complete", levels, f"levels={levels}")
    return CompletenessAssessment("partial", 0, "missing_orderbook_payload")


def _assess_candlesticks_payload(payload: object) -> CompletenessAssessment:
    if not isinstance(payload, Mapping):
        return CompletenessAssessment("partial", 0, f"unexpected_payload_type:{type(payload).__name__}")
    candles = payload.get("candlesticks")
    if isinstance(candles, list):
        return CompletenessAssessment("complete", len(candles), f"candlesticks={len(candles)}")
    return CompletenessAssessment("partial", 0, "missing_candlesticks_list")


def _extract_series_items(payload: object) -> list[Mapping[str, object]]:
    if isinstance(payload, list):
        return [item for item in payload if isinstance(item, Mapping)]
    if isinstance(payload, Mapping):
        items = payload.get("series")
        if isinstance(items, list):
            return [item for item in items if isinstance(item, Mapping)]
    return []


def _extract_markets_items(payload: object) -> list[Mapping[str, object]]:
    if isinstance(payload, Mapping):
        items = payload.get("markets")
        if isinstance(items, list):
            return [item for item in items if isinstance(item, Mapping)]
    return []


def _parse_int_cursor(raw_cursor: str | None) -> int | None:
    if not raw_cursor:
        return None
    try:
        return int(raw_cursor)
    except ValueError:
        return None


class KalshiSource:
    """Kalshi `KXNFL*` NFL market discovery, snapshot, orderbook depth, and backfill plugin."""

    source_name = "kalshi"

    def run_jobs(self, context: StreamRunContext, job_names: Sequence[str]) -> SourceJobResult:
        """Execute one or more due capture jobs in dependency order (`catalog` -> `snapshot` -> `depth`)."""
        ordered_jobs = tuple(job for job in CAPTURE_JOB_NAMES if job in job_names)
        if not ordered_jobs:
            raise ValueError(f"unsupported kalshi capture job(s): {list(job_names)!r}")

        all_endpoint_results: list[CapturedEndpointResult] = []
        total_requests = 0
        total_ok = 0
        total_not_modified = 0
        total_errors = 0
        total_wire_bytes = 0
        total_items = 0
        total_drift = 0
        overall_completeness = "complete"
        overall_status = "ok"
        cooldown_until_utc: datetime | None = None
        details: list[str] = []

        for index, job_name in enumerate(ordered_jobs):
            job_cycle_id = (
                context.cycle_id if len(ordered_jobs) == 1 and index == 0 else f"{context.cycle_id}_{job_name}"
            )
            job_context = StreamRunContext(
                lake=context.lake,
                streams_catalog=context.streams_catalog,
                watchlist=context.watchlist,
                spool=context.spool,
                transport=context.transport,
                utc_clock=context.utc_clock,
                cycle_id=job_cycle_id,
            )
            if job_name == "catalog":
                job_result = self._run_catalog(job_context)
            elif job_name == "snapshot":
                job_result = self._run_snapshot(job_context)
            else:
                job_result = self._run_depth(job_context)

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
            if job_result.cycle_status == "error" and overall_status == "ok":
                overall_status = "error"
            elif job_result.cycle_status == "partial" and overall_status == "ok":
                overall_status = "partial"

        if overall_status == "ok" and overall_completeness == "partial":
            overall_status = "partial"

        return SourceJobResult(
            source_name=self.source_name,
            job_names=ordered_jobs,
            cycle_status=overall_status,
            completeness_status="partial" if overall_completeness == "partial" else "complete",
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
        completeness: str = "complete"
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

            for item in _extract_series_items(result.payload):
                ticker = str(item.get("ticker") or item.get("series_ticker") or "").strip()
                if _is_allowed_series(ticker, wl):
                    discovered.add(ticker)

            next_cursor = result.payload.get("cursor") if isinstance(result.payload, Mapping) else None
            if not isinstance(next_cursor, str) or not next_cursor.strip():
                break
            if next_cursor in seen_cursors:
                completeness = "partial"
                detail_notes.append("repeating_series_cursor")
                break
            seen_cursors.add(next_cursor)
            cursor = next_cursor
        else:
            completeness = "partial"
            detail_notes.append("series_pagination_truncated")

        merged_series = sorted(
            t for t in (discovered | set(wl.pinned_series_tickers)) if not _is_excluded_ticker(t, wl)
        )
        finished_at_utc = context.now_utc()
        ok_count = sum(1 for r in endpoint_results if r.succeeded and not r.not_modified)
        not_modified_count = sum(1 for r in endpoint_results if r.not_modified)
        error_count = sum(1 for r in endpoint_results if not r.succeeded)
        total_wire_bytes = sum(r.wire_bytes for r in endpoint_results)
        drift_count = sum(1 for r in endpoint_results if r.has_drift)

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

        status_label = (
            "cooldown"
            if blocked
            else (
                "error"
                if error_count == len(endpoint_results)
                else ("partial" if completeness == "partial" or error_count > 0 else "ok")
            )
        )
        final_completeness = "partial" if completeness == "partial" or error_count > 0 else "complete"
        detail_text = "; ".join(detail_notes) if detail_notes else f"series_tickers={len(merged_series)}"

        record_cycle_and_watermark(
            context,
            source_name=self.source_name,
            job_name="catalog",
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

        return SourceJobResult(
            source_name=self.source_name,
            job_names=("catalog",),
            cycle_status=status_label,
            completeness_status=final_completeness,
            request_count=len(endpoint_results),
            ok_count=ok_count,
            not_modified_count=not_modified_count,
            error_count=error_count,
            total_wire_bytes=total_wire_bytes,
            item_count=len(merged_series),
            drift_count=drift_count,
            detail=detail_text,
            cooldown_until_utc=cooldown_until_utc,
            endpoint_results=tuple(endpoint_results),
        )

    def _load_or_discover_series(
        self, context: StreamRunContext
    ) -> tuple[list[str], list[CapturedEndpointResult], datetime | None]:
        wl = context.watchlist.kalshi
        cached = load_cached_json_cursor(context.spool, self.source_name, "series", _SERIES_CATALOG_KEY)
        if cached is not None:
            tickers = _merge_allowed_series(cached.get("series_tickers", []), wl)
            return tickers, [], None

        catalog_ctx = StreamRunContext(
            lake=context.lake,
            streams_catalog=context.streams_catalog,
            watchlist=context.watchlist,
            spool=context.spool,
            transport=context.transport,
            utc_clock=context.utc_clock,
            cycle_id=f"{context.cycle_id}_catalog",
        )
        catalog_result = self._run_catalog(catalog_ctx)
        if catalog_result.cycle_status == "cooldown":
            return [], list(catalog_result.endpoint_results), catalog_result.cooldown_until_utc
        refreshed = load_cached_json_cursor(context.spool, self.source_name, "series", _SERIES_CATALOG_KEY)
        raw_tickers = refreshed.get("series_tickers", []) if refreshed is not None else []
        tickers = _merge_allowed_series(raw_tickers, wl)
        return tickers, list(catalog_result.endpoint_results), None

    def _run_snapshot(self, context: StreamRunContext) -> SourceJobResult:
        started_at_utc = context.now_utc()
        wl = context.watchlist.kalshi
        series_tickers, discovery_results, discovery_cooldown = self._load_or_discover_series(context)
        if discovery_cooldown is not None:
            finished_at_utc = context.now_utc()
            return SourceJobResult(
                source_name=self.source_name,
                job_names=("snapshot",),
                cycle_status="cooldown",
                completeness_status="partial",
                request_count=len(discovery_results),
                ok_count=sum(1 for r in discovery_results if r.succeeded and not r.not_modified),
                not_modified_count=sum(1 for r in discovery_results if r.not_modified),
                error_count=sum(1 for r in discovery_results if not r.succeeded),
                total_wire_bytes=sum(r.wire_bytes for r in discovery_results),
                item_count=0,
                drift_count=sum(1 for r in discovery_results if r.has_drift),
                detail="catalog_autodiscover_cooldown",
                cooldown_until_utc=discovery_cooldown,
                endpoint_results=tuple(discovery_results),
            )

        previous_snapshot = load_cached_json_cursor(
            context.spool, self.source_name, "markets", _MARKETS_SNAPSHOT_CACHE_KEY
        )
        previous_by_series: dict[str, list[dict[str, str]]] = {}
        if previous_snapshot is not None:
            for entry in previous_snapshot.get("markets", []):
                if isinstance(entry, Mapping):
                    s_ticker = str(entry.get("series_ticker") or "")
                    m_ticker = str(entry.get("ticker") or "")
                    if s_ticker and m_ticker and not _is_excluded_ticker(m_ticker, wl):
                        previous_by_series.setdefault(s_ticker, []).append(
                            {"series_ticker": s_ticker, "ticker": m_ticker}
                        )

        endpoint_results: list[CapturedEndpointResult] = []
        discovered_markets: list[dict[str, str]] = []
        seen_market_tickers: set[str] = set()
        completeness: str = "complete"
        detail_notes: list[str] = []
        cooldown_until_utc: datetime | None = None
        blocked = False

        for series_ticker in series_tickers:
            seen_cursors: set[str] = set()
            cursor: str | None = None
            for page_index in range(_MAX_PAGINATION_PAGES):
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
                        for prev_entry in previous_by_series.get(series_ticker, []):
                            m_ticker = prev_entry["ticker"]
                            if m_ticker not in seen_market_tickers:
                                seen_market_tickers.add(m_ticker)
                                discovered_markets.append(prev_entry)
                    break

                if result.completeness_status == "partial":
                    completeness = "partial"
                    if result.completeness_detail:
                        detail_notes.append(result.completeness_detail)

                for market in _extract_markets_items(result.payload):
                    m_ticker = str(market.get("ticker") or "").strip()
                    if not m_ticker or _is_excluded_ticker(m_ticker, wl):
                        continue
                    if m_ticker not in seen_market_tickers:
                        seen_market_tickers.add(m_ticker)
                        discovered_markets.append({"series_ticker": series_ticker, "ticker": m_ticker})

                next_cursor = result.payload.get("cursor") if isinstance(result.payload, Mapping) else None
                if not isinstance(next_cursor, str) or not next_cursor.strip():
                    break
                if next_cursor in seen_cursors:
                    completeness = "partial"
                    detail_notes.append(f"repeating_markets_cursor:{series_ticker}")
                    break
                seen_cursors.add(next_cursor)
                cursor = next_cursor
            else:
                completeness = "partial"
                detail_notes.append(f"markets_pagination_truncated:{series_ticker}")

            if blocked:
                break

        finished_at_utc = context.now_utc()
        ok_count = sum(1 for r in endpoint_results if r.succeeded and not r.not_modified)
        not_modified_count = sum(1 for r in endpoint_results if r.not_modified)
        error_count = sum(1 for r in endpoint_results if not r.succeeded)
        total_wire_bytes = sum(r.wire_bytes for r in endpoint_results)

        if not blocked and (ok_count > 0 or not_modified_count > 0):
            save_cached_json_cursor(
                context.spool,
                self.source_name,
                "markets",
                _MARKETS_SNAPSHOT_CACHE_KEY,
                {"markets": discovered_markets},
                captured_at_utc=finished_at_utc,
            )

        discovery_errors = sum(1 for r in discovery_results if not r.succeeded)
        discovery_ok = sum(1 for r in discovery_results if r.succeeded and not r.not_modified)
        discovery_not_modified = sum(1 for r in discovery_results if r.not_modified)
        discovery_partial = any(r.completeness_status == "partial" for r in discovery_results)
        for disc_result in discovery_results:
            if not disc_result.succeeded and disc_result.error_message:
                detail_notes.append(f"catalog:{disc_result.error_message}")

        if blocked:
            status_label = "cooldown"
        elif (endpoint_results and error_count > 0 and ok_count == 0 and not_modified_count == 0) or (
            not endpoint_results and discovery_errors > 0 and discovery_ok == 0 and discovery_not_modified == 0
        ):
            status_label = "error"
        elif completeness == "partial" or error_count > 0 or discovery_errors > 0 or discovery_partial:
            status_label = "partial"
        else:
            status_label = "ok"

        final_completeness = (
            "partial"
            if (completeness == "partial" or error_count > 0 or discovery_errors > 0 or discovery_partial)
            else "complete"
        )
        detail_text = "; ".join(detail_notes) if detail_notes else f"open_markets={len(discovered_markets)}"

        record_cycle_and_watermark(
            context,
            source_name=self.source_name,
            job_name="snapshot",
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

        combined_results = tuple(discovery_results) + tuple(endpoint_results)
        return SourceJobResult(
            source_name=self.source_name,
            job_names=("snapshot",),
            cycle_status=status_label,
            completeness_status=final_completeness,
            request_count=len(combined_results),
            ok_count=sum(1 for r in combined_results if r.succeeded and not r.not_modified),
            not_modified_count=sum(1 for r in combined_results if r.not_modified),
            error_count=sum(1 for r in combined_results if not r.succeeded),
            total_wire_bytes=sum(r.wire_bytes for r in combined_results),
            item_count=len(discovered_markets),
            drift_count=sum(1 for r in combined_results if r.has_drift),
            detail=detail_text,
            cooldown_until_utc=cooldown_until_utc,
            endpoint_results=combined_results,
        )

    def _load_or_discover_open_markets(
        self, context: StreamRunContext
    ) -> tuple[list[dict[str, str]], list[CapturedEndpointResult], datetime | None]:
        cached = load_cached_json_cursor(context.spool, self.source_name, "markets", _MARKETS_SNAPSHOT_CACHE_KEY)
        if cached is not None:
            entries = [
                {"series_ticker": str(e.get("series_ticker") or ""), "ticker": str(e.get("ticker") or "")}
                for e in cached.get("markets", [])
                if isinstance(e, Mapping) and e.get("ticker")
            ]
            return entries, [], None

        snapshot_ctx = StreamRunContext(
            lake=context.lake,
            streams_catalog=context.streams_catalog,
            watchlist=context.watchlist,
            spool=context.spool,
            transport=context.transport,
            utc_clock=context.utc_clock,
            cycle_id=f"{context.cycle_id}_snapshot",
        )
        snapshot_result = self._run_snapshot(snapshot_ctx)
        if snapshot_result.cycle_status == "cooldown":
            return [], list(snapshot_result.endpoint_results), snapshot_result.cooldown_until_utc
        refreshed = load_cached_json_cursor(context.spool, self.source_name, "markets", _MARKETS_SNAPSHOT_CACHE_KEY)
        entries = (
            [
                {"series_ticker": str(e.get("series_ticker") or ""), "ticker": str(e.get("ticker") or "")}
                for e in refreshed.get("markets", [])
                if isinstance(e, Mapping) and e.get("ticker")
            ]
            if refreshed is not None
            else []
        )
        return entries, list(snapshot_result.endpoint_results), None

    def _run_depth(self, context: StreamRunContext) -> SourceJobResult:
        started_at_utc = context.now_utc()
        wl = context.watchlist.kalshi
        open_entries, discovery_results, discovery_cooldown = self._load_or_discover_open_markets(context)
        if discovery_cooldown is not None:
            return SourceJobResult(
                source_name=self.source_name,
                job_names=("depth",),
                cycle_status="cooldown",
                completeness_status="partial",
                request_count=len(discovery_results),
                ok_count=sum(1 for r in discovery_results if r.succeeded and not r.not_modified),
                not_modified_count=sum(1 for r in discovery_results if r.not_modified),
                error_count=sum(1 for r in discovery_results if not r.succeeded),
                total_wire_bytes=sum(r.wire_bytes for r in discovery_results),
                item_count=0,
                drift_count=sum(1 for r in discovery_results if r.has_drift),
                detail="snapshot_autodiscover_cooldown",
                cooldown_until_utc=discovery_cooldown,
                endpoint_results=tuple(discovery_results),
            )

        target_tickers: list[str] = []
        seen: set[str] = set()
        for pinned_ticker in wl.pinned_market_tickers:
            cleaned = pinned_ticker.strip()
            if cleaned and cleaned not in seen and not _is_excluded_ticker(cleaned, wl):
                seen.add(cleaned)
                target_tickers.append(cleaned)
        for entry in open_entries:
            ticker = entry["ticker"]
            series_ticker = entry["series_ticker"]
            if not ticker or ticker in seen or _is_excluded_ticker(ticker, wl):
                continue
            if _is_allowed_series(series_ticker or ticker, wl) or (
                wl.series_prefixes and ticker.startswith(wl.series_prefixes)
            ):
                seen.add(ticker)
                target_tickers.append(ticker)
        target_tickers = target_tickers[: wl.max_depth_markets]

        endpoint_results: list[CapturedEndpointResult] = []
        cooldown_until_utc: datetime | None = None
        blocked = False
        completeness: str = "complete"
        detail_notes: list[str] = []

        for ticker in target_tickers:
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
            endpoint_results.append(result)
            if not result.succeeded:
                completeness = "partial"
                if result.error_message:
                    detail_notes.append(result.error_message)
                if is_cooldown_error(result.error_kind):
                    cooldown_until_utc = result.cooldown_until_utc
                    blocked = True
                    break
            elif result.completeness_status == "partial":
                completeness = "partial"
                if result.completeness_detail:
                    detail_notes.append(result.completeness_detail)

        finished_at_utc = context.now_utc()
        ok_count = sum(1 for r in endpoint_results if r.succeeded and not r.not_modified)
        not_modified_count = sum(1 for r in endpoint_results if r.not_modified)
        error_count = sum(1 for r in endpoint_results if not r.succeeded)
        total_wire_bytes = sum(r.wire_bytes for r in endpoint_results)

        discovery_errors = sum(1 for r in discovery_results if not r.succeeded)
        discovery_ok = sum(1 for r in discovery_results if r.succeeded and not r.not_modified)
        discovery_not_modified = sum(1 for r in discovery_results if r.not_modified)
        discovery_partial = any(r.completeness_status == "partial" for r in discovery_results)
        for disc_result in discovery_results:
            if not disc_result.succeeded and disc_result.error_message:
                detail_notes.append(f"discovery:{disc_result.error_message}")

        if blocked:
            status_label = "cooldown"
        elif (endpoint_results and error_count == len(endpoint_results)) or (
            not endpoint_results and discovery_errors > 0 and discovery_ok == 0 and discovery_not_modified == 0
        ):
            status_label = "error"
        elif completeness == "partial" or error_count > 0 or discovery_errors > 0 or discovery_partial:
            status_label = "partial"
        else:
            status_label = "ok"

        final_completeness = (
            "partial"
            if (completeness == "partial" or error_count > 0 or discovery_errors > 0 or discovery_partial)
            else "complete"
        )
        detail_text = "; ".join(detail_notes) if detail_notes else f"orderbook_markets={len(target_tickers)}"

        record_cycle_and_watermark(
            context,
            source_name=self.source_name,
            job_name="depth",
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

        combined_results = tuple(discovery_results) + tuple(endpoint_results)
        return SourceJobResult(
            source_name=self.source_name,
            job_names=("depth",),
            cycle_status=status_label,
            completeness_status=final_completeness,
            request_count=len(combined_results),
            ok_count=sum(1 for r in combined_results if r.succeeded and not r.not_modified),
            not_modified_count=sum(1 for r in combined_results if r.not_modified),
            error_count=sum(1 for r in combined_results if not r.succeeded),
            total_wire_bytes=sum(r.wire_bytes for r in combined_results),
            item_count=sum(r.item_count for r in endpoint_results),
            drift_count=sum(1 for r in combined_results if r.has_drift),
            detail=detail_text,
            cooldown_until_utc=cooldown_until_utc,
            endpoint_results=combined_results,
        )

    def run_backfill(self, context: StreamRunContext) -> SourceBackfillResult:
        """Incrementally backfill settled Kalshi NFL markets and historical candlesticks."""
        started_at_utc = context.now_utc()
        wl = context.watchlist.kalshi
        series_tickers, discovery_results, discovery_cooldown = self._load_or_discover_series(context)
        if discovery_cooldown is not None:
            return SourceBackfillResult(
                source_name=self.source_name,
                cycle_status="cooldown",
                completeness_status="partial",
                request_count=len(discovery_results),
                ok_count=sum(1 for r in discovery_results if r.succeeded and not r.not_modified),
                error_count=sum(1 for r in discovery_results if not r.succeeded),
                total_wire_bytes=sum(r.wire_bytes for r in discovery_results),
                written_backfill_rows=0,
                item_count=0,
                detail="catalog_autodiscover_cooldown",
                cooldown_until_utc=discovery_cooldown,
            )

        window_end_utc = started_at_utc
        end_ts = int(window_end_utc.timestamp())
        default_start_utc = window_end_utc - timedelta(days=wl.backfill_lookback_days)
        default_start_ts = int(default_start_utc.timestamp())

        backfill_results: list[BackfillEndpointResult] = []
        settled_markets: list[tuple[str, str]] = []
        seen_pairs: set[tuple[str, str]] = set()
        request_count = len(discovery_results)
        ok_count = sum(1 for r in discovery_results if r.succeeded and not r.not_modified)
        not_modified_count = sum(1 for r in discovery_results if r.not_modified)
        error_count = sum(1 for r in discovery_results if not r.succeeded)
        total_wire_bytes = sum(r.wire_bytes for r in discovery_results)
        written_backfill_rows = 0
        total_items = 0
        blocked = False
        cooldown_until_utc: datetime | None = None
        completeness: str = (
            "partial"
            if (error_count > 0 or any(r.completeness_status == "partial" for r in discovery_results))
            else "complete"
        )
        detail_notes: list[str] = [
            f"catalog:{r.error_message}" for r in discovery_results if not r.succeeded and r.error_message
        ]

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
                            endpoint_name="markets",
                            entity_key=series_ticker,
                            window_start_utc=series_start_utc,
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
                    break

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
                        entity_key=series_ticker,
                        endpoint_name="markets",
                        window_start_utc=series_start_utc,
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
                            endpoint_name="markets",
                            entity_key=series_ticker,
                            window_start_utc=series_start_utc,
                            window_end_utc=window_end_utc,
                            payload_sha256=result.payload_sha256,
                            wire_bytes=result.wire_bytes,
                            completeness_status=result.completeness_status,
                            item_count=result.item_count,
                            cursor_value=str(end_ts),
                            backfill_id=backfill_id,
                        )
                    )

                for market in _extract_markets_items(result.payload):
                    m_ticker = str(market.get("ticker") or "").strip()
                    if m_ticker and not _is_excluded_ticker(m_ticker, wl):
                        pair = (series_ticker, m_ticker)
                        if pair not in seen_pairs:
                            seen_pairs.add(pair)
                            settled_markets.append(pair)

                next_cursor = result.payload.get("cursor") if isinstance(result.payload, Mapping) else None
                if not isinstance(next_cursor, str) or not next_cursor.strip():
                    break
                if next_cursor in seen_cursors:
                    completeness = "partial"
                    detail_notes.append(f"repeating_settled_cursor:{series_ticker}")
                    break
                seen_cursors.add(next_cursor)
                cursor = next_cursor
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
                        if s_ticker and m_ticker and not _is_excluded_ticker(m_ticker, wl):
                            pair = (s_ticker, m_ticker)
                            if pair not in seen_pairs:
                                seen_pairs.add(pair)
                                settled_markets.append(pair)

            settled_by_ticker = {m_ticker: s_ticker for s_ticker, m_ticker in settled_markets}
            ordered_markets: list[tuple[str, str]] = []
            seen_ordered: set[tuple[str, str]] = set()

            for pinned_ticker in wl.pinned_market_tickers:
                cleaned = pinned_ticker.strip()
                if not cleaned or _is_excluded_ticker(cleaned, wl):
                    continue
                matched_series = settled_by_ticker.get(cleaned)
                if matched_series is None:
                    matched_series = (
                        cleaned.split("-", 1)[0] if "-" in cleaned else (series_tickers[0] if series_tickers else "")
                    )
                if matched_series:
                    pair = (matched_series, cleaned)
                    if pair not in seen_ordered:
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
                            endpoint_name="candlesticks",
                            entity_key=f"{series_ticker}:{market_ticker}",
                            window_start_utc=entity_start_utc,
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
                        break
                    continue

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
                        entity_key=f"{series_ticker}:{market_ticker}",
                        endpoint_name="candlesticks",
                        window_start_utc=entity_start_utc,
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
                            endpoint_name="candlesticks",
                            entity_key=f"{series_ticker}:{market_ticker}",
                            window_start_utc=entity_start_utc,
                            window_end_utc=window_end_utc,
                            payload_sha256=result.payload_sha256,
                            wire_bytes=result.wire_bytes,
                            completeness_status=result.completeness_status,
                            item_count=result.item_count,
                            cursor_value=str(end_ts),
                            backfill_id=backfill_id,
                        )
                    )

        finished_at_utc = context.now_utc()
        if blocked:
            status_label = "cooldown"
        elif request_count > 0 and error_count == request_count:
            status_label = "error"
        elif completeness == "partial" or error_count > 0:
            status_label = "partial"
        else:
            status_label = "ok"

        final_completeness = "partial" if completeness == "partial" or error_count > 0 else "complete"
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
