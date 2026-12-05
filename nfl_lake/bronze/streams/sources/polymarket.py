"""Polymarket NFL Gamma events, CLOB order books, and historical prices source plugin."""

from __future__ import annotations

import hashlib
import json
import threading
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

from nfl_lake.bronze.streams.cadence import CAPTURE_JOB_NAMES
from nfl_lake.bronze.streams.config import PolymarketWatchlistConfig
from nfl_lake.bronze.streams.drift import is_empty_payload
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

_GAMMA_PAGE_LIMIT = 20
_MAX_GAMMA_PAGES = 250
_MAX_BACKFILL_CLOSED_PAGES = 25
_MAX_BACKFILL_TOKENS = 200
_MAX_BACKFILL_DATA_API_MARKETS = 10
_EVENTS_CATALOG_KEY = "catalog"
_EVENTS_SNAPSHOT_CACHE_KEY = "snapshot_cache"


def parse_clob_token_ids(raw: object) -> list[str]:
    """Parse Polymarket `clobTokenIds` from either a JSON list or a stringified JSON list."""
    if raw is None:
        return []
    if isinstance(raw, list):
        return [str(item).strip() for item in raw if item is not None and str(item).strip()]
    if isinstance(raw, str):
        stripped = raw.strip()
        if not stripped:
            return []
        if stripped.startswith("["):
            try:
                parsed = json.loads(stripped)
            except json.JSONDecodeError:
                return []
            if isinstance(parsed, list):
                return [str(item).strip() for item in parsed if item is not None and str(item).strip()]
            return []
        return [part.strip() for part in stripped.split(",") if part.strip()]
    return []


def _extract_events_list(payload: object) -> list[Mapping[str, object]]:
    if isinstance(payload, list):
        return [item for item in payload if isinstance(item, Mapping)]
    if isinstance(payload, Mapping):
        events = payload.get("events")
        if isinstance(events, list):
            return [item for item in events if isinstance(item, Mapping)]
    return []


def _assess_events_payload(payload: object) -> CompletenessAssessment:
    if is_empty_payload(payload):
        return CompletenessAssessment("complete", 0, "empty_events_page")
    if isinstance(payload, list):
        non_objects = sum(1 for item in payload if not isinstance(item, Mapping))
        if non_objects:
            return CompletenessAssessment("partial", len(payload), f"non_object_events={non_objects}")
        return CompletenessAssessment("complete", len(payload), f"events={len(payload)}")
    if isinstance(payload, Mapping):
        events = payload.get("events")
        if isinstance(events, list):
            return CompletenessAssessment("complete", len(events), f"events={len(events)}")
    return CompletenessAssessment("partial", 0, f"unexpected_events_payload:{type(payload).__name__}")


def _assess_books_payload(payload: object) -> CompletenessAssessment:
    if is_empty_payload(payload):
        return CompletenessAssessment("complete", 0, "empty_books_batch")
    if isinstance(payload, list):
        non_objects = sum(1 for item in payload if not isinstance(item, Mapping))
        if non_objects:
            return CompletenessAssessment("partial", len(payload), f"non_object_books={non_objects}")
        return CompletenessAssessment("complete", len(payload), f"books={len(payload)}")
    if isinstance(payload, Mapping) and ("bids" in payload or "asks" in payload or "books" in payload):
        books = payload.get("books")
        count = len(books) if isinstance(books, list) else 1
        return CompletenessAssessment("complete", count, f"books={count}")
    return CompletenessAssessment("partial", 0, f"unexpected_books_payload:{type(payload).__name__}")


def _assess_prices_history_payload(payload: object) -> CompletenessAssessment:
    if is_empty_payload(payload):
        return CompletenessAssessment("complete", 0, "empty_prices_history")
    if isinstance(payload, Mapping):
        history = payload.get("history")
        if isinstance(history, list):
            return CompletenessAssessment("complete", len(history), f"history={len(history)}")
    return CompletenessAssessment("partial", 0, "missing_history_list")


def _assess_data_api_payload(payload: object) -> CompletenessAssessment:
    if is_empty_payload(payload):
        return CompletenessAssessment("complete", 0, "empty_data_api")
    if isinstance(payload, list):
        return CompletenessAssessment("complete", len(payload), f"items={len(payload)}")
    if isinstance(payload, Mapping):
        for key in ("data", "markets", "results"):
            items = payload.get(key)
            if isinstance(items, list):
                return CompletenessAssessment("complete", len(items), f"{key}={len(items)}")
        return CompletenessAssessment("complete", 1, "single_object")
    return CompletenessAssessment("partial", 0, f"unexpected_data_api_payload:{type(payload).__name__}")


def _parse_float_opt(value: object) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return float(str(value).strip())
    except ValueError:
        return None


def _parse_event_utc(event: Mapping[str, object]) -> datetime | None:
    for key in ("startTime", "endDate"):
        raw = event.get(key)
        if isinstance(raw, str) and raw.strip():
            try:
                parsed = datetime.fromisoformat(raw.strip())
                return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)
            except ValueError:
                continue
    return None


def _filter_gamma_events(
    events: Sequence[Mapping[str, object]],
    watchlist: PolymarketWatchlistConfig,
    *,
    allow_closed: bool = False,
    now_utc: datetime | None = None,
) -> tuple[list[str], list[str], list[str], list[str]]:
    pinned_events = set(watchlist.pinned_event_ids)
    event_ids: set[str] = set()
    token_ids: set[str] = set(watchlist.pinned_token_ids)
    depth_token_ids: set[str] = set(watchlist.pinned_token_ids)
    condition_ids: set[str] = set()

    window_start = now_utc - timedelta(hours=6) if now_utc is not None else None
    window_end = (
        now_utc + timedelta(days=watchlist.depth_lookahead_days)
        if now_utc is not None and watchlist.depth_lookahead_days is not None
        else None
    )

    for event in events:
        event_id = str(event.get("id") or "").strip()
        is_pinned_event = bool(event_id and event_id in pinned_events)
        if not is_pinned_event:
            if watchlist.require_active and not allow_closed and not bool(event.get("active", False)):
                continue
            if not allow_closed and not watchlist.require_closed and bool(event.get("closed", False)):
                continue

        slug = str(event.get("slug") or "").strip().lower()
        event_eligible_for_depth = is_pinned_event
        if not event_eligible_for_depth:
            slug_ok = not watchlist.game_slug_prefixes or not slug or slug.startswith(watchlist.game_slug_prefixes)
            event_dt = _parse_event_utc(event)
            date_ok = (
                window_start is None
                or window_end is None
                or event_dt is None
                or (window_start <= event_dt <= window_end)
            )
            event_eligible_for_depth = slug_ok and date_ok

        markets = event.get("markets")
        matched_any_market = False
        if isinstance(markets, list):
            for market in markets:
                if not isinstance(market, Mapping):
                    continue
                if not is_pinned_event:
                    if watchlist.require_active and not allow_closed and not bool(market.get("active", True)):
                        continue
                    if not allow_closed and not watchlist.require_closed and bool(market.get("closed", False)):
                        continue
                    if watchlist.require_enable_order_book and not bool(market.get("enableOrderBook", False)):
                        continue
                matched_any_market = True
                parsed_tokens = parse_clob_token_ids(market.get("clobTokenIds"))
                token_ids.update(parsed_tokens)
                condition_id = str(market.get("conditionId") or "").strip()
                if condition_id:
                    condition_ids.add(condition_id)

                if event_eligible_for_depth and parsed_tokens:
                    market_liquid = is_pinned_event
                    if not market_liquid:
                        vol = _parse_float_opt(market.get("volumeNum"))
                        if vol is None:
                            vol = _parse_float_opt(market.get("volume"))
                        best_bid = _parse_float_opt(market.get("bestBid"))
                        best_ask = _parse_float_opt(market.get("bestAsk"))
                        has_liquidity_fields = vol is not None or best_bid is not None or best_ask is not None
                        if not has_liquidity_fields:
                            market_liquid = True
                        else:
                            vol_ok = watchlist.depth_min_volume_usd <= 0.0 or (
                                vol is not None and vol >= watchlist.depth_min_volume_usd
                            )
                            quote_ok = not watchlist.depth_require_book_quote or (
                                best_bid is not None and best_ask is not None and best_bid > 0.0 and best_ask < 1.0
                            )
                            market_liquid = vol_ok and quote_ok
                    if market_liquid:
                        selected_tokens = parsed_tokens[:1] if watchlist.depth_yes_token_only else parsed_tokens
                        depth_token_ids.update(selected_tokens)
        if event_id and (matched_any_market or is_pinned_event):
            event_ids.add(event_id)

    return sorted(event_ids), sorted(token_ids), sorted(condition_ids), sorted(depth_token_ids)


def _parse_int_cursor(raw_cursor: str | None) -> int | None:
    if not raw_cursor:
        return None
    try:
        return int(raw_cursor)
    except ValueError:
        return None


def compute_books_batch_request_key(token_ids: Sequence[str]) -> str:
    """Return a deterministic SHA-256 `request_key` over a sorted Polymarket token-ID batch."""
    sorted_ids = sorted(token_ids)
    digest = hashlib.sha256(json.dumps(sorted_ids, separators=(",", ":")).encode("utf-8")).hexdigest()
    return f"books:{digest}"


class PolymarketSource:
    """Polymarket Gamma NFL discovery, CLOB batched order books, and historical backfill plugin."""

    source_name = "polymarket"

    def run_jobs(self, context: StreamRunContext, job_names: Sequence[str]) -> SourceJobResult:
        """Execute one or more due capture jobs in dependency order (`catalog` -> `snapshot` -> `depth`)."""
        ordered_jobs = tuple(job for job in CAPTURE_JOB_NAMES if job in job_names)
        if not ordered_jobs:
            raise ValueError(f"unsupported polymarket capture job(s): {list(job_names)!r}")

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
                job_result = self._run_events_sweep(job_context, job_name="catalog", cache_key=_EVENTS_CATALOG_KEY)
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

    def _run_events_sweep(
        self,
        context: StreamRunContext,
        *,
        job_name: str,
        cache_key: str,
    ) -> SourceJobResult:
        started_at_utc = context.now_utc()
        wl = context.watchlist.polymarket
        previous_cache = load_cached_json_cursor(context.spool, self.source_name, "events", cache_key)

        endpoint_results: list[CapturedEndpointResult] = []
        raw_events: list[Mapping[str, object]] = []
        completeness: str = "complete"
        detail_notes: list[str] = []
        cooldown_until_utc: datetime | None = None
        blocked = False
        used_not_modified = False

        for page_index in range(_MAX_GAMMA_PAGES):
            offset = page_index * _GAMMA_PAGE_LIMIT
            request_key = cache_key if page_index == 0 else f"{cache_key}:offset:{offset}"
            query_params: dict[str, str | int | bool | None] = {
                "tag_slug": wl.gamma_tag_slug,
                "active": wl.require_active,
                "closed": wl.require_closed,
                "limit": _GAMMA_PAGE_LIMIT,
                "offset": offset,
            }
            result = capture_endpoint_json(
                context,
                source_name=self.source_name,
                endpoint_name="events",
                job_name=job_name,
                query_params=query_params,
                request_key=request_key,
                assess_payload=_assess_events_payload,
                is_empty_valid=True,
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
                break

            if result.completeness_status == "partial":
                completeness = "partial"
                if result.completeness_detail:
                    detail_notes.append(result.completeness_detail)

            page_events = _extract_events_list(result.payload)
            raw_events.extend(page_events)
            if len(page_events) < _GAMMA_PAGE_LIMIT:
                break
        else:
            completeness = "partial"
            detail_notes.append("gamma_events_pagination_truncated")

        if used_not_modified and previous_cache is not None:
            event_ids = sorted({str(e) for e in previous_cache.get("event_ids", []) if e})
            token_ids = sorted({str(t) for t in previous_cache.get("token_ids", []) if t} | set(wl.pinned_token_ids))
            condition_ids = sorted({str(c) for c in previous_cache.get("condition_ids", []) if c})
            raw_depth = previous_cache.get("depth_token_ids")
            depth_token_ids = (
                sorted({str(t) for t in raw_depth if t} | set(wl.pinned_token_ids))
                if isinstance(raw_depth, list)
                else list(token_ids)
            )
        else:
            event_ids, token_ids, condition_ids, depth_token_ids = _filter_gamma_events(
                raw_events, wl, now_utc=started_at_utc
            )

        if not blocked and wl.pinned_event_ids:
            seen_events = set(event_ids)
            missing_pinned = [eid for eid in wl.pinned_event_ids if eid not in seen_events]
            for pinned_eid in missing_pinned:
                pinned_result = capture_endpoint_json(
                    context,
                    source_name=self.source_name,
                    endpoint_name="events",
                    job_name=job_name,
                    query_params={"id": pinned_eid},
                    request_key=f"{cache_key}:pinned_event:{pinned_eid}",
                    assess_payload=_assess_events_payload,
                    is_empty_valid=True,
                )
                endpoint_results.append(pinned_result)
                if not pinned_result.succeeded:
                    completeness = "partial"
                    if pinned_result.error_message:
                        detail_notes.append(pinned_result.error_message)
                    if is_cooldown_error(pinned_result.error_kind):
                        cooldown_until_utc = pinned_result.cooldown_until_utc
                        blocked = True
                        break
                    continue
                if not pinned_result.not_modified:
                    p_events, p_tokens, p_conditions, p_depth_tokens = _filter_gamma_events(
                        _extract_events_list(pinned_result.payload),
                        wl,
                        now_utc=started_at_utc,
                    )
                    event_ids = sorted(set(event_ids) | set(p_events))
                    token_ids = sorted(set(token_ids) | set(p_tokens))
                    condition_ids = sorted(set(condition_ids) | set(p_conditions))
                    depth_token_ids = sorted(set(depth_token_ids) | set(p_depth_tokens))

        finished_at_utc = context.now_utc()
        ok_count = sum(1 for r in endpoint_results if r.succeeded and not r.not_modified)
        not_modified_count = sum(1 for r in endpoint_results if r.not_modified)
        error_count = sum(1 for r in endpoint_results if not r.succeeded)
        total_wire_bytes = sum(r.wire_bytes for r in endpoint_results)
        drift_count = sum(1 for r in endpoint_results if r.has_drift)

        if not blocked and (ok_count > 0 or not_modified_count > 0):
            save_cached_json_cursor(
                context.spool,
                self.source_name,
                "events",
                cache_key,
                {
                    "event_ids": event_ids,
                    "token_ids": token_ids,
                    "depth_token_ids": depth_token_ids,
                    "condition_ids": condition_ids,
                },
                captured_at_utc=finished_at_utc,
            )

        if blocked:
            status_label = "cooldown"
        elif error_count == len(endpoint_results) and endpoint_results:
            status_label = "error"
        elif completeness == "partial" or error_count > 0:
            status_label = "partial"
        else:
            status_label = "ok"

        final_completeness = "partial" if completeness == "partial" or error_count > 0 else "complete"
        detail_text = "; ".join(detail_notes) if detail_notes else f"events={len(event_ids)},tokens={len(token_ids)}"

        record_cycle_and_watermark(
            context,
            source_name=self.source_name,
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

        return SourceJobResult(
            source_name=self.source_name,
            job_names=(job_name,),
            cycle_status=status_label,
            completeness_status=final_completeness,
            request_count=len(endpoint_results),
            ok_count=ok_count,
            not_modified_count=not_modified_count,
            error_count=error_count,
            total_wire_bytes=total_wire_bytes,
            item_count=len(token_ids),
            drift_count=drift_count,
            detail=detail_text,
            cooldown_until_utc=cooldown_until_utc,
            endpoint_results=tuple(endpoint_results),
        )

    def _run_snapshot(self, context: StreamRunContext) -> SourceJobResult:
        discovery_results: list[CapturedEndpointResult] = []
        catalog_cache = load_cached_json_cursor(context.spool, self.source_name, "events", _EVENTS_CATALOG_KEY)
        if catalog_cache is None:
            catalog_ctx = StreamRunContext(
                lake=context.lake,
                streams_catalog=context.streams_catalog,
                watchlist=context.watchlist,
                spool=context.spool,
                transport=context.transport,
                utc_clock=context.utc_clock,
                cycle_id=f"{context.cycle_id}_catalog",
            )
            catalog_result = self._run_events_sweep(catalog_ctx, job_name="catalog", cache_key=_EVENTS_CATALOG_KEY)
            discovery_results.extend(catalog_result.endpoint_results)
            if catalog_result.cycle_status == "cooldown":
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
                    cooldown_until_utc=catalog_result.cooldown_until_utc,
                    endpoint_results=tuple(discovery_results),
                )

        snapshot_result = self._run_events_sweep(
            context,
            job_name="snapshot",
            cache_key=_EVENTS_SNAPSHOT_CACHE_KEY,
        )
        if not discovery_results:
            return snapshot_result
        combined = tuple(discovery_results) + snapshot_result.endpoint_results
        combined_ok = sum(1 for r in combined if r.succeeded and not r.not_modified)
        combined_not_modified = sum(1 for r in combined if r.not_modified)
        combined_errors = sum(1 for r in combined if not r.succeeded)
        combined_partial = (
            snapshot_result.completeness_status == "partial"
            or combined_errors > 0
            or any(r.completeness_status == "partial" for r in combined)
        )
        if snapshot_result.cycle_status == "cooldown":
            combined_status = "cooldown"
        elif combined_errors > 0 and combined_ok == 0 and combined_not_modified == 0:
            combined_status = "error"
        elif combined_partial or snapshot_result.cycle_status == "partial":
            combined_status = "partial"
        else:
            combined_status = snapshot_result.cycle_status
        combined_completeness: CompletenessStatus = "partial" if combined_partial else "complete"
        return SourceJobResult(
            source_name=self.source_name,
            job_names=("snapshot",),
            cycle_status=combined_status,
            completeness_status=combined_completeness,
            request_count=len(combined),
            ok_count=combined_ok,
            not_modified_count=combined_not_modified,
            error_count=combined_errors,
            total_wire_bytes=sum(r.wire_bytes for r in combined),
            item_count=snapshot_result.item_count,
            drift_count=sum(1 for r in combined if r.has_drift),
            detail=snapshot_result.detail,
            cooldown_until_utc=snapshot_result.cooldown_until_utc,
            endpoint_results=combined,
        )

    def _load_or_discover_token_ids(
        self, context: StreamRunContext
    ) -> tuple[list[str], list[CapturedEndpointResult], datetime | None]:
        wl = context.watchlist.polymarket
        snapshot_cache = load_cached_json_cursor(context.spool, self.source_name, "events", _EVENTS_SNAPSHOT_CACHE_KEY)
        if snapshot_cache is not None:
            raw_tokens = snapshot_cache.get("depth_token_ids")
            if not isinstance(raw_tokens, list):
                raw_tokens = snapshot_cache.get("token_ids", [])
            tokens = sorted({str(t) for t in raw_tokens if t} | set(wl.pinned_token_ids))
            return tokens, [], None

        catalog_cache = load_cached_json_cursor(context.spool, self.source_name, "events", _EVENTS_CATALOG_KEY)
        if catalog_cache is not None:
            raw_tokens = catalog_cache.get("depth_token_ids")
            if not isinstance(raw_tokens, list):
                raw_tokens = catalog_cache.get("token_ids", [])
            tokens = sorted({str(t) for t in raw_tokens if t} | set(wl.pinned_token_ids))
            return tokens, [], None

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

        refreshed = load_cached_json_cursor(context.spool, self.source_name, "events", _EVENTS_SNAPSHOT_CACHE_KEY)
        if refreshed is not None:
            raw_tokens = refreshed.get("depth_token_ids")
            if not isinstance(raw_tokens, list):
                raw_tokens = refreshed.get("token_ids", [])
        else:
            raw_tokens = []
        tokens = sorted({str(t) for t in raw_tokens if t} | set(wl.pinned_token_ids))
        return tokens, list(snapshot_result.endpoint_results), None

    def _run_depth(self, context: StreamRunContext) -> SourceJobResult:
        started_at_utc = context.now_utc()
        wl = context.watchlist.polymarket
        token_ids, discovery_results, discovery_cooldown = self._load_or_discover_token_ids(context)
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

        endpoint_cfg = context.streams_catalog.get_source(self.source_name).endpoints["books"]
        batch_size = (
            min(wl.books_batch_size, endpoint_cfg.batch_size) if endpoint_cfg.batch_size else wl.books_batch_size
        )

        batches = [
            sorted(token_ids[start_idx : start_idx + batch_size]) for start_idx in range(0, len(token_ids), batch_size)
        ]
        stop_event = threading.Event()
        source_cfg = context.streams_catalog.get_source(self.source_name)
        max_workers = source_cfg.max_workers if context.transport.uses_live_pool else 1

        def _fetch_one_batch(batch: list[str]) -> CapturedEndpointResult | None:
            if stop_event.is_set():
                return None
            request_key = compute_books_batch_request_key(batch)
            body = [{"token_id": token_id} for token_id in batch]
            result = capture_endpoint_json(
                context,
                source_name=self.source_name,
                endpoint_name="books",
                job_name="depth",
                json_body=body,
                request_key=request_key,
                assess_payload=_assess_books_payload,
                is_empty_valid=True,
            )
            if not result.succeeded and is_cooldown_error(result.error_kind):
                stop_event.set()
            return result

        endpoint_results: list[CapturedEndpointResult] = []
        cooldown_until_utc: datetime | None = None
        blocked = False
        completeness: str = "complete"
        detail_notes: list[str] = []

        if max_workers > 1 and len(batches) > 1:
            with ThreadPoolExecutor(max_workers=min(max_workers, len(batches))) as executor:
                raw_results = list(executor.map(_fetch_one_batch, batches))
            fetched_results = [res for res in raw_results if res is not None]
        else:
            fetched_results = []
            for batch in batches:
                res = _fetch_one_batch(batch)
                if res is not None:
                    fetched_results.append(res)
                if stop_event.is_set():
                    break

        for result in fetched_results:
            endpoint_results.append(result)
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
        detail_text = (
            "; ".join(detail_notes) if detail_notes else f"tokens={len(token_ids)},batches={len(endpoint_results)}"
        )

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

        combined = tuple(discovery_results) + tuple(endpoint_results)
        return SourceJobResult(
            source_name=self.source_name,
            job_names=("depth",),
            cycle_status=status_label,
            completeness_status=final_completeness,
            request_count=len(combined),
            ok_count=sum(1 for r in combined if r.succeeded and not r.not_modified),
            not_modified_count=sum(1 for r in combined if r.not_modified),
            error_count=sum(1 for r in combined if not r.succeeded),
            total_wire_bytes=sum(r.wire_bytes for r in combined),
            item_count=sum(r.item_count for r in endpoint_results),
            drift_count=sum(1 for r in combined if r.has_drift),
            detail=detail_text,
            cooldown_until_utc=cooldown_until_utc,
            endpoint_results=combined,
        )

    def run_backfill(self, context: StreamRunContext) -> SourceBackfillResult:
        """Incrementally backfill closed Gamma NFL events, CLOB `prices-history`, and `data-api/v2`."""
        started_at_utc = context.now_utc()
        wl = context.watchlist.polymarket
        window_end_utc = started_at_utc
        end_ts = int(window_end_utc.timestamp())
        default_start_utc = window_end_utc - timedelta(days=wl.backfill_lookback_days)
        default_start_ts = int(default_start_utc.timestamp())

        backfill_results: list[BackfillEndpointResult] = []
        request_count = 0
        ok_count = 0
        not_modified_count = 0
        error_count = 0
        total_wire_bytes = 0
        written_backfill_rows = 0
        total_items = 0
        blocked = False
        cooldown_until_utc: datetime | None = None
        completeness: str = "complete"
        detail_notes: list[str] = []

        discovered_tokens: set[str] = set(wl.pinned_token_ids)
        discovered_conditions: set[str] = set()
        for cache_key in (_EVENTS_SNAPSHOT_CACHE_KEY, _EVENTS_CATALOG_KEY):
            cached = load_cached_json_cursor(context.spool, self.source_name, "events", cache_key)
            if cached is not None:
                discovered_tokens.update(str(t) for t in cached.get("token_ids", []) if t)
                discovered_conditions.update(str(c) for c in cached.get("condition_ids", []) if c)

        end_date_min = default_start_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
        for page_index in range(min(_MAX_GAMMA_PAGES, _MAX_BACKFILL_CLOSED_PAGES)):
            offset = page_index * _GAMMA_PAGE_LIMIT
            request_key = f"backfill:closed_events:offset:{offset}"
            result = capture_endpoint_json(
                context,
                source_name=self.source_name,
                endpoint_name="events",
                job_name="backfill",
                query_params={
                    "tag_slug": wl.gamma_tag_slug,
                    "closed": True,
                    "end_date_min": end_date_min,
                    "limit": _GAMMA_PAGE_LIMIT,
                    "offset": offset,
                },
                request_key=request_key,
                assess_payload=_assess_events_payload,
                is_empty_valid=True,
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
                        endpoint_name="events",
                        entity_key=f"closed_events:offset:{offset}",
                        window_start_utc=default_start_utc,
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
                    entity_key=f"closed_events:offset:{offset}",
                    endpoint_name="events",
                    window_start_utc=default_start_utc,
                    window_end_utc=window_end_utc,
                    captured_at_utc=context.now_utc(),
                    payload_sha256=result.payload_sha256,
                    completeness_status=result.completeness_status,
                    item_count=result.item_count,
                    cursor_value=str(offset),
                )
                written_backfill_rows += 1
                backfill_results.append(
                    BackfillEndpointResult(
                        source_name=self.source_name,
                        endpoint_name="events",
                        entity_key=f"closed_events:offset:{offset}",
                        window_start_utc=default_start_utc,
                        window_end_utc=window_end_utc,
                        payload_sha256=result.payload_sha256,
                        wire_bytes=result.wire_bytes,
                        completeness_status=result.completeness_status,
                        item_count=result.item_count,
                        cursor_value=str(offset),
                        backfill_id=backfill_id,
                    )
                )

            if result.not_modified:
                break
            page_events = _extract_events_list(result.payload)
            _, closed_tokens, closed_conditions, _ = _filter_gamma_events(page_events, wl, allow_closed=True)
            discovered_tokens.update(closed_tokens)
            discovered_conditions.update(closed_conditions)
            if len(page_events) < _GAMMA_PAGE_LIMIT:
                break

        if not blocked:
            ordered_tokens: list[str] = []
            seen_tokens: set[str] = set()
            for pinned_token in wl.pinned_token_ids:
                cleaned = pinned_token.strip()
                if cleaned and cleaned not in seen_tokens:
                    seen_tokens.add(cleaned)
                    ordered_tokens.append(cleaned)
            for token_id in sorted(discovered_tokens):
                if token_id not in seen_tokens:
                    seen_tokens.add(token_id)
                    ordered_tokens.append(token_id)

            attempted_tokens = 0
            for token_id in ordered_tokens:
                history_key = f"prices_history:{token_id}"
                history_state = context.spool.get_endpoint_state(self.source_name, "prices_history", history_key)
                prev_end_ts = _parse_int_cursor(history_state.last_cursor if history_state is not None else None)
                start_ts = max(default_start_ts, prev_end_ts) if prev_end_ts is not None else default_start_ts
                if start_ts >= end_ts:
                    continue
                if attempted_tokens >= _MAX_BACKFILL_TOKENS:
                    break
                attempted_tokens += 1
                token_start_utc = datetime.fromtimestamp(start_ts, tz=UTC)
                result = capture_endpoint_json(
                    context,
                    source_name=self.source_name,
                    endpoint_name="prices_history",
                    job_name="backfill",
                    query_params={
                        "market": token_id,
                        "startTs": start_ts,
                        "endTs": end_ts,
                        "interval": wl.prices_history_interval,
                        "fidelity": wl.prices_history_fidelity,
                    },
                    request_key=history_key,
                    assess_payload=_assess_prices_history_payload,
                    is_empty_valid=True,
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
                            endpoint_name="prices_history",
                            entity_key=token_id,
                            window_start_utc=token_start_utc,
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
                        entity_key=token_id,
                        endpoint_name="prices_history",
                        window_start_utc=token_start_utc,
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
                            endpoint_name="prices_history",
                            entity_key=token_id,
                            window_start_utc=token_start_utc,
                            window_end_utc=window_end_utc,
                            payload_sha256=result.payload_sha256,
                            wire_bytes=result.wire_bytes,
                            completeness_status=result.completeness_status,
                            item_count=result.item_count,
                            cursor_value=str(end_ts),
                            backfill_id=backfill_id,
                        )
                    )

        if not blocked:
            data_api_queries: list[tuple[str, dict[str, str | int | bool | None]]] = []
            for event_id in wl.pinned_event_ids:
                data_api_queries.append((f"event:{event_id}", {"event_id": event_id}))
            if not wl.pinned_event_ids and wl.pinned_token_ids:
                for token_id in wl.pinned_token_ids:
                    data_api_queries.append((f"token:{token_id}", {"token_id": token_id}))
            if not data_api_queries and discovered_conditions:
                for condition_id in sorted(discovered_conditions)[:_MAX_BACKFILL_DATA_API_MARKETS]:
                    data_api_queries.append((f"condition:{condition_id}", {"condition": condition_id, "limit": 100}))
            if not data_api_queries:
                data_api_queries.append((f"tag:{wl.gamma_tag_slug}", {"limit": 100}))

            for entity_key, query_params in data_api_queries:
                result = capture_endpoint_json(
                    context,
                    source_name=self.source_name,
                    endpoint_name="data_api_v2",
                    job_name="backfill",
                    query_params=query_params,
                    request_key=f"data_api_v2:{entity_key}",
                    assess_payload=_assess_data_api_payload,
                    is_empty_valid=True,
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
                            endpoint_name="data_api_v2",
                            entity_key=entity_key,
                            window_start_utc=default_start_utc,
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
                        entity_key=entity_key,
                        endpoint_name="data_api_v2",
                        window_start_utc=default_start_utc,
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
                            endpoint_name="data_api_v2",
                            entity_key=entity_key,
                            window_start_utc=default_start_utc,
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


__all__ = ["PolymarketSource", "compute_books_batch_request_key", "parse_clob_token_ids"]
