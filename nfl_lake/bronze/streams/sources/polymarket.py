"""Polymarket NFL Gamma events, CLOB order books, and historical prices source plugin."""

from __future__ import annotations

import hashlib
import json
import threading
from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import UTC, datetime, timedelta

from nfl_lake.bronze.streams.cadence import CAPTURE_JOB_NAMES
from nfl_lake.bronze.streams.config import PolymarketWatchlistConfig
from nfl_lake.bronze.streams.drift import is_empty_payload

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
    record_cycle_and_watermark,
    run_ordered_source_jobs,
    run_workers,
    save_cached_json_cursor,
)

_MAX_GAMMA_PAGES = 250
_MAX_BACKFILL_CLOSED_PAGES = 25
_MAX_BACKFILL_TOKENS = 200
_MAX_BACKFILL_DATA_API_MARKETS = 10
_MAX_CONSECUTIVE_HTTP_GONE = 3
_EVENTS_CATALOG_KEY = "catalog"
_EVENTS_SNAPSHOT_CACHE_KEY = "snapshot_cache"


def parse_clob_token_ids(raw: object) -> list[str]:
    """Parse Polymarket `clobTokenIds` from either a JSON list or a stringified JSON list."""
    if isinstance(raw, str):
        stripped = raw.strip()
        if not stripped:
            return []
        if stripped.startswith("["):
            try:
                raw = json.loads(stripped)
            except json.JSONDecodeError:
                return []
        else:
            return [token for part in stripped.split(",") if (token := part.strip())]
    if isinstance(raw, list):
        return [token for item in raw if item is not None and (token := str(item).strip())]
    return []


def _extract_events_list(payload: object) -> list[Mapping[str, object]]:
    items = payload if isinstance(payload, list) else (payload.get("events") if isinstance(payload, Mapping) else None)
    return [item for item in items if isinstance(item, Mapping)] if isinstance(items, list) else []


def _assess_events_payload(payload: object) -> CompletenessAssessment:
    if is_empty_payload(payload):
        return CompletenessAssessment("complete", 0, "empty_events_page")
    if isinstance(payload, list):
        non_objects = sum(1 for item in payload if not isinstance(item, Mapping))
        if non_objects:
            return CompletenessAssessment("partial", len(payload), f"non_object_events={non_objects}")
        return CompletenessAssessment("complete", len(payload), f"events={len(payload)}")
    if isinstance(payload, Mapping) and isinstance(payload.get("events"), list):
        return CompletenessAssessment("complete", len(payload["events"]), f"events={len(payload['events'])}")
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
    if isinstance(payload, list):
        return CompletenessAssessment("complete", len(payload), f"history={len(payload)}")
    if isinstance(payload, Mapping):
        for key in ("history", "data"):
            items = payload.get(key)
            if isinstance(items, list):
                return CompletenessAssessment("complete", len(items), f"{key}={len(items)}")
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


def _parse_closed_ts(market: Mapping[str, object], event: Mapping[str, object]) -> int | None:
    market_closed = market.get("closed")
    is_closed = bool(market_closed) if market_closed is not None else bool(event.get("closed", False))
    if not is_closed:
        return None
    for source in (market, event):
        for key in ("closedTime", "closed_at", "endDate", "end_date_iso"):
            raw = source.get(key)
            if isinstance(raw, (int, float)) and not isinstance(raw, bool):
                val = float(raw)
                return int(val / 1000.0 if abs(val) > 1e11 else val)
            if (parsed := parse_utc_iso(raw)) is not None:
                return int(parsed.timestamp())
    return None


def _parse_event_utc(event: Mapping[str, object]) -> datetime | None:
    for key in ("startTime", "endDate"):
        if (parsed := parse_utc_iso(event.get(key))) is not None:
            return parsed
    return None


def _is_market_liquid(market: Mapping[str, object], watchlist: PolymarketWatchlistConfig) -> bool:
    vol = parse_optional_float(market.get("volumeNum"))
    if vol is None:
        vol = parse_optional_float(market.get("volume"))
    if vol is not None and watchlist.depth_min_volume_usd > 0.0 and vol < watchlist.depth_min_volume_usd:
        return False
    best_bid = parse_optional_float(market.get("bestBid"))
    best_ask = parse_optional_float(market.get("bestAsk"))
    if vol is None and best_bid is None and best_ask is None:
        return True
    vol_ok = watchlist.depth_min_volume_usd <= 0.0 or vol is not None
    quote_ok = not watchlist.depth_require_book_quote or (
        best_bid is not None and best_ask is not None and best_bid > 0.0 and best_ask < 1.0
    )
    return vol_ok and quote_ok


def _filter_gamma_events(
    events: Sequence[Mapping[str, object]],
    watchlist: PolymarketWatchlistConfig,
    *,
    allow_closed: bool = False,
    now_utc: datetime | None = None,
    collect_depth: bool = True,
    closed_ts_by_token: dict[str, int] | None = None,
) -> tuple[set[str], set[str], set[str], set[str]]:
    pinned_events = set(watchlist.pinned_event_ids)
    event_ids: set[str] = set()
    token_ids: set[str] = set(watchlist.pinned_token_ids)
    depth_token_ids: set[str] = set(watchlist.pinned_token_ids) if collect_depth else set()
    condition_ids: set[str] = set()

    window_start = now_utc - timedelta(hours=6) if collect_depth and now_utc is not None else None
    window_end = (
        now_utc + timedelta(days=watchlist.depth_lookahead_days)
        if window_start is not None and now_utc is not None and watchlist.depth_lookahead_days is not None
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

        if not collect_depth:
            event_eligible_for_depth = False
        elif is_pinned_event:
            event_eligible_for_depth = True
        else:
            slug = str(event.get("slug") or "").strip().lower()
            slug_ok = not watchlist.game_slug_prefixes or not slug or slug.startswith(watchlist.game_slug_prefixes)
            if not slug_ok:
                event_eligible_for_depth = False
            elif window_start is None or window_end is None:
                event_eligible_for_depth = True
            else:
                event_dt = _parse_event_utc(event)
                event_eligible_for_depth = event_dt is None or (window_start <= event_dt <= window_end)

        markets = event.get("markets")
        matched_any_market = False
        if isinstance(markets, list):
            for market in markets:
                if not isinstance(market, Mapping):
                    continue
                parsed_tokens: list[str] | None = None
                if closed_ts_by_token is not None and (closed_ts := _parse_closed_ts(market, event)) is not None:
                    parsed_tokens = parse_clob_token_ids(market.get("clobTokenIds"))
                    for token_id in parsed_tokens:
                        prev = closed_ts_by_token.get(token_id)
                        if prev is None or closed_ts > prev:
                            closed_ts_by_token[token_id] = closed_ts
                if not is_pinned_event:
                    if watchlist.require_active and not allow_closed and not bool(market.get("active", True)):
                        continue
                    if not allow_closed and not watchlist.require_closed and bool(market.get("closed", False)):
                        continue
                    if watchlist.require_enable_order_book and not bool(market.get("enableOrderBook", False)):
                        continue
                matched_any_market = True
                if parsed_tokens is None:
                    parsed_tokens = parse_clob_token_ids(market.get("clobTokenIds"))
                token_ids.update(parsed_tokens)
                if condition_id := str(market.get("conditionId") or "").strip():
                    condition_ids.add(condition_id)
                if (
                    event_eligible_for_depth
                    and parsed_tokens
                    and (is_pinned_event or _is_market_liquid(market, watchlist))
                ):
                    depth_token_ids.update(parsed_tokens[:1] if watchlist.depth_yes_token_only else parsed_tokens)
        if event_id and (matched_any_market or is_pinned_event):
            event_ids.add(event_id)

    return event_ids, token_ids, condition_ids, depth_token_ids


def compute_books_batch_request_key(token_ids: Sequence[str]) -> str:
    """Return a deterministic SHA-256 `request_key` over a sorted Polymarket token-ID batch."""
    digest = hashlib.sha256(json.dumps(sorted(token_ids), separators=(",", ":")).encode("utf-8")).hexdigest()
    return f"books:{digest}"


def _tokens_from_cache(cache: Mapping[str, object] | None, wl: PolymarketWatchlistConfig) -> list[str]:
    if cache is None:
        return sorted(set(wl.pinned_token_ids))
    raw_tokens = cache.get("depth_token_ids")
    if not isinstance(raw_tokens, list):
        raw_tokens = cache.get("token_ids", [])
    items = raw_tokens if isinstance(raw_tokens, list) else []
    return sorted({str(t) for t in items if t} | set(wl.pinned_token_ids))


class PolymarketSource:
    """Polymarket Gamma NFL discovery, CLOB batched order books, and historical backfill plugin."""

    source_name = "polymarket"

    def run_jobs(self, context: StreamRunContext, job_names: Sequence[str]) -> SourceJobResult:
        """Execute one or more due capture jobs in dependency order (`catalog` -> `snapshot` -> `depth`)."""
        ordered_jobs = tuple(job for job in CAPTURE_JOB_NAMES if job in job_names)
        if not ordered_jobs:
            raise ValueError(f"unsupported {self.source_name} capture job(s): {list(job_names)!r}")
        share_catalog = "catalog" in ordered_jobs and "snapshot" in ordered_jobs
        effective_jobs = tuple(job for job in ordered_jobs if not (share_catalog and job == "catalog"))
        result = run_ordered_source_jobs(
            self.source_name,
            context,
            effective_jobs,
            {
                "catalog": lambda ctx: self._run_events_sweep(ctx, job_name="catalog", cache_key=_EVENTS_CATALOG_KEY),
                "snapshot": lambda ctx: self._run_snapshot(
                    ctx,
                    share_catalog_cycle_id=f"{context.cycle_id}_catalog" if share_catalog else None,
                ),
                "depth": self._run_depth,
            },
        )
        return replace(result, job_names=ordered_jobs) if share_catalog else result

    def _run_events_sweep(
        self,
        context: StreamRunContext,
        *,
        job_name: str,
        cache_key: str,
        extra_cache_keys: Sequence[str] = (),
        share_catalog_cycle_id: str | None = None,
    ) -> SourceJobResult:
        started_at_utc = context.now_utc()
        wl = context.watchlist.polymarket
        page_limit = wl.gamma_page_limit
        previous_cache = load_cached_json_cursor(context.spool, self.source_name, "events", cache_key)

        endpoint_results: list[CapturedEndpointResult] = []
        raw_events: list[Mapping[str, object]] = []
        completeness = "complete"
        detail_notes: list[str] = []
        cooldown_until_utc: datetime | None = None
        blocked = False
        used_not_modified = False

        for page_index in range(_MAX_GAMMA_PAGES):
            offset = page_index * page_limit
            request_key = cache_key if page_index == 0 else f"{cache_key}:offset:{offset}"
            result = capture_endpoint_json(
                context,
                source_name=self.source_name,
                endpoint_name="events",
                job_name=job_name,
                query_params={
                    "tag_slug": wl.gamma_tag_slug,
                    "active": wl.require_active,
                    "closed": wl.require_closed,
                    "limit": page_limit,
                    "offset": offset,
                },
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
            if len(page_events) < page_limit:
                break
        else:
            completeness = "partial"
            detail_notes.append("gamma_events_pagination_truncated")

        if used_not_modified and previous_cache is not None:
            event_ids = {str(e) for e in previous_cache.get("event_ids", []) if e}
            token_ids = {str(t) for t in previous_cache.get("token_ids", []) if t} | set(wl.pinned_token_ids)
            condition_ids = {str(c) for c in previous_cache.get("condition_ids", []) if c}
            depth_token_ids = set(_tokens_from_cache(previous_cache, wl))
        else:
            event_ids, token_ids, condition_ids, depth_token_ids = _filter_gamma_events(
                raw_events, wl, now_utc=started_at_utc
            )

        if not blocked and wl.pinned_event_ids:
            for pinned_eid in wl.pinned_event_ids:
                if pinned_eid in event_ids:
                    continue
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
                        _extract_events_list(pinned_result.payload), wl, now_utc=started_at_utc
                    )
                    event_ids |= p_events
                    token_ids |= p_tokens
                    condition_ids |= p_conditions
                    depth_token_ids |= p_depth_tokens

        finished_at_utc = context.now_utc()
        if not blocked and any(r.succeeded for r in endpoint_results):
            cache_payload = {
                "event_ids": sorted(event_ids),
                "token_ids": sorted(token_ids),
                "depth_token_ids": sorted(depth_token_ids),
                "condition_ids": sorted(condition_ids),
            }
            for target_key in (cache_key, *extra_cache_keys):
                save_cached_json_cursor(
                    context.spool,
                    self.source_name,
                    "events",
                    target_key,
                    cache_payload,
                    captured_at_utc=finished_at_utc,
                )

        job_result = finalize_job_result(
            context,
            source_name=self.source_name,
            job_name=job_name,
            started_at_utc=started_at_utc,
            finished_at_utc=finished_at_utc,
            endpoint_results=endpoint_results,
            discovery_results=(),
            discovery_label="discovery",
            completeness=completeness,
            blocked=blocked,
            cooldown_until_utc=cooldown_until_utc,
            detail_notes=detail_notes,
            default_detail=f"events={len(event_ids)},tokens={len(token_ids)}",
            item_count=len(token_ids),
        )
        if share_catalog_cycle_id is not None:
            record_cycle_and_watermark(
                context,
                source_name=self.source_name,
                job_name="catalog",
                cycle_id=share_catalog_cycle_id,
                started_at_utc=started_at_utc,
                finished_at_utc=finished_at_utc,
                cycle_status=job_result.cycle_status,
                request_count=0,
                ok_count=0,
                not_modified_count=0,
                error_count=0,
                total_wire_bytes=0,
                completeness_status=job_result.completeness_status,
                detail="shared_events_sweep_with:snapshot",
                update_watermark=not blocked,
            )
        return job_result

    def _run_snapshot(self, context: StreamRunContext, *, share_catalog_cycle_id: str | None = None) -> SourceJobResult:
        save_catalog = (
            share_catalog_cycle_id is not None
            or load_cached_json_cursor(context.spool, self.source_name, "events", _EVENTS_CATALOG_KEY) is None
        )
        return self._run_events_sweep(
            context,
            job_name="snapshot",
            cache_key=_EVENTS_SNAPSHOT_CACHE_KEY,
            extra_cache_keys=(_EVENTS_CATALOG_KEY,) if save_catalog else (),
            share_catalog_cycle_id=share_catalog_cycle_id,
        )

    def _load_or_discover_token_ids(
        self, context: StreamRunContext
    ) -> tuple[list[str], list[CapturedEndpointResult], datetime | None]:
        wl = context.watchlist.polymarket
        for cache_key in (_EVENTS_SNAPSHOT_CACHE_KEY, _EVENTS_CATALOG_KEY):
            cached = load_cached_json_cursor(context.spool, self.source_name, "events", cache_key)
            if cached is not None:
                return _tokens_from_cache(cached, wl), [], None

        snapshot_result = self._run_snapshot(replace(context, cycle_id=f"{context.cycle_id}_snapshot"))
        if snapshot_result.cycle_status == "cooldown":
            return [], list(snapshot_result.endpoint_results), snapshot_result.cooldown_until_utc
        refreshed = load_cached_json_cursor(context.spool, self.source_name, "events", _EVENTS_SNAPSHOT_CACHE_KEY)
        return _tokens_from_cache(refreshed, wl), list(snapshot_result.endpoint_results), None

    def _run_depth(self, context: StreamRunContext) -> SourceJobResult:
        started_at_utc = context.now_utc()
        wl = context.watchlist.polymarket
        token_ids, discovery_results, discovery_cooldown = self._load_or_discover_token_ids(context)
        if discovery_cooldown is not None:
            return cooldown_job_result(
                self.source_name, "depth", discovery_results, discovery_cooldown, "snapshot_autodiscover_cooldown"
            )

        source_cfg = context.streams_catalog.get_source(self.source_name)
        endpoint_cfg = source_cfg.endpoints["books"]
        batch_size = (
            min(wl.books_batch_size, endpoint_cfg.batch_size) if endpoint_cfg.batch_size else wl.books_batch_size
        )
        batches = [token_ids[i : i + batch_size] for i in range(0, len(token_ids), batch_size)]

        stop_event = threading.Event()
        max_workers = source_cfg.max_workers if context.transport.uses_live_pool else 1

        def _fetch_one_batch(batch: list[str]) -> CapturedEndpointResult | None:
            if stop_event.is_set():
                return None
            result = capture_endpoint_json(
                context,
                source_name=self.source_name,
                endpoint_name="books",
                job_name="depth",
                json_body=[{"token_id": token_id} for token_id in batch],
                request_key=compute_books_batch_request_key(batch),
                assess_payload=_assess_books_payload,
                is_empty_valid=True,
            )
            if not result.succeeded and is_cooldown_error(result.error_kind):
                stop_event.set()
            return result

        endpoint_results = [r for r in run_workers(batches, _fetch_one_batch, max_workers, stop_event) if r is not None]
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
            default_detail=f"tokens={len(token_ids)},batches={len(endpoint_results)}",
            item_count=sum(r.item_count for r in endpoint_results),
        )

    def run_backfill(self, context: StreamRunContext) -> SourceBackfillResult:
        """Incrementally backfill closed Gamma NFL events, Data API `prices-history`, and `data-api/v2`."""
        started_at_utc = context.now_utc()
        wl = context.watchlist.polymarket
        window_end_utc = started_at_utc
        end_ts = int(window_end_utc.timestamp())
        default_start_utc = window_end_utc - timedelta(days=wl.backfill_lookback_days)
        default_start_ts = int(default_start_utc.timestamp())

        tracker = BackfillTracker(context, self.source_name, started_at_utc, window_end_utc)

        discovered_tokens: set[str] = set(wl.pinned_token_ids)
        discovered_conditions: set[str] = set()
        token_closed_ts: dict[str, int] = {}
        for cache_key in (_EVENTS_SNAPSHOT_CACHE_KEY, _EVENTS_CATALOG_KEY):
            cached = load_cached_json_cursor(context.spool, self.source_name, "events", cache_key)
            if cached is not None:
                discovered_tokens.update(str(t) for t in cached.get("token_ids", []) if t)
                discovered_conditions.update(str(c) for c in cached.get("condition_ids", []) if c)

        page_limit = wl.gamma_page_limit
        end_date_min = default_start_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
        closed_ts_target = token_closed_ts if wl.enable_prices_history_backfill else None
        for page_index in range(min(_MAX_GAMMA_PAGES, _MAX_BACKFILL_CLOSED_PAGES)):
            offset = page_index * page_limit
            result = capture_endpoint_json(
                context,
                source_name=self.source_name,
                endpoint_name="events",
                job_name="backfill",
                query_params={
                    "tag_slug": wl.gamma_tag_slug,
                    "closed": True,
                    "end_date_min": end_date_min,
                    "limit": page_limit,
                    "offset": offset,
                },
                request_key=f"backfill:closed_events:offset:{offset}",
                assess_payload=_assess_events_payload,
                is_empty_valid=True,
                next_cursor=str(end_ts),
            )
            if not tracker.record_step(
                "events", f"closed_events:offset:{offset}", default_start_utc, result, str(offset)
            ):
                break
            if result.not_modified:
                break
            page_events = _extract_events_list(result.payload)
            _, closed_tokens, closed_conditions, _ = _filter_gamma_events(
                page_events,
                wl,
                allow_closed=True,
                collect_depth=False,
                closed_ts_by_token=closed_ts_target,
            )
            discovered_tokens |= closed_tokens
            discovered_conditions |= closed_conditions
            if len(page_events) < page_limit:
                break

        if not tracker.blocked and wl.enable_prices_history_backfill:
            pinned_list = [tok for t in wl.pinned_token_ids if (tok := t.strip())]
            pinned_tokens = set(pinned_list)
            ordered_tokens = [*dict.fromkeys(pinned_list), *sorted(discovered_tokens - pinned_tokens)]
            attempted_tokens = 0
            consecutive_gone = 0
            for token_id in ordered_tokens:
                history_key = f"prices_history:{token_id}"
                history_state = context.spool.get_endpoint_state(self.source_name, "prices_history", history_key)
                prev_end_ts = parse_int_cursor(history_state.last_cursor if history_state is not None else None)
                closed_ts = token_closed_ts.get(token_id)
                if (
                    token_id not in pinned_tokens
                    and prev_end_ts is not None
                    and closed_ts is not None
                    and closed_ts < prev_end_ts
                ):
                    continue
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
                        "token_id": token_id,
                        "startTs": start_ts,
                        "endTs": end_ts,
                        "fidelity": wl.prices_history_fidelity,
                    },
                    request_key=history_key,
                    assess_payload=_assess_prices_history_payload,
                    is_empty_valid=True,
                    next_cursor=str(end_ts),
                )
                consecutive_gone = consecutive_gone + 1 if result.error_kind == "http_gone" else 0
                if (
                    not tracker.record_step("prices_history", token_id, token_start_utc, result, str(end_ts))
                    and tracker.blocked
                ):
                    break
                if consecutive_gone >= _MAX_CONSECUTIVE_HTTP_GONE:
                    tracker.detail_notes.append("prices_history_short_circuit:http_gone")
                    break

        if not tracker.blocked:
            if wl.pinned_event_ids:
                data_api_queries: list[tuple[str, dict[str, str | int | bool | None]]] = [
                    (f"event:{event_id}", {"event_id": event_id}) for event_id in wl.pinned_event_ids
                ]
            elif wl.pinned_token_ids:
                data_api_queries = [(f"token:{token_id}", {"token_id": token_id}) for token_id in wl.pinned_token_ids]
            elif discovered_conditions:
                data_api_queries = [
                    (f"condition:{condition_id}", {"condition": condition_id, "limit": 100})
                    for condition_id in sorted(discovered_conditions)[:_MAX_BACKFILL_DATA_API_MARKETS]
                ]
            else:
                data_api_queries = [(f"tag:{wl.gamma_tag_slug}", {"limit": 100})]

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
                if (
                    not tracker.record_step("data_api_v2", entity_key, default_start_utc, result, str(end_ts))
                    and tracker.blocked
                ):
                    break

        return tracker.finalize()


__all__ = ["PolymarketSource", "compute_books_batch_request_key", "parse_clob_token_ids"]
