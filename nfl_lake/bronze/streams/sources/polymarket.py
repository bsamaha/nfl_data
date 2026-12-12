"""Polymarket NFL Gamma events, CLOB order books, and historical prices source plugin."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import datetime, timedelta

from nfl_lake.bronze.streams.cadence import CAPTURE_JOB_NAMES, classify_market_tier, load_upcoming_kickoffs
from nfl_lake.bronze.streams.config import PolymarketWatchlistConfig, ensure_utc
from nfl_lake.bronze.streams.drift import is_empty_payload
from nfl_lake.bronze.streams.spool import CompletenessStatus, StreamSpool

from .base import (
    BackfillTracker,
    CapturedEndpointResult,
    CompletenessAssessment,
    SourceBackfillResult,
    SourceJobResult,
    StreamRunContext,
    capture_batch_items,
    capture_endpoint_json,
    collect_worker_results,
    cooldown_job_result,
    finalize_job_result,
    is_cooldown_error,
    load_cached_json_cursor,
    load_or_run_discovery,
    paginate_endpoint,
    parse_optional_float,
    parse_utc_iso,
    record_cycle_and_watermark,
    resolve_entity_backfill_window,
    run_ordered_source_jobs,
    save_cached_json_cursor,
    source_max_workers,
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


def _assess_object_list(payload: object, label: str, empty_detail: str) -> CompletenessAssessment | None:
    if is_empty_payload(payload):
        return CompletenessAssessment("complete", 0, empty_detail)
    if isinstance(payload, list):
        non_objects = sum(1 for item in payload if not isinstance(item, Mapping))
        if non_objects:
            return CompletenessAssessment("partial", len(payload), f"non_object_{label}={non_objects}")
        return CompletenessAssessment("complete", len(payload), f"{label}={len(payload)}")
    return None


def _assess_events_payload(payload: object) -> CompletenessAssessment:
    if (assessed := _assess_object_list(payload, "events", "empty_events_page")) is not None:
        return assessed
    if isinstance(payload, Mapping) and isinstance(payload.get("events"), list):
        return CompletenessAssessment("complete", len(payload["events"]), f"events={len(payload['events'])}")
    return CompletenessAssessment("partial", 0, f"unexpected_events_payload:{type(payload).__name__}")


def _assess_books_payload(payload: object) -> CompletenessAssessment:
    if (assessed := _assess_object_list(payload, "books", "empty_books_batch")) is not None:
        return assessed
    if isinstance(payload, Mapping) and ("bids" in payload or "asks" in payload or "books" in payload):
        books = payload.get("books")
        count = len(books) if isinstance(books, list) else 1
        return CompletenessAssessment("complete", count, f"books={count}")
    return CompletenessAssessment("partial", 0, f"unexpected_books_payload:{type(payload).__name__}")


def _assess_keyed_list(
    payload: object,
    keys: tuple[str, ...],
    *,
    list_label: str,
    empty_detail: str,
    missing_detail: str | None = None,
    allow_single_object: bool = False,
) -> CompletenessAssessment:
    if is_empty_payload(payload):
        return CompletenessAssessment("complete", 0, empty_detail)
    if isinstance(payload, list):
        return CompletenessAssessment("complete", len(payload), f"{list_label}={len(payload)}")
    if isinstance(payload, Mapping):
        for key in keys:
            if isinstance(items := payload.get(key), list):
                return CompletenessAssessment("complete", len(items), f"{key}={len(items)}")
        if allow_single_object:
            return CompletenessAssessment("complete", 1, "single_object")
    detail = missing_detail or f"unexpected_payload:{type(payload).__name__}"
    return CompletenessAssessment("partial", 0, detail)


def _assess_prices_history_payload(payload: object) -> CompletenessAssessment:
    return _assess_keyed_list(
        payload,
        ("history", "data"),
        list_label="history",
        empty_detail="empty_prices_history",
        missing_detail="missing_history_list",
    )


def _assess_data_api_payload(payload: object) -> CompletenessAssessment:
    return _assess_keyed_list(
        payload,
        ("data", "markets", "results"),
        list_label="items",
        empty_detail="empty_data_api",
        missing_detail=f"unexpected_data_api_payload:{type(payload).__name__}",
        allow_single_object=True,
    )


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
    ws_token_times: dict[str, str] | None = None,
) -> tuple[set[str], set[str], set[str], set[str], set[str]]:
    pinned_events = set(watchlist.pinned_event_ids)
    event_ids: set[str] = set()
    token_ids: set[str] = set(watchlist.pinned_token_ids)
    depth_token_ids: set[str] = set(watchlist.pinned_token_ids) if collect_depth else set()
    ws_token_ids: set[str] = set(watchlist.pinned_token_ids) if collect_depth else set()
    condition_ids: set[str] = set()

    window_start = now_utc - timedelta(hours=6) if collect_depth and now_utc is not None else None
    window_end = (
        now_utc + timedelta(days=watchlist.depth_lookahead_days)
        if window_start is not None and now_utc is not None and watchlist.depth_lookahead_days is not None
        else None
    )
    ws_window_end = (
        now_utc + timedelta(days=watchlist.ws_lookahead_days)
        if window_start is not None and now_utc is not None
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

        event_dt: datetime | None = None
        if not collect_depth:
            event_eligible_for_depth = False
            event_eligible_for_ws = False
        elif is_pinned_event:
            event_eligible_for_depth = True
            event_eligible_for_ws = True
            event_dt = _parse_event_utc(event)
        else:
            slug = str(event.get("slug") or "").strip().lower()
            slug_ok = not watchlist.game_slug_prefixes or not slug or slug.startswith(watchlist.game_slug_prefixes)
            if not slug_ok:
                event_eligible_for_depth = False
                event_eligible_for_ws = False
            else:
                event_dt = _parse_event_utc(event)
                if window_start is None or window_end is None:
                    event_eligible_for_depth = True
                else:
                    event_eligible_for_depth = event_dt is None or (window_start <= event_dt <= window_end)
                if window_start is None or ws_window_end is None:
                    event_eligible_for_ws = True
                else:
                    event_eligible_for_ws = event_dt is None or (window_start <= event_dt <= ws_window_end)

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
                if event_eligible_for_ws and parsed_tokens:
                    ws_token_ids.update(parsed_tokens)
                    if ws_token_times is not None and event_dt is not None:
                        iso_stamp = event_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
                        for token_id in parsed_tokens:
                            ws_token_times[token_id] = iso_stamp
        if event_id and (matched_any_market or is_pinned_event):
            event_ids.add(event_id)

    return event_ids, token_ids, condition_ids, depth_token_ids, ws_token_ids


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


def load_polymarket_ws_token_ids(
    spool: StreamSpool,
    *,
    lookahead_days: int = 7,
    now_utc: datetime | None = None,
) -> tuple[str, ...]:
    """Load active game-week Polymarket CLOB token IDs from the cached Gamma `events` cursor."""
    if lookahead_days < 0:
        raise ValueError(f"lookahead_days must be >= 0, got {lookahead_days}")
    cached: dict[str, object] | None = None
    for cache_key in (_EVENTS_SNAPSHOT_CACHE_KEY, _EVENTS_CATALOG_KEY):
        cached = load_cached_json_cursor(spool, "polymarket", "events", cache_key)
        if cached is not None:
            break
    if cached is None:
        return ()

    if isinstance(cached.get("ws_token_ids"), list):
        raw_tokens = cached["ws_token_ids"]
    elif isinstance(cached.get("depth_token_ids"), list):
        raw_tokens = cached["depth_token_ids"]
    else:
        raw_tokens = cached.get("token_ids", [])
    if not isinstance(raw_tokens, list):
        return ()

    tokens = {str(token).strip() for token in raw_tokens if token is not None and str(token).strip()}
    if not tokens:
        return ()

    raw_times = cached.get("ws_token_times")
    if now_utc is not None and isinstance(raw_times, Mapping):
        current_utc = ensure_utc(now_utc)
        window_start = current_utc - timedelta(hours=6)
        window_end = current_utc + timedelta(days=lookahead_days)
        filtered: set[str] = set()
        for token in tokens:
            token_dt = parse_utc_iso(raw_times.get(token))
            if token_dt is None or (window_start <= token_dt <= window_end):
                filtered.add(token)
        tokens = filtered
    return tuple(sorted(tokens))


def _resolve_gamma_throttle_seconds(context: StreamRunContext, now_utc: datetime) -> int | None:
    if not context.daemon_mode and context.target_tiers is None:
        return None
    wl = context.watchlist.polymarket
    cadence = context.streams_catalog.defaults.cadence
    tier1_interval = min(wl.gamma_rest_tier1_interval_seconds, cadence.tier1_polymarket_gamma_interval_seconds)
    tier2_interval = min(wl.gamma_rest_tier2_interval_seconds, cadence.tier2_polymarket_gamma_interval_seconds)
    if context.target_tiers is not None:
        if "tier1" in context.target_tiers:
            return tier1_interval
        if "tier2" in context.target_tiers:
            return tier2_interval
        return cadence.tier3_futures_interval_seconds
    kickoffs = load_upcoming_kickoffs(context.lake, lookahead_days=cadence.tier2_window_days, now_utc=now_utc)
    if any(classify_market_tier(k.kickoff_utc, now_utc=now_utc, config=cadence) == "tier1" for k in kickoffs):
        return tier1_interval
    return tier2_interval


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

    def _record_shared_catalog(
        self,
        context: StreamRunContext,
        share_catalog_cycle_id: str | None,
        started_at_utc: datetime,
        finished_at_utc: datetime,
        cycle_status: str,
        completeness_status: CompletenessStatus,
        update_watermark: bool,
    ) -> None:
        if share_catalog_cycle_id is None:
            return
        record_cycle_and_watermark(
            context,
            source_name=self.source_name,
            job_name="catalog",
            cycle_id=share_catalog_cycle_id,
            started_at_utc=started_at_utc,
            finished_at_utc=finished_at_utc,
            cycle_status=cycle_status,
            request_count=0,
            ok_count=0,
            not_modified_count=0,
            error_count=0,
            total_wire_bytes=0,
            completeness_status=completeness_status,
            detail="shared_events_sweep_with:snapshot",
            update_watermark=update_watermark,
        )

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
        throttle_seconds = _resolve_gamma_throttle_seconds(context, started_at_utc)
        if throttle_seconds is not None:
            previous_state = context.spool.get_endpoint_state(self.source_name, "events", cache_key)
            if (
                previous_state is not None
                and previous_cache is not None
                and previous_state.last_captured_at_utc is not None
            ):
                age_seconds = (started_at_utc - ensure_utc(previous_state.last_captured_at_utc)).total_seconds()
                if 0.0 <= age_seconds < throttle_seconds:
                    finished_at_utc = context.now_utc()
                    detail = f"gamma_throttled:age={int(age_seconds)}s,interval={throttle_seconds}s"
                    for extra_key in extra_cache_keys:
                        if load_cached_json_cursor(context.spool, self.source_name, "events", extra_key) is None:
                            save_cached_json_cursor(
                                context.spool,
                                self.source_name,
                                "events",
                                extra_key,
                                previous_cache,
                                captured_at_utc=ensure_utc(previous_state.last_captured_at_utc),
                            )
                    record_cycle_and_watermark(
                        context,
                        source_name=self.source_name,
                        job_name=job_name,
                        cycle_id=context.cycle_id,
                        started_at_utc=started_at_utc,
                        finished_at_utc=finished_at_utc,
                        cycle_status="ok",
                        request_count=0,
                        ok_count=0,
                        not_modified_count=0,
                        error_count=0,
                        total_wire_bytes=0,
                        completeness_status="complete",
                        detail=detail,
                        update_watermark=True,
                    )
                    self._record_shared_catalog(
                        context, share_catalog_cycle_id, started_at_utc, finished_at_utc, "ok", "complete", True
                    )
                    return SourceJobResult(
                        self.source_name,
                        (job_name,),
                        "ok",
                        "complete",
                        0,
                        0,
                        0,
                        0,
                        0,
                        len(previous_cache.get("token_ids", [])),
                        0,
                        detail,
                        None,
                        (),
                    )

        endpoint_results, extra_notes, truncated = paginate_endpoint(
            context,
            source_name=self.source_name,
            endpoint_name="events",
            job_name=job_name,
            base_query={
                "tag_slug": wl.gamma_tag_slug,
                "active": wl.require_active,
                "closed": wl.require_closed,
            },
            base_request_key=cache_key,
            assess_payload=_assess_events_payload,
            max_pages=_MAX_GAMMA_PAGES,
            truncated_note="gamma_events_pagination_truncated",
            page_limit=page_limit,
            extract_items=_extract_events_list,
            is_empty_valid=True,
            schema_scope_key="events",
        )
        used_not_modified = bool(endpoint_results and endpoint_results[0].not_modified)
        raw_events = [
            event
            for result in endpoint_results
            if result.succeeded and not result.not_modified
            for event in _extract_events_list(result.payload)
        ]

        ws_token_times: dict[str, str] = {}
        if used_not_modified and previous_cache is not None:
            event_ids = {str(e) for e in previous_cache.get("event_ids", []) if e}
            token_ids = {str(t) for t in previous_cache.get("token_ids", []) if t} | set(wl.pinned_token_ids)
            condition_ids = {str(c) for c in previous_cache.get("condition_ids", []) if c}
            depth_token_ids = set(_tokens_from_cache(previous_cache, wl))
            raw_ws = previous_cache.get("ws_token_ids")
            ws_token_ids = (
                {str(t) for t in raw_ws if t} | set(wl.pinned_token_ids)
                if isinstance(raw_ws, list)
                else set(depth_token_ids)
            )
            raw_ws_times = previous_cache.get("ws_token_times")
            if isinstance(raw_ws_times, Mapping):
                ws_token_times = {str(k): str(v) for k, v in raw_ws_times.items() if k and v}
        else:
            event_ids, token_ids, condition_ids, depth_token_ids, ws_token_ids = _filter_gamma_events(
                raw_events, wl, now_utc=started_at_utc, ws_token_times=ws_token_times
            )

        blocked_after_pages = any(not r.succeeded and is_cooldown_error(r.error_kind) for r in endpoint_results)
        if not blocked_after_pages and wl.pinned_event_ids:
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
                    schema_scope_key="events",
                )
                endpoint_results.append(pinned_result)
                if not pinned_result.succeeded:
                    if is_cooldown_error(pinned_result.error_kind):
                        break
                    continue
                if not pinned_result.not_modified:
                    p_events, p_tokens, p_conditions, p_depth_tokens, p_ws_tokens = _filter_gamma_events(
                        _extract_events_list(pinned_result.payload),
                        wl,
                        now_utc=started_at_utc,
                        ws_token_times=ws_token_times,
                    )
                    event_ids |= p_events
                    token_ids |= p_tokens
                    condition_ids |= p_conditions
                    depth_token_ids |= p_depth_tokens
                    ws_token_ids |= p_ws_tokens

        completeness, blocked, cooldown_until_utc, detail_notes = collect_worker_results(endpoint_results)
        if truncated:
            completeness = "partial"
        detail_notes.extend(extra_notes)

        finished_at_utc = context.now_utc()
        if (
            not blocked
            and any(r.succeeded for r in endpoint_results)
            and (not used_not_modified or previous_cache is not None)
        ):
            cache_payload: dict[str, object] = {
                "event_ids": sorted(event_ids),
                "token_ids": sorted(token_ids),
                "depth_token_ids": sorted(depth_token_ids),
                "ws_token_ids": sorted(ws_token_ids),
                "condition_ids": sorted(condition_ids),
            }
            if ws_token_times:
                cache_payload["ws_token_times"] = dict(sorted(ws_token_times.items()))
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
        self._record_shared_catalog(
            context,
            share_catalog_cycle_id,
            started_at_utc,
            finished_at_utc,
            job_result.cycle_status,
            job_result.completeness_status,
            not blocked,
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
        return load_or_run_discovery(
            context,
            source_name=self.source_name,
            endpoint_name="events",
            cache_keys=(_EVENTS_SNAPSHOT_CACHE_KEY, _EVENTS_CATALOG_KEY),
            extract=lambda cached: _tokens_from_cache(cached, wl),
            run_discovery=self._run_snapshot,
            discovery_job_name="snapshot",
            fallback=_tokens_from_cache(None, wl),
        )

    def _run_depth(self, context: StreamRunContext) -> SourceJobResult:
        started_at_utc = context.now_utc()
        wl = context.watchlist.polymarket
        token_ids, discovery_results, discovery_cooldown = self._load_or_discover_token_ids(context)
        if discovery_cooldown is not None:
            return cooldown_job_result(
                self.source_name, "depth", discovery_results, discovery_cooldown, "snapshot_autodiscover_cooldown"
            )

        endpoint_cfg = context.streams_catalog.get_source(self.source_name).endpoints["books"]
        batch_size = (
            min(wl.books_batch_size, endpoint_cfg.batch_size) if endpoint_cfg.batch_size else wl.books_batch_size
        )
        batches = [token_ids[i : i + batch_size] for i in range(0, len(token_ids), batch_size)]

        endpoint_results = [
            result
            for _, result in capture_batch_items(
                context,
                batches,
                lambda batch: {
                    "source_name": self.source_name,
                    "endpoint_name": "books",
                    "job_name": "depth",
                    "json_body": [{"token_id": token_id} for token_id in batch],
                    "request_key": compute_books_batch_request_key(batch),
                    "assess_payload": _assess_books_payload,
                    "is_empty_valid": True,
                    "schema_scope_key": "books",
                    "persist_endpoint_state": False,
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
            default_detail=f"tokens={len(token_ids)},batches={len(endpoint_results)}",
            item_count=sum(r.item_count for r in endpoint_results),
        )

    def run_backfill(self, context: StreamRunContext) -> SourceBackfillResult:
        """Incrementally backfill closed Gamma NFL events, Data API `prices-history`, and `data-api/v2`."""
        started_at_utc = context.now_utc()
        wl = context.watchlist.polymarket
        window_end_utc = started_at_utc
        end_ts = int(window_end_utc.timestamp())
        end_ts_str = str(end_ts)
        default_start_utc = window_end_utc - timedelta(days=wl.backfill_lookback_days)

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
        closed_ts_target = token_closed_ts if wl.enable_prices_history_backfill else None
        closed_steps, _, _ = paginate_endpoint(
            context,
            source_name=self.source_name,
            endpoint_name="events",
            job_name="backfill",
            base_query={
                "tag_slug": wl.gamma_tag_slug,
                "closed": True,
                "end_date_min": default_start_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
            },
            base_request_key="backfill:closed_events",
            assess_payload=_assess_events_payload,
            max_pages=min(_MAX_GAMMA_PAGES, _MAX_BACKFILL_CLOSED_PAGES),
            page_limit=page_limit,
            extract_items=_extract_events_list,
            is_empty_valid=True,
            next_cursor=end_ts_str,
            schema_scope_key="events",
            offset_in_first_key=True,
        )
        for page_index, step in enumerate(closed_steps):
            offset = page_index * page_limit
            if not tracker.record_step(
                "events", f"closed_events:offset:{offset}", default_start_utc, step, str(offset)
            ):
                break
            if step.not_modified:
                break
            _, closed_tokens, closed_conditions, _, _ = _filter_gamma_events(
                _extract_events_list(step.payload),
                wl,
                allow_closed=True,
                collect_depth=False,
                closed_ts_by_token=closed_ts_target,
            )
            discovered_tokens |= closed_tokens
            discovered_conditions |= closed_conditions

        if not tracker.blocked and wl.enable_prices_history_backfill:
            pinned_list = [tok for t in wl.pinned_token_ids if (tok := t.strip())]
            pinned_tokens = set(pinned_list)
            ordered_tokens = [*dict.fromkeys(pinned_list), *sorted(discovered_tokens - pinned_tokens)]
            token_tasks: list[tuple[str, int, datetime]] = []
            for token_id in ordered_tokens:
                window = resolve_entity_backfill_window(
                    context.spool,
                    self.source_name,
                    "prices_history",
                    f"prices_history:{token_id}",
                    default_start_utc=default_start_utc,
                    end_ts=end_ts,
                    closed_ts=token_closed_ts.get(token_id),
                    is_pinned=token_id in pinned_tokens,
                )
                if window is None:
                    continue
                token_tasks.append((token_id, window[0], window[1]))
                if len(token_tasks) >= _MAX_BACKFILL_TOKENS:
                    break
            tracker.record_batch(
                token_tasks,
                endpoint_name="prices_history",
                describe=lambda task: (
                    task[0],
                    task[2],
                    {
                        "source_name": self.source_name,
                        "endpoint_name": "prices_history",
                        "job_name": "backfill",
                        "query_params": {
                            "token_id": task[0],
                            "startTs": task[1],
                            "endTs": end_ts,
                            "fidelity": wl.prices_history_fidelity,
                        },
                        "request_key": f"prices_history:{task[0]}",
                        "assess_payload": _assess_prices_history_payload,
                        "is_empty_valid": True,
                        "next_cursor": end_ts_str,
                        "schema_scope_key": "prices_history",
                    },
                ),
                cursor_value=end_ts_str,
                max_consecutive_gone=_MAX_CONSECUTIVE_HTTP_GONE,
                gone_note="prices_history_short_circuit:http_gone",
            )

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

            tracker.record_batch(
                data_api_queries,
                endpoint_name="data_api_v2",
                describe=lambda item: (
                    item[0],
                    default_start_utc,
                    {
                        "source_name": self.source_name,
                        "endpoint_name": "data_api_v2",
                        "job_name": "backfill",
                        "query_params": item[1],
                        "request_key": f"data_api_v2:{item[0]}",
                        "assess_payload": _assess_data_api_payload,
                        "is_empty_valid": True,
                        "next_cursor": end_ts_str,
                        "schema_scope_key": "data_api_v2",
                    },
                ),
                cursor_value=end_ts_str,
            )

        return tracker.finalize()


__all__ = [
    "PolymarketSource",
    "compute_books_batch_request_key",
    "load_polymarket_ws_token_ids",
    "parse_clob_token_ids",
]
