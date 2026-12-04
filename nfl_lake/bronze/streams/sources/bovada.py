"""Bovada prematch NFL coupon stream source plugin."""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from nfl_lake.bronze.streams.cadence import CAPTURE_JOB_NAMES
from nfl_lake.bronze.streams.drift import is_empty_payload

from .base import (
    CompletenessAssessment,
    SourceBackfillResult,
    SourceJobResult,
    StreamRunContext,
    build_custom_url,
    capture_endpoint_json,
    is_cooldown_error,
    record_cycle_and_watermark,
)


def _assess_bovada_payload(payload: object) -> CompletenessAssessment:
    if is_empty_payload(payload):
        return CompletenessAssessment(
            completeness_status="complete",
            item_count=0,
            completeness_detail="empty_prematch_coupon",
        )

    events: list[object] = []
    if isinstance(payload, list):
        for group in payload:
            if not isinstance(group, Mapping):
                return CompletenessAssessment(
                    completeness_status="partial",
                    item_count=len(events),
                    completeness_detail="unexpected_non_object_coupon_group",
                )
            if "events" in group:
                group_events = group["events"]
                if not isinstance(group_events, list):
                    return CompletenessAssessment(
                        completeness_status="partial",
                        item_count=len(events),
                        completeness_detail="coupon_group_events_not_list",
                    )
                events.extend(group_events)
            elif "displayGroups" in group:
                events.append(group)
            else:
                return CompletenessAssessment(
                    completeness_status="partial",
                    item_count=len(events),
                    completeness_detail="coupon_group_missing_events",
                )
    elif isinstance(payload, Mapping):
        if "events" in payload:
            group_events = payload["events"]
            if not isinstance(group_events, list):
                return CompletenessAssessment(
                    completeness_status="partial",
                    item_count=0,
                    completeness_detail="coupon_events_not_list",
                )
            events.extend(group_events)
        elif "displayGroups" in payload:
            events.append(payload)
        else:
            return CompletenessAssessment(
                completeness_status="partial",
                item_count=0,
                completeness_detail="coupon_object_missing_events",
            )
    else:
        return CompletenessAssessment(
            completeness_status="partial",
            item_count=0,
            completeness_detail=f"unexpected_payload_type:{type(payload).__name__}",
        )

    invalid_events = 0
    missing_display_groups = 0
    for event in events:
        if not isinstance(event, Mapping):
            invalid_events += 1
            continue
        display_groups = event.get("displayGroups")
        if not isinstance(display_groups, list) or len(display_groups) == 0:
            missing_display_groups += 1

    if invalid_events > 0 or missing_display_groups > 0:
        return CompletenessAssessment(
            completeness_status="partial",
            item_count=len(events),
            completeness_detail=(
                f"events={len(events)},invalid_events={invalid_events},missing_display_groups={missing_display_groups}"
            ),
        )

    return CompletenessAssessment(
        completeness_status="complete",
        item_count=len(events),
        completeness_detail=f"events={len(events)}",
    )


class BovadaSource:
    """Prematch NFL coupon source plugin for Bovada."""

    source_name = "bovada"

    def run_jobs(self, context: StreamRunContext, job_names: Sequence[str]) -> SourceJobResult:
        """Execute one or more due capture jobs using a single shared prematch coupon fetch."""
        valid_jobs = tuple(dict.fromkeys(job for job in job_names if job in CAPTURE_JOB_NAMES))
        if not valid_jobs:
            raise ValueError(f"unsupported bovada capture job(s): {list(job_names)!r}")

        started_at_utc = context.now_utc()
        primary_job = "snapshot" if "snapshot" in valid_jobs else ("depth" if "depth" in valid_jobs else valid_jobs[0])

        source_config = context.streams_catalog.get_source(self.source_name)
        endpoint_config = source_config.endpoints["coupon"]
        bovada_watchlist = context.watchlist.bovada

        url_override: str | None = None
        query_params: dict[str, str | int | bool | None] = dict(bovada_watchlist.query_params)
        if bovada_watchlist.coupon_path != endpoint_config.path:
            merged_params: dict[str, str | int | bool | None] = dict(endpoint_config.params)
            merged_params.update(query_params)
            url_override = build_custom_url(source_config.base_url, bovada_watchlist.coupon_path, merged_params)

        endpoint_result = capture_endpoint_json(
            context,
            source_name=self.source_name,
            endpoint_name="coupon",
            job_name=primary_job,
            query_params=None if url_override is not None else query_params,
            url_override=url_override,
            assess_payload=_assess_bovada_payload,
            is_empty_valid=True,
        )

        finished_at_utc = context.now_utc()
        not_modified_count = 1 if endpoint_result.not_modified else 0
        error_count = 0 if endpoint_result.succeeded else 1
        ok_count = 1 if endpoint_result.succeeded and not endpoint_result.not_modified else 0

        if is_cooldown_error(endpoint_result.error_kind):
            cycle_status = "cooldown"
        elif error_count > 0:
            cycle_status = "error"
        elif endpoint_result.completeness_status == "partial":
            cycle_status = "partial"
        else:
            cycle_status = "ok"

        should_update_watermark = endpoint_result.error_kind not in {
            "cloudflare_403",
            "source_cooldown",
            "circuit_open",
        }
        record_cycle_and_watermark(
            context,
            source_name=self.source_name,
            job_name=primary_job,
            cycle_id=context.cycle_id,
            started_at_utc=started_at_utc,
            finished_at_utc=finished_at_utc,
            cycle_status=cycle_status,
            request_count=1,
            ok_count=ok_count,
            not_modified_count=not_modified_count,
            error_count=error_count,
            total_wire_bytes=endpoint_result.wire_bytes,
            completeness_status=endpoint_result.completeness_status,
            detail=endpoint_result.completeness_detail,
            update_watermark=should_update_watermark,
        )

        for shared_job in valid_jobs:
            if shared_job == primary_job:
                continue
            record_cycle_and_watermark(
                context,
                source_name=self.source_name,
                job_name=shared_job,
                cycle_id=f"{context.cycle_id}_{shared_job}",
                started_at_utc=started_at_utc,
                finished_at_utc=finished_at_utc,
                cycle_status=cycle_status,
                request_count=0,
                ok_count=0,
                not_modified_count=0,
                error_count=0,
                total_wire_bytes=0,
                completeness_status=endpoint_result.completeness_status,
                detail=f"shared_coupon_fetch_with:{primary_job}",
                update_watermark=should_update_watermark,
            )

        return SourceJobResult(
            source_name=self.source_name,
            job_names=valid_jobs,
            cycle_status=cycle_status,
            completeness_status=endpoint_result.completeness_status,
            request_count=1,
            ok_count=ok_count,
            not_modified_count=not_modified_count,
            error_count=error_count,
            total_wire_bytes=endpoint_result.wire_bytes,
            item_count=endpoint_result.item_count,
            drift_count=1 if endpoint_result.has_drift else 0,
            detail=endpoint_result.completeness_detail,
            cooldown_until_utc=endpoint_result.cooldown_until_utc,
            endpoint_results=(endpoint_result,),
        )

    def run_backfill(self, context: StreamRunContext) -> SourceBackfillResult:
        """No-op backfill because Bovada exposes only live prematch coupons."""
        now_utc = context.now_utc()
        context.spool.upsert_job_watermark(
            source_name=self.source_name,
            job_name="backfill",
            last_run_at_utc=now_utc,
            last_success_at_utc=now_utc,
            last_completeness_status="complete",
        )
        return SourceBackfillResult(
            source_name=self.source_name,
            cycle_status="no_op",
            completeness_status="complete",
            request_count=0,
            ok_count=0,
            error_count=0,
            total_wire_bytes=0,
            written_backfill_rows=0,
            item_count=0,
            detail="bovada_no_historical_api",
        )


__all__ = ["BovadaSource"]
