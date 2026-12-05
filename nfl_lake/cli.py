"""Command line: `python -m nfl_lake <command>`."""

from __future__ import annotations

import argparse
import logging
import os
import sqlite3
import sys
import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import NoReturn

import duckdb
import yaml

from .bronze.batch.catalog import Catalog, load_catalog
from .bronze.batch.ingest import UpdateFailed, format_name_sample, get_lake_status, run_update, verify_lake
from .bronze.batch.source import (
    GitHubReleasesSource,
    LocalFolderSource,
    ReleaseRoutedSource,
    SourceError,
    UpstreamSource,
)
from .bronze.streams.runner import (
    BackfillRunSummary,
    CaptureRunSummary,
    MarketStreamsStatus,
    get_market_streams_status,
    run_backfill,
    run_capture,
    run_compact,
)
from .gold.features.builder import (
    FEATURE_TABLE_NAMES,
    FeaturesBuildFailed,
    build_feature_tables,
    features_needs_rebuild,
    features_was_built_by_this_code,
    find_features_damage,
    verify_feature_tables,
)
from .gold.market_signals import (
    GOLD_MARKET_SIGNAL_TABLE_NAMES,
    MarketSignalsBuildFailed,
    MarketSignalsBuildSummary,
    build_market_signals_tables,
    find_market_signals_damage,
    market_signals_needs_rebuild,
    market_signals_was_built_by_this_code,
    verify_market_signals_tables,
)
from .gold.projections.builder import (
    PROJECTION_TABLE_NAMES,
    ProjectionsBuildFailed,
    build_projection_tables,
    find_projections_damage,
    projections_needs_rebuild,
    projections_was_built_by_this_code,
    verify_projection_tables,
)
from .platform.changes import format_table_change
from .platform.migrate import MigrationSummary, migrate
from .platform.query import (
    connect_lake,
    format_query_result,
    format_table_profile,
    profile_table,
    run_read_only_query,
)
from .platform.store import (
    CoreState,
    FeaturesState,
    LakeLocked,
    LakeStore,
    MarketSignalsState,
    MarketsSilverState,
    ProjectionsState,
    QualityReport,
    format_utc_iso,
    list_changed_core_inputs,
    list_changed_features_inputs,
    utc_now,
)
from .silver.markets import (
    SILVER_MARKET_TABLE_NAMES,
    SilverMarketsBuildFailed,
    SilverMarketsBuildSummary,
    build_silver_markets_tables,
    find_silver_markets_damage,
    silver_markets_needs_rebuild,
    silver_markets_was_built_by_this_code,
    verify_silver_markets_tables,
)
from .silver.nfl.checks import format_check_outcome
from .silver.nfl.core import (
    CORE_TABLE_NAMES,
    BuildFailed,
    BuildSummary,
    CoreBuildDeferred,
    CoreBuildFailed,
    build_silver_nfl_tables,
    check_clean_readiness,
    find_silver_nfl_damage,
    list_changed_clean_inputs,
    silver_nfl_needs_rebuild,
    silver_nfl_was_built_by_this_code,
    verify_silver_nfl_tables,
)


class _CurrentStderrHandler(logging.StreamHandler):
    """Writes to whatever sys.stderr is when a record is emitted, not to the stream that existed at start-up."""

    @property
    def stream(self):
        return sys.stderr

    @stream.setter
    def stream(self, value) -> None:
        pass  # StreamHandler.__init__ assigns one; there is nothing to keep


def _configure_logging() -> None:
    log_level = logging.getLevelNamesMapping().get(os.getenv("LOG_LEVEL", "INFO").upper(), logging.INFO)
    handler = _CurrentStderrHandler()
    formatter = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s", datefmt="%Y-%m-%dT%H:%M:%SZ")
    formatter.converter = time.gmtime
    handler.setFormatter(formatter)
    lake_logger = logging.getLogger("nfl_lake")
    lake_logger.handlers = [handler]
    lake_logger.setLevel(log_level)
    lake_logger.propagate = False


def _open_lake() -> LakeStore:
    """The lake folder: NFL_LAKE_ROOT, or `data` under the working directory."""
    return LakeStore(os.getenv("NFL_LAKE_ROOT") or "data")


def open_source(catalog: Catalog, lake: LakeStore, *, dry_run: bool = False) -> UpstreamSource:
    """Upstream source: the releases of every GitHub repository the catalog names, or with NFL_LAKE_SOURCE_DIR a
    local mirror instead."""
    local_source_dir = os.getenv("NFL_LAKE_SOURCE_DIR")
    if local_source_dir:
        return LocalFolderSource(local_source_dir)
    # A token read from a file often ends in a newline. Sent as it is, the HTTP library refuses the header and
    # quotes the token in its error, so the value is cleaned here and never printed.
    token = os.getenv("GITHUB_TOKEN", "").strip()
    if not (token.isascii() and token.isprintable() and " " not in token):
        raise ValueError("GITHUB_TOKEN holds a space, a line break or another character a token cannot have")
    return ReleaseRoutedSource(
        [
            GitHubReleasesSource(
                repo,
                token=token or None,
                listing_cache_path=lake.manifest_dir / "listing_cache.json",
                write_cache=not dry_run,
            )
            for repo in catalog.repositories()
        ]
    )


def _parse_dataset_names(raw_value: str) -> list[str]:
    """Dataset names from a comma-separated option. An empty string is refused, not read as 'all'."""
    dataset_names = [item.strip() for item in raw_value.split(",") if item.strip()]
    if not dataset_names:
        raise argparse.ArgumentTypeError("give at least one dataset name, or leave the option out")
    return dataset_names


def _parse_source_names(raw_value: str) -> list[str]:
    """Market stream source names from a comma-separated option. An empty string is refused."""
    source_names = [item.strip() for item in raw_value.split(",") if item.strip()]
    if not source_names:
        raise argparse.ArgumentTypeError("give at least one source name, or leave the option out")
    return source_names


MIN_SEASON = 1900
MAX_SEASON = 2999


def parse_season_filter(raw_value: str) -> set[int]:
    seasons: set[int] = set()
    try:
        for token in raw_value.split(","):
            if "-" in token:
                start_season, end_season = (int(bound) for bound in token.split("-", 1))
                if not (MIN_SEASON <= start_season <= end_season <= MAX_SEASON):
                    raise ValueError
                seasons.update(range(start_season, end_season + 1))
            elif token.strip():
                season = int(token)
                if not (MIN_SEASON <= season <= MAX_SEASON):
                    raise ValueError
                seasons.add(season)
        if not seasons:
            raise ValueError
    except ValueError:
        raise argparse.ArgumentTypeError("use a season, a range or a list: 2026, 2015-2026 or 2024,2026") from None
    return seasons


def _parse_workers(raw_value: str) -> int:
    try:
        workers = int(raw_value)
        if not 1 <= workers <= 16:
            raise ValueError
    except ValueError:
        raise argparse.ArgumentTypeError("workers must be an integer between 1 and 16") from None
    return workers


EXIT_DEFERRED = 3


def _exit_with_errors(error_lines: list[str]) -> NoReturn:
    timestamp = format_utc_iso(utc_now())
    for error_line in error_lines:
        print(f"{timestamp} ERROR {error_line}", file=sys.stderr)
    raise SystemExit(1)


def _report_deferral_or_exit_on_core_damage(
    lake: LakeStore, deferred: CoreBuildDeferred, errors: list[str], *, after_recovery: bool = False
) -> None:
    timestamp = format_utc_iso(utc_now())
    for reason in deferred.reasons:
        print(f"{timestamp} DEFERRED {reason}", file=sys.stderr)
    damage = find_silver_nfl_damage(lake, after_recovery=after_recovery)
    if damage is not None:
        _exit_with_errors(
            [
                *errors,
                f"silver/nfl build deferred until recent games land, but data/silver/nfl needs repair now: {damage}",
            ]
        )
    print(
        f"{timestamp} DEFERRED silver/nfl build deferred until recent games land; data/silver/nfl was not changed",
        file=sys.stderr,
    )


def _exit_after_sync(errors: list[str], core_deferred: CoreBuildDeferred | None) -> None:
    if errors:
        _exit_with_errors(errors)
    if core_deferred is not None:
        raise SystemExit(EXIT_DEFERRED)


@contextmanager
def _handle_cli_errors() -> Iterator[None]:
    """Turn a failure the user can act on into ERROR lines and exit code 1, with no traceback."""
    try:
        yield
    except UpdateFailed as error:
        if error.summary is not None:
            _print_update_summary(error.summary, _open_lake(), failed=True)
        if error.published_file_count:
            publish_outcome = (
                f"{error.published_file_count} file(s) were published; run bronze ingest again for the rest"
            )
        else:
            publish_outcome = "nothing was published; the clean layer is unchanged"
        _exit_with_errors(error.errors + [publish_outcome])
    except BuildFailed as error:
        _exit_with_errors(error.errors + [f"nothing was published; the {error.layer} layer is unchanged"])
    except SilverMarketsBuildFailed as error:
        _exit_with_errors([str(error), "nothing was published; the silver/markets layer is unchanged"])
    except MarketSignalsBuildFailed as error:
        _exit_with_errors([str(error), "nothing was published; the gold/market_signals layer is unchanged"])
    except (
        LakeLocked,
        SourceError,
        ValueError,
        KeyError,
        OSError,
        sqlite3.Error,
        yaml.YAMLError,
        duckdb.Error,
    ) as error:
        message = error.args[0] if isinstance(error, KeyError) and error.args else str(error)
        _exit_with_errors([str(message)])


def _print_update_summary(summary, lake: LakeStore, *, failed: bool = False) -> None:
    fetched_megabytes = summary.bytes_fetched / 1e6
    if summary.dry_run:
        if summary.target_file_count or not summary.plan_errors:
            print(
                f"dry run: {summary.target_file_count} files in {summary.dataset_count} datasets; "
                f"would fetch {len(summary.fetched_file_ids)} ({fetched_megabytes:.1f} MB) "
                f"and publish {len(summary.published_file_ids)}"
            )
            for file_id in summary.fetched_file_ids:
                print(f"  fetch {file_id}")
        if summary.plan_errors:
            _exit_with_errors(summary.plan_errors)
        return
    print(f"{summary.run_id}: {'failed' if failed else 'ok'}")
    print(
        f"  {summary.target_file_count} files in {summary.dataset_count} datasets: "
        f"fetched {len(summary.fetched_file_ids)} ({fetched_megabytes:.1f} MB), "
        f"published {len(summary.published_file_ids)}, refreshed {summary.refreshed_file_count}, "
        f"skipped {summary.skipped_file_count}"
    )
    if summary.set_aside_rows_by_file:
        print(
            f"  rows set aside for a null key: {sum(summary.set_aside_rows_by_file.values())} "
            f"in {len(summary.set_aside_rows_by_file)} file(s), see {lake.set_aside_dir}"
        )
    if summary.dropped_duplicate_rows_by_file:
        print(
            f"  exact duplicate rows dropped: {sum(summary.dropped_duplicate_rows_by_file.values())} row(s) "
            f"in {len(summary.dropped_duplicate_rows_by_file)} file(s)"
        )
    if summary.resolved_key_conflicts_by_file:
        print(
            f"  repeated keys resolved: {sum(summary.resolved_key_conflicts_by_file.values())} row(s) "
            f"in {len(summary.resolved_key_conflicts_by_file)} file(s)"
        )
    for note in summary.notes:
        print(f"  note: {note}")


def _cmd_bronze_ingest(args: argparse.Namespace) -> None:
    catalog = load_catalog(args.catalog)
    selected_datasets = catalog.select_datasets(args.datasets, exclude_names=args.skip)
    if args.skip is not None and not selected_datasets:
        raise ValueError("--skip leaves no dataset to update")
    selected_dataset_names = (
        None if args.datasets is None and args.skip is None else [dataset.name for dataset in selected_datasets]
    )
    lake = _open_lake()
    source = open_source(catalog, lake, dry_run=args.dry_run)
    summary = run_update(
        catalog,
        source,
        lake,
        dataset_names=selected_dataset_names,
        season_filter=args.seasons,
        accept_schema_change=args.accept_schema_change,
        dry_run=args.dry_run,
        workers=args.workers,
    )
    _print_update_summary(summary, lake)


def _print_capture_summary(summary: CaptureRunSummary) -> None:
    kickoff = format_utc_iso(summary.nearest_kickoff_utc) if summary.nearest_kickoff_utc is not None else "none"
    print(
        f"{summary.run_id}: mode={summary.capture_mode} interval={summary.snapshot_interval_seconds}s "
        f"nearest_kickoff={kickoff} ({summary.kickoff_source})"
    )
    for outcome in summary.outcomes:
        jobs = ",".join(outcome.job_names) or "-"
        cooldown_part = (
            f" cooldown_until={format_utc_iso(outcome.cooldown_until_utc)}"
            if outcome.cooldown_until_utc is not None
            else ""
        )
        detail_part = f" detail={outcome.detail}" if outcome.detail else ""
        print(
            f"  {outcome.source_name}: status={outcome.capture_status} jobs={jobs} "
            f"completeness={outcome.completeness_status} req={outcome.request_count} ok={outcome.ok_count} "
            f"304={outcome.not_modified_count} err={outcome.error_count} wire_bytes={outcome.total_wire_bytes} "
            f"items={outcome.item_count} drift={outcome.drift_count}{cooldown_part}{detail_part}"
        )


def _cmd_bronze_capture(args: argparse.Namespace) -> None:
    lake = _open_lake()
    summary = run_capture(
        lake,
        auto=args.auto,
        job=args.job,
        sources=args.sources,
        streams_catalog_path=args.streams_catalog,
        watchlist_path=args.watchlist,
    )
    _print_capture_summary(summary)
    if summary.has_errors:
        _exit_with_errors(
            [
                f"bronze capture {outcome.source_name}: {outcome.detail or outcome.capture_status}"
                for outcome in summary.outcomes
                if outcome.capture_status == "error" or outcome.error_count > 0
            ]
        )


def _cmd_bronze_compact(args: argparse.Namespace) -> None:
    lake = _open_lake()
    summary = run_compact(lake, include_open_hour=args.include_open_hour)
    if not summary.written_files and not summary.table_row_counts:
        print(
            f"{summary.run_id}: ok (nothing to compact; cutoff_hour={summary.cutoff_hour}, "
            f"include_open_hour={summary.include_open_hour})"
        )
        return
    hours = ",".join(summary.compacted_hours) or "-"
    counts = ", ".join(f"{name}={count}" for name, count in sorted(summary.table_row_counts.items())) or "none"
    print(
        f"{summary.run_id}: ok (cutoff_hour={summary.cutoff_hour}, hours={hours}, "
        f"files={len(summary.written_files)}, unlinked_blobs={summary.unlinked_blobs}; {counts})"
    )


def _print_backfill_summary(summary: BackfillRunSummary) -> None:
    print(f"{summary.run_id}: backfill")
    for outcome in summary.outcomes:
        cooldown_part = (
            f" cooldown_until={format_utc_iso(outcome.cooldown_until_utc)}"
            if outcome.cooldown_until_utc is not None
            else ""
        )
        detail_part = f" detail={outcome.detail}" if outcome.detail else ""
        print(
            f"  {outcome.source_name}: status={outcome.backfill_status} completeness={outcome.completeness_status} "
            f"req={outcome.request_count} ok={outcome.ok_count} err={outcome.error_count} "
            f"wire_bytes={outcome.total_wire_bytes} rows={outcome.written_backfill_rows} "
            f"items={outcome.item_count}{cooldown_part}{detail_part}"
        )


def _cmd_bronze_backfill(args: argparse.Namespace) -> None:
    lake = _open_lake()
    summary = run_backfill(
        lake,
        sources=args.sources,
        streams_catalog_path=args.streams_catalog,
        watchlist_path=args.watchlist,
    )
    _print_backfill_summary(summary)
    if summary.has_errors:
        _exit_with_errors(
            [
                f"bronze backfill {outcome.source_name}: {outcome.detail or outcome.backfill_status}"
                for outcome in summary.outcomes
                if outcome.backfill_status == "error" or outcome.error_count > 0
            ]
        )


def _format_season_list(seasons: list[int]) -> str:
    ordered = sorted(seasons)
    spans: list[str] = []
    start = end = ordered[0]
    for season in ordered[1:]:
        if season == end + 1:
            end = season
        else:
            spans.append(f"{start}" if start == end else f"{start}-{end}")
            start = end = season
    spans.append(f"{start}" if start == end else f"{start}-{end}")
    return ",".join(spans)


def _print_market_streams_status(streams_status: MarketStreamsStatus) -> None:
    print()
    kickoff = (
        f"{format_utc_iso(streams_status.nearest_kickoff_utc)} ({streams_status.kickoff_source})"
        if streams_status.nearest_kickoff_utc is not None
        else f"none ({streams_status.kickoff_source})"
    )
    spool_label = "present" if streams_status.spool_exists else "none"
    locks_label = ",".join(streams_status.active_locks) if streams_status.active_locks else "none"
    print(
        f"market streams: spool={spool_label}, nearest_kickoff={kickoff}, "
        f"snapshot_interval={streams_status.snapshot_interval_seconds}s, active_locks={locks_label}"
    )
    print(
        f"  spool backlog: observations={streams_status.uncompacted_observations}, "
        f"blobs={streams_status.uncompacted_blobs} (known={streams_status.total_known_blobs}), "
        f"cycles={streams_status.uncompacted_cycles}, backfill={streams_status.uncompacted_backfill}, "
        f"dlq={streams_status.uncompacted_dlq}, drift={streams_status.uncompacted_drift}"
    )
    if not streams_status.sources:
        return

    source_names = list(streams_status.sources)
    source_width = max(len("stream_source"), *(len(name) for name in source_names)) + 2
    print(
        f"{'stream_source':<{source_width}}{'enabled':<8}{'last_capture':<22}{'compacted_hr':<15}"
        f"{'files':>6}{'obs_q':>7}{'dlq':>6}{'drift':>7}  {'cooldown_until':<21}{'open_cb':>7}  due_jobs"
    )
    for source_name in source_names:
        src = streams_status.sources[source_name]
        enabled_text = "yes" if src.enabled else "no"
        last_cap = format_utc_iso(src.latest_observation_utc) if src.latest_observation_utc is not None else "-"
        comp_hr = src.latest_compacted_hour or "-"
        cooldown = format_utc_iso(src.cooldown_until_utc) if src.cooldown_until_utc is not None else "-"
        due_list = list(src.due_jobs)
        if src.backfill_due:
            due_list.append("backfill")
        due_text = ",".join(due_list) if due_list else "none"
        print(
            f"{src.source_name:<{source_width}}{enabled_text:<8}{last_cap:<22}{comp_hr:<15}"
            f"{src.compacted_observation_files:>6}{src.uncompacted_observations:>7}{src.uncompacted_dlq:>6}"
            f"{src.uncompacted_drift:>7}  {cooldown:<21}{src.open_circuit_breakers:>7}  {due_text}"
        )

    watermark_lines: list[str] = []
    for source_name in source_names:
        src = streams_status.sources[source_name]
        for job_name, wm in sorted(src.job_watermarks.items()):
            last_run = format_utc_iso(wm.last_run_at_utc)
            last_ok = format_utc_iso(wm.last_success_at_utc) if wm.last_success_at_utc is not None else "-"
            watermark_lines.append(
                f"  watermark {source_name}.{job_name}: last_run={last_run} last_success={last_ok} "
                f"completeness={wm.last_completeness_status}"
            )
    for line in watermark_lines:
        print(line)

    notable_breakers = [
        cb
        for cb in streams_status.circuit_breakers
        if cb.state != "closed" or cb.consecutive_failures > 0 or cb.cooldown_until_utc is not None
    ]
    for cb in notable_breakers:
        open_until = format_utc_iso(cb.open_until_utc) if cb.open_until_utc is not None else "-"
        cooldown_until = format_utc_iso(cb.cooldown_until_utc) if cb.cooldown_until_utc is not None else "-"
        error_part = f" last_error={cb.last_error}" if cb.last_error else ""
        print(
            f"  circuit_breaker {cb.source_name}.{cb.endpoint_name}: state={cb.state} "
            f"failures={cb.consecutive_failures} open_until={open_until} cooldown_until={cooldown_until}{error_part}"
        )


def _cmd_status(args: argparse.Namespace) -> None:
    catalog = load_catalog(args.catalog)
    lake = _open_lake()
    lake_status = get_lake_status(catalog, lake)
    print(f"lake: {lake.root_dir.resolve()}")
    dataset_width = (
        max([len("dataset"), *(len(dataset_status.dataset_name) for dataset_status in lake_status.datasets)]) + 2
    )
    print(
        f"{'dataset':<{dataset_width}}{'files':>6}  {'seasons':<10}{'rows':>11}{'set aside':>10}  "
        f"{'upstream updated':<21}published"
    )
    for dataset_status in lake_status.datasets:
        published_cell = dataset_status.latest_published_at
        if dataset_status.latest_refreshed_at and dataset_status.latest_refreshed_at >= published_cell:
            published_cell = f"{published_cell} (refreshed {dataset_status.latest_refreshed_at})"
        print(
            f"{dataset_status.dataset_name:<{dataset_width}}{dataset_status.file_count:>6}  "
            f"{dataset_status.season_span:<10}{dataset_status.row_count:>11,}"
            f"{dataset_status.set_aside_row_count:>10,}  "
            f"{dataset_status.latest_upstream_updated_at:<21}{published_cell}"
        )
    if any(dataset_status.season_span.endswith("*") for dataset_status in lake_status.datasets):
        print("* not every season in the range is published")
    last_run = lake_status.last_run
    if last_run is None:
        print("no runs recorded yet")
    else:
        scope_parts: list[str] = []
        if run_datasets := last_run.get("datasets"):
            scope_parts.append(f"datasets={','.join(run_datasets)}")
        if run_seasons := last_run.get("seasons"):
            scope_parts.append(f"seasons={_format_season_list(run_seasons)}")
        scope_suffix = f" ({'; '.join(scope_parts)})" if scope_parts else ""
        print(
            f"last run {last_run['run_id']}: {last_run['status']} at {last_run['finished_at']}{scope_suffix}, "
            f"fetched {last_run['fetched']}, published {last_run['published']}, "
            f"refreshed {last_run['refreshed']}, skipped {last_run['skipped']}"
        )
        for note in last_run.get("notes") or ():
            print(f"  note: {note}")
        for error_message in last_run["errors"]:
            print(f"  ERROR {error_message}")
    try:
        core_state = lake.load_core_state()
    except ValueError:
        core_state = None
    core_damage = find_silver_nfl_damage(lake)
    if core_state is not None:
        _print_layer_tables("silver/nfl", "silver/nfl table", CORE_TABLE_NAMES, core_state)
    elif core_damage is not None:
        print()
    if core_damage is not None:
        print(f"silver/nfl needs repair: {core_damage}; run silver build nfl")
    if core_state is not None:
        changed_inputs = list_changed_clean_inputs(lake, core_state)
        if changed_inputs:
            print(
                f"silver/nfl is behind bronze/nflverse/clean: {len(changed_inputs)} clean file(s) changed since "
                f"({format_name_sample(changed_inputs)}); run silver build nfl"
            )
        if not silver_nfl_was_built_by_this_code(core_state):
            print(
                "silver/nfl was built by other silver/nfl code or DraftKings rules than this checkout's; "
                "silver build nfl --dry-run shows what changes"
            )
        _print_layer_quality(
            "silver/nfl",
            "silver build nfl",
            core_state.run_id,
            lake.load_quality_report,
            lake.manifest_dir / "quality_report.json",
        )
    try:
        features_state = lake.load_features_state()
    except ValueError:
        features_state = None
    features_damage = find_features_damage(lake)
    if features_state is not None:
        _print_layer_tables("gold/features", "feature table", FEATURE_TABLE_NAMES, features_state)
    elif features_damage is not None:
        print()
    if features_damage is not None:
        print(f"gold/features needs repair: {features_damage}; run gold build features")
    if features_state is not None:
        changed_core = list_changed_core_inputs(lake, features_state) if core_damage is None else []
        if changed_core:
            print(
                f"gold/features is behind silver/nfl: {len(changed_core)} silver/nfl file(s) changed since "
                f"({format_name_sample(changed_core)}); run gold build features"
            )
        if not features_was_built_by_this_code(features_state):
            what_changes = "" if core_damage is not None else "; gold build features --dry-run shows what changes"
            print(
                f"gold/features was built by other nfl_lake code or DraftKings rules than this checkout's{what_changes}"
            )
        _print_layer_quality(
            "gold/features",
            "gold build features",
            features_state.run_id,
            lake.load_features_quality_report,
            lake.manifest_dir / "features_quality_report.json",
        )
    try:
        projections_state = lake.load_projections_state()
    except ValueError:
        projections_state = None
    projections_damage = find_projections_damage(lake)
    if projections_state is not None:
        _print_layer_tables("gold/projections", "projection table", PROJECTION_TABLE_NAMES, projections_state)
    elif projections_damage is not None:
        print()
    if projections_damage is not None:
        print(f"gold/projections needs repair: {projections_damage}; run gold build projections")
    if projections_state is not None:
        changed_features = list_changed_features_inputs(lake, projections_state) if features_damage is None else []
        if changed_features:
            print(
                f"gold/projections is behind gold/features: {len(changed_features)} feature file(s) changed since "
                f"({format_name_sample(changed_features)}); run gold build projections"
            )
        if not projections_was_built_by_this_code(projections_state):
            what_changes = (
                "" if features_damage is not None else "; gold build projections --dry-run shows what changes"
            )
            print(
                f"gold/projections was built by other nfl_lake code or DraftKings rules than this checkout's"
                f"{what_changes}"
            )
        _print_layer_quality(
            "gold/projections",
            "gold build projections",
            projections_state.run_id,
            lake.load_projections_quality_report,
            lake.manifest_dir / "projections_quality_report.json",
        )

    try:
        markets_silver_state = lake.load_markets_silver_state()
    except ValueError:
        markets_silver_state = None
    markets_silver_damage = find_silver_markets_damage(lake)
    if markets_silver_state is not None:
        _print_layer_tables("silver/markets", "silver/markets table", SILVER_MARKET_TABLE_NAMES, markets_silver_state)
    elif markets_silver_damage is not None:
        print()
    if markets_silver_damage is not None:
        print(f"silver/markets needs repair: {markets_silver_damage}; run silver build markets")
    if markets_silver_state is not None:
        if not silver_markets_was_built_by_this_code(markets_silver_state):
            print(
                "silver/markets was built by other nfl_lake code than this checkout's; "
                "silver build markets --dry-run shows what changes"
            )
        else:
            mkt_reason = silver_markets_needs_rebuild(lake)
            if mkt_reason is not None and markets_silver_damage is None:
                print(f"silver/markets is behind bronze/markets: {mkt_reason}; run silver build markets")
        _print_layer_quality(
            "silver/markets",
            "silver build markets",
            markets_silver_state.run_id,
            lake.load_markets_quality_report,
            lake.manifest_dir / "markets_quality_report.json",
        )

    try:
        market_signals_state = lake.load_market_signals_state()
    except ValueError:
        market_signals_state = None
    market_signals_damage = find_market_signals_damage(lake)
    if market_signals_state is not None:
        _print_layer_tables(
            "gold/market_signals", "market signals table", GOLD_MARKET_SIGNAL_TABLE_NAMES, market_signals_state
        )
    elif market_signals_damage is not None:
        print()
    if market_signals_damage is not None:
        print(f"gold/market_signals needs repair: {market_signals_damage}; run gold build market-signals")
    if market_signals_state is not None:
        if not market_signals_was_built_by_this_code(market_signals_state):
            print(
                "gold/market_signals was built by other nfl_lake code than this checkout's; "
                "gold build market-signals --dry-run shows what changes"
            )
        else:
            sig_reason = market_signals_needs_rebuild(lake)
            if sig_reason is not None and market_signals_damage is None:
                print(f"gold/market_signals is behind silver/markets: {sig_reason}; run gold build market-signals")
        _print_layer_quality(
            "gold/market_signals",
            "gold build market-signals",
            market_signals_state.run_id,
            lake.load_market_signals_quality_report,
            lake.manifest_dir / "market_signals_quality_report.json",
        )

    streams_status = get_market_streams_status(lake, streams_catalog_path=args.streams_catalog)
    _print_market_streams_status(streams_status)


def _print_layer_tables(
    layer: str,
    table_label: str,
    table_names: Sequence[str],
    state: CoreState | FeaturesState | ProjectionsState | MarketsSilverState | MarketSignalsState,
) -> None:
    width = max(len(table_label), *(len(name) for name in table_names)) + 2
    print()
    print(f"{table_label:<{width}}{'files':>6}{'rows':>12}")
    for table_name in table_names:
        table_record = state.tables.get(table_name)
        if table_record is None:
            print(f"{table_name:<{width}}{0:>6}{0:>12}  (missing)")
        else:
            print(f"{table_name:<{width}}{len(table_record.files):>6}{table_record.rows:>12,}")
    print(f"{layer} built {state.built_at} by {state.run_id}")


def _print_layer_quality(
    layer: str,
    build_command: str,
    run_id: str,
    load_quality_report: Callable[[], QualityReport | None],
    quality_report_path: Path,
) -> None:
    try:
        quality_report = load_quality_report()
    except ValueError as error:
        print(f"{layer} quality: {error}")
        return
    if quality_report is None or quality_report.run_id != run_id:
        print(f"{layer} quality: no quality report for this {layer} build; the next {build_command} writes one")
        return
    warnings = [check for check in quality_report.checks if check.failure_count]
    print(
        f"quality of the published {layer} build: {len(quality_report.checks)} checks, "
        f"{len(warnings)} warning(s); see {quality_report_path}"
    )
    for check in warnings:
        print(f"  WARN {check.name} ({check.failure_count} failing): {check.description}")


def _print_build_summary(summary: BuildSummary, layer: str, table_label: str) -> None:
    print(f"{summary.run_id}: ok" if summary.published else f"{summary.run_id}: ok (dry run, nothing published)")
    width = max([len(table_label), *(len(name) for name in summary.row_counts_by_table)]) + 2
    for table_name, row_count in summary.row_counts_by_table.items():
        print(f"  {layer}/{table_name:<{width}}{row_count:>11,} rows")
    print(f"  checks: {len(summary.report.outcomes)} run, 0 errors, {len(summary.report.warnings)} warning(s)")
    for warning in summary.report.warnings:
        print(f"  WARN {format_check_outcome(warning)}")
    if summary.changes is None:
        print(f"  no published {table_label}s to compare with")
    else:
        print(f"  against the {table_label}s published before:")
        for table_change in summary.changes:
            print(f"    {format_table_change(table_change)}")


def _print_market_build_summary(
    summary: SilverMarketsBuildSummary | MarketSignalsBuildSummary, layer: str, table_label: str
) -> None:
    print(f"{summary.run_id}: ok" if summary.published else f"{summary.run_id}: ok (dry run, nothing published)")
    width = max([len(table_label), *(len(name) for name in summary.table_rows)]) + 2
    for table_name, row_count in summary.table_rows.items():
        print(f"  {layer}/{table_name:<{width}}{row_count:>11,} rows")
    print(
        f"  checks: {len(summary.check_report.outcomes)} run, 0 errors, {len(summary.check_report.warnings)} warning(s)"
    )
    for warning in summary.check_report.warnings:
        print(f"  WARN {format_check_outcome(warning)}")
    if summary.table_changes:
        print(f"  against the {table_label}s published before:")
        for table_change in summary.table_changes.values():
            print(f"    {format_table_change(table_change)}")


def _cmd_silver_build_nfl(args: argparse.Namespace) -> None:
    lake = _open_lake()
    try:
        summary = build_silver_nfl_tables(lake, dry_run=args.dry_run)
    except CoreBuildDeferred as deferred:
        _report_deferral_or_exit_on_core_damage(lake, deferred, [])
        raise SystemExit(EXIT_DEFERRED) from None
    _print_build_summary(summary, "silver/nfl", "silver/nfl table")


def _cmd_silver_build_markets(args: argparse.Namespace) -> None:
    lake = _open_lake()
    summary = build_silver_markets_tables(lake, dry_run=args.dry_run)
    _print_market_build_summary(summary, "silver/markets", "silver/markets table")


def _cmd_gold_build_features(args: argparse.Namespace) -> None:
    lake = _open_lake()
    summary = build_feature_tables(lake, dry_run=args.dry_run)
    _print_build_summary(summary, "gold/features", "feature table")


def _cmd_gold_build_projections(args: argparse.Namespace) -> None:
    lake = _open_lake()
    summary = build_projection_tables(lake, dry_run=args.dry_run)
    _print_build_summary(summary, "gold/projections", "projection table")


def _cmd_gold_build_market_signals(args: argparse.Namespace) -> None:
    lake = _open_lake()
    summary = build_market_signals_tables(lake, dry_run=args.dry_run)
    _print_market_build_summary(summary, "gold/market_signals", "market signals table")


def _cmd_markets_refresh(args: argparse.Namespace) -> None:
    lake = _open_lake()
    sources = args.sources or ["bovada"]
    if args.dry_run:
        print(f"dry run: would capture snapshot for sources={','.join(sources)} and compact including open UTC hour")
        silver_summary = build_silver_markets_tables(lake, dry_run=True)
        _print_market_build_summary(silver_summary, "silver/markets", "silver/markets table")
        if lake.silver_markets_dir.exists() and (lake.silver_markets_dir / "market_quote.parquet").is_file():
            signals_summary = build_market_signals_tables(lake, dry_run=True)
            _print_market_build_summary(signals_summary, "gold/market_signals", "market signals table")
        else:
            print("dry run: gold/market_signals would build after silver/markets publishes")
        return

    capture_summary = run_capture(
        lake,
        auto=False,
        job="snapshot",
        sources=sources,
        streams_catalog_path=args.streams_catalog,
        watchlist_path=args.watchlist,
    )
    _print_capture_summary(capture_summary)
    if capture_summary.has_errors:
        _exit_with_errors(
            [
                f"markets refresh capture {outcome.source_name}: {outcome.detail or outcome.capture_status}"
                for outcome in capture_summary.outcomes
                if outcome.capture_status == "error" or outcome.error_count > 0
            ]
        )

    compact_summary = run_compact(lake, include_open_hour=True)
    hours = ",".join(compact_summary.compacted_hours) or "-"
    print(
        f"{compact_summary.run_id}: compact ok (hours={hours}, files={len(compact_summary.written_files)}, "
        f"include_open_hour=True)"
    )

    silver_summary = build_silver_markets_tables(lake, dry_run=False)
    _print_market_build_summary(silver_summary, "silver/markets", "silver/markets table")

    signals_summary = build_market_signals_tables(lake, dry_run=False)
    _print_market_build_summary(signals_summary, "gold/market_signals", "market signals table")


def _cmd_sync(args: argparse.Namespace) -> None:
    catalog = load_catalog(args.catalog)
    selected_datasets = catalog.select_datasets(None, exclude_names=args.skip)
    if args.skip is not None and not selected_datasets:
        raise ValueError("--skip leaves no dataset to update")
    lake = _open_lake()
    source = open_source(catalog, lake, dry_run=args.dry_run)
    update_errors: list[str] = []
    update_summary = None
    try:
        update_summary = run_update(
            catalog,
            source,
            lake,
            dataset_names=None if args.skip is None else [dataset.name for dataset in selected_datasets],
            accept_schema_change=args.accept_schema_change,
            dry_run=args.dry_run,
            workers=args.workers,
        )
    except UpdateFailed as error:
        update_summary = error.summary
        if error.published_file_count:
            publish_outcome = (
                f"{error.published_file_count} file(s) were published; run bronze ingest again for the rest"
            )
        else:
            publish_outcome = "nothing was published by bronze ingest; the clean layer is unchanged"
        update_errors = [*error.errors, publish_outcome]
    except SourceError as error:
        update_errors = [str(error)]

    if args.dry_run:
        if update_summary is not None:
            fetched_megabytes = update_summary.bytes_fetched / 1e6
            print(
                f"dry run: {update_summary.target_file_count} files in {update_summary.dataset_count} datasets; "
                f"would fetch {len(update_summary.fetched_file_ids)} ({fetched_megabytes:.1f} MB) "
                f"and publish {len(update_summary.published_file_ids)}"
            )
            for file_id in update_summary.fetched_file_ids:
                print(f"  fetch {file_id}")
            update_errors.extend(update_summary.plan_errors)
        update_would_publish = update_summary is not None and bool(update_summary.published_file_ids)
        rebuild_reason = silver_nfl_needs_rebuild(lake, after_recovery=True)
        core_deferred: CoreBuildDeferred | None = None
        if update_would_publish:
            print(
                "silver/nfl: would rebuild (clean files would change), or wait if a recent game has not reached "
                "every feed"
            )
        elif rebuild_reason is not None:
            try:
                check_clean_readiness(lake)
            except CoreBuildDeferred as deferred:
                core_deferred = deferred
            except CoreBuildFailed as core_error:
                _exit_with_errors(
                    update_errors + core_error.errors + ["nothing was published; the silver/nfl layer is unchanged"]
                )
            if core_deferred is not None:
                print(f"silver/nfl: would wait for recent games to reach every feed ({rebuild_reason})")
                _report_deferral_or_exit_on_core_damage(lake, core_deferred, update_errors, after_recovery=True)
            else:
                print(f"silver/nfl: would rebuild ({rebuild_reason})")
        elif find_silver_nfl_damage(lake) is not None:
            print("silver/nfl: up to date once silver build nfl puts back silver/nfl/ from _silver_nfl_backup/")
        else:
            print("silver/nfl: up to date")
        core_would_rebuild = update_would_publish or (rebuild_reason is not None and core_deferred is None)
        features_damage = find_features_damage(lake)
        features_would_rebuild = False
        if features_damage is not None or lake.load_features_state() is not None:
            feat_reason = features_needs_rebuild(lake, after_recovery=True)
            if feat_reason is not None:
                print(f"gold/features: would rebuild ({feat_reason})")
                features_would_rebuild = True
            elif core_would_rebuild:
                print(
                    "gold/features: would rebuild if the silver/nfl build changes a file of a Silver NFL table "
                    "they are built from"
                )
                features_would_rebuild = True
            elif features_damage is not None:
                print(
                    "gold/features: up to date once gold build features puts back gold/features/ from "
                    "_gold_features_backup/"
                )
            else:
                print("gold/features: up to date")
        projections_damage = find_projections_damage(lake)
        if projections_damage is not None or lake.load_projections_state() is not None:
            proj_reason = projections_needs_rebuild(lake, after_recovery=True)
            if proj_reason is not None:
                print(f"gold/projections: would rebuild ({proj_reason})")
            elif features_would_rebuild:
                print(
                    "gold/projections: would rebuild if the gold/features build changes a feature file they are "
                    "built from"
                )
            elif projections_damage is not None:
                print(
                    "gold/projections: up to date once gold build projections puts back gold/projections/ from "
                    "_gold_projections_backup/"
                )
            else:
                print("gold/projections: up to date")
        _exit_after_sync(update_errors, core_deferred)
        return

    if update_summary is not None:
        _print_update_summary(update_summary, lake, failed=bool(update_errors))
    rebuild_reason = silver_nfl_needs_rebuild(lake)
    core_deferred = None
    if rebuild_reason is not None or (update_summary is not None and update_summary.published_file_ids):
        print(f"silver/nfl: rebuilding ({rebuild_reason or 'clean files changed'})")
        try:
            core_summary = build_silver_nfl_tables(lake)
        except CoreBuildDeferred as deferred:
            _report_deferral_or_exit_on_core_damage(lake, deferred, update_errors)
            core_deferred = deferred
        except CoreBuildFailed as core_error:
            _exit_with_errors(
                update_errors + core_error.errors + ["nothing was published; the silver/nfl layer is unchanged"]
            )
        else:
            _print_build_summary(core_summary, "silver/nfl", "silver/nfl table")
    else:
        print("silver/nfl: up to date")
    if find_features_damage(lake) is not None or lake.load_features_state() is not None:
        feat_reason = features_needs_rebuild(lake)
        if feat_reason is not None:
            print(f"gold/features: rebuilding ({feat_reason})")
            try:
                features_summary = build_feature_tables(lake)
            except FeaturesBuildFailed as feat_error:
                _exit_with_errors(
                    update_errors + feat_error.errors + ["nothing was published; the gold/features layer is unchanged"]
                )
            _print_build_summary(features_summary, "gold/features", "feature table")
        else:
            print("gold/features: up to date")
    if find_projections_damage(lake) is not None or lake.load_projections_state() is not None:
        proj_reason = projections_needs_rebuild(lake)
        if proj_reason is not None:
            print(f"gold/projections: rebuilding ({proj_reason})")
            try:
                projections_summary = build_projection_tables(lake)
            except ProjectionsBuildFailed as proj_error:
                _exit_with_errors(
                    update_errors
                    + proj_error.errors
                    + ["nothing was published; the gold/projections layer is unchanged"]
                )
            _print_build_summary(projections_summary, "gold/projections", "projection table")
        else:
            print("gold/projections: up to date")
    _exit_after_sync(update_errors, core_deferred)


def _cmd_verify(args: argparse.Namespace) -> None:
    catalog = load_catalog(args.catalog)
    lake = _open_lake()
    if args.snapshot is not None:
        snap_verification = lake.verify_snapshot(args.snapshot)
        if snap_verification.errors:
            _exit_with_errors(snap_verification.errors)
        record = snap_verification.record
        target_lake = lake.snapshot_store(args.snapshot)
        errors: list[str] = []
        checked_file_count = 0
        is_legacy_full = target_lake.clean_dir.exists()
        if is_legacy_full:
            if (target_lake.manifest_dir / "ingest_manifest.json").exists() or args.datasets is not None:
                verification = verify_lake(catalog, target_lake, args.datasets, False)
                errors.extend(verification.errors)
                checked_file_count += verification.checked_file_count
            if args.datasets is None and not errors:
                core_checked_count, core_errors = verify_silver_nfl_tables(
                    target_lake, deep=args.deep, snapshot=True, include_clean_cross_checks=True
                )
                checked_file_count += core_checked_count
                errors.extend(core_errors)
                if not errors:
                    feat_checked_count, feat_errors = verify_feature_tables(target_lake, deep=args.deep, snapshot=True)
                    checked_file_count += feat_checked_count
                    errors.extend(feat_errors)
                if not errors:
                    proj_checked_count, proj_errors = verify_projection_tables(
                        target_lake, deep=args.deep, snapshot=True
                    )
                    checked_file_count += proj_checked_count
                    errors.extend(proj_errors)
                if not errors:
                    mkt_checked_count, mkt_errors = verify_silver_markets_tables(
                        target_lake, deep=args.deep, snapshot=True
                    )
                    checked_file_count += mkt_checked_count
                    errors.extend(mkt_errors)
                if not errors:
                    sig_checked_count, sig_errors = verify_market_signals_tables(
                        target_lake, deep=args.deep, snapshot=True
                    )
                    checked_file_count += sig_checked_count
                    errors.extend(sig_errors)
            elif args.datasets is not None and (
                target_lake.silver_nfl_dir.exists()
                or target_lake.gold_features_dir.exists()
                or target_lake.gold_projections_dir.exists()
            ):
                print(
                    "NOTE silver/nfl, gold/features, and gold/projections tables skipped because --datasets was given; "
                    "run `verify` without --datasets to check them",
                    file=sys.stderr,
                )
        else:
            if args.datasets is not None:
                errors.append(
                    f"snapshot {args.snapshot!r} is a lean snapshot and omits bronze/nflverse/clean; "
                    f"run verify --snapshot {args.snapshot} without --datasets"
                )
            else:
                core_state = target_lake.load_core_state()
                if (
                    core_state is not None
                    and record is not None
                    and core_state.clean_inputs != record.bronze_clean_checksums
                ):
                    errors.append(
                        f"snapshot {args.snapshot!r}: manifest/core_state.json clean_inputs do not match "
                        "snapshot.json bronze_clean_checksums"
                    )
                if not errors:
                    core_checked_count, core_errors = verify_silver_nfl_tables(
                        target_lake, deep=args.deep, snapshot=True, include_clean_cross_checks=False
                    )
                    checked_file_count += core_checked_count
                    errors.extend(core_errors)
                if not errors:
                    feat_checked_count, feat_errors = verify_feature_tables(target_lake, deep=args.deep, snapshot=True)
                    checked_file_count += feat_checked_count
                    errors.extend(feat_errors)
                if not errors:
                    proj_checked_count, proj_errors = verify_projection_tables(
                        target_lake, deep=args.deep, snapshot=True
                    )
                    checked_file_count += proj_checked_count
                    errors.extend(proj_errors)
                if not errors:
                    mkt_checked_count, mkt_errors = verify_silver_markets_tables(
                        target_lake, deep=args.deep, snapshot=True
                    )
                    checked_file_count += mkt_checked_count
                    errors.extend(mkt_errors)
                if not errors:
                    sig_checked_count, sig_errors = verify_market_signals_tables(
                        target_lake, deep=args.deep, snapshot=True
                    )
                    checked_file_count += sig_checked_count
                    errors.extend(sig_errors)
        if errors:
            _exit_with_errors(errors)
        checked_file_count = max(checked_file_count, snap_verification.checked_file_count)
        print(f"verified snapshot {args.snapshot} ({checked_file_count} file(s)): ok")
        return

    verification = verify_lake(catalog, lake, args.datasets, args.deep)
    errors = list(verification.errors)
    checked_file_count = verification.checked_file_count
    if args.datasets is None and not errors:
        core_checked_count, core_errors = verify_silver_nfl_tables(lake, deep=args.deep)
        checked_file_count += core_checked_count
        errors.extend(core_errors)
        if not errors and not args.deep:
            core_damage = find_silver_nfl_damage(lake)
            if core_damage is not None:
                errors.append(f"silver/nfl needs repair: {core_damage}; run silver build nfl")
        if not errors:
            feat_checked_count, feat_errors = verify_feature_tables(lake, deep=args.deep)
            checked_file_count += feat_checked_count
            errors.extend(feat_errors)
        if not errors:
            proj_checked_count, proj_errors = verify_projection_tables(lake, deep=args.deep)
            checked_file_count += proj_checked_count
            errors.extend(proj_errors)
        if not errors:
            mkt_checked_count, mkt_errors = verify_silver_markets_tables(lake, deep=args.deep)
            checked_file_count += mkt_checked_count
            errors.extend(mkt_errors)
        if not errors:
            sig_checked_count, sig_errors = verify_market_signals_tables(lake, deep=args.deep)
            checked_file_count += sig_checked_count
            errors.extend(sig_errors)
    elif args.datasets is not None and (
        lake.silver_nfl_dir.exists() or lake.gold_features_dir.exists() or lake.gold_projections_dir.exists()
    ):
        print(
            "NOTE silver/nfl, gold/features, and gold/projections tables skipped because --datasets was given; "
            "run `verify` without --datasets to check them",
            file=sys.stderr,
        )
    if errors:
        _exit_with_errors(errors)
    print(f"verified {checked_file_count} file(s): ok")


def _print_migration_summary(summary: MigrationSummary) -> None:
    prefix = "dry run: " if summary.dry_run else ""
    if summary.already_migrated:
        print(f"{prefix}{summary.root_dir} is already in medallion layout")
        return
    status_word = "would migrate" if summary.dry_run else "migrated"
    print(f"{prefix}{status_word} {summary.root_dir}")
    for legacy_rel, medallion_rel in summary.moved_directories:
        print(f"  move {legacy_rel}/ -> {medallion_rel}/")
    for created_rel in summary.created_directories:
        print(f"  create {created_rel}/")
    for manifest_name in summary.rewritten_manifests:
        print(f"  rewrite manifest/{manifest_name}")
    for snapshot_id in summary.migrated_snapshots:
        print(f"  migrate snapshot {snapshot_id}")


def _cmd_migrate(args: argparse.Namespace) -> None:
    lake = _open_lake()
    summary = migrate(lake, dry_run=args.dry_run)
    _print_migration_summary(summary)


def _cmd_unlock(args: argparse.Namespace) -> None:
    lake = _open_lake()
    if args.resource is not None:
        lake.lock_takeover_path(args.resource).unlink(missing_ok=True)
        lock_file = lake.lock_path(args.resource)
        try:
            lock_file.unlink()
        except FileNotFoundError:
            print(f"no {args.resource} lock to remove")
        else:
            print(f"removed {lock_file}")
        return

    removed: list[Path] = []
    if lake.locks_dir.is_dir():
        for takeover_path in sorted(lake.locks_dir.glob("*.lock.takeover")):
            takeover_path.unlink(missing_ok=True)
        for lock_file in sorted(lake.locks_dir.glob("*.lock")):
            try:
                lock_file.unlink()
            except FileNotFoundError:
                continue
            removed.append(lock_file)

    legacy_takeover = lake.root_dir / ".lake.lock.takeover"
    legacy_takeover.unlink(missing_ok=True)
    legacy_lock = lake.root_dir / ".lake.lock"
    try:
        legacy_lock.unlink()
    except FileNotFoundError:
        pass
    else:
        removed.append(legacy_lock)

    if not removed:
        print("no lock to remove")
    else:
        for lock_file in removed:
            print(f"removed {lock_file}")


def _cmd_query(args: argparse.Namespace) -> None:
    sql = args.file.read_text(encoding="utf-8") if args.file is not None else args.sql
    lake = _open_lake()
    with connect_lake(lake.root_dir, snapshot=args.snapshot) as connection:
        result = run_read_only_query(connection, sql)
    print(format_query_result(result, args.format))


def _cmd_profile(args: argparse.Namespace) -> None:
    lake = _open_lake()
    with connect_lake(lake.root_dir, snapshot=args.snapshot) as connection:
        profile = profile_table(connection, args.table, args.columns or None)
    print(format_table_profile(profile, args.format))


def _cmd_snapshot_create(args: argparse.Namespace) -> None:
    lake = _open_lake()
    record = lake.create_snapshot(name=args.name, note=args.note)
    print(f"{record.snapshot_id}: ok ({record.file_count} file(s), {record.total_bytes} bytes)")


def _cmd_snapshot_list(_args: argparse.Namespace) -> None:
    lake = _open_lake()
    listing = lake.list_snapshots()
    records = listing.records
    if records:
        id_width = max(len("snapshot_id"), *(len(record.snapshot_id) for record in records)) + 2
        run_width = max(len("core_run_id"), *(len(record.core_run_id or "") for record in records)) + 2
        print(f"{'snapshot_id':<{id_width}}{'created_at':<22}{'files':>6}  {'core_run_id':<{run_width}}note")
        for record in records:
            core_run = record.core_run_id or ""
            note_text = record.note or ""
            print(
                f"{record.snapshot_id:<{id_width}}{record.created_at:<22}{record.file_count:>6}  "
                f"{core_run:<{run_width}}{note_text}"
            )
    elif not listing.unreadable:
        print("no snapshots")
    if listing.unreadable:
        _exit_with_errors(
            [f"snapshots/{name} is not listed: {problem}" for name, problem in sorted(listing.unreadable.items())]
        )


def _cmd_snapshot_verify(args: argparse.Namespace) -> None:
    lake = _open_lake()
    verification = lake.verify_snapshot(args.snapshot_id)
    if verification.errors:
        _exit_with_errors(verification.errors)
    print(f"verified snapshot {verification.snapshot_id} ({verification.checked_file_count} file(s)): ok")


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m nfl_lake",
        description="Unified NFL Medallion Data Lake CLI (Bronze, Silver, Gold, snapshots, queries, and migration).",
        allow_abbrev=False,
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    def add_command(
        target_subparsers: argparse._SubParsersAction,
        name: str,
        handler: Callable[[argparse.Namespace], None],
        help_text: str,
        *,
        uses_catalog: bool = False,
    ) -> argparse.ArgumentParser:
        command_parser = target_subparsers.add_parser(name, help=help_text, allow_abbrev=False)
        command_parser.set_defaults(handler=handler)
        if uses_catalog:
            command_parser.add_argument(
                "--catalog", default="catalog/datasets.yml", help="Path to the dataset catalog."
            )
        return command_parser

    bronze_parser = subparsers.add_parser(
        "bronze",
        help="Ingest batch nflverse/ffopportunity datasets and capture/compact/backfill NFL market streams.",
        allow_abbrev=False,
    )
    bronze_subparsers = bronze_parser.add_subparsers(dest="bronze_command", required=True)

    bronze_ingest_parser = add_command(
        bronze_subparsers,
        "ingest",
        _cmd_bronze_ingest,
        "Fetch what changed upstream, rebuild damaged files, apply clean contracts, and publish each passing dataset.",
        uses_catalog=True,
    )
    bronze_ingest_parser.add_argument(
        "--datasets", type=_parse_dataset_names, help="Comma-separated dataset names. Default: every dataset."
    )
    bronze_ingest_parser.add_argument(
        "--skip",
        type=_parse_dataset_names,
        help="Comma-separated dataset names to leave out, e.g. one that is broken upstream.",
    )
    bronze_ingest_parser.add_argument(
        "--seasons",
        type=parse_season_filter,
        help="Seasons to consider: 2026, 2015-2026 or 2024,2026. Default: all.",
    )
    bronze_ingest_parser.add_argument(
        "--accept-schema-change",
        action="store_true",
        help="Publish files whose columns were removed or changed type.",
    )
    bronze_ingest_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Show what would be fetched and published, and change nothing.",
    )
    bronze_ingest_parser.add_argument("--workers", type=_parse_workers, default=8, help="Parallel downloads (1-16).")

    bronze_capture_parser = add_command(
        bronze_subparsers,
        "capture",
        _cmd_bronze_capture,
        "Capture NFL market streams into the SQLite spool on kickoff-aware cadence or for an explicit job.",
    )
    capture_mode_group = bronze_capture_parser.add_mutually_exclusive_group(required=True)
    capture_mode_group.add_argument(
        "--auto",
        action="store_true",
        help="Evaluate kickoff-aware cadence across sources and run due catalog, snapshot, and depth jobs.",
    )
    capture_mode_group.add_argument(
        "--job",
        choices=("catalog", "snapshot", "depth"),
        help="Explicit capture job to run.",
    )
    bronze_capture_parser.add_argument(
        "--sources",
        type=_parse_source_names,
        help="Comma-separated stream source names (e.g. bovada,kalshi,polymarket). Default: all enabled sources.",
    )
    bronze_capture_parser.add_argument(
        "--streams-catalog",
        type=Path,
        default=None,
        help="Path to the streams catalog. Default: catalog/streams.yml.",
    )
    bronze_capture_parser.add_argument(
        "--watchlist",
        type=Path,
        default=None,
        help="Path to the watchlist catalog. Default: catalog/watchlist.yml.",
    )

    bronze_compact_parser = add_command(
        bronze_subparsers,
        "compact",
        _cmd_bronze_compact,
        "Atomically compact closed UTC hours from the market spool into Hive-partitioned Zstd Parquet.",
    )
    bronze_compact_parser.add_argument(
        "--include-open-hour",
        action="store_true",
        help="Also compact rows and blobs from the current open UTC hour.",
    )

    bronze_backfill_parser = add_command(
        bronze_subparsers,
        "backfill",
        _cmd_bronze_backfill,
        "Run incremental historical backfill for configured NFL market streams.",
    )
    bronze_backfill_parser.add_argument(
        "--sources",
        type=_parse_source_names,
        help="Comma-separated stream source names (e.g. kalshi,polymarket). Default: all enabled sources.",
    )
    bronze_backfill_parser.add_argument(
        "--streams-catalog",
        type=Path,
        default=None,
        help="Path to the streams catalog. Default: catalog/streams.yml.",
    )
    bronze_backfill_parser.add_argument(
        "--watchlist",
        type=Path,
        default=None,
        help="Path to the watchlist catalog. Default: catalog/watchlist.yml.",
    )

    silver_parser = subparsers.add_parser(
        "silver",
        help="Build normalized Silver tables.",
        allow_abbrev=False,
    )
    silver_subparsers = silver_parser.add_subparsers(dest="silver_command", required=True)
    silver_build_parser = silver_subparsers.add_parser(
        "build",
        help="Build a Silver layer domain.",
        allow_abbrev=False,
    )
    silver_build_subparsers = silver_build_parser.add_subparsers(dest="silver_build_target", required=True)
    silver_build_nfl_parser = add_command(
        silver_build_subparsers,
        "nfl",
        _cmd_silver_build_nfl,
        "Build the normalized Silver NFL tables into data/silver/nfl/, publishing only if every check passes.",
    )
    silver_build_nfl_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Build and check the tables, show what would change against the published ones, and publish nothing.",
    )
    silver_build_markets_parser = add_command(
        silver_build_subparsers,
        "markets",
        _cmd_silver_build_markets,
        "Build normalized Silver Market tables into data/silver/markets/ from Bronze markets and Silver NFL.",
    )
    silver_build_markets_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Build and check the market tables, show what would change against the published ones, and publish nothing.",
    )

    gold_parser = subparsers.add_parser(
        "gold",
        help="Build derived Gold feature, projection, and market signal tables.",
        allow_abbrev=False,
    )
    gold_subparsers = gold_parser.add_subparsers(dest="gold_command", required=True)
    gold_build_parser = gold_subparsers.add_parser(
        "build",
        help="Build a Gold layer table set.",
        allow_abbrev=False,
    )
    gold_build_subparsers = gold_build_parser.add_subparsers(dest="gold_build_target", required=True)
    gold_build_features_parser = add_command(
        gold_build_subparsers,
        "features",
        _cmd_gold_build_features,
        "Build the pre-kickoff Classic feature tables into data/gold/features/, publishing only if every check passes.",
    )
    gold_build_features_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Build and check the feature tables, show what would change against the published ones, and publish nothing.",
    )
    gold_build_projections_parser = add_command(
        gold_build_subparsers,
        "projections",
        _cmd_gold_build_projections,
        "Build the walk-forward pre-kickoff Classic projection tables into data/gold/projections/, publishing only if "
        "every check passes.",
    )
    gold_build_projections_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Build and check the projection tables, show what would change against the published ones, and publish "
        "nothing.",
    )
    gold_build_signals_parser = add_command(
        gold_build_subparsers,
        "market-signals",
        _cmd_gold_build_market_signals,
        "Build pre-kickoff cross-source consensus and steam signals into data/gold/market_signals/.",
    )
    gold_build_signals_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Build and check market signals, show what would change against the published table, and publish nothing.",
    )

    markets_parser = subparsers.add_parser(
        "markets",
        help="Run end-to-end NFL market refresh workflows.",
        allow_abbrev=False,
    )
    markets_subparsers = markets_parser.add_subparsers(dest="markets_command", required=True)
    markets_refresh_parser = add_command(
        markets_subparsers,
        "refresh",
        _cmd_markets_refresh,
        "Capture a fresh market snapshot, compact including the current open UTC hour, and rebuild Silver and Gold markets.",
    )
    markets_refresh_parser.add_argument(
        "--sources",
        type=_parse_source_names,
        default=None,
        help="Comma-separated stream source names to capture before rebuilding. Default: bovada.",
    )
    markets_refresh_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Preview Silver and Gold market rebuilds without capturing, compacting, or publishing.",
    )
    markets_refresh_parser.add_argument(
        "--streams-catalog",
        type=Path,
        default=None,
        help="Path to the streams catalog. Default: catalog/streams.yml.",
    )
    markets_refresh_parser.add_argument(
        "--watchlist",
        type=Path,
        default=None,
        help="Path to the watchlist catalog. Default: catalog/watchlist.yml.",
    )

    sync_parser = add_command(
        subparsers,
        "sync",
        _cmd_sync,
        "Run bronze ingest, then silver build nfl (and gold build features / projections when initialized) when inputs "
        "changed or tables need repair.",
        uses_catalog=True,
    )
    sync_parser.add_argument(
        "--skip",
        type=_parse_dataset_names,
        help="Comma-separated dataset names to leave out, e.g. one that is broken upstream.",
    )
    sync_parser.add_argument(
        "--accept-schema-change",
        action="store_true",
        help="Publish clean files whose columns were removed or changed type.",
    )
    sync_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Show what bronze ingest, silver build nfl, gold build features, and gold build projections would do, and "
        "change nothing.",
    )
    sync_parser.add_argument("--workers", type=_parse_workers, default=8, help="Parallel downloads (1-16).")

    status_parser = add_command(
        subparsers,
        "status",
        _cmd_status,
        "Show batch dataset freshness, Silver/Gold build freshness, and Bronze market stream health.",
        uses_catalog=True,
    )
    status_parser.add_argument(
        "--streams-catalog",
        type=Path,
        default=None,
        help="Path to the streams catalog. Default: catalog/streams.yml.",
    )

    verify_parser = add_command(
        subparsers,
        "verify",
        _cmd_verify,
        "Re-check every published clean file and (when built, unless --datasets is given) Silver NFL and Gold tables.",
        uses_catalog=True,
    )
    verify_parser.add_argument(
        "--datasets",
        type=_parse_dataset_names,
        help="Comma-separated dataset names (skips Silver/Gold checks). Default: every dataset and Silver/Gold.",
    )
    verify_parser.add_argument(
        "--deep",
        action="store_true",
        help="Also re-hash every clean file, set-aside file, raw snapshot, and published Silver/Gold file.",
    )
    verify_parser.add_argument(
        "--snapshot",
        help="Frozen snapshot ID to verify instead of the live lake.",
    )

    query_parser = add_command(
        subparsers,
        "query",
        _cmd_query,
        "Run a read-only SQL SELECT query against the lake's silver, gold, bronze_nflverse, "
        "bronze_nflverse_set_aside, and bronze_markets views.",
    )
    query_source_group = query_parser.add_mutually_exclusive_group(required=True)
    query_source_group.add_argument("sql", nargs="?", help="Inline SQL query to run.")
    query_source_group.add_argument("--file", type=Path, help="Path to a SQL file to run.")
    query_parser.add_argument(
        "--format",
        choices=("table", "csv", "json"),
        default="table",
        help="Output format (table, csv, json). Default: table.",
    )
    query_parser.add_argument(
        "--snapshot",
        help="Frozen snapshot ID to query instead of the live lake.",
    )

    profile_parser = add_command(
        subparsers,
        "profile",
        _cmd_profile,
        "Profile per-season coverage, null rates, numeric summary stats, and distinct counts for a lake table.",
    )
    profile_parser.add_argument("table", help="Table name (e.g. silver.game, bronze_nflverse.pbp, or game).")
    profile_parser.add_argument("columns", nargs="*", help="Columns to profile. Default: all columns.")
    profile_parser.add_argument(
        "--format",
        choices=("table", "csv", "json"),
        default="table",
        help="Output format (table, csv, json). Default: table.",
    )
    profile_parser.add_argument(
        "--snapshot",
        help="Frozen snapshot ID to profile instead of the live lake.",
    )

    snapshot_parser = subparsers.add_parser(
        "snapshot",
        help="Create, list, or verify frozen consumer snapshots.",
        allow_abbrev=False,
    )
    snapshot_subparsers = snapshot_parser.add_subparsers(dest="snapshot_command", required=True)

    snapshot_create_parser = snapshot_subparsers.add_parser(
        "create",
        help="Create an immutable lean snapshot of silver/, gold/, and allowlisted manifests.",
        allow_abbrev=False,
    )
    snapshot_create_parser.set_defaults(handler=_cmd_snapshot_create)
    snapshot_create_parser.add_argument("--name", help="Snapshot identifier. Default: generated UTC timestamp ID.")
    snapshot_create_parser.add_argument("--note", help="Optional note stored in snapshot.json.")

    snapshot_list_parser = snapshot_subparsers.add_parser(
        "list",
        help="List frozen consumer snapshots.",
        allow_abbrev=False,
    )
    snapshot_list_parser.set_defaults(handler=_cmd_snapshot_list)

    snapshot_verify_parser = snapshot_subparsers.add_parser(
        "verify",
        help="Verify a snapshot's manifest and file checksums.",
        allow_abbrev=False,
    )
    snapshot_verify_parser.set_defaults(handler=_cmd_snapshot_verify)
    snapshot_verify_parser.add_argument("snapshot_id", help="Snapshot identifier to verify.")

    migrate_parser = add_command(
        subparsers,
        "migrate",
        _cmd_migrate,
        "Migrate a legacy flat lake directory layout and its snapshots into the Medallion layout.",
    )
    migrate_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Preview planned moves and manifest rewrites without changing anything on disk.",
    )

    unlock_parser = add_command(
        subparsers,
        "unlock",
        _cmd_unlock,
        "Clear a per-resource lock (or all locks) left behind by a killed command. Only use when none is running.",
    )
    unlock_scope_group = unlock_parser.add_mutually_exclusive_group()
    unlock_scope_group.add_argument(
        "--resource",
        help="Lock resource name to clear (e.g. nflverse, bovada, kalshi, polymarket, compact, silver_nfl, "
        "silver_markets, gold_features, gold_projections, gold_market_signals, snapshot, migrate).",
    )
    unlock_scope_group.add_argument(
        "--all",
        action="store_true",
        help="Clear all lock files under _locks/ and any legacy .lake.lock.",
    )
    return parser


def main(argv: list[str] | None = None) -> None:
    args = _build_parser().parse_args(argv)
    _configure_logging()
    with _handle_cli_errors():
        args.handler(args)
