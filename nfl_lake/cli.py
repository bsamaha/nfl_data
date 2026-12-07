"""Command line: `python -m nfl_lake <command>`."""

from __future__ import annotations

import argparse
import json
import logging
import os
import sqlite3
import sys
import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, NoReturn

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
    list_changed_features_extra_inputs,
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
    list_changed_projections_extra_inputs,
    projections_needs_rebuild,
    projections_was_built_by_this_code,
    verify_projection_tables,
)
from .gold.projections.comparison import (
    compare_lake_vs_vendor_projections,
    format_vendor_comparison_report,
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
from .platform.sql import open_utc_duckdb, sql_path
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
from .silver import dfs as silver_dfs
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


def _parse_csv_names(raw_value: str, item_label: str) -> list[str]:
    names = [item.strip() for item in raw_value.split(",") if item.strip()]
    if not names:
        raise argparse.ArgumentTypeError(f"give at least one {item_label} name, or leave the option out")
    return names


def _parse_dataset_names(raw_value: str) -> list[str]:
    """Dataset names from a comma-separated option. An empty string is refused, not read as 'all'."""
    return _parse_csv_names(raw_value, "dataset")


def _parse_source_names(raw_value: str) -> list[str]:
    """Market stream source names from a comma-separated option. An empty string is refused."""
    return _parse_csv_names(raw_value, "source")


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
    except (SilverMarketsBuildFailed, MarketSignalsBuildFailed, silver_dfs.DfsSilverBuildFailed) as error:
        layer = {silver_dfs.DfsSilverBuildFailed: "silver/dfs", SilverMarketsBuildFailed: "silver/markets"}.get(
            type(error), "gold/market_signals"
        )
        _exit_with_errors([str(error), f"nothing was published; the {layer} layer is unchanged"])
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


def _print_dry_run_update(summary) -> None:
    fetched_megabytes = summary.bytes_fetched / 1e6
    print(
        f"dry run: {summary.target_file_count} files in {summary.dataset_count} datasets; "
        f"would fetch {len(summary.fetched_file_ids)} ({fetched_megabytes:.1f} MB) "
        f"and publish {len(summary.published_file_ids)}"
    )
    for file_id in summary.fetched_file_ids:
        print(f"  fetch {file_id}")


def _print_update_summary(summary, lake: LakeStore, *, failed: bool = False) -> None:
    if summary.dry_run:
        if summary.target_file_count or not summary.plan_errors:
            _print_dry_run_update(summary)
        if summary.plan_errors:
            _exit_with_errors(summary.plan_errors)
        return
    fetched_megabytes = summary.bytes_fetched / 1e6
    print(f"{summary.run_id}: {'failed' if failed else 'ok'}")
    print(
        f"  {summary.target_file_count} files in {summary.dataset_count} datasets: "
        f"fetched {len(summary.fetched_file_ids)} ({fetched_megabytes:.1f} MB), "
        f"published {len(summary.published_file_ids)}, refreshed {summary.refreshed_file_count}, "
        f"skipped {summary.skipped_file_count}"
    )
    for attr, label, suffix in (
        ("set_aside_rows_by_file", "rows set aside for a null key", f", see {lake.set_aside_dir}"),
        ("dropped_duplicate_rows_by_file", "exact duplicate rows dropped", ""),
        ("resolved_key_conflicts_by_file", "repeated keys resolved", ""),
    ):
        counts_by_file = getattr(summary, attr)
        if counts_by_file:
            unit = "row(s)" if attr != "set_aside_rows_by_file" else ""
            unit_part = f" {unit}" if unit else ""
            print(f"  {label}: {sum(counts_by_file.values())}{unit_part} in {len(counts_by_file)} file(s){suffix}")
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


def _format_outcome_suffix(cooldown_until_utc, detail: str | None) -> str:
    cooldown_part = f" cooldown_until={format_utc_iso(cooldown_until_utc)}" if cooldown_until_utc is not None else ""
    detail_part = f" detail={detail}" if detail else ""
    return f"{cooldown_part}{detail_part}"


def _print_capture_summary(summary: CaptureRunSummary) -> None:
    kickoff = format_utc_iso(summary.nearest_kickoff_utc) if summary.nearest_kickoff_utc is not None else "none"
    print(
        f"{summary.run_id}: mode={summary.capture_mode} interval={summary.snapshot_interval_seconds}s "
        f"nearest_kickoff={kickoff} ({summary.kickoff_source})"
    )
    for outcome in summary.outcomes:
        jobs = ",".join(outcome.job_names) or "-"
        suffix = _format_outcome_suffix(outcome.cooldown_until_utc, outcome.detail)
        print(
            f"  {outcome.source_name}: status={outcome.capture_status} jobs={jobs} "
            f"completeness={outcome.completeness_status} req={outcome.request_count} ok={outcome.ok_count} "
            f"304={outcome.not_modified_count} err={outcome.error_count} wire_bytes={outcome.total_wire_bytes} "
            f"items={outcome.item_count} drift={outcome.drift_count}{suffix}"
        )


def _exit_on_stream_errors(has_errors: bool, outcomes: Sequence[Any], status_attr: str, prefix: str) -> None:
    if has_errors:
        _exit_with_errors(
            [
                f"{prefix} {outcome.source_name}: {outcome.detail or getattr(outcome, status_attr)}"
                for outcome in outcomes
                if getattr(outcome, status_attr) == "error" or outcome.error_count > 0
            ]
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
    _exit_on_stream_errors(summary.has_errors, summary.outcomes, "capture_status", "bronze capture")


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
        suffix = _format_outcome_suffix(outcome.cooldown_until_utc, outcome.detail)
        print(
            f"  {outcome.source_name}: status={outcome.backfill_status} completeness={outcome.completeness_status} "
            f"req={outcome.request_count} ok={outcome.ok_count} err={outcome.error_count} "
            f"wire_bytes={outcome.total_wire_bytes} rows={outcome.written_backfill_rows} "
            f"items={outcome.item_count}{suffix}"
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
    _exit_on_stream_errors(summary.has_errors, summary.outcomes, "backfill_status", "bronze backfill")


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
    core_damage = _print_layer_status(
        lake,
        layer="silver/nfl",
        table_label="silver/nfl table",
        table_names=CORE_TABLE_NAMES,
        build_command="silver build nfl",
        load_state=lake.load_core_state,
        find_damage=find_silver_nfl_damage,
        was_built_by_this_code=silver_nfl_was_built_by_this_code,
        load_quality_report=lake.load_quality_report,
        quality_report_filename="quality_report.json",
        upstream_layer="bronze/nflverse/clean",
        upstream_file_label="clean",
        list_changed_inputs=list_changed_clean_inputs,
        code_mismatch_subject="silver/nfl code or DraftKings rules",
    )
    features_damage = _print_layer_status(
        lake,
        layer="gold/features",
        table_label="feature table",
        table_names=FEATURE_TABLE_NAMES,
        build_command="gold build features",
        load_state=lake.load_features_state,
        find_damage=find_features_damage,
        was_built_by_this_code=features_was_built_by_this_code,
        load_quality_report=lake.load_features_quality_report,
        quality_report_filename="features_quality_report.json",
        upstream_layer="silver/nfl",
        upstream_file_label="silver/nfl",
        list_changed_inputs=lambda lake_store, state: [
            *list_changed_core_inputs(lake_store, state),
            *list_changed_features_extra_inputs(lake_store),
        ],
        upstream_damage=core_damage,
        code_mismatch_subject="nfl_lake code or DraftKings rules",
    )
    _print_layer_status(
        lake,
        layer="gold/projections",
        table_label="projection table",
        table_names=PROJECTION_TABLE_NAMES,
        build_command="gold build projections",
        load_state=lake.load_projections_state,
        find_damage=find_projections_damage,
        was_built_by_this_code=projections_was_built_by_this_code,
        load_quality_report=lake.load_projections_quality_report,
        quality_report_filename="projections_quality_report.json",
        upstream_layer="gold/features",
        upstream_file_label="feature",
        list_changed_inputs=lambda lake_store, state: [
            *list_changed_features_inputs(lake_store, state),
            *list_changed_projections_extra_inputs(lake_store),
        ],
        upstream_damage=features_damage,
        code_mismatch_subject="nfl_lake code or DraftKings rules",
    )
    _warn_unplayed_projections_without_injuries(lake)
    _print_layer_status(
        lake,
        layer="silver/markets",
        table_label="silver/markets table",
        table_names=SILVER_MARKET_TABLE_NAMES,
        build_command="silver build markets",
        load_state=lake.load_markets_silver_state,
        find_damage=find_silver_markets_damage,
        was_built_by_this_code=silver_markets_was_built_by_this_code,
        load_quality_report=lake.load_markets_quality_report,
        quality_report_filename="markets_quality_report.json",
        upstream_layer="bronze/markets",
        needs_rebuild=silver_markets_needs_rebuild,
    )
    _print_layer_status(
        lake,
        layer="silver/dfs",
        table_label="silver/dfs table",
        table_names=silver_dfs.SILVER_DFS_TABLE_NAMES,
        build_command="silver build dfs",
        load_state=lambda: silver_dfs.load_dfs_silver_state(lake),
        find_damage=silver_dfs.find_silver_dfs_damage,
        was_built_by_this_code=silver_dfs.silver_dfs_was_built_by_this_code,
        load_quality_report=lambda: silver_dfs.load_dfs_quality_report(lake),
        quality_report_filename="dfs_quality_report.json",
        upstream_layer="bronze/stat_api",
        needs_rebuild=silver_dfs.silver_dfs_needs_rebuild,
    )
    _print_layer_status(
        lake,
        layer="gold/market_signals",
        table_label="market signals table",
        table_names=GOLD_MARKET_SIGNAL_TABLE_NAMES,
        build_command="gold build market-signals",
        load_state=lake.load_market_signals_state,
        find_damage=find_market_signals_damage,
        was_built_by_this_code=market_signals_was_built_by_this_code,
        load_quality_report=lake.load_market_signals_quality_report,
        quality_report_filename="market_signals_quality_report.json",
        upstream_layer="silver/markets",
        needs_rebuild=market_signals_needs_rebuild,
    )

    streams_status = get_market_streams_status(lake, streams_catalog_path=args.streams_catalog)
    _print_market_streams_status(streams_status)
    _print_scheduled_jobs_status(lake, streams_status.nearest_kickoff_utc)


def _parse_utc_timestamp(raw_value: object) -> datetime | None:
    if not isinstance(raw_value, str) or not raw_value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(raw_value.strip())
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _format_job_age(delta: timedelta) -> str:
    total_seconds = int(delta.total_seconds())
    if total_seconds < 0:
        return "0s" if total_seconds >= -5 else "future"
    if total_seconds < 60:
        return f"{total_seconds}s"
    if total_seconds < 3600:
        return f"{total_seconds // 60}m"
    if total_seconds < 86400:
        hours, minutes = divmod(total_seconds // 60, 60)
        return f"{hours}h{minutes:02d}m"
    days, rem_hours = divmod(total_seconds // 3600, 24)
    return f"{days}d{rem_hours}h"


def _entry_last_success_utc(entry: dict[str, Any]) -> datetime | None:
    last_success = _parse_utc_timestamp(entry.get("last_success_at_utc"))
    if last_success is not None:
        return last_success
    if entry.get("succeeded") is True or entry.get("exit_code") == 0:
        return _parse_utc_timestamp(entry.get("finished_at_utc"))
    return None


def _print_scheduled_jobs_status(
    lake: LakeStore,
    nearest_kickoff_utc: datetime | None,
    *,
    now_utc: datetime | None = None,
) -> None:
    status_path = lake.root_dir / "_logs" / "job_status.json"
    print()
    if not status_path.is_file():
        print("scheduled jobs: none recorded")
        return
    try:
        entries = json.loads(status_path.read_text(encoding="utf-8-sig"))
    except (OSError, ValueError) as error:
        print(f"scheduled jobs: unreadable {status_path} ({error})")
        return
    if not isinstance(entries, dict):
        print(f"scheduled jobs: unreadable {status_path} (expected JSON object)")
        return
    if not entries:
        print("scheduled jobs: none recorded")
        return

    now = now_utc.astimezone(UTC) if now_utc is not None else utc_now()
    job_names = sorted(str(name) for name in entries)
    job_width = max(len("scheduled_job"), *(len(name) for name in job_names)) + 2
    print("scheduled jobs:")
    print(f"{'scheduled_job':<{job_width}}{'last_run_utc':<22}{'exit':>6}  age")
    for job_name in job_names:
        raw_entry = entries[job_name]
        if not isinstance(raw_entry, dict):
            print(f"{job_name:<{job_width}}{'-':<22}{'-':>6}  invalid")
            continue
        last_run_raw = raw_entry.get("finished_at_utc") or raw_entry.get("started_at_utc")
        last_run_dt = _parse_utc_timestamp(last_run_raw)
        last_run_text = (
            format_utc_iso(last_run_dt) if last_run_dt is not None else (str(last_run_raw) if last_run_raw else "-")
        )
        exit_code = raw_entry.get("exit_code")
        exit_text = str(exit_code) if exit_code is not None else "-"
        age_text = _format_job_age(now - last_run_dt) if last_run_dt is not None else "-"
        print(f"{job_name:<{job_width}}{last_run_text:<22}{exit_text:>6}  {age_text}")

    daily_name = "NFLData_DailyBackfillAndSync"
    daily_entry = entries.get(daily_name)
    daily_success = _entry_last_success_utc(daily_entry) if isinstance(daily_entry, dict) else None
    if daily_success is None or (now - daily_success) > timedelta(hours=26):
        age_detail = f" (last success {_format_job_age(now - daily_success)} ago)" if daily_success is not None else ""
        print(f"  WARN {daily_name} heartbeat stale: no success within 26h{age_detail}")

    in_game_window = (
        nearest_kickoff_utc is not None
        and (nearest_kickoff_utc - now) <= timedelta(minutes=90)
        and (now - nearest_kickoff_utc) <= timedelta(hours=4)
    )
    if in_game_window:
        capture_name = "NFLData_BronzeCapture"
        capture_entry = entries.get(capture_name)
        capture_success = _entry_last_success_utc(capture_entry) if isinstance(capture_entry, dict) else None
        if capture_success is None or (now - capture_success) > timedelta(minutes=30):
            age_detail = (
                f" (last success {_format_job_age(now - capture_success)} ago)" if capture_success is not None else ""
            )
            print(f"  WARN {capture_name} heartbeat stale during active game window: no success within 30m{age_detail}")

    for job_name in job_names:
        raw_entry = entries[job_name]
        if isinstance(raw_entry, dict):
            exit_code = raw_entry.get("exit_code")
            if exit_code not in (None, 0) and raw_entry.get("succeeded") is not True:
                print(f"  WARN {job_name} last run exited with code {exit_code}")


type _LayerState = (
    CoreState | FeaturesState | ProjectionsState | MarketsSilverState | MarketSignalsState | silver_dfs.DfsSilverState
)


def _print_layer_status[T: _LayerState](
    lake: LakeStore,
    *,
    layer: str,
    table_label: str,
    table_names: Sequence[str],
    build_command: str,
    load_state: Callable[[], T | None],
    find_damage: Callable[[LakeStore], str | None],
    was_built_by_this_code: Callable[[T], bool],
    load_quality_report: Callable[[], QualityReport | None],
    quality_report_filename: str,
    upstream_layer: str,
    upstream_file_label: str = "",
    list_changed_inputs: Callable[[LakeStore, T], list[str]] | None = None,
    needs_rebuild: Callable[[LakeStore], str | None] | None = None,
    upstream_damage: str | None = None,
    code_mismatch_subject: str = "nfl_lake code",
) -> str | None:
    try:
        state = load_state()
    except ValueError:
        state = None
    damage = find_damage(lake)
    if state is not None:
        _print_layer_tables(layer, table_label, table_names, state)
    elif damage is not None:
        print()
    if damage is not None:
        print(f"{layer} needs repair: {damage}; run {build_command}")
    if state is not None:
        if list_changed_inputs is not None:
            changed = list_changed_inputs(lake, state) if upstream_damage is None else []
            if changed:
                print(
                    f"{layer} is behind {upstream_layer}: {len(changed)} {upstream_file_label} file(s) changed since "
                    f"({format_name_sample(changed)}); run {build_command}"
                )
        if not was_built_by_this_code(state):
            what_changes = "" if upstream_damage is not None else f"; {build_command} --dry-run shows what changes"
            print(f"{layer} was built by other {code_mismatch_subject} than this checkout's{what_changes}")
        elif needs_rebuild is not None and damage is None:
            reason = needs_rebuild(lake)
            if reason is not None:
                print(f"{layer} is behind {upstream_layer}: {reason}; run {build_command}")
        _print_layer_quality(
            layer,
            build_command,
            state.run_id,
            load_quality_report,
            lake.manifest_dir / quality_report_filename,
        )
    return damage


def _warn_unplayed_projections_without_injuries(lake: LakeStore) -> None:
    proj_path = lake.gold_projections_dir / "player_game_projections.parquet"
    feat_path = lake.gold_features_dir / "player_game_features.parquet"
    if not proj_path.is_file() or not feat_path.is_file():
        return
    connection = open_utc_duckdb()
    try:
        row = connection.sql(
            f"""
            SELECT count(*), count_if(p.report_status IS NOT NULL)
            FROM read_parquet('{sql_path(proj_path)}') p
            JOIN read_parquet('{sql_path(feat_path)}') f USING (game_id, gsis_id)
            WHERE NOT f.is_played
            """
        ).fetchall()[0]
    except duckdb.Error:
        return
    finally:
        connection.close()
    unplayed_rows, with_status = int(row[0]), int(row[1])
    if unplayed_rows > 0 and with_status == 0:
        print(
            f"  WARNING: gold/projections has {unplayed_rows} unplayed rows with 0 injury designations (report_status)"
        )


def _print_layer_tables(layer: str, table_label: str, table_names: Sequence[str], state: _LayerState) -> None:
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


def _print_build_summary(
    summary: BuildSummary | SilverMarketsBuildSummary | MarketSignalsBuildSummary | silver_dfs.DfsSilverBuildSummary,
    layer: str,
    table_label: str,
) -> None:
    print(f"{summary.run_id}: ok" if summary.published else f"{summary.run_id}: ok (dry run, nothing published)")
    is_nfl_build = isinstance(summary, BuildSummary)
    row_counts = summary.row_counts_by_table if is_nfl_build else summary.table_rows
    report = summary.report if is_nfl_build else summary.check_report
    width = max([len(table_label), *(len(name) for name in row_counts)]) + 2
    for table_name, row_count in row_counts.items():
        print(f"  {layer}/{table_name:<{width}}{row_count:>11,} rows")
    print(f"  checks: {len(report.outcomes)} run, 0 errors, {len(report.warnings)} warning(s)")
    for warning in report.warnings:
        print(f"  WARN {format_check_outcome(warning)}")
    if is_nfl_build:
        if summary.changes is None:
            print(f"  no published {table_label}s to compare with")
        else:
            print(f"  against the {table_label}s published before:")
            for table_change in summary.changes:
                print(f"    {format_table_change(table_change)}")
    elif summary.table_changes:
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
    _print_build_summary(
        build_silver_markets_tables(_open_lake(), dry_run=args.dry_run), "silver/markets", "silver/markets table"
    )


def _cmd_silver_build_dfs(args: argparse.Namespace) -> None:
    _print_build_summary(
        silver_dfs.build_silver_dfs_tables(_open_lake(), dry_run=args.dry_run), "silver/dfs", "silver/dfs table"
    )


def _cmd_gold_build_features(args: argparse.Namespace) -> None:
    _print_build_summary(build_feature_tables(_open_lake(), dry_run=args.dry_run), "gold/features", "feature table")


def _cmd_gold_build_projections(args: argparse.Namespace) -> None:
    _print_build_summary(
        build_projection_tables(_open_lake(), dry_run=args.dry_run), "gold/projections", "projection table"
    )


def _cmd_gold_build_market_signals(args: argparse.Namespace) -> None:
    _print_build_summary(
        build_market_signals_tables(_open_lake(), dry_run=args.dry_run), "gold/market_signals", "market signals table"
    )


def _cmd_gold_compare_vendor(args: argparse.Namespace) -> None:
    from dataclasses import asdict

    report = compare_lake_vs_vendor_projections(
        _open_lake(),
        vendor_path=args.vendor_path,
        slates_path=args.slates_path,
        main_slate_only=not args.all_slates,
        use_final_pre_kickoff=args.final_pre_kickoff,
    )
    if args.json:
        print(json.dumps(asdict(report), indent=2))
    else:
        print(format_vendor_comparison_report(report))


def _cmd_markets_refresh(args: argparse.Namespace) -> None:
    lake = _open_lake()
    sources = args.sources or ["bovada"]
    if args.dry_run:
        print(f"dry run: would capture snapshot for sources={','.join(sources)} and compact including open UTC hour")
    else:
        capture_summary = run_capture(
            lake,
            auto=False,
            job="snapshot",
            sources=sources,
            streams_catalog_path=args.streams_catalog,
            watchlist_path=args.watchlist,
        )
        _print_capture_summary(capture_summary)
        _exit_on_stream_errors(
            capture_summary.has_errors, capture_summary.outcomes, "capture_status", "markets refresh capture"
        )
        skipped = [
            f"markets refresh capture {outcome.source_name}: skipped ({outcome.capture_status}: "
            f"{outcome.detail or outcome.capture_status})"
            for outcome in capture_summary.outcomes
            if outcome.capture_status in {"cooldown", "locked", "disabled", "not_due"}
        ]
        if skipped:
            _exit_with_errors(skipped)
        compact_summary = run_compact(lake, include_open_hour=True)
        hours = ",".join(compact_summary.compacted_hours) or "-"
        print(
            f"{compact_summary.run_id}: compact ok (hours={hours}, files={len(compact_summary.written_files)}, "
            f"include_open_hour=True)"
        )
    _print_build_summary(
        build_silver_markets_tables(lake, dry_run=args.dry_run), "silver/markets", "silver/markets table"
    )
    if args.dry_run and not (lake.silver_markets_dir / "market_quote.parquet").is_file():
        print("dry run: gold/market_signals would build after silver/markets publishes")
        return
    _print_build_summary(
        build_market_signals_tables(lake, dry_run=args.dry_run), "gold/market_signals", "market signals table"
    )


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

    gold_sync_layers = (
        (
            "gold/features",
            "gold build features",
            "feature",
            find_features_damage,
            lake.load_features_state,
            features_needs_rebuild,
            build_feature_tables,
            FeaturesBuildFailed,
            "_gold_features_backup/",
            "gold/features: would rebuild if the silver/nfl build changes a file of a Silver NFL table they are built from",
        ),
        (
            "gold/projections",
            "gold build projections",
            "projection",
            find_projections_damage,
            lake.load_projections_state,
            projections_needs_rebuild,
            build_projection_tables,
            ProjectionsBuildFailed,
            "_gold_projections_backup/",
            "gold/projections: would rebuild if the gold/features build changes a feature file they are built from",
        ),
    )

    if args.dry_run:
        if update_summary is not None:
            _print_dry_run_update(update_summary)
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

        upstream_would_rebuild = update_would_publish or (rebuild_reason is not None and core_deferred is None)
        for (
            layer,
            build_cmd,
            _label,
            find_dmg,
            load_st,
            needs_reb,
            _build_fn,
            _err_cls,
            backup_name,
            upstream_msg,
        ) in gold_sync_layers:
            damage = find_dmg(lake)
            layer_would_rebuild = False
            if damage is not None or load_st() is not None:
                reason = needs_reb(lake, after_recovery=True)
                if reason is not None:
                    print(f"{layer}: would rebuild ({reason})")
                    layer_would_rebuild = True
                elif upstream_would_rebuild:
                    print(upstream_msg)
                    layer_would_rebuild = True
                elif damage is not None:
                    print(f"{layer}: up to date once {build_cmd} puts back {layer}/ from {backup_name}")
                else:
                    print(f"{layer}: up to date")
            upstream_would_rebuild = layer_would_rebuild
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

    for layer, _build_cmd, table_label, find_dmg, load_st, needs_reb, build_fn, err_cls, _, _ in gold_sync_layers:
        if find_dmg(lake) is not None or load_st() is not None:
            reason = needs_reb(lake)
            if reason is not None:
                print(f"{layer}: rebuilding ({reason})")
                try:
                    layer_summary = build_fn(lake)
                except err_cls as layer_error:
                    _exit_with_errors(
                        update_errors + layer_error.errors + [f"nothing was published; the {layer} layer is unchanged"]
                    )
                _print_build_summary(layer_summary, layer, f"{table_label} table")
            else:
                print(f"{layer}: up to date")
    _exit_after_sync(update_errors, core_deferred)


def _verify_derived_layers(
    lake: LakeStore,
    *,
    deep: bool,
    snapshot: bool,
    include_clean_cross_checks: bool = True,
) -> tuple[int, list[str]]:
    checked_file_count = 0
    errors: list[str] = []
    verifiers: tuple[Callable[[], tuple[int, list[str]]], ...] = (
        lambda: verify_silver_nfl_tables(
            lake, deep=deep, snapshot=snapshot, include_clean_cross_checks=include_clean_cross_checks
        ),
        lambda: verify_feature_tables(lake, deep=deep, snapshot=snapshot),
        lambda: verify_projection_tables(lake, deep=deep, snapshot=snapshot),
        lambda: verify_silver_markets_tables(lake, deep=deep, snapshot=snapshot),
        lambda: silver_dfs.verify_silver_dfs_tables(lake, deep=deep, snapshot=snapshot),
        lambda: verify_market_signals_tables(lake, deep=deep, snapshot=snapshot),
    )
    for index, verifier in enumerate(verifiers):
        layer_checked, layer_errors = verifier()
        checked_file_count += layer_checked
        errors.extend(layer_errors)
        if not errors and index == 0 and not snapshot and not deep:
            core_damage = find_silver_nfl_damage(lake)
            if core_damage is not None:
                errors.append(f"silver/nfl needs repair: {core_damage}; run silver build nfl")
        if errors:
            break
    return checked_file_count, errors


def _note_derived_layers_skipped(lake: LakeStore) -> None:
    if lake.silver_nfl_dir.exists() or lake.gold_features_dir.exists() or lake.gold_projections_dir.exists():
        print(
            "NOTE silver/nfl, gold/features, and gold/projections tables skipped because --datasets was given; "
            "run `verify` without --datasets to check them",
            file=sys.stderr,
        )


def _cmd_verify(args: argparse.Namespace) -> None:
    catalog = load_catalog(args.catalog)
    lake = _open_lake()

    def _run_full_verify(
        target: LakeStore, *, check_clean: bool, deep_clean: bool, snapshot: bool, cross_checks: bool
    ) -> tuple[int, list[str]]:
        checked = 0
        errs: list[str] = []
        if check_clean:
            verification = verify_lake(catalog, target, args.datasets, deep_clean)
            errs.extend(verification.errors)
            checked += verification.checked_file_count
        if args.datasets is None and not errs:
            derived_checked, derived_errors = _verify_derived_layers(
                target, deep=args.deep, snapshot=snapshot, include_clean_cross_checks=cross_checks
            )
            checked += derived_checked
            errs.extend(derived_errors)
        elif args.datasets is not None:
            _note_derived_layers_skipped(target)
        return checked, errs

    if args.snapshot is not None:
        snap_verification = lake.verify_snapshot(args.snapshot)
        if snap_verification.errors:
            _exit_with_errors(snap_verification.errors)
        record = snap_verification.record
        target_lake = lake.snapshot_store(args.snapshot)
        if target_lake.clean_dir.exists():
            has_clean = (target_lake.manifest_dir / "ingest_manifest.json").exists() or args.datasets is not None
            checked_file_count, errors = _run_full_verify(
                target_lake, check_clean=has_clean, deep_clean=False, snapshot=True, cross_checks=True
            )
        elif args.datasets is not None:
            checked_file_count = 0
            errors = [
                (
                    f"snapshot {args.snapshot!r} is a lean snapshot and omits bronze/nflverse/clean; "
                    f"run verify --snapshot {args.snapshot} without --datasets"
                )
            ]
        else:
            core_state = target_lake.load_core_state()
            if (
                core_state is not None
                and record is not None
                and core_state.clean_inputs != record.bronze_clean_checksums
            ):
                checked_file_count = 0
                errors = [
                    (
                        f"snapshot {args.snapshot!r}: manifest/core_state.json clean_inputs do not match "
                        "snapshot.json bronze_clean_checksums"
                    )
                ]
            else:
                checked_file_count, errors = _run_full_verify(
                    target_lake, check_clean=False, deep_clean=False, snapshot=True, cross_checks=False
                )
        if errors:
            _exit_with_errors(errors)
        checked_file_count = max(checked_file_count, snap_verification.checked_file_count)
        print(f"verified snapshot {args.snapshot} ({checked_file_count} file(s)): ok")
        return

    checked_file_count, errors = _run_full_verify(
        lake, check_clean=True, deep_clean=args.deep, snapshot=False, cross_checks=True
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

    def add_group(target, name: str, dest: str, help_text: str):
        group_parser = target.add_parser(name, help=help_text, allow_abbrev=False)
        return group_parser.add_subparsers(dest=dest, required=True)

    def add_command(
        target,
        name: str,
        handler: Callable[[argparse.Namespace], None],
        help_text: str,
        *,
        uses_catalog: bool = False,
        dry_run_help: str | None = None,
        stream_catalog: bool = False,
    ) -> argparse.ArgumentParser:
        cmd = target.add_parser(name, help=help_text, allow_abbrev=False)
        cmd.set_defaults(handler=handler)
        if uses_catalog:
            cmd.add_argument("--catalog", default="catalog/datasets.yml", help="Path to the dataset catalog.")
        if dry_run_help is not None:
            cmd.add_argument("--dry-run", action="store_true", help=dry_run_help)
        if stream_catalog:
            cmd.add_argument(
                "--streams-catalog",
                type=Path,
                default=None,
                help="Path to the streams catalog. Default: catalog/streams.yml.",
            )
            cmd.add_argument(
                "--watchlist",
                type=Path,
                default=None,
                help="Path to the watchlist catalog. Default: catalog/watchlist.yml.",
            )
        return cmd

    def add_ingest_flags(cmd: argparse.ArgumentParser, *, allow_datasets_and_seasons: bool = False) -> None:
        if allow_datasets_and_seasons:
            cmd.add_argument(
                "--datasets", type=_parse_dataset_names, help="Comma-separated dataset names. Default: every dataset."
            )
        cmd.add_argument(
            "--skip",
            type=_parse_dataset_names,
            help="Comma-separated dataset names to leave out, e.g. one that is broken upstream.",
        )
        if allow_datasets_and_seasons:
            cmd.add_argument(
                "--seasons",
                type=parse_season_filter,
                help="Seasons to consider: 2026, 2015-2026 or 2024,2026. Default: all.",
            )
        cmd.add_argument(
            "--accept-schema-change",
            action="store_true",
            help="Publish files whose columns were removed or changed type."
            if allow_datasets_and_seasons
            else "Publish clean files whose columns were removed or changed type.",
        )
        cmd.add_argument("--workers", type=_parse_workers, default=8, help="Parallel downloads (1-16).")

    def add_sources_arg(cmd: argparse.ArgumentParser, help_text: str) -> None:
        cmd.add_argument("--sources", type=_parse_source_names, default=None, help=help_text)

    def add_query_output_args(cmd: argparse.ArgumentParser, snapshot_help: str) -> None:
        cmd.add_argument(
            "--format",
            choices=("table", "csv", "json"),
            default="table",
            help="Output format (table, csv, json). Default: table.",
        )
        cmd.add_argument("--snapshot", help=snapshot_help)

    bronze_subs = add_group(
        subparsers,
        "bronze",
        "bronze_command",
        "Ingest batch nflverse/ffopportunity datasets and capture/compact/backfill NFL market streams.",
    )
    add_ingest_flags(
        add_command(
            bronze_subs,
            "ingest",
            _cmd_bronze_ingest,
            "Fetch what changed upstream, rebuild damaged files, apply clean contracts, and publish each passing dataset.",
            uses_catalog=True,
            dry_run_help="Show what would be fetched and published, and change nothing.",
        ),
        allow_datasets_and_seasons=True,
    )
    bronze_capture = add_command(
        bronze_subs,
        "capture",
        _cmd_bronze_capture,
        "Capture NFL market streams into the SQLite spool on kickoff-aware cadence or for an explicit job.",
        stream_catalog=True,
    )
    capture_mode_group = bronze_capture.add_mutually_exclusive_group(required=True)
    capture_mode_group.add_argument(
        "--auto",
        action="store_true",
        help="Evaluate kickoff-aware cadence across sources and run due catalog, snapshot, and depth jobs.",
    )
    capture_mode_group.add_argument(
        "--job", choices=("catalog", "snapshot", "depth"), help="Explicit capture job to run."
    )
    add_sources_arg(
        bronze_capture,
        "Comma-separated stream source names (e.g. bovada,kalshi,polymarket). Default: all enabled sources.",
    )
    bronze_compact = add_command(
        bronze_subs,
        "compact",
        _cmd_bronze_compact,
        "Atomically compact closed UTC hours from the market spool into Hive-partitioned Zstd Parquet.",
    )
    bronze_compact.add_argument(
        "--include-open-hour",
        action="store_true",
        help="Also compact rows and blobs from the current open UTC hour.",
    )
    bronze_backfill = add_command(
        bronze_subs,
        "backfill",
        _cmd_bronze_backfill,
        "Run incremental historical backfill for configured NFL market streams.",
        stream_catalog=True,
    )
    add_sources_arg(
        bronze_backfill,
        "Comma-separated stream source names (e.g. kalshi,polymarket). Default: all enabled sources.",
    )

    silver_subs = add_group(subparsers, "silver", "silver_command", "Build normalized Silver tables.")
    silver_build_subs = add_group(silver_subs, "build", "silver_build_target", "Build a Silver layer domain.")
    for name, handler, help_text, dry_help in (
        (
            "nfl",
            _cmd_silver_build_nfl,
            "Build the normalized Silver NFL tables into data/silver/nfl/, publishing only if every check passes.",
            "Build and check the tables, show what would change against the published ones, and publish nothing.",
        ),
        (
            "markets",
            _cmd_silver_build_markets,
            "Build normalized Silver Market tables into data/silver/markets/ from Bronze markets and Silver NFL.",
            "Build and check the market tables, show what would change against the published ones, and publish nothing.",
        ),
        (
            "dfs",
            _cmd_silver_build_dfs,
            "Build normalized Silver DFS tables into data/silver/dfs/ from Bronze STAT-API and Silver NFL.",
            "Build and check the DFS tables, show what would change against the published ones, and publish nothing.",
        ),
    ):
        add_command(silver_build_subs, name, handler, help_text, dry_run_help=dry_help)

    gold_subs = add_group(
        subparsers, "gold", "gold_command", "Build derived Gold feature, projection, and market signal tables."
    )
    gold_build_subs = add_group(gold_subs, "build", "gold_build_target", "Build a Gold layer table set.")
    for name, handler, help_text, dry_help in (
        (
            "features",
            _cmd_gold_build_features,
            "Build the pre-kickoff Classic feature tables into data/gold/features/, publishing only if every check passes.",
            "Build and check the feature tables, show what would change against the published ones, and publish nothing.",
        ),
        (
            "projections",
            _cmd_gold_build_projections,
            (
                "Build the walk-forward pre-kickoff Classic projection tables into data/gold/projections/, publishing "
                "only if every check passes."
            ),
            "Build and check the projection tables, show what would change against the published ones, and publish nothing.",
        ),
        (
            "market-signals",
            _cmd_gold_build_market_signals,
            "Build pre-kickoff cross-source consensus and steam signals into data/gold/market_signals/.",
            "Build and check market signals, show what would change against the published table, and publish nothing.",
        ),
    ):
        add_command(gold_build_subs, name, handler, help_text, dry_run_help=dry_help)
    compare_vendor = add_command(
        gold_subs,
        "compare-vendor",
        _cmd_gold_compare_vendor,
        "Compare Gold projections head-to-head against archived silver/dfs or external vendor projections.",
    )
    compare_vendor.add_argument("--vendor-path", type=Path, default=None, help="Optional vendor parquet/CSV path.")
    compare_vendor.add_argument("--slates-path", type=Path, default=None, help="Optional slates parquet path.")
    compare_vendor.add_argument(
        "--all-slates", action="store_true", help="Include non-main Classic slates in comparison."
    )
    compare_vendor.add_argument(
        "--final-pre-kickoff",
        action="store_true",
        help="Use final_pre_kickoff_projection instead of at_slate_lock_projection when present.",
    )
    compare_vendor.add_argument("--json", action="store_true", help="Emit JSON output.")

    markets_subs = add_group(subparsers, "markets", "markets_command", "Run end-to-end NFL market refresh workflows.")
    markets_refresh = add_command(
        markets_subs,
        "refresh",
        _cmd_markets_refresh,
        "Capture a fresh market snapshot, compact including the current open UTC hour, and rebuild Silver and Gold markets.",
        dry_run_help="Preview Silver and Gold market rebuilds without capturing, compacting, or publishing.",
        stream_catalog=True,
    )
    add_sources_arg(
        markets_refresh, "Comma-separated stream source names to capture before rebuilding. Default: bovada."
    )

    add_ingest_flags(
        add_command(
            subparsers,
            "sync",
            _cmd_sync,
            "Run bronze ingest, then silver build nfl (and gold build features / projections when initialized) when inputs "
            "changed or tables need repair.",
            uses_catalog=True,
            dry_run_help="Show what bronze ingest, silver build nfl, gold build features, and gold build projections "
            "would do, and change nothing.",
        )
    )

    status_parser = add_command(
        subparsers,
        "status",
        _cmd_status,
        "Show batch dataset freshness, Silver/Gold build freshness, and Bronze market stream health.",
        uses_catalog=True,
    )
    status_parser.add_argument(
        "--streams-catalog", type=Path, default=None, help="Path to the streams catalog. Default: catalog/streams.yml."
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
    verify_parser.add_argument("--snapshot", help="Frozen snapshot ID to verify instead of the live lake.")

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
    add_query_output_args(query_parser, "Frozen snapshot ID to query instead of the live lake.")

    profile_parser = add_command(
        subparsers,
        "profile",
        _cmd_profile,
        "Profile per-season coverage, null rates, numeric summary stats, and distinct counts for a lake table.",
    )
    profile_parser.add_argument("table", help="Table name (e.g. silver.game, bronze_nflverse.pbp, or game).")
    profile_parser.add_argument("columns", nargs="*", help="Columns to profile. Default: all columns.")
    add_query_output_args(profile_parser, "Frozen snapshot ID to profile instead of the live lake.")

    snapshot_subs = add_group(
        subparsers, "snapshot", "snapshot_command", "Create, list, or verify frozen consumer snapshots."
    )
    snapshot_create = add_command(
        snapshot_subs,
        "create",
        _cmd_snapshot_create,
        "Create an immutable lean snapshot of silver/, gold/, and allowlisted manifests.",
    )
    snapshot_create.add_argument("--name", help="Snapshot identifier. Default: generated UTC timestamp ID.")
    snapshot_create.add_argument("--note", help="Optional note stored in snapshot.json.")
    add_command(snapshot_subs, "list", _cmd_snapshot_list, "List frozen consumer snapshots.")
    snapshot_verify = add_command(
        snapshot_subs, "verify", _cmd_snapshot_verify, "Verify a snapshot's manifest and file checksums."
    )
    snapshot_verify.add_argument("snapshot_id", help="Snapshot identifier to verify.")

    add_command(
        subparsers,
        "migrate",
        _cmd_migrate,
        "Migrate a legacy flat lake directory layout and its snapshots into the Medallion layout.",
        dry_run_help="Preview planned moves and manifest rewrites without changing anything on disk.",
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
        "silver_markets, silver_dfs, gold_features, gold_projections, gold_market_signals, snapshot, migrate).",
    )
    unlock_scope_group.add_argument(
        "--all", action="store_true", help="Clear all lock files under _locks/ and any legacy .lake.lock."
    )
    return parser


def main(argv: list[str] | None = None) -> None:
    args = _build_parser().parse_args(argv)
    _configure_logging()
    with _handle_cli_errors():
        args.handler(args)
