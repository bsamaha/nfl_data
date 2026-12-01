"""Command line: `python -m nfl_lake <command>`."""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import NoReturn

import duckdb
import yaml

from .catalog import Catalog, load_catalog
from .changes import format_table_change
from .checks import format_check_outcome
from .core import (
    CORE_TABLE_NAMES,
    BuildFailed,
    BuildSummary,
    CoreBuildDeferred,
    CoreBuildFailed,
    build_core_tables,
    check_clean_readiness,
    core_needs_rebuild,
    core_was_built_by_this_code,
    find_core_damage,
    list_changed_clean_inputs,
    verify_core_tables,
)
from .features import (
    FEATURE_TABLE_NAMES,
    FeaturesBuildFailed,
    build_feature_tables,
    features_needs_rebuild,
    features_was_built_by_this_code,
    find_features_damage,
    verify_feature_tables,
)
from .ingest import UpdateFailed, format_name_sample, get_lake_status, run_update, verify_lake
from .projections import (
    PROJECTION_TABLE_NAMES,
    ProjectionsBuildFailed,
    build_projection_tables,
    find_projections_damage,
    projections_needs_rebuild,
    projections_was_built_by_this_code,
    verify_projection_tables,
)
from .query import connect_lake, format_query_result, format_table_profile, profile_table, run_read_only_query
from .source import GitHubReleasesSource, LocalFolderSource, ReleaseRoutedSource, SourceError, UpstreamSource
from .store import (
    CoreState,
    FeaturesState,
    LakeLocked,
    LakeStore,
    ProjectionsState,
    QualityReport,
    format_utc_iso,
    list_changed_core_inputs,
    list_changed_features_inputs,
    utc_now,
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
    """Dataset names from a comma-separated option. An option given with no name in it is refused, not read as 'all'."""
    dataset_names = [item.strip() for item in raw_value.split(",") if item.strip()]
    if not dataset_names:
        raise argparse.ArgumentTypeError("give at least one dataset name, or leave the option out")
    return dataset_names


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
    damage = find_core_damage(lake, after_recovery=after_recovery)
    if damage is not None:
        _exit_with_errors(
            [*errors, f"core build deferred until recent games land, but data/core needs repair now: {damage}"]
        )
    print(
        f"{timestamp} DEFERRED core build deferred until recent games land; data/core was not changed", file=sys.stderr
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
            publish_outcome = f"{error.published_file_count} file(s) were published; run update again for the rest"
        else:
            publish_outcome = "nothing was published; the clean layer is unchanged"
        _exit_with_errors(error.errors + [publish_outcome])
    except BuildFailed as error:
        _exit_with_errors(error.errors + [f"nothing was published; the {error.layer} layer is unchanged"])
    except (LakeLocked, SourceError, ValueError, OSError, yaml.YAMLError, duckdb.Error) as error:
        _exit_with_errors([str(error)])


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


def _cmd_update(args: argparse.Namespace) -> None:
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
    core_damage = find_core_damage(lake)
    if core_state is not None:
        _print_layer_tables("core", "core table", CORE_TABLE_NAMES, core_state)
    elif core_damage is not None:
        print()
    if core_damage is not None:
        print(f"core needs repair: {core_damage}; run build-core")
    if core_state is not None:
        changed_inputs = list_changed_clean_inputs(lake, core_state)
        if changed_inputs:
            print(
                f"core is behind clean: {len(changed_inputs)} clean file(s) changed since "
                f"({format_name_sample(changed_inputs)}); run build-core"
            )
        if not core_was_built_by_this_code(core_state):
            print(
                "core was built by other core code (every nfl_lake module but features.py and projections.py) or "
                "DraftKings rules than this checkout's; build-core --dry-run shows what changes"
            )
        _print_layer_quality(
            "core", core_state.run_id, lake.load_quality_report, lake.manifest_dir / "quality_report.json"
        )
    try:
        features_state = lake.load_features_state()
    except ValueError:
        features_state = None
    features_damage = find_features_damage(lake)
    if features_state is not None:
        _print_layer_tables("features", "feature table", FEATURE_TABLE_NAMES, features_state)
    elif features_damage is not None:
        print()
    if features_damage is not None:
        print(f"features needs repair: {features_damage}; run build-features")
    if features_state is not None:
        changed_core = list_changed_core_inputs(lake, features_state) if core_damage is None else []
        if changed_core:
            print(
                f"features is behind core: {len(changed_core)} core file(s) changed since "
                f"({format_name_sample(changed_core)}); run build-features"
            )
        if not features_was_built_by_this_code(features_state):
            what_changes = "" if core_damage is not None else "; build-features --dry-run shows what changes"
            print(f"features was built by other nfl_lake code or DraftKings rules than this checkout's{what_changes}")
        _print_layer_quality(
            "features",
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
        _print_layer_tables("projections", "projection table", PROJECTION_TABLE_NAMES, projections_state)
    elif projections_damage is not None:
        print()
    if projections_damage is not None:
        print(f"projections needs repair: {projections_damage}; run build-projections")
    if projections_state is not None:
        changed_features = list_changed_features_inputs(lake, projections_state) if features_damage is None else []
        if changed_features:
            print(
                f"projections is behind features: {len(changed_features)} feature file(s) changed since "
                f"({format_name_sample(changed_features)}); run build-projections"
            )
        if not projections_was_built_by_this_code(projections_state):
            what_changes = "" if features_damage is not None else "; build-projections --dry-run shows what changes"
            print(
                f"projections was built by other nfl_lake code or DraftKings rules than this checkout's{what_changes}"
            )
        _print_layer_quality(
            "projections",
            projections_state.run_id,
            lake.load_projections_quality_report,
            lake.manifest_dir / "projections_quality_report.json",
        )


def _print_layer_tables(
    layer: str, table_label: str, table_names: Sequence[str], state: CoreState | FeaturesState | ProjectionsState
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
    layer: str, run_id: str, load_quality_report: Callable[[], QualityReport | None], quality_report_path: Path
) -> None:
    try:
        quality_report = load_quality_report()
    except ValueError as error:
        print(f"{layer} quality: {error}")
        return
    if quality_report is None or quality_report.run_id != run_id:
        print(f"{layer} quality: no quality report for this {layer} build; the next build-{layer} writes one")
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


def _cmd_build_core(args: argparse.Namespace) -> None:
    lake = _open_lake()
    try:
        summary = build_core_tables(lake, dry_run=args.dry_run)
    except CoreBuildDeferred as deferred:
        _report_deferral_or_exit_on_core_damage(lake, deferred, [])
        raise SystemExit(EXIT_DEFERRED) from None
    _print_build_summary(summary, "core", "core table")


def _cmd_build_features(args: argparse.Namespace) -> None:
    lake = _open_lake()
    summary = build_feature_tables(lake, dry_run=args.dry_run)
    _print_build_summary(summary, "features", "feature table")


def _cmd_build_projections(args: argparse.Namespace) -> None:
    lake = _open_lake()
    summary = build_projection_tables(lake, dry_run=args.dry_run)
    _print_build_summary(summary, "projections", "projection table")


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
            publish_outcome = f"{error.published_file_count} file(s) were published; run update again for the rest"
        else:
            publish_outcome = "nothing was published by update; the clean layer is unchanged"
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
        rebuild_reason = core_needs_rebuild(lake, after_recovery=True)
        core_deferred: CoreBuildDeferred | None = None
        if update_would_publish:
            print("core: would rebuild (clean files would change), or wait if a recent game has not reached every feed")
        elif rebuild_reason is not None:
            try:
                check_clean_readiness(lake)
            except CoreBuildDeferred as deferred:
                core_deferred = deferred
            except CoreBuildFailed as core_error:
                _exit_with_errors(
                    update_errors + core_error.errors + ["nothing was published; the core layer is unchanged"]
                )
            if core_deferred is not None:
                print(f"core: would wait for recent games to reach every feed ({rebuild_reason})")
                _report_deferral_or_exit_on_core_damage(lake, core_deferred, update_errors, after_recovery=True)
            else:
                print(f"core: would rebuild ({rebuild_reason})")
        elif find_core_damage(lake) is not None:
            print("core: up to date once update puts back core/ from _core_backup/")
        else:
            print("core: up to date")
        core_would_rebuild = update_would_publish or (rebuild_reason is not None and core_deferred is None)
        features_damage = find_features_damage(lake)
        features_would_rebuild = False
        if features_damage is not None or lake.load_features_state() is not None:
            feat_reason = features_needs_rebuild(lake, after_recovery=True)
            if feat_reason is not None:
                print(f"features: would rebuild ({feat_reason})")
                features_would_rebuild = True
            elif core_would_rebuild:
                print("features: would rebuild if the core build changes a file of a core table they are built from")
                features_would_rebuild = True
            elif features_damage is not None:
                print("features: up to date once update puts back features/ from _features_backup/")
            else:
                print("features: up to date")
        projections_damage = find_projections_damage(lake)
        if projections_damage is not None or lake.load_projections_state() is not None:
            proj_reason = projections_needs_rebuild(lake, after_recovery=True)
            if proj_reason is not None:
                print(f"projections: would rebuild ({proj_reason})")
            elif features_would_rebuild:
                print("projections: would rebuild if the feature build changes a feature file they are built from")
            elif projections_damage is not None:
                print("projections: up to date once update puts back projections/ from _projections_backup/")
            else:
                print("projections: up to date")
        _exit_after_sync(update_errors, core_deferred)
        return

    if update_summary is not None:
        _print_update_summary(update_summary, lake, failed=bool(update_errors))
    rebuild_reason = core_needs_rebuild(lake)
    core_deferred = None
    if rebuild_reason is not None or (update_summary is not None and update_summary.published_file_ids):
        print(f"core: rebuilding ({rebuild_reason or 'clean files changed'})")
        try:
            core_summary = build_core_tables(lake)
        except CoreBuildDeferred as deferred:
            _report_deferral_or_exit_on_core_damage(lake, deferred, update_errors)
            core_deferred = deferred
        except CoreBuildFailed as core_error:
            _exit_with_errors(
                update_errors + core_error.errors + ["nothing was published; the core layer is unchanged"]
            )
        else:
            _print_build_summary(core_summary, "core", "core table")
    else:
        print("core: up to date")
    if find_features_damage(lake) is not None or lake.load_features_state() is not None:
        feat_reason = features_needs_rebuild(lake)
        if feat_reason is not None:
            print(f"features: rebuilding ({feat_reason})")
            try:
                features_summary = build_feature_tables(lake)
            except FeaturesBuildFailed as feat_error:
                _exit_with_errors(
                    update_errors + feat_error.errors + ["nothing was published; the features layer is unchanged"]
                )
            _print_build_summary(features_summary, "features", "feature table")
        else:
            print("features: up to date")
    if find_projections_damage(lake) is not None or lake.load_projections_state() is not None:
        proj_reason = projections_needs_rebuild(lake)
        if proj_reason is not None:
            print(f"projections: rebuilding ({proj_reason})")
            try:
                projections_summary = build_projection_tables(lake)
            except ProjectionsBuildFailed as proj_error:
                _exit_with_errors(
                    update_errors + proj_error.errors + ["nothing was published; the projections layer is unchanged"]
                )
            _print_build_summary(projections_summary, "projections", "projection table")
        else:
            print("projections: up to date")
    _exit_after_sync(update_errors, core_deferred)


def _cmd_verify(args: argparse.Namespace) -> None:
    catalog = load_catalog(args.catalog)
    lake = _open_lake()
    if args.snapshot is not None:
        snap_verification = lake.verify_snapshot(args.snapshot)
        if snap_verification.errors:
            _exit_with_errors(snap_verification.errors)
        target_lake = lake.snapshot_store(args.snapshot)
        errors: list[str] = []
        checked_file_count = 0
        if (target_lake.manifest_dir / "ingest_manifest.json").exists() or args.datasets is not None:
            verification = verify_lake(catalog, target_lake, args.datasets, False)
            errors.extend(verification.errors)
            checked_file_count += verification.checked_file_count
        if args.datasets is None and not errors:
            core_checked_count, core_errors = verify_core_tables(target_lake, deep=args.deep)
            checked_file_count += core_checked_count
            errors.extend(core_errors)
            if not errors:
                feat_checked_count, feat_errors = verify_feature_tables(target_lake, deep=args.deep, snapshot=True)
                checked_file_count += feat_checked_count
                errors.extend(feat_errors)
            if not errors:
                proj_checked_count, proj_errors = verify_projection_tables(target_lake, deep=args.deep, snapshot=True)
                checked_file_count += proj_checked_count
                errors.extend(proj_errors)
        elif args.datasets is not None and (
            target_lake.core_dir.exists() or target_lake.features_dir.exists() or target_lake.projections_dir.exists()
        ):
            print(
                "NOTE core, feature, and projection tables skipped because --datasets was given; run `verify` without "
                "--datasets to check them",
                file=sys.stderr,
            )
        if errors:
            _exit_with_errors(errors)
        checked_file_count = max(checked_file_count, snap_verification.checked_file_count)
        print(f"verified snapshot {args.snapshot} ({checked_file_count} file(s)): ok")
        return

    verification = verify_lake(catalog, lake, args.datasets, args.deep)
    errors = list(verification.errors)
    checked_file_count = verification.checked_file_count
    if args.datasets is None and not errors:
        core_checked_count, core_errors = verify_core_tables(lake, deep=args.deep)
        checked_file_count += core_checked_count
        errors.extend(core_errors)
        if not errors and not args.deep:
            core_damage = find_core_damage(lake)
            if core_damage is not None:
                errors.append(f"core needs repair: {core_damage}; run build-core")
        if not errors:
            feat_checked_count, feat_errors = verify_feature_tables(lake, deep=args.deep)
            checked_file_count += feat_checked_count
            errors.extend(feat_errors)
        if not errors:
            proj_checked_count, proj_errors = verify_projection_tables(lake, deep=args.deep)
            checked_file_count += proj_checked_count
            errors.extend(proj_errors)
    elif args.datasets is not None and (
        lake.core_dir.exists() or lake.features_dir.exists() or lake.projections_dir.exists()
    ):
        print(
            "NOTE core, feature, and projection tables skipped because --datasets was given; run `verify` without "
            "--datasets to check them",
            file=sys.stderr,
        )
    if errors:
        _exit_with_errors(errors)
    print(f"verified {checked_file_count} file(s): ok")


def _cmd_unlock(_args: argparse.Namespace) -> None:
    lake = _open_lake()
    lake.lock_takeover_path.unlink(missing_ok=True)
    try:
        lake.lock_path.unlink()
    except FileNotFoundError:
        print("no lock to remove")
    else:
        print(f"removed {lake.lock_path}")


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
                f"{record.snapshot_id:<{id_width}}{record.created_at:<22}{record.file_count:>6}  {core_run:<{run_width}}{note_text}"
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
        description="Ingest nflverse and ffverse files into the local lake and build core tables.",
        allow_abbrev=False,
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    def add_command(
        name: str,
        handler: Callable[[argparse.Namespace], None],
        help_text: str,
        *,
        uses_catalog: bool = False,
    ) -> argparse.ArgumentParser:
        command_parser = subparsers.add_parser(name, help=help_text, allow_abbrev=False)
        command_parser.set_defaults(handler=handler)
        if uses_catalog:
            command_parser.add_argument(
                "--catalog", default="catalog/datasets.yml", help="Path to the dataset catalog."
            )
        return command_parser

    update_parser = add_command(
        "update",
        _cmd_update,
        "Fetch what changed upstream, rebuild damaged files, apply clean contracts, and publish each passing dataset.",
        uses_catalog=True,
    )
    update_parser.add_argument(
        "--datasets", type=_parse_dataset_names, help="Comma-separated dataset names. Default: every dataset."
    )
    update_parser.add_argument(
        "--skip",
        type=_parse_dataset_names,
        help="Comma-separated dataset names to leave out, e.g. one that is broken upstream.",
    )
    update_parser.add_argument(
        "--seasons",
        type=parse_season_filter,
        help="Seasons to consider: 2026, 2015-2026 or 2024,2026. Default: all.",
    )
    update_parser.add_argument(
        "--accept-schema-change",
        action="store_true",
        help="Publish files whose columns were removed or changed type.",
    )
    update_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Show what would be fetched and published, and change nothing.",
    )
    update_parser.add_argument("--workers", type=_parse_workers, default=8, help="Parallel downloads (1-16).")

    build_core_parser = add_command(
        "build-core",
        _cmd_build_core,
        "Build the normalized core tables into data/core/, publishing only if every check passes.",
    )
    build_core_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Build and check the tables, show what would change against the published ones, and publish nothing.",
    )

    build_features_parser = add_command(
        "build-features",
        _cmd_build_features,
        "Build the pre-kickoff Classic feature tables into data/features/, publishing only if every check passes.",
    )
    build_features_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Build and check the feature tables, show what would change against the published ones, and publish nothing.",
    )

    build_projections_parser = add_command(
        "build-projections",
        _cmd_build_projections,
        "Build the walk-forward pre-kickoff Classic projection tables into data/projections/, publishing only if every check passes.",
    )
    build_projections_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Build and check the projection tables, show what would change against the published ones, and publish nothing.",
    )

    sync_parser = add_command(
        "sync",
        _cmd_sync,
        "Run update, then build-core (and build-features / build-projections when initialized) when inputs changed or tables need repair.",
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
        help="Show what update, build-core, build-features, and build-projections would do, and change nothing.",
    )
    sync_parser.add_argument("--workers", type=_parse_workers, default=8, help="Parallel downloads (1-16).")

    add_command(
        "status",
        _cmd_status,
        "Show what is published per dataset (and core table), and how the last run ended.",
        uses_catalog=True,
    )

    verify_parser = add_command(
        "verify",
        _cmd_verify,
        "Re-check every published clean file and (when built, unless --datasets is given) core table.",
        uses_catalog=True,
    )
    verify_parser.add_argument(
        "--datasets",
        type=_parse_dataset_names,
        help="Comma-separated dataset names (skips core checks). Default: every dataset and core.",
    )
    verify_parser.add_argument(
        "--deep",
        action="store_true",
        help="Also re-hash every clean file, set-aside file, raw snapshot, and published core file.",
    )
    verify_parser.add_argument(
        "--snapshot",
        help="Frozen snapshot ID to verify instead of the live lake.",
    )

    add_command(
        "unlock",
        _cmd_unlock,
        "Clear the lock left behind by an update or core build that was killed. Only use when none is running.",
    )

    query_parser = add_command(
        "query",
        _cmd_query,
        "Run a read-only SQL SELECT query against the lake's core, features, projections, clean, and set_aside views.",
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
        "profile",
        _cmd_profile,
        "Profile per-season coverage, null rates, numeric summary stats, and distinct counts for a lake table.",
    )
    profile_parser.add_argument("table", help="Table name (e.g. core.game, clean.pbp, or game).")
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
        help="Create an immutable snapshot of core, clean, set_aside, and manifests.",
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
    return parser


def main(argv: list[str] | None = None) -> None:
    args = _build_parser().parse_args(argv)
    _configure_logging()
    with _handle_cli_errors():
        args.handler(args)
