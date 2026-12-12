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
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from typing import Any, NoReturn

import duckdb
import yaml

from .bronze.batch import catalog as batch_catalog
from .bronze.batch import ingest as batch_ingest
from .bronze.batch import source as batch_source
from .bronze.streams import runner as stream_runner
from .gold import market_signals
from .gold.features import builder as gold_features
from .gold.projections import builder as gold_projections
from .gold.projections import comparison as vendor_comparison
from .platform import migrate as lake_migrate
from .platform import query as lake_query
from .platform import store
from .platform.changes import format_table_change
from .platform.sql import open_utc_duckdb, sql_path
from .silver import dfs as silver_dfs
from .silver import markets as silver_markets
from .silver.dfs import state as silver_dfs_state
from .silver.markets import checks as silver_market_checks
from .silver.nfl import checks as nfl_checks
from .silver.nfl import core as silver_nfl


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


def _open_lake() -> store.LakeStore:
    """The lake folder: NFL_LAKE_ROOT, or `data` under the working directory."""
    return store.LakeStore(os.getenv("NFL_LAKE_ROOT") or "data")


def open_source(
    catalog: batch_catalog.Catalog, lake: store.LakeStore, *, dry_run: bool = False
) -> batch_source.UpstreamSource:
    """Upstream source: the releases of every GitHub repository the catalog names, or with NFL_LAKE_SOURCE_DIR a
    local mirror instead."""
    local_source_dir = os.getenv("NFL_LAKE_SOURCE_DIR")
    if local_source_dir:
        return batch_source.LocalFolderSource(local_source_dir)
    # A token read from a file often ends in a newline. Sent as it is, the HTTP library refuses the header and
    # quotes the token in its error, so the value is cleaned here and never printed.
    token = os.getenv("GITHUB_TOKEN", "").strip()
    if not (token.isascii() and token.isprintable() and " " not in token):
        raise ValueError("GITHUB_TOKEN holds a space, a line break or another character a token cannot have")
    return batch_source.ReleaseRoutedSource(
        [
            batch_source.GitHubReleasesSource(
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


_parse_dataset_names = partial(_parse_csv_names, item_label="dataset")
_parse_source_names = partial(_parse_csv_names, item_label="source")
MIN_SEASON, MAX_SEASON, EXIT_DEFERRED = 1900, 2999, 3


def parse_season_filter(raw_value: str) -> set[int]:
    seasons: set[int] = set()
    try:
        for token in raw_value.split(","):
            if not token.strip():
                continue
            start, end = (int(b) for b in token.split("-", 1)) if "-" in token else (int(token), int(token))
            if not (MIN_SEASON <= start <= end <= MAX_SEASON):
                raise ValueError
            seasons.update(range(start, end + 1))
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


def _exit_with_errors(error_lines: list[str]) -> NoReturn:
    timestamp = store.format_utc_iso(store.utc_now())
    for error_line in error_lines:
        print(f"{timestamp} ERROR {error_line}", file=sys.stderr)
    raise SystemExit(1)


def _report_deferral_or_exit_on_core_damage(
    lake: store.LakeStore, deferred: silver_nfl.CoreBuildDeferred, errors: list[str], *, after_recovery: bool = False
) -> None:
    timestamp = store.format_utc_iso(store.utc_now())
    for reason in deferred.reasons:
        print(f"{timestamp} DEFERRED {reason}", file=sys.stderr)
    damage = silver_nfl.find_silver_nfl_damage(lake, after_recovery=after_recovery)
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


def _exit_after_sync(errors: list[str], core_deferred: silver_nfl.CoreBuildDeferred | None) -> None:
    if errors:
        _exit_with_errors(errors)
    if core_deferred is not None:
        raise SystemExit(EXIT_DEFERRED)


def _fmt_iso(dt: datetime | None, fallback: str = "-") -> str:
    return store.format_utc_iso(dt) if dt is not None else fallback


def _publish_outcome(error: batch_ingest.UpdateFailed, *, by_ingest: bool = False) -> str:
    if error.published_file_count:
        return f"{error.published_file_count} file(s) were published; run bronze ingest again for the rest"
    subject = " by bronze ingest" if by_ingest else ""
    return f"nothing was published{subject}; the clean layer is unchanged"


@contextmanager
def _handle_cli_errors() -> Iterator[None]:
    """Turn a failure the user can act on into ERROR lines and exit code 1, with no traceback."""
    try:
        yield
    except batch_ingest.UpdateFailed as error:
        if error.summary is not None:
            _print_update_summary(error.summary, _open_lake(), failed=True)
        _exit_with_errors([*error.errors, _publish_outcome(error)])
    except silver_nfl.BuildFailed as error:
        _exit_with_errors([*error.errors, f"nothing was published; the {error.layer} layer is unchanged"])
    except (
        silver_markets.SilverMarketsBuildFailed,
        market_signals.MarketSignalsBuildFailed,
        silver_dfs.DfsSilverBuildFailed,
    ) as error:
        layer = {
            silver_dfs.DfsSilverBuildFailed: "silver/dfs",
            silver_markets.SilverMarketsBuildFailed: "silver/markets",
        }.get(type(error), "gold/market_signals")
        _exit_with_errors([str(error), f"nothing was published; the {layer} layer is unchanged"])
    except (
        store.LakeLocked,
        batch_source.SourceError,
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


def _print_update_summary(summary, lake: store.LakeStore, *, failed: bool = False) -> None:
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


def _prepare_ingest(
    args: argparse.Namespace, datasets: list[str] | None
) -> tuple[batch_catalog.Catalog, store.LakeStore, batch_source.UpstreamSource, list[str] | None]:
    catalog = batch_catalog.load_catalog(args.catalog)
    selected = catalog.select_datasets(datasets, exclude_names=args.skip)
    if args.skip is not None and not selected:
        raise ValueError("--skip leaves no dataset to update")
    names = None if datasets is None and args.skip is None else [d.name for d in selected]
    lake = _open_lake()
    return catalog, lake, open_source(catalog, lake, dry_run=args.dry_run), names


def _cmd_bronze_ingest(args: argparse.Namespace) -> None:
    catalog, lake, source, names = _prepare_ingest(args, args.datasets)
    summary = batch_ingest.run_update(
        catalog,
        source,
        lake,
        dataset_names=names,
        season_filter=args.seasons,
        accept_schema_change=args.accept_schema_change,
        dry_run=args.dry_run,
        workers=args.workers,
    )
    _print_update_summary(summary, lake)


def _format_outcome_suffix(cooldown_until_utc, detail: str | None) -> str:
    cooldown_part = (
        f" cooldown_until={store.format_utc_iso(cooldown_until_utc)}" if cooldown_until_utc is not None else ""
    )
    detail_part = f" detail={detail}" if detail else ""
    return f"{cooldown_part}{detail_part}"


def _print_capture_summary(summary: stream_runner.CaptureRunSummary) -> None:
    print(
        f"{summary.run_id}: mode={summary.capture_mode} interval={summary.snapshot_interval_seconds}s "
        f"nearest_kickoff={_fmt_iso(summary.nearest_kickoff_utc, 'none')} ({summary.kickoff_source})"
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
    summary = stream_runner.run_capture(
        _open_lake(),
        auto=args.auto,
        job=args.job,
        sources=args.sources,
        streams_catalog_path=args.streams_catalog,
        watchlist_path=args.watchlist,
    )
    _print_capture_summary(summary)
    _exit_on_stream_errors(summary.has_errors, summary.outcomes, "capture_status", "bronze capture")


def _cmd_bronze_compact(args: argparse.Namespace) -> None:
    summary = stream_runner.run_compact(_open_lake(), include_open_hour=args.include_open_hour)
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


def _print_backfill_summary(summary: stream_runner.BackfillRunSummary) -> None:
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
    summary = stream_runner.run_backfill(
        _open_lake(),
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


def _print_market_streams_status(streams_status: stream_runner.MarketStreamsStatus) -> None:
    print()
    kickoff = f"{_fmt_iso(streams_status.nearest_kickoff_utc, 'none')} ({streams_status.kickoff_source})"
    print(
        f"market streams: spool={'present' if streams_status.spool_exists else 'none'}, nearest_kickoff={kickoff}, "
        f"snapshot_interval={streams_status.snapshot_interval_seconds}s, "
        f"active_locks={','.join(streams_status.active_locks) or 'none'}"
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
        due_list = [*src.due_jobs, *(["backfill"] if src.backfill_due else [])]
        print(
            f"{src.source_name:<{source_width}}{'yes' if src.enabled else 'no':<8}"
            f"{_fmt_iso(src.latest_observation_utc):<22}{src.latest_compacted_hour or '-':<15}"
            f"{src.compacted_observation_files:>6}{src.uncompacted_observations:>7}{src.uncompacted_dlq:>6}"
            f"{src.uncompacted_drift:>7}  {_fmt_iso(src.cooldown_until_utc):<21}{src.open_circuit_breakers:>7}  "
            f"{','.join(due_list) or 'none'}"
        )

    for source_name in source_names:
        for job_name, wm in sorted(streams_status.sources[source_name].job_watermarks.items()):
            print(
                f"  watermark {source_name}.{job_name}: last_run={store.format_utc_iso(wm.last_run_at_utc)} "
                f"last_success={_fmt_iso(wm.last_success_at_utc)} completeness={wm.last_completeness_status}"
            )

    for cb in streams_status.circuit_breakers:
        if cb.state != "closed" or cb.consecutive_failures > 0 or cb.cooldown_until_utc is not None:
            error_part = f" last_error={cb.last_error}" if cb.last_error else ""
            print(
                f"  circuit_breaker {cb.source_name}.{cb.endpoint_name}: state={cb.state} "
                f"failures={cb.consecutive_failures} open_until={_fmt_iso(cb.open_until_utc)} "
                f"cooldown_until={_fmt_iso(cb.cooldown_until_utc)}{error_part}"
            )


def _cmd_status(args: argparse.Namespace) -> None:
    catalog = batch_catalog.load_catalog(args.catalog)
    lake = _open_lake()
    lake_status = batch_ingest.get_lake_status(catalog, lake)
    print(f"lake: {lake.root_dir.resolve()}")
    dataset_width = (
        max([len("dataset"), *(len(dataset_status.dataset_name) for dataset_status in lake_status.datasets)]) + 2
    )
    print(
        f"{'dataset':<{dataset_width}}{'files':>6}  {'seasons':<10}{'rows':>11}{'set aside':>10}  "
        f"{'upstream updated':<21}published"
    )
    for ds in lake_status.datasets:
        pub = ds.latest_published_at
        if ds.latest_refreshed_at and ds.latest_refreshed_at >= pub:
            pub = f"{pub} (refreshed {ds.latest_refreshed_at})"
        print(
            f"{ds.dataset_name:<{dataset_width}}{ds.file_count:>6}  {ds.season_span:<10}{ds.row_count:>11,}"
            f"{ds.set_aside_row_count:>10,}  {ds.latest_upstream_updated_at:<21}{pub}"
        )
    if any(ds.season_span.endswith("*") for ds in lake_status.datasets):
        print("* not every season in the range is published")
    if (last_run := lake_status.last_run) is None:
        print("no runs recorded yet")
    else:
        scope_parts = [
            *([] if not (rd := last_run.get("datasets")) else [f"datasets={','.join(rd)}"]),
            *([] if not (rs := last_run.get("seasons")) else [f"seasons={_format_season_list(rs)}"]),
        ]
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

    def _changed(base_fn, extra_fn):
        return lambda s, st: [*base_fn(s, st), *extra_fn(s)]

    def _changed_features(s: store.LakeStore, st: store.FeaturesState) -> list[str]:
        return [*store.list_changed_core_inputs(s, st), *gold_features.list_changed_features_extra_inputs(s, st)]

    def _changed_silver_dfs(s: store.LakeStore, st: silver_dfs.DfsSilverState) -> list[str]:
        return sorted(
            {
                *store.list_changed_files(
                    silver_dfs_state.collect_bronze_stat_api_inputs(s), st.bronze_stat_api_inputs
                ),
                *store.list_changed_files(silver_dfs_state.collect_silver_nfl_inputs(s), st.silver_nfl_inputs),
            }
        )

    dk_msg = "nfl_lake code or DraftKings rules"
    with store.use_sha256_cache(lake.root_dir, read_only=lake.read_only):
        core_dmg = _print_layer_status(
            lake,
            "silver/nfl",
            "silver/nfl table",
            silver_nfl.CORE_TABLE_NAMES,
            lake.load_core_state,
            silver_nfl.find_silver_nfl_damage,
            silver_nfl.silver_nfl_was_built_by_this_code,
            lake.load_quality_report,
            "bronze/nflverse/clean",
            upstream_file_label="clean",
            list_changed_inputs=silver_nfl.list_changed_clean_inputs,
            code_mismatch_subject="silver/nfl code or DraftKings rules",
        )
        feat_dmg = _print_layer_status(
            lake,
            "gold/features",
            "feature table",
            gold_features.FEATURE_TABLE_NAMES,
            lake.load_features_state,
            gold_features.find_features_damage,
            gold_features.features_was_built_by_this_code,
            lake.load_features_quality_report,
            "silver/nfl",
            upstream_file_label="silver/nfl",
            upstream_damage=core_dmg,
            list_changed_inputs=_changed_features,
            code_mismatch_subject=dk_msg,
        )
        _print_layer_status(
            lake,
            "gold/projections",
            "projection table",
            gold_projections.PROJECTION_TABLE_NAMES,
            lake.load_projections_state,
            gold_projections.find_projections_damage,
            gold_projections.projections_was_built_by_this_code,
            lake.load_projections_quality_report,
            "gold/features",
            upstream_file_label="feature",
            upstream_damage=feat_dmg,
            list_changed_inputs=_changed(
                store.list_changed_features_inputs, gold_projections.list_changed_projections_extra_inputs
            ),
            code_mismatch_subject=dk_msg,
        )
        _warn_unplayed_projections_without_injuries(lake)
        for layer, lbl, mod, names, load_st, load_qr, up, pfx, up_lbl, list_ch, needs_rb in (
            (
                "silver/markets",
                "silver/markets table",
                silver_markets,
                "SILVER_MARKET_TABLE_NAMES",
                lake.load_markets_silver_state,
                lake.load_markets_quality_report,
                "bronze/markets",
                "silver_markets",
                "input",
                silver_markets.list_changed_silver_markets_inputs,
                None,
            ),
            (
                "silver/dfs",
                "silver/dfs table",
                silver_dfs,
                "SILVER_DFS_TABLE_NAMES",
                partial(silver_dfs.load_dfs_silver_state, lake),
                partial(silver_dfs.load_dfs_quality_report, lake),
                "bronze/stat_api",
                "silver_dfs",
                "input",
                _changed_silver_dfs,
                None,
            ),
            (
                "gold/market_signals",
                "market signals table",
                market_signals,
                "GOLD_MARKET_SIGNAL_TABLE_NAMES",
                lake.load_market_signals_state,
                lake.load_market_signals_quality_report,
                "silver/markets",
                "market_signals",
                "input",
                market_signals.list_changed_market_signals_inputs,
                None,
            ),
        ):
            _print_layer_status(
                lake,
                layer,
                lbl,
                getattr(mod, names),
                load_st,
                getattr(mod, f"find_{pfx}_damage"),
                getattr(mod, f"{pfx}_was_built_by_this_code"),
                load_qr,
                up,
                upstream_file_label=up_lbl,
                list_changed_inputs=list_ch,
                needs_rebuild=needs_rb,
            )

    streams_status = stream_runner.get_market_streams_status(lake, streams_catalog_path=args.streams_catalog)
    _print_market_streams_status(streams_status)
    _print_scheduled_jobs_status(lake, streams_status.nearest_kickoff_utc)


def _parse_utc_timestamp(raw_value: object) -> datetime | None:
    if not isinstance(raw_value, str) or not (text := raw_value.strip()):
        return None
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)


def _format_job_age(delta: timedelta) -> str:
    secs = int(delta.total_seconds())
    if secs < 0:
        return "0s" if secs >= -5 else "future"
    if secs < 3600:
        return f"{secs}s" if secs < 60 else f"{secs // 60}m"
    if secs < 86400:
        h, m = divmod(secs // 60, 60)
        return f"{h}h{m:02d}m"
    d, h = divmod(secs // 3600, 24)
    return f"{d}d{h}h"


def _entry_last_success_utc(entry: dict[str, Any]) -> datetime | None:
    if (last_success := _parse_utc_timestamp(entry.get("last_success_at_utc"))) is not None:
        return last_success
    if entry.get("succeeded") is True or entry.get("exit_code") == 0:
        return _parse_utc_timestamp(entry.get("finished_at_utc"))
    return None


def _print_scheduled_jobs_status(
    lake: store.LakeStore, nearest_kickoff_utc: datetime | None, *, now_utc: datetime | None = None
) -> None:
    status_path = lake.root_dir / "_logs" / "job_status.json"
    print()
    if not status_path.is_file():
        print("scheduled jobs: none recorded")
        return
    try:
        entries = json.loads(status_path.read_text(encoding="utf-8-sig"))
        if not isinstance(entries, dict):
            raise TypeError("expected JSON object")
    except (OSError, ValueError, TypeError) as error:
        print(f"scheduled jobs: unreadable {status_path} ({error})")
        return
    if not entries:
        print("scheduled jobs: none recorded")
        return

    now = now_utc.astimezone(UTC) if now_utc is not None else store.utc_now()
    job_names = sorted(str(name) for name in entries)
    job_width = max(len("scheduled_job"), *(len(name) for name in job_names)) + 2
    print("scheduled jobs:")
    print(f"{'scheduled_job':<{job_width}}{'last_run_utc':<22}{'exit':>6}  age")
    failed_jobs: list[tuple[str, Any]] = []
    for job_name in job_names:
        raw_entry = entries[job_name]
        if not isinstance(raw_entry, dict):
            print(f"{job_name:<{job_width}}{'-':<22}{'-':>6}  invalid")
            continue
        last_run_raw = raw_entry.get("finished_at_utc") or raw_entry.get("started_at_utc")
        last_run_dt = _parse_utc_timestamp(last_run_raw)
        last_run_text = _fmt_iso(last_run_dt, str(last_run_raw) if last_run_raw else "-")
        exit_code = raw_entry.get("exit_code")
        age_text = _format_job_age(now - last_run_dt) if last_run_dt is not None else "-"
        print(
            f"{job_name:<{job_width}}{last_run_text:<22}{'-' if exit_code is None else str(exit_code):>6}  {age_text}"
        )
        if exit_code not in (None, 0) and raw_entry.get("succeeded") is not True:
            failed_jobs.append((job_name, exit_code))

    in_game_window = (
        nearest_kickoff_utc is not None
        and (nearest_kickoff_utc - now) <= timedelta(minutes=90)
        and (now - nearest_kickoff_utc) <= timedelta(hours=4)
    )
    heartbeat_rules = [("NFLData_DailyBackfillAndSync", timedelta(hours=26), "26h", "")]
    if in_game_window:
        heartbeat_rules.append(("NFLData_BronzeCapture", timedelta(minutes=30), "30m", " during active game window"))
    for name, max_age, window_label, ctx_label in heartbeat_rules:
        raw = entries.get(name)
        last_ok = _entry_last_success_utc(raw) if isinstance(raw, dict) else None
        if last_ok is None or (now - last_ok) > max_age:
            detail = f" (last success {_format_job_age(now - last_ok)} ago)" if last_ok is not None else ""
            print(f"  WARN {name} heartbeat stale{ctx_label}: no success within {window_label}{detail}")
    for job_name, exit_code in failed_jobs:
        print(f"  WARN {job_name} last run exited with code {exit_code}")


type _LayerState = (
    store.CoreState
    | store.FeaturesState
    | store.ProjectionsState
    | store.MarketsSilverState
    | store.MarketSignalsState
    | silver_dfs.DfsSilverState
)


def _print_layer_status[T: _LayerState](
    lake: store.LakeStore,
    layer: str,
    table_label: str,
    table_names: Sequence[str],
    load_state: Callable[[], T | None],
    find_damage: Callable[[store.LakeStore], str | None],
    was_built_by_this_code: Callable[[T], bool],
    load_quality_report: Callable[[], store.QualityReport | None],
    upstream_layer: str,
    *,
    upstream_file_label: str = "",
    list_changed_inputs: Callable[[store.LakeStore, T], list[str]] | None = None,
    needs_rebuild: Callable[[store.LakeStore], str | None] | None = None,
    upstream_damage: str | None = None,
    code_mismatch_subject: str = "nfl_lake code",
) -> str | None:
    build_cmd = layer.replace("/", " build ").replace("_", "-")
    quality_path = lake.manifest_dir / (
        "quality_report.json" if layer == "silver/nfl" else f"{layer.split('/')[1]}_quality_report.json"
    )
    try:
        state = load_state()
    except ValueError:
        state = None
    damage = find_damage(lake)
    if state is not None:
        width = max(len(table_label), *(len(name) for name in table_names)) + 2
        print(f"\n{table_label:<{width}}{'files':>6}{'rows':>12}")
        for name in table_names:
            rec = state.tables.get(name)
            row = f"{0:>6}{0:>12}  (missing)" if rec is None else f"{len(rec.files):>6}{rec.rows:>12,}"
            print(f"{name:<{width}}{row}")
        print(f"{layer} built {state.built_at} by {state.run_id}")
    elif damage is not None:
        print()
    if damage is not None:
        print(f"{layer} needs repair: {damage}; run {build_cmd}")
    if state is not None:
        if (
            list_changed_inputs is not None
            and upstream_damage is None
            and (changed := list_changed_inputs(lake, state))
        ):
            print(
                f"{layer} is behind {upstream_layer}: {len(changed)} {upstream_file_label} file(s) changed since "
                f"({batch_ingest.format_name_sample(changed)}); run {build_cmd}"
            )
        if not was_built_by_this_code(state):
            what_changes = "" if upstream_damage is not None else f"; {build_cmd} --dry-run shows what changes"
            print(f"{layer} was built by other {code_mismatch_subject} than this checkout's{what_changes}")
        if (
            needs_rebuild is not None
            and damage is None
            and (reason := needs_rebuild(lake)) is not None
            and reason != f"{layer} code changed"
        ):
            print(f"{layer} is behind {upstream_layer}: {reason}; run {build_cmd}")
        try:
            qr = load_quality_report()
        except ValueError as error:
            print(f"{layer} quality: {error}")
        else:
            if qr is None or qr.run_id != state.run_id:
                print(f"{layer} quality: no quality report for this {layer} build; the next {build_cmd} writes one")
            else:
                warnings = [check for check in qr.checks if check.failure_count]
                print(
                    f"quality of the published {layer} build: {len(qr.checks)} checks, "
                    f"{len(warnings)} warning(s); see {quality_path}"
                )
                for check in warnings:
                    print(f"  WARN {check.name} ({check.failure_count} failing): {check.description}")
    return damage


def _warn_unplayed_projections_without_injuries(lake: store.LakeStore) -> None:
    proj_path = lake.gold_projections_dir / "player_game_projections.parquet"
    feat_path = lake.gold_features_dir / "player_game_features.parquet"
    if not proj_path.is_file() or not feat_path.is_file():
        return
    connection = open_utc_duckdb()
    try:
        unplayed_rows, with_status = connection.sql(
            f"SELECT count(*), count_if(p.report_status IS NOT NULL) "
            f"FROM read_parquet('{sql_path(proj_path)}') p "
            f"JOIN read_parquet('{sql_path(feat_path)}') f USING (game_id, gsis_id) WHERE NOT f.is_played"
        ).fetchall()[0]
    except duckdb.Error:
        return
    finally:
        connection.close()
    if int(unplayed_rows) > 0 and int(with_status) == 0:
        print(
            f"  WARNING: gold/projections has {int(unplayed_rows)} unplayed rows with 0 injury designations (report_status)"
        )


def _print_build_summary(
    summary: silver_nfl.BuildSummary
    | silver_markets.SilverMarketsBuildSummary
    | market_signals.MarketSignalsBuildSummary
    | silver_dfs.DfsSilverBuildSummary,
    layer: str,
    table_label: str,
) -> None:
    print(f"{summary.run_id}: ok" if summary.published else f"{summary.run_id}: ok (dry run, nothing published)")
    is_nfl_build = isinstance(summary, silver_nfl.BuildSummary)
    row_counts = summary.row_counts_by_table if is_nfl_build else summary.table_rows
    report = summary.report if is_nfl_build else summary.check_report
    width = max([len(table_label), *(len(name) for name in row_counts)]) + 2
    for table_name, row_count in row_counts.items():
        print(f"  {layer}/{table_name:<{width}}{row_count:>11,} rows")
    print(f"  checks: {len(report.outcomes)} run, 0 errors, {len(report.warnings)} warning(s)")
    for warning in report.warnings:
        print(f"  WARN {nfl_checks.format_check_outcome(warning)}")
    changes = summary.changes if is_nfl_build else (list(summary.table_changes.values()) or None)
    if changes is None:
        if is_nfl_build:
            print(f"  no published {table_label}s to compare with")
    else:
        print(f"  against the {table_label}s published before:")
        for table_change in changes:
            print(f"    {format_table_change(table_change)}")


def _cmd_silver_build_nfl(args: argparse.Namespace) -> None:
    lake = _open_lake()
    try:
        summary = silver_nfl.build_silver_nfl_tables(lake, dry_run=args.dry_run)
    except silver_nfl.CoreBuildDeferred as deferred:
        _report_deferral_or_exit_on_core_damage(lake, deferred, [])
        raise SystemExit(EXIT_DEFERRED) from None
    _print_build_summary(summary, "silver/nfl", "silver/nfl table")


def _make_build_cmd(build_fn: Callable[..., Any], layer: str, table_label: str) -> Callable[[argparse.Namespace], None]:
    def _cmd(args: argparse.Namespace) -> None:
        _print_build_summary(build_fn(_open_lake(), dry_run=args.dry_run), layer, table_label)

    return _cmd


def _cmd_gold_compare_vendor(args: argparse.Namespace) -> None:
    report = vendor_comparison.compare_lake_vs_vendor_projections(
        _open_lake(),
        vendor_path=args.vendor_path,
        slates_path=args.slates_path,
        main_slate_only=not args.all_slates,
        use_final_pre_kickoff=args.final_pre_kickoff,
    )
    print(
        json.dumps(asdict(report), indent=2) if args.json else vendor_comparison.format_vendor_comparison_report(report)
    )


def _cmd_markets_refresh(args: argparse.Namespace) -> None:
    lake, sources = _open_lake(), args.sources or ["bovada"]
    if args.dry_run:
        print(f"dry run: would capture snapshot for sources={','.join(sources)} and compact including open UTC hour")
    else:
        capture = stream_runner.run_capture(
            lake,
            auto=False,
            job="snapshot",
            sources=sources,
            streams_catalog_path=args.streams_catalog,
            watchlist_path=args.watchlist,
        )
        _print_capture_summary(capture)
        _exit_on_stream_errors(capture.has_errors, capture.outcomes, "capture_status", "markets refresh capture")
        if skipped := [
            f"markets refresh capture {o.source_name}: skipped ({o.capture_status}: {o.detail or o.capture_status})"
            for o in capture.outcomes
            if o.capture_status in {"cooldown", "locked", "disabled", "not_due"}
        ]:
            _exit_with_errors(skipped)
        compact = stream_runner.run_compact(lake, include_open_hour=True)
        print(
            f"{compact.run_id}: compact ok (hours={','.join(compact.compacted_hours) or '-'}, "
            f"files={len(compact.written_files)}, include_open_hour=True)"
        )
    _print_build_summary(
        silver_markets.build_silver_markets_tables(lake, dry_run=args.dry_run), "silver/markets", "silver/markets table"
    )
    if args.dry_run and not silver_market_checks.resolve_table_parquet_files(lake.silver_markets_dir, "market_quote"):
        print("dry run: gold/market_signals would build after silver/markets publishes")
        return
    _print_build_summary(
        market_signals.build_market_signals_tables(lake, dry_run=args.dry_run),
        "gold/market_signals",
        "market signals table",
    )


def _cmd_sync(args: argparse.Namespace) -> None:
    catalog, lake, source, names = _prepare_ingest(args, None)
    update_errors: list[str] = []
    update_summary = None
    try:
        update_summary = batch_ingest.run_update(
            catalog,
            source,
            lake,
            dataset_names=names,
            accept_schema_change=args.accept_schema_change,
            dry_run=args.dry_run,
            workers=args.workers,
        )
    except batch_ingest.UpdateFailed as error:
        update_summary, update_errors = error.summary, [*error.errors, _publish_outcome(error, by_ingest=True)]
    except batch_source.SourceError as error:
        update_errors = [str(error)]

    def _fail_layer(layer: str, layer_errors: Sequence[str]) -> NoReturn:
        _exit_with_errors([*update_errors, *layer_errors, f"nothing was published; the {layer} layer is unchanged"])

    gold_sync_layers = (
        (
            "gold/features",
            "feature",
            gold_features,
            lake.load_features_state,
            "the silver/nfl build changes a file of a Silver NFL table they are built from",
        ),
        (
            "gold/projections",
            "projection",
            gold_projections,
            lake.load_projections_state,
            "the gold/features build changes a feature file they are built from",
        ),
    )
    core_deferred: silver_nfl.CoreBuildDeferred | None = None
    with store.use_sha256_cache(lake.root_dir, read_only=args.dry_run or lake.read_only):
        if args.dry_run:
            if update_summary is not None:
                _print_dry_run_update(update_summary)
                update_errors.extend(update_summary.plan_errors)
            update_would_publish = update_summary is not None and bool(update_summary.published_file_ids)
            rebuild_reason = silver_nfl.silver_nfl_needs_rebuild(lake, after_recovery=True)
            if update_would_publish:
                print(
                    "silver/nfl: would rebuild (clean files would change), or wait if a recent game has not reached every feed"
                )
            elif rebuild_reason is not None:
                try:
                    silver_nfl.check_clean_readiness(lake)
                except silver_nfl.CoreBuildDeferred as deferred:
                    core_deferred = deferred
                    print(f"silver/nfl: would wait for recent games to reach every feed ({rebuild_reason})")
                    _report_deferral_or_exit_on_core_damage(lake, deferred, update_errors, after_recovery=True)
                except silver_nfl.CoreBuildFailed as core_error:
                    _fail_layer("silver/nfl", core_error.errors)
                else:
                    print(f"silver/nfl: would rebuild ({rebuild_reason})")
            elif silver_nfl.find_silver_nfl_damage(lake) is not None:
                print("silver/nfl: up to date once silver build nfl puts back silver/nfl/ from _silver_nfl_backup/")
            else:
                print("silver/nfl: up to date")

            upstream_would_rebuild = update_would_publish or (rebuild_reason is not None and core_deferred is None)
            for layer, lbl, mod, load_st, upstream_cond in gold_sync_layers:
                pfx = f"{lbl}s"
                damage, layer_would_rebuild = getattr(mod, f"find_{pfx}_damage")(lake), False
                if damage is not None or load_st() is not None:
                    if (reason := getattr(mod, f"{pfx}_needs_rebuild")(lake, after_recovery=True)) is not None:
                        print(f"{layer}: would rebuild ({reason})")
                        layer_would_rebuild = True
                    elif upstream_would_rebuild:
                        print(f"{layer}: would rebuild if {upstream_cond}")
                        layer_would_rebuild = True
                    elif damage is not None:
                        print(
                            f"{layer}: up to date once {layer.replace('/', ' build ')} puts back {layer}/ from _{layer.replace('/', '_')}_backup/"
                        )
                    else:
                        print(f"{layer}: up to date")
                upstream_would_rebuild = layer_would_rebuild
            _exit_after_sync(update_errors, core_deferred)
            return

        if update_summary is not None:
            _print_update_summary(update_summary, lake, failed=bool(update_errors))
        rebuild_reason = silver_nfl.silver_nfl_needs_rebuild(lake)
        if rebuild_reason is not None or (update_summary is not None and update_summary.published_file_ids):
            print(f"silver/nfl: rebuilding ({rebuild_reason or 'clean files changed'})")
            try:
                _print_build_summary(silver_nfl.build_silver_nfl_tables(lake), "silver/nfl", "silver/nfl table")
            except silver_nfl.CoreBuildDeferred as deferred:
                _report_deferral_or_exit_on_core_damage(lake, deferred, update_errors)
                core_deferred = deferred
            except silver_nfl.CoreBuildFailed as core_error:
                _fail_layer("silver/nfl", core_error.errors)
        else:
            print("silver/nfl: up to date")

        for layer, lbl, mod, load_st, _ in gold_sync_layers:
            pfx = f"{lbl}s"
            if getattr(mod, f"find_{pfx}_damage")(lake) is not None or load_st() is not None:
                if (reason := getattr(mod, f"{pfx}_needs_rebuild")(lake)) is not None:
                    print(f"{layer}: rebuilding ({reason})")
                    try:
                        _print_build_summary(getattr(mod, f"build_{lbl}_tables")(lake), layer, f"{lbl} table")
                    except silver_nfl.BuildFailed as layer_error:
                        _fail_layer(layer, layer_error.errors)
                else:
                    print(f"{layer}: up to date")
        _exit_after_sync(update_errors, core_deferred)


def _verify_derived_layers(
    lake: store.LakeStore, *, deep: bool, snapshot: bool, include_clean_cross_checks: bool = True
) -> tuple[int, list[str]]:
    checked_file_count, errors = silver_nfl.verify_silver_nfl_tables(
        lake, deep=deep, snapshot=snapshot, include_clean_cross_checks=include_clean_cross_checks
    )
    if (
        not errors
        and not snapshot
        and not deep
        and (core_damage := silver_nfl.find_silver_nfl_damage(lake)) is not None
    ):
        errors.append(f"silver/nfl needs repair: {core_damage}; run silver build nfl")
    if errors:
        return checked_file_count, errors
    for verifier in (
        gold_features.verify_feature_tables,
        gold_projections.verify_projection_tables,
        silver_markets.verify_silver_markets_tables,
        silver_dfs.verify_silver_dfs_tables,
        market_signals.verify_market_signals_tables,
    ):
        layer_checked, layer_errors = verifier(lake, deep=deep, snapshot=snapshot)
        checked_file_count += layer_checked
        errors.extend(layer_errors)
        if errors:
            break
    return checked_file_count, errors


def _note_derived_layers_skipped(lake: store.LakeStore) -> None:
    if lake.silver_nfl_dir.exists() or lake.gold_features_dir.exists() or lake.gold_projections_dir.exists():
        print(
            "NOTE silver/nfl, gold/features, and gold/projections tables skipped because --datasets was given; "
            "run `verify` without --datasets to check them",
            file=sys.stderr,
        )


def _cmd_verify(args: argparse.Namespace) -> None:
    catalog, lake = batch_catalog.load_catalog(args.catalog), _open_lake()

    def _run(
        target: store.LakeStore, *, check_clean: bool, deep_clean: bool, snapshot: bool, cross_checks: bool
    ) -> tuple[int, list[str]]:
        checked, errs = 0, []
        if check_clean:
            v = batch_ingest.verify_lake(catalog, target, args.datasets, deep_clean)
            checked, errs = v.checked_file_count, list(v.errors)
        if args.datasets is None and not errs:
            dc, de = _verify_derived_layers(
                target, deep=args.deep, snapshot=snapshot, include_clean_cross_checks=cross_checks
            )
            checked, errs = checked + dc, [*errs, *de]
        elif args.datasets is not None:
            _note_derived_layers_skipped(target)
        return checked, errs

    if args.snapshot is not None:
        snap = lake.verify_snapshot(args.snapshot)
        if snap.errors:
            _exit_with_errors(snap.errors)
        target = lake.snapshot_store(args.snapshot)
        with store.use_sha256_cache(target.root_dir, bypass_cache=True, read_only=True):
            if target.clean_dir.exists():
                has_clean = (target.manifest_dir / "ingest_manifest.json").exists() or args.datasets is not None
                checked, errors = _run(
                    target, check_clean=has_clean, deep_clean=False, snapshot=True, cross_checks=True
                )
            elif args.datasets is not None:
                _exit_with_errors(
                    [
                        f"snapshot {args.snapshot!r} is a lean snapshot and omits bronze/nflverse/clean; "
                        + f"run verify --snapshot {args.snapshot} without --datasets"
                    ]
                )
            elif (
                (core_state := target.load_core_state()) is not None
                and snap.record is not None
                and core_state.clean_inputs != snap.record.bronze_clean_checksums
            ):
                _exit_with_errors(
                    [
                        f"snapshot {args.snapshot!r}: manifest/core_state.json clean_inputs do not match "
                        + "snapshot.json bronze_clean_checksums"
                    ]
                )
            else:
                checked, errors = _run(target, check_clean=False, deep_clean=False, snapshot=True, cross_checks=False)
        if errors:
            _exit_with_errors(errors)
        print(f"verified snapshot {args.snapshot} ({max(checked, snap.checked_file_count)} file(s)): ok")
        return

    with store.use_sha256_cache(lake.root_dir, bypass_cache=args.deep, read_only=lake.read_only):
        checked, errors = _run(lake, check_clean=True, deep_clean=args.deep, snapshot=False, cross_checks=True)
    if errors:
        _exit_with_errors(errors)
    print(f"verified {checked} file(s): ok")


def _print_migration_summary(summary: lake_migrate.MigrationSummary) -> None:
    prefix = "dry run: " if summary.dry_run else ""
    if summary.already_migrated:
        print(f"{prefix}{summary.root_dir} is already in medallion layout")
        return
    print(f"{prefix}{'would migrate' if summary.dry_run else 'migrated'} {summary.root_dir}")
    for legacy_rel, medallion_rel in summary.moved_directories:
        print(f"  move {legacy_rel}/ -> {medallion_rel}/")
    for label, items in (
        ("create {}/", summary.created_directories),
        ("rewrite manifest/{}", summary.rewritten_manifests),
        ("migrate snapshot {}", summary.migrated_snapshots),
    ):
        for item in items:
            print(f"  {label.format(item)}")


def _cmd_migrate(args: argparse.Namespace) -> None:
    _print_migration_summary(lake_migrate.migrate(_open_lake(), dry_run=args.dry_run))


def _try_unlink(path: Path) -> bool:
    try:
        path.unlink()
    except FileNotFoundError:
        return False
    return True


def _cmd_unlock(args: argparse.Namespace) -> None:
    lake = _open_lake()
    if args.resource is not None:
        lake.lock_takeover_path(args.resource).unlink(missing_ok=True)
        lock_file = lake.lock_path(args.resource)
        print(f"removed {lock_file}" if _try_unlink(lock_file) else f"no {args.resource} lock to remove")
        return

    removed: list[Path] = []
    if lake.locks_dir.is_dir():
        for takeover_path in sorted(lake.locks_dir.glob("*.lock.takeover")):
            takeover_path.unlink(missing_ok=True)
        removed.extend(lf for lf in sorted(lake.locks_dir.glob("*.lock")) if _try_unlink(lf))
    (lake.root_dir / ".lake.lock.takeover").unlink(missing_ok=True)
    if _try_unlink(legacy_lock := lake.root_dir / ".lake.lock"):
        removed.append(legacy_lock)

    for msg in [f"removed {lf}" for lf in removed] if removed else ["no lock to remove"]:
        print(msg)


def _cmd_query(args: argparse.Namespace) -> None:
    sql = args.file.read_text(encoding="utf-8") if args.file is not None else args.sql
    with lake_query.connect_lake(_open_lake().root_dir, snapshot=args.snapshot) as connection:
        print(lake_query.format_query_result(lake_query.run_read_only_query(connection, sql), args.format))


def _cmd_profile(args: argparse.Namespace) -> None:
    with lake_query.connect_lake(_open_lake().root_dir, snapshot=args.snapshot) as connection:
        print(
            lake_query.format_table_profile(
                lake_query.profile_table(connection, args.table, args.columns or None), args.format
            )
        )


def _cmd_snapshot_create(args: argparse.Namespace) -> None:
    record = _open_lake().create_snapshot(name=args.name, note=args.note)
    print(f"{record.snapshot_id}: ok ({record.file_count} file(s), {record.total_bytes} bytes)")


def _cmd_snapshot_list(_args: argparse.Namespace) -> None:
    listing = _open_lake().list_snapshots()
    if records := listing.records:
        id_w = max(len("snapshot_id"), *(len(r.snapshot_id) for r in records)) + 2
        run_w = max(len("core_run_id"), *(len(r.core_run_id or "") for r in records)) + 2
        print(f"{'snapshot_id':<{id_w}}{'created_at':<22}{'files':>6}  {'core_run_id':<{run_w}}note")
        for r in records:
            print(
                f"{r.snapshot_id:<{id_w}}{r.created_at:<22}{r.file_count:>6}  {r.core_run_id or '':<{run_w}}{r.note or ''}"
            )
    elif not listing.unreadable:
        print("no snapshots")
    if listing.unreadable:
        _exit_with_errors(
            [f"snapshots/{name} is not listed: {problem}" for name, problem in sorted(listing.unreadable.items())]
        )


def _cmd_snapshot_verify(args: argparse.Namespace) -> None:
    verification = _open_lake().verify_snapshot(args.snapshot_id)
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
        sources_help: str | None = None,
    ) -> argparse.ArgumentParser:
        cmd = target.add_parser(name, help=help_text, allow_abbrev=False)
        cmd.set_defaults(handler=handler)
        if uses_catalog:
            cmd.add_argument("--catalog", default="catalog/datasets.yml", help="Path to the dataset catalog.")
        if dry_run_help is not None:
            cmd.add_argument("--dry-run", action="store_true", help=dry_run_help)
        if stream_catalog:
            for flag, name_lbl in (("--streams-catalog", "streams"), ("--watchlist", "watchlist")):
                cmd.add_argument(
                    flag,
                    type=Path,
                    default=None,
                    help=f"Path to the {name_lbl} catalog. Default: catalog/{name_lbl}.yml.",
                )
        if sources_help is not None:
            cmd.add_argument("--sources", type=_parse_source_names, default=None, help=sources_help)
        return cmd

    def add_ingest_flags(cmd: argparse.ArgumentParser, *, full: bool = False) -> None:
        if full:
            cmd.add_argument("--datasets", type=_parse_dataset_names, help="Comma-separated datasets. Default: all.")
        cmd.add_argument("--skip", type=_parse_dataset_names, help="Comma-separated dataset names to skip.")
        if full:
            cmd.add_argument("--seasons", type=parse_season_filter, help="Seasons: 2026, 2015-2026 or 2024,2026.")
        noun = "files" if full else "clean files"
        cmd.add_argument("--accept-schema-change", action="store_true", help=f"Publish {noun} after schema changes.")
        cmd.add_argument("--workers", type=_parse_workers, default=8, help="Parallel downloads (1-16).")

    def add_query_output_args(cmd: argparse.ArgumentParser, snapshot_help: str) -> None:
        cmd.add_argument("--format", choices=("table", "csv", "json"), default="table", help="Output format.")
        cmd.add_argument("--snapshot", help=snapshot_help)

    bronze_subs = add_group(
        subparsers, "bronze", "bronze_command", "Ingest batch datasets and capture/compact/backfill streams."
    )
    add_ingest_flags(
        add_command(
            bronze_subs,
            "ingest",
            _cmd_bronze_ingest,
            "Fetch changed upstream batch datasets, apply clean contracts, and publish passing datasets.",
            uses_catalog=True,
            dry_run_help="Show what would be fetched and published, and change nothing.",
        ),
        full=True,
    )
    bronze_capture = add_command(
        bronze_subs,
        "capture",
        _cmd_bronze_capture,
        "Capture NFL market streams into the SQLite spool on kickoff-aware cadence or for an explicit job.",
        stream_catalog=True,
        sources_help="Comma-separated stream sources (e.g. bovada,kalshi,polymarket). Default: all enabled.",
    )
    capture_mode_group = bronze_capture.add_mutually_exclusive_group(required=True)
    capture_mode_group.add_argument("--auto", action="store_true", help="Run kickoff-aware due capture jobs.")
    capture_mode_group.add_argument("--job", choices=("catalog", "snapshot", "depth"), help="Explicit capture job.")
    bronze_compact = add_command(bronze_subs, "compact", _cmd_bronze_compact, "Compact closed spool hours to Parquet.")
    bronze_compact.add_argument("--include-open-hour", action="store_true", help="Include the current open UTC hour.")
    add_command(
        bronze_subs,
        "backfill",
        _cmd_bronze_backfill,
        "Run incremental historical backfill for configured NFL market streams.",
        stream_catalog=True,
        sources_help="Comma-separated stream sources (e.g. kalshi,polymarket). Default: all enabled.",
    )

    silver_build = add_group(
        add_group(subparsers, "silver", "silver_command", "Build normalized Silver tables."),
        "build",
        "silver_build_target",
        "Build a Silver layer domain.",
    )
    gold_subs = add_group(
        subparsers, "gold", "gold_command", "Build derived Gold feature, projection, and signal tables."
    )
    gold_build = add_group(gold_subs, "build", "gold_build_target", "Build a Gold layer table set.")
    for target_subs, layer, name, fn, lbl, help_txt in (
        (silver_build, "silver/nfl", "nfl", None, "silver/nfl table", "Build normalized Silver NFL tables."),
        (
            silver_build,
            "silver/markets",
            "markets",
            silver_markets.build_silver_markets_tables,
            "silver/markets table",
            "Build normalized Silver Market tables.",
        ),
        (
            silver_build,
            "silver/dfs",
            "dfs",
            silver_dfs.build_silver_dfs_tables,
            "silver/dfs table",
            "Build normalized Silver DFS tables.",
        ),
        (
            gold_build,
            "gold/features",
            "features",
            gold_features.build_feature_tables,
            "feature table",
            "Build pre-kickoff Gold feature tables.",
        ),
        (
            gold_build,
            "gold/projections",
            "projections",
            gold_projections.build_projection_tables,
            "projection table",
            "Build walk-forward Gold projection tables.",
        ),
        (
            gold_build,
            "gold/market_signals",
            "market-signals",
            market_signals.build_market_signals_tables,
            "market signals table",
            "Build pre-kickoff Gold market signal tables.",
        ),
    ):
        handler = _cmd_silver_build_nfl if fn is None else _make_build_cmd(fn, layer, lbl)
        add_command(target_subs, name, handler, help_txt, dry_run_help=f"Build and check {layer}, publishing nothing.")

    compare_vendor = add_command(
        gold_subs,
        "compare-vendor",
        _cmd_gold_compare_vendor,
        "Compare Gold projections against silver/dfs or external vendor projections.",
    )
    compare_vendor.add_argument("--vendor-path", type=Path, default=None, help="Optional vendor parquet/CSV path.")
    compare_vendor.add_argument("--slates-path", type=Path, default=None, help="Optional slates parquet path.")
    compare_vendor.add_argument("--all-slates", action="store_true", help="Include non-main Classic slates.")
    compare_vendor.add_argument("--final-pre-kickoff", action="store_true", help="Use final_pre_kickoff_projection.")
    compare_vendor.add_argument("--json", action="store_true", help="Emit JSON output.")

    markets_subs = add_group(subparsers, "markets", "markets_command", "Run end-to-end NFL market refresh workflows.")
    add_command(
        markets_subs,
        "refresh",
        _cmd_markets_refresh,
        "Capture a fresh market snapshot, compact including the current open UTC hour, and rebuild Silver and Gold markets.",
        dry_run_help="Preview Silver and Gold market rebuilds without capturing, compacting, or publishing.",
        stream_catalog=True,
        sources_help="Comma-separated stream source names to capture before rebuilding. Default: bovada.",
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
