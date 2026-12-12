"""Unified derived-layer lifecycle: damage detection, rebuild staleness, verification, and atomic publish."""

from __future__ import annotations

import os
import shutil
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Literal

import duckdb
import polars as pl

from nfl_lake.platform.changes import TableChange, compare_table
from nfl_lake.platform.sql import json_scalar, open_utc_duckdb, sql_path
from nfl_lake.platform.store import (
    CheckResultRecord,
    CoreTableRecord,
    LakeStore,
    QualityReport,
    TableChangeRecord,
    TableQualityRecord,
    format_utc_iso,
    hash_files_sha256,
    publish_layer,
    recover_interrupted_layer_publish,
    recovery_restores_recorded_layer,
    use_sha256_cache,
    utc_now,
)
from nfl_lake.silver.nfl.checks import CheckOutcome, CheckReport, DataCheck, format_check_outcome, run_checks


@dataclass(frozen=True)
class LayerInputSpec:
    """Upstream input descriptor for staleness detection and verify parity."""

    name: str
    list_changed: Callable[[LakeStore, Any], list[str]]
    has_inputs: Callable[[LakeStore], bool] | None = None
    snapshot_optional_dir: Callable[[LakeStore], Path] | None = None
    skip_in_rebuild_if_upstream_damaged: Callable[[LakeStore, bool], bool] | None = None
    error_name: str | None = None


@dataclass(frozen=True)
class LayerSpec:
    """Static configuration for damage, rebuild, verification, and atomic publish across all derived layers."""

    layer_key: str
    layer_name: str
    state_filename: str
    report_filename: str
    build_command: str
    table_heading: str
    table_keys: Mapping[str, tuple[str, ...]]
    load_state_fn: Callable[[LakeStore], Any]
    save_state_fn: Callable[[LakeStore, Any], None]
    load_report_fn: Callable[[LakeStore], QualityReport | None]
    save_report_fn: Callable[[LakeStore, QualityReport], None]
    code_sha256_fn: Callable[[], str]
    input_specs: tuple[LayerInputSpec, ...] = ()
    partitioned_tables: Mapping[str, str] = field(default_factory=dict)
    was_built_by_this_code_fn: Callable[[Any], bool] | None = None
    require_state_if_files_exist: bool = True
    forbid_legacy_single_file: bool = False
    only_if_primary_inputs_exist: bool = False
    damage_check_mode: Literal["exists", "row_count", "sha256"] = "sha256"
    register_views_in_verify: bool = False
    upstream_layer_name: str = ""
    upstream_file_kind: str = "input"
    code_mismatch_subject: str = "nfl_lake code"

    @property
    def lock_resource(self) -> str:
        return self.layer_name.replace("/", "_")

    @property
    def table_names(self) -> tuple[str, ...]:
        return tuple(self.table_keys)

    def output_dir(self, lake: LakeStore) -> Path:
        return lake.root_dir / self.layer_name

    def backup_dir(self, lake: LakeStore) -> Path:
        return lake.root_dir / f"_{self.lock_resource}_backup"


@dataclass(frozen=True)
class StagedLayerTables:
    """Staged table metadata and callbacks produced before validation and atomic publish."""

    table_rows: dict[str, int]
    table_records: dict[str, CoreTableRecord]
    make_state: Callable[[str, str, dict[str, CoreTableRecord]], Any]
    post_publish: Callable[[str], None] | None = None
    known_file_rows: Mapping[Path, int] = field(default_factory=dict)
    dirty_view_paths: Mapping[str, Sequence[Path]] | None = None


@dataclass(frozen=True)
class LayerBuildSummary:
    """Result summary shared by Silver Markets, Silver DFS, and Gold Market Signals builds."""

    run_id: str
    published: bool
    dry_run: bool
    table_rows: dict[str, int]
    check_report: CheckReport
    table_changes: dict[str, TableChange]
    recovery_note: str | None = None


def resolve_table_parquet_files(folder: Path, table_name: str) -> list[Path]:
    """Return sorted Parquet files for `table_name` (directory-partitioned or legacy single-file)."""
    table_dir = folder / table_name
    if table_dir.is_dir():
        files = sorted(path for path in table_dir.glob("*.parquet") if path.is_file())
        if files:
            return files
    single = folder / f"{table_name}.parquet"
    return [single] if single.is_file() else []


def resolve_table_parquet_source(folder: Path, table_name: str) -> Path | None:
    """Return DuckDB `read_parquet` source (glob for directory-partitioned table, else single file)."""
    table_dir = folder / table_name
    if table_dir.is_dir() and any(path.is_file() for path in table_dir.glob("*.parquet")):
        return table_dir / "*.parquet"
    single = folder / f"{table_name}.parquet"
    return single if single.is_file() else None


def register_layer_views(
    connection: duckdb.DuckDBPyConnection,
    spec: LayerSpec,
    folder: Path,
    error_type: type[Exception],
    *,
    table_names: Sequence[str] | None = None,
    dirty_view_paths: Mapping[str, Sequence[Path]] | None = None,
) -> None:
    """Create `<lock_resource>.<table>` DuckDB views over Parquet files in `folder`."""
    schema = spec.lock_resource
    connection.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    for table_name in spec.table_names if table_names is None else table_names:
        if dirty_view_paths is not None and table_name in dirty_view_paths:
            if paths := dirty_view_paths[table_name]:
                file_list = ", ".join(f"'{sql_path(p)}'" for p in paths)
                view_sql = f"SELECT * FROM read_parquet([{file_list}], union_by_name=true)"
            else:
                pq_files = resolve_table_parquet_files(folder, table_name)
                if not pq_files:
                    raise error_type(f"{spec.layer_name}/{table_name}: no parquet file(s) found in {folder}")
                view_sql = f"SELECT * FROM read_parquet('{sql_path(pq_files[0])}', union_by_name=true) WHERE false"
        else:
            pq_source = resolve_table_parquet_source(folder, table_name)
            if pq_source is None:
                raise error_type(f"{spec.layer_name}/{table_name}: no parquet file(s) found in {folder}")
            view_sql = f"SELECT * FROM read_parquet('{sql_path(pq_source)}', union_by_name=true)"
        connection.execute(f"CREATE OR REPLACE VIEW {schema}.{table_name} AS {view_sql}")


def layer_was_built_by_this_code(spec: LayerSpec, state: Any) -> bool:
    """Return True when `state` matches this checkout's code (and any rules) fingerprint."""
    if spec.was_built_by_this_code_fn is not None:
        return spec.was_built_by_this_code_fn(state)
    return state.code_sha256 == spec.code_sha256_fn()


def list_changed_layer_inputs(
    lake: LakeStore,
    spec: LayerSpec,
    state: Any,
    *,
    snapshot: bool = False,
    after_recovery: bool = False,
    skip_damage_guard: bool = False,
) -> list[str]:
    """Return sorted upstream input paths whose current digest differs from `state`."""
    changed: set[str] = set()
    for inp in spec.input_specs:
        if snapshot and inp.snapshot_optional_dir is not None and not inp.snapshot_optional_dir(lake).exists():
            continue
        if (
            not skip_damage_guard
            and inp.skip_in_rebuild_if_upstream_damaged is not None
            and inp.skip_in_rebuild_if_upstream_damaged(lake, after_recovery)
        ):
            continue
        changed.update(inp.list_changed(lake, state))
    return sorted(changed)


def find_layer_damage(
    lake: LakeStore,
    spec: LayerSpec,
    *,
    after_recovery: bool = False,
    verify_hashes: bool | None = None,
    bypass_cache: bool = False,
) -> str | None:
    """Return a concise description if published `spec` tables are missing, untracked, or corrupt."""
    if after_recovery and recovery_restores_recorded_layer(lake, spec.layer_key):
        return None
    backup_dir, output_dir = spec.backup_dir(lake), spec.output_dir(lake)
    if not after_recovery and backup_dir.exists():
        return f"{backup_dir.name}/ left by an interrupted publish"
    if not output_dir.exists() and backup_dir.exists():
        return f"an interrupted {spec.layer_name} swap needs recovery"
    try:
        state = spec.load_state_fn(lake)
    except ValueError:
        return f"manifest/{spec.state_filename} is damaged"
    if state is None:
        if spec.require_state_if_files_exist and output_dir.exists() and any(output_dir.rglob("*.parquet")):
            return f"{spec.layer_name}/ holds files not recorded in manifest/{spec.state_filename}"
        return None

    recorded_files: set[str] = set()
    targets: list[tuple[str, str, Path, str, int]] = []
    for name in spec.table_names:
        record = state.tables.get(name)
        if record is None or not record.files:
            return f"manifest/{spec.state_filename} is missing {name}"
        part_prefix = spec.partitioned_tables.get(name)
        single_path = output_dir / f"{name}.parquet"
        single_rel = lake.relative_posix_path(single_path)
        table_dir = output_dir / name
        dir_has_parquets = table_dir.is_dir() and any(path.is_file() for path in table_dir.glob("*.parquet"))
        if part_prefix is not None:
            part_dir_rel = f"{spec.layer_name}/{name}/"
            is_partitioned_record = all(
                rel.startswith(f"{part_dir_rel}{part_prefix}_")
                and rel.endswith(".parquet")
                and "/" not in rel.removeprefix(part_dir_rel)
                for rel in record.files
            )
            if spec.forbid_legacy_single_file:
                if single_path.is_file() and dir_has_parquets:
                    return f"{spec.layer_name}/{name} has both single file and partitioned directory"
                if not (is_partitioned_record or set(record.files) == {single_rel}):
                    return f"{spec.state_filename} files do not match expected {spec.layer_name} tables"
            elif not is_partitioned_record:
                return f"{spec.state_filename} files for {name} do not match expected {part_dir_rel}"
        elif set(record.files) != {single_rel}:
            return f"manifest/{spec.state_filename} files for {name} do not match expected {spec.layer_name}/{name}.parquet"

        for rel, exp_sha in sorted(record.files.items()):
            target = lake.root_dir / rel
            if not target.is_file():
                return f"{rel} is missing or unreadable"
            targets.append((name, rel, target, exp_sha, record.rows))
        recorded_files.update(record.files)

    if output_dir.exists():
        for pq in sorted(output_dir.rglob("*.parquet")):
            if (rel := lake.relative_posix_path(pq)) not in recorded_files:
                return f"untracked file {rel}"

    mode = "sha256" if verify_hashes else spec.damage_check_mode
    if mode == "sha256" and targets:
        try:
            digests = hash_files_sha256(
                [t[2] for t in targets],
                lake_root=lake.root_dir,
                bypass_cache=bypass_cache,
                read_only=True,
            )
        except OSError:
            return f"{targets[0][1]} is missing or unreadable"
        for _, rel, target, exp_sha, _ in targets:
            if digests[target] != exp_sha:
                return f"{rel} does not match its recorded checksum"
    elif mode == "row_count":
        rows_by_table: dict[str, int] = {}
        recorded_by_table: dict[str, int] = {}
        for name, rel, target, _, recorded_rows in targets:
            try:
                actual_rows = int(pl.scan_parquet(target).select(pl.len()).collect().item())
            except OSError, pl.exceptions.PolarsError:
                return f"{rel} is missing or unreadable"
            rows_by_table[name] = rows_by_table.get(name, 0) + actual_rows
            recorded_by_table[name] = recorded_rows
        for name, actual_rows in rows_by_table.items():
            if actual_rows != recorded_by_table[name]:
                return f"{spec.layer_name}/{name} has {actual_rows} rows, recorded {recorded_by_table[name]}"
    return None


def layer_needs_rebuild(
    lake: LakeStore,
    spec: LayerSpec,
    *,
    after_recovery: bool = False,
    verify_hashes: bool | None = None,
) -> str | None:
    """Return a short reason why `spec` needs rebuilding, or None when intact and current."""
    if (
        damage := find_layer_damage(lake, spec, after_recovery=after_recovery, verify_hashes=verify_hashes)
    ) is not None:
        return damage
    state = spec.load_state_fn(lake)
    if state is None:
        if (
            spec.only_if_primary_inputs_exist
            and spec.input_specs
            and spec.input_specs[0].has_inputs is not None
            and not spec.input_specs[0].has_inputs(lake)
        ):
            return None
        return f"{spec.layer_name}/ has not been built yet"
    if spec.forbid_legacy_single_file:
        output_dir = spec.output_dir(lake)
        for name in spec.partitioned_tables:
            if (output_dir / f"{name}.parquet").is_file():
                return f"{spec.layer_name}/{name} uses legacy single-file layout"
    for inp in spec.input_specs:
        if inp.skip_in_rebuild_if_upstream_damaged is not None and inp.skip_in_rebuild_if_upstream_damaged(
            lake, after_recovery
        ):
            continue
        if changed := inp.list_changed(lake, state):
            return f"{len(changed)} {inp.name} file(s) changed"
    if not layer_was_built_by_this_code(spec, state):
        return f"{spec.layer_name} was built by other {spec.code_mismatch_subject}"
    return None


def verify_layer_tables(
    lake: LakeStore,
    spec: LayerSpec,
    *,
    deep: bool = False,
    snapshot: bool = False,
    skip_input_checks: bool = False,
    build_checks: Callable[[duckdb.DuckDBPyConnection, Any], Sequence[DataCheck]] | None = None,
    run_extra_checks: Callable[[duckdb.DuckDBPyConnection, Any], Sequence[CheckOutcome]] | None = None,
    format_check_errors: bool = False,
) -> tuple[int, list[str]]:
    """Verify published layer files, row counts, code/input freshness, and DuckDB checks against state."""
    with use_sha256_cache(lake.root_dir, bypass_cache=deep, read_only=True):
        output_dir, state = spec.output_dir(lake), spec.load_state_fn(lake)
        if state is None:
            if not snapshot and output_dir.exists() and any(output_dir.rglob("*.parquet")):
                return 0, [
                    (
                        f"{spec.layer_name}/ holds files that manifest/{spec.state_filename} does not record; "
                        f"run {spec.build_command}"
                    )
                ]
            return 0, []

        errors: list[str] = []
        checked_files = 0
        recorded_files: set[str] = set()
        deep_targets: list[tuple[str, Path, str]] = []
        for name in spec.table_names:
            record = state.tables.get(name)
            if record is None or not record.files:
                errors.append(
                    f"{spec.layer_name}/{name}: no files recorded in manifest/{spec.state_filename}; "
                    f"run {spec.build_command}"
                )
                continue
            recorded_files.update(record.files)
            for rel_path, expected_sha256 in sorted(record.files.items()):
                checked_files += 1
                target = lake.root_dir / rel_path
                if not target.is_file():
                    errors.append(f"{rel_path}: file is missing; run {spec.build_command} to rebuild it")
                elif deep:
                    deep_targets.append((rel_path, target, expected_sha256))
        if deep_targets:
            try:
                digests = hash_files_sha256(
                    [target for _, target, _ in deep_targets],
                    lake_root=lake.root_dir,
                    bypass_cache=True,
                    read_only=lake.read_only,
                )
            except OSError as error:
                errors.append(
                    f"{spec.layer_name}: file cannot be read ({type(error).__name__}); run {spec.build_command}"
                )
            else:
                for rel_path, target, expected_sha256 in deep_targets:
                    if digests[target] != expected_sha256:
                        errors.append(
                            f"{rel_path}: file no longer matches its recorded checksum; run {spec.build_command} to rebuild it"
                        )
        if output_dir.exists():
            for pq in sorted(output_dir.rglob("*.parquet")):
                if (rel_path := lake.relative_posix_path(pq)) not in recorded_files:
                    errors.append(f"{rel_path}: untracked file on disk; run {spec.build_command} to clean up")
        if errors:
            return checked_files, errors

        con = open_utc_duckdb()
        try:
            for name in spec.table_names:
                recorded_rows = state.tables[name].rows
                pq_source = resolve_table_parquet_source(output_dir, name)
                if pq_source is None:
                    errors.append(f"{spec.layer_name}/{name}: no parquet files found; run {spec.build_command}")
                    continue
                try:
                    actual_rows = int(
                        con.execute(
                            f"SELECT count(*) FROM read_parquet('{sql_path(pq_source)}', union_by_name=true)"
                        ).fetchall()[0][0]
                    )
                except duckdb.Error as error:
                    errors.append(f"{spec.layer_name}/{name}: cannot be read ({error}); run {spec.build_command}")
                    continue
                if actual_rows != recorded_rows:
                    errors.append(
                        f"{spec.layer_name}/{name}: has {actual_rows} rows, recorded {recorded_rows}; run {spec.build_command}"
                    )
            if errors:
                return checked_files, errors

            if not snapshot:
                if not layer_was_built_by_this_code(spec, state):
                    errors.append(
                        f"{spec.layer_name} was built at {state.built_at} by other {spec.code_mismatch_subject} "
                        f"than this checkout's; run {spec.build_command}"
                    )
                if not errors and spec.forbid_legacy_single_file:
                    for name in spec.partitioned_tables:
                        if (output_dir / f"{name}.parquet").is_file():
                            errors.append(
                                f"{spec.layer_name}/{name} uses legacy single-file layout; run {spec.build_command}"
                            )
            if not errors and not skip_input_checks:
                for inp in spec.input_specs:
                    if (
                        snapshot
                        and inp.snapshot_optional_dir is not None
                        and not inp.snapshot_optional_dir(lake).exists()
                    ):
                        continue
                    if changed := inp.list_changed(lake, state):
                        err_name = inp.error_name or inp.name
                        errors.append(
                            f"{spec.layer_name} was built at {state.built_at} from earlier {err_name} inputs "
                            f"({len(changed)} file(s) changed, such as {changed[0]}); run {spec.build_command}"
                        )
                        break
            if errors:
                return checked_files, errors

            if spec.register_views_in_verify:
                register_layer_views(con, spec, output_dir, ValueError)
            outcomes: list[CheckOutcome] = []
            if run_extra_checks is not None:
                outcomes.extend(run_extra_checks(con, state))
            elif build_checks is not None:
                outcomes.extend(run_checks(con, build_checks(con, state)).outcomes)
            report = CheckReport(outcomes=outcomes)
            if format_check_errors:
                errors.extend(format_check_outcome(outcome) for outcome in report.errors)
            else:
                errors.extend(
                    f"{spec.layer_name} check {e.name} failed ({e.failure_count} rows)" for e in report.errors
                )
        finally:
            con.close()
        return checked_files, errors


def assemble_quality_report(
    run_id: str,
    report: CheckReport,
    table_profiles: Mapping[str, TableQualityRecord],
    table_changes: Mapping[str, TableChange] | Sequence[TableChange] | None,
) -> QualityReport:
    """Assemble a persisted `QualityReport` from check outcomes, column profiles, and table diffs."""
    checks = [
        CheckResultRecord(
            name=outcome.name,
            severity=outcome.severity,
            description=outcome.description,
            failure_count=outcome.failure_count,
            sample_rows=[
                {col: json_scalar(val) for col, val in zip(outcome.columns, row, strict=True)}
                for row in outcome.sample_rows
            ],
        )
        for outcome in report.outcomes
    ]
    if table_changes is None:
        changes_record = None
    else:
        change_items = (
            table_changes.items()
            if isinstance(table_changes, Mapping)
            else ((change.table_name, change) for change in table_changes)
        )
        changes_record = {
            name: TableChangeRecord(**{k: v for k, v in asdict(change).items() if k != "table_name"})
            for name, change in change_items
        }
    return QualityReport(
        run_id=run_id,
        checks=checks,
        table_profiles=dict(table_profiles),
        table_changes=changes_record,
    )


def publish_staged_layer(
    lake: LakeStore,
    spec: LayerSpec,
    *,
    run_id: str,
    staged_dir: Path,
    state: Any,
    report: CheckReport,
    table_profiles: Mapping[str, TableQualityRecord],
    table_changes: Mapping[str, TableChange] | Sequence[TableChange] | None,
    error_type: type[Exception],
    make_error: Callable[[str], Exception] | None = None,
    post_publish: Callable[[], None] | None = None,
) -> None:
    """Build `QualityReport` and atomically publish `staged_dir` into `spec.output_dir(lake)`."""
    quality_report = assemble_quality_report(run_id, report, table_profiles, table_changes)
    publish_layer(
        staged_dir=staged_dir,
        published_dir=spec.output_dir(lake),
        backup_dir=spec.backup_dir(lake),
        save_state=lambda: spec.save_state_fn(lake, state),
        save_quality_report=lambda: spec.save_report_fn(lake, quality_report),
        build_error_type=error_type,
        layer_name=spec.layer_name,
        state_filename=spec.state_filename,
        make_error=make_error,
        post_publish=post_publish,
    )


def _files_identical(
    lake: LakeStore,
    pub_path: Path,
    stg_path: Path,
    prior_files: Mapping[str, str],
    staged_files: Mapping[str, str],
    output_dir: Path,
    staged_dir: Path,
) -> bool:
    try:
        if os.path.samefile(pub_path, stg_path):
            return True
    except OSError:
        pass
    pub_sha = prior_files.get(lake.relative_posix_path(pub_path))
    if pub_sha is None:
        return False
    stg_rel = lake.relative_posix_path(output_dir / stg_path.relative_to(staged_dir))
    return staged_files.get(stg_rel) == pub_sha


def compare_staged_table(
    con: duckdb.DuckDBPyConnection,
    lake: LakeStore,
    name: str,
    key_columns: Sequence[str],
    output_dir: Path,
    staged_dir: Path,
    prior_files: Mapping[str, str],
    staged_files: Mapping[str, str],
    known_file_rows: Mapping[Path, int],
) -> TableChange:
    """Compare staged vs published files for `name`, skipping byte-identical partitions."""
    pub_files = resolve_table_parquet_files(output_dir, name)
    stg_files = resolve_table_parquet_files(staged_dir, name)
    if not pub_files:
        return compare_table(con, name, key_columns, [], stg_files)
    pub_by_name = {path.name: path for path in pub_files}
    stg_by_name = {path.name: path for path in stg_files}
    skipped_names: set[str] = set()
    identical_rows = 0
    for file_name in sorted(pub_by_name.keys() & stg_by_name.keys()):
        pub_path, stg_path = pub_by_name[file_name], stg_by_name[file_name]
        if _files_identical(lake, pub_path, stg_path, prior_files, staged_files, output_dir, staged_dir):
            skipped_names.add(file_name)
            row_count = known_file_rows.get(stg_path)
            if row_count is None:
                row_count = int(con.sql(f"SELECT count(*) FROM read_parquet('{sql_path(stg_path)}')").fetchall()[0][0])
            identical_rows += row_count
    diff_pub = [path for path in pub_files if path.name not in skipped_names]
    diff_stg = [path for path in stg_files if path.name not in skipped_names]
    change = compare_table(con, name, key_columns, diff_pub, diff_stg) if (diff_pub or diff_stg) else TableChange(name)
    change.rows_before += identical_rows
    change.rows_after += identical_rows
    return change


def publish_frame_layer[SummaryT: LayerBuildSummary](
    lake: LakeStore,
    spec: LayerSpec,
    *,
    run_id_prefix: str,
    error_type: type[RuntimeError],
    summary_type: type[SummaryT],
    build_frames_and_state: Callable[
        [], tuple[dict[str, pl.DataFrame], Callable[..., Any], Callable[[str], None] | None]
    ]
    | None = None,
    stage_to_dir: Callable[[Path], StagedLayerTables] | None = None,
    checks_fn: Callable[[], Sequence[DataCheck]] | None = None,
    run_checks_fn: Callable[[duckdb.DuckDBPyConnection], CheckReport] | None = None,
    dry_run: bool = False,
) -> SummaryT:
    """Lock, recover, stage, validate, diff, and atomically publish a Polars-staged layer."""
    if lake.read_only:
        raise PermissionError(f"{lake.root_dir} is a read-only snapshot store")
    if (build_frames_and_state is None) == (stage_to_dir is None):
        raise ValueError("pass exactly one of build_frames_and_state or stage_to_dir")
    if (checks_fn is None) == (run_checks_fn is None):
        raise ValueError("pass exactly one of checks_fn or run_checks_fn")

    run_id = f"{run_id_prefix}_{utc_now():%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:4]}"
    staged_dir, output_dir = lake.staging_dir / run_id, spec.output_dir(lake)

    with (
        lake.acquire_lock(spec.lock_resource),
        use_sha256_cache(lake.root_dir, read_only=dry_run or lake.read_only),
    ):
        recovery_note = None if dry_run else recover_interrupted_layer_publish(lake, spec.layer_key)
        try:
            prior_state = spec.load_state_fn(lake)
        except ValueError:
            prior_state = None
        shutil.rmtree(staged_dir, ignore_errors=True)
        staged_dir.mkdir(parents=True, exist_ok=True)
        try:
            if stage_to_dir is not None:
                staged = stage_to_dir(staged_dir)
            else:
                assert build_frames_and_state is not None
                frames, make_state, make_post_publish = build_frames_and_state()
                table_rows: dict[str, int] = {}
                staged_paths: list[tuple[str, Path, str, int]] = []
                for name in spec.table_names:
                    frame = frames[name]
                    out_path = staged_dir / f"{name}.parquet"
                    frame.write_parquet(out_path, compression="zstd")
                    table_rows[name] = frame.height
                    rel = lake.relative_posix_path(output_dir / f"{name}.parquet")
                    staged_paths.append((name, out_path, rel, frame.height))
                digests = hash_files_sha256([item[1] for item in staged_paths], bypass_cache=True)
                table_records = {
                    name: CoreTableRecord(rows=rows, files={rel: digests[out_path]})
                    for name, out_path, rel, rows in staged_paths
                }
                staged = StagedLayerTables(
                    table_rows=table_rows,
                    table_records=table_records,
                    make_state=make_state,
                    post_publish=make_post_publish,
                    known_file_rows={out_path: rows for _, out_path, _, rows in staged_paths},
                )

            con = open_utc_duckdb()
            try:
                register_layer_views(con, spec, staged_dir, error_type, dirty_view_paths=staged.dirty_view_paths)
                if run_checks_fn is not None:
                    check_report = run_checks_fn(con)
                else:
                    assert checks_fn is not None
                    check_report = run_checks(con, checks_fn())
                table_changes = {
                    name: compare_staged_table(
                        con,
                        lake,
                        name,
                        spec.table_keys[name],
                        output_dir,
                        staged_dir,
                        prior_state.tables[name].files if prior_state and name in prior_state.tables else {},
                        staged.table_records[name].files,
                        staged.known_file_rows,
                    )
                    for name in spec.table_names
                }
            finally:
                con.close()

            if check_report.errors:
                names = ", ".join(o.name for o in check_report.errors)
                raise error_type(f"{spec.build_command} failed hard check(s): {names}")

            if not dry_run:
                state_obj = staged.make_state(run_id, format_utc_iso(utc_now()), staged.table_records)
                publish_staged_layer(
                    lake,
                    spec,
                    run_id=run_id,
                    staged_dir=staged_dir,
                    state=state_obj,
                    report=check_report,
                    table_profiles={},
                    table_changes=table_changes,
                    error_type=error_type,
                    post_publish=(lambda: staged.post_publish(run_id)) if staged.post_publish is not None else None,
                )

            return summary_type(
                run_id=run_id,
                published=not dry_run,
                dry_run=dry_run,
                table_rows=staged.table_rows,
                check_report=check_report,
                table_changes=table_changes,
                recovery_note=recovery_note,
            )
        finally:
            shutil.rmtree(staged_dir, ignore_errors=True)
