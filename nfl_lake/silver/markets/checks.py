"""Publish-time DuckDB checks and shared layer lifecycle for Silver Markets and Gold Market Signals."""

from __future__ import annotations

import os
import shutil
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import polars as pl

from nfl_lake.platform.changes import TableChange, compare_table
from nfl_lake.platform.sql import open_utc_duckdb, sql_path
from nfl_lake.platform.store import (
    CheckResultRecord,
    CoreTableRecord,
    LakeStore,
    QualityReport,
    TableChangeRecord,
    format_utc_iso,
    hash_files_sha256,
    list_changed_files,
    publish_layer,
    use_sha256_cache,
    utc_now,
)
from nfl_lake.silver.nfl.checks import CheckOutcome, CheckReport, DataCheck, run_checks

_POLARS_DTYPES: dict[str, pl.DataType] = {
    "s": pl.String,
    "i": pl.Int32,
    "f": pl.Float64,
    "b": pl.Boolean,
    "t": pl.Datetime("us", "UTC"),
}


@dataclass(frozen=True)
class MarketLayerBuildSummary:
    """Result summary shared by Silver Markets and Gold Market Signals builds."""

    run_id: str
    published: bool
    dry_run: bool
    table_rows: dict[str, int]
    check_report: CheckReport
    table_changes: dict[str, TableChange]
    recovery_note: str | None = None


@dataclass(frozen=True)
class StagedMarketTables:
    """Staged table metadata and callbacks produced before validation and atomic publish."""

    table_rows: dict[str, int]
    table_records: dict[str, CoreTableRecord]
    make_state: Callable[[str, str, dict[str, CoreTableRecord]], Any]
    post_publish: Callable[[str], None] | None = None
    known_file_rows: Mapping[Path, int] = field(default_factory=dict)
    dirty_view_paths: Mapping[str, Sequence[Path]] | None = None


@dataclass(frozen=True)
class MarketLayerSpec[SummaryT: MarketLayerBuildSummary]:
    """Static configuration for atomic publish, damage detection, staleness, and verification."""

    layer_name: str
    run_id_prefix: str
    build_command: str
    state_file: str
    table_keys: Mapping[str, tuple[str, ...]]
    load_state_fn: Callable[[LakeStore], Any]
    save_state_fn: Callable[[LakeStore, Any], None]
    save_quality_fn: Callable[[LakeStore, QualityReport], None]
    recover_publish_fn: Callable[[LakeStore], str | None]
    code_hash_fn: Callable[[], str]
    checks_fn: Callable[[], Sequence[DataCheck]]
    error_type: type[RuntimeError]
    summary_type: type[SummaryT]
    recovery_restores_fn: Callable[[LakeStore], bool] | None = None
    partitioned_tables: Mapping[str, str] = field(default_factory=dict)

    @property
    def lock_resource(self) -> str:
        return self.layer_name.replace("/", "_")

    @property
    def table_names(self) -> tuple[str, ...]:
        return tuple(self.table_keys)

    def output_dir(self, lake: LakeStore) -> Path:
        return getattr(lake, f"{self.lock_resource}_dir")

    def backup_dir(self, lake: LakeStore) -> Path:
        return getattr(lake, f"{self.lock_resource}_backup_dir")


def parse_polars_schema(spec: str) -> dict[str, pl.DataType]:
    """Expand a space-separated `column:code` specification (`s/i/f/b/t`) into an ordered Polars schema."""
    return {name: _POLARS_DTYPES[code] for name, code in (token.split(":") for token in spec.split())}


def ensure_utc(value: object) -> datetime:
    """Coerce a datetime or ISO-8601 string to a timezone-aware UTC datetime."""
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    if isinstance(value, datetime):
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    raise ValueError(f"unsupported timestamp value: {value!r}")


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


def hash_existing_files(lake: LakeStore, base_dir: Path, filenames: Sequence[str]) -> dict[str, str]:
    """Return `{lake_relative_posix: sha256}` for each existing file in `base_dir`."""
    paths = [path for name in filenames if (path := base_dir / name).is_file()]
    digests = hash_files_sha256(paths, lake_root=lake.root_dir, read_only=lake.read_only)
    return {lake.relative_posix_path(path): digests[path] for path in paths}


def build_unique_key_check(name: str, schema_table: str, key_columns: tuple[str, ...]) -> DataCheck:
    """Return a hard DuckDB check asserting `key_columns` are unique and non-null."""
    cols = ", ".join(key_columns)
    group_by = ", ".join(str(i) for i in range(1, len(key_columns) + 1))
    null_guard = " OR ".join(f"{col} IS NULL" for col in key_columns)
    table = schema_table.split(".", 1)[1]
    return DataCheck(
        name=name,
        severity="error",
        description=f"Every {table} row has a unique non-null ({cols}).",
        query=(
            f"SELECT {cols}, count(*) AS row_count FROM {schema_table} "
            f"GROUP BY {group_by} HAVING {null_guard} OR count(*) > 1"
        ),
    )


def bad_unit_float_sql(column: str, *, tolerance: float = 1e-9) -> str:
    """Return a SQL predicate matching non-null values that are non-finite or outside `[0, 1]`."""
    low = f"-{tolerance:g}" if tolerance else "0.0"
    high = f"1.0 + {tolerance:g}" if tolerance else "1.0"
    return f"({column} IS NOT NULL AND (NOT isfinite({column}) OR {column} < {low} OR {column} > {high}))"


def build_silver_markets_checks() -> tuple[DataCheck, ...]:
    """Return all DuckDB checks gating publication of `silver.market_*` tables."""
    unique_specs = (
        ("event", ("source_name", "source_event_id")),
        ("quote", ("source_name", "source_market_id", "selection_key", "captured_at_utc")),
        ("orderbook", ("source_name", "source_market_id", "token_side", "captured_at_utc")),
        ("settlement", ("source_name", "source_market_id", "selection_key")),
    )
    q_unit = " OR ".join(
        bad_unit_float_sql(c) for c in ("implied_probability", "vig_free_probability", "bid_price", "ask_price")
    )
    ob_unit = " OR ".join(bad_unit_float_sql(c) for c in ("bid_price", "ask_price", "midpoint_probability"))
    ob_depth = " OR ".join(
        f"(NOT isfinite({c}) OR {c} < -1e-9)"
        for c in ("top3_bid_depth_usd", "top3_ask_depth_usd", "total_book_depth_usd")
    )
    return (
        *(
            build_unique_key_check(f"markets_{s}_unique_non_null_key", f"silver_markets.market_{s}", k)
            for s, k in unique_specs
        ),
        DataCheck(
            "markets_quote_valid_probabilities_and_odds",
            "error",
            "Quote probabilities lie in [0, 1], decimal_odds >= 1.0, bid_price <= ask_price, and all floats are finite.",
            "SELECT source_name, source_market_id, selection_key, captured_at_utc, "
            "decimal_odds, implied_probability, vig_free_probability, bid_price, ask_price "
            "FROM silver_markets.market_quote "
            f"WHERE (decimal_odds IS NOT NULL AND (NOT isfinite(decimal_odds) OR decimal_odds < 1.0 - 1e-9)) OR {q_unit} "
            "OR (bid_price IS NOT NULL AND ask_price IS NOT NULL AND bid_price > ask_price + 1e-9) "
            "OR (line_value IS NOT NULL AND NOT isfinite(line_value)) "
            "OR (volume_usd IS NOT NULL AND (NOT isfinite(volume_usd) OR volume_usd < -1e-9))",
        ),
        DataCheck(
            "markets_orderbook_valid_bounds",
            "error",
            "Orderbook bid/ask/mid lie in [0, 1], bid_price <= ask_price, and depth values are non-negative finite floats.",
            "SELECT source_name, source_market_id, token_side, captured_at_utc, "
            "bid_price, ask_price, midpoint_probability, total_book_depth_usd "
            f"FROM silver_markets.market_orderbook WHERE {ob_unit} "
            f"OR (bid_price IS NOT NULL AND ask_price IS NOT NULL AND bid_price > ask_price + 1e-9) OR {ob_depth}",
        ),
        DataCheck(
            "markets_pre_kickoff_flag_strict",
            "error",
            "Every row marked is_pre_kickoff = true strictly precedes kickoff_utc.",
            "SELECT source_name, source_market_id, captured_at_utc, kickoff_utc FROM silver_markets.market_quote "
            "WHERE is_pre_kickoff = true AND (kickoff_utc IS NULL OR captured_at_utc >= kickoff_utc "
            "OR last_seen_at_utc >= kickoff_utc) UNION ALL "
            "SELECT source_name, source_market_id, captured_at_utc, kickoff_utc FROM silver_markets.market_orderbook "
            "WHERE is_pre_kickoff = true AND (kickoff_utc IS NULL OR captured_at_utc >= kickoff_utc)",
        ),
        DataCheck(
            "markets_quote_valid_scd2_intervals",
            "error",
            "Every quote interval has valid UTC-day-local last_seen_at_utc >= captured_at_utc and observation_count >= 1.",
            "SELECT source_name, source_market_id, selection_key, captured_at_utc, last_seen_at_utc, observation_count "
            "FROM silver_markets.market_quote "
            "WHERE last_seen_at_utc IS NULL OR last_seen_at_utc < captured_at_utc "
            "OR strftime(captured_at_utc, '%Y-%m-%d') != strftime(last_seen_at_utc, '%Y-%m-%d') "
            "OR observation_count IS NULL OR observation_count < 1",
        ),
        DataCheck(
            "markets_bovada_game_match_complete",
            "error",
            "Every Bovada NFL game event resolves to a canonical silver.game game_id.",
            "SELECT source_event_id, event_title, away_team, home_team, kickoff_utc FROM silver_markets.market_event "
            "WHERE source_name = 'bovada' AND event_scope = 'game' AND game_id IS NULL",
        ),
        DataCheck(
            "markets_bovada_player_resolution_hard_floor",
            "error",
            "At least 85% of full-game Bovada player prop quotes resolve to a canonical gsis_id.",
            "WITH stats AS (SELECT count(*) AS total_rows, sum(CASE WHEN gsis_id IS NOT NULL THEN 1 ELSE 0 END) AS matched_rows "
            "FROM silver_markets.market_quote WHERE source_name = 'bovada' AND market_type = 'player_prop' "
            "AND game_period = 'game' AND game_id IS NOT NULL) "
            "SELECT total_rows, matched_rows, round(matched_rows * 1.0 / nullif(total_rows, 0), 4) AS match_rate "
            "FROM stats WHERE total_rows >= 20 AND matched_rows * 1.0 / total_rows < 0.85",
        ),
        DataCheck(
            "markets_bovada_unresolved_player_props_warn",
            "warn",
            "Distinct full-game Bovada player prop names that did not resolve to a canonical gsis_id.",
            "SELECT DISTINCT game_id, team, player_name, prop_stat FROM silver_markets.market_quote "
            "WHERE source_name = 'bovada' AND market_type = 'player_prop' AND game_period = 'game' "
            "AND game_id IS NOT NULL AND gsis_id IS NULL ORDER BY game_id, team, player_name, prop_stat",
        ),
        DataCheck(
            "markets_settlement_valid_values",
            "error",
            "Every non-null settlement_value lies in [0, 1] and is finite.",
            "SELECT source_name, source_market_id, selection_key, settlement_value "
            f"FROM silver_markets.market_settlement WHERE {bad_unit_float_sql('settlement_value')}",
        ),
    )


def run_silver_markets_checks(
    connection: duckdb.DuckDBPyConnection,
    checks: Sequence[DataCheck] | None = None,
) -> CheckReport:
    """Run all publish-time checks against registered `silver_markets.*` views."""
    return run_checks(connection, build_silver_markets_checks() if checks is None else checks)


def _register_layer_views(
    connection: duckdb.DuckDBPyConnection,
    spec: MarketLayerSpec[Any],
    folder: Path,
    *,
    dirty_view_paths: Mapping[str, Sequence[Path]] | None = None,
) -> None:
    schema = spec.lock_resource
    connection.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    for table_name in spec.table_names:
        if dirty_view_paths is not None and table_name in spec.partitioned_tables:
            paths = dirty_view_paths.get(table_name, ())
            if paths:
                file_list = ", ".join(f"'{sql_path(p)}'" for p in paths)
                view_sql = f"SELECT * FROM read_parquet([{file_list}], union_by_name=true)"
            else:
                pq_files = resolve_table_parquet_files(folder, table_name)
                if not pq_files:
                    raise spec.error_type(f"{spec.layer_name}/{table_name}: no parquet file(s) found in {folder}")
                view_sql = f"SELECT * FROM read_parquet('{sql_path(pq_files[0])}', union_by_name=true) WHERE false"
        else:
            pq_source = resolve_table_parquet_source(folder, table_name)
            if pq_source is None:
                raise spec.error_type(f"{spec.layer_name}/{table_name}: no parquet file(s) found in {folder}")
            view_sql = f"SELECT * FROM read_parquet('{sql_path(pq_source)}', union_by_name=true)"
        connection.execute(f"CREATE OR REPLACE VIEW {schema}.{table_name} AS {view_sql}")


def _check_outcomes_to_records(report: CheckReport) -> list[CheckResultRecord]:
    return [
        CheckResultRecord(
            name=o.name,
            severity=o.severity,
            description=o.description,
            failure_count=o.failure_count,
            sample_rows=[
                {
                    col: (val if isinstance(val, (bool, int, float, str)) or val is None else str(val))
                    for col, val in zip(o.columns, row, strict=True)
                }
                for row in o.sample_rows
            ],
        )
        for o in report.outcomes
    ]


def _table_changes_to_records(changes: Mapping[str, TableChange]) -> dict[str, TableChangeRecord]:
    return {
        name: TableChangeRecord(
            rows_before=c.rows_before,
            rows_after=c.rows_after,
            added_rows=c.added_rows,
            removed_rows=c.removed_rows,
            changed_rows=c.changed_rows,
            changed_columns=dict(c.changed_columns),
            added_columns=list(c.added_columns),
            removed_columns=list(c.removed_columns),
            retyped_columns=list(c.retyped_columns),
            not_compared=c.not_compared,
        )
        for name, c in changes.items()
    }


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


def _compare_market_table(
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


def publish_market_layer[SummaryT: MarketLayerBuildSummary](
    lake: LakeStore,
    spec: MarketLayerSpec[SummaryT],
    build_frames_and_state: Callable[
        [], tuple[dict[str, pl.DataFrame], Callable[..., Any], Callable[[str], None] | None]
    ]
    | None = None,
    *,
    stage_to_dir: Callable[[Path], StagedMarketTables] | None = None,
    dry_run: bool = False,
) -> SummaryT:
    """Stage, validate, diff, and atomically publish a market layer with rollback on failure."""
    if lake.read_only:
        raise PermissionError(f"{lake.root_dir} is a read-only snapshot store")
    if (build_frames_and_state is None) == (stage_to_dir is None):
        raise ValueError("pass exactly one of build_frames_and_state or stage_to_dir")

    run_id = f"{spec.run_id_prefix}_{utc_now():%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:4]}"
    staged_dir, output_dir = lake.staging_dir / run_id, spec.output_dir(lake)

    with (
        lake.acquire_lock(spec.lock_resource),
        use_sha256_cache(lake.root_dir, read_only=dry_run or lake.read_only),
    ):
        recovery_note = None if dry_run else spec.recover_publish_fn(lake)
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
                staged = StagedMarketTables(
                    table_rows=table_rows,
                    table_records=table_records,
                    make_state=make_state,
                    post_publish=make_post_publish,
                    known_file_rows={out_path: rows for _, out_path, _, rows in staged_paths},
                )

            con = open_utc_duckdb()
            try:
                _register_layer_views(con, spec, staged_dir, dirty_view_paths=staged.dirty_view_paths)
                check_report = run_checks(con, spec.checks_fn())
                table_changes = {
                    name: _compare_market_table(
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
                raise spec.error_type(f"{spec.build_command} failed hard check(s): {names}")

            if not dry_run:
                state_obj = staged.make_state(run_id, format_utc_iso(utc_now()), staged.table_records)
                quality_obj = QualityReport(
                    run_id=run_id,
                    checks=_check_outcomes_to_records(check_report),
                    table_profiles={},
                    table_changes=_table_changes_to_records(table_changes),
                )
                publish_layer(
                    staged_dir=staged_dir,
                    published_dir=output_dir,
                    backup_dir=spec.backup_dir(lake),
                    save_state=lambda: spec.save_state_fn(lake, state_obj),
                    save_quality_report=lambda: spec.save_quality_fn(lake, quality_obj),
                    build_error_type=spec.error_type,
                    layer_name=spec.layer_name,
                    state_filename=Path(spec.state_file).name,
                    post_publish=(lambda: staged.post_publish(run_id)) if staged.post_publish is not None else None,
                )

            return spec.summary_type(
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


def find_market_layer_damage(
    lake: LakeStore, spec: MarketLayerSpec[Any], *, after_recovery: bool = False
) -> str | None:
    """Return a concise description if a published market layer is incomplete or damaged."""
    if after_recovery and spec.recovery_restores_fn is not None and spec.recovery_restores_fn(lake):
        return None
    backup_dir = spec.backup_dir(lake)
    if not after_recovery and backup_dir.exists():
        return f"{backup_dir.name}/ left by an interrupted publish"
    output_dir = spec.output_dir(lake)
    try:
        state = spec.load_state_fn(lake)
    except ValueError:
        return f"{spec.state_file} is damaged"
    if state is None:
        if output_dir.exists() and any(output_dir.rglob("*.parquet")):
            return f"{spec.layer_name}/ has parquet files without {spec.state_file}"
        return None
    recorded_files: set[str] = set()
    for name in spec.table_names:
        if (record := state.tables.get(name)) is None or not record.files:
            return f"{spec.state_file} is missing {name}"
        part_prefix = spec.partitioned_tables.get(name)
        single_path = output_dir / f"{name}.parquet"
        single_rel = lake.relative_posix_path(single_path)
        table_dir = output_dir / name
        dir_has_parquets = table_dir.is_dir() and any(path.is_file() for path in table_dir.glob("*.parquet"))
        if part_prefix is not None:
            if single_path.is_file() and dir_has_parquets:
                return f"{spec.layer_name}/{name} has both single file and partitioned directory"
            part_dir_rel = f"{spec.layer_name}/{name}/"
            is_partitioned_record = all(
                rel.startswith(f"{part_dir_rel}{part_prefix}_")
                and rel.endswith(".parquet")
                and "/" not in rel.removeprefix(part_dir_rel)
                for rel in record.files
            )
            if not (is_partitioned_record or set(record.files) == {single_rel}):
                return f"{spec.state_file} files do not match expected {spec.layer_name} tables"
        elif set(record.files) != {single_rel}:
            return f"{spec.state_file} files do not match expected {spec.layer_name} tables"

        for rel in record.files:
            if not (lake.root_dir / rel).is_file():
                return f"{rel} is missing"
        recorded_files.update(record.files)

    if output_dir.exists():
        for pq in sorted(output_dir.rglob("*.parquet")):
            if (rel := lake.relative_posix_path(pq)) not in recorded_files:
                return f"untracked file {rel}"
    return None


def list_changed_market_layer_inputs(
    lake: LakeStore,
    state: Any,
    input_sources: Sequence[tuple[str, Callable[[LakeStore], dict[str, str]], Callable[[Any], Mapping[str, str]]]],
) -> list[str]:
    """Return sorted lake-relative input paths whose disk SHA-256 differs from `state`."""
    return sorted(
        {
            changed_path
            for _, current_fn, recorded_fn in input_sources
            for changed_path in list_changed_files(current_fn(lake), recorded_fn(state))
        }
    )


def market_layer_needs_rebuild(
    lake: LakeStore,
    spec: MarketLayerSpec[Any],
    input_sources: Sequence[tuple[str, Callable[[LakeStore], dict[str, str]], Callable[[Any], Mapping[str, str]]]],
    *,
    after_recovery: bool = False,
    only_if_primary_inputs_exist: bool = False,
) -> str | None:
    """Return a rebuild reason when inputs, code hash, or published files differ from state."""
    if (damage := find_market_layer_damage(lake, spec, after_recovery=after_recovery)) is not None:
        return damage
    if (state := spec.load_state_fn(lake)) is None:
        if only_if_primary_inputs_exist and not input_sources[0][1](lake):
            return None
        return f"{spec.layer_name}/ has not been built yet"
    if state.code_sha256 != spec.code_hash_fn():
        return f"{spec.layer_name} code changed"
    output_dir = spec.output_dir(lake)
    for name in spec.partitioned_tables:
        if (output_dir / f"{name}.parquet").is_file():
            return f"{spec.layer_name}/{name} uses legacy single-file layout"
    for source_name, current_fn, recorded_fn in input_sources:
        if changed := list_changed_files(current_fn(lake), recorded_fn(state)):
            return f"{len(changed)} {source_name} file(s) changed"
    return None


def verify_market_layer_tables(
    lake: LakeStore,
    spec: MarketLayerSpec[Any],
    input_sources: Sequence[tuple[str, Callable[[LakeStore], dict[str, str]], Callable[[Any], Mapping[str, str]]]] = (),
    *,
    deep: bool = False,
    snapshot: bool = False,
) -> tuple[int, list[str]]:
    """Verify published market layer Parquet files, row counts, code/input freshness, and DuckDB checks against state."""
    with use_sha256_cache(lake.root_dir, bypass_cache=deep, read_only=True):
        output_dir, state = spec.output_dir(lake), spec.load_state_fn(lake)
        if state is None:
            if not snapshot and output_dir.exists() and any(output_dir.rglob("*.parquet")):
                return 0, [f"{spec.layer_name}/ has parquet files without {spec.state_file}"]
            return 0, []

        errors: list[str] = []
        checked_count = 0
        recorded_files: set[str] = set()
        deep_targets: list[tuple[str, Path, str]] = []
        for name in spec.table_names:
            if (record := state.tables.get(name)) is None or not record.files:
                errors.append(f"{spec.layer_name}: missing or empty state record for {name}")
                continue
            if (part_prefix := spec.partitioned_tables.get(name)) is not None and not snapshot:
                part_dir_rel = f"{spec.layer_name}/{name}/"
                prefix = f"{part_dir_rel}{part_prefix}_"
                if not (output_dir / name).is_dir():
                    errors.append(f"{spec.layer_name}/{name}/ is missing")
                if (output_dir / f"{name}.parquet").exists():
                    errors.append(f"{spec.layer_name}/{name}.parquet collides with partitioned {name}/")
                for rel_path in record.files:
                    if (
                        not rel_path.startswith(prefix)
                        or not rel_path.endswith(".parquet")
                        or "/" in rel_path.removeprefix(part_dir_rel)
                    ):
                        errors.append(f"{spec.layer_name}: invalid partition path {rel_path} for {name}")
            recorded_files.update(record.files)
            for rel_path, expected_sha in record.files.items():
                if not (target := lake.root_dir / rel_path).is_file():
                    errors.append(f"{spec.layer_name}: missing file {rel_path}")
                    continue
                checked_count += 1
                if deep:
                    deep_targets.append((rel_path, target, expected_sha))
        if deep_targets:
            digests = hash_files_sha256([target for _, target, _ in deep_targets], bypass_cache=True)
            for rel_path, target, expected_sha in deep_targets:
                if digests[target] != expected_sha:
                    errors.append(f"{spec.layer_name}: sha256 mismatch for {rel_path}")
        if output_dir.exists():
            for pq in sorted(output_dir.rglob("*.parquet")):
                if (rel := lake.relative_posix_path(pq)) not in recorded_files:
                    errors.append(f"{rel}: untracked file on disk; run {spec.build_command} to clean up")

        if not errors:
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
                if not errors:
                    if not snapshot and state.code_sha256 != spec.code_hash_fn():
                        errors.append(
                            f"{spec.layer_name} was built at {state.built_at} by other nfl_lake code than this checkout's; "
                            f"run {spec.build_command}"
                        )
                    if not snapshot:
                        for name in spec.partitioned_tables:
                            if (output_dir / f"{name}.parquet").is_file():
                                errors.append(
                                    f"{spec.layer_name}/{name} uses legacy single-file layout; run {spec.build_command}"
                                )
                    for source_name, current_fn, recorded_fn in input_sources:
                        if snapshot and source_name == "bronze/markets" and not lake.markets_dir.exists():
                            continue
                        if changed := list_changed_files(current_fn(lake), recorded_fn(state)):
                            errors.append(
                                f"{spec.layer_name} was built at {state.built_at} from earlier {source_name} inputs "
                                f"({len(changed)} file(s) changed, such as {changed[0]}); run {spec.build_command}"
                            )
                if not errors:
                    _register_layer_views(con, spec, output_dir)
                    report = run_checks(con, spec.checks_fn())
                    errors.extend(
                        f"{spec.layer_name} check {e.name} failed ({e.failure_count} rows)" for e in report.errors
                    )
            finally:
                con.close()
        return checked_count, errors


__all__ = [
    "CheckOutcome",
    "CheckReport",
    "DataCheck",
    "MarketLayerBuildSummary",
    "MarketLayerSpec",
    "StagedMarketTables",
    "bad_unit_float_sql",
    "build_silver_markets_checks",
    "build_unique_key_check",
    "ensure_utc",
    "find_market_layer_damage",
    "hash_existing_files",
    "market_layer_needs_rebuild",
    "parse_polars_schema",
    "publish_market_layer",
    "resolve_table_parquet_files",
    "resolve_table_parquet_source",
    "run_silver_markets_checks",
    "verify_market_layer_tables",
]
