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
    compute_file_sha256,
    format_utc_iso,
    list_changed_files,
    publish_layer,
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
class MarketLayerBuildOutput:
    """Staged build payload supporting both single-file and UTC-date partitioned market tables."""

    single_file_frames: dict[str, pl.DataFrame]
    dirty_partition_frames: dict[str, dict[str, pl.DataFrame]] = field(default_factory=dict)
    unchanged_partitions: dict[str, dict[str, tuple[str, int]]] = field(default_factory=dict)
    is_incremental: bool = False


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
    partitioned_tables: frozenset[str] = frozenset()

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


def hash_existing_files(lake: LakeStore, base_dir: Path, filenames: Sequence[str]) -> dict[str, str]:
    """Return `{lake_relative_posix: sha256}` for each existing file in `base_dir`."""
    return {
        lake.relative_posix_path(path): compute_file_sha256(path)
        for name in filenames
        if (path := base_dir / name).is_file()
    }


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
    dirty_files: Mapping[str, Sequence[Path]] | None = None,
) -> None:
    schema = spec.lock_resource
    connection.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    for table_name in spec.table_names:
        if table_name in spec.partitioned_tables:
            if dirty_files is not None:
                paths = dirty_files.get(table_name, ())
                if paths:
                    file_list = ", ".join(f"'{sql_path(p)}'" for p in paths)
                    view_sql = f"SELECT * FROM read_parquet([{file_list}], union_by_name=true)"
                else:
                    sample_pq = sql_path(min((folder / table_name).glob("*.parquet")))
                    view_sql = f"SELECT * FROM read_parquet('{sample_pq}', union_by_name=true) WHERE false"
            else:
                pq_glob = sql_path(folder / table_name / "*.parquet")
                view_sql = f"SELECT * FROM read_parquet('{pq_glob}', union_by_name=true)"
        else:
            pq = sql_path(folder / f"{table_name}.parquet")
            view_sql = f"SELECT * FROM read_parquet('{pq}')"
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


def publish_market_layer[SummaryT: MarketLayerBuildSummary](
    lake: LakeStore,
    spec: MarketLayerSpec[SummaryT],
    build_frames_and_state: Callable[
        [],
        tuple[
            MarketLayerBuildOutput | Mapping[str, pl.DataFrame],
            Callable[..., Any],
            Callable[[str], None] | None,
        ],
    ],
    *,
    dry_run: bool = False,
) -> SummaryT:
    """Stage, validate, diff, and atomically publish a market layer with rollback on failure."""
    if lake.read_only:
        raise PermissionError(f"{lake.root_dir} is a read-only snapshot store")

    run_id = f"{spec.run_id_prefix}_{utc_now():%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:4]}"
    staged_dir, output_dir = lake.staging_dir / run_id, spec.output_dir(lake)

    with lake.acquire_lock(spec.lock_resource):
        recovery_note = None if dry_run else spec.recover_publish_fn(lake)
        payload, make_state, make_post_publish = build_frames_and_state()
        build_out = (
            payload
            if isinstance(payload, MarketLayerBuildOutput)
            else MarketLayerBuildOutput(single_file_frames=dict(payload))
        )
        shutil.rmtree(staged_dir, ignore_errors=True)
        staged_dir.mkdir(parents=True, exist_ok=True)
        try:
            table_rows: dict[str, int] = {}
            table_records: dict[str, CoreTableRecord] = {}
            dirty_staged_paths: dict[str, list[Path]] = {}
            staged_partition_paths: dict[str, list[Path]] = {}
            for name in spec.table_names:
                if name in spec.partitioned_tables:
                    dirty = build_out.dirty_partition_frames.get(name, {})
                    unchanged = build_out.unchanged_partitions.get(name, {})
                    if not dirty and not unchanged:
                        raise spec.error_type(f"{spec.build_command}: partitioned table {name} has no partitions")
                    unchanged_by_stem = {Path(rel).stem: (rel, sha, rc) for rel, (sha, rc) in unchanged.items()}
                    if overlap := sorted(dirty.keys() & unchanged_by_stem.keys()):
                        raise spec.error_type(
                            f"{spec.build_command}: overlapping dirty and unchanged partitions for {name}: "
                            f"{', '.join(overlap)}"
                        )
                    part_dir = staged_dir / name
                    part_dir.mkdir(parents=True, exist_ok=True)
                    files_map: dict[str, str] = {}
                    total_rows = 0
                    d_paths: list[Path] = []
                    all_paths: list[Path] = []
                    for stem, frame in sorted(dirty.items()):
                        out_path = part_dir / f"{stem}.parquet"
                        frame.write_parquet(out_path, compression="zstd")
                        rel = lake.relative_posix_path(output_dir / name / f"{stem}.parquet")
                        files_map[rel] = compute_file_sha256(out_path)
                        total_rows += frame.height
                        d_paths.append(out_path)
                        all_paths.append(out_path)
                    for _, (rel, sha, rc) in sorted(unchanged_by_stem.items()):
                        src_path = lake.root_dir / rel
                        out_path = part_dir / Path(rel).name
                        try:
                            os.link(src_path, out_path)
                        except OSError:
                            shutil.copy2(src_path, out_path)
                        files_map[rel] = sha
                        total_rows += rc
                        all_paths.append(out_path)
                    all_paths.sort()
                    dirty_staged_paths[name] = d_paths
                    staged_partition_paths[name] = all_paths
                    table_rows[name] = total_rows
                    table_records[name] = CoreTableRecord(rows=total_rows, files=dict(sorted(files_map.items())))
                else:
                    frame = build_out.single_file_frames[name]
                    out_path = staged_dir / f"{name}.parquet"
                    frame.write_parquet(out_path, compression="zstd")
                    table_rows[name] = frame.height
                    rel = lake.relative_posix_path(output_dir / f"{name}.parquet")
                    table_records[name] = CoreTableRecord(rows=frame.height, files={rel: compute_file_sha256(out_path)})

            con = open_utc_duckdb()
            try:
                _register_layer_views(
                    con,
                    spec,
                    staged_dir,
                    dirty_files=dirty_staged_paths if build_out.is_incremental else None,
                )
                check_report = run_checks(con, spec.checks_fn())
                table_changes: dict[str, TableChange] = {}
                for name in spec.table_names:
                    try:
                        if name in spec.partitioned_tables:
                            if build_out.is_incremental:
                                d_staged = dirty_staged_paths[name]
                                d_pub = [p for sp in d_staged if (p := output_dir / name / sp.name).is_file()]
                                change = compare_table(con, name, spec.table_keys[name], d_pub, d_staged)
                                unchanged_rows = sum(
                                    rc for _, rc in build_out.unchanged_partitions.get(name, {}).values()
                                )
                                change.rows_before += unchanged_rows
                                change.rows_after += unchanged_rows
                                table_changes[name] = change
                            else:
                                pub_dir = output_dir / name
                                if pub_dir.is_dir() and (pub_parts := sorted(pub_dir.glob("*.parquet"))):
                                    pub_paths = pub_parts
                                elif (legacy_pub := output_dir / f"{name}.parquet").is_file():
                                    pub_paths = [legacy_pub]
                                else:
                                    pub_paths = []
                                table_changes[name] = compare_table(
                                    con, name, spec.table_keys[name], pub_paths, staged_partition_paths[name]
                                )
                        else:
                            table_changes[name] = compare_table(
                                con,
                                name,
                                spec.table_keys[name],
                                [pub] if (pub := output_dir / f"{name}.parquet").is_file() else [],
                                [staged_dir / f"{name}.parquet"],
                            )
                    except duckdb.Error as error:
                        table_changes[name] = TableChange(name, not_compared=str(error).partition("\n")[0])
            finally:
                con.close()

            if check_report.errors:
                names = ", ".join(o.name for o in check_report.errors)
                raise spec.error_type(f"{spec.build_command} failed hard check(s): {names}")

            if not dry_run:
                state_obj = make_state(run_id, format_utc_iso(utc_now()), table_records)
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
                    post_publish=(lambda: make_post_publish(run_id)) if make_post_publish is not None else None,
                )

            return spec.summary_type(
                run_id=run_id,
                published=not dry_run,
                dry_run=dry_run,
                table_rows=table_rows,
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
        if name in spec.partitioned_tables:
            prefix = f"{spec.layer_name}/{name}/{name}_"
            if not (output_dir / name).is_dir():
                return f"{spec.layer_name}/{name}/ is missing"
            if (output_dir / f"{name}.parquet").exists():
                return f"{spec.layer_name}/{name}.parquet collides with partitioned {name}/"
            for rel in record.files:
                if not rel.startswith(prefix) or not rel.endswith(".parquet"):
                    return f"{spec.state_file} has invalid partition path {rel} for {name}"
                if not (lake.root_dir / rel).is_file():
                    return f"{rel} is missing"
        else:
            expected_rel = lake.relative_posix_path(output_dir / f"{name}.parquet")
            if set(record.files) != {expected_rel}:
                return f"{spec.state_file} files do not match expected {spec.layer_name} tables"
            if not (output_dir / f"{name}.parquet").is_file():
                return f"{spec.layer_name}/{name}.parquet is missing"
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
    output_dir, state = spec.output_dir(lake), spec.load_state_fn(lake)
    if state is None:
        if not snapshot and output_dir.exists() and any(output_dir.rglob("*.parquet")):
            return 0, [f"{spec.layer_name}/ has parquet files without {spec.state_file}"]
        return 0, []

    errors: list[str] = []
    checked_count = 0
    recorded_files: set[str] = set()
    for name in spec.table_names:
        if (record := state.tables.get(name)) is None or not record.files:
            errors.append(f"{spec.layer_name}: missing or empty state record for {name}")
            continue
        if name in spec.partitioned_tables:
            prefix = f"{spec.layer_name}/{name}/{name}_"
            if not (output_dir / name).is_dir():
                errors.append(f"{spec.layer_name}/{name}/ is missing")
            if (output_dir / f"{name}.parquet").exists():
                errors.append(f"{spec.layer_name}/{name}.parquet collides with partitioned {name}/")
            for rel_path in record.files:
                if not rel_path.startswith(prefix) or not rel_path.endswith(".parquet"):
                    errors.append(f"{spec.layer_name}: invalid partition path {rel_path} for {name}")
        recorded_files.update(record.files)
        for rel_path, expected_sha in record.files.items():
            if not (target := lake.root_dir / rel_path).is_file():
                errors.append(f"{spec.layer_name}: missing file {rel_path}")
                continue
            checked_count += 1
            if deep and compute_file_sha256(target) != expected_sha:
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
                if name in spec.partitioned_tables:
                    pq = sql_path(output_dir / name / "*.parquet")
                    read_expr = f"read_parquet('{pq}', union_by_name=true)"
                else:
                    pq = sql_path(output_dir / f"{name}.parquet")
                    read_expr = f"read_parquet('{pq}')"
                try:
                    actual_rows = int(con.execute(f"SELECT count(*) FROM {read_expr}").fetchall()[0][0])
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
    "MarketLayerBuildOutput",
    "MarketLayerBuildSummary",
    "MarketLayerSpec",
    "bad_unit_float_sql",
    "build_silver_markets_checks",
    "build_unique_key_check",
    "ensure_utc",
    "find_market_layer_damage",
    "hash_existing_files",
    "market_layer_needs_rebuild",
    "parse_polars_schema",
    "publish_market_layer",
    "run_silver_markets_checks",
    "verify_market_layer_tables",
]
