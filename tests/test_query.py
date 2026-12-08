"""Read-only DuckDB lake catalog, query execution, table profiling, and CLI tests."""

import contextvars
import csv
import gc
import io
import json
import math
from concurrent.futures import ThreadPoolExecutor
from dataclasses import FrozenInstanceError
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import duckdb
import polars as pl
import pytest

from nfl_lake.bronze.streams.compact import (
    BACKFILL_SCHEMA,
    BLOBS_SCHEMA,
    CYCLES_SCHEMA,
    DLQ_SCHEMA,
    DRIFT_SCHEMA,
    OBSERVATIONS_SCHEMA,
)
from nfl_lake.platform.query import (
    LakeConnection,
    QueryResult,
    TableProfileResult,
    connect_lake,
    format_query_result,
    format_table_profile,
    profile_table,
    run_read_only_query,
)
from nfl_lake.platform.sql import (
    ExecutionBudget,
    configure_execution_budget,
    default_execution_budget,
    duckdb_connect_config,
    duckdb_memory_limit,
    duckdb_thread_limit,
    open_utc_duckdb,
    resolve_execution_budget,
    resolve_max_threads,
    use_execution_budget,
)
from nfl_lake.platform.store import LakeStore, SnapshotFileEntry, SnapshotRecord, compute_file_sha256


def _write_sample_lake(root_dir: Path) -> LakeStore:
    lake = LakeStore(root_dir)
    lake.core_dir.mkdir(parents=True, exist_ok=True)
    lake.clean_dir.mkdir(parents=True, exist_ok=True)
    lake.set_aside_dir.mkdir(parents=True, exist_ok=True)

    pl.DataFrame(
        {
            "game_id": ["2023_01_BUF_NYJ", "2024_01_BUF_MIA"],
            "season": [2023, 2024],
            "home_score": [22, 31],
            "gameday": [date(2023, 9, 11), date(2024, 9, 8)],
            "kickoff_utc": [
                datetime(2023, 9, 12, 0, 15, tzinfo=UTC),
                datetime(2024, 9, 8, 17, 0, tzinfo=UTC),
            ],
        }
    ).write_parquet(lake.core_dir / "game.parquet")

    pl.DataFrame({"gsis_id": ["00-1", "00-2"], "full_name": ["A. Player", None]}).write_parquet(
        lake.core_dir / "player.parquet"
    )

    play_dir = lake.core_dir / "play"
    play_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({"game_id": ["2023_01_BUF_NYJ"], "play_id": [1], "season": [2023], "epa": [0.5]}).write_parquet(
        play_dir / "play_2023.parquet"
    )
    pl.DataFrame({"game_id": ["2024_01_BUF_MIA"], "play_id": [2], "season": [2024], "epa": [-0.25]}).write_parquet(
        play_dir / "play_2024.parquet"
    )

    clean_stats_dir = lake.clean_dir / "stats"
    clean_stats_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({"player_id": ["p1"], "season": [2023], "yards": [100.0]}).write_parquet(
        clean_stats_dir / "stats_2023.parquet"
    )
    pl.DataFrame({"player_id": ["p2"], "season": [2024], "yards": [200.0], "air_yards": [120.0]}).write_parquet(
        clean_stats_dir / "stats_2024.parquet"
    )

    set_aside_stats_dir = lake.set_aside_dir / "stats"
    set_aside_stats_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({"player_id": [None], "season": [2024], "yards": [10.0]}).write_parquet(
        set_aside_stats_dir / "stats_2024.parquet"
    )
    return lake


def _write_sample_snapshot(lake: LakeStore, snapshot_id: str, game_frame: pl.DataFrame) -> None:
    snapshot_dir = lake.snapshots_dir / snapshot_id
    _write_sample_lake(snapshot_dir)
    game_frame.write_parquet(snapshot_dir / "silver" / "nfl" / "game.parquet")
    entries = [
        SnapshotFileEntry(
            relative_path=path.relative_to(snapshot_dir).as_posix(),
            size_bytes=path.stat().st_size,
            sha256=compute_file_sha256(path),
        )
        for path in sorted(snapshot_dir.rglob("*"))
        if path.is_file() and path.name != "snapshot.json"
    ]
    record = SnapshotRecord(
        snapshot_id=snapshot_id,
        created_at="2026-01-01T00:00:00Z",
        snapshot_format="legacy_full",
        file_count=len(entries),
        total_bytes=sum(entry.size_bytes for entry in entries),
        files=entries,
    )
    (snapshot_dir / "snapshot.json").write_text(record.model_dump_json(indent=1), encoding="utf-8")


def _catalog_dir(connection: LakeConnection) -> Path:
    (catalog_row,) = run_read_only_query(connection, "SELECT path FROM duckdb_databases() WHERE NOT internal").rows
    return Path(catalog_row[0]).parent


def test_connect_lake_registers_views_enforces_utc_read_only_and_cleans_temp_catalog(tmp_path: Path):
    lake = _write_sample_lake(tmp_path / "lake")

    conn = connect_lake(lake.root_dir)
    catalog_dir = _catalog_dir(conn)
    assert catalog_dir.is_dir()
    assert not list(lake.root_dir.glob("*.duckdb*"))

    tz = run_read_only_query(conn, "SELECT current_setting('TimeZone') AS tz")
    assert tz.rows == (("UTC",),)

    play_count = run_read_only_query(conn, "SELECT count(*) AS n FROM silver.play")
    assert play_count.rows == ((2,),)

    stats_rows = run_read_only_query(conn, "SELECT season, air_yards FROM bronze_nflverse.stats ORDER BY season")
    assert stats_rows.rows == ((2023, None), (2024, 120.0))

    unqualified_stats = run_read_only_query(conn, "SELECT count(*) AS n FROM stats")
    assert unqualified_stats.rows == ((2,),)

    set_aside_rows = run_read_only_query(conn, "SELECT count(*) AS n FROM bronze_nflverse_set_aside.stats")
    assert set_aside_rows.rows == ((1,),)

    with pytest.raises(duckdb.Error):
        conn.execute("CREATE TABLE silver.hack (x INTEGER)")
    with pytest.raises(duckdb.Error):
        conn.execute("CREATE TABLE hack (x INTEGER)")

    conn.close()
    assert not catalog_dir.exists()


def test_connect_lake_resolves_relative_root_and_cleans_on_context_exit_and_gc(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    lake = _write_sample_lake(tmp_path / "lake")
    other_dir = tmp_path / "other"
    other_dir.mkdir()

    monkeypatch.chdir(tmp_path)
    with connect_lake(Path("lake")) as conn:
        catalog_dir = _catalog_dir(conn)
        assert catalog_dir.is_dir()
        monkeypatch.chdir(other_dir)
        assert run_read_only_query(conn, "SELECT count(*) FROM silver.game").rows == ((2,),)
    assert not catalog_dir.exists()

    dangling = connect_lake(lake.root_dir)
    dangling_catalog_dir = _catalog_dir(dangling)
    assert dangling_catalog_dir.is_dir()
    del dangling
    gc.collect()
    assert not dangling_catalog_dir.exists()


def test_connect_lake_rejects_missing_root_core_name_collision_and_bad_snapshots(tmp_path: Path):
    with pytest.raises(FileNotFoundError):
        connect_lake(tmp_path / "does_not_exist")

    lake = _write_sample_lake(tmp_path / "lake")
    collision_dir = lake.core_dir / "game"
    collision_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({"game_id": ["x"]}).write_parquet(collision_dir / "part.parquet")
    with pytest.raises(ValueError):
        connect_lake(lake.root_dir)

    clean_lake = _write_sample_lake(tmp_path / "clean_lake")
    for bad_snapshot in ("", ".", "..", "../escape", "a/b", "a\\b", "C:drive", "bad\x00id", "missing_snap"):
        with pytest.raises(ValueError):
            connect_lake(clean_lake.root_dir, snapshot=bad_snapshot)

    _write_sample_snapshot(
        clean_lake,
        "snap_2026",
        pl.DataFrame({"game_id": ["snap_only"], "season": [2025], "home_score": [17]}),
    )
    with connect_lake(clean_lake.root_dir, snapshot="snap_2026") as conn:
        result = run_read_only_query(conn, "SELECT game_id FROM silver.game")
        assert result.rows == (("snap_only",),)


def test_run_read_only_query_blocks_writes_and_multi_statement_sql(tmp_path: Path):
    lake = _write_sample_lake(tmp_path / "lake")
    copy_target = tmp_path / "should_not_exist.parquet"
    attach_target = tmp_path / "other.duckdb"

    with connect_lake(lake.root_dir) as conn:
        cte_result = run_read_only_query(conn, "WITH g AS (SELECT game_id FROM silver.game) SELECT count(*) FROM g")
        assert cte_result.rows == ((2,),)

        describe_result = run_read_only_query(conn, "DESCRIBE silver.game")
        assert "game_id" in [row[0] for row in describe_result.rows]

        blocked_queries = [
            "",
            "   ",
            "-- comment only",
            "SELECT 1; SELECT 2",
            f"COPY (SELECT 1 AS a) TO '{copy_target.as_posix()}'",
            "CREATE TABLE t (a INT)",
            "CREATE TEMP TABLE t AS SELECT 1 AS a",
            "INSERT INTO silver.game VALUES ('x', 2024, 1, DATE '2024-01-01', TIMESTAMP '2024-01-01 00:00:00Z')",
            "DROP VIEW silver.game",
            f"ATTACH '{attach_target.as_posix()}' AS other",
            "SET TimeZone = 'EST'",
            "PRAGMA version",
            "CALL duckdb_tables()",
            "EXPLAIN SELECT 1",
        ]
        for sql in blocked_queries:
            with pytest.raises(ValueError):
                run_read_only_query(conn, sql)
        assert not copy_target.exists()
        assert not attach_target.exists()

        with pytest.raises(duckdb.Error):
            run_read_only_query(conn, "SELECT FROM")
        with pytest.raises(duckdb.Error):
            run_read_only_query(conn, "SELECT * FROM silver.no_such_table")


def test_profile_table_handles_season_types_non_finite_floats_empty_and_wide_tables(tmp_path: Path):
    lake = _write_sample_lake(tmp_path / "lake")

    (lake.clean_dir / "injuries").mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {
            "season": pl.Series([2009.0, 2010.0, 2010.0], dtype=pl.Float64),
            "team": ["BUF", "MIA", None],
            "report_time": [
                datetime(2009, 9, 10, 20, 0, tzinfo=UTC),
                datetime(2010, 9, 10, 20, 0, tzinfo=UTC),
                None,
            ],
        }
    ).write_parquet(lake.clean_dir / "injuries" / "injuries.parquet")

    (lake.clean_dir / "ffopp").mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {
            "season": pl.Series(["2016", "2017", "pre", None], dtype=pl.String),
            "share": pl.Series([0.25, float("nan"), float("inf"), 0.75], dtype=pl.Float64),
        }
    ).write_parquet(lake.clean_dir / "ffopp" / "ffopp.parquet")

    (lake.clean_dir / "empty_seasoned").mkdir(parents=True, exist_ok=True)
    pl.DataFrame({"season": pl.Series([], dtype=pl.Int64), "x": pl.Series([], dtype=pl.Float64)}).write_parquet(
        lake.clean_dir / "empty_seasoned" / "empty.parquet"
    )

    (lake.clean_dir / "empty_unseasoned").mkdir(parents=True, exist_ok=True)
    pl.DataFrame({"x": pl.Series([], dtype=pl.Float64)}).write_parquet(
        lake.clean_dir / "empty_unseasoned" / "empty.parquet"
    )

    wide_data: dict[str, list[object]] = {"season": [2024, 2024]}
    for idx in range(70):
        wide_data[f"metric_{idx:02d}"] = [float(idx), float(idx + 2)]
    pl.DataFrame(wide_data).write_parquet(lake.core_dir / "wide.parquet")

    with connect_lake(lake.root_dir) as conn:
        injuries_profile = profile_table(conn, "bronze_nflverse.injuries", ["team", "season", "team"])
        assert injuries_profile.table == "bronze_nflverse.injuries"
        assert injuries_profile.has_season is True
        assert [
            (e.season, e.column, e.row_count, e.non_null_count, e.distinct_count) for e in injuries_profile.entries
        ] == [
            (2009, "team", 1, 1, 1),
            (2009, "season", 1, 1, 1),
            (2010, "team", 2, 1, 1),
            (2010, "season", 2, 2, 1),
        ]
        assert injuries_profile.entries[0].min_value is None
        assert injuries_profile.entries[1].min_value == 2009.0

        ffopp_profile = profile_table(conn, "ffopp", ["share"])
        assert [e.season for e in ffopp_profile.entries] == [None, "pre", 2016, 2017]
        nan_entry = ffopp_profile.entries[3]
        assert nan_entry.season == 2017
        assert nan_entry.non_null_count == 1
        assert nan_entry.min_value is None
        assert nan_entry.median_value is None
        assert nan_entry.max_value is None

        player_profile = profile_table(conn, "player", ["full_name"])
        assert player_profile.table == "silver.player"
        assert player_profile.has_season is False
        assert len(player_profile.entries) == 1
        entry = player_profile.entries[0]
        assert entry.season is None
        assert entry.row_count == 2
        assert entry.non_null_count == 1
        assert entry.null_rate == 0.5
        assert entry.distinct_count == 1

        empty_seasoned = profile_table(conn, "bronze_nflverse.empty_seasoned")
        assert empty_seasoned.has_season is True
        assert empty_seasoned.entries == ()

        empty_unseasoned = profile_table(conn, "bronze_nflverse.empty_unseasoned")
        assert empty_unseasoned.has_season is False
        assert len(empty_unseasoned.entries) == 1
        assert empty_unseasoned.entries[0].row_count == 0
        assert empty_unseasoned.entries[0].null_rate == 0.0

        wide_profile = profile_table(conn, "silver.wide")
        assert len(wide_profile.entries) == 71
        last_metric = wide_profile.entries[-1]
        assert last_metric.column == "metric_69"
        assert last_metric.min_value == 69.0
        assert last_metric.median_value == 70.0
        assert last_metric.max_value == 71.0

        for bad_table in ("", "missing", "silver.missing", "silver.a.b", "main.game"):
            with pytest.raises(ValueError):
                profile_table(conn, bad_table)
        with pytest.raises(ValueError):
            profile_table(conn, "silver.game", ["no_such_col"])


def test_formatting_handles_dates_decimals_and_non_finite_floats():
    result = QueryResult(
        columns=("d", "ts", "dec", "f", "f"),
        rows=((date(2024, 9, 8), datetime(2024, 9, 8, 17, 0, tzinfo=UTC), Decimal("12.50"), float("nan"), None),),
    )
    parsed_json = json.loads(format_query_result(result, "json"))
    assert len(parsed_json) == 1
    assert parsed_json[0]["d"] == "2024-09-08"
    assert parsed_json[0]["dec"] == "12.50"
    assert parsed_json[0]["f"] == "nan"
    assert parsed_json[0]["f_2"] is None

    parsed_csv = list(csv.reader(io.StringIO(format_query_result(result, "csv"))))
    assert parsed_csv[0] == ["d", "ts", "dec", "f", "f"]
    assert parsed_csv[1][0] == "2024-09-08"
    assert parsed_csv[1][4] == ""

    table_text = format_query_result(result, "table")
    assert "2024-09-08" in table_text
    assert "NULL" in table_text

    empty_profile = TableProfileResult(table="bronze_nflverse.empty", has_season=True, entries=())
    assert json.loads(format_table_profile(empty_profile, "json")) == {
        "table": "bronze_nflverse.empty",
        "has_season": True,
        "entries": [],
    }
    assert not math.isnan(0.0)


def test_cli_query_and_profile_commands_and_error_exit_codes(tmp_path: Path, run_cli):
    lake = _write_sample_lake(tmp_path / "lake")
    sql_file = tmp_path / "query.sql"
    sql_file.write_text("SELECT game_id, home_score FROM silver.game ORDER BY season", encoding="utf-8")

    code, out, err = run_cli(lake.root_dir, "query", "SELECT count(*) AS n FROM silver.play", "--format", "json")
    assert code == 0 and err == ""
    assert json.loads(out) == [{"n": 2}]

    code, out, _ = run_cli(lake.root_dir, "query", "--file", str(sql_file), "--format", "csv")
    assert code == 0
    assert list(csv.reader(io.StringIO(out))) == [
        ["game_id", "home_score"],
        ["2023_01_BUF_NYJ", "22"],
        ["2024_01_BUF_MIA", "31"],
    ]

    code, out, _ = run_cli(lake.root_dir, "profile", "silver.game", "home_score", "--format", "json")
    assert code == 0
    profile_payload = json.loads(out)
    assert profile_payload["table"] == "silver.game"
    assert [entry["season"] for entry in profile_payload["entries"]] == [2023, 2024]

    code, out, _ = run_cli(lake.root_dir, "profile", "bronze_nflverse.stats", "--format", "table")
    assert code == 0
    assert "bronze_nflverse.stats" in out
    assert "air_yards" in out

    code, out, _ = run_cli(lake.root_dir, "profile", "bronze_nflverse.stats", "yards", "--format", "csv")
    assert code == 0
    profile_csv = list(csv.reader(io.StringIO(out)))
    assert profile_csv[0] == [
        "season",
        "column",
        "data_type",
        "row_count",
        "non_null_count",
        "null_rate",
        "distinct_count",
        "min_value",
        "median_value",
        "max_value",
    ]
    assert [row[0] for row in profile_csv[1:]] == ["2023", "2024"]

    _write_sample_snapshot(
        lake,
        "frozen_1",
        pl.DataFrame({"game_id": ["snap_game"], "season": [2025], "home_score": [27]}),
    )
    code, out, _ = run_cli(
        lake.root_dir, "query", "SELECT game_id FROM silver.game", "--snapshot", "frozen_1", "--format", "json"
    )
    assert code == 0 and json.loads(out) == [{"game_id": "snap_game"}]
    code, out, _ = run_cli(
        lake.root_dir, "profile", "silver.game", "home_score", "--snapshot", "frozen_1", "--format", "json"
    )
    assert code == 0 and [entry["season"] for entry in json.loads(out)["entries"]] == [2025]

    copy_out = tmp_path / "blocked.parquet"
    for bad_args in (
        ("query", f"COPY (SELECT 1) TO '{copy_out.as_posix()}'"),
        ("query", "SELECT 1; SELECT 2"),
        ("query", "SELECT FROM"),
        ("query", "--file", str(tmp_path / "missing.sql")),
        ("query", "SELECT 1", "--snapshot", "missing_snap"),
        ("profile", "silver.no_such_table"),
        ("profile", "silver.game", "no_such_col"),
    ):
        code, _, err = run_cli(lake.root_dir, *bad_args)
        assert code == 1
        assert "ERROR" in err and "Traceback" not in err
    assert not copy_out.exists()

    for arg_error in (
        ("query",),
        ("query", "SELECT 1", "--file", str(sql_file)),
        ("query", "SELECT 1", "--format", "xml"),
        ("profile", "silver.game", "--format", "xml"),
    ):
        code, _, _ = run_cli(lake.root_dir, *arg_error)
        assert code == 2


def test_empty_bronze_markets_views_match_compaction_schemas(tmp_path: Path):
    lake = LakeStore(tmp_path)
    lake.markets_dir.mkdir(parents=True, exist_ok=True)
    polars_to_duckdb: dict[object, str] = {
        pl.String: "VARCHAR",
        pl.Int32: "INTEGER",
        pl.Int64: "BIGINT",
        pl.Float64: "DOUBLE",
        pl.Boolean: "BOOLEAN",
        pl.Binary: "BLOB",
        pl.Datetime("us", "UTC"): "TIMESTAMP WITH TIME ZONE",
    }
    expected_tables = (
        ("observations", OBSERVATIONS_SCHEMA),
        ("blobs", BLOBS_SCHEMA),
        ("cycles", CYCLES_SCHEMA),
        ("backfill", BACKFILL_SCHEMA),
        ("dlq", DLQ_SCHEMA),
        ("drift", DRIFT_SCHEMA),
    )
    hive_columns = [("source", "VARCHAR"), ("dt", "VARCHAR"), ("hr", "VARCHAR")]
    with connect_lake(lake.root_dir) as conn:
        for table_name, schema in expected_tables:
            rows = conn.execute(f"DESCRIBE bronze_markets.{table_name}").fetchall()
            actual = [(str(row[0]), str(row[1])) for row in rows]
            expected = [(col, polars_to_duckdb[dtype]) for col, dtype in schema.items()] + hive_columns
            assert actual == expected


def test_execution_budget_validation_scoping_env_and_duckdb_config(monkeypatch: pytest.MonkeyPatch):
    budget = ExecutionBudget(max_processes=2, max_threads=4, duckdb_threads=1, duckdb_memory_limit=" 1GB ")
    assert budget.duckdb_memory_limit == "1GB"
    assert ExecutionBudget.__slots__ == ("max_processes", "max_threads", "duckdb_threads", "duckdb_memory_limit")
    with pytest.raises(FrozenInstanceError):
        budget.max_threads = 8

    for bad_kwargs in (
        {"max_processes": 0},
        {"max_threads": -1},
        {"duckdb_threads": 0},
        {"duckdb_threads": True},
        {"duckdb_memory_limit": "   "},
    ):
        with pytest.raises(ValueError):
            ExecutionBudget(**bad_kwargs)

    baseline = default_execution_budget()
    with use_execution_budget(ExecutionBudget(max_threads=3, duckdb_threads=1, duckdb_memory_limit="512MB")) as outer:
        assert outer.max_threads == 3
        assert duckdb_thread_limit() == 1
        assert duckdb_memory_limit() == "512MB"
        assert duckdb_connect_config() == {"threads": 1, "memory_limit": "512MB"}
        with use_execution_budget(None) as same:
            assert same == outer
        with ThreadPoolExecutor(max_workers=1) as pool:
            worker_budget = pool.submit(contextvars.copy_context().run, default_execution_budget).result()
        assert worker_budget == outer
        with use_execution_budget(ExecutionBudget(max_threads=2)) as inner:
            assert inner.max_threads == 2
            assert inner.duckdb_threads == 1
            assert inner.duckdb_memory_limit == "512MB"
        assert default_execution_budget() == outer
        with pytest.raises(RuntimeError), use_execution_budget(ExecutionBudget(max_threads=5)):
            raise RuntimeError("abort")
        assert default_execution_budget() == outer
    assert default_execution_budget() == baseline

    monkeypatch.delenv("NFL_LAKE_MAX_THREADS", raising=False)
    monkeypatch.delenv("NFL_LAKE_DUCKDB_THREADS", raising=False)
    monkeypatch.delenv("NFL_LAKE_DUCKDB_MEMORY_LIMIT", raising=False)
    prev_configured = default_execution_budget()
    try:
        configure_execution_budget(
            ExecutionBudget(max_processes=4, max_threads=8, duckdb_threads=4, duckdb_memory_limit="4GB")
        )
        assert default_execution_budget() == ExecutionBudget(
            max_processes=4, max_threads=8, duckdb_threads=4, duckdb_memory_limit="4GB"
        )

        monkeypatch.setenv("NFL_LAKE_MAX_THREADS", "6")
        monkeypatch.setenv("NFL_LAKE_DUCKDB_THREADS", "2")
        monkeypatch.setenv("NFL_LAKE_DUCKDB_MEMORY_LIMIT", "1536MB")
        assert default_execution_budget() == ExecutionBudget(
            max_processes=4, max_threads=6, duckdb_threads=2, duckdb_memory_limit="1536MB"
        )
        assert resolve_max_threads(20, default_cap=16) == 6
        assert resolve_max_threads(20, ExecutionBudget(max_threads=24), default_cap=16) == 20

        with use_execution_budget(ExecutionBudget(max_threads=3)) as active_inherited:
            assert active_inherited == ExecutionBudget(
                max_processes=4, max_threads=3, duckdb_threads=2, duckdb_memory_limit="1536MB"
            )
            assert resolve_max_threads(20, default_cap=16) == 3

        with use_execution_budget(ExecutionBudget(max_threads=2), inherit=False) as isolated:
            assert isolated == ExecutionBudget(max_threads=2)
            assert default_execution_budget() == ExecutionBudget(max_threads=2)
            assert resolve_max_threads(20, default_cap=16) == 2
            with use_execution_budget(ExecutionBudget(duckdb_threads=1)) as nested_isolated:
                assert nested_isolated == ExecutionBudget(max_threads=2, duckdb_threads=1)

        with use_execution_budget(ExecutionBudget(), inherit=False) as empty_isolated:
            assert empty_isolated == ExecutionBudget()
            assert resolve_max_threads(20, default_cap=16) == 16

        configure_execution_budget(ExecutionBudget())
        monkeypatch.delenv("NFL_LAKE_MAX_THREADS", raising=False)
        assert resolve_max_threads(20, default_cap=16) == 16
    finally:
        configure_execution_budget(prev_configured)

    explicit = ExecutionBudget(max_threads=2, duckdb_threads=1, duckdb_memory_limit="256MB")
    resolved = resolve_execution_budget(explicit)
    assert resolved.max_threads == 2
    assert resolved.duckdb_threads == 1
    assert resolved.duckdb_memory_limit == "256MB"
    con = open_utc_duckdb(explicit)
    try:
        tz, threads = con.execute("SELECT current_setting('TimeZone'), current_setting('threads')").fetchall()[0]
        assert tz == "UTC"
        assert int(threads) == 1
    finally:
        con.close()
