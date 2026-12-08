"""Tests for `nfl_lake.platform.draftkings` and the DraftKings Silver NFL validation checks."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import duckdb
import polars as pl
import pytest
import yaml
from conftest import words
from pydantic import ValidationError

from nfl_lake.platform.draftkings import (
    DEFAULT_DRAFTKINGS_MACROS_PATH,
    DEFAULT_DRAFTKINGS_PATH,
    dst_points_sql,
    dst_touchdowns_sql,
    generate_draftkings_macros_sql,
    load_draftkings_rules,
    offense_points_sql,
    register_draftkings_macros,
)
from nfl_lake.silver.nfl.checks import build_core_validation_checks, run_checks
from nfl_lake.silver.nfl.core import CORE_TABLE_KEYS

STAT_KEYS_OFFENSE = tuple(
    words(
        "passing_yards passing_tds passing_interceptions rushing_yards rushing_tds receiving_yards receiving_tds "
        "receptions fumbles_lost_total passing_2pt_conversions rushing_2pt_conversions receiving_2pt_conversions "
        "special_teams_tds offensive_fumble_recovery_tds"
    )
)
STAT_KEYS_DST = tuple(
    words(
        "team_def_sacks def_interceptions fumble_recovery_opp def_safeties def_tds special_teams_tds "
        "fumble_recovery_tds offensive_fumble_recovery_tds def_punt_blocks def_pat_blocks def_fg_blocks "
        "def_2pt_made points_allowed_excluding_offense"
    )
)


def _off_row(**overrides: object) -> dict[str, object]:
    return {**dict.fromkeys(STAT_KEYS_OFFENSE, 0), **overrides}


def _dst_row(**overrides: object) -> dict[str, object]:
    return {**dict.fromkeys(STAT_KEYS_DST, 0), **overrides}


def _duckdb_type(key: str, val: object) -> str:
    if isinstance(val, str):
        return "VARCHAR"
    if key in {"def_sacks", "team_def_sacks"} or isinstance(val, float):
        return "DOUBLE"
    return "BIGINT"


def _duckdb_eval_one(sql_expr: str, row: dict[str, object]) -> float | int | None:
    connection = duckdb.connect(":memory:")
    try:
        cols_ddl = ", ".join(f"{key} {_duckdb_type(key, val)}" for key, val in row.items())
        placeholders = ", ".join("?" for _ in row)
        connection.execute(f"CREATE TABLE tbl ({cols_ddl})")
        connection.execute(f"INSERT INTO tbl VALUES ({placeholders})", list(row.values()))
        result = connection.execute(f"SELECT {sql_expr} FROM tbl").fetchone()
    finally:
        connection.close()
    assert result is not None
    return result[0]


def test_load_default_draftkings_rules():
    rules = load_draftkings_rules(DEFAULT_DRAFTKINGS_PATH)
    assert rules.offense.passing_yards == 0.04
    assert rules.offense.passing_300_yards_bonus.threshold == 300
    assert rules.offense.passing_300_yards_bonus.points == 3
    assert rules.dst.sacks == 1


def test_compiled_draftkings_macros_sql_matches_generator():
    sql = DEFAULT_DRAFTKINGS_MACROS_PATH.read_text(encoding="utf-8")
    assert sql == generate_draftkings_macros_sql(load_draftkings_rules())
    assert max(len(line) for line in sql.splitlines()) <= 120


def test_draftkings_macros_match_legacy_sql_across_edges_and_left_join_nulls(tmp_path: Path):
    offense_cases = [
        _off_row(passing_yards=61, rushing_yards=8),
        _off_row(passing_yards=299, passing_tds=2, rushing_yards=99, receiving_yards=99),
        _off_row(
            passing_yards=300,
            passing_tds=3,
            passing_interceptions=1,
            rushing_yards=100,
            rushing_tds=1,
            receiving_yards=100,
            receiving_tds=1,
            receptions=7,
            fumbles_lost_total=1,
            passing_2pt_conversions=1,
            rushing_2pt_conversions=1,
            receiving_2pt_conversions=1,
            special_teams_tds=1,
            offensive_fumble_recovery_tds=1,
        ),
        _off_row(),
        {k: None for k in STAT_KEYS_OFFENSE},
    ]
    dst_cases = [
        _dst_row(points_allowed_excluding_offense=0, team_def_sacks=4.0, def_safeties=1),
        _dst_row(points_allowed_excluding_offense=6, def_interceptions=2, def_punt_blocks=1),
        _dst_row(points_allowed_excluding_offense=13, fumble_recovery_opp=1, def_pat_blocks=1),
        _dst_row(points_allowed_excluding_offense=20, fumble_recovery_tds=2, offensive_fumble_recovery_tds=1),
        _dst_row(points_allowed_excluding_offense=27, def_tds=1, special_teams_tds=1, def_fg_blocks=1),
        _dst_row(points_allowed_excluding_offense=34, def_2pt_made=1),
        _dst_row(points_allowed_excluding_offense=35),
        _dst_row(points_allowed_excluding_offense=-1, team_def_sacks=2.0),
        _dst_row(points_allowed_excluding_offense=None, team_def_sacks=2.0),
        _dst_row(points_allowed_excluding_offense=float("nan")),
        _dst_row(points_allowed_excluding_offense=float("inf")),
    ]

    raw_custom = yaml.safe_load(DEFAULT_DRAFTKINGS_PATH.read_text(encoding="utf-8"))
    raw_custom["offense"]["passing_tds"] = 6
    raw_custom["offense"]["passing_300_yards_bonus"] = {"threshold": 250, "points": 5}
    raw_custom["dst"]["points_allowed_brackets"] = {"0-3": 12, "4-10": 5, "11+": -2}
    custom_path = tmp_path / "custom_dk.yml"
    custom_path.write_text(yaml.safe_dump(raw_custom), encoding="utf-8")
    custom_rules = load_draftkings_rules(custom_path)

    for rules_arg in (None, custom_rules):
        connection = duckdb.connect(":memory:")
        try:
            register_draftkings_macros(connection, rules_arg)

            off_cols_ddl = ", ".join(f"{k} DOUBLE" for k in STAT_KEYS_OFFENSE)
            connection.execute(f"CREATE TABLE pg (row_id INTEGER, {off_cols_ddl})")
            for idx, row in enumerate(offense_cases):
                vals = [idx, *[row[k] for k in STAT_KEYS_OFFENSE]]
                placeholders = ", ".join("?" for _ in vals)
                connection.execute(f"INSERT INTO pg VALUES ({placeholders})", vals)
            connection.execute("CREATE TABLE pg_keys (row_id INTEGER)")
            for idx in range(len(offense_cases) + 1):
                connection.execute("INSERT INTO pg_keys VALUES (?)", [idx])

            off_rows = connection.execute(
                f"SELECT k.row_id, {offense_points_sql(rules_arg, alias='pg')}, dk_offense_points_row(pg) "
                "FROM pg_keys k LEFT JOIN pg USING (row_id) ORDER BY k.row_id"
            ).fetchall()
            assert len(off_rows) == len(offense_cases) + 1
            for _, legacy_val, macro_val in off_rows:
                assert macro_val == legacy_val

            dst_cols_ddl = ", ".join(f"{k} DOUBLE" for k in STAT_KEYS_DST)
            connection.execute(f"CREATE TABLE tg (row_id INTEGER, {dst_cols_ddl})")
            for idx, row in enumerate(dst_cases):
                vals = [idx, *[row[k] for k in STAT_KEYS_DST]]
                placeholders = ", ".join("?" for _ in vals)
                connection.execute(f"INSERT INTO tg VALUES ({placeholders})", vals)
            connection.execute("CREATE TABLE tg_keys (row_id INTEGER)")
            for idx in range(len(dst_cases) + 1):
                connection.execute("INSERT INTO tg_keys VALUES (?)", [idx])

            dst_rows = connection.execute(
                f"SELECT k.row_id, {dst_points_sql(rules_arg, alias='tg')}, dk_dst_points_row(tg), "
                f"{dst_touchdowns_sql(alias='tg')}, dk_dst_touchdowns_row(tg) "
                "FROM tg_keys k LEFT JOIN tg USING (row_id) ORDER BY k.row_id"
            ).fetchall()
            assert len(dst_rows) == len(dst_cases) + 1
            for _, legacy_pts, macro_pts, legacy_tds, macro_tds in dst_rows:
                assert macro_pts == legacy_pts
                assert macro_tds == legacy_tds
        finally:
            connection.close()


def test_custom_yaml_weights_propagate_to_duckdb_sql(tmp_path: Path):
    raw = yaml.safe_load(DEFAULT_DRAFTKINGS_PATH.read_text(encoding="utf-8"))
    raw["offense"]["passing_tds"] = 6
    raw["offense"]["passing_300_yards_bonus"] = {"threshold": 250, "points": 5}
    raw["dst"]["points_allowed_brackets"] = {"0-3": 12, "4-10": 5, "11+": -2}

    custom_path = tmp_path / "custom_draftkings.yml"
    custom_path.write_text(yaml.safe_dump(raw), encoding="utf-8")
    rules = load_draftkings_rules(custom_path)

    player_row = _off_row(passing_yards=260, passing_tds=2)
    assert _duckdb_eval_one(offense_points_sql(rules), player_row) == pytest.approx(260 * 0.04 + 2 * 6 + 5)
    assert _duckdb_eval_one(dst_points_sql(rules), _dst_row(points_allowed_excluding_offense=4)) == pytest.approx(5.0)


def _with_extra_offense_field(raw: dict) -> None:
    raw["offense"]["extra_unknown"] = 1


def _with_pa_brackets(brackets: dict[str, float]):
    def _apply(raw: dict) -> None:
        raw["dst"]["points_allowed_brackets"] = brackets

    return _apply


@pytest.mark.parametrize(
    "mutator",
    [
        _with_extra_offense_field,
        _with_pa_brackets({"0": 10, "2-6": 7, "7+": 0}),
        _with_pa_brackets({"0-6": 7, "5-10": 4, "11+": 0}),
        _with_pa_brackets({"1-6": 7, "7+": 0}),
        _with_pa_brackets({"0": 10, "1-6": 7}),
    ],
)
def test_invalid_draftkings_yaml_rejected(tmp_path: Path, mutator):
    raw = yaml.safe_load(DEFAULT_DRAFTKINGS_PATH.read_text(encoding="utf-8"))
    mutator(raw)
    bad_path = tmp_path / "bad_draftkings.yml"
    bad_path.write_text(yaml.safe_dump(raw), encoding="utf-8")
    with pytest.raises(ValidationError):
        load_draftkings_rules(bad_path)


def test_edge_cases_return_fumbles_st_fumble_tds_and_brackets():
    assert _duckdb_eval_one(offense_points_sql(), _off_row(fumbles_lost_total=1)) == pytest.approx(-1.0)
    kicking_unit = _dst_row(fumble_recovery_tds=1, points_allowed_excluding_offense=14)
    assert _duckdb_eval_one(dst_points_sql(), kicking_unit) == pytest.approx(7.0)
    assert _duckdb_eval_one(dst_points_sql(), {**kicking_unit, "offensive_fumble_recovery_tds": 1}) == pytest.approx(
        1.0
    )
    assert _duckdb_eval_one(
        dst_points_sql(), _dst_row(team_def_sacks=2, def_sacks=1.0, points_allowed_excluding_offense=14)
    ) == pytest.approx(3.0)
    assert _duckdb_eval_one(dst_points_sql(), _dst_row(points_allowed_excluding_offense=None)) is None


def test_section_5_anchor_scores():
    offense_cases = (
        ({"passing_yards": 61, "rushing_yards": 8}, 3.24),
        ({"passing_yards": 269, "passing_tds": 2, "rushing_yards": 1}, 18.86),
        ({"receptions": 4, "receiving_yards": 40}, 8.0),
        ({"receptions": 3, "receiving_yards": 30}, 6.0),
        ({"receptions": 9, "receiving_yards": 198, "receiving_tds": 2, "receiving_2pt_conversions": 1}, 45.8),
        ({"passing_yards": 333, "passing_tds": 2, "passing_interceptions": 1, "rushing_yards": 66}, 29.92),
        (
            {
                "passing_yards": 497,
                "passing_tds": 4,
                "passing_interceptions": 3,
                "rushing_yards": 11,
                "passing_2pt_conversions": 1,
            },
            38.98,
        ),
        (
            {
                "rushing_yards": 159,
                "rushing_tds": 1,
                "receptions": 3,
                "receiving_yards": 40,
                "receiving_tds": 1,
                "fumbles_lost_total": 1,
            },
            36.9,
        ),
        ({}, 0.0),
    )
    for stats, expected in offense_cases:
        assert _duckdb_eval_one(offense_points_sql(), _off_row(**stats)) == pytest.approx(expected)

    assert _duckdb_eval_one(
        dst_points_sql(),
        _dst_row(team_def_sacks=3.0, def_interceptions=3, def_tds=2, points_allowed_excluding_offense=32),
    ) == pytest.approx(20.0)
    assert _duckdb_eval_one(
        dst_points_sql(), _dst_row(def_interceptions=2, points_allowed_excluding_offense=29)
    ) == pytest.approx(3.0)


def _write_draftkings_synthetic_lake(
    root: Path, *, include_anchors: bool = True, season_override: int | None = None
) -> None:
    core_dir = root / "silver" / "nfl"
    clean_dir = root / "bronze" / "nflverse" / "clean"
    set_aside_dir = root / "bronze" / "nflverse" / "set_aside"
    (core_dir / "play").mkdir(parents=True, exist_ok=True)
    set_aside_dir.mkdir(parents=True, exist_ok=True)

    for rel in (
        "schedules/games.parquet",
        "players/players.parquet",
        "depth_charts_snapshot/depth_charts_2025.parquet",
        "depth_charts_week/depth_charts_2024.parquet",
        "pbp/play_by_play_2024.parquet",
        "stats_player_week/stats_player_week_2024.parquet",
        "snap_counts/snap_counts_2024.parquet",
    ):
        (clean_dir / rel).parent.mkdir(parents=True, exist_ok=True)
        pl.DataFrame({"placeholder": [1]}).write_parquet(clean_dir / rel)

    games = (
        [
            ("2024_01_NYJ_SF", 2024, 1, "REG", "SF", "NYJ", 32, 19),
            ("2024_03_CAR_LV", 2024, 3, "REG", "LV", "CAR", 22, 36),
            ("2024_07_NYJ_PIT", 2024, 7, "REG", "PIT", "NYJ", 37, 15),
            ("2024_09_JAX_PHI", 2024, 9, "REG", "PHI", "JAX", 28, 23),
            ("2024_13_CLE_DEN", 2024, 13, "REG", "DEN", "CLE", 41, 32),
            ("2024_15_NYJ_JAX", 2024, 15, "REG", "JAX", "NYJ", 25, 32),
            ("2023_22_SF_KC", 2023, 22, "SB", "KC", "SF", 25, 22),
            ("2025_03_NYJ_TB", 2025, 3, "REG", "TB", "NYJ", 29, 27),
            ("2015_01_CIN_OAK", 2015, 1, "REG", "LV", "CIN", 13, 33),
        ]
        if include_anchors
        else [("2014_01_BUF_CHI", season_override or 2014, 1, "REG", "CHI", "BUF", 20, 23)]
    )
    pl.DataFrame(
        games,
        schema=words("game_id season week game_type home_team away_team home_score away_score"),
        orient="row",
    ).with_columns(
        pl.lit(season_override).alias("season") if season_override is not None else pl.col("season"),
        pl.lit(datetime(2024, 9, 8, 17, 0, tzinfo=UTC)).alias("kickoff_utc"),
    ).write_parquet(core_dir / "game.parquet")

    def _tg_row(game_id: str, team: str, season: int, week: int, def_sacks: float, **stats: int) -> dict[str, object]:
        return {
            "game_id": game_id,
            "team": team,
            "season": season,
            "week": week,
            "def_sacks": def_sacks,
            **_dst_row(**stats),
        }

    team_rows = (
        [
            _tg_row(
                "2024_13_CLE_DEN",
                "DEN",
                2024,
                13,
                3.0,
                team_def_sacks=3,
                def_interceptions=3,
                def_tds=2,
                points_allowed_excluding_offense=32,
            ),
            _tg_row("2024_13_CLE_DEN", "CLE", 2024, 13, 0.0, def_interceptions=2, points_allowed_excluding_offense=29),
        ]
        if include_anchors
        else [
            _tg_row(
                "2014_01_BUF_CHI",
                "CHI",
                season_override or 2014,
                1,
                2.0,
                team_def_sacks=2,
                def_interceptions=1,
                points_allowed_excluding_offense=23,
            )
        ]
    )
    pl.DataFrame(team_rows).write_parquet(core_dir / "team_game.parquet")

    pg_base = dict.fromkeys(
        words(
            "passing_yards passing_tds passing_interceptions rushing_yards rushing_tds receiving_yards receiving_tds "
            "receptions fumbles_lost_total sack_fumbles_lost rushing_fumbles_lost receiving_fumbles_lost "
            "passing_2pt_conversions rushing_2pt_conversions receiving_2pt_conversions special_teams_tds offensive_fumble_recovery_tds"
        ),
        0,
    )

    def _pg_row(game_id: str, gsis_id: str, season: int, team: str, ppr: float, **stats: int) -> dict[str, object]:
        return {
            "game_id": game_id,
            "gsis_id": gsis_id,
            "season": season,
            "team": team,
            "fantasy_points_ppr": ppr,
            **pg_base,
            **stats,
        }

    player_rows = (
        [
            _pg_row("2015_01_CIN_OAK", "00-0031280", 2015, "LV", 3.24, passing_yards=61, rushing_yards=8),
            _pg_row(
                "2015_01_CIN_OAK", "00-0027973", 2015, "CIN", 18.86, passing_yards=269, passing_tds=2, rushing_yards=1
            ),
            _pg_row("2024_03_CAR_LV", "00-0031381", 2024, "LV", 8.0, receptions=4, receiving_yards=40),
            _pg_row("2024_07_NYJ_PIT", "00-0031381", 2024, "NYJ", 6.0, receptions=3, receiving_yards=30),
            _pg_row(
                "2024_15_NYJ_JAX",
                "00-0031381",
                2024,
                "NYJ",
                42.8,
                receptions=9,
                receiving_yards=198,
                receiving_tds=2,
                receiving_2pt_conversions=1,
            ),
            _pg_row(
                "2023_22_SF_KC",
                "00-0033873",
                2023,
                "KC",
                25.92,
                passing_yards=333,
                passing_tds=2,
                passing_interceptions=1,
                rushing_yards=66,
            ),
            _pg_row(
                "2024_13_CLE_DEN",
                "00-0031503",
                2024,
                "CLE",
                32.98,
                passing_yards=497,
                passing_tds=4,
                passing_interceptions=3,
                rushing_yards=11,
                passing_2pt_conversions=1,
            ),
            _pg_row(
                "2024_09_JAX_PHI",
                "00-0034844",
                2024,
                "PHI",
                32.9,
                rushing_yards=159,
                rushing_tds=1,
                receptions=3,
                receiving_yards=40,
                receiving_tds=1,
                fumbles_lost_total=1,
                rushing_fumbles_lost=1,
            ),
            _pg_row("2025_03_NYJ_TB", "00-0038129", 2025, "TB", 0.0),
        ]
        if include_anchors
        else [_pg_row("2014_01_BUF_CHI", "00-0000001", season_override or 2014, "CHI", 10.0, passing_yards=250)]
    )
    pl.DataFrame(player_rows).write_parquet(core_dir / "player_game.parquet")
    pl.DataFrame({"gsis_id": ["00-0031280"]}).write_parquet(core_dir / "player.parquet")
    pl.DataFrame({"game_id": ["2024_01_NYJ_SF"], "play_id": [1]}).write_parquet(core_dir / "play" / "play_2024.parquet")
    pl.DataFrame(
        {"snapshot_utc": [datetime(2025, 1, 1, tzinfo=UTC)], "team": ["SF"], "pos_id": ["QB"], "pos_rank": [1]}
    ).write_parquet(core_dir / "depth_chart_snapshot.parquet")


def _run_draftkings_report(root: Path):
    connection = duckdb.connect(":memory:")
    try:
        checks = build_core_validation_checks(
            root / "silver" / "nfl",
            root / "bronze" / "nflverse" / "clean",
            root / "bronze" / "nflverse" / "set_aside",
            CORE_TABLE_KEYS,
            connection=connection,
        )
        draftkings_checks = [check for check in checks if check.name.startswith("dk_")]
        return run_checks(connection, draftkings_checks)
    finally:
        connection.close()


def _run_draftkings_checks(root: Path) -> dict[str, int]:
    report = _run_draftkings_report(root)
    assert all(outcome.query_error is None for outcome in report.outcomes)
    return {outcome.name: outcome.failure_count for outcome in report.outcomes}


@pytest.mark.parametrize(("include_anchors", "season_override"), [(True, None), (False, 2014)])
def test_draftkings_core_checks_pass_on_valid_synthetic_lake(
    tmp_path: Path, include_anchors: bool, season_override: int | None
):
    _write_draftkings_synthetic_lake(tmp_path, include_anchors=include_anchors, season_override=season_override)
    assert _run_draftkings_checks(tmp_path) == {"dk_offense_reconciles_ppr": 0, "dk_anchor_scores_exact": 0}


def test_draftkings_core_checks_detect_ppr_and_anchor_tampering(tmp_path: Path):
    _write_draftkings_synthetic_lake(tmp_path, include_anchors=True)
    pg_path = tmp_path / "silver" / "nfl" / "player_game.parquet"
    pg = pl.read_parquet(pg_path)
    pg_tampered = pg.with_columns(
        pl.when((pl.col("game_id") == "2024_09_JAX_PHI") & (pl.col("gsis_id") == "00-0034844"))
        .then(1.0)
        .otherwise(pl.col("fantasy_points_ppr"))
        .alias("fantasy_points_ppr"),
    )
    pg_tampered.write_parquet(pg_path)

    tg_path = tmp_path / "silver" / "nfl" / "team_game.parquet"
    tg = pl.read_parquet(tg_path)
    tg.with_columns(
        pl.when(pl.col("team") == "CLE")
        .then(41)
        .otherwise(pl.col("points_allowed_excluding_offense"))
        .alias("points_allowed_excluding_offense")
    ).write_parquet(tg_path)

    counts = _run_draftkings_checks(tmp_path)
    assert counts["dk_offense_reconciles_ppr"] == 1
    assert counts["dk_anchor_scores_exact"] == 2


def test_draftkings_checks_fail_loudly_on_dropped_scoring_columns(tmp_path: Path):
    for table_file, dropped_col, expected_failing in (
        ("player_game.parquet", "fumbles_lost_total", {"dk_offense_reconciles_ppr", "dk_anchor_scores_exact"}),
        ("team_game.parquet", "def_punt_blocks", {"dk_anchor_scores_exact"}),
    ):
        lake_dir = tmp_path / f"drop_{dropped_col}"
        _write_draftkings_synthetic_lake(lake_dir, include_anchors=True)
        parquet_path = lake_dir / "silver" / "nfl" / table_file
        pl.read_parquet(parquet_path).drop(dropped_col).write_parquet(parquet_path)

        report = _run_draftkings_report(lake_dir)
        outcomes_by_name = {outcome.name: outcome for outcome in report.outcomes}
        assert set(outcomes_by_name) == {"dk_offense_reconciles_ppr", "dk_anchor_scores_exact"}
        assert not report.passed
        error_names = {outcome.name for outcome in report.errors}
        assert expected_failing <= error_names
        for check_name in expected_failing:
            assert outcomes_by_name[check_name].query_error is not None


def test_draftkings_checks_fail_loudly_on_corrupt_player_game(tmp_path: Path):
    _write_draftkings_synthetic_lake(tmp_path, include_anchors=True)
    (tmp_path / "silver" / "nfl" / "player_game.parquet").write_bytes(b"not a parquet file")

    with pytest.raises(duckdb.Error):
        _run_draftkings_report(tmp_path)
