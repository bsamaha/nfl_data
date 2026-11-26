"""Tests for `nfl_lake.draftkings` and the DraftKings core validation checks."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import duckdb
import polars as pl
import pytest
import yaml
from pydantic import ValidationError

from nfl_lake.checks import build_core_validation_checks, run_checks
from nfl_lake.core import CORE_TABLE_KEYS
from nfl_lake.draftkings import (
    DEFAULT_DRAFTKINGS_PATH,
    dst_points_sql,
    kicker_points_sql,
    load_draftkings_rules,
    offense_points_sql,
)

STAT_KEYS_OFFENSE = (
    "passing_yards",
    "passing_tds",
    "passing_interceptions",
    "rushing_yards",
    "rushing_tds",
    "receiving_yards",
    "receiving_tds",
    "receptions",
    "fumbles_lost_total",
    "passing_2pt_conversions",
    "rushing_2pt_conversions",
    "receiving_2pt_conversions",
    "special_teams_tds",
    "offensive_fumble_recovery_tds",
)
STAT_KEYS_KICKER = (
    "fg_made_0_19",
    "fg_made_20_29",
    "fg_made_30_39",
    "fg_made_40_49",
    "fg_made_50_59",
    "fg_made_60_",
    "pat_made",
)
STAT_KEYS_DST = (
    "team_def_sacks",
    "def_interceptions",
    "fumble_recovery_opp",
    "def_safeties",
    "def_tds",
    "special_teams_tds",
    "fumble_recovery_tds",
    "offensive_fumble_recovery_tds",
    "def_punt_blocks",
    "def_pat_blocks",
    "def_fg_blocks",
    "def_2pt_made",
    "points_allowed_excluding_offense",
)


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
    assert rules.kicker.fg_50_plus == 5.0
    assert rules.contest_formats.showdown.captain_multiplier.points == 1.5
    assert rules.contest_formats.bestball.rounds[4] == (17,)


def test_custom_yaml_weights_propagate_to_duckdb_sql(tmp_path: Path):
    raw = yaml.safe_load(DEFAULT_DRAFTKINGS_PATH.read_text(encoding="utf-8"))
    raw["offense"]["passing_tds"] = 6
    raw["offense"]["passing_300_yards_bonus"] = {"threshold": 250, "points": 5}
    raw["kicker"]["fg_50_plus"] = 7
    raw["dst"]["points_allowed_brackets"] = {"0-3": 12, "4-10": 5, "11+": -2}

    custom_path = tmp_path / "custom_dk.yml"
    custom_path.write_text(yaml.safe_dump(raw), encoding="utf-8")
    rules = load_draftkings_rules(custom_path)

    player_row = {
        **dict.fromkeys(STAT_KEYS_OFFENSE, 0),
        **dict.fromkeys(STAT_KEYS_KICKER, 0),
        "passing_yards": 260,
        "passing_tds": 2,
        "fg_made_50_59": 1,
    }
    expected_offense = 260 * 0.04 + 2 * 6 + 5
    assert _duckdb_eval_one(offense_points_sql(rules), player_row) == pytest.approx(expected_offense)
    assert _duckdb_eval_one(kicker_points_sql(rules), player_row) == pytest.approx(7.0)

    dst_row = {**dict.fromkeys(STAT_KEYS_DST, 0), "points_allowed_excluding_offense": 4}
    assert _duckdb_eval_one(dst_points_sql(rules), dst_row) == pytest.approx(5.0)


def _with_extra_offense_field(raw: dict) -> None:
    raw["offense"]["extra_unknown"] = 1


def _with_pa_brackets(brackets: dict[str, float]):
    def _apply(raw: dict) -> None:
        raw["dst"]["points_allowed_brackets"] = brackets

    return _apply


def _with_duplicate_bestball_weeks(raw: dict) -> None:
    raw["contest_formats"]["bestball"]["rounds"] = {1: [1, 2], 2: [2, 3]}


def _with_out_of_range_bestball_week(raw: dict) -> None:
    raw["contest_formats"]["bestball"]["rounds"] = {1: [1, 19]}


@pytest.mark.parametrize(
    "mutator",
    [
        _with_extra_offense_field,
        _with_pa_brackets({"0": 10, "2-6": 7, "7+": 0}),
        _with_pa_brackets({"0-6": 7, "5-10": 4, "11+": 0}),
        _with_pa_brackets({"1-6": 7, "7+": 0}),
        _with_pa_brackets({"0": 10, "1-6": 7}),
        _with_duplicate_bestball_weeks,
        _with_out_of_range_bestball_week,
    ],
)
def test_invalid_draftkings_yaml_rejected(tmp_path: Path, mutator):
    raw = yaml.safe_load(DEFAULT_DRAFTKINGS_PATH.read_text(encoding="utf-8"))
    mutator(raw)
    bad_path = tmp_path / "bad_dk.yml"
    bad_path.write_text(yaml.safe_dump(raw), encoding="utf-8")
    with pytest.raises(ValidationError):
        load_draftkings_rules(bad_path)


def test_custom_bestball_week_18_accepted(tmp_path: Path):
    raw = yaml.safe_load(DEFAULT_DRAFTKINGS_PATH.read_text(encoding="utf-8"))
    raw["contest_formats"]["bestball"]["rounds"] = {1: [1, 18]}
    custom_path = tmp_path / "bb18_dk.yml"
    custom_path.write_text(yaml.safe_dump(raw), encoding="utf-8")
    rules = load_draftkings_rules(custom_path)
    assert rules.contest_formats.bestball.rounds[1] == (1, 18)


def test_edge_cases_return_fumbles_st_fumble_tds_and_brackets():
    return_fumbler = {**dict.fromkeys(STAT_KEYS_OFFENSE, 0), "fumbles_lost_total": 1}
    assert _duckdb_eval_one(offense_points_sql(), return_fumbler) == pytest.approx(-1.0)

    kicking_unit_st_fr_td = {
        **dict.fromkeys(STAT_KEYS_DST, 0),
        "fumble_recovery_tds": 1,
        "offensive_fumble_recovery_tds": 0,
        "special_teams_tds": 0,
        "points_allowed_excluding_offense": 14,
        "off_fr_sum": 1,
    }
    assert _duckdb_eval_one(dst_points_sql(), kicking_unit_st_fr_td) == pytest.approx(7.0)
    assert _duckdb_eval_one(
        dst_points_sql(), {**kicking_unit_st_fr_td, "offensive_fumble_recovery_tds": 1}
    ) == pytest.approx(1.0)
    assert _duckdb_eval_one(
        dst_points_sql(offensive_fumble_recovery_tds_expr="off_fr_sum"), kicking_unit_st_fr_td
    ) == pytest.approx(1.0)

    uncredited_team_sack = {
        **dict.fromkeys(STAT_KEYS_DST, 0),
        "team_def_sacks": 2,
        "def_sacks": 1.0,
        "points_allowed_excluding_offense": 14,
    }
    assert _duckdb_eval_one(dst_points_sql(), uncredited_team_sack) == pytest.approx(3.0)

    unplayed_dst = {**dict.fromkeys(STAT_KEYS_DST, 0), "points_allowed_excluding_offense": None}
    assert _duckdb_eval_one(dst_points_sql(), unplayed_dst) is None


def test_section_5_anchor_scores():
    carr = {**dict.fromkeys(STAT_KEYS_OFFENSE, 0), "passing_yards": 61, "rushing_yards": 8}
    dalton = {**dict.fromkeys(STAT_KEYS_OFFENSE, 0), "passing_yards": 269, "passing_tds": 2, "rushing_yards": 1}
    adams_wk3 = {**dict.fromkeys(STAT_KEYS_OFFENSE, 0), "receptions": 4, "receiving_yards": 40}
    adams_wk7 = {**dict.fromkeys(STAT_KEYS_OFFENSE, 0), "receptions": 3, "receiving_yards": 30}
    adams_wk15 = {
        **dict.fromkeys(STAT_KEYS_OFFENSE, 0),
        "receptions": 9,
        "receiving_yards": 198,
        "receiving_tds": 2,
        "receiving_2pt_conversions": 1,
    }
    mahomes = {
        **dict.fromkeys(STAT_KEYS_OFFENSE, 0),
        "passing_yards": 333,
        "passing_tds": 2,
        "passing_interceptions": 1,
        "rushing_yards": 66,
    }
    winston = {
        **dict.fromkeys(STAT_KEYS_OFFENSE, 0),
        "passing_yards": 497,
        "passing_tds": 4,
        "passing_interceptions": 3,
        "rushing_yards": 11,
        "passing_2pt_conversions": 1,
    }
    barkley = {
        **dict.fromkeys(STAT_KEYS_OFFENSE, 0),
        "rushing_yards": 159,
        "rushing_tds": 1,
        "receptions": 3,
        "receiving_yards": 40,
        "receiving_tds": 1,
        "fumbles_lost_total": 1,
    }
    otton = dict.fromkeys(STAT_KEYS_OFFENSE, 0)
    moody = {
        **dict.fromkeys(STAT_KEYS_KICKER, 0),
        "fg_made_20_29": 1,
        "fg_made_30_39": 1,
        "fg_made_40_49": 2,
        "fg_made_50_59": 2,
        "pat_made": 2,
    }
    den_dst = {
        **dict.fromkeys(STAT_KEYS_DST, 0),
        "team_def_sacks": 3.0,
        "def_interceptions": 3,
        "def_tds": 2,
        "points_allowed_excluding_offense": 32,
    }
    cle_dst = {
        **dict.fromkeys(STAT_KEYS_DST, 0),
        "def_interceptions": 2,
        "points_allowed_excluding_offense": 29,
    }

    for row, expected in (
        (carr, 3.24),
        (dalton, 18.86),
        (adams_wk3, 8.0),
        (adams_wk7, 6.0),
        (adams_wk15, 45.8),
        (mahomes, 29.92),
        (winston, 38.98),
        (barkley, 36.9),
        (otton, 0.0),
    ):
        assert _duckdb_eval_one(offense_points_sql(), row) == pytest.approx(expected)

    assert _duckdb_eval_one(kicker_points_sql(), moody) == pytest.approx(26.0)
    assert _duckdb_eval_one(dst_points_sql(), den_dst) == pytest.approx(20.0)
    assert _duckdb_eval_one(dst_points_sql(), cle_dst) == pytest.approx(3.0)


def _write_dk_synthetic_lake(root: Path, *, include_anchors: bool = True, season_override: int | None = None) -> None:
    core_dir = root / "core"
    clean_dir = root / "clean"
    set_aside_dir = root / "set_aside"
    core_dir.mkdir(parents=True, exist_ok=True)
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

    games = [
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
    if not include_anchors:
        games = [("2014_01_BUF_CHI", season_override or 2014, 1, "REG", "CHI", "BUF", 20, 23)]

    pl.DataFrame(
        [
            {
                "game_id": gid,
                "season": season_override or ssn,
                "week": wk,
                "game_type": gt,
                "home_team": ht,
                "away_team": at,
                "home_score": hs,
                "away_score": aws,
                "kickoff_utc": datetime(2024, 9, 8, 17, 0, tzinfo=UTC),
            }
            for gid, ssn, wk, gt, ht, at, hs, aws in games
        ]
    ).write_parquet(core_dir / "game.parquet")

    team_rows = (
        [
            {
                "game_id": "2024_13_CLE_DEN",
                "team": "DEN",
                "season": 2024,
                "week": 13,
                "def_sacks": 3.0,
                "team_def_sacks": 3,
                "def_interceptions": 3,
                "fumble_recovery_opp": 0,
                "def_safeties": 0,
                "def_tds": 2,
                "special_teams_tds": 0,
                "fumble_recovery_tds": 0,
                "offensive_fumble_recovery_tds": 0,
                "def_punt_blocks": 0,
                "def_pat_blocks": 0,
                "def_fg_blocks": 0,
                "def_2pt_made": 0,
                "points_allowed_excluding_offense": 32,
            },
            {
                "game_id": "2024_13_CLE_DEN",
                "team": "CLE",
                "season": 2024,
                "week": 13,
                "def_sacks": 0.0,
                "team_def_sacks": 0,
                "def_interceptions": 2,
                "fumble_recovery_opp": 0,
                "def_safeties": 0,
                "def_tds": 0,
                "special_teams_tds": 0,
                "fumble_recovery_tds": 0,
                "offensive_fumble_recovery_tds": 0,
                "def_punt_blocks": 0,
                "def_pat_blocks": 0,
                "def_fg_blocks": 0,
                "def_2pt_made": 0,
                "points_allowed_excluding_offense": 29,
            },
        ]
        if include_anchors
        else [
            {
                "game_id": "2014_01_BUF_CHI",
                "team": "CHI",
                "season": season_override or 2014,
                "week": 1,
                "def_sacks": 2.0,
                "team_def_sacks": 2,
                "def_interceptions": 1,
                "fumble_recovery_opp": 0,
                "def_safeties": 0,
                "def_tds": 0,
                "special_teams_tds": 0,
                "fumble_recovery_tds": 0,
                "offensive_fumble_recovery_tds": 0,
                "def_punt_blocks": 0,
                "def_pat_blocks": 0,
                "def_fg_blocks": 0,
                "def_2pt_made": 0,
                "points_allowed_excluding_offense": 23,
            }
        ]
    )
    pl.DataFrame(team_rows).write_parquet(core_dir / "team_game.parquet")

    def _pg_row(game_id: str, gsis_id: str, season: int, team: str, ppr: float, **stats: int) -> dict[str, object]:
        base: dict[str, object] = {
            "game_id": game_id,
            "gsis_id": gsis_id,
            "season": season,
            "team": team,
            "fantasy_points_ppr": ppr,
            "passing_yards": 0,
            "passing_tds": 0,
            "passing_interceptions": 0,
            "rushing_yards": 0,
            "rushing_tds": 0,
            "receiving_yards": 0,
            "receiving_tds": 0,
            "receptions": 0,
            "fumbles_lost_total": 0,
            "sack_fumbles_lost": 0,
            "rushing_fumbles_lost": 0,
            "receiving_fumbles_lost": 0,
            "passing_2pt_conversions": 0,
            "rushing_2pt_conversions": 0,
            "receiving_2pt_conversions": 0,
            "special_teams_tds": 0,
            "offensive_fumble_recovery_tds": 0,
            "fg_made": 0,
            "fg_made_0_19": 0,
            "fg_made_20_29": 0,
            "fg_made_30_39": 0,
            "fg_made_40_49": 0,
            "fg_made_50_59": 0,
            "fg_made_60_": 0,
            "pat_made": 0,
        }
        base.update(stats)
        return base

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
            _pg_row(
                "2024_01_NYJ_SF",
                "00-0038562",
                2024,
                "SF",
                0.0,
                fg_made=6,
                fg_made_20_29=1,
                fg_made_30_39=1,
                fg_made_40_49=2,
                fg_made_50_59=2,
                pat_made=2,
            ),
            _pg_row("2025_03_NYJ_TB", "00-0038129", 2025, "TB", 0.0),
        ]
        if include_anchors
        else [
            _pg_row("2014_01_BUF_CHI", "00-0000001", season_override or 2014, "CHI", 10.0, passing_yards=250),
        ]
    )
    pl.DataFrame(player_rows).write_parquet(core_dir / "player_game.parquet")

    pl.DataFrame({"gsis_id": ["00-0031280"]}).write_parquet(core_dir / "player.parquet")
    pl.DataFrame({"game_id": ["2024_01_NYJ_SF"], "play_id": [1]}).write_parquet(core_dir / "play" / "play_2024.parquet")
    pl.DataFrame({"season": [2024], "week": [1], "team": ["SF"], "gsis_id": ["00-0038562"]}).write_parquet(
        core_dir / "player_week_availability.parquet"
    )
    pl.DataFrame(
        {"snapshot_utc": [datetime(2025, 1, 1, tzinfo=UTC)], "team": ["SF"], "pos_id": ["QB"], "pos_rank": [1]}
    ).write_parquet(core_dir / "depth_chart_snapshot.parquet")
    pl.DataFrame(
        {
            "season": [2024],
            "week": [1],
            "game_type": ["REG"],
            "team": ["SF"],
            "gsis_id": ["00-0038562"],
            "formation": ["Special Teams"],
            "depth_position": ["K"],
            "depth_rank": [1],
        }
    ).write_parquet(core_dir / "depth_chart_week.parquet")
    pl.DataFrame(
        {
            "game_id": ["2024_01_NYJ_SF"],
            "team": ["SF"],
            "formation": ["Special Teams"],
            "depth_position": ["K"],
            "pos_slot": [0],
            "depth_rank": [1],
            "player_key": ["00-0038562"],
        }
    ).write_parquet(core_dir / "game_depth_chart.parquet")


def _run_dk_report(root: Path):
    connection = duckdb.connect(":memory:")
    try:
        checks = build_core_validation_checks(
            root / "core",
            root / "clean",
            root / "set_aside",
            CORE_TABLE_KEYS,
            connection=connection,
        )
        dk_checks = [check for check in checks if check.name.startswith("dk_")]
        return run_checks(connection, dk_checks)
    finally:
        connection.close()


def _run_dk_checks(root: Path) -> dict[str, int]:
    report = _run_dk_report(root)
    assert all(outcome.query_error is None for outcome in report.outcomes)
    return {outcome.name: outcome.failure_count for outcome in report.outcomes}


def test_dk_core_checks_pass_on_valid_synthetic_lake(tmp_path: Path):
    _write_dk_synthetic_lake(tmp_path, include_anchors=True)
    counts = _run_dk_checks(tmp_path)
    assert counts == {
        "dk_kicker_buckets_exact": 0,
        "dk_offense_reconciles_ppr": 0,
        "dk_anchor_scores_exact": 0,
    }


def test_dk_core_checks_pass_when_no_2016_or_anchor_games(tmp_path: Path):
    _write_dk_synthetic_lake(tmp_path, include_anchors=False, season_override=2014)
    counts = _run_dk_checks(tmp_path)
    assert counts == {
        "dk_kicker_buckets_exact": 0,
        "dk_offense_reconciles_ppr": 0,
        "dk_anchor_scores_exact": 0,
    }


def test_dk_core_checks_detect_kicker_bucket_and_ppr_and_anchor_tampering(tmp_path: Path):
    _write_dk_synthetic_lake(tmp_path, include_anchors=True)
    pg_path = tmp_path / "core" / "player_game.parquet"
    pg = pl.read_parquet(pg_path)
    pg_tampered = pg.with_columns(
        pl.when(pl.col("gsis_id") == "00-0038562").then(5).otherwise(pl.col("fg_made")).alias("fg_made"),
        pl.when((pl.col("game_id") == "2024_09_JAX_PHI") & (pl.col("gsis_id") == "00-0034844"))
        .then(1.0)
        .otherwise(pl.col("fantasy_points_ppr"))
        .alias("fantasy_points_ppr"),
    )
    pg_tampered.write_parquet(pg_path)

    tg_path = tmp_path / "core" / "team_game.parquet"
    tg = pl.read_parquet(tg_path)
    tg.with_columns(
        pl.when(pl.col("team") == "CLE")
        .then(41)
        .otherwise(pl.col("points_allowed_excluding_offense"))
        .alias("points_allowed_excluding_offense")
    ).write_parquet(tg_path)

    counts = _run_dk_checks(tmp_path)
    assert counts["dk_kicker_buckets_exact"] == 1
    assert counts["dk_offense_reconciles_ppr"] == 1
    assert counts["dk_anchor_scores_exact"] == 2


def test_dk_checks_fail_loudly_on_dropped_dk_columns(tmp_path: Path):
    for table_file, dropped_col, expected_failing in (
        ("player_game.parquet", "fumbles_lost_total", {"dk_offense_reconciles_ppr", "dk_anchor_scores_exact"}),
        ("player_game.parquet", "fg_made_60_", {"dk_kicker_buckets_exact", "dk_anchor_scores_exact"}),
        ("team_game.parquet", "def_punt_blocks", {"dk_anchor_scores_exact"}),
    ):
        lake_dir = tmp_path / f"drop_{dropped_col}"
        _write_dk_synthetic_lake(lake_dir, include_anchors=True)
        parquet_path = lake_dir / "core" / table_file
        pl.read_parquet(parquet_path).drop(dropped_col).write_parquet(parquet_path)

        report = _run_dk_report(lake_dir)
        outcomes_by_name = {outcome.name: outcome for outcome in report.outcomes}
        assert set(outcomes_by_name) == {
            "dk_kicker_buckets_exact",
            "dk_offense_reconciles_ppr",
            "dk_anchor_scores_exact",
        }
        assert not report.passed
        error_names = {outcome.name for outcome in report.errors}
        assert expected_failing <= error_names
        for check_name in expected_failing:
            assert outcomes_by_name[check_name].query_error is not None


def test_dk_checks_all_emitted_and_fail_on_corrupt_player_game(tmp_path: Path):
    _write_dk_synthetic_lake(tmp_path, include_anchors=True)
    (tmp_path / "core" / "player_game.parquet").write_bytes(b"not a parquet file")

    report = _run_dk_report(tmp_path)
    outcomes_by_name = {outcome.name: outcome for outcome in report.outcomes}
    assert set(outcomes_by_name) == {
        "dk_kicker_buckets_exact",
        "dk_offense_reconciles_ppr",
        "dk_anchor_scores_exact",
    }
    assert not report.passed
    assert {outcome.name for outcome in report.errors} == set(outcomes_by_name)
    assert all(outcome.query_error is not None for outcome in report.outcomes)
