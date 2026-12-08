"""Tests for the domain vocabulary contract (`catalog/vocabulary.yml`), schema auditor, and AST model auditor."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml
from conftest import populate_valid_clean_lake, words
from pydantic import ValidationError

from nfl_lake.platform.store import LakeStore
from nfl_lake.platform.vocabulary import (
    DEFAULT_VOCABULARY_PATH,
    VocabularyContract,
    analyze_schema_tokens,
    audit_lake_vocabulary,
    audit_python_models,
    audit_schemas,
    extract_python_model_fields,
    format_audit_report,
    format_token_report,
    load_vocabulary,
    main,
)
from nfl_lake.silver.nfl.core import build_silver_nfl_tables


def _minimal_contract(*, baseline: dict[str, list[str]] | None = None) -> VocabularyContract:
    payload: dict[str, object] = {
        "contexts": {
            "core": {
                "time_boundary": "mixed_fact",
                "strict_column_audit": False,
                "pass_through_tables": ["play"],
                "owned_column_prefixes": ["expected_", "ngs_", "pfr_", "opponent_", "team_"],
            },
            "features": {
                "time_boundary": "pre_kickoff_and_outcome",
                "strict_column_audit": True,
                "pass_through_tables": [],
            },
            "projections": {"time_boundary": "pre_kickoff", "strict_column_audit": True, "pass_through_tables": []},
            "draftkings_contest": {
                "time_boundary": "pre_slate_lock_and_outcome",
                "strict_column_audit": True,
                "pass_through_tables": [],
            },
        },
        "canonical_keys": {
            "game_id": {"data_type": "VARCHAR", "description": "Game ID."},
            "season": {"data_type": "INTEGER", "description": "Season."},
        },
        "prefixes": {
            "expected_": {
                "meaning": "ffopportunity model",
                "time_boundary": "post_play_model",
                "allowed_schemas": ["core", "features"],
                "forbidden_patterns": ["(^|_)expected_(starting_)?qb_"],
            },
            "target_": {"meaning": "pass target stat", "time_boundary": "mixed_fact", "allowed_schemas": ["core"]},
            "projected_": {
                "meaning": "pre-kickoff forecast",
                "time_boundary": "pre_kickoff",
                "allowed_schemas": ["features", "projections"],
            },
            "realized_": {
                "meaning": "post-game outcome",
                "time_boundary": "post_game",
                "allowed_schemas": ["features", "draftkings_contest"],
            },
        },
        "bare_homographs": ["position", "status", "points"],
        "overloaded_columns": {"core.game_depth_chart.depth_rank": "weekly vs snapshot rank"},
        "forbidden_abbreviations": [
            {"pattern": "dk", "canonical": "draftkings", "description": "Spell out draftkings."},
            {"pattern": "opp", "canonical": "opponent", "description": "Spell out opponent."},
            {"pattern": "rush_yac", "canonical": "rush_yards_after_contact", "description": "Avoid overloading yac."},
            {
                "pattern": "per_att",
                "canonical": "per_carry",
                "description": "Spell out attempt or carry.",
                "strict_schemas_only": True,
            },
        ],
        "time_boundary_rules": {
            "enforced_schemas": ["features", "projections"],
            "lookback_suffix_pattern": r"_(l\d+|season|ewma)$",
            "post_kickoff_only": ["home_qb_name", "referee", "status_description_abbr"],
            "today_snapshot_only": ["last_season", "status", "position_group"],
            "post_kickoff_source_tables": {
                "core.team_game": {"pre_kickoff_columns": ["game_id", "team", "opponent", "season"]},
                "core.player_game": {"pre_kickoff_columns": ["game_id", "gsis_id", "season", "roster_position"]},
            },
            "require_lookback_prefixes": ["expected_", "ngs_", "pfr_"],
        },
        "retired_terms": [
            {"pattern": r"\blegacy_metric\b", "replacement": "modern_metric", "reason": "retired test term"}
        ],
        "python_audit": {
            "infrastructure_modules": ["ingest", "store"],
            "module_contexts": {"draftkings": "draftkings_contest"},
        },
    }
    if baseline is not None:
        payload["known_baseline"] = baseline
    return VocabularyContract.model_validate(payload)


def test_repo_vocabulary_loads_and_refuses_invalid_entries():
    vocab = load_vocabulary(DEFAULT_VOCABULARY_PATH)
    assert {
        "bronze_nflverse",
        "bronze_markets",
        "silver",
        "gold",
        "projections",
        "draftkings_contest",
        "simulation",
        "lineup_optimizer",
    } <= set(vocab.contexts)
    assert {
        "game_id",
        "gsis_id",
        "slate_id",
        "draftable_id",
        "lineup_id",
        "entry_id",
        "captured_at_utc",
        "source_name",
        "market_type",
        "american_odds",
        "decimal_odds",
        "implied_probability",
        "vig_free_probability",
        "line_value",
        "bid_price",
        "ask_price",
        "settlement_value",
    } <= set(vocab.canonical_keys)
    assert len(vocab.retired_terms) == 16
    all_baseline = (
        *vocab.known_baseline.homographs,
        *vocab.known_baseline.bare_homographs,
        *vocab.known_baseline.abbreviation_drift,
        *vocab.known_baseline.type_drift,
        *vocab.known_baseline.time_boundary_violations,
        *vocab.known_baseline.retired_terms,
        *vocab.known_baseline.code_fields,
    )
    assert not any(entry.startswith(("features.", "gold.")) for entry in all_baseline)

    base = yaml.safe_load(DEFAULT_VOCABULARY_PATH.read_text(encoding="utf-8"))
    invalid_overrides = [
        {"extra_key": True},
        {
            "prefixes": {
                **base["prefixes"],
                "broken_": {"meaning": "bad", "time_boundary": "pre_kickoff", "allowed_schemas": ["unknown_schema"]},
            }
        },
        {
            "prefixes": {
                **base["prefixes"],
                "broken_": {
                    "meaning": "bad",
                    "time_boundary": "pre_kickoff",
                    "allowed_schemas": ["features"],
                    "forbidden_patterns": ["[unclosed"],
                },
            }
        },
        {
            "prefixes": {
                **base["prefixes"],
                "realized_": {"meaning": "bad", "time_boundary": "post_game", "allowed_schemas": ["projections"]},
            }
        },
        {"retired_terms": [{"pattern": "[unclosed", "replacement": "fixed", "reason": "bad"}]},
        {"time_boundary_rules": {**base["time_boundary_rules"], "lookback_suffix_pattern": "[unclosed"}},
        {
            "time_boundary_rules": {
                **base["time_boundary_rules"],
                "post_kickoff_only": ["shared_col"],
                "today_snapshot_only": ["shared_col"],
            }
        },
        {"time_boundary_rules": {**base["time_boundary_rules"], "enforced_schemas": ["unknown_schema"]}},
        {
            "time_boundary_rules": {
                **base["time_boundary_rules"],
                "post_kickoff_source_tables": {"unknown_schema.bad_table": {"pre_kickoff_columns": ["a"]}},
            }
        },
        {"python_audit": {"infrastructure_modules": [], "module_contexts": {"draftkings": "unknown_schema"}}},
    ]
    for override in invalid_overrides:
        with pytest.raises(ValidationError):
            VocabularyContract.model_validate({**base, **override})


def test_audit_detects_homographs_bare_names_abbreviations_type_drift_and_retired_terms():
    contract = _minimal_contract()
    retired_col = f"{'legacy'}_{'metric'}"
    schemas = {
        ("core", "play"): {"game_id": "VARCHAR", "season": "INTEGER", "position": "VARCHAR", "passing_yards": "DOUBLE"},
        ("core", "game_depth_chart"): {"game_id": "VARCHAR", "depth_rank": "INTEGER", "status": "VARCHAR"},
        ("core", "player_game"): {
            "game_id": "VARCHAR",
            "passing_yards": "INTEGER",
            "ngs_rush_ryoe_per_att": "DOUBLE",
            "team_rush_yac_avg": "DOUBLE",
        },
        ("features", "player_game_features"): {
            "game_id": "VARCHAR",
            "season": "DOUBLE",
            "expected_qb_epa": "DOUBLE",
            "target_yards": "DOUBLE",
            "opp_dk_points": "DOUBLE",
            "ngs_rush_ryoe_per_att_l8": "DOUBLE",
            "position": "VARCHAR",
            retired_col: "DOUBLE",
        },
        ("features", retired_col): {"game_id": "VARCHAR"},
    }
    report = audit_schemas(schemas, contract)
    assert not report.passed
    by_category = {(f.category, f.key) for f in report.unexpected}
    for expected in (
        ("homographs", "core.game_depth_chart.depth_rank"),
        ("homographs", "features.player_game_features.expected_qb_epa"),
        ("homographs", "features.player_game_features.target_yards"),
        ("bare_homographs", "core.game_depth_chart.status"),
        ("bare_homographs", "features.player_game_features.position"),
        ("abbreviation_drift", "features.player_game_features.opp_dk_points"),
        ("abbreviation_drift", "features.player_game_features.ngs_rush_ryoe_per_att_l8"),
        ("abbreviation_drift", "core.player_game.team_rush_yac_avg"),
        ("type_drift", "passing_yards"),
        ("type_drift", "season"),
        ("retired_terms", f"features.player_game_features.{retired_col}"),
        ("retired_terms", f"features.{retired_col}"),
    ):
        assert expected in by_category
    assert ("bare_homographs", "core.play.position") not in by_category
    assert ("abbreviation_drift", "core.player_game.ngs_rush_ryoe_per_att") not in by_category


def test_audit_enforces_time_boundaries_and_lookback_suffixes():
    contract = _minimal_contract()
    passing_schemas = {
        ("core", "team_game"): {
            "game_id": "VARCHAR",
            "team": "VARCHAR",
            "opponent": "VARCHAR",
            "season": "INTEGER",
            "points_allowed_excluding_offense": "INTEGER",
        },
        ("core", "player_game"): {
            "game_id": "VARCHAR",
            "gsis_id": "VARCHAR",
            "season": "INTEGER",
            "roster_position": "VARCHAR",
            "passing_yards": "INTEGER",
            "rushing_yards": "INTEGER",
        },
        ("features", "player_game_features"): {
            "game_id": "VARCHAR",
            "season": "INTEGER",
            "roster_position": "VARCHAR",
            "expected_total_fantasy_points_l8": "DOUBLE",
            "ngs_rec_avg_separation_season": "DOUBLE",
            "pfr_rush_yards_after_contact_avg_ewma": "DOUBLE",
            "realized_draftkings_points": "DOUBLE",
        },
        ("projections", "player_game_projections"): {
            "game_id": "VARCHAR",
            "season": "INTEGER",
            "roster_position": "VARCHAR",
            "projected_draftkings_points": "DOUBLE",
        },
    }
    assert audit_schemas(passing_schemas, contract).passed

    leaking_schemas = {
        **passing_schemas,
        ("features", "leaky_features"): {
            "game_id": "VARCHAR",
            "season": "INTEGER",
            "home_qb_name": "VARCHAR",
            "referee": "VARCHAR",
            "status_description_abbr": "VARCHAR",
            "last_season": "INTEGER",
            "position_group": "VARCHAR",
            "passing_yards": "INTEGER",
            "points_allowed_excluding_offense": "INTEGER",
            "expected_total_fantasy_points": "DOUBLE",
            "ngs_rec_avg_separation": "DOUBLE",
            "pfr_rush_yards_after_contact_avg": "DOUBLE",
        },
        ("projections", "leaky_projections"): {
            "game_id": "VARCHAR",
            "season": "INTEGER",
            "realized_draftkings_points": "DOUBLE",
            "passing_yards": "INTEGER",
        },
    }
    failing_report = audit_schemas(leaking_schemas, contract)
    assert not failing_report.passed
    by_category = {(f.category, f.key) for f in failing_report.unexpected}
    for col in (
        "home_qb_name",
        "referee",
        "status_description_abbr",
        "last_season",
        "position_group",
        "passing_yards",
        "points_allowed_excluding_offense",
        "expected_total_fantasy_points",
        "ngs_rec_avg_separation",
        "pfr_rush_yards_after_contact_avg",
    ):
        assert ("time_boundary_violations", f"features.leaky_features.{col}") in by_category
    assert ("time_boundary_violations", "projections.leaky_projections.passing_yards") in by_category
    assert ("homographs", "projections.leaky_projections.realized_draftkings_points") in by_category


def test_future_step6_and_step7_contexts_accept_canonical_and_reject_traps():
    vocab = load_vocabulary(DEFAULT_VOCABULARY_PATH)
    valid_future_schemas = {
        ("projections", "player_game_projections"): {
            "projection_run_id": "VARCHAR",
            "model_id": "VARCHAR",
            "projection_as_of_utc": "TIMESTAMP WITH TIME ZONE",
            "game_id": "VARCHAR",
            "gsis_id": "VARCHAR",
            "team": "VARCHAR",
            "season": "INTEGER",
            "week": "INTEGER",
            "kickoff_utc": "TIMESTAMP WITH TIME ZONE",
            "classic_position": "VARCHAR",
            "projected_draftkings_points_p50": "DOUBLE",
            "is_projected_starter": "BOOLEAN",
            "implied_team_total": "DOUBLE",
        },
        ("draftkings_contest", "slate_pool"): {
            "slate_id": "VARCHAR",
            "slate_lock_utc": "TIMESTAMP WITH TIME ZONE",
            "draftable_id": "VARCHAR",
            "draftkings_player_id": "VARCHAR",
            "pool_entity_type": "VARCHAR",
            "gsis_id": "VARCHAR",
            "team": "VARCHAR",
            "game_id": "VARCHAR",
            "eligible_positions": "VARCHAR",
            "draftkings_salary": "INTEGER",
        },
        ("draftkings_contest", "contest_ownership"): {
            "contest_id": "VARCHAR",
            "slate_id": "VARCHAR",
            "draftable_id": "VARCHAR",
            "realized_ownership_pct": "DOUBLE",
            "realized_contest_payout_usd": "DOUBLE",
        },
        ("simulation", "player_trial"): {
            "simulation_run_id": "VARCHAR",
            "trial_index": "INTEGER",
            "slate_id": "VARCHAR",
            "draftable_id": "VARCHAR",
            "simulated_draftkings_points": "DOUBLE",
        },
        ("lineup_optimizer", "lineup_slot_pick"): {
            "portfolio_id": "VARCHAR",
            "lineup_id": "VARCHAR",
            "slate_id": "VARCHAR",
            "draftable_id": "VARCHAR",
            "lineup_slot": "VARCHAR",
            "projected_ownership_pct": "DOUBLE",
            "simulated_optimal_rate": "DOUBLE",
            "implied_ownership_leverage_pct": "DOUBLE",
        },
    }
    assert audit_schemas(valid_future_schemas, vocab, check_stale_baseline=False).passed

    trapped_proj_cols = words(
        "pred_points proj_yards est_receptions forecast_touchdowns actual_yards label_points outcome_points "
        "fpts fp pts yds yd own sim sal pos exp cpt mult corr cov prob var tgt ev "
        "realized_points simulated_points expected_ownership_pct"
    )
    trapped_contest_cols = {
        "draft_group_id": "VARCHAR",
        "roster_slot_id": "VARCHAR",
        "ownership": "DOUBLE",
        "lineup_ownership_pct": "DOUBLE",
        "salary": "INTEGER",
    }
    trapped_schemas = {
        ("projections", "trapped_projections"): {
            "game_id": "VARCHAR",
            **dict.fromkeys(trapped_proj_cols, "DOUBLE"),
            "sal": "INTEGER",
            "pos": "VARCHAR",
            "cpt": "BOOLEAN",
        },
        ("draftkings_contest", "trapped_contest"): trapped_contest_cols,
    }
    trapped_report = audit_schemas(trapped_schemas, vocab, check_stale_baseline=False)
    assert not trapped_report.passed
    flagged_keys = {item.key for item in trapped_report.unexpected}
    assert all(f"projections.trapped_projections.{col}" in flagged_keys for col in trapped_proj_cols)
    assert all(f"draftkings_contest.trapped_contest.{col}" in flagged_keys for col in trapped_contest_cols)


def test_audit_ratchet_suppresses_baseline_and_flags_stale_baseline():
    contract = _minimal_contract(
        baseline={
            "homographs": ["core.game_depth_chart.depth_rank", "features.team_game_features.target_points"],
            "bare_homographs": ["core.player.status"],
            "abbreviation_drift": ["features.team_game_features.opp_points"],
            "type_drift": ["passing_yards"],
        }
    )
    core_only_subset = {
        ("core", "game_depth_chart"): {"game_id": "VARCHAR", "depth_rank": "INTEGER"},
        ("core", "player"): {"game_id": "VARCHAR", "status": "VARCHAR"},
        ("core", "play"): {"game_id": "VARCHAR", "passing_yards": "DOUBLE"},
        ("core", "player_game"): {"game_id": "VARCHAR", "passing_yards": "INTEGER"},
    }
    passing_schemas = {
        **core_only_subset,
        ("features", "team_game_features"): {"game_id": "VARCHAR", "target_points": "DOUBLE", "opp_points": "DOUBLE"},
    }
    passing_report = audit_schemas(passing_schemas, contract)
    assert (
        passing_report.passed
        and passing_report.unexpected == ()
        and passing_report.stale_baseline == ()
        and len(passing_report.baseline) == 5
    )

    subset_report = audit_schemas(core_only_subset, contract)
    assert subset_report.passed and subset_report.stale_baseline == ()

    stale_and_new = {
        ("core", "game_depth_chart"): {"game_id": "VARCHAR", "depth_rank": "INTEGER"},
        ("core", "player"): {"game_id": "VARCHAR", "latest_roster_status": "VARCHAR"},
        ("core", "play"): {"game_id": "VARCHAR", "passing_yards": "INTEGER"},
        ("core", "player_game"): {"game_id": "VARCHAR", "passing_yards": "INTEGER"},
        ("features", "team_game_features"): {
            "game_id": "VARCHAR",
            "realized_points": "DOUBLE",
            "opp_points": "DOUBLE",
            "new_dk_metric": "DOUBLE",
        },
    }
    failing_report = audit_schemas(stale_and_new, contract)
    assert not failing_report.passed
    assert [(f.category, f.key) for f in failing_report.unexpected] == [
        ("abbreviation_drift", "features.team_game_features.new_dk_metric")
    ]
    assert failing_report.stale_baseline == (
        "bare_homographs:core.player.status",
        "homographs:features.team_game_features.target_points",
        "type_drift:passing_yards",
    )

    suppressed_stale = audit_schemas(stale_and_new, contract, check_stale_baseline=False)
    assert suppressed_stale.stale_baseline == ()
    assert [(f.category, f.key) for f in suppressed_stale.unexpected] == [
        ("abbreviation_drift", "features.team_game_features.new_dk_metric")
    ]


def test_python_ast_model_audit_and_live_package(tmp_path: Path):
    extracted = extract_python_model_fields(
        {
            "base_models": "from pydantic import BaseModel\nfrom typing import ClassVar\nclass StrictBase(BaseModel):\n    model_config = {'frozen': True}\n    kind: ClassVar[str] = 'base'\n",
            "domain_models": (
                "from dataclasses import dataclass\nfrom typing import NamedTuple, TypedDict\nfrom .base_models import StrictBase\n"
                "class ChildModel(StrictBase):\n    projected_points: float\n"
                "@dataclass(frozen=True)\nclass RowData:\n    game_id: str\n    _internal: int\n"
                "class MappingRow(TypedDict):\n    gsis_id: str\n"
                "class PairRow(NamedTuple):\n    team: str\n"
            ),
        }
    )
    assert [(i.module, i.class_name, i.field_name, i.model_kind) for i in extracted] == [
        ("domain_models", "ChildModel", "projected_points", "pydantic"),
        ("domain_models", "RowData", "game_id", "dataclass"),
        ("domain_models", "MappingRow", "gsis_id", "typed_dict"),
        ("domain_models", "PairRow", "team", "named_tuple"),
    ]

    retired_token = f"{'legacy'}_{'metric'}"
    pkg_dir = tmp_path / "pkg"
    pkg_dir.mkdir()
    (pkg_dir / "ingest.py").write_text(
        "from dataclasses import dataclass\n@dataclass\nclass PlanSummary:\n    target_file_count: int\n",
        encoding="utf-8",
    )
    (pkg_dir / "draftkings.py").write_text(
        f"from pydantic import BaseModel\nclass YardageBonus(BaseModel):\n    threshold: int\n    points: float\n"
        f"class BadRules(BaseModel):\n    realized_points: float\n    projected_points: float\n    dk_salary: int\n    {retired_token}: str\n",
        encoding="utf-8",
    )
    contract = _minimal_contract(
        baseline={
            "code_fields": [
                "draftkings.YardageBonus.points",
                "draftkings.CaptainMultiplier.points",
                "other_module.SomeModel.points",
            ]
        }
    )
    pkg_report = audit_python_models(pkg_dir, contract)
    assert not pkg_report.passed
    assert [(f.category, f.key) for f in pkg_report.unexpected] == [
        ("abbreviation_drift", "draftkings.BadRules.dk_salary"),
        ("homographs", "draftkings.BadRules.projected_points"),
        ("retired_terms", f"draftkings.BadRules.{retired_token}"),
    ]
    assert [f.key for f in pkg_report.baseline] == ["draftkings.YardageBonus.points"]
    assert pkg_report.stale_baseline == ("code_fields:draftkings.CaptainMultiplier.points",)

    live_report = audit_python_models()
    assert live_report.passed and live_report.unexpected == () and live_report.stale_baseline == ()
    assert [item.key for item in live_report.baseline] == [
        "platform.draftkings.PointsAllowedBracket.points",
        "platform.draftkings.YardageBonus.points",
    ]


def test_token_discovery_surfaces_short_rare_pairs_and_excludes_pass_through():
    vocab = load_vocabulary(DEFAULT_VOCABULARY_PATH)
    schemas = {
        ("silver", "play"): {"sentinelxyz_metric": "DOUBLE", "play_id": "INTEGER"},
        ("silver", "player_game"): {"rushing_yards": "INTEGER", "touchdown": "INTEGER"},
        ("gold", "player_game_features"): {
            "exp_points_l8": "DOUBLE",
            "expected_points_l8": "DOUBLE",
            "touchdowns_l8": "DOUBLE",
            "dk_tag_metric": "DOUBLE",
            "target_share_l8": "DOUBLE",
            "targat_share_l8": "DOUBLE",
        },
    }
    report = analyze_schema_tokens(schemas, vocab)
    assert report.tables_analyzed == 2
    assert {item.token for item in report.short_tokens} >= {"dk", "exp"}
    assert "sentinelxyz" not in {item.token for item in report.rare_tokens}
    assert any(p.first == "touchdown" and p.second == "touchdowns" for p in report.singular_plural_pairs)
    assert any(p.first == "exp" and p.second == "expected" for p in report.prefix_pairs)
    assert any(p.first == "targat" and p.second == "target" for p in report.near_synonyms)
    assert any(item.token == "dk" for item in report.cross_layer_only_tokens)

    with_pass_through = analyze_schema_tokens(schemas, vocab, include_pass_through=True)
    assert with_pass_through.tables_analyzed == 3
    assert any(item.token == "sentinelxyz" for item in with_pass_through.rare_tokens)

    assert "sentinelxyz" not in format_token_report(report)
    parsed = json.loads(format_token_report(report, as_json=True))
    assert parsed["tables_analyzed"] == 2 and parsed["distinct_tokens"] == report.distinct_tokens


def test_cli_and_lake_audit_on_core_tables(tmp_path: Path, capsys: pytest.CaptureFixture[str]):
    lake = LakeStore(tmp_path / "lake")
    populate_valid_clean_lake(lake, cast_int32=True, include_player_status=True)
    assert build_silver_nfl_tables(lake).report.passed

    report = audit_lake_vocabulary(lake.root_dir, schemas=("silver",))
    assert report.passed and report.tables_audited == 9 and report.unexpected == () and report.stale_baseline == ()
    assert len(report.baseline) == 10

    parsed = json.loads(format_audit_report(report, as_json=True))
    assert parsed["passed"] is True and parsed["tables_audited"] == 9 and parsed["unexpected"] == []

    for args, key, expected_len in (
        (["--root", str(lake.root_dir), "--schemas", "silver", "--json"], "baseline", 10),
        (["--code", "--json"], "baseline", 2),
        (["--root", str(lake.root_dir), "--schemas", "silver", "--code", "--json"], "baseline", 12),
    ):
        assert main(args) == 0
        payload = json.loads(capsys.readouterr().out)
        assert payload["passed"] is True and len(payload[key]) == expected_len

    assert main(["--root", str(lake.root_dir), "--schemas", "silver", "--tokens", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["tables_analyzed"] == 8
    assert main(["--root", str(tmp_path / "missing_lake")]) == 1
    capsys.readouterr()


def test_unit_suffix_rules_and_package_prefix_threading(tmp_path: Path):
    vocab = load_vocabulary(DEFAULT_VOCABULARY_PATH)
    assert vocab.unit_suffix_rules.fraction_suffixes == ("_probability", "_share", "_rate")
    assert vocab.unit_suffix_rules.display_percent_suffixes == ("_pct",)
    assert vocab.unit_suffix_rules.reporting_percent_suffixes == ("_pp", "_percentile")
    assert vocab.unit_suffix_rules.currency_suffixes == ("_usd",)
    assert "silver.player_game.ngs_rush_pct_over_expected" not in vocab.unit_suffix_rules.exempt_fields
    assert "silver_dfs" in vocab.contexts and vocab.contexts["silver_dfs"].pass_through_tables == ()
    assert vocab.contexts["silver_dfs"].strict_column_audit is True

    base = yaml.safe_load(DEFAULT_VOCABULARY_PATH.read_text(encoding="utf-8"))
    for bad_rules in (
        {"fraction_suffixes": ["probability"]},
        {"fraction_suffixes": ["_pct"], "display_percent_suffixes": ["_pct"]},
        {"display_percent_suffixes": ["_pp"], "reporting_percent_suffixes": ["_pp"]},
        {"allowed_percent_schemas": ["unknown_schema"]},
    ):
        with pytest.raises(ValidationError):
            VocabularyContract.model_validate({**base, "unit_suffix_rules": {**base["unit_suffix_rules"], **bad_rules}})

    bad_schemas = {
        ("gold", "player_game_features"): {
            "win_pct_l8": "DOUBLE",
            "delta_pp": "DOUBLE",
            "rank_percentile": "DOUBLE",
            "bad_pp": "INTEGER",
            "rush_prob": "DOUBLE",
            "entry_fee_usd": "INTEGER",
        },
        ("silver", "dfs_weather"): {
            "precipitation_probability": "DOUBLE",
            "precipitation_prob": "DOUBLE",
            "ownership_pct": "DOUBLE",
        },
        ("silver", "dfs_salary"): {
            "salary": "DOUBLE",
        },
        ("silver", "dfs_slate"): {
            "draft_group_id": "VARCHAR",
            "opp_team": "VARCHAR",
        },
        ("draftkings_contest", "contest_summary"): {
            "realized_ownership_pct": "DOUBLE",
            "realized_payout_usd": "DOUBLE",
        },
    }
    schema_report = audit_schemas(bad_schemas, vocab, check_stale_baseline=False)
    assert not schema_report.passed
    unit_keys = {f.key for f in schema_report.unexpected if f.category == "unit_suffix_violations"}
    assert unit_keys == {
        "gold.player_game_features.win_pct_l8",
        "gold.player_game_features.bad_pp",
        "gold.player_game_features.rush_prob",
        "gold.player_game_features.entry_fee_usd",
        "silver.dfs_weather.precipitation_prob",
        "silver.dfs_weather.ownership_pct",
        "silver.dfs_salary.salary",
    }
    abbrev_unexpected = {f.key for f in schema_report.unexpected if f.category == "abbreviation_drift"}
    assert abbrev_unexpected == {
        "silver.dfs_slate.opp_team",
        "silver.dfs_weather.precipitation_prob",
        "gold.player_game_features.rush_prob",
    }
    assert any(
        f.category == "abbreviation_drift" and f.key == "silver.dfs_slate.draft_group_id"
        for f in schema_report.baseline
    )

    pkg_dir = tmp_path / "sibling_pkg"
    pkg_dir.mkdir()
    (pkg_dir / "base_models.py").write_text(
        "from pydantic import BaseModel\nclass BaseConfig(BaseModel):\n    pass\n",
        encoding="utf-8",
    )
    (pkg_dir / "internal_model.py").write_text(
        "from sibling_pkg.base_models import BaseConfig\n"
        "class SimInput(BaseConfig):\n"
        "    max_drawdown_pct: float\n"
        "    delta_pp: float\n"
        "    finish_percentile: float\n"
        "    rush_tfl_prob: float\n"
        "    win_probability: float\n",
        encoding="utf-8",
    )
    (pkg_dir / "report.py").write_text(
        "from .base_models import BaseConfig\n"
        "class DisplayRow(BaseConfig):\n"
        "    portfolio_pct: float\n"
        "    delta_pp: float\n"
        "    finish_percentile: float\n",
        encoding="utf-8",
    )

    wrong_prefix_fields = extract_python_model_fields(
        {
            "base_models": (pkg_dir / "base_models.py").read_text(encoding="utf-8"),
            "internal_model": (pkg_dir / "internal_model.py").read_text(encoding="utf-8"),
        },
        package_prefix="nfl_lake",
    )
    assert wrong_prefix_fields == ()

    pkg_report = audit_python_models(pkg_dir, vocab, package_prefix="sibling_pkg", check_stale_baseline=False)
    assert not pkg_report.passed
    assert [(f.category, f.key) for f in pkg_report.unexpected] == [
        ("abbreviation_drift", "internal_model.SimInput.rush_tfl_prob"),
        ("unit_suffix_violations", "internal_model.SimInput.max_drawdown_pct"),
        ("unit_suffix_violations", "internal_model.SimInput.rush_tfl_prob"),
    ]
