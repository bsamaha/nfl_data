"""Properties of the parts that only compute, such as the key rules, the --seasons option, upstream file matching,
snapshot ids, the sample rows a check keeps, the code fingerprints and the vocabulary audit's name, type and token rules.

Hypothesis generates the inputs of every test here but the fingerprint test, which edits each module of the package in
turn. What a whole run does with the key rules, the option and the file matching is in test_update.py and test_cli.py,
and what the vocabulary audit finds in a built lake in test_vocabulary.py.
"""

import argparse
import ast
import shutil
import string
from collections.abc import Iterator
from pathlib import Path, PurePosixPath, PureWindowsPath

import duckdb
import polars as pl
import pytest
from conftest import make_catalog
from hypothesis import given
from hypothesis import strategies as st

import nfl_lake
from nfl_lake.bronze.batch.contract import ContractError, apply_clean_contract, count_key_violations
from nfl_lake.cli import parse_season_filter
from nfl_lake.platform.store import (
    GOLD_FEATURES_CODE_PATHS,
    GOLD_MARKET_SIGNALS_CODE_PATHS,
    GOLD_PROJECTIONS_CODE_PATHS,
    SILVER_MARKETS_CODE_PATHS,
    SILVER_NFL_CODE_PATHS,
    hash_features_code,
    hash_gold_market_signals_code,
    hash_projections_code,
    hash_silver_markets_code,
    hash_silver_nfl_code,
    validate_snapshot_id,
)
from nfl_lake.platform.vocabulary import VocabularyContract, audit_schemas
from nfl_lake.silver.dfs.state import SILVER_DFS_CODE_PATHS, hash_silver_dfs_code
from nfl_lake.silver.nfl.checks import DataCheck, run_checks

KEY_COLUMNS = ["player_id", "game_id"]
player_ids = st.sampled_from(["a", "b", "c", "", None])
game_ids = st.sampled_from(["g1", "g2", None])
modified_times = st.none() | st.integers(0, 3)


def raw_rows(max_size: int):
    return st.lists(st.tuples(player_ids, game_ids, modified_times), max_size=max_size)


def make_raw_frame(rows: list[tuple]) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "player_id": [row[0] for row in rows],
            "game_id": [row[1] for row in rows],
            "modified": [row[2] for row in rows],
            "raw_row_index": list(range(len(rows))),
        },
        schema={"player_id": pl.String, "game_id": pl.String, "modified": pl.Int64, "raw_row_index": pl.Int64},
    )


def has_key(row: tuple) -> bool:
    return bool(row[0]) and bool(row[1])


def make_dataset(**rules):
    return make_catalog(stats={"release": "r", "file_pattern": "f.parquet", "key": KEY_COLUMNS, **rules}).get_dataset(
        "stats"
    )


@given(rows=raw_rows(max_size=25), max_set_aside_share=st.sampled_from([0.0, 0.2, 0.5, 1.0]))
def test_clean_file_has_each_key_once_and_every_raw_row_is_accounted_for(rows, max_set_aside_share):
    dataset = make_dataset(set_aside_null_keys=True, keep_last_by="modified", max_set_aside_share=max_set_aside_share)
    keyed = {index for index, row in enumerate(rows) if has_key(row)}
    without_key = len(rows) - len(keyed)
    if not keyed or without_key / len(rows) > max_set_aside_share:
        with pytest.raises(ContractError):
            apply_clean_contract(make_raw_frame(rows), dataset, None, False)
        return

    result = apply_clean_contract(make_raw_frame(rows), dataset, None, False)

    clean_rows = result.clean_frame.rows(named=True)
    clean_keys = [(clean_row["player_id"], clean_row["game_id"]) for clean_row in clean_rows]
    assert count_key_violations(result.clean_frame, KEY_COLUMNS) == (0, 0)
    assert clean_keys == sorted({rows[index][:2] for index in keyed})
    set_aside = [] if result.set_aside_frame is None else result.set_aside_frame["raw_row_index"].to_list()
    assert sorted(set_aside) == [index for index in range(len(rows)) if index not in keyed]
    assert len(clean_rows) + len(set_aside) + result.deduped_row_count == len(rows)
    for clean_row, clean_key in zip(clean_rows, clean_keys, strict=True):
        assert rows[clean_row["raw_row_index"]] == (*clean_key, clean_row["modified"])
        times_for_key = [rows[index][2] for index in keyed if rows[index][:2] == clean_key]
        assert clean_row["modified"] == max((time for time in times_for_key if time is not None), default=None)


@given(rows=raw_rows(max_size=8))
def test_with_no_rule_for_them_a_missing_or_repeated_key_refuses_the_file(rows):
    keys = [row[:2] for row in rows]
    publishable = bool(rows) and all(has_key(row) for row in rows) and len(set(keys)) == len(keys)
    if not publishable:
        with pytest.raises(ContractError):
            apply_clean_contract(make_raw_frame(rows), make_dataset(), None, False)
        return

    result = apply_clean_contract(make_raw_frame(rows), make_dataset(), None, False)

    assert result.set_aside_frame is None and result.deduped_row_count == 0
    assert sorted(result.clean_frame["raw_row_index"].to_list()) == list(range(len(rows)))
    assert result.clean_frame.select(KEY_COLUMNS).rows() == sorted(keys)


@given(rows=raw_rows(max_size=6), copies=st.lists(st.integers(1, 3), min_size=6, max_size=6))
def test_exact_copies_are_dropped_and_a_key_repeated_with_other_values_still_refuses_the_file(rows, copies):
    raw = [row for index, row in enumerate(rows) for _ in range(copies[index])]
    distinct_rows = list(dict.fromkeys(raw))
    keyed = [row for row in distinct_rows if has_key(row)]
    keys = [row[:2] for row in keyed]
    raw_frame = make_raw_frame(raw).drop("raw_row_index")
    dataset = make_dataset(drop_exact_duplicates=True, set_aside_null_keys=True, max_set_aside_share=1.0)
    if not keyed or len(set(keys)) < len(keys):
        with pytest.raises(ContractError):
            apply_clean_contract(raw_frame, dataset, None, False)
        return

    result = apply_clean_contract(raw_frame, dataset, None, False)

    assert result.clean_frame.rows() == sorted(keyed, key=lambda row: row[:2])
    assert result.set_aside_row_count == len(distinct_rows) - len(keyed)
    assert result.dropped_duplicate_row_count == len(raw) - len(distinct_rows)
    assert result.resolved_key_conflict_count == 0


seasons = st.integers(1900, 2999)
season_ranges = st.tuples(seasons, st.integers(0, 40)).map(lambda pair: (pair[0], min(pair[0] + pair[1], 2999)))


@given(parts=st.lists(seasons | season_ranges, min_size=1, max_size=5))
def test_seasons_option_reads_any_list_of_seasons_and_ranges(parts):
    option_text = ",".join(str(part) if isinstance(part, int) else f"{part[0]}-{part[1]}" for part in parts)
    expected_seasons: set[int] = set()
    for part in parts:
        expected_seasons |= {part} if isinstance(part, int) else set(range(part[0], part[1] + 1))

    assert parse_season_filter(option_text) == expected_seasons


@given(option_text=st.text(alphabet="0123456789,- x", max_size=20))
def test_seasons_option_gives_seasons_or_a_usage_error_whatever_is_typed(option_text):
    try:
        parsed_seasons = parse_season_filter(option_text)
    except argparse.ArgumentTypeError:
        return
    assert parsed_seasons and all(1900 <= season <= 2999 for season in parsed_seasons)


filename_parts_with_regex_characters = st.text(alphabet="abcxyz019_.-+()[]$^*?", max_size=8)
extra_characters = st.text(alphabet="abc019._", min_size=1, max_size=3)


@given(
    prefix=filename_parts_with_regex_characters,
    suffix=filename_parts_with_regex_characters,
    season=st.integers(1000, 9999),
    extra=extra_characters,
)
def test_season_file_pattern_matches_the_files_it_describes_and_no_other_name(prefix, suffix, season, extra):
    file_pattern = f"{prefix}{{season}}{suffix}"
    dataset = make_catalog(
        stats={"release": "r", "file_pattern": file_pattern, "min_season": 2000, "key": ["k"]},
    ).get_dataset("stats")
    filename = f"{prefix}{season}{suffix}"

    assert dataset.match_filename(filename) == (True, season)
    assert dataset.match_filename(extra + filename) == (False, None)
    assert dataset.match_filename(filename + extra) == (False, None)
    if prefix:
        assert dataset.match_filename(f"!{prefix[1:]}{season}{suffix}") == (False, None)
    if suffix:
        assert dataset.match_filename(f"{prefix}{season}{suffix[:-1]}!") == (False, None)


@given(
    filename=filename_parts_with_regex_characters.filter(lambda name: name not in ("", ".", "..")),
    extra=extra_characters,
)
def test_single_file_dataset_matches_its_own_name_only(filename, extra):
    dataset = make_catalog(stats={"release": "r", "file_pattern": filename, "key": ["k"]}).get_dataset("stats")

    assert dataset.match_filename(filename) == (True, None)
    assert dataset.match_filename(filename + extra) == (False, None)
    assert dataset.match_filename(f"!{filename[1:]}") == (False, None)


SNAPSHOT_ID_ALPHABET = frozenset(string.ascii_letters + string.digits + "._-")
WINDOWS_RESERVED_STEMS = frozenset(
    {"CON", "PRN", "AUX", "NUL", *(f"COM{i}" for i in range(1, 10)), *(f"LPT{i}" for i in range(1, 10))}
)
snapshot_id_candidates = st.one_of(
    st.text(max_size=140),
    st.text(alphabet="abcABC019._-/\\:\x00 ", min_size=0, max_size=140),
    st.sampled_from(["", ".", "..", "a..b", "snap.", "CON", "con.parquet", "LPT1.json", "a/b", "a\\b"]),
)


@given(candidate=snapshot_id_candidates)
def test_validate_snapshot_id_accepts_only_safe_single_segments(candidate: str) -> None:
    is_safe = (
        1 <= len(candidate) <= 128
        and candidate.isascii()
        and candidate[0].isalnum()
        and all(char in SNAPSHOT_ID_ALPHABET for char in candidate)
        and ".." not in candidate
        and not candidate.endswith(".")
        and PurePosixPath(candidate).parts == (candidate,)
        and PureWindowsPath(candidate).parts == (candidate,)
        and candidate.split(".", 1)[0].upper() not in WINDOWS_RESERVED_STEMS
    )
    if not is_safe:
        with pytest.raises(ValueError):
            validate_snapshot_id(candidate)
        return
    assert validate_snapshot_id(candidate) == candidate


@given(
    stem=st.sampled_from(sorted(WINDOWS_RESERVED_STEMS)),
    case_mask=st.lists(st.booleans(), min_size=4, max_size=4),
    extension=st.text(alphabet="abcdefghijklmnopqrstuvwxyz0123456789_-", min_size=0, max_size=8),
)
def test_validate_snapshot_id_rejects_windows_reserved_stems_case_insensitively(
    stem: str, case_mask: list[bool], extension: str
) -> None:
    cased_stem = "".join(
        char.lower() if (char.isalpha() and case_mask[index % len(case_mask)]) else char
        for index, char in enumerate(stem)
    )
    with pytest.raises(ValueError):
        validate_snapshot_id(cased_stem)
    if extension:
        with pytest.raises(ValueError):
            validate_snapshot_id(f"{cased_stem}.{extension}")
    suffixed = f"{cased_stem}_{extension or '1'}"
    assert validate_snapshot_id(suffixed) == suffixed


failing_rows = st.lists(
    st.tuples(st.integers(-50, 50), st.sampled_from(["a", "b", None])),
    min_size=1,
    max_size=12,
    unique_by=lambda row: row[0],
)


def _sample_rows(connection: duckdb.DuckDBPyConnection, query: str) -> list[tuple]:
    (outcome,) = run_checks(connection, [DataCheck("a_check", "warn", "rows that fail", query)]).outcomes
    return outcome.sample_rows


def _listed_in_this_order(rows: list[tuple]) -> str:
    listed = ", ".join(f"({number}, {'NULL' if letter is None else repr(letter)})" for number, letter in rows)
    return f"(VALUES {listed}) AS failing(number, letter)"


@pytest.fixture(scope="module")
def sample_rows_connection() -> Iterator[duckdb.DuckDBPyConnection]:
    connection = duckdb.connect(config={"threads": 1})
    try:
        yield connection
    finally:
        connection.close()


@given(rows=failing_rows, data=st.data())
def test_a_checks_sample_rows_follow_its_own_order_or_else_do_not_depend_on_the_order_its_rows_come_in(
    sample_rows_connection: duckdb.DuckDBPyConnection, rows, data
):
    connection = sample_rows_connection
    reordered = data.draw(st.permutations(rows))
    assert _sample_rows(connection, f"SELECT * FROM {_listed_in_this_order(rows)}") == _sample_rows(
        connection, f"SELECT * FROM {_listed_in_this_order(reordered)}"
    )
    by_number_descending = _sample_rows(connection, f"SELECT * FROM {_listed_in_this_order(rows)} ORDER BY number DESC")
    assert by_number_descending
    assert by_number_descending == sorted(rows, reverse=True)[: len(by_number_descending)]


def _imports_module_target(node: ast.AST, target_parts: tuple[str, ...]) -> bool:
    dotted = ".".join(target_parts)
    if isinstance(node, ast.Import):
        return any(alias.name == f"nfl_lake.{dotted}" for alias in node.names)
    if isinstance(node, ast.ImportFrom):
        module = node.module or ""
        if node.level == 0:
            if module == f"nfl_lake.{dotted}":
                return True
            if module == "nfl_lake." + ".".join(target_parts[:-1]):
                return any(alias.name == target_parts[-1] for alias in node.names)
        elif node.level >= 1:
            if module == dotted or module.endswith(f".{dotted}"):
                return True
            if module == ".".join(target_parts[:-1]) and any(alias.name == target_parts[-1] for alias in node.names):
                return True
    return False


@pytest.mark.slow
def test_the_core_code_fingerprint_covers_the_draftkings_rules_and_explicit_layer_modules(
    tmp_path: Path,
):
    package_dir = Path(nfl_lake.__file__).parent
    package_copy = tmp_path / "nfl_lake"
    shutil.copytree(package_dir, package_copy, ignore=shutil.ignore_patterns("__pycache__"))
    shutil.copytree(package_dir.parent / "catalog", tmp_path / "catalog")
    shared_platform_files = {
        "nfl_lake/platform/sql.py",
        "nfl_lake/platform/store.py",
        "nfl_lake/platform/changes.py",
        "nfl_lake/platform/clock.py",
        "nfl_lake/platform/entities.py",
        "nfl_lake/platform/layer.py",
    }
    silver_platform_files = shared_platform_files | {"nfl_lake/platform/draftkings.py"}
    dfs_platform_files = {
        p.relative_to(package_copy.parent).as_posix()
        for p in SILVER_DFS_CODE_PATHS(package_copy)
        if p.is_relative_to(package_copy / "platform")
    }
    assert shared_platform_files <= dfs_platform_files
    base_silver_nfl = hash_silver_nfl_code()
    base_features = hash_features_code()
    base_projections = hash_projections_code()
    base_silver_markets = hash_silver_markets_code()
    base_gold_market_signals = hash_gold_market_signals_code()
    base_silver_dfs = hash_silver_dfs_code()
    for edited_file in sorted(
        [*package_copy.rglob("*.py"), *(tmp_path / "catalog").glob("*.yml"), *(tmp_path / "catalog").glob("*.sql")]
    ):
        original = edited_file.read_bytes()
        suffix = b"\n-- edited\n" if edited_file.suffix == ".sql" else b"\n# edited\n"
        edited_file.write_bytes(original + suffix)
        rel = edited_file.relative_to(tmp_path).as_posix()
        is_silver_py = rel.startswith("nfl_lake/silver/nfl/") or rel in silver_platform_files
        is_macros_sql = rel == "catalog/draftkings_macros.sql"
        is_features_py = is_silver_py or is_macros_sql or rel.startswith("nfl_lake/gold/features/")
        is_projections_py = is_features_py or rel.startswith("nfl_lake/gold/projections/")
        changes_silver = is_silver_py or is_macros_sql or rel == "catalog/draftkings.yml"
        is_silver_markets_py = rel.startswith("nfl_lake/silver/markets/") or rel in shared_platform_files
        is_gold_market_signals_py = is_silver_markets_py or rel.startswith("nfl_lake/gold/market_signals/")
        is_silver_dfs_py = rel.startswith("nfl_lake/silver/dfs/") or rel in dfs_platform_files
        assert (hash_silver_nfl_code(package_copy) != base_silver_nfl) == changes_silver, rel
        assert (hash_features_code(package_copy) != base_features) == is_features_py, rel
        assert (hash_projections_code(package_copy) != base_projections) == is_projections_py, rel
        assert (hash_silver_markets_code(package_copy) != base_silver_markets) == is_silver_markets_py, rel
        assert (hash_gold_market_signals_code(package_copy) != base_gold_market_signals) == is_gold_market_signals_py, (
            rel
        )
        assert (hash_silver_dfs_code(package_copy) != base_silver_dfs) == is_silver_dfs_py, rel
        edited_file.write_bytes(original)

    extra_stream = package_copy / "bronze" / "streams" / "extra_stream_probe.py"
    extra_stream.write_text("VALUE = 1\n", encoding="utf-8")
    assert hash_silver_nfl_code(package_copy) == base_silver_nfl
    assert hash_features_code(package_copy) == base_features
    assert hash_projections_code(package_copy) == base_projections
    assert hash_silver_markets_code(package_copy) == base_silver_markets
    assert hash_gold_market_signals_code(package_copy) == base_gold_market_signals
    assert hash_silver_dfs_code(package_copy) == base_silver_dfs
    extra_stream.unlink()

    extra_dfs = package_copy / "silver" / "dfs" / "extra_dfs_probe.py"
    extra_dfs.write_text("VALUE = 1\n", encoding="utf-8")
    assert hash_silver_dfs_code(package_copy) != base_silver_dfs
    assert hash_silver_nfl_code(package_copy) == base_silver_nfl
    assert hash_features_code(package_copy) == base_features
    assert hash_projections_code(package_copy) == base_projections
    assert hash_silver_markets_code(package_copy) == base_silver_markets
    assert hash_gold_market_signals_code(package_copy) == base_gold_market_signals
    extra_dfs.unlink()

    modules_importing_features = {
        module.relative_to(package_dir).as_posix()
        for module in package_dir.rglob("*.py")
        if any(
            _imports_module_target(node, ("gold", "features", "builder"))
            for node in ast.walk(ast.parse(module.read_text(encoding="utf-8")))
        )
    }
    assert modules_importing_features == {"cli.py", "gold/projections/builder.py"}
    modules_importing_projections = {
        module.relative_to(package_dir).as_posix()
        for module in package_dir.rglob("*.py")
        if any(
            _imports_module_target(node, ("gold", "projections", "builder"))
            for node in ast.walk(ast.parse(module.read_text(encoding="utf-8")))
        )
    }
    assert modules_importing_projections == {"cli.py"}


_PROPERTY_VOCAB = VocabularyContract.model_validate(
    {
        "contexts": {
            "core": {"time_boundary": "mixed_fact", "strict_column_audit": False, "pass_through_tables": ["play"]},
            "features": {"time_boundary": "pre_kickoff_and_outcome", "strict_column_audit": True},
            "projections": {"time_boundary": "pre_kickoff", "strict_column_audit": True},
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
            },
        },
        "bare_homographs": ["points"],
        "forbidden_abbreviations": [
            {"pattern": "dk", "canonical": "draftkings", "description": "Spell out draftkings."},
            {"pattern": "opp", "canonical": "opponent", "description": "Spell out opponent."},
            {"pattern": "sal", "canonical": "draftkings_salary", "description": "Spell out salary."},
            {"pattern": "yds", "canonical": "yards", "description": "Spell out yards."},
        ],
        "time_boundary_rules": {
            "enforced_schemas": ["features", "projections"],
            "lookback_suffix_pattern": r"_(l\d+|season|ewma)$",
            "require_lookback_prefixes": ["expected_", "ngs_", "pfr_"],
        },
    }
)


@given(
    prefix_tokens=st.lists(st.sampled_from(["passing", "rushing", "weekly", "season"]), max_size=2),
    target_rule=st.sampled_from(["dk", "opp", "sal", "yds"]),
    suffix_tokens=st.lists(st.sampled_from(["yards", "points", "share", "rate"]), max_size=2),
)
def test_forbidden_abbreviation_matches_only_whole_underscore_tokens(
    prefix_tokens: list[str], target_rule: str, suffix_tokens: list[str]
) -> None:
    token_column = "_".join([*prefix_tokens, target_rule, *suffix_tokens])
    embedded_column = "_".join([*prefix_tokens, f"alpha{target_rule}beta", *suffix_tokens])

    flagged_report = audit_schemas({("features", "player_game_features"): {token_column: "DOUBLE"}}, _PROPERTY_VOCAB)
    assert ("abbreviation_drift", f"features.player_game_features.{token_column}") in {
        (item.category, item.key) for item in flagged_report.unexpected
    }

    embedded_report = audit_schemas(
        {("features", "player_game_features"): {embedded_column: "DOUBLE"}}, _PROPERTY_VOCAB
    )
    assert ("abbreviation_drift", f"features.player_game_features.{embedded_column}") not in {
        (item.category, item.key) for item in embedded_report.unexpected
    }


@given(
    pair=st.sampled_from(
        [
            ("INTEGER", "INT", "INT4", "VARCHAR"),
            ("BOOLEAN", "BOOL", "bool", "INTEGER"),
            ("DOUBLE", "FLOAT8", "float8", "VARCHAR"),
            ("TIMESTAMP WITH TIME ZONE", "TIMESTAMPTZ", "timestamptz", "VARCHAR"),
        ]
    ),
    reverse_order=st.booleans(),
)
def test_sql_type_aliases_and_type_drift_symmetry(pair: tuple[str, str, str, str], reverse_order: bool) -> None:
    canonical_type, alias_one, alias_two, mismatch_type = pair
    aligned = audit_schemas(
        {
            ("core", "table_a"): {"metric_col": canonical_type},
            ("core", "table_b"): {"metric_col": alias_one},
            ("features", "table_c"): {"metric_col": alias_two},
        },
        _PROPERTY_VOCAB,
    )
    assert [item for item in aligned.unexpected if item.category == "type_drift"] == []

    entries = [
        (("core", "table_a"), {"metric_col": canonical_type}),
        (("features", "table_b"), {"metric_col": mismatch_type}),
    ]
    if reverse_order:
        entries.reverse()
    drifted = audit_schemas(dict(entries), _PROPERTY_VOCAB)
    assert ("type_drift", "metric_col") in {(item.category, item.key) for item in drifted.unexpected}


@given(
    prefix=st.sampled_from(["expected_", "ngs_", "pfr_"]),
    stem=st.sampled_from(["passing_yards", "rushing_yards", "fantasy_points", "completion_pct", "separation"]),
    valid_suffix=st.sampled_from(["_l3", "_l8", "_l16", "_season", "_ewma"]),
    unwindowed_suffix=st.sampled_from(["", "_total", "_avg", "_raw"]),
)
def test_lookback_suffix_property_on_model_prefixes(
    prefix: str, stem: str, valid_suffix: str, unwindowed_suffix: str
) -> None:
    windowed_col = f"{prefix}{stem}{valid_suffix}"
    bare_col = f"{prefix}{stem}{unwindowed_suffix}"

    windowed_report = audit_schemas({("features", "player_game_features"): {windowed_col: "DOUBLE"}}, _PROPERTY_VOCAB)
    assert [item for item in windowed_report.unexpected if item.category == "time_boundary_violations"] == []

    bare_features = audit_schemas({("features", "player_game_features"): {bare_col: "DOUBLE"}}, _PROPERTY_VOCAB)
    assert ("time_boundary_violations", f"features.player_game_features.{bare_col}") in {
        (item.category, item.key) for item in bare_features.unexpected
    }

    bare_core = audit_schemas({("core", "player_game"): {bare_col: "DOUBLE"}}, _PROPERTY_VOCAB)
    assert [item for item in bare_core.unexpected if item.category == "time_boundary_violations"] == []


def test_derived_layer_import_closures_are_covered_by_code_hashes() -> None:
    package_dir = Path(nfl_lake.__file__).parent
    repo_root = package_dir.parent

    def _module_to_path(module_name: str) -> Path | None:
        if not module_name.startswith("nfl_lake"):
            return None
        parts = module_name.split(".")[1:]
        if not parts:
            return package_dir / "__init__.py"
        mod_file = package_dir.joinpath(*parts).with_suffix(".py")
        if mod_file.is_file():
            return mod_file
        init_file = package_dir.joinpath(*parts, "__init__.py")
        return init_file if init_file.is_file() else None

    def _direct_internal_imports(path: Path) -> set[Path]:
        rel_parts = path.relative_to(package_dir).with_suffix("").parts
        current_pkg = ("nfl_lake", *rel_parts[:-1])
        tree = ast.parse(path.read_text(encoding="utf-8"))
        deps: set[Path] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if target := _module_to_path(alias.name):
                        deps.add(target)
            elif isinstance(node, ast.ImportFrom):
                if node.level > 0:
                    base = current_pkg[: len(current_pkg) - (node.level - 1)]
                    module = ".".join((*base, node.module)) if node.module else ".".join(base)
                else:
                    module = node.module or ""
                if target := _module_to_path(module):
                    deps.add(target)
                for alias in node.names:
                    if target := _module_to_path(f"{module}.{alias.name}"):
                        deps.add(target)
        return deps

    def _closure(seed_dir: Path) -> set[str]:
        seen: set[Path] = set()
        stack = sorted(seed_dir.glob("*.py"))
        while stack:
            current = stack.pop()
            if current in seen:
                continue
            seen.add(current)
            for dep in _direct_internal_imports(current):
                if dep not in seen:
                    stack.append(dep)
        return {p.relative_to(repo_root).as_posix() for p in seen if p.name != "__init__.py"}

    documented_cross_layer = {
        "nfl_lake/silver/markets": {
            "nfl_lake/bronze/streams/spool.py",
            "nfl_lake/bronze/streams/config.py",
            "nfl_lake/bronze/streams/drift.py",
            "nfl_lake/bronze/streams/transport.py",
            "nfl_lake/silver/nfl/checks.py",
            "nfl_lake/platform/draftkings.py",
        },
        "nfl_lake/gold/market_signals": {
            "nfl_lake/bronze/streams/spool.py",
            "nfl_lake/bronze/streams/config.py",
            "nfl_lake/bronze/streams/drift.py",
            "nfl_lake/bronze/streams/transport.py",
            "nfl_lake/silver/nfl/checks.py",
            "nfl_lake/platform/draftkings.py",
        },
        "nfl_lake/silver/dfs": {
            "nfl_lake/silver/nfl/checks.py",
            "nfl_lake/platform/draftkings.py",
        },
    }
    specs = (
        ("silver/nfl", SILVER_NFL_CODE_PATHS),
        ("gold/features", GOLD_FEATURES_CODE_PATHS),
        ("gold/projections", GOLD_PROJECTIONS_CODE_PATHS),
        ("silver/markets", SILVER_MARKETS_CODE_PATHS),
        ("gold/market_signals", GOLD_MARKET_SIGNALS_CODE_PATHS),
        ("silver/dfs", SILVER_DFS_CODE_PATHS),
    )
    for rel_seed, code_paths_fn in specs:
        covered = {p.relative_to(repo_root).as_posix() for p in code_paths_fn(package_dir)}
        imported = _closure(package_dir / rel_seed)
        allowed = documented_cross_layer.get(f"nfl_lake/{rel_seed}", set())
        uncovered = sorted(imported - covered - allowed)
        assert uncovered == [], f"{rel_seed} imports uncovered modules: {uncovered}"
