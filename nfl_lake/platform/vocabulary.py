"""Domain vocabulary contract loader, DuckDB schema auditor, and Python AST model auditor."""

from __future__ import annotations

import argparse
import ast
import json
import re
import sys
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any, Literal

import duckdb
import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

from .query import connect_lake

DEFAULT_VOCABULARY_PATH = Path(__file__).resolve().parent.parent.parent / "catalog" / "vocabulary.yml"
DEFAULT_AUDIT_SCHEMAS = ("silver", "gold", "bronze_markets")

ContextTimeBoundary = Literal[
    "upstream_as_published",
    "mixed_fact",
    "pre_kickoff_and_outcome",
    "pre_kickoff",
    "contest_rules",
    "pre_slate_lock",
    "pre_slate_lock_and_outcome",
]
PrefixTimeBoundary = Literal[
    "pre_kickoff",
    "pre_slate_lock",
    "post_play_model",
    "post_game",
    "mixed_fact",
    "ambiguous",
]
FindingCategory = Literal[
    "homographs",
    "bare_homographs",
    "abbreviation_drift",
    "type_drift",
    "time_boundary_violations",
    "retired_terms",
    "unit_suffix_violations",
]
ALL_FINDING_CATEGORIES: tuple[FindingCategory, ...] = (
    "homographs",
    "bare_homographs",
    "abbreviation_drift",
    "type_drift",
    "time_boundary_violations",
    "retired_terms",
    "unit_suffix_violations",
)
_PER_COLUMN_CATEGORIES: tuple[FindingCategory, ...] = (
    "homographs",
    "bare_homographs",
    "abbreviation_drift",
    "time_boundary_violations",
    "retired_terms",
    "unit_suffix_violations",
)

_SQL_TYPE_ALIASES = {
    "BOOL": "BOOLEAN",
    "FLOAT4": "REAL",
    "FLOAT8": "DOUBLE",
    "INT": "INTEGER",
    "INT4": "INTEGER",
    "INT8": "BIGINT",
    "TIMESTAMPTZ": "TIMESTAMP WITH TIME ZONE",
}
_FLOAT_SQL_TYPES = frozenset({"DOUBLE", "REAL", "FLOAT"})
_INT_SQL_TYPES = frozenset({"INTEGER", "BIGINT", "SMALLINT", "TINYINT", "HUGEINT", "UINTEGER", "UBIGINT"})
_STRICT_PRE_EVENT_BOUNDARIES = frozenset({"pre_kickoff", "pre_slate_lock"})
_DATACLASS_NAMES = frozenset({"dataclass", "dataclasses.dataclass"})
_TYPED_DICT_NAMES = frozenset({"TypedDict", "typing.TypedDict", "typing_extensions.TypedDict"})
_NAMED_TUPLE_NAMES = frozenset({"NamedTuple", "typing.NamedTuple"})
_BASE_MODEL_NAMES = frozenset({"BaseModel", "pydantic.BaseModel"})
_WINDOW_TOKEN_PATTERN = re.compile(r"^l\d+$")
ModelKind = Literal["pydantic", "dataclass", "typed_dict", "named_tuple"]


def _compile_regex(pattern: str, label: str, flags: int = 0) -> re.Pattern[str]:
    try:
        return re.compile(pattern, flags)
    except re.error as error:
        raise ValueError(f"invalid {label} regex {pattern!r}: {error}") from error


class _StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class ContextSpec(_StrictModel):
    time_boundary: ContextTimeBoundary
    strict_column_audit: bool = False
    pass_through_tables: tuple[str, ...] = ()
    owned_column_prefixes: tuple[str, ...] = ()


class KeySpec(_StrictModel):
    data_type: str = Field(min_length=1)
    description: str = Field(min_length=1)


class PrefixSpec(_StrictModel):
    meaning: str = Field(min_length=1)
    time_boundary: PrefixTimeBoundary
    allowed_schemas: tuple[str, ...] = ()
    forbidden_patterns: tuple[str, ...] = ()

    @model_validator(mode="after")
    def _validate_patterns(self) -> PrefixSpec:
        for pattern in self.forbidden_patterns:
            _compile_regex(pattern, "forbidden_patterns")
        return self


class AbbreviationRule(_StrictModel):
    pattern: str = Field(min_length=1)
    canonical: str = Field(min_length=1)
    description: str = Field(min_length=1)
    strict_schemas_only: bool = False

    @model_validator(mode="after")
    def _validate_pattern(self) -> AbbreviationRule:
        _compile_regex(rf"(?:^|_)({self.pattern})(?:_|$)", "abbreviation")
        return self


class RetiredTermRule(_StrictModel):
    pattern: str = Field(min_length=1)
    replacement: str = Field(min_length=1)
    reason: str = Field(min_length=1)

    @model_validator(mode="after")
    def _validate_pattern(self) -> RetiredTermRule:
        _compile_regex(self.pattern, "retired term", re.IGNORECASE)
        return self


class PostKickoffTableSpec(_StrictModel):
    pre_kickoff_columns: tuple[str, ...] = ()


class TimeBoundaryRules(_StrictModel):
    enforced_schemas: tuple[str, ...] = ()
    lookback_suffix_pattern: str = r"_(l\d+|season|ewma)$"
    post_kickoff_only: tuple[str, ...] = ()
    today_snapshot_only: tuple[str, ...] = ()
    post_kickoff_source_tables: dict[str, PostKickoffTableSpec] = Field(default_factory=dict)
    require_lookback_prefixes: tuple[str, ...] = ()

    @model_validator(mode="after")
    def _validate_rules(self) -> TimeBoundaryRules:
        _compile_regex(self.lookback_suffix_pattern, "lookback_suffix_pattern")
        if overlap := sorted(set(self.post_kickoff_only) & set(self.today_snapshot_only)):
            raise ValueError(f"columns appear in both post_kickoff_only and today_snapshot_only: {', '.join(overlap)}")
        return self


class PythonAuditConfig(_StrictModel):
    infrastructure_modules: tuple[str, ...] = ()
    module_contexts: dict[str, str] = Field(default_factory=dict)


class UnitSuffixRules(_StrictModel):
    fraction_suffixes: tuple[str, ...] = ("_probability", "_share", "_rate")
    display_percent_suffixes: tuple[str, ...] = ("_pct",)
    reporting_percent_suffixes: tuple[str, ...] = ("_pp", "_percentile")
    currency_suffixes: tuple[str, ...] = ("_usd",)
    allowed_percent_schemas: tuple[str, ...] = ()
    allowed_percent_modules: tuple[str, ...] = ()
    exempt_fields: tuple[str, ...] = ()

    @model_validator(mode="after")
    def _validate_suffixes(self) -> UnitSuffixRules:
        groups = (
            self.fraction_suffixes,
            self.display_percent_suffixes,
            self.reporting_percent_suffixes,
            self.currency_suffixes,
        )
        for group in groups:
            for suffix in group:
                if not suffix or not suffix.startswith("_"):
                    raise ValueError(f"unit suffix {suffix!r} must be non-empty and start with '_'")
        seen: set[str] = set()
        for group in groups:
            if overlap := seen & set(group):
                raise ValueError(f"unit suffix groups overlap on: {', '.join(sorted(overlap))}")
            seen.update(group)
        return self


class KnownBaseline(_StrictModel):
    homographs: tuple[str, ...] = ()
    bare_homographs: tuple[str, ...] = ()
    abbreviation_drift: tuple[str, ...] = ()
    type_drift: tuple[str, ...] = ()
    time_boundary_violations: tuple[str, ...] = ()
    retired_terms: tuple[str, ...] = ()
    unit_suffix_violations: tuple[str, ...] = ()
    code_fields: tuple[str, ...] = ()

    def keys_for(self, category: FindingCategory) -> frozenset[str]:
        return frozenset(getattr(self, category))


def _check_schema_table_key(table_key: str, contexts: Mapping[str, ContextSpec], label: str) -> str:
    parts = table_key.split(".", 1)
    if len(parts) != 2 or not parts[0] or not parts[1]:
        raise ValueError(f"{label} key {table_key!r} must be formatted as 'schema.table'")
    if parts[0] not in contexts:
        raise ValueError(f"{label} key {table_key!r} references unknown context {parts[0]!r}")
    return parts[0]


class VocabularyContract(_StrictModel):
    contexts: dict[str, ContextSpec]
    table_contexts: dict[str, str] = Field(default_factory=dict)
    canonical_keys: dict[str, KeySpec]
    prefixes: dict[str, PrefixSpec]
    bare_homographs: tuple[str, ...] = ()
    overloaded_columns: dict[str, str] = Field(default_factory=dict)
    forbidden_abbreviations: tuple[AbbreviationRule, ...] = ()
    time_boundary_rules: TimeBoundaryRules = Field(default_factory=TimeBoundaryRules)
    retired_terms: tuple[RetiredTermRule, ...] = ()
    unit_suffix_rules: UnitSuffixRules = Field(default_factory=UnitSuffixRules)
    python_audit: PythonAuditConfig = Field(default_factory=PythonAuditConfig)
    known_baseline: KnownBaseline = Field(default_factory=KnownBaseline)

    @model_validator(mode="after")
    def _validate_references(self) -> VocabularyContract:
        for table_key, context_name in self.table_contexts.items():
            _check_schema_table_key(table_key, self.contexts, "table_contexts")
            if context_name not in self.contexts:
                raise ValueError(f"table_contexts[{table_key!r}] references unknown context {context_name!r}")
        for prefix, spec in self.prefixes.items():
            if unknown := [s for s in spec.allowed_schemas if s not in self.contexts]:
                raise ValueError(f"prefix {prefix!r} references unknown context(s): {', '.join(unknown)}")
            if spec.time_boundary == "post_game":
                leaking = [
                    s for s in spec.allowed_schemas if self.contexts[s].time_boundary in _STRICT_PRE_EVENT_BOUNDARIES
                ]
                if leaking:
                    raise ValueError(
                        f"post_game prefix {prefix!r} cannot be allowed in pre-event context(s): {', '.join(leaking)}"
                    )
        if unknown_enforced := [s for s in self.time_boundary_rules.enforced_schemas if s not in self.contexts]:
            raise ValueError(
                f"time_boundary_rules.enforced_schemas references unknown context(s): {', '.join(unknown_enforced)}"
            )
        for source_table in self.time_boundary_rules.post_kickoff_source_tables:
            _check_schema_table_key(source_table, self.contexts, "post_kickoff_source_tables")
        for module, context_name in self.python_audit.module_contexts.items():
            if context_name not in self.contexts:
                raise ValueError(
                    f"python_audit.module_contexts[{module!r}] references unknown context {context_name!r}"
                )
        if unknown_percent := [s for s in self.unit_suffix_rules.allowed_percent_schemas if s not in self.contexts]:
            raise ValueError(
                f"unit_suffix_rules.allowed_percent_schemas references unknown context(s): {', '.join(unknown_percent)}"
            )
        return self


@dataclass(frozen=True)
class VocabularyFinding:
    category: FindingCategory
    key: str
    detail: str


@dataclass(frozen=True)
class VocabularyAuditReport:
    tables_audited: int
    columns_audited: int
    findings: tuple[VocabularyFinding, ...]
    unexpected: tuple[VocabularyFinding, ...]
    baseline: tuple[VocabularyFinding, ...]
    stale_baseline: tuple[str, ...]

    @property
    def passed(self) -> bool:
        return not self.unexpected and not self.stale_baseline


@dataclass(frozen=True)
class PythonModelField:
    module: str
    class_name: str
    field_name: str
    model_kind: ModelKind
    line_number: int


@dataclass(frozen=True)
class TokenStat:
    token: str
    count: int
    examples: tuple[str, ...]


@dataclass(frozen=True)
class TokenPair:
    first: str
    second: str
    first_count: int
    second_count: int
    kind: str


@dataclass(frozen=True)
class TokenAnalysisReport:
    tables_analyzed: int
    columns_analyzed: int
    distinct_tokens: int
    short_tokens: tuple[TokenStat, ...]
    rare_tokens: tuple[TokenStat, ...]
    prefix_pairs: tuple[TokenPair, ...]
    singular_plural_pairs: tuple[TokenPair, ...]
    near_synonyms: tuple[TokenPair, ...]
    leading_tokens: tuple[TokenStat, ...]
    trailing_tokens: tuple[TokenStat, ...]
    cross_layer_only_tokens: tuple[TokenStat, ...]


@lru_cache(maxsize=1)
def _load_default_vocabulary() -> VocabularyContract:
    return VocabularyContract.model_validate(yaml.safe_load(DEFAULT_VOCABULARY_PATH.read_text(encoding="utf-8")))


def load_vocabulary(path: Path | str | None = None) -> VocabularyContract:
    """Load and strictly validate `catalog/vocabulary.yml` or a custom vocabulary YAML path."""
    if path is None:
        return _load_default_vocabulary()
    return VocabularyContract.model_validate(yaml.safe_load(Path(path).read_text(encoding="utf-8")))


def _normalize_sql_type(data_type: str) -> str:
    upper = " ".join(data_type.strip().upper().split())
    return _SQL_TYPE_ALIASES.get(upper, upper)


def _add_finding(
    merged: dict[tuple[FindingCategory, str], list[str]],
    category: FindingCategory,
    key: str,
    detail: str,
) -> None:
    reasons = merged[(category, key)]
    if detail not in reasons:
        reasons.append(detail)


def _compile_contract_patterns(vocab: VocabularyContract) -> tuple[Any, Any, Any, Any]:
    return (
        {
            prefix: [(pattern, re.compile(pattern)) for pattern in spec.forbidden_patterns]
            for prefix, spec in vocab.prefixes.items()
        },
        [(rule, re.compile(rf"(?:^|_)({rule.pattern})(?:_|$)")) for rule in vocab.forbidden_abbreviations],
        [(rule, re.compile(rule.pattern, re.IGNORECASE)) for rule in vocab.retired_terms],
        re.compile(vocab.time_boundary_rules.lookback_suffix_pattern),
    )


def _check_unit_suffix_field(
    merged: dict[tuple[FindingCategory, str], list[str]],
    fq_name: str,
    unit_name: str,
    raw_name: str,
    unit_rules: UnitSuffixRules,
    unit_exempt: frozenset[str],
    *,
    percent_allowed: bool,
    sql_type: str | None = None,
) -> None:
    if fq_name in unit_exempt or raw_name in unit_exempt:
        return
    if unit_rules.display_percent_suffixes and unit_name.endswith(unit_rules.display_percent_suffixes):
        if not percent_allowed:
            _add_finding(
                merged,
                "unit_suffix_violations",
                fq_name,
                "display-percent suffix is disallowed on internal non-display schemas and models",
            )
        if sql_type is not None and sql_type not in _FLOAT_SQL_TYPES and not sql_type.startswith("DECIMAL"):
            _add_finding(
                merged,
                "unit_suffix_violations",
                fq_name,
                f"display-percent column has non-floating SQL type {sql_type!r}",
            )
    if (
        sql_type is not None
        and unit_rules.reporting_percent_suffixes
        and unit_name.endswith(unit_rules.reporting_percent_suffixes)
        and sql_type not in _FLOAT_SQL_TYPES
        and not sql_type.startswith("DECIMAL")
    ):
        _add_finding(
            merged,
            "unit_suffix_violations",
            fq_name,
            f"reporting-percent column has non-floating SQL type {sql_type!r}",
        )
    if (
        sql_type is not None
        and unit_rules.fraction_suffixes
        and unit_name.endswith(unit_rules.fraction_suffixes)
        and sql_type not in _FLOAT_SQL_TYPES
        and not sql_type.startswith("DECIMAL")
    ):
        _add_finding(
            merged, "unit_suffix_violations", fq_name, f"fraction-unit column has non-floating SQL type {sql_type!r}"
        )
    if (
        sql_type is not None
        and unit_rules.currency_suffixes
        and unit_name.endswith(unit_rules.currency_suffixes)
        and sql_type not in _FLOAT_SQL_TYPES
        and not sql_type.startswith("DECIMAL")
    ):
        _add_finding(
            merged, "unit_suffix_violations", fq_name, f"currency-unit column has non-floating SQL type {sql_type!r}"
        )
    if unit_name == "prob" or unit_name.endswith("_prob"):
        _add_finding(merged, "unit_suffix_violations", fq_name, "abbreviated '_prob' suffix; spell out '_probability'")
    if (
        sql_type is not None
        and (raw_name == "salary" or raw_name.endswith("_salary"))
        and sql_type not in _INT_SQL_TYPES
    ):
        _add_finding(
            merged, "unit_suffix_violations", fq_name, f"DraftKings salary column has non-integer SQL type {sql_type!r}"
        )


def _check_retired(
    merged: dict[tuple[FindingCategory, str], list[str]],
    name: str,
    key: str,
    compiled_retired: Sequence[tuple[RetiredTermRule, re.Pattern[str]]],
) -> None:
    for rule, compiled in compiled_retired:
        if compiled.search(name):
            _add_finding(merged, "retired_terms", key, f"matches retired term {rule.pattern!r} -> {rule.replacement}")


def _dynamic_post_kickoff_sources(
    table_columns: Mapping[tuple[str, str], Mapping[str, str]],
    rules: TimeBoundaryRules,
) -> dict[str, list[str]]:
    dynamic_sources: dict[str, list[str]] = defaultdict(list)
    for source_key, spec in sorted(rules.post_kickoff_source_tables.items()):
        src_schema, src_table = source_key.split(".", 1)
        src_cols = table_columns.get((src_schema, src_table))
        if not src_cols:
            continue
        allowed = frozenset(spec.pre_kickoff_columns)
        for col in sorted(src_cols):
            if col not in allowed:
                dynamic_sources[col].append(source_key)
    return dynamic_sources


def _partition_findings(
    merged: dict[tuple[FindingCategory, str], list[str]],
    baseline_lookup: Mapping[FindingCategory, frozenset[str]],
) -> tuple[tuple[VocabularyFinding, ...], tuple[VocabularyFinding, ...], tuple[VocabularyFinding, ...]]:
    findings = tuple(
        VocabularyFinding(category=category, key=key, detail="; ".join(details))
        for (category, key), details in sorted(merged.items())
    )
    unexpected = tuple(f for f in findings if f.key not in baseline_lookup[f.category])
    baseline = tuple(f for f in findings if f.key in baseline_lookup[f.category])
    return findings, unexpected, baseline


def audit_schemas(
    table_columns: Mapping[tuple[str, str], Mapping[str, str]],
    vocabulary: VocabularyContract | None = None,
    *,
    check_stale_baseline: bool = True,
) -> VocabularyAuditReport:
    """Audit `{ (schema, table): { column: sql_type } }` against the domain vocabulary contract."""
    vocab = _load_default_vocabulary() if vocabulary is None else vocabulary
    bare_set = frozenset(vocab.bare_homographs)
    compiled_prefix_patterns, compiled_abbreviations, compiled_retired, lookback_regex = _compile_contract_patterns(
        vocab
    )
    boundary_rules = vocab.time_boundary_rules
    enforced_schemas = frozenset(boundary_rules.enforced_schemas)
    post_kickoff_only = frozenset(boundary_rules.post_kickoff_only)
    today_snapshot_only = frozenset(boundary_rules.today_snapshot_only)
    dynamic_post_kickoff = _dynamic_post_kickoff_sources(table_columns, boundary_rules)
    unit_rules = vocab.unit_suffix_rules
    unit_exempt = frozenset(unit_rules.exempt_fields)
    allowed_percent_schemas = frozenset(unit_rules.allowed_percent_schemas)

    merged: dict[tuple[FindingCategory, str], list[str]] = defaultdict(list)
    type_occurrences: dict[str, list[tuple[str, str, str]]] = defaultdict(list)
    columns_audited = 0

    for (schema, table), cols in sorted(table_columns.items()):
        effective_schema = vocab.table_contexts.get(f"{schema}.{table}", schema)
        context = vocab.contexts.get(effective_schema)
        is_strict = context is not None and context.strict_column_audit
        is_pass_through = context is not None and table in context.pass_through_tables
        check_bare = is_strict or (context is not None and not is_pass_through)
        owned_prefixes = context.owned_column_prefixes if context is not None else ()
        enforce_time_boundary = effective_schema in enforced_schemas
        percent_allowed = effective_schema in allowed_percent_schemas

        _check_retired(merged, table, f"{schema}.{table}", compiled_retired)

        for col, raw_type in sorted(cols.items()):
            columns_audited += 1
            fq_name = f"{schema}.{table}.{col}"
            norm_type = _normalize_sql_type(raw_type)
            type_occurrences[col].append((schema, table, norm_type))

            if fq_name in vocab.overloaded_columns:
                _add_finding(merged, "homographs", fq_name, vocab.overloaded_columns[fq_name])

            for prefix, spec in vocab.prefixes.items():
                if col.startswith(prefix) and effective_schema not in spec.allowed_schemas:
                    _add_finding(
                        merged,
                        "homographs",
                        fq_name,
                        f"prefix {prefix!r} is disallowed in {effective_schema} ({spec.meaning})",
                    )
                if is_strict or effective_schema in spec.allowed_schemas:
                    for pattern_text, compiled in compiled_prefix_patterns[prefix]:
                        if compiled.search(col):
                            _add_finding(
                                merged,
                                "homographs",
                                fq_name,
                                f"matches forbidden {prefix!r} pattern {pattern_text!r} ({spec.meaning})",
                            )

            if check_bare and col in bare_set:
                _add_finding(merged, "bare_homographs", fq_name, f"bare ambiguous column name {col!r}")

            if is_strict or (bool(owned_prefixes) and col.startswith(owned_prefixes)):
                for rule, compiled in compiled_abbreviations:
                    if (not rule.strict_schemas_only or is_strict) and compiled.search(col):
                        _add_finding(merged, "abbreviation_drift", fq_name, f"{rule.pattern} -> {rule.canonical}")

            _check_retired(merged, col, fq_name, compiled_retired)

            if not is_pass_through:
                _check_unit_suffix_field(
                    merged,
                    fq_name,
                    lookback_regex.sub("", col),
                    col,
                    unit_rules,
                    unit_exempt,
                    percent_allowed=percent_allowed,
                    sql_type=norm_type,
                )

            if enforce_time_boundary:
                if col in post_kickoff_only:
                    _add_finding(
                        merged,
                        "time_boundary_violations",
                        fq_name,
                        f"post-kickoff-only column {col!r} exposed in {effective_schema}",
                    )
                if col in today_snapshot_only:
                    _add_finding(
                        merged,
                        "time_boundary_violations",
                        fq_name,
                        f"today-snapshot-only column {col!r} exposed in {effective_schema}",
                    )
                if col in dynamic_post_kickoff:
                    _add_finding(
                        merged,
                        "time_boundary_violations",
                        fq_name,
                        f"unwindowed post-kickoff column from {', '.join(dynamic_post_kickoff[col])}",
                    )
                for prefix in boundary_rules.require_lookback_prefixes:
                    if col.startswith(prefix) and not lookback_regex.search(col):
                        _add_finding(
                            merged,
                            "time_boundary_violations",
                            fq_name,
                            f"prefix {prefix!r} in {effective_schema} requires lookback suffix",
                        )

    for col, occurrences in sorted(type_occurrences.items()):
        if len({dtype for _, _, dtype in occurrences}) > 1:
            summary = ", ".join(f"{schema}.{table}:{dtype}" for schema, table, dtype in occurrences)
            _add_finding(merged, "type_drift", col, f"mixed SQL types ({summary})")
        if col in vocab.canonical_keys:
            expected_type = _normalize_sql_type(vocab.canonical_keys[col].data_type)
            if mismatched := [f"{s}.{t}:{dt}" for s, t, dt in occurrences if dt != expected_type]:
                _add_finding(
                    merged, "type_drift", col, f"expected canonical {expected_type}, got {', '.join(mismatched)}"
                )

    baseline_lookup = {category: vocab.known_baseline.keys_for(category) for category in ALL_FINDING_CATEGORIES}
    findings, unexpected, baseline = _partition_findings(merged, baseline_lookup)

    active_by_category: dict[FindingCategory, set[str]] = defaultdict(set)
    for finding in findings:
        active_by_category[finding.category].add(finding.key)

    stale_baseline: list[str] = []
    if check_stale_baseline:
        for category in _PER_COLUMN_CATEGORIES:
            for key in sorted(baseline_lookup[category]):
                if key not in active_by_category[category]:
                    parts = key.split(".", 2)
                    if len(parts) >= 2 and (parts[0], parts[1]) in table_columns:
                        stale_baseline.append(f"{category}:{key}")
        for key in sorted(vocab.known_baseline.type_drift):
            if key not in active_by_category["type_drift"] and len(type_occurrences.get(key, ())) >= 2:
                stale_baseline.append(f"type_drift:{key}")

    return VocabularyAuditReport(
        tables_audited=len(table_columns),
        columns_audited=columns_audited,
        findings=findings,
        unexpected=unexpected,
        baseline=baseline,
        stale_baseline=tuple(sorted(stale_baseline)),
    )


def _qualified_ast_name(node: ast.AST) -> str | None:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        parent = _qualified_ast_name(node.value)
        return f"{parent}.{node.attr}" if parent else None
    if isinstance(node, ast.Call):
        return _qualified_ast_name(node.func)
    if isinstance(node, ast.Subscript):
        return _qualified_ast_name(node.value)
    return None


def _is_classvar_annotation(annotation: ast.AST) -> bool:
    target = annotation.value if isinstance(annotation, ast.Subscript) else annotation
    return _qualified_ast_name(target) in {"ClassVar", "typing.ClassVar"}


def _resolve_relative_module(current_module: str, level: int, mod: str) -> str:
    pkg_parts = current_module.split(".")[:-1]
    ascend = level - 1
    base_parts = [] if ascend > len(pkg_parts) else pkg_parts[: len(pkg_parts) - ascend]
    return ".".join([*base_parts, mod]) if mod else ".".join(base_parts)


def _module_symbol_map(module_name: str, tree: ast.Module, package_prefix: str = "nfl_lake") -> dict[str, Any]:
    symbols: dict[str, Any] = {}
    for stmt in tree.body:
        if isinstance(stmt, ast.Import):
            for alias in stmt.names:
                symbols[alias.asname or alias.name.split(".", 1)[0]] = alias.name
        elif isinstance(stmt, ast.ImportFrom):
            mod = stmt.module or ""
            for alias in stmt.names:
                local = alias.asname or alias.name
                if stmt.level >= 1:
                    target_mod = _resolve_relative_module(module_name, stmt.level, mod)
                    symbols[local] = (target_mod, alias.name) if target_mod else alias.name
                elif mod == package_prefix:
                    symbols[local] = alias.name
                elif mod.startswith(f"{package_prefix}."):
                    symbols[local] = (mod[len(package_prefix) + 1 :], alias.name)
                elif mod:
                    symbols[local] = f"{mod}.{alias.name}"
    return symbols


def _resolve_symbol(expr: ast.AST, current_module: str, symbols: Mapping[str, Any]) -> Any:
    qname = _qualified_ast_name(expr)
    if qname is None:
        return None
    head, _, tail = qname.partition(".")
    mapped = symbols.get(head)
    if isinstance(mapped, tuple):
        return mapped if not tail else None
    if isinstance(mapped, str):
        return f"{mapped}.{tail}" if tail else mapped
    return (current_module, head) if not tail else qname


def _direct_model_kind(cls: ast.ClassDef, current_module: str, symbols: Mapping[str, Any]) -> ModelKind | None:
    for decorator in cls.decorator_list:
        resolved = _resolve_symbol(decorator, current_module, symbols)
        if (
            resolved in _DATACLASS_NAMES
            or resolved == (current_module, "dataclass")
            or (isinstance(resolved, str) and resolved.endswith(".dataclass"))
        ):
            return "dataclass"
    for base in cls.bases:
        resolved = _resolve_symbol(base, current_module, symbols)
        if resolved in _TYPED_DICT_NAMES:
            return "typed_dict"
        if resolved in _NAMED_TUPLE_NAMES:
            return "named_tuple"
        if resolved in _BASE_MODEL_NAMES:
            return "pydantic"
    return None


def extract_python_model_fields(
    source_by_module: Mapping[str, str], *, package_prefix: str = "nfl_lake"
) -> tuple[PythonModelField, ...]:
    """Extract annotated fields from Pydantic, dataclass, TypedDict, and NamedTuple models via AST."""
    parsed_trees: dict[str, ast.Module] = {}
    symbols_by_module: dict[str, dict[str, Any]] = {}
    classes: dict[tuple[str, str], ast.ClassDef] = {}

    for module, source in sorted(source_by_module.items()):
        tree = ast.parse(source)
        parsed_trees[module] = tree
        symbols_by_module[module] = _module_symbol_map(module, tree, package_prefix=package_prefix)
        for stmt in tree.body:
            if isinstance(stmt, ast.ClassDef):
                classes[(module, stmt.name)] = stmt

    kinds: dict[tuple[str, str], ModelKind] = {}
    for key, cls in classes.items():
        if (direct := _direct_model_kind(cls, key[0], symbols_by_module[key[0]])) is not None:
            kinds[key] = direct

    for _ in range(len(classes)):
        changed = False
        for key, cls in classes.items():
            if key in kinds:
                continue
            symbols = symbols_by_module[key[0]]
            for base in cls.bases:
                resolved = _resolve_symbol(base, key[0], symbols)
                if isinstance(resolved, str) and "." in resolved:
                    head_mod, _, cls_name = resolved.rpartition(".")
                    resolved = (head_mod, cls_name)
                if isinstance(resolved, tuple) and resolved in kinds:
                    kinds[key] = kinds[resolved]
                    changed = True
                    break
        if not changed:
            break

    extracted: list[PythonModelField] = []
    for module in sorted(source_by_module):
        for stmt in parsed_trees[module].body:
            if not isinstance(stmt, ast.ClassDef) or (model_kind := kinds.get((module, stmt.name))) is None:
                continue
            for member in stmt.body:
                if not isinstance(member, ast.AnnAssign) or not isinstance(member.target, ast.Name):
                    continue
                field_name = member.target.id
                if (
                    field_name == "model_config"
                    or field_name.startswith("_")
                    or _is_classvar_annotation(member.annotation)
                ):
                    continue
                extracted.append(
                    PythonModelField(
                        module=module,
                        class_name=stmt.name,
                        field_name=field_name,
                        model_kind=model_kind,
                        line_number=member.lineno,
                    )
                )
    return tuple(extracted)


def audit_python_models(
    package_dir: Path | str | None = None,
    vocabulary: VocabularyContract | None = None,
    *,
    package_prefix: str = "nfl_lake",
    check_stale_baseline: bool = True,
) -> VocabularyAuditReport:
    """Audit Python model fields across a Python package via AST without importing modules."""
    vocab = _load_default_vocabulary() if vocabulary is None else vocabulary
    target_dir = Path(__file__).resolve().parent.parent if package_dir is None else Path(package_dir)
    if not target_dir.is_dir():
        raise FileNotFoundError(f"package directory not found: {target_dir}")

    source_by_module = {
        ".".join(path.relative_to(target_dir).with_suffix("").parts): path.read_text(encoding="utf-8")
        for path in sorted(target_dir.rglob("*.py"))
        if path.is_file()
    }
    fields = extract_python_model_fields(source_by_module, package_prefix=package_prefix)
    infra_modules = frozenset(vocab.python_audit.infrastructure_modules)
    bare_set = frozenset(vocab.bare_homographs)
    unit_rules = vocab.unit_suffix_rules
    unit_exempt = frozenset(unit_rules.exempt_fields)
    allowed_percent_modules = frozenset(unit_rules.allowed_percent_modules)
    compiled_prefix_patterns, compiled_abbreviations, compiled_retired, _ = _compile_contract_patterns(vocab)

    merged: dict[tuple[FindingCategory, str], list[str]] = defaultdict(list)
    audited_classes = {(field.module, field.class_name) for field in fields}
    audited_modules = frozenset(source_by_module)

    for module, class_name in sorted(audited_classes):
        _check_retired(merged, class_name, f"{module}.{class_name}", compiled_retired)

    for field in fields:
        fq_name = f"{field.module}.{field.class_name}.{field.field_name}"
        is_domain_module = field.module not in infra_modules
        mapped_context = vocab.python_audit.module_contexts.get(field.module)
        if mapped_context is None and is_domain_module and field.module in vocab.contexts:
            mapped_context = field.module

        for rule, compiled in compiled_abbreviations:
            if (not rule.strict_schemas_only or is_domain_module or mapped_context is not None) and compiled.search(
                field.field_name
            ):
                _add_finding(merged, "abbreviation_drift", fq_name, f"{rule.pattern} -> {rule.canonical}")

        _check_retired(merged, field.field_name, fq_name, compiled_retired)

        for prefix, spec in vocab.prefixes.items():
            for pattern_text, compiled in compiled_prefix_patterns[prefix]:
                if compiled.search(field.field_name):
                    _add_finding(
                        merged,
                        "homographs",
                        fq_name,
                        f"matches forbidden {prefix!r} pattern {pattern_text!r} ({spec.meaning})",
                    )
            if (
                is_domain_module
                and mapped_context is not None
                and field.field_name.startswith(prefix)
                and mapped_context not in spec.allowed_schemas
            ):
                _add_finding(
                    merged,
                    "homographs",
                    fq_name,
                    f"prefix {prefix!r} is disallowed in {mapped_context} ({spec.meaning})",
                )

        if is_domain_module and field.field_name in bare_set:
            _add_finding(merged, "bare_homographs", fq_name, f"bare ambiguous field name {field.field_name!r}")

        percent_allowed = field.module in allowed_percent_modules or any(
            field.module.startswith(f"{allowed_mod}.") for allowed_mod in allowed_percent_modules
        )
        _check_unit_suffix_field(
            merged,
            fq_name,
            field.field_name,
            field.field_name,
            unit_rules,
            unit_exempt,
            percent_allowed=percent_allowed,
        )

    code_baseline = frozenset(vocab.known_baseline.code_fields)
    findings, unexpected, baseline = _partition_findings(merged, defaultdict(lambda: code_baseline))

    stale_baseline: list[str] = []
    if check_stale_baseline:
        active_keys = {finding.key for finding in findings}
        for key in sorted(code_baseline):
            module = key.rsplit(".", 2)[0] if key.count(".") >= 2 else key.split(".", 1)[0]
            if module in audited_modules and key not in active_keys:
                stale_baseline.append(f"code_fields:{key}")

    return VocabularyAuditReport(
        tables_audited=len(audited_classes),
        columns_audited=len(fields),
        findings=findings,
        unexpected=unexpected,
        baseline=baseline,
        stale_baseline=tuple(sorted(stale_baseline)),
    )


def merge_audit_reports(
    schema_report: VocabularyAuditReport, code_report: VocabularyAuditReport
) -> VocabularyAuditReport:
    return VocabularyAuditReport(
        tables_audited=schema_report.tables_audited + code_report.tables_audited,
        columns_audited=schema_report.columns_audited + code_report.columns_audited,
        findings=tuple(sorted((*schema_report.findings, *code_report.findings), key=lambda f: (f.category, f.key))),
        unexpected=tuple(
            sorted((*schema_report.unexpected, *code_report.unexpected), key=lambda f: (f.category, f.key))
        ),
        baseline=tuple(sorted((*schema_report.baseline, *code_report.baseline), key=lambda f: (f.category, f.key))),
        stale_baseline=tuple(sorted((*schema_report.stale_baseline, *code_report.stale_baseline))),
    )


def _is_edit_distance_one(first: str, second: str) -> bool:
    if first == second or abs(len(first) - len(second)) > 1:
        return False
    if len(first) == len(second):
        return sum(a != b for a, b in zip(first, second, strict=True)) == 1
    shorter, longer = (first, second) if len(first) < len(second) else (second, first)
    index = 0
    for char in longer:
        if index < len(shorter) and shorter[index] == char:
            index += 1
    return index == len(shorter)


def _token_stats(
    tokens: Sequence[str],
    token_counts: Mapping[str, int],
    token_examples: Mapping[str, Sequence[str]],
) -> tuple[TokenStat, ...]:
    return tuple(
        TokenStat(token=tok, count=token_counts[tok], examples=tuple(token_examples[tok][:3])) for tok in tokens
    )


def analyze_schema_tokens(
    table_columns: Mapping[tuple[str, str], Mapping[str, str]],
    vocabulary: VocabularyContract | None = None,
    *,
    max_rare_count: int = 2,
    include_pass_through: bool = False,
) -> TokenAnalysisReport:
    """Analyze `_`-delimited column tokens to surface rare terms, abbreviations, and near-synonyms."""
    vocab = _load_default_vocabulary() if vocabulary is None else vocabulary
    token_counts: Counter[str] = Counter()
    token_examples: dict[str, list[str]] = defaultdict(list)
    leading_counts: Counter[str] = Counter()
    trailing_counts: Counter[str] = Counter()
    silver_tokens: set[str] = set()
    strict_tokens: set[str] = set()
    tables_analyzed = columns_analyzed = 0

    for (schema, table), cols in sorted(table_columns.items()):
        context = vocab.contexts.get(vocab.table_contexts.get(f"{schema}.{table}", schema))
        is_pass_through = context is not None and table in context.pass_through_tables
        if not include_pass_through and is_pass_through:
            continue
        is_strict = context is not None and context.strict_column_audit
        tables_analyzed += 1
        for col in sorted(cols):
            columns_analyzed += 1
            parts = [part for part in col.lower().split("_") if part]
            if not parts:
                continue
            fq_name = f"{schema}.{table}.{col}"
            leading_counts[parts[0]] += 1
            trailing_counts[parts[-1]] += 1
            for tok in parts:
                token_counts[tok] += 1
                if len(token_examples[tok]) < 3 and fq_name not in token_examples[tok]:
                    token_examples[tok].append(fq_name)
                if schema == "silver" and not is_pass_through:
                    silver_tokens.add(tok)
                if is_strict:
                    strict_tokens.add(tok)

    all_tokens = sorted(token_counts)
    short_names = sorted(
        (tok for tok in all_tokens if len(tok) <= 3 and not tok.isdigit() and not _WINDOW_TOKEN_PATTERN.fullmatch(tok)),
        key=lambda tok: (token_counts[tok], tok),
    )
    rare_names = sorted(
        (tok for tok in all_tokens if token_counts[tok] <= max_rare_count), key=lambda tok: (token_counts[tok], tok)
    )

    singular_plural: list[TokenPair] = []
    plural_edges: set[tuple[str, str]] = set()
    for tok in all_tokens:
        candidates = [f"{tok}s", f"{tok}es", *([f"{tok[:-1]}ies"] if len(tok) >= 3 and tok.endswith("y") else [])]
        for candidate in candidates:
            if candidate in token_counts:
                singular_plural.append(
                    TokenPair(tok, candidate, token_counts[tok], token_counts[candidate], "singular_plural")
                )
                plural_edges.add((tok, candidate))

    prefix_pairs: list[TokenPair] = []
    prefix_edges: set[tuple[str, str]] = set()
    inflection_suffixes = frozenset({"ed", "ing", "er"})
    for first in all_tokens:
        if len(first) < 3:
            continue
        for second in all_tokens:
            if (
                first != second
                and second.startswith(first)
                and (first, second) not in plural_edges
                and second[len(first) :] not in inflection_suffixes
            ):
                prefix_pairs.append(TokenPair(first, second, token_counts[first], token_counts[second], "prefix"))
                prefix_edges.add((first, second))

    near_synonyms = tuple(
        TokenPair(first, second, token_counts[first], token_counts[second], "edit_distance_1")
        for index, first in enumerate(all_tokens)
        if len(first) >= 4
        for second in all_tokens[index + 1 :]
        if len(second) >= 4
        and (first, second) not in plural_edges
        and (first, second) not in prefix_edges
        and _is_edit_distance_one(first, second)
    )

    leading_sorted = sorted(leading_counts, key=lambda tok: (-leading_counts[tok], tok))
    trailing_sorted = sorted(trailing_counts, key=lambda tok: (-trailing_counts[tok], tok))
    cross_only_sorted = sorted(strict_tokens - silver_tokens, key=lambda tok: (-token_counts[tok], tok))

    return TokenAnalysisReport(
        tables_analyzed=tables_analyzed,
        columns_analyzed=columns_analyzed,
        distinct_tokens=len(all_tokens),
        short_tokens=_token_stats(short_names, token_counts, token_examples),
        rare_tokens=_token_stats(rare_names, token_counts, token_examples),
        prefix_pairs=tuple(prefix_pairs),
        singular_plural_pairs=tuple(singular_plural),
        near_synonyms=near_synonyms,
        leading_tokens=_token_stats(leading_sorted, leading_counts, token_examples),
        trailing_tokens=_token_stats(trailing_sorted, trailing_counts, token_examples),
        cross_layer_only_tokens=_token_stats(cross_only_sorted, token_counts, token_examples),
    )


def format_token_report(report: TokenAnalysisReport, *, as_json: bool = False) -> str:
    """Format a TokenAnalysisReport as human-readable text or JSON."""
    if as_json:
        return json.dumps(asdict(report), indent=2)
    return "\n".join(
        [
            (
                f"Token discovery: {report.tables_analyzed} table(s), {report.columns_analyzed} column(s), "
                f"{report.distinct_tokens} distinct token(s)"
            ),
            f"Short tokens (<=3 chars): {', '.join(f'{item.token}({item.count})' for item in report.short_tokens[:25])}",
            f"Rare tokens: {', '.join(f'{item.token}({item.count})' for item in report.rare_tokens[:25])}",
            "Singular/plural pairs: "
            + ", ".join(
                f"{p.first}({p.first_count})/{p.second}({p.second_count})" for p in report.singular_plural_pairs
            ),
            "Prefix pairs: "
            + ", ".join(f"{p.first}({p.first_count})->{p.second}({p.second_count})" for p in report.prefix_pairs[:25]),
            "Near-synonyms (edit distance 1): "
            + ", ".join(f"{p.first}({p.first_count})~{p.second}({p.second_count})" for p in report.near_synonyms[:25]),
        ]
    )


def _collect_connection_schemas(
    connection: duckdb.DuckDBPyConnection,
    schemas: Sequence[str],
) -> dict[tuple[str, str], dict[str, str]]:
    if not schemas:
        return {}
    schema_list_sql = ", ".join("'" + name.replace("'", "''") + "'" for name in schemas)
    rows = connection.execute(
        f"SELECT schema_name, table_name, column_name, data_type FROM duckdb_columns() "
        f"WHERE NOT internal AND schema_name IN ({schema_list_sql}) ORDER BY schema_name, table_name, column_index"
    ).fetchall()
    table_columns: dict[tuple[str, str], dict[str, str]] = defaultdict(dict)
    for schema_name, table_name, column_name, data_type in rows:
        table_columns[(str(schema_name), str(table_name))][str(column_name)] = str(data_type)
    return dict(table_columns)


def collect_lake_schemas(
    root_dir: Path | str | None = None,
    *,
    schemas: Sequence[str] = DEFAULT_AUDIT_SCHEMAS,
    snapshot: str | None = None,
) -> dict[tuple[str, str], dict[str, str]]:
    """Inspect Parquet view schemas registered in DuckDB for the selected lake layers."""
    if not schemas:
        return {}
    with connect_lake(root_dir, snapshot=snapshot) as connection:
        return _collect_connection_schemas(connection, schemas)


def audit_lake_vocabulary(
    root_dir: Path | str | None = None,
    vocabulary_path: Path | str | None = None,
    *,
    schemas: Sequence[str] = DEFAULT_AUDIT_SCHEMAS,
    snapshot: str | None = None,
    check_stale_baseline: bool = True,
) -> VocabularyAuditReport:
    """Audit the schemas of an on-disk lake against `catalog/vocabulary.yml`."""
    vocab = load_vocabulary(vocabulary_path)
    table_columns = collect_lake_schemas(root_dir, schemas=schemas, snapshot=snapshot)
    return audit_schemas(table_columns, vocab, check_stale_baseline=check_stale_baseline)


def format_audit_report(report: VocabularyAuditReport, *, as_json: bool = False) -> str:
    """Format a VocabularyAuditReport as human-readable text or JSON."""
    counts_by_category = {
        category: sum(1 for item in report.findings if item.category == category) for category in ALL_FINDING_CATEGORIES
    }
    if as_json:
        return json.dumps(
            {
                "passed": report.passed,
                "tables_audited": report.tables_audited,
                "columns_audited": report.columns_audited,
                "counts": counts_by_category,
                "unexpected": [{"category": f.category, "key": f.key, "detail": f.detail} for f in report.unexpected],
                "baseline": [{"category": f.category, "key": f.key, "detail": f.detail} for f in report.baseline],
                "stale_baseline": list(report.stale_baseline),
            },
            indent=2,
        )

    lines = [
        (
            f"Vocabulary audit: {report.tables_audited} item(s), {report.columns_audited} field(s) "
            f"[homographs={counts_by_category['homographs']}, bare={counts_by_category['bare_homographs']}, "
            f"abbreviations={counts_by_category['abbreviation_drift']}, type_drift={counts_by_category['type_drift']}, "
            f"time_boundary={counts_by_category['time_boundary_violations']}, "
            f"retired={counts_by_category['retired_terms']}, "
            f"unit_suffix={counts_by_category['unit_suffix_violations']}]"
        ),
        (
            f"Unexpected: {len(report.unexpected)}, Baseline: {len(report.baseline)}, "
            f"Stale baseline: {len(report.stale_baseline)}"
        ),
    ]
    if report.unexpected:
        lines.append("Unexpected violations:")
        lines.extend(f"  - [{f.category}] {f.key}: {f.detail}" for f in report.unexpected)
    if report.stale_baseline:
        lines.append("Stale baseline entries (fixed; remove from catalog/vocabulary.yml):")
        lines.extend(f"  - {stale}" for stale in report.stale_baseline)
    return "\n".join(lines)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m nfl_lake.platform.vocabulary",
        description="Audit lake schemas and Python models against catalog/vocabulary.yml.",
    )
    parser.add_argument("--root", default=None, help="Lake directory (defaults to NFL_LAKE_ROOT or data)")
    parser.add_argument("--snapshot", default=None, help="Published snapshot ID to inspect")
    parser.add_argument("--vocabulary", default=None, help="Path to vocabulary.yml")
    parser.add_argument("--schemas", default=None, help="Comma-separated schemas to inspect")
    parser.add_argument("--code", action="store_true", help="Audit Python AST model classes in nfl_lake/")
    parser.add_argument("--tokens", action="store_true", help="Print column token frequency discovery report")
    parser.add_argument("--include-pass-through", action="store_true", help="Include pass_through_tables in --tokens")
    parser.add_argument("--max-rare", type=int, default=2, help="Maximum count treated as rare in --tokens")
    parser.add_argument("--json", action="store_true", help="Print JSON output")
    args = parser.parse_args(argv)

    selected_schemas = (
        tuple(part.strip() for part in args.schemas.split(",") if part.strip())
        if args.schemas is not None
        else DEFAULT_AUDIT_SCHEMAS
    )

    try:
        vocab = load_vocabulary(args.vocabulary)
        if args.tokens:
            table_columns = collect_lake_schemas(args.root, schemas=selected_schemas, snapshot=args.snapshot)
            token_report = analyze_schema_tokens(
                table_columns,
                vocab,
                max_rare_count=args.max_rare,
                include_pass_through=args.include_pass_through,
            )
            print(format_token_report(token_report, as_json=args.json))
            return 0

        if args.code and args.root is None and args.snapshot is None and args.schemas is None:
            report = audit_python_models(vocabulary=vocab)
        else:
            report = audit_lake_vocabulary(
                root_dir=args.root,
                vocabulary_path=args.vocabulary,
                schemas=selected_schemas,
                snapshot=args.snapshot,
            )
            if args.code:
                report = merge_audit_reports(report, audit_python_models(vocabulary=vocab))
    except (FileNotFoundError, ValueError) as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 1

    print(format_audit_report(report, as_json=args.json))
    return 0 if report.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
