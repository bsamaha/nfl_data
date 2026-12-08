"""Single-source DraftKings Classic scoring rules from `catalog/draftkings.yml`.

Provides strict Pydantic validation of `catalog/draftkings.yml` together with DuckDB SQL
expression builders for Classic offense and DST scoring.
Edge-case behavior against the real lake is documented in `docs/DATA_VERIFICATION.md` Section 4.
"""

from __future__ import annotations

import math
import re
from collections.abc import Mapping, Sequence
from functools import lru_cache
from pathlib import Path

import duckdb
import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

DEFAULT_DRAFTKINGS_PATH = Path(__file__).resolve().parent.parent.parent / "catalog" / "draftkings.yml"
DEFAULT_DRAFTKINGS_MACROS_PATH = Path(__file__).resolve().parent.parent.parent / "catalog" / "draftkings_macros.sql"

_SINGLE_PA_PATTERN = re.compile(r"^(\d+)$")
_RANGE_PA_PATTERN = re.compile(r"^(\d+)-(\d+)$")
_OPEN_PA_PATTERN = re.compile(r"^(\d+)\+$")


class _StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class YardageBonus(_StrictModel):
    threshold: int = Field(ge=0)
    points: float


class OffenseScoringRules(_StrictModel):
    passing_yards: float
    passing_tds: float
    passing_300_yards_bonus: YardageBonus
    passing_interceptions: float
    rushing_yards: float
    rushing_tds: float
    rushing_100_yards_bonus: YardageBonus
    receiving_yards: float
    receiving_tds: float
    receiving_100_yards_bonus: YardageBonus
    receptions: float
    fumbles_lost: float
    two_point_conversions: float
    return_tds: float
    offensive_fumble_recovery_tds: float


class PointsAllowedBracket(_StrictModel):
    """Parsed inclusive points-allowed range (`high=None` means `low+`)."""

    low: int
    high: int | None
    points: float


def _parse_bracket_key(key: str, points: float) -> PointsAllowedBracket:
    if match := _SINGLE_PA_PATTERN.fullmatch(key):
        bound = int(match.group(1))
        return PointsAllowedBracket(low=bound, high=bound, points=points)
    if match := _RANGE_PA_PATTERN.fullmatch(key):
        low, high = int(match.group(1)), int(match.group(2))
        if high < low:
            raise ValueError(f"points_allowed_brackets range {key!r} has high < low")
        return PointsAllowedBracket(low=low, high=high, points=points)
    if match := _OPEN_PA_PATTERN.fullmatch(key):
        return PointsAllowedBracket(low=int(match.group(1)), high=None, points=points)
    raise ValueError(f"invalid points_allowed_brackets key {key!r}")


class DstScoringRules(_StrictModel):
    sacks: float
    interceptions: float
    fumble_recoveries: float
    safeties: float
    defensive_tds: float
    blocked_kicks: float
    kick_punt_return_tds: float
    two_point_returns: float
    points_allowed_brackets: dict[str, float]

    def parsed_brackets(self) -> tuple[PointsAllowedBracket, ...]:
        """Return validated points-allowed brackets in ascending order."""
        return tuple(
            sorted(
                (_parse_bracket_key(key, points) for key, points in self.points_allowed_brackets.items()),
                key=lambda bracket: (bracket.low, math.inf if bracket.high is None else bracket.high),
            )
        )

    @model_validator(mode="after")
    def _validate_points_allowed_brackets(self) -> DstScoringRules:
        if not self.points_allowed_brackets:
            raise ValueError("points_allowed_brackets must not be empty")
        parsed = self.parsed_brackets()
        expected_low = 0
        for index, bracket in enumerate(parsed):
            if bracket.low != expected_low:
                raise ValueError(
                    f"points_allowed_brackets must be contiguous starting at 0; expected {expected_low}, got {bracket.low}"
                )
            is_last = index == len(parsed) - 1
            if bracket.high is None:
                if not is_last:
                    raise ValueError("unbounded points_allowed_brackets entry must be the highest bracket")
            else:
                if is_last:
                    raise ValueError("highest points_allowed_brackets entry must be unbounded (e.g. '35+')")
                expected_low = bracket.high + 1
        return self


class DraftKingsRules(_StrictModel):
    offense: OffenseScoringRules
    dst: DstScoringRules


@lru_cache(maxsize=1)
def _load_default_rules() -> DraftKingsRules:
    return DraftKingsRules.model_validate(yaml.safe_load(DEFAULT_DRAFTKINGS_PATH.read_text(encoding="utf-8")))


def load_draftkings_rules(path: Path | str | None = None) -> DraftKingsRules:
    """Load and strictly validate DraftKings rules from `path` or `DEFAULT_DRAFTKINGS_PATH`."""
    if path is None:
        return _load_default_rules()
    return DraftKingsRules.model_validate(yaml.safe_load(Path(path).read_text(encoding="utf-8")))


_OFFENSE_COL_MAP = {
    "passing_yards": "passing_yards",
    "passing_tds": "passing_tds",
    "passing_interceptions": "passing_interceptions",
    "rushing_yards": "rushing_yards",
    "rushing_tds": "rushing_tds",
    "receiving_yards": "receiving_yards",
    "receiving_tds": "receiving_tds",
    "receptions": "receptions",
    "fumbles_lost": "fumbles_lost_total",
    "two_point_conversions": "",
    "return_tds": "special_teams_tds",
    "offensive_fumble_recovery_tds": "offensive_fumble_recovery_tds",
}
_DST_COL_MAP = {
    "sacks": "team_def_sacks",
    "interceptions": "def_interceptions",
    "fumble_recoveries": "fumble_recovery_opp",
    "safeties": "def_safeties",
    "defensive_tds": "",
    "blocked_kicks": "",
    "kick_punt_return_tds": "special_teams_tds",
    "two_point_returns": "def_2pt_made",
}
_OFFENSE_BONUSES = (
    ("passing_yards", "passing_300_yards_bonus"),
    ("rushing_yards", "rushing_100_yards_bonus"),
    ("receiving_yards", "receiving_100_yards_bonus"),
)


def _col_prefix(alias: str) -> str:
    cleaned = alias.strip().rstrip(".")
    return f"{cleaned}." if cleaned else ""


def _sql_double(value: float) -> str:
    return f"CAST({float(value)!r} AS DOUBLE)"


def _sql_col(prefix: str, column: str) -> str:
    return f"CAST(coalesce({prefix}{column}, 0) AS DOUBLE)"


def _sum_sql(parts: Sequence[str], *, indent: str | None = None, close_indent: str = "") -> str:
    if indent is None:
        return "(" + " + ".join(parts) + ")"
    return f"(\n{indent}" + f"\n{indent}+ ".join(parts) + f"\n{close_indent})"


def _yardage_bonus_sql(yards_expr: str, bonus: YardageBonus, *, indent: str | None = None) -> str:
    case_head = f"CASE WHEN {yards_expr} >= {bonus.threshold}"
    case_tail = f"THEN {_sql_double(bonus.points)} ELSE {_sql_double(0.0)} END"
    if indent is None:
        return f"({case_head} {case_tail})"
    inner = f"{indent}    "
    return f"(\n{inner}{case_head}\n{inner}{case_tail}\n{indent})"


def _points_allowed_case_sql(pa_expr: str, dst: DstScoringRules, *, indent: str | None = None) -> str:
    null_guard = f"{pa_expr} IS NULL OR NOT isfinite(CAST({pa_expr} AS DOUBLE)) OR {pa_expr} < 0"
    clauses = []
    for bracket in dst.parsed_brackets():
        if bracket.high is None:
            cond = f"{pa_expr} >= {bracket.low}"
        elif bracket.low == bracket.high:
            cond = f"{pa_expr} = {bracket.low}"
        else:
            cond = f"{pa_expr} BETWEEN {bracket.low} AND {bracket.high}"
        clauses.append(f"WHEN {cond} THEN {_sql_double(bracket.points)}")
    if indent is None:
        head = f"WHEN {null_guard} THEN CAST(NULL AS DOUBLE)"
        return "(CASE " + " ".join((head, *clauses, "ELSE CAST(NULL AS DOUBLE)")) + " END)"
    inner, cont = f"{indent}    ", f"{indent}        "
    when_lines = [
        f"{inner}CASE",
        f"{cont}WHEN {pa_expr} IS NULL",
        f"{cont}    OR NOT isfinite(CAST({pa_expr} AS DOUBLE))",
        f"{cont}    OR {pa_expr} < 0",
        f"{cont}THEN CAST(NULL AS DOUBLE)",
        *(f"{cont}{c}" for c in clauses),
        f"{cont}ELSE CAST(NULL AS DOUBLE)",
        f"{inner}END",
    ]
    return "(\n" + "\n".join(when_lines) + f"\n{indent})"


def _weighted_sum_sql(
    rules_section: object,
    fields: Sequence[str],
    exprs: Mapping[str, str],
    *extra_terms: str,
    indent: str | None = None,
) -> str:
    terms = [f"{_sql_double(getattr(rules_section, field))} * {exprs[field]}" for field in fields]
    return _sum_sql([*terms, *extra_terms], indent=indent)


def _offense_exprs(p: str, *, indent: str | None = None, close_indent: str = "") -> dict[str, str]:
    two_pts = [
        _sql_col(p, c) for c in ("passing_2pt_conversions", "rushing_2pt_conversions", "receiving_2pt_conversions")
    ]
    return {
        f: _sum_sql(two_pts, indent=indent, close_indent=close_indent) if not col else _sql_col(p, col)
        for f, col in _OFFENSE_COL_MAP.items()
    }


def _defense_fumble_return_tds_sql(p: str, *, indent: str | None = None) -> str:
    a, b = _sql_col(p, "fumble_recovery_tds"), _sql_col(p, "offensive_fumble_recovery_tds")
    if indent is None:
        return f"({a} - {b})"
    inner = f"{indent}    "
    return f"(\n{inner}{a}\n{inner}- {b}\n{indent})"


def _dst_exprs(p: str, *, indent: str | None = None, close_indent: str = "") -> dict[str, str]:
    blocks = [_sql_col(p, c) for c in ("def_punt_blocks", "def_pat_blocks", "def_fg_blocks")]
    return {
        "points_allowed": f"{p}points_allowed_excluding_offense",
        **{f: _sql_col(p, col) for f, col in _DST_COL_MAP.items() if col},
        "defensive_tds": _sum_sql(
            [_sql_col(p, "def_tds"), _defense_fumble_return_tds_sql(p, indent=indent)],
            indent=indent,
            close_indent=close_indent,
        ),
        "blocked_kicks": _sum_sql(blocks, indent=indent, close_indent=close_indent),
    }


def offense_points_sql(rules: DraftKingsRules | None = None, *, alias: str = "") -> str:
    """DuckDB SQL expression for DraftKings offensive player points using `DOUBLE` arithmetic."""
    o = (_load_default_rules() if rules is None else rules).offense
    exprs = _offense_exprs(_col_prefix(alias))
    bonuses = [_yardage_bonus_sql(exprs[col], getattr(o, bonus)) for col, bonus in _OFFENSE_BONUSES]
    return _weighted_sum_sql(o, tuple(_OFFENSE_COL_MAP), exprs, *bonuses)


def dst_touchdowns_sql(*, alias: str = "") -> str:
    """DuckDB SQL expression for the touchdowns a DraftKings DST scores: defensive, fumble return and kick or punt
    return touchdowns (`DOUBLE`)."""
    p = _col_prefix(alias)
    return f"({_sql_col(p, 'def_tds')} + {_defense_fumble_return_tds_sql(p)} + {_sql_col(p, 'special_teams_tds')})"


def dst_points_sql(rules: DraftKingsRules | None = None, *, alias: str = "") -> str:
    """DuckDB SQL expression for DraftKings DST points (`NULL` when `points_allowed_excluding_offense` is NULL, non-finite, or negative)."""
    d = (_load_default_rules() if rules is None else rules).dst
    exprs = _dst_exprs(_col_prefix(alias))
    return _weighted_sum_sql(d, tuple(_DST_COL_MAP), exprs, _points_allowed_case_sql(exprs["points_allowed"], d))


def _macro_sql(header: str, items: Sequence[str], suffix: str) -> str:
    return f"CREATE OR REPLACE MACRO {header}(\n" + ",\n".join(f"    {item}" for item in items) + f"\n){suffix};"


def generate_draftkings_macros_sql(rules: DraftKingsRules | None = None) -> str:
    """Compile DuckDB SQL macros from `DraftKingsRules` matching `offense_points_sql`/`dst_points_sql`."""
    resolved = _load_default_rules() if rules is None else rules
    o, d = resolved.offense, resolved.dst
    off_fields, dst_fields = tuple(_OFFENSE_COL_MAP), tuple(_DST_COL_MAP)
    off_exprs = {f: _sql_col("", f) for f in off_fields}
    dst_exprs = {"points_allowed": "points_allowed", **{f: _sql_col("", f) for f in dst_fields}}
    pg_exprs = _offense_exprs("pg.", indent="        ", close_indent="    ")
    tg_exprs = _dst_exprs("tg.", indent="        ", close_indent="    ")
    off_bonuses = [_yardage_bonus_sql(off_exprs[c], getattr(o, b), indent="    ") for c, b in _OFFENSE_BONUSES]
    macros = (
        _macro_sql(
            "dk_offense_points",
            off_fields,
            f" AS {_weighted_sum_sql(o, off_fields, off_exprs, *off_bonuses, indent='    ')}",
        ),
        _macro_sql(
            "dk_dst_touchdowns",
            ("defensive_tds", "kick_punt_return_tds"),
            f" AS {_sum_sql([_sql_col('', 'defensive_tds'), _sql_col('', 'kick_punt_return_tds')], indent='    ')}",
        ),
        _macro_sql(
            "dk_dst_points",
            ("points_allowed", *dst_fields),
            f" AS {_weighted_sum_sql(d, dst_fields, dst_exprs, _points_allowed_case_sql('points_allowed', d, indent='    '), indent='    ')}",
        ),
        _macro_sql(
            "dk_offense_points_row(pg) AS dk_offense_points",
            [f"pg.{col}" if col else pg_exprs[f] for f, col in _OFFENSE_COL_MAP.items()],
            "",
        ),
        _macro_sql(
            "dk_dst_touchdowns_row(tg) AS dk_dst_touchdowns",
            (tg_exprs["defensive_tds"], "tg.special_teams_tds"),
            "",
        ),
        _macro_sql(
            "dk_dst_points_row(tg) AS dk_dst_points",
            [
                "tg.points_allowed_excluding_offense",
                *(f"tg.{col}" if col else tg_exprs[f] for f, col in _DST_COL_MAP.items()),
            ],
            "",
        ),
    )
    return "\n\n".join(macros) + "\n"


def register_draftkings_macros(
    connection: duckdb.DuckDBPyConnection,
    rules: DraftKingsRules | None = None,
) -> None:
    """Register DraftKings Classic DuckDB SQL macros on `connection`."""
    sql = (
        DEFAULT_DRAFTKINGS_MACROS_PATH.read_text(encoding="utf-8")
        if rules is None
        else generate_draftkings_macros_sql(rules)
    )
    connection.execute(sql)
