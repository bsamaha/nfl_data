"""Single-source DraftKings Classic scoring rules from `catalog/draftkings.yml`.

Provides strict Pydantic validation of `catalog/draftkings.yml` together with DuckDB SQL
expression builders for Classic offense and DST scoring.
Edge-case behavior against the real lake is documented in `docs/DATA_VERIFICATION.md` Section 4.
"""

from __future__ import annotations

import math
import re
from collections.abc import Sequence
from functools import lru_cache
from pathlib import Path

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

DEFAULT_DRAFTKINGS_PATH = Path(__file__).resolve().parent.parent.parent / "catalog" / "draftkings.yml"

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


def _col_prefix(alias: str) -> str:
    cleaned = alias.strip().rstrip(".")
    return f"{cleaned}." if cleaned else ""


def _sql_double(value: float) -> str:
    return f"CAST({float(value)!r} AS DOUBLE)"


def _sql_col(prefix: str, column: str) -> str:
    return f"CAST(coalesce({prefix}{column}, 0) AS DOUBLE)"


def _yardage_bonus_sql(yards_expr: str, bonus: YardageBonus) -> str:
    return f"(CASE WHEN {yards_expr} >= {bonus.threshold} THEN {_sql_double(bonus.points)} ELSE {_sql_double(0.0)} END)"


def _weighted_sum_sql(terms: Sequence[tuple[float, str]]) -> str:
    return "(" + " + ".join(f"{_sql_double(weight)} * {expr}" for weight, expr in terms) + ")"


def offense_points_sql(rules: DraftKingsRules | None = None, *, alias: str = "") -> str:
    """DuckDB SQL expression for DraftKings offensive player points using `DOUBLE` arithmetic."""
    o = (_load_default_rules() if rules is None else rules).offense
    p = _col_prefix(alias)
    pass_yds, rush_yds, rec_yds = (
        _sql_col(p, "passing_yards"),
        _sql_col(p, "rushing_yards"),
        _sql_col(p, "receiving_yards"),
    )
    two_pts = f"({_sql_col(p, 'passing_2pt_conversions')} + {_sql_col(p, 'rushing_2pt_conversions')} + {_sql_col(p, 'receiving_2pt_conversions')})"
    base = _weighted_sum_sql(
        (
            (o.passing_yards, pass_yds),
            (o.passing_tds, _sql_col(p, "passing_tds")),
            (o.passing_interceptions, _sql_col(p, "passing_interceptions")),
            (o.rushing_yards, rush_yds),
            (o.rushing_tds, _sql_col(p, "rushing_tds")),
            (o.receiving_yards, rec_yds),
            (o.receiving_tds, _sql_col(p, "receiving_tds")),
            (o.receptions, _sql_col(p, "receptions")),
            (o.fumbles_lost, _sql_col(p, "fumbles_lost_total")),
            (o.two_point_conversions, two_pts),
            (o.return_tds, _sql_col(p, "special_teams_tds")),
            (o.offensive_fumble_recovery_tds, _sql_col(p, "offensive_fumble_recovery_tds")),
        )
    )
    bonuses = " + ".join(
        (
            _yardage_bonus_sql(pass_yds, o.passing_300_yards_bonus),
            _yardage_bonus_sql(rush_yds, o.rushing_100_yards_bonus),
            _yardage_bonus_sql(rec_yds, o.receiving_100_yards_bonus),
        )
    )
    return f"({base[1:-1]} + {bonuses})"


def _defense_fumble_return_tds_sql(p: str) -> str:
    return f"({_sql_col(p, 'fumble_recovery_tds')} - {_sql_col(p, 'offensive_fumble_recovery_tds')})"


def dst_touchdowns_sql(*, alias: str = "") -> str:
    """DuckDB SQL expression for the touchdowns a DraftKings DST scores: defensive, fumble return and kick or punt
    return touchdowns (`DOUBLE`)."""
    p = _col_prefix(alias)
    return f"({_sql_col(p, 'def_tds')} + {_defense_fumble_return_tds_sql(p)} + {_sql_col(p, 'special_teams_tds')})"


def dst_points_sql(rules: DraftKingsRules | None = None, *, alias: str = "") -> str:
    """DuckDB SQL expression for DraftKings DST points (`NULL` when `points_allowed_excluding_offense` is NULL, non-finite, or negative)."""
    d = (_load_default_rules() if rules is None else rules).dst
    p = _col_prefix(alias)
    pa_col = f"{p}points_allowed_excluding_offense"
    blocked_kicks = (
        f"({_sql_col(p, 'def_punt_blocks')} + {_sql_col(p, 'def_pat_blocks')} + {_sql_col(p, 'def_fg_blocks')})"
    )
    bracket_clauses = [
        f"WHEN {pa_col} IS NULL OR NOT isfinite(CAST({pa_col} AS DOUBLE)) OR {pa_col} < 0 THEN CAST(NULL AS DOUBLE)"
    ]
    for bracket in d.parsed_brackets():
        if bracket.high is None:
            cond = f"{pa_col} >= {bracket.low}"
        elif bracket.low == bracket.high:
            cond = f"{pa_col} = {bracket.low}"
        else:
            cond = f"{pa_col} BETWEEN {bracket.low} AND {bracket.high}"
        bracket_clauses.append(f"WHEN {cond} THEN {_sql_double(bracket.points)}")
    bracket_clauses.append("ELSE CAST(NULL AS DOUBLE)")
    pa_case = "(CASE " + " ".join(bracket_clauses) + " END)"
    weighted = _weighted_sum_sql(
        (
            (d.sacks, _sql_col(p, "team_def_sacks")),
            (d.interceptions, _sql_col(p, "def_interceptions")),
            (d.fumble_recoveries, _sql_col(p, "fumble_recovery_opp")),
            (d.safeties, _sql_col(p, "def_safeties")),
            (d.defensive_tds, f"({_sql_col(p, 'def_tds')} + {_defense_fumble_return_tds_sql(p)})"),
            (d.blocked_kicks, blocked_kicks),
            (d.kick_punt_return_tds, _sql_col(p, "special_teams_tds")),
            (d.two_point_returns, _sql_col(p, "def_2pt_made")),
        )
    )
    return f"({weighted[1:-1]} + {pa_case})"
