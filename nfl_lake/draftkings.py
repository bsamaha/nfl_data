"""Single-source DraftKings scoring and contest rules from `catalog/draftkings.yml`.

Provides strict Pydantic validation of `catalog/draftkings.yml` together with DuckDB SQL
expression builders for Classic offense, Classic/Showdown DST, and Showdown kicker scoring.
Edge-case behavior against the real lake is documented in `docs/DATA_VERIFICATION.md` Section 4.
"""

from __future__ import annotations

import math
import re
from functools import lru_cache
from pathlib import Path

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

DEFAULT_DRAFTKINGS_PATH = Path(__file__).resolve().parent.parent / "catalog" / "draftkings.yml"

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
        low = int(match.group(1))
        high = int(match.group(2))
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
    points_allowed_excludes: tuple[str, ...]

    @model_validator(mode="after")
    def _validate_points_allowed_brackets(self) -> DstScoringRules:
        if not self.points_allowed_brackets:
            raise ValueError("points_allowed_brackets must not be empty")
        parsed = sorted(
            (_parse_bracket_key(key, points) for key, points in self.points_allowed_brackets.items()),
            key=lambda bracket: (bracket.low, math.inf if bracket.high is None else bracket.high),
        )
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

    def parsed_brackets(self) -> tuple[PointsAllowedBracket, ...]:
        """Return validated points-allowed brackets in ascending order."""
        return tuple(
            sorted(
                (_parse_bracket_key(key, points) for key, points in self.points_allowed_brackets.items()),
                key=lambda bracket: (bracket.low, math.inf if bracket.high is None else bracket.high),
            )
        )


class KickerScoringRules(_StrictModel):
    fg_0_39: float
    fg_40_49: float
    fg_50_plus: float
    pat_made: float


class ClassicFormatRules(_StrictModel):
    salary_cap: int = Field(gt=0)
    lineup_slots: dict[str, int]
    min_nfl_games: int = Field(ge=1)
    flex_positions: tuple[str, ...]


class CaptainMultiplier(_StrictModel):
    points: float = Field(gt=0)
    salary: float = Field(gt=0)


class ShowdownFormatRules(_StrictModel):
    salary_cap: int = Field(gt=0)
    captain_multiplier: CaptainMultiplier
    lineup_slots: dict[str, int]
    flex_positions: tuple[str, ...]


class BestBallDraftLimits(_StrictModel):
    min_nfl_teams: int = Field(ge=1)
    position_caps: dict[str, int]
    auto_draft_position_caps: dict[str, int]


class BestBallFormatRules(_StrictModel):
    roster_size: int = Field(gt=0)
    starter_slots: dict[str, int]
    flex_positions: tuple[str, ...]
    rounds: dict[int, tuple[int, ...]]
    advancement: str
    tie_breakers: tuple[str, ...]
    draft_limits: BestBallDraftLimits

    @model_validator(mode="after")
    def _validate_rounds(self) -> BestBallFormatRules:
        if not self.rounds:
            raise ValueError("bestball rounds must not be empty")
        seen_weeks: set[int] = set()
        for round_number, weeks in self.rounds.items():
            if round_number < 1:
                raise ValueError(f"bestball round number must be >= 1, got {round_number}")
            if not weeks:
                raise ValueError(f"bestball round {round_number} must list at least one week")
            for week in weeks:
                if not 1 <= week <= 18:
                    raise ValueError(f"bestball week must be between 1 and 18, got {week}")
                if week in seen_weeks:
                    raise ValueError(f"week {week} appears in multiple bestball rounds")
                seen_weeks.add(week)
        return self


class ContestFormatsRules(_StrictModel):
    classic: ClassicFormatRules
    showdown: ShowdownFormatRules
    bestball: BestBallFormatRules


class DraftKingsRules(_StrictModel):
    offense: OffenseScoringRules
    dst: DstScoringRules
    kicker: KickerScoringRules
    contest_formats: ContestFormatsRules


@lru_cache(maxsize=1)
def _load_default_rules() -> DraftKingsRules:
    return DraftKingsRules.model_validate(yaml.safe_load(DEFAULT_DRAFTKINGS_PATH.read_text(encoding="utf-8")))


def load_draftkings_rules(path: Path | str | None = None) -> DraftKingsRules:
    """Load and strictly validate DraftKings rules from `path` or `DEFAULT_DRAFTKINGS_PATH`."""
    if path is None:
        return _load_default_rules()
    return DraftKingsRules.model_validate(yaml.safe_load(Path(path).read_text(encoding="utf-8")))


def _resolve_rules(rules: DraftKingsRules | None) -> DraftKingsRules:
    return _load_default_rules() if rules is None else rules


def _col_prefix(alias: str) -> str:
    cleaned = alias.strip().rstrip(".")
    return f"{cleaned}." if cleaned else ""


def _sql_double(value: float) -> str:
    return f"CAST({float(value)!r} AS DOUBLE)"


def _sql_col(prefix: str, column: str) -> str:
    return f"CAST(coalesce({prefix}{column}, 0) AS DOUBLE)"


def offense_points_sql(rules: DraftKingsRules | None = None, *, alias: str = "") -> str:
    """DuckDB SQL expression for DraftKings offensive player points using `DOUBLE` arithmetic."""
    o = _resolve_rules(rules).offense
    p = _col_prefix(alias)
    pass_yds = _sql_col(p, "passing_yards")
    rush_yds = _sql_col(p, "rushing_yards")
    rec_yds = _sql_col(p, "receiving_yards")
    two_pts = (
        f"({_sql_col(p, 'passing_2pt_conversions')} + {_sql_col(p, 'rushing_2pt_conversions')} "
        f"+ {_sql_col(p, 'receiving_2pt_conversions')})"
    )
    pass_bonus = (
        f"(CASE WHEN {pass_yds} >= {o.passing_300_yards_bonus.threshold} "
        f"THEN {_sql_double(o.passing_300_yards_bonus.points)} ELSE {_sql_double(0.0)} END)"
    )
    rush_bonus = (
        f"(CASE WHEN {rush_yds} >= {o.rushing_100_yards_bonus.threshold} "
        f"THEN {_sql_double(o.rushing_100_yards_bonus.points)} ELSE {_sql_double(0.0)} END)"
    )
    rec_bonus = (
        f"(CASE WHEN {rec_yds} >= {o.receiving_100_yards_bonus.threshold} "
        f"THEN {_sql_double(o.receiving_100_yards_bonus.points)} ELSE {_sql_double(0.0)} END)"
    )
    return (
        f"({_sql_double(o.passing_yards)} * {pass_yds}"
        f" + {_sql_double(o.passing_tds)} * {_sql_col(p, 'passing_tds')}"
        f" + {pass_bonus}"
        f" + {_sql_double(o.passing_interceptions)} * {_sql_col(p, 'passing_interceptions')}"
        f" + {_sql_double(o.rushing_yards)} * {rush_yds}"
        f" + {_sql_double(o.rushing_tds)} * {_sql_col(p, 'rushing_tds')}"
        f" + {rush_bonus}"
        f" + {_sql_double(o.receiving_yards)} * {rec_yds}"
        f" + {_sql_double(o.receiving_tds)} * {_sql_col(p, 'receiving_tds')}"
        f" + {rec_bonus}"
        f" + {_sql_double(o.receptions)} * {_sql_col(p, 'receptions')}"
        f" + {_sql_double(o.fumbles_lost)} * {_sql_col(p, 'fumbles_lost_total')}"
        f" + {_sql_double(o.two_point_conversions)} * {two_pts}"
        f" + {_sql_double(o.return_tds)} * {_sql_col(p, 'special_teams_tds')}"
        f" + {_sql_double(o.offensive_fumble_recovery_tds)} * {_sql_col(p, 'offensive_fumble_recovery_tds')})"
    )


def kicker_points_sql(rules: DraftKingsRules | None = None, *, alias: str = "") -> str:
    """DuckDB SQL expression for DraftKings Showdown kicker points using `DOUBLE` arithmetic."""
    k = _resolve_rules(rules).kicker
    p = _col_prefix(alias)
    fg_0_39 = f"({_sql_col(p, 'fg_made_0_19')} + {_sql_col(p, 'fg_made_20_29')} + {_sql_col(p, 'fg_made_30_39')})"
    fg_40_49 = _sql_col(p, "fg_made_40_49")
    fg_50_plus = f"({_sql_col(p, 'fg_made_50_59')} + {_sql_col(p, 'fg_made_60_')})"
    return (
        f"({_sql_double(k.fg_0_39)} * {fg_0_39}"
        f" + {_sql_double(k.fg_40_49)} * {fg_40_49}"
        f" + {_sql_double(k.fg_50_plus)} * {fg_50_plus}"
        f" + {_sql_double(k.pat_made)} * {_sql_col(p, 'pat_made')})"
    )


def dst_points_sql(
    rules: DraftKingsRules | None = None,
    *,
    alias: str = "",
    offensive_fumble_recovery_tds_expr: str | None = None,
) -> str:
    """DuckDB SQL expression for DraftKings DST points (`NULL` when `points_allowed_excluding_offense` is NULL, non-finite, or negative)."""
    d = _resolve_rules(rules).dst
    p = _col_prefix(alias)
    pa_col = f"{p}points_allowed_excluding_offense"
    off_fr_expr = (
        f"{p}offensive_fumble_recovery_tds"
        if offensive_fumble_recovery_tds_expr is None
        else offensive_fumble_recovery_tds_expr
    )
    dst_fr_tds = f"({_sql_col(p, 'fumble_recovery_tds')} - CAST(coalesce({off_fr_expr}, 0) AS DOUBLE))"
    blocked_kicks = (
        f"({_sql_col(p, 'def_punt_blocks')} + {_sql_col(p, 'def_pat_blocks')} + {_sql_col(p, 'def_fg_blocks')})"
    )
    bracket_clauses = [
        f"WHEN {pa_col} IS NULL OR NOT isfinite(CAST({pa_col} AS DOUBLE)) OR {pa_col} < 0 THEN CAST(NULL AS DOUBLE)"
    ]
    for bracket in d.parsed_brackets():
        if bracket.high is None:
            bracket_clauses.append(f"WHEN {pa_col} >= {bracket.low} THEN {_sql_double(bracket.points)}")
        elif bracket.low == bracket.high:
            bracket_clauses.append(f"WHEN {pa_col} = {bracket.low} THEN {_sql_double(bracket.points)}")
        else:
            bracket_clauses.append(
                f"WHEN {pa_col} BETWEEN {bracket.low} AND {bracket.high} THEN {_sql_double(bracket.points)}"
            )
    bracket_clauses.append("ELSE CAST(NULL AS DOUBLE)")
    pa_case = "(CASE " + " ".join(bracket_clauses) + " END)"
    return (
        f"({_sql_double(d.sacks)} * {_sql_col(p, 'team_def_sacks')}"
        f" + {_sql_double(d.interceptions)} * {_sql_col(p, 'def_interceptions')}"
        f" + {_sql_double(d.fumble_recoveries)} * {_sql_col(p, 'fumble_recovery_opp')}"
        f" + {_sql_double(d.safeties)} * {_sql_col(p, 'def_safeties')}"
        f" + {_sql_double(d.defensive_tds)} * ({_sql_col(p, 'def_tds')} + {dst_fr_tds})"
        f" + {_sql_double(d.blocked_kicks)} * {blocked_kicks}"
        f" + {_sql_double(d.kick_punt_return_tds)} * {_sql_col(p, 'special_teams_tds')}"
        f" + {_sql_double(d.two_point_returns)} * {_sql_col(p, 'def_2pt_made')}"
        f" + {pa_case})"
    )
