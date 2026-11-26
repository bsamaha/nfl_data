"""Single-source DraftKings scoring and contest rules from `catalog/draftkings.yml`.

Provides strict Pydantic validation of `catalog/draftkings.yml` together with Python scalar, Polars
`pl.Expr`, and DuckDB SQL expression builders for Classic offense, Classic/Showdown DST, Showdown
kicker, Showdown combined CPT/FLEX, and Best Ball scoring. Edge-case behavior against the real lake
is documented in `docs/DATA_VERIFICATION.md` Section 4.
"""

from __future__ import annotations

import math
import re
from collections.abc import Mapping
from decimal import Decimal
from functools import lru_cache
from pathlib import Path
from typing import Any

import polars as pl
import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

DEFAULT_DRAFTKINGS_PATH = Path(__file__).resolve().parent.parent / "catalog" / "draftkings.yml"

_SINGLE_PA_PATTERN = re.compile(r"^(\d+)$")
_RANGE_PA_PATTERN = re.compile(r"^(\d+)-(\d+)$")
_OPEN_PA_PATTERN = re.compile(r"^(\d+)\+$")


class _StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class YardageBonus(_StrictModel):
    """Yardage milestone bonus rule."""

    threshold: int = Field(ge=0)
    points: float


class OffenseScoringRules(_StrictModel):
    """DraftKings offensive player scoring weights (shared across Classic, Showdown, and Best Ball)."""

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
    """DraftKings team defense and special teams scoring weights and points-allowed brackets."""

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

    def points_allowed_score(self, points_allowed: float) -> float:
        """Look up bracket points for a finite, non-negative `points_allowed` value."""
        if not math.isfinite(points_allowed) or points_allowed < 0:
            raise ValueError(f"points_allowed must be finite and non-negative, got {points_allowed!r}")
        for bracket in self.parsed_brackets():
            if bracket.high is None:
                if points_allowed >= bracket.low:
                    return float(bracket.points)
            elif bracket.low <= points_allowed <= bracket.high:
                return float(bracket.points)
        raise ValueError(f"no points_allowed bracket matched {points_allowed!r}")


class KickerScoringRules(_StrictModel):
    """DraftKings Showdown kicker scoring weights."""

    fg_0_39: float
    fg_40_49: float
    fg_50_plus: float
    pat_made: float


class ClassicFormatRules(_StrictModel):
    """DraftKings NFL Classic contest settings."""

    salary_cap: int = Field(gt=0)
    lineup_slots: dict[str, int]
    min_nfl_games: int = Field(ge=1)
    flex_positions: tuple[str, ...]


class CaptainMultiplier(_StrictModel):
    """Showdown Captain points and salary multipliers."""

    points: float = Field(gt=0)
    salary: float = Field(gt=0)


class ShowdownFormatRules(_StrictModel):
    """DraftKings NFL Showdown Captain Mode contest settings."""

    salary_cap: int = Field(gt=0)
    captain_multiplier: CaptainMultiplier
    lineup_slots: dict[str, int]
    flex_positions: tuple[str, ...]


class BestBallDraftLimits(_StrictModel):
    """DraftKings NFL Best Ball draft roster constraints."""

    min_nfl_teams: int = Field(ge=1)
    position_caps: dict[str, int]
    auto_draft_position_caps: dict[str, int]


class BestBallFormatRules(_StrictModel):
    """DraftKings NFL Best Ball tournament rounds, scoring slots, and draft limits."""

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

    def round_for_week(self, week: float | Decimal | None, *, season_type: str | None = "REG") -> int | None:
        """Return the Best Ball tournament round (1-4) for a `REG` week, or `None` if excluded."""
        if season_type != "REG":
            return None
        normalized_week = _normalize_bestball_week(week)
        if normalized_week is None:
            return None
        for round_number, weeks in self.rounds.items():
            if normalized_week in weeks:
                return round_number
        return None


class ContestFormatsRules(_StrictModel):
    """All DraftKings NFL contest formats defined in `catalog/draftkings.yml`."""

    classic: ClassicFormatRules
    showdown: ShowdownFormatRules
    bestball: BestBallFormatRules


class DraftKingsRules(_StrictModel):
    """Complete validated representation of `catalog/draftkings.yml`."""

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


def _num(row: Mapping[str, Any], key: str) -> float:
    value = row.get(key)
    return 0.0 if value is None else float(value)


def _col_prefix(alias: str) -> str:
    cleaned = alias.strip().rstrip(".")
    return f"{cleaned}." if cleaned else ""


def _sql_double(value: float) -> str:
    return f"CAST({float(value)!r} AS DOUBLE)"


def _sql_col(prefix: str, column: str) -> str:
    return f"CAST(coalesce({prefix}{column}, 0) AS DOUBLE)"


def _pl_col(column: str) -> pl.Expr:
    return pl.col(column).fill_null(0).cast(pl.Float64)


def score_offense(row: Mapping[str, Any], rules: DraftKingsRules | None = None) -> float:
    """Compute DraftKings offensive player points from one `player_game`-shaped mapping."""
    o = _resolve_rules(rules).offense
    passing_yards = _num(row, "passing_yards")
    rushing_yards = _num(row, "rushing_yards")
    receiving_yards = _num(row, "receiving_yards")
    two_point_conversions = (
        _num(row, "passing_2pt_conversions")
        + _num(row, "rushing_2pt_conversions")
        + _num(row, "receiving_2pt_conversions")
    )
    return (
        o.passing_yards * passing_yards
        + o.passing_tds * _num(row, "passing_tds")
        + (float(o.passing_300_yards_bonus.points) if passing_yards >= o.passing_300_yards_bonus.threshold else 0.0)
        + o.passing_interceptions * _num(row, "passing_interceptions")
        + o.rushing_yards * rushing_yards
        + o.rushing_tds * _num(row, "rushing_tds")
        + (float(o.rushing_100_yards_bonus.points) if rushing_yards >= o.rushing_100_yards_bonus.threshold else 0.0)
        + o.receiving_yards * receiving_yards
        + o.receiving_tds * _num(row, "receiving_tds")
        + (
            float(o.receiving_100_yards_bonus.points)
            if receiving_yards >= o.receiving_100_yards_bonus.threshold
            else 0.0
        )
        + o.receptions * _num(row, "receptions")
        + o.fumbles_lost * _num(row, "fumbles_lost_total")
        + o.two_point_conversions * two_point_conversions
        + o.return_tds * _num(row, "special_teams_tds")
        + o.offensive_fumble_recovery_tds * _num(row, "offensive_fumble_recovery_tds")
    )


def score_kicker(row: Mapping[str, Any], rules: DraftKingsRules | None = None) -> float:
    """Compute DraftKings Showdown kicker points for any player row with kicking stats."""
    k = _resolve_rules(rules).kicker
    fg_0_39 = _num(row, "fg_made_0_19") + _num(row, "fg_made_20_29") + _num(row, "fg_made_30_39")
    fg_40_49 = _num(row, "fg_made_40_49")
    fg_50_plus = _num(row, "fg_made_50_59") + _num(row, "fg_made_60_")
    return k.fg_0_39 * fg_0_39 + k.fg_40_49 * fg_40_49 + k.fg_50_plus * fg_50_plus + k.pat_made * _num(row, "pat_made")


def score_dst(
    row: Mapping[str, Any],
    rules: DraftKingsRules | None = None,
    *,
    offensive_fumble_recovery_tds: int = 0,
) -> float | None:
    """Compute DraftKings DST points from one `team_game`-shaped mapping (`None` if unplayed).

    Uses `team_game.fumble_recovery_tds - offensive_fumble_recovery_tds` so defensive fumble-return TDs
    and kicking-unit special-teams fumble-recovery TDs both score without double-counting offensive
    fumble-recovery TDs (`docs/DATA_VERIFICATION.md` Section 4.2).
    """
    points_allowed = row.get("points_allowed_excluding_offense")
    if points_allowed is None:
        return None
    d = _resolve_rules(rules).dst
    dst_fumble_recovery_tds = _num(row, "fumble_recovery_tds") - float(offensive_fumble_recovery_tds)
    blocked_kicks = _num(row, "def_punt_blocks") + _num(row, "def_pat_blocks") + _num(row, "def_fg_blocks")
    return (
        d.sacks * _num(row, "def_sacks")
        + d.interceptions * _num(row, "def_interceptions")
        + d.fumble_recoveries * _num(row, "fumble_recovery_opp")
        + d.safeties * _num(row, "def_safeties")
        + d.defensive_tds * (_num(row, "def_tds") + dst_fumble_recovery_tds)
        + d.blocked_kicks * blocked_kicks
        + d.kick_punt_return_tds * _num(row, "special_teams_tds")
        + d.two_point_returns * _num(row, "def_2pt_made")
        + d.points_allowed_score(float(points_allowed))
    )


def score_showdown(
    row: Mapping[str, Any],
    rules: DraftKingsRules | None = None,
    *,
    is_captain: bool = False,
    is_dst: bool = False,
    offensive_fumble_recovery_tds: int = 0,
) -> float | None:
    """Compute DraftKings Showdown points (`offense + kicker` for players, `dst` for DST, `1.5x` CPT)."""
    resolved = _resolve_rules(rules)
    if is_dst:
        base = score_dst(row, resolved, offensive_fumble_recovery_tds=offensive_fumble_recovery_tds)
        if base is None:
            return None
    else:
        base = score_offense(row, resolved) + score_kicker(row, resolved)
    if is_captain:
        return base * float(resolved.contest_formats.showdown.captain_multiplier.points)
    return base


def _normalize_bestball_week(week: Any) -> int | None:
    if week is None or isinstance(week, bool):
        return None
    if isinstance(week, Decimal):
        if not week.is_finite() or week != week.to_integral_value():
            return None
        return int(week)
    if isinstance(week, float):
        if not math.isfinite(week) or not week.is_integer():
            return None
        return int(week)
    if isinstance(week, int):
        return week
    return None


def bestball_round_for_week(
    week: float | Decimal | None,
    rules: DraftKingsRules | None = None,
    *,
    season_type: str | None = "REG",
) -> int | None:
    """Return the Best Ball round (`1..4`) for a `REG` week (`None` for Week 18, postseason, or null season_type)."""
    return _resolve_rules(rules).contest_formats.bestball.round_for_week(week, season_type=season_type)


def score_bestball(row: Mapping[str, Any], rules: DraftKingsRules | None = None) -> float | None:
    """Compute DraftKings Best Ball offensive points (`None` outside `REG` tournament weeks `1..17`)."""
    resolved = _resolve_rules(rules)
    normalized_week = _normalize_bestball_week(row.get("week"))
    if normalized_week is None:
        return None
    if "season_type" in row:
        round_num = resolved.contest_formats.bestball.round_for_week(normalized_week, season_type=row["season_type"])
    else:
        round_num = resolved.contest_formats.bestball.round_for_week(normalized_week)
    if round_num is None:
        return None
    return score_offense(row, resolved)


def offense_points_expr(rules: DraftKingsRules | None = None) -> pl.Expr:
    """Polars expression for DraftKings offensive player points."""
    o = _resolve_rules(rules).offense
    pass_yds = _pl_col("passing_yards")
    rush_yds = _pl_col("rushing_yards")
    rec_yds = _pl_col("receiving_yards")
    two_pts = (
        _pl_col("passing_2pt_conversions") + _pl_col("rushing_2pt_conversions") + _pl_col("receiving_2pt_conversions")
    )
    pass_bonus = (
        pl.when(pass_yds >= o.passing_300_yards_bonus.threshold)
        .then(float(o.passing_300_yards_bonus.points))
        .otherwise(0.0)
    )
    rush_bonus = (
        pl.when(rush_yds >= o.rushing_100_yards_bonus.threshold)
        .then(float(o.rushing_100_yards_bonus.points))
        .otherwise(0.0)
    )
    rec_bonus = (
        pl.when(rec_yds >= o.receiving_100_yards_bonus.threshold)
        .then(float(o.receiving_100_yards_bonus.points))
        .otherwise(0.0)
    )
    return (
        float(o.passing_yards) * pass_yds
        + float(o.passing_tds) * _pl_col("passing_tds")
        + pass_bonus
        + float(o.passing_interceptions) * _pl_col("passing_interceptions")
        + float(o.rushing_yards) * rush_yds
        + float(o.rushing_tds) * _pl_col("rushing_tds")
        + rush_bonus
        + float(o.receiving_yards) * rec_yds
        + float(o.receiving_tds) * _pl_col("receiving_tds")
        + rec_bonus
        + float(o.receptions) * _pl_col("receptions")
        + float(o.fumbles_lost) * _pl_col("fumbles_lost_total")
        + float(o.two_point_conversions) * two_pts
        + float(o.return_tds) * _pl_col("special_teams_tds")
        + float(o.offensive_fumble_recovery_tds) * _pl_col("offensive_fumble_recovery_tds")
    )


def kicker_points_expr(rules: DraftKingsRules | None = None) -> pl.Expr:
    """Polars expression for DraftKings Showdown kicker points (not gated on `roster_position`)."""
    k = _resolve_rules(rules).kicker
    fg_0_39 = _pl_col("fg_made_0_19") + _pl_col("fg_made_20_29") + _pl_col("fg_made_30_39")
    fg_40_49 = _pl_col("fg_made_40_49")
    fg_50_plus = _pl_col("fg_made_50_59") + _pl_col("fg_made_60_")
    return (
        float(k.fg_0_39) * fg_0_39
        + float(k.fg_40_49) * fg_40_49
        + float(k.fg_50_plus) * fg_50_plus
        + float(k.pat_made) * _pl_col("pat_made")
    )


def dst_points_expr(
    rules: DraftKingsRules | None = None,
    *,
    offensive_fumble_recovery_tds_col: str | None = None,
) -> pl.Expr:
    """Polars expression for DraftKings DST points (`null` when `points_allowed_excluding_offense` is null, non-finite, or negative)."""
    d = _resolve_rules(rules).dst
    off_fr = _pl_col(offensive_fumble_recovery_tds_col) if offensive_fumble_recovery_tds_col else pl.lit(0.0)
    dst_fr_tds = _pl_col("fumble_recovery_tds") - off_fr
    blocked_kicks = _pl_col("def_punt_blocks") + _pl_col("def_pat_blocks") + _pl_col("def_fg_blocks")
    pa = pl.col("points_allowed_excluding_offense").cast(pl.Float64)
    pa_expr: Any = pl.when(pa.is_null() | ~pa.is_finite() | (pa < 0)).then(pl.lit(None, dtype=pl.Float64))
    for bracket in d.parsed_brackets():
        if bracket.high is None:
            pa_expr = pa_expr.when(pa >= bracket.low).then(float(bracket.points))
        else:
            pa_expr = pa_expr.when((pa >= bracket.low) & (pa <= bracket.high)).then(float(bracket.points))
    pa_expr = pa_expr.otherwise(pl.lit(None, dtype=pl.Float64))
    return (
        float(d.sacks) * _pl_col("def_sacks")
        + float(d.interceptions) * _pl_col("def_interceptions")
        + float(d.fumble_recoveries) * _pl_col("fumble_recovery_opp")
        + float(d.safeties) * _pl_col("def_safeties")
        + float(d.defensive_tds) * (_pl_col("def_tds") + dst_fr_tds)
        + float(d.blocked_kicks) * blocked_kicks
        + float(d.kick_punt_return_tds) * _pl_col("special_teams_tds")
        + float(d.two_point_returns) * _pl_col("def_2pt_made")
        + pa_expr
    )


def showdown_points_expr(
    rules: DraftKingsRules | None = None,
    *,
    is_captain: bool | pl.Expr = False,
    is_dst_col: str | None = None,
    offensive_fumble_recovery_tds_col: str | None = None,
) -> pl.Expr:
    """Polars expression for DraftKings Showdown points (`offense + kicker` for players, `dst` for DST)."""
    resolved = _resolve_rules(rules)
    player_base = offense_points_expr(resolved) + kicker_points_expr(resolved)
    if is_dst_col is not None:
        base = (
            pl.when(pl.col(is_dst_col).fill_null(False))
            .then(dst_points_expr(resolved, offensive_fumble_recovery_tds_col=offensive_fumble_recovery_tds_col))
            .otherwise(player_base)
        )
    else:
        base = player_base
    captain_expr = pl.lit(is_captain) if isinstance(is_captain, bool) else is_captain.fill_null(False)
    multiplier = float(resolved.contest_formats.showdown.captain_multiplier.points)
    return pl.when(captain_expr).then(base * multiplier).otherwise(base)


def bestball_round_expr(
    rules: DraftKingsRules | None = None,
    *,
    week_col: str = "week",
    season_type_col: str | None = "season_type",
) -> pl.Expr:
    """Polars expression mapping `REG` weeks `1..17` to Best Ball round (`null` for Week 18 / `POST`)."""
    bb = _resolve_rules(rules).contest_formats.bestball
    num_week = pl.coalesce(
        [(pl.selectors.by_name(week_col) & pl.selectors.numeric()).as_expr(), pl.lit(None, dtype=pl.Float64)]
    )
    valid_num_week = pl.when(pl.col(week_col).is_not_null()).then(num_week).otherwise(pl.lit(None, dtype=pl.Float64))
    int_week = (
        pl.when(valid_num_week.is_finite() & ((valid_num_week % 1) == 0))
        .then(valid_num_week.cast(pl.Int64, strict=False))
        .otherwise(pl.lit(None, dtype=pl.Int64))
    )
    round_expr: Any = pl.when(int_week.is_null()).then(pl.lit(None, dtype=pl.Int64))
    for round_number, weeks in sorted(bb.rounds.items()):
        round_expr = round_expr.when(int_week.is_in(list(weeks))).then(pl.lit(round_number, dtype=pl.Int64))
    round_expr = round_expr.otherwise(pl.lit(None, dtype=pl.Int64))
    if season_type_col is not None:
        return pl.when(pl.col(season_type_col) == "REG").then(round_expr).otherwise(pl.lit(None, dtype=pl.Int64))
    return round_expr


def bestball_points_expr(
    rules: DraftKingsRules | None = None,
    *,
    week_col: str = "week",
    season_type_col: str | None = "season_type",
) -> pl.Expr:
    """Polars expression for Best Ball offensive points (`null` outside `REG` rounds `1..4`)."""
    resolved = _resolve_rules(rules)
    in_bestball = bestball_round_expr(resolved, week_col=week_col, season_type_col=season_type_col).is_not_null()
    return pl.when(in_bestball).then(offense_points_expr(resolved)).otherwise(pl.lit(None, dtype=pl.Float64))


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
    offensive_fumble_recovery_tds_expr: str = "0",
) -> str:
    """DuckDB SQL expression for DraftKings DST points (`NULL` when `points_allowed_excluding_offense` is NULL, non-finite, or negative)."""
    d = _resolve_rules(rules).dst
    p = _col_prefix(alias)
    pa_col = f"{p}points_allowed_excluding_offense"
    dst_fr_tds = (
        f"({_sql_col(p, 'fumble_recovery_tds')} - CAST(coalesce({offensive_fumble_recovery_tds_expr}, 0) AS DOUBLE))"
    )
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
        f"({_sql_double(d.sacks)} * {_sql_col(p, 'def_sacks')}"
        f" + {_sql_double(d.interceptions)} * {_sql_col(p, 'def_interceptions')}"
        f" + {_sql_double(d.fumble_recoveries)} * {_sql_col(p, 'fumble_recovery_opp')}"
        f" + {_sql_double(d.safeties)} * {_sql_col(p, 'def_safeties')}"
        f" + {_sql_double(d.defensive_tds)} * ({_sql_col(p, 'def_tds')} + {dst_fr_tds})"
        f" + {_sql_double(d.blocked_kicks)} * {blocked_kicks}"
        f" + {_sql_double(d.kick_punt_return_tds)} * {_sql_col(p, 'special_teams_tds')}"
        f" + {_sql_double(d.two_point_returns)} * {_sql_col(p, 'def_2pt_made')}"
        f" + {pa_case})"
    )


def showdown_points_sql(
    rules: DraftKingsRules | None = None,
    *,
    alias: str = "",
    is_captain_expr: str = "false",
    is_dst_expr: str = "false",
    offensive_fumble_recovery_tds_expr: str = "0",
) -> str:
    """DuckDB SQL expression for DraftKings Showdown points (`offense + kicker` for players, `dst` for DST)."""
    resolved = _resolve_rules(rules)
    normalized_dst = is_dst_expr.strip().lower()
    if normalized_dst == "false":
        base = f"({offense_points_sql(resolved, alias=alias)} + {kicker_points_sql(resolved, alias=alias)})"
    elif normalized_dst == "true":
        base = dst_points_sql(
            resolved,
            alias=alias,
            offensive_fumble_recovery_tds_expr=offensive_fumble_recovery_tds_expr,
        )
    else:
        dst_sql = dst_points_sql(
            resolved,
            alias=alias,
            offensive_fumble_recovery_tds_expr=offensive_fumble_recovery_tds_expr,
        )
        player_sql = f"({offense_points_sql(resolved, alias=alias)} + {kicker_points_sql(resolved, alias=alias)})"
        base = f"(CASE WHEN coalesce({is_dst_expr}, false) THEN {dst_sql} ELSE {player_sql} END)"
    multiplier = _sql_double(resolved.contest_formats.showdown.captain_multiplier.points)
    return f"(CASE WHEN coalesce({is_captain_expr}, false) THEN {base} * {multiplier} ELSE {base} END)"


def bestball_round_sql(
    rules: DraftKingsRules | None = None,
    *,
    alias: str = "",
    has_season_type: bool = True,
) -> str:
    """DuckDB SQL expression mapping `REG` weeks `1..17` to Best Ball round (`NULL` otherwise)."""
    bb = _resolve_rules(rules).contest_formats.bestball
    p = _col_prefix(alias)
    week_col = f"{p}week"
    numeric_guard = (
        f"(typeof({week_col}) IN ('TINYINT', 'SMALLINT', 'INTEGER', 'BIGINT', 'HUGEINT', "
        f"'UTINYINT', 'USMALLINT', 'UINTEGER', 'UBIGINT', 'UHUGEINT', 'FLOAT', 'DOUBLE') "
        f"OR typeof({week_col}) LIKE 'DECIMAL%')"
        f" AND isfinite(CAST({week_col} AS DOUBLE))"
    )
    when_clauses = []
    for round_number, weeks in sorted(bb.rounds.items()):
        week_list = ", ".join(str(week) for week in weeks)
        when_clauses.append(
            f"WHEN {numeric_guard} AND {week_col} IN ({week_list}) THEN CAST({round_number} AS INTEGER)"
        )
    week_case = f"CASE {' '.join(when_clauses)} ELSE CAST(NULL AS INTEGER) END"
    if has_season_type:
        return f"(CASE WHEN {p}season_type = 'REG' THEN ({week_case}) ELSE CAST(NULL AS INTEGER) END)"
    return f"({week_case})"


def bestball_points_sql(
    rules: DraftKingsRules | None = None,
    *,
    alias: str = "",
    has_season_type: bool = True,
) -> str:
    """DuckDB SQL expression for Best Ball offensive points (`NULL` outside `REG` rounds `1..4`)."""
    resolved = _resolve_rules(rules)
    round_sql = bestball_round_sql(resolved, alias=alias, has_season_type=has_season_type)
    return f"(CASE WHEN {round_sql} IS NOT NULL THEN {offense_points_sql(resolved, alias=alias)} ELSE CAST(NULL AS DOUBLE) END)"
