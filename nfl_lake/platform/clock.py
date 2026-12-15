"""Point-in-time decision clock cutoffs and DuckDB/Polars predicate builders."""

from __future__ import annotations

import math
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import lru_cache
from zoneinfo import ZoneInfo

import polars as pl

_EASTERN_TZ = ZoneInfo("America/New_York")


def parse_strict_utc(value: datetime | str) -> datetime:
    """Parse a timezone-aware datetime or ISO-8601 timestamp string and normalize to UTC."""
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("naive datetime is not allowed; UTC or explicit timezone offset is required")
        return value.astimezone(UTC)
    if isinstance(value, str):
        text = value.strip()
        if not text:
            raise ValueError("blank timestamp string is not allowed")
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError as exc:
            raise ValueError(f"invalid ISO-8601 timestamp string: {value!r}") from exc
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            raise ValueError(f"naive timestamp string is not allowed: {value!r}")
        return parsed.astimezone(UTC)
    raise ValueError(f"unsupported timestamp value: {value!r}")


def ensure_utc(value: object) -> datetime:
    """Coerce a datetime or ISO-8601 string (naive values treated as UTC) to timezone-aware UTC."""
    if isinstance(value, str):
        text = value.strip()
        if text.endswith("Z"):
            text = f"{text[:-1]}+00:00"
        value = datetime.fromisoformat(text)
    if isinstance(value, datetime):
        return (
            value
            if value.tzinfo is UTC
            else (value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC))
        )
    raise ValueError(f"unsupported timestamp value: {value!r}")


@lru_cache(maxsize=16384)
def _parse_optional_utc_str(text: str, *, allow_unix_epoch: bool) -> datetime | None:
    if not allow_unix_epoch or "-" in text or ":" in text:
        try:
            return ensure_utc(text)
        except ValueError:
            if not allow_unix_epoch:
                return None
    try:
        epoch = float(text)
    except ValueError:
        try:
            return ensure_utc(text)
        except ValueError:
            return None
    if not math.isfinite(epoch):
        return None
    try:
        return datetime.fromtimestamp(epoch / 1000.0 if abs(epoch) > 1e11 else epoch, tz=UTC)
    except OSError, OverflowError, ValueError:
        return None


def parse_optional_utc(value: object, *, allow_unix_epoch: bool = False) -> datetime | None:
    """Best-effort UTC coercion returning `None` for missing or invalid timestamps."""
    if value is None:
        return None
    if type(value) is datetime:
        return value if value.tzinfo is UTC else ensure_utc(value)
    if isinstance(value, datetime):
        return ensure_utc(value)
    if isinstance(value, str):
        text = value.strip()
        return _parse_optional_utc_str(text, allow_unix_epoch=allow_unix_epoch) if text else None
    if allow_unix_epoch and isinstance(value, int | float) and not isinstance(value, bool):
        epoch = float(value)
        if not math.isfinite(epoch):
            return None
        try:
            return datetime.fromtimestamp(epoch / 1000.0 if abs(epoch) > 1e11 else epoch, tz=UTC)
        except OSError, OverflowError, ValueError:
            return None
    return None


def parse_eastern_schedule_kickoff(gameday: object, gametime: object) -> datetime | None:
    """Parse NFL schedule `(gameday, gametime)` Eastern local clock fields to UTC."""
    day_text = str(gameday).strip() if gameday is not None else ""
    time_text = str(gametime).strip() if gametime is not None else ""
    if not day_text or not time_text:
        return None
    stamp = f"{day_text} {time_text}"
    for fmt in ("%Y-%m-%d %H:%M", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(stamp, fmt).replace(tzinfo=_EASTERN_TZ).astimezone(UTC)
        except ValueError:
            continue
    return None


def polars_parse_utc_expr(expr: pl.Expr) -> pl.Expr:
    """Parse an ISO-8601 string or datetime Polars expression to `Datetime('us', 'UTC')`."""
    return (
        expr.cast(pl.String)
        .str.strip_chars()
        .replace("", None)
        .str.to_datetime("%+", time_unit="us", time_zone="UTC", strict=False)
    )


def _format_duckdb_timestamptz(value: datetime) -> str:
    utc_dt = parse_strict_utc(value)
    if utc_dt.microsecond:
        return f"TIMESTAMPTZ '{utc_dt.strftime('%Y-%m-%d %H:%M:%S.%f')}+00'"
    return f"TIMESTAMPTZ '{utc_dt.strftime('%Y-%m-%d %H:%M:%S')}+00'"


def _qualify_col(column: str, alias: str) -> str:
    if "." in column or not alias:
        return column
    return f"{alias}.{column}"


def _qualify_expr_or_col(expr: str, alias: str) -> str:
    if alias and expr.isidentifier():
        return f"{alias}.{expr}"
    return expr


@dataclass(frozen=True, slots=True)
class CompletedWeekCutoff:
    """Completed NFL season/week boundary for walk-forward training and lake reads."""

    max_season: int
    max_week: int | None = None
    min_season: int | None = None

    @classmethod
    def before_slate(
        cls,
        season: int,
        week: int,
        *,
        min_season: int | None = None,
        cap_season: int | None = None,
    ) -> CompletedWeekCutoff:
        """Return the completed-week cutoff strictly preceding `(season, week)`."""
        if cap_season is not None and season > cap_season:
            return cls(max_season=cap_season, max_week=None, min_season=min_season)
        if week <= 1:
            return cls(max_season=season - 1, max_week=None, min_season=min_season)
        return cls(max_season=season, max_week=week - 1, min_season=min_season)


@dataclass(frozen=True, slots=True)
class PerGameKickoffCutoff:
    """Per-game pre-kickoff cutoff (`timestamp < kickoff_utc` when `strict=True`)."""

    strict: bool = True


@dataclass(frozen=True, slots=True)
class SlateLockCutoff:
    """Point-in-time cutoff at slate lock, optionally capped by each game's kickoff."""

    slate_lock_utc: datetime
    enforce_per_game_kickoff: bool = True
    strict_kickoff: bool = True

    def __post_init__(self) -> None:
        object.__setattr__(self, "slate_lock_utc", parse_strict_utc(self.slate_lock_utc))


@dataclass(frozen=True, slots=True)
class LateSwapCutoff:
    """Point-in-time live late-swap cutoff, optionally capped by each game's kickoff."""

    as_of_utc: datetime
    enforce_per_game_kickoff: bool = True
    strict_kickoff: bool = True

    def __post_init__(self) -> None:
        object.__setattr__(self, "as_of_utc", parse_strict_utc(self.as_of_utc))

    def is_locked(self, kickoff_utc: datetime | None) -> bool:
        """Return True if a game at `kickoff_utc` is locked at `as_of_utc` (fail-closed on None)."""
        if kickoff_utc is None:
            return True
        return parse_strict_utc(kickoff_utc) <= self.as_of_utc


DecisionClock = CompletedWeekCutoff | PerGameKickoffCutoff | SlateLockCutoff | LateSwapCutoff


def as_of_predicate_sql(
    clock: DecisionClock,
    *,
    alias: str = "",
    season_col: str = "season",
    week_col: str = "week",
    timestamp_col: str = "captured_at_utc",
    kickoff_col: str | None = "kickoff_utc",
    allow_null_timestamp: bool = False,
) -> str:
    """Build a fail-closed UTC DuckDB SQL predicate enforcing `clock`."""
    if isinstance(clock, CompletedWeekCutoff):
        if not season_col:
            raise ValueError("season_col is required for CompletedWeekCutoff")
        s_col = _qualify_col(season_col, alias)
        if clock.max_week is not None:
            if not week_col:
                raise ValueError("week_col is required when max_week is set on CompletedWeekCutoff")
            w_col = _qualify_col(week_col, alias)
            upper = f"({s_col} < {clock.max_season} OR ({s_col} = {clock.max_season} AND {w_col} IS NOT NULL AND {w_col} <= {clock.max_week}))"
        else:
            upper = f"{s_col} <= {clock.max_season}"
        if clock.min_season is not None:
            return f"({s_col} IS NOT NULL AND {s_col} >= {clock.min_season} AND {upper})"
        return f"({s_col} IS NOT NULL AND {upper})"

    if not timestamp_col:
        raise ValueError("timestamp_col is required for timestamp-based DecisionClock modes")
    ts = _qualify_col(timestamp_col, alias)

    if isinstance(clock, PerGameKickoffCutoff):
        if not kickoff_col:
            raise ValueError("kickoff_col is required for PerGameKickoffCutoff")
        ko = _qualify_col(kickoff_col, alias)
        op = "<" if clock.strict else "<="
        if allow_null_timestamp:
            return f"({ts} IS NULL OR ({ko} IS NOT NULL AND {ts} {op} {ko}))"
        return f"({ts} IS NOT NULL AND {ko} IS NOT NULL AND {ts} {op} {ko})"

    if isinstance(clock, (SlateLockCutoff, LateSwapCutoff)):
        cutoff_dt = clock.slate_lock_utc if isinstance(clock, SlateLockCutoff) else clock.as_of_utc
        cutoff_sql = _format_duckdb_timestamptz(cutoff_dt)
        if clock.enforce_per_game_kickoff and kickoff_col:
            ko = _qualify_col(kickoff_col, alias)
            ko_op = "<" if clock.strict_kickoff else "<="
            non_null_pred = f"{ts} IS NOT NULL AND {ko} IS NOT NULL AND {ts} <= {cutoff_sql} AND {ts} {ko_op} {ko}"
        else:
            non_null_pred = f"{ts} IS NOT NULL AND {ts} <= {cutoff_sql}"
        if allow_null_timestamp:
            return f"({ts} IS NULL OR ({non_null_pred}))"
        return f"({non_null_pred})"

    raise TypeError(f"unsupported DecisionClock type: {type(clock)!r}")


def latest_as_of_sql(
    clock: DecisionClock,
    *,
    partition_by: Sequence[str],
    order_by_extra: Sequence[str] = (),
    alias: str = "",
    season_col: str = "season",
    week_col: str = "week",
    timestamp_col: str = "captured_at_utc",
    kickoff_col: str | None = "kickoff_utc",
    allow_null_timestamp: bool = False,
    extra_where: Sequence[str] = (),
) -> str:
    """Build a `WHERE ... QUALIFY row_number() OVER (...) = 1` clause for latest as-of snapshots."""
    if not partition_by:
        raise ValueError("partition_by must contain at least one column or expression")
    predicate = as_of_predicate_sql(
        clock,
        alias=alias,
        season_col=season_col,
        week_col=week_col,
        timestamp_col=timestamp_col,
        kickoff_col=kickoff_col,
        allow_null_timestamp=allow_null_timestamp,
    )
    where_clauses = [predicate, *(f"({clause})" for clause in extra_where if clause)]
    part_cols = [_qualify_expr_or_col(col, alias) for col in partition_by]
    if isinstance(clock, CompletedWeekCutoff):
        order_cols = [f"{_qualify_col(season_col, alias)} DESC"]
        if week_col:
            order_cols.append(f"{_qualify_col(week_col, alias)} DESC")
    else:
        ts = _qualify_col(timestamp_col, alias)
        order_cols = [f"{ts} DESC NULLS LAST" if allow_null_timestamp else f"{ts} DESC"]
    order_cols.extend(_qualify_expr_or_col(col, alias) for col in order_by_extra)
    return (
        f"WHERE {' AND '.join(where_clauses)} "
        f"QUALIFY row_number() OVER (PARTITION BY {', '.join(part_cols)} ORDER BY {', '.join(order_cols)}) = 1"
    )


def as_of_polars_expr(
    clock: PerGameKickoffCutoff | SlateLockCutoff | LateSwapCutoff,
    *,
    timestamp_col: str = "captured_at_utc",
    kickoff_col: str | None = "kickoff_utc",
    allow_null_timestamp: bool = False,
) -> pl.Expr:
    """Build a fail-closed Polars boolean expression matching `as_of_predicate_sql` semantics."""
    if isinstance(clock, CompletedWeekCutoff):
        raise TypeError("as_of_polars_expr requires a timestamp-based DecisionClock")
    if not timestamp_col:
        raise ValueError("timestamp_col is required for as_of_polars_expr")
    ts = pl.col(timestamp_col)

    if isinstance(clock, PerGameKickoffCutoff):
        if not kickoff_col:
            raise ValueError("kickoff_col is required for PerGameKickoffCutoff")
        ko = pl.col(kickoff_col)
        cmp = (ts < ko) if clock.strict else (ts <= ko)
        core = (ko.is_not_null() & cmp).fill_null(False)
        if allow_null_timestamp:
            return (ts.is_null() | core).fill_null(False)
        return (ts.is_not_null() & core).fill_null(False)

    if isinstance(clock, (SlateLockCutoff, LateSwapCutoff)):
        cutoff_dt = clock.slate_lock_utc if isinstance(clock, SlateLockCutoff) else clock.as_of_utc
        core = ts <= cutoff_dt
        if clock.enforce_per_game_kickoff and kickoff_col:
            ko = pl.col(kickoff_col)
            ko_cmp = (ts < ko) if clock.strict_kickoff else (ts <= ko)
            core = ko.is_not_null() & core & ko_cmp
        core_bool = core.fill_null(False)
        if allow_null_timestamp:
            return (ts.is_null() | core_bool).fill_null(False)
        return (ts.is_not_null() & core_bool).fill_null(False)

    raise TypeError(f"unsupported DecisionClock type: {type(clock)!r}")
