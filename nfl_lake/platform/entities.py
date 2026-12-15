"""Canonical NFL team, game, and player entity normalization and resolution."""

from __future__ import annotations

import re
import unicodedata
from collections import Counter, defaultdict
from collections.abc import Iterator
from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from datetime import datetime, timedelta
from functools import lru_cache
from pathlib import Path
from typing import Any

import polars as pl

from nfl_lake.platform.clock import parse_optional_utc
from nfl_lake.platform.sql import NFL_FRANCHISE_CODES

_TEAM_SPEC_TEXT = """
ARI:arizona|cardinals|arz; ATL:atlanta|falcons; BAL:baltimore|ravens|blt; BUF:buffalo|bills; CAR:carolina|panthers;
CHI:chicago|bears; CIN:cincinnati|bengals; CLE:cleveland|browns|clv; DAL:dallas|cowboys; DEN:denver|broncos;
DET:detroit|lions; GB:green bay|packers; HOU:houston|texans|houston texas|hst; IND:indianapolis|colts;
JAX:jacksonville|jaguars|jac; KC:kansas city|chiefs; LV:las vegas|raiders|oakland raiders|oak|lvr;
LAC:los angeles|chargers|la chargers|san diego chargers|sd|sdg;
LA:los angeles|rams|los angeles r|la rams|st. louis rams|st louis rams|lar|stl|sl;
MIA:miami|dolphins; MIN:minnesota|vikings; NE:new england|patriots; NO:new orleans|saints;
NYG:new york|giants|new york g|ny giants; NYJ:new york|jets|new york j|ny jets; PHI:philadelphia|eagles;
PIT:pittsburgh|steelers; SF:san francisco|49ers|niners; SEA:seattle|seahawks; TB:tampa bay|buccaneers|bucs;
TEN:tennessee|titans; WAS:washington|commanders|washington football team|washington redskins|wsh
"""


def _build_team_aliases() -> dict[str, str]:
    specs = [[p.strip() for p in e.replace(":", "|", 1).split("|")] for e in _TEAM_SPEC_TEXT.split(";") if e.strip()]
    city_counts = Counter(city for _, city, *_ in specs)
    aliases = {code.lower(): code for code in NFL_FRANCHISE_CODES}
    for code, city, mascot, *extras in specs:
        aliases.update(dict.fromkeys((f"{city} {mascot}", mascot, *extras), code))
        if city_counts[city] == 1:
            aliases[city] = code
    return aliases


_TEAM_ALIASES: dict[str, str] = _build_team_aliases()
_TEAM_UPPER_ALIASES: dict[str, str] = {k.upper(): v for k, v in _TEAM_ALIASES.items()}
_CONCAT_TEAM_TOKENS: frozenset[str] = frozenset({*NFL_FRANCHISE_CODES, "JAC", "LAR", "WSH", "OAK", "SD", "STL"})
_SUFFIX_RE = re.compile(r"\b(jr|sr|ii|iii|iv|v)\b", re.IGNORECASE)
_NON_ALNUM_SPACE_RE = re.compile(r"[^a-z0-9\s]")
_MULTI_SPACE_RE = re.compile(r"\s+")
_TEAM_PAREN_RE = re.compile(r"\(([A-Za-z]{2,3})\)\s*$")
_FIRST_NAME_GROUPS: tuple[tuple[str, ...], ...] = (
    ("andrew", "drew"),
    ("anthony", "tony"),
    ("benjamin", "ben"),
    ("cameron", "cam"),
    ("chigoziem", "chig"),
    ("christopher", "chris"),
    ("daniel", "dan", "danny"),
    ("david", "dave"),
    ("edward", "ed", "eddie"),
    ("gabriel", "gabe"),
    ("james", "jim", "jimmy"),
    ("jonathan", "jon"),
    ("joseph", "joe", "joey"),
    ("joshua", "josh"),
    ("kenneth", "ken", "kenny"),
    ("matthew", "matt"),
    ("michael", "mike"),
    ("nicholas", "nick"),
    ("patrick", "pat"),
    ("robert", "rob", "bobby"),
    ("samuel", "sam"),
    ("thomas", "tom", "tommy"),
    ("william", "will", "bill", "billy"),
    ("zachary", "zach", "zack"),
)
_FIRST_NAME_ALTERNATIVES: dict[str, tuple[str, ...]] = {
    name: tuple(other for other in group if other != name) for group in _FIRST_NAME_GROUPS for name in group
}


@lru_cache(maxsize=4096)
def normalize_team_code(raw: str | None) -> str | None:
    """Resolve an upstream team name, nickname, or abbreviation to a canonical 32-franchise code."""
    return _TEAM_ALIASES.get(_MULTI_SPACE_RE.sub(" ", raw.strip().lower())) if raw else None


def normalize_team_column(df: pl.DataFrame, col: str = "team") -> pl.DataFrame:
    """Normalize a Polars team string column to canonical 32-franchise codes (unrecognized -> null)."""
    mapping = {r: code for r in df[col].drop_nulls().unique().to_list() if (code := normalize_team_code(str(r)))}
    return df.with_columns(
        pl.col(col).cast(pl.String).replace_strict(mapping, default=None, return_dtype=pl.String).alias(col)
    )


def normalize_team_expr(col_name: str = "team", *, available_cols: AbstractSet[str] | None = None) -> pl.Expr:
    """Polars expression normalizing known team aliases while keeping uppercase non-blank fallback values."""
    if available_cols is not None and col_name not in available_cols:
        return pl.lit(None, dtype=pl.String).alias(col_name)
    upper_team = pl.col(col_name).cast(pl.String).str.strip_chars().str.to_uppercase()
    return (
        pl.when(upper_team.is_null() | (upper_team == ""))
        .then(pl.lit(None, dtype=pl.String))
        .otherwise(upper_team.replace(_TEAM_UPPER_ALIASES))
        .alias(col_name)
    )


@lru_cache(maxsize=4096)
def split_concatenated_teams(raw_pair: str) -> tuple[str, str] | None:
    """Split a concatenated matchup token (e.g., `BUFNE`, `KCLAR`, `TENJAC`) into `(away, home)`."""
    upper = raw_pair.strip().upper()
    if 4 <= len(upper) <= 6:
        for idx in (2, 3):
            left, right = upper[:idx], upper[idx:]
            if left in _CONCAT_TEAM_TOKENS and right in _CONCAT_TEAM_TOKENS:
                c_left, c_right = normalize_team_code(left), normalize_team_code(right)
                if c_left and c_right and c_left != c_right:
                    return c_left, c_right
    return None


@lru_cache(maxsize=16384)
def normalize_player_name(raw: object) -> str:
    """Normalize a player display name for resilient matching across books, DFS feeds, and rosters."""
    if raw is None:
        return ""
    text = str(raw).strip()
    if not text:
        return ""
    ascii_text = unicodedata.normalize("NFKD", text).encode("ascii", "ignore").decode("ascii")
    cleaned = _TEAM_PAREN_RE.sub("", ascii_text).strip().lower().replace("'", "").replace(".", "").replace("-", " ")
    return _MULTI_SPACE_RE.sub(" ", _SUFFIX_RE.sub(" ", _NON_ALNUM_SPACE_RE.sub(" ", cleaned))).strip()


@lru_cache(maxsize=16384)
def extract_player_and_team(raw: str) -> tuple[str, str | None]:
    """Extract `(player_name, canonical_team_code)` from strings like `'Joe Burrow (CIN)'`."""
    cleaned = raw.strip()
    if (match := _TEAM_PAREN_RE.search(cleaned)) is None:
        return cleaned, None
    return cleaned[: match.start()].strip(), normalize_team_code(match.group(1))


@dataclass(frozen=True)
class GameMatch:
    """Canonical `silver.game` identity resolved for a market or DFS event."""

    game_id: str
    season: int
    week: int
    away_team: str
    home_team: str
    kickoff_utc: datetime | None


def _iter_parquet_rows(path: Path, col_names: str) -> Iterator[dict[str, Any]]:
    if not path.is_file():
        return
    schema = set(pl.read_parquet_schema(path))
    yield from pl.read_parquet(path, columns=[c for c in col_names.split() if c in schema]).iter_rows(named=True)


class EntityResolver:
    """Read-only lookup index built from `silver/nfl` tables for deterministic entity resolution."""

    def __init__(
        self,
        games: list[GameMatch],
        availability_by_team_week: dict[tuple[str, str, int, int], str],
        availability_by_team_season: dict[tuple[str, str, int], str],
        player_by_name_team: dict[tuple[str, str], str],
        player_by_unique_name: dict[str, str],
    ) -> None:
        self._games_by_pair: dict[frozenset[str], list[GameMatch]] = defaultdict(list)
        for game in games:
            self._games_by_pair[frozenset({game.away_team, game.home_team})].append(game)
        self._avail_team_week, self._avail_team_season = availability_by_team_week, availability_by_team_season
        self._player_by_name_team, self._player_by_unique_name = player_by_name_team, player_by_unique_name
        self._game_cache: dict[
            tuple[str | None, str | None, datetime | None, float, int | None, int | None], GameMatch | None
        ] = {}
        self._player_cache: dict[
            tuple[str | None, str | None, GameMatch | None], tuple[str | None, str | None, str]
        ] = {}

    @classmethod
    def from_silver_nfl_dir(cls, silver_nfl_dir: Path) -> EntityResolver:
        """Load game, player, and weekly availability lookup indices from `data/silver/nfl/`."""
        game_cols = "game_id season week away_team home_team kickoff_utc"
        games = [
            GameMatch(
                str(r["game_id"]), int(r["season"]), int(r["week"]), away, home, parse_optional_utc(r["kickoff_utc"])
            )
            for r in _iter_parquet_rows(silver_nfl_dir / "game.parquet", game_cols)
            if r["game_id"]
            and (away := normalize_team_code(r["away_team"]))
            and (home := normalize_team_code(r["home_team"]))
        ]

        name_to_gsis: dict[str, list[tuple[int, str]]] = defaultdict(list)
        player_by_name_team: dict[tuple[str, str], str] = {}
        gsis_to_norms: dict[str, set[str]] = defaultdict(set)
        player_cols = "gsis_id full_name display_name football_name first_name last_name latest_team last_season"
        for row in _iter_parquet_rows(silver_nfl_dir / "player.parquet", player_cols):
            if not (gsis_id := row.get("gsis_id")):
                continue
            gsis, team = str(gsis_id).strip(), normalize_team_code(row.get("latest_team"))
            last_season = int(row.get("last_season") or 0)
            raw_names = [str(row[c]) for c in ("full_name", "display_name") if row.get(c)]
            if last := row.get("last_name"):
                raw_names.extend(f"{row[c]} {last}" for c in ("first_name", "football_name") if row.get(c))
            for norm in {n for raw in raw_names if (n := normalize_player_name(raw))}:
                gsis_to_norms[gsis].add(norm)
                name_to_gsis[norm].append((last_season, gsis))
                if team:
                    player_by_name_team[(norm, team)] = gsis

        player_by_unique_name: dict[str, str] = {}
        for norm, entries in name_to_gsis.items():
            ids = {g for _, g in entries}
            if len(ids) != 1 and (top := max(s for s, _ in entries)) >= 2024:
                ids = {g for s, g in entries if s == top}
            if len(ids) == 1:
                player_by_unique_name[norm] = next(iter(ids))

        avail_team_week: dict[tuple[str, str, int, int], str] = {}
        avail_team_season: dict[tuple[str, str, int], str] = {}
        avail_cols = "season week team gsis_id full_name"
        for row in _iter_parquet_rows(silver_nfl_dir / "player_week_availability.parquet", avail_cols):
            team = normalize_team_code(row.get("team"))
            if not (gsis_id := row.get("gsis_id")) or not team or row.get("season") is None or row.get("week") is None:
                continue
            gsis, season_int, week_int = str(gsis_id).strip(), int(row["season"]), int(row["week"])
            extra = {n} if (n := normalize_player_name(row.get("full_name"))) else set()
            for norm in gsis_to_norms.get(gsis, set()) | extra:
                avail_team_week[(norm, team, season_int, week_int)] = gsis
                avail_team_season[(norm, team, season_int)] = gsis

        return cls(games, avail_team_week, avail_team_season, player_by_name_team, player_by_unique_name)

    def resolve_game(
        self,
        away_team: str | None,
        home_team: str | None,
        kickoff_hint_utc: datetime | None,
        *,
        tolerance_hours: float = 48.0,
        season: int | None = None,
        week: int | None = None,
    ) -> GameMatch | None:
        """Resolve canonical `GameMatch` by team pair, kickoff proximity, or optional `(season, week)` fallback."""
        key = (away_team, home_team, kickoff_hint_utc, tolerance_hours, season, week)
        if key in self._game_cache:
            return self._game_cache[key]
        result: GameMatch | None = None
        c_away, c_home = normalize_team_code(away_team), normalize_team_code(home_team)
        if c_away and c_home and c_away != c_home and (cands := self._games_by_pair.get(frozenset({c_away, c_home}))):
            if season is not None:
                cands = [g for g in cands if g.season == season]
            if cands:
                if kickoff_hint_utc is not None:
                    hint_utc = parse_optional_utc(kickoff_hint_utc)
                    max_delta = timedelta(hours=tolerance_hours)
                    assert hint_utc is not None
                    scored = [
                        (delta.total_seconds(), 0 if (g.away_team == c_away and g.home_team == c_home) else 1, g)
                        for g in cands
                        if g.kickoff_utc is not None and (delta := abs(g.kickoff_utc - hint_utc)) <= max_delta
                    ]
                    if scored:
                        result = min(scored, key=lambda item: (item[0], item[1]))[2]
                    elif week is not None:
                        result = next((g for g in cands if g.week == week), None)
                elif week is not None:
                    result = next((g for g in cands if g.week == week), None)
                else:
                    result = max(cands, key=lambda g: (g.season, g.week))
        if len(self._game_cache) < 65536:
            self._game_cache[key] = result
        return result

    def _lookup_player(
        self, player_name: str | None, team: str | None, game: GameMatch | None
    ) -> tuple[str | None, str | None, str]:
        norm, c_team = normalize_player_name(player_name), normalize_team_code(team)
        if not norm:
            return None, c_team, "unresolved"
        teams = (c_team,) if c_team else ((game.away_team, game.home_team) if game else ())
        tables = (
            (
                (self._avail_team_week, (game.season, game.week), "matched_team_week"),
                (self._avail_team_season, (game.season,), "matched_game_roster"),
            )
            if game is not None
            else ()
        ) + ((self._player_by_name_team, (), "matched_player_catalog"),)
        for table, sfx, state in tables:
            for cand in teams:
                if gid := table.get((norm, cand, *sfx)):
                    return gid, cand, state
        if teams and " " in norm:
            first, _, rest = norm.partition(" ")
            if alt_firsts := _FIRST_NAME_ALTERNATIVES.get(first):
                alt_norms = tuple(f"{alt} {rest}" for alt in alt_firsts)
                for table, sfx, state in tables:
                    matches: set[tuple[str, str]] = set()
                    for cand in teams:
                        for alt_norm in alt_norms:
                            if gid := table.get((alt_norm, cand, *sfx)):
                                matches.add((gid, cand))
                    if len(matches) == 1:
                        gid, cand = next(iter(matches))
                        return gid, cand, state
                    if matches:
                        return None, c_team, "unresolved"
        if gid := self._player_by_unique_name.get(norm):
            return gid, c_team, "matched_player_catalog"
        return None, c_team, "unresolved"

    def resolve_player(
        self, player_name: str | None, *, team: str | None = None, game: GameMatch | None = None
    ) -> tuple[str | None, str | None, str]:
        """Resolve `(gsis_id, canonical_team, entity_match_state)` for a player prop."""
        key = (player_name, team, game)
        if (hit := self._player_cache.get(key)) is None:
            hit = self._lookup_player(player_name, team, game)
            if len(self._player_cache) < 65536:
                self._player_cache[key] = hit
        return hit
