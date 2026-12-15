"""Market-specific NFL entity normalization and resolution extending canonical platform helpers."""

from __future__ import annotations

import re
from collections import defaultdict
from functools import lru_cache

from nfl_lake.platform.entities import (
    _FIRST_NAME_ALTERNATIVES,
    GameMatch,
    normalize_team_code,
    split_concatenated_teams,
)
from nfl_lake.platform.entities import (
    EntityResolver as _PlatformEntityResolver,
)
from nfl_lake.platform.entities import (
    extract_player_and_team as _platform_extract_player_and_team,
)
from nfl_lake.platform.entities import (
    normalize_player_name as _platform_normalize_player_name,
)

_POS_SUFFIX_RE = re.compile(r"(?:\s+(?:wr|rb|te|qb))+\b\.?\s*$", re.IGNORECASE)
_PLACEHOLDER_PLAYER_RE = re.compile(r"^(?:other|player\s+[a-z])$", re.IGNORECASE)


@lru_cache(maxsize=16384)
def normalize_player_name(raw: object) -> str:
    """Normalize a market player display name, stripping trailing position suffixes like `WR`/`RB`."""
    if raw is None:
        return ""
    text = str(raw).strip()
    if not text:
        return ""
    base = _platform_normalize_player_name(_POS_SUFFIX_RE.sub("", text).strip())
    return _POS_SUFFIX_RE.sub("", base).strip()


@lru_cache(maxsize=16384)
def extract_player_and_team(raw: str) -> tuple[str, str | None]:
    """Extract `(player_name, canonical_team_code)` and strip trailing position suffixes."""
    player_name, team_code = _platform_extract_player_and_team(raw)
    return _POS_SUFFIX_RE.sub("", player_name).strip(), team_code


@lru_cache(maxsize=16384)
def is_placeholder_player_name(raw: object) -> bool:
    """Return True for Polymarket/bookmaker catch-all placeholders (`Other`, `Player A`, `Player B`, etc.)."""
    norm = normalize_player_name(raw)
    return bool(norm and _PLACEHOLDER_PLAYER_RE.fullmatch(norm))


def _first_name_candidates(first: str) -> tuple[str, ...]:
    if alts := _FIRST_NAME_ALTERNATIVES.get(first):
        return (first, *alts)
    return (first,)


def _hyphenated_name_matches(norm_tokens: list[str], key_tokens: list[str]) -> bool:
    if len(key_tokens) < 2 or len(norm_tokens) < 2:
        return False
    if "".join(norm_tokens) == "".join(key_tokens):
        return True
    if key_tokens[0] not in _first_name_candidates(norm_tokens[0]):
        return False
    norm_rest, key_rest = norm_tokens[1:], key_tokens[1:]
    if "".join(norm_rest) == "".join(key_rest):
        return True
    return set(norm_rest) <= set(key_rest) or set(key_rest) <= set(norm_rest)


class EntityResolver(_PlatformEntityResolver):
    """Market entity resolver adding position-suffix stripping, hyphenated fallback, and game-team priority."""

    def __init__(
        self,
        games: list[GameMatch],
        availability_by_team_week: dict[tuple[str, str, int, int], str],
        availability_by_team_season: dict[tuple[str, str, int], str],
        player_by_name_team: dict[tuple[str, str], str],
        player_by_unique_name: dict[str, str],
    ) -> None:
        super().__init__(
            games,
            availability_by_team_week,
            availability_by_team_season,
            player_by_name_team,
            player_by_unique_name,
        )
        self._week_entries: dict[tuple[str, int, int], list[tuple[str, str]]] = defaultdict(list)
        for (norm, team, season, week), gid in availability_by_team_week.items():
            self._week_entries[(team, season, week)].append((norm, gid))

        self._season_entries: dict[tuple[str, int], list[tuple[str, str]]] = defaultdict(list)
        for (norm, team, season), gid in availability_by_team_season.items():
            self._season_entries[(team, season)].append((norm, gid))

        self._catalog_entries: dict[str, list[tuple[str, str]]] = defaultdict(list)
        for (norm, team), gid in player_by_name_team.items():
            self._catalog_entries[team].append((norm, gid))

    def _lookup_in_teams(
        self,
        norm: str,
        teams: tuple[str, ...],
        game: GameMatch | None,
    ) -> tuple[str | None, str | None, str, bool]:
        tables = (
            (
                (
                    self._avail_team_week,
                    (game.season, game.week),
                    "matched_team_week",
                    lambda c: self._week_entries.get((c, game.season, game.week), ()),
                ),
                (
                    self._avail_team_season,
                    (game.season,),
                    "matched_game_roster",
                    lambda c: self._season_entries.get((c, game.season), ()),
                ),
            )
            if game is not None
            else ()
        ) + ((self._player_by_name_team, (), "matched_player_catalog", lambda c: self._catalog_entries.get(c, ())),)

        for table, sfx, state, _ in tables:
            for cand in teams:
                if gid := table.get((norm, cand, *sfx)):
                    return gid, cand, state, False

        if " " in norm:
            first, _, rest = norm.partition(" ")
            if alt_firsts := _FIRST_NAME_ALTERNATIVES.get(first):
                alt_norms = tuple(f"{alt} {rest}" for alt in alt_firsts)
                for table, sfx, state, _ in tables:
                    matches: set[tuple[str, str]] = set()
                    for cand in teams:
                        for alt_norm in alt_norms:
                            if gid := table.get((alt_norm, cand, *sfx)):
                                matches.add((gid, cand))
                    if len(matches) == 1:
                        gid, cand = next(iter(matches))
                        return gid, cand, state, False
                    if matches:
                        return None, None, "unresolved", True

        norm_tokens = norm.split()
        if len(norm_tokens) >= 2:
            for _, _, state, entries_fn in tables:
                matches = set()
                for cand in teams:
                    for key_norm, gid in entries_fn(cand):
                        if _hyphenated_name_matches(norm_tokens, key_norm.split()):
                            matches.add((gid, cand))
                if len(matches) == 1:
                    gid, cand = next(iter(matches))
                    return gid, cand, state, False
                if matches:
                    return None, None, "unresolved", True

        return None, None, "unresolved", False

    def _lookup_player(
        self, player_name: str | None, team: str | None, game: GameMatch | None
    ) -> tuple[str | None, str | None, str]:
        c_team = normalize_team_code(team)
        if is_placeholder_player_name(player_name):
            return None, c_team, "unresolved"
        norm = normalize_player_name(player_name)
        if not norm:
            return None, c_team, "unresolved"

        if game is not None:
            game_teams = (game.away_team, game.home_team)
            primary_teams = (c_team,) if (c_team and c_team in game_teams) else game_teams
            gid, resolved_team, state, ambiguous = self._lookup_in_teams(norm, primary_teams, game)
            if gid is not None:
                return gid, resolved_team, state
            if ambiguous:
                return None, c_team, "unresolved"
            if c_team and c_team not in game_teams:
                gid, resolved_team, state, ambiguous = self._lookup_in_teams(norm, (c_team,), game)
                if gid is not None:
                    return gid, resolved_team, state
                if ambiguous:
                    return None, c_team, "unresolved"
        elif c_team:
            gid, resolved_team, state, ambiguous = self._lookup_in_teams(norm, (c_team,), None)
            if gid is not None:
                return gid, resolved_team, state
            if ambiguous:
                return None, c_team, "unresolved"

        if gid := self._player_by_unique_name.get(norm):
            return gid, c_team, "matched_player_catalog"
        return None, c_team, "unresolved"


__all__ = [
    "EntityResolver",
    "GameMatch",
    "extract_player_and_team",
    "is_placeholder_player_name",
    "normalize_player_name",
    "normalize_team_code",
    "split_concatenated_teams",
]
