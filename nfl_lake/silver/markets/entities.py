"""Canonical NFL team, game, and player entity resolution for Silver market normalization."""

from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import polars as pl

from nfl_lake.platform.sql import NFL_FRANCHISE_CODES

CANONICAL_TEAMS: frozenset[str] = frozenset(NFL_FRANCHISE_CODES)

_TEAM_ALIASES: dict[str, str] = {
    "arizona cardinals": "ARI",
    "arizona": "ARI",
    "cardinals": "ARI",
    "atlanta falcons": "ATL",
    "atlanta": "ATL",
    "falcons": "ATL",
    "baltimore ravens": "BAL",
    "baltimore": "BAL",
    "ravens": "BAL",
    "buffalo bills": "BUF",
    "buffalo": "BUF",
    "bills": "BUF",
    "carolina panthers": "CAR",
    "carolina": "CAR",
    "panthers": "CAR",
    "chicago bears": "CHI",
    "chicago": "CHI",
    "bears": "CHI",
    "cincinnati bengals": "CIN",
    "cincinnati": "CIN",
    "bengals": "CIN",
    "cleveland browns": "CLE",
    "cleveland": "CLE",
    "browns": "CLE",
    "dallas cowboys": "DAL",
    "dallas": "DAL",
    "cowboys": "DAL",
    "denver broncos": "DEN",
    "denver": "DEN",
    "broncos": "DEN",
    "detroit lions": "DET",
    "detroit": "DET",
    "lions": "DET",
    "green bay packers": "GB",
    "green bay": "GB",
    "packers": "GB",
    "houston texans": "HOU",
    "houston texas": "HOU",
    "houston": "HOU",
    "texans": "HOU",
    "indianapolis colts": "IND",
    "indianapolis": "IND",
    "colts": "IND",
    "jacksonville jaguars": "JAX",
    "jacksonville": "JAX",
    "jaguars": "JAX",
    "jac": "JAX",
    "kansas city chiefs": "KC",
    "kansas city": "KC",
    "chiefs": "KC",
    "las vegas raiders": "LV",
    "las vegas": "LV",
    "oakland raiders": "LV",
    "raiders": "LV",
    "oak": "LV",
    "lvr": "LV",
    "los angeles chargers": "LAC",
    "la chargers": "LAC",
    "san diego chargers": "LAC",
    "chargers": "LAC",
    "sd": "LAC",
    "sdg": "LAC",
    "los angeles rams": "LA",
    "los angeles r": "LA",
    "la rams": "LA",
    "st. louis rams": "LA",
    "st louis rams": "LA",
    "rams": "LA",
    "lar": "LA",
    "stl": "LA",
    "miami dolphins": "MIA",
    "miami": "MIA",
    "dolphins": "MIA",
    "minnesota vikings": "MIN",
    "minnesota": "MIN",
    "vikings": "MIN",
    "new england patriots": "NE",
    "new england": "NE",
    "patriots": "NE",
    "new orleans saints": "NO",
    "new orleans": "NO",
    "saints": "NO",
    "new york giants": "NYG",
    "new york g": "NYG",
    "ny giants": "NYG",
    "giants": "NYG",
    "new york jets": "NYJ",
    "new york j": "NYJ",
    "ny jets": "NYJ",
    "jets": "NYJ",
    "philadelphia eagles": "PHI",
    "philadelphia": "PHI",
    "eagles": "PHI",
    "pittsburgh steelers": "PIT",
    "pittsburgh": "PIT",
    "steelers": "PIT",
    "san francisco 49ers": "SF",
    "san francisco": "SF",
    "49ers": "SF",
    "niners": "SF",
    "seattle seahawks": "SEA",
    "seattle": "SEA",
    "seahawks": "SEA",
    "tampa bay buccaneers": "TB",
    "tampa bay": "TB",
    "buccaneers": "TB",
    "bucs": "TB",
    "tennessee titans": "TEN",
    "tennessee": "TEN",
    "titans": "TEN",
    "washington commanders": "WAS",
    "washington football team": "WAS",
    "washington redskins": "WAS",
    "washington": "WAS",
    "commanders": "WAS",
    "wsh": "WAS",
    **{code.lower(): code for code in NFL_FRANCHISE_CODES},
}

_KALSHI_TEAM_TOKENS: frozenset[str] = frozenset({*NFL_FRANCHISE_CODES, "JAC", "LAR", "WSH", "OAK", "SD", "STL"})
_SUFFIX_PATTERN = re.compile(r"\b(jr|sr|ii|iii|iv|v)\b", re.IGNORECASE)
_NON_ALNUM_SPACE = re.compile(r"[^a-z0-9\s]")
_MULTI_SPACE = re.compile(r"\s+")
_TEAM_PAREN_PATTERN = re.compile(r"\(([A-Za-z]{2,3})\)\s*$")


def normalize_team_code(raw: str | None) -> str | None:
    """Resolve an upstream team name, nickname, or abbreviation to a canonical 32-franchise code."""
    if raw is None:
        return None
    cleaned = _MULTI_SPACE.sub(" ", raw.strip().lower())
    if not cleaned:
        return None
    if cleaned in _TEAM_ALIASES:
        return _TEAM_ALIASES[cleaned]
    upper = cleaned.upper()
    if upper in CANONICAL_TEAMS:
        return upper
    return None


def split_concatenated_teams(raw_pair: str) -> tuple[str, str] | None:
    """Split a Kalshi concatenated matchup token (e.g., `BUFNE`, `KCLAR`, `TENJAC`) into `(away, home)`."""
    upper = raw_pair.strip().upper()
    if len(upper) < 4 or len(upper) > 6:
        return None
    matches: list[tuple[str, str]] = []
    for split_idx in (2, 3):
        left = upper[:split_idx]
        right = upper[split_idx:]
        if left in _KALSHI_TEAM_TOKENS and right in _KALSHI_TEAM_TOKENS:
            c_left = normalize_team_code(left)
            c_right = normalize_team_code(right)
            if c_left and c_right and c_left != c_right:
                matches.append((c_left, c_right))
    if len(matches) == 1:
        return matches[0]
    if matches:
        for pair in matches:
            if pair[0] in CANONICAL_TEAMS and pair[1] in CANONICAL_TEAMS:
                return pair
    return None


def normalize_player_name(raw: str | None) -> str:
    """Normalize a player display name for resilient matching across books and rosters."""
    if raw is None:
        return ""
    text = unicodedata.normalize("NFKD", raw).encode("ascii", "ignore").decode("ascii")
    text = _TEAM_PAREN_PATTERN.sub("", text).strip().lower()
    text = text.replace("'", "").replace(".", "").replace("-", " ")
    text = _NON_ALNUM_SPACE.sub(" ", text)
    text = _SUFFIX_PATTERN.sub(" ", text)
    return _MULTI_SPACE.sub(" ", text).strip()


def extract_player_and_team(raw: str) -> tuple[str, str | None]:
    """Extract `(player_name, canonical_team_code)` from strings like `'Joe Burrow (CIN)'`."""
    cleaned = raw.strip()
    match = _TEAM_PAREN_PATTERN.search(cleaned)
    if match is None:
        return cleaned, None
    team_code = normalize_team_code(match.group(1))
    player_part = cleaned[: match.start()].strip()
    return player_part, team_code


@dataclass(frozen=True)
class GameMatch:
    """Canonical `silver.game` identity resolved for a market event."""

    game_id: str
    season: int
    week: int
    away_team: str
    home_team: str
    kickoff_utc: datetime | None


def _ensure_utc(value: object) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    if isinstance(value, str) and value.strip():
        try:
            parsed = datetime.fromisoformat(value.strip())
        except ValueError:
            return None
        return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)
    return None


class EntityResolver:
    """Read-only lookup index built from `silver/nfl` tables for deterministic market entity resolution."""

    def __init__(
        self,
        games: list[GameMatch],
        availability_by_team_week: dict[tuple[str, str, int, int], str],
        availability_by_team_season: dict[tuple[str, str, int], str],
        player_by_name_team: dict[tuple[str, str], str],
        player_by_unique_name: dict[str, str],
    ) -> None:
        self._games = games
        self._games_by_pair: dict[frozenset[str], list[GameMatch]] = {}
        for game in games:
            self._games_by_pair.setdefault(frozenset({game.away_team, game.home_team}), []).append(game)
        self._avail_team_week = availability_by_team_week
        self._avail_team_season = availability_by_team_season
        self._player_by_name_team = player_by_name_team
        self._player_by_unique_name = player_by_unique_name

    @classmethod
    def from_silver_nfl_dir(cls, silver_nfl_dir: Path) -> EntityResolver:
        """Load game, player, and weekly availability lookup indices from `data/silver/nfl/`."""
        games: list[GameMatch] = []
        game_path = silver_nfl_dir / "game.parquet"
        if game_path.is_file():
            frame = pl.read_parquet(
                game_path,
                columns=["game_id", "season", "week", "away_team", "home_team", "kickoff_utc"],
            )
            for row in frame.iter_rows(named=True):
                away = normalize_team_code(row["away_team"])
                home = normalize_team_code(row["home_team"])
                if away and home and row["game_id"]:
                    games.append(
                        GameMatch(
                            game_id=str(row["game_id"]),
                            season=int(row["season"]),
                            week=int(row["week"]),
                            away_team=away,
                            home_team=home,
                            kickoff_utc=_ensure_utc(row["kickoff_utc"]),
                        )
                    )

        name_to_gsis_all: dict[str, list[tuple[int, str, str | None]]] = {}
        player_by_name_team: dict[tuple[str, str], str] = {}
        gsis_to_norm_names: dict[str, set[str]] = {}
        player_path = silver_nfl_dir / "player.parquet"
        if player_path.is_file():
            p_schema = set(pl.read_parquet_schema(player_path).keys())
            p_cols = [
                c
                for c in (
                    "gsis_id",
                    "full_name",
                    "display_name",
                    "football_name",
                    "first_name",
                    "last_name",
                    "latest_team",
                    "last_season",
                )
                if c in p_schema
            ]
            p_frame = pl.read_parquet(player_path, columns=p_cols)
            for row in p_frame.iter_rows(named=True):
                gsis_id = row.get("gsis_id")
                if not gsis_id:
                    continue
                gsis_str = str(gsis_id).strip()
                latest_team = normalize_team_code(row.get("latest_team"))
                last_season = int(row["last_season"]) if row.get("last_season") is not None else 0
                raw_names: list[str] = []
                for name_col in ("full_name", "display_name"):
                    val = row.get(name_col)
                    if val:
                        raw_names.append(str(val))
                last_name = row.get("last_name")
                if last_name:
                    for first_col in ("first_name", "football_name"):
                        first_val = row.get(first_col)
                        if first_val:
                            raw_names.append(f"{first_val} {last_name}")
                seen_norms: set[str] = set()
                for raw_name in raw_names:
                    norm = normalize_player_name(raw_name)
                    if not norm or norm in seen_norms:
                        continue
                    seen_norms.add(norm)
                    gsis_to_norm_names.setdefault(gsis_str, set()).add(norm)
                    name_to_gsis_all.setdefault(norm, []).append((last_season, gsis_str, latest_team))
                    if latest_team:
                        player_by_name_team[(norm, latest_team)] = gsis_str

        player_by_unique_name: dict[str, str] = {}
        for norm, entries in name_to_gsis_all.items():
            unique_ids = {gsis for _, gsis, _ in entries}
            if len(unique_ids) == 1:
                player_by_unique_name[norm] = next(iter(unique_ids))
            else:
                sorted_entries = sorted(entries, key=lambda item: item[0], reverse=True)
                top_season = sorted_entries[0][0]
                top_ids = {gsis for s, gsis, _ in sorted_entries if s == top_season}
                if len(top_ids) == 1 and top_season >= 2024:
                    player_by_unique_name[norm] = next(iter(top_ids))

        avail_team_week: dict[tuple[str, str, int, int], str] = {}
        avail_team_season: dict[tuple[str, str, int], str] = {}
        avail_path = silver_nfl_dir / "player_week_availability.parquet"
        if avail_path.is_file():
            a_schema = set(pl.read_parquet_schema(avail_path).keys())
            a_cols = [c for c in ("season", "week", "team", "gsis_id", "full_name") if c in a_schema]
            a_frame = pl.read_parquet(avail_path, columns=a_cols)
            for row in a_frame.iter_rows(named=True):
                gsis_id = row.get("gsis_id")
                team = normalize_team_code(row.get("team"))
                if not gsis_id or not team or row.get("season") is None or row.get("week") is None:
                    continue
                gsis_str = str(gsis_id).strip()
                season_int = int(row["season"])
                week_int = int(row["week"])
                norms = set(gsis_to_norm_names.get(gsis_str, set()))
                row_norm = normalize_player_name(row.get("full_name"))
                if row_norm:
                    norms.add(row_norm)
                for norm in norms:
                    avail_team_week[(norm, team, season_int, week_int)] = gsis_str
                    avail_team_season[(norm, team, season_int)] = gsis_str

        return cls(games, avail_team_week, avail_team_season, player_by_name_team, player_by_unique_name)

    def resolve_game(
        self,
        away_team: str | None,
        home_team: str | None,
        kickoff_hint_utc: datetime | None,
        *,
        tolerance_hours: float = 48.0,
    ) -> GameMatch | None:
        """Resolve canonical `GameMatch` by team pair and kickoff proximity."""
        c_away = normalize_team_code(away_team)
        c_home = normalize_team_code(home_team)
        if not c_away or not c_home or c_away == c_home:
            return None
        candidates = self._games_by_pair.get(frozenset({c_away, c_home}), [])
        if not candidates:
            return None
        if kickoff_hint_utc is None:
            return max(candidates, key=lambda g: (g.season, g.week))
        hint_utc = _ensure_utc(kickoff_hint_utc)
        assert hint_utc is not None
        max_delta = timedelta(hours=tolerance_hours)
        scored: list[tuple[float, int, GameMatch]] = []
        for game in candidates:
            if game.kickoff_utc is None:
                continue
            delta = abs(game.kickoff_utc - hint_utc)
            if delta <= max_delta:
                orientation_penalty = 0 if (game.away_team == c_away and game.home_team == c_home) else 1
                scored.append((delta.total_seconds(), orientation_penalty, game))
        if not scored:
            return None
        scored.sort(key=lambda item: (item[0], item[1]))
        return scored[0][2]

    def resolve_player(
        self,
        player_name: str | None,
        *,
        team: str | None = None,
        game: GameMatch | None = None,
    ) -> tuple[str | None, str | None, str]:
        """Resolve `(gsis_id, canonical_team, entity_match_state)` for a player prop."""
        norm = normalize_player_name(player_name)
        c_team = normalize_team_code(team)
        if not norm:
            return None, c_team, "unresolved"

        if game is not None and c_team is not None:
            hit = self._avail_team_week.get((norm, c_team, game.season, game.week))
            if hit:
                return hit, c_team, "matched_team_week"
            hit = self._avail_team_season.get((norm, c_team, game.season))
            if hit:
                return hit, c_team, "matched_game_roster"

        if game is not None:
            teams_to_try = [c_team] if c_team is not None else [game.away_team, game.home_team]
            for candidate_team in teams_to_try:
                if candidate_team is None:
                    continue
                hit = self._avail_team_week.get((norm, candidate_team, game.season, game.week))
                if hit:
                    return hit, candidate_team, "matched_team_week"
            for candidate_team in teams_to_try:
                if candidate_team is None:
                    continue
                hit = self._avail_team_season.get((norm, candidate_team, game.season))
                if hit:
                    return hit, candidate_team, "matched_game_roster"
            for candidate_team in teams_to_try:
                if candidate_team is None:
                    continue
                hit = self._player_by_name_team.get((norm, candidate_team))
                if hit:
                    return hit, candidate_team, "matched_player_catalog"

        if c_team is not None:
            hit = self._player_by_name_team.get((norm, c_team))
            if hit:
                return hit, c_team, "matched_player_catalog"

        hit = self._player_by_unique_name.get(norm)
        if hit:
            return hit, c_team, "matched_player_catalog"

        return None, c_team, "unresolved"
