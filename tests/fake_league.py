"""A generated 32-team league, written as the upstream nflverse files that `update` reads.

Seasons 2015 and 2016 are complete: 17 weeks, with four teams on a bye in each of weeks 4-11. 2016 also has a
postseason of sixteen teams: eight wild-card games in week 18, four divisional games between their winners in week 19
and two conference games in week 20, so the rows of the later rounds average 17 and 18 games in a season window, more
than the 16 that DuckDB adds up in window order (docs/DATA_VERIFICATION.md 3.4). DuckDB 2.0.1 adds some of those
player frames out of order, and every team frame of the league in order. 2025 is in progress: weeks 1-6 played, week 7
next, weeks 8 and 9 on the schedule, byes in weeks 5-9. Every regular-season week has a Thursday, an early and a late
Sunday, a Sunday night and a Monday game. Rosters, injury reports and depth charts start in 2016, where the catalog
starts ingesting rosters and charts. A team-week lists 16 skill players (3 QB, 4 RB, 6 WR, 3 TE), 5 linemen and 11
defenders on its roster, and its chart lists every one of the skill players: a weekly chart in 2016, snapshots in 2025.
The defenders are on the field for every defensive snap and have no stat lines. Rosters cover the played weeks and the
week in progress, never a bye. Box scores add up and equal the play-by-play sums, every 2016 injury report row has its
time, every played team-game has a game status on its injury report, and FTN charts every play of every 2025 game
played.
Next Gen Stats leave the rushing yards over expected empty before 2018, as upstream's do.

The cases, by the constant that names them:
- TRADE: a receiver traded on the Tuesday of 2016 week 9, who stays with his new team in 2025. His old team's chart
  still lists him that week; his new team plays the early Sunday game and his old team the late one.
- QB_RULED_OUT: a starter ruled Out and inactive in 2016 week 9 while the chart lists him first; the backup starts, and
  two quarterbacks play. In week 10 the chart lists the backup and the starter is back.
- SURPRISE_START: a backup who starts 2016 weeks 7 and 8 with no injury report, while the starter plays as the second
  quarterback; in week 9 the starter starts again while the chart still lists the backup.
- STALE_SUSPENSION: a receiver the 2016 week-12 roster lists SUS while his chart lists him and he plays.
- FULLBACK: a fullback listed at depth 1 beside the team's first running back, in both chart eras.
- PRESEASON_CUTS: every 2016 week-1 roster lists 81 players ACT or INA, four skill players and 45 linemen of them cut
  before week 2 and on no chart.
- ON_RESERVE: a receiver on reserve from 2025 week 6, whom the snapshots keep listing.
- NOT_IN_PLAYERS: a quarterback on every 2025 roster of his team and on no chart, the one rostered player whom
  players.parquet does not have.
- RETRACTABLE_ROOF: five stadiums whose schedule rows say open or closed once a game is played and nothing before.
  Each of the five teams has a 2025 home game still to play, and DAL's next game is one of them.
- GAME_DAY_INACTIVE: every team's fifth receiver is inactive in every week it plays.
- POSITION_TODAY: a receiver on every roster, depth chart and snap count whom players.parquet and the stat lines list
  as a tight end, since upstream writes a player's position today into every season he played.
- TRIES_KNEEL_AND_SPIKE: a team's first game of 2025 also has, in its play-by-play only, a failed two-point pass and
  run and a kneel and a spike by its quarterback inside the 20, each for no gain.
- SCRAMBLE: in the same game, also in its play-by-play only, a scramble by that quarterback outside the 20, for no
  gain.
- FUMBLES_LOST: in the same game the team also loses a fumble on a sack, a run and a reception, and a punt it muffs.
  Its team stats count all four and no player line does. Only the reception's fumble is on its play, written as
  upstream writes one: the play's epa counts the fumble, while its qb_epa, the passer's credit, stops at the catch.
- SPECIAL_TEAMS_ONLY: in the same game a receiver who never plays offense plays special teams only, with a stat line
  that holds no offensive stat, as upstream writes one for a special-teams tackle.
- NEUTRAL_SITE: a team's 2025 week-3 game is played in London: the schedule lists it at a neutral site, under
  Wembley's own stadium id, as it lists most games abroad.
- 2015 lookback: every 2015 wide receiver line is the same, so through 2015 every defense allows wide receivers
  LOOKBACK_WR_POINTS_PER_GAME DraftKings points a game.

Play EPA, expected pass rates and expected fantasy points are almost never exact binary fractions, and most DraftKings
points are not either (2015's identical receiver lines are), so a float sum of three or more of them taken in another
row order can come out different in its last bit. That is why three or
more players at each of QB, RB, WR and TE have stat lines in every team-game but QB_RULED_OUT's, which has two
quarterbacks.
"""

from __future__ import annotations

import functools
import random
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from typing import NamedTuple
from zoneinfo import ZoneInfo

import polars as pl

EASTERN = ZoneInfo("America/New_York")
TEAMS = (
    *("ARI", "ATL", "BAL", "BUF", "CAR", "CHI", "CIN", "CLE", "DAL", "DEN", "DET", "GB", "HOU", "IND", "JAX", "KC"),
    *("LA", "LAC", "LV", "MIA", "MIN", "NE", "NO", "NYG", "NYJ", "PHI", "PIT", "SEA", "SF", "TB", "TEN", "WAS"),
)
DATASETS_NOT_GENERATED = ("pbp_participation",)
LOOKBACK_SEASON = 2015
LOOKBACK_WR_POINTS_PER_GAME = 36.0


@dataclass(frozen=True)
class Season:
    first_thursday: date
    weeks: int
    played_weeks: int
    bye_weeks: range
    first_team_on_bye: int
    postseason_rounds: tuple[str, ...] = ()

    @property
    def last_week(self) -> int:
        return self.weeks + len(self.postseason_rounds)

    @property
    def roster_weeks(self) -> int:
        """The played weeks and the week in progress."""
        return min(self.last_week, self.played_weeks + 1)


SEASONS = {
    2015: Season(date(2015, 9, 10), weeks=17, played_weeks=17, bye_weeks=range(4, 12), first_team_on_bye=0),
    2016: Season(
        date(2016, 9, 8),
        weeks=17,
        played_weeks=20,
        bye_weeks=range(4, 12),
        first_team_on_bye=16,
        postseason_rounds=("WC", "DIV", "CON"),
    ),
    2025: Season(date(2025, 9, 4), weeks=9, played_weeks=6, bye_weeks=range(5, 10), first_team_on_bye=0),
}
FIRST_SEASON_WITH = {
    "rosters": 2016,
    "next_gen_stats": 2016,
    "rushing_yards_over_expected": 2018,
    "expected_points": 2016,
    "pfr": 2018,
    "ftn": 2022,
}

TRADE = {"season": 2016, "week": 9, "player": "00-BUFWR2", "from": "BUF", "to": "NYJ"}
QB_RULED_OUT = {"season": 2016, "week": 9, "team": "PIT", "starter": "00-PITQB1", "backup": "00-PITQB2"}
SURPRISE_START = {"season": 2016, "weeks": (7, 8), "team": "NE", "backup": "00-NEQB2"}
STALE_SUSPENSION = {"season": 2016, "week": 12, "team": "KC", "player": "00-KCWR3"}
FULLBACK = {"team": "SF", "player": "00-SFFB1"}
PRESEASON_CUTS = {
    "season": 2016,
    "week": 1,
    "skill_roles": ("CU1", "CU2", "CU3", "CU4"),
    "line_roles": tuple(f"CL{number:02d}" for number in range(1, 46)),
}
ON_RESERVE = {"season": 2025, "from_week": 6, "team": "LA", "player": "00-LAWR1"}
NOT_IN_PLAYERS = {"season": 2025, "team": "MIA", "player": "00-MIAQB4"}
RETRACTABLE_ROOF = {"ARI": "PHO00", "ATL": "ATL97", "DAL": "DAL00", "HOU": "HOU00", "IND": "IND00"}
DOMES = frozenset({"DET", "LV", "MIN", "NO"})
GAME_DAY_INACTIVE = "WR5"
POSITION_TODAY = {"player": "00-PHIWR2", "position": "TE"}
TRIES_KNEEL_AND_SPIKE = {"season": 2025, "week": 1, "team": "BAL"}
SCRAMBLE = {"season": 2025, "week": 1, "team": "BAL"}
FUMBLES_LOST = {"season": 2025, "week": 1, "team": "BAL", "sack": 1, "rushing": 1, "receiving": 1, "muffed_punt": 1}
SPECIAL_TEAMS_ONLY = {"season": 2025, "week": 1, "team": "BAL", "player": "00-BALWR6", "special_teams_snaps": 12}
NEUTRAL_SITE = {"season": 2025, "week": 3, "team": "JAX", "stadium_id": "LON00", "stadium": "Wembley Stadium"}

PINNED_GAMES = {
    (2016, 9): (("NYJ", "JAX", "early"), ("BUF", "TEN", "late")),
    (2025, 7): (("ARI", "SEA", "early"), ("ATL", "CAR", "late")),
    (2025, 8): (("DAL", "NYG", "early"),),
    (2025, 9): (("HOU", "TEN", "early"), ("IND", "PIT", "late")),
}
SLOT_KICKOFFS = {
    "thursday": (0, "20:15"),
    "early": (3, "13:00"),
    "late": (3, "16:25"),
    "night": (3, "20:20"),
    "monday": (4, "20:15"),
}
SLOTS_BEFORE_EARLY = ("thursday", "night", "monday", "late", "late", "late")
POSTSEASON_TEAMS = (
    *("SEA", "GB", "DET", "NYG", "HOU", "LV", "DAL", "ATL"),
    *("ARI", "CAR", "CHI", "CIN", "DEN", "IND", "MIN", "TB"),
)
POSTSEASON_SLOTS = ("early", "late", "night", "monday") * 2

SKILL_ROLES = (
    *("QB1", "QB2", "QB3"),
    *("RB1", "RB2", "RB3", "RB4"),
    *("WR1", "WR2", "WR3", "WR4", "WR5", "WR6"),
    *("TE1", "TE2", "TE3"),
)
LINE_POSITIONS = {"OL1": "T", "OL2": "G", "OL3": "C", "OL4": "G", "OL5": "T"}
DEFENSE_POSITIONS = {
    "DL1": "DE",
    "DL2": "DT",
    "DL3": "DT",
    "DL4": "DE",
    "LB1": "OLB",
    "LB2": "ILB",
    "LB3": "OLB",
    "CB1": "CB",
    "CB2": "CB",
    "S1": "FS",
    "S2": "SS",
}
CUT_SKILL_POSITIONS = {"CU1": "WR", "CU2": "WR", "CU3": "RB", "CU4": "TE"}
ROLES_THAT_PLAY = {
    "QB": ("QB1", "QB2", "QB3"),
    "RB": ("RB1", "RB2", "RB3"),
    "WR": ("WR1", "WR2", "WR3", "WR4"),
    "TE": ("TE1", "TE2", "TE3"),
}
OFFENSE_ROLES = tuple(role for roles in ROLES_THAT_PLAY.values() for role in roles)
QUESTIONABLE_ROLES = ("TE3", "WR6", "RB3", "QB3")

RECEIVING_LINES = {
    "WR1": (9, 6, 75),
    "WR2": (7, 5, 55),
    "WR3": (5, 3, 30),
    "WR4": (2, 0, 0),
    "TE1": (5, 4, 40),
    "TE2": (2, 1, 9),
    "TE3": (1, 1, 6),
    "RB1": (3, 2, 14),
    "RB2": (2, 1, 6),
    "FB1": (1, 1, 4),
}
RECEIVING_YARD_SWINGS = {"WR1": 9, "WR2": 4, "WR3": 2, "TE1": 3, "TE3": 1}
DEPTH_OF_TARGET = {"WR1": 12, "WR2": 10, "WR3": 9, "WR4": 8, "TE1": 7, "TE2": 6, "TE3": 5, "RB1": 1, "RB2": 0, "FB1": 1}
OFFENSE_SNAP_SHARES = {
    "QB1": 1.0,
    "QB2": 0.03,
    "QB3": 0.02,
    "RB1": 0.62,
    "RB2": 0.36,
    "RB3": 0.06,
    "FB1": 0.22,
    "WR1": 0.94,
    "WR2": 0.86,
    "WR3": 0.64,
    "WR4": 0.24,
    "TE1": 0.84,
    "TE2": 0.42,
    "TE3": 0.08,
}
SPECIAL_TEAMS_SNAPS = {"RB2": 10, "WR3": 8}
SPECIAL_TEAMS_PLAYS = 26
NON_SCORING_YARDLINES = (75, 70, 64, 58, 52, 46, 40, 34, 28, 22, 16, 9)
EPA_BY_PLAY = {
    "complete": (0.35, 0.045),
    "incomplete": (-0.55, 0.0),
    "interception": (-3.1, 0.0),
    "sack": (-1.6, 0.0),
    "run": (-0.25, 0.07),
}
EPA_OF_A_FUMBLE_LOST_AFTER_THE_CATCH = -3.8


@dataclass(frozen=True)
class Player:
    gsis_id: str
    team: str
    role: str
    position: str
    depth_chart_position: str
    position_today: str
    number: int

    @property
    def full_name(self) -> str:
        return f"{self.team} {self.role}"

    @property
    def pfr_id(self) -> str:
        return f"{self.team}{self.role}P"

    @property
    def espn_id(self) -> str:
        return str(100000 + self.number)


def player_id(team: str, role: str) -> str:
    return f"00-{team}{role}"


def skill_roles(team: str) -> tuple[str, ...]:
    return tuple("FB1" if role == "RB4" and team == FULLBACK["team"] else role for role in SKILL_ROLES)


class RolePositions(NamedTuple):
    position: str
    depth_chart_position: str
    position_today: str


def _positions_of_roles(team: str) -> dict[str, RolePositions]:
    positions = {
        role: RolePositions("RB" if role == "FB1" else role[:2], role[:2], role[:2]) for role in skill_roles(team)
    }
    positions |= {
        role: RolePositions(position, position, position)
        for role, position in (LINE_POSITIONS | DEFENSE_POSITIONS | CUT_SKILL_POSITIONS).items()
    }
    for number, role in enumerate(PRESEASON_CUTS["line_roles"]):
        line_position = "TGC"[number % 3]
        positions[role] = RolePositions(line_position, line_position, line_position)
    return positions


@functools.cache
def players() -> dict[str, Player]:
    """Every player of the league by gsis_id, with the team he starts the league with."""
    registry: dict[str, Player] = {}
    for team in TEAMS:
        for role, positions in _positions_of_roles(team).items():
            registry[player_id(team, role)] = Player(player_id(team, role), team, role, *positions, len(registry))
    moved = registry[POSITION_TODAY["player"]]
    registry[moved.gsis_id] = replace(moved, position_today=POSITION_TODAY["position"])
    extra = NOT_IN_PLAYERS["player"]
    registry[extra] = Player(extra, NOT_IN_PLAYERS["team"], "QB4", "QB", "QB", "QB", len(registry))
    return registry


@dataclass(frozen=True)
class Game:
    season: int
    week: int
    home: str
    away: str
    slot: str

    @property
    def game_id(self) -> str:
        return f"{self.season}_{self.week:02d}_{self.away}_{self.home}"

    @property
    def gameday(self) -> date:
        return SEASONS[self.season].first_thursday + timedelta(weeks=self.week - 1, days=SLOT_KICKOFFS[self.slot][0])

    @property
    def gametime(self) -> str:
        return SLOT_KICKOFFS[self.slot][1]

    @property
    def kickoff_utc(self) -> datetime:
        return datetime.combine(self.gameday, time.fromisoformat(self.gametime), EASTERN).astimezone(UTC)

    @property
    def played(self) -> bool:
        return self.week <= SEASONS[self.season].played_weeks

    @property
    def game_type(self) -> str:
        config = SEASONS[self.season]
        return "REG" if self.week <= config.weeks else config.postseason_rounds[self.week - config.weeks - 1]

    @property
    def season_type(self) -> str:
        return "REG" if self.game_type == "REG" else "POST"

    def opponent_of(self, team: str) -> str:
        return self.away if team == self.home else self.home


def teams_on_bye(season: int, week: int) -> frozenset[str]:
    config = SEASONS[season]
    if week not in config.bye_weeks:
        return frozenset()
    first = config.first_team_on_bye + 4 * (week - config.bye_weeks.start)
    return frozenset(TEAMS[(first + offset) % len(TEAMS)] for offset in range(4))


def _postseason(season: int, config: Season) -> list[Game]:
    playing = list(POSTSEASON_TEAMS) if config.postseason_rounds else []
    games: list[Game] = []
    for week in range(config.weeks + 1, config.last_week + 1):
        round_games = [
            Game(season, week, home, away, slot)
            for home, away, slot in zip(playing[0::2], playing[1::2], POSTSEASON_SLOTS, strict=False)
        ]
        games += round_games
        playing = [_winner(game) for game in round_games]
    return games


def _winner(game: Game) -> str:
    home_points, away_points = team_game(game, game.home).points, team_game(game, game.away).points
    return game.home if home_points > away_points else game.away


@functools.cache
def schedule() -> tuple[Game, ...]:
    """Every game of the league, played or not, in kickoff order."""
    games: list[Game] = []
    for season, config in SEASONS.items():
        for week in range(1, config.weeks + 1):
            pinned = PINNED_GAMES.get((season, week), ())
            taken = teams_on_bye(season, week) | {team for home, away, _ in pinned for team in (home, away)}
            free = [team for team in TEAMS if team not in taken]
            random.Random(f"pairs-{season}-{week}").shuffle(free)
            open_slots = list(SLOTS_BEFORE_EARLY)
            for _, _, slot in pinned:
                if slot in open_slots:
                    open_slots.remove(slot)
            games += [Game(season, week, home, away, slot) for home, away, slot in pinned]
            for index in range(0, len(free), 2):
                slot = open_slots.pop(0) if open_slots else "early"
                games.append(Game(season, week, free[index], free[index + 1], slot))
        games += _postseason(season, config)
    return tuple(sorted(games, key=lambda game: (game.kickoff_utc, game.game_id)))


@functools.cache
def games_by_team_week() -> dict[tuple[int, int, str], Game]:
    return {(game.season, game.week, team): game for game in schedule() for team in (game.home, game.away)}


def previous_game_week(season: int, week: int, team: str) -> int | None:
    weeks = [earlier for earlier in range(week - 1, 0, -1) if (season, earlier, team) in games_by_team_week()]
    return weeks[0] if weeks else None


def is_after_trade(season: int, week: int) -> bool:
    return (season, week) >= (TRADE["season"], TRADE["week"])


def roles_for(season: int, week: int, team: str) -> dict[str, str]:
    """The player in each offensive role of `team`'s game that week."""
    roles = {role: player_id(team, role) for role in OFFENSE_ROLES}
    if team == FULLBACK["team"]:
        roles["FB1"] = FULLBACK["player"]
    after_trade = is_after_trade(season, week)
    if after_trade and team == TRADE["from"]:
        roles |= {"WR2": player_id(team, "WR3"), "WR3": player_id(team, "WR4"), "WR4": player_id(team, "WR6")}
    if after_trade and team == TRADE["to"]:
        roles |= {"WR3": TRADE["player"], "WR4": player_id(team, "WR3")}
    if (season, week, team) == (QB_RULED_OUT["season"], QB_RULED_OUT["week"], QB_RULED_OUT["team"]):
        roles |= {"QB1": QB_RULED_OUT["backup"], "QB2": player_id(team, "QB3")}
        del roles["QB3"]
    if (season, team) == (SURPRISE_START["season"], SURPRISE_START["team"]) and week in SURPRISE_START["weeks"]:
        roles |= {"QB1": SURPRISE_START["backup"], "QB2": player_id(team, "QB1")}
    if (season, team) == (ON_RESERVE["season"], ON_RESERVE["team"]) and week >= ON_RESERVE["from_week"]:
        roles |= {
            "WR1": player_id(team, "WR2"),
            "WR2": player_id(team, "WR3"),
            "WR3": player_id(team, "WR4"),
            "WR4": player_id(team, "WR6"),
        }
    return roles


def skill_players(season: int, week: int, team: str) -> list[str]:
    """The skill players `team` has that week, in role order: the ones its chart lists."""
    listed = [player_id(team, role) for role in skill_roles(team)]
    after_trade = is_after_trade(season, week)
    if after_trade and team == TRADE["from"]:
        listed.remove(TRADE["player"])
    if after_trade and team == TRADE["to"]:
        listed.insert(listed.index(player_id(team, "WR4")), TRADE["player"])
    return listed


def roster(season: int, week: int, team: str) -> dict[str, str]:
    """The team's weekly roster once the week's game is played: gsis_id -> status.

    Its game-day inactives are INA, as upstream marks them from 2019; upstream's 2016-2018 rosters mark nobody INA.
    """
    statuses = dict.fromkeys(skill_players(season, week, team), "ACT")
    statuses |= dict.fromkeys((player_id(team, role) for role in LINE_POSITIONS | DEFENSE_POSITIONS), "ACT")
    if (season, week) == (PRESEASON_CUTS["season"], PRESEASON_CUTS["week"]):
        cut_roles = PRESEASON_CUTS["skill_roles"] + PRESEASON_CUTS["line_roles"]
        statuses |= dict.fromkeys((player_id(team, role) for role in cut_roles), "ACT")
    if (season, team) == (NOT_IN_PLAYERS["season"], NOT_IN_PLAYERS["team"]):
        statuses[NOT_IN_PLAYERS["player"]] = "ACT"
    statuses[player_id(team, GAME_DAY_INACTIVE)] = "INA"
    if (season, week, team) == (QB_RULED_OUT["season"], QB_RULED_OUT["week"], QB_RULED_OUT["team"]):
        statuses[QB_RULED_OUT["starter"]] = "INA"
    if (season, week, team) == (STALE_SUSPENSION["season"], STALE_SUSPENSION["week"], STALE_SUSPENSION["team"]):
        statuses[STALE_SUSPENSION["player"]] = "SUS"
    if (season, team) == (ON_RESERVE["season"], ON_RESERVE["team"]) and week >= ON_RESERVE["from_week"]:
        statuses[ON_RESERVE["player"]] = "RES"
    return statuses


def roster_before_kickoff(season: int, week: int, team: str) -> dict[str, str]:
    """The same roster as upstream lists it before the team's game: nobody is inactive yet."""
    return {gsis_id: "ACT" if status == "INA" else status for gsis_id, status in roster(season, week, team).items()}


def depth_order(season: int, week: int, team: str) -> dict[str, list[str]]:
    """The team's skill players by depth at each chart position before its game that week.

    A chart reflects the team's previous game, and the snapshots keep the reserve receiver where he last played.
    """
    reference_week = previous_game_week(season, week, team) or week
    if (season, team) == (ON_RESERVE["season"], ON_RESERVE["team"]):
        reference_week = min(reference_week, ON_RESERVE["from_week"] - 1)
    roles = roles_for(season, reference_week, team)
    listed = skill_players(season, reference_week, team)
    order: dict[str, list[str]] = {}
    for position, playing_roles in ROLES_THAT_PLAY.items():
        playing = [roles[role] for role in playing_roles if role in roles]
        bench = [
            gsis_id
            for gsis_id in listed
            if players()[gsis_id].depth_chart_position == position and gsis_id not in playing
        ]
        order[position] = playing + bench
    if team == FULLBACK["team"]:
        order["FB"] = [FULLBACK["player"]]
    return order


def implied_points(game: Game, team: str) -> float:
    spread, total = betting_line(game)
    return (total + spread) / 2 if team == game.home else (total - spread) / 2


class BettingLine(NamedTuple):
    home_spread: float
    total: float


def betting_line(game: Game) -> BettingLine:
    strength = {team: index % 7 - 3 for index, team in enumerate(TEAMS)}
    return BettingLine(float(strength[game.home] - strength[game.away]) + 1.5, 45.5)


@dataclass(frozen=True)
class TeamGame:
    """One team's side of a played game: its players' box-score lines and its plays, which add up to them."""

    game: Game
    team: str
    roles: dict[str, str]
    lines: dict[str, dict[str, float]]
    plays: tuple[dict[str, object], ...]
    touchdowns: int
    field_goals: int
    interceptions: int

    @property
    def opponent(self) -> str:
        return self.game.opponent_of(self.team)

    @property
    def defense_snaps(self) -> int:
        return len(team_game(self.game, self.opponent).plays)

    @property
    def points(self) -> int:
        return 7 * self.touchdowns + 3 * self.field_goals


def _split(total: int, parts: int) -> list[int]:
    return [total // parts + (index < total % parts) for index in range(parts)]


class PlayGain(NamedTuple):
    yards: int
    scored: bool


def _gains(plays: int, yards: int, touchdown_gains: list[int]) -> list[PlayGain]:
    if plays == 0:
        return []
    others = _split(yards - sum(touchdown_gains), plays - len(touchdown_gains))
    return [PlayGain(gain, False) for gain in others] + [PlayGain(gain, True) for gain in touchdown_gains]


def _catches(receptions: int, yards: int, touchdowns: int) -> list[PlayGain]:
    return _gains(receptions, yards, [min(6 + 5 * index, yards // max(receptions, 1)) for index in range(touchdowns)])


def _carries(carries: int, yards: int, touchdowns: int) -> list[PlayGain]:
    return _gains(carries, yards, [1 + index % 3 for index in range(touchdowns)])


@functools.cache
def team_game(game: Game, team: str) -> TeamGame:
    """The team's lines and plays in a played game, the same on every call."""
    rng = random.Random(f"{game.game_id}-{team}")
    roles = roles_for(game.season, game.week, team)
    lookback = game.season == LOOKBACK_SEASON
    receiving: dict[str, tuple[int, int, int, int]] = {}
    for role, (targets, receptions, yards) in RECEIVING_LINES.items():
        if role not in roles:
            continue
        touchdowns = int(role == "WR1")
        if role == "TE1":
            touchdowns = int(rng.random() < (0.3 if lookback else 0.15))
        if not lookback:
            yards += RECEIVING_YARD_SWINGS.get(role, 0) * rng.randint(-3, 3)
            if role == "WR4":
                receptions = rng.randint(0, 2)
                yards = 8 * receptions + (rng.randint(0, 3) if receptions else 0)
            if role == "WR2":
                touchdowns = int(rng.random() < 0.15)
        receiving[role] = (targets, receptions, yards, touchdowns)
    interceptions = rng.choice((0, 0, 1, 1, 1, 2))
    passing_touchdowns = sum(touchdowns for *_, touchdowns in receiving.values())
    rushing_touchdowns = rng.choice((0, 1, 1, 2))
    touchdown_points = 7 * (passing_touchdowns + rushing_touchdowns)
    field_goals = min(5, max(0, round((implied_points(game, team) + rng.randint(-4, 4) - touchdown_points) / 3)))
    swing = rng.randint(-3, 3)
    rushing = {
        "QB1": (2, 6, 0),
        "QB2": (1, rng.randint(1, 5), 0),
        "QB3": (1, rng.randint(1, 4), 0),
        "RB1": (15 + swing, 62 + 13 * swing, rushing_touchdowns),
        "RB2": (6, 24 + swing, 0),
        "RB3": (2, rng.randint(3, 11), 0),
        "FB1": (2, 5, 0),
    }
    rushing = {role: line for role, line in rushing.items() if role in roles}

    passes: list[tuple[str, str | None, int, bool]] = []
    for role, (targets, receptions, yards, touchdowns) in receiving.items():
        passes += [("complete", roles[role], gain, scored) for gain, scored in _catches(receptions, yards, touchdowns)]
        passes += [("incomplete", roles[role], 0, False)] * (targets - receptions)
    passes += [("interception", None, 0, False)] * interceptions + [("sack", None, 0, False)]
    runs = [
        ("run", roles[role], gain, scored)
        for role, (carries, yards, touchdowns) in rushing.items()
        for gain, scored in _carries(carries, yards, touchdowns)
    ]
    rng.shuffle(passes)
    rng.shuffle(runs)
    spaced = [(index / len(passes), play) for index, play in enumerate(passes)]
    spaced += [((index + 0.5) / len(runs), play) for index, play in enumerate(runs)]
    ordered = [play for _, play in sorted(spaced, key=lambda pair: pair[0])]
    plays = tuple(
        _play(game, team, roles["QB1"], kind, gsis_id, gain, scored, index, len(ordered), rng)
        for index, (kind, gsis_id, gain, scored) in enumerate(ordered)
    )
    if _is_the_game_of(FUMBLES_LOST, game, team):
        plays = _with_catches_fumbled_away(plays, FUMBLES_LOST["receiving"])
    on_special_teams_only = (
        {"special teams only": SPECIAL_TEAMS_ONLY["player"]} if _is_the_game_of(SPECIAL_TEAMS_ONLY, game, team) else {}
    )
    lines = _lines(roles | on_special_teams_only, receiving, rushing, interceptions, plays, rng)
    return TeamGame(
        game, team, roles, lines, plays, passing_touchdowns + rushing_touchdowns, field_goals, interceptions
    )


def _play(
    game: Game,
    team: str,
    quarterback: str,
    kind: str,
    gsis_id: str | None,
    gain: int,
    scored: bool,
    index: int,
    play_count: int,
    rng: random.Random,
) -> dict[str, object]:
    is_pass = kind != "run"
    base, per_yard = EPA_BY_PLAY[kind]
    epa = round(1.9 + rng.uniform(0, 1.2) if scored else base + per_yard * gain + rng.uniform(-0.4, 0.4), 3)
    xpass = round(rng.uniform(0.3, 0.8), 4)
    return {
        "posteam": team,
        "defteam": game.opponent_of(team),
        "qtr": float(1 + 4 * index // play_count),
        "yardline_100": float(
            gain if scored else max(NON_SCORING_YARDLINES[index % len(NON_SCORING_YARDLINES)], gain + 1)
        ),
        "wp": round(rng.uniform(0.12, 0.88), 3),
        "play_type": "pass" if is_pass else "run",
        "qb_dropback": float(is_pass),
        "pass_attempt": float(is_pass),
        "rush_attempt": float(not is_pass),
        "sack": float(kind == "sack"),
        "interception": float(kind == "interception"),
        "two_point_attempt": 0.0,
        "qb_kneel": 0.0,
        "qb_spike": 0.0,
        "qb_scramble": 0.0,
        "passer_player_id": quarterback if is_pass else None,
        "passer_id": quarterback if is_pass else None,
        "receiver_player_id": gsis_id if is_pass else None,
        "rusher_player_id": None if is_pass else gsis_id,
        "passing_yards": float(gain) if kind == "complete" else None,
        "rushing_yards": None if is_pass else float(gain),
        "lateral_rushing_yards": 0.0,
        "pass_touchdown": float(scored and is_pass),
        "rush_touchdown": float(scored and not is_pass),
        "touchdown": float(scored),
        "td_team": team if scored else None,
        "td_player_id": gsis_id if scored else None,
        "epa": epa,
        "qb_epa": epa,
        "pass": float(is_pass),
        "xpass": xpass,
        "pass_oe": 100 * (float(is_pass) - xpass),
        "fumble": 0.0,
        "safety": 0.0,
        "defensive_two_point_conv": 0.0,
        "tackle_with_assist": 0.0,
    }


def _with_catches_fumbled_away(plays: tuple[dict[str, object], ...], fumbles: int) -> tuple[dict[str, object], ...]:
    catches = [index for index, play in enumerate(plays) if play["passing_yards"] and not play["touchdown"]]
    fumbled = set(catches[:fumbles])
    return tuple(
        play | {"fumble": 1.0, "epa": round(play["epa"] + EPA_OF_A_FUMBLE_LOST_AFTER_THE_CATCH, 3)}
        if index in fumbled
        else play
        for index, play in enumerate(plays)
    )


def plays_only_in_play_by_play(game: Game, team: str) -> tuple[dict[str, object], ...]:
    """TRIES_KNEEL_AND_SPIKE's and SCRAMBLE's plays of the team's game, which no box score counts: a failed two-point
    pass and run and a kneel and a spike by the quarterback inside the 20, and a scramble by him outside it, each for
    no gain."""
    roles = roles_for(game.season, game.week, team)
    plays: list[dict[str, object]] = []
    if _is_the_game_of(TRIES_KNEEL_AND_SPIKE, game, team):
        plays += [
            {
                "play_type": "pass",
                "qtr": 2.0,
                "yardline_100": 2.0,
                "wp": 0.55,
                "qb_dropback": 1.0,
                "pass_attempt": 1.0,
                "two_point_attempt": 1.0,
                "passer_player_id": roles["QB1"],
                "passer_id": roles["QB1"],
                "receiver_player_id": roles["TE1"],
                "two_point_conv_result": "failure",
            },
            {
                "play_type": "run",
                "qtr": 4.0,
                "yardline_100": 2.0,
                "wp": 0.6,
                "rush_attempt": 1.0,
                "two_point_attempt": 1.0,
                "rusher_player_id": roles["RB1"],
                "two_point_conv_result": "failure",
            },
            {
                "play_type": "qb_spike",
                "qtr": 2.0,
                "yardline_100": 14.0,
                "wp": 0.5,
                "pass_attempt": 1.0,
                "qb_spike": 1.0,
                "passer_player_id": roles["QB1"],
            },
            {
                "play_type": "qb_kneel",
                "qtr": 4.0,
                "yardline_100": 12.0,
                "wp": 0.97,
                "rush_attempt": 1.0,
                "qb_kneel": 1.0,
                "rusher_player_id": roles["QB1"],
                "rushing_yards": 0.0,
            },
        ]
    if _is_the_game_of(SCRAMBLE, game, team):
        plays.append(
            {
                "play_type": "run",
                "qtr": 3.0,
                "yardline_100": 30.0,
                "wp": 0.45,
                "qb_dropback": 1.0,
                "rush_attempt": 1.0,
                "qb_scramble": 1.0,
                "rusher_player_id": roles["QB1"],
                "passer_id": roles["QB1"],
                "rushing_yards": 0.0,
            }
        )
    rng = random.Random(f"{game.game_id}-{team}-play-by-play-only")
    return tuple(_play_for_no_gain(game, team, rng) | play for play in plays)


def _is_the_game_of(case: dict[str, object], game: Game, team: str) -> bool:
    return (game.season, game.week, team) == (case["season"], case["week"], case["team"])


def _play_for_no_gain(game: Game, team: str, rng: random.Random) -> dict[str, object]:
    epa = round(rng.uniform(-0.9, 0.3), 3)
    return {
        "posteam": team,
        "defteam": game.opponent_of(team),
        **dict.fromkeys(("qb_dropback", "pass_attempt", "rush_attempt", "sack", "interception"), 0.0),
        **dict.fromkeys(("two_point_attempt", "qb_kneel", "qb_spike", "qb_scramble"), 0.0),
        "passer_player_id": None,
        "passer_id": None,
        "receiver_player_id": None,
        "rusher_player_id": None,
        "passing_yards": None,
        "rushing_yards": None,
        "lateral_rushing_yards": 0.0,
        "pass_touchdown": 0.0,
        "rush_touchdown": 0.0,
        "touchdown": 0.0,
        "td_team": None,
        "td_player_id": None,
        "epa": epa,
        "qb_epa": epa,
        "xpass": None,
        "pass_oe": None,
        "fumble": 0.0,
        "safety": 0.0,
        "defensive_two_point_conv": 0.0,
        "tackle_with_assist": 0.0,
    }


def _lines(
    roles: dict[str, str],
    receiving: dict[str, tuple[int, int, int, int]],
    rushing: dict[str, tuple[int, int, int]],
    interceptions: int,
    plays: tuple[dict[str, object], ...],
    rng: random.Random,
) -> dict[str, dict[str, float]]:
    team_targets = sum(targets for targets, *_ in receiving.values())
    team_air_yards = sum(receiving[role][0] * DEPTH_OF_TARGET[role] for role in receiving)
    lines: dict[str, dict[str, float]] = {}
    for role, gsis_id in roles.items():
        targets, receptions, receiving_yards, receiving_tds = receiving.get(role, (0, 0, 0, 0))
        carries, rushing_yards, rushing_tds = rushing.get(role, (0, 0, 0))
        target_share = targets / team_targets
        air_yards_share = targets * DEPTH_OF_TARGET.get(role, 0) / team_air_yards
        runs = [play for play in plays if play["rusher_player_id"] == gsis_id]
        targeted = [play for play in plays if play["receiver_player_id"] == gsis_id]
        lines[gsis_id] = {
            "completions": 0,
            "attempts": 0,
            "passing_yards": 0,
            "passing_tds": 0,
            "passing_interceptions": 0,
            "sacks_suffered": 0,
            "sack_yards_lost": 0,
            "passing_air_yards": 0.0,
            "passing_epa": None,
            "passing_cpoe": None,
            "carries": carries,
            "rushing_yards": rushing_yards,
            "rushing_tds": rushing_tds,
            "rushing_epa": sum(play["epa"] for play in runs) if runs else None,
            "targets": targets,
            "receptions": receptions,
            "receiving_yards": receiving_yards,
            "receiving_tds": receiving_tds,
            "receiving_epa": sum(play["epa"] for play in targeted) if targeted else None,
            "target_share": target_share,
            "air_yards_share": air_yards_share,
            "wopr": 1.5 * target_share + 0.7 * air_yards_share,
        }
    dropbacks = [play for play in plays if play["play_type"] == "pass"]
    lines[roles["QB1"]] |= {
        "completions": sum(receptions for _, receptions, _, _ in receiving.values()),
        "attempts": team_targets + interceptions,
        "passing_yards": sum(yards for _, _, yards, _ in receiving.values()),
        "passing_tds": sum(touchdowns for *_, touchdowns in receiving.values()),
        "passing_interceptions": interceptions,
        "sacks_suffered": 1,
        "sack_yards_lost": -6,
        "passing_air_yards": float(team_air_yards),
        "passing_epa": sum(play["qb_epa"] for play in dropbacks),
        "passing_cpoe": round(rng.uniform(-5, 7), 2),
    }
    for line in lines.values():
        line["fantasy_points_ppr"] = fantasy_points_ppr(line)
    return lines


def fantasy_points_ppr(line: dict[str, float]) -> float:
    return (
        0.04 * line["passing_yards"]
        + 4 * line["passing_tds"]
        - 2 * line["passing_interceptions"]
        + 0.1 * line["rushing_yards"]
        + 6 * line["rushing_tds"]
        + 0.1 * line["receiving_yards"]
        + 6 * line["receiving_tds"]
        + line["receptions"]
    )


@functools.cache
def game_plays(game: Game) -> tuple[dict[str, object], ...]:
    """Both teams' plays of a played game, the home team's first, with the game's own columns."""
    home, away = team_game(game, game.home), team_game(game, game.away)
    venue = venue_of(game)
    shared = {
        "game_id": game.game_id,
        "season": game.season,
        "week": game.week,
        "home_team": game.home,
        "away_team": game.away,
        "game_date": game.gameday.isoformat(),
        "total_home_score": float(home.points),
        "total_away_score": float(away.points),
        "stadium": venue["stadium"],
        "game_stadium": venue["stadium"],
        "stadium_id": venue["stadium_id"],
        "roof": venue["roof"],
        "surface": venue["surface"],
    }
    plays = (
        *home.plays,
        *plays_only_in_play_by_play(game, game.home),
        *away.plays,
        *plays_only_in_play_by_play(game, game.away),
    )
    return tuple(
        shared | play | {"play_id": float(number), "order_sequence": float(number)}
        for number, play in enumerate(plays, start=1)
    )


def venue_of(game: Game) -> dict[str, str | None]:
    """The schedule's location, stadium, roof and surface of a game: a retractable roof reads open or closed once
    played."""
    if any(_is_the_game_of(NEUTRAL_SITE, game, team) for team in (game.home, game.away)):
        return {
            "location": "Neutral",
            "stadium_id": NEUTRAL_SITE["stadium_id"],
            "stadium": NEUTRAL_SITE["stadium"],
            "roof": "outdoors",
            "surface": "grass",
        }
    stadium_id, roof, surface = f"{game.home}00", "outdoors", "grass"
    if game.home in DOMES:
        roof, surface = "dome", "fieldturf"
    if game.home in RETRACTABLE_ROOF:
        stadium_id, surface = RETRACTABLE_ROOF[game.home], "fieldturf"
        roof = ("open" if game.week <= 2 else "closed") if game.played else None
    return {
        "location": "Home",
        "stadium_id": stadium_id,
        "stadium": f"{game.home} Stadium",
        "roof": roof,
        "surface": surface,
    }


def snaps(side: TeamGame) -> list[tuple[Player, int, int, int]]:
    """(player, offense snaps, defense snaps, special-teams snaps) of everyone who played for the team."""
    team_snaps = len(side.plays)
    played = [
        (players()[side.roles[role]], round(share * team_snaps), 0, SPECIAL_TEAMS_SNAPS.get(role, 0))
        for role, share in OFFENSE_SNAP_SHARES.items()
        if role in side.roles
    ]
    played += [(players()[player_id(side.team, role)], team_snaps, 0, 0) for role in LINE_POSITIONS]
    if _is_the_game_of(SPECIAL_TEAMS_ONLY, side.game, side.team):
        played.append((players()[SPECIAL_TEAMS_ONLY["player"]], 0, 0, SPECIAL_TEAMS_ONLY["special_teams_snaps"]))
    return played + [(players()[player_id(side.team, role)], 0, side.defense_snaps, 0) for role in DEFENSE_POSITIONS]


@dataclass(frozen=True)
class FileSet:
    """The upstream files, as {(release, filename): frame}."""

    frames: dict[tuple[str, str], pl.DataFrame]

    def write_upstream(self, root_dir: Path) -> None:
        for (release, filename), frame in self.frames.items():
            path = root_dir / release / filename
            path.parent.mkdir(parents=True, exist_ok=True)
            frame.write_parquet(path)


def _columns(names: str, dtype: pl.DataType) -> dict[str, pl.DataType]:
    return dict.fromkeys(names.split(), dtype)


TEXT, WHOLE, REAL, FLAG = pl.String(), pl.Int32(), pl.Float64(), pl.Boolean()
PLAY_SCHEMA = (
    _columns("game_id home_team away_team posteam defteam game_date play_type", TEXT)
    | _columns("play_id order_sequence qtr yardline_100 wp", REAL)
    | _columns("season week", WHOLE)
    | _columns("qb_dropback pass_attempt rush_attempt sack interception touchdown pass_touchdown rush_touchdown", REAL)
    | _columns("two_point_attempt qb_kneel qb_spike qb_scramble", REAL)
    | _columns("passer_player_id passer_id receiver_player_id rusher_player_id td_team td_player_id", TEXT)
    | _columns("passing_yards rushing_yards lateral_rushing_yards epa qb_epa xpass pass_oe", REAL)
    | _columns("pass", REAL)
    | _columns("total_home_score total_away_score posteam_score posteam_score_post", REAL)
    | _columns("weather stadium game_stadium stadium_id roof surface", TEXT)
    | _columns("temp wind", WHOLE)
    | _columns("fumble safety defensive_two_point_conv tackle_with_assist", REAL)
    | _columns("tackle_with_assist_1_player_id fumble_recovery_1_player_id fumbled_1_team interception_player_id", TEXT)
    | _columns("extra_point_result two_point_conv_result", TEXT)
)
STAT_LINE_COLUMNS = (
    "completions attempts passing_yards passing_tds passing_interceptions sacks_suffered sack_yards_lost carries "
    "rushing_yards rushing_tds receptions targets receiving_yards receiving_tds"
)
ZERO_STAT_COLUMNS = (
    "passing_2pt_conversions rushing_2pt_conversions receiving_2pt_conversions sack_fumbles_lost rushing_fumbles_lost "
    "receiving_fumbles_lost fumbles_lost_total fumble_recovery_tds special_teams_tds def_sack_yards fg_made fg_att "
    "pat_made pat_att fg_made_0_19 fg_made_20_29 fg_made_30_39 fg_made_40_49 fg_made_50_59 fg_made_60_"
)
PLAYER_STATS_SCHEMA = (
    _columns("game_id player_id season_type team opponent_team position player_display_name", TEXT)
    | _columns("season week", WHOLE)
    | _columns(STAT_LINE_COLUMNS, WHOLE)
    | _columns("passing_air_yards passing_epa passing_cpoe rushing_epa receiving_epa", REAL)
    | _columns("target_share air_yards_share wopr fantasy_points_ppr", REAL)
    | _columns(ZERO_STAT_COLUMNS, WHOLE)
)
TEAM_STATS_SCHEMA = (
    _columns("game_id team opponent_team season_type", TEXT)
    | _columns("season week", WHOLE)
    | _columns(STAT_LINE_COLUMNS.replace("sack_yards_lost ", ""), WHOLE)
    | _columns("fg_made fg_att pat_made pat_att def_interceptions def_sacks", WHOLE)
    | _columns("passing_epa rushing_epa", REAL)
    | _columns(
        "sack_fumbles_lost rushing_fumbles_lost receiving_fumbles_lost fumbles_lost_total def_tds special_teams_tds "
        "fumble_recovery_tds fumble_recovery_opp rushing_2pt_conversions receiving_2pt_conversions def_2pt_made "
        "def_safeties def_punt_blocks def_pat_blocks def_fg_blocks",
        WHOLE,
    )
)
SNAP_SCHEMA = (
    _columns("game_id game_type team opponent player pfr_player_id position", TEXT)
    | _columns("season week", WHOLE)
    | _columns("offense_snaps offense_pct defense_snaps defense_pct st_snaps st_pct", REAL)
)
PLAYERS_SCHEMA = _columns(
    "gsis_id display_name position latest_team draft_team pfr_id espn_id birth_date", TEXT
) | _columns("rookie_season last_season draft_round draft_pick", WHOLE)
ROSTER_SCHEMA = (
    _columns("game_type team gsis_id espn_id full_name pfr_id position depth_chart_position status", TEXT)
    | _columns("status_description_abbr sleeper_id yahoo_id", TEXT)
    | _columns("season week jersey_number", WHOLE)
)
INJURY_SCHEMA = (
    _columns("game_type team gsis_id position full_name report_primary_injury report_secondary_injury", TEXT)
    | _columns("report_status practice_primary_injury practice_secondary_injury practice_status", TEXT)
    | _columns("season week", WHOLE)
    | {"date_modified": pl.Datetime("us", "UTC")}
)
WEEKLY_CHART_SCHEMA = (
    _columns("club_code game_type depth_team formation depth_position gsis_id jersey_number position", TEXT)
    | _columns("full_name last_name first_name football_name elias_id", TEXT)
    | _columns("season week", WHOLE)
)
SNAPSHOT_SCHEMA = _columns(
    "dt team gsis_id espn_id player_name pos_grp_id pos_grp pos_id pos_name pos_abb", TEXT
) | _columns("pos_slot pos_rank", WHOLE)
FTN_SCHEMA = (
    _columns("nflverse_game_id starting_hash qb_location read_thrown", TEXT)
    | _columns("nflverse_play_id season week n_offense_backfield n_defense_box n_blitzers n_pass_rushers", WHOLE)
    | _columns(
        "is_no_huddle is_motion is_play_action is_screen_pass is_rpo is_trick_play is_qb_out_of_pocket "
        "is_interception_worthy is_throw_away is_catchable_ball is_contested_ball is_created_reception is_drop "
        "is_qb_sneak is_qb_fault_sack",
        FLAG,
    )
)
EXPECTED_POINTS_STATS = (
    "pass_completions receptions pass_yards_gained rec_yards_gained rush_yards_gained pass_touchdown rec_touchdown "
    "rush_touchdown pass_two_point_conv rec_two_point_conv rush_two_point_conv pass_first_down rec_first_down "
    "rush_first_down pass_interception rec_interception pass_fantasy_points rec_fantasy_points rush_fantasy_points "
    "total_yards_gained total_touchdown total_first_down total_fantasy_points"
)
EXPECTED_POINTS_SCHEMA = (
    _columns("season posteam game_id player_id", TEXT)
    | _columns("week receptions total_fantasy_points", REAL)
    | _columns(" ".join(f"{stat}_exp" for stat in EXPECTED_POINTS_STATS.split()), REAL)
)
PFR_STAT_COLUMNS = {
    "pass": "passing_drops passing_drop_pct passing_bad_throws passing_bad_throw_pct times_sacked times_blitzed "
    "times_hurried times_hit times_pressured times_pressured_pct",
    "rush": "rushing_yards_before_contact rushing_yards_before_contact_avg rushing_yards_after_contact "
    "rushing_yards_after_contact_avg rushing_broken_tackles",
    "rec": "receiving_broken_tackles receiving_drop receiving_drop_pct receiving_int receiving_rat",
    "def": "def_ints def_targets def_completions_allowed def_completion_pct def_yards_allowed def_receiving_td_allowed "
    "def_passer_rating_allowed def_adot def_air_yards_completed def_yards_after_catch def_times_blitzed "
    "def_times_hurried def_times_hitqb def_sacks def_pressures def_tackles_combined def_missed_tackles "
    "def_missed_tackle_pct",
}
NEXT_GEN_STAT_COLUMNS = {
    "passing": "attempts aggressiveness expected_completion_percentage avg_time_to_throw avg_completed_air_yards "
    "avg_intended_air_yards avg_air_yards_differential max_completed_air_distance avg_air_yards_to_sticks "
    "completion_percentage_above_expectation avg_air_distance max_air_distance",
    "rushing": "percent_attempts_gte_eight_defenders efficiency avg_time_to_los expected_rush_yards "
    "rush_yards_over_expected rush_yards_over_expected_per_att rush_pct_over_expected",
    "receiving": "percent_share_of_intended_air_yards avg_cushion avg_separation avg_intended_air_yards avg_yac "
    "avg_expected_yac avg_yac_above_expectation",
}
NEXT_GEN_STAT_ROLES = {"passing": "QB1", "rushing": "RB1", "receiving": "WR1"}
RUSHING_YARDS_OVER_EXPECTED_COLUMNS = (
    "expected_rush_yards rush_yards_over_expected rush_yards_over_expected_per_att rush_pct_over_expected"
)


def _frame(rows: list[dict[str, object]], schema: dict[str, pl.DataType]) -> pl.DataFrame:
    return pl.DataFrame(rows, schema=schema)


def league_files() -> FileSet:
    """Every upstream file of the league as nflverse would publish it just before the first game of 2025 week 7.

    Unlike upstream, the week in progress has its rosters and depth charts but no injury reports.
    """
    played = [game for game in schedule() if game.played]
    frames = {("schedules", "games.parquet"): _schedule_frame(), ("players", "players.parquet"): _players_frame()}
    for season, config in SEASONS.items():
        games = [game for game in played if game.season == season]
        sides = [team_game(game, team) for game in games for team in (game.home, game.away)]
        frames[("pbp", f"play_by_play_{season}.parquet")] = _frame(
            [play for game in games for play in game_plays(game)], PLAY_SCHEMA
        )
        frames[("stats_player", f"stats_player_week_{season}.parquet")] = _player_stats_frame(sides)
        frames[("stats_team", f"stats_team_week_{season}.parquet")] = _team_stats_frame(sides)
        frames[("snap_counts", f"snap_counts_{season}.parquet")] = _snap_frame(sides)
        if season >= FIRST_SEASON_WITH["rosters"]:
            frames[("weekly_rosters", f"roster_weekly_{season}.parquet")] = _roster_frame(season, config)
            frames[("injuries", f"injuries_{season}.parquet")] = _injury_frame(season, config)
        if season >= FIRST_SEASON_WITH["expected_points"]:
            frames[("latest-data", f"ep_weekly_{season}.parquet")] = _expected_points_frame(sides)
        if season >= FIRST_SEASON_WITH["pfr"]:
            for kind in PFR_STAT_COLUMNS:
                frames[("pfr_advstats", f"advstats_week_{kind}_{season}.parquet")] = _pfr_frame(sides, kind)
        if season >= FIRST_SEASON_WITH["ftn"]:
            frames[("ftn_charting", f"ftn_charting_{season}.parquet")] = _ftn_frame(games)
    frames[("depth_charts", "depth_charts_2016.parquet")] = _weekly_chart_frame(2016)
    frames[("depth_charts", "depth_charts_2025.parquet")] = _snapshot_frame(2025)
    ngs_sides = [
        team_game(game, team)
        for game in played
        if game.season >= FIRST_SEASON_WITH["next_gen_stats"]
        for team in (game.home, game.away)
    ]
    for kind in NEXT_GEN_STAT_COLUMNS:
        frames[("nextgen_stats", f"ngs_{kind}.parquet")] = _next_gen_stats_frame(ngs_sides, kind)
    return FileSet(frames)


def _schedule_frame() -> pl.DataFrame:
    rows = []
    rest_from: dict[tuple[int, str], date] = {}
    for game in schedule():
        rest = {}
        for team in (game.home, game.away):
            previous = rest_from.get((game.season, team))
            rest[team] = (game.gameday - previous).days if previous else 7
            rest_from[(game.season, team)] = game.gameday
        spread, total = betting_line(game)
        row = {
            "game_id": game.game_id,
            "season": game.season,
            "game_type": game.game_type,
            "week": game.week,
            "gameday": game.gameday.isoformat(),
            "weekday": game.gameday.strftime("%A"),
            "gametime": game.gametime,
            "away_team": game.away,
            "home_team": game.home,
            "old_game_id": game.game_id.replace("_", ""),
            "pfr": game.game_id,
            "espn": game.game_id,
            "away_rest": rest[game.away],
            "home_rest": rest[game.home],
            "away_moneyline": 130 if spread > 0 else -150,
            "home_moneyline": -150 if spread > 0 else 130,
            "spread_line": spread,
            "away_spread_odds": -110,
            "home_spread_odds": -110,
            "total_line": total,
            "under_odds": -110,
            "over_odds": -110,
            "div_game": 0,
            "away_coach": f"{game.away} Coach",
            "home_coach": f"{game.home} Coach",
            "referee": "Referee",
            **venue_of(game),
        }
        if game.played:
            home, away = team_game(game, game.home), team_game(game, game.away)
            row |= {
                "home_score": home.points,
                "away_score": away.points,
                "result": home.points - away.points,
                "total": home.points + away.points,
                "overtime": 0,
                "home_qb_id": home.roles["QB1"],
                "away_qb_id": away.roles["QB1"],
                "home_qb_name": players()[home.roles["QB1"]].full_name,
                "away_qb_name": players()[away.roles["QB1"]].full_name,
            }
        rows.append(row)
    schema = (
        _columns("game_id game_type gameday weekday gametime away_team home_team location old_game_id pfr espn", TEXT)
        | _columns("season week away_score home_score result total overtime away_rest home_rest", WHOLE)
        | _columns(
            "away_moneyline home_moneyline away_spread_odds home_spread_odds under_odds over_odds div_game", WHOLE
        )
        | _columns("spread_line total_line", REAL)
        | _columns("roof surface stadium_id stadium away_qb_id home_qb_id away_qb_name home_qb_name", TEXT)
        | _columns("away_coach home_coach referee", TEXT)
        | _columns("temp wind", WHOLE)
    )
    return _frame(rows, schema)


def _players_frame() -> pl.DataFrame:
    rows = [
        {
            "gsis_id": player.gsis_id,
            "display_name": player.full_name,
            "position": player.position_today,
            "latest_team": TRADE["to"] if player.gsis_id == TRADE["player"] else player.team,
            "draft_team": player.team,
            "pfr_id": player.pfr_id,
            "espn_id": player.espn_id,
            "birth_date": date(1990 + player.number % 9, 1 + player.number % 12, 1 + player.number % 28).isoformat(),
            "rookie_season": 2014,
            "last_season": 2025,
            "draft_round": 1 + player.number % 7,
            "draft_pick": 1 + player.number % 32,
        }
        for player in players().values()
        if player.gsis_id != NOT_IN_PLAYERS["player"]
    ]
    return _frame(rows, PLAYERS_SCHEMA)


def _player_stats_frame(sides: list[TeamGame]) -> pl.DataFrame:
    rows = []
    for side in sides:
        for gsis_id, line in side.lines.items():
            player = players()[gsis_id]
            rows.append(
                {
                    "game_id": side.game.game_id,
                    "player_id": gsis_id,
                    "season": side.game.season,
                    "week": side.game.week,
                    "season_type": side.game.season_type,
                    "team": side.team,
                    "opponent_team": side.opponent,
                    "position": player.position_today,
                    "player_display_name": player.full_name,
                    **line,
                }
            )
    return _frame(rows, PLAYER_STATS_SCHEMA).with_columns(pl.col(ZERO_STAT_COLUMNS.split()).fill_null(0))


def _team_stats_frame(sides: list[TeamGame]) -> pl.DataFrame:
    by_side = {(side.game.game_id, side.team): side for side in sides}
    rows = []
    for side in sides:
        opponent = by_side[(side.game.game_id, side.opponent)]
        totals = {
            column: sum(line[column] for line in side.lines.values())
            for column in STAT_LINE_COLUMNS.split()
            if column != "sack_yards_lost"
        }
        rows.append(
            {
                "game_id": side.game.game_id,
                "team": side.team,
                "opponent_team": side.opponent,
                "season": side.game.season,
                "week": side.game.week,
                "season_type": side.game.season_type,
                **totals,
                "fg_made": side.field_goals,
                "fg_att": side.field_goals,
                "pat_made": side.touchdowns,
                "pat_att": side.touchdowns,
                "def_interceptions": opponent.interceptions,
                "def_sacks": 1,
                "passing_epa": sum(play["qb_epa"] for play in side.plays if play["play_type"] == "pass"),
                "rushing_epa": sum(play["epa"] for play in side.plays if play["play_type"] == "run"),
                **_fumbles_lost(side),
            }
        )
    return _frame(rows, TEAM_STATS_SCHEMA).with_columns(pl.col(pl.Int32).fill_null(0))


def _fumbles_lost(side: TeamGame) -> dict[str, int]:
    if not _is_the_game_of(FUMBLES_LOST, side.game, side.team):
        return {}
    on_offense = {f"{kind}_fumbles_lost": FUMBLES_LOST[kind] for kind in ("sack", "rushing", "receiving")}
    return on_offense | {"fumbles_lost_total": sum(on_offense.values()) + FUMBLES_LOST["muffed_punt"]}


def _snap_frame(sides: list[TeamGame]) -> pl.DataFrame:
    rows = [
        {
            "game_id": side.game.game_id,
            "season": side.game.season,
            "game_type": side.game.game_type,
            "week": side.game.week,
            "team": side.team,
            "opponent": side.opponent,
            "player": player.full_name,
            "pfr_player_id": player.pfr_id,
            "position": "FB" if player.depth_chart_position == "FB" else player.position,
            "offense_snaps": offense,
            "offense_pct": round(offense / len(side.plays), 2),
            "defense_snaps": defense,
            "defense_pct": round(defense / side.defense_snaps, 2),
            "st_snaps": special,
            "st_pct": round(special / SPECIAL_TEAMS_PLAYS, 2),
        }
        for side in sides
        for player, offense, defense, special in snaps(side)
    ]
    return _frame(rows, SNAP_SCHEMA)


def _status_code(status: str) -> str:
    return {"RES": "R01", "SUS": "R02"}.get(status, "A01")


def _roster_frame(season: int, config: Season) -> pl.DataFrame:
    rows = []
    for week in range(1, config.roster_weeks + 1):
        for team in TEAMS:
            if (season, week, team) not in games_by_team_week():
                continue
            listing = (
                roster(season, week, team) if week <= config.played_weeks else roster_before_kickoff(season, week, team)
            )
            for gsis_id, status in listing.items():
                player = players()[gsis_id]
                rows.append(
                    {
                        "season": season,
                        "week": week,
                        "game_type": games_by_team_week()[(season, week, team)].game_type,
                        "team": team,
                        "gsis_id": gsis_id,
                        "espn_id": player.espn_id,
                        "full_name": player.full_name,
                        "pfr_id": player.pfr_id,
                        "position": player.position,
                        "depth_chart_position": player.depth_chart_position,
                        "status": status,
                        "status_description_abbr": _status_code(status),
                        "jersey_number": 1 + player.number % 99,
                        "sleeper_id": f"s{player.number}",
                        "yahoo_id": f"y{player.number}",
                    }
                )
    return _frame(rows, ROSTER_SCHEMA)


def _injury_frame(season: int, config: Season) -> pl.DataFrame:
    rows = []
    for week in range(1, config.played_weeks + 1):
        for index, team in enumerate(TEAMS):
            game = games_by_team_week().get((season, week, team))
            if game is None:
                continue
            questionable = player_id(team, QUESTIONABLE_ROLES[(index + week) % 4])
            listed = [(questionable, "Hamstring", "Questionable", "Limited Participation in Practice")]
            if (season, week, team) == (QB_RULED_OUT["season"], QB_RULED_OUT["week"], QB_RULED_OUT["team"]):
                listed.append((QB_RULED_OUT["starter"], "Ankle", "Out", "Did Not Participate In Practice"))
            # Through 2020 upstream labels the US Pacific clock time of a report UTC (docs/DATA_VERIFICATION.md 2.7).
            reported = datetime.combine(game.gameday - timedelta(days=2), time(13, 10 * (index % 6)), UTC)
            for gsis_id, injury, game_status, practice_status in listed:
                player = players()[gsis_id]
                rows.append(
                    {
                        "season": season,
                        "week": week,
                        "game_type": game.game_type,
                        "team": team,
                        "gsis_id": gsis_id,
                        "position": player.position,
                        "full_name": player.full_name,
                        "report_primary_injury": injury,
                        "report_status": game_status,
                        "practice_primary_injury": injury,
                        "practice_status": practice_status,
                        "date_modified": reported,
                    }
                )
    frame = _frame(rows, INJURY_SCHEMA)
    # The 2025 file has no report times at all (docs/DATA_VERIFICATION.md 1).
    return frame.drop("date_modified") if season >= 2025 else frame


def _weekly_chart_frame(season: int) -> pl.DataFrame:
    config = SEASONS[season]
    rows = []
    for week in range(1, config.last_week + 1):
        for team in TEAMS:
            game = games_by_team_week().get((season, week, team))
            if week > config.weeks and game is None:
                continue
            order = depth_order(season, week, team)
            slots = [("QB", order["QB"]), ("RB", order["RB"]), ("TE", order["TE"])]
            slots += [("LWR", order["WR"][0::2]), ("RWR", order["WR"][1::2]), ("FB", order.get("FB", []))]
            for depth_position, listed in slots:
                for depth, gsis_id in enumerate(listed, start=1):
                    player = players()[gsis_id]
                    rows.append(
                        {
                            "season": season,
                            "club_code": team,
                            "week": week,
                            "game_type": game.game_type if game else "REG",
                            "depth_team": str(depth),
                            "formation": "Offense",
                            "depth_position": depth_position,
                            "gsis_id": gsis_id,
                            "jersey_number": str(1 + player.number % 99),
                            "position": player.depth_chart_position,
                            "full_name": player.full_name,
                            "last_name": player.role,
                            "first_name": player.team,
                            "football_name": player.team,
                            "elias_id": f"E{player.number}",
                        }
                    )
    return _frame(rows, WEEKLY_CHART_SCHEMA)


def _snapshot_frame(season: int) -> pl.DataFrame:
    config = SEASONS[season]
    rows = []
    for week in range(1, config.roster_weeks + 1):
        taken = datetime.combine(config.first_thursday + timedelta(weeks=week - 1, days=-2), time(10), UTC)
        for team_number, team in enumerate(TEAMS):
            order = depth_order(season, week, team)
            listed = [("Offense", "QB", "Quarterback", 9, rank, gsis_id) for rank, gsis_id in enumerate(order["QB"], 1)]
            listed += [
                ("Offense", "RB", "Running Back", 11, rank, gsis_id) for rank, gsis_id in enumerate(order["RB"], 1)
            ]
            listed += [("Offense", "FB", "Fullback", 12, 1, gsis_id) for gsis_id in order.get("FB", [])]
            listed += [
                ("Offense", "WR", "Wide Receiver", 1 + index % 3, 1 + index // 3, gsis_id)
                for index, gsis_id in enumerate(order["WR"])
            ]
            listed += [("Offense", "TE", "Tight End", 10, rank, gsis_id) for rank, gsis_id in enumerate(order["TE"], 1)]
            listed.append(("Defense", "CB", "Cornerback", 30, 1, player_id(team, "CB1")))
            for group, abbreviation, name, slot, rank, gsis_id in listed:
                player = players()[gsis_id]
                rows.append(
                    {
                        "dt": taken.strftime("%Y-%m-%dT%H:%M:%SZ"),
                        "team": team,
                        "gsis_id": gsis_id,
                        "espn_id": player.espn_id,
                        "player_name": player.full_name,
                        "pos_grp_id": group[0],
                        "pos_grp": group,
                        "pos_id": str(slot),
                        "pos_name": name,
                        "pos_abb": abbreviation,
                        "pos_slot": slot,
                        "pos_rank": rank,
                    }
                )
            rows.append(
                {
                    "dt": taken.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "team": team,
                    "gsis_id": player_id(team, "PK1"),
                    "espn_id": str(900000 + team_number),
                    "player_name": f"{team} PK1",
                    "pos_grp_id": "S",
                    "pos_grp": "Special Teams",
                    "pos_id": "40",
                    "pos_name": "Place Kicker",
                    "pos_abb": "PK",
                    "pos_slot": 40,
                    "pos_rank": 1,
                }
            )
    return _frame(rows, SNAPSHOT_SCHEMA)


def _expected_points_frame(sides: list[TeamGame]) -> pl.DataFrame:
    rows = []
    for side in sides:
        for gsis_id, line in side.lines.items():
            if not (line["targets"] or line["carries"] or line["attempts"]):
                continue
            actual = line["fantasy_points_ppr"]
            touchdowns = line["passing_tds"] + line["rushing_tds"] + line["receiving_tds"]
            rows.append(
                {
                    "season": str(side.game.season),
                    "posteam": side.team,
                    "week": side.game.week,
                    "game_id": side.game.game_id,
                    "player_id": gsis_id,
                    "receptions": line["receptions"],
                    "total_fantasy_points": actual,
                    "receptions_exp": round(0.9 * line["receptions"] + 0.17, 3),
                    "total_fantasy_points_exp": round(0.83 * actual + 1.37, 3),
                    "total_touchdown_exp": round(0.31 * touchdowns + 0.12, 3),
                }
            )
    return _frame(rows, EXPECTED_POINTS_SCHEMA).with_columns(pl.col(pl.Float64).fill_null(0.7))


def _pfr_frame(sides: list[TeamGame], kind: str) -> pl.DataFrame:
    rows = []
    for side in sides:
        key = {"game_id": side.game.game_id, "season": side.game.season, "week": side.game.week}
        key |= {"team": side.team, "opponent": side.opponent}
        if kind == "pass":
            listed = [side.roles["QB1"]]
        elif kind == "rush":
            listed = [
                gsis_id for gsis_id, line in side.lines.items() if line["carries"] and gsis_id != side.roles["QB1"]
            ]
        elif kind == "rec":
            listed = [gsis_id for gsis_id, line in side.lines.items() if line["targets"]]
        else:
            listed = [player_id(side.team, role) for role in DEFENSE_POSITIONS]
        rows += [key | {"pfr_player_id": f"{gsis_id.removeprefix('00-')}P"} for gsis_id in listed]
    schema = _columns("game_id pfr_player_id team opponent", TEXT) | _columns("season week", WHOLE)
    return _frame(rows, schema).with_columns(pl.lit(0.2).alias(column) for column in PFR_STAT_COLUMNS[kind].split())


def _ftn_frame(games: list[Game]) -> pl.DataFrame:
    rows = []
    for game in games:
        for index, play in enumerate(game_plays(game)):
            is_pass = play["play_type"] == "pass"
            rows.append(
                {
                    "nflverse_game_id": game.game_id,
                    "nflverse_play_id": int(play["play_id"]),
                    "season": game.season,
                    "week": game.week,
                    "starting_hash": "LMR"[index % 3],
                    "qb_location": "S" if is_pass else "U",
                    "n_offense_backfield": 1,
                    "n_defense_box": 6 + index % 2,
                    "is_play_action": is_pass and index % 4 == 0,
                    "is_motion": index % 3 == 0,
                    "is_interception_worthy": bool(play["interception"]),
                    "is_qb_fault_sack": bool(play["sack"]),
                    "is_catchable_ball": play["passing_yards"] is not None,
                    "read_thrown": "1" if is_pass else None,
                    "n_blitzers": index % 2,
                    "n_pass_rushers": 4,
                }
            )
    return _frame(rows, FTN_SCHEMA).with_columns(pl.col(pl.Boolean).fill_null(False))


def _next_gen_stats_frame(sides: list[TeamGame], kind: str) -> pl.DataFrame:
    rows = []
    for side in sides:
        gsis_id = side.roles[NEXT_GEN_STAT_ROLES[kind]]
        attempts = side.lines[gsis_id]["attempts"]
        rows.append(
            {"season": side.game.season, "season_type": side.game.season_type, "week": side.game.week}
            | {"player_gsis_id": gsis_id}
            | {"attempts": attempts, "aggressiveness": 15.3, "expected_completion_percentage": 64.2}
            | {"percent_attempts_gte_eight_defenders": 21.4, "percent_share_of_intended_air_yards": 31.6}
        )
    columns = NEXT_GEN_STAT_COLUMNS[kind].split()
    schema = (
        _columns("season_type player_gsis_id", TEXT)
        | _columns("season week", WHOLE)
        | _columns(" ".join(columns), REAL)
    )
    frame = _frame(rows, schema).with_columns(pl.col(pl.Float64).fill_null(2.7))
    if kind != "rushing":
        return frame
    from_its_first_season = pl.col("season") >= FIRST_SEASON_WITH["rushing_yards_over_expected"]
    return frame.with_columns(
        pl.when(from_its_first_season).then(pl.col(column)).alias(column)
        for column in RUSHING_YARDS_OVER_EXPECTED_COLUMNS.split()
    )
