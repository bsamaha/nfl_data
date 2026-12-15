"""Compatibility re-exports of canonical NFL entity normalization and resolution helpers."""

from __future__ import annotations

from nfl_lake.platform.entities import (
    EntityResolver,
    GameMatch,
    extract_player_and_team,
    normalize_player_name,
    normalize_team_code,
    split_concatenated_teams,
)

__all__ = [
    "EntityResolver",
    "GameMatch",
    "extract_player_and_team",
    "normalize_player_name",
    "normalize_team_code",
    "split_concatenated_teams",
]
