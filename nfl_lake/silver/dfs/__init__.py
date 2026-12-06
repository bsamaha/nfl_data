"""Offline Historical Silver DFS tables (`data/bronze/stat_api/` -> `data/silver/dfs/`)."""

from __future__ import annotations

from .builder import build_silver_dfs_tables, verify_silver_dfs_tables
from .checks import build_silver_dfs_checks, run_silver_dfs_checks
from .docs import render_silver_dfs_readme, write_silver_dfs_readme
from .lineups import ContestLineups, read_contest_lineups
from .rake_analysis import compute_2026_fill_and_rake_summary, compute_2026_room_fee_rake_summary
from .state import (
    SILVER_DFS_CODE_PATHS,
    SILVER_DFS_TABLE_KEYS,
    SILVER_DFS_TABLE_NAMES,
    DfsSilverBuildFailed,
    DfsSilverBuildSummary,
    DfsSilverState,
    find_silver_dfs_damage,
    hash_silver_dfs_code,
    load_dfs_quality_report,
    load_dfs_silver_state,
    silver_dfs_needs_rebuild,
    silver_dfs_was_built_by_this_code,
)

__all__ = [
    "SILVER_DFS_CODE_PATHS",
    "SILVER_DFS_TABLE_KEYS",
    "SILVER_DFS_TABLE_NAMES",
    "ContestLineups",
    "DfsSilverBuildFailed",
    "DfsSilverBuildSummary",
    "DfsSilverState",
    "build_silver_dfs_checks",
    "build_silver_dfs_tables",
    "compute_2026_fill_and_rake_summary",
    "compute_2026_room_fee_rake_summary",
    "find_silver_dfs_damage",
    "hash_silver_dfs_code",
    "load_dfs_quality_report",
    "load_dfs_silver_state",
    "read_contest_lineups",
    "render_silver_dfs_readme",
    "run_silver_dfs_checks",
    "silver_dfs_needs_rebuild",
    "silver_dfs_was_built_by_this_code",
    "verify_silver_dfs_tables",
    "write_silver_dfs_readme",
]
