"""Coverage-table documentation generator for `nfl_lake/silver/dfs/README.md`."""

from __future__ import annotations

import argparse
from pathlib import Path

DEFAULT_README_PATH = Path(__file__).resolve().parent / "README.md"

COVERAGE_ROWS: tuple[tuple[str, str], ...] = (
    (
        "Player projections, 2026 only (`dfs/projections_dk_2026`)",
        (
            "388 slates, 318 with projections. Each player has `last_update_time` and `update_history`. "
            "For September-November, every player's last update is before his own kickoff."
        ),
    ),
    (
        "Same files, late games",
        (
            "Before a player's own kickoff is after the main-slate lock for late-game players. "
            "`at_slate_lock_*` values are rebuilt from `last_update_time` and `update_history`."
        ),
    ),
    (
        "Contest-specific projected ownership (`dfs/projected_ownership_dk_2026`)",
        (
            "Not pre-lock. 277 of 297 files were computed after the slate started, 275 of them on 2026-12-03, "
            "by `coupled_field@2026-11-05`. Quarantined in `dfs_contest_projected_ownership_recomputed`."
        ),
    ),
    (
        "Real lineups (`dfs/contest_lineups_dk`)",
        (
            "1,631 contests, all complete fields, none sampled. Each row has rank, username, points, payout, "
            "and player slots with id, salary, points, and ownership."
        ),
    ),
    (
        "Which contests have lineups",
        (
            "Before 2026: high-stakes rooms and Millionaire contests. Across 2020-2025, 16 contests sit in the "
            "$5-$33, under-5,000-entry range. 2026 has 147 (47 cash, 60 single-entry, 32 three-max, "
            "8 four-to-twenty-max) plus 397 Showdown."
        ),
    ),
    (
        "Contest metadata (`dfs/contests_dk`)",
        "98,394 contests; 94,011 are 2026. Earlier seasons hold 34 to 1,219 each.",
    ),
    (
        "Actual ownership (`dfs/contest_ownership_dk`)",
        "4,291 contests: 3,234 in 2026, 146-261 per season for 2021-2025.",
    ),
    (
        "Game lines (`nfl/game_lines`)",
        "Closing lines only before 2026, one per game. Opening and pregame rows exist for 2026 only.",
    ),
    (
        "Weather (`nfl/game_weathers`)",
        (
            "Before 2026 the earliest reading is at kickoff, then every 30 minutes. "
            "Readings before kickoff exist for 2026 only."
        ),
    ),
    (
        "Props (`nfl/game_player_props`)",
        (
            "2023-2026, 959,518 rows, a five-book consensus (not Bovada), with opening and closing flags. "
            "Touchdown markets are quoted on the yes side only."
        ),
    ),
    (
        "Game-day rosters (`nfl/game_team_rosters_pre`)",
        (
            "Active or inactive and starter flags per game, with no timestamp. "
            "`known_at_main_lock` is false whenever kickoff follows slate start time."
        ),
    ),
    (
        "2026 fill-and-rake summary (`dfs_contest_rake_summary_2026`)",
        (
            "Aggregates 2026 completed guaranteed non-H2H, non-satellite contests (`max_entries >= 10`) "
            "across format, room, fee bucket, seat bucket, slate type, and UTC start window."
        ),
    ),
)

TABLE_DESCRIPTIONS: tuple[tuple[str, str, str], ...] = (
    ("dfs_slate", "slate_id", "One row per DraftKings slate with mapped season, week, and game_ids."),
    ("dfs_salary", "(slate_id, slate_player_id)", "Pre-lock player salaries, export ids, and resolved gsis_id."),
    ("dfs_realized_points", "(slate_id, slate_player_id)", "Realized DraftKings points per slate player."),
    ("dfs_contest", "contest_id", "Contest metadata, room label, posted/effective rake, and lineup file path."),
    ("dfs_contest_payout", "(contest_id, min_position, max_position, payout_kind)", "Exact contest payout ladders."),
    ("dfs_actual_ownership", "(contest_id, slate_player_id, slot)", "Actual ownership per contest and player slot."),
    ("dfs_vendor_projection", "(slate_id, slate_player_id)", "2026 vendor projections with at_slate_lock rebuild."),
    (
        "dfs_contest_projected_ownership_recomputed",
        "(slate_id, group_or_contest_key, stat_api_player_id)",
        "Post-hoc contest-group projected ownership study table (not a pre-lock input).",
    ),
    ("dfs_pregame_roster", "(slate_id, game_id, stat_api_player_id)", "Game-day active/starter status with lock flag."),
    ("dfs_props_consensus", "(season, game_id, prop_id)", "Consensus player props with opening/closing line_kind."),
    ("dfs_game_line", "(season, game_id, line_id)", "Game spreads, totals, and moneylines with line_kind."),
    ("dfs_weather", "(game_id, weather_id)", "Stadium weather readings with reading_kind."),
    (
        "dfs_contest_rake_summary_2026",
        "(format, room_label, fee_bucket, seat_bucket, slate_type, start_window)",
        "2026 guaranteed contest fill rates, effective rake quantiles, and true-overlay shares.",
    ),
)


def render_silver_dfs_readme() -> str:
    """Render the Markdown README for `nfl_lake/silver/dfs/`."""
    lines = [
        "# Silver DFS Layer (`silver/dfs`)",
        "",
        "Offline normalization of `data/bronze/stat_api` into read-only `silver.dfs_*` Parquet tables.",
        "Zero network calls and zero API keys are used during build, verification, or lineup loading.",
        "",
        "## Source Coverage",
        "",
        "| Data | What is true |",
        "|---|---|",
    ]
    for data_label, detail in COVERAGE_ROWS:
        lines.append(f"| {data_label} | {detail} |")
    lines.extend(
        [
            "",
            "## Published Tables",
            "",
            "| Table | Key | Purpose |",
            "|---|---|---|",
        ]
    )
    for table_name, key_desc, purpose in TABLE_DESCRIPTIONS:
        lines.append(f"| `{table_name}` | `{key_desc}` | {purpose} |")
    lines.append("")
    return "\n".join(lines)


def write_silver_dfs_readme(target_path: Path | None = None) -> Path:
    """Write the generated `silver/dfs` README to `target_path` (default: package README.md)."""
    destination = DEFAULT_README_PATH if target_path is None else Path(target_path)
    destination.write_text(render_silver_dfs_readme(), encoding="utf-8")
    return destination


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate nfl_lake/silver/dfs/README.md coverage documentation.")
    parser.add_argument("--out", type=Path, default=DEFAULT_README_PATH, help="Output Markdown path.")
    args = parser.parse_args(argv)
    write_silver_dfs_readme(args.out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
