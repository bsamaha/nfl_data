# Local NFL Data Lake

A local lake of the public nflverse files, plus ffverse's expected fantasy points: Parquet on disk, queried with DuckDB or polars, with a YAML catalog that holds one contract per dataset.

## Project status

The roadmap steps, in order:

1. Source inventory (done): `docs/SOURCE_INVENTORY.md`.
2. Clean project (done).
3. Ingest (done): `python -m nfl_lake update` publishes a checked copy of each upstream file into `data/clean/`.
4. Core tables (done): `python -m nfl_lake build-core` builds the normalized core tables into `data/core/` behind publish-time checks (`docs/DATA_VERIFICATION.md`).
5. Features.
6. First projection.
7. Rebuild the app.

What works today is ingest (`data/clean/`) and core tables (`data/core/`). `catalog/draftkings.yml` holds DraftKings scoring and lineup rules that no code reads yet.

## Install and test

You need [uv](https://docs.astral.sh/uv/). Run the commands from the repo root; they are the same in PowerShell, cmd and a Unix shell.

```
uv sync
uv run pytest
```

`uv sync` creates `.venv` from `uv.lock`, and downloads the Python version named in `.python-version` if you do not have it. No test touches the network.

To change the code, turn the commit hook on once per clone:

```
git config core.hooksPath .githooks
```

Before each commit it runs `ruff format --check`, `ruff check` and the tests, and stops a commit that fails one. It also stops a commit on `master`, which takes merges only, and one made while files on disk differ from what is staged, since the checks read the files on disk. `uv run ruff format` lays the code out and `uv run ruff check` looks for mistakes. `AGENTS.md` holds the rules for coding agents.

## Ingest

```
uv run python -m nfl_lake update
```

The first run downloads every file in the catalog; `update --dry-run` prints the current file count and size. Later runs compare the checksum GitHub publishes for each file with the one recorded when it was last published, and download only what changed.

| Command | What it does |
|---|---|
| `update` | Fetch what changed upstream, heal damaged files, apply clean contracts, and publish each passing dataset |
| `update --dry-run` | Show what would be fetched and published, and change nothing |
| `update --seasons 2015-2026` | Limit seasonal datasets to these seasons (`2026`, a range, or `2024,2026`) |
| `update --datasets pbp,schedules` | Limit the run to these datasets |
| `update --skip weekly_rosters` | Leave datasets out, e.g. to skip one that is broken upstream for a clean exit 0 |
| `build-core` | Build the normalized core tables into `data/core/`, gated by publish-time checks, and show what changed against the tables published before |
| `build-core --dry-run` | Build and check the core tables, show what would change, and publish nothing |
| `sync` | Run `update` (healing damaged files and continuing past single-dataset failures) and rebuild `data/core/` whenever clean inputs changed or core needs repair; defers with exit code 3 on recent (<48h) upstream lag |
| `sync --dry-run` | Show what `update` and `build-core` would do, and change nothing |
| `status` | What is published per clean dataset and core table, how the last run ended, whether the core tables are behind the clean layer or were built by other `nfl_lake` code, and the cached quality report from the last core build |
| `verify` | Re-check every published clean file and (when built, unless `--datasets` is given) core table against keys and the core checks; `--deep` also re-hashes every clean, set-aside, raw snapshot, and core file |
| `unlock` | Clear the lock left by an update or core build that was killed |

`update`, `build-core`, `sync` and `verify` exit non-zero when they find a problem (`build-core` and `sync` exit `3` when a core build is deferred because a played game from the last 48 hours is still missing from a required core feed, leaving the previous `data/core/` untouched), and `update`/`verify` also exit non-zero when they find nothing to work on: a selection that matches no upstream file, or a lake with nothing published. Pass `--catalog <path>` after a catalog-reading subcommand (`update`, `sync`, `status`, `verify`). Stale lock files left by a dead local process are automatically cleared on the next run without manual `unlock`. `status` only reports: it exits 0 even when the last run failed. `--help` on any command lists its options.

When `verify` reports a damaged clean or set-aside file, run `update` to rebuild it from its intact raw snapshot or re-fetch it from upstream (a damaged raw snapshot is moved to `data/_quarantine/` and re-fetched). When `verify` reports a damaged core file, or core tables built from an earlier clean layer, run `build-core` to rebuild the core layer.

### What a run guarantees

- **Reruns change no data.** A second run with no upstream change fetches nothing and rewrites no data file; it adds one line to the run log. When upstream republishes a file with the same rows, as it often does with only a new build time, the file is fetched but its clean and raw files are left as they are, and only its record is refreshed. If an intact file on disk was damaged or tampered with, `update` detects the checksum mismatch and rebuilds or re-fetches it automatically.
- **Corrections land.** A season file is replaced whole from the newest upstream copy. Nothing is merged row by row.
- **A failure stays in its dataset.** A dataset is published only if every one of its files downloaded intact and passed its contract; otherwise its clean layer stays as it was. The other datasets in the run still publish, and the run exits 1 and records the errors. Publishing goes file by file: a file's set-aside rows are moved or removed first, then its clean file is renamed. If it is interrupted, for example by a clean file that is open in another program, the error says how many files were published and the next run finishes the rest.
- **Keys hold.** Every clean file has a unique, non-null key, as declared in the catalog. A dataset marked `drop_exact_duplicates` first loses each row that repeats another row in every column, and the run counts those rows with the repeated keys it resolved.
- **Files do not shrink or lose columns silently.** A file that loses more than 2% of its rows, drops a column or changes a column's type is refused. `--accept-schema-change` publishes a file whose columns were dropped or retyped, once downstream code is ready for it. It does not waive the row check: to accept a real drop in rows, raise that dataset's `max_row_drop_share` in the catalog.
- **Types are kept.** Clean files have the same columns and types as the files nflverse publishes.

### Where the data lives

Everything is under `data/`, which git ignores. Set `NFL_LAKE_ROOT` to put it elsewhere.

| Folder | Contents |
|---|---|
| `data/raw/<dataset>/<file stem>/` | Raw snapshots for `raw_history: all` datasets, named by upstream update time and checksum |
| `data/clean/<dataset>/<file name>` | The newest version of each upstream file with its key contract applied |
| `data/set_aside/<dataset>/<file name>` | Rows set aside because their key was null, such as stat rows with no player |
| `data/core/` | Normalized, joined core tables (`game`, `team_game`, `player`, `player_game`, `play` stored as `play/play_<season>.parquet`, `player_week_availability`, `depth_chart_snapshot`, `depth_chart_week`, `game_depth_chart`). Query this for modeling. |
| `data/manifest/ingest_manifest.json` | Which upstream file, checksums and contract rules each clean file was built from |
| `data/manifest/core_state.json` | The published core build: row counts and SHA-256 checksums of its files, the checksum of every clean file it was built from, and of the `nfl_lake` code that built it |
| `data/manifest/quality_report.json` | Persistent quality report written by each published core build: check outcomes, failing sample rows, table profiles with key-column null rates, and table changes |
| `data/manifest/listing_cache.json` | The last GitHub release listing of each repository, so that an unchanged one is not downloaded again |
| `data/manifest/runs.jsonl` | One line per update run: status, errors, counts |

Datasets marked `raw_history: all` in `catalog/datasets.yml` keep a raw snapshot of every upstream version whose rows differ from the one before; the rest keep only the clean file. A download is kept only when its dataset publishes, so a dataset that fails fetches its files again next time, and a changed rule on a dataset with no raw snapshot fetches its files again to rebuild them.

### Core tables

```
uv run python -m nfl_lake build-core
```

`build-core` builds every normalized table into `data/_staging/` first, runs the DuckDB checks (primary keys, zero join fan-out, one game per player a week, passers listed as quarterbacks on that week's roster, weekly depth charts that list the team's own players and come before their game, 32 current franchise codes, UTC kickoffs, cross-source boxscore and play-by-play identities for 2016+, stat bounds, and pinned real NFL anchor games), and publishes into `data/core/` only if zero hard (`error`) checks fail. Soft (`warn`) checks, such as in-season FTN/PFR charting lag or a score that goes down in the order of play, are printed without blocking the build. If any `error` check fails, nothing is published and the previous `data/core/` layer is untouched.

- **All tables or none.** Publishing moves the previous `data/core/` into `data/_core_backup/`, swaps the staged folder in for `data/core/` as a whole, writes `core_state.json`, and then deletes the backup (recovering automatically before clearing staging if a previous run was killed mid-swap). On Windows a core file that is open in another program stops the swap; the build then exits 1 and `data/core/` is as it was.
- **A clean file the build cannot use fails it the same way.** A file that cannot be read, or that has lost a column a core table selects (as after `update --accept-schema-change`), exits 1 with the table or check that needed it.
- **A played game must be in every feed.** The build refuses with exit `1` when a game with a final score older than 48 hours is missing from play-by-play, player stats, team stats or snap counts, and defers with exit `3` when a game played within the last 48 hours of the latest season is still lagging upstream; in both cases `data/core/` stays at its previous build.
- **Core follows `sync` automatically.** Run `sync` for daily updates and repairs, or run `build-core` manually after an `update` that changed anything. Until then `status` says the core tables are behind and `verify` exits 1.
- **Every build says what it changed.** After the checks, each table is compared on its key with the one published before (skipping the row-by-row comparison for files whose size and SHA-256 checksum match): rows added, removed and changed, the columns the changed rows differ in, and columns that came or went. The checks decide whether a build publishes; this report is for you to read, and published builds record the quality report in `data/manifest/quality_report.json` so `status` can show it without re-running the checks. `--dry-run` builds and checks the same way, prints the same report and publishes nothing. It holds the lock while it runs, because it builds in `data/_staging/`.

### Querying

DuckDB runs in-process and reads both `data/clean/` and `data/core/` directly:

```python
import duckdb

print(
    duckdb.sql("""
    SELECT season, game_type, count(*) AS player_games
    FROM read_parquet('data/core/player_game.parquet')
    GROUP BY 1, 2 ORDER BY 1, 2
""").fetchall()
)
```

In `data/core/`, no text value has spaces or line breaks around it and an empty one is null, `play_id`, snap counts and the PFR counts are integers, `game.gameday`, `play.game_date` and `player.birth_date` are dates, every team column uses the 32 current NFL franchise codes (`LV`, `LAC`, `LA`), `game.kickoff_utc` is UTC, `team_game.favored_by` is positive when that team is favored, `game.spread_line` is upstream's and is positive when the home team is favored, `game` and `team_game` include Vegas implied totals (`home_implied_total`, `away_implied_total`, `team_implied_total`, `opponent_implied_total`) and vig-free moneyline win probabilities (`*_vig_free_win_probability`), and `player_game` already includes snaps, Next Gen Stats (with Super Bowl week offsets fixed), PFR advanced stats, play-verified `offensive_fumble_recovery_tds` / `defensive_fumble_recovery_tds`, and from 2016 ffverse's expected fantasy points. `team_game` also separates `defensive_fumble_recovery_tds` and records the opponent non-defense scoring components (`opponent_defensive_td_points`, `opponent_fg_return_td_points`, `opponent_defensive_td_pat_points`, `opponent_offensive_safety_points`, `opponent_defensive_2pt_points`) from play-by-play. `is_designated_home` marks the home team on paper even at a neutral site, so `team_game` and `player_game` also carry the game's `location`: `Neutral` for every Super Bowl and for games away from both teams' stadiums, such as those abroad. Upstream marks four of the Bills' six Toronto games (2009 to 2012) `Home`.

`game.box_scores_add_up` is false for the 20 played games whose team stats do not add up to the score, all from 1999 to 2011. In 16 Jacksonville home games of 2001 and 2002 upstream files both teams' stats, and every Jacksonville player, under the visitor; leave games with `box_scores_add_up` false out of anything built on team or player stats.

`game.temp` and `game.wind` come from the schedule (with winds above 55 mph treated as outliers), and where it has none for an outdoor game, from play-by-play's weather text; most of 2022 and 2026 is filled that way. For played games, `game.home_qb_id` and `away_qb_id` are corrected from play-by-play when the schedule's listed quarterback did not play or threw no passes while another quarterback did, and `home_rest` and `away_rest` are computed directly from `gameday` intervals (with 7 for a team's first game of the season). Missing Home `surface` values (and conflicting unplayed Home surfaces such as 2026 `BUF00`) are filled from played Home games at the same `(season, stadium_id)`. A neutral-site game that the 2025 schedule puts at the home team's own stadium takes its venue from play-by-play, with `stadium_id` and `surface` empty. `team_game` and `play` carry the same venue and weather as `game` (`play.stadium` matches `game.stadium`).

`player_game.career_position` is upstream's label for the player today, applied to every season he played; `roster_position` is his position on that week's roster of his team, from 2016 on. Group by `roster_position` for anything that should know only what was known at the time. The `player` table is likewise as of its last update: `latest_team`, `status`, `jersey_number` and `years_of_experience` are today's. For players drafted before 1997, `draft_team` and `latest_team` hold the code of the city, not the franchise: Houston Oilers picks read `HOU` (the Oilers are today's `TEN`), Baltimore Colts picks `BAL` (today's `IND`), and St. Louis Cardinals picks `LA` (today's `ARI`), which this data cannot tell apart from Rams picks.

`player_game` has a row for every player who has a stat line or played at least one snap in the game (`key: game_id, gsis_id`). Upstream player stats leave out a player who played without recording a stat, such as a tight end who blocked all game; from 2013, the first season with snap counts, that game is here with `has_stat_line` false, 0 in every counting stat and the snaps played (0-snap rows without a stat line do not create rows, and snap shares above 1.0 are clamped to 1.0). An average over a player's rows therefore counts the games with nothing in them. Before 2013 a game without a stat has no row. A share that upstream publishes as NaN or infinity (1999 to 2008 only, or in `expected_*`) is null here.

Every share and percentage in `player_game` is on a 0 to 1 scale, including the four Next Gen Stats percentages that upstream writes from 0 to 100; the two CPOE columns are percentage points. Shares built on air yards can leave 0 to 1: `air_yards_share` runs from −3 to 4 and `wopr` from −1.8 to 2.9, because a team's air yards can be near zero or negative. `sack_yards_lost` is negative (`-22` for 22 yards lost), so net passing yards are `passing_yards + sack_yards_lost`.

Snap counts and PFR advanced stats name a player by Pro Football Reference (PFR) id only. The build takes the player from that week's roster of his team where it carries the PFR id, and otherwise from `player.pfr_id`. Upstream gives a few PFR ids to an older player of the same name, so a `player.pfr_id` match is refused when the season is outside that player's career, when that week's roster lists him with another team, or when a player off that week's roster would match an offensive lineman to a defensive player or vice versa. A snap row left without a player goes first to the one player of that team in the game with the same name and a stat line but no snaps, and otherwise to the one player on that team's weekly roster that week with a matching `full_name`. Section 2.8 of `docs/DATA_VERIFICATION.md` lists the rows this affects.

`player_week_availability` writes each injury label one way where upstream spells it several ways (`right Shoulder`, `Right Shoulder`), drops placeholder `'--'`, strips leading `'- '` prefixes, and expands truncated `'Not injury related - resting p'`. `Not injury related - resting player`, one of the most common practice entries, is a rest day, not an injury. `injury_report_modified_utc` is UTC in every season. Upstream marks its own column as UTC as well, but through the 2020 season that column holds US Pacific clock time; `docs/DATA_VERIFICATION.md` has the measurements.

The participation columns of `play` (who was on the field, formation, coverage; 2016 to 2025, none yet for 2026) come from another source from 2023, and some changed what they hold. The personnel strings changed format, so filter on `offense_rb_count`, `offense_te_count`, `offense_wr_count` and the three `defense_*_count` columns, which read both formats alike. `was_pressure` and `ftn_read_thrown` are gated strictly to `play_type = 'pass'`, and `number_of_pass_rushers`, `time_to_throw`, `route` and the coverage columns are kept on dropbacks only, as upstream has them through 2022. `offense_formation` and `route` use other words from 2023; section 2.11 of `docs/DATA_VERIFICATION.md` lists both. For shotgun against under center across seasons, use play-by-play's `shotgun` flag, filled on every pass and run play from 1999; it agrees with FTN's `ftn_qb_location` (2022 on) on 99% of plays.

If querying `data/clean/` directly, join games on `game_id`, not on team codes; `docs/SOURCE_INVENTORY.md` explains why.

### Known before kickoff

A feature for a game may use only what was known before that game kicked off, and anything from games that kicked off earlier. Sections 2.15 to 2.18 of `docs/DATA_VERIFICATION.md` have the measurements behind these rules.

- **Before kickoff:** teams, kickoff, `location`, roof, surface and division game; the spread, total and moneylines (for a past game, the last line upstream kept); that week's roster and `roster_position`; that week's injury report in `player_week_availability`; and the game's weekly depth chart.
- **Only after the game:** every stat in `player_game`, `team_game` and `play`, snaps, Next Gen Stats, PFR, FTN, participation and the `expected_*` columns; the `temp` and `wind` of a played game; and `game.home_qb_id` and `away_qb_id`, which for a played game name the quarterback who started.
- **Play order:** sort plays by `order_sequence`, then `play_id`. `play_id` does not always follow the order of play, and from 2022 it is out of order often enough to put a lower score after a higher one. 1999 and 2000 have no `order_sequence`.
- **Rest:** `home_rest` and `away_rest` are 7 in every team's first game of a season and the days since the team's previous `gameday` afterward.
- **Depth charts:** `game_depth_chart` provides the unified pre-kickoff chart for every game from 2016 on, bridging `depth_chart_week` (`2016–2024`) and the latest `depth_chart_snapshot` before `kickoff_utc` (`2025+`) with unified position abbreviations (`'K'` in both `depth_chart_snapshot` and `game_depth_chart`, normalizing `'PK'` from upstream weekly charts) and rescued `gsis_id` / `player_name` values. Each chart was made before the game and keeps starters who are ruled out, so read it with that week's injury report.
- **Participation:** in 2016, 2018 and 2019 upstream lists other than 11 players on hundreds of plays. Build on-field and route features from plays whose `n_offense` and `n_defense` are 11.
- **Team defense:** a safety credited to the team, such as one from a penalty in the end zone, has no player, so score a DraftKings defense from `team_game`.
- **Model columns change:** upstream recomputes `ep`, `epa`, `xpass` and the columns built on them for past seasons when its models change, and play-by-play keeps only the newest file. Note the upstream times `status` shows with each feature build.

Three soft checks of `build-core` report when the play order, the participation lists or the safeties stop holding.

### The catalog

`catalog/datasets.yml` defines each dataset: the release and file name, the GitHub repository when it is not nflverse's, the first season to ingest, the key, how much raw history to keep, and any rule for rows that would break the key. The header of the file documents every per-dataset setting, and an unknown setting is an error. To add a dataset, add an entry and run `update --datasets <name>`; the run fails with the reason if the key does not hold.

### Settings

| Variable | Effect |
|---|---|
| `NFL_LAKE_ROOT` | Folder for the lake. Default: `data` |
| `GITHUB_TOKEN` | Optional. A run makes one GitHub API call for each repository the catalog reads, and a few more when a download does not match the listing; without a token the limit is 60 an hour |
| `NFL_LAKE_SOURCE_DIR` | Read files from a local folder of `<release>/<file>` instead of GitHub |
| `LOG_LEVEL` | Progress detail on stderr. Default: `INFO` |

To keep these in a file, let uv read it: `uv run --env-file .env python -m nfl_lake update`.

## Scheduling

Run `sync` once a day; it downloads only what changed, heals any damaged files, and rebuilds `data/core/` when inputs changed or core needs repair. When upstream files land is not established yet (see Open questions in `docs/SOURCE_INVENTORY.md`), so the time in the cron line is an example, not a recommendation.

Windows Task Scheduler: create a task whose action has Program `cmd` and Arguments `/c "uv run --directory C:\path\to\nfl_data python -m nfl_lake sync"`.

cron:

```
30 9 * * * cd /path/to/nfl_data && uv run python -m nfl_lake sync >> "$HOME/nfl_lake_sync.log" 2>&1
```

The command needs the repo as its working directory, which `uv run --directory` and `cd` set, because it reads `catalog/` and writes `data/` relative to it. `sync` exits `0` on success, `3` when a core build is deferred due to a recent (<48h) upstream lag on a played game (leaving the previous core intact), and `1` when an error requires attention.

## Data licence

The nflverse-data files are published under CC BY 4.0, so anything published from this lake must credit nflverse. Two datasets come from FTN under different terms: `ftn_charting`, and `pbp_participation` from the 2023 season on, are CC BY-SA 4.0 and must be credited to "FTN Data via nflverse". Checked on 21 Nov 2026 against the licence file in `nflverse/nflverse-data` and the nflreadr documentation for the two FTN datasets.

`expected_fantasy_points_week` comes from `ffverse/ffopportunity`, whose repository is licensed GPL-3.0; it states no separate licence for its data files. Credit ffverse's ffopportunity when publishing anything built on it. Checked on 25 Nov 2026 against the repository's licence as GitHub reports it.
