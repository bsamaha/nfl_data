# Local NFL Data Lake

A local lake of the public nflverse files, plus ffverse's expected fantasy points: Parquet on disk, queried with DuckDB or polars, with a YAML catalog that holds one contract per dataset.

## Project status

The roadmap steps, in order:

1. Source inventory (done): `docs/SOURCE_INVENTORY.md`.
2. Clean project (done).
3. Ingest (done): `python -m nfl_lake update` publishes a checked copy of each upstream file into `data/clean/`.
4. Core tables (done): `python -m nfl_lake build-core` builds the normalized core tables into `data/core/` behind publish-time checks (`docs/DATA_VERIFICATION.md`).
5. Features (done): `python -m nfl_lake build-features` builds the point-in-time DraftKings Classic feature and target tables into `data/features/` behind publish-time checks (`docs/DATA_VERIFICATION.md`).
6. First projection.
7. Rebuild the app.

What works today is ingest (`data/clean/`), normalized core tables (`data/core/`), pre-kickoff Classic feature and target tables (`data/features/`), read-only UTC DuckDB querying and per-season profiling (`connect_lake`, `query`, `profile`), frozen consumer snapshots (`data/snapshots/`, `snapshot create/list/verify`), and DraftKings SQL scoring checks (`nfl_lake/draftkings.py` reading `catalog/draftkings.yml`).

## Install and test

You need [uv](https://docs.astral.sh/uv/). Run the commands from the repo root; they are the same in PowerShell, cmd and a Unix shell.

```
uv sync
uv run pytest
```

`uv sync` creates `.venv` from `uv.lock`, and downloads the Python version named in `.python-version` if you do not have it. No test touches the network. The tests run in several processes at once (pytest-xdist); `uv run pytest -n 0` runs them in one, which `--pdb` needs.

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
| `update` | Fetch what changed upstream, rebuild damaged files, apply clean contracts, and publish each passing dataset |
| `update --dry-run` | Show what would be fetched and published, and change nothing |
| `update --seasons 2015-2026` | Limit seasonal datasets to these seasons (`2026`, a range, or `2024,2026`) |
| `update --datasets pbp,schedules` | Limit the run to these datasets |
| `update --skip weekly_rosters` | Leave datasets out, e.g. to skip one that is broken upstream for a clean exit 0 |
| `build-core` | Build the normalized core tables into `data/core/`, gated by publish-time checks, and show what changed against the tables published before |
| `build-core --dry-run` | Build and check the core tables, show what would change, and publish nothing |
| `build-features` | Build the pre-kickoff Classic feature and target tables into `data/features/`, gated by publish-time checks, and show what changed against the tables published before |
| `build-features --dry-run` | Build and check the feature tables, show what would change, and publish nothing |
| `sync` | Run `update`, then `build-core` when clean files changed or `data/core/` is damaged or behind, and (once `data/features/` has been built) `build-features` when a core table it is built from changed or `data/features/` needs repair. A dataset that fails does not stop the others or the downstream builds; its errors are printed at the end and the exit code is 1 |
| `sync --skip weekly_rosters` | Leave datasets out of the update part |
| `sync --dry-run` | Show what `update`, `build-core`, and `build-features` would do, and change nothing. When `update` would publish nothing and the core would rebuild, it runs the clean-layer checks `build-core` starts with, so it says when the core build would wait and exits as `sync` would; when `update` would publish files, it says the core build may wait. It says the features would be rebuilt when they are damaged, behind the published core tables or built by other code or DraftKings rules, and otherwise, when the core would rebuild, that they are rebuilt if the core build changes a file of a core table they are built from. When a `build-features` died while publishing and `_features_backup/` holds the files `features_state.json` records and no other parquet file at its top level, it judges the features as `update` leaves them once it has put that folder back |
| `status` | What is published per clean dataset (including refresh verification timestamps), core table, and feature table, how the last run ended (including scope and notes), whether core or feature tables are behind their inputs or were built by other `nfl_lake` code, whether `data/core/` or `data/features/` needs repair, and which checks reported failing rows |
| `verify` | Re-check every published clean file and (when built, unless `--datasets` is given) core and feature table against its publish-time checks (those that depend on the date, such as a game FTN charting still lacks after 60 days, judged as of the UTC date the core build started, which the `run_id` in `core_state.json` begins with, so the day a snapshot is verified does not change their answer; a check that later code adds can still fail an older snapshot, as `docs/DATA_VERIFICATION.md` Section 2.20 shows), clean files and core tables also against their keys, compare each core file with the checksum `core_state.json` records (a file that differs is reported as a core that needs repair, as `status` reports it), and report downstream tables built from earlier inputs, or verify a frozen snapshot with `--snapshot <id>`; `--deep` also re-hashes every clean, set-aside, raw snapshot, and feature file |
| `unlock` | Clear the lock left by an update, core build, or feature build that was killed |
| `query <sql>` / `query --file <path>` | Run a single read-only SQL `SELECT` query against `core`, `features`, `clean`, and `set_aside` views in UTC DuckDB (`--format table\|csv\|json`, `--snapshot <id>`) |
| `profile <table> [columns...]` | Report per-season row counts, non-null counts, null rates, distinct counts, and numeric min/median/max across `core`, `features`, `clean`, or `set_aside` (`--format table\|csv\|json`, `--snapshot <id>`) |
| `snapshot create [--name <id>] [--note <text>]` | Freeze an immutable consumer snapshot of `core/`, `features/` (when built), `clean/`, `set_aside/`, and manifests under `data/snapshots/<snapshot_id>/` |
| `snapshot list` | List frozen consumer snapshots sorted by creation time. A folder of `data/snapshots/` that cannot be read as a snapshot (its name is not a valid snapshot ID, or its `snapshot.json` is missing, damaged or records another ID) is named on stderr after the list, and the command exits 1 |
| `snapshot verify <snapshot_id>` | Verify a snapshot's `snapshot.json` manifest, file sizes, and SHA-256 checksums |

`update`, `build-core`, `sync` and `verify` exit 1 when they find a problem, and `update` and `verify` also when they find nothing to work on: a selection that matches no upstream file, or a lake with nothing published. `build-core` and `sync` exit 3 when the core build is only waiting: a game played today or on the two days before (UTC dates) has not reached every feed yet, `data/core/` is as it was, and the next run tries again. While it waits, `sync` still repairs `data/features/` or brings it up to date with the published core tables before it exits 3. If `data/core/` is damaged at that moment they exit 1 instead, because waiting does not repair it, and so does a `sync` whose feature build fails meanwhile; the `DEFERRED` lines that say the core build waits come first either way. `query`, `profile`, and `snapshot` exit 1 on errors (invalid or non-`SELECT` SQL, unknown table or column, invalid, missing, or corrupt snapshot, or lock contention). A command that could not start, such as one with a mistyped option, exits 2. `status` only reports: it exits 0 even when the last run failed. Pass `--catalog <path>` after a subcommand that reads the catalog (`update`, `sync`, `status`, `verify`). `--help` on any command lists its options.

A lock left behind by a run that was killed is cleared by the next run with a warning and a run note, once the process that took it is no longer running on this computer. `unlock` removes a lock by hand.

When `verify` reports a damaged clean or set-aside file, run `update`: it rebuilds the file from its newest raw snapshot, or fetches it again where there is none. A damaged raw snapshot that is the newest of its file is moved to `data/_quarantine/` and fetched again by that `update`. An older snapshot cannot be fetched again; delete it, and `verify --deep` passes. When `verify` reports a damaged core file, or core tables built from an earlier clean layer, run `build-core` to rebuild the core layer.

### What a run guarantees

- **Reruns change no data.** A second run with no upstream change fetches nothing and rewrites no data file; it adds one line to the run log. When upstream republishes a file with the same rows, as it often does with only a new build time, the file is fetched but its clean and raw files are left as they are, and its manifest record updates `refreshed_at` so `status` shows when it was verified. A published file that no longer matches its recorded checksum is rebuilt or fetched again, and the run's summary and its line in `runs.jsonl` carry a note saying which file.
- **Corrections land.** A season file is replaced whole from the newest upstream copy. Nothing is merged row by row.
- **A failure stays in its dataset.** A dataset is published only if every one of its files downloaded intact and passed its contract; otherwise its clean layer stays as it was. The other datasets in the run still publish, the run's summary still reports the run ID and notes alongside the errors, and the run exits 1. Publishing goes file by file: a file's set-aside rows are moved or removed first, then its clean file is renamed. If it is interrupted, for example by a clean file that is open in another program, the error says how many files were published and the next run finishes the rest.
- **Keys hold.** Every clean file has a unique, non-null key, as declared in the catalog. A dataset marked `drop_exact_duplicates` first loses each row that repeats another row in every column, and the run counts exact duplicates dropped and repeated keys resolved separately.
- **Files do not shrink or lose columns silently.** A file that loses more than 2% of its rows, drops a column or changes a column's type is refused. `--accept-schema-change` publishes a file whose columns were dropped or retyped, once downstream code is ready for it. It does not waive the row check: to accept a real drop in rows, raise that dataset's `max_row_drop_share` in the catalog.
- **Types are kept.** Clean files have the same columns and types as the files nflverse publishes.

### Where the data lives

Everything is under `data/`, which git ignores. Set `NFL_LAKE_ROOT` to put it elsewhere.

| Folder | Contents |
|---|---|
| `data/raw/<dataset>/<file stem>/` | Raw snapshots for `raw_history: all` datasets, named by upstream update time and checksum |
| `data/clean/<dataset>/<file name>` | The newest version of each upstream file with its key contract applied |
| `data/set_aside/<dataset>/<file name>` | Rows set aside because their key was null, such as stat rows with no player |
| `data/core/` | Normalized, joined core tables (`game`, `team_game`, `player`, `player_game`, `play` stored as `play/play_<season>.parquet`, `player_week_availability`, `depth_chart_snapshot`, `depth_chart_week`, `game_depth_chart`). |
| `data/features/` | Point-in-time DraftKings Classic feature and target tables (`team_game_features` for DST and team context, `player_game_features` for `QB`/`RB`/`WR`/`TE`, `2016+` with `2015` lookback). Query this for Classic projections. |
| `data/snapshots/<snapshot_id>/` | Frozen, immutable consumer snapshots holding copies of `core/`, `features/` (when built), `clean/`, `set_aside/`, and manifests (`snapshot create` verifies `core/`, `features/`, `clean/`, `set_aside/`, and `ingest_manifest.json`, requires downstream layers to be up to date with their inputs, and leaves out a quality report whose `run_id` differs from the recorded build, with a warning whenever the snapshot holds no quality report of its core or feature build), plus `snapshot.json` (file sizes and SHA-256 checksums, `core_run_id` and the core build's `code_sha256`, over every `nfl_lake` module but `features.py`, and when features are built `features_run_id` and the feature build's `features_code_sha256`, over every module) |
| `data/manifest/ingest_manifest.json` | Which upstream file, checksums, publish/refresh times, and contract rules each clean file was built from |
| `data/manifest/core_state.json` | The published core build: its `run_id`, which begins with the UTC time the build started (`build-core` and `verify` judge the checks that depend on the date as of that day), when it was published (`built_at`), row counts and SHA-256 checksums of its files, the checksum of every clean file it was built from, and of the `nfl_lake` code that built it (every module but `features.py`, which only the feature build runs) |
| `data/manifest/quality_report.json` | Written by each published core build: every check with its count of failing rows and a few of them, `table_profiles` with all-era (`null_rates`), 2016+ (`null_rates_since_2016`), and latest-season (`latest_season`, `null_rates_latest_season`) empty-value shares, and what the build changed against the one before |
| `data/manifest/features_state.json` | The published feature build: row counts and SHA-256 checksums of its files, `core_run_id` (the core run that was published when the features were built; whether they are behind is judged by the core checksums in `core_inputs`, not by it), the checksums of the files of the seven core tables the feature build reads (`core_inputs`: `game`, `team_game`, `player`, `player_game`, `play`, `player_week_availability` and `game_depth_chart`) and of `catalog/draftkings.yml`, `code_sha256` (of every `nfl_lake` module), and the version of DuckDB that built the tables (`duckdb_version`) |
| `data/manifest/features_quality_report.json` | Written by each published feature build: every feature check result, `table_profiles`, and row-by-row `table_changes` against the previous feature build |
| `data/manifest/listing_cache.json` | The last GitHub release listing of each repository, so that an unchanged one is not downloaded again |
| `data/manifest/runs.jsonl` | One line per update run: status, scope, errors, counts, published and refreshed files, non-zero per-file set-aside row counts, and notes on damaged files or crash recoveries |
| `data/_staging/` | Files being fetched or built; emptied when the run ends |
| `data/_core_backup/` | The previous core tables while a build is publishing; removed when it has |
| `data/_features_backup/` | The previous feature tables while a feature build is publishing; removed when it has |
| `data/_quarantine/raw/` | Damaged raw snapshots that `update` moved aside. Nothing reads them; delete them when you have looked |

Datasets marked `raw_history: all` in `catalog/datasets.yml` keep a raw snapshot of every upstream version whose rows differ from the one before; the rest keep only the clean file. A download is kept only when its dataset publishes, so a dataset that fails fetches its files again next time, and a changed rule on a dataset with no raw snapshot fetches its files again to rebuild them.

### Core tables

```
uv run python -m nfl_lake build-core
```

`build-core` builds every normalized table into `data/_staging/` first, runs the DuckDB checks (primary keys, zero join fan-out, one game per player and per team a week, passers listed as quarterbacks on that week's roster, weekly depth charts that list the team's own players and come before their game, 32 current franchise codes, UTC kickoffs, cross-source boxscore and play-by-play identities for 2016+, stat bounds, zero non-finite floats, pass-through coverage and pass/dropback/scrimmage gating, DraftKings reconciliation checks `dk_offense_reconciles_ppr` and `dk_anchor_scores_exact`, and pinned real NFL anchor games), and publishes into `data/core/` only if zero hard (`error`) checks fail. Soft (`warn`) checks, such as in-season FTN/PFR charting lag or a score that goes down in the order of play, are printed without blocking the build. A game played more than 60 days ago (UTC dates) that FTN charting still lacks is an `error` (`docs/DATA_VERIFICATION.md` Section 2.20). One soft check does hold a build back: a recent game that is missing from a required feed (see "A played game must be in every feed" below). If any `error` check fails, nothing is published and the previous `data/core/` layer is untouched.

- **All tables or none.** Publishing moves the previous `data/core/` into `data/_core_backup/`, moves the staged folder in as `data/core/`, writes `core_state.json`, and then deletes the backup. If a run is killed part-way, the next `update`, `build-core` or `sync` puts back whichever of the two folders `core_state.json` records (logging a warning, with `update` and `sync` recording a note in `runs.jsonl`). On Windows a core file that is open in another program stops the first move; the build then exits 1 and `data/core/` is as it was.
- **A clean file the build cannot use fails it the same way.** A file that cannot be read, or that has lost a column a core table selects (as after `update --accept-schema-change`), exits 1 with the table or check that needed it.
- **A played game must be in every feed.** The build exits 1 when a game with a final score is missing from play-by-play, player stats, team stats or snap counts. When every such game is from the latest season and was played today or on the two days before (UTC dates), the build waits instead and exits 3. In both cases `data/core/` stays at its previous build.
- **Core follows `sync` automatically.** Run `sync` for daily updates and repairs, or run `build-core` manually after an `update` that changed anything. Until then `status` says the core tables are behind and `verify` exits 1.
- **Every build says what it changed.** After the checks, each table is compared on its key with the one published before (skipping the row-by-row comparison for files whose size and SHA-256 checksum match): rows added, removed and changed, the columns the changed rows differ in, and columns that came or went. A floating-point value counts as changed when it moved by more than `1e-9` times the larger of 1 and its size, because upstream republishes play-by-play and player stats with sums such as EPA a few units of the last binary digit apart (`docs/DATA_VERIFICATION.md` Section 2.21). The feature build reports the same way, except that it holds a rebuild from the same core files to every bit (below). The checks decide whether a build publishes; this report is for you to read. A published build records it with its check results in `data/manifest/quality_report.json`, which `status` reads. `--dry-run` builds and checks the same way, prints the same report and publishes nothing. It holds the lock while it runs, because it builds in `data/_staging/`.

### Feature tables (`data/features/`)

```
uv run python -m nfl_lake build-features
```

`build-features` builds two point-in-time DraftKings Classic tables (`2016+` regular season and postseason, using `2015` games strictly as a rolling lookback buffer) into `data/_staging/`, builds them twice more from copies of the core as it stood before two kickoffs (see "Known before kickoff" below), runs the feature checks of `nfl_lake/features.py`, compares every row with the feature build published before, and publishes with two renames: the published `data/features/` moves to `data/_features_backup/`, then the staged folder moves in as `data/features/`. Between the two there is no `data/features/`; a run killed there is put back by the next `update`, `sync`, `build-features` or `snapshot create` from whichever folder `manifest/features_state.json` records:

- **`team_game_features.parquet` (`key: game_id, team`):** Two rows per scheduled or played `2016+` game. Carries pre-kickoff game, rest, surface and `roof_type` (the stadium's roof: `dome`, `outdoors` or `retractable`, never whether a retractable roof was open or closed, which the schedule says only once the game is played; `docs/DATA_VERIFICATION.md` Section 2.13), and Vegas implied-total/win-probability context, `expected_starting_qb_id` (the highest-ranked quarterback on the game's depth chart among the team's `player_game_features` candidates, so never one that week's roster has on another team's active roster or, outside 2016, lists with a status other than `ACT` or `INA`; those ruled `Out` or `Doubtful`, and in 2016 those with another roster status, are put last; empty when no quarterback on the chart is a candidate) and QB-change indicators, rolling `l3`/`l8`/`season` offensive pace, neutral-script pass rate, red-zone plays, EPA, sack/turnover vulnerability (no pressure rates until participation, which `play.was_pressure` comes from, has a file for the current season; it has none for 2026), rolling defensive/DST rates and positional DraftKings points allowed (`QB`, `RB`, `WR`, `TE`, by the opposing player's `roster_position`, or his `snap_count_position` in the `2015` lookback, which has no roster positions), joined opponent offensive vulnerability, and realized `target_*` DST columns (`target_draftkings_dst_points` plus component stats, all `NULL` when `NOT is_played`).
- **`player_game_features.parquet` (`key: game_id, gsis_id`):** One row per pre-kickoff Classic skill candidate (`QB`, `RB`, `WR`, `TE`) on the 53-man active roster (`roster_status IN ('ACT', 'INA')` collapsed into `on_active_roster`, so the game-day inactive list, announced 90 minutes before kickoff, does not show in it) or listed on Offense `game_depth_chart`, unless that week's roster has him on another team's active roster (a player traded after his old team drew its chart). The 2016 weekly rosters list some players who played that week as `RES`, `SUS` or `DEV`, so in 2016, and only then, a player on the depth chart with a status other than `ACT` or `INA` is a candidate unless his injury report says `Out`. His `on_active_roster` follows the roster status, as in every other season, so it is false, and his teammates' vacated shares count him as absent. A player has at most one row a week. Carries availability (`report_status`, `practice_status`, `is_resting_veteran`), depth-chart rank (`position_order_rank` orders a team's candidates at each position by `slot_depth_rank`, then a halfback before a fullback, then the player's `offense_pct_l8` before kickoff, highest first and none last; `higher_ranked_teammate_out_or_doubtful` reads the same order), vacated teammate `l4` target/air-yards/carry/snap shares from teammates ruled `Out` or `Doubtful` or off that week's active roster, rolling `l1`/`l3`/`l8`/`season` and 4-game half-life EWMA usage, red-zone/goal-line opportunities, expected fantasy points and the points scored over them (both as ffverse counts them, from `player_game.total_fantasy_points_over_expected`), Next Gen Stats, PFR efficiency, joined team and opponent matchup context, and realized `target_*` columns (`in_player_game`, `target_played_offense_snap`, component stats, yardage-bonus flags, and `target_draftkings_offense_points`, all `NULL` when `NOT is_played` and `0` for played non-participants).

A rebuild by the same code and DuckDB version from the same core layer writes identical tables, also when the core files hold their rows in another order and whatever thread count the build's DuckDB connection starts with, so its report against the build before says no change, and games added to the core leave the rows of the games before them identical bit for bit, because the `_season` averages and rates add up their games in game order (measured on the core layer of 26 Nov 2026, on a copy of it with the rows of every file reversed, from DuckDB connections that started at 1, 4 and 32 threads, and on copies of it cut at 13 points in time of 2016–2026; `docs/DATA_VERIFICATION.md` Section 3.4). The feature tables are also written on one DuckDB thread, which moves none of their bits but lets a build run within a lower memory limit. The build checks that a rebuild from the same core files changes nothing: when `manifest/features_state.json` records the same core files, code, DraftKings rules and DuckDB version as the new build, and the published feature files are intact, a table with a value that differs from the published one's fails the build, with or without `--dry-run`, and nothing is published. It compares values as the change report does but with no tolerance, so a float one unit in the last place away counts, and so does a zero that differs only in its sign. A build by another DuckDB version is not held to the published tables, as another version need not write the same bits (`docs/DATA_VERIFICATION.md` Section 3.4). That core files holding their rows in another order give the same tables is measured, not checked: a rebuild reads the same files in the same order, so a sum of floats that depends on that order comes out the same each time.

Once `build-features` has been run at least once, `sync` automatically rebuilds `data/features/` whenever a core table it is built from changes or `data/features/` needs repair. Whether the features are behind the core tables is judged by the checksums of the files of the seven core tables the feature build reads, as they were when it ran, which `features_state.json` records, against those `core_state.json` records for the published files of the same core tables: a `build-core` that rewrites the same files under a new run ID leaves them current, so `status`, `verify` and `snapshot create` do not report them behind, and so does one that changes only `depth_chart_snapshot` or `depth_chart_week`, which the feature build does not read; a changed, new or missing file of one of the seven, such as the play file of a new season, puts them behind until they are rebuilt. A core file that no longer matches `core_state.json` is damage that `build-core` repairs, not a reason to rebuild the features.

### Querying

Use `connect_lake(root_dir=None, *, snapshot=None)` from `nfl_lake.query` to open a read-only UTC DuckDB connection with `core`, `features`, `clean`, and `set_aside` schemas pre-registered via `read_parquet(..., union_by_name=true)` across both single-file tables and partitioned tables such as `core.play`. Pass `snapshot="<id>"` to pin queries to an immutable consumer snapshot created with `snapshot create`. The CLI exposes the same catalog and snapshot support for ad-hoc exploration, and `nfl_lake/draftkings.py` loads `catalog/draftkings.yml` and provides DuckDB SQL scoring helpers for Classic offense and DST:

```python
from nfl_lake.query import connect_lake

with connect_lake() as conn:
    print(
        conn.execute("""
        SELECT season, game_type, count(*) AS player_games
        FROM core.player_game
        GROUP BY 1, 2 ORDER BY 1, 2
    """).fetchall()
    )
```

```
uv run python -m nfl_lake query "SELECT season, count(*) AS games FROM core.game GROUP BY 1 ORDER BY 1"
uv run python -m nfl_lake profile core.player_game passing_yards rushing_yards --format csv
uv run python -m nfl_lake snapshot create --name baseline_2026 --note "before week 12"
uv run python -m nfl_lake snapshot list
uv run python -m nfl_lake snapshot verify baseline_2026
uv run python -m nfl_lake query --snapshot baseline_2026 "SELECT count(*) FROM core.game"
```

In `data/core/`, no text value has spaces or line breaks around it and an empty one is null, `play_id`, snap counts and the PFR counts are integers, `game.gameday`, `play.game_date` and `player.birth_date` are dates, every team column uses the 32 current NFL franchise codes (`LV`, `LAC`, `LA`), `game.kickoff_utc` is UTC, `team_game.favored_by` is positive when that team is favored, `game.spread_line` is upstream's and is positive when the home team is favored, `game` and `team_game` include Vegas implied totals (`home_implied_total`, `away_implied_total`, `team_implied_total`, `opponent_implied_total`) and vig-free moneyline win probabilities (`*_vig_free_win_probability`), and `player_game` already includes snaps, Next Gen Stats (with Super Bowl week offsets fixed), PFR advanced stats, play-verified `offensive_fumble_recovery_tds` / `defensive_fumble_recovery_tds`, and from 2016 ffverse's expected fantasy points, with `total_fantasy_points_over_expected`: the points ffverse counts for the player minus the points it expects. `fantasy_points_ppr` is not used for that, since it also counts return touchdowns and fumbles lost on sacks, which ffverse leaves out (Section 2.14 of `docs/DATA_VERIFICATION.md`). `team_game` also carries `team_def_sacks` (opponent `sacks_suffered`, so DraftKings defense scoring includes team sacks credited to no player), `offensive_fumble_recovery_tds`, `defensive_fumble_recovery_tds`, and `points_allowed_excluding_offense`: the points DraftKings counts against a team's defence and special teams. It is `points_allowed` less `opponent_defensive_td_points` (touchdowns the opponent's defence scored on an interception or fumble return) and `opponent_safety_points`. The extra point after such a touchdown still counts. Section 4.2 of `docs/DATA_VERIFICATION.md` has the rule and the two cases it does not name. `is_designated_home` marks the home team on paper even at a neutral site, so `team_game` and `player_game` also carry the game's `location`: `Neutral` for every Super Bowl and for games away from both teams' stadiums, such as those abroad. Upstream marks four of the Bills' six Toronto games (2009 to 2012) `Home`.

`game.box_scores_add_up` is false for the 20 played games whose team stats do not add up to the score, all from 1999 to 2011. In 16 Jacksonville home games of 2001 and 2002 upstream files both teams' stats, and every Jacksonville player, under the visitor; leave games with `box_scores_add_up` false out of anything built on team or player stats.

`game.temp` and `game.wind` come from the schedule (with winds above 55 mph treated as outliers), and where it has none for an outdoor game, from play-by-play's weather text; most of 2022 and 2026 is filled that way. For played games, `game.home_qb_id` and `away_qb_id` are the quarterbacks who started, from play-by-play: of the quarterbacks on the team's roster that week (before 2016, a `QB` in `player` or one the schedule names) who dropped back in the game, the one who took the team's first dropback, unless another of them ran the ball before that and dropped back more often. A starter who sat out the first series did not start the game. The schedule's listing stays only for games not yet played and for three games of 1999 and 2000 whose play-by-play names no quarterback. `home_qb_name` / `away_qb_name` come from `player` on that ID, and `home_rest` and `away_rest` are the days since the team's previous `gameday` that season, counting the Buffalo–Cincinnati game of 2 January 2023 that was abandoned; a team's first game of a season keeps the schedule's figure. That differs from the schedule's own rest on `32` team-games, all after Saturday or moved games in 2019 and 2021. A played home game with no `surface` in the schedule takes that of the nearest played home game at the same stadium that season (`125` games, 2022 to 2026). A home game not yet played takes the surface of the stadium's last played home game that season, because the schedule's listing for unplayed games can be out of date (three 2026 games at `BUF00`). A neutral-site game that the 2025 schedule puts at the home team's own stadium takes its venue from play-by-play, with `stadium_id` and `surface` empty. `team_game` and `play` carry the same venue and weather as `game` (`play.stadium` is `game.stadium`, not play-by-play's own name for it).

`player_game.career_position` is upstream's label for the player today, applied to every season he played; `roster_position` is his position on that week's roster of his team, from 2016 on, and `snap_count_position` the position the game's snap counts list him at, from 2013 on. Group by `roster_position` for anything that should know only what was known at the time, and by `snap_count_position` for games before 2016, which have no roster positions. The `player` table is likewise as of its last update: `latest_team`, `status`, `jersey_number` and `years_of_experience` are today's. For players drafted before 1997, `draft_team` and `latest_team` hold the code of the city, not the franchise: Houston Oilers picks read `HOU` (the Oilers are today's `TEN`), Baltimore Colts picks `BAL` (today's `IND`), and St. Louis Cardinals picks `LA` (today's `ARI`), which this data cannot tell apart from Rams picks.

`player_game` has a row for every player who has a stat line or played at least one snap in the game (`key: game_id, gsis_id`). Upstream player stats leave out a player who played without recording a stat, such as a tight end who blocked all game; from 2013, the first season with snap counts, that game is here with `has_stat_line` false, 0 in every counting stat and the snaps played (0-snap rows without a stat line do not create rows, and snap shares above 1.0 are clamped to 1.0). An average over a player's rows therefore counts the games with nothing in them. Before 2013 a game without a stat has no row. A share that upstream publishes as NaN or infinity (1999 to 2008 only) is null here.

Every share and percentage in `player_game` is on a 0 to 1 scale, including the four Next Gen Stats percentages that upstream writes from 0 to 100; the two CPOE columns are percentage points. Shares built on air yards can leave 0 to 1: `air_yards_share` runs from −3 to 4 and `wopr` from −1.8 to 2.9, because a team's air yards can be near zero or negative. `sack_yards_lost` is negative (`-22` for 22 yards lost), so net passing yards are `passing_yards + sack_yards_lost`.

Snap counts and PFR advanced stats name a player by Pro Football Reference (PFR) id only. The build takes the player from that week's roster of his team where it carries the PFR id, and otherwise from `player.pfr_id`. Upstream gives a few PFR ids to another player of the same name, so a `player.pfr_id` match is refused when the season is outside that player's career, when that week's roster lists him with another team, or when a player off that week's roster would match an offensive lineman to a defensive player or vice versa. Where no weekly roster lists the player, as before 2016, it is also refused when, by that game, he has no stat line that season for either team of the game and another player of the snap row's name has one for its team. A snap row left without a player goes first to the one player of that team in the game with the same name and a stat line but no snaps, then to the one player on that team's weekly roster that week with a matching `full_name`, and then to the player whom its PFR id's rows in that team's earlier games of the season name, when no weekly roster lists him that week. No step reads a later game, so a later game never changes the player an earlier snap row goes to. Section 2.8 of `docs/DATA_VERIFICATION.md` lists the rows this affects.

`player_week_availability` writes each injury label one way where upstream spells it several ways (`right Shoulder`, `Right Shoulder`), drops placeholder `'--'`, strips leading `'- '` prefixes, and expands truncated `'Not injury related - resting p'`. `Not injury related - resting player`, one of the most common practice entries, is a rest day, not an injury. `injury_report_modified_utc` is UTC in every season. Upstream marks its own column as UTC as well, but through the 2020 season that column holds US Pacific clock time; `docs/DATA_VERIFICATION.md` has the measurements.

The participation columns of `play` (who was on the field, formation, coverage; 2016 to 2025, none yet for 2026) come from another source from 2023, and some changed what they hold. The personnel strings changed format, so filter on `offense_rb_count`, `offense_te_count`, `offense_wr_count` and the three `defense_*_count` columns, which read both formats alike. `was_pressure`, `ftn_read_thrown` and the two coverage columns are kept on pass plays only (`play_type = 'pass'`, which leaves out scrambles), and `number_of_pass_rushers`, `time_to_throw` and `route` on dropbacks only, as upstream has them through 2022. `offense_formation` and `route` use other words from 2023; section 2.11 of `docs/DATA_VERIFICATION.md` lists both. For shotgun against under center across seasons, use play-by-play's `shotgun` flag, filled on every pass and run play from 1999; it agrees with FTN's `ftn_qb_location` (2022 on) on 99% of plays.

If querying `data/clean/` directly, join games on `game_id`, not on team codes; `docs/SOURCE_INVENTORY.md` explains why.

### Known before kickoff

A feature for a game may use that game's own listings, which the first list below names, and anything from the games of earlier weeks, but nothing from the games of its own week, even one that kicked off before it, nor a label that holds the player's value of today. `build-features` holds each build to that rule: it builds both tables again from the core as it stood before the first kickoff of the latest 2016+ week whose games are all played, and of 2016 week 9, whose depth charts still list a player who had joined another team that week, and publishes nothing when a row of an earlier week's game, or any column but the outcomes of a row of that week, differs at all (a float by any amount, or in its sign). That core holds no game not yet scheduled then, no score, weather, referee, starting quarterback, retractable roof state, stat line or play of a game from then on, and no later roster, injury report or depth chart; that week's game-day inactives are `ACT`, and each player label of today, such as `career_position` and `latest_team`, holds another of its values (`features_known_before_kickoff`, Section 3.4 of `docs/DATA_VERIFICATION.md`). Sections 2.15 to 2.18 of `docs/DATA_VERIFICATION.md` have the measurements behind these rules.

- **Before kickoff:** teams, kickoff, `location`, the stadium's roof type, surface and division game; the spread, total and moneylines (for a past game, the last line upstream kept); that week's roster and `roster_position`; that week's injury report in `player_week_availability`; and the game's weekly depth chart.
- **Only after the game:** every stat in `player_game`, `team_game` and `play`, snaps and `snap_count_position`, Next Gen Stats, PFR, FTN, participation and the `expected_*` columns; the `temp` and `wind` of a played game, and whether a retractable roof was open or closed (the schedule lists it empty before the game); and `game.home_qb_id` and `away_qb_id` of a played game. They are the quarterback who started, from play-by-play, not the schedule's listing: from 2016 the two differ in `72` of `5,850` played team-games, such as `2022_18_TB_ATL`, where the schedule lists Blaine Gabbert and Tom Brady started (measured on 27 Nov 2026 on the files of 26 Nov). Against the quarterback that participation puts on the field for his team's first play from scrimmage other than a two-point try (2016 to 2025), they agree in `5,482` of `5,485` team-games; the other three are starters who only handed off before they left (`2022_14_LV_LA`, and Josh Allen in `2024_18_BUF_NE` and `2025_18_NYJ_BUF`).
- **Play order:** sort plays by `order_sequence`, then `play_id`. `play_id` does not always follow the order of play, and from 2022 it is out of order often enough to put a lower score after a higher one. 1999 and 2000 have no `order_sequence`.
- **Rest:** `home_rest` and `away_rest` are the days since the team's previous `gameday` of the season. A team's first game has the schedule's figure, which is 7 for all but five of them.
- **Depth charts:** `game_depth_chart` has one chart per game and team from 2016: the weekly chart of the game's own season, week, game type and team (2016 to 2024, `source_kind` `weekly`), and from 2025 the last whole `depth_chart_snapshot` before `kickoff_utc` (`snapshot`). A snapshot that upstream published cut short is passed over. Each chart was made before the game and keeps starters who are ruled out, so read it with that week's injury report. The two sources are side by side, not translated into one another: every depth-chart table writes the kicker `K` and names its position column `depth_position`, and `depth_chart_snapshot` has the parsed `snapshot_utc` in place of upstream's text `dt`. The other position words, `pos_slot` and what `depth_rank` counts mean what they mean in their own source, so filter on `source_kind` before comparing seasons. `depth_chart_snapshot` keeps upstream's `pos_rank`, a player's place among everyone at his position; the `depth_rank` of a snapshot row in `game_depth_chart` is his place within his slot, a different number on 8% of snapshot rows, nearly all of them wide receivers (measured on 25 Nov 2026). A game that has not been played holds the newest snapshot, which may be days or weeks old and is replaced by later builds; `lead_hours` says how old.
- **Participation:** in 2016, 2018 and 2019 upstream lists other than 11 players on hundreds of plays. Build on-field and route features from plays whose `n_offense` and `n_defense` are 11.
- **Team defense:** a safety credited to the team, such as one from a penalty in the end zone, has no player, so score a DraftKings defense from `team_game`, and take its points allowed from `points_allowed_excluding_offense`, not from the scoreboard.
- **Model columns change:** upstream recomputes `ep`, `epa`, `xpass` and the columns built on them for past seasons when its models change, and play-by-play keeps only the newest file. Note the upstream times `status` shows with each feature build.

Three soft checks of `build-core` report when the play order, the participation lists or the safeties stop holding.

### Vocabulary

Pass-through columns in `data/clean/` and `data/core/` keep upstream nflverse names (such as `team_game.def_tds` and `def_safeties`) so queries stay compatible with nflverse dictionaries. Columns and files created by `nfl_lake` use full, domain-neutral names rather than provider jargon or abbreviations (`catalog/draftkings.yml` and `nfl_lake/draftkings.py` are where contest-specific DraftKings rules and scoring live). A pass-through column is renamed in one case: where upstream uses its name for something else in another file, or several names for one thing. So a player's position today is `career_position` and his position on that week's roster is `roster_position` in every core table (upstream calls both `position`), and his name written out is `full_name` and its short form (`P.Mahomes`) `short_name` (upstream: `display_name`, `player_display_name`, `player_name`, and `player_name` again for the short form).

| Context | Canonical names |
|---|---|
| Ingest catalog (`catalog/datasets.yml`) | `default_repo`, `file_pattern`, `raw_history` (`none` \| `all`), `set_aside_null_keys`, `max_row_drop_share`, `max_set_aside_share` |
| Lake folders & manifests (`data/`) | `set_aside/`, `snapshots/<snapshot_id>/`, `.lake.lock`, `manifest/ingest_manifest.json`, `manifest/quality_report.json` (`checks`, `table_profiles` with `null_rates`, `null_rates_since_2016`, `latest_season`, `null_rates_latest_season`, `table_changes`), `snapshot.json` |
| Core tables & keys (`data/core/`) | `player_week_availability`, `player_game.gsis_id`, `player_game.pfr_rec_target_passer_rating`, `is_designated_home` |
| Players (`data/core/`) | `career_position` (`player`, `player_game`), `roster_position` (`player_game`, `player_week_availability`), `snap_count_position` (`player_game`), `roster_depth_chart_position` (`player_week_availability`; the depth-chart tables have `depth_position`), `full_name` (`player`, `player_game` and the three depth-chart tables), `short_name` (`player`, `player_game`) |
| Depth charts (`data/core/`) | All three tables have `depth_position` (`'PK'` → `'K'`); `depth_chart_week` and `game_depth_chart` have `depth_rank`; `depth_chart_snapshot` keeps upstream's `pos_rank` and keys on `snapshot_utc, team, pos_id, pos_rank` |
| Derived betting & scoring (`data/core/`) | `*_implied_total`, `*_vig_free_win_probability`, `defensive_fumble_recovery_tds`, `opponent_defensive_td_points`, `opponent_safety_points`, `points_allowed_excluding_offense` |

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

Run `sync` once a day; it downloads only what changed, rebuilds a published file that no longer matches its record, and rebuilds `data/core/` when clean files changed or the core tables are damaged or behind. When upstream files land is not established yet (see Open questions in `docs/SOURCE_INVENTORY.md`), so the time in the cron line is an example, not a recommendation.

Windows Task Scheduler: create a task whose action has Program `cmd` and Arguments `/c "uv run --directory C:\path\to\nfl_data python -m nfl_lake sync"`.

cron:

```
30 9 * * * cd /path/to/nfl_data && uv run python -m nfl_lake sync >> "$HOME/nfl_lake_sync.log" 2>&1
```

The command needs the repo as its working directory, which `uv run --directory` and `cd` set, because it reads `catalog/` and writes `data/` relative to it. `sync` exits 0 on success, 3 when the core build is only waiting for a recent game to reach every feed (the previous core tables are intact and the next run tries again), and anything else when it needs attention: 1 for an error it reports, 2 when the command could not start. Point the scheduler's failure alert at every exit code other than 0 and 3.

## Data licence

The nflverse-data files are published under CC BY 4.0, so anything published from this lake must credit nflverse. Two datasets come from FTN under different terms: `ftn_charting`, and `pbp_participation` from the 2023 season on, are CC BY-SA 4.0 and must be credited to "FTN Data via nflverse". Checked on 21 Nov 2026 against the licence file in `nflverse/nflverse-data` and the nflreadr documentation for the two FTN datasets.

`expected_fantasy_points_week` comes from `ffverse/ffopportunity`, whose repository is licensed GPL-3.0; it states no separate licence for its data files. Credit ffverse's ffopportunity when publishing anything built on it. Checked on 25 Nov 2026 against the repository's licence as GitHub reports it.
