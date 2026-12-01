# nfl_data: rules for coding agents

A local lake of nflverse files. `README.md` is the manual (commands, guarantees, where data lives) and lists the rebuild steps; read it before changing anything. Claude Code reads this file through `CLAUDE.md`, and Antigravity (Gemini) loads it directly.

## Before you change anything

- Two agents work on this repo. Run `git status -sb` first. If the tree holds changes you did not make, or the branch is not the one you expect, stop and tell the user. Do not switch branches, stash or reset in a checkout that holds another agent's work.
- Each agent works only in its own folder:
  - Gemini works in the worktree `nfl_data-gemini`, next to the main checkout.
  - Claude sessions work in the worktrees the app makes under `.claude/worktrees/`.
  - The main checkout `nfl_data` stays on `master` and is where merges happen. Do not edit files there directly; merge finished, verified worktree branches into `master` there.
  - A worktree needs its own `uv sync`. Its `data/` is empty, so set `NFL_LAKE_ROOT` to the main checkout's `data` folder to read the real lake.
- All folders share one git history, so a commit made in one is visible at once in the others. Your folder's files do not change when `master` does.
- `master` is checked out in the main checkout, so `git switch master` fails in a worktree. Do not work around that by moving to another folder.
- Start each task on a new branch from the latest `master`: `git switch -c gemini/<task> master` (or `claude/<task>`). To continue a task after `master` moved, run `git merge master` first.
- Code older than the code that wrote a state file can misread it. On a lake that newer code built, older code takes each layer whose code differs from its own as built by other code, and its `sync` rebuilds that layer with the older rules: the core when `catalog/draftkings.yml` or a module other than `features.py` differs, the features when any module or `catalog/draftkings.yml` does (code without the feature tables rebuilds only the core). A `core_state.json` or `features_state.json` with a key the older code does not know is damage to it, which its `sync` rebuilds or stops on. A snapshot's `snapshot.json` with such a key makes older code's `snapshot list`, `snapshot verify` and `verify --snapshot` exit 1; `sync` reads no snapshot. Merge `master` before you run `nfl_lake` against the real lake.
- When asked to review recent commits, review `master` (`git log master`) or the branch the user names, not your own folder's branch.
- The commit hook refuses direct commits on `master`. No PRs: once a worktree branch passes formatting, lint, and tests (and real-lake checks when data or build code changed), merge it directly into `master` in the main checkout without waiting for approval, and clean up the merged branch once it is no longer checked out. Pushing to a remote still needs the user's go-ahead.
- Commit your own work before you stop or hand off. The body says what changed and why, then a `Checked:` line names what you ran. End with a `Co-Authored-By:` trailer that names you and your model, so a reader can tell which agent wrote what.
- To commit another agent's uncommitted work, commit it unchanged first and say whose it is, then put your changes in a second commit.

## Commands

- `uv sync`, then `uv run pytest`. A test that opens a network connection fails. The tests run in several processes at once (pytest-xdist, set in `pyproject.toml`); add `-n 0` to run them in one, which `--pdb` needs.
- `git config core.hooksPath .githooks`, once per clone; worktrees share it. Before each commit the hook runs `ruff format --check`, `ruff check` and the tests. It stops a commit made on `master`, or one made while files on disk differ from what is staged. `uv run ruff format` lays the code out.
- `uv run python -m nfl_lake update --dry-run` shows what a run would fetch and rebuild, and writes nothing.
- `uv run python -m nfl_lake build-core --dry-run` builds and checks the core tables from the real clean layer and prints what would change against the published ones. It is safe for a reviewer: it publishes nothing, takes the lake lock while it runs, and builds in `data/_staging/`, which it empties before and after.
- `uv run python -m nfl_lake status` says whether the published core was built from the current clean files, the current core code (every `nfl_lake` module but `features.py` and `projections.py`) and the current DraftKings rules (`catalog/draftkings.yml`).

## Windows and sandboxes

- The shell is PowerShell. Windows PowerShell 5.1 has no `&&`, so run commands one at a time.
- Quoting breaks in `python -c`. Put multi-line Python or SQL in a script file, and write a commit message to a file for `git commit -F <file>`.
- A script outside the repo imports `nfl_lake` only with `PYTHONPATH` set to the repo root, because the project is not an installed package.
- In the Antigravity sandbox `uv run` may fail on the uv cache ("Access is denied" on `uv\.lock`). Use the same environment directly: `.venv\Scripts\python.exe -m pytest`, `-m nfl_lake`, `-m ruff`. Git writes and network access need the sandbox bypass. When `uv.lock` changes (a merge, or a new branch from `master`), run `uv sync` with the bypass: pytest in a `.venv` without pytest-xdist stops with "unrecognized arguments: -n".
- A DuckDB 2 relation (`connection.sql(...)`) has `fetchall()` but no `fetchone()`. `connection.execute(sql).fetchone()` leaves its result unfinished, and the next relation run on that connection raises `ResourceInUseException`; take one row with `connection.execute(sql).fetchall()[0]`. `pyarrow` is not installed; read Parquet with polars or DuckDB.

## Rules

- Keep the repo small. Add a file, dependency, option or helper only when something needs it now, and delete what nothing uses.
- Names say what a thing is: no abbreviations a reader has to guess. Words invented in a chat ("Strategy 1", "Option A", "Tier 2", "Stage 4", "checkbook") do not go in code or docs, because the reader has not seen the chat. Name what the thing does. `tests/test_rules_for_docs.py` fails on these words and on local file paths.
- Keep comments to external upstream or library quirks that the code cannot show (prefer pointing to `docs/DATA_VERIFICATION.md`), public docstrings, and rule-specific suppressions that guard real correctness. Do not use a comment to explain confusing internal code or warn "do not remove": refactor the code or encode the rule in `nfl_lake/checks.py`, `nfl_lake/features.py` or `tests/`, and run the `no-comments` skill on your branch diff before committing or handing off.
- Measure before you claim. A statement about upstream or GitHub behaviour, about atomicity, or about a speed-up goes in only with a measurement on real files. Label an inference as one.
- Leave out numbers that go stale by themselves, such as test counts, run times and download sizes. A measured number about the data says what it was measured on.
- Tests assert outcomes: files on disk, which files were fetched or rebuilt, counts, exit codes. `tests/test_rules_for_tests.py` fails a test that pins message wording, reads log lines, patches or mocks anything, or reaches for a private name, and says what to do instead. When you correct a test for a new reason, add the reason there.
- Add a test for a promise to a user or a scheduler, or for a bug that happened. Do not add one per guard, per surviving mutation, or for an input nothing produces.
- A test that needs a collaborator to misbehave passes one in: `GitHubReleasesSource` takes the function that performs its HTTP requests, and `tests/test_source_github.py` passes one that answers from memory.
- Test a promise through the command or function a user calls. For a part that only computes (key rules, option parsing, file matching), write a Hypothesis property in `tests/test_properties.py`.
- A new column or a new source of rows gets a check on what its values mean on the real lake, not only that they are filled in. The worst bugs so far passed every fill, key and diff check: Super Bowl players listed under the other team, and early injury times in Pacific time labelled UTC. Checks that caught them: teams agree within a game, report times fall in the afternoon.
- A core table's check goes in `nfl_lake/checks.py`, a feature table's in `nfl_lake/features.py`, and a projection table's in `nfl_lake/projections.py`, as does any other code that only those builds run, apart from shared helpers kept in `draftkings.py` and `store.py` (`dst_touchdowns_sql`, `hash_features_code`, `hash_projections_code`, `recovery_restores_recorded_features`, `recovery_restores_recorded_projections`). The code fingerprint a core build records leaves `features.py` and `projections.py` out, and the code fingerprint a feature build records leaves `projections.py` out, so editing `projections.py` leaves both `core` and `features` current; an edit to any other module of `nfl_lake/` or to `catalog/draftkings.yml` makes `status` say core was built by other code and `sync` rebuild it.
- Read an input column by name and let a missing one fail the build. Do not put NULL, zero or a fallback list in place of a column or file that is missing: the build would publish an empty column, and the tests would still pass. A season a source does not cover is not a missing column: core keeps one schema and leaves that source's columns empty there.
- The feature table builders read core only through the `core.<table>` views that `_register_core_views` makes for the tables in `_CORE_TABLES_READ`. To read another core table, add it to that tuple; do not read a core file by path in a builder. Code that reads core files by path, as the copy of the core that `features_known_before_kickoff` rebuilds from does, reads only the tables in that tuple. The tuple is also what `features_state.json` records in `core_inputs`, so a core table read outside it goes unrecorded, and when it changes, `status`, `sync` and `snapshot create` still treat the features as current.
- Check a change to ingest on real files: point `NFL_LAKE_ROOT` at a scratch folder and run `update --datasets injuries --seasons 2026`. Check a change to the core tables with `build-core --dry-run` and read its change report. A row or column that changed without a reason you can name is a bug.
- Use the newest Python and package versions; hold one back only for a reason you have tested.
- When behaviour changes, update `README.md`, the header of `catalog/datasets.yml` and `docs/SOURCE_INVENTORY.md` in the same commit.
- Never commit data. `data/` and `*.parquet` are git-ignored.
- When you explain something to the user, use plain words and say what a technical term means the first time you use it.

## Already decided

Do not raise these again in a review:

- Python `>=3.15` and the newest package majors are on purpose. Typer, structlog, python-dotenv and pyarrow were removed on purpose.
- `data/clean/` keeps each upstream file as published, so columns that differ across seasons are expected there; `data/core/` is where they are unified.
- The lake is local and single-user: manifests and `core_state.json` are trusted, not checked for paths outside `data/`.
- `tests/test_rules_for_tests.py` is a blunt check on purpose; change it when it actually misfires.
- No tests for inputs nothing produces (Unicode digits, `+2024` as a season).
- The data licence is documented in `README.md`, and it matters only if the data is redistributed.
- For when a later step needs them: reader-safe publishing on Windows, HTTP 429 handling, `--if-stale`, and run records for `build-core`.
- A played game's `home_qb_id` and `away_qb_id` are its starters from play-by-play (`README.md` gives the rule), not the schedule's listing: the listing misses the quarterback on the field for the first snap more often, and participation, which shows him, covers only some seasons (`core_starting_qb_took_the_first_snap` checks those).
- Fantasy points over expected are ffopportunity's own points less its expected points (`player_game.total_fantasy_points_over_expected`), not `fantasy_points_ppr` less them, which would mix in nflverse's scoring of return touchdowns and fumbles lost on sacks.
- A game not yet played gets feature rows only once both teams' weekly rosters for its week are published: rows for games further out would only repeat the latest values, with no roster to take candidates from.
- A week whose rosters never arrive looks like the usual wait for them until its first game is played, and from then on three error checks refuse every build: telling the two apart would need the time the roster file was fetched, which the feature build does not read.
- A player elevated from the practice squad or back from reserve is a candidate for a game not yet played once the weekly roster, as upstream last refreshed it, lists him `ACT` or `INA`, as a played game's game-day roster does: build again near kickoff rather than admit `DEV` or `RES` players.
- Only in 2016 is a depth-chart player with a roster status other than `ACT` or `INA` still a candidate (unless ruled `Out`), as the 2016 rosters list some players who played as `RES`, `SUS` or `DEV`; his `on_active_roster` still follows the roster status.
- A weekly roster that lists `64` or more players `ACT` or `INA` was pulled before the cut to 53, so its team-week takes candidates from the depth chart only; the rule is a size, not a named week, so it also catches a later roster pulled early.
- `is_listed_starter` marks at most a fixed lineup from the chart (the first quarterback, running back and tight end and first three receivers by `position_order_rank`), ruled-out players included: depth rank 1 names different numbers of players on weekly charts and snapshots, and whether a starter plays is the injury report's to say.
- A player's windows hold his offensive games (an offensive snap, pass attempt, sack, carry or target), not every `player_game` row: a game on special teams only would add zeros to his usage, and `prior_candidate_played_offense_rate_l8` says how often he played offense.
- Every feature column is named as `catalog/vocabulary.yml` asks (`opponent_`, `realized_` for an outcome, `projected_` / `is_projected_` for a pre-kickoff quarterback projection, and `expected_total_touchdown_l8` matching core's singular spelling), with zero `features.*` entries in `known_baseline`, and `python -m nfl_lake.vocabulary` fails on any column that drifts. The other short forms `docs/SOURCE_INVENTORY.md` defines under Feature tables (`off_`, `def_`, `qb`, `dst`, `epa`, `ngs_`, `pfr_`, the window suffixes) pass the contract and stay; core's pass-through columns keep upstream's names.
- `roof_type` maps the game's own `core.game.roof` to `dome`, `outdoors` or `retractable` (`open`, `closed` or empty), since the schedule tells open from closed only once the game is played; `features_one_roof_type_per_venue`, not a list of retractable stadiums, keeps each venue to one type.
- A played game keeps the `roof_type` and `surface` that `core.game` gives it after the game, also where they differ from the ones it gave before kickoff, which `features_known_before_kickoff` does not see: the 2025 games abroad that the schedule files under the home team's stadium, home games listed with no surface that take a later game's, and `2020_04_NE_KC`, whose listed surface differs from that of the stadium's earlier home game that season (`README.md`, Known before kickoff).
- `team_game_features` has no pressure rates until participation, where `play.was_pressure` comes from, has a file for the season in progress: a model trained on earlier seasons would have none for the games it predicts. `pfr_passing_pressure_rate_l8` has its own weekly source and stays.
- Columns that other columns of the same row determine, such as `weighted_opportunity_rating`, `def_takeaways_per_game` and `rest_days_advantage`, stay on purpose: a feature column goes only when it is identical to another or means nothing.
- `is_neutral_site`, `opponent_def_same_position_targets_allowed_per_game_l8` and `opponent_def_rb_rushing_yards_allowed_per_game_l8` have no check of what their values mean on the real lake, only league tests (`test_a_game_at_a_neutral_site_is_a_home_game_for_neither_team` and `test_each_opponent_column_of_a_player_row_holds_one_unit`): each comes straight from another column, `core.game.location` or a column of the opponent's row of `team_game_features`, so a check would only compute it again.
- `features_next_games_filled_like_past_games` judges nothing when fewer than 18 teams have a next game, as in every postseason build, since one game's own empty values then move a share past its margin; its share rule leaves out the five betting lines, which the schedule can take off a game after listing them, and a rule of their own fails a build when no next game of a table lists a `favored_by` or a `total_line`; and it holds `depth_source_kind` to half its earlier share at each `classic_position`, with no standard-error allowance, as rosters that take on players the charts do not list lower that share with no source missing but leave it far above that floor, while a chart that loses a position's listings falls below it (`README.md` gives the shares).
- `features_known_before_kickoff` empties, in its copy of the core, the betting lines of every game after the week it rebuilds, though the schedule lists lines about a week ahead: a feature may read only its own game's and earlier weeks' lines, so one that reads a later game's fails the check.
- A DuckDB upgrade leaves the feature tables current for `status` and `sync`, which compare the `nfl_lake` code and the DraftKings rules but not the DuckDB version: an upgrade is a `uv.lock` change made on purpose, and a build by another DuckDB version is not held to the published tables bit for bit (`README.md`, Feature tables).
- `test_draftkings_checks_fail_loudly_on_corrupt_player_game` stays, though no command hands the core checks an unreadable `player_game` (`verify` stops at its row count first): it fails if a fallback column list comes back in place of reading the file.
- `def_interceptions_per_game_l8` stays out of the band of `features_per_game_league_means_near_their_median`: its margin rests on lake states cut during a season, which no build or test shows, so hold it again only after measuring those states again (Section 3.4 of `docs/DATA_VERIFICATION.md`).

## Reviewing

- Review the diff between the branch and the commit it started from. List problems older than the diff separately.
- Check each finding against the rules and the list above before you report it.
- Give each finding a command or query that shows it, with its output, and the fix you would make. When the fix touches data, try it on the real lake.
- Say whether wrong data is published or only what the current code would publish, and mark inferences. Critical means wrong data that is published, or that the next `update` or `build-core` would publish.
- After the fixes are in, check the change on real data before you start another round of review.

## Layout

- `nfl_lake/`:
  - `cli.py`: the commands.
  - `ingest.py`: update, verify, status.
  - `core.py`: builds and verifies the core tables, with the build, publish and verify steps the feature and projection layers reuse.
  - `features.py`: builds, checks and verifies the point-in-time DraftKings Classic feature and target tables.
  - `projections.py`: builds, checks and verifies the strictly point-in-time walk-forward DraftKings Classic projection tables.
  - `checks.py`: the DuckDB check runner and the clean-layer and core checks.
  - `changes.py`: what a core, feature, or projection build changes against the published tables.
  - `sql.py`: shared DuckDB SQL helpers and constants, the UTC connection and the table writer, used by `core`, `features`, `projections`, `checks`, `changes` and `query`.
  - `query.py`: read-only UTC DuckDB view catalog (`core`, `features`, `projections`, `clean`, `set_aside`), `query`, and `profile`.
  - `draftkings.py`: DraftKings scoring weights loader and DuckDB SQL expressions read from `catalog/draftkings.yml`.
  - `contract.py`: key rules.
  - `source.py`: the GitHub and local-folder sources.
  - `store.py`: paths, manifests, and consumer snapshots.
  - `catalog.py`: the catalog model.
  - `vocabulary.py`: domain vocabulary contract loader, DuckDB schema auditor, and Python model auditor read from `catalog/vocabulary.yml`.
- `catalog/datasets.yml`: one contract per dataset. `catalog/draftkings.yml`: DraftKings Classic scoring read by `nfl_lake/draftkings.py`. `catalog/vocabulary.yml`: domain vocabulary contract read by `nfl_lake/vocabulary.py`.
- `docs/SOURCE_INVENTORY.md`: what each nflverse file holds, the core tables, and every column of the two feature tables and two projection tables, with the windows they are published over and what they hold.
- `docs/DATA_VERIFICATION.md`: the measured numbers behind the clean-layer, core, feature and projection checks, team-code and join maps, DraftKings scoring differences, and pinned real games.
- `.githooks/pre-commit`: the checks a commit must pass.
- `.agents/skills/no-comments/SKILL.md` (and `.claude/skills/no-comments/SKILL.md`): audits branch-diff comments and suppressions with a fresh read-only subagent.
