# nfl_data: rules for coding agents

An NFL-only Bronze / Silver / Gold Medallion data lake (`nflverse`, archived Stat API DFS/odds captures, and NFL market streams: Bovada and Polymarket are active; read-only Silver Kalshi quote parsing is kept for historical captures). `README.md` is the manual; read it before changing anything. Claude Code reads this file through `CLAUDE.md`, and Antigravity (Gemini) loads it directly.

## Before you change anything

- Two agents work on this repo. Run `git status -sb` first. If the tree holds changes you did not make, or the branch is not the one you expect, stop and tell the user. Do not switch branches, stash, or reset in a checkout that holds another agent's work.
- Agents work in ephemeral on-demand worktrees outside the repo root (e.g., `$env:TEMP\nfl_data-worktrees\<task>`):
  - Create a worktree branched off the latest `master` (`gemini/<task>` or `claude/<task>`), never editing or committing directly in `nfl_data`, and never placing worktrees inside the repo tree where bundlers or search tools scan duplicate files.
  - `nfl_data` stays on clean `master` and takes merges only (the commit hook blocks direct commits on `master`). The unattended Windows Task Scheduler jobs run from a second permanent checkout on the `release` branch, kept outside the workspace folder (`README.md`, Scheduling).
  - Run `uv sync` inside the worktree when dependencies are needed (and only run `uv sync` in `nfl_data` after merging if `pyproject.toml` or `uv.lock` changed). A worktree's `data/` is empty, so set `NFL_LAKE_ROOT` to `nfl_data`'s `data` folder when reading the live lake.
- Only the `release` checkout writes the live lake, and the code refuses any other: `_writer.json` at the lake root names that checkout, and from elsewhere every command that takes a lock (`sync`, `bronze ingest`, `bronze capture`, `bronze compact`, `bronze backfill`, a `silver build` or `gold build` even with `--dry-run`, `markets refresh`, `snapshot create`) and `unlock` exits 1 before changing anything. `master` can be ahead of `release`, and older code reads a state file written by newer code as damaged. Copy the folders you need from the live `data/` into a scratch folder, without `_writer.json`, and set `NFL_LAKE_ROOT` to that.
- All worktrees share one git history; your folder's files do not change when `master` does. Start each task on `gemini/<task>` or `claude/<task>` from the latest `master`, and run `git merge master` before continuing if `master` moved.
- No PRs: once a worktree branch passes formatting, lint, full `pytest`, vocabulary checks, and scratch-lake checks (when data or build code changed), merge directly into `master` in the main checkout without waiting for approval, delete the merged branch, and remove the ephemeral worktree (`git worktree remove`). A merge is not live: the scheduled jobs and the live lake change only when `scripts/promote_release.ps1` passes its checks and moves `release` to `master`. Never commit in, reset, or check out another branch in the `release` checkout. Coordinate any `silver/{nfl,dfs,markets}`, `gold/{features,projections,market_signals}`, or `catalog/draftkings*` changes with `dfs_engine`. Pushing to a remote still needs the user's go-ahead.
- Commit your own work before stopping or handing off, with a `Checked:` line naming what you ran and a `Co-Authored-By:` trailer naming the agent and model. Commit another agent's uncommitted work unchanged in a separate commit first if needed.

## Medallion layout & architecture

- **Disk layout under `NFL_LAKE_ROOT` (default `data/`):**
  - `bronze/nflverse/{raw,clean,set_aside}/`: nflverse batch files (`bronze_nflverse.*`, `bronze_nflverse_set_aside.*`).
  - `bronze/stat_api/`: offline Stat API DFS, game line, weather, and player prop captures read by `silver build dfs`.
  - `bronze/markets/_spool/capture.sqlite` and `bronze/markets/{observations,cycles,backfill,dlq,drift}/source=<src>/dt=<YYYY-MM-DD>/hr=<HH>/` (plus `bundles/source=<src>/dt=<YYYY-MM-DD>/`): market stream SQLite WAL spool with inline `known_blobs.payload_zstd`, daily solid Zstd LDM payload bundles, and compacted Hive-partitioned Zstd Parquet (`bronze_markets.*`).
  - `silver/nfl/` (`silver.*`), `silver/markets/` (`silver.market_quote`, `market_quote/quote_<YYYY-MM-DD>.parquet` partitioned by UTC date), and `silver/dfs/` (`silver.dfs_*`, 11 normalized DFS/odds/weather tables).
  - `gold/features/` (`gold.team_game_features`, `gold.player_game_features`), `gold/projections/` (`gold.team_game_projections`, `gold.player_game_projections`), and `gold/market_signals/` (`gold.market_slate_signals`).
  - `manifest/`, `snapshots/<id>/` (`medallion_lean` copies `silver/`, `gold/`, and an explicit manifest allowlist while pinning Bronze checksums and market watermarks in `snapshot.json`), `_cache/sha256_cache.sqlite` (size/mtime-keyed SHA-256 digest cache), `_locks/<resource>.lock`, `_staging/<run_id>/`, `_{silver_nfl,silver_markets,silver_dfs,gold_features,gold_projections,gold_market_signals}_backup/`, `_logs/`, and `_quarantine/`.
- **Package layout (`nfl_lake/`):**
  - `cli.py`, `__init__.py`, `__main__.py`: unified `python -m nfl_lake` entry point.
  - `platform/{store,layer,sql,changes,clock,entities,draftkings,vocabulary,query}.py`: lake paths, per-resource locks, `_cache/sha256_cache.sqlite`, `publish_layer` atomic layer swaps, unified derived-layer verification/rebuild lifecycle (`LayerSpec`), explicit per-layer code hashes, snapshots, UTC DuckDB helpers and `ExecutionBudget`, `DecisionClock` point-in-time cutoffs/predicates, canonical NFL team/player/game resolution, DraftKings rules and DuckDB macro compilation, domain vocabulary audit, and read-only query views.
  - `bronze/batch/{catalog,contract,source,ingest}.py`: GitHub/local batch ingest and clean contracts.
  - `bronze/streams/{config,transport,drift,spool,compact,cadence,runner,websocket}.py` and `bronze/streams/sources/{base,bovada,polymarket}.py`: pluggable NFL market stream polling, WebSocket coalescing, SQLite WAL spool, hourly compaction, and kickoff-aware cadence.
  - `silver/nfl/{core,checks}.py`, `silver/markets/{parsers,checks,builder}.py`, and `silver/dfs/{builder,checks,lineups,state}.py`: Silver NFL, Silver Market, and Silver DFS builders and DuckDB/Polars validation checks.
  - `gold/features/builder.py`, `gold/projections/{builder,comparison}.py`, and `gold/market_signals/builder.py`: Gold feature, walk-forward projection (plus vendor comparison), and pre-kickoff market signal builders and checks.
  - `catalog/{datasets,draftkings,streams,watchlist,vocabulary}.yml`, `catalog/draftkings_macros.sql`, `scripts/{_job_common,check_job_heartbeat,install_tasks,promote_release,run_scheduled_job,uninstall_tasks}.ps1`, `docs/{SOURCE_INVENTORY,DATA_VERIFICATION}.md`.
- **Per-resource locks & concurrency safety (`nfl_lake/platform/store.py`):**
  - Resources: `nflverse` (`bronze ingest`), `bovada` / `polymarket` (`bronze capture`, `bronze backfill`), `compact` (`bronze compact`), `silver_nfl` (`silver build nfl`), `silver_markets` (`silver build markets`), `silver_dfs` (`silver build dfs`), `gold_features` (`gold build features`), `gold_projections` (`gold build projections`), `gold_market_signals` (`gold build market-signals`), and `snapshot` (`snapshot create`).
  - Commands must delete only their own `_staging/<run_id>/` subdir, never `staging_dir` globally.
  - Each layer publishes and recovers only its own `_*_backup/` directory under its own lock via `publish_layer`; `bronze ingest` and `snapshot create` never mutate another layer's directory, and `snapshot create` refuses if any ingest/build lock is held or any `_*_backup/` exists.
- **Explicit per-layer code hashing (`nfl_lake/platform/store.py`, `nfl_lake/silver/dfs/state.py`):**
  - `hash_silver_nfl_code` hashes `silver/nfl/*.py`, `platform/{sql,store,changes,clock,entities,draftkings}.py`, `catalog/draftkings.yml`, and `catalog/draftkings_macros.sql`.
  - `hash_features_code` hashes the Silver NFL `.py` files (`silver/nfl/*.py`, `platform/{sql,store,changes,clock,entities,draftkings}.py`), `catalog/draftkings_macros.sql`, and `gold/features/*.py` (`catalog/draftkings.yml` is tracked separately in `FeaturesState.draftkings_sha256`).
  - `hash_projections_code` hashes the Features code paths plus `gold/projections/*.py` (`catalog/draftkings.yml` is tracked separately in `ProjectionsState.draftkings_sha256`).
  - `hash_silver_markets_code` hashes `silver/markets/*.py` and `platform/{sql,store,changes,clock,entities}.py`.
  - `hash_gold_market_signals_code` hashes `silver/markets/*.py`, `gold/market_signals/*.py`, and `platform/{sql,store,changes,clock,entities}.py`.
  - `hash_silver_dfs_code` (`nfl_lake/silver/dfs/state.py`) hashes `silver/dfs/*.py` and `platform/{sql,store,changes,clock,entities}.py`.
  - Edits under `bronze/streams/`, `bronze/batch/`, `cli.py`, `platform/{query,vocabulary}.py`, or `catalog/{streams,watchlist,datasets,vocabulary}.yml` leave `silver/nfl`, `silver/markets`, `silver/dfs`, `gold/features`, `gold/projections`, and `gold/market_signals` code hashes unchanged.

## Commands

- `uv sync`, then `git config core.hooksPath .githooks` once per clone. The pre-commit hook runs `uv run ruff format --check`, `uv run ruff check`, and `uv run pytest -m "not slow" -q`.
- Run the full suite before merging: `uv run pytest` (add `-n 0` for single-process `--pdb`), plus `uv run python -m nfl_lake.platform.vocabulary --code`. Every test runs offline.
- Unified CLI (`uv run python -m nfl_lake ...`): `bronze ingest --dry-run`, `bronze capture --job {catalog,snapshot}`, `bronze compact`, `bronze backfill`, `silver build nfl --dry-run`, `silver build markets --dry-run`, `silver build dfs --dry-run`, `gold build features --dry-run`, `gold build projections --dry-run`, `gold build market-signals --dry-run`, `gold compare-vendor`, `markets refresh [--sources bovada]`, `sync --dry-run`, `status`, `verify`, `query`, `snapshot`, `unlock [--resource <name> | --all]`.

## Windows and sandboxes

- The shell is Windows PowerShell 5.1 (no `&&`). Put multi-line Python or SQL in a script file, and pass commit messages via `git commit -F <file>`.
- In the Antigravity sandbox, `uv run` may fail on the uv cache lock; invoke `.venv\Scripts\python.exe -m ...` directly, and bypass the sandbox for `uv sync` when `uv.lock` changes.
- A DuckDB 2 relation (`connection.sql(...)`) has `fetchall()` but no `fetchone()`. Avoid `connection.execute(sql).fetchone()`, which leaves an unfinished result; use `connection.execute(sql).fetchall()[0]`. `pyarrow` is not installed; read Parquet with polars or DuckDB. Use `replace_with_retry` for atomic Windows renames.

## Rules

- Keep the repo small. Add a file, dependency, option, or helper only when something needs it now, and delete what nothing uses. Keep new dependencies out (use Python 3.15 stdlib + existing dependencies).
- Names say what a thing is: no chat-invented labels (`"Strategy 1"`, `"Option A"`, `"Tier 2"`, `"Stage 4"`, `"checkbook"`), no local machine paths (`tests/test_rules_for_docs.py`), and no `forbidden_abbreviations` from `catalog/vocabulary.yml` on Pydantic/dataclass/TypedDict/NamedTuple fields (`nfl_lake/platform/vocabulary.py`).
- Keep comments to external upstream, DraftKings, market-API, or library quirks that code cannot show (prefer pointing to `docs/DATA_VERIFICATION.md`), public docstrings, and justified rule-specific suppressions. Run the `no-comments` skill on your branch diff before committing or handing off.
- Measure before claiming, leave out stale numbers (test counts, run times, download sizes), and explain results in plain words (defining technical terms on first use).
- Tests assert real outcomes (files on disk, counts, exit codes), never wording, logs, mocks, `monkeypatch`, or private names (`tests/test_rules_for_tests.py`). Pass collaborators in (`open_url`, `clock`, `utc_clock`, `sleep_fn`) and put pure-compute properties in `tests/test_properties.py`.
- Any commit that deletes a test must name the test and explain why in the commit message.
- Keep Silver NFL checks in `nfl_lake/silver/nfl/checks.py`, Silver Market checks in `nfl_lake/silver/markets/checks.py`, Silver DFS checks in `nfl_lake/silver/dfs/checks.py`, Gold feature checks in `nfl_lake/gold/features/builder.py`, and Gold projection checks in `nfl_lake/gold/projections/builder.py`. Fail loudly on missing input columns.
- `gold/features/builder.py` reads Silver NFL tables only through `_CORE_TABLES_READ` (which creates internal `core.*` views over `silver/nfl/` and records `core_inputs` in `features_state.json`); add any new Silver table read there to `_CORE_TABLES_READ`.
- Check ingest changes on real files (`NFL_LAKE_ROOT` scratch + `bronze ingest --datasets injuries --seasons 2026`), Silver changes with `silver build nfl --dry-run`, and update `README.md`, `catalog/datasets.yml` header, and `docs/SOURCE_INVENTORY.md` when behavior changes. Never commit `data/` or `*.parquet`.

## Already decided

Do not raise these again in a review (historical single-check and column justifications live in `docs/DATA_VERIFICATION.md`):

- Python `>=3.15`, `websockets>=14,<16` (for Bronze Polymarket CLOB WebSocket streaming), and newest package majors are intentional; `typer`, `structlog`, `python-dotenv`, `pyarrow`, `requests`, `httpx`, `tenacity`, and `zstandard` are omitted on purpose.
- `bronze/nflverse/clean/` keeps each upstream file as published; `silver/nfl/` unifies schemas across seasons.
- The lake is local and single-user: manifests and state files are trusted, not path-sanitized outside `NFL_LAKE_ROOT`.
- `tests/test_rules_for_tests.py` is intentionally blunt; no tests for inputs nothing produces (e.g., Unicode digits).
- Data licences are documented in `README.md` and apply only on redistribution.
- A DuckDB upgrade leaves `gold/features/` current for `status` and `sync` (tracked code/rules hashes exclude DuckDB version; `README.md`, Feature tables).

## Reviewing

- Review the diff against the commit the branch started from; list pre-existing issues separately and check against the rules and `Already decided` above before reporting.
- Give each finding a reproducing command or query with output and fix, test data fixes on the real lake, distinguish published vs unbuilt issues, and mark inferences.
