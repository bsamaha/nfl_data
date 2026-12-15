# Local NFL Medallion Data Lake

An NFL-only Bronze / Silver / Gold Medallion data lake: batch public nflverse and ffverse files (`bronze/nflverse`), offline Stat API DFS/odds/weather captures (`bronze/stat_api`), pluggable live polling streams for NFL prediction and betting markets (`bronze/markets`), normalized Silver NFL, Silver Market, and Silver DFS tables (`silver/nfl`, `silver/markets`, `silver/dfs`), point-in-time Gold feature and target tables (`gold/features`), walk-forward pre-kickoff Gold projection tables (`gold/projections`), and pre-kickoff Gold market consensus and steam signals (`gold/market_signals`), queried with DuckDB or polars.

## Medallion architecture

- **Bronze (`data/bronze/`):**
  - `data/bronze/nflverse/{raw,clean,set_aside}/`: checked copies of upstream `nflverse` and `ffopportunity` Parquet files (`bronze_nflverse.*` and `bronze_nflverse_set_aside.*` in DuckDB), ingested via `python -m nfl_lake bronze ingest` against `catalog/datasets.yml`.
  - `data/bronze/intake/{injury_trajectory,gameday_inactives}/`: immutable timestamped Parquet snapshots of Wed–Fri `nflverse` injury/practice trajectories and Sunday `T-90m` public ESPN active/inactive statuses captured via `python -m nfl_lake bronze intake {injuries,inactives}`.
  - `data/bronze/weather/`: timestamped pre-lock NOAA NWS hourly stadium forecast JSON snapshots (`<TEAM>_<YYYYMMDDTHHMMSSZ>.json`) captured via `python -m nfl_lake bronze intake weather`.
  - `data/bronze/stat_api/`: archived Stat API DFS, game line, weather, and player prop captures consumed offline by `python -m nfl_lake silver build dfs`.
  - `data/bronze/markets/`: pluggable polling-stream landing zone for NFL markets (**Bovada** prematch NFL coupon and **Polymarket** NFL Gamma events, CLOB order books, and live CLOB WebSocket stream are active; **Kalshi** `KXNFL*` is paused in `catalog/streams.yml`, and what it captured is kept) configured in `catalog/streams.yml` and `catalog/watchlist.yml`. Polls land in a SQLite WAL spool (`_spool/capture.sqlite`) + content-addressed Zstd payload blobs (`_spool/blobs/`) and compact atomically per closed UTC hour into Hive-partitioned Zstd Parquet tables (`bronze_markets.{observations,blobs,cycles,backfill,dlq,drift}`).
- **Silver (`data/silver/`):**
  - `data/silver/nfl/`: joined, normalized NFL tables (`game`, `team_game`, `player`, `player_game`, `play/play_<season>.parquet`, `player_week_availability`, `depth_chart_snapshot`, `depth_chart_week`, `game_depth_chart`) built via `silver build nfl` behind publish-time checks (`docs/DATA_VERIFICATION.md`, exposed as `silver.*`).
  - `data/silver/markets/`: deterministic offline normalized market tables (`market_event.parquet`, `market_settlement.parquet`, and UTC-date partitioned `market_quote/quote_<YYYY-MM-DD>.parquet` with partition-local SCD-2 compaction via `last_seen_at_utc` and `observation_count`, plus `market_orderbook/orderbook_<YYYY-MM-DD>.parquet`) built via `silver build markets` from `bronze/markets` and `silver/nfl` (`silver.market_*`).
  - `data/silver/dfs/`: deterministic offline normalized DFS, vendor projection, pregame roster, consensus prop, game line, weather, and 2026 fill/rake tables (`13` `silver.dfs_*` tables documented in `nfl_lake/silver/dfs/README.md`) built via `silver build dfs` from `bronze/stat_api` and `silver/nfl`.
- **Gold (`data/gold/`):**
  - `data/gold/features/`: point-in-time DraftKings Classic feature and target tables (`team_game_features`, `player_game_features`) built via `gold build features` (`gold.*`).
  - `data/gold/projections/`: strictly point-in-time walk-forward DraftKings Classic projection tables (`team_game_projections`, `player_game_projections`) built via `gold build projections` (`gold.*`).
  - `data/gold/market_signals/`: strictly pre-kickoff cross-source consensus and opening-to-latest line steam signals (`market_slate_signals`) built via `gold build market-signals` (`gold.market_slate_signals`).

## Install and test

You need [uv](https://docs.astral.sh/uv/). Run the commands from the repo root; they are the same in PowerShell, cmd, and a Unix shell.

```
uv sync
uv run pytest
```

`uv sync` creates `.venv` from `uv.lock`, and downloads the Python version named in `.python-version` if you do not have it. No test touches the network. The tests run in several processes at once (`pytest-xdist`); `uv run pytest -n 0` runs them in one, which `--pdb` needs. `uv run pytest -m "not slow" -q` runs the fast unit and contract suite.

To change the code, turn the commit hook on once per clone:

```
git config core.hooksPath .githooks
```

Before each commit it runs `ruff format --check`, `ruff check`, and `pytest -m "not slow" -q`, and stops a commit that fails one. It also stops a commit on `master`, which takes merges only, and one made while files on disk differ from what is staged, since the checks read the files on disk. `uv run ruff format` lays the code out and `uv run ruff check` looks for mistakes. `AGENTS.md` holds the rules for coding agents.

## Unified CLI

```
uv run python -m nfl_lake <command>
```

For `bronze ingest`, the first run downloads every file in `catalog/datasets.yml`; `bronze ingest --dry-run` prints the current file count and size. Later runs compare the checksum GitHub publishes for each file with the one recorded when it was last published, and download only what changed.

| Command | What it does |
|---|---|
| `bronze ingest` | Fetch what changed upstream in `catalog/datasets.yml`, rebuild damaged files, apply clean contracts, and publish each passing dataset into `data/bronze/nflverse/` |
| `bronze ingest --dry-run` | Show what would be fetched and published, and change nothing |
| `bronze ingest --seasons 2015-2026` | Limit seasonal datasets to these seasons (`2026`, a range, or `2024,2026`) |
| `bronze ingest --datasets pbp,schedules` | Limit the run to these datasets |
| `bronze ingest --skip weekly_rosters` | Leave datasets out, e.g. to skip one that is broken upstream for a clean exit 0 |
| `bronze capture --auto` | Evaluate kickoff-aware cadence across the sources switched on in `catalog/streams.yml` (`bovada`, `polymarket`; `kalshi` is paused) and run due `catalog`, `snapshot`, and `depth` jobs into the market spool |
| `bronze capture --job {catalog,snapshot,depth}` | Run one explicit market capture job (`--sources` restricts to a subset) |
| `bronze stream [--sources ...] [--streams-catalog <path>] [--watchlist <path>] [--once] [--max-seconds N] [--dry-run]` | Run the persistent hybrid `asyncio` market collector daemon combining real-time Polymarket CLOB WebSocket streaming (`ws_market`) and tiered kickoff-aware REST polling (`--once` runs one REST pass and exits; `--max-seconds N` stops cleanly after `N` seconds; `--dry-run` previews without acquiring locks) |
| `bronze compact [--include-open-hour]` | Atomically compact closed UTC hours (or also the current open hour with `--include-open-hour`) from `capture.sqlite` and `_spool/blobs/` into Hive-partitioned Zstd Parquet under `data/bronze/markets/` |
| `bronze backfill [--sources ...]` | Run incremental historical market backfill for the sources switched on (Bovada is a clean no-op; when switched on, Kalshi candlesticks and settled markets, and Polymarket `prices-history`, `data-api/v2`, and closed events) |
| `bronze intake injuries [--season YYYY] [--week WW]` | Archive immutable Wed–Fri `nflverse` `injuries` + `weekly_rosters` trajectory snapshot into `data/bronze/intake/injury_trajectory/` |
| `bronze intake inactives [--season YYYY] [--week WW] [--event-id ID] [--include-played]` | Fetch public pre-kickoff ESPN game summaries, resolve players to `gsis_id`, and write timestamped active/inactive snapshots into `data/bronze/intake/gameday_inactives/` |
| `bronze intake weather [--season YYYY] [--week WW] [--teams T1,T2]` | Fetch pre-lock NOAA NWS hourly forecasts for outdoor NFL stadiums into `data/bronze/weather/` |
| `silver build nfl` | Build the normalized Silver NFL tables into `data/silver/nfl/`, gated by publish-time checks, and show what changed against the tables published before |
| `silver build nfl --dry-run` | Build and check the Silver NFL tables, show what would change, and publish nothing |
| `silver build markets [--dry-run]` | Normalize compacted Bronze market captures into `data/silver/markets/` (`market_event`, UTC-date partitioned SCD-2 `market_quote`, UTC-date partitioned `market_orderbook`, and `market_settlement`) with canonical NFL game/player resolution, Shin de-vigging, and settlement grading |
| `silver build dfs [--dry-run]` | Normalize offline `data/bronze/stat_api/` captures into 13 `silver.dfs_*` Parquet tables under `data/silver/dfs/` with lock-time vendor projection reconstruction and 2026 contest rake summaries |
| `gold build features` | Build the pre-kickoff Classic feature and target tables into `data/gold/features/`, gated by publish-time checks, and show what changed against the tables published before |
| `gold build features --dry-run` | Build and check the feature tables, show what would change, and publish nothing |
| `gold build projections` | Build the walk-forward pre-kickoff Classic projection tables into `data/gold/projections/`, gated by publish-time checks, and show what changed against the tables published before |
| `gold build projections --dry-run` | Build and check the projection tables, show what would change, and publish nothing |
| `gold build market-signals [--dry-run]` | Build strictly pre-kickoff (`captured_at_utc < kickoff_utc` and `last_seen_at_utc < kickoff_utc`) cross-source consensus probabilities and opening-to-latest line steam signals into `data/gold/market_signals/market_slate_signals.parquet` |
| `gold compare-vendor` | Compare published Gold projections against `silver/dfs` vendor projections or an external CSV/Parquet file (`--vendor-path`, `--slates-path`, `--all-slates`, `--final-pre-kickoff`, `--json`); `--before-inactives` scores the projection made without the game-day roster flags |
| `markets refresh [--sources bovada] [--dry-run]` | Capture a fresh snapshot, compact including the current open UTC hour, and rebuild `silver/markets` and `gold/market_signals` for pre-lock freshness |
| `sync` | Run `bronze ingest`, then `silver build nfl` when clean files changed or `data/silver/nfl/` is damaged or behind, then (once `data/gold/features/` has been built) `gold build features` when a Silver NFL table it is built from changed or `data/gold/features/` needs repair, and (once `data/gold/projections/` has been built) `gold build projections` when a feature table changed or `data/gold/projections/` needs repair. A dataset that fails does not stop the others or the downstream builds; its errors are printed at the end and the exit code is 1 |
| `sync --skip weekly_rosters` | Leave datasets out of the `bronze ingest` step |
| `sync --dry-run` | Show what `bronze ingest`, `silver build nfl`, `gold build features`, and `gold build projections` would do, and change nothing. When `bronze ingest` would publish nothing and Silver NFL would rebuild, it runs the clean-layer checks `silver build nfl` starts with, so it says when the Silver build would wait and exits as `sync` would; when `bronze ingest` would publish files, it says the Silver build may wait. It checks `gold/features` and `gold/projections` freshness and judges any layer whose backup folder holds its recorded files after an interrupted publish |
| `status` | Report what is published per nflverse clean dataset (including refresh verification timestamps), Silver (`nfl`, `markets`, `dfs`) and Gold (`features`, `projections`, `market_signals`) layer, Bronze market stream spool backlogs, circuit breakers, Cloudflare 403 cooldowns, job watermarks, scheduled job heartbeats (`_logs/job_status.json`), and live stream collector daemon health (`_logs/collector_heartbeat.json`); show whether derived layers are behind their inputs or were built by other code or DraftKings rules, whether any layer needs repair, and which checks reported failing rows |
| `verify` | Re-check every published clean file and (when built, unless `--datasets` is given) Silver (`nfl`, `markets`, `dfs`) and Gold (`features`, `projections`, `market_signals`) table against publish-time checks (`docs/DATA_VERIFICATION.md` Section 2.20), clean files and Silver NFL tables against their keys, compare checksums against state manifests, and report stale inputs or code/rule mismatches; or verify a frozen snapshot with `--snapshot <id>` (`medallion_lean` snapshots verify via recorded Bronze checksums and self-contained Silver/Gold checks; `legacy_full` snapshots also verify `bronze/nflverse/clean/`); `--deep` also re-hashes every clean, set-aside, raw snapshot, feature, and projection file |
| `migrate-storage [--dry-run] [--include-open-day]` | Convert Bronze `.csv.zst` contest lineups to Parquet, bundle `contest_standings_dk` JSONs into `contest_meta.tar.zst`, pack market LDM bundles and re-coalesce `ws_market` partitions, remove `raw/players`, and clean stale caches/snapshots (`--include-open-day` includes the current UTC market day) |
| `unlock [--resource <name> \| --all]` | Clear a specific per-resource lock (`data/_locks/<resource>.lock`) left by a killed process, or clear all locks (`--all` or bare `unlock`) |
| `query <sql>` / `query --file <path>` | Run a single read-only SQL `SELECT` query against `silver`, `gold`, `bronze_nflverse`, `bronze_nflverse_set_aside`, and `bronze_markets` views in UTC DuckDB (`--format table\|csv\|json`, `--snapshot <id>`) |
| `profile <table> [columns...]` | Report per-season row counts, non-null counts, null rates, distinct counts, and numeric min/median/max across `silver`, `gold`, `bronze_nflverse`, `bronze_nflverse_set_aside`, or `bronze_markets` (`--format table\|csv\|json`, `--snapshot <id>`) |
| `snapshot create [--name <id>] [--note <text>]` | Freeze an immutable `medallion_lean` consumer snapshot under `data/snapshots/<snapshot_id>/` copying `silver/`, `gold/`, and an explicit manifest allowlist while pinning Bronze checksums and market stream watermarks in `snapshot.json` |
| `snapshot list` | List frozen consumer snapshots sorted by creation time. A folder of `data/snapshots/` that cannot be read as a snapshot is named on stderr after the list, and the command exits 1 |
| `snapshot verify <snapshot_id>` | Verify a snapshot's `snapshot.json` manifest, file sizes, and SHA-256 checksums |

`bronze ingest`, `silver build nfl`, `sync`, and `verify` exit 1 when they find a problem, and `bronze ingest` and `verify` also when they find nothing to work on: a selection that matches no upstream file, or a lake with nothing published. `silver build nfl` and `sync` exit 3 when the Silver NFL build is only waiting: a game played today or on the two days before (UTC dates) has not reached every feed yet, `data/silver/nfl/` is as it was, and the next run tries again. While it waits, `sync` still repairs `data/gold/features/` or `data/gold/projections/` or brings them up to date before exiting 3. If `data/silver/nfl/` is damaged at that moment they exit 1 instead, because waiting does not repair it, and so does a `sync` whose Gold build fails meanwhile; the `DEFERRED` lines come first either way. `query`, `profile`, `snapshot`, `migrate-storage`, `bronze capture`, `bronze stream`, `bronze compact`, `bronze backfill`, and `bronze intake` exit 1 on errors. A command that could not start, such as one with a mistyped option, exits 2. `status` only reports: it exits 0 even when the last run failed. Pass `--catalog <path>` after `bronze ingest`, `sync`, `status`, or `verify`. `--help` on any command lists its options.

### Per-resource locks and concurrency safety

Each lake operation acquires an exclusive PID lock in `data/_locks/<resource>.lock` (with stale-PID and Windows process-creation-time detection so locks left by exited processes are cleared automatically on the next run; `unlock` clears locks manually):

- `nflverse`: `bronze ingest`
- `intake`: `bronze intake {injuries,inactives,weather}`
- `collector`: `bronze stream` (singleton daemon lock; does not block `snapshot create`)
- `bovada`, `kalshi`, `polymarket`: `bronze capture`, `bronze stream` (held only for each individual REST poll or WebSocket batch flush), and `bronze backfill` (per source, so market sources run independently and concurrently with nflverse/Silver/Gold/compaction)
- `compact`: `bronze compact`
- `silver_nfl`: `silver build nfl`
- `silver_markets`: `silver build markets`
- `silver_dfs`: `silver build dfs`
- `gold_features`: `gold build features`
- `gold_projections`: `gold build projections`
- `gold_market_signals`: `gold build market-signals`
- `snapshot`: `snapshot create`
- `migrate`: `migrate-storage` (verifies no other active locks or `_*_backup` directories exist)

Each command cleans only its own `data/_staging/<run_id>/` subdirectory, never `data/_staging/` globally. Layer publish recovery stays strictly inside each layer's own lock (`bronze ingest` never touches Silver or Gold backups, and `snapshot create` refuses to run while any ingest/build lock is active or any `_*_backup/` directory exists).

When `verify` reports a damaged clean or set-aside file, run `bronze ingest`: it rebuilds the file from its newest raw snapshot, or fetches it again where there is none. A damaged raw snapshot that is the newest of its file is moved to `data/_quarantine/` and fetched again by that `bronze ingest`. An older snapshot cannot be fetched again; delete it, and `verify --deep` passes. When `verify` reports a damaged Silver NFL file, or Silver NFL tables built from an earlier clean layer, run `silver build nfl`. When it reports Gold feature or projection tables built from earlier inputs or by other code or DraftKings rules, run `gold build features` or `gold build projections`.

### What a `bronze ingest` run guarantees

- **Reruns change no data.** A second run with no upstream change fetches nothing and rewrites no data file; it adds one line to the run log. When upstream republishes a file with the same rows, as it often does with only a new build time, the file is fetched but its clean and raw files are left as they are, and its manifest record updates `refreshed_at` so `status` shows when it was verified. A published file that no longer matches its recorded checksum is rebuilt or fetched again, and the run's summary and its line in `runs.jsonl` carry a note saying which file.
- **Corrections land.** A season file is replaced whole from the newest upstream copy. Nothing is merged row by row.
- **A failure stays in its dataset.** A dataset is published only if every one of its files downloaded intact and passed its contract; otherwise its clean layer stays as it was. The other datasets in the run still publish, the run's summary still reports the run ID and notes alongside the errors, and the run exits 1. Publishing goes file by file: a file's set-aside rows are moved or removed first, then its clean file is renamed.
- **Keys hold.** Every clean file has a unique, non-null key, as declared in the catalog. A dataset marked `drop_exact_duplicates` first loses each row that repeats another row in every column, and the run counts exact duplicates dropped and repeated keys resolved separately.
- **Files do not shrink or lose columns silently.** A file that loses more than 2% of its rows, drops a column, or changes a column's type is refused (equivalent UTC timezone spellings such as `UTC` and `Etc/UTC` do not count as a type change). `--accept-schema-change` publishes a file whose columns were dropped or retyped, once downstream code is ready for it. It does not waive the row check: to accept a real drop in rows, raise that dataset's `max_row_drop_share` in the catalog.
- **Types are kept.** Clean files have the same columns and types as the files nflverse publishes.

## Bronze market streams (`data/bronze/markets/`)

The pluggable stream engine in `nfl_lake/bronze/streams/` captures NFL-only market data using Python 3.15 stdlib (`urllib.request`, `sqlite3`, `compression.zstd`, `asyncio`), `websockets`, and existing dependencies (`polars`, `duckdb`, `pydantic`, `pyyaml`):

- **Sources (`catalog/streams.yml`, `catalog/watchlist.yml`):** Bovada and Polymarket are active (`enabled: true`); Kalshi is switched off (`enabled: false`, with its polling defects resolved in `docs/DATA_VERIFICATION.md` Section 7). A source named with `--sources` while off is reported as `disabled` and nothing is requested. Compacted captures for paused sources stay in `data/bronze/markets/`, and `silver build markets` keeps their rows in `data/silver/markets/`.
  - **Bovada** (`bovada`): prematch NFL coupon (`football/nfl?marketFilterId=all&preMatchOnly=true&lang=en`); `{}`/`[]` is valid (`complete`, `item_count=0`); non-empty responses validate event list and non-empty `displayGroups`; in `--auto`, shares one coupon fetch when `snapshot` and `depth` are both due.
  - **Kalshi** (`kalshi`): `GET /series?category=Sports` filtered to `KXNFL*` (excluding `KXMVE*` parlays) in `catalog`, core game and player-prop series in `snapshot`, top volume-ranked active game-week `orderbook_fp` depth (excluding `*PROT` duplicates), and concurrent daily incremental `/candlesticks` + `status=settled` (`min_settled_ts`) backfill using keep-alive HTTP workers under a token-bucket rate limit (`6.0` req/s).
  - **Polymarket** (`polymarket`): Gamma NFL events (`tag_slug=nfl`, `active=true`, `closed=false`, `enableOrderBook=true`, `gamma_page_limit=100`, sharing one sweep across `catalog` and `snapshot` in `--auto` and exposing active game-week `ws_token_ids` in the cached Gamma cursor), batched concurrent `POST /books` (`200` liquid active game-week YES-side token IDs per request, no `If-None-Match` on `POST`), CLOB WebSocket market stream (`wss://ws-subscriptions-clob.polymarket.com/ws/market`, `endpoints.ws_market`), and daily `prices-history` + `data-api/v2` + `closed=true` sweeps.
- **Persistent hybrid collector (`bronze stream`):** runs a singleton `StreamCollectorDaemon` with one warm `HttpTransport` and pooled `StreamSpool` across three concurrent `asyncio` tasks (supporting `--sources`, `--streams-catalog`, `--watchlist`, `--once`, `--max-seconds`, `--dry-run`, and clean `SIGINT`/`SIGTERM` tail flush):
  - **Polymarket CLOB WebSocket & 5s `TickCoalescer` (`nfl_lake/bronze/streams/websocket.py`):** subscribes up to `500` `ws_token_ids` per connection (`10s` `PING`/`PONG` heartbeat, `4 MiB` max frame size, dynamic subscription diffing, exponential `1s` to `60s` reconnect backoff, malformed-frame DLQ recording). `TickCoalescer` tags events with `received_at_utc`, coalesces `book`, `best_bid_ask`, and `price_change` by `(asset_id, event_type)` while preserving every discrete `market_resolved`, `new_market`, and `last_trade_price` event, and flushes every `5.0s` (or immediately on lifecycle events, `>= 0.01` probability jump, or `2000` pending events) into `StreamSpool` (`endpoint_name="ws_market"`, `job_name="stream"`, `schema_scope_key="ws_market"`), retaining unflushed batches if the external `polymarket` lock is busy.
  - **Three-tier kickoff cadence (`tier1` / `tier2` / `tier3`):** classifies kickoffs from `silver/nfl/game.parquet` (with `schedules/games.parquet` fallback) into `tier1` (`<= 4h` around kickoff: Bovada `180s`, Kalshi `300s`, Polymarket Gamma `1800s`), `tier2` (`<= 7d` out outside `tier1`: Polymarket Gamma `7200s`, Kalshi kickoff-aware), and `tier3` (`> 7d` or futures without kickoff: `21600s`, filtered out of rapid `tier1`/`tier2` Kalshi polls).
  - **CLV anchors & volatility bursts:** `ClvAnchorTracker` fires once per `(game_id, kickoff_utc, offset_minutes)` at `T-90m`, `T-30m`, `T-10m`, and `T-2m` within a `3m` (`180s`) catch-up grace window (`completeness_detail="clv_anchor:T-{offset}m"`, skipping stale missed anchors). `VolatilityBurstTracker` triggers `900s` (`15m`) bursts at `90s` polling for Bovada and Kalshi on `>= 0.015` probability or `>= 0.5` line moves.
  - **Sleep/wake resilience & heartbeat:** checks monotonic vs. wall-clock drift every `15s` (`> 30s` jump forces WebSocket reconnect and resets REST schedule timers) and writes `data/_logs/collector_heartbeat.json` atomically every `60s` (plus startup and shutdown `stopped`/`error` transitions), surfaced by `python -m nfl_lake status` and `scripts/check_job_heartbeat.ps1`.
- **Transport reliability & drift detection:** token-bucket rate limiting, wire-byte and gzip-decompression caps, `If-None-Match` / `If-Modified-Since` 304 heartbeats (`GET` only), immediate source-wide Cloudflare 403 cooldown (`1800s` default), per-`(source, endpoint)` SQLite-persisted circuit breaker with canary half-open probes, bounded `2 KB` DLQ entries, and bounded structural JSON schema drift detection (collapsing array indices to `[*]` and ignoring `int`/`float` and nullability oscillation).
- **SQLite WAL spool & atomic hourly compaction:** polls write unique Zstd payload blobs inline in `known_blobs.payload_zstd` alongside observation, drift, and endpoint state in one short `BEGIN IMMEDIATE` transaction in `data/bronze/markets/_spool/capture.sqlite` (never held across HTTP I/O, with legacy `_spool/blobs/<sha[:2]>/<sha>.zst` read fallback). `bronze compact` writes closed UTC hours (and optionally the open hour with `--include-open-hour`) into immutable Zstd Hive-partitioned Parquet (`data/bronze/markets/<table>/source=<src>/dt=<YYYY-MM-DD>/hr=<HH>/part_<run_id>.parquet`) with `TIMESTAMP WITH TIME ZONE` UTC timestamps (`docs/SOURCE_INVENTORY.md`), marks `known_blobs.compacted_at_utc`, clears compacted hot blobs (`payload_zstd = NULL`), and prunes stale ephemeral `endpoint_state` rows.
- **One-shot kickoff-aware cadence (`bronze capture --auto`):** reads unplayed kickoffs from `silver/nfl/game.parquet` (falling back to `bronze/nflverse/clean/schedules/games.parquet` in `America/New_York` -> UTC). `catalog` runs every `6h`; `snapshot` and `depth` run every `2h` (`> 24h` out), `30m` (`<= 24h`), or `10m` (`<= 90m` pre-kickoff and during the 4h live window), defaulting to `30m` when no schedule exists; `backfill` runs daily.

## Where the data lives

Everything is under `data/`, which git ignores. Set `NFL_LAKE_ROOT` to put it elsewhere.

| Folder | Contents |
|---|---|
| `data/bronze/nflverse/raw/<dataset>/<file stem>/` | Raw snapshots for `raw_history: all` datasets, named by upstream update time and checksum |
| `data/bronze/nflverse/clean/<dataset>/<file name>` | The newest version of each upstream nflverse/ffopportunity file with its key contract applied |
| `data/bronze/nflverse/set_aside/<dataset>/<file name>` | Rows set aside because their key was null, such as stat rows with no player |
| `data/bronze/intake/injury_trajectory/season=<YYYY>/week=<WW>/` | Timestamped Wed–Fri `nflverse` injury and weekly-roster trajectory Parquet snapshots |
| `data/bronze/intake/gameday_inactives/season=<YYYY>/week=<WW>/` | Timestamped Sunday `T-90m` public active/inactive Parquet snapshots (`ACTIVE`/`INACTIVE`) |
| `data/bronze/weather/season=<YYYY>/week=<WW>/` | Pre-lock NOAA NWS hourly stadium weather JSON snapshots (`<TEAM>_<YYYYMMDDTHHMMSSZ>.json`) |
| `data/bronze/stat_api/` | Archived Stat API DFS, game line, weather, and player prop captures consumed by `silver build dfs` |
| `data/bronze/markets/_spool/` | Hot SQLite WAL spool (`capture.sqlite`) and content-addressed Zstd blobs (`blobs/<sha[:2]>/<sha>.zst`) |
| `data/bronze/markets/<table>/source=<src>/dt=<YYYY-MM-DD>/hr=<HH>/` | Compacted Hive-partitioned Zstd Parquet tables (`observations`, `blobs`, `cycles`, `backfill`, `dlq`, `drift`) |
| `data/silver/nfl/` | Normalized, joined Silver NFL tables (`game`, `team_game`, `player`, `player_game`, `play/play_<season>.parquet`, `player_week_availability`, `depth_chart_snapshot`, `depth_chart_week`, `game_depth_chart`) |
| `data/silver/markets/` | Normalized Silver market tables (`market_event.parquet`, `market_settlement.parquet`, and UTC-date partitioned SCD-2 `market_quote/quote_<YYYY-MM-DD>.parquet` and `market_orderbook/orderbook_<YYYY-MM-DD>.parquet`; `quote_empty.parquet`/`orderbook_empty.parquet` when empty) |
| `data/silver/dfs/` | Normalized Silver DFS, vendor projection, pregame roster, consensus prop, game line, weather, and 2026 rake summary tables (`13` `silver.dfs_*` tables; `nfl_lake/silver/dfs/README.md`) |
| `data/gold/features/` | Point-in-time DraftKings Classic feature and target tables (`team_game_features`, `player_game_features`, `2016+` with `2015` lookback) |
| `data/gold/projections/` | Strictly point-in-time walk-forward DraftKings Classic projection tables (`team_game_projections`, `player_game_projections`, `2018+` and unplayed next games using `2016–2017` warm-up) |
| `data/gold/market_signals/` | Strictly pre-kickoff cross-source consensus probabilities and opening-to-latest line steam signals (`market_slate_signals`) |
| `data/snapshots/<snapshot_id>/` | Frozen, immutable consumer snapshots (`medallion_lean` copies `silver/`, `gold/`, and an explicit manifest allowlist while pinning `bronze_clean_checksums`, `bronze_set_aside_checksums`, and `bronze_market_watermarks` in `snapshot.json`; migrated `legacy_full` snapshots also keep `bronze/nflverse/{clean,set_aside}/`), plus explicit per-layer code hashes |
| `data/manifest/ingest_manifest.json` | Which upstream file, checksums, publish/refresh times, and contract rules each clean file was built from |
| `data/manifest/core_state.json` | Published Silver NFL build: `run_id` (starting with build UTC time), `built_at`, row counts and SHA-256 checksums, `clean_inputs`, and `code_sha256` (`hash_silver_nfl_code`) |
| `data/manifest/quality_report.json` | Written by each published Silver NFL build: checks, all-era (`null_rates`), 2016+ (`null_rates_since_2016`), and latest-season (`latest_season`, `null_rates_latest_season`) empty-value shares, and row-level `table_changes` |
| `data/manifest/markets_silver_state.json`, `data/manifest/markets_quality_report.json` | Published Silver market build record (`hash_silver_markets_code`) and check/profile/change report |
| `data/manifest/dfs_silver_state.json`, `data/manifest/dfs_quality_report.json` | Published Silver DFS build record (`hash_silver_dfs_code`) and check/profile/change report |
| `data/manifest/features_state.json` | Published Gold feature build: row counts and SHA-256 checksums, `core_run_id`, `core_inputs` (the seven Silver NFL tables read), `draftkings_sha256`, `code_sha256` (`hash_features_code`), and `duckdb_version` |
| `data/manifest/features_quality_report.json` | Written by each published Gold feature build: feature checks, `table_profiles`, and row-by-row `table_changes` |
| `data/manifest/projections_state.json` | Published Gold projection build: row counts and SHA-256 checksums, `features_run_id`, `features_inputs`, `draftkings_sha256`, `model_id`, content-addressed `projection_run_id`, `code_sha256` (`hash_projections_code`), and `numpy_version` |
| `data/manifest/projections_quality_report.json` | Written by each published Gold projection build: projection checks, `table_profiles`, and row-by-row `table_changes` |
| `data/manifest/market_signals_state.json`, `data/manifest/market_signals_quality_report.json` | Published Gold market signals build record (`hash_gold_market_signals_code`) and check/profile/change report |
| `data/manifest/listing_cache.json` | Cached GitHub release listings with ETags |
| `data/manifest/runs.jsonl` | One line per `bronze ingest` run: status, scope, errors, counts, published/refreshed files, set-aside counts, and recovery notes |
| `data/_cache/sha256_cache.sqlite` | Size- and mtime-keyed SHA-256 digest cache used across `status`, `verify`, snapshots, and derived-layer incremental checks (`platform/store.py`) |
| `data/_locks/<resource>.lock` | Per-resource exclusive PID locks (`nflverse`, `collector`, `bovada`, `kalshi`, `polymarket`, `compact`, `silver_nfl`, `silver_markets`, `silver_dfs`, `gold_features`, `gold_projections`, `gold_market_signals`, `snapshot`, `migrate`) |
| `data/_writer.json` | The one checkout allowed to write this lake (`{"checkout": "<folder>"}`), written by `scripts/install_tasks.ps1`; a scratch lake has none (Scheduling, Release checkout) |
| `data/_staging/<run_id>/` | Per-run staging directory; cleaned when that run ends |
| `data/_silver_{nfl,markets,dfs}_backup/`, `data/_gold_{features,projections,market_signals}_backup/` | Previous layer tables while `publish_layer` swaps a build in; removed once state commits |
| `data/_logs/` | Daily per-job logs and `job_status.json` written by `scripts/run_scheduled_job.ps1`, `collector_heartbeat.json` written by `bronze stream`, and `promotions.log` written by `scripts/promote_release.ps1` |
| `data/_quarantine/raw/` | Damaged raw snapshots moved aside by `bronze ingest` |

Datasets marked `raw_history: all` in `catalog/datasets.yml` keep a raw snapshot of every upstream version whose rows differ from the one before; the rest keep only the clean file. `nfl_lake/platform/layer.py` unifies derived-layer verification, staleness detection, and atomic publish (`publish_layer`) across `silver/markets`, `silver/dfs`, and `gold/market_signals`, backed by the `(rel_path, st_size, st_mtime_ns)` digest cache in `data/_cache/sha256_cache.sqlite`. Explicit per-layer code hashing in `nfl_lake/platform/store.py` (and `nfl_lake/silver/dfs/state.py` for `silver/dfs`) tracks `catalog/draftkings.yml`, `catalog/draftkings_macros.sql`, `nfl_lake/platform/clock.py`, and each layer's own modules, so edits under `nfl_lake/bronze/streams/`, `nfl_lake/bronze/batch/`, `nfl_lake/cli.py`, `nfl_lake/platform/{migrate,query,vocabulary}.py`, or non-DraftKings YAML catalogs never invalidate Silver or Gold layers.

### Zero-legacy storage migration (`migrate-storage`)

Run `python -m nfl_lake migrate-storage --dry-run --include-open-day` to preview, then `python -m nfl_lake migrate-storage --include-open-day` to convert remaining `.csv.zst` lineup files into `bronze/stat_api/dfs/contest_lineups_dk/season=<YYYY>_<format>.parquet`, bundle `contest_standings_dk` JSON files into `contest_meta.tar.zst`, pack Bronze market observations into solid Zstd LDM bundles (`bundles/*.ldm.zst`) with daily Parquet indexes, atomically re-coalesce `ws_market` observations, remove `raw/players/`, and clear stale hash caches and `baseline_2026_wk12` snapshots.

## Silver NFL tables (`data/silver/nfl/`)

```
uv run python -m nfl_lake silver build nfl
```

`silver build nfl` builds every normalized table into `data/_staging/<run_id>/` first, runs the DuckDB checks (`nfl_lake/silver/nfl/checks.py`, Sections 3.2 and 3.3 of `docs/DATA_VERIFICATION.md`: primary keys, zero join fan-out, one game per player and per team a week, passers listed as quarterbacks on that week's roster, weekly depth charts before their game, 32 current franchise codes, UTC kickoffs, cross-source boxscore and play-by-play identities for 2016+, stat bounds, zero non-finite floats, pass-through coverage and gating, DraftKings offense points reconciled with `fantasy_points_ppr`, and pinned real NFL anchor games), and publishes into `data/silver/nfl/` only if zero `error` checks fail. Soft (`warn`) checks print without blocking; a game played more than 60 days ago (UTC dates) lacking FTN charting is an `error` (`docs/DATA_VERIFICATION.md` Section 2.20). If any `error` check fails, nothing is published and `data/silver/nfl/` stays untouched.

- **All tables or none.** Publishing moves `data/silver/nfl/` to `data/_silver_nfl_backup/`, moves the staged folder in, writes `core_state.json`, and deletes the backup. If killed part-way, the next `silver build nfl` recovers under the `silver_nfl` lock from whichever folder `core_state.json` records.
- **A played game must be in every feed.** The build exits 1 when a game with a final score is missing from play-by-play, player stats, team stats, or snap counts; when every such game is from the latest season and played today or on the two days before (UTC dates), it waits and exits 3.
- **Change reporting.** Each table is compared on its key against the previous build (skipping files with identical size and SHA-256), using a relative `1e-9` float tolerance (`SAME_FLOAT_TOLERANCE` in `nfl_lake/platform/changes.py`) to absorb upstream floating-point recomputation noise (`docs/DATA_VERIFICATION.md` Section 2.21).

## Gold feature tables (`data/gold/features/`)

```
uv run python -m nfl_lake gold build features
```

`gold build features` builds two point-in-time DraftKings Classic tables (`2016+` regular season and postseason, using `2015` games strictly as a rolling lookback buffer) into `data/_staging/<run_id>/`, builds them twice more from before-kickoff copies of the Silver NFL tables ("Known before kickoff" below), runs the feature checks (`nfl_lake/gold/features/builder.py`, Section 3.4 of `docs/DATA_VERIFICATION.md`), compares every row with the previous build, and atomically swaps `data/gold/features/` via `data/_gold_features_backup/`:

- **`team_game_features.parquet` (`key: game_id, team`):** Two rows per played `2016+` game, and per game not yet played once both teams' weekly rosters for its week are published. Carries pre-kickoff venue (`is_neutral_site`, `surface`, stadium `roof_type`: `dome`, `outdoors`, or `retractable`—never post-game `open`/`closed`), pre-kickoff weather (`is_dome`, `temperature_fahrenheit`, `wind_speed_mph`, `wind_gust_mph`, `precipitation_probability`), rest, `injury_report_has_game_statuses`, pre-kickoff `projected_starting_qb_id` and `is_projected_qb_change`, rolling `l3`/`l8`/`season` offensive pace, neutral-script tempo and pass rate, red-zone/goal-line plays, and EPA (pass/run excluding two-point tries; dropbacks = attempts + sacks + scrambles), sack/QB-hit/turnover vulnerability (excluding return fumbles), defensive/DST rates (`l16` TD/safety events, FTN blitz/box rates, PFR pressure and LB/S receiving yards allowed, pass-funnel PROE faced) and positional DraftKings points allowed (`QB`, `RB`, `WR`, `TE` by `roster_position`, or `snap_count_position` in 2015), opponent offensive vulnerability, combined neutral tempo, and `realized_*` DST columns (`NULL` when `NOT is_played`).
- **`player_game_features.parquet` (`key: game_id, gsis_id`):** One row per pre-kickoff Classic skill candidate (`QB`, `RB`, `WR`, `TE`) on the active roster (`roster_status IN ('ACT', 'INA')` collapsed into `on_active_roster`, excluding pre-cut rosters with `>= 64` `ACT`/`INA` players, and keeping 2016 non-`Out` depth-chart statuses as `on_active_roster = false`) or Offense `game_depth_chart` (excluding players active on another team's roster that week), at most one row per player a week. Carries `full_name`, `player_weight_pounds`, availability (`report_status`, `practice_status`, `is_resting_veteran`, `injury_report_has_game_statuses`), `position_order_rank`, fixed-lineup `is_listed_starter` (QB1, RB1, WR1–3, TE1), available-candidate re-ranking (`available_position_order_rank`, `is_available_listed_starter`, `is_newly_promoted_starter`), `higher_ranked_teammate_out_or_doubtful`, vacated and returning-teammate shares (`same_position_vacated_snap_share_l4`, `same_position_returning_*_share`, `renormalized_vacated_carry_share_gain`), rolling `l1`/`l3`/`l8`/`season`/EWMA usage over offensive games (games with an offensive snap, pass attempt, sack, carry, or target), red-zone/end-zone/goal-line opportunities, `average_depth_of_target_l8`, FTN charting usage/efficiency (`ftn_*_l8`), Next Gen Stats, PFR efficiency, joined team/opponent matchup context, and `realized_*` Classic offense columns (`NULL` when `NOT is_played`, `0` for played non-participants).

In both tables, `rate`, `share`, and `probability` columns stay in `[0, 1]` (except `air_yards_share` columns, which can leave `[0, 1]` as `player_game.air_yards_share` does) and `rate_over_expected` columns stay in `[-1, 1]`. All windowed stems and columns are pinned in `docs/SOURCE_INVENTORY.md`.

Rebuilds from identical Silver inputs, code, DraftKings rules, and DuckDB version are bit-for-bit identical (ordered aggregates and single-thread writes). Games added later leave earlier games identical bit for bit because `_season` averages aggregate lists in game order (`features_windows_hold_their_games` and Section 3.4 of `docs/DATA_VERIFICATION.md`). Rebuilds by another DuckDB version compare within `SAME_FLOAT_TOLERANCE`.

**Games not yet played.** A game not yet played receives rows in both tables once both teams' weekly rosters for its week are published. They reflect the files as of the build run (roster refreshes, injury reports so far, newest depth-chart snapshot, published lines). Build near kickoff after Friday injury reports (`94.0%` of Sunday final statuses in 2016–2024) and Saturday practice-squad elevations/activations. `features_next_games_filled_like_past_games` checks unplayed feature fill rates when 18 or more teams have a next game.

## Gold projection tables (`data/gold/projections/`)

```
uv run python -m nfl_lake gold build projections
```

`gold build projections` builds from `data/gold/features/` and, when present, the game-day roster flags of `data/silver/dfs/dfs_pregame_roster.parquet` and pre-kickoff weather readings of `data/silver/dfs/dfs_weather.parquet` (recording the checksums of those extra inputs and of `catalog/draftkings.yml` in `manifest/projections_state.json`), staying strictly pure-fundamental and Vegas-free (NFL schedule, matchup, participation, FTN/NGS/PFR efficiency, and pre-kickoff weather; zero betting lines, zero `ffopportunity` columns, zero vendor projections, zero player props, and zero DFS salaries). It produces two strictly pre-kickoff 4-week block walk-forward stacked component projection tables covering `2018+` played games and unplayed next-game rows (`2016–2017` serve strictly as initial training warm-up):

- **`team_game_projections.parquet` (`key: game_id, team`):** One row per `team_game_features` row from `2018+` (plus unplayed next games). Emits Vegas-free stacked team-environment projections (`is_designated_home`, `projected_team_plays`, `projected_team_pass_rate`, `projected_team_pass_rate_over_expected`, `projected_team_seconds_per_play`, `projected_team_pass_attempts`, `projected_team_pass_yards_per_attempt`, `projected_team_pass_td_rate`, `projected_team_interception_rate`, `projected_team_sack_rate`, `projected_team_carries`, `projected_team_rush_yards_per_carry`, `projected_team_rush_td_rate`, `projected_team_pass_epa`, `projected_team_rushing_epa_per_carry`, `projected_team_fumble_lost_rate`, `projected_team_points`, `projected_opponent_points`), six `QB1`-out counterfactual delta columns (`projected_qb_out_team_*_delta`), summed skill DraftKings points (`projected_team_skill_draftkings_points`, and `projected_before_inactives_team_skill_draftkings_points` without the game-day roster flags), and analytical DraftKings Classic DST projections (`projected_dst_sacks`, `_interceptions`, `_fumble_recoveries`, `_touchdowns`, `_safeties`, `_points_allowed`, `_points_allowed_standard_deviation`, `projected_draftkings_dst_points`, `_p10` to `_p95`, `_standard_deviation`) via points-allowed bracket integration over `catalog/draftkings.yml`.
- **`player_game_projections.parquet` (`key: game_id, gsis_id`):** One row per `player_game_features` skill candidate (`QB`, `RB`, `WR`, `TE`) from `2018+` (plus unplayed next games). Combines available-candidate effective depth re-ranking (with QB-only game-day starter overrides and anomalous-roster count soft-gating), monotone-constrained participation (`projected_plays_offense_probability` and `projected_before_inactives_plays_offense_probability`, exact `0.0` when not on the active roster or ruled `Out`), conditional injury-drag scaling (`projected_injury_drag_multiplier`), availability-weighted softmax target and carry share logits (`projected_target_share_logit`, `projected_carry_share_logit`), bounded water-filled `projected_pass_attempts_share`, conditional efficiency and touchdown rates, closed-form Gamma `+3` 100/300-yard bonus probabilities (`projected_hit_*_probability`), analytical DraftKings points (`projected_draftkings_offense_points_if_plays` and `projected_draftkings_offense_points = p_active * pts_if_plays`), and zero-inflated mixture CDF quantiles (`projected_draftkings_offense_points_p10` to `_p95`) plus predictive standard deviation (`projected_draftkings_offense_points_standard_deviation`). `projected_before_inactives_draftkings_offense_points`, with the same quantiles and standard deviation, is the projection made without the game-day roster flags of the row's own game.

For every 4-week block boundary (`Weeks 1, 5, 9, 13, 17, 19`), stacked `LightGBM` + `XGBoost` + `GLM` base learners fit strictly on prior played games (`kickoff_utc < block_start_kickoff_utc`), combined by a nonnegative simplex meta-learner fit strictly on prior out-of-sample predictions (`(1/3, 1/3, 1/3)` equal weights during `2018` bootstrap or when `< 200` prior OOS rows exist). A played game's active, inactive and starter flags inform only that game's rows (soft-gating `Questionable` rows on games with anomalous active/inactive counts); a game not yet played has none, so there the two projections are equal. `projection_as_of_utc` is one second before the row's own kickoff when its team-game used roster flags, the week's earliest kickoff less one second on other played rows, and the build time on rows of games still to kick off (`docs/DATA_VERIFICATION.md` Section 3.5). Publish-time checks (same section) enforce key alignment, zero Vegas or `ffopportunity` leakage (`projections_no_vegas_or_ffopportunity_leakage`), exact zero projections for `Out` and non-active players, finite ranges and monotonic quantiles, availability-weighted share conservation (`projections_share_conservation`), out-of-sample walk-forward gates against trailing-8 baselines, quantile coverage in every projection bin (five low-projection cells warn by name), that rows moved by roster flags are of played games and stamped just before kickoff (`projections_roster_flags_used_only_at_their_lock`), and exact bit/float determinism when rebuilding from identical inputs. Each build also records the accuracy of both projections and, when `silver/dfs/dfs_vendor_projection.parquet` exists, how both compare with the vendor's projection at slate lock (`projections_vendor_comparison`, deduplicated per `(game_id, entity, position)` with week-clustered standard errors, shown by `status` and `gold compare-vendor`). Editing `nfl_lake/gold/projections/` leaves both `silver/nfl` and `gold/features` code fingerprints unchanged.

## Querying

Use `connect_lake(root_dir=None, *, snapshot=None)` from `nfl_lake.platform.query` to open a read-only UTC DuckDB connection with `silver` (`silver/nfl`, `silver/markets`, `silver/dfs`), `gold` (`gold/features`, `gold/projections`, `gold/market_signals`), `bronze_nflverse`, `bronze_nflverse_set_aside`, and `bronze_markets` schemas pre-registered via `read_parquet(..., union_by_name=true)` across single-file and partitioned tables (with Hive partitioning and typed empty fallback views for `bronze_markets.*`). Pass `snapshot="<id>"` to pin queries to an immutable consumer snapshot. `nfl_lake/platform/draftkings.py` loads `catalog/draftkings.yml` and registers the compiled DuckDB SQL scoring macros from `catalog/draftkings_macros.sql` (`dk_offense_points`, `dk_offense_points_row`, `dk_dst_touchdowns`, `dk_dst_touchdowns_row`, `dk_dst_points`, `dk_dst_points_row`) for Classic offense and DST:

```python
from nfl_lake.platform.query import connect_lake

with connect_lake() as conn:
    print(
        conn.execute("""
        SELECT season, game_type, count(*) AS player_games
        FROM silver.player_game
        GROUP BY 1, 2 ORDER BY 1, 2
    """).fetchall()
    )
```

```
uv run python -m nfl_lake query "SELECT season, count(*) AS games FROM silver.game GROUP BY 1 ORDER BY 1"
uv run python -m nfl_lake query "SELECT source_name, endpoint_name, count(*) AS obs FROM bronze_markets.observations GROUP BY 1, 2"
uv run python -m nfl_lake profile silver.player_game passing_yards rushing_yards --format csv
uv run python -m nfl_lake snapshot create --name baseline_2026 --note "before week 13"
uv run python -m nfl_lake snapshot list
uv run python -m nfl_lake snapshot verify baseline_2026
uv run python -m nfl_lake query --snapshot baseline_2026 "SELECT count(*) FROM silver.game"
```

In `data/silver/nfl/`, no text value has spaces or line breaks around it and empty text is null; `play_id`, snap counts, and PFR counts are integers; `game.gameday`, `play.game_date`, and `player.birth_date` are dates; every team column uses the 32 current NFL franchise codes (`LV`, `LAC`, `LA`); `game.kickoff_utc` is UTC; `team_game.favored_by` is positive when that team is favored (`game.spread_line` is upstream's, positive when home is favored); `game` and `team_game` include Vegas implied totals and vig-free moneyline win probabilities; `player_game` includes snaps, Next Gen Stats (with Super Bowl week offsets fixed), PFR advanced stats, play-verified fumble-recovery TDs, and 2016+ `expected_*` / `total_fantasy_points_over_expected` (`fantasy_points_ppr` is not used for expected-points diff since it counts return TDs and sack fumbles lost); and `team_game` carries `team_def_sacks` and `points_allowed_excluding_offense` (excluding opponent defensive TDs and safeties, keeping extra-point and return points). `game.box_scores_add_up` flags the 19 legacy 1999–2002 games whose team stats do not sum to the score.

`game.temp` and `game.wind` fill missing outdoor/open values from play-by-play weather text (treating `wind > 55` mph as outliers). For played games, `game.home_qb_id` and `away_qb_id` come from play-by-play's first dropback rule (`Section 2.18` of `docs/DATA_VERIFICATION.md`), not the schedule listing. `home_rest`/`away_rest` count days from each team's previous `gameday` (including `2022_17_BUF_CIN`). Played home games without `surface` take the nearest played home game's surface at that stadium that season, and unplayed home games take the latest played home game's surface (`BUF00` in 2026). Neutral-site games listed at a team's home stadium take their venue from play-by-play with `stadium_id` and `surface` empty (`docs/DATA_VERIFICATION.md` Section 2.13).

`player_game.career_position` is upstream's label today; `roster_position` (2016+) and `snap_count_position` (2013+) reflect game-time positions. Snap counts and PFR stats bridge PFR IDs through that week's roster first, then `player.pfr_id` (refusing out-of-career, wrong-team, cross-side OL/defense, and namesake collisions; Section 2.8 of `docs/DATA_VERIFICATION.md`). `player_week_availability` normalizes injury labels and converts pre-2021 Pacific `date_modified` timestamps to UTC. In `play`, filter participation personnel via `offense_*_count` and `defense_*_count` (which unify pre-2023 and 2023+ formats) and use play-by-play `shotgun` across eras.

If querying `data/bronze/nflverse/clean/` directly, join games on `game_id`, not on team codes (`docs/SOURCE_INVENTORY.md`).

### Known before kickoff

A feature for a game may use that game's own pre-kickoff listings (teams, `kickoff_utc`, `location`, `roof_type`, `surface`, division flag, pre-kickoff weather, that week's roster/availability/injury report, and the pre-kickoff depth chart) and anything from earlier weeks' games, never same-week games or today-only player labels (`career_position`, `latest_team`, `years_of_experience`). `gold build features` enforces this with `features_known_before_kickoff` (`2016` week `9` and the latest completed `2016+` week), and for `gold build projections` tests that change one game's results and roster flags hold every projection of an earlier game unchanged (`docs/DATA_VERIFICATION.md` Sections 3.4 and 3.5).

### Vocabulary

Pass-through columns in `data/bronze/nflverse/clean/` and `data/silver/nfl/` keep upstream nflverse names where unambiguous, renaming only collisions (`career_position` vs `roster_position` vs `snap_count_position`, `full_name` vs `short_name`). `catalog/vocabulary.yml` enforces domain vocabulary across schemas (`silver`, `gold`, `projections`, `bronze_markets`, and downstream contest/simulation/optimizer schemas) and Python models via `python -m nfl_lake.platform.vocabulary --code` (plus schema audits against a lake or snapshot).

| Variable | Effect |
|---|---|
| `NFL_LAKE_ROOT` | Folder for the lake. Default: `data` |
| `GITHUB_TOKEN` | Optional. Avoids GitHub's 60 req/hr unauthenticated rate limit during `bronze ingest` |
| `NFL_LAKE_SOURCE_DIR` | Read nflverse files from a local folder of `<release>/<file>` instead of GitHub |
| `NFL_LAKE_MAX_THREADS` | Optional positive integer cap on Python worker thread pools (`ExecutionBudget.max_threads`) |
| `NFL_LAKE_DUCKDB_THREADS` | Optional positive integer cap on DuckDB `threads` (`ExecutionBudget.duckdb_threads`) |
| `NFL_LAKE_DUCKDB_MEMORY_LIMIT` | Optional DuckDB `memory_limit` string (e.g. `4GB`, `ExecutionBudget.duckdb_memory_limit`) |
| `LOG_LEVEL` | Progress detail on stderr. Default: `INFO` |

To keep these in a file, let uv read it: `uv run --env-file .env python -m nfl_lake sync`.

## Scheduling (Windows Task Scheduler)

Idempotent PowerShell registration scripts manage unattended Windows Task Scheduler jobs from the repo root (passing `-SkipHeartbeatTask` omits `NFLData_JobHeartbeat`):

```powershell
powershell -ExecutionPolicy Bypass -File scripts/install_tasks.ps1
powershell -ExecutionPolicy Bypass -File scripts/uninstall_tasks.ps1
```

### Release checkout

The jobs do not run from the `master` checkout. They run from a second checkout on the `release` branch, so a merge to `master` changes nothing that is live until it is promoted. Set it up once, outside the workspace folder, and register the jobs from it against the live lake:

```powershell
git worktree add <release folder> -b release master
uv sync                                   # run inside <release folder>
powershell -ExecutionPolicy Bypass -File <release folder>\scripts\install_tasks.ps1 -WorktreeRoot <release folder> -LakeRoot <live lake folder>
```

To make what is on `master` live, run from any checkout:

```powershell
powershell -ExecutionPolicy Bypass -File scripts/promote_release.ps1
```

It takes the commit at the tip of `master`, checks it out on its own, and copies `silver/`, `gold/`, `manifest/`, `bronze/nflverse/`, `bronze/stat_api/`, `bronze/intake/`, and `bronze/weather/` (plus `bronze/markets/` when `-IncludeBronzeMarkets` is set) from the live lake into a scratch lake. In that checkout, against the scratch lake, it runs `uv sync`, both `ruff` commands, the full `pytest` suite, the vocabulary check, `silver build nfl`, `silver build dfs`, `gold build features`, `gold build projections`, one Bovada snapshot capture and a compaction. Each build prints what it would change against the tables published now. The first command that fails stops the run, leaves `release` where it was, and keeps the scratch lake for a look. When all pass, it pauses the `NFLData_*` jobs, waits for a running one to finish, fast-forwards `release` to the checked commit, runs `uv sync` there, and switches the jobs back on. Each run adds a line to `data/_logs/promotions.log`. Exit code `0` means promoted or nothing to promote, and `1` means refused.

After a promotion the live Silver and Gold layers can show as built by other code in `status` until the next `sync` from the `release` checkout rebuilds them.

`install_tasks.ps1` also writes `_writer.json` at the root of the lake it registers the jobs for, naming the checkout they run from. While that file is there, every command that takes a lock (a `silver build` or `gold build` takes one with `--dry-run` too), and `unlock`, exits 1 without touching the lake when run from any other checkout. Commands that only read (`status`, `verify`, `query`, `profile`, `snapshot list`, and the `--dry-run` forms of `bronze ingest`, `sync` and `migrate-storage`) still run. A lake with no `_writer.json`, such as a scratch copy, can be written from any checkout: `promote_release.ps1` does not copy the file, and `uninstall_tasks.ps1` leaves it in place.

Registered tasks (`-MultipleInstances IgnoreNew`, working directory resolved automatically from the script location; the data tasks run through `scripts/run_scheduled_job.ps1` and `scripts/_job_common.ps1`, writing daily logs and updating `data/_logs/job_status.json` for `status` and heartbeat monitoring):

1. **`NFLData_StreamCollector`** (`AtLogOn` + 15-minute repeating watchdog trigger, `-ExecutionTimeLimit ([TimeSpan]::Zero)`, `-RestartCount 999`, `-RestartInterval 1m`): `.venv\Scripts\python.exe -m nfl_lake bronze stream`, writing `data/_logs/collector_heartbeat.json` every `60s`.
2. **`NFLData_BronzeCompact`** (hourly at `:05`): runs `.venv\Scripts\python.exe -m nfl_lake bronze compact`; when new closed-hour market data was compacted into `data/bronze/markets/observations/`, rebuilds `silver build markets` and `gold build market-signals`.
3. **`NFLData_DailyBackfillAndSync`** (daily at `04:03`, staggered off `:05` compact): runs `.venv\Scripts\python.exe -m nfl_lake bronze backfill`, then `.venv\Scripts\python.exe -m nfl_lake sync` (treating `sync` exit code `3` deferred Silver build as expected success).
4. **`NFLData_InjuryTrajectory`** (Wed–Fri at `17:00`): runs `.venv\Scripts\python.exe -m nfl_lake bronze intake injuries` to archive daily injury/practice/roster trajectories.
5. **`NFLData_GamedayInactives`** (Sundays at `10:35`, `13:45`, `17:55`): runs `.venv\Scripts\python.exe -m nfl_lake bronze intake inactives` to capture Sunday `T-90m` public active/inactive snapshots.
6. **`NFLData_NwsWeather`** (daily at `10:30`, plus Sundays at `11:15` and `13:30`): runs `.venv\Scripts\python.exe -m nfl_lake bronze intake weather` to archive pre-lock NOAA NWS hourly forecasts for outdoor NFL stadiums.
7. **`NFLData_JobHeartbeat`** (every 15 minutes starting `:02`): runs `scripts/check_job_heartbeat.ps1` to verify `NFLData_BronzeCompact` (`<= 90m`), `NFLData_DailyBackfillAndSync` (`<= 26h`), `NFLData_InjuryTrajectory` / `NFLData_GamedayInactives` / `NFLData_NwsWeather` (monitoring failures immediately and freshness once recorded or with `-RequireIntakeJobs`), and `NFLData_StreamCollector` via `data/_logs/collector_heartbeat.json` (requiring `state=running` and age `<= 5m` during active NFL game windows, always alerting on `state=error` or a `job_status.json` failure whose `finished_at_utc` is newer than `updated_at_utc`, and allowing clean off-window idle), logging Windows Event Log warnings on stale, failed, or missing runs.

**Cutover notes:** Re-running `scripts/install_tasks.ps1` from the `release` checkout unregisters legacy `NFLData_BronzeCapture` (if present) and registers `NFLData_StreamCollector` while keeping compaction, daily backfill/sync, and heartbeat checks as separate processes; `scripts/uninstall_tasks.ps1` removes both `NFLData_StreamCollector` and legacy `NFLData_BronzeCapture`; and `scripts/promote_release.ps1` disables all `NFLData_*` tasks, stops persistent `NFLData_StreamCollector` (and waits for any running batch tasks to finish), fast-forwards `release`, runs `uv sync`, re-enables the tasks, and restarts `NFLData_StreamCollector`.

## Data licence

The `nflverse-data` files are published under CC BY 4.0, so anything published from this lake must credit nflverse. `ftn_charting`, and `pbp_participation` from the 2023 season on, are CC BY-SA 4.0 and must be credited to "FTN Data via nflverse". `expected_fantasy_points_week` comes from `ffverse/ffopportunity` (GPL-3.0 repository); credit ffverse's ffopportunity when publishing anything built on it.

## Domain vocabulary

`catalog/vocabulary.yml` is the single domain vocabulary contract for table schemas, Python data models, and retired-term hygiene across `bronze_nflverse`, `bronze_markets`, `silver`, `gold`, `projections`, `draftkings_contest`, `simulation`, and `lineup_optimizer`. It defines canonical NFL and market/odds keys (`game_id`, `gsis_id`, `team`, `captured_at_utc`, `source_name`, `market_type`, `american_odds`, `decimal_odds`, `implied_probability`, `vig_free_probability`, `line_value`, `bid_price`, `ask_price`, `settlement_value`, plus DraftKings keys), time-boundary prefixes, banned abbreviations, and `retired_terms` enforced by `tests/test_rules_for_docs.py`.

```
uv run python -m nfl_lake.platform.vocabulary
uv run python -m nfl_lake.platform.vocabulary --code
uv run python -m nfl_lake.platform.vocabulary --schemas silver gold --code --json
uv run python -m nfl_lake.platform.vocabulary --schemas silver --tokens
```
