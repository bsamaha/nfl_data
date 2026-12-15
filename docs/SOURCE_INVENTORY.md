# NFL Medallion source inventory

Checked on 21 Nov 2026 (week 11 of the 2026 season) against the public `nflverse/nflverse-data` releases: what each source provides, at what grain, with which key, and where it breaks. Counts of what the lake ingests were measured again on its clean layer of 29 Nov 2026, `data/bronze/nflverse/clean/` after that day's ingest run (the 2026 season through the games of 27 Nov in week 12), and are as of then; other counts and dates are as of 21 Nov 2026, unless their sentence or section says otherwise.

## How this was checked

The file listing comes from the GitHub releases API. Schemas come from the Parquet footers of each release file, read remotely. Keys were tested for duplicates and nulls in every season read, and each `game_id` was matched against the schedule; the exceptions are noted in the table and in each section. Stat definitions were not reconciled against play-by-play, and update timing was observed on one day only. The scripts that ran these checks are no longer in the tree, so the numbers below cannot be regenerated from it.

## What matters most

1. **The player-game and team-game tables already exist upstream.** `stats_player_week` and `stats_team_week` cover 1999–2026 with one unchanged schema and a key that includes `game_id` and is unique once a few null-key rows are set aside. The core layer should start from them, not re-derive box scores from play-by-play.
2. **`game_id` is the safe join for games. Team codes are not.** Three different team-code conventions are in use (see [Team codes](#team-codes)).
3. **`gsis_id` is the player key.** Snap counts and PFR advanced stats carry only a PFR ID. The weekly roster and `players.pfr_id` translate it, and `players` gives a few PFR IDs to the wrong player of the same name.
4. **Two sources changed layout in 2025.** Depth charts became timestamped snapshots with no season or week. Injuries lost `date_modified`.
5. **Participation is the only source that cannot be used in-season.** It has no 2026 file. FTN charting is published in-season and covers part of the same ground.
6. **The upstream data is small.** On an empty lake, `bronze ingest --dry-run` says how much the first run would fetch.

## Datasets at a glance

| Dataset | File pattern | Seasons | Rows per season | Key |
|---|---|---|---|---|
| Schedules | `schedules/games.parquet` | 1999–2026 | 7,548 total | `game_id` |
| Play-by-play | `pbp/play_by_play_{Y}.parquet` | 1999–2026 | 45k–50k | `game_id, play_id` |
| Player stats, weekly | `stats_player/stats_player_week_{Y}.parquet` | 1999–2026 | 17k–19k | `player_id, game_id` |
| Team stats, weekly | `stats_team/stats_team_week_{Y}.parquet` | 1999–2026 | 510–570 | `team, game_id` |
| Players | `players/players.parquet` | all | 24,872 total | `gsis_id` |
| Rosters, season | `rosters/roster_{Y}.parquet` | 1920–2026 (read from 1990) | 1.6k–2.2k through 2015, about 3,100 from 2016 | `season, team, gsis_id` (1–3 duplicate rows a season, 1998–2011) |
| Rosters, weekly | `weekly_rosters/roster_weekly_{Y}.parquet` | 2002–2026 | 31k–52k | `season, week, game_type, team, gsis_id` (unique from 2016 once rows with no `gsis_id` are set aside) |
| Snap counts | `snap_counts/snap_counts_{Y}.parquet` | 2013–2026 | 24k–27k | `game_id, pfr_player_id` |
| Injuries | `injuries/injuries_{Y}.parquet` | 2009–2026 | 4.5k–6.2k | `season, game_type, week, team, gsis_id` (2 repeated-key rows in 2024) |
| Depth charts, week-based | `depth_charts/depth_charts_{Y}.parquet` | 2001–2024 | 29k–39k | `season, week, game_type, club_code, gsis_id, formation, depth_position, depth_team` (unique from 2016 once exact copies are dropped and rows with no week set aside) |
| Depth charts, snapshot | same pattern | 2025–2026 | about 2.5k per snapshot | `dt, team, pos_id, pos_rank` |
| Next Gen Stats | `nextgen_stats/ngs_{passing,rushing,receiving}.parquet` | 2016–2026 | 6k, 6k, 15k total | `season, season_type, week, player_gsis_id` |
| Participation | `pbp_participation/pbp_participation_{Y}.parquet` | 2016–2025 | 45k–51k | `nflverse_game_id, play_id` |
| FTN charting | `ftn_charting/ftn_charting_{Y}.parquet` | 2022–2026 | 42k–48k | `nflverse_game_id, nflverse_play_id` |
| PFR advanced, weekly | `pfr_advstats/advstats_week_{pass,rush,rec,def}_{Y}.parquet` | 2018–2026 | 0.6k–8k | `game_id, pfr_player_id` |

All URLs have the form `https://github.com/nflverse/nflverse-data/releases/download/{release}/{file}`. Every file also carries its upstream build time in the Parquet metadata key `nflverse_timestamp`, which ingest records as `upstream_built_at` in `data/manifest/ingest_manifest.json` (and sets `refreshed_at` when a newer upstream copy verifies identical clean data).

## Core sources

### Schedules

- **Grain:** one row per game, played or scheduled. 46 columns.
- **Key:** `game_id`, unique with no nulls. Format `2015_01_CIN_OAK`.
- **Useful columns:** `gameday`, `gametime`, `game_type`, `week`, scores, `spread_line`, `total_line`, moneylines, `away_rest`, `home_rest`, `roof`, `surface`, `temp`, `wind`, starting QB IDs, coaches, `stadium_id`.
- **Betting lines:** `spread_line` and `total_line` are present for every game from 1999 to 2025. Both moneylines are null for every game from 1999 to 2005, for 135 games in 2006–2009 and for one game in 2017. For the season in progress, lines exist for played games and only the nearest scheduled ones (28 of 121 unplayed games on 21 Nov 2026).
- **Kickoff time:** `gameday` and `gametime` are strings in US Eastern time with no zone. `gametime` is null for all of 1999. Convert to UTC when building the game table.
- **Venue and weather:** the 2025 file puts its seven international games at the home team's own stadium, and some 2026 neutral-site games carry the home team's roof (`dome` at the Melbourne Cricket Ground). `temp` and `wind` are empty for 91 of 198 outdoor games in 2022 and most of 2026; play-by-play's `weather` text has them. Section 2.13 of `docs/DATA_VERIFICATION.md` says how `game` corrects both.
- **Quirks:** `game_type` is `REG`, `WC`, `DIV`, `CON` or `SB`, where most other sources use `REG` and `POST`. `roof` is an empty string on the games at a retractable stadium not yet played (`17` on 26 Nov 2026) and reads `open` or `closed` once one is played (Section 2.13 of `docs/DATA_VERIFICATION.md`). 2026 rows are regular-season only; playoff rows appear later.
- **Other IDs:** `old_game_id`, `pfr` and `espn` are always filled. `gsis` is 99% filled, `pff` 62%, `ftn` 26%.

### Play-by-play

- **Grain:** one row per play. 372 columns, identical in every season from 1999 to 2026.
- **Key:** `game_id, play_id`, unique in all 28 seasons. `play_id` is stored as a double but always holds whole numbers; the `play` table stores it as an integer, and `game_date` as a date.
- **Links:** every `game_id` is in the schedule. Three old games (one in 1999, two in 2000) are in the schedule but have no plays.
- **Quirks:** `posteam` is null on about 2,500 rows a season (timeouts, period ends). Team columns use current codes in every season. `time_of_day` is a string, null on 3–4% of rows in the three seasons whose values were read (2015, 2019, 2025). `play_id` does not always follow the order of play, much less often before 2022; `order_sequence`, empty in 1999 and 2000, does, with `play_id` breaking its few ties (section 2.16 of `docs/DATA_VERIFICATION.md`).
- **Model columns are recomputed:** on 25 Nov 2026 upstream republished every season with `ep`, `epa` and `xpass` recomputed for 2001–2025 (`epa` changed on 80% of plays) and left as they were for 2026.
- **Not in this file:** `offense_personnel` and `defense_personnel`. They live in the participation files.

### Player stats, weekly

- **Grain:** one row per player per game in which the player recorded a stat, all positions including defense and kickers. 150 columns, identical in every season.
- **Not in this file:** a player who played without recording a stat. From 2013 to 2026, 94,044 snap-count rows of players in `players` have no row here; since 2016 that is 8,081 of the 68,180 QB, RB, WR and TE player-games with an offensive snap (25% for TE, 10% for WR). A stat line with nothing in a category holds 0 in its counts and shares and null in `passing_epa`, `passing_cpoe`, `pacr`, `rushing_epa`, `receiving_epa`, `racr`, `fg_long`, `fg_pct`, `pat_pct` and `pt_long`.
- **Not a number:** from 1999 to 2008, `target_share`, `air_yards_share` and `wopr` hold NaN where the share has nothing to divide by (102,141, 76,174 and 126,778 rows), and infinity in 3 rows each of the last two. No later season has either. `player_game` holds null in their place.
- **Key:** `player_id, game_id`, unique in all 28 seasons. `player_id` is the gsis ID.
- **Links:** every `game_id` is in the schedule.
- **Rows to drop:** from 2001 on, one row per week has a null `player_id`, null name and null position (21 or 22 a season). It holds what upstream credits to a team rather than a player across that week's games, such as safeties, under one of those games' `game_id` and team (section 2.17 of `docs/DATA_VERIFICATION.md`).
- **Team:** `team` is the team for that game, so traded players are handled. 88 players had more than one team in 2025.
- **Column names differ from the frozen legacy files:** `team` (was `recent_team`), `passing_interceptions` (was `interceptions`), `sacks_suffered` (was `sacks`), `sack_yards_lost` (was `sack_yards`). `dakota` is gone.
- **Related files:** `stats_player_reg_{Y}` and `stats_player_post_{Y}` hold season totals. They use `recent_team` and add `games`. `stats_player_regpost_{Y}` also exists; its schema was not read.

### Team stats, weekly

- **Grain:** one row per team per game. 138 columns, identical in every season.
- **Key:** `team, game_id`, unique in all 28 seasons. One row in 1999 has a null `team`.
- **Use:** the denominators for shares (team attempts, carries, targets) and the base of the team-game table.

### Players

- **Grain:** one row per player. 24,872 rows, 39 columns.
- **Key:** `gsis_id`, unique with no nulls. Only 76% follow the modern `00-00xxxxx` pattern; older players use other formats.
- **Other IDs:** `pfr_id` (22,708 filled, unique), `espn_id` (16,604), `pff_id` (11,651), `nfl_id` (11,942), `otc_id` (9,835). `esb_id` and `smart_id` each have one duplicate value.
- **Missing:** no Sleeper or Yahoo IDs; they are in the roster files and in `ff_playerids`.

### Rosters

- **Season file key:** `season, team, gsis_id`. `season, gsis_id` is not unique because a traded player has one row per team (125 such rows in 2015, 1 in 2019, none in 2025).
- **Weekly file key:** `season, week, game_type, team, gsis_id`. It is unique in every season from 2016 once rows with a null or empty `gsis_id` are set aside; ingest set aside 2 to 38 such rows a season from 2018 on. Every season from 2002 to 2015 has 585 to 1,896 duplicate rows.
- **Schema breaks:** `jersey_number` and `draft_number` are strings from 2002 to 2015; season files before 2002 have an integer `jersey_number` and no `draft_number`. `height` is a double before 2025.
- **Quirks:** `gsis_id` is null on some rows in most seasons (none in 2000–2009, 2016 or 2017), and 2025 also has empty-string IDs. The season file has one to three duplicate rows a season from 1998 to 2011. The 2015 files use NFL internal team codes (see [Team codes](#team-codes)). Weekly `status` uses `ACT`, `RES`, `DEV`, `INA`, `CUT` and others; the detailed code is in `status_description_abbr`.
- **Coverage gap:** 154 of 3,133 weekly-roster IDs in 2025 (5%) are not in `players`.
- **Weeks listed:** a weekly file lists a team only for a week in which it has a game: the 2026 file lists, for each of weeks 1 to 12, the 26 to 32 teams with a game that week and no team on its bye (from 2016, the only team-weeks listed with no game are 2020 weeks 4 and 5, PIT, TEN, DEN and NE, and 2022 week 17, BUF and CIN). Every version of the 2026 file the lake keeps, from 24 Nov 2026 07:04 UTC (under six hours after the kickoff of week 11's last game) to 26 Nov 17:44 UTC, lists weeks 1 to 12, with all 32 week-12 rosters, and no week 13. The feature tables give a game not yet played rows only once both its teams' rosters for its week are listed.
- **Rosters before the cut to 53:** `26` of the `32` rosters of 2016 week 1 list `64` to `94` players `ACT` or `INA`, of every position, where every other weekly roster from 2016 to 2026 lists at most `62` (measured on the core layer of 26 Nov 2026). The feature tables take such a team-week's candidates from the depth chart only (`DATA_VERIFICATION.md` Section 3.4).

### Snap counts

- **Grain:** one row per player per game, from Pro Football Reference.
- **Key:** `game_id, pfr_player_id`, unique in every season. The 2012 file is empty, so coverage starts in 2013.
- **Links:** every `game_id` is in the schedule and no played game is missing from 2013 to 2025.
- **Player join:** there is no gsis ID. Join through that week's roster of the player's team (`weekly_rosters.pfr_id`, 2016 on) where it has the PFR ID, and otherwise through `players.pfr_id`. In 2025 `players.pfr_id` maps 628 of 630 QB, RB, WR and TE players; 6 of 2,189 IDs overall have no match. `players` gives a few PFR IDs to another player of the same name, such as the id of a 2026 Kansas City lineman to a quarterback from 1980, or of a 2015 Jacksonville receiver to a linebacker; `player_game` refuses those matches (section 2.8 of `docs/DATA_VERIFICATION.md`).
- **Team:** three Super Bowls (`2014_21_NE_SEA`, `2015_21_CAR_DEN`, `2018_21_NE_LA`) list every player under the other team, with `team` and `opponent` exchanged. No other game from 2013 to 2026 disagrees with the player stats about a team. `player_game` turns those games back.
- **Position:** the position PFR lists the player at in that game, not today's: Jordan Matthews is `WR` from 2014 to 2021 and `TE` in 2023 and 2024, where `players` has `TE`. It can lag a move within a season: Bo Melton is `CB` in all his 2025 rows, where he played only on offense. The 2020 file gives some players two positions in at most four characters, such as `WR/R` and `FB/D` (section 2.9 of `docs/DATA_VERIFICATION.md`).

### Injuries

- **Grain:** one row per player per team per week, holding the game status and the practice status.
- **Key:** `season, game_type, week, team, gsis_id`, unique apart from 2 rows in 2024.
- **In-season:** yes. The 2026 file has rows for weeks 1–12.
- **Schema breaks:** `season` and `week` are doubles before 2021. From 2025 the file gains `season_type` and loses `date_modified`.
- **Point in time:** through 2024, `date_modified` shows when the row last changed, and 78% of 2024 rows were last changed on a Friday. So the file is the final weekly report, not a daily history. The value is marked as UTC in every season, but through the 2020 season it holds US Pacific clock time, seven or eight hours behind; `player_week_availability` converts those seasons. From 2025 there is no timestamp at all, so the only way to know what a report said on a given day is to snapshot it yourself.
- **Values:** `report_status` is null, `Questionable`, `Out` or `Doubtful`, and also `Probable` through 2015, plus 6 rows with `Note` in 2024. Practice status is spelled out in full, and on 210 rows from 2016 it is a line break followed by spaces. Some injury labels come in several spellings that differ only by case or spaces (`right Shoulder`, `Right Shoulder`); `player_week_availability` writes each one way.

### Depth charts

- **Week-based layout, 2001–2024:** one row per player per position per week, with `season`, `club_code` (the code of the era), `week`, `game_type`, `formation` (`Offense`, `Defense`, `Special Teams`), `depth_position`, `depth_team` (`1` to `3`, as text), `gsis_id`, `jersey_number` (as text) and the player's names. `week` is null for the `SBBYE` game type, 0.6% of rows from 2016.
- **Week-based key, 2016–2024:** the only repeated rows are exact copies, 53 to 207 a season. Without them `season, week, game_type, club_code, gsis_id, formation, depth_position, depth_team` is unique, and no part of it is null outside `SBBYE`. `depth_position` names no slot on 1.5% of rows: it is a line break and spaces there, which the key treats as a value. Every `gsis_id` is in `players`, and every player of a chart is on that team's weekly roster in the same season. Seasons before 2016 were not measured against this key; a key tried there earlier repeated on 1,627 rows of 2001.
- **Week-based timing:** the chart labelled week N was made before the team's game of week N, and it reflects the team's previous game. From 2016 to 2024 its QB1 started that game on 88.9% of its 4,943 QB1 rows (84.6–91.9% a season). In the 475 team-games where a team started a new quarterback, the charts of the game still listed the previous starter on 74.2% of their 473 QB1 rows and the new one on 21.1%; the charts of week N+1 listed the new one on 59.8% of their 485 (measured on 27 Nov 2026 against the starters `game` names; Section 2.15 of `docs/DATA_VERIFICATION.md`). So a feature for game N reads the chart of week N, and the chart of week N+1 would leak who started.
- **Week-based weeks:** each season has one more regular-season week than the schedule, a chart after the last regular-season game. So in the week of the wild-card round each team that played in it has both a `REG` and a `WC` chart (92 team-weeks, 2016–2024). Every played team-game from 2016 to 2024 has a chart of its own week and game type.
- **Snapshot layout, 2025 on:** timestamped snapshots with `dt`, `team`, position columns, `pos_slot`, `pos_rank`, `gsis_id` and `espn_id`. There is no `season` or `week`.
- **Snapshot key:** `dt, team, pos_id, pos_rank`, unique in both files. Every snapshot covers all 32 teams.
- **History is kept upstream:** the 2025 file holds 221 snapshots from 3 Aug 2025 to 14 Mar 2026, and the 2026 file holds 326 from 22 Mar 2026 to 29 Nov 2026. Point-in-time depth charts therefore exist from August 2025 without self-snapshotting.
- **Quirks:** `gsis_id` is null on 1% of 2025 rows and 3% of 2026 rows, while `espn_id` is always filled. Map those rows through `players.espn_id`. To attach a snapshot to a game, take the latest `dt` before kickoff.

### Next Gen Stats

- **Grain:** one row per player per week, in three files for passing, rushing and receiving. All seasons are in each file.
- **Key:** `season, season_type, week, player_gsis_id`, unique.
- **Rows to drop:** `week = 0` rows are season totals (444, 555 and 1,367 rows).
- **Quirks:** team column is `team_abbr` and uses `LAR` instead of `LA`. Because Next Gen Stats counts the Pro Bowl bye week, Super Bowl rows are numbered one week higher than `schedules` and `stats_player_week` (`week = 22` in 2016–2020 and `week = 23` in 2021+); subtract 1 for Super Bowl rows before joining. The files hold far fewer players than player stats do (709 distinct receivers across all seasons), so treat a missing row as "not published", not as zero. `aggressiveness`, `expected_completion_percentage`, `percent_attempts_gte_eight_defenders` and `percent_share_of_intended_air_yards` run from 0 to 100, where `rush_pct_over_expected` runs from 0 to 1; `player_game` divides the four by 100.

### Participation and FTN charting

- **Participation:** one row per play with formation, personnel, players on the field, coverage and pressure. Key `nflverse_game_id, play_id`, unique, and every game from 2016 to 2025 is covered. There is no 2026 file; the last update was February 2026, after the postseason.
- **Personnel format changed in 2023.** Through 2022 the common value is `1 RB, 1 TE, 3 WR` and 24% of plays are null. From 2023 it is `1 C, 2 G, 1 QB, 1 RB, 2 T, 1 TE, 3 WR` and no plays are null, and special-teams plays have personnel too. `play_id` also changed from integer to double in 2023. The `play` table adds counts that read both formats alike (`offense_rb_count` and the rest).
- **Other fields changed meaning in 2023.** `was_pressure` and `number_of_pass_rushers` are filled on run plays from 2023 and on dropbacks only before; `play` keeps `was_pressure`, `ftn_read_thrown` and the two coverage columns on `play_type = 'pass'` only, and `number_of_pass_rushers`, `time_to_throw` and `route` on dropbacks (`qb_dropback = 1`) only. `offense_formation` is `SHOTGUN`, `SINGLEBACK`, `I_FORM`, `EMPTY`, `PISTOL`, `JUMBO` or `WILDCAT` through 2022 and `SHOTGUN`, `UNDER CENTER` or `PISTOL` from 2023; `route` uses other words from 2023 too: `HITCH`, `IN` and `OUT` through 2022, and `HITCH/CURL`, `IN/DIG`, `QUICK OUT`, `DEEP OUT` and `SWING` among others from 2023. `play` passes both vocabularies through.
- **FTN charting:** one row per play with play action, motion, screen, RPO, blitzers and similar flags. Key `nflverse_game_id, nflverse_play_id`, unique. Covers 2022–2026 and is published in-season; the 2026 file already had week 11. Upstream pulled 2026's week 1 from FTN as late as 52.5 days after kickoff, so `silver build nfl` fails only on a game played more than 60 days ago that FTN still lacks (`docs/DATA_VERIFICATION.md` Section 2.20).

### PFR advanced stats

- **Weekly files:** one row per player per game for pass, rush, rec and def. Key `game_id, pfr_player_id`. The key test read only the rec files and found the key unique in every season from 2018; ingest enforced the same key on all four file types for 2018–2026.
- **Lag:** one played 2026 game was missing.
- **Season files:** four files with all seasons. All use `pfr_id` where the weekly files use `pfr_player_id`; the rush, rec and def files also use `tm` and `pos`, and the pass file uses `team` and has no position column.

### Expected fantasy points (`ffverse/ffopportunity`)

Outside `nflverse-data`: release `latest-data` of `ffverse/ffopportunity`, file `ep_weekly_{Y}.parquet`, ingested as `expected_fantasy_points_week`. Measured on 24 Nov 2026 on all 21 files (2006–2026).

- **Grain:** one row per player per game with a target, carry or pass: the actual stats from play-by-play, what a model expects of those plays (`_exp`), their difference (`_diff`), and the same summed over the team (`_team`). Key `game_id, player_id`, where `player_id` is the gsis ID.
- **Rows with no player:** 6,634 rows have no player, name or position, and average 1.9 attempts: plays credited to no one. They are 6.2% of rows from 2016 on, and at most 7.2% in a season (2023). Ingest sets them aside.
- **Key:** unique from 2016. In 2013 one player ID, `00-0028079`, is given to two players in two games, so ingest starts in 2016.
- **Links:** from 2016, every row with a player has a `player_game` row, and the team (`posteam`, today's codes) agrees on all 57,915 of 2016–2026 (measured on 27 Nov 2026 on the clean layer of 26 Nov 2026). Its actual stats agree with player stats: receptions on 99.98% of rows (99.91–100% a season), rushing yards on 99.95% and receiving yards on 99.73% (2016–2026, on the core layer of 29 Nov 2026).
- **Scoring:** `total_fantasy_points` is within 0.1 of `fantasy_points_ppr` on 97.7% of the rows of 2016–2026 (on the core layer of 29 Nov 2026), so the expected points are PPR points. It scores only the passes, runs and targets the model covers, with −2 for a rushing or receiving fumble lost; nflverse's PPR also counts return touchdowns and fumbles lost on sacks, and the two differ by more than 0.01 on 1,336 of the 57,915 rows of 2016–2026 (measured on 26 Nov 2026). The expected parts (receptions, yards, touchdowns, first downs) can be scored for DraftKings.
- **Types:** `season` is text and `week` a decimal number.
- **Checksums:** 2 of the 21 files carry a GitHub checksum, so ingest notices most changes by size and update time.
- **In-season:** the 2026 file was updated at 16:25 UTC on 24 Nov 2026 and had every played game.

## Other files, schema checked only

| Dataset | File | Rows | Notes |
|---|---|---|---|
| Draft picks | `draft_picks/draft_picks.parquet` | 12,927 | Has `season`, `round`, `pick`, `gsis_id` and `pfr_player_id` |
| Combine | `combine/combine.parquet` | 8,968 | PFR ID only; `ht` is a string |
| Contracts | `contracts/historical_contracts.parquet` | 53,890 | Nested history columns; `otc_id` and `gsis_id` |
| Officials | `officials/officials.parquet` | 22,012 | Has `game_id` and `official_id` |
| Trades | `trades/trades.parquet` | 4,975 | PFR IDs |
| Teams | `teams/teams_colors_logos.parquet` | 36 | Team reference table |
| ESPN QBR | `espn_data/qbr_{week,season}_level.parquet` | 11,012 and 1,583 | ESPN player ID |
| Legacy player stats | `player_stats/…` | 5,597 in 2024 | Seasons 1999–2024. Frozen since May 2025; do not use |

One more useful source sits outside `nflverse-data`:

- **`ff_playerids`** (`dynastyprocess/data`, `files/db_playerids.csv`): maps gsis to Sleeper, Yahoo, ESPN, FantasyPros, MFL and others. It has no DraftKings ID. Only the header was checked.

## Rules that apply across sources

### Team codes

| Convention | Used by | 2015 Oakland, San Diego, St. Louis |
|---|---|---|
| Current code in every season | play-by-play, player stats (team stats not compared) | `LV`, `LAC`, `LA` |
| Code of the era | schedules, injuries, snap counts, week-based depth charts, and the text of `game_id` | `OAK`, `SD`, `STL` |
| NFL internal codes | rosters and weekly rosters in 2015 | `SL` for St. Louis, plus `ARZ`, `BLT`, `CLV`, `HST` for Arizona, Baltimore, Cleveland, Houston |

The same game is `2015_01_CIN_OAK` in both the schedule and play-by-play, but play-by-play gives its home team as `LV`. So join games on `game_id`, never on team and week, and never read a team out of the `game_id` text. Normalize every team column to the current code when building the core tables.

The schedule's codes change with each move: `STL` becomes `LA` in 2016, `SD` becomes `LAC` in 2017, and `OAK` becomes `LV` in 2020.

Seasons compared across the other sources: 2015, 2019 and 2025. In 2019 the same split holds for Oakland (`OAK` in the era-code sources, `LV` in play-by-play and stats). In 2025 all sources agree. The roster files use the NFL internal codes in 2015 and not in 2019; the year they switched was not pinned down.

### Player IDs

- `gsis_id` is the key. It is called `player_id` in player stats and `player_gsis_id` in Next Gen Stats.
- All IDs in 2025 player stats and injuries, in Next Gen Stats receiving (all seasons) and in the 2026 snapshot depth charts are found in `players`.
- Treat an empty string as null.
- PFR-sourced data needs a PFR ID bridge: that week's roster (`weekly_rosters.pfr_id`, 2016 on), then `players.pfr_id`. ESPN-only depth-chart rows need `players.espn_id`.
- No source carries a DraftKings ID.

### Seasons, weeks and time

- Postseason weeks continue the count: 18–21 through 2020 and 19–22 from 2021. `season, week` therefore identifies a game week without a season-type column.
- Season type is `REG` or `POST` in most sources, and the five-value `game_type` in schedules, rosters, injuries and snap counts.
- Kickoff comes from the schedule in Eastern time. Convert it once and use it as the cutoff for every as-of join.

## Silver NFL tables (`data/silver/nfl/`)

Built into `data/silver/nfl/` by `python -m nfl_lake silver build nfl`, gated by publish-time checks (`docs/DATA_VERIFICATION.md`). A published build records its check results, all-era (`null_rates`), 2016+ (`null_rates_since_2016`), and latest-season (`latest_season`, `null_rates_latest_season`) empty-value shares in selected columns (the last two only for a table with a `season` column, so not for `player` or `depth_chart_snapshot`), and what it changed in `data/manifest/quality_report.json`, which `python -m nfl_lake status` reads. Tables across `silver`, `gold`, `bronze_nflverse`, `bronze_nflverse_set_aside`, and `bronze_markets` can be queried and profiled via `connect_lake`, `python -m nfl_lake query`, and `python -m nfl_lake profile`, or pinned as immutable consumer snapshots via `python -m nfl_lake snapshot create|list|verify` and `--snapshot`:

| Table | Key | Built from |
|---|---|---|
| `game.parquet` | `game_id` | Schedules: kickoff in UTC (`kickoff_utc`), teams in current 32 franchise codes, lines, Vegas implied team totals (`home_implied_total`, `away_implied_total`) and vig-free moneyline win probabilities (`home_vig_free_win_probability`, `away_vig_free_win_probability`), rest counted from the team's previous `gameday` (the schedule's figure for its first game), for a played game the QB who started, from play-by-play (the QB on that week's roster who took the team's first dropback; Section 2.18 of `docs/DATA_VERIFICATION.md`), with `home_qb_name` / `away_qb_name` taken from `player`, roof, a missing Home surface taken from the nearest played Home game of the same `(season, stadium_id)`, venue and weather corrected from play-by-play (with `wind > 55` treated as an outlier), and `box_scores_add_up` (false where the team stats do not add up to the score) |
| `team_game.parquet` | `game_id, team` | Team stats joined to `game` for opponent, `is_designated_home`, `location` (`Neutral` at a neutral site), `points_scored`/`points_allowed`, `favored_by` (+ if team is favored), `total_line`, `team_implied_total`, `opponent_implied_total`, `team_vig_free_win_probability`, `team_def_sacks` (from opponent `sacks_suffered`, including uncredited team sacks), `offensive_fumble_recovery_tds`, `defensive_fumble_recovery_tds` (where `fumble_recovery_tds - offensive_fumble_recovery_tds` combines `defensive_fumble_recovery_tds` and the fumble-recovery TDs scored on a kick), and `points_allowed_excluding_offense`, the points DraftKings counts against a defence: `points_allowed` less `opponent_defensive_td_points` (the opponent's defensive touchdowns on pass and run plays, from play-by-play) and `opponent_safety_points` (every safety the opponent scored) |
| `player.parquet` | `gsis_id` | Players with normalized `latest_team`/`draft_team`, enriched with latest `sleeper_id` and `yahoo_id` from `weekly_rosters`. Upstream's `position` is `career_position` (the player's position today) and its `display_name` is `full_name` |
| `player_game.parquet` | `game_id, gsis_id` | Every player with a stat line or at least one snap in the game: player stats (with `fumble_recovery_tds` split against play-by-play into `offensive_fumble_recovery_tds` and `defensive_fumble_recovery_tds`), plus snaps named through that week's roster, `players.pfr_id` (refusing cross-side OL/defense collisions off-roster), or unique weekly-roster `full_name` (clamping snap shares above 1.0), plus Next Gen Stats (with Super Bowl week `22→21` / `23→22` alignment), plus PFR advanced stats where present (`pfr_rec_target_passer_rating` for `receiving_rat`), matched on the PFR ID of the snap row. `location` comes from `game`, `is_designated_home` marks the home team on paper, and `roster_position` is the player's position on that week's roster (2016 on) and `snap_count_position` the `position` of his snap row in that game (2013 on), where `career_position` is upstream's label for him today (its `position`). `full_name` is upstream's `player_display_name` and `short_name` its `player_name` (`P.Mahomes`). A player with snaps and no stat line (2013 on) has `has_stat_line` false, the values of an empty stat line, and the right team even in a game that `snap_counts` lists under the other team. A share upstream publishes as NaN or infinity is null. The `expected_` columns are ffopportunity's expected values (2016 on), empty where it has no row, and `total_fantasy_points_over_expected` is its own count of the player's points minus its expected points, so both are scored alike (Section 2.14 of `DATA_VERIFICATION.md`) |
| `play/play_<season>.parquet` | `game_id, play_id` | Play-by-play partitioned per season with normalized teams and the game's venue and weather (`stadium` is `game.stadium`), plus participation (`2016+`), plus FTN charting (`2022+`), with `was_pressure`, `ftn_read_thrown` and the two coverage columns kept on `play_type = 'pass'` only, `number_of_pass_rushers`, `time_to_throw`, `route`, and `ngs_air_yards` kept on `qb_dropback = 1` only, and the six derived personnel counts null on `kickoff`, `punt`, `extra_point`, and `field_goal` |
| `player_week_availability.parquet` | `season, week, team, gsis_id` | `FULL OUTER JOIN` of `weekly_rosters` (`2016+`) and `injuries` (`2016+`) so injury-only rows are preserved, optionally left-joined with `bronze/intake/gameday_inactives/` snapshots (`gameday_status`, `gameday_status_published_utc`). `roster_position` is the weekly roster's `position`, or the injury report's for a player listed only there, and `roster_depth_chart_position` is the roster's `depth_chart_position`, which is not the `depth_position` of the depth-chart tables. Injury labels drop `'--'`, strip leading `'- '`, expand `'Not injury related - resting p'`, and normalize capitalization. `injury_report_modified_utc` is the injuries `date_modified` in UTC (seasons through 2020 converted from Pacific clock time), which upstream publishes through 2024 only |
| `depth_chart_snapshot.parquet` | `snapshot_utc, team, pos_id, pos_rank` | Snapshot depth charts (`2025+`), parsed `snapshot_utc` (upstream text `dt` omitted), `depth_position` (upstream `pos_abb`, kicker `PK` → `K`), upstream's `pos_rank` (a player's place among everyone at his position), a missing `gsis_id` filled through `players.espn_id` or an `espn_id` that the weekly rosters give to one player only, and `full_name` (upstream `player_name`), filled from `players` or the roster where it is blank |
| `depth_chart_week.parquet` | `season, week, game_type, team, gsis_id, formation, depth_position, depth_rank` | Week-based depth charts (`2016–2024`) without their exact copies, teams in current codes, `depth_rank` (upstream's `depth_team`) and `jersey_number` as numbers, the player's `position` (the chart's own word for him, neither `career_position` nor `roster_position`) as `depth_position` where upstream names no slot with kicker `PK` → `K` (a player listed twice once merged has one row), and the `game_id` of the team's game of that week and game type, which the chart was made before (empty for a bye week, for the regular-season week after the schedule's last, and for a playoff round the team did not reach) |
| `game_depth_chart.parquet` | `game_id, team, formation, depth_position, pos_slot, depth_rank, player_key` | One depth chart per game and team from 2016: the weekly chart (`source_kind = 'weekly'`, `2016–2024`), or the last whole `depth_chart_snapshot` before `kickoff_utc` (`'snapshot'`, `2025+`) with `snapshot_utc` and `lead_hours`. The two are laid side by side, not translated: only the kicker is written one way (`K`), and the other position words, `pos_slot` and `depth_rank` keep each source's meaning; for a snapshot row `depth_rank` is the player's place within his slot, not the snapshot's `pos_rank` (Section 2.15 of `docs/DATA_VERIFICATION.md`). A game not yet played holds the newest snapshot, which later builds replace |

In every core table, text has no spaces or line breaks around it and empty text is null.

Week-based depth charts before 2016 were not measured, and weekly rosters before 2016 need a deduplication rule before they can be loaded. Decide whether they are worth it once the first features exist.

## Gold feature tables (`data/gold/features/`)

Built into `data/gold/features/` by `python -m nfl_lake gold build features` from `data/silver/nfl/` (`2015` lookback buffer + `2016+` published rows), `catalog/draftkings.yml`, and, when present, `data/bronze/intake/injury_trajectory/`, `data/bronze/weather/`, and pre-kickoff `data/silver/dfs/dfs_weather.parquet`, gated by publish-time checks (`docs/DATA_VERIFICATION.md` Section 3.4) and recorded in `data/manifest/features_state.json` and `data/manifest/features_quality_report.json`. Among other rules, the checks hold each table to one row per key (`features_one_row_per_key`), verify zero Vegas betting line or `ffopportunity` columns (`features_no_vegas_or_ffopportunity_columns`), and, when 18 or more teams have a next game, hold the rows of those games to fill every column but the outcomes, `report_status`, `practice_status`, `injury_category`, and the Wednesday–Friday practice trajectory columns nearly as often as the played games of the same week numbers in earlier seasons (`features_next_games_filled_like_past_games`): on a share at most 10 points lower where the earlier games fill it on half their rows or more, and on at least half their share where they fill it on 5% to half of them, each less two standard errors of the next games' share, which is how far a share of that few rows moves by chance; and `depth_source_kind`, which only the candidates on the game's depth chart have, on at least half its earlier share at each `classic_position`, with no such allowance. Exposed under the `gold` schema in `connect_lake`, `query`, and `profile`, and frozen inside consumer snapshots when present:

| Table | Key | Built from |
|---|---|---|
| `team_game_features.parquet` | `game_id, team` | Every played `2016+` game in `silver.game`, and each game not yet played once both teams' weekly rosters for its week are in `player_week_availability`, so, as inferred from one week of roster files ([Rosters](#rosters)), only those of the week in progress (`2` rows per game): pre-kickoff venue (`is_neutral_site`, surface, and `roof_type`: the stadium's `dome`, `outdoors` or `retractable`, never whether a retractable roof was open or closed), rest, and pre-kickoff weather (`bronze/weather/` NWS snapshots before kickoff, `silver/dfs/dfs_weather.parquet` with `minutes_from_start <= 0`, dome defaults, or stadium climatology; strictly zero Vegas market lines), whether the team's injury report of that week gives game statuses yet (`injury_report_has_game_statuses`), pre-kickoff `projected_starting_qb_id` resolved from `game_depth_chart` and `player_week_availability` among the team's `player_game_features` candidates (`is_projected_qb_change`, trailing QB rushing/EPA/sack/INT rates, and team QB replacement EPA baseline), offensive line and opponent defensive line/cornerback starter out counts, strict `ASOF` `< kickoff_utc` `l3`/`l8`/`season` team offense pace/pass-rate/red-zone/EPA/protection rates (no pressure rates until participation has a file for the current season), team defense/DST rates and positional (`QB`, `RB`, `WR`, `TE`; by `roster_position`, and by `snap_count_position` for `2015`, which has none) points and volume allowed, opponent offense vulnerability, and realized `realized_*` DST columns (`NULL` when `NOT is_played`) |
| `player_game_features.parquet` | `game_id, gsis_id` | Every `2016+` pre-kickoff Classic skill candidate (`QB`, `RB`, `WR`, `TE`) of a game in `team_game_features` whose two teams' weekly rosters for its week are in `player_week_availability` (every played game's are) on the active roster (`player_week_availability.roster_status IN ('ACT', 'INA')` merged into `on_active_roster`, most often `53` players a team-week in 2016–2019, `54` in 2020 and `55` from 2021, measured on the Silver NFL layer of 26 Nov 2026; a team-week whose roster lists `64` or more players `ACT` or `INA`, pulled before the cut to 53, takes none from it) or Offense `game_depth_chart` (unless that week's roster has him active on another team, and, outside 2016, unless it gives him another status; a 2016 depth-chart player with another status is a candidate with `on_active_roster` false unless he is ruled `Out`, and then has no row), at most one row per player a week: static bio (`age_years`, `seasons_since_rookie`, `draft_round`, `draft_pick`), availability, injury anatomy (`injury_category`), designated-return/IR flags, pre-kickoff gameday inactive flag, Wednesday–Friday practice trajectory (`bronze/intake/injury_trajectory` `< kickoff_utc`), prior-week injury carry-over, active candidate counts, depth-chart rank (`position_order_rank`: the chart's depth rank, then halfback before fullback, then prior `offense_snap_share_l8`) and the starters it gives (`is_listed_starter`: QB1, RB1, WR1–3 and TE1 among the players the chart lists), vacated `l4` teammate target/air-yards/carry/snap shares, strict `ASOF` `< kickoff_utc` `l1`/`l3`/`l8`/`season`/EWMA usage over the player's offensive games, red-zone/goal-line opportunities, strictly causal play-by-play expected opportunity (`pbp_opportunity_points_*`, `pbp_expected_tds_l8`, `pbp_expected_receptions_l8`, `draftkings_points_over_pbp_opportunity_l8`; strictly zero `ffopportunity` or Vegas columns), Next Gen Stats, PFR efficiency, joined `team_game_features` team and opponent context, and realized `realized_*` Classic offense columns (`NULL` when `NOT is_played`, `0` when played and absent from `silver.player_game`) |

### Reading the column lists

The two lists below name every column each table publishes, in the table's order. A row names one column, or a family of columns: one stem published at each window its Windows cell names, in that order, as `<stem>_<window>`, such as `offense_snaps_l1` to `offense_snaps_ewma`. A row whose Windows cell is `-` names one column, the stem itself. `tests/test_features.py` builds both tables and fails when the columns they publish differ from these lists, in their names or their order, so adding, dropping, renaming or moving a column means making the same change here.

A window counts back from the game over the games that kicked off before it:

- `l1`, `l3`, `l8`, `l16`: the last 1, 3, 8 or 16 of them, across seasons. A team's are its played games, and a player's are his offensive games: his games in `player_game`, for any team, from the 2015 lookback season on, in which he took an offensive snap or has a pass attempt, a sack, a carry or a target, so not a game he played on special teams or defense only. A few families count other games, as their rows say.
- `l4`: the team's last 4 played games.
- `season`: the games of the game's own season.
- `ewma`: the last 16, each weighing half as much as the game four games after it (an exponentially weighted moving average with a half-life of 4 games).

A row whose meaning is one count over another, such as "Completions over pass attempts", adds up both over the window's games and divides, counting the second only in the games where the first is known. Every other windowed value is averaged over the window's games that have one, unless its row says otherwise.

A name with the word `rate`, `share` or `probability` holds a fraction from 0 to 1, and one with `rate_over_expected` the difference of two, from -1 to 1, but for the shares built on air yards (names with `air_yards_share`), which can leave 0 to 1 as `player_game.air_yards_share` does. `features_no_nonfinite_floats_and_valid_ranges` reads the names from the built tables and fails a build in which a float column breaks this rule, the outcomes aside.

The names spell out their words, apart from these short forms:

- `off_`, `def_`: the team's offense and defense, so `opponent_off_` is the opponent's offense. In `player_game_features`, `team_off_` is the offense of the player's team and `opponent_def_` the defense he faces.
- `qb`, `rb`, `wr`, `te`: quarterback, running back, wide receiver and tight end. `dst`: a team's defense and special teams, as DraftKings scores them.
- `epa`: expected points added, the change a play makes to the offense's expected points, from play-by-play.
- `td`, `tds`: touchdown, touchdowns.
- `ngs_`, `pfr_`, `ftn_`: values from Next Gen Stats, Pro Football Reference, and FTN charting (`play.ftn_*`, available from 2022 on).
- `id`: identifier (`gsis_id` is the NFL's player ID, the key of `silver.player`). `utc`: Coordinated Universal Time.

Terms the meanings use:

- A play is a pass or a run, by play-by-play's `play_type`, that is not a two-point try (`two_point_attempt`): a sack is a pass and a scramble a run, and kneels and spikes, which have play types of their own, are not plays. Neutral game script means a win probability (`wp`) from 0.20 to 0.80 in quarters 1 to 3.
- Pass attempts, carries and targets are upstream's counts: a spike is a pass attempt and a sack is not, carries count scrambles and kneels, and a target is a pass attempt thrown to the player. A dropback is a play with play-by-play's `qb_dropback` 1 that is not a two-point try: a pass attempt, a sack or a scramble, and never a spike. A player's dropbacks are those whose `passer_id` (the player who dropped back, on sacks and scrambles too) is his, and passing EPA is the `qb_epa` of the dropbacks, the EPA play-by-play credits to the quarterback, added up. A sack rate is sacks over pass attempts plus sacks (`attempts` plus `sacks_suffered`), as it is usually counted, so it leaves out scrambles. Turnovers are interceptions thrown plus the fumbles lost on sacks, runs and receptions (`team_game`'s `sack_fumbles_lost`, `rushing_fumbles_lost` and `receiving_fumbles_lost`), so not the fumbles a team loses returning a kick, a punt, an interception or a fumble, which its `fumbles_lost_total` also counts.
- The red zone is the opponent's 20-yard line or closer (`yardline_100` of 20 or less), `inside_10` its 10 or closer, and the goal line its 5 or closer. The red-zone, `inside_10` and goal-line pass attempts, carries and targets of `player_game_features`, and the team's red-zone pass attempts and carries of `team_redzone_opportunity_share`, are counted from play-by-play: a pass attempt is a play with `pass_attempt` 1 that is not a sack, a spike (`qb_spike`) or a two-point try, as upstream's flag is also set on every sack, spike and two-point pass, and a carry is one with `rush_attempt` 1 that is not a kneel (`qb_kneel`) or a two-point try, as that flag is also set on every kneel and two-point run. So they leave out the spikes and kneels that the `player_game` pass attempts and carries count.
- A game is played once it has a final score. The `realized_` columns, and `in_player_game`, hold what happened in the game, the values a model learns to predict: they are empty for a game not yet played, and in `player_game_features` they are 0 or false for a candidate with no `player_game` row in a played game.
- An absent teammate, for the vacated shares, had an offensive game (as the windows count them) for the team in one of its last 4 played games and, that week, is on neither its roster nor its injury report, is ruled `Out` or `Doubtful`, or has a roster status other than `ACT` or `INA`.

### Columns of `team_game_features`

| Column | Windows | Meaning |
|---|---|---|
| `game_id` | - | The game, as `silver.game` names it |
| `team` | - | The team the row describes |
| `opponent` | - | The other team in the game |
| `season` | - | The game's season |
| `week` | - | The game's week; postseason weeks continue the count |
| `game_type` | - | `REG`, `WC`, `DIV`, `CON` or `SB`, from the schedule |
| `kickoff_utc` | - | Kickoff time in UTC |
| `is_played` | - | The game has a final score |
| `is_designated_home` | - | The team is the schedule's home team, also at a neutral site |
| `is_neutral_site` | - | The schedule lists the game at a neutral site (`location` `Neutral`): every Super Bowl, even the two that Tampa Bay (2020 season) and the Rams (2021) played in their own stadiums, and the games played away from both teams' stadiums, abroad or moved, such as the 49ers' three home games of 2020 in Arizona; the same on both rows of a game, so a row is a home game for its team when `is_designated_home` is true and `is_neutral_site` false |
| `is_division_game` | - | The two teams play in the same division (the schedule's `div_game`) |
| `roof_type` | - | The stadium's roof from `silver.game.roof`: `dome` or `outdoors` as listed there, and `retractable` where it lists `open`, `closed` or nothing, as the schedule leaves a retractable roof empty until the game is played (`docs/DATA_VERIFICATION.md` Section 2.13 says how `silver.game` sets the roof of a game abroad) |
| `surface` | - | `silver.game.surface`, the playing surface, such as `grass` or `fieldturf`; empty for some games abroad: those the schedule lists with no surface, such as `2022_10_SEA_TB` in Munich, and those it files under the home team's own stadium, whose surface `silver.game` leaves out (`docs/DATA_VERIFICATION.md` Section 2.13) |
| `team_rest_days` | - | Days since the team's previous game of the season (`silver.game`'s `home_rest` or `away_rest`, the schedule's figure for its first game) |
| `opponent_rest_days` | - | The same for the opponent |
| `rest_days_advantage` | - | `team_rest_days` minus `opponent_rest_days` |
| `is_short_week` | - | `team_rest_days` is 5 or fewer |
| `is_post_bye` | - | `team_rest_days` is 13 or more |
| `is_dome` | - | True when `roof_type` is `dome` or pre-kickoff `silver.dfs_weather` reports an indoor reading |
| `temperature_fahrenheit` | - | Pre-kickoff ambient temperature in Fahrenheit (`70.0` in a dome, else `bronze/weather/` NWS forecast `< kickoff_utc`, pre-kickoff `silver.dfs_weather`, or stadium monthly climatology) |
| `wind_speed_mph` | - | Pre-kickoff sustained wind speed in miles per hour (`0.0` in a dome, else NWS forecast, pre-kickoff `silver.dfs_weather`, or climatology) |
| `wind_gust_mph` | - | Pre-kickoff peak wind gust in miles per hour (`0.0` in a dome, else at least `wind_speed_mph`) |
| `precipitation_probability` | - | Pre-kickoff precipitation chance in `[0, 1]` (`0.0` in a dome, else NWS forecast, pre-kickoff `silver.dfs_weather`, or climatology) |
| `injury_report_has_game_statuses` | - | The team's injury report of that week gives a player a game status (`Out`, `Doubtful` or `Questionable`). For a game not yet played it is false until such a report is out, and also when the report lists nobody, which the table cannot tell apart |
| `projected_starting_qb_id` | - | The quarterback projected to start, chosen before kickoff: the highest-ranked quarterback on the game's offensive depth chart who is a candidate in `player_game_features`, with those ruled `Out` or `Doubtful`, and in 2016 those with another roster status, put last; empty when the chart lists no such quarterback |
| `is_projected_qb_change` | - | `projected_starting_qb_id` is not the quarterback who started the team's previous game, which for its first game of a season is its last game of the season before: a playoff game for a playoff team, else a last regular-season game in which a team out of the playoffs may rest its starter. So it is true far more often on first games than on later games, as the starter does change more often then (`docs/DATA_VERIFICATION.md` Section 3.4); empty when either is unknown |
| `projected_qb_prior_starts` | l16 | Starts in the projected quarterback's last 16 games as a quarterback, his games in `player_game` with a `roster_position` of `QB` or a pass thrown; 0 without a projected quarterback |
| `projected_qb_pass_epa_per_dropback` | l8 | His passing EPA over his dropbacks, in his last 8 games as a quarterback |
| `projected_qb_rush_yards_per_game` | l8 | His rushing yards a game, in his last 8 games as a quarterback |
| `projected_qb_sack_rate` | l8 | His sack rate (`player_game`), in those games |
| `projected_qb_interception_rate` | l8 | His interceptions over his pass attempts, in those games |
| `team_regular_qb_pass_epa_per_dropback` | l16 | The team's overall passing EPA over dropbacks across its last 16 played games before kickoff |
| `team_projected_qb_epa_gap` | - | `projected_qb_pass_epa_per_dropback_l8` minus `team_regular_qb_pass_epa_per_dropback_l16` |
| `ol_starters_out_or_doubtful_count` | - | Count of listed `depth_rank = 1` offensive line starters ruled `Out`, `Doubtful`, or pre-kickoff `INACTIVE` |
| `off_prior_games` | l3 l8 season | The games the team's windows hold: up to 3, up to 8, and its played games of the season |
| `off_plays_per_game` | l3 l8 season | Plays a game |
| `off_neutral_pass_rate` | l3 l8 season | Passes over plays, in neutral game script |
| `off_neutral_seconds_per_play` | l8 | Average seconds elapsed between consecutive plays by the offense in neutral game script |
| `off_pass_rate_over_expected` | l3 l8 season | Play-by-play's `pass` (1 on a pass, a sack or a scramble) minus its `xpass` (the chance its model gave of one), added up over the plays that have both, over those plays: the share of plays the team dropped back on less the share expected, from -1 to 1. Two-point tries are left out; they have no `xpass` |
| `off_dropbacks_per_game` | l3 l8 season | Dropbacks a game |
| `off_carries_per_game` | l3 l8 season | Carries a game |
| `off_redzone_plays_per_game` | l3 l8 season | Plays in the red zone a game |
| `off_goalline_plays_per_game` | l3 l8 season | Plays at the goal line a game |
| `off_epa_per_play` | l3 l8 season | EPA per play: each game's average, averaged over the games |
| `off_pass_epa_per_dropback` | l3 l8 season | Passing EPA over dropbacks |
| `off_rush_epa_per_carry` | l3 l8 season | Rushing EPA (`team_game.rushing_epa`) over carries |
| `off_points_per_game` | l3 l8 season | Points scored a game, by offense, defense and special teams |
| `off_sack_rate_suffered` | l3 l8 season | Sack rate: sacks suffered over pass attempts plus sacks suffered (`team_game`) |
| `off_qb_hit_rate` | l8 | Quarterback hits suffered over dropbacks |
| `off_interception_rate_thrown` | l3 l8 season | Interceptions thrown over pass attempts |
| `off_turnovers_per_game` | l3 l8 season | Turnovers a game |
| `def_draftkings_dst_points_per_game` | l3 l8 season | DraftKings DST points a game |
| `def_points_allowed_excluding_offense_per_game` | l3 l8 season | Points allowed a game, as DraftKings counts them against a defense (`team_game.points_allowed_excluding_offense`) |
| `def_sacks_per_game` | l3 l8 season | Sacks a game (`team_game.team_def_sacks`, team sacks included) |
| `def_sack_rate_forced` | l3 l8 season | Sacks (`team_game.team_def_sacks`) over the opponent's pass attempts plus sacks suffered |
| `def_interceptions_per_game` | l3 l8 season | Interceptions a game |
| `def_fumble_recoveries_per_game` | l3 l8 season | Opponent fumbles recovered a game (`team_game.fumble_recovery_opp`) |
| `def_takeaways_per_game` | l3 l8 season | Interceptions plus opponent fumbles recovered, a game, so at each window `def_interceptions_per_game` plus `def_fumble_recoveries_per_game` of that window |
| `def_td_and_safety_events_per_game` | l16 | Touchdowns a DraftKings DST scores (defensive, fumble-return, and kick or punt return) plus safeties, a game |
| `def_epa_per_play_allowed` | l3 l8 season | The opponent's EPA per play: each game's average, averaged over the games |
| `def_pass_epa_allowed_per_dropback` | l3 l8 season | The opponent's passing EPA over its dropbacks |
| `def_rush_epa_allowed_per_carry` | l3 l8 season | The opponent's rushing EPA over its carries |
| `def_redzone_td_rate_allowed` | l3 l8 season | The opponent's plays in the red zone with a touchdown over its plays in the red zone |
| `def_pass_rate_over_expected_faced` | l8 | The opponent's pass rate over expected faced by the defense (`pass` minus `xpass` over plays that have both, from -1 to 1) |
| `def_pfr_linebacker_safety_yards_allowed` | l8 | Pro Football Reference receiving yards allowed a game by the defense's linebackers and safeties (2018+) |
| `def_ftn_blitz_rate` | l8 | Share of FTN-charted dropbacks on which the defense sent five or more pass rushers (2022+) |
| `def_ftn_box_defenders` | l8 | Average FTN-charted defenders in the box on scrimmage plays faced by the defense (2022+) |
| `def_pfr_pressure_rate` | l8 | Pro Football Reference defensive pressures forced over opposing dropbacks (2018+) |
| `def_qb_draftkings_points_allowed_per_game` | l8 season | DraftKings points of the opposing quarterbacks a game. In every `def_qb_`, `def_rb_`, `def_wr_` and `def_te_` row, an opposing player is classed by his `roster_position`, or by his `snap_count_position` where that is empty, as in 2015 |
| `def_rb_draftkings_points_allowed_per_game` | l8 season | DraftKings points of the opposing running backs a game |
| `def_rb_rushing_yards_allowed_per_game` | l8 season | Rushing yards of the opposing running backs a game |
| `def_rb_targets_allowed_per_game` | l8 season | Targets of the opposing running backs a game |
| `def_wr_draftkings_points_allowed_per_game` | l8 season | DraftKings points of the opposing wide receivers a game |
| `def_wr_targets_allowed_per_game` | l8 season | Targets of the opposing wide receivers a game |
| `def_te_draftkings_points_allowed_per_game` | l8 season | DraftKings points of the opposing tight ends a game |
| `def_te_targets_allowed_per_game` | l8 season | Targets of the opposing tight ends a game |
| `opponent_off_plays_per_game` | l8 | The opponent's `off_plays_per_game_l8` |
| `opponent_off_neutral_seconds_per_play` | l8 | The opponent's `off_neutral_seconds_per_play_l8` |
| `opponent_off_dropbacks_per_game` | l8 | The opponent's `off_dropbacks_per_game_l8` |
| `opponent_off_sack_rate_suffered` | l8 | The opponent's `off_sack_rate_suffered_l8` |
| `opponent_off_qb_hit_rate` | l8 | The opponent's `off_qb_hit_rate_l8` |
| `opponent_off_interception_rate_thrown` | l8 | The opponent's `off_interception_rate_thrown_l8` |
| `opponent_off_turnovers_per_game` | l8 | The opponent's `off_turnovers_per_game_l8` |
| `opponent_is_projected_qb_change` | - | The opponent's `is_projected_qb_change` |
| `opponent_projected_qb_sack_rate` | l8 | The opponent's `projected_qb_sack_rate_l8` |
| `opponent_projected_qb_interception_rate` | l8 | The opponent's `projected_qb_interception_rate_l8` |
| `opponent_edge_or_dl_starters_out_count` | - | Count of the opponent's listed `depth_rank = 1` edge and defensive line starters ruled `Out`, `Doubtful`, or pre-kickoff `INACTIVE` |
| `opponent_cb_starters_out_count` | - | Count of the opponent's listed `depth_rank = 1` cornerback starters ruled `Out`, `Doubtful`, or pre-kickoff `INACTIVE` |
| `combined_neutral_seconds_per_play` | l8 | Mean of `off_neutral_seconds_per_play_l8` and `opponent_off_neutral_seconds_per_play_l8` |
| `realized_dst_sacks` | - | Sacks (`team_game.team_def_sacks`) |
| `realized_dst_interceptions` | - | Interceptions |
| `realized_dst_fumble_recoveries` | - | Opponent fumbles recovered |
| `realized_dst_safeties` | - | Safeties |
| `realized_dst_touchdowns` | - | Touchdowns a DraftKings DST scores: defensive, fumble-return, and kick or punt return |
| `realized_dst_blocked_kicks` | - | Punts, extra points and field goals blocked |
| `realized_dst_two_point_returns` | - | Two-point tries the defense returned for two points (`team_game.def_2pt_made`) |
| `realized_points_allowed_excluding_offense` | - | Points allowed, as DraftKings counts them against a defense |
| `realized_draftkings_dst_points` | - | DraftKings DST points |

### Columns of `player_game_features`

| Column | Windows | Meaning |
|---|---|---|
| `game_id` | - | The game |
| `gsis_id` | - | The player |
| `full_name` | - | His name in `silver.player`, else on the game's depth chart; empty when neither names him |
| `season` | - | The game's season |
| `week` | - | The game's week |
| `game_type` | - | The game's type, as in `team_game_features` |
| `kickoff_utc` | - | Kickoff time in UTC |
| `team` | - | The team he is a candidate for |
| `opponent` | - | The other team in the game |
| `is_played` | - | The game has a final score |
| `classic_position` | - | `QB`, `RB`, `WR` or `TE`: his `roster_position` that week where it is one of them, else his slot on the game's offensive depth chart (`FB` and `HB` count as `RB`, and `LWR`, `RWR` and `SWR` as `WR`) |
| `age_years` | - | Years from his birth date to the game day, to two decimals; empty without a birth date |
| `seasons_since_rookie` | - | The season minus his rookie season, at least 0; empty without a rookie season |
| `draft_round` | - | His draft round; empty if he was not drafted |
| `draft_pick` | - | His overall draft pick; empty if he was not drafted |
| `player_weight_pounds` | - | His listed weight in pounds from `silver.player` |
| `on_active_roster` | - | That week's roster lists him for the team as `ACT` or `INA` |
| `report_status` | - | His game status on that week's injury report: `Questionable`, `Doubtful`, `Out` or `Note`, and empty when it lists none |
| `practice_status` | - | His practice participation on that report, such as `Limited Participation in Practice` |
| `is_resting_veteran` | - | The report gives `Not injury related - resting player` as his practice injury |
| `injury_report_has_game_statuses` | - | His team's, as in `team_game_features` |
| `injury_category` | - | Anatomical injury category derived from `report_primary_injury` and `practice_primary_injury` (`none`, `illness_rest`, `concussion`, `soft_tissue_lower`, `joint_lower`, `upper_body`, or `other`) |
| `is_injured_reserve_designated_return` | - | True when `player_week_availability.status_description_abbr = 'R48'` (designated to return from injured reserve) |
| `is_injured_reserve` | - | True when `player_week_availability.status_description_abbr` is `'R01'` or `'R48'` (on or designated to return from injured reserve) |
| `is_gameday_inactive` | - | True when `gameday_status = 'INACTIVE'` and `gameday_status_published_utc < kickoff_utc` |
| `wednesday_practice_status` | - | Latest causal Wednesday practice status from `bronze/intake/injury_trajectory` (`captured_at_utc < kickoff_utc`) |
| `thursday_practice_status` | - | Latest causal Thursday practice status from `bronze/intake/injury_trajectory` (`captured_at_utc < kickoff_utc`) |
| `friday_practice_status` | - | Latest causal Friday practice status from `bronze/intake/injury_trajectory` (`captured_at_utc < kickoff_utc`) |
| `practice_trajectory_score` | - | Numeric practice progression from earliest to latest captured day (`-2` to `+2`; `0` when fewer than two days or only full/no change) |
| `played_on_injury_report_last_week` | - | True when he played in his previous candidate game while carrying an injury report entry or non-full practice status |
| `missed_previous_game_with_injury` | - | True when he missed his previous candidate game while carrying an injury status or injured-reserve designation |
| `games_since_last_injury_absence` | - | Candidate games elapsed since his most recent `missed_previous_game_with_injury` |
| `team_active_offense_candidates` | - | Count of available skill candidates on his team in that game |
| `position_active_candidates` | - | Count of available skill candidates at his `classic_position` on his team in that game |
| `depth_source_kind` | - | The chart that lists him: `weekly` (2016 to 2024) or `snapshot` (2025 on); empty when the game's offensive chart lists him at no skill slot |
| `position_order_rank` | - | His place among the team's candidates at his `classic_position`: by his best depth rank at a skill slot on that chart (1 for the first; those it does not list last), then a listed fullback after the others, then by `offense_snap_share_l8` (highest first, none last), then by `gsis_id` |
| `is_listed_starter` | - | The chart lists him, and he is first at his `classic_position` by `position_order_rank`, or among the first three at `WR`: at most one quarterback, running back and tight end and three receivers a team-game, in both kinds of chart, and fewer where the chart lists fewer candidates at a position, as on 44 of the 4,952 played team-games with a weekly chart and on none with a snapshot (measured on a build from the core layer of 26 Nov 2026). A starter ruled `Out` or `Doubtful` still counts, and `higher_ranked_teammate_out_or_doubtful` is then true for the players behind him |
| `available_position_order_rank` | - | His `position_order_rank` recomputed among available candidates (on the active roster and not ruled `Out` or `Doubtful`), putting unavailable candidates after available ones |
| `is_available_listed_starter` | - | He is available and sits within the team's starting slots at his `classic_position` by `available_position_order_rank` (top 1 for QB/RB/TE, top 3 for WR) |
| `is_newly_promoted_starter` | - | `is_available_listed_starter` is true in this game and was false in his team's previous game |
| `is_projected_starting_qb` | - | He is the team's `projected_starting_qb_id` |
| `higher_ranked_teammate_out_or_doubtful` | - | A candidate ahead of him in `position_order_rank` is ruled `Out` or `Doubtful` |
| `consecutive_team_games_missed` | - | The team's played games since his last offensive game for it; 0 when his last offensive game was for another team, or he has none |
| `team_vacated_target_share` | l4 | The absent teammates' shares of the team's targets: each one's average over the team's last 4 played games, a game he did not play counting 0, added up |
| `team_vacated_air_yards_share` | l4 | The same with their shares of the team's air yards |
| `team_vacated_carry_share` | l4 | The same with their shares of the team's carries |
| `same_position_vacated_snap_share` | l4 | The same with their shares of the team's offensive snaps, counting only the absent teammates at his `classic_position`, over the same sum for every player at that position in those games, him included: the share of the position's snaps that the absent teammates took, from 0 to 1. Each player is classed in his offensive games among them by his `roster_position` where it is one of the four, else by his slot on the game's offensive depth chart, else by his `snap_count_position` |
| `same_position_returning_carry_share` | - | Sum (capped at 1) of prior `team_carry_share_l8` among available same-position teammates returning after missing two or more consecutive team games |
| `same_position_returning_snap_share` | - | Normalized share (in `[0, 1]`) of prior `offense_snap_share_l8` among available same-position teammates returning after missing two or more consecutive team games |
| `same_position_returning_target_share` | - | Sum (capped at 1) of prior `receiving_target_share_l8` among available same-position teammates returning after missing two or more consecutive team games |
| `renormalized_vacated_carry_share_gain` | - | Expected carry-share gain when same-position teammates are absent, reallocating vacated carries proportionally to available teammates' prior `team_carry_share_l8` |
| `prior_offense_games` | l3 l8 season | The offensive games his windows hold: up to 3, up to 8, and his offensive games of the season |
| `prior_candidate_played_offense_rate` | l8 | Of his last 8 played games as a candidate in this table, the share that were offensive games for him, with an offensive snap, a pass attempt, a sack, a carry or a target |
| `offense_snaps` | l1 l3 l8 season ewma | Offensive snaps a game (`player_game.offense_snaps`, 0 for a game without a snap count) |
| `offense_snap_share` | l1 l3 l8 season ewma | His share of his team's offensive snaps a game (`player_game.offense_pct`, 0 for a game without a snap count) |
| `pass_attempts` | l1 l3 l8 season ewma | Pass attempts a game |
| `completions` | l1 l3 l8 season ewma | Completions a game |
| `completion_rate` | l8 | Completions over pass attempts |
| `passing_yards` | l1 l3 l8 season ewma | Passing yards a game |
| `yards_per_attempt` | l8 | Passing yards over pass attempts |
| `passing_tds` | l1 l3 l8 season ewma | Passing touchdowns a game |
| `passing_interceptions` | l1 l3 l8 season ewma | Interceptions thrown a game |
| `passing_air_yards` | l1 l3 l8 season ewma | Air yards of his pass attempts a game |
| `passing_epa_per_dropback` | l8 | Passing EPA over dropbacks |
| `completion_rate_over_expected` | l8 | Upstream's completion percentage over expected (`passing_cpoe`: a game's completion rate less the rate its model expected, in percentage points) over 100, times pass attempts, over pass attempts, so from -1 to 1 where `completion_rate` runs from 0 to 1 |
| `carries` | l1 l3 l8 season ewma | Carries a game |
| `team_carry_share` | l1 l3 l8 season ewma | His share of his team's carries a game (0 when the team had none) |
| `rushing_yards` | l1 l3 l8 season ewma | Rushing yards a game |
| `yards_per_carry` | l8 | Rushing yards over carries |
| `rushing_tds` | l1 l3 l8 season ewma | Rushing touchdowns a game |
| `rushing_epa_per_carry` | l8 | Rushing EPA over carries |
| `targets` | l1 l3 l8 season ewma | Targets a game |
| `receiving_target_share` | l1 l3 l8 season ewma | His share of his team's targets a game (`player_game.target_share`, 0 when empty) |
| `receptions` | l1 l3 l8 season ewma | Receptions a game |
| `catch_rate` | l8 | Receptions over targets |
| `receiving_yards` | l1 l3 l8 season ewma | Receiving yards a game |
| `yards_per_target` | l8 | Receiving yards over targets |
| `air_yards_share` | l1 l3 l8 season ewma | His share of his team's air yards a game (`player_game.air_yards_share`, 0 when empty) |
| `weighted_opportunity_rating` | l1 l3 l8 season ewma | Upstream's `wopr` a game, 1.5 times his target share plus 0.7 times his air-yards share (0 when empty), so at each window 1.5 times `receiving_target_share` plus 0.7 times `air_yards_share` of that window |
| `receiving_tds` | l1 l3 l8 season ewma | Receiving touchdowns a game |
| `receiving_epa_per_target` | l8 | Receiving EPA over targets |
| `redzone_pass_attempts` | l8 | Pass attempts in the red zone a game |
| `inside_10_pass_attempts` | l8 | Pass attempts from the opponent's 10 or closer a game |
| `redzone_carries` | l8 | Carries in the red zone a game |
| `goalline_carries` | l8 | Carries at the goal line a game |
| `redzone_targets` | l8 | Targets in the red zone a game |
| `inside_10_targets` | l8 | Targets from the opponent's 10 or closer a game |
| `endzone_target_share` | l8 | His end-zone targets over his team's end-zone targets |
| `average_depth_of_target` | l8 | Average air yards per target |
| `team_redzone_opportunity_share` | l8 | His red-zone carries and targets over his team's red-zone pass attempts and carries |
| `ftn_first_read_target_share` | l8 | Share of his FTN-charted read targets that were the quarterback's first read (2022+) |
| `ftn_checkdown_target_rate` | l8 | Share of his FTN-charted read targets thrown as checkdowns (2022+) |
| `ftn_screen_target_rate` | l8 | Share of his FTN-charted targets thrown as screens (2022+) |
| `ftn_qb_interception_worthy_rate` | l8 | Share of his FTN-charted pass attempts flagged as interception-worthy (2022+) |
| `ftn_qb_sneaks_per_game` | l8 | FTN-charted quarterback sneaks a game (2022+) |
| `pbp_opportunity_points` | l3 l8 ewma | Causal play-by-play expected DraftKings points from carries, targets, air yards, and end-zone/red-zone looks across games kicking off before the game |
| `pbp_expected_tds` | l8 | Causal play-by-play expected rushing and receiving touchdowns a game |
| `pbp_expected_receptions` | l8 | Causal play-by-play expected receptions a game |
| `draftkings_points_over_pbp_opportunity` | l8 | Realized DraftKings offense points minus `pbp_opportunity_points`, a game |
| `prior_games_with_ngs_passing` | l8 | Of his last 8 offensive games, how many have Next Gen Stats' passing aggressiveness: the games `ngs_passing_aggressiveness_l8` averages |
| `ngs_passing_aggressiveness` | l8 | Next Gen Stats' share of his passes thrown into tight coverage, a game |
| `prior_games_with_ngs_rushing` | l8 | Of his last 8 offensive games, how many have Next Gen Stats' rushing yards over expected, which start in 2018: the games `ngs_rushing_yards_over_expected_per_carry_l8` averages |
| `ngs_rushing_yards_over_expected_per_carry` | l8 | Next Gen Stats' rushing yards over expected per carry, a game |
| `prior_games_with_ngs_receiving` | l8 | Of his last 8 offensive games, how many have Next Gen Stats' receiving separation: the games `ngs_receiving_separation_yards_l8` averages |
| `ngs_receiving_separation_yards` | l8 | Next Gen Stats' average yards between him and the nearest defender at the catch or incompletion, a game |
| `ngs_yards_after_catch_over_expected` | l8 | Next Gen Stats' average yards after the catch over expected, a game. It can rest on fewer games than `prior_games_with_ngs_receiving_l8` counts, as a few Next Gen Stats receiving games have a separation but no yards after the catch over expected |
| `prior_games_with_pfr_passing` | l8 | Of his last 8 offensive games, how many have Pro Football Reference's pressure rate, which starts in 2018: the games `pfr_passing_pressure_rate_l8` averages |
| `pfr_passing_pressure_rate` | l8 | Pro Football Reference's times pressured over its dropbacks (pass attempts, spikes included, sacks and scrambles), a game |
| `prior_games_with_pfr_rushing` | l8 | Of his last 8 offensive games, how many have Pro Football Reference's yards after contact per carry, which start in 2018: the games `pfr_rushing_yards_after_contact_per_carry_l8` averages |
| `pfr_rushing_yards_after_contact_per_carry` | l8 | Pro Football Reference's yards after contact per carry, a game |
| `prior_games_with_pfr_receiving` | l8 | Of his last 8 offensive games, how many have Pro Football Reference's drop rate, which starts in 2018: the games `pfr_receiving_drop_rate_l8` averages |
| `pfr_receiving_drop_rate` | l8 | Pro Football Reference's drops per target, a game |
| `draftkings_offense_points` | l1 l3 l8 season ewma | DraftKings Classic offense points a game |
| `draftkings_offense_points_standard_deviation` | l8 | The sample standard deviation of his DraftKings points over his last 8 offensive games |
| `draftkings_offense_points_max` | l8 | His most DraftKings points in one of his last 8 offensive games |
| `hit_300_passing_yards_rate` | l16 | The share of his last 16 offensive games with 300 or more passing yards, DraftKings' bonus line |
| `hit_100_rushing_yards_rate` | l16 | The share of his last 16 offensive games with 100 or more rushing yards |
| `hit_100_receiving_yards_rate` | l16 | The share of his last 16 offensive games with 100 or more receiving yards |
| `is_designated_home` | - | His team's, as in `team_game_features` |
| `is_neutral_site` | - | His team's, as in `team_game_features` |
| `is_division_game` | - | His team's, as in `team_game_features` |
| `roof_type` | - | His team's, as in `team_game_features` |
| `surface` | - | His team's, as in `team_game_features` |
| `team_rest_days` | - | His team's, as in `team_game_features` |
| `rest_days_advantage` | - | His team's, as in `team_game_features` |
| `is_dome` | - | His team's, as in `team_game_features` |
| `temperature_fahrenheit` | - | His team's, as in `team_game_features` |
| `wind_speed_mph` | - | His team's, as in `team_game_features` |
| `wind_gust_mph` | - | His team's, as in `team_game_features` |
| `precipitation_probability` | - | His team's, as in `team_game_features` |
| `is_projected_qb_change` | - | His team's, as in `team_game_features` |
| `projected_qb_pass_epa_per_dropback` | l8 | His team's, as in `team_game_features` |
| `team_regular_qb_pass_epa_per_dropback` | l16 | His team's, as in `team_game_features` |
| `team_projected_qb_epa_gap` | - | His team's, as in `team_game_features` |
| `ol_starters_out_or_doubtful_count` | - | His team's, as in `team_game_features` |
| `opponent_edge_or_dl_starters_out_count` | - | His team's, as in `team_game_features` |
| `opponent_cb_starters_out_count` | - | His team's, as in `team_game_features` |
| `combined_neutral_seconds_per_play` | l8 | His game's `combined_neutral_seconds_per_play_l8`, as in `team_game_features` |
| `team_off_plays_per_game` | l8 | His team's `off_plays_per_game_l8` |
| `team_off_neutral_pass_rate` | l8 | His team's `off_neutral_pass_rate_l8` |
| `team_off_neutral_seconds_per_play` | l8 | His team's `off_neutral_seconds_per_play_l8` |
| `team_off_pass_rate_over_expected` | l8 | His team's `off_pass_rate_over_expected_l8` |
| `team_off_goalline_plays_per_game` | l8 | His team's `off_goalline_plays_per_game_l8` |
| `team_off_pass_epa_per_dropback` | l8 | His team's `off_pass_epa_per_dropback_l8` |
| `opponent_def_epa_per_play_allowed` | l8 | The opponent's `def_epa_per_play_allowed_l8` |
| `opponent_def_pass_epa_allowed_per_dropback` | l8 | The opponent's `def_pass_epa_allowed_per_dropback_l8` |
| `opponent_def_rush_epa_allowed_per_carry` | l8 | The opponent's `def_rush_epa_allowed_per_carry_l8` |
| `opponent_def_sack_rate_forced` | l8 | The opponent's `def_sack_rate_forced_l8` |
| `opponent_def_pass_rate_over_expected_faced` | l8 | The opponent's `def_pass_rate_over_expected_faced_l8` |
| `opponent_def_pfr_linebacker_safety_yards_allowed` | l8 | The opponent's `def_pfr_linebacker_safety_yards_allowed_l8` |
| `opponent_def_ftn_blitz_rate` | l8 | The opponent's `def_ftn_blitz_rate_l8` |
| `opponent_def_ftn_box_defenders` | l8 | The opponent's `def_ftn_box_defenders_l8` |
| `opponent_def_pfr_pressure_rate` | l8 | The opponent's `def_pfr_pressure_rate_l8` |
| `opponent_def_same_position_draftkings_points_allowed_per_game` | l8 | The opponent's DraftKings points allowed a game at his `classic_position`: its `def_qb_draftkings_points_allowed_per_game_l8` for a quarterback, and so on |
| `opponent_def_same_position_targets_allowed_per_game` | l8 | The opponent's targets allowed a game at his `classic_position`: its `def_rb_targets_allowed_per_game_l8` for a running back, `def_wr_targets_allowed_per_game_l8` for a receiver and `def_te_targets_allowed_per_game_l8` for a tight end; empty for a quarterback, whose matchup `opponent_def_pass_epa_allowed_per_dropback_l8` gives |
| `opponent_def_rb_rushing_yards_allowed_per_game` | l8 | The opponent's `def_rb_rushing_yards_allowed_per_game_l8`, at every position |
| `in_player_game` | - | He has a `player_game` row in the game: a stat line or a snap |
| `realized_played_offense_snap` | - | He took an offensive snap by the snap counts: false when they give him no offensive snap or have no snap count of his for the game, even if he has a pass attempt, a carry or a target |
| `realized_offense_snaps` | - | Offensive snaps, 0 for a game without a snap count |
| `realized_offense_snap_share` | - | His share of his team's offensive snaps, 0 for a game without a snap count |
| `realized_pass_attempts` | - | Pass attempts |
| `realized_completions` | - | Completions |
| `realized_passing_yards` | - | Passing yards |
| `realized_passing_tds` | - | Passing touchdowns |
| `realized_passing_interceptions` | - | Interceptions thrown |
| `realized_carries` | - | Carries |
| `realized_rushing_yards` | - | Rushing yards |
| `realized_rushing_tds` | - | Rushing touchdowns |
| `realized_targets` | - | Targets |
| `realized_receptions` | - | Receptions |
| `realized_receiving_yards` | - | Receiving yards |
| `realized_receiving_tds` | - | Receiving touchdowns |
| `realized_fumbles_lost_total` | - | Fumbles lost |
| `realized_two_point_conversions` | - | Passing, rushing and receiving two-point conversions |
| `realized_return_and_offensive_fumble_recovery_tds` | - | Special-teams touchdowns, such as kick and punt returns, plus touchdowns on recoveries of his own team's fumbles |
| `realized_hit_300_passing_yards` | - | 300 or more passing yards |
| `realized_hit_100_rushing_yards` | - | 100 or more rushing yards |
| `realized_hit_100_receiving_yards` | - | 100 or more receiving yards |
| `realized_draftkings_offense_points` | - | DraftKings Classic offense points |

## Gold projection tables (`data/gold/projections/`)

`gold build projections` reads `data/gold/features/`, `catalog/draftkings.yml`, and, when present, the game-day roster flags of `data/silver/dfs/dfs_pregame_roster.parquet` and pre-kickoff weather readings of `data/silver/dfs/dfs_weather.parquet` (`minutes_from_start <= 0` and `reading_kind IN ('pre_kickoff', 'at_kickoff')`), staying strictly pure-fundamental and Vegas-free (no betting lines, no `ffopportunity` columns, no vendor projections, no player prop lines, and no DFS salaries). It writes two strictly pre-kickoff 4-week block walk-forward stacked DraftKings Classic projection tables covering `2018+` played games and all unplayed next-game rows (`2016–2017` serve strictly as initial training warm-up), exposed under the `gold` schema in `connect_lake`, `query`, and `profile`. Every column passes `catalog/vocabulary.yml` strict `projections` schema audit with zero baseline exceptions.

### Columns of `team_game_projections` (`key: game_id, team`)

| Column | Type | Meaning |
|---|---|---|
| `projection_run_id` | `VARCHAR` | Content-addressed identifier of the projection inputs, code, and DraftKings rules |
| `model_id` | `VARCHAR` | Projection model identifier (`classic_walk_forward_component_stack_v2`) |
| `projection_as_of_utc` | `TIMESTAMPTZ` | UTC time by which the row's roster information was known: one second before its own kickoff when its team-game used effective game-day roster flags, else the week's earliest kickoff less one second (played) or the build time (still to kick off) |
| `game_id` | `VARCHAR` | Schedule game identifier |
| `team` | `VARCHAR` | Current 32-team franchise code |
| `opponent` | `VARCHAR` | Opposing franchise code |
| `season` | `INTEGER` | NFL season |
| `week` | `INTEGER` | Schedule week (postseason continues consecutively) |
| `game_type` | `VARCHAR` | `REG`, `WC`, `DIV`, `CON`, or `SB` |
| `kickoff_utc` | `TIMESTAMPTZ` | Game kickoff time in UTC |
| `is_designated_home` | `BOOLEAN` | Whether the team is the designated home team |
| `pool_entity_type` | `VARCHAR` | Constant `'DST'` for DraftKings pool alignment |
| `has_final_injury_report` | `BOOLEAN` | Whether the team's injury report for the week lists game statuses |
| `projected_team_plays` | `DOUBLE` | Stacked walk-forward expected team offensive plays (`dropbacks + carries`) |
| `projected_team_pass_rate` | `DOUBLE` | Expected offensive pass rate (`dropbacks / plays`) |
| `projected_team_pass_rate_over_expected` | `DOUBLE` | Expected pass rate over expected |
| `projected_team_seconds_per_play` | `DOUBLE` | Expected seconds per play |
| `projected_team_pass_attempts` | `DOUBLE` | Derived team pass attempts (`plays * pass_rate * (1 - sack_rate)`) |
| `projected_team_pass_yards_per_attempt` | `DOUBLE` | Expected passing yards per attempt |
| `projected_team_pass_td_rate` | `DOUBLE` | Expected passing touchdown rate per attempt |
| `projected_team_interception_rate` | `DOUBLE` | Expected interception rate per attempt |
| `projected_team_sack_rate` | `DOUBLE` | Expected sack rate per dropback |
| `projected_team_carries` | `DOUBLE` | Derived team carries (`plays * (1 - pass_rate)`) |
| `projected_team_rush_yards_per_carry` | `DOUBLE` | Expected rushing yards per carry |
| `projected_team_rush_td_rate` | `DOUBLE` | Expected rushing touchdown rate per carry |
| `projected_team_pass_epa` | `DOUBLE` | Expected passing EPA per dropback |
| `projected_team_rushing_epa_per_carry` | `DOUBLE` | Expected rushing EPA per carry |
| `projected_team_fumble_lost_rate` | `DOUBLE` | Expected fumbles lost per play |
| `projected_team_points` | `DOUBLE` | Vegas-free expected team points scored |
| `projected_opponent_points` | `DOUBLE` | Symmetrized opponent expected team points (`== opp.projected_team_points`) |
| `projected_qb_out_team_plays_delta` | `DOUBLE` | Counterfactual team plays shift if `QB1` sits (`0.0` when `QB1` availability is unambiguous) |
| `projected_qb_out_team_pass_rate_delta` | `DOUBLE` | Counterfactual team pass rate shift if `QB1` sits |
| `projected_qb_out_team_passing_epa_delta` | `DOUBLE` | Counterfactual team passing EPA shift if `QB1` sits |
| `projected_qb_out_team_sack_rate_delta` | `DOUBLE` | Counterfactual team sack rate shift if `QB1` sits |
| `projected_qb_out_team_interception_rate_delta` | `DOUBLE` | Counterfactual team interception rate shift if `QB1` sits |
| `projected_qb_out_team_offense_points_delta` | `DOUBLE` | Counterfactual team offense points shift if `QB1` sits |
| `projected_team_skill_draftkings_points` | `DOUBLE` | Sum of `projected_draftkings_offense_points` across the team's candidates |
| `projected_before_inactives_team_skill_draftkings_points` | `DOUBLE` | Sum of `projected_before_inactives_draftkings_offense_points` across the team's candidates |
| `projected_dst_sacks` | `DOUBLE` | Expected DraftKings DST sacks |
| `projected_dst_interceptions` | `DOUBLE` | Expected DraftKings DST interceptions |
| `projected_dst_fumble_recoveries` | `DOUBLE` | Expected DraftKings DST fumble recoveries |
| `projected_dst_touchdowns` | `DOUBLE` | Expected DraftKings DST defensive and return touchdowns |
| `projected_dst_safeties` | `DOUBLE` | Expected DraftKings DST safeties |
| `projected_dst_points_allowed` | `DOUBLE` | Expected points allowed excluding defensive TDs and safeties |
| `projected_dst_points_allowed_standard_deviation` | `DOUBLE` | Walk-forward OOS residual standard deviation of points allowed |
| `projected_draftkings_dst_points` | `DOUBLE` | Analytical expected DraftKings Classic DST points via points-allowed bracket integration over `catalog/draftkings.yml` |
| `projected_draftkings_dst_points_p10` | `DOUBLE` | 10th percentile DST points |
| `projected_draftkings_dst_points_p25` | `DOUBLE` | 25th percentile DST points |
| `projected_draftkings_dst_points_p50` | `DOUBLE` | 50th percentile DST points |
| `projected_draftkings_dst_points_p75` | `DOUBLE` | 75th percentile DST points |
| `projected_draftkings_dst_points_p90` | `DOUBLE` | 90th percentile DST points |
| `projected_draftkings_dst_points_p95` | `DOUBLE` | 95th percentile DST points |
| `projected_draftkings_dst_points_standard_deviation` | `DOUBLE` | Predictive standard deviation of DST points |

### Columns of `player_game_projections` (`key: game_id, gsis_id`)

| Column | Type | Meaning |
|---|---|---|
| `projection_run_id` | `VARCHAR` | Content-addressed identifier of the projection inputs, code, and DraftKings rules |
| `model_id` | `VARCHAR` | Projection model identifier (`classic_walk_forward_component_stack_v2`) |
| `projection_as_of_utc` | `TIMESTAMPTZ` | UTC time by which the row's roster information was known: one second before its own kickoff when its team-game used effective game-day roster flags, else the week's earliest kickoff less one second (played) or the build time (still to kick off) |
| `game_id` | `VARCHAR` | Schedule game identifier |
| `gsis_id` | `VARCHAR` | Canonical NFL player identifier |
| `full_name` | `VARCHAR` | Player display name from `player_game_features` |
| `team` | `VARCHAR` | Candidate's franchise code |
| `opponent` | `VARCHAR` | Opposing franchise code |
| `classic_position` | `VARCHAR` | `QB`, `RB`, `WR`, or `TE` |
| `season` | `INTEGER` | NFL season |
| `week` | `INTEGER` | Schedule week |
| `game_type` | `VARCHAR` | `REG`, `WC`, `DIV`, `CON`, or `SB` |
| `kickoff_utc` | `TIMESTAMPTZ` | Game kickoff time in UTC |
| `pool_entity_type` | `VARCHAR` | Constant `'PLAYER'` for DraftKings pool alignment |
| `on_active_roster` | `BOOLEAN` | Whether the week's roster lists the player `ACT` or `INA` |
| `report_status` | `VARCHAR` | Pre-kickoff injury game status (`Out`, `Doubtful`, `Questionable`, `Note`, or empty) |
| `has_final_injury_report` | `BOOLEAN` | Whether the team's injury report for the week lists game statuses |
| `is_listed_starter` | `BOOLEAN` | Effective starter flag aligned with `with_inactives` depth re-ranking |
| `is_projected_starting_qb` | `BOOLEAN` | Effective projected starting quarterback aligned with `with_inactives` |
| `projected_plays_offense_probability` | `DOUBLE` | Calibrated monotone-constrained probability of taking an offensive snap (`[0, 1]`; exact `0.0` when `NOT on_active_roster`, `report_status = 'Out'`, or the played game's roster lists the player inactive) |
| `projected_before_inactives_plays_offense_probability` | `DOUBLE` | Counterfactual active probability without the row's own game-day roster flags |
| `projected_injury_drag_multiplier` | `DOUBLE` | Conditional injury performance/snap multiplier in `(0, 1]` |
| `projected_target_share_logit` | `DOUBLE` | Softmax-centered conditional target share logit (`sum(p_active * exp(logit) / denom) == 1.0`) |
| `projected_carry_share_logit` | `DOUBLE` | Softmax-centered conditional carry share logit |
| `projected_air_yards_share` | `DOUBLE` | Normalized team air yards share |
| `projected_air_yards_per_target` | `DOUBLE` | Average depth of target when eligible |
| `projected_yards_after_catch_per_reception` | `DOUBLE` | Expected yards after catch per reception |
| `projected_redzone_target_share` | `DOUBLE` | Normalized team red-zone target share |
| `projected_goalline_carry_share` | `DOUBLE` | Normalized team goal-line carry share |
| `projected_catch_rate` | `DOUBLE` | Conditional reception rate per target |
| `projected_yards_per_target` | `DOUBLE` | Conditional receiving yards per target |
| `projected_receiving_td_per_target` | `DOUBLE` | Conditional receiving touchdown rate per target |
| `projected_yards_per_carry` | `DOUBLE` | Conditional rushing yards per carry |
| `projected_rushing_td_per_carry` | `DOUBLE` | Conditional rushing touchdown rate per carry |
| `projected_qb_rushing_yards_if_plays` | `DOUBLE` | Conditional QB rushing yards (`0.0` for non-QBs) |
| `projected_qb_rushing_touchdown_rate_per_carry` | `DOUBLE` | Conditional QB rushing TD rate per carry (`0.0` for non-QBs) |
| `projected_pass_attempts_share` | `DOUBLE` | Bounded water-filled conditional passing share (`sum(p_active * share) == 1.0`) |
| `projected_yards_per_attempt` | `DOUBLE` | Conditional passing yards per attempt |
| `projected_passing_td_per_attempt` | `DOUBLE` | Conditional passing touchdown rate per attempt |
| `projected_interception_per_attempt` | `DOUBLE` | Conditional interception rate per attempt |
| `projected_fumble_lost_rate` | `DOUBLE` | Conditional fumble lost rate per touch/attempt |
| `projected_two_point_rate` | `DOUBLE` | Conditional two-point conversion rate |
| `projected_special_teams_td_rate` | `DOUBLE` | Conditional return and special teams touchdown rate |
| `projected_hit_300_passing_yards_probability` | `DOUBLE` | Analytical probability of `>= 300` passing yards (`+3` DraftKings bonus) |
| `projected_hit_100_rushing_yards_probability` | `DOUBLE` | Analytical probability of `>= 100` rushing yards (`+3` DraftKings bonus) |
| `projected_hit_100_receiving_yards_probability` | `DOUBLE` | Analytical probability of `>= 100` receiving yards (`+3` DraftKings bonus) |
| `projected_draftkings_offense_points_if_plays` | `DOUBLE` | Analytical conditional expected DraftKings offense points given taking an offensive snap (`>= 0`; exact `0.0` when ineligible) |
| `projected_draftkings_offense_points` | `DOUBLE` | Unconditional expected DraftKings Classic offense points (`projected_plays_offense_probability * projected_draftkings_offense_points_if_plays`) |
| `projected_draftkings_offense_points_p10` | `DOUBLE` | Unconditional 10th percentile (zero-inflated Gamma / empirical residual mixture CDF) |
| `projected_draftkings_offense_points_p25` | `DOUBLE` | Unconditional 25th percentile |
| `projected_draftkings_offense_points_p50` | `DOUBLE` | Unconditional 50th percentile |
| `projected_draftkings_offense_points_p75` | `DOUBLE` | Unconditional 75th percentile |
| `projected_draftkings_offense_points_p90` | `DOUBLE` | Unconditional 90th percentile |
| `projected_draftkings_offense_points_p95` | `DOUBLE` | Unconditional 95th percentile |
| `projected_draftkings_offense_points_standard_deviation` | `DOUBLE` | Unconditional predictive standard deviation via calibrated conditional variance and the law of total variance |
| `projected_before_inactives_draftkings_offense_points` | `DOUBLE` | Counterfactual unconditional projection without the row's own game-day roster flags |
| `projected_before_inactives_draftkings_offense_points_p10` | `DOUBLE` | 10th percentile without the game-day roster flags |
| `projected_before_inactives_draftkings_offense_points_p25` | `DOUBLE` | 25th percentile without the game-day roster flags |
| `projected_before_inactives_draftkings_offense_points_p50` | `DOUBLE` | 50th percentile without the game-day roster flags |
| `projected_before_inactives_draftkings_offense_points_p75` | `DOUBLE` | 75th percentile without the game-day roster flags |
| `projected_before_inactives_draftkings_offense_points_p90` | `DOUBLE` | 90th percentile without the game-day roster flags |
| `projected_before_inactives_draftkings_offense_points_p95` | `DOUBLE` | 95th percentile without the game-day roster flags |
| `projected_before_inactives_draftkings_offense_points_standard_deviation` | `DOUBLE` | Standard deviation without the game-day roster flags |

## Bronze market streams (`data/bronze/markets/`)

Configured in `catalog/streams.yml` and `catalog/watchlist.yml`, captured into `data/bronze/markets/_spool/capture.sqlite` and `_spool/blobs/<sha[:2]>/<sha>.zst`, and compacted atomically per UTC hour by `python -m nfl_lake bronze compact` into Hive-partitioned Zstd Parquet under `data/bronze/markets/<table>/source=<src>/dt=<YYYY-MM-DD>/hr=<HH>/part_<run_id>.parquet` (`bronze_markets.*` in DuckDB with `hive_partitioning=true, union_by_name=true`, plus typed empty fallback views when no Parquet parts exist yet).

### Stream sources

| Source | Endpoints & Base URLs | Rate Limit | NFL-Only Scope & Job Behavior |
|---|---|---|---|
| `bovada` | `GET /football/nfl` (`https://www.bovada.lv/services/sports/event/coupon/events/A/description`, `marketFilterId=all&preMatchOnly=true&lang=en`) | `0.5` req/s (`burst_capacity: 1`) | Prematch NFL coupon. Empty `{}` / `[]` is valid (`complete`, `item_count=0`); non-empty responses validate event list and non-empty `displayGroups`. In `--auto`, shares one fetch when `snapshot` and `depth` are both due. `backfill` is a clean no-op. |
| `kalshi` | `GET /series`, `GET /markets`, `GET /markets/{ticker}/orderbook_fp`, `GET /series/{series_ticker}/markets/{ticker}/candlesticks` (`https://api.elections.kalshi.com/trade-api/v2`) | `2.5` req/s (`burst_capacity: 2`) | `catalog` discovers `category=Sports` series matching `KXNFL*` (excluding `KXMVE*` parlays) + `pinned_series_tickers`. `snapshot` paginates `status=open` markets (`limit=1000`). `depth` fetches `orderbook_fp` up to `max_depth_markets` (`200`). `backfill` fetches incremental `60m` `/candlesticks` (`backfill_lookback_days: 7`) + `status=settled` markets. |
| `polymarket` | Gamma `GET /events` (`https://gamma-api.polymarket.com`), CLOB `POST /books` and `GET /prices-history` (`https://clob.polymarket.com`), Data API `GET /v2/markets` (`https://data-api.polymarket.com`) | `4.0` req/s (`burst_capacity: 4`) | `catalog` / `snapshot` paginate Gamma `tag_slug=nfl`, `active=true`, `closed=false`, `enableOrderBook=true` + pinned events/tokens. `depth` batches `clobTokenIds` in chunks of `50` via `POST /books` (no `If-None-Match` on `POST`). `backfill` fetches `1h` `prices-history` (`fidelity: 60`), `data-api/v2` pinned queries, and `closed=true` Gamma sweeps. |

### Tables of `bronze_markets`

Every `bronze_markets.*` table also exposes the three Hive partition columns `source` (`VARCHAR`), `dt` (`VARCHAR`, `YYYY-MM-DD`), and `hr` (`VARCHAR`, `HH`). All `*_utc` timestamp columns are stored as `pl.Datetime("us", "UTC")` (`TIMESTAMP WITH TIME ZONE` in DuckDB).

#### `bronze_markets.observations`

| Column | DuckDB Type | Meaning |
|---|---|---|
| `observation_id` | `VARCHAR` | Unique observation identifier (`obs_<hex>`) |
| `cycle_id` | `VARCHAR` | Identifier of the capture cycle that emitted the observation |
| `source_name` | `VARCHAR` | Stream source (`bovada`, `kalshi`, `polymarket`) |
| `endpoint_name` | `VARCHAR` | Endpoint key from `catalog/streams.yml` |
| `job_name` | `VARCHAR` | Capture job (`catalog`, `snapshot`, `depth`) |
| `request_url` | `VARCHAR` | Full HTTP request URL |
| `request_key` | `VARCHAR` | Stable validator/state key (URL for `GET`, deterministic hash for batched `POST`) |
| `captured_at_utc` | `TIMESTAMP WITH TIME ZONE` | UTC timestamp when the HTTP response completed |
| `utc_hour` | `VARCHAR` | UTC hour key (`YYYY-MM-DDTHH`) |
| `http_status` | `INTEGER` | HTTP status code (`200`, `304`, etc.) |
| `not_modified` | `BOOLEAN` | True on `304 Not Modified` conditional-GET heartbeats |
| `payload_sha256` | `VARCHAR` | SHA-256 hex digest of raw decompressed payload bytes (`previous_sha256` on `304`) |
| `previous_sha256` | `VARCHAR` | Prior payload SHA-256 recorded for this `(source_name, endpoint_name, request_key)` |
| `wire_bytes` | `BIGINT` | Exact HTTP wire bytes received (`0` on `304`) |
| `raw_byte_length` | `BIGINT` | Decompressed payload byte length (`0` on `304` heartbeats) |
| `elapsed_ms` | `DOUBLE` | Request duration in milliseconds |
| `completeness_status` | `VARCHAR` | `'complete'` or `'partial'` |
| `completeness_detail` | `VARCHAR` | Optional diagnostic detail for partial or empty responses |
| `item_count` | `BIGINT` | Parsed NFL items/events/markets/books count |
| `schema_fingerprint` | `VARCHAR` | Structural JSON schema SHA-256 from `drift.py` |
| `etag` | `VARCHAR` | Response `ETag` validator header |
| `last_modified` | `VARCHAR` | Response `Last-Modified` validator header |

#### `bronze_markets.blobs`

Content-addressed globally across sources by `payload_sha256` (so duplicate payloads such as empty `{}` store one blob row at first sight).

| Column | DuckDB Type | Meaning |
|---|---|---|
| `payload_sha256` | `VARCHAR` | SHA-256 hex digest of raw uncompressed payload bytes |
| `raw_byte_length` | `BIGINT` | Uncompressed payload length in bytes |
| `zstd_byte_length` | `BIGINT` | Zstd-compressed payload length in bytes |
| `first_seen_utc` | `TIMESTAMP WITH TIME ZONE` | UTC timestamp when this digest was first stored |
| `utc_hour` | `VARCHAR` | UTC hour key (`YYYY-MM-DDTHH`) |
| `source_name` | `VARCHAR` | First source that observed this digest |
| `endpoint_name` | `VARCHAR` | First endpoint that observed this digest |
| `payload_zstd` | `BLOB` | Zstd-compressed raw payload bytes |

#### `bronze_markets.cycles`

| Column | DuckDB Type | Meaning |
|---|---|---|
| `cycle_id` | `VARCHAR` | Unique cycle identifier |
| `source_name` | `VARCHAR` | Stream source (`bovada`, `kalshi`, `polymarket`) |
| `job_name` | `VARCHAR` | Capture job (`catalog`, `snapshot`, `depth`, `backfill`) |
| `started_at_utc` | `TIMESTAMP WITH TIME ZONE` | UTC cycle start timestamp |
| `finished_at_utc` | `TIMESTAMP WITH TIME ZONE` | UTC cycle completion timestamp |
| `utc_hour` | `VARCHAR` | UTC hour key (`YYYY-MM-DDTHH`) |
| `cycle_status` | `VARCHAR` | Cycle outcome status |
| `request_count` | `BIGINT` | Total HTTP requests attempted in the cycle |
| `ok_count` | `BIGINT` | Successful `2xx` payload responses |
| `not_modified_count` | `BIGINT` | `304 Not Modified` heartbeats |
| `error_count` | `BIGINT` | Failed requests in the cycle |
| `total_wire_bytes` | `BIGINT` | Sum of HTTP wire bytes received in the cycle |
| `completeness_status` | `VARCHAR` | `'complete'` or `'partial'` |
| `detail` | `VARCHAR` | Optional summary or error detail |

#### `bronze_markets.backfill`

| Column | DuckDB Type | Meaning |
|---|---|---|
| `backfill_id` | `VARCHAR` | Unique backfill record identifier (`bf_<hex>`) |
| `source_name` | `VARCHAR` | Stream source (`kalshi`, `polymarket`) |
| `entity_key` | `VARCHAR` | Market/series/token/event identifier backfilled |
| `endpoint_name` | `VARCHAR` | Endpoint key (`candlesticks`, `markets`, `prices_history`, `data_api_v2`, `events`) |
| `window_start_utc` | `TIMESTAMP WITH TIME ZONE` | Backfill window start in UTC |
| `window_end_utc` | `TIMESTAMP WITH TIME ZONE` | Backfill window end in UTC |
| `captured_at_utc` | `TIMESTAMP WITH TIME ZONE` | UTC capture timestamp |
| `utc_hour` | `VARCHAR` | UTC hour key (`YYYY-MM-DDTHH`) |
| `payload_sha256` | `VARCHAR` | SHA-256 hex digest linking to `bronze_markets.blobs` |
| `completeness_status` | `VARCHAR` | `'complete'` or `'partial'` |
| `item_count` | `BIGINT` | Number of historical points/records returned |
| `cursor_value` | `VARCHAR` | Pagination cursor or lookback watermark |

#### `bronze_markets.dlq`

| Column | DuckDB Type | Meaning |
|---|---|---|
| `dlq_id` | `VARCHAR` | Unique dead-letter record identifier (`dlq_<hex>`) |
| `cycle_id` | `VARCHAR` | Cycle identifier (nullable for transport failures outside a cycle) |
| `source_name` | `VARCHAR` | Stream source |
| `endpoint_name` | `VARCHAR` | Endpoint key |
| `request_url` | `VARCHAR` | Failed request URL |
| `captured_at_utc` | `TIMESTAMP WITH TIME ZONE` | UTC failure timestamp |
| `utc_hour` | `VARCHAR` | UTC hour key (`YYYY-MM-DDTHH`) |
| `error_kind` | `VARCHAR` | Failure category (`http_429`, `http_server_error`, `http_client_error`, `cloudflare_403`, `network_error`, `invalid_json`, `response_too_large`, `gzip_decode_error`) |
| `http_status` | `INTEGER` | HTTP status code when available (nullable) |
| `error_message` | `VARCHAR` | Concise error description |
| `body_snippet` | `VARCHAR` | UTF-8-safe response body snippet capped at `dlq_snippet_bytes` (`2048` bytes) |

#### `bronze_markets.drift`

| Column | DuckDB Type | Meaning |
|---|---|---|
| `drift_id` | `VARCHAR` | Unique schema drift record identifier (`drift_<hex>`) |
| `cycle_id` | `VARCHAR` | Cycle identifier that detected the drift |
| `source_name` | `VARCHAR` | Stream source |
| `endpoint_name` | `VARCHAR` | Endpoint key |
| `detected_at_utc` | `TIMESTAMP WITH TIME ZONE` | UTC detection timestamp |
| `utc_hour` | `VARCHAR` | UTC hour key (`YYYY-MM-DDTHH`) |
| `previous_fingerprint` | `VARCHAR` | Previous structural JSON schema SHA-256 (nullable) |
| `current_fingerprint` | `VARCHAR` | Current structural JSON schema SHA-256 |
| `added_paths_json` | `VARCHAR` | JSON array of newly observed JSON paths |
| `removed_paths_json` | `VARCHAR` | JSON array of missing JSON paths |
| `type_changes_json` | `VARCHAR` | JSON object mapping changed paths to `[previous_types, current_types]` (ignoring nullability oscillation) |

### Silver Markets (`silver.market_*`) and Gold Market Signals (`gold.market_slate_signals`)

- **`silver.market_event`** (`data/silver/markets/market_event.parquet`, key `source_name, source_event_id`): canonical event directory resolving Bovada, Kalshi (`JAC` -> `JAX`, `LAR` -> `LA`), and Polymarket game slugs to `silver.game.game_id` and `kickoff_utc`.
- **`silver.market_quote`** (`data/silver/markets/market_quote/quote_<YYYY-MM-DD>.parquet`, key `source_name, source_market_id, selection_key, captured_at_utc`; `quote_empty.parquet` when zero rows): UTC-date partitioned time-series quotes compacted via partition-local SCD-2 interval deduplication. Consecutive identical quote-state/entity/market/pre-kickoff rows within the same UTC day collapse into one interval `[captured_at_utc, last_seen_at_utc]` carrying `observation_count` and the interval's latest `volume_usd` and `open_interest_contracts`, splitting cleanly at `is_pre_kickoff` boundaries (`last_seen_at_utc < kickoff_utc` whenever `is_pre_kickoff = true`). Includes American/decimal odds (including Bovada `"EVEN"` -> `+100`), two-way Shin de-vigged probabilities, `game_period` isolation (`game`, `first_half`, `second_half`, `first_quarter`, `second_quarter`, `third_quarter`, `fourth_quarter`, `other`), `is_alternate`, and canonical player `gsis_id`.
- **`silver.market_orderbook`** (`data/silver/markets/market_orderbook/orderbook_<YYYY-MM-DD>.parquet`, key `source_name, source_market_id, token_side, captured_at_utc`; `orderbook_empty.parquet` when zero rows): UTC-date partitioned Kalshi `orderbook_fp` (implicit YES asks from `1.0 - NO bid`) and Polymarket CLOB order book snapshots with top-3 and total resting depth in USD.
- **`silver.market_settlement`** (`data/silver/markets/market_settlement.parquet`, key `source_name, source_market_id, selection_key`): exchange-settled outcomes (`kalshi`, `polymarket`) plus `silver/nfl/player_game.parquet` boxscore-graded Bovada player props (`settlement_source = 'boxscore_graded'`).
- **`gold.market_slate_signals`** (`data/gold/market_signals/market_slate_signals.parquet`, key `game_id, entity_scope, entity_key, prop_stat`): strictly pre-kickoff (`captured_at_utc < kickoff_utc` and `last_seen_at_utc < kickoff_utc`, latest `latest_captured_at_utc < kickoff_utc`) full-game cross-source consensus probabilities (blending Bovada plus exchanges with `bid_ask_spread <= 0.08`), opening-to-latest Bovada line and probability steam deltas (selecting opening snapshots by `captured_at_utc.min()`, latest snapshots by `last_seen_at_utc.max()`, and summing `observation_count`), and alternate ladder tail summaries.

### Silver DFS (`silver.dfs_*`)

Offline normalization of archived Stat API captures (`data/bronze/stat_api/`) joined with `silver/nfl/game.parquet` and `silver/nfl/player.parquet` by `python -m nfl_lake silver build dfs` into 13 `silver.dfs_*` Parquet tables under `data/silver/dfs/` (`dfs_slate`, `dfs_salary`, `dfs_realized_points`, `dfs_contest`, `dfs_contest_payout`, `dfs_actual_ownership`, `dfs_vendor_projection`, `dfs_contest_projected_ownership_recomputed`, `dfs_pregame_roster`, `dfs_props_consensus`, `dfs_game_line`, `dfs_weather`, and `dfs_contest_rake_summary_2026`). Full source coverage, lock-time reconstruction rules, and primary keys are documented in `nfl_lake/silver/dfs/README.md`.

### Public Ground-Truth Intake (`bronze/intake/`, `bronze/weather/`)

- **`bronze/intake/injury_trajectory/season=<YYYY>/week=<WW>/snapshot_<YYYYMMDDTHHMMSSZ>.parquet`**: immutable Wed–Fri trajectory snapshots joining `nflverse` `injuries_<season>.parquet` and `roster_weekly_<season>.parquet` (`report_status`, `practice_status`, injury anatomy columns, `roster_status`, `status_description_abbr`, `captured_at_utc`).
- **`bronze/intake/gameday_inactives/season=<YYYY>/week=<WW>/inactives_<YYYYMMDDTHHMMSSZ>.parquet`**: timestamped Sunday `T-90m` public ESPN game summary active/inactive snapshots resolved to canonical `gsis_id` (`game_status` in `{'ACTIVE', 'INACTIVE'}`, `published_at_utc`, `captured_at_utc`), optionally left-joined into `silver.player_week_availability`.
- **`bronze/weather/season=<YYYY>/week=<WW>/<TEAM>_<YYYYMMDDTHHMMSSZ>.json`**: pre-lock NOAA NWS `api.weather.gov` hourly forecasts for outdoor NFL stadiums (`properties.periods`, `captured_at_utc`).

## Open questions

- Exact DraftKings rules: resolved and implemented in `nfl_lake/platform/draftkings.py`, `catalog/draftkings.yml`, `catalog/draftkings_macros.sql`, `nfl_lake/silver/nfl/checks.py`, and Section 4 of `docs/DATA_VERIFICATION.md` (verified on 26 Nov 2026 against the `2016–2026` lake). Covers Classic offense (using `fumbles_lost_total`) and DST (using `team_def_sacks` and `fumble_recovery_tds - offensive_fumble_recovery_tds` directly on `team_game`, plus `points_allowed_excluding_offense`).
- What update schedule to rely on. On 21 Nov 2026 files were updated between 14:00 and 17:00 UTC and again after 22:00 UTC. The schedule nflverse states was not checked.
- How far back the training window should go. Five sources start between 2013 and 2022 (see the table), and `docs/DATA_VERIFICATION.md` shows `2016–2026` is 100% clean across every cross-source total while `1999–2015` has upstream gaps (missing `1999` gametimes, three `1999–2000` play-less games, missing `2001–2002` JAX team rows, and `2002–2008` missing targets).
