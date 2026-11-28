# nflverse source inventory

Checked on 21 Nov 2026 (week 11 of the 2026 season) against the public `nflverse/nflverse-data` releases: what each source provides, at what grain, with which key, and where it breaks. Counts and dates below are as of that day.

## How this was checked

The file listing comes from the GitHub releases API. Schemas come from the Parquet footers of each release file, read remotely. Keys were tested for duplicates and nulls in every season read, and each `game_id` was matched against the schedule; the exceptions are noted in the table and in each section. Stat definitions were not reconciled against play-by-play, and update timing was observed on one day only. The scripts that ran these checks are no longer in the tree, so the numbers below cannot be regenerated from it.

## What matters most

1. **The player-game and team-game tables already exist upstream.** `stats_player_week` and `stats_team_week` cover 1999–2026 with one unchanged schema and a key that includes `game_id` and is unique once a few null-key rows are set aside. The core layer should start from them, not re-derive box scores from play-by-play.
2. **`game_id` is the safe join for games. Team codes are not.** Three different team-code conventions are in use (see [Team codes](#team-codes)).
3. **`gsis_id` is the player key.** Snap counts and PFR advanced stats carry only a PFR ID. The weekly roster and `players.pfr_id` translate it, and `players` gives a few PFR IDs to the wrong player of the same name.
4. **Two sources changed layout in 2025.** Depth charts became timestamped snapshots with no season or week. Injuries lost `date_modified`.
5. **Participation is the only source that cannot be used in-season.** It has no 2026 file. FTN charting is published in-season and covers part of the same ground.
6. **The upstream data is small.** All nflverse-data Parquet files total about 0.76 GB, and play-by-play is 528 MB of that.

## Datasets at a glance

| Dataset | File pattern | Seasons | Rows per season | Key |
|---|---|---|---|---|
| Schedules | `schedules/games.parquet` | 1999–2026 | 7,548 total | `game_id` |
| Play-by-play | `pbp/play_by_play_{Y}.parquet` | 1999–2026 | 45k–50k | `game_id, play_id` |
| Player stats, weekly | `stats_player/stats_player_week_{Y}.parquet` | 1999–2026 | 17k–19k | `player_id, game_id` |
| Team stats, weekly | `stats_team/stats_team_week_{Y}.parquet` | 1999–2026 | 510–570 | `team, game_id` |
| Players | `players/players.parquet` | all | 24,871 total | `gsis_id` |
| Rosters, season | `rosters/roster_{Y}.parquet` | 1920–2026 (read from 1990) | 1.6k–2.2k through 2015, about 3,100 from 2016 | `season, team, gsis_id` (1–3 duplicate rows a season, 1998–2011) |
| Rosters, weekly | `weekly_rosters/roster_weekly_{Y}.parquet` | 2002–2026 | 31k–52k | `season, week, game_type, team, gsis_id` (unique from 2016 once rows with no `gsis_id` are set aside) |
| Snap counts | `snap_counts/snap_counts_{Y}.parquet` | 2013–2026 | 24k–27k | `game_id, pfr_player_id` |
| Injuries | `injuries/injuries_{Y}.parquet` | 2009–2026 | 4.5k–6.2k | `season, game_type, week, team, gsis_id` (2 repeated-key rows in 2024) |
| Depth charts, week-based | `depth_charts/depth_charts_{Y}.parquet` | 2001–2024 | 29k–39k | `season, week, game_type, club_code, gsis_id, formation, depth_position, depth_team` (unique from 2016 once exact copies are dropped and rows with no week set aside) |
| Depth charts, snapshot | same pattern | 2025–2026 | about 2.5k per snapshot | `dt, team, pos_id, pos_rank` |
| Next Gen Stats | `nextgen_stats/ngs_{passing,rushing,receiving}.parquet` | 2016–2026 | 6k, 6k, 15k total | `season, season_type, week, player_gsis_id` |
| Participation | `pbp_participation/pbp_participation_{Y}.parquet` | 2016–2025 | 45k–51k | `nflverse_game_id, play_id` |
| FTN charting | `ftn_charting/ftn_charting_{Y}.parquet` | 2022–2026 | 42k–48k | `nflverse_game_id, nflverse_play_id` |
| PFR advanced, weekly | `pfr_advstats/advstats_week_{pass,rush,rec,def}_{Y}.parquet` | 2018–2026 | 0.7k–8k | `game_id, pfr_player_id` |

All URLs have the form `https://github.com/nflverse/nflverse-data/releases/download/{release}/{file}`. Every file also carries its upstream build time in the Parquet metadata key `nflverse_timestamp`, which ingest records as `upstream_built_at` in `data/manifest/ingest_manifest.json` (and sets `refreshed_at` when a newer upstream copy verifies identical clean data).

## Core sources

### Schedules

- **Grain:** one row per game, played or scheduled. 46 columns.
- **Key:** `game_id`, unique with no nulls. Format `2015_01_CIN_OAK`.
- **Useful columns:** `gameday`, `gametime`, `game_type`, `week`, scores, `spread_line`, `total_line`, moneylines, `away_rest`, `home_rest`, `roof`, `surface`, `temp`, `wind`, starting QB IDs, coaches, `stadium_id`.
- **Betting lines:** `spread_line` and `total_line` are present for every game from 1999 to 2025. Both moneylines are null for every game from 1999 to 2005, for 135 games in 2006–2009 and for one game in 2017. For the season in progress, lines exist for played games and only the nearest scheduled ones (28 of 121 unplayed games on the check date).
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
- **Not in this file:** a player who played without recording a stat. From 2013 to 2026, 93,923 snap-count rows of players in `players` have no row here; since 2016 that is 8,066 of the 68,063 QB, RB, WR and TE player-games with an offensive snap (25% for TE, 10% for WR). A stat line with nothing in a category holds 0 in its counts and shares and null in `passing_epa`, `passing_cpoe`, `pacr`, `rushing_epa`, `receiving_epa`, `racr`, `fg_long`, `fg_pct`, `pat_pct` and `pt_long`.
- **Not a number:** from 1999 to 2008, `target_share`, `air_yards_share` and `wopr` hold NaN where the share has nothing to divide by (102,141, 76,174 and 126,778 rows), and infinity in 3 rows each of the last two. No later season has either. `player_game` holds null in their place.
- **Key:** `player_id, game_id`, unique in all 28 seasons. `player_id` is the gsis ID.
- **Links:** every `game_id` is in the schedule.
- **Rows to drop:** from 2001 on, one row per week has a null `player_id`, null name and null position (21 or 22 a season). It holds what upstream credits to a team rather than a player across that week's games, such as safeties, under one of those games' `game_id` and team (section 2.17 of `docs/DATA_VERIFICATION.md`).
- **Team:** `team` is the team for that game, so traded players are handled. 89 players had more than one team in 2025.
- **Column names differ from the frozen legacy files:** `team` (was `recent_team`), `passing_interceptions` (was `interceptions`), `sacks_suffered` (was `sacks`), `sack_yards_lost` (was `sack_yards`). `dakota` is gone.
- **Related files:** `stats_player_reg_{Y}` and `stats_player_post_{Y}` hold season totals. They use `recent_team` and add `games`. `stats_player_regpost_{Y}` also exists; its schema was not read.

### Team stats, weekly

- **Grain:** one row per team per game. 138 columns, identical in every season.
- **Key:** `team, game_id`, unique in all 28 seasons. One row in 1999 has a null `team`.
- **Use:** the denominators for shares (team attempts, carries, targets) and the base of the team-game table.

### Players

- **Grain:** one row per player. 24,871 rows, 39 columns.
- **Key:** `gsis_id`, unique with no nulls. Only 76% follow the modern `00-00xxxxx` pattern; older players use other formats.
- **Other IDs:** `pfr_id` (22,706 filled, unique), `espn_id` (16,603), `pff_id` (11,651), `nfl_id` (11,941), `otc_id` (9,833). `esb_id` and `smart_id` each have one duplicate value.
- **Missing:** no Sleeper or Yahoo IDs; they are in the roster files and in `ff_playerids`.

### Rosters

- **Season file key:** `season, team, gsis_id`. `season, gsis_id` is not unique because a traded player has one row per team (125 such rows in 2015, 1 in 2019, none in 2025).
- **Weekly file key:** `season, week, game_type, team, gsis_id`. It is unique in every season from 2016 once rows with a null or empty `gsis_id` are set aside; ingest set aside 2 to 38 such rows a season from 2018 on. Every season from 2002 to 2015 has 585 to 1,896 duplicate rows.
- **Schema breaks:** `jersey_number` and `draft_number` are strings from 2002 to 2015; season files before 2002 have an integer `jersey_number` and no `draft_number`. `height` is a double before 2025.
- **Quirks:** `gsis_id` is null on some rows in most seasons (none in 2000–2009, 2016 or 2017), and 2025 also has empty-string IDs. The season file has one to three duplicate rows a season from 1998 to 2011. The 2015 files use NFL internal team codes (see [Team codes](#team-codes)). Weekly `status` uses `ACT`, `RES`, `DEV`, `INA`, `CUT` and others; the detailed code is in `status_description_abbr`.
- **Coverage gap:** 154 of 3,133 weekly-roster IDs in 2025 (5%) are not in `players`.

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
- **In-season:** yes. The 2026 file had rows for weeks 1–11.
- **Schema breaks:** `season` and `week` are doubles before 2021. From 2025 the file gains `season_type` and loses `date_modified`.
- **Point in time:** through 2024, `date_modified` shows when the row last changed, and 78% of 2024 rows were last changed on a Friday. So the file is the final weekly report, not a daily history. The value is marked as UTC in every season, but through the 2020 season it holds US Pacific clock time, seven or eight hours behind; `player_week_availability` converts those seasons. From 2025 there is no timestamp at all, so the only way to know what a report said on a given day is to snapshot it yourself.
- **Values:** `report_status` is null, `Questionable`, `Out` or `Doubtful`, plus 6 rows with `Note` in 2024. Practice status is spelled out in full, and on 210 rows from 2016 it is a line break followed by spaces. Some injury labels come in several spellings that differ only by case or spaces (`right Shoulder`, `Right Shoulder`); `player_week_availability` writes each one way.

### Depth charts

- **Week-based layout, 2001–2024:** one row per player per position per week, with `season`, `club_code` (the code of the era), `week`, `game_type`, `formation` (`Offense`, `Defense`, `Special Teams`), `depth_position`, `depth_team` (`1` to `3`, as text), `gsis_id`, `jersey_number` (as text) and the player's names. `week` is null for the `SBBYE` game type, 0.6% of rows from 2016.
- **Week-based key, 2016–2024:** the only repeated rows are exact copies, 53 to 207 a season. Without them `season, week, game_type, club_code, gsis_id, formation, depth_position, depth_team` is unique, and no part of it is null outside `SBBYE`. `depth_position` names no slot on 1.5% of rows: it is a line break and spaces there, which the key treats as a value. Every `gsis_id` is in `players`, and every player of a chart is on that team's weekly roster in the same season. Seasons before 2016 were not measured against this key; a key tried there earlier repeated on 1,627 rows of 2001.
- **Week-based timing:** the chart labelled week N was made before the team's game of week N, and it reflects the team's previous game. From 2016 to 2024 its QB1 started that game on 88.9% of its 4,943 QB1 rows (84.6–91.9% a season). In the 475 team-games where a team started a new quarterback, the charts of the game still listed the previous starter on 74.2% of their 473 QB1 rows and the new one on 21.1%; the charts of week N+1 listed the new one on 59.8% of their 485 (measured on 27 Nov 2026 against the starters `game` names; Section 2.15 of `docs/DATA_VERIFICATION.md`). So a feature for game N reads the chart of week N, and the chart of week N+1 would leak who started.
- **Week-based weeks:** each season has one more regular-season week than the schedule, a chart after the last regular-season game. So in the week of the wild-card round each team that played in it has both a `REG` and a `WC` chart (92 team-weeks, 2016–2024). Every played team-game from 2016 to 2024 has a chart of its own week and game type.
- **Snapshot layout, 2025 on:** timestamped snapshots with `dt`, `team`, position columns, `pos_slot`, `pos_rank`, `gsis_id` and `espn_id`. There is no `season` or `week`.
- **Snapshot key:** `dt, team, pos_id, pos_rank`, unique in both files. Every snapshot covers all 32 teams.
- **History is kept upstream:** the 2025 file holds 221 snapshots from 3 Aug 2025 to 14 Mar 2026, and the 2026 file held 310 from 22 Mar 2026 to 21 Nov 2026. Point-in-time depth charts therefore exist from August 2025 without self-snapshotting.
- **Quirks:** `gsis_id` is null on 1% of 2025 rows and 3% of 2026 rows, while `espn_id` is always filled. Map those rows through `players.espn_id`. To attach a snapshot to a game, take the latest `dt` before kickoff.

### Next Gen Stats

- **Grain:** one row per player per week, in three files for passing, rushing and receiving. All seasons are in each file.
- **Key:** `season, season_type, week, player_gsis_id`, unique.
- **Rows to drop:** `week = 0` rows are season totals (444, 558 and 1,369 rows).
- **Quirks:** team column is `team_abbr` and uses `LAR` instead of `LA`. Because Next Gen Stats counts the Pro Bowl bye week, Super Bowl rows are numbered one week higher than `schedules` and `stats_player_week` (`week = 22` in 2016–2020 and `week = 23` in 2021+); subtract 1 for Super Bowl rows before joining. The files hold far fewer players than player stats do (704 distinct receivers across all seasons), so treat a missing row as "not published", not as zero. `aggressiveness`, `expected_completion_percentage`, `percent_attempts_gte_eight_defenders` and `percent_share_of_intended_air_yards` run from 0 to 100, where `rush_pct_over_expected` runs from 0 to 1; `player_game` divides the four by 100.

### Participation and FTN charting

- **Participation:** one row per play with formation, personnel, players on the field, coverage and pressure. Key `nflverse_game_id, play_id`, unique, and every game from 2016 to 2025 is covered. There is no 2026 file; the last update was February 2026, after the postseason.
- **Personnel format changed in 2023.** Through 2022 the common value is `1 RB, 1 TE, 3 WR` and 24% of plays are null. From 2023 it is `1 C, 2 G, 1 QB, 1 RB, 2 T, 1 TE, 3 WR` and no plays are null, and special-teams plays have personnel too. `play_id` also changed from integer to double in 2023. The `play` table adds counts that read both formats alike (`offense_rb_count` and the rest).
- **Other fields changed meaning in 2023.** `was_pressure` and `number_of_pass_rushers` are filled on run plays from 2023 and on dropbacks only before; `play` keeps `was_pressure`, `ftn_read_thrown` and the two coverage columns on `play_type = 'pass'` only, and `number_of_pass_rushers`, `time_to_throw` and `route` on dropbacks (`qb_dropback = 1`) only. `offense_formation` is `SHOTGUN`, `SINGLEBACK`, `I_FORM`, `EMPTY`, `PISTOL`, `JUMBO` or `WILDCAT` through 2022 and `SHOTGUN`, `UNDER CENTER` or `PISTOL` from 2023; `route` uses other words from 2023 too: `HITCH`, `IN` and `OUT` through 2022, and `HITCH/CURL`, `IN/DIG`, `QUICK OUT`, `DEEP OUT` and `SWING` among others from 2023. `play` passes both vocabularies through.
- **FTN charting:** one row per play with play action, motion, screen, RPO, blitzers and similar flags. Key `nflverse_game_id, nflverse_play_id`, unique. Covers 2022–2026 and is published in-season; the 2026 file already had week 11. Upstream pulled 2026's week 1 from FTN as late as 52.5 days after kickoff, so `build-core` fails only on a game played more than 60 days ago that FTN still lacks (`docs/DATA_VERIFICATION.md` Section 2.20).

### PFR advanced stats

- **Weekly files:** one row per player per game for pass, rush, rec and def. Key `game_id, pfr_player_id`. The key test read only the rec files and found the key unique in every season from 2018; ingest enforced the same key on all four file types for 2018–2026.
- **Lag:** one played 2026 game was missing.
- **Season files:** four files with all seasons. All use `pfr_id` where the weekly files use `pfr_player_id`; the rush, rec and def files also use `tm` and `pos`, and the pass file uses `team` and has no position column.

### Expected fantasy points (`ffverse/ffopportunity`)

Outside `nflverse-data`: release `latest-data` of `ffverse/ffopportunity`, file `ep_weekly_{Y}.parquet`, ingested as `expected_fantasy_points_week`. Measured on 24 Nov 2026 on all 21 files (2006–2026).

- **Grain:** one row per player per game with a target, carry or pass: the actual stats from play-by-play, what a model expects of those plays (`_exp`), their difference (`_diff`), and the same summed over the team (`_team`). Key `game_id, player_id`, where `player_id` is the gsis ID.
- **Rows with no player:** 6,634 rows have no player, name or position, and average 1.9 attempts: plays credited to no one. They are 6.2% of rows from 2016 on, and at most 7.2% in a season (2023). Ingest sets them aside.
- **Key:** unique from 2016. In 2013 one player ID, `00-0028079`, is given to two players in two games, so ingest starts in 2016.
- **Links:** from 2016, every row with a player has a `player_game` row, and the team (`posteam`, today's codes) agrees on all 57,915 of 2016–2026 (measured on 27 Nov 2026 on the clean layer of 26 Nov 2026). Its actual stats agree with player stats: receptions on 99.98% of rows (99.91–100% a season), rushing yards on 99.95% and receiving yards on 99.74%.
- **Scoring:** `total_fantasy_points` is within 0.1 of `fantasy_points_ppr` on 97.7% of rows, so the expected points are PPR points. It scores only the passes, runs and targets the model covers, with −2 for a rushing or receiving fumble lost; nflverse's PPR also counts return touchdowns and fumbles lost on sacks, and the two differ by more than 0.01 on 1,336 of the 57,915 rows of 2016–2026 (measured on 26 Nov 2026). The expected parts (receptions, yards, touchdowns, first downs) can be scored for DraftKings.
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

## Core tables

Built into `data/core/` by `python -m nfl_lake build-core`, gated by publish-time checks (`docs/DATA_VERIFICATION.md`). A published build records its check results, all-era (`null_rates`), 2016+ (`null_rates_since_2016`), and latest-season (`latest_season`, `null_rates_latest_season`) empty-value shares in selected columns, and what it changed in `data/manifest/quality_report.json`, which `python -m nfl_lake status` reads. Tables across `core`, `clean`, and `set_aside` can be queried and profiled via `connect_lake`, `python -m nfl_lake query`, and `python -m nfl_lake profile`, or pinned as immutable consumer snapshots via `python -m nfl_lake snapshot create|list|verify` and `--snapshot`:

| Table | Key | Built from |
|---|---|---|
| `game.parquet` | `game_id` | Schedules: kickoff in UTC (`kickoff_utc`), teams in current 32 franchise codes, lines, Vegas implied team totals (`home_implied_total`, `away_implied_total`) and vig-free moneyline win probabilities (`home_vig_free_win_probability`, `away_vig_free_win_probability`), rest counted from the team's previous `gameday` (the schedule's figure for its first game), for a played game the QB who started, from play-by-play (the QB on that week's roster who took the team's first dropback; Section 2.18 of `docs/DATA_VERIFICATION.md`), with `home_qb_name` / `away_qb_name` taken from `player`, roof, a missing Home surface taken from the nearest played Home game of the same `(season, stadium_id)`, venue and weather corrected from play-by-play (with `wind > 55` treated as an outlier), and `box_scores_add_up` (false where the team stats do not add up to the score) |
| `team_game.parquet` | `game_id, team` | Team stats joined to `game` for opponent, `is_designated_home`, `location` (`Neutral` at a neutral site), `points_scored`/`points_allowed`, `favored_by` (+ if team is favored), `total_line`, `team_implied_total`, `opponent_implied_total`, `team_vig_free_win_probability`, `team_def_sacks` (from opponent `sacks_suffered`, including uncredited team sacks), `offensive_fumble_recovery_tds`, `defensive_fumble_recovery_tds` (where `fumble_recovery_tds - offensive_fumble_recovery_tds` combines `defensive_fumble_recovery_tds` and the fumble-recovery TDs scored on a kick), and `points_allowed_excluding_offense`, the points DraftKings counts against a defence: `points_allowed` less `opponent_defensive_td_points` (the opponent's defensive touchdowns on pass and run plays, from play-by-play) and `opponent_safety_points` (every safety the opponent scored) |
| `player.parquet` | `gsis_id` | Players with normalized `latest_team`/`draft_team`, enriched with latest `sleeper_id` and `yahoo_id` from `weekly_rosters`. Upstream's `position` is `career_position` (the player's position today) and its `display_name` is `full_name` |
| `player_game.parquet` | `game_id, gsis_id` | Every player with a stat line or at least one snap in the game: player stats (with `fumble_recovery_tds` split against play-by-play into `offensive_fumble_recovery_tds` and `defensive_fumble_recovery_tds`), plus snaps named through that week's roster, `players.pfr_id` (refusing cross-side OL/defense collisions off-roster), or unique weekly-roster `full_name` (clamping snap shares above 1.0), plus Next Gen Stats (with Super Bowl week `22→21` / `23→22` alignment), plus PFR advanced stats where present (`pfr_rec_target_passer_rating` for `receiving_rat`), matched on the PFR ID of the snap row. `location` comes from `game`, `is_designated_home` marks the home team on paper, and `roster_position` is the player's position on that week's roster (2016 on) and `snap_count_position` the `position` of his snap row in that game (2013 on), where `career_position` is upstream's label for him today (its `position`). `full_name` is upstream's `player_display_name` and `short_name` its `player_name` (`P.Mahomes`). A player with snaps and no stat line (2013 on) has `has_stat_line` false, the values of an empty stat line, and the right team even in a game that `snap_counts` lists under the other team. A share upstream publishes as NaN or infinity is null. The `expected_` columns are ffopportunity's expected values (2016 on), empty where it has no row, and `total_fantasy_points_over_expected` is its own count of the player's points minus its expected points, so both are scored alike (Section 2.14 of `DATA_VERIFICATION.md`) |
| `play/play_<season>.parquet` | `game_id, play_id` | Play-by-play partitioned per season with normalized teams and the game's venue and weather (`stadium` is `game.stadium`), plus participation (`2016+`), plus FTN charting (`2022+`), with `was_pressure`, `ftn_read_thrown` and the two coverage columns kept on `play_type = 'pass'` only, `number_of_pass_rushers`, `time_to_throw`, `route`, and `ngs_air_yards` kept on `qb_dropback = 1` only, and the six derived personnel counts null on `kickoff`, `punt`, `extra_point`, and `field_goal` |
| `player_week_availability.parquet` | `season, week, team, gsis_id` | `FULL OUTER JOIN` of `weekly_rosters` (`2016+`) and `injuries` (`2016+`) so injury-only rows are preserved. `roster_position` is the weekly roster's `position`, or the injury report's for a player listed only there, and `roster_depth_chart_position` is the roster's `depth_chart_position`, which is not the `depth_position` of the depth-chart tables. Injury labels drop `'--'`, strip leading `'- '`, expand `'Not injury related - resting p'`, and normalize capitalization. `injury_report_modified_utc` is the injuries `date_modified` in UTC (seasons through 2020 converted from Pacific clock time), which upstream publishes through 2024 only |
| `depth_chart_snapshot.parquet` | `snapshot_utc, team, pos_id, pos_rank` | Snapshot depth charts (`2025+`), parsed `snapshot_utc` (upstream text `dt` omitted), `depth_position` (upstream `pos_abb`, kicker `PK` → `K`), upstream's `pos_rank` (a player's place among everyone at his position), a missing `gsis_id` filled through `players.espn_id` or an `espn_id` that the weekly rosters give to one player only, and `full_name` (upstream `player_name`), filled from `players` or the roster where it is blank |
| `depth_chart_week.parquet` | `season, week, game_type, team, gsis_id, formation, depth_position, depth_rank` | Week-based depth charts (`2016–2024`) without their exact copies, teams in current codes, `depth_rank` (upstream's `depth_team`) and `jersey_number` as numbers, the player's `position` (the chart's own word for him, neither `career_position` nor `roster_position`) as `depth_position` where upstream names no slot with kicker `PK` → `K` (a player listed twice once merged has one row), and the `game_id` of the team's game of that week and game type, which the chart was made before (empty for a bye week, for the regular-season week after the schedule's last, and for a playoff round the team did not reach) |
| `game_depth_chart.parquet` | `game_id, team, formation, depth_position, pos_slot, depth_rank, player_key` | One depth chart per game and team from 2016: the weekly chart (`source_kind = 'weekly'`, `2016–2024`), or the last whole `depth_chart_snapshot` before `kickoff_utc` (`'snapshot'`, `2025+`) with `snapshot_utc` and `lead_hours`. The two are laid side by side, not translated: only the kicker is written one way (`K`), and the other position words, `pos_slot` and `depth_rank` keep each source's meaning; for a snapshot row `depth_rank` is the player's place within his slot, not the snapshot's `pos_rank` (Section 2.15 of `docs/DATA_VERIFICATION.md`). A game not yet played holds the newest snapshot, which later builds replace |

In every core table, text has no spaces or line breaks around it and empty text is null.

Week-based depth charts before 2016 were not measured, and weekly rosters before 2016 need a deduplication rule before they can be loaded. Decide whether they are worth it once the first features exist.

## Feature tables

Built into `data/features/` by `python -m nfl_lake build-features` from `data/core/` (`2015` lookback buffer + `2016+` published rows) and `catalog/draftkings.yml`, gated by publish-time checks (`docs/DATA_VERIFICATION.md` Section 3.4; among them, every column but the outcomes, `report_status` and `practice_status` is filled on each team's next game nearly as often as on the played games of the same week numbers in earlier seasons) and recorded in `data/manifest/features_state.json` and `data/manifest/features_quality_report.json`. Exposed under the `features` schema in `connect_lake`, `query`, and `profile`, and frozen inside consumer snapshots when present:

| Table | Key | Built from |
|---|---|---|
| `team_game_features.parquet` | `game_id, team` | Every `2016+` scheduled and played game in `core.game` (`2` rows per game): pre-kickoff venue (surface, and `roof_type`: the stadium's `dome`, `outdoors` or `retractable`, never whether a retractable roof was open or closed), rest, and Vegas market context, pre-kickoff `expected_starting_qb_id` resolved from `game_depth_chart` and `player_week_availability` among the team's `player_game_features` candidates (`is_expected_qb_change` and trailing QB EPA/sack/INT rates), strict `ASOF` `< kickoff_utc` `l3`/`l8`/`season` team offense pace/pass-rate/red-zone/EPA/protection rates (no pressure rates until participation has a file for the current season), team defense/DST rates and positional (`QB`, `RB`, `WR`, `TE`; by `roster_position`, and by `snap_count_position` for `2015`, which has none) points and volume allowed, opponent offense vulnerability, and realized `target_*` DST columns (`NULL` when `NOT is_played`) |
| `player_game_features.parquet` | `game_id, gsis_id` | Every `2016+` pre-kickoff Classic skill candidate (`QB`, `RB`, `WR`, `TE`) on the 53-man active roster (`player_week_availability.roster_status IN ('ACT', 'INA')` merged into `on_active_roster`) or Offense `game_depth_chart` (unless that week's roster has him active on another team, and, outside 2016, unless it gives him another status; a 2016 depth-chart player with another status is a candidate with `on_active_roster` false unless he is ruled `Out`, and then has no row), at most one row per player a week: static bio (`age_years`, `seasons_since_rookie`, `draft_round`, `draft_pick`), availability and practice status, depth-chart rank (`position_order_rank`: `slot_depth_rank`, then halfback before fullback, then prior `offense_pct_l8`), vacated `l4` teammate target/air-yards/carry/snap shares, strict `ASOF` `< kickoff_utc` `l1`/`l3`/`l8`/`season`/EWMA usage, red-zone/goal-line opportunities, expected fantasy points and the points over them (`player_game.total_fantasy_points_over_expected`, so both sides are ffopportunity's), Next Gen Stats, PFR efficiency, joined `team_game_features` team and opponent context, and realized `target_*` Classic offense columns (`NULL` when `NOT is_played`, `0` when played and absent from `core.player_game`) |

## Open questions

- Exact DraftKings rules: resolved and implemented in `nfl_lake/draftkings.py`, `catalog/draftkings.yml`, `nfl_lake/checks.py`, and Section 4 of `docs/DATA_VERIFICATION.md` (verified on 26 Nov 2026 against the `2016–2026` lake). Covers Classic offense (using `fumbles_lost_total`) and DST (using `team_def_sacks` and `fumble_recovery_tds - offensive_fumble_recovery_tds` directly on `team_game`, plus `points_allowed_excluding_offense`).
- What update schedule to rely on. On 21 Nov 2026 files were updated between 14:00 and 17:00 UTC and again after 22:00 UTC. The schedule nflverse states was not checked.
- How far back the training window should go. Five sources start between 2013 and 2022 (see the table), and `docs/DATA_VERIFICATION.md` shows `2016–2026` is 100% clean across every cross-source total while `1999–2015` has upstream gaps (missing `1999` gametimes, three `1999–2000` play-less games, missing `2001–2002` JAX team rows, and `2002–2008` missing targets).
