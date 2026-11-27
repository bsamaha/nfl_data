# Data verification

Measured on 24 Nov 2026 (through week 11 of the 2026 season) against the full local lake (`185` files, `426.4 MB`, `18` datasets in `data/clean/`, verified clean with `python -m nfl_lake verify --deep`).

This document holds the measured baseline numbers, team-code mappings, join quirks, the totals that must agree across sources, DraftKings scoring deltas, and pinned real NFL anchor games behind the publish-time checks. The rules for the **clean layer**, the **core tables**, **DraftKings scoring reconciliation**, and **Classic feature tables** (§1–§3.4, §4–§5) are enforced by `nfl_lake/checks.py` (with DraftKings rules from `nfl_lake/draftkings.py` and `catalog/draftkings.yml`) on every `build-core`, `build-features`, and `verify`, and each published build records its check results, empty-value shares, span of seasons, and row-level changes in `data/manifest/quality_report.json` and `data/manifest/features_quality_report.json`, which `python -m nfl_lake status` reads. Section 3.5 covers **planned** rules for **projections**, which no code runs yet.

---

## 1. Lake Baseline & Cross-Year Schema Transitions

| Dataset | Files | Seasons | Rows | Set Aside | Schema Across Years |
|---|---|---|---|---|---|
| `schedules` | 1 | 1999–2026 | 7,548 | 0 | Single file (46 cols) |
| `pbp` | 28 | 1999–2026 | 1,308,093 | 0 | Uniform (372 cols) |
| `stats_player_week` | 28 | 1999–2026 | 486,957 | 541 | Uniform (150 cols) |
| `stats_team_week` | 28 | 1999–2026 | 14,856 | 1 | Uniform (138 cols) |
| `players` | 1 | all | 24,871 | 0 | Single file (39 cols) |
| `weekly_rosters` | 11 | 2016–2026 | 495,380 | 153 | `height`: `Float64 -> Int32` at 2025 |
| `snap_counts` | 14 | 2013–2026 | 339,829 | 0 | Uniform (16 cols) |
| `injuries` | 18 | 2009–2026 | 94,231 | 0 | `season`/`week`: `Float64 -> Int32` at 2021; `+season_type`, `-date_modified` at 2025 |
| `depth_charts_snapshot` | 2 | 2025–2026 | 1,388,332 | 0 | Uniform (12 cols) |
| `depth_charts_week` | 9 | 2016–2024 | 328,793 | 2,143 | Uniform (15 cols); 1,238 exact copies dropped |
| `ngs_passing` | 1 | 2016–2026 | 6,299 | 0 | Single file (29 cols; 444 `week=0` season-total rows) |
| `ngs_rushing` | 1 | 2016–2026 | 6,432 | 0 | Single file (22 cols; 558 `week=0` season-total rows) |
| `ngs_receiving` | 1 | 2016–2026 | 15,598 | 0 | Single file (23 cols; 1,369 `week=0` season-total rows) |
| `pbp_participation` | 10 | 2016–2025 | 478,989 | 0 | `play_id`: `Int32 -> Float64`, +6 name/number/pos cols at 2023 |
| `ftn_charting` | 5 | 2022–2026 | 212,685 | 0 | Uniform (29 cols) |
| `pfr_week_pass` | 9 | 2018–2026 | 5,776 | 0 | Uniform (24 cols) |
| `pfr_week_rush` | 9 | 2018–2026 | 19,671 | 0 | Uniform (16 cols) |
| `pfr_week_rec` | 9 | 2018–2026 | 38,139 | 0 | Uniform (17 cols) |
| `pfr_week_def` | 9 | 2018–2026 | 66,695 | 0 | Uniform (29 cols) |

> **DuckDB reading note:** Because `weekly_rosters`, `injuries`, and `pbp_participation` changed column types or column sets across years, DuckDB queries over multi-year globs must pass `union_by_name=true` (and cast `play_id` / `season` / `week` explicitly where needed). In `core/play`, all six derived personnel count columns (`offense_rb_count`, `offense_te_count`, `offense_wr_count`, `defense_dl_count`, `defense_lb_count`, `defense_db_count`) are explicitly cast to `INTEGER` across every season.

---

## 2. Verified Normalization, Join & Kickoff Maps

### 2.1 Complete Team-Code Normalization Map
Across every team column of all 18 datasets in `data/clean/`, only **four** non-standard team codes (plus empty string `''` on non-possession plays) exist:

| Raw Code | Normalized Code | Where It Appears in `data/clean/` |
|---|---|---|
| `OAK` | `LV` | `schedules`, `weekly_rosters`, `snap_counts`, `injuries`, `pbp_participation`, `pfr_week_*` |
| `SD` | `LAC` | `schedules`, `weekly_rosters`, `snap_counts`, `injuries`, `pbp_participation` |
| `STL` | `LA` | `schedules`, `snap_counts`, `injuries` |
| `LAR` | `LA` | `ngs_passing`, `ngs_rushing`, `ngs_receiving` |
| `''` | `NULL` | `pbp.posteam`, `pbp_participation.possession_team` (timeouts, quarter ends, no-possession rows) |

*Note:* The 2015 NFL internal roster codes (`SL`, `ARZ`, `BLT`, `CLV`, `HST`) do not appear because `weekly_rosters` starts at `min_season: 2016`. After applying the 4 mappings above, every team column in every core table must belong strictly to the **32 current NFL team codes**.

### 2.2 Next Gen Stats Super Bowl Week Mapping
In `schedules` and `stats_player_week`, the Super Bowl is `week = 21` (2016–2020) and `week = 22` (2021+). In `ngs_passing`, `ngs_rushing`, and `ngs_receiving`, NFL Next Gen Stats counts the Pro Bowl bye week, so **the Super Bowl is stored one week higher**:
- `season <= 2020 AND season_type = 'POST' AND week = 22` → map to `week = 21`
- `season >= 2021 AND season_type = 'POST' AND week = 23` → map to `week = 22`
- Also exclude `week = 0` (season-total summary rows: `444` passing, `558` rushing, `1,369` receiving).

**Measured result after applying that mapping:** `0` unmatched rows across all `25,958` weekly NGS rows (`ngs_passing`: `0/5,855`, `ngs_rushing`: `0/5,874`, `ngs_receiving`: `0/14,229`). Without it, every Super Bowl silently drops all NGS metrics.

### 2.3 Secondary ID Uniqueness & Cross-Dataset Coverage

**`players.parquet` secondary IDs (join fan-out safety):**
- `pfr_id` (`22,706`), `espn_id` (`16,603`), `nfl_id` (`11,941`), `pff_id` (`11,651`), `otc_id` (`9,833`): **100% unique (`0` duplicates)** — safe for 1:1 bridge joins in the core tables as long as uniqueness is guarded at publish time.
- `esb_id` and `smart_id`: 1 duplicate (`Paschal Ekeji`, listed under both `00-0040793` and `EKE080143`) — do not join on these.

**Measured ID match rates (`1999–2015` vs `2016–2026`):**

| Source → Target | 1999–2015 (or early era) | 2016–2026 | Notes |
|---|---|---|---|
| `stats_player_week.player_id` → `players.gsis_id` | `99.98%` (61 non-skill misses; **100.00%** skill) | **100.00%** (`0` misses / 193,368 rows) | Spotless from 2016+ |
| `injuries.gsis_id` → `players.gsis_id` | **100.00%** (`0` misses) | **100.00%** (`0` misses) | Spotless |
| `ngs_*.player_gsis_id` → `players.gsis_id` | — | **100.00%** (`0` misses) | Spotless |
| `weekly_rosters.gsis_id` → `players.gsis_id` | — | `97.56%` (`12,105` misses; `97.58%` skill) | Practice-squad / camp cuts not in `players` |
| `depth_charts_snapshot` → `players` (`gsis_id`, fallback `espn_id`) | — | `98.86%` (2025), `97.57%` (2026); `393` rescued via `espn_id` | Remaining `~2%` are fringe camp/practice players |
| `depth_charts_week.gsis_id` → `players.gsis_id` | — | **100.00%** (`5,393` of `5,393` ids, 2016–2024) | Spotless |
| `snap_counts.pfr_player_id` → `players.pfr_id` | `99.98%` (2013–2015; `99.96%` skill) | `99.91%` (`99.85%` skill) | A few ids belong to a namesake (Section 2.8) |
| `pfr_week_{pass,rush,rec,def}` → `players.pfr_id` | — | `99.95%–100.00%` (`pass` 100%, `rush` 99.98%, `rec` 99.95%, `def` 99.98%) | Very clean |
| `ftn_charting` `(game_id, play_id)` → `pbp` | — | **100.00%** (`0` unmatched / 212,685 plays) | Spotless |
| `pbp_participation` `(game_id, play_id)` → `pbp` | — | `2016–2022`: `5,396` unmatched (~770/yr); **`2023–2025`: `0` unmatched** | Left-join onto `play` so `play` never loses or duplicates rows |

### 2.4 Players Who Played Without a Stat Line (`snap_counts` → `player_game`)
`stats_player_week` has a row only for a player who recorded a stat. `snap_counts` (2013 on) has a row for everyone who was on the field.

- **All positions, `2013–2026`:** `93,923` snap-count rows of players in `players` have no stat line in that game. Offensive linemen are the largest group (`33,237` of the `74,842` from 2016 on).
- **QB, RB, WR and TE with an offensive snap, `2016–2026`:** `8,066` of `68,063` player-games have no stat line: TE `25.4%`, WR `10.3%`, RB `4.3%`, QB `2.0%`. `194` of them played 40 snaps or more.
- **What an average over stat lines alone does:** tight ends in 2025 averaged `3.12` targets over their stat lines and `2.38` over every game with an offensive snap.

`player_game` therefore holds every stat line plus one row for each of those snap-count rows, with `has_stat_line` false and the values upstream writes in an empty stat line (`0` in counts and shares, null in the per-attempt rates). `86` of the `8,066` carry a PFR id that `players` does not have and cannot be keyed, so they stay out. In the built table `2` of the `67,977` skill-position snap rows with a known player are missing, the two that Section 2.8 refuses, and `486,957` rows have `has_stat_line`, one per `stats_player_week` row.

### 2.5 Kickoff Timestamps (`schedules` → `game.kickoff_utc`)
- **Null `gametime` rows:** Only season `1999` (`259` games). Every game from `2000–2026` (`7,289` games) has a valid `HH:MM` US Eastern kickoff time.
- **Measured UTC kickoff hour distribution (all `7,289` games from `2000–2026`):**
  - Every single game starts between **`13:00` UTC and `03:59` UTC** (London/international morning games at `13:30`/`14:30` UTC through late Monday Night West Coast doubleheaders up to `23:30` ET = `03:30` UTC in `2013_05_SD_OAK`).
  - **Zero (`0`) games start between `04:00` and `12:59` UTC.** Any kickoff landing in `04:00–12:59` UTC immediately flags a timezone or AM/PM conversion bug.

### 2.6 Games `snap_counts` Lists Under the Other Team (`snap_counts` → `player_game.team`)
A player with a stat line takes the team from `stats_player_week`. A player who is only in `snap_counts` can only take it from there.

- **Measured against the stat lines, `2013–2026`:** after team-code normalization, `snap_counts` and `stats_player_week` name the same team for every player they share, except in three Super Bowls where they disagree for every one: `2014_21_NE_SEA` (`58` of `58`), `2015_21_CAR_DEN` (`66` of `66`) and `2018_21_NE_LA` (`55` of `55`). There `team` and `opponent` are exchanged. No game is partly exchanged.
- **What it would do:** `30`, `23` and `35` players of those games have no stat line, so `88` `player_game` rows would sit on the wrong team, with `opponent` and `is_designated_home` wrong too.
- **Build rule:** a game in which more shared players are listed under their opponent than under their own team is turned back before the join.
- **How a wrong team shows in the built table:** a team's players with a `100%` offense share all have that team's snap count. With the three games turned back, `0` team-games from `2013–2026` hold two such counts. As listed upstream, exactly the `6` team-games of the three Super Bowls do (`53` and `74`, `60` and `80`, `65` and `72` snaps). `5,829` of the `5,848` team-games from 2016 have at least one such player.
- **Why the 11-player rule cannot do this:** it reads `snap_counts`, where an exchanged game still has 11 players a side. Read from `player_game` it would catch `2018_21_NE_LA` (`9.125`), but a full-time lineman whose PFR id `players` lacks has no row there, which already puts `9` Buffalo team-games from 2024 to 2026 exactly on its lower limit of `10.0`. One more missing player would stop every build.

### 2.7 Injury Report Times (`injuries.date_modified` → `player_week_availability.injury_report_modified_utc`)
`date_modified` is a UTC timestamp in every season that has it. Through the 2020 season the clock time in it is not UTC.

| Seasons | Median hour as published, September / November | Median hour in US Eastern, as published | Median hours from report to kickoff, as published |
|---|---|---|---|
| `2016–2020` | `11.72–12.35` / `11.77–12.45` (no daylight-saving shift) | `7.25–7.73` | `54.7–55.1` |
| `2021–2024` | `19.18–19.58` / `19.62–20.25` (shifts with daylight saving, as UTC does) | `15.05–15.50` | `47.1–47.6` |

- **Reading:** the earlier seasons hold a local clock time, and clubs did not file their reports at 7 in the morning. Read as `America/Los_Angeles`, those seasons have a median Eastern hour of `14.82–15.37` and a median of `47.3–47.6` hours to kickoff, the same as the later seasons. That the clock is Pacific is inferred from these numbers; upstream does not document it.
- **Where it changes:** between seasons. The January 2021 rows of the 2020 season still hold Pacific time (median hour `12.48`), and September 2021 holds UTC (`19.52`).
- **Build rule:** seasons through 2020 are read as `America/Los_Angeles` and stored as UTC. `core_injury_report_times_in_the_afternoon` stops the build if a season's median leaves the afternoon, as it would if upstream republished the early seasons in UTC, or if a season from 2016 to 2024 has no times at all, as it would if upstream dropped `date_modified` from those files as it has from 2025's.
- **Not changed:** `24` rows from `2016–2024` were last modified after their team's kickoff, with or without the conversion.

### 2.8 PFR Ids That Name the Wrong Player (`snap_counts` → `player_game.gsis_id`)
`snap_counts` names a player by PFR id only, and upstream `players` gives a few PFR ids to an older player of the same name. Joined on `players.pfr_id` alone:

- Pete Woods, a quarterback in 1980 (`WOO547869`), held all `7` snap rows of Peter Woods (`00-0041545`), a 2026 Kansas City defensive lineman, whose stat lines in `5` of those games had no snaps.
- Chris Smith, a tackle in 2002 (`00-0020895`), held `6` rows of a 2024 Detroit defensive tackle, and Anthony Lucas, a receiver in 2000–2002 (`00-0019730`), held `1` 2026 Detroit row.
- Jalen Davis (`00-0034446`) played for Arizona and Miami on 22 and 29 Dec 2019, and for Cincinnati and Miami on 28 Nov 2021; the Miami rows belong to another Jalen Davis. Tony Washington (`00-0031931`), on Houston's reserve list, held `2` 2016 rows of a Jacksonville receiver.

The weekly roster pairs a PFR id with a gsis id for each player-week from 2016. How the build names each snap row:

| Seasons | Snap rows | Named by that week's roster of the player's team | Named by `players.pfr_id` | Refused | No player has the id |
|---|---|---|---|---|---|
| `2013–2015` | `71,505` | `0` | `71,491` | `0` | `14` |
| `2016–2026` | `268,324` | `173,875` | `94,195` | `13` | `241` |

- **Roster first:** the roster and `players.pfr_id` disagree on `7` rows, all of them Pete Woods'; the roster is right.
- **Refused:** a `players.pfr_id` match is refused when the season is more than one year outside the player's `rookie_season`–`last_season` (`7` rows: Chris Smith, Anthony Lucas), when that week's roster lists the player with a third team and with neither team of the game (including `CUT` listings), or when the player is off that week's roster and `snap_counts` lists an offensive-line position against a defensive `player.career_position` or vice versa (catches `2024_14_NYJ_MIA`, where PFR gave NYJ guard John Simpson `SimpJa00`, the PFR id of cornerback Jaylin Simpson — `68` offensive snaps and `6` special-teams snaps; `snap_counts` also writes the name as Jaylin Simpson, so the refused row reaches no player and John Simpson has no `player_game` row for that game).
- **Placed by name:** a row still without a player goes first to the one player of its team in that game with the same name and a stat line but no snaps (`86` rows across 2013–2026), and otherwise to the one player on that team's weekly roster that week with a matching `full_name` (`102` rows in 2016–2026, including `32` skill-position games). Rows with zero snaps across offense, defense and special teams do not create `has_stat_line = false` rows in `player_game`, and `defense_pct` / `st_pct` above `1.0` (`3` rows at `1.01`) are clamped to `1.0`.
- **Not the opponent's roster:** in `2025_01_ARI_NO` two players named Jonah Williams played, Arizona's lineman (`WillJo10`) and New Orleans' defensive end (`WillJo16`), and New Orleans' roster gives its Jonah Williams `WillJo10`. Looked up on the opponent's roster as well, both rows went to one player.
- **PFR advanced stats** are matched on the PFR id of the player's snap row, the id PFR uses for him in that game, and on `players.pfr_id` for a player with no snap row.
- **Check:** `core_one_game_per_player_week` fails when a player has rows in two games of one week. Joined on `players.pfr_id` alone, `3` player-weeks fail it.

### 2.9 Position at the Time of the Game (`weekly_rosters` → `player_game.roster_position`)
`stats_player_week.position` is the player's position today, written into every season he played. Cordarrelle Patterson is `RB` in every season from 2013 to 2024; the weekly rosters list him as `WR` through 2020 and `RB` from 2021.

- **How often it matters, `2016–2026`:** `2,578` of `75,269` QB, RB, WR, TE and FB rows (`3.4%`) carry a position other than that week's roster position. `1,853` of them are `FB` against the roster's `RB`; the other `725` are real changes, led by `TE` against `WR` (`181`) and `TE` against `QB` (`116`).
- **Coverage:** `roster_position` is filled on `268,190` of the `268,192` rows from 2016, postseason included.
- **What it means:** every passer with `10` or more attempts from 2016 to 2026 is a `QB` on that week's roster (`6,045` of `6,045`). Kickers with a field goal attempt are `K` in `99.44%` of games and punters with a punt `P` in `99.45%`; the rest are emergency kicks and punts.
- **Check:** `core_passers_are_quarterbacks_on_the_roster` fails when fewer than `99%` of passers with `10` or more attempts are `QB` on that week's roster. A week of rosters not yet published costs `0.53%` of those rows; a team whose rows miss the roster costs about `3%`.
- **One name each**, measured on 25 Nov 2026: upstream calls both positions `position`, so core names the position today `career_position` in `player` and `player_game`, and the position that week `roster_position` in `player_game` and `player_week_availability`. Across all positions the two differ on `143,032` of `268,281` rows from 2016 (`53%`): the rosters write `DB`, `DL`, `LB` and `OL` for players `players` lists as `CB`, `DE`, `OLB` or `G`. `37` rows of `player_week_availability` are of a player listed only on the injury report, and `20` of them carry that report's position. A player's name written out is `full_name` in every table; `player` and `player_game` agree on it on all `580,892` rows, and a depth chart's `full_name` is the chart's own spelling, which differs from `player`'s for `259` of `5,393` players in the weekly charts and `151` of `3,519` in the snapshots.
- **The roster's depth-chart position** is `roster_depth_chart_position` in `player_week_availability` (upstream `weekly_rosters.depth_chart_position`). It is not the `depth_position` of the depth-chart tables: for the same season, week, team and player the two agree on `151,268` of `295,640` rows (`51%`).
- **Check:** `core_player_labels_agree_across_tables` fails when `player_game` and `player` disagree on `full_name` or `career_position`, or `player_game` and the roster rows of `player_week_availability` disagree on `roster_position`, on more than `1%` of rows (measured: none).

### 2.10 Text in the Core Tables
Every text column of every core table is trimmed of spaces, tabs and line breaks, and empty text is null. What upstream writes:

- `schedules.surface` is `'grass '` on `93` games of 2021, which split grass in two in a `GROUP BY` of `game` and `team_game`.
- Play-by-play's `surface` is `''` on `24,914` plays and `'grass '` on `16,231`. Participation writes `''` for an empty `route` (`79,651` plays), `defense_man_zone_type` (`69,869`), `offense_players` and `defense_players` (`23,792` and `23,784`) and the personnel strings (`580`).
- `players.college_name` is `''` for `94` players.
- `injuries.practice_status` is a line break followed by spaces on `210` rows from 2016.
- `22` labels of `report_primary_injury` and `36` of `practice_primary_injury` differ only by case or spaces (`right Shoulder` and `Right Shoulder`). `player_week_availability` removes placeholder `'--'`, strips leading `'- '` bullets (e.g., `'- Resting Veteran'`), expands truncated `'Not injury related - resting p'`, and writes each label the way it is written most often across its four injury columns, preferring a spelling that starts with a capital letter.

### 2.11 Participation Before and After 2023 (`pbp_participation` → `play`)
Participation comes from another source from the 2023 season on (FTN, as the licence section of `README.md` says). Several columns keep their name and change what they hold.

- **Personnel strings:** through 2022 they name groups (`1 RB, 1 TE, 3 WR`; `4 DL, 2 LB, 5 DB`), from 2023 every position (`1 C, 2 G, 1 QB, 1 RB, 2 T, 1 TE, 3 WR`; `3 CB, 2 DE, 2 DT, 1 FS, 1 MLB, 1 OLB, 1 SS`). A filter on `1 RB, 1 TE, 3 WR` finds `58.5–61.9%` of 2020–2022 pass and run plays and `0.0%` from 2023. Through 2022 only scrimmage plays carry personnel; from 2023 kickoffs, punts and kicks do too.
- **Counts read both formats:** `offense_rb_count` adds `RB` and `FB`; `defense_dl_count` adds `DL`, `DE`, `DT` and `NT`; `defense_lb_count` adds `LB`, `ILB`, `MLB` and `OLB`; `defense_db_count` adds `DB`, `CB`, `FS`, `SS` and `S`. They are empty on kickoffs, punts and kicks in every season. On pass and run plays, `2016–2025`:

| Seasons | 1 RB and 1 TE | WR | DL | LB | DB |
|---|---|---|---|---|---|
| `2016–2022` | `59.8–64.7%` | `2.53–2.60` | `3.15–3.41` | `2.70–3.02` | `4.79–4.89` |
| `2023–2025` | `58.8–64.1%` | `2.47–2.60` | `3.08–3.22` | `2.93–3.15` | `4.77–4.89` |

- **Fields about a pass:** through 2022 `was_pressure`, `number_of_pass_rushers`, `time_to_throw`, `route` and the coverage columns are filled on dropbacks (`qb_dropback = 1`) and on almost no other play. From 2023 `was_pressure` is filled on `92.0%` of other plays (and still includes QB scrambles unless gated further) and `number_of_pass_rushers` on `90.4%`, while `ftn_read_thrown` is non-null on `10` runs in 2022 and on `100%` of run plays from 2023 (`14,878` in 2023), so rates over all plays shift for no football reason. `play` keeps `was_pressure`, `ftn_read_thrown`, `defense_coverage_type` and `defense_man_zone_type` on `play_type = 'pass'` only, and `number_of_pass_rushers`, `time_to_throw` and `route` on dropbacks (`qb_dropback = 1`). A scramble is a dropback with `play_type = 'run'`: with the coverage columns on dropbacks, `3,349` scrambles from 2023 carried a coverage and none before did. Measured on 25 Nov 2026, the pressure rate on pass plays is `28.0%` through 2022 and `29.3%` from 2023, and no run play has a coverage.
- **Player counts:** through 2022, `23,792` plays have an `n_offense` of `0` and `23,784` an `n_defense` of `0`, with no player ids, meaning not recorded; `play` holds null there.
- **Players per side** (measured on 25 Nov 2026): on pass and run plays, `n_offense` and `n_defense` equal the number of ids in `offense_players` and `defense_players` in every season. A side lists other than 11 players on `2,162` offense and `2,219` defense plays in 2016 (mostly 9 or 10 ids; the offense lists in `92` team-games of `18` teams), `1,960` and `666` in 2018, and `780` and `1,240` in 2019. In 2018 and 2019 a twelfth id appears on most plays of some teams: `00-0034821` on `899` Indianapolis plays in 2018, `00-0034841` on `773` and `778` Jets plays in 2018 and 2019. In 2017 and 2020–2025 at most `9` offense and `38` defense plays a season do, and at most `8` in one team-season.
- **Check:** `core_participation_lists_eleven_per_side` (`warn`) lists a team-season outside 2016, 2018 and 2019 with more than `20` pass or run plays whose offense or defense list does not hold 11 players.
- **Not unified:** `offense_formation` is `SHOTGUN`, `SINGLEBACK`, `I_FORM`, `EMPTY`, `PISTOL`, `JUMBO` or `WILDCAT` through 2022 and `SHOTGUN`, `UNDER CENTER` or `PISTOL` from 2023, and `route` changes words too. That `SINGLEBACK`, `I_FORM` and `JUMBO` are under-center formations is an inference, so no shared column is built. `ngs_air_yards` has no values from 2023, and no participation file exists for 2026 yet.
- **Check:** `core_personnel_counts_steady_across_seasons` fails when a season with `pbp_participation` on disk has empty `offense_rb_count` or `defense_db_count`, or (with `1,000`+ pass and run plays) 1 RB and 1 TE are on less than `40%` or more than `80%` of them, or defenses average fewer than `4.5` or more than `5.2` defensive backs.

### 2.12 Shares, Percentages and Signs in `player_game`
- **Scale:** snap shares, `target_share`, `air_yards_share`, `fg_pct`, the `pfr_*_pct` columns and `ngs_rush_pct_over_expected` run from 0 to 1. Next Gen Stats writes `aggressiveness`, `expected_completion_percentage`, `percent_attempts_gte_eight_defenders` and `percent_share_of_intended_air_yards` from 0 to 100 (medians `15.2`, `64.5`, `20.0` and `26.1`), and `player_game` divides them by 100. `passing_cpoe` and `ngs_pass_cpoe` stay in percentage points.
- **Check:** `core_ngs_percentages_from_0_to_1` fails when any of the four medians is null or leaves `0.05–1`, as it would if upstream dropped them or changed their scale.
- **Past 0 and 1:** `air_yards_share` runs from `-3.0` to `4.0` (`10,914` rows outside 0–1, `6,921` of them from 2016) and `wopr` from `-1.82` to `2.90`, because a team's air yards can be near zero or negative. `ngs_rec_intended_air_yards_share` runs from `-0.22` to `1.49`, and `pfr_pass_times_pressured_pct` and `pfr_def_completion_pct` exceed 1 on one row each.
- **Sign:** `sack_yards_lost` holds `-91` to `0`, the yards play-by-play gives the sacks (Cleveland's three sacks in `2024_13_CLE_DEN` total `-22` in both). `def_sack_yards` is positive.

### 2.13 Venue and Weather (`schedules` + play-by-play → `game`)
- **Neutral sites listed at home:** all `7` international games of 2025 and `2026_05_PHI_JAX` carry the home team's usual `stadium_id` (the Sao Paulo game at `LAX01`, SoFi Stadium, roof `dome`). Play-by-play's `stadium` names the real venue: Arena Corinthians, Croke Park, Tottenham Hotspur Stadium, Wembley Stadium, Olympic Stadium, Bernabeu. `game` takes that name and leaves `stadium_id` and `surface` empty for those `8` games, since the schedule's are the home team's.
- **Roof:** a neutral-site game at one of the open-air stadiums abroad listed in `nfl_lake/core.py` is `outdoors`. That changes `7` games, among them the Melbourne Cricket Ground, Stade de France and Munich games of 2026, which the schedule lists as `dome`. The 2025 Madrid game, whose stadium has a roof that closes, has an empty roof.
- **Weather text:** where both have a temperature, play-by-play's weather text (`Temp: 59° F, ... Wind: SSE 8 mph`) matches the schedule in `4,585` of `4,843` outdoor games and is within 3°F in `200` more. `game` treats `wind > 55` as an outlier (`2008_02_TEN_CIN` `70` mph → `21` mph from play-by-play; `2016_13_NYG_PIT` `71` mph → null) and fills missing temperature or wind from the weather text (matching multi-word/slash directions such as `From NE`, `W-NW`, and `N/A 0 mph`, ranges, and gusts) for outdoor and open-roof games. `team_game` and `play` carry the same venue and weather as `game`: `play.stadium` is `game.stadium`, not play-by-play's own name, which is empty on the plays of `519` games and differs in `2,664` more, most often as a later name of the same stadium (`Northwest Stadium` for `FedExField` in `189` games; measured on 25 Nov 2026).
- **Home surfaces** (measured on 25 Nov 2026): a played `location = 'Home'` game with no `surface` takes that of the nearest played Home game of the same `(season, stadium_id)`, the earlier one first: `125` games in `2022–2026`, after which no played Home game is without one. A Home game not yet played takes the surface of the stadium's last played Home game that season where there is one, since the schedule's listing for unplayed games can be out of date: the three unplayed 2026 games at `BUF00` are listed `'a_turf'` and every played one `'grass'`. A listed surface of a played game is never replaced. Three stadium-seasons list two surfaces among their played Home games and are left as published: `BOS00` in 2006, `HOU00` in 2015, and `KAN00` in 2020 (`'grass'` in Week 1, `'astroturf'` in Weeks 4–20, in both upstream feeds). `core_home_surface_this_season` (`warn`) lists a played Home game of the latest season with no surface, and a stadium whose played Home games of that season list two.
- **Rest** (measured on 25 Nov 2026): `home_rest` and `away_rest` are the days since the team's previous `gameday` of the season, with the abandoned `2022_17_BUF_CIN` of 2 January 2023 counted as a game day. A team's first game keeps the schedule's figure (`7` for `888` first games, `14` for `5`). The recount differs from the schedule's rest on `32` team-games, all in weeks 16–17 of 2019 and weeks 15–18 of 2021, after Saturday games and games moved to another day; before 2016 it differs on none. `core_rest_days_agree_with_schedule` fails a season where more than `5%` of team-games differ.
- **Box scores:** `game.box_scores_add_up` says whether both teams have team stats whose scoring adds up to their score. It is false for `20` played games, `1999–2011`: the `3` with no plays, the `16` Jacksonville home games of 2001–2002 that upstream files under the visitor (all `1,026` player rows of those games carry the visitor's team), and `2011_13_DET_NO`, where each team's rushing touchdowns are counted twice. `core_box_scores_add_up_except_known_games` fails on any other.
- **Check:** `core_weather_text_agrees_with_schedule` fails when the text has a temperature for fewer than half of the games where the schedule has one, or agrees within 3°F for fewer than `95%` of them, as it would if the text changed form.

### 2.14 Expected Fantasy Points (`expected_fantasy_points_week` → `player_game.expected_*`)
Measured on 24 Nov 2026 on all `21` ffopportunity files against `player_game`.
- **Rows:** from 2016, every one of the rows with a player has a `player_game` row with the same `game_id` and `gsis_id`; none is left over. The rows with no player (`6.2%`, at most `7.2%` a season) are set aside at ingest.
- **Team:** `posteam` (today's codes) equals `player_game.team` on all `109,061` matched rows, `2016–2026`.
- **Actual stats:** per season, receptions agree on `99.91–100%` of rows, rushing yards on `99.91–99.98%`, receiving yards on `99.57–99.89%`.
- **Scoring:** `total_fantasy_points` is within `0.1` of `fantasy_points_ppr` on `97.7%` of rows (half-PPR or standard on `25.6%`), so the `expected_*_fantasy_points` columns are PPR points.
- **Checks:** `core_expected_points_rows_in_player_game` fails on any row without a `player_game` row of the same team; `core_expected_points_agree_on_receptions` fails a season where receptions agree on fewer than `99.5%` of rows.

### 2.15 Weekly Depth Charts (`depth_charts_week` → `depth_chart_week`)
Measured on 25 Nov 2026 on the nine files for 2016–2024 against the published `game`, `player` and `weekly_rosters`.
- **Rows:** the only repeated rows are exact copies, `53–207` a season (`1,238` in all), which ingest drops. The `2,143` rows of game type `SBBYE` have no week and are set aside. The other `328,793` are unique on `season, week, game_type, club_code, gsis_id, formation, depth_position, depth_team` (`depth_rank` in `depth_chart_week`).
- **Slots:** `depth_position` is a line break and spaces on `4,967` rows (`1.5%`), `4,272` of them third string and `3,374` of them running backs or tight ends. Those rows take the player's `position` as their slot, the word upstream uses for the slot of those positions elsewhere (`RB` players in slot `RB` on `15,624` rows, `TE` in `TE` on `16,627`, `WR` in `WR` on `30,086`), and `'PK'` is written `'K'` (`686` rows). `28` blank-slot rows then repeat a row of the same player in the same slot at the same depth, and Denver listed its kicker under both `'K'` and `'PK'` in weeks 16–17 of 2019 (`2` more rows), so `depth_chart_week` has `30` rows fewer than the clean files (`328,763`). The blank-slot rule still gives `9` team-weeks two QB1 rows, both listed so by upstream: Taysom Hill with no slot beside Jameis Winston (`NO`, 2022 weeks 1–7) and Aaron Rodgers with no slot beside Zach Wilson (`NYJ`, 2023 weeks 17–18).
- **Teams and players:** `club_code` is the code of the era (`OAK`, `SD`), as in the schedule. Every chart player is on that team's weekly roster in the same season, and on that week's roster in `89%` of rows.
- **Games:** every played team-game from 2016 to 2024 has a chart of its own week and game type, and no chart matches two games. The team-weeks whose chart has no game are `288` bye weeks, `288` charts of the regular-season week after the schedule's last (one per team and season, labelled `REG` also for the `92` teams playing a wild-card game that week), and `82` charts labelled with the next playoff round for a team that lost the round before.
- **Timing**, measured on `depth_chart_week`: a chart reflects the team's previous game. Its QB1 started the game the chart is attached to in `89.0%` of `4,943` team-games (`85.5–91.7%` a season). In the `483` games where a team started a different quarterback than in its previous game, the chart attached to the game lists the previous starter first in `72.5%` and the new one in `23.0%`; the chart of the following week lists the new one first in `62.0%` and the previous one in `34.2%` (`474` games). So the chart of week N was made before game N, and the chart of week N+1 already knows who started it.
- **Checks:** `core_depth_chart_week_players_on_the_team` fails on a chart player not listed with that team in `player_week_availability` that season. `core_depth_chart_week_covers_every_game` fails on a played team-game without a chart. `core_depth_chart_week_made_before_its_game` fails when, over the games with a new starting quarterback, the chart lists the new starter first at least as often as the previous one.
- **Snapshots** (`2025+`): `depth_chart_snapshot` keys on `(snapshot_utc, team, pos_id, pos_rank)` (dropping upstream's raw text `dt`), fills a missing `gsis_id` through `players.espn_id` or an `espn_id` that the weekly rosters give to one player only, and fills a blank `full_name` (upstream `player_name`) from `players` or the roster. Upstream `pos_abb` is renamed `depth_position` (with `'PK'` → `'K'`); `pos_rank` keeps upstream's name and meaning.
- **One chart per game (`game_depth_chart`, `2016+`)**, measured on 25 Nov 2026: the weekly chart for `4,952` team-games of `2016–2024` (`290,462` rows), and from 2025 the last whole snapshot before `kickoff_utc`. For the `896` played team-games of `2025–2026` (`64,843` rows) that snapshot was taken `0.3` to `40.2` hours before kickoff, median `10.7`. The `218` team-games not yet played (`16,061` rows) hold the newest snapshot, `18` to `1,115` hours ahead of kickoff, and later builds replace it.
- **Whole snapshots:** upstream sometimes publishes a team's chart cut short. `29` of `17,216` team-snapshots lack a quarterback, running back, receiver or tight end, a defence, or special teams (`2` to `87` rows, median `47`; a whole one has `57` to `110`, median `76`), and the build passes over them. One was the last before a kickoff: Arizona's chart for `2025_07_GB_ARI` had `44` rows, and the game now has the `76`-row chart of the day before.
- **Not translated:** the two sources sit side by side. Every depth-chart table writes the kicker as `'K'` and names its position column `depth_position`. Nothing else is translated: `74` of the `105` position words appear only in the weekly charts, on `85,111` of their rows (`CB`, `DE`, `DT`, `S`, `LB`), `pos_slot` is `0` on every weekly row, and `depth_rank` is the weekly chart's `depth_team` (first, second or third string) but, for a snapshot, the player's place in the order of his position and slot. Filter on `source_kind` before comparing seasons.
- **Two ranks for a snapshot row:** `depth_chart_snapshot.pos_rank` is upstream's, the player's place among everyone at his position. `game_depth_chart.depth_rank` counts him within his slot. They differ on `6,591` of the `80,904` snapshot rows of `game_depth_chart` (`8.1%`), `6,580` of them wide receivers: Greg Dortch in `2025_01_ARI_NO` is `pos_rank` `4` and, in slot `1`, `depth_rank` `2`.
- **Checks:** `core_game_depth_chart_covers_played_games` fails on a played team-game without a chart. `core_game_depth_chart_names_the_starting_quarterback` fails when the quarterback a kind of chart lists first is `game.home_qb_id` / `away_qb_id` in fewer than `75%` of its played team-games (measured: weekly `88.9%`, `85.9–91.8%` a season; snapshot `92.4%`, `91.6–93.9%`), as it would if charts were attached to the wrong game or team.

### 2.16 Play Order (`pbp.order_sequence` → `play`)
Measured on 25 Nov 2026 on the play-by-play files upstream published that day.
- `order_sequence` is empty on every play of 1999 and 2000 and filled from 2001. A value repeats within a game `74` times in `11` games, `36` of them in `2011_13_DET_NO`, where `37` plays share one value.
- Ordered by `order_sequence` and then `play_id`, no score goes down within any game from 2001. Ordered by `play_id`, a score goes down on `14–62` plays a season from 2001 to 2021 and on `227–275` a season from 2022 to 2025.
- **Check:** `core_scores_never_go_down_in_play_order` (`warn`) lists a play from 2001 with no `order_sequence`, and a play whose score is lower than the play before it in that order.

### 2.17 Stats Credited to a Team (`stats_player_week` rows with no player)
Measured on 25 Nov 2026 on `stats_player_week`, `stats_team_week` and the rows ingest set aside.
- From 2001, each week has exactly one row with no `player_id` (`541` weeks), filed under one of that week's games and teams. It holds what upstream credits to a team rather than a player across all of that week's games: from 2016, `59` safeties and `2,538` penalties. Ingest sets it aside in `data/set_aside/stats_player_week/`.
- On the plays, `32` of the `62` safety plays of 2016–2026 in the games with such a safety are penalties in the end zone, `15` of them intentional grounding; of the others, the ones read are fumbles that went out of the end zone, from an aborted snap or a strip sack.
- So safeties add up by week, not by game. In every week from 1999 to 2026, `team_game`'s safeties equal `player_game`'s plus the set-aside row's (2016–2026: `160` = `101` + `59`); per game the two differ in `2–21` games a season. A DraftKings defense takes its safeties from `team_game`, which `core_team_points_equal_schedule` ties to the score.
- **Check:** `core_safeties_add_up_each_week` (`warn`) lists a week where they do not.

### 2.18 Starting Quarterbacks and Rest in the Schedule (`schedules` → `game`)
Measured on 25 Nov 2026 on the schedule upstream published that day.
- **Quarterbacks:** for played games, `game` replaces a listed `home_qb_id` / `away_qb_id` who did not play or threw zero passes (while another quarterback threw a pass), or whose `player` name disagrees with a non-empty listed `home_qb_name` / `away_qb_name` that matches play-by-play, with the first quarterback to pass or rush in `pbp` (or highest-attempt quarterback in `stats_player_week`). `home_qb_name` and `away_qb_name` are taken from `player` via the resolved quarterback ID. Unplayed games keep `schedules`' pre-game IDs.
- **Rest:** `game` computes `home_rest` and `away_rest` directly from `gameday - lag(gameday)` per `(season, team)`, keeping the schedule's rest (`7`, or `14` for the five teams whose first game was in week 2: `SD` 1999, `CIN` 2000, `ARI` 2001, `MIA` and `TB` 2017) for each team's first game of a season and counting the abandoned `2022_17_BUF_CIN` game of 2 January 2023 as a game day (Section 2.13). The recount differs from `schedules` on `32` team-games in weeks 16–17 of `2019` and weeks 15–18 of `2021` (Saturday games and moved games).

### 2.19 Pass-Through Column Coverage and Era Transitions (`play` and `player_game`)
Measured on 25 Nov 2026 across all `28` seasons (`1999–2026`) of `core/play` (`414` columns, `1,308,081` plays: `795,360` in `1999–2015`, `512,721` in `2016–2026`) and `core/player_game` (`249` columns, `580,953` rows: `312,670` in `1999–2015`, `268,283` in `2016–2026`).

- **`core/play` (`414` columns):**
  - **Zero non-finite floats:** `0` `NaN` or `Inf` values across all `201` `DOUBLE` columns (`core_no_nonfinite_floats_in_play`).
  - **Always `0%` filled (`2` columns):** `lateral_sack_player_id` and `lateral_sack_player_name` are null in all `28` seasons.
  - **Early-era onsets and legacy columns:** `1999–2000` lack `order_sequence`, `start_time`, `nfl_api_id`, `play_clock`, `play_deleted`, `play_type_nfl`, `special_teams_play`, `drive_yards_penalized`, `weather`, and `xpass` (which begin in `2001`). `end_yard_line` (`86.2%` in `2001`, `85.9%` in `2002`) and `st_play_type` (`0.1%` in `2001–2002`) are populated only in `2001–2002` and `0%` elsewhere. `drive_real_start_time` begins in `2003` (`93.5–98.9%`). `air_yards`, `air_epa`, `yac_epa`, `cp`, `cpoe`, and `xyac_*` begin in `2006`. `end_clock_time` jumped from `0.0%` (`2003–2018`, `2020–2021`; `0.3%` in `2019`) to `74.6%` (`2022`) and `82.7–84.4%` (`2023–2026`).
  - **Participation (`pbp_participation`, `2016–2025` vs `2026`):** `offense_personnel`, `defense_personnel`, `offense_formation`, `defenders_in_box`, `offense_players`, and `defense_players` are `99.03–100.00%` filled on `2016–2025` scrimmage plays (`pass`, `run`) and `0%` in `2026` (until `pbp_participation_2026.parquet` is published after the season). Overall play fill jumped from `74.8–77.4%` (`2016–2022`, scrimmage only) to `92.6–93.0%` (`2023–2025`, special teams included), while the derived `offense_*_count` and `defense_*_count` columns remain gated to scrimmage plays (`0%` on kickoffs, punts, extra points, and field goals). `defense_man_zone_type` and `defense_coverage_type` begin in `2018` (`92.4–99.9%` of passes in `2018–2025`). `ngs_air_yards` was filled on `85.3–90.7%` of `qb_dropback = 1` plays in `2016–2022` and dropped to `0.0%` in `2023–2026` when the participation source switched to FTN. As noted in Section 2.11, `offense_formation` and `route` also changed value vocabularies in `2023+`.
  - **FTN charting (`ftn_*`, `2022` vs `2023–2026`):** In `2022`, FTN omitted `kickoff` (`3/2,841`), `extra_point` (`0/1,257`), and `starting_hash`/`qb_location` on punts, field goals, kneels, and spikes. From `2023–2026`, across all charted games (`ftn_is_play_action IS NOT NULL`), `ftn_is_play_action`, `ftn_starting_hash`, and `ftn_qb_location` are `100.000%` filled on all `8` active play types (`pass`, `run`, `punt`, `field_goal`, `kickoff`, `extra_point`, `qb_kneel`, `qb_spike`: `154,110 / 154,110` plays), and `ftn_read_thrown` is `100.000%` filled on `pass` (`72,009 / 72,009` passes).
  - **Tackle charting shift (`2024–2026`):** In `2016–2026`, `tackle_with_assist = 1` agrees `100%` with `tackle_with_assist_1_player_id IS NOT NULL` (`0` mismatches; `5` single-play mismatches in `2003–2015`). Beginning in `2024`, upstream shifted assisted-tackle charting from `tackle_with_assist_1_*` (`3,725` plays in `2023` → `2,567` in `2024` → `703` in `2025` → `274` in `2026`) into `assist_tackle_2_*` (`4,787` → `6,144` → `8,177` → `4,988`).
  - **Dynamic Kickoff & international neutral sites (`2024–2026`):** `kickoff_returner_player_id` / `name` jumped from `36.1–40.6%` of kickoffs (`2016–2022`), `25.0%` (`2023`), and `33.4%` (`2024`) to `74.2%` (`2025`) and `79.8%` (`2026`), and is never filled outside `play_type = 'kickoff'`. All `play.surface` nulls in `2024–2026` (`2` games in `2024`, `7` in `2025`, `6` in `2026`) belong exclusively to the `15` international neutral-site games (Section 2.13).

- **`core/player_game` (`249` columns):**
  - **Zero non-finite floats:** `0` `NaN` or `Inf` values across all `78` `DOUBLE` columns (`core_no_nonfinite_floats_in_player_game`). `1999–2008` `NaN`/`Inf` values in `target_share`, `air_yards_share`, and `wopr` are stripped to `NULL` at build time, and all three share columns are `100.00%` filled across `2009–2026`.
  - **`2013+` and `2016+` onsets:** `snap_counts` begins in `2013` and fills `99.93–100.00%` of rows per season in `2016–2026` (`offense_snaps`, `defense_snaps`, and `st_snaps` are always null or non-null together). `roster_position` begins in `2016` and is filled on every `2016–2026` row. `expected_*` (`21.0–22.3%`), `ngs_pass_*` (`2.1–2.3%`), `ngs_rec_*` (`4.8–6.2%`), and `ngs_rush_{efficiency,pct_8_box,avg_time_to_los}` (`2.1–2.3%`) also begin in `2016`.
  - **`2018+` onsets:** `ngs_rush_{expected_yards,ryoe,ryoe_per_att,pct_over_expected}` (`2.05–2.26%`) and all `26` `pfr_*` columns (`pfr_pass_times_pressured`: `2.50–2.71%`; `pfr_rush_yards_before_contact`: `8.55–9.17%`; `pfr_rec_drops`: `16.74–17.98%`; `pfr_def_pressures`: `29.78–31.90%`) are `0%` in `2016–2017` and begin in `2018`.
  - **`short_name` nulls in `2016`:** `player_game.short_name` has `497` (`2.08%`) nulls in `2016` (compared to `0` in `2017` and `1–21`/yr in `2018–2026`), all on `has_stat_line = false` snap-only rows where `player.short_name` is null.

- **Why `quality_report.json` reports `null_rates_since_2016` and `null_rates_latest_season` separately:** All-era (`1999–2026`) null rates dilute or mask `2016+` and current-season behavior on seasonal tables. For example, on the baseline lake: `player_game.roster_position` shows `0.5382` all-era vs `0.000004` (`2016+`) and `0.0000` (`2026`); `play.order_sequence` shows `0.0700` all-era vs `0.0000` (`2016+`); `team_game.team_vig_free_win_probability` shows `0.2652` all-era vs `0.0003` (`2016+`); `play.offense_rb_count` shows `0.7141` all-era vs `0.2706` (`2016+`), `0.2261` (`2025`), and `1.0000` (`2026`, missing participation); and `game.home_implied_total` shows `0.0105` all-era vs `0.0260` (`2016+`) and `0.2904` (`2026` unplayed games). Non-seasonal tables (`player`, `depth_chart_snapshot`) leave `latest_season` null and the era dicts empty.

---

## 3. Calibrated check rules

Every rule below returns failing rows (`0` rows = pass). Hard rules (`error`) block publishing; warnings (`warn`) print loudly without stopping the run. A rule whose query cannot be run, because a file it reads is unreadable or has lost a column, blocks publishing whatever its level. Sections 3.2 and 3.3 use the names the checks have in `nfl_lake/checks.py`.

### 3.1 Measured Historical Comparison: `1999–2015` vs `2016–2026`

This side-by-side comparison explains why **`2016+` is dramatically cleaner** for strict enforcement:

| Totals that must agree | 1999–2015 (9,008–9,030 team-games) | 2016–2026 (5,848 team-games) | Root Cause of 1999–2015 Diffs |
|---|---|---|---|
| `sum(passing_tds) == sum(receiving_tds)` | **0 diffs** | **0 diffs** | Exact across all 28 seasons |
| `sum(stats_player_week) == stats_team_week` (all 12 core stat cols) | 1–5 diffs per col | **0 diffs across all 12 cols** | Early-era null-key / legacy stat quirks |
| `derived_pts(stats_team_week) == schedules` score | 22 missing team rows; 18 point diffs | **0 missing, 0 diffs** | `1999–2000` 3 play-less games; `2001–2002` JAX home rows missing & rolled into visitor |
| `sum(pbp.passing_yards) == stats_team_week.passing_yards` | 16 diffs (max 311 yds) | **0 diffs** | Early-era PBP gaps |
| `sum(pbp.rushing_yards + lateral_rushing_yards) == stats_team_week.rushing_yards` | 41 diffs (max 223 yds) | **0 diffs** *(27 diffs without laterals!)* | Laterals explain 100% of 2016+ diffs |
| `sum(pbp.pass_td / rush_td) == stats_team_week` | 13 diffs each | **0 diffs** | Early-era PBP gaps |
| `receptions <= targets` | 21,583 violations (`2002–2008`) | **0 violations** | `targets` wasn't tracked reliably until 2009 |
| `completions <= attempts` | **0 violations** | **0 violations** | Exact across all 28 seasons |
| `stats_team_week` `(attempts - targets)` gap | p95 = `41.0`, max = `66` | p50 = `1.0`, p95 = `4.0`, p99 = `5.0`, max = `9` (`0` cases `< 0`) | Same pre-2009 target gap |
| `snap_counts` `sum(offense_pct)` per team-game | `10.80`–`11.03` (2013–2015) | p0.5 = `10.97`, p50 = `11.00`, p99.5 = `11.05`; 2 outliers (`10.34`, `10.49`) | PFR used wrong denominator on 2019 KC Weeks 16–17; raw `sum(offense_snaps)/max(offense_snaps)` = exact `11.000` on both |

### 3.2 Clean layer (`data/clean/`): cross-dataset health checks

| Rule | Level | Exact Condition | Known Historical Exceptions |
|---|---|---|---|
| `clean_reg_game_counts` | `error` | Completed seasons in `schedules` have `248` REG (`1999–2001`), `256` REG (`2002–2020`), `272` REG (`2021+`). | `2022` has `271` REG (cancelled Week 17 BUF–CIN). |
| `clean_no_orphan_game_ids`, `clean_participation_no_orphan_game_ids`, `clean_ftn_no_orphan_game_ids` | `error` | `0` `game_id`s in `pbp`, `stats_player_week`, `stats_team_week`, `snap_counts`, `pfr_week_*`, `pbp_participation`, `ftn_charting` missing from `schedules`. | None (`0` orphans across all 10 sources). |
| `clean_played_games_in_core_feeds` | `error` | Every played game in `schedules` from before the latest season, or with a `gameday` more than two days before today's UTC date, appears in `pbp`, `stats_player_week`, `stats_team_week`, and from 2013 `snap_counts`. | `1999_01_BAL_STL`, `2000_03_SD_KC`, `2000_06_BUF_MIA` missing from `pbp`/`stats_*`. |
| `clean_played_games_in_core_feeds_recent_lag` | `warn` | A latest-season played game with a `gameday` of today's UTC date or the two days before is missing from `pbp`, `stats_player_week`, `stats_team_week`, or `snap_counts`. `build-core` then waits (exit `3`) and leaves the published core layer as it is. | How long a game takes to reach every feed has not been measured. |
| `clean_ftn_in_season_lag`, `clean_pfr_in_season_lag` | `warn` | Played games since 2022 not yet in `ftn_charting`, and since 2018 not yet in `pfr_week_pass`. | On the measurement date: 1 game and 12 games. |
| `clean_expected_points_in_season_lag` | `warn` | Played games since 2016 not yet in `expected_fantasy_points_week`. | None on 24 Nov 2026. |

### 3.3 Core tables (`data/core/`): publish-time checks

All rules below run on `data/core/` in staging **before** publishing. Strict rules apply to **`season >= 2016`** (or all seasons where noted as `all`).

| Family | Rule | Level | Scope | Exact Check |
|---|---|---|---|---|
| **Shape & Joins** | `core_keys_unique` | `error` | all | Primary key unique + non-null on every core table. |
| **Shape & Joins** | `core_zero_join_fanout` | `error` | all | `count(game) == count(schedules)`, `count(player) == count(players)`, `count(play) == count(pbp)`, `count(depth_chart_snapshot) == count(depth_charts_snapshot)`, `count(depth_chart_week) ==` the distinct `depth_charts_week` rows once a missing slot is the player's position and `'PK'` is normalized to `'K'` (Section 2.15), `count(team_game) == 2 * count(played games in game)` (`2016+`). For `player_game`: rows with `has_stat_line` `== count(stats_player_week)`, and all rows `==` the stat lines plus the `snap_counts` rows whose player the build names and who have no stat line in that game (Sections 2.4 and 2.8). |
| **Shape & Joins** | `core_one_game_per_player_week` | `error` | all | No player has `player_game` rows in two games of one week (Section 2.8). |
| **Totals** | `core_box_scores_add_up_except_known_games` | `error` | all | Every played game has `box_scores_add_up` true except the `20` games listed in `nfl_lake/checks.py` (Section 2.13). |
| **Standardization** | `core_weather_text_agrees_with_schedule` | `error` | all | Where the schedule has a temperature, the weather text has one for at least half of the games and agrees within 3°F for at least `95%` of them (measured: `98.8%`; Section 2.13). |
| **Standardization** | `core_ngs_percentages_from_0_to_1` | `error` | `2016+` | The median of each of the four Next Gen Stats percentages in `player_game` is non-null and lies in `0.05–1` (measured: `0.152`, `0.645`, `0.200`, `0.261`; Section 2.12). |
| **Standardization** | `core_personnel_counts_steady_across_seasons` | `error` | seasons in `clean/pbp_participation` | Non-null `offense_rb_count` and `defense_db_count`, with (`>= 1,000` plays) 1 RB and 1 TE on `40–80%` of pass and run plays and `4.5–5.2` defensive backs on average (measured: `58.8–64.7%`, `4.77–4.89`; Section 2.11). |
| **Shape & Joins** | `core_passers_are_quarterbacks_on_the_roster` | `error` | `2016+` | At least `99%` of `player_game` rows with `10` or more pass attempts have `roster_position` `QB` (measured: `100%`; Section 2.9). |
| **Standardization** | `core_player_labels_agree_across_tables` | `error` | all | `player_game.full_name` and `career_position` are `player`'s, and `player_game.roster_position` is that of the player's roster row in `player_week_availability`, on at least `99%` of rows (measured: all; Section 2.9). |
| **Shape & Joins** | `core_team_game_symmetry` | `error` | `2016+` | Every played game has exactly 2 `team_game` rows (1 home, 1 away) with matching reciprocal `opponent`. |
| **Shape & Joins** | `core_players_bridge_ids_unique` | `error` | all | `players.pfr_id` and `players.espn_id` have `0` duplicates among non-null values. |
| **Shape & Joins** | `core_foreign_keys_hold` | `error` | all / `2016+` | Every `game_id` in `team_game`, `player_game`, `play` and `game_depth_chart`, and every non-null `depth_chart_week.game_id`, exists in `game`; from 2016, `100%` of `player_game.gsis_id` exist in `player.gsis_id`. |
| **Shape & Joins** | `core_snap_join_coverage` | `error` | `2016+` | `>= 99.5%` of `snap_counts` QB/RB/WR/TE rows resolve to `player.gsis_id` via `pfr_id` (measured: `99.85%`). |
| **Shape & Joins** | `core_depth_chart_week_players_on_the_team` | `error` | `2016–2024` | Every `depth_chart_week` player is listed with that team in `player_week_availability` in the same season (measured: all; Section 2.15). |
| **Shape & Joins** | `core_depth_chart_week_covers_every_game` | `error` | seasons in `depth_chart_week` | Every played team-game has `depth_chart_week` rows with its `game_id` (measured: all; Section 2.15). |
| **Point in time** | `core_depth_chart_week_made_before_its_game` | `error` | `2016–2024` | Over the games where a team's starting quarterback changed, the chart of the game lists the previous starter as QB1 more often than the new one (measured: `72.5%` against `23.0%`; a chart one week later: `34.2%` against `62.0%`; Section 2.15). |
| **Point in time** | `core_scores_never_go_down_in_play_order` | `warn` | `2001+` | Every play has an `order_sequence`, and within a game, ordered by it and then `play_id`, no score is lower than on the play before (measured: none; Section 2.16). |
| **Standardization** | `core_participation_lists_eleven_per_side` | `warn` | seasons with participation except 2016, 2018, 2019 | No team-season has more than `20` pass or run plays whose offense or defense list holds other than 11 players (measured: at most `8`; Section 2.11). |
| **Totals** | `core_safeties_add_up_each_week` | `warn` | all | Each week, `team_game` safeties `==` `player_game` safeties `+` those of the set-aside rows with no player (measured: every week; Section 2.17). |
| **Shape & Joins** | `core_ngs_weekly_join_complete` | `error` | `2016+` | After dropping `week=0` and mapping SB week (`22->21`, `23->22`), `0` weekly NGS rows fail to join `player_game`. |
| **Shape & Joins** | `core_expected_points_rows_in_player_game` | `error` | `2016+` | Every `expected_fantasy_points_week` row has a `player_game` row of the same game, player and team (measured: all `109,061`; Section 2.14). |
| **Totals** | `core_expected_points_agree_on_receptions` | `error` | `2016+` | Per season, at least `99.5%` of `expected_fantasy_points_week` rows have `player_game`'s receptions (measured: `99.91–100%`; Section 2.14). |
| **Standardization** | `core_only_32_current_teams` | `error` | all | Every non-null team column across every core table (including `game_depth_chart.team`) is in the 32 current NFL franchise codes (zero `OAK`, `SD`, `STL`, `LAR`, `''`). |
| **Standardization** | `core_kickoff_utc_valid` | `error` | `2000+` | `game.kickoff_utc` is non-null UTC and never falls in `04:00–12:59` UTC. |
| **Standardization** | `core_injury_report_times_in_the_afternoon` | `error` | `2016+` | Every season from `2016` to `2024` in `player_week_availability` has `injury_report_modified_utc` timestamps (upstream dropped `date_modified` in 2025), and per season with timestamps their median falls between `13:00` and `18:00` US Eastern (measured: `14.82–15.50`; Section 2.7). |
| **Totals** | `core_pass_td_equals_rec_td` | `error` | all | `sum(player_game.passing_tds) == sum(player_game.receiving_tds)` per `(game_id, team)`. |
| **Totals** | `core_player_sums_equal_team` | `error` | `2016+` | `sum(player_game)` == `team_game` for all 12 core cols (`completions`, `attempts`, `passing_yards`, `passing_tds`, `passing_interceptions`, `carries`, `rushing_yards`, `rushing_tds`, `receptions`, `targets`, `receiving_yards`, `receiving_tds`). |
| **Totals** | `core_team_points_equal_schedule` | `error` | `2016+` | Derived `team_game` points (`6*(pass+rush+def+st+fum_rec TDs) + 3*fg_made + pat_made + 2*(rush_2pt+rec_2pt+def_2pt+def_safeties)`) == `game.home_score` / `away_score`. |
| **Totals** | `core_pbp_equals_team_boxscore` | `error` | `2016+` | `sum(play)` == `team_game` for `passing_yards`, `rushing_yards + lateral_rushing_yards`, `pass_touchdown`, and `rush_touchdown` per `(game_id, team)`. |
| **Totals** | `core_targets_vs_attempts_gap` | `error` | `2016+` | `0 <= team_game.attempts - team_game.targets <= 15` (measured max: `9`). |
| **Totals** | `core_snap_teams_consistent_within_game` | `error` | all | Within a game, `snap_counts` lists every player who has a stat line for one team under one team: the game is listed as played or wholly under the other team, never partly (Section 2.6). |
| **Totals** | `core_full_time_offense_one_snap_count` | `error` | all | Within a `player_game` team-game, every row with `offense_pct = 1` has the same `offense_snaps` (measured: `0` exceptions; Section 2.6). |
| **Totals** | `core_snap_11_player_physics`, `core_snap_pct_11_player_warn` | `error`, `warn` | `2016+` | `error` if `sum(offense_snaps) / max(offense_snaps)` outside `[10.0, 12.0]` (measured: `10.275–11.830`, p0.5–p99.5 = `10.986–11.015`); `warn` if `sum(offense_pct)` outside `[10.5, 11.5]` (flags only the 2 known 2019 KC PFR-denominator games). |
| **Domain Bounds** | `core_stat_ranges_valid` | `error` | `2016+` | `completions <= attempts`, `receptions <= targets`, `fg_made <= fg_att`, `pat_made <= pat_att`, `sack_yards_lost <= 0`, `def_sack_yards >= 0`, counts `>= 0`, `offense_pct` / `defense_pct` / `st_pct` in `[0, 1]`, no zero-snap `has_stat_line = false` rows, `passing_yards` in `[-50, 650]`, `rushing_yards` in `[-60, 350]`, `receiving_yards` in `[-50, 380]`. |
| **Standardization** | `core_starting_qb_played` | `error` | `2016+` | Every played game's `home_qb_id` and `away_qb_id` played at least one offensive snap in `player_game`. |
| **Standardization** | `core_rest_days_agree_with_schedule` | `error` | seasons with `100`+ team-games | `home_rest` and `away_rest` equal the schedule's own rest on at least `95%` of a season's team-games (measured: they differ on `32` team-games in all, at most `20` in a season; Section 2.13). |
| **Domain Bounds** | `core_weather_bounds_valid` | `error` | all | `temp` in `[-25, 125]` F and `wind` in `[0, 55]` mph. |
| **Standardization** | `core_wind_text_agrees_with_schedule` | `error` | all | Where `schedules.wind` is in `0..55`, weather text has a wind for `>= 75%` of games and agrees within 5 mph for `>= 95%` of those. |
| **Standardization** | `core_home_surface_this_season` | `warn` | latest season | Every played Home game has a `surface`, and the played Home games of one stadium list one surface (measured: both hold in 2026; Section 2.13). |
| **Domain Bounds** | `core_no_nonfinite_floats_in_player_game` | `error` | all | Zero `NaN` or `Inf` across every `FLOAT`/`DOUBLE` column discovered in `player_game` (`78` columns on the full lake). |
| **Domain Bounds** | `core_no_nonfinite_floats_in_play` | `error` | all | Zero `NaN` or `Inf` across every `FLOAT`/`DOUBLE` column discovered in `play` (`201` columns on the full lake). |
| **Coverage & Gating** | `core_player_game_pass_through_coverage` | `error` | `2009+` (`>= 1,000` rows/season) & all | `2009+` shares (`target_share`, `air_yards_share`, `wopr` `>= 99%`) and `2016+` `roster_position` & snaps (`>= 99%`) across all seasons, plus aligned snap-count nulls across all seasons. |
| **Coverage & Gating** | `core_player_game_feed_coverage_by_week` | `error` | `2016+`: each regular-season week, and each season's postseason as one period, with `>= 500` rows, leaving out the rows of the latest two played weeks of the latest season | NGS (`ngs_pass_cpoe`, `ngs_rush_efficiency`, `ngs_rec_avg_separation` `>= 1%`), `expected_total_fantasy_points` (`>= 15%` when `clean/expected_fantasy_points_week` exists), and from 2018 `ngs_rush_ryoe` and the PFR feeds (`pfr_pass_times_pressured` `>= 1%`, `pfr_rush_yards_before_contact` `>= 5%`, `pfr_rec_drops` `>= 10%`, `pfr_def_pressures` `>= 20%`) are filled in each period, so a feed that stops during a season stops the build once it is two weeks behind, and one missing from a postseason stops it too. A postseason week has too few rows for a floor of its own (`88`–`564`), and pooled they hold `977`–`1,217` a season; a regular-season week holds `1,159` or more, apart from the latest. Measured on 26 Nov 2026: the lowest of the `195` periods are `1.80%`, `1.72%`, `3.81%`, `19.62%`, `1.72%`, `2.22%`, `7.84%`, `15.71%`, `22.89%`, and of the `10` postseasons `2.05%`, `1.73%`, `4.35%`, `19.62%`, `1.73%`, `2.31%`, `8.24%`, `16.24%`, `27.19%`; the feeds missing from all of 2026 fail `10` weeks, missing from weeks 9–12 fail `2`, missing from weeks 11–12 or from weeks 1–2 at week 2 fail none; the NGS, the expected points or the PFR feeds missing from the 2024 postseason fail it, and so do the NGS of its wild-card week alone. |
| **Standardization** | `core_play_pass_through_gating_valid` | `error` | all | `was_pressure`, `defense_man_zone_type`, `defense_coverage_type`, and `ftn_read_thrown` are null when `play_type != 'pass'`; `number_of_pass_rushers`, `time_to_throw`, `route`, and `ngs_air_yards` are null when `qb_dropback != 1`; and all six personnel counts are null on `kickoff`, `punt`, `extra_point`, and `field_goal`. |
| **Coverage & Gating** | `core_play_participation_coverage` | `error` | seasons in `clean/pbp_participation` (`>= 1,000` scrimmage plays) | When `pbp_participation` is present for a season on disk, `offense_personnel`, `defense_personnel`, `offense_formation`, `defenders_in_box`, `offense_players`, `defense_players`, `offense_rb_count`, and `defense_db_count` are each `>= 98%` filled on `pass`/`run` plays (excludes `2026` until `pbp_participation_2026` exists). |
| **Coverage & Gating** | `core_play_ftn_coverage_since_2023` | `error` | `2023+` games in `clean/ftn_charting` (`>= 50` eligible plays) | Within `2023+` games listed in `clean/ftn_charting` with `>= 50` eligible plays, `ftn_is_play_action`, `ftn_starting_hash`, and `ftn_qb_location` are filled on every play of the `8` active play types and `ftn_read_thrown` on every `pass` play (gated on `ftn_charting` existing; measured: all `1,018` such games of 2023–2026, so one missing value fails). |
| **Standardization** | `core_play_tackle_with_assist_consistent` | `error` | `2016+` | `tackle_with_assist = 1` iff `tackle_with_assist_1_player_id` is non-null (`0` mismatches in `2016–2026`). |
| **Shape & Joins** | `core_snap_only_position_compatible` | `error` | `2016+` | Snap-only players off that week's roster with `>= 20` offensive snaps do not map to defensive players. |
| **Standardization** | `core_betting_columns_point_the_right_way` | `error` | all | The team with `team_vig_free_win_probability` above `0.5` is the one `favored_by` favours in at least `97%` of team-games (measured: `99.59%`), and points scored correlate more with the team's own `team_implied_total` than with `opponent_implied_total` (measured: `0.394` against `-0.121`). Home and away exchanged in either column fails it. |
| **Totals** | `core_team_def_sacks_matches_play` | `error` | `2016+` | `team_game.team_def_sacks` equals `sum(play.sack)` for that defense per `(game_id, team)` (measured: `0` mismatches across `5,848` team-games). |
| **Totals** | `core_fumble_recovery_tds_split_reconciles` | `error` | `2016+` | `player_game.offensive_fumble_recovery_tds + defensive_fumble_recovery_tds <= fumble_recovery_tds` (differing only by special-teams recoveries) and both `team_game.offensive_fumble_recovery_tds` and `defensive_fumble_recovery_tds` reconcile with `sum(player_game)`. |
| **Totals** | `core_points_allowed_excluding_offense_agrees_with_opponent_stats` | `error` | `2016+` | `opponent_defensive_td_points` equals `6 ×` the opponent's own `def_tds + defensive_fumble_recovery_tds`, `opponent_safety_points` equals `2 ×` its `def_safeties`, and `points_allowed_excluding_offense` lies between `0` and `points_allowed` (measured: every team-game; Section 4.2). |
| **Point in time** | `core_game_depth_chart_names_the_starting_quarterback` | `error` | each `source_kind` with `100`+ played team-games | The quarterback the chart lists first is `game.home_qb_id` / `away_qb_id` in at least `75%` of played team-games (measured: weekly `88.9%`, snapshot `92.4%`; Section 2.15). |
| **Shape & Joins** | `core_game_depth_chart_covers_played_games` | `error` | `2016+` | Every played team-game has `game_depth_chart` rows. |
| **Anchors** | `core_anchor_games_exact` | `error` | pinned | Each pinned game in Section 5 that is in `game` matches the values the check pins for it. |
| **DraftKings** | `dk_kicker_buckets_exact` | `error` | `2016+` | `player_game.fg_made == fg_made_0_19 + fg_made_20_29 + fg_made_30_39 + fg_made_40_49 + fg_made_50_59 + fg_made_60_` (`0` diffs across `5,792` kicking games in `2016–2026`). |
| **DraftKings** | `dk_offense_reconciles_ppr` | `error` | `2016+` | DraftKings offensive points from `nfl_lake/draftkings.py` match `fantasy_points_ppr` plus the Section 4.2 rule deltas within `1e-6` (`0` diffs across `268,283` rows in `2016–2026`). |
| **DraftKings** | `dk_anchor_scores_exact` | `error` | pinned | Each pinned Section 5 anchor game present in `game` matches exact `fantasy_points_ppr` and DraftKings offense, kicker, and DST scores within `1e-6`. |

### 3.4 Features (`data/features/`): enforced publish-time checks & point-in-time measurements

Measured on 26 Nov 2026 on a build of this code from that day's core layer, across `2016–2026` (`6,066` scheduled and played team-games, `5,850` played team-games, `98,014` skill candidate rows, `94,078` of them in played games):

- **Game-day inactive status (`weekly_rosters.status` `'ACT'` vs `'INA'`):** On played weeks from 2019, `weekly_rosters` holds a median of `48` `'ACT'` players per team and `6.1` `'INA'` scratches on average (`0` to `11`; none in `117` of `4,248` team-weeks); the 2016–2018 rosters mark nobody `'INA'` (median `53` `'ACT'` a team). `0` of `8,777` `2016–2026` `'INA'` skill rows played. Before a game's inactive list is announced, its teams' players sit at `'ACT'`: the `30` teams of the `15` 2026 week `12` games without a score have `1,578` `'ACT'` rows (`~52.6` a team), and their only `11` `'INA'` rows are CHI's and DET's, whose game had kicked off when the core layer was built. `player_game_features` merges `roster_status IN ('ACT', 'INA')` into `on_active_roster` and never exposes `roster_status`.
- **Injury survivorship and candidate recall:** Across `2016–2026` `53`-man skill rows (`QB`, `RB`, `WR`, `TE`), `1,485` of `4,652` `Questionable` rows (`31.9%`) and `518` of `524` `Doubtful` rows (`98.9%`) did not appear in `core.player_game` and scored `0.0` DraftKings points. Defining `player_game_features` over the `53`-man active roster `UNION` Offense `game_depth_chart` skill slots keeps all `2,003` of those rows, with `target_draftkings_offense_points` `0`, and captures **`99.998%` (`522,480.4` of `522,492.6`)** of the skill DraftKings points scored in `2016–2026`: the `12.2` points it misses are `2` rows of 2016, and `2017–2026` is captured whole.
- **Pre-kickoff expected starting quarterback:** Across `572` `2016–2026` team-games where the actual starting quarterback changed from the team's prior game, upstream `clean.schedules` already holds the new starter in `553` (`96.7%`). Selecting the highest-ranked active-roster quarterback on Offense `game_depth_chart` not listed `'Out'` or `'Doubtful'` in `player_week_availability` uses only pre-kickoff data and matches the actual starter on **`93.62%` (`5,477 / 5,850`)** of played `2016–2026` team-games.
- **2016 roster statuses:** the 2016 weekly rosters list players who played that week as `RES` (`9` of them played offense snaps), `SUS` (`1`: Odell Beckham Jr. in `2016_03_WAS_NYG`, `67` snaps) or `DEV` (`1`). In 2016 a depth-chart player whose roster row has a status other than `ACT` or `INA` is a candidate and has `on_active_roster` true unless his injury report says `Out` (`78` rows, all `2016`); a depth-chart player with no roster row for his team that week has it false (`42` rows in 2016, none of whom played; measured on 26 Nov 2026 on a build from that day's core layer).
- **Positional points allowed in the `2015` lookback:** `core.player_game` has no `roster_position` before 2016 (`0` of `23,841` rows of 2015), so the eight `def_*_allowed_per_game_l8` positional columns classify 2015 rows by `career_position` (`RB`, `FB` and `HB` count as `RB`) and later rows by `roster_position`. The first eight 2016 games of each team reach back into 2015 (`256` team rows, weeks `1–9`); their WR DraftKings points allowed per game average `35.03` in week 1 and `36.58` in week 5, against `37.5` in week 10 (measured on 26 Nov 2026 on a build from that day's core layer).
- **Order within a position (`position_order_rank`):** a weekly chart lists several players at one depth rank (a fullback beside the halfback at `RB` 1; `LWR`, `RWR` and `SWR` all at `WR` 1), and a snapshot lists one starter per receiver slot. Within a depth rank the build puts a halfback before a fullback, then orders by the player's `offense_pct_l8` before kickoff (none last), then by `gsis_id`. Over played team-games, rank `1` is the team's leader in offense snaps at the position (ties to the lower `gsis_id`) in `66.0%` (RB) and `58.9%` (WR) of `4,952` team-games of 2016–2024 and `78.2%` and `57.8%` of `898` of 2025–2026; breaking ties by `pos_slot` and `gsis_id` instead gives `49.0%`, `37.0%`, `78.2%` and `55.3%` (measured on 26 Nov 2026 on builds from that day's core layer).
- **Enforced publish-time checks (`build_feature_validation_checks` in `nfl_lake/checks.py`):**
  - `features_one_game_per_player_week` (`error`): No player has `player_game_features` rows in two games of one `(season, week)`. A player traded during a week can stay on his old team's depth chart of that week: on the core layer of 26 Nov 2026, `81` player-weeks (`2016–2025`) list a player on one team's chart while that week's roster has him active on another team, `79` of them for a game the new team does not play, and in `10` of those the new team played earlier that week. The build passes over such a listing, so the old team's game gets no row for him.
  - `features_offensive_snap_takers_on_active_roster` (`error`): Every played `player_game_features` row whose player took an offensive snap (`core.player_game.offense_snaps > 0`) has `on_active_roster` true, since a player who plays was on the game-day roster whatever status the weekly roster gives him (measured on 26 Nov 2026 on a build from that day's core layer: `0` of `70,828` such rows of 2016–2026; without the 2016 rule above for depth-chart players with another roster status, `11`, all of 2016).
  - `features_no_post_kickoff_columns_exposed` (`error`): Neither feature table exposes post-kickoff game columns (`home_score`, `away_score`, `temp`, `wind`, `home_qb_id`, `away_qb_id`) or today-snapshot player/roster columns (`roster_status`, `career_position`, `latest_team`, `years_of_experience`).
  - `features_candidate_recall_of_dk_points` (`error`): Per season with `>= 100` played skill rows, `player_game_features` captures `>= 99.8%` (`2016`) and `>= 99.95%` (`2017+`) of realized skill DraftKings points.
  - `features_no_nonfinite_floats_and_valid_ranges` (`error`): Zero `NaN` or `Inf` across every float column and bounded rates/probabilities in `[0.0, 1.0]`.
  - `features_week5_plus_rolling_coverage` (`error`): On full seasons (`>= 200` Week `5+` rows), team rolling features have `0` nulls and active starter rolling features are `>= 90%` filled.
  - `features_per_game_league_means_near_their_median` (`error`): On every `(season, week)` with `>= 20` `team_game_features` rows, the league mean of each rolling `*_per_game_*` column lies within a factor of `4/3` of that column's median weekly league mean, so a window that counts games it cannot read as `0`, as the positional points allowed did with the `2015` lookback above, fails. Measured on 26 Nov 2026 on a build from that day's core layer: `193` such weeks (every regular-season week of 2016–2026, the 2026 weeks not yet played included) and `36` columns, whose weekly means run from `0.798` of their median (`def_draftkings_dst_points_per_game_l8`, 2020 week 7) to `1.251` (`def_rb_targets_allowed_per_game_l8`, 2018 week 7); with the 2015 positions read from `roster_position` alone, the eight positional `_l8` columns fail in 2016 weeks 1–7, from `0.0` in week 1. Eight columns are left out (`_PER_GAME_COLUMNS_WITHOUT_A_STEADY_LEAGUE_MEAN` in `nfl_lake/checks.py`), as their weekly means leave the band or come within 4% of it: the `_season` windows of DST points, takeaways and TE points allowed, which hold one game in week 2 (`0.67`–`1.52` of their medians); the `_l3` windows of DST points, takeaways and sacks (`0.73`–`1.29`); `def_fumble_recoveries_per_game_l8` (`0.77`–`1.325`); and `def_td_and_safety_events_per_game_l16`, which falls from `1.25` of its median over 2016 to `0.72` over 2026.
  - `features_expected_qb_pregame_integrity` (`error`): `expected_starting_qb_id` matches the actual starter in `>= 88%` of played team-games, and in at most `60%` of the `2016–2024` team-games whose starter differs from the team's previous game that season, where a pick made before kickoff from the depth chart and the injury report gets about half of them right and one that read the actual starter would get them all (measured on 26 Nov 2026 on a build from that day's core layer: `93.62%` of `5,850` played team-games and `238` of `480` such changes, `49.6%`; a copy given the actual starter on `98` of the changes it missed agrees on `70%` and fails).
- **Tests (`tests/test_features.py`):** `test_time_travel_zero_leakage_across_weekly_and_snapshot_eras` builds a synthetic lake of `4` teams and cuts its core at the kickoff of two weeks, one with a weekly chart and one with a snapshot (`'INA'` turned back into `'ACT'`, later scores, plays and snapshots removed); the target week's feature columns must equal those of the full build. Every game of each target week kicks off in the same slot, so the test cannot see a leak from an earlier game of that week. `test_row_order_invariance` reverses the row order of every core file of that lake and checks that the tables built from it are equal.
- **Rebuilds of the same input:** every sum and average of floats over a group adds its values in the order of a key that is unique within the group: `play_id` for a team-game's EPA and pass-rate-over-expected averages, the player's `gsis_id` for the positional DraftKings points allowed, `team_played_seq` and the absent teammate's `gsis_id` for the four vacated shares. Sums of whole numbers are exact in any order. How DuckDB adds up the frame of a window also depends on its thread count, which defaults to the number of logical cores: at 32 threads, four `_season` averages of TB's two 2023 playoff games (over its `17` and `18` games before them) differed from a 1- or 4-thread build by up to `3.6e-15`, so the build writes each feature table on one thread, whatever thread count its connection had. So builds of one core layer are identical bit for bit, also from a copy of it with the rows of every core file reversed (measured on 26 Nov 2026 on that day's core layer: builds from it and from the reversed copy, on connections that started at 1, 4 and 32 threads, have the same SHA-256 for both files; without the ordering of the EPA averages and the positional points, the build from the reversed copy differs on `6,064` of `6,066` team rows and `83,130` player rows, by up to `2.8e-14`). The synthetic lake of `test_row_order_invariance` holds one or two values in each such group, too few for the order of a float sum to show, so that test passes with or without the ordering.

---

## Planned Downstream Specifications (Not Yet Built)

Section 3.5 specifies planned checks for a future **Projections** module. No code executes them yet.

### 3.5 Projections (`data/projections/`, not built): publish-time checks
- **`inactive_and_bye_zero` (`error`):** Players listed `Out`/`IR` or on a bye week receive `0.0` projected points.
- **`team_projection_conservation` (`warn`):** Sum of projected team player touchdowns/points stays within a calibrated band of Vegas implied team totals from `spread_line` and `total_line`.
- **`walk_forward_backtest_gate` (`error`):** Chronological out-of-sample MAE/calibration beats (or stays within threshold of) the simple baseline before promoting a new model.
- **`lineup_legality` (`error`):** Salary `<= 50,000`, exact slot counts from [draftkings.yml](../catalog/draftkings.yml), unique players, players from `>= 2` NFL games.

---

## 4. DraftKings Scoring Specification (Resolves `SOURCE_INVENTORY.md` Open Question #1)

### 4.1 Exact Proven `nflverse` `fantasy_points_ppr` Formula
Tested across all **`486,957` rows (`1999–2026`)** with **zero (`0`) discrepancies**:

```sql
fantasy_points_ppr =
    0.04 * passing_yards + 4.0 * passing_tds - 2.0 * passing_interceptions
  + 0.10 * rushing_yards + 6.0 * rushing_tds
  + 0.10 * receiving_yards + 6.0 * receiving_tds + 1.0 * receptions
  - 2.0  * (sack_fumbles_lost + rushing_fumbles_lost + receiving_fumbles_lost)
  + 2.0  * (passing_2pt_conversions + rushing_2pt_conversions + receiving_2pt_conversions)
  + 6.0  * special_teams_tds
```

### 4.2 Exact Differences vs DraftKings Rules ([catalog/draftkings.yml](../catalog/draftkings.yml))
**`fantasy_points_ppr` does NOT match DraftKings scoring.** Do not train directly on `fantasy_points_ppr`; compute DraftKings points explicitly from stat columns because of **five exact differences**:

1. **Yardage bonuses (missing from `fantasy_points_ppr`):** `+3` for `passing_yards >= 300`, `+3` for `rushing_yards >= 100`, `+3` for `receiving_yards >= 100`.
2. **Interceptions:** DraftKings is `-1` (nflverse is `-2`).
3. **Fumbles lost:** DraftKings is `-1` (nflverse is `-2`). Also note: `fumbles_lost_total` differs from `sack_fumbles_lost + rushing_fumbles_lost + receiving_fumbles_lost` on `1,519` rows (`1999–2026`) and `445` rows (`448` extra fumbles lost, `0` rows `<` scrimmage fumbles lost) in `2016–2026`: `365` rows have `punt_returns > 0 OR kickoff_returns > 0`, and `80` rows have aborted snaps, laterals, interception/fumble returns, or special-teams fumbles. Use `player_game.fumbles_lost_total` for offensive/return players under DraftKings rules (`0` discrepancies in `dk_offense_reconciles_ppr` across all `268,283` `2016–2026` rows, measured on 26 Nov 2026).
4. **Offensive & DST fumble-recovery TDs & team sacks:** `fantasy_points_ppr` excludes `fumble_recovery_tds` completely. Importantly, `stats_player_week.fumble_recovery_tds` mixes **defensive** fumble-return TDs, **offensive** fumble-recovery TDs, and special-teams kicking-unit fumble-recovery TDs (`23` offensive scrimmage, `227` defensive scrimmage, and `11` kicking-unit special-teams TDs across `2016–2026`). `player_game` joins play-by-play (`play_type IN ('pass', 'run')`, excluding pick-six laterals where `interception = 1 AND td_player_id = interception_player_id`) to split `offensive_fumble_recovery_tds` and `defensive_fumble_recovery_tds`, while `team_game` carries `offensive_fumble_recovery_tds`, `defensive_fumble_recovery_tds`, and `team_def_sacks` (from opponent `sacks_suffered`, capturing team sacks credited to no individual player). Across all `5,848` `2016–2026` team-games, `team_game.fumble_recovery_tds - team_game.offensive_fumble_recovery_tds` (`261 - 23 = 238`) equals `team_game.defensive_fumble_recovery_tds` (`227`) plus kicking-unit special-teams fumble-recovery TDs (`11`) with `0` discrepancies; the one return-unit muffed-punt self-recovery TD (`2020_13_PHI_GB`, Jalen Reagor) is already recorded in `special_teams_tds = 1` (`fumble_recovery_tds = 0`). DST scoring in `nfl_lake/draftkings.py` therefore uses `team_def_sacks` for sacks and `def_tds + special_teams_tds + (fumble_recovery_tds - offensive_fumble_recovery_tds)` directly on `team_game`.
5. **DST `points_allowed_brackets` cannot use raw scoreboard totals:** DraftKings counts only points given up while the defence or special teams is on the field, and lists the plays that count ([catalog/draftkings.yml](../catalog/draftkings.yml), from the NFL Classic rules as read on 25 Nov 2026). `team_game.points_allowed_excluding_offense` is `points_allowed` less the two things that list leaves out:
   - **Opponent defensive touchdowns** (`opponent_defensive_td_points`): an interception or fumble return on a pass or run play. `621` of them in `580` team-games, `2016–2026`. The extra point or two-point try after one is listed without exception, so it stays in.
   - **Safeties** (`opponent_safety_points`): all `160` of `2016–2026`, each given to the side whose score rose. `59` of them have no player credit (Section 2.17), so they can only come from the team.
   - **What stays in although the offence or kicking unit was on the field:** returns of a blocked or missed field goal and returns of a two-point or extra-point try. The rules list both.
   - **Measured on 25 Nov 2026**, `2016–2026`: the figure differs from the scoreboard in `723` of `5,848` team-games and falls in another points-allowed bracket in `455`. Taking off the try points, field-goal returns and two-point returns as well, as these docs said before the rules were read, moves `156` team-games to the wrong bracket.
   - **Two sources agree:** the touchdowns and safeties are counted from play-by-play, and they equal the opponent's own `def_tds + defensive_fumble_recovery_tds` and `def_safeties` in every team-game from 2016 (before 2016 the touchdowns differ in `3` team-games). `core_points_allowed_excluding_offense_agrees_with_opponent_stats` fails the build when they stop agreeing.
   - **Punt/kickoff safeties and botched-snap TDs (explicit exclusion, measured 26 Nov 2026):** `points_allowed_excluding_offense` excludes the `13` punt/kickoff safeties (all `play_type = 'punt'`; `4` bracket changes) under `opponent_safety_points` and the `6` botched punt/FG snap TDs (all `play_type = 'run'`, `special_teams_play = 0`, `fumble = 1`; `6` bracket changes) under `opponent_defensive_td_points`.
6. **Kicker (`showdown` only):** Measured across `2016–2026` on `5,792` kicking rows (`fg_att > 0 OR pat_att > 0`): `0` mismatches between `fg_made` and the six distance buckets (`dk_kicker_buckets_exact`; `fg_made_0_19 + fg_made_20_29 + fg_made_30_39` = `3` pts, `fg_made_40_49` = `4` pts, `fg_made_50_59 + fg_made_60_` = `5` pts, `pat_made` = `1` pt). `36` kicking rows have `roster_position != 'K'` (`33` `P`, `2` `DB`, `1` `RB`), and `12` kicking rows (`11` distinct kickers) recorded offensive attempts/targets in the same game (`7` scoring non-zero offensive DraftKings points, e.g. Chris Boswell and Matt Prater throwing TD passes, Jason Sanders catching a TD), so `nfl_lake/draftkings.py` computes kicker points for any player with kicking stats regardless of `roster_position` and combines `offense + kicker` in Showdown.
7. **Showdown & Best Ball (`nfl_lake/draftkings.py`):** Showdown multiplies base points (`offense + kicker` for non-DST players, `dst` for DST) by `1.5` when `is_captain` is true. Best Ball scores `offense` only across `REG` weeks `1–17` (`rounds`: `1` = `1–14`, `2` = `15`, `3` = `16`, `4` = `17`), excluding NFL Week `18` (`16` `REG` games per season since `2021`) and all postseason games (`0` double-game weeks per team in `2016–2026`).

---

## 5. Pinned Real Anchor Games (Measured Ground Truth)

Ten real NFL records, measured from the lake. `core_anchor_games_exact` pins structural values and `dk_anchor_scores_exact` pins `fantasy_points_ppr` and DraftKings offense, kicker, and DST scores on every `build-core` and `verify`; the queries in `nfl_lake/checks.py` list what each check pins.

| # | Edge Case Tested | Game / Player | Measured Ground Truth |
|---|---|---|---|
| **1** | 2015 old team code (`OAK`→`LV`) + PFR snap join | `2015_01_CIN_OAK` (`2015-09-13 16:25 ET`) | `kickoff_utc = 2015-09-13T20:25:00Z`; `home_team = 'LV'`, `away_team = 'CIN'`, score `13–33`; Derek Carr (`00-0031280`): `7/12`, `61` pass yds, `0` TD, `23` off snaps (`37%`), `ppr = 3.24`, **`DK = 3.24`**; Andy Dalton (`00-0027973`): `25/34`, `269` pass yds, `2` TD, `68` off snaps (`100%`), `ppr = 18.86`, **`DK = 18.86`**. |
| **2a** | September EDT kickoff (`UTC-4`) | `2025_01_ARI_NO` (`2025-09-07 13:00 ET`) | `kickoff_utc = 2025-09-07T17:00:00Z`; `ARI 20 @ NO 13`. |
| **2b** | November EST kickoff (`UTC-5`) | `2025_10_BAL_MIN` (`2025-11-09 13:00 ET`) | `kickoff_utc = 2025-11-09T18:00:00Z`; `BAL 27 @ MIN 19`. |
| **3** | Mid-season trade (zero fan-out, right team per game) | Davante Adams (`00-0031381`) in 2024 | Wk 3 (`2024_03_CAR_LV`, `LV`): `9` tgt, `4` rec, `40` yds, `0` TD, `61` snaps (`95%`), `ppr = 8.00`, **`DK = 8.00`**; Wk 7 (`2024_07_NYJ_PIT`, `NYJ`): `9` tgt, `3` rec, `30` yds, `0` TD, `55` snaps (`96%`), `ppr = 6.00`, **`DK = 6.00`**; Wk 15 (`2024_15_NYJ_JAX`, `NYJ`): `12` tgt, `9` rec, `198` yds, `2` TD, `1` 2pt, `54` snaps (`93%`), `ppr = 42.80`, **`DK = 45.80`** (`+3` 100-yd rec bonus). |
| **4** | Postseason OT + Super Bowl NGS week (`23→22`) + 300-yd DK bonus | `2023_22_SF_KC` (Super Bowl LVIII, `2024-02-11 18:30 ET`) | `kickoff_utc = 2024-02-11T23:30:00Z`, `overtime = 1`, `SF 22 @ KC 25`; Patrick Mahomes (`00-0033873`): `34/46`, `333` pass yds, `2` pass TD, `1` INT, `66` rush yds, `79` snaps (`100%`), `ppr = 25.92`, **`DK = 29.92`** (`+3` bonus, `+1` INT delta), and NGS passing row joins (`46` att, `333` yds). |
| **5** | 2025+ snapshot depth chart strictly before kickoff (`snapshot_utc < kickoff_utc`) | `2025_10_ARI_SEA` (`2025-11-09 16:05 ET`, `21:05:00Z`) | Latest `SEA` snapshot before `2025-11-09T21:05:00Z` is `snapshot_utc = 2025-11-09T07:13:57Z`; `depth_position = 'QB'`, `pos_rank = 1` is Sam Darnold (`gsis_id = 00-0034869`, `espn_id = 3912547`). |
| **6** | DK 300+ QB + 3 INT + 2pt conversion | Jameis Winston (`00-0031503`) in `2024_13_CLE_DEN` | `497` pass yds, `4` pass TD, `3` INT, `11` rush yds, `1` pass 2pt, `0` FL; `ppr = 32.98`, **`DK = 38.98`** (`+3` bonus, `+3` INT delta). |
| **7** | DK 100+ rusher + receiving TD + fumble lost | Saquon Barkley (`00-0034844`) in `2024_09_JAX_PHI` | `27` car, `159` rush yds, `1` rush TD, `3` rec, `40` rec yds, `1` rec TD, `1` FL; `ppr = 32.90`, **`DK = 36.90`** (`+3` bonus, `+1` FL delta). |
| **8** | DK DST + opponent pick-six points-allowed test | `2024_13_CLE_DEN` (`DEN 41, CLE 32`; DEN had 2 pick-sixes) | **DEN DST:** `3` sacks (`+3`), `3` INT (`+6`), `2` def TDs (`+12`), allowed `32` pts w/ `0` CLE def/ST TDs (`-1`) → **`DK = 20.0`**. **CLE DST:** scoreboard shows `41` pts (`-4`), but DEN defense scored `2` pick-sixes (`12` pts + `2` PATs = `14` pts); subtracting the 2 defensive TDs and keeping the 2 PATs yields `29` pts allowed (`-1`) instead of `41` (`-4`), plus `2` INT (`+4`) → **`DK = 3.0`**; `core_anchor_games_exact` pins `points_allowed_excluding_offense = 29`. |
| **9** | DK Kicker (all 3 FG brackets + PAT) | Jake Moody (`00-0038562`, `SF`) in `2024_01_NYJ_SF` | `2` FG 0–39 (`6`), `2` FG 40–49 (`8`), `2` FG 50+ (`10`), `2` PAT (`2`), `6` total FG → **`DK = 26.0`**. |
| **10** | Played without a stat line (row comes from `snap_counts` alone) | Cade Otton (`00-0038129`, `TB`) in `2025_03_NYJ_TB` | `66` off snaps (`92%`), `0` targets, no row in `stats_player_week`; `player_game` has the row with `has_stat_line` false (`ppr = 0.00`, **`DK = 0.00`**). Weeks 1, 2, 4 and 5 have stat lines (`3`, `4`, `4`, `5` targets). |

---

## 6. Why Strict Checks Start in 2016

`data/clean/` holds `1999–2026`, and the strict cross-source `error` checks apply to `season >= 2016`:

1. Every cross-source total (`player == team`, `derived_pts == schedule`, `pbp == team`, `receptions <= targets`, `stats_player_week -> players`, `ngs_weekly -> player_game`) has `0` failures across all `5,848` team-games from `2016–2026`.
2. `weekly_rosters`, `pbp_participation`, and `ngs_*` all begin in `2016` (and `snap_counts` is complete for every game from `2013+`).
3. Before `2016`, real upstream nflverse artifacts exist (`1999` null gametimes, `1999–2000` 3 play-less games, `2001–2002` missing JAX team rows, `2002–2008` missing targets, `2002–2015` duplicate weekly rosters).
