"""Deterministic offline Silver DFS builder (`data/bronze/stat_api/` -> `data/silver/dfs/`)."""

from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Callable, Sequence
from compression import zstd
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import polars as pl

from nfl_lake.platform import layer, store
from nfl_lake.platform.clock import PerGameKickoffCutoff, as_of_polars_expr, polars_parse_utc_expr
from nfl_lake.platform.entities import (
    EntityResolver,
    normalize_player_name,
    normalize_team_code,
    normalize_team_column,
)
from nfl_lake.platform.sql import (
    ExecutionBudget,
    resolve_execution_budget,
    resolve_max_threads,
    use_execution_budget,
)
from nfl_lake.silver.dfs import state as dfs_state
from nfl_lake.silver.dfs.checks import run_silver_dfs_checks
from nfl_lake.silver.dfs.lineups import validate_lineup_parquet_schema

_CONTEST_LINEUPS_PARQUET_RE = re.compile(r"^season=\d{4}_(classic|showdown)\.parquet$")
_QUANTILES = ("p05", "p10", "p15", "p25", "p50", "p75", "p85", "p90", "p95")
_LOCK_FIELDS = ("projection", "floor", "ceiling", "projected_ownership")
_DT: dict[str, pl.DataType] = {"s": pl.String, "i": pl.Int32, "l": pl.Int64, "u": pl.UInt32} | {
    "f": pl.Float64,
    "b": pl.Boolean,
    "t": pl.Datetime("us", "UTC"),
    "ls": pl.List(pl.String),
}
_SCHEMA_LINES = f"""
dfs_slate|slate_id:s draft_group_id:s format:s slate_name:s slate_date:s start_time_utc:t season:i week:i game_ids:ls game_count:i is_main:b is_in_game:b max_game_week:i week_span:i is_preseason:b all_games_matched_reg_post:b
dfs_salary|slate_id:s slate_player_id:s operator_player_export_id:s operator_player_id:s stat_api_player_id:l gsis_id:s player_name:s position:s eligible_positions:s team:s opponent:s game_id:s salary:i captain_salary:i avg_points:f injury_indicator:s injury_details:s
dfs_realized_points|slate_id:s slate_player_id:s stat_api_player_id:l gsis_id:s realized_draftkings_points:f slate_date:s
dfs_contest|contest_id:s operator_contest_id:s slate_id:s season:i contest_name:s format:s room_label:s entry_fee_usd:f prize_pool_usd:f entry_count:i max_entries:i max_entries_per_user:i paid_places:i first_prize_usd:f is_guaranteed:b is_qualifier:b filled_flag:b effective_rake:f posted_rake:f start_time_utc:t contest_state:s status:s has_lineups:b complete_file:b file_sampled:b lineup_file_relative_path:s lineup_entry_count:i lineup_score_integrity_ok:b median_lineup_point_diff:f pct_lineups_off_gt_2p5:f
dfs_contest_payout|contest_id:s slate_id:s season:i min_position:i max_position:i payout_usd:f payout_kind:s quantity:i description:s
dfs_actual_ownership|contest_id:s slate_id:s season:i slate_player_id:s operator_player_id:s gsis_id:s player_name:s team:s position:s slot:s salary:i lineups:i lineups_used:i entry_count:i actual_ownership:f total_ownership:f
dfs_vendor_projection|slate_id:s slate_player_id:s operator_player_export_id:s stat_api_player_id:l gsis_id:s player_name:s position:s team:s game_id:s slate_game_id:l salary:i slate_start_time_utc:t kickoff_utc:t final_pre_kickoff_projection:f final_pre_kickoff_floor:f final_pre_kickoff_ceiling:f final_pre_kickoff_projected_ownership:f at_slate_lock_projection:f at_slate_lock_floor:f at_slate_lock_ceiling:f at_slate_lock_projected_ownership:f at_slate_lock_source_timestamp_utc:t last_update_time_utc:t has_update_history:b at_slate_lock_fallback_used:b at_slate_lock_ring_overflow:b std_dev:f baseline_fantasy_pts:f {" ".join(f"quantile_{q}:f" for q in _QUANTILES)}
dfs_pregame_roster|slate_id:s game_id:s season:i week:i stat_api_player_id:l gsis_id:s team:s active_status:s injury_status:s is_starter:b depth_position:s depth_order:i kickoff_utc:t slate_start_time_utc:t known_at_main_lock:b
dfs_props_consensus|prop_id:l season:i game_id:s stat_api_game_id:l stat_api_player_id:l gsis_id:s operator_id:l category:s market_key:s outcome_type:s line_value:f over_odds:i under_odds:i yes_odds:i book_count:i is_opening:b line_kind:s captured_at_utc:t
dfs_game_line|line_id:l season:i game_id:s source:s operator_id:l is_opening:b line_kind:s spread:f total_line:f moneyline_home:i moneyline_away:i implied_home_score:f implied_away_score:f captured_at_utc:t
dfs_weather|weather_id:l season:i game_id:s minutes_from_start:i reading_kind:s temperature:i wind_speed:f wind_gust:f precipitation:f precipitation_probability:f is_dome:b roof_status:s weather_condition:s recorded_at_utc:t
"""
_BRONZE_LINES = """
dfs_salary|dfs/slate_players_dk|id slate_id slate_game_id player_id team_id export_id external_id display_name position eligible_positions salary avg_points injury_status injury_details|id=slate_player_id player_id=stat_api_player_id external_id=operator_player_id display_name=player_name export_id=operator_player_export_id injury_status=injury_indicator|slate_id:s slate_player_id:s stat_api_player_id:l operator_player_id:s team_id:l slate_game_id:l
dfs_realized_points|dfs/player_stats_dk|slate_id id player_id position fantasy_pts slate_date|id=slate_player_id player_id=stat_api_player_id fantasy_pts=realized_draftkings_points|slate_id:s slate_player_id:s stat_api_player_id:l
dfs_contest|dfs/contests_dk|id external_id slate_id name entry_fee prize_pool entry_count max_entries max_entries_per_user paid_places first_prize guaranteed qualifier start_time contest_state status complete_file file_sampled|id=contest_id external_id=operator_contest_id guaranteed=is_guaranteed qualifier=is_qualifier|contest_id:s operator_contest_id:s slate_id:s
dfs_contest_payout|dfs/contest_payouts_dk|contest_id slate_id season min_position max_position amount payout_kind quantity description||
dfs_actual_ownership|dfs/contest_ownership_dk|contest_id slate_id season slate_player_id operator_player_id player_id name team position slot salary lineups lineups_used entry_count actual_ownership total_ownership|player_id=_pid name=player_name|slate_player_id:s operator_player_id:s _pid:l player_name:s
dfs_pregame_roster|nfl/game_team_rosters_pre|game_id player_id team_id status injury_status starter depth_position depth_order|game_id=stat_gid player_id=stat_api_player_id status=active_status starter=is_starter|stat_gid:l stat_api_player_id:l team_id:l
dfs_props_consensus|nfl/game_player_props|id season_id game_id player_id operator_id category market_key outcome_type line over_odds under_odds yes_odds book_count is_opening captured_at|id=prop_id season_id=season game_id=stat_api_game_id player_id=stat_api_player_id line=line_value|stat_api_game_id:l stat_api_player_id:l
dfs_game_line|nfl/game_lines|id season_id game_id source operator_id is_opening spread total moneyline_home moneyline_away implied_home_score implied_away_score captured_at|id=line_id season_id=season game_id=_sg total=total_line|_sg:l
dfs_weather|nfl/game_weathers|id game_id minutes_from_start temperature wind_speed wind_gust precipitation precipitation_probability is_dome roof_status weather_condition recorded_at|id=weather_id game_id=_sg|_sg:l
"""


def _sc(spec: str) -> dict[str, pl.DataType]:
    return {k: _DT[v] for tok in spec.split() for k, v in (tok.split(":"),)}


def _st(fields: str, **extra: pl.DataType) -> pl.Struct:
    return pl.Struct({**dict.fromkeys(fields.split(), pl.String), **extra})


_SCHEMAS = {a: _sc(b) for ln in _SCHEMA_LINES.strip().splitlines() for a, b in (ln.split("|"),)}
_BRONZE_SPECS = {p[0]: tuple(p[1:]) for ln in _BRONZE_LINES.strip().splitlines() for p in (ln.split("|"),)}
_HVAL = _st(" ".join(_LOCK_FIELDS))
_PS_FIELDS = (
    "id slate_player_id operator_player_export_id operator_player_id player_id gsis name position team game_id "
    "slate_game_id salary fantasy_pts floor ceiling projected_ownership last_update_time std_dev baseline_fantasy_pts"
)
_HIST_ST = pl.List(_st("timestamp", current_value=_HVAL, previous_value=_HVAL))
_PROJ_PS = _st(_PS_FIELDS, quantiles=_st(" ".join(_QUANTILES)), update_history=_HIST_ST)
_PROJ_SCHEMA = pl.Schema({"projection_status": pl.String, "slate": _st("id"), "player_stats": pl.List(_PROJ_PS)})
_BY_GRP = pl.List(_st("key total_pct captain_pct flex_pct"))
_OWN_PL = _st("player_id name team position peak_total_pct", by_group=_BY_GRP)
_OWN_SL = _st("id start_time", games=pl.List(_st("game_id kickoff")))
_OWN_SCHEMA = pl.Schema({"model": pl.String, "as_of": pl.String, "slate": _OWN_SL, "players": pl.List(_OWN_PL)})


def _fin(name: str, df: pl.DataFrame) -> pl.DataFrame:
    sc = _SCHEMAS[name]
    if df.is_empty():
        return pl.DataFrame(schema=sc)
    return df.select([pl.col(k).cast(dt) for k, dt in sc.items()]).sort(list(dfs_state.SILVER_DFS_TABLE_KEYS[name]))


def _as_of_nullable(ts_col: str, ko_col: str, *, strict: bool = False, negate: bool = False) -> pl.Expr:
    expr = as_of_polars_expr(PerGameKickoffCutoff(strict=strict), timestamp_col=ts_col, kickoff_col=ko_col)
    return (
        pl.when(pl.col(ts_col).is_not_null() & pl.col(ko_col).is_not_null())
        .then(~expr if negate else expr)
        .otherwise(None)
    )


def _line_kind_expr(*, has_source: bool = False) -> pl.Expr:
    post_strict = _as_of_nullable("captured_at_utc", "g_kickoff_utc", strict=True, negate=True)
    if not has_source:
        return _when(
            (
                (post_strict.is_null(), pl.lit("unknown")),
                (post_strict, pl.lit("post_kickoff")),
                (pl.col("is_opening"), pl.lit("opening")),
            ),
            pl.lit("pregame"),
        ).alias("line_kind")
    post_after = _as_of_nullable("captured_at_utc", "g_kickoff_utc", strict=False, negate=True)
    is_closing = pl.col("source").cast(pl.String).str.strip_chars().str.to_lowercase().fill_null("") == "closing"
    return _when(
        (
            (post_after.is_null(), pl.lit("unknown")),
            (post_after, pl.lit("post_kickoff")),
            (is_closing, pl.lit("closing")),
            (post_strict, pl.lit("post_kickoff")),
            (pl.col("is_opening"), pl.lit("opening")),
        ),
        pl.lit("pregame"),
    ).alias("line_kind")


def _snum(expr: pl.Expr, dtype: pl.DataType) -> pl.Expr:
    return expr.cast(pl.String).str.strip_chars().replace("", None).cast(dtype, strict=False)


def _div100(expr: pl.Expr) -> pl.Expr:
    val = expr.cast(pl.Float64)
    return val / (val * 0.0 + 100.0)


def _season_from_str(col: pl.Expr) -> pl.Expr:
    s = col.cast(pl.String)
    yr, mo = s.str.slice(0, 4).cast(pl.Int32, strict=False), s.str.slice(5, 2).cast(pl.Int32, strict=False)
    return pl.when(s.str.len_chars() >= 7).then(pl.when(mo <= 2).then(yr - 1).otherwise(yr)).otherwise(None)


def _gid(col: str) -> pl.Expr:
    return pl.coalesce("canon_gid", pl.col(col).cast(pl.String)).alias("game_id")


def _lj(a: pl.DataFrame, b: pl.DataFrame, on: str | list[str], r_on: str | list[str] | None = None) -> pl.DataFrame:
    return a.join(b, on=on, how="left") if r_on is None else a.join(b, left_on=on, right_on=r_on, how="left")


def _when(branches: Sequence[tuple[pl.Expr, object]], default: object) -> pl.Expr:
    expr = pl.when(branches[0][0]).then(branches[0][1])
    for cond, val in branches[1:]:
        expr = expr.when(cond).then(val)
    return expr.otherwise(default)


def _read_pq(paths: Sequence[Path], col_spec: str, ren: str = "", casts: str = "") -> pl.DataFrame:
    cols, frames = col_spec.split(), []
    for path in sorted(paths):
        if not path.is_file():
            continue
        try:
            sc = pl.read_parquet_schema(path)
        except pl.exceptions.PolarsError:
            continue
        if sc:
            df = pl.read_parquet(path, columns=[k for k in cols if k in sc])
            miss = [pl.lit(None).alias(k) for k in cols if k not in sc]
            frames.append((df.with_columns(miss) if miss else df).select(cols))
    if not frames or (out := pl.concat(frames, how="diagonal_relaxed")).is_empty():
        return pl.DataFrame({k: pl.Series([], dtype=pl.Null) for k in cols})
    if ren:
        out = out.rename(dict(tok.split("=") for tok in ren.split()))
    if casts:
        out = out.with_columns([pl.col(k).cast(_DT[v]) for tok in casts.split() for k, v in (tok.split(":"),)])
    return out


def _scan_bronze_stat_api(lake: store.LakeStore) -> tuple[dict[str, str], dict[str, tuple[str, int]]]:
    stat_dir = dfs_state.bronze_stat_api_dir(lake)
    paths = [p for p in sorted(stat_dir.rglob("*")) if p.is_file()] if stat_dir.is_dir() else []
    if not paths:
        return {}, {}
    lu_dir = stat_dir / "dfs" / "contest_lineups_dk"
    if lu_dir.is_dir() and any(p.name.endswith(".csv.zst") for p in paths if p.is_relative_to(lu_dir)):
        raise dfs_state.DfsSilverBuildFailed(
            "legacy .csv.zst contest lineup files found under bronze/stat_api/dfs/contest_lineups_dk; "
            "convert them to Parquet first"
        )

    def _scan_lineup_file(path: Path) -> list[tuple[str, int]]:
        match = _CONTEST_LINEUPS_PARQUET_RE.fullmatch(path.name)
        if match is None or path.parent != lu_dir:
            raise dfs_state.DfsSilverBuildFailed(
                f"unexpected contest lineup file layout {path}; expected season=<YYYY>_<format>.parquet"
            )
        try:
            validate_lineup_parquet_schema(pl.read_parquet_schema(path), expected_format=match.group(1))
            counts = (
                pl.scan_parquet(path)
                .select(pl.col("contest_id").cast(pl.String))
                .group_by("contest_id")
                .len()
                .collect()
            )
        except (OSError, ValueError, pl.exceptions.PolarsError) as error:
            raise dfs_state.DfsSilverBuildFailed(f"unreadable contest lineup Parquet {path}: {error}") from error
        return [(str(cid), int(cnt)) for cid, cnt in counts.iter_rows() if cid is not None]

    digests = store.hash_files_sha256(paths, lake_root=lake.root_dir, read_only=True)
    inputs = {lake.relative_posix_path(path): digests[path] for path in paths}
    lu_paths = [p for p in paths if p.is_relative_to(lu_dir)]
    lineups: dict[str, tuple[str, int]] = {}
    if lu_paths:
        workers = resolve_max_threads(len(lu_paths), default_cap=16)
        if workers == 1:
            per_file_counts = [_scan_lineup_file(p) for p in lu_paths]
        else:
            with ThreadPoolExecutor(max_workers=workers) as pool:
                per_file_counts = list(pool.map(_scan_lineup_file, lu_paths))
        for path, rows in zip(lu_paths, per_file_counts, strict=True):
            rel = lake.relative_posix_path(path)
            for cid, cnt in rows:
                if cid in lineups:
                    raise dfs_state.DfsSilverBuildFailed(
                        f"duplicate contest_id {cid} across contest lineup Parquet files"
                    )
                lineups[cid] = (rel, cnt)
    return inputs, lineups


def _build_player_resolver(stat_dir: Path, silver_nfl_dir: Path) -> tuple[pl.DataFrame, pl.DataFrame, Callable]:
    t_rows = _read_pq([stat_dir / "nfl" / "teams.parquet"], "id abbreviation").iter_rows()
    team_by_id = {int(t): code for t, a in t_rows if t is not None and (code := normalize_team_code(a))}
    gsis_by_pid, name_team, uniq_cands = {}, {}, defaultdict(set)

    def _reg(raw: object, g: str, tc: str | None, overwrite: bool) -> None:
        if norm := normalize_player_name(raw):
            uniq_cands[norm].add(g)
            if tc and (overwrite or (norm, tc) not in name_team):
                name_team[(norm, tc)] = g

    p_df = _read_pq([stat_dir / "nfl" / "players.parquet"], "id gsis_id full_name team_id")
    for pid, gsis, full_name, tid in p_df.iter_rows():
        if pid is not None and gsis:
            gsis_by_pid[int(pid)] = (g := str(gsis).strip())
            _reg(full_name, g, team_by_id.get(int(tid)) if tid is not None else None, True)
    l_df = _read_pq([stat_dir / "nfl" / "operator_player_lookups_dk.parquet"], "operator_player_id player_id")
    gsis_by_ext = {
        str(e): h for e, p in l_df.iter_rows() if e is not None and p is not None and (h := gsis_by_pid.get(int(p)))
    }
    if (sp_path := silver_nfl_dir / "player.parquet").is_file():
        cands = ("gsis_id", "full_name", "display_name", "football_name", "first_name", "last_name", "latest_team")
        if "gsis_id" in (want := [k for k in cands if k in set(pl.read_parquet_schema(sp_path))]):
            for r in pl.read_parquet(sp_path, columns=want).iter_rows(named=True):
                if gsis := r.get("gsis_id"):
                    g, tc = str(gsis).strip(), normalize_team_code(r.get("latest_team"))
                    names = [str(r[k]) for k in ("full_name", "display_name") if r.get(k)]
                    if last := r.get("last_name"):
                        names.extend(f"{r[k]} {last}" for k in ("first_name", "football_name") if r.get(k))
                    for raw in names:
                        _reg(raw, g, tc, False)

    uniq_gsis = {k: next(iter(v)) for k, v in uniq_cands.items() if len(v) == 1}
    team_df = pl.DataFrame(list(team_by_id.items()), schema=_sc("team_id:l team_code:s"), orient="row")
    pid_df = pl.DataFrame(list(gsis_by_pid.items()), schema=_sc("stat_api_player_id:l _gsis_pid:s"), orient="row")
    ext_df = pl.DataFrame(list(gsis_by_ext.items()), schema=_sc("_ext_id:s _gsis_ext:s"), orient="row")

    def resolve_gsis(
        df: pl.DataFrame,
        pid_col: str = "stat_api_player_id",
        *,
        ext_col: str | None = None,
        pre_col: str | None = None,
        pre_over_dst: bool = False,
    ) -> pl.DataFrame:
        c = pl.col
        w = _lj(df, pid_df, pid_col, "stat_api_player_id")
        srcs = ([c(pre_col)] if pre_col and not pre_over_dst else []) + [c("_gsis_pid")]
        if ext_col is not None:
            w = _lj(w, ext_df, ext_col, "_ext_id")
            srcs.append(c("_gsis_ext"))
        not_dst = c("position").cast(pl.String).fill_null("") != "DST"
        expr = pl.when(not_dst).then(pl.coalesce(srcs)).otherwise(None)
        w = w.with_columns((pl.coalesce(c(pre_col), expr) if pre_col and pre_over_dst else expr).alias("gsis_id"))
        un_e = [c("player_name").cast(pl.String).alias("_un"), c("team").cast(pl.String).alias("_ut")]
        unres = w.filter(not_dst & c("gsis_id").is_null() & c("player_name").is_not_null()).select(un_e).unique()
        if not unres.is_empty():
            fb = []
            for rn, rt in unres.iter_rows():
                if (nm := normalize_player_name(rn)) and (
                    h := (name_team.get((nm, rt)) if rt else None) or uniq_gsis.get(nm)
                ):
                    fb.append((rn, rt, h))
            if fb:
                fb_df = pl.DataFrame(fb, schema=_sc("_un:s _ut:s _gfb:s"), orient="row")
                w = w.with_columns(un_e).join(fb_df, on=["_un", "_ut"], how="left", nulls_equal=True)
                w = w.with_columns(pl.coalesce("gsis_id", "_gfb").alias("gsis_id")).drop("_un", "_ut", "_gfb")
        return w.drop(["_gsis_pid", *(["_gsis_ext"] if ext_col is not None else [])])

    return team_df, pid_df, resolve_gsis


_REG_POST_GAME_TYPES = frozenset({"REG", "WC", "DIV", "CON", "SB", "POST"})


def _build_game_lookup(stat_dir: Path, silver_nfl_dir: Path) -> pl.DataFrame:
    resolver = EntityResolver.from_silver_nfl_dir(silver_nfl_dir)
    game_types_by_id: dict[str, str] = {}
    if (silver_game_path := silver_nfl_dir / "game.parquet").is_file():
        g_schema = set(pl.read_parquet_schema(silver_game_path))
        if "game_id" in g_schema:
            cols = ["game_id", "game_type"] if "game_type" in g_schema else ["game_id"]
            for row in pl.read_parquet(silver_game_path, columns=cols).iter_rows(named=True):
                if gid := row.get("game_id"):
                    gt = str(row.get("game_type") or "REG").strip().upper() if "game_type" in g_schema else "REG"
                    game_types_by_id[str(gid)] = gt
    g_paths = sorted((stat_dir / "nfl" / "games").glob("*.parquet"))
    g_df = _read_pq(g_paths, "id season_id week away_team home_team game_time season_type")
    if not g_df.is_empty():
        g_df = g_df.with_columns(polars_parse_utc_expr(pl.col("game_time")).alias("game_time"))
    game_map: dict[int, tuple] = {}
    for sg, sid, wk, ar, hr, ko, st_type in g_df.iter_rows():
        if sg is None or sid is None:
            continue
        s_i, w_i = int(sid), int(wk) if wk is not None else 0
        ca, ch = normalize_team_code(ar) or str(ar or ""), normalize_team_code(hr) or str(hr or "")
        m = resolver.resolve_game(ca, ch, ko, season=s_i, week=w_i)
        st_norm = str(st_type or "").strip().lower()
        is_matched = m is not None
        matched_gt = game_types_by_id.get(m.game_id, "REG") if m is not None else ""
        is_reg_post = is_matched and matched_gt in _REG_POST_GAME_TYPES
        is_pre = st_norm in ("preseason", "pre") or (is_matched and matched_gt == "PRE")
        fb = (f"{s_i}_{w_i:02d}_{ca}_{ch}", s_i, w_i, ca, ch, ko, False, False, is_pre)
        game_map[int(sg)] = (
            (m.game_id, s_i, m.week, m.away_team, m.home_team, m.kickoff_utc or ko, True, is_reg_post, is_pre)
            if m
            else fb
        )
    sc = _sc(
        "stat_gid:l canon_gid:s g_season:i g_week:i g_away:s g_home:s g_kickoff_utc:t "
        "_g_matched:b _g_matched_reg_post:b _g_is_preseason:b"
    )
    return pl.DataFrame([(sg, *v) for sg, v in game_map.items()], schema=sc, orient="row")


def _load_json_dir(folder: Path, schema: pl.Schema, req: bytes | None = None) -> pl.DataFrame:
    paths = sorted(folder.glob("*.json.zst")) if folder.is_dir() else []
    if not paths:
        return pl.DataFrame(schema=schema)

    def _one(path: Path) -> pl.DataFrame | None:
        raw = zstd.decompress(path.read_bytes())
        return None if (req is not None and req not in raw) else pl.read_json(raw, schema=schema)

    workers = resolve_max_threads(len(paths), default_cap=16)
    if workers == 1:
        frames = [df for p in paths if (df := _one(p)) is not None]
    else:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            frames = [df for df in pool.map(_one, paths) if df is not None]
    return pl.concat(frames) if frames else pl.DataFrame(schema=schema)


def _extract_ownership_timestamps(stat_dir: Path) -> tuple[pl.DataFrame, pl.DataFrame]:
    c = pl.col
    own_raw = _load_json_dir(stat_dir / "dfs" / "projected_ownership_dk_2026", _OWN_SCHEMA)
    if own_raw.is_empty():
        return (
            pl.DataFrame(schema=_sc("slate_id:s own_lock_ts:t")),
            pl.DataFrame(schema=_sc("slate_id:s stat_gid:l own_kick_ts:t")),
        )
    own_sl = own_raw.unnest("slate").rename({"id": "slate_id"}).filter(c("slate_id").is_not_null())
    own_u = own_sl.with_columns(polars_parse_utc_expr(c("start_time")).alias("own_lock_ts")).unique(
        subset=["slate_id"], keep="last"
    )
    own_lock = own_u.select("slate_id", "own_lock_ts")
    ok = own_u.select("slate_id", "games").explode("games").filter(c("games").is_not_null()).unnest("games")
    ok = ok.select(
        "slate_id",
        _snum(c("game_id"), pl.Int64).alias("stat_gid"),
        polars_parse_utc_expr(c("kickoff")).alias("own_kick_ts"),
    )
    own_kick = ok.filter(c("stat_gid").is_not_null() & c("own_kick_ts").is_not_null()).unique(
        ["slate_id", "stat_gid"], keep="last"
    )
    return own_lock, own_kick


def _build_vendor_projections(stat_dir: Path, ctx: tuple) -> pl.DataFrame:
    sm_st, sg_df, game_df, sp_lookup, own_lock, own_kick, resolve_gsis = ctx
    c = pl.col
    proj_raw = _load_json_dir(stat_dir / "dfs" / "projections_dk_2026", _PROJ_SCHEMA, req=b"available")
    proj_raw = proj_raw.filter(c("projection_status") == "available") if not proj_raw.is_empty() else proj_raw
    if proj_raw.is_empty():
        return pl.DataFrame(schema=_SCHEMAS["dfs_vendor_projection"])
    vp = proj_raw.select(c("slate").struct.field("id").alias("slate_id"), "player_stats").explode("player_stats")
    vp = vp.filter(c("player_stats").is_not_null()).unnest("player_stats")
    sp_id = pl.coalesce(c("slate_player_id").replace("", None), c("id").replace("", None))
    vp = vp.with_columns(sp_id.alias("slate_player_id")).filter(c("slate_player_id").is_not_null())
    if vp.is_empty():
        return pl.DataFrame(schema=_SCHEMAS["dfs_vendor_projection"])

    nspec = (
        "player_id:stat_api_player_id:l game_id:_rgid:l slate_game_id:slate_game_id:l salary:salary:i "
        "fantasy_pts:final_pre_kickoff_projection:f floor:final_pre_kickoff_floor:f "
        "ceiling:final_pre_kickoff_ceiling:f projected_ownership:final_pre_kickoff_projected_ownership:f "
        "std_dev:std_dev:f baseline_fantasy_pts:baseline_fantasy_pts:f"
    )
    n_e = [_snum(c(s), _DT[dt]).alias(d) for tok in nspec.split() for s, d, dt in (tok.split(":"),)]
    q_e = [_snum(c("quantiles").struct.field(q), pl.Float64).alias(f"quantile_{q}") for q in _QUANTILES]
    p_e = [
        c("operator_player_export_id").replace("", None).alias("_rexp"),
        c("gsis").str.strip_chars().replace("", None).alias("_rgsis"),
        polars_parse_utc_expr(c("last_update_time")).alias("last_update_time_utc"),
    ]
    vp = normalize_team_column(vp).rename({"name": "player_name"}).with_columns(*p_e, *n_e, *q_e)
    vp = _lj(_lj(vp, own_lock, "slate_id"), sm_st, "slate_id")
    vp = vp.with_columns(pl.coalesce("own_lock_ts", "slate_start_time_utc").alias("slate_start_time_utc"))
    vp = _lj(vp, sg_df, "slate_game_id").with_columns(pl.coalesce("_rgid", "stat_gid").alias("_egid"))
    vp = _lj(vp, own_kick, ["slate_id", "_egid"], ["slate_id", "stat_gid"])
    vp = _lj(vp, game_df.select("stat_gid", "canon_gid", "g_kickoff_utc"), "_egid", "stat_gid")
    vp = _lj(vp, sp_lookup, ["slate_id", "slate_player_id"]).with_columns(
        c("canon_gid").alias("game_id"),
        pl.coalesce("own_kick_ts", "g_kickoff_utc").alias("kickoff_utc"),
        pl.coalesce("_rexp", "sp_export_id").alias("operator_player_export_id"),
        pl.coalesce("_rgsis", "sp_gsis").alias("_pre_gsis"),
        pl.int_range(0, pl.len(), dtype=pl.UInt32).alias("_rid"),
    )
    vp = resolve_gsis(vp, ext_col="operator_player_id", pre_col="_pre_gsis")

    st_c = c("slate_start_time_utc")
    fast = as_of_polars_expr(
        PerGameKickoffCutoff(strict=False), timestamp_col="last_update_time_utc", kickoff_col="slate_start_time_utc"
    )
    h_cols = ("_rid", "slate_start_time_utc", fast.alias("_fast"), "update_history")
    h_in = vp.filter(c("update_history").list.len() > 0).select(*h_cols)
    hist = h_in.explode("update_history").filter(c("update_history").is_not_null()).unnest("update_history")
    hist = hist.with_columns(polars_parse_utc_expr(c("timestamp")).alias("_hts")).filter(c("_hts").is_not_null())
    r_sc = _sc("_rid:u _rt:t _rfb:b _hb:b " + " ".join(f"_r_{f}:f" for f in _LOCK_FIELDS))
    if hist.is_empty():
        has_h = pl.DataFrame(schema=_sc("_rid:u has_update_history:b"))
    else:
        has_h = hist.select("_rid").unique().with_columns(pl.lit(True).alias("has_update_history"))
    need = hist if hist.is_empty() else hist.filter(~c("_fast") & st_c.is_not_null())
    if need.is_empty():
        rebuilt = pl.DataFrame(schema=r_sc)
    else:
        bef = as_of_polars_expr(
            PerGameKickoffCutoff(strict=False), timestamp_col="_hts", kickoff_col="slate_start_time_utc"
        )
        c_e = [_snum(c("current_value").struct.field(f), pl.Float64).alias(f"_c_{f}") for f in _LOCK_FIELDS]
        p_e = [_snum(c("previous_value").struct.field(f), pl.Float64).alias(f"_p_{f}") for f in _LOCK_FIELDS]
        need = need.select("_rid", "slate_start_time_utc", "_hts", *c_e, *p_e).sort(
            ["_rid", "_hts"], maintain_order=True
        )
        b_a = []
        for f in _LOCK_FIELDS:
            s = c(f"_c_{f}").filter(bef)
            b_a.append((s.drop_nulls().last() if f == "projected_ownership" else s.last()).alias(f"_b_{f}"))
        f_a = [c(f"_p_{f}").first().alias(f"_f_{f}") for f in _LOCK_FIELDS]
        ag = need.group_by("_rid").agg(
            bef.any().alias("_hb"), c("_hts").filter(bef).last().alias("_bt"), st_c.first().alias("_ft"), *b_a, *f_a
        )
        r_e = [pl.when("_hb").then(f"_b_{f}").otherwise(f"_f_{f}").alias(f"_r_{f}") for f in _LOCK_FIELDS]
        rt_e = pl.when("_hb").then("_bt").otherwise("_ft").alias("_rt")
        rebuilt = ag.select("_rid", *r_e, rt_e, (~c("_hb")).alias("_rfb"), "_hb")
    lk_e = [
        pl.when(c("_ring_ov"))
        .then(None)
        .when(fast)
        .then(f"final_pre_kickoff_{f}")
        .otherwise(f"_r_{f}")
        .alias(f"at_slate_lock_{f}")
        for f in _LOCK_FIELDS
    ]
    fb_u = pl.when(fast).then(False).otherwise(c("_rfb").fill_null(False)).alias("at_slate_lock_fallback_used")
    ts_u = (
        pl.when(c("_ring_ov"))
        .then(None)
        .when(fast)
        .then("last_update_time_utc")
        .otherwise("_rt")
        .alias("at_slate_lock_source_timestamp_utc")
    )
    post_lock = ~fast & c("last_update_time_utc").is_not_null() & st_c.is_not_null()
    ring_ov = (post_lock & (c("update_history").list.len().fill_null(0) >= 5) & ~c("_hb").fill_null(False)).alias(
        "_ring_ov"
    )
    vp = _lj(_lj(vp, has_h, "_rid"), rebuilt, "_rid").with_columns(ring_ov)
    return _fin(
        "dfs_vendor_projection",
        vp.with_columns(
            c("has_update_history").fill_null(False),
            fb_u,
            c("_ring_ov").alias("at_slate_lock_ring_overflow"),
            ts_u,
            *lk_e,
        ),
    )


def _compute_contest_score_integrity(
    stat_dir: Path,
    contests: pl.DataFrame,
    dfs_salary: pl.DataFrame,
    dfs_realized_points: pl.DataFrame,
) -> pl.DataFrame:
    out_schema = _sc("contest_id:s lineup_score_integrity_ok:b median_lineup_point_diff:f pct_lineups_off_gt_2p5:f")
    lu_dir = stat_dir / "dfs" / "contest_lineups_dk"
    lu_paths = sorted(lu_dir.glob("*.parquet")) if lu_dir.is_dir() else []
    if not lu_paths or contests.is_empty() or dfs_salary.is_empty() or dfs_realized_points.is_empty():
        return pl.DataFrame(schema=out_schema)

    c = pl.col
    pts_valid = dfs_realized_points.filter(
        c("realized_draftkings_points").is_not_null() & c("realized_draftkings_points").is_finite()
    )
    if pts_valid.is_empty():
        return pl.DataFrame(schema=out_schema)

    slates_with_pts = pts_valid.select("slate_id").unique()
    gradable_contests = contests.join(slates_with_pts, on="slate_id", how="inner").select("contest_id", "slate_id")
    if gradable_contests.is_empty():
        return pl.DataFrame(schema=out_schema)

    pts_sp = pts_valid.select("slate_id", "slate_player_id", c("realized_draftkings_points").alias("_pts_sp"))
    pts_pid = (
        pts_valid.filter(c("stat_api_player_id").is_not_null())
        .sort(["slate_id", "slate_player_id"])
        .group_by(["slate_id", "stat_api_player_id"])
        .agg(c("realized_draftkings_points").first().alias("_pts_pid"))
    )
    sal_pts = (
        dfs_salary.select(
            "slate_id",
            "slate_player_id",
            "stat_api_player_id",
            _snum(c("operator_player_export_id"), pl.Int64).alias("_exp_id"),
        )
        .filter(c("_exp_id").is_not_null())
        .join(pts_sp, on=["slate_id", "slate_player_id"], how="left")
        .join(pts_pid, on=["slate_id", "stat_api_player_id"], how="left")
        .select("slate_id", "_exp_id", pl.coalesce("_pts_sp", "_pts_pid").fill_null(0.0).alias("_pts"))
        .unique(subset=["slate_id", "_exp_id"], keep="first")
    )

    per_file: list[pl.DataFrame] = []
    for lu_path in lu_paths:
        _fmt, slots = validate_lineup_parquet_schema(pl.read_parquet_schema(lu_path))
        lu_df = (
            pl.scan_parquet(lu_path)
            .select(["contest_id", "points", *slots])
            .with_columns(
                c("contest_id").cast(pl.String),
                c("points").cast(pl.Float64),
                *(c(s).cast(pl.Int64) for s in slots),
            )
            .filter(c("contest_id").is_not_null() & c("points").is_not_null() & c("points").is_finite())
            .collect()
            .join(gradable_contests, on="contest_id", how="inner")
        )
        if lu_df.is_empty():
            continue
        lu_sal = sal_pts.join(lu_df.select("slate_id").unique(), on="slate_id", how="inner")
        slot_terms: list[pl.Expr] = []
        for idx, slot in enumerate(slots):
            p_col = f"_sp_{idx}"
            lu_df = lu_df.join(lu_sal.rename({"_exp_id": slot, "_pts": p_col}), on=["slate_id", slot], how="left")
            mult = 1.5 if slot == "CPT" else 1.0
            slot_terms.append(c(p_col).fill_null(0.0) * mult)
        agg = (
            lu_df.with_columns((c("points") - pl.sum_horizontal(slot_terms)).abs().alias("_diff"))
            .group_by("contest_id")
            .agg(
                c("_diff").median().cast(pl.Float64).alias("median_lineup_point_diff"),
                (c("_diff") > 2.5).mean().cast(pl.Float64).alias("pct_lineups_off_gt_2p5"),
                c("points").max().cast(pl.Float64).alias("_max_pts"),
            )
            .with_columns(
                (
                    (c("median_lineup_point_diff") <= 2.5)
                    & (c("pct_lineups_off_gt_2p5") <= 0.05)
                    & (c("_max_pts") > 0.0)
                ).alias("lineup_score_integrity_ok")
            )
            .select("contest_id", "lineup_score_integrity_ok", "median_lineup_point_diff", "pct_lineups_off_gt_2p5")
        )
        per_file.append(agg)
    return pl.concat(per_file) if per_file else pl.DataFrame(schema=out_schema)


def _derive_actual_ownership_from_lineups(
    lake: store.LakeStore,
    contests: pl.DataFrame,
    existing_own: pl.DataFrame,
    dfs_salary: pl.DataFrame,
) -> pl.DataFrame:
    if contests.is_empty() or dfs_salary.is_empty():
        return pl.DataFrame(schema=_SCHEMAS["dfs_actual_ownership"])
    c = pl.col
    existing_cids = (
        set(existing_own["contest_id"].drop_nulls().cast(pl.String).unique().to_list())
        if not existing_own.is_empty()
        else set()
    )
    missing = contests.filter(
        c("has_lineups").fill_null(False)
        & c("lineup_file_relative_path").is_not_null()
        & (c("entry_count") > 0)
        & ~c("contest_id").is_in(existing_cids)
    ).select("contest_id", "slate_id", "season", "entry_count", "lineup_file_relative_path")
    if missing.is_empty():
        return pl.DataFrame(schema=_SCHEMAS["dfs_actual_ownership"])

    sal_base = (
        dfs_salary.filter(c("operator_player_export_id").is_not_null() & (c("operator_player_export_id") != ""))
        .with_columns((c("position") == "CPT").alias("_is_cpt"))
        .sort(["slate_id", "operator_player_export_id", "_is_cpt", "slate_player_id"])
    )
    sal_by_slot = sal_base.unique(subset=["slate_id", "operator_player_export_id", "_is_cpt"], keep="first").select(
        "slate_id",
        "operator_player_export_id",
        "_is_cpt",
        "slate_player_id",
        "operator_player_id",
        "gsis_id",
        "player_name",
        "team",
        "position",
        "salary",
    )
    sal_fallback = sal_base.unique(subset=["slate_id", "operator_player_export_id"], keep="first").select(
        "slate_id",
        "operator_player_export_id",
        c("slate_player_id").alias("_fb_slate_player_id"),
        c("operator_player_id").alias("_fb_operator_player_id"),
        c("gsis_id").alias("_fb_gsis_id"),
        c("player_name").alias("_fb_player_name"),
        c("team").alias("_fb_team"),
        c("position").alias("_fb_position"),
        c("salary").alias("_fb_salary"),
    )

    parts: list[pl.DataFrame] = []
    for (rel_path,), group in missing.group_by(["lineup_file_relative_path"], maintain_order=True):
        lu_path = lake.root_dir / str(rel_path)
        if not lu_path.is_file():
            continue
        fmt, slots = validate_lineup_parquet_schema(pl.read_parquet_schema(lu_path))
        cids = set(group["contest_id"].to_list())
        lu_df = (
            pl.scan_parquet(lu_path)
            .select(["contest_id", *slots])
            .with_columns(c("contest_id").cast(pl.String), *(c(s).cast(pl.Int64) for s in slots))
            .filter(c("contest_id").is_in(cids))
            .collect()
        )
        if lu_df.is_empty():
            continue
        slot_expr = (
            pl.when(c("_slot_col") == "CPT").then(pl.lit("CPT")).otherwise(pl.lit("FLEX"))
            if fmt == "showdown"
            else pl.lit("CLASSIC")
        ).alias("slot")
        unpivoted = (
            lu_df.unpivot(index=["contest_id"], on=list(slots), variable_name="_slot_col", value_name="_exp_int")
            .filter(c("_exp_int").is_not_null() & (c("_exp_int") > 0))
            .with_columns(
                c("_exp_int").cast(pl.String).alias("operator_player_export_id"),
                slot_expr,
            )
            .with_columns((c("slot") == "CPT").alias("_is_cpt"))
            .join(group.select("contest_id", "slate_id", "season", "entry_count"), on="contest_id", how="inner")
            .join(sal_by_slot, on=["slate_id", "operator_player_export_id", "_is_cpt"], how="left")
            .join(sal_fallback, on=["slate_id", "operator_player_export_id"], how="left")
            .with_columns(
                pl.coalesce("slate_player_id", "_fb_slate_player_id").alias("slate_player_id"),
                pl.coalesce("operator_player_id", "_fb_operator_player_id").alias("operator_player_id"),
                pl.coalesce("gsis_id", "_fb_gsis_id").alias("gsis_id"),
                pl.coalesce("player_name", "_fb_player_name").alias("player_name"),
                pl.coalesce("team", "_fb_team").alias("team"),
                pl.coalesce("position", "_fb_position").alias("position"),
                pl.coalesce("salary", "_fb_salary").alias("salary"),
            )
            .filter(c("slate_player_id").is_not_null())
        )
        if unpivoted.is_empty():
            continue
        group_cols = [
            "contest_id",
            "slate_id",
            "season",
            "slate_player_id",
            "operator_player_id",
            "gsis_id",
            "player_name",
            "team",
            "position",
            "slot",
            "salary",
            "entry_count",
        ]
        agg = (
            unpivoted.group_by(group_cols)
            .agg(pl.len().cast(pl.Int32).alias("lineups"))
            .with_columns(
                c("lineups").alias("lineups_used"),
                (c("lineups").cast(pl.Float64) / c("entry_count").cast(pl.Float64)).alias("actual_ownership"),
            )
            .with_columns(
                pl.coalesce(
                    c("operator_player_id").cast(pl.String).replace("", None),
                    c("gsis_id").cast(pl.String).replace("", None),
                    pl.concat_str([c("player_name").fill_null(""), c("team").fill_null("")], separator="|"),
                ).alias("_pkey")
            )
            .with_columns(
                pl.when(c("slot") == "CLASSIC")
                .then(c("actual_ownership"))
                .otherwise(c("actual_ownership").sum().over(["contest_id", "_pkey"]))
                .alias("total_ownership")
            )
            .drop("_pkey")
        )
        parts.append(_fin("dfs_actual_ownership", agg))
    return pl.concat(parts) if parts else pl.DataFrame(schema=_SCHEMAS["dfs_actual_ownership"])


def _build_core_tables(lake: store.LakeStore, lineups_by_cid: dict[str, tuple[str, int]]) -> dict[str, pl.DataFrame]:
    stat_dir, c = dfs_state.bronze_stat_api_dir(lake), pl.col
    if not stat_dir.is_dir():
        return {name: pl.DataFrame(schema=_SCHEMAS[name]) for name in dfs_state.SILVER_DFS_TABLE_KEYS}
    team_df, pid_df, resolve_gsis = _build_player_resolver(stat_dir, lake.silver_nfl_dir)
    game_df = _build_game_lookup(stat_dir, lake.silver_nfl_dir)
    out: dict[str, pl.DataFrame] = {}

    def rd(table: str) -> pl.DataFrame:
        rel, cols, ren, casts = _BRONZE_SPECS[table]
        return _read_pq(sorted((stat_dir / rel).glob("*.parquet")), cols, ren, casts)

    def gsel(*cols: str) -> pl.DataFrame:
        return game_df.select("stat_gid", *cols)

    sg_p = sorted((stat_dir / "dfs" / "slate_games_dk").glob("*.parquet"))
    sg_ok = _read_pq(
        sg_p, "id slate_id game_id", "id=slate_game_id game_id=stat_gid", "slate_game_id:l slate_id:s stat_gid:l"
    ).filter(c("slate_id").is_not_null() & c("stat_gid").is_not_null())
    sg_df = (
        sg_ok.filter(c("slate_game_id").is_not_null())
        .select("slate_game_id", "stat_gid")
        .unique(["slate_game_id"], keep="last")
    )
    slates_by_gid = sg_ok.select("stat_gid", "slate_id").unique()

    sl_ren = "id=slate_id external_id=draft_group_id date=slate_date main=is_main"
    sl = _read_pq(
        [stat_dir / "dfs" / "slates_dk.parquet"],
        "id external_id game_type name date start_time main",
        sl_ren,
        "slate_id:s draft_group_id:s slate_date:s",
    )
    if not sl.is_empty():
        sg_agg = (
            slates_by_gid.join(
                gsel("canon_gid", "g_season", "g_week", "_g_matched", "_g_matched_reg_post", "_g_is_preseason"),
                on="stat_gid",
                how="left",
            )
            .group_by("slate_id")
            .agg(
                c("canon_gid").drop_nulls().unique().sort().alias("game_ids"),
                c("g_season").drop_nulls().min().alias("_gs"),
                c("g_week").filter(c("g_week") > 0).min().alias("week"),
                c("g_week").filter(c("_g_matched").fill_null(False) & (c("g_week") > 0)).max().alias("max_game_week"),
                c("g_week")
                .filter(c("_g_matched").fill_null(False) & (c("g_week") > 0))
                .n_unique()
                .cast(pl.Int32)
                .alias("week_span"),
                c("_g_is_preseason").fill_null(False).any().alias("_any_pre_g"),
                ((c("stat_gid").n_unique() > 0) & c("_g_matched_reg_post").fill_null(False).all()).alias(
                    "_all_reg_post"
                ),
                c("_g_matched").fill_null(False).any().alias("_any_matched"),
            )
        )
        fmt = c("game_type").cast(pl.String).fill_null("classic").str.strip_chars().str.to_lowercase().alias("format")
        sl = _lj(sl, sg_agg, "slate_id").with_columns(
            fmt,
            c("name").cast(pl.String).fill_null("").alias("slate_name"),
            polars_parse_utc_expr(c("start_time")).alias("start_time_utc"),
            pl.coalesce("_gs", _season_from_str(c("slate_date"))).alias("season"),
            c("game_ids").fill_null(pl.lit([], dtype=pl.List(pl.String))),
            c("is_main").fill_null(False),
            c("week_span").fill_null(0),
        )
        fmt_l = c("format").fill_null("")
        sname_l = c("slate_name").str.to_lowercase()
        is_in_game = (
            fmt_l.str.contains("in-game", literal=True)
            | fmt_l.str.contains("in_game", literal=True)
            | sname_l.str.contains("in-game", literal=True)
            | sname_l.str.contains("in_game", literal=True)
        ).alias("is_in_game")
        is_pre = (
            c("_any_pre_g").fill_null(False)
            | fmt_l.str.contains("preseason", literal=True)
            | fmt_l.str.contains("pre-season", literal=True)
            | sname_l.str.contains("preseason", literal=True)
            | sname_l.str.contains("pre-season", literal=True)
            | sname_l.str.contains("hall of fame", literal=True)
            | (
                (c("game_ids").list.len() > 0)
                & ~c("_any_matched").fill_null(False)
                & c("start_time_utc").dt.month().is_in([7, 8]).fill_null(False)
            )
        ).alias("is_preseason")
        sl = sl.with_columns(
            c("game_ids").list.len().alias("game_count"),
            is_in_game,
            is_pre,
            ((c("game_ids").list.len() > 0) & c("_all_reg_post").fill_null(False)).alias("all_games_matched_reg_post"),
        )
    out["dfs_slate"] = _fin("dfs_slate", sl)
    sm_ren = {"format": "slate_format", "start_time_utc": "slate_start_time_utc", "season": "slate_season"}
    slate_meta = out["dfs_slate"].select("slate_id", "format", "start_time_utc", "season").rename(sm_ren)

    if not (sp := rd("dfs_salary")).is_empty():
        cpt = sp.filter((c("position") == "CPT") & c("stat_api_player_id").is_not_null() & c("salary").is_not_null())
        cpt = cpt.group_by(["slate_id", "stat_api_player_id"]).agg(c("salary").last().cast(pl.Int32).alias("_cpt"))
        sp = _lj(
            _lj(_lj(sp, team_df, "team_id"), sg_df, "slate_game_id"), gsel("canon_gid", "g_away", "g_home"), "stat_gid"
        )
        sp = _lj(
            _lj(sp, slate_meta.select("slate_id", "slate_format"), "slate_id"), cpt, ["slate_id", "stat_api_player_id"]
        )
        opp = _when(((c("team") == c("g_away"), "g_home"), (c("team") == c("g_home"), "g_away")), None)
        cap = pl.when(c("slate_format") == "showdown").then("_cpt").otherwise(None)
        sp = sp.rename({"team_code": "team", "canon_gid": "game_id"}).with_columns(
            opp.alias("opponent"), cap.alias("captain_salary")
        )
        sp = resolve_gsis(sp, ext_col="operator_player_id")
    out["dfs_salary"] = _fin("dfs_salary", sp)
    sp_cols = ("slate_id", "slate_player_id", "gsis_id", "operator_player_export_id")
    sp_ren = {"gsis_id": "sp_gsis", "operator_player_export_id": "sp_export_id"}
    sp_lookup = out["dfs_salary"].select(*sp_cols).rename(sp_ren)
    sp_gsis = sp_lookup.filter(c("sp_gsis").is_not_null()).select("slate_id", "slate_player_id", "sp_gsis")

    if not (ps := rd("dfs_realized_points")).is_empty():
        ps = _lj(_lj(ps, sp_gsis, ["slate_id", "slate_player_id"]), pid_df, "stat_api_player_id")
        fb_g = pl.when(c("position").cast(pl.String).fill_null("") != "DST").then("_gsis_pid").otherwise(None)
        ps = ps.with_columns(pl.coalesce("sp_gsis", fb_g).alias("gsis_id"))
    out["dfs_realized_points"] = _fin("dfs_realized_points", ps)

    if not (cf := rd("dfs_contest")).is_empty():
        lu_sc = _sc("contest_id:s lineup_file_relative_path:s lineup_entry_count:i")
        lu_df = pl.DataFrame([(k, *v) for k, v in lineups_by_cid.items()], schema=lu_sc, orient="row")
        cn_l, fee, pool = c("contest_name").str.to_lowercase(), c("entry_fee_usd"), c("prize_pool_usd")
        ent, mx, mepu = c("entry_count"), c("max_entries"), c("max_entries_per_user")

        def _has(s: str) -> pl.Expr:
            return cn_l.str.contains(s, literal=True)

        r_rules = (
            (_has("double up") | _has("50/50"), pl.lit("cash")),
            (_has("head to head") | (mx == 2), pl.lit("head_to_head")),
            (_has("satellite") | _has("qualifier") | c("is_qualifier"), pl.lit("satellite")),
            (mepu.is_null(), pl.lit("other")),
            (mepu == 1, pl.lit("single_entry")),
            (mepu <= 3, pl.lit("three_max")),
            (mepu <= 20, pl.lit("four_to_twenty_max")),
        )
        bools = [c(k).fill_null(False) for k in ("is_guaranteed", "is_qualifier", "complete_file", "file_sampled")]
        usd = [_div100(c(s)).alias(f"{s}_usd") for s in ("entry_fee", "prize_pool", "first_prize")]
        cf = cf.with_columns(
            c("name").cast(pl.String).fill_null("").alias("contest_name"),
            *usd,
            ent.fill_null(0).cast(pl.Int32),
            mx.fill_null(0).cast(pl.Int32),
            *bools,
            polars_parse_utc_expr(c("start_time")).alias("start_time_utc"),
        )
        cf = _lj(_lj(cf, slate_meta, "slate_id"), lu_df, "contest_id")
        fmt_fb = pl.when(_has("showdown")).then(pl.lit("showdown")).otherwise(pl.lit("classic"))
        rk_ok = pool.is_not_null() & fee.is_not_null() & (fee > 0.0)
        rakes = [
            pl.when(rk_ok & (k > 0)).then(1.0 - (pool / (k.cast(pl.Float64) * fee))).otherwise(None).alias(nm)
            for k, nm in ((ent, "effective_rake"), (mx, "posted_rake"))
        ]
        cf = cf.with_columns(
            pl.coalesce("slate_season", _season_from_str(c("start_time"))).alias("season"),
            pl.coalesce("slate_format", fmt_fb).alias("format"),
            _when(r_rules, pl.lit("multi_over_20")).alias("room_label"),
            ((mx > 0) & (ent >= mx)).alias("filled_flag"),
            *rakes,
            c("lineup_file_relative_path").is_not_null().alias("has_lineups"),
        )
        integ = _compute_contest_score_integrity(
            stat_dir,
            cf.select("contest_id", "slate_id"),
            out["dfs_salary"],
            out["dfs_realized_points"],
        )
        cf = _lj(cf, integ, "contest_id")
    out["dfs_contest"] = _fin("dfs_contest", cf)

    if not (pay := rd("dfs_contest_payout")).is_empty():
        pk_e = c("payout_kind").cast(pl.String).replace("", None).fill_null("cash")
        pay = pay.with_columns(_div100(c("amount")).alias("payout_usd"), pk_e)
    out["dfs_contest_payout"] = _fin("dfs_contest_payout", pay)

    if not (own := rd("dfs_actual_ownership")).is_empty():
        sl_e = [c("slate_id").cast(pl.String).replace("", None), c("slot").cast(pl.String).fill_null("CLASSIC")]
        own = _lj(normalize_team_column(own.with_columns(sl_e)), sp_gsis, ["slate_id", "slate_player_id"])
        own = resolve_gsis(own, "_pid", ext_col="operator_player_id", pre_col="sp_gsis", pre_over_dst=True)
    own_fin = _fin("dfs_actual_ownership", own)
    derived_own = _derive_actual_ownership_from_lineups(lake, out["dfs_contest"], own_fin, out["dfs_salary"])
    out["dfs_actual_ownership"] = (
        _fin("dfs_actual_ownership", pl.concat([own_fin, derived_own])) if not derived_own.is_empty() else own_fin
    )

    sm_st = slate_meta.select("slate_id", "slate_start_time_utc")
    own_lock, own_kick = _extract_ownership_timestamps(stat_dir)
    vp_ctx = (sm_st, sg_df, game_df, sp_lookup, own_lock, own_kick, resolve_gsis)
    out["dfs_vendor_projection"] = _build_vendor_projections(stat_dir, vp_ctx)

    if not (ros := rd("dfs_pregame_roster")).is_empty():
        ros = ros.filter(c("stat_gid").is_not_null() & c("stat_api_player_id").is_not_null())
        g_cols = gsel("canon_gid", "g_season", "g_week", "g_kickoff_utc")
        ros = _lj(_lj(ros.join(g_cols, on="stat_gid", how="inner"), team_df, "team_id"), pid_df, "stat_api_player_id")
        ros = _lj(_lj(ros, slates_by_gid, "stat_gid").with_columns(c("slate_id").fill_null("")), sm_st, "slate_id")
        r_ren = {"canon_gid": "game_id", "g_season": "season", "g_week": "week", "_gsis_pid": "gsis_id"}
        r_ren |= {"team_code": "team", "g_kickoff_utc": "kickoff_utc"}
        ros = ros.rename(r_ren).with_columns(
            _as_of_nullable("kickoff_utc", "slate_start_time_utc").alias("known_at_main_lock")
        )
    out["dfs_pregame_roster"] = _fin("dfs_pregame_roster", ros)

    if not (pr := rd("dfs_props_consensus")).is_empty():
        pr = pr.with_columns(
            c("is_opening").fill_null(False), polars_parse_utc_expr(c("captured_at")).alias("captured_at_utc")
        )
        pr = _lj(pr, gsel("canon_gid", "g_kickoff_utc"), "stat_api_game_id", "stat_gid")
        pr = _lj(pr, pid_df, "stat_api_player_id").rename({"_gsis_pid": "gsis_id"})
        pr = pr.with_columns(_gid("stat_api_game_id"), _line_kind_expr())
    out["dfs_props_consensus"] = _fin("dfs_props_consensus", pr)

    if not (ln := rd("dfs_game_line")).is_empty():
        ln = ln.with_columns(
            c("is_opening").fill_null(False), polars_parse_utc_expr(c("captured_at")).alias("captured_at_utc")
        )
        ln = _lj(ln, gsel("canon_gid", "g_kickoff_utc"), "_sg", "stat_gid")
        ln = ln.with_columns(_gid("_sg"), _line_kind_expr(has_source=True))
    out["dfs_game_line"] = _fin("dfs_game_line", ln)

    if not (we := rd("dfs_weather")).is_empty():
        we = _lj(we, gsel("canon_gid", "g_season"), "_sg", "stat_gid").rename({"g_season": "season"})
        mfs = c("minutes_from_start")
        rk_b = ((mfs.is_null(), pl.lit("unknown")), (mfs == 0, pl.lit("at_kickoff")), (mfs < 0, pl.lit("pre_kickoff")))
        rk = _when(rk_b, pl.lit("post_kickoff")).alias("reading_kind")
        we = we.with_columns(
            _gid("_sg"),
            rk,
            _div100(_snum(c("precipitation_probability"), pl.Float64)).alias("precipitation_probability"),
            polars_parse_utc_expr(c("recorded_at")).alias("recorded_at_utc"),
        )
    out["dfs_weather"] = _fin("dfs_weather", we)
    return out


def build_silver_dfs_tables(
    lake: store.LakeStore, *, dry_run: bool = False, budget: ExecutionBudget | None = None
) -> layer.LayerBuildSummary:
    """Build, validate, diff, and atomically publish `data/silver/dfs/` tables."""
    resolved_budget = resolve_execution_budget(budget)
    spec = dfs_state.SILVER_DFS_LAYER_SPEC

    def _build_frames_and_state() -> tuple[dict[str, pl.DataFrame], Callable[..., store.DfsSilverState], None]:
        bronze_inputs, lineups_by_cid = _scan_bronze_stat_api(lake)
        silver_nfl_inputs = dfs_state.collect_silver_nfl_inputs(lake)
        frames = _build_core_tables(lake, lineups_by_cid)

        def _make_state(run_id: str, built_at: str, tables: dict[str, store.CoreTableRecord]) -> store.DfsSilverState:
            return store.DfsSilverState(
                run_id=run_id,
                built_at=built_at,
                bronze_stat_api_inputs=bronze_inputs,
                silver_nfl_inputs=silver_nfl_inputs,
                tables=tables,
                code_sha256=dfs_state.hash_silver_dfs_code(),
            )

        return frames, _make_state, None

    with use_execution_budget(resolved_budget):
        return layer.publish_frame_layer(
            lake,
            spec,
            run_id_prefix="dfs",
            error_type=dfs_state.DfsSilverBuildFailed,
            summary_type=layer.LayerBuildSummary,
            build_frames_and_state=_build_frames_and_state,
            run_checks_fn=lambda con: run_silver_dfs_checks(con, lake, include_bronze_reconciliation=True),
            dry_run=dry_run,
        )


def verify_silver_dfs_tables(
    lake: store.LakeStore, *, deep: bool = False, snapshot: bool = False, budget: ExecutionBudget | None = None
) -> tuple[int, list[str]]:
    """Verify published `silver/dfs/` files and DuckDB checks against `manifest/dfs_silver_state.json`."""
    resolved_budget = resolve_execution_budget(budget)
    with use_execution_budget(resolved_budget):
        return layer.verify_layer_tables(
            lake,
            dfs_state.SILVER_DFS_LAYER_SPEC,
            deep=deep,
            snapshot=snapshot,
            run_extra_checks=lambda con, _state: (
                run_silver_dfs_checks(con, lake, include_bronze_reconciliation=not snapshot).outcomes
            ),
        )
