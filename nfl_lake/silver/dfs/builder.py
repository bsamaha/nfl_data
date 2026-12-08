"""Deterministic offline Silver DFS builder (`data/bronze/stat_api/` -> `data/silver/dfs/`)."""

from __future__ import annotations

import hashlib
import re
import shutil
import uuid
from collections import defaultdict
from collections.abc import Callable, Sequence
from compression import zstd
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from pathlib import Path

import duckdb
import polars as pl

from nfl_lake.platform import store
from nfl_lake.platform.changes import compare_table
from nfl_lake.platform.clock import PerGameKickoffCutoff, as_of_polars_expr
from nfl_lake.platform.sql import (
    ExecutionBudget,
    open_utc_duckdb,
    resolve_execution_budget,
    resolve_max_threads,
    sql_path,
    use_execution_budget,
)
from nfl_lake.silver.dfs import state as dfs_state
from nfl_lake.silver.dfs.checks import run_silver_dfs_checks
from nfl_lake.silver.dfs.lineups import count_lineup_csv_bytes
from nfl_lake.silver.dfs.rake_analysis import RAKE_SUMMARY_SCHEMA, compute_2026_fill_and_rake_summary
from nfl_lake.silver.markets.entities import normalize_player_name, normalize_team_code

_CONTEST_FILE_ID_RE = re.compile(r"contest_(\d+)\.csv\.zst$")
_RAKE_TABLE = "dfs_contest_rake_summary_2026"
_CORE_TABLES = tuple(n for n in dfs_state.SILVER_DFS_TABLE_NAMES if n != _RAKE_TABLE)
_QUANTILES = ("p05", "p10", "p15", "p25", "p50", "p75", "p85", "p90", "p95")
_LOCK_FIELDS = ("projection", "floor", "ceiling", "projected_ownership")
_DT: dict[str, pl.DataType] = {"s": pl.String, "i": pl.Int32, "l": pl.Int64, "u": pl.UInt32} | {
    "f": pl.Float64,
    "b": pl.Boolean,
    "t": pl.Datetime("us", "UTC"),
    "ls": pl.List(pl.String),
}
_SCHEMA_LINES = f"""
dfs_slate|slate_id:s draft_group_id:s format:s slate_name:s slate_date:s start_time_utc:t season:i week:i game_ids:ls game_count:i is_main:b
dfs_salary|slate_id:s slate_player_id:s operator_player_export_id:s operator_player_id:s stat_api_player_id:l gsis_id:s player_name:s position:s eligible_positions:s team:s opponent:s game_id:s salary:i captain_salary:i avg_points:f injury_indicator:s injury_details:s
dfs_realized_points|slate_id:s slate_player_id:s stat_api_player_id:l gsis_id:s realized_draftkings_points:f slate_date:s
dfs_contest|contest_id:s operator_contest_id:s slate_id:s season:i contest_name:s format:s room_label:s entry_fee_usd:f prize_pool_usd:f entry_count:i max_entries:i max_entries_per_user:i paid_places:i first_prize_usd:f is_guaranteed:b is_qualifier:b filled_flag:b effective_rake:f posted_rake:f start_time_utc:t contest_state:s status:s has_lineups:b complete_file:b file_sampled:b lineup_file_relative_path:s lineup_entry_count:i
dfs_contest_payout|contest_id:s slate_id:s season:i min_position:i max_position:i payout_usd:f payout_kind:s quantity:i description:s
dfs_actual_ownership|contest_id:s slate_id:s season:i slate_player_id:s operator_player_id:s gsis_id:s player_name:s team:s position:s slot:s salary:i lineups:i lineups_used:i entry_count:i actual_ownership:f total_ownership:f
dfs_vendor_projection|slate_id:s slate_player_id:s operator_player_export_id:s stat_api_player_id:l gsis_id:s player_name:s position:s team:s game_id:s slate_game_id:l salary:i slate_start_time_utc:t kickoff_utc:t final_pre_kickoff_projection:f final_pre_kickoff_floor:f final_pre_kickoff_ceiling:f final_pre_kickoff_projected_ownership:f at_slate_lock_projection:f at_slate_lock_floor:f at_slate_lock_ceiling:f at_slate_lock_projected_ownership:f at_slate_lock_source_timestamp_utc:t last_update_time_utc:t has_update_history:b at_slate_lock_fallback_used:b std_dev:f baseline_fantasy_pts:f {" ".join(f"quantile_{q}:f" for q in _QUANTILES)}
dfs_contest_projected_ownership_recomputed|slate_id:s group_or_contest_key:s stat_api_player_id:l gsis_id:s player_name:s position:s team:s as_of_utc:t model_name:s computed_after_slate:b projected_ownership:f captain_ownership:f flex_ownership:f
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
_SCHEMAS[_RAKE_TABLE] = RAKE_SUMMARY_SCHEMA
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


def _utc(expr: pl.Expr, *, assume_utc_if_naive: bool = False) -> pl.Expr:
    s = expr.cast(pl.String).str.strip_chars().replace("", None)
    parsed = s.str.to_datetime("%+", time_unit="us", time_zone="UTC", strict=False)
    if not assume_utc_if_naive:
        return parsed
    naive = s.str.to_datetime("%Y-%m-%dT%H:%M:%S%.f", time_unit="us", strict=False).dt.replace_time_zone("UTC")
    return pl.coalesce(parsed, naive)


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


def _norm_team(df: pl.DataFrame, col: str = "team") -> pl.DataFrame:
    m = {r: code for r in df[col].drop_nulls().unique().to_list() if (code := normalize_team_code(str(r)))}
    expr = pl.col(col).cast(pl.String).replace_strict(m, default=None, return_dtype=pl.String).alias(col)
    return df.with_columns(expr)


def _scan_bronze_stat_api(
    lake: store.LakeStore, *, budget: ExecutionBudget | None = None
) -> tuple[dict[str, str], dict[str, tuple[str, int]]]:
    stat_dir = dfs_state.bronze_stat_api_dir(lake)
    paths = [p for p in sorted(stat_dir.rglob("*")) if p.is_file()] if stat_dir.is_dir() else []
    if not paths:
        return {}, {}
    lu_dir = stat_dir / "dfs" / "contest_lineups_dk"

    def _work(path: Path) -> tuple[str, tuple[str, int] | None]:
        if path.is_relative_to(lu_dir) and (m := _CONTEST_FILE_ID_RE.search(path.name)):
            raw = path.read_bytes()
            return hashlib.sha256(raw).hexdigest(), (m.group(1), count_lineup_csv_bytes(raw))
        return store.compute_file_sha256(path), None

    workers = resolve_max_threads(len(paths), budget, default_cap=16)
    if workers == 1:
        results = [_work(p) for p in paths]
    else:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            results = list(pool.map(_work, paths))
    inputs, lineups = {}, {}
    for path, (digest, info) in zip(paths, results, strict=True):
        inputs[rel := lake.relative_posix_path(path)] = digest
        if info is not None:
            lineups[info[0]] = (rel, info[1])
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


def _build_game_lookup(stat_dir: Path, silver_nfl_dir: Path) -> pl.DataFrame:
    by_pair: dict[tuple[int, frozenset[str]], list[tuple]] = defaultdict(list)
    if (sg_path := silver_nfl_dir / "game.parquet").is_file():
        cols = ["game_id", "season", "week", "away_team", "home_team", "kickoff_utc"]
        s_df = pl.read_parquet(sg_path, columns=cols).with_columns(_utc(pl.col("kickoff_utc")).alias("kickoff_utc"))
        for gid, s, w, away, home, ko in s_df.iter_rows():
            ca, ch = normalize_team_code(away), normalize_team_code(home)
            if gid and s is not None and w is not None and ca and ch:
                by_pair[(int(s), frozenset({ca, ch}))].append((str(gid), int(w), ca, ch, ko))
    g_paths = sorted((stat_dir / "nfl" / "games").glob("*.parquet"))
    g_df = _read_pq(g_paths, "id season_id week away_team home_team game_time")
    if not g_df.is_empty():
        g_df = g_df.with_columns(_utc(pl.col("game_time")).alias("game_time"))
    game_map: dict[int, tuple] = {}
    for sg, sid, wk, ar, hr, ko in g_df.iter_rows():
        if sg is None or sid is None:
            continue
        s_i, w_i = int(sid), int(wk) if wk is not None else 0
        ca, ch = normalize_team_code(ar) or str(ar or ""), normalize_team_code(hr) or str(hr or "")
        cands = by_pair.get((s_i, frozenset({ca, ch})), [])
        close = [(d, x) for x in cands if ko and x[4] and (d := abs((x[4] - ko).total_seconds())) <= 172800]
        m = min(close, key=lambda x: x[0])[1] if close else next((x for x in cands if x[1] == w_i), None)
        fb = (f"{s_i}_{w_i:02d}_{ca}_{ch}", s_i, w_i, ca, ch, ko)
        game_map[int(sg)] = (m[0], s_i, m[1], m[2], m[3], m[4] or ko) if m else fb
    sc = _sc("stat_gid:l canon_gid:s g_season:i g_week:i g_away:s g_home:s g_kickoff_utc:t")
    return pl.DataFrame([(sg, *v) for sg, v in game_map.items()], schema=sc, orient="row")


def _load_json_dir(
    folder: Path, schema: pl.Schema, req: bytes | None = None, *, budget: ExecutionBudget | None = None
) -> pl.DataFrame:
    paths = sorted(folder.glob("*.json.zst")) if folder.is_dir() else []
    if not paths:
        return pl.DataFrame(schema=schema)

    def _one(path: Path) -> pl.DataFrame | None:
        raw = zstd.decompress(path.read_bytes())
        return None if (req is not None and req not in raw) else pl.read_json(raw, schema=schema)

    workers = resolve_max_threads(len(paths), budget, default_cap=16)
    if workers == 1:
        frames = [df for p in paths if (df := _one(p)) is not None]
    else:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            frames = [df for df in pool.map(_one, paths) if df is not None]
    return pl.concat(frames) if frames else pl.DataFrame(schema=schema)


def _build_recomputed(
    stat_dir: Path, sm_st: pl.DataFrame, resolve_gsis: Callable, *, budget: ExecutionBudget | None = None
) -> tuple[pl.DataFrame, ...]:
    c, tbl = pl.col, "dfs_contest_projected_ownership_recomputed"

    def _empty(name: str) -> pl.DataFrame:
        return pl.DataFrame(schema=_SCHEMAS[name])

    own_raw = _load_json_dir(stat_dir / "dfs" / "projected_ownership_dk_2026", _OWN_SCHEMA, budget=budget)
    if own_raw.is_empty():
        e_lk, e_kk = (
            pl.DataFrame(schema=_sc("slate_id:s own_lock_ts:t")),
            pl.DataFrame(schema=_sc("slate_id:s stat_gid:l own_kick_ts:t")),
        )
        return e_lk, e_kk, _empty(tbl)
    own_sl = (
        own_raw.unnest("slate").rename({"id": "slate_id", "model": "model_name"}).filter(c("slate_id").is_not_null())
    )
    own_sl = own_sl.with_columns(_utc(c("start_time")).alias("own_lock_ts"), _utc(c("as_of")).alias("as_of_utc"))
    own_u = own_sl.unique(subset=["slate_id"], keep="last")
    own_lock = own_u.select("slate_id", "own_lock_ts")
    ok = own_u.select("slate_id", "games").explode("games").filter(c("games").is_not_null()).unnest("games")
    ok = ok.select("slate_id", _snum(c("game_id"), pl.Int64).alias("stat_gid"), _utc(c("kickoff")).alias("own_kick_ts"))
    own_kick = ok.filter(c("stat_gid").is_not_null() & c("own_kick_ts").is_not_null()).unique(
        ["slate_id", "stat_gid"], keep="last"
    )
    op = _lj(own_sl, sm_st, "slate_id")
    es = pl.coalesce("own_lock_ts", "slate_start_time_utc")
    op = op.with_columns(es.alias("_effective_lock_ts"))
    after = (
        pl.when(c("as_of_utc").is_not_null() & c("_effective_lock_ts").is_not_null())
        .then(
            ~as_of_polars_expr(
                PerGameKickoffCutoff(strict=False),
                timestamp_col="as_of_utc",
                kickoff_col="_effective_lock_ts",
            )
        )
        .otherwise(None)
    )
    op = op.with_columns(after.alias("computed_after_slate")).drop("_effective_lock_ts")
    op = op.select("slate_id", "as_of_utc", "model_name", "computed_after_slate", "players").explode("players")
    op = op.filter(c("players").is_not_null()).unnest("players").rename({"name": "player_name"})
    op = op.with_columns(_snum(c("player_id"), pl.Int64).alias("stat_api_player_id")).filter(
        c("stat_api_player_id").is_not_null()
    )
    if op.is_empty():
        return own_lock, own_kick, _empty(tbl)
    op = resolve_gsis(_norm_team(op))
    skip = {"group_or_contest_key", "projected_ownership", "captain_ownership", "flex_ownership"}
    base = tuple(k for k in _SCHEMAS[tbl] if k not in skip)
    nf, pk = (
        pl.lit(None, dtype=pl.Float64),
        _div100(_snum(c("peak_total_pct"), pl.Float64)).alias("projected_ownership"),
    )
    s_lvl = op.select(
        *base,
        pl.lit("slate").alias("group_or_contest_key"),
        pk,
        nf.alias("captain_ownership"),
        nf.alias("flex_ownership"),
    )
    gm = (("total_pct", "projected_ownership"), ("captain_pct", "captain_ownership"), ("flex_pct", "flex_ownership"))
    g_e = [_div100(_snum(c(s), pl.Float64)).alias(d) for s, d in gm]
    g_lvl = op.select(*base, "by_group").explode("by_group").filter(c("by_group").is_not_null()).unnest("by_group")
    g_lvl = g_lvl.select(*base, c("key").fill_null("").alias("group_or_contest_key"), *g_e).filter(
        c("group_or_contest_key") != ""
    )
    return own_lock, own_kick, _fin(tbl, pl.concat([s_lvl, g_lvl]))


def _build_vendor_projections(stat_dir: Path, ctx: tuple, *, budget: ExecutionBudget | None = None) -> pl.DataFrame:
    sm_st, sg_df, game_df, sp_lookup, own_lock, own_kick, resolve_gsis = ctx
    c = pl.col
    proj_raw = _load_json_dir(stat_dir / "dfs" / "projections_dk_2026", _PROJ_SCHEMA, req=b"available", budget=budget)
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
        _utc(c("last_update_time")).alias("last_update_time_utc"),
    ]
    vp = _norm_team(vp).rename({"name": "player_name"}).with_columns(*p_e, *n_e, *q_e)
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
    hist = hist.with_columns(_utc(c("timestamp")).alias("_hts")).filter(c("_hts").is_not_null())
    r_sc = _sc("_rid:u _rt:t _rfb:b " + " ".join(f"_r_{f}:f" for f in _LOCK_FIELDS))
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
        rebuilt = ag.select("_rid", *r_e, rt_e, (~c("_hb")).alias("_rfb"))
    lk_e = [
        pl.when(fast).then(f"final_pre_kickoff_{f}").otherwise(f"_r_{f}").alias(f"at_slate_lock_{f}")
        for f in _LOCK_FIELDS
    ]
    fb_u = pl.when(fast).then(False).otherwise(c("_rfb").fill_null(False)).alias("at_slate_lock_fallback_used")
    ts_u = pl.when(fast).then("last_update_time_utc").otherwise("_rt").alias("at_slate_lock_source_timestamp_utc")
    vp = _lj(_lj(vp, has_h, "_rid"), rebuilt, "_rid")
    return _fin("dfs_vendor_projection", vp.with_columns(c("has_update_history").fill_null(False), fb_u, ts_u, *lk_e))


def _build_core_tables(
    lake: store.LakeStore, lineups_by_cid: dict[str, tuple[str, int]], *, budget: ExecutionBudget | None = None
) -> dict[str, pl.DataFrame]:
    stat_dir, c = dfs_state.bronze_stat_api_dir(lake), pl.col
    if not stat_dir.is_dir():
        return {name: pl.DataFrame(schema=_SCHEMAS[name]) for name in _CORE_TABLES}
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
            slates_by_gid.join(gsel("canon_gid", "g_season", "g_week"), on="stat_gid", how="inner")
            .group_by("slate_id")
            .agg(
                c("canon_gid").unique().sort().alias("game_ids"),
                c("g_season").min().alias("_gs"),
                c("g_week").filter(c("g_week") > 0).min().alias("week"),
            )
        )
        fmt = c("game_type").cast(pl.String).fill_null("classic").str.strip_chars().str.to_lowercase().alias("format")
        sl = _lj(sl, sg_agg, "slate_id").with_columns(
            fmt,
            c("name").cast(pl.String).fill_null("").alias("slate_name"),
            _utc(c("start_time")).alias("start_time_utc"),
            pl.coalesce("_gs", _season_from_str(c("slate_date"))).alias("season"),
            c("game_ids").fill_null(pl.lit([], dtype=pl.List(pl.String))),
            c("is_main").fill_null(False),
        )
        sl = sl.with_columns(c("game_ids").list.len().alias("game_count"))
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
            _utc(c("start_time")).alias("start_time_utc"),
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
    out["dfs_contest"] = _fin("dfs_contest", cf)

    if not (pay := rd("dfs_contest_payout")).is_empty():
        pk_e = c("payout_kind").cast(pl.String).replace("", None).fill_null("cash")
        pay = pay.with_columns(_div100(c("amount")).alias("payout_usd"), pk_e)
    out["dfs_contest_payout"] = _fin("dfs_contest_payout", pay)

    if not (own := rd("dfs_actual_ownership")).is_empty():
        sl_e = [c("slate_id").cast(pl.String).replace("", None), c("slot").cast(pl.String).fill_null("CLASSIC")]
        own = _lj(_norm_team(own.with_columns(sl_e)), sp_gsis, ["slate_id", "slate_player_id"])
        own = resolve_gsis(own, "_pid", ext_col="operator_player_id", pre_col="sp_gsis", pre_over_dst=True)
    out["dfs_actual_ownership"] = _fin("dfs_actual_ownership", own)

    sm_st = slate_meta.select("slate_id", "slate_start_time_utc")
    own_lock, own_kick, recomp = _build_recomputed(stat_dir, sm_st, resolve_gsis, budget=budget)
    out["dfs_contest_projected_ownership_recomputed"] = recomp
    vp_ctx = (sm_st, sg_df, game_df, sp_lookup, own_lock, own_kick, resolve_gsis)
    out["dfs_vendor_projection"] = _build_vendor_projections(stat_dir, vp_ctx, budget=budget)

    if not (ros := rd("dfs_pregame_roster")).is_empty():
        ros = ros.filter(c("stat_gid").is_not_null() & c("stat_api_player_id").is_not_null())
        g_cols = gsel("canon_gid", "g_season", "g_week", "g_kickoff_utc")
        ros = _lj(_lj(ros.join(g_cols, on="stat_gid", how="inner"), team_df, "team_id"), pid_df, "stat_api_player_id")
        ros = _lj(_lj(ros, slates_by_gid, "stat_gid").with_columns(c("slate_id").fill_null("")), sm_st, "slate_id")
        r_ren = {"canon_gid": "game_id", "g_season": "season", "g_week": "week", "_gsis_pid": "gsis_id"}
        r_ren |= {"team_code": "team", "g_kickoff_utc": "kickoff_utc"}
        ko_c, ss_c = c("kickoff_utc"), c("slate_start_time_utc")
        known_pre = as_of_polars_expr(
            PerGameKickoffCutoff(strict=False), timestamp_col="kickoff_utc", kickoff_col="slate_start_time_utc"
        )
        known = pl.when(ko_c.is_not_null() & ss_c.is_not_null()).then(known_pre).otherwise(None)
        ros = ros.rename(r_ren).with_columns(known.alias("known_at_main_lock"))
    out["dfs_pregame_roster"] = _fin("dfs_pregame_roster", ros)

    if not (pr := rd("dfs_props_consensus")).is_empty():
        pr = pr.with_columns(c("is_opening").fill_null(False), _utc(c("captured_at")).alias("captured_at_utc"))
        pr = _lj(pr, gsel("canon_gid", "g_kickoff_utc"), "stat_api_game_id", "stat_gid")
        pr = _lj(pr, pid_df, "stat_api_player_id").rename({"_gsis_pid": "gsis_id"})
        ca_c, gk_c = c("captured_at_utc"), c("g_kickoff_utc")
        pre = as_of_polars_expr(PerGameKickoffCutoff(), timestamp_col="captured_at_utc", kickoff_col="g_kickoff_utc")
        lk_p = _when(
            (
                (ca_c.is_null() | gk_c.is_null(), pl.lit("unknown")),
                (~pre, pl.lit("post_kickoff")),
                (c("is_opening"), pl.lit("opening")),
            ),
            pl.lit("pregame"),
        )
        pr = pr.with_columns(_gid("stat_api_game_id"), lk_p.alias("line_kind"))
    out["dfs_props_consensus"] = _fin("dfs_props_consensus", pr)

    if not (ln := rd("dfs_game_line")).is_empty():
        ln = ln.with_columns(c("is_opening").fill_null(False), _utc(c("captured_at")).alias("captured_at_utc"))
        ln = _lj(ln, gsel("canon_gid", "g_kickoff_utc"), "_sg", "stat_gid")
        ca_c, gk_c = c("captured_at_utc"), c("g_kickoff_utc")
        pre = as_of_polars_expr(PerGameKickoffCutoff(), timestamp_col="captured_at_utc", kickoff_col="g_kickoff_utc")
        lk = _when(
            (
                (ca_c.is_null() | gk_c.is_null(), pl.lit("unknown")),
                (~pre, pl.lit("post_kickoff")),
                (c("is_opening"), pl.lit("opening")),
            ),
            pl.lit("pregame"),
        )
        ln = ln.with_columns(_gid("_sg"), lk.alias("line_kind"))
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
            _utc(c("recorded_at")).alias("recorded_at_utc"),
        )
    out["dfs_weather"] = _fin("dfs_weather", we)
    return out


def _register_dfs_views(
    con: duckdb.DuckDBPyConnection, folder: Path, tables: Sequence[str] = dfs_state.SILVER_DFS_TABLE_NAMES
) -> None:
    con.execute("CREATE SCHEMA IF NOT EXISTS silver_dfs")
    for name in tables:
        pq = sql_path(folder / f"{name}.parquet")
        con.execute(f"CREATE OR REPLACE VIEW silver_dfs.{name} AS SELECT * FROM read_parquet('{pq}')")


def _cell(v: object) -> object:
    return v if v is None or isinstance(v, (bool, int, float, str)) else str(v)


def build_silver_dfs_tables(
    lake: store.LakeStore, *, dry_run: bool = False, budget: ExecutionBudget | None = None
) -> dfs_state.DfsSilverBuildSummary:
    """Build, validate, diff, and atomically publish `data/silver/dfs/` tables."""
    if lake.read_only:
        raise PermissionError(f"{lake.root_dir} is a read-only snapshot store")
    resolved_budget = resolve_execution_budget(budget)
    run_id = f"dfs_{store.utc_now():%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:4]}"
    staged_dir, output_dir = lake.staging_dir / run_id, dfs_state.silver_dfs_dir(lake)

    with use_execution_budget(resolved_budget), lake.acquire_lock(dfs_state.SILVER_DFS_LOCK_RESOURCE):
        recovery_note = None if dry_run else dfs_state.recover_interrupted_silver_dfs_publish(lake)
        bronze_inputs, lineups_by_cid = _scan_bronze_stat_api(lake, budget=resolved_budget)
        silver_nfl_inputs = dfs_state.collect_silver_nfl_inputs(lake, budget=resolved_budget)
        frames = _build_core_tables(lake, lineups_by_cid, budget=resolved_budget)
        shutil.rmtree(staged_dir, ignore_errors=True)
        staged_dir.mkdir(parents=True, exist_ok=True)
        try:
            table_rows, table_records = {}, {}

            def _stage(name: str, frame: pl.DataFrame) -> None:
                out_p = staged_dir / f"{name}.parquet"
                frame.write_parquet(out_p, compression="zstd")
                rel = lake.relative_posix_path(output_dir / f"{name}.parquet")
                table_rows[name] = frame.height
                table_records[name] = store.CoreTableRecord(
                    rows=frame.height, files={rel: store.compute_file_sha256(out_p)}
                )

            for name in _CORE_TABLES:
                _stage(name, frames[name])
            con, keys = open_utc_duckdb(resolved_budget), dfs_state.SILVER_DFS_TABLE_KEYS
            try:
                _register_dfs_views(con, staged_dir, _CORE_TABLES)
                _stage(_RAKE_TABLE, compute_2026_fill_and_rake_summary(con))
                _register_dfs_views(con, staged_dir, (_RAKE_TABLE,))
                check_report = run_silver_dfs_checks(
                    con, lake, include_bronze_reconciliation=True, budget=resolved_budget
                )
                table_changes = {}
                for n in dfs_state.SILVER_DFS_TABLE_NAMES:
                    pub = [p] if (p := output_dir / f"{n}.parquet").is_file() else []
                    table_changes[n] = compare_table(con, n, keys[n], pub, [staged_dir / f"{n}.parquet"])
            finally:
                con.close()

            if check_report.errors:
                bad = ", ".join(o.name for o in check_report.errors)
                raise dfs_state.DfsSilverBuildFailed(f"silver build dfs failed hard check(s): {bad}")

            if not dry_run:
                st_obj = dfs_state.DfsSilverState(
                    run_id=run_id,
                    built_at=store.format_utc_iso(store.utc_now()),
                    bronze_stat_api_inputs=bronze_inputs,
                    silver_nfl_inputs=silver_nfl_inputs,
                    tables=table_records,
                    code_sha256=dfs_state.hash_silver_dfs_code(),
                )
                checks_rec = [
                    store.CheckResultRecord(
                        name=o.name,
                        severity=o.severity,
                        description=o.description,
                        failure_count=o.failure_count,
                        sample_rows=[{k: _cell(v) for k, v in zip(o.columns, r, strict=True)} for r in o.sample_rows],
                    )
                    for o in check_report.outcomes
                ]
                ch_rec = {
                    n: store.TableChangeRecord(**{k: v for k, v in asdict(tc).items() if k != "table_name"})
                    for n, tc in table_changes.items()
                }
                qr = store.QualityReport(run_id=run_id, checks=checks_rec, table_profiles={}, table_changes=ch_rec)
                store.publish_layer(
                    staged_dir=staged_dir,
                    published_dir=output_dir,
                    backup_dir=dfs_state.silver_dfs_backup_dir(lake),
                    save_state=lambda: dfs_state.save_dfs_silver_state(lake, st_obj),
                    save_quality_report=lambda: dfs_state.save_dfs_quality_report(lake, qr),
                    build_error_type=dfs_state.DfsSilverBuildFailed,
                    layer_name="silver/dfs",
                    state_filename=dfs_state.DFS_STATE_FILENAME,
                )

            return dfs_state.DfsSilverBuildSummary(
                run_id, not dry_run, dry_run, table_rows, check_report, table_changes, recovery_note
            )
        finally:
            shutil.rmtree(staged_dir, ignore_errors=True)


def verify_silver_dfs_tables(
    lake: store.LakeStore, *, deep: bool = False, snapshot: bool = False, budget: ExecutionBudget | None = None
) -> tuple[int, list[str]]:
    """Verify published `silver/dfs/` files and DuckDB checks against `manifest/dfs_silver_state.json`."""
    resolved_budget = resolve_execution_budget(budget)
    output_dir, state = dfs_state.silver_dfs_dir(lake), dfs_state.load_dfs_silver_state(lake)
    if state is None:
        orphan = not snapshot and output_dir.exists() and any(output_dir.rglob("*.parquet"))
        return (0, ["silver/dfs/ has parquet files without manifest/dfs_silver_state.json"]) if orphan else (0, [])
    errors: list[str] = []
    present: list[tuple[str, Path, str]] = []
    recorded_files: set[str] = set()
    for name in dfs_state.SILVER_DFS_TABLE_NAMES:
        if (rec := state.tables.get(name)) is None or not rec.files:
            errors.append(f"silver/dfs: missing state record for {name}")
            continue
        recorded_files.update(rec.files)
        for rel, exp_sha in rec.files.items():
            if (target := lake.root_dir / rel).is_file():
                present.append((rel, target, exp_sha))
            else:
                errors.append(f"silver/dfs: missing file {rel}")
    if output_dir.exists():
        for pq in sorted(output_dir.rglob("*.parquet")):
            if (rel := lake.relative_posix_path(pq)) not in recorded_files:
                errors.append(f"{rel}: untracked file on disk; run silver build dfs to clean up")
    if deep and present:
        workers = resolve_max_threads(len(present), resolved_budget, default_cap=16)
        if workers == 1:
            digests = [store.compute_file_sha256(x[1]) for x in present]
        else:
            with ThreadPoolExecutor(max_workers=workers) as pool:
                digests = list(pool.map(store.compute_file_sha256, [x[1] for x in present]))
        for (rel, _, exp), act in zip(present, digests, strict=True):
            if act != exp:
                errors.append(f"silver/dfs: sha256 mismatch for {rel}")
    if not errors:
        con = open_utc_duckdb(resolved_budget)
        try:
            for name in dfs_state.SILVER_DFS_TABLE_NAMES:
                recorded_rows = state.tables[name].rows
                pq = sql_path(output_dir / f"{name}.parquet")
                try:
                    actual_rows = int(con.execute(f"SELECT count(*) FROM read_parquet('{pq}')").fetchall()[0][0])
                except duckdb.Error as error:
                    errors.append(f"silver/dfs/{name}: cannot be read ({error}); run silver build dfs")
                    continue
                if actual_rows != recorded_rows:
                    errors.append(
                        f"silver/dfs/{name}: has {actual_rows} rows, recorded {recorded_rows}; run silver build dfs"
                    )
            if not errors:
                _register_dfs_views(con, output_dir)
                report = run_silver_dfs_checks(
                    con, lake, include_bronze_reconciliation=not snapshot, budget=resolved_budget
                )
                errors.extend(f"silver/dfs check {o.name} failed ({o.failure_count} rows)" for o in report.errors)
        finally:
            con.close()
    return len(present), errors
