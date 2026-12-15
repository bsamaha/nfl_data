"""Reproducible head-to-head comparison between lake projections and archived vendor projections."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from nfl_lake.platform.sql import open_utc_duckdb, sql_path
from nfl_lake.platform.store import LakeStore


@dataclass(frozen=True)
class VendorComparisonRow:
    segment: str
    matched_rows: int
    lake_mean_absolute_error: float
    vendor_mean_absolute_error: float
    mean_absolute_error_delta: float
    mean_absolute_error_delta_standard_error: float
    lake_root_mean_squared_error: float
    vendor_root_mean_squared_error: float
    lake_mean_bias: float
    vendor_mean_bias: float


@dataclass(frozen=True)
class VendorComparisonReport:
    vendor_source_name: str
    slate_scope: str
    overall: VendorComparisonRow
    by_position: tuple[VendorComparisonRow, ...]
    by_week: tuple[VendorComparisonRow, ...]


def _resolve_vendor_paths(
    lake: LakeStore, vendor_path: Path | None, slates_path: Path | None
) -> tuple[Path, Path | None]:
    dfs_dir = lake.root_dir / "silver" / "dfs"
    resolved_vendor = vendor_path or dfs_dir / "dfs_vendor_projection.parquet"
    if slates_path is not None:
        return resolved_vendor, slates_path
    candidate = dfs_dir / "dfs_slate.parquet"
    return resolved_vendor, (candidate if vendor_path is None and candidate.is_file() else None)


def _row_from_sql_tuple(row: tuple) -> VendorComparisonRow:
    return VendorComparisonRow(str(row[0]), int(row[1]), *(float(value) for value in row[2:10]))


def compare_lake_vs_vendor_projections(
    lake: LakeStore,
    *,
    vendor_path: Path | None = None,
    slates_path: Path | None = None,
    main_slate_only: bool = True,
    use_final_pre_kickoff: bool = False,
    before_inactives: bool = False,
    projections_dir: Path | None = None,
    holdout_start_season: int = 2026,
    holdout_start_week: int | None = 13,
    max_eval_week: int | None = None,
) -> VendorComparisonReport:
    """Compare Gold projections against archived `silver/dfs` or optional vendor projections.

    `before_inactives` scores the skill projection made without the game-day roster flags; `projections_dir` reads
    projection tables from somewhere other than the published `gold/projections/`.
    """
    resolved_vendor, resolved_slates = _resolve_vendor_paths(lake, vendor_path, slates_path)
    if not resolved_vendor.is_file():
        raise FileNotFoundError(f"vendor projection file not found: {resolved_vendor}")
    resolved_projections_dir = projections_dir or lake.gold_projections_dir
    skill_points_column = (
        "projected_before_inactives_draftkings_offense_points"
        if before_inactives
        else "projected_draftkings_offense_points"
    )
    gold_paths = (
        resolved_projections_dir / "player_game_projections.parquet",
        resolved_projections_dir / "team_game_projections.parquet",
        lake.gold_features_dir / "player_game_features.parquet",
        lake.gold_features_dir / "team_game_features.parquet",
    )
    for required in gold_paths:
        if not required.is_file():
            raise FileNotFoundError(f"required Gold table not found: {required}")

    vendor_reader = (
        f"read_csv('{sql_path(resolved_vendor)}', header=true, auto_detect=true)"
        if resolved_vendor.suffix.lower() == ".csv"
        else f"read_parquet('{sql_path(resolved_vendor)}')"
    )
    pp, tp, pf, tf = (sql_path(path) for path in gold_paths)

    connection = open_utc_duckdb()
    try:
        connection.execute("SET threads = 1")
        vendor_cols = {row[0] for row in connection.execute(f"DESCRIBE SELECT * FROM {vendor_reader}").fetchall()}
        if use_final_pre_kickoff:
            col_order = ("final_pre_kickoff_projection", "at_slate_lock_projection", "vendor_projection", "projection")
            vendor_col = next((col for col in col_order if col in vendor_cols), None)
        elif "at_slate_lock_projection" in vendor_cols:
            vendor_col = "at_slate_lock_projection"
        elif "final_pre_kickoff_projection" in vendor_cols or vendor_path is None:
            raise ValueError(
                "at_slate_lock_projection is required when use_final_pre_kickoff=False; "
                "refusing silent fallback to final_pre_kickoff_projection"
            )
        else:
            vendor_col = next((col for col in ("vendor_projection", "projection") if col in vendor_cols), None)
        if vendor_col is None:
            raise ValueError(f"could not locate a vendor projection column in {sorted(vendor_cols)}")

        if resolved_slates is not None and resolved_slates.is_file() and "slate_id" in vendor_cols:
            slate_expr = "v.slate_id"
            slate_join = f"JOIN read_parquet('{sql_path(resolved_slates)}') s USING (slate_id)"
            slate_where = "s.format = 'classic'" + (" AND coalesce(s.is_main, false)" if main_slate_only else "")
            slate_scope = "classic_main" if main_slate_only else "classic_all"
            dedup_order = f"coalesce(s.is_main, false) DESC, {slate_expr} ASC, v.{vendor_col} DESC"
        else:
            slate_expr = "CAST(v.slate_id AS VARCHAR)" if "slate_id" in vendor_cols else "'default'"
            slate_join, slate_where, slate_scope = "", "TRUE", "custom_vendor"
            dedup_order = f"{slate_expr} ASC, v.{vendor_col} DESC"

        overflow_filter = (
            " AND NOT coalesce(v.at_slate_lock_ring_overflow, false)"
            if ("at_slate_lock_ring_overflow" in vendor_cols and not use_final_pre_kickoff)
            else ""
        )
        holdout_filter = (
            f" AND (f.season < {int(holdout_start_season)} OR f.week < {int(holdout_start_week)})"
            if holdout_start_week is not None
            else ""
        )
        max_week_filter = f" AND f.week <= {int(max_eval_week)}" if max_eval_week is not None else ""
        eval_fence = f"{holdout_filter}{max_week_filter}"

        scored_cols = (
            "season, week, entity_position, "
            "lake_points - realized_points AS lake_err, vendor_points - realized_points AS vendor_err, "
            "abs(lake_points - realized_points) AS lake_abs_err, abs(vendor_points - realized_points) AS vendor_abs_err, "
            "abs(lake_points - realized_points) - abs(vendor_points - realized_points) AS abs_err_delta"
        )
        rows = connection.execute(
            f"""
            WITH vendor_rows AS (
                SELECT v.game_id, v.gsis_id, v.team, v.position,
                       CAST(v.{vendor_col} AS DOUBLE) AS vendor_points
                FROM {vendor_reader} v {slate_join}
                WHERE {slate_where} AND v.{vendor_col} IS NOT NULL{overflow_filter}
                QUALIFY row_number() OVER (
                    PARTITION BY v.game_id, coalesce(v.gsis_id, v.team), v.position
                    ORDER BY {dedup_order}
                ) = 1
            ),
            scored_skill AS MATERIALIZED (
                SELECT {scored_cols} FROM (
                    SELECT p.season, p.week, p.classic_position AS entity_position, v.vendor_points,
                           p.{skill_points_column} AS lake_points,
                           f.realized_draftkings_offense_points AS realized_points
                    FROM vendor_rows v
                    JOIN read_parquet('{pp}') p USING (game_id, gsis_id)
                    JOIN read_parquet('{pf}') f USING (game_id, gsis_id)
                    WHERE f.is_played AND v.position != 'DST' AND f.realized_draftkings_offense_points IS NOT NULL{eval_fence}
                )
            ),
            scored_dst AS MATERIALIZED (
                SELECT {scored_cols} FROM (
                    SELECT t.season, t.week, 'DST' AS entity_position, v.vendor_points,
                           t.projected_draftkings_dst_points AS lake_points,
                           f.realized_draftkings_dst_points AS realized_points
                    FROM vendor_rows v
                    JOIN read_parquet('{tp}') t USING (game_id, team)
                    JOIN read_parquet('{tf}') f USING (game_id, team)
                    WHERE f.is_played AND v.position = 'DST' AND f.realized_draftkings_dst_points IS NOT NULL{eval_fence}
                )
            ),
            scored AS NOT MATERIALIZED (
                SELECT * FROM scored_skill UNION ALL SELECT * FROM scored_dst
            ),
            segment_rows AS NOT MATERIALIZED (
                SELECT 0 AS grp, 0 AS ord1, 0 AS ord2, 'ALL' AS segment, * FROM scored
                UNION ALL
                SELECT 1, CASE entity_position WHEN 'QB' THEN 1 WHEN 'RB' THEN 2 WHEN 'WR' THEN 3 WHEN 'TE' THEN 4 ELSE 5 END,
                       0, entity_position, * FROM scored
                UNION ALL
                SELECT 2, season, week, CAST(season AS VARCHAR) || '_W' || lpad(CAST(week AS VARCHAR), 2, '0'), *
                FROM scored
            ),
            segment_summary AS MATERIALIZED (
                SELECT grp, ord1, ord2, segment,
                       count(*) AS n_rows,
                       avg(lake_abs_err) AS lake_mae,
                       avg(vendor_abs_err) AS vendor_mae,
                       avg(abs_err_delta) AS mean_delta,
                       coalesce(stddev_samp(abs_err_delta) / sqrt(count(*)), 0.0) AS iid_se,
                       sqrt(avg(lake_err * lake_err)) AS lake_rmse,
                       sqrt(avg(vendor_err * vendor_err)) AS vendor_rmse,
                       avg(lake_err) AS lake_bias,
                       avg(vendor_err) AS vendor_bias
                FROM segment_rows
                GROUP BY grp, ord1, ord2, segment
            ),
            week_clusters AS (
                SELECT grp, ord1, ord2, segment, season, week,
                       count(*) AS cluster_n,
                       sum(abs_err_delta) AS cluster_sum
                FROM segment_rows
                GROUP BY grp, ord1, ord2, segment, season, week
            ),
            clustered_se AS (
                SELECT c.grp, c.ord1, c.ord2, c.segment,
                       CASE
                           WHEN count(*) > 1 THEN sqrt(
                               greatest(
                                   0.0,
                                   (CAST(count(*) AS DOUBLE) / (count(*) - 1.0))
                                   * sum(pow(c.cluster_sum - c.cluster_n * s.mean_delta, 2))
                                   / (CAST(s.n_rows AS DOUBLE) * CAST(s.n_rows AS DOUBLE))
                               )
                           )
                           ELSE s.iid_se
                       END AS delta_se
                FROM week_clusters c
                JOIN segment_summary s USING (grp, ord1, ord2, segment)
                GROUP BY c.grp, c.ord1, c.ord2, c.segment, s.n_rows, s.iid_se
            )
            SELECT s.grp, s.ord1, s.ord2, s.segment, s.n_rows, s.lake_mae, s.vendor_mae, s.mean_delta,
                   coalesce(se.delta_se, s.iid_se, 0.0), s.lake_rmse, s.vendor_rmse, s.lake_bias, s.vendor_bias
            FROM segment_summary s
            JOIN clustered_se se USING (grp, ord1, ord2, segment)
            ORDER BY s.grp, s.ord1, s.ord2
            """
        ).fetchall()
    finally:
        connection.close()

    overall_rows = [row[3:] for row in rows if row[0] == 0]
    if not overall_rows:
        raise ValueError("zero matched played projection rows found between lake and vendor source")

    return VendorComparisonReport(
        vendor_source_name=f"{resolved_vendor.name}:{vendor_col}",
        slate_scope=slate_scope,
        overall=_row_from_sql_tuple(overall_rows[0]),
        by_position=tuple(_row_from_sql_tuple(row[3:]) for row in rows if row[0] == 1),
        by_week=tuple(_row_from_sql_tuple(row[3:]) for row in rows if row[0] == 2),
    )


def format_vendor_comparison_report(report: VendorComparisonReport) -> str:
    header = [
        f"Lake vs Vendor ({report.vendor_source_name}, scope={report.slate_scope}):",
        "segment  | rows  | lake_mae | vend_mae | delta (se)       | lake_rmse | vend_rmse | lake_bias | vend_bias",
    ]
    rows = [
        f"{row.segment:<8} | {row.matched_rows:>5} | "
        f"{row.lake_mean_absolute_error:>8.4f} | {row.vendor_mean_absolute_error:>8.4f} | "
        f"{row.mean_absolute_error_delta:>+7.4f} ({row.mean_absolute_error_delta_standard_error:.4f}) | "
        f"{row.lake_root_mean_squared_error:>9.4f} | {row.vendor_root_mean_squared_error:>9.4f} | "
        f"{row.lake_mean_bias:>+9.4f} | {row.vendor_mean_bias:>+9.4f}"
        for row in (report.overall, *report.by_position, *report.by_week)
    ]
    return "\n".join((*header, *rows))
