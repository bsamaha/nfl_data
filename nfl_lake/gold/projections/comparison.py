"""Reproducible head-to-head comparison between lake projections and archived vendor projections."""

from __future__ import annotations

import argparse
import json
import os
from collections.abc import Sequence
from dataclasses import asdict, dataclass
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
    lake: LakeStore,
    vendor_path: Path | None,
    slates_path: Path | None,
) -> tuple[Path, Path | None]:
    resolved_vendor = (
        vendor_path if vendor_path is not None else lake.root_dir / "silver" / "dfs" / "dfs_vendor_projection.parquet"
    )
    if slates_path is not None:
        resolved_slates: Path | None = slates_path
    elif vendor_path is None:
        candidate = lake.root_dir / "silver" / "dfs" / "dfs_slate.parquet"
        resolved_slates = candidate if candidate.is_file() else None
    else:
        resolved_slates = None
    return resolved_vendor, resolved_slates


def _row_from_sql_tuple(row: tuple) -> VendorComparisonRow:
    return VendorComparisonRow(
        segment=str(row[0]),
        matched_rows=int(row[1]),
        lake_mean_absolute_error=float(row[2]),
        vendor_mean_absolute_error=float(row[3]),
        mean_absolute_error_delta=float(row[4]),
        mean_absolute_error_delta_standard_error=float(row[5]),
        lake_root_mean_squared_error=float(row[6]),
        vendor_root_mean_squared_error=float(row[7]),
        lake_mean_bias=float(row[8]),
        vendor_mean_bias=float(row[9]),
    )


def compare_lake_vs_vendor_projections(
    lake: LakeStore,
    *,
    vendor_path: Path | None = None,
    slates_path: Path | None = None,
    main_slate_only: bool = True,
    use_final_pre_kickoff: bool = False,
) -> VendorComparisonReport:
    """Compare published Gold projections against archived `silver/dfs` or optional vendor projections."""
    resolved_vendor, resolved_slates = _resolve_vendor_paths(lake, vendor_path, slates_path)
    if not resolved_vendor.is_file():
        raise FileNotFoundError(f"vendor projection file not found: {resolved_vendor}")
    for required in (
        lake.gold_projections_dir / "player_game_projections.parquet",
        lake.gold_projections_dir / "team_game_projections.parquet",
        lake.gold_features_dir / "player_game_features.parquet",
        lake.gold_features_dir / "team_game_features.parquet",
    ):
        if not required.is_file():
            raise FileNotFoundError(f"required Gold table not found: {required}")

    vendor_reader = (
        f"read_csv('{sql_path(resolved_vendor)}', header=true, auto_detect=true)"
        if resolved_vendor.suffix.lower() == ".csv"
        else f"read_parquet('{sql_path(resolved_vendor)}')"
    )

    connection = open_utc_duckdb()
    try:
        vendor_cols = {row[0] for row in connection.execute(f"DESCRIBE SELECT * FROM {vendor_reader}").fetchall()}
        if use_final_pre_kickoff and "final_pre_kickoff_projection" in vendor_cols:
            vendor_col = "final_pre_kickoff_projection"
        elif "at_slate_lock_projection" in vendor_cols:
            vendor_col = "at_slate_lock_projection"
        elif "final_pre_kickoff_projection" in vendor_cols:
            vendor_col = "final_pre_kickoff_projection"
        elif "vendor_projection" in vendor_cols:
            vendor_col = "vendor_projection"
        elif "projection" in vendor_cols:
            vendor_col = "projection"
        else:
            raise ValueError(f"could not locate a vendor projection column in {sorted(vendor_cols)}")

        if resolved_slates is not None and resolved_slates.is_file() and "slate_id" in vendor_cols:
            slate_filter = "s.format = 'classic'"
            if main_slate_only:
                slate_filter += " AND coalesce(s.is_main, false)"
            vendor_cte = f"""
                SELECT v.slate_id,
                       v.game_id,
                       v.gsis_id,
                       v.team,
                       v.position,
                       CAST(v.{vendor_col} AS DOUBLE) AS vendor_points
                FROM {vendor_reader} v
                JOIN read_parquet('{sql_path(resolved_slates)}') s USING (slate_id)
                WHERE {slate_filter}
                  AND v.{vendor_col} IS NOT NULL
                QUALIFY row_number() OVER (
                    PARTITION BY v.slate_id, v.game_id, coalesce(v.gsis_id, v.team), v.position
                    ORDER BY v.{vendor_col} DESC
                ) = 1
            """
            slate_scope = "classic_main" if main_slate_only else "classic_all"
        else:
            slate_col = "CAST(slate_id AS VARCHAR)" if "slate_id" in vendor_cols else "'default'"
            vendor_cte = f"""
                SELECT {slate_col} AS slate_id,
                       game_id,
                       gsis_id,
                       team,
                       position,
                       CAST({vendor_col} AS DOUBLE) AS vendor_points
                FROM {vendor_reader}
                WHERE {vendor_col} IS NOT NULL
                QUALIFY row_number() OVER (
                    PARTITION BY {slate_col}, game_id, coalesce(gsis_id, team), position
                    ORDER BY {vendor_col} DESC
                ) = 1
            """
            slate_scope = "custom_vendor"

        pp = sql_path(lake.gold_projections_dir / "player_game_projections.parquet")
        tp = sql_path(lake.gold_projections_dir / "team_game_projections.parquet")
        pf = sql_path(lake.gold_features_dir / "player_game_features.parquet")
        tf = sql_path(lake.gold_features_dir / "team_game_features.parquet")

        matched_cte = f"""
            WITH vendor_rows AS ({vendor_cte}),
            matched AS (
                SELECT p.season,
                       p.week,
                       p.classic_position AS entity_position,
                       v.vendor_points,
                       p.projected_draftkings_offense_points AS lake_points,
                       f.realized_draftkings_offense_points AS realized_points
                FROM vendor_rows v
                JOIN read_parquet('{pp}') p USING (game_id, gsis_id)
                JOIN read_parquet('{pf}') f USING (game_id, gsis_id)
                WHERE f.is_played
                  AND v.position != 'DST'
                  AND f.realized_draftkings_offense_points IS NOT NULL
                UNION ALL
                SELECT t.season,
                       t.week,
                       'DST' AS entity_position,
                       v.vendor_points,
                       t.projected_draftkings_dst_points AS lake_points,
                       f.realized_draftkings_dst_points AS realized_points
                FROM vendor_rows v
                JOIN read_parquet('{tp}') t USING (game_id, team)
                JOIN read_parquet('{tf}') f USING (game_id, team)
                WHERE f.is_played
                  AND v.position = 'DST'
                  AND f.realized_draftkings_dst_points IS NOT NULL
            ),
            scored AS (
                SELECT season,
                       week,
                       entity_position,
                       lake_points - realized_points AS lake_err,
                       vendor_points - realized_points AS vendor_err,
                       abs(lake_points - realized_points) AS lake_abs_err,
                       abs(vendor_points - realized_points) AS vendor_abs_err,
                       abs(lake_points - realized_points) - abs(vendor_points - realized_points) AS abs_err_delta
                FROM matched
            )
        """

        agg_cols = """
            count(*) AS matched_rows,
            avg(lake_abs_err) AS lake_mae,
            avg(vendor_abs_err) AS vendor_mae,
            avg(abs_err_delta) AS mae_delta,
            coalesce(stddev_samp(abs_err_delta) / sqrt(count(*)), 0.0) AS mae_delta_se,
            sqrt(avg(lake_err * lake_err)) AS lake_rmse,
            sqrt(avg(vendor_err * vendor_err)) AS vendor_rmse,
            avg(lake_err) AS lake_bias,
            avg(vendor_err) AS vendor_bias
        """

        overall_rows = connection.execute(
            f"{matched_cte} SELECT 'ALL' AS segment, {agg_cols} FROM scored HAVING count(*) > 0"
        ).fetchall()
        if not overall_rows:
            raise ValueError("zero matched played projection rows found between lake and vendor source")

        pos_rows = connection.execute(
            f"""
            {matched_cte}
            SELECT entity_position AS segment, {agg_cols}
            FROM scored
            GROUP BY entity_position
            ORDER BY CASE entity_position WHEN 'QB' THEN 1 WHEN 'RB' THEN 2 WHEN 'WR' THEN 3 WHEN 'TE' THEN 4 ELSE 5 END
            """
        ).fetchall()

        week_rows = connection.execute(
            f"""
            {matched_cte}
            SELECT CAST(season AS VARCHAR) || '_W' || lpad(CAST(week AS VARCHAR), 2, '0') AS segment, {agg_cols}
            FROM scored
            GROUP BY season, week
            ORDER BY season, week
            """
        ).fetchall()
    finally:
        connection.close()

    return VendorComparisonReport(
        vendor_source_name=f"{resolved_vendor.name}:{vendor_col}",
        slate_scope=slate_scope,
        overall=_row_from_sql_tuple(overall_rows[0]),
        by_position=tuple(_row_from_sql_tuple(row) for row in pos_rows),
        by_week=tuple(_row_from_sql_tuple(row) for row in week_rows),
    )


def format_vendor_comparison_report(report: VendorComparisonReport) -> str:
    lines = [
        f"Lake vs Vendor ({report.vendor_source_name}, scope={report.slate_scope}):",
        "segment  | rows  | lake_mae | vend_mae | delta (se)       | lake_rmse | vend_rmse | lake_bias | vend_bias",
    ]
    for section in ((report.overall,), report.by_position, report.by_week):
        for row in section:
            lines.append(
                f"{row.segment:<8} | {row.matched_rows:>5} | "
                f"{row.lake_mean_absolute_error:>8.4f} | {row.vendor_mean_absolute_error:>8.4f} | "
                f"{row.mean_absolute_error_delta:>+7.4f} ({row.mean_absolute_error_delta_standard_error:.4f}) | "
                f"{row.lake_root_mean_squared_error:>9.4f} | {row.vendor_root_mean_squared_error:>9.4f} | "
                f"{row.lake_mean_bias:>+9.4f} | {row.vendor_mean_bias:>+9.4f}"
            )
    return "\n".join(lines)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Compare Gold lake projections head-to-head against vendor projections."
    )
    parser.add_argument("--root", type=Path, default=None, help="Lake root path (default: NFL_LAKE_ROOT or data).")
    parser.add_argument("--vendor-path", type=Path, default=None, help="Optional vendor parquet/CSV projection path.")
    parser.add_argument("--slates-path", type=Path, default=None, help="Optional slates parquet path.")
    parser.add_argument("--all-slates", action="store_true", help="Include non-main Classic slates in comparison.")
    parser.add_argument(
        "--final-pre-kickoff",
        action="store_true",
        help="Compare against final_pre_kickoff_projection instead of at_slate_lock_projection.",
    )
    parser.add_argument("--json", action="store_true", help="Emit JSON instead of formatted table text.")
    args = parser.parse_args(argv)
    lake = LakeStore(args.root if args.root is not None else (os.getenv("NFL_LAKE_ROOT") or "data"))
    report = compare_lake_vs_vendor_projections(
        lake,
        vendor_path=args.vendor_path,
        slates_path=args.slates_path,
        main_slate_only=not args.all_slates,
        use_final_pre_kickoff=args.final_pre_kickoff,
    )
    if args.json:
        print(json.dumps(asdict(report), indent=2))
    else:
        print(format_vendor_comparison_report(report))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
