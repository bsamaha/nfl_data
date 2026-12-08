CREATE OR REPLACE MACRO dk_offense_points(
    passing_yards,
    passing_tds,
    passing_interceptions,
    rushing_yards,
    rushing_tds,
    receiving_yards,
    receiving_tds,
    receptions,
    fumbles_lost,
    two_point_conversions,
    return_tds,
    offensive_fumble_recovery_tds
) AS (
    CAST(0.04 AS DOUBLE) * CAST(coalesce(passing_yards, 0) AS DOUBLE)
    + CAST(4.0 AS DOUBLE) * CAST(coalesce(passing_tds, 0) AS DOUBLE)
    + CAST(-1.0 AS DOUBLE) * CAST(coalesce(passing_interceptions, 0) AS DOUBLE)
    + CAST(0.1 AS DOUBLE) * CAST(coalesce(rushing_yards, 0) AS DOUBLE)
    + CAST(6.0 AS DOUBLE) * CAST(coalesce(rushing_tds, 0) AS DOUBLE)
    + CAST(0.1 AS DOUBLE) * CAST(coalesce(receiving_yards, 0) AS DOUBLE)
    + CAST(6.0 AS DOUBLE) * CAST(coalesce(receiving_tds, 0) AS DOUBLE)
    + CAST(1.0 AS DOUBLE) * CAST(coalesce(receptions, 0) AS DOUBLE)
    + CAST(-1.0 AS DOUBLE) * CAST(coalesce(fumbles_lost, 0) AS DOUBLE)
    + CAST(2.0 AS DOUBLE) * CAST(coalesce(two_point_conversions, 0) AS DOUBLE)
    + CAST(6.0 AS DOUBLE) * CAST(coalesce(return_tds, 0) AS DOUBLE)
    + CAST(6.0 AS DOUBLE) * CAST(coalesce(offensive_fumble_recovery_tds, 0) AS DOUBLE)
    + (
        CASE WHEN CAST(coalesce(passing_yards, 0) AS DOUBLE) >= 300
        THEN CAST(3.0 AS DOUBLE) ELSE CAST(0.0 AS DOUBLE) END
    )
    + (
        CASE WHEN CAST(coalesce(rushing_yards, 0) AS DOUBLE) >= 100
        THEN CAST(3.0 AS DOUBLE) ELSE CAST(0.0 AS DOUBLE) END
    )
    + (
        CASE WHEN CAST(coalesce(receiving_yards, 0) AS DOUBLE) >= 100
        THEN CAST(3.0 AS DOUBLE) ELSE CAST(0.0 AS DOUBLE) END
    )
);

CREATE OR REPLACE MACRO dk_dst_touchdowns(
    defensive_tds,
    kick_punt_return_tds
) AS (
    CAST(coalesce(defensive_tds, 0) AS DOUBLE)
    + CAST(coalesce(kick_punt_return_tds, 0) AS DOUBLE)
);

CREATE OR REPLACE MACRO dk_dst_points(
    points_allowed,
    sacks,
    interceptions,
    fumble_recoveries,
    safeties,
    defensive_tds,
    blocked_kicks,
    kick_punt_return_tds,
    two_point_returns
) AS (
    CAST(1.0 AS DOUBLE) * CAST(coalesce(sacks, 0) AS DOUBLE)
    + CAST(2.0 AS DOUBLE) * CAST(coalesce(interceptions, 0) AS DOUBLE)
    + CAST(2.0 AS DOUBLE) * CAST(coalesce(fumble_recoveries, 0) AS DOUBLE)
    + CAST(2.0 AS DOUBLE) * CAST(coalesce(safeties, 0) AS DOUBLE)
    + CAST(6.0 AS DOUBLE) * CAST(coalesce(defensive_tds, 0) AS DOUBLE)
    + CAST(2.0 AS DOUBLE) * CAST(coalesce(blocked_kicks, 0) AS DOUBLE)
    + CAST(6.0 AS DOUBLE) * CAST(coalesce(kick_punt_return_tds, 0) AS DOUBLE)
    + CAST(2.0 AS DOUBLE) * CAST(coalesce(two_point_returns, 0) AS DOUBLE)
    + (
        CASE
            WHEN points_allowed IS NULL
                OR NOT isfinite(CAST(points_allowed AS DOUBLE))
                OR points_allowed < 0
            THEN CAST(NULL AS DOUBLE)
            WHEN points_allowed = 0 THEN CAST(10.0 AS DOUBLE)
            WHEN points_allowed BETWEEN 1 AND 6 THEN CAST(7.0 AS DOUBLE)
            WHEN points_allowed BETWEEN 7 AND 13 THEN CAST(4.0 AS DOUBLE)
            WHEN points_allowed BETWEEN 14 AND 20 THEN CAST(1.0 AS DOUBLE)
            WHEN points_allowed BETWEEN 21 AND 27 THEN CAST(0.0 AS DOUBLE)
            WHEN points_allowed BETWEEN 28 AND 34 THEN CAST(-1.0 AS DOUBLE)
            WHEN points_allowed >= 35 THEN CAST(-4.0 AS DOUBLE)
            ELSE CAST(NULL AS DOUBLE)
        END
    )
);

CREATE OR REPLACE MACRO dk_offense_points_row(pg) AS dk_offense_points(
    pg.passing_yards,
    pg.passing_tds,
    pg.passing_interceptions,
    pg.rushing_yards,
    pg.rushing_tds,
    pg.receiving_yards,
    pg.receiving_tds,
    pg.receptions,
    pg.fumbles_lost_total,
    (
        CAST(coalesce(pg.passing_2pt_conversions, 0) AS DOUBLE)
        + CAST(coalesce(pg.rushing_2pt_conversions, 0) AS DOUBLE)
        + CAST(coalesce(pg.receiving_2pt_conversions, 0) AS DOUBLE)
    ),
    pg.special_teams_tds,
    pg.offensive_fumble_recovery_tds
);

CREATE OR REPLACE MACRO dk_dst_touchdowns_row(tg) AS dk_dst_touchdowns(
    (
        CAST(coalesce(tg.def_tds, 0) AS DOUBLE)
        + (
            CAST(coalesce(tg.fumble_recovery_tds, 0) AS DOUBLE)
            - CAST(coalesce(tg.offensive_fumble_recovery_tds, 0) AS DOUBLE)
        )
    ),
    tg.special_teams_tds
);

CREATE OR REPLACE MACRO dk_dst_points_row(tg) AS dk_dst_points(
    tg.points_allowed_excluding_offense,
    tg.team_def_sacks,
    tg.def_interceptions,
    tg.fumble_recovery_opp,
    tg.def_safeties,
    (
        CAST(coalesce(tg.def_tds, 0) AS DOUBLE)
        + (
            CAST(coalesce(tg.fumble_recovery_tds, 0) AS DOUBLE)
            - CAST(coalesce(tg.offensive_fumble_recovery_tds, 0) AS DOUBLE)
        )
    ),
    (
        CAST(coalesce(tg.def_punt_blocks, 0) AS DOUBLE)
        + CAST(coalesce(tg.def_pat_blocks, 0) AS DOUBLE)
        + CAST(coalesce(tg.def_fg_blocks, 0) AS DOUBLE)
    ),
    tg.special_teams_tds,
    tg.def_2pt_made
);
