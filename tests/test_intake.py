"""Offline tests for public ground-truth intake and Silver NFL availability wiring."""

from __future__ import annotations

import io
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Self

import polars as pl
import pytest
from conftest import populate_valid_clean_lake

from nfl_lake.bronze.intake import (
    GAMEDAY_INACTIVES_SCHEMA,
    INJURY_TRAJECTORY_SCHEMA,
    IntakeError,
    capture_gameday_inactives,
    capture_injury_trajectory,
    capture_nws_weather,
)
from nfl_lake.platform.store import LakeStore
from nfl_lake.silver.nfl.core import build_silver_nfl_tables


class _BytesResponse:
    def __init__(self, payload: bytes) -> None:
        self.payload = payload

    def read(self) -> bytes:
        return self.payload

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_args: object) -> None:
        return None


def _parquet_bytes(frame: pl.DataFrame) -> bytes:
    buf = io.BytesIO()
    frame.write_parquet(buf)
    return buf.getvalue()


def _make_opener(routes: dict[str, bytes], recorded_requests: list[tuple[str, dict[str, str]]] | None = None):
    def open_url(request, timeout: float = 30.0):
        del timeout
        url = request.full_url if hasattr(request, "full_url") else str(request)
        headers = dict(request.header_items()) if hasattr(request, "header_items") else {}
        if recorded_requests is not None:
            recorded_requests.append((url, headers))
        if url not in routes:
            raise OSError(f"unexpected URL {url}")
        return _BytesResponse(routes[url])

    return open_url


def test_capture_injury_trajectory_writes_immutable_snapshots(lake: LakeStore) -> None:
    injuries_df = pl.DataFrame(
        {
            "season": pl.Series([2026, 2026], dtype=pl.Int32),
            "week": pl.Series([15, 14], dtype=pl.Int32),
            "game_type": ["REG", "REG"],
            "team": ["OAK", "KC"],
            "gsis_id": ["00-0039001", "00-0039002"],
            "report_status": ["Questionable", "Out"],
            "practice_status": ["Limited Participation in Practice", "Did Not Participate In Practice"],
            "report_primary_injury": ["Knee", "Ankle"],
            "report_secondary_injury": [None, "Toe"],
            "practice_primary_injury": ["Knee", "Ankle"],
            "practice_secondary_injury": ["--", None],
        }
    )
    rosters_df = pl.DataFrame(
        {
            "season": pl.Series([2026, 2026], dtype=pl.Int32),
            "week": pl.Series([15, 15], dtype=pl.Int32),
            "game_type": ["REG", "REG"],
            "team": ["LV", "KC"],
            "gsis_id": ["00-0039001", "00-0039003"],
            "status": ["RES", "ACT"],
            "status_description_abbr": ["R48", "A01"],
        }
    )
    opener = _make_opener(
        {
            "https://github.com/nflverse/nflverse-data/releases/download/injuries/injuries_2026.parquet": _parquet_bytes(
                injuries_df
            ),
            "https://github.com/nflverse/nflverse-data/releases/download/weekly_rosters/roster_weekly_2026.parquet": _parquet_bytes(
                rosters_df
            ),
        }
    )

    t_wed = datetime(2026, 12, 16, 21, 0, tzinfo=UTC)
    t_thu = datetime(2026, 12, 17, 21, 0, tzinfo=UTC)

    wed_summary = capture_injury_trajectory(lake, season=2026, week=15, open_url=opener, utc_clock=lambda: t_wed)
    thu_summary = capture_injury_trajectory(lake, season=2026, week=15, open_url=opener, utc_clock=lambda: t_thu)

    assert wed_summary.output_path != thu_summary.output_path
    assert wed_summary.output_path.is_file() and thu_summary.output_path.is_file()
    assert (
        wed_summary.output_path.parent == lake.bronze_dir / "intake" / "injury_trajectory" / "season=2026" / "week=15"
    )
    assert wed_summary.output_path.name == "snapshot_20261216T210000Z.parquet"
    assert thu_summary.output_path.name == "snapshot_20261217T210000Z.parquet"

    written = pl.read_parquet(wed_summary.output_path).sort("gsis_id")
    assert dict(written.schema) == INJURY_TRAJECTORY_SCHEMA
    assert written.height == 2
    lv_row = written.filter(pl.col("gsis_id") == "00-0039001").row(0, named=True)
    assert lv_row["team"] == "LV"
    assert lv_row["report_status"] == "Questionable"
    assert lv_row["practice_status"] == "Limited Participation in Practice"
    assert lv_row["report_primary_injury"] == "Knee"
    assert lv_row["practice_secondary_injury"] is None
    assert lv_row["roster_status"] == "RES"
    assert lv_row["status_description_abbr"] == "R48"
    assert lv_row["captured_at_utc"] == t_wed


@pytest.mark.slow
def test_capture_gameday_inactives_resolves_gsis_and_populates_silver_availability(lake: LakeStore) -> None:
    populate_valid_clean_lake(lake, cast_int32=True, include_player_status=True)
    schedules_path = lake.clean_dir / "schedules" / "games.parquet"
    schedules = pl.read_parquet(schedules_path).with_columns(
        pl.when(pl.col("game_id") == "2025_01_KC_OAK").then(pl.lit("401772001")).otherwise(pl.col("espn")).alias("espn")
    )
    schedules.write_parquet(schedules_path)

    espn_summary = {
        "publishedAt": "2025-09-07T15:30:00Z",
        "rosters": [
            {
                "homeAway": "home",
                "team": {"abbreviation": "LV"},
                "roster": [
                    {
                        "athlete": {"id": "1001", "displayName": "LV QB"},
                        "active": True,
                    },
                    {
                        "athlete": {"id": "999999", "displayName": "LV WR"},
                        "active": False,
                    },
                ],
            },
            {
                "homeAway": "away",
                "team": {"abbreviation": "KC"},
                "roster": [
                    {
                        "athlete": {"id": "2001", "displayName": "KC QB"},
                        "status": {"abbreviation": "INA", "name": "Inactive"},
                    },
                    {
                        "athlete": {"id": "777777", "displayName": "Unknown Practice Guy"},
                        "active": False,
                    },
                ],
            },
        ],
    }
    opener = _make_opener(
        {
            "https://site.api.espn.com/apis/site/v2/sports/football/nfl/summary?event=401772001": json.dumps(
                espn_summary
            ).encode("utf-8"),
        }
    )

    t_snap = datetime(2025, 9, 7, 15, 32, tzinfo=UTC)
    summary = capture_gameday_inactives(
        lake,
        season=2025,
        week=1,
        include_played=True,
        open_url=opener,
        utc_clock=lambda: t_snap,
    )

    assert summary.game_count == 1
    assert summary.row_count == 4
    assert summary.resolved_count == 3
    assert summary.unresolved_count == 1
    assert summary.output_path == (
        lake.bronze_dir
        / "intake"
        / "gameday_inactives"
        / "season=2025"
        / "week=01"
        / "inactives_20250907T153200Z.parquet"
    )

    inactives_df = pl.read_parquet(summary.output_path)
    assert dict(inactives_df.schema) == GAMEDAY_INACTIVES_SCHEMA
    by_name = {r["player_name"]: r for r in inactives_df.iter_rows(named=True)}
    assert by_name["LV QB"]["gsis_id"] == "00-LVQB" and by_name["LV QB"]["game_status"] == "ACTIVE"
    assert by_name["LV WR"]["gsis_id"] == "00-LVWR" and by_name["LV WR"]["game_status"] == "INACTIVE"
    assert by_name["KC QB"]["gsis_id"] == "00-KCQB" and by_name["KC QB"]["game_status"] == "INACTIVE"
    assert by_name["Unknown Practice Guy"]["gsis_id"] is None

    core_build = build_silver_nfl_tables(lake)
    assert core_build.check_report.passed

    pwa = pl.read_parquet(lake.silver_nfl_dir / "player_week_availability.parquet")
    kc_qb = pwa.filter((pl.col("season") == 2025) & (pl.col("week") == 1) & (pl.col("gsis_id") == "00-KCQB"))
    lv_qb = pwa.filter((pl.col("season") == 2025) & (pl.col("week") == 1) & (pl.col("gsis_id") == "00-LVQB"))
    assert kc_qb.height == 1
    assert kc_qb["gameday_status"].item() == "INACTIVE"
    assert kc_qb["gameday_status_published_utc"].item() == datetime(2025, 9, 7, 15, 30, tzinfo=UTC)
    assert lv_qb.height == 1
    assert lv_qb["gameday_status"].item() == "ACTIVE"


def test_capture_nws_weather_fetches_outdoor_stadiums_with_user_agent(lake: LakeStore) -> None:
    schedules_dir = lake.clean_dir / "schedules"
    schedules_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {
            "game_id": ["2026_15_KC_BUF", "2026_15_MIA_MIN"],
            "season": pl.Series([2026, 2026], dtype=pl.Int32),
            "week": pl.Series([15, 15], dtype=pl.Int32),
            "game_type": ["REG", "REG"],
            "gameday": ["2026-12-20", "2026-12-20"],
            "gametime": ["13:00", "13:00"],
            "home_team": ["BUF", "MIN"],
            "away_team": ["KC", "MIA"],
            "home_score": pl.Series([None, None], dtype=pl.Int64),
            "location": ["Home", "Home"],
            "roof": ["outdoors", "dome"],
        }
    ).write_parquet(schedules_dir / "games.parquet")

    buf_points = json.dumps(
        {"properties": {"forecastHourly": "https://api.weather.gov/gridpoints/BUF/37,48/forecast/hourly"}}
    ).encode("utf-8")
    buf_hourly = json.dumps(
        {
            "properties": {
                "periods": [
                    {
                        "startTime": "2026-12-20T13:00:00-05:00",
                        "temperature": 28,
                        "windSpeed": "18 mph",
                        "windDirection": "W",
                        "probabilityOfPrecipitation": {"value": 30},
                    }
                ]
            }
        }
    ).encode("utf-8")

    requests_seen: list[tuple[str, dict[str, str]]] = []
    opener = _make_opener(
        {
            "https://api.weather.gov/points/42.7738,-78.7870": buf_points,
            "https://api.weather.gov/gridpoints/BUF/37,48/forecast/hourly": buf_hourly,
        },
        recorded_requests=requests_seen,
    )

    t_weather = datetime(2026, 12, 20, 16, 45, tzinfo=UTC)
    summary = capture_nws_weather(lake, open_url=opener, utc_clock=lambda: t_weather)

    assert summary.season == 2026
    assert summary.week == 15
    assert summary.teams == ("BUF",)
    assert summary.skipped_teams == ("MIN",)
    assert len(summary.written_files) == 1
    out_file: Path = summary.written_files[0]
    assert out_file == lake.bronze_dir / "weather" / "season=2026" / "week=15" / "BUF_20261220T164500Z.json"

    saved = json.loads(out_file.read_text(encoding="utf-8"))
    assert saved["captured_at_utc"] == "2026-12-20T16:45:00Z"
    assert saved["team"] == "BUF"
    assert saved["properties"]["periods"][0]["temperature"] == 28

    assert len(requests_seen) == 2
    for _url, headers in requests_seen:
        user_agent = next((v for k, v in headers.items() if k.lower() == "user-agent"), "")
        assert "nfl-lake-intake" in user_agent

    with pytest.raises(IntakeError):
        capture_nws_weather(lake, season=2026, week=15, teams=["BAD"], open_url=opener, utc_clock=lambda: t_weather)
