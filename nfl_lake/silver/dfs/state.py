"""State manifest, code fingerprint, locking paths, and atomic publish lifecycle for `silver/dfs`."""

from __future__ import annotations

import hashlib
import shutil
import uuid
from dataclasses import dataclass
from pathlib import Path

from pydantic import BaseModel, ConfigDict

from nfl_lake.platform.changes import TableChange
from nfl_lake.platform.store import (
    CoreTableRecord,
    LakeStore,
    QualityReport,
    compute_file_sha256,
    list_changed_files,
    replace_with_retry,
    write_json_atomic,
)
from nfl_lake.silver.nfl.checks import CheckReport

_PACKAGE_DIR = Path(__file__).resolve().parent.parent.parent
_SHARED_PLATFORM_MODULES = ("sql.py", "store.py", "changes.py")

SILVER_DFS_LOCK_RESOURCE = "silver_dfs"
DFS_STATE_FILENAME = "dfs_silver_state.json"
DFS_QUALITY_FILENAME = "dfs_quality_report.json"

SILVER_DFS_TABLE_NAMES: tuple[str, ...] = (
    "dfs_slate",
    "dfs_salary",
    "dfs_realized_points",
    "dfs_contest",
    "dfs_contest_payout",
    "dfs_actual_ownership",
    "dfs_vendor_projection",
    "dfs_contest_projected_ownership_recomputed",
    "dfs_pregame_roster",
    "dfs_props_consensus",
    "dfs_game_line",
    "dfs_weather",
    "dfs_contest_rake_summary_2026",
)

SILVER_DFS_TABLE_KEYS: dict[str, tuple[str, ...]] = {
    "dfs_slate": ("slate_id",),
    "dfs_salary": ("slate_id", "slate_player_id"),
    "dfs_realized_points": ("slate_id", "slate_player_id"),
    "dfs_contest": ("contest_id",),
    "dfs_contest_payout": ("contest_id", "min_position", "max_position", "payout_kind"),
    "dfs_actual_ownership": ("contest_id", "slate_player_id", "slot"),
    "dfs_vendor_projection": ("slate_id", "slate_player_id"),
    "dfs_contest_projected_ownership_recomputed": ("slate_id", "group_or_contest_key", "stat_api_player_id"),
    "dfs_pregame_roster": ("slate_id", "game_id", "stat_api_player_id"),
    "dfs_props_consensus": ("season", "game_id", "prop_id"),
    "dfs_game_line": ("season", "game_id", "line_id"),
    "dfs_weather": ("game_id", "weather_id"),
    "dfs_contest_rake_summary_2026": (
        "format",
        "room_label",
        "fee_bucket",
        "seat_bucket",
        "slate_type",
        "start_window",
    ),
}

_SILVER_NFL_INPUT_TABLES = ("game.parquet", "player.parquet")


class DfsSilverBuildFailed(RuntimeError):
    """Raised when `silver build dfs` fails publish-time checks or input reads."""


class DfsSilverState(BaseModel):
    """Published `manifest/dfs_silver_state.json` record for the `silver/dfs` layer."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    run_id: str
    built_at: str
    bronze_stat_api_inputs: dict[str, str]
    silver_nfl_inputs: dict[str, str]
    tables: dict[str, CoreTableRecord]
    code_sha256: str = ""


@dataclass(frozen=True)
class DfsSilverBuildSummary:
    """Result summary returned by `build_silver_dfs_tables`."""

    run_id: str
    published: bool
    dry_run: bool
    table_rows: dict[str, int]
    check_report: CheckReport
    table_changes: dict[str, TableChange]
    recovery_note: str | None = None


def SILVER_DFS_CODE_PATHS(package_dir: Path = _PACKAGE_DIR) -> tuple[Path, ...]:
    """Ordered paths hashed for `silver/dfs` builds: DFS modules and shared platform modules."""
    repo_root = package_dir.parent
    candidates = [
        *(package_dir / "silver" / "dfs").glob("*.py"),
        *(package_dir / "platform" / name for name in _SHARED_PLATFORM_MODULES),
    ]
    return tuple(sorted(set(candidates), key=lambda path: path.relative_to(repo_root).as_posix()))


def hash_silver_dfs_code(package_dir: Path = _PACKAGE_DIR) -> str:
    """SHA-256 over the modules executed by `silver build dfs`."""
    repo_root = package_dir.parent
    digest = hashlib.sha256()
    for file_path in SILVER_DFS_CODE_PATHS(package_dir):
        rel_posix = file_path.relative_to(repo_root).as_posix()
        digest.update(rel_posix.encode() + b"\0" + file_path.read_bytes().replace(b"\r\n", b"\n") + b"\0")
    return digest.hexdigest()


def silver_dfs_dir(lake: LakeStore) -> Path:
    return lake.silver_dir / "dfs"


def silver_dfs_backup_dir(lake: LakeStore) -> Path:
    return lake.root_dir / "_silver_dfs_backup"


def bronze_stat_api_dir(lake: LakeStore) -> Path:
    return lake.bronze_dir / "stat_api"


def load_dfs_silver_state(lake: LakeStore) -> DfsSilverState | None:
    """Load `manifest/dfs_silver_state.json`, or return None when absent."""
    manifest_path = lake.manifest_dir / DFS_STATE_FILENAME
    if not manifest_path.exists():
        return None
    try:
        return DfsSilverState.model_validate_json(manifest_path.read_text(encoding="utf-8"))
    except ValueError as error:
        raise ValueError(
            f"{manifest_path} is not a record written by silver build dfs; run silver build dfs to replace it"
        ) from error


def save_dfs_silver_state(lake: LakeStore, state: DfsSilverState) -> None:
    if lake.read_only:
        raise PermissionError(f"{lake.root_dir} is a read-only snapshot store")
    write_json_atomic(lake.manifest_dir / DFS_STATE_FILENAME, state.model_dump())


def load_dfs_quality_report(lake: LakeStore) -> QualityReport | None:
    """Load `manifest/dfs_quality_report.json`, or return None when absent."""
    manifest_path = lake.manifest_dir / DFS_QUALITY_FILENAME
    if not manifest_path.exists():
        return None
    try:
        return QualityReport.model_validate_json(manifest_path.read_text(encoding="utf-8"))
    except ValueError as error:
        raise ValueError(
            f"{manifest_path} is not a quality report written by silver build dfs; run silver build dfs to replace it"
        ) from error


def save_dfs_quality_report(lake: LakeStore, quality_report: QualityReport) -> None:
    if lake.read_only:
        raise PermissionError(f"{lake.root_dir} is a read-only snapshot store")
    write_json_atomic(lake.manifest_dir / DFS_QUALITY_FILENAME, quality_report.model_dump())


def collect_bronze_stat_api_inputs(lake: LakeStore) -> dict[str, str]:
    """Return `{lake_relative_posix: sha256}` for all files under `bronze/stat_api`."""
    stat_dir = bronze_stat_api_dir(lake)
    if not stat_dir.is_dir():
        return {}
    return {
        lake.relative_posix_path(path): compute_file_sha256(path)
        for path in sorted(stat_dir.rglob("*"))
        if path.is_file()
    }


def collect_silver_nfl_inputs(lake: LakeStore) -> dict[str, str]:
    """Return `{lake_relative_posix: sha256}` for `silver/nfl` input tables read by `silver/dfs`."""
    return {
        lake.relative_posix_path(path): compute_file_sha256(path)
        for name in _SILVER_NFL_INPUT_TABLES
        if (path := lake.silver_nfl_dir / name).is_file()
    }


def _holds_recorded_tables(folder: Path, lake: LakeStore, tables: dict[str, CoreTableRecord]) -> bool:
    for name in SILVER_DFS_TABLE_NAMES:
        record = tables.get(name)
        if record is None or not record.files:
            return False
        for rel_path in record.files:
            expected_name = Path(rel_path).name
            if not (folder / expected_name).is_file():
                return False
    return True


def recover_interrupted_silver_dfs_publish(lake: LakeStore) -> str | None:
    """Restore `silver/dfs/` from `_silver_dfs_backup/` if a previous publish died mid-swap."""
    output_dir = silver_dfs_dir(lake)
    backup_dir = silver_dfs_backup_dir(lake)
    if not backup_dir.exists():
        return None
    try:
        state = load_dfs_silver_state(lake)
    except ValueError:
        state = None

    if output_dir.exists():
        if state is not None and (
            _holds_recorded_tables(output_dir, lake, state.tables)
            or not _holds_recorded_tables(backup_dir, lake, state.tables)
        ):
            shutil.rmtree(backup_dir, ignore_errors=True)
            return "removed leftover _silver_dfs_backup/ from an interrupted silver/dfs publish"
        if state is None:
            shutil.rmtree(backup_dir, ignore_errors=True)
            return "removed leftover _silver_dfs_backup/ from an interrupted silver/dfs publish"
        unrecorded_dir = lake.staging_dir / f"unrecorded_silver_dfs_{uuid.uuid4().hex[:8]}"
        shutil.rmtree(unrecorded_dir, ignore_errors=True)
        unrecorded_dir.parent.mkdir(parents=True, exist_ok=True)
        replace_with_retry(output_dir, unrecorded_dir)
        try:
            replace_with_retry(backup_dir, output_dir)
        finally:
            shutil.rmtree(unrecorded_dir, ignore_errors=True)
    else:
        output_dir.parent.mkdir(parents=True, exist_ok=True)
        replace_with_retry(backup_dir, output_dir)
    return "restored silver/dfs/ from _silver_dfs_backup/ after interrupted silver/dfs publish"


def silver_dfs_was_built_by_this_code(state: DfsSilverState) -> bool:
    """True when `dfs_silver_state.json` matches the current `silver/dfs` code hash."""
    return state.code_sha256 == hash_silver_dfs_code()


def find_silver_dfs_damage(lake: LakeStore, *, after_recovery: bool = False) -> str | None:
    """Return a concise description if published `silver/dfs/` is incomplete or damaged."""
    backup_dir = silver_dfs_backup_dir(lake)
    if not after_recovery and backup_dir.exists():
        return f"{backup_dir.name}/ left by an interrupted publish"
    output_dir = silver_dfs_dir(lake)
    state = load_dfs_silver_state(lake)
    if state is None:
        if output_dir.exists() and any(output_dir.glob("*.parquet")):
            return f"silver/dfs/ has parquet files without manifest/{DFS_STATE_FILENAME}"
        return None
    for name in SILVER_DFS_TABLE_NAMES:
        if name not in state.tables:
            return f"manifest/{DFS_STATE_FILENAME} is missing {name}"
        if not (output_dir / f"{name}.parquet").is_file():
            return f"silver/dfs/{name}.parquet is missing"
    return None


def silver_dfs_needs_rebuild(lake: LakeStore, *, after_recovery: bool = False) -> str | None:
    """Return a rebuild reason when Bronze/Silver inputs, code hash, or published files differ from state."""
    if (damage := find_silver_dfs_damage(lake, after_recovery=after_recovery)) is not None:
        return damage
    if (state := load_dfs_silver_state(lake)) is None:
        if not collect_bronze_stat_api_inputs(lake):
            return None
        return "silver/dfs/ has not been built yet"
    if state.code_sha256 != hash_silver_dfs_code():
        return "silver/dfs code changed"
    if changed := list_changed_files(collect_bronze_stat_api_inputs(lake), state.bronze_stat_api_inputs):
        return f"{len(changed)} bronze/stat_api file(s) changed"
    if changed := list_changed_files(collect_silver_nfl_inputs(lake), state.silver_nfl_inputs):
        return f"{len(changed)} silver/nfl file(s) changed"
    return None
