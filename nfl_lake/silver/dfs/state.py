"""State manifest, code fingerprint, locking paths, and atomic publish lifecycle for `silver/dfs`."""

from __future__ import annotations

import hashlib
import shutil
import uuid
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

from pydantic import BaseModel, ConfigDict

from nfl_lake.platform import store
from nfl_lake.platform.changes import TableChange
from nfl_lake.silver.nfl.checks import CheckReport

_PACKAGE_DIR = Path(__file__).resolve().parent.parent.parent
_SHARED_PLATFORM_MODULES = ("sql.py", "store.py", "changes.py")
_SILVER_NFL_INPUT_TABLES = ("game.parquet", "player.parquet")
SILVER_DFS_LOCK_RESOURCE = "silver_dfs"
DFS_STATE_FILENAME = "dfs_silver_state.json"
DFS_QUALITY_FILENAME = "dfs_quality_report.json"

_KEY_SPEC = (
    "dfs_slate:slate_id dfs_salary:slate_id,slate_player_id dfs_realized_points:slate_id,slate_player_id "
    "dfs_contest:contest_id dfs_contest_payout:contest_id,min_position,max_position,payout_kind "
    "dfs_actual_ownership:contest_id,slate_player_id,slot dfs_vendor_projection:slate_id,slate_player_id "
    "dfs_contest_projected_ownership_recomputed:slate_id,group_or_contest_key,stat_api_player_id "
    "dfs_pregame_roster:slate_id,game_id,stat_api_player_id dfs_props_consensus:season,game_id,prop_id "
    "dfs_game_line:season,game_id,line_id dfs_weather:game_id,weather_id "
    "dfs_contest_rake_summary_2026:format,room_label,fee_bucket,seat_bucket,slate_type,start_window"
)
SILVER_DFS_TABLE_KEYS: dict[str, tuple[str, ...]] = {
    k: tuple(v.split(",")) for tok in _KEY_SPEC.split() for k, v in (tok.split(":"),)
}
SILVER_DFS_TABLE_NAMES: tuple[str, ...] = tuple(SILVER_DFS_TABLE_KEYS)


class DfsSilverBuildFailed(RuntimeError):
    """Raised when `silver build dfs` fails publish-time checks or input reads."""


class DfsSilverState(BaseModel):
    """Published `manifest/dfs_silver_state.json` record for the `silver/dfs` layer."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)
    run_id: str
    built_at: str
    bronze_stat_api_inputs: dict[str, str]
    silver_nfl_inputs: dict[str, str]
    tables: dict[str, store.CoreTableRecord]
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
    paths = {
        *(package_dir / "silver" / "dfs").glob("*.py"),
        *(package_dir / "platform" / m for m in _SHARED_PLATFORM_MODULES),
    }
    return tuple(sorted(paths, key=lambda p: p.relative_to(package_dir.parent).as_posix()))


def hash_silver_dfs_code(package_dir: Path = _PACKAGE_DIR) -> str:
    """SHA-256 over the modules executed by `silver build dfs`."""
    root, digest = package_dir.parent, hashlib.sha256()
    for p in SILVER_DFS_CODE_PATHS(package_dir):
        digest.update(p.relative_to(root).as_posix().encode() + b"\0" + p.read_bytes().replace(b"\r\n", b"\n") + b"\0")
    return digest.hexdigest()


def silver_dfs_dir(lake: store.LakeStore) -> Path:
    return lake.silver_dir / "dfs"


def silver_dfs_backup_dir(lake: store.LakeStore) -> Path:
    return lake.root_dir / "_silver_dfs_backup"


def bronze_stat_api_dir(lake: store.LakeStore) -> Path:
    return lake.bronze_dir / "stat_api"


def _load_manifest[T: BaseModel](lake: store.LakeStore, filename: str, cls: type[T], label: str) -> T | None:
    if not (path := lake.manifest_dir / filename).exists():
        return None
    try:
        return cls.model_validate_json(path.read_text(encoding="utf-8"))
    except ValueError as err:
        msg = f"{path} is not a {label} written by silver build dfs; run silver build dfs to replace it"
        raise ValueError(msg) from err


def _save_manifest(lake: store.LakeStore, filename: str, model: BaseModel) -> None:
    if lake.read_only:
        raise PermissionError(f"{lake.root_dir} is a read-only snapshot store")
    store.write_json_atomic(lake.manifest_dir / filename, model.model_dump())


def load_dfs_silver_state(lake: store.LakeStore) -> DfsSilverState | None:
    return _load_manifest(lake, DFS_STATE_FILENAME, DfsSilverState, "record")


def save_dfs_silver_state(lake: store.LakeStore, state: DfsSilverState) -> None:
    _save_manifest(lake, DFS_STATE_FILENAME, state)


def load_dfs_quality_report(lake: store.LakeStore) -> store.QualityReport | None:
    return _load_manifest(lake, DFS_QUALITY_FILENAME, store.QualityReport, "quality report")


def save_dfs_quality_report(lake: store.LakeStore, quality_report: store.QualityReport) -> None:
    _save_manifest(lake, DFS_QUALITY_FILENAME, quality_report)


def _hash_paths(lake: store.LakeStore, paths: Sequence[Path]) -> dict[str, str]:
    if not paths:
        return {}
    with ThreadPoolExecutor(max_workers=min(16, len(paths))) as pool:
        digests = list(pool.map(store.compute_file_sha256, paths))
    return {lake.relative_posix_path(p): d for p, d in zip(paths, digests, strict=True)}


def collect_bronze_stat_api_inputs(lake: store.LakeStore) -> dict[str, str]:
    """Return `{lake_relative_posix: sha256}` for all files under `bronze/stat_api`."""
    sd = bronze_stat_api_dir(lake)
    return _hash_paths(lake, [p for p in sorted(sd.rglob("*")) if p.is_file()] if sd.is_dir() else [])


def collect_silver_nfl_inputs(lake: store.LakeStore) -> dict[str, str]:
    """Return `{lake_relative_posix: sha256}` for `silver/nfl` input tables read by `silver/dfs`."""
    return _hash_paths(lake, [p for n in _SILVER_NFL_INPUT_TABLES if (p := lake.silver_nfl_dir / n).is_file()])


def recover_interrupted_silver_dfs_publish(lake: store.LakeStore) -> str | None:
    """Restore `silver/dfs/` from `_silver_dfs_backup/` if a previous publish died mid-swap."""
    out_dir, bak_dir = silver_dfs_dir(lake), silver_dfs_backup_dir(lake)
    if not bak_dir.exists():
        return None
    try:
        state = load_dfs_silver_state(lake)
    except ValueError:
        state = None

    def _holds(folder: Path) -> bool:
        if state is None:
            return False
        recs = [state.tables.get(n) for n in SILVER_DFS_TABLE_NAMES]
        return all(r is not None and r.files and all((folder / Path(p).name).is_file() for p in r.files) for r in recs)

    if out_dir.exists():
        if state is None or _holds(out_dir) or not _holds(bak_dir):
            shutil.rmtree(bak_dir, ignore_errors=True)
            return "removed leftover _silver_dfs_backup/ from an interrupted silver/dfs publish"
        tmp = lake.staging_dir / f"unrecorded_silver_dfs_{uuid.uuid4().hex[:8]}"
        shutil.rmtree(tmp, ignore_errors=True)
        tmp.parent.mkdir(parents=True, exist_ok=True)
        store.replace_with_retry(out_dir, tmp)
        try:
            store.replace_with_retry(bak_dir, out_dir)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)
    else:
        out_dir.parent.mkdir(parents=True, exist_ok=True)
        store.replace_with_retry(bak_dir, out_dir)
    return "restored silver/dfs/ from _silver_dfs_backup/ after interrupted silver/dfs publish"


def silver_dfs_was_built_by_this_code(state: DfsSilverState) -> bool:
    return state.code_sha256 == hash_silver_dfs_code()


def find_silver_dfs_damage(lake: store.LakeStore, *, after_recovery: bool = False) -> str | None:
    """Return a concise description if published `silver/dfs/` is incomplete or damaged."""
    bak_dir, out_dir = silver_dfs_backup_dir(lake), silver_dfs_dir(lake)
    if not after_recovery and bak_dir.exists():
        return f"{bak_dir.name}/ left by an interrupted publish"
    if (state := load_dfs_silver_state(lake)) is None:
        orphan = out_dir.exists() and any(out_dir.glob("*.parquet"))
        return f"silver/dfs/ has parquet files without manifest/{DFS_STATE_FILENAME}" if orphan else None
    for n in SILVER_DFS_TABLE_NAMES:
        if n not in state.tables:
            return f"manifest/{DFS_STATE_FILENAME} is missing {n}"
        if not (out_dir / f"{n}.parquet").is_file():
            return f"silver/dfs/{n}.parquet is missing"
    return None


def silver_dfs_needs_rebuild(lake: store.LakeStore, *, after_recovery: bool = False) -> str | None:
    """Return a rebuild reason when Bronze/Silver inputs, code hash, or published files differ from state."""
    if (damage := find_silver_dfs_damage(lake, after_recovery=after_recovery)) is not None:
        return damage
    if (state := load_dfs_silver_state(lake)) is None:
        sd = bronze_stat_api_dir(lake)
        return "silver/dfs/ has not been built yet" if sd.is_dir() and any(p.is_file() for p in sd.rglob("*")) else None
    if state.code_sha256 != hash_silver_dfs_code():
        return "silver/dfs code changed"
    if ch := store.list_changed_files(collect_bronze_stat_api_inputs(lake), state.bronze_stat_api_inputs):
        return f"{len(ch)} bronze/stat_api file(s) changed"
    if ch := store.list_changed_files(collect_silver_nfl_inputs(lake), state.silver_nfl_inputs):
        return f"{len(ch)} silver/nfl file(s) changed"
    return None
