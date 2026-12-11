"""State manifest, code fingerprint, locking paths, and atomic publish lifecycle for `silver/dfs`."""

from __future__ import annotations

import hashlib
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

import polars as pl

from nfl_lake.platform import store
from nfl_lake.platform.changes import TableChange
from nfl_lake.platform.store import DfsSilverState
from nfl_lake.silver.nfl.checks import CheckReport

_PACKAGE_DIR = Path(__file__).resolve().parent.parent.parent
_SHARED_PLATFORM_MODULES = ("sql.py", "store.py", "changes.py", "clock.py")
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
    return lake.silver_dfs_dir


def silver_dfs_backup_dir(lake: store.LakeStore) -> Path:
    return lake.silver_dfs_backup_dir


def bronze_stat_api_dir(lake: store.LakeStore) -> Path:
    return lake.bronze_dir / "stat_api"


def load_dfs_silver_state(lake: store.LakeStore) -> DfsSilverState | None:
    return lake.load_dfs_silver_state()


def save_dfs_silver_state(lake: store.LakeStore, state: DfsSilverState) -> None:
    lake.save_dfs_silver_state(state)


def load_dfs_quality_report(lake: store.LakeStore) -> store.QualityReport | None:
    return lake.load_dfs_quality_report()


def save_dfs_quality_report(lake: store.LakeStore, quality_report: store.QualityReport) -> None:
    lake.save_dfs_quality_report(quality_report)


def _hash_paths(lake: store.LakeStore, paths: Sequence[Path], *, bypass_cache: bool = False) -> dict[str, str]:
    if not paths:
        return {}
    digests = store.hash_files_sha256(
        paths,
        lake_root=lake.root_dir,
        bypass_cache=bypass_cache,
        read_only=lake.read_only,
    )
    return {lake.relative_posix_path(p): digests[p] for p in paths}


def collect_bronze_stat_api_inputs(lake: store.LakeStore, *, bypass_cache: bool = False) -> dict[str, str]:
    """Return `{lake_relative_posix: sha256}` for all files under `bronze/stat_api`."""
    sd = bronze_stat_api_dir(lake)
    paths = [p for p in sorted(sd.rglob("*")) if p.is_file()] if sd.is_dir() else []
    return _hash_paths(lake, paths, bypass_cache=bypass_cache)


def collect_silver_nfl_inputs(lake: store.LakeStore, *, bypass_cache: bool = False) -> dict[str, str]:
    """Return `{lake_relative_posix: sha256}` for `silver/nfl` input tables read by `silver/dfs`."""
    paths = [p for n in _SILVER_NFL_INPUT_TABLES if (p := lake.silver_nfl_dir / n).is_file()]
    return _hash_paths(lake, paths, bypass_cache=bypass_cache)


def recover_interrupted_silver_dfs_publish(lake: store.LakeStore) -> str | None:
    """Restore `silver/dfs/` from `_silver_dfs_backup/` if a previous publish died mid-swap."""
    return store.recover_interrupted_dfs_silver_publish(lake)


def silver_dfs_was_built_by_this_code(state: DfsSilverState) -> bool:
    return state.code_sha256 == hash_silver_dfs_code()


def find_silver_dfs_damage(
    lake: store.LakeStore,
    *,
    after_recovery: bool = False,
    verify_hashes: bool = False,
    bypass_cache: bool = False,
) -> str | None:
    """Return a concise description if published `silver/dfs/` is incomplete or damaged."""
    if after_recovery and store.recovery_restores_recorded_dfs_silver(lake):
        return None
    bak_dir, out_dir = silver_dfs_backup_dir(lake), silver_dfs_dir(lake)
    if not after_recovery and bak_dir.exists():
        return f"{bak_dir.name}/ left by an interrupted publish"
    if not out_dir.exists() and bak_dir.exists():
        return "an interrupted silver/dfs swap needs recovery"
    try:
        state = load_dfs_silver_state(lake)
    except ValueError:
        return f"manifest/{DFS_STATE_FILENAME} is damaged"
    if state is None:
        orphan = out_dir.exists() and any(out_dir.rglob("*.parquet"))
        return f"silver/dfs/ has parquet files without manifest/{DFS_STATE_FILENAME}" if orphan else None
    expected_files = {lake.relative_posix_path(out_dir / f"{n}.parquet") for n in SILVER_DFS_TABLE_NAMES}
    targets: list[tuple[str, Path, str, int]] = []
    for n in SILVER_DFS_TABLE_NAMES:
        if (rec := state.tables.get(n)) is None or not rec.files:
            return f"manifest/{DFS_STATE_FILENAME} is missing {n}"
        expected_rel = lake.relative_posix_path(out_dir / f"{n}.parquet")
        if set(rec.files) != {expected_rel}:
            return f"manifest/{DFS_STATE_FILENAME} files for {n} do not match expected silver/dfs/{n}.parquet"
        for rel, exp_sha in sorted(rec.files.items()):
            target = lake.root_dir / rel
            if not target.is_file():
                return f"{rel} is missing or unreadable"
            targets.append((rel, target, exp_sha, rec.rows))
    if verify_hashes:
        try:
            digests = store.hash_files_sha256(
                [target for _, target, _, _ in targets],
                lake_root=lake.root_dir,
                bypass_cache=bypass_cache,
                read_only=lake.read_only,
            )
        except OSError:
            digests = {}
            for rel, target, _, _ in targets:
                try:
                    digests[target] = store.compute_file_sha256(
                        target,
                        lake_root=lake.root_dir,
                        bypass_cache=bypass_cache,
                        read_only=lake.read_only,
                    )
                except OSError:
                    return f"{rel} is missing or unreadable"
        for rel, target, exp_sha, _ in targets:
            if digests[target] != exp_sha:
                return f"{rel} does not match its recorded checksum"
    else:
        for rel, target, _, recorded_rows in targets:
            try:
                actual_rows = int(pl.scan_parquet(target).select(pl.len()).collect().item())
            except OSError, pl.exceptions.PolarsError:
                return f"{rel} is missing or unreadable"
            if actual_rows != recorded_rows:
                return f"{rel} has {actual_rows} rows, recorded {recorded_rows}"
    if out_dir.exists():
        for pq in sorted(out_dir.rglob("*.parquet")):
            if (rel := lake.relative_posix_path(pq)) not in expected_files:
                return f"untracked file {rel}"
    return None


def silver_dfs_needs_rebuild(
    lake: store.LakeStore,
    *,
    after_recovery: bool = False,
    verify_hashes: bool = False,
) -> str | None:
    """Return a rebuild reason when Bronze/Silver inputs, code hash, or published files differ from state."""
    if (damage := find_silver_dfs_damage(lake, after_recovery=after_recovery, verify_hashes=verify_hashes)) is not None:
        return damage
    if (state := load_dfs_silver_state(lake)) is None:
        sd = bronze_stat_api_dir(lake)
        return "silver/dfs/ has not been built yet" if sd.is_dir() and any(p.is_file() for p in sd.rglob("*")) else None
    if state.code_sha256 != hash_silver_dfs_code():
        return "silver/dfs code changed"
    with store.use_sha256_cache(lake.root_dir, read_only=lake.read_only):
        if ch := store.list_changed_files(collect_bronze_stat_api_inputs(lake), state.bronze_stat_api_inputs):
            return f"{len(ch)} bronze/stat_api file(s) changed"
        if ch := store.list_changed_files(collect_silver_nfl_inputs(lake), state.silver_nfl_inputs):
            return f"{len(ch)} silver/nfl file(s) changed"
    return None
