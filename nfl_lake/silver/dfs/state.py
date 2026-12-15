"""State manifest, code fingerprint, locking paths, and atomic publish lifecycle for `silver/dfs`."""

from __future__ import annotations

import hashlib
from collections.abc import Sequence
from pathlib import Path

from nfl_lake.platform import layer, store

_PACKAGE_DIR = Path(__file__).resolve().parent.parent.parent
_SHARED_PLATFORM_MODULES = ("sql.py", "store.py", "changes.py", "clock.py", "entities.py", "layer.py")
_SILVER_NFL_INPUT_TABLES = ("game.parquet", "player.parquet")
SILVER_DFS_LOCK_RESOURCE = "silver_dfs"
DFS_STATE_FILENAME = "dfs_silver_state.json"
DFS_QUALITY_FILENAME = "dfs_quality_report.json"

_KEY_SPEC = (
    "dfs_slate:slate_id dfs_salary:slate_id,slate_player_id dfs_realized_points:slate_id,slate_player_id "
    "dfs_contest:contest_id dfs_contest_payout:contest_id,min_position,max_position,payout_kind "
    "dfs_actual_ownership:contest_id,slate_player_id,slot dfs_vendor_projection:slate_id,slate_player_id "
    "dfs_pregame_roster:slate_id,game_id,stat_api_player_id dfs_props_consensus:season,game_id,prop_id "
    "dfs_game_line:season,game_id,line_id dfs_weather:game_id,weather_id"
)
SILVER_DFS_TABLE_KEYS: dict[str, tuple[str, ...]] = {
    k: tuple(v.split(",")) for tok in _KEY_SPEC.split() for k, v in (tok.split(":"),)
}


class DfsSilverBuildFailed(RuntimeError):
    """Raised when `silver build dfs` fails publish-time checks or input reads."""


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


def bronze_stat_api_dir(lake: store.LakeStore) -> Path:
    return lake.bronze_dir / "stat_api"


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


SILVER_DFS_LAYER_SPEC = layer.LayerSpec(
    layer_key="dfs_silver",
    table_heading="silver/dfs table",
    table_keys=SILVER_DFS_TABLE_KEYS,
    code_sha256_fn=hash_silver_dfs_code,
    input_specs=(
        layer.LayerInputSpec(
            name="bronze/stat_api",
            list_changed=lambda lake, state: store.list_changed_files(
                collect_bronze_stat_api_inputs(lake), state.bronze_stat_api_inputs
            ),
            has_inputs=lambda lake: (
                (sd := bronze_stat_api_dir(lake)).is_dir() and any(p.is_file() for p in sd.rglob("*"))
            ),
            snapshot_optional_dir=bronze_stat_api_dir,
        ),
        layer.LayerInputSpec(
            name="silver/nfl",
            list_changed=lambda lake, state: store.list_changed_files(
                collect_silver_nfl_inputs(lake), state.silver_nfl_inputs
            ),
        ),
    ),
    only_if_primary_inputs_exist=True,
    damage_check_mode="row_count",
    register_views_in_verify=True,
    upstream_layer_name="bronze/stat_api",
    upstream_file_kind="input",
)
