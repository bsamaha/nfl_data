"""Structural JSON schema extraction, fingerprinting, and drift detection."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

_T_ARRAY, _T_BOOL, _T_NULL, _T_NUMBER, _T_OBJECT, _T_STR = 1, 2, 4, 8, 16, 32
_PRIMITIVE_MASKS: dict[type[Any], int] = {
    str: _T_STR,
    int: _T_NUMBER,
    float: _T_NUMBER,
    bool: _T_BOOL,
    type(None): _T_NULL,
}
_TYPE_MASKS: tuple[tuple[int, str], ...] = (
    (_T_ARRAY, "array"),
    (_T_BOOL, "bool"),
    (_T_NULL, "null"),
    (_T_NUMBER, "number"),
    (_T_OBJECT, "object"),
    (_T_STR, "str"),
)


@dataclass(frozen=True, slots=True)
class SchemaDrift:
    """Structural changes detected between a baseline JSON signature and a current signature."""

    added_paths: tuple[str, ...]
    removed_paths: tuple[str, ...]
    type_changes: dict[str, tuple[tuple[str, ...], tuple[str, ...]]]

    @property
    def has_drift(self) -> bool:
        return bool(self.added_paths or self.removed_paths or self.type_changes)


def is_empty_payload(payload: object) -> bool:
    """Return True when a parsed JSON payload is an empty object `{}` or empty array `[]`."""
    return payload == {} or payload == []


def _walk_json_schema(
    value: Any,
    node: list[Any],
    max_array_items: int | None,
    _prim_get: Any = _PRIMITIVE_MASKS.get,
) -> None:
    value_type = type(value)
    if value_type is dict:
        is_mapping = True
    elif value_type is list:
        is_mapping = False
    elif (mask := _prim_get(value_type)) is not None:
        node[0] |= mask
        return
    elif isinstance(value, (int, float)):
        node[0] |= _T_NUMBER
        return
    elif isinstance(value, str):
        node[0] |= _T_STR
        return
    elif isinstance(value, Mapping):
        is_mapping = True
    elif isinstance(value, (list, tuple)):
        is_mapping = False
    else:
        extra = node[3]
        if extra is None:
            extra = node[3] = set()
        extra.add(value_type.__name__)
        return

    if is_mapping:
        node[0] |= _T_OBJECT
        if not value:
            return
        if (children := node[1]) is None:
            children = node[1] = {}
        get_child = children.get
        for key, item in value.items():
            key = key if type(key) is str else str(key)
            if (child := get_child(key)) is None:
                child = children[key] = [0, None, None, None]
            if (mask := _prim_get(type(item))) is not None:
                child[0] |= mask
            else:
                _walk_json_schema(item, child, max_array_items)
        return

    node[0] |= _T_ARRAY
    if not value:
        return
    if (elem := node[2]) is None:
        elem = node[2] = [0, None, None, None]
    items = value[:max_array_items] if max_array_items is not None and len(value) > max_array_items else value
    for item in items:
        if (mask := _prim_get(type(item))) is not None:
            elem[0] |= mask
        else:
            _walk_json_schema(item, elem, max_array_items)


def _flatten_schema_trie(
    node: list[Any], path: str, masks_by_path: dict[str, int], extras_by_path: dict[str, set[str]]
) -> None:
    mask, children, elem, extra = node
    if mask:
        masks_by_path[path] = masks_by_path.get(path, 0) | mask
    if extra is not None:
        extras_by_path.setdefault(path, set()).update(extra)
    if children is not None:
        for key, child in children.items():
            _flatten_schema_trie(child, f"{path}.{key}", masks_by_path, extras_by_path)
    if elem is not None:
        _flatten_schema_trie(elem, f"{path}[*]", masks_by_path, extras_by_path)


def extract_schema_signature(payload: object, *, max_array_items: int | None = None) -> dict[str, list[str]]:
    """Extract sorted `{json_path: [type_names...]}` collapsing indices to `[*]` and ints/floats to `number`."""
    if max_array_items is not None and (isinstance(max_array_items, bool) or max_array_items <= 0):
        raise ValueError("max_array_items must be a positive integer or None")
    root: list[Any] = [0, None, None, None]
    _walk_json_schema(payload, root, max_array_items)
    masks_by_path: dict[str, int] = {}
    extras_by_path: dict[str, set[str]] = {}
    _flatten_schema_trie(root, "$", masks_by_path, extras_by_path)
    all_paths = sorted(masks_by_path) if not extras_by_path else sorted(masks_by_path.keys() | extras_by_path.keys())
    return {
        path: (
            sorted(extras_by_path[path].union(name for bit, name in _TYPE_MASKS if masks_by_path.get(path, 0) & bit))
            if path in extras_by_path
            else [name for bit, name in _TYPE_MASKS if masks_by_path[path] & bit]
        )
        for path in all_paths
    }


def schema_fingerprint(signature: Mapping[str, Sequence[str]]) -> str:
    """Compute a deterministic SHA-256 fingerprint over a structural JSON schema signature."""
    canonical = {path: sorted(set(types)) for path, types in sorted(signature.items())}
    return hashlib.sha256(json.dumps(canonical, separators=(",", ":")).encode("utf-8")).hexdigest()


def merge_schema_signatures(
    baseline: Mapping[str, Sequence[str]],
    current: Mapping[str, Sequence[str]],
) -> dict[str, list[str]]:
    """Return the path-wise sorted union of JSON types across `baseline` and `current`."""
    merged: dict[str, set[str]] = {path: set(types) for path, types in baseline.items()}
    for path, types in current.items():
        merged.setdefault(path, set()).update(types)
    return {path: sorted(types) for path, types in sorted(merged.items())}


def detect_schema_drift(
    previous_signature: Mapping[str, Sequence[str]],
    current_signature: Mapping[str, Sequence[str]],
    *,
    is_empty_valid: bool = False,
    allow_partial_subset: bool = False,
) -> SchemaDrift:
    """Compare two schema signatures, ignoring nullability oscillation when non-null types match."""
    if (
        is_empty_valid
        and previous_signature
        and len(current_signature) == 1
        and "$" in current_signature
        and tuple(sorted(set(current_signature["$"]))) in {("object",), ("array",)}
    ):
        return SchemaDrift(added_paths=(), removed_paths=(), type_changes={})

    previous_paths, current_paths = set(previous_signature), set(current_signature)
    type_changes: dict[str, tuple[tuple[str, ...], tuple[str, ...]]] = {}
    for path in sorted(previous_paths & current_paths):
        prev_raw, curr_raw = previous_signature[path], current_signature[path]
        if prev_raw == curr_raw:
            continue
        prev_types, curr_types = tuple(sorted(set(prev_raw))), tuple(sorted(set(curr_raw)))
        if prev_types == curr_types:
            continue
        prev_nn = {name for name in prev_types if name != "null"}
        curr_nn = {name for name in curr_types if name != "null"}
        if allow_partial_subset:
            if curr_nn <= prev_nn:
                continue
        elif prev_nn and prev_nn == curr_nn:
            continue
        type_changes[path] = (prev_types, curr_types)

    return SchemaDrift(
        added_paths=tuple(sorted(current_paths - previous_paths)),
        removed_paths=() if allow_partial_subset else tuple(sorted(previous_paths - current_paths)),
        type_changes=type_changes,
    )
