"""Structural JSON schema extraction, fingerprinting, and drift detection."""

from __future__ import annotations

import hashlib
import json
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass


@dataclass(frozen=True)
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


def _walk_json_schema(value: object, path: str, types_by_path: dict[str, set[str]]) -> None:
    if value is None:
        types_by_path[path].add("null")
        return
    if isinstance(value, bool):
        types_by_path[path].add("bool")
        return
    if isinstance(value, (int, float)):
        types_by_path[path].add("number")
        return
    if isinstance(value, str):
        types_by_path[path].add("str")
        return
    if isinstance(value, Mapping):
        types_by_path[path].add("object")
        for key, item in value.items():
            _walk_json_schema(item, f"{path}.{key}", types_by_path)
        return
    if isinstance(value, (list, tuple)):
        types_by_path[path].add("array")
        element_path = f"{path}[*]"
        for item in value:
            _walk_json_schema(item, element_path, types_by_path)
        return
    types_by_path[path].add(type(value).__name__)


def extract_schema_signature(payload: object) -> dict[str, list[str]]:
    """Extract sorted `{json_path: [type_names...]}` collapsing indices to `[*]` and ints/floats to `number`."""
    types_by_path: dict[str, set[str]] = defaultdict(set)
    _walk_json_schema(payload, "$", types_by_path)
    return {path: sorted(type_names) for path, type_names in sorted(types_by_path.items())}


def schema_fingerprint(signature: Mapping[str, Sequence[str]]) -> str:
    """Compute a deterministic SHA-256 fingerprint over a structural JSON schema signature."""
    canonical = {path: sorted(set(types)) for path, types in sorted(signature.items())}
    encoded = json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _is_empty_signature(signature: Mapping[str, Sequence[str]]) -> bool:
    if len(signature) != 1 or "$" not in signature:
        return False
    root_types = tuple(sorted(set(signature["$"])))
    return root_types in {("object",), ("array",)}


def detect_schema_drift(
    previous_signature: Mapping[str, Sequence[str]],
    current_signature: Mapping[str, Sequence[str]],
    *,
    is_empty_valid: bool = False,
) -> SchemaDrift:
    """Compare two schema signatures, ignoring nullability oscillation when non-null types match."""
    if is_empty_valid and previous_signature and _is_empty_signature(current_signature):
        return SchemaDrift(added_paths=(), removed_paths=(), type_changes={})

    previous_paths = set(previous_signature)
    current_paths = set(current_signature)

    added_paths = tuple(sorted(current_paths - previous_paths))
    removed_paths = tuple(sorted(previous_paths - current_paths))
    type_changes: dict[str, tuple[tuple[str, ...], tuple[str, ...]]] = {}

    for path in sorted(previous_paths & current_paths):
        previous_types = tuple(sorted(set(previous_signature[path])))
        current_types = tuple(sorted(set(current_signature[path])))
        if previous_types == current_types:
            continue
        previous_non_null = {name for name in previous_types if name != "null"}
        current_non_null = {name for name in current_types if name != "null"}
        if previous_non_null and current_non_null and previous_non_null == current_non_null:
            continue
        type_changes[path] = (previous_types, current_types)

    return SchemaDrift(
        added_paths=added_paths,
        removed_paths=removed_paths,
        type_changes=type_changes,
    )
