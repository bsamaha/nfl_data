"""The dataset catalog, `catalog/datasets.yml`: one contract per dataset. Unknown settings are refused."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

SEASON_PLACEHOLDER = "{season}"
_DATASET_NAME_PATTERN = re.compile(r"^[a-z][a-z0-9_]*$")
_REPO_PATTERN = re.compile(r"^[A-Za-z0-9._-]+/[A-Za-z0-9._-]+$")
_RELEASE_PATTERN = re.compile(r"^[A-Za-z0-9._-]+$")


class _StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


def _check_repo_name(repo: str) -> None:
    if not _REPO_PATTERN.fullmatch(repo):
        raise ValueError("repo must have the form owner/name")


class DatasetSpec(_StrictModel):
    """YAML schema for one dataset entry in `catalog/datasets.yml`."""

    release: str
    file_pattern: str
    key: tuple[str, ...] = Field(min_length=1)
    # The GitHub repository the release is in, when it is not the catalog's default_repo.
    repo: str | None = None
    min_season: int | None = None
    max_season: int | None = None
    raw_history: Literal["none", "all"] = "none"
    drop_exact_duplicates: bool = False
    set_aside_null_keys: bool = False
    keep_last_by: str | None = None
    max_row_drop_share: float = Field(0.02, ge=0, le=1)
    max_set_aside_share: float = Field(0.01, ge=0, le=1)

    @model_validator(mode="after")
    def _validate_spec_consistency(self) -> DatasetSpec:
        if self.repo is not None:
            _check_repo_name(self.repo)
        if not _RELEASE_PATTERN.fullmatch(self.release) or self.release in (".", ".."):
            raise ValueError("release must be a single release tag with no path separators or whitespace")
        if (
            not self.file_pattern
            or "/" in self.file_pattern
            or "\\" in self.file_pattern
            or self.file_pattern in (".", "..")
        ):
            raise ValueError("file_pattern must be a single file name with no path separators")
        is_seasonal = SEASON_PLACEHOLDER in self.file_pattern
        if self.file_pattern.count(SEASON_PLACEHOLDER) > 1:
            raise ValueError("a file_pattern can contain {season} only once")
        if is_seasonal and self.min_season is None:
            raise ValueError("a file_pattern containing {season} needs min_season")
        if not is_seasonal and (self.min_season is not None or self.max_season is not None):
            raise ValueError("min_season and max_season only apply to a file_pattern containing {season}")
        if self.max_season is not None and self.max_season < self.min_season:
            raise ValueError("max_season is before min_season")
        if any(not col_name or col_name.strip() != col_name for col_name in self.key):
            raise ValueError("key columns must be non-empty names with no surrounding whitespace")
        if len(set(self.key)) != len(self.key):
            raise ValueError("key lists a column twice")
        return self


class Dataset(DatasetSpec):
    """One catalog entry together with its name. Every setting of the entry is an attribute, declared once above."""

    name: str

    @property
    def is_seasonal(self) -> bool:
        return SEASON_PLACEHOLDER in self.file_pattern

    def match_filename(self, filename: str) -> tuple[bool, int | None]:
        """Return (matched, season) for an upstream filename against this dataset's file_pattern."""
        pattern = re.escape(self.file_pattern).replace(re.escape(SEASON_PLACEHOLDER), r"(?P<season>\d{4})")
        regex_match = re.fullmatch(pattern, filename)
        if not regex_match:
            return False, None
        return True, int(regex_match.group("season")) if self.is_seasonal else None


class Catalog(_StrictModel):
    default_repo: str
    datasets: dict[str, DatasetSpec]

    @model_validator(mode="after")
    def _validate_catalog(self) -> Catalog:
        _check_repo_name(self.default_repo)
        invalid_names = [
            dataset_name for dataset_name in self.datasets if not _DATASET_NAME_PATTERN.match(dataset_name)
        ]
        if invalid_names:
            raise ValueError(f"dataset names must be lower_snake_case: {invalid_names}")
        # Upstream files are found by release name across every repository the catalog reads, so a name may come
        # from one repository only.
        repo_by_release: dict[str, str] = {}
        for dataset_spec in self.datasets.values():
            repo = dataset_spec.repo or self.default_repo
            if repo_by_release.setdefault(dataset_spec.release, repo) != repo:
                raise ValueError(
                    f"release {dataset_spec.release!r} is named in two repositories, "
                    f"{repo_by_release[dataset_spec.release]} and {repo}"
                )
        return self

    def repositories(self) -> list[str]:
        """Every GitHub repository the catalog reads, default_repo first."""
        repos = [self.default_repo]
        for dataset_spec in self.datasets.values():
            if dataset_spec.repo and dataset_spec.repo not in repos:
                repos.append(dataset_spec.repo)
        return repos

    def _require_known(self, dataset_names: list[str]) -> None:
        unknown_names = [dataset_name for dataset_name in dataset_names if dataset_name not in self.datasets]
        if unknown_names:
            raise ValueError(f"not in the catalog: {', '.join(unknown_names)}")

    def get_dataset(self, dataset_name: str) -> Dataset:
        return Dataset(name=dataset_name, **self.datasets[dataset_name].model_dump())

    def select_datasets(
        self,
        dataset_names: list[str] | None = None,
        *,
        exclude_names: list[str] | None = None,
    ) -> list[Dataset]:
        """Datasets in catalog order: all for None, otherwise those in `dataset_names`, minus `exclude_names`."""
        if dataset_names is not None:
            self._require_known(dataset_names)
        if exclude_names is not None:
            self._require_known(exclude_names)
        excluded = set(exclude_names or ())
        chosen = (
            list(self.datasets) if dataset_names is None else [name for name in self.datasets if name in dataset_names]
        )
        return [self.get_dataset(name) for name in chosen if name not in excluded]


def load_catalog(catalog_path: str | Path) -> Catalog:
    return Catalog.model_validate(yaml.safe_load(Path(catalog_path).read_text(encoding="utf-8")))
