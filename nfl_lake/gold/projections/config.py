"""Research configuration for walk-forward Gold projection training and share calibration."""

from __future__ import annotations

import hashlib
import json

from pydantic import BaseModel, ConfigDict, Field


class ProjectionResearchConfig(BaseModel):
    """Frozen configuration exposing the seven level-1 `nfl_data` projection tuning parameters."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    recency_half_life_seasons: float = Field(default=2.0, ge=0.75, le=5.0)
    offseason_ewma_decay: float = Field(default=0.65, ge=0.35, le=0.90)
    tree_complexity_scale: float = Field(default=1.0, ge=0.5, le=1.5)
    glm_l2_scale: float = Field(default=1.0, ge=0.2, le=5.0)
    share_softmax_temp: float = Field(default=1.0, ge=0.6, le=1.6)
    bench_tail_share_floor: float = Field(default=0.005, ge=0.001, le=0.025)
    qb_out_epa_scale: float = Field(default=1.0, ge=0.5, le=1.5)

    def sha256(self) -> str:
        """Return canonical JSON SHA-256 hex digest of this configuration."""
        canonical = json.dumps(self.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()
