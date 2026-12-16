"""Versioned thresholds for the daily movers ranking.

ATR length and the relative-volume window live here. Abstain rules stay in
the WP-11h state engine and novelty gate.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Literal

from pydantic import Field

from ceres_contracts.contracts import CeresBaseModel
from ceres_features.canonical import model_sha256
from ceres_features.ood import NoveltyConfig

_DEFAULTS = Path(__file__).resolve().parent / "data" / "defaults.json"


class RankingConfig(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    atr_period: int = Field(default=14, strict=True, ge=1)
    rvol_median_sessions: int = Field(default=20, strict=True, ge=1)
    novelty: NoveltyConfig = Field(default_factory=NoveltyConfig)


def load_ranking_config(path: Path | None = None) -> RankingConfig:
    source = _DEFAULTS if path is None else path
    payload = json.loads(source.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise ValueError("ranking config must be a JSON object")
    return RankingConfig.model_validate(payload)


def ranking_config_sha256(config: RankingConfig) -> str:
    return model_sha256(config)
