"""Versioned thresholds for the daily movers ranking.

ATR length and the relative-volume window live here. Abstain rules stay in
the WP-11h state engine and novelty gate.
"""

from __future__ import annotations

import json
from importlib.resources import files
from pathlib import Path
from typing import Literal

from pydantic import Field, field_validator

from ceres_contracts.contracts import CeresBaseModel
from ceres_features.canonical import model_sha256
from ceres_features.ood import NoveltyConfig


class RankingConfig(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    atr_period: int = Field(default=14, strict=True, ge=1)
    rvol_median_sessions: int = Field(default=20, strict=True, ge=1)
    novelty: NoveltyConfig = Field(default_factory=NoveltyConfig)
    # D7. Unusual Whales stays off until a caller turns this on.
    flow_enabled: bool = False
    # D3. Tickers outside QQQ and SPY are ignored. True is rejected.
    include_outside_universe: bool = False

    @field_validator("flow_enabled", "include_outside_universe", mode="before")
    @classmethod
    def _strict_bool(cls, value: object) -> object:
        if type(value) is not bool:
            raise ValueError("must be a boolean")
        return value


def load_ranking_config(path: Path | None = None) -> RankingConfig:
    if path is None:
        text = (files("ceres_ranking") / "data" / "defaults.json").read_text(
            encoding="utf-8"
        )
    else:
        text = path.read_text(encoding="utf-8")
    payload = json.loads(text)
    if not isinstance(payload, dict):
        raise ValueError("ranking config must be a JSON object")
    return RankingConfig.model_validate(payload)


def ranking_config_sha256(config: RankingConfig) -> str:
    return model_sha256(config)
