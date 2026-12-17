"""Versioned thresholds for the daily movers ranking.

ATR length and the relative-volume window live here. Abstain rules stay in
the WP-11h state engine and novelty gate.
"""

from __future__ import annotations

import json
from decimal import Decimal
from importlib.resources import files
from pathlib import Path
from typing import Annotated, Literal

from pydantic import BeforeValidator, Field, field_validator, model_validator

from ceres_contracts.contracts import CeresBaseModel, ExactDecimal
from ceres_features.canonical import model_sha256
from ceres_features.ood import NoveltyConfig


def _require_bool(value: object) -> object:
    if type(value) is not bool:
        raise ValueError("must be a boolean")
    return value


StrictBool = Annotated[bool, BeforeValidator(_require_bool)]


class RankingConfig(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    atr_period: int = Field(default=14, strict=True, ge=1)
    rvol_median_sessions: int = Field(default=20, strict=True, ge=1)
    novelty: NoveltyConfig = Field(default_factory=NoveltyConfig)
    # D7. Unusual Whales stays off until a caller turns this on.
    flow_enabled: bool = False
    # D3. Tickers outside QQQ and SPY are ignored. True is rejected.
    include_outside_universe: bool = False
    # D4. Absolute delta band for a long call or long put. Spreads stay off.
    delta_band: tuple[ExactDecimal, ExactDecimal] = (
        Decimal("0.30"),
        Decimal("0.60"),
    )
    intraday_dte: tuple[int, int] = (0, 1)
    swing_dte: tuple[int, int] = (2, 7)
    # D5. The stop sits outside the session range. Targets sit beyond it.
    stop_atr_mult: ExactDecimal = Decimal("0.5")
    target_atr_mults: tuple[ExactDecimal, ExactDecimal] = (
        Decimal("1.0"),
        Decimal("2.0"),
    )
    premium_stop_pct: ExactDecimal = Decimal("0.50")
    min_option_volume: int = Field(default=100, strict=True, ge=0)
    allow_spreads: StrictBool = False
    # Open sessions from the ranked session through the target, inclusive.
    max_target_session_lag_days: int = Field(default=2, strict=True, ge=1)

    @field_validator("flow_enabled", "include_outside_universe", mode="before")
    @classmethod
    def _strict_bool(cls, value: object) -> object:
        if type(value) is not bool:
            raise ValueError("must be a boolean")
        return value

    @model_validator(mode="after")
    def _plan_bounds(self) -> RankingConfig:
        low, high = self.delta_band
        if low <= 0 or high > 1 or low >= high:
            raise ValueError("delta band must be ordered inside (0, 1]")
        for start, end in (self.intraday_dte, self.swing_dte):
            if (
                type(start) is not int
                or type(end) is not int
                or start < 0
                or end < start
            ):
                raise ValueError("DTE window must be ordered and non-negative")
        if self.stop_atr_mult <= 0:
            raise ValueError("stop ATR multiple must be positive")
        first, second = self.target_atr_mults
        if first <= 0 or second <= first:
            raise ValueError("target ATR multiples must increase and stay positive")
        if not 0 < self.premium_stop_pct <= 1:
            raise ValueError("premium stop percent must be inside (0, 1]")
        return self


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
