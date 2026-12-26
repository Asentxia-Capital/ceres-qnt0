"""Read-only cockpit payloads. Extra fields are rejected."""

from __future__ import annotations

import datetime as dt
from typing import Literal

from pydantic import Field, model_validator

from ceres_contracts.contracts import CeresBaseModel, ExactDecimal, NanosecondTimestamp
from ceres_features.desk_structure import CommittedDeskStructure
from ceres_features.microstructure import FlowFeatures
from ceres_features.ood import NoveltyDecision
from ceres_features.price_structure import SessionOHLC, SwingPivot
from ceres_features.state_engine import MarketState
from ceres_guardian.models import WatchdogAlert
from ceres_quant.models import GreeksRecord, ImpliedVolatilityRecord
from ceres_ranking.models import AdvisoryPlan

SentinelName = Literal["GREEN", "AMBER", "RED", "UNKNOWN"]
FeedState = Literal["fresh", "stale", "unavailable"]
AbstainReason = Literal[
    "sentinel-not-green",
    "stale-feed",
    "feed-unavailable",
    "calendar-unavailable",
    "not-zero-dte",
    "session-closed",
    "quant-rejected",
    "clock-skew",
    "purpose-unauthorized",
]
PriceOrigin = Literal["completed-bar", "live-alerting-only", "unavailable"]


class HealthResponse(CeresBaseModel):
    """Process liveness plus the sentinel and watchdog the caller supplied."""

    schema_version: Literal["1.0.0"] = "1.0.0"
    live: Literal[True] = True
    sentinel: SentinelName
    watchdog: WatchdogAlert


class SpxLevels(CeresBaseModel):
    """Structure copied from ``ceres_features.price_structure``."""

    schema_version: Literal["1.0.0"] = "1.0.0"
    swings: tuple[SwingPivot, ...] = ()
    orb_high: ExactDecimal | None = None
    orb_low: ExactDecimal | None = None
    orb_width: ExactDecimal | None = None
    noise_upper: ExactDecimal | None = None
    noise_lower: ExactDecimal | None = None
    prior_day: SessionOHLC | None = None
    desk: CommittedDeskStructure | None = Field(
        default=None, exclude_if=lambda value: value is None
    )


class SpxStateFrame(CeresBaseModel):
    """One completed SPX read. Missing inputs stay empty instead of invented."""

    schema_version: Literal["1.0.0"] = "1.0.0"
    frame_id: str = Field(pattern=r"^spx-frame:[0-9a-f]{64}\z")
    as_of_utc: NanosecondTimestamp
    source_time_utc: NanosecondTimestamp
    correlation_id: str = Field(min_length=1)
    spx_price: ExactDecimal | None = None
    price_origin: PriceOrigin
    levels: SpxLevels
    market_state: MarketState | None = None
    breakout_state: Literal[0, 1, 2, 3] | None = None
    flow: FlowFeatures | None = None
    novelty: NoveltyDecision
    ood_novelty: bool = Field(strict=True)
    sentinel: SentinelName

    @model_validator(mode="after")
    def validate_frame(self) -> SpxStateFrame:
        if (self.spx_price is None) != (self.price_origin == "unavailable"):
            raise ValueError("a price is present only with a known origin")
        if self.spx_price is not None and self.spx_price <= 0:
            raise ValueError("SPX price must be positive")
        if self.ood_novelty is not (self.novelty.status == "OOD_ABSTAIN"):
            raise ValueError("ood_novelty follows the novelty decision")
        if self.market_state is not None:
            if self.market_state.sentinel_status != self.sentinel:
                raise ValueError("market state sentinel must match the frame")
            if self.market_state.as_of_utc != self.as_of_utc:
                raise ValueError("market state clock must match the frame")
            if self.market_state.primary_symbol != "SPX":
                raise ValueError("market state primary symbol must be SPX")
        return self


class LadderQuote(CeresBaseModel):
    """Bid and ask only. Vendor IV and greeks are not fields on this model."""

    schema_version: Literal["1.0.0"] = "1.0.0"
    right: Literal["call", "put"]
    strike: ExactDecimal
    bid: ExactDecimal
    ask: ExactDecimal
    source_time_utc: NanosecondTimestamp

    @model_validator(mode="after")
    def validate_quote(self) -> LadderQuote:
        if self.strike <= 0 or self.bid <= 0 or self.ask < self.bid:
            raise ValueError("ladder quote must be a usable two-sided market")
        return self


class LadderRequest(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    sentinel: SentinelName
    feed: FeedState
    as_of_utc: NanosecondTimestamp
    source_time_utc: NanosecondTimestamp
    correlation_id: str = Field(min_length=1)
    forward: ExactDecimal
    rate: ExactDecimal
    quotes: tuple[LadderQuote, ...] = ()


class SpxwLadderRung(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    right: Literal["call", "put"]
    strike: ExactDecimal
    expiration: dt.date
    market_price: ExactDecimal
    implied_volatility: ImpliedVolatilityRecord
    greeks: GreeksRecord

    @model_validator(mode="after")
    def validate_rung(self) -> SpxwLadderRung:
        for record in (self.implied_volatility, self.greeks):
            if record.origin != "internal" or record.source != "ceres-quant":
                raise ValueError("ladder values must come from ceres-quant")
            if record.option_right != self.right or record.strike != self.strike:
                raise ValueError("provenance must match the rung contract")
        if self.implied_volatility.market_price != self.market_price:
            raise ValueError("market price must match the solved quote")
        if self.greeks.volatility_input != self.implied_volatility.implied_volatility:
            raise ValueError("greeks must use the solved implied volatility")
        return self


class SpxwLadderResponse(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    status: Literal["ok", "abstain"]
    reason: AbstainReason | None = None
    sentinel: SentinelName
    expiration: dt.date | None = None
    rungs: tuple[SpxwLadderRung, ...] = ()

    @model_validator(mode="after")
    def validate_response(self) -> SpxwLadderResponse:
        if self.status == "ok":
            if self.reason is not None or not self.rungs or self.expiration is None:
                raise ValueError("an ok ladder has rungs, an expiration, and no reason")
        elif self.reason is None or self.rungs or self.expiration is not None:
            raise ValueError("an abstention has a reason and no rungs")
        return self


class SpxwPlanResponse(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    status: Literal["ok", "refused"]
    reason: str | None = None
    sentinel: SentinelName
    correlation_id: str = Field(min_length=1)
    plan: AdvisoryPlan | None = None

    @model_validator(mode="after")
    def validate_response(self) -> SpxwPlanResponse:
        if self.status == "ok":
            if self.plan is None or self.reason is not None:
                raise ValueError("an ok plan response carries the plan only")
            if self.plan.size_state != "not-sized":
                raise ValueError("a published plan stays unsized")
            if self.plan.horizon != "intraday" or self.plan.dte != 0:
                raise ValueError("the SPXW plan is intraday and zero DTE")
            if self.plan.contract.root != "SPXW":
                raise ValueError("the plan contract root is SPXW")
        elif self.plan is not None or not self.reason:
            raise ValueError("a refusal carries a reason and no plan")
        return self
