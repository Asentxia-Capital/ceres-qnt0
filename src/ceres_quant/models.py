"""Versioned provenance records, typed outcomes, and shared conventions.

Computation boundaries return plain IEEE-754 floats inside typed outcome
records. Wire records embed numbers only through :func:`exact_from_float`,
which rejects non-finite values, so a Greek or implied-volatility record can
never carry NaN or infinity. Every record is immutable and forbids extra
fields.

Conventions (all explicit, none inferred):

- Day-count: Act/365F; one year is exactly 365 days of 86,400 seconds.
- Timezone: UTC; wall-clock timestamps are int64 nanoseconds, matching the
  canonical contract conventions in ``ceres_contracts.contracts``.
- Time-to-expiration rule: ``(expiry_time_utc - valuation_time_utc)`` in
  nanoseconds divided by the Act/365F year length.
- Negative-rate policy: a negative rate is invalid everywhere it is an input.
  Discount factors must stay in ``(0, 1]``, which is the same policy: a
  negative rate would require a discount factor above 1.
- Price-rounding policy: a computed price in
  ``[-PRICE_ROUNDING_TOLERANCE, 0)`` is a binary64 artifact and clamps to 0.
  A more negative computed price is rejected, not clamped.
- Discount consistency: when both a rate and a discount factor are inputs,
  the discount factor must match ``exp(-rate * time_to_expiry_years)`` within
  ``DISCOUNT_CONSISTENCY_RELATIVE_TOLERANCE``.
"""

from __future__ import annotations

import math
from decimal import Decimal
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from ceres_contracts.contracts import (
    CeresBaseModel,
    ExactDecimal,
    NanosecondTimestamp,
    NonNegativeInteger,
    VersionedIdentifier,
    absolute_end_json_schema,
)

QUANT_MODEL_VERSION = "quant:1"
DAY_COUNT_ACT_365F = "act-365f"
TTE_RULE = "expiry-minus-valuation-act365f"
UTC_TIMEZONE = "UTC"
NS_PER_YEAR_ACT_365F = 31_536_000_000_000_000
INTERNAL_SOURCE = "ceres-quant"
# Deep-OTM puts can underflow to about -1e-320. 1e-12 is far above that
# artifact and far below a tradable tick, so only sub-tolerance negatives clamp.
PRICE_ROUNDING_TOLERANCE = 1e-12
# 1e-8 relative absorbs a float round-trip of exp(-rate * T) and rejects a
# mismatched pair such as discount_factor=1 with rate=0.05.
DISCOUNT_CONSISTENCY_RELATIVE_TOLERANCE = 1e-8
NEGATIVE_RATE_DETAIL = "rate cannot be negative; discount factors must stay in (0, 1]"

QuantModelVersion = Annotated[
    str,
    Field(pattern=r"^quant:[0-9]+\z"),
    absolute_end_json_schema(r"^quant:[0-9]+\z"),
]
OptionRight = Literal["call", "put"]
OptionStyle = Literal["american", "european"]
SettlementConvention = Literal["AM", "PM"]
RejectionReason = Literal[
    "invalid-input",
    "invalid-quote",
    "locked-or-crossed-market",
    "arbitrage-bound-violation",
    "non-positive-time-to-expiry",
    "no-solution",
]


def exact_from_float(value: float) -> Decimal:
    """Convert a finite float to an exact Decimal for wire records."""
    if isinstance(value, bool) or not math.isfinite(value):
        raise ValueError("wire numeric values must be finite")
    return Decimal(repr(value))


def years_between_utc_ns(start_time_utc: int, end_time_utc: int) -> float:
    """Act/365F years between two UTC int64-nanosecond timestamps."""
    return (end_time_utc - start_time_utc) / NS_PER_YEAR_ACT_365F


def clamp_price_artifact(price: float) -> float:
    """Clamp only a sub-tolerance negative rounding artifact to zero."""
    if -PRICE_ROUNDING_TOLERANCE <= price < 0.0:
        return 0.0
    return price


def discount_factor_consistent(
    discount_factor: float, rate: float, tte_years: float
) -> bool:
    """True when discount_factor matches exp(-rate * tte) within tolerance."""
    expected = math.exp(-rate * tte_years)
    if not math.isfinite(expected) or expected == 0.0:
        return False
    return abs(
        discount_factor - expected
    ) <= DISCOUNT_CONSISTENCY_RELATIVE_TOLERANCE * abs(expected)


class QuantModel(BaseModel):
    """Internal computation record base: immutable, no extra fields."""

    model_config = ConfigDict(extra="forbid", frozen=True)


class PricingRejection(QuantModel):
    """Typed fail-closed reason a pricing, Greek, or IV result is unavailable."""

    reason: RejectionReason
    detail: str = Field(min_length=1)


class Greeks(QuantModel):
    """Analytical first-order sensitivities plus gamma.

    Theta is per Act/365F year, vega is per 1.00 absolute volatility, and rho
    is per 1.00 absolute rate with the forward held fixed.
    """

    delta: float
    gamma: float
    theta: float
    vega: float
    rho: float

    @model_validator(mode="after")
    def validate_finite(self) -> Greeks:
        for name in ("delta", "gamma", "theta", "vega", "rho"):
            if not math.isfinite(getattr(self, name)):
                raise ValueError(f"{name} must be finite")
        return self


class PriceOutcome(QuantModel):
    """Result of a deterministic pricing call: exactly one of price/rejection."""

    status: Literal["ok", "rejected"]
    price: float | None = None
    rejection: PricingRejection | None = None

    @model_validator(mode="after")
    def validate_consistency(self) -> PriceOutcome:
        if self.status == "ok":
            if self.price is None or self.rejection is not None:
                raise ValueError("ok outcome requires a price and no rejection")
            if not math.isfinite(self.price) or self.price < 0.0:
                raise ValueError("price must be finite and non-negative")
        elif self.rejection is None or self.price is not None:
            raise ValueError("rejected outcome requires a rejection and no price")
        return self


class GreeksOutcome(QuantModel):
    """Result of a pricing-plus-Greeks call: values or a typed rejection."""

    status: Literal["ok", "rejected"]
    price: float | None = None
    greeks: Greeks | None = None
    rejection: PricingRejection | None = None

    @model_validator(mode="after")
    def validate_consistency(self) -> GreeksOutcome:
        if self.status == "ok":
            if self.price is None or self.greeks is None or self.rejection is not None:
                raise ValueError("ok outcome requires price, greeks, no rejection")
            if not math.isfinite(self.price) or self.price < 0.0:
                raise ValueError("price must be finite and non-negative")
        elif (
            self.rejection is None or self.price is not None or self.greeks is not None
        ):
            raise ValueError("rejected outcome requires only a rejection")
        return self


class ImpliedVolatilityOutcome(QuantModel):
    """Result of an implied-volatility solve: a root or a typed rejection."""

    status: Literal["ok", "rejected"]
    implied_volatility: float | None = None
    solver_iterations: int | None = None
    rejection: PricingRejection | None = None

    @model_validator(mode="after")
    def validate_consistency(self) -> ImpliedVolatilityOutcome:
        if self.status == "ok":
            if (
                self.implied_volatility is None
                or self.solver_iterations is None
                or self.rejection is not None
            ):
                raise ValueError("ok outcome requires a root and iteration count")
            if (
                not math.isfinite(self.implied_volatility)
                or self.implied_volatility <= 0.0
            ):
                raise ValueError("implied volatility must be finite and positive")
            if self.solver_iterations < 0:
                raise ValueError("solver_iterations cannot be negative")
        elif (
            self.rejection is None
            or self.implied_volatility is not None
            or self.solver_iterations is not None
        ):
            raise ValueError("rejected outcome requires only a rejection")
        return self


class DividendAssumption(CeresBaseModel):
    """Explicit dividend model carried by every Greek and IV record.

    ``none`` declares no dividends. ``continuous-yield`` carries a single
    non-negative annualized yield. ``discrete-escrowed`` carries ascending
    ex times in Act/365F years with matching non-negative cash amounts.
    """

    model: Literal["none", "continuous-yield", "discrete-escrowed"]
    continuous_yield: ExactDecimal | None = None
    discrete_times_years: tuple[ExactDecimal, ...] = ()
    discrete_amounts: tuple[ExactDecimal, ...] = ()

    @model_validator(mode="after")
    def validate_consistency(self) -> DividendAssumption:
        if self.model == "none":
            if (
                self.continuous_yield is not None
                or self.discrete_times_years
                or self.discrete_amounts
            ):
                raise ValueError("no-dividend model cannot carry dividend fields")
        elif self.model == "continuous-yield":
            if self.continuous_yield is None or self.continuous_yield < 0:
                raise ValueError("continuous-yield model requires a non-negative yield")
            if self.discrete_times_years or self.discrete_amounts:
                raise ValueError("continuous-yield model cannot carry discrete amounts")
        else:
            if not self.discrete_times_years:
                raise ValueError("discrete-escrowed model requires at least one time")
            if len(self.discrete_times_years) != len(self.discrete_amounts):
                raise ValueError("discrete times and amounts must have equal length")
            if any(time <= 0 for time in self.discrete_times_years):
                raise ValueError("discrete dividend times must be positive")
            if any(amount < 0 for amount in self.discrete_amounts):
                raise ValueError("discrete dividend amounts cannot be negative")
            if tuple(sorted(self.discrete_times_years)) != self.discrete_times_years:
                raise ValueError("discrete dividend times must be ascending")
        return self


class QuantProvenance(CeresBaseModel):
    """Shared provenance for versioned Greek and implied-volatility records."""

    record_id: VersionedIdentifier
    correlation_id: str = Field(min_length=1)
    origin: Literal["vendor", "internal"]
    source: str = Field(min_length=1)
    formula_version: QuantModelVersion
    created_time_utc: NanosecondTimestamp
    valuation_time_utc: NanosecondTimestamp
    expiry_time_utc: NanosecondTimestamp
    underlying_source: str = Field(min_length=1)
    forward_source: str = Field(min_length=1)
    rate: ExactDecimal
    volatility_input: ExactDecimal | None = None
    dividend_assumption: DividendAssumption
    exercise_style: OptionStyle
    settlement_convention: SettlementConvention
    day_count_convention: Literal["act-365f"]
    timezone: Literal["UTC"]
    tte_rule: Literal["expiry-minus-valuation-act365f"]

    @model_validator(mode="after")
    def validate_times(self) -> QuantProvenance:
        if self.valuation_time_utc >= self.expiry_time_utc:
            raise ValueError("valuation_time_utc must precede expiry_time_utc")
        if self.created_time_utc < self.valuation_time_utc:
            raise ValueError("created_time_utc cannot precede valuation_time_utc")
        if self.rate < 0:
            raise ValueError(NEGATIVE_RATE_DETAIL)
        return self


class GreeksRecord(QuantProvenance):
    """Versioned, immutable record of a price and analytical Greeks."""

    instrument_id: VersionedIdentifier
    option_right: OptionRight
    forward: ExactDecimal
    strike: ExactDecimal
    discount_factor: ExactDecimal
    time_to_expiry_years: ExactDecimal
    price: ExactDecimal
    delta: ExactDecimal
    gamma: ExactDecimal
    theta: ExactDecimal
    vega: ExactDecimal
    rho: ExactDecimal

    @model_validator(mode="after")
    def validate_priced_inputs(self) -> GreeksRecord:
        if self.volatility_input is None or self.volatility_input <= 0:
            raise ValueError("a Greeks record requires a positive volatility input")
        if self.forward <= 0 or self.strike <= 0:
            raise ValueError("forward and strike must be positive")
        if not (0 < self.discount_factor <= 1):
            raise ValueError("discount_factor must be in (0, 1]")
        if self.time_to_expiry_years <= 0:
            raise ValueError("time_to_expiry_years must be positive")
        if self.price < 0:
            raise ValueError("price cannot be negative")
        return self


class ImpliedVolatilityRecord(QuantProvenance):
    """Versioned, immutable record of a solved implied volatility."""

    instrument_id: VersionedIdentifier
    option_right: OptionRight
    forward: ExactDecimal
    strike: ExactDecimal
    discount_factor: ExactDecimal
    time_to_expiry_years: ExactDecimal
    market_price: ExactDecimal
    band_lower: ExactDecimal
    band_upper: ExactDecimal
    implied_volatility: ExactDecimal
    solver: Literal["brent-bracketed"]
    solver_tolerance: ExactDecimal
    solver_iterations: NonNegativeInteger

    @model_validator(mode="after")
    def validate_solution(self) -> ImpliedVolatilityRecord:
        if self.volatility_input is not None:
            raise ValueError("an IV record carries no separate volatility input")
        if self.implied_volatility <= 0:
            raise ValueError("implied_volatility must be positive")
        if self.solver_tolerance <= 0:
            raise ValueError("solver_tolerance must be positive")
        if not (0 <= self.band_lower <= self.band_upper):
            raise ValueError("no-arbitrage band must be ordered and non-negative")
        if not (self.band_lower <= self.market_price <= self.band_upper):
            raise ValueError("market_price must lie inside the no-arbitrage band")
        return self


QUANT_MODELS = (
    GreeksRecord,
    ImpliedVolatilityRecord,
)
