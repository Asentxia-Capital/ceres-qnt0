"""Typed, read-only access to registry facts, quant outcomes, and Sentinel gates."""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable
from dataclasses import dataclass
from decimal import Decimal
from types import MappingProxyType
from typing import Literal, Self

from pydantic import model_validator

from ceres_contracts.contracts import CeresBaseModel
from ceres_features.models import FeatureStatus
from ceres_quant import (
    GreeksOutcome,
    ImpliedVolatilityOutcome,
    PriceOutcome,
    PricingRejection,
    greeks_european,
    price_european,
    solve_iv_european,
    years_between_utc_ns,
)
from ceres_registry import Registry, RegistryError, ResolvedCalendar, ResolvedInstrument
from ceres_registry.resolve import exchange_open
from ceres_sentinel.models import SentinelEvaluation, SentinelGate

PRICING_MODEL_MAPPING_VERSION = "feature-pricing:1"
PRICING_MODEL_BY_SYMBOL = MappingProxyType(
    {
        "SPX": "black76-forward",
        "SPXW": "black76-forward",
        "XSP": "black76-forward",
    }
)
INDEX_LEVEL_SYMBOLS = ("SPX", "XSP", "VIX", "VIX1D", "VIX9D", "VIX3M")


class BindingResult[T](CeresBaseModel):
    """Concrete parameter types survive canonical JSON cache copies."""

    schema_version: Literal["1.0.0"] = "1.0.0"
    status: FeatureStatus
    value: T | None = None
    reason_codes: tuple[str, ...] = ()
    rejection: PricingRejection | None = None

    @classmethod
    def refused(
        cls,
        status: FeatureStatus,
        *reasons: str,
        rejection: PricingRejection | None = None,
    ) -> Self:
        return cls(
            status=status, reason_codes=tuple(sorted(set(reasons))), rejection=rejection
        )

    @model_validator(mode="after")
    def validate_result(self) -> BindingResult[T]:
        if self.reason_codes != tuple(sorted(set(self.reason_codes))):
            raise ValueError("reason codes must be sorted and unique")
        if any(not code for code in self.reason_codes):
            raise ValueError("reason codes must be nonempty")
        if self.status in {"OK", "DEGRADED"}:
            if self.value is None or self.rejection is not None:
                raise ValueError("usable results need a value and no rejection")
            if self.status == "DEGRADED" and not self.reason_codes:
                raise ValueError("degraded results need a reason")
        elif self.value is not None or not self.reason_codes:
            raise ValueError("refused results need reasons and no value")
        return self


def refused(
    status: FeatureStatus, *reasons: str, rejection: PricingRejection | None = None
) -> BindingResult[bool]:
    return BindingResult[bool].refused(status, *reasons, rejection=rejection)


def valid_timestamp(value: object) -> bool:
    return type(value) is int and 0 <= value < 2**63


def sentinel_permits_analysis(status: str, certainty: Decimal) -> bool:
    return (
        status in {"GREEN", "AMBER"}
        and isinstance(certainty, Decimal)
        and certainty.is_finite()
        and Decimal(0) < certainty <= Decimal(1)
        and (status != "AMBER" or certainty < Decimal(1))
    )


def _registry_result[T](
    call: Callable[[], T], model: type[BindingResult[T]]
) -> BindingResult[T]:
    try:
        return model(status="OK", value=call())
    except RegistryError:
        return model.refused("INSUFFICIENT_DATA", "REGISTRY_UNAVAILABLE")


def _quant_result[T: (PriceOutcome, GreeksOutcome, ImpliedVolatilityOutcome)](
    outcome: T,
    model: type[BindingResult[T]],
) -> BindingResult[T]:
    if outcome.status == "rejected":
        return model.refused(
            "INSUFFICIENT_DATA",
            "QUANT_REJECTED",
            outcome.rejection.reason,
            rejection=outcome.rejection,
        )
    return model(status="OK", value=outcome)


@dataclass(frozen=True)
class FeatureBindings:
    registry: Registry

    def __post_init__(self) -> None:
        if not isinstance(self.registry, Registry):
            raise TypeError("bindings require a loaded Registry")

    def instrument(
        self, symbol: str, as_of_utc: int
    ) -> BindingResult[ResolvedInstrument]:
        return _registry_result(
            lambda: self.registry.select_instrument(symbol, as_of_utc),
            BindingResult[ResolvedInstrument],
        )

    def calendar(self, symbol: str, as_of_utc: int) -> BindingResult[ResolvedCalendar]:
        def resolve() -> ResolvedCalendar:
            instrument = self.registry.select_instrument(symbol, as_of_utc)
            series = instrument.document.session_calendar_series
            if series is None:
                raise RegistryError("calendar unavailable")
            return self.registry.select_calendar(series, as_of_utc)

        return _registry_result(resolve, BindingResult[ResolvedCalendar])

    def session_at(self, symbol: str, as_of_utc: int) -> BindingResult[str]:
        return _registry_result(
            lambda: self.registry.session_at(symbol, as_of_utc), BindingResult[str]
        )

    def is_session_open(
        self, symbol: str, kind: str, as_of_utc: int
    ) -> BindingResult[bool]:
        return _registry_result(
            lambda: self.registry.is_session_open(symbol, kind, as_of_utc),
            BindingResult[bool],
        )

    def exchange_open(
        self, symbol: str, day: dt.date, as_of_utc: int
    ) -> BindingResult[bool]:
        calendar = self.calendar(symbol, as_of_utc)
        if calendar.value is None:
            return refused("INSUFFICIENT_DATA", *calendar.reason_codes)
        return _registry_result(
            lambda: exchange_open(calendar.value.document, day), BindingResult[bool]
        )

    def is_expiration(
        self, symbol: str, day: dt.date, as_of_utc: int
    ) -> BindingResult[bool]:
        return _registry_result(
            lambda: self.registry.is_expiration(symbol, as_of_utc, day),
            BindingResult[bool],
        )

    def last_trading_end_utc(
        self, symbol: str, day: dt.date, as_of_utc: int
    ) -> BindingResult[int]:
        return _registry_result(
            lambda: self.registry.last_trading_end_utc(symbol, as_of_utc, day),
            BindingResult[int],
        )

    def multiplier(self, symbol: str, as_of_utc: int) -> BindingResult[Decimal]:
        return _registry_result(
            lambda: self.registry.multiplier(symbol, as_of_utc), BindingResult[Decimal]
        )

    @staticmethod
    def years_to_expiry(
        valuation_time_utc: int, expiry_time_utc: int
    ) -> BindingResult[float]:
        if not valid_timestamp(valuation_time_utc) or not valid_timestamp(
            expiry_time_utc
        ):
            return BindingResult[float].refused(
                "INSUFFICIENT_DATA", "INVALID_TIMESTAMP"
            )
        if expiry_time_utc <= valuation_time_utc:
            return BindingResult[float].refused("INSUFFICIENT_DATA", "NON_POSITIVE_TTE")
        return BindingResult[float](
            status="OK", value=years_between_utc_ns(valuation_time_utc, expiry_time_utc)
        )

    @staticmethod
    def price(
        symbol: str,
        option_right: Literal["call", "put"],
        *,
        forward: float,
        strike: float,
        discount_factor: float,
        tte_years: float,
        volatility: float,
    ) -> BindingResult[PriceOutcome]:
        if symbol not in PRICING_MODEL_BY_SYMBOL:
            return BindingResult[PriceOutcome].refused(
                "UNSUPPORTED_INSTRUMENT", "PRICING_MODEL_UNAVAILABLE"
            )
        return _quant_result(
            price_european(
                option_right,
                forward=forward,
                strike=strike,
                discount_factor=discount_factor,
                tte_years=tte_years,
                volatility=volatility,
            ),
            BindingResult[PriceOutcome],
        )

    @staticmethod
    def greeks(
        symbol: str,
        option_right: Literal["call", "put"],
        *,
        forward: float,
        strike: float,
        discount_factor: float,
        rate: float,
        tte_years: float,
        volatility: float,
    ) -> BindingResult[GreeksOutcome]:
        if symbol not in PRICING_MODEL_BY_SYMBOL:
            return BindingResult[GreeksOutcome].refused(
                "UNSUPPORTED_INSTRUMENT", "PRICING_MODEL_UNAVAILABLE"
            )
        return _quant_result(
            greeks_european(
                option_right,
                forward=forward,
                strike=strike,
                discount_factor=discount_factor,
                rate=rate,
                tte_years=tte_years,
                volatility=volatility,
            ),
            BindingResult[GreeksOutcome],
        )

    @staticmethod
    def implied_volatility(
        symbol: str,
        option_right: Literal["call", "put"],
        *,
        market_price: float,
        forward: float,
        strike: float,
        discount_factor: float,
        tte_years: float,
        bid: float | None = None,
        ask: float | None = None,
    ) -> BindingResult[ImpliedVolatilityOutcome]:
        if symbol not in PRICING_MODEL_BY_SYMBOL:
            return BindingResult[ImpliedVolatilityOutcome].refused(
                "UNSUPPORTED_INSTRUMENT", "PRICING_MODEL_UNAVAILABLE"
            )
        return _quant_result(
            solve_iv_european(
                option_right,
                market_price=market_price,
                forward=forward,
                strike=strike,
                discount_factor=discount_factor,
                tte_years=tte_years,
                bid=bid,
                ask=ask,
            ),
            BindingResult[ImpliedVolatilityOutcome],
        )

    @staticmethod
    def sentinel_gate(
        value: SentinelEvaluation | SentinelGate | None,
    ) -> BindingResult[SentinelGate]:
        if isinstance(value, SentinelEvaluation):
            value = value.gate
        if not isinstance(value, SentinelGate):
            return BindingResult[SentinelGate].refused(
                "SENTINEL_ABSTAIN", "SENTINEL_MISSING"
            )
        try:
            gate = SentinelGate.model_validate(value.model_dump())
        except ValueError:
            return BindingResult[SentinelGate].refused(
                "SENTINEL_ABSTAIN", "SENTINEL_INVALID"
            )
        if (
            gate.effective_status != gate.status
            or gate.analysis_permitted is not True
            or not sentinel_permits_analysis(gate.status, gate.certainty_multiplier)
        ):
            return BindingResult[SentinelGate].refused(
                "SENTINEL_ABSTAIN", "SENTINEL_NOT_PERMITTED", *gate.limitation_codes
            )
        status = "DEGRADED" if gate.status == "AMBER" else "OK"
        reasons = (
            tuple(sorted(set(("SENTINEL_AMBER", *gate.limitation_codes))))
            if status == "DEGRADED"
            else ()
        )
        return BindingResult[SentinelGate](
            status=status, value=gate, reason_codes=reasons
        )
