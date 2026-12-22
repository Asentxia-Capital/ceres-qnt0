"""0DTE SPXW ladder priced only by ``ceres_quant``."""

from __future__ import annotations

import math
from collections.abc import Callable
from decimal import Decimal

from pydantic import ValidationError

from ceres_quant import (
    INTERNAL_SOURCE,
    QUANT_MODEL_VERSION,
    DividendAssumption,
    exact_from_float,
    greeks_european,
    price_european,
    solve_iv_european,
    years_between_utc_ns,
)
from ceres_quant.implied_vol import DEFAULT_XTOL
from ceres_ranking.plans import resolve_spxw_zero_dte
from ceres_registry import Registry, RegistryError, UnverifiedFactError
from ceres_registry.timeutil import source_clock_status

from .models import (
    AbstainReason,
    LadderQuote,
    LadderRequest,
    SentinelName,
    SpxwLadderResponse,
    SpxwLadderRung,
)

_SETTLEMENT = {"am": "AM", "pm": "PM"}


def _european_style() -> dict[str, str]:
    payload = {"exercise_style": "european"}
    return payload


def _abstain(sentinel: SentinelName, reason: AbstainReason) -> SpxwLadderResponse:
    return SpxwLadderResponse(status="abstain", reason=reason, sentinel=sentinel)


def _band(
    right: str, forward: float, strike: float, discount: float
) -> tuple[float, float]:
    if right == "call":
        return discount * max(forward - strike, 0.0), discount * forward
    return discount * max(strike - forward, 0.0), discount * strike


def _rung(
    quote: LadderQuote,
    *,
    request: LadderRequest,
    expiration,
    expiry_clock: int,
    settlement: str,
) -> SpxwLadderRung | None:
    tte = years_between_utc_ns(request.as_of_utc, expiry_clock)
    if tte <= 0.0 or request.forward <= 0 or request.rate < 0:
        return None
    rate = float(request.rate)
    forward = float(request.forward)
    strike = float(quote.strike)
    market = float((quote.bid + quote.ask) / 2)
    if not all(math.isfinite(item) for item in (rate, forward, strike, market)):
        return None
    discount = math.exp(-rate * tte)
    solved = solve_iv_european(
        quote.right,
        market_price=market,
        forward=forward,
        strike=strike,
        discount_factor=discount,
        tte_years=tte,
    )
    if (
        solved.status != "ok"
        or solved.implied_volatility is None
        or solved.solver_iterations is None
    ):
        return None
    priced = price_european(
        quote.right,
        forward=forward,
        strike=strike,
        discount_factor=discount,
        tte_years=tte,
        volatility=solved.implied_volatility,
    )
    greeks = greeks_european(
        quote.right,
        forward=forward,
        strike=strike,
        discount_factor=discount,
        rate=rate,
        tte_years=tte,
        volatility=solved.implied_volatility,
    )
    if (
        priced.status != "ok"
        or priced.price is None
        or greeks.status != "ok"
        or greeks.greeks is None
        or greeks.price is None
    ):
        return None
    scale = max(abs(priced.price), 1e-12)
    if abs(priced.price - greeks.price) > 1e-8 * scale:
        return None
    lower, upper = _band(quote.right, forward, strike, discount)
    stem = f"spxw-{expiration:%Y%m%d}-{quote.right}-{format(quote.strike, 'f')}"
    dividend = DividendAssumption(schema_version="1.0.0", model="none")
    shared = {
        "schema_version": "1.0.0",
        "correlation_id": request.correlation_id,
        "origin": "internal",
        "source": INTERNAL_SOURCE,
        "formula_version": QUANT_MODEL_VERSION,
        "created_time_utc": request.as_of_utc,
        "valuation_time_utc": request.as_of_utc,
        "expiry_time_utc": expiry_clock,
        "underlying_source": "caller-supplied-forward",
        "forward_source": "caller-supplied-forward",
        "rate": request.rate,
        "dividend_assumption": dividend,
        "settlement_convention": settlement,
        "day_count_convention": "act-365f",
        "timezone": "UTC",
        "tte_rule": "expiry-minus-valuation-act365f",
        "instrument_id": f"instrument:{stem}",
        "option_right": quote.right,
        "forward": request.forward,
        "strike": quote.strike,
        "discount_factor": exact_from_float(discount),
        "time_to_expiry_years": exact_from_float(tte),
        **_european_style(),
    }
    try:
        iv_record = {
            **shared,
            "record_id": f"iv:{stem}",
            "volatility_input": None,
            "market_price": exact_from_float(market),
            "band_lower": exact_from_float(lower),
            "band_upper": exact_from_float(upper),
            "implied_volatility": exact_from_float(solved.implied_volatility),
            "solver": "brent-bracketed",
            "solver_tolerance": Decimal("1E-12")
            if DEFAULT_XTOL == 1e-12
            else exact_from_float(DEFAULT_XTOL),
            "solver_iterations": solved.solver_iterations,
        }
        greek_record = {
            **shared,
            "record_id": f"greeks:{stem}",
            "volatility_input": exact_from_float(solved.implied_volatility),
            "price": exact_from_float(priced.price),
            "delta": exact_from_float(greeks.greeks.delta),
            "gamma": exact_from_float(greeks.greeks.gamma),
            "theta": exact_from_float(greeks.greeks.theta),
            "vega": exact_from_float(greeks.greeks.vega),
            "rho": exact_from_float(greeks.greeks.rho),
        }
        return SpxwLadderRung(
            right=quote.right,
            strike=quote.strike,
            expiration=expiration,
            market_price=exact_from_float(market),
            implied_volatility=iv_record,
            greeks=greek_record,
        )
    except (ValidationError, ValueError):
        return None


def build_spxw_ladder(
    request: LadderRequest,
    *,
    registry: Registry,
    clock: Callable[[], int] | None = None,
) -> SpxwLadderResponse:
    """Price a fresh GREEN 0DTE ladder, or abstain without inventing values."""
    if request.sentinel != "GREEN":
        return _abstain(request.sentinel, "sentinel-not-green")
    if request.feed == "stale":
        return _abstain(request.sentinel, "stale-feed")
    if request.feed != "fresh" or not request.quotes:
        return _abstain(request.sentinel, "feed-unavailable")
    stamps = (
        request.source_time_utc,
        *(quote.source_time_utc for quote in request.quotes),
    )
    for stamp in stamps:
        clock_status = source_clock_status(stamp, clock=clock)
        if clock_status == "stale-feed" or clock_status == "clock-skew":
            return _abstain(request.sentinel, clock_status)
    found = resolve_spxw_zero_dte(registry, request.as_of_utc)
    if isinstance(found, str):
        reason: AbstainReason = (
            found
            if found in {"calendar-unavailable", "not-zero-dte", "session-closed"}
            else "calendar-unavailable"
        )
        return _abstain(request.sentinel, reason)
    day, expiry_clock = found
    try:
        timing = registry.settlement_timing("SPXW", request.as_of_utc)
    except (RegistryError, UnverifiedFactError):
        return _abstain(request.sentinel, "calendar-unavailable")
    settlement = _SETTLEMENT.get(timing)
    if settlement is None:
        return _abstain(request.sentinel, "calendar-unavailable")
    rungs = tuple(
        rung
        for quote in request.quotes
        if (
            rung := _rung(
                quote,
                request=request,
                expiration=day,
                expiry_clock=expiry_clock,
                settlement=settlement,
            )
        )
        is not None
    )
    if not rungs:
        return _abstain(request.sentinel, "quant-rejected")
    return SpxwLadderResponse(
        status="ok",
        sentinel=request.sentinel,
        expiration=day,
        rungs=rungs,
    )
