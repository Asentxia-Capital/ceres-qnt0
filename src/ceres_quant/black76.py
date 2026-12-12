"""Black-76 European index option pricing with analytical Greeks.

Conventions (explicit, per plan 5.4.1):

- Forward price, discount factor, volatility, and time to expiration are
  explicit inputs; nothing is inferred from spot or rates internally.
- Time to expiration is in Act/365F years (see ``ceres_quant.models``).
- Greeks are analytical, not finite-difference. Delta is per unit of forward;
  gamma per unit of forward squared; theta is the per-Act/365F-year decay with
  the forward held fixed and the discount factor drifting at the stated rate;
  vega is per 1.00 absolute volatility; rho is per 1.00 absolute rate with the
  forward held fixed, so rho equals ``-tte_years * price``.

All public functions fail closed: missing or invalid inputs return a typed
``PricingRejection`` instead of a guessed number.

Negative rates are rejected. ``greeks_european`` also rejects a discount
factor that is not within ``DISCOUNT_CONSISTENCY_RELATIVE_TOLERANCE`` (1e-8
relative) of ``exp(-rate * tte_years)``. A computed price in
``[-PRICE_ROUNDING_TOLERANCE, 0)`` (1e-12) is clamped to 0 before validation;
a more negative computed price is rejected. This removes binary64 underflow
on deep-OTM puts without treating a genuine negative price as zero.
"""

from __future__ import annotations

import math

from .models import (
    DISCOUNT_CONSISTENCY_RELATIVE_TOLERANCE,
    NEGATIVE_RATE_DETAIL,
    PRICE_ROUNDING_TOLERANCE,
    Greeks,
    GreeksOutcome,
    OptionRight,
    PriceOutcome,
    PricingRejection,
    clamp_price_artifact,
    discount_factor_consistent,
)

_OPTION_RIGHTS = ("call", "put")


def _normal_cdf(value: float) -> float:
    return 0.5 * math.erfc(-value / math.sqrt(2.0))


def _normal_pdf(value: float) -> float:
    return math.exp(-0.5 * value * value) / math.sqrt(2.0 * math.pi)


def _validate_market_inputs(
    option_right: str,
    forward: float,
    strike: float,
    discount_factor: float,
    tte_years: float,
    volatility: float,
) -> PricingRejection | None:
    if option_right not in _OPTION_RIGHTS:
        return PricingRejection(
            reason="invalid-input",
            detail="option_right must be 'call' or 'put'",
        )
    for name, value in (
        ("forward", forward),
        ("strike", strike),
        ("discount_factor", discount_factor),
        ("tte_years", tte_years),
        ("volatility", volatility),
    ):
        if (
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or not math.isfinite(value)
        ):
            return PricingRejection(
                reason="invalid-input",
                detail=f"{name} must be a finite number",
            )
    if tte_years <= 0.0:
        return PricingRejection(
            reason="non-positive-time-to-expiry",
            detail="tte_years must be positive",
        )
    if forward <= 0.0:
        return PricingRejection(
            reason="invalid-input",
            detail="forward must be positive",
        )
    if strike <= 0.0:
        return PricingRejection(
            reason="invalid-input",
            detail="strike must be positive",
        )
    if not 0.0 < discount_factor <= 1.0:
        return PricingRejection(
            reason="invalid-input",
            detail="discount_factor must be in (0, 1]",
        )
    if volatility <= 0.0:
        return PricingRejection(
            reason="invalid-input",
            detail="volatility must be positive",
        )
    return None


def _d1_d2(
    forward: float,
    strike: float,
    tte_years: float,
    volatility: float,
) -> tuple[float, float]:
    root_t = math.sqrt(tte_years)
    vol_root_t = volatility * root_t
    if vol_root_t == 0.0 or not math.isfinite(vol_root_t):
        raise ArithmeticError("volatility term is not finite")
    ratio = forward / strike
    if ratio == 0.0 or not math.isfinite(ratio):
        raise ArithmeticError("forward/strike is outside the finite domain")
    log_moneyness = math.log(forward) - math.log(strike)
    if not math.isfinite(log_moneyness):
        raise ArithmeticError("log moneyness is not finite")
    d1 = (log_moneyness + 0.5 * volatility * vol_root_t * root_t) / vol_root_t
    return d1, d1 - vol_root_t


def _accept_price(price: float) -> float | PricingRejection:
    """Clamp a sub-tolerance negative artifact; reject a genuine negative."""
    if not math.isfinite(price):
        return PricingRejection(
            reason="invalid-input",
            detail="computed price is not finite for these inputs",
        )
    if price < -PRICE_ROUNDING_TOLERANCE:
        return PricingRejection(
            reason="invalid-input",
            detail="computed price is negative beyond rounding tolerance",
        )
    return clamp_price_artifact(price)


def _price_core(
    option_right: str,
    forward: float,
    strike: float,
    discount_factor: float,
    tte_years: float,
    volatility: float,
) -> float:
    d1, d2 = _d1_d2(forward, strike, tte_years, volatility)
    if option_right == "call":
        return discount_factor * (forward * _normal_cdf(d1) - strike * _normal_cdf(d2))
    return discount_factor * (strike * _normal_cdf(-d2) - forward * _normal_cdf(-d1))


def price_european(
    option_right: OptionRight,
    *,
    forward: float,
    strike: float,
    discount_factor: float,
    tte_years: float,
    volatility: float,
) -> PriceOutcome:
    """Black-76 price for a European-style index option (SPX/SPXW)."""
    rejection = _validate_market_inputs(
        option_right, forward, strike, discount_factor, tte_years, volatility
    )
    if rejection is not None:
        return PriceOutcome(status="rejected", rejection=rejection)
    try:
        price = _price_core(
            option_right, forward, strike, discount_factor, tte_years, volatility
        )
    except ArithmeticError:
        return PriceOutcome(
            status="rejected",
            rejection=PricingRejection(
                reason="invalid-input",
                detail="inputs too extreme for a finite computation",
            ),
        )
    accepted = _accept_price(price)
    if isinstance(accepted, PricingRejection):
        return PriceOutcome(status="rejected", rejection=accepted)
    return PriceOutcome(status="ok", price=accepted)


def greeks_european(
    option_right: OptionRight,
    *,
    forward: float,
    strike: float,
    discount_factor: float,
    rate: float,
    tte_years: float,
    volatility: float,
) -> GreeksOutcome:
    """Black-76 price and analytical Greeks for a European-style option."""
    rejection = _validate_market_inputs(
        option_right, forward, strike, discount_factor, tte_years, volatility
    )
    if rejection is not None:
        return GreeksOutcome(status="rejected", rejection=rejection)
    if (
        isinstance(rate, bool)
        or not isinstance(rate, (int, float))
        or not math.isfinite(rate)
    ):
        return GreeksOutcome(
            status="rejected",
            rejection=PricingRejection(
                reason="invalid-input",
                detail="rate must be a finite number",
            ),
        )
    if rate < 0.0:
        return GreeksOutcome(
            status="rejected",
            rejection=PricingRejection(
                reason="invalid-input",
                detail=NEGATIVE_RATE_DETAIL,
            ),
        )
    if not discount_factor_consistent(discount_factor, rate, tte_years):
        return GreeksOutcome(
            status="rejected",
            rejection=PricingRejection(
                reason="invalid-input",
                detail=(
                    "discount_factor must match exp(-rate * tte_years) within "
                    f"relative tolerance {DISCOUNT_CONSISTENCY_RELATIVE_TOLERANCE}"
                ),
            ),
        )
    try:
        d1, d2 = _d1_d2(forward, strike, tte_years, volatility)
        root_t = math.sqrt(tte_years)
        pdf_d1 = _normal_pdf(d1)
        cdf_d1 = _normal_cdf(d1)
        cdf_d2 = _normal_cdf(d2)
        if option_right == "call":
            price = discount_factor * (forward * cdf_d1 - strike * cdf_d2)
            delta = discount_factor * cdf_d1
        else:
            price = discount_factor * (
                strike * _normal_cdf(-d2) - forward * _normal_cdf(-d1)
            )
            delta = discount_factor * (cdf_d1 - 1.0)
        gamma = discount_factor * pdf_d1 / (forward * volatility * root_t)
        theta = rate * price - discount_factor * forward * pdf_d1 * volatility / (
            2.0 * root_t
        )
        vega = discount_factor * forward * pdf_d1 * root_t
        rho = -tte_years * price
    except ArithmeticError:
        return GreeksOutcome(
            status="rejected",
            rejection=PricingRejection(
                reason="invalid-input",
                detail="inputs too extreme for a finite computation",
            ),
        )
    accepted = _accept_price(price)
    if isinstance(accepted, PricingRejection):
        return GreeksOutcome(status="rejected", rejection=accepted)
    price = accepted
    rho = -tte_years * price
    theta = rate * price - discount_factor * forward * pdf_d1 * volatility / (
        2.0 * root_t
    )
    if not all(
        math.isfinite(value) for value in (price, delta, gamma, theta, vega, rho)
    ):
        return GreeksOutcome(
            status="rejected",
            rejection=PricingRejection(
                reason="invalid-input",
                detail="computed Greeks are not finite for these inputs",
            ),
        )
    return GreeksOutcome(
        status="ok",
        price=price,
        greeks=Greeks(delta=delta, gamma=gamma, theta=theta, vega=vega, rho=rho),
    )
