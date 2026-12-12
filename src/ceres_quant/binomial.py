"""Cox-Ross-Rubinstein binomial pricing for American- and European-style options.

American-style ETF/equity options (SPY/QQQ/equities) are priced on a lattice
that compares continuation value with intrinsic value at every node, so the
American price is never below the corresponding European price up to
floating-point rounding. European assumptions are never applied silently:
``style`` is a required keyword input.

Dividend handling:

- ``continuous_yield`` models a proportional annualized yield.
- ``dividend_times_years``/``dividend_amounts`` model discrete cash amounts
  with the escrowed approach: the present value of all dividends is separated
  from the spot, the lattice evolves the remaining risky component, and each
  node adds back the present value of dividends whose ex time is strictly
  after the node time. A dividend whose ex time coincides exactly with a node
  time is treated as already detached at that node.

All public functions fail closed with a typed ``PricingRejection``.

Negative rates are rejected, matching Black-76 and the implied-volatility
solver. A negative rate is not representable under the ``(0, 1]`` discount
convention.
"""

from __future__ import annotations

import math

from .models import (
    NEGATIVE_RATE_DETAIL,
    OptionRight,
    OptionStyle,
    PriceOutcome,
    PricingRejection,
)

MAX_CRR_STEPS = 10_000


def _validate_inputs(
    option_right: str,
    style: str,
    spot: float,
    strike: float,
    rate: float,
    tte_years: float,
    volatility: float,
    steps: int,
    continuous_yield: float,
    dividend_times_years: tuple[float, ...],
    dividend_amounts: tuple[float, ...],
) -> PricingRejection | None:
    if option_right not in ("call", "put"):
        return PricingRejection(
            reason="invalid-input", detail="option_right must be 'call' or 'put'"
        )
    if style not in ("american", "european"):
        return PricingRejection(
            reason="invalid-input", detail="style must be 'american' or 'european'"
        )
    for name, value in (
        ("spot", spot),
        ("strike", strike),
        ("rate", rate),
        ("tte_years", tte_years),
        ("volatility", volatility),
        ("continuous_yield", continuous_yield),
    ):
        if (
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or not math.isfinite(value)
        ):
            return PricingRejection(
                reason="invalid-input", detail=f"{name} must be a finite number"
            )
    if isinstance(steps, bool) or not isinstance(steps, int):
        return PricingRejection(
            reason="invalid-input", detail="steps must be an integer"
        )
    if tte_years <= 0.0:
        return PricingRejection(
            reason="non-positive-time-to-expiry",
            detail="tte_years must be positive",
        )
    if spot <= 0.0:
        return PricingRejection(reason="invalid-input", detail="spot must be positive")
    if strike <= 0.0:
        return PricingRejection(
            reason="invalid-input", detail="strike must be positive"
        )
    if volatility <= 0.0:
        return PricingRejection(
            reason="invalid-input", detail="volatility must be positive"
        )
    if continuous_yield < 0.0:
        return PricingRejection(
            reason="invalid-input", detail="continuous_yield cannot be negative"
        )
    if rate < 0.0:
        return PricingRejection(reason="invalid-input", detail=NEGATIVE_RATE_DETAIL)
    if not 1 <= steps <= MAX_CRR_STEPS:
        return PricingRejection(
            reason="invalid-input",
            detail=f"steps must be between 1 and {MAX_CRR_STEPS}",
        )
    if len(dividend_times_years) != len(dividend_amounts):
        return PricingRejection(
            reason="invalid-input",
            detail="dividend times and amounts must have equal length",
        )
    previous = 0.0
    for time, amount in zip(dividend_times_years, dividend_amounts, strict=True):
        if (
            isinstance(time, bool)
            or isinstance(amount, bool)
            or not isinstance(time, (int, float))
            or not isinstance(amount, (int, float))
            or not math.isfinite(time)
            or not math.isfinite(amount)
        ):
            return PricingRejection(
                reason="invalid-input",
                detail="dividend times and amounts must be finite numbers",
            )
        if time <= previous or time > tte_years:
            return PricingRejection(
                reason="invalid-input",
                detail="dividend times must be ascending within (0, tte_years]",
            )
        if amount < 0.0:
            return PricingRejection(
                reason="invalid-input", detail="dividend amounts cannot be negative"
            )
        previous = time
    return None


def _payoff(option_right: str, spot: float, strike: float) -> float:
    if option_right == "call":
        return max(spot - strike, 0.0)
    return max(strike - spot, 0.0)


def crr_price(
    option_right: OptionRight,
    *,
    style: OptionStyle,
    spot: float,
    strike: float,
    rate: float,
    tte_years: float,
    volatility: float,
    steps: int,
    continuous_yield: float = 0.0,
    dividend_times_years: tuple[float, ...] = (),
    dividend_amounts: tuple[float, ...] = (),
) -> PriceOutcome:
    """CRR binomial price for an American- or European-style option."""
    rejection = _validate_inputs(
        option_right,
        style,
        spot,
        strike,
        rate,
        tte_years,
        volatility,
        steps,
        continuous_yield,
        dividend_times_years,
        dividend_amounts,
    )
    if rejection is not None:
        return PriceOutcome(status="rejected", rejection=rejection)

    pv_all = sum(
        amount * math.exp(-rate * time)
        for time, amount in zip(dividend_times_years, dividend_amounts, strict=True)
    )
    risky_spot = spot - pv_all
    if risky_spot <= 0.0:
        return PriceOutcome(
            status="rejected",
            rejection=PricingRejection(
                reason="invalid-input",
                detail="dividend present value must leave a positive risky spot",
            ),
        )

    try:
        return _crr_core(
            option_right,
            american=style == "american",
            risky_spot=risky_spot,
            strike=strike,
            rate=rate,
            tte_years=tte_years,
            volatility=volatility,
            steps=steps,
            continuous_yield=continuous_yield,
            dividend_times_years=dividend_times_years,
            dividend_amounts=dividend_amounts,
        )
    except ArithmeticError:
        return PriceOutcome(
            status="rejected",
            rejection=PricingRejection(
                reason="invalid-input",
                detail="inputs too extreme for a finite lattice computation",
            ),
        )


def _crr_core(
    option_right: str,
    *,
    american: bool,
    risky_spot: float,
    strike: float,
    rate: float,
    tte_years: float,
    volatility: float,
    steps: int,
    continuous_yield: float,
    dividend_times_years: tuple[float, ...],
    dividend_amounts: tuple[float, ...],
) -> PriceOutcome:
    dt = tte_years / steps
    up = math.exp(volatility * math.sqrt(dt))
    down = 1.0 / up
    growth = math.exp((rate - continuous_yield) * dt)
    probability = (growth - down) / (up - down)
    if not 0.0 <= probability <= 1.0:
        return PriceOutcome(
            status="rejected",
            rejection=PricingRejection(
                reason="invalid-input",
                detail="lattice probability outside [0, 1]; increase steps",
            ),
        )
    discount = math.exp(-rate * dt)

    pv_remaining_after = []
    for index in range(steps + 1):
        node_time = index * dt
        pv_remaining_after.append(
            sum(
                amount * math.exp(-rate * (time - node_time))
                for time, amount in zip(
                    dividend_times_years, dividend_amounts, strict=True
                )
                if time > node_time
            )
        )

    values = [
        _payoff(
            option_right,
            risky_spot * up**level * down ** (steps - level),
            strike,
        )
        for level in range(steps + 1)
    ]
    for index in range(steps - 1, -1, -1):
        pv_remaining = pv_remaining_after[index]
        next_values = []
        for level in range(index + 1):
            continuation = discount * (
                probability * values[level + 1] + (1.0 - probability) * values[level]
            )
            if american:
                node_spot = (
                    risky_spot * up**level * down ** (index - level) + pv_remaining
                )
                continuation = max(
                    continuation, _payoff(option_right, node_spot, strike)
                )
            next_values.append(continuation)
        values = next_values
    if not math.isfinite(values[0]):
        return PriceOutcome(
            status="rejected",
            rejection=PricingRejection(
                reason="invalid-input",
                detail="computed lattice price is not finite for these inputs",
            ),
        )
    return PriceOutcome(status="ok", price=values[0])
