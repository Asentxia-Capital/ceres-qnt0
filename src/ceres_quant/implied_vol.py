"""Bounded, bracketed Brent implied-volatility solver.

The solver never returns an unbracketed or unverified root. Every rejection
carries an explicit typed reason:

- ``invalid-input``: non-finite numerics or non-positive forward, strike,
  discount factor, or solver settings.
- ``invalid-quote``: negative market price, a one-sided quote, or a market
  price outside a supplied two-sided quote.
- ``locked-or-crossed-market``: a supplied two-sided quote with bid >= ask.
- ``non-positive-time-to-expiry``: zero or negative time to expiration.
- ``arbitrage-bound-violation``: the market price lies outside the
  ``[lower, upper]`` no-arbitrage band for the contract, beyond a relative
  band tolerance of 1e-12.
- ``no-solution``: the root lies at or beyond the volatility bracket bounds,
  or the solver did not converge within ``max_iterations``.

Tolerances: the Brent residual convergence test is ``|b - a| <= xtol`` on the
volatility axis with default ``xtol = 1e-12``; the default bracket is
``[1e-6, 5.0]`` (0.0001% to 500% annualized); the default iteration cap is
100. A deterministic 32-point geometric pre-scan locates a sign-changing
sub-bracket, skipping points where the pricing model is numerically unstable
(for example a drift-dominated lattice near zero volatility). Repricing the
solved root reproduces the input price within solver tolerance by
construction of the root finder.
"""

from __future__ import annotations

import math
from collections.abc import Callable

from .binomial import crr_price
from .black76 import price_european
from .models import (
    ImpliedVolatilityOutcome,
    OptionRight,
    PricingRejection,
)

DEFAULT_VOL_LOWER = 1e-6
DEFAULT_VOL_UPPER = 5.0
DEFAULT_XTOL = 1e-12
DEFAULT_MAX_ITERATIONS = 100
DEFAULT_AMERICAN_STEPS = 200
BRACKET_GRID_POINTS = 32
_BAND_RELATIVE_TOLERANCE = 1e-12


def _brent_root(
    function: Callable[[float], float],
    lower: float,
    upper: float,
    xtol: float,
    max_iterations: int,
) -> tuple[float, int] | None:
    """Brent's method on a sign-changing bracket; None when unbracketed."""
    f_lower = function(lower)
    f_upper = function(upper)
    if not math.isfinite(f_lower) or not math.isfinite(f_upper):
        return None
    if f_lower == 0.0:
        return lower, 0
    if f_upper == 0.0:
        return upper, 0
    if (f_lower > 0.0) == (f_upper > 0.0):
        return None
    a, b = lower, upper
    fa, fb = f_lower, f_upper
    if abs(fa) < abs(fb):
        a, b = b, a
        fa, fb = fb, fa
    c, fc = a, fa
    d = a
    mflag = True
    for iteration in range(1, max_iterations + 1):
        if fa != fc and fb != fc:
            s = (
                (a * fb * fc) / ((fa - fb) * (fa - fc))
                + (b * fa * fc) / ((fb - fa) * (fb - fc))
                + (c * fa * fb) / ((fc - fa) * (fc - fb))
            )
        else:
            s = b - fb * (b - a) / (fb - fa)
        bound_low, bound_high = (3.0 * a + b) / 4.0, b
        if bound_low > bound_high:
            bound_low, bound_high = bound_high, bound_low
        if (
            not bound_low < s < bound_high
            or (mflag and abs(s - b) >= abs(b - c) / 2.0)
            or (not mflag and abs(s - b) >= abs(c - d) / 2.0)
            or (mflag and abs(b - c) < xtol)
            or (not mflag and abs(c - d) < xtol)
        ):
            s = (a + b) / 2.0
            mflag = True
        else:
            mflag = False
        fs = function(s)
        if not math.isfinite(fs):
            return None
        d = c
        c, fc = b, fb
        if fa * fs < 0.0:
            b, fb = s, fs
        else:
            a, fa = s, fs
        if abs(fa) < abs(fb):
            a, b = b, a
            fa, fb = fb, fa
        if fb == 0.0 or abs(b - a) <= xtol:
            return b, iteration
    return None


def _validate_common(
    option_right: str,
    market_price: float,
    forward_or_spot: float,
    strike: float,
    discount_factor: float,
    tte_years: float,
    bid: float | None,
    ask: float | None,
    vol_lower: float,
    vol_upper: float,
    xtol: float,
    max_iterations: int,
) -> PricingRejection | None:
    if option_right not in ("call", "put"):
        return PricingRejection(
            reason="invalid-input", detail="option_right must be 'call' or 'put'"
        )
    for name, value in (
        ("market_price", market_price),
        ("forward_or_spot", forward_or_spot),
        ("strike", strike),
        ("discount_factor", discount_factor),
        ("tte_years", tte_years),
        ("vol_lower", vol_lower),
        ("vol_upper", vol_upper),
        ("xtol", xtol),
    ):
        if (
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or not math.isfinite(value)
        ):
            return PricingRejection(
                reason="invalid-input", detail=f"{name} must be a finite number"
            )
    if tte_years <= 0.0:
        return PricingRejection(
            reason="non-positive-time-to-expiry",
            detail="tte_years must be positive",
        )
    if forward_or_spot <= 0.0 or strike <= 0.0:
        return PricingRejection(
            reason="invalid-input",
            detail="forward_or_spot and strike must be positive",
        )
    if not 0.0 < discount_factor <= 1.0:
        return PricingRejection(
            reason="invalid-input", detail="discount_factor must be in (0, 1]"
        )
    if not 0.0 < vol_lower < vol_upper:
        return PricingRejection(
            reason="invalid-input",
            detail="volatility bracket must satisfy 0 < lower < upper",
        )
    if xtol <= 0.0 or max_iterations < 1:
        return PricingRejection(
            reason="invalid-input",
            detail="xtol must be positive and max_iterations at least 1",
        )
    if market_price < 0.0:
        return PricingRejection(
            reason="invalid-quote", detail="market price cannot be negative"
        )
    if (bid is None) != (ask is None):
        return PricingRejection(
            reason="invalid-quote",
            detail="a quote validity check requires both bid and ask",
        )
    if bid is not None and ask is not None:
        for name, value in (("bid", bid), ("ask", ask)):
            if (
                isinstance(value, bool)
                or not isinstance(value, (int, float))
                or not math.isfinite(value)
            ):
                return PricingRejection(
                    reason="invalid-quote", detail=f"{name} must be a finite number"
                )
        if bid < 0.0 or ask < 0.0:
            return PricingRejection(
                reason="invalid-quote", detail="bid and ask cannot be negative"
            )
        if bid >= ask:
            return PricingRejection(
                reason="locked-or-crossed-market",
                detail="bid must be strictly below ask",
            )
        if not bid <= market_price <= ask:
            return PricingRejection(
                reason="invalid-quote",
                detail="market price lies outside the supplied two-sided quote",
            )
    return None


def _check_band(
    market_price: float, band_lower: float, band_upper: float
) -> PricingRejection | None:
    scale = max(band_upper, 1.0)
    tolerance = _BAND_RELATIVE_TOLERANCE * scale
    if market_price < band_lower - tolerance or market_price > band_upper + tolerance:
        return PricingRejection(
            reason="arbitrage-bound-violation",
            detail=(
                f"market price {market_price!r} outside no-arbitrage band "
                f"[{band_lower!r}, {band_upper!r}]"
            ),
        )
    return None


def _solve_on_bracket(
    function: Callable[[float], float],
    vol_lower: float,
    vol_upper: float,
    xtol: float,
    max_iterations: int,
) -> ImpliedVolatilityOutcome:
    grid = [
        vol_lower * (vol_upper / vol_lower) ** (index / (BRACKET_GRID_POINTS - 1))
        for index in range(BRACKET_GRID_POINTS)
    ]
    evaluated: list[tuple[float, float]] = []
    for point in grid:
        value = function(point)
        if not math.isfinite(value):
            continue
        if value == 0.0:
            if point == grid[0] or point == grid[-1]:
                return ImpliedVolatilityOutcome(
                    status="rejected",
                    rejection=PricingRejection(
                        reason="no-solution",
                        detail="solution coincides with a volatility bracket bound",
                    ),
                )
            return ImpliedVolatilityOutcome(
                status="ok", implied_volatility=point, solver_iterations=0
            )
        evaluated.append((point, value))
    if not evaluated:
        return ImpliedVolatilityOutcome(
            status="rejected",
            rejection=PricingRejection(
                reason="no-solution",
                detail="pricing failed across the volatility bracket",
            ),
        )
    bracket: tuple[float, float] | None = None
    for (point_a, value_a), (point_b, value_b) in zip(
        evaluated, evaluated[1:], strict=False
    ):
        if (value_a < 0.0) != (value_b < 0.0):
            bracket = (point_a, point_b)
            break
    if bracket is None:
        detail = (
            "solution at or below the lower volatility bound"
            if evaluated[0][1] > 0.0
            else "solution at or above the upper volatility bound"
        )
        return ImpliedVolatilityOutcome(
            status="rejected",
            rejection=PricingRejection(reason="no-solution", detail=detail),
        )
    solved = _brent_root(function, bracket[0], bracket[1], xtol, max_iterations)
    if solved is None:
        return ImpliedVolatilityOutcome(
            status="rejected",
            rejection=PricingRejection(
                reason="no-solution",
                detail="solver did not converge within max_iterations",
            ),
        )
    root, iterations = solved
    return ImpliedVolatilityOutcome(
        status="ok", implied_volatility=root, solver_iterations=iterations
    )


def solve_iv_european(
    option_right: OptionRight,
    *,
    market_price: float,
    forward: float,
    strike: float,
    discount_factor: float,
    tte_years: float,
    bid: float | None = None,
    ask: float | None = None,
    vol_lower: float = DEFAULT_VOL_LOWER,
    vol_upper: float = DEFAULT_VOL_UPPER,
    xtol: float = DEFAULT_XTOL,
    max_iterations: int = DEFAULT_MAX_ITERATIONS,
) -> ImpliedVolatilityOutcome:
    """Solve Black-76 implied volatility for a European-style index option.

    No-arbitrage band (forward measure): a call lies in
    ``[df * max(F - K, 0), df * F]`` and a put in
    ``[df * max(K - F, 0), df * K]``.
    """
    rejection = _validate_common(
        option_right,
        market_price,
        forward,
        strike,
        discount_factor,
        tte_years,
        bid,
        ask,
        vol_lower,
        vol_upper,
        xtol,
        max_iterations,
    )
    if rejection is not None:
        return ImpliedVolatilityOutcome(status="rejected", rejection=rejection)
    if option_right == "call":
        band_lower = discount_factor * max(forward - strike, 0.0)
        band_upper = discount_factor * forward
    else:
        band_lower = discount_factor * max(strike - forward, 0.0)
        band_upper = discount_factor * strike
    rejection = _check_band(market_price, band_lower, band_upper)
    if rejection is not None:
        return ImpliedVolatilityOutcome(status="rejected", rejection=rejection)

    def residual(volatility: float) -> float:
        outcome = price_european(
            option_right,
            forward=forward,
            strike=strike,
            discount_factor=discount_factor,
            tte_years=tte_years,
            volatility=volatility,
        )
        if outcome.status != "ok":
            return math.nan
        return outcome.price - market_price

    return _solve_on_bracket(residual, vol_lower, vol_upper, xtol, max_iterations)


def solve_iv_american(
    option_right: OptionRight,
    *,
    market_price: float,
    spot: float,
    strike: float,
    rate: float,
    tte_years: float,
    steps: int = DEFAULT_AMERICAN_STEPS,
    continuous_yield: float = 0.0,
    dividend_times_years: tuple[float, ...] = (),
    dividend_amounts: tuple[float, ...] = (),
    bid: float | None = None,
    ask: float | None = None,
    vol_lower: float = DEFAULT_VOL_LOWER,
    vol_upper: float = DEFAULT_VOL_UPPER,
    xtol: float = DEFAULT_XTOL,
    max_iterations: int = DEFAULT_MAX_ITERATIONS,
) -> ImpliedVolatilityOutcome:
    """Solve CRR implied volatility for an American-style ETF/equity option.

    No-arbitrage band with the escrowed spot adjustment ``S_adj`` (spot minus
    the present value of discrete dividends): a call lies in
    ``[max(S_adj * e^(-qT) - K * e^(-rT), 0), S]`` and a put in
    ``[max(K * e^(-rT) - S_adj * e^(-qT), 0), K]``.
    """
    for name, value in (("rate", rate), ("tte_years", tte_years)):
        if (
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or not math.isfinite(value)
        ):
            return ImpliedVolatilityOutcome(
                status="rejected",
                rejection=PricingRejection(
                    reason="invalid-input",
                    detail=f"{name} must be a finite number",
                ),
            )
    if tte_years <= 0.0:
        return ImpliedVolatilityOutcome(
            status="rejected",
            rejection=PricingRejection(
                reason="non-positive-time-to-expiry",
                detail="tte_years must be positive",
            ),
        )
    if rate < 0.0:
        return ImpliedVolatilityOutcome(
            status="rejected",
            rejection=PricingRejection(
                reason="invalid-input",
                detail="rate cannot be negative under the (0, 1] discount convention",
            ),
        )
    discount_factor = math.exp(-rate * tte_years)
    rejection = _validate_common(
        option_right,
        market_price,
        spot,
        strike,
        discount_factor,
        tte_years,
        bid,
        ask,
        vol_lower,
        vol_upper,
        xtol,
        max_iterations,
    )
    if rejection is not None:
        return ImpliedVolatilityOutcome(status="rejected", rejection=rejection)
    if (
        isinstance(continuous_yield, bool)
        or not isinstance(continuous_yield, (int, float))
        or not math.isfinite(continuous_yield)
        or continuous_yield < 0.0
    ):
        return ImpliedVolatilityOutcome(
            status="rejected",
            rejection=PricingRejection(
                reason="invalid-input",
                detail="continuous_yield must be a finite non-negative number",
            ),
        )
    pv_dividends = sum(
        amount * math.exp(-rate * time)
        for time, amount in zip(dividend_times_years, dividend_amounts, strict=True)
    )
    adjusted_spot = spot - pv_dividends
    if adjusted_spot <= 0.0:
        return ImpliedVolatilityOutcome(
            status="rejected",
            rejection=PricingRejection(
                reason="invalid-input",
                detail="dividend present value must leave a positive adjusted spot",
            ),
        )
    growth_spot = adjusted_spot * math.exp(-continuous_yield * tte_years)
    if option_right == "call":
        band_lower = max(growth_spot - strike * discount_factor, 0.0)
        band_upper = spot
    else:
        band_lower = max(strike * discount_factor - growth_spot, 0.0)
        band_upper = strike
    rejection = _check_band(market_price, band_lower, band_upper)
    if rejection is not None:
        return ImpliedVolatilityOutcome(status="rejected", rejection=rejection)

    def residual(volatility: float) -> float:
        outcome = crr_price(
            option_right,
            style="american",
            spot=spot,
            strike=strike,
            rate=rate,
            tte_years=tte_years,
            volatility=volatility,
            steps=steps,
            continuous_yield=continuous_yield,
            dividend_times_years=dividend_times_years,
            dividend_amounts=dividend_amounts,
        )
        if outcome.status != "ok":
            return math.nan
        return outcome.price - market_price

    return _solve_on_bracket(residual, vol_lower, vol_upper, xtol, max_iterations)
