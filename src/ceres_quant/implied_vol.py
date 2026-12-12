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
  the solver did not converge within ``max_iterations``, a candidate root
  does not reprice the quote within ``IV_REPRICE_RELATIVE_TOLERANCE``, or
  the quote is not unique because the price is flat across a
  ``FLAT_VEGA_RELATIVE_STEP`` volatility probe (zero sensitivity, including
  an American price stuck at 0 or intrinsic).

Tolerances: the Brent bracket test is ``|b - a| <= xtol`` on the volatility
axis with default ``xtol = 1e-12``; the default bracket is ``[1e-6, 5.0]``
(0.0001% to 500% annualized); the default iteration cap is 100. A root is
``ok`` only after ``_reprice_matches`` and ``_quote_is_identifiable``. The
price residual must be within ``IV_REPRICE_RELATIVE_TOLERANCE`` (1e-8
relative to the market price), or exactly zero when the quote is zero, and a
1% volatility probe on each side must miss that quote. A flat match is
``no-solution``, the same fail-closed outcome as a European quote identified
only at a bracket bound. A volatility bracket that collapses without meeting
the reprice check is also ``no-solution``. A deterministic 32-point geometric
pre-scan locates a sign-changing sub-bracket. Non-finite lattice samples
are not skipped across a possible root: the invalid-to-valid boundary is
refined before concluding there is no sign change.

A zero or non-finite secant or inverse-quadratic denominator falls back to
bisection instead of raising. ``max_iterations`` must be an ``int`` of at
least 1; ``bool`` is not an integer here. Negative rates are rejected.
American quotes below the intrinsic lower bound are
``arbitrage-bound-violation``. Invalid steps or dividends are
``invalid-input``, not ``no-solution``.
"""

from __future__ import annotations

import math
from collections.abc import Callable

from .binomial import MAX_CRR_STEPS, crr_price
from .black76 import price_european
from .models import (
    NEGATIVE_RATE_DETAIL,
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
IV_REPRICE_RELATIVE_TOLERANCE = 1e-8
# 1% of the candidate vol. Wider than lattice noise, narrower than the flat
# American intrinsic/zero plateaus that otherwise look like an interior root.
FLAT_VEGA_RELATIVE_STEP = 0.01


def _brent_interpolant(
    a: float, b: float, c: float, fa: float, fb: float, fc: float
) -> float | None:
    """Inverse-quadratic or secant step; None when a denominator is unsafe."""
    try:
        if fa != fc and fb != fc:
            denom_a = (fa - fb) * (fa - fc)
            denom_b = (fb - fa) * (fb - fc)
            denom_c = (fc - fa) * (fc - fb)
            if denom_a == 0.0 or denom_b == 0.0 or denom_c == 0.0:
                return None
            step = (
                (a * fb * fc) / denom_a
                + (b * fa * fc) / denom_b
                + (c * fa * fb) / denom_c
            )
        else:
            denom = fb - fa
            if denom == 0.0:
                return None
            step = b - fb * (b - a) / denom
    except ZeroDivisionError:
        return None
    if not math.isfinite(step):
        return None
    return step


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
        interpolant = _brent_interpolant(a, b, c, fa, fb, fc)
        bound_low, bound_high = (3.0 * a + b) / 4.0, b
        if bound_low > bound_high:
            bound_low, bound_high = bound_high, bound_low
        if (
            interpolant is None
            or not bound_low < interpolant < bound_high
            or (mflag and abs(interpolant - b) >= abs(b - c) / 2.0)
            or (not mflag and abs(interpolant - b) >= abs(c - d) / 2.0)
            or (mflag and abs(b - c) < xtol)
            or (not mflag and abs(c - d) < xtol)
        ):
            s = (a + b) / 2.0
            mflag = True
        else:
            s = interpolant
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
    if (
        xtol <= 0.0
        or isinstance(max_iterations, bool)
        or not isinstance(max_iterations, int)
        or max_iterations < 1
    ):
        return PricingRejection(
            reason="invalid-input",
            detail="xtol must be positive and max_iterations must be an integer >= 1",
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


def _validate_steps_and_dividends(
    steps: int,
    tte_years: float,
    dividend_times_years: tuple[float, ...],
    dividend_amounts: tuple[float, ...],
) -> PricingRejection | None:
    if (
        isinstance(steps, bool)
        or not isinstance(steps, int)
        or not 1 <= steps <= MAX_CRR_STEPS
    ):
        return PricingRejection(
            reason="invalid-input",
            detail=f"steps must be an integer between 1 and {MAX_CRR_STEPS}",
        )
    if dividend_times_years is None or dividend_amounts is None:
        return PricingRejection(
            reason="invalid-input",
            detail="dividend times and amounts must be sequences, not None",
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
                reason="invalid-input",
                detail="dividend amounts cannot be negative",
            )
        previous = time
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


def _quote_is_identifiable(
    function: Callable[[float], float], volatility: float, market_price: float
) -> bool:
    """True when a 1% volatility probe on each side misses the quote.

    A price that also matches at either probe is flat in volatility, including
    an American price stuck at 0 or intrinsic. That quote does not identify a
    unique implied volatility.
    """
    step = max(abs(volatility) * FLAT_VEGA_RELATIVE_STEP, 1e-12)
    left_vol = volatility - step
    right_vol = volatility + step
    if left_vol <= 0.0:
        return False
    left = function(left_vol)
    right = function(right_vol)
    if not math.isfinite(left) or not math.isfinite(right):
        return False
    return not _reprice_matches(left, market_price) and not _reprice_matches(
        right, market_price
    )


def _reprice_matches(residual: float, market_price: float) -> bool:
    """True when the residual reprices the quote within documented tolerance."""
    if not math.isfinite(residual):
        return False
    if market_price == 0.0:
        return residual == 0.0
    return abs(residual) <= IV_REPRICE_RELATIVE_TOLERANCE * abs(market_price)


def _lowest_finite_volatility(
    function: Callable[[float], float],
    invalid_vol: float,
    finite_vol: float,
) -> tuple[float, float] | None:
    """Return the lowest finite sample on ``(invalid_vol, finite_vol]``.

    A geometric search keeps a skipped non-finite lattice sample from jumping
    over a valid root that sits just above the unstable region.
    """
    low = invalid_vol
    high = finite_vol
    high_value = function(high)
    if not math.isfinite(high_value):
        return None
    for _ in range(64):
        if not (low > 0.0 and high > low):
            break
        mid = math.sqrt(low * high)
        if not math.isfinite(mid) or mid <= low or mid >= high:
            break
        mid_value = function(mid)
        if math.isfinite(mid_value):
            high = mid
            high_value = mid_value
        else:
            low = mid
    if not math.isfinite(high_value):
        return None
    return high, high_value


def _solve_on_bracket(
    function: Callable[[float], float],
    market_price: float,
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
    last_invalid: float | None = None
    for point in grid:
        value = function(point)
        if not math.isfinite(value):
            last_invalid = point
            continue
        if last_invalid is not None:
            edge = _lowest_finite_volatility(function, last_invalid, point)
            last_invalid = None
            if edge is not None and edge[0] < point:
                edge_vol, edge_value = edge
                if edge_value == 0.0:
                    if not _reprice_matches(edge_value, market_price):
                        return ImpliedVolatilityOutcome(
                            status="rejected",
                            rejection=PricingRejection(
                                reason="no-solution",
                                detail="grid hit does not reprice the quote",
                            ),
                        )
                    if not _quote_is_identifiable(function, edge_vol, market_price):
                        return ImpliedVolatilityOutcome(
                            status="rejected",
                            rejection=PricingRejection(
                                reason="no-solution",
                                detail=(
                                    "price is flat across the volatility probe; "
                                    "implied volatility is not unique"
                                ),
                            ),
                        )
                    return ImpliedVolatilityOutcome(
                        status="ok",
                        implied_volatility=edge_vol,
                        solver_iterations=0,
                    )
                evaluated.append((edge_vol, edge_value))
        if value == 0.0:
            if point == grid[0] or point == grid[-1]:
                return ImpliedVolatilityOutcome(
                    status="rejected",
                    rejection=PricingRejection(
                        reason="no-solution",
                        detail="solution coincides with a volatility bracket bound",
                    ),
                )
            if not _reprice_matches(value, market_price):
                return ImpliedVolatilityOutcome(
                    status="rejected",
                    rejection=PricingRejection(
                        reason="no-solution",
                        detail="grid hit does not reprice the quote",
                    ),
                )
            if not _quote_is_identifiable(function, point, market_price):
                return ImpliedVolatilityOutcome(
                    status="rejected",
                    rejection=PricingRejection(
                        reason="no-solution",
                        detail=(
                            "price is flat across the volatility probe; "
                            "implied volatility is not unique"
                        ),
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
    residual = function(root)
    if not _reprice_matches(residual, market_price):
        return ImpliedVolatilityOutcome(
            status="rejected",
            rejection=PricingRejection(
                reason="no-solution",
                detail="converged volatility does not reprice the quote",
            ),
        )
    if not _quote_is_identifiable(function, root, market_price):
        return ImpliedVolatilityOutcome(
            status="rejected",
            rejection=PricingRejection(
                reason="no-solution",
                detail=(
                    "price is flat across the volatility probe; "
                    "implied volatility is not unique"
                ),
            ),
        )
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
        try:
            outcome = price_european(
                option_right,
                forward=forward,
                strike=strike,
                discount_factor=discount_factor,
                tte_years=tte_years,
                volatility=volatility,
            )
        except (ArithmeticError, ValueError):
            return math.nan
        if outcome.status != "ok":
            return math.nan
        return outcome.price - market_price

    return _solve_on_bracket(
        residual, market_price, vol_lower, vol_upper, xtol, max_iterations
    )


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
                detail=NEGATIVE_RATE_DETAIL,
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
    rejection = _validate_steps_and_dividends(
        steps, tte_years, dividend_times_years, dividend_amounts
    )
    if rejection is not None:
        return ImpliedVolatilityOutcome(status="rejected", rejection=rejection)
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
    if option_right == "call":
        intrinsic = max(spot - strike, 0.0)
    else:
        intrinsic = max(strike - spot, 0.0)
    intrinsic_tolerance = _BAND_RELATIVE_TOLERANCE * max(intrinsic, 1.0)
    if market_price < intrinsic - intrinsic_tolerance:
        return ImpliedVolatilityOutcome(
            status="rejected",
            rejection=PricingRejection(
                reason="arbitrage-bound-violation",
                detail=(
                    f"market price {market_price!r} is below the American "
                    f"intrinsic lower bound {intrinsic!r}"
                ),
            ),
        )

    def residual(volatility: float) -> float:
        try:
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
        except (ArithmeticError, ValueError):
            return math.nan
        if outcome.status != "ok":
            return math.nan
        return outcome.price - market_price

    return _solve_on_bracket(
        residual, market_price, vol_lower, vol_upper, xtol, max_iterations
    )
