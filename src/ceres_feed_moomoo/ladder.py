"""Calendar-checked SPXW code construction using exact decimal strikes."""

from __future__ import annotations

import datetime as dt
from decimal import ROUND_HALF_UP, Decimal, localcontext
from zoneinfo import ZoneInfo

from ceres_registry import Registry, RegistryError

from .models import FeedConfig, FeedError


def session_expiration(registry: Registry, as_of_utc: int) -> dt.date:
    """Select today's eligible PM expiration from the effective calendar."""
    try:
        instrument = registry.select_instrument("SPXW", as_of_utc)
        series = instrument.document.session_calendar_series
        if series is None:
            raise FeedError("session-calendar-missing")
        calendar = registry.select_calendar(series, as_of_utc)
        instant = dt.datetime.fromtimestamp(as_of_utc // 1_000_000_000, dt.UTC)
        day = instant.astimezone(ZoneInfo(calendar.document.timezone)).date()
        if not registry.is_session_open("SPXW", "rth", as_of_utc):
            raise FeedError("session-not-open")
        if not registry.is_expiration("SPXW", as_of_utc, day):
            raise FeedError("no-session-expiration")
        if as_of_utc >= registry.last_trading_end_utc("SPXW", as_of_utc, day):
            raise FeedError("session-expiration-finished")
        return day
    except RegistryError:
        raise FeedError("calendar-unavailable") from None


def build_ladder(
    spot: Decimal, *, as_of_utc: int, registry: Registry, config: FeedConfig
) -> tuple[str, ...]:
    """Round the center half up and produce both rights at each configured strike."""
    if not isinstance(spot, Decimal) or not spot.is_finite() or spot <= 0:
        raise FeedError("invalid-center")
    if len(spot.as_tuple().digits) > 18 or abs(spot.adjusted()) > 12:
        raise FeedError("invalid-center")
    expiration = session_expiration(registry, as_of_utc)
    prefix = f"US.SPXW{expiration:%y%m%d}"
    codes: list[str] = []
    with localcontext() as context:
        context.prec = 40
        center = (spot / config.strike_increment).to_integral_value(
            rounding=ROUND_HALF_UP
        ) * config.strike_increment
        for offset in range(-config.strikes_each_side, config.strikes_each_side + 1):
            strike = center + offset * config.strike_increment
            scaled = strike * 1000
            if strike <= 0 or scaled != scaled.to_integral_value():
                raise FeedError("invalid-strike")
            for right in ("C", "P"):
                codes.append(f"{prefix}{right}{int(scaled)}")
    return tuple(codes)
