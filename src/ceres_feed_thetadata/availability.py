"""N2 availability from the registry calendar. Clocks stay in calendar data."""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass

from ceres_registry import Registry

from .models import LoaderError

_NS_PER_SECOND = 1_000_000_000


@dataclass(frozen=True)
class SessionAvailability:
    close_utc: int
    next_rth_open_utc: int
    formula_time_utc: int
    available_time_utc: int


def session_availability(
    registry: Registry,
    symbol: str,
    session_date: dt.date,
    *,
    as_of_utc: int,
    delay_seconds: int,
    received_time_utc: int,
) -> SessionAvailability:
    """Later of the next RTH open and the session close plus the declared delay.

    The published instant is not earlier than receipt, so a late receipt cannot
    precede availability. `as_of_utc` selects the registry revision and is not
    read from a wall clock.
    """
    if type(delay_seconds) is not int or delay_seconds <= 0:
        raise LoaderError("declared-delay-invalid")
    instrument = registry.select_instrument(symbol, as_of_utc)
    series = instrument.document.session_calendar_series
    if series is None:
        raise LoaderError("calendar-missing")
    calendar = registry.select_calendar(series, as_of_utc)
    if calendar.document.timezone != "America/New_York":
        raise LoaderError("calendar-zone-refused")
    bounds = registry.rth_bounds_utc(symbol, session_date, as_of_utc)
    if bounds is None:
        raise LoaderError("session-closed")
    _open_utc, close_utc = bounds
    next_open = registry.next_rth_open_utc(symbol, close_utc, as_of_utc)
    formula = max(next_open, close_utc + delay_seconds * _NS_PER_SECOND)
    if type(received_time_utc) is not int or received_time_utc < close_utc:
        raise LoaderError("receipt-before-session-close")
    return SessionAvailability(
        close_utc=close_utc,
        next_rth_open_utc=next_open,
        formula_time_utc=formula,
        available_time_utc=max(formula, received_time_utc),
    )
