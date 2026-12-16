"""N2 availability from the registry calendar. Clocks stay in calendar data."""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass
from zoneinfo import ZoneInfo

from ceres_registry import (
    CalendarCoverageError,
    Registry,
    RegistryError,
    UnverifiedFactError,
)
from ceres_registry.timeutil import local_day_bounds, local_to_utc_ns

from .models import LoaderError

_NS_PER_SECOND = 1_000_000_000


@dataclass(frozen=True)
class SessionAvailability:
    close_utc: int
    next_rth_open_utc: int
    formula_time_utc: int
    available_time_utc: int
    session_date_utc: int


def open_session_dates(
    registry: Registry,
    canonical_symbol: str,
    vendor_symbol: str,
    start_date: dt.date,
    end_date: dt.date,
    *,
    as_of_utc: int,
) -> tuple[dt.date, ...]:
    """Open sessions in the inclusive range. Coverage gaps fail closed."""
    _require_source_symbol(registry, canonical_symbol, vendor_symbol, as_of_utc)
    found: list[dt.date] = []
    day = start_date
    while day <= end_date:
        bounds = _rth_bounds(registry, canonical_symbol, day, as_of_utc)
        if bounds is not None:
            found.append(day)
        day += dt.timedelta(days=1)
    return tuple(found)


def session_availability(
    registry: Registry,
    canonical_symbol: str,
    session_date: dt.date,
    *,
    vendor_symbol: str,
    as_of_utc: int,
    delay_seconds: int,
    received_time_utc: int,
    publication_local: str,
) -> SessionAvailability:
    """Later of the next RTH open and the report publication time plus the delay.

    The publication clock is the versioned value on the timestamp contract.
    The published instant is not earlier than receipt. `as_of_utc` selects the
    registry revision and is not read from a wall clock.
    """
    if type(delay_seconds) is not int or delay_seconds <= 0:
        raise LoaderError("declared-delay-invalid")
    if not isinstance(publication_local, str) or not publication_local:
        raise LoaderError("publication-missing")
    instrument = _require_source_symbol(
        registry, canonical_symbol, vendor_symbol, as_of_utc
    )
    series = instrument.document.session_calendar_series
    if series is None:
        raise LoaderError("calendar-missing")
    calendar = registry.select_calendar(series, as_of_utc)
    if calendar.document.timezone != "America/New_York":
        raise LoaderError("calendar-zone-refused")
    zone = ZoneInfo(calendar.document.timezone)
    bounds = _rth_bounds(registry, canonical_symbol, session_date, as_of_utc)
    if bounds is None:
        raise LoaderError("session-closed")
    _open_utc, close_utc = bounds
    try:
        next_open = registry.next_rth_open_utc(canonical_symbol, close_utc, as_of_utc)
        published = local_to_utc_ns(session_date, publication_local, zone)
        session_date_utc = local_day_bounds(session_date, zone)[0]
    except CalendarCoverageError as error:
        raise LoaderError(f"calendar coverage is missing: {error}") from error
    except UnverifiedFactError as error:
        raise LoaderError(f"session-unverified: {error}") from error
    except RegistryError as error:
        raise LoaderError(f"registry-refused: {error}") from error
    formula = max(next_open, published + delay_seconds * _NS_PER_SECOND)
    if type(received_time_utc) is not int or received_time_utc < close_utc:
        raise LoaderError("receipt-before-session-close")
    return SessionAvailability(
        close_utc=close_utc,
        next_rth_open_utc=next_open,
        formula_time_utc=formula,
        available_time_utc=max(formula, received_time_utc),
        session_date_utc=session_date_utc,
    )


def _require_source_symbol(
    registry: Registry, canonical_symbol: str, vendor_symbol: str, as_of_utc: int
):
    try:
        instrument = registry.select_instrument(canonical_symbol, as_of_utc)
    except CalendarCoverageError as error:
        raise LoaderError(f"calendar coverage is missing: {error}") from error
    except UnverifiedFactError as error:
        raise LoaderError(f"session-unverified: {error}") from error
    except RegistryError as error:
        raise LoaderError(f"registry-refused: {error}") from error
    if instrument.document.source_symbol != vendor_symbol:
        raise LoaderError("symbol-mismatch")
    return instrument


def _rth_bounds(registry: Registry, symbol: str, day: dt.date, as_of_utc: int):
    try:
        return registry.rth_bounds_utc(symbol, day, as_of_utc)
    except CalendarCoverageError as error:
        raise LoaderError(f"calendar coverage is missing: {error}") from error
    except UnverifiedFactError as error:
        raise LoaderError(f"session-unverified: {error}") from error
    except RegistryError as error:
        raise LoaderError(f"registry-refused: {error}") from error
