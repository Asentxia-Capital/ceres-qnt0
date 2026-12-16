"""Injected UTC conversions. This module does not read a clock."""

from __future__ import annotations

from datetime import datetime

from .errors import FlowError

_MAX_NS = 2**63 - 1
_NS_PER_MS = 1_000_000
_NS_PER_SECOND = 1_000_000_000
_SECONDS_PER_DAY = 86_400


def require_ns(value: object) -> int:
    if type(value) is not int or value < 0 or value > _MAX_NS:
        raise FlowError("invalid-payload")
    return value


def vendor_time_ns(value: str) -> int:
    """Parse a vendor UTC instant that ends in Z, including nanoseconds."""
    if type(value) is not str or not value.endswith("Z") or value.count("T") != 1:
        raise FlowError("vendor-time")
    date_part, time_part = value[:-1].split("T")
    clock, separator, fraction = time_part.partition(".")
    try:
        year_text, month_text, day_text = date_part.split("-")
        hour_text, minute_text, second_text = clock.split(":")
        year, month, day = int(year_text), int(month_text), int(day_text)
        hour, minute, second = int(hour_text), int(minute_text), int(second_text)
        datetime(year, month, day)
    except (TypeError, ValueError):
        raise FlowError("vendor-time") from None
    if separator and (not fraction.isdigit() or not 1 <= len(fraction) <= 9):
        raise FlowError("vendor-time")
    if not (0 <= hour <= 23 and 0 <= minute <= 59 and 0 <= second <= 59):
        raise FlowError("vendor-time")
    fraction_ns = int(fraction.ljust(9, "0")) if fraction else 0
    epoch = datetime(1970, 1, 1)
    days = datetime(year, month, day).toordinal() - epoch.toordinal()
    nanoseconds = (
        days * _SECONDS_PER_DAY * _NS_PER_SECOND
        + (hour * 3600 + minute * 60 + second) * _NS_PER_SECOND
        + fraction_ns
    )
    if nanoseconds < 0 or nanoseconds > _MAX_NS:
        raise FlowError("vendor-time")
    return nanoseconds


def format_unix_ms(nanoseconds: int) -> int:
    """Truncate an injected UTC instant to Unix milliseconds."""
    return require_ns(nanoseconds) // _NS_PER_MS
