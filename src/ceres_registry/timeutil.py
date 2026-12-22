"""Convert data-file local times to UTC nanoseconds.

Session clocks are read from registry data. This module does not embed them.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable
from zoneinfo import ZoneInfo

from .errors import RegistryError

_NS_PER_SECOND = 1_000_000_000
_EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.UTC)
_INT64_MIN = -(2**63)
_INT64_MAX = 2**63


def _require_ns(value: object) -> int:
    """Accept only a strict int64 nanosecond count. Reject bool and float."""
    if type(value) is not int:
        raise RegistryError("timestamp must be an int64 nanosecond count")
    if value < _INT64_MIN or value >= _INT64_MAX:
        raise RegistryError("timestamp is outside int64 nanoseconds")
    return value


def parse_hhmm(value: str) -> tuple[int, int]:
    """Split a data-file clock into hour and minute."""
    hour_text, separator, minute_text = value.partition(":")
    if separator != ":" or not hour_text.isdigit() or not minute_text.isdigit():
        raise RegistryError("local time must be HH:MM")
    if len(minute_text) != 2 or len(hour_text) > 2:
        raise RegistryError("local time must be HH:MM")
    hour = int(hour_text)
    minute = int(minute_text)
    if hour > 23 or minute > 59:
        raise RegistryError("local time is out of range")
    return hour, minute


def localize(day: dt.date, hhmm: str, zone: ZoneInfo) -> dt.datetime:
    """Attach a zone, rejecting nonexistent and ambiguous local times."""
    hour, minute = parse_hhmm(hhmm)
    naive = dt.datetime(day.year, day.month, day.day, hour, minute)
    first = naive.replace(tzinfo=zone)
    returned = first.astimezone(dt.UTC).astimezone(zone)
    if (
        returned.year,
        returned.month,
        returned.day,
        returned.hour,
        returned.minute,
    ) != (naive.year, naive.month, naive.day, naive.hour, naive.minute):
        raise RegistryError("local time does not exist in the calendar zone")
    alternate = naive.replace(tzinfo=zone, fold=1)
    if first.utcoffset() != alternate.utcoffset():
        raise RegistryError("local time is ambiguous in the calendar zone")
    return first


def local_to_utc_ns(day: dt.date, hhmm: str, zone: ZoneInfo) -> int:
    aware = localize(day, hhmm, zone)
    elapsed = aware.astimezone(dt.UTC) - _EPOCH
    return (
        elapsed.days * 86_400 * _NS_PER_SECOND
        + elapsed.seconds * _NS_PER_SECOND
        + elapsed.microseconds * 1_000
    )


def local_day_bounds(day: dt.date, zone: ZoneInfo) -> tuple[int, int]:
    """UTC nanosecond bounds of a civil date, half-open."""
    start = dt.datetime(day.year, day.month, day.day, tzinfo=zone)
    next_day = day + dt.timedelta(days=1)
    end = dt.datetime(next_day.year, next_day.month, next_day.day, tzinfo=zone)
    start_ok = start.astimezone(dt.UTC).astimezone(zone)
    if (start_ok.year, start_ok.month, start_ok.day, start_ok.hour) != (
        day.year,
        day.month,
        day.day,
        0,
    ):
        raise RegistryError("civil date does not start cleanly in the zone")
    return _aware_to_ns(start), _aware_to_ns(end)


def utc_ns_to_local(timestamp_ns: int, zone: ZoneInfo) -> dt.datetime:
    seconds, nanos = divmod(timestamp_ns, _NS_PER_SECOND)
    aware = _EPOCH + dt.timedelta(seconds=seconds, microseconds=nanos // 1_000)
    return aware.astimezone(zone)


def parse_iso_date(value: str) -> dt.date:
    try:
        return dt.date.fromisoformat(value)
    except ValueError as error:
        raise RegistryError("date must be YYYY-MM-DD") from error


def _aware_to_ns(aware: dt.datetime) -> int:
    elapsed = aware.astimezone(dt.UTC) - _EPOCH
    return (
        elapsed.days * 86_400 * _NS_PER_SECOND
        + elapsed.seconds * _NS_PER_SECOND
        + elapsed.microseconds * 1_000
    )


# A live quote older than this, or ahead of the process clock by more than
# one second, is not usable. Callers do not get to declare the clock.
_QUOTE_MAX_AGE_NS = 15 * _NS_PER_SECOND
_QUOTE_FUTURE_SKEW_NS = _NS_PER_SECOND


def server_now_ns() -> int:
    """UTC nanoseconds from ``datetime.now(UTC)``. Not a caller argument."""
    return _aware_to_ns(dt.datetime.now(dt.UTC))


def source_clock_status(
    source_time_utc: int,
    *,
    clock: Callable[[], int] | None = None,
) -> str:
    """Compare one source timestamp with the live server clock.

    Returns ``ok``, ``stale-feed``, or ``clock-skew``. A stored timestamp is
    read again here; it is not treated as fresh because it was fresh earlier.
    """
    now = server_now_ns() if clock is None else _require_ns(clock())
    if source_time_utc > now + _QUOTE_FUTURE_SKEW_NS:
        return "clock-skew"
    if source_time_utc + _QUOTE_MAX_AGE_NS < now:
        return "stale-feed"
    return "ok"
