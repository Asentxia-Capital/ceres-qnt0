"""Select sessions and expirations from a loaded calendar document."""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass
from zoneinfo import ZoneInfo

from .errors import (
    AmbiguousScheduleError,
    CalendarCoverageError,
    RegistryError,
    UnverifiedFactError,
)
from .models import (
    CalendarDocument,
    ExpirationListing,
    Holiday,
    InstrumentDocument,
    SessionSpec,
)
from .timeutil import (
    _require_ns,
    local_day_bounds,
    local_to_utc_ns,
    parse_iso_date,
    utc_ns_to_local,
)


@dataclass(frozen=True)
class Interval:
    kind: str
    start_ns: int
    end_ns: int


def assert_default_partition(calendar: CalendarDocument) -> None:
    """Reject default windows of different kinds that share an instant."""
    start = parse_iso_date(calendar.coverage_start)
    intervals = _expand_defaults(
        calendar,
        start,
        start + dt.timedelta(days=8),
        zone_of(calendar),
    )
    for index, left in enumerate(intervals):
        for right in intervals[index + 1 :]:
            if left.kind == right.kind:
                continue
            if left.start_ns < right.end_ns and right.start_ns < left.end_ns:
                raise AmbiguousScheduleError("default sessions overlap")


def zone_of(calendar: CalendarDocument) -> ZoneInfo:
    try:
        return ZoneInfo(calendar.timezone)
    except Exception as error:
        raise RegistryError("calendar timezone is not available") from error


def classify_session(calendar: CalendarDocument, timestamp_ns: int) -> str:
    """Return the single verified session kind, or closed."""
    _require_ns(timestamp_ns)
    _require_holiday_calendar(calendar)
    intervals, unresolved = _intervals_near(calendar, timestamp_ns)
    open_kinds = sorted(
        {
            interval.kind
            for interval in intervals
            if interval.start_ns <= timestamp_ns < interval.end_ns
        }
    )
    if len(open_kinds) > 1:
        raise AmbiguousScheduleError("more than one session contains this instant")
    if len(open_kinds) == 1:
        return open_kinds[0]
    if unresolved:
        fact_id = _override_fact_id(calendar, timestamp_ns, unresolved)
        raise UnverifiedFactError(fact_id, "session is not verified at this instant")
    return "closed"


def is_session_open(
    calendar: CalendarDocument,
    kind: str,
    timestamp_ns: int,
) -> bool:
    _require_ns(timestamp_ns)
    spec = _spec(calendar, kind)
    if spec.status == "todo-verify":
        raise UnverifiedFactError(spec.fact_id, spec.note or "session is not verified")
    _require_holiday_calendar(calendar)
    local_date = utc_ns_to_local(timestamp_ns, zone_of(calendar)).date()
    _require_coverage(calendar, local_date)
    state = _kind_state(calendar, kind, timestamp_ns)
    if state == "unresolved":
        raise UnverifiedFactError(
            _override_fact_id(calendar, timestamp_ns, {kind}),
            "session is not verified at this instant",
        )
    return state == "open"


def exchange_open(calendar: CalendarDocument, day: dt.date) -> bool:
    """Whether the configured open-basis session runs on this civil date."""
    _require_coverage(calendar, day)
    _require_holiday_calendar(calendar)
    if calendar.exchange_open_basis != "rth":
        raise RegistryError("unsupported exchange-open basis")
    spec = _spec(calendar, "rth")
    if spec.status != "verified":
        raise UnverifiedFactError(spec.fact_id, spec.note or "RTH is not verified")
    holiday = _holiday_on(calendar, day)
    for exception in calendar.session_exceptions:
        if exception.date == day.isoformat() and "rth" in exception.overrides:
            override = exception.overrides["rth"]
            if override.status == "todo-verify":
                raise UnverifiedFactError(
                    override.fact_id, override.note or "unverified"
                )
            return bool(override.windows)
    if holiday is not None:
        if holiday.rth.status == "todo-verify":
            if holiday.early_close:
                return True
            raise UnverifiedFactError(
                holiday.rth.fact_id,
                holiday.rth.note or "holiday RTH is not verified",
            )
        return bool(holiday.rth.windows)
    return any(
        window.start_weekday == day.weekday() and window.end_weekday == day.weekday()
        for window in spec.windows
    )


def is_early_close(calendar: CalendarDocument, day: dt.date) -> bool:
    _require_coverage(calendar, day)
    _require_holiday_calendar(calendar)
    holiday = _holiday_on(calendar, day)
    return (holiday is not None and holiday.early_close) or any(
        item.date == day.isoformat() and item.early_close
        for item in calendar.session_exceptions
    )


def is_expiration_date(
    instrument: InstrumentDocument,
    calendar: CalendarDocument,
    day: dt.date,
) -> bool:
    listing = instrument.expiration
    if listing.status != "verified":
        raise UnverifiedFactError(
            listing.fact_id, listing.note or "expiration unverified"
        )
    _require_coverage(calendar, day)
    if listing.listing_type == "explicit-dates":
        return day.isoformat() in listing.dates
    # Adjustment walks at most _BUSINESS_DAY_WALK days. Raw dates outside
    # coverage belong to another revision and are skipped. An in-coverage
    # candidate whose adjusted date leaves coverage cannot land on `day`.
    for offset in range(-_BUSINESS_DAY_WALK, _BUSINESS_DAY_WALK + 1):
        raw = day + dt.timedelta(days=offset)
        if not _in_coverage(calendar, raw) or not _is_raw_candidate(listing, raw):
            continue
        try:
            adjusted = _adjust(listing, calendar, raw)
        except CalendarCoverageError:
            continue
        if adjusted == day:
            return True
    return False


def last_trading_end_utc(
    instrument: InstrumentDocument,
    calendar: CalendarDocument,
    expiration: dt.date,
) -> int:
    if not is_expiration_date(instrument, calendar, expiration):
        raise RegistryError("date is not an expiration of this instrument")
    rule = instrument.last_trading
    if rule.status != "verified" or rule.local_time is None or rule.timezone is None:
        raise UnverifiedFactError(
            rule.fact_id, rule.note or "last trading is not verified"
        )
    if rule.day == "expiration-date":
        trade_day = expiration
    elif rule.day == "business-day-preceding-expiration":
        trade_day = _previous_open(calendar, expiration)
    else:
        raise RegistryError("last-trading day rule is incomplete")
    local_time = rule.local_time
    if is_early_close(calendar, trade_day):
        half_day = rule.half_day
        if (
            half_day is None
            or half_day.status != "verified"
            or half_day.local_time is None
        ):
            fact_id = half_day.fact_id if half_day is not None else rule.fact_id
            note = half_day.note if half_day is not None else "half-day cutoff missing"
            raise UnverifiedFactError(
                fact_id, note or "half-day cutoff is not verified"
            )
        local_time = half_day.local_time
    try:
        zone = ZoneInfo(rule.timezone)
    except Exception as error:
        raise RegistryError("last-trading timezone is not available") from error
    return local_to_utc_ns(trade_day, local_time, zone)


def _require_holiday_calendar(calendar: CalendarDocument) -> None:
    if calendar.holiday_calendar_status == "todo-verify":
        raise UnverifiedFactError(
            calendar.holiday_fact_id,
            calendar.holiday_note or "holiday calendar is not verified",
        )


_BUSINESS_DAY_WALK = 12


def _in_coverage(calendar: CalendarDocument, day: dt.date) -> bool:
    start = parse_iso_date(calendar.coverage_start)
    end = parse_iso_date(calendar.coverage_end)
    return start <= day < end


def _require_coverage(calendar: CalendarDocument, day: dt.date) -> None:
    if not _in_coverage(calendar, day):
        raise CalendarCoverageError(
            f"{day.isoformat()} is outside {calendar.calendar_id} coverage"
        )


def _spec(calendar: CalendarDocument, kind: str) -> SessionSpec:
    for spec in calendar.sessions:
        if spec.kind == kind:
            return spec
    raise RegistryError(f"calendar has no {kind} session")


def _holiday_on(calendar: CalendarDocument, day: dt.date) -> Holiday | None:
    iso = day.isoformat()
    for holiday in calendar.holidays:
        if holiday.date == iso:
            return holiday
    return None


def _kind_state(calendar: CalendarDocument, kind: str, timestamp_ns: int) -> str:
    spec = _spec(calendar, kind)
    if spec.status == "todo-verify":
        return "excluded"
    if spec.status == "verified-not-listed":
        return "closed"
    intervals, unresolved = _intervals_near(calendar, timestamp_ns)
    if any(
        interval.kind == kind and interval.start_ns <= timestamp_ns < interval.end_ns
        for interval in intervals
    ):
        return "open"
    if kind in unresolved:
        return "unresolved"
    return "closed"


def _intervals_near(
    calendar: CalendarDocument,
    timestamp_ns: int,
) -> tuple[list[Interval], set[str]]:
    zone = zone_of(calendar)
    local_date = utc_ns_to_local(timestamp_ns, zone).date()
    _require_coverage(calendar, local_date)
    intervals = _expand_defaults(
        calendar,
        local_date - dt.timedelta(days=8),
        local_date + dt.timedelta(days=8),
        zone,
    )
    unresolved: set[str] = set()
    for holiday in calendar.holidays:
        holiday_day = parse_iso_date(holiday.date)
        if abs((holiday_day - local_date).days) > 8:
            continue
        day_start, day_end = local_day_bounds(holiday_day, zone)
        for kind, override in (
            ("rth", holiday.rth),
            ("gth", holiday.gth),
            ("curb", holiday.curb),
        ):
            if _spec(calendar, kind).status != "verified":
                continue
            intervals = [
                interval
                for interval in intervals
                if not (
                    interval.kind == kind
                    and interval.start_ns < day_end
                    and interval.end_ns > day_start
                )
            ]
            if override.status == "todo-verify" and local_date == holiday_day:
                unresolved.add(kind)
                continue
            if override.status != "verified":
                continue
            for window in override.windows:
                added = Interval(
                    kind,
                    local_to_utc_ns(
                        parse_iso_date(window.start_date),
                        window.start_local,
                        zone,
                    ),
                    local_to_utc_ns(
                        parse_iso_date(window.end_date),
                        window.end_local,
                        zone,
                    ),
                )
                if added.end_ns <= added.start_ns:
                    raise RegistryError("session window ends before it starts")
                _add_interval(intervals, added)
            if local_date == holiday_day and any(
                interval.kind == kind
                and interval.start_ns <= timestamp_ns < interval.end_ns
                for interval in intervals
            ):
                unresolved.discard(kind)
    for exception in calendar.session_exceptions:
        day = parse_iso_date(exception.date)
        if abs((day - local_date).days) > 8:
            continue
        day_start, day_end = local_day_bounds(day, zone)
        for kind, override in sorted(exception.overrides.items()):
            remaining: list[Interval] = []
            for interval in intervals:
                if (
                    interval.kind != kind
                    or interval.end_ns <= day_start
                    or interval.start_ns >= day_end
                ):
                    remaining.append(interval)
                    continue
                if interval.start_ns < day_start:
                    remaining.append(Interval(kind, interval.start_ns, day_start))
                if interval.end_ns > day_end:
                    remaining.append(Interval(kind, day_end, interval.end_ns))
            intervals = remaining
            if override.status == "todo-verify" and day == local_date:
                unresolved.add(kind)
            for window in override.windows:
                _add_interval(
                    intervals,
                    Interval(
                        kind,
                        local_to_utc_ns(
                            parse_iso_date(window.start_date), window.start_local, zone
                        ),
                        local_to_utc_ns(
                            parse_iso_date(window.end_date), window.end_local, zone
                        ),
                    ),
                )
    return intervals, unresolved


def _expand_defaults(
    calendar: CalendarDocument,
    start: dt.date,
    end: dt.date,
    zone: ZoneInfo,
) -> list[Interval]:
    intervals: list[Interval] = []
    day = start
    while day < end:
        for spec in calendar.sessions:
            if spec.status != "verified":
                continue
            for window in spec.windows:
                if window.start_weekday != day.weekday():
                    continue
                end_day = day + dt.timedelta(
                    days=(window.end_weekday - window.start_weekday) % 7
                )
                interval = Interval(
                    spec.kind,
                    local_to_utc_ns(day, window.start_local, zone),
                    local_to_utc_ns(end_day, window.end_local, zone),
                )
                if interval.end_ns <= interval.start_ns:
                    raise RegistryError("session window ends before it starts")
                _add_interval(intervals, interval)
        day += dt.timedelta(days=1)
    return intervals


def _add_interval(intervals: list[Interval], new: Interval) -> None:
    for current in intervals:
        if current.kind != new.kind:
            continue
        overlaps = current.start_ns < new.end_ns and new.start_ns < current.end_ns
        if overlaps and current != new:
            raise AmbiguousScheduleError("overlapping windows disagree")
    if new not in intervals:
        intervals.append(new)


def _override_fact_id(
    calendar: CalendarDocument,
    timestamp_ns: int,
    kinds: set[str],
) -> str:
    local_date = utc_ns_to_local(timestamp_ns, zone_of(calendar)).date()
    for exception in calendar.session_exceptions:
        if exception.date == local_date.isoformat():
            for kind, override in sorted(exception.overrides.items()):
                if kind in kinds and override.status == "todo-verify":
                    return override.fact_id
    holiday = _holiday_on(calendar, local_date)
    if holiday is not None:
        for kind, override in (
            ("rth", holiday.rth),
            ("gth", holiday.gth),
            ("curb", holiday.curb),
        ):
            if kind in kinds:
                return override.fact_id
    return _spec(calendar, sorted(kinds)[0]).fact_id


def _is_raw_candidate(listing: ExpirationListing, raw: dt.date) -> bool:
    if listing.listing_type == "weekday-set":
        return raw.weekday() in listing.weekdays
    if listing.listing_type == "monthly-weekday":
        return raw == _nth_weekday(raw.year, raw.month, listing.weekday, listing.nth)
    if listing.listing_type == "quarterly-weekday":
        return raw.month in listing.months and raw == _nth_weekday(
            raw.year,
            raw.month,
            listing.weekday,
            listing.nth,
        )
    raise RegistryError("unsupported expiration listing")


def _adjust(
    listing: ExpirationListing,
    calendar: CalendarDocument,
    raw: dt.date,
) -> dt.date:
    if exchange_open(calendar, raw):
        return raw
    if listing.holiday_adjustment_status != "verified":
        raise UnverifiedFactError(
            listing.holiday_adjustment_fact_id or listing.fact_id,
            listing.holiday_adjustment_note or "holiday adjustment is not verified",
        )
    if (
        raw.weekday() == 0
        and listing.monday_holiday_adjustment == "following-business-day"
    ):
        return _next_open(calendar, raw)
    if listing.holiday_adjustment == "preceding-business-day":
        return _previous_open(calendar, raw)
    raise UnverifiedFactError(
        listing.holiday_adjustment_fact_id or listing.fact_id,
        "holiday adjustment does not cover this weekday",
    )


def _nth_weekday(
    year: int, month: int, weekday: int | None, nth: int | None
) -> dt.date:
    if weekday is None or nth is None:
        raise RegistryError("weekday listing is incomplete")
    seen = 0
    day = dt.date(year, month, 1)
    while day.month == month:
        if day.weekday() == weekday:
            seen += 1
            if seen == nth:
                return day
        day += dt.timedelta(days=1)
    raise RegistryError("weekday does not occur in that month")


def _previous_open(calendar: CalendarDocument, day: dt.date) -> dt.date:
    cursor = day - dt.timedelta(days=1)
    for _ in range(_BUSINESS_DAY_WALK):
        if exchange_open(calendar, cursor):
            return cursor
        cursor -= dt.timedelta(days=1)
    raise CalendarCoverageError("no preceding business day inside coverage")


def _next_open(calendar: CalendarDocument, day: dt.date) -> dt.date:
    cursor = day + dt.timedelta(days=1)
    for _ in range(_BUSINESS_DAY_WALK):
        if exchange_open(calendar, cursor):
            return cursor
        cursor += dt.timedelta(days=1)
    raise CalendarCoverageError("no following business day inside coverage")


def verified_rth_bounds(
    calendar: CalendarDocument,
    day: dt.date,
) -> tuple[int, int] | None:
    """Return the verified same-day RTH window, or None when RTH is closed.

    An unresolved RTH override fails closed. The window clocks come from the
    calendar document.
    """
    _require_coverage(calendar, day)
    _require_holiday_calendar(calendar)
    spec = _spec(calendar, "rth")
    if spec.status != "verified":
        raise UnverifiedFactError(spec.fact_id, spec.note or "RTH is not verified")
    zone = zone_of(calendar)
    day_start, day_end = local_day_bounds(day, zone)
    probe = day_start + (day_end - day_start) // 2
    intervals, unresolved = _intervals_near(calendar, probe)
    if "rth" in unresolved:
        raise UnverifiedFactError(
            _override_fact_id(calendar, probe, {"rth"}),
            "RTH is not verified on this date",
        )
    windows = [
        interval
        for interval in intervals
        if interval.kind == "rth"
        and interval.start_ns < day_end
        and interval.end_ns > day_start
    ]
    if not windows:
        return None
    if len(windows) != 1:
        raise AmbiguousScheduleError("more than one RTH window on this date")
    window = windows[0]
    if window.start_ns < day_start or window.end_ns > day_end:
        raise RegistryError("RTH window does not stay inside its civil date")
    return window.start_ns, window.end_ns


def next_verified_rth_open(calendar: CalendarDocument, after_ns: int) -> int:
    """First verified RTH start strictly after `after_ns`."""
    _require_ns(after_ns)
    zone = zone_of(calendar)
    cursor = utc_ns_to_local(after_ns, zone).date()
    end = parse_iso_date(calendar.coverage_end)
    while cursor < end:
        bounds = verified_rth_bounds(calendar, cursor)
        if bounds is not None and bounds[0] > after_ns:
            return bounds[0]
        cursor += dt.timedelta(days=1)
    raise CalendarCoverageError("no following RTH open inside coverage")
