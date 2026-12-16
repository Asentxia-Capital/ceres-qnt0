"""Historical SPY, QQQ, and bound-calendar coverage from 2023-06-01."""

from __future__ import annotations

import datetime as dt
from zoneinfo import ZoneInfo

import pytest

from ceres_registry import DefinitionNotEffective, UnverifiedFactError, load_registry
from ceres_registry.resolve import exchange_open, is_early_close
from ceres_registry.timeutil import local_to_utc_ns

ZONE = ZoneInfo("America/New_York")


def at(day: str, clock: str) -> int:
    return local_to_utc_ns(dt.date.fromisoformat(day), clock, ZONE)


@pytest.fixture(scope="module")
def registry():
    return load_registry()


def _revisions(registry, series: str):
    return registry._calendars[series]


@pytest.mark.parametrize(
    "symbol,series,historical,current",
    [
        (
            "SPY",
            "nyse-arca-core",
            "nyse-arca-core:2023-06-01",
            "nyse-arca-core:2026-12-15",
        ),
        ("QQQ", "nasdaq-core", "nasdaq-core:2023-06-01", "nasdaq-core:2026-12-15"),
    ],
)
def test_history_resolves_representative_dates(
    registry, symbol, series, historical, current
):
    opened = at("2023-06-01", "12:00")
    assert registry.select_instrument(symbol, opened).document.revision_id == (
        f"{symbol.lower()}:2023-06-01"
    )
    assert registry.is_session_open(symbol, "rth", at("2023-06-01", "09:30"))
    assert not registry.is_session_open(symbol, "rth", at("2023-06-01", "16:00"))
    assert not registry.is_session_open(symbol, "rth", at("2023-06-03", "12:00"))
    assert not registry.is_session_open(symbol, "rth", at("2023-06-19", "12:00"))
    assert registry.is_session_open(symbol, "rth", at("2023-07-03", "12:59"))
    assert not registry.is_session_open(symbol, "rth", at("2023-07-03", "13:00"))
    assert not registry.is_session_open(symbol, "rth", at("2025-01-09", "12:00"))
    assert not registry.is_session_open(symbol, "rth", at("2026-07-03", "12:00"))

    early = registry.select_calendar(series, at("2023-07-03", "12:00")).document
    holiday = registry.select_calendar(series, at("2023-06-19", "12:00")).document
    mourning = registry.select_calendar(series, at("2025-01-09", "12:00")).document
    observed = registry.select_calendar(series, at("2026-07-03", "12:00")).document
    assert early.calendar_id == historical
    assert is_early_close(early, dt.date(2023, 7, 3))
    assert exchange_open(early, dt.date(2023, 7, 3))
    assert not exchange_open(holiday, dt.date(2023, 6, 19))
    assert not exchange_open(mourning, dt.date(2025, 1, 9))
    assert not exchange_open(observed, dt.date(2026, 7, 3))
    assert not is_early_close(observed, dt.date(2026, 7, 3))
    weekend = registry.select_calendar(series, at("2023-06-03", "12:00")).document
    assert not exchange_open(weekend, dt.date(2023, 6, 3))

    seam = at("2026-12-10", "12:00")
    assert registry.select_instrument(symbol, seam).document.revision_id == (
        f"{symbol.lower()}:2023-06-01"
    )
    assert registry.select_calendar(series, seam).document.calendar_id == historical
    assert registry.is_session_open(symbol, "rth", seam)
    gap = at("2026-12-11", "12:00")
    with pytest.raises(UnverifiedFactError, match=f"{symbol.lower()}.session"):
        registry.session_at(symbol, gap)
    assert (
        registry.select_calendar(series, at("2026-12-14", "12:00")).document.calendar_id
        == historical
    )
    assert (
        registry.select_calendar(series, at("2026-12-15", "12:00")).document.calendar_id
        == current
    )
    with pytest.raises(DefinitionNotEffective):
        registry.select_instrument(symbol, at("2023-05-31", "12:00"))


@pytest.mark.parametrize(
    "series,next_id,next_start",
    [
        ("nyse-arca-core", "nyse-arca-core:2026-12-15", "2026-12-15"),
        ("nasdaq-core", "nasdaq-core:2026-12-15", "2026-12-15"),
        ("cboe-us-options", "cboe-us-options:2026", "2026-01-01"),
    ],
)
def test_historical_revisions_abut_without_gaps(registry, series, next_id, next_start):
    revisions = _revisions(registry, series)
    historical = revisions[0]
    successor = revisions[1]
    assert historical.document.calendar_id.endswith(":2023-06-01")
    assert successor.document.calendar_id == next_id
    assert historical.effective_to_utc == successor.effective_from_utc
    assert historical.document.coverage_end == next_start
    assert successor.document.coverage_start == next_start
    assert historical.invalidated_by == successor.document.revision_id
    for left, right in zip(revisions, revisions[1:], strict=False):
        assert left.effective_to_utc == right.effective_from_utc
        assert left.effective_to_utc > left.effective_from_utc


@pytest.mark.parametrize("symbol", ["spy", "qqq"])
def test_instrument_revisions_abut(registry, symbol):
    revisions = registry._instruments[symbol]
    assert [item.document.revision_id for item in revisions] == [
        f"{symbol}:2023-06-01",
        f"{symbol}:2026-12-11",
        f"{symbol}:2026-12-15",
    ]
    for left, right in zip(revisions, revisions[1:], strict=False):
        assert left.effective_to_utc == right.effective_from_utc
        assert left.invalidated_by == right.document.revision_id
    assert revisions[-1].effective_to_utc is None


def test_cboe_history_is_unverified_until_the_csv(registry):
    calendar = registry.select_calendar("cboe-us-options", at("2023-06-01", "12:00"))
    assert calendar.document.calendar_id == "cboe-us-options:2023-06-01"
    assert calendar.document.holiday_calendar_status == "todo-verify"
    with pytest.raises(UnverifiedFactError, match="cboe-us-options.holidays"):
        exchange_open(calendar.document, dt.date(2023, 6, 1))
    current = registry.select_calendar("cboe-us-options", at("2026-01-01", "12:00"))
    assert current.document.calendar_id == "cboe-us-options:2026"
