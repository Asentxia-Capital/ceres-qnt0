"""Public exchange schedule facts and synthetic exception fault probes."""

from __future__ import annotations

import datetime as dt
import json
import shutil
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from ceres_registry import (
    CalendarCoverageError,
    RegistryError,
    UnverifiedFactError,
    load_registry,
)
from ceres_registry.resolve import exchange_open, is_early_close
from ceres_registry.timeutil import local_to_utc_ns

DATA = Path(__file__).parents[1] / "src" / "ceres_registry" / "data"


def at(day: str, clock: str, zone: str = "America/New_York") -> int:
    return local_to_utc_ns(dt.date.fromisoformat(day), clock, ZoneInfo(zone))


@pytest.fixture(scope="module")
def registry():
    return load_registry()


@pytest.mark.parametrize("symbol", ["SPY", "QQQ"])
def test_core_session_binding_and_revision_boundary(registry, symbol) -> None:
    before = at("2026-12-14", "12:00")
    prior = registry.select_instrument(symbol, before)
    assert prior.document.revision_id == f"{symbol.lower()}:2026-12-11"
    assert prior.document.session.status == "verified"
    assert registry.is_session_open(symbol, "rth", before)
    resolved = registry.select_instrument(symbol, at("2026-12-15", "12:00"))
    assert resolved.document.session.status == "verified"
    assert resolved.document.revision_id == f"{symbol.lower()}:2026-12-15"
    assert resolved.document.session.citations
    for clock, expected in [
        ("09:29", False),
        ("09:30", True),
        ("15:59", True),
        ("16:00", False),
    ]:
        assert (
            registry.is_session_open(symbol, "rth", at("2027-03-08", clock)) is expected
        )
    with pytest.raises(UnverifiedFactError):
        registry.is_session_open(symbol, "gth", at("2027-03-08", "21:00"))


@pytest.mark.parametrize("symbol", ["SPY", "QQQ"])
@pytest.mark.parametrize(
    "day",
    [
        "2026-12-25",
        "2027-01-01",
        "2027-01-18",
        "2027-02-15",
        "2027-03-26",
        "2027-05-31",
        "2027-06-18",
        "2027-07-05",
        "2027-09-06",
        "2027-11-25",
        "2027-12-24",
    ],
)
def test_equity_holidays(registry, symbol, day) -> None:
    assert not registry.is_session_open(symbol, "rth", at(day, "12:00"))
    name = registry.select_instrument(
        symbol, at(day, "12:00")
    ).document.session_calendar_series
    cal = registry.select_calendar(name, at(day, "12:00")).document
    assert not exchange_open(cal, dt.date.fromisoformat(day))


@pytest.mark.parametrize("symbol", ["SPY", "QQQ"])
@pytest.mark.parametrize("day", ["2026-12-24", "2027-11-26"])
def test_equity_half_days_have_exact_end(registry, symbol, day) -> None:
    assert registry.is_session_open(symbol, "rth", at(day, "12:59"))
    assert not registry.is_session_open(symbol, "rth", at(day, "13:00"))
    name = registry.select_instrument(
        symbol, at(day, "12:00")
    ).document.session_calendar_series
    cal = registry.select_calendar(name, at(day, "12:00")).document
    assert exchange_open(cal, dt.date.fromisoformat(day))
    assert is_early_close(cal, dt.date.fromisoformat(day))


@pytest.mark.parametrize(
    "symbol,clock,zone",
    [
        ("SPY", "09:30", "America/New_York"),
        ("QQQ", "09:30", "America/New_York"),
        ("VX", "08:30", "America/Chicago"),
        ("ES", "08:30", "America/Chicago"),
    ],
)
@pytest.mark.parametrize(
    "before,after,delta",
    [("2027-03-12", "2027-03-15", -1), ("2027-11-05", "2027-11-08", 1)],
)
def test_dst_keeps_local_session_and_changes_utc(
    registry, symbol, clock, zone, before, after, delta
) -> None:
    first, second = at(before, clock, zone), at(after, clock, zone)
    expected = "globex" if symbol == "ES" else "rth"
    assert registry.session_at(symbol, first) == expected
    assert registry.session_at(symbol, second) == expected
    first_utc = dt.datetime.fromtimestamp(first / 1_000_000_000, dt.UTC)
    second_utc = dt.datetime.fromtimestamp(second / 1_000_000_000, dt.UTC)
    assert second_utc.hour - first_utc.hour == delta


def test_cme_date_inventory_is_verified_but_holiday_hours_are_not(registry) -> None:
    moment = at("2027-03-15", "12:00")
    current = registry.select_calendar("cme-globex-equity-index", moment).document
    assert current.holiday_calendar_status == "verified"
    assert current.holiday_list == "complete" and current.citations
    for day in [
        "2026-12-24",
        "2026-12-25",
        "2026-12-26",
        "2026-12-31",
        "2027-01-01",
        "2027-01-03",
        "2027-01-18",
        "2027-11-24",
        "2027-11-25",
        "2027-11-26",
        "2027-12-31",
    ]:
        with pytest.raises(UnverifiedFactError, match=f"cme.{day}.globex"):
            registry.session_at("ES", at(day, "12:00", "America/Chicago"))
        with pytest.raises(UnverifiedFactError):
            registry.is_session_open(
                "NQ", "globex", at(day, "12:00", "America/Chicago")
            )
    assert registry.session_at("ES", at("2027-03-15", "12:00")) == "globex"
    assert (
        registry.session_at("ES", at("2027-03-15", "15:20", "America/Chicago"))
        == "closed"
    )
    assert not registry.is_session_open(
        "ES", "globex", at("2027-03-15", "15:20", "America/Chicago")
    )
    with pytest.raises(UnverifiedFactError, match="cme.holiday-calendar"):
        registry.session_at("ES", at("2026-12-14", "12:00"))
    # Exceptions are visible to the public unresolved-fact inventory.
    assert "cme.2027-01-03.globex" in registry.unverified_fact_ids()


def test_cfe_regular_and_extended_sessions_and_half_day(registry) -> None:
    zone = "America/Chicago"
    for day, clock, expected in [
        ("2027-03-14", "16:59", "closed"),
        ("2027-03-14", "17:00", "gth"),
        ("2027-03-15", "08:29", "gth"),
        ("2027-03-15", "08:30", "rth"),
        ("2027-03-15", "15:00", "gth"),
        ("2027-03-15", "16:00", "closed"),
    ]:
        assert registry.session_at("VX", at(day, clock, zone)) == expected
    assert registry.is_session_open("VX", "rth", at("2026-12-24", "12:14", zone))
    assert not registry.is_session_open("VX", "rth", at("2026-12-24", "12:15", zone))
    for day in ["2026-12-25", "2027-01-18", "2027-03-26", "2027-12-24"]:
        assert not registry.is_session_open("VX", "rth", at(day, "09:00", zone))
        with pytest.raises(UnverifiedFactError):
            registry.session_at("VX", at(day, "09:00", zone))
    with pytest.raises(UnverifiedFactError):
        registry.is_session_open("VX", "gth", at("2026-12-23", "18:00", zone))


@pytest.mark.parametrize("symbol", ["VIX", "VIX9D", "VIX1D", "VIX3M"])
def test_index_identity_does_not_inherit_derivative_terms(registry, symbol) -> None:
    moment = at("2027-03-15", "12:00")
    item = registry.select_instrument(symbol, moment).document
    assert item.product_type == "index" and item.citations
    for call in [registry.multiplier, registry.tick_size, registry.session_at]:
        with pytest.raises(UnverifiedFactError):
            call(symbol, moment)
    with pytest.raises(UnverifiedFactError):
        registry.is_expiration(symbol, moment, dt.date(2027, 3, 15))


def test_vx_terms_are_partial_and_series_is_not_a_dated_contract(registry) -> None:
    moment = at("2027-03-15", "12:00")
    assert registry.select_instrument("VX", moment).document.product_type == "future"
    assert registry.multiplier("VX", moment) == Decimal("1000")
    with pytest.raises(UnverifiedFactError):
        registry.tick_size("VX", moment)
    with pytest.raises(UnverifiedFactError):
        registry.is_expiration("VX", moment, dt.date(2027, 3, 17))


@pytest.mark.parametrize("symbol", ["SPY", "QQQ", "VX", "ES"])
def test_new_calendar_coverage_is_bounded(registry, symbol) -> None:
    with pytest.raises(CalendarCoverageError):
        registry.session_at(symbol, at("2028-01-03", "12:00"))


def test_exception_clips_only_its_civil_date(tmp_path) -> None:
    shutil.copytree(DATA, tmp_path / "data")
    path = tmp_path / "data/calendars/cfe-vx.json"
    data = json.loads(path.read_text())
    data["session_exceptions"] = [
        {
            "date": "2027-03-15",
            "overrides": {
                "gth": {
                    "status": "todo-verify",
                    "fact_id": "synthetic.gth",
                    "note": "Synthetic unknown civil-date period.",
                }
            },
            "source_text": "Synthetic exception clipping probe.",
            "citations": data["citations"],
        }
    ]
    path.write_text(json.dumps(data))
    reg = load_registry(tmp_path / "data")
    zone = "America/Chicago"
    assert reg.session_at("VX", at("2027-03-14", "23:59", zone)) == "gth"
    with pytest.raises(UnverifiedFactError, match="synthetic.gth"):
        reg.session_at("VX", at("2027-03-15", "00:00", zone))
    assert reg.session_at("VX", at("2027-03-15", "10:00", zone)) == "rth"
    assert reg.session_at("VX", at("2027-03-16", "00:00", zone)) == "gth"


@pytest.mark.parametrize(
    "fault",
    [
        "duplicate",
        "outside-coverage",
        "outside-day",
        "missing-citation",
        "absent-kind",
        "bad-date",
        "false-half-day",
        "unmarked-half-day",
    ],
)
def test_invalid_exception_documents_are_rejected(tmp_path, fault) -> None:
    shutil.copytree(DATA, tmp_path / "data")
    path = tmp_path / "data/calendars/nyse-arca-core.json"
    data = json.loads(path.read_text())
    item = next(row for row in data["session_exceptions"] if row["early_close"])
    if fault == "duplicate":
        data["session_exceptions"].append(item)
    elif fault == "outside-coverage":
        item["date"] = "2028-01-01"
    elif fault == "outside-day":
        civil = dt.date.fromisoformat(item["date"])
        item["overrides"]["rth"]["windows"][0]["end_date"] = (
            civil + dt.timedelta(days=1)
        ).isoformat()
    elif fault == "missing-citation":
        item["citations"] = []
    elif fault == "absent-kind":
        item["overrides"]["globex"] = item["overrides"]["rth"]
    elif fault == "bad-date":
        item["date"] = "2027-02-30"
    elif fault == "false-half-day":
        item["overrides"]["rth"]["windows"] = []
    else:
        item["early_close"] = False
    path.write_text(json.dumps(data))
    with pytest.raises(RegistryError):
        load_registry(tmp_path / "data")
