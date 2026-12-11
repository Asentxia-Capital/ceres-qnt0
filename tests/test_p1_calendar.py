from __future__ import annotations

import ast
import datetime as dt
import json
import re
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from ceres_registry import (
    DefinitionNotEffective,
    OpenValidityError,
    RegistryError,
    RevisionError,
    UnverifiedFactError,
    load_registry,
)
from ceres_registry.timeutil import local_to_utc_ns

P1_CALENDAR_01 = pytest.mark.__getattr__("P1-CALENDAR-01")
P1_CALENDAR_02 = pytest.mark.__getattr__("P1-CALENDAR-02")
P1_CALENDAR_03 = pytest.mark.__getattr__("P1-CALENDAR-03")
P1_CALENDAR_04 = pytest.mark.__getattr__("P1-CALENDAR-04")
P1_CALENDAR_05 = pytest.mark.__getattr__("P1-CALENDAR-05")
P1_CALENDAR_06 = pytest.mark.__getattr__("P1-CALENDAR-06")

NY = ZoneInfo("America/New_York")
SOURCE = "https://www.cboe.com/about/hours/us-options/"
CITE = {
    "url": SOURCE,
    "accessed": "2026-12-11",
    "quote": "synthetic revision fixture",
}
UNVERIFIED_FACTS = (
    "cboe-index.curb.holiday",
    "cme.holiday-calendar",
    "cme.session.curb",
    "cme.session.gth",
    "cme.session.overnight",
    "cme.session.rth",
    "es.expiration.holiday-adjustment",
    "es.last-trading",
    "es.settlement.timing",
    "nq.expiration.holiday-adjustment",
    "nq.last-trading",
    "nq.settlement.timing",
    "qqq.currency",
    "qqq.expiration",
    "qqq.last-trading",
    "qqq.multiplier",
    "qqq.session",
    "qqq.settlement",
    "qqq.settlement-style",
    "qqq.tick",
    "spx.last-trading.half-day",
    "spxo.currency",
    "spxo.last-trading.clock",
    "spxo.multiplier",
    "spxo.tick",
    "spy.currency",
    "spy.expiration",
    "spy.last-trading",
    "spy.multiplier",
    "spy.session",
    "spy.settlement",
    "spy.settlement-style",
    "spy.tick",
    "xsp.last-trading.half-day",
    "xsp.settlement.rounding",
)
CLOCK_LITERAL = re.compile(r"\b\d{1,2}:\d{2}\b")
BANNED_MINUTE_LITERALS = {
    415,
    570,
    575,
    815,
    925,
    930,
    975,
    990,
    1020,
    1215,
    1300,
    1615,
    1700,
    2015,
}


def at(day: str, clock: str) -> int:
    return local_to_utc_ns(dt.date.fromisoformat(day), clock, NY)


def market_hour_literals(source: str) -> list[str]:
    found = [match.group(0) for match in CLOCK_LITERAL.finditer(source)]
    tree = ast.parse(source)
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and node.value in BANNED_MINUTE_LITERALS:
            found.append(str(node.value))
    return found


@pytest.fixture(scope="module")
def registry():
    return load_registry()


@P1_CALENDAR_01
def test_effective_dated_selection_uses_validity_windows(registry) -> None:
    assert registry.symbols() == (
        "ES",
        "NQ",
        "QQQ",
        "SPX",
        "SPXO",
        "SPXW",
        "SPY",
        "XSP",
    )
    with pytest.raises(DefinitionNotEffective):
        registry.select_instrument("SPX", at("2024-03-18", "12:00"))
    selected = registry.select_instrument("SPX", at("2026-07-14", "12:00"))
    assert selected.document.canonical_symbol == "SPX"
    assert selected.document.role == "primary"
    with pytest.raises(DefinitionNotEffective):
        registry.select_instrument("SPXO", at("2026-11-08", "12:00"))
    spxo = registry.select_instrument("SPXO", at("2026-11-09", "00:00"))
    assert spxo.document.role == "retained"
    assert spxo.effective_to_utc is None
    with pytest.raises(DefinitionNotEffective):
        registry.select_instrument("ES", at("2026-12-10", "12:00"))
    assert registry.select_instrument(
        "ES", at("2026-12-11", "00:00")
    ).document.role == ("context")
    with pytest.raises(OpenValidityError):
        registry.to_instrument_definition("XSP", at("2026-07-14", "12:00"))


@P1_CALENDAR_01
def test_verified_terms_and_fail_closed_context_facts(registry) -> None:
    moment = at("2026-07-14", "12:00")
    assert registry.multiplier("SPX", moment) == Decimal("100")
    assert registry.multiplier("XSP", moment) == Decimal("100")
    assert registry.tick_size("SPX", moment, Decimal("2.95")) == Decimal("0.05")
    assert registry.tick_size("SPX", moment, Decimal("3")) == Decimal("0.10")
    assert registry.tick_size("XSP", moment) == Decimal("0.01")
    assert registry.multiplier("ES", at("2026-12-11", "12:00")) == Decimal("50")
    assert registry.tick_size("NQ", at("2026-12-11", "12:00")) == Decimal("0.25")
    with pytest.raises(UnverifiedFactError) as spy_tick:
        registry.tick_size("SPY", at("2026-12-11", "12:00"))
    assert spy_tick.value.fact_id == "spy.tick"
    with pytest.raises(UnverifiedFactError) as rounding:
        registry.require_rounding_mode("XSP", moment)
    assert rounding.value.fact_id == "xsp.settlement.rounding"
    with pytest.raises(UnverifiedFactError) as spxo_clock:
        registry.last_trading_end_utc(
            "SPXO", at("2026-11-18", "12:00"), dt.date(2026, 11, 18)
        )
    assert spxo_clock.value.fact_id == "spxo.last-trading.clock"
    assert registry.unverified_fact_ids() == UNVERIFIED_FACTS


@P1_CALENDAR_02
def test_rth_gth_curb_and_overnight_stay_distinct(registry) -> None:
    tuesday = "2026-06-16"
    assert registry.session_at("SPX", at(tuesday, "09:25")) == "closed"
    assert registry.session_at("SPX", at(tuesday, "09:30")) == "rth"
    assert registry.session_at("SPX", at(tuesday, "10:00")) == "rth"
    assert registry.is_session_open("SPX", "rth", at(tuesday, "16:15")) is False
    assert registry.session_at("SPX", at(tuesday, "16:15")) == "curb"
    assert registry.session_at("SPX", at(tuesday, "16:30")) == "curb"
    assert registry.session_at("SPX", at(tuesday, "17:00")) == "closed"
    assert registry.session_at("SPX", at(tuesday, "18:00")) == "closed"
    assert registry.session_at("SPX", at(tuesday, "20:14")) == "closed"
    assert registry.session_at("SPX", at(tuesday, "20:15")) == "gth"
    assert registry.session_at("SPX", at(tuesday, "21:00")) == "gth"
    gth_instant = at(tuesday, "21:00")
    assert registry.is_session_open("SPX", "gth", gth_instant) is True
    assert registry.is_session_open("SPX", "overnight", gth_instant) is False
    assert registry.is_session_open("SPX", "rth", gth_instant) is False
    assert registry.is_session_open("SPX", "curb", gth_instant) is False
    assert registry.session_at("SPX", at("2026-01-11", "20:15")) == "gth"
    assert registry.session_at("SPX", at("2026-06-12", "20:30")) == "closed"


@P1_CALENDAR_03
def test_dst_changes_utc_offset_without_changing_local_rth(registry) -> None:
    winter = at("2026-01-20", "09:30")
    summer = at("2026-07-14", "09:30")
    assert registry.session_at("SPX", winter) == "rth"
    assert registry.session_at("SPX", summer) == "rth"
    winter_utc = dt.datetime.fromtimestamp(winter / 1_000_000_000, dt.UTC)
    summer_utc = dt.datetime.fromtimestamp(summer / 1_000_000_000, dt.UTC)
    assert (winter_utc.hour, winter_utc.minute) == (14, 30)
    assert (summer_utc.hour, summer_utc.minute) == (13, 30)
    winter_gth = at("2026-01-11", "20:15")
    summer_gth = at("2026-07-12", "20:15")
    assert registry.session_at("SPX", winter_gth) == "gth"
    assert registry.session_at("SPX", summer_gth) == "gth"
    assert dt.datetime.fromtimestamp(winter_gth / 1_000_000_000, dt.UTC).hour == 1
    assert dt.datetime.fromtimestamp(summer_gth / 1_000_000_000, dt.UTC).hour == 0


@P1_CALENDAR_03
def test_am_and_pm_settlement_follow_cited_product_rules(registry) -> None:
    moment = at("2026-07-14", "12:00")
    spxo_moment = at("2026-11-18", "12:00")
    assert registry.settlement_timing("SPX", moment) == "am"
    assert registry.settlement_value_reference("SPX", moment) == "set-opening"
    assert registry.settlement_timing("SPXW", moment) == "pm"
    assert registry.settlement_value_reference("SPXW", moment) == "closing-price"
    assert registry.settlement_timing("SPXO", spxo_moment) == "am"
    assert registry.settlement_value_reference("SPXO", spxo_moment) == "set-opening"
    assert registry.settlement_timing("XSP", moment) == "pm"
    assert registry.settlement_value_reference("XSP", moment) == (
        "one-tenth-spx-official-close"
    )
    with pytest.raises(UnverifiedFactError):
        registry.settlement_timing("ES", at("2026-12-11", "12:00"))
    with pytest.raises(UnverifiedFactError):
        registry.settlement_timing("NQ", at("2026-12-11", "12:00"))


@P1_CALENDAR_04
def test_cboe_holidays_early_closes_and_expirations(registry) -> None:
    assert registry.session_at("SPX", at("2026-01-19", "10:00")) == "gth"
    assert registry.is_session_open("SPX", "rth", at("2026-01-19", "10:00")) is False
    assert registry.is_session_open("SPX", "rth", at("2026-04-03", "10:00")) is False
    assert registry.is_session_open("SPX", "gth", at("2026-04-03", "10:00")) is False
    with pytest.raises(UnverifiedFactError) as holiday_curb:
        registry.is_session_open("SPX", "curb", at("2026-04-03", "16:30"))
    assert holiday_curb.value.fact_id == "cboe-index.curb.holiday"
    assert registry.session_at("SPXW", at("2026-11-27", "10:00")) == "rth"
    assert registry.is_session_open("SPXW", "rth", at("2026-11-27", "14:00")) is False
    with pytest.raises(UnverifiedFactError):
        registry.session_at("SPXW", at("2026-11-27", "14:00"))
    assert registry.is_session_open("SPX", "gth", at("2026-01-01", "08:00")) is False
    assert registry.session_at("SPX", at("2026-01-01", "21:00")) == "gth"
    as_of = at("2026-01-16", "12:00")
    assert registry.is_expiration("SPX", as_of, dt.date(2026, 1, 16)) is True
    assert registry.is_expiration("SPXW", as_of, dt.date(2026, 1, 19)) is False
    assert registry.is_expiration("SPXW", as_of, dt.date(2026, 1, 20)) is True
    assert registry.is_expiration("SPXW", as_of, dt.date(2026, 4, 3)) is False
    assert registry.is_expiration("SPXW", as_of, dt.date(2026, 4, 2)) is True
    assert registry.last_trading_end_utc("SPX", as_of, dt.date(2026, 1, 16)) == at(
        "2026-01-15",
        "17:00",
    )
    assert registry.last_trading_end_utc("SPXW", as_of, dt.date(2026, 1, 16)) == at(
        "2026-01-16",
        "16:00",
    )
    half_day = at("2026-11-27", "12:00")
    assert registry.is_expiration("SPXW", half_day, dt.date(2026, 11, 27)) is True
    assert registry.last_trading_end_utc("SPXW", half_day, dt.date(2026, 11, 27)) == at(
        "2026-11-27",
        "13:00",
    )
    spxo_as_of = at("2026-11-18", "12:00")
    assert registry.is_expiration("SPXO", spxo_as_of, dt.date(2026, 11, 18)) is True
    assert registry.is_expiration("SPXO", spxo_as_of, dt.date(2026, 12, 16)) is True
    assert registry.is_expiration("SPXO", spxo_as_of, dt.date(2026, 11, 19)) is False
    with pytest.raises(UnverifiedFactError) as es_session:
        registry.session_at("ES", at("2026-12-11", "12:00"))
    assert es_session.value.fact_id == "cme.holiday-calendar"


@P1_CALENDAR_05
def test_revision_propagates_and_keeps_the_prior_window(tmp_path: Path) -> None:
    _write_revision_registry(
        tmp_path,
        first_end="2026-07-01",
        second_start="2026-07-01",
        first_rth_end="15:00",
        second_rth_end="16:00",
    )
    registry = load_registry(tmp_path)
    before = registry.select_instrument("SYN", at("2026-06-16", "12:00"))
    after = registry.select_instrument("SYN", at("2026-07-14", "12:00"))
    assert before.document.revision_id == "syn:v1"
    assert after.document.revision_id == "syn:v2"
    assert before.invalidated_by == "syn:v2"
    assert before.effective_to_utc == after.effective_from_utc
    assert registry.multiplier("SYN", at("2026-06-16", "12:00")) == Decimal("100")
    assert registry.multiplier("SYN", at("2026-07-14", "12:00")) == Decimal("50")
    assert registry.session_at("SYN", at("2026-06-16", "15:30")) == "closed"
    assert registry.session_at("SYN", at("2026-07-14", "15:30")) == "rth"
    projected = registry.to_instrument_definition("SYN", at("2026-06-16", "12:00"))
    assert projected.model_dump(mode="json")["multiplier"] == "100"
    with pytest.raises(OpenValidityError):
        registry.to_instrument_definition("SYN", at("2026-07-14", "12:00"))


@P1_CALENDAR_05
def test_revision_gap_fails_closed_and_overlap_is_rejected(tmp_path: Path) -> None:
    gapped = tmp_path / "gap"
    _write_revision_registry(
        gapped,
        first_end="2026-06-01",
        second_start="2026-07-01",
        first_rth_end="15:00",
        second_rth_end="16:00",
    )
    registry = load_registry(gapped)
    with pytest.raises(DefinitionNotEffective):
        registry.select_instrument("SYN", at("2026-06-15", "12:00"))
    overlapped = tmp_path / "overlap"
    _write_revision_registry(
        overlapped,
        first_end="2026-08-01",
        second_start="2026-07-01",
        first_rth_end="15:00",
        second_rth_end="16:00",
    )
    with pytest.raises(RevisionError):
        load_registry(overlapped)


@P1_CALENDAR_06
def test_src_has_no_hard_coded_market_hours() -> None:
    source_root = Path(__file__).resolve().parents[1] / "src"
    offenders: list[str] = []
    for path in sorted(source_root.rglob("*.py")):
        literals = market_hour_literals(path.read_text(encoding="utf-8"))
        offenders.extend(f"{path.name}:{literal}" for literal in literals)
    assert offenders == []


@P1_CALENDAR_06
def test_market_hour_scanner_flags_a_clock_literal() -> None:
    assert market_hour_literals("opens = '09:30'\n") == ["09:30"]
    assert market_hour_literals("limit = 930\n") == ["930"]
    assert market_hour_literals("value = 1\n") == []
    with pytest.raises(RegistryError):
        load_registry(Path(__file__).resolve().parent)


def _write_revision_registry(
    root: Path,
    *,
    first_end: str,
    second_start: str,
    first_rth_end: str,
    second_rth_end: str,
) -> None:
    calendars = root / "calendars"
    instruments = root / "instruments"
    calendars.mkdir(parents=True)
    instruments.mkdir(parents=True)
    _dump(
        calendars / "v1.json",
        _calendar("synthetic:v1", "2026-01-01", first_end, first_rth_end),
    )
    _dump(
        calendars / "v2.json",
        _calendar("synthetic:v2", second_start, None, second_rth_end),
    )
    _dump(
        instruments / "v1.json", _instrument("syn:v1", "100", "2026-01-01", first_end)
    )
    _dump(
        instruments / "v2.json",
        _instrument("syn:v2", "50", second_start, None),
    )


def _calendar(
    revision_id: str,
    start: str,
    end: str | None,
    rth_end: str,
) -> dict[str, object]:
    absent = {
        "status": "verified-not-listed",
        "windows": [],
        "citations": [CITE],
        "note": "fixture",
    }
    return {
        "registry_version": "1",
        "calendar_id": revision_id,
        "series_id": "synthetic",
        "revision_id": revision_id,
        "timezone": "America/New_York",
        "effective_from_local": {
            "date": start,
            "time": "00:00",
            "timezone": "America/New_York",
        },
        "effective_to_local": None
        if end is None
        else {"date": end, "time": "00:00", "timezone": "America/New_York"},
        "coverage_start": "2026-01-01",
        "coverage_end": "2027-01-01",
        "holiday_list": "complete",
        "exchange_open_basis": "rth",
        "holiday_calendar_status": "verified",
        "holiday_fact_id": "synthetic.holidays",
        "sessions": [
            {
                "kind": "rth",
                "status": "verified",
                "fact_id": "synthetic.rth",
                "windows": [
                    {
                        "start_weekday": day,
                        "start_local": "09:30",
                        "end_weekday": day,
                        "end_local": rth_end,
                    }
                    for day in range(5)
                ],
                "citations": [CITE],
            },
            {**absent, "kind": "gth", "fact_id": "synthetic.gth"},
            {**absent, "kind": "curb", "fact_id": "synthetic.curb"},
            {**absent, "kind": "overnight", "fact_id": "synthetic.overnight"},
        ],
        "holidays": [],
        "citations": [CITE],
    }


def _instrument(
    revision_id: str,
    multiplier: str,
    start: str,
    end: str | None,
) -> dict[str, object]:
    return {
        "registry_version": "1",
        "series_id": "syn",
        "revision_id": revision_id,
        "instrument_id": revision_id,
        "canonical_symbol": "SYN",
        "source_symbol": "SYN",
        "product_type": "option",
        "role": "primary",
        "currency": {
            "status": "verified",
            "fact_id": "syn.currency",
            "value": "USD",
            "citations": [CITE],
        },
        "multiplier": {
            "status": "verified",
            "fact_id": "syn.multiplier",
            "value": multiplier,
            "citations": [CITE],
        },
        "tick_schedule": {
            "status": "verified",
            "fact_id": "syn.tick",
            "tiers": [{"relation": "all", "tick": "0.01"}],
            "citations": [CITE],
        },
        "settlement_style": {
            "status": "verified",
            "fact_id": "syn.settlement-style",
            "value": "cash",
            "citations": [CITE],
        },
        "settlement": {
            "status": "verified",
            "fact_id": "syn.settlement",
            "timing": "pm",
            "value_reference": "fixture",
            "citations": [CITE],
        },
        "expiration": {
            "status": "todo-verify",
            "fact_id": "syn.expiration",
            "listing_type": "explicit-dates",
            "note": "fixture",
        },
        "last_trading": {
            "status": "todo-verify",
            "fact_id": "syn.last-trading",
            "note": "fixture",
        },
        "session_calendar_series": "synthetic",
        "effective_from_local": {
            "date": start,
            "time": "00:00",
            "timezone": "America/New_York",
        },
        "effective_to_local": None
        if end is None
        else {"date": end, "time": "00:00", "timezone": "America/New_York"},
        "source": SOURCE,
        "citations": [CITE],
    }


def _dump(path: Path, payload: dict[str, object]) -> None:
    path.write_text(json.dumps(payload), encoding="utf-8")
