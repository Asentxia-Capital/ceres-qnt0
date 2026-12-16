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
    CalendarCoverageError,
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
    "cboe-index.rth.early-close-end",
    "cme.holiday-calendar",
    "cme.session.curb",
    "cme.session.gth",
    "cme.session.midday-halt",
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
    "spxw.last-trading.half-day",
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
BANNED_INTS = {
    415,
    565,
    570,
    575,
    780,
    815,
    925,
    930,
    960,
    975,
    990,
    1020,
    1215,
    1300,
    1615,
    1700,
    2015,
    34200,
}
COMPACT_CLOCKS = {
    "0415",
    "0815",
    "0925",
    "0930",
    "1300",
    "1315",
    "1330",
    "1615",
    "1700",
    "2015",
}


def at(day: str, clock: str) -> int:
    return local_to_utc_ns(dt.date.fromisoformat(day), clock, NY)


def _folded_int(node: ast.AST) -> int | None:
    if isinstance(node, ast.Constant) and type(node.value) is int:
        return node.value
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.USub):
        inner = _folded_int(node.operand)
        return None if inner is None else -inner
    if not isinstance(node, ast.BinOp) or not isinstance(
        node.op, (ast.Add, ast.Sub, ast.Mult)
    ):
        return None
    left = _folded_int(node.left)
    right = _folded_int(node.right)
    if left is None or right is None:
        return None
    if isinstance(node.op, ast.Add):
        return left + right
    if isinstance(node.op, ast.Sub):
        return left - right
    return left * right


def _constant_time_call(node: ast.AST) -> bool:
    if not isinstance(node, ast.Call):
        return False
    func = node.func
    is_time = (isinstance(func, ast.Name) and func.id == "time") or (
        isinstance(func, ast.Attribute) and func.attr == "time"
    )
    if not is_time:
        return False
    args = [*node.args, *(keyword.value for keyword in node.keywords)]
    return bool(args) and all(
        isinstance(arg, ast.Constant) and type(arg.value) is int for arg in args
    )


def market_hour_literals(source: str) -> list[str]:
    found = [match.group(0) for match in CLOCK_LITERAL.finditer(source)]
    tree = ast.parse(source)
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and type(node.value) is int:
            if node.value in BANNED_INTS:
                found.append(str(node.value))
        elif isinstance(node, ast.Constant) and node.value in COMPACT_CLOCKS:
            found.append(str(node.value))
        elif isinstance(node, ast.BinOp):
            folded = _folded_int(node)
            if folded in BANNED_INTS:
                found.append(str(folded))
        elif _constant_time_call(node):
            found.append("datetime.time")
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
        "VIX",
        "VIX1D",
        "VIX3M",
        "VIX9D",
        "VX",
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
    # Prior revisions retain their unresolved facts after R1 adds new revisions.
    assert set(UNVERIFIED_FACTS) <= set(registry.unverified_fact_ids())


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
    with pytest.raises(UnverifiedFactError) as early_rth:
        registry.is_session_open("SPX", "rth", at("2026-11-27", "13:05"))
    assert early_rth.value.fact_id == "cboe-index.rth.early-close-end"
    with pytest.raises(UnverifiedFactError):
        registry.session_at("SPX", at("2026-11-27", "13:05"))
    assert registry.is_session_open("SPXW", "gth", at("2026-11-27", "08:00")) is True
    assert registry.is_session_open("SPX", "gth", at("2026-11-26", "10:00")) is True
    assert registry.is_session_open("SPX", "gth", at("2026-11-26", "11:30")) is False
    assert registry.is_session_open("SPX", "gth", at("2026-12-24", "08:00")) is True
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
    assert registry.is_expiration("SPXW", half_day, dt.date(2026, 11, 26)) is False
    assert registry.is_expiration("SPXW", half_day, dt.date(2026, 11, 25)) is True
    for expiration in (
        dt.date(2026, 11, 27),
        dt.date(2026, 12, 24),
        dt.date(2027, 11, 26),
    ):
        with pytest.raises(UnverifiedFactError) as cutoff:
            registry.last_trading_end_utc("SPXW", half_day, expiration)
        assert cutoff.value.fact_id == "spxw.last-trading.half-day"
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


@P1_CALENDAR_06
def test_market_hour_scanner_flags_bypass_attempts() -> None:
    samples = (
        "cutoff = datetime.time(9, 30)\n",
        "minutes = 960\n",
        "minutes = 780\n",
        "minutes = 565\n",
        "minutes = 9 * 60 + 30\n",
        "seconds = 34200\n",
        "compact = '0930'\n",
    )
    for sample in samples:
        assert market_hour_literals(sample), sample


@P1_CALENDAR_01
def test_loader_rejects_a_directory_without_registry_files() -> None:
    with pytest.raises(RegistryError):
        load_registry(Path(__file__).resolve().parent)


@P1_CALENDAR_01
def test_timestamps_and_premiums_reject_non_exact_values(registry) -> None:
    moment = at("2026-07-14", "12:00")
    with pytest.raises(RegistryError):
        registry.select_instrument("SPX", 1.0)
    with pytest.raises(RegistryError):
        registry.session_at("SPX", True)
    with pytest.raises(RegistryError):
        registry.is_session_open("SPX", "rth", False)
    with pytest.raises(RegistryError):
        registry.multiplier("SPX", 2**63)
    with pytest.raises(RegistryError):
        registry.last_trading_end_utc("SPX", -(2**63) - 1, dt.date(2026, 1, 16))
    assert (
        registry.select_instrument("SPX", 2**63 - 1).document.canonical_symbol == "SPX"
    )
    with pytest.raises(DefinitionNotEffective):
        registry.select_calendar("cboe-us-options", -(2**63))
    for premium in (1.5, True, 3, Decimal("NaN"), Decimal("Infinity")):
        with pytest.raises(RegistryError):
            registry.tick_size("SPX", moment, premium)


@P1_CALENDAR_03
def test_dst_transitions_and_invalid_local_times(registry) -> None:
    with pytest.raises(RegistryError):
        local_to_utc_ns(dt.date(2026, 3, 8), "02:30", NY)
    with pytest.raises(RegistryError):
        local_to_utc_ns(dt.date(2026, 11, 1), "01:30", NY)
    spring = at("2026-03-09", "09:30")
    autumn = at("2026-11-02", "09:30")
    assert registry.session_at("SPX", spring) == "rth"
    assert registry.session_at("SPX", autumn) == "rth"
    spring_utc = dt.datetime.fromtimestamp(spring / 1_000_000_000, dt.UTC)
    autumn_utc = dt.datetime.fromtimestamp(autumn / 1_000_000_000, dt.UTC)
    assert (spring_utc.hour, spring_utc.minute) == (13, 30)
    assert (autumn_utc.hour, autumn_utc.minute) == (14, 30)
    spring_gth = at("2026-03-08", "20:15")
    fall_gth = at("2026-11-01", "20:15")
    assert registry.session_at("SPX", spring_gth) == "gth"
    assert registry.session_at("SPX", fall_gth) == "gth"
    assert dt.datetime.fromtimestamp(spring_gth / 1_000_000_000, dt.UTC).hour == 0
    assert dt.datetime.fromtimestamp(fall_gth / 1_000_000_000, dt.UTC).hour == 1


@P1_CALENDAR_03
def test_loader_rejects_invalid_zone_date_and_duplicate_keys(tmp_path: Path) -> None:
    zoned = tmp_path / "zone"
    _write_revision_registry(
        zoned,
        first_end="2026-07-01",
        second_start="2026-07-01",
        first_rth_end="15:00",
        second_rth_end="16:00",
    )
    calendar_path = zoned / "calendars" / "v1.json"
    calendar_path.write_text(
        calendar_path.read_text(encoding="utf-8").replace(
            "America/New_York", "Not/AZone"
        ),
        encoding="utf-8",
    )
    with pytest.raises(RegistryError):
        load_registry(zoned)
    dated = tmp_path / "date"
    _write_revision_registry(
        dated,
        first_end="2026-07-01",
        second_start="2026-07-01",
        first_rth_end="15:00",
        second_rth_end="16:00",
    )
    dated_path = dated / "calendars" / "v1.json"
    dated_path.write_text(
        dated_path.read_text(encoding="utf-8").replace("2026-01-01", "2026-13-40", 1),
        encoding="utf-8",
    )
    with pytest.raises(RegistryError):
        load_registry(dated)
    duplicated = tmp_path / "duplicate"
    _write_revision_registry(
        duplicated,
        first_end="2026-07-01",
        second_start="2026-07-01",
        first_rth_end="15:00",
        second_rth_end="16:00",
    )
    duplicate_path = duplicated / "instruments" / "v1.json"
    duplicate_path.write_text(
        duplicate_path.read_text(encoding="utf-8").replace(
            "{",
            '{"series_id": "syn", ',
            1,
        ),
        encoding="utf-8",
    )
    with pytest.raises(RegistryError):
        load_registry(duplicated)


@P1_CALENDAR_04
def test_spx_holiday_shifts_and_later_holiday_rows(registry) -> None:
    june_2026 = at("2026-06-18", "12:00")
    assert registry.is_expiration("SPX", june_2026, dt.date(2026, 6, 19)) is False
    assert registry.is_expiration("SPX", june_2026, dt.date(2026, 6, 18)) is True
    june_2027 = at("2027-06-17", "12:00")
    assert registry.is_expiration("SPX", june_2027, dt.date(2027, 6, 18)) is False
    assert registry.is_expiration("SPX", june_2027, dt.date(2027, 6, 17)) is True
    later = at("2027-06-18", "10:00")
    assert registry.is_session_open("SPX", "rth", at("2027-01-01", "10:00")) is False
    assert registry.is_session_open("SPX", "rth", at("2027-03-26", "10:00")) is False
    assert registry.is_session_open("SPX", "rth", later) is False
    assert registry.is_session_open("SPX", "rth", at("2027-11-25", "10:00")) is False
    assert registry.is_session_open("SPX", "rth", at("2027-12-24", "10:00")) is False
    with pytest.raises(UnverifiedFactError) as early:
        registry.is_session_open("SPX", "rth", at("2027-11-26", "13:05"))
    assert early.value.fact_id == "cboe-index.rth.early-close-end"
    with pytest.raises(UnverifiedFactError) as halt:
        registry.is_session_open("ES", "midday-halt", at("2026-12-11", "16:20"))
    assert halt.value.fact_id == "cme.session.midday-halt"


@P1_CALENDAR_04
def test_expiration_scan_stays_inside_coverage(registry) -> None:
    opening = at("2026-01-02", "12:00")
    assert registry.is_expiration("SPXW", opening, dt.date(2026, 1, 2)) is True
    assert registry.is_expiration("SPXW", opening, dt.date(2026, 1, 1)) is False
    with pytest.raises(CalendarCoverageError):
        registry.is_expiration("SPXW", opening, dt.date(2025, 12, 31))
    closing = at("2027-12-31", "12:00")
    assert registry.is_expiration("SPXW", closing, dt.date(2027, 12, 31)) is True
    assert registry.is_expiration("SPX", closing, dt.date(2027, 12, 31)) is False
    with pytest.raises(CalendarCoverageError):
        registry.is_expiration("SPXW", closing, dt.date(2028, 1, 1))


@P1_CALENDAR_04
def test_holiday_rules_reject_weekends_and_unmarked_early_closes(
    tmp_path: Path,
) -> None:
    weekend = tmp_path / "weekend"
    _write_revision_registry(
        weekend,
        first_end="2026-07-01",
        second_start="2026-07-01",
        first_rth_end="15:00",
        second_rth_end="16:00",
    )
    _add_holiday(weekend / "calendars" / "v1.json", "2026-01-03", early_close=False)
    with pytest.raises(RegistryError):
        load_registry(weekend)
    unmarked = tmp_path / "unmarked"
    _write_revision_registry(
        unmarked,
        first_end="2026-07-01",
        second_start="2026-07-01",
        first_rth_end="15:00",
        second_rth_end="16:00",
    )
    _add_holiday(unmarked / "calendars" / "v1.json", "2026-01-05", early_close=True)
    with pytest.raises(RegistryError):
        load_registry(unmarked)


@P1_CALENDAR_05
def test_revision_identity_cannot_drift(tmp_path: Path) -> None:
    duplicated_revision = tmp_path / "revision"
    _write_revision_registry(
        duplicated_revision,
        first_end="2026-07-01",
        second_start="2026-07-01",
        first_rth_end="15:00",
        second_rth_end="16:00",
    )
    _rewrite_instrument(
        duplicated_revision / "instruments" / "v2.json",
        revision_id="syn:v1",
    )
    with pytest.raises(RevisionError):
        load_registry(duplicated_revision)
    duplicated_instrument = tmp_path / "instrument"
    _write_revision_registry(
        duplicated_instrument,
        first_end="2026-07-01",
        second_start="2026-07-01",
        first_rth_end="15:00",
        second_rth_end="16:00",
    )
    _rewrite_instrument(
        duplicated_instrument / "instruments" / "v2.json",
        instrument_id="syn:v1",
    )
    with pytest.raises(RevisionError):
        load_registry(duplicated_instrument)
    drifted = tmp_path / "drift"
    _write_revision_registry(
        drifted,
        first_end="2026-07-01",
        second_start="2026-07-01",
        first_rth_end="15:00",
        second_rth_end="16:00",
    )
    _rewrite_instrument(
        drifted / "instruments" / "v2.json",
        product_type="future",
    )
    with pytest.raises(RevisionError):
        load_registry(drifted)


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


def _rewrite_instrument(path: Path, **updates: str) -> None:
    payload = json.loads(path.read_text(encoding="utf-8"))
    payload.update(updates)
    _dump(path, payload)


def _add_holiday(path: Path, day: str, *, early_close: bool) -> None:
    payload = json.loads(path.read_text(encoding="utf-8"))
    payload["holidays"] = [
        {
            "name": "Fixture",
            "date": day,
            "early_close": early_close,
            "rth": {
                "status": "verified",
                "fact_id": "synthetic.rth.holiday",
                "windows": [],
            },
            "gth": {
                "status": "verified",
                "fact_id": "synthetic.gth.holiday",
                "windows": [],
            },
            "curb": {
                "status": "todo-verify",
                "fact_id": "synthetic.curb.holiday",
                "note": "fixture",
            },
            "source_text": "fixture",
            "citations": [CITE],
        }
    ]
    _dump(path, payload)
