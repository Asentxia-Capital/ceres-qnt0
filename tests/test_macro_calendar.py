import datetime as dt
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from ceres_features.macro_calendar import (
    MacroEvent,
    MacroSchedule,
    MacroStandDownPolicy,
    evaluate_macro_stand_down,
    load_macro_schedule,
)
from ceres_registry.timeutil import local_to_utc_ns

NS = 1_000_000_000
MINUTE = 60 * NS
FEB = dt.date(2027, 2, 5)
ROOT = Path(__file__).parents[1]
POLICY = MacroStandDownPolicy(
    before_ns=5 * MINUTE, after_ns=10 * MINUTE, max_schedule_age_ns=120 * MINUTE
)


def at(day, clock):
    seconds = int(clock[6:]) if len(clock) > 5 else 0
    return local_to_utc_ns(day, clock[:5], ZoneInfo("America/New_York")) + seconds * NS


def snapshot(revision, observed, *events, **coverage):
    return MacroSchedule(
        revision=revision,
        observed_utc=at(FEB, observed),
        events=events,
        **{
            "coverage_start_utc": at(FEB, "07:00"),
            "coverage_end_utc": at(FEB, "11:00"),
            **coverage,
        },
    )


def payroll(clock):
    return MacroEvent(
        event_id="nfp:2027-01",
        kind="NFP",
        scheduled_utc=at(FEB, clock),
        source_url="https://www.bls.gov/schedule/news_release/empsit.htm",
    )


@pytest.mark.parametrize(
    ("clock", "blocked"),
    [("08:24:59", False), ("08:25", True), ("08:40", True), ("08:40:01", False)],
)
def test_stand_down_at_both_inclusive_boundaries(clock, blocked):
    schedule = snapshot("first", "08:00", payroll("08:30"))
    assessment = evaluate_macro_stand_down((schedule,), at(FEB, clock), POLICY)
    assert assessment.status == "available" and assessment.stand_down is blocked
    assert bool(assessment.active_events) is blocked


def test_reschedule_and_cancellation_only_apply_when_observed():
    first = snapshot("first", "08:00", payroll("08:30"))
    moved = snapshot("moved", "08:27", payroll("09:00"))
    canceled = snapshot("canceled", "08:58")
    revisions = (canceled, first, moved)
    assert evaluate_macro_stand_down(revisions, at(FEB, "08:26"), POLICY).stand_down
    assert not evaluate_macro_stand_down(revisions, at(FEB, "08:27"), POLICY).stand_down
    assert evaluate_macro_stand_down(revisions, at(FEB, "08:57"), POLICY).stand_down
    assert not evaluate_macro_stand_down(revisions, at(FEB, "08:58"), POLICY).stand_down


def test_stale_unknown_uncovered_or_ambiguous_schedule_cannot_clear_stand_down():
    first = snapshot("first", "08:00", payroll("08:30"))
    newer = snapshot("duplicate", "08:00")
    for records, clock, expected in (
        ((first,), "07:59", "unavailable"),
        ((first, newer), "08:20", "unavailable"),
        ((first,), "10:00:01", "stale"),
        ((snapshot("short", "10:49"),), "10:56", "outside-coverage"),
        ((snapshot("start", "07:00"),), "07:09:59", "outside-coverage"),
    ):
        result = evaluate_macro_stand_down(records, at(FEB, clock), POLICY)
        assert result.status == expected and result.stand_down is None
    with pytest.raises(ValueError, match="identities"):
        snapshot("bad", "08:00", payroll("08:30"), payroll("09:00"))


def test_public_schedule_has_distinct_2027_releases_and_dst_adjustment():
    schedule = load_macro_schedule(ROOT / "config/macro-calendar-2027.json")
    assert len(schedule.events) == 31
    assert sum(event.kind == "FOMC" for event in schedule.events) == 7
    assert all(
        event.scheduled_utc != at(dt.date(2027, 10, 27), "14:00")
        for event in schedule.events
    )
    releases = {event.event_id: event.scheduled_utc for event in schedule.events}
    assert releases["cpi:2026-12"] == at(dt.date(2027, 1, 13), "08:30")
    assert releases["nfp:2026-12"] == at(dt.date(2027, 1, 8), "08:30")
    assert releases["nfp:2027-03"] == at(dt.date(2027, 4, 2), "08:30")
    assert releases["cpi:2026-12"] // NS % 86400 == 13 * 3600 + 30 * 60
    assert releases["nfp:2027-03"] // NS % 86400 == 12 * 3600 + 30 * 60
