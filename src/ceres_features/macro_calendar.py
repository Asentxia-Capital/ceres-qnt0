"""Offline, point-in-time macro schedule and stand-down evaluation."""

from pathlib import Path
from typing import Literal

from pydantic import Field, model_validator

from ceres_contracts.contracts import CeresBaseModel, NanosecondTimestamp

MacroKind = Literal["FOMC", "CPI", "NFP"]
MacroStatus = Literal["available", "unavailable", "stale", "outside-coverage"]


class MacroEvent(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    event_id: str = Field(min_length=1)
    kind: MacroKind
    scheduled_utc: NanosecondTimestamp
    source_url: str = Field(pattern=r"^https://")


class MacroSchedule(CeresBaseModel):
    """A complete observed revision, including changes and cancellations."""

    schema_version: Literal["1.0.0"] = "1.0.0"
    revision: str = Field(min_length=1)
    observed_utc: NanosecondTimestamp
    coverage_start_utc: NanosecondTimestamp
    coverage_end_utc: NanosecondTimestamp
    events: tuple[MacroEvent, ...]

    @model_validator(mode="after")
    def check_coverage(self) -> "MacroSchedule":
        if self.coverage_start_utc >= self.coverage_end_utc:
            raise ValueError("macro schedule coverage must be nonempty")
        if len({event.event_id for event in self.events}) != len(self.events):
            raise ValueError("macro event identities must be unique within a revision")
        if any(
            not self.coverage_start_utc <= event.scheduled_utc < self.coverage_end_utc
            for event in self.events
        ):
            raise ValueError("macro event falls outside revision coverage")
        return self


class MacroStandDownPolicy(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    before_ns: int = Field(strict=True, ge=0)
    after_ns: int = Field(strict=True, ge=0)
    max_schedule_age_ns: int = Field(strict=True, gt=0)


class MacroStandDown(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    status: MacroStatus
    stand_down: bool | None = None
    revision: str | None = None
    active_events: tuple[MacroEvent, ...] = ()


def load_macro_schedule(path: Path) -> MacroSchedule:
    return MacroSchedule.model_validate_json(path.read_bytes())


def evaluate_macro_stand_down(
    schedules: tuple[MacroSchedule, ...],
    as_of_utc: NanosecondTimestamp,
    policy: MacroStandDownPolicy,
) -> MacroStandDown:
    """Use the most recent visible whole revision and inclusive event windows."""
    if type(as_of_utc) is not int or not 0 <= as_of_utc < 2**63:
        raise ValueError("as-of UTC must be a nonnegative nanosecond timestamp")
    visible = tuple(
        schedule for schedule in schedules if schedule.observed_utc <= as_of_utc
    )
    if not visible:
        return MacroStandDown(status="unavailable")
    latest_time = max(schedule.observed_utc for schedule in visible)
    latest = tuple(
        schedule for schedule in visible if schedule.observed_utc == latest_time
    )
    if len(latest) != 1:
        return MacroStandDown(status="unavailable")
    schedule = latest[0]
    if as_of_utc - schedule.observed_utc > policy.max_schedule_age_ns:
        return MacroStandDown(status="stale", revision=schedule.revision)
    first = as_of_utc - policy.after_ns
    last = as_of_utc + policy.before_ns
    if not schedule.coverage_start_utc <= first <= last < schedule.coverage_end_utc:
        return MacroStandDown(status="outside-coverage", revision=schedule.revision)
    active = tuple(
        sorted(
            (
                event
                for event in schedule.events
                if first <= event.scheduled_utc <= last
            ),
            key=lambda event: (event.scheduled_utc, event.event_id),
        )
    )
    return MacroStandDown(
        status="available",
        stand_down=bool(active),
        revision=schedule.revision,
        active_events=active,
    )
