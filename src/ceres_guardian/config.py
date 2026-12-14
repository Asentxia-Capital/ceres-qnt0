"""Load and resolve Guardian schedule configuration.

Default exchange clocks live in the packaged JSON file, not in evaluator
logic. ``ZoneInfo("America/New_York")`` is the only session zone. Callers
override clocks or inject already-resolved session timestamps for half-days
and holiday-shifted settlement. This module does not read the wall clock.
"""

from __future__ import annotations

import json
import tomllib
from collections.abc import Mapping
from datetime import date, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from ceres_registry.errors import (
    CalendarCoverageError,
    DefinitionNotEffective,
    RegistryError,
)
from ceres_registry.registry import load_registry
from ceres_registry.resolve import exchange_open, is_early_close
from ceres_registry.timeutil import local_day_bounds, local_to_utc_ns, parse_hhmm

from .models import (
    GuardianScheduleConfig,
    InjectedSessionSchedule,
    LocalClock,
    ProfileScheduleRule,
    SettlementProfile,
    WatchdogConfig,
)

_DEFAULTS_PATH = Path(__file__).with_name("data") / "guardian_schedule_defaults.json"
_SESSION_CLOCK_FIELDS = (
    "rth_close",
    "broker_closeout_start",
    "dne_deadline",
    "underlying_reference_close",
    "expiration_day_trading_close",
    "prior_day_rth_close",
    "prior_day_curb_hard_cutoff",
)
_CLOCK_FIELDS = _SESSION_CLOCK_FIELDS + tuple(
    f"half_day_{field}" for field in _SESSION_CLOCK_FIELDS
)
EXCHANGE_ZONE = ZoneInfo("America/New_York")


def exchange_zone() -> ZoneInfo:
    """Return the configured US options zone from the stdlib database."""
    return ZoneInfo("America/New_York")


def _require_mapping(value: object, label: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise ValueError(f"{label} must be a mapping")
    return value


def _clock_from_value(value: object) -> LocalClock | None:
    if value is None:
        return None
    if isinstance(value, LocalClock):
        return value
    if not isinstance(value, str):
        raise ValueError("schedule clock must be an HH:MM string")
    try:
        hour, minute = parse_hhmm(value)
    except RegistryError as error:
        raise ValueError("schedule clock must be HH:MM") from error
    return LocalClock(hour=hour, minute=minute)


def _profile_from_mapping(raw: Mapping[str, Any]) -> ProfileScheduleRule:
    payload: dict[str, Any] = {
        "profile": raw["profile"],
        "broker_auto_closeout_applies": raw["broker_auto_closeout_applies"],
        "dne_guaranteed_on_half_day": raw["dne_guaranteed_on_half_day"],
    }
    for field in _CLOCK_FIELDS:
        if field in raw:
            payload[field] = _clock_from_value(raw[field])
    if "half_day_dne_status" in raw:
        payload["half_day_dne_status"] = raw["half_day_dne_status"]
    return ProfileScheduleRule.model_validate(payload)


def _profiles_from_mapping(raw: object) -> tuple[ProfileScheduleRule, ...]:
    if isinstance(raw, Mapping):
        entries = [
            {"profile": name, **_require_mapping(rule, name)}
            for name, rule in raw.items()
        ]
    elif isinstance(raw, (list, tuple)):
        entries = [_require_mapping(item, "profile") for item in raw]
    else:
        raise ValueError("profiles must be a list or mapping")
    return tuple(_profile_from_mapping(entry) for entry in entries)


def schedule_config_from_mapping(payload: Mapping[str, Any]) -> GuardianScheduleConfig:
    """Build a schedule config from a JSON or TOML object."""
    data = _require_mapping(payload, "schedule config")
    zone_name = data.get("timezone", "America/New_York")
    if zone_name != "America/New_York":
        raise ValueError("Guardian schedule zone must be America/New_York")
    exchange_zone()
    citations = data.get("citations", ())
    if isinstance(citations, str) or not isinstance(citations, (list, tuple)):
        raise ValueError("citations must be a list of strings")
    if "max_underlying_age_seconds" not in data:
        raise ValueError("Guardian schedule config requires max_underlying_age_seconds")
    return GuardianScheduleConfig(
        config_id=data["config_id"],
        effective_from_local=data["effective_from_local"],
        timezone="America/New_York",
        warning_lead_ns=data["warning_lead_ns"],
        pin_window_lead_ns=data["pin_window_lead_ns"],
        quote_staleness_limit_ns=data["quote_staleness_limit_ns"],
        max_underlying_age_seconds=data["max_underlying_age_seconds"],
        pin_distance=data["pin_distance"],
        review_prompt_ttl_ns=data["review_prompt_ttl_ns"],
        citations=tuple(citations),
        profiles=_profiles_from_mapping(data["profiles"]),
    )


def watchdog_config_from_mapping(payload: Mapping[str, Any]) -> WatchdogConfig:
    data = _require_mapping(payload, "watchdog config")
    return WatchdogConfig.model_validate(dict(data))


def load_schedule_config(path: Path) -> GuardianScheduleConfig:
    """Load a UTF-8 JSON or TOML schedule file."""
    text = Path(path).read_text(encoding="utf-8")
    suffix = Path(path).suffix.lower()
    if suffix == ".json":
        payload = json.loads(text)
    elif suffix == ".toml":
        payload = tomllib.loads(text)
    else:
        raise ValueError("schedule config must be JSON or TOML")
    if not isinstance(payload, dict):
        raise ValueError("schedule config root must be an object")
    return schedule_config_from_mapping(payload)


def load_watchdog_config(path: Path) -> WatchdogConfig:
    """Load the watchdog object from a UTF-8 JSON or TOML schedule file."""
    text = Path(path).read_text(encoding="utf-8")
    suffix = Path(path).suffix.lower()
    if suffix == ".json":
        payload = json.loads(text)
    elif suffix == ".toml":
        payload = tomllib.loads(text)
    else:
        raise ValueError("schedule config must be JSON or TOML")
    if not isinstance(payload, dict) or not isinstance(payload.get("watchdog"), dict):
        raise ValueError("watchdog config must be an object")
    return watchdog_config_from_mapping(payload["watchdog"])


def default_schedule_config() -> GuardianScheduleConfig:
    """Load the packaged defaults. Clocks stay in the data file."""
    return load_schedule_config(_DEFAULTS_PATH)


def default_watchdog_config() -> WatchdogConfig:
    return load_watchdog_config(_DEFAULTS_PATH)


def _previous_trading_day(settlement_date: date) -> date:
    """Return the prior Cboe RTH trading day from the repository calendar."""
    registry = load_registry()
    settlement_start_ns = local_day_bounds(
        settlement_date,
        exchange_zone(),
    )[0]
    resolved = registry.select_calendar(
        "cboe-us-options",
        settlement_start_ns,
    )
    candidate = settlement_date - timedelta(days=1)
    while not exchange_open(resolved.document, candidate):
        candidate -= timedelta(days=1)
    return candidate


_CBOE_SERIES = "cboe-us-options"
_CALENDAR_SESSION_PROFILES = frozenset(
    {
        "PHYSICAL_STANDARD",
        "PHYSICAL_LATE_CLOSE",
        "CASH_INDEX_PM",
    }
)


def _select_cboe_calendar(registry: object, session_date: date) -> object:
    """Select the Cboe revision effective at the session date."""
    start_ns = local_day_bounds(session_date, exchange_zone())[0]
    return registry.select_calendar(_CBOE_SERIES, start_ns)  # type: ignore[attr-defined]


def _coverage_bounds(document: object) -> tuple[date, date]:
    start = date.fromisoformat(document.coverage_start)  # type: ignore[attr-defined]
    end = date.fromisoformat(document.coverage_end)  # type: ignore[attr-defined]
    return start, end


def _loaded_cboe_coverage_starts(registry: object) -> tuple[date, ...]:
    """Coverage starts of loaded Cboe revisions, used only after a miss.

    ``select_calendar`` raises ``DefinitionNotEffective`` both before the
    transcribed window and when a patched registry refuses every date. The
    loaded documents distinguish those cases without a fixed anchor date.
    A registry that does not expose revisions fails closed.
    """
    grouped = getattr(registry, "_calendars", None)
    if not isinstance(grouped, dict):
        return ()
    revisions = grouped.get(_CBOE_SERIES)
    if not isinstance(revisions, tuple):
        return ()
    starts: list[date] = []
    for revision in revisions:
        raw_start = getattr(getattr(revision, "document", None), "coverage_start", None)
        if isinstance(raw_start, str):
            starts.append(date.fromisoformat(raw_start))
    return tuple(starts)


def _needs_session_calendar(
    profile: SettlementProfile,
    *,
    is_half_day: bool,
    before_coverage: bool,
) -> bool:
    if profile == "CASH_INDEX_AM":
        return True
    if profile not in _CALENDAR_SESSION_PROFILES:
        return False
    return is_half_day or not before_coverage


def resolve_session_schedule(
    config: GuardianScheduleConfig,
    profile: SettlementProfile,
    session_date: date,
    *,
    clock_overrides: Mapping[str, str | None] | None = None,
    is_half_day: bool = False,
    is_expiration_session: bool = False,
    settlement_date: date | None = None,
    evidence_refs: tuple[str, ...] = (),
) -> InjectedSessionSchedule:
    """Apply config clocks to one civil date.

    Half-day and holiday clocks are not invented here. Pass ``clock_overrides``
    or build ``InjectedSessionSchedule`` directly from the registry.

    The packaged Cboe calendar covers 2026 through 2027 only. A session
    before that coverage, including a 2025 replay of a real early close
    such as 2025-12-24, keeps the regular profile clocks. The calendar
    cannot confirm that early close, and the session still resolves.
    """
    zone = exchange_zone()
    rule = config.rule_for(profile)
    half_day_warnings: list[str] = []
    calendar_coverage_missing = False
    half_day_flag_mismatch = False
    registry = None
    try:
        registry = load_registry()
        resolved = _select_cboe_calendar(registry, session_date)
        coverage_start, coverage_end = _coverage_bounds(resolved.document)  # type: ignore[attr-defined]
        # Dates on or after coverage_start require the calendar, including
        # dates past coverage_end. Those fail closed below.
        before_coverage = session_date < coverage_start
        needs_calendar = _needs_session_calendar(
            profile,
            is_half_day=is_half_day,
            before_coverage=before_coverage,
        )
        outside_coverage = session_date < coverage_start or session_date >= coverage_end
        if needs_calendar and outside_coverage:
            raise CalendarCoverageError(
                "session date is outside the selected calendar coverage"
            )
        if needs_calendar:
            calendar_half_day = is_early_close(
                resolved.document,  # type: ignore[attr-defined]
                session_date,
            )
            if calendar_half_day != is_half_day:
                half_day_flag_mismatch = True
                is_half_day = calendar_half_day
    except DefinitionNotEffective:
        # No revision is effective, or the registry itself could not be
        # loaded. A date before every loaded coverage start is a
        # pre-coverage replay and keeps regular clocks unless the caller
        # required a calendar (AM, or a half-day flag). A load failure, or
        # any other miss, fails closed.
        if registry is None:
            calendar_coverage_missing = True
        else:
            starts = _loaded_cboe_coverage_starts(registry)
            before_coverage = bool(starts) and session_date < min(starts)
            if _needs_session_calendar(
                profile,
                is_half_day=is_half_day,
                before_coverage=before_coverage,
            ):
                calendar_coverage_missing = True
    except CalendarCoverageError:
        calendar_coverage_missing = True
    if profile == "CASH_INDEX_AM":
        if settlement_date is None:
            raise ValueError("AM settlement requires an explicit settlement date")
        try:
            expected = _previous_trading_day(settlement_date)
        except (CalendarCoverageError, DefinitionNotEffective):
            calendar_coverage_missing = True
            expected = None
        if expected is not None and session_date != expected:
            raise ValueError(
                "AM cutoff session must equal the last Cboe trading day "
                "before the settlement date"
            )
    clocks: dict[str, LocalClock | None] = {
        field: getattr(rule, field) for field in _SESSION_CLOCK_FIELDS
    }
    if is_half_day:
        for field in _SESSION_CLOCK_FIELDS:
            regular_clock = getattr(rule, field)
            half_day_clock = getattr(rule, f"half_day_{field}")
            if regular_clock is not None and half_day_clock is None:
                half_day_warnings.append(f"half-day-clock-fallback:{field}")
            elif half_day_clock is not None:
                clocks[field] = half_day_clock
    if clock_overrides:
        unknown = set(clock_overrides) - set(_SESSION_CLOCK_FIELDS)
        if unknown:
            raise ValueError("clock override field is not recognized")
        for field, value in clock_overrides.items():
            clocks[field] = _clock_from_value(value)

    def at(clock: LocalClock | None) -> int | None:
        if clock is None:
            return None
        try:
            return local_to_utc_ns(session_date, clock.as_hhmm(), zone)
        except RegistryError as error:
            if "ambiguous" in str(error):
                raise ValueError(
                    "schedule clock is an ambiguous local time in the session zone"
                ) from error
            raise ValueError(
                "schedule clock is not a valid local time in the session zone"
            ) from error

    rth_close = at(clocks["rth_close"])
    afternoon = None
    if rth_close is not None:
        afternoon = rth_close - config.pin_window_lead_ns
        if afternoon < 0:
            raise ValueError("pin window lead precedes the UTC epoch")
    return InjectedSessionSchedule(
        session_date=session_date.isoformat(),
        am_settlement_date=(
            settlement_date.isoformat()
            if profile == "CASH_INDEX_AM" and settlement_date is not None
            else None
        ),
        is_half_day=is_half_day,
        is_expiration_session=is_expiration_session,
        rth_close_ts=rth_close,
        broker_closeout_start_ts=at(clocks["broker_closeout_start"]),
        dne_deadline_ts=at(clocks["dne_deadline"]),
        underlying_reference_close_ts=at(clocks["underlying_reference_close"]),
        expiration_day_trading_close_ts=at(clocks["expiration_day_trading_close"]),
        expiration_afternoon_start_ts=afternoon,
        prior_day_rth_close_ts=at(clocks["prior_day_rth_close"]),
        prior_day_curb_hard_cutoff_ts=at(clocks["prior_day_curb_hard_cutoff"]),
        half_day_clock_warnings=tuple(half_day_warnings),
        half_day_dne_unverified=bool(
            is_half_day and rule.half_day_dne_status == "unverified"
        ),
        calendar_coverage_missing=calendar_coverage_missing,
        half_day_flag_mismatch=half_day_flag_mismatch,
        evidence_refs=evidence_refs,
    )
