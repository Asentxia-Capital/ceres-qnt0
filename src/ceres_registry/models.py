"""Versioned registry documents. Market clocks live in the JSON, not here."""

from __future__ import annotations

import datetime as dt
from typing import Literal
from urllib.parse import urlparse

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, model_validator

from ceres_contracts.contracts import VersionedIdentifier, parse_exact_decimal

from .errors import RegistryError

FactStatus = Literal["verified", "todo-verify", "verified-not-listed"]
SessionKind = Literal[
    "rth",
    "gth",
    "curb",
    "overnight",
    "globex",
    "maintenance",
    "midday-halt",
]
_VERSIONED_ID = TypeAdapter(VersionedIdentifier)
_ALLOWED_HOSTS = frozenset(
    {
        "www.cboe.com",
        "cdn.cboe.com",
        "www.cmegroup.com",
        "www.nyse.com",
        "www.nasdaq.com",
        "ir.theice.com",
        "nasdaqtrader.com",
        "www.nasdaqtrader.com",
    }
)


class RegistryModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class Citation(RegistryModel):
    url: str = Field(min_length=1)
    accessed: str = Field(pattern=r"^\d{4}-\d{2}-\d{2}$")
    quote: str = Field(min_length=1)

    @model_validator(mode="after")
    def validate_official_url(self) -> Citation:
        parsed = urlparse(self.url)
        if parsed.scheme != "https" or parsed.hostname not in _ALLOWED_HOSTS:
            raise ValueError(
                "citation must be an allowlisted official exchange https URL"
            )
        return self


class LocalDateTime(RegistryModel):
    date: str
    time: str
    timezone: str = Field(min_length=1)


class WeekWindow(RegistryModel):
    start_weekday: int = Field(ge=0, le=6)
    start_local: str
    end_weekday: int = Field(ge=0, le=6)
    end_local: str


class DatedWindow(RegistryModel):
    start_date: str
    start_local: str
    end_date: str
    end_local: str


class SessionSpec(RegistryModel):
    kind: SessionKind
    status: FactStatus
    fact_id: str = Field(min_length=1)
    windows: tuple[WeekWindow, ...] = ()
    citations: tuple[Citation, ...] = ()
    note: str | None = None

    @model_validator(mode="after")
    def validate_status(self) -> SessionSpec:
        if self.status in {"verified", "verified-not-listed"} and not self.citations:
            raise ValueError("sourced session requires a citation")
        if self.status != "verified" and self.windows:
            raise ValueError("only a verified session can declare windows")
        if self.status == "todo-verify" and not self.note:
            raise ValueError("todo-verify session requires a note")
        return self


class SessionOverride(RegistryModel):
    status: FactStatus
    fact_id: str = Field(min_length=1)
    windows: tuple[DatedWindow, ...] = ()
    note: str | None = None

    @model_validator(mode="after")
    def validate_status(self) -> SessionOverride:
        if self.status != "verified" and self.windows:
            raise ValueError("only a verified override can declare windows")
        if self.status == "todo-verify" and not self.note:
            raise ValueError("todo-verify override requires a note")
        return self


class Holiday(RegistryModel):
    name: str = Field(min_length=1)
    date: str
    early_close: bool
    rth: SessionOverride
    gth: SessionOverride
    curb: SessionOverride
    source_text: str = Field(min_length=1)
    citations: tuple[Citation, ...]

    @model_validator(mode="after")
    def validate_holiday(self) -> Holiday:
        try:
            day = dt.date.fromisoformat(self.date)
        except ValueError as error:
            raise ValueError("holiday date must be YYYY-MM-DD") from error
        if day.weekday() >= 5:
            raise ValueError("holiday date falls on a weekend")
        verified_window = self.rth.status == "verified" and bool(self.rth.windows)
        end_unverified = self.rth.status == "todo-verify"
        if self.early_close != (verified_window or end_unverified):
            raise ValueError(
                "early_close must match a verified RTH window or an unverified end"
            )
        return self


class SessionException(RegistryModel):
    """Civil-date exceptions, including weekend and non-options sessions."""

    date: str
    overrides: dict[SessionKind, SessionOverride]
    citations: tuple[Citation, ...]
    source_text: str = Field(min_length=1)
    early_close: bool = False

    @model_validator(mode="after")
    def validate_exception(self) -> SessionException:
        dt.date.fromisoformat(self.date)
        if not self.overrides or not self.citations:
            raise ValueError("session exception requires overrides and citations")
        if self.early_close:
            rth = self.overrides.get("rth")
            if rth is None or rth.status != "verified" or not rth.windows:
                raise ValueError("early close requires a verified RTH window")
        return self


class CalendarDocument(RegistryModel):
    registry_version: Literal["1"]
    calendar_id: str
    series_id: str = Field(min_length=1)
    revision_id: str
    timezone: str = Field(min_length=1)
    effective_from_local: LocalDateTime
    effective_to_local: LocalDateTime | None = None
    coverage_start: str
    coverage_end: str
    holiday_list: Literal["complete", "unknown"]
    exchange_open_basis: Literal["rth"]
    holiday_calendar_status: FactStatus
    holiday_fact_id: str = Field(min_length=1)
    holiday_note: str | None = None
    sessions: tuple[SessionSpec, ...]
    holidays: tuple[Holiday, ...] = ()
    session_exceptions: tuple[SessionException, ...] = ()
    citations: tuple[Citation, ...]
    evidence_note: str | None = None

    @model_validator(mode="after")
    def validate_calendar(self) -> CalendarDocument:
        _require_versioned_id(self.calendar_id)
        _require_versioned_id(self.revision_id)
        kinds = [session.kind for session in self.sessions]
        if len(kinds) != len(set(kinds)):
            raise ValueError("session kinds must be unique")
        if self.holiday_calendar_status == "verified":
            if self.holiday_list != "complete" or not self.citations:
                raise ValueError("verified holiday calendar must be complete and cited")
        if self.holiday_calendar_status == "todo-verify":
            if self.holiday_list != "unknown" or not self.holiday_note:
                raise ValueError("todo-verify holiday calendar requires a note")
        return self


class DecimalFact(RegistryModel):
    status: FactStatus
    fact_id: str = Field(min_length=1)
    value: str | None = None
    citations: tuple[Citation, ...] = ()
    note: str | None = None

    @model_validator(mode="after")
    def validate_fact(self) -> DecimalFact:
        _validate_fact_body(self.status, self.value, self.citations, self.note)
        if self.status == "verified" and self.value is not None:
            parsed = parse_exact_decimal(self.value)
            if parsed <= 0:
                raise ValueError("verified decimal fact must be positive")
        return self


class TextFact(RegistryModel):
    status: FactStatus
    fact_id: str = Field(min_length=1)
    value: str | None = None
    citations: tuple[Citation, ...] = ()
    note: str | None = None

    @model_validator(mode="after")
    def validate_fact(self) -> TextFact:
        _validate_fact_body(self.status, self.value, self.citations, self.note)
        return self


class TickTier(RegistryModel):
    relation: Literal["lt", "gte", "all"]
    bound: str | None = None
    tick: str

    @model_validator(mode="after")
    def validate_tier(self) -> TickTier:
        parse_exact_decimal(self.tick)
        if self.relation == "all" and self.bound is not None:
            raise ValueError("an all-premium tier has no bound")
        if self.relation != "all":
            if self.bound is None:
                raise ValueError("bounded tier requires a bound")
            parse_exact_decimal(self.bound)
        return self


class TickSchedule(RegistryModel):
    status: FactStatus
    fact_id: str = Field(min_length=1)
    tiers: tuple[TickTier, ...] = ()
    citations: tuple[Citation, ...] = ()
    note: str | None = None

    @model_validator(mode="after")
    def validate_schedule(self) -> TickSchedule:
        if self.status != "verified":
            if self.tiers:
                raise ValueError("unverified tick schedule cannot declare tiers")
            if not self.note:
                raise ValueError("unverified tick schedule requires a note")
            return self
        if not self.citations or not self.tiers:
            raise ValueError("verified tick schedule requires tiers and a citation")
        return self


class HalfDayCutoff(RegistryModel):
    status: FactStatus
    fact_id: str = Field(min_length=1)
    local_time: str | None = None
    note: str | None = None
    citations: tuple[Citation, ...] = ()

    @model_validator(mode="after")
    def validate_cutoff(self) -> HalfDayCutoff:
        _validate_fact_body(self.status, self.local_time, self.citations, self.note)
        return self


class LastTradingRule(RegistryModel):
    status: FactStatus
    fact_id: str = Field(min_length=1)
    day: Literal["expiration-date", "business-day-preceding-expiration"] | None = None
    local_time: str | None = None
    timezone: str | None = None
    half_day: HalfDayCutoff | None = None
    citations: tuple[Citation, ...] = ()
    note: str | None = None

    @model_validator(mode="after")
    def validate_rule(self) -> LastTradingRule:
        if self.status != "verified":
            if not self.note:
                raise ValueError("unverified last-trading rule requires a note")
            return self
        if self.day is None or self.local_time is None or self.timezone is None:
            raise ValueError("verified last-trading rule is incomplete")
        if not self.citations:
            raise ValueError("verified last-trading rule requires a citation")
        return self


class ExpirationListing(RegistryModel):
    status: FactStatus
    fact_id: str = Field(min_length=1)
    listing_type: Literal[
        "monthly-weekday",
        "weekday-set",
        "explicit-dates",
        "quarterly-weekday",
    ]
    weekday: int | None = Field(default=None, ge=0, le=6)
    weekdays: tuple[int, ...] = ()
    nth: int | None = Field(default=None, ge=1, le=5)
    months: tuple[int, ...] = ()
    dates: tuple[str, ...] = ()
    holiday_adjustment: Literal["preceding-business-day"] | None = None
    monday_holiday_adjustment: Literal["following-business-day"] | None = None
    holiday_adjustment_status: FactStatus = "verified"
    holiday_adjustment_fact_id: str | None = None
    holiday_adjustment_note: str | None = None
    citations: tuple[Citation, ...] = ()
    note: str | None = None

    @model_validator(mode="after")
    def validate_listing(self) -> ExpirationListing:
        if self.status == "verified" and not self.citations:
            raise ValueError("verified expiration listing requires a citation")
        if self.status == "todo-verify" and not self.note:
            raise ValueError("todo-verify expiration listing requires a note")
        if (
            self.holiday_adjustment_status == "todo-verify"
            and not self.holiday_adjustment_note
        ):
            raise ValueError("todo-verify holiday adjustment requires a note")
        return self


class SettlementSpec(RegistryModel):
    status: FactStatus
    fact_id: str = Field(min_length=1)
    timing: Literal["am", "pm"] | None = None
    timing_detail: TextFact | None = None
    value_reference: str | None = None
    cash_delivery: str | None = None
    rounding: TextFact | None = None
    citations: tuple[Citation, ...] = ()
    note: str | None = None

    @model_validator(mode="after")
    def validate_settlement(self) -> SettlementSpec:
        if self.status == "verified":
            if not self.citations or self.value_reference is None:
                raise ValueError("verified settlement requires a value and a citation")
        elif not self.note:
            raise ValueError("unverified settlement requires a note")
        return self


class InstrumentDocument(RegistryModel):
    registry_version: Literal["1"]
    series_id: str = Field(min_length=1)
    revision_id: str
    instrument_id: str
    canonical_symbol: str = Field(min_length=1)
    source_symbol: str = Field(min_length=1)
    product_type: Literal["option", "underlying", "index", "future"]
    role: Literal["primary", "retained", "context"]
    currency: TextFact
    multiplier: DecimalFact
    tick_schedule: TickSchedule
    settlement_style: TextFact
    settlement: SettlementSpec
    expiration: ExpirationListing
    last_trading: LastTradingRule
    exercise_style: TextFact | None = None
    session_calendar_series: str | None = None
    session: TextFact | None = None
    effective_from_local: LocalDateTime
    effective_to_local: LocalDateTime | None = None
    invalidated_by: str | None = None
    source: str | None = None
    citations: tuple[Citation, ...] = ()
    evidence_note: str | None = None

    @model_validator(mode="after")
    def validate_instrument(self) -> InstrumentDocument:
        _require_versioned_id(self.instrument_id)
        _require_versioned_id(self.revision_id)
        if self.currency.status == "verified" and self.currency.value != "USD":
            raise ValueError("verified currency must be USD")
        if (
            self.settlement_style.status == "verified"
            and self.settlement_style.value not in {"cash", "physical"}
        ):
            raise ValueError("verified settlement style must be cash or physical")
        return self


def _require_versioned_id(value: str) -> None:
    try:
        _VERSIONED_ID.validate_python(value)
    except Exception as error:
        raise RegistryError(f"invalid versioned id: {value}") from error


def _validate_fact_body(
    status: FactStatus,
    value: str | None,
    citations: tuple[Citation, ...],
    note: str | None,
) -> None:
    if status == "verified":
        if value is None or not citations:
            raise ValueError("verified fact requires a value and a citation")
    elif status == "todo-verify" and not note:
        raise ValueError("todo-verify fact requires a note")
