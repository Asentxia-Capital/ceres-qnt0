"""Frozen, versioned Position Guardian contracts.

These records are advisory observations. They are not ``TradeSuggestion``
records, not broker instructions, and not evidence that an exit occurred.
Exchange clocks are not embedded here; session cutoffs arrive as injected
timestamps or as a schedule config loaded from data.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from datetime import date, timedelta
from types import MappingProxyType
from typing import Annotated, Any, Literal
from zoneinfo import ZoneInfo

from pydantic import (
    Field,
    PlainValidator,
    StringConstraints,
    TypeAdapter,
    WithJsonSchema,
    field_serializer,
    model_validator,
)

from ceres_contracts.contracts import (
    CeresBaseModel,
    CodeVersion,
    ExactDecimal,
    NanosecondTimestamp,
    NonNegativeInteger,
    OwnerConfigReference,
    VersionedIdentifier,
)
from ceres_quant.models import OptionRight, OptionStyle
from ceres_registry.errors import CalendarCoverageError, DefinitionNotEffective
from ceres_registry.registry import load_registry
from ceres_registry.resolve import exchange_open, is_early_close
from ceres_registry.timeutil import local_day_bounds
from ceres_sentinel.models import SentinelGate, SentinelStatus

GUARDIAN_RECORD_VERSION = "guardian:1"
PIN_RISK_FLAG = "PIN_OR_AFTER_HOURS_EXERCISE_RISK"
CHECK_BROKER_DIRECTLY = "Check Robinhood directly."

NonEmpty = Annotated[
    str,
    StringConstraints(strip_whitespace=True, min_length=1),
    Field(strict=True),
]
SessionDate = Annotated[
    str,
    Field(strict=True, pattern=r"^[0-9]{4}-[0-9]{2}-[0-9]{2}\z"),
]
SettlementProfile = Literal[
    "PHYSICAL_STANDARD",
    "PHYSICAL_LATE_CLOSE",
    "CASH_INDEX_PM",
    "CASH_INDEX_AM",
]
PrimaryState = Literal[
    "NORMAL_PULLBACK",
    "STRUCTURAL_WARNING",
    "INVALIDATION",
    "CONFIRMATION_REQUIRED",
    "STALE_QUOTES_ONLY",
]
StructureObservation = Literal[
    "NORMAL_PULLBACK",
    "STRUCTURAL_WARNING",
    "INVALIDATION",
]
DirectionThesis = Literal["bullish", "bearish"]
ExposureReconciliationStatus = Literal[
    "confirmed",
    "reconciled",
    "unconfirmed",
    "fill_mismatch",
    "uncertain_exposure",
]
MultiStrategyFlag = Literal[
    "not_applicable",
    "confirmed_single",
    "confirmed_multi",
    "unconfirmed",
]
BrokerWorkingStopStatus = Literal["none", "working", "unknown", "not_applicable"]
QuoteQuality = Literal["ok", "missing", "stale", "crossed", "locked"]
GreekQuality = Literal["ok", "missing", "rejected", "not_provided"]
ReportedGreekQuality = Literal["ok", "missing", "suppressed"]
CASH_INDEX_PROFILES = frozenset({"CASH_INDEX_PM", "CASH_INDEX_AM"})
PHYSICAL_PROFILES = frozenset({"PHYSICAL_STANDARD", "PHYSICAL_LATE_CLOSE"})
SECONDARY_FLAGS = frozenset(
    {
        "BROKER_CLOSEOUT_WINDOW_APPROACHING",
        "AM_SETTLEMENT_RTH_AND_CURB_CUTOFF",
        PIN_RISK_FLAG,
        "EARLY_ASSIGNMENT_DIVIDEND_RISK",
        "OPTION_DECAY_OR_DECLARED_STOP_BREACHED",
        "TIME_STOP_EXPIRED",
    }
)
SuggestionKind = Literal[
    "reassess_thesis",
    "tighter_protection_review",
    "time_stop_review",
    "pin_risk_review",
    "assignment_risk_review",
    "closeout_window_review",
    "settlement_cutoff_review",
]


class GuardianModel(CeresBaseModel):
    """Immutable Guardian record. Extra fields are rejected."""

    schema_version: Literal["1.0.0"] = "1.0.0"


class LocalClock(GuardianModel):
    """Hour and minute in the schedule timezone. Not an exchange constant."""

    hour: int = Field(strict=True, ge=0, le=23)
    minute: int = Field(strict=True, ge=0, le=59)

    def as_hhmm(self) -> str:
        return f"{self.hour:02d}:{self.minute:02d}"


class ProfileScheduleRule(GuardianModel):
    """Cutoff policy for one settlement profile.

    Clock fields are configuration, applied only when a caller resolves a
    session date. The evaluator does not read them.
    """

    profile: SettlementProfile
    broker_auto_closeout_applies: bool = Field(strict=True)
    dne_guaranteed_on_half_day: bool = Field(strict=True)
    rth_close: LocalClock | None = None
    broker_closeout_start: LocalClock | None = None
    dne_deadline: LocalClock | None = None
    underlying_reference_close: LocalClock | None = None
    expiration_day_trading_close: LocalClock | None = None
    prior_day_rth_close: LocalClock | None = None
    prior_day_curb_hard_cutoff: LocalClock | None = None
    half_day_rth_close: LocalClock | None = None
    half_day_broker_closeout_start: LocalClock | None = None
    half_day_dne_deadline: LocalClock | None = None
    half_day_underlying_reference_close: LocalClock | None = None
    half_day_expiration_day_trading_close: LocalClock | None = None
    half_day_prior_day_rth_close: LocalClock | None = None
    half_day_prior_day_curb_hard_cutoff: LocalClock | None = None
    half_day_dne_status: Literal["unverified", "verified"] | None = None

    @model_validator(mode="after")
    def validate_profile_policy(self) -> ProfileScheduleRule:
        if self.profile in CASH_INDEX_PROFILES and self.broker_auto_closeout_applies:
            raise ValueError("cash-index profiles cannot enable broker closeout")
        if self.broker_auto_closeout_applies and (
            self.broker_closeout_start is None or self.rth_close is None
        ):
            raise ValueError("broker closeout requires a start and an RTH close")
        if self.profile == "CASH_INDEX_AM" and (
            self.prior_day_rth_close is None or self.prior_day_curb_hard_cutoff is None
        ):
            raise ValueError("AM settlement requires prior-day RTH and curb cutoffs")
        if (
            self.profile == "CASH_INDEX_PM"
            and self.expiration_day_trading_close is None
        ):
            raise ValueError("PM settlement requires an expiration-day trading close")
        if self.profile == "PHYSICAL_LATE_CLOSE" and (
            self.underlying_reference_close is None or self.rth_close is None
        ):
            raise ValueError("late-close physical profile requires both closes")
        if self.profile == "PHYSICAL_STANDARD" and self.rth_close is None:
            raise ValueError("standard physical profile requires an RTH close")
        return self


class GuardianScheduleConfig(GuardianModel):
    """Immutable, versioned schedule and alert-window configuration."""

    config_id: VersionedIdentifier
    effective_from_local: SessionDate
    timezone: Literal["America/New_York"]
    warning_lead_ns: int = Field(strict=True, gt=0)
    pin_window_lead_ns: int = Field(strict=True, gt=0)
    quote_staleness_limit_ns: int = Field(strict=True, gt=0)
    max_underlying_age_seconds: int = Field(strict=True, gt=0)
    pin_distance: ExactDecimal
    review_prompt_ttl_ns: int = Field(strict=True, gt=0)
    citations: tuple[NonEmpty, ...] = ()
    profiles: tuple[ProfileScheduleRule, ...] = Field(min_length=4, max_length=4)

    @model_validator(mode="after")
    def validate_config(self) -> GuardianScheduleConfig:
        if self.pin_distance < 0:
            raise ValueError("pin_distance cannot be negative")
        if (
            self.max_underlying_age_seconds * 1_000_000_000
            != self.quote_staleness_limit_ns
        ):
            raise ValueError(
                "max_underlying_age_seconds must match quote_staleness_limit_ns"
            )
        names = [rule.profile for rule in self.profiles]
        if len(names) != len(set(names)):
            raise ValueError("settlement profiles must be unique")
        required = {
            "PHYSICAL_STANDARD",
            "PHYSICAL_LATE_CLOSE",
            "CASH_INDEX_PM",
            "CASH_INDEX_AM",
        }
        if set(names) != required:
            raise ValueError("schedule config must include every settlement profile")
        return self

    def rule_for(self, profile: SettlementProfile) -> ProfileScheduleRule:
        for rule in self.profiles:
            if rule.profile == profile:
                return rule
        raise ValueError("settlement profile is not configured")


class WatchdogConfig(GuardianModel):
    """Injected liveness windows. Not a wall-clock reader."""

    heartbeat_stale_after_ns: int = Field(strict=True, gt=0)
    heartbeat_dead_after_ns: int = Field(strict=True, gt=0)
    feed_stale_after_ns: int = Field(strict=True, gt=0)

    @model_validator(mode="after")
    def validate_windows(self) -> WatchdogConfig:
        if self.heartbeat_dead_after_ns <= self.heartbeat_stale_after_ns:
            raise ValueError("dead threshold must exceed the stale threshold")
        return self


class PositionLeg(GuardianModel):
    """One manually confirmed or reconciled contract leg.

    ``signed_quantity`` is a per-package ratio. ``NetEntry.package_quantity``
    scales the package. ``multiplier`` must equal ``NetEntry.multiplier``;
    a different contract multiplier fails closed instead of being ignored.
    """

    leg_id: VersionedIdentifier
    instrument_id: VersionedIdentifier
    canonical_symbol: NonEmpty
    underlying_symbol: NonEmpty
    option_right: OptionRight | None = None
    option_style: OptionStyle | None = None
    strike: ExactDecimal | None = None
    expiry_time_utc: NanosecondTimestamp | None = None
    signed_quantity: int = Field(strict=True)
    multiplier: ExactDecimal
    confirmed: bool = Field(strict=True)

    @model_validator(mode="after")
    def validate_leg(self) -> PositionLeg:
        if self.signed_quantity == 0:
            raise ValueError("signed_quantity cannot be zero")
        if self.multiplier <= 0:
            raise ValueError("multiplier must be positive")
        if (self.option_right is None) != (self.option_style is None):
            raise ValueError("option right and style are paired")
        if self.option_right is not None and (
            self.strike is None or self.expiry_time_utc is None
        ):
            raise ValueError("option legs require strike and expiry")
        if self.strike is not None and self.strike <= 0:
            raise ValueError("strike must be positive")
        return self


class NetEntry(GuardianModel):
    """Package entry premium. Debit is cash paid; credit is cash received."""

    kind: Literal["debit", "credit"]
    premium: ExactDecimal
    multiplier: ExactDecimal
    package_quantity: int = Field(strict=True, gt=0)

    @model_validator(mode="after")
    def validate_entry(self) -> NetEntry:
        if self.premium < 0:
            raise ValueError("entry premium cannot be negative")
        if self.multiplier <= 0:
            raise ValueError("multiplier must be positive")
        return self


class ConfirmedPosition(GuardianModel):
    """Single-leg or multi-leg position supplied by the owner or reconciliation."""

    position_id: VersionedIdentifier
    correlation_id: NonEmpty
    legs: tuple[PositionLeg, ...] = Field(min_length=1)
    net_entry: NetEntry
    defined_risk: bool = Field(strict=True)
    exposure_reconciliation_status: ExposureReconciliationStatus
    leg_count_confirmed: bool = Field(strict=True)
    same_underlying_multi_strategy_flag: MultiStrategyFlag
    manually_confirmed: bool = Field(strict=True)
    evidence_refs: tuple[NonEmpty, ...] = ()

    @model_validator(mode="after")
    def validate_position(self) -> ConfirmedPosition:
        leg_ids = [leg.leg_id for leg in self.legs]
        if len(leg_ids) != len(set(leg_ids)):
            raise ValueError("leg IDs must be unique")
        return self


class UpcomingExDividend(GuardianModel):
    """Owner- or calendar-supplied dividend facts. Windows are injected."""

    ex_dividend_date: SessionDate
    cash_dividend_per_share: ExactDecimal
    warning_start_ts: NanosecondTimestamp
    market_close_ts: NanosecondTimestamp

    @model_validator(mode="after")
    def validate_dividend(self) -> UpcomingExDividend:
        if self.cash_dividend_per_share <= 0:
            raise ValueError("cash dividend per share must be positive")
        if self.warning_start_ts >= self.market_close_ts:
            raise ValueError("dividend warning must precede the injected close")
        return self


class SettlementContext(GuardianModel):
    profile: SettlementProfile
    upcoming_ex_dividend: UpcomingExDividend | None = None


class ThesisInvalidation(GuardianModel):
    """Owner thesis. The declared stop is not a broker working-stop status."""

    correlation_id: NonEmpty
    direction: DirectionThesis
    structural_invalidation_price: ExactDecimal
    invalidation_reference_symbol: NonEmpty
    structural_warning_distance: ExactDecimal | None = None
    thesis_time_stop_ts: NanosecondTimestamp | None = None
    expiry_time_risk_ts: NanosecondTimestamp | None = None
    owner_declared_stop: ExactDecimal | None = None
    owner_risk_budget: ExactDecimal | None = None
    option_decay_limit: ExactDecimal | None = None
    broker_working_stop_status: BrokerWorkingStopStatus
    evidence_refs: tuple[NonEmpty, ...] = ()

    @model_validator(mode="after")
    def validate_thesis(self) -> ThesisInvalidation:
        if self.structural_invalidation_price <= 0:
            raise ValueError("structural invalidation price must be positive")
        if (
            self.structural_warning_distance is not None
            and self.structural_warning_distance < 0
        ):
            raise ValueError("structural warning distance cannot be negative")
        if self.owner_declared_stop is not None and self.owner_declared_stop <= 0:
            raise ValueError("owner-declared stop must be positive")
        if self.owner_risk_budget is not None and self.owner_risk_budget <= 0:
            raise ValueError("owner risk budget must be positive")
        if self.option_decay_limit is not None and self.option_decay_limit <= 0:
            raise ValueError("option decay limit must be positive")
        return self


class UnderlyingQuote(GuardianModel):
    symbol: NonEmpty
    bid: ExactDecimal | None = None
    ask: ExactDecimal | None = None
    event_time_utc: NanosecondTimestamp
    available_time_utc: NanosecondTimestamp
    quality: QuoteQuality
    translated_reference_symbol: NonEmpty | None = None
    translated_price: ExactDecimal | None = None
    basis_translation_verified: bool = Field(default=False, strict=True)
    # Evaluation stores this value at underlying:<symbol>.
    source_watermark: NonNegativeInteger | None = None
    evidence_refs: tuple[NonEmpty, ...] = ()

    @model_validator(mode="after")
    def validate_translation(self) -> UnderlyingQuote:
        if self.event_time_utc > self.available_time_utc:
            raise ValueError("event_time_utc must not follow available_time_utc")
        if self.basis_translation_verified and self.translated_reference_symbol is None:
            raise ValueError("verified basis translation requires a reference symbol")
        if self.translated_price is not None:
            if self.translated_price <= 0:
                raise ValueError("translated price must be positive")
            if self.translated_reference_symbol is None:
                raise ValueError("translated price requires a reference symbol")
        return self


class OptionLegQuote(GuardianModel):
    leg_id: VersionedIdentifier
    bid: ExactDecimal | None = None
    ask: ExactDecimal | None = None
    event_time_utc: NanosecondTimestamp
    available_time_utc: NanosecondTimestamp
    quality: QuoteQuality
    greek_quality: GreekQuality = "not_provided"
    # Evaluation stores this value at leg:<leg_id>.
    source_watermark: NonNegativeInteger | None = None
    evidence_refs: tuple[NonEmpty, ...] = ()

    @model_validator(mode="after")
    def validate_quote_times(self) -> OptionLegQuote:
        if self.event_time_utc > self.available_time_utc:
            raise ValueError("event_time_utc must not follow available_time_utc")
        return self


class InjectedSessionSchedule(GuardianModel):
    """Calendar-resolved timestamps for one session.

    Half-days and holiday-shifted settlement are represented by the injected
    timestamps and flags. This record does not store exchange clock literals.
    When the packaged Cboe calendar covers the session date and
    ``is_half_day`` disagrees with it, clocks that already match that
    session keep ``half_day_flag_mismatch`` and take the calendar's
    half-day value. Clocks that do not match fail closed. A session on
    or after coverage end sets ``calendar_coverage_missing``.
    ``model_copy`` runs the same check.
    """

    session_date: SessionDate
    am_settlement_date: SessionDate | None = None
    is_half_day: bool = Field(default=False, strict=True)
    is_expiration_session: bool = Field(default=False, strict=True)
    rth_close_ts: NanosecondTimestamp | None = None
    broker_closeout_start_ts: NanosecondTimestamp | None = None
    dne_deadline_ts: NanosecondTimestamp | None = None
    underlying_reference_close_ts: NanosecondTimestamp | None = None
    expiration_day_trading_close_ts: NanosecondTimestamp | None = None
    expiration_afternoon_start_ts: NanosecondTimestamp | None = None
    prior_day_rth_close_ts: NanosecondTimestamp | None = None
    prior_day_curb_hard_cutoff_ts: NanosecondTimestamp | None = None
    half_day_clock_warnings: tuple[NonEmpty, ...] = ()
    half_day_dne_unverified: bool = Field(default=False, strict=True)
    calendar_coverage_missing: bool = Field(default=False, strict=True)
    half_day_flag_mismatch: bool = Field(default=False, strict=True)
    evidence_refs: tuple[NonEmpty, ...] = ()

    def model_copy(
        self,
        *,
        update: Mapping[str, Any] | None = None,
        deep: bool = False,
    ) -> InjectedSessionSchedule:
        copied = super().model_copy(update=update, deep=deep)
        return type(copied).model_validate(copied.model_dump())

    @model_validator(mode="after")
    def validate_am_settlement_date(self) -> InjectedSessionSchedule:
        if self.am_settlement_date is not None:
            settlement = date.fromisoformat(self.am_settlement_date)
            session = date.fromisoformat(self.session_date)
            try:
                registry = load_registry()
                resolved = registry.select_calendar(
                    "cboe-us-options",
                    local_day_bounds(settlement, ZoneInfo("America/New_York"))[0],
                )
                expected = settlement - timedelta(days=1)
                while not exchange_open(resolved.document, expected):
                    expected -= timedelta(days=1)
            except (CalendarCoverageError, DefinitionNotEffective):
                object.__setattr__(self, "calendar_coverage_missing", True)
                return self
            if session != expected:
                raise ValueError(
                    "AM cutoff session must equal the last Cboe trading day "
                    "before the settlement date"
                )
        if not self.calendar_coverage_missing:
            _align_half_day_with_calendar(self)
        return self


_SCHEDULE_TS_FIELDS = (
    "rth_close_ts",
    "broker_closeout_start_ts",
    "dne_deadline_ts",
    "underlying_reference_close_ts",
    "expiration_day_trading_close_ts",
    "expiration_afternoon_start_ts",
    "prior_day_rth_close_ts",
    "prior_day_curb_hard_cutoff_ts",
)
_SCHEDULE_CLOCK_FIELDS = (
    "rth_close",
    "broker_closeout_start",
    "dne_deadline",
    "underlying_reference_close",
    "expiration_day_trading_close",
    "prior_day_rth_close",
    "prior_day_curb_hard_cutoff",
)


def _align_half_day_with_calendar(schedule: InjectedSessionSchedule) -> None:
    """Fail closed when a disagreeing half-day flag has the wrong clocks.

    A date on or after coverage end is not a half-day decision. It sets
    ``calendar_coverage_missing`` and leaves the caller's flag. A date
    before coverage keeps the caller's flag.
    """
    session = date.fromisoformat(schedule.session_date)
    registry = None
    try:
        registry = load_registry()
        resolved = registry.select_calendar(
            "cboe-us-options",
            local_day_bounds(session, ZoneInfo("America/New_York"))[0],
        )
    except DefinitionNotEffective:
        if registry is None:
            object.__setattr__(schedule, "calendar_coverage_missing", True)
            return
        starts = registry.calendar_coverage_starts("cboe-us-options")
        if not starts or session >= min(starts):
            object.__setattr__(schedule, "calendar_coverage_missing", True)
        return
    try:
        calendar_half_day = is_early_close(resolved.document, session)
    except CalendarCoverageError:
        coverage_end = date.fromisoformat(resolved.document.coverage_end)
        if session >= coverage_end:
            object.__setattr__(schedule, "calendar_coverage_missing", True)
        return
    if calendar_half_day == schedule.is_half_day:
        return
    dne_unverified = _clocks_match_calendar_session(
        schedule,
        session,
        calendar_half_day,
    )
    if dne_unverified is None:
        raise ValueError(
            "half-day flag disagrees with the calendar and the clocks do not match"
        )
    object.__setattr__(schedule, "is_half_day", calendar_half_day)
    object.__setattr__(schedule, "half_day_dne_unverified", dne_unverified)
    object.__setattr__(schedule, "half_day_flag_mismatch", True)


def _clocks_match_calendar_session(
    schedule: InjectedSessionSchedule,
    session: date,
    calendar_half_day: bool,
) -> bool | None:
    """Return the DNE bit when clocks match one profile, else None."""
    from ceres_guardian.config import default_schedule_config, exchange_zone
    from ceres_registry.timeutil import local_to_utc_ns

    config = default_schedule_config()
    zone = exchange_zone()
    matched: list[bool] = []
    for rule in config.profiles:
        expected: dict[str, int | None] = {}
        for field in _SCHEDULE_CLOCK_FIELDS:
            chosen = getattr(rule, field)
            if calendar_half_day:
                half_day_clock = getattr(rule, f"half_day_{field}")
                if half_day_clock is not None:
                    chosen = half_day_clock
            if chosen is None:
                expected[f"{field}_ts"] = None
            else:
                expected[f"{field}_ts"] = local_to_utc_ns(
                    session,
                    chosen.as_hhmm(),
                    zone,
                )
        rth_close = expected["rth_close_ts"]
        if rth_close is None:
            expected["expiration_afternoon_start_ts"] = None
        else:
            afternoon = rth_close - config.pin_window_lead_ns
            if afternoon < 0:
                continue
            expected["expiration_afternoon_start_ts"] = afternoon
        if all(
            getattr(schedule, name) == expected[name] for name in _SCHEDULE_TS_FIELDS
        ):
            matched.append(
                bool(calendar_half_day and rule.half_day_dne_status == "unverified")
            )
    if not matched or any(item != matched[0] for item in matched):
        return None
    return matched[0]


class ReadOnlySuggestion(GuardianModel):
    """Final Verifier review prompt. Never executable and never an order."""

    prompt_id: VersionedIdentifier
    kind: SuggestionKind
    read_only: Literal[True] = True
    executable: Literal[False] = False
    order_placed: Literal[False] = False
    stop_modified: Literal[False] = False
    exit_claimed: Literal[False] = False
    final_verifier_review_required: Literal[True] = True
    record_kind: Literal["guardian-review-prompt"] = "guardian-review-prompt"
    loss_claim: Literal["none"] = "none"
    expires_at_utc: NanosecondTimestamp
    evidence_refs: tuple[NonEmpty, ...]
    invalidation_reference_symbol: NonEmpty
    detail: NonEmpty


_WatermarkMap = dict[str, NonNegativeInteger]
_WATERMARKS = TypeAdapter(_WatermarkMap)
_WATERMARK_SCHEMA = _WATERMARKS.json_schema()


class FrozenSourceWatermarks(Mapping[str, int]):
    """Immutable source watermarks. Deepcopy and pickle safe.

    Keys are ``underlying:<symbol>`` for the underlying quote and
    ``leg:<leg_id>`` for each option quote. Membership, indexing, ``get``,
    ``len``, and iteration follow a read-only mapping. ``model_dump``
    returns a dict. Item assignment raises ``TypeError``. Stored pairs and
    the lookup are private; the lookup is a read-only proxy.
    """

    __slots__ = ("_pairs", "_values")

    def __init__(
        self,
        value: Mapping[str, int] | tuple[tuple[str, int], ...],
    ) -> None:
        if isinstance(value, Mapping):
            raw = dict(value.items())
        else:
            raw = dict(value)
        validated = _WATERMARKS.validate_python(raw)
        object.__setattr__(self, "_pairs", tuple(validated.items()))
        object.__setattr__(self, "_values", MappingProxyType(validated))

    def __getitem__(self, key: str) -> int:
        return self._values[key]

    def __iter__(self) -> Iterator[str]:
        return iter(self._values)

    def __len__(self) -> int:
        return len(self._values)

    def __repr__(self) -> str:
        return f"{type(self).__name__}({dict(self._pairs)!r})"

    def __setitem__(self, key: str, value: int) -> None:
        raise TypeError("source watermarks are immutable")

    def __setattr__(self, name: str, value: object) -> None:
        raise AttributeError("source watermarks are immutable")

    def __delattr__(self, name: str) -> None:
        raise AttributeError("source watermarks are immutable")

    def __reduce__(self) -> tuple[object, tuple[object, ...]]:
        return (self.__class__, (self._pairs,))


def _freeze_source_watermarks(value: object) -> FrozenSourceWatermarks:
    if isinstance(value, FrozenSourceWatermarks):
        return value
    if isinstance(value, Mapping):
        return FrozenSourceWatermarks(value)
    raise ValueError("source watermarks must be a mapping")


class GuardianEvaluation(GuardianModel):
    """Causal evaluation at an injected as-of time.

    ``source_watermarks`` is an immutable mapping, not a writable dict.
    Its keys are ``underlying:<symbol>`` and ``leg:<leg_id>``.
    """

    evaluation_id: VersionedIdentifier
    correlation_id: NonEmpty
    as_of_ts: NanosecondTimestamp
    code_version: CodeVersion
    owner_config_version: OwnerConfigReference
    config_id: VersionedIdentifier
    guardian_record_version: Literal["guardian:1"] = GUARDIAN_RECORD_VERSION
    settlement_profile: SettlementProfile
    primary_state: PrimaryState
    secondary_flags: tuple[str, ...]
    suggestions: tuple[ReadOnlySuggestion, ...]
    structure_observation: StructureObservation | None = None
    premium_suppressed: bool = Field(strict=True)
    pnl_suppressed: bool = Field(strict=True)
    option_premium: ExactDecimal | None = None
    unrealized_pnl: ExactDecimal | None = None
    greek_quality: ReportedGreekQuality
    sentinel_status: SentinelStatus
    sentinel_effective_status: Literal["GREEN", "AMBER", "RED"]
    certainty_multiplier: ExactDecimal
    analysis_permitted: bool = Field(strict=True)
    defined_risk: bool = Field(strict=True)
    owner_declared_stop: ExactDecimal | None = None
    broker_working_stop_status: BrokerWorkingStopStatus
    dne_guaranteed_on_half_day: bool = Field(strict=True)
    exit_claimed: Literal[False] = False
    stop_modified: Literal[False] = False
    order_placed: Literal[False] = False
    limitations: tuple[NonEmpty, ...]
    detail_notes: tuple[NonEmpty, ...]
    evidence_refs: tuple[NonEmpty, ...]
    source_watermarks: Annotated[
        FrozenSourceWatermarks,
        PlainValidator(_freeze_source_watermarks),
        WithJsonSchema(_WATERMARK_SCHEMA),
    ]

    @model_validator(mode="after")
    def validate_evaluation(self) -> GuardianEvaluation:
        unknown = set(self.secondary_flags) - SECONDARY_FLAGS
        if unknown:
            raise ValueError("secondary flag is not recognized")
        if len(self.secondary_flags) != len(set(self.secondary_flags)):
            raise ValueError("secondary flags must be unique")
        if self.premium_suppressed and self.option_premium is not None:
            raise ValueError("suppressed premium cannot carry a number")
        if self.pnl_suppressed and self.unrealized_pnl is not None:
            raise ValueError("suppressed P&L cannot carry a number")
        if not self.premium_suppressed and self.option_premium is None:
            raise ValueError("usable premium must be present")
        if not self.pnl_suppressed and self.unrealized_pnl is None:
            raise ValueError("usable P&L must be present")
        if self.primary_state == "CONFIRMATION_REQUIRED" and self.suggestions:
            raise ValueError("confirmation required blocks dependent suggestions")
        if self.exit_claimed or self.stop_modified or self.order_placed:
            raise ValueError("guardian cannot claim an exit, stop change, or order")
        return self

    def source_watermark(self, key: str) -> int | None:
        """Read one namespaced watermark. Keys are not writable."""
        return self.source_watermarks.get(key)

    @field_serializer("source_watermarks")
    def serialize_source_watermarks(
        self,
        value: Mapping[str, int],
    ) -> dict[str, int]:
        return dict(value)


class GuardianEvaluationRequest(GuardianModel):
    evaluation_id: VersionedIdentifier
    correlation_id: NonEmpty
    as_of_ts: NanosecondTimestamp
    code_version: CodeVersion
    owner_config_version: OwnerConfigReference
    position: ConfirmedPosition
    thesis: ThesisInvalidation
    settlement: SettlementContext
    schedule: InjectedSessionSchedule
    config: GuardianScheduleConfig
    underlying_quote: UnderlyingQuote | None = None
    option_quotes: tuple[OptionLegQuote, ...] = ()
    sentinel_gate: SentinelGate

    @model_validator(mode="after")
    def validate_request(self) -> GuardianEvaluationRequest:
        if self.position.correlation_id != self.correlation_id:
            raise ValueError("position correlation_id must match the request")
        if self.thesis.correlation_id != self.correlation_id:
            raise ValueError("thesis correlation_id must match the request")
        quote_ids = [quote.leg_id for quote in self.option_quotes]
        if len(quote_ids) != len(set(quote_ids)):
            raise ValueError("option quote leg IDs must be unique")
        return self


class WatchdogObservation(GuardianModel):
    as_of_ts: NanosecondTimestamp
    process_heartbeat_ts: NanosecondTimestamp | None = None
    feed_heartbeat_ts: NanosecondTimestamp | None = None
    monitoring_available: bool = Field(strict=True)
    code_version: CodeVersion
    alert_id: VersionedIdentifier


class WatchdogAlert(GuardianModel):
    """Liveness alert. Emission has no side effects."""

    alert_id: VersionedIdentifier
    as_of_ts: NanosecondTimestamp
    code_version: CodeVersion
    state: Literal["LIVE", "STALE", "DEAD", "MONITORING_UNAVAILABLE"]
    process_state: Literal["live", "stale", "dead", "unavailable"]
    feed_state: Literal["live", "stale", "dead", "unavailable"]
    automated_monitoring_available: bool = Field(strict=True)
    owner_must_check_broker_directly: bool = Field(strict=True)
    side_effects: Literal["none"] = "none"
    read_only: Literal[True] = True
    order_placed: Literal[False] = False
    stop_modified: Literal[False] = False
    exit_claimed: Literal[False] = False
    detail: NonEmpty
