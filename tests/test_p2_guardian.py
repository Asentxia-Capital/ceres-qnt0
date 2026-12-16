"""Offline Position Guardian behavior tests. No skips and no wall clock."""

from __future__ import annotations

import ast
import copy
import json
import pickle
import re
from datetime import date
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
from pydantic import ValidationError

from ceres_guardian import (
    PIN_RISK_FLAG,
    GuardianScheduleConfig,
    InjectedSessionSchedule,
    WatchdogConfig,
    WatchdogObservation,
    default_schedule_config,
    evaluate_position,
    evaluate_watchdog,
    exchange_zone,
    load_schedule_config,
    resolve_session_schedule,
)
from ceres_guardian.evaluator import _quote_unusable
from ceres_guardian.models import (
    ConfirmedPosition,
    GuardianEvaluation,
    GuardianEvaluationRequest,
    NetEntry,
    OptionLegQuote,
    PositionLeg,
    SettlementContext,
    ThesisInvalidation,
    UnderlyingQuote,
    UpcomingExDividend,
)
from ceres_registry.errors import (
    DefinitionNotEffective,
    RegistryError,
    UnverifiedFactError,
)
from ceres_registry.registry import load_registry
from ceres_registry.timeutil import local_to_utc_ns
from ceres_sentinel.models import SentinelGate

P2_GUARDIAN_01 = pytest.mark.__getattr__("P2-GUARDIAN-01")
P2_GUARDIAN_02 = pytest.mark.__getattr__("P2-GUARDIAN-02")
P2_GUARDIAN_03 = pytest.mark.__getattr__("P2-GUARDIAN-03")
P2_GUARDIAN_04 = pytest.mark.__getattr__("P2-GUARDIAN-04")
P2_GUARDIAN_05 = pytest.mark.__getattr__("P2-GUARDIAN-05")
P2_GUARDIAN_06 = pytest.mark.__getattr__("P2-GUARDIAN-06")

NY = ZoneInfo("America/New_York")
CODE = "0123456789abcdef0123456789abcdef01234567"
OWNER = "owner-config:1"
CORR = "guardian-correlation"
DAY = "2026-12-15"
TUESDAY = "2026-12-15"
THURSDAY = "2026-12-17"
SOURCE = Path(__file__).resolve().parents[1] / "src" / "ceres_guardian"
DEFAULTS = SOURCE / "data" / "guardian_schedule_defaults.json"
CLOCK_LITERAL = re.compile(r"\b\d{1,2}:\d{2}\b")
BANNED_HOUR_INTS = {930, 960, 975, 1020, 1615, 1700, 34200}


def at(day: str, clock: str) -> int:
    return local_to_utc_ns(date.fromisoformat(day), clock, NY)


def gate(
    status: str = "GREEN",
    *,
    permitted: bool = True,
    suppressed: bool = False,
    certainty: str = "1",
) -> SentinelGate:
    effective = "RED" if status in {"RED", "UNKNOWN"} else status
    return SentinelGate(
        schema_version="1.0.0",
        status=status,  # type: ignore[arg-type]
        effective_status=effective,  # type: ignore[arg-type]
        analysis_permitted=permitted,
        new_advice_suppressed=suppressed,
        certainty_multiplier=Decimal(certainty),
        limitation_codes=(),
        evidence_refs=("evidence:sentinel",),
    )


def leg(
    leg_id: str = "leg:call",
    *,
    quantity: int = 1,
    right: str = "call",
    style: str = "american",
    strike: str = "100",
    symbol: str = "SPY",
    confirmed: bool = True,
    expiry_day: str = "2026-12-19",
) -> PositionLeg:
    return PositionLeg(
        leg_id=leg_id,
        instrument_id=f"instrument:{leg_id.split(':', 1)[1]}",
        canonical_symbol=symbol,
        underlying_symbol=symbol,
        option_right=right,  # type: ignore[arg-type]
        option_style=style,  # type: ignore[arg-type]
        strike=Decimal(strike),
        expiry_time_utc=at(expiry_day, "16:00"),
        signed_quantity=quantity,
        multiplier=Decimal("100"),
        confirmed=confirmed,
    )


def position(
    legs: tuple[PositionLeg, ...] | None = None,
    *,
    status: str = "confirmed",
    legs_confirmed: bool = True,
    multi: str = "confirmed_single",
    manual: bool = True,
    defined_risk: bool = True,
    entry_kind: str = "debit",
    entry_premium: str = "2.50",
) -> ConfirmedPosition:
    return ConfirmedPosition(
        position_id="position:spy",
        correlation_id=CORR,
        legs=legs or (leg(),),
        net_entry=NetEntry(
            kind=entry_kind,  # type: ignore[arg-type]
            premium=Decimal(entry_premium),
            multiplier=Decimal("100"),
            package_quantity=1,
        ),
        defined_risk=defined_risk,
        exposure_reconciliation_status=status,  # type: ignore[arg-type]
        leg_count_confirmed=legs_confirmed,
        same_underlying_multi_strategy_flag=multi,  # type: ignore[arg-type]
        manually_confirmed=manual,
        evidence_refs=("evidence:position",),
    )


def thesis(
    *,
    direction: str = "bullish",
    invalidation: str = "100",
    warning: str | None = "2",
    stop: str | None = "90",
    reference: str = "SPY",
    broker_status: str = "none",
    time_stop: int | None = None,
    decay: str | None = None,
    budget: str | None = None,
) -> ThesisInvalidation:
    return ThesisInvalidation(
        correlation_id=CORR,
        direction=direction,  # type: ignore[arg-type]
        structural_invalidation_price=Decimal(invalidation),
        invalidation_reference_symbol=reference,
        structural_warning_distance=None if warning is None else Decimal(warning),
        thesis_time_stop_ts=time_stop,
        owner_declared_stop=None if stop is None else Decimal(stop),
        owner_risk_budget=None if budget is None else Decimal(budget),
        option_decay_limit=None if decay is None else Decimal(decay),
        broker_working_stop_status=broker_status,  # type: ignore[arg-type]
        evidence_refs=("evidence:thesis",),
    )


def underlying(
    as_of: int,
    price: str,
    *,
    symbol: str = "SPY",
    quality: str = "ok",
    translated: str | None = None,
    translated_price: str | None = None,
    verified: bool = False,
) -> UnderlyingQuote:
    return UnderlyingQuote(
        symbol=symbol,
        bid=Decimal(price),
        ask=Decimal(price),
        event_time_utc=as_of,
        available_time_utc=as_of,
        quality=quality,  # type: ignore[arg-type]
        translated_reference_symbol=translated,
        translated_price=(
            None if translated_price is None else Decimal(translated_price)
        ),
        basis_translation_verified=verified,
        source_watermark=11,
        evidence_refs=("evidence:underlying",),
    )


def option_quote(
    as_of: int,
    *,
    leg_id: str = "leg:call",
    bid: str = "3",
    ask: str = "3.10",
    quality: str = "ok",
    greek: str = "ok",
) -> OptionLegQuote:
    return OptionLegQuote(
        leg_id=leg_id,
        bid=Decimal(bid),
        ask=Decimal(ask),
        event_time_utc=as_of,
        available_time_utc=as_of,
        quality=quality,  # type: ignore[arg-type]
        greek_quality=greek,  # type: ignore[arg-type]
        source_watermark=12,
        evidence_refs=("evidence:option",),
    )


def schedule_for(
    profile: str,
    day: str = DAY,
    config: GuardianScheduleConfig | None = None,
    **kwargs: object,
) -> InjectedSessionSchedule:
    chosen = config or default_schedule_config()
    settlement_day = None
    if profile == "CASH_INDEX_AM":
        settlement_day_value = kwargs.pop("settlement_day", None)
        if settlement_day_value is not None:
            settlement_day = date.fromisoformat(settlement_day_value)
    return resolve_session_schedule(
        chosen,
        profile,  # type: ignore[arg-type]
        date.fromisoformat(day),
        settlement_date=settlement_day,
        **kwargs,  # type: ignore[arg-type]
    )


def request(
    as_of: int,
    *,
    profile: str = "PHYSICAL_STANDARD",
    held: ConfirmedPosition | None = None,
    idea: ThesisInvalidation | None = None,
    quote: UnderlyingQuote | None = None,
    quotes: tuple[OptionLegQuote, ...] | None = None,
    sentinel: SentinelGate | None = None,
    schedule: InjectedSessionSchedule | None = None,
    config: GuardianScheduleConfig | None = None,
    dividend: UpcomingExDividend | None = None,
    evaluation_id: str = "guardian-eval:case",
) -> GuardianEvaluationRequest:
    chosen = config or default_schedule_config()
    return GuardianEvaluationRequest(
        evaluation_id=evaluation_id,
        correlation_id=CORR,
        as_of_ts=as_of,
        code_version=CODE,
        owner_config_version=OWNER,
        position=held or position(),
        thesis=idea or thesis(),
        settlement=SettlementContext(
            profile=profile,  # type: ignore[arg-type]
            upcoming_ex_dividend=dividend,
        ),
        schedule=schedule
        or schedule_for(
            profile,
            config=chosen,
            is_expiration_session=profile
            in {"PHYSICAL_STANDARD", "PHYSICAL_LATE_CLOSE"},
        ),
        config=chosen,
        underlying_quote=quote if quote is not None else underlying(as_of, "110"),
        option_quotes=(quotes if quotes is not None else (option_quote(as_of),)),
        sentinel_gate=sentinel or gate(),
    )


def flags(result: object) -> set[str]:
    return set(result.secondary_flags)  # type: ignore[attr-defined]


@P2_GUARDIAN_01
def test_pullback_warning_and_invalidation_are_distinct() -> None:
    as_of = at(DAY, "12:00")
    pullback = evaluate_position(request(as_of, quote=underlying(as_of, "110")))
    warning = evaluate_position(request(as_of, quote=underlying(as_of, "101.5")))
    invalidated = evaluate_position(request(as_of, quote=underlying(as_of, "99")))
    bearish = evaluate_position(
        request(
            as_of,
            idea=thesis(direction="bearish", invalidation="120", warning="2"),
            quote=underlying(as_of, "121"),
        )
    )

    assert pullback.primary_state == "NORMAL_PULLBACK"
    assert pullback.structure_observation == "NORMAL_PULLBACK"
    assert pullback.option_premium == Decimal("3.05")
    assert pullback.unrealized_pnl == Decimal("50")
    assert pullback.premium_suppressed is False
    assert warning.primary_state == "STRUCTURAL_WARNING"
    assert warning.suggestions[0].kind == "tighter_protection_review"
    assert invalidated.primary_state == "INVALIDATION"
    assert invalidated.suggestions[0].kind == "reassess_thesis"
    assert bearish.primary_state == "INVALIDATION"
    assert bearish.exit_claimed is False
    assert bearish.order_placed is False
    assert bearish.stop_modified is False


@P2_GUARDIAN_01
def test_time_stop_is_causal_and_read_only() -> None:
    as_of = at(DAY, "12:00")
    due = evaluate_position(request(as_of, idea=thesis(time_stop=as_of, stop=None)))
    pending = evaluate_position(
        request(as_of, idea=thesis(time_stop=as_of + 1, stop=None))
    )

    assert "TIME_STOP_EXPIRED" in flags(due)
    assert due.suggestions[-1].kind == "time_stop_review"
    assert due.suggestions[-1].executable is False
    assert due.exit_claimed is False
    assert "TIME_STOP_EXPIRED" not in flags(pending)


@P2_GUARDIAN_02
@pytest.mark.parametrize("mode", ["stale", "crossed", "absent"])
def test_structure_and_closeout_survive_bad_option_quotes(mode: str) -> None:
    as_of = at(DAY, "15:40")
    expiring_schedule = schedule_for(
        "PHYSICAL_STANDARD",
        DAY,
        is_expiration_session=True,
    )
    expiring_position = position((leg(expiry_day=DAY),))
    quotes: tuple[OptionLegQuote, ...]
    if mode == "absent":
        quotes = ()
    elif mode == "crossed":
        quotes = (option_quote(as_of, quality="crossed", bid="2", ask="1"),)
    else:
        quotes = (option_quote(as_of, quality="stale"),)
    result = evaluate_position(
        request(
            as_of,
            held=expiring_position,
            schedule=expiring_schedule,
            quote=underlying(as_of, "99"),
            quotes=quotes,
        )
    )

    assert result.primary_state == "INVALIDATION"
    assert result.structure_observation == "INVALIDATION"
    assert "BROKER_CLOSEOUT_WINDOW_APPROACHING" in flags(result)
    assert result.premium_suppressed is True
    assert result.pnl_suppressed is True
    assert result.option_premium is None
    assert result.unrealized_pnl is None
    assert result.greek_quality == "suppressed"
    assert all(item.executable is False for item in result.suggestions)
    assert result.exit_claimed is False
    joined_notes = " ".join(result.detail_notes)
    if mode == "absent":
        assert "underlying quote missing" not in joined_notes
    elif mode == "crossed":
        assert "underlying quote crossed" not in joined_notes


@P2_GUARDIAN_02
def test_am_cutoff_survives_stale_option_quotes() -> None:
    config = default_schedule_config()
    schedule = schedule_for(
        "CASH_INDEX_AM",
        TUESDAY,
        config,
        settlement_day="2026-12-16",
    )
    as_of = schedule.prior_day_rth_close_ts
    assert as_of is not None
    result = evaluate_position(
        request(
            as_of,
            profile="CASH_INDEX_AM",
            schedule=schedule,
            config=config,
            quote=underlying(as_of, "99"),
            quotes=(option_quote(as_of, quality="missing"),),
        )
    )

    assert result.primary_state == "INVALIDATION"
    assert "AM_SETTLEMENT_RTH_AND_CURB_CUTOFF" in flags(result)
    assert "BROKER_CLOSEOUT_WINDOW_APPROACHING" not in flags(result)
    assert result.option_premium is None
    assert result.unrealized_pnl is None


@P2_GUARDIAN_02
def test_red_and_unknown_suppress_numbers_not_structure() -> None:
    as_of = at(DAY, "15:40")
    expiring_schedule = schedule_for(
        "PHYSICAL_STANDARD",
        DAY,
        is_expiration_session=True,
    )
    expiring_position = position((leg(expiry_day=DAY),))
    for status in ("RED", "UNKNOWN"):
        result = evaluate_position(
            request(
                as_of,
                held=expiring_position,
                schedule=expiring_schedule,
                quote=underlying(as_of, "99"),
                sentinel=gate(status, permitted=False, suppressed=True, certainty="0"),
            )
        )
        assert result.primary_state == "INVALIDATION"
        assert "BROKER_CLOSEOUT_WINDOW_APPROACHING" in flags(result)
        assert result.suggestions == ()
        assert result.option_premium is None
        assert result.sentinel_effective_status == "RED"
        assert result.analysis_permitted is False


@P2_GUARDIAN_03
def test_reference_mismatch_blocks_scale_comparison_and_suggestions() -> None:
    as_of = at(DAY, "12:00")
    spx_position = position((leg(symbol="SPX"),))
    mismatched = evaluate_position(
        request(
            as_of,
            held=spx_position,
            idea=thesis(reference="SPX", invalidation="5000", stop=None),
            quote=underlying(as_of, "1", symbol="ES"),
        )
    )
    verified = evaluate_position(
        request(
            as_of,
            held=spx_position,
            idea=thesis(reference="SPX", invalidation="5000", warning="50"),
            quote=underlying(
                as_of,
                "5100",
                symbol="ES",
                translated="SPX",
                translated_price="5100",
                verified=True,
            ),
        )
    )

    assert mismatched.primary_state == "CONFIRMATION_REQUIRED"
    assert mismatched.structure_observation is None
    assert mismatched.suggestions == ()
    assert mismatched.option_premium is None
    assert "reference-symbol-mismatch" in mismatched.limitations
    assert verified.primary_state == "NORMAL_PULLBACK"
    assert verified.structure_observation == "NORMAL_PULLBACK"
    assert verified.suggestions == ()


@P2_GUARDIAN_03
@pytest.mark.parametrize(
    ("status", "legs_confirmed", "multi", "manual", "leg_confirmed"),
    [
        ("fill_mismatch", True, "confirmed_single", True, True),
        ("uncertain_exposure", True, "confirmed_single", True, True),
        ("unconfirmed", True, "confirmed_single", True, True),
        ("confirmed", False, "confirmed_single", True, True),
        ("confirmed", True, "unconfirmed", True, True),
        ("confirmed", True, "confirmed_single", True, False),
        ("confirmed", True, "confirmed_single", False, True),
    ],
)
def test_exposure_uncertainty_blocks_suggestions(
    status: str,
    legs_confirmed: bool,
    multi: str,
    manual: bool,
    leg_confirmed: bool,
) -> None:
    as_of = at(DAY, "12:00")
    held = position(
        (leg(confirmed=leg_confirmed),),
        status=status,
        legs_confirmed=legs_confirmed,
        multi=multi,
        manual=manual,
    )
    result = evaluate_position(
        request(
            as_of,
            held=held,
            idea=thesis(time_stop=as_of, stop="90"),
            quote=underlying(as_of, "99"),
        )
    )

    assert result.primary_state == "CONFIRMATION_REQUIRED"
    assert result.suggestions == ()
    assert result.exit_claimed is False


@P2_GUARDIAN_03
def test_reconciled_position_does_not_require_manual_flag() -> None:
    as_of = at(DAY, "12:00")
    result = evaluate_position(
        request(
            as_of,
            held=position(status="reconciled", manual=False),
            quote=underlying(as_of, "110"),
        )
    )
    assert result.primary_state == "NORMAL_PULLBACK"
    assert result.suggestions == ()


@P2_GUARDIAN_04
def test_owner_stop_is_independent_of_broker_working_status() -> None:
    as_of = at(DAY, "12:00")
    breached = evaluate_position(
        request(
            as_of,
            idea=thesis(stop="100", broker_status="none"),
            quote=underlying(as_of, "99"),
        )
    )
    working_above = evaluate_position(
        request(
            as_of,
            idea=thesis(stop="100", broker_status="working"),
            quote=underlying(as_of, "110"),
        )
    )
    unknown_status = evaluate_position(
        request(
            as_of,
            idea=thesis(stop="100", broker_status="unknown"),
            quote=underlying(as_of, "99"),
        )
    )

    assert breached.owner_declared_stop == Decimal("100")
    assert breached.broker_working_stop_status == "none"
    assert "OPTION_DECAY_OR_DECLARED_STOP_BREACHED" in flags(breached)
    assert breached.stop_modified is False
    assert working_above.broker_working_stop_status == "working"
    assert working_above.owner_declared_stop == Decimal("100")
    assert "OPTION_DECAY_OR_DECLARED_STOP_BREACHED" not in flags(working_above)
    assert unknown_status.broker_working_stop_status == "unknown"
    assert "OPTION_DECAY_OR_DECLARED_STOP_BREACHED" in flags(unknown_status)
    assert unknown_status.stop_modified is False
    assert "working-stop status was not used" in " ".join(unknown_status.detail_notes)


@P2_GUARDIAN_04
def test_decay_limit_uses_liquidation_not_broker_status() -> None:
    as_of = at(DAY, "12:00")
    held = position(entry_premium="3")
    result = evaluate_position(
        request(
            as_of,
            held=held,
            idea=thesis(stop=None, decay="150", broker_status="working"),
            quotes=(option_quote(as_of, bid="1", ask="1.20"),),
        )
    )

    assert result.unrealized_pnl == Decimal("-200")
    assert "OPTION_DECAY_OR_DECLARED_STOP_BREACHED" in flags(result)
    assert result.broker_working_stop_status == "working"
    assert result.stop_modified is False


@P2_GUARDIAN_05
def test_verified_default_clocks_load_from_configuration() -> None:
    config = default_schedule_config()
    standard = config.rule_for("PHYSICAL_STANDARD")
    late = config.rule_for("PHYSICAL_LATE_CLOSE")
    pm = config.rule_for("CASH_INDEX_PM")
    am = config.rule_for("CASH_INDEX_AM")

    assert exchange_zone().key == "America/New_York"
    assert config.timezone == "America/New_York"
    assert standard.broker_auto_closeout_applies is True
    assert standard.dne_guaranteed_on_half_day is False
    assert standard.rth_close is not None and standard.rth_close.as_hhmm() == "16:00"
    assert (
        standard.broker_closeout_start is not None
        and standard.broker_closeout_start.as_hhmm() == "15:30"
    )
    assert (
        standard.dne_deadline is not None and standard.dne_deadline.as_hhmm() == "17:00"
    )
    assert late.rth_close is not None and late.rth_close.as_hhmm() == "16:15"
    assert (
        late.broker_closeout_start is not None
        and late.broker_closeout_start.as_hhmm() == "15:45"
    )
    assert (
        late.underlying_reference_close is not None
        and late.underlying_reference_close.as_hhmm() == "16:00"
    )
    assert pm.broker_auto_closeout_applies is False
    assert (
        pm.expiration_day_trading_close is not None
        and pm.expiration_day_trading_close.as_hhmm() == "16:00"
    )
    assert am.broker_auto_closeout_applies is False
    assert (
        am.prior_day_rth_close is not None
        and am.prior_day_rth_close.as_hhmm() == "16:15"
    )
    assert (
        am.prior_day_curb_hard_cutoff is not None
        and am.prior_day_curb_hard_cutoff.as_hhmm() == "17:00"
    )


@P2_GUARDIAN_05
def test_cash_index_profiles_ignore_injected_broker_closeout() -> None:
    config = default_schedule_config()
    start = at(DAY, "15:30")
    close = at(DAY, "16:00")
    as_of = at(DAY, "15:40")
    for profile in ("CASH_INDEX_PM", "CASH_INDEX_AM"):
        base = (
            schedule_for(
                profile,
                config=config,
                settlement_day="2026-12-16",
            )
            if profile == "CASH_INDEX_AM"
            else schedule_for(profile, config=config)
        )
        injected = base.model_copy(
            update={
                "broker_closeout_start_ts": start,
                "rth_close_ts": close,
            }
        )
        result = evaluate_position(
            request(
                as_of,
                profile=profile,
                schedule=injected,
                config=config,
                quote=underlying(as_of, "110"),
            )
        )
        assert "BROKER_CLOSEOUT_WINDOW_APPROACHING" not in flags(result)
        assert "broker-closeout-not-applicable" in result.limitations

    physical = evaluate_position(
        request(
            as_of,
            profile="PHYSICAL_STANDARD",
            held=position((leg(expiry_day=DAY),)),
            schedule=schedule_for(
                "PHYSICAL_STANDARD",
                DAY,
                config=config,
                is_expiration_session=True,
            ),
            config=config,
            quote=underlying(as_of, "110"),
        )
    )
    assert "BROKER_CLOSEOUT_WINDOW_APPROACHING" in flags(physical)


@P2_GUARDIAN_05
def test_late_close_warning_uses_configured_window() -> None:
    config = default_schedule_config()
    schedule = schedule_for(
        "PHYSICAL_LATE_CLOSE",
        config=config,
        is_expiration_session=True,
    )
    expiring_position = position((leg(expiry_day=DAY),))
    inside = at(DAY, "15:50")
    before = at(DAY, "15:20")
    flagged = evaluate_position(
        request(
            inside,
            profile="PHYSICAL_LATE_CLOSE",
            held=expiring_position,
            schedule=schedule,
            config=config,
            quote=underlying(inside, "110"),
        )
    )
    quiet = evaluate_position(
        request(
            before,
            profile="PHYSICAL_LATE_CLOSE",
            held=expiring_position,
            schedule=schedule,
            config=config,
            quote=underlying(before, "110"),
        )
    )
    assert "BROKER_CLOSEOUT_WINDOW_APPROACHING" in flags(flagged)
    assert "BROKER_CLOSEOUT_WINDOW_APPROACHING" not in flags(quiet)
    assert "AM_SETTLEMENT_RTH_AND_CURB_CUTOFF" not in flags(flagged)


@P2_GUARDIAN_05
@pytest.mark.parametrize("day", [TUESDAY, THURSDAY])
def test_am_prior_day_rth_and_curb_windows(day: str) -> None:
    config = default_schedule_config()
    settlement_day = "2026-12-16" if day == TUESDAY else "2026-12-18"
    schedule = schedule_for(
        "CASH_INDEX_AM",
        day,
        config,
        settlement_day=settlement_day,
    )
    assert schedule.prior_day_rth_close_ts is not None
    assert schedule.prior_day_curb_hard_cutoff_ts is not None
    lead = config.warning_lead_ns
    open_at = schedule.prior_day_rth_close_ts - lead
    samples = {
        open_at: True,
        open_at - 1: False,
        schedule.prior_day_rth_close_ts: True,
        schedule.prior_day_curb_hard_cutoff_ts: True,
        schedule.prior_day_curb_hard_cutoff_ts + 1: False,
    }
    for as_of, expected in samples.items():
        result = evaluate_position(
            request(
                as_of,
                profile="CASH_INDEX_AM",
                schedule=schedule,
                config=config,
                quote=underlying(as_of, "110"),
                quotes=(option_quote(as_of),),
            )
        )
        assert ("AM_SETTLEMENT_RTH_AND_CURB_CUTOFF" in flags(result)) is expected
        assert "BROKER_CLOSEOUT_WINDOW_APPROACHING" not in flags(result)

    other = THURSDAY if day == TUESDAY else TUESDAY
    other_settlement = "2026-12-16" if other == TUESDAY else "2026-12-18"
    other_schedule = schedule_for(
        "CASH_INDEX_AM",
        other,
        config,
        settlement_day=other_settlement,
    )
    assert schedule.prior_day_rth_close_ts != other_schedule.prior_day_rth_close_ts
    assert (
        schedule.prior_day_curb_hard_cutoff_ts
        != other_schedule.prior_day_curb_hard_cutoff_ts
    )


@P2_GUARDIAN_05
def test_half_day_pin_says_dne_is_not_guaranteed() -> None:
    config = default_schedule_config()
    schedule = resolve_session_schedule(
        config,
        "PHYSICAL_STANDARD",
        date(2026, 11, 27),
        clock_overrides={
            "rth_close": "13:00",
            "broker_closeout_start": "12:30",
            "dne_deadline": "13:00",
        },
        is_half_day=True,
        is_expiration_session=True,
    )
    as_of = at("2026-11-27", "12:30")
    spread = position(
        (
            leg(strike="500", expiry_day="2026-11-27"),
            leg(
                "leg:short",
                quantity=-1,
                strike="505",
                expiry_day="2026-11-27",
            ),
        )
    )
    result = evaluate_position(
        request(
            as_of,
            held=spread,
            schedule=schedule,
            config=config,
            quote=underlying(as_of, "500.40"),
            quotes=(
                option_quote(as_of, bid="3", ask="3.10"),
                option_quote(as_of, leg_id="leg:short", bid="1", ask="1.10"),
            ),
        )
    )

    assert result.defined_risk is True
    assert PIN_RISK_FLAG in flags(result)
    assert result.dne_guaranteed_on_half_day is False
    assert "DNE is not guaranteed on half-days." in " ".join(result.detail_notes)
    assert any(item.kind == "pin_risk_review" for item in result.suggestions)
    assert all(item.executable is False for item in result.suggestions)
    assert "half-day-clock-undefined" not in result.limitations
    assert "half-day-dne-unverified" in result.limitations
    assert "DNE clock" in " ".join(result.detail_notes)


@P2_GUARDIAN_05
def test_short_call_dividend_risk_and_suppression() -> None:
    config = default_schedule_config()
    schedule = schedule_for("PHYSICAL_STANDARD", config=config)
    as_of = at(DAY, "15:00")
    dividend = UpcomingExDividend(
        ex_dividend_date="2026-12-16",
        cash_dividend_per_share=Decimal("0.50"),
        warning_start_ts=at(DAY, "14:00"),
        market_close_ts=at(DAY, "16:00"),
    )
    short_call = position(
        (leg(quantity=-1, strike="100"),), entry_kind="credit", entry_premium="1.20"
    )
    risky = evaluate_position(
        request(
            as_of,
            held=short_call,
            schedule=schedule,
            dividend=dividend,
            quote=underlying(as_of, "101"),
            quotes=(option_quote(as_of, bid="1.10", ask="1.10"),),
        )
    )
    covered = evaluate_position(
        request(
            as_of,
            held=short_call,
            schedule=schedule,
            dividend=dividend,
            quote=underlying(as_of, "101"),
            quotes=(option_quote(as_of, bid="1.80", ask="1.80"),),
        )
    )
    stale = evaluate_position(
        request(
            as_of,
            held=short_call,
            schedule=schedule,
            dividend=dividend,
            idea=thesis(direction="bearish", invalidation="100", stop=None),
            quote=underlying(as_of, "101"),
            quotes=(option_quote(as_of, quality="stale", bid="1.10", ask="1.10"),),
        )
    )

    assert "EARLY_ASSIGNMENT_DIVIDEND_RISK" in flags(risky)
    assert any(item.kind == "assignment_risk_review" for item in risky.suggestions)
    assert "EARLY_ASSIGNMENT_DIVIDEND_RISK" not in flags(covered)
    assert stale.primary_state == "INVALIDATION"
    assert "EARLY_ASSIGNMENT_DIVIDEND_RISK" not in flags(stale)
    assert stale.option_premium is None
    assert "dividend-extrinsic-suppressed" in stale.limitations


@P2_GUARDIAN_05
def test_non_expiring_physical_position_has_no_closeout_flag() -> None:
    config = default_schedule_config()
    schedule = schedule_for(
        "PHYSICAL_STANDARD",
        DAY,
        config=config,
        is_expiration_session=True,
    )
    held = position((leg(expiry_day="2027-03-19"),))
    for clock in ("15:40", "15:50"):
        as_of = at(DAY, clock)
        result = evaluate_position(
            request(
                as_of,
                held=held,
                schedule=schedule,
                config=config,
                quote=underlying(as_of, "110"),
            )
        )
        assert "BROKER_CLOSEOUT_WINDOW_APPROACHING" not in flags(result)
        assert not any(
            suggestion.kind == "closeout_window_review"
            for suggestion in result.suggestions
        )


@P2_GUARDIAN_05
def test_spx_quote_cannot_drive_spy_spread_strike_check() -> None:
    as_of = at(DAY, "15:50")
    held = position(
        (
            leg(strike="600", expiry_day=DAY),
            leg("leg:605", quantity=-1, strike="605", expiry_day=DAY),
        )
    )
    result = evaluate_position(
        request(
            as_of,
            held=held,
            idea=thesis(reference="SPX", invalidation="5000", stop=None),
            quote=underlying(as_of, "600", symbol="SPX"),
        )
    )
    assert result.primary_state == "CONFIRMATION_REQUIRED"
    assert "leg-underlying-symbol-mismatch" in result.limitations
    assert result.suggestions == ()
    assert PIN_RISK_FLAG not in flags(result)


@P2_GUARDIAN_05
def test_spx_quote_does_not_create_spy_dividend_assignment_risk() -> None:
    as_of = at(DAY, "15:00")
    held = position((leg(quantity=-1, strike="700", symbol="SPY", expiry_day=DAY),))
    dividend = UpcomingExDividend(
        ex_dividend_date="2026-12-16",
        cash_dividend_per_share=Decimal("1.50"),
        warning_start_ts=at(DAY, "14:00"),
        market_close_ts=at(DAY, "16:00"),
    )
    result = evaluate_position(
        request(
            as_of,
            held=held,
            dividend=dividend,
            idea=thesis(reference="SPX", invalidation="5000", stop=None),
            quote=underlying(as_of, "6000", symbol="SPX"),
            quotes=(option_quote(as_of, bid="1", ask="1"),),
        )
    )
    assert "EARLY_ASSIGNMENT_DIVIDEND_RISK" not in flags(result)
    assert "leg-underlying-symbol-mismatch" in result.limitations
    assert result.primary_state == "CONFIRMATION_REQUIRED"


@P2_GUARDIAN_03
def test_spy_quote_verified_spx_translation_for_spx_leg() -> None:
    as_of = at(DAY, "12:00")
    held = position((leg(symbol="SPX", strike="5000", expiry_day=DAY),))
    result = evaluate_position(
        request(
            as_of,
            held=held,
            idea=thesis(reference="SPX", invalidation="5000", warning="50"),
            quote=underlying(
                as_of,
                "510",
                symbol="SPY",
                translated="SPX",
                translated_price="5100",
                verified=True,
            ),
        )
    )
    assert result.primary_state == "NORMAL_PULLBACK"
    assert "leg-underlying-symbol-mismatch" not in result.limitations


@P2_GUARDIAN_05
def test_late_close_pin_window_runs_until_option_close() -> None:
    config = default_schedule_config()
    schedule = schedule_for(
        "PHYSICAL_LATE_CLOSE",
        DAY,
        config=config,
        is_expiration_session=True,
    )
    as_of = at(DAY, "16:05")
    held = position(
        (
            leg(strike="500", expiry_day=DAY),
            leg("leg:short", quantity=-1, strike="505", expiry_day=DAY),
        )
    )
    result = evaluate_position(
        request(
            as_of,
            held=held,
            profile="PHYSICAL_LATE_CLOSE",
            schedule=schedule,
            config=config,
            quote=underlying(as_of, "500"),
        )
    )
    assert PIN_RISK_FLAG in flags(result)


@P2_GUARDIAN_05
def test_missing_am_settlement_date_is_rejected() -> None:
    config = default_schedule_config()
    with pytest.raises(ValueError, match="AM settlement requires"):
        schedule_for("CASH_INDEX_AM", TUESDAY, config)
    with pytest.raises(ValueError, match="settlement date"):
        resolve_session_schedule(
            config,
            "CASH_INDEX_AM",
            date.fromisoformat(TUESDAY),
            settlement_date=date.fromisoformat(TUESDAY),
        )


@P2_GUARDIAN_05
def test_max_underlying_age_is_explicit_and_consistent(tmp_path: Path) -> None:
    payload = json.loads(DEFAULTS.read_text(encoding="utf-8"))
    payload.pop("max_underlying_age_seconds")
    missing = tmp_path / "missing-max-age.json"
    missing.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(ValueError, match="max_underlying_age_seconds"):
        load_schedule_config(missing)

    payload["max_underlying_age_seconds"] = 301
    inconsistent = tmp_path / "inconsistent-max-age.json"
    inconsistent.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(ValidationError, match="must match"):
        load_schedule_config(inconsistent)


@P2_GUARDIAN_05
def test_schedule_override_needs_no_code_edit(tmp_path: Path) -> None:
    payload = json.loads(DEFAULTS.read_text(encoding="utf-8"))
    for rule in payload["profiles"]:
        if rule["profile"] == "PHYSICAL_STANDARD":
            rule["rth_close"] = "14:00"
            rule["broker_closeout_start"] = "13:30"
    payload["config_id"] = "guardian-schedule:override"
    json_path = tmp_path / "override.json"
    json_path.write_text(json.dumps(payload), encoding="utf-8")
    overridden = load_schedule_config(json_path)
    toml_path = tmp_path / "override.toml"
    toml_path.write_text(
        "\n".join(
            [
                'config_id = "guardian-schedule:toml"',
                'effective_from_local = "2026-12-12"',
                'timezone = "America/New_York"',
                "warning_lead_ns = 900000000000",
                "pin_window_lead_ns = 3600000000000",
                "quote_staleness_limit_ns = 60000000000",
                "max_underlying_age_seconds = 60",
                'pin_distance = "2"',
                "review_prompt_ttl_ns = 300000000000",
                "",
                "[[profiles]]",
                'profile = "PHYSICAL_STANDARD"',
                "broker_auto_closeout_applies = true",
                "dne_guaranteed_on_half_day = false",
                'rth_close = "14:00"',
                'broker_closeout_start = "13:30"',
                'dne_deadline = "17:00"',
                "",
                "[[profiles]]",
                'profile = "PHYSICAL_LATE_CLOSE"',
                "broker_auto_closeout_applies = true",
                "dne_guaranteed_on_half_day = false",
                'rth_close = "16:15"',
                'broker_closeout_start = "15:45"',
                'underlying_reference_close = "16:00"',
                'dne_deadline = "17:00"',
                "",
                "[[profiles]]",
                'profile = "CASH_INDEX_PM"',
                "broker_auto_closeout_applies = false",
                "dne_guaranteed_on_half_day = false",
                'expiration_day_trading_close = "16:00"',
                "",
                "[[profiles]]",
                'profile = "CASH_INDEX_AM"',
                "broker_auto_closeout_applies = false",
                "dne_guaranteed_on_half_day = false",
                'prior_day_rth_close = "16:15"',
                'prior_day_curb_hard_cutoff = "17:00"',
                "",
            ]
        ),
        encoding="utf-8",
    )
    from_toml = load_schedule_config(toml_path)
    as_of = at(DAY, "13:40")
    expiring_position = position((leg(expiry_day=DAY),))
    custom = evaluate_position(
        request(
            as_of,
            held=expiring_position,
            config=overridden,
            schedule=schedule_for(
                "PHYSICAL_STANDARD",
                config=overridden,
                is_expiration_session=True,
            ),
            quote=underlying(as_of, "110"),
        )
    )
    baseline = evaluate_position(request(as_of, quote=underlying(as_of, "110")))

    assert "BROKER_CLOSEOUT_WINDOW_APPROACHING" in flags(custom)
    assert "BROKER_CLOSEOUT_WINDOW_APPROACHING" not in flags(baseline)
    assert from_toml.pin_distance == Decimal("2")
    assert from_toml.config_id == "guardian-schedule:toml"
    rejected = from_toml.model_dump(mode="json")
    for rule in rejected["profiles"]:
        if rule["profile"] == "CASH_INDEX_PM":
            rule["broker_auto_closeout_applies"] = True
    with pytest.raises(ValidationError):
        GuardianScheduleConfig.model_validate(rejected)


@P2_GUARDIAN_02
def test_one_hour_old_underlying_is_not_normal_pullback() -> None:
    as_of = at(DAY, "12:00")
    age = 3_600_000_000_000
    quote = UnderlyingQuote(
        symbol="SPY",
        bid=Decimal("110"),
        ask=Decimal("110"),
        event_time_utc=as_of - age,
        available_time_utc=as_of - age,
        quality="ok",
    )
    result = evaluate_position(request(as_of, quote=quote))
    assert result.primary_state == "CONFIRMATION_REQUIRED"
    assert result.structure_observation is None
    assert "underlying-price-stale" in result.limitations
    assert any(
        "Unconfirmed stale-price structure reading" in note
        for note in result.detail_notes
    )
    assert "OPTION_DECAY_OR_DECLARED_STOP_BREACHED" not in flags(result)


@P2_GUARDIAN_02
@pytest.mark.parametrize(
    ("price", "quality"),
    [
        ("99", "ok"),
        ("99", "missing"),
    ],
)
def test_24_hour_or_missing_flagged_price_is_unconfirmed(
    price: str,
    quality: str,
) -> None:
    as_of = at(DAY, "12:00")
    age = 86_400_000_000_000
    quote = UnderlyingQuote(
        symbol="SPY",
        bid=Decimal(price),
        ask=Decimal(price),
        event_time_utc=as_of - age,
        available_time_utc=as_of - age,
        quality=quality,  # type: ignore[arg-type]
    )
    result = evaluate_position(request(as_of, idea=thesis(stop="100"), quote=quote))
    assert result.primary_state == "CONFIRMATION_REQUIRED"
    assert result.structure_observation is None
    assert "underlying-price-stale" in result.limitations
    assert "OPTION_DECAY_OR_DECLARED_STOP_BREACHED" not in flags(result)


@P2_GUARDIAN_03
def test_thesis_leg_symbol_mismatch_is_confirmable_at_noon() -> None:
    as_of = at(DAY, "12:00")
    held = position((leg(symbol="SPY", expiry_day=DAY),))
    result = evaluate_position(
        request(
            as_of,
            held=held,
            idea=thesis(reference="SPX", invalidation="5000", stop=None),
            quote=underlying(as_of, "5000", symbol="SPX"),
        )
    )
    assert result.primary_state == "CONFIRMATION_REQUIRED"
    assert "leg-underlying-symbol-mismatch" in result.limitations
    assert result.suggestions == ()


@P2_GUARDIAN_05
def test_calendar_spread_checks_expiring_leg_for_pin() -> None:
    as_of = at(DAY, "15:50")
    held = position(
        (
            leg("leg:short", quantity=-1, strike="100", expiry_day=DAY),
            leg("leg:long", quantity=1, strike="100", expiry_day="2027-01-15"),
        )
    )
    schedule = schedule_for(
        "PHYSICAL_STANDARD",
        DAY,
        is_expiration_session=True,
    )
    result = evaluate_position(
        request(
            as_of,
            held=held,
            schedule=schedule,
            quote=underlying(as_of, "100.2"),
        )
    )
    assert PIN_RISK_FLAG in flags(result)
    assert any(item.kind == "pin_risk_review" for item in result.suggestions)


@P2_GUARDIAN_05
def test_diagonal_expiring_leg_checks_pin_only() -> None:
    as_of = at(DAY, "15:50")
    held = position(
        (
            leg("leg:short", quantity=-1, strike="100", expiry_day=DAY),
            leg("leg:later", quantity=1, strike="105", expiry_day="2027-01-15"),
        )
    )
    schedule = schedule_for(
        "PHYSICAL_STANDARD",
        DAY,
        is_expiration_session=True,
    )
    result = evaluate_position(
        request(
            as_of,
            held=held,
            schedule=schedule,
            quote=underlying(as_of, "100.2"),
        )
    )
    assert PIN_RISK_FLAG in flags(result)


@P2_GUARDIAN_05
def test_non_expiring_leg_alone_never_triggers_pin() -> None:
    as_of = at(DAY, "15:50")
    held = position((leg(strike="100", expiry_day="2027-01-15"),))
    schedule = schedule_for(
        "PHYSICAL_STANDARD",
        DAY,
        is_expiration_session=True,
    )
    result = evaluate_position(
        request(
            as_of,
            held=held,
            schedule=schedule,
            quote=underlying(as_of, "100"),
        )
    )
    assert PIN_RISK_FLAG not in flags(result)


@P2_GUARDIAN_05
def test_am_half_day_preserves_cutoff_and_pm_close() -> None:
    config = default_schedule_config()
    am_schedule = schedule_for(
        "CASH_INDEX_AM",
        "2026-12-24",
        config=config,
        is_half_day=True,
        settlement_day="2026-12-28",
    )
    am_as_of = am_schedule.prior_day_rth_close_ts
    assert am_as_of is not None
    am_result = evaluate_position(
        request(
            am_as_of,
            profile="CASH_INDEX_AM",
            schedule=am_schedule,
            config=config,
            quote=underlying(am_as_of, "5000"),
        )
    )
    assert "AM_SETTLEMENT_RTH_AND_CURB_CUTOFF" in flags(am_result)
    assert "half-day-clock-undefined" in am_result.limitations

    pm_schedule = schedule_for(
        "CASH_INDEX_PM",
        "2026-12-24",
        config=config,
        is_half_day=True,
        is_expiration_session=True,
    )
    assert pm_schedule.expiration_day_trading_close_ts is not None
    pm_result = evaluate_position(
        request(
            at("2026-12-24", "15:50"),
            profile="CASH_INDEX_PM",
            schedule=pm_schedule,
            config=config,
            quote=underlying(at("2026-12-24", "15:50"), "5000"),
        )
    )
    assert "half-day-clock-undefined" in pm_result.limitations
    assert pm_schedule.is_half_day is True
    assert pm_schedule.half_day_flag_mismatch is False
    assert pm_result.primary_state == "CONFIRMATION_REQUIRED"


@P2_GUARDIAN_05
def test_pm_half_day_flag_mismatch_uses_calendar_close() -> None:
    config = default_schedule_config()
    schedule = resolve_session_schedule(
        config,
        "CASH_INDEX_PM",
        date(2026, 12, 24),
        is_half_day=False,
        is_expiration_session=True,
    )
    assert schedule.is_half_day is True
    assert schedule.half_day_flag_mismatch is True
    assert schedule.expiration_day_trading_close_ts is not None
    as_of = at("2026-12-24", "12:00")
    result = evaluate_position(
        request(
            as_of,
            profile="CASH_INDEX_PM",
            schedule=schedule,
            config=config,
            quote=underlying(as_of, "5000"),
        )
    )
    assert result.primary_state == "CONFIRMATION_REQUIRED"
    assert "half-day-flag-mismatch" in result.limitations


@P2_GUARDIAN_05
def test_pm_regular_day_is_not_half_day() -> None:
    config = default_schedule_config()
    schedule = resolve_session_schedule(
        config,
        "CASH_INDEX_PM",
        date(2026, 12, 15),
        is_half_day=True,
        is_expiration_session=True,
    )
    assert schedule.is_half_day is False
    assert schedule.half_day_flag_mismatch is True
    as_of = at("2026-12-15", "12:00")
    result = evaluate_position(
        request(
            as_of,
            profile="CASH_INDEX_PM",
            schedule=schedule,
            config=config,
            quote=underlying(as_of, "5000"),
        )
    )
    assert result.primary_state == "CONFIRMATION_REQUIRED"
    assert "half-day-flag-mismatch" in result.limitations


@P2_GUARDIAN_05
def test_am_session_must_be_last_trading_day_before_settlement() -> None:
    config = default_schedule_config()
    with pytest.raises(ValueError, match="last Cboe trading day"):
        resolve_session_schedule(
            config,
            "CASH_INDEX_AM",
            date(2026, 12, 23),
            settlement_date=date(2026, 12, 28),
        )


@P2_GUARDIAN_02
def test_missing_and_crossed_underlying_note_text() -> None:
    as_of = at(DAY, "12:00")
    missing_request = request(as_of).model_copy(update={"underlying_quote": None})
    missing = evaluate_position(missing_request)
    crossed = evaluate_position(
        request(
            as_of,
            quote=underlying(as_of, "99", quality="crossed"),
        )
    )
    assert missing.primary_state == "CONFIRMATION_REQUIRED"
    assert "underlying quote missing" in " ".join(missing.detail_notes)
    assert crossed.primary_state == "CONFIRMATION_REQUIRED"
    assert "underlying quote crossed" in " ".join(crossed.detail_notes)


@P2_GUARDIAN_05
@pytest.mark.parametrize(
    "profile",
    ["PHYSICAL_STANDARD", "PHYSICAL_LATE_CLOSE", "CASH_INDEX_PM"],
)
def test_pre_coverage_physical_and_pm_profiles_still_resolve(profile: str) -> None:
    config = default_schedule_config()
    schedule = resolve_session_schedule(
        config,
        profile,  # type: ignore[arg-type]
        date(2023, 5, 31),
        is_expiration_session=True,
    )
    assert schedule.calendar_coverage_missing is False
    assert schedule.session_date == "2023-05-31"


@P2_GUARDIAN_05
def test_unverified_cboe_history_does_not_invent_a_half_day() -> None:
    config = default_schedule_config()
    for profile in ("PHYSICAL_STANDARD", "PHYSICAL_LATE_CLOSE"):
        with pytest.raises(UnverifiedFactError, match="cboe-us-options.holidays"):
            resolve_session_schedule(
                config,
                profile,  # type: ignore[arg-type]
                date(2025, 12, 24),
                is_expiration_session=True,
            )


@P2_GUARDIAN_06
def test_pre_coverage_am_profile_is_confirmation() -> None:
    config = default_schedule_config()
    schedule = resolve_session_schedule(
        config,
        "CASH_INDEX_AM",
        date(2023, 5, 31),
        settlement_date=date(2023, 6, 1),
    )
    assert schedule.calendar_coverage_missing is True


@P2_GUARDIAN_06
def test_am_calendar_coverage_missing_is_confirmation() -> None:
    config = default_schedule_config()
    schedule = resolve_session_schedule(
        config,
        "CASH_INDEX_AM",
        date(2027, 12, 30),
        settlement_date=date(2028, 1, 3),
    )
    as_of = at("2027-12-30", "16:00")
    result = evaluate_position(
        request(
            as_of,
            profile="CASH_INDEX_AM",
            schedule=schedule,
            config=config,
            quote=underlying(as_of, "5000"),
        )
    )
    assert schedule.calendar_coverage_missing is True
    assert result.primary_state == "CONFIRMATION_REQUIRED"
    assert "calendar-coverage-missing" in result.limitations


@P2_GUARDIAN_05
def test_half_day_flag_mismatch_uses_calendar_value() -> None:
    config = default_schedule_config()
    schedule = resolve_session_schedule(
        config,
        "PHYSICAL_STANDARD",
        date(2026, 12, 24),
        is_half_day=False,
        is_expiration_session=True,
    )
    as_of = at("2026-12-24", "12:00")
    held = position((leg(expiry_day="2026-12-24"),))
    result = evaluate_position(
        request(
            as_of,
            held=held,
            schedule=schedule,
            config=config,
            quote=underlying(as_of, "500"),
        )
    )
    assert schedule.is_half_day is True
    assert schedule.half_day_flag_mismatch is True
    assert "half-day-flag-mismatch" in result.limitations
    assert result.primary_state == "CONFIRMATION_REQUIRED"


@P2_GUARDIAN_06
def test_watchdog_staleness_death_and_unavailable() -> None:
    config = WatchdogConfig(
        heartbeat_stale_after_ns=30_000_000_000,
        heartbeat_dead_after_ns=90_000_000_000,
        feed_stale_after_ns=30_000_000_000,
    )
    as_of = at(DAY, "12:00")

    def observe(**kwargs: object) -> WatchdogObservation:
        payload = {
            "as_of_ts": as_of,
            "process_heartbeat_ts": as_of,
            "feed_heartbeat_ts": as_of,
            "monitoring_available": True,
            "code_version": CODE,
            "alert_id": "watchdog-alert:case",
        }
        payload.update(kwargs)
        return WatchdogObservation.model_validate(payload)

    live = evaluate_watchdog(observe(), config)
    stale = evaluate_watchdog(
        observe(feed_heartbeat_ts=as_of - 30_000_000_000),
        config,
    )
    dead = evaluate_watchdog(
        observe(process_heartbeat_ts=as_of - 90_000_000_000),
        config,
    )
    missing = evaluate_watchdog(observe(process_heartbeat_ts=None), config)
    missing_feed = evaluate_watchdog(observe(feed_heartbeat_ts=None), config)
    dead_feed = evaluate_watchdog(
        observe(feed_heartbeat_ts=as_of - 90_000_000_000),
        config,
    )
    unavailable = evaluate_watchdog(observe(monitoring_available=False), config)
    future = evaluate_watchdog(observe(feed_heartbeat_ts=as_of + 1), config)
    again = evaluate_watchdog(observe(), config)

    assert live.state == "LIVE"
    assert live.owner_must_check_broker_directly is False
    assert live.automated_monitoring_available is True
    assert stale.state == "STALE"
    assert dead.state == "DEAD"
    assert missing.state == "DEAD"
    assert "Guardian heartbeat is dead" in missing.detail
    assert missing_feed.state == "DEAD"
    assert missing_feed.feed_state == "dead"
    assert missing_feed.process_state == "live"
    assert "feed heartbeat was never seen" in missing_feed.detail
    assert "Guardian heartbeat is dead" not in missing_feed.detail
    assert dead_feed.state == "DEAD"
    assert dead_feed.feed_state == "dead"
    assert dead_feed.process_state == "live"
    assert "feed heartbeat is dead" in dead_feed.detail
    assert "Guardian heartbeat is dead" not in dead_feed.detail
    assert unavailable.state == "MONITORING_UNAVAILABLE"
    assert future.state == "MONITORING_UNAVAILABLE"
    for alert in (stale, dead, missing, missing_feed, dead_feed, unavailable, future):
        assert alert.owner_must_check_broker_directly is True
        assert "Check Robinhood directly." in alert.detail
        assert alert.side_effects == "none"
        assert alert.read_only is True
        assert alert.order_placed is False
        assert alert.stop_modified is False
        assert alert.exit_claimed is False
    assert live.model_dump() == again.model_dump()


@P2_GUARDIAN_06
def test_evaluator_and_watchdog_have_no_side_effects(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    as_of = at(DAY, "12:00")
    prepared = request(as_of)
    observation = WatchdogObservation(
        as_of_ts=as_of,
        process_heartbeat_ts=as_of,
        feed_heartbeat_ts=as_of,
        monitoring_available=True,
        code_version=CODE,
        alert_id="watchdog-alert:readonly",
    )
    watchdog_config = WatchdogConfig(
        heartbeat_stale_after_ns=1,
        heartbeat_dead_after_ns=2,
        feed_stale_after_ns=1,
    )

    def fail(*args: object, **kwargs: object) -> object:
        raise AssertionError("side effect or wall clock")

    monkeypatch.setattr("time.time", fail)
    monkeypatch.setattr("builtins.open", fail)
    result = evaluate_position(prepared)
    alert = evaluate_watchdog(observation, watchdog_config)

    assert result.order_placed is False
    assert result.stop_modified is False
    assert result.exit_claimed is False
    assert alert.side_effects == "none"
    assert evaluate_position(prepared).model_dump() == result.model_dump()


@P2_GUARDIAN_06
def test_guardian_sources_stay_offline_and_clock_free() -> None:
    for path in SOURCE.rglob("*.py"):
        source = path.read_text(encoding="utf-8")
        assert CLOCK_LITERAL.findall(source) == []
        assert "datetime.now" not in source
        assert "time.time" not in source
        tree = ast.parse(source)
        for node in ast.walk(tree):
            if isinstance(node, ast.Constant) and type(node.value) is int:
                assert node.value not in BANNED_HOUR_INTS
            if isinstance(node, ast.Import):
                modules = [alias.name.split(".")[0] for alias in node.names]
                assert "socket" not in modules
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
                assert node.func.id not in {"open", "system", "urlopen"}
    exercise_lines = [
        line
        for path in SOURCE.rglob("*.py")
        for line in path.read_text(encoding="utf-8").splitlines()
        if "exercise" in line.lower()
    ]
    assert exercise_lines == ['PIN_RISK_FLAG = "PIN_OR_AFTER_HOURS_EXERCISE_RISK"']


@P2_GUARDIAN_02
def test_missing_underlying_quote_marks_structure_unavailable() -> None:
    as_of = at(DAY, "12:00")
    base = request(as_of, idea=thesis(stop="100"))
    missing = base.model_copy(update={"underlying_quote": None})
    result = evaluate_position(missing)
    assert result.primary_state == "CONFIRMATION_REQUIRED"
    assert result.structure_observation is None
    assert "underlying-price-stale" in result.limitations
    assert "OPTION_DECAY_OR_DECLARED_STOP_BREACHED" not in flags(result)


@P2_GUARDIAN_02
def test_inverted_or_stale_event_time_cannot_drive_price() -> None:
    as_of = at(DAY, "12:00")
    with pytest.raises(ValidationError):
        UnderlyingQuote(
            symbol="SPY",
            bid=Decimal("99"),
            ask=Decimal("99"),
            event_time_utc=as_of,
            available_time_utc=as_of - 1,
            quality="ok",
        )
    with pytest.raises(ValidationError):
        OptionLegQuote(
            leg_id="leg:call",
            bid=Decimal("1"),
            ask=Decimal("1"),
            event_time_utc=as_of,
            available_time_utc=as_of - 1,
            quality="ok",
        )
    assert _quote_unusable("ok", Decimal("1"), Decimal("1"), 20, 10, 20, 100) is True
    stale_event = as_of - 61_000_000_000
    result = evaluate_position(
        request(
            as_of,
            idea=thesis(stop="100"),
            quote=UnderlyingQuote(
                symbol="SPY",
                bid=Decimal("99"),
                ask=Decimal("99"),
                event_time_utc=stale_event,
                available_time_utc=as_of,
                quality="ok",
                source_watermark=11,
                evidence_refs=("evidence:underlying",),
            ),
        )
    )
    assert result.structure_observation is None
    assert result.primary_state == "CONFIRMATION_REQUIRED"
    assert "OPTION_DECAY_OR_DECLARED_STOP_BREACHED" not in flags(result)
    assert "underlying-price-stale" in result.limitations


@P2_GUARDIAN_06
def test_source_watermarks_are_frozen() -> None:
    result = evaluate_position(request(at(DAY, "12:00")))
    assert dict(result.source_watermarks) == {
        "underlying:SPY": 11,
        "leg:leg:call": 12,
    }
    with pytest.raises(TypeError):
        result.source_watermarks["underlying:SPY"] = 99
    assert result.model_dump()["source_watermarks"] == {
        "underlying:SPY": 11,
        "leg:leg:call": 12,
    }
    assert result.source_watermark("underlying:SPY") == 11
    assert result.source_watermark("leg:leg:call") == 12
    assert "underlying:SPY" in result.source_watermarks
    assert "absent" not in result.source_watermarks
    assert result.source_watermarks["underlying:SPY"] == 11
    assert result.source_watermarks.get("leg:leg:call") == 12
    assert result.source_watermarks.get("absent") is None
    assert len(result.source_watermarks) == 2
    assert set(result.source_watermarks) == {"underlying:SPY", "leg:leg:call"}
    assert repr(result.source_watermarks) == (
        "FrozenSourceWatermarks({'underlying:SPY': 11, 'leg:leg:call': 12})"
    )
    with pytest.raises(TypeError):
        result.source_watermarks._values["underlying:SPY"] = 1
    with pytest.raises(AttributeError):
        result.source_watermarks.extra = 1


@P2_GUARDIAN_03
def test_spy_quote_verified_translation_to_spx_thesis_is_accepted() -> None:
    as_of = at(DAY, "12:00")
    held = position((leg(symbol="SPY", strike="500", expiry_day=DAY),))
    result = evaluate_position(
        request(
            as_of,
            held=held,
            idea=thesis(reference="SPX", invalidation="5000", warning="50", stop=None),
            quote=underlying(
                as_of,
                "510",
                symbol="SPY",
                translated="SPX",
                translated_price="5100",
                verified=True,
            ),
        )
    )
    assert result.primary_state == "NORMAL_PULLBACK"
    assert "leg-underlying-symbol-mismatch" not in result.limitations


@P2_GUARDIAN_03
def test_unverified_own_symbol_translation_stays_a_mismatch() -> None:
    as_of = at(DAY, "12:00")
    held = position((leg(symbol="SPY", strike="500", expiry_day=DAY),))
    result = evaluate_position(
        request(
            as_of,
            held=held,
            idea=thesis(reference="SPX", invalidation="5000", warning="50", stop=None),
            quote=underlying(
                as_of,
                "510",
                symbol="SPY",
                translated="SPX",
                translated_price="5100",
                verified=False,
            ),
        )
    )
    assert result.primary_state == "CONFIRMATION_REQUIRED"
    assert "leg-underlying-symbol-mismatch" in result.limitations
    assert result.suggestions == ()


@P2_GUARDIAN_03
def test_leg_multiplier_mismatch_fails_closed() -> None:
    as_of = at(DAY, "12:00")
    mini = leg().model_copy(update={"multiplier": Decimal("10")})
    result = evaluate_position(request(as_of, held=position((mini,))))
    assert result.primary_state == "CONFIRMATION_REQUIRED"
    assert "leg-multiplier-mismatch" in result.limitations
    assert result.unrealized_pnl is None
    assert result.pnl_suppressed is True
    assert result.suggestions == ()


@P2_GUARDIAN_03
def test_matching_leg_multiplier_is_the_package_scale() -> None:
    as_of = at(DAY, "12:00")
    mini = leg().model_copy(update={"multiplier": Decimal("10")})
    entry = position().net_entry.model_copy(update={"multiplier": Decimal("10")})
    held = position((mini,)).model_copy(update={"net_entry": entry})
    result = evaluate_position(
        request(
            as_of,
            held=held,
            quotes=(option_quote(as_of, bid="3", ask="3.10"),),
        )
    )
    assert result.primary_state == "NORMAL_PULLBACK"
    assert "leg-multiplier-mismatch" not in result.limitations
    assert result.unrealized_pnl == Decimal("5")


@P2_GUARDIAN_06
def test_source_watermarks_reject_untyped_values() -> None:
    result = evaluate_position(request(at(DAY, "12:00")))
    payload = result.model_dump()
    schema = GuardianEvaluation.model_json_schema()["properties"]["source_watermarks"]
    assert schema["type"] == "object"
    assert schema["additionalProperties"]["type"] == "integer"
    assert schema["additionalProperties"]["minimum"] == 0
    rejected = (
        {"underlying:SPY": -5},
        {"underlying:SPY": "abc"},
        {"underlying:SPY": 1.5},
        {"underlying:SPY": True},
        {1: 11},
    )
    for watermarks in rejected:
        candidate = dict(payload)
        candidate["source_watermarks"] = watermarks
        with pytest.raises(ValidationError):
            GuardianEvaluation.model_validate(candidate)


@P2_GUARDIAN_06
def test_source_watermarks_round_trip_deepcopy_and_pickle() -> None:
    result = evaluate_position(request(at(DAY, "12:00")))
    cloned = copy.deepcopy(result)
    restored = pickle.loads(pickle.dumps(result))
    assert dict(cloned.source_watermarks) == dict(result.source_watermarks)
    assert dict(restored.source_watermarks) == dict(result.source_watermarks)
    assert cloned.model_dump() == result.model_dump()
    assert restored.model_dump() == result.model_dump()
    with pytest.raises(TypeError):
        cloned.source_watermarks["underlying:SPY"] = 1
    with pytest.raises(TypeError):
        restored.source_watermarks["underlying:SPY"] = 1
    assert cloned.source_watermark("leg:leg:call") == 12
    assert restored.source_watermark("underlying:SPY") == 11
    assert "underlying:SPY" in restored.source_watermarks
    assert restored.source_watermarks["leg:leg:call"] == 12


@P2_GUARDIAN_06
def test_watermark_namespaces_keep_colliding_symbols() -> None:
    as_of = at(DAY, "12:00")
    held = position((leg(symbol="leg:call"),))
    result = evaluate_position(
        request(
            as_of,
            held=held,
            idea=thesis(reference="leg:call"),
            quote=underlying(as_of, "110", symbol="leg:call"),
        )
    )
    assert result.source_watermark("underlying:leg:call") == 11
    assert result.source_watermark("leg:leg:call") == 12
    assert dict(result.source_watermarks) == {
        "underlying:leg:call": 11,
        "leg:leg:call": 12,
    }


def _raise_from_select(monkeypatch: pytest.MonkeyPatch, error: Exception) -> None:
    registry = load_registry()

    def select_calendar(series_id: str, as_of_utc_ns: int) -> object:
        raise error

    monkeypatch.setattr(registry, "select_calendar", select_calendar)
    monkeypatch.setattr(
        "ceres_guardian.config.load_registry",
        lambda root=None: registry,
    )


@P2_GUARDIAN_06
def test_definition_not_effective_is_calendar_coverage_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _raise_from_select(monkeypatch, DefinitionNotEffective("patched"))
    config = default_schedule_config()
    physical = resolve_session_schedule(
        config,
        "PHYSICAL_STANDARD",
        date(2026, 12, 15),
    )
    assert physical.calendar_coverage_missing is True
    as_of = at("2026-12-15", "12:00")
    physical_result = evaluate_position(
        request(as_of, schedule=physical, config=config, quote=underlying(as_of, "110"))
    )
    assert physical_result.primary_state == "CONFIRMATION_REQUIRED"
    assert "calendar-coverage-missing" in physical_result.limitations

    am_day = date(2026, 12, 17)
    am = resolve_session_schedule(
        config,
        "CASH_INDEX_AM",
        am_day,
        settlement_date=date(2026, 12, 18),
    )
    assert am.calendar_coverage_missing is True
    am_as_of = at("2026-12-17", "12:00")
    am_result = evaluate_position(
        request(
            am_as_of,
            profile="CASH_INDEX_AM",
            schedule=am,
            config=config,
            quote=underlying(am_as_of, "5000"),
        )
    )
    assert am_result.primary_state == "CONFIRMATION_REQUIRED"
    assert "calendar-coverage-missing" in am_result.limitations


@P2_GUARDIAN_06
def test_calendar_registry_error_still_propagates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _raise_from_select(monkeypatch, RegistryError("calendar lookup failed"))
    with pytest.raises(RegistryError, match="calendar lookup failed"):
        resolve_session_schedule(
            default_schedule_config(),
            "PHYSICAL_STANDARD",
            date(2026, 12, 15),
        )


@P2_GUARDIAN_05
def test_session_calendar_has_no_fixed_anchor_date() -> None:
    source = (SOURCE / "config.py").read_text(encoding="utf-8")
    assert "date(2026, 1, 1)" not in source
    assert "2026, 1, 1" not in source


@P2_GUARDIAN_05
def test_dst_gap_clock_override_raises_value_error() -> None:
    with pytest.raises(ValueError, match="session zone"):
        resolve_session_schedule(
            default_schedule_config(),
            "PHYSICAL_STANDARD",
            date(2026, 3, 8),
            clock_overrides={"rth_close": "02:30"},
        )


@P2_GUARDIAN_03
def test_qqq_leg_is_still_rejected_when_spy_translates_to_spx() -> None:
    as_of = at(DAY, "12:00")
    held = position((leg(symbol="QQQ", strike="500", expiry_day=DAY),))
    result = evaluate_position(
        request(
            as_of,
            held=held,
            idea=thesis(reference="SPX", invalidation="5000", warning="50", stop=None),
            quote=underlying(
                as_of,
                "510",
                symbol="SPY",
                translated="SPX",
                translated_price="5100",
                verified=True,
            ),
        )
    )
    assert result.primary_state == "CONFIRMATION_REQUIRED"
    assert "leg-underlying-symbol-mismatch" in result.limitations
    assert result.suggestions == ()


@P2_GUARDIAN_05
def test_session_after_coverage_end_fails_closed() -> None:
    config = default_schedule_config()
    schedule = resolve_session_schedule(
        config,
        "PHYSICAL_STANDARD",
        date(2028, 1, 3),
    )
    assert schedule.calendar_coverage_missing is True
    as_of = at("2028-01-03", "12:00")
    result = evaluate_position(
        request(
            as_of,
            schedule=schedule,
            config=config,
            quote=underlying(as_of, "110"),
        )
    )
    assert result.primary_state == "CONFIRMATION_REQUIRED"
    assert "calendar-coverage-missing" in result.limitations


@P2_GUARDIAN_05
def test_ambiguous_clock_override_raises_value_error() -> None:
    with pytest.raises(ValueError, match="ambiguous local time") as raised:
        resolve_session_schedule(
            default_schedule_config(),
            "PHYSICAL_STANDARD",
            date(2026, 11, 1),
            clock_overrides={"rth_close": "01:30"},
        )
    assert "not a valid local time" not in str(raised.value)


@P2_GUARDIAN_06
def test_loaded_revisions_classify_a_select_miss(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Coverage starts tell a pre-coverage date from a miss.

    ``calendar_coverage_starts`` lists loaded windows. A registry that does
    not expose that accessor fails closed. The private calendar store is
    not read.
    """
    _raise_from_select(monkeypatch, DefinitionNotEffective("patched"))
    config = default_schedule_config()
    before = resolve_session_schedule(
        config,
        "PHYSICAL_STANDARD",
        date(2023, 5, 31),
    )
    assert before.calendar_coverage_missing is False
    assert before.is_half_day is False

    class RegistryWithoutRevisions:
        def select_calendar(self, series_id: str, as_of_utc_ns: int) -> object:
            raise DefinitionNotEffective("patched")

    monkeypatch.setattr(
        "ceres_guardian.config.load_registry",
        lambda root=None: RegistryWithoutRevisions(),
    )
    unseen = resolve_session_schedule(
        config,
        "PHYSICAL_STANDARD",
        date(2025, 12, 24),
    )
    assert unseen.calendar_coverage_missing is True
    assert "_calendars" not in (SOURCE / "config.py").read_text(encoding="utf-8")
    starts = load_registry().calendar_coverage_starts("cboe-us-options")
    assert starts
    assert date(2023, 5, 31) < min(starts)
    assert date(2023, 6, 1) >= min(starts)


def _schedule_clocks(source: InjectedSessionSchedule) -> dict[str, object]:
    return {
        "rth_close_ts": source.rth_close_ts,
        "broker_closeout_start_ts": source.broker_closeout_start_ts,
        "dne_deadline_ts": source.dne_deadline_ts,
        "underlying_reference_close_ts": source.underlying_reference_close_ts,
        "expiration_day_trading_close_ts": source.expiration_day_trading_close_ts,
        "expiration_afternoon_start_ts": source.expiration_afternoon_start_ts,
        "prior_day_rth_close_ts": source.prior_day_rth_close_ts,
        "prior_day_curb_hard_cutoff_ts": source.prior_day_curb_hard_cutoff_ts,
        "half_day_dne_unverified": source.half_day_dne_unverified,
    }


@P2_GUARDIAN_05
def test_injected_schedule_cross_checks_half_day() -> None:
    with pytest.raises(ValidationError, match="clocks do not match"):
        InjectedSessionSchedule(
            session_date="2026-12-15",
            is_half_day=True,
        )
    half = schedule_for("PHYSICAL_STANDARD", "2026-11-27", is_half_day=True)
    aligned = InjectedSessionSchedule(
        session_date="2026-11-27",
        is_half_day=False,
        **_schedule_clocks(half),
    )
    assert aligned.is_half_day is True
    assert aligned.half_day_flag_mismatch is True
    assert aligned.half_day_dne_unverified is True
    assert aligned.rth_close_ts == half.rth_close_ts
    agreed = InjectedSessionSchedule(
        session_date="2026-11-27",
        is_half_day=True,
    )
    assert agreed.is_half_day is True
    assert agreed.half_day_flag_mismatch is False
    regular = schedule_for("PHYSICAL_STANDARD", "2026-12-15")
    with pytest.raises(ValidationError, match="clocks do not match"):
        InjectedSessionSchedule(
            session_date="2026-11-27",
            is_half_day=False,
            **_schedule_clocks(regular),
        )
    copied = half.model_copy(update={"is_half_day": False})
    assert copied.is_half_day is True
    assert copied.half_day_flag_mismatch is True
    assert copied.rth_close_ts == half.rth_close_ts
    assert copied.half_day_dne_unverified is True
    with pytest.raises(ValidationError, match="clocks do not match"):
        half.model_copy(
            update={
                "is_half_day": False,
                "rth_close_ts": regular.rth_close_ts,
            }
        )
    before = InjectedSessionSchedule(
        session_date="2023-05-31",
        is_half_day=False,
    )
    assert before.is_half_day is False
    assert before.half_day_flag_mismatch is False
    assert before.calendar_coverage_missing is False
    with pytest.raises(UnverifiedFactError, match="cboe-us-options.holidays"):
        InjectedSessionSchedule(
            session_date="2025-12-24",
            is_half_day=False,
        )
    after = InjectedSessionSchedule(
        session_date="2028-01-03",
        is_half_day=True,
    )
    assert after.calendar_coverage_missing is True
    assert after.is_half_day is True
    assert after.half_day_flag_mismatch is False


@P2_GUARDIAN_02
def test_stale_quote_at_age_zero_notes_that_zero_is_still_stale() -> None:
    as_of = at(DAY, "12:00")
    result = evaluate_position(
        request(as_of, quote=underlying(as_of, "110", quality="stale"))
    )
    notes = " ".join(result.detail_notes)
    assert "age 0 seconds" in notes
    assert "Age 0 seconds is still stale" in notes
    assert "exceeds the configured" not in notes
    assert "underlying-price-stale" in result.limitations
    assert result.primary_state == "CONFIRMATION_REQUIRED"
    aged = underlying(as_of, "110", quality="stale").model_copy(
        update={
            "event_time_utc": as_of - 1_000_000_000,
            "available_time_utc": as_of - 1_000_000_000,
        }
    )
    aged_notes = " ".join(evaluate_position(request(as_of, quote=aged)).detail_notes)
    assert "Age 0 seconds" not in aged_notes
    assert "stale at age 1 seconds" in aged_notes
    assert "exceeds the configured" not in aged_notes


@P2_GUARDIAN_06
def test_load_registry_definition_not_effective_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fail_load(root: object = None) -> object:
        raise DefinitionNotEffective("registry load")

    monkeypatch.setattr("ceres_guardian.config.load_registry", fail_load)
    config = default_schedule_config()
    schedule = resolve_session_schedule(
        config,
        "PHYSICAL_STANDARD",
        date(2026, 12, 15),
    )
    assert schedule.calendar_coverage_missing is True
    as_of = at("2026-12-15", "12:00")
    result = evaluate_position(
        request(as_of, schedule=schedule, config=config, quote=underlying(as_of, "110"))
    )
    assert result.primary_state == "CONFIRMATION_REQUIRED"
    assert "calendar-coverage-missing" in result.limitations
