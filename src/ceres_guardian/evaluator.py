"""Causal, read-only Position Guardian evaluator.

``as_of_ts`` is injected. This module does not read the wall clock, place an
order, modify a stop, or claim an exit. Structural and calendar alerts still
fire when option quotes are missing, crossed, or stale. Unsupported premium,
Greek, and P&L numbers are omitted. Schedule decisions use the injected
session timestamps and ``GuardianScheduleConfig`` only.
"""

from __future__ import annotations

from decimal import Decimal

from ceres_contracts.contracts import EXACT_DECIMAL_PATTERN
from ceres_registry.timeutil import utc_ns_to_local

from .config import exchange_zone
from .models import (
    PHYSICAL_PROFILES,
    PIN_RISK_FLAG,
    GuardianEvaluation,
    GuardianEvaluationRequest,
    InjectedSessionSchedule,
    OptionLegQuote,
    PositionLeg,
    ReadOnlySuggestion,
    ReportedGreekQuality,
    SettlementProfile,
    StructureObservation,
    SuggestionKind,
    UnderlyingQuote,
)

_MIDPOINT_DIVISOR = 2
_FLAG_BROKER = "BROKER_CLOSEOUT_WINDOW_APPROACHING"
_FLAG_AM = "AM_SETTLEMENT_RTH_AND_CURB_CUTOFF"
_FLAG_DIVIDEND = "EARLY_ASSIGNMENT_DIVIDEND_RISK"
_FLAG_STOP = "OPTION_DECAY_OR_DECLARED_STOP_BREACHED"
_FLAG_TIME = "TIME_STOP_EXPIRED"
_HALF_DAY_DNE = "DNE is not guaranteed on half-days."
_NS_PER_SECOND = 1_000_000_000


def _wire_decimal(value: Decimal) -> Decimal | None:
    rendered = str(value)
    if EXACT_DECIMAL_PATTERN.fullmatch(rendered) is None:
        return None
    return value


def _quote_unusable(
    quality: str,
    bid: Decimal | None,
    ask: Decimal | None,
    event_time_utc: int,
    available_time_utc: int,
    as_of_ts: int,
    staleness_limit_ns: int,
) -> bool:
    if quality in {"missing", "stale", "crossed"}:
        return True
    if event_time_utc > available_time_utc:
        return True
    if event_time_utc > as_of_ts or available_time_utc > as_of_ts:
        return True
    if as_of_ts - event_time_utc > staleness_limit_ns:
        return True
    if as_of_ts - available_time_utc > staleness_limit_ns:
        return True
    if bid is None or ask is None or bid < 0 or ask < 0 or bid > ask:
        return True
    return False


def _underlying_unusable(
    quote: UnderlyingQuote | None,
    as_of_ts: int,
    staleness_limit_ns: int,
) -> bool:
    if quote is None:
        return True
    return _quote_unusable(
        quote.quality,
        quote.bid,
        quote.ask,
        quote.event_time_utc,
        quote.available_time_utc,
        as_of_ts,
        staleness_limit_ns,
    )


def _option_unusable(
    quote: OptionLegQuote | None,
    as_of_ts: int,
    staleness_limit_ns: int,
) -> bool:
    if quote is None:
        return True
    return _quote_unusable(
        quote.quality,
        quote.bid,
        quote.ask,
        quote.event_time_utc,
        quote.available_time_utc,
        as_of_ts,
        staleness_limit_ns,
    )


def _mid(bid: Decimal, ask: Decimal) -> Decimal:
    return (bid + ask) / _MIDPOINT_DIVISOR


def _aligned_price(
    quote: UnderlyingQuote | None,
    symbol: str,
    as_of_ts: int,
) -> tuple[Decimal | None, str | None]:
    """Return a same-symbol or explicitly translated causal price.

    The price may be stale; callers decide whether their check accepts a
    last-known observation. Raw prices are never used across symbols.
    """
    if quote is None:
        return None, "underlying-quote-missing"
    if quote.symbol != symbol:
        if (
            not quote.basis_translation_verified
            or quote.translated_reference_symbol != symbol
        ):
            return None, "underlying-symbol-mismatch"
        if quote.translated_price is None:
            return None, "translated-price-missing"
    if (
        quote.quality == "crossed"
        or quote.event_time_utc > quote.available_time_utc
        or quote.event_time_utc > as_of_ts
        or quote.available_time_utc > as_of_ts
    ):
        return None, "underlying-price-unusable"
    if quote.symbol == symbol:
        if (
            quote.bid is None
            or quote.ask is None
            or quote.bid < 0
            or quote.ask < 0
            or quote.bid > quote.ask
        ):
            return None, "underlying-price-unusable"
        return _mid(quote.bid, quote.ask), None
    return quote.translated_price, None


def _leg_underlying_verified(
    quote: UnderlyingQuote | None,
    leg: PositionLeg,
    thesis_symbol: str,
) -> bool:
    """Whether a verified translation joins this leg to the thesis symbol.

    A quote in the leg's own symbol is accepted when that translation
    targets the thesis symbol. A quote translated onto the leg symbol is
    accepted the same way. An unverified translation is not.
    """
    if quote is None or not quote.basis_translation_verified:
        return False
    if quote.translated_price is None or quote.translated_reference_symbol is None:
        return False
    translated = quote.translated_reference_symbol
    own_symbol = quote.symbol == leg.underlying_symbol and translated == thesis_symbol
    translated_onto_leg = translated == leg.underlying_symbol
    return own_symbol or translated_onto_leg


def _leg_strike_price(
    quote: UnderlyingQuote | None,
    leg: PositionLeg,
    as_of_ts: int,
    staleness_limit_ns: int,
) -> tuple[Decimal | None, str | None]:
    price, reason = _aligned_price(quote, leg.underlying_symbol, as_of_ts)
    if reason == "underlying-symbol-mismatch":
        return None, "leg-underlying-symbol-mismatch"
    if reason == "translated-price-missing":
        return None, "leg-translated-price-missing"
    if reason is not None or _underlying_unusable(quote, as_of_ts, staleness_limit_ns):
        return None, "leg-underlying-quote-unusable"
    return price, None


def _session_has_expiring_leg(
    schedule: InjectedSessionSchedule,
    legs: tuple[PositionLeg, ...],
) -> bool:
    if not schedule.is_expiration_session:
        return False
    zone = exchange_zone()
    return any(
        leg.expiry_time_utc is not None
        and utc_ns_to_local(leg.expiry_time_utc, zone).date().isoformat()
        == schedule.session_date
        for leg in legs
    )


def _structure(
    direction: str,
    price: Decimal,
    invalidation: Decimal,
    warning_distance: Decimal | None,
) -> StructureObservation:
    if direction == "bullish":
        gap = price - invalidation
        if gap <= 0:
            return "INVALIDATION"
        if warning_distance is not None and gap <= warning_distance:
            return "STRUCTURAL_WARNING"
        return "NORMAL_PULLBACK"
    gap = invalidation - price
    if gap <= 0:
        return "INVALIDATION"
    if warning_distance is not None and gap <= warning_distance:
        return "STRUCTURAL_WARNING"
    return "NORMAL_PULLBACK"


def _stop_breached(direction: str, price: Decimal, stop: Decimal) -> bool:
    if direction == "bullish":
        return price <= stop
    return price >= stop


def _confirmation_reasons(request: GuardianEvaluationRequest) -> list[str]:
    position = request.position
    reasons: list[str] = []
    status = position.exposure_reconciliation_status
    if status == "unconfirmed":
        reasons.append("exposure-unconfirmed")
    elif status == "fill_mismatch":
        reasons.append("fill-mismatch")
    elif status == "uncertain_exposure":
        reasons.append("uncertain-exposure")
    if not position.leg_count_confirmed or any(
        not leg.confirmed for leg in position.legs
    ):
        reasons.append("leg-count-unconfirmed")
    if position.same_underlying_multi_strategy_flag == "unconfirmed":
        reasons.append("same-underlying-multi-strategy-unconfirmed")
    if not position.manually_confirmed and status != "reconciled":
        reasons.append("position-not-confirmed")
    return reasons


def _sentinel(request: GuardianEvaluationRequest) -> tuple[str, bool, bool, Decimal]:
    gate = request.sentinel_gate
    if gate.status in {"RED", "UNKNOWN"}:
        return "RED", False, True, Decimal(0)
    permitted = gate.analysis_permitted and gate.status == "GREEN"
    if gate.status == "AMBER":
        permitted = gate.analysis_permitted
    suppressed = gate.new_advice_suppressed or not permitted
    return gate.status, permitted, suppressed, Decimal(gate.certainty_multiplier)


def _window(as_of: int, start: int | None, end: int | None) -> bool:
    if start is None or end is None or end < start:
        return False
    return start <= as_of <= end


def _broker_closeout(
    profile: SettlementProfile,
    applies: bool,
    expiration_session: bool,
    as_of: int,
    closeout_start: int | None,
    rth_close: int | None,
    lead_ns: int,
) -> bool:
    if profile not in PHYSICAL_PROFILES or not applies or not expiration_session:
        return False
    if closeout_start is None:
        return False
    end = (
        rth_close
        if rth_close is not None and rth_close >= closeout_start
        else closeout_start
    )
    return _window(as_of, closeout_start - lead_ns, end)


def _am_cutoff(
    profile: SettlementProfile,
    as_of: int,
    prior_rth: int | None,
    curb: int | None,
    lead_ns: int,
) -> bool:
    if profile != "CASH_INDEX_AM":
        return False
    if prior_rth is None and curb is None:
        return False
    if prior_rth is not None and curb is not None and curb < prior_rth:
        return False
    start_anchor = prior_rth if prior_rth is not None else curb
    end_anchor = curb if curb is not None else prior_rth
    if start_anchor is None or end_anchor is None:
        return False
    return _window(as_of, start_anchor - lead_ns, end_anchor)


def _suggestion(
    request: GuardianEvaluationRequest,
    kind: SuggestionKind,
    detail: str,
    evidence: tuple[str, ...],
) -> ReadOnlySuggestion:
    expires = request.as_of_ts + request.config.review_prompt_ttl_ns
    return ReadOnlySuggestion(
        prompt_id=f"guardian-prompt:{kind}",
        kind=kind,
        expires_at_utc=expires,
        evidence_refs=evidence or (request.position.position_id,),
        invalidation_reference_symbol=request.thesis.invalidation_reference_symbol,
        detail=detail,
    )


def evaluate_position(request: GuardianEvaluationRequest) -> GuardianEvaluation:
    """Evaluate one position at the injected causal as-of time."""
    config = request.config
    thesis = request.thesis
    schedule = request.schedule
    as_of = request.as_of_ts
    rule = config.rule_for(request.settlement.profile)
    staleness = config.quote_staleness_limit_ns
    limitations: list[str] = []
    notes: list[str] = []
    flags: list[str] = []
    evidence = list(request.position.evidence_refs)
    evidence.extend(thesis.evidence_refs)
    evidence.extend(schedule.evidence_refs)
    evidence.extend(request.sentinel_gate.evidence_refs)
    evidence.extend(config.citations)

    quotes = {quote.leg_id: quote for quote in request.option_quotes}
    underlying = request.underlying_quote
    if underlying is not None:
        evidence.extend(underlying.evidence_refs)
    for quote in request.option_quotes:
        evidence.extend(quote.evidence_refs)

    confirmation = _confirmation_reasons(request)
    limitations.extend(confirmation)
    for leg in request.position.legs:
        if leg.underlying_symbol != thesis.invalidation_reference_symbol:
            translated_for_leg = _leg_underlying_verified(
                underlying,
                leg,
                thesis.invalidation_reference_symbol,
            )
            if not translated_for_leg:
                confirmation.append("leg-underlying-symbol-mismatch")
                limitations.append("leg-underlying-symbol-mismatch")
                notes.append(
                    f"{leg.leg_id} underlying {leg.underlying_symbol} does not "
                    "match the thesis reference; verified translated price "
                    "is not available."
                )
    if schedule.half_day_clock_warnings:
        confirmation.append("half-day-clock-undefined")
        limitations.append("half-day-clock-undefined")
        for warning in schedule.half_day_clock_warnings:
            notes.append(
                f"{warning}; regular profile clock is retained, and half-day "
                "cutoff resolution is unconfirmed."
            )
    if schedule.half_day_dne_unverified:
        limitations.append("half-day-dne-unverified")
        notes.append(
            "The configured half-day DNE clock is UNVERIFIED; no DNE "
            "guarantee is claimed."
        )
    if schedule.calendar_coverage_missing:
        confirmation.append("calendar-coverage-missing")
        limitations.append("calendar-coverage-missing")
        notes.append(
            "The trading calendar does not cover the requested session or "
            "settlement date."
        )
    if schedule.half_day_flag_mismatch:
        confirmation.append("half-day-flag-mismatch")
        limitations.append("half-day-flag-mismatch")
        notes.append(
            "The caller half-day flag disagreed with the repository calendar; "
            "the calendar's value was used."
        )
    reference_mismatch = False
    underlying_bad = _underlying_unusable(underlying, as_of, staleness)
    structure_price, alignment_error = _aligned_price(
        underlying,
        thesis.invalidation_reference_symbol,
        as_of,
    )
    if alignment_error == "underlying-symbol-mismatch":
        reference_mismatch = True
        limitations.append("reference-symbol-mismatch")
    elif alignment_error == "translated-price-missing":
        reference_mismatch = True
        limitations.append("translated-price-missing")
    if reference_mismatch:
        structure_price = None

    underlying_price_stale = underlying is None
    underlying_age_seconds: int | None = None
    if underlying is not None:
        underlying_age_seconds = max(
            0,
            (as_of - underlying.available_time_utc) // _NS_PER_SECOND,
        )
        underlying_price_stale = (
            underlying_bad or underlying_age_seconds > config.max_underlying_age_seconds
        )
    if underlying_price_stale:
        unconfirmed_stale_price = structure_price
        if underlying is None:
            limitations.append("underlying-price-stale")
            confirmation.append("underlying-price-stale")
            notes.append(
                "underlying quote missing; structural and stop conclusions "
                "are unconfirmed."
            )
        else:
            limitations.append("underlying-price-stale")
            confirmation.append("underlying-price-stale")
            if underlying.quality == "missing":
                notes.append(
                    "underlying quote missing; structural and stop conclusions "
                    "are unconfirmed."
                )
            elif underlying.quality == "crossed":
                notes.append(
                    "underlying quote crossed; structural and stop conclusions "
                    "are unconfirmed."
                )
            elif underlying.quality == "stale" and underlying_age_seconds == 0:
                notes.append(
                    "Underlying quote quality is stale at age 0 seconds. "
                    "Age 0 seconds is still stale when quality is stale; "
                    "structural and stop conclusions are unconfirmed."
                )
            elif (
                underlying.quality == "stale"
                and underlying_age_seconds <= config.max_underlying_age_seconds
            ):
                notes.append(
                    "Underlying quote quality is stale at age "
                    f"{underlying_age_seconds} seconds; structural and stop "
                    "conclusions are unconfirmed."
                )
            else:
                notes.append(
                    "Underlying quote age "
                    f"{underlying_age_seconds} seconds exceeds the configured "
                    "maximum; structural and stop conclusions are unconfirmed."
                )
        if unconfirmed_stale_price is not None:
            unconfirmed_structure = _structure(
                thesis.direction,
                unconfirmed_stale_price,
                thesis.structural_invalidation_price,
                thesis.structural_warning_distance,
            )
            notes.append(
                f"Unconfirmed stale-price structure reading: {unconfirmed_structure}."
            )
            if thesis.owner_declared_stop is not None and _stop_breached(
                thesis.direction,
                unconfirmed_stale_price,
                thesis.owner_declared_stop,
            ):
                notes.append(
                    "Unconfirmed stale-price reading: owner-declared stop level "
                    "appears breached."
                )
        structure_price = None

    effective, analysis_permitted, advice_suppressed, certainty = _sentinel(request)
    if request.sentinel_gate.status == "UNKNOWN":
        limitations.append("sentinel-unknown-treated-as-red")
    elif request.sentinel_gate.status == "RED":
        limitations.append("sentinel-red-analysis-suppressed")
    elif request.sentinel_gate.status == "AMBER":
        limitations.append("sentinel-amber")

    structure: StructureObservation | None = None
    if reference_mismatch:
        notes.append(
            "The underlying price is not aligned to the invalidation symbol, "
            "so prices were not compared."
        )
    elif underlying_price_stale:
        notes.append(
            "The underlying price is stale or missing. No confirmed "
            "structure or stop conclusion is emitted."
        )
    elif structure_price is None:
        limitations.append("underlying-quote-unusable")
        notes.append(
            "No causal underlying price is available. Structure and the "
            "owner-declared stop have no reliable current-price conclusion."
        )
    else:
        structure = _structure(
            thesis.direction,
            structure_price,
            thesis.structural_invalidation_price,
            thesis.structural_warning_distance,
        )
        if underlying_bad:
            limitations.append("underlying-quote-stale")
            notes.append(
                "Structure and owner-declared stop use a last-known underlying "
                "price marked stale; they are not current-price confirmations."
            )

    option_bad = any(
        _option_unusable(quotes.get(leg.leg_id), as_of, staleness)
        for leg in request.position.legs
    )
    quantity_uncertain = any(
        reason in confirmation
        for reason in (
            "exposure-unconfirmed",
            "fill-mismatch",
            "uncertain-exposure",
            "leg-count-unconfirmed",
        )
    )
    entry = request.position.net_entry
    # signed_quantity is a per-package ratio. package_quantity scales the
    # package once. A leg multiplier that differs from the entry multiplier
    # would mis-price a mini or adjusted contract, so that case fails closed.
    multiplier_mismatch = any(
        leg.multiplier != entry.multiplier for leg in request.position.legs
    )
    if multiplier_mismatch:
        confirmation.append("leg-multiplier-mismatch")
        limitations.append("leg-multiplier-mismatch")
    numerics_blocked = (
        not analysis_permitted
        or option_bad
        or quantity_uncertain
        or reference_mismatch
        or multiplier_mismatch
    )
    premium: Decimal | None = None
    pnl: Decimal | None = None
    if not numerics_blocked:
        liquidation = Decimal(0)
        net_mid = Decimal(0)
        for leg in request.position.legs:
            quote = quotes[leg.leg_id]
            if quote.bid is None or quote.ask is None:
                raise ValueError("usable option quote is missing a side")
            mark = quote.bid if leg.signed_quantity > 0 else quote.ask
            liquidation += Decimal(leg.signed_quantity) * mark
            net_mid += Decimal(leg.signed_quantity) * _mid(quote.bid, quote.ask)
        entry_cashflow = entry.premium if entry.kind == "credit" else -entry.premium
        pnl_per_share = entry_cashflow + liquidation
        cash = pnl_per_share * entry.multiplier * Decimal(entry.package_quantity)
        premium = _wire_decimal(net_mid)
        pnl = _wire_decimal(cash)
        if premium is None or pnl is None:
            numerics_blocked = True
            premium = None
            pnl = None
            limitations.append("premium-not-wire-safe")
    if numerics_blocked:
        limitations.append("option-premium-suppressed")
        limitations.append("pnl-suppressed")

    greek_quality: ReportedGreekQuality
    if option_bad or not analysis_permitted:
        greek_quality = "suppressed"
    elif any(quotes[leg.leg_id].greek_quality != "ok" for leg in request.position.legs):
        greek_quality = "missing"
    else:
        greek_quality = "ok"
    if greek_quality != "ok":
        limitations.append("greek-quality-suppressed")

    expires_in_session = _session_has_expiring_leg(
        schedule,
        request.position.legs,
    )
    if _broker_closeout(
        request.settlement.profile,
        rule.broker_auto_closeout_applies,
        expires_in_session,
        as_of,
        schedule.broker_closeout_start_ts,
        schedule.rth_close_ts,
        config.warning_lead_ns,
    ):
        flags.append(_FLAG_BROKER)
        notes.append(
            "Broker best-effort at-risk closeout window is approaching or open "
            "for a leg expiring in this session. This is not an exit and no "
            "stop was changed."
        )
    elif request.settlement.profile not in PHYSICAL_PROFILES:
        limitations.append("broker-closeout-not-applicable")

    if request.settlement.profile == "CASH_INDEX_AM":
        am_date_valid = (
            not schedule.calendar_coverage_missing
            and schedule.am_settlement_date is not None
            and schedule.session_date < schedule.am_settlement_date
        )
        if not am_date_valid:
            confirmation.append("am-settlement-session-unconfirmed")
            limitations.append("am-settlement-date-invalid")
        if (
            schedule.prior_day_rth_close_ts is None
            and schedule.prior_day_curb_hard_cutoff_ts is None
        ):
            limitations.append("am-cutoff-timestamps-missing")
        elif am_date_valid and _am_cutoff(
            request.settlement.profile,
            as_of,
            schedule.prior_day_rth_close_ts,
            schedule.prior_day_curb_hard_cutoff_ts,
            config.warning_lead_ns,
        ):
            flags.append(_FLAG_AM)
            notes.append(
                "Prior-session RTH close or final curb cutoff is approaching "
                "or open for AM settlement. No exit is claimed."
            )

    pin_window_open = (
        request.settlement.profile in PHYSICAL_PROFILES
        and expires_in_session
        and schedule.expiration_afternoon_start_ts is not None
        and schedule.rth_close_ts is not None
        and _window(
            as_of,
            schedule.expiration_afternoon_start_ts,
            schedule.rth_close_ts,
        )
    )
    pin_risk = False
    if pin_window_open:
        legs_expiring_in_session = [
            leg
            for leg in request.position.legs
            if leg.expiry_time_utc is not None
            and utc_ns_to_local(leg.expiry_time_utc, exchange_zone()).date().isoformat()
            == schedule.session_date
        ]
        for leg in legs_expiring_in_session:
            if leg.strike is None:
                continue
            leg_price, reason = _leg_strike_price(
                underlying,
                leg,
                as_of,
                staleness,
            )
            if reason in {
                "leg-underlying-symbol-mismatch",
                "leg-translated-price-missing",
            }:
                confirmation.append(reason)
                limitations.append(reason)
                notes.append(
                    f"Strike comparison for {leg.leg_id} requires an aligned "
                    f"{leg.underlying_symbol} price and was skipped."
                )
                continue
            if reason is not None:
                limitations.append(reason)
                continue
            if (
                leg_price is not None
                and abs(leg_price - leg.strike) <= config.pin_distance
            ):
                pin_risk = True
    if pin_risk:
        flags.append(PIN_RISK_FLAG)
        pin_note = (
            "Expiration-afternoon pin or after-hours assignment risk. "
            "This does not claim an assignment occurred."
        )
        if schedule.is_half_day and not rule.dne_guaranteed_on_half_day:
            pin_note = f"{pin_note} {_HALF_DAY_DNE}"
        notes.append(pin_note)

    if schedule.is_half_day and not rule.dne_guaranteed_on_half_day:
        limitations.append("dne-not-guaranteed-on-half-day")
        if _HALF_DAY_DNE not in " ".join(notes):
            notes.append(_HALF_DAY_DNE)

    dividend = request.settlement.upcoming_ex_dividend
    if (
        dividend is not None
        and dividend.warning_start_ts <= as_of < dividend.market_close_ts
    ):
        compared = False
        alignment_blocked = False
        for leg in request.position.legs:
            if not (
                leg.signed_quantity < 0
                and leg.option_right == "call"
                and leg.option_style == "american"
                and leg.strike is not None
            ):
                continue
            leg_price, price_reason = _leg_strike_price(
                underlying,
                leg,
                as_of,
                staleness,
            )
            if price_reason in {
                "leg-underlying-symbol-mismatch",
                "leg-translated-price-missing",
            }:
                alignment_blocked = True
                confirmation.append(price_reason)
                limitations.append(price_reason)
                notes.append(
                    f"Dividend comparison for {leg.leg_id} requires an aligned "
                    f"{leg.underlying_symbol} price and was skipped."
                )
                continue
            quote = quotes.get(leg.leg_id)
            if (
                price_reason is not None
                or _option_unusable(quote, as_of, staleness)
                or quote is None
                or quote.bid is None
                or quote.ask is None
            ):
                limitations.append("dividend-extrinsic-suppressed")
                continue
            if leg_price is None:
                limitations.append("dividend-extrinsic-suppressed")
                continue
            if leg_price <= leg.strike:
                compared = True
                continue
            intrinsic = leg_price - leg.strike
            extrinsic = _mid(quote.bid, quote.ask) - intrinsic
            if extrinsic < 0:
                extrinsic = Decimal(0)
            compared = True
            if extrinsic < dividend.cash_dividend_per_share:
                flags.append(_FLAG_DIVIDEND)
                notes.append(
                    "Short ITM American call extrinsic is below the upcoming "
                    "cash dividend before the injected pre-ex-date close. "
                    "No assignment is claimed."
                )
                break
        if (
            not compared
            and not alignment_blocked
            and "dividend-extrinsic-suppressed" not in limitations
        ):
            limitations.append("dividend-extrinsic-not-applicable")

    if structure_price is not None and thesis.owner_declared_stop is not None:
        if _stop_breached(
            thesis.direction,
            structure_price,
            thesis.owner_declared_stop,
        ):
            flags.append(_FLAG_STOP)
            notes.append(
                "Owner-declared stop level has been reached. The broker "
                "working-stop status was not used and no stop was changed."
            )
    if (
        pnl is not None
        and thesis.option_decay_limit is not None
        and pnl <= -thesis.option_decay_limit
        and _FLAG_STOP not in flags
    ):
        flags.append(_FLAG_STOP)
        notes.append(
            "Observed liquidation P&L breached the owner decay limit. "
            "This is not a profit projection and no stop was changed."
        )
    if (
        pnl is not None
        and thesis.owner_risk_budget is not None
        and pnl <= -thesis.owner_risk_budget
        and _FLAG_STOP not in flags
    ):
        flags.append(_FLAG_STOP)
        notes.append(
            "Observed liquidation P&L breached the owner risk budget. "
            "The budget was not changed."
        )

    if thesis.thesis_time_stop_ts is not None and as_of >= thesis.thesis_time_stop_ts:
        flags.append(_FLAG_TIME)
        notes.append(
            "Injected thesis time stop is at or before as-of. No exit is claimed."
        )
    elif thesis.expiry_time_risk_ts is not None and as_of >= thesis.expiry_time_risk_ts:
        flags.append(_FLAG_TIME)
        notes.append(
            "Injected expiry time-risk threshold has been reached. No exit is claimed."
        )

    if position_multi := request.position.same_underlying_multi_strategy_flag:
        if position_multi == "confirmed_multi":
            notes.append(
                "Same-underlying multi-strategy pairing is confirmed. Broker "
                "re-pairing can still change how groups are displayed."
            )

    if confirmation or reference_mismatch:
        primary = "CONFIRMATION_REQUIRED"
    elif structure == "INVALIDATION":
        primary = "INVALIDATION"
    elif structure == "STRUCTURAL_WARNING":
        primary = "STRUCTURAL_WARNING"
    elif structure == "NORMAL_PULLBACK" and option_bad:
        primary = "STALE_QUOTES_ONLY"
    elif structure == "NORMAL_PULLBACK":
        primary = "NORMAL_PULLBACK"
    else:
        primary = "STALE_QUOTES_ONLY"

    suggestions: list[ReadOnlySuggestion] = []
    blocked = bool(confirmation or reference_mismatch or advice_suppressed)
    if not blocked:
        unique_evidence = tuple(dict.fromkeys(evidence))
        if structure == "INVALIDATION":
            suggestions.append(
                _suggestion(
                    request,
                    "reassess_thesis",
                    "Structure is invalidated. Reassessment is read-only and "
                    "requires Final Verifier review.",
                    unique_evidence,
                )
            )
        elif structure == "STRUCTURAL_WARNING":
            suggestions.append(
                _suggestion(
                    request,
                    "tighter_protection_review",
                    "Structure is inside the warning distance. Any tighter "
                    "protection is a review prompt, not a stop change.",
                    unique_evidence,
                )
            )
        if _FLAG_TIME in flags:
            suggestions.append(
                _suggestion(
                    request,
                    "time_stop_review",
                    "Time stop or expiry threshold is due for owner review.",
                    unique_evidence,
                )
            )
        if _FLAG_STOP in flags and structure != "STRUCTURAL_WARNING":
            suggestions.append(
                _suggestion(
                    request,
                    "tighter_protection_review",
                    "Owner-declared stop, decay limit, or risk budget is "
                    "breached. Review only; no stop was changed.",
                    unique_evidence,
                )
            )
        if PIN_RISK_FLAG in flags:
            suggestions.append(
                _suggestion(
                    request,
                    "pin_risk_review",
                    "Pin or after-hours assignment risk requires review.",
                    unique_evidence,
                )
            )
        if _FLAG_DIVIDEND in flags:
            suggestions.append(
                _suggestion(
                    request,
                    "assignment_risk_review",
                    "Early assignment dividend risk requires Final Verifier review.",
                    unique_evidence,
                )
            )
        if _FLAG_BROKER in flags:
            suggestions.append(
                _suggestion(
                    request,
                    "closeout_window_review",
                    "Broker closeout window is a warning, not an instruction.",
                    unique_evidence,
                )
            )
        if _FLAG_AM in flags:
            suggestions.append(
                _suggestion(
                    request,
                    "settlement_cutoff_review",
                    "AM settlement cutoff is a warning, not an instruction.",
                    unique_evidence,
                )
            )

    # Keys are namespaced: underlying:<symbol> and leg:<leg_id>.
    watermarks: dict[str, int] = {}
    if underlying is not None and underlying.source_watermark is not None:
        watermarks[f"underlying:{underlying.symbol}"] = underlying.source_watermark
    for quote in request.option_quotes:
        if quote.source_watermark is not None:
            watermarks[f"leg:{quote.leg_id}"] = quote.source_watermark

    return GuardianEvaluation(
        evaluation_id=request.evaluation_id,
        correlation_id=request.correlation_id,
        as_of_ts=as_of,
        code_version=request.code_version,
        owner_config_version=request.owner_config_version,
        config_id=config.config_id,
        settlement_profile=request.settlement.profile,
        primary_state=primary,
        secondary_flags=tuple(dict.fromkeys(flags)),
        suggestions=tuple(suggestions),
        structure_observation=structure,
        premium_suppressed=numerics_blocked,
        pnl_suppressed=numerics_blocked,
        option_premium=premium,
        unrealized_pnl=pnl,
        greek_quality=greek_quality,
        sentinel_status=request.sentinel_gate.status,
        sentinel_effective_status=effective,  # type: ignore[arg-type]
        certainty_multiplier=certainty,
        analysis_permitted=analysis_permitted,
        defined_risk=request.position.defined_risk,
        owner_declared_stop=thesis.owner_declared_stop,
        broker_working_stop_status=thesis.broker_working_stop_status,
        dne_guaranteed_on_half_day=rule.dne_guaranteed_on_half_day,
        limitations=tuple(dict.fromkeys(limitations)),
        detail_notes=tuple(dict.fromkeys(notes)),
        evidence_refs=tuple(dict.fromkeys(evidence)),
        source_watermarks=watermarks,
    )
