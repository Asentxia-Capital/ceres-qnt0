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

from .models import (
    PHYSICAL_PROFILES,
    PIN_RISK_FLAG,
    GuardianEvaluation,
    GuardianEvaluationRequest,
    OptionLegQuote,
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


def _reference_aligned(quote: UnderlyingQuote, reference_symbol: str) -> bool:
    if quote.symbol == reference_symbol:
        return True
    return bool(
        quote.basis_translation_verified
        and quote.translated_reference_symbol == reference_symbol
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
    as_of: int,
    closeout_start: int | None,
    rth_close: int | None,
    lead_ns: int,
) -> bool:
    if profile not in PHYSICAL_PROFILES or not applies:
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
    reference_mismatch = False
    underlying_bad = _underlying_unusable(underlying, as_of, staleness)
    if underlying is not None and not _reference_aligned(
        underlying, thesis.invalidation_reference_symbol
    ):
        reference_mismatch = True
        limitations.append("reference-symbol-mismatch")
        underlying_bad = True

    effective, analysis_permitted, advice_suppressed, certainty = _sentinel(request)
    if request.sentinel_gate.status == "UNKNOWN":
        limitations.append("sentinel-unknown-treated-as-red")
    elif request.sentinel_gate.status == "RED":
        limitations.append("sentinel-red-analysis-suppressed")
    elif request.sentinel_gate.status == "AMBER":
        limitations.append("sentinel-amber")

    structure: StructureObservation | None = None
    price: Decimal | None = None
    if reference_mismatch:
        notes.append(
            "Reference symbol does not match the invalidation symbol, so "
            "prices were not compared."
        )
    elif underlying_bad:
        limitations.append("underlying-quote-unusable")
    elif (
        underlying is not None
        and underlying.bid is not None
        and underlying.ask is not None
    ):
        price = _mid(underlying.bid, underlying.ask)
        structure = _structure(
            thesis.direction,
            price,
            thesis.structural_invalidation_price,
            thesis.structural_warning_distance,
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
    numerics_blocked = (
        not analysis_permitted or option_bad or quantity_uncertain or reference_mismatch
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
        entry = request.position.net_entry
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

    if _broker_closeout(
        request.settlement.profile,
        rule.broker_auto_closeout_applies,
        as_of,
        schedule.broker_closeout_start_ts,
        schedule.rth_close_ts,
        config.warning_lead_ns,
    ):
        flags.append(_FLAG_BROKER)
        notes.append(
            "Broker best-effort at-risk closeout window is approaching or open. "
            "This is not an exit and no stop was changed."
        )
    elif request.settlement.profile not in PHYSICAL_PROFILES:
        limitations.append("broker-closeout-not-applicable")

    if request.settlement.profile == "CASH_INDEX_AM":
        if (
            schedule.prior_day_rth_close_ts is None
            and schedule.prior_day_curb_hard_cutoff_ts is None
        ):
            limitations.append("am-cutoff-timestamps-missing")
        elif _am_cutoff(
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

    if (
        request.settlement.profile in PHYSICAL_PROFILES
        and schedule.is_expiration_session
        and price is not None
        and schedule.expiration_afternoon_start_ts is not None
        and schedule.rth_close_ts is not None
        and _window(
            as_of,
            schedule.expiration_afternoon_start_ts,
            schedule.rth_close_ts,
        )
        and any(
            leg.strike is not None and abs(price - leg.strike) <= config.pin_distance
            for leg in request.position.legs
        )
    ):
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
        for leg in request.position.legs:
            if not (
                leg.signed_quantity < 0
                and leg.option_right == "call"
                and leg.option_style == "american"
                and leg.strike is not None
            ):
                continue
            quote = quotes.get(leg.leg_id)
            if (
                price is None
                or _option_unusable(quote, as_of, staleness)
                or quote is None
                or quote.bid is None
                or quote.ask is None
            ):
                limitations.append("dividend-extrinsic-suppressed")
                continue
            if price <= leg.strike:
                compared = True
                continue
            intrinsic = price - leg.strike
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
        if not compared and "dividend-extrinsic-suppressed" not in limitations:
            limitations.append("dividend-extrinsic-not-applicable")

    if price is not None and thesis.owner_declared_stop is not None:
        if _stop_breached(thesis.direction, price, thesis.owner_declared_stop):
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

    watermarks: dict[str, int] = {}
    if underlying is not None and underlying.source_watermark is not None:
        watermarks[underlying.symbol] = underlying.source_watermark
    for quote in request.option_quotes:
        if quote.source_watermark is not None:
            watermarks[quote.leg_id] = quote.source_watermark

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
