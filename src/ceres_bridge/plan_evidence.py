"""Build live SPXW plan inputs exclusively from trusted replay admission."""

import hashlib
from collections.abc import Callable
from dataclasses import dataclass
from decimal import Decimal, DecimalException, localcontext
from typing import Literal

from ceres_contracts.contracts import Bar
from ceres_contracts.storage_contracts import StorageRecord
from ceres_features.bindings import FeatureBindings
from ceres_features.config import StreamCapability
from ceres_features.models import (
    AdmittedObservation,
    FeatureIntegrityError,
    IndexLevelObservation,
    OptionQuoteObservation,
    RateObservation,
)
from ceres_features.price_structure import (
    PriceInputs,
    PriceStructureConfig,
    SegmentedBars,
    segment_bars,
    swings_and_breakouts,
    true_ranges,
    wilder_atr,
)
from ceres_features.watermark import (
    require_committed_provenance,
    resolve_committed_body,
)
from ceres_quant import exact_from_float, years_between_utc_ns
from ceres_ranking.plans import SpxwIntradayInputs, resolve_spxw_zero_dte
from ceres_registry import Registry
from ceres_registry.errors import RegistryError
from ceres_registry.timeutil import source_clock_status
from ceres_replay.models import canonical_payload_bytes

from .governance import SourceInput
from .models import LadderQuote, LadderRequest, SentinelName, SpxStateFrame
from .snapshot import compose_spx_state

_SECOND = 1_000_000_000
_BAR_NS = 300 * _SECOND
_ATR_PERIOD = 14
_MAX_RATE_AGE_NS = 7 * 86400 * _SECOND
RATE_CONVENTION = "annual-continuous-act-365f"
# Completed five-minute context: 15-minute opening range, causal 2/2 pivots,
# ATR(14), 0.1 ATR close buffer and the existing three-bar reclaim rule.
DESK_STRUCTURE_CONFIG = PriceStructureConfig(
    atr_period=14,
    atr_fast_period=7,
    atr_slow_period=21,
    orb_bars=3,
    bar_duration_ns=_BAR_NS,
    buffer_atr_mult=Decimal("0.1"),
)


@dataclass(frozen=True)
class PlanEvidence:
    """An atomic snapshot from the trusted in-process admission publisher."""

    right: Literal["call", "put"]
    call: AdmittedObservation
    put: AdmittedObservation
    spot: AdmittedObservation
    rate: AdmittedObservation
    bars: tuple[AdmittedObservation, ...]
    records: tuple[StorageRecord, ...]

    def observations(self) -> tuple[AdmittedObservation, ...]:
        return (self.call, self.put, self.spot, self.rate, *self.bars)

    def sources(self) -> tuple[SourceInput, ...]:
        return tuple(
            dict.fromkeys(
                SourceInput(
                    item.stream.source,
                    item.stream.canonical_symbol,
                    item.entitlement_policy,
                    "historical" if isinstance(item.body, RateObservation) else "live",
                )
                for item in self.observations()
            )
        )


class PlanEvidenceRefusal(ValueError):
    """A safe public refusal code for a plan that cannot be derived."""


def _require_record_binding(evidence: PlanEvidence) -> None:
    observations = require_committed_provenance(evidence.observations())
    for item, record in zip(observations, evidence.records, strict=True):
        if (
            record.source != item.stream.source
            or record.canonical_symbol != item.stream.canonical_symbol
            or record.record_type != item.stream.record_type
            or record.record_id != item.record_id
            or record.revision != item.revision
            or record.sequence_number != item.sequence_number
            or record.event_time_utc != item.event_time_utc
            or record.available_time_utc != item.available_time_utc
            or record.entitlement_policy != item.entitlement_policy
            or record.correlation_id != item.correlation_id
        ):
            raise FeatureIntegrityError("plan observation does not match record")
        resolved = resolve_committed_body(record, item.body)
        if resolved is None or resolved.provenance != "committed-storage":
            raise FeatureIntegrityError("plan record has no committed body")


def build_verified_plan_inputs(
    evidence: PlanEvidence,
    registry: Registry,
    now: int,
    *,
    clock: Callable[[], int] | None = None,
) -> SpxwIntradayInputs:
    observations = evidence.observations()
    if any(item.available_time_utc > now for item in observations):
        raise PlanEvidenceRefusal("evidence-not-yet-available")
    try:
        _require_record_binding(evidence)
    except ValueError as error:
        raise PlanEvidenceRefusal("provenance-unverified") from error
    if any(
        not item.analysis_permitted
        or item.sentinel_status != "GREEN"
        or item.ingest_gap
        for item in observations
    ):
        raise PlanEvidenceRefusal("evidence-not-admissible")

    found = resolve_spxw_zero_dte(registry, now)
    if isinstance(found, str):
        raise PlanEvidenceRefusal(found)
    day, expiry = found

    call, put, spot, rate = (
        evidence.call.body,
        evidence.put.body,
        evidence.spot.body,
        evidence.rate.body,
    )
    quotes = (call, put)
    if not (
        isinstance(call, OptionQuoteObservation)
        and isinstance(put, OptionQuoteObservation)
        and isinstance(spot, IndexLevelObservation)
        and isinstance(rate, RateObservation)
    ):
        raise PlanEvidenceRefusal("evidence-type-mismatch")
    if (
        evidence.right not in {"call", "put"}
        or call.option_right != "call"
        or put.option_right != "put"
        or call.strike != put.strike
        or any(quote.expiration_date != day.isoformat() for quote in quotes)
        or any(quote.canonical_symbol != "SPXW" for quote in quotes)
        or evidence.call.stream.source != evidence.put.stream.source
        or spot.canonical_symbol != "SPX"
        or rate.canonical_symbol != "USD"
        or rate.convention != RATE_CONVENTION
        or rate.value < 0
        or now - evidence.rate.event_time_utc > _MAX_RATE_AGE_NS
        or any(quote.bid <= 0 or quote.ask < quote.bid for quote in quotes)
    ):
        raise PlanEvidenceRefusal("evidence-contract-mismatch")
    ticks = (evidence.call, evidence.put, evidence.spot)
    for item in ticks:
        clock_status = source_clock_status(item.event_time_utc, clock=clock)
        if clock_status != "ok":
            raise PlanEvidenceRefusal(clock_status)
    tick_times = tuple(item.event_time_utc for item in ticks)
    if max(tick_times) - min(tick_times) > _SECOND:
        raise PlanEvidenceRefusal("evidence-clock-mismatch")

    try:
        bounds = registry.rth_bounds_utc("SPX", day, now)
    except RegistryError as error:
        raise PlanEvidenceRefusal("calendar-unavailable") from error
    if bounds is None:
        raise PlanEvidenceRefusal("calendar-unavailable")
    start, end = bounds
    bars: list[Bar] = []
    if len(evidence.bars) != (now - start) // _BAR_NS or now >= end:
        raise PlanEvidenceRefusal("levels-unavailable")
    for index, item in enumerate(evidence.bars):
        bar = item.body
        expected_start = start + index * _BAR_NS
        if (
            not isinstance(bar, Bar)
            or item.stream.canonical_symbol != "SPX"
            or item.stream != evidence.bars[0].stream
            or bar.start_time_utc != expected_start
            or bar.end_time_utc != expected_start + _BAR_NS
        ):
            raise PlanEvidenceRefusal("levels-unavailable")
        bars.append(bar)
    atr = wilder_atr(true_ranges(bars), _ATR_PERIOD)
    if not atr:
        raise PlanEvidenceRefusal("levels-unavailable")

    # Put-call parity at matching strikes and expiry. Use the same ACT/365F
    # fraction used by the existing Black-76 builder.
    try:
        with localcontext() as context:
            context.prec = 28
            years = exact_from_float(years_between_utc_ns(now, expiry))
            growth = (rate.value * years).exp()
            call_minus_put = (call.bid + call.ask - put.bid - put.ask) / Decimal(2)
            forward = call.strike + growth * call_minus_put
    except DecimalException as error:
        raise PlanEvidenceRefusal("evidence-contract-mismatch") from error
    selected = call if evidence.right == "call" else put
    return SpxwIntradayInputs(
        sentinel="GREEN",
        feed="fresh",
        as_of_utc=now,
        source_time_utc=min(tick_times),
        correlation_id=(
            evidence.call if evidence.right == "call" else evidence.put
        ).correlation_id,
        right=evidence.right,
        strike=selected.strike,
        spot=spot.level,
        forward=forward,
        rate=rate.value,
        bid=selected.bid,
        ask=selected.ask,
        session_low=min(bar.low.value for bar in bars),
        session_high=max(bar.high.value for bar in bars),
        atr=atr[-1],
    )


def evidence_records_sha256(evidence: PlanEvidence) -> str:
    """Return canonical SHA-256 over the committed StorageRecord tuple."""
    payload = [record.model_dump(mode="json") for record in evidence.records]
    return hashlib.sha256(canonical_payload_bytes(payload)).hexdigest()


def _live_sources(
    observations: tuple[AdmittedObservation, ...],
) -> tuple[SourceInput, ...]:
    return tuple(
        dict.fromkeys(
            SourceInput(
                item.stream.source,
                item.stream.canonical_symbol,
                item.entitlement_policy,
                "live",
            )
            for item in observations
        )
    )


def segment_desk_bars(
    observations: tuple[AdmittedObservation, ...], registry: Registry, as_of_utc: int
) -> SegmentedBars:
    """Segment only the visible admitted prefix during this cash session."""
    if not observations:
        raise PlanEvidenceRefusal("levels-unavailable")
    segmented = segment_bars(
        PriceInputs(
            as_of_utc=as_of_utc,
            observations=observations,
            capability=StreamCapability(
                stream=observations[0].stream, max_age_ns=_BAR_NS
            ),
            config=DESK_STRUCTURE_CONFIG,
        ),
        FeatureBindings(registry),
    )
    if segmented.blocked_status is not None or not segmented.bars:
        raise PlanEvidenceRefusal("levels-unavailable")
    latest = segmented.bars[-1]
    if (
        latest.session_date != segmented.current_date
        or as_of_utc >= latest.session_end_utc
    ):
        raise PlanEvidenceRefusal("levels-unavailable")
    return segmented


def desk_session_references(segmented: SegmentedBars) -> SegmentedBars:
    # A completed ORB is a fixed session reference, valid through that RTH
    # session only. This does not extend the five-minute breakout budget or
    # the independently verified spot/option quote freshness requirements.
    opening = segmented.bars[: DESK_STRUCTURE_CONFIG.orb_bars]
    orb_age = segmented.bars[-1].session_end_utc - max(
        item.observation.event_time_utc for item in opening
    )
    return segmented.model_copy(
        update={
            "capability": segmented.capability.model_copy(
                update={"max_age_ns": max(1, orb_age)}
            )
        }
    )


def _desk_structure(
    observations: tuple[AdmittedObservation, ...], registry: Registry, as_of_utc: int
) -> tuple[SegmentedBars, int | None]:
    segmented = segment_desk_bars(observations, registry, as_of_utc)
    breakout = next(
        feature
        for feature in swings_and_breakouts(segmented).features
        if feature.name == "price.breakout_state"
    )
    code = int(breakout.value) if breakout.value is not None else None
    return desk_session_references(segmented), code


def derive_spx_state_from_evidence(
    evidence: PlanEvidence,
    verified: SpxwIntradayInputs,
    *,
    registry: Registry,
    as_of_utc: int,
    sentinel: SentinelName = "GREEN",
) -> tuple[SpxStateFrame, tuple[SourceInput, ...]]:
    """Derive ``SpxStateFrame`` exclusively from committed spot and bars."""
    bars = tuple(item.body for item in evidence.bars)
    if not all(isinstance(bar, Bar) for bar in bars):
        raise PlanEvidenceRefusal("evidence-type-mismatch")
    typed_bars = tuple(bar for bar in bars if isinstance(bar, Bar))
    session_levels, code = _desk_structure(evidence.bars, registry, as_of_utc)
    frame = compose_spx_state(
        bars=typed_bars,
        as_of_utc=as_of_utc,
        source_time_utc=verified.source_time_utc,
        correlation_id=verified.correlation_id,
        sentinel=sentinel,
        spx_price=verified.spot,
        price_origin="live-alerting-only",
        segmented=session_levels,
        breakout_code=code,
    )
    frame_sources = _live_sources((evidence.spot, *evidence.bars))
    return frame, frame_sources


def derive_spxw_ladder_from_evidence(
    evidence: PlanEvidence,
    verified: SpxwIntradayInputs,
    *,
    as_of_utc: int,
    sentinel: SentinelName = "GREEN",
) -> tuple[LadderRequest, tuple[SourceInput, ...]]:
    """Derive ``LadderRequest`` exclusively from the verified call/put pair."""
    call_body = evidence.call.body
    put_body = evidence.put.body
    if not isinstance(call_body, OptionQuoteObservation) or not isinstance(
        put_body, OptionQuoteObservation
    ):
        raise PlanEvidenceRefusal("evidence-type-mismatch")
    quotes = (
        LadderQuote(
            right="call",
            strike=call_body.strike,
            bid=call_body.bid,
            ask=call_body.ask,
            source_time_utc=evidence.call.event_time_utc,
        ),
        LadderQuote(
            right="put",
            strike=put_body.strike,
            bid=put_body.bid,
            ask=put_body.ask,
            source_time_utc=evidence.put.event_time_utc,
        ),
    )
    request = LadderRequest(
        sentinel=sentinel,
        feed="fresh",
        as_of_utc=as_of_utc,
        source_time_utc=verified.source_time_utc,
        correlation_id=verified.correlation_id,
        forward=verified.forward,
        rate=verified.rate,
        quotes=quotes,
    )
    return request, evidence.sources()
