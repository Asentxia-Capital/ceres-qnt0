"""Pure stream eligibility, quote sanity, and declared capability checks."""

from __future__ import annotations

from typing import Literal

from ceres_features.bindings import (
    INDEX_LEVEL_SYMBOLS,
    BindingResult,
    FeatureBindings,
    refused,
    sentinel_permits_analysis,
    valid_timestamp,
)
from ceres_features.config import StreamCapability
from ceres_features.models import (
    AdmittedObservation,
    OptionQuoteObservation,
    QuoteObservation,
    StreamKey,
)

FlowOperation = Literal["volume", "vwap", "ofi", "cvd"]


def guard_instrument(
    stream: StreamKey | None,
    operation: FlowOperation,
    bindings: FeatureBindings,
    *,
    as_of_utc: int,
) -> BindingResult[bool]:
    if not valid_timestamp(as_of_utc):
        return refused("INSUFFICIENT_DATA", "INVALID_TIMESTAMP")
    if stream is None:
        return refused("INSUFFICIENT_DATA", "STREAM_MISSING")
    if operation not in {"volume", "vwap", "ofi", "cvd"}:
        return refused("UNSUPPORTED_INSTRUMENT", "UNKNOWN_OPERATION")
    option_stream = stream.record_type in {"option-quote", "open-interest"}
    if stream.record_type == "index-level" or (
        not option_stream and stream.canonical_symbol in INDEX_LEVEL_SYMBOLS
    ):
        return refused("UNSUPPORTED_INSTRUMENT", "INDEX_HAS_NO_NATIVE_VOLUME_OR_BOOK")
    instrument = bindings.instrument(stream.canonical_symbol, as_of_utc)
    if instrument.value is None:
        return refused("INSUFFICIENT_DATA", *instrument.reason_codes)
    kind = instrument.value.document.product_type
    if kind == "index":
        return refused("UNSUPPORTED_INSTRUMENT", "INDEX_HAS_NO_NATIVE_VOLUME_OR_BOOK")
    if option_stream and kind != "option":
        return refused("UNSUPPORTED_INSTRUMENT", "RECORD_INSTRUMENT_MISMATCH")
    if operation != "volume" and kind not in {"underlying", "future"}:
        return refused("UNSUPPORTED_INSTRUMENT", "UNDERLYING_OR_FUTURE_REQUIRED")
    if kind not in {"option", "underlying", "future"}:
        return refused("UNSUPPORTED_INSTRUMENT", "INSTRUMENT_KIND_UNSUPPORTED")
    session = bindings.session_at(stream.canonical_symbol, as_of_utc)
    if session.value is None or session.value == "unknown":
        return refused("INSUFFICIENT_DATA", "REGISTRY_UNAVAILABLE")
    return BindingResult[bool](status="OK", value=True)


def guard_flow(
    stream: StreamKey | None,
    operation: FlowOperation,
    capability: StreamCapability | None,
    bindings: FeatureBindings,
    *,
    as_of_utc: int,
    quote_capability: StreamCapability | None = None,
) -> BindingResult[bool]:
    eligibility = guard_instrument(stream, operation, bindings, as_of_utc=as_of_utc)
    if eligibility.value is None:
        return eligibility
    if capability is None or capability.stream != stream:
        return refused("INSUFFICIENT_DATA", "CAPABILITY_MISSING_OR_MISMATCHED")
    if operation == "vwap" and stream.record_type != "bar":
        return refused("UNSUPPORTED_INSTRUMENT", "BAR_STREAM_REQUIRED")
    if operation == "ofi":
        if (
            stream.record_type != "quote"
            or capability.contiguous_quote_feed is not True
        ):
            return refused("INSUFFICIENT_DATA", "CONTIGUOUS_QUOTE_FEED_REQUIRED")
    if operation == "cvd":
        if stream.record_type != "trade":
            return refused("UNSUPPORTED_INSTRUMENT", "TRANSACTION_STREAM_REQUIRED")
        usable_quotes = (
            quote_capability is not None
            and quote_capability.contiguous_quote_feed is True
            and quote_capability.stream.source == stream.source
            and quote_capability.stream.canonical_symbol == stream.canonical_symbol
            and quote_capability.stream.record_type == "quote"
        )
        if capability.trade_feed_with_side is not True and not usable_quotes:
            return refused("INSUFFICIENT_DATA", "CVD_CAPABILITY_REQUIRED")
    delayed = capability.declared_delay_ns > 0 or (
        operation == "cvd"
        and capability.trade_feed_with_side is not True
        and quote_capability is not None
        and quote_capability.declared_delay_ns > 0
    )
    return BindingResult[bool](
        status="DEGRADED" if delayed else "OK",
        value=True,
        reason_codes=("DELAYED_SOURCE",) if delayed else (),
    )


def guard_quote(
    observation: AdmittedObservation | None,
    capability: StreamCapability | None,
    *,
    as_of_utc: int,
) -> BindingResult[bool]:
    if not valid_timestamp(as_of_utc):
        return refused("INSUFFICIENT_DATA", "INVALID_TIMESTAMP")
    if observation is None:
        return refused("INSUFFICIENT_DATA", "QUOTE_MISSING")
    if observation.analysis_permitted is not True or not sentinel_permits_analysis(
        observation.sentinel_status, observation.certainty_multiplier
    ):
        return refused("SENTINEL_ABSTAIN", "SENTINEL_NOT_PERMITTED")
    if capability is None or capability.stream != observation.stream:
        return refused("INSUFFICIENT_DATA", "CAPABILITY_MISSING_OR_MISMATCHED")
    if observation.available_time_utc > as_of_utc:
        return refused("INSUFFICIENT_DATA", "INPUT_NOT_YET_AVAILABLE")
    if (
        as_of_utc
        > observation.event_time_utc
        + capability.declared_delay_ns
        + capability.max_age_ns
    ):
        return refused("STALE_INPUT", "QUOTE_STALE")
    if observation.ingest_gap:
        return refused("SEQUENCE_GAP", "INGEST_GAP")
    body = observation.body
    if not isinstance(body, (QuoteObservation, OptionQuoteObservation)):
        return refused("INSUFFICIENT_DATA", "QUOTE_BODY_REQUIRED")
    expected_kind = (
        "option-quote" if isinstance(body, OptionQuoteObservation) else "quote"
    )
    if (
        observation.stream.record_type != expected_kind
        or body.canonical_symbol != observation.stream.canonical_symbol
        or body.record_id != observation.record_id
        or body.revision != observation.revision
    ):
        return refused("INSUFFICIENT_DATA", "QUOTE_IDENTITY_MISMATCH")
    if not all(
        v.is_finite() for v in (body.bid, body.ask, body.bid_size, body.ask_size)
    ):
        return refused("INSUFFICIENT_DATA", "NONFINITE_QUOTE")
    reasons = []
    if body.bid <= 0:
        reasons.append("ZERO_BID")
    if body.ask <= 0:
        reasons.append("ZERO_ASK")
    if body.bid >= body.ask:
        reasons.append("CROSSED_OR_LOCKED")
    if min(body.bid_size, body.ask_size) < 0:
        reasons.append("NEGATIVE_SIZE")
    if reasons:
        return refused("INSUFFICIENT_DATA", *reasons)
    if observation.sentinel_status == "AMBER" or capability.declared_delay_ns > 0:
        reasons = ["SENTINEL_AMBER"] if observation.sentinel_status == "AMBER" else []
        if capability.declared_delay_ns > 0:
            reasons.append("DELAYED_SOURCE")
        return BindingResult[bool](
            status="DEGRADED", value=True, reason_codes=tuple(sorted(reasons))
        )
    return BindingResult[bool](status="OK", value=True)
