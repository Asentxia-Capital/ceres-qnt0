"""Synthetic fixtures and helper factories for Phase 2 feature engine tests."""

from __future__ import annotations

import hashlib
from collections.abc import Sequence
from decimal import Decimal
from typing import Literal

from ceres_contracts.contracts import (
    Bar,
    InvalidationRule,
    MarketEvent,
    MarketSnapshot,
    PriceValue,
)
from ceres_contracts.storage_contracts import StorageRecord
from ceres_features.config import FeatureEngineConfig, StreamCapability
from ceres_features.models import (
    IndexLevelObservation,
    OpenInterestObservation,
    OptionQuoteObservation,
    QuoteObservation,
    RateObservation,
    StreamKey,
    StreamRecordType,
)
from ceres_replay.engine import ReplayCheckpointAuthenticator
from ceres_replay.models import ReplayEventDisposition
from ceres_sentinel.models import (
    SentinelEvaluation,
    SentinelGate,
    SentinelStatus,
)

BASE_NS: int = 1_700_000_000_000_000_000
TEST_AUTHENTICATOR_SECRET = hashlib.sha256(
    b"ceres-p2-features-test-authenticator"
).digest()


def make_authenticator(
    secret: bytes = TEST_AUTHENTICATOR_SECRET,
) -> ReplayCheckpointAuthenticator:
    return ReplayCheckpointAuthenticator(secret)


def make_stream_key(
    source: str = "synthetic-provider",
    canonical_symbol: str = "SPX",
    record_type: StreamRecordType = "quote",
) -> StreamKey:
    return StreamKey(
        schema_version="1.0.0",
        source=source,
        canonical_symbol=canonical_symbol,
        record_type=record_type,
    )


def make_market_event(
    event_id: str = "event:1",
    correlation_id: str = "corr:1",
    event_type: Literal[
        "quote",
        "trade",
        "flow",
        "news",
        "filing",
        "macro",
        "position",
        "fill",
        "bar",
        "instrument-definition",
    ] = "quote",
    source: str = "synthetic-provider",
    canonical_symbol: str = "SPX",
    source_symbol: str = "SPX-RAW",
    event_time_utc: int = BASE_NS,
    available_time_utc: int = BASE_NS + 10,
    sequence_number: int = 1,
    entitlement_policy: str = "entitlement:public",
) -> MarketEvent:
    return MarketEvent(
        schema_version="1.0.0",
        event_id=event_id,
        correlation_id=correlation_id,
        event_type=event_type,
        source=source,
        source_symbol=source_symbol,
        canonical_symbol=canonical_symbol,
        event_time_utc=event_time_utc,
        provider_time_utc=event_time_utc + 1,
        received_time_utc=event_time_utc + 2,
        available_time_utc=available_time_utc,
        sequence_number=sequence_number,
        quality_state="green",
        entitlement_policy=entitlement_policy,
    )


def make_storage_record(
    event: MarketEvent | None = None,
    *,
    source: str = "synthetic-provider",
    record_type: str = "quote",
    record_id: str = "event:1",
    revision: int = 0,
    canonical_symbol: str = "SPX",
    source_symbol: str = "SPX-RAW",
    event_time_utc: int = BASE_NS,
    available_time_utc: int = BASE_NS + 10,
    sequence_number: int = 1,
    correlation_id: str = "corr:1",
    entitlement_policy: str = "entitlement:public",
    event_type: Literal[
        "quote",
        "trade",
        "flow",
        "news",
        "filing",
        "macro",
        "position",
        "fill",
        "bar",
        "instrument-definition",
    ] = "quote",
) -> StorageRecord:
    if event is None:
        eff_event_type = event_type
        if event_type == "quote" and record_type in ("bar", "trade"):
            eff_event_type = record_type
        elif event_type == "quote" and record_type == "rate":
            eff_event_type = "macro"
        event = make_market_event(
            event_id=record_id,
            correlation_id=correlation_id,
            event_type=eff_event_type,
            source=source,
            canonical_symbol=canonical_symbol,
            source_symbol=source_symbol,
            event_time_utc=event_time_utc,
            available_time_utc=available_time_utc,
            sequence_number=sequence_number,
            entitlement_policy=entitlement_policy,
        )
    return StorageRecord(
        schema_version="1.0.0",
        storage_layer="silver",
        data_classification="normalized",
        source=event.source,
        record_type=record_type,
        record_id=event.event_id,
        correlation_id=event.correlation_id,
        source_symbol=event.source_symbol,
        canonical_symbol=event.canonical_symbol,
        sequence_number=event.sequence_number,
        revision=revision,
        event_time_utc=event.event_time_utc,
        provider_time_utc=event.provider_time_utc,
        received_time_utc=event.received_time_utc,
        available_time_utc=available_time_utc,
        entitlement_policy=event.entitlement_policy,
        payload_json=event.model_dump_json(),
    )


def make_snapshot(
    snapshot_id: str = "snapshot:1",
    correlation_id: str = "corr:1",
    canonical_symbol: str = "SPX",
    as_of_utc: int = BASE_NS,
) -> MarketSnapshot:
    invalidation = InvalidationRule(
        schema_version="1.0.0",
        reason="test default rule",
        expires_at_utc=as_of_utc + 60_000_000_000,
    )
    return MarketSnapshot(
        schema_version="1.0.0",
        snapshot_id=snapshot_id,
        correlation_id=correlation_id,
        canonical_symbol=canonical_symbol,
        source_watermarks={"synthetic-provider": as_of_utc},
        creation_time_utc=as_of_utc,
        valid_from_utc=as_of_utc,
        valid_until_utc=as_of_utc + 1_000,
        expiration_time_utc=as_of_utc + 2_000,
        feature_versions=("feature:1",),
        model_versions=(),
        uncertainty=Decimal("0.1"),
        invalidation=invalidation,
        missing_data_state="none",
        actionability="informational-only",
        quality_state="green",
        entitlement_policy="entitlement:public",
        market_event_ids=("event:1",),
    )


def make_disposition(
    storage_record: StorageRecord,
    classifications: tuple[str, ...] = ("accepted",),
    sentinel_status: SentinelStatus = "GREEN",
    arrival_index: int = 0,
    order_index: int = 0,
) -> ReplayEventDisposition:
    gate = SentinelGate(
        schema_version="1.0.0",
        status=sentinel_status,
        effective_status="GREEN" if sentinel_status == "GREEN" else "RED",
        analysis_permitted=(sentinel_status == "GREEN"),
        new_advice_suppressed=(sentinel_status != "GREEN"),
        certainty_multiplier=Decimal("1.0"),
        limitation_codes=(),
        evidence_refs=(),
    )
    snapshot = (
        make_snapshot(
            snapshot_id=f"snapshot:{storage_record.record_id.replace(':', '_')}",
            correlation_id=storage_record.correlation_id,
            canonical_symbol=storage_record.canonical_symbol or "SPX",
            as_of_utc=storage_record.available_time_utc,
        )
        if "accepted" in classifications
        else None
    )
    event = (
        MarketEvent.model_validate_json(storage_record.payload_json)
        if "accepted" in classifications
        else None
    )
    sentinel_eval = (
        SentinelEvaluation(
            schema_version="1.0.0",
            evaluation_id=f"eval:{storage_record.record_id.replace(':', '_')}",
            correlation_id=storage_record.correlation_id,
            code_version="0123456789abcdef0123456789abcdef01234567",
            evaluation_time_utc=storage_record.available_time_utc,
            dependency_health=(),
            gate=gate,
            transitions=(),
            suppression_decisions=(),
        )
        if "accepted" in classifications
        else None
    )
    return ReplayEventDisposition(
        schema_version="1.0.0",
        arrival_index=arrival_index,
        order_index=order_index,
        storage_record=storage_record,
        event=event,
        classifications=classifications,
        source_watermark=storage_record.available_time_utc,
        snapshot=snapshot,
        sentinel_evaluation=sentinel_eval,
        analysis_permitted=("accepted" in classifications),
        certainty_multiplier=Decimal("1.0"),
        reason_codes=(),
        evidence_refs=(),
    )


def make_bar_body(
    bar_id: str = "bar:1",
    instrument_id: str = "instrument:spx",
    start_time_utc: int = BASE_NS - 60_000_000_000,
    end_time_utc: int = BASE_NS,
    available_time_utc: int = BASE_NS + 10,
    source: str = "synthetic-provider",
    sequence_number: int = 1,
    close: str = "5000.00",
) -> Bar:
    px = PriceValue(
        schema_version="1.0.0",
        value=Decimal(close),
        tick_size=Decimal("0.01"),
        multiplier=Decimal("1"),
        currency="USD",
    )
    return Bar(
        schema_version="1.0.0",
        bar_id=bar_id,
        instrument_id=instrument_id,
        start_time_utc=start_time_utc,
        end_time_utc=end_time_utc,
        event_time_utc=end_time_utc,
        received_time_utc=end_time_utc + 1,
        available_time_utc=available_time_utc,
        open=px,
        high=px,
        low=px,
        close=px,
        volume=Decimal("100"),
        source=source,
        sequence_number=sequence_number,
    )


def make_quote_body(
    record_id: str = "event:1",
    revision: int = 0,
    canonical_symbol: str = "SPX",
    bid: str = "5000.00",
    ask: str = "5000.50",
    bid_size: str = "10",
    ask_size: str = "15",
) -> QuoteObservation:
    return QuoteObservation(
        schema_version="1.0.0",
        record_id=record_id,
        revision=revision,
        canonical_symbol=canonical_symbol,
        bid=Decimal(bid),
        ask=Decimal(ask),
        bid_size=Decimal(bid_size),
        ask_size=Decimal(ask_size),
    )


def make_option_quote_body(
    record_id: str = "event:1",
    revision: int = 0,
    canonical_symbol: str = "SPXW",
    option_right: Literal["call", "put"] = "call",
    strike: str = "5000.00",
    expiration_date: str = "2026-12-18",
    bid: str = "25.00",
    ask: str = "25.50",
    bid_size: str = "5",
    ask_size: str = "10",
    session_volume: str | None = "100",
) -> OptionQuoteObservation:
    return OptionQuoteObservation(
        schema_version="1.0.0",
        record_id=record_id,
        revision=revision,
        canonical_symbol=canonical_symbol,
        option_right=option_right,
        strike=Decimal(strike),
        expiration_date=expiration_date,
        bid=Decimal(bid),
        ask=Decimal(ask),
        bid_size=Decimal(bid_size),
        ask_size=Decimal(ask_size),
        session_volume=Decimal(session_volume) if session_volume is not None else None,
    )


def make_index_level_body(
    record_id: str = "event:1",
    revision: int = 0,
    canonical_symbol: str = "SPX",
    level: str = "5000.25",
) -> IndexLevelObservation:
    return IndexLevelObservation(
        schema_version="1.0.0",
        record_id=record_id,
        revision=revision,
        canonical_symbol=canonical_symbol,
        level=Decimal(level),
    )


def make_open_interest_body(
    record_id: str = "event:1",
    revision: int = 0,
    canonical_symbol: str = "SPXW",
    option_right: Literal["call", "put"] = "call",
    strike: str = "5000.00",
    expiration_date: str = "2026-12-18",
    open_interest: str = "1500",
) -> OpenInterestObservation:
    return OpenInterestObservation(
        schema_version="1.0.0",
        record_id=record_id,
        revision=revision,
        canonical_symbol=canonical_symbol,
        option_right=option_right,
        strike=Decimal(strike),
        expiration_date=expiration_date,
        open_interest=Decimal(open_interest),
    )


def make_rate_body(
    record_id: str = "event:1",
    revision: int = 0,
    canonical_symbol: str = "SOFR",
    rate_id: str = "rate:sofr",
    value: str = "0.045",
    convention: str = "ACT/360",
) -> RateObservation:
    return RateObservation(
        schema_version="1.0.0",
        record_id=record_id,
        revision=revision,
        canonical_symbol=canonical_symbol,
        rate_id=rate_id,
        value=Decimal(value),
        convention=convention,
    )


def make_config(
    capabilities: tuple[StreamCapability, ...] = (),
    max_retained_observations_per_stream: int = 10,
    reseed_after_observations: int = 5,
) -> FeatureEngineConfig:
    return FeatureEngineConfig(
        schema_version="1.0.0",
        feature_version="feature:1",
        primary_symbol="SPX",
        max_retained_observations_per_stream=max_retained_observations_per_stream,
        reseed_after_observations=reseed_after_observations,
        capabilities=capabilities,
    )


class SyntheticRun:
    """Synthetic container for replay dispositions."""

    def __init__(self, dispositions: Sequence[ReplayEventDisposition]) -> None:
        self.dispositions = tuple(dispositions)


def make_replay_result(
    dispositions: Sequence[ReplayEventDisposition],
) -> SyntheticRun:
    return SyntheticRun(dispositions)
