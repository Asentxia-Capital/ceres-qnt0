"""Synthetic fixtures and helper factories for Phase 2 feature engine tests."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
from collections.abc import Sequence
from decimal import Decimal
from pathlib import Path
from typing import Literal
from zoneinfo import ZoneInfo

from ceres_contracts.contracts import (
    Bar,
    InvalidationRule,
    MarketEvent,
    MarketSnapshot,
    PriceValue,
)
from ceres_contracts.provider_governance import (
    EntitlementRegistry,
    ProviderEntitlement,
    ProviderTimestampContract,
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
from ceres_registry import load_registry
from ceres_registry.timeutil import local_to_utc_ns
from ceres_replay.engine import (
    ReplayCheckpointAuthenticator,
    ReplayEngine,
    ReplayEvaluationContext,
)
from ceres_replay.models import ReplayEventDisposition, SyntheticReplayAuthorization
from ceres_sentinel.integrations import session_signal
from ceres_sentinel.models import (
    DependencyRequirement,
    FeedDependencySignal,
    FeedObservation,
    RecoveryEvidence,
    SentinelConfiguration,
    SentinelEvaluation,
    SentinelEvaluationRequest,
    SentinelGate,
    SentinelStatus,
    SentinelThresholds,
)
from ceres_sentinel.service import compute_recovery_fingerprint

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


def make_replay_result(
    dispositions: Sequence[ReplayEventDisposition],
) -> tuple[ReplayEventDisposition, ...]:
    """Return one run as a sequence of dispositions."""
    return tuple(dispositions)


CODE_VERSION = "1" * 40
TEST_CHECKPOINT_AUTHENTICATOR = ReplayCheckpointAuthenticator(
    hashlib.sha256(b"ceres-synthetic-checkpoint-test-vector").digest()
)
BASE = local_to_utc_ns(
    dt.date(2026, 6, 16),
    "10:00",
    ZoneInfo("America/New_York"),
)


def checkpoint_test_engine() -> ReplayEngine:
    return ReplayEngine(
        code_version=CODE_VERSION,
        registry=load_registry(),
        checkpoint_authenticator=TEST_CHECKPOINT_AUTHENTICATOR,
    )


def entitlement_registry(**updates: object) -> EntitlementRegistry:
    payload: dict[str, object] = {
        "schema_version": "1.0.0",
        "entitlement_policy": "entitlement:synthetic-options",
        "source": "synthetic-provider",
        "tier": "synthetic-fixture-only",
        "data_classification": "normalized",
        "delivery_mode": "offline",
        "delay_seconds": 0,
        "storage_right": "allowed",
        "display_right": "allowed",
        "retention_right": "allowed",
        "redistribution_right": "denied",
        "provider_payload_right": "denied",
        "retention_days": 30,
        "rate_limits": ("fixture-only",),
        "live_history_schema_consistent": "yes",
        "verification_status": "owner-confirmed",
        "evidence_refs": ("owner-synthetic:replay",),
        "reviewed_at_utc": 0,
        "expires_at_utc": 9_223_372_036_854_775_807,
    }
    payload.update(updates)
    entitlement = ProviderEntitlement.model_validate(payload)
    return EntitlementRegistry(schema_version="1.0.0", records=(entitlement,))


def timestamp_contract() -> ProviderTimestampContract:
    payload = json.loads(
        (
            Path(__file__).parent / "fixtures" / "provider_timestamp_contract.json"
        ).read_text(encoding="utf-8")
    )
    payload["record_type"] = "option-quote"
    return ProviderTimestampContract.model_validate(payload)


def synthetic_authorization() -> SyntheticReplayAuthorization:
    return SyntheticReplayAuthorization(
        schema_version="1.0.0",
        authorization_id="authorization:synthetic-replay",
        synthetic_only=True,
        source="synthetic-provider",
        record_type="option-quote",
        entitlement_policy="entitlement:synthetic-options",
        verification_status="owner-confirmed",
        evidence_refs=("owner-synthetic:replay",),
    )


def storage_record(
    index: int,
    *,
    sequence: int | None = None,
    revision: int = 0,
    event_time_utc: int | None = None,
    available_time_utc: int | None = None,
    record_id: str | None = None,
    quality: str = "green",
) -> StorageRecord:
    sequence_number = index if sequence is None else sequence
    event_time = BASE + index * 10 if event_time_utc is None else event_time_utc
    available_time = (
        event_time + 3 if available_time_utc is None else available_time_utc
    )
    event_id = record_id or f"event:{index}-{revision}"
    event = MarketEvent(
        schema_version="1.0.0",
        event_id=event_id,
        correlation_id=f"correlation-{index}-{revision}",
        event_type="quote",
        source="synthetic-provider",
        source_symbol="SPXW-SYNTHETIC",
        canonical_symbol="SPXW",
        event_time_utc=event_time,
        provider_time_utc=event_time + 1,
        received_time_utc=event_time + 2,
        available_time_utc=available_time,
        sequence_number=sequence_number,
        quality_state=quality,
        entitlement_policy="entitlement:synthetic-options",
        raw_payload_ref=None,
    )
    return StorageRecord(
        schema_version="1.0.0",
        storage_layer="silver",
        data_classification="normalized",
        source=event.source,
        record_type="option-quote",
        record_id=event.event_id,
        correlation_id=event.correlation_id,
        source_symbol=event.source_symbol,
        canonical_symbol=event.canonical_symbol,
        sequence_number=event.sequence_number,
        revision=revision,
        event_time_utc=event.event_time_utc,
        provider_time_utc=event.provider_time_utc,
        received_time_utc=event.received_time_utc,
        available_time_utc=event.available_time_utc,
        entitlement_policy=event.entitlement_policy,
        payload_json=event.model_dump_json(),
    )


def thresholds() -> SentinelThresholds:
    return SentinelThresholds(
        schema_version="1.0.0",
        heartbeat_timeout_ns=1_000,
        quote_staleness_ns=1_000,
        clock_drift_limit_ns=100,
        feed_delay_limit_ns=100,
        event_time_gap_limit_ns=100,
        sequence_gap_limit=10,
        cross_source_disagreement_limit="0.10",
        queue_depth_limit=100,
        minimum_disk_free_bytes=0,
    )


def recovery_evidence(
    dependency_id: str,
    evaluation_time_utc: int,
    observed_watermark: int,
    fingerprint: str,
) -> RecoveryEvidence:
    return RecoveryEvidence(
        schema_version="1.0.0",
        dependency_id=dependency_id,
        reconnect_time_utc=evaluation_time_utc - 1,
        reconnect_evidence_refs=("fixture:reconnect",),
        baseline_kind="verified-backfill",
        baseline_verified=True,
        baseline_evidence_refs=("fixture:backfill",),
        reconciliation_complete=True,
        reconciliation_evidence_refs=("fixture:reconciliation",),
        reconciliation_fingerprint=compute_recovery_fingerprint(
            dependency_id,
            "reconciliation",
            observed_watermark,
            fingerprint,
        ),
        observed_watermark=observed_watermark,
        expected_watermark=observed_watermark,
        watermark_evidence_refs=("fixture:watermark",),
        watermark_fingerprint=compute_recovery_fingerprint(
            dependency_id,
            "watermark",
            observed_watermark,
            fingerprint,
        ),
    )


def sentinel_factory(
    context: ReplayEvaluationContext,
) -> SentinelEvaluationRequest:
    event = context.event
    if event.quality_state == "unknown":
        return unknown_factory(context)
    available = event.available_time_utc
    observation = FeedObservation(
        schema_version="1.0.0",
        event_id=event.event_id,
        correlation_id=event.correlation_id,
        source_symbol=event.source_symbol,
        mapped_canonical_symbol=event.canonical_symbol,
        event_time_utc=event.event_time_utc,
        provider_time_utc=event.provider_time_utc,
        received_time_utc=event.received_time_utc,
        available_time_utc=event.available_time_utc,
        sequence_number=event.sequence_number,
        source_watermark=event.sequence_number,
        revision=context.storage_record.revision,
        correction="correction" in context.classifications,
        supersedes_event_id=None,
        bid="11.00" if event.quality_state == "red" else "10.00",
        ask="10.00" if event.quality_state == "red" else "10.10",
        bid_size="2",
        ask_size="3",
        evidence_refs=("fixture:quote",),
    )
    observations = [observation]
    if {"sequence-gap", "time-gap"} & set(context.classifications):
        previous_sequence = event.sequence_number - (
            2 if "sequence-gap" in context.classifications else 1
        )
        previous_event_delta = (
            thresholds().event_time_gap_limit_ns + 1
            if "time-gap" in context.classifications
            else 4
        )
        previous = observation.model_copy(
            update={
                "event_id": f"event:prior-{event.sequence_number}",
                "event_time_utc": event.event_time_utc - previous_event_delta,
                "provider_time_utc": event.provider_time_utc - previous_event_delta,
                "received_time_utc": event.received_time_utc - previous_event_delta,
                "available_time_utc": (event.available_time_utc - previous_event_delta),
                "sequence_number": previous_sequence,
                "source_watermark": previous_sequence,
            }
        )
        observations.insert(0, previous.model_validate(previous.model_dump()))
    feed = FeedDependencySignal(
        schema_version="1.0.0",
        dependency_id="dependency:feed",
        source=event.source,
        canonical_symbol=event.canonical_symbol,
        source_time_utc=available - 1,
        evaluation_time_utc=available,
        connection_state="connected",
        last_heartbeat_time_utc=available - 1,
        source_watermark=event.sequence_number,
        observations=tuple(observations),
        reference_quotes=(),
        symbol_map_failure=None,
        evidence_refs=("fixture:feed",),
    )
    feed_requirement = DependencyRequirement(
        schema_version="1.0.0",
        dependency_id="dependency:feed",
        kind="provider-feed",
        source=event.source,
        canonical_symbol=event.canonical_symbol,
        expected_source_symbols=(event.source_symbol,),
        expected_watermark_source="provider",
        expected_watermark=event.sequence_number,
        evidence_refs=("fixture:feed-requirement",),
    )
    required = [feed_requirement]
    previous_ids = {
        health.dependency_id for health in context.previous_dependency_health
    }
    recovery = []
    if feed.dependency_id not in previous_ids:
        recovery.append(
            recovery_evidence(
                feed.dependency_id,
                available,
                event.sequence_number,
                hashlib.sha256(feed.model_dump_json().encode("utf-8")).hexdigest(),
            )
        )
    sessions = ()
    if context.registry is not None:
        session = session_signal(
            dependency_id="dependency:session",
            source="registry",
            canonical_symbol=event.canonical_symbol,
            registry=context.registry,
            evaluation_time_utc=available,
        )
        session_requirement = DependencyRequirement(
            schema_version="1.0.0",
            dependency_id="dependency:session",
            kind="session",
            source="registry",
            canonical_symbol=event.canonical_symbol,
            allowed_open_sessions=("rth", "gth", "curb"),
            evidence_refs=("fixture:session-requirement",),
        )
        required.append(session_requirement)
        sessions = (session,)
        if session.source_watermark is None:
            raise AssertionError("registry session watermark is missing")
        if session.dependency_id not in previous_ids:
            recovery.append(
                recovery_evidence(
                    session.dependency_id,
                    available,
                    session.source_watermark,
                    hashlib.sha256(
                        session.model_dump_json().encode("utf-8")
                    ).hexdigest(),
                )
            )
    return SentinelEvaluationRequest(
        schema_version="1.0.0",
        evaluation_id=f"evaluation:{context.order_index}",
        correlation_id=event.correlation_id,
        code_version=context.code_version,
        evaluation_time_utc=available,
        configuration=SentinelConfiguration(
            schema_version="1.0.0",
            configuration_id="configuration:replay",
            required_dependencies=tuple(required),
            thresholds=thresholds(),
            amber_certainty_multiplier="0.5",
        ),
        feed_signals=(feed,),
        session_signals=sessions,
        previous_health=(),
        recovery_evidence=tuple(recovery),
    )


def unknown_factory(context: ReplayEvaluationContext) -> SentinelEvaluationRequest:
    requirement = DependencyRequirement(
        schema_version="1.0.0",
        dependency_id="dependency:missing-feed",
        kind="provider-feed",
        source=context.event.source,
        canonical_symbol=context.event.canonical_symbol,
        expected_source_symbols=(context.event.source_symbol,),
        evidence_refs=("fixture:missing-feed",),
    )
    return SentinelEvaluationRequest(
        schema_version="1.0.0",
        evaluation_id=f"evaluation:{context.order_index}",
        correlation_id=context.event.correlation_id,
        code_version=context.code_version,
        evaluation_time_utc=context.event.available_time_utc,
        configuration=SentinelConfiguration(
            schema_version="1.0.0",
            configuration_id="configuration:unknown",
            required_dependencies=(requirement,),
            thresholds=thresholds(),
            amber_certainty_multiplier="0.5",
        ),
    )


def run_records(
    records: tuple[StorageRecord, ...],
    *,
    engine: ReplayEngine | None = None,
    factory=sentinel_factory,
    as_of_utc: int | None = None,
    seed: int = 0,
    checkpoint=None,
    stop_after: int | None = None,
):
    return (engine or checkpoint_test_engine()).run(
        records,
        replay_id="replay:synthetic",
        source="synthetic-provider",
        record_type="option-quote",
        as_of_utc=as_of_utc or BASE + 1000,
        entitlement=entitlement_registry(),
        timestamp_contract=timestamp_contract(),
        sentinel_request_factory=factory,
        authorization=synthetic_authorization(),
        event_time_gap_limit_ns=thresholds().event_time_gap_limit_ns,
        seed=seed,
        checkpoint=checkpoint,
        stop_after=stop_after,
    )


def stream_record(
    index: int,
    *,
    source: str = "synthetic-provider",
    record_type: str = "option-quote",
    event_type: str = "quote",
    symbol: str = "SPXW",
    sequence: int | None = None,
    revision: int = 0,
    event_time_utc: int | None = None,
    available_time_utc: int | None = None,
    record_id: str | None = None,
) -> StorageRecord:
    sequence_number = index if sequence is None else sequence
    event_time = BASE + index * 100 if event_time_utc is None else event_time_utc
    available_time = (
        event_time + 3 if available_time_utc is None else available_time_utc
    )
    event = MarketEvent(
        schema_version="1.0.0",
        event_id=record_id or f"event:{index}-{revision}",
        correlation_id=f"correlation-{index}-{revision}",
        event_type=event_type,
        source=source,
        source_symbol=symbol + "-SYNTHETIC",
        canonical_symbol=symbol,
        event_time_utc=event_time,
        provider_time_utc=event_time + 1,
        received_time_utc=event_time + 2,
        available_time_utc=available_time,
        sequence_number=sequence_number,
        quality_state="green",
        entitlement_policy="entitlement:synthetic-options",
        raw_payload_ref=None,
    )
    return StorageRecord(
        schema_version="1.0.0",
        storage_layer="silver",
        data_classification="normalized",
        source=source,
        record_type=record_type,
        record_id=event.event_id,
        correlation_id=event.correlation_id,
        source_symbol=event.source_symbol,
        canonical_symbol=symbol,
        sequence_number=sequence_number,
        revision=revision,
        event_time_utc=event.event_time_utc,
        provider_time_utc=event.provider_time_utc,
        received_time_utc=event.received_time_utc,
        available_time_utc=event.available_time_utc,
        entitlement_policy=event.entitlement_policy,
        payload_json=event.model_dump_json(),
    )


def run_stream(
    records: tuple[StorageRecord, ...],
    *,
    source: str = "synthetic-provider",
    record_type: str = "option-quote",
    as_of_utc: int | None = None,
    factory=sentinel_factory,
):
    contract = timestamp_contract().model_copy(
        update={"source": source, "record_type": record_type}
    )
    authorization = synthetic_authorization().model_copy(
        update={"source": source, "record_type": record_type}
    )
    return checkpoint_test_engine().run(
        records,
        replay_id="replay:synthetic-" + source + "-" + record_type,
        source=source,
        record_type=record_type,
        as_of_utc=as_of_utc or BASE + 100_000,
        entitlement=entitlement_registry(source=source),
        timestamp_contract=contract,
        sentinel_request_factory=factory,
        authorization=authorization,
        event_time_gap_limit_ns=thresholds().event_time_gap_limit_ns,
    )
