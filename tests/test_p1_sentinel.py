from __future__ import annotations

import ast
import datetime as dt
import hashlib
import json
from decimal import Decimal
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import jsonschema
import pytest
from pydantic import ValidationError

from ceres_contracts import (
    EntitlementRegistry,
    ProviderEntitlement,
    RecoveryIssue,
    RecoveryReport,
)
from ceres_contracts.schema import SCHEMA_PATH
from ceres_registry import Registry, load_registry
from ceres_registry.timeutil import local_to_utc_ns
from ceres_sentinel import (
    DependencyRequirement,
    EntitlementDependencySignal,
    FeedDependencySignal,
    FeedObservation,
    RecoveryEvidence,
    ReferenceQuote,
    SentinelConfiguration,
    SentinelEvaluationRequest,
    SentinelThresholds,
    compute_recovery_fingerprint,
    entitlement_signal,
    evaluate_sentinel,
    rebind_dependency_continuity,
    session_signal,
    storage_signal,
)

P1_SENTINEL = pytest.mark.__getattr__("P1-SENTINEL")
EVALUATION_TIME = 10_000
CODE_VERSION = "0" * 40
SOURCE_ROOT = Path(__file__).resolve().parents[1] / "src"
NY = ZoneInfo("America/New_York")


def thresholds(**updates: object) -> SentinelThresholds:
    payload: dict[str, object] = {
        "schema_version": "1.0.0",
        "heartbeat_timeout_ns": 20,
        "quote_staleness_ns": 20,
        "clock_drift_limit_ns": 10,
        "feed_delay_limit_ns": 10,
        "event_time_gap_limit_ns": 10,
        "sequence_gap_limit": 1,
        "cross_source_disagreement_limit": "0.10",
        "queue_depth_limit": 100,
        "minimum_disk_free_bytes": 1_000,
    }
    payload.update(updates)
    return SentinelThresholds.model_validate(payload)


def requirement(
    kind: str = "provider-feed",
    *,
    dependency_id: str | None = None,
    source: str = "synthetic",
    evidence_refs: tuple[str, ...] = ("requirement:synthetic",),
    **updates: object,
) -> DependencyRequirement:
    payload: dict[str, object] = {
        "schema_version": "1.0.0",
        "dependency_id": dependency_id
        or {
            "provider-feed": "dependency:feed",
            "entitlement": "dependency:entitlement",
            "session": "dependency:session",
            "storage": "dependency:storage",
        }[kind],
        "kind": kind,
        "source": source,
        "evidence_refs": evidence_refs,
    }
    if kind == "provider-feed":
        payload.update(
            canonical_symbol="SYNTHETIC",
            expected_source_symbols=("SPXW-SYNTHETIC-CALL",),
            expected_watermark_source="provider",
            expected_watermark=10,
        )
    elif kind == "entitlement":
        payload.update(
            entitlement_policy="entitlement:synthetic",
            data_classification="normalized",
            required_right="display",
        )
    elif kind == "session":
        payload.update(
            canonical_symbol="SPXW",
            allowed_open_sessions=("rth", "gth", "curb"),
        )
    elif kind == "storage":
        payload.update(
            expected_watermark_source="storage",
            expected_watermark=42,
        )
    payload.update(updates)
    return DependencyRequirement.model_validate(payload)


def observation(**updates: object) -> FeedObservation:
    payload: dict[str, object] = {
        "schema_version": "1.0.0",
        "event_id": "event:one",
        "correlation_id": "correlation-sentinel",
        "source_symbol": "SPXW-SYNTHETIC-CALL",
        "mapped_canonical_symbol": "SYNTHETIC",
        "event_time_utc": EVALUATION_TIME - 6,
        "provider_time_utc": EVALUATION_TIME - 5,
        "received_time_utc": EVALUATION_TIME - 4,
        "available_time_utc": EVALUATION_TIME - 3,
        "sequence_number": 10,
        "source_watermark": 10,
        "revision": 0,
        "correction": False,
        "supersedes_event_id": None,
        "bid": "10.00",
        "ask": "10.10",
        "bid_size": "5",
        "ask_size": "6",
        "evidence_refs": ("fixture:quote-one",),
    }
    payload.update(updates)
    return FeedObservation.model_validate(payload)


def feed_signal(
    *,
    observations: tuple[FeedObservation, ...] | None = None,
    evaluation_time_utc: int = EVALUATION_TIME,
    **updates: object,
) -> FeedDependencySignal:
    payload: dict[str, object] = {
        "schema_version": "1.0.0",
        "dependency_id": "dependency:feed",
        "source": "synthetic",
        "canonical_symbol": "SYNTHETIC",
        "source_time_utc": evaluation_time_utc - 1,
        "evaluation_time_utc": evaluation_time_utc,
        "connection_state": "connected",
        "last_heartbeat_time_utc": evaluation_time_utc - 1,
        "source_watermark": 10,
        "observations": observations if observations is not None else (observation(),),
        "reference_quotes": (),
        "symbol_map_failure": None,
        "evidence_refs": ("fixture:feed",),
    }
    payload.update(updates)
    return FeedDependencySignal.model_validate(payload)


def entitlement_registry(
    *,
    evaluation_time_utc: int = EVALUATION_TIME,
    **updates: object,
) -> EntitlementRegistry:
    payload: dict[str, object] = {
        "schema_version": "1.0.0",
        "entitlement_policy": "entitlement:synthetic",
        "source": "synthetic",
        "tier": "synthetic-fixture-only",
        "data_classification": "normalized",
        "delivery_mode": "offline",
        "delay_seconds": 0,
        "storage_right": "allowed",
        "display_right": "allowed",
        "retention_right": "denied",
        "redistribution_right": "denied",
        "provider_payload_right": "denied",
        "retention_days": None,
        "rate_limits": ("fixture-only",),
        "live_history_schema_consistent": "yes",
        "verification_status": "owner-confirmed",
        "evidence_refs": ("owner-synthetic:entitlement",),
        "reviewed_at_utc": evaluation_time_utc - 100,
        "expires_at_utc": evaluation_time_utc + 1_000,
    }
    payload.update(updates)
    record = ProviderEntitlement.model_validate(payload)
    return EntitlementRegistry(schema_version="1.0.0", records=(record,))


def entitlement_dependency(
    *,
    registry: EntitlementRegistry | None = None,
    evaluation_time_utc: int = EVALUATION_TIME,
) -> EntitlementDependencySignal:
    return entitlement_signal(
        dependency_id="dependency:entitlement",
        source="synthetic",
        registry=registry
        or entitlement_registry(evaluation_time_utc=evaluation_time_utc),
        source_time_utc=evaluation_time_utc - 1,
        evaluation_time_utc=evaluation_time_utc,
        evidence_refs=("fixture:entitlement-signal",),
    )


def recovery_proof(
    dependency_id: str,
    *,
    evaluation_time_utc: int,
    watermark: int,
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
        reconciliation_fingerprint="a" * 64,
        observed_watermark=watermark,
        expected_watermark=watermark,
        watermark_evidence_refs=("fixture:watermark",),
        watermark_fingerprint="b" * 64,
    )


def storage_dependency(
    *,
    evaluation_time_utc: int = EVALUATION_TIME,
    issues: tuple[RecoveryIssue, ...] = (),
    **updates: object,
):
    recovery = RecoveryReport(
        schema_version="1.0.0",
        recovered_time_utc=evaluation_time_utc - 1,
        issues=issues,
    )
    values: dict[str, object] = {
        "dependency_id": "dependency:storage",
        "source": "local-storage",
        "recovery": recovery,
        "evaluation_time_utc": evaluation_time_utc,
        "disk_accessible": True,
        "disk_writable": True,
        "disk_free_bytes": 10_000,
        "queue_operational": True,
        "queue_depth": 0,
        "source_watermark": 42,
        "evidence_refs": ("fixture:storage",),
    }
    values.update(updates)
    return storage_signal(**values)


def evaluation_request(
    required: tuple[DependencyRequirement, ...],
    *,
    evaluation_time_utc: int = EVALUATION_TIME,
    sentinel_thresholds: SentinelThresholds | None = None,
    feeds: tuple[FeedDependencySignal, ...] = (),
    entitlements: tuple[EntitlementDependencySignal, ...] = (),
    sessions: tuple[Any, ...] = (),
    storage: tuple[Any, ...] = (),
    previous: tuple[Any, ...] = (),
    recovery: tuple[RecoveryEvidence, ...] = (),
    auto_bind_recovery: bool = True,
) -> SentinelEvaluationRequest:
    if auto_bind_recovery:
        dependencies = {
            signal.dependency_id: signal
            for group in (feeds, entitlements, sessions, storage)
            for signal in group
        }
        bound_recovery: list[RecoveryEvidence] = []
        for proof in recovery:
            dependency = dependencies.get(proof.dependency_id)
            if dependency is None:
                bound_recovery.append(proof)
                continue
            if isinstance(dependency, EntitlementDependencySignal):
                policy = next(
                    (
                        item.entitlement_policy
                        for item in required
                        if item.dependency_id == proof.dependency_id
                    ),
                    None,
                )
                matches = [
                    record
                    for record in dependency.registry.records
                    if record.source == dependency.source
                    and record.entitlement_policy == policy
                ]
                fingerprint_input = (
                    matches[0].model_dump_json()
                    if matches
                    else dependency.model_dump_json()
                )
            else:
                fingerprint_input = dependency.model_dump_json()
            dependency_fingerprint = hashlib.sha256(
                fingerprint_input.encode()
            ).hexdigest()
            bound_recovery.append(
                proof.model_copy(
                    update={
                        "reconciliation_fingerprint": (
                            compute_recovery_fingerprint(
                                proof.dependency_id,
                                "reconciliation",
                                proof.observed_watermark,
                                dependency_fingerprint,
                            )
                        ),
                        "watermark_fingerprint": compute_recovery_fingerprint(
                            proof.dependency_id,
                            "watermark",
                            proof.observed_watermark,
                            dependency_fingerprint,
                        ),
                    }
                )
            )
        recovery = tuple(bound_recovery)
    return SentinelEvaluationRequest(
        schema_version="1.0.0",
        evaluation_id=f"evaluation:{evaluation_time_utc}",
        correlation_id=f"correlation-{evaluation_time_utc}",
        code_version=CODE_VERSION,
        evaluation_time_utc=evaluation_time_utc,
        configuration=SentinelConfiguration(
            schema_version="1.0.0",
            configuration_id="configuration:synthetic",
            required_dependencies=required,
            thresholds=sentinel_thresholds or thresholds(),
            amber_certainty_multiplier="0.5",
        ),
        feed_signals=feeds,
        entitlement_signals=entitlements,
        session_signals=sessions,
        storage_signals=storage,
        previous_health=previous,
        recovery_evidence=recovery,
    )


def reason_codes(result: Any, dependency_id: str = "dependency:feed") -> set[str]:
    health = next(
        item for item in result.dependency_health if item.dependency_id == dependency_id
    )
    return {reason.reason_code for reason in health.reason_codes}


def copy_observation(base: FeedObservation, **updates: object) -> FeedObservation:
    payload = base.model_dump()
    payload.update(updates)
    return FeedObservation.model_validate(payload)


@P1_SENTINEL
def test_green_dependency_permits_analysis_and_has_healthy_transition() -> None:
    result = evaluate_sentinel(
        evaluation_request(
            (requirement(),),
            feeds=(feed_signal(),),
            recovery=(
                recovery_proof(
                    "dependency:feed",
                    evaluation_time_utc=EVALUATION_TIME,
                    watermark=10,
                ),
            ),
        )
    )

    assert result.gate.status == "GREEN"
    assert result.gate.analysis_permitted is True
    assert result.gate.new_advice_suppressed is False
    assert result.gate.certainty_multiplier == Decimal("1")
    assert reason_codes(result) == {
        "dependency-healthy",
        "recovery-proof-complete",
    }
    transition = result.transitions[0]
    assert transition.from_status == "UNKNOWN"
    assert transition.to_status == "GREEN"
    assert transition.source_watermarks == {"provider": 10}
    assert transition.evaluation_time_utc == transition.source_time_utc + 1


@P1_SENTINEL
def test_amber_exposes_limitations_and_lowers_exact_certainty() -> None:
    delayed = entitlement_registry(
        delivery_mode="delayed",
        delay_seconds=30,
    )
    result = evaluate_sentinel(
        evaluation_request(
            (requirement("entitlement"),),
            entitlements=(entitlement_dependency(registry=delayed),),
            recovery=(
                recovery_proof(
                    "dependency:entitlement",
                    evaluation_time_utc=EVALUATION_TIME,
                    watermark=EVALUATION_TIME - 100,
                ),
            ),
        )
    )

    health = result.dependency_health[0]
    assert health.status == result.gate.status == "AMBER"
    assert health.action == "LIMIT"
    assert health.suppress_new_advice is False
    assert health.certainty_multiplier == Decimal("0.5")
    assert "entitlement-delayed" in health.limitations
    assert result.gate.limitation_codes == ("entitlement-delayed",)


@P1_SENTINEL
def test_mixed_entitlement_limits_like_a_delayed_feed() -> None:
    mixed = entitlement_registry(delivery_mode="mixed", delay_seconds=0)
    result = evaluate_sentinel(
        evaluation_request(
            (requirement("entitlement"),),
            entitlements=(entitlement_dependency(registry=mixed),),
            recovery=(
                recovery_proof(
                    "dependency:entitlement",
                    evaluation_time_utc=EVALUATION_TIME,
                    watermark=EVALUATION_TIME - 100,
                ),
            ),
        )
    )

    health = result.dependency_health[0]
    delayed = next(
        reason
        for reason in health.reason_codes
        if reason.reason_code == "entitlement-delayed"
    )
    assert health.status == result.gate.status == "AMBER"
    assert health.action == "LIMIT"
    assert health.certainty_multiplier == Decimal("0.5")
    assert result.gate.limitation_codes == ("entitlement-delayed",)
    assert delayed.detail == "mixed delivery includes delayed instruments"


@P1_SENTINEL
def test_unknown_missing_signal_suppresses_new_advice() -> None:
    result = evaluate_sentinel(evaluation_request((requirement(),)))

    assert result.gate.status == "UNKNOWN"
    assert result.gate.effective_status == "RED"
    assert result.gate.analysis_permitted is False
    assert result.gate.new_advice_suppressed is True
    assert "dependency-signal-missing" in reason_codes(result)
    assert len(result.suppression_decisions) == 1


@P1_SENTINEL
def test_cold_start_without_recovery_proof_stays_red() -> None:
    result = evaluate_sentinel(
        evaluation_request(
            (requirement(),),
            feeds=(feed_signal(),),
        )
    )

    assert result.gate.status == "RED"
    assert "recovery-proof-incomplete" in reason_codes(result)
    assert result.transitions[0].from_status == "UNKNOWN"


@P1_SENTINEL
@pytest.mark.parametrize(
    ("updates", "expected"),
    [
        ({"bid": None}, "quote-price-missing"),
        ({"ask": None}, "quote-price-missing"),
        ({"bid": "0"}, "quote-price-nonpositive"),
        ({"ask": "-1"}, "quote-price-nonpositive"),
        ({"bid_size": None}, "quote-size-missing"),
        ({"ask_size": None}, "quote-size-missing"),
        ({"bid_size": "0"}, "quote-size-nonpositive"),
        ({"bid": "11.00", "ask": "10.00"}, "quote-crossed"),
        ({"bid": "10.00", "ask": "10.00"}, "quote-locked"),
    ],
)
def test_invalid_quotes_fail_closed(
    updates: dict[str, object],
    expected: str,
) -> None:
    invalid = copy_observation(observation(), **updates)
    result = evaluate_sentinel(
        evaluation_request(
            (requirement(),),
            feeds=(feed_signal(observations=(invalid,)),),
        )
    )

    assert result.gate.status == "RED"
    assert expected in reason_codes(result)


@P1_SENTINEL
@pytest.mark.parametrize(
    ("signal_updates", "expected"),
    [
        ({"connection_state": "disconnected"}, "provider-disconnected"),
        ({"connection_state": "unknown"}, "connection-state-unknown"),
        ({"last_heartbeat_time_utc": None}, "heartbeat-missing"),
        (
            {"last_heartbeat_time_utc": EVALUATION_TIME - 21},
            "heartbeat-stale",
        ),
        (
            {"last_heartbeat_time_utc": EVALUATION_TIME + 1},
            "heartbeat-after-evaluation",
        ),
    ],
)
def test_connection_and_bounded_heartbeat_checks(
    signal_updates: dict[str, object],
    expected: str,
) -> None:
    result = evaluate_sentinel(
        evaluation_request(
            (requirement(),),
            feeds=(feed_signal(**signal_updates),),
        )
    )

    assert result.gate.effective_status == "RED"
    assert expected in reason_codes(result)


@P1_SENTINEL
def test_quote_staleness_has_bounded_threshold() -> None:
    stale = observation(
        event_time_utc=EVALUATION_TIME - 30,
        provider_time_utc=EVALUATION_TIME - 29,
        received_time_utc=EVALUATION_TIME - 28,
        available_time_utc=EVALUATION_TIME - 27,
    )
    result = evaluate_sentinel(
        evaluation_request(
            (requirement(),),
            feeds=(feed_signal(observations=(stale,)),),
        )
    )

    assert "quote-stale" in reason_codes(result)


@P1_SENTINEL
@pytest.mark.parametrize(
    ("observations", "expected"),
    [
        (
            (
                observation(),
                observation(
                    event_id="event:one",
                    event_time_utc=EVALUATION_TIME - 2,
                    provider_time_utc=EVALUATION_TIME - 2,
                    received_time_utc=EVALUATION_TIME - 2,
                    available_time_utc=EVALUATION_TIME - 2,
                    sequence_number=10,
                ),
            ),
            "duplicate-sequence",
        ),
        (
            (
                observation(),
                observation(
                    event_id="event:out-of-order",
                    event_time_utc=EVALUATION_TIME - 8,
                    provider_time_utc=EVALUATION_TIME - 7,
                    received_time_utc=EVALUATION_TIME - 6,
                    available_time_utc=EVALUATION_TIME - 5,
                    sequence_number=9,
                ),
            ),
            "sequence-out-of-order",
        ),
        (
            (
                observation(),
                observation(
                    event_id="event:gap",
                    event_time_utc=EVALUATION_TIME - 2,
                    provider_time_utc=EVALUATION_TIME - 2,
                    received_time_utc=EVALUATION_TIME - 2,
                    available_time_utc=EVALUATION_TIME - 2,
                    sequence_number=13,
                ),
            ),
            "sequence-gap",
        ),
        (
            (
                observation(),
                observation(
                    event_id="event:one",
                    sequence_number=11,
                    event_time_utc=EVALUATION_TIME - 2,
                    provider_time_utc=EVALUATION_TIME - 2,
                    received_time_utc=EVALUATION_TIME - 2,
                    available_time_utc=EVALUATION_TIME - 2,
                ),
            ),
            "duplicate-event",
        ),
    ],
)
def test_sequence_duplicate_and_order_faults(
    observations: tuple[FeedObservation, ...],
    expected: str,
) -> None:
    result = evaluate_sentinel(
        evaluation_request(
            (requirement(),),
            feeds=(feed_signal(observations=observations),),
        )
    )

    assert expected in reason_codes(result)


@P1_SENTINEL
def test_duplicate_event_id_is_detected() -> None:
    second = copy_observation(
        observation(),
        event_time_utc=EVALUATION_TIME - 2,
        provider_time_utc=EVALUATION_TIME - 2,
        received_time_utc=EVALUATION_TIME - 2,
        available_time_utc=EVALUATION_TIME - 2,
        sequence_number=11,
    )
    result = evaluate_sentinel(
        evaluation_request(
            (requirement(),),
            feeds=(feed_signal(observations=(observation(), second)),),
        )
    )

    assert "duplicate-event" in reason_codes(result)


@P1_SENTINEL
def test_event_time_gap_and_out_of_order_are_detected() -> None:
    records = (
        observation(),
        observation(
            event_id="event:later",
            sequence_number=11,
            event_time_utc=EVALUATION_TIME - 30,
            provider_time_utc=EVALUATION_TIME - 2,
            received_time_utc=EVALUATION_TIME - 2,
            available_time_utc=EVALUATION_TIME - 2,
        ),
    )
    result = evaluate_sentinel(
        evaluation_request(
            (requirement(),),
            feeds=(feed_signal(observations=records),),
        )
    )

    assert "event-time-out-of-order" in reason_codes(result)

    later = observation(
        event_id="event:later",
        sequence_number=11,
        event_time_utc=EVALUATION_TIME - 1,
        provider_time_utc=EVALUATION_TIME - 1,
        received_time_utc=EVALUATION_TIME - 1,
        available_time_utc=EVALUATION_TIME - 1,
    )
    gap_result = evaluate_sentinel(
        evaluation_request(
            (requirement(),),
            sentinel_thresholds=thresholds(event_time_gap_limit_ns=2),
            feeds=(feed_signal(observations=(observation(), later)),),
        )
    )
    assert "event-time-gap" in reason_codes(gap_result)


@P1_SENTINEL
def test_clock_drift_and_delayed_feed_are_distinct_failures() -> None:
    drifted = observation(
        event_time_utc=EVALUATION_TIME - 12,
        provider_time_utc=EVALUATION_TIME - 11,
        received_time_utc=EVALUATION_TIME - 1,
        available_time_utc=EVALUATION_TIME - 1,
    )
    drift_result = evaluate_sentinel(
        evaluation_request(
            (requirement(),),
            sentinel_thresholds=thresholds(
                quote_staleness_ns=100,
                clock_drift_limit_ns=5,
            ),
            feeds=(feed_signal(observations=(drifted,)),),
        )
    )
    assert "clock-drift-excessive" in reason_codes(drift_result)

    delayed = copy_observation(
        observation(),
        available_time_utc=EVALUATION_TIME - 1,
    )
    delayed_result = evaluate_sentinel(
        evaluation_request(
            (requirement(),),
            sentinel_thresholds=thresholds(feed_delay_limit_ns=2),
            feeds=(feed_signal(observations=(delayed,)),),
        )
    )
    assert "feed-delayed" in reason_codes(delayed_result)


@P1_SENTINEL
def test_required_instruments_partial_chains_and_symbol_failures() -> None:
    cases = (
        (
            requirement(expected_source_symbols=("SPXW-SYNTHETIC-PUT",)),
            feed_signal(),
            "required-instrument-missing",
        ),
        (
            requirement(
                complete_chain_required=True,
                expected_contract_symbols=("SPXW-SYNTHETIC-PUT",),
            ),
            feed_signal(),
            "option-chain-partial",
        ),
        (
            requirement(),
            feed_signal(symbol_map_failure="symbol registry rejected source"),
            "symbol-map-failure",
        ),
        (
            requirement(),
            feed_signal(
                observations=(
                    copy_observation(
                        observation(),
                        mapped_canonical_symbol=None,
                    ),
                ),
            ),
            "symbol-map-missing",
        ),
    )
    for required, signal, expected in cases:
        result = evaluate_sentinel(
            evaluation_request(
                (required,),
                feeds=(signal,),
            )
        )
        assert expected in reason_codes(result)


@P1_SENTINEL
def test_cross_source_disagreement_fails_closed() -> None:
    reference = ReferenceQuote(
        schema_version="1.0.0",
        source="reference",
        source_symbol="SPXW-SYNTHETIC-CALL",
        canonical_symbol="SYNTHETIC",
        event_time_utc=EVALUATION_TIME - 2,
        mid_price="10.50",
        evidence_refs=("fixture:reference-quote",),
    )
    result = evaluate_sentinel(
        evaluation_request(
            (requirement(),),
            feeds=(feed_signal(reference_quotes=(reference,)),),
        )
    )

    assert "cross-source-disagreement" in reason_codes(result)
    assert result.gate.status == "RED"


@P1_SENTINEL
@pytest.mark.parametrize(
    ("reference_updates", "expected"),
    [
        (
            {"event_time_utc": EVALUATION_TIME + 1},
            "reference-time-after-evaluation",
        ),
        (
            {"canonical_symbol": "OTHER"},
            "reference-symbol-mismatch",
        ),
        (
            {"mid_price": "0"},
            "reference-price-nonpositive",
        ),
    ],
)
def test_reference_quotes_cannot_supply_future_or_invalid_facts(
    reference_updates: dict[str, object],
    expected: str,
) -> None:
    payload: dict[str, object] = {
        "schema_version": "1.0.0",
        "source": "reference",
        "source_symbol": "SPXW-SYNTHETIC-CALL",
        "canonical_symbol": "SYNTHETIC",
        "event_time_utc": EVALUATION_TIME - 2,
        "mid_price": "10.05",
        "evidence_refs": ("fixture:reference",),
    }
    payload.update(reference_updates)
    reference = ReferenceQuote.model_validate(payload)
    result = evaluate_sentinel(
        evaluation_request(
            (requirement(),),
            feeds=(feed_signal(reference_quotes=(reference,)),),
        )
    )

    assert result.gate.status == "RED"
    assert expected in reason_codes(result)


@P1_SENTINEL
def test_reference_quotes_are_fresh_and_compared_per_source_symbol() -> None:
    call = observation(
        event_id="event:call",
        event_time_utc=EVALUATION_TIME - 6,
        provider_time_utc=EVALUATION_TIME - 5,
        received_time_utc=EVALUATION_TIME - 4,
        available_time_utc=EVALUATION_TIME - 3,
    )
    put = observation(
        event_id="event:put",
        source_symbol="SPXW-SYNTHETIC-PUT",
        event_time_utc=EVALUATION_TIME - 5,
        provider_time_utc=EVALUATION_TIME - 4,
        received_time_utc=EVALUATION_TIME - 3,
        available_time_utc=EVALUATION_TIME - 2,
        sequence_number=11,
        source_watermark=11,
        bid="20.00",
        ask="20.10",
    )
    call_reference = ReferenceQuote(
        schema_version="1.0.0",
        source="reference",
        source_symbol="SPXW-SYNTHETIC-CALL",
        canonical_symbol="SYNTHETIC",
        event_time_utc=EVALUATION_TIME - 2,
        mid_price="10.05",
        evidence_refs=("fixture:call-reference",),
    )
    put_reference = ReferenceQuote(
        schema_version="1.0.0",
        source="reference",
        source_symbol="SPXW-SYNTHETIC-PUT",
        canonical_symbol="SYNTHETIC",
        event_time_utc=EVALUATION_TIME - 2,
        mid_price="20.05",
        evidence_refs=("fixture:put-reference",),
    )
    required = requirement(
        expected_source_symbols=(
            "SPXW-SYNTHETIC-CALL",
            "SPXW-SYNTHETIC-PUT",
        ),
        expected_watermark=11,
    )
    signal = feed_signal(
        observations=(call, put),
        reference_quotes=(call_reference, put_reference),
        source_watermark=11,
    )
    result = evaluate_sentinel(
        evaluation_request(
            (required,),
            feeds=(signal,),
            recovery=(
                recovery_proof(
                    "dependency:feed",
                    evaluation_time_utc=EVALUATION_TIME,
                    watermark=11,
                ),
            ),
        )
    )

    assert result.gate.status == "GREEN"
    stale_reference = call_reference.model_copy(
        update={"event_time_utc": EVALUATION_TIME - 21}
    )
    stale = evaluate_sentinel(
        evaluation_request(
            (required,),
            feeds=(
                signal.model_copy(
                    update={"reference_quotes": (stale_reference, put_reference)}
                ),
            ),
        )
    )
    assert "reference-quote-stale" in reason_codes(stale)


@P1_SENTINEL
def test_chain_dependency_without_contract_expectations_fails_closed() -> None:
    result = evaluate_sentinel(
        evaluation_request(
            (requirement(complete_chain_required=True),),
            feeds=(feed_signal(),),
        )
    )

    assert result.gate.status == "RED"
    assert "expected-chain-contracts-missing" in reason_codes(result)


@P1_SENTINEL
def test_signal_source_time_cannot_be_after_evaluation() -> None:
    result = evaluate_sentinel(
        evaluation_request(
            (requirement(),),
            feeds=(feed_signal(source_time_utc=EVALUATION_TIME + 1),),
        )
    )

    assert result.gate.status == "RED"
    assert "source-time-after-evaluation" in reason_codes(result)


@P1_SENTINEL
def test_observation_and_signal_watermarks_reconcile() -> None:
    mismatched = copy_observation(observation(), source_watermark=9)
    result = evaluate_sentinel(
        evaluation_request(
            (requirement(),),
            feeds=(feed_signal(observations=(mismatched,)),),
        )
    )
    assert "source-watermark-observation-mismatch" in reason_codes(result)

    second = observation(
        event_id="event:two",
        sequence_number=11,
        source_watermark=8,
        event_time_utc=EVALUATION_TIME - 2,
        provider_time_utc=EVALUATION_TIME - 2,
        received_time_utc=EVALUATION_TIME - 2,
        available_time_utc=EVALUATION_TIME - 2,
    )
    out_of_order = evaluate_sentinel(
        evaluation_request(
            (requirement(expected_watermark=8),),
            feeds=(
                feed_signal(
                    observations=(observation(), second),
                    source_watermark=8,
                ),
            ),
        )
    )
    assert "source-watermark-out-of-order" in reason_codes(out_of_order)


@P1_SENTINEL
def test_valid_correction_is_visible_amber_and_invalid_lineage_is_red() -> None:
    corrected = observation(
        event_id="event:correction",
        event_time_utc=EVALUATION_TIME - 2,
        provider_time_utc=EVALUATION_TIME - 2,
        received_time_utc=EVALUATION_TIME - 2,
        available_time_utc=EVALUATION_TIME - 2,
        sequence_number=11,
        source_watermark=11,
        revision=1,
        correction=True,
        supersedes_event_id="event:one",
    )
    valid = evaluate_sentinel(
        evaluation_request(
            (requirement(expected_watermark=11),),
            feeds=(
                feed_signal(
                    observations=(observation(), corrected),
                    source_watermark=11,
                ),
            ),
            recovery=(
                recovery_proof(
                    "dependency:feed",
                    evaluation_time_utc=EVALUATION_TIME,
                    watermark=11,
                ),
            ),
        )
    )
    assert valid.gate.status == "AMBER"
    assert "correction-applied" in reason_codes(valid)

    invalid = copy_observation(corrected, supersedes_event_id=None)
    invalid_result = evaluate_sentinel(
        evaluation_request(
            (requirement(),),
            feeds=(feed_signal(observations=(observation(), invalid)),),
        )
    )
    assert invalid_result.gate.status == "RED"
    assert "correction-lineage-missing" in reason_codes(invalid_result)


@P1_SENTINEL
@pytest.mark.parametrize(
    ("update", "expected"),
    [
        ({"display_right": "denied"}, "entitlement-revoked"),
        ({"display_right": "unknown"}, "entitlement-right-unknown"),
        (
            {"data_classification": "derived"},
            "entitlement-classification-mismatch",
        ),
        (
            {"entitlement_policy": "entitlement:other"},
            "entitlement-policy-mismatch",
        ),
        ({"verification_status": "todo-verify"}, "entitlement-unverified"),
        (
            {"expires_at_utc": EVALUATION_TIME},
            "entitlement-expired",
        ),
    ],
)
def test_entitlement_revocation_expiry_and_mismatch_fail_closed(
    update: dict[str, object],
    expected: str,
) -> None:
    result = evaluate_sentinel(
        evaluation_request(
            (requirement("entitlement"),),
            entitlements=(
                entitlement_dependency(registry=entitlement_registry(**update)),
            ),
        )
    )

    assert result.gate.effective_status == "RED"
    assert expected in reason_codes(result, "dependency:entitlement")


@P1_SENTINEL
def test_raw_opra_storage_requires_verified_entitlement() -> None:
    registry = entitlement_registry(
        data_classification="raw-opra",
        verification_status="owner-confirmed",
    )
    required = requirement("entitlement").model_copy(
        update={"data_classification": "raw-opra"}
    )
    result = evaluate_sentinel(
        evaluation_request(
            (required,),
            entitlements=(entitlement_dependency(registry=registry),),
        )
    )

    assert result.gate.status == "RED"
    assert "entitlement-raw-opra-unverified" in reason_codes(
        result,
        "dependency:entitlement",
    )


@P1_SENTINEL
def test_entitlement_registry_missing_source_is_unknown() -> None:
    empty = EntitlementRegistry(schema_version="1.0.0", records=())
    result = evaluate_sentinel(
        evaluation_request(
            (requirement("entitlement"),),
            entitlements=(entitlement_dependency(registry=empty),),
        )
    )

    assert result.gate.status == "UNKNOWN"
    assert result.gate.effective_status == "RED"
    assert "entitlement-missing" in reason_codes(
        result,
        "dependency:entitlement",
    )


@P1_SENTINEL
def test_wp5_registry_session_open_closed_and_todo_verify_are_fail_closed() -> None:
    registry = load_registry()
    rth = local_to_utc_ns(dt.date(2026, 1, 6), "10:00", NY)
    open_signal = session_signal(
        dependency_id="dependency:session",
        source="registry",
        canonical_symbol="SPXW",
        registry=registry,
        evaluation_time_utc=rth,
    )
    open_result = evaluate_sentinel(
        evaluation_request(
            (requirement("session", source="registry"),),
            evaluation_time_utc=rth,
            sessions=(open_signal,),
            recovery=(
                recovery_proof(
                    "dependency:session",
                    evaluation_time_utc=rth,
                    watermark=open_signal.source_watermark,
                ),
            ),
        )
    )
    assert open_result.gate.status == "GREEN"

    closed_time = local_to_utc_ns(dt.date(2026, 1, 6), "18:00", NY)
    closed_signal = session_signal(
        dependency_id="dependency:session",
        source="registry",
        canonical_symbol="SPXW",
        registry=registry,
        evaluation_time_utc=closed_time,
    )
    closed_result = evaluate_sentinel(
        evaluation_request(
            (requirement("session", source="registry"),),
            evaluation_time_utc=closed_time,
            sessions=(closed_signal,),
        )
    )
    assert closed_result.gate.status == "RED"
    assert "session-closed" in reason_codes(
        closed_result,
        "dependency:session",
    )

    todo_time = local_to_utc_ns(dt.date(2026, 12, 11), "12:00", NY)
    todo_signal = session_signal(
        dependency_id="dependency:session",
        source="registry",
        canonical_symbol="ES",
        registry=registry,
        evaluation_time_utc=todo_time,
    )
    todo_requirement = requirement("session", source="registry").model_copy(
        update={"canonical_symbol": "ES"}
    )
    todo_result = evaluate_sentinel(
        evaluation_request(
            (todo_requirement,),
            evaluation_time_utc=todo_time,
            sessions=(todo_signal,),
        )
    )
    assert todo_result.gate.status == "UNKNOWN"
    assert todo_result.gate.effective_status == "RED"
    assert "calendar-fact-todo-verify" in reason_codes(
        todo_result,
        "dependency:session",
    )


@P1_SENTINEL
def test_wp5_registry_uses_newest_instrument_or_calendar_revision() -> None:
    base = load_registry()
    evaluation_time = local_to_utc_ns(dt.date(2026, 1, 6), "10:00", NY)
    instrument = base.select_instrument("SPXW", evaluation_time)
    calendar = base.select_calendar("cboe-us-options", evaluation_time)
    instrument_watermark = evaluation_time - 10
    staggered = Registry(
        (calendar,),
        (instrument.model_copy(update={"effective_from_utc": instrument_watermark}),),
    )

    signal = session_signal(
        dependency_id="dependency:session",
        source="registry",
        canonical_symbol="SPXW",
        registry=staggered,
        evaluation_time_utc=evaluation_time,
    )

    assert signal.source_watermark == instrument_watermark
    assert instrument.document.revision_id in " ".join(signal.evidence_refs)
    assert calendar.document.revision_id in " ".join(signal.evidence_refs)


@P1_SENTINEL
def test_trading_halt_signal_suppresses_advice() -> None:
    from ceres_sentinel.models import SessionDependencySignal

    halt = SessionDependencySignal(
        schema_version="1.0.0",
        dependency_id="dependency:session",
        source="registry",
        canonical_symbol="SPXW",
        source_time_utc=EVALUATION_TIME,
        evaluation_time_utc=EVALUATION_TIME,
        session_state="halted",
        session_kind="midday-halt",
        source_watermark=EVALUATION_TIME,
        evidence_refs=("registry:midday-halt",),
    )
    result = evaluate_sentinel(
        evaluation_request(
            (requirement("session", source="registry"),),
            sessions=(halt,),
        )
    )

    assert result.gate.status == "RED"
    assert "trading-halt-active" in reason_codes(
        result,
        "dependency:session",
    )


@P1_SENTINEL
@pytest.mark.parametrize(
    ("updates", "expected"),
    [
        ({"disk_accessible": False}, "disk-inaccessible"),
        ({"disk_writable": False}, "disk-not-writable"),
        ({"disk_free_bytes": 999}, "disk-free-space-low"),
        ({"queue_operational": False}, "queue-unhealthy"),
        ({"queue_depth": 101}, "queue-depth-excessive"),
        ({"source_watermark": 41}, "storage-watermark-mismatch"),
    ],
)
def test_wp6_disk_queue_and_watermark_health(
    updates: dict[str, object],
    expected: str,
) -> None:
    result = evaluate_sentinel(
        evaluation_request(
            (requirement("storage", source="local-storage"),),
            storage=(storage_dependency(**updates),),
        )
    )

    assert result.gate.status == "RED"
    assert expected in reason_codes(result, "dependency:storage")


@P1_SENTINEL
@pytest.mark.parametrize(
    "issue_kind",
    [
        "missing-segment",
        "missing-sequence-range",
        "missing-time-range",
        "checksum-mismatch",
        "unlisted-segment",
        "internal-sequence-gap",
    ],
)
def test_wp6_recovery_quarantine_and_gap_issues_fail_closed(
    issue_kind: str,
) -> None:
    issue = RecoveryIssue(
        schema_version="1.0.0",
        issue_kind=issue_kind,
        relative_path="silver/synthetic/example.parquet",
        detail="synthetic recovery issue",
        quarantined_path=(
            "quarantine/silver/synthetic/example.parquet"
            if issue_kind in {"checksum-mismatch", "unlisted-segment"}
            else None
        ),
    )
    result = evaluate_sentinel(
        evaluation_request(
            (requirement("storage", source="local-storage"),),
            storage=(storage_dependency(issues=(issue,)),),
        )
    )

    assert result.gate.status == "RED"
    assert f"storage-recovery-{issue_kind}" in reason_codes(
        result,
        "dependency:storage",
    )


@P1_SENTINEL
def test_missing_disk_queue_and_storage_configuration_are_unknown() -> None:
    result = evaluate_sentinel(
        evaluation_request(
            (requirement("storage", source="local-storage"),),
            storage=(
                storage_dependency(
                    disk_accessible=None,
                    disk_writable=None,
                    disk_free_bytes=None,
                    queue_operational=None,
                    queue_depth=None,
                ),
            ),
        )
    )

    assert result.gate.status == "UNKNOWN"
    assert result.gate.effective_status == "RED"
    assert {
        "disk-access-unknown",
        "disk-writeability-unknown",
        "queue-health-unknown",
        "queue-depth-unknown",
    }.issubset(reason_codes(result, "dependency:storage"))


@P1_SENTINEL
def test_recovery_requires_all_proofs_not_elapsed_time() -> None:
    failed = evaluate_sentinel(
        evaluation_request(
            (requirement(),),
            feeds=(feed_signal(connection_state="disconnected"),),
        )
    )
    previous = failed.dependency_health
    later_time = EVALUATION_TIME + 1_000
    later_observation = observation(
        event_time_utc=later_time - 6,
        provider_time_utc=later_time - 5,
        received_time_utc=later_time - 4,
        available_time_utc=later_time - 3,
    )
    healthy_later = feed_signal(
        observations=(later_observation,),
        evaluation_time_utc=later_time,
    )

    timer_only = evaluate_sentinel(
        evaluation_request(
            (requirement(),),
            evaluation_time_utc=later_time,
            feeds=(healthy_later,),
            previous=previous,
        )
    )

    assert timer_only.gate.status == "RED"
    assert "recovery-proof-incomplete" in reason_codes(timer_only)
    assert timer_only.dependency_health[0].source_watermarks == {"provider": 10}

    complete = recovery_proof(
        "dependency:feed",
        evaluation_time_utc=later_time,
        watermark=10,
    )
    recovered = evaluate_sentinel(
        evaluation_request(
            (requirement(),),
            evaluation_time_utc=later_time,
            feeds=(healthy_later,),
            previous=previous,
            recovery=(complete,),
        )
    )

    assert recovered.gate.status == "GREEN"
    assert "recovery-proof-complete" in reason_codes(recovered)
    assert recovered.transitions[-1].from_status == "UNKNOWN"
    assert recovered.transitions[-1].to_status == "GREEN"


@P1_SENTINEL
@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("reconnect_time_utc", None),
        ("baseline_kind", None),
        ("baseline_verified", False),
        ("reconciliation_complete", False),
        ("reconciliation_evidence_refs", ()),
        ("reconciliation_fingerprint", None),
        ("expected_watermark", 11),
        ("watermark_evidence_refs", ()),
        ("watermark_fingerprint", None),
    ],
)
def test_each_missing_recovery_proof_keeps_dependency_red(
    field: str,
    value: object,
) -> None:
    previous_result = evaluate_sentinel(
        evaluation_request(
            (requirement(),),
            feeds=(feed_signal(connection_state="disconnected"),),
        )
    )
    later_time = EVALUATION_TIME + 20
    later = feed_signal(
        observations=(
            observation(
                event_time_utc=later_time - 6,
                provider_time_utc=later_time - 5,
                received_time_utc=later_time - 4,
                available_time_utc=later_time - 3,
            ),
        ),
        evaluation_time_utc=later_time,
    )
    proof_payload: dict[str, object] = {
        "schema_version": "1.0.0",
        "dependency_id": "dependency:feed",
        "reconnect_time_utc": EVALUATION_TIME,
        "reconnect_evidence_refs": ("fixture:reconnect",),
        "baseline_kind": "explicit-system-baseline",
        "baseline_verified": True,
        "baseline_evidence_refs": ("fixture:baseline",),
        "reconciliation_complete": True,
        "reconciliation_evidence_refs": ("fixture:reconciliation",),
        "reconciliation_fingerprint": "c" * 64,
        "observed_watermark": 10,
        "expected_watermark": 10,
        "watermark_evidence_refs": ("fixture:watermark",),
        "watermark_fingerprint": "d" * 64,
    }
    proof_payload[field] = value
    proof = RecoveryEvidence.model_validate(proof_payload)
    result = evaluate_sentinel(
        evaluation_request(
            (requirement(),),
            evaluation_time_utc=later_time,
            feeds=(later,),
            previous=previous_result.dependency_health,
            recovery=(proof,),
            auto_bind_recovery=False,
        )
    )

    assert result.gate.status == "RED"
    assert "recovery-proof-incomplete" in reason_codes(result)


@P1_SENTINEL
def test_cold_start_reconnect_and_proof_fingerprints_are_bounded() -> None:
    stale_reconnect = recovery_proof(
        "dependency:feed",
        evaluation_time_utc=EVALUATION_TIME,
        watermark=10,
    ).model_copy(update={"reconnect_time_utc": EVALUATION_TIME - 21})
    stale = evaluate_sentinel(
        evaluation_request(
            (requirement(),),
            feeds=(feed_signal(),),
            recovery=(stale_reconnect,),
        )
    )
    assert stale.gate.status == "RED"
    assert "recovery-proof-incomplete" in reason_codes(stale)

    forged = evaluate_sentinel(
        evaluation_request(
            (requirement(),),
            feeds=(feed_signal(),),
            recovery=(
                recovery_proof(
                    "dependency:feed",
                    evaluation_time_utc=EVALUATION_TIME,
                    watermark=10,
                ),
            ),
            auto_bind_recovery=False,
        )
    )
    assert forged.gate.status == "RED"
    assert "recovery-proof-incomplete" in reason_codes(forged)


@P1_SENTINEL
def test_transition_and_suppression_records_are_auditable() -> None:
    result = evaluate_sentinel(
        evaluation_request(
            (requirement(),),
            feeds=(feed_signal(connection_state="disconnected"),),
        )
    )

    transition = result.transitions[0]
    suppression = result.suppression_decisions[0]
    for record in (transition, suppression):
        assert record.source == "synthetic"
        assert record.source_time_utc == EVALUATION_TIME - 1
        assert record.evaluation_time_utc == EVALUATION_TIME
        assert record.source_watermarks == {"provider": 10}
        assert record.evidence_refs
        assert record.reason_codes
    assert transition.to_status == "UNKNOWN"
    assert suppression.suppressed is True
    assert "provider-disconnected" in suppression.reason_codes


@P1_SENTINEL
@pytest.mark.parametrize("value", [True, 1.5, float("nan"), -1, "10000"])
def test_timestamp_wire_values_are_strict_int64_nanoseconds(value: object) -> None:
    payload = observation().model_dump()
    payload["event_time_utc"] = value

    with pytest.raises(ValidationError):
        FeedObservation.model_validate(payload)


@P1_SENTINEL
def test_decimal_values_are_exact_strings_on_wire() -> None:
    record = observation()
    wire = record.model_dump(mode="json")
    assert wire["bid"] == "10.00"
    assert wire["bid_size"] == "5"
    assert '"bid":"10.00"' in record.model_dump_json()
    payload = record.model_dump()
    payload["bid"] = 10.0
    with pytest.raises(ValidationError):
        FeedObservation.model_validate(payload)


@P1_SENTINEL
@pytest.mark.parametrize(
    "field",
    [
        "heartbeat_timeout_ns",
        "quote_staleness_ns",
        "clock_drift_limit_ns",
        "feed_delay_limit_ns",
        "event_time_gap_limit_ns",
        "sequence_gap_limit",
        "queue_depth_limit",
    ],
)
def test_thresholds_are_finite_and_bounded(field: str) -> None:
    upper = thresholds().model_dump()[field]
    invalid = float("inf")
    payload = thresholds().model_dump()
    payload[field] = invalid
    with pytest.raises(ValidationError):
        SentinelThresholds.model_validate(payload)

    assert isinstance(upper, int)
    with pytest.raises(ValidationError):
        SentinelThresholds.model_validate(
            thresholds().model_dump() | {field: 2**63 - 1}
        )


@P1_SENTINEL
def test_sequence_gap_amber_window_is_explicitly_bounded() -> None:
    with pytest.raises(ValidationError):
        thresholds(sequence_gap_limit=101)


@P1_SENTINEL
def test_models_forbid_extra_fields_and_empty_configuration() -> None:
    payload = thresholds().model_dump()
    payload["unexpected"] = True
    with pytest.raises(ValidationError):
        SentinelThresholds.model_validate(payload)
    with pytest.raises(ValidationError):
        SentinelConfiguration.model_validate(
            {
                "schema_version": "1.0.0",
                "configuration_id": "configuration:empty",
                "required_dependencies": [],
                "thresholds": thresholds().model_dump(),
                "amber_certainty_multiplier": "0.5",
            }
        )


@P1_SENTINEL
@pytest.mark.parametrize("kind", ["entitlement", "session"])
def test_expected_watermarks_are_rejected_for_unsupported_dependencies(
    kind: str,
) -> None:
    with pytest.raises(ValidationError):
        requirement(
            kind,
            expected_watermark_source="unsupported",
            expected_watermark=1,
        )


@P1_SENTINEL
def test_sentinel_models_have_json_schema_parity() -> None:
    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    value = evaluation_request(
        (requirement(),),
        feeds=(feed_signal(),),
    ).model_dump(mode="json")
    definition = {
        "$ref": "#/$defs/SentinelEvaluationRequest",
        "$defs": schema["$defs"],
    }

    jsonschema.validate(value, definition)
    quarantine_value = value | {
        "previous_health": {
            "malformed-history": True,
        }
    }
    jsonschema.validate(quarantine_value, definition)
    value["unexpected"] = True
    with pytest.raises(jsonschema.exceptions.ValidationError):
        jsonschema.validate(value, definition)

    suppressed = evaluate_sentinel(
        evaluation_request(
            (requirement(),),
            feeds=(feed_signal(connection_state="disconnected"),),
        )
    )
    output_cases = (
        ("SentinelEvaluation", suppressed.model_dump(mode="json")),
        ("DependencyHealth", suppressed.dependency_health[0].model_dump(mode="json")),
        ("SentinelGate", suppressed.gate.model_dump(mode="json")),
        (
            "SentinelTransition",
            suppressed.transitions[0].model_dump(mode="json"),
        ),
        (
            "SuppressionDecision",
            suppressed.suppression_decisions[0].model_dump(mode="json"),
        ),
    )
    for model_name, output in output_cases:
        jsonschema.validate(
            output,
            {
                "$ref": f"#/$defs/{model_name}",
                "$defs": schema["$defs"],
            },
        )
    assert (
        schema["$defs"]["SentinelThresholds"]["properties"][
            "cross_source_disagreement_limit"
        ]["exclusiveMinimum"]
        == 0
    )
    certainty_schema = schema["$defs"]["SentinelConfiguration"]["properties"][
        "amber_certainty_multiplier"
    ]
    assert certainty_schema["exclusiveMinimum"] == 0
    assert certainty_schema["exclusiveMaximum"] == 1


@P1_SENTINEL
def test_unaccounted_entitlement_state_change_requires_recovery() -> None:
    initial_proof = recovery_proof(
        "dependency:entitlement",
        evaluation_time_utc=EVALUATION_TIME,
        watermark=EVALUATION_TIME - 100,
    )
    initial = evaluate_sentinel(
        evaluation_request(
            (requirement("entitlement"),),
            entitlements=(entitlement_dependency(),),
            recovery=(initial_proof,),
        )
    )
    assert initial.gate.status == "GREEN"
    later_time = EVALUATION_TIME + 10
    changed_registry = entitlement_registry(
        evaluation_time_utc=later_time,
        tier="synthetic-fixture-only-revised",
    )
    changed = evaluate_sentinel(
        evaluation_request(
            (requirement("entitlement"),),
            evaluation_time_utc=later_time,
            entitlements=(
                entitlement_dependency(
                    registry=changed_registry,
                    evaluation_time_utc=later_time,
                ),
            ),
            previous=initial.dependency_health,
        )
    )

    assert changed.gate.status == "RED"
    assert "recovery-proof-incomplete" in reason_codes(
        changed,
        "dependency:entitlement",
    )
    assert (
        changed.transitions[0].from_dependency_fingerprint
        != changed.transitions[0].to_dependency_fingerprint
    )


@P1_SENTINEL
def test_wp3_wp5_and_wp6_signals_integrate_without_internal_reimplementation() -> None:
    evaluation_time = local_to_utc_ns(
        dt.date(2026, 1, 6),
        "10:00",
        NY,
    )
    registry = load_registry()
    session = session_signal(
        dependency_id="dependency:session",
        source="registry",
        canonical_symbol="SPXW",
        registry=registry,
        evaluation_time_utc=evaluation_time,
    )
    adjusted_observation = observation(
        event_time_utc=evaluation_time - 6,
        provider_time_utc=evaluation_time - 5,
        received_time_utc=evaluation_time - 4,
        available_time_utc=evaluation_time - 3,
    )
    feed = feed_signal(
        observations=(adjusted_observation,),
        evaluation_time_utc=evaluation_time,
    )
    entitlement = entitlement_dependency(
        evaluation_time_utc=evaluation_time,
    )
    storage = storage_dependency(evaluation_time_utc=evaluation_time)
    required = (
        requirement(),
        requirement("entitlement"),
        requirement("session", source="registry"),
        requirement("storage", source="local-storage"),
    )
    result = evaluate_sentinel(
        evaluation_request(
            required,
            evaluation_time_utc=evaluation_time,
            feeds=(feed,),
            entitlements=(entitlement,),
            sessions=(session,),
            storage=(storage,),
            recovery=(
                recovery_proof(
                    "dependency:feed",
                    evaluation_time_utc=evaluation_time,
                    watermark=10,
                ),
                recovery_proof(
                    "dependency:entitlement",
                    evaluation_time_utc=evaluation_time,
                    watermark=evaluation_time - 100,
                ),
                recovery_proof(
                    "dependency:session",
                    evaluation_time_utc=evaluation_time,
                    watermark=session.source_watermark,
                ),
                recovery_proof(
                    "dependency:storage",
                    evaluation_time_utc=evaluation_time,
                    watermark=42,
                ),
            ),
        )
    )

    assert result.gate.status == "GREEN"
    assert {health.kind for health in result.dependency_health} == {
        "provider-feed",
        "entitlement",
        "session",
        "storage",
    }
    assert all(health.action == "ALLOW" for health in result.dependency_health)


@P1_SENTINEL
def test_sentinel_source_has_no_broker_network_or_order_capability() -> None:
    forbidden_modules = {
        "aiohttp",
        "httpx",
        "requests",
        "socket",
        "subprocess",
        "urllib",
        "websockets",
        "ib_async",
        "ibapi",
        "ib_insync",
    }
    forbidden_calls = {
        "place_order",
        "stage",
        "submit_order",
        "cancel_order",
        "modify_order",
        "exercise",
        "route_order",
        "paper_brokerage",
        "broker_write",
        "transmit",
    }
    for path in (SOURCE_ROOT / "ceres_sentinel").rglob("*.py"):
        source = path.read_text(encoding="utf-8")
        tree = ast.parse(source)
        identifiers = {node.id for node in ast.walk(tree) if isinstance(node, ast.Name)}
        identifiers.update(
            node.attr for node in ast.walk(tree) if isinstance(node, ast.Attribute)
        )
        assert not identifiers & forbidden_calls
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                modules = {alias.name.split(".", 1)[0] for alias in node.names}
                assert not modules & forbidden_modules
            elif isinstance(node, ast.ImportFrom) and node.module:
                assert node.module.split(".", 1)[0] not in forbidden_modules


@P1_SENTINEL
def test_staleness_is_evaluated_for_each_source_symbol() -> None:
    stale_call = observation(
        event_id="event:stale-call",
        source_symbol="SPXW-SYNTHETIC-CALL",
        event_time_utc=EVALUATION_TIME - 30,
        provider_time_utc=EVALUATION_TIME - 29,
        received_time_utc=EVALUATION_TIME - 28,
        available_time_utc=EVALUATION_TIME - 27,
        sequence_number=10,
    )
    fresh_put = observation(
        event_id="event:fresh-put",
        source_symbol="SPXW-SYNTHETIC-PUT",
        event_time_utc=EVALUATION_TIME - 6,
        provider_time_utc=EVALUATION_TIME - 5,
        received_time_utc=EVALUATION_TIME - 4,
        available_time_utc=EVALUATION_TIME - 3,
        sequence_number=11,
        source_watermark=11,
    )
    result = evaluate_sentinel(
        evaluation_request(
            (
                requirement(
                    expected_source_symbols=(
                        "SPXW-SYNTHETIC-CALL",
                        "SPXW-SYNTHETIC-PUT",
                    ),
                    expected_watermark=11,
                ),
            ),
            feeds=(
                feed_signal(
                    observations=(stale_call, fresh_put),
                    source_watermark=11,
                ),
            ),
            recovery=(
                recovery_proof(
                    "dependency:feed",
                    evaluation_time_utc=EVALUATION_TIME,
                    watermark=11,
                ),
            ),
        )
    )

    assert "quote-stale" in reason_codes(result)
    assert result.gate.status == "RED"


@P1_SENTINEL
def test_quote_staleness_uses_event_time_not_provider_time() -> None:
    delayed_provider = observation(
        event_id="event:old-event-fresh-provider",
        event_time_utc=EVALUATION_TIME - 30,
        provider_time_utc=EVALUATION_TIME - 2,
        received_time_utc=EVALUATION_TIME - 1,
        available_time_utc=EVALUATION_TIME,
    )
    result = evaluate_sentinel(
        evaluation_request(
            (requirement(),),
            sentinel_thresholds=thresholds(feed_delay_limit_ns=100),
            feeds=(feed_signal(observations=(delayed_provider,)),),
            recovery=(
                recovery_proof(
                    "dependency:feed",
                    evaluation_time_utc=EVALUATION_TIME,
                    watermark=10,
                ),
            ),
        )
    )

    assert "quote-stale" in reason_codes(result)
    assert result.gate.status == "RED"


def healthy_evaluation_request() -> SentinelEvaluationRequest:
    return evaluation_request(
        (requirement(),),
        feeds=(feed_signal(),),
        recovery=(
            recovery_proof(
                "dependency:feed",
                evaluation_time_utc=EVALUATION_TIME,
                watermark=10,
            ),
        ),
    )


@P1_SENTINEL
def test_operational_watermark_progress_keeps_dependency_continuity() -> None:
    previous_request = healthy_evaluation_request()
    previous = evaluate_sentinel(previous_request).dependency_health[0]
    current_observation = observation(
        event_id="event:two",
        sequence_number=11,
        source_watermark=11,
    )
    current_requirement = requirement(expected_watermark=11)
    request = evaluation_request(
        (current_requirement,),
        evaluation_time_utc=EVALUATION_TIME + 1,
        feeds=(
            feed_signal(
                observations=(current_observation,),
                evaluation_time_utc=EVALUATION_TIME + 1,
                source_watermark=11,
            ),
        ),
        previous=(previous,),
    )
    unbound = evaluate_sentinel(request)
    assert unbound.gate.status == "RED"
    assert "recovery-proof-incomplete" in reason_codes(unbound)

    rebound = rebind_dependency_continuity(
        previous,
        previous_request.configuration.required_dependencies[0],
        current_requirement,
    )
    rebound_request = evaluation_request(
        (current_requirement,),
        evaluation_time_utc=EVALUATION_TIME + 1,
        feeds=(
            feed_signal(
                observations=(current_observation,),
                evaluation_time_utc=EVALUATION_TIME + 1,
                source_watermark=11,
            ),
        ),
        previous=(rebound,),
    )
    result = evaluate_sentinel(rebound_request)
    assert result.gate.status == "GREEN"
    assert "recovery-proof-incomplete" not in reason_codes(result)


def assert_unusable_previous_requires_recovery(
    previous: Any,
) -> None:
    valid_request = evaluation_request(
        (requirement(),),
        evaluation_time_utc=EVALUATION_TIME + 1,
        feeds=(
            feed_signal(
                observations=(
                    observation(
                        event_time_utc=EVALUATION_TIME - 5,
                        provider_time_utc=EVALUATION_TIME - 4,
                        received_time_utc=EVALUATION_TIME - 3,
                        available_time_utc=EVALUATION_TIME - 2,
                    ),
                ),
                evaluation_time_utc=EVALUATION_TIME + 1,
            ),
        ),
        previous=(previous,),
    )
    result = evaluate_sentinel(valid_request)

    assert result.gate.status == "RED"
    assert "recovery-proof-incomplete" in reason_codes(result)


@P1_SENTINEL
def test_old_or_future_previous_health_requires_recovery() -> None:
    previous = evaluate_sentinel(healthy_evaluation_request()).dependency_health[0]
    assert_unusable_previous_requires_recovery(
        previous.model_copy(update={"source_time_utc": 0, "evaluation_time_utc": 0})
    )
    assert_unusable_previous_requires_recovery(
        previous.model_copy(update={"evaluation_time_utc": EVALUATION_TIME + 100})
    )


@P1_SENTINEL
def test_mismatched_previous_health_is_treated_as_absent() -> None:
    previous = evaluate_sentinel(healthy_evaluation_request()).dependency_health[0]
    assert_unusable_previous_requires_recovery(
        previous.model_copy(update={"kind": "storage"})
    )
    assert_unusable_previous_requires_recovery(
        previous.model_copy(update={"source": "other-source"})
    )
    assert_unusable_previous_requires_recovery(
        previous.model_copy(update={"dependency_id": "dependency:other"})
    )
    assert_unusable_previous_requires_recovery(
        previous.model_copy(update={"continuity_token": "f" * 64})
    )


@P1_SENTINEL
def test_dependency_health_rejects_self_contradictory_state() -> None:
    previous = evaluate_sentinel(healthy_evaluation_request()).dependency_health[0]
    payload = previous.model_dump()
    payload.update(
        effective_status="RED",
        action="SUPPRESS",
        suppress_new_advice=True,
        certainty_multiplier="0",
    )

    with pytest.raises(ValidationError):
        previous.__class__.model_validate(payload)


@P1_SENTINEL
def test_invalid_previous_health_is_discarded_and_requires_recovery() -> None:
    previous = evaluate_sentinel(healthy_evaluation_request()).dependency_health[0]
    invalid_previous = previous.model_copy(
        update={
            "effective_status": "RED",
            "action": "SUPPRESS",
            "suppress_new_advice": True,
            "certainty_multiplier": "0",
        }
    )
    request_payload = evaluation_request(
        (requirement(),),
        evaluation_time_utc=EVALUATION_TIME + 1,
        feeds=(
            feed_signal(
                observations=(
                    observation(
                        event_time_utc=EVALUATION_TIME - 5,
                        provider_time_utc=EVALUATION_TIME - 4,
                        received_time_utc=EVALUATION_TIME - 3,
                        available_time_utc=EVALUATION_TIME - 2,
                    ),
                ),
                evaluation_time_utc=EVALUATION_TIME + 1,
            ),
        ),
    ).model_dump()
    request_payload["previous_health"] = (invalid_previous.model_dump(),)
    request = SentinelEvaluationRequest.model_validate(request_payload)
    assert request.previous_health == ()

    result = evaluate_sentinel(request)
    assert result.gate.status == "RED"
    assert "recovery-proof-incomplete" in reason_codes(result)

    recovered_payload = evaluation_request(
        (requirement(),),
        evaluation_time_utc=EVALUATION_TIME + 1,
        feeds=(feed_signal(evaluation_time_utc=EVALUATION_TIME + 1),),
        recovery=(
            recovery_proof(
                "dependency:feed",
                evaluation_time_utc=EVALUATION_TIME + 1,
                watermark=10,
            ),
        ),
    ).model_dump()
    recovered_payload["previous_health"] = (invalid_previous.model_dump(),)
    recovered = evaluate_sentinel(
        SentinelEvaluationRequest.model_validate(recovered_payload)
    )
    assert recovered.gate.status == "GREEN"


@P1_SENTINEL
def test_request_boundary_quarantines_malformed_and_duplicate_history() -> None:
    valid = evaluate_sentinel(healthy_evaluation_request()).dependency_health[0]
    base = evaluation_request(
        (requirement(),),
        evaluation_time_utc=EVALUATION_TIME + 1,
        feeds=(feed_signal(evaluation_time_utc=EVALUATION_TIME + 1),),
    ).model_dump()

    mixed = base | {
        "previous_health": (
            valid.model_dump(),
            {"malformed": True},
            "not-a-health-record",
        )
    }
    quarantined = SentinelEvaluationRequest.model_validate(mixed)
    assert quarantined.previous_health == (valid,)

    duplicate = base | {"previous_health": (valid.model_dump(), valid.model_dump())}
    assert SentinelEvaluationRequest.model_validate(duplicate).previous_health == ()

    malformed_collection = base | {"previous_health": {"not": "a collection"}}
    assert (
        SentinelEvaluationRequest.model_validate(malformed_collection).previous_health
        == ()
    )


@P1_SENTINEL
def test_duplicate_previous_health_is_discarded_as_continuity() -> None:
    previous = evaluate_sentinel(healthy_evaluation_request()).dependency_health[0]
    result = evaluate_sentinel(
        evaluation_request(
            (requirement(),),
            evaluation_time_utc=EVALUATION_TIME + 1,
            feeds=(feed_signal(evaluation_time_utc=EVALUATION_TIME + 1),),
            previous=(previous, previous),
        )
    )

    assert result.gate.status == "RED"
    assert "recovery-proof-incomplete" in reason_codes(result)


@P1_SENTINEL
def test_malformed_duplicate_previous_health_cannot_fail_open() -> None:
    previous = evaluate_sentinel(healthy_evaluation_request()).dependency_health[0]
    malformed = previous.model_dump()
    malformed["status"] = "not-a-status"
    result = evaluate_sentinel(
        evaluation_request(
            (requirement(),),
            evaluation_time_utc=EVALUATION_TIME + 1,
            feeds=(feed_signal(evaluation_time_utc=EVALUATION_TIME + 1),),
            previous=(previous, malformed),
        )
    )

    assert result.gate.status == "RED"
    assert "recovery-proof-incomplete" in reason_codes(result)


@pytest.mark.parametrize(
    "dependency_id",
    (
        ["dependency:feed"],
        {"dependency_id": "dependency:feed"},
        {"dependency:feed"},
    ),
)
@P1_SENTINEL
def test_unhashable_previous_health_dependency_id_is_quarantined(
    dependency_id: object,
) -> None:
    previous = evaluate_sentinel(healthy_evaluation_request()).dependency_health[0]
    malformed = previous.model_dump()
    malformed["dependency_id"] = dependency_id
    base = evaluation_request(
        (requirement(),),
        evaluation_time_utc=EVALUATION_TIME + 1,
        feeds=(feed_signal(evaluation_time_utc=EVALUATION_TIME + 1),),
    ).model_dump()
    payload = base | {"previous_health": (previous.model_dump(), malformed)}

    request = SentinelEvaluationRequest.model_validate(payload)
    solo = SentinelEvaluationRequest.model_validate(
        base | {"previous_health": (malformed,)}
    )

    assert request.previous_health == (previous,)
    assert solo.previous_health == ()
    assert all(isinstance(item.dependency_id, str) for item in request.previous_health)


@P1_SENTINEL
def test_feed_evaluation_does_not_copy_seen_event_ids_per_observation() -> None:
    feed_source = (
        (SOURCE_ROOT / "ceres_sentinel" / "service.py")
        .read_text(encoding="utf-8")
        .split("def _evaluate_feed", 1)[1]
        .split("\ndef ", 1)[0]
    )
    assert "set(seen_event_ids)" not in feed_source
    prior = observation()
    correction = observation(
        event_id="event:revision",
        sequence_number=11,
        source_watermark=11,
        revision=1,
        correction=True,
        supersedes_event_id="event:one",
        event_time_utc=EVALUATION_TIME - 5,
        provider_time_utc=EVALUATION_TIME - 4,
        received_time_utc=EVALUATION_TIME - 3,
        available_time_utc=EVALUATION_TIME - 2,
    )
    self_correction = observation(
        event_id="event:self",
        sequence_number=12,
        source_watermark=12,
        revision=1,
        correction=True,
        supersedes_event_id="event:self",
        event_time_utc=EVALUATION_TIME - 4,
        provider_time_utc=EVALUATION_TIME - 3,
        received_time_utc=EVALUATION_TIME - 2,
        available_time_utc=EVALUATION_TIME - 1,
    )
    result = evaluate_sentinel(
        evaluation_request(
            (requirement(expected_watermark=12),),
            feeds=(
                feed_signal(
                    observations=(prior, correction, self_correction),
                    source_watermark=12,
                ),
            ),
            recovery=(
                recovery_proof(
                    "dependency:feed",
                    evaluation_time_utc=EVALUATION_TIME,
                    watermark=12,
                ),
            ),
        )
    )

    assert "correction-applied" in reason_codes(result)
    assert "correction-target-unknown" in reason_codes(result)


@P1_SENTINEL
def test_unrelated_entitlement_record_does_not_suppress_healthy_feed() -> None:
    base = entitlement_registry()
    other_payload = base.records[0].model_dump()
    other_payload["source"] = "other-provider"
    other_payload["entitlement_policy"] = "entitlement:other"
    other_payload["evidence_refs"] = ("owner-synthetic:other",)
    other = ProviderEntitlement.model_validate(other_payload)
    combined = EntitlementRegistry(
        schema_version="1.0.0",
        records=(base.records[0], other),
    )
    proof = recovery_proof(
        "dependency:entitlement",
        evaluation_time_utc=EVALUATION_TIME,
        watermark=EVALUATION_TIME - 100,
    )
    first = evaluate_sentinel(
        evaluation_request(
            (requirement("entitlement"),),
            entitlements=(entitlement_dependency(registry=base),),
            recovery=(proof,),
        )
    )
    assert first.gate.status == "GREEN"
    later = EVALUATION_TIME + 1
    second = evaluate_sentinel(
        evaluation_request(
            (requirement("entitlement"),),
            evaluation_time_utc=later,
            entitlements=(
                entitlement_dependency(registry=combined, evaluation_time_utc=later),
            ),
            previous=first.dependency_health,
        )
    )

    assert second.gate.status == "GREEN"
    assert (
        second.dependency_health[0].dependency_fingerprint
        == first.dependency_health[0].dependency_fingerprint
    )


@P1_SENTINEL
def test_previous_amber_multiplier_must_match_current_configuration() -> None:
    delayed = entitlement_registry(delivery_mode="delayed", delay_seconds=30)
    initial = evaluate_sentinel(
        evaluation_request(
            (requirement("entitlement"),),
            entitlements=(entitlement_dependency(registry=delayed),),
            recovery=(
                recovery_proof(
                    "dependency:entitlement",
                    evaluation_time_utc=EVALUATION_TIME,
                    watermark=EVALUATION_TIME - 100,
                ),
            ),
        )
    )
    assert initial.gate.status == "AMBER"
    stale_previous = initial.dependency_health[0].model_copy(
        update={"certainty_multiplier": Decimal("0.4")}
    )
    later_time = EVALUATION_TIME + 1
    later_registry = entitlement_registry(
        evaluation_time_utc=later_time,
        delivery_mode="delayed",
        delay_seconds=30,
    )
    result = evaluate_sentinel(
        evaluation_request(
            (requirement("entitlement"),),
            evaluation_time_utc=later_time,
            entitlements=(
                entitlement_dependency(
                    registry=later_registry,
                    evaluation_time_utc=later_time,
                ),
            ),
            previous=(stale_previous,),
        )
    )

    assert result.gate.status == "RED"
    assert "recovery-proof-incomplete" in reason_codes(
        result,
        "dependency:entitlement",
    )


@P1_SENTINEL
def test_evaluation_revalidates_model_copy_threshold_bypass() -> None:
    valid = healthy_evaluation_request()
    threshold = valid.configuration.thresholds.model_copy(
        update={"quote_staleness_ns": 9_000_000_000_000_000_000}
    )
    configuration = valid.configuration.model_copy(update={"thresholds": threshold})
    invalid = valid.model_copy(update={"configuration": configuration})

    with pytest.raises(ValidationError):
        evaluate_sentinel(invalid)


@P1_SENTINEL
@pytest.mark.parametrize("construction", ["copy", "construct"])
def test_evaluation_revalidates_connection_state_bypass(
    construction: str,
) -> None:
    valid = healthy_evaluation_request()
    feed = valid.feed_signals[0].model_copy(update={"connection_state": "bogus"})
    if construction == "copy":
        invalid = valid.model_copy(update={"feed_signals": (feed,)})
    else:
        values = dict(valid.__dict__)
        values["feed_signals"] = (feed,)
        invalid = SentinelEvaluationRequest.model_construct(**values)

    with pytest.raises(ValidationError):
        evaluate_sentinel(invalid)
