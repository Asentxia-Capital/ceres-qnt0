"""Pure deterministic Data Sentinel evaluation and fail-closed transitions."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from decimal import Decimal
from typing import Literal

from .models import (
    DependencyHealth,
    DependencyRequirement,
    EntitlementDependencySignal,
    FeedDependencySignal,
    RecoveryEvidence,
    SentinelEvaluation,
    SentinelEvaluationRequest,
    SentinelGate,
    SentinelReason,
    SentinelStatus,
    SentinelTransition,
    SessionDependencySignal,
    StorageDependencySignal,
    SuppressionDecision,
)

ZERO = Decimal("0")
ONE = Decimal("1")
_STATUS_RANK = {"GREEN": 0, "AMBER": 1, "RED": 2, "UNKNOWN": 3}


@dataclass(frozen=True)
class _EvaluationParts:
    requirement: DependencyRequirement
    status: SentinelStatus
    source_time_utc: int
    evaluation_time_utc: int
    watermarks: dict[str, int]
    reasons: tuple[SentinelReason, ...]
    evidence_refs: tuple[str, ...]
    fingerprint: str


def evaluate_sentinel(request: SentinelEvaluationRequest) -> SentinelEvaluation:
    """Evaluate all configured dependencies without transport or persistence."""
    request = SentinelEvaluationRequest.model_validate(request.model_dump())
    signal_by_id: dict[str, object] = {}
    for group in (
        request.feed_signals,
        request.entitlement_signals,
        request.session_signals,
        request.storage_signals,
    ):
        signal_by_id.update({signal.dependency_id: signal for signal in group})
    previous_by_id = {
        health.dependency_id: health for health in request.previous_health
    }
    recovery_by_id = {
        evidence.dependency_id: evidence for evidence in request.recovery_evidence
    }

    health_records: list[DependencyHealth] = []
    transitions: list[SentinelTransition] = []
    suppressions: list[SuppressionDecision] = []
    for requirement in request.configuration.required_dependencies:
        signal = signal_by_id.get(requirement.dependency_id)
        parts = _evaluate_dependency(
            request,
            requirement,
            signal,
        )
        previous = _usable_previous(
            previous_by_id.get(requirement.dependency_id),
            requirement,
            request,
            request.evaluation_time_utc,
            request.configuration.thresholds.heartbeat_timeout_ns,
        )
        parts = _apply_recovery_gate(
            parts,
            previous,
            recovery_by_id.get(requirement.dependency_id),
            request.evaluation_time_utc,
            request.configuration.thresholds.heartbeat_timeout_ns,
        )
        health = _health_from_parts(parts, request)
        health_records.append(health)

        prior_status: SentinelStatus = (
            "UNKNOWN" if previous is None else previous.status
        )
        prior_fingerprint = (
            None if previous is None else previous.dependency_fingerprint
        )
        if (
            previous is None
            or prior_status != health.status
            or prior_fingerprint != health.dependency_fingerprint
        ):
            transitions.append(
                SentinelTransition(
                    schema_version="1.0.0",
                    dependency_id=health.dependency_id,
                    source=health.source,
                    from_status=prior_status,
                    to_status=health.status,
                    from_dependency_fingerprint=prior_fingerprint,
                    to_dependency_fingerprint=health.dependency_fingerprint,
                    transition_time_utc=health.evaluation_time_utc,
                    source_time_utc=health.source_time_utc,
                    evaluation_time_utc=health.evaluation_time_utc,
                    source_watermarks=health.source_watermarks,
                    reason_codes=_reason_codes(health.reason_codes),
                    evidence_refs=health.evidence_refs,
                )
            )
        if health.suppress_new_advice:
            digest = hashlib.sha256(
                f"{request.evaluation_id}:{health.dependency_id}".encode()
            ).hexdigest()[:16]
            suppressions.append(
                SuppressionDecision(
                    schema_version="1.0.0",
                    decision_id=f"suppression:{digest}",
                    dependency_id=health.dependency_id,
                    source=health.source,
                    reason_codes=_reason_codes(health.reason_codes),
                    source_time_utc=health.source_time_utc,
                    evaluation_time_utc=health.evaluation_time_utc,
                    source_watermarks=health.source_watermarks,
                    evidence_refs=health.evidence_refs,
                )
            )

    gate = _aggregate_gate(
        request,
        tuple(health_records),
    )
    return SentinelEvaluation(
        schema_version="1.0.0",
        evaluation_id=request.evaluation_id,
        correlation_id=request.correlation_id,
        code_version=request.code_version,
        evaluation_time_utc=request.evaluation_time_utc,
        dependency_health=tuple(health_records),
        gate=gate,
        transitions=tuple(transitions),
        suppression_decisions=tuple(suppressions),
    )


def _evaluate_dependency(
    request: SentinelEvaluationRequest,
    requirement: DependencyRequirement,
    signal: object | None,
) -> _EvaluationParts:
    if signal is None:
        return _missing_signal(request, requirement)
    if requirement.kind == "provider-feed":
        if not isinstance(signal, FeedDependencySignal):
            return _mismatched_signal(request, requirement)
        return _evaluate_feed(request, requirement, signal)
    if requirement.kind == "entitlement":
        if not isinstance(signal, EntitlementDependencySignal):
            return _mismatched_signal(request, requirement)
        return _evaluate_entitlement(request, requirement, signal)
    if requirement.kind == "session":
        if not isinstance(signal, SessionDependencySignal):
            return _mismatched_signal(request, requirement)
        return _evaluate_session(request, requirement, signal)
    if not isinstance(signal, StorageDependencySignal):
        return _mismatched_signal(request, requirement)
    return _evaluate_storage(request, requirement, signal)


def _missing_signal(
    request: SentinelEvaluationRequest,
    requirement: DependencyRequirement,
) -> _EvaluationParts:
    reason = _reason(
        "dependency-signal-missing",
        "configuration",
        "UNKNOWN",
        requirement.evidence_refs,
        f"required {requirement.kind} signal is missing",
    )
    return _EvaluationParts(
        requirement=requirement,
        status="UNKNOWN",
        source_time_utc=request.evaluation_time_utc,
        evaluation_time_utc=request.evaluation_time_utc,
        watermarks={},
        reasons=(reason,),
        evidence_refs=requirement.evidence_refs,
        fingerprint=_fingerprint(requirement.model_dump_json()),
    )


def _mismatched_signal(
    request: SentinelEvaluationRequest,
    requirement: DependencyRequirement,
) -> _EvaluationParts:
    reason = _reason(
        "dependency-signal-kind-mismatch",
        "configuration",
        "UNKNOWN",
        requirement.evidence_refs,
        f"configured {requirement.kind} signal type does not match",
    )
    return _EvaluationParts(
        requirement=requirement,
        status="UNKNOWN",
        source_time_utc=request.evaluation_time_utc,
        evaluation_time_utc=request.evaluation_time_utc,
        watermarks={},
        reasons=(reason,),
        evidence_refs=requirement.evidence_refs,
        fingerprint=_fingerprint(requirement.model_dump_json()),
    )


def _evaluate_feed(
    request: SentinelEvaluationRequest,
    requirement: DependencyRequirement,
    signal: FeedDependencySignal,
) -> _EvaluationParts:
    reasons: list[SentinelReason] = []
    evidence = _merge_evidence(
        requirement.evidence_refs,
        signal.evidence_refs,
    )
    limits = request.configuration.thresholds
    _check_signal_identity(
        reasons,
        requirement,
        signal.source,
        signal.source_time_utc,
        signal.evaluation_time_utc,
        request.evaluation_time_utc,
        evidence,
    )
    if (
        requirement.canonical_symbol is not None
        and signal.canonical_symbol != requirement.canonical_symbol
    ):
        reasons.append(
            _reason(
                "canonical-symbol-mismatch",
                "feed",
                "RED",
                evidence,
                "dependency canonical symbol does not match configuration",
            )
        )

    if signal.connection_state != "connected":
        reason_code = (
            "provider-disconnected"
            if signal.connection_state == "disconnected"
            else "connection-state-unknown"
        )
        reasons.append(
            _reason(
                reason_code,
                "feed",
                "UNKNOWN",
                evidence,
            )
        )

    heartbeat = signal.last_heartbeat_time_utc
    if heartbeat is None:
        reasons.append(_reason("heartbeat-missing", "feed", "UNKNOWN", evidence))
    elif heartbeat > request.evaluation_time_utc:
        reasons.append(_reason("heartbeat-after-evaluation", "feed", "RED", evidence))
    elif request.evaluation_time_utc - heartbeat > limits.heartbeat_timeout_ns:
        reasons.append(_reason("heartbeat-stale", "feed", "RED", evidence))

    observations = signal.observations
    if not observations:
        reasons.append(_reason("quotes-missing", "feed", "RED", evidence))
    seen_event_ids: set[str] = set()
    seen_sequences: set[int] = set()
    observed_source_symbols: set[str] = set()
    mapped_symbols: set[str] = set()
    previous = None
    previous_observation_watermark: int | None = None
    latest_event_by_symbol: dict[str, int] = {}
    latest_mid_by_symbol: dict[str, tuple[int, Decimal]] = {}
    for observation in observations:
        observation_evidence = _merge_evidence(
            evidence,
            observation.evidence_refs,
        )
        if (
            previous_observation_watermark is not None
            and observation.source_watermark < previous_observation_watermark
        ):
            reasons.append(
                _reason(
                    "source-watermark-out-of-order",
                    "feed",
                    "RED",
                    observation_evidence,
                )
            )
        if observation.event_id in seen_event_ids:
            reasons.append(
                _reason("duplicate-event", "feed", "RED", observation_evidence)
            )
        if observation.sequence_number in seen_sequences:
            reasons.append(
                _reason("duplicate-sequence", "feed", "RED", observation_evidence)
            )
        if previous is not None:
            if observation.sequence_number < previous.sequence_number:
                reasons.append(
                    _reason(
                        "sequence-out-of-order",
                        "feed",
                        "RED",
                        observation_evidence,
                    )
                )
            elif observation.sequence_number > previous.sequence_number + 1:
                sequence_gap = (
                    observation.sequence_number - previous.sequence_number - 1
                )
                status: SentinelStatus = (
                    "RED" if sequence_gap > limits.sequence_gap_limit else "AMBER"
                )
                reasons.append(
                    _reason(
                        "sequence-gap",
                        "feed",
                        status,
                        observation_evidence,
                        f"missing sequence count: {sequence_gap}",
                    )
                )
            if observation.event_time_utc < previous.event_time_utc:
                reasons.append(
                    _reason(
                        "event-time-out-of-order",
                        "feed",
                        "RED",
                        observation_evidence,
                    )
                )
            elif (
                observation.event_time_utc - previous.event_time_utc
                > limits.event_time_gap_limit_ns
            ):
                reasons.append(
                    _reason("event-time-gap", "feed", "RED", observation_evidence)
                )

        _evaluate_observation_timestamps(
            reasons,
            observation,
            request.evaluation_time_utc,
            limits.clock_drift_limit_ns,
            limits.feed_delay_limit_ns,
            observation_evidence,
        )
        _evaluate_quote_values(reasons, observation, observation_evidence)
        if observation.mapped_canonical_symbol is None:
            reasons.append(
                _reason("symbol-map-missing", "feed", "RED", observation_evidence)
            )
        elif observation.mapped_canonical_symbol != signal.canonical_symbol:
            reasons.append(
                _reason("symbol-map-mismatch", "feed", "RED", observation_evidence)
            )
        else:
            mapped_symbols.add(observation.mapped_canonical_symbol)

        if observation.correction or observation.revision > 0:
            if observation.supersedes_event_id is None:
                reasons.append(
                    _reason(
                        "correction-lineage-missing",
                        "feed",
                        "RED",
                        observation_evidence,
                    )
                )
            elif observation.supersedes_event_id not in seen_event_ids:
                reasons.append(
                    _reason(
                        "correction-target-unknown",
                        "feed",
                        "RED",
                        observation_evidence,
                    )
                )
            else:
                reasons.append(
                    _reason(
                        "correction-applied",
                        "feed",
                        "AMBER",
                        observation_evidence,
                        "affected observations contain an explicit revision",
                    )
                )
        elif observation.supersedes_event_id is not None:
            reasons.append(
                _reason(
                    "correction-flag-missing",
                    "feed",
                    "RED",
                    observation_evidence,
                )
            )

        observed_source_symbols.add(observation.source_symbol)
        latest_event_by_symbol[observation.source_symbol] = max(
            latest_event_by_symbol.get(observation.source_symbol, 0),
            observation.event_time_utc,
        )
        if (
            observation.bid is not None
            and observation.ask is not None
            and observation.bid > ZERO
            and observation.ask > ZERO
            and observation.bid <= observation.ask
        ):
            midpoint = (observation.bid + observation.ask) / 2
            latest_mid = latest_mid_by_symbol.get(observation.source_symbol)
            if latest_mid is None or observation.event_time_utc >= latest_mid[0]:
                latest_mid_by_symbol[observation.source_symbol] = (
                    observation.event_time_utc,
                    midpoint,
                )
        seen_event_ids.add(observation.event_id)
        seen_sequences.add(observation.sequence_number)
        previous_observation_watermark = observation.source_watermark
        previous = observation
        evidence = observation_evidence

    expected_symbols = requirement.expected_source_symbols
    if not expected_symbols:
        reasons.append(
            _reason(
                "expected-instruments-missing",
                "configuration",
                "UNKNOWN",
                evidence,
            )
        )
    for expected in expected_symbols:
        if expected not in observed_source_symbols:
            reasons.append(
                _reason(
                    "required-instrument-missing",
                    "feed",
                    "RED",
                    evidence,
                    f"missing instrument {expected}",
                )
            )
    if (
        requirement.complete_chain_required
        and not requirement.expected_contract_symbols
    ):
        reasons.append(
            _reason(
                "expected-chain-contracts-missing",
                "configuration",
                "RED",
                evidence,
            )
        )
    for expected in requirement.expected_contract_symbols:
        if expected not in observed_source_symbols:
            reasons.append(
                _reason(
                    "option-chain-partial",
                    "feed",
                    "RED",
                    evidence,
                    f"missing chain contract {expected}",
                )
            )
    if signal.symbol_map_failure is not None:
        reasons.append(
            _reason(
                "symbol-map-failure",
                "feed",
                "RED",
                evidence,
                signal.symbol_map_failure,
            )
        )
    if not mapped_symbols and observations:
        reasons.append(_reason("symbol-map-unresolved", "feed", "RED", evidence))

    staleness_symbols = set(latest_event_by_symbol) | set(expected_symbols)
    for source_symbol in sorted(staleness_symbols):
        latest_event_time = latest_event_by_symbol.get(source_symbol)
        if latest_event_time is None:
            continue
        if (
            request.evaluation_time_utc >= latest_event_time
            and request.evaluation_time_utc - latest_event_time
            > limits.quote_staleness_ns
        ):
            reasons.append(
                _reason(
                    "quote-stale",
                    "feed",
                    "RED",
                    evidence,
                    f"source symbol {source_symbol} exceeded quote staleness",
                )
            )

    if (
        signal.source_watermark is None
        or requirement.expected_watermark is None
        or requirement.expected_watermark_source is None
    ):
        reasons.append(_reason("source-watermark-unknown", "feed", "UNKNOWN", evidence))
    elif signal.source_watermark != requirement.expected_watermark:
        reasons.append(_reason("source-watermark-mismatch", "feed", "RED", evidence))
    if (
        observations
        and signal.source_watermark is not None
        and observations[-1].source_watermark != signal.source_watermark
    ):
        reasons.append(
            _reason("source-watermark-observation-mismatch", "feed", "RED", evidence)
        )

    for reference in signal.reference_quotes:
        if reference.canonical_symbol != signal.canonical_symbol:
            reasons.append(
                _reason(
                    "reference-symbol-mismatch",
                    "feed",
                    "RED",
                    _merge_evidence(evidence, reference.evidence_refs),
                )
            )
            continue
        reference_evidence = _merge_evidence(evidence, reference.evidence_refs)
        if reference.event_time_utc > request.evaluation_time_utc:
            reasons.append(
                _reason(
                    "reference-time-after-evaluation",
                    "feed",
                    "RED",
                    reference_evidence,
                )
            )
        if (
            reference.event_time_utc <= request.evaluation_time_utc
            and request.evaluation_time_utc - reference.event_time_utc
            > limits.quote_staleness_ns
        ):
            reasons.append(
                _reason(
                    "reference-quote-stale",
                    "feed",
                    "RED",
                    reference_evidence,
                    f"source symbol {reference.source_symbol} exceeded staleness",
                )
            )
        if reference.mid_price <= ZERO:
            reasons.append(
                _reason(
                    "reference-price-nonpositive",
                    "feed",
                    "RED",
                    reference_evidence,
                )
            )
        observed_mid = latest_mid_by_symbol.get(reference.source_symbol)
        if observed_mid is None:
            reasons.append(
                _reason(
                    "reference-instrument-missing",
                    "feed",
                    "RED",
                    reference_evidence,
                    f"reference symbol {reference.source_symbol} is not observed",
                )
            )
            continue
        if (
            abs(reference.mid_price - observed_mid[1])
            > limits.cross_source_disagreement_limit
        ):
            reasons.append(
                _reason(
                    "cross-source-disagreement",
                    "feed",
                    "RED",
                    reference_evidence,
                    (
                        f"reference source {reference.source} for "
                        f"{reference.source_symbol} exceeds disagreement limit"
                    ),
                )
            )
    return _parts(
        requirement,
        signal.source_time_utc,
        signal.evaluation_time_utc,
        _watermarks(
            requirement.expected_watermark_source or "provider",
            signal.source_watermark,
        ),
        reasons,
        evidence,
        signal.model_dump_json(),
    )


def _evaluate_observation_timestamps(
    reasons: list[SentinelReason],
    observation: object,
    evaluation_time_utc: int,
    clock_limit_ns: int,
    delay_limit_ns: int,
    evidence: tuple[str, ...],
) -> None:
    event_time = observation.event_time_utc  # type: ignore[attr-defined]
    provider_time = observation.provider_time_utc  # type: ignore[attr-defined]
    received_time = observation.received_time_utc  # type: ignore[attr-defined]
    available_time = observation.available_time_utc  # type: ignore[attr-defined]
    if event_time > provider_time:
        reasons.append(_reason("event-time-after-provider", "feed", "RED", evidence))
    if provider_time > received_time:
        reasons.append(_reason("provider-time-after-receipt", "feed", "RED", evidence))
    if received_time > available_time:
        reasons.append(
            _reason("receipt-time-after-availability", "feed", "RED", evidence)
        )
    if (
        event_time > evaluation_time_utc
        or provider_time > evaluation_time_utc
        or received_time > evaluation_time_utc
        or available_time > evaluation_time_utc
    ):
        reasons.append(_reason("event-time-after-evaluation", "feed", "RED", evidence))
    if received_time >= event_time and received_time - event_time > clock_limit_ns:
        reasons.append(_reason("clock-drift-excessive", "feed", "RED", evidence))
    if available_time >= event_time and available_time - event_time > delay_limit_ns:
        reasons.append(_reason("feed-delayed", "feed", "RED", evidence))


def _evaluate_quote_values(
    reasons: list[SentinelReason],
    observation: object,
    evidence: tuple[str, ...],
) -> None:
    bid = observation.bid  # type: ignore[attr-defined]
    ask = observation.ask  # type: ignore[attr-defined]
    bid_size = observation.bid_size  # type: ignore[attr-defined]
    ask_size = observation.ask_size  # type: ignore[attr-defined]
    if bid is None or ask is None:
        reasons.append(_reason("quote-price-missing", "feed", "RED", evidence))
    else:
        if bid <= ZERO or ask <= ZERO:
            reasons.append(_reason("quote-price-nonpositive", "feed", "RED", evidence))
        if bid > ask:
            reasons.append(_reason("quote-crossed", "feed", "RED", evidence))
        elif bid == ask:
            reasons.append(_reason("quote-locked", "feed", "RED", evidence))
    if bid_size is None or ask_size is None:
        reasons.append(_reason("quote-size-missing", "feed", "RED", evidence))
    elif bid_size <= ZERO or ask_size <= ZERO:
        reasons.append(_reason("quote-size-nonpositive", "feed", "RED", evidence))


def _evaluate_entitlement(
    request: SentinelEvaluationRequest,
    requirement: DependencyRequirement,
    signal: EntitlementDependencySignal,
) -> _EvaluationParts:
    reasons: list[SentinelReason] = []
    evidence = _merge_evidence(
        requirement.evidence_refs,
        signal.evidence_refs,
    )
    _check_signal_identity(
        reasons,
        requirement,
        signal.source,
        signal.source_time_utc,
        signal.evaluation_time_utc,
        request.evaluation_time_utc,
        evidence,
    )
    source_matches = [
        record for record in signal.registry.records if record.source == signal.source
    ]
    matches = [
        record
        for record in source_matches
        if record.entitlement_policy == requirement.entitlement_policy
    ]
    if not matches and source_matches:
        reasons.append(
            _reason(
                "entitlement-policy-mismatch",
                "entitlement",
                "RED",
                evidence,
                "registry policy does not match the configured source policy",
            )
        )
        return _parts(
            requirement,
            signal.source_time_utc,
            signal.evaluation_time_utc,
            {},
            reasons,
            evidence,
            signal.model_dump_json(),
        )
    if not matches:
        reasons.append(
            _reason("entitlement-missing", "entitlement", "UNKNOWN", evidence)
        )
        return _parts(
            requirement,
            signal.source_time_utc,
            signal.evaluation_time_utc,
            {},
            reasons,
            evidence,
            signal.model_dump_json(),
        )
    entitlement = matches[0]
    evidence = _merge_evidence(evidence, entitlement.evidence_refs)
    watermark = {"entitlement-reviewed": entitlement.reviewed_at_utc}
    if entitlement.entitlement_policy != requirement.entitlement_policy:
        reasons.append(
            _reason("entitlement-policy-mismatch", "entitlement", "RED", evidence)
        )
    if entitlement.data_classification != requirement.data_classification:
        reasons.append(
            _reason(
                "entitlement-classification-mismatch",
                "entitlement",
                "RED",
                evidence,
            )
        )
    if signal.evaluation_time_utc < entitlement.reviewed_at_utc:
        reasons.append(
            _reason("entitlement-not-effective", "entitlement", "RED", evidence)
        )
    if signal.evaluation_time_utc >= entitlement.expires_at_utc:
        reasons.append(_reason("entitlement-expired", "entitlement", "RED", evidence))
    if entitlement.verification_status not in {"verified", "owner-confirmed"}:
        reasons.append(
            _reason("entitlement-unverified", "entitlement", "RED", evidence)
        )
    if (
        entitlement.data_classification == "raw-opra"
        and entitlement.verification_status != "verified"
    ):
        reasons.append(
            _reason(
                "entitlement-raw-opra-unverified",
                "entitlement",
                "RED",
                evidence,
            )
        )
    if requirement.required_right == "storage":
        right = entitlement.storage_right
        allowed = entitlement.allows_storage(signal.evaluation_time_utc)
    else:
        right = entitlement.display_right
        allowed = entitlement.allows_display(signal.evaluation_time_utc)
    if right == "unknown":
        reasons.append(
            _reason("entitlement-right-unknown", "entitlement", "RED", evidence)
        )
    elif right != "allowed" or not allowed:
        reasons.append(_reason("entitlement-revoked", "entitlement", "RED", evidence))
    if entitlement.delivery_mode == "delayed":
        reasons.append(
            _reason(
                "entitlement-delayed",
                "entitlement",
                "AMBER",
                evidence,
                f"provider delay seconds: {entitlement.delay_seconds}",
            )
        )
    elif entitlement.delivery_mode == "mixed":
        reasons.append(
            _reason(
                "entitlement-delayed",
                "entitlement",
                "AMBER",
                evidence,
                "mixed delivery includes delayed instruments",
            )
        )
    return _parts(
        requirement,
        signal.source_time_utc,
        signal.evaluation_time_utc,
        watermark,
        reasons,
        evidence,
        entitlement.model_dump_json(),
    )


def _evaluate_session(
    request: SentinelEvaluationRequest,
    requirement: DependencyRequirement,
    signal: SessionDependencySignal,
) -> _EvaluationParts:
    reasons: list[SentinelReason] = []
    evidence = _merge_evidence(
        requirement.evidence_refs,
        signal.evidence_refs,
    )
    _check_signal_identity(
        reasons,
        requirement,
        signal.source,
        signal.source_time_utc,
        signal.evaluation_time_utc,
        request.evaluation_time_utc,
        evidence,
    )
    if (
        requirement.canonical_symbol is not None
        and signal.canonical_symbol != requirement.canonical_symbol
    ):
        reasons.append(_reason("session-symbol-mismatch", "session", "RED", evidence))
    if signal.session_state == "unknown":
        reasons.append(
            _reason(
                signal.detail_reason or "session-state-unknown",
                "session",
                "UNKNOWN",
                evidence,
            )
        )
    elif signal.session_state == "error":
        reasons.append(
            _reason(
                signal.detail_reason or "session-registry-error",
                "session",
                "UNKNOWN",
                evidence,
            )
        )
    elif signal.session_state == "halted":
        reasons.append(_reason("trading-halt-active", "session", "RED", evidence))
    elif signal.session_state == "closed":
        reasons.append(_reason("session-closed", "session", "RED", evidence))
    elif signal.session_kind not in requirement.allowed_open_sessions:
        reasons.append(_reason("session-kind-not-allowed", "session", "RED", evidence))
    if signal.source_watermark is None:
        reasons.append(
            _reason("registry-watermark-missing", "session", "UNKNOWN", evidence)
        )
    return _parts(
        requirement,
        signal.source_time_utc,
        signal.evaluation_time_utc,
        _watermarks("registry", signal.source_watermark),
        reasons,
        evidence,
        signal.model_dump_json(),
    )


def _evaluate_storage(
    request: SentinelEvaluationRequest,
    requirement: DependencyRequirement,
    signal: StorageDependencySignal,
) -> _EvaluationParts:
    reasons: list[SentinelReason] = []
    evidence = _merge_evidence(
        requirement.evidence_refs,
        signal.evidence_refs,
    )
    _check_signal_identity(
        reasons,
        requirement,
        signal.source,
        signal.source_time_utc,
        signal.evaluation_time_utc,
        request.evaluation_time_utc,
        evidence,
    )
    if signal.recovery.recovered_time_utc > request.evaluation_time_utc:
        reasons.append(
            _reason("recovery-time-after-evaluation", "storage", "RED", evidence)
        )
    for issue in signal.recovery.issues:
        reasons.append(
            _reason(
                f"storage-recovery-{issue.issue_kind.replace('_', '-')}",
                "storage",
                "RED",
                evidence,
                issue.detail,
            )
        )
    if signal.disk_accessible is None:
        reasons.append(_reason("disk-access-unknown", "storage", "UNKNOWN", evidence))
    elif not signal.disk_accessible:
        reasons.append(_reason("disk-inaccessible", "storage", "RED", evidence))
    if signal.disk_writable is None:
        reasons.append(
            _reason("disk-writeability-unknown", "storage", "UNKNOWN", evidence)
        )
    elif not signal.disk_writable:
        reasons.append(_reason("disk-not-writable", "storage", "RED", evidence))
    if signal.disk_free_bytes is None:
        reasons.append(
            _reason("disk-free-space-unknown", "storage", "UNKNOWN", evidence)
        )
    elif (
        signal.disk_free_bytes
        < request.configuration.thresholds.minimum_disk_free_bytes
    ):
        reasons.append(_reason("disk-free-space-low", "storage", "RED", evidence))
    if signal.queue_operational is None:
        reasons.append(_reason("queue-health-unknown", "storage", "UNKNOWN", evidence))
    elif not signal.queue_operational:
        reasons.append(_reason("queue-unhealthy", "storage", "RED", evidence))
    if signal.queue_depth is None:
        reasons.append(_reason("queue-depth-unknown", "storage", "UNKNOWN", evidence))
    elif signal.queue_depth > request.configuration.thresholds.queue_depth_limit:
        reasons.append(_reason("queue-depth-excessive", "storage", "RED", evidence))
    if (
        requirement.expected_watermark is None
        or requirement.expected_watermark_source is None
    ):
        reasons.append(
            _reason("storage-watermark-unknown", "storage", "UNKNOWN", evidence)
        )
    elif signal.source_watermark != requirement.expected_watermark:
        reasons.append(
            _reason("storage-watermark-mismatch", "storage", "RED", evidence)
        )
    return _parts(
        requirement,
        signal.source_time_utc,
        signal.evaluation_time_utc,
        _watermarks(
            requirement.expected_watermark_source or "storage",
            signal.source_watermark,
        ),
        reasons,
        evidence,
        signal.model_dump_json(),
    )


def _check_signal_identity(
    reasons: list[SentinelReason],
    requirement: DependencyRequirement,
    source: str,
    source_time_utc: int,
    signal_evaluation_time_utc: int,
    request_evaluation_time_utc: int,
    evidence: tuple[str, ...],
) -> None:
    if source != requirement.source:
        reasons.append(
            _reason("dependency-source-mismatch", "configuration", "RED", evidence)
        )
    if signal_evaluation_time_utc != request_evaluation_time_utc:
        reasons.append(
            _reason(
                "evaluation-time-mismatch",
                "configuration",
                "RED",
                evidence,
            )
        )
    if source_time_utc > request_evaluation_time_utc:
        reasons.append(
            _reason(
                "source-time-after-evaluation",
                "configuration",
                "RED",
                evidence,
                f"reported source time {source_time_utc} follows evaluation",
            )
        )


def _usable_previous(
    previous: DependencyHealth | None,
    requirement: DependencyRequirement,
    request: SentinelEvaluationRequest,
    evaluation_time_utc: int,
    continuity_window_ns: int,
) -> DependencyHealth | None:
    if previous is None:
        return None
    if (
        previous.dependency_id != requirement.dependency_id
        or previous.kind != requirement.kind
        or previous.source != requirement.source
        or previous.evaluation_id == request.evaluation_id
        or previous.configuration_id != request.configuration.configuration_id
        or previous.code_version != request.code_version
        or (
            previous.status == "AMBER"
            and previous.certainty_multiplier
            != request.configuration.amber_certainty_multiplier
        )
        or previous.evaluation_time_utc >= evaluation_time_utc
        or evaluation_time_utc - previous.evaluation_time_utc > continuity_window_ns
        or previous.continuity_token
        != _dependency_continuity_token(
            previous,
            requirement,
        )
    ):
        return None
    return previous


def _apply_recovery_gate(
    parts: _EvaluationParts,
    previous: DependencyHealth | None,
    evidence: RecoveryEvidence | None,
    evaluation_time_utc: int,
    heartbeat_timeout_ns: int,
) -> _EvaluationParts:
    entitlement_changed = (
        parts.requirement.kind == "entitlement"
        and previous is not None
        and previous.dependency_fingerprint != parts.fingerprint
    )
    requires_proof = (
        previous is None or previous.status in {"RED", "UNKNOWN"} or entitlement_changed
    )
    if not requires_proof:
        return parts
    if parts.status in {"RED", "UNKNOWN"}:
        return parts
    failures = _recovery_failures(
        parts,
        previous,
        evidence,
        evaluation_time_utc,
        heartbeat_timeout_ns,
    )
    reasons = list(parts.reasons)
    if failures:
        reason_codes = ", ".join(failures)
        reasons.append(
            _reason(
                "recovery-proof-incomplete",
                "recovery",
                "RED",
                parts.evidence_refs,
                reason_codes,
            )
        )
        return _EvaluationParts(
            requirement=parts.requirement,
            status="RED",
            source_time_utc=parts.source_time_utc,
            evaluation_time_utc=parts.evaluation_time_utc,
            watermarks=parts.watermarks,
            reasons=_without_green_reasons(tuple(reasons)),
            evidence_refs=_merge_evidence(
                parts.evidence_refs,
                _recovery_evidence_refs(evidence),
            ),
            fingerprint=parts.fingerprint,
        )
    recovery_refs = _recovery_evidence_refs(evidence)
    reasons.append(
        _reason(
            "recovery-proof-complete",
            "recovery",
            "GREEN",
            recovery_refs,
            "reconnect, baseline, reconciliation, and watermark proofs match",
        )
    )
    return _EvaluationParts(
        requirement=parts.requirement,
        status=parts.status,
        source_time_utc=parts.source_time_utc,
        evaluation_time_utc=parts.evaluation_time_utc,
        watermarks=parts.watermarks,
        reasons=_without_green_reasons(tuple(reasons)),
        evidence_refs=_merge_evidence(parts.evidence_refs, recovery_refs),
        fingerprint=parts.fingerprint,
    )


def _recovery_failures(
    parts: _EvaluationParts,
    previous: DependencyHealth | None,
    evidence: RecoveryEvidence | None,
    evaluation_time_utc: int,
    heartbeat_timeout_ns: int,
) -> tuple[str, ...]:
    if evidence is None:
        return ("missing-recovery-evidence",)
    failures: list[str] = []
    reconnect = evidence.reconnect_time_utc
    if (
        reconnect is None
        or (previous is not None and reconnect < previous.evaluation_time_utc)
        or reconnect > evaluation_time_utc
        or evaluation_time_utc - reconnect > heartbeat_timeout_ns
        or not evidence.reconnect_evidence_refs
    ):
        failures.append("reconnect-signal")
    if (
        evidence.baseline_kind is None
        or not evidence.baseline_verified
        or not evidence.baseline_evidence_refs
    ):
        failures.append("verified-backfill-or-baseline")
    observed = evidence.observed_watermark
    expected = evidence.expected_watermark
    if (
        not evidence.reconciliation_complete
        or not evidence.reconciliation_evidence_refs
        or evidence.reconciliation_fingerprint is None
        or evidence.reconciliation_fingerprint
        != compute_recovery_fingerprint(
            evidence.dependency_id,
            "reconciliation",
            observed,
            parts.fingerprint,
        )
    ):
        failures.append("reconciliation-proof")
    if (
        observed is None
        or expected is None
        or observed != expected
        or not parts.watermarks
        or observed not in parts.watermarks.values()
        or not evidence.watermark_evidence_refs
        or evidence.watermark_fingerprint is None
        or evidence.watermark_fingerprint
        != compute_recovery_fingerprint(
            evidence.dependency_id,
            "watermark",
            observed,
            parts.fingerprint,
        )
    ):
        failures.append("watermark-match")
    return tuple(failures)


def _recovery_evidence_refs(
    evidence: RecoveryEvidence | None,
) -> tuple[str, ...]:
    if evidence is None:
        return ()
    return _merge_evidence(
        evidence.reconnect_evidence_refs,
        evidence.baseline_evidence_refs,
        evidence.reconciliation_evidence_refs,
        evidence.watermark_evidence_refs,
    )


def _health_from_parts(
    parts: _EvaluationParts,
    request: SentinelEvaluationRequest,
) -> DependencyHealth:
    effective: Literal["GREEN", "AMBER", "RED"] = (
        "RED" if parts.status == "UNKNOWN" else parts.status
    )
    if effective == "GREEN":
        action = "ALLOW"
        certainty = ONE
    elif effective == "AMBER":
        action = "LIMIT"
        certainty = request.configuration.amber_certainty_multiplier
    else:
        action = "SUPPRESS"
        certainty = ZERO
    limitations = tuple(
        sorted(
            {
                reason.reason_code
                for reason in parts.reasons
                if reason.status in {"AMBER", "RED", "UNKNOWN"}
            }
        )
    )
    source_time_utc = min(parts.source_time_utc, parts.evaluation_time_utc)
    health = DependencyHealth.model_construct(
        schema_version="1.0.0",
        evaluation_id=request.evaluation_id,
        configuration_id=request.configuration.configuration_id,
        code_version=request.code_version,
        dependency_id=parts.requirement.dependency_id,
        kind=parts.requirement.kind,
        source=parts.requirement.source,
        status=parts.status,
        effective_status=effective,
        action=action,
        suppress_new_advice=effective == "RED",
        certainty_multiplier=certainty,
        dependency_fingerprint=parts.fingerprint,
        source_time_utc=source_time_utc,
        evaluation_time_utc=parts.evaluation_time_utc,
        source_watermarks=parts.watermarks,
        reason_codes=parts.reasons,
        limitations=limitations,
        evidence_refs=parts.evidence_refs,
        continuity_token="0" * 64,
    )
    health = health.model_copy(
        update={
            "continuity_token": _dependency_continuity_token(
                health,
                parts.requirement,
            )
        }
    )
    return DependencyHealth.model_validate(health.model_dump())


def _aggregate_gate(
    request: SentinelEvaluationRequest,
    health: tuple[DependencyHealth, ...],
) -> SentinelGate:
    statuses = {item.status for item in health}
    if "UNKNOWN" in statuses:
        status: SentinelStatus = "UNKNOWN"
    elif "RED" in statuses:
        status = "RED"
    elif "AMBER" in statuses:
        status = "AMBER"
    else:
        status = "GREEN"
    effective: Literal["GREEN", "AMBER", "RED"] = (
        "RED" if status == "UNKNOWN" else status
    )
    analysis_permitted = effective in {"GREEN", "AMBER"}
    certainty = ZERO
    if effective == "GREEN":
        certainty = ONE
    elif effective == "AMBER":
        certainty = request.configuration.amber_certainty_multiplier
    codes = tuple(
        sorted({limitation for item in health for limitation in item.limitations})
    )
    evidence = tuple(
        sorted({reference for item in health for reference in item.evidence_refs})
    )
    return SentinelGate(
        schema_version="1.0.0",
        status=status,
        effective_status=effective,
        analysis_permitted=analysis_permitted,
        new_advice_suppressed=not analysis_permitted,
        certainty_multiplier=certainty,
        limitation_codes=codes,
        evidence_refs=evidence,
    )


def _parts(
    requirement: DependencyRequirement,
    source_time_utc: int,
    evaluation_time_utc: int,
    watermarks: dict[str, int],
    reasons: list[SentinelReason],
    evidence: tuple[str, ...],
    fingerprint_input: str,
) -> _EvaluationParts:
    if not reasons:
        reasons.append(
            _reason(
                "dependency-healthy",
                _category(requirement.kind),
                "GREEN",
                evidence,
            )
        )
    status = max(
        (reason.status for reason in reasons),
        key=lambda item: _STATUS_RANK[item],
    )
    return _EvaluationParts(
        requirement=requirement,
        status=status,
        source_time_utc=source_time_utc,
        evaluation_time_utc=evaluation_time_utc,
        watermarks=watermarks,
        reasons=tuple(reasons),
        evidence_refs=evidence,
        fingerprint=_fingerprint(fingerprint_input),
    )


def _reason(
    code: str,
    category: Literal[
        "feed",
        "entitlement",
        "session",
        "storage",
        "recovery",
        "configuration",
    ],
    status: SentinelStatus,
    evidence_refs: tuple[str, ...],
    detail: str | None = None,
) -> SentinelReason:
    return SentinelReason(
        schema_version="1.0.0",
        reason_code=code,
        category=category,
        status=status,
        evidence_refs=evidence_refs,
        detail=detail,
    )


def _watermarks(label: str, value: int | None) -> dict[str, int]:
    return {} if value is None else {label: value}


def _category(kind: str) -> Literal["feed", "entitlement", "session", "storage"]:
    if kind == "provider-feed":
        return "feed"
    return kind  # type: ignore[return-value]


def _merge_evidence(*groups: tuple[str, ...]) -> tuple[str, ...]:
    return tuple(sorted({item for group in groups for item in group}))


def _reason_codes(reasons: tuple[SentinelReason, ...]) -> tuple[str, ...]:
    return tuple(dict.fromkeys(reason.reason_code for reason in reasons))


def _fingerprint(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()


def compute_recovery_fingerprint(
    dependency_id: str,
    purpose: Literal["reconciliation", "watermark"],
    watermark: int | None,
    dependency_fingerprint: str,
) -> str:
    """Bind one recovery proof to a dependency state and source watermark."""
    return hashlib.sha256(
        f"{purpose}:{dependency_id}:{watermark}:{dependency_fingerprint}".encode()
    ).hexdigest()


def _dependency_continuity_token(
    health: DependencyHealth,
    requirement: DependencyRequirement,
) -> str:
    requirement_fingerprint = _fingerprint(requirement.model_dump_json())
    provenance = (
        f"{health.evaluation_id}:{health.configuration_id}:{health.code_version}:"
        f"{health.dependency_id}:{health.kind}:{health.source}:{health.status}:"
        f"{health.effective_status}:{health.action}:{health.suppress_new_advice}:"
        f"{health.certainty_multiplier}:{health.dependency_fingerprint}:"
        f"{health.source_time_utc}:{health.evaluation_time_utc}:"
        f"{sorted(health.source_watermarks.items())!s}:"
        f"{requirement_fingerprint}"
    )
    return hashlib.sha256(provenance.encode()).hexdigest()


def rebind_dependency_continuity(
    health: DependencyHealth,
    previous_requirement: DependencyRequirement,
    current_requirement: DependencyRequirement,
) -> DependencyHealth:
    """Rebind health to an otherwise-identical operational watermark value."""
    if (
        health.dependency_id != previous_requirement.dependency_id
        or health.kind != previous_requirement.kind
        or health.source != previous_requirement.source
    ):
        raise ValueError(
            "dependency health identity does not match its prior requirement"
        )
    if previous_requirement.dependency_id != current_requirement.dependency_id:
        raise ValueError("dependency requirement ID changed")
    if previous_requirement.model_dump(exclude={"expected_watermark"}) != (
        current_requirement.model_dump(exclude={"expected_watermark"})
    ):
        raise ValueError(
            "dependency continuity cannot cross a non-watermark requirement change"
        )
    if health.continuity_token != _dependency_continuity_token(
        health,
        previous_requirement,
    ):
        raise ValueError("previous dependency health continuity token is invalid")
    return health.model_copy(
        update={
            "continuity_token": _dependency_continuity_token(
                health,
                current_requirement,
            )
        }
    )


def validate_dependency_continuity(
    health: DependencyHealth,
    requirement: DependencyRequirement,
) -> None:
    """Validate strict health identity and continuity against its requirement."""
    if (
        health.dependency_id != requirement.dependency_id
        or health.kind != requirement.kind
        or health.source != requirement.source
    ):
        raise ValueError("dependency health identity does not match requirement")
    if requirement.expected_watermark_source is not None and health.status not in {
        "RED",
        "UNKNOWN",
    }:
        if (
            requirement.expected_watermark is None
            or health.source_watermarks.get(requirement.expected_watermark_source)
            != requirement.expected_watermark
        ):
            raise ValueError(
                "dependency health source watermark does not match requirement"
            )
    if health.continuity_token != _dependency_continuity_token(
        health,
        requirement,
    ):
        raise ValueError("dependency health continuity token is invalid")


def _without_green_reasons(
    reasons: tuple[SentinelReason, ...],
) -> tuple[SentinelReason, ...]:
    if any(reason.status != "GREEN" for reason in reasons):
        return tuple(reason for reason in reasons if reason.status != "GREEN")
    return reasons
