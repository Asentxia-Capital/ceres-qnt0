"""Causal UNKNOWN candidates for the verified canonical admission boundary."""

from __future__ import annotations

from dataclasses import dataclass, field

from ceres_contracts.contracts import Bar, MarketEvent
from ceres_contracts.storage_contracts import value_body_digest
from ceres_replay.models import canonical_payload_bytes
from ceres_sentinel import compute_recovery_fingerprint, evaluate_sentinel
from ceres_sentinel.models import RecoveryEvidence

from .commit_guard import CanonicalCommitGuard, source_values_digest
from .models import FeedError
from .source_quality import digest, policy_digest


def later_availability(record, available):
    if available < record.available_time_utc:
        raise FeedError("stream-canonical-availability-regressed")
    event = MarketEvent.model_validate_json(record.payload_json)
    if event.quality_state != "unknown":
        raise FeedError("stream-canonical-candidate-must-be-unknown")
    update = {
        "available_time_utc": available,
        "payload_json": event.model_copy(
            update={"available_time_utc": available}
        ).model_dump_json(),
    }
    if record.record_type == "bar":
        body = Bar.model_validate_json(record.value_body_json).model_copy(
            update={"available_time_utc": available}
        )
        text = canonical_payload_bytes(body.model_dump(mode="json")).decode()
        update.update(value_body_json=text, value_body_sha256=value_body_digest(text))
    return record.model_copy(update=update)


@dataclass
class SpxCanonicalAdmission:
    quality: object
    guard: CanonicalCommitGuard
    factory: object
    code_version: str
    authority: object
    clock: object
    _requests: dict = field(default_factory=dict, init=False, repr=False)
    _planned: dict = field(default_factory=dict, init=False, repr=False)
    _config: str = field(default="", init=False, repr=False)
    _failed: bool = field(default=False, init=False, repr=False)

    def __post_init__(self):
        if (
            self.factory.recovery_evidence
            or self.factory._admission is not None
            or type(self.guard) is not CanonicalCommitGuard
        ):
            raise FeedError("stream-external-recovery-authority-forbidden")
        for config in (
            self.factory.bar_configuration,
            self.factory.quote_configuration,
        ):
            for req in config.required_dependencies:
                if req.kind == "provider-feed" and (
                    req.source != "moomoo"
                    or req.canonical_symbol != "SPX"
                    or req.expected_source_symbols != ("US..SPX",)
                    or req.expected_watermark_source != "adapter"
                    or req.expected_watermark != 1
                ):
                    raise FeedError("stream-adapter-baseline-review-required")
                if req.kind == "entitlement" and (
                    req.source != "moomoo"
                    or req.required_right != "storage"
                    or req.data_classification != "normalized"
                ):
                    raise FeedError("stream-recovery-entitlement-scope-invalid")
                if req.kind == "session" and (
                    req.source != "registry"
                    or req.canonical_symbol != "SPX"
                    or req.allowed_open_sessions != ("rth",)
                ):
                    raise FeedError("stream-recovery-session-scope-invalid")
        self._config = self._configuration()
        self.factory._admission = self

    def _configuration(self):
        return (
            digest(self.factory.bar_configuration)
            + digest(self.factory.quote_configuration)
            + digest(self.quality.review)
        )

    def fail(self):
        self._failed = True
        self.guard.fail()

    def require(self, policy, now):
        if (
            self._failed
            or self.guard._failed
            or self._config != self._configuration()
            or self.factory.entitlements != policy.entitlements
            or self.factory.recovery_evidence
        ):
            self.fail()
            raise FeedError("stream-canonical-runtime-restart-required")
        self.quality.require(policy, now)
        if self.guard._evidence is not None:
            self.guard._evidence.require(policy, self.quality, now)

    def prepare_requests(self, records, raw_fields, policy):
        try:
            self.require(policy, self.clock())
            for rec in records:
                assessment = self.guard.issued_assessment(rec, policy, self.clock())
                if (
                    assessment.quality is not self.quality
                    or assessment.source_values_sha256
                    != source_values_digest(
                        assessment.validated, raw_fields[rec.record_id]
                    )
                ):
                    raise FeedError("stream-recovery-source-values-mismatch")
                expected = self._planned.get(rec.record_type, 0) + 1
                if rec.sequence_number != expected or rec.record_id in self._requests:
                    raise FeedError("stream-recovery-adapter-plan-mismatch")
                self.factory.observe_record(rec, raw_fields[rec.record_id])
                evidence = assessment.evidence
                refs = (
                    evidence.evidence_ref,
                    evidence.startup_receipt.receipt_id,
                    *self.quality.review.evidence_refs,
                )
                request = self.factory.request(
                    rec, self.code_version, policy.registry, refs, expected
                )
                if any(r.record_id == rec.record_id for r in evidence.records):
                    request = self._initial_proofs(request, assessment, policy)
                self._requests[rec.record_id] = (rec, request)
                self._planned[rec.record_type] = expected
            self.require(policy, self.clock())
        except BaseException:
            self.fail()
            raise

    def _initial_proofs(self, request, assessment, policy):
        rec = assessment.record
        evidence = assessment.evidence
        # These are actual opaque guard/readback receipts, never booleans or
        # reference strings accepted from operator configuration.
        self.guard.issued_assessment(rec, policy, self.clock())
        evidence.require_available(assessment.candidate, self.clock())
        initial = evaluate_sentinel(request)
        requirements = {
            r.dependency_id: r for r in request.configuration.required_dependencies
        }
        proofs = []
        for health in initial.dependency_health:
            reasons = {
                r.reason_code for r in health.reason_codes if r.status != "GREEN"
            }
            if reasons != {"recovery-proof-incomplete"}:
                raise FeedError("stream-startup-dependency-not-reconciled")
            req = requirements[health.dependency_id]
            if req.kind == "provider-feed":
                expected = self._planned.get(rec.record_type, 0) + 1
                watermark = health.source_watermarks.get("adapter")
            elif req.kind == "entitlement":
                expected = policy.entitlement().reviewed_at_utc
                watermark = health.source_watermarks.get("entitlement-reviewed")
            else:
                instrument = policy.registry.select_instrument(
                    "SPX", rec.available_time_utc
                )
                expected = instrument.effective_from_utc
                series = instrument.document.session_calendar_series
                if series:
                    expected = max(
                        expected,
                        policy.registry.select_calendar(
                            series, rec.available_time_utc
                        ).effective_from_utc,
                    )
                watermark = health.source_watermarks.get("registry")
            if expected is None or watermark != expected:
                raise FeedError("stream-startup-watermark-mismatch")
            verified = evidence.verified_at <= rec.available_time_utc
            reconciled = evidence.policy_sha256 == policy_digest(
                policy
            ) and evidence.startup_receipt is self.quality.receipt(policy, self.clock())
            refs = (evidence.evidence_ref, evidence.startup_receipt.receipt_id)
            proofs.append(
                RecoveryEvidence(
                    schema_version="1.0.0",
                    dependency_id=health.dependency_id,
                    reconnect_time_utc=evidence.startup_receipt.completed_at,
                    reconnect_evidence_refs=refs,
                    baseline_kind="verified-backfill"
                    if rec.record_type == "bar"
                    else "explicit-system-baseline",
                    baseline_verified=verified,
                    baseline_evidence_refs=refs,
                    reconciliation_complete=reconciled,
                    reconciliation_evidence_refs=refs,
                    reconciliation_fingerprint=compute_recovery_fingerprint(
                        health.dependency_id,
                        "reconciliation",
                        watermark,
                        health.dependency_fingerprint,
                    ),
                    observed_watermark=watermark,
                    expected_watermark=expected,
                    watermark_evidence_refs=refs,
                    watermark_fingerprint=compute_recovery_fingerprint(
                        health.dependency_id,
                        "watermark",
                        watermark,
                        health.dependency_fingerprint,
                    ),
                )
            )
        request = request.model_copy(
            update={"recovery_evidence": tuple(proofs), "previous_health": ()}
        )
        if evaluate_sentinel(request).gate.status != "GREEN":
            raise FeedError("stream-startup-recovery-refused")
        return request

    def replay_request(self, context):
        try:
            policy = self.authority()
            self.require(policy, self.clock())
            item = self._requests.get(context.storage_record.record_id)
            if (
                item is None
                or item[0] != context.storage_record
                or context.code_version != self.code_version
                or context.registry is not policy.registry
            ):
                raise FeedError("stream-replay-assessment-binding-mismatch")
            self.guard.issued_assessment(context.storage_record, policy, self.clock())
            # ReplayEngine installs and validates its own prior dependency health.
            return item[1]
        except BaseException:
            self.fail()
            raise
