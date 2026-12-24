"""Mandatory consumer of exact-record canonical assessments.

Only issued, actually read-back UNKNOWN capture can initialize the source
assessment authority. Every assessment is exact-record and instance bound;
Sentinel recovery, replay and final publication remain separate required gates.
"""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass, field

from ceres_contracts.contracts import MarketEvent
from ceres_contracts.storage_contracts import StorageRecord

from .models import FeedError
from .source_quality import SpxSourceQuality, digest, policy_digest, tick_digest
from .startup_evidence import StartupEvidence
from .streaming import FIVE_MINUTES, NY

_ASSESSED = {}


@dataclass(frozen=True)
class _CommitAssessment:
    record: StorageRecord
    candidate: StorageRecord
    validated: StorageRecord
    quality: SpxSourceQuality
    evidence: StartupEvidence
    policy_sha256: str
    _authority: object | None = field(default=None, repr=False)
    source_values_sha256: str = ""


@dataclass
class CanonicalCommitGuard:
    _authority: object = field(default_factory=object, init=False, repr=False)
    _issued: dict[str, _CommitAssessment] = field(
        default_factory=dict, init=False, repr=False
    )
    _failed: bool = field(default=False, init=False, repr=False)
    _committed: dict = field(default_factory=dict, init=False, repr=False)
    _pending: tuple = field(default=(), init=False, repr=False)
    _evidence: StartupEvidence | None = field(default=None, init=False, repr=False)
    _quality: SpxSourceQuality | None = field(default=None, init=False, repr=False)

    def fail(self):
        self._failed = True

    def require_committable(self, records, policy, now):
        try:
            if self._failed or not records:
                raise FeedError("stream-commit-assessment-required")
            records = tuple(records)
            if self._pending and self._pending != records:
                raise FeedError("stream-commit-assessment-in-flight")
            latest = dict(self._committed)
            for record in records:
                assessment = self._issued.get(record.record_id)
                if (
                    type(assessment) is not _CommitAssessment
                    or _ASSESSED.get(id(assessment)) is not assessment
                    or assessment._authority is not self._authority
                    or assessment.record != record
                    or assessment.policy_sha256 != policy_digest(policy)
                ):
                    raise FeedError("stream-commit-assessment-required")
                if (
                    type(assessment.evidence) is not StartupEvidence
                    or type(assessment.quality) is not SpxSourceQuality
                ):
                    raise FeedError("stream-commit-assessment-invalid")
                assessment.evidence.require(policy, assessment.quality, now)
                assessment.quality.require_decision(
                    assessment.validated, digest(assessment.validated), policy, now
                )
                old = MarketEvent.model_validate_json(assessment.candidate.payload_json)
                final = MarketEvent.model_validate_json(record.payload_json)
                if (
                    old.quality_state != "unknown"
                    or final.quality_state != "green"
                    or old.model_dump(exclude={"quality_state"})
                    != final.model_dump(exclude={"quality_state"})
                    or assessment.candidate.model_dump(exclude={"payload_json"})
                    != record.model_dump(exclude={"payload_json"})
                ):
                    raise FeedError("stream-commit-assessment-invalid")
                captured = {r.record_id for r in assessment.evidence.records}
                if record.record_id in captured:
                    source_record = next(
                        r
                        for r in assessment.evidence.records
                        if r.record_id == record.record_id
                    )
                    if assessment.validated != source_record:
                        raise FeedError("stream-commit-source-assessment-mismatch")
                    assessment.evidence.require_available(assessment.candidate, now)
                elif assessment.candidate != assessment.validated:
                    raise FeedError("stream-commit-assessment-invalid")
                prior = latest.get(record.record_type)
                expected = 1 if prior is None else prior.sequence_number + 1
                if record.sequence_number != expected or (
                    prior is not None
                    and (
                        record.event_time_utc <= prior.event_time_utc
                        or record.available_time_utc < prior.available_time_utc
                    )
                ):
                    raise FeedError("stream-commit-adapter-continuity-invalid")
                if record.record_type == "bar" and prior is not None:
                    day = (
                        dt.datetime.fromtimestamp(record.event_time_utc / 1e9, dt.UTC)
                        .astimezone(NY)
                        .date()
                    )
                    old_day = (
                        dt.datetime.fromtimestamp(prior.event_time_utc / 1e9, dt.UTC)
                        .astimezone(NY)
                        .date()
                    )
                    if day == old_day:
                        expected_end = prior.event_time_utc + FIVE_MINUTES
                    else:
                        old_session = policy.session(old_day, now)
                        session = policy.session(day, now)
                        if (
                            session is None
                            or old_session is None
                            or prior.event_time_utc != old_session.closes
                        ):
                            raise FeedError("stream-commit-bar-continuity-invalid")
                        expected_end = session.opens + FIVE_MINUTES
                    if record.event_time_utc != expected_end:
                        raise FeedError("stream-commit-bar-continuity-invalid")
                latest[record.record_type] = record
            for kind in {r.record_type for r in records}:
                if kind not in self._committed:
                    assessment = self._issued[records[0].record_id]
                    expected_ids = {
                        r.record_id
                        for r in assessment.evidence.records
                        if r.record_type == kind
                    }
                    if {
                        r.record_id for r in records if r.record_type == kind
                    } != expected_ids:
                        raise FeedError("stream-commit-startup-set-incomplete")
            self._pending = records
        except BaseException:
            self.fail()
            raise

    def confirm_committed(self, records):
        records = tuple(records)
        if self._failed or not self._pending or records != self._pending:
            self.fail()
            raise FeedError("stream-commit-confirmation-invalid")
        for record in records:
            self._committed[record.record_type] = record
        self._pending = ()

    def assess_verified(self, evidence, quality, candidates, raw_fields, policy, now):
        """The sole source-assessment issuer; no boolean/quality override input.

        Requires the independently verified storage-only boundary BEFORE any
        assessment can enter either of the commit consumer's private registries.
        This source-integrity result alone still cannot admit analysis.
        """
        try:
            if (
                self._failed
                or type(evidence) is not StartupEvidence
                or type(quality) is not SpxSourceQuality
            ):
                raise FeedError("stream-verified-source-assessment-required")
            evidence.require(policy, quality, now)
            if self._evidence is None:
                self._evidence, self._quality = evidence, quality
            elif self._evidence is not evidence or self._quality is not quality:
                raise FeedError("stream-source-assessment-baseline-replacement")
            candidates = tuple(candidates)
            if (
                not candidates
                or len(candidates) > 1001
                or len({r.record_id for r in candidates}) != len(candidates)
                or set(raw_fields) != {r.record_id for r in candidates}
            ):
                raise FeedError("stream-source-assessment-candidates-invalid")
            captured = {r.record_id: r for r in evidence.records}
            if not self._issued and set(captured) != {r.record_id for r in candidates}:
                raise FeedError("stream-source-assessment-startup-incomplete")
            issued = []
            for candidate in candidates:
                if candidate.record_id in self._issued:
                    raise FeedError("stream-source-assessment-duplicate")
                if candidate.record_id in captured:
                    evidence.require_available(candidate, now)
                    validated = captured[candidate.record_id]
                else:
                    validated = candidate
                decision = quality.validate_record(
                    validated, raw_fields[candidate.record_id], policy, now
                )
                quality.require_decision(validated, decision, policy, now)
                event = MarketEvent.model_validate_json(candidate.payload_json)
                if (
                    event.quality_state != "unknown"
                    or candidate.available_time_utc > now
                    or candidate.available_time_utc < evidence.verified_at
                ):
                    raise FeedError("stream-source-assessment-candidate-invalid")
                # A reviewed, exact source-integrity decision. Neither this bit
                # nor its receipt substitutes for recovery/Sentinel/replay.
                final = candidate.model_copy(
                    update={
                        "payload_json": event.model_copy(
                            update={"quality_state": "green"}
                        ).model_dump_json()
                    }
                )
                assessment = _CommitAssessment(
                    final,
                    candidate,
                    validated,
                    quality,
                    evidence,
                    policy_digest(policy),
                    self._authority,
                    source_values_digest(validated, raw_fields[candidate.record_id]),
                )
                issued.append(assessment)
            evidence.require(policy, quality, now)
            if len(_ASSESSED) + len(issued) > 22000:
                raise FeedError("stream-source-assessment-bound")
            for assessment in issued:
                _ASSESSED[id(assessment)] = assessment
                self._issued[assessment.record.record_id] = assessment
            return tuple(assessment.record for assessment in issued)
        except BaseException:
            self.fail()
            raise

    def issued_assessment(self, record, policy, now):
        if self._failed:
            raise FeedError("stream-commit-assessment-required")
        assessment = self._issued.get(record.record_id)
        if (
            type(assessment) is not _CommitAssessment
            or _ASSESSED.get(id(assessment)) is not assessment
            or assessment._authority is not self._authority
            or assessment.record != record
            or assessment.policy_sha256 != policy_digest(policy)
        ):
            self.fail()
            raise FeedError("stream-commit-assessment-required")
        assessment.evidence.require(policy, assessment.quality, now)
        assessment.quality.require_decision(
            assessment.validated, digest(assessment.validated), policy, now
        )
        return assessment


def source_values_digest(record, raw):
    if record.record_type == "index-level":
        from ceres_features.models import IndexLevelObservation

        from .streaming import SpxTick

        body = IndexLevelObservation.model_validate_json(record.value_body_json)
        return tick_digest(
            SpxTick(record.event_time_utc, record.received_time_utc, body.level, raw)
        )
    return digest(record)
