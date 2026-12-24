"""Verified source issuer and mandatory consumer retain all analysis gates."""

import pytest
from test_spx_live_canonical import bar
from test_spx_live_canonical import runtime as runtime
from test_spx_startup_evidence import evidence_inputs

from ceres_contracts.contracts import MarketEvent
from ceres_feed_moomoo.commit_guard import CanonicalCommitGuard
from ceres_feed_moomoo.models import FeedError
from ceres_feed_moomoo.startup_evidence import capture_startup_evidence


def green(record):
    event = MarketEvent.model_validate_json(record.payload_json)
    return record.model_copy(
        update={
            "payload_json": event.model_copy(
                update={"quality_state": "green"}
            ).model_dump_json()
        }
    )


@pytest.mark.parametrize("guard", [None, CanonicalCommitGuard()])
def test_bare_green_refuses_before_canonical_root(runtime, guard):
    sink, store, holder, _ = runtime
    sink.commit_guard = guard
    forged = green(sink._bar_record(holder[0], bar()))
    with pytest.raises(FeedError, match="commit-assessment-required"):
        sink._commit((forged,), holder[0])
    assert not sink.root.exists() and store.frame() is None


def test_real_unknown_readback_is_not_itself_a_commit_assessment(runtime, tmp_path):
    sink, store, policy, clock, quality, records, raw = evidence_inputs(runtime)
    proof = capture_startup_evidence(
        tmp_path / "isolated", records, raw, policy, quality, lambda: clock[0]
    )
    proof.require(policy, quality, clock[0])
    sink.commit_guard = CanonicalCommitGuard()
    with pytest.raises(FeedError, match="commit-assessment-required"):
        sink._commit(tuple(green(r) for r in records), policy)
    assert not sink.root.exists() and store.frame() is None
    assert sink.commit_guard._failed


def test_caller_cannot_supply_registry_or_fake_guard(runtime):
    with pytest.raises(TypeError):
        CanonicalCommitGuard(_issued={"arbitrary": "references"})
    sink, _, holder, _ = runtime

    class FakeGuard:
        def require_committable(self, *args):
            pytest.fail("untrusted guard invoked")

    sink.commit_guard = FakeGuard()
    with pytest.raises(FeedError, match="commit-assessment-required"):
        sink._commit((green(sink._bar_record(holder[0], bar())),), holder[0])
    assert not sink.root.exists()


def test_failed_guard_cannot_restart_with_references(runtime):
    sink, _, holder, _ = runtime
    guard = CanonicalCommitGuard()
    sink.commit_guard = guard
    record = green(sink._bar_record(holder[0], bar()))
    for _ in range(2):
        with pytest.raises(FeedError, match="commit-assessment-required"):
            guard.require_committable((record,), holder[0], sink.clock())
    assert guard._failed and not sink.root.exists()


def test_constructed_copied_and_cross_runtime_assessments_are_not_issued(
    runtime, tmp_path
):
    from dataclasses import replace

    from ceres_feed_moomoo.commit_guard import _CommitAssessment
    from ceres_feed_moomoo.source_quality import policy_digest

    sink, _, policy, clock, quality, records, raw = evidence_inputs(runtime)
    proof = capture_startup_evidence(
        tmp_path / "isolated", records, raw, policy, quality, lambda: clock[0]
    )
    forged = green(records[0])
    first = CanonicalCommitGuard()
    constructed = _CommitAssessment(
        forged,
        records[0],
        records[0],
        quality,
        proof,
        policy_digest(policy),
        first._authority,
    )
    for assessment in (
        constructed,
        replace(constructed),
        replace(constructed, policy_sha256="0" * 64),
    ):
        guard = CanonicalCommitGuard()
        guard._issued[forged.record_id] = assessment
        sink.commit_guard = guard
        with pytest.raises(FeedError, match="commit-assessment-required"):
            sink._commit((forged,), policy)
        assert not sink.root.exists()


def test_real_verified_source_assessment_can_commit_without_granting_analysis(
    runtime, tmp_path
):
    from ceres_feed_moomoo.canonical_admission import later_availability

    sink, store, policy, clock, quality, records, raw = evidence_inputs(runtime)
    proof = capture_startup_evidence(
        tmp_path / "isolated", records, raw, policy, quality, lambda: clock[0]
    )
    guard = CanonicalCommitGuard()
    sink.commit_guard = guard
    candidates = tuple(later_availability(r, clock[0]) for r in records)
    assessed = guard.assess_verified(proof, quality, candidates, raw, policy, clock[0])
    assert all(
        MarketEvent.model_validate_json(r.payload_json).quality_state == "green"
        for r in assessed
    )
    assert all(
        MarketEvent.model_validate_json(r.payload_json).quality_state == "unknown"
        for r in proof.records
    )
    sink._commit(assessed[:-1], policy)
    sink._commit(assessed[-1:], policy)
    assert sink.root.exists() and store.frame() is None
    with pytest.raises(FeedError, match="sentinel-or-replay-refused"):
        sink._admit(assessed[:-1], "bar", policy, clock[0])


@pytest.mark.parametrize(
    "fault",
    [
        "copied-proof",
        "tampered-body",
        "partial-startup",
        "future-availability",
        "unknown-rights",
        "corrupt-capture",
        "wrong-sequence",
    ],
)
def test_source_issuer_and_consumer_reject_invalid_boundaries(runtime, tmp_path, fault):
    from dataclasses import replace

    from ceres_feed_moomoo.canonical_admission import later_availability

    sink, _, policy, clock, quality, records, raw = evidence_inputs(runtime)
    proof = capture_startup_evidence(
        tmp_path / "isolated", records, raw, policy, quality, lambda: clock[0]
    )
    guard = CanonicalCommitGuard()
    sink.commit_guard = guard
    candidates = tuple(later_availability(r, clock[0]) for r in records)
    if fault == "copied-proof":
        proof = replace(proof)
    if fault == "tampered-body":
        candidates = (
            candidates[0].model_copy(update={"correlation_id": "changed"}),
            *candidates[1:],
        )
    if fault == "partial-startup":
        candidates = candidates[1:]
        raw = {r.record_id: raw[r.record_id] for r in candidates}
    if fault == "future-availability":
        candidates = (later_availability(candidates[0], clock[0] + 1), *candidates[1:])
    if fault == "unknown-rights":
        row = policy.entitlement().model_copy(update={"storage_right": "unknown"})
        policy = replace(
            policy,
            entitlements=policy.entitlements.model_copy(update={"records": (row,)}),
        )
    if fault == "corrupt-capture":
        next(proof.reader.layout.root.rglob("*.parquet")).write_bytes(
            b"synthetic corrupt capture"
        )
    if fault == "wrong-sequence":
        first = candidates[0]
        event = MarketEvent.model_validate_json(first.payload_json).model_copy(
            update={"sequence_number": 99}
        )
        candidates = (
            first.model_copy(
                update={"sequence_number": 99, "payload_json": event.model_dump_json()}
            ),
            *candidates[1:],
        )
    with pytest.raises((FeedError, PermissionError, ValueError)):
        assessed = guard.assess_verified(
            proof, quality, candidates, raw, policy, clock[0]
        )
        sink._commit(assessed[:-1], policy)
    assert guard._failed and not sink.root.exists()
