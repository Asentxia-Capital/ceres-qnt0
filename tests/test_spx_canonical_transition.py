"""Full transition uses synthetic SDK observations, rights and clocks only."""

from types import SimpleNamespace

import pytest
from test_spx_live_canonical import runtime as runtime
from test_spx_startup_evidence import evidence_inputs

from ceres_bridge.spx_stream import DeskVolatility
from ceres_contracts.contracts import MarketEvent
from ceres_features.desk_structure import DeskFreshValue
from ceres_feed_moomoo.canonical_admission import (
    SpxCanonicalAdmission,
    later_availability,
)
from ceres_feed_moomoo.commit_guard import CanonicalCommitGuard
from ceres_feed_moomoo.models import FeedError
from ceres_feed_moomoo.startup_evidence import capture_startup_evidence


def transition(runtime, tmp_path):
    sink, store, policy, clock, quality, records, raw = evidence_inputs(runtime)
    factory = sink.sentinel_factory
    factory.quote_configuration = factory.quote_configuration.model_copy(
        update={
            "required_dependencies": tuple(
                req.model_copy(
                    update={
                        "expected_watermark_source": "adapter",
                        "expected_watermark": 1,
                    }
                )
                if req.kind == "provider-feed"
                else req
                for req in factory.quote_configuration.required_dependencies
            )
        }
    )
    guard = CanonicalCommitGuard()
    sink.commit_guard = guard
    admission = SpxCanonicalAdmission(
        quality,
        guard,
        factory,
        sink.replay.code_version,
        sink.authority,
        lambda: clock[0],
    )
    proof = capture_startup_evidence(
        tmp_path / "captured-only", records, raw, policy, quality, lambda: clock[0]
    )
    clock[0] += 1
    candidates = tuple(later_availability(r, clock[0]) for r in records)
    assessed = guard.assess_verified(proof, quality, candidates, raw, policy, clock[0])
    admission.prepare_requests(assessed, raw, policy)
    return sink, store, policy, clock, quality, proof, assessed, raw, admission


def test_actual_source_boundary_recovery_replay_and_bridge(runtime, tmp_path):
    sink, store, p, clock, q, proof, records, raw, admission = transition(
        runtime, tmp_path
    )
    sink._commit(records[:-1], p)
    sink._commit(records[-1:], p)
    bars = sink._admit(records[:-1], "bar", p, clock[0])
    quote = sink._admit(records[-1:], "index-level", p, clock[0])[-1]
    from ceres_contracts import DuckDBHistoryReader, StorageLayout

    store.publish_verified_spx_stream(
        spot=quote,
        spot_record=records[-1],
        committed_bars=bars,
        bar_records=records[:-1],
        reader=DuckDBHistoryReader(StorageLayout(sink.root)),
        evidence_cutoff_utc=clock[0],
    )
    assert (
        len(bars) == 6
        and quote.sentinel_status == "GREEN"
        and store.frame() is not None
    )
    published = store.view_snapshot_v2().snapshot.spx_state.payload
    desk = published.levels.desk
    assert desk.or30 is not None and desk.or60 is None
    assert desk.bar_end_utc == str(bars[-1].body.end_time_utc)
    assert desk.daily_sma5 is None and desk.rsi14 is None
    assert all(
        MarketEvent.model_validate_json(r.payload_json).quality_state == "unknown"
        for r in proof.records
    )
    assert all(r.available_time_utc >= proof.verified_at for r in records)
    assert all(
        request.previous_health == () for _, request in admission._requests.values()
    )
    assert published.desk_volatility is None
    envelope, entitlements, purpose_policy = store.view_snapshot_v2_bound()
    section = envelope.snapshot.spx_state
    volatility = DeskVolatility(
        evidence_cutoff_utc=str(clock[0]),
        records_sha256="9" * 64,
        sources=("synthetic",),
        vix1d_vix=DeskFreshValue(value="0.8", fresh_until_utc=str(clock[0])),
    )
    carrying = section.model_copy(
        update={
            "payload": section.payload.model_copy(
                update={"desk_volatility": volatility}
            )
        }
    )
    pre_built = envelope.model_copy(
        update={
            "snapshot": envelope.snapshot.model_copy(update={"spx_state": carrying})
        }
    )
    clock[0] += 1
    assert (
        store.check_v2_envelope(
            pre_built,
            last_sent_revision=-1,
            expected_entitlements=entitlements,
            expected_policy=purpose_policy,
        )
        == "retry"
    )
    assert store.view_snapshot_v2().snapshot.spx_state.status == "ok"


def test_recovery_proofs_are_bound_and_cannot_be_replaced_by_references(
    runtime, tmp_path
):
    sink, _, p, clock, _, _, records, _, admission = transition(runtime, tmp_path)
    first, request = admission._requests[records[0].record_id]
    assert request.recovery_evidence and all(
        proof.reconciliation_fingerprint and proof.watermark_fingerprint
        for proof in request.recovery_evidence
    )
    admission._requests[first.record_id] = (
        first,
        request.model_copy(update={"recovery_evidence": ()}),
    )
    sink._commit(records[:-1], p)
    with pytest.raises(FeedError, match="sentinel-or-replay-refused"):
        sink._admit(records[:-1], "bar", p, clock[0])


def test_changed_quote_book_after_source_assessment_refuses(runtime, tmp_path):
    # Build the actual source boundary first; cached later replay cannot replace
    # the books used by the source assessment with caller-supplied observations.
    sink, _, p, clock, _, _, records, raw, admission = transition(runtime, tmp_path)
    rec = records[-1]
    changed = {**raw, rec.record_id: {**raw[rec.record_id], "bid_size": "100"}}
    admission._requests.pop(rec.record_id)
    admission._planned["index-level"] = 0
    with pytest.raises(FeedError, match="source-values-mismatch"):
        admission.prepare_requests((rec,), changed, p)
    assert admission._failed and sink.commit_guard._failed


def test_corrupted_captured_provenance_refuses_before_canonical_write(
    runtime, tmp_path
):
    sink, store, p, clock, _, proof, records, _, _ = transition(runtime, tmp_path)
    next(proof.reader.layout.root.rglob("*.parquet")).write_bytes(
        b"synthetic corrupt capture"
    )
    with pytest.raises(FeedError):
        sink._commit(records[:-1], p)
    assert not sink.root.exists() and store.frame() is None


def test_mismatched_replay_record_cannot_borrow_cached_recovery(runtime, tmp_path):
    sink, _, p, clock, _, _, records, _, admission = transition(runtime, tmp_path)
    rec = records[0].model_copy(update={"sequence_number": 99})
    context = SimpleNamespace(
        storage_record=rec, code_version=sink.replay.code_version, registry=p.registry
    )
    with pytest.raises(FeedError, match="replay-assessment-binding-mismatch"):
        admission.replay_request(context)
    assert admission._failed
