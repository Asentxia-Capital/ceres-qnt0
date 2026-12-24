"""UNKNOWN-only staging proves storage facts, never live admission."""

from dataclasses import replace

import pytest
from test_spx_live_canonical import runtime as runtime
from test_spx_live_canonical import tick
from test_spx_source_quality import reconcile, setup_quality

from ceres_contracts import ParquetSegmentStorage
from ceres_contracts.contracts import MarketEvent
from ceres_feed_moomoo.models import FeedError
from ceres_feed_moomoo.startup_evidence import (
    capture_startup_evidence,
    verify_startup_evidence,
)


def evidence_inputs(runtime):
    sink, store, holder, clock = runtime
    q, _, mono, history = setup_quality()
    policy = holder[0]
    _, now = reconcile(q, policy, mono, history)
    clock[0] = now
    records = []
    raw = {}
    for bar in history:
        rec = sink._bar_record(policy, bar)
        sink._bar_seq += 1
        records.append(rec)
        raw[rec.record_id] = bar.source_fields
    sample = tick(now)
    from ceres_features.models import IndexLevelObservation

    rid = f"event:moomoo-spx-{now}"
    body = IndexLevelObservation(
        record_id=rid, revision=0, canonical_symbol="SPX", level=sample.price
    )
    rec = sink._record(policy, "index-level", body, sample.raw, now, now, 1, rid)
    records.append(rec)
    raw[rid] = sample.raw
    return sink, store, policy, clock, q, tuple(records), raw


def test_actual_readback_preserves_unknown_and_cannot_commit_canonical(
    runtime, tmp_path
):
    sink, store, p, clock, q, records, raw = evidence_inputs(runtime)
    result = capture_startup_evidence(
        tmp_path / "staging-only", records, raw, p, q, lambda: clock[0]
    )
    result.require(p, q, clock[0])
    assert result.reader.layout.root.name == "startup-evidence"
    assert all(
        MarketEvent.model_validate_json(r.payload_json).quality_state == "unknown"
        for r in result.records
    )
    assert not sink.root.exists() and store.frame() is None
    with pytest.raises(FeedError, match="source-quality-unverified"):
        sink._commit(records, p)
    assert not sink.root.exists()
    with pytest.raises(FeedError, match="already-exists"):
        capture_startup_evidence(
            tmp_path / "staging-only", records, raw, p, q, lambda: clock[0]
        )


def test_corrupt_staged_bytes_invalidate_receipt(runtime, tmp_path):
    sink, store, p, clock, q, records, raw = evidence_inputs(runtime)
    result = capture_startup_evidence(
        tmp_path / "isolated", records, raw, p, q, lambda: clock[0]
    )
    next(result.reader.layout.root.rglob("*.parquet")).write_bytes(
        b"synthetic corrupt segment"
    )
    with pytest.raises(FeedError, match="evidence-corrupt"):
        result.require(p, q, clock[0])
    assert store.frame() is None and not sink.root.exists()


def test_extra_window_record_or_missing_input_refuses(runtime, tmp_path):
    sink, _, p, clock, q, records, raw = evidence_inputs(runtime)
    result = capture_startup_evidence(
        tmp_path / "isolated", records, raw, p, q, lambda: clock[0]
    )
    extra = records[-1].model_copy(
        update={"record_id": "event:unexpected", "sequence_number": 2}
    )
    event = MarketEvent.model_validate_json(extra.payload_json).model_copy(
        update={"event_id": extra.record_id, "sequence_number": 2}
    )
    extra = extra.model_copy(update={"payload_json": event.model_dump_json()})
    with ParquetSegmentStorage(result.reader.layout.root) as storage:
        storage.write_segment((extra,), p.entitlements, clock[0])
    with pytest.raises(FeedError, match="evidence-corrupt"):
        result.require(p, q, clock[0])
    with pytest.raises(FeedError, match="readback-mismatch"):
        verify_startup_evidence(result.reader, records, p, q, lambda: clock[0])
    with pytest.raises(FeedError, match="scope-mismatch"):
        verify_startup_evidence(result.reader, records[1:], p, q, lambda: clock[0])


def test_proof_completion_is_not_backdated(runtime, tmp_path):
    _, _, p, clock, q, records, raw = evidence_inputs(runtime)
    calls = [clock[0]]

    def time_source():
        calls[0] += 1
        return calls[0]

    result = capture_startup_evidence(
        tmp_path / "isolated", records, raw, p, q, time_source
    )
    assert result.verified_at > result.input_cutoff >= records[-1].available_time_utc
    with pytest.raises(FeedError, match="not-yet-available"):
        result.require_available(records[-1], result.verified_at)
    event = MarketEvent.model_validate_json(records[-1].payload_json).model_copy(
        update={"available_time_utc": result.verified_at}
    )
    later = records[-1].model_copy(
        update={
            "available_time_utc": result.verified_at,
            "payload_json": event.model_dump_json(),
        }
    )
    result.require_available(later, result.verified_at)


def test_profile_policy_seal_and_green_substitutions_refuse(runtime, tmp_path):
    _, _, p, clock, q, records, raw = evidence_inputs(runtime)
    result = capture_startup_evidence(
        tmp_path / "isolated", records, raw, p, q, lambda: clock[0]
    )
    with pytest.raises(FeedError, match="evidence-invalid"):
        replace(result, _seal=object()).require(p, q, clock[0])
    q2, _, _, _ = setup_quality()
    with pytest.raises(FeedError):
        result.require(p, q2, clock[0])
    changed = replace(
        p,
        permission=p.permission.model_copy(
            update={"evidence_refs": ("synthetic:other-session",)}
        ),
    )
    with pytest.raises(FeedError):
        result.require(changed, q, clock[0])
    green = records[-1].model_copy(
        update={
            "payload_json": MarketEvent.model_validate_json(records[-1].payload_json)
            .model_copy(update={"quality_state": "green"})
            .model_dump_json()
        }
    )
    with pytest.raises(FeedError, match="must-remain-unknown"):
        capture_startup_evidence(
            tmp_path / "other", (*records[:-1], green), raw, p, q, lambda: clock[0]
        )


@pytest.mark.parametrize(
    "field", ["verified_at", "input_cutoff", "windows", "records", "evidence_ref"]
)
def test_modified_issued_receipt_is_not_a_valid_proof(runtime, tmp_path, field):
    _, _, p, clock, q, records, raw = evidence_inputs(runtime)
    proof = capture_startup_evidence(
        tmp_path / "isolated", records, raw, p, q, lambda: clock[0]
    )
    values = {
        "verified_at": proof.verified_at - 1,
        "input_cutoff": proof.input_cutoff - 1,
        "windows": (),
        "records": records[1:],
        "evidence_ref": "made-up",
    }
    changed = replace(proof, **{field: values[field]})
    with pytest.raises(FeedError, match="evidence-invalid"):
        changed.require(p, q, clock[0])


def test_same_clock_quote_substitution_and_conflicting_decision_refuse(
    runtime, tmp_path
):
    from ceres_contracts.storage_contracts import value_body_digest
    from ceres_features.models import IndexLevelObservation

    _, _, p, clock, q, records, raw = evidence_inputs(runtime)
    original = records[-1]
    body = IndexLevelObservation.model_validate_json(
        original.value_body_json
    ).model_copy(update={"level": "5902.75"})
    text = body.model_dump_json()
    forged = original.model_copy(
        update={"value_body_json": text, "value_body_sha256": value_body_digest(text)}
    )
    changed_raw = {
        **raw,
        original.record_id: {**raw[original.record_id], "last_price": "5902.75"},
    }
    with pytest.raises(FeedError, match="startup-quote-mismatch"):
        capture_startup_evidence(
            tmp_path / "other",
            (*records[:-1], forged),
            changed_raw,
            p,
            q,
            lambda: clock[0],
        )
    assert not (tmp_path / "other").exists()


def test_caller_list_mutation_cannot_change_issued_record_tuple(runtime, tmp_path):
    _, _, p, clock, q, records, raw = evidence_inputs(runtime)
    mutable = list(records)
    proof = capture_startup_evidence(
        tmp_path / "isolated", mutable, raw, p, q, lambda: clock[0]
    )
    mutable.clear()
    assert proof.records == records and isinstance(proof.records, tuple)
    proof.require(p, q, clock[0])
