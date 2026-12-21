from __future__ import annotations

import datetime as dt
import hashlib
import json
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, initialize, rule
from pydantic import ValidationError

import ceres_replay.engine as replay_engine_module
import ceres_sentinel.service as sentinel_service
from ceres_contracts import (
    DuckDBHistoryReader,
    EntitlementRegistry,
    LedgerRecord,
    MarketEvent,
    ParquetSegmentStorage,
    ProviderEntitlement,
    ProviderTimestampContract,
    SqliteStorage,
    StorageLayout,
    StorageRecord,
)
from ceres_contracts.schema import SCHEMA_PATH
from ceres_registry import load_registry
from ceres_registry.timeutil import local_to_utc_ns
from ceres_replay import (
    ReplayCheckpointAuthenticator,
    ReplayCheckpointError,
    ReplayCheckpointStore,
    ReplayEngine,
    ReplayEvaluationContext,
    SyntheticReplayAuthorization,
    canonical_model_bytes,
)
from ceres_replay.models import canonical_payload_bytes
from ceres_sentinel import (
    DependencyHealth,
    DependencyRequirement,
    FeedDependencySignal,
    FeedObservation,
    RecoveryEvidence,
    SentinelConfiguration,
    SentinelEvaluationRequest,
    SentinelThresholds,
    compute_recovery_fingerprint,
    session_signal,
)

P1_REPLAY_01 = pytest.mark.__getattr__("P1-REPLAY-01")
P1_REPLAY_02 = pytest.mark.__getattr__("P1-REPLAY-02")
P1_REPLAY_03 = pytest.mark.__getattr__("P1-REPLAY-03")
P1_REPLAY_04 = pytest.mark.__getattr__("P1-REPLAY-04")
P1_REPLAY_05 = pytest.mark.__getattr__("P1-REPLAY-05")
P1_REPLAY_06 = pytest.mark.__getattr__("P1-REPLAY-06")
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


@P1_REPLAY_01
def test_available_time_ordering_classifies_duplicate_out_of_order_and_late() -> None:
    on_time = storage_record(2, sequence=2)
    late = storage_record(
        1,
        sequence=1,
        event_time_utc=BASE + 10,
        available_time_utc=BASE + 30,
    )
    result = run_records((late, on_time, on_time))
    dispositions = result.state.dispositions

    assert any("late-arrival" in item.classifications for item in dispositions)
    assert any("out-of-order" in item.classifications for item in dispositions)
    assert any("duplicate" in item.classifications for item in dispositions)
    assert result.state.source_watermarks == {
        "synthetic-provider": on_time.available_time_utc
    }
    watermarks = [item.source_watermark for item in dispositions]
    assert watermarks == sorted(watermarks)


@P1_REPLAY_01
def test_sequence_data_gap_and_correction_are_explicit() -> None:
    original = storage_record(1, sequence=1, record_id="event:corrected")
    gap = storage_record(3, sequence=3)
    correction = storage_record(
        4,
        sequence=4,
        revision=1,
        record_id="event:corrected",
    )
    result = run_records((original, gap, correction))

    gap_item = next(item for item in result.state.dispositions if item.gap_start == 2)
    corrected = next(
        item
        for item in result.state.dispositions
        if "correction" in item.classifications
    )
    assert {"sequence-gap", "data-gap"} <= set(gap_item.classifications)
    assert gap_item.gap_end == 2
    assert corrected.snapshot is not None
    assert result.state.active_event_ids == (
        "event:3-0",
        "event:corrected",
    )
    assert gap_item.snapshot.missing_data_state == "partial"


@P1_REPLAY_01
def test_valid_late_correction_applies_at_available_time_boundary() -> None:
    original = storage_record(1, sequence=1, record_id="event:corrected")
    later = storage_record(2, sequence=2)
    correction = storage_record(
        3,
        sequence=3,
        revision=1,
        record_id="event:corrected",
        event_time_utc=original.event_time_utc,
        available_time_utc=later.available_time_utc + 20,
    )
    probe = storage_record(
        4,
        sequence=4,
        event_time_utc=original.event_time_utc + 5,
        available_time_utc=correction.available_time_utc + 10,
    )
    result = run_records((original, later, correction, probe))
    corrected = next(
        item
        for item in result.state.dispositions
        if item.storage_record.revision == 1
        and item.storage_record.record_id == "event:corrected"
    )
    probed = result.state.dispositions[-1]

    assert "accepted" in corrected.classifications
    assert "correction" in corrected.classifications
    assert "late-arrival" in corrected.classifications
    assert corrected.snapshot is not None
    assert corrected.event is not None
    assert corrected.event.event_time_utc == original.event_time_utc
    assert "late-arrival" in probed.classifications
    assert "accepted" not in probed.classifications
    assert probed.snapshot is None
    assert result.state.source_watermarks == {
        "synthetic-provider": correction.available_time_utc
    }

    conflicting = storage_record(
        5,
        sequence=5,
        revision=1,
        record_id="event:corrected",
        event_time_utc=original.event_time_utc - 1,
        available_time_utc=later.available_time_utc + 20,
    )
    conflicted = run_records((original, later, conflicting)).state.dispositions[-1]
    assert "late-arrival" in conflicted.classifications
    assert "accepted" not in conflicted.classifications
    assert conflicted.snapshot is None

    non_correction = storage_record(
        6,
        sequence=6,
        event_time_utc=original.event_time_utc,
        available_time_utc=later.available_time_utc + 20,
    )
    ignored = run_records((original, later, non_correction)).state.dispositions[-1]
    assert "late-arrival" in ignored.classifications
    assert "correction" not in ignored.classifications
    assert ignored.snapshot is None


@P1_REPLAY_01
@pytest.mark.parametrize("stale_revision", [1, 2])
def test_equal_or_lower_revision_never_advances_replay_state(
    stale_revision: int,
) -> None:
    current = storage_record(
        1,
        sequence=1,
        revision=2,
        record_id="event:revisioned",
    )
    stale = storage_record(
        2,
        sequence=3,
        revision=stale_revision,
        record_id="event:revisioned",
    )
    result = run_records((current, stale))

    assert "invalid" in result.state.dispositions[-1].classifications
    assert "sequence-gap" in result.state.dispositions[-1].classifications
    assert result.state.last_sequence_by_source["synthetic-provider"] == 1
    assert result.state.active_event_ids == ("event:revisioned",)


@P1_REPLAY_01
def test_sentinel_green_amber_red_and_unknown_are_gated() -> None:
    green = storage_record(1, sequence=1)
    amber = storage_record(2, sequence=3)
    red = storage_record(3, sequence=4, quality="red")
    unknown = storage_record(4, sequence=5, quality="unknown")
    result = run_records((green, amber, red, unknown))
    unknown_result = run_records((unknown,), factory=unknown_factory)

    assert result.state.dispositions[0].analysis_permitted is True
    assert result.state.dispositions[0].certainty_multiplier == 1
    assert result.state.dispositions[1].certainty_multiplier == 0.5
    assert result.state.dispositions[2].analysis_permitted is False
    assert result.state.dispositions[2].snapshot.quality_state == "red"
    assert unknown_result.state.dispositions[0].snapshot.quality_state == "unknown"
    assert unknown_result.state.dispositions[0].analysis_permitted is False


@P1_REPLAY_01
def test_red_health_is_carried_and_stays_suppressed_without_recovery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen_previous_health: list[tuple[object, ...]] = []
    evaluate_sentinel = replay_engine_module.evaluate_sentinel

    def capture(request):
        seen_previous_health.append(request.previous_health)
        return evaluate_sentinel(request)

    monkeypatch.setattr(replay_engine_module, "evaluate_sentinel", capture)

    def no_ongoing_recovery(context: ReplayEvaluationContext):
        request = sentinel_factory(context)
        return request.model_copy(
            update={
                "recovery_evidence": (
                    () if context.order_index else request.recovery_evidence
                )
            }
        )

    red = storage_record(1, sequence=1, quality="red")
    recovered_data = storage_record(2, sequence=2)
    result = run_records(
        (red, recovered_data),
        factory=no_ongoing_recovery,
    )

    assert seen_previous_health[0] == ()
    previous_by_id = {
        health.dependency_id: health for health in seen_previous_health[1]
    }
    assert set(previous_by_id) == {"dependency:feed", "dependency:session"}
    assert previous_by_id["dependency:feed"].status == "RED"
    assert result.state.dispositions[1].analysis_permitted is False
    assert result.state.dispositions[1].snapshot.quality_state == "red"
    assert "recovery-proof-incomplete" in {
        reason.reason_code
        for reason in result.state.dispositions[1]
        .sentinel_evaluation.dependency_health[0]
        .reason_codes
    }


@P1_REPLAY_02
def test_repeated_runs_are_canonical_byte_identical() -> None:
    records = tuple(storage_record(index) for index in range(1, 5))
    first = run_records(records)
    repeated = run_records(records)
    independent = run_records(tuple(records))

    assert canonical_model_bytes(first) == canonical_model_bytes(repeated)
    assert canonical_model_bytes(first) == canonical_model_bytes(independent)
    assert hashlib.sha256(canonical_model_bytes(first)).hexdigest() == (
        hashlib.sha256(canonical_model_bytes(independent)).hexdigest()
    )


@P1_REPLAY_02
def test_shuffled_clean_input_has_identical_canonical_replay_bytes() -> None:
    records = tuple(storage_record(index) for index in range(1, 8))
    shuffled = (
        records[4],
        records[0],
        records[6],
        records[2],
        records[5],
        records[1],
        records[3],
    )

    assert canonical_model_bytes(run_records(records)) == canonical_model_bytes(
        run_records(shuffled)
    )


@P1_REPLAY_03
def test_checkpoint_resume_matches_uninterrupted_bytes(tmp_path: Path) -> None:
    records = tuple(storage_record(index) for index in range(1, 6))
    engine = checkpoint_test_engine()
    uninterrupted = run_records(records, engine=engine)
    prefix = run_records(records, engine=engine, stop_after=3)
    checkpoint = engine.checkpoint(prefix)
    with SqliteStorage(tmp_path / "replay.sqlite3") as storage:
        checkpoint_store = ReplayCheckpointStore(
            storage,
            TEST_CHECKPOINT_AUTHENTICATOR,
        )
        checkpoint_store.save(checkpoint)
        restored = checkpoint_store.load(
            checkpoint.checkpoint_id,
            replay_id=checkpoint.replay_id,
            code_version=CODE_VERSION,
            checkpoint_epoch=0,
            source=checkpoint.source,
            record_type=checkpoint.record_type,
            as_of_utc=checkpoint.as_of_utc,
            run_input_sha256=checkpoint.run_input_sha256,
            segment_manifest_sha256=checkpoint.segment_manifest_sha256,
        )
        resumed = run_records(records, engine=engine, checkpoint=restored)

    assert canonical_model_bytes(resumed) == canonical_model_bytes(uninterrupted)


@P1_REPLAY_03
def test_checkpoint_resume_does_not_reprocess_prefix(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    records = tuple(storage_record(index) for index in range(1, 7))
    engine = checkpoint_test_engine()
    prefix = run_records(records, engine=engine, stop_after=4)
    checkpoint = engine.checkpoint(prefix)
    calls = 0
    evaluate_sentinel = replay_engine_module.evaluate_sentinel

    def count(request):
        nonlocal calls
        calls += 1
        return evaluate_sentinel(request)

    monkeypatch.setattr(replay_engine_module, "evaluate_sentinel", count)
    resumed = run_records(records, engine=engine, checkpoint=checkpoint)

    assert calls == 2
    assert resumed.state.processed_count == 6


@P1_REPLAY_03
def test_checkpoint_rejects_mismatched_seed() -> None:
    records = tuple(storage_record(index) for index in range(1, 4))
    engine = checkpoint_test_engine()
    prefix = run_records(records, engine=engine, seed=7, stop_after=2)
    checkpoint = engine.checkpoint(prefix)

    with pytest.raises(ReplayCheckpointError, match="another run"):
        run_records(
            records,
            engine=engine,
            seed=8,
            checkpoint=checkpoint,
        )


def rehash_checkpoint_after_state_tamper(
    checkpoint,
    mutate_state,
    *,
    authenticate: bool = False,
):
    payload = checkpoint.model_dump(mode="json")
    state_payload = payload["state"]
    mutate_state(state_payload)
    state_bytes = canonical_payload_bytes(state_payload)
    payload["state_sha256"] = hashlib.sha256(state_bytes).hexdigest()
    identity = hashlib.sha256(
        canonical_payload_bytes(
            {
                "checkpoint_epoch": payload["checkpoint_epoch"],
                "replay_id": payload["replay_id"],
                "run_input_sha256": payload["run_input_sha256"],
                "segment_manifest_sha256": payload["segment_manifest_sha256"],
                "seed": payload["seed"],
                "state_sha256": payload["state_sha256"],
            }
        )
    ).hexdigest()
    payload["checkpoint_id"] = f"checkpoint:{identity}"
    authentication = payload.pop("checkpoint_authentication_sha256")
    payload.pop("checkpoint_sha256")
    payload["checkpoint_sha256"] = hashlib.sha256(
        canonical_payload_bytes(payload)
    ).hexdigest()
    if authenticate:
        payload["checkpoint_authentication_sha256"] = (
            TEST_CHECKPOINT_AUTHENTICATOR.authenticate(canonical_payload_bytes(payload))
        )
    else:
        payload["checkpoint_authentication_sha256"] = authentication
    return checkpoint.__class__.model_validate(payload)


@P1_REPLAY_03
@pytest.mark.parametrize("quality", ["red", "unknown"])
def test_checkpoint_rejects_rehashed_suppressed_gate_tamper(
    quality: str,
) -> None:
    records = tuple(storage_record(index, quality=quality) for index in range(1, 4))
    engine = checkpoint_test_engine()
    prefix = run_records(records, engine=engine, stop_after=2)
    checkpoint = engine.checkpoint(prefix)

    def tamper(state):
        disposition = state["dispositions"][-1]
        disposition["analysis_permitted"] = True
        disposition["sentinel_evaluation"]["gate"]["analysis_permitted"] = True
        disposition["sentinel_evaluation"]["gate"]["new_advice_suppressed"] = False
        disposition["sentinel_evaluation"]["gate"]["certainty_multiplier"] = "1"

    forged = rehash_checkpoint_after_state_tamper(
        checkpoint,
        tamper,
        authenticate=True,
    )
    with pytest.raises(
        ReplayCheckpointError,
        match="checkpoint|RED|UNKNOWN|permit",
    ):
        run_records(records, engine=engine, checkpoint=forged)


@P1_REPLAY_03
def test_checkpoint_rejects_missing_dependency_health_even_when_signed() -> None:
    records = tuple(storage_record(index) for index in range(1, 4))
    engine = checkpoint_test_engine()
    checkpoint = engine.checkpoint(run_records(records, engine=engine, stop_after=2))

    def tamper(state):
        state["latest_dependency_health"].pop("dependency:feed")
        state["latest_dependency_requirements"].pop("dependency:feed")

    forged = rehash_checkpoint_after_state_tamper(
        checkpoint,
        tamper,
        authenticate=True,
    )
    with pytest.raises(ReplayCheckpointError, match="checkpoint|dependency"):
        run_records(records, engine=engine, checkpoint=forged)


@P1_REPLAY_03
def test_checkpoint_rejects_authenticated_accepted_to_ignored_tamper() -> None:
    records = tuple(storage_record(index) for index in range(1, 4))
    engine = checkpoint_test_engine()
    checkpoint = engine.checkpoint(run_records(records, engine=engine, stop_after=2))

    def tamper(state):
        disposition = state["dispositions"][-1]
        disposition["classifications"] = ["late-arrival"]
        disposition["event"] = None
        disposition["snapshot"] = None
        disposition["sentinel_evaluation"] = None
        disposition["sentinel_configuration"] = None
        disposition["sentinel_requirements"] = []
        disposition["analysis_permitted"] = False
        disposition["certainty_multiplier"] = "0"
        disposition["reason_codes"] = ["replay-late-arrival"]
        disposition["evidence_refs"] = ["record-sha256:forged"]

    forged = rehash_checkpoint_after_state_tamper(
        checkpoint,
        tamper,
        authenticate=True,
    )
    with pytest.raises(ReplayCheckpointError, match="classification|derived"):
        run_records(records, engine=engine, checkpoint=forged)


@P1_REPLAY_03
def test_checkpoint_rejects_authenticated_ignored_to_accepted_tamper() -> None:
    first = storage_record(1)
    records = (first, first, storage_record(2))
    engine = checkpoint_test_engine()
    checkpoint = engine.checkpoint(run_records(records, engine=engine, stop_after=2))

    def tamper(state):
        accepted = state["dispositions"][0]
        ignored = state["dispositions"][1]
        ignored.update(
            {
                "classifications": list(accepted["classifications"]),
                "event": accepted["event"],
                "snapshot": accepted["snapshot"],
                "sentinel_evaluation": accepted["sentinel_evaluation"],
                "sentinel_configuration": accepted["sentinel_configuration"],
                "sentinel_requirements": accepted["sentinel_requirements"],
                "analysis_permitted": accepted["analysis_permitted"],
                "certainty_multiplier": accepted["certainty_multiplier"],
                "reason_codes": accepted["reason_codes"],
                "evidence_refs": accepted["evidence_refs"],
            }
        )

    forged = rehash_checkpoint_after_state_tamper(
        checkpoint,
        tamper,
        authenticate=True,
    )
    with pytest.raises(ReplayCheckpointError, match="classification|ignored"):
        run_records(records, engine=engine, checkpoint=forged)


@P1_REPLAY_03
def test_checkpoint_rejects_authenticated_mixed_classification_tamper() -> None:
    records = tuple(storage_record(index) for index in range(1, 4))
    engine = checkpoint_test_engine()
    checkpoint = engine.checkpoint(run_records(records, engine=engine, stop_after=2))

    def tamper(state):
        state["dispositions"][-1]["classifications"] = [
            "accepted",
            "late-arrival",
        ]

    forged = rehash_checkpoint_after_state_tamper(
        checkpoint,
        tamper,
        authenticate=True,
    )
    with pytest.raises(ReplayCheckpointError, match="classification|derived"):
        run_records(records, engine=engine, checkpoint=forged)


@P1_REPLAY_03
def test_checkpoint_rejects_authenticated_snapshot_tamper() -> None:
    records = tuple(storage_record(index) for index in range(1, 4))
    engine = checkpoint_test_engine()
    checkpoint = engine.checkpoint(run_records(records, engine=engine, stop_after=2))

    def tamper(state):
        state["dispositions"][-1]["snapshot"]["uncertainty"] = "0.99"
        state["dispositions"][-1]["snapshot"]["actionability"] = (
            "suggestion-owner-manual"
        )
        state["last_snapshot"] = state["dispositions"][-1]["snapshot"]

    forged = rehash_checkpoint_after_state_tamper(
        checkpoint,
        tamper,
        authenticate=True,
    )
    with pytest.raises(ReplayCheckpointError, match="snapshot|derived"):
        run_records(records, engine=engine, checkpoint=forged)


@P1_REPLAY_03
def test_checkpoint_rejects_authenticated_accepted_evidence_tamper() -> None:
    records = tuple(storage_record(index) for index in range(1, 4))
    engine = checkpoint_test_engine()
    checkpoint = engine.checkpoint(run_records(records, engine=engine, stop_after=2))

    def tamper(state):
        state["dispositions"][-1]["reason_codes"] = ["forged-reason"]
        state["dispositions"][-1]["evidence_refs"] = ["forged-evidence"]

    forged = rehash_checkpoint_after_state_tamper(
        checkpoint,
        tamper,
        authenticate=True,
    )
    with pytest.raises(ReplayCheckpointError, match="classification|derived"):
        run_records(records, engine=engine, checkpoint=forged)


@P1_REPLAY_03
def test_checkpoint_rejects_authenticated_continuity_token_tamper() -> None:
    records = tuple(storage_record(index) for index in range(1, 4))
    engine = checkpoint_test_engine()
    checkpoint = engine.checkpoint(run_records(records, engine=engine, stop_after=2))

    def tamper(state):
        for health in state["latest_dependency_health"].values():
            health["continuity_token"] = "0" * 64
        for health in state["dispositions"][-1]["sentinel_evaluation"][
            "dependency_health"
        ]:
            health["continuity_token"] = "0" * 64

    forged = rehash_checkpoint_after_state_tamper(
        checkpoint,
        tamper,
        authenticate=True,
    )
    with pytest.raises(ReplayCheckpointError, match="continuity|checkpoint"):
        run_records(records, engine=engine, checkpoint=forged)


@P1_REPLAY_03
def test_checkpoint_rejects_self_consistent_contradictory_health_watermark() -> None:
    records = tuple(storage_record(index) for index in range(1, 4))
    engine = checkpoint_test_engine()
    checkpoint = engine.checkpoint(run_records(records, engine=engine, stop_after=2))

    def mutate_health(payload, requirement_payload):
        health = DependencyHealth.model_validate(payload)
        health = health.model_copy(update={"source_watermarks": {"provider": 999}})
        requirement = DependencyRequirement.model_validate(requirement_payload)
        with pytest.raises(ValueError, match="watermark"):
            sentinel_service.validate_dependency_continuity(
                health,
                requirement,
            )
        health = health.model_copy(
            update={
                "continuity_token": sentinel_service._dependency_continuity_token(
                    health,
                    requirement,
                )
            }
        )
        payload.clear()
        payload.update(health.model_dump(mode="json"))

    def tamper(state):
        requirement = state["latest_dependency_requirements"]["dependency:feed"]
        mutate_health(
            state["latest_dependency_health"]["dependency:feed"],
            requirement,
        )
        last_evaluation = state["dispositions"][-1]["sentinel_evaluation"]
        for health in last_evaluation["dependency_health"]:
            if health["dependency_id"] == "dependency:feed":
                mutate_health(health, requirement)

    forged = rehash_checkpoint_after_state_tamper(
        checkpoint,
        tamper,
        authenticate=True,
    )
    with pytest.raises(ReplayCheckpointError, match="watermark|continuity"):
        run_records(records, engine=engine, checkpoint=forged)


@P1_REPLAY_03
def test_unhealthy_checkpoint_resumes_without_watermark_equality() -> None:
    def missing_signal_factory(
        context: ReplayEvaluationContext,
    ) -> SentinelEvaluationRequest:
        requirement = DependencyRequirement(
            schema_version="1.0.0",
            dependency_id="dependency:missing-feed",
            kind="provider-feed",
            source=context.event.source,
            canonical_symbol=context.event.canonical_symbol,
            expected_source_symbols=(context.event.source_symbol,),
            expected_watermark_source="provider",
            expected_watermark=1,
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

    records = tuple(storage_record(index) for index in range(1, 3))
    engine = checkpoint_test_engine()
    checkpoint = engine.checkpoint(
        run_records(
            records,
            engine=engine,
            factory=missing_signal_factory,
            stop_after=1,
        )
    )
    resumed = run_records(
        records,
        engine=engine,
        factory=missing_signal_factory,
        checkpoint=checkpoint,
    )
    disposition = resumed.state.dispositions[-1]
    health = disposition.sentinel_evaluation.dependency_health[0]

    assert disposition.analysis_permitted is False
    assert disposition.snapshot.quality_state == "unknown"
    assert health.status == "UNKNOWN"
    assert health.effective_status == "RED"
    assert health.action == "SUPPRESS"
    assert health.suppress_new_advice is True
    assert health.certainty_multiplier == 0
    assert health.source_watermarks == {}


@P1_REPLAY_03
def test_checkpoint_rejects_rehashed_foreign_event_tamper() -> None:
    records = tuple(storage_record(index) for index in range(1, 4))
    engine = checkpoint_test_engine()
    checkpoint = engine.checkpoint(run_records(records, engine=engine, stop_after=2))

    def tamper(state):
        state["active_event_by_record"]["event:foreign"] = "event:foreign"
        state["active_event_ids"] = list(
            sorted([*state["active_event_ids"], "event:foreign"])
        )

    forged = rehash_checkpoint_after_state_tamper(
        checkpoint,
        tamper,
        authenticate=True,
    )
    with pytest.raises(ReplayCheckpointError, match="checkpoint|manifest|active"):
        run_records(records, engine=engine, checkpoint=forged)


@P1_REPLAY_03
def test_checkpoint_rejects_rehashed_watermark_past_cutoff() -> None:
    records = tuple(storage_record(index) for index in range(1, 4))
    engine = checkpoint_test_engine()
    checkpoint = engine.checkpoint(run_records(records, engine=engine, stop_after=2))

    def tamper(state):
        state["source_watermarks"]["synthetic-provider"] = state["as_of_utc"] + 1

    forged = rehash_checkpoint_after_state_tamper(
        checkpoint,
        tamper,
        authenticate=True,
    )
    with pytest.raises(ReplayCheckpointError, match="checkpoint|watermark"):
        run_records(records, engine=engine, checkpoint=forged)


@P1_REPLAY_03
def test_checkpoint_rejects_altered_authenticated_bytes() -> None:
    records = tuple(storage_record(index) for index in range(1, 4))
    engine = checkpoint_test_engine()
    checkpoint = engine.checkpoint(run_records(records, engine=engine, stop_after=2))

    def tamper(state):
        state["source_watermarks"]["synthetic-provider"] += 1

    forged = rehash_checkpoint_after_state_tamper(checkpoint, tamper)
    with pytest.raises(ReplayCheckpointError, match="authentication|another run"):
        run_records(records, engine=engine, checkpoint=forged)


@P1_REPLAY_03
def test_checkpoint_rejects_wrong_authentication_key() -> None:
    records = tuple(storage_record(index) for index in range(1, 4))
    engine = checkpoint_test_engine()
    checkpoint = engine.checkpoint(run_records(records, engine=engine, stop_after=2))
    wrong_engine = ReplayEngine(
        code_version=CODE_VERSION,
        registry=load_registry(),
        checkpoint_authenticator=ReplayCheckpointAuthenticator(
            hashlib.sha256(b"ceres-different-local-key").digest()
        ),
    )

    with pytest.raises(ReplayCheckpointError, match="authentication"):
        run_records(records, engine=wrong_engine, checkpoint=checkpoint)


@P1_REPLAY_03
def test_checkpoint_store_rejects_wrong_authentication_key(
    tmp_path: Path,
) -> None:
    records = tuple(storage_record(index) for index in range(1, 3))
    engine = checkpoint_test_engine()
    checkpoint = engine.checkpoint(run_records(records, engine=engine))
    wrong_authenticator = ReplayCheckpointAuthenticator(
        hashlib.sha256(b"ceres-wrong-ledger-authenticator").digest()
    )
    with SqliteStorage(tmp_path / "checkpoint-auth.sqlite3") as storage:
        store = ReplayCheckpointStore(
            storage,
            TEST_CHECKPOINT_AUTHENTICATOR,
        )
        store.save(checkpoint)
        wrong_store = ReplayCheckpointStore(storage, wrong_authenticator)
        with pytest.raises(ReplayCheckpointError, match="authentication"):
            wrong_store.load(
                checkpoint.checkpoint_id,
                replay_id=checkpoint.replay_id,
                code_version=checkpoint.code_version,
                checkpoint_epoch=checkpoint.checkpoint_epoch,
                source=checkpoint.source,
                record_type=checkpoint.record_type,
                as_of_utc=checkpoint.as_of_utc,
                run_input_sha256=checkpoint.run_input_sha256,
                segment_manifest_sha256=checkpoint.segment_manifest_sha256,
            )


@P1_REPLAY_03
def test_replay_materializes_strict_state_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    records = tuple(storage_record(index) for index in range(1, 101))
    materializations = 0
    original = replay_engine_module._ReplayAccumulator.to_state

    def count_materializations(self):
        nonlocal materializations
        materializations += 1
        return original(self)

    monkeypatch.setattr(
        replay_engine_module._ReplayAccumulator,
        "to_state",
        count_materializations,
    )
    result = run_records(records, as_of_utc=BASE + 2000)

    assert result.state.processed_count == 100
    assert materializations == 1


@P1_REPLAY_03
def test_checkpoint_fails_closed_for_corruption_staleness_and_wrong_epoch(
    tmp_path: Path,
) -> None:
    records = tuple(storage_record(index) for index in range(1, 4))
    engine = checkpoint_test_engine()
    checkpoint = engine.checkpoint(run_records(records, engine=engine, stop_after=2))
    corrupt = checkpoint.model_copy(update={"state_sha256": "0" * 64})
    with pytest.raises(ValidationError):
        corrupt.__class__.model_validate(corrupt.model_dump())
    with SqliteStorage(tmp_path / "replay.sqlite3") as storage:
        store = ReplayCheckpointStore(
            storage,
            TEST_CHECKPOINT_AUTHENTICATOR,
        )
        store.save(checkpoint)
        store.save(checkpoint)
        swapped = LedgerRecord(
            schema_version="1.0.0",
            ledger_kind="scheduler-job",
            record_id="checkpoint:swapped-ledger-key",
            correlation_id=f"correlation-{checkpoint.replay_id}",
            created_time_utc=checkpoint.as_of_utc,
            payload_json=checkpoint.model_dump_json(),
        )
        storage.commit_ledger_entry(swapped)
        with pytest.raises(ReplayCheckpointError, match="ledger key"):
            store.load(
                swapped.record_id,
                replay_id=checkpoint.replay_id,
                code_version=CODE_VERSION,
                checkpoint_epoch=0,
                source=checkpoint.source,
                record_type=checkpoint.record_type,
                as_of_utc=checkpoint.as_of_utc,
                run_input_sha256=checkpoint.run_input_sha256,
                segment_manifest_sha256=checkpoint.segment_manifest_sha256,
            )
        with pytest.raises(ReplayCheckpointError, match="epoch"):
            store.load(
                checkpoint.checkpoint_id,
                replay_id=checkpoint.replay_id,
                code_version=CODE_VERSION,
                checkpoint_epoch=1,
                source=checkpoint.source,
                record_type=checkpoint.record_type,
                as_of_utc=checkpoint.as_of_utc,
                run_input_sha256=checkpoint.run_input_sha256,
                segment_manifest_sha256=checkpoint.segment_manifest_sha256,
            )
        with pytest.raises(ReplayCheckpointError, match="source"):
            store.load(
                checkpoint.checkpoint_id,
                replay_id=checkpoint.replay_id,
                code_version=CODE_VERSION,
                checkpoint_epoch=0,
                source="wrong-source",
                record_type=checkpoint.record_type,
                as_of_utc=checkpoint.as_of_utc,
                run_input_sha256=checkpoint.run_input_sha256,
                segment_manifest_sha256=checkpoint.segment_manifest_sha256,
            )
        storage.connection.execute(
            "UPDATE scheduler_jobs SET payload_json = '{}' WHERE record_id = ?",
            (checkpoint.checkpoint_id,),
        )
        with pytest.raises(ReplayCheckpointError, match="Pydantic"):
            store.load(
                checkpoint.checkpoint_id,
                replay_id=checkpoint.replay_id,
                code_version=CODE_VERSION,
                checkpoint_epoch=0,
                source=checkpoint.source,
                record_type=checkpoint.record_type,
                as_of_utc=checkpoint.as_of_utc,
                run_input_sha256=checkpoint.run_input_sha256,
                segment_manifest_sha256=checkpoint.segment_manifest_sha256,
            )


@P1_REPLAY_04
def test_storage_replay_matches_synthetic_sequential_live_processing(
    tmp_path: Path,
) -> None:
    from datetime import date
    from zoneinfo import ZoneInfo

    from ceres_registry.timeutil import local_to_utc_ns

    day = date(2026, 6, 16)
    event_time = local_to_utc_ns(day, "10:00", ZoneInfo("America/New_York"))
    records = tuple(
        storage_record(
            index,
            sequence=index,
            event_time_utc=event_time + index,
            available_time_utc=event_time + index + 3,
        )
        for index in range(1, 4)
    )
    entitlement = entitlement_registry()
    contract = timestamp_contract()
    with ParquetSegmentStorage(tmp_path / "storage") as storage:
        storage.write_segment(records, entitlement, event_time + 100)
    engine = checkpoint_test_engine()
    reader = DuckDBHistoryReader(storage.layout)
    result = engine.run_storage(
        reader,
        layer="silver",
        source="synthetic-provider",
        record_type="option-quote",
        available_from_utc=records[0].available_time_utc,
        available_to_utc=records[-1].available_time_utc,
        entitlement=entitlement,
        as_of_utc=event_time + 100,
        timestamp_contract=contract,
        sentinel_request_factory=sentinel_factory,
        event_time_gap_limit_ns=thresholds().event_time_gap_limit_ns,
        replay_id="replay:storage",
    )
    sequential = engine.run(
        records,
        replay_id="replay:storage",
        source="synthetic-provider",
        record_type="option-quote",
        as_of_utc=event_time + 100,
        entitlement=entitlement,
        timestamp_contract=contract,
        sentinel_request_factory=sentinel_factory,
        authorization=synthetic_authorization(),
        event_time_gap_limit_ns=thresholds().event_time_gap_limit_ns,
        segment_manifest_sha256=reader.manifest_fingerprint(
            "silver",
            "synthetic-provider",
            available_from_utc=records[0].available_time_utc,
            available_to_utc=records[-1].available_time_utc,
        ),
    )

    assert all(
        disposition.sentinel_evaluation.gate.status == "GREEN"
        for disposition in result.state.dispositions
    )
    assert all(
        snapshot.quality_state == "green"
        for snapshot in (
            disposition.snapshot for disposition in result.state.dispositions
        )
    )
    assert result.manifest.source_watermarks == {
        "synthetic-provider": records[-1].available_time_utc
    }
    assert canonical_model_bytes(result) == canonical_model_bytes(sequential)


@P1_REPLAY_04
def test_manifest_provenance_change_invalidates_checkpoint(tmp_path: Path) -> None:
    import datetime as dt
    from zoneinfo import ZoneInfo

    from ceres_registry.timeutil import local_to_utc_ns

    event_time = local_to_utc_ns(
        dt.date(2026, 6, 16),
        "10:00",
        ZoneInfo("America/New_York"),
    )
    records = tuple(
        storage_record(
            index,
            event_time_utc=event_time + index,
            available_time_utc=event_time + index + 3,
        )
        for index in range(1, 3)
    )
    entitlement = entitlement_registry()
    contract = timestamp_contract()
    with ParquetSegmentStorage(tmp_path / "first") as storage:
        storage.write_segment(records, entitlement, event_time + 100)
    with ParquetSegmentStorage(tmp_path / "second") as storage:
        storage.write_segment(records, entitlement, event_time + 101)
    engine = checkpoint_test_engine()
    first_reader = DuckDBHistoryReader(StorageLayout(tmp_path / "first"))
    second_reader = DuckDBHistoryReader(StorageLayout(tmp_path / "second"))
    common = {
        "layer": "silver",
        "source": "synthetic-provider",
        "record_type": "option-quote",
        "available_from_utc": records[0].available_time_utc,
        "available_to_utc": records[-1].available_time_utc,
        "entitlement": entitlement,
        "as_of_utc": event_time + 200,
        "timestamp_contract": contract,
        "sentinel_request_factory": sentinel_factory,
        "event_time_gap_limit_ns": thresholds().event_time_gap_limit_ns,
        "replay_id": "replay:provenance",
    }
    first = engine.run_storage(first_reader, **common)
    second = engine.run_storage(second_reader, **common)
    checkpoint = engine.checkpoint(first)

    assert first.state.segment_manifest_sha256 != (second.state.segment_manifest_sha256)
    with pytest.raises(ReplayCheckpointError, match="stale|manifest"):
        engine.run_storage(second_reader, checkpoint=checkpoint, **common)


@P1_REPLAY_04
def test_storage_segment_write_order_does_not_change_replay_bytes(
    tmp_path: Path,
) -> None:
    records = tuple(storage_record(index) for index in range(1, 5))
    entitlement = entitlement_registry()
    with ParquetSegmentStorage(tmp_path / "forward") as storage:
        for record in records:
            storage.write_segment((record,), entitlement, BASE + 1000)
    with ParquetSegmentStorage(tmp_path / "reverse") as storage:
        for record in reversed(records):
            storage.write_segment((record,), entitlement, BASE + 1000)
    engine = checkpoint_test_engine()
    common = {
        "layer": "silver",
        "source": "synthetic-provider",
        "record_type": "option-quote",
        "available_from_utc": records[0].available_time_utc,
        "available_to_utc": records[-1].available_time_utc,
        "entitlement": entitlement,
        "as_of_utc": BASE + 1000,
        "timestamp_contract": timestamp_contract(),
        "sentinel_request_factory": sentinel_factory,
        "event_time_gap_limit_ns": thresholds().event_time_gap_limit_ns,
        "replay_id": "replay:segment-order",
    }
    forward = engine.run_storage(
        DuckDBHistoryReader(StorageLayout(tmp_path / "forward")),
        **common,
    )
    reverse = engine.run_storage(
        DuckDBHistoryReader(StorageLayout(tmp_path / "reverse")),
        **common,
    )

    assert canonical_model_bytes(forward) == canonical_model_bytes(reverse)


@P1_REPLAY_04
def test_storage_future_rows_are_excluded_from_manifest_and_checkpoints(
    tmp_path: Path,
) -> None:
    known = storage_record(1)
    future = storage_record(
        2,
        available_time_utc=BASE + 5000,
    )
    entitlement = entitlement_registry()
    write_time = BASE + 6000
    with ParquetSegmentStorage(tmp_path / "known") as storage:
        storage.write_segment((known,), entitlement, write_time)
    with ParquetSegmentStorage(tmp_path / "mixed") as storage:
        storage.write_segment((known, future), entitlement, write_time)
    engine = checkpoint_test_engine()
    common = {
        "layer": "silver",
        "source": "synthetic-provider",
        "record_type": "option-quote",
        "available_from_utc": known.available_time_utc,
        "available_to_utc": known.available_time_utc,
        "entitlement": entitlement,
        "as_of_utc": BASE + 1000,
        "timestamp_contract": timestamp_contract(),
        "sentinel_request_factory": sentinel_factory,
        "event_time_gap_limit_ns": thresholds().event_time_gap_limit_ns,
        "replay_id": "replay:storage-future",
    }
    known_result = engine.run_storage(
        DuckDBHistoryReader(StorageLayout(tmp_path / "known")),
        **common,
    )
    mixed_result = engine.run_storage(
        DuckDBHistoryReader(StorageLayout(tmp_path / "mixed")),
        **common,
    )

    assert canonical_model_bytes(known_result) == canonical_model_bytes(mixed_result)
    assert engine.checkpoint(known_result) == engine.checkpoint(mixed_result)


@P1_REPLAY_04
def test_manifest_backed_replay_rejects_raw_storage_layers(
    tmp_path: Path,
) -> None:
    engine = checkpoint_test_engine()
    reader = DuckDBHistoryReader(StorageLayout(tmp_path))
    with pytest.raises(ReplayCheckpointError, match="normalized Silver"):
        engine.run_storage(
            reader,
            layer="bronze",
            source="synthetic-provider",
            record_type="option-quote",
            available_from_utc=BASE,
            available_to_utc=BASE + 10,
            entitlement=entitlement_registry(),
            as_of_utc=BASE + 20,
            timestamp_contract=timestamp_contract(),
            sentinel_request_factory=sentinel_factory,
            event_time_gap_limit_ns=thresholds().event_time_gap_limit_ns,
            replay_id="replay:raw",
        )


@P1_REPLAY_06
def test_direct_replay_rejects_raw_storage_classification() -> None:
    payload = storage_record(1).model_dump()
    payload["storage_layer"] = "bronze"
    payload["data_classification"] = "raw-provider"
    raw = StorageRecord.model_validate(payload)
    with pytest.raises(ReplayCheckpointError, match="normalized Silver"):
        ReplayEngine(
            code_version=CODE_VERSION,
            registry=load_registry(),
        ).run(
            (raw,),
            replay_id="replay:raw-direct",
            source="synthetic-provider",
            record_type="option-quote",
            as_of_utc=BASE + 100,
            entitlement=entitlement_registry(),
            timestamp_contract=timestamp_contract(),
            sentinel_request_factory=sentinel_factory,
            authorization=synthetic_authorization(),
            event_time_gap_limit_ns=thresholds().event_time_gap_limit_ns,
        )


@P1_REPLAY_04
def test_direct_replay_enforces_closed_session_and_unregistered_entitlement() -> None:
    saturday = local_to_utc_ns(
        dt.date(2026, 6, 20),
        "10:00",
        ZoneInfo("America/New_York"),
    )
    closed = storage_record(
        1,
        event_time_utc=saturday,
        available_time_utc=saturday + 3,
    )
    result = ReplayEngine(
        code_version=CODE_VERSION,
        registry=load_registry(),
    ).run(
        (closed,),
        replay_id="replay:closed-session",
        source="synthetic-provider",
        record_type="option-quote",
        as_of_utc=saturday + 100,
        entitlement=entitlement_registry(),
        timestamp_contract=timestamp_contract(),
        sentinel_request_factory=sentinel_factory,
        authorization=synthetic_authorization(),
        event_time_gap_limit_ns=thresholds().event_time_gap_limit_ns,
    )
    assert result.state.last_snapshot.quality_state == "red"
    assert result.state.dispositions[-1].analysis_permitted is False

    with pytest.raises(ReplayCheckpointError, match="entitlement registry"):
        ReplayEngine(
            code_version=CODE_VERSION,
            registry=load_registry(),
        ).run(
            (closed,),
            replay_id="replay:unregistered-policy",
            source="synthetic-provider",
            record_type="option-quote",
            as_of_utc=saturday + 100,
            entitlement=entitlement_registry(
                entitlement_policy="entitlement:other-policy"
            ),
            timestamp_contract=timestamp_contract(),
            sentinel_request_factory=sentinel_factory,
            authorization=synthetic_authorization(),
            event_time_gap_limit_ns=thresholds().event_time_gap_limit_ns,
        )


@P1_REPLAY_04
def test_direct_replay_fails_closed_on_unverified_calendar_fact() -> None:
    # vix.session stays todo-verify. SPY and QQQ core sessions from
    # 2023-06-01 are verified, including the 2026-12-11 revisions.
    record = storage_record(
        1,
        event_time_utc=local_to_utc_ns(
            dt.date(2026, 12, 15),
            "12:00",
            ZoneInfo("America/New_York"),
        ),
    )
    event = MarketEvent.model_validate_json(record.payload_json)
    spy_event = event.model_copy(
        update={
            "event_id": "event:vix-unverified",
            "source_symbol": "VIX-SYNTHETIC",
            "canonical_symbol": "VIX",
        }
    )
    spy_record = record.model_copy(
        update={
            "record_id": spy_event.event_id,
            "source_symbol": spy_event.source_symbol,
            "canonical_symbol": spy_event.canonical_symbol,
            "payload_json": spy_event.model_dump_json(),
        }
    )
    with pytest.raises(ReplayCheckpointError, match="calendar"):
        ReplayEngine(
            code_version=CODE_VERSION,
            registry=load_registry(),
        ).run(
            (spy_record,),
            replay_id="replay:todo-calendar",
            source="synthetic-provider",
            record_type="option-quote",
            as_of_utc=record.available_time_utc + 100,
            entitlement=entitlement_registry(),
            timestamp_contract=timestamp_contract(),
            sentinel_request_factory=sentinel_factory,
            authorization=synthetic_authorization(),
            event_time_gap_limit_ns=thresholds().event_time_gap_limit_ns,
        )


@P1_REPLAY_06
def test_future_unavailable_event_cannot_change_as_known_snapshot() -> None:
    known = storage_record(1)
    future = storage_record(2, available_time_utc=BASE + 2000)
    as_of = BASE + 100
    known_only = run_records((known,), as_of_utc=as_of)
    with_future = run_records((known, future), as_of_utc=as_of)

    assert len(with_future.state.dispositions) == len(known_only.state.dispositions)
    assert canonical_model_bytes(
        with_future.state.last_snapshot
    ) == canonical_model_bytes(known_only.state.last_snapshot)
    assert with_future.state.active_event_ids == known_only.state.active_event_ids
    assert with_future.state.source_watermarks == known_only.state.source_watermarks


@P1_REPLAY_06
def test_future_rows_are_byte_excluded_from_results_and_checkpoints() -> None:
    known = tuple(storage_record(index) for index in range(1, 4))
    future = storage_record(4, available_time_utc=BASE + 5000)
    as_of = BASE + 100
    engine = checkpoint_test_engine()
    admitted = run_records(known, engine=engine, as_of_utc=as_of)
    with_future = run_records((*known, future), engine=engine, as_of_utc=as_of)
    raw_future = {
        "available_time_utc": BASE + 6000,
        "payload_json": "{not-json}",
        "unexpected_future_only": True,
    }
    with_raw_future = run_records(
        (*known, raw_future),
        engine=engine,
        as_of_utc=as_of,
    )

    assert canonical_model_bytes(admitted) == canonical_model_bytes(with_future)
    assert canonical_model_bytes(admitted) == canonical_model_bytes(with_raw_future)
    assert engine.checkpoint(with_future) == engine.checkpoint(admitted)
    assert with_future.state.run_input_sha256 == admitted.state.run_input_sha256
    assert with_future.state.segment_manifest_sha256 == (
        admitted.state.segment_manifest_sha256
    )


@P1_REPLAY_06
@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("event_time_utc", BASE + 11),
        ("provider_time_utc", BASE + 12),
        ("received_time_utc", BASE + 13),
        ("available_time_utc", BASE + 14),
        ("correlation_id", "correlation-forged"),
        ("entitlement_policy", "entitlement:forged"),
    ],
)
def test_outer_storage_header_must_match_inner_event_payload(
    field: str,
    value: object,
) -> None:
    record = storage_record(1)
    forged = record.model_copy(update={field: value})
    authorization = synthetic_authorization()
    entitlement = entitlement_registry()
    if field == "entitlement_policy":
        authorization = authorization.model_copy(update={"entitlement_policy": value})
        entitlement = entitlement_registry(entitlement_policy=value)
    with pytest.raises(ReplayCheckpointError, match="envelope"):
        ReplayEngine(
            code_version=CODE_VERSION,
            registry=load_registry(),
        ).run(
            (forged,),
            replay_id="replay:forged-header",
            source="synthetic-provider",
            record_type="option-quote",
            as_of_utc=BASE + 100,
            entitlement=entitlement,
            timestamp_contract=timestamp_contract(),
            sentinel_request_factory=sentinel_factory,
            authorization=authorization,
            event_time_gap_limit_ns=thresholds().event_time_gap_limit_ns,
        )


@P1_REPLAY_01
def test_conflicting_duplicate_sequence_fails_closed_with_evidence() -> None:
    first = storage_record(1, sequence=1)
    conflicting = storage_record(2, sequence=1)
    with pytest.raises(ReplayCheckpointError, match="sequence conflict") as error:
        run_records((first, conflicting))

    assert error.value.reason_code == "sequence-conflict"
    assert len(error.value.evidence_refs) == 2


@P1_REPLAY_01
def test_same_record_id_conflicting_sequence_payload_fails_closed() -> None:
    original = storage_record(
        1,
        sequence=1,
        revision=0,
        record_id="event:conflict",
    )
    revised = storage_record(
        2,
        sequence=1,
        revision=1,
        record_id="event:conflict",
    )
    with pytest.raises(ReplayCheckpointError, match="sequence conflict"):
        run_records((original, revised))


@P1_REPLAY_06
@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("event_time_utc", BASE + 11),
        ("provider_time_utc", BASE + 12),
        ("received_time_utc", BASE + 13),
        ("available_time_utc", BASE + 31),
        ("correlation_id", "correlation-forged-late"),
        ("entitlement_policy", "entitlement:forged-late"),
    ],
)
def test_ignored_late_rows_still_require_header_payload_identity(
    field: str,
    value: object,
) -> None:
    on_time = storage_record(2, sequence=2)
    late = storage_record(
        1,
        sequence=1,
        event_time_utc=BASE + 10,
        available_time_utc=BASE + 30,
    )
    forged_late = late.model_copy(update={field: value})
    authorization = synthetic_authorization()
    entitlement = entitlement_registry()
    if field == "entitlement_policy":
        authorization = authorization.model_copy(update={"entitlement_policy": value})
        entitlement = entitlement_registry(entitlement_policy=value)
        accepted_event = MarketEvent.model_validate_json(
            on_time.payload_json
        ).model_copy(update={"entitlement_policy": value})
        on_time = on_time.model_copy(
            update={
                "entitlement_policy": value,
                "payload_json": accepted_event.model_dump_json(),
            }
        )
    with pytest.raises(ReplayCheckpointError, match="envelope"):
        ReplayEngine(
            code_version=CODE_VERSION,
            registry=load_registry(),
        ).run(
            (on_time, forged_late),
            replay_id="replay:forged-late",
            source="synthetic-provider",
            record_type="option-quote",
            as_of_utc=BASE + 100,
            entitlement=entitlement,
            timestamp_contract=timestamp_contract(),
            sentinel_request_factory=sentinel_factory,
            authorization=authorization,
            event_time_gap_limit_ns=thresholds().event_time_gap_limit_ns,
        )


@P1_REPLAY_01
def test_standalone_event_time_gap_is_explicit_and_partial() -> None:
    first = storage_record(1, sequence=1)
    delayed = storage_record(
        2,
        sequence=2,
        event_time_utc=BASE + 500,
        available_time_utc=BASE + 503,
    )
    result = ReplayEngine(
        code_version=CODE_VERSION,
        registry=load_registry(),
    ).run(
        (first, delayed),
        replay_id="replay:time-gap",
        source="synthetic-provider",
        record_type="option-quote",
        as_of_utc=BASE + 1000,
        entitlement=entitlement_registry(),
        timestamp_contract=timestamp_contract(),
        sentinel_request_factory=sentinel_factory,
        authorization=synthetic_authorization(),
        event_time_gap_limit_ns=100,
    )

    assert "time-gap" in result.state.dispositions[-1].classifications
    assert result.state.dispositions[-1].snapshot.missing_data_state == "partial"


@P1_REPLAY_06
def test_replay_contracts_are_strict_and_have_schema_definitions() -> None:
    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    assert {
        "ReplayEventDisposition",
        "ReplayState",
        "ReplayCheckpoint",
        "ReplayResult",
    } <= set(schema["$defs"])
    checkpoint = checkpoint_test_engine().checkpoint(
        run_records((storage_record(1),), stop_after=1)
    )
    invalid = checkpoint.model_dump()
    invalid["unexpected"] = True
    with pytest.raises(ValidationError):
        checkpoint.__class__.model_validate(invalid)


@P1_REPLAY_06
def test_direct_replay_requires_matching_synthetic_authorization() -> None:
    authorization = synthetic_authorization().model_copy(
        update={"source": "unauthorized-provider"}
    )
    with pytest.raises(ReplayCheckpointError, match="authorization"):
        ReplayEngine(
            code_version=CODE_VERSION,
            registry=load_registry(),
        ).run(
            (storage_record(1),),
            replay_id="replay:unauthorized",
            source="synthetic-provider",
            record_type="option-quote",
            as_of_utc=BASE + 100,
            entitlement=entitlement_registry(),
            timestamp_contract=timestamp_contract(),
            sentinel_request_factory=sentinel_factory,
            authorization=authorization,
            event_time_gap_limit_ns=thresholds().event_time_gap_limit_ns,
        )


@P1_REPLAY_05
@settings(max_examples=20, deadline=None)
@given(
    count=st.integers(min_value=2, max_value=10),
    checkpoint_index=st.integers(min_value=1, max_value=9),
    data=st.data(),
)
def test_property_shuffled_replay_resumes_at_random_checkpoints(
    count: int,
    checkpoint_index: int,
    data,
) -> None:
    records = tuple(storage_record(index) for index in range(1, count + 1))
    order = data.draw(st.permutations(tuple(range(count))))
    shuffled = tuple(records[index] for index in order)
    split = min(checkpoint_index, count - 1)
    engine = checkpoint_test_engine()
    uninterrupted = run_records(shuffled, engine=engine)
    prefix = run_records(shuffled, engine=engine, stop_after=split)
    resumed = run_records(
        shuffled,
        engine=engine,
        checkpoint=engine.checkpoint(prefix),
    )

    assert canonical_model_bytes(resumed) == canonical_model_bytes(uninterrupted)


@P1_REPLAY_05
@settings(max_examples=20, deadline=None)
@given(sequences=st.lists(st.integers(1, 20), min_size=2, max_size=10, unique=True))
def test_property_future_rows_never_change_canonical_bytes(
    sequences: list[int],
) -> None:
    records = tuple(
        storage_record(index, sequence=sequence)
        for index, sequence in enumerate(sequences, start=1)
    )
    future = storage_record(
        len(records) + 1,
        sequence=max(sequences) + 1,
        available_time_utc=BASE + 50_000,
    )
    admitted = run_records(records, as_of_utc=BASE + 1000)
    with_future = run_records((*records, future), as_of_utc=BASE + 1000)

    assert canonical_model_bytes(admitted) == canonical_model_bytes(with_future)


@P1_REPLAY_05
@settings(max_examples=30, deadline=None)
@given(
    sequences=st.lists(
        st.integers(min_value=1, max_value=12),
        min_size=1,
        max_size=12,
        unique=True,
    )
)
def test_property_replay_is_deterministic_and_watermark_monotone(
    sequences: list[int],
) -> None:
    records = tuple(
        storage_record(index, sequence=sequence)
        for index, sequence in enumerate(sequences, start=1)
    )
    first = run_records(records, factory=unknown_factory)
    second = run_records(records, factory=unknown_factory)

    assert canonical_model_bytes(first) == canonical_model_bytes(second)
    watermarks = [
        disposition.source_watermark for disposition in first.state.dispositions
    ]
    assert watermarks == sorted(watermarks)
    assert all(watermark <= first.state.as_of_utc for watermark in watermarks)


@settings(
    max_examples=20,
    stateful_step_count=10,
    deadline=None,
)
class ReplayStateMachine(RuleBasedStateMachine):
    def __init__(self) -> None:
        super().__init__()
        self.records: list[StorageRecord] = []

    @initialize()
    def begin(self) -> None:
        self.records = [storage_record(1, sequence=1)]

    @rule(gap=st.booleans())
    def append_event(self, gap: bool) -> None:
        index = len(self.records) + 1
        prior = self.records[-1].sequence_number
        sequence = prior + (2 if gap else 1)
        self.records.append(storage_record(index, sequence=sequence))
        result = run_records(tuple(self.records))
        replayed = run_records(tuple(self.records))
        assert canonical_model_bytes(result) == canonical_model_bytes(replayed)
        assert result.state.processed_count == len(self.records)

    @rule()
    def append_duplicate(self) -> None:
        self.records.append(self.records[-1])
        result = run_records(tuple(self.records))
        assert (
            sum(
                "duplicate" in item.classifications
                for item in result.state.dispositions
            )
            >= 1
        )

    @rule(data=st.data())
    def resume_from_random_prefix(self, data) -> None:
        split = data.draw(st.integers(min_value=1, max_value=len(self.records)))
        engine = checkpoint_test_engine()
        uninterrupted = run_records(tuple(self.records), engine=engine)
        prefix = run_records(
            tuple(self.records),
            engine=engine,
            stop_after=split,
        )
        resumed = run_records(
            tuple(self.records),
            engine=engine,
            checkpoint=engine.checkpoint(prefix),
        )
        assert canonical_model_bytes(uninterrupted) == canonical_model_bytes(resumed)


TestReplayStateMachine = ReplayStateMachine.TestCase
TestReplayStateMachine = P1_REPLAY_05(TestReplayStateMachine)


@P1_REPLAY_04
def test_storage_replay_supports_macro_rate_without_exchange_calendar(
    tmp_path: Path,
) -> None:
    from ceres_contracts.storage_contracts import value_body_digest
    from ceres_features.models import RateObservation

    event_time = local_to_utc_ns(
        dt.date(2026, 6, 16),
        "10:00",
        ZoneInfo("America/New_York"),
    )
    available_time = event_time + 3
    as_of = available_time + 100
    entitlement = entitlement_registry()
    contract = timestamp_contract().model_copy(update={"record_type": "rate"})
    rate_body = RateObservation(
        schema_version="1.0.0",
        record_id="event:usd-rate-1",
        revision=0,
        canonical_symbol="USD",
        rate_id="rate:usd",
        value="0.05",
        convention="annual-continuous-act-365f",
    )
    raw = rate_body.model_dump_json()
    event = MarketEvent(
        schema_version="1.0.0",
        event_id="event:usd-rate-1",
        correlation_id="corr:usd-rate-1",
        event_type="macro",
        source="synthetic-provider",
        source_symbol="USD-RATE",
        canonical_symbol="USD",
        event_time_utc=event_time,
        provider_time_utc=event_time + 1,
        received_time_utc=event_time + 2,
        available_time_utc=available_time,
        sequence_number=1,
        quality_state="green",
        entitlement_policy="entitlement:synthetic-options",
    )
    rate_record = StorageRecord(
        schema_version="1.0.0",
        storage_layer="silver",
        data_classification="normalized",
        source=event.source,
        record_type="rate",
        record_id=event.event_id,
        correlation_id=event.correlation_id,
        source_symbol=event.source_symbol,
        canonical_symbol=event.canonical_symbol,
        sequence_number=event.sequence_number,
        revision=0,
        event_time_utc=event.event_time_utc,
        provider_time_utc=event.provider_time_utc,
        received_time_utc=event.received_time_utc,
        available_time_utc=event.available_time_utc,
        entitlement_policy=event.entitlement_policy,
        payload_json=event.model_dump_json(),
        value_body_json=raw,
        value_body_sha256=value_body_digest(raw),
    )
    with ParquetSegmentStorage(tmp_path / "storage") as storage:
        storage.write_segment((rate_record,), entitlement, as_of)

    def rate_sentinel(context: ReplayEvaluationContext) -> SentinelEvaluationRequest:
        ev = context.event
        avail = ev.available_time_utc
        feed = FeedDependencySignal(
            schema_version="1.0.0",
            dependency_id="dependency:feed",
            source=ev.source,
            canonical_symbol=ev.canonical_symbol,
            source_time_utc=avail - 1,
            evaluation_time_utc=avail,
            connection_state="connected",
            last_heartbeat_time_utc=avail - 1,
            source_watermark=ev.sequence_number,
            observations=(
                FeedObservation(
                    schema_version="1.0.0",
                    event_id=ev.event_id,
                    correlation_id=ev.correlation_id,
                    source_symbol=ev.source_symbol,
                    mapped_canonical_symbol=ev.canonical_symbol,
                    event_time_utc=ev.event_time_utc,
                    provider_time_utc=ev.provider_time_utc,
                    received_time_utc=ev.received_time_utc,
                    available_time_utc=avail,
                    sequence_number=ev.sequence_number,
                    source_watermark=ev.sequence_number,
                    revision=0,
                    correction=False,
                    supersedes_event_id=None,
                    bid="1.00",
                    ask="1.01",
                    bid_size="1",
                    ask_size="1",
                    evidence_refs=("fixture:rate",),
                ),
            ),
            reference_quotes=(),
            symbol_map_failure=None,
            evidence_refs=("fixture:rate-feed",),
        )
        return SentinelEvaluationRequest(
            schema_version="1.0.0",
            evaluation_id="evaluation:rate",
            correlation_id=ev.correlation_id,
            code_version=context.code_version,
            evaluation_time_utc=avail,
            configuration=SentinelConfiguration(
                schema_version="1.0.0",
                configuration_id="configuration:rate",
                required_dependencies=(
                    DependencyRequirement(
                        schema_version="1.0.0",
                        dependency_id="dependency:feed",
                        kind="provider-feed",
                        source=ev.source,
                        canonical_symbol=ev.canonical_symbol,
                        expected_source_symbols=(ev.source_symbol,),
                        expected_watermark_source="provider",
                        expected_watermark=ev.sequence_number,
                        evidence_refs=("fixture:rate-req",),
                    ),
                ),
                thresholds=thresholds(),
                amber_certainty_multiplier="0.5",
            ),
            feed_signals=(feed,),
            recovery_evidence=(
                recovery_evidence(
                    "dependency:feed",
                    avail,
                    ev.sequence_number,
                    hashlib.sha256(feed.model_dump_json().encode("utf-8")).hexdigest(),
                ),
            ),
        )

    engine = checkpoint_test_engine()
    reader = DuckDBHistoryReader(StorageLayout(tmp_path / "storage"))
    result = engine.run_storage(
        reader,
        layer="silver",
        source="synthetic-provider",
        record_type="rate",
        available_from_utc=available_time,
        available_to_utc=available_time,
        entitlement=entitlement,
        as_of_utc=as_of,
        timestamp_contract=contract,
        sentinel_request_factory=rate_sentinel,
        event_time_gap_limit_ns=60_000_000_000,
        replay_id="replay:macro-rate",
    )
    assert len(result.state.dispositions) == 1
    assert "accepted" in result.state.dispositions[0].classifications
    assert result.state.dispositions[0].storage_record == rate_record

    # Non-rate exchange symbol without a registry calendar still fails closed.
    bad_event = event.model_copy(
        update={
            "event_id": "event:unknown-symbol-1",
            "event_type": "quote",
            "canonical_symbol": "USD",
        }
    )
    bad_record = rate_record.model_copy(
        update={
            "record_type": "quote",
            "record_id": bad_event.event_id,
            "payload_json": bad_event.model_dump_json(),
            "value_body_json": None,
            "value_body_sha256": None,
        }
    )
    with pytest.raises(ReplayCheckpointError, match="calendar"):
        engine.run(
            (bad_record,),
            replay_id="replay:bad-symbol",
            source="synthetic-provider",
            record_type="quote",
            as_of_utc=as_of,
            entitlement=entitlement,
            timestamp_contract=timestamp_contract().model_copy(
                update={"record_type": "quote"}
            ),
            sentinel_request_factory=sentinel_factory,
            authorization=synthetic_authorization().model_copy(
                update={"record_type": "quote"}
            ),
            event_time_gap_limit_ns=60_000_000_000,
        )
