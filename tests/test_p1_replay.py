from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, initialize, rule
from pydantic import ValidationError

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
from ceres_replay import (
    ReplayCheckpointError,
    ReplayCheckpointStore,
    ReplayEngine,
    ReplayEvaluationContext,
    SyntheticReplayAuthorization,
    canonical_model_bytes,
)
from ceres_sentinel import (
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
BASE = 1_700_000_000_000_000_000


def entitlement_registry() -> EntitlementRegistry:
    entitlement = ProviderEntitlement.model_validate(
        {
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
    )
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
    if "sequence-gap" in context.classifications:
        previous = observation.model_copy(
            update={
                "event_id": f"event:prior-{event.sequence_number}",
                "event_time_utc": event.event_time_utc - 4,
                "provider_time_utc": event.provider_time_utc - 4,
                "received_time_utc": event.received_time_utc - 4,
                "available_time_utc": event.available_time_utc - 4,
                "sequence_number": event.sequence_number - 2,
                "source_watermark": event.sequence_number - 2,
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
    recovery = [
        recovery_evidence(
            feed.dependency_id,
            available,
            event.sequence_number,
            hashlib.sha256(feed.model_dump_json().encode("utf-8")).hexdigest(),
        )
    ]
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
        recovery.append(
            recovery_evidence(
                session.dependency_id,
                available,
                session.source_watermark,
                hashlib.sha256(session.model_dump_json().encode("utf-8")).hexdigest(),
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
    checkpoint=None,
    stop_after: int | None = None,
):
    return (engine or ReplayEngine(code_version=CODE_VERSION)).run(
        records,
        replay_id="replay:synthetic",
        source="synthetic-provider",
        record_type="option-quote",
        as_of_utc=as_of_utc or BASE + 1000,
        sentinel_request_factory=factory,
        authorization=synthetic_authorization(),
        seed=0,
        checkpoint=checkpoint,
        stop_after=stop_after,
    )


@P1_REPLAY_01
def test_available_time_ordering_classifies_duplicate_out_of_order_and_late() -> None:
    first = storage_record(1, sequence=1)
    second = storage_record(2, sequence=2)
    result = run_records((second, first, first))
    dispositions = result.state.dispositions

    assert any("late-arrival" in item.classifications for item in dispositions)
    assert any("out-of-order" in item.classifications for item in dispositions)
    assert any("duplicate" in item.classifications for item in dispositions)
    assert result.state.source_watermarks == {
        "synthetic-provider": second.available_time_utc
    }
    watermarks = [item.source_watermark for item in dispositions]
    assert watermarks == sorted(watermarks)


@P1_REPLAY_01
def test_sequence_data_gap_and_correction_are_explicit() -> None:
    original = storage_record(1, sequence=1, record_id="event:corrected")
    gap = storage_record(3, sequence=3)
    correction = storage_record(
        4,
        sequence=3,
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


@P1_REPLAY_03
def test_checkpoint_resume_matches_uninterrupted_bytes(tmp_path: Path) -> None:
    records = tuple(storage_record(index) for index in range(1, 6))
    engine = ReplayEngine(code_version=CODE_VERSION)
    uninterrupted = run_records(records, engine=engine)
    prefix = run_records(records, engine=engine, stop_after=3)
    checkpoint = engine.checkpoint(prefix)
    with SqliteStorage(tmp_path / "replay.sqlite3") as storage:
        checkpoint_store = ReplayCheckpointStore(storage)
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
def test_checkpoint_fails_closed_for_corruption_staleness_and_wrong_epoch(
    tmp_path: Path,
) -> None:
    records = tuple(storage_record(index) for index in range(1, 4))
    engine = ReplayEngine(code_version=CODE_VERSION)
    checkpoint = engine.checkpoint(run_records(records, engine=engine, stop_after=2))
    corrupt = checkpoint.model_copy(update={"state_sha256": "0" * 64})
    with pytest.raises(ValidationError):
        corrupt.__class__.model_validate(corrupt.model_dump())
    with SqliteStorage(tmp_path / "replay.sqlite3") as storage:
        store = ReplayCheckpointStore(storage)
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
    engine = ReplayEngine(code_version=CODE_VERSION, registry=load_registry())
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
        replay_id="replay:storage",
    )
    sequential = engine.run(
        records,
        replay_id="replay:storage",
        source="synthetic-provider",
        record_type="option-quote",
        as_of_utc=event_time + 100,
        sentinel_request_factory=sentinel_factory,
        authorization=synthetic_authorization(),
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
    engine = ReplayEngine(code_version=CODE_VERSION, registry=load_registry())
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
        "replay_id": "replay:provenance",
    }
    first = engine.run_storage(first_reader, **common)
    second = engine.run_storage(second_reader, **common)
    checkpoint = engine.checkpoint(first)

    assert first.state.segment_manifest_sha256 != (second.state.segment_manifest_sha256)
    with pytest.raises(ReplayCheckpointError, match="stale|manifest"):
        engine.run_storage(second_reader, checkpoint=checkpoint, **common)


@P1_REPLAY_04
def test_manifest_backed_replay_rejects_raw_storage_layers(
    tmp_path: Path,
) -> None:
    engine = ReplayEngine(code_version=CODE_VERSION, registry=load_registry())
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
            replay_id="replay:raw",
        )


@P1_REPLAY_06
def test_direct_replay_rejects_raw_storage_classification() -> None:
    payload = storage_record(1).model_dump()
    payload["storage_layer"] = "bronze"
    payload["data_classification"] = "raw-provider"
    raw = StorageRecord.model_validate(payload)
    with pytest.raises(ReplayCheckpointError, match="normalized Silver"):
        ReplayEngine(code_version=CODE_VERSION).run(
            (raw,),
            replay_id="replay:raw-direct",
            source="synthetic-provider",
            record_type="option-quote",
            as_of_utc=BASE + 100,
            sentinel_request_factory=sentinel_factory,
            authorization=synthetic_authorization(),
        )


@P1_REPLAY_06
def test_future_unavailable_event_cannot_change_as_known_snapshot() -> None:
    known = storage_record(1)
    future = storage_record(2, available_time_utc=BASE + 2000)
    as_of = BASE + 100
    known_only = run_records((known,), as_of_utc=as_of)
    with_future = run_records((known, future), as_of_utc=as_of)

    assert "unavailable" in with_future.state.dispositions[-1].classifications
    assert canonical_model_bytes(
        with_future.state.last_snapshot
    ) == canonical_model_bytes(known_only.state.last_snapshot)
    assert with_future.state.active_event_ids == known_only.state.active_event_ids
    assert with_future.state.source_watermarks == known_only.state.source_watermarks


@P1_REPLAY_06
def test_replay_contracts_are_strict_and_have_schema_definitions() -> None:
    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    assert {
        "ReplayEventDisposition",
        "ReplayState",
        "ReplayCheckpoint",
        "ReplayResult",
    } <= set(schema["$defs"])
    checkpoint = ReplayEngine(code_version=CODE_VERSION).checkpoint(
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
        ReplayEngine(code_version=CODE_VERSION).run(
            (storage_record(1),),
            replay_id="replay:unauthorized",
            source="synthetic-provider",
            record_type="option-quote",
            as_of_utc=BASE + 100,
            sentinel_request_factory=sentinel_factory,
            authorization=authorization,
        )


@P1_REPLAY_05
@settings(max_examples=30, deadline=None)
@given(
    sequences=st.lists(
        st.integers(min_value=1, max_value=12),
        min_size=1,
        max_size=12,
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
        result = run_records(tuple(self.records), factory=unknown_factory)
        replayed = run_records(tuple(self.records), factory=unknown_factory)
        assert canonical_model_bytes(result) == canonical_model_bytes(replayed)
        assert result.state.processed_count == len(self.records)

    @rule()
    def append_duplicate(self) -> None:
        self.records.append(self.records[-1])
        result = run_records(tuple(self.records), factory=unknown_factory)
        assert (
            sum(
                "duplicate" in item.classifications
                for item in result.state.dispositions
            )
            >= 1
        )


TestReplayStateMachine = ReplayStateMachine.TestCase
TestReplayStateMachine = P1_REPLAY_05(TestReplayStateMachine)
