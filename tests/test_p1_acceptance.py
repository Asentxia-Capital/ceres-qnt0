from __future__ import annotations

import datetime as dt
import hashlib
import random
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from ceres_contracts import (
    CAPABILITY_DIMENSIONS,
    CapabilityAssessment,
    DuckDBHistoryReader,
    EntitlementRegistry,
    IbkrSyntheticReadOnlyAdapter,
    ParquetSegmentStorage,
    ProviderEntitlement,
    ProviderTimestampContract,
    RecoveryReport,
    SourceCapabilityMatrix,
    SourceCapabilityRow,
    SqliteStorage,
    StorageReadError,
    StorageRecord,
    SyntheticIbkrOptionQuote,
    TimestampContractRegistry,
    assert_authority_boundary,
    validate_governance_bundle,
)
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
from ceres_sentinel import (
    DependencyRequirement,
    EntitlementDependencySignal,
    FeedDependencySignal,
    FeedObservation,
    RecoveryEvidence,
    SentinelConfiguration,
    SentinelEvaluationRequest,
    SentinelThresholds,
    SessionDependencySignal,
    StorageDependencySignal,
    compute_recovery_fingerprint,
    entitlement_signal,
    evaluate_sentinel,
    session_signal,
    storage_signal,
)

P1_ACCEPTANCE_01 = pytest.mark.__getattr__("P1-ACCEPTANCE-01")
P1_ACCEPTANCE_02 = pytest.mark.__getattr__("P1-ACCEPTANCE-02")
P1_ACCEPTANCE_03 = pytest.mark.__getattr__("P1-ACCEPTANCE-03")
P1_ACCEPTANCE_04 = pytest.mark.__getattr__("P1-ACCEPTANCE-04")
P1_ACCEPTANCE_05 = pytest.mark.__getattr__("P1-ACCEPTANCE-05")

CODE_VERSION = "1" * 40
SOURCE = "ibkr"
RECORD_TYPE = "acceptance-option-quote"
POLICY = "entitlement:ibkr-synthetic-fixture"
NEW_YORK = ZoneInfo("America/New_York")
MAX_TIMESTAMP = 9_223_372_036_854_775_807
DAY_NS = 86_400_000_000_000
CHECKPOINT_AUTHENTICATOR = ReplayCheckpointAuthenticator(
    hashlib.sha256(b"ceres-phase-1-acceptance-test-vector").digest()
)


def _adapter_entitlement() -> ProviderEntitlement:
    return ProviderEntitlement(
        schema_version="1.0.0",
        entitlement_policy=POLICY,
        source=SOURCE,
        tier="synthetic-fixture-only",
        data_classification="normalized",
        delivery_mode="offline",
        delay_seconds=0,
        storage_right="allowed",
        display_right="denied",
        retention_right="denied",
        redistribution_right="denied",
        provider_payload_right="denied",
        retention_days=None,
        rate_limits=("fixture-only",),
        live_history_schema_consistent="unknown",
        verification_status="owner-confirmed",
        evidence_refs=("synthetic-fixture-only",),
        reviewed_at_utc=0,
        expires_at_utc=MAX_TIMESTAMP,
    )


def _adapter_timestamp_contract() -> ProviderTimestampContract:
    return ProviderTimestampContract(
        schema_version="1.0.0",
        contract_id="timestamp:acceptance-adapter",
        source=SOURCE,
        record_type="synthetic-option-quote",
        mappings=(
            {
                "schema_version": "1.0.0",
                "canonical_field": "event_time_utc",
                "mapping_kind": "source-field",
                "source_field": "fixture_event_time_utc",
                "meaning": "Synthetic event timestamp.",
                "precision": "nanosecond",
                "timezone": "UTC",
            },
            {
                "schema_version": "1.0.0",
                "canonical_field": "provider_time_utc",
                "mapping_kind": "source-field",
                "source_field": "fixture_provider_time_utc",
                "meaning": "Synthetic provider timestamp.",
                "precision": "nanosecond",
                "timezone": "UTC",
            },
            {
                "schema_version": "1.0.0",
                "canonical_field": "received_time_utc",
                "mapping_kind": "system-receipt",
                "source_field": None,
                "meaning": "Synthetic receipt boundary.",
                "precision": "nanosecond",
                "timezone": "UTC",
            },
            {
                "schema_version": "1.0.0",
                "canonical_field": "available_time_utc",
                "mapping_kind": "system-receipt",
                "source_field": None,
                "meaning": "Synthetic availability boundary.",
                "precision": "nanosecond",
                "timezone": "UTC",
            },
        ),
        strict_replay_eligible=False,
        unknown_intraday_availability="exclude-from-strict-replay",
        verification_status="todo-verify",
        evidence_refs=("synthetic-fixture-only",),
        reviewed_at_utc=0,
        expires_at_utc=MAX_TIMESTAMP,
    )


def _pipeline_entitlement() -> EntitlementRegistry:
    entitlement = ProviderEntitlement(
        schema_version="1.0.0",
        entitlement_policy=POLICY,
        source=SOURCE,
        tier="synthetic-phase-1-acceptance",
        data_classification="normalized",
        delivery_mode="offline",
        delay_seconds=0,
        storage_right="allowed",
        display_right="allowed",
        retention_right="allowed",
        redistribution_right="denied",
        provider_payload_right="denied",
        retention_days=30,
        rate_limits=("offline-fixture-only",),
        live_history_schema_consistent="yes",
        verification_status="owner-confirmed",
        evidence_refs=("synthetic-phase-1-acceptance",),
        reviewed_at_utc=0,
        expires_at_utc=MAX_TIMESTAMP,
    )
    return EntitlementRegistry(schema_version="1.0.0", records=(entitlement,))


def _pipeline_timestamp_contract() -> ProviderTimestampContract:
    return ProviderTimestampContract(
        schema_version="1.0.0",
        contract_id="timestamp:acceptance-replay",
        source=SOURCE,
        record_type=RECORD_TYPE,
        mappings=(
            {
                "schema_version": "1.0.0",
                "canonical_field": "event_time_utc",
                "mapping_kind": "source-field",
                "source_field": "fixture_event_time_utc",
                "meaning": "Synthetic canonical event timestamp.",
                "precision": "nanosecond",
                "timezone": "UTC",
            },
            {
                "schema_version": "1.0.0",
                "canonical_field": "provider_time_utc",
                "mapping_kind": "source-field",
                "source_field": "fixture_provider_time_utc",
                "meaning": "Synthetic provider timestamp.",
                "precision": "nanosecond",
                "timezone": "UTC",
            },
            {
                "schema_version": "1.0.0",
                "canonical_field": "received_time_utc",
                "mapping_kind": "system-receipt",
                "source_field": None,
                "meaning": "Synthetic receipt boundary.",
                "precision": "nanosecond",
                "timezone": "UTC",
            },
            {
                "schema_version": "1.0.0",
                "canonical_field": "available_time_utc",
                "mapping_kind": "system-receipt",
                "source_field": None,
                "meaning": "Synthetic availability boundary.",
                "precision": "nanosecond",
                "timezone": "UTC",
            },
        ),
        strict_replay_eligible=True,
        unknown_intraday_availability="exclude-from-strict-replay",
        verification_status="owner-confirmed",
        evidence_refs=("synthetic-phase-1-acceptance",),
        reviewed_at_utc=0,
        expires_at_utc=MAX_TIMESTAMP,
    )


def _capability_matrix() -> SourceCapabilityMatrix:
    assessments = tuple(
        CapabilityAssessment(
            schema_version="1.0.0",
            dimension=dimension,
            result="not-applicable",
            observed_value=None,
            notes="Synthetic offline fixture; not evidence of live IBKR capability.",
            verification_status="todo-verify",
            evidence_refs=(),
        )
        for dimension in CAPABILITY_DIMENSIONS
    )
    return SourceCapabilityMatrix(
        schema_version="1.0.0",
        rows=(
            SourceCapabilityRow(
                schema_version="1.0.0",
                source=SOURCE,
                entitlement_policy=POLICY,
                assessments=assessments,
                evaluated_at_utc=0,
                expires_at_utc=MAX_TIMESTAMP,
            ),
        ),
    )


def _authorization() -> SyntheticReplayAuthorization:
    return SyntheticReplayAuthorization(
        schema_version="1.0.0",
        authorization_id="authorization:phase-1-acceptance",
        synthetic_only=True,
        source=SOURCE,
        record_type=RECORD_TYPE,
        entitlement_policy=POLICY,
        verification_status="owner-confirmed",
        evidence_refs=("synthetic-phase-1-acceptance",),
    )


def _thresholds(
    *,
    event_time_gap_limit_ns: int = DAY_NS,
) -> SentinelThresholds:
    return SentinelThresholds(
        schema_version="1.0.0",
        heartbeat_timeout_ns=300_000_000_000,
        quote_staleness_ns=20,
        clock_drift_limit_ns=10,
        feed_delay_limit_ns=DAY_NS,
        event_time_gap_limit_ns=event_time_gap_limit_ns,
        sequence_gap_limit=1,
        cross_source_disagreement_limit="0.10",
        queue_depth_limit=100,
        minimum_disk_free_bytes=1,
    )


def _adapter() -> IbkrSyntheticReadOnlyAdapter:
    return IbkrSyntheticReadOnlyAdapter(
        entitlement=_adapter_entitlement(),
        timestamp_contract=_adapter_timestamp_contract(),
    )


def _storage_record(
    sequence: int,
    event_time_utc: int,
    *,
    scenario: str = "normal",
    receipt_offset_ns: int = 2,
) -> StorageRecord:
    provider_time_utc = event_time_utc + 1
    received_time_utc = event_time_utc + receipt_offset_ns
    synthetic = SyntheticIbkrOptionQuote(
        schema_version="1.0.0",
        fixture_only=True,
        source=SOURCE,
        record_type="synthetic-option-quote",
        event_id=f"market-event:acceptance-{scenario}-{sequence}",
        correlation_id=f"correlation-acceptance-{scenario}-{sequence}",
        source_symbol="SPXW-SYNTHETIC-ACCEPTANCE",
        canonical_symbol="SPXW",
        fixture_event_time_utc=event_time_utc,
        fixture_provider_time_utc=provider_time_utc,
        last_heartbeat_time_utc=received_time_utc - 1,
        sequence_number=sequence,
        stale_after_ns=60_000_000_000,
        connection_state="connected",
        quality_state="green",
    )
    result = _adapter().adapt(
        synthetic,
        received_time_utc=received_time_utc,
        as_of_utc=received_time_utc,
    )
    assert result.strict_replay_eligible is False
    assert result.reason_codes == ()
    assert result.market_event is not None
    event = result.market_event
    return StorageRecord(
        schema_version="1.0.0",
        storage_layer="silver",
        data_classification="normalized",
        source=event.source,
        record_type=RECORD_TYPE,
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
    )


def _dependency_watermark(
    dependency: (
        FeedDependencySignal
        | EntitlementDependencySignal
        | SessionDependencySignal
        | StorageDependencySignal
    ),
) -> int:
    if isinstance(dependency, FeedDependencySignal):
        assert dependency.source_watermark is not None
        return dependency.source_watermark
    if isinstance(dependency, EntitlementDependencySignal):
        return dependency.registry.records[0].reviewed_at_utc
    if isinstance(dependency, SessionDependencySignal):
        assert dependency.source_watermark is not None
        return dependency.source_watermark
    return dependency.source_watermark


def _dependency_fingerprint_input(
    dependency: (
        FeedDependencySignal
        | EntitlementDependencySignal
        | SessionDependencySignal
        | StorageDependencySignal
    ),
) -> str:
    if isinstance(dependency, EntitlementDependencySignal):
        matches = [
            record
            for record in dependency.registry.records
            if record.source == dependency.source
        ]
        if len(matches) == 1:
            return matches[0].model_dump_json()
        return dependency.model_dump_json()
    return dependency.model_dump_json()


def _recovery_proof(
    dependency: (
        FeedDependencySignal
        | EntitlementDependencySignal
        | SessionDependencySignal
        | StorageDependencySignal
    ),
    *,
    missing: str | None,
) -> RecoveryEvidence:
    watermark = _dependency_watermark(dependency)
    fingerprint = hashlib.sha256(
        _dependency_fingerprint_input(dependency).encode("utf-8")
    ).hexdigest()
    payload: dict[str, object] = {
        "schema_version": "1.0.0",
        "dependency_id": dependency.dependency_id,
        "reconnect_time_utc": dependency.evaluation_time_utc - 1,
        "reconnect_evidence_refs": ("acceptance:reconnect",),
        "baseline_kind": "verified-backfill",
        "baseline_verified": True,
        "baseline_evidence_refs": ("acceptance:backfill",),
        "reconciliation_complete": True,
        "reconciliation_evidence_refs": ("acceptance:reconciliation",),
        "reconciliation_fingerprint": compute_recovery_fingerprint(
            dependency.dependency_id,
            "reconciliation",
            watermark,
            fingerprint,
        ),
        "observed_watermark": watermark,
        "expected_watermark": watermark,
        "watermark_evidence_refs": ("acceptance:watermark",),
        "watermark_fingerprint": compute_recovery_fingerprint(
            dependency.dependency_id,
            "watermark",
            watermark,
            fingerprint,
        ),
    }
    if missing == "reconnect":
        payload.update(reconnect_time_utc=None, reconnect_evidence_refs=())
    elif missing == "baseline":
        payload.update(
            baseline_kind=None,
            baseline_verified=False,
            baseline_evidence_refs=(),
        )
    elif missing == "reconciliation":
        payload.update(
            reconciliation_complete=False,
            reconciliation_evidence_refs=(),
            reconciliation_fingerprint=None,
        )
    elif missing == "watermark":
        payload.update(
            expected_watermark=watermark + 1,
            watermark_evidence_refs=(),
            watermark_fingerprint=None,
        )
    return RecoveryEvidence.model_validate(payload)


def _sentinel_request_factory(
    entitlement_registry: EntitlementRegistry,
    thresholds: SentinelThresholds,
):
    def build(context: ReplayEvaluationContext) -> SentinelEvaluationRequest:
        event = context.event
        available = event.available_time_utc
        stale = "stale" in event.event_id
        quote_time = available - (thresholds.quote_staleness_ns + 1 if stale else 2)
        observation = FeedObservation(
            schema_version="1.0.0",
            event_id=event.event_id,
            correlation_id=event.correlation_id,
            source_symbol=event.source_symbol,
            mapped_canonical_symbol=event.canonical_symbol,
            event_time_utc=quote_time,
            provider_time_utc=quote_time + 1,
            received_time_utc=available - 1,
            available_time_utc=available,
            sequence_number=event.sequence_number,
            source_watermark=event.sequence_number,
            revision=context.storage_record.revision,
            correction="correction" in context.classifications,
            supersedes_event_id=None,
            bid="10.00",
            ask="10.10",
            bid_size="2",
            ask_size="3",
            evidence_refs=("acceptance:quote",),
        )
        observations = [observation]
        if {"sequence-gap", "data-gap", "time-gap"} & set(context.classifications):
            prior_delta = thresholds.event_time_gap_limit_ns + 1
            prior_sequence = (
                event.sequence_number - 2
                if "sequence-gap" in context.classifications
                else event.sequence_number - 1
            )
            prior = observation.model_copy(
                update={
                    "event_id": f"market-event:prior-{event.sequence_number}",
                    "event_time_utc": event.event_time_utc - prior_delta,
                    "provider_time_utc": event.provider_time_utc - prior_delta,
                    "received_time_utc": available - prior_delta,
                    "available_time_utc": available - prior_delta,
                    "sequence_number": prior_sequence,
                    "source_watermark": prior_sequence,
                }
            )
            observations.insert(0, FeedObservation.model_validate(prior.model_dump()))
        feed = FeedDependencySignal(
            schema_version="1.0.0",
            dependency_id="dependency:acceptance-feed",
            source=SOURCE,
            canonical_symbol=event.canonical_symbol,
            source_time_utc=available - 1,
            evaluation_time_utc=available,
            connection_state="connected",
            last_heartbeat_time_utc=available - 1,
            source_watermark=event.sequence_number,
            observations=tuple(observations),
            reference_quotes=(),
            symbol_map_failure=None,
            evidence_refs=("acceptance:feed",),
        )
        entitlement = entitlement_signal(
            dependency_id="dependency:acceptance-entitlement",
            source=SOURCE,
            registry=entitlement_registry,
            source_time_utc=available - 1,
            evaluation_time_utc=available,
            evidence_refs=("acceptance:entitlement",),
        )
        session = session_signal(
            dependency_id="dependency:acceptance-session",
            source="registry",
            canonical_symbol=event.canonical_symbol,
            registry=context.registry,
            evaluation_time_utc=available,
        )
        recovery = RecoveryReport(
            schema_version="1.0.0",
            recovered_time_utc=available - 1,
            issues=(),
        )
        storage = storage_signal(
            dependency_id="dependency:acceptance-storage",
            source="local-storage",
            recovery=recovery,
            evaluation_time_utc=available,
            disk_accessible=True,
            disk_writable=True,
            disk_free_bytes=1_000_000,
            queue_operational=True,
            queue_depth=0,
            source_watermark=event.sequence_number,
            evidence_refs=("acceptance:storage",),
        )
        requirements = (
            DependencyRequirement(
                schema_version="1.0.0",
                dependency_id=feed.dependency_id,
                kind="provider-feed",
                source=SOURCE,
                canonical_symbol=event.canonical_symbol,
                expected_source_symbols=(event.source_symbol,),
                expected_watermark_source="provider",
                expected_watermark=event.sequence_number,
                evidence_refs=("acceptance:feed-requirement",),
            ),
            DependencyRequirement(
                schema_version="1.0.0",
                dependency_id=entitlement.dependency_id,
                kind="entitlement",
                source=SOURCE,
                entitlement_policy=POLICY,
                data_classification="normalized",
                required_right="display",
                evidence_refs=("acceptance:entitlement-requirement",),
            ),
            DependencyRequirement(
                schema_version="1.0.0",
                dependency_id=session.dependency_id,
                kind="session",
                source="registry",
                canonical_symbol=event.canonical_symbol,
                allowed_open_sessions=("rth", "gth", "curb"),
                evidence_refs=("acceptance:session-requirement",),
            ),
            DependencyRequirement(
                schema_version="1.0.0",
                dependency_id=storage.dependency_id,
                kind="storage",
                source="local-storage",
                expected_watermark_source="storage",
                expected_watermark=event.sequence_number,
                evidence_refs=("acceptance:storage-requirement",),
            ),
        )
        scenario = event.event_id.split("acceptance-")[-1].rsplit("-", 1)[0]
        missing_by_scenario = {
            "missing-reconnect": "reconnect",
            "missing-baseline": "baseline",
            "missing-reconciliation": "reconciliation",
            "missing-watermark": "watermark",
        }
        proofs = tuple(
            _recovery_proof(
                dependency,
                missing=missing_by_scenario.get(scenario)
                if dependency.dependency_id == feed.dependency_id
                else None,
            )
            for dependency in (feed, entitlement, session, storage)
        )
        return SentinelEvaluationRequest(
            schema_version="1.0.0",
            evaluation_id=f"evaluation:acceptance-{context.order_index}",
            correlation_id=event.correlation_id,
            code_version=context.code_version,
            evaluation_time_utc=available,
            configuration=SentinelConfiguration(
                schema_version="1.0.0",
                configuration_id="configuration:phase-1-acceptance",
                required_dependencies=requirements,
                thresholds=thresholds,
                amber_certainty_multiplier="0.5",
            ),
            feed_signals=(feed,),
            entitlement_signals=(entitlement,),
            session_signals=(session,),
            storage_signals=(storage,),
            previous_health=(),
            recovery_evidence=proofs,
        )

    return build


def _engine() -> ReplayEngine:
    return ReplayEngine(
        code_version=CODE_VERSION,
        registry=load_registry(),
        checkpoint_authenticator=CHECKPOINT_AUTHENTICATOR,
    )


def _run_direct(
    records: tuple[StorageRecord, ...],
    *,
    replay_id: str,
    thresholds: SentinelThresholds,
    as_of_utc: int,
    segment_manifest_sha256: str | None = None,
    seed: int = 0,
    checkpoint=None,
    stop_after: int | None = None,
):
    entitlement = _pipeline_entitlement()
    return _engine().run(
        records,
        replay_id=replay_id,
        source=SOURCE,
        record_type=RECORD_TYPE,
        as_of_utc=as_of_utc,
        entitlement=entitlement,
        timestamp_contract=_pipeline_timestamp_contract(),
        sentinel_request_factory=_sentinel_request_factory(entitlement, thresholds),
        authorization=_authorization(),
        event_time_gap_limit_ns=thresholds.event_time_gap_limit_ns,
        segment_manifest_sha256=segment_manifest_sha256,
        seed=seed,
        checkpoint=checkpoint,
        stop_after=stop_after,
    )


@P1_ACCEPTANCE_01
def test_synthetic_adapter_to_replay_has_exact_cross_session_parity(
    tmp_path: Path,
) -> None:
    times = (
        local_to_utc_ns(dt.date(2026, 11, 25), "10:00", NEW_YORK),
        local_to_utc_ns(dt.date(2026, 11, 26), "10:00", NEW_YORK),
        local_to_utc_ns(dt.date(2026, 11, 27), "08:00", NEW_YORK),
        local_to_utc_ns(dt.date(2026, 11, 28), "07:00", NEW_YORK),
    )
    records = tuple(
        _storage_record(
            index,
            event_time,
            scenario=(
                "normal",
                "pre-early-close",
                "early-close",
                "weekend",
            )[index - 1],
        )
        for index, event_time in enumerate(times, start=1)
    )
    registry = load_registry()
    assert tuple(registry.session_at("SPXW", value) for value in times) == (
        "rth",
        "gth",
        "gth",
        "closed",
    )
    entitlement = _pipeline_entitlement()
    capabilities = _capability_matrix()
    validate_governance_bundle(
        entitlement,
        capabilities,
        TimestampContractRegistry(
            schema_version="1.0.0",
            contracts=(_pipeline_timestamp_contract(),),
        ),
    )
    as_of_utc = records[-1].available_time_utc + 100
    with ParquetSegmentStorage(tmp_path / "history") as storage:
        for record in records:
            storage.write_segment(
                (record,),
                entitlement,
                record.available_time_utc + 10,
            )
        recovery = storage.recover(as_of_utc, quarantine=True)
        assert recovery.issues == ()
        assert len(storage.manifest.segment_manifest()) == 4
        assert (
            storage.manifest.connection.execute("PRAGMA integrity_check").fetchone()[0]
            == "ok"
        )
        reader = DuckDBHistoryReader(storage.layout, memory_limit="64MB")
        fingerprint = reader.manifest_fingerprint(
            "silver",
            SOURCE,
            available_from_utc=records[0].available_time_utc,
            available_to_utc=records[-1].available_time_utc,
        )
        table = reader.read(
            "silver",
            SOURCE,
            available_from_utc=records[0].available_time_utc,
            available_to_utc=records[-1].available_time_utc,
            entitlement=entitlement,
            as_of_utc=as_of_utc,
            purpose="replay",
            timestamp_contract=_pipeline_timestamp_contract(),
        )
        assert table.num_rows == 4
        replay = _engine().run_storage(
            reader,
            layer="silver",
            source=SOURCE,
            record_type=RECORD_TYPE,
            available_from_utc=records[0].available_time_utc,
            available_to_utc=records[-1].available_time_utc,
            entitlement=entitlement,
            as_of_utc=as_of_utc,
            timestamp_contract=_pipeline_timestamp_contract(),
            sentinel_request_factory=_sentinel_request_factory(
                entitlement,
                _thresholds(event_time_gap_limit_ns=DAY_NS),
            ),
            replay_id="replay:phase-1-acceptance",
            event_time_gap_limit_ns=DAY_NS,
            seed=20261211,
        )
    live = _run_direct(
        records,
        replay_id="replay:phase-1-acceptance",
        thresholds=_thresholds(event_time_gap_limit_ns=DAY_NS),
        as_of_utc=as_of_utc,
        segment_manifest_sha256=fingerprint,
        seed=20261211,
    )

    assert canonical_model_bytes(replay) == canonical_model_bytes(live)
    assert [
        item.sentinel_evaluation.gate.status
        for item in replay.state.dispositions
        if item.sentinel_evaluation is not None
    ] == ["GREEN", "GREEN", "GREEN", "RED"]
    early_close_gth = replay.state.dispositions[2]
    assert "time-gap" not in early_close_gth.classifications
    early_close_session = next(
        health
        for health in early_close_gth.sentinel_evaluation.dependency_health
        if health.kind == "session"
    )
    assert "registry-session-kind:gth" in early_close_session.evidence_refs
    assert early_close_session.status == "GREEN"
    assert replay.state.source_watermarks == {SOURCE: records[-1].available_time_utc}
    assert [
        (item.analysis_permitted, str(item.certainty_multiplier))
        for item in replay.state.dispositions
    ] == [(True, "1"), (True, "1"), (True, "1"), (False, "0")]
    assert [
        item.snapshot.quality_state
        for item in replay.state.dispositions
        if item.snapshot is not None
    ] == ["green", "green", "green", "red"]
    assert replay.manifest.source_watermarks == live.manifest.source_watermarks
    assert replay.state.latest_dependency_health == (
        live.state.latest_dependency_health
    )


@P1_ACCEPTANCE_02
def test_faults_suppress_until_all_four_recovery_proofs_match() -> None:
    base = local_to_utc_ns(dt.date(2026, 11, 25), "10:00", NEW_YORK)
    scenarios = (
        "stale",
        "missing-reconnect",
        "missing-baseline",
        "missing-reconciliation",
        "missing-watermark",
        "recovery",
    )
    records = tuple(
        _storage_record(index, base + index * 10, scenario=scenario)
        for index, scenario in enumerate(scenarios, start=1)
    )
    result = _run_direct(
        records,
        replay_id="replay:acceptance-recovery",
        thresholds=_thresholds(event_time_gap_limit_ns=1_000),
        as_of_utc=records[-1].available_time_utc + 10,
    )

    assert [
        item.sentinel_evaluation.gate.status
        for item in result.state.dispositions
        if item.sentinel_evaluation is not None
    ] == ["RED", "RED", "RED", "RED", "RED", "GREEN"]
    assert all(
        item.analysis_permitted is False for item in result.state.dispositions[:-1]
    )
    assert all(
        item.certainty_multiplier == 0 for item in result.state.dispositions[:-1]
    )
    for disposition in result.state.dispositions[1:5]:
        feed = next(
            health
            for health in disposition.sentinel_evaluation.dependency_health
            if health.dependency_id == "dependency:acceptance-feed"
        )
        assert "recovery-proof-incomplete" in {
            reason.reason_code for reason in feed.reason_codes
        }
    final_feed = next(
        health
        for health in result.state.dispositions[
            -1
        ].sentinel_evaluation.dependency_health
        if health.dependency_id == "dependency:acceptance-feed"
    )
    assert "recovery-proof-complete" in {
        reason.reason_code for reason in final_feed.reason_codes
    }
    assert result.state.dispositions[-1].analysis_permitted is True


@P1_ACCEPTANCE_02
def test_sequence_time_gap_duplicates_and_out_of_order_are_explicit() -> None:
    base = local_to_utc_ns(dt.date(2026, 11, 25), "11:00", NEW_YORK)
    first = _storage_record(1, base, scenario="order")
    duplicate = first
    sequence_gap = _storage_record(3, base + 30, scenario="sequence-gap")
    out_of_order = _storage_record(
        2,
        base + 10,
        scenario="out-of-order",
        receipt_offset_ns=40,
    )
    result = _run_direct(
        (sequence_gap, duplicate, first, out_of_order),
        replay_id="replay:acceptance-ordering",
        thresholds=_thresholds(event_time_gap_limit_ns=20),
        as_of_utc=out_of_order.available_time_utc + 10,
    )

    classifications = {
        classification
        for disposition in result.state.dispositions
        for classification in disposition.classifications
    }
    assert {"duplicate", "out-of-order", "late-arrival"} <= classifications
    assert {"sequence-gap", "data-gap", "time-gap"} <= classifications
    gap = next(
        item
        for item in result.state.dispositions
        if "sequence-gap" in item.classifications
    )
    assert gap.analysis_permitted is False
    assert gap.snapshot.missing_data_state == "partial"
    assert result.state.source_watermarks[SOURCE] == (sequence_gap.available_time_utc)


@P1_ACCEPTANCE_03
def test_random_crash_resume_and_hmac_tamper_rejection(
    tmp_path: Path,
) -> None:
    base = local_to_utc_ns(dt.date(2026, 11, 25), "12:00", NEW_YORK)
    records = tuple(
        _storage_record(index, base + index * 10, scenario="resume")
        for index in range(1, 9)
    )
    thresholds = _thresholds(event_time_gap_limit_ns=1_000)
    as_of_utc = records[-1].available_time_utc + 10
    engine = _engine()
    uninterrupted = _run_direct(
        records,
        replay_id="replay:acceptance-checkpoints",
        thresholds=thresholds,
        as_of_utc=as_of_utc,
    )
    checkpoints = random.Random(20261211).sample(range(1, len(records)), 3)
    with SqliteStorage(tmp_path / "checkpoint.sqlite3") as storage:
        store = ReplayCheckpointStore(storage, CHECKPOINT_AUTHENTICATOR)
        for point in checkpoints:
            prefix = _run_direct(
                records,
                replay_id="replay:acceptance-checkpoints",
                thresholds=thresholds,
                as_of_utc=as_of_utc,
                stop_after=point,
            )
            checkpoint = engine.checkpoint(prefix)
            store.save(checkpoint)
            restored = store.load(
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
            resumed = _run_direct(
                records,
                replay_id="replay:acceptance-checkpoints",
                thresholds=thresholds,
                as_of_utc=as_of_utc,
                checkpoint=restored,
            )
            assert canonical_model_bytes(resumed) == canonical_model_bytes(
                uninterrupted
            )
    checkpoint = engine.checkpoint(
        _run_direct(
            records,
            replay_id="replay:acceptance-checkpoints",
            thresholds=thresholds,
            as_of_utc=as_of_utc,
            stop_after=3,
        )
    )
    tampered = checkpoint.model_copy(
        update={"checkpoint_authentication_sha256": "0" * 64}
    )
    with pytest.raises(ReplayCheckpointError, match="authentication"):
        _run_direct(
            records,
            replay_id="replay:acceptance-checkpoints",
            thresholds=thresholds,
            as_of_utc=as_of_utc,
            checkpoint=tampered,
        )
    mutated_payload = checkpoint.model_copy(update={"seed": checkpoint.seed + 1})
    with pytest.raises(ReplayCheckpointError, match="authentication"):
        _run_direct(
            records,
            replay_id="replay:acceptance-checkpoints",
            thresholds=thresholds,
            as_of_utc=as_of_utc,
            checkpoint=mutated_payload,
        )


@P1_ACCEPTANCE_03
def test_future_rows_are_excluded_and_corrupt_parquet_is_quarantined(
    tmp_path: Path,
) -> None:
    base = local_to_utc_ns(dt.date(2026, 11, 25), "13:00", NEW_YORK)
    known = _storage_record(1, base, scenario="known")
    future = _storage_record(2, base + 10_000, scenario="future")
    entitlement = _pipeline_entitlement()
    timestamps = _pipeline_timestamp_contract()
    as_of_utc = known.available_time_utc + 100
    results = []
    checkpoints = []
    for root_name, records in (("known", (known,)), ("mixed", (known, future))):
        with ParquetSegmentStorage(tmp_path / root_name) as storage:
            storage.write_segment(
                records,
                entitlement,
                future.available_time_utc + 10,
            )
            reader = DuckDBHistoryReader(storage.layout)
            table = reader.read(
                "silver",
                SOURCE,
                available_from_utc=known.available_time_utc,
                available_to_utc=future.available_time_utc,
                entitlement=entitlement,
                as_of_utc=as_of_utc,
                purpose="display",
            )
            reader_records = tuple(
                StorageRecord.model_validate(row) for row in table.to_pylist()
            )
            if root_name == "mixed":
                assert len(reader_records) == 2
                assert reader_records[-1].available_time_utc > as_of_utc
            engine = _engine()
            result = _run_direct(
                reader_records,
                replay_id="replay:acceptance-lookahead",
                thresholds=_thresholds(),
                as_of_utc=as_of_utc,
            )
            results.append(result)
            checkpoints.append(engine.checkpoint(result))
    assert canonical_model_bytes(results[0]) == canonical_model_bytes(results[1])
    assert results[1].state.run_input_sha256 == results[0].state.run_input_sha256
    assert checkpoints[1] == checkpoints[0]
    with ParquetSegmentStorage(tmp_path / "corrupt") as storage:
        entry = storage.write_segment(
            (known,),
            entitlement,
            known.available_time_utc + 10,
        )
        segment = tmp_path / "corrupt" / entry.relative_path
        with segment.open("ab") as corrupt_file:
            corrupt_file.write(b"acceptance-corruption")
        reader = DuckDBHistoryReader(storage.layout)
        with pytest.raises(StorageReadError, match="checksum mismatch"):
            reader.read(
                "silver",
                SOURCE,
                available_from_utc=known.available_time_utc,
                available_to_utc=known.available_time_utc,
                entitlement=entitlement,
                as_of_utc=as_of_utc,
                purpose="replay",
                timestamp_contract=timestamps,
            )
        report = storage.recover(as_of_utc, quarantine=True)
        assert "checksum-mismatch" in {issue.issue_kind for issue in report.issues}
        assert not segment.exists()
        assert all(
            issue.quarantined_path
            for issue in report.issues
            if issue.issue_kind == "checksum-mismatch"
        )
        with pytest.raises(StorageReadError, match="missing"):
            reader.read(
                "silver",
                SOURCE,
                available_from_utc=known.available_time_utc,
                available_to_utc=known.available_time_utc,
                entitlement=entitlement,
                as_of_utc=as_of_utc,
                purpose="replay",
                timestamp_contract=timestamps,
            )


def _session_evaluation(
    moment: int,
) -> tuple[
    SessionDependencySignal,
    str,
    bool,
]:
    registry = load_registry()
    signal = session_signal(
        dependency_id="dependency:acceptance-calendar",
        source="registry",
        canonical_symbol="SPXW",
        registry=registry,
        evaluation_time_utc=moment,
    )
    requirement = DependencyRequirement(
        schema_version="1.0.0",
        dependency_id=signal.dependency_id,
        kind="session",
        source="registry",
        canonical_symbol="SPXW",
        allowed_open_sessions=("rth", "gth", "curb"),
        evidence_refs=("acceptance:calendar-requirement",),
    )
    result = evaluate_sentinel(
        SentinelEvaluationRequest(
            schema_version="1.0.0",
            evaluation_id=f"evaluation:calendar-{moment}",
            correlation_id=f"correlation-calendar-{moment}",
            code_version=CODE_VERSION,
            evaluation_time_utc=moment,
            configuration=SentinelConfiguration(
                schema_version="1.0.0",
                configuration_id="configuration:acceptance-calendar",
                required_dependencies=(requirement,),
                thresholds=_thresholds(),
                amber_certainty_multiplier="0.5",
            ),
            session_signals=(signal,),
            previous_health=(),
            recovery_evidence=(
                (_recovery_proof(signal, missing=None),)
                if signal.source_watermark is not None
                else ()
            ),
        )
    )
    return signal, result.gate.status, result.gate.analysis_permitted


@P1_ACCEPTANCE_04
def test_calendar_gaps_closed_weekend_and_authority_never_permit() -> None:
    early_open = local_to_utc_ns(
        dt.date(2026, 11, 27),
        "08:00",
        NEW_YORK,
    )
    early_unverified = local_to_utc_ns(
        dt.date(2026, 11, 27),
        "13:05",
        NEW_YORK,
    )
    weekend = local_to_utc_ns(dt.date(2026, 11, 28), "10:00", NEW_YORK)
    open_signal, open_status, open_permitted = _session_evaluation(early_open)
    unknown_signal, unknown_status, unknown_permitted = _session_evaluation(
        early_unverified
    )
    closed_signal, closed_status, closed_permitted = _session_evaluation(weekend)

    assert (open_signal.session_state, open_status, open_permitted) == (
        "open",
        "GREEN",
        True,
    )
    assert (unknown_signal.session_state, unknown_status, unknown_permitted) == (
        "unknown",
        "UNKNOWN",
        False,
    )
    assert (closed_signal.session_state, closed_status, closed_permitted) == (
        "closed",
        "RED",
        False,
    )
    boundary = assert_authority_boundary(
        {"CERES_READ_ONLY_ACCESS_TOKEN": "synthetic-read-only"}
    )
    assert boundary.advisory_only is True
    assert boundary.broker_write_allowed is False
    assert boundary.order_capable_credential_present is False
    with pytest.raises(ValueError):
        assert_authority_boundary({"BROKER_EXECUTION_TOKEN": "synthetic"})
    public_methods = tuple(name.lower() for name in dir(IbkrSyntheticReadOnlyAdapter))
    assert not any(
        token in method
        for method in public_methods
        for token in (
            "order",
            "transmit",
            "stage",
            "cancel",
            "modify",
            "exercise",
            "broker_write",
        )
    )


@P1_ACCEPTANCE_05
def test_owner_sign_off_scopes_phase_2_without_live_authorization() -> None:
    path = Path(__file__).resolve().parents[1] / "docs" / "phase-1-acceptance.md"
    document = path.read_text(encoding="utf-8")

    assert "Status: APPROVED FOR PHASE 2 START" in document
    assert "OFFLINE DETERMINISTIC SCOPE ONLY" in document
    assert "CI/test evidence does not approve Phase 2" in document
    assert "SEPARATE pending owner decision" in document
    assert "NOT granted" in document
    assert "Status: PENDING OWNER APPROVAL" not in document
    assert "Owner Signature:" not in document
    assert "Approval Date:" not in document
