"""Pure replay ordering, watermark, Sentinel, and checkpoint orchestration."""

from __future__ import annotations

import hashlib
import hmac
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Literal

import pyarrow as pa
from pydantic import TypeAdapter, ValidationError

from ceres_contracts import (
    DuckDBHistoryReader,
    EntitlementRegistry,
    LedgerRecord,
    MarketEvent,
    MarketSnapshot,
    ProviderTimestampContract,
    ReplayManifest,
    SqliteStorage,
    StorageRecord,
)
from ceres_contracts.contracts import CodeVersion, NanosecondTimestamp
from ceres_contracts.storage_contracts import storage_record_canonical_payload
from ceres_registry import Registry, RegistryError, UnverifiedFactError
from ceres_sentinel import (
    DependencyHealth,
    DependencyRequirement,
    SentinelConfiguration,
    SentinelEvaluation,
    SentinelEvaluationRequest,
    evaluate_sentinel,
    rebind_dependency_continuity,
    validate_dependency_continuity,
)

from .models import (
    ReplayCheckpoint,
    ReplayEventDisposition,
    ReplayResult,
    ReplayState,
    SyntheticReplayAuthorization,
    build_checkpoint,
    canonical_payload_bytes,
)

NANOSECOND_ADAPTER = TypeAdapter(NanosecondTimestamp)
CODE_VERSION_ADAPTER = TypeAdapter(CodeVersion)
ZERO = Decimal("0")
ONE = Decimal("1")


class ReplayCheckpointError(RuntimeError):
    """Raised when replay input or a checkpoint cannot be trusted."""


class ReplaySequenceConflictError(ReplayCheckpointError):
    """Raised when one source/instrument sequence has conflicting records."""

    reason_code = "sequence-conflict"

    def __init__(
        self,
        *,
        source: str,
        canonical_symbol: str,
        sequence_number: int,
        evidence_refs: tuple[str, ...],
    ) -> None:
        self.source = source
        self.canonical_symbol = canonical_symbol
        self.sequence_number = sequence_number
        self.evidence_refs = evidence_refs
        super().__init__(
            f"sequence conflict for {source}/{canonical_symbol}/{sequence_number}"
        )


class ReplayCheckpointAuthenticator:
    """Authenticate local replay checkpoints with caller-owned key material."""

    def __init__(self, key: bytes) -> None:
        if not isinstance(key, bytes) or len(key) < 32:
            raise ValueError("checkpoint authentication key must be at least 32 bytes")
        self._key = bytes(key)

    def authenticate(self, payload: bytes) -> str:
        return hmac.new(self._key, payload, hashlib.sha256).hexdigest()

    def verify(self, payload: bytes, authentication: str) -> None:
        expected = self.authenticate(payload)
        if not hmac.compare_digest(expected, authentication):
            raise ReplayCheckpointError(
                "checkpoint authentication failed for the replay key"
            )


@dataclass(frozen=True)
class ReplayEvaluationContext:
    """Deterministic material supplied to the pure Sentinel request builder."""

    replay_id: str
    code_version: str
    storage_record: StorageRecord
    event: MarketEvent
    registry: Registry
    session_kind: str | None
    order_index: int
    arrival_index: int
    source_watermark: int
    classifications: tuple[str, ...]
    gap_start: int | None
    gap_end: int | None
    previous_dependency_health: tuple[DependencyHealth, ...]
    _state_factory: Callable[[], ReplayState] = field(repr=False, compare=False)

    @property
    def state(self) -> ReplayState:
        """Expose the accumulated strict state without eagerly copying it."""
        return self._state_factory()


SentinelRequestFactory = Callable[
    [ReplayEvaluationContext],
    SentinelEvaluationRequest,
]


def canonical_model_bytes(model: object) -> bytes:
    """Return canonical UTF-8 JSON bytes for exact replay comparisons."""
    if isinstance(model, StorageRecord):
        return canonical_payload_bytes(storage_record_canonical_payload(model))
    if not hasattr(model, "model_dump"):
        raise TypeError("model must be a Pydantic model")
    return canonical_payload_bytes(model.model_dump(mode="json"))


@dataclass
class _ReplayAccumulator:
    replay_id: str
    run_input_sha256: str
    segment_manifest_sha256: str
    source: str
    record_type: str
    as_of_utc: int
    seed: int
    checkpoint_epoch: int
    event_time_gap_limit_ns: int
    source_watermarks: dict[str, int] = field(default_factory=dict)
    last_sequence_by_source: dict[str, int] = field(default_factory=dict)
    last_event_time_by_source: dict[str, int] = field(default_factory=dict)
    record_revisions: dict[str, int] = field(default_factory=dict)
    seen_record_sha256: list[str] = field(default_factory=list)
    seen_record_sha256_set: set[str] = field(default_factory=set, repr=False)
    active_event_by_record: dict[str, str] = field(default_factory=dict)
    dispositions: list[ReplayEventDisposition] = field(default_factory=list)
    latest_dependency_health: dict[str, DependencyHealth] = field(default_factory=dict)
    latest_dependency_requirements: dict[str, DependencyRequirement] = field(
        default_factory=dict
    )
    last_snapshot: MarketSnapshot | None = None
    last_sentinel_evaluation: SentinelEvaluation | None = None

    @classmethod
    def from_state(
        cls,
        state: ReplayState,
    ) -> _ReplayAccumulator:
        return cls(
            replay_id=state.replay_id,
            run_input_sha256=state.run_input_sha256,
            segment_manifest_sha256=state.segment_manifest_sha256,
            source=state.source,
            record_type=state.record_type,
            as_of_utc=state.as_of_utc,
            seed=state.seed,
            checkpoint_epoch=state.checkpoint_epoch,
            event_time_gap_limit_ns=state.event_time_gap_limit_ns,
            source_watermarks=dict(state.source_watermarks),
            last_sequence_by_source=dict(state.last_sequence_by_source),
            last_event_time_by_source=dict(state.last_event_time_by_source),
            record_revisions=dict(state.record_revisions),
            seen_record_sha256=list(state.seen_record_sha256),
            seen_record_sha256_set=set(state.seen_record_sha256),
            active_event_by_record=dict(state.active_event_by_record),
            dispositions=list(state.dispositions),
            latest_dependency_health=dict(state.latest_dependency_health),
            latest_dependency_requirements=dict(state.latest_dependency_requirements),
            last_snapshot=state.last_snapshot,
            last_sentinel_evaluation=state.last_sentinel_evaluation,
        )

    def to_state(self) -> ReplayState:
        return ReplayState(
            schema_version="1.0.0",
            replay_id=self.replay_id,
            run_input_sha256=self.run_input_sha256,
            segment_manifest_sha256=self.segment_manifest_sha256,
            source=self.source,
            record_type=self.record_type,
            as_of_utc=self.as_of_utc,
            seed=self.seed,
            checkpoint_epoch=self.checkpoint_epoch,
            event_time_gap_limit_ns=self.event_time_gap_limit_ns,
            processed_count=len(self.dispositions),
            source_watermarks=self.source_watermarks,
            last_sequence_by_source=self.last_sequence_by_source,
            last_event_time_by_source=self.last_event_time_by_source,
            record_revisions=self.record_revisions,
            seen_record_sha256=tuple(self.seen_record_sha256),
            active_event_by_record=self.active_event_by_record,
            active_event_ids=tuple(sorted(self.active_event_by_record.values())),
            dispositions=tuple(self.dispositions),
            latest_dependency_health=self.latest_dependency_health,
            latest_dependency_requirements=self.latest_dependency_requirements,
            last_snapshot=self.last_snapshot,
            last_sentinel_evaluation=self.last_sentinel_evaluation,
        )


class ReplayCheckpointStore:
    """Persist replay checkpoints only through the existing durable ledger."""

    def __init__(
        self,
        storage: SqliteStorage,
        authenticator: ReplayCheckpointAuthenticator,
    ) -> None:
        if not isinstance(storage, SqliteStorage):
            raise TypeError("storage must be a validated SqliteStorage")
        self.storage = storage
        if not isinstance(authenticator, ReplayCheckpointAuthenticator):
            raise TypeError("authenticator must be a ReplayCheckpointAuthenticator")
        self.authenticator = authenticator

    def save(self, checkpoint: ReplayCheckpoint) -> str:
        checkpoint = ReplayCheckpoint.model_validate(checkpoint.model_dump())
        self._verify_authentication(checkpoint)
        record = LedgerRecord(
            schema_version="1.0.0",
            ledger_kind="scheduler-job",
            record_id=checkpoint.checkpoint_id,
            correlation_id=f"correlation-{checkpoint.replay_id}",
            created_time_utc=checkpoint.as_of_utc,
            payload_json=checkpoint.model_dump_json(),
        )
        self.storage.commit_ledger_entry(record)
        return checkpoint.checkpoint_id

    def load(
        self,
        checkpoint_id: str,
        *,
        replay_id: str,
        code_version: str,
        checkpoint_epoch: int,
        source: str,
        record_type: str,
        as_of_utc: int,
        run_input_sha256: str,
        segment_manifest_sha256: str,
    ) -> ReplayCheckpoint:
        record = self.storage.ledger_record(
            "scheduler-job",
            checkpoint_id,
        )
        if record is None:
            raise ReplayCheckpointError(
                f"replay checkpoint is missing: {checkpoint_id}"
            )
        try:
            checkpoint = ReplayCheckpoint.model_validate_json(record.payload_json)
        except ValidationError as error:
            raise ReplayCheckpointError(
                "replay checkpoint failed strict Pydantic validation"
            ) from error
        self._verify_authentication(checkpoint)
        if (
            record.record_id != checkpoint.checkpoint_id
            or record.created_time_utc != checkpoint.as_of_utc
            or record.correlation_id != f"correlation-{checkpoint.replay_id}"
            or record.record_id != checkpoint_id
            or record.payload_json != checkpoint.model_dump_json()
        ):
            raise ReplayCheckpointError(
                "durable ledger key does not match the checkpoint envelope"
            )
        expected = (
            replay_id,
            code_version,
            checkpoint_epoch,
            source,
            record_type,
            as_of_utc,
            run_input_sha256,
            segment_manifest_sha256,
        )
        observed = (
            checkpoint.replay_id,
            checkpoint.code_version,
            checkpoint.checkpoint_epoch,
            checkpoint.source,
            checkpoint.record_type,
            checkpoint.as_of_utc,
            checkpoint.run_input_sha256,
            checkpoint.segment_manifest_sha256,
        )
        if observed != expected:
            raise ReplayCheckpointError(
                "replay checkpoint epoch, source, input, manifest, or code "
                "version does not match the requested run"
            )
        return checkpoint

    def _verify_authentication(self, checkpoint: ReplayCheckpoint) -> None:
        payload = checkpoint.model_dump(
            mode="json",
            exclude={"checkpoint_authentication_sha256"},
        )
        self.authenticator.verify(
            canonical_payload_bytes(payload),
            checkpoint.checkpoint_authentication_sha256,
        )


class ReplayEngine:
    """Deterministic availability-time replay with fail-closed Sentinel gating."""

    def __init__(
        self,
        *,
        code_version: str,
        registry: Registry,
        checkpoint_authenticator: ReplayCheckpointAuthenticator | None = None,
    ) -> None:
        if not isinstance(registry, Registry):
            raise TypeError("registry must be a validated ceres_registry.Registry")
        self.code_version = CODE_VERSION_ADAPTER.validate_python(code_version)
        self.registry = registry
        self.checkpoint_authenticator = checkpoint_authenticator

    def _require_checkpoint_authenticator(
        self,
    ) -> ReplayCheckpointAuthenticator:
        if not isinstance(
            self.checkpoint_authenticator,
            ReplayCheckpointAuthenticator,
        ):
            raise ReplayCheckpointError(
                "checkpoint operations require a caller-supplied authenticator"
            )
        return self.checkpoint_authenticator

    def _verify_checkpoint_authentication(
        self,
        checkpoint: ReplayCheckpoint,
    ) -> None:
        authenticator = self._require_checkpoint_authenticator()
        payload = checkpoint.model_dump(
            mode="json",
            exclude={"checkpoint_authentication_sha256"},
        )
        authenticator.verify(
            canonical_payload_bytes(payload),
            checkpoint.checkpoint_authentication_sha256,
        )

    def run(
        self,
        records: Sequence[StorageRecord],
        *,
        replay_id: str,
        source: str,
        record_type: str,
        as_of_utc: NanosecondTimestamp,
        entitlement: EntitlementRegistry,
        timestamp_contract: ProviderTimestampContract,
        sentinel_request_factory: SentinelRequestFactory,
        authorization: SyntheticReplayAuthorization,
        event_time_gap_limit_ns: int,
        segment_manifest_sha256: str | None = None,
        seed: int = 0,
        checkpoint: ReplayCheckpoint | None = None,
        checkpoint_epoch: int = 0,
        stop_after: int | None = None,
    ) -> ReplayResult:
        authorization = SyntheticReplayAuthorization.model_validate(
            authorization.model_dump()
            if isinstance(authorization, SyntheticReplayAuthorization)
            else authorization
        )
        return self._run(
            records,
            replay_id=replay_id,
            source=source,
            record_type=record_type,
            as_of_utc=as_of_utc,
            entitlement=entitlement,
            timestamp_contract=timestamp_contract,
            sentinel_request_factory=sentinel_request_factory,
            event_time_gap_limit_ns=event_time_gap_limit_ns,
            authorization=authorization,
            seed=seed,
            segment_manifest_sha256=segment_manifest_sha256,
            checkpoint=checkpoint,
            checkpoint_epoch=checkpoint_epoch,
            stop_after=stop_after,
        )

    def run_storage(
        self,
        reader: DuckDBHistoryReader,
        *,
        layer: Literal["silver"],
        source: str,
        record_type: str,
        available_from_utc: NanosecondTimestamp,
        available_to_utc: NanosecondTimestamp,
        entitlement: EntitlementRegistry,
        as_of_utc: NanosecondTimestamp,
        timestamp_contract: ProviderTimestampContract,
        sentinel_request_factory: SentinelRequestFactory,
        replay_id: str,
        event_time_gap_limit_ns: int,
        seed: int = 0,
        checkpoint: ReplayCheckpoint | None = None,
        checkpoint_epoch: int = 0,
        stop_after: int | None = None,
    ) -> ReplayResult:
        if not isinstance(reader, DuckDBHistoryReader):
            raise TypeError("reader must be a DuckDBHistoryReader")
        if layer != "silver":
            raise ReplayCheckpointError(
                "manifest-backed replay accepts normalized Silver only"
            )
        manifest_before = reader.manifest_fingerprint(
            layer,
            source,
            available_from_utc=available_from_utc,
            available_to_utc=available_to_utc,
            record_type=record_type,
        )
        table = reader.read(
            layer,
            source,
            available_from_utc=available_from_utc,
            available_to_utc=available_to_utc,
            entitlement=entitlement,
            as_of_utc=as_of_utc,
            purpose="replay",
            timestamp_contract=timestamp_contract,
            record_type=record_type,
        )
        records = self._records_from_arrow(table)
        manifest_sha256 = reader.manifest_fingerprint(
            layer,
            source,
            available_from_utc=available_from_utc,
            available_to_utc=available_to_utc,
            record_type=record_type,
        )
        if manifest_sha256 != manifest_before:
            raise ReplayCheckpointError(
                "storage manifest changed during replay admission"
            )
        return self._run(
            records,
            replay_id=replay_id,
            source=source,
            record_type=record_type,
            as_of_utc=as_of_utc,
            entitlement=entitlement,
            timestamp_contract=timestamp_contract,
            sentinel_request_factory=sentinel_request_factory,
            event_time_gap_limit_ns=event_time_gap_limit_ns,
            authorization=None,
            seed=seed,
            segment_manifest_sha256=manifest_sha256,
            checkpoint=checkpoint,
            checkpoint_epoch=checkpoint_epoch,
            stop_after=stop_after,
        )

    def _run(
        self,
        records: Sequence[StorageRecord],
        *,
        replay_id: str,
        source: str,
        record_type: str,
        as_of_utc: NanosecondTimestamp,
        entitlement: EntitlementRegistry,
        timestamp_contract: ProviderTimestampContract,
        sentinel_request_factory: SentinelRequestFactory,
        event_time_gap_limit_ns: int,
        authorization: SyntheticReplayAuthorization | None,
        segment_manifest_sha256: str | None = None,
        seed: int = 0,
        checkpoint: ReplayCheckpoint | None = None,
        checkpoint_epoch: int = 0,
        stop_after: int | None = None,
    ) -> ReplayResult:
        as_of_utc = NANOSECOND_ADAPTER.validate_python(as_of_utc)
        if (
            isinstance(event_time_gap_limit_ns, bool)
            or not isinstance(event_time_gap_limit_ns, int)
            or event_time_gap_limit_ns <= 0
            or event_time_gap_limit_ns > 2**63 - 1
        ):
            raise ValueError("event_time_gap_limit_ns must be a positive int64")
        admitted = self._admitted_records(records, as_of_utc)
        if not admitted:
            raise ReplayCheckpointError(
                "replay has no records available at the as-of boundary"
            )
        self._validate_run_boundary(
            admitted,
            source=source,
            record_type=record_type,
            as_of_utc=as_of_utc,
            entitlement=entitlement,
            timestamp_contract=timestamp_contract,
            authorization=authorization,
        )
        ordered = self._ordered_records(admitted)
        self._reject_sequence_conflicts(ordered)
        canonical_records = [record for _, record in ordered]
        input_sha256 = hashlib.sha256(
            canonical_payload_bytes(
                [
                    storage_record_canonical_payload(record)
                    for record in canonical_records
                ]
            )
        ).hexdigest()
        manifest_sha256 = segment_manifest_sha256 or input_sha256
        if isinstance(stop_after, bool) or (
            stop_after is not None
            and (not isinstance(stop_after, int) or stop_after < 0)
        ):
            raise ValueError("stop_after must be a non-negative integer")
        if checkpoint is not None:
            self._verify_checkpoint_authentication(checkpoint)
            checkpoint = ReplayCheckpoint.model_validate(checkpoint.model_dump())
            self._validate_checkpoint(
                checkpoint,
                replay_id=replay_id,
                source=source,
                record_type=record_type,
                as_of_utc=as_of_utc,
                checkpoint_epoch=checkpoint_epoch,
                run_input_sha256=input_sha256,
                segment_manifest_sha256=manifest_sha256,
                seed=seed,
                event_time_gap_limit_ns=event_time_gap_limit_ns,
            )
            self._validate_checkpoint_prefix(checkpoint, ordered)
            accumulator = _ReplayAccumulator.from_state(checkpoint.state)
            prefix_count = checkpoint.state.processed_count
        else:
            accumulator = _ReplayAccumulator(
                replay_id=replay_id,
                run_input_sha256=input_sha256,
                segment_manifest_sha256=manifest_sha256,
                source=source,
                record_type=record_type,
                as_of_utc=as_of_utc,
                checkpoint_epoch=checkpoint_epoch,
                seed=seed,
                event_time_gap_limit_ns=event_time_gap_limit_ns,
            )
            prefix_count = 0
        target_count = (
            len(ordered)
            if stop_after is None
            else min(
                stop_after,
                len(ordered),
            )
        )
        if prefix_count > target_count:
            raise ReplayCheckpointError(
                "requested prefix ends before the persisted checkpoint"
            )
        for order_index, record in ordered[prefix_count:target_count]:
            self._process_record(
                accumulator,
                record,
                order_index=order_index,
                arrival_index=order_index,
                sentinel_request_factory=sentinel_request_factory,
            )
        state = accumulator.to_state()
        return ReplayResult(
            schema_version="1.0.0",
            replay_id=replay_id,
            manifest=self._manifest(
                replay_id=replay_id,
                seed=seed,
                as_of_utc=as_of_utc,
                state=state,
            ),
            state=state,
        )

    def checkpoint(
        self,
        result: ReplayResult,
        *,
        segment_manifest_sha256: str | None = None,
    ) -> ReplayCheckpoint:
        authenticator = self._require_checkpoint_authenticator()
        return build_checkpoint(
            replay_id=result.replay_id,
            code_version=self.code_version,
            checkpoint_epoch=result.state.checkpoint_epoch,
            source=result.state.source,
            record_type=result.state.record_type,
            as_of_utc=result.state.as_of_utc,
            segment_manifest_sha256=segment_manifest_sha256
            or result.state.segment_manifest_sha256,
            state=result.state,
            authenticate=authenticator.authenticate,
        )

    @staticmethod
    def _record_sort_key(record: StorageRecord) -> tuple[object, ...]:
        record_bytes = canonical_model_bytes(record)
        return (
            record.available_time_utc,
            record.received_time_utc,
            record.provider_time_utc,
            record.event_time_utc,
            record.source,
            record.canonical_symbol or "",
            record.source_symbol or "",
            record.sequence_number,
            record.record_id,
            record.revision,
            record.correlation_id,
            record.entitlement_policy,
            record.storage_layer,
            record.data_classification,
            hashlib.sha256(record_bytes).hexdigest(),
        )

    @staticmethod
    def _admitted_records(
        records: Sequence[StorageRecord],
        as_of_utc: int,
    ) -> tuple[StorageRecord, ...]:
        admitted: list[StorageRecord] = []
        for raw_record in records:
            if isinstance(raw_record, StorageRecord):
                if raw_record.available_time_utc > as_of_utc:
                    continue
                record = StorageRecord.model_validate(raw_record.model_dump())
            else:
                if not isinstance(raw_record, Mapping):
                    raise TypeError(
                        "replay input records must be StorageRecord or mappings"
                    )
                available = raw_record.get("available_time_utc")
                if isinstance(available, int) and available > as_of_utc:
                    continue
                record = StorageRecord.model_validate(raw_record)
                if record.available_time_utc > as_of_utc:
                    continue
            admitted.append(record)
        return tuple(admitted)

    @classmethod
    def _ordered_records(
        cls,
        records: tuple[StorageRecord, ...],
    ) -> tuple[tuple[int, StorageRecord], ...]:
        ordered = tuple(sorted(records, key=cls._record_sort_key))
        return tuple(enumerate(ordered))

    @staticmethod
    def _reject_sequence_conflicts(
        ordered: Sequence[tuple[int, StorageRecord]],
    ) -> None:
        groups: dict[tuple[str, str, int], list[StorageRecord]] = {}
        for _, record in ordered:
            key = (
                record.source,
                record.canonical_symbol or "",
                record.sequence_number,
            )
            groups.setdefault(key, []).append(record)
        for (source, canonical_symbol, sequence_number), records in groups.items():
            evidence = tuple(
                sorted(
                    {
                        "record-sha256:"
                        + hashlib.sha256(canonical_model_bytes(record)).hexdigest()
                        for record in records
                    }
                )
            )
            if len(evidence) > 1:
                raise ReplaySequenceConflictError(
                    source=source,
                    canonical_symbol=canonical_symbol,
                    sequence_number=sequence_number,
                    evidence_refs=evidence,
                )

    def _validate_run_boundary(
        self,
        records: tuple[StorageRecord, ...],
        *,
        source: str,
        record_type: str,
        as_of_utc: int,
        entitlement: EntitlementRegistry,
        timestamp_contract: ProviderTimestampContract,
        authorization: SyntheticReplayAuthorization | None,
    ) -> None:
        if any(record.source != source for record in records):
            raise ReplayCheckpointError("replay records contain a mismatched source")
        if any(record.record_type != record_type for record in records):
            raise ReplayCheckpointError(
                "replay records contain a mismatched record type"
            )
        if any(
            record.storage_layer != "silver"
            or record.data_classification != "normalized"
            for record in records
        ):
            raise ReplayCheckpointError("replay accepts normalized Silver records only")
        entitlement = EntitlementRegistry.model_validate(entitlement.model_dump())
        matches = [
            item
            for item in entitlement.records
            if item.source == source
            and all(
                item.entitlement_policy == record.entitlement_policy
                for record in records
            )
        ]
        if len(matches) != 1:
            raise ReplayCheckpointError(
                "entitlement registry does not contain one exact source/policy row"
            )
        provider_entitlement = matches[0]
        if (
            provider_entitlement.data_classification != "normalized"
            or not provider_entitlement.allows_storage(as_of_utc)
            or not provider_entitlement.allows_display(as_of_utc)
            or provider_entitlement.retention_right != "allowed"
            or provider_entitlement.retention_days is None
        ):
            raise ReplayCheckpointError(
                "provider entitlement does not authorize replay storage/display"
            )
        timestamp_contract = ProviderTimestampContract.model_validate(
            timestamp_contract.model_dump()
        )
        if (
            timestamp_contract.source != source
            or timestamp_contract.record_type != record_type
            or not timestamp_contract.is_strict_replay_eligible(as_of_utc)
        ):
            raise ReplayCheckpointError(
                "timestamp contract does not authorize strict replay"
            )
        if authorization is not None and (
            authorization.source != source
            or authorization.record_type != record_type
            or any(
                record.entitlement_policy != authorization.entitlement_policy
                for record in records
            )
        ):
            raise ReplayCheckpointError(
                "synthetic authorization does not match replay input"
            )

    def _validate_checkpoint_prefix(
        self,
        checkpoint: ReplayCheckpoint,
        ordered: Sequence[tuple[int, StorageRecord]],
    ) -> None:
        state = checkpoint.state
        prefix_count = state.processed_count
        if prefix_count > len(ordered):
            raise ReplayCheckpointError(
                "checkpoint processed count exceeds the replay input"
            )
        if any(
            watermark > state.as_of_utc
            for watermark in state.source_watermarks.values()
        ):
            raise ReplayCheckpointError(
                "checkpoint watermark exceeds the replay as_of boundary"
            )
        derived = _ReplayAccumulator(
            replay_id=state.replay_id,
            run_input_sha256=state.run_input_sha256,
            segment_manifest_sha256=state.segment_manifest_sha256,
            source=state.source,
            record_type=state.record_type,
            as_of_utc=state.as_of_utc,
            seed=state.seed,
            checkpoint_epoch=state.checkpoint_epoch,
            event_time_gap_limit_ns=state.event_time_gap_limit_ns,
        )
        evaluation_ids: set[str] = set()
        for order_index, (_, record) in enumerate(ordered[:prefix_count]):
            disposition = state.dispositions[order_index]
            if (
                disposition.order_index != order_index
                or disposition.arrival_index != order_index
                or canonical_model_bytes(disposition.storage_record)
                != canonical_model_bytes(record)
            ):
                raise ReplayCheckpointError(
                    "checkpoint prefix does not match canonical replay order"
                )
            event = self._validated_market_event(record)
            (
                expected_classifications,
                expected_gap_start,
                expected_gap_end,
                fingerprint,
                expected_watermark,
                ignored,
            ) = self._classify_record(derived, record)
            if ignored:
                expected_classifications = list(expected_classifications)
                expected_reason_codes = tuple(
                    "replay-" + item.replace("_", "-")
                    for item in expected_classifications
                )
                if (
                    disposition.classifications != tuple(expected_classifications)
                    or disposition.gap_start != expected_gap_start
                    or disposition.gap_end != expected_gap_end
                    or disposition.event is not None
                    or disposition.snapshot is not None
                    or disposition.sentinel_evaluation is not None
                    or disposition.sentinel_configuration is not None
                    or disposition.sentinel_requirements
                    or disposition.analysis_permitted
                    or disposition.certainty_multiplier != ZERO
                    or disposition.reason_codes != expected_reason_codes
                    or disposition.evidence_refs != (f"record-sha256:{fingerprint}",)
                    or disposition.source_watermark
                    != derived.source_watermarks.get(record.source, 0)
                ):
                    raise ReplayCheckpointError(
                        "checkpoint ignored disposition is not replay-derived"
                    )
                derived.dispositions.append(disposition)
                continue
            expected_classifications.insert(0, "accepted")
            if (
                disposition.classifications != tuple(expected_classifications)
                or disposition.gap_start != expected_gap_start
                or disposition.gap_end != expected_gap_end
                or disposition.reason_codes
                or disposition.evidence_refs
            ):
                raise ReplayCheckpointError(
                    "checkpoint accepted disposition classifications are invalid"
                )
            evaluation = disposition.sentinel_evaluation
            snapshot = disposition.snapshot
            configuration = disposition.sentinel_configuration
            if (
                disposition.event != event
                or evaluation is None
                or configuration is None
                or snapshot is None
            ):
                raise ReplayCheckpointError(
                    "checkpoint accepted disposition is incomplete"
                )
            if evaluation.evaluation_id in evaluation_ids:
                raise ReplayCheckpointError(
                    "checkpoint reuses a Sentinel evaluation ID"
                )
            evaluation_ids.add(evaluation.evaluation_id)
            self._validate_checkpoint_evaluation(
                disposition,
                configuration,
                evaluation,
                snapshot,
            )
            if disposition.source_watermark != expected_watermark:
                raise ReplayCheckpointError(
                    "checkpoint disposition watermark is not replay-derived"
                )
            expected_snapshot = self._snapshot(
                event,
                evaluation,
                expected_watermark,
                disposition.classifications,
            )
            if canonical_model_bytes(snapshot) != canonical_model_bytes(
                expected_snapshot
            ):
                raise ReplayCheckpointError(
                    "checkpoint snapshot is not deterministically replay-derived"
                )
            self._advance_source_cursor(derived, record, expected_watermark)
            derived.record_revisions[record.record_id] = record.revision
            if fingerprint not in derived.seen_record_sha256_set:
                derived.seen_record_sha256.append(fingerprint)
                derived.seen_record_sha256_set.add(fingerprint)
            derived.active_event_by_record[record.record_id] = event.event_id
            requirements = {
                requirement.dependency_id: requirement
                for requirement in disposition.sentinel_requirements
            }
            configured_requirements = {
                requirement.dependency_id: requirement
                for requirement in configuration.required_dependencies
            }
            if requirements != configured_requirements or set(requirements) != {
                health.dependency_id for health in evaluation.dependency_health
            }:
                raise ReplayCheckpointError(
                    "checkpoint dependency requirements do not match health"
                )
            for health in evaluation.dependency_health:
                try:
                    validate_dependency_continuity(
                        health,
                        requirements[health.dependency_id],
                    )
                except ValueError as error:
                    raise ReplayCheckpointError(
                        "checkpoint dependency health continuity is invalid"
                    ) from error
                derived.latest_dependency_health[health.dependency_id] = health
                derived.latest_dependency_requirements[health.dependency_id] = (
                    requirements[health.dependency_id]
                )
            derived.last_snapshot = snapshot
            derived.last_sentinel_evaluation = evaluation
            derived.dispositions.append(disposition)
        derived_state = derived.to_state()
        if canonical_model_bytes(state) != canonical_model_bytes(derived_state):
            raise ReplayCheckpointError(
                "checkpoint state is not derived from its authoritative prefix"
            )

    def _validate_checkpoint_evaluation(
        self,
        disposition: ReplayEventDisposition,
        configuration: SentinelConfiguration,
        evaluation: SentinelEvaluation,
        snapshot: MarketSnapshot,
    ) -> None:
        gate = evaluation.gate
        expected_permitted = gate.status in {"GREEN", "AMBER"}
        expected_suppressed = not expected_permitted
        effective = "RED" if gate.status == "UNKNOWN" else gate.status
        if (
            gate.effective_status != effective
            or gate.analysis_permitted != expected_permitted
            or gate.new_advice_suppressed != expected_suppressed
            or disposition.analysis_permitted != expected_permitted
            or disposition.certainty_multiplier != gate.certainty_multiplier
        ):
            raise ReplayCheckpointError(
                "checkpoint gate state disagrees with its Sentinel status"
            )
        if gate.status in {"RED", "UNKNOWN"} and (
            gate.analysis_permitted or disposition.analysis_permitted
        ):
            raise ReplayCheckpointError(
                "checkpoint permits analysis for RED or UNKNOWN Sentinel status"
            )
        if snapshot.quality_state != gate.status.lower():
            raise ReplayCheckpointError(
                "checkpoint snapshot quality disagrees with Sentinel status"
            )
        if (
            snapshot.correlation_id != disposition.storage_record.correlation_id
            or snapshot.canonical_symbol != disposition.storage_record.canonical_symbol
            or snapshot.entitlement_policy
            != disposition.storage_record.entitlement_policy
            or snapshot.creation_time_utc
            != disposition.storage_record.available_time_utc
            or snapshot.market_event_ids != (disposition.storage_record.record_id,)
        ):
            raise ReplayCheckpointError(
                "checkpoint snapshot is not bound to its authoritative event"
            )
        health_statuses = tuple(
            health.status for health in evaluation.dependency_health
        )
        if health_statuses:
            rank = {"GREEN": 0, "AMBER": 1, "RED": 2, "UNKNOWN": 3}
            aggregate = max(health_statuses, key=rank.__getitem__)
            if gate.status != aggregate:
                raise ReplayCheckpointError(
                    "checkpoint gate is not the aggregate dependency state"
                )
        if (
            evaluation.code_version != self.code_version
            or evaluation.evaluation_time_utc
            != disposition.storage_record.available_time_utc
            or evaluation.correlation_id != disposition.storage_record.correlation_id
        ):
            raise ReplayCheckpointError(
                "checkpoint Sentinel evaluation is not event-bound"
            )
        health_ids = {health.dependency_id for health in evaluation.dependency_health}
        requirement_ids = {
            requirement.dependency_id
            for requirement in configuration.required_dependencies
        }
        if health_ids != requirement_ids:
            raise ReplayCheckpointError(
                "checkpoint Sentinel health is incomplete for its configuration"
            )
        for health in evaluation.dependency_health:
            if (
                health.evaluation_id != evaluation.evaluation_id
                or health.configuration_id != configuration.configuration_id
                or health.code_version != self.code_version
                or health.evaluation_time_utc
                != disposition.storage_record.available_time_utc
            ):
                raise ReplayCheckpointError(
                    "checkpoint dependency health is not evaluation-bound"
                )

    def _process_record(
        self,
        accumulator: _ReplayAccumulator,
        record: StorageRecord,
        *,
        order_index: int,
        arrival_index: int,
        sentinel_request_factory: SentinelRequestFactory,
    ) -> None:
        event = self._validated_market_event(record)
        (
            classifications,
            gap_start,
            gap_end,
            fingerprint,
            source_watermark,
            ignored,
        ) = self._classify_record(
            accumulator,
            record,
        )
        if ignored:
            self._append_disposition(
                accumulator,
                ReplayEventDisposition(
                    schema_version="1.0.0",
                    arrival_index=arrival_index,
                    order_index=order_index,
                    storage_record=record,
                    event=None,
                    classifications=tuple(classifications),
                    gap_start=gap_start,
                    gap_end=gap_end,
                    source_watermark=accumulator.source_watermarks.get(
                        record.source,
                        0,
                    ),
                    snapshot=None,
                    sentinel_evaluation=None,
                    sentinel_configuration=None,
                    sentinel_requirements=(),
                    analysis_permitted=False,
                    certainty_multiplier=ZERO,
                    reason_codes=tuple(
                        "replay-" + item.replace("_", "-") for item in classifications
                    ),
                    evidence_refs=(f"record-sha256:{fingerprint}",),
                ),
            )
            return
        if record.record_type == "rate" and event.event_type == "macro":
            session_kind: str | None = None
        else:
            try:
                session_kind = self.registry.session_at(
                    event.canonical_symbol,
                    event.available_time_utc,
                )
            except (RegistryError, UnverifiedFactError) as error:
                raise ReplayCheckpointError(
                    "registry session or calendar state is unavailable for replay"
                ) from error
        classifications.insert(0, "accepted")
        previous_health = tuple(
            sorted(
                accumulator.latest_dependency_health.values(),
                key=lambda health: health.dependency_id,
            )
        )
        context = ReplayEvaluationContext(
            replay_id=accumulator.replay_id,
            code_version=self.code_version,
            storage_record=record,
            event=event,
            registry=self.registry,
            session_kind=session_kind,
            order_index=order_index,
            arrival_index=arrival_index,
            source_watermark=source_watermark,
            classifications=tuple(classifications),
            gap_start=gap_start,
            gap_end=gap_end,
            previous_dependency_health=previous_health,
            _state_factory=accumulator.to_state,
        )
        request = sentinel_request_factory(context)
        if not isinstance(request, SentinelEvaluationRequest):
            raise TypeError(
                "sentinel_request_factory must return SentinelEvaluationRequest"
            )
        required_ids = {
            requirement.dependency_id
            for requirement in request.configuration.required_dependencies
        }
        requirements_by_id = {
            requirement.dependency_id: requirement
            for requirement in request.configuration.required_dependencies
        }
        expected_previous = tuple(
            rebind_dependency_continuity(
                accumulator.latest_dependency_health[dependency_id],
                accumulator.latest_dependency_requirements[dependency_id],
                requirements_by_id[dependency_id],
            )
            for dependency_id in sorted(required_ids)
            if dependency_id in accumulator.latest_dependency_health
            and dependency_id in accumulator.latest_dependency_requirements
        )
        if request.previous_health and request.previous_health != expected_previous:
            raise ReplayCheckpointError(
                "Sentinel request attempted to replace replay continuity health"
            )
        request_payload = request.model_dump(mode="python")
        request_payload["previous_health"] = expected_previous
        request = SentinelEvaluationRequest.model_validate(request_payload)
        if (
            request.evaluation_time_utc != record.available_time_utc
            or request.correlation_id != event.correlation_id
            or request.code_version != self.code_version
        ):
            raise ReplayCheckpointError(
                "Sentinel request is not bound to the replay event boundary"
            )
        evaluation = evaluate_sentinel(request)
        if {"sequence-gap", "data-gap", "time-gap"} & set(
            classifications
        ) and evaluation.gate.status == "GREEN":
            raise ReplayCheckpointError(
                "Sentinel cannot report GREEN for an explicit replay data gap"
            )
        if session_kind in {"closed", "midday-halt"} and (
            evaluation.gate.analysis_permitted
        ):
            raise ReplayCheckpointError(
                "Sentinel cannot permit analysis outside an allowed registry session"
            )
        if event.quality_state in {"red", "unknown"} and (
            evaluation.gate.analysis_permitted
        ):
            raise ReplayCheckpointError(
                "Sentinel cannot permit analysis for red or unknown event quality"
            )
        if event.quality_state == "amber" and evaluation.gate.status == "GREEN":
            raise ReplayCheckpointError("Sentinel cannot ignore amber event quality")
        snapshot = self._snapshot(
            event,
            evaluation,
            source_watermark,
            classifications,
        )
        disposition = ReplayEventDisposition(
            schema_version="1.0.0",
            arrival_index=arrival_index,
            order_index=order_index,
            storage_record=record,
            event=event,
            classifications=tuple(classifications),
            gap_start=gap_start,
            gap_end=gap_end,
            source_watermark=source_watermark,
            snapshot=snapshot,
            sentinel_evaluation=evaluation,
            sentinel_configuration=request.configuration,
            sentinel_requirements=request.configuration.required_dependencies,
            analysis_permitted=evaluation.gate.analysis_permitted,
            certainty_multiplier=evaluation.gate.certainty_multiplier,
            reason_codes=(),
            evidence_refs=(),
        )
        self._advance_source_cursor(accumulator, record, source_watermark)
        accumulator.record_revisions[record.record_id] = record.revision
        accumulator.seen_record_sha256.append(fingerprint)
        accumulator.seen_record_sha256_set.add(fingerprint)
        accumulator.active_event_by_record[record.record_id] = event.event_id
        for health in evaluation.dependency_health:
            accumulator.latest_dependency_health[health.dependency_id] = health
        for requirement in request.configuration.required_dependencies:
            accumulator.latest_dependency_requirements[requirement.dependency_id] = (
                requirement
            )
        accumulator.last_snapshot = snapshot
        accumulator.last_sentinel_evaluation = evaluation
        self._append_disposition(accumulator, disposition)

    @staticmethod
    def _validated_market_event(record: StorageRecord) -> MarketEvent:
        try:
            event = MarketEvent.model_validate_json(record.payload_json)
        except ValidationError as error:
            raise ReplayCheckpointError(
                "stored replay payload is not a valid MarketEvent"
            ) from error
        envelope_fields = (
            "event_id",
            "source",
            "source_symbol",
            "canonical_symbol",
            "sequence_number",
            "event_time_utc",
            "provider_time_utc",
            "received_time_utc",
            "available_time_utc",
            "correlation_id",
            "entitlement_policy",
        )
        for field_name in envelope_fields:
            outer_name = "record_id" if field_name == "event_id" else field_name
            if getattr(event, field_name) != getattr(record, outer_name):
                raise ReplayCheckpointError(
                    f"storage envelope field {field_name} does not match "
                    "canonical MarketEvent payload"
                )
        return event

    @staticmethod
    def _classify_record(
        accumulator: _ReplayAccumulator,
        record: StorageRecord,
    ) -> tuple[list[str], int | None, int | None, str, int, bool]:
        fingerprint = hashlib.sha256(canonical_model_bytes(record)).hexdigest()
        source_watermark = max(
            accumulator.source_watermarks.get(record.source, 0),
            record.available_time_utc,
        )
        classifications: list[str] = []
        gap_start: int | None = None
        gap_end: int | None = None
        if fingerprint in accumulator.seen_record_sha256_set:
            classifications.append("duplicate")
        prior_sequence = accumulator.last_sequence_by_source.get(record.source)
        prior_event_time = accumulator.last_event_time_by_source.get(record.source)
        if prior_sequence is not None and record.sequence_number < prior_sequence:
            classifications.extend(("out-of-order", "late-arrival"))
        if prior_event_time is not None and record.event_time_utc < prior_event_time:
            classifications.append("late-arrival")
        if prior_sequence is not None and record.sequence_number > prior_sequence + 1:
            classifications.extend(("sequence-gap", "data-gap"))
            gap_start = prior_sequence + 1
            gap_end = record.sequence_number - 1
        if (
            prior_event_time is not None
            and record.event_time_utc
            > prior_event_time + accumulator.event_time_gap_limit_ns
        ):
            classifications.append("time-gap")
        prior_revision = accumulator.record_revisions.get(record.record_id)
        if prior_revision is not None:
            if record.revision > prior_revision:
                classifications.append("correction")
            elif fingerprint not in accumulator.seen_record_sha256_set:
                classifications.append("invalid")
        classifications = list(dict.fromkeys(classifications))
        # A higher revision that keeps the accepted event time is applied at
        # its available_time boundary. Conflicting or non-correction late
        # records stay ignored.
        valid_late_correction = (
            "correction" in classifications
            and fingerprint not in accumulator.seen_record_sha256_set
            and "invalid" not in classifications
            and ReplayEngine._preserves_accepted_event_time(accumulator, record)
        )
        ignore_labels = {"duplicate", "invalid"}
        if not valid_late_correction:
            ignore_labels.update(("out-of-order", "late-arrival"))
        ignored = bool(set(classifications) & ignore_labels)
        return (
            classifications,
            gap_start,
            gap_end,
            fingerprint,
            source_watermark,
            ignored,
        )

    @staticmethod
    def _preserves_accepted_event_time(
        accumulator: _ReplayAccumulator,
        record: StorageRecord,
    ) -> bool:
        prior_revision = accumulator.record_revisions.get(record.record_id)
        if prior_revision is None or record.revision <= prior_revision:
            return False
        for disposition in reversed(accumulator.dispositions):
            stored = disposition.storage_record
            if (
                stored.record_id == record.record_id
                and stored.revision == prior_revision
                and disposition.event is not None
                and "accepted" in disposition.classifications
            ):
                return disposition.event.event_time_utc == record.event_time_utc
        return False

    @staticmethod
    def _advance_source_cursor(
        accumulator: _ReplayAccumulator,
        record: StorageRecord,
        source_watermark: int,
    ) -> None:
        accumulator.source_watermarks[record.source] = source_watermark
        current_sequence = accumulator.last_sequence_by_source.get(record.source)
        if current_sequence is None or record.sequence_number >= current_sequence:
            accumulator.last_sequence_by_source[record.source] = record.sequence_number
        current_event_time = accumulator.last_event_time_by_source.get(record.source)
        if current_event_time is None or record.event_time_utc >= current_event_time:
            accumulator.last_event_time_by_source[record.source] = record.event_time_utc

    @staticmethod
    def _append_disposition(
        accumulator: _ReplayAccumulator,
        disposition: ReplayEventDisposition,
    ) -> None:
        accumulator.dispositions.append(disposition)

    @staticmethod
    def _snapshot(
        event: MarketEvent,
        evaluation: SentinelEvaluation,
        source_watermark: int,
        classifications: Sequence[str],
    ) -> MarketSnapshot:
        quality = evaluation.gate.status.lower()
        uncertainty = ONE - evaluation.gate.certainty_multiplier
        snapshot_payload = {
            "correlation_id": event.correlation_id,
            "event_id": event.event_id,
            "quality_state": quality,
            "source_watermark": source_watermark,
            "available_time_utc": event.available_time_utc,
        }
        digest = hashlib.sha256(
            canonical_payload_bytes(snapshot_payload),
        ).hexdigest()
        return MarketSnapshot(
            schema_version="1.0.0",
            snapshot_id=f"snapshot:{digest}",
            correlation_id=event.correlation_id,
            canonical_symbol=event.canonical_symbol,
            source_watermarks={event.source: source_watermark},
            creation_time_utc=event.available_time_utc,
            valid_from_utc=event.available_time_utc,
            valid_until_utc=event.available_time_utc,
            expiration_time_utc=event.available_time_utc,
            feature_versions=(),
            model_versions=(),
            uncertainty=uncertainty,
            invalidation={
                "schema_version": "1.0.0",
                "reason": "next-replay-boundary",
                "expires_at_utc": event.available_time_utc,
            },
            missing_data_state=(
                "unknown"
                if evaluation.gate.status == "UNKNOWN"
                else (
                    "partial"
                    if {"sequence-gap", "data-gap", "time-gap"} & set(classifications)
                    else "none"
                )
            ),
            actionability="informational-only",
            quality_state=quality,
            entitlement_policy=event.entitlement_policy,
            market_event_ids=(event.event_id,),
        )

    @staticmethod
    def _records_from_arrow(table: pa.Table) -> tuple[StorageRecord, ...]:
        return tuple(StorageRecord.model_validate(row) for row in table.to_pylist())

    @staticmethod
    def _manifest(
        *,
        replay_id: str,
        seed: int,
        as_of_utc: int,
        state: ReplayState,
    ) -> ReplayManifest:
        admitted = tuple(
            disposition.storage_record
            for disposition in state.dispositions
            if disposition.storage_record.available_time_utc <= as_of_utc
        )
        if not admitted:
            raise ReplayCheckpointError(
                "replay has no records available at the as-of boundary"
            )
        start = min(record.event_time_utc for record in admitted)
        end = max(record.available_time_utc for record in admitted)
        if end <= start:
            raise ReplayCheckpointError(
                "replay availability range must extend beyond event time"
            )
        identity = hashlib.sha256(
            canonical_payload_bytes(
                {
                    "replay_id": replay_id,
                    "run_input_sha256": state.run_input_sha256,
                    "seed": seed,
                    "source_watermarks": state.source_watermarks,
                    "event_ids": state.active_event_ids,
                }
            )
        ).hexdigest()
        return ReplayManifest(
            schema_version="1.0.0",
            manifest_id=f"manifest:{identity}",
            replay_id=replay_id,
            seed=seed,
            source_watermarks=state.source_watermarks,
            event_ids=state.active_event_ids,
            start_time_utc=start,
            end_time_utc=end,
            created_time_utc=as_of_utc,
        )

    def _validate_checkpoint(
        self,
        checkpoint: ReplayCheckpoint,
        *,
        replay_id: str,
        source: str,
        record_type: str,
        as_of_utc: int,
        checkpoint_epoch: int,
        run_input_sha256: str,
        segment_manifest_sha256: str,
        seed: int,
        event_time_gap_limit_ns: int,
    ) -> None:
        expected = (
            replay_id,
            self.code_version,
            checkpoint_epoch,
            source,
            record_type,
            as_of_utc,
            run_input_sha256,
            segment_manifest_sha256,
            seed,
            event_time_gap_limit_ns,
        )
        observed = (
            checkpoint.replay_id,
            checkpoint.code_version,
            checkpoint.checkpoint_epoch,
            checkpoint.source,
            checkpoint.record_type,
            checkpoint.as_of_utc,
            checkpoint.run_input_sha256,
            checkpoint.segment_manifest_sha256,
            checkpoint.seed,
            checkpoint.state.event_time_gap_limit_ns,
        )
        if observed != expected:
            raise ReplayCheckpointError(
                "checkpoint is stale, duplicated, corrupt, or bound to another run"
            )
