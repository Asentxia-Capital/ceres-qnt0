"""Pure replay ordering, watermark, Sentinel, and checkpoint orchestration."""

from __future__ import annotations

import hashlib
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
from ceres_registry import Registry, RegistryError, UnverifiedFactError
from ceres_sentinel import (
    DependencyHealth,
    SentinelEvaluation,
    SentinelEvaluationRequest,
    evaluate_sentinel,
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
            last_snapshot=self.last_snapshot,
            last_sentinel_evaluation=self.last_sentinel_evaluation,
        )


class ReplayCheckpointStore:
    """Persist replay checkpoints only through the existing durable ledger."""

    def __init__(self, storage: SqliteStorage) -> None:
        if not isinstance(storage, SqliteStorage):
            raise TypeError("storage must be a validated SqliteStorage")
        self.storage = storage

    def save(self, checkpoint: ReplayCheckpoint) -> str:
        checkpoint = ReplayCheckpoint.model_validate(checkpoint.model_dump())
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


class ReplayEngine:
    """Deterministic availability-time replay with fail-closed Sentinel gating."""

    def __init__(
        self,
        *,
        code_version: str,
        registry: Registry,
    ) -> None:
        if not isinstance(registry, Registry):
            raise TypeError("registry must be a validated ceres_registry.Registry")
        self.code_version = CODE_VERSION_ADAPTER.validate_python(code_version)
        self.registry = registry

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
        )
        records = self._records_from_arrow(table)
        manifest_sha256 = reader.manifest_fingerprint(
            layer,
            source,
            available_from_utc=available_from_utc,
            available_to_utc=available_to_utc,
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
                [record.model_dump(mode="json") for record in canonical_records]
            )
        ).hexdigest()
        manifest_sha256 = segment_manifest_sha256 or input_sha256
        if isinstance(stop_after, bool) or (
            stop_after is not None
            and (not isinstance(stop_after, int) or stop_after < 0)
        ):
            raise ValueError("stop_after must be a non-negative integer")
        if checkpoint is not None:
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
        prefix_count = checkpoint.state.processed_count
        if prefix_count > len(ordered):
            raise ReplayCheckpointError(
                "checkpoint processed count exceeds the replay input"
            )
        for order_index, record in ordered[:prefix_count]:
            disposition = checkpoint.state.dispositions[order_index]
            if (
                disposition.order_index != order_index
                or disposition.arrival_index != order_index
                or canonical_model_bytes(disposition.storage_record)
                != canonical_model_bytes(record)
            ):
                raise ReplayCheckpointError(
                    "checkpoint prefix does not match canonical replay order"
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
        fingerprint = hashlib.sha256(canonical_model_bytes(record)).hexdigest()
        event = self._validated_market_event(record)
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
        ignored = bool(
            set(classifications)
            & {"duplicate", "out-of-order", "late-arrival", "invalid"}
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
                    analysis_permitted=False,
                    certainty_multiplier=ZERO,
                    reason_codes=tuple(
                        "replay-" + item.replace("_", "-") for item in classifications
                    ),
                    evidence_refs=(f"record-sha256:{fingerprint}",),
                ),
            )
            return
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
        expected_previous = tuple(
            accumulator.latest_dependency_health[dependency_id]
            for dependency_id in sorted(required_ids)
            if dependency_id in accumulator.latest_dependency_health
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
            analysis_permitted=evaluation.gate.analysis_permitted,
            certainty_multiplier=evaluation.gate.certainty_multiplier,
            reason_codes=(),
            evidence_refs=(),
        )
        accumulator.source_watermarks[record.source] = source_watermark
        accumulator.last_sequence_by_source[record.source] = record.sequence_number
        accumulator.last_event_time_by_source[record.source] = record.event_time_utc
        accumulator.record_revisions[record.record_id] = record.revision
        accumulator.seen_record_sha256.append(fingerprint)
        accumulator.seen_record_sha256_set.add(fingerprint)
        accumulator.active_event_by_record[record.record_id] = event.event_id
        for health in evaluation.dependency_health:
            accumulator.latest_dependency_health[health.dependency_id] = health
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
