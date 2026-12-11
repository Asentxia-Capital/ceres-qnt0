"""Pure replay ordering, watermark, Sentinel, and checkpoint orchestration."""

from __future__ import annotations

import hashlib
from collections.abc import Callable, Sequence
from dataclasses import dataclass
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
from ceres_registry import Registry
from ceres_sentinel import (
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
    """Raised when a checkpoint cannot safely resume the requested replay."""


@dataclass(frozen=True)
class ReplayEvaluationContext:
    """Deterministic material supplied to the pure Sentinel request builder."""

    replay_id: str
    code_version: str
    storage_record: StorageRecord
    event: MarketEvent
    state: ReplayState
    registry: Registry | None
    session_kind: str | None
    order_index: int
    arrival_index: int
    source_watermark: int
    classifications: tuple[str, ...]
    gap_start: int | None
    gap_end: int | None


SentinelRequestFactory = Callable[
    [ReplayEvaluationContext],
    SentinelEvaluationRequest,
]


def canonical_model_bytes(model: object) -> bytes:
    """Return canonical UTF-8 JSON bytes for exact replay comparisons."""
    if not hasattr(model, "model_dump"):
        raise TypeError("model must be a Pydantic model")
    return canonical_payload_bytes(model.model_dump(mode="json"))  # type: ignore[attr-defined]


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
        registry: Registry | None = None,
    ) -> None:
        self.code_version = CODE_VERSION_ADAPTER.validate_python(code_version)
        self.registry = registry
        NANOSECOND_ADAPTER.validate_python(0)

    def run(
        self,
        records: Sequence[StorageRecord],
        *,
        replay_id: str,
        source: str,
        record_type: str,
        as_of_utc: NanosecondTimestamp,
        sentinel_request_factory: SentinelRequestFactory,
        authorization: SyntheticReplayAuthorization,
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
        if authorization.source != source or authorization.record_type != record_type:
            raise ReplayCheckpointError(
                "synthetic authorization does not match replay source and record type"
            )
        if any(
            record.storage_layer != "silver"
            or record.data_classification != "normalized"
            for record in records
        ):
            raise ReplayCheckpointError(
                "synthetic replay accepts normalized Silver records only"
            )
        if any(
            record.entitlement_policy != authorization.entitlement_policy
            for record in records
        ):
            raise ReplayCheckpointError(
                "synthetic authorization policy does not match replay input"
            )
        return self._run(
            records,
            replay_id=replay_id,
            source=source,
            record_type=record_type,
            as_of_utc=as_of_utc,
            sentinel_request_factory=sentinel_request_factory,
            seed=seed,
            segment_manifest_sha256=segment_manifest_sha256,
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
        sentinel_request_factory: SentinelRequestFactory,
        segment_manifest_sha256: str | None = None,
        seed: int = 0,
        checkpoint: ReplayCheckpoint | None = None,
        checkpoint_epoch: int = 0,
        stop_after: int | None = None,
    ) -> ReplayResult:
        as_of_utc = NANOSECOND_ADAPTER.validate_python(as_of_utc)
        validated = tuple(
            record
            if isinstance(record, StorageRecord)
            else StorageRecord.model_validate(record)
            for record in records
        )
        if not validated:
            raise ValueError("replay requires at least one storage record")
        if any(record.source != source for record in validated):
            raise ValueError("replay records contain a mismatched source")
        if any(record.record_type != record_type for record in validated):
            raise ValueError("replay records contain a mismatched record type")
        input_sha256 = hashlib.sha256(
            canonical_payload_bytes(
                [record.model_dump(mode="json") for record in validated]
            )
        ).hexdigest()
        manifest_sha256 = segment_manifest_sha256 or input_sha256
        if isinstance(stop_after, bool) or (
            stop_after is not None
            and (not isinstance(stop_after, int) or stop_after < 0)
        ):
            raise ValueError("stop_after must be a non-negative integer")
        state = ReplayState(
            schema_version="1.0.0",
            replay_id=replay_id,
            run_input_sha256=input_sha256,
            segment_manifest_sha256=manifest_sha256,
            source=source,
            record_type=record_type,
            as_of_utc=as_of_utc,
            checkpoint_epoch=checkpoint_epoch,
            processed_count=0,
            source_watermarks={},
            last_sequence_by_source={},
            last_event_time_by_source={},
            record_revisions={},
            seen_record_sha256=(),
            active_event_by_record={},
            active_event_ids=(),
            dispositions=(),
            last_snapshot=None,
            last_sentinel_evaluation=None,
        )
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
            )
        ordered = self._ordered_records(validated)
        if checkpoint is not None and checkpoint.state.processed_count > len(ordered):
            raise ReplayCheckpointError(
                "checkpoint processed count exceeds the replay input"
            )
        target_count = (
            len(ordered)
            if stop_after is None
            else min(
                stop_after,
                len(ordered),
            )
        )
        prefix_count = 0 if checkpoint is None else checkpoint.state.processed_count
        if prefix_count > target_count:
            raise ReplayCheckpointError(
                "requested prefix ends before the persisted checkpoint"
            )
        for order_index, (
            arrival_index,
            record,
            arrival_classifications,
        ) in enumerate(ordered[:prefix_count]):
            state = self._process_record(
                state,
                record,
                order_index=order_index,
                arrival_index=arrival_index,
                arrival_classifications=arrival_classifications,
                sentinel_request_factory=sentinel_request_factory,
            )
        if checkpoint is not None:
            if canonical_model_bytes(state) != canonical_model_bytes(checkpoint.state):
                raise ReplayCheckpointError(
                    "checkpoint state is inconsistent with deterministic replay prefix"
                )
            state = checkpoint.state
        for order_index, (
            arrival_index,
            record,
            arrival_classifications,
        ) in enumerate(ordered[prefix_count:target_count], start=prefix_count):
            state = self._process_record(
                state,
                record,
                order_index=order_index,
                arrival_index=arrival_index,
                arrival_classifications=arrival_classifications,
                sentinel_request_factory=sentinel_request_factory,
            )
        result = ReplayResult(
            schema_version="1.0.0",
            replay_id=replay_id,
            manifest=self._manifest(
                replay_id=replay_id,
                seed=seed,
                as_of_utc=as_of_utc,
                records=validated,
                state=state,
            ),
            state=state,
        )
        return result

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
        if self.registry is None:
            raise ReplayCheckpointError(
                "manifest-backed replay requires a ceres_registry.Registry"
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
            sentinel_request_factory=sentinel_request_factory,
            seed=seed,
            segment_manifest_sha256=manifest_sha256,
            checkpoint=checkpoint,
            checkpoint_epoch=checkpoint_epoch,
            stop_after=stop_after,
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
    def _ordered_records(
        records: tuple[StorageRecord, ...],
    ) -> tuple[tuple[int, StorageRecord, tuple[str, ...]], ...]:
        arrival: list[tuple[int, StorageRecord, tuple[str, ...]]] = []
        available_watermarks: dict[str, int] = {}
        sequence_watermarks: dict[str, int] = {}
        arrival_fingerprints: set[str] = set()
        for arrival_index, record in enumerate(records):
            classifications: list[str] = []
            fingerprint = hashlib.sha256(canonical_model_bytes(record)).hexdigest()
            if fingerprint in arrival_fingerprints:
                classifications.append("duplicate")
            arrival_fingerprints.add(fingerprint)
            if record.available_time_utc < available_watermarks.get(record.source, 0):
                classifications.append("late-arrival")
            if record.sequence_number < sequence_watermarks.get(record.source, 0):
                classifications.append("out-of-order")
            arrival.append(
                (
                    arrival_index,
                    record,
                    tuple(classifications),
                )
            )
            available_watermarks[record.source] = max(
                available_watermarks.get(record.source, 0),
                record.available_time_utc,
            )
            sequence_watermarks[record.source] = max(
                sequence_watermarks.get(record.source, 0),
                record.sequence_number,
            )
        return tuple(
            sorted(
                arrival,
                key=lambda pair: (
                    pair[1].available_time_utc,
                    pair[1].received_time_utc,
                    pair[1].provider_time_utc,
                    pair[1].event_time_utc,
                    pair[1].source,
                    pair[1].sequence_number,
                    pair[1].record_id,
                    pair[1].revision,
                    pair[0],
                ),
            )
        )

    def _process_record(
        self,
        state: ReplayState,
        record: StorageRecord,
        *,
        order_index: int,
        arrival_index: int,
        arrival_classifications: tuple[str, ...],
        sentinel_request_factory: SentinelRequestFactory,
    ) -> ReplayState:
        fingerprint = hashlib.sha256(
            canonical_model_bytes(record),
        ).hexdigest()
        source_watermark = max(
            state.source_watermarks.get(record.source, 0),
            record.available_time_utc
            if record.available_time_utc <= state.as_of_utc
            else 0,
        )
        classifications = list(arrival_classifications)
        gap_start: int | None = None
        gap_end: int | None = None
        prior_sequence = state.last_sequence_by_source.get(record.source)
        if (
            record.available_time_utc > state.as_of_utc
            and "unavailable" not in classifications
        ):
            classifications.append("unavailable")
        elif fingerprint in state.seen_record_sha256:
            classifications.append("duplicate")
        elif (
            record.available_time_utc < state.source_watermarks.get(record.source, 0)
            and "late-arrival" not in classifications
        ):
            classifications.append("late-arrival")
        elif (
            prior_sequence is not None
            and record.sequence_number < prior_sequence
            and "out-of-order" not in classifications
        ):
            classifications.append("out-of-order")
        if (
            prior_sequence is not None
            and record.sequence_number > prior_sequence + 1
            and "unavailable" not in classifications
        ):
            classifications.extend(("sequence-gap", "data-gap"))
            gap_start = prior_sequence + 1
            gap_end = record.sequence_number - 1
        prior_revision = state.record_revisions.get(record.record_id)
        exact_duplicate = fingerprint in state.seen_record_sha256
        if prior_revision is not None:
            if record.revision > prior_revision:
                classifications.append("correction")
            elif not exact_duplicate:
                classifications.append("invalid")
        classifications = list(dict.fromkeys(classifications))
        ignored = bool(
            classifications
            and set(classifications)
            & {
                "duplicate",
                "out-of-order",
                "late-arrival",
                "unavailable",
                "invalid",
            }
        )
        if ignored:
            disposition = ReplayEventDisposition(
                schema_version="1.0.0",
                arrival_index=arrival_index,
                order_index=order_index,
                storage_record=record,
                event=None,
                classifications=tuple(classifications),
                gap_start=gap_start,
                gap_end=gap_end,
                source_watermark=state.source_watermarks.get(record.source, 0),
                snapshot=None,
                sentinel_evaluation=None,
                analysis_permitted=False,
                certainty_multiplier=ZERO,
            )
            return self._append_state(state, disposition, accepted=False)
        try:
            event = MarketEvent.model_validate_json(record.payload_json)
        except ValidationError:
            classifications.append("invalid")
            disposition = ReplayEventDisposition(
                schema_version="1.0.0",
                arrival_index=arrival_index,
                order_index=order_index,
                storage_record=record,
                event=None,
                classifications=tuple(classifications),
                gap_start=gap_start,
                gap_end=gap_end,
                source_watermark=state.source_watermarks.get(record.source, 0),
                snapshot=None,
                sentinel_evaluation=None,
                analysis_permitted=False,
                certainty_multiplier=ZERO,
            )
            return self._append_state(state, disposition, accepted=False)
        if (
            event.event_id != record.record_id
            or event.source != record.source
            or event.source_symbol != record.source_symbol
            or event.canonical_symbol != record.canonical_symbol
            or event.sequence_number != record.sequence_number
            or event.available_time_utc != record.available_time_utc
        ):
            raise ReplayCheckpointError(
                "storage envelope does not match canonical MarketEvent payload"
            )
        classifications.insert(0, "accepted")
        context = ReplayEvaluationContext(
            replay_id=state.replay_id,
            code_version=self.code_version,
            storage_record=record,
            event=event,
            state=state,
            registry=self.registry,
            session_kind=(
                None
                if self.registry is None
                else self.registry.session_at(
                    event.canonical_symbol,
                    event.available_time_utc,
                )
            ),
            order_index=order_index,
            arrival_index=arrival_index,
            source_watermark=source_watermark,
            classifications=tuple(classifications),
            gap_start=gap_start,
            gap_end=gap_end,
        )
        request = sentinel_request_factory(context)
        if not isinstance(request, SentinelEvaluationRequest):
            raise TypeError(
                "sentinel_request_factory must return SentinelEvaluationRequest"
            )
        request = SentinelEvaluationRequest.model_validate(request.model_dump())
        if (
            request.evaluation_time_utc != record.available_time_utc
            or request.correlation_id != event.correlation_id
            or request.code_version != self.code_version
        ):
            raise ReplayCheckpointError(
                "Sentinel request is not bound to the replay event boundary"
            )
        evaluation = evaluate_sentinel(request)
        if "sequence-gap" in classifications and evaluation.gate.status == "GREEN":
            raise ReplayCheckpointError(
                "Sentinel cannot report GREEN for an explicit replay data gap"
            )
        if context.session_kind in {"closed", "midday-halt"} and (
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
        certainty = evaluation.gate.certainty_multiplier
        quality = evaluation.gate.status.lower()
        snapshot = self._snapshot(
            event,
            record,
            state,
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
            certainty_multiplier=certainty,
        )
        state = self._append_state(
            state,
            disposition,
            accepted=True,
            fingerprint=fingerprint,
            record=record,
            event=event,
            evaluation=evaluation,
            quality=quality,
        )
        return state

    @staticmethod
    def _append_state(
        state: ReplayState,
        disposition: ReplayEventDisposition,
        *,
        accepted: bool,
        fingerprint: str | None = None,
        record: StorageRecord | None = None,
        event: MarketEvent | None = None,
        evaluation: SentinelEvaluation | None = None,
        quality: str | None = None,
    ) -> ReplayState:
        values = state.model_dump()
        values["processed_count"] = state.processed_count + 1
        values["dispositions"] = (*state.dispositions, disposition)
        if accepted:
            assert fingerprint is not None
            assert record is not None
            assert event is not None
            assert evaluation is not None
            assert quality is not None
            values["source_watermarks"] = {
                **state.source_watermarks,
                record.source: disposition.source_watermark,
            }
            values["last_sequence_by_source"] = {
                **state.last_sequence_by_source,
                record.source: record.sequence_number,
            }
            values["last_event_time_by_source"] = {
                **state.last_event_time_by_source,
                record.source: record.event_time_utc,
            }
            values["record_revisions"] = {
                **state.record_revisions,
                record.record_id: record.revision,
            }
            values["seen_record_sha256"] = (
                *state.seen_record_sha256,
                fingerprint,
            )
            active_by_record = dict(state.active_event_by_record)
            active_by_record[record.record_id] = event.event_id
            values["active_event_by_record"] = active_by_record
            values["active_event_ids"] = tuple(sorted(active_by_record.values()))
            values["last_snapshot"] = disposition.snapshot
            values["last_sentinel_evaluation"] = evaluation
        values["schema_version"] = "1.0.0"
        return ReplayState.model_validate(values)

    @staticmethod
    def _snapshot(
        event: MarketEvent,
        record: StorageRecord,
        state: ReplayState,
        evaluation: SentinelEvaluation,
        source_watermark: int,
        classifications: Sequence[str],
    ) -> MarketSnapshot:
        quality = evaluation.gate.status.lower()
        uncertainty = ONE - evaluation.gate.certainty_multiplier
        active_by_record = dict(state.active_event_by_record)
        active_by_record[record.record_id] = event.event_id
        event_ids = tuple(sorted(active_by_record.values()))
        snapshot_payload = {
            "correlation_id": event.correlation_id,
            "canonical_symbol": event.canonical_symbol,
            "event_ids": event_ids,
            "quality_state": quality,
            "source_watermark": source_watermark,
            "available_time_utc": event.available_time_utc,
        }
        digest = hashlib.sha256(
            canonical_payload_bytes(snapshot_payload),
        ).hexdigest()
        snapshot_id = f"snapshot:{digest}"
        return MarketSnapshot(
            schema_version="1.0.0",
            snapshot_id=snapshot_id,
            correlation_id=event.correlation_id,
            canonical_symbol=event.canonical_symbol,
            source_watermarks={
                **state.source_watermarks,
                event.source: source_watermark,
            },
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
                    if {"sequence-gap", "data-gap"} & set(classifications)
                    else "none"
                )
            ),
            actionability="informational-only",
            quality_state=quality,
            entitlement_policy=event.entitlement_policy,
            market_event_ids=event_ids,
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
        records: tuple[StorageRecord, ...],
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
        if as_of_utc < end:
            raise ReplayCheckpointError("replay manifest extends beyond as_of_utc")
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
                "checkpoint is stale, duplicated, corrupt, or bound to another run"
            )
