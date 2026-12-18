"""Observation admission pipeline, watermark calculation, and checkpoints."""

from __future__ import annotations

import hashlib
import hmac
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Literal

from pydantic import Field, field_serializer, model_validator

from ceres_contracts.contracts import (
    Bar,
    CeresBaseModel,
    MarketEvent,
    NanosecondTimestamp,
    NonNegativeInteger,
)
from ceres_contracts.storage_contracts import (
    Sha256Checksum,
    StorageRecord,
    value_body_digest,
)
from ceres_features.canonical import body_sha256
from ceres_features.config import FeatureEngineConfig, config_sha256, fresh_until
from ceres_features.models import (
    AdmittedObservation,
    BodyKey,
    BodyProvenance,
    FeatureIntegrityError,
    FeatureWatermark,
    IndexLevelObservation,
    ObservationBody,
    OpenInterestObservation,
    OptionQuoteObservation,
    QuoteObservation,
    RateObservation,
    StreamKey,
    StreamRecordType,
    StreamWatermark,
)
from ceres_replay.engine import ReplayCheckpointAuthenticator, canonical_model_bytes
from ceres_replay.models import (
    ReplayEventDisposition,
    ReplayResult,
    canonical_payload_bytes,
)

EVENT_TYPE_BY_RECORD_TYPE: dict[StreamRecordType, set[str]] = {
    "index-level": {"quote"},
    "bar": {"bar"},
    "quote": {"quote"},
    "trade": {"trade"},
    "option-quote": {"quote"},
    "open-interest": {"quote"},
    "rate": {"macro"},
}

BODY_TYPE_BY_RECORD_TYPE: dict[StreamRecordType, type[ObservationBody]] = {
    "index-level": IndexLevelObservation,
    "bar": Bar,
    "quote": QuoteObservation,
    "option-quote": OptionQuoteObservation,
    "open-interest": OpenInterestObservation,
    "rate": RateObservation,
}

# Stream logs and checkpoints share this version. 1.0.0 has no
# superseded body hashes and no per-record revision high-water marks.
CHECKPOINT_SCHEMA_VERSION = "1.1.0"


def disposition_merge_key(record: StorageRecord) -> tuple[object, ...]:
    """Sort key for dispositions matching ReplayEngine._record_sort_key."""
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


def feature_fresh_until(
    contributing: Sequence[AdmittedObservation],
    config: FeatureEngineConfig,
) -> int:
    """Group observations by stream and compute the minimum fresh boundary."""
    if not contributing:
        raise FeatureIntegrityError("no contributing observations provided")
    capabilities_by_stream = {c.stream: c for c in config.capabilities}
    newest_by_stream: dict[StreamKey, AdmittedObservation] = {}
    for obs in contributing:
        current = newest_by_stream.get(obs.stream)
        if current is None or obs.event_time_utc > current.event_time_utc:
            newest_by_stream[obs.stream] = obs

    limits: list[int] = []
    for stream_key, newest_obs in newest_by_stream.items():
        cap = capabilities_by_stream.get(stream_key)
        if cap is None:
            raise FeatureIntegrityError(
                f"no configured capability for stream: {stream_key}"
            )
        limits.append(fresh_until(newest_obs.event_time_utc, cap))
    return min(limits)


def _reject_unsupported_checkpoint_version(data: object) -> object:
    """Reject a checkpoint payload from the previous schema."""
    if isinstance(data, dict):
        version = data.get("schema_version", CHECKPOINT_SCHEMA_VERSION)
        if version != CHECKPOINT_SCHEMA_VERSION:
            raise ValueError("unsupported checkpoint version")
    return data


class StreamLog(CeresBaseModel):
    schema_version: Literal["1.1.0"] = "1.1.0"
    stream: StreamKey
    observations: tuple[AdmittedObservation, ...] = ()
    superseded: tuple[BodyKey, ...] = ()
    log_revision: int = Field(default=0, strict=True, ge=0)
    next_slot: int = Field(default=0, strict=True, ge=0)
    dropped_count: int = Field(default=0, strict=True, ge=0)
    dropped_correction_count: int = Field(default=0, strict=True, ge=0)
    dropped_unadmitted_correction_count: int = Field(default=0, strict=True, ge=0)
    missing_body_keys: tuple[tuple[BodyKey, int], ...] = ()
    # Hashes of retained superseded keys, following that key sequence.
    # Keys the retention cap drops are omitted: a later copy cannot be checked.
    superseded_body_sha256: tuple[tuple[BodyKey, Sha256Checksum], ...] = ()
    # Positive revision marks, capped at four retention windows. Sorted by
    # record_id. A zero mark is omitted. See `_bound_highest_revisions`.
    highest_revisions: tuple[tuple[str, int], ...] = ()
    correction_reasons: tuple[
        tuple[
            Literal[
                "CORRECTION_BEYOND_RETENTION",
                "CORRECTION_TARGET_NEVER_ADMITTED",
            ],
            int,
        ],
        ...,
    ] = ()
    last_available_time_utc: NanosecondTimestamp | None = None
    last_sequence_number: int | None = Field(default=None, strict=True, ge=0)

    @model_validator(mode="before")
    @classmethod
    def reject_unsupported_version(cls, data: object) -> object:
        return _reject_unsupported_checkpoint_version(data)

    @model_validator(mode="after")
    def validate_superseded_hashes(self) -> StreamLog:
        hashed = tuple(key for key, _digest in self.superseded_body_sha256)
        if hashed != self.superseded:
            raise ValueError(
                "superseded body hashes must follow the superseded key sequence"
            )
        record_ids = tuple(record_id for record_id, _revision in self.highest_revisions)
        if record_ids != tuple(sorted(record_ids)) or len(record_ids) != len(
            set(record_ids)
        ):
            raise ValueError("highest revisions must be sorted by record_id and unique")
        if any(revision < 0 for _record_id, revision in self.highest_revisions):
            raise ValueError("highest revision cannot be negative")
        return self


class AdmissionBatch(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    as_of_utc: NanosecondTimestamp
    logs: tuple[StreamLog, ...]
    watermark: FeatureWatermark
    ignored_counts: Mapping[str, NonNegativeInteger] = Field(default_factory=dict)

    @model_validator(mode="after")
    def validate_batch(self) -> AdmissionBatch:
        streams = [log.stream for log in self.logs]
        if streams != sorted(streams) or len(streams) != len(set(streams)):
            raise ValueError("batch logs must be sorted by StreamKey and unique")
        object.__setattr__(
            self,
            "ignored_counts",
            MappingProxyType(dict(self.ignored_counts)),
        )
        return self

    @field_serializer("ignored_counts")
    def serialize_ignored_counts(
        self,
        value: MappingProxyType[str, int],
    ) -> dict[str, int]:
        return dict(value)


@dataclass
class _MutableStreamLog:
    stream: StreamKey
    observations: list[AdmittedObservation] = field(default_factory=list)
    superseded: list[BodyKey] = field(default_factory=list)
    superseded_hashes: dict[BodyKey, str] = field(default_factory=dict)
    highest_revisions: dict[str, int] = field(default_factory=dict)
    log_revision: int = 0
    next_slot: int = 0
    dropped_count: int = 0
    dropped_correction_count: int = 0
    dropped_unadmitted_correction_count: int = 0
    missing_body_keys: list[tuple[BodyKey, int]] = field(default_factory=list)
    correction_reasons: dict[
        Literal[
            "CORRECTION_BEYOND_RETENTION",
            "CORRECTION_TARGET_NEVER_ADMITTED",
        ],
        int,
    ] = field(default_factory=dict)
    last_available_time_utc: int | None = None
    last_sequence_number: int | None = None


def _run_dispositions(
    runs: Sequence[ReplayResult | Sequence[ReplayEventDisposition]],
) -> list[ReplayEventDisposition]:
    """Flatten runs supplied as disposition sequences or replay results."""
    dispositions: list[ReplayEventDisposition] = []
    for item in runs:
        if isinstance(item, ReplayResult):
            dispositions.extend(item.state.dispositions)
            continue
        if isinstance(item, (str, bytes)) or not isinstance(item, Sequence):
            raise TypeError(f"unrecognized run element type: {type(item)}")
        for disposition in item:
            if not isinstance(disposition, ReplayEventDisposition):
                raise TypeError(f"unrecognized run element type: {type(disposition)}")
            dispositions.append(disposition)
    return dispositions


# Live observations, retained superseded keys, and missing-body keys are
# each capped at one retention window. One more window keeps the newest
# retired marks. The map cannot grow past four windows.
HIGHEST_REVISION_WINDOWS = 4


def _note_highest_revision(
    highest_revisions: dict[str, int],
    record_id: str,
    revision: int,
) -> None:
    """Remember a positive revision. Newest marks are stored last.

    A revision of zero cannot refuse a later non-negative revision, so it
    is not stored. Duplicate identity stays on live slots and retained
    superseded keys.
    """
    if revision <= 0:
        return
    previous = highest_revisions.get(record_id)
    if previous is not None and revision <= previous:
        return
    highest_revisions.pop(record_id, None)
    highest_revisions[record_id] = revision


def _referenced_record_ids(log: _MutableStreamLog) -> set[str]:
    """Records that can still refuse a later row from retained state."""
    referenced = {observation.record_id for observation in log.observations}
    referenced.update(key[2] for key in log.superseded)
    referenced.update(key[2] for key, _slot in log.missing_body_keys)
    return referenced


def _bound_highest_revisions(log: _MutableStreamLog, limit: int) -> None:
    """Cap positive marks at four retention windows.

    Marks whose record is still in the live window, the retained superseded
    keys, or the missing-body keys are kept first. Those records stay able
    to refuse a revision below the highest one seen. Any room left in the
    cap keeps the most recently retired marks, so a record that just left
    the window is still refused. Older retired marks are dropped. A dropped
    mark can no longer refuse a later row.
    """
    cap = HIGHEST_REVISION_WINDOWS * limit
    referenced = _referenced_record_ids(log)
    referenced_marks = [
        (record_id, revision)
        for record_id, revision in log.highest_revisions.items()
        if record_id in referenced
    ]
    retired_marks = [
        (record_id, revision)
        for record_id, revision in log.highest_revisions.items()
        if record_id not in referenced
    ]
    room = max(cap - len(referenced_marks), 0)
    kept = retired_marks[-room:] + referenced_marks
    log.highest_revisions.clear()
    log.highest_revisions.update(kept)


def _drop_superseded_hash(
    key: BodyKey,
    superseded_hashes: dict[BodyKey, str],
    seen_body_hashes: dict[BodyKey, str],
) -> None:
    """Forget a capped-out key so cold admit and resume both fail closed."""
    superseded_hashes.pop(key, None)
    seen_body_hashes.pop(key, None)


def _without_record_keys(
    superseded: list[BodyKey],
    observation: AdmittedObservation,
    superseded_hashes: dict[BodyKey, str],
    seen_body_hashes: dict[BodyKey, str],
) -> list[BodyKey]:
    prefix = (
        observation.stream.source,
        observation.stream.record_type,
        observation.record_id,
    )
    kept: list[BodyKey] = []
    for key in superseded:
        if key[:3] == prefix:
            _drop_superseded_hash(key, superseded_hashes, seen_body_hashes)
        else:
            kept.append(key)
    return kept


def _bounded_superseded(
    superseded: list[BodyKey],
    limit: int,
    superseded_hashes: dict[BodyKey, str],
    seen_body_hashes: dict[BodyKey, str],
) -> list[BodyKey]:
    if len(superseded) <= limit:
        return superseded
    for key in superseded[:-limit]:
        _drop_superseded_hash(key, superseded_hashes, seen_body_hashes)
    return list(superseded[-limit:])


@dataclass(frozen=True)
class ResolvedBody:
    """Validated observation body together with its trust provenance."""

    body: ObservationBody
    provenance: BodyProvenance


def _validate_body_envelope(
    record: StorageRecord,
    body: ObservationBody,
    *,
    require_committed_bar_identity: bool = False,
) -> None:
    expected_body_type = BODY_TYPE_BY_RECORD_TYPE.get(record.record_type)
    if expected_body_type is None or not isinstance(body, expected_body_type):
        raise FeatureIntegrityError(
            f"body type {type(body)} does not match expected {expected_body_type}"
        )

    if isinstance(body, Bar):
        if require_committed_bar_identity and body.bar_id != record.record_id:
            raise FeatureIntegrityError(
                f"Committed Bar bar_id ({body.bar_id}) does not match "
                f"storage record_id ({record.record_id})"
            )
        if (
            body.sequence_number != record.sequence_number
            or body.event_time_utc != record.event_time_utc
            or body.available_time_utc != record.available_time_utc
            or body.source != record.source
        ):
            raise FeatureIntegrityError(
                "Bar body attributes do not match storage record"
            )
    else:
        if (
            body.record_id != record.record_id
            or body.revision != record.revision
            or body.canonical_symbol != record.canonical_symbol
        ):
            raise FeatureIntegrityError(
                f"Observation body attributes (record_id={body.record_id}, "
                f"revision={body.revision}, "
                f"canonical_symbol={body.canonical_symbol}) do not match "
                f"storage record (record_id={record.record_id}, "
                f"revision={record.revision}, "
                f"canonical_symbol={record.canonical_symbol})"
            )


def resolve_committed_body(
    record: StorageRecord,
    caller_body: ObservationBody | None = None,
) -> ResolvedBody | None:
    """Resolve and verify an observation body from a committed StorageRecord.

    When ``value_body_json`` or ``value_body_sha256`` is present on the record,
    its exact UTF-8 digest and schema are verified fail-closed with no fallback to
    ``caller_body``; any conflicting ``caller_body`` raises
    ``FeatureIntegrityError``. Legacy bodyless records retain backward
    compatibility via ``caller_body`` with explicit
    ``caller-supplied-unverified`` provenance.
    """
    has_json = record.value_body_json is not None
    has_digest = record.value_body_sha256 is not None
    if has_json != has_digest:
        raise FeatureIntegrityError(
            "StorageRecord value_body_json and value_body_sha256 must be "
            "stored together"
        )

    if has_json:
        assert record.value_body_json is not None
        assert record.value_body_sha256 is not None
        try:
            computed = value_body_digest(record.value_body_json)
        except Exception as exc:
            raise FeatureIntegrityError(
                f"invalid committed value_body_json: {exc}"
            ) from exc
        if not isinstance(record.value_body_sha256, str) or not hmac.compare_digest(
            computed, record.value_body_sha256
        ):
            raise FeatureIntegrityError("committed value_body_sha256 checksum mismatch")

        expected_body_type = BODY_TYPE_BY_RECORD_TYPE.get(record.record_type)
        if expected_body_type is None:
            raise FeatureIntegrityError(
                f"committed value body is unsupported for record type: "
                f"{record.record_type}"
            )
        try:
            committed = expected_body_type.model_validate_json(record.value_body_json)
        except Exception as exc:
            raise FeatureIntegrityError(
                f"committed value_body_json failed {expected_body_type.__name__} "
                f"validation: {exc}"
            ) from exc

        _validate_body_envelope(record, committed, require_committed_bar_identity=True)

        if caller_body is not None:
            _validate_body_envelope(
                record, caller_body, require_committed_bar_identity=True
            )
            if body_sha256(caller_body) != body_sha256(committed):
                raise FeatureIntegrityError(
                    "caller-supplied body conflicts with committed StorageRecord "
                    "value body"
                )
        return ResolvedBody(body=committed, provenance="committed-storage")

    # Legacy bodyless record: trade has no body type yet so it remains missing.
    if caller_body is None or record.record_type == "trade":
        return None

    _validate_body_envelope(record, caller_body, require_committed_bar_identity=False)
    return ResolvedBody(body=caller_body, provenance="caller-supplied-unverified")


def require_committed_provenance(
    observations: Sequence[AdmittedObservation],
) -> tuple[AdmittedObservation, ...]:
    """Fail closed if any observation lacks verified committed-storage provenance.

    Downstream authoritative consumers must call this guard (or enforce the
    equivalent check) so legacy ``caller-supplied-unverified`` observations
    cannot silently become authoritative evidence.
    """
    for obs in observations:
        if obs.body_provenance != "committed-storage":
            raise FeatureIntegrityError(
                f"observation ({obs.stream.source}, {obs.stream.record_type}, "
                f"{obs.record_id}, rev={obs.revision}) has unverified provenance "
                f"{obs.body_provenance!r}; committed-storage provenance is "
                "required for authoritative use"
            )
    return tuple(observations)


def admit(
    runs: Sequence[ReplayResult | Sequence[ReplayEventDisposition]],
    bodies: Mapping[BodyKey, ObservationBody] | None = None,
    *,
    as_of_utc: int,
    config: FeatureEngineConfig,
) -> AdmissionBatch:
    """Admit observations into a fresh batch as of specified UTC timestamp."""
    return admit_next(None, runs, bodies, as_of_utc=as_of_utc, config=config)


def admit_next(
    prior: AdmissionBatch | None,
    runs: Sequence[ReplayResult | Sequence[ReplayEventDisposition]],
    bodies: Mapping[BodyKey, ObservationBody] | None = None,
    *,
    as_of_utc: int,
    config: FeatureEngineConfig,
) -> AdmissionBatch:
    """Incrementally admit observations continuing from a prior AdmissionBatch."""
    caller_bodies: Mapping[BodyKey, ObservationBody] = {} if bodies is None else bodies
    if prior is not None and as_of_utc < prior.as_of_utc:
        raise FeatureIntegrityError(
            f"as_of_utc {as_of_utc} cannot precede prior as_of_utc {prior.as_of_utc}"
        )

    # 1. Extract and sort dispositions
    raw_dispositions = _run_dispositions(runs)

    eligible = [
        d for d in raw_dispositions if d.storage_record.available_time_utc <= as_of_utc
    ]
    sorted_dispositions = sorted(
        eligible,
        key=lambda d: disposition_merge_key(d.storage_record),
    )

    stream_logs: dict[StreamKey, _MutableStreamLog] = {}
    seen_body_hashes: dict[BodyKey, str] = {}
    seen_dispositions: set[tuple[object, ...]] = set()
    dropped_body_hashes: dict[BodyKey, str] = {}
    ignored_counts: dict[str, int] = {}

    if prior is not None:
        for key, count in prior.ignored_counts.items():
            ignored_counts[key] = count
        for prior_log in prior.logs:
            mut_log = _MutableStreamLog(
                stream=prior_log.stream,
                observations=list(prior_log.observations),
                superseded=list(prior_log.superseded),
                superseded_hashes={
                    key: digest for key, digest in prior_log.superseded_body_sha256
                },
                highest_revisions={
                    record_id: revision
                    for record_id, revision in prior_log.highest_revisions
                    if revision > 0
                },
                log_revision=prior_log.log_revision,
                next_slot=prior_log.next_slot,
                dropped_count=prior_log.dropped_count,
                dropped_correction_count=prior_log.dropped_correction_count,
                dropped_unadmitted_correction_count=prior_log.dropped_unadmitted_correction_count,
                missing_body_keys=list(prior_log.missing_body_keys),
                correction_reasons=dict(prior_log.correction_reasons),
                last_available_time_utc=prior_log.last_available_time_utc,
                last_sequence_number=prior_log.last_sequence_number,
            )
            stream_logs[prior_log.stream] = mut_log
            for obs in prior_log.observations:
                obs_key: BodyKey = (
                    obs.stream.source,
                    obs.stream.record_type,
                    obs.record_id,
                    obs.revision,
                )
                seen_body_hashes[obs_key] = body_sha256(obs.body)
            for key, digest in prior_log.superseded_body_sha256:
                seen_body_hashes.setdefault(key, digest)

    prior_cutoff = prior.as_of_utc if prior is not None else -1

    for d in sorted_dispositions:
        r = d.storage_record
        if r.available_time_utc <= prior_cutoff:
            # Skipped disposition check
            key = (r.source, r.record_type, r.record_id, r.revision)
            caller_body = caller_bodies.get(key)
            resolved_skipped: ResolvedBody | None = None
            if r.value_body_json is not None or r.value_body_sha256 is not None:
                resolved_skipped = resolve_committed_body(r, caller_body)
            elif (
                r.canonical_symbol is not None
                and r.record_type in EVENT_TYPE_BY_RECORD_TYPE
                and caller_body is not None
                and r.record_type != "trade"
            ):
                resolved_skipped = ResolvedBody(
                    body=caller_body, provenance="caller-supplied-unverified"
                )
            if (
                r.canonical_symbol is not None
                and r.record_type in EVENT_TYPE_BY_RECORD_TYPE
            ):
                stream_k = StreamKey(
                    source=r.source,
                    canonical_symbol=r.canonical_symbol,
                    record_type=r.record_type,
                )
                existing_log = stream_logs.get(stream_k)
                if existing_log is not None:
                    for obs in existing_log.observations:
                        obs_k: BodyKey = (
                            obs.stream.source,
                            obs.stream.record_type,
                            obs.record_id,
                            obs.revision,
                        )
                        if obs_k == key and resolved_skipped is not None:
                            if body_sha256(resolved_skipped.body) != body_sha256(
                                obs.body
                            ):
                                raise FeatureIntegrityError(
                                    "body mismatch for skipped record in live slot"
                                )
                            if resolved_skipped.provenance != obs.body_provenance:
                                raise FeatureIntegrityError(
                                    "body provenance mismatch for skipped record "
                                    "in live slot"
                                )
                    for mbk, _ in existing_log.missing_body_keys:
                        if mbk == key and resolved_skipped is not None:
                            raise FeatureIntegrityError(
                                "body provided for skipped record in missing_body_keys"
                            )
            continue

        disposition_identity = (
            r.source,
            r.record_type,
            r.record_id,
            r.revision,
            r.sequence_number,
            r.available_time_utc,
            d.arrival_index,
            d.order_index,
            d.classifications,
        )
        if disposition_identity in seen_dispositions:
            continue
        seen_dispositions.add(disposition_identity)

        # 2. Not accepted check
        if "accepted" not in d.classifications:
            for classification in d.classifications:
                ignored_counts[classification] = (
                    ignored_counts.get(classification, 0) + 1
                )
            continue

        # 3. Accepted record validation
        if r.canonical_symbol is None:
            raise FeatureIntegrityError("canonical_symbol cannot be None")
        if r.record_type not in EVENT_TYPE_BY_RECORD_TYPE:
            raise FeatureIntegrityError(
                f"unrecognized stream record type: {r.record_type}"
            )
        try:
            event = MarketEvent.model_validate_json(r.payload_json)
        except Exception as exc:
            raise FeatureIntegrityError(f"invalid MarketEvent payload: {exc}") from exc
        allowed_events = EVENT_TYPE_BY_RECORD_TYPE[r.record_type]
        if event.event_type not in allowed_events:
            raise FeatureIntegrityError(
                f"event_type {event.event_type} not permitted for "
                f"record type {r.record_type}"
            )

        stream_key = StreamKey(
            source=r.source,
            canonical_symbol=r.canonical_symbol,
            record_type=r.record_type,
        )
        if stream_key not in stream_logs:
            stream_logs[stream_key] = _MutableStreamLog(stream=stream_key)
        log = stream_logs[stream_key]

        # 4. Body lookup and validation
        key = (r.source, r.record_type, r.record_id, r.revision)
        resolved = resolve_committed_body(r, caller_bodies.get(key))
        if resolved is None:
            if any(tracked == key for tracked, _precedes in log.missing_body_keys):
                continue
            log.missing_body_keys.append((key, log.next_slot))
            if len(log.missing_body_keys) > config.max_retained_observations_per_stream:
                log.missing_body_keys.pop(0)
            continue

        body = resolved.body
        body_provenance = resolved.provenance

        b_hash = body_sha256(body)
        is_duplicate = False
        for obs in log.observations:
            obs_k = (
                obs.stream.source,
                obs.stream.record_type,
                obs.record_id,
                obs.revision,
            )
            if obs_k == key:
                if body_sha256(obs.body) != b_hash:
                    raise FeatureIntegrityError(
                        "duplicate key with differing body sha256 detected in log"
                    )
                is_duplicate = True
                break
        if is_duplicate:
            continue

        if key in log.superseded:
            # Retained keys keep the accepted body hash on the log, so resume
            # reloads it. The same body is ignored. An unknown or different
            # hash fails closed, matching a cold admit of that same body.
            known_h = seen_body_hashes.get(key)
            if known_h != b_hash:
                raise FeatureIntegrityError(
                    "superseded key body hash is unknown or differs"
                )
            continue

        # The retention cap drops older superseded keys and their hashes.
        # A later copy is not a new observation when a higher revision is
        # still live. Cold admit forgets the hash at the cap, and resume
        # never stored it, so both fail closed.
        if any(
            obs.record_id == r.record_id and obs.revision > r.revision
            for obs in log.observations
        ):
            known_h = seen_body_hashes.get(key)
            if known_h != b_hash:
                raise FeatureIntegrityError(
                    "capped superseded key reappeared and its body hash "
                    "is unknown or differs"
                )
            continue

        seen_body_hashes[key] = b_hash

        # 5. Metadata fields
        sentinel_status = (
            d.sentinel_evaluation.gate.status
            if d.sentinel_evaluation is not None
            else "UNKNOWN"
        )
        if d.snapshot is None:
            raise FeatureIntegrityError("accepted disposition is missing a snapshot")
        snapshot_id = d.snapshot.snapshot_id

        # 6. Correction or slot assignment
        is_correction = "correction" in d.classifications
        if is_correction:
            live_index: int | None = None
            for idx, existing in enumerate(log.observations):
                if existing.record_id == r.record_id:
                    live_index = idx
                    break

            if live_index is not None:
                old_obs = log.observations[live_index]
                if (
                    old_obs.body_provenance == "committed-storage"
                    and body_provenance != "committed-storage"
                ):
                    raise FeatureIntegrityError(
                        "cannot replace committed-storage observation with "
                        "caller-supplied-unverified correction"
                    )
                if r.record_type == "bar":
                    if isinstance(old_obs.body, Bar) and isinstance(body, Bar):
                        if (
                            body.start_time_utc != old_obs.body.start_time_utc
                            or body.end_time_utc != old_obs.body.end_time_utc
                        ):
                            raise FeatureIntegrityError(
                                "corrected bar must preserve start/end interval"
                            )
                old_key: BodyKey = (
                    old_obs.stream.source,
                    old_obs.stream.record_type,
                    old_obs.record_id,
                    old_obs.revision,
                )
                log.superseded_hashes[old_key] = body_sha256(old_obs.body)
                log.superseded.append(old_key)
                log.superseded = _bounded_superseded(
                    log.superseded,
                    config.max_retained_observations_per_stream,
                    log.superseded_hashes,
                    seen_body_hashes,
                )
                log.log_revision += 1
                corrected_obs = AdmittedObservation(
                    schema_version="1.0.0",
                    stream=stream_key,
                    slot=old_obs.slot,
                    record_id=r.record_id,
                    revision=r.revision,
                    sequence_number=r.sequence_number,
                    event_time_utc=r.event_time_utc,
                    available_time_utc=r.available_time_utc,
                    correlation_id=r.correlation_id,
                    entitlement_policy=r.entitlement_policy,
                    snapshot_id=snapshot_id,
                    classifications=d.classifications,
                    certainty_multiplier=d.certainty_multiplier,
                    analysis_permitted=d.analysis_permitted,
                    sentinel_status=sentinel_status,
                    ingest_gap=old_obs.ingest_gap,
                    body=body,
                    body_provenance=body_provenance,
                )
                log.observations[live_index] = corrected_obs
                _note_highest_revision(
                    log.highest_revisions,
                    r.record_id,
                    r.revision,
                )
            else:
                if key in dropped_body_hashes:
                    if dropped_body_hashes[key] != b_hash:
                        raise FeatureIntegrityError(
                            "dropped correction key reused with a different body"
                        )
                    continue
                dropped_body_hashes[key] = b_hash
                target_in_missing = any(
                    mbk[2] == r.record_id for mbk, _ in log.missing_body_keys
                )
                if target_in_missing:
                    log.dropped_unadmitted_correction_count += 1
                    log.correction_reasons["CORRECTION_TARGET_NEVER_ADMITTED"] = (
                        config.reseed_after_observations
                    )
                else:
                    log.dropped_correction_count += 1
                    log.correction_reasons["CORRECTION_BEYOND_RETENTION"] = (
                        config.reseed_after_observations
                    )
                _note_highest_revision(
                    log.highest_revisions,
                    r.record_id,
                    r.revision,
                )
        else:
            # A first-seen revision is admitted, including one above zero.
            # Replay keeps that revision only while the record is still in
            # its own state. After this log retires the slot, an accepted
            # non-correction below the high-water mark must not open a slot.
            seen_revision = log.highest_revisions.get(r.record_id)
            if seen_revision is not None and r.revision < seen_revision:
                raise FeatureIntegrityError(
                    "accepted revision is below the highest revision seen"
                )
            if r.record_type == "bar" and isinstance(body, Bar):
                for existing in log.observations:
                    if isinstance(existing.body, Bar):
                        if (
                            existing.body.start_time_utc == body.start_time_utc
                            and existing.body.end_time_utc == body.end_time_utc
                        ):
                            raise FeatureIntegrityError(
                                "non-correction bar interval equals existing live slot"
                            )
            has_gap = any(
                c in ("sequence-gap", "data-gap", "time-gap") for c in d.classifications
            )
            new_obs = AdmittedObservation(
                schema_version="1.0.0",
                stream=stream_key,
                slot=log.next_slot,
                record_id=r.record_id,
                revision=r.revision,
                sequence_number=r.sequence_number,
                event_time_utc=r.event_time_utc,
                available_time_utc=r.available_time_utc,
                correlation_id=r.correlation_id,
                entitlement_policy=r.entitlement_policy,
                snapshot_id=snapshot_id,
                classifications=d.classifications,
                certainty_multiplier=d.certainty_multiplier,
                analysis_permitted=d.analysis_permitted,
                sentinel_status=sentinel_status,
                ingest_gap=has_gap,
                body=body,
                body_provenance=body_provenance,
            )
            log.observations.append(new_obs)
            _note_highest_revision(
                log.highest_revisions,
                r.record_id,
                r.revision,
            )
            log.next_slot += 1
            log.last_available_time_utc = r.available_time_utc
            log.last_sequence_number = r.sequence_number
            for reason in list(log.correction_reasons.keys()):
                log.correction_reasons[reason] -= 1
                if log.correction_reasons[reason] <= 0:
                    del log.correction_reasons[reason]

        # 7. Retention immediately after this observation
        while len(log.observations) > config.max_retained_observations_per_stream:
            evicted = log.observations.pop(0)
            log.dropped_count += 1
            log.superseded = _bounded_superseded(
                _without_record_keys(
                    log.superseded,
                    evicted,
                    log.superseded_hashes,
                    seen_body_hashes,
                ),
                config.max_retained_observations_per_stream,
                log.superseded_hashes,
                seen_body_hashes,
            )
        if log.observations:
            min_slot = log.observations[0].slot
            log.missing_body_keys = [
                entry for entry in log.missing_body_keys if entry[1] >= min_slot
            ]
        _bound_highest_revisions(log, config.max_retained_observations_per_stream)

    for bounded in stream_logs.values():
        _bound_highest_revisions(bounded, config.max_retained_observations_per_stream)

    # 8. Watermark computation
    source_watermarks: dict[str, int] = {}
    if prior is not None:
        source_watermarks.update(prior.watermark.source_watermarks)
    for log in stream_logs.values():
        for obs in log.observations:
            src = obs.stream.source
            source_watermarks[src] = max(
                source_watermarks.get(src, 0),
                obs.available_time_utc,
            )

    stream_watermarks: list[StreamWatermark] = []
    for stream_key in sorted(stream_logs.keys()):
        log = stream_logs[stream_key]
        active_reasons: list[str] = [
            r for r, count in log.correction_reasons.items() if count > 0
        ]
        if len(log.missing_body_keys) > 0:
            active_reasons.append("BODY_MISSING")
        if any(o.ingest_gap for o in log.observations):
            active_reasons.append("INGEST_GAP")
        degraded = tuple(sorted(set(active_reasons)))
        swm = StreamWatermark(
            schema_version="1.0.0",
            stream=stream_key,
            last_available_time_utc=log.last_available_time_utc,
            last_sequence_number=log.last_sequence_number,
            observation_count=len(log.observations),
            log_revision=log.log_revision,
            degraded_reasons=degraded,
            missing_body_count=len(log.missing_body_keys),
            dropped_correction_count=log.dropped_correction_count,
            dropped_unadmitted_correction_count=log.dropped_unadmitted_correction_count,
        )
        stream_watermarks.append(swm)

    feature_wm = FeatureWatermark(
        schema_version="1.0.0",
        as_of_utc=as_of_utc,
        source_watermarks=source_watermarks,
        streams=tuple(stream_watermarks),
    )

    frozen_logs = tuple(
        StreamLog(
            schema_version=CHECKPOINT_SCHEMA_VERSION,
            stream=slog.stream,
            observations=tuple(slog.observations),
            superseded=tuple(slog.superseded),
            superseded_body_sha256=tuple(
                (key, slog.superseded_hashes[key]) for key in slog.superseded
            ),
            highest_revisions=tuple(
                sorted(
                    (record_id, revision)
                    for record_id, revision in slog.highest_revisions.items()
                    if revision > 0
                )
            ),
            log_revision=slog.log_revision,
            next_slot=slog.next_slot,
            dropped_count=slog.dropped_count,
            dropped_correction_count=slog.dropped_correction_count,
            dropped_unadmitted_correction_count=(
                slog.dropped_unadmitted_correction_count
            ),
            missing_body_keys=tuple(slog.missing_body_keys),
            correction_reasons=tuple(sorted(slog.correction_reasons.items())),
            last_available_time_utc=slog.last_available_time_utc,
            last_sequence_number=slog.last_sequence_number,
        )
        for _, slog in sorted(stream_logs.items())
    )

    return AdmissionBatch(
        schema_version="1.0.0",
        as_of_utc=as_of_utc,
        logs=frozen_logs,
        watermark=feature_wm,
        ignored_counts=ignored_counts,
    )


class FeatureCheckpoint(CeresBaseModel):
    schema_version: Literal["1.1.0"] = "1.1.0"
    batch: AdmissionBatch
    config_sha256: Sha256Checksum
    registry_revisions: tuple[str, ...]
    checkpoint_sha256: Sha256Checksum
    authentication: str

    @model_validator(mode="before")
    @classmethod
    def reject_unsupported_version(cls, data: object) -> object:
        return _reject_unsupported_checkpoint_version(data)

    @model_validator(mode="after")
    def validate_checkpoint(self) -> FeatureCheckpoint:
        revs = list(self.registry_revisions)
        if revs != sorted(revs) or len(revs) != len(set(revs)):
            raise ValueError("registry revisions must be sorted and unique")
        payload = self.model_dump(
            mode="json",
            exclude={"checkpoint_sha256", "authentication"},
        )
        expected_sha = hashlib.sha256(canonical_payload_bytes(payload)).hexdigest()
        if self.checkpoint_sha256 != expected_sha:
            raise ValueError(
                f"checkpoint_sha256 {self.checkpoint_sha256} does not "
                f"match {expected_sha}"
            )
        return self


def seal_checkpoint(
    batch: AdmissionBatch,
    config: FeatureEngineConfig,
    registry_revisions: Sequence[str],
    authenticator: ReplayCheckpointAuthenticator,
) -> FeatureCheckpoint:
    """Seal and authenticate an AdmissionBatch into a durable FeatureCheckpoint."""
    cfg_sha = config_sha256(config)
    sorted_revs = tuple(sorted(set(registry_revisions)))
    payload = {
        "batch": batch.model_dump(mode="json"),
        "config_sha256": cfg_sha,
        "registry_revisions": list(sorted_revs),
        "schema_version": CHECKPOINT_SCHEMA_VERSION,
    }
    raw_bytes = canonical_payload_bytes(payload)
    chk_sha = hashlib.sha256(raw_bytes).hexdigest()
    auth_sig = authenticator.authenticate(raw_bytes)
    return FeatureCheckpoint(
        schema_version=CHECKPOINT_SCHEMA_VERSION,
        batch=batch,
        config_sha256=cfg_sha,
        registry_revisions=sorted_revs,
        checkpoint_sha256=chk_sha,
        authentication=auth_sig,
    )


def open_checkpoint(
    checkpoint: FeatureCheckpoint,
    config: FeatureEngineConfig,
    registry_revisions: Sequence[str],
    authenticator: ReplayCheckpointAuthenticator,
) -> AdmissionBatch:
    """Verify and unpack an authenticated FeatureCheckpoint."""
    if checkpoint.schema_version != CHECKPOINT_SCHEMA_VERSION or any(
        log.schema_version != CHECKPOINT_SCHEMA_VERSION for log in checkpoint.batch.logs
    ):
        raise FeatureIntegrityError("unsupported checkpoint version")
    expected_cfg_sha = config_sha256(config)
    if checkpoint.config_sha256 != expected_cfg_sha:
        raise FeatureIntegrityError("checkpoint config sha256 mismatch")
    expected_revs = tuple(sorted(set(registry_revisions)))
    if checkpoint.registry_revisions != expected_revs:
        raise FeatureIntegrityError("checkpoint registry revisions mismatch")
    payload = checkpoint.model_dump(
        mode="json",
        exclude={"checkpoint_sha256", "authentication"},
    )
    raw_bytes = canonical_payload_bytes(payload)
    expected_chk_sha = hashlib.sha256(raw_bytes).hexdigest()
    if checkpoint.checkpoint_sha256 != expected_chk_sha:
        raise FeatureIntegrityError("checkpoint sha256 mismatch")
    try:
        authenticator.verify(raw_bytes, checkpoint.authentication)
    except Exception as exc:
        raise FeatureIntegrityError(
            f"checkpoint authentication verification failed: {exc}"
        ) from exc
    return checkpoint.batch
