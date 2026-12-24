"""Committed SPX spot evidence for the quote-only bar/spot publication boundary."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass

from ceres_contracts import DuckDBHistoryReader
from ceres_contracts.contracts import MarketEvent
from ceres_contracts.storage_contracts import StorageRecord
from ceres_features.models import (
    AdmittedObservation,
    FeatureIntegrityError,
    IndexLevelObservation,
)
from ceres_features.watermark import (
    require_committed_provenance,
    resolve_committed_body,
)
from ceres_replay.models import canonical_payload_bytes


@dataclass(frozen=True)
class SpxStreamEvidence:
    spot: AdmittedObservation
    record: StorageRecord
    bar_records: tuple[StorageRecord, ...]
    reader: DuckDBHistoryReader
    cutoff: int
    records_sha256: str

    def issue(self, now: int) -> str | None:
        try:
            if self.cutoff > now:
                return "evidence-not-yet-available"
            return self.reader.verify_committed_records(
                (self.record, *self.bar_records),
                as_of_utc=now,
                verify_record_payloads=True,
            )
        except Exception:
            return "provenance-unverified"


def committed_spot_evidence(
    spot: AdmittedObservation,
    record: StorageRecord,
    bar_records: tuple[StorageRecord, ...],
    reader: DuckDBHistoryReader,
    cutoff: int,
    now: int,
) -> SpxStreamEvidence:
    require_committed_provenance((spot,))
    body = spot.body
    if (
        not isinstance(body, IndexLevelObservation)
        or not spot.analysis_permitted
        or spot.sentinel_status != "GREEN"
        or spot.ingest_gap
        or spot.certainty_multiplier <= 0
    ):
        raise FeatureIntegrityError("spot evidence not admissible")
    if (
        body.level <= 0
        or body.canonical_symbol != "SPX"
        or record.canonical_symbol != "SPX"
        or spot.stream.canonical_symbol != "SPX"
        or record.record_type != "index-level"
        or spot.stream.record_type != "index-level"
    ):
        raise FeatureIntegrityError("spot instrument mismatch")
    if (
        spot.record_id,
        spot.revision,
        spot.sequence_number,
        spot.event_time_utc,
        spot.available_time_utc,
        spot.entitlement_policy,
        spot.stream.source,
        spot.correlation_id,
    ) != (
        record.record_id,
        record.revision,
        record.sequence_number,
        record.event_time_utc,
        record.available_time_utc,
        record.entitlement_policy,
        record.source,
        record.correlation_id,
    ):
        raise FeatureIntegrityError("spot metadata mismatch")
    if (
        body.record_id != record.record_id
        or body.revision != record.revision
        or record.available_time_utc > cutoff
        or record.event_time_utc > cutoff
        or cutoff > now
    ):
        raise FeatureIntegrityError("spot cutoff mismatch")
    resolved = resolve_committed_body(record, body)
    if resolved is None or resolved.provenance != "committed-storage":
        raise FeatureIntegrityError("spot body not committed")
    if not bar_records or any(
        (r.source, r.entitlement_policy, r.canonical_symbol)
        != (record.source, record.entitlement_policy, "SPX")
        for r in bar_records
    ):
        raise FeatureIntegrityError("spot/bar source mismatch")
    if any(
        MarketEvent.model_validate_json(item.payload_json).quality_state != "green"
        for item in (record, *bar_records)
    ):
        raise FeatureIntegrityError("live stream source quality unverified")
    digest = hashlib.sha256(
        canonical_payload_bytes(
            [r.model_dump(mode="json") for r in (record, *bar_records)]
        )
    ).hexdigest()
    proof = SpxStreamEvidence(spot, record, bar_records, reader, cutoff, digest)
    if proof.issue(now) is not None:
        raise FeatureIntegrityError("spot storage verification failed")
    return proof
