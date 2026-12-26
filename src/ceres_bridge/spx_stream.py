"""Committed SPX spot evidence for the quote-only bar/spot publication boundary."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, replace
from typing import Literal

from ceres_contracts import DuckDBHistoryReader
from ceres_contracts.contracts import CeresBaseModel, MarketEvent
from ceres_contracts.provider_governance import EntitlementRegistry
from ceres_contracts.storage_contracts import StorageRecord
from ceres_features.bindings import FeatureBindings
from ceres_features.cross_market import CrossInputs
from ceres_features.desk_structure import DeskFreshValue, desk_fresh_value
from ceres_features.models import (
    AdmittedObservation,
    FeatureIntegrityError,
    IndexLevelObservation,
)
from ceres_features.volatility import evaluate_volatility
from ceres_features.watermark import (
    require_committed_provenance,
    resolve_committed_body,
)
from ceres_replay.models import canonical_payload_bytes

from .governance import SourceInput

_VOL_SYMBOLS = frozenset({"VIX", "VIX1D", "VIX9D"})
_QUOTE_MAX_AGE_NS = 15_000_000_000


class DeskVolatility(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    evidence_cutoff_utc: str
    records_sha256: str
    sources: tuple[str, ...]
    vix1d_vix: DeskFreshValue | None = None
    vix9d_vix: DeskFreshValue | None = None

    def visible(
        self, now: int, auth_deadline: int | None = None
    ) -> DeskVolatility | None:
        values = {"vix1d_vix": None, "vix9d_vix": None}
        for name in ("vix1d_vix", "vix9d_vix"):
            value = getattr(self, name)
            if value is None:
                continue
            expiry = int(value.fresh_until_utc)
            if auth_deadline is not None:
                expiry = min(expiry, auth_deadline - 1)
            if now <= expiry:
                values[name] = value.model_copy(update={"fresh_until_utc": str(expiry)})
        return self.model_copy(update=values) if any(values.values()) else None


@dataclass(frozen=True)
class SpxStreamEvidence:
    spot: AdmittedObservation
    record: StorageRecord
    bar_records: tuple[StorageRecord, ...]
    reader: DuckDBHistoryReader
    cutoff: int
    records_sha256: str
    volatility: DeskVolatility | None = None
    volatility_records: tuple[StorageRecord, ...] = ()
    volatility_sources: tuple[SourceInput, ...] = ()

    @property
    def records(self) -> tuple[StorageRecord, ...]:
        return (self.record, *self.bar_records)

    def issue(self, now: int) -> str | None:
        try:
            if self.cutoff > now:
                return "evidence-not-yet-available"
            return self.reader.verify_committed_records(
                self.records,
                as_of_utc=now,
                verify_record_payloads=True,
            )
        except Exception:
            return "provenance-unverified"


def _require_index_record(
    spot: AdmittedObservation,
    record: StorageRecord,
    symbol: str,
    cutoff: int,
    now: int,
) -> None:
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
        or body.canonical_symbol != symbol
        or record.canonical_symbol != symbol
        or spot.stream.canonical_symbol != symbol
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
        or record.event_time_utc > record.available_time_utc
        or record.event_time_utc > cutoff
        or cutoff > now
    ):
        raise FeatureIntegrityError("spot cutoff mismatch")
    resolved = resolve_committed_body(record, body)
    if resolved is None or resolved.provenance != "committed-storage":
        raise FeatureIntegrityError("spot body not committed")


def committed_spot_evidence(
    spot: AdmittedObservation,
    record: StorageRecord,
    bar_records: tuple[StorageRecord, ...],
    reader: DuckDBHistoryReader,
    cutoff: int,
    now: int,
) -> SpxStreamEvidence:
    _require_index_record(spot, record, "SPX", cutoff, now)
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


def desk_volatility_sources(inputs: CrossInputs) -> tuple[SourceInput, ...]:
    return tuple(
        SourceInput(
            obs.stream.source, obs.stream.canonical_symbol, obs.entitlement_policy
        )
        for obs in inputs.observations
    )


def bind_desk_volatility(
    proof: SpxStreamEvidence,
    inputs: CrossInputs,
    records: tuple[StorageRecord, ...],
    bindings: FeatureBindings,
    entitlements: EntitlementRegistry,
    now: int,
) -> SpxStreamEvidence:
    """Attach already-admitted, synchronized index levels to a verified publication."""
    observed = {obs.stream.canonical_symbol: obs for obs in inputs.observations}
    stored = {record.canonical_symbol: record for record in records}
    if (
        inputs.as_of_utc != proof.cutoff
        or not 2 <= len(observed) <= 3
        or len(inputs.observations) != len(observed)
        or len(records) != len(stored)
        or observed.keys() != stored.keys()
        or not observed.keys() <= _VOL_SYMBOLS
        or "VIX" not in observed
        or inputs.config.sync_tolerance_ns > _QUOTE_MAX_AGE_NS
    ):
        raise FeatureIntegrityError("volatility evidence scope mismatch")
    streams = {obs.stream for obs in observed.values()}
    if (
        {item.stream for item in inputs.capabilities} != streams
        or {item.stream for item in inputs.watermarks} != streams
        or inputs.contracts
        or inputs.dividends is not None
        or any(
            cap.declared_delay_ns or cap.max_age_ns > _QUOTE_MAX_AGE_NS
            for cap in inputs.capabilities
        )
    ):
        raise FeatureIntegrityError("volatility evidence clocks unverified")
    for symbol, obs in observed.items():
        record = stored[symbol]
        _require_index_record(obs, record, symbol, proof.cutoff, now)
        if (
            MarketEvent.model_validate_json(record.payload_json).quality_state
            != "green"
        ):
            raise FeatureIntegrityError("volatility source quality unverified")
    require_current_desk_volatility(proof, records, entitlements, now)
    features = {
        value.name: desk_fresh_value(value)
        for value in evaluate_volatility(inputs, bindings).features
    }
    one_day = features["vol.vix1d_vix_ratio"]
    nine_day = features["vol.vix9d_vix_ratio"]
    if one_day is None and nine_day is None:
        return proof
    return replace(
        proof,
        volatility=DeskVolatility(
            evidence_cutoff_utc=str(proof.cutoff),
            records_sha256=hashlib.sha256(
                canonical_payload_bytes([r.model_dump(mode="json") for r in records])
            ).hexdigest(),
            sources=tuple(sorted({r.source for r in records})),
            vix1d_vix=one_day,
            vix9d_vix=nine_day,
        ),
        volatility_records=records,
        volatility_sources=desk_volatility_sources(inputs),
    )


def require_current_desk_volatility(
    proof: SpxStreamEvidence,
    records: tuple[StorageRecord, ...],
    entitlements: EntitlementRegistry,
    now: int,
) -> None:
    """Reject a selected green level if a newer or ambiguous row is visible."""
    reader = proof.reader
    start = max(0, proof.cutoff - _QUOTE_MAX_AGE_NS)
    windows = []
    for source in sorted({record.source for record in records}):
        end = {
            "available_from_utc": start,
            "available_to_utc": now,
            "record_type": "index-level",
        }
        fingerprint = reader.manifest_fingerprint("silver", source, **end)
        rows = reader.read(
            "silver",
            source,
            **end,
            entitlement=entitlements,
            as_of_utc=now,
            latest_revisions_only=True,
        )
        if rows.num_rows > 3000:
            raise FeatureIntegrityError("volatility storage window too large")
        visible = tuple(StorageRecord.model_validate(row) for row in rows.to_pylist())
        for selected in (r for r in records if r.source == source):
            if selected not in visible or any(
                row != selected
                and row.canonical_symbol in (None, selected.canonical_symbol)
                and (
                    row.event_time_utc >= selected.event_time_utc
                    or row.available_time_utc > selected.available_time_utc
                )
                for row in visible
            ):
                raise FeatureIntegrityError("volatility evidence superseded")
        windows.append((source, "index-level", start, now, fingerprint))
    if (
        reader.verify_committed_records(
            records,
            as_of_utc=now,
            verify_record_payloads=True,
            stream_windows=tuple(windows),
        )
        is not None
    ):
        raise FeatureIntegrityError("volatility storage verification failed")
