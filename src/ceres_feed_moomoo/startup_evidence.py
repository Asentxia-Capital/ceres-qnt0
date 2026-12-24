"""Isolated UNKNOWN-quality staging and actual committed evidence verification.

This module cannot construct GREEN events, RecoveryEvidence or publish a frame.
All captured events retain UNKNOWN quality; ordinary replay refuses analysis.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

from ceres_contracts import DuckDBHistoryReader, ParquetSegmentStorage, StorageLayout
from ceres_contracts.contracts import Bar, MarketEvent
from ceres_contracts.storage_contracts import StorageRecord, value_body_digest

from .models import FeedError
from .source_quality import digest, policy_digest

_ISSUED = object()
_RECEIPTS = {}


@dataclass(frozen=True)
class StartupEvidence:
    """A storage-verification result, explicitly not a recovery or quality grant."""

    reader: DuckDBHistoryReader = field(repr=False)
    records: tuple[StorageRecord, ...] = field(repr=False)
    windows: tuple
    input_cutoff: int
    verified_at: int
    startup_receipt: object
    policy_sha256: str
    evidence_ref: str
    _seal: object = field(repr=False)

    def require(self, policy, quality, now):
        if (
            _RECEIPTS.get(id(self)) is not self
            or self._seal is not _ISSUED
            or self.startup_receipt is not quality.receipt(policy, now)
            or self.policy_sha256 != policy_digest(policy)
            or not self.input_cutoff <= self.verified_at <= now
        ):
            raise FeedError("stream-startup-evidence-invalid")
        if (
            self.reader.verify_committed_records(
                self.records,
                as_of_utc=self.input_cutoff,
                verify_record_payloads=True,
                stream_windows=self.windows,
            )
            is not None
        ):
            raise FeedError("stream-startup-evidence-corrupt")

    def require_available(self, canonical_record, now):
        if _RECEIPTS.get(id(self)) is not self:
            raise FeedError("stream-startup-evidence-invalid")
        if (
            self.reader.verify_committed_records(
                self.records,
                as_of_utc=self.input_cutoff,
                verify_record_payloads=True,
                stream_windows=self.windows,
            )
            is not None
        ):
            raise FeedError("stream-startup-evidence-corrupt")
        if not self.verified_at <= canonical_record.available_time_utc <= now:
            raise FeedError("stream-startup-evidence-not-yet-available")
        original = next(
            (r for r in self.records if r.record_id == canonical_record.record_id), None
        )
        if original is None:
            raise FeedError("stream-startup-evidence-record-mismatch")
        available = canonical_record.available_time_utc
        event = MarketEvent.model_validate_json(original.payload_json).model_copy(
            update={"available_time_utc": available}
        )
        update = {
            "available_time_utc": available,
            "payload_json": event.model_dump_json(),
        }
        if original.record_type == "bar":
            body = Bar.model_validate_json(original.value_body_json).model_copy(
                update={"available_time_utc": available}
            )
            from ceres_replay.models import canonical_payload_bytes

            payload = canonical_payload_bytes(body.model_dump(mode="json")).decode()
            update.update(
                value_body_json=payload, value_body_sha256=value_body_digest(payload)
            )
        if original.model_copy(update=update) != canonical_record:
            raise FeedError("stream-startup-evidence-record-mismatch")


def _scope(records, quality, policy, now):
    receipt = quality.receipt(policy, now)
    if (
        not records
        or len(records) > 1001
        or len({r.record_id for r in records}) != len(records)
    ):
        raise FeedError("stream-startup-evidence-records-invalid")
    bars = tuple(r for r in records if r.record_type == "bar")
    quotes = tuple(r for r in records if r.record_type == "index-level")
    if (
        tuple(sorted(r.event_time_utc for r in bars)) != receipt.completed_ends
        or len(quotes) != 1
        or quotes[0].event_time_utc != receipt.final_quote_utc
    ):
        raise FeedError("stream-startup-evidence-scope-mismatch")
    if (
        tuple(r.sequence_number for r in sorted(bars, key=lambda r: r.event_time_utc))
        != tuple(range(1, len(bars) + 1))
        or quotes[0].sequence_number != 1
    ):
        raise FeedError("stream-startup-adapter-sequence-invalid")
    for rec in records:
        if (
            MarketEvent.model_validate_json(rec.payload_json).quality_state != "unknown"
            or rec.source != "moomoo"
            or rec.canonical_symbol != "SPX"
            or rec.available_time_utc < receipt.completed_at
            or rec.available_time_utc > now
        ):
            raise FeedError("stream-startup-staging-must-remain-unknown")
    return receipt


def capture_startup_evidence(parent, records, raw_fields, policy, quality, clock):
    """Called only after explicit runtime opt-in and all source/rights checks.

    The caller must already have actual storage rights/PurposeGrants. It writes
    UNKNOWN-quality normalized evidence to a fresh dedicated child namespace.
    This operation supplies no retries, overwrite or canonical/analysis grant.
    """
    records = tuple(records)
    now = clock()
    _scope(records, quality, policy, now)
    if set(raw_fields) != {r.record_id for r in records}:
        raise FeedError("stream-startup-source-fields-missing")
    for rec in records:
        decision = quality.validate_record(rec, raw_fields[rec.record_id], policy, now)
        quality.require_decision(rec, decision, policy, now)
    target = Path(parent) / "startup-evidence"
    if target.exists():
        raise FeedError("stream-startup-staging-already-exists")
    with ParquetSegmentStorage(target) as storage:
        for kind in ("bar", "index-level"):
            quality.require(policy, clock())
            storage.write_segment(
                tuple(r for r in records if r.record_type == kind),
                policy.entitlements,
                clock(),
            )
    return verify_startup_evidence(
        DuckDBHistoryReader(StorageLayout(target)), records, policy, quality, clock
    )


def verify_startup_evidence(reader, records, policy, quality, clock):
    records = tuple(records)
    cutoff = clock()
    receipt = _scope(records, quality, policy, cutoff)
    if reader.layout.root.name != "startup-evidence":
        raise FeedError("stream-startup-staging-namespace-invalid")
    windows = []
    for kind in ("bar", "index-level"):
        selected = tuple(r for r in records if r.record_type == kind)
        start = min(r.available_time_utc for r in selected)
        fingerprint = reader.manifest_fingerprint(
            "silver",
            policy.source,
            available_from_utc=start,
            available_to_utc=cutoff,
            record_type=kind,
        )
        windows.append((policy.source, kind, start, cutoff, fingerprint))
        table = reader.read(
            "silver",
            policy.source,
            available_from_utc=start,
            available_to_utc=cutoff,
            entitlement=policy.entitlements,
            as_of_utc=cutoff,
            purpose="replay",
            timestamp_contract=policy.contracts[kind],
            record_type=kind,
        )
        actual = {
            rec.record_id: rec
            for row in table.to_pylist()
            for rec in (StorageRecord.model_validate(row),)
        }
        if len(actual) != table.num_rows or actual != {
            r.record_id: r for r in selected
        }:
            raise FeedError("stream-startup-readback-mismatch")
    if (
        reader.verify_committed_records(
            records,
            as_of_utc=cutoff,
            verify_record_payloads=True,
            stream_windows=tuple(windows),
        )
        is not None
    ):
        raise FeedError("stream-startup-evidence-corrupt")
    verified = clock()
    if verified < cutoff:
        raise FeedError("stream-startup-verification-clock-regressed")
    quality.require(policy, verified)
    import hashlib

    evidence_ref = (
        "spx-unknown-startup:"
        + hashlib.sha256(
            repr(
                (
                    tuple(digest(r) for r in records),
                    windows,
                    receipt.receipt_id,
                    cutoff,
                    verified,
                )
            ).encode()
        ).hexdigest()
    )
    result = StartupEvidence(
        reader,
        records,
        tuple(windows),
        cutoff,
        verified,
        receipt,
        policy_digest(policy),
        evidence_ref,
        _ISSUED,
    )
    if len(_RECEIPTS) >= 256:
        raise FeedError("stream-startup-evidence-bound")
    _RECEIPTS[id(result)] = result
    return result
