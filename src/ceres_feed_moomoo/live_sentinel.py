"""Real-source Sentinel requests; no demo factories or invented quote values.

History bars use reviewed entitlement/session dependencies. Integrity is checked
by real manifest-backed replay and the bridge's final committed-record verifier.
Live quote snapshots additionally require the actual bid/ask and sizes. This is
sampled quote ingestion, not a claim of complete tick-by-tick provider sequencing.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field

from ceres_contracts import EntitlementRegistry
from ceres_contracts.contracts import MarketEvent
from ceres_contracts.storage_contracts import StorageRecord
from ceres_feed_moomoo.feed import _number
from ceres_feed_moomoo.models import FeedError
from ceres_sentinel.integrations import entitlement_signal, session_signal
from ceres_sentinel.models import (
    FeedDependencySignal,
    FeedObservation,
    RecoveryEvidence,
    SentinelConfiguration,
    SentinelEvaluationRequest,
)


@dataclass
class SpxSentinelFactory:
    entitlements: EntitlementRegistry
    bar_configuration: SentinelConfiguration
    quote_configuration: SentinelConfiguration
    recovery_evidence: tuple[RecoveryEvidence, ...] = ()
    _quotes: dict[str, dict[str, object]] = field(default_factory=dict, repr=False)
    _admission: object = field(default=None, init=False, repr=False)

    def __post_init__(self):
        if any(
            not isinstance(proof, RecoveryEvidence) for proof in self.recovery_evidence
        ):
            raise FeedError("stream-recovery-evidence-invalid")
        if len({proof.dependency_id for proof in self.recovery_evidence}) != len(
            self.recovery_evidence
        ):
            raise FeedError("stream-recovery-evidence-ambiguous")
        for config, required in [
            (self.bar_configuration, {"entitlement", "session"}),
            (self.quote_configuration, {"entitlement", "session", "provider-feed"}),
        ]:
            kinds = {r.kind for r in config.required_dependencies}
            if kinds != required:
                raise FeedError("stream-sentinel-dependencies-unsupported")
            if any(
                r.canonical_symbol not in {None, "SPX"}
                for r in config.required_dependencies
            ):
                raise FeedError("stream-sentinel-symbol-invalid")

    def observe_record(self, record: StorageRecord, raw: Mapping[str, object]):
        if record.record_type == "index-level":
            # A bounded per-record quote observation, no account/key or full payload.
            values = {
                name: raw.get(name)
                for name in ("bid_price", "ask_price", "bid_size", "ask_size")
            }
            if len(self._quotes) >= 10000 and record.record_id not in self._quotes:
                raise FeedError("stream-quote-observation-bound")
            self._quotes[record.record_id] = values

    def __call__(self, context):
        if self._admission is not None:
            return self._admission.replay_request(context)
        return self.request(
            context.storage_record, context.code_version, context.registry
        )

    def request(
        self,
        rec,
        code_version,
        registry,
        evidence_refs=(),
        expected_adapter_watermark=None,
    ):
        event = MarketEvent.model_validate_json(rec.payload_json)
        now = rec.available_time_utc
        config = (
            self.bar_configuration
            if rec.record_type == "bar"
            else self.quote_configuration
        )
        if expected_adapter_watermark is not None:
            config = config.model_copy(
                update={
                    "required_dependencies": tuple(
                        req.model_copy(
                            update={"expected_watermark": expected_adapter_watermark}
                        )
                        if req.kind == "provider-feed"
                        else req
                        for req in config.required_dependencies
                    )
                }
            )
        feed = []
        sessions = []
        rights = []
        for requirement in config.required_dependencies:
            if requirement.kind == "entitlement":
                signal = entitlement_signal(
                    dependency_id=requirement.dependency_id,
                    source=requirement.source,
                    registry=self.entitlements,
                    source_time_utc=now,
                    evaluation_time_utc=now,
                    evidence_refs=evidence_refs
                    + tuple(
                        ref
                        for proof in self.recovery_evidence
                        for ref in proof.baseline_evidence_refs
                    ),
                )
                rights.append(signal)
                matches = [
                    row
                    for row in self.entitlements.records
                    if row.source == requirement.source
                    and row.entitlement_policy == requirement.entitlement_policy
                ]
                if len(matches) != 1:
                    raise FeedError("stream-sentinel-entitlement-ambiguous")
            elif requirement.kind == "session":
                signal = session_signal(
                    dependency_id=requirement.dependency_id,
                    source=requirement.source,
                    canonical_symbol="SPX",
                    registry=registry,
                    evaluation_time_utc=now,
                )
                sessions.append(signal)
            else:
                raw = self._quotes.get(rec.record_id)
                if raw is None:
                    raise FeedError("stream-live-quote-observation-missing")
                if requirement.expected_watermark_source not in {None, "adapter"}:
                    raise FeedError("stream-provider-sequence-unavailable")
                obs = FeedObservation(
                    schema_version="1.0.0",
                    event_id=event.event_id,
                    correlation_id=event.correlation_id,
                    source_symbol=event.source_symbol,
                    mapped_canonical_symbol="SPX",
                    event_time_utc=event.event_time_utc,
                    provider_time_utc=event.provider_time_utc,
                    received_time_utc=event.received_time_utc,
                    available_time_utc=event.available_time_utc,
                    sequence_number=event.sequence_number,
                    source_watermark=event.sequence_number,
                    revision=rec.revision,
                    correction=False,
                    bid=_number(raw["bid_price"]),
                    ask=_number(raw["ask_price"]),
                    bid_size=_number(raw["bid_size"]),
                    ask_size=_number(raw["ask_size"]),
                    evidence_refs=evidence_refs
                    + tuple(
                        ref
                        for proof in self.recovery_evidence
                        for ref in proof.baseline_evidence_refs
                    ),
                )
                signal = FeedDependencySignal(
                    schema_version="1.0.0",
                    dependency_id=requirement.dependency_id,
                    source=rec.source,
                    canonical_symbol="SPX",
                    source_time_utc=rec.received_time_utc,
                    evaluation_time_utc=now,
                    connection_state="connected",
                    last_heartbeat_time_utc=rec.received_time_utc,
                    source_watermark=rec.sequence_number,
                    observations=(obs,),
                    reference_quotes=(),
                    evidence_refs=evidence_refs
                    + tuple(
                        ref
                        for proof in self.recovery_evidence
                        for ref in proof.baseline_evidence_refs
                    ),
                )
                feed.append(signal)
        return SentinelEvaluationRequest(
            schema_version="1.0.0",
            evaluation_id=f"evaluation:spx-{rec.record_type}-{rec.sequence_number}",
            correlation_id=rec.correlation_id,
            code_version=code_version,
            evaluation_time_utc=now,
            configuration=config,
            feed_signals=tuple(feed),
            entitlement_signals=tuple(rights),
            session_signals=tuple(sessions),
            previous_health=(),
            recovery_evidence=self.recovery_evidence,
        )
