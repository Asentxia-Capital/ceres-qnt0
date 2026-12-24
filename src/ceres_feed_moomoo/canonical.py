"""Governed SPX stream sink using real storage/replay/bridge boundaries.

No fixture writer is unlocked. Raw inputs and the App Key are never serialized.
A successful network observation is not an entitlement or timestamp approval.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field

from ceres_bridge import BridgeStore
from ceres_bridge.governance import SourceInput, require_display_inputs
from ceres_contracts import (
    DuckDBHistoryReader,
    EntitlementRegistry,
    ParquetSegmentStorage,
    ProviderTimestampContract,
    StorageLayout,
)
from ceres_contracts.contracts import Bar, MarketEvent, PriceValue
from ceres_contracts.provider_governance import (
    PurposePolicyExtension,
    authorize_use,
    require_authorized_use,
)
from ceres_contracts.storage_contracts import StorageRecord, value_body_digest
from ceres_features.config import FeatureEngineConfig
from ceres_features.models import IndexLevelObservation
from ceres_features.watermark import admit, require_committed_provenance
from ceres_registry import Registry
from ceres_registry.timeutil import server_now_ns
from ceres_replay import ReplayEngine
from ceres_replay.models import canonical_payload_bytes

from .canonical_admission import SpxCanonicalAdmission, later_availability
from .commit_guard import CanonicalCommitGuard
from .feed import _number, vendor_update_ns
from .history import ParsedKlineBar
from .live_sentinel import SpxSentinelFactory
from .models import FeedError
from .pacing import _exclusive_file
from .startup_evidence import capture_startup_evidence
from .streaming import NY, CashSession, SpxTick, StreamBatch


class PermissionBinding(BaseModel):
    """Owner-reviewed local SDK/index permission evidence, never cloud inference."""

    model_config = ConfigDict(extra="forbid", frozen=True)
    symbol: str
    transport: str
    delivery: str
    verification_status: str
    evidence_refs: tuple[str, ...] = Field(min_length=1)
    reviewed_at_utc: int
    expires_at_utc: int

    def require_current(self, now: int):
        if (
            self.symbol != "US..SPX"
            or self.transport != "desktop-sdk"
            or self.delivery != "real-time"
            or self.verification_status not in {"verified", "owner-confirmed"}
            or not self.reviewed_at_utc <= now < self.expires_at_utc
            or not all(self.evidence_refs)
        ):
            raise FeedError("spx-sdk-permission-binding-unverified")


@dataclass(frozen=True)
class SpxAuthority:
    entitlements: EntitlementRegistry
    purposes: PurposePolicyExtension
    contracts: Mapping[str, ProviderTimestampContract]
    registry: Registry
    permission: PermissionBinding
    source: str = "moomoo"

    def entitlement(self):
        rows = [r for r in self.entitlements.records if r.source == self.source]
        if len(rows) != 1:
            raise FeedError("stream-entitlement-missing-or-ambiguous")
        return rows[0]

    def require(self, now: int):
        row = self.entitlement()
        self.permission.require_current(now)
        if self.source != "moomoo" or row.live_history_schema_consistent != "yes":
            raise FeedError("stream-live-history-contract-unverified")
        sources = (SourceInput(self.source, "SPX", row.entitlement_policy, "live"),)
        require_display_inputs(
            sources, self.entitlements, self.purposes, now, compute=True
        )
        require_authorized_use(
            authorize_use(
                row,
                "store_retain",
                now,
                "normalized",
                purpose_policy=self.purposes,
                requested_freshness="live",
                instrument="SPX",
            )
        )
        for kind in ("bar", "index-level"):
            contract = self.contracts.get(kind)
            if (
                contract is None
                or contract.source != self.source
                or contract.record_type != kind
                or not contract.is_strict_replay_eligible(now)
            ):
                raise FeedError("stream-timestamp-contract-unverified")
            mappings = {m.canonical_field: m for m in contract.mappings}
            if mappings["event_time_utc"].mapping_kind != "source-field":
                raise FeedError("stream-event-clock-must-be-source")
            for key in ("received_time_utc", "available_time_utc"):
                if (
                    mappings[key].mapping_kind != "system-receipt"
                    or mappings[key].timezone != "UTC"
                ):
                    raise FeedError("stream-clock-mapping-unsupported")
            if mappings["provider_time_utc"].mapping_kind not in {
                "source-field",
                "system-receipt",
            }:
                raise FeedError("stream-provider-clock-unsupported")
            if (
                kind == "bar"
                and mappings["provider_time_utc"].mapping_kind == "source-field"
                and mappings["provider_time_utc"].source_field
                == mappings["event_time_utc"].source_field
            ):
                raise FeedError("bar-end-is-not-publication-evidence")
        instrument = self.registry.select_instrument("SPX", now).document
        if instrument.product_type != "index" or instrument.source_symbol not in {
            "US..SPX",
            ".SPX",
        }:
            raise FeedError("cash-index-registry-mapping-unapproved")

    def session(self, day: dt.date, now: int) -> CashSession | None:
        self.require(now)
        bounds = self.registry.rth_bounds_utc("SPX", day, now)
        if bounds is None:
            return None
        instrument = self.registry.select_instrument("SPX", now).document
        return CashSession(day, *bounds, instrument.revision_id)

    def clocks(
        self,
        kind: str,
        raw: Mapping[str, object],
        event: int,
        received: int,
        available: int,
    ) -> tuple[int, int, int, int]:
        self.require(available)
        contract = self.contracts[kind]
        mapped = {}
        for item in contract.mappings:
            if item.mapping_kind == "system-receipt":
                mapped[item.canonical_field] = (
                    available
                    if item.canonical_field == "available_time_utc"
                    else received
                )
            elif item.mapping_kind == "source-field":
                value = raw.get(item.source_field)
                if isinstance(value, str) and not value.isdigit():
                    # Naive UTC values are UTC only when the approved contract says so.
                    if (
                        item.timezone == "UTC"
                        and "+" not in value
                        and not value.endswith("Z")
                    ):
                        value = (
                            dt.datetime.fromisoformat(value)
                            .replace(tzinfo=dt.UTC)
                            .isoformat()
                        )
                    mapped[item.canonical_field] = vendor_update_ns(value)
                elif type(value) is int or isinstance(value, str) and value.isdigit():
                    factor = {
                        "second": 1000000000,
                        "millisecond": 1000000,
                        "microsecond": 1000,
                        "nanosecond": 1,
                    }.get(item.precision)
                    if factor is None or item.timezone != "UTC":
                        raise FeedError("stream-source-clock-unsupported")
                    mapped[item.canonical_field] = int(value) * factor
                else:
                    raise FeedError("stream-source-clock-missing")
            else:
                raise FeedError("stream-clock-mapping-unsupported")
        result = tuple(
            mapped[key]
            for key in (
                "event_time_utc",
                "provider_time_utc",
                "received_time_utc",
                "available_time_utc",
            )
        )
        if (
            result[0] != event
            or not 0 < result[0] <= result[3]
            or result[0] > result[1]
            or result[1] > result[2]
            or result[2] > result[3]
        ):
            raise FeedError("stream-canonical-clock-mismatch")
        return result


@dataclass
class GovernedSpxSink:
    """Dedicated-root sink. Any failed operation poisons this runtime instance."""

    root: Path
    authority: Callable[[], SpxAuthority]
    store: BridgeStore
    replay: ReplayEngine
    sentinel_factory: SpxSentinelFactory
    feature_config: FeatureEngineConfig
    clock: Callable[[], int] = server_now_ns
    commit_guard: CanonicalCommitGuard | None = None
    admission: SpxCanonicalAdmission | None = None
    _bars: list[StorageRecord] = field(default_factory=list, repr=False)
    _last_spot: StorageRecord | None = field(default=None, repr=False)
    _spot_records: list[StorageRecord] = field(default_factory=list, repr=False)
    _bar_seq: int = 0
    _spot_seq: int = 0
    _poisoned: bool = False
    _initialized: bool = False
    _sentinel_generation: int | None = None

    def preflight(self, now: int) -> SpxAuthority:
        if self._poisoned:
            raise FeedError("stream-runtime-restart-required")
        policy = self.authority()
        policy.require(now)
        if self.store._entitlements != policy.entitlements:
            self.store.set_entitlements(policy.entitlements)
        if self.store._purpose_policy != policy.purposes:
            self.store.set_purpose_policy(policy.purposes)
        return policy

    def _record(
        self,
        policy: SpxAuthority,
        kind: str,
        body,
        raw: Mapping[str, object],
        event: int,
        received: int,
        seq: int,
        record_id: str,
    ) -> StorageRecord:
        available = max(received, self.clock())
        times = policy.clocks(kind, raw, event, received, available)
        row = policy.entitlement()
        correlation = f"moomoo-spx:{record_id}"
        if isinstance(body, Bar):
            body = body.model_copy(update={"available_time_utc": times[3]})
        payload = canonical_payload_bytes(body.model_dump(mode="json")).decode()
        envelope = MarketEvent(
            schema_version="1.0.0",
            event_id=record_id,
            correlation_id=correlation,
            event_type="bar" if kind == "bar" else "quote",
            source=policy.source,
            source_symbol="US..SPX",
            canonical_symbol="SPX",
            event_time_utc=times[0],
            provider_time_utc=times[1],
            received_time_utc=times[2],
            available_time_utc=times[3],
            sequence_number=seq,
            quality_state="unknown",
            entitlement_policy=row.entitlement_policy,
        )
        record = StorageRecord(
            schema_version="1.0.0",
            record_id=record_id,
            source=policy.source,
            source_symbol="US..SPX",
            canonical_symbol="SPX",
            record_type=kind,
            storage_layer="silver",
            data_classification="normalized",
            entitlement_policy=row.entitlement_policy,
            event_time_utc=times[0],
            provider_time_utc=times[1],
            received_time_utc=times[2],
            available_time_utc=times[3],
            sequence_number=seq,
            revision=0,
            correlation_id=correlation,
            payload_json=envelope.model_dump_json(),
            value_body_json=payload,
            value_body_sha256=value_body_digest(payload),
        )
        self.sentinel_factory.observe_record(record, raw)
        return record

    def _bar_record(self, policy: SpxAuthority, bar: ParsedKlineBar) -> StorageRecord:
        if (
            bar.origin != "moomoo"
            or bar.is_forming
            or bar.end_time_utc > self.clock()
            or bar.source_fields is None
        ):
            raise FeedError("stream-bar-not-completed-provider-evidence")
        day = (
            dt.datetime.fromtimestamp(bar.end_time_utc / 1e9, dt.UTC)
            .astimezone(NY)
            .date()
        )
        session = policy.session(day, self.clock())
        if session is None or not session.contains(bar):
            raise FeedError("stream-bar-outside-cash-session")
        seq = self._bar_seq + 1
        record_id = f"bar:moomoo-spx-{bar.end_time_utc}"

        def price(value: Decimal):
            return PriceValue(
                schema_version="1.0.0",
                value=value,
                tick_size=Decimal("0.01"),
                multiplier=Decimal("1"),
                currency="USD",
            )

        body = Bar(
            schema_version="1.0.0",
            bar_id=record_id,
            instrument_id=policy.registry.select_instrument(
                "SPX", self.clock()
            ).document.instrument_id,
            start_time_utc=bar.start_time_utc,
            end_time_utc=bar.end_time_utc,
            event_time_utc=bar.event_time_utc,
            received_time_utc=bar.received_time_utc,
            available_time_utc=bar.received_time_utc,
            open=price(bar.open),
            high=price(bar.high),
            low=price(bar.low),
            close=price(bar.close),
            volume=bar.volume,
            source=policy.source,
            sequence_number=seq,
        )
        return self._record(
            policy,
            "bar",
            body,
            bar.source_fields,
            bar.event_time_utc,
            bar.received_time_utc,
            seq,
            record_id,
        )

    def _commit(self, records: tuple[StorageRecord, ...], expected: SpxAuthority):
        policy = self.preflight(self.clock())
        if policy != expected:
            raise FeedError("stream-policy-changed-before-commit")
        if any(
            MarketEvent.model_validate_json(record.payload_json).quality_state
            != "green"
            for record in records
        ):
            raise FeedError("stream-source-quality-unverified")
        if type(self.commit_guard) is not CanonicalCommitGuard:
            raise FeedError("stream-commit-assessment-required")
        self.commit_guard.require_committable(records, policy, self.clock())
        with ParquetSegmentStorage(self.root) as storage:
            with _exclusive_file(storage.layout.state / "spx-stream-write.lock"):
                if not self._initialized and storage.manifest.segment_manifest():
                    raise FeedError("stream-storage-root-not-empty")
                if any(
                    storage.manifest.record_revisions("silver", r.record_id)
                    for r in records
                ):
                    raise FeedError("stream-record-already-committed")
                storage.write_segment(records, policy.entitlements, self.clock())
                self.commit_guard.confirm_committed(records)
                self._initialized = True

    def _admit(
        self,
        records: tuple[StorageRecord, ...],
        kind: str,
        policy: SpxAuthority,
        cutoff: int,
    ):
        reader = DuckDBHistoryReader(StorageLayout(self.root))
        start = min(r.available_time_utc for r in records)
        before = reader.manifest_fingerprint(
            "silver",
            policy.source,
            available_from_utc=start,
            available_to_utc=cutoff,
            record_type=kind,
        )
        run = self.replay.run_storage(
            reader,
            layer="silver",
            source=policy.source,
            record_type=kind,
            available_from_utc=start,
            available_to_utc=cutoff,
            entitlement=policy.entitlements,
            as_of_utc=cutoff,
            timestamp_contract=policy.contracts[kind],
            sentinel_request_factory=self.sentinel_factory,
            replay_id=f"replay:spx-{kind}-{cutoff}",
            event_time_gap_limit_ns=86400000000000,
        )
        after = reader.manifest_fingerprint(
            "silver",
            policy.source,
            available_from_utc=start,
            available_to_utc=cutoff,
            record_type=kind,
        )
        if before != after or before != run.state.segment_manifest_sha256:
            raise FeedError("stream-manifest-superseded")
        batch = admit((run,), bodies=None, as_of_utc=cutoff, config=self.feature_config)
        values = tuple(
            require_committed_provenance(
                tuple(obs for log in batch.logs for obs in log.observations)
            )
        )
        expected = {(r.record_id, r.revision) for r in records}
        selected = tuple(
            obs for obs in values if (obs.record_id, obs.revision) in expected
        )
        if len(selected) != len(records) or any(
            not obs.analysis_permitted
            or obs.sentinel_status != "GREEN"
            or obs.ingest_gap
            or obs.certainty_multiplier <= 0
            for obs in selected
        ):
            raise FeedError("stream-sentinel-or-replay-refused")
        return selected

    def consume(self, batch: StreamBatch):
        try:
            policy = self.preflight(self.clock())
            if self.replay.registry is not policy.registry:
                raise FeedError("stream-registry-instance-changed")
            if self.admission is not None:
                self._consume_verified(batch, policy)
                return
            new = []
            for bar in batch.completed:
                rec = self._bar_record(policy, bar)
                new.append(rec)
                self._bar_seq += 1
            if new:
                self._commit(tuple(new), policy)
                self._bars.extend(new)
            if batch.tick is None:
                return
            tick: SpxTick = batch.tick
            if (
                tick.raw.get("is_delay") is True
                or tick.raw.get("is_realtime") is False
                or tick.raw.get("stock_status") != "NORMAL"
            ):
                raise FeedError("stream-live-delivery-contradiction")
            if _number(tick.raw.get("last_price")) != tick.price:
                raise FeedError("stream-live-price-binding-mismatch")
            if self._last_spot is not None:
                if tick.event_time_utc < self._last_spot.event_time_utc:
                    raise FeedError("stream-quote-time-regressed")
                if tick.event_time_utc == self._last_spot.event_time_utc:
                    old = IndexLevelObservation.model_validate_json(
                        self._last_spot.value_body_json
                    )
                    if old.level != tick.price:
                        raise FeedError("stream-same-clock-quote-conflict")
                    return
            self._spot_seq += 1
            record_id = f"event:moomoo-spx-{tick.event_time_utc}"
            body = IndexLevelObservation(
                record_id=record_id,
                revision=0,
                canonical_symbol="SPX",
                level=tick.price,
            )
            spot = self._record(
                policy,
                "index-level",
                body,
                tick.raw,
                tick.event_time_utc,
                tick.received_time_utc,
                self._spot_seq,
                record_id,
            )
            self._commit((spot,), policy)
            cutoff = max(self.clock(), spot.available_time_utc)
            policy = self.preflight(self.clock())
            if not self._bars:
                raise FeedError("stream-history-not-ready")
            bars = self._admit(tuple(self._bars), "bar", policy, cutoff)
            if len(self._spot_records) >= 10000:
                raise FeedError("stream-quote-retention-bound")
            self._spot_records.append(spot)
            quote = self._admit(
                tuple(self._spot_records), "index-level", policy, cutoff
            )[-1]
            reader = DuckDBHistoryReader(StorageLayout(self.root))
            # The store verifies admission and never revives an operator RED.
            if self.preflight(self.clock()) != policy:
                raise FeedError("stream-policy-changed-before-publication")
            self.store.publish_verified_spx_stream(
                spot=quote,
                spot_record=spot,
                committed_bars=bars,
                bar_records=tuple(self._bars),
                reader=reader,
                evidence_cutoff_utc=cutoff,
            )
            self._last_spot = spot
        except BaseException:
            self._poisoned = True
            if self.commit_guard is not None:
                self.commit_guard.fail()
            if self.admission is not None:
                self.admission.fail()
            self.store.set_sentinel("RED")
            raise

    def _consume_verified(self, batch, policy):
        admission = self.admission
        if (
            admission.guard is not self.commit_guard
            or admission.factory is not self.sentinel_factory
            or admission.code_version != self.replay.code_version
        ):
            raise FeedError("stream-canonical-runtime-binding-mismatch")
        admission.require(policy, self.clock())
        current_generation = self.store.sentinel_generation
        if self._sentinel_generation is None:
            self._sentinel_generation = current_generation
        elif self._sentinel_generation != current_generation:
            raise FeedError("stream-sentinel-generation-changed")
        if (
            self.store._snapshot.sentinel != "GREEN"
            and not self.store._spx_initial_admission_open
        ):
            raise FeedError("stream-operator-or-sentinel-refused")
        batch = admission.quality.prepare(batch, policy, self.clock())
        if batch is None:
            return
        pending = []
        raw = {}
        for bar in batch.completed:
            record = self._bar_record(policy, bar)
            self._bar_seq += 1
            pending.append(record)
            raw[record.record_id] = bar.source_fields
        spot = None
        if batch.tick is not None:
            tick = admission.quality._tick(batch.tick, self.clock())
            changed = True
            if self._last_spot is not None:
                if tick.event_time_utc < self._last_spot.event_time_utc:
                    raise FeedError("stream-quote-time-regressed")
                if tick.event_time_utc == self._last_spot.event_time_utc:
                    old = IndexLevelObservation.model_validate_json(
                        self._last_spot.value_body_json
                    )
                    book = self.sentinel_factory._quotes[self._last_spot.record_id]
                    if old.level != tick.price or any(
                        _number(book[k]) != _number(tick.raw.get(k))
                        for k in ("bid_price", "ask_price", "bid_size", "ask_size")
                    ):
                        raise FeedError("stream-same-clock-quote-conflict")
                    changed = False
            if changed:
                if len(self._spot_records) >= 10000:
                    raise FeedError("stream-quote-retention-bound")
                self._spot_seq += 1
                record_id = f"event:moomoo-spx-{tick.event_time_utc}"
                body = IndexLevelObservation(
                    record_id=record_id,
                    revision=0,
                    canonical_symbol="SPX",
                    level=tick.price,
                )
                spot = self._record(
                    policy,
                    "index-level",
                    body,
                    tick.raw,
                    tick.event_time_utc,
                    tick.received_time_utc,
                    self._spot_seq,
                    record_id,
                )
                pending.append(spot)
                raw[spot.record_id] = tick.raw
        if not pending:
            return
        guard = self.commit_guard
        if guard._evidence is None:
            if spot is None:
                raise FeedError("stream-startup-current-quote-required")
            evidence = capture_startup_evidence(
                self.root / "source-boundary",
                tuple(pending),
                raw,
                policy,
                admission.quality,
                self.clock,
            )
        else:
            evidence = guard._evidence
        if self.preflight(self.clock()) != policy:
            raise FeedError("stream-policy-changed-before-assessment")
        candidates = tuple(
            later_availability(r, max(self.clock(), evidence.verified_at))
            for r in pending
        )
        assessed = guard.assess_verified(
            evidence, admission.quality, candidates, raw, policy, self.clock()
        )
        admission.prepare_requests(assessed, raw, policy)
        bars_to_commit = tuple(r for r in assessed if r.record_type == "bar")
        if bars_to_commit:
            self._commit(bars_to_commit, policy)
            self._bars.extend(bars_to_commit)
        if spot is None:
            return
        spot = next(r for r in assessed if r.record_type == "index-level")
        self._commit((spot,), policy)
        cutoff = self.clock()
        policy = self.preflight(cutoff)
        admission.require(policy, cutoff)
        bars = self._admit(tuple(self._bars), "bar", policy, cutoff)
        self._spot_records.append(spot)
        quote = self._admit(tuple(self._spot_records), "index-level", policy, cutoff)[
            -1
        ]
        if self.preflight(self.clock()) != policy:
            raise FeedError("stream-policy-changed-before-publication")
        admission.require(policy, self.clock())
        self.store.publish_verified_spx_stream(
            spot=quote,
            spot_record=spot,
            committed_bars=bars,
            bar_records=tuple(self._bars),
            reader=DuckDBHistoryReader(StorageLayout(self.root)),
            evidence_cutoff_utc=cutoff,
            expected_sentinel_generation=self._sentinel_generation,
        )
        self._last_spot = spot
