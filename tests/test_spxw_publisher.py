"""End-to-end offline SPXW 0DTE publisher tests over committed Silver storage."""

from __future__ import annotations

import asyncio
import datetime as dt
import hashlib
import math
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from typing import Literal

import httpx
import pytest
from p2_features_fixtures import (
    make_index_level_body,
    make_option_quote_body,
    make_rate_body,
    make_storage_record,
)

from ceres_bridge import (
    BridgeStore,
    PlanEvidence,
    PlanStreamSpec,
    SpxwPlanStreams,
    build_spxw_plan_evidence,
    create_app,
    publish_spxw_plan_evidence,
)
from ceres_bridge.models import SpxwPlanResponse
from ceres_bridge.plan_evidence import RATE_CONVENTION, PlanEvidenceRefusal
from ceres_contracts import (
    DuckDBHistoryReader,
    EntitlementRegistry,
    ParquetSegmentStorage,
    ProviderEntitlement,
    ProviderTimestampContract,
    StorageEntitlementError,
    StorageLayout,
    StorageReadError,
    StorageRecord,
)
from ceres_contracts.contracts import Bar, PriceValue
from ceres_contracts.provider_governance import (
    PurposeGrant,
    PurposePolicyExtension,
    load_yaml_model,
)
from ceres_contracts.storage_contracts import value_body_digest
from ceres_quant import exact_from_float, price_european, years_between_utc_ns
from ceres_ranking import resolve_spxw_zero_dte
from ceres_registry import load_registry
from ceres_replay import ReplayCheckpointAuthenticator, ReplayEngine
from ceres_replay.engine import ReplayEvaluationContext
from ceres_sentinel.integrations import session_signal
from ceres_sentinel.models import (
    DependencyRequirement,
    FeedDependencySignal,
    FeedObservation,
    RecoveryEvidence,
    SentinelConfiguration,
    SentinelEvaluationRequest,
    SentinelThresholds,
)
from ceres_sentinel.service import compute_recovery_fingerprint

ROOT = Path(__file__).resolve().parents[1]
_SECOND = 1_000_000_000
_BAR_NS = 300 * _SECOND
_RATE = Decimal("0.05")
_SPOT = Decimal("5000")
_LIVE_SOURCE = "synthetic-live"
_RATE_SOURCE = "synthetic-rates"
_LIVE_POLICY = "entitlement:synthetic-live"
_RATE_POLICY = "entitlement:synthetic-rates"
_CODE_VERSION = "a" * 40
_AUTH = ReplayCheckpointAuthenticator(
    hashlib.sha256(b"ceres-spxw-publisher-test-key").digest()
)


def _ns(text: str) -> int:
    instant = dt.datetime.fromisoformat(text)
    delta = instant.astimezone(dt.UTC) - dt.datetime(1970, 1, 1, tzinfo=dt.UTC)
    seconds = delta.days * 86400 + delta.seconds
    return seconds * _SECOND + delta.microseconds * 1000


NOW = _ns("2026-12-15T16:00:01+00:00")
OPENED = _ns("2026-12-15T14:30:00+00:00")


class _ServerClock:
    instant = NOW


@pytest.fixture(autouse=True)
def _freeze_server_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    _ServerClock.instant = NOW

    def _fixed_now_ns() -> int:
        return _ServerClock.instant

    monkeypatch.setattr("ceres_registry.timeutil.server_now_ns", _fixed_now_ns)
    monkeypatch.setattr("ceres_bridge.store.server_now_ns", _fixed_now_ns)
    monkeypatch.setattr("ceres_bridge.publisher.server_now_ns", _fixed_now_ns)


def _get_plan(app: object) -> SpxwPlanResponse:
    async def run() -> httpx.Response:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://localhost"
        ) as client:
            return await client.get("/v1/spxw/plan")

    response = asyncio.run(run())
    assert response.status_code == 200
    return SpxwPlanResponse.model_validate(response.json())


def _entitlements(
    *,
    live_delivery_mode: str = "live",
    live_delay_seconds: int = 0,
    live_display_right: str = "allowed",
    live_expires_at_utc: int = NOW + 7 * 86400 * _SECOND,
    rate_expires_at_utc: int = NOW + 7 * 86400 * _SECOND,
) -> EntitlementRegistry:
    live = ProviderEntitlement.model_validate(
        {
            "schema_version": "1.0.0",
            "source": _LIVE_SOURCE,
            "entitlement_policy": _LIVE_POLICY,
            "data_classification": "normalized",
            "delivery_mode": live_delivery_mode,
            "delay_seconds": live_delay_seconds,
            "storage_right": "allowed",
            "display_right": live_display_right,
            "retention_right": "allowed",
            "retention_days": 30,
            "redistribution_right": "denied",
            "provider_payload_right": "denied",
            "rate_limits": ("synthetic-only",),
            "live_history_schema_consistent": "yes",
            "verification_status": "verified",
            "evidence_refs": ("synthetic:spxw-live",),
            "reviewed_at_utc": OPENED - 86400 * _SECOND,
            "expires_at_utc": live_expires_at_utc,
        }
    )
    rate = ProviderEntitlement.model_validate(
        {
            "schema_version": "1.0.0",
            "source": _RATE_SOURCE,
            "entitlement_policy": _RATE_POLICY,
            "data_classification": "normalized",
            "delivery_mode": "historical",
            "delay_seconds": 0,
            "storage_right": "allowed",
            "display_right": "allowed",
            "retention_right": "allowed",
            "retention_days": 30,
            "redistribution_right": "denied",
            "provider_payload_right": "denied",
            "rate_limits": ("synthetic-only",),
            "live_history_schema_consistent": "yes",
            "verification_status": "verified",
            "evidence_refs": ("synthetic:spxw-rate",),
            "reviewed_at_utc": OPENED - 7 * 86400 * _SECOND,
            "expires_at_utc": rate_expires_at_utc,
        }
    )
    return EntitlementRegistry(schema_version="1.0.0", records=(live, rate))


def _purpose_policy(
    entitlements: EntitlementRegistry,
    *,
    allow_compute: bool = True,
    revoked_policies: tuple[str, ...] = (),
) -> PurposePolicyExtension:
    grants: list[PurposeGrant] = []
    for row in entitlements.records:
        grants.append(
            PurposeGrant(
                schema_version="2.1.0",
                source=row.source,
                entitlement_policy=row.entitlement_policy,
                purpose="derived_use",
                artifact_classes=("derived",),
                decision="allowed",
                verification_status="verified",
                evidence_refs=row.evidence_refs,
                reviewed_at_utc=row.reviewed_at_utc,
                expires_at_utc=row.expires_at_utc,
            )
        )
        if allow_compute:
            grants.append(
                PurposeGrant(
                    schema_version="2.1.0",
                    source=row.source,
                    entitlement_policy=row.entitlement_policy,
                    purpose="local_compute",
                    artifact_classes=("normalized",),
                    decision="allowed",
                    verification_status="verified",
                    evidence_refs=row.evidence_refs,
                    reviewed_at_utc=row.reviewed_at_utc,
                    expires_at_utc=row.expires_at_utc,
                )
            )
    return PurposePolicyExtension(
        schema_version="2.1.0",
        grants=tuple(grants),
        revoked_entitlement_policies=revoked_policies,
    )


def _timestamp_contract(
    source: str,
    record_type: str,
    *,
    strict: bool = True,
) -> ProviderTimestampContract:
    return ProviderTimestampContract.model_validate(
        {
            "schema_version": "1.0.0",
            "contract_id": f"timestamp:{source}-{record_type}",
            "source": source,
            "record_type": record_type,
            "mappings": (
                {
                    "schema_version": "1.0.0",
                    "canonical_field": "event_time_utc",
                    "mapping_kind": "source-field",
                    "source_field": "ts_event",
                    "meaning": "Synthetic event timestamp.",
                    "precision": "nanosecond",
                    "timezone": "UTC",
                },
                {
                    "schema_version": "1.0.0",
                    "canonical_field": "provider_time_utc",
                    "mapping_kind": "source-field",
                    "source_field": "ts_publish",
                    "meaning": "Synthetic provider timestamp.",
                    "precision": "nanosecond",
                    "timezone": "UTC",
                },
                {
                    "schema_version": "1.0.0",
                    "canonical_field": "received_time_utc",
                    "mapping_kind": "system-receipt",
                    "source_field": None,
                    "meaning": "Synthetic receipt timestamp.",
                    "precision": "nanosecond",
                    "timezone": "UTC",
                },
                {
                    "schema_version": "1.0.0",
                    "canonical_field": "available_time_utc",
                    "mapping_kind": "source-field",
                    "source_field": "ts_publish",
                    "meaning": "Synthetic availability timestamp.",
                    "precision": "nanosecond",
                    "timezone": "UTC",
                },
            ),
            "strict_replay_eligible": strict,
            "unknown_intraday_availability": "exclude-from-strict-replay",
            "verification_status": "owner-confirmed",
            "evidence_refs": ("synthetic:timestamp-contract",),
            "reviewed_at_utc": OPENED - 7 * 86400 * _SECOND,
            "expires_at_utc": NOW + 7 * 86400 * _SECOND,
        }
    )


def _streams(*, strict_option: bool = True) -> SpxwPlanStreams:
    return SpxwPlanStreams(
        option_quotes=PlanStreamSpec(
            source=_LIVE_SOURCE,
            record_type="option-quote",
            timestamp_contract=_timestamp_contract(
                _LIVE_SOURCE, "option-quote", strict=strict_option
            ),
        ),
        spot=PlanStreamSpec(
            source=_LIVE_SOURCE,
            record_type="index-level",
            timestamp_contract=_timestamp_contract(_LIVE_SOURCE, "index-level"),
        ),
        rate=PlanStreamSpec(
            source=_RATE_SOURCE,
            record_type="rate",
            timestamp_contract=_timestamp_contract(_RATE_SOURCE, "rate"),
        ),
        bars=PlanStreamSpec(
            source=_LIVE_SOURCE,
            record_type="bar",
            timestamp_contract=_timestamp_contract(_LIVE_SOURCE, "bar"),
        ),
    )


def _sentinel_thresholds() -> SentinelThresholds:
    return SentinelThresholds(
        schema_version="1.0.0",
        heartbeat_timeout_ns=300 * _SECOND,
        quote_staleness_ns=300 * _SECOND,
        clock_drift_limit_ns=60 * _SECOND,
        feed_delay_limit_ns=60 * _SECOND,
        event_time_gap_limit_ns=86400 * _SECOND,
        sequence_gap_limit=100,
        cross_source_disagreement_limit="0.10",
        queue_depth_limit=100,
        minimum_disk_free_bytes=0,
    )


def _recovery_evidence(
    dependency_id: str,
    evaluation_time_utc: int,
    observed_watermark: int,
    fingerprint: str,
) -> RecoveryEvidence:
    return RecoveryEvidence(
        schema_version="1.0.0",
        dependency_id=dependency_id,
        reconnect_time_utc=evaluation_time_utc - 1,
        reconnect_evidence_refs=("fixture:reconnect",),
        baseline_kind="verified-backfill",
        baseline_verified=True,
        baseline_evidence_refs=("fixture:backfill",),
        reconciliation_complete=True,
        reconciliation_evidence_refs=("fixture:reconciliation",),
        reconciliation_fingerprint=compute_recovery_fingerprint(
            dependency_id,
            "reconciliation",
            observed_watermark,
            fingerprint,
        ),
        observed_watermark=observed_watermark,
        expected_watermark=observed_watermark,
        watermark_evidence_refs=("fixture:watermark",),
        watermark_fingerprint=compute_recovery_fingerprint(
            dependency_id,
            "watermark",
            observed_watermark,
            fingerprint,
        ),
    )


def _sentinel_factory(context: ReplayEvaluationContext) -> SentinelEvaluationRequest:
    event = context.event
    available = event.available_time_utc
    is_correction = "correction" in context.classifications
    observations: list[FeedObservation] = []
    supersedes_id: str | None = None
    if is_correction:
        for prior_disp in reversed(context.state.dispositions):
            if (
                prior_disp.storage_record.record_id == event.event_id
                and prior_disp.event is not None
                and "accepted" in prior_disp.classifications
            ):
                prior_ev = prior_disp.event
                prior_rec = prior_disp.storage_record
                supersedes_id = f"{prior_ev.event_id}-r{prior_rec.revision}"
                observations.append(
                    FeedObservation(
                        schema_version="1.0.0",
                        event_id=supersedes_id,
                        correlation_id=prior_ev.correlation_id,
                        source_symbol=prior_ev.source_symbol,
                        mapped_canonical_symbol=prior_ev.canonical_symbol,
                        event_time_utc=prior_ev.event_time_utc,
                        provider_time_utc=prior_ev.provider_time_utc,
                        received_time_utc=prior_ev.received_time_utc,
                        available_time_utc=prior_ev.available_time_utc,
                        sequence_number=prior_ev.sequence_number,
                        source_watermark=prior_ev.sequence_number,
                        revision=prior_rec.revision,
                        correction=False,
                        supersedes_event_id=None,
                        bid="10.00",
                        ask="10.10",
                        bid_size="2",
                        ask_size="3",
                        evidence_refs=("fixture:quote-prior",),
                    )
                )
                break
    obs = FeedObservation(
        schema_version="1.0.0",
        event_id=(
            f"{event.event_id}-r{context.storage_record.revision}"
            if is_correction
            else event.event_id
        ),
        correlation_id=event.correlation_id,
        source_symbol=event.source_symbol,
        mapped_canonical_symbol=event.canonical_symbol,
        event_time_utc=event.event_time_utc,
        provider_time_utc=event.provider_time_utc,
        received_time_utc=event.received_time_utc,
        available_time_utc=available,
        sequence_number=event.sequence_number,
        source_watermark=event.sequence_number,
        revision=context.storage_record.revision,
        correction=is_correction,
        supersedes_event_id=supersedes_id,
        bid="10.00",
        ask="10.10",
        bid_size="2",
        ask_size="3",
        evidence_refs=("fixture:quote",),
    )
    observations.append(obs)
    feed_dep_id = f"dependency:feed-{event.canonical_symbol}"
    session_dep_id = f"dependency:session-{event.canonical_symbol}"
    feed = FeedDependencySignal(
        schema_version="1.0.0",
        dependency_id=feed_dep_id,
        source=event.source,
        canonical_symbol=event.canonical_symbol,
        source_time_utc=available - 1,
        evaluation_time_utc=available,
        connection_state="connected",
        last_heartbeat_time_utc=available - 1,
        source_watermark=event.sequence_number,
        observations=tuple(observations),
        reference_quotes=(),
        symbol_map_failure=None,
        evidence_refs=("fixture:feed",),
    )
    required = [
        DependencyRequirement(
            schema_version="1.0.0",
            dependency_id=feed_dep_id,
            kind="provider-feed",
            source=event.source,
            canonical_symbol=event.canonical_symbol,
            expected_source_symbols=(event.source_symbol,),
            expected_watermark_source="provider",
            expected_watermark=event.sequence_number,
            evidence_refs=("fixture:feed-req",),
        )
    ]
    previous_ids = {
        health.dependency_id for health in context.previous_dependency_health
    }
    recovery = []
    if feed.dependency_id not in previous_ids:
        recovery.append(
            _recovery_evidence(
                feed.dependency_id,
                available,
                event.sequence_number,
                hashlib.sha256(feed.model_dump_json().encode("utf-8")).hexdigest(),
            )
        )
    sessions = ()
    if context.storage_record.record_type != "rate":
        session = session_signal(
            dependency_id=session_dep_id,
            source="registry",
            canonical_symbol=event.canonical_symbol,
            registry=context.registry,
            evaluation_time_utc=available,
        )
        assert session.source_watermark is not None
        required.append(
            DependencyRequirement(
                schema_version="1.0.0",
                dependency_id=session_dep_id,
                kind="session",
                source="registry",
                canonical_symbol=event.canonical_symbol,
                allowed_open_sessions=("rth", "gth", "curb"),
                evidence_refs=("fixture:session-req",),
            )
        )
        sessions = (session,)
        if session.dependency_id not in previous_ids:
            recovery.append(
                _recovery_evidence(
                    session.dependency_id,
                    available,
                    session.source_watermark,
                    hashlib.sha256(
                        session.model_dump_json().encode("utf-8")
                    ).hexdigest(),
                )
            )
    return SentinelEvaluationRequest(
        schema_version="1.0.0",
        evaluation_id=f"evaluation:{context.order_index}",
        correlation_id=event.correlation_id,
        code_version=context.code_version,
        evaluation_time_utc=available,
        configuration=SentinelConfiguration(
            schema_version="1.0.0",
            configuration_id="configuration:spxw-publisher",
            required_dependencies=tuple(required),
            thresholds=_sentinel_thresholds(),
            amber_certainty_multiplier="0.5",
        ),
        feed_signals=(feed,),
        session_signals=sessions,
        previous_health=(),
        recovery_evidence=tuple(recovery),
    )


def _quote_pair(
    as_of: int = NOW,
    *,
    forward: Decimal = _SPOT,
    strike: Decimal = _SPOT,
    volatility: float = 0.2,
) -> tuple[Decimal, Decimal, Decimal, Decimal]:
    found = resolve_spxw_zero_dte(load_registry(), as_of)
    assert isinstance(found, tuple)
    _day, expiry = found
    tte = years_between_utc_ns(as_of, expiry)
    discount = math.exp(-float(_RATE) * tte)
    call_p = price_european(
        "call",
        forward=float(forward),
        strike=float(strike),
        discount_factor=discount,
        tte_years=tte,
        volatility=volatility,
    )
    put_p = price_european(
        "put",
        forward=float(forward),
        strike=float(strike),
        discount_factor=discount,
        tte_years=tte,
        volatility=volatility,
    )
    assert call_p.price is not None and put_p.price is not None
    c_mid = exact_from_float(call_p.price)
    p_mid = exact_from_float(put_p.price)
    return (
        c_mid - Decimal("0.05"),
        c_mid + Decimal("0.05"),
        p_mid - Decimal("0.05"),
        p_mid + Decimal("0.05"),
    )


def _price(value: int) -> PriceValue:
    return PriceValue(
        schema_version="1.0.0",
        value=Decimal(value),
        tick_size=Decimal("1"),
        multiplier=Decimal("1"),
        currency="USD",
    )


def _committed_record(
    body: object,
    *,
    source: str,
    record_type: str,
    canonical_symbol: str,
    entitlement_policy: str,
    record_id: str,
    event_time_utc: int,
    available_time_utc: int,
    sequence_number: int,
    revision: int = 0,
    correlation_id: str | None = None,
) -> StorageRecord:
    base = make_storage_record(
        source=source,
        record_type=record_type,
        canonical_symbol=canonical_symbol,
        entitlement_policy=entitlement_policy,
        record_id=record_id,
        revision=revision,
        event_time_utc=event_time_utc,
        available_time_utc=available_time_utc,
        sequence_number=sequence_number,
        correlation_id=correlation_id or f"corr:{record_id}-r{revision}",
    )
    raw = body.model_dump_json()  # type: ignore[attr-defined]
    return base.model_copy(
        update={
            "value_body_json": raw,
            "value_body_sha256": value_body_digest(raw),
        }
    )


def _option_pair_records(
    *,
    strike: Decimal = _SPOT,
    event_time: int = NOW - 10,
    available_time: int = NOW - 8,
    seq_start: int = 1,
    call_id: str = "event:call",
    put_id: str = "event:put",
    revision: int = 0,
    expiration_date: str = "2026-12-15",
    volatility: float = 0.2,
    as_of: int = NOW,
) -> tuple[StorageRecord, StorageRecord]:
    c_bid, c_ask, p_bid, p_ask = _quote_pair(
        as_of=as_of, strike=strike, volatility=volatility
    )
    call_body = make_option_quote_body(
        record_id=call_id,
        revision=revision,
        option_right="call",
        strike=str(strike),
        expiration_date=expiration_date,
        bid=str(c_bid),
        ask=str(c_ask),
    )
    put_body = make_option_quote_body(
        record_id=put_id,
        revision=revision,
        option_right="put",
        strike=str(strike),
        expiration_date=expiration_date,
        bid=str(p_bid),
        ask=str(p_ask),
    )
    return (
        _committed_record(
            call_body,
            source=_LIVE_SOURCE,
            record_type="option-quote",
            canonical_symbol="SPXW",
            entitlement_policy=_LIVE_POLICY,
            record_id=call_id,
            revision=revision,
            event_time_utc=event_time,
            available_time_utc=available_time,
            sequence_number=seq_start,
        ),
        _committed_record(
            put_body,
            source=_LIVE_SOURCE,
            record_type="option-quote",
            canonical_symbol="SPXW",
            entitlement_policy=_LIVE_POLICY,
            record_id=put_id,
            revision=revision,
            event_time_utc=event_time,
            available_time_utc=available_time + 1,
            sequence_number=seq_start + 1,
        ),
    )


def _bar_records(
    *,
    opened: int = OPENED,
    count: int = 18,
    seq_start: int = 1,
) -> tuple[StorageRecord, ...]:
    records: list[StorageRecord] = []
    for index in range(count):
        start = opened + index * _BAR_NS
        end = start + _BAR_NS
        seq = seq_start + index
        bar = Bar(
            schema_version="1.0.0",
            bar_id=f"bar:{index}",
            instrument_id="instrument:spx",
            start_time_utc=start,
            end_time_utc=end,
            event_time_utc=end,
            received_time_utc=end + 2,
            available_time_utc=end + 2,
            open=_price(5000),
            high=_price(5010),
            low=_price(4990),
            close=_price(5000),
            volume=Decimal("10"),
            source=_LIVE_SOURCE,
            sequence_number=seq,
        )
        records.append(
            _committed_record(
                bar,
                source=_LIVE_SOURCE,
                record_type="bar",
                canonical_symbol="SPX",
                entitlement_policy=_LIVE_POLICY,
                record_id=bar.bar_id,
                event_time_utc=end,
                available_time_utc=end + 2,
                sequence_number=seq,
            )
        )
    return tuple(records)


def _seed_storage(
    root: Path,
    entitlements: EntitlementRegistry,
    *,
    as_of: int = NOW,
    opened: int = OPENED,
    day_iso: str = "2026-12-15",
    strike: Decimal = _SPOT,
    spot_level: Decimal = _SPOT,
    option_records: tuple[StorageRecord, ...] | None = None,
    quote_event_time: int | None = None,
    rate_event_time: int | None = None,
    bar_count: int = 18,
) -> dict[str, tuple[StorageRecord, ...]]:
    event_time = as_of - 10 if quote_event_time is None else quote_event_time
    avail_time = event_time + 2
    r_time = as_of - _SECOND if rate_event_time is None else rate_event_time
    opt_recs = (
        option_records
        if option_records is not None
        else _option_pair_records(
            strike=strike,
            event_time=event_time,
            available_time=avail_time,
            expiration_date=day_iso,
            as_of=as_of,
        )
    )
    spot_rec = _committed_record(
        make_index_level_body(record_id="event:spot", level=str(spot_level)),
        source=_LIVE_SOURCE,
        record_type="index-level",
        canonical_symbol="SPX",
        entitlement_policy=_LIVE_POLICY,
        record_id="event:spot",
        event_time_utc=event_time,
        available_time_utc=avail_time,
        sequence_number=1,
    )
    rate_rec = _committed_record(
        make_rate_body(record_id="event:rate", canonical_symbol="USD").model_copy(
            update={"value": _RATE, "convention": RATE_CONVENTION}
        ),
        source=_RATE_SOURCE,
        record_type="rate",
        canonical_symbol="USD",
        entitlement_policy=_RATE_POLICY,
        record_id="event:rate",
        event_time_utc=r_time,
        available_time_utc=r_time + 2,
        sequence_number=1,
    )
    bars = _bar_records(opened=opened, count=bar_count)
    with ParquetSegmentStorage(root) as storage:
        storage.write_segment(opt_recs, entitlements, as_of)
        storage.write_segment((spot_rec,), entitlements, as_of)
        storage.write_segment((rate_rec,), entitlements, as_of)
        storage.write_segment(bars, entitlements, as_of)
    return {
        "option_quotes": opt_recs,
        "spot": (spot_rec,),
        "rate": (rate_rec,),
        "bars": bars,
    }


def _make_store(
    entitlements: EntitlementRegistry,
    policy: PurposePolicyExtension | None = None,
) -> BridgeStore:
    store = BridgeStore(
        entitlements=entitlements,
        purpose_policy=_purpose_policy(entitlements) if policy is None else policy,
    )
    store.set_sentinel("GREEN")
    store.set_registry(load_registry())
    return store


def _make_engine() -> ReplayEngine:
    return ReplayEngine(
        code_version=_CODE_VERSION,
        registry=load_registry(),
        checkpoint_authenticator=_AUTH,
    )


def _publish(
    store: BridgeStore,
    root: Path,
    engine: ReplayEngine,
    *,
    entitlements: EntitlementRegistry | None = None,
    purpose_policy: PurposePolicyExtension | None = None,
    streams: SpxwPlanStreams | None = None,
    as_of_utc: int = NOW,
    right: Literal["call", "put"] = "call",
    strike: Decimal | None = None,
) -> PlanEvidence:
    reader = DuckDBHistoryReader(StorageLayout(root))
    return publish_spxw_plan_evidence(
        store,
        reader=reader,
        replay_engine=engine,
        streams=streams or _streams(),
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=as_of_utc,
        right=right,
        entitlements=entitlements,
        purpose_policy=purpose_policy,
        strike=strike,
    )


def test_http_plan_success_and_revision_correction(tmp_path: Path) -> None:
    root = tmp_path / "storage"
    ents = _entitlements()
    seeded = _seed_storage(root, ents)
    store = _make_store(ents)
    engine = _make_engine()
    app = create_app(environment={}, store=store)

    evidence = _publish(store, root, engine)
    expected_records = (
        seeded["option_quotes"][0],
        seeded["option_quotes"][1],
        seeded["spot"][0],
        seeded["rate"][0],
        *seeded["bars"],
    )
    assert evidence.records == expected_records
    assert all(
        obs.body_provenance == "committed-storage" for obs in evidence.observations()
    )

    body = _get_plan(app)
    assert body.status == "ok"
    assert body.plan is not None
    assert body.plan.size_state == "not-sized"
    assert body.plan.contract.root == "SPXW"
    assert body.plan.dte == 0
    assert body.plan.quant_values.source == "ceres-quant"
    assert body.correlation_id == evidence.call.correlation_id

    # Commit a newer GREEN call quote (revision=0, contiguous sequence_number=3).
    c_bid, c_ask, _, _ = _quote_pair()
    call_2_body = make_option_quote_body(
        record_id="event:call-2",
        revision=0,
        option_right="call",
        strike=str(_SPOT),
        expiration_date="2026-12-15",
        bid=str(c_bid + Decimal("0.02")),
        ask=str(c_ask + Decimal("0.02")),
    )
    call_2 = _committed_record(
        call_2_body,
        source=_LIVE_SOURCE,
        record_type="option-quote",
        canonical_symbol="SPXW",
        entitlement_policy=_LIVE_POLICY,
        record_id="event:call-2",
        revision=0,
        event_time_utc=NOW - 9,
        available_time_utc=NOW - 5,
        sequence_number=3,
    )
    with ParquetSegmentStorage(root) as storage:
        storage.write_segment((call_2,), ents, NOW)

    updated_ev = _publish(store, root, engine)
    assert updated_ev.call.record_id == "event:call-2"
    assert updated_ev.records[0] == call_2
    updated_body = _get_plan(app)
    assert updated_body.status == "ok"
    assert updated_body.correlation_id == call_2.correlation_id

    # A revision=1 correction on event:call-2 triggers Sentinel AMBER
    # (correction-applied) and must refuse without falling back to rev=0.
    call_2_corr_body = make_option_quote_body(
        record_id="event:call-2",
        revision=1,
        option_right="call",
        strike=str(_SPOT),
        expiration_date="2026-12-15",
        bid=str(c_bid + Decimal("0.04")),
        ask=str(c_ask + Decimal("0.04")),
    )
    call_2_corr = _committed_record(
        call_2_corr_body,
        source=_LIVE_SOURCE,
        record_type="option-quote",
        canonical_symbol="SPXW",
        entitlement_policy=_LIVE_POLICY,
        record_id="event:call-2",
        revision=1,
        event_time_utc=NOW - 9,
        available_time_utc=NOW - 4,
        sequence_number=4,
    )
    with ParquetSegmentStorage(root) as storage:
        storage.write_segment((call_2_corr,), ents, NOW)

    with pytest.raises(PlanEvidenceRefusal, match="evidence-not-admissible"):
        _publish(store, root, engine)
    corr_refused = _get_plan(app)
    assert corr_refused.status == "refused"
    assert corr_refused.reason == "evidence-not-admissible"
    assert corr_refused.plan is None


def test_cross_stream_change_between_reads_suppresses_previous_plan(
    tmp_path: Path,
) -> None:
    root = tmp_path / "storage"
    ents = _entitlements()
    _seed_storage(root, ents)
    store = _make_store(ents)
    engine = _make_engine()
    app = create_app(environment={}, store=store)

    _publish(store, root, engine)
    assert _get_plan(app).status == "ok"

    original_run_storage = engine.run_storage
    injected = {"done": False}

    def drift_after_first_stream(*args, **kwargs):
        result = original_run_storage(*args, **kwargs)
        if kwargs.get("record_type") == "option-quote" and not injected["done"]:
            injected["done"] = True
            spot_2 = _committed_record(
                make_index_level_body(
                    record_id="event:spot-2",
                    revision=0,
                    level=str(_SPOT + Decimal("1")),
                ),
                source=_LIVE_SOURCE,
                record_type="index-level",
                canonical_symbol="SPX",
                entitlement_policy=_LIVE_POLICY,
                record_id="event:spot-2",
                revision=0,
                event_time_utc=NOW - 9,
                available_time_utc=NOW - 3,
                sequence_number=2,
            )
            with ParquetSegmentStorage(root) as storage:
                storage.write_segment((spot_2,), ents, NOW)
        return result

    engine.run_storage = drift_after_first_stream  # type: ignore[method-assign]
    with pytest.raises(PlanEvidenceRefusal, match="evidence-superseded"):
        _publish(store, root, engine)

    # An ordinary new rev=0 tick arriving mid-read aborts the torn refresh
    # while leaving the uncorrupted, uncorrected prior plan visible.
    still_ok = _get_plan(app)
    assert still_ok.status == "ok"

    engine.run_storage = original_run_storage  # type: ignore[method-assign]
    updated = _publish(store, root, engine)
    assert updated.spot.record_id == "event:spot-2"
    assert _get_plan(app).status == "ok"

    # A mid-read correction (revision=1) on the currently served spot record
    # invalidates the served plan and withholds it on HTTP GET.
    corr_injected = {"done": False}

    def drift_with_correction(*args, **kwargs):
        result = original_run_storage(*args, **kwargs)
        if kwargs.get("record_type") == "option-quote" and not corr_injected["done"]:
            corr_injected["done"] = True
            spot_corr = _committed_record(
                make_index_level_body(
                    record_id="event:spot-2",
                    revision=1,
                    level=str(_SPOT + Decimal("3")),
                ),
                source=_LIVE_SOURCE,
                record_type="index-level",
                canonical_symbol="SPX",
                entitlement_policy=_LIVE_POLICY,
                record_id="event:spot-2",
                revision=1,
                event_time_utc=NOW - 9,
                available_time_utc=NOW - 2,
                sequence_number=3,
            )
            with ParquetSegmentStorage(root) as storage:
                storage.write_segment((spot_corr,), ents, NOW)
        return result

    engine.run_storage = drift_with_correction  # type: ignore[method-assign]
    with pytest.raises(PlanEvidenceRefusal, match="evidence-superseded"):
        _publish(store, root, engine)
    refused = _get_plan(app)
    assert refused.status == "refused"
    assert refused.reason == "evidence-superseded"
    assert refused.plan is None
    engine.run_storage = original_run_storage  # type: ignore[method-assign]


def test_refresh_race_a_fails_after_b_publishes_keeps_b_and_rechecks_auth(
    tmp_path: Path,
) -> None:
    root = tmp_path / "storage"
    ents = _entitlements()
    _seed_storage(root, ents)
    store = _make_store(ents)
    engine_a = _make_engine()
    engine_b = _make_engine()
    app = create_app(environment={}, store=store)

    c_bid, c_ask, _, _ = _quote_pair()
    call_b_body = make_option_quote_body(
        record_id="event:call-b",
        revision=0,
        option_right="call",
        strike=str(_SPOT),
        expiration_date="2026-12-15",
        bid=str(c_bid + Decimal("0.01")),
        ask=str(c_ask + Decimal("0.01")),
    )
    call_b = _committed_record(
        call_b_body,
        source=_LIVE_SOURCE,
        record_type="option-quote",
        canonical_symbol="SPXW",
        entitlement_policy=_LIVE_POLICY,
        record_id="event:call-b",
        revision=0,
        event_time_utc=NOW - 9,
        available_time_utc=NOW - 3,
        sequence_number=3,
    )

    orig_run_a = engine_a.run_storage
    published_b: dict[str, PlanEvidence] = {}

    def interleave_b_then_fail_a(*args, **kwargs):
        result = orig_run_a(*args, **kwargs)
        if kwargs.get("record_type") == "option-quote" and "ev" not in published_b:
            with ParquetSegmentStorage(root) as storage:
                storage.write_segment((call_b,), ents, NOW)
            published_b["ev"] = _publish(store, root, engine_b)
        return result

    engine_a.run_storage = interleave_b_then_fail_a  # type: ignore[method-assign]
    with pytest.raises(PlanEvidenceRefusal, match="evidence-superseded"):
        _publish(store, root, engine_a)

    resp = _get_plan(app)
    assert resp.status == "ok"
    assert resp.plan is not None
    assert resp.correlation_id == published_b["ev"].call.correlation_id

    # Read-time permission checks stay active for B.
    _ServerClock.instant = ents.records[0].expires_at_utc
    expired = _get_plan(app)
    assert expired.status == "refused"
    assert expired.reason == "purpose-unauthorized"
    assert expired.plan is None


def test_modified_evidence_suppresses_prior_plan_and_refuses_http(
    tmp_path: Path,
) -> None:
    root = tmp_path / "storage"
    ents = _entitlements()
    _seed_storage(root, ents)
    store = _make_store(ents)
    engine = _make_engine()
    app = create_app(environment={}, store=store)

    evidence = _publish(store, root, engine)
    assert _get_plan(app).status == "ok"

    # Post-admission tamper on a bound observation body is rejected directly
    # without hiding the valid plan or advancing active-session revision tracking.
    tampered_body = evidence.spot.body.model_copy(
        update={"level": _SPOT + Decimal("15")}
    )
    tampered_spot = evidence.spot.model_copy(
        update={"revision": 5, "body": tampered_body}
    )
    reader = DuckDBHistoryReader(StorageLayout(root))
    with pytest.raises(PlanEvidenceRefusal, match="provenance-unverified"):
        store.set_plan_evidence(
            replace(evidence, spot=tampered_spot),
            as_of_utc=NOW,
            reader=reader,
        )
    still_ok = _get_plan(app)
    assert still_ok.status == "ok"
    assert still_ok.correlation_id == evidence.call.correlation_id

    # Re-publishing the original revision=0 snapshot still succeeds because
    # failed revision=5 did not advance _plan_revisions.
    _publish(store, root, engine)
    assert _get_plan(app).status == "ok"

    # Corrupt a committed Parquet segment on disk -> refresh fails & suppresses.
    parquet_files = sorted((root / "silver" / _LIVE_SOURCE).glob("*.parquet"))
    assert parquet_files
    target = parquet_files[0]
    original_bytes = target.read_bytes()
    target.write_bytes(b"corrupted-bytes" + original_bytes[15:])

    with pytest.raises(StorageReadError):
        _publish(store, root, engine)
    refused = _get_plan(app)
    assert refused.status == "refused"
    assert refused.reason == "provenance-unverified"
    assert refused.plan is None


def test_future_evidence_excluded_at_cutoff_and_refused_on_http(
    tmp_path: Path,
) -> None:
    root = tmp_path / "storage"
    ents = _entitlements()
    future_as_of = NOW + 5 * _SECOND
    _seed_storage(
        root,
        ents,
        as_of=future_as_of,
        quote_event_time=NOW + 4 * _SECOND,
        rate_event_time=NOW - _SECOND,
    )
    store = _make_store(ents)
    engine = _make_engine()
    app = create_app(environment={}, store=store)

    # Storage/replay causal cutoff at NOW excludes future quotes -> refuses.
    from ceres_replay import ReplayCheckpointError

    with pytest.raises(ReplayCheckpointError, match="no records available"):
        _publish(store, root, engine, as_of_utc=NOW)
    assert _get_plan(app).status == "refused"

    # Build genuine committed future evidence at future_as_of, then submit while
    # server clock is still NOW -> rejected as evidence-not-yet-available.
    reader = DuckDBHistoryReader(StorageLayout(root))
    future_ev = build_spxw_plan_evidence(
        reader=reader,
        replay_engine=engine,
        streams=_streams(),
        entitlements=ents,
        purpose_policy=_purpose_policy(ents),
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=future_as_of,
        right="call",
    )
    with pytest.raises(PlanEvidenceRefusal, match="evidence-not-yet-available"):
        store.set_plan_evidence(future_ev, reader=reader)
    resp = _get_plan(app)
    assert resp.status == "refused"
    assert resp.plan is None


def test_superseded_evidence_and_rejected_older_submission(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ceres_bridge import store as bridge_store

    root = tmp_path / "storage"
    ents = _entitlements()
    seeded = _seed_storage(root, ents)
    store = _make_store(ents)
    engine = _make_engine()
    app = create_app(environment={}, store=store)

    ev_v1 = _publish(store, root, engine)
    assert _get_plan(app).status == "ok"

    # Commit newer GREEN call_v2 (seq=3) and publish P2.
    c_bid, c_ask, _, _ = _quote_pair()
    call_v2 = _committed_record(
        make_option_quote_body(
            record_id="event:call-2",
            revision=0,
            option_right="call",
            strike=str(_SPOT),
            expiration_date="2026-12-15",
            bid=str(c_bid + Decimal("0.01")),
            ask=str(c_ask + Decimal("0.01")),
        ),
        source=_LIVE_SOURCE,
        record_type="option-quote",
        canonical_symbol="SPXW",
        entitlement_policy=_LIVE_POLICY,
        record_id="event:call-2",
        revision=0,
        event_time_utc=NOW - 9,
        available_time_utc=NOW - 4,
        sequence_number=3,
    )
    with ParquetSegmentStorage(root) as storage:
        storage.write_segment((call_v2,), ents, NOW)

    ev_v2 = _publish(store, root, engine)
    assert _get_plan(app).correlation_id == ev_v2.call.correlation_id

    # Submitting older ev_v1 must NOT overwrite or suppress P2.
    reader = DuckDBHistoryReader(StorageLayout(root))
    with pytest.raises(PlanEvidenceRefusal, match="evidence-superseded"):
        store.set_plan_evidence(ev_v1, reader=reader)
    still_ok = _get_plan(app)
    assert still_ok.status == "ok"
    assert still_ok.correlation_id == ev_v2.call.correlation_id

    # Pairing superseded ev_v1 StorageRecord with admitted ev_v2 observation
    # is rejected without hiding P2.
    with pytest.raises(PlanEvidenceRefusal, match="provenance-unverified"):
        store.set_plan_evidence(
            replace(ev_v2, records=(seeded["option_quotes"][0], *ev_v2.records[1:])),
            as_of_utc=NOW,
            reader=reader,
        )
    assert _get_plan(app).status == "ok"
    assert _get_plan(app).correlation_id == ev_v2.call.correlation_id

    # Restore valid ev_v2 and verify in-flight HTTP supersession.
    _publish(store, root, engine)
    assert _get_plan(app).status == "ok"
    orig_build = bridge_store.build_spxw_intraday_plan
    call_v3 = _committed_record(
        make_option_quote_body(
            record_id="event:call-3",
            revision=0,
            option_right="call",
            strike=str(_SPOT),
            expiration_date="2026-12-15",
            bid=str(c_bid + Decimal("0.02")),
            ask=str(c_ask + Decimal("0.02")),
        ),
        source=_LIVE_SOURCE,
        record_type="option-quote",
        canonical_symbol="SPXW",
        entitlement_policy=_LIVE_POLICY,
        record_id="event:call-3",
        revision=0,
        event_time_utc=NOW - 9,
        available_time_utc=NOW - 2,
        sequence_number=4,
    )
    with ParquetSegmentStorage(root) as storage:
        storage.write_segment((call_v3,), ents, NOW)

    swapped = {"done": False}

    def build_then_publish(*args, **kwargs):
        result = orig_build(*args, **kwargs)
        if not swapped["done"]:
            swapped["done"] = True
            _publish(store, root, engine)
        return result

    monkeypatch.setattr(bridge_store, "build_spxw_intraday_plan", build_then_publish)
    in_flight = _get_plan(app)
    assert in_flight.status == "refused"
    assert in_flight.reason == "evidence-superseded"
    assert in_flight.plan is None
    monkeypatch.setattr(bridge_store, "build_spxw_intraday_plan", orig_build)
    next_read = _get_plan(app)
    assert next_read.status == "ok"
    assert next_read.correlation_id == call_v3.correlation_id

    # Next 0DTE session date resets bounded progression tracking so seq=1 succeeds.
    next_root = tmp_path / "next_day_storage"
    next_now = _ns("2026-12-16T16:00:01+00:00")
    next_opened = _ns("2026-12-16T14:30:00+00:00")
    _ServerClock.instant = next_now
    _seed_storage(
        next_root,
        ents,
        as_of=next_now,
        opened=next_opened,
        day_iso="2026-12-16",
    )
    next_ev = _publish(store, next_root, engine, as_of_utc=next_now)
    assert next_ev.call.revision == 0
    assert next_ev.call.sequence_number == 1
    assert _get_plan(app).status == "ok"


@pytest.mark.parametrize(
    "case",
    ["revoked-policy", "no-local-compute", "delayed-live", "real-config"],
)
def test_unauthorized_refresh_never_reaches_builders_and_suppresses_prior_plan(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    from ceres_bridge import plan_evidence as pe_mod
    from ceres_bridge import store as bridge_store

    root = tmp_path / "storage"
    ents = _entitlements()
    _seed_storage(root, ents)
    store = _make_store(ents)
    engine = _make_engine()
    app = create_app(environment={}, store=store)

    _publish(store, root, engine)
    assert _get_plan(app).status == "ok"

    def fail_called(*_args, **_kwargs):
        pytest.fail("denied refresh reached replay or plan builder")

    orig_run_storage = engine.run_storage
    orig_build_verified = pe_mod.build_verified_plan_inputs
    orig_build_plan = bridge_store.build_spxw_intraday_plan

    monkeypatch.setattr(engine, "run_storage", fail_called)
    monkeypatch.setattr(pe_mod, "build_verified_plan_inputs", fail_called)
    monkeypatch.setattr(bridge_store, "build_spxw_intraday_plan", fail_called)

    if case == "revoked-policy":
        denied_ents = ents
        denied_policy = _purpose_policy(ents, revoked_policies=(_LIVE_POLICY,))
    elif case == "no-local-compute":
        denied_ents = ents
        denied_policy = _purpose_policy(ents, allow_compute=False)
    elif case == "delayed-live":
        denied_ents = _entitlements(
            live_delivery_mode="delayed", live_delay_seconds=900
        )
        denied_policy = _purpose_policy(denied_ents)
    else:
        denied_ents = load_yaml_model(
            ROOT / "config" / "entitlements.yaml", EntitlementRegistry
        )
        denied_policy = PurposePolicyExtension(schema_version="2.1.0")

    with pytest.raises((PermissionError, StorageEntitlementError)):
        _publish(
            store,
            root,
            engine,
            entitlements=denied_ents,
            purpose_policy=denied_policy,
        )

    # Restore builders before checking HTTP GET on the still-authorized plan.
    monkeypatch.setattr(engine, "run_storage", orig_run_storage)
    monkeypatch.setattr(pe_mod, "build_verified_plan_inputs", orig_build_verified)
    monkeypatch.setattr(bridge_store, "build_spxw_intraday_plan", orig_build_plan)

    # Candidate permission overrides must NOT hide a plan the store still authorizes.
    still_authorized = _get_plan(app)
    assert still_authorized.status == "ok"

    # When the store's own authoritative rights fail, the plan IS withheld
    # and the denied refresh still never reaches replay or builders.
    monkeypatch.setattr(engine, "run_storage", fail_called)
    monkeypatch.setattr(pe_mod, "build_verified_plan_inputs", fail_called)
    monkeypatch.setattr(bridge_store, "build_spxw_intraday_plan", fail_called)
    store._entitlements = denied_ents
    store._purpose_policy = denied_policy
    with pytest.raises((PermissionError, StorageEntitlementError)):
        _publish(store, root, engine)
    refused = _get_plan(app)
    assert refused.status == "refused"
    assert refused.reason == "purpose-unauthorized"
    assert refused.plan is None


def test_deterministic_atm_selection_and_no_silent_fallback(tmp_path: Path) -> None:
    root = tmp_path / "storage"
    ents = _entitlements()
    # Paired strikes 4995, 5000, 5005 around spot 5002.5 -> tie-breaks to 5000.
    p4995 = _option_pair_records(
        strike=Decimal("4995"),
        event_time=NOW - 10,
        available_time=NOW - 8,
        seq_start=1,
        call_id="event:c4995",
        put_id="event:p4995",
    )
    p5000 = _option_pair_records(
        strike=Decimal("5000"),
        event_time=NOW - 10,
        available_time=NOW - 6,
        seq_start=3,
        call_id="event:c5000",
        put_id="event:p5000",
    )
    p5005 = _option_pair_records(
        strike=Decimal("5005"),
        event_time=NOW - 10,
        available_time=NOW - 4,
        seq_start=5,
        call_id="event:c5005",
        put_id="event:p5005",
    )
    _seed_storage(
        root,
        ents,
        spot_level=Decimal("5002.5"),
        option_records=(*p4995, *p5000, *p5005),
    )
    store = _make_store(ents)
    engine = _make_engine()
    app = create_app(environment={}, store=store)

    ev = _publish(store, root, engine)
    assert ev.call.body.strike == Decimal("5000")  # type: ignore[union-attr]
    assert _get_plan(app).status == "ok"

    # Sub-case A: a newer revision=1 correction on event:c5000 triggers Sentinel
    # AMBER and must refuse instead of falling back to rev=0 or another strike.
    corr_body = make_option_quote_body(
        record_id="event:c5000",
        revision=1,
        option_right="call",
        strike="5000",
        expiration_date="2026-12-15",
        bid=str(_quote_pair()[0]),
        ask=str(_quote_pair()[1]),
    )
    corr = _committed_record(
        corr_body,
        source=_LIVE_SOURCE,
        record_type="option-quote",
        canonical_symbol="SPXW",
        entitlement_policy=_LIVE_POLICY,
        record_id="event:c5000",
        revision=1,
        event_time_utc=NOW - 10,
        available_time_utc=NOW - 2,
        sequence_number=7,
    )
    with ParquetSegmentStorage(root) as storage:
        storage.write_segment((corr,), ents, NOW)

    with pytest.raises(PlanEvidenceRefusal, match="evidence-not-admissible"):
        _publish(store, root, engine)
    corr_refused = _get_plan(app)
    assert corr_refused.status == "refused"
    assert corr_refused.reason == "evidence-not-admissible"
    assert corr_refused.plan is None

    # Sub-case B: a newer GREEN crossed call quote must refuse with
    # evidence-contract-mismatch instead of falling back to the earlier valid quote.
    # On an already-published store whose served quote is uncorrupted/uncorrected,
    # the valid prior plan remains visible; on a fresh store HTTP GET refuses.
    crossed_root = tmp_path / "crossed_storage"
    _seed_storage(crossed_root, ents, quote_event_time=NOW - 10)
    crossed_store = _make_store(ents)
    crossed_app = create_app(environment={}, store=crossed_store)
    _publish(crossed_store, crossed_root, engine)
    assert _get_plan(crossed_app).status == "ok"
    crossed_body = make_option_quote_body(
        record_id="event:c5000-crossed",
        revision=0,
        option_right="call",
        strike="5000",
        expiration_date="2026-12-15",
        bid="25.00",
        ask="20.00",
    )
    crossed = _committed_record(
        crossed_body,
        source=_LIVE_SOURCE,
        record_type="option-quote",
        canonical_symbol="SPXW",
        entitlement_policy=_LIVE_POLICY,
        record_id="event:c5000-crossed",
        revision=0,
        event_time_utc=NOW - 9,
        available_time_utc=NOW - 2,
        sequence_number=3,
    )
    with ParquetSegmentStorage(crossed_root) as storage:
        storage.write_segment((crossed,), ents, NOW)

    with pytest.raises(PlanEvidenceRefusal, match="evidence-contract-mismatch"):
        _publish(crossed_store, crossed_root, engine)
    assert _get_plan(crossed_app).status == "ok"
    fresh_crossed_store = _make_store(ents)
    fresh_crossed_app = create_app(environment={}, store=fresh_crossed_store)
    with pytest.raises(PlanEvidenceRefusal, match="evidence-contract-mismatch"):
        _publish(fresh_crossed_store, crossed_root, engine)
    refused = _get_plan(fresh_crossed_app)
    assert refused.status == "refused"
    assert refused.reason == "evidence-contract-mismatch"
    assert refused.plan is None

    # Sub-case C: clock mismatch: a newer call quote >1s ahead of put/spot must
    # refuse instead of searching backward for an older matching quote.
    clock_root = tmp_path / "clock_storage"
    old_pair = _option_pair_records(
        strike=Decimal("5000"),
        event_time=NOW - 10 * _SECOND,
        available_time=NOW - 9 * _SECOND,
        seq_start=1,
        call_id="event:call-old",
        put_id="event:put-match",
    )
    skewed_call_body = make_option_quote_body(
        record_id="event:call-new",
        option_right="call",
        strike="5000",
        expiration_date="2026-12-15",
        bid=str(_quote_pair()[0]),
        ask=str(_quote_pair()[1]),
    )
    skewed_call = _committed_record(
        skewed_call_body,
        source=_LIVE_SOURCE,
        record_type="option-quote",
        canonical_symbol="SPXW",
        entitlement_policy=_LIVE_POLICY,
        record_id="event:call-new",
        event_time_utc=NOW - 8 * _SECOND,  # 2 seconds after put/spot
        available_time_utc=NOW - 7 * _SECOND,
        sequence_number=3,
    )
    _seed_storage(
        clock_root,
        ents,
        quote_event_time=NOW - 10 * _SECOND,
        option_records=(*old_pair, skewed_call),
    )
    clock_store = _make_store(ents)
    clock_app = create_app(environment={}, store=clock_store)
    with pytest.raises(PlanEvidenceRefusal, match="evidence-clock-mismatch"):
        _publish(clock_store, clock_root, engine)
    clock_refused = _get_plan(clock_app)
    assert clock_refused.status == "refused"
    assert clock_refused.reason == "evidence-clock-mismatch"


def test_later_request_with_older_cutoff_failing_before_selection_keeps_current_plan(
    tmp_path: Path,
) -> None:
    from ceres_replay import ReplayCheckpointError

    root = tmp_path / "storage"
    ents = _entitlements()
    _seed_storage(root, ents)
    store = _make_store(ents)
    engine = _make_engine()
    app = create_app(environment={}, store=store)

    current = _publish(store, root, engine, as_of_utc=NOW)
    ok = _get_plan(app)
    assert ok.status == "ok"
    assert ok.correlation_id == current.call.correlation_id

    # 1. Fails before replay/selection (calendar unavailable at older cutoff).
    with pytest.raises(PlanEvidenceRefusal, match="calendar-unavailable"):
        _publish(store, root, engine, as_of_utc=OPENED - _SECOND)
    still_ok = _get_plan(app)
    assert still_ok.status == "ok"
    assert still_ok.correlation_id == current.call.correlation_id

    # 2. Fails before replay/selection (revoked policy at older cutoff).
    revoked = _purpose_policy(ents, revoked_policies=(_LIVE_POLICY,))
    with pytest.raises(PermissionError):
        _publish(
            store,
            root,
            engine,
            purpose_policy=revoked,
            as_of_utc=NOW - 5 * _SECOND,
        )
    still_ok = _get_plan(app)
    assert still_ok.status == "ok"
    assert still_ok.correlation_id == current.call.correlation_id

    # 3. Fails during replay before selection (no records at older cutoff).
    with pytest.raises(ReplayCheckpointError, match="no records available"):
        _publish(store, root, engine, as_of_utc=OPENED + 5 * _BAR_NS)
    still_ok = _get_plan(app)
    assert still_ok.status == "ok"
    assert still_ok.correlation_id == current.call.correlation_id

    # 4. Valid older cutoff (all streams exist at NOW - 1) is rejected as superseded.
    with pytest.raises(PlanEvidenceRefusal, match="evidence-superseded"):
        _publish(store, root, engine, as_of_utc=NOW - 1)
    still_ok = _get_plan(app)
    assert still_ok.status == "ok"
    assert still_ok.correlation_id == current.call.correlation_id


def test_fresh_atm_strike_change_with_lower_quote_sequence_numbers(
    tmp_path: Path,
) -> None:
    root = tmp_path / "storage"
    ents = _entitlements()

    # Strike 5005 has LOWER sequence numbers (1, 2) than strike 5000 (3, 4).
    c5005_bid, c5005_ask, p5005_bid, p5005_ask = _quote_pair(
        as_of=NOW,
        forward=Decimal("5005"),
        strike=Decimal("5005"),
    )
    p5005 = (
        _committed_record(
            make_option_quote_body(
                record_id="event:c5005",
                revision=0,
                option_right="call",
                strike="5005",
                expiration_date="2026-12-15",
                bid=str(c5005_bid),
                ask=str(c5005_ask),
            ),
            source=_LIVE_SOURCE,
            record_type="option-quote",
            canonical_symbol="SPXW",
            entitlement_policy=_LIVE_POLICY,
            record_id="event:c5005",
            event_time_utc=NOW - 10,
            available_time_utc=NOW - 8,
            sequence_number=1,
        ),
        _committed_record(
            make_option_quote_body(
                record_id="event:p5005",
                revision=0,
                option_right="put",
                strike="5005",
                expiration_date="2026-12-15",
                bid=str(p5005_bid),
                ask=str(p5005_ask),
            ),
            source=_LIVE_SOURCE,
            record_type="option-quote",
            canonical_symbol="SPXW",
            entitlement_policy=_LIVE_POLICY,
            record_id="event:p5005",
            event_time_utc=NOW - 10,
            available_time_utc=NOW - 7,
            sequence_number=2,
        ),
    )
    p5000 = _option_pair_records(
        strike=Decimal("5000"),
        event_time=NOW - 10,
        available_time=NOW - 6,
        seq_start=3,
        call_id="event:c5000",
        put_id="event:p5000",
    )
    _seed_storage(
        root,
        ents,
        spot_level=Decimal("5000"),
        option_records=(*p5005, *p5000),
    )
    store = _make_store(ents)
    engine = _make_engine()
    app = create_app(environment={}, store=store)

    ev_5000 = _publish(store, root, engine, as_of_utc=NOW - 2)
    assert ev_5000.call.body.strike == Decimal("5000")  # type: ignore[union-attr]
    assert ev_5000.call.sequence_number == 3
    assert ev_5000.put.sequence_number == 4
    first_plan = _get_plan(app)
    assert first_plan.status == "ok"
    assert first_plan.plan is not None
    assert first_plan.plan.contract.strike == Decimal("5000")

    # Commit a fresh spot=5005 so ATM switches to strike 5005 (seq 1, 2 < 3, 4).
    spot_5005 = _committed_record(
        make_index_level_body(
            record_id="event:spot-2",
            revision=0,
            level="5005",
        ),
        source=_LIVE_SOURCE,
        record_type="index-level",
        canonical_symbol="SPX",
        entitlement_policy=_LIVE_POLICY,
        record_id="event:spot-2",
        event_time_utc=NOW - 10,
        available_time_utc=NOW - 1,
        sequence_number=2,
    )
    with ParquetSegmentStorage(root) as storage:
        storage.write_segment((spot_5005,), ents, NOW)

    ev_5005 = _publish(store, root, engine, as_of_utc=NOW)
    assert ev_5005.call.body.strike == Decimal("5005")  # type: ignore[union-attr]
    assert ev_5005.call.sequence_number == 1
    assert ev_5005.put.sequence_number == 2
    second_plan = _get_plan(app)
    assert second_plan.status == "ok"
    assert second_plan.plan is not None
    assert second_plan.plan.contract.strike == Decimal("5005")
    assert second_plan.correlation_id == ev_5005.call.correlation_id


def test_validate_as_of_utc_matches_nanosecond_timestamp_contract() -> None:
    from ceres_bridge.store import _validate_as_of_utc

    store = _make_store(_entitlements())
    for bad in (True, -1, 2**63):
        with pytest.raises(ValueError, match="invalid plan as_of_utc"):
            _validate_as_of_utc(bad)
        with pytest.raises(ValueError, match="invalid plan as_of_utc"):
            store.suppress_plan("provenance-unverified", as_of_utc=bad)

    for valid in (0, 2**63 - 1):
        assert _validate_as_of_utc(valid) == valid
        _ServerClock.instant = max(NOW, valid)
        assert store.suppress_plan("provenance-unverified", as_of_utc=valid) is True
    _ServerClock.instant = NOW


def test_bodyless_spxw_quote_and_correction_refuse(
    tmp_path: Path,
) -> None:
    ents = _entitlements()
    engine = _make_engine()

    # Sub-case A: a visible bodyless SPXW option-quote with a new record_id
    # cannot be proven irrelevant to ATM selection and must refuse.
    new_id_root = tmp_path / "new_id_bodyless"
    _seed_storage(new_id_root, ents)
    new_id_store = _make_store(ents)
    new_id_app = create_app(environment={}, store=new_id_store)
    bodyless_new = make_storage_record(
        source=_LIVE_SOURCE,
        record_type="option-quote",
        canonical_symbol="SPXW",
        entitlement_policy=_LIVE_POLICY,
        record_id="event:spxw-bodyless",
        revision=0,
        event_time_utc=NOW - 10,
        available_time_utc=NOW - 5,
        sequence_number=3,
        correlation_id="corr:spxw-bodyless-r0",
    )
    assert bodyless_new.value_body_json is None
    assert bodyless_new.value_body_sha256 is None
    with ParquetSegmentStorage(new_id_root) as storage:
        storage.write_segment((bodyless_new,), ents, NOW)

    with pytest.raises(PlanEvidenceRefusal, match="provenance-unverified"):
        _publish(new_id_store, new_id_root, engine)
    new_id_refused = _get_plan(new_id_app)
    assert new_id_refused.status == "refused"
    assert new_id_refused.reason == "provenance-unverified"
    assert new_id_refused.plan is None

    # Sub-case B: a visible bodyless revision=1 correction on the selected quote
    # (event:call) must refuse as superseded even though admission skips it.
    corr_root = tmp_path / "corr_bodyless"
    _seed_storage(corr_root, ents)
    corr_store = _make_store(ents)
    corr_app = create_app(environment={}, store=corr_store)
    _publish(corr_store, corr_root, engine)
    assert _get_plan(corr_app).status == "ok"

    bodyless_corr = make_storage_record(
        source=_LIVE_SOURCE,
        record_type="option-quote",
        canonical_symbol="SPXW",
        entitlement_policy=_LIVE_POLICY,
        record_id="event:call",
        revision=1,
        event_time_utc=NOW - 10,
        available_time_utc=NOW - 4,
        sequence_number=3,
        correlation_id="corr:event:call-r1",
    )
    assert bodyless_corr.value_body_json is None
    assert bodyless_corr.value_body_sha256 is None
    with ParquetSegmentStorage(corr_root) as storage:
        storage.write_segment((bodyless_corr,), ents, NOW)

    with pytest.raises(PlanEvidenceRefusal, match="evidence-superseded"):
        _publish(corr_store, corr_root, engine)
    refused = _get_plan(corr_app)
    assert refused.status == "refused"
    assert refused.reason == "evidence-superseded"
    assert refused.plan is None


def test_unrelated_symbol_bodyless_quote_does_not_block_valid_spxw_plan(
    tmp_path: Path,
) -> None:
    root = tmp_path / "storage"
    ents = _entitlements()
    _seed_storage(root, ents)
    store = _make_store(ents)
    engine = _make_engine()
    app = create_app(environment={}, store=store)

    spy_bodyless = make_storage_record(
        source=_LIVE_SOURCE,
        record_type="option-quote",
        canonical_symbol="SPY",
        entitlement_policy=_LIVE_POLICY,
        record_id="event:spy-bodyless",
        revision=0,
        event_time_utc=NOW - 10,
        available_time_utc=NOW - 5,
        sequence_number=3,
        correlation_id="corr:spy-bodyless-r0",
    )
    assert spy_bodyless.value_body_json is None
    assert spy_bodyless.value_body_sha256 is None
    with ParquetSegmentStorage(root) as storage:
        storage.write_segment((spy_bodyless,), ents, NOW)

    evidence = _publish(store, root, engine)
    assert evidence.call.record_id == "event:call"
    ok = _get_plan(app)
    assert ok.status == "ok"
    assert ok.plan is not None
    assert ok.correlation_id == evidence.call.correlation_id


def test_late_selection_changing_option_quote_in_single_snapshot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ceres_bridge import store as bridge_store
    from ceres_contracts.storage_sqlite import SqliteStorage

    ents = _entitlements()
    engine = _make_engine()
    c_bid, c_ask, _, _ = _quote_pair()

    def _late_call(record_id: str) -> StorageRecord:
        return _committed_record(
            make_option_quote_body(
                record_id=record_id,
                revision=0,
                option_right="call",
                strike=str(_SPOT),
                expiration_date="2026-12-15",
                bid=str(c_bid + Decimal("0.03")),
                ask=str(c_ask + Decimal("0.03")),
            ),
            source=_LIVE_SOURCE,
            record_type="option-quote",
            canonical_symbol="SPXW",
            entitlement_policy=_LIVE_POLICY,
            record_id=record_id,
            revision=0,
            event_time_utc=NOW - 9,
            available_time_utc=NOW - 1,
            sequence_number=3,
        )

    # Sub-case 1: selection-changing quote with new record_id committed after
    # builder's fingerprints_after check and before the publication snapshot.
    root_pre = tmp_path / "late_before_pub_snapshot"
    _seed_storage(root_pre, ents)
    store_pre = _make_store(ents)
    app_pre = create_app(environment={}, store=store_pre)
    orig_set = store_pre.set_plan_evidence
    injected_pre = {"done": False}

    def inject_before_store_commit(*args, **kwargs):
        if not injected_pre["done"]:
            injected_pre["done"] = True
            with ParquetSegmentStorage(root_pre) as storage:
                storage.write_segment((_late_call("event:call-late-5000"),), ents, NOW)
        return orig_set(*args, **kwargs)

    store_pre.set_plan_evidence = inject_before_store_commit  # type: ignore[method-assign]
    with pytest.raises(PlanEvidenceRefusal, match="evidence-superseded"):
        _publish(store_pre, root_pre, engine)
    resp_pre = _get_plan(app_pre)
    assert resp_pre.status == "refused"
    assert resp_pre.reason == "evidence-superseded"
    assert resp_pre.plan is None

    # Sub-case 2: race reproduced INSIDE the final check after first validation
    # snapshot, verifying selected records + all 4 streams run in 1 snapshot.
    root_final = tmp_path / "late_inside_final_check"
    _seed_storage(root_final, ents)
    store_final = _make_store(ents)
    app_final = create_app(environment={}, store=store_final)

    orig_build_plan = bridge_store.build_spxw_intraday_plan
    orig_read_snapshot = SqliteStorage.read_snapshot
    injected_final = {"done": False}
    final_snapshot_count = {"count": 0}

    def build_then_commit_late_quote(*args, **kwargs):
        result = orig_build_plan(*args, **kwargs)
        if not injected_final["done"]:
            injected_final["done"] = True
            with ParquetSegmentStorage(root_final) as storage:
                storage.write_segment((_late_call("event:call-race-final"),), ents, NOW)
            final_snapshot_count["count"] = 0
        return result

    from contextlib import contextmanager

    @contextmanager
    def counting_read_snapshot(self):
        if injected_final["done"]:
            final_snapshot_count["count"] += 1
        with orig_read_snapshot(self) as snap:
            yield snap

    monkeypatch.setattr(
        bridge_store, "build_spxw_intraday_plan", build_then_commit_late_quote
    )
    monkeypatch.setattr(SqliteStorage, "read_snapshot", counting_read_snapshot)

    with pytest.raises(PlanEvidenceRefusal, match="evidence-superseded"):
        _publish(store_final, root_final, engine)

    monkeypatch.setattr(bridge_store, "build_spxw_intraday_plan", orig_build_plan)
    monkeypatch.setattr(SqliteStorage, "read_snapshot", orig_read_snapshot)

    assert injected_final["done"] is True
    assert final_snapshot_count["count"] == 1
    resp_final = _get_plan(app_final)
    assert resp_final.status == "refused"
    assert resp_final.reason == "evidence-superseded"
    assert resp_final.plan is None


def test_final_publication_snapshot_pins_all_four_stream_reads_across_writer_commit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from contextlib import contextmanager

    from ceres_bridge import store as bridge_store
    from ceres_contracts.storage_sqlite import SqliteStorage

    root = tmp_path / "storage"
    ents = _entitlements()
    _seed_storage(root, ents)
    store = _make_store(ents)
    engine = _make_engine()
    app = create_app(environment={}, store=store)

    c_bid, c_ask, _, _ = _quote_pair()
    after_pin_call = _committed_record(
        make_option_quote_body(
            record_id="event:call-after-pin",
            revision=0,
            option_right="call",
            strike=str(_SPOT),
            expiration_date="2026-12-15",
            bid=str(c_bid + Decimal("0.04")),
            ask=str(c_ask + Decimal("0.04")),
        ),
        source=_LIVE_SOURCE,
        record_type="option-quote",
        canonical_symbol="SPXW",
        entitlement_policy=_LIVE_POLICY,
        record_id="event:call-after-pin",
        revision=0,
        event_time_utc=NOW - 9,
        available_time_utc=NOW - 1,
        sequence_number=3,
    )

    orig_build_plan = bridge_store.build_spxw_intraday_plan
    orig_read_snapshot = SqliteStorage.read_snapshot
    orig_fp_in_snap = DuckDBHistoryReader._manifest_fingerprint_in_snapshot

    in_final_check = {"active": False}
    final_snapshot_entries = {"count": 0}
    seen_windows: list[tuple[str | None, int, tuple[str, ...]]] = []
    writer_state: dict[str, object] = {"committed": False, "checking_fresh": False}

    def mark_final_check(*args, **kwargs):
        result = orig_build_plan(*args, **kwargs)
        in_final_check["active"] = True
        return result

    @contextmanager
    def counting_read_snapshot(self):
        if in_final_check["active"] and not writer_state["checking_fresh"]:
            final_snapshot_entries["count"] += 1
        with orig_read_snapshot(self) as snap:
            yield snap

    def wrapped_fp_in_snapshot(
        self,
        manifest,
        layer,
        source,
        *,
        available_from_utc,
        available_to_utc,
        record_type=None,
    ):
        if in_final_check["active"] and not writer_state["checking_fresh"]:
            seg_ids = tuple(entry.segment_id for entry in manifest.segment_manifest())
            seen_windows.append((record_type, id(manifest), seg_ids))
        result = orig_fp_in_snap(
            self,
            manifest,
            layer,
            source,
            available_from_utc=available_from_utc,
            available_to_utc=available_to_utc,
            record_type=record_type,
        )
        if (
            in_final_check["active"]
            and record_type == "option-quote"
            and not writer_state["committed"]
        ):
            writer_state["committed"] = True
            with ParquetSegmentStorage(root) as writer:
                writer.write_segment((after_pin_call,), ents, NOW)
            # Confirm an independent reader sees the committed quote immediately.
            writer_state["checking_fresh"] = True
            try:
                fresh_reader = DuckDBHistoryReader(StorageLayout(root))
                fresh_sha = fresh_reader.manifest_fingerprint(
                    "silver",
                    source,
                    available_from_utc=available_from_utc,
                    available_to_utc=available_to_utc,
                    record_type="option-quote",
                )
            finally:
                writer_state["checking_fresh"] = False
            writer_state["fresh_sha"] = fresh_sha
            writer_state["pinned_sha"] = result
        return result

    monkeypatch.setattr(bridge_store, "build_spxw_intraday_plan", mark_final_check)
    monkeypatch.setattr(SqliteStorage, "read_snapshot", counting_read_snapshot)
    monkeypatch.setattr(
        DuckDBHistoryReader,
        "_manifest_fingerprint_in_snapshot",
        wrapped_fp_in_snapshot,
    )

    published = _publish(store, root, engine)

    monkeypatch.setattr(bridge_store, "build_spxw_intraday_plan", orig_build_plan)
    monkeypatch.setattr(SqliteStorage, "read_snapshot", orig_read_snapshot)
    monkeypatch.setattr(
        DuckDBHistoryReader,
        "_manifest_fingerprint_in_snapshot",
        orig_fp_in_snap,
    )

    assert writer_state["committed"] is True
    assert writer_state["fresh_sha"] != writer_state["pinned_sha"]
    assert final_snapshot_entries["count"] == 1
    assert [row[0] for row in seen_windows] == [
        "option-quote",
        "index-level",
        "rate",
        "bar",
    ]
    assert len({row[1] for row in seen_windows}) == 1
    assert len({row[2] for row in seen_windows}) == 1
    assert published.call.record_id == "event:call"
    ok = _get_plan(app)
    assert ok.status == "ok"
    assert ok.correlation_id == published.call.correlation_id

    # Next refresh observes the separately committed quote.
    next_ev = _publish(store, root, engine)
    assert next_ev.call.record_id == "event:call-after-pin"
    next_ok = _get_plan(app)
    assert next_ok.status == "ok"
    assert next_ok.correlation_id == after_pin_call.correlation_id


def test_direct_store_rejects_evidence_after_supplied_cutoff(
    tmp_path: Path,
) -> None:
    root = tmp_path / "storage"
    ents = _entitlements()
    _seed_storage(root, ents)
    store = _make_store(ents)
    engine = _make_engine()
    app = create_app(environment={}, store=store)

    p0 = _publish(store, root, engine, as_of_utc=NOW - 5)
    assert _get_plan(app).status == "ok"

    c_bid, c_ask, _, _ = _quote_pair()
    call_later = _committed_record(
        make_option_quote_body(
            record_id="event:call-2",
            revision=0,
            option_right="call",
            strike=str(_SPOT),
            expiration_date="2026-12-15",
            bid=str(c_bid + Decimal("0.01")),
            ask=str(c_ask + Decimal("0.01")),
        ),
        source=_LIVE_SOURCE,
        record_type="option-quote",
        canonical_symbol="SPXW",
        entitlement_policy=_LIVE_POLICY,
        record_id="event:call-2",
        revision=0,
        event_time_utc=NOW - 9,
        available_time_utc=NOW - 2,
        sequence_number=3,
    )
    with ParquetSegmentStorage(root) as storage:
        storage.write_segment((call_later,), ents, NOW)

    reader = DuckDBHistoryReader(StorageLayout(root))
    ev_later = build_spxw_plan_evidence(
        reader=reader,
        replay_engine=engine,
        streams=_streams(),
        entitlements=ents,
        purpose_policy=_purpose_policy(ents),
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=NOW,
        right="call",
    )
    assert ev_later.call.available_time_utc == NOW - 2

    state_before = (
        store._next_plan_refresh_id,
        store._latest_published_plan_refresh_id,
        store._latest_published_plan_as_of_utc,
        store._plan,
        dict(store._plan_revisions),
        dict(store._plan_stream_sequences),
    )

    with pytest.raises(PlanEvidenceRefusal, match="evidence-not-yet-available"):
        store.set_plan_evidence(ev_later, as_of_utc=NOW - 3, reader=reader)

    assert (
        store._next_plan_refresh_id,
        store._latest_published_plan_refresh_id,
        store._latest_published_plan_as_of_utc,
        store._plan,
        dict(store._plan_revisions),
        dict(store._plan_stream_sequences),
    ) == state_before
    still_ok = _get_plan(app)
    assert still_ok.status == "ok"
    assert still_ok.correlation_id == p0.call.correlation_id

    empty_store = _make_store(ents)
    with pytest.raises(PlanEvidenceRefusal, match="evidence-not-yet-available"):
        empty_store.set_plan_evidence(ev_later, as_of_utc=NOW - 3, reader=reader)
    assert empty_store._plan is None
    assert empty_store._next_plan_refresh_id == 0


def test_storage_verification_at_publish_and_get(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ceres_bridge import store as bridge_store
    from ceres_bridge.governance import SourceInput
    from ceres_ranking import SpxwIntradayInputs

    def _legacy_inputs() -> SpxwIntradayInputs:
        c_bid, c_ask, _, _ = _quote_pair()
        return SpxwIntradayInputs(
            sentinel="GREEN",
            feed="fresh",
            as_of_utc=NOW,
            source_time_utc=NOW - 10,
            correlation_id="corr:legacy",
            right="call",
            strike=_SPOT,
            spot=_SPOT,
            forward=_SPOT,
            rate=_RATE,
            bid=c_bid,
            ask=c_ask,
            session_low=Decimal("4990"),
            session_high=Decimal("5010"),
            atr=Decimal("10"),
        )

    # 1. Unverified submissions and legacy set_plan cannot hide a verified plan.
    root = tmp_path / "unverified"
    ents = _entitlements()
    _seed_storage(root, ents)
    store = _make_store(ents)
    engine = _make_engine()
    app = create_app(environment={}, store=store)

    p1 = _publish(store, root, engine)
    assert _get_plan(app).status == "ok"

    with pytest.raises(PlanEvidenceRefusal, match="provenance-unverified"):
        store.set_plan(
            _legacy_inputs(),
            sources=(SourceInput(_LIVE_SOURCE, "SPXW", _LIVE_POLICY),),
        )
    still_ok = _get_plan(app)
    assert still_ok.status == "ok"
    assert still_ok.correlation_id == p1.call.correlation_id

    with pytest.raises(PlanEvidenceRefusal, match="provenance-unverified"):
        store.set_plan_evidence(p1)
    assert _get_plan(app).status == "ok"

    tampered_spot = p1.spot.model_copy(
        update={
            "body": p1.spot.body.model_copy(update={"level": _SPOT + Decimal("15")})
        }
    )
    with pytest.raises(PlanEvidenceRefusal, match="provenance-unverified"):
        store.set_plan_evidence(
            replace(p1, spot=tampered_spot),
            as_of_utc=NOW,
            reader=DuckDBHistoryReader(StorageLayout(root)),
        )
    assert _get_plan(app).status == "ok"

    fresh_store = _make_store(ents)
    fresh_app = create_app(environment={}, store=fresh_store)
    with pytest.raises(PlanEvidenceRefusal, match="provenance-unverified"):
        fresh_store.set_plan_evidence(p1)
    assert _get_plan(fresh_app).status == "refused"
    assert _get_plan(fresh_app).plan is None

    # 2. Publication-time checks: missing segment, mutated segment, late visible record.
    def _opt_segment_file(storage_root: Path) -> Path:
        from ceres_contracts.storage_sqlite import SqliteStorage

        manifest_path = storage_root / "state" / "storage.sqlite3"
        with SqliteStorage(manifest_path, initialize=False, read_only=True) as manifest:
            for entry in manifest.segment_manifest():
                if entry.record_type == "option-quote":
                    return storage_root / entry.relative_path
        raise AssertionError("option-quote parquet segment not found")

    for mode in ("missing-segment", "mutated-segment", "late-visible-record"):
        case_root = tmp_path / f"pub_{mode}"
        _seed_storage(case_root, ents)
        case_store = _make_store(ents)
        case_app = create_app(environment={}, store=case_store)
        orig_set = case_store.set_plan_evidence
        injected = {"done": False}

        def inject_before_commit(
            *args,
            _mode=mode,
            _root=case_root,
            _orig=orig_set,
            _inj=injected,
            **kwargs,
        ):
            if not _inj["done"]:
                _inj["done"] = True
                if _mode == "missing-segment":
                    _opt_segment_file(_root).unlink()
                elif _mode == "mutated-segment":
                    target = _opt_segment_file(_root)
                    raw = target.read_bytes()
                    target.write_bytes(b"corrupted" + raw[9:])
                else:
                    late_spot = _committed_record(
                        make_index_level_body(
                            record_id="event:spot-late",
                            revision=0,
                            level=str(_SPOT + Decimal("2")),
                        ),
                        source=_LIVE_SOURCE,
                        record_type="index-level",
                        canonical_symbol="SPX",
                        entitlement_policy=_LIVE_POLICY,
                        record_id="event:spot-late",
                        revision=0,
                        event_time_utc=NOW - 10,
                        available_time_utc=NOW - 1,
                        sequence_number=2,
                    )
                    with ParquetSegmentStorage(_root) as storage:
                        storage.write_segment((late_spot,), ents, NOW)
            return _orig(*args, **kwargs)

        case_store.set_plan_evidence = inject_before_commit  # type: ignore[method-assign]
        expected_reason = (
            "evidence-superseded"
            if mode == "late-visible-record"
            else "provenance-unverified"
        )
        with pytest.raises(PlanEvidenceRefusal, match=expected_reason):
            _publish(case_store, case_root, engine)
        case_resp = _get_plan(case_app)
        assert case_resp.status == "refused"
        assert case_resp.reason == expected_reason
        assert case_resp.plan is None

    # 3. HTTP GET checks without replaying storage:
    #    ordinary new tick OK, straddling segment (future vs visible),
    #    direct correction, selected segment mutation, selected segment deletion.
    get_root = tmp_path / "get_checks"
    _seed_storage(get_root, ents)
    get_store = _make_store(ents)
    get_app = create_app(environment={}, store=get_store)
    p_get = _publish(get_store, get_root, engine)
    assert _get_plan(get_app).status == "ok"

    def fail_replay(*_args, **_kwargs):
        pytest.fail("HTTP GET must not replay storage")

    orig_run_storage = ReplayEngine.run_storage
    monkeypatch.setattr(ReplayEngine, "run_storage", fail_replay)

    # Ordinary new rev=0 tick waits for next refresh while current plan stays fresh.
    new_spot = _committed_record(
        make_index_level_body(
            record_id="event:spot-new",
            revision=0,
            level=str(_SPOT + Decimal("1")),
        ),
        source=_LIVE_SOURCE,
        record_type="index-level",
        canonical_symbol="SPX",
        entitlement_policy=_LIVE_POLICY,
        record_id="event:spot-new",
        revision=0,
        event_time_utc=NOW - 9,
        available_time_utc=NOW - 3,
        sequence_number=2,
    )
    with ParquetSegmentStorage(get_root) as storage:
        storage.write_segment((new_spot,), ents, NOW)
    still_fresh = _get_plan(get_app)
    assert still_fresh.status == "ok"
    assert still_fresh.correlation_id == p_get.call.correlation_id

    # Straddling segment (start <= NOW < end): correction row at NOW + 2 is
    # not yet visible at NOW, then becomes visible at server clock NOW + 2.
    c_bid, c_ask, _, _ = _quote_pair()
    unrelated_now = _committed_record(
        make_option_quote_body(
            record_id="event:other-now",
            revision=0,
            option_right="call",
            strike="5010",
            expiration_date="2026-12-15",
            bid=str(c_bid),
            ask=str(c_ask),
        ),
        source=_LIVE_SOURCE,
        record_type="option-quote",
        canonical_symbol="SPXW",
        entitlement_policy=_LIVE_POLICY,
        record_id="event:other-now",
        revision=0,
        event_time_utc=NOW - 10,
        available_time_utc=NOW - 1,
        sequence_number=3,
    )
    future_corr = _committed_record(
        make_option_quote_body(
            record_id="event:call",
            revision=1,
            option_right="call",
            strike=str(_SPOT),
            expiration_date="2026-12-15",
            bid=str(c_bid + Decimal("0.01")),
            ask=str(c_ask + Decimal("0.01")),
        ),
        source=_LIVE_SOURCE,
        record_type="option-quote",
        canonical_symbol="SPXW",
        entitlement_policy=_LIVE_POLICY,
        record_id="event:call",
        revision=1,
        event_time_utc=NOW - 10,
        available_time_utc=NOW + 2,
        sequence_number=4,
    )
    with ParquetSegmentStorage(get_root) as storage:
        storage.write_segment((unrelated_now, future_corr), ents, NOW + 2)

    assert _get_plan(get_app).status == "ok"
    _ServerClock.instant = NOW + 2
    straddle_refused = _get_plan(get_app)
    assert straddle_refused.status == "refused"
    assert straddle_refused.reason == "evidence-superseded"
    assert straddle_refused.plan is None
    _ServerClock.instant = NOW

    # Restore run_storage to seed direct correction / mutation / deletion cases.
    monkeypatch.setattr(ReplayEngine, "run_storage", orig_run_storage)

    # Direct non-straddling correction between publish and GET.
    corr_root = tmp_path / "get_direct_corr"
    _seed_storage(corr_root, ents)
    corr_store = _make_store(ents)
    corr_app = create_app(environment={}, store=corr_store)
    _publish(corr_store, corr_root, engine)
    assert _get_plan(corr_app).status == "ok"
    corr_now = _committed_record(
        make_option_quote_body(
            record_id="event:call",
            revision=1,
            option_right="call",
            strike=str(_SPOT),
            expiration_date="2026-12-15",
            bid=str(c_bid + Decimal("0.02")),
            ask=str(c_ask + Decimal("0.02")),
        ),
        source=_LIVE_SOURCE,
        record_type="option-quote",
        canonical_symbol="SPXW",
        entitlement_policy=_LIVE_POLICY,
        record_id="event:call",
        revision=1,
        event_time_utc=NOW - 10,
        available_time_utc=NOW - 1,
        sequence_number=3,
    )
    with ParquetSegmentStorage(corr_root) as storage:
        storage.write_segment((corr_now,), ents, NOW)
    direct_corr_resp = _get_plan(corr_app)
    assert direct_corr_resp.status == "refused"
    assert direct_corr_resp.reason == "evidence-superseded"
    assert direct_corr_resp.plan is None

    # Selected Parquet segment MUTATION between publish and GET.
    mut_root = tmp_path / "get_mut"
    _seed_storage(mut_root, ents)
    mut_store = _make_store(ents)
    mut_app = create_app(environment={}, store=mut_store)
    _publish(mut_store, mut_root, engine)
    assert _get_plan(mut_app).status == "ok"
    mut_seg = _opt_segment_file(mut_root)
    mut_raw = mut_seg.read_bytes()
    mut_seg.write_bytes(b"mutated!!" + mut_raw[9:])
    mut_resp = _get_plan(mut_app)
    assert mut_resp.status == "refused"
    assert mut_resp.reason == "provenance-unverified"
    assert mut_resp.plan is None

    # Selected Parquet segment DELETION between publish and GET.
    del_root = tmp_path / "get_del"
    _seed_storage(del_root, ents)
    del_store = _make_store(ents)
    del_app = create_app(environment={}, store=del_store)
    _publish(del_store, del_root, engine)
    assert _get_plan(del_app).status == "ok"
    _opt_segment_file(del_root).unlink()
    del_resp = _get_plan(del_app)
    assert del_resp.status == "refused"
    assert del_resp.reason == "provenance-unverified"
    assert del_resp.plan is None

    _ = bridge_store


def test_future_cutoff_plus_1ns_rejected_before_refresh_id_publish_or_suppression(
    tmp_path: Path,
) -> None:
    root = tmp_path / "storage"
    ents = _entitlements()
    _seed_storage(root, ents)
    store = _make_store(ents)
    engine = _make_engine()
    app = create_app(environment={}, store=store)

    current = _publish(store, root, engine, as_of_utc=NOW)
    assert _get_plan(app).status == "ok"
    snapshot_state = (
        store._next_plan_refresh_id,
        store._latest_published_plan_refresh_id,
        store._latest_published_plan_as_of_utc,
    )

    # Publisher path: valid inputs at NOW + 1.
    with pytest.raises(PlanEvidenceRefusal, match="evidence-not-yet-available"):
        _publish(store, root, engine, as_of_utc=NOW + 1)
    assert _get_plan(app).status == "ok"
    assert _get_plan(app).correlation_id == current.call.correlation_id
    assert (
        store._next_plan_refresh_id,
        store._latest_published_plan_refresh_id,
        store._latest_published_plan_as_of_utc,
    ) == snapshot_state

    # Publisher path: missing explicit strike at NOW + 1.
    with pytest.raises(PlanEvidenceRefusal, match="evidence-not-yet-available"):
        _publish(store, root, engine, as_of_utc=NOW + 1, strike=Decimal("9999"))
    assert _get_plan(app).status == "ok"
    assert _get_plan(app).correlation_id == current.call.correlation_id
    assert (
        store._next_plan_refresh_id,
        store._latest_published_plan_refresh_id,
        store._latest_published_plan_as_of_utc,
    ) == snapshot_state

    # Direct store paths: NOW + 1 and invalid int64 cutoffs.
    reader = DuckDBHistoryReader(StorageLayout(root))
    with pytest.raises(PlanEvidenceRefusal, match="evidence-not-yet-available"):
        store.set_plan_evidence(current, as_of_utc=NOW + 1, reader=reader)
    with pytest.raises(PlanEvidenceRefusal, match="evidence-not-yet-available"):
        store.suppress_plan("manual-halt", as_of_utc=NOW + 1)
    for bad in (True, -1, 2**63):
        with pytest.raises(ValueError, match="invalid plan as_of_utc"):
            _publish(store, root, engine, as_of_utc=bad)
        with pytest.raises(ValueError, match="invalid plan as_of_utc"):
            store.set_plan_evidence(current, as_of_utc=bad, reader=reader)
        with pytest.raises(ValueError, match="invalid plan as_of_utc"):
            store.suppress_plan("manual-halt", as_of_utc=bad)

    assert _get_plan(app).status == "ok"
    assert _get_plan(app).correlation_id == current.call.correlation_id
    assert (
        store._next_plan_refresh_id,
        store._latest_published_plan_refresh_id,
        store._latest_published_plan_as_of_utc,
    ) == snapshot_state

    # A refresh at NOW must still work.
    refreshed = _publish(store, root, engine, as_of_utc=NOW)
    assert refreshed.call.correlation_id == current.call.correlation_id
    assert _get_plan(app).status == "ok"


def test_refresh_failures_selective_invalidation_and_store_rights(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ceres_replay import ReplayCheckpointError

    root = tmp_path / "storage"
    ents = _entitlements()
    _seed_storage(root, ents)
    store = _make_store(ents)
    engine = _make_engine()
    app = create_app(environment={}, store=store)

    # 1. T starts, later-started T - 1 fails, then T successfully publishes.
    p0 = _publish(store, root, engine, as_of_utc=NOW - 5)
    assert _get_plan(app).status == "ok"

    engine_t = _make_engine()
    orig_run_t = engine_t.run_storage
    interleaved = {"done": False}

    def pause_t_fail_t_minus_1(*args, **kwargs):
        result = orig_run_t(*args, **kwargs)
        if kwargs.get("record_type") == "option-quote" and not interleaved["done"]:
            interleaved["done"] = True
            with pytest.raises(PlanEvidenceRefusal, match="evidence-contract-mismatch"):
                _publish(
                    store,
                    root,
                    engine,
                    as_of_utc=NOW - 1,
                    strike=Decimal("9999"),
                )
            # P0 must stay visible after the failed T - 1 attempt.
            assert _get_plan(app).status == "ok"
            assert _get_plan(app).correlation_id == p0.call.correlation_id
        return result

    engine_t.run_storage = pause_t_fail_t_minus_1  # type: ignore[method-assign]
    p_t = _publish(store, root, engine_t, as_of_utc=NOW)
    assert _get_plan(app).status == "ok"
    assert _get_plan(app).correlation_id == p_t.call.correlation_id

    # Same ordering from an empty store (no prior valid plan).
    empty_store = _make_store(ents)
    empty_app = create_app(environment={}, store=empty_store)
    engine_empty_t = _make_engine()
    orig_empty_t = engine_empty_t.run_storage
    interleaved_empty = {"done": False}

    def pause_empty_t_fail_t_minus_1(*args, **kwargs):
        result = orig_empty_t(*args, **kwargs)
        if (
            kwargs.get("record_type") == "option-quote"
            and not interleaved_empty["done"]
        ):
            interleaved_empty["done"] = True
            with pytest.raises(PlanEvidenceRefusal, match="evidence-contract-mismatch"):
                _publish(
                    empty_store,
                    root,
                    engine,
                    as_of_utc=NOW - 1,
                    strike=Decimal("9999"),
                )
        return result

    engine_empty_t.run_storage = pause_empty_t_fail_t_minus_1  # type: ignore[method-assign]
    _publish(empty_store, root, engine_empty_t, as_of_utc=NOW)
    assert _get_plan(empty_app).status == "ok"

    # 2. Non-invalidating failures leave valid plan visible:
    #    missing strike, empty alternate storage root, unrelated same-cutoff failure,
    #    and denied candidate permissions while store still authorizes the plan.
    with pytest.raises(PlanEvidenceRefusal, match="evidence-contract-mismatch"):
        _publish(store, root, engine, as_of_utc=NOW, strike=Decimal("9999"))
    assert _get_plan(app).status == "ok"

    empty_alt = tmp_path / "empty_alt"
    empty_alt.mkdir()
    with pytest.raises(ReplayCheckpointError):
        _publish(store, empty_alt, engine, as_of_utc=NOW)
    assert _get_plan(app).status == "ok"

    # Denied candidate permissions must NOT hide a plan the store still authorizes.
    denied_policy = _purpose_policy(ents, revoked_policies=(_LIVE_POLICY,))

    def fail_called(*_args, **_kwargs):
        pytest.fail("denied candidate reached replay")

    orig_run = engine.run_storage
    monkeypatch.setattr(engine, "run_storage", fail_called)
    with pytest.raises(PermissionError):
        _publish(
            store,
            root,
            engine,
            entitlements=ents,
            purpose_policy=denied_policy,
            as_of_utc=NOW,
        )
    monkeypatch.setattr(engine, "run_storage", orig_run)
    still_authorized = _get_plan(app)
    assert still_authorized.status == "ok"
    assert still_authorized.correlation_id == p_t.call.correlation_id

    # Unrelated same-cutoff failure (new rev=0 spot tick) leaves plan visible.
    injected_tick = {"done": False}

    def drift_new_tick(*args, **kwargs):
        result = orig_run(*args, **kwargs)
        if kwargs.get("record_type") == "option-quote" and not injected_tick["done"]:
            injected_tick["done"] = True
            spot_extra = _committed_record(
                make_index_level_body(
                    record_id="event:spot-unrelated",
                    revision=0,
                    level=str(_SPOT + Decimal("1")),
                ),
                source=_LIVE_SOURCE,
                record_type="index-level",
                canonical_symbol="SPX",
                entitlement_policy=_LIVE_POLICY,
                record_id="event:spot-unrelated",
                revision=0,
                event_time_utc=NOW - 9,
                available_time_utc=NOW - 1,
                sequence_number=2,
            )
            with ParquetSegmentStorage(root) as storage:
                storage.write_segment((spot_extra,), ents, NOW)
        return result

    engine.run_storage = drift_new_tick  # type: ignore[method-assign]
    with pytest.raises(PlanEvidenceRefusal, match="evidence-superseded"):
        _publish(store, root, engine, as_of_utc=NOW)
    engine.run_storage = orig_run  # type: ignore[method-assign]
    assert _get_plan(app).status == "ok"

    # 3. Actual revocation on the store hides the plan.
    revoked_store = _make_store(ents)
    revoked_app = create_app(environment={}, store=revoked_store)
    _publish(revoked_store, root, engine, as_of_utc=NOW)
    assert _get_plan(revoked_app).status == "ok"
    revoked_store._purpose_policy = _purpose_policy(
        ents, revoked_policies=(_LIVE_POLICY,)
    )
    with pytest.raises(PermissionError):
        _publish(revoked_store, root, engine, as_of_utc=NOW)
    revoked_resp = _get_plan(revoked_app)
    assert revoked_resp.status == "refused"
    assert revoked_resp.reason == "purpose-unauthorized"
    assert revoked_resp.plan is None

    # 4. Separate manual suppression does not advance _latest_published_plan_refresh_id
    #    and clears cleanly on the next valid publish.
    manual_store = _make_store(ents)
    manual_app = create_app(environment={}, store=manual_store)
    _publish(manual_store, root, engine, as_of_utc=NOW)
    pub_rid_before = manual_store._latest_published_plan_refresh_id
    assert manual_store.suppress_plan("operator-halt", as_of_utc=NOW) is True
    assert manual_store._latest_published_plan_refresh_id == pub_rid_before
    halted = _get_plan(manual_app)
    assert halted.status == "refused"
    assert halted.reason == "operator-halt"
    assert halted.plan is None
    _publish(manual_store, root, engine, as_of_utc=NOW)
    assert _get_plan(manual_app).status == "ok"
