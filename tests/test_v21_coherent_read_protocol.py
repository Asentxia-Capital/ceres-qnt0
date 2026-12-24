"""V2.1 Task 3 regression tests: exact, coherent, authorized v2 read protocol."""

from __future__ import annotations

import asyncio
import datetime as dt
import hashlib
import json
import math
import shutil
import socket
import subprocess
import threading
import time
from decimal import Decimal
from pathlib import Path

import httpx
import pytest
import uvicorn
import websockets
from p2_features_fixtures import (
    make_index_level_body,
    make_option_quote_body,
    make_rate_body,
    make_storage_record,
)

from ceres_bridge import (
    BridgeStore,
    LoopbackSessionConfig,
    PlanStreamSpec,
    SpxwPlanStreams,
    V2StreamReceiver,
    ViewEnvelope,
    build_spxw_view_bundle,
    create_app,
    publish_spxw_view_bundle,
)
from ceres_bridge.models import LadderQuote
from ceres_bridge.plan_evidence import (
    RATE_CONVENTION,
    PlanEvidenceRefusal,
    build_verified_plan_inputs,
    derive_spx_state_from_evidence,
)
from ceres_bridge.protocol_v2 import (
    ExactNanosecondStr,
    ExactRevisionStr,
    ViewSnapshotV2,
)
from ceres_bridge.snapshot import compose_spx_state
from ceres_bridge.store import V2Notice
from ceres_contracts import (
    DuckDBHistoryReader,
    EntitlementRegistry,
    ParquetSegmentStorage,
    ProviderEntitlement,
    ProviderTimestampContract,
    StorageLayout,
)
from ceres_contracts.contracts import MAX_INT64, Bar, PriceValue
from ceres_contracts.provider_governance import PurposeGrant, PurposePolicyExtension
from ceres_contracts.storage_contracts import value_body_digest
from ceres_features.price_structure import true_ranges
from ceres_guardian.models import WatchdogConfig, WatchdogObservation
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

_SECOND = 1_000_000_000
_BAR_NS = 300 * _SECOND
_RATE = Decimal("0.05")
_SPOT = Decimal("5000")
_STRIKE = Decimal("5000")
_LIVE_SOURCE = "synthetic-live"
_RATE_SOURCE = "synthetic-rates"
_LIVE_POLICY = "entitlement:synthetic-live"
_RATE_POLICY = "entitlement:synthetic-rates"
_CODE_VERSION = "a" * 40
_AUTH = ReplayCheckpointAuthenticator(
    hashlib.sha256(b"ceres-v21-task3-test-key").digest()
)
_SESSION_TOKEN = "s" * 40
_BOOTSTRAP_CODE = "b" * 40
_ORIGIN = "http://127.0.0.1:8765"
_JS_MAX_SAFE_INT = 2**53 - 1


def _ns(text: str) -> int:
    instant = dt.datetime.fromisoformat(text)
    delta = instant.astimezone(dt.UTC) - dt.datetime(1970, 1, 1, tzinfo=dt.UTC)
    return (delta.days * 86400 + delta.seconds) * _SECOND + delta.microseconds * 1000


NOW = _ns("2026-12-15T16:00:10+00:00")
OPENED = _ns("2026-12-15T14:30:00+00:00")
RTH_CLOSE = _ns("2026-12-15T21:00:00+00:00")


class _Clock:
    def __init__(self, value: int = NOW) -> None:
        self.value = value

    def __call__(self) -> int:
        return self.value


def _entitlements(
    *,
    live_expires_at_utc: int = RTH_CLOSE + 7 * 86400 * _SECOND,
    rate_expires_at_utc: int = RTH_CLOSE + 7 * 86400 * _SECOND,
) -> EntitlementRegistry:
    live = ProviderEntitlement.model_validate(
        {
            "schema_version": "1.0.0",
            "source": _LIVE_SOURCE,
            "entitlement_policy": _LIVE_POLICY,
            "data_classification": "normalized",
            "delivery_mode": "live",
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
            "evidence_refs": ("synthetic:v2-live",),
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
            "evidence_refs": ("synthetic:v2-rate",),
            "reviewed_at_utc": OPENED - 7 * 86400 * _SECOND,
            "expires_at_utc": rate_expires_at_utc,
        }
    )
    return EntitlementRegistry(schema_version="1.0.0", records=(live, rate))


def _purpose_policy(
    entitlements: EntitlementRegistry,
    *,
    grant_expires_at_utc: int | None = None,
    revoked_policies: tuple[str, ...] = (),
) -> PurposePolicyExtension:
    grants: list[PurposeGrant] = []
    for row in entitlements.records:
        exp = (
            row.expires_at_utc if grant_expires_at_utc is None else grant_expires_at_utc
        )
        for purpose, artifact in (
            ("derived_use", "derived"),
            ("local_compute", "normalized"),
        ):
            grants.append(
                PurposeGrant(
                    schema_version="2.1.0",
                    source=row.source,
                    entitlement_policy=row.entitlement_policy,
                    purpose=purpose,
                    artifact_classes=(artifact,),
                    decision="allowed",
                    verification_status="verified",
                    evidence_refs=row.evidence_refs,
                    reviewed_at_utc=row.reviewed_at_utc,
                    expires_at_utc=exp,
                )
            )
    return PurposePolicyExtension(
        schema_version="2.1.0",
        grants=tuple(grants),
        revoked_entitlement_policies=revoked_policies,
    )


def _timestamp_contract(source: str, record_type: str) -> ProviderTimestampContract:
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
            "strict_replay_eligible": True,
            "unknown_intraday_availability": "exclude-from-strict-replay",
            "verification_status": "owner-confirmed",
            "evidence_refs": ("synthetic:timestamp-contract",),
            "reviewed_at_utc": OPENED - 7 * 86400 * _SECOND,
            "expires_at_utc": RTH_CLOSE + 7 * 86400 * _SECOND,
        }
    )


def _streams() -> SpxwPlanStreams:
    return SpxwPlanStreams(
        option_quotes=PlanStreamSpec(
            source=_LIVE_SOURCE,
            record_type="option-quote",
            timestamp_contract=_timestamp_contract(_LIVE_SOURCE, "option-quote"),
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


def _recovery(dep_id: str, ts: int, wm: int, fp: str) -> RecoveryEvidence:
    return RecoveryEvidence(
        schema_version="1.0.0",
        dependency_id=dep_id,
        reconnect_time_utc=ts - 1,
        reconnect_evidence_refs=("fixture:reconnect",),
        baseline_kind="verified-backfill",
        baseline_verified=True,
        baseline_evidence_refs=("fixture:backfill",),
        reconciliation_complete=True,
        reconciliation_evidence_refs=("fixture:reconciliation",),
        reconciliation_fingerprint=compute_recovery_fingerprint(
            dep_id, "reconciliation", wm, fp
        ),
        observed_watermark=wm,
        expected_watermark=wm,
        watermark_evidence_refs=("fixture:watermark",),
        watermark_fingerprint=compute_recovery_fingerprint(dep_id, "watermark", wm, fp),
    )


def _sentinel_factory(context: ReplayEvaluationContext) -> SentinelEvaluationRequest:
    event = context.event
    available = event.available_time_utc
    obs = FeedObservation(
        schema_version="1.0.0",
        event_id=event.event_id,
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
        correction=False,
        supersedes_event_id=None,
        bid="10.00",
        ask="10.10",
        bid_size="2",
        ask_size="3",
        evidence_refs=("fixture:quote",),
    )
    feed_dep_id = f"dependency:feed-{event.canonical_symbol}-{event.source_symbol}"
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
        observations=(obs,),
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
    prev_ids = {h.dependency_id for h in context.previous_dependency_health}
    recovery = []
    if feed_dep_id not in prev_ids:
        recovery.append(
            _recovery(
                feed_dep_id,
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
        if session_dep_id not in prev_ids:
            recovery.append(
                _recovery(
                    session_dep_id,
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
            configuration_id="configuration:v2-bundle",
            required_dependencies=tuple(required),
            thresholds=SentinelThresholds(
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
            ),
            amber_certainty_multiplier="0.5",
        ),
        feed_signals=(feed,),
        session_signals=sessions,
        previous_health=(),
        recovery_evidence=tuple(recovery),
    )


def _quote_pair(valuation_ns: int) -> tuple[Decimal, Decimal, Decimal, Decimal]:
    registry = load_registry()
    found = resolve_spxw_zero_dte(registry, valuation_ns)
    assert isinstance(found, tuple)
    _, expiry = found
    tte = years_between_utc_ns(valuation_ns, expiry)
    discount = math.exp(-float(_RATE) * tte)
    forward = float(_SPOT) * math.exp(float(_RATE) * tte)
    call_solved = price_european(
        "call",
        forward=forward,
        strike=float(_STRIKE),
        discount_factor=discount,
        volatility=0.20,
        tte_years=tte,
    )
    put_solved = price_european(
        "put",
        forward=forward,
        strike=float(_STRIKE),
        discount_factor=discount,
        volatility=0.20,
        tte_years=tte,
    )
    assert call_solved.price is not None and put_solved.price is not None
    c_mid = exact_from_float(call_solved.price)
    p_mid = exact_from_float(put_solved.price)
    c_half = min(Decimal("0.20"), c_mid / Decimal("4"))
    p_half = min(Decimal("0.20"), p_mid / Decimal("4"))
    return c_mid - c_half, c_mid + c_half, p_mid - p_half, p_mid + p_half


def _price(val: Decimal) -> PriceValue:
    return PriceValue(
        schema_version="1.0.0",
        value=val,
        tick_size=Decimal("1"),
        multiplier=Decimal("1"),
        currency="USD",
    )


def _write_synthetic_silver(
    root: Path,
    ents: EntitlementRegistry,
    *,
    quote_time_utc: int = NOW - 10,
    seq_offset: int = 0,
    bar_count: int = 18,
    bid_shift: Decimal = Decimal("0"),
    corr_suffix: str = "1",
) -> None:
    registry = load_registry()
    found = resolve_spxw_zero_dte(registry, quote_time_utc)
    assert isinstance(found, tuple)
    day_iso = found[0].isoformat()
    c_bid, c_ask, p_bid, p_ask = _quote_pair(quote_time_utc)
    c_bid += bid_shift
    c_ask += bid_shift
    p_bid += bid_shift
    p_ask += bid_shift
    live_ent = ents.records[0]
    rate_ent = ents.records[1]
    avail = quote_time_utc + 3
    corr = f"corr:v2-{corr_suffix}"

    call_body = make_option_quote_body(
        record_id=f"event:call-{corr_suffix}",
        bid=str(c_bid),
        ask=str(c_ask),
        strike=str(_STRIKE),
        expiration_date=day_iso,
        option_right="call",
        canonical_symbol="SPXW",
    )
    put_body = make_option_quote_body(
        record_id=f"event:put-{corr_suffix}",
        bid=str(p_bid),
        ask=str(p_ask),
        strike=str(_STRIKE),
        expiration_date=day_iso,
        option_right="put",
        canonical_symbol="SPXW",
    )
    spot_body = make_index_level_body(
        record_id=f"event:spot-{corr_suffix}",
        level=str(_SPOT),
        canonical_symbol="SPX",
    )
    rate_body = make_rate_body(
        record_id=f"event:rate-{corr_suffix}",
        value=str(_RATE),
        convention=RATE_CONVENTION,
        canonical_symbol="USD",
    )

    def _rec(body, rtype, sym, ssym, src, pol, ev_ts, seq, avail_ts=None):
        raw = body.model_dump_json()
        return make_storage_record(
            source=src,
            record_type=rtype,
            record_id=body.bar_id if isinstance(body, Bar) else body.record_id,
            source_symbol=ssym,
            canonical_symbol=sym,
            correlation_id=corr,
            event_time_utc=ev_ts,
            available_time_utc=ev_ts + 2 if avail_ts is None else avail_ts,
            sequence_number=seq,
            entitlement_policy=pol,
        ).model_copy(
            update={"value_body_json": raw, "value_body_sha256": value_body_digest(raw)}
        )

    opt_recs = (
        _rec(
            call_body,
            "option-quote",
            "SPXW",
            "SPXW",
            _LIVE_SOURCE,
            _LIVE_POLICY,
            quote_time_utc,
            seq_offset + 1,
            quote_time_utc + 2,
        ),
        _rec(
            put_body,
            "option-quote",
            "SPXW",
            "SPXW",
            _LIVE_SOURCE,
            _LIVE_POLICY,
            quote_time_utc,
            seq_offset + 2,
            quote_time_utc + 3,
        ),
    )
    spot_recs = (
        _rec(
            spot_body,
            "index-level",
            "SPX",
            "SPX",
            _LIVE_SOURCE,
            _LIVE_POLICY,
            quote_time_utc,
            bar_count + seq_offset + 10,
        ),
    )
    rate_ts = OPENED - 86400 * _SECOND
    rate_recs = (
        _rec(
            rate_body,
            "rate",
            "USD",
            "USD",
            _RATE_SOURCE,
            _RATE_POLICY,
            rate_ts,
            seq_offset + 1,
        ),
    )
    bar_recs = []
    if seq_offset == 0:
        for index in range(bar_count):
            start = OPENED + index * _BAR_NS
            end = start + _BAR_NS
            low = Decimal("4992") + Decimal(index % 4)
            bar = Bar(
                schema_version="1.0.0",
                bar_id=f"bar:{index}",
                instrument_id="instrument:spx",
                start_time_utc=start,
                end_time_utc=end,
                event_time_utc=end,
                received_time_utc=end,
                available_time_utc=end + 2,
                open=_price(low + Decimal("2")),
                high=_price(low + Decimal("14")),
                low=_price(low),
                close=_price(low + Decimal("6")),
                volume=Decimal("1000"),
                source=_LIVE_SOURCE,
                sequence_number=index + 1,
            )
            bar_recs.append(
                _rec(
                    bar,
                    "bar",
                    "SPX",
                    "SPX",
                    _LIVE_SOURCE,
                    _LIVE_POLICY,
                    end,
                    index + 1,
                )
            )

    with ParquetSegmentStorage(root) as storage:
        storage.write_segment(opt_recs, ents, avail)
        storage.write_segment(spot_recs, ents, avail)
        if seq_offset == 0:
            storage.write_segment(rate_recs, ents, avail)
            storage.write_segment(tuple(bar_recs), ents, avail)
    assert live_ent.source == _LIVE_SOURCE and rate_ent.source == _RATE_SOURCE


def _make_engine(registry=None) -> ReplayEngine:
    return ReplayEngine(
        registry=load_registry() if registry is None else registry,
        code_version=_CODE_VERSION,
        checkpoint_authenticator=_AUTH,
    )


def _session(origin: str = _ORIGIN) -> LoopbackSessionConfig:
    return LoopbackSessionConfig(
        allowed_origin=origin,
        session_token=_SESSION_TOKEN,
        bootstrap_code=_BOOTSTRAP_CODE,
    )


def _make_store(
    clock: _Clock,
    ents: EntitlementRegistry | None = None,
    policy: PurposePolicyExtension | None = None,
    **kwargs,
) -> BridgeStore:
    effective_ents = _entitlements() if ents is None else ents
    effective_policy = _purpose_policy(effective_ents) if policy is None else policy
    store = BridgeStore(
        entitlements=effective_ents,
        purpose_policy=effective_policy,
        clock=clock,
        epoch="epoch:test-v2",
        **kwargs,
    )
    store.set_sentinel("GREEN")
    store.set_watchdog(
        WatchdogObservation(
            as_of_ts=clock(),
            monitoring_available=True,
            code_version=_CODE_VERSION,
            alert_id="watchdog:test-v2",
        ),
        WatchdogConfig(
            heartbeat_stale_after_ns=60 * _SECOND,
            heartbeat_dead_after_ns=120 * _SECOND,
            feed_stale_after_ns=60 * _SECOND,
        ),
    )
    store.set_registry(load_registry())
    return store


def _get_v2(
    app: object,
    *,
    headers: dict[str, str] | None = None,
    url: str = "/v2/view",
    base_url: str = _ORIGIN,
) -> httpx.Response:
    async def run() -> httpx.Response:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url=base_url) as client:
            return await client.get(url, headers=headers or {}, follow_redirects=False)

    return asyncio.run(run())


def _assert_no_unsafe_json_ints(node: object, path: str = "$") -> None:
    if isinstance(node, bool):
        return
    if isinstance(node, int):
        assert abs(node) <= _JS_MAX_SAFE_INT, f"unsafe JSON int at {path}: {node}"
    elif isinstance(node, dict):
        for k, v in node.items():
            _assert_no_unsafe_json_ints(v, f"{path}.{k}")
    elif isinstance(node, list):
        for i, v in enumerate(node):
            _assert_no_unsafe_json_ints(v, f"{path}[{i}]")


def test_producer_to_http_v2_bundle_coherent_and_exact_strings(tmp_path: Path) -> None:
    clock = _Clock(NOW)
    ents = _entitlements()
    policy = _purpose_policy(ents)
    root = tmp_path / "silver_v2"
    _write_synthetic_silver(root, ents)
    reader = DuckDBHistoryReader(StorageLayout(root))
    store = _make_store(clock, ents, policy)

    bundle = publish_spxw_view_bundle(
        store,
        reader=reader,
        replay_engine=_make_engine(),
        streams=_streams(),
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=NOW,
        right="call",
    )
    assert len(bundle.ladder.quotes) == 2
    assert {q.right for q in bundle.ladder.quotes} == {"call", "put"}

    app = create_app({}, store=store, v2_session=_session())
    resp = _get_v2(app, headers={"X-Ceres-Session": _SESSION_TOKEN})
    assert resp.status_code == 200
    assert resp.headers["cache-control"] == "no-store"
    raw = resp.json()
    _assert_no_unsafe_json_ints(raw)
    env = ViewEnvelope.model_validate(raw)
    assert env.kind == "snapshot"
    assert env.snapshot is not None
    snap = env.snapshot
    assert snap.epoch == "epoch:test-v2"
    assert snap.spx_state.status == "ok"
    assert snap.spxw_ladder.status == "ok"
    assert snap.spxw_plan.status == "ok"
    assert (
        snap.spx_state.generation
        == snap.spxw_ladder.generation
        == snap.spxw_plan.generation
        == snap.market_generation
    )
    assert snap.spxw_plan.provenance.status == "committed-storage"
    assert snap.spxw_plan.authorization.status == "authorized"
    assert snap.spxw_ladder.payload is not None
    assert len(snap.spxw_ladder.payload.rungs) == 2


def test_failed_bar_preparation_preserves_snapshot_and_replay_progress(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from copy import deepcopy

    from ceres_bridge import store as bridge_store
    from ceres_features.models import FeatureIntegrityError

    clock = _Clock(NOW)
    ents = _entitlements()
    policy = _purpose_policy(ents)
    root = tmp_path / "atomic-bars"
    _write_synthetic_silver(root, ents)
    reader = DuckDBHistoryReader(StorageLayout(root))
    store = _make_store(clock, ents, policy)
    bundle = build_spxw_view_bundle(
        reader=reader,
        replay_engine=_make_engine(),
        streams=_streams(),
        entitlements=ents,
        purpose_policy=policy,
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=NOW,
        right="call",
        clock=clock,
    )
    fields = (
        "_plan_revision_session",
        "_plan_revisions",
        "_plan_stream_sequences",
        "_latest_published_plan_as_of_utc",
        "_latest_published_plan_refresh_id",
    )
    before = {name: deepcopy(getattr(store, name)) for name in fields}
    snapshot = store._snapshot

    def refuse(*args, **kwargs):
        raise FeatureIntegrityError("synthetic bar validation failure")

    monkeypatch.setattr(bridge_store, "_published_bars_from_observations", refuse)
    with pytest.raises(FeatureIntegrityError, match="bar validation failure"):
        store.publish_view_bundle(
            bundle.evidence,
            reader=reader,
            as_of_utc=NOW,
            stream_windows=bundle.stream_windows,
        )
    assert store._snapshot is snapshot
    assert {name: getattr(store, name) for name in fields} == before


def test_mandatory_four_stream_storage_check_on_bundle_publish(tmp_path: Path) -> None:
    clock = _Clock(NOW)
    ents = _entitlements()
    policy = _purpose_policy(ents)
    root = tmp_path / "silver_mand"
    _write_synthetic_silver(root, ents)
    reader = DuckDBHistoryReader(StorageLayout(root))
    store = _make_store(clock, ents, policy)

    bundle = build_spxw_view_bundle(
        reader=reader,
        replay_engine=_make_engine(),
        streams=_streams(),
        entitlements=ents,
        purpose_policy=policy,
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=NOW,
        right="call",
        clock=clock,
    )
    # Missing stream_windows
    with pytest.raises(PlanEvidenceRefusal, match="provenance-unverified"):
        store.publish_view_bundle(
            bundle.evidence,
            reader=reader,
            as_of_utc=NOW,
            stream_windows=None,
            frame=bundle.frame,
            frame_sources=bundle.frame_sources,
            ladder=bundle.ladder,
            ladder_sources=bundle.ladder_sources,
        )
    # Incomplete 3-stream stream_windows
    with pytest.raises(PlanEvidenceRefusal, match="provenance-unverified"):
        store.publish_view_bundle(
            bundle.evidence,
            reader=reader,
            as_of_utc=NOW,
            stream_windows=bundle.stream_windows[:3],
            frame=bundle.frame,
            frame_sources=bundle.frame_sources,
            ladder=bundle.ladder,
            ladder_sources=bundle.ladder_sources,
        )
    # Missing reader
    with pytest.raises(PlanEvidenceRefusal, match="provenance-unverified"):
        store.publish_view_bundle(
            bundle.evidence,
            reader=None,
            as_of_utc=NOW,
            stream_windows=bundle.stream_windows,
        )
    # Drifted manifest fingerprint
    bad_win = (
        bundle.stream_windows[0].__class__(
            source=bundle.stream_windows[0].source,
            record_type=bundle.stream_windows[0].record_type,
            available_from_utc=bundle.stream_windows[0].available_from_utc,
            available_to_utc=bundle.stream_windows[0].available_to_utc,
            manifest_sha256="0" * 64,
        ),
        *bundle.stream_windows[1:],
    )
    with pytest.raises(PlanEvidenceRefusal, match="evidence-superseded"):
        store.publish_view_bundle(
            bundle.evidence,
            reader=reader,
            as_of_utc=NOW,
            stream_windows=bad_win,
        )
    assert store.market_generation == 0


def test_swapped_bars_quotes_and_extra_strike_refused(tmp_path: Path) -> None:
    clock = _Clock(NOW)
    ents = _entitlements()
    policy = _purpose_policy(ents)
    root = tmp_path / "silver_swap"
    _write_synthetic_silver(root, ents)
    reader = DuckDBHistoryReader(StorageLayout(root))
    store = _make_store(clock, ents, policy)

    bundle = build_spxw_view_bundle(
        reader=reader,
        replay_engine=_make_engine(),
        streams=_streams(),
        entitlements=ents,
        purpose_policy=policy,
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=NOW,
        right="call",
        clock=clock,
    )
    # Swap interior bar high/low keeping timestamps, spot/close, and ORB identical.
    verified = build_verified_plan_inputs(
        bundle.evidence, load_registry(), NOW, clock=clock
    )
    orig_bars = tuple(b.body for b in bundle.evidence.bars)
    assert all(isinstance(b, Bar) for b in orig_bars)
    assert len(true_ranges(orig_bars)) > 0
    # Alter interior bar high/low so timestamps and spot match but ATR/levels differ.
    mid_idx = len(orig_bars) // 2
    alt_bars = tuple(
        bar.model_copy(
            update={
                "high": _price(bar.high.value + Decimal("10")),
                "low": _price(bar.low.value - Decimal("10")),
            }
        )
        if i == mid_idx
        else bar
        for i, bar in enumerate(orig_bars)
    )
    alt_frame = compose_spx_state(
        bars=alt_bars,
        as_of_utc=NOW,
        source_time_utc=verified.source_time_utc,
        correlation_id=verified.correlation_id,
        sentinel="GREEN",
        spx_price=verified.spot,
        price_origin="live-alerting-only",
    )
    assert alt_frame.as_of_utc == bundle.frame.as_of_utc
    assert alt_frame.source_time_utc == bundle.frame.source_time_utc
    assert alt_frame.spx_price == bundle.frame.spx_price
    assert alt_frame != bundle.frame
    with pytest.raises(PlanEvidenceRefusal, match="provenance-unverified"):
        store.publish_view_bundle(
            bundle.evidence,
            reader=reader,
            as_of_utc=NOW,
            stream_windows=bundle.stream_windows,
            frame=alt_frame,
            frame_sources=bundle.frame_sources,
            ladder=bundle.ladder,
            ladder_sources=bundle.ladder_sources,
        )

    # Swap ladder quote bid/ask keeping identical midpoint, strike, and timestamps.
    q0, q1 = bundle.ladder.quotes
    swapped_q0 = q0.model_copy(
        update={"bid": q0.bid - Decimal("0.01"), "ask": q0.ask + Decimal("0.01")}
    )
    assert (swapped_q0.bid + swapped_q0.ask) == (q0.bid + q0.ask)
    swapped_ladder = bundle.ladder.model_copy(update={"quotes": (swapped_q0, q1)})
    with pytest.raises(PlanEvidenceRefusal, match="provenance-unverified"):
        store.publish_view_bundle(
            bundle.evidence,
            reader=reader,
            as_of_utc=NOW,
            stream_windows=bundle.stream_windows,
            frame=bundle.frame,
            frame_sources=bundle.frame_sources,
            ladder=swapped_ladder,
            ladder_sources=bundle.ladder_sources,
        )

    # Append an unbound extra strike.
    extra_q = LadderQuote(
        right="call",
        strike=Decimal("5050"),
        bid=q0.bid,
        ask=q0.ask,
        source_time_utc=q0.source_time_utc,
    )
    extra_ladder = bundle.ladder.model_copy(update={"quotes": (q0, q1, extra_q)})
    with pytest.raises(PlanEvidenceRefusal, match="provenance-unverified"):
        store.publish_view_bundle(
            bundle.evidence,
            reader=reader,
            as_of_utc=NOW,
            stream_windows=bundle.stream_windows,
            frame=bundle.frame,
            frame_sources=bundle.frame_sources,
            ladder=extra_ladder,
            ladder_sources=bundle.ladder_sources,
        )
    # Sanity check: canonical bundle succeeds.
    frame_check, _ = derive_spx_state_from_evidence(
        bundle.evidence, verified, registry=load_registry(), as_of_utc=NOW
    )
    assert frame_check == bundle.frame
    opening = tuple(item.body for item in bundle.evidence.bars[:3])
    assert frame_check.levels.orb_high == max(bar.high.value for bar in opening)
    assert frame_check.levels.orb_low == min(bar.low.value for bar in opening)
    assert frame_check.levels.orb_width == (
        frame_check.levels.orb_high - frame_check.levels.orb_low
    )
    assert frame_check.breakout_state in {0, 1, 2, 3}
    # Today's admitted stream cannot establish complete prior sessions.
    assert frame_check.levels.prior_day is None
    assert frame_check.levels.noise_upper is None
    assert frame_check.levels.noise_lower is None
    assert store.market_generation == 0


def test_older_bundle_cannot_overwrite_newer_unbundled_write(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ceres_bridge import store as bridge_store

    clock = _Clock(NOW)
    ents = _entitlements()
    policy = _purpose_policy(ents)
    root = tmp_path / "silver_race"
    _write_synthetic_silver(root, ents)
    reader = DuckDBHistoryReader(StorageLayout(root))
    store = _make_store(clock, ents, policy)

    bundle = build_spxw_view_bundle(
        reader=reader,
        replay_engine=_make_engine(),
        streams=_streams(),
        entitlements=ents,
        purpose_policy=policy,
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=NOW,
        right="call",
        clock=clock,
    )
    orig_build = bridge_store.build_spxw_intraday_plan
    newer_frame = bundle.frame.model_copy(update={"correlation_id": "corr:newer-write"})
    injected = {"done": False}

    def build_then_unbundled_write(*args, **kwargs):
        res = orig_build(*args, **kwargs)
        if not injected["done"]:
            injected["done"] = True
            store.publish_frame(newer_frame, sources=bundle.frame_sources)
        return res

    monkeypatch.setattr(
        bridge_store, "build_spxw_intraday_plan", build_then_unbundled_write
    )
    with pytest.raises(PlanEvidenceRefusal, match="evidence-superseded"):
        store.publish_view_bundle(
            bundle.evidence,
            reader=reader,
            as_of_utc=NOW,
            stream_windows=bundle.stream_windows,
            frame=bundle.frame,
            frame_sources=bundle.frame_sources,
            ladder=bundle.ladder,
            ladder_sources=bundle.ladder_sources,
        )
    env = store.view_snapshot_v2()
    assert env.snapshot is not None
    assert env.snapshot.spx_state.status == "ok"
    assert env.snapshot.spx_state.payload is not None
    assert env.snapshot.spx_state.payload.correlation_id == "corr:newer-write"
    assert env.snapshot.spxw_plan.status == "unavailable"

    # Newer unbundled set_ladder prevents an older bundle from overwriting it.
    newer_ladder = bundle.ladder.model_copy(
        update={"correlation_id": "corr:newer-ladder"}
    )
    ladder_injected = {"done": False}

    def build_then_ladder_write(*args, **kwargs):
        res = orig_build(*args, **kwargs)
        if not ladder_injected["done"]:
            ladder_injected["done"] = True
            store.set_ladder(newer_ladder, sources=bundle.frame_sources)
        return res

    monkeypatch.setattr(
        bridge_store, "build_spxw_intraday_plan", build_then_ladder_write
    )
    with pytest.raises(PlanEvidenceRefusal, match="evidence-superseded"):
        store.publish_view_bundle(
            bundle.evidence,
            reader=reader,
            as_of_utc=NOW,
            stream_windows=bundle.stream_windows,
            frame=bundle.frame,
            frame_sources=bundle.frame_sources,
            ladder=bundle.ladder,
            ladder_sources=bundle.ladder_sources,
        )
    env2 = store.view_snapshot_v2()
    assert env2.snapshot is not None
    assert env2.snapshot.spxw_ladder.status == "ok"
    assert env2.snapshot.spxw_ladder.payload is not None
    assert env2.snapshot.spxw_plan.status == "unavailable"
    assert store._snapshot.ladder is not None
    assert store._snapshot.ladder.payload.correlation_id == "corr:newer-ladder"


def test_old_plan_storage_probe_cannot_suppress_replacement_plan(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = _Clock(NOW)
    ents = _entitlements()
    policy = _purpose_policy(ents)
    root1 = tmp_path / "silver_p1"
    root2 = tmp_path / "silver_p2"
    _write_synthetic_silver(root1, ents, corr_suffix="p1")
    _write_synthetic_silver(root2, ents, seq_offset=0, corr_suffix="p2")
    reader1 = DuckDBHistoryReader(StorageLayout(root1))
    reader2 = DuckDBHistoryReader(StorageLayout(root2))
    store = _make_store(clock, ents, policy, storage_probe_interval_ns=0)

    publish_spxw_view_bundle(
        store,
        reader=reader1,
        replay_engine=_make_engine(),
        streams=_streams(),
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=NOW,
        right="call",
    )
    entered = threading.Event()
    release = threading.Event()
    orig_verify = DuckDBHistoryReader.verify_committed_records

    def slow_corrupt_verify(self, *args, **kwargs):
        if self is reader1 and not entered.is_set():
            entered.set()
            assert release.wait(timeout=5.0)
            return "provenance-unverified"
        return orig_verify(self, *args, **kwargs)

    monkeypatch.setattr(
        DuckDBHistoryReader, "verify_committed_records", slow_corrupt_verify
    )
    t = threading.Thread(target=store.probe_active_plan_storage)
    t.start()
    assert entered.wait(timeout=5.0)

    publish_spxw_view_bundle(
        store,
        reader=reader2,
        replay_engine=_make_engine(),
        streams=_streams(),
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=NOW,
        right="call",
    )
    release.set()
    t.join(timeout=5.0)

    env = store.view_snapshot_v2()
    assert env.snapshot is not None
    assert env.snapshot.spxw_plan.status == "ok"
    assert store.plan().status == "ok"


def test_commit_time_policy_and_registry_change_aborts_bundle(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ceres_bridge import store as bridge_store

    clock = _Clock(NOW)
    ents = _entitlements()
    policy = _purpose_policy(ents)
    root = tmp_path / "silver_pol"
    _write_synthetic_silver(root, ents)
    reader = DuckDBHistoryReader(StorageLayout(root))
    store = _make_store(clock, ents, policy)
    bundle = build_spxw_view_bundle(
        reader=reader,
        replay_engine=_make_engine(),
        streams=_streams(),
        entitlements=ents,
        purpose_policy=policy,
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=NOW,
        right="call",
        clock=clock,
    )
    orig_build = bridge_store.build_spxw_intraday_plan

    def build_then_revoke(*args, **kwargs):
        res = orig_build(*args, **kwargs)
        store.set_purpose_policy(
            _purpose_policy(ents, revoked_policies=(_LIVE_POLICY,))
        )
        return res

    monkeypatch.setattr(bridge_store, "build_spxw_intraday_plan", build_then_revoke)
    with pytest.raises(PermissionError):
        store.publish_view_bundle(
            bundle.evidence,
            reader=reader,
            as_of_utc=NOW,
            stream_windows=bundle.stream_windows,
        )
    assert store.market_generation == 0

    # Concurrent set_registry during bundle build aborts without advancing gen.
    store.set_purpose_policy(policy)
    reg_fired = {"done": False}

    def build_then_swap_registry(*args, **kwargs):
        res = orig_build(*args, **kwargs)
        if not reg_fired["done"]:
            reg_fired["done"] = True
            store.set_registry(load_registry())
        return res

    monkeypatch.setattr(
        bridge_store, "build_spxw_intraday_plan", build_then_swap_registry
    )
    with pytest.raises(PlanEvidenceRefusal, match="evidence-superseded"):
        store.publish_view_bundle(
            bundle.evidence,
            reader=reader,
            as_of_utc=NOW,
            stream_windows=bundle.stream_windows,
        )
    assert store.market_generation == 0


def test_paused_writer_and_mid_read_write_return_coherent_or_503(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ceres_bridge import store as bridge_store

    clock = _Clock(NOW)
    ents = _entitlements()
    policy = _purpose_policy(ents)
    root = tmp_path / "silver_pause"
    _write_synthetic_silver(root, ents)
    reader = DuckDBHistoryReader(StorageLayout(root))
    store = _make_store(clock, ents, policy)

    bundle = publish_spxw_view_bundle(
        store,
        reader=reader,
        replay_engine=_make_engine(),
        streams=_streams(),
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=NOW,
        right="call",
    )
    app = create_app({}, store=store, v2_session=_session())

    # Paused writer after publish_frame: older ladder & plan withheld.
    store.publish_frame(bundle.frame, sources=bundle.frame_sources)
    paused = _get_v2(app, headers={"X-Ceres-Session": _SESSION_TOKEN})
    assert paused.status_code == 200
    paused_env = ViewEnvelope.model_validate(paused.json())
    assert paused_env.snapshot is not None
    assert paused_env.snapshot.spx_state.status == "ok"
    assert paused_env.snapshot.spxw_ladder.reason == "generation-mismatch"
    assert paused_env.snapshot.spxw_ladder.payload is None
    assert paused_env.snapshot.spxw_plan.reason == "generation-mismatch"
    assert paused_env.snapshot.spxw_plan.payload is None

    # Restore atomically via bundle.
    publish_spxw_view_bundle(
        store,
        reader=reader,
        replay_engine=_make_engine(),
        streams=_streams(),
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=NOW,
        right="call",
    )

    # Symmetric paused writer: set_plan_evidence advances gen while spx_state lags.
    store.set_plan_evidence(
        bundle.evidence,
        reader=reader,
        as_of_utc=NOW,
        stream_windows=bundle.stream_windows,
    )
    sym_paused = _get_v2(app, headers={"X-Ceres-Session": _SESSION_TOKEN})
    assert sym_paused.status_code == 200
    sym_env = ViewEnvelope.model_validate(sym_paused.json())
    assert sym_env.snapshot is not None
    assert sym_env.snapshot.spxw_plan.status == "ok"
    assert sym_env.snapshot.spx_state.reason == "generation-mismatch"
    assert sym_env.snapshot.spx_state.payload is None
    assert sym_env.snapshot.spxw_ladder.reason == "generation-mismatch"
    assert sym_env.snapshot.spxw_ladder.payload is None

    # Restore atomically again before testing mid-read concurrent write.
    publish_spxw_view_bundle(
        store,
        reader=reader,
        replay_engine=_make_engine(),
        streams=_streams(),
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=NOW,
        right="call",
    )

    # Forced write during active read: HTTP 503 + Cache-Control: no-store.
    orig_build = bridge_store.build_spxw_intraday_plan
    fired = {"done": False}

    def build_then_red(*args, **kwargs):
        res = orig_build(*args, **kwargs)
        if not fired["done"]:
            fired["done"] = True
            store.set_sentinel("RED")
        return res

    monkeypatch.setattr(bridge_store, "build_spxw_intraday_plan", build_then_red)
    torn = _get_v2(app, headers={"X-Ceres-Session": _SESSION_TOKEN})
    assert torn.status_code == 503
    assert torn.headers["cache-control"] == "no-store"
    torn_env = ViewEnvelope.model_validate(torn.json())
    assert torn_env.kind == "resnapshot_required"
    assert torn_env.reason == "snapshot-inconsistent"
    assert torn_env.snapshot is None

    monkeypatch.setattr(bridge_store, "build_spxw_intraday_plan", orig_build)
    recovered = _get_v2(app, headers={"X-Ceres-Session": _SESSION_TOKEN})
    assert recovered.status_code == 200
    rec_env = ViewEnvelope.model_validate(recovered.json())
    assert rec_env.snapshot is not None
    assert rec_env.snapshot.health.sentinel == "RED"
    assert rec_env.snapshot.spxw_plan.reason == "sentinel-not-green"


def test_admit_v2_envelope_and_queue_preemption_prevent_stale_restoration(
    tmp_path: Path,
) -> None:
    clock = _Clock(NOW)
    ents = _entitlements()
    policy = _purpose_policy(ents)
    root = tmp_path / "silver_preempt"
    _write_synthetic_silver(root, ents)
    reader = DuckDBHistoryReader(StorageLayout(root))
    store = _make_store(clock, ents, policy, v2_max_queue=2)

    publish_spxw_view_bundle(
        store,
        reader=reader,
        replay_engine=_make_engine(),
        streams=_streams(),
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=NOW,
        right="call",
    )
    stale_env = store.view_snapshot_v2()
    ent_id, pol_id = store.current_policy_identity()
    sub = store.subscribe_v2()
    # Queue an older snapshot notice, then trip RED.
    store.set_sentinel("GREEN")
    store.set_sentinel("RED")
    notice = store.wait_v2_notice(sub, timeout=0.1)
    assert notice is not None and notice.kind == "invalidation"
    assert notice.reason == "sentinel-not-green"
    assert (
        store.admit_v2_envelope(
            stale_env,
            last_sent_revision=0,
            expected_entitlements=ent_id,
            expected_policy=pol_id,
        )
        is False
    )
    store.unsubscribe_v2(sub)


def test_shared_storage_probe_and_overdue_ceiling(tmp_path: Path) -> None:
    clock = _Clock(NOW)
    ents = _entitlements()
    policy = _purpose_policy(ents)
    root = tmp_path / "silver_probe"
    _write_synthetic_silver(root, ents)
    reader = DuckDBHistoryReader(StorageLayout(root))
    store = _make_store(
        clock,
        ents,
        policy,
        storage_probe_interval_ns=1_000_000_000,
        max_storage_probe_age_ns=5_000_000_000,
    )
    publish_spxw_view_bundle(
        store,
        reader=reader,
        replay_engine=_make_engine(),
        streams=_streams(),
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=NOW,
        right="call",
    )
    calls = {"n": 0}
    orig_verify = reader.verify_committed_records

    def count_verify(*args, **kwargs):
        calls["n"] += 1
        return orig_verify(*args, **kwargs)

    reader.verify_committed_records = count_verify  # type: ignore[method-assign]
    assert store.probe_active_plan_storage() is None
    assert store.probe_active_plan_storage() is None
    assert calls["n"] == 1  # shared cache inside 1s interval

    # Overdue in-flight probe reports storage-probe-delayed.
    store._storage_probe_in_flight = True
    store._storage_probe_started_ns = NOW - 6 * _SECOND
    assert store.probe_active_plan_storage() == "storage-probe-delayed"
    store._storage_probe_in_flight = False
    store._storage_probe_started_ns = None

    # Corrupt segment on disk and advance clock past probe interval.
    clock.value = NOW + 2 * _SECOND
    sorted(root.rglob("*.parquet"))[0].write_bytes(b"corrupt")
    assert store.probe_active_plan_storage() == "provenance-unverified"
    corrupt_snap = store.view_snapshot_v2().snapshot
    assert corrupt_snap is not None
    assert corrupt_snap.spxw_plan.reason == "provenance-unverified"
    assert corrupt_snap.spx_state.status == "refused"
    assert corrupt_snap.spx_state.reason == "generation-mismatch"
    assert corrupt_snap.spxw_ladder.status == "abstain"
    assert corrupt_snap.spxw_ladder.reason == "generation-mismatch"


def test_exact_nanosecond_and_revision_round_trip_with_bigint() -> None:
    from pydantic import TypeAdapter

    ns_adapter = TypeAdapter(ExactNanosecondStr)
    rev_adapter = TypeAdapter(ExactRevisionStr)
    for val in (0, 2**53, 2**53 + 1, NOW, MAX_INT64):
        encoded = json.dumps({"ts": ns_adapter.dump_python(val, mode="json")})
        parsed = json.loads(encoded)
        assert isinstance(parsed["ts"], str)
        assert int(parsed["ts"]) == val
        assert ns_adapter.validate_python(parsed["ts"]) == str(val)
    assert rev_adapter.validate_python(2**60) == str(2**60)
    with pytest.raises(ValueError):
        ns_adapter.validate_python(True)
    with pytest.raises(ValueError):
        ns_adapter.validate_python(MAX_INT64 + 1)

    node = shutil.which("node")
    if node is not None:
        script = (
            f'const x = JSON.parse(\'{{"ts":"{MAX_INT64}"}}\');'
            f"if (BigInt(x.ts) !== {MAX_INT64}n) process.exit(1);"
        )
        subprocess.run([node, "-e", script], check=True)


def test_browser_cookie_launch_exact_origin_and_ws_e2e(tmp_path: Path) -> None:
    clock = _Clock(NOW)
    ents = _entitlements()
    policy = _purpose_policy(ents)
    root = tmp_path / "silver_e2e"
    _write_synthetic_silver(root, ents)
    reader = DuckDBHistoryReader(StorageLayout(root))
    store = _make_store(clock, ents, policy, v2_max_queue=4)
    publish_spxw_view_bundle(
        store,
        reader=reader,
        replay_engine=_make_engine(),
        streams=_streams(),
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=NOW,
        right="call",
    )

    # Unconfigured v2_session fails closed (403) while /v1/* still works.
    no_auth_app = create_app({}, store=store)
    assert _get_v2(no_auth_app).status_code == 403
    assert _get_v2(no_auth_app, url="/v1/health").status_code == 200

    # Bind real ephemeral loopback port for end-to-end cookie + WS test.
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    origin = f"http://127.0.0.1:{port}"
    session = _session(origin=origin)
    app = create_app({}, store=store, v2_session=session, v2_recheck_interval_s=0.05)

    config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error")
    server = uvicorn.Server(config)
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    try:
        deadline = time.monotonic() + 5.0
        while not server.started and time.monotonic() < deadline:
            time.sleep(0.02)
        assert server.started

        async def run_browser_flow() -> None:
            async with httpx.AsyncClient(base_url=origin) as client:
                # Unauthenticated /v2/view rejected.
                assert (await client.get("/v2/view")).status_code == 403
                # Query-string token rejected.
                assert (
                    await client.get(f"/v2/view?token={_SESSION_TOKEN}")
                ).status_code == 403
                # Browser launch mints HttpOnly SameSite=Strict cookie.
                launch = await client.get(
                    f"/v2/session/launch?code={_BOOTSTRAP_CODE}",
                    follow_redirects=False,
                )
                assert launch.status_code == 303
                set_cookie = launch.headers["set-cookie"]
                assert "HttpOnly" in set_cookie
                assert "SameSite=Strict" in set_cookie
                assert "Path=/v2" in set_cookie
                # Single-use bootstrap code cannot be replayed.
                replay = await client.get(
                    f"/v2/session/launch?code={_BOOTSTRAP_CODE}",
                    follow_redirects=False,
                )
                assert replay.status_code == 403
                cookie_pair = set_cookie.split(";", 1)[0]

                # Cookie-only GET /v2/view succeeds.
                view = await client.get("/v2/view", headers={"Cookie": cookie_pair})
                assert view.status_code == 200
                env = ViewEnvelope.model_validate(view.json())
                assert env.snapshot is not None
                assert isinstance(env.snapshot, ViewSnapshotV2)

                # Mismatched Origin and Host rejected on GET /v2/view.
                assert (
                    await client.get(
                        "/v2/view",
                        headers={
                            "Cookie": cookie_pair,
                            "Origin": f"http://localhost:{port}",
                        },
                    )
                ).status_code == 403
                assert (
                    await client.get(
                        "/v2/view",
                        headers={
                            "Cookie": cookie_pair,
                            "Host": f"localhost:{port}",
                        },
                    )
                ).status_code == 403

                # Missing Origin rejected on WebSocket.
                with pytest.raises(
                    (websockets.InvalidStatus, websockets.ConnectionClosed)
                ):
                    async with websockets.connect(
                        f"ws://127.0.0.1:{port}/v2/stream",
                        origin=None,
                        additional_headers={"Cookie": cookie_pair},
                    ):
                        pass

                # Wrong Origin rejected on WebSocket.
                with pytest.raises(
                    (websockets.InvalidStatus, websockets.ConnectionClosed)
                ):
                    async with websockets.connect(
                        f"ws://127.0.0.1:{port}/v2/stream",
                        origin=f"http://localhost:{port}",
                        additional_headers={"Cookie": cookie_pair},
                    ):
                        pass

                # Exact Origin + Cookie succeeds and receives live RED invalidation.
                async with websockets.connect(
                    f"ws://127.0.0.1:{port}/v2/stream",
                    origin=origin,
                    additional_headers={"Cookie": cookie_pair},
                ) as ws:
                    initial = ViewEnvelope.model_validate_json(
                        await asyncio.wait_for(ws.recv(), timeout=3.0)
                    )
                    assert initial.kind == "snapshot"
                    store.set_sentinel("RED")
                    inv = ViewEnvelope.model_validate_json(
                        await asyncio.wait_for(ws.recv(), timeout=3.0)
                    )
                    assert inv.kind == "invalidation"
                    assert inv.delta is not None and inv.delta.invalidate_all is True
                    assert inv.reason == "sentinel-not-green"

                # Reconnect with stale epoch triggers resnapshot_required.
                async with websockets.connect(
                    f"ws://127.0.0.1:{port}/v2/stream?epoch=epoch:old",
                    origin=origin,
                    additional_headers={"Cookie": cookie_pair},
                ) as ws:
                    gap = ViewEnvelope.model_validate_json(
                        await asyncio.wait_for(ws.recv(), timeout=3.0)
                    )
                    assert gap.kind == "resnapshot_required"
                    assert gap.reason == "epoch-changed"
                    snap_after = ViewEnvelope.model_validate_json(
                        await asyncio.wait_for(ws.recv(), timeout=3.0)
                    )
                    assert snap_after.kind == "snapshot"

        asyncio.run(run_browser_flow())
    finally:
        server.should_exit = True
        thread.join(timeout=5.0)


def test_expires_at_utc_minimum_and_silent_ws_expiry_and_revocation(
    tmp_path: Path,
) -> None:
    clock = _Clock(NOW)
    ents = _entitlements()
    tight_grant_exp = NOW + 3 * _SECOND
    base_policy = _purpose_policy(ents)
    # Add a tighter matching derived_use grant (most-restrictive grant wins).
    tight_grant = PurposeGrant(
        schema_version="2.1.0",
        source=_LIVE_SOURCE,
        entitlement_policy=_LIVE_POLICY,
        purpose="derived_use",
        artifact_classes=("derived",),
        decision="allowed",
        verification_status="verified",
        evidence_refs=("synthetic:v2-live-tight",),
        reviewed_at_utc=OPENED - 86400 * _SECOND,
        expires_at_utc=tight_grant_exp,
    )
    policy = PurposePolicyExtension(
        schema_version="2.1.0",
        grants=(*base_policy.grants, tight_grant),
    )
    root = tmp_path / "silver_expiry"
    _write_synthetic_silver(root, ents)
    reader = DuckDBHistoryReader(StorageLayout(root))
    store = _make_store(clock, ents, policy)
    publish_spxw_view_bundle(
        store,
        reader=reader,
        replay_engine=_make_engine(),
        streams=_streams(),
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=NOW,
        right="call",
    )

    # Tighter grant (NOW + 3s) beats freshness (+15s), rate (+7d), RTH, and ent.
    snap = store.view_snapshot_v2().snapshot
    assert snap is not None
    assert snap.expires_at_utc is not None
    assert int(snap.expires_at_utc) == tight_grant_exp

    # Entitlement expiry tighter than grant also wins.
    tight_ent_exp = NOW + 2 * _SECOND
    tight_ents = _entitlements(live_expires_at_utc=tight_ent_exp)
    store.set_entitlements(tight_ents)
    snap2 = store.view_snapshot_v2().snapshot
    assert snap2 is not None
    assert snap2.expires_at_utc is not None
    assert int(snap2.expires_at_utc) == tight_ent_exp

    # Restore tighter grant = NOW + 3s for silent-feed WS expiry check.
    store.set_entitlements(ents)
    store.set_purpose_policy(policy)

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    origin = f"http://127.0.0.1:{port}"
    app = create_app(
        {},
        store=store,
        v2_session=_session(origin=origin),
        v2_recheck_interval_s=0.05,
    )
    server = uvicorn.Server(
        uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error")
    )
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    try:
        deadline = time.monotonic() + 5.0
        while not server.started and time.monotonic() < deadline:
            time.sleep(0.02)
        assert server.started

        async def run_silent_checks() -> None:
            headers = {"X-Ceres-Session": _SESSION_TOKEN}
            # 1. Silent-feed expiry with NO market tick.
            async with websockets.connect(
                f"ws://127.0.0.1:{port}/v2/stream",
                origin=origin,
                additional_headers=headers,
            ) as ws:
                initial = ViewEnvelope.model_validate_json(
                    await asyncio.wait_for(ws.recv(), timeout=3.0)
                )
                assert initial.kind == "snapshot"
                clock.value = tight_grant_exp
                expired = ViewEnvelope.model_validate_json(
                    await asyncio.wait_for(ws.recv(), timeout=3.0)
                )
                assert expired.kind == "expired"
                assert expired.reason == "view-expired"

            # 2. Silent policy revocation with NO market tick.
            clock.value = NOW
            async with websockets.connect(
                f"ws://127.0.0.1:{port}/v2/stream",
                origin=origin,
                additional_headers=headers,
            ) as ws:
                initial = ViewEnvelope.model_validate_json(
                    await asyncio.wait_for(ws.recv(), timeout=3.0)
                )
                assert initial.kind == "snapshot"
                store.set_purpose_policy(
                    _purpose_policy(ents, revoked_policies=(_LIVE_POLICY,))
                )
                inv = ViewEnvelope.model_validate_json(
                    await asyncio.wait_for(ws.recv(), timeout=3.0)
                )
                assert inv.kind == "invalidation"
                assert inv.reason == "purpose-unauthorized"

        asyncio.run(run_silent_checks())
    finally:
        server.should_exit = True
        thread.join(timeout=5.0)


def test_ws_mid_build_invalidation_non_restoration_overflow_and_send_timeout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from starlette.websockets import WebSocket as StarletteWebSocket

    clock = _Clock(NOW)
    ents = _entitlements()
    policy = _purpose_policy(ents)
    root = tmp_path / "silver_ws_edge"
    _write_synthetic_silver(root, ents)
    reader = DuckDBHistoryReader(StorageLayout(root))
    store = _make_store(clock, ents, policy, v2_max_queue=2)
    publish_spxw_view_bundle(
        store,
        reader=reader,
        replay_engine=_make_engine(),
        streams=_streams(),
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=NOW,
        right="call",
    )

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    origin = f"http://127.0.0.1:{port}"
    app = create_app(
        {},
        store=store,
        v2_session=_session(origin=origin),
        v2_recheck_interval_s=0.05,
        v2_send_timeout_s=0.15,
    )
    server = uvicorn.Server(
        uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error")
    )
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    try:
        deadline = time.monotonic() + 5.0
        while not server.started and time.monotonic() < deadline:
            time.sleep(0.02)
        assert server.started

        async def run_ws_edges() -> None:
            headers = {"X-Ceres-Session": _SESSION_TOKEN}

            # 1. Reconnect revision-gap triggers resnapshot_required then snapshot.
            async with websockets.connect(
                f"ws://127.0.0.1:{port}/v2/stream?epoch=epoch:test-v2&last_revision=0",
                origin=origin,
                additional_headers=headers,
            ) as ws:
                gap = ViewEnvelope.model_validate_json(
                    await asyncio.wait_for(ws.recv(), timeout=3.0)
                )
                assert gap.kind == "resnapshot_required"
                assert gap.reason == "revision-gap"
                snap = ViewEnvelope.model_validate_json(
                    await asyncio.wait_for(ws.recv(), timeout=3.0)
                )
                assert snap.kind == "snapshot"

            # 2. Mid-build RED invalidation prevents older "ok" restoration.
            entered = threading.Event()
            release = threading.Event()
            orig_view_bound = store.view_snapshot_v2_bound

            def slow_view_bound():
                res = orig_view_bound()
                if not entered.is_set():
                    entered.set()
                    assert release.wait(timeout=5.0)
                return res

            monkeypatch.setattr(store, "view_snapshot_v2_bound", slow_view_bound)
            async with websockets.connect(
                f"ws://127.0.0.1:{port}/v2/stream",
                origin=origin,
                additional_headers=headers,
            ) as ws:
                assert await asyncio.to_thread(entered.wait, 3.0)
                store.set_sentinel("RED")
                release.set()
                first = ViewEnvelope.model_validate_json(
                    await asyncio.wait_for(ws.recv(), timeout=3.0)
                )
                assert first.kind == "invalidation"
                assert first.reason == "sentinel-not-green"
                # Confirm no stale "ok" snapshot arrives afterward.
                with pytest.raises(TimeoutError):
                    msg = await asyncio.wait_for(ws.recv(), timeout=0.3)
                    parsed = ViewEnvelope.model_validate_json(msg)
                    assert (
                        parsed.snapshot is None
                        or parsed.snapshot.spxw_plan.status != "ok"
                    )
            monkeypatch.setattr(store, "view_snapshot_v2_bound", orig_view_bound)
            store.set_sentinel("GREEN")

            # 3. Slow-subscriber overflow (even burst!) closes 1008 at 3.
            # Gate wait_v2_notice so bursts overflow the queue deterministically.
            orig_wait = store.wait_v2_notice
            consumer_gate = threading.Event()
            consumer_gate.set()
            consumer_parked = threading.Event()
            target_sub = None

            def gated_wait(sub, timeout=0.25):
                if sub is target_sub and not consumer_gate.is_set():
                    consumer_parked.set()
                    assert consumer_gate.wait(timeout=3.0)
                return orig_wait(sub, timeout)

            monkeypatch.setattr(store, "wait_v2_notice", gated_wait)
            with store._lock:
                previous_subs = tuple(store._v2_subscribers)
            async with websockets.connect(
                f"ws://127.0.0.1:{port}/v2/stream",
                origin=origin,
                additional_headers=headers,
            ) as ws:
                _ = await asyncio.wait_for(ws.recv(), timeout=3.0)
                with store._lock:
                    current_subs = [
                        sub
                        for sub in store._v2_subscribers
                        if all(sub is not previous for previous in previous_subs)
                    ]
                assert len(current_subs) == 1
                target_sub = current_subs[0]
                for _attempt in range(3):
                    burst_registries = [load_registry() for _ in range(4)]
                    consumer_parked.clear()
                    consumer_gate.clear()
                    try:
                        # Acknowledge this subscriber actually reached the gate;
                        # a sleep cannot prove its previous wait has returned.
                        assert await asyncio.to_thread(consumer_parked.wait, 3.0)
                        for registry in burst_registries:
                            store.set_registry(registry)
                    finally:
                        consumer_gate.set()
                    env = ViewEnvelope.model_validate_json(
                        await asyncio.wait_for(ws.recv(), timeout=3.0)
                    )
                    assert env.kind == "resnapshot_required"
                    assert env.reason == "slow-subscriber-overflow"
                    if _attempt < 2:
                        after = ViewEnvelope.model_validate_json(
                            await asyncio.wait_for(ws.recv(), timeout=3.0)
                        )
                        assert after.kind == "snapshot"
                with pytest.raises(websockets.ConnectionClosed) as exc_info:
                    await asyncio.wait_for(ws.recv(), timeout=3.0)
                assert exc_info.value.rcvd is not None
                assert exc_info.value.rcvd.code == 1008
            monkeypatch.setattr(store, "wait_v2_notice", orig_wait)

            # 4. Stalled WS send past v2_send_timeout_s cleans up and unsubscribes.
            orig_send_json = StarletteWebSocket.send_json

            async def stalled_send(self, data, mode="text"):
                await asyncio.sleep(1.0)
                return await orig_send_json(self, data, mode=mode)

            monkeypatch.setattr(StarletteWebSocket, "send_json", stalled_send)
            before_subs = len(store._v2_subscribers)
            async with websockets.connect(
                f"ws://127.0.0.1:{port}/v2/stream",
                origin=origin,
                additional_headers=headers,
            ) as ws:
                with pytest.raises(websockets.ConnectionClosed):
                    await asyncio.wait_for(ws.recv(), timeout=3.0)
            wait_end = time.monotonic() + 2.0
            while (
                len(store._v2_subscribers) > before_subs and time.monotonic() < wait_end
            ):
                await asyncio.sleep(0.02)
            assert len(store._v2_subscribers) == before_subs
            monkeypatch.setattr(StarletteWebSocket, "send_json", orig_send_json)

        asyncio.run(run_ws_edges())
    finally:
        server.should_exit = True
        thread.join(timeout=5.0)


def test_real_clock_bundle_and_zero_width_window_refused(tmp_path: Path) -> None:
    """Blockers #1 & #2: advancing clock succeeds; zero-width window refused."""
    clock = _Clock(NOW)
    ents = _entitlements()
    policy = _purpose_policy(ents)
    root = tmp_path / "silver_clk"
    _write_synthetic_silver(root, ents)
    reader = DuckDBHistoryReader(StorageLayout(root))
    store = _make_store(clock, ents, policy)

    # Publish with past cutoff (as_of_utc = NOW - 1, while store clock is NOW).
    bundle = publish_spxw_view_bundle(
        store,
        reader=reader,
        replay_engine=_make_engine(),
        streams=_streams(),
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=NOW - 1,
        right="call",
    )
    assert bundle.as_of_utc == NOW - 1
    env = store.view_snapshot_v2()
    assert env.snapshot is not None
    assert env.snapshot.spx_state.status == "ok"
    assert env.snapshot.spxw_ladder.status == "ok"
    assert env.snapshot.spxw_plan.status == "ok"

    # Zero-width post-evidence window with empty manifest SHA is refused.
    empty_sha = hashlib.sha256(b"[]").hexdigest()
    hollow_windows = tuple(
        w.__class__(
            source=w.source,
            record_type=w.record_type,
            available_from_utc=NOW,
            available_to_utc=NOW,
            manifest_sha256=empty_sha,
        )
        for w in bundle.stream_windows
    )
    with pytest.raises(PlanEvidenceRefusal, match="provenance-unverified"):
        store.publish_view_bundle(
            bundle.evidence,
            reader=reader,
            as_of_utc=NOW,
            stream_windows=hollow_windows,
        )


def test_bundle_in_flight_races_and_commit_failure_suppression(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Majors #11 & #12: build-time unbundled write, suppress_plan, commit fail."""
    from ceres_bridge import publisher as pub_mod
    from ceres_bridge import store as bridge_store

    clock = _Clock(NOW)
    ents = _entitlements()
    policy = _purpose_policy(ents)
    root = tmp_path / "silver_races"
    _write_synthetic_silver(root, ents)
    reader = DuckDBHistoryReader(StorageLayout(root))
    store = _make_store(clock, ents, policy)

    initial = publish_spxw_view_bundle(
        store,
        reader=reader,
        replay_engine=_make_engine(),
        streams=_streams(),
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=NOW,
        right="call",
    )

    # 1. Unbundled frame write during build_spxw_view_bundle aborts older bundle.
    orig_build_bundle = pub_mod.build_spxw_view_bundle
    newer_frame = initial.frame.model_copy(update={"correlation_id": "corr:mid-build"})

    def build_with_unbundled_frame(*args, **kwargs):
        res = orig_build_bundle(*args, **kwargs)
        store.publish_frame(newer_frame, sources=initial.frame_sources)
        return res

    monkeypatch.setattr(pub_mod, "build_spxw_view_bundle", build_with_unbundled_frame)
    with pytest.raises(PlanEvidenceRefusal, match="evidence-superseded"):
        publish_spxw_view_bundle(
            store,
            reader=reader,
            replay_engine=_make_engine(),
            streams=_streams(),
            sentinel_request_factory=_sentinel_factory,
            as_of_utc=NOW,
            right="call",
        )
    monkeypatch.setattr(pub_mod, "build_spxw_view_bundle", orig_build_bundle)
    assert store.view_snapshot_v2().snapshot.spx_state.payload.correlation_id == (  # type: ignore[union-attr]
        "corr:mid-build"
    )

    # 2. Manual suppress_plan during publish_view_bundle is never erased.
    orig_plan_build = bridge_store.build_spxw_intraday_plan
    fired = {"done": False}

    def build_then_suppress(*args, **kwargs):
        res = orig_plan_build(*args, **kwargs)
        if not fired["done"]:
            fired["done"] = True
            store.suppress_plan("operator-halt", as_of_utc=NOW)
        return res

    monkeypatch.setattr(bridge_store, "build_spxw_intraday_plan", build_then_suppress)
    with pytest.raises(PlanEvidenceRefusal, match="evidence-superseded"):
        store.publish_view_bundle(
            initial.evidence,
            reader=reader,
            as_of_utc=NOW,
            stream_windows=initial.stream_windows,
        )
    monkeypatch.setattr(bridge_store, "build_spxw_intraday_plan", orig_plan_build)
    assert store.plan().reason == "operator-halt"

    # 3. Commit-time policy revocation with refresh_id suppresses active plan.
    store2 = _make_store(clock, ents, policy)
    b2 = publish_spxw_view_bundle(
        store2,
        reader=reader,
        replay_engine=_make_engine(),
        streams=_streams(),
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=NOW,
        right="call",
    )
    rid = store2.begin_plan_refresh()
    fired2 = {"done": False}

    def build_then_revoke_active(*args, **kwargs):
        res = orig_plan_build(*args, **kwargs)
        if not fired2["done"]:
            fired2["done"] = True
            store2.set_purpose_policy(
                _purpose_policy(ents, revoked_policies=(_LIVE_POLICY,))
            )
        return res

    monkeypatch.setattr(
        bridge_store, "build_spxw_intraday_plan", build_then_revoke_active
    )
    with pytest.raises(PermissionError):
        store2.publish_view_bundle(
            b2.evidence,
            reader=reader,
            as_of_utc=NOW,
            refresh_id=rid,
            stream_windows=b2.stream_windows,
        )
    assert store2.plan().reason == "purpose-unauthorized"


def test_ws_benign_write_retry_red_recovery_and_nonblocking_probe(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Blockers #3, #4, #5, #6 + Majors #5, #6, #10, #14."""
    clock = _Clock(NOW)
    ents = _entitlements()
    policy = _purpose_policy(ents)
    root = tmp_path / "silver_ws_races"
    _write_synthetic_silver(root, ents)
    reader = DuckDBHistoryReader(StorageLayout(root))
    store = _make_store(clock, ents, policy, v2_max_queue=1)
    publish_spxw_view_bundle(
        store,
        reader=reader,
        replay_engine=_make_engine(),
        streams=_streams(),
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=NOW,
        right="call",
    )

    # Blocker #5: close_v2_subscription under lock never raises queue.Full at maxsize=1.
    sub = store.subscribe_v2()
    store.set_registry(load_registry())
    store.close_v2_subscription(sub)
    store.close_v2_subscription(sub)  # idempotent
    store.unsubscribe_v2(sub)

    # Blocker #4: RED -> GREEN recovery stamps RED's rev/health and delivers snapshot.
    sub2 = store.subscribe_v2()
    store.set_sentinel("RED")
    red_rev = store.revision
    notice = store.wait_v2_notice(sub2, timeout=0.1)
    assert notice is not None and notice.kind == "invalidation"
    store.set_sentinel("GREEN")
    inv = store.v2_invalidation_for_notice(notice, base_revision=0)
    assert int(inv.revision) == red_rev
    assert inv.delta is not None and inv.delta.health is not None
    assert inv.delta.health.sentinel == "RED"
    assert store.revision > red_rev
    store.unsubscribe_v2(sub2)

    # Blocker #3: benign concurrent GREEN write returns "retry", never unauthorized.
    env, ent_id, pol_id = store.view_snapshot_v2_bound()
    store.set_registry(load_registry())
    assert (
        store.check_v2_envelope(
            env,
            last_sent_revision=0,
            expected_entitlements=ent_id,
            expected_policy=pol_id,
        )
        == "retry"
    )

    # Major #10: expired envelope returns "view-expired".
    clock.value = int(env.snapshot.expires_at_utc)  # type: ignore[union-attr]
    env_pre, ent_p, pol_p = store.view_snapshot_v2_bound()
    assert env_pre.snapshot is not None
    clock.value = NOW
    env_ok, ent_o, pol_o = store.view_snapshot_v2_bound()
    assert env_ok.snapshot is not None and env_ok.snapshot.expires_at_utc is not None
    clock.value = int(env_ok.snapshot.expires_at_utc)
    assert (
        store.check_v2_envelope(
            env_ok,
            last_sent_revision=0,
            expected_entitlements=ent_o,
            expected_policy=pol_o,
        )
        == "view-expired"
    )
    clock.value = NOW

    # Blocker #6 & Major #5/#6: non-blocking probe, reader exception fails closed,
    # and hung P1 probe does not block P2.
    root2 = tmp_path / "silver_ws_races_2"
    _write_synthetic_silver(root2, ents, corr_suffix="p2")
    reader2 = DuckDBHistoryReader(StorageLayout(root2))
    store_p = _make_store(
        clock,
        ents,
        policy,
        storage_probe_interval_ns=0,
        max_storage_probe_age_ns=2 * _SECOND,
    )
    publish_spxw_view_bundle(
        store_p,
        reader=reader,
        replay_engine=_make_engine(),
        streams=_streams(),
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=NOW,
        right="call",
    )
    entered = threading.Event()
    release = threading.Event()
    orig_verify = DuckDBHistoryReader.verify_committed_records

    def hang_verify(self, *args, **kwargs):
        if self is reader:
            entered.set()
            assert release.wait(timeout=5.0)
            return None
        return orig_verify(self, *args, **kwargs)

    monkeypatch.setattr(DuckDBHistoryReader, "verify_committed_records", hang_verify)
    assert store_p.probe_active_plan_storage(blocking=False) is None
    assert entered.wait(timeout=3.0)
    # Overdue check reports delayed immediately without blocking.
    clock.value = NOW + 3 * _SECOND
    assert store_p.probe_active_plan_storage(blocking=False) == "storage-probe-delayed"
    # Replace active plan with P2 while P1 probe is still hung -> P2 probes cleanly.
    clock.value = NOW
    publish_spxw_view_bundle(
        store_p,
        reader=reader2,
        replay_engine=_make_engine(),
        streams=_streams(),
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=NOW,
        right="call",
    )
    assert store_p.probe_active_plan_storage(blocking=True) is None
    release.set()

    # Unexpected reader exception fails closed (provenance-unverified).
    def boom_verify(self, *args, **kwargs):
        raise RuntimeError("disk boom")

    monkeypatch.setattr(DuckDBHistoryReader, "verify_committed_records", boom_verify)
    assert store_p.probe_active_plan_storage(blocking=True) == "provenance-unverified"


def test_auth_hardening_scheme_headers_cookies_and_wire_schema(
    tmp_path: Path,
) -> None:
    """Auth/origin/scheme/cookie/TTL/redirect hardening and protocol_v2 checks."""
    # Secret & config validation.
    with pytest.raises(ValueError):
        LoopbackSessionConfig(
            allowed_origin=_ORIGIN,
            session_token="a" * 20 + ";" + "b" * 20,
            bootstrap_code=_BOOTSTRAP_CODE,
        )
    with pytest.raises(ValueError):
        LoopbackSessionConfig(
            allowed_origin=_ORIGIN,
            session_token=_SESSION_TOKEN,
            bootstrap_code=_SESSION_TOKEN,
        )
    with pytest.raises(ValueError):
        LoopbackSessionConfig(
            allowed_origin=_ORIGIN,
            session_token=_SESSION_TOKEN,
            bootstrap_code=_BOOTSTRAP_CODE,
            launch_redirect_path="/\\evil.com",
        )
    with pytest.raises(ValueError):
        LoopbackSessionConfig(
            allowed_origin=_ORIGIN,
            session_token=_SESSION_TOKEN,
            bootstrap_code=_BOOTSTRAP_CODE,
            bootstrap_ttl_s=float("nan"),
        )
    with pytest.raises(ValueError):
        LoopbackSessionConfig(
            allowed_origin="http://[127.0.0.1]:8765",
            session_token=_SESSION_TOKEN,
            bootstrap_code=_BOOTSTRAP_CODE,
        )
    # Secrets hidden from repr.
    cfg = _session()
    assert _SESSION_TOKEN not in repr(cfg)
    assert _BOOTSTRAP_CODE not in repr(cfg)
    # Non-ASCII returns False instead of raising TypeError.
    assert cfg.verify_token("é" * 40) is False
    assert cfg.consume_bootstrap_code("é" * 40) is False

    clock = _Clock(NOW)
    ents = _entitlements()
    policy = _purpose_policy(ents)
    store = _make_store(clock, ents, policy)

    # HTTPS config rejects plaintext HTTP requests.
    https_cfg = _session(origin="https://127.0.0.1:8765")
    https_app = create_app({}, store=store, v2_session=https_cfg)
    assert (
        _get_v2(
            https_app,
            url=f"/v2/session/launch?code={_BOOTSTRAP_CODE}",
            base_url="http://127.0.0.1:8765",
        ).status_code
        == 403
    )

    # Duplicate Origin, duplicate session cookies, and Latin-1 superscript port -> 403.
    http_app = create_app({}, store=store, v2_session=cfg)
    assert (
        _get_v2(
            http_app,
            headers={
                "X-Ceres-Session": _SESSION_TOKEN,
                "Cookie": f"ceres_v2_session={_SESSION_TOKEN}; ceres_v2_session=bad",
            },
        ).status_code
        == 403
    )
    assert _get_v2(http_app, url="/v2/view?foo=bar").status_code == 403

    # Direct ASGI test for non-ASCII header, duplicate Origin & superscript port (403).
    async def raw_call(headers: list[tuple[bytes, bytes]]) -> int:
        sent_status = 0

        async def receive():
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(msg):
            nonlocal sent_status
            if msg["type"] == "http.response.start":
                sent_status = msg["status"]

        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": "/v2/view",
            "raw_path": b"/v2/view",
            "query_string": b"",
            "headers": headers,
            "server": ("127.0.0.1", 8765),
            "client": ("127.0.0.1", 50000),
        }
        await http_app(scope, receive, send)
        return sent_status

    assert (
        asyncio.run(
            raw_call(
                [
                    (b"host", b"127.0.0.1:8765"),
                    (b"origin", b"http://127.0.0.1:8765"),
                    (b"origin", b"https://evil.example"),
                    (b"x-ceres-session", _SESSION_TOKEN.encode("ascii")),
                ]
            )
        )
        == 403
    )
    assert (
        asyncio.run(
            raw_call(
                [
                    (b"host", b"127.0.0.1:8765"),
                    (b"x-ceres-session", b"\xe9" * 40),
                ]
            )
        )
        == 403
    )
    assert asyncio.run(raw_call([(b"host", b"127.0.0.1:\xb2")])) == 403
    # Split HTTP/2 cookie headers succeed.
    assert (
        asyncio.run(
            raw_call(
                [
                    (b"host", b"127.0.0.1:8765"),
                    (b"cookie", b"other=1"),
                    (b"cookie", f"ceres_v2_session={_SESSION_TOKEN}".encode("ascii")),
                ]
            )
        )
        == 200
    )

    # protocol_v2 validation hardening.
    from pydantic import ValidationError

    from ceres_bridge.protocol_v2 import ViewProvenanceState

    with pytest.raises(ValidationError):
        ViewProvenanceState(status="unverified", records_sha256="not-a-sha")
    with pytest.raises(ValidationError):
        ViewEnvelope(
            kind="resnapshot_required",
            epoch="   ",
            revision=1,
            as_of_utc=NOW,
            reason="snapshot-inconsistent",
        )
    with pytest.raises(ValidationError):
        ViewEnvelope(
            kind="expired",
            epoch="epoch:test",
            revision=1,
            as_of_utc=NOW,
            reason="view-expired",
        )


def test_governance_expiry_and_plan_bar_boundary_deadlines(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Majors #6, #7, #8, #9: capability None, revoked_at_utc, EOD, bar boundary."""
    from ceres_bridge import governance as gov_mod
    from ceres_bridge import store as bridge_store
    from ceres_bridge.store import _plan_deadline_ns
    from ceres_contracts import provider_governance as pg_mod

    clock = _Clock(NOW)
    ents = _entitlements()
    past_revoked = NOW - 10
    base_pol = _purpose_policy(ents)
    revoked_grant = PurposeGrant(
        schema_version="2.1.0",
        source=_LIVE_SOURCE,
        entitlement_policy=_LIVE_POLICY,
        purpose="derived_use",
        artifact_classes=("derived",),
        decision="allowed",
        verification_status="verified",
        evidence_refs=("synthetic:rev",),
        reviewed_at_utc=OPENED - 86400 * _SECOND,
        expires_at_utc=RTH_CLOSE + 7 * 86400 * _SECOND,
        revoked_at_utc=past_revoked,
    )
    pol_rev = PurposePolicyExtension(
        schema_version="2.1.0", grants=(*base_pol.grants, revoked_grant)
    )
    # revoked_at_utc <= now must still bound expiry.
    dl = gov_mod.authorization_expires_at_utc(
        (bridge_store.SourceInput(_LIVE_SOURCE, "SPXW"),),
        ents,
        pol_rev,
        NOW,
        compute=False,
    )
    assert dl == past_revoked

    # mixed + live with _trusted_capability_snapshot() returning None fails closed.
    mixed_live = ents.records[0].model_copy(update={"delivery_mode": "mixed"})
    mixed_ents = EntitlementRegistry(
        schema_version="1.0.0", records=(mixed_live, ents.records[1])
    )
    monkeypatch.setattr(pg_mod, "_trusted_capability_snapshot", lambda: None)
    assert (
        gov_mod.authorization_expires_at_utc(
            (bridge_store.SourceInput(_LIVE_SOURCE, "SPXW"),),
            mixed_ents,
            base_pol,
            NOW,
            compute=False,
        )
        == NOW
    )

    # _plan_deadline_ns includes last_bar.end_time_utc + _BAR_NS.
    root = tmp_path / "silver_dl"
    _write_synthetic_silver(root, ents)
    reader = DuckDBHistoryReader(StorageLayout(root))
    store = _make_store(clock, ents, base_pol)
    bundle = publish_spxw_view_bundle(
        store,
        reader=reader,
        replay_engine=_make_engine(),
        streams=_streams(),
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=NOW,
        right="call",
    )
    pub_plan = store._snapshot.plan
    assert pub_plan is not None and not isinstance(
        pub_plan, bridge_store._SuppressedPlan
    )
    last_bar = bundle.evidence.bars[-1].body
    assert isinstance(last_bar, Bar)
    # Set built.expires_at_utc far in future so bar boundary wins.
    built_plan = store.plan().plan
    assert built_plan is not None
    dls = _plan_deadline_ns(
        pub_plan,  # type: ignore[arg-type]
        built_plan,
        ents,
        base_pol,
        NOW,
    )
    assert dls.overall is not None
    assert dls.overall <= last_bar.end_time_utc + _BAR_NS

    # Post-lock auth expiry reports purpose-unauthorized + unauthorized.
    short_exp = NOW + 1
    short_ents = _entitlements(live_expires_at_utc=short_exp)
    store_auth = _make_store(clock, short_ents, _purpose_policy(short_ents))
    publish_spxw_view_bundle(
        store_auth,
        reader=reader,
        replay_engine=_make_engine(),
        streams=_streams(),
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=NOW,
        right="call",
    )
    orig_build_state = bridge_store.BridgeStore._build_state_section_v2

    def advance_clock_after_state(self, *args, **kwargs):
        res = orig_build_state(self, *args, **kwargs)
        clock.value = short_exp
        return res

    monkeypatch.setattr(
        bridge_store.BridgeStore, "_build_state_section_v2", advance_clock_after_state
    )
    post_env = store_auth.view_snapshot_v2()
    assert post_env.snapshot is not None
    assert post_env.snapshot.spx_state.reason == "purpose-unauthorized"
    assert post_env.snapshot.spx_state.authorization.status == "unauthorized"


def test_second_pass_review_regressions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cover second-pass queue, suppress, auth, schema, and governance fixes."""
    from pydantic import ValidationError

    from ceres_bridge import governance as gov_mod
    from ceres_bridge import publisher as pub_mod
    from ceres_bridge import store as bridge_store
    from ceres_bridge.models import LadderRequest
    from ceres_bridge.protocol_v2 import ViewDeltaV2

    clock = _Clock(NOW)
    ents = _entitlements()
    policy = _purpose_policy(ents)
    root = tmp_path / "silver_p2"
    _write_synthetic_silver(root, ents)
    reader = DuckDBHistoryReader(StorageLayout(root))
    store = _make_store(clock, ents, policy, v2_max_queue=1)
    initial = publish_spxw_view_bundle(
        store,
        reader=reader,
        replay_engine=_make_engine(),
        streams=_streams(),
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=NOW,
        right="call",
    )

    # 1. v2_max_queue=1: RED then GREEN before dequeue delivers BOTH inv and recovery.
    sub = store.subscribe_v2()
    store.set_sentinel("RED")
    store.set_sentinel("GREEN")
    first = store.wait_v2_notice(sub, timeout=0.1)
    assert first is not None and first.kind == "invalidation"
    second = store.wait_v2_notice(sub, timeout=0.1)
    assert second is not None and second.kind == "snapshot"
    assert second.revision > first.revision
    store.unsubscribe_v2(sub)

    # 2. Manual suppress_plan during build_spxw_view_bundle blocks in-flight bundle.
    orig_build_bundle = pub_mod.build_spxw_view_bundle

    def build_with_halt(*args, **kwargs):
        res = orig_build_bundle(*args, **kwargs)
        store.suppress_plan("operator-halt", as_of_utc=NOW)
        return res

    monkeypatch.setattr(pub_mod, "build_spxw_view_bundle", build_with_halt)
    with pytest.raises(PlanEvidenceRefusal, match="evidence-superseded"):
        publish_spxw_view_bundle(
            store,
            reader=reader,
            replay_engine=_make_engine(),
            streams=_streams(),
            sentinel_request_factory=_sentinel_factory,
            as_of_utc=NOW,
            right="call",
        )
    monkeypatch.setattr(pub_mod, "build_spxw_view_bundle", orig_build_bundle)
    assert store.plan().reason == "operator-halt"

    # 3. Advancing clock between build and publish succeeds; backward clock -> skew.
    store_adv = _make_store(clock, ents, policy)

    def build_and_tick(*args, **kwargs):
        res = orig_build_bundle(*args, **kwargs)
        clock.value = NOW + 500_000  # advance 500 us
        return res

    monkeypatch.setattr(pub_mod, "build_spxw_view_bundle", build_and_tick)
    publish_spxw_view_bundle(
        store_adv,
        reader=reader,
        replay_engine=_make_engine(),
        streams=_streams(),
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=NOW,
        right="call",
    )
    monkeypatch.setattr(pub_mod, "build_spxw_view_bundle", orig_build_bundle)
    assert store_adv.view_snapshot_v2().snapshot.spxw_plan.status == "ok"  # type: ignore[union-attr]
    clock.value = NOW

    orig_build_state = bridge_store.BridgeStore._build_state_section_v2

    def rewind_clock(self, *args, **kwargs):
        res = orig_build_state(self, *args, **kwargs)
        clock.value = NOW - 1
        return res

    monkeypatch.setattr(
        bridge_store.BridgeStore, "_build_state_section_v2", rewind_clock
    )
    skew_env = store_adv.view_snapshot_v2()
    assert skew_env.kind == "resnapshot_required"
    assert skew_env.reason == "clock-skew"
    monkeypatch.setattr(
        bridge_store.BridgeStore, "_build_state_section_v2", orig_build_state
    )
    clock.value = NOW

    # 4. Launch query allowlist, dup code, TTL, non-ASCII redirect, Sec-Fetch-Site.
    with pytest.raises(ValueError):
        LoopbackSessionConfig(
            allowed_origin=_ORIGIN,
            session_token=_SESSION_TOKEN,
            bootstrap_code=_BOOTSTRAP_CODE,
            launch_redirect_path="/\u2603",
        )
    ttl_cfg = LoopbackSessionConfig(
        allowed_origin=_ORIGIN,
        session_token=_SESSION_TOKEN,
        bootstrap_code=_BOOTSTRAP_CODE,
        bootstrap_ttl_s=0.01,
    )
    time.sleep(0.03)
    assert ttl_cfg.consume_bootstrap_code(_BOOTSTRAP_CODE) is False

    cfg = _session()
    app = create_app({}, store=store_adv, v2_session=cfg)
    assert (
        _get_v2(
            app, url=f"/v2/session/launch?code=bad&code={_BOOTSTRAP_CODE}"
        ).status_code
        == 403
    )
    assert (
        _get_v2(
            app, url=f"/v2/session/launch?code={_BOOTSTRAP_CODE}&extra=1"
        ).status_code
        == 403
    )
    assert (
        _get_v2(
            app,
            url=f"/v2/session/launch?code={_BOOTSTRAP_CODE}",
            headers={"Sec-Fetch-Site": "cross-site"},
        ).status_code
        == 403
    )
    assert (
        _get_v2(
            app,
            headers={
                "X-Ceres-Session": _SESSION_TOKEN,
                "Sec-Fetch-Site": "cross-site",
            },
        ).status_code
        == 403
    )

    # IPv6 [::1]:8765 works on HTTP /v2/view, HTTPS launch sets Secure cookie.
    v6_origin = "http://[::1]:8765"
    v6_app = create_app({}, store=store_adv, v2_session=_session(origin=v6_origin))

    async def call_v6() -> int:
        sent_status = 0

        async def receive():
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(msg):
            nonlocal sent_status
            if msg["type"] == "http.response.start":
                sent_status = msg["status"]

        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": "/v2/view",
            "raw_path": b"/v2/view",
            "query_string": b"",
            "headers": [
                (b"host", b"[::1]:8765"),
                (b"x-ceres-session", _SESSION_TOKEN.encode("ascii")),
            ],
            "server": ("::1", 8765),
            "client": ("::1", 50000),
        }
        await v6_app(scope, receive, send)
        return sent_status

    assert asyncio.run(call_v6()) == 200

    https_origin = "https://127.0.0.1:8765"
    https_app = create_app(
        {}, store=store_adv, v2_session=_session(origin=https_origin)
    )
    https_launch = _get_v2(
        https_app,
        url=f"/v2/session/launch?code={_BOOTSTRAP_CODE}",
        base_url=https_origin,
    )
    assert https_launch.status_code == 303
    assert "Secure" in https_launch.headers["set-cookie"]

    # 5. ViewEnvelope schema contains no raw \z; metadata parity enforced.
    schema_text = json.dumps(ViewEnvelope.model_json_schema())
    assert "\\z" not in schema_text
    ok_env = store_adv.view_snapshot_v2()
    assert ok_env.snapshot is not None
    with pytest.raises(ValidationError):
        ViewEnvelope(
            kind="snapshot",
            epoch=ok_env.epoch,
            revision=ok_env.revision,
            as_of_utc=ok_env.as_of_utc,
            expires_at_utc=0,
            snapshot=ok_env.snapshot,
        )
    with pytest.raises(ValidationError):
        ViewEnvelope(
            kind="invalidation",
            epoch=ok_env.epoch,
            revision=1,
            base_revision=0,
            as_of_utc=NOW,
            reason="sentinel-not-green",
            delta=ViewDeltaV2(
                epoch=ok_env.epoch,
                base_revision=99,
                revision=1,
                as_of_utc=NOW,
                changed_sections=("health",),
                invalidate_all=True,
                reason="other",
            ),
        )

    # 6. authorization_expires_at_utc fails closed on denied/revoked/wrong-artifact.
    denied_grant = PurposeGrant(
        schema_version="2.1.0",
        source=_LIVE_SOURCE,
        entitlement_policy=_LIVE_POLICY,
        purpose="derived_use",
        artifact_classes=("derived",),
        decision="denied",
        verification_status="verified",
        evidence_refs=("synthetic:denied",),
        reviewed_at_utc=OPENED - 86400 * _SECOND,
        expires_at_utc=RTH_CLOSE + 7 * 86400 * _SECOND,
    )
    assert (
        gov_mod.authorization_expires_at_utc(
            (bridge_store.SourceInput(_LIVE_SOURCE, "SPXW"),),
            ents,
            PurposePolicyExtension(schema_version="2.1.0", grants=(denied_grant,)),
            NOW,
            compute=False,
        )
        == NOW
    )
    assert (
        gov_mod.authorization_expires_at_utc(
            (bridge_store.SourceInput(_LIVE_SOURCE, "SPXW"),),
            ents,
            _purpose_policy(ents, revoked_policies=(_LIVE_POLICY,)),
            NOW,
            compute=False,
        )
        == NOW
    )
    wrong_art = denied_grant.model_copy(
        update={"decision": "allowed", "artifact_classes": ("raw",)}
    )
    assert (
        gov_mod.authorization_expires_at_utc(
            (bridge_store.SourceInput(_LIVE_SOURCE, "SPXW"),),
            ents,
            PurposePolicyExtension(schema_version="2.1.0", grants=(wrong_art,)),
            NOW,
            compute=False,
        )
        == NOW
    )

    # 7. Unbundled set_ladder and legacy set_plan reject historical/delayed on /v2/view.
    store_unb = _make_store(clock, ents, policy)
    hist_src = (
        bridge_store.SourceInput(
            _RATE_SOURCE, "USD", _RATE_POLICY, freshness="historical"
        ),
    )
    store_unb.set_ladder(
        LadderRequest(
            sentinel="GREEN",
            feed="fresh",
            as_of_utc=NOW,
            source_time_utc=NOW,
            correlation_id="corr:hist-ladder",
            forward=_SPOT,
            rate=_RATE,
            quotes=initial.ladder.quotes,
        ),
        sources=hist_src,
    )
    ladder_snap = store_unb.view_snapshot_v2().snapshot
    assert ladder_snap is not None
    assert ladder_snap.spxw_ladder.reason == "purpose-unauthorized"
    assert ladder_snap.spxw_ladder.authorization.reason == "delayed-as-live"
    store_unb.set_plan(
        build_verified_plan_inputs(initial.evidence, load_registry(), NOW, clock=clock),
        sources=hist_src,
    )
    plan_snap = store_unb.view_snapshot_v2().snapshot
    assert plan_snap is not None
    assert plan_snap.spxw_plan.reason == "purpose-unauthorized"
    assert plan_snap.spxw_plan.authorization.reason == "delayed-as-live"


def test_same_batch_state_and_ladder_withheld_on_storage_failure_http_and_ws(
    tmp_path: Path,
) -> None:
    """Major #1: withhold same-gen state/ladder on storage fail (HTTP + WS)."""
    clock = _Clock(NOW)
    ents = _entitlements()
    policy = _purpose_policy(ents)
    root = tmp_path / "silver_f1_http"
    _write_synthetic_silver(root, ents)
    reader = DuckDBHistoryReader(StorageLayout(root))
    store = _make_store(clock, ents, policy, storage_probe_interval_ns=0)
    publish_spxw_view_bundle(
        store,
        reader=reader,
        replay_engine=_make_engine(),
        streams=_streams(),
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=NOW,
        right="call",
    )
    app = create_app({}, store=store, v2_session=_session())

    # Corrupt Parquet segment without calling probe_active_plan_storage first.
    sorted(root.rglob("*.parquet"))[0].write_bytes(b"corrupt")
    resp = _get_v2(app, headers={"X-Ceres-Session": _SESSION_TOKEN})
    assert resp.status_code == 200
    env = ViewEnvelope.model_validate(resp.json())
    assert env.snapshot is not None
    snap = env.snapshot
    assert snap.spxw_plan.status == "refused"
    assert snap.spxw_plan.reason == "provenance-unverified"
    assert snap.spx_state.status == "refused"
    assert snap.spx_state.reason == "provenance-unverified"
    assert snap.spx_state.provenance.status == "unverified"
    assert snap.spx_state.payload is None
    assert snap.spxw_ladder.status == "abstain"
    assert snap.spxw_ladder.reason == "provenance-unverified"
    assert snap.spxw_ladder.provenance.status == "unverified"
    assert snap.spxw_ladder.payload is None

    # Live WS under frequent watchdog updates must still run probe and withhold.
    root_ws = tmp_path / "silver_f1_ws"
    _write_synthetic_silver(root_ws, ents)
    reader_ws = DuckDBHistoryReader(StorageLayout(root_ws))
    store_ws = _make_store(clock, ents, policy, storage_probe_interval_ns=0)
    publish_spxw_view_bundle(
        store_ws,
        reader=reader_ws,
        replay_engine=_make_engine(),
        streams=_streams(),
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=NOW,
        right="call",
    )
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    origin = f"http://127.0.0.1:{port}"
    ws_app = create_app(
        {},
        store=store_ws,
        v2_session=_session(origin=origin),
        v2_recheck_interval_s=0.25,
    )
    server = uvicorn.Server(
        uvicorn.Config(ws_app, host="127.0.0.1", port=port, log_level="error")
    )
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    try:
        deadline = time.monotonic() + 5.0
        while not server.started and time.monotonic() < deadline:
            time.sleep(0.02)
        assert server.started

        async def run_ws_watchdog_storm() -> None:
            async with websockets.connect(
                f"ws://127.0.0.1:{port}/v2/stream",
                origin=origin,
                additional_headers={"X-Ceres-Session": _SESSION_TOKEN},
            ) as ws:
                initial = ViewEnvelope.model_validate_json(
                    await asyncio.wait_for(ws.recv(), timeout=3.0)
                )
                assert initial.kind == "snapshot"
                assert initial.snapshot is not None
                assert initial.snapshot.spx_state.status == "ok"
                assert initial.snapshot.spxw_ladder.status == "ok"

                # Corrupt segment on disk, then emit watchdog updates faster than 250ms.
                sorted(root_ws.rglob("*.parquet"))[0].write_bytes(b"corrupt")
                probe_detected = threading.Event()
                orig_probe = store_ws.probe_active_plan_storage

                def tracked_probe(*args, **kwargs):
                    res = orig_probe(*args, **kwargs)
                    if isinstance(store_ws._snapshot.plan, object) and (
                        getattr(store_ws._snapshot.plan, "reason", None)
                        == "provenance-unverified"
                    ):
                        probe_detected.set()
                    return res

                store_ws.probe_active_plan_storage = tracked_probe  # type: ignore[method-assign]
                stop_spam = asyncio.Event()

                async def spam_watchdog() -> None:
                    i = 0
                    while not stop_spam.is_set():
                        i += 1
                        store_ws.set_watchdog(
                            WatchdogObservation(
                                as_of_ts=NOW,
                                monitoring_available=True,
                                code_version=_CODE_VERSION,
                                alert_id=f"watchdog:spam-{i}",
                            ),
                            WatchdogConfig(
                                heartbeat_stale_after_ns=60 * _SECOND,
                                heartbeat_dead_after_ns=120 * _SECOND,
                                feed_stale_after_ns=60 * _SECOND,
                            ),
                        )
                        await asyncio.sleep(0.03)

                spammer = asyncio.create_task(spam_watchdog())
                saw_invalidation = False
                try:
                    # Wait deterministically for the probe to detect corruption first.
                    assert await asyncio.to_thread(probe_detected.wait, 10.0)
                    stop_spam.set()
                    await spammer
                    while True:
                        msg = ViewEnvelope.model_validate_json(
                            await asyncio.wait_for(ws.recv(), timeout=5.0)
                        )
                        if msg.kind == "snapshot" and msg.snapshot is not None:
                            assert msg.snapshot.spx_state.status != "ok"
                            assert msg.snapshot.spxw_ladder.status != "ok"
                            assert msg.snapshot.spxw_plan.status != "ok"
                        if (
                            msg.kind == "invalidation"
                            and msg.reason == "provenance-unverified"
                        ):
                            saw_invalidation = True
                            break
                finally:
                    stop_spam.set()
                    if not spammer.done():
                        await spammer
                assert saw_invalidation

        asyncio.run(run_ws_watchdog_storm())
    finally:
        server.should_exit = True
        thread.join(timeout=5.0)


def test_ws_invalidation_not_dropped_by_concurrent_snapshot_build(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Windows CI regression: post-corruption snapshot must not swallow invalidation."""
    clock = _Clock(NOW)
    ents = _entitlements()
    policy = _purpose_policy(ents)
    root = tmp_path / "silver_inv_drop"
    _write_synthetic_silver(root, ents)
    reader = DuckDBHistoryReader(StorageLayout(root))
    store = _make_store(clock, ents, policy, storage_probe_interval_ns=0)
    publish_spxw_view_bundle(
        store,
        reader=reader,
        replay_engine=_make_engine(),
        streams=_streams(),
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=NOW,
        right="call",
    )

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    origin = f"http://127.0.0.1:{port}"
    app = create_app(
        {},
        store=store,
        v2_session=_session(origin=origin),
        v2_recheck_interval_s=0.05,
    )
    server = uvicorn.Server(
        uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error")
    )
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    try:
        deadline = time.monotonic() + 5.0
        while not server.started and time.monotonic() < deadline:
            time.sleep(0.02)
        assert server.started

        async def run_race() -> None:
            async with websockets.connect(
                f"ws://127.0.0.1:{port}/v2/stream",
                origin=origin,
                additional_headers={"X-Ceres-Session": _SESSION_TOKEN},
            ) as ws:
                initial = ViewEnvelope.model_validate_json(
                    await asyncio.wait_for(ws.recv(), timeout=3.0)
                )
                assert initial.kind == "snapshot"

                # Force probe invalidation to commit mid-build of a snapshot.
                entered = threading.Event()
                release = threading.Event()
                orig_view_bound = store.view_snapshot_v2_bound

                def race_view_bound():
                    if not entered.is_set():
                        entered.set()
                        assert release.wait(timeout=5.0)
                    return orig_view_bound()

                monkeypatch.setattr(store, "view_snapshot_v2_bound", race_view_bound)
                store.set_watchdog(
                    WatchdogObservation(
                        as_of_ts=NOW,
                        monitoring_available=True,
                        code_version=_CODE_VERSION,
                        alert_id="watchdog:trigger",
                    ),
                    WatchdogConfig(
                        heartbeat_stale_after_ns=60 * _SECOND,
                        heartbeat_dead_after_ns=120 * _SECOND,
                        feed_stale_after_ns=60 * _SECOND,
                    ),
                )
                assert await asyncio.to_thread(entered.wait, 5.0)
                sorted(root.rglob("*.parquet"))[0].write_bytes(b"corrupt")
                assert (
                    await asyncio.to_thread(
                        store.probe_active_plan_storage, blocking=True
                    )
                    == "provenance-unverified"
                )
                # Release view_snapshot_v2_bound: post-corruption snapshot has
                # has_ok_market=False at the inv revision while inv is queued.
                release.set()
                msg = ViewEnvelope.model_validate_json(
                    await asyncio.wait_for(ws.recv(), timeout=5.0)
                )
                assert msg.kind == "invalidation"
                assert msg.reason == "provenance-unverified"
                monkeypatch.setattr(store, "view_snapshot_v2_bound", orig_view_bound)

        asyncio.run(run_race())
    finally:
        server.should_exit = True
        thread.join(timeout=5.0)


def test_old_plan_storage_or_refresh_failure_preserves_newer_frame_and_ladder(
    tmp_path: Path,
) -> None:
    """Major #2: failing older plan@gen1 must not hide newer frame@gen2/ladder@gen2."""
    clock = _Clock(NOW)
    ents = _entitlements()
    policy = _purpose_policy(ents)

    def _setup(name: str):
        root = tmp_path / name
        _write_synthetic_silver(root, ents)
        reader = DuckDBHistoryReader(StorageLayout(root))
        store = _make_store(clock, ents, policy, storage_probe_interval_ns=0)
        bundle = publish_spxw_view_bundle(
            store,
            reader=reader,
            replay_engine=_make_engine(),
            streams=_streams(),
            sentinel_request_factory=_sentinel_factory,
            as_of_utc=NOW,
            right="call",
        )
        return root, store, bundle

    # Path A1: newer unbundled frame@gen2 survives probe failure on plan@gen1.
    root_a1, store_a1, b_a1 = _setup("silver_f2_a1")
    newer_frame = b_a1.frame.model_copy(update={"correlation_id": "corr:newer-frame"})
    store_a1.publish_frame(newer_frame, sources=b_a1.frame_sources)
    sorted(root_a1.rglob("*.parquet"))[0].write_bytes(b"corrupt")
    assert store_a1.probe_active_plan_storage(blocking=True) == "provenance-unverified"
    snap_a1 = store_a1.view_snapshot_v2().snapshot
    assert snap_a1 is not None
    assert snap_a1.spx_state.status == "ok"
    assert snap_a1.spx_state.generation == "2"
    assert snap_a1.spx_state.payload is not None
    assert snap_a1.spx_state.payload.correlation_id == "corr:newer-frame"
    assert snap_a1.spxw_plan.reason == "provenance-unverified"
    assert snap_a1.spxw_ladder.reason == "generation-mismatch"

    # Path A2: newer unbundled frame@gen2 survives invalidate_plan_on_failure.
    root_a2, store_a2, b_a2 = _setup("silver_f2_a2")
    store_a2.publish_frame(newer_frame, sources=b_a2.frame_sources)
    rid_a2 = store_a2.begin_plan_refresh()
    sorted(root_a2.rglob("*.parquet"))[0].write_bytes(b"corrupt")
    assert (
        store_a2.invalidate_plan_on_failure(
            "provenance-unverified", refresh_id=rid_a2, as_of_utc=NOW
        )
        is True
    )
    snap_a2 = store_a2.view_snapshot_v2().snapshot
    assert snap_a2 is not None
    assert snap_a2.spx_state.status == "ok"
    assert snap_a2.spx_state.generation == "2"
    assert snap_a2.spxw_plan.reason == "provenance-unverified"
    assert snap_a2.spxw_ladder.reason == "generation-mismatch"

    # Path B1: newer unbundled ladder@gen2 survives probe failure on plan@gen1.
    root_b1, store_b1, b_b1 = _setup("silver_f2_b1")
    newer_ladder = b_b1.ladder.model_copy(
        update={"correlation_id": "corr:newer-ladder"}
    )
    store_b1.set_ladder(newer_ladder, sources=b_b1.frame_sources)
    sorted(root_b1.rglob("*.parquet"))[0].write_bytes(b"corrupt")
    assert store_b1.probe_active_plan_storage(blocking=True) == "provenance-unverified"
    snap_b1 = store_b1.view_snapshot_v2().snapshot
    assert snap_b1 is not None
    assert snap_b1.spxw_ladder.status == "ok"
    assert snap_b1.spxw_ladder.generation == "2"
    assert snap_b1.spxw_plan.reason == "provenance-unverified"
    assert snap_b1.spx_state.reason == "generation-mismatch"

    # Path B2: newer unbundled ladder@gen2 survives invalidate_plan_on_failure.
    root_b2, store_b2, b_b2 = _setup("silver_f2_b2")
    store_b2.set_ladder(newer_ladder, sources=b_b2.frame_sources)
    rid_b2 = store_b2.begin_plan_refresh()
    sorted(root_b2.rglob("*.parquet"))[0].write_bytes(b"corrupt")
    assert (
        store_b2.invalidate_plan_on_failure(
            "provenance-unverified", refresh_id=rid_b2, as_of_utc=NOW
        )
        is True
    )
    snap_b2 = store_b2.view_snapshot_v2().snapshot
    assert snap_b2 is not None
    assert snap_b2.spxw_ladder.status == "ok"
    assert snap_b2.spxw_ladder.generation == "2"
    assert snap_b2.spxw_plan.reason == "provenance-unverified"
    assert snap_b2.spx_state.reason == "generation-mismatch"


def test_superseded_batch_withheld_when_refresh_reports_evidence_not_admissible(
    tmp_path: Path,
) -> None:
    """Major #3: evidence-not-admissible with storage supersession hides batch."""
    clock = _Clock(NOW)
    ents = _entitlements()
    policy = _purpose_policy(ents)
    root = tmp_path / "silver_f3"
    _write_synthetic_silver(root, ents)
    reader = DuckDBHistoryReader(StorageLayout(root))
    store = _make_store(clock, ents, policy)
    bundle = publish_spxw_view_bundle(
        store,
        reader=reader,
        replay_engine=_make_engine(),
        streams=_streams(),
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=NOW,
        right="call",
    )

    # Commit a superseding revision (revision=1) of the selected call quote.
    orig_call = bundle.evidence.records[0]
    corr_call = orig_call.model_copy(
        update={
            "revision": 1,
            "available_time_utc": NOW - 1,
            "sequence_number": orig_call.sequence_number + 100,
        }
    )
    with ParquetSegmentStorage(root) as storage:
        storage.write_segment((corr_call,), ents, NOW)

    rid = store.begin_plan_refresh()
    assert (
        store.invalidate_plan_on_failure(
            "evidence-not-admissible", refresh_id=rid, as_of_utc=NOW
        )
        is True
    )
    snap = store.view_snapshot_v2().snapshot
    assert snap is not None
    assert snap.spxw_plan.status == "refused"
    assert snap.spxw_plan.reason == "evidence-not-admissible"
    assert snap.spx_state.status == "refused"
    assert snap.spx_state.reason == "generation-mismatch"
    assert snap.spx_state.payload is None
    assert snap.spxw_ladder.status == "abstain"
    assert snap.spxw_ladder.reason == "generation-mismatch"
    assert snap.spxw_ladder.payload is None


def test_ws_policy_fallback_cannot_discard_queued_storage_invalidation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Storage invalidation queued during policy fallback must still arrive."""
    clock = _Clock(NOW)
    ents = _entitlements()
    policy = _purpose_policy(ents)
    root = tmp_path / "silver_pol_fb_race"
    _write_synthetic_silver(root, ents)
    reader = DuckDBHistoryReader(StorageLayout(root))
    store = _make_store(clock, ents, policy, storage_probe_interval_ns=0)
    publish_spxw_view_bundle(
        store,
        reader=reader,
        replay_engine=_make_engine(),
        streams=_streams(),
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=NOW,
        right="call",
    )

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    origin = f"http://127.0.0.1:{port}"
    app = create_app(
        {},
        store=store,
        v2_session=_session(origin=origin),
        v2_recheck_interval_s=0.05,
    )
    server = uvicorn.Server(
        uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error")
    )
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    try:
        deadline = time.monotonic() + 5.0
        while not server.started and time.monotonic() < deadline:
            time.sleep(0.02)
        assert server.started

        async def run_race() -> None:
            async with websockets.connect(
                f"ws://127.0.0.1:{port}/v2/stream",
                origin=origin,
                additional_headers={"X-Ceres-Session": _SESSION_TOKEN},
            ) as ws:
                initial = ViewEnvelope.model_validate_json(
                    await asyncio.wait_for(ws.recv(), timeout=3.0)
                )
                assert initial.kind == "snapshot"
                assert initial.snapshot is not None
                assert initial.snapshot.spxw_plan.status == "ok"

                hook_fired = threading.Event()
                probe_results: list[str | None] = []
                orig_fallback = store.v2_fallback_invalidation

                def race_fallback(
                    sub,
                    *,
                    base_revision: int,
                    reason: str,
                    expected_max_revision: int | None = None,
                ):
                    if not hook_fired.is_set() and reason == "purpose-unauthorized":
                        try:
                            # Drain any non-blocking probe started earlier in the
                            # loop before corrupting so the blocking probe below
                            # deterministically observes the corruption.
                            store.probe_active_plan_storage(blocking=True)
                            sorted(root.rglob("*.parquet"))[0].write_bytes(b"corrupt")
                            probe_results.append(
                                store.probe_active_plan_storage(blocking=True)
                            )
                        finally:
                            hook_fired.set()
                    return orig_fallback(
                        sub,
                        base_revision=base_revision,
                        reason=reason,
                        expected_max_revision=expected_max_revision,
                    )

                monkeypatch.setattr(store, "v2_fallback_invalidation", race_fallback)
                # Direct policy swap triggers the silent-feed policy fallback
                # without enqueueing an explicit policy invalidation first.
                store._purpose_policy = _purpose_policy(
                    ents, revoked_policies=(_LIVE_POLICY,)
                )

                assert await asyncio.to_thread(hook_fired.wait, 5.0)
                assert probe_results == ["provenance-unverified"]
                msg = ViewEnvelope.model_validate_json(
                    await asyncio.wait_for(ws.recv(), timeout=5.0)
                )
                assert msg.kind == "invalidation"
                assert msg.reason == "provenance-unverified"
                monkeypatch.setattr(store, "v2_fallback_invalidation", orig_fallback)

        asyncio.run(run_race())
    finally:
        server.should_exit = True
        thread.join(timeout=5.0)


def test_ws_policy_fallback_does_not_advance_last_sent_revision(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fallback must not advance last_sent_revision past an invalidation."""
    clock = _Clock(NOW)
    ents = _entitlements()
    policy = _purpose_policy(ents)
    root = tmp_path / "silver_pol_fb_rev"
    _write_synthetic_silver(root, ents)
    reader = DuckDBHistoryReader(StorageLayout(root))
    store = _make_store(clock, ents, policy, storage_probe_interval_ns=0)
    publish_spxw_view_bundle(
        store,
        reader=reader,
        replay_engine=_make_engine(),
        streams=_streams(),
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=NOW,
        right="call",
    )

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    origin = f"http://127.0.0.1:{port}"
    app = create_app(
        {},
        store=store,
        v2_session=_session(origin=origin),
        v2_recheck_interval_s=0.05,
    )
    server = uvicorn.Server(
        uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error")
    )
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    try:
        deadline = time.monotonic() + 5.0
        while not server.started and time.monotonic() < deadline:
            time.sleep(0.02)
        assert server.started

        async def run_check() -> None:
            async with websockets.connect(
                f"ws://127.0.0.1:{port}/v2/stream",
                origin=origin,
                additional_headers={"X-Ceres-Session": _SESSION_TOKEN},
            ) as ws:
                initial = ViewEnvelope.model_validate_json(
                    await asyncio.wait_for(ws.recv(), timeout=3.0)
                )
                assert initial.kind == "snapshot"
                initial_rev = int(initial.revision)

                hook_fired = threading.Event()
                fallback_revs: list[int] = []
                orig_fallback = store.v2_fallback_invalidation

                def bump_and_queue_same_rev(
                    sub,
                    *,
                    base_revision: int,
                    reason: str,
                    expected_max_revision: int | None = None,
                ):
                    if not hook_fired.is_set() and reason == "purpose-unauthorized":
                        try:
                            # Bump snapshot revision strictly above initial_rev before
                            # building the fallback envelope (no invalidation queued).
                            store.set_watchdog(
                                WatchdogObservation(
                                    as_of_ts=NOW,
                                    monitoring_available=True,
                                    code_version=_CODE_VERSION,
                                    alert_id="watchdog:fb-rev-bump",
                                ),
                                WatchdogConfig(
                                    heartbeat_stale_after_ns=60 * _SECOND,
                                    heartbeat_dead_after_ns=120 * _SECOND,
                                    feed_stale_after_ns=60 * _SECOND,
                                ),
                            )
                            result = orig_fallback(
                                sub,
                                base_revision=base_revision,
                                reason=reason,
                                expected_max_revision=expected_max_revision,
                            )
                            assert result is not None
                            inv, _ = result
                            inv_rev = int(inv.revision)
                            assert inv_rev > initial_rev
                            fallback_revs.append(inv_rev)
                            # Queue an explicit invalidation at the same revision as
                            # the fallback to prove last_sent_revision wasn't moved.
                            with store._lock:
                                sub.invalidation_rev = inv_rev
                                sub.queue.put_nowait(
                                    V2Notice(
                                        revision=inv_rev,
                                        kind="invalidation",
                                        reason="provenance-unverified",
                                    )
                                )
                            return result
                        finally:
                            hook_fired.set()
                    return orig_fallback(
                        sub,
                        base_revision=base_revision,
                        reason=reason,
                        expected_max_revision=expected_max_revision,
                    )

                monkeypatch.setattr(
                    store, "v2_fallback_invalidation", bump_and_queue_same_rev
                )
                store._purpose_policy = _purpose_policy(
                    ents, revoked_policies=(_LIVE_POLICY,)
                )

                assert await asyncio.to_thread(hook_fired.wait, 5.0)
                first = ViewEnvelope.model_validate_json(
                    await asyncio.wait_for(ws.recv(), timeout=5.0)
                )
                assert first.kind == "invalidation"
                assert first.reason == "purpose-unauthorized"
                assert int(first.revision) == fallback_revs[0]

                second = ViewEnvelope.model_validate_json(
                    await asyncio.wait_for(ws.recv(), timeout=5.0)
                )
                assert second.kind == "invalidation"
                assert second.reason == "provenance-unverified"
                assert int(second.revision) == fallback_revs[0]

                receiver = V2StreamReceiver()
                assert receiver.apply(initial) is True
                assert receiver.spx_state is not None
                assert receiver.spx_state.status == "ok"
                assert receiver.spxw_ladder is not None
                assert receiver.spxw_ladder.status == "ok"
                assert receiver.spxw_plan is not None
                assert receiver.spxw_plan.status == "ok"

                assert receiver.apply(first) is True
                assert receiver.snapshot is None
                assert receiver.spx_state is None
                assert receiver.spxw_ladder is None
                assert receiver.spxw_plan is None
                assert receiver.invalidation_reason == "purpose-unauthorized"
                assert receiver.invalidation_reasons == ("purpose-unauthorized",)

                assert receiver.apply(second) is True
                assert receiver.snapshot is None
                assert receiver.spx_state is None
                assert receiver.spxw_ladder is None
                assert receiver.spxw_plan is None
                assert receiver.invalidation_reason == "provenance-unverified"
                assert receiver.invalidation_reasons == (
                    "purpose-unauthorized",
                    "provenance-unverified",
                )
                monkeypatch.setattr(store, "v2_fallback_invalidation", orig_fallback)

        asyncio.run(run_check())
    finally:
        server.should_exit = True
        thread.join(timeout=5.0)


def test_v2_reference_receiver_same_revision_invalidations_and_recovery(
    tmp_path: Path,
) -> None:
    """Reference v2 receiver retains explicit storage failure reason at same rev."""
    clock = _Clock(NOW)
    ents = _entitlements()
    policy = _purpose_policy(ents)
    root = tmp_path / "silver_receiver"
    _write_synthetic_silver(root, ents)
    reader = DuckDBHistoryReader(StorageLayout(root))
    store = _make_store(clock, ents, policy, storage_probe_interval_ns=0)
    bundle = publish_spxw_view_bundle(
        store,
        reader=reader,
        replay_engine=_make_engine(),
        streams=_streams(),
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=NOW,
        right="call",
    )
    snap_r1 = store.view_snapshot_v2()
    assert snap_r1.kind == "snapshot"
    assert snap_r1.snapshot is not None
    r1 = int(snap_r1.revision)
    r2 = r1 + 1
    epoch = snap_r1.epoch
    health = snap_r1.snapshot.health

    def _inv(
        rev: int,
        reason: str,
        *,
        invalidate_all: bool = True,
        changed_sections: tuple[str, ...] = ("spx_state", "spxw_ladder", "spxw_plan"),
        ep: str = epoch,
    ) -> ViewEnvelope:
        from ceres_bridge.protocol_v2 import ViewDeltaV2

        return ViewEnvelope(
            kind="invalidation",
            epoch=ep,
            revision=rev,
            base_revision=r1,
            as_of_utc=NOW,
            reason=reason,
            delta=ViewDeltaV2(
                epoch=ep,
                base_revision=r1,
                revision=rev,
                as_of_utc=NOW,
                changed_sections=changed_sections,  # type: ignore[arg-type]
                health=health,
                invalidate_all=invalidate_all,
                reason=reason,
            ),
        )

    # 1. Fallback invalidation followed by explicit storage invalidation at same rev.
    rx = V2StreamReceiver()
    assert rx.apply(snap_r1) is True
    assert rx.spx_state is not None and rx.spxw_ladder is not None
    assert rx.spxw_plan is not None

    fb_r2 = _inv(r2, "purpose-unauthorized")
    exp_r2 = _inv(r2, "provenance-unverified")
    assert rx.apply(fb_r2) is True
    assert rx.snapshot is None
    assert rx.spx_state is None
    assert rx.spxw_ladder is None
    assert rx.spxw_plan is None
    assert rx.invalidation_reason == "purpose-unauthorized"

    assert rx.apply(exp_r2) is True
    assert rx.snapshot is None
    assert rx.spx_state is None
    assert rx.spxw_ladder is None
    assert rx.spxw_plan is None
    assert rx.invalidation_reason == "provenance-unverified"
    assert rx.invalidation_reasons == (
        "purpose-unauthorized",
        "provenance-unverified",
    )

    # 2. Reverse order at the same revision still retains explicit storage reason.
    rx_rev = V2StreamReceiver()
    assert rx_rev.apply(snap_r1) is True
    assert rx_rev.apply(exp_r2) is True
    assert rx_rev.apply(fb_r2) is True
    assert rx_rev.invalidation_reason == "provenance-unverified"
    assert rx_rev.invalidation_reasons == (
        "provenance-unverified",
        "purpose-unauthorized",
    )

    # 3. Same-rev/older snapshots and older invalidations are rejected.
    snap_r2 = ViewEnvelope(
        kind="snapshot",
        epoch=epoch,
        revision=r2,
        as_of_utc=snap_r1.as_of_utc,
        expires_at_utc=snap_r1.expires_at_utc,
        snapshot=snap_r1.snapshot.model_copy(update={"revision": str(r2)}),
    )
    assert rx.apply(snap_r2) is False
    assert rx.apply(snap_r1) is False
    assert rx.apply(_inv(r1, "sentinel-not-green")) is False
    assert rx.snapshot is None
    assert rx.spxw_plan is None
    assert rx.invalidation_reason == "provenance-unverified"

    # 4. Partial invalidation clears only changed_sections and snapshot.
    rx_partial = V2StreamReceiver()
    assert rx_partial.apply(snap_r1) is True
    partial_r2 = _inv(
        r2,
        "provenance-unverified",
        invalidate_all=False,
        changed_sections=("spxw_plan",),
    )
    assert rx_partial.apply(partial_r2) is True
    assert rx_partial.snapshot is None
    assert rx_partial.spxw_plan is None
    assert rx_partial.spx_state is not None
    assert rx_partial.spxw_ladder is not None

    # 5. resnapshot_required clears view; cannot lift invalidated_revision fence.
    resnap_same = ViewEnvelope(
        kind="resnapshot_required",
        epoch=epoch,
        revision=r2,
        as_of_utc=NOW,
        reason="slow-subscriber-overflow",
    )
    assert rx.apply(resnap_same) is True
    assert rx.needs_resnapshot is True
    assert rx.apply(snap_r2) is False
    assert rx.snapshot is None
    assert rx.invalidation_reason == "provenance-unverified"

    # Without prior invalidation, overflow resnapshot allows immediate same-rev snap.
    rx_ovf = V2StreamReceiver()
    assert rx_ovf.apply(snap_r1) is True
    resnap_r1 = ViewEnvelope(
        kind="resnapshot_required",
        epoch=epoch,
        revision=r1,
        as_of_utc=NOW,
        reason="slow-subscriber-overflow",
    )
    assert rx_ovf.apply(resnap_r1) is True
    assert rx_ovf.snapshot is None
    assert rx_ovf.apply(snap_r1) is True
    assert rx_ovf.needs_resnapshot is False
    assert rx_ovf.spxw_plan is not None

    # Epoch change resets invalidated_revision and allows fresh snapshot.
    rx_ep = V2StreamReceiver()
    assert rx_ep.apply(snap_r1) is True
    assert rx_ep.apply(exp_r2) is True
    new_epoch = f"{epoch}-restart"
    assert (
        rx_ep.apply(
            ViewEnvelope(
                kind="resnapshot_required",
                epoch=new_epoch,
                revision=1,
                as_of_utc=NOW,
                reason="epoch-changed",
            )
        )
        is True
    )
    snap_new_ep = ViewEnvelope(
        kind="snapshot",
        epoch=new_epoch,
        revision=1,
        as_of_utc=snap_r1.as_of_utc,
        expires_at_utc=snap_r1.expires_at_utc,
        snapshot=snap_r1.snapshot.model_copy(
            update={"epoch": new_epoch, "revision": "1"}
        ),
    )
    assert rx_ep.apply(snap_new_ep) is True
    assert rx_ep.invalidation_reason is None
    assert rx_ep.invalidation_reasons == ()
    assert rx_ep.spxw_plan is not None

    # 6. Strictly newer coherent snapshot (r3 > r2) restores the view.
    newer_frame = bundle.frame.model_copy(update={"correlation_id": "corr:r3-recovery"})
    store.publish_frame(newer_frame, sources=bundle.frame_sources)
    snap_r3 = store.view_snapshot_v2()
    assert snap_r3.kind == "snapshot"
    assert int(snap_r3.revision) >= r2
    if int(snap_r3.revision) == r2:
        snap_r3 = ViewEnvelope(
            kind="snapshot",
            epoch=snap_r3.epoch,
            revision=r2 + 1,
            as_of_utc=snap_r3.as_of_utc,
            expires_at_utc=snap_r3.expires_at_utc,
            snapshot=snap_r3.snapshot.model_copy(  # type: ignore[union-attr]
                update={"revision": str(r2 + 1)}
            ),
        )
    assert rx.apply(snap_r3) is True
    assert rx.snapshot is not None
    assert rx.spx_state is not None
    assert rx.invalidation_reason is None
    assert rx.invalidation_reasons == ()
    assert rx.needs_resnapshot is False


def test_v2_receiver_resnapshot_minimum_revision_and_pending_invalidation(
    tmp_path: Path,
) -> None:
    """resnapshot_required sets a recovery minimum without dropping invalidations."""
    from ceres_bridge.protocol_v2 import ViewDeltaV2

    clock = _Clock(NOW)
    ents = _entitlements()
    policy = _purpose_policy(ents)
    root = tmp_path / "silver_resnap_min"
    _write_synthetic_silver(root, ents)
    reader = DuckDBHistoryReader(StorageLayout(root))
    store = _make_store(clock, ents, policy, storage_probe_interval_ns=0)
    publish_spxw_view_bundle(
        store,
        reader=reader,
        replay_engine=_make_engine(),
        streams=_streams(),
        sentinel_request_factory=_sentinel_factory,
        as_of_utc=NOW,
        right="call",
    )
    base = store.view_snapshot_v2()
    assert base.kind == "snapshot"
    assert base.snapshot is not None
    epoch = base.epoch
    health = base.snapshot.health

    def _snap(rev: int) -> ViewEnvelope:
        return ViewEnvelope(
            kind="snapshot",
            epoch=epoch,
            revision=rev,
            as_of_utc=base.as_of_utc,
            expires_at_utc=base.expires_at_utc,
            snapshot=base.snapshot.model_copy(  # type: ignore[union-attr]
                update={"revision": str(rev)}
            ),
        )

    def _inv(rev: int, reason: str, base_rev: int = 10) -> ViewEnvelope:
        return ViewEnvelope(
            kind="invalidation",
            epoch=epoch,
            revision=rev,
            base_revision=base_rev,
            as_of_utc=NOW,
            reason=reason,
            delta=ViewDeltaV2(
                epoch=epoch,
                base_revision=base_rev,
                revision=rev,
                as_of_utc=NOW,
                changed_sections=("spx_state", "spxw_ladder", "spxw_plan"),
                health=health,
                invalidate_all=True,
                reason=reason,
            ),
        )

    def _resnap(rev: int) -> ViewEnvelope:
        return ViewEnvelope(
            kind="resnapshot_required",
            epoch=epoch,
            revision=rev,
            as_of_utc=NOW,
            reason="slow-subscriber-overflow",
        )

    # 1. snapshot(10) -> resnapshot_required(12) -> snapshot(11) stays cleared.
    rx = V2StreamReceiver()
    assert rx.apply(_snap(10)) is True
    assert rx.apply(_resnap(12)) is True
    assert rx.resnapshot_min_revision == 12
    assert rx.apply(_snap(11)) is False
    assert rx.snapshot is None
    assert rx.spx_state is None
    assert rx.spxw_ladder is None
    assert rx.spxw_plan is None
    assert rx.needs_resnapshot is True
    assert rx.resnapshot_min_revision == 12

    # 2. snapshot(12) recovers when no invalidation blocks it.
    assert rx.apply(_snap(12)) is True
    assert rx.snapshot is not None
    assert rx.spxw_plan is not None
    assert rx.needs_resnapshot is False
    assert rx.resnapshot_min_revision is None
    assert rx.last_revision == 12

    # 3a. Pending explicit invalidation at 11 (< resnapshot_min_revision=12) survives.
    rx_a = V2StreamReceiver()
    assert rx_a.apply(_snap(10)) is True
    assert rx_a.apply(_resnap(12)) is True
    assert rx_a.apply(_inv(11, "provenance-unverified")) is True
    assert rx_a.snapshot is None
    assert rx_a.spxw_plan is None
    assert rx_a.invalidation_reason == "provenance-unverified"
    assert rx_a.resnapshot_min_revision == 12
    assert rx_a.apply(_snap(11)) is False
    assert rx_a.apply(_snap(12)) is True
    assert rx_a.snapshot is not None
    assert rx_a.invalidation_reason is None
    assert rx_a.resnapshot_min_revision is None

    # 3b. Pending invalidation at 12 blocks snapshot(12); snapshot(13) recovers.
    rx_b = V2StreamReceiver()
    assert rx_b.apply(_snap(10)) is True
    assert rx_b.apply(_resnap(12)) is True
    assert rx_b.apply(_inv(12, "provenance-unverified")) is True
    assert rx_b.invalidation_reason == "provenance-unverified"
    assert rx_b.apply(_snap(12)) is False
    assert rx_b.snapshot is None
    assert rx_b.apply(_snap(13)) is True
    assert rx_b.snapshot is not None
    assert rx_b.invalidation_reason is None
    assert rx_b.resnapshot_min_revision is None
