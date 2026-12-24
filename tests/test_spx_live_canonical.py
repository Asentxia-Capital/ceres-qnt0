"""Actual storage/replay/bridge path exercised only with synthetic inputs/rights."""

import datetime as dt
import hashlib
from dataclasses import replace
from decimal import Decimal

import pytest
from test_moomoo_history import (
    _make_bar_row,
    _ny_ns,
    _synthetic_entitlements,
    _synthetic_policy,
)
from test_spxw_publisher import _timestamp_contract

from ceres_bridge import BridgeStore
from ceres_contracts import EntitlementRegistry
from ceres_contracts.provider_governance import PurposePolicyExtension
from ceres_features.config import FeatureEngineConfig, StreamCapability
from ceres_features.models import StreamKey
from ceres_feed_moomoo.canonical import GovernedSpxSink, PermissionBinding, SpxAuthority
from ceres_feed_moomoo.history import decode_spx_kline_bar
from ceres_feed_moomoo.live_sentinel import SpxSentinelFactory
from ceres_feed_moomoo.models import FeedError, load_config
from ceres_feed_moomoo.streaming import SpxTick, StreamBatch
from ceres_registry import Registry, load_registry
from ceres_replay import ReplayCheckpointAuthenticator, ReplayEngine
from ceres_sentinel.models import DependencyRequirement, SentinelConfiguration

NOW = _ny_ns(2026, 12, 23, 10, 0)


def policy(now=NOW, cash=True):
    base = _synthetic_entitlements(now).records[0]
    row = base.model_copy(
        update={
            "source": "moomoo",
            "entitlement_policy": "entitlement:moomoo-synthetic",
        }
    )
    entitlements = EntitlementRegistry(schema_version="1.0.0", records=(row,))
    purposes = PurposePolicyExtension(
        schema_version="2.1.0",
        grants=tuple(
            g.model_copy(
                update={
                    "source": "moomoo",
                    "entitlement_policy": row.entitlement_policy,
                }
            )
            for g in _synthetic_policy(now).grants
        ),
    )
    contracts = {}
    for kind, event_field in [("bar", "time_key"), ("index-level", "update_time")]:
        contract = _timestamp_contract("moomoo", kind)
        mappings = tuple(
            m.model_copy(
                update={
                    "source_field": event_field,
                    "timezone": "America/New_York",
                    "precision": "second",
                }
            )
            if m.canonical_field == "event_time_utc"
            else m.model_copy(
                update={
                    "mapping_kind": "system-receipt",
                    "source_field": None,
                    "timezone": "UTC",
                    "precision": "nanosecond",
                }
            )
            if m.canonical_field == "available_time_utc"
            else m
            for m in contract.mappings
        )
        contracts[kind] = contract.model_copy(
            update={
                "mappings": mappings,
                "reviewed_at_utc": now - 86400000000000,
                "expires_at_utc": now + 86400000000000,
            }
        )
    registry = load_registry()
    if cash:
        selected = registry.select_instrument("SPX", now).document
        calendars = []
        instruments = []
        for revisions in registry._calendars.values():
            for resolved in revisions:
                doc = resolved.document
                if doc.series_id == selected.session_calendar_series:
                    sessions = tuple(
                        session.model_copy(
                            update={
                                "windows": tuple(
                                    window.model_copy(update={"end_local": "16:00"})
                                    for window in session.windows
                                )
                            }
                        )
                        if session.kind == "rth"
                        else session
                        for session in doc.sessions
                    )
                    doc = doc.model_copy(update={"sessions": sessions})
                calendars.append(resolved.model_copy(update={"document": doc}))
        for revisions in registry._instruments.values():
            for resolved in revisions:
                doc = resolved.document
                if doc.canonical_symbol == "SPX":
                    doc = doc.model_copy(
                        update={"product_type": "index", "source_symbol": "US..SPX"}
                    )
                instruments.append(resolved.model_copy(update={"document": doc}))
        registry = Registry(tuple(calendars), tuple(instruments))
    permission = PermissionBinding(
        symbol="US..SPX",
        transport="desktop-sdk",
        delivery="real-time",
        verification_status="owner-confirmed",
        evidence_refs=("synthetic:permission-session-binding",),
        reviewed_at_utc=now - 1,
        expires_at_utc=now + 86400000000000,
    )
    return SpxAuthority(entitlements, purposes, contracts, registry, permission)


def sentinel(authority):
    common = dict(schema_version="1.0.0", evidence_refs=("synthetic:approved-runtime",))
    rights = DependencyRequirement(
        dependency_id="dependency:spx-rights",
        kind="entitlement",
        source="moomoo",
        entitlement_policy=authority.entitlement().entitlement_policy,
        data_classification="normalized",
        required_right="storage",
        **common,
    )
    session = DependencyRequirement(
        dependency_id="dependency:spx-session",
        kind="session",
        source="registry",
        canonical_symbol="SPX",
        allowed_open_sessions=("rth",),
        **common,
    )
    feed = DependencyRequirement(
        dependency_id="dependency:spx-quote",
        kind="provider-feed",
        source="moomoo",
        canonical_symbol="SPX",
        expected_source_symbols=("US..SPX",),
        **common,
    )

    def config(name, deps):
        return SentinelConfiguration(
            schema_version="1.0.0",
            configuration_id=name,
            required_dependencies=deps,
            thresholds=load_config().sentinel_thresholds,
            amber_certainty_multiplier="0.5",
        )

    return SpxSentinelFactory(
        authority.entitlements,
        config("configuration:spx-history", (rights, session)),
        config("configuration:spx-live", (rights, session, feed)),
        (),
    )


@pytest.fixture
def runtime(tmp_path):
    authority = policy()
    clock = [NOW]
    store = BridgeStore(
        entitlements=authority.entitlements,
        purpose_policy=authority.purposes,
        clock=lambda: clock[0],
    )
    store.set_registry(authority.registry)
    replay = ReplayEngine(
        code_version="a" * 40,
        registry=authority.registry,
        checkpoint_authenticator=ReplayCheckpointAuthenticator(
            hashlib.sha256(b"synthetic-stream-test-only").digest()
        ),
    )
    config = FeatureEngineConfig(
        max_retained_observations_per_stream=1000,
        reseed_after_observations=2,
        capabilities=tuple(
            sorted(
                StreamCapability(
                    stream=StreamKey(
                        source="moomoo", canonical_symbol="SPX", record_type=kind
                    ),
                    max_age_ns=86400000000000 if kind == "bar" else 15000000000,
                )
                for kind in ("bar", "index-level")
            )
        ),
    )
    holder = [authority]
    sink = GovernedSpxSink(
        tmp_path / "silver",
        lambda: holder[0],
        store,
        replay,
        sentinel(authority),
        config,
        clock=lambda: clock[0],
    )
    return sink, store, holder, clock


def bar():
    raw = _make_bar_row("2026-12-23 09:35:00")
    raw["ts_publish"] = _ny_ns(2026, 12, 23, 9, 35) + 500000000
    return decode_spx_kline_bar(raw, now_utc_ns=NOW, received_time_utc=NOW)


def tick(now=NOW, price="5902.5", **patch):
    raw = {
        "code": "US..SPX",
        "update_time": dt.datetime.fromtimestamp(now / 1e9, dt.UTC)
        .astimezone(__import__("zoneinfo").ZoneInfo("America/New_York"))
        .strftime("%Y-%m-%d %H:%M:%S"),
        "ts_publish": now,
        "last_price": price,
        "bid_price": "5902",
        "ask_price": "5903",
        "bid_size": "2",
        "ask_size": "3",
        "stock_status": "NORMAL",
        **patch,
    }
    return SpxTick(now, now, Decimal(price), raw)


def bootstrap(sink):
    sink.consume(StreamBatch((bar(),), (), None, NOW, 1))


def test_real_mode_quality_and_recovery_cannot_be_enabled_by_config(runtime):
    from ceres_contracts.contracts import MarketEvent

    sink, store, holder, _ = runtime
    rec = sink._bar_record(holder[0], bar())
    assert MarketEvent.model_validate_json(rec.payload_json).quality_state == "unknown"
    with pytest.raises(FeedError, match="stream-source-quality-unverified"):
        bootstrap(sink)
    assert not sink.root.exists() and store.frame() is None
    assert store._snapshot.sentinel == "RED" and sink._poisoned


@pytest.mark.parametrize(
    "gate", ["storage", "display", "grants", "permission", "timestamp", "cash-calendar"]
)
def test_every_authority_gate_refuses_before_disk(runtime, gate):
    sink, store, holder, _ = runtime
    p = holder[0]
    if gate in {"storage", "display"}:
        row = p.entitlement().model_copy(update={gate + "_right": "denied"})
        p = replace(
            p, entitlements=p.entitlements.model_copy(update={"records": (row,)})
        )
    elif gate == "grants":
        p = replace(p, purposes=PurposePolicyExtension(schema_version="2.1.0"))
    elif gate == "permission":
        p = replace(
            p, permission=p.permission.model_copy(update={"delivery": "delayed"})
        )
    elif gate == "timestamp":
        p = replace(p, contracts={})
    else:
        p = replace(p, registry=load_registry())
    holder[0] = p
    with pytest.raises((FeedError, PermissionError, ValueError)):
        bootstrap(sink)
    assert not sink.root.exists() and store.frame() is None


def test_missing_provider_publication_field_and_forming_bars_refuse(runtime):
    sink, store, _, _ = runtime
    b = bar()
    raw = dict(b.source_fields)
    raw.pop("ts_publish")
    with pytest.raises(FeedError):
        sink.consume(StreamBatch((replace(b, source_fields=raw),), (), None, NOW, 1))
    assert not sink.root.exists()


def test_operator_red_is_not_changed_by_failed_quality_admission(runtime):
    sink, store, _, _ = runtime
    store.set_sentinel("RED")
    with pytest.raises(FeedError):
        bootstrap(sink)
    assert store.frame() is None and store._snapshot.sentinel == "RED"


def test_unscoped_strings_cannot_become_recovery_evidence():
    authority = policy()
    factory = sentinel(authority)
    with pytest.raises(FeedError, match="recovery-evidence-invalid"):
        SpxSentinelFactory(
            authority.entitlements,
            factory.bar_configuration,
            factory.quote_configuration,
            ("not-a-proof",),
        )
