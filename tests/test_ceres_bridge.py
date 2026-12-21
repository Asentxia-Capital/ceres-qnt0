"""Read-only cockpit bridge: loopback, authority, abstain, and quant provenance."""

from __future__ import annotations

import asyncio
import datetime as dt
import math
import os
from dataclasses import replace
from decimal import Decimal
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient
from p2_features_fixtures import (
    make_config,
    make_disposition,
    make_index_level_body,
    make_option_quote_body,
    make_rate_body,
    make_storage_record,
)

from ceres_bridge import (
    BridgeStore,
    PlanEvidence,
    SourceInput,
    assert_loopback_host,
    create_app,
    serve,
)
from ceres_bridge.models import (
    HealthResponse,
    LadderQuote,
    LadderRequest,
    SpxStateFrame,
    SpxwLadderResponse,
    SpxwPlanResponse,
)
from ceres_bridge.plan_evidence import RATE_CONVENTION, PlanEvidenceRefusal
from ceres_bridge.snapshot import compose_spx_state
from ceres_contracts import (
    DuckDBHistoryReader,
    ParquetSegmentStorage,
    StorageLayout,
)
from ceres_contracts.authority import AuthorityBoundary
from ceres_contracts.contracts import Bar, PriceValue
from ceres_contracts.provider_governance import (
    EntitlementRegistry,
    ProviderEntitlement,
    PurposeGrant,
    PurposePolicyExtension,
    load_yaml_model,
)
from ceres_contracts.storage_contracts import value_body_digest
from ceres_features.config import StreamCapability
from ceres_features.models import (
    AdmittedObservation,
    FeatureValue,
    FeatureWatermark,
    ObservationBody,
    StreamKey,
)
from ceres_features.ood import BarPoint
from ceres_features.price_structure import (
    PriceStructureConfig,
    SegmentedBar,
    SegmentedBars,
)
from ceres_features.state_engine import build_market_state
from ceres_features.watermark import admit
from ceres_feed_moomoo import FeedError, admit_live_alerting_snapshot
from ceres_feed_moomoo.feed import vendor_update_ns
from ceres_guardian.models import WatchdogConfig, WatchdogObservation
from ceres_quant import (
    exact_from_float,
    price_european,
    solve_iv_european,
    years_between_utc_ns,
)
from ceres_ranking import SpxwIntradayInputs, resolve_spxw_zero_dte
from ceres_registry import load_registry

ROOT = Path(__file__).resolve().parents[1]


class _ServerClock:
    instant = 0


def _ns(text: str) -> int:
    instant = dt.datetime.fromisoformat(text)
    delta = instant.astimezone(dt.UTC) - dt.datetime(1970, 1, 1, tzinfo=dt.UTC)
    seconds = delta.days * 86400 + delta.seconds
    return seconds * 1_000_000_000 + delta.microseconds * 1000


NOW = _ns("2026-12-15T16:00:01+00:00")
_ServerClock.instant = NOW


@pytest.fixture(autouse=True)
def _freeze_server_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    def _fixed_now_ns() -> int:
        return _ServerClock.instant

    monkeypatch.setattr("ceres_registry.timeutil.server_now_ns", _fixed_now_ns)
    monkeypatch.setattr("ceres_bridge.store.server_now_ns", _fixed_now_ns)
    monkeypatch.setattr("ceres_bridge.publisher.server_now_ns", _fixed_now_ns)


RATE = Decimal("0.05")
FORWARD = Decimal("5000")
STRIKE = Decimal("5000")


TEST_SOURCE = (SourceInput("test-feed", "SPX"),)


def _test_entitlement(**overrides: object) -> ProviderEntitlement:
    return ProviderEntitlement.model_validate(
        {
            "schema_version": "1.0.0",
            "source": "test-feed",
            "entitlement_policy": "entitlement:test-feed",
            "data_classification": "raw-provider",
            "delivery_mode": "live",
            "delay_seconds": 0,
            "storage_right": "allowed",
            "display_right": "allowed",
            "retention_right": "denied",
            "redistribution_right": "denied",
            "provider_payload_right": "denied",
            "rate_limits": (),
            "live_history_schema_consistent": "unknown",
            "verification_status": "verified",
            "evidence_refs": ("synthetic test fixture",),
            "reviewed_at_utc": NOW - 1,
            "expires_at_utc": NOW + 10**12,
            **overrides,
        }
    )


def _authorized_store(
    *,
    allow_compute: bool = True,
    extra_entitlements: tuple[ProviderEntitlement, ...] = (),
    **overrides: object,
) -> BridgeStore:
    entitlement = _test_entitlement(**overrides)
    purposes = [("derived_use", "derived")]
    if allow_compute:
        purposes.append(("local_compute", "raw-provider"))
    return BridgeStore(
        entitlements=EntitlementRegistry(
            schema_version="1.0.0", records=(entitlement, *extra_entitlements)
        ),
        purpose_policy=PurposePolicyExtension(
            schema_version="2.1.0",
            grants=tuple(
                PurposeGrant(
                    schema_version="2.1.0",
                    source=entitlement.source,
                    entitlement_policy=entitlement.entitlement_policy,
                    purpose=purpose,
                    artifact_classes=(artifact,),
                    decision="allowed",
                    verification_status="verified",
                    evidence_refs=entitlement.evidence_refs,
                    reviewed_at_utc=entitlement.reviewed_at_utc,
                    expires_at_utc=entitlement.expires_at_utc,
                )
                for purpose, artifact in purposes
            ),
        ),
    )


def _get(
    app: object, path: str, headers: dict[str, str] | None = None
) -> httpx.Response:
    async def run() -> httpx.Response:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://localhost"
        ) as client:
            return await client.get(path, headers=headers)

    return asyncio.run(run())


def _app(store: BridgeStore | None = None):
    return create_app(environment={}, store=store)


def test_loopback_bind_rejects_external_hosts() -> None:
    for host in ("127.0.0.1", "localhost", "::1"):
        assert assert_loopback_host(host) == host
    for host in ("0.0.0.0", "10.1.2.3", "example.com", "127.0.0.2", ""):
        with pytest.raises(ValueError, match="non-loopback"):
            assert_loopback_host(host)


def test_serve_refuses_external_host_before_binding(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fail_run(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("server bind was attempted")

    monkeypatch.setattr("uvicorn.run", fail_run)
    with pytest.raises(ValueError, match="non-loopback"):
        serve("0.0.0.0", 8765)


def test_serve_accepts_loopback_host(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, object] = {}

    def fake_run(application: object, host: str, port: int) -> None:
        seen["host"] = host
        seen["port"] = port
        seen["app"] = application

    monkeypatch.setattr("uvicorn.run", fake_run)
    app = _app()
    serve("::1", 8765, app=app)
    assert seen == {"host": "::1", "port": 8765, "app": app}


def test_startup_authority_boundary_rejects_credential() -> None:
    with pytest.raises(ValueError, match="credential"):
        create_app(environment={"BROKER_EXECUTION_TOKEN": "synthetic"})


def test_startup_reads_the_process_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, object] = {}

    def spy(environment: object, **_kwargs: object) -> AuthorityBoundary:
        seen["environment"] = environment
        return AuthorityBoundary()

    monkeypatch.setattr("ceres_bridge.app.assert_authority_boundary", spy)
    create_app()
    assert seen["environment"] is os.environ


def test_routes_are_read_only() -> None:
    app = _app()
    paths = set()
    for route in app.routes:
        methods = getattr(route, "methods", None)
        path = getattr(route, "path", "")
        paths.add(path)
        if methods is not None:
            assert set(methods) <= {"GET", "HEAD"}
        lowered = path.lower()
        for token in ("order", "stage", "transmit"):
            assert token not in lowered
    assert {
        "/v1/health",
        "/v1/spx/state",
        "/v1/stream",
        "/v1/spxw/ladder",
        "/v1/spxw/plan",
    } <= paths
    source = "\n".join(
        path.read_text(encoding="utf-8")
        for path in (ROOT / "src" / "ceres_bridge").rglob("*.py")
    )
    for token in (".post(", ".put(", ".patch(", ".delete(", "transmit=True"):
        assert token not in source


def test_health_reports_sentinel_and_watchdog() -> None:
    store = _authorized_store()
    response = _get(_app(store), "/v1/health")
    assert response.status_code == 200
    body = HealthResponse.model_validate(response.json())
    assert body.live is True
    assert body.sentinel == "UNKNOWN"
    assert body.watchdog.state == "MONITORING_UNAVAILABLE"
    store.set_sentinel("AMBER")
    store.set_watchdog(
        WatchdogObservation(
            as_of_ts=1_000,
            process_heartbeat_ts=1_000,
            feed_heartbeat_ts=1_000,
            monitoring_available=True,
            code_version="a" * 40,
            alert_id="watchdog:bridge-test",
        ),
        WatchdogConfig(
            heartbeat_stale_after_ns=10,
            heartbeat_dead_after_ns=20,
            feed_stale_after_ns=10,
        ),
    )
    live = HealthResponse.model_validate(_get(_app(store), "/v1/health").json())
    assert live.sentinel == "AMBER"
    assert live.watchdog.state == "LIVE"
    assert live.watchdog.automated_monitoring_available is True


def _price(value: int) -> PriceValue:
    return PriceValue(
        schema_version="1.0.0",
        value=Decimal(value),
        tick_size=Decimal("1"),
        multiplier=Decimal("1"),
        currency="USD",
    )


def _bar(index: int, start: int, prices: tuple[int, int, int, int]) -> Bar:
    end = start + 5
    return Bar(
        schema_version="1.0.0",
        bar_id=f"bar:{index}",
        instrument_id="instrument:spx",
        start_time_utc=start,
        end_time_utc=end,
        event_time_utc=end,
        received_time_utc=end,
        available_time_utc=end,
        open=_price(prices[0]),
        high=_price(prices[1]),
        low=_price(prices[2]),
        close=_price(prices[3]),
        volume=Decimal("1"),
        source="synthetic",
        sequence_number=index,
    )


def _observation(index: int, body: Bar) -> AdmittedObservation:
    return AdmittedObservation(
        stream=StreamKey(source="synthetic", canonical_symbol="SPX", record_type="bar"),
        slot=index,
        record_id=body.bar_id,
        revision=0,
        sequence_number=index,
        event_time_utc=body.event_time_utc,
        available_time_utc=body.available_time_utc,
        correlation_id="corr:spx",
        entitlement_policy="entitlement:synthetic-price",
        snapshot_id=f"snapshot:{index}",
        classifications=("accepted",),
        certainty_multiplier=Decimal("1"),
        analysis_permitted=True,
        sentinel_status="GREEN",
        ingest_gap=False,
        body=body,
    )


def _segmented() -> SegmentedBars:
    sessions = (
        ("2026-12-11", 10, (100, 102, 99, 101)),
        ("2026-12-14", 30, (101, 105, 99, 104)),
        ("2026-12-15", 50, (106, 110, 104, 108)),
    )
    bars = []
    for index, (day, start, prices) in enumerate(sessions):
        body = _bar(index, start, prices)
        bars.append(
            SegmentedBar(
                observation=_observation(index, body),
                session="rth",
                session_date=day,
                session_start_utc=start,
                session_end_utc=start + 20,
                calendar_revision="calendar:test:1",
            )
        )
    return SegmentedBars(
        as_of_utc=100,
        capability=StreamCapability(
            stream=StreamKey(
                source="synthetic", canonical_symbol="SPX", record_type="bar"
            ),
            max_age_ns=1_000,
        ),
        config=PriceStructureConfig(
            atr_fast_period=2,
            atr_slow_period=3,
            orb_bars=1,
            bar_duration_ns=5,
            buffer_atr_mult=Decimal("0"),
        ),
        current_date="2026-12-15",
        bars=tuple(bars),
    )


def _state_frame() -> SpxStateFrame:
    prices = (
        (10, 11, 9, 10),
        (10, 12, 9, 11),
        (12, 20, 10, 18),
        (12, 14, 9, 13),
        (10, 12, 4, 11),
        (11, 13, 9, 12),
        (12, 14, 8, 13),
    )
    bars = tuple(_bar(index, 10 + index * 10, row) for index, row in enumerate(prices))
    levels: list[list[tuple[str, Decimal, int]]] = [[] for _ in bars]
    levels[-1] = [("high", Decimal("11"), bars[-1].start_time_utc - 1)]
    market = build_market_state(
        feature_version="feature:1",
        config_sha256="a" * 64,
        as_of_utc=100,
        primary_symbol="SPX",
        session="rth",
        watermark=FeatureWatermark(
            as_of_utc=100,
            source_watermarks={"synthetic": 100},
            streams=(),
        ),
        sentinel_status="GREEN",
        tradability="active",
        abstain_reasons=(),
        features=(
            FeatureValue(
                name="price.atr_14",
                status="OK",
                value=Decimal("1.5"),
                fresh_until_utc=1_000,
            ),
            FeatureValue(
                name="price.true_range",
                status="OK",
                value=Decimal("2"),
                fresh_until_utc=1_000,
            ),
        ),
        valid_until_utc=1_000,
        registry_revisions=("calendar:cboe-us-options:r1",),
        inputs_sha256="b" * 64,
    )
    points = tuple(
        BarPoint(bar_index=index, value=Decimal("1")) for index in range(10)
    ) + (BarPoint(bar_index=10, value=Decimal("50")),)
    return compose_spx_state(
        bars=bars,
        as_of_utc=100,
        correlation_id="corr:spx",
        sentinel="GREEN",
        source_time_utc=NOW,
        segmented=_segmented(),
        breakout_levels=levels,
        atr_by_bar=(Decimal("1"),) * len(bars),
        novelty_points=points,
        market_state=market,
    )


def test_spx_frame_combines_structure_state_and_novelty() -> None:
    frame = _state_frame()
    assert frame.spx_price == Decimal("13")
    assert frame.price_origin == "completed-bar"
    assert frame.breakout_state == 2
    highs = [swing.value for swing in frame.levels.swings if swing.side == "high"]
    assert Decimal("20") in highs
    assert frame.levels.orb_high == Decimal("110")
    assert frame.levels.orb_low == Decimal("104")
    assert frame.levels.orb_width == Decimal("6")
    assert frame.levels.prior_day is not None
    assert frame.levels.prior_day.close == Decimal("104")
    assert frame.levels.prior_day.previous_close == Decimal("101")
    assert frame.market_state is not None
    assert frame.market_state.primary_symbol == "SPX"
    assert frame.market_state.sentinel_status == "GREEN"
    assert frame.novelty.status == "OOD_ABSTAIN"
    assert frame.ood_novelty is True
    assert frame.sentinel == "GREEN"


def test_stream_pushes_each_completed_frame() -> None:
    store = _authorized_store()
    store.set_sentinel("GREEN")
    app = _app(store)
    first = _state_frame()
    second = compose_spx_state(
        as_of_utc=200,
        source_time_utc=NOW,
        correlation_id="corr:next",
        sentinel="AMBER",
        spx_price=Decimal("14"),
        price_origin="live-alerting-only",
    )
    store.publish_frame(first, sources=TEST_SOURCE)
    with (
        TestClient(app) as client,
        client.websocket_connect("ws://127.0.0.1/v1/stream") as socket,
    ):
        opened = SpxStateFrame.model_validate(socket.receive_json())
        assert opened.frame_id == first.frame_id
        assert opened.breakout_state == 2
        store.publish_frame(second, sources=TEST_SOURCE)
        nxt = SpxStateFrame.model_validate(socket.receive_json())
        assert nxt.frame_id == second.frame_id
        assert nxt.spx_price == Decimal("14")
        assert nxt.price_origin == "live-alerting-only"
        assert nxt.sentinel == "AMBER"


def _quote_pair() -> tuple[Decimal, Decimal, int, float]:
    found = resolve_spxw_zero_dte(load_registry(), NOW)
    assert isinstance(found, tuple)
    _day, expiry = found
    tte = years_between_utc_ns(NOW, expiry)
    discount = math.exp(-float(RATE) * tte)
    priced = price_european(
        "call",
        forward=float(FORWARD),
        strike=float(STRIKE),
        discount_factor=discount,
        tte_years=tte,
        volatility=0.2,
    )
    assert priced.price is not None
    mid = exact_from_float(priced.price)
    return mid - Decimal("0.05"), mid + Decimal("0.05"), expiry, discount


def _ladder_request(**overrides: object) -> LadderRequest:
    bid, ask, _expiry, _discount = _quote_pair()
    payload: dict[str, object] = {
        "sentinel": "GREEN",
        "feed": "fresh",
        "as_of_utc": NOW,
        "source_time_utc": NOW,
        "correlation_id": "corr:ladder",
        "forward": FORWARD,
        "rate": RATE,
        "quotes": (
            LadderQuote(
                right="call",
                strike=STRIKE,
                bid=bid,
                ask=ask,
                source_time_utc=NOW,
            ),
        ),
    }
    payload.update(overrides)
    return LadderRequest.model_validate(payload)


def _plan_inputs(**overrides: object) -> SpxwIntradayInputs:
    bid, ask, _expiry, _discount = _quote_pair()
    payload: dict[str, object] = {
        "sentinel": "GREEN",
        "feed": "fresh",
        "as_of_utc": NOW,
        "source_time_utc": NOW,
        "correlation_id": "corr:plan",
        "right": "call",
        "strike": STRIKE,
        "spot": FORWARD,
        "forward": FORWARD,
        "rate": RATE,
        "bid": bid,
        "ask": ask,
        "session_low": Decimal("4990"),
        "session_high": Decimal("5010"),
        "atr": Decimal("10"),
    }
    payload.update(overrides)
    return SpxwIntradayInputs.model_validate(payload)


def _plan_evidence(*, quote_age_seconds: int = 0) -> PlanEvidence:
    second = 1_000_000_000
    bid, ask, _, _ = _quote_pair()
    option_fields = {
        "expiration_date": "2026-12-15",
        "bid": str(bid),
        "ask": str(ask),
    }
    quote_time = NOW - quote_age_seconds * second - 10
    observations: list[tuple[ObservationBody, str, str, int]] = [
        (
            make_option_quote_body(record_id="event:call", **option_fields),
            "option-quote",
            "SPXW",
            quote_time,
        ),
        (
            make_option_quote_body(
                record_id="event:put", option_right="put", **option_fields
            ),
            "option-quote",
            "SPXW",
            quote_time,
        ),
        (
            make_index_level_body(record_id="event:spot", level=str(FORWARD)),
            "index-level",
            "SPX",
            quote_time,
        ),
        (
            make_rate_body(record_id="event:rate", canonical_symbol="USD").model_copy(
                update={"value": RATE, "convention": RATE_CONVENTION}
            ),
            "rate",
            "USD",
            NOW - second,
        ),
    ]
    opened = _ns("2026-12-15T14:30:00+00:00")
    for index in range(18):
        start = opened + index * 300 * second
        end = start + 300 * second
        bar = _bar(index, start, (5000, 5010, 4990, 5000)).model_copy(
            update={
                "source": "test-feed",
                "sequence_number": index + 5,
                "end_time_utc": end,
                "event_time_utc": end,
                "received_time_utc": end,
                "available_time_utc": end + 2,
            }
        )
        observations.append((bar, "bar", "SPX", end))

    dispositions = []
    records = []
    for index, (body, record_type, symbol, event_time) in enumerate(observations, 1):
        record = make_storage_record(
            record_type=record_type,
            canonical_symbol=symbol,
            source="test-feed",
            entitlement_policy="entitlement:test-feed",
            record_id=body.bar_id if isinstance(body, Bar) else body.record_id,
            event_time_utc=event_time,
            available_time_utc=event_time + 2,
            sequence_number=index,
        )
        raw = body.model_dump_json()
        record = record.model_copy(
            update={"value_body_json": raw, "value_body_sha256": value_body_digest(raw)}
        )
        records.append(record)
        dispositions.append(
            make_disposition(record, arrival_index=index, order_index=index)
        )
    batch = admit(
        [dispositions],
        as_of_utc=NOW,
        config=make_config(max_retained_observations_per_stream=30),
    )
    admitted = {item.record_id: item for log in batch.logs for item in log.observations}
    return PlanEvidence(
        right="call",
        call=admitted["event:call"],
        put=admitted["event:put"],
        spot=admitted["event:spot"],
        rate=admitted["event:rate"],
        bars=tuple(admitted[f"bar:{index}"] for index in range(18)),
        records=tuple(records),
    )


def _commit_plan_evidence(
    tmp_path: Path, *, quote_age_seconds: int = 0
) -> tuple[PlanEvidence, DuckDBHistoryReader]:
    evidence = _plan_evidence(quote_age_seconds=quote_age_seconds)
    entitlements = EntitlementRegistry(
        schema_version="1.0.0",
        records=(
            _test_entitlement(
                data_classification="normalized",
                storage_right="allowed",
                retention_right="allowed",
                retention_days=30,
            ),
        ),
    )
    by_type: dict[str, list[object]] = {}
    for record in evidence.records:
        by_type.setdefault(record.record_type, []).append(record)
    root = tmp_path / f"bridge_storage_age_{quote_age_seconds}"
    with ParquetSegmentStorage(root) as storage:
        for group in by_type.values():
            storage.write_segment(tuple(group), entitlements, NOW)  # type: ignore[arg-type]
    return evidence, DuckDBHistoryReader(StorageLayout(root))


def test_ladder_provenance_comes_from_ceres_quant() -> None:
    store = _authorized_store()
    store.set_sentinel("GREEN")
    store.set_registry(load_registry())
    store.set_ladder(_ladder_request(), sources=TEST_SOURCE)
    payload = _get(_app(store), "/v1/spxw/ladder").json()
    body = SpxwLadderResponse.model_validate(payload)
    assert body.status == "ok"
    assert body.expiration == dt.date(2026, 12, 15)
    assert len(body.rungs) == 1
    rung = body.rungs[0]
    assert rung.implied_volatility.origin == "internal"
    assert rung.implied_volatility.source == "ceres-quant"
    assert rung.greeks.origin == "internal"
    assert rung.greeks.source == "ceres-quant"
    assert rung.greeks.formula_version == "quant:1"
    bid, ask, expiry, discount = _quote_pair()
    tte = years_between_utc_ns(NOW, expiry)
    market = float((bid + ask) / 2)
    solved = solve_iv_european(
        "call",
        market_price=market,
        forward=float(FORWARD),
        strike=float(STRIKE),
        discount_factor=discount,
        tte_years=tte,
    )
    assert solved.implied_volatility is not None
    assert rung.implied_volatility.implied_volatility == exact_from_float(
        solved.implied_volatility
    )
    assert rung.greeks.volatility_input == rung.implied_volatility.implied_volatility
    assert rung.implied_volatility.implied_volatility != Decimal("9.99")


@pytest.mark.parametrize("sentinel", ["AMBER", "RED", "UNKNOWN"])
def test_ladder_abstains_when_sentinel_is_not_green(sentinel: str) -> None:
    store = _authorized_store()
    store.set_registry(load_registry())
    store.set_ladder(_ladder_request(sentinel=sentinel, quotes=()), sources=TEST_SOURCE)
    payload = _get(_app(store), "/v1/spxw/ladder").json()
    body = SpxwLadderResponse.model_validate(payload)
    assert body.status == "abstain"
    assert body.reason == "sentinel-not-green"
    assert body.rungs == ()


@pytest.mark.parametrize(
    ("feed", "reason"),
    [("stale", "stale-feed"), ("unavailable", "feed-unavailable")],
)
def test_ladder_abstains_when_the_feed_is_not_fresh(feed: str, reason: str) -> None:
    store = _authorized_store()
    store.set_sentinel("GREEN")
    store.set_registry(load_registry())
    store.set_ladder(_ladder_request(feed=feed), sources=TEST_SOURCE)
    payload = _get(_app(store), "/v1/spxw/ladder").json()
    body = SpxwLadderResponse.model_validate(payload)
    assert body.status == "abstain"
    assert body.reason == reason
    assert body.rungs == ()


def test_plan_route_returns_unsized_plan_or_refusal(tmp_path: Path) -> None:
    store = _authorized_store()
    store.set_sentinel("GREEN")
    store.set_registry(load_registry())
    evidence, reader = _commit_plan_evidence(tmp_path)
    store.set_plan_evidence(evidence, reader=reader)
    app = _app(store)
    published = SpxwPlanResponse.model_validate(_get(app, "/v1/spxw/plan").json())
    assert published.status == "ok"
    assert published.plan is not None
    assert published.plan.size_state == "not-sized"
    assert published.plan.contract.root == "SPXW"
    assert published.plan.dte == 0
    with pytest.raises(PlanEvidenceRefusal, match="provenance-unverified"):
        store.set_plan(_plan_inputs(sentinel="RED"), sources=TEST_SOURCE)
    still_ok = SpxwPlanResponse.model_validate(_get(app, "/v1/spxw/plan").json())
    assert still_ok.status == "ok"
    fresh_store = _authorized_store()
    fresh_store.set_sentinel("GREEN")
    fresh_store.set_registry(load_registry())
    fresh_store.set_plan(_plan_inputs(sentinel="RED"), sources=TEST_SOURCE)
    refused = SpxwPlanResponse.model_validate(
        _get(_app(fresh_store), "/v1/spxw/plan").json()
    )
    assert refused.status == "refused"
    assert refused.reason == "provenance-unverified"
    assert refused.plan is None
    stale_evidence, stale_reader = _commit_plan_evidence(tmp_path, quote_age_seconds=16)
    with pytest.raises(PlanEvidenceRefusal, match="stale-feed"):
        store.set_plan_evidence(stale_evidence, as_of_utc=NOW, reader=stale_reader)
    _ServerClock.instant = NOW + 16 * 1_000_000_000
    try:
        stale = SpxwPlanResponse.model_validate(_get(app, "/v1/spxw/plan").json())
        assert stale.status == "refused"
        assert stale.reason == "stale-feed"
        assert stale.plan is None
    finally:
        _ServerClock.instant = NOW


def test_live_alerting_admission_is_opt_in_and_ignores_vendor_greeks() -> None:
    received = NOW
    with pytest.raises(FeedError, match="live-alerting-opt-in-required"):
        admit_live_alerting_snapshot(
            {
                "code": "US..SPX",
                "last_price": "5812.4",
                "update_time": NOW // 1_000_000,
            },
            received_time_utc=received,
        )
    index = admit_live_alerting_snapshot(
        {
            "code": "US..SPX",
            "last_price": "5812.4",
            "update_time": NOW // 1_000_000,
            "option_delta": "0.4",
            "option_implied_volatility": "9.99",
        },
        received_time_utc=received,
        opt_in=True,
    )
    assert index.canonical_symbol == "SPX"
    assert index.last_price == Decimal("5812.4")
    assert index.timestamp_origin == "source_unknown"
    assert index.admission == "live-alerting-only"
    assert index.strict_replay_eligible is False
    assert index.canonical_admission == "blocked"
    assert index.market_event is None
    dumped = index.model_dump()
    assert "option_delta" not in dumped
    assert "option_implied_volatility" not in dumped
    assert dumped.get("last_price") != "9.99"
    option = admit_live_alerting_snapshot(
        {
            "code": "US.SPXW261215C5000000",
            "bid_price": "10.5",
            "ask_price": "11.0",
            "update_time": "2026-12-15T11:00:01-05:00",
            "option_valid": True,
            "option_delta": "0.5",
            "option_implied_volatility": "9.99",
        },
        received_time_utc=received,
        opt_in=True,
    )
    assert option.canonical_symbol == "SPXW"
    assert option.right == "call"
    assert option.strike == Decimal("5000")
    assert option.expiration == dt.date(2026, 12, 15)
    assert option.bid_price == Decimal("10.5")
    assert option.strict_replay_eligible is False
    assert option.admission == "live-alerting-only"
    assert option.timestamp_origin == "source_unknown"
    assert "9.99" not in option.model_dump_json()
    stamped = vendor_update_ns("2026-12-15T11:00:01-05:00")
    assert stamped == option.vendor_update_time_utc
    assert option.source_time_utc == option.vendor_update_time_utc
    feed_source = (ROOT / "src" / "ceres_feed_moomoo" / "feed.py").read_text(
        encoding="utf-8"
    )
    assert "admit_live_alerting_snapshot" not in feed_source


def test_server_clock_rejects_stale_and_future_quotes(tmp_path: Path) -> None:
    store = _authorized_store()
    store.set_sentinel("GREEN")
    store.set_registry(load_registry())
    app = _app(store)
    stale_evidence, stale_reader = _commit_plan_evidence(tmp_path, quote_age_seconds=16)
    with pytest.raises(PlanEvidenceRefusal, match="stale-feed"):
        store.set_plan_evidence(stale_evidence, as_of_utc=NOW, reader=stale_reader)
    evidence, reader = _commit_plan_evidence(tmp_path)
    store.set_plan_evidence(evidence, reader=reader)
    _ServerClock.instant = NOW + 16 * 1_000_000_000
    try:
        stale = SpxwPlanResponse.model_validate(_get(app, "/v1/spxw/plan").json())
        assert stale.status == "refused"
        assert stale.reason == "stale-feed"
        assert stale.plan is None
    finally:
        _ServerClock.instant = NOW
    store.set_ladder(
        _ladder_request(feed="fresh", source_time_utc=NOW + 2 * 1_000_000_000),
        sources=TEST_SOURCE,
    )
    skewed = SpxwLadderResponse.model_validate(_get(app, "/v1/spxw/ladder").json())
    assert skewed.status == "abstain"
    assert skewed.reason == "clock-skew"
    assert skewed.rungs == ()
    store.publish_frame(_state_frame(), sources=TEST_SOURCE)
    _ServerClock.instant = NOW + 16 * 1_000_000_000
    try:
        assert _get(app, "/v1/spx/state").json() is None
    finally:
        _ServerClock.instant = NOW
    aged = NOW - 20 * 1_000_000_000
    with pytest.raises(FeedError, match="vendor-time-stale"):
        admit_live_alerting_snapshot(
            {
                "code": "US..SPX",
                "last_price": "5812.4",
                "update_time": aged // 1_000_000,
            },
            received_time_utc=NOW,
            opt_in=True,
        )
    with pytest.raises(FeedError, match="vendor-time-in-future"):
        admit_live_alerting_snapshot(
            {
                "code": "US..SPX",
                "last_price": "5812.4",
                "update_time": (NOW + 2 * 1_000_000_000) // 1_000_000,
            },
            received_time_utc=NOW + 5 * 1_000_000_000,
            opt_in=True,
        )


def test_sentinel_stays_non_green_across_later_payloads(tmp_path: Path) -> None:
    store = _authorized_store()
    store.set_sentinel("GREEN")
    store.set_registry(load_registry())
    app = _app(store)
    evidence, reader = _commit_plan_evidence(tmp_path)
    store.set_plan_evidence(evidence, reader=reader)
    store.set_ladder(_ladder_request(), sources=TEST_SOURCE)
    store.publish_frame(_state_frame(), sources=TEST_SOURCE)
    assert SpxwPlanResponse.model_validate(
        _get(app, "/v1/spxw/plan").json()
    ).status == ("ok")
    store.set_sentinel("RED")
    with pytest.raises(PlanEvidenceRefusal, match="provenance-unverified"):
        store.set_plan(_plan_inputs(sentinel="GREEN"), sources=TEST_SOURCE)
    store.set_ladder(_ladder_request(sentinel="GREEN"), sources=TEST_SOURCE)
    store.publish_frame(_state_frame(), sources=TEST_SOURCE)
    plan = SpxwPlanResponse.model_validate(_get(app, "/v1/spxw/plan").json())
    ladder = SpxwLadderResponse.model_validate(_get(app, "/v1/spxw/ladder").json())
    assert plan.status == "refused"
    assert plan.reason == "sentinel-not-green"
    assert plan.sentinel == "RED"
    assert plan.plan is None
    assert ladder.status == "abstain"
    assert ladder.reason == "sentinel-not-green"
    assert ladder.sentinel == "RED"
    assert ladder.rungs == ()
    assert _get(app, "/v1/spx/state").json() is None
    assert store.health().sentinel == "RED"


def test_host_and_origin_and_bind_address_are_allowlisted() -> None:
    app = _app()
    attacker = _get(app, "/v1/health", headers={"host": "attacker.example"})
    assert attacker.status_code == 403
    evil = _get(app, "/v1/health", headers={"origin": "http://evil.example"})
    assert evil.status_code == 403
    allowed = _get(
        app,
        "/v1/health",
        headers={"origin": "http://127.0.0.1:8765"},
    )
    assert allowed.status_code == 200

    async def bound(server: tuple[str, int]) -> int:
        seen: list[int] = []

        async def receive() -> dict[str, object]:
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(message: dict[str, object]) -> None:
            if message["type"] == "http.response.start":
                seen.append(int(message["status"]))

        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": "/v1/health",
            "raw_path": b"/v1/health",
            "query_string": b"",
            "headers": [(b"host", b"127.0.0.1:8765")],
            "client": ("127.0.0.1", 1234),
            "server": server,
        }
        await app(scope, receive, send)
        return seen[0]

    assert asyncio.run(bound(("0.0.0.0", 8765))) == 403
    assert asyncio.run(bound(("127.0.0.1", 8765))) == 200
    from starlette.testclient import WebSocketDenialResponse

    with TestClient(app) as client:
        with pytest.raises(WebSocketDenialResponse) as failure:
            with client.websocket_connect(
                "ws://127.0.0.1/v1/stream",
                headers={"origin": "http://evil.example"},
            ):
                pass
        assert failure.value.status_code == 403


def test_stream_upgrades_on_a_real_uvicorn_server() -> None:
    import json
    import socket

    import uvicorn
    import websockets

    port_sock = socket.socket()
    port_sock.bind(("127.0.0.1", 0))
    port = port_sock.getsockname()[1]
    port_sock.close()
    store = _authorized_store()
    store.set_sentinel("GREEN")
    app = _app(store)
    frame = _state_frame()

    async def session() -> None:
        config = uvicorn.Config(
            app,
            host="127.0.0.1",
            port=port,
            log_level="error",
            ws="websockets",
        )
        server = uvicorn.Server(config)
        task = asyncio.create_task(server.serve())
        try:
            for _ in range(50):
                if server.started:
                    break
                await asyncio.sleep(0.05)
            else:
                raise AssertionError("uvicorn did not start")
            async with websockets.connect(
                f"ws://127.0.0.1:{port}/v1/stream"
            ) as websocket:
                store.publish_frame(frame)
                with pytest.raises(TimeoutError):
                    await asyncio.wait_for(websocket.recv(), timeout=0.3)
                store.publish_frame(frame, sources=TEST_SOURCE)
                raw = await asyncio.wait_for(websocket.recv(), timeout=2)
                body = SpxStateFrame.model_validate(json.loads(raw))
                assert body.frame_id == frame.frame_id
                store.set_sentinel("RED")
                store.publish_frame(frame, sources=TEST_SOURCE)
                with pytest.raises(TimeoutError):
                    await asyncio.wait_for(websocket.recv(), timeout=0.6)
        finally:
            server.should_exit = True
            await task

    asyncio.run(session())


@pytest.mark.parametrize(
    "case",
    [
        "missing-lineage",
        "unknown-contributor",
        "denied-join",
        "delayed",
        "expired",
        "real-config",
    ],
)
def test_cockpit_refuses_unauthorized_provider_data(case: str) -> None:
    sources = TEST_SOURCE
    if case == "missing-lineage":
        sources = ()
    if case == "unknown-contributor":
        sources += (SourceInput("unknown-feed", "SPX"),)
    if case == "delayed":
        store = _authorized_store(delivery_mode="delayed", delay_seconds=900)
    elif case == "expired":
        store = _authorized_store(expires_at_utc=NOW)
    elif case == "denied-join":
        contributor = _test_entitlement(
            source="second-feed",
            entitlement_policy="entitlement:second-feed",
            display_right="denied",
        )
        store = _authorized_store(extra_entitlements=(contributor,))
        sources += (SourceInput("second-feed", "SPX"),)
    elif case == "real-config":
        store = BridgeStore(
            entitlements=load_yaml_model(
                ROOT / "config" / "entitlements.yaml", EntitlementRegistry
            )
        )
        sources = (SourceInput("moomoo", "SPX"),)
    else:
        store = _authorized_store()

    store.set_sentinel("GREEN")
    store.set_registry(load_registry())
    store.set_plan(_plan_inputs(), sources=sources)
    store.set_ladder(_ladder_request(), sources=sources)
    store.publish_frame(_state_frame(), sources=sources)
    app = _app(store)
    assert _get(app, "/v1/spx/state").json() is None
    assert _get(app, "/v1/spxw/ladder").json()["reason"] == "purpose-unauthorized"
    assert _get(app, "/v1/spxw/plan").json()["reason"] == "purpose-unauthorized"


def test_compute_is_refused_before_ladder_plan_and_frame_builders(monkeypatch) -> None:
    def unexpected(*args, **kwargs):
        pytest.fail("builder ran without local compute authorization")

    monkeypatch.setattr("ceres_bridge.store.build_spxw_ladder", unexpected)
    monkeypatch.setattr("ceres_bridge.store.build_spxw_intraday_plan", unexpected)
    monkeypatch.setattr("ceres_bridge.store.compose_spx_state", unexpected)
    store = _authorized_store(allow_compute=False)
    store.set_sentinel("GREEN")
    store.set_registry(load_registry())
    store.set_plan(_plan_inputs(), sources=TEST_SOURCE)
    store.set_ladder(_ladder_request(), sources=TEST_SOURCE)
    app = _app(store)
    assert _get(app, "/v1/spxw/ladder").json()["reason"] == "purpose-unauthorized"
    assert _get(app, "/v1/spxw/plan").json()["reason"] == "purpose-unauthorized"
    with pytest.raises(PermissionError):
        store.publish_completed_update(sources=TEST_SOURCE)


def test_frame_rights_are_rechecked_after_publication(monkeypatch) -> None:
    store = _authorized_store(expires_at_utc=NOW + 1)
    store.set_sentinel("GREEN")
    store.publish_frame(_state_frame(), sources=TEST_SOURCE)
    app = _app(store)
    assert _get(app, "/v1/spx/state").json() is not None
    monkeypatch.setattr("ceres_bridge.store.server_now_ns", lambda: NOW + 1)
    assert _get(app, "/v1/spx/state").json() is None


def test_plan_rejects_unverified_and_future_observations(tmp_path: Path) -> None:
    store = _authorized_store()
    store.set_sentinel("GREEN")
    store.set_registry(load_registry())
    evidence, reader = _commit_plan_evidence(tmp_path)
    app = _app(store)
    unverified = evidence.call.model_copy(
        update={"body_provenance": "caller-supplied-unverified"}
    )
    with pytest.raises(PlanEvidenceRefusal, match="provenance-unverified"):
        store.set_plan_evidence(replace(evidence, call=unverified), reader=reader)
    assert _get(app, "/v1/spxw/plan").json()["status"] == "refused"
    future = evidence.spot.model_copy(update={"available_time_utc": NOW + 1})
    with pytest.raises(PlanEvidenceRefusal, match="evidence-not-yet-available"):
        store.set_plan_evidence(replace(evidence, spot=future), reader=reader)
    assert _get(app, "/v1/spxw/plan").json()["status"] == "refused"
    with pytest.raises(PlanEvidenceRefusal, match="levels-unavailable"):
        store.set_plan_evidence(
            replace(
                evidence,
                bars=evidence.bars[1:],
                records=evidence.records[:4] + evidence.records[5:],
            ),
            reader=reader,
        )
    assert _get(app, "/v1/spxw/plan").json()["status"] == "refused"


def test_plan_rejects_a_price_changed_after_admission(tmp_path: Path) -> None:
    store = _authorized_store()
    store.set_sentinel("GREEN")
    store.set_registry(load_registry())
    evidence, reader = _commit_plan_evidence(tmp_path)
    changed_body = evidence.spot.body.model_copy(update={"level": Decimal("5012")})
    changed_spot = evidence.spot.model_copy(update={"body": changed_body})
    with pytest.raises(PlanEvidenceRefusal, match="provenance-unverified"):
        store.set_plan_evidence(replace(evidence, spot=changed_spot), reader=reader)
    assert _get(_app(store), "/v1/spxw/plan").json()["status"] == "refused"


def test_plan_refuses_if_sentinel_changes_during_computation(
    tmp_path: Path, monkeypatch
) -> None:
    from ceres_bridge import store as bridge_store

    store = _authorized_store()
    store.set_sentinel("GREEN")
    store.set_registry(load_registry())
    evidence, reader = _commit_plan_evidence(tmp_path)
    store.set_plan_evidence(evidence, reader=reader)
    build = bridge_store.build_spxw_intraday_plan

    def build_then_stop(*args, **kwargs):
        result = build(*args, **kwargs)
        store.set_sentinel("RED")
        return result

    monkeypatch.setattr(bridge_store, "build_spxw_intraday_plan", build_then_stop)
    response = _get(_app(store), "/v1/spxw/plan").json()
    assert response["reason"] == "sentinel-not-green"
    assert response["sentinel"] == "RED"
    assert response["plan"] is None
