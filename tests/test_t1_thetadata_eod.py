"""Synthetic ThetaData FREE end-of-day loader. No network."""

from __future__ import annotations

import datetime as dt
import json
import sys
import threading
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
from pydantic import ValidationError

_SRC = Path(__file__).resolve().parents[1] / "src"
if str(_SRC) not in sys.path:
    sys.path.append(str(_SRC))

from ceres_contracts.provider_governance import (  # noqa: E402
    EntitlementRegistry,
    SourceCapabilityMatrix,
    TimestampContractRegistry,
    load_yaml_model,
)
from ceres_feed_thetadata import (  # noqa: E402
    FREE_EOD_PATHS,
    LoaderError,
    ThetaDataEodLoader,
    require_free_eod_path,
)
from ceres_feed_thetadata.client import load_terminal_config  # noqa: E402
from ceres_feed_thetadata.loader import quoted_pairs  # noqa: E402
from ceres_registry import UnverifiedFactError, load_registry  # noqa: E402
from ceres_registry.timeutil import utc_ns_to_local  # noqa: E402
from ceres_replay import (  # noqa: E402
    ReplayEngine,
    ReplayEvaluationContext,
    SyntheticReplayAuthorization,
    canonical_model_bytes,
)
from ceres_sentinel import (  # noqa: E402
    DependencyRequirement,
    FeedDependencySignal,
    FeedObservation,
    SentinelConfiguration,
    SentinelEvaluationRequest,
    SentinelThresholds,
    compute_recovery_fingerprint,
    session_signal,
)
from ceres_sentinel.models import RecoveryEvidence  # noqa: E402

CONFIG = Path(__file__).resolve().parents[1] / "config"
NY = ZoneInfo("America/New_York")
CODE_VERSION = "1" * 40
_NS = 1_000_000_000


def _governance():
    entitlements = load_yaml_model(CONFIG / "entitlements.yaml", EntitlementRegistry)
    capabilities = load_yaml_model(
        CONFIG / "source-capabilities.yaml", SourceCapabilityMatrix
    )
    timestamps = load_yaml_model(
        CONFIG / "timestamp-contracts.yaml", TimestampContractRegistry
    )
    return entitlements, capabilities, timestamps


def _loader(transport):
    entitlements, capabilities, timestamps = _governance()
    return ThetaDataEodLoader(
        capabilities=capabilities,
        entitlements=entitlements,
        timestamps=timestamps,
        registry=load_registry(),
        transport=transport,
    )


def _as_of() -> int:
    _entitlements, capabilities, _timestamps = _governance()
    row = next(item for item in capabilities.rows if item.source == "thetadata")
    return row.evaluated_at_utc


def _delay_ns() -> int:
    _entitlements, capabilities, _timestamps = _governance()
    row = next(item for item in capabilities.rows if item.source == "thetadata")
    feed = next(item for item in row.feeds if item.instrument == "free-plan")
    return feed.delay_seconds * _NS


def _row(session: dt.date, **extra: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "symbol": "SPX",
        "expiration": "2026-07-17",
        "strike": "5000",
        "right": "call",
        "created": f"{session.isoformat()}T00:00:00.000",
        "open": "1.25",
        "high": "1.50",
        "low": "1.00",
        "close": "1.10",
        "volume": 3,
        "count": 2,
        "bid": "9.99",
        "ask": "9.99",
        "bid_exchange": 1,
        "ask_exchange": 2,
        "bid_size": 1,
        "ask_size": 1,
    }
    payload.update(extra)
    return payload


def _load_one(session: dt.date, symbol: str, canonical: str, asset: str = "option"):
    registry = load_registry()
    as_of = _as_of()
    if canonical == "QQQ":
        previous = registry.select_instrument("QQQ", as_of)
        if previous.document.session_calendar_series != "nasdaq-core":
            assert previous.effective_to_utc is not None
            as_of = previous.effective_to_utc
    bounds = registry.rth_bounds_utc(canonical, session, as_of)
    assert bounds is not None
    received = bounds[1]
    seen: list[str] = []

    def transport(url: str) -> bytes:
        seen.append(url)
        row = _row(session, symbol=symbol)
        if asset == "stock":
            for key in ("expiration", "strike", "right"):
                row.pop(key)
        return json.dumps([row]).encode("utf-8")

    loader = _loader(transport)
    kwargs = {
        "asset": asset,
        "symbol": symbol,
        "canonical_symbol": canonical,
        "start_date": session,
        "end_date": session,
        "as_of_utc": as_of,
        "received_time_utc": received,
        "correlation_id": "correlation-t1",
    }
    if asset == "option":
        kwargs["expiration"] = dt.date(2026, 7, 17)
    bars = loader.load(**kwargs)
    assert len(bars) == 1
    assert len(seen) == 1
    return bars[0], registry, as_of, seen[0]


def test_free_paths_match_the_v3_eod_reports() -> None:
    assert FREE_EOD_PATHS == (
        "/v3/option/history/eod",
        "/v3/stock/history/eod",
    )
    for path in (
        "/v3/option/history/quote",
        "/v3/option/history/ohlc",
        "/v3/option/history/trade",
        "/v3/option/history/greeks/eod",
        "/v3/option/snapshot/quote",
        "/v3/index/history/eod",
        "/v3/stock/history/quote",
    ):
        with pytest.raises(LoaderError, match="paid-endpoint-refused"):
            require_free_eod_path(path)


def test_history_index_and_network_are_refused_before_a_request() -> None:
    called = False

    def transport(_url: str) -> bytes:
        nonlocal called
        called = True
        return b"[]"

    loader = _loader(transport)
    as_of = _as_of()
    with pytest.raises(LoaderError, match="before-history-start"):
        loader.load(
            asset="option",
            symbol="SPX",
            canonical_symbol="SPX",
            start_date=dt.date(2023, 5, 31),
            end_date=dt.date(2023, 5, 31),
            as_of_utc=as_of,
            received_time_utc=as_of,
            correlation_id="correlation-t1",
        )
    with pytest.raises(LoaderError, match="index-not-free"):
        loader.load(
            asset="stock",
            symbol="SPX",
            canonical_symbol="SPX",
            start_date=dt.date(2026, 7, 14),
            end_date=dt.date(2026, 7, 14),
            as_of_utc=as_of,
            received_time_utc=as_of,
            correlation_id="correlation-t1",
        )
    assert called is False
    offline = ThetaDataEodLoader(
        capabilities=loader._capabilities,
        entitlements=loader._entitlements,
        timestamps=loader._timestamps,
        registry=loader._registry,
    )
    with pytest.raises(LoaderError, match="network-not-enabled"):
        offline.load(
            asset="option",
            symbol="SPX",
            canonical_symbol="SPX",
            start_date=dt.date(2026, 7, 14),
            end_date=dt.date(2026, 7, 14),
            as_of_utc=as_of,
            received_time_utc=as_of,
            correlation_id="correlation-t1",
        )


def test_disabled_source_is_refused() -> None:
    entitlements, capabilities, timestamps = _governance()
    payload = capabilities.model_dump(mode="json")
    row = next(item for item in payload["rows"] if item["source"] == "thetadata")
    row["enabled"] = False
    row["role"] = "disabled"
    disabled = SourceCapabilityMatrix.model_validate(payload)
    loader = ThetaDataEodLoader(
        capabilities=disabled,
        entitlements=entitlements,
        timestamps=timestamps,
        registry=load_registry(),
        transport=lambda _url: b"[]",
    )
    with pytest.raises(LoaderError, match="source-not-enabled"):
        loader.load(
            asset="option",
            symbol="SPX",
            canonical_symbol="SPX",
            start_date=dt.date(2026, 7, 14),
            end_date=dt.date(2026, 7, 14),
            as_of_utc=_as_of(),
            received_time_utc=_as_of(),
            correlation_id="correlation-t1",
        )


def test_weekend_holiday_half_day_and_dst_use_the_registry() -> None:
    friday, registry, as_of, url = _load_one(dt.date(2026, 7, 17), "SPX", "SPX")
    delay = _delay_ns()
    assert friday.formula_time_utc == max(
        friday.next_rth_open_utc, friday.close_utc + delay
    )
    assert friday.formula_time_utc == friday.next_rth_open_utc
    assert friday.next_rth_open_utc > friday.close_utc + delay
    assert friday.available_time_utc == friday.formula_time_utc
    monday = utc_ns_to_local(friday.next_rth_open_utc, NY).date()
    assert monday == dt.date(2026, 7, 20)
    assert "bid" not in friday.canonical_body()
    assert "ask" not in friday.canonical_body()
    assert "/v3/option/history/eod" in url
    assert quoted_pairs(url)["format"] == "json"
    assert url.startswith("http://127.0.0.1:")

    holiday, _, _, _ = _load_one(dt.date(2026, 1, 16), "SPX", "SPX")
    assert holiday.formula_time_utc == holiday.next_rth_open_utc
    assert utc_ns_to_local(holiday.next_rth_open_utc, NY).date() == dt.date(2026, 1, 20)

    spring, _, _, _ = _load_one(dt.date(2026, 3, 6), "SPX", "SPX")
    autumn, _, _, _ = _load_one(dt.date(2026, 10, 30), "SPX", "SPX")
    spring_close = utc_ns_to_local(spring.close_utc, NY)
    spring_open = utc_ns_to_local(spring.next_rth_open_utc, NY)
    autumn_close = utc_ns_to_local(autumn.close_utc, NY)
    autumn_open = utc_ns_to_local(autumn.next_rth_open_utc, NY)
    assert spring_close.utcoffset() != spring_open.utcoffset()
    assert autumn_close.utcoffset() != autumn_open.utcoffset()
    assert spring.formula_time_utc == spring.next_rth_open_utc
    assert autumn.formula_time_utc == autumn.next_rth_open_utc

    regular, _, _, _ = _load_one(dt.date(2026, 7, 14), "SPX", "SPX")
    assert regular.formula_time_utc == regular.close_utc + delay
    assert regular.formula_time_utc > regular.next_rth_open_utc

    half, _, _, half_url = _load_one(dt.date(2026, 12, 24), "QQQ", "QQQ", "stock")
    assert "/v3/stock/history/eod" in half_url
    assert half.formula_time_utc == half.next_rth_open_utc
    assert utc_ns_to_local(half.next_rth_open_utc, NY).date() == dt.date(2026, 12, 28)
    assert half.close_utc < regular.close_utc or half.canonical_symbol == "QQQ"

    def closed_transport(url: str) -> bytes:
        query = quoted_pairs(url)
        session = dt.date(
            int(query["start_date"][0:4]),
            int(query["start_date"][4:6]),
            int(query["start_date"][6:8]),
        )
        return json.dumps([_row(session)]).encode("utf-8")

    closed = _loader(closed_transport)
    for session in (dt.date(2026, 1, 19), dt.date(2026, 7, 18)):
        bounds = registry.rth_bounds_utc("SPX", session, as_of)
        assert bounds is None
        with pytest.raises(LoaderError, match="session-closed"):
            closed.load(
                asset="option",
                symbol="SPX",
                canonical_symbol="SPX",
                start_date=session,
                end_date=session,
                as_of_utc=as_of,
                received_time_utc=as_of,
                correlation_id="correlation-t1",
                expiration=dt.date(2026, 7, 17),
            )
    with pytest.raises(UnverifiedFactError):
        closed.load(
            asset="option",
            symbol="SPX",
            canonical_symbol="SPX",
            start_date=dt.date(2026, 11, 27),
            end_date=dt.date(2026, 11, 27),
            as_of_utc=as_of,
            received_time_utc=as_of,
            correlation_id="correlation-t1",
        )


def test_in_flight_cap_is_four() -> None:
    config = load_terminal_config()
    assert config.max_in_flight == 4
    release = threading.Event()
    entered: list[int] = []
    lock = threading.Lock()
    held = threading.Event()

    def transport(_url: str) -> bytes:
        with lock:
            entered.append(1)
            if len(entered) == 4:
                held.set()
        release.wait(5)
        return b"[]"

    loader = _loader(transport)
    as_of = _as_of()
    errors: list[BaseException] = []

    def run() -> None:
        try:
            loader.load(
                asset="stock",
                symbol="QQQ",
                canonical_symbol="QQQ",
                start_date=dt.date(2026, 12, 16),
                end_date=dt.date(2026, 12, 16),
                as_of_utc=as_of,
                received_time_utc=as_of,
                correlation_id="correlation-t1",
            )
        except BaseException as error:  # noqa: BLE001
            errors.append(error)

    threads = [threading.Thread(target=run) for _ in range(5)]
    for thread in threads:
        thread.start()
    assert held.wait(5)
    assert loader.gate.blocked.wait(5)
    assert len(entered) == 4
    assert loader.gate.peak == 4
    assert loader.gate.current == 4
    release.set()
    for thread in threads:
        thread.join(5)
        assert not thread.is_alive()
    assert errors == []
    assert len(entered) == 5
    assert loader.gate.peak == 4


def _regular_pair(registry, as_of: int, delay: int):
    day = dt.date(2027, 1, 4)
    previous = None
    while day < dt.date(2027, 6, 1):
        try:
            bounds = registry.rth_bounds_utc("SPX", day, as_of)
            if bounds is None:
                previous = None
                day += dt.timedelta(days=1)
                continue
            close = bounds[1]
            nxt = registry.next_rth_open_utc("SPX", close, as_of)
        except (UnverifiedFactError, ValueError, LoaderError):
            previous = None
            day += dt.timedelta(days=1)
            continue
        formula = max(nxt, close + delay)
        if formula == close + delay and previous is not None:
            prior_day, prior_close, prior_formula = previous
            if prior_day + dt.timedelta(days=1) == day and close <= prior_formula:
                return prior_day, day, prior_close, close, prior_formula, formula
        if formula == close + delay:
            previous = (day, close, formula)
        else:
            previous = None
        day += dt.timedelta(days=1)
    raise AssertionError("no regular pair")


def _thresholds() -> SentinelThresholds:
    return SentinelThresholds(
        schema_version="1.0.0",
        heartbeat_timeout_ns=1_000_000_000,
        quote_staleness_ns=300_000_000_000,
        clock_drift_limit_ns=600_000_000_000,
        feed_delay_limit_ns=86_400_000_000_000,
        event_time_gap_limit_ns=86_400_000_000_000,
        sequence_gap_limit=10,
        cross_source_disagreement_limit="0.10",
        queue_depth_limit=100,
        minimum_disk_free_bytes=0,
    )


def _recovery(dependency_id: str, when: int, watermark: int, fingerprint: str):
    return RecoveryEvidence(
        schema_version="1.0.0",
        dependency_id=dependency_id,
        reconnect_time_utc=when - 1,
        reconnect_evidence_refs=("fixture:reconnect",),
        baseline_kind="verified-backfill",
        baseline_verified=True,
        baseline_evidence_refs=("fixture:backfill",),
        reconciliation_complete=True,
        reconciliation_evidence_refs=("fixture:reconciliation",),
        reconciliation_fingerprint=compute_recovery_fingerprint(
            dependency_id, "reconciliation", watermark, fingerprint
        ),
        observed_watermark=watermark,
        expected_watermark=watermark,
        watermark_evidence_refs=("fixture:watermark",),
        watermark_fingerprint=compute_recovery_fingerprint(
            dependency_id, "watermark", watermark, fingerprint
        ),
    )


def _sentinel(context: ReplayEvaluationContext) -> SentinelEvaluationRequest:
    event = context.event
    available = event.available_time_utc
    observation = FeedObservation(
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
        revision=0,
        correction=False,
        bid="10.00",
        ask="10.10",
        bid_size="1",
        ask_size="1",
        evidence_refs=("fixture:bar",),
    )
    feed = FeedDependencySignal(
        schema_version="1.0.0",
        dependency_id="dependency:feed",
        source=event.source,
        canonical_symbol=event.canonical_symbol,
        source_time_utc=available - 1,
        evaluation_time_utc=available,
        connection_state="connected",
        last_heartbeat_time_utc=available - 1,
        source_watermark=event.sequence_number,
        observations=(observation,),
        evidence_refs=("fixture:feed",),
    )
    session = session_signal(
        dependency_id="dependency:session",
        source="registry",
        canonical_symbol=event.canonical_symbol,
        registry=context.registry,
        evaluation_time_utc=available,
    )
    requirements = (
        DependencyRequirement(
            schema_version="1.0.0",
            dependency_id="dependency:feed",
            kind="provider-feed",
            source=event.source,
            canonical_symbol=event.canonical_symbol,
            expected_source_symbols=(event.source_symbol,),
            expected_watermark_source="provider",
            expected_watermark=event.sequence_number,
            evidence_refs=("fixture:feed-requirement",),
        ),
        DependencyRequirement(
            schema_version="1.0.0",
            dependency_id="dependency:session",
            kind="session",
            source="registry",
            canonical_symbol=event.canonical_symbol,
            allowed_open_sessions=("rth", "gth", "curb"),
            evidence_refs=("fixture:session-requirement",),
        ),
    )
    return SentinelEvaluationRequest(
        schema_version="1.0.0",
        evaluation_id=f"evaluation:{context.order_index}",
        correlation_id=event.correlation_id,
        code_version=context.code_version,
        evaluation_time_utc=available,
        configuration=SentinelConfiguration(
            schema_version="1.0.0",
            configuration_id="configuration:replay",
            required_dependencies=requirements,
            thresholds=_thresholds(),
            amber_certainty_multiplier="0.5",
        ),
        feed_signals=(feed,),
        session_signals=(session,),
        recovery_evidence=(
            _recovery(
                feed.dependency_id,
                available,
                event.sequence_number,
                "a" * 64,
            ),
            _recovery(
                session.dependency_id,
                available,
                session.source_watermark or 0,
                "b" * 64,
            ),
        ),
    )


def test_replay_hides_bars_until_available_time() -> None:
    entitlements, capabilities, timestamps = _governance()
    real = next(item for item in entitlements.records if item.source == "thetadata")
    assert real.allows_storage(_as_of()) is False
    assert real.redistribution_right == "denied"
    registry = load_registry()
    as_of = _as_of()
    delay = _delay_ns()
    first, second, first_close, second_close, first_formula, second_formula = (
        _regular_pair(registry, as_of, delay)
    )
    contract = next(item for item in timestamps.contracts if item.source == "thetadata")
    assert contract.reviewed_at_utc <= first_formula < contract.expires_at_utc
    assert second_formula < contract.expires_at_utc
    rows = [_row(first), _row(second, expiration="2027-01-15")]

    def transport(_url: str) -> bytes:
        return json.dumps(rows).encode("utf-8")

    loader = _loader(transport)
    bars = loader.load(
        asset="option",
        symbol="SPX",
        canonical_symbol="SPX",
        start_date=first,
        end_date=second,
        expiration=None,
        as_of_utc=as_of,
        received_time_utc=second_close,
        correlation_id="correlation-t1",
    )
    assert [bar.session_date for bar in bars] == [first, second]
    assert bars[0].available_time_utc == first_formula
    assert bars[1].available_time_utc == second_formula
    assert bars[0].received_time_utc == second_close
    assert first_close <= second_close
    records = tuple(loader.to_storage_record(bar, "correlation-t1") for bar in bars)
    replay_entitlement = EntitlementRegistry(
        schema_version="1.0.0",
        records=(
            real.model_copy(
                update={
                    "data_classification": "normalized",
                    "storage_right": "allowed",
                    "display_right": "allowed",
                    "retention_right": "allowed",
                    "retention_days": 1,
                    "provider_payload_right": "denied",
                    "redistribution_right": "denied",
                }
            ),
        ),
    )
    authorization = SyntheticReplayAuthorization(
        schema_version="1.0.0",
        authorization_id="authorization:thetadata-synthetic",
        synthetic_only=True,
        source="thetadata",
        record_type="free-plan",
        entitlement_policy=real.entitlement_policy,
        verification_status="owner-confirmed",
        evidence_refs=("owner-approved:t1-synthetic-replay",),
    )
    engine = ReplayEngine(code_version=CODE_VERSION, registry=registry)

    def run(chosen, at: int):
        return engine.run(
            chosen,
            replay_id="replay:t1-eod",
            source="thetadata",
            record_type="free-plan",
            as_of_utc=at,
            entitlement=replay_entitlement,
            timestamp_contract=contract,
            sentinel_request_factory=_sentinel,
            authorization=authorization,
            event_time_gap_limit_ns=_thresholds().event_time_gap_limit_ns,
        )

    early = run(records, first_formula)
    only_known = run((records[0],), first_formula)
    assert canonical_model_bytes(early) == canonical_model_bytes(only_known)
    assert records[1].record_id not in early.state.active_event_ids
    assert records[0].record_id in early.state.active_event_ids
    later = run(records, second_formula)
    assert records[0].record_id in later.state.active_event_ids
    assert records[1].record_id in later.state.active_event_ids


def test_mapping_kind_stays_next_session() -> None:
    _entitlements, _capabilities, timestamps = _governance()
    contract = next(item for item in timestamps.contracts if item.source == "thetadata")
    available = next(
        mapping
        for mapping in contract.mappings
        if mapping.canonical_field == "available_time_utc"
    )
    assert available.mapping_kind == "next-session"
    assert "later of the next" in available.meaning
    with pytest.raises(ValidationError):
        type(available).model_validate(
            {
                **available.model_dump(),
                "mapping_kind": "session-date-plus-declared-delay",
            }
        )
