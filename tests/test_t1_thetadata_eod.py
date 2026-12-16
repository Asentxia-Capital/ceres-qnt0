"""Synthetic ThetaData FREE end-of-day loader. No network."""

from __future__ import annotations

import datetime as dt
import json
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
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
from ceres_feed_thetadata.client import (  # noqa: E402
    InFlightGate,
    _loopback_get,
    _read_checked,
    load_terminal_config,
)
from ceres_feed_thetadata.loader import quoted_pairs  # noqa: E402
from ceres_feed_thetadata.models import TerminalConfig  # noqa: E402
from ceres_registry import UnverifiedFactError, load_registry  # noqa: E402
from ceres_registry.timeutil import (  # noqa: E402
    local_day_bounds,
    local_to_utc_ns,
    utc_ns_to_local,
)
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


def _loader(transport, config: TerminalConfig | None = None):
    entitlements, capabilities, timestamps = _governance()
    return ThetaDataEodLoader(
        capabilities=capabilities,
        entitlements=entitlements,
        timestamps=timestamps,
        registry=load_registry(),
        config=config,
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
        # December 24 lives on nasdaq-core:2026-12-15. An earlier as_of
        # selects the 2023 revision, whose coverage ends at that seam.
        calendar = registry.select_calendar("nasdaq-core", as_of)
        coverage_end = dt.date.fromisoformat(calendar.document.coverage_end)
        if session >= coverage_end and calendar.effective_to_utc is not None:
            as_of = calendar.effective_to_utc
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


def _publication_local() -> str:
    _entitlements, _capabilities, timestamps = _governance()
    contract = next(item for item in timestamps.contracts if item.source == "thetadata")
    assert contract.report_publication_local == "17:15"
    return contract.report_publication_local


def _published(day: dt.date) -> int:
    return local_to_utc_ns(day, _publication_local(), NY)


def test_weekend_holiday_half_day_and_dst_use_the_registry() -> None:
    friday, registry, as_of, url = _load_one(dt.date(2026, 7, 17), "SPX", "SPX")
    delay = _delay_ns()
    friday_published = _published(friday.session_date)
    session_start, _session_end = local_day_bounds(friday.session_date, NY)
    assert friday.event_time_utc == session_start
    assert friday.provider_time_utc == session_start
    assert friday.event_time_utc < friday.close_utc
    assert friday.formula_time_utc == max(
        friday.next_rth_open_utc, friday_published + delay
    )
    assert friday.formula_time_utc == friday.next_rth_open_utc
    assert friday.next_rth_open_utc > friday_published + delay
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
    regular_published = _published(regular.session_date)
    assert regular.formula_time_utc == regular_published + delay
    assert regular.formula_time_utc > regular.close_utc + delay
    assert regular.formula_time_utc > regular.next_rth_open_utc

    half, registry, half_as_of, half_url = _load_one(
        dt.date(2026, 12, 24), "QQQ", "QQQ", "stock"
    )
    assert "/v3/stock/history/eod" in half_url
    assert half.formula_time_utc == half.next_rth_open_utc
    assert utc_ns_to_local(half.next_rth_open_utc, NY).date() == dt.date(2026, 12, 28)
    calendar = registry.select_calendar("nasdaq-core", half_as_of)
    early = next(
        item
        for item in calendar.document.session_exceptions
        if item.date == "2026-12-24"
    )
    assert early.early_close is True
    early_bounds = registry.rth_bounds_utc("QQQ", dt.date(2026, 12, 24), half_as_of)
    full_bounds = registry.rth_bounds_utc("QQQ", dt.date(2026, 12, 16), half_as_of)
    assert early_bounds is not None and full_bounds is not None
    assert half.close_utc == early_bounds[1]
    early_start, _early_end = local_day_bounds(dt.date(2026, 12, 24), NY)
    full_start, _full_end = local_day_bounds(dt.date(2026, 12, 16), NY)
    assert early_bounds[1] - early_start < full_bounds[1] - full_start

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
    with pytest.raises(LoaderError, match="session-unverified"):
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


def test_in_flight_cap_is_four(tmp_path: Path) -> None:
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
        return json.dumps([_row(session)]).encode("utf-8")

    loader = _loader(transport)
    as_of = _as_of()
    session = dt.date(2026, 7, 14)
    bounds = load_registry().rth_bounds_utc("SPX", session, as_of)
    assert bounds is not None
    received = bounds[1]
    errors: list[BaseException] = []

    def run() -> None:
        try:
            loader.load(
                asset="option",
                symbol="SPX",
                canonical_symbol="SPX",
                start_date=session,
                end_date=session,
                as_of_utc=as_of,
                received_time_utc=received,
                correlation_id="correlation-t1",
                expiration=dt.date(2026, 7, 17),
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
    with pytest.raises(LoaderError, match="in-flight-cap"):
        TerminalConfig(max_in_flight=8, terminal_host="127.0.0.1", terminal_port=25503)
    overridden = tmp_path / "defaults.json"
    overridden.write_text(
        json.dumps(
            {"max_in_flight": 8, "terminal_host": "127.0.0.1", "terminal_port": 25503}
        ),
        encoding="utf-8",
    )
    try:
        with pytest.raises(LoaderError, match="in-flight-cap"):
            load_terminal_config(overridden)
    finally:
        overridden.unlink()


def _regular_pair(registry, as_of: int, delay: int, publication_local: str):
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
            published = local_to_utc_ns(day, publication_local, NY)
        except (UnverifiedFactError, ValueError, LoaderError):
            previous = None
            day += dt.timedelta(days=1)
            continue
        formula = max(nxt, published + delay)
        if formula == published + delay and previous is not None:
            prior_day, prior_close, prior_formula = previous
            if prior_day + dt.timedelta(days=1) == day and close <= prior_formula:
                return prior_day, day, prior_close, close, prior_formula, formula
        if formula == published + delay:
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
        _regular_pair(registry, as_of, delay, _publication_local())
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
    with pytest.raises(LoaderError, match="storage-refused"):
        loader.to_storage_record(bars[0], "correlation-t1", as_of_utc=as_of)
    storing = ThetaDataEodLoader(
        capabilities=capabilities,
        entitlements=replay_entitlement,
        timestamps=timestamps,
        registry=registry,
        transport=transport,
    )
    records = tuple(
        storing.to_storage_record(bar, "correlation-t1", as_of_utc=as_of)
        for bar in bars
    )
    assert (
        records[0].record_id
        == storing.to_market_event(bars[0], "correlation-t1").event_id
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
    assert "report publication time" in available.meaning
    with pytest.raises(ValidationError):
        type(available).model_validate(
            {
                **available.model_dump(),
                "mapping_kind": "session-date-plus-declared-delay",
            }
        )


def _open_load(body: bytes, start: dt.date, end: dt.date):
    registry = load_registry()
    as_of = _as_of()
    bounds = registry.rth_bounds_utc("SPX", dt.date(2026, 7, 14), as_of)
    assert bounds is not None
    loader = _loader(lambda _url: body)
    return loader.load(
        asset="option",
        symbol="SPX",
        canonical_symbol="SPX",
        start_date=start,
        end_date=end,
        as_of_utc=as_of,
        received_time_utc=bounds[1],
        correlation_id="correlation-t1",
        expiration=dt.date(2026, 7, 17),
    )


def test_invalid_partial_empty_and_duplicate_reports_fail() -> None:
    session = dt.date(2026, 7, 14)
    with pytest.raises(LoaderError, match="empty-report"):
        _open_load(b"[]", session, session)
    with pytest.raises(LoaderError, match="invalid-bar"):
        _open_load(
            json.dumps([_row(session, high="0.40", low="1.00")]).encode(),
            session,
            session,
        )
    with pytest.raises(LoaderError, match="invalid-number"):
        _open_load(
            json.dumps([_row(session, close="-1")]).encode(),
            session,
            session,
        )
    with pytest.raises(LoaderError, match="duplicate-row"):
        _open_load(
            json.dumps([_row(session), _row(session, close="1.20")]).encode(),
            session,
            session,
        )
    with pytest.raises(LoaderError, match="partial-report"):
        _open_load(
            json.dumps([_row(session)]).encode(),
            dt.date(2026, 7, 13),
            dt.date(2026, 7, 17),
        )


def test_contract_ids_keep_strike_and_source_across_requests() -> None:
    session = dt.date(2026, 7, 14)

    def one(strike: str):
        body = json.dumps([_row(session, strike=strike)]).encode()
        bars = _open_load(body, session, session)
        event = _loader(lambda _url: body).to_market_event(bars[0], "correlation-t1")
        return bars[0], event

    low_bar, low_event = one("5000")
    high_bar, high_event = one("5100")
    assert low_bar.sequence_number == 0
    assert high_bar.sequence_number == 0
    assert low_event.event_id != high_event.event_id
    assert low_event.source_symbol == "SPX"
    assert "SPX" in low_event.event_id
    assert "5000" in low_event.event_id
    assert "5100" in high_event.event_id
    _again_bar, again_event = one("5000")
    assert again_event.event_id == low_event.event_id


def test_unknown_rights_and_mismatched_symbols_are_refused() -> None:
    entitlements, capabilities, timestamps = _governance()
    payload = entitlements.model_dump(mode="json")
    record = next(item for item in payload["records"] if item["source"] == "thetadata")
    record["provider_payload_right"] = "unknown"
    unknown_payload = EntitlementRegistry.model_validate(payload)
    as_of = _as_of()
    session = dt.date(2026, 7, 14)

    def refused(
        registry_model: EntitlementRegistry, symbol: str, canonical: str
    ) -> None:
        called = False

        def transport(_url: str) -> bytes:
            nonlocal called
            called = True
            return b"[]"

        loader = ThetaDataEodLoader(
            capabilities=capabilities,
            entitlements=registry_model,
            timestamps=timestamps,
            registry=load_registry(),
            transport=transport,
        )
        with pytest.raises(LoaderError):
            loader.load(
                asset="option",
                symbol=symbol,
                canonical_symbol=canonical,
                start_date=session,
                end_date=session,
                as_of_utc=as_of,
                received_time_utc=as_of,
                correlation_id="correlation-t1",
            )
        assert called is False

    refused(unknown_payload, "SPX", "SPX")
    raw = next(item for item in entitlements.records if item.source == "thetadata")
    bypassed = type(raw).model_construct(
        **{**raw.model_dump(), "redistribution_right": "unknown"}
    )
    refused(
        EntitlementRegistry.model_construct(
            schema_version="1.0.0",
            records=(bypassed,),
        ),
        "SPX",
        "SPX",
    )
    refused(entitlements, "QQQ", "SPX")


def test_history_outside_calendar_coverage_names_the_gap() -> None:
    called = False

    def transport(_url: str) -> bytes:
        nonlocal called
        called = True
        return b"[]"

    loader = _loader(transport)
    with pytest.raises(LoaderError, match="calendar coverage is missing"):
        loader.load(
            asset="option",
            symbol="SPX",
            canonical_symbol="SPX",
            start_date=dt.date(2023, 6, 1),
            end_date=dt.date(2023, 6, 1),
            as_of_utc=_as_of(),
            received_time_utc=_as_of(),
            correlation_id="correlation-t1",
        )
    assert called is False


class _ProbeServer(ThreadingHTTPServer):
    def __init__(self, redirect: bool) -> None:
        super().__init__(("127.0.0.1", 0), _ProbeHandler)
        self.redirect = redirect
        self.paths: list[str] = []


class _ProbeHandler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        server = self.server
        assert isinstance(server, _ProbeServer)
        path = self.path.split("?", 1)[0]
        server.paths.append(path)
        if server.redirect and path in FREE_EOD_PATHS:
            port = server.server_address[1]
            self.send_response(302)
            self.send_header(
                "Location",
                f"http://127.0.0.1:{port}/v3/option/history/quote",
            )
            self.end_headers()
            return
        body = b"ok"
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, _format: str, *_args: object) -> None:
        return


def _serve(redirect: bool):
    server = _ProbeServer(redirect)
    thread = threading.Thread(target=server.serve_forever)
    thread.start()
    return server, thread


def _stop(server: _ProbeServer, thread: threading.Thread) -> None:
    server.shutdown()
    thread.join(5)


def test_loopback_allows_only_free_eod_and_refuses_redirects(monkeypatch) -> None:
    with pytest.raises(LoaderError, match="paid-endpoint-refused"):
        _loopback_get("http://127.0.0.1:1/v3/option/history/quote", timeout_seconds=1)
    with pytest.raises(LoaderError, match="terminal-host-refused"):
        _loopback_get("http://localhost/v3/option/history/eod", timeout_seconds=1)

    class _Final:
        def geturl(self) -> str:
            return "http://example.com/v3/option/history/eod"

        def read(self) -> bytes:
            return b"secret"

    with pytest.raises(LoaderError, match="terminal-host-refused"):
        _read_checked(_Final())

    monkeypatch.setenv("http_proxy", "http://127.0.0.1:9")
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:9")
    monkeypatch.setenv("no_proxy", "")
    monkeypatch.setenv("NO_PROXY", "")
    server, thread = _serve(False)
    try:
        port = server.server_address[1]
        body = _loopback_get(
            f"http://127.0.0.1:{port}/v3/option/history/eod",
            timeout_seconds=2,
        )
        assert body == b"ok"
        assert server.paths == ["/v3/option/history/eod"]
    finally:
        _stop(server, thread)

    redirected, redirect_thread = _serve(True)
    try:
        port = redirected.server_address[1]
        with pytest.raises(LoaderError, match="redirect-refused"):
            _loopback_get(
                f"http://127.0.0.1:{port}/v3/stock/history/eod",
                timeout_seconds=2,
            )
        assert redirected.paths == ["/v3/stock/history/eod"]
    finally:
        _stop(redirected, redirect_thread)


def test_data_doc_keeps_availability_at_or_after_receipt() -> None:
    text = " ".join(
        (Path(__file__).resolve().parents[1] / "docs" / "data.md")
        .read_text(encoding="utf-8")
        .split()
    )
    assert "Receipt cannot precede" not in text
    assert "Availability is never earlier than receipt." in text
    assert "not earlier than receipt" in text


def test_lower_max_in_flight_tightens_that_loader() -> None:
    session = dt.date(2026, 7, 14)
    as_of = _as_of()
    bounds = load_registry().rth_bounds_utc("SPX", session, as_of)
    assert bounds is not None
    body = json.dumps([_row(session)]).encode("utf-8")
    release = threading.Event()
    entered: list[int] = []
    lock = threading.Lock()
    held = threading.Event()

    def transport(_url: str) -> bytes:
        with lock:
            entered.append(1)
            if len(entered) == 1:
                held.set()
        release.wait(5)
        return body

    tight = TerminalConfig(
        max_in_flight=1, terminal_host="127.0.0.1", terminal_port=25503
    )
    wide = TerminalConfig(
        max_in_flight=4, terminal_host="127.0.0.1", terminal_port=25503
    )
    limited = _loader(transport, tight)
    other = _loader(transport, wide)
    assert limited.gate.limit == 1
    assert limited.process_gate is other.process_gate
    assert limited.process_gate.limit == 4
    errors: list[BaseException] = []

    def run() -> None:
        try:
            limited.load(
                asset="option",
                symbol="SPX",
                canonical_symbol="SPX",
                start_date=session,
                end_date=session,
                as_of_utc=as_of,
                received_time_utc=bounds[1],
                correlation_id="correlation-t1",
                expiration=dt.date(2026, 7, 17),
            )
        except BaseException as error:  # noqa: BLE001
            errors.append(error)

    threads = [threading.Thread(target=run) for _ in range(3)]
    for thread in threads:
        thread.start()
    assert held.wait(5)
    assert limited.gate.blocked.wait(5)
    assert len(entered) == 1
    assert limited.gate.peak == 1
    assert limited.gate.current == 1
    assert limited.process_gate.current == 1
    release.set()
    for thread in threads:
        thread.join(5)
        assert not thread.is_alive()
    assert errors == []
    assert len(entered) == 3
    assert limited.gate.peak == 1


def test_package_is_in_the_wheel_and_the_auth_scan() -> None:
    import tomllib

    root = Path(__file__).resolve().parents[1]
    pyproject = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))
    packages = pyproject["tool"]["hatch"]["build"]["targets"]["wheel"]["packages"]
    assert "src/ceres_feed_thetadata" in packages
    auth = (root / "tests" / "test_p1_auth.py").read_text(encoding="utf-8")
    block = auth.split("SCANNED_SOURCE_DIRS", 1)[1].split("FORBIDDEN", 1)[0]
    assert "ceres_feed_thetadata" in block
    assert "ceres_feed_thetadata/client.py" in auth


def test_loaders_share_one_in_flight_gate() -> None:
    with pytest.raises(LoaderError, match="in-flight-cap"):
        InFlightGate(8)
    session = dt.date(2026, 7, 14)
    as_of = _as_of()
    bounds = load_registry().rth_bounds_utc("SPX", session, as_of)
    assert bounds is not None
    body = json.dumps([_row(session)]).encode("utf-8")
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
        return body

    first = _loader(transport)
    second = _loader(transport)
    assert first.process_gate is second.process_gate
    assert first.gate is not second.gate
    assert first.process_gate.limit == 4
    assert first.gate.limit == 4
    assert second.gate.limit == 4
    errors: list[BaseException] = []

    def run(loader: ThetaDataEodLoader) -> None:
        try:
            loader.load(
                asset="option",
                symbol="SPX",
                canonical_symbol="SPX",
                start_date=session,
                end_date=session,
                as_of_utc=as_of,
                received_time_utc=bounds[1],
                correlation_id="correlation-t1",
                expiration=dt.date(2026, 7, 17),
            )
        except BaseException as error:  # noqa: BLE001
            errors.append(error)

    threads = [
        threading.Thread(target=run, args=(first if index < 3 else second,))
        for index in range(5)
    ]
    for thread in threads:
        thread.start()
    assert held.wait(5)
    assert first.process_gate.blocked.wait(5)
    assert len(entered) == 4
    assert first.process_gate.current == 4
    assert first.process_gate.peak == 4
    release.set()
    for thread in threads:
        thread.join(5)
        assert not thread.is_alive()
    assert errors == []
    assert len(entered) == 5


def test_loopback_get_takes_both_in_flight_gates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from ceres_feed_thetadata import client as client_module

    loader_gate = InFlightGate(1)
    seen: dict[str, int] = {}

    def fake_build_opener(*_args: object, **_kwargs: object) -> object:
        seen["loader"] = loader_gate.current
        seen["process"] = client_module._PROCESS_GATE.current
        raise LoaderError("terminal-request-failed")

    monkeypatch.setattr(client_module, "build_opener", fake_build_opener)
    with pytest.raises(LoaderError, match="terminal-request-failed"):
        _loopback_get(
            "http://127.0.0.1:25503/v3/option/history/eod",
            timeout_seconds=1,
            loader_gate=loader_gate,
        )
    assert seen == {"loader": 1, "process": 1}
    assert loader_gate.current == 0
    with pytest.raises(LoaderError, match="in-flight-ungated"):
        client_module._loopback_transfer(
            "http://127.0.0.1:25503/v3/option/history/eod",
            1,
            loader_gate,
        )


def test_loopback_get_is_not_exported() -> None:
    import ceres_feed_thetadata as feed

    assert "loopback_get" not in feed.__all__
    assert not hasattr(feed, "loopback_get")
    with pytest.raises(ImportError):
        from ceres_feed_thetadata.client import loopback_get  # noqa: F401
