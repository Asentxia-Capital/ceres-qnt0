"""Offline tests for the read-only Moomoo SPX K_5M history adapter."""

from __future__ import annotations

import datetime as dt
import hashlib
import importlib.util
import json
import sys
from collections.abc import Mapping, Sequence
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from types import ModuleType, SimpleNamespace
from zoneinfo import ZoneInfo

import pytest
from fastapi.testclient import TestClient
from test_spxw_publisher import _sentinel_factory, _timestamp_contract

import ceres_feed_moomoo.history as history_module
from ceres_bridge import (
    BridgeStore,
    LoopbackSessionConfig,
    SpxBarsResponseV2,
    create_app,
)
from ceres_contracts import (
    EntitlementRegistry,
    ParquetSegmentStorage,
    ProviderEntitlement,
    StorageEntitlementError,
)
from ceres_contracts.contracts import MarketEvent
from ceres_contracts.provider_governance import (
    PurposeGrant,
    PurposePolicyExtension,
    load_yaml_model,
)
from ceres_features.config import FeatureEngineConfig
from ceres_feed_moomoo import (
    FeedError,
    MoomooHistoryGateway,
    check_quote_permissions,
    decode_spx_kline_bar,
    effective_kline_end_date,
    fetch_completed_spx_5m_bars,
    load_config,
    publish_spx_silver_to_bridge,
    redact_reason,
    write_spx_silver_batch,
)
from ceres_feed_moomoo.pacing import SnapshotLimiter, _exclusive_file
from ceres_registry import load_registry
from ceres_replay import ReplayCheckpointAuthenticator, ReplayEngine

_NY = ZoneInfo("America/New_York")
_CODE_VERSION = "a" * 40
_SCRIPT_PATH = (
    Path(__file__).resolve().parents[1] / "scripts" / "run_live_spx_cockpit.py"
)


def _ny_ns(year: int, month: int, day: int, hour: int, minute: int) -> int:
    instant = dt.datetime(year, month, day, hour, minute, tzinfo=_NY).astimezone(dt.UTC)
    delta = instant - dt.datetime(1970, 1, 1, tzinfo=dt.UTC)
    return (delta.days * 86_400 + delta.seconds) * 1_000_000_000


@pytest.fixture(autouse=True)
def synthetic_write_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    # Tests use a fixed local clock, not the provider's timestamp.
    monkeypatch.setattr(
        history_module, "server_now_ns", lambda: _ny_ns(2026, 12, 23, 12, 0)
    )


def _make_bar_row(
    time_key: str,
    *,
    open_p: str = "5900.00",
    high_p: str = "5905.00",
    low_p: str = "5898.00",
    close_p: str = "5902.50",
    volume: str = "0",
    code: str = "US..SPX",
) -> dict[str, object]:
    return {
        "code": code,
        "time_key": time_key,
        "open": open_p,
        "high": high_p,
        "low": low_p,
        "close": close_p,
        "volume": volume,
    }


class _FakeHistoryGateway:
    def __init__(
        self,
        pages: list[tuple[Sequence[Mapping[str, object]], object | None]],
        *,
        state: Mapping[str, object] | None = None,
    ) -> None:
        self._pages = list(pages)
        self._state = state or {"qot_logined": True, "market_us": "MORNING"}
        self.calls: list[tuple[str, str, str, int, object | None]] = []
        self.closed = False

    def history_kline(
        self,
        code: str,
        *,
        start: str,
        end: str,
        max_count: int,
        page_req_key: object | None = None,
    ) -> tuple[Sequence[Mapping[str, object]], object | None]:
        self.calls.append((code, start, end, max_count, page_req_key))
        if not self._pages:
            return (), None
        return self._pages.pop(0)

    def snapshot(self, codes: tuple[str, ...]) -> Sequence[Mapping[str, object]]:
        return ()

    def close(self) -> None:
        self.closed = True


def _synthetic_entitlements(now_ns: int) -> EntitlementRegistry:
    return EntitlementRegistry(
        schema_version="1.0.0",
        records=(
            ProviderEntitlement(
                schema_version="1.0.0",
                entitlement_policy="entitlement:synthetic-live",
                source="synthetic-live",
                tier="synthetic",
                data_classification="normalized",
                delivery_mode="live",
                delay_seconds=0,
                trading="forbidden",
                storage_right="allowed",
                display_right="allowed",
                retention_right="allowed",
                redistribution_right="denied",
                provider_payload_right="denied",
                retention_days=30,
                rate_limits=("synthetic",),
                live_history_schema_consistent="yes",
                verification_status="verified",
                evidence_refs=("synthetic test fixture",),
                reviewed_at_utc=now_ns - 86_400 * 1_000_000_000,
                expires_at_utc=now_ns + 86_400 * 30 * 1_000_000_000,
            ),
        ),
    )


def _synthetic_policy(now_ns: int) -> PurposePolicyExtension:
    base = dict(
        schema_version="2.1.0",
        decision="allowed",
        entitlement_policy="entitlement:synthetic-live",
        source="synthetic-live",
        verification_status="verified",
        evidence_refs=("synthetic test grant",),
        reviewed_at_utc=now_ns - 86_400 * 1_000_000_000,
        expires_at_utc=now_ns + 86_400 * 30 * 1_000_000_000,
    )
    return PurposePolicyExtension(
        schema_version="2.1.0",
        grants=(
            PurposeGrant(
                purpose="local_compute",
                artifact_classes=("normalized",),
                **base,
            ),
            PurposeGrant(
                purpose="derived_use",
                artifact_classes=("derived",),
                **base,
            ),
        ),
    )


def _load_runner_module() -> ModuleType:
    if "run_live_spx_cockpit" in sys.modules:
        return sys.modules["run_live_spx_cockpit"]
    spec = importlib.util.spec_from_file_location("run_live_spx_cockpit", _SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules["run_live_spx_cockpit"] = mod
    spec.loader.exec_module(mod)
    return mod


def test_end_date_boundary_advances_query_and_filters_to_requested_range() -> None:
    dec21 = dt.date(2026, 12, 21)
    assert effective_kline_end_date(dec21) == dt.date(2026, 12, 22)

    gw = _FakeHistoryGateway(
        pages=[
            (
                [
                    _make_bar_row("2026-12-21 09:35:00"),
                    _make_bar_row("2026-12-21 16:00:00"),
                    _make_bar_row("2026-12-22 09:35:00"),
                ],
                None,
            )
        ]
    )
    now_ns = _ny_ns(2026, 12, 22, 10, 0)
    res = fetch_completed_spx_5m_bars(
        gw,
        start_date=dec21,
        end_date=dec21,
        now_utc_ns=now_ns,
        limiter=SnapshotLimiter(),
    )
    assert gw.calls[0][1] == "2026-12-21"
    assert gw.calls[0][2] == "2026-12-22"
    assert len(res.completed_bars) == 2
    assert [b.time_key for b in res.completed_bars] == [
        "2026-12-21 09:35:00",
        "2026-12-21 16:00:00",
    ]


def test_78_bar_regular_session_decoding_and_forming_bar_exclusion() -> None:
    rows: list[dict[str, object]] = []
    cursor = dt.datetime(2026, 12, 21, 9, 35, tzinfo=_NY)
    for _ in range(78):
        rows.append(_make_bar_row(cursor.strftime("%Y-%m-%d %H:%M:%S")))
        cursor += dt.timedelta(minutes=5)
    # Add an in-progress bar during the next day's open.
    rows.append(_make_bar_row("2026-12-22 09:35:00"))
    gw = _FakeHistoryGateway(pages=[(rows, None)])
    now_ns = _ny_ns(2026, 12, 22, 9, 32)
    res = fetch_completed_spx_5m_bars(
        gw,
        start_date=dt.date(2026, 12, 21),
        end_date=dt.date(2026, 12, 22),
        now_utc_ns=now_ns,
        limiter=SnapshotLimiter(),
    )
    assert len(res.completed_bars) == 78
    assert res.completed_bars[0].time_key == "2026-12-21 09:35:00"
    assert res.completed_bars[-1].time_key == "2026-12-21 16:00:00"
    assert len(res.forming_bars) == 1
    assert res.forming_bars[0].time_key == "2026-12-22 09:35:00"
    assert res.forming_bars[0].is_forming is True

    # bar-end maps 09:35 -> [09:30, 09:35].
    first = res.completed_bars[0]
    assert first.end_time_utc - first.start_time_utc == 300_000_000_000
    assert first.start_time_utc == _ny_ns(2026, 12, 21, 9, 30)
    assert first.end_time_utc == _ny_ns(2026, 12, 21, 9, 35)


def test_bar_start_mode_and_dst_invalid_instant_rejected() -> None:
    now_ns = _ny_ns(2026, 12, 22, 12, 0)
    bar = decode_spx_kline_bar(
        _make_bar_row("2026-12-21 09:30:00"),
        now_utc_ns=now_ns,
        received_time_utc=now_ns,
        stamp="bar-start",
    )
    assert bar.start_time_utc == _ny_ns(2026, 12, 21, 9, 30)
    assert bar.end_time_utc == _ny_ns(2026, 12, 21, 9, 35)

    # Nonexistent local instant (spring-forward gap 2026-03-08 02:30 ET).
    with pytest.raises(FeedError, match="invalid-vendor-time"):
        decode_spx_kline_bar(
            _make_bar_row("2026-03-08 02:30:00"),
            now_utc_ns=now_ns,
            received_time_utc=now_ns,
        )


def test_pagination_dedup_conflict_and_truncation_guards() -> None:
    now_ns = _ny_ns(2026, 12, 22, 12, 0)
    row_a = _make_bar_row("2026-12-21 09:35:00", close_p="5902.50")
    row_b = _make_bar_row("2026-12-21 09:40:00", close_p="5904.00")

    # Exact duplicate across pages deduplicates cleanly.
    gw_ok = _FakeHistoryGateway(pages=[([row_a], b"p2"), ([row_a, row_b], None)])
    res = fetch_completed_spx_5m_bars(
        gw_ok,
        start_date=dt.date(2026, 12, 21),
        end_date=dt.date(2026, 12, 21),
        now_utc_ns=now_ns,
        limiter=SnapshotLimiter(),
    )
    assert res.pages_fetched == 2
    assert res.deduplicated_count == 1
    assert len(res.completed_bars) == 2

    # Conflicting duplicate refuses immediately.
    row_conflict = _make_bar_row("2026-12-21 09:35:00", close_p="5903.00")
    gw_conflict = _FakeHistoryGateway(pages=[([row_a, row_conflict], None)])
    with pytest.raises(FeedError, match="history-conflicting-duplicate"):
        fetch_completed_spx_5m_bars(
            gw_conflict,
            start_date=dt.date(2026, 12, 21),
            end_date=dt.date(2026, 12, 21),
            now_utc_ns=now_ns,
            limiter=SnapshotLimiter(),
        )

    # Truncated pagination fails closed.
    gw_trunc = _FakeHistoryGateway(pages=[([row_a], b"p2"), ([row_b], b"p3")])
    with pytest.raises(FeedError, match="history-pagination-truncated"):
        fetch_completed_spx_5m_bars(
            gw_trunc,
            start_date=dt.date(2026, 12, 21),
            end_date=dt.date(2026, 12, 21),
            now_utc_ns=now_ns,
            max_pages=2,
            limiter=SnapshotLimiter(),
        )


def test_invalid_ohlc_and_symbol_rejected() -> None:
    now_ns = _ny_ns(2026, 12, 22, 12, 0)
    with pytest.raises(FeedError, match="invalid-kline-ohlc"):
        decode_spx_kline_bar(
            _make_bar_row("2026-12-21 09:35:00", high_p="5899.00", close_p="5902.50"),
            now_utc_ns=now_ns,
            received_time_utc=now_ns,
        )
    with pytest.raises(FeedError, match="unexpected-kline-symbol"):
        decode_spx_kline_bar(
            _make_bar_row("2026-12-21 09:35:00", code="US.SPY"),
            now_utc_ns=now_ns,
            received_time_utc=now_ns,
        )


def test_redaction_and_clean_gateway_close(monkeypatch: pytest.MonkeyPatch) -> None:
    secret = "a1b2c3d4e5f6g7h8i9j0k1l2m3n4o5p6"
    redacted = redact_reason(f"auth failed for key={secret}\nextra line", secret=secret)
    assert secret not in redacted
    assert "extra line" not in redacted
    assert "[REDACTED]" in redacted

    # Ensure MoomooHistoryGateway.close clears internal context & token safely.
    class _FakeCtx:
        def __init__(self) -> None:
            self.closed = False

        def close(self) -> None:
            self.closed = True

    cleared = []
    monkeypatch.setitem(
        sys.modules,
        "moomoo",
        SimpleNamespace(SysConfig=SimpleNamespace(set_token=cleared.append)),
    )
    gw = MoomooHistoryGateway(load_config())
    fake_ctx = _FakeCtx()
    gw._context = fake_ctx
    gw._token_set = True
    gw.close()
    assert fake_ctx.closed is True
    assert gw._context is None
    assert gw._token_set is False
    assert cleared == [None]


def test_history_sdk_request_uses_only_fixed_read_only_parameters(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[str, dict[str, object]]] = []

    class Frame:
        def to_dict(self, *, orient: str) -> list[dict[str, object]]:
            assert orient == "records"
            return [{"code": "US..SPX"}]

    class Context:
        def request_history_kline(
            self, code: str, **kwargs: object
        ) -> tuple[int, Frame, None]:
            calls.append((code, kwargs))
            return 0, Frame(), None

    gateway = MoomooHistoryGateway(load_config())
    gateway._context = Context()
    monkeypatch.setattr(gateway, "_ensure_context", lambda: gateway._context)
    monkeypatch.setitem(sys.modules, "moomoo", SimpleNamespace(RET_OK=0))
    rows, next_page = gateway.history_kline(
        "US..SPX", start="2026-12-21", end="2026-12-22", max_count=100
    )
    assert rows == [{"code": "US..SPX"}]
    assert next_page is None
    assert calls == [
        (
            "US..SPX",
            {
                "start": "2026-12-21",
                "end": "2026-12-22",
                "ktype": "K_5M",
                "autype": "None",
                "max_count": 100,
                "page_req_key": None,
            },
        )
    ]


def test_permission_check_hook_fails_closed() -> None:
    gw_unknown = _FakeHistoryGateway(
        pages=[], state={"qot_logined": True, "market_us": "MORNING"}
    )
    res_unknown = check_quote_permissions(gw_unknown)
    assert res_unknown.allowed is False
    assert res_unknown.delivery_mode == "unknown"
    assert res_unknown.reason == "permission-unverified"

    gw_delayed = _FakeHistoryGateway(
        pages=[],
        state={
            "qot_logined": True,
            "market_us": "MORNING",
            "index_delivery_mode": "delayed",
        },
    )
    res_delayed = check_quote_permissions(gw_delayed)
    assert res_delayed.allowed is False
    assert res_delayed.delivery_mode == "unknown"
    assert res_delayed.reason == "permission-unverified"

    gw_live = _FakeHistoryGateway(
        pages=[],
        state={
            "qot_logined": True,
            "market_us": "MORNING",
            "index_delivery_mode": "real-time",
        },
    )
    res_live = check_quote_permissions(gw_live)
    assert res_live.allowed is False
    assert res_live.delivery_mode == "unknown"

    gw_logout = _FakeHistoryGateway(pages=[], state={"qot_logined": False})
    res_logout = check_quote_permissions(gw_logout)
    assert res_logout.allowed is False
    assert res_logout.reason == "permission-unverified"


def test_real_moomoo_entitlement_blocks_silver_write(tmp_path: Path) -> None:
    now_ns = _ny_ns(2026, 12, 22, 12, 0)
    bar = decode_spx_kline_bar(
        _make_bar_row("2026-12-21 09:35:00"),
        now_utc_ns=now_ns,
        received_time_utc=now_ns,
    )
    real_ents = load_yaml_model(
        Path(__file__).resolve().parents[1] / "config" / "entitlements.yaml",
        EntitlementRegistry,
    )
    with pytest.raises(FeedError, match="canonical-moomoo-admission-pending"):
        write_spx_silver_batch(
            tmp_path / "silver",
            bars=(bar,),
            entitlements=real_ents,
            entitlement_policy="entitlement:moomoo-primary-live",
            correlation_id="corr:blocked-moomoo",
            source="moomoo",
        )


def test_forming_bar_refused_before_silver_write(tmp_path: Path) -> None:
    now_ns = _ny_ns(2026, 12, 22, 9, 32)
    forming = _synthetic_bar(
        _make_bar_row("2026-12-22 09:35:00"),
        now_utc_ns=now_ns,
        received_time_utc=now_ns,
    )
    assert forming.is_forming is True
    with pytest.raises(FeedError, match="forming-bar-cannot-be-committed"):
        write_spx_silver_batch(
            tmp_path / "silver",
            bars=(forming,),
            entitlements=_synthetic_entitlements(now_ns),
            entitlement_policy="entitlement:synthetic-live",
            correlation_id="corr:forming",
            source="synthetic-live",
        )


def test_end_to_end_synthetic_silver_replay_to_v2_spx_bars(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    as_of_ns = _ny_ns(2026, 12, 21, 10, 0)
    rows = [
        _make_bar_row(
            (dt.datetime(2026, 12, 21, 9, 35) + dt.timedelta(minutes=i * 5)).strftime(
                "%Y-%m-%d %H:%M:%S"
            ),
            close_p=str(5900 + i),
        )
        for i in range(6)
    ]
    gw = _FakeHistoryGateway(pages=[(rows, None)])
    fetched = fetch_completed_spx_5m_bars(
        gw,
        start_date=dt.date(2026, 12, 21),
        end_date=dt.date(2026, 12, 21),
        now_utc_ns=as_of_ns,
        limiter=SnapshotLimiter(),
    )
    assert len(fetched.completed_bars) == 6

    ents = _synthetic_entitlements(as_of_ns)
    policy = _synthetic_policy(as_of_ns)
    storage_root = tmp_path / "silver"
    # The real gateway has no verified event-quality signal yet. This synthetic
    # fixture simulates explicitly green evidence without changing that default.
    import ceres_feed_moomoo.history as history

    original_envelope = history._envelope

    def green_fixture_envelope(**kw: object) -> str:
        event = MarketEvent.model_validate_json(original_envelope(**kw))
        return event.model_copy(update={"quality_state": "green"}).model_dump_json()

    monkeypatch.setattr(history, "_envelope", green_fixture_envelope)
    written = write_spx_silver_batch(
        storage_root,
        # Simulated streaming receipts, not evidence about the historical SDK call.
        bars=tuple(
            replace(bar, received_time_utc=bar.end_time_utc, origin="synthetic-live")
            for bar in fetched.completed_bars
        ),
        entitlements=ents,
        entitlement_policy="entitlement:synthetic-live",
        correlation_id="corr:e2e-bars",
        source="synthetic-live",
        spot_price=Decimal("5905.00"),
        spot_event_time_utc=as_of_ns,
        received_time_utc=as_of_ns,
    )

    store = BridgeStore(clock=lambda: as_of_ns)
    store.set_registry(load_registry())
    store.set_entitlements(ents)
    store.set_purpose_policy(policy)
    store.set_sentinel("GREEN")

    auth = ReplayCheckpointAuthenticator(
        hashlib.sha256(b"ceres-moomoo-history-test").digest()
    )
    engine = ReplayEngine(
        registry=load_registry(),
        code_version=_CODE_VERSION,
        checkpoint_authenticator=auth,
    )
    args = dict(
        storage_root=storage_root,
        store=store,
        replay_engine=engine,
        source="synthetic-live",
        entitlement_policy="entitlement:synthetic-live",
        as_of_utc=as_of_ns,
        correlation_id="corr:e2e-bars",
        bar_records=written.bar_records,
        entitlements=ents,
        purpose_policy=policy,
        timestamp_contract=_timestamp_contract("synthetic-live", "bar"),
        sentinel_request_factory=_sentinel_factory,
        feature_config=FeatureEngineConfig(
            max_retained_observations_per_stream=100, reseed_after_observations=100
        ),
        replay_id="replay:synthetic-bars",
        event_time_gap_limit_ns=600_000_000_000,
    )
    with pytest.raises(FeedError, match="sentinel-not-green"):
        publish_spx_silver_to_bridge(**args, sentinel="RED")
    with pytest.raises(PermissionError):
        publish_spx_silver_to_bridge(
            **(
                args
                | {"purpose_policy": PurposePolicyExtension(schema_version="2.1.0")}
            )
        )
    store.set_purpose_policy(PurposePolicyExtension(schema_version="2.1.0"))
    with pytest.raises(PermissionError):
        publish_spx_silver_to_bridge(**args)
    store.set_purpose_policy(policy)
    with pytest.raises(StorageEntitlementError, match="strict-replay"):
        publish_spx_silver_to_bridge(
            **(
                args
                | {
                    "timestamp_contract": _timestamp_contract(
                        "synthetic-live", "bar", strict=False
                    )
                }
            )
        )
    with pytest.raises(FeedError, match="spot-evidence-required"):
        publish_spx_silver_to_bridge(**args, spx_price=Decimal("1234"))
    real_admit = history.admit
    for change in (
        {"analysis_permitted": False},
        {"sentinel_status": "RED"},
        {"ingest_gap": True},
    ):

        def rejected_admit(
            *pos: object, change: dict[str, object] = change, **kw: object
        ) -> object:
            batch = real_admit(*pos, **kw)
            log = batch.logs[0]
            altered = log.observations[0].model_copy(update=change)
            return batch.model_copy(
                update={
                    "logs": (
                        log.model_copy(
                            update={"observations": (altered, *log.observations[1:])}
                        ),
                    )
                }
            )

        with monkeypatch.context() as patch:
            patch.setattr(history, "admit", rejected_admit)
            with pytest.raises(FeedError, match="evidence-not-admissible"):
                publish_spx_silver_to_bridge(**args)
    frame = publish_spx_silver_to_bridge(**args)
    assert frame.spx_price == Decimal("5905.00")

    session = LoopbackSessionConfig(
        allowed_origin="http://127.0.0.1:8799",
        session_token="s" * 40,
        bootstrap_code="b" * 40,
    )
    app = create_app(environment={}, store=store, v2_session=session)
    client = TestClient(app, base_url="http://127.0.0.1:8799")
    resp = client.get(
        "/v2/spx/bars",
        headers={
            "X-Ceres-Session": session.session_token,
            "Origin": "http://127.0.0.1:8799",
        },
    )
    assert resp.status_code == 200
    parsed = SpxBarsResponseV2.model_validate(resp.json())
    assert parsed.status == "ok"
    assert parsed.authorization.status == "authorized"
    assert parsed.provenance.status == "committed-storage"
    assert len(parsed.bars) == 6
    assert parsed.bars[-1].close == Decimal("5905")


def test_spx_identity_is_enforced_at_all_boundaries(tmp_path: Path) -> None:
    now = _ny_ns(2026, 12, 22, 12, 0)
    row = _make_bar_row("2026-12-21 09:35:00")
    with pytest.raises(FeedError, match="unexpected-kline-symbol"):
        _synthetic_bar(
            {**row, "code": "US.SPY"},
            now_utc_ns=now,
            received_time_utc=now,
            expected_code="US.SPY",
        )
    with pytest.raises(FeedError, match="unexpected-kline-symbol"):
        _synthetic_bar(
            {k: v for k, v in row.items() if k != "code"},
            now_utc_ns=now,
            received_time_utc=now,
        )
    with pytest.raises(FeedError, match="invalid-numeric-field"):
        _synthetic_bar(
            {k: v for k, v in row.items() if k != "volume"},
            now_utc_ns=now,
            received_time_utc=now,
        )
    with pytest.raises(FeedError, match="unexpected-kline-symbol"):
        fetch_completed_spx_5m_bars(
            _FakeHistoryGateway([]),
            start_date=dt.date(2026, 12, 21),
            end_date=dt.date(2026, 12, 21),
            code="US.SPY",
        )
    bar = _synthetic_bar(row, now_utc_ns=now, received_time_utc=now)
    with pytest.raises(FeedError, match="unexpected-kline-symbol"):
        write_spx_silver_batch(
            tmp_path,
            bars=(replace(bar, code="US.SPY"),),
            entitlements=_synthetic_entitlements(now),
            entitlement_policy="entitlement:synthetic-live",
            correlation_id="test",
            source="synthetic-live",
        )


def test_runner_script_refuses_without_live_opt_in(
    capsys: pytest.CaptureFixture[str],
) -> None:
    mod = _load_runner_module()
    exit_code = mod.main([])
    assert exit_code == 2
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "refused"
    assert payload["reason"] == "live-opt-in-required"


def _import_snapshot(root: Path) -> tuple[object, dict[str, bytes]]:
    with ParquetSegmentStorage(root) as storage:
        entries = storage.manifest.segment_manifest()
    files = {
        str(path.relative_to(root)): path.read_bytes()
        for path in root.rglob("*.parquet")
    }
    return entries, files


def _import_args(root: Path, now: int) -> dict[str, object]:
    return dict(
        storage_root=root,
        entitlements=_synthetic_entitlements(now),
        entitlement_policy="entitlement:synthetic-live",
        correlation_id="corr:import-guard",
        source="synthetic-live",
    )


@pytest.mark.parametrize("corrected", [False, True])
def test_repeated_record_refuses_without_replacing_committed_data(
    tmp_path: Path,
    corrected: bool,
) -> None:
    now = _ny_ns(2026, 12, 22, 12, 0)
    bar = _synthetic_bar(
        _make_bar_row("2026-12-22 09:35:00"), now_utc_ns=now, received_time_utc=now
    )
    args = _import_args(tmp_path, now)
    write_spx_silver_batch(**args, bars=(bar,))
    before = _import_snapshot(tmp_path)
    repeated = (
        replace(bar, close=Decimal("5903"), received_time_utc=now + 1)
        if corrected
        else bar
    )
    with pytest.raises(FeedError, match="history-record-already-committed"):
        write_spx_silver_batch(**args, bars=(repeated,), start_bar_seq=9)
    assert _import_snapshot(tmp_path) == before


def test_appends_require_nonoverlapping_intervals_and_advancing_sequences(
    tmp_path: Path,
) -> None:
    now = _ny_ns(2026, 12, 22, 12, 0)

    def bar_at(clock: str) -> object:
        return _synthetic_bar(
            _make_bar_row(f"2026-12-22 {clock}"), now_utc_ns=now, received_time_utc=now
        )

    args = _import_args(tmp_path, now)
    write_spx_silver_batch(**args, bars=(bar_at("09:35:00"),))
    before = _import_snapshot(tmp_path)
    with pytest.raises(FeedError, match="history-sequence-not-advancing"):
        write_spx_silver_batch(**args, bars=(bar_at("09:40:00"),))
    with pytest.raises(FeedError, match="history-overlapping-intervals"):
        write_spx_silver_batch(**args, bars=(bar_at("09:37:00"),), start_bar_seq=2)
    assert _import_snapshot(tmp_path) == before
    written = write_spx_silver_batch(
        **args, bars=(bar_at("09:40:00"),), start_bar_seq=2
    )
    assert written.bar_records[0].sequence_number == 2
    assert len(_import_snapshot(tmp_path)[0]) == 2


def test_spot_conflict_preflight_does_not_commit_new_bars(tmp_path: Path) -> None:
    now = _ny_ns(2026, 12, 22, 12, 0)
    args = _import_args(tmp_path, now)
    spot = dict(
        spot_price=Decimal("5902.50"), spot_event_time_utc=now, received_time_utc=now
    )
    write_spx_silver_batch(**args, bars=(), **spot)
    before = _import_snapshot(tmp_path)
    bar = _synthetic_bar(
        _make_bar_row("2026-12-22 09:35:00"), now_utc_ns=now, received_time_utc=now
    )
    with pytest.raises(FeedError, match="history-record-already-committed"):
        write_spx_silver_batch(**args, bars=(bar,), **spot)
    assert _import_snapshot(tmp_path) == before


def test_history_writer_refuses_a_busy_import_lock(tmp_path: Path) -> None:
    now = _ny_ns(2026, 12, 22, 12, 0)
    bar = _synthetic_bar(
        _make_bar_row("2026-12-22 09:35:00"), now_utc_ns=now, received_time_utc=now
    )
    with ParquetSegmentStorage(tmp_path) as storage:
        lock_path = storage.layout.state / "spx-history-write.lock"
    with _exclusive_file(lock_path):
        with pytest.raises(FeedError, match="history-write-busy"):
            write_spx_silver_batch(**_import_args(tmp_path, now), bars=(bar,))
    assert _import_snapshot(tmp_path) == ((), {})


def test_writer_refuses_expired_rights_at_actual_write_time(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = _ny_ns(2026, 12, 22, 12, 0)
    day = 86_400_000_000_000
    bar = _synthetic_bar(
        _make_bar_row("2026-12-22 09:35:00"), now_utc_ns=now, received_time_utc=now
    )
    registry = _synthetic_entitlements(now)
    expired = registry.records[0].model_copy(update={"expires_at_utc": now + day})
    registry = registry.model_copy(update={"records": (expired,)})
    monkeypatch.setattr(history_module, "server_now_ns", lambda: now + 2 * day)
    with pytest.raises(
        StorageEntitlementError, match="does not currently allow storage"
    ):
        write_spx_silver_batch(
            tmp_path,
            bars=(bar,),
            entitlements=registry,
            entitlement_policy="entitlement:synthetic-live",
            correlation_id="test",
            source="synthetic-live",
        )
    assert _import_snapshot(tmp_path) == ((), {})


def test_writer_checks_retention_at_actual_write_time(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = _ny_ns(2026, 12, 22, 12, 0)
    day = 86_400_000_000_000
    bar = _synthetic_bar(
        _make_bar_row("2026-12-22 09:35:00"), now_utc_ns=now, received_time_utc=now
    )
    registry = _synthetic_entitlements(now)
    short_retention = registry.records[0].model_copy(update={"retention_days": 1})
    registry = registry.model_copy(update={"records": (short_retention,)})
    monkeypatch.setattr(history_module, "server_now_ns", lambda: now + 2 * day)
    with pytest.raises(StorageEntitlementError, match="retention window"):
        write_spx_silver_batch(
            tmp_path,
            bars=(bar,),
            entitlements=registry,
            entitlement_policy="entitlement:synthetic-live",
            correlation_id="test",
            source="synthetic-live",
        )
    assert _import_snapshot(tmp_path) == ((), {})


def test_writer_refuses_falsely_completed_future_bar(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = _ny_ns(2026, 12, 22, 9, 32)
    bar = _synthetic_bar(
        _make_bar_row("2026-12-22 09:35:00"), now_utc_ns=now, received_time_utc=now
    )
    monkeypatch.setattr(history_module, "server_now_ns", lambda: now)
    with pytest.raises(FeedError, match="forming-bar-cannot-be-committed"):
        write_spx_silver_batch(
            **_import_args(tmp_path, now), bars=(replace(bar, is_forming=False),)
        )
    assert not tmp_path.joinpath("silver").exists()


def test_writer_preflights_future_spot_before_committing_bars(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = _ny_ns(2026, 12, 22, 12, 0)
    bar = _synthetic_bar(
        _make_bar_row("2026-12-22 09:35:00"), now_utc_ns=now, received_time_utc=now
    )
    monkeypatch.setattr(history_module, "server_now_ns", lambda: now)
    with pytest.raises(StorageEntitlementError, match="not available at storage time"):
        write_spx_silver_batch(
            **_import_args(tmp_path, now),
            bars=(bar,),
            spot_price=Decimal("5902.50"),
            spot_event_time_utc=now + 1,
            received_time_utc=now + 1,
        )
    assert _import_snapshot(tmp_path) == ((), {})


@pytest.mark.parametrize(
    "clock",
    [1797863700, 1797863700000, "1797863700", "1797863700000", "2026-12-21T09:35:00Z"],
)
def test_sdk_history_rejects_other_transport_clock_formats(clock):
    now = _ny_ns(2026, 12, 23, 12, 0)
    row = _make_bar_row("2026-12-21 09:35:00")
    row["time_key"] = clock
    with pytest.raises(FeedError, match="invalid-kline-time"):
        decode_spx_kline_bar(row, now_utc_ns=now, received_time_utc=now)


def test_moomoo_writer_stays_locked_even_with_permissive_fixture_rights(tmp_path):
    now = _ny_ns(2026, 12, 23, 12, 0)
    synthetic = _synthetic_entitlements(now)
    moomoo = EntitlementRegistry(
        schema_version="1.0.0",
        records=(
            synthetic.records[0].model_copy(
                update={
                    "source": "moomoo",
                    "entitlement_policy": "entitlement:moomoo-fixture",
                }
            ),
        ),
    )
    bar = decode_spx_kline_bar(
        _make_bar_row("2026-12-21 09:35:00"), now_utc_ns=now, received_time_utc=now
    )
    with pytest.raises(FeedError, match="canonical-moomoo-admission-pending"):
        write_spx_silver_batch(
            tmp_path / "untouched",
            bars=(bar,),
            entitlements=moomoo,
            entitlement_policy="entitlement:moomoo-fixture",
            correlation_id="corr:blocked",
        )
    assert not (tmp_path / "untouched").exists()


def _synthetic_bar(*args, **kwargs):
    # The numbers originate in offline test fixtures, not a provider request.
    return replace(decode_spx_kline_bar(*args, **kwargs), origin="synthetic-live")


@pytest.mark.parametrize("source", ["synthetic-live", "ibkr", "other"])
def test_decoded_moomoo_origin_cannot_be_relabelled_by_writer_argument(
    tmp_path, source
):
    now = _ny_ns(2026, 12, 23, 12, 0)
    bar = decode_spx_kline_bar(
        _make_bar_row("2026-12-21 09:35:00"), now_utc_ns=now, received_time_utc=now
    )
    assert bar.origin == "moomoo"
    with pytest.raises(FeedError, match="history-source-origin-mismatch"):
        write_spx_silver_batch(
            tmp_path / "untouched",
            bars=(bar,),
            entitlements=_synthetic_entitlements(now),
            entitlement_policy="entitlement:synthetic-live",
            correlation_id="corr:relabel",
            source=source,
        )
    assert not (tmp_path / "untouched").exists()


def test_real_provider_publisher_refuses_before_any_store_or_replay_access(tmp_path):
    with pytest.raises(FeedError, match="canonical-moomoo-admission-pending"):
        publish_spx_silver_to_bridge(
            storage_root=tmp_path,
            store=None,
            replay_engine=None,
            source="moomoo",
            entitlement_policy="entitlement:moomoo-primary-live",
            as_of_utc=1,
            correlation_id="corr:blocked",
            bar_records=(),
            entitlements=None,
            purpose_policy=None,
            timestamp_contract=None,
            sentinel_request_factory=None,
            feature_config=None,
            replay_id="replay:blocked",
            event_time_gap_limit_ns=1,
        )
    assert not list(tmp_path.iterdir())
