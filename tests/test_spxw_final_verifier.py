"""Deterministic offline and HTTP tests for the SPXW publication gate."""

from __future__ import annotations

import asyncio
import datetime as dt
import math
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from typing import Literal

import httpx
import pytest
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
    create_app,
    verify_spxw_plan_evidence,
)
from ceres_bridge.models import SpxwPlanResponse
from ceres_bridge.plan_evidence import RATE_CONVENTION
from ceres_contracts import (
    DuckDBHistoryReader,
    EntitlementRegistry,
    ParquetSegmentStorage,
    ProviderEntitlement,
    StorageLayout,
)
from ceres_contracts.contracts import Bar, PriceValue
from ceres_contracts.provider_governance import PurposeGrant, PurposePolicyExtension
from ceres_contracts.storage_contracts import value_body_digest
from ceres_features.models import OptionQuoteObservation
from ceres_features.watermark import admit
from ceres_quant import exact_from_float, price_european, years_between_utc_ns
from ceres_ranking import build_spxw_intraday_plan, resolve_spxw_zero_dte
from ceres_registry import load_registry

_SECOND = 1_000_000_000
_BAR_NS = 300 * _SECOND
_SOURCE = "test-live"
_POLICY = "entitlement:test-live"
_SPOT = Decimal("5000")
_STRIKE = Decimal("5000")
_RATE = Decimal("0.05")


def _ns(text: str) -> int:
    instant = dt.datetime.fromisoformat(text)
    delta = instant.astimezone(dt.UTC) - dt.datetime(1970, 1, 1, tzinfo=dt.UTC)
    return (delta.days * 86400 + delta.seconds) * _SECOND + delta.microseconds * 1000


NOW = _ns("2026-12-15T16:00:10+00:00")
OPENED = _ns("2026-12-15T14:30:00+00:00")
RTH_CLOSE = _ns("2026-12-15T21:00:00+00:00")
NEAR_CLOSE_QUOTE = _ns("2026-12-15T20:59:55+00:00")
NEAR_CLOSE_PRE = _ns("2026-12-15T20:59:58+00:00")
NEAR_CLOSE_AFTER = _ns("2026-12-15T21:00:01+00:00")


class _SteppingClock:
    """Deterministic injected clock that returns each step in order."""

    def __init__(self, *ticks: int) -> None:
        self._ticks = list(ticks)
        self.calls = 0

    def __call__(self) -> int:
        if not self._ticks:
            raise AssertionError("clock exhausted")
        index = min(self.calls, len(self._ticks) - 1)
        self.calls += 1
        return self._ticks[index]


def _entitlements(
    *,
    expires_at_utc: int = RTH_CLOSE + 86400 * _SECOND,
    display_right: Literal["allowed", "denied", "unknown"] = "allowed",
) -> EntitlementRegistry:
    row = ProviderEntitlement(
        schema_version="1.0.0",
        source=_SOURCE,
        entitlement_policy=_POLICY,
        data_classification="normalized",
        delivery_mode="live",
        delay_seconds=0,
        storage_right="allowed",
        display_right=display_right,
        retention_right="allowed",
        retention_days=30,
        redistribution_right="denied",
        provider_payload_right="denied",
        rate_limits=("synthetic-only",),
        live_history_schema_consistent="yes",
        verification_status="verified",
        evidence_refs=("test:verifier",),
        reviewed_at_utc=OPENED - 86400 * _SECOND,
        expires_at_utc=expires_at_utc,
    )
    return EntitlementRegistry(schema_version="1.0.0", records=(row,))


def _purpose_policy(
    *,
    allow_compute: bool = True,
    expires_at_utc: int = RTH_CLOSE + 86400 * _SECOND,
    revoked_policies: tuple[str, ...] = (),
) -> PurposePolicyExtension:
    grants = [
        PurposeGrant(
            schema_version="2.1.0",
            source=_SOURCE,
            entitlement_policy=_POLICY,
            purpose="derived_use",
            artifact_classes=("derived",),
            decision="allowed",
            verification_status="verified",
            evidence_refs=("test:verifier",),
            reviewed_at_utc=OPENED - 86400 * _SECOND,
            expires_at_utc=expires_at_utc,
        )
    ]
    if allow_compute:
        grants.append(
            PurposeGrant(
                schema_version="2.1.0",
                source=_SOURCE,
                entitlement_policy=_POLICY,
                purpose="local_compute",
                artifact_classes=("normalized",),
                decision="allowed",
                verification_status="verified",
                evidence_refs=("test:verifier",),
                reviewed_at_utc=OPENED - 86400 * _SECOND,
                expires_at_utc=expires_at_utc,
            )
        )
    return PurposePolicyExtension(
        schema_version="2.1.0",
        grants=tuple(grants),
        revoked_entitlement_policies=revoked_policies,
    )


def _quote_pair(valuation_ns: int) -> tuple[Decimal, Decimal, int, float]:
    registry = load_registry()
    found = resolve_spxw_zero_dte(registry, valuation_ns)
    assert isinstance(found, tuple)
    _, expiry = found
    tte = years_between_utc_ns(valuation_ns, expiry)
    discount = math.exp(-float(_RATE) * tte)
    forward = float(_SPOT) * math.exp(float(_RATE) * tte)
    solved = price_european(
        "call",
        forward=forward,
        strike=float(_STRIKE),
        discount_factor=discount,
        volatility=0.20,
        tte_years=tte,
    )
    assert solved.price is not None
    mid = exact_from_float(solved.price)
    half_spread = min(Decimal("0.20"), mid / Decimal("4"))
    return mid - half_spread, mid + half_spread, expiry, discount


def _committed_evidence(
    tmp_path: Path,
    *,
    name: str = "valid",
    quote_time_utc: int = NOW - 10,
    available_time_utc: int | None = None,
    bar_count: int = 18,
    spot_available_time_utc: int | None = None,
    write_time_utc: int | None = None,
    right: Literal["call", "put"] = "call",
) -> tuple[PlanEvidence, DuckDBHistoryReader, Path]:
    registry = load_registry()
    avail = quote_time_utc + 2 if available_time_utc is None else available_time_utc
    spot_avail = avail if spot_available_time_utc is None else spot_available_time_utc
    commit_time = max(avail, spot_avail) if write_time_utc is None else write_time_utc
    bid, ask, expiry, _discount = _quote_pair(quote_time_utc)
    day_iso = resolve_spxw_zero_dte(registry, quote_time_utc)[0].isoformat()  # type: ignore[index]
    ents = _entitlements()

    def _price(value: Decimal) -> PriceValue:
        return PriceValue(
            schema_version="1.0.0",
            value=value,
            tick_size=Decimal("1"),
            multiplier=Decimal("1"),
            currency="USD",
        )

    def _bar(index: int) -> Bar:
        start = OPENED + index * _BAR_NS
        end = start + _BAR_NS
        low = Decimal("4992") + Decimal(index % 4)
        return Bar(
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
            source=_SOURCE,
            sequence_number=index + 5,
        )

    call_body = make_option_quote_body(
        record_id="event:call",
        bid=str(bid),
        ask=str(ask),
        strike=str(_STRIKE),
        expiration_date=day_iso,
        option_right="call",
        canonical_symbol="SPXW",
    )
    put_body = make_option_quote_body(
        record_id="event:put",
        bid=str(bid),
        ask=str(ask),
        strike=str(_STRIKE),
        expiration_date=day_iso,
        option_right="put",
        canonical_symbol="SPXW",
    )
    spot_body = make_index_level_body(
        record_id="event:spot",
        level=str(_SPOT),
        canonical_symbol="SPX",
    )
    rate_body = make_rate_body(
        record_id="event:rate",
        value=str(_RATE),
        convention=RATE_CONVENTION,
        canonical_symbol="USD",
    )
    items: list[tuple[object, str, str, str, int, int]] = [
        (call_body, "option-quote", "SPXW", "SPXW-C", quote_time_utc, avail),
        (put_body, "option-quote", "SPXW", "SPXW-P", quote_time_utc, avail),
        (spot_body, "index-level", "SPX", "SPX", quote_time_utc, spot_avail),
        (
            rate_body,
            "rate",
            "USD",
            "USD",
            OPENED - 86400 * _SECOND,
            OPENED - 86400 * _SECOND + 2,
        ),
    ]
    for index in range(bar_count):
        body = _bar(index)
        items.append(
            (body, "bar", "SPX", "SPX", body.end_time_utc, body.end_time_utc + 2)
        )

    records = []
    dispositions = []
    for seq, (body, record_type, symbol, source_symbol, ev_ts, av_ts) in enumerate(
        items, 1
    ):
        raw = body.model_dump_json()  # type: ignore[attr-defined]
        record = make_storage_record(
            source=_SOURCE,
            record_type=record_type,
            record_id=body.bar_id if isinstance(body, Bar) else body.record_id,  # type: ignore[attr-defined]
            source_symbol=source_symbol,
            canonical_symbol=symbol,
            event_time_utc=ev_ts,
            available_time_utc=av_ts,
            sequence_number=seq,
            entitlement_policy=_POLICY,
        ).model_copy(
            update={"value_body_json": raw, "value_body_sha256": value_body_digest(raw)}
        )
        records.append(record)
        dispositions.append(
            make_disposition(record, arrival_index=seq, order_index=seq)
        )

    assert expiry > quote_time_utc
    batch = admit(
        [dispositions],
        as_of_utc=max(commit_time, max(rec.available_time_utc for rec in records)),
        config=make_config(max_retained_observations_per_stream=128),
    )
    admitted = {obs.record_id: obs for log in batch.logs for obs in log.observations}
    evidence = PlanEvidence(
        right=right,
        call=admitted["event:call"],
        put=admitted["event:put"],
        spot=admitted["event:spot"],
        rate=admitted["event:rate"],
        bars=tuple(admitted[f"bar:{index}"] for index in range(bar_count)),
        records=tuple(records),
    )
    root = tmp_path / name
    by_type: dict[str, list[object]] = {}
    for record in evidence.records:
        by_type.setdefault(record.record_type, []).append(record)
    with ParquetSegmentStorage(root) as storage:
        for group in by_type.values():
            storage.write_segment(tuple(group), ents, commit_time)  # type: ignore[arg-type]
    return evidence, DuckDBHistoryReader(StorageLayout(root)), root


def _make_store(
    *,
    clock: _SteppingClock,
    entitlements: EntitlementRegistry | None = None,
    purpose_policy: PurposePolicyExtension | None = None,
    sentinel: Literal["GREEN", "AMBER", "RED", "UNKNOWN"] = "GREEN",
) -> BridgeStore:
    store = BridgeStore(
        entitlements=_entitlements() if entitlements is None else entitlements,
        purpose_policy=_purpose_policy() if purpose_policy is None else purpose_policy,
        clock=clock,
    )
    store.set_sentinel(sentinel)
    store.set_registry(load_registry())
    return store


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


def _write_call_correction(
    root: Path,
    evidence: PlanEvidence,
    *,
    available_time_utc: int,
    bid_delta: Decimal = Decimal("0.50"),
) -> None:
    original = evidence.records[0]
    body = evidence.call.body
    assert isinstance(body, OptionQuoteObservation)
    revised_body = body.model_copy(
        update={"bid": body.bid + bid_delta, "ask": body.ask + bid_delta}
    )
    revised_raw = revised_body.model_dump_json()
    correction = original.model_copy(
        update={
            "revision": original.revision + 1,
            "available_time_utc": available_time_utc,
            "provider_time_utc": available_time_utc,
            "received_time_utc": available_time_utc,
            "value_body_json": revised_raw,
            "value_body_sha256": value_body_digest(revised_raw),
        }
    )
    with ParquetSegmentStorage(root) as storage:
        storage.write_segment((correction,), _entitlements(), available_time_utc)


def test_valid_evidence_produces_deterministic_unsized_plan(tmp_path: Path) -> None:
    evidence, reader, _root = _committed_evidence(tmp_path)
    registry = load_registry()
    ents = _entitlements()
    policy = _purpose_policy()

    first = verify_spxw_plan_evidence(
        evidence,
        reader=reader,
        registry=registry,
        entitlements=ents,
        purpose_policy=policy,
        sentinel="GREEN",
        evidence_cutoff_utc=NOW,
        clock=_SteppingClock(NOW, NOW),
    )
    second = verify_spxw_plan_evidence(
        evidence,
        reader=reader,
        registry=registry,
        entitlements=ents,
        purpose_policy=policy,
        sentinel="GREEN",
        evidence_cutoff_utc=NOW,
        clock=_SteppingClock(NOW, NOW),
    )
    assert first == second
    assert first.status == "ok"
    assert first.reason is None
    assert first.plan is not None
    assert first.plan.size_state == "not-sized"
    assert first.plan.actionability == "suggestion-owner-manual"
    assert first.plan.dte == 0
    assert first.plan.contract.root == "SPXW"
    assert first.plan.quant_values.source == "ceres-quant"

    store = _make_store(clock=_SteppingClock(NOW))
    store.set_plan_evidence(evidence, as_of_utc=NOW, reader=reader)
    http_response = _get_plan(create_app({}, store=store))
    assert http_response == first


def test_separate_evidence_cutoff_and_verification_clock(tmp_path: Path) -> None:
    cutoff = NOW - 5 * _SECOND
    registry = load_registry()
    ents = _entitlements()
    policy = _purpose_policy()

    ok_evidence, ok_reader, _ = _committed_evidence(
        tmp_path,
        name="cutoff_ok",
        quote_time_utc=cutoff - 2,
        available_time_utc=cutoff,
    )
    ok_result = verify_spxw_plan_evidence(
        ok_evidence,
        reader=ok_reader,
        registry=registry,
        entitlements=ents,
        purpose_policy=policy,
        sentinel="GREEN",
        evidence_cutoff_utc=cutoff,
        clock=_SteppingClock(NOW, NOW),
    )
    assert ok_result.status == "ok"
    assert ok_result.plan is not None

    late_evidence, late_reader, _ = _committed_evidence(
        tmp_path,
        name="cutoff_late_record",
        quote_time_utc=cutoff - 2,
        available_time_utc=cutoff,
        spot_available_time_utc=NOW - 2 * _SECOND,
    )
    late_result = verify_spxw_plan_evidence(
        late_evidence,
        reader=late_reader,
        registry=registry,
        entitlements=ents,
        purpose_policy=policy,
        sentinel="GREEN",
        evidence_cutoff_utc=cutoff,
        clock=_SteppingClock(NOW, NOW),
    )
    assert late_result.status == "refused"
    assert late_result.reason == "evidence-not-yet-available"
    assert late_result.plan is None

    record_only_late = replace(
        ok_evidence,
        records=(
            ok_evidence.records[0].model_copy(
                update={"available_time_utc": cutoff + 1}
            ),
            *ok_evidence.records[1:],
        ),
    )
    record_late_result = verify_spxw_plan_evidence(
        record_only_late,
        reader=ok_reader,
        registry=registry,
        entitlements=ents,
        purpose_policy=policy,
        sentinel="GREEN",
        evidence_cutoff_utc=cutoff,
        clock=_SteppingClock(NOW, NOW),
    )
    assert record_late_result.status == "refused"
    assert record_late_result.reason == "evidence-not-yet-available"
    assert record_late_result.plan is None

    future_result = verify_spxw_plan_evidence(
        ok_evidence,
        reader=ok_reader,
        registry=registry,
        entitlements=ents,
        purpose_policy=policy,
        sentinel="GREEN",
        evidence_cutoff_utc=NOW + 1,
        clock=_SteppingClock(NOW),
    )
    assert future_result.status == "refused"
    assert future_result.reason == "evidence-not-yet-available"
    assert future_result.plan is None


@pytest.mark.parametrize("bad_cutoff", [True, -1, 2**63])
def test_invalid_cutoff_is_refused(tmp_path: Path, bad_cutoff: object) -> None:
    evidence, reader, _ = _committed_evidence(tmp_path)
    result = verify_spxw_plan_evidence(
        evidence,
        reader=reader,
        registry=load_registry(),
        entitlements=_entitlements(),
        purpose_policy=_purpose_policy(),
        sentinel="GREEN",
        evidence_cutoff_utc=bad_cutoff,  # type: ignore[arg-type]
        clock=_SteppingClock(NOW),
    )
    assert result.status == "refused"
    assert result.reason == "invalid-cutoff"
    assert result.plan is None


@pytest.mark.parametrize("sentinel", ["AMBER", "RED", "UNKNOWN"])
def test_non_green_sentinel_withholds_plan(
    tmp_path: Path, sentinel: Literal["AMBER", "RED", "UNKNOWN"]
) -> None:
    evidence, reader, _ = _committed_evidence(tmp_path)
    offline = verify_spxw_plan_evidence(
        evidence,
        reader=reader,
        registry=load_registry(),
        entitlements=_entitlements(),
        purpose_policy=_purpose_policy(),
        sentinel=sentinel,
        evidence_cutoff_utc=NOW,
        clock=_SteppingClock(NOW),
    )
    assert offline.status == "refused"
    assert offline.reason == "sentinel-not-green"
    assert offline.sentinel == sentinel
    assert offline.plan is None

    store = _make_store(clock=_SteppingClock(NOW), sentinel="GREEN")
    store.set_plan_evidence(evidence, as_of_utc=NOW, reader=reader)
    store.set_sentinel(sentinel)
    http_res = _get_plan(create_app({}, store=store))
    assert http_res.status == "refused"
    assert http_res.reason == "sentinel-not-green"
    assert http_res.plan is None


def test_provenance_segment_corruption_and_correction_refuse(tmp_path: Path) -> None:
    evidence, reader, root = _committed_evidence(tmp_path, name="corrupt")
    registry = load_registry()
    ents = _entitlements()
    policy = _purpose_policy()

    no_reader = verify_spxw_plan_evidence(
        evidence,
        reader=None,
        registry=registry,
        entitlements=ents,
        purpose_policy=policy,
        sentinel="GREEN",
        evidence_cutoff_utc=NOW,
        clock=_SteppingClock(NOW),
    )
    assert no_reader.status == "refused"
    assert no_reader.reason == "provenance-unverified"
    assert no_reader.plan is None

    unverified = replace(
        evidence,
        call=evidence.call.model_copy(
            update={"body_provenance": "caller-supplied-unverified"}
        ),
    )
    unverified_res = verify_spxw_plan_evidence(
        unverified,
        reader=reader,
        registry=registry,
        entitlements=ents,
        purpose_policy=policy,
        sentinel="GREEN",
        evidence_cutoff_utc=NOW,
        clock=_SteppingClock(NOW),
    )
    assert unverified_res.status == "refused"
    assert unverified_res.reason == "provenance-unverified"
    assert unverified_res.plan is None

    store = _make_store(clock=_SteppingClock(NOW))
    store.set_plan_evidence(evidence, as_of_utc=NOW, reader=reader)
    parquet_files = sorted(root.rglob("*.parquet"))
    assert parquet_files
    parquet_files[0].write_bytes(parquet_files[0].read_bytes() + b"x")
    offline_corrupt = verify_spxw_plan_evidence(
        evidence,
        reader=reader,
        registry=registry,
        entitlements=ents,
        purpose_policy=policy,
        sentinel="GREEN",
        evidence_cutoff_utc=NOW,
        clock=_SteppingClock(NOW),
    )
    assert offline_corrupt.status == "refused"
    assert offline_corrupt.reason == "provenance-unverified"
    assert offline_corrupt.plan is None
    http_corrupt = _get_plan(create_app({}, store=store))
    assert http_corrupt.status == "refused"
    assert http_corrupt.reason == "provenance-unverified"
    assert http_corrupt.plan is None

    fresh_ev, fresh_reader, fresh_root = _committed_evidence(tmp_path, name="deleted")
    fresh_store = _make_store(clock=_SteppingClock(NOW))
    fresh_store.set_plan_evidence(fresh_ev, as_of_utc=NOW, reader=fresh_reader)
    sorted(fresh_root.rglob("*.parquet"))[0].unlink()
    offline_deleted = verify_spxw_plan_evidence(
        fresh_ev,
        reader=fresh_reader,
        registry=registry,
        entitlements=ents,
        purpose_policy=policy,
        sentinel="GREEN",
        evidence_cutoff_utc=NOW,
        clock=_SteppingClock(NOW),
    )
    assert offline_deleted.status == "refused"
    assert offline_deleted.reason == "provenance-unverified"
    assert offline_deleted.plan is None
    http_deleted = _get_plan(create_app({}, store=fresh_store))
    assert http_deleted.status == "refused"
    assert http_deleted.reason == "provenance-unverified"
    assert http_deleted.plan is None

    # A drifted stream-window fingerprint also refuses.
    from ceres_bridge.verifier import PlanStreamWindow

    drifted_window = PlanStreamWindow(
        source=_SOURCE,
        record_type="option-quote",
        available_from_utc=OPENED,
        available_to_utc=NOW,
        manifest_sha256="0" * 64,
    )
    valid_ev, valid_reader, _ = _committed_evidence(tmp_path, name="drifted_window")
    drifted = verify_spxw_plan_evidence(
        valid_ev,
        reader=valid_reader,
        registry=registry,
        entitlements=ents,
        purpose_policy=policy,
        sentinel="GREEN",
        evidence_cutoff_utc=NOW,
        clock=_SteppingClock(NOW),
        stream_windows=(drifted_window,),
    )
    assert drifted.status == "refused"
    assert drifted.reason == "evidence-superseded"
    assert drifted.plan is None


def test_rights_and_stale_and_clock_skew_withhold_plan(tmp_path: Path) -> None:
    evidence, reader, _ = _committed_evidence(tmp_path)
    registry = load_registry()
    revoked = _purpose_policy(revoked_policies=(_POLICY,))

    no_rights = verify_spxw_plan_evidence(
        evidence,
        reader=reader,
        registry=registry,
        entitlements=_entitlements(),
        purpose_policy=revoked,
        sentinel="GREEN",
        evidence_cutoff_utc=NOW,
        clock=_SteppingClock(NOW),
    )
    assert no_rights.status == "refused"
    assert no_rights.reason == "purpose-unauthorized"
    assert no_rights.plan is None

    stale = verify_spxw_plan_evidence(
        evidence,
        reader=reader,
        registry=registry,
        entitlements=_entitlements(),
        purpose_policy=_purpose_policy(),
        sentinel="GREEN",
        evidence_cutoff_utc=NOW,
        clock=_SteppingClock(NOW + 16 * _SECOND),
    )
    assert stale.status == "refused"
    assert stale.reason == "stale-feed"
    assert stale.plan is None

    skewed = verify_spxw_plan_evidence(
        evidence,
        reader=reader,
        registry=registry,
        entitlements=_entitlements(),
        purpose_policy=_purpose_policy(),
        sentinel="GREEN",
        evidence_cutoff_utc=NOW - 2 * _SECOND,
        clock=_SteppingClock(NOW - 2 * _SECOND),
    )
    assert skewed.status == "refused"
    assert skewed.reason == "evidence-not-yet-available"
    assert skewed.plan is None

    # Skewed quote clock at pre-release check (clock stepped behind event time).
    skewed_release = verify_spxw_plan_evidence(
        evidence,
        reader=reader,
        registry=registry,
        entitlements=_entitlements(),
        purpose_policy=_purpose_policy(),
        sentinel="GREEN",
        evidence_cutoff_utc=None,
        clock=_SteppingClock(NOW, NOW - 2 * _SECOND),
    )
    assert skewed_release.status == "refused"
    assert skewed_release.reason == "clock-skew"
    assert skewed_release.plan is None

    # Invalid clock value also fails closed as clock-skew.
    invalid_clock = verify_spxw_plan_evidence(
        evidence,
        reader=reader,
        registry=registry,
        entitlements=_entitlements(),
        purpose_policy=_purpose_policy(),
        sentinel="GREEN",
        evidence_cutoff_utc=NOW,
        clock=lambda: -1,
    )
    assert invalid_clock.status == "refused"
    assert invalid_clock.reason == "clock-skew"
    assert invalid_clock.plan is None


def test_plan_expiring_during_computation_is_withheld_offline_and_http(
    tmp_path: Path,
) -> None:
    evidence, reader, _ = _committed_evidence(
        tmp_path,
        name="near_close",
        quote_time_utc=NEAR_CLOSE_QUOTE,
        available_time_utc=NEAR_CLOSE_QUOTE + 2,
        bar_count=77,
        write_time_utc=NEAR_CLOSE_QUOTE + 2,
    )
    registry = load_registry()
    ents = _entitlements()
    policy = _purpose_policy()

    still_open = verify_spxw_plan_evidence(
        evidence,
        reader=reader,
        registry=registry,
        entitlements=ents,
        purpose_policy=policy,
        sentinel="GREEN",
        evidence_cutoff_utc=NEAR_CLOSE_QUOTE + 2,
        clock=_SteppingClock(NEAR_CLOSE_PRE, NEAR_CLOSE_PRE),
    )
    assert still_open.status == "ok"
    assert still_open.plan is not None
    assert still_open.plan.expires_at_utc == RTH_CLOSE

    offline = verify_spxw_plan_evidence(
        evidence,
        reader=reader,
        registry=registry,
        entitlements=ents,
        purpose_policy=policy,
        sentinel="GREEN",
        evidence_cutoff_utc=NEAR_CLOSE_QUOTE + 2,
        clock=_SteppingClock(NEAR_CLOSE_PRE, NEAR_CLOSE_AFTER),
    )
    assert offline.status == "refused"
    assert offline.reason == "session-closed"
    assert offline.plan is None

    publish_clock = _SteppingClock(NEAR_CLOSE_PRE)
    store = _make_store(clock=publish_clock, entitlements=ents, purpose_policy=policy)
    store.set_plan_evidence(evidence, as_of_utc=NEAR_CLOSE_QUOTE + 2, reader=reader)

    # Swap store clock to step across RTH expiry during GET /v1/spxw/plan.
    store._clock = _SteppingClock(NEAR_CLOSE_PRE, NEAR_CLOSE_AFTER)  # type: ignore[assignment]
    http_res = _get_plan(create_app({}, store=store))
    assert http_res.status == "refused"
    assert http_res.reason == "session-closed"
    assert http_res.plan is None


def test_plan_corrected_during_computation_is_withheld_offline_and_http(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ceres_bridge import store as bridge_store

    evidence, reader, root = _committed_evidence(tmp_path, name="mid_compute_corr")
    registry = load_registry()
    ents = _entitlements()
    policy = _purpose_policy()

    def build_and_correct_offline(*args, **kwargs):
        result = build_spxw_intraday_plan(*args, **kwargs)
        _write_call_correction(root, evidence, available_time_utc=NOW)
        return result

    offline = verify_spxw_plan_evidence(
        evidence,
        reader=reader,
        registry=registry,
        entitlements=ents,
        purpose_policy=policy,
        sentinel="GREEN",
        evidence_cutoff_utc=NOW,
        clock=_SteppingClock(NOW, NOW),
        _plan_builder=build_and_correct_offline,
    )
    assert offline.status == "refused"
    assert offline.reason == "evidence-superseded"
    assert offline.plan is None

    ev2, reader2, root2 = _committed_evidence(tmp_path, name="mid_compute_corr_http")
    store = _make_store(
        clock=_SteppingClock(NOW), entitlements=ents, purpose_policy=policy
    )
    store.set_plan_evidence(ev2, as_of_utc=NOW, reader=reader2)
    orig_builder = bridge_store.build_spxw_intraday_plan

    def build_and_correct_http(*args, **kwargs):
        result = orig_builder(*args, **kwargs)
        _write_call_correction(root2, ev2, available_time_utc=NOW)
        return result

    monkeypatch.setattr(
        bridge_store, "build_spxw_intraday_plan", build_and_correct_http
    )
    http_res = _get_plan(create_app({}, store=store))
    assert http_res.status == "refused"
    assert http_res.reason == "evidence-superseded"
    assert http_res.plan is None


def test_freshness_and_rights_rechecked_before_release_offline_and_http(
    tmp_path: Path,
) -> None:
    evidence, reader, _ = _committed_evidence(tmp_path, name="pre_release_recheck")
    registry = load_registry()
    expiring_ents = _entitlements(expires_at_utc=NOW + 1)
    expiring_policy = _purpose_policy(expires_at_utc=NOW + 1)

    stale_offline = verify_spxw_plan_evidence(
        evidence,
        reader=reader,
        registry=registry,
        entitlements=_entitlements(),
        purpose_policy=_purpose_policy(),
        sentinel="GREEN",
        evidence_cutoff_utc=NOW,
        clock=_SteppingClock(NOW, NOW + 16 * _SECOND),
    )
    assert stale_offline.status == "refused"
    assert stale_offline.reason == "stale-feed"
    assert stale_offline.plan is None

    stale_store = _make_store(clock=_SteppingClock(NOW))
    stale_store.set_plan_evidence(evidence, as_of_utc=NOW, reader=reader)
    stale_store._clock = _SteppingClock(NOW, NOW + 16 * _SECOND)  # type: ignore[assignment]
    stale_http = _get_plan(create_app({}, store=stale_store))
    assert stale_http.status == "refused"
    assert stale_http.reason == "stale-feed"
    assert stale_http.plan is None

    rights_offline = verify_spxw_plan_evidence(
        evidence,
        reader=reader,
        registry=registry,
        entitlements=expiring_ents,
        purpose_policy=expiring_policy,
        sentinel="GREEN",
        evidence_cutoff_utc=NOW,
        clock=_SteppingClock(NOW, NOW + 1),
    )
    assert rights_offline.status == "refused"
    assert rights_offline.reason == "purpose-unauthorized"
    assert rights_offline.plan is None

    rights_store = _make_store(
        clock=_SteppingClock(NOW),
        entitlements=expiring_ents,
        purpose_policy=expiring_policy,
    )
    rights_store.set_plan_evidence(evidence, as_of_utc=NOW, reader=reader)
    rights_store._clock = _SteppingClock(NOW, NOW + 1)  # type: ignore[assignment]
    rights_http = _get_plan(create_app({}, store=rights_store))
    assert rights_http.status == "refused"
    assert rights_http.reason == "purpose-unauthorized"
    assert rights_http.plan is None


def test_http_final_store_check_withholds_when_active_plan_or_sentinel_changes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ceres_bridge import store as bridge_store

    evidence, reader, _ = _committed_evidence(tmp_path, name="swap_plan")
    store = _make_store(clock=_SteppingClock(NOW))
    store.set_plan_evidence(evidence, as_of_utc=NOW, reader=reader)
    orig_builder = bridge_store.build_spxw_intraday_plan
    swapped = {"done": False}

    def build_then_replace(*args, **kwargs):
        result = orig_builder(*args, **kwargs)
        if not swapped["done"]:
            swapped["done"] = True
            store.set_plan_evidence(evidence, as_of_utc=NOW, reader=reader)
        return result

    monkeypatch.setattr(bridge_store, "build_spxw_intraday_plan", build_then_replace)
    replaced = _get_plan(create_app({}, store=store))
    assert replaced.status == "refused"
    assert replaced.reason == "evidence-superseded"
    assert replaced.plan is None

    def build_then_red(*args, **kwargs):
        result = orig_builder(*args, **kwargs)
        store.set_sentinel("RED")
        return result

    monkeypatch.setattr(bridge_store, "build_spxw_intraday_plan", build_then_red)
    red_res = _get_plan(create_app({}, store=store))
    assert red_res.status == "refused"
    assert red_res.reason == "sentinel-not-green"
    assert red_res.sentinel == "RED"
    assert red_res.plan is None


def test_plan_expiring_during_final_storage_check_is_withheld_offline_and_http(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    evidence, reader, _ = _committed_evidence(
        tmp_path,
        name="expire_during_final_storage",
        quote_time_utc=NEAR_CLOSE_QUOTE,
        available_time_utc=NEAR_CLOSE_QUOTE + 2,
        bar_count=77,
        write_time_utc=NEAR_CLOSE_QUOTE + 2,
    )
    registry = load_registry()
    ents = _entitlements()
    policy = _purpose_policy()

    orig_verify = DuckDBHistoryReader.verify_committed_records
    offline_state = {"calls": 0, "now": NEAR_CLOSE_PRE}

    def verify_then_expire_offline(self, *args, **kwargs):
        result = orig_verify(self, *args, **kwargs)
        offline_state["calls"] += 1
        if offline_state["calls"] == 2:
            offline_state["now"] = NEAR_CLOSE_AFTER
        return result

    monkeypatch.setattr(
        DuckDBHistoryReader, "verify_committed_records", verify_then_expire_offline
    )
    offline = verify_spxw_plan_evidence(
        evidence,
        reader=reader,
        registry=registry,
        entitlements=ents,
        purpose_policy=policy,
        sentinel="GREEN",
        evidence_cutoff_utc=NEAR_CLOSE_QUOTE + 2,
        clock=lambda: offline_state["now"],
    )
    assert offline_state["calls"] == 2
    assert offline.status == "refused"
    assert offline.reason == "session-closed"
    assert offline.plan is None

    monkeypatch.setattr(DuckDBHistoryReader, "verify_committed_records", orig_verify)
    store = _make_store(
        clock=_SteppingClock(NEAR_CLOSE_PRE), entitlements=ents, purpose_policy=policy
    )
    store.set_plan_evidence(evidence, as_of_utc=NEAR_CLOSE_QUOTE + 2, reader=reader)

    http_state = {"calls": 0, "now": NEAR_CLOSE_PRE}

    def verify_then_expire_http(self, *args, **kwargs):
        result = orig_verify(self, *args, **kwargs)
        http_state["calls"] += 1
        if http_state["calls"] == 2:
            http_state["now"] = NEAR_CLOSE_AFTER
        return result

    monkeypatch.setattr(
        DuckDBHistoryReader, "verify_committed_records", verify_then_expire_http
    )
    store._clock = lambda: http_state["now"]  # type: ignore[assignment]
    http_res = _get_plan(create_app({}, store=store))
    assert http_state["calls"] == 2
    assert http_res.status == "refused"
    assert http_res.reason == "session-closed"
    assert http_res.plan is None


def test_http_rechecks_time_sensitive_gates_after_acquiring_final_store_lock(
    tmp_path: Path,
) -> None:
    near_ev, near_reader, _ = _committed_evidence(
        tmp_path,
        name="lock_recheck_expiry",
        quote_time_utc=NEAR_CLOSE_QUOTE,
        available_time_utc=NEAR_CLOSE_QUOTE + 2,
        bar_count=77,
        write_time_utc=NEAR_CLOSE_QUOTE + 2,
    )
    expiry_store = _make_store(clock=_SteppingClock(NEAR_CLOSE_PRE))
    expiry_store.set_plan_evidence(
        near_ev, as_of_utc=NEAR_CLOSE_QUOTE + 2, reader=near_reader
    )
    expiry_clock = _SteppingClock(
        NEAR_CLOSE_PRE, NEAR_CLOSE_PRE, NEAR_CLOSE_PRE, NEAR_CLOSE_AFTER
    )
    expiry_store._clock = expiry_clock  # type: ignore[assignment]
    expiry_res = _get_plan(create_app({}, store=expiry_store))
    assert expiry_clock.calls == 4
    assert expiry_res.status == "refused"
    assert expiry_res.reason == "session-closed"
    assert expiry_res.plan is None

    evidence, reader, _ = _committed_evidence(tmp_path, name="lock_recheck_live")
    stale_store = _make_store(clock=_SteppingClock(NOW))
    stale_store.set_plan_evidence(evidence, as_of_utc=NOW, reader=reader)
    stale_clock = _SteppingClock(NOW, NOW, NOW, NOW + 16 * _SECOND)
    stale_store._clock = stale_clock  # type: ignore[assignment]
    stale_res = _get_plan(create_app({}, store=stale_store))
    assert stale_clock.calls == 4
    assert stale_res.status == "refused"
    assert stale_res.reason == "stale-feed"
    assert stale_res.plan is None

    expiring_ents = _entitlements(expires_at_utc=NOW + 1)
    expiring_policy = _purpose_policy(expires_at_utc=NOW + 1)
    rights_store = _make_store(
        clock=_SteppingClock(NOW),
        entitlements=expiring_ents,
        purpose_policy=expiring_policy,
    )
    rights_store.set_plan_evidence(evidence, as_of_utc=NOW, reader=reader)
    rights_clock = _SteppingClock(NOW, NOW, NOW, NOW + 1)
    rights_store._clock = rights_clock  # type: ignore[assignment]
    rights_res = _get_plan(create_app({}, store=rights_store))
    assert rights_clock.calls == 4
    assert rights_res.status == "refused"
    assert rights_res.reason == "purpose-unauthorized"
    assert rights_res.plan is None
