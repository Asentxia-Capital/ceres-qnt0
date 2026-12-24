"""Read-only Moomoo SPX K_5M history + snapshot adapter into committed Silver storage.

Strictly quote-only (OpenQuoteContext).
Never writes MOOMOO_APP_KEY to disk or logs secrets, tokens, or raw provider errors.
"""

from __future__ import annotations

import datetime as dt
import os
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from types import MappingProxyType
from typing import Literal, Protocol
from zoneinfo import ZoneInfo

from ceres_bridge.governance import SourceInput, require_display_inputs
from ceres_bridge.models import PriceOrigin, SpxStateFrame
from ceres_bridge.store import BridgeStore
from ceres_contracts import (
    DuckDBHistoryReader,
    EntitlementRegistry,
    ParquetSegmentStorage,
    ProviderTimestampContract,
    StorageLayout,
)
from ceres_contracts.contracts import Bar, MarketEvent, PriceValue
from ceres_contracts.provider_governance import PurposePolicyExtension
from ceres_contracts.storage_contracts import StorageRecord, value_body_digest
from ceres_features.bindings import FeatureBindings
from ceres_features.config import FeatureEngineConfig, StreamCapability
from ceres_features.models import IndexLevelObservation
from ceres_features.price_structure import (
    PriceInputs,
    PriceStructureConfig,
    segment_bars,
)
from ceres_features.watermark import admit, require_committed_provenance
from ceres_registry.timeutil import server_now_ns
from ceres_replay import ReplayEngine
from ceres_replay.engine import SentinelRequestFactory
from ceres_replay.models import canonical_payload_bytes

from .app_key import APP_KEY_VARIABLE, load_app_key
from .feed import _number, vendor_update_ns
from .models import FeedError
from .pacing import PROCESS_LIMITER, SnapshotLimiter, _exclusive_file

_NY_ZONE = ZoneInfo("America/New_York")
_FIVE_MINUTES_NS = 300_000_000_000
_TOKEN_RE = re.compile(r"\b[0-9A-Za-z]{32}\b")
_EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.UTC)

BarStampMode = Literal["bar-end", "bar-start"]
DeliveryModeLabel = Literal["real-time", "delayed", "unknown"]


class HistoryGateway(Protocol):
    """Minimal read-only quote/kline interface (OpenQuoteContext-compatible)."""

    def history_kline(
        self,
        code: str,
        *,
        start: str,
        end: str,
        max_count: int,
        page_req_key: object | None = None,
    ) -> tuple[Sequence[Mapping[str, object]], object | None]: ...

    def snapshot(self, codes: tuple[str, ...]) -> Sequence[Mapping[str, object]]: ...

    def close(self) -> None: ...


def redact_reason(value: object, *, secret: str | None = None) -> str:
    """Return a single-line redacted reason string with no keys or config dumps."""
    text = str(value).splitlines()[0][:160] if value is not None else "unknown-error"
    if secret:
        text = text.replace(secret, "[REDACTED]")
    text = _TOKEN_RE.sub("[REDACTED]", text)
    return text.strip() or "unknown-error"


def _resolve_runtime_app_key(app_key_file: Path | None) -> str | None:
    """Load App Key from env (preferred) or file without writing anything to disk."""
    env_key = os.environ.get(APP_KEY_VARIABLE)
    if env_key is not None and env_key.strip():
        return env_key.strip()
    if app_key_file is not None:
        return load_app_key(app_key_file)
    return None


@dataclass(frozen=True)
class PermissionCheckResult:
    """Fail-closed quote-permission hook before any live activation."""

    symbol: str
    delivery_mode: DeliveryModeLabel
    allowed: bool
    reason: str
    qot_logined: bool = False
    market_us: str | None = None


def check_quote_permissions(
    gateway: HistoryGateway,
    *,
    symbol: str = "US..SPX",
    expected_delivery: DeliveryModeLabel = "real-time",
) -> PermissionCheckResult:
    """Do not infer instrument rights or delivery mode from a connection state."""
    return PermissionCheckResult(
        symbol=symbol,
        delivery_mode="unknown",
        allowed=False,
        reason="permission-unverified",
    )


def effective_kline_end_date(end_date: dt.date) -> dt.date:
    """Advance ``request_history_kline`` end date by one day.

    Moomoo's desktop/MCP history endpoint returned empty when ``start == end == Dec 21``
    and returned Dec 21's 78 bars only when ``end == Dec 22``. Callers must filter
    decoded bars back to ``start_date <= bar_local_date <= end_date``.
    """
    return end_date + dt.timedelta(days=1)


def _utc_ns_to_ny_date(ns: int) -> dt.date:
    seconds, rem_ns = divmod(ns, 1_000_000_000)
    instant = _EPOCH + dt.timedelta(seconds=seconds, microseconds=rem_ns // 1000)
    return instant.astimezone(_NY_ZONE).date()


@dataclass(frozen=True)
class ParsedKlineBar:
    """One validated Moomoo 5m kline row with explicit forming-bar classification."""

    code: str
    time_key: str
    start_time_utc: int
    end_time_utc: int
    event_time_utc: int
    received_time_utc: int
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal
    is_forming: bool
    origin: Literal["moomoo", "synthetic-live"] = "moomoo"
    source_fields: Mapping[str, object] | None = field(
        default=None, repr=False, compare=False
    )


@dataclass(frozen=True)
class HistoryFetchResult:
    """Paginated Moomoo K_5M result with completed and forming bars separated."""

    completed_bars: tuple[ParsedKlineBar, ...]
    forming_bars: tuple[ParsedKlineBar, ...]
    pages_fetched: int
    raw_row_count: int
    deduplicated_count: int
    query_start: str
    query_end: str


def decode_spx_kline_bar(
    row: Mapping[str, object],
    *,
    now_utc_ns: int,
    received_time_utc: int,
    bar_duration_ns: int = _FIVE_MINUTES_NS,
    stamp: BarStampMode = "bar-end",
    expected_code: str = "US..SPX",
) -> ParsedKlineBar:
    """Decode one Moomoo K_5M row with DST-safe America/New_York mapping."""
    if not isinstance(row, Mapping):
        raise FeedError("invalid-kline-row")
    code = row.get("code")
    if expected_code != "US..SPX" or code != "US..SPX":
        raise FeedError("unexpected-kline-symbol")
    if stamp not in ("bar-start", "bar-end") or bar_duration_ns != _FIVE_MINUTES_NS:
        raise FeedError("invalid-kline-interval")
    time_key = row.get("time_key")
    if (
        not isinstance(time_key, str)
        or re.fullmatch(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}", time_key) is None
    ):
        raise FeedError("invalid-kline-time")
    if any(
        type(value) is not int or value <= 0
        for value in (now_utc_ns, received_time_utc)
    ):
        raise FeedError("invalid-receipt-clock")
    stamped_ns = vendor_update_ns(time_key)
    if stamp == "bar-end":
        end_ns = stamped_ns
        start_ns = end_ns - bar_duration_ns
    else:
        start_ns = stamped_ns
        end_ns = start_ns + bar_duration_ns
    if start_ns < 0 or end_ns <= start_ns:
        raise FeedError("invalid-kline-time")

    open_p = _number(row.get("open"))
    high_p = _number(row.get("high"))
    low_p = _number(row.get("low"))
    close_p = _number(row.get("close"))
    volume = _number(row.get("volume"))
    if any(p <= 0 for p in (open_p, high_p, low_p, close_p)):
        raise FeedError("invalid-kline-price")
    if low_p > min(open_p, close_p) or high_p < max(open_p, close_p):
        raise FeedError("invalid-kline-ohlc")

    return ParsedKlineBar(
        code=expected_code,
        time_key=time_key.strip(),
        start_time_utc=start_ns,
        end_time_utc=end_ns,
        event_time_utc=end_ns,
        received_time_utc=received_time_utc,
        open=open_p,
        high=high_p,
        low=low_p,
        close=close_p,
        volume=volume,
        is_forming=end_ns > now_utc_ns,
        source_fields=MappingProxyType(dict(row)),
    )


def _bars_match_values(left: ParsedKlineBar, right: ParsedKlineBar) -> bool:
    return (
        left.start_time_utc == right.start_time_utc
        and left.end_time_utc == right.end_time_utc
        and left.open == right.open
        and left.high == right.high
        and left.low == right.low
        and left.close == right.close
        and left.volume == right.volume
    )


def fetch_completed_spx_5m_bars(
    gateway: HistoryGateway,
    *,
    start_date: dt.date,
    end_date: dt.date,
    now_utc_ns: int | None = None,
    code: str = "US..SPX",
    max_pages: int = 10,
    page_size: int = 100,
    stamp: BarStampMode = "bar-end",
    limiter: SnapshotLimiter | None = PROCESS_LIMITER,
    receipt_clock: Callable[[], int] | None = None,
) -> HistoryFetchResult:
    """Fetch paginated K_5M bars, applying end-date bump and excluding forming bars."""
    if start_date > end_date:
        raise FeedError("invalid-date-range")
    if code != "US..SPX":
        raise FeedError("unexpected-kline-symbol")
    if max_pages < 1 or page_size < 1 or page_size > 1000:
        raise FeedError("invalid-pagination-bounds")

    now_ns = server_now_ns() if now_utc_ns is None else now_utc_ns
    query_start = start_date.isoformat()
    query_end = effective_kline_end_date(end_date).isoformat()

    page_key: object | None = None
    pages = 0
    raw_count = 0
    seen_by_end: dict[int, ParsedKlineBar] = {}
    dedup_count = 0

    for _ in range(max_pages):
        if limiter is not None:
            limiter.reserve()
        rows, next_key = gateway.history_kline(
            code,
            start=query_start,
            end=query_end,
            max_count=page_size,
            page_req_key=page_key,
        )
        if len(rows) > page_size:
            raise FeedError("history-page-row-bound-exceeded")
        received_ns = (
            receipt_clock()
            if receipt_clock is not None
            else max(now_ns, server_now_ns())
            if now_utc_ns is None
            else now_ns
        )
        pages += 1
        raw_count += len(rows)
        for row in rows:
            parsed = decode_spx_kline_bar(
                row,
                now_utc_ns=received_ns if receipt_clock is not None else now_ns,
                received_time_utc=received_ns,
                stamp=stamp,
                expected_code=code,
            )
            local_date = _utc_ns_to_ny_date(parsed.end_time_utc)
            if not (start_date <= local_date <= end_date):
                continue
            existing = seen_by_end.get(parsed.end_time_utc)
            if existing is not None:
                if not _bars_match_values(existing, parsed):
                    raise FeedError("history-conflicting-duplicate")
                dedup_count += 1
                continue
            seen_by_end[parsed.end_time_utc] = parsed
        page_key = next_key
        if page_key is None:
            break
    else:
        if page_key is not None:
            raise FeedError("history-pagination-truncated")

    sorted_rows = sorted(seen_by_end.values(), key=lambda item: item.end_time_utc)
    completed = tuple(item for item in sorted_rows if not item.is_forming)
    forming = tuple(item for item in sorted_rows if item.is_forming)
    return HistoryFetchResult(
        completed_bars=completed,
        forming_bars=forming,
        pages_fetched=pages,
        raw_row_count=raw_count,
        deduplicated_count=dedup_count,
        query_start=query_start,
        query_end=query_end,
    )


def _price(value: Decimal) -> PriceValue:
    return PriceValue(
        schema_version="1.0.0",
        value=value,
        tick_size=Decimal("0.01"),
        multiplier=Decimal("1"),
        currency="USD",
    )


def _envelope(
    *,
    record_id: str,
    correlation_id: str,
    event_type: Literal["bar", "quote"],
    source: str,
    event_time: int,
    received_time: int,
    available_time: int,
    sequence: int,
    policy: str,
) -> str:
    return MarketEvent(
        schema_version="1.0.0",
        event_id=record_id,
        correlation_id=correlation_id,
        event_type=event_type,
        source=source,
        source_symbol="US..SPX",
        canonical_symbol="SPX",
        event_time_utc=event_time,
        provider_time_utc=event_time,
        received_time_utc=received_time,
        available_time_utc=available_time,
        sequence_number=sequence,
        quality_state="unknown",
        entitlement_policy=policy,
    ).model_dump_json()


@dataclass(frozen=True)
class SpxSilverWriteResult:
    """Exact committed Silver records written from completed SPX bars."""

    bar_records: tuple[StorageRecord, ...]
    spot_record: StorageRecord | None
    available_cutoff_utc: int


def write_spx_silver_batch(
    storage_root: Path,
    *,
    bars: Sequence[ParsedKlineBar],
    entitlements: EntitlementRegistry,
    entitlement_policy: str,
    correlation_id: str,
    source: str = "moomoo",
    spot_price: Decimal | None = None,
    spot_event_time_utc: int | None = None,
    received_time_utc: int | None = None,
    start_bar_seq: int = 1,
    spot_seq: int | None = None,
) -> SpxSilverWriteResult:
    """Fixture-only writer; real Moomoo canonical admission remains disabled.

    Synthetic origins and spot scalars are trusted in-process fixture inputs,
    not a security boundary for untrusted callers. This adapter is not exposed
    as an upload API. A provider source cannot be changed by the writer argument.

    Fails closed via ``ParquetSegmentStorage._validate_record`` if entitlements
    do not allow storage/retention/normalized Silver classification.

    New nonoverlapping batches require explicitly advancing sequences. Existing
    record identities refuse, including exact retries and corrections: provider
    revision semantics have not been approved. No prior record is replaced.
    """
    if source == "moomoo":
        raise FeedError("canonical-moomoo-admission-pending")
    if source != "synthetic-live" or any(bar.origin != source for bar in bars):
        raise FeedError("history-source-origin-mismatch")
    if any(bar.code != "US..SPX" for bar in bars):
        raise FeedError("unexpected-kline-symbol")
    write_time = server_now_ns()
    if any(bar.is_forming or bar.end_time_utc > write_time for bar in bars):
        raise FeedError("forming-bar-cannot-be-committed")
    if not bars and spot_price is None:
        raise FeedError("empty-silver-batch")
    if any(
        left.end_time_utc > right.start_time_utc
        for left, right in zip(bars, bars[1:], strict=False)
    ):
        raise FeedError("history-overlapping-intervals")

    bar_records: list[StorageRecord] = []
    for idx, bar in enumerate(bars):
        seq = start_bar_seq + idx
        rec_id = f"bar:spx-{source}-{bar.end_time_utc}"
        avail = max(bar.end_time_utc, bar.received_time_utc)
        body = Bar(
            schema_version="1.0.0",
            bar_id=rec_id,
            instrument_id="instrument:spx",
            start_time_utc=bar.start_time_utc,
            end_time_utc=bar.end_time_utc,
            event_time_utc=bar.event_time_utc,
            received_time_utc=bar.received_time_utc,
            available_time_utc=avail,
            open=_price(bar.open),
            high=_price(bar.high),
            low=_price(bar.low),
            close=_price(bar.close),
            volume=bar.volume,
            source=source,
            sequence_number=seq,
        )
        raw = canonical_payload_bytes(body.model_dump(mode="json"))
        bar_records.append(
            StorageRecord(
                schema_version="1.0.0",
                record_id=rec_id,
                source=source,
                source_symbol="US..SPX",
                canonical_symbol="SPX",
                record_type="bar",
                storage_layer="silver",
                data_classification="normalized",
                entitlement_policy=entitlement_policy,
                event_time_utc=bar.event_time_utc,
                provider_time_utc=bar.event_time_utc,
                received_time_utc=bar.received_time_utc,
                available_time_utc=avail,
                sequence_number=seq,
                revision=0,
                correlation_id=correlation_id,
                payload_json=_envelope(
                    record_id=rec_id,
                    correlation_id=correlation_id,
                    event_type="bar",
                    source=source,
                    event_time=bar.event_time_utc,
                    received_time=bar.received_time_utc,
                    available_time=avail,
                    sequence=seq,
                    policy=entitlement_policy,
                ),
                value_body_json=raw.decode("utf-8"),
                value_body_sha256=value_body_digest(raw.decode("utf-8")),
            )
        )

    spot_rec: StorageRecord | None = None
    if spot_price is not None:
        if spot_price <= 0 or spot_event_time_utc is None or received_time_utc is None:
            raise FeedError("invalid-spot-record")
        seq = spot_seq if spot_seq is not None else start_bar_seq + len(bar_records)
        avail = max(spot_event_time_utc, received_time_utc)
        rec_id = f"event:spx-spot-{spot_event_time_utc}"
        spot_body = IndexLevelObservation(
            record_id=rec_id,
            revision=0,
            canonical_symbol="SPX",
            level=spot_price,
        )
        raw = canonical_payload_bytes(spot_body.model_dump(mode="json"))
        spot_rec = StorageRecord(
            schema_version="1.0.0",
            record_id=rec_id,
            source=source,
            source_symbol="US..SPX",
            canonical_symbol="SPX",
            record_type="index-level",
            storage_layer="silver",
            data_classification="normalized",
            entitlement_policy=entitlement_policy,
            event_time_utc=spot_event_time_utc,
            provider_time_utc=spot_event_time_utc,
            received_time_utc=received_time_utc,
            available_time_utc=avail,
            sequence_number=seq,
            revision=0,
            correlation_id=correlation_id,
            payload_json=_envelope(
                record_id=rec_id,
                correlation_id=correlation_id,
                event_type="quote",
                source=source,
                event_time=spot_event_time_utc,
                received_time=received_time_utc,
                available_time=avail,
                sequence=seq,
                policy=entitlement_policy,
            ),
            value_body_json=raw.decode("utf-8"),
            value_body_sha256=value_body_digest(raw.decode("utf-8")),
        )

    cutoff_candidates = [rec.available_time_utc for rec in bar_records]
    if spot_rec is not None:
        cutoff_candidates.append(spot_rec.available_time_utc)
    cutoff = max(cutoff_candidates)

    with ParquetSegmentStorage(storage_root) as storage:
        # Cooperating imports share the same existing cross-platform OS lock.
        # Other writers must use a separately owned root; this is not a global
        # transaction across the bar and optional index-level segments.
        try:
            with _exclusive_file(storage.layout.state / "spx-history-write.lock"):
                manifest = storage.manifest.segment_manifest()
                batches = [tuple(bar_records)] if bar_records else []
                if spot_rec is not None:
                    batches.append((spot_rec,))
                # Check both streams against present rights and retention before
                # committing either one. Individual writes recheck the clock.
                entitlement = storage._resolve_entitlement(
                    entitlements, source=source, policy=entitlement_policy
                )
                for batch in batches:
                    for rec in batch:
                        storage._validate_record(rec, entitlement, server_now_ns())
                for batch in batches:
                    if any(
                        storage.manifest.record_revisions("silver", rec.record_id)
                        for rec in batch
                    ):
                        raise FeedError("history-record-already-committed")
                    prior = tuple(
                        entry
                        for entry in manifest
                        if entry.storage_layer == "silver"
                        and entry.source == source
                        and entry.record_type == batch[0].record_type
                    )
                    if prior and min(rec.sequence_number for rec in batch) <= max(
                        entry.sequence_end for entry in prior
                    ):
                        raise FeedError("history-sequence-not-advancing")
                    if prior:
                        latest_end = max(entry.event_time_end_utc for entry in prior)
                        if batch[0].record_type == "bar":
                            if min(bar.start_time_utc for bar in bars) < latest_end:
                                raise FeedError("history-overlapping-intervals")
                        elif min(rec.event_time_utc for rec in batch) <= latest_end:
                            raise FeedError("history-overlapping-intervals")
                if bar_records:
                    storage.write_segment(
                        tuple(bar_records), entitlements, server_now_ns()
                    )
                if spot_rec is not None:
                    storage.write_segment((spot_rec,), entitlements, server_now_ns())
        except FeedError as error:
            if str(error) == "snapshot-budget-busy":
                raise FeedError("history-write-busy") from None
            raise

    return SpxSilverWriteResult(
        bar_records=tuple(bar_records),
        spot_record=spot_rec,
        available_cutoff_utc=cutoff,
    )


def publish_spx_silver_to_bridge(
    *,
    storage_root: Path,
    store: BridgeStore,
    replay_engine: ReplayEngine,
    source: str,
    entitlement_policy: str,
    as_of_utc: int,
    correlation_id: str,
    bar_records: tuple[StorageRecord, ...],
    entitlements: EntitlementRegistry,
    purpose_policy: PurposePolicyExtension,
    timestamp_contract: ProviderTimestampContract,
    sentinel_request_factory: SentinelRequestFactory,
    feature_config: FeatureEngineConfig,
    replay_id: str,
    event_time_gap_limit_ns: int,
    bindings: FeatureBindings | None = None,
    price_capability: StreamCapability | None = None,
    price_config: PriceStructureConfig | None = None,
    spx_price: Decimal | None = None,
    source_time_utc: int | None = None,
    price_origin: PriceOrigin = "completed-bar",
    sentinel: Literal["GREEN", "AMBER", "RED", "UNKNOWN"] = "GREEN",
) -> SpxStateFrame:
    """Replay committed Silver SPX bars and publish to BridgeStore + /v2/spx/bars."""
    if source != "synthetic-live":
        raise FeedError("canonical-moomoo-admission-pending")
    if not bar_records:
        raise FeedError("empty-silver-batch")
    if sentinel != "GREEN":
        raise FeedError("sentinel-not-green")
    if as_of_utc > store.now_ns():
        raise FeedError("future-evidence-cutoff")
    if bindings is not None and (price_capability is None or price_config is None):
        raise FeedError("price-configuration-required")
    sources = (SourceInput(source, "SPX", entitlement_policy, "live"),)
    require_display_inputs(
        sources, entitlements, purpose_policy, store.now_ns(), compute=True
    )
    store.require_plan_authorization(sources)
    layout = StorageLayout(storage_root)
    reader = DuckDBHistoryReader(layout)
    if True:
        start = min(r.available_time_utc for r in bar_records)
        policies = reader.manifest_policies(
            "silver",
            source,
            available_from_utc=start,
            available_to_utc=as_of_utc,
            record_type="bar",
        )
        if policies != (entitlement_policy,):
            raise PermissionError("use refused: entitlement-mismatch")
        before = reader.manifest_fingerprint(
            "silver",
            source,
            available_from_utc=start,
            available_to_utc=as_of_utc,
            record_type="bar",
        )
        replay = replay_engine.run_storage(
            reader,
            layer="silver",
            source=source,
            available_from_utc=start,
            available_to_utc=as_of_utc,
            record_type="bar",
            entitlement=entitlements,
            as_of_utc=as_of_utc,
            timestamp_contract=timestamp_contract,
            sentinel_request_factory=sentinel_request_factory,
            replay_id=replay_id,
            event_time_gap_limit_ns=event_time_gap_limit_ns,
        )
        after = reader.manifest_fingerprint(
            "silver",
            source,
            available_from_utc=start,
            available_to_utc=as_of_utc,
            record_type="bar",
        )
        if before != after or replay.state.segment_manifest_sha256 != before:
            raise FeedError("evidence-superseded")
        admitted_result = admit(
            (replay,), bodies=None, as_of_utc=as_of_utc, config=feature_config
        )
        active = tuple(
            obs
            for log in admitted_result.logs
            for obs in log.observations
            if (obs.stream.source, obs.stream.record_type, obs.record_id, obs.revision)
            not in set(log.superseded)
        )
        committed_obs = tuple(require_committed_provenance(active))
        if any(
            not item.analysis_permitted
            or item.sentinel_status != "GREEN"
            or item.ingest_gap
            for item in committed_obs
        ):
            raise FeedError("evidence-not-admissible")
        bars = tuple(obs.body for obs in committed_obs if isinstance(obs.body, Bar))
        if not bars or len(bars) != len(committed_obs):
            raise FeedError("committed-bars-unavailable")
        sorted_bars = tuple(sorted(bars, key=lambda b: b.end_time_utc))
        latest_bar = sorted_bars[-1]
        if spx_price is not None and spx_price != latest_bar.close.value:
            raise FeedError("spot-evidence-required")
        if source_time_utc is not None and source_time_utc != latest_bar.end_time_utc:
            raise FeedError("spot-evidence-required")
        if price_origin != "completed-bar":
            raise FeedError("spot-evidence-required")
        effective_source_time = (
            source_time_utc if source_time_utc is not None else latest_bar.end_time_utc
        )
        effective_price = spx_price if spx_price is not None else latest_bar.close.value

        segmented = None
        if bindings is not None:
            assert price_capability is not None and price_config is not None
            segmented = segment_bars(
                PriceInputs(
                    as_of_utc=as_of_utc,
                    observations=committed_obs,
                    capability=price_capability,
                    config=price_config,
                ),
                bindings,
            )

        return store.publish_completed_update(
            sources=sources,
            committed_bars=committed_obs,
            bar_records=bar_records,
            reader=reader,
            evidence_cutoff_utc=as_of_utc,
            bars=sorted_bars,
            segmented=segmented,
            as_of_utc=as_of_utc,
            source_time_utc=effective_source_time,
            correlation_id=correlation_id,
            sentinel=sentinel,
            spx_price=effective_price,
            price_origin=price_origin,
        )
