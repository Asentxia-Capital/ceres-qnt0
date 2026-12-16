"""Transient snapshot inspection; only sanitized status crosses this boundary."""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from numbers import Integral
from pathlib import Path
from threading import Lock
from time import time_ns
from typing import Protocol
from zoneinfo import ZoneInfo

from pydantic import TypeAdapter

from ceres_contracts.contracts import CodeVersion, NanosecondTimestamp
from ceres_contracts.provider_governance import (
    EntitlementRegistry,
    SourceCapabilityMatrix,
    require_registered_source,
)
from ceres_registry import Registry

from .health import canonical_health
from .ladder import build_ladder, session_expiration
from .models import INDEX_CODES, FeedConfig, FeedDiagnostics, FeedError
from .pacing import PROCESS_LIMITER, SnapshotLimiter
from .sdk import _SdkGateway

_NS = 1_000_000_000
_EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.UTC)


class _Gateway(Protocol):
    def snapshot(self, codes: tuple[str, ...]) -> Sequence[Mapping[str, object]]: ...
    def close(self) -> None: ...


def _number(value: object) -> Decimal:
    if isinstance(value, bool) or not isinstance(value, (str, int, float, Decimal)):
        raise FeedError("invalid-numeric-field")
    try:
        number = Decimal(str(value))
    except (InvalidOperation, ValueError):  # ValueError: str() of a huge int
        raise FeedError("invalid-numeric-field") from None
    if not number.is_finite() or number < 0:
        raise FeedError("invalid-numeric-field")
    return number


def vendor_update_ns(value: object) -> int:
    """Decode supported vendor formats without asserting an exchange clock."""
    if isinstance(value, bool):
        raise FeedError("invalid-vendor-time")
    if (
        isinstance(value, str)
        and value.isascii()
        and value.isdigit()
        and len(value) > 13
    ):
        raise FeedError("invalid-vendor-time")
    if isinstance(value, Integral) or (
        isinstance(value, str) and value.isascii() and value.isdigit()
    ):
        result = int(value) * 1_000_000
    elif isinstance(value, str) and 19 <= len(value) <= 32:
        try:
            instant = dt.datetime.fromisoformat(value)
            if instant.tzinfo is None:
                zone = ZoneInfo("America/New_York")
                first = instant.replace(tzinfo=zone, fold=0)
                second = instant.replace(tzinfo=zone, fold=1)
                if first.utcoffset() != second.utcoffset():
                    raise ValueError("uncertain local instant")
                if (
                    first.astimezone(dt.UTC).astimezone(zone).replace(tzinfo=None)
                    != instant
                ):
                    raise ValueError("nonexistent local instant")
                instant = first
            delta = instant.astimezone(dt.UTC) - _EPOCH
            result = (
                delta.days * 86_400 + delta.seconds
            ) * _NS + delta.microseconds * 1000
        except (ValueError, OverflowError):
            raise FeedError("invalid-vendor-time") from None
    else:
        raise FeedError("invalid-vendor-time")
    if not 0 <= result < 2**63:
        raise FeedError("invalid-vendor-time")
    return result


@dataclass(frozen=True)
class _Inspection:
    matched: int = 0
    recent: int = 0
    stale: int = 0
    malformed: int = 0
    no_quote: int = 0
    missing: int = 0


def _inspect(
    rows: Sequence[Mapping[str, object]],
    codes: tuple[str, ...],
    received_time_utc: int,
    max_age_ns: int,
) -> _Inspection:
    seen: set[str] = set()
    recent = stale = malformed = no_quote = 0
    for row in rows:
        if not isinstance(row, Mapping):
            malformed += 1
            continue
        code = row.get("code")
        if not isinstance(code, str) or code not in codes or code in seen:
            malformed += 1
            continue
        seen.add(code)
        try:
            updated = vendor_update_ns(row.get("update_time"))
            if updated > received_time_utc:
                raise FeedError("vendor-time-in-future")
            if received_time_utc - updated > max_age_ns:
                stale += 1
            else:
                recent += 1
            if code in INDEX_CODES:
                if _number(row.get("last_price")) <= 0:
                    no_quote += 1
            else:
                bid, ask = _number(row.get("bid_price")), _number(row.get("ask_price"))
                sizes = (_number(row.get("bid_vol")), _number(row.get("ask_vol")))
                if (
                    row.get("option_valid") is not True
                    or bid <= 0
                    or ask < bid
                    or min(sizes) <= 0
                ):
                    no_quote += 1
        except FeedError:
            malformed += 1
    return _Inspection(
        len(seen), recent, stale, malformed, no_quote, len(codes) - len(seen)
    )


class MoomooFeed:
    """One local, serialized diagnostic client. Importing it makes no connection."""

    def __init__(
        self,
        *,
        config: FeedConfig,
        capabilities: SourceCapabilityMatrix,
        entitlements: EntitlementRegistry,
        registry: Registry,
        code_version: str,
        clock_ns: Callable[[], int] = time_ns,
        _gateway: _Gateway | None = None,
        app_key_file: Path | None = None,
    ) -> None:
        self._config = FeedConfig.model_validate_json(config.model_dump_json())
        self._capabilities = SourceCapabilityMatrix.model_validate_json(
            capabilities.model_dump_json()
        )
        self._entitlements = EntitlementRegistry.model_validate_json(
            entitlements.model_dump_json()
        )
        self._registry = registry
        self._code_version = TypeAdapter(CodeVersion).validate_python(code_version)
        self._clock = clock_ns
        self._gateway = _gateway or _SdkGateway(self._config, app_key_file)
        self._limiter = PROCESS_LIMITER
        self._local_limiter = SnapshotLimiter(
            config.snapshot_requests_per_window,
            config.snapshot_window_ns,
        )
        self._lock = Lock()
        self._closed = False

    def _now(self) -> int:
        return TypeAdapter(NanosecondTimestamp).validate_python(self._clock())

    def _request(
        self, codes: tuple[str, ...]
    ) -> tuple[Sequence[Mapping[str, object]], int]:
        now = self._now()
        try:
            row = require_registered_source("moomoo", self._capabilities)
        except ValueError:
            raise FeedError("source-not-enabled") from None
        if not row.evaluated_at_utc <= now < row.expires_at_utc:
            raise FeedError("source-not-effective")
        if row.entitlement_policy != "entitlement:moomoo-primary-live":
            raise FeedError("source-policy-mismatch")
        if (
            not row.intraday
            or not row.snapshot_ladder
            or row.option_ladder_call != "snapshot"
        ):
            raise FeedError("source-capability-refused")
        if (
            not codes
            or len(codes) != len(set(codes))
            or len(codes) > self._config.max_codes_per_request
        ):
            raise FeedError("invalid-request-size")
        for code in codes:
            instrument = (
                "spxw"
                if code.startswith("US.SPXW")
                else ("spx" if code == "US..SPX" else "vix")
            )
            if not any(
                feed.instrument == instrument
                and feed.freshness == "live"
                and feed.delay_seconds == 0
                for feed in row.feeds
            ):
                raise FeedError("source-capability-refused")
        self._local_limiter.reserve()
        self._limiter.reserve()
        try:
            rows = self._gateway.snapshot(codes)
        except FeedError:
            raise
        except Exception:
            raise FeedError("gateway-request-failed") from None
        received = self._now()
        if (
            isinstance(rows, (str, bytes))
            or not isinstance(rows, Sequence)
            or len(rows) > len(codes)
        ):
            raise FeedError("invalid-snapshot-shape")
        return rows, received

    def probe(
        self, *, correlation_id: str, center: Decimal | None = None
    ) -> FeedDiagnostics:
        with self._lock:
            if self._closed:
                raise FeedError("feed-closed")
            codes: tuple[str, ...] = ()
            received = None
            inspection = _Inspection()
            connection = "unknown"
            reasons = {"canonical-times-unknown", "vendor-clock-origin-unknown"}
            calls = 0
            try:
                session_expiration(self._registry, self._now())
                if center is None:
                    codes = ("US..SPX",)
                    inspection = _Inspection(missing=1)
                    calls += 1
                    rows, received = self._request(codes)
                    connection = "connected"
                    inspection = _inspect(
                        rows, codes, received, self._config.max_vendor_age_ns
                    )
                    if inspection != _Inspection(matched=1, recent=1):
                        raise FeedError("index-bootstrap-unavailable")
                    center = _number(rows[0].get("last_price"))
                ladder = build_ladder(
                    center,
                    as_of_utc=self._now(),
                    registry=self._registry,
                    config=self._config,
                )
                codes = (*self._config.index_codes, *ladder)
                inspection = _Inspection(missing=len(codes))
                received = None
                connection = "unknown"
                calls += 1
                rows, received = self._request(codes)
                connection = "connected"
                inspection = _inspect(
                    rows, codes, received, self._config.max_vendor_age_ns
                )
            except FeedError as error:
                reasons.add(str(error))
                if str(error) == "gateway-request-failed":
                    connection = "disconnected"
            available = self._now()
            if received is not None and available < received:
                raise FeedError("receipt-clock-regressed")
            if inspection.stale:
                reasons.add("vendor-update-stale")
            if inspection.malformed:
                reasons.add("malformed-record")
            if inspection.no_quote:
                reasons.add("quote-unavailable")
            if inspection.missing:
                reasons.add("snapshot-incomplete")
            gate = canonical_health(
                config=self._config,
                entitlements=self._entitlements,
                available_time_utc=available,
                received_time_utc=received,
                connection_state=connection,
                correlation_id=correlation_id,
                code_version=self._code_version,
            )
            policy = next(
                (
                    item
                    for item in self._entitlements.records
                    if item.source == "moomoo"
                ),
                None,
            )
            return FeedDiagnostics(
                correlation_id=correlation_id,
                code_version=self._code_version,
                received_time_utc=received,
                available_time_utc=available,
                connection_state=connection,
                requested_count=len(codes),
                snapshot_attempt_count=calls,
                matched_count=inspection.matched,
                recent_vendor_update_count=inspection.recent,
                stale_vendor_update_count=inspection.stale,
                malformed_count=inspection.malformed,
                missing_quote_count=inspection.no_quote,
                missing_record_count=inspection.missing,
                reason_codes=tuple(sorted(reasons | set(gate.limitation_codes))),
                storage_allowed=policy.allows_storage(available) if policy else False,
                display_allowed=policy.allows_display(available) if policy else False,
                sentinel_gate=gate,
            )

    def close(self) -> None:
        with self._lock:
            try:
                self._gateway.close()
            finally:
                self._closed = True
