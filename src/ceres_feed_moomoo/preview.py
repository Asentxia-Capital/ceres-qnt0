"""Display-only SPX preview policy and bounded process-memory projection."""

from __future__ import annotations

import math
import re
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass

from ceres_contracts.provider_governance import (
    APPROVED_VERIFICATION_STATUSES,
    authorize_use,
    require_authorized_use,
)
from ceres_registry.timeutil import server_now_ns

from .canonical import SpxAuthority
from .models import FeedError
from .streaming import CashSession, StreamBatch

QUOTE_AGE_NS = 15_000_000_000
_BAR_LIMIT = 78
_MILLISECOND = 1_000_000
_WALL_SECONDS = r"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}"


@dataclass(frozen=True)
class PreviewAuthority:
    """Display permission only. This authority never authorizes canonical storage."""

    base: SpxAuthority

    @property
    def entitlements(self):
        return self.base.entitlements

    @property
    def purposes(self):
        return self.base.purposes

    @property
    def contracts(self):
        return self.base.contracts

    @property
    def registry(self):
        return self.base.registry

    @property
    def permission(self):
        return self.base.permission

    def session(self, day, now: int) -> CashSession | None:
        self.require(now)
        bounds = self.registry.rth_bounds_utc("SPX", day, now)
        if bounds is None:
            return None
        instrument = self.registry.select_instrument("SPX", now).document
        return CashSession(day, *bounds, instrument.revision_id)

    def require(self, now: int) -> None:
        self.display_deadline(now)

    def display_deadline(self, now: int) -> int:
        entitlement = self.base.entitlement()
        self.permission.require_current(now)
        if (
            self.base.source != "moomoo"
            or entitlement.live_history_schema_consistent != "yes"
            or entitlement.trading != "forbidden"
            or entitlement.storage_right != "denied"
            or entitlement.retention_right != "denied"
            or entitlement.redistribution_right != "denied"
            or entitlement.provider_payload_right != "denied"
        ):
            raise FeedError("spx-preview-display-only-policy-required")
        grants = tuple(
            grant
            for grant in self.purposes.grants
            if grant.source == "moomoo"
            and grant.entitlement_policy == entitlement.entitlement_policy
            and grant.purpose == "display"
        )
        if not grants:
            raise FeedError("spx-preview-display-grant-required")
        require_authorized_use(
            authorize_use(
                entitlement,
                "display",
                now,
                "normalized",
                purpose_policy=self.purposes,
                requested_freshness="live",
                instrument="SPX",
            )
        )
        deadlines = [entitlement.expires_at_utc, self.permission.expires_at_utc]
        for grant in grants:
            deadlines.append(grant.expires_at_utc)
            if grant.revoked_at_utc is not None:
                deadlines.append(grant.revoked_at_utc)
        for kind, source_field, precision in (
            ("bar", "time_key", "second"),
            ("index-level", "update_time", "millisecond"),
        ):
            contract = self.contracts.get(kind)
            if (
                contract is None
                or contract.source != "moomoo"
                or contract.record_type != kind
                or contract.verification_status not in APPROVED_VERIFICATION_STATUSES
                or not contract.evidence_refs
                or not contract.reviewed_at_utc <= now < contract.expires_at_utc
                or contract.strict_replay_eligible
                or contract.availability_rule is not None
                or contract.availability_delay_seconds != 0
            ):
                raise FeedError("spx-preview-timestamp-contract-required")
            mappings = {item.canonical_field: item for item in contract.mappings}
            event = mappings["event_time_utc"]
            if (
                event.mapping_kind != "source-field"
                or event.source_field != source_field
                or event.timezone != "America/New_York"
                or event.precision != precision
                or any(
                    mappings[key].mapping_kind != "system-receipt"
                    or mappings[key].timezone != "UTC"
                    or mappings[key].precision != "nanosecond"
                    for key in (
                        "provider_time_utc",
                        "received_time_utc",
                        "available_time_utc",
                    )
                )
            ):
                raise FeedError("spx-preview-timestamp-mapping-invalid")
            deadlines.append(contract.expires_at_utc)
        instrument = self.registry.select_instrument("SPX", now).document
        if instrument.product_type != "index" or instrument.source_symbol != "US..SPX":
            raise FeedError("cash-index-registry-mapping-unapproved")
        return min(deadlines)


def check_source_labels(batch: StreamBatch) -> None:
    """Reject format drift even if the generic SDK parser accepts the value."""
    labels = [row.get("time_key") for row in batch.raw_bars]
    labels.extend((bar.source_fields or {}).get("time_key") for bar in batch.completed)
    labels.extend((bar.source_fields or {}).get("time_key") for bar in batch.forming)
    if any(
        not isinstance(label, str) or re.fullmatch(_WALL_SECONDS, label) is None
        for label in labels
    ):
        raise FeedError("spx-preview-bar-clock-invalid")
    if batch.tick is not None:
        stamp = batch.tick.raw.get("update_time")
        if (
            not isinstance(stamp, str)
            or re.fullmatch(_WALL_SECONDS + r"(?:\.[0-9]{1,3})?", stamp) is None
        ):
            raise FeedError("spx-preview-quote-clock-invalid")


def _price(value) -> float:
    number = float(value)
    if not math.isfinite(number) or number <= 0:
        raise FeedError("spx-preview-price-invalid")
    return number


@dataclass(frozen=True)
class PreviewCandle:
    start_ms: int
    open: float
    high: float
    low: float
    close: float

    @classmethod
    def from_bar(cls, bar):
        values = tuple(
            _price(value) for value in (bar.open, bar.high, bar.low, bar.close)
        )
        op, hi, lo, cl = values
        if lo > min(op, cl) or hi < max(op, cl):
            raise FeedError("spx-preview-candle-invalid")
        return cls(bar.start_time_utc // _MILLISECOND, op, hi, lo, cl)

    def as_json(self) -> dict:
        return {
            "start_ms": self.start_ms,
            "open": self.open,
            "high": self.high,
            "low": self.low,
            "close": self.close,
        }


class PreviewBuffer:
    """A single short-lived view with terminal revocation and no persistence."""

    def __init__(
        self,
        authorize: Callable[[int], int],
        *,
        lifetime_ns: int,
        synthetic: bool = False,
        clock: Callable[[], int] = server_now_ns,
        monotonic_clock: Callable[[], int] = time.monotonic_ns,
    ):
        self._authorize = authorize
        self._clock = clock
        self._monotonic_clock = monotonic_clock
        self._lifetime = monotonic_clock() + lifetime_ns
        self._synthetic = synthetic
        self._lock = threading.RLock()
        self._closed = False
        self._completed: dict[int, PreviewCandle] = {}
        self._forming: PreviewCandle | None = None
        self._quote: tuple[int, int, float] | None = None
        self._sequence = 0
        self._fresh_until: int | None = None

    def close(self) -> None:
        with self._lock:
            self._closed = True
            self._quote = None
            self._forming = None
            self._completed.clear()

    def require(self, now: int) -> int:
        with self._lock:
            try:
                if self._closed:
                    raise FeedError("spx-preview-stopped")
                monotonic = self._monotonic_clock()
                if monotonic >= self._lifetime:
                    raise FeedError("spx-preview-stopped")
                if self._fresh_until is not None and monotonic >= self._fresh_until:
                    raise FeedError("spx-preview-stale")
                deadline = min(self._authorize(now), now + self._lifetime - monotonic)
                checked = self._clock()
                checked_mono = self._monotonic_clock()
                if checked < now or checked_mono < monotonic or deadline <= checked:
                    raise FeedError("spx-preview-authorization-expired")
                if self._fresh_until is not None and checked_mono >= self._fresh_until:
                    raise FeedError("spx-preview-stale")
                return deadline
            except Exception:
                self.close()
                raise

    def consume(self, batch: StreamBatch, *, reconciled: bool) -> None:
        """Accept only DTO values from the stream, after source checks."""
        with self._lock:
            try:
                now = self._clock()
                deadline = self.require(now)
                for bar in batch.completed:
                    candle = PreviewCandle.from_bar(bar)
                    previous = self._completed.get(candle.start_ms)
                    if previous is not None and previous != candle:
                        raise FeedError("spx-preview-completed-correction")
                    self._completed[candle.start_ms] = candle
                if len(self._completed) > _BAR_LIMIT or len(batch.forming) > 1:
                    raise FeedError("spx-preview-candle-limit")
                if not reconciled or batch.tick is None:
                    return
                tick = batch.tick
                quote_time, receipt = tick.event_time_utc, tick.received_time_utc
                price = _price(tick.price)
                if (
                    not 0 < quote_time <= receipt <= now
                    or now >= quote_time + QUOTE_AGE_NS
                    or self._quote is not None
                    and (
                        receipt <= self._quote[1]
                        or quote_time < self._quote[0]
                        or (quote_time == self._quote[0] and price != self._quote[2])
                    )
                ):
                    raise FeedError("spx-preview-quote-continuity")
                self._forming = (
                    PreviewCandle.from_bar(batch.forming[0]) if batch.forming else None
                )
                if self._forming is not None and self._completed:
                    if self._forming.start_ms <= max(self._completed):
                        raise FeedError("spx-preview-forming-overlap")
                fresh_until = self._monotonic_clock() + (
                    min(deadline, quote_time + QUOTE_AGE_NS) - self._clock()
                )
                if (
                    self._quote is not None
                    and quote_time == self._quote[0]
                    and self._fresh_until is not None
                ):
                    fresh_until = min(fresh_until, self._fresh_until)
                self._quote = (quote_time, receipt, price)
                self._fresh_until = fresh_until
                self._sequence += 1
            except Exception:
                self.close()
                raise

    def snapshot(self) -> tuple[int, dict]:
        with self._lock:
            try:
                deadline = self.require(self._clock())
                if self._quote is None:
                    return 200, {"status": "warming"}
                event, received, price = self._quote
                now = self._clock()
                assert self._fresh_until is not None
                expires_ms = (
                    min(
                        deadline,
                        event + QUOTE_AGE_NS,
                        now + self._fresh_until - self._monotonic_clock(),
                    )
                    // _MILLISECOND
                )
                if expires_ms <= now // _MILLISECOND:
                    raise FeedError("spx-preview-stale")
                candles = [
                    self._completed[key].as_json() for key in sorted(self._completed)
                ]
                return 200, {
                    "status": "ready",
                    "source": "synthetic" if self._synthetic else "moomoo",
                    "sequence": self._sequence,
                    "session": "RTH",
                    "price": price,
                    "quote_ms": event // _MILLISECOND,
                    "received_ms": received // _MILLISECOND,
                    "expires_ms": expires_ms,
                    "candles": candles,
                    "forming": (
                        self._forming.as_json() if self._forming is not None else None
                    ),
                }
            except Exception:
                self.close()
                return 503, {"status": "unavailable"}
