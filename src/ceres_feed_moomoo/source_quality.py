"""Independent source checks and bounded, causal startup reconciliation.

No Sentinel recovery flags or policy grants are produced here. Successful
source validation is distinct from committed backfill verification/admission.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import time
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from ceres_contracts.contracts import Bar, MarketEvent
from ceres_features.models import IndexLevelObservation

from .feed import _number
from .history import decode_spx_kline_bar
from .models import FeedError
from .streaming import FIVE_MINUTES, NY, StreamBatch, decode_tick, economic_values


class SamplingReview(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    schema_version: Literal["1.0.0"]
    quote_scope: Literal["sampled-snapshot"]
    watermark_scope: Literal["adapter"]
    cache_bar_stamp: Literal["bar-end"]
    verification_status: Literal["verified", "owner-confirmed"]
    evidence_refs: tuple[str, ...] = Field(min_length=1)
    reviewed_at_utc: int = Field(strict=True, gt=0)
    expires_at_utc: int = Field(strict=True, gt=0)

    def require(self, now):
        if not self.reviewed_at_utc <= now < self.expires_at_utc or not all(
            self.evidence_refs
        ):
            raise FeedError("stream-sampling-review-unverified")


def policy_digest(policy):
    parts = [
        policy.entitlements.model_dump_json(),
        policy.purposes.model_dump_json(),
        policy.permission.model_dump_json(),
    ]
    parts.extend(
        key + value.model_dump_json() for key, value in sorted(policy.contracts.items())
    )
    return hashlib.sha256("\n".join(parts).encode()).hexdigest()


def digest(record):
    return hashlib.sha256(record.model_dump_json().encode()).hexdigest()


def exact_decimal_components(value):
    number = _number(value)
    if number == 0:
        return (0, (0,), 0)
    parts = number.as_tuple()
    digits = list(parts.digits)
    exponent = parts.exponent
    while len(digits) > 1 and digits[-1] == 0:
        digits.pop()
        exponent += 1
    return (parts.sign, tuple(digits), exponent)


def tick_digest(tick):
    values = tuple(
        exact_decimal_components(tick.raw.get(k))
        for k in ("last_price", "bid_price", "ask_price", "bid_size", "ask_size")
    )
    material = (
        tick.event_time_utc,
        tick.received_time_utc,
        tick.raw.get("code"),
        values,
        tick.raw.get("stock_status"),
        tick.raw.get("is_delay"),
        tick.raw.get("is_realtime"),
    )
    return hashlib.sha256(repr(material).encode()).hexdigest()


@dataclass(frozen=True)
class StartupReceipt:
    receipt_id: str
    completed_at: int
    source: str
    policy_sha256: str
    profile_sha256: str
    elapsed_ns: int
    first_quote_utc: int
    final_quote_utc: int
    final_quote_sha256: str
    completed_ends: tuple[int, ...]
    first_quote_sha256: str


@dataclass
class SpxSourceQuality:
    review: SamplingReview
    start_date: dt.date
    end_date: dt.date
    quote_max_age_ns: int
    monotonic_clock: object = field(default=time.monotonic_ns, repr=False)
    _policy: str | None = field(default=None, init=False, repr=False)
    _registry: object = field(default=None, init=False, repr=False)
    _profile: str = field(default="", init=False, repr=False)
    _history: dict = field(default_factory=dict, init=False, repr=False)
    _first_tick: object = field(default=None, init=False, repr=False)
    _started_mono: int | None = field(default=None, init=False, repr=False)
    _started_wall: int | None = field(default=None, init=False, repr=False)
    _receipt: StartupReceipt | None = field(default=None, init=False, repr=False)
    _decisions: dict = field(default_factory=dict, init=False, repr=False)
    _failed: bool = field(default=False, init=False, repr=False)

    def __post_init__(self):
        if (
            self.start_date > self.end_date
            or (self.end_date - self.start_date).days > 7
            or not 0 < self.quote_max_age_ns <= 15000000000
        ):
            raise FeedError("stream-quality-scope-invalid")
        self._profile = digest(self.review)

    def require(self, policy, now):
        if self._failed:
            raise FeedError("stream-quality-restart-required")
        self.review.require(now)
        policy.require(now)
        current = policy_digest(policy)
        if self._policy is None:
            self._policy, self._registry = current, policy.registry
        if (
            self._policy != current
            or self._registry is not policy.registry
            or self._profile != digest(self.review)
        ):
            raise FeedError("stream-quality-authority-changed")

    def receipt(self, policy, now):
        self.require(policy, now)
        if self._receipt is None:
            raise FeedError("stream-startup-reconciliation-required")
        return self._receipt

    def prepare(self, batch, policy, now):
        try:
            return self._prepare(batch, policy, now)
        except BaseException:
            self._failed = True
            raise

    def _prepare(self, batch, policy, now):
        self.require(policy, now)
        if self._receipt is not None:
            return batch
        mono = self.monotonic_clock()
        if self._started_mono is None:
            self._started_mono, self._started_wall = mono, now
        elapsed = mono - self._started_mono
        wall = now - self._started_wall
        if (
            not 0 <= elapsed <= 60000000000
            or not 0 <= wall <= 60000000000
            or abs(wall - elapsed) > 1000000000
            or batch.received_time_utc > now
        ):
            raise FeedError("stream-startup-clock-invalid")
        for bar in batch.completed:
            if bar.source_fields is None or bar.origin != "moomoo" or bar.is_forming:
                raise FeedError("stream-startup-history-invalid")
            parsed = decode_spx_kline_bar(
                bar.source_fields,
                now_utc_ns=bar.received_time_utc,
                received_time_utc=bar.received_time_utc,
            )
            if parsed.is_forming or economic_values(parsed) != economic_values(bar):
                raise FeedError("stream-startup-source-binding-mismatch")
            day = (
                dt.datetime.fromtimestamp(bar.end_time_utc / 1e9, dt.UTC)
                .astimezone(NY)
                .date()
            )
            session = policy.session(day, now)
            if (
                not self.start_date <= day <= self.end_date
                or session is None
                or not session.contains(bar)
            ):
                raise FeedError("stream-startup-history-session-invalid")
            prior = self._history.get(bar.end_time_utc)
            if prior and economic_values(prior) != economic_values(bar):
                raise FeedError("stream-startup-history-conflict")
            self._history[bar.end_time_utc] = bar
        if len(self._history) > 1000:
            raise FeedError("stream-startup-history-bound")
        if batch.tick is None:
            return None
        tick = self._tick(batch.tick, now)
        cache = {}
        if (
            batch.latest_cache_bar is None
            or not 0
            < batch.latest_cache_bar.received_time_utc
            <= batch.received_time_utc
            <= now
        ):
            raise FeedError("stream-startup-cache-receipt-missing")
        cache_received = batch.latest_cache_bar.received_time_utc
        for row in batch.raw_bars:
            bar = decode_spx_kline_bar(
                row, now_utc_ns=cache_received, received_time_utc=cache_received
            )
            if not bar.is_forming:
                old = cache.get(bar.end_time_utc)
                if old and economic_values(old) != economic_values(bar):
                    raise FeedError("stream-startup-cache-conflict")
                cache[bar.end_time_utc] = bar
        shared = set(cache) & set(self._history)
        if not shared or any(
            economic_values(cache[k]) != economic_values(self._history[k])
            for k in shared
        ):
            raise FeedError("stream-startup-history-cache-mismatch")
        day = self.start_date
        while day <= self.end_date:
            session = policy.session(day, now)
            if session:
                required = set(
                    range(
                        session.opens + FIVE_MINUTES,
                        min(session.closes, cache_received) + 1,
                        FIVE_MINUTES,
                    )
                )
                if not required.issubset(self._history):
                    raise FeedError("stream-startup-history-gap")
            day += dt.timedelta(days=1)
        if self._first_tick is None:
            self._first_tick = tick
            self._started_mono, self._started_wall = mono, now
            return None
        if elapsed < 12000000000:
            return None
        if (
            tick.event_time_utc <= self._first_tick.event_time_utc
            or tick.received_time_utc <= self._first_tick.received_time_utc
        ):
            raise FeedError("stream-startup-quotes-not-advancing")
        material = [
            self._policy,
            self._profile,
            str(now),
            str(elapsed),
            str(self._first_tick.event_time_utc),
            tick_digest(self._first_tick),
            str(tick.event_time_utc),
        ]
        material.extend(
            str((k, economic_values(v))) for k, v in sorted(self._history.items())
        )
        material.extend(str((k, economic_values(cache[k]))) for k in sorted(shared))
        receipt_id = (
            "spx-startup:" + hashlib.sha256("\n".join(material).encode()).hexdigest()
        )
        self._receipt = StartupReceipt(
            receipt_id,
            now,
            "moomoo",
            self._policy,
            self._profile,
            elapsed,
            self._first_tick.event_time_utc,
            tick.event_time_utc,
            tick_digest(tick),
            tuple(sorted(self._history)),
            tick_digest(self._first_tick),
        )
        return StreamBatch(
            tuple(v for _, v in sorted(self._history.items())),
            batch.forming,
            tick,
            batch.received_time_utc,
            batch.pages,
            batch.raw_bars,
            batch.latest_cache_bar,
        )

    def _tick(self, original, now):
        tick = decode_tick(
            (original.raw,), original.received_time_utc, self.quote_max_age_ns
        )
        raw = tick.raw
        if any(
            raw.get(key) is not None and type(raw[key]) is not bool
            for key in ("is_delay", "is_realtime")
        ):
            raise FeedError("stream-quality-delivery-flag-invalid")
        if (
            tick.event_time_utc != original.event_time_utc
            or tick.price != original.price
            or not 0 <= now - tick.received_time_utc <= self.quote_max_age_ns
            or raw.get("stock_status") != "NORMAL"
            or raw.get("is_delay") is True
            or raw.get("is_realtime") is False
        ):
            raise FeedError("stream-quality-quote-invalid")
        bid, ask, bs, az = (
            _number(raw.get(k))
            for k in ("bid_price", "ask_price", "bid_size", "ask_size")
        )
        if not 0 < bid < ask or bs <= 0 or az <= 0:
            raise FeedError("stream-quality-quote-invalid")
        return tick

    def validate_record(self, record, raw, policy, now):
        """Issue only a storage-eligibility digest, never a recovery/analysis grant."""
        try:
            return self._validate_record(record, raw, policy, now)
        except FeedError:
            self._failed = True
            raise
        except ValueError:
            self._failed = True
            raise FeedError("stream-quality-input-invalid") from None
        except BaseException:
            self._failed = True
            raise

    def _validate_record(self, record, raw, policy, now):
        receipt = self.receipt(policy, now)
        event = MarketEvent.model_validate_json(record.payload_json)
        identity = (
            "correlation_id",
            "source",
            "source_symbol",
            "canonical_symbol",
            "event_time_utc",
            "provider_time_utc",
            "received_time_utc",
            "available_time_utc",
            "sequence_number",
            "entitlement_policy",
        )
        if (
            event.event_id != record.record_id
            or event.model_dump(include=set(identity))
            != record.model_dump(include=set(identity))
            or record.value_body_sha256 is None
        ):
            raise FeedError("stream-quality-envelope-mismatch")
        from ceres_contracts.storage_contracts import value_body_digest

        if value_body_digest(record.value_body_json) != record.value_body_sha256:
            raise FeedError("stream-quality-body-digest-mismatch")
        if (
            record.source != "moomoo"
            or record.source_symbol != "US..SPX"
            or record.canonical_symbol != "SPX"
            or record.revision != 0
            or event.quality_state != "unknown"
            or record.available_time_utc < receipt.completed_at
        ):
            raise FeedError("stream-quality-record-binding-mismatch")
        if policy.clocks(
            record.record_type,
            raw,
            record.event_time_utc,
            record.received_time_utc,
            record.available_time_utc,
        ) != (
            record.event_time_utc,
            record.provider_time_utc,
            record.received_time_utc,
            record.available_time_utc,
        ):
            raise FeedError("stream-quality-clock-mismatch")
        if record.record_type == "bar":
            parsed = decode_spx_kline_bar(
                raw,
                now_utc_ns=record.received_time_utc,
                received_time_utc=record.received_time_utc,
            )
            body = Bar.model_validate_json(record.value_body_json)
            if (
                body.instrument_id
                != policy.registry.select_instrument("SPX", now).document.instrument_id
                or event.event_type != "bar"
                or body.bar_id != record.record_id
                or body.sequence_number != record.sequence_number
                or body.source != record.source
                or (
                    body.event_time_utc,
                    body.received_time_utc,
                    body.available_time_utc,
                )
                != (
                    record.event_time_utc,
                    record.received_time_utc,
                    record.available_time_utc,
                )
            ):
                raise FeedError("stream-quality-body-binding-mismatch")
            # Same normalized cash-index point convention as the canonical sink.
            # Unit metadata is economic content, even when OHLC numbers agree.
            if any(
                (price.tick_size, price.multiplier, price.currency)
                != (Decimal("0.01"), Decimal("1"), "USD")
                for price in (body.open, body.high, body.low, body.close)
            ):
                raise FeedError("stream-quality-price-units-mismatch")
            actual = (
                body.start_time_utc,
                body.end_time_utc,
                body.open.value,
                body.high.value,
                body.low.value,
                body.close.value,
                body.volume,
            )
            day = (
                dt.datetime.fromtimestamp(parsed.end_time_utc / 1e9, dt.UTC)
                .astimezone(NY)
                .date()
            )
            session = policy.session(day, now)
            if (
                parsed.is_forming
                or actual != economic_values(parsed)
                or session is None
                or not session.contains(parsed)
            ):
                raise FeedError("stream-quality-value-binding-mismatch")
            original = self._history.get(parsed.end_time_utc)
            if original and economic_values(original) != economic_values(parsed):
                raise FeedError("stream-quality-history-correction")
        elif record.record_type == "index-level":
            from .streaming import SpxTick

            body = IndexLevelObservation.model_validate_json(record.value_body_json)
            if (
                event.event_type != "quote"
                or body.record_id != record.record_id
                or body.revision != record.revision
                or body.canonical_symbol != record.canonical_symbol
            ):
                raise FeedError("stream-quality-body-binding-mismatch")
            original = SpxTick(
                record.event_time_utc, record.received_time_utc, body.level, raw
            )
            observed = self._tick(original, now)
            if (
                observed.event_time_utc == receipt.final_quote_utc
                and tick_digest(observed) != receipt.final_quote_sha256
            ):
                raise FeedError("stream-quality-startup-quote-mismatch")
        else:
            raise FeedError("stream-quality-record-scope-invalid")
        decision = digest(record)
        if len(self._decisions) >= 11000:
            raise FeedError("stream-quality-bound")
        prior = self._decisions.get(record.record_id)
        if prior is not None and prior != decision:
            raise FeedError("stream-quality-record-conflict")
        self._decisions[record.record_id] = decision
        return decision

    def require_decision(self, original, decision, policy, now):
        self.require(policy, now)
        if self._decisions.get(original.record_id) != decision or decision != digest(
            original
        ):
            raise FeedError("stream-quality-decision-mismatch")
