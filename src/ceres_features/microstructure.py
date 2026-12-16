"""PROPOSAL: deterministic flow primitives, blueprint 8.2; no provider clients."""

from __future__ import annotations

import datetime as dt
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import ROUND_HALF_EVEN, Context, Decimal, localcontext
from functools import wraps
from typing import Literal
from zoneinfo import ZoneInfo

from pydantic import Field, model_validator

from ceres_contracts.contracts import (
    Bar,
    CeresBaseModel,
    ExactDecimal,
    NanosecondTimestamp,
    VersionedIdentifier,
)
from ceres_features.bindings import FeatureBindings, sentinel_permits_analysis
from ceres_features.canonical import model_sha256, to_exact_decimal
from ceres_features.config import StreamCapability
from ceres_features.guards import guard_flow, guard_quote
from ceres_features.models import (
    AdmittedObservation,
    FeatureIntegrityError,
    FeatureStatus,
    FeatureValue,
    QuoteObservation,
    StreamKey,
    StreamWatermark,
)

_EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.UTC)
_NS = 1_000_000_000


def _fixed_decimal(function):
    @wraps(function)
    def run(*args, **kwargs):
        with localcontext(Context(prec=28, rounding=ROUND_HALF_EVEN)):
            return function(*args, **kwargs)

    return run


class SyntheticTrade(CeresBaseModel):
    """Synthetic-only CVD input; deliberately not canonical replay admission."""

    schema_version: Literal["1.0.0"] = "1.0.0"
    stream: StreamKey
    slot: int = Field(strict=True, ge=0)
    record_id: VersionedIdentifier
    revision: int = Field(default=0, strict=True, ge=0)
    event_time_utc: NanosecondTimestamp
    available_time_utc: NanosecondTimestamp
    price: ExactDecimal
    size: ExactDecimal
    aggressor: Literal["BUY", "SELL"] | None = None
    analysis_permitted: bool = Field(strict=True)
    sentinel_status: Literal["GREEN", "AMBER", "RED", "UNKNOWN"]
    certainty_multiplier: ExactDecimal
    ingest_gap: bool = Field(default=False, strict=True)

    @model_validator(mode="after")
    def check_trade(self) -> SyntheticTrade:
        if self.stream.record_type != "trade" or self.stream.source != "synthetic":
            raise ValueError(
                "CVD input is synthetic only; canonical trade bodies are unavailable"
            )
        if (
            self.price <= 0
            or self.size <= 0
            or self.event_time_utc > self.available_time_utc
        ):
            raise ValueError("trade price/size must be positive and timestamps causal")
        if not Decimal(0) <= self.certainty_multiplier <= Decimal(1):
            raise ValueError("certainty must be in range")
        return self


class FlowInputs(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    canonical_symbol: str = Field(pattern=r"^[A-Z][A-Z0-9_]*$")
    as_of_utc: NanosecondTimestamp
    anchor_utc: NanosecondTimestamp
    session_kind: Literal["rth", "gth", "curb", "globex", "overnight"] = "rth"
    bar_capability: StreamCapability | None = None
    quote_capability: StreamCapability | None = None
    trade_capability: StreamCapability | None = None
    bar_watermark: StreamWatermark | None = None
    quote_watermark: StreamWatermark | None = None
    bars: tuple[AdmittedObservation, ...] = ()
    quotes: tuple[AdmittedObservation, ...] = ()
    trades: tuple[SyntheticTrade, ...] = ()

    @model_validator(mode="after")
    def check_clock(self) -> FlowInputs:
        if self.anchor_utc > self.as_of_utc:
            raise ValueError("anchor cannot follow the explicit clock")
        return self


class FlowFeatures(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    features: tuple[FeatureValue, ...]
    synthetic_cvd_only: Literal[True] = True


class _ExactQuantity(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    value: ExactDecimal


class _Evidence(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    anchor_utc: NanosecondTimestamp
    session_kind: str
    calendar_revision: str | None
    observations: tuple[AdmittedObservation, ...]
    synthetic_trades: tuple[SyntheticTrade, ...]
    stream_watermarks: tuple[StreamWatermark, ...]


def _stamp(day, clock, zone):
    elapsed = (
        dt.datetime.combine(day, dt.time.fromisoformat(clock), zone).astimezone(dt.UTC)
        - _EPOCH
    )
    return (elapsed.days * 86400 + elapsed.seconds) * _NS


def _session_window(inputs: FlowInputs, bindings: FeatureBindings):
    symbol, kind, anchor = (
        inputs.canonical_symbol,
        inputs.session_kind,
        inputs.anchor_utc,
    )
    calendar = bindings.calendar(symbol, anchor).value
    if calendar is None:
        return None
    if bindings.is_session_open(symbol, kind, anchor).value is not True:
        return None
    if bindings.is_session_open(symbol, kind, anchor - 1).value is not False:
        return None
    doc = calendar.document
    zone = ZoneInfo(doc.timezone)
    local_day = (
        (_EPOCH + dt.timedelta(microseconds=anchor // 1000)).astimezone(zone).date()
    )
    points = set()
    if calendar.effective_to_utc is not None:
        points.add(calendar.effective_to_utc)
    for offset in range(-1, 9):
        day = local_day + dt.timedelta(days=offset)
        points.add(_stamp(day, dt.time.min.isoformat(), zone))
        for spec in doc.sessions:
            if spec.kind != kind:
                continue
            for window in spec.windows:
                if window.start_weekday == day.weekday():
                    end_day = day + dt.timedelta(
                        days=(window.end_weekday - window.start_weekday) % 7
                    )
                    points.add(_stamp(day, window.start_local, zone))
                    points.add(_stamp(end_day, window.end_local, zone))
    overrides = [
        getattr(h, kind) for h in doc.holidays if kind in {"rth", "gth", "curb"}
    ]
    overrides += [
        e.overrides[kind] for e in doc.session_exceptions if kind in e.overrides
    ]
    for override in overrides:
        for window in override.windows:
            points.add(
                _stamp(
                    dt.date.fromisoformat(window.start_date), window.start_local, zone
                )
            )
            points.add(
                _stamp(dt.date.fromisoformat(window.end_date), window.end_local, zone)
            )
    for point in sorted(points):
        if point <= anchor:
            continue
        before = bindings.is_session_open(symbol, kind, point - 1).value
        after = bindings.is_session_open(symbol, kind, point).value
        if before is None or after is None:
            return None
        if before is True and after is False:
            return point, doc.revision_id
        if point == calendar.effective_to_utc:
            return None
    return None


def _visible(inputs, observations, *, end=None):
    return tuple(
        sorted(
            (
                o
                for o in observations
                if o.available_time_utc <= inputs.as_of_utc
                and (
                    o.body.end_time_utc > inputs.anchor_utc
                    and (end is None or o.body.start_time_utc < end)
                    if isinstance(o, AdmittedObservation) and isinstance(o.body, Bar)
                    else o.event_time_utc >= inputs.anchor_utc
                    and (end is None or o.event_time_utc < end)
                )
            ),
            key=lambda o: o.slot,
        )
    )


def _quality(observations, stream):
    slots, ids = set(), set()
    for obs in observations:
        if obs.stream != stream or obs.slot in slots or obs.record_id in ids:
            raise FeatureIntegrityError(
                "flow inputs require unique current slots of one stream"
            )
        slots.add(obs.slot)
        ids.add(obs.record_id)
        if obs.ingest_gap:
            return "SEQUENCE_GAP", ("INGEST_GAP",)
        if not obs.analysis_permitted or not sentinel_permits_analysis(
            obs.sentinel_status, obs.certainty_multiplier
        ):
            return "SENTINEL_ABSTAIN", ("SENTINEL_NOT_PERMITTED",)
    if any(
        b.slot != a.slot + 1
        for a, b in zip(observations, observations[1:], strict=False)
    ):
        return "SEQUENCE_GAP", ("INGEST_GAP",)
    if any(
        a.event_time_utc > b.event_time_utc
        for a, b in zip(observations, observations[1:], strict=False)
    ):
        raise FeatureIntegrityError("flow slots must preserve event positions")
    return None


def _admission_refusal(inputs, observations, key, watermark):
    if watermark is None:
        return "INSUFFICIENT_DATA", ("STREAM_WATERMARK_MISSING",)
    if watermark.stream != key:
        return "INSUFFICIENT_DATA", ("STREAM_WATERMARK_MISMATCH",)
    if (
        watermark.last_available_time_utc is not None
        and watermark.last_available_time_utc > inputs.as_of_utc
    ):
        return "INSUFFICIENT_DATA", ("FUTURE_WATERMARK",)
    if watermark.degraded_reasons:
        status = (
            "SEQUENCE_GAP"
            if "INGEST_GAP" in watermark.degraded_reasons
            else "INSUFFICIENT_DATA"
        )
        return status, watermark.degraded_reasons
    current = tuple(o for o in observations if o.available_time_utc <= inputs.as_of_utc)
    latest = max((o.available_time_utc for o in current), default=None)
    ordinary = tuple(o for o in current if "correction" not in o.classifications)
    if len(ordinary) == len(current):
        matching_time = watermark.last_available_time_utc == latest
    else:
        # Admission keeps the last ordinary arrival in its watermark. Current
        # corrected slots may be newer; their original arrival is not retained.
        lower = max((o.available_time_utc for o in ordinary), default=None)
        mark = watermark.last_available_time_utc
        matching_time = (
            mark is not None
            and latest is not None
            and mark <= latest
            and (lower is None or mark >= lower)
        )
    if watermark.observation_count != len(current) or not matching_time:
        return "INSUFFICIENT_DATA", ("STREAM_WATERMARK_MISMATCH",)
    return None


def _guard(inputs, operation, observations, capability, bindings):
    key = (
        observations[0].stream
        if observations
        else capability.stream
        if capability
        else None
    )
    if key is not None and key.canonical_symbol != inputs.canonical_symbol:
        return None, ("INSUFFICIENT_DATA", ("STREAM_SYMBOL_MISMATCH",))
    result = guard_flow(
        key,
        operation,
        capability,
        bindings,
        as_of_utc=inputs.as_of_utc,
        quote_capability=inputs.quote_capability,
    )
    return key, (result.status, result.reason_codes) if result.value is None else None


def _output(
    inputs,
    name,
    value=None,
    *,
    used=(),
    revision=None,
    refusal=None,
    reasons=(),
    computed=False,
):
    observations = tuple(o for o in used if isinstance(o, AdmittedObservation))
    trades = tuple(o for o in used if isinstance(o, SyntheticTrade))
    status: FeatureStatus = refusal[0] if refusal else "OK"
    codes = set(refusal[1] if refusal else reasons)
    fresh = None
    if value is None and refusal is None:
        status = "INSUFFICIENT_DATA"
        codes.add("WARM_UP")
    if value is not None:
        try:
            value = to_exact_decimal(float(value)) if computed else value
            value = _ExactQuantity(value=value).value
        except (ValueError, OverflowError):
            value, status = None, "INSUFFICIENT_DATA"
            codes.add("NONFINITE_RESULT")
        newest = {}
        for obs in used:
            newest[obs.stream] = max(
                newest.get(obs.stream, obs.event_time_utc), obs.event_time_utc
            )
        caps = {
            c.stream: c
            for c in (
                inputs.bar_capability,
                inputs.quote_capability,
                inputs.trade_capability,
            )
            if c is not None
        }
        fresh = min(
            (
                newest[k] + caps[k].declared_delay_ns + caps[k].max_age_ns
                for k in sorted(newest)
            ),
            default=None,
        )
        if fresh is not None and not 0 <= fresh < 2**63:
            fresh = None
        if fresh is None:
            value, status = None, "INSUFFICIENT_DATA"
            codes.add("INPUT_MISSING")
        elif fresh < inputs.as_of_utc:
            value, status = None, "STALE_INPUT"
            codes.add("STALE_INPUT")
        if any(caps[k].declared_delay_ns for k in sorted(newest)):
            codes.add("DELAYED_SOURCE")
        if any(o.sentinel_status == "AMBER" for o in used):
            codes.add("SENTINEL_AMBER")
        if status == "OK" and codes:
            status = "DEGRADED"
    evidence = _Evidence(
        anchor_utc=inputs.anchor_utc,
        session_kind=inputs.session_kind,
        calendar_revision=revision,
        observations=observations,
        synthetic_trades=trades,
        stream_watermarks=tuple(
            sorted(
                (
                    w
                    for w in (inputs.bar_watermark, inputs.quote_watermark)
                    if w is not None and any(o.stream == w.stream for o in observations)
                ),
                key=lambda w: w.stream,
            )
        ),
    )
    return FeatureValue(
        name=name,
        status=status,
        value=value,
        reason_codes=tuple(sorted(codes)),
        newest_input_event_time_utc=max((o.event_time_utc for o in used), default=None),
        input_watermark_utc=max((o.available_time_utc for o in used), default=None),
        fresh_until_utc=fresh,
        inputs_sha256=model_sha256(evidence),
    )


@_fixed_decimal
def bar_vwap_approx(inputs: FlowInputs, bindings: FeatureBindings) -> FlowFeatures:
    name = f"flow.bar_vwap_approx.{inputs.canonical_symbol.lower()}"
    visible = _visible(inputs, inputs.bars)
    key, refusal = _guard(inputs, "vwap", visible, inputs.bar_capability, bindings)
    if refusal is None:
        refusal = _admission_refusal(inputs, inputs.bars, key, inputs.bar_watermark)
    if refusal:
        return FlowFeatures(features=(_output(inputs, name, refusal=refusal),))
    window = _session_window(inputs, bindings)
    if window is None:
        return FlowFeatures(
            features=(
                _output(
                    inputs, name, refusal=("INSUFFICIENT_DATA", ("SESSION_UNKNOWN",))
                ),
            )
        )
    end, revision = window
    visible = _visible(inputs, inputs.bars, end=end)
    refusal = _quality(visible, key)
    if refusal:
        return FlowFeatures(
            features=(
                _output(inputs, name, refusal=refusal, used=visible, revision=revision),
            )
        )
    for obs in visible:
        bar = obs.body
        if (
            not isinstance(bar, Bar)
            or bar.bar_id != obs.record_id
            or bar.source != key.source
            or bar.available_time_utc != obs.available_time_utc
            or bar.event_time_utc != obs.event_time_utc
        ):
            raise FeatureIntegrityError("VWAP requires matching admitted bar bodies")
        if bar.start_time_utc < inputs.anchor_utc or bar.end_time_utc > end:
            return FlowFeatures(
                features=(
                    _output(
                        inputs,
                        name,
                        refusal=("INSUFFICIENT_DATA", ("SESSION_STRADDLE",)),
                        revision=revision,
                    ),
                )
            )
    if visible and (
        visible[0].body.start_time_utc != inputs.anchor_utc
        or any(
            a.body.end_time_utc != b.body.start_time_utc
            for a, b in zip(visible, visible[1:], strict=False)
        )
    ):
        return FlowFeatures(
            features=(
                _output(
                    inputs,
                    name,
                    refusal=("SEQUENCE_GAP", ("INGEST_GAP",)),
                    revision=revision,
                ),
            )
        )
    total = sum((o.body.volume for o in visible), Decimal(0))
    value = (
        sum(
            (
                ((o.body.high.value + o.body.low.value + o.body.close.value) / 3)
                * o.body.volume
                for o in visible
            ),
            Decimal(0),
        )
        / total
        if total
        else None
    )
    return FlowFeatures(
        features=(
            _output(
                inputs,
                name,
                value,
                used=visible,
                revision=revision,
                reasons=("BAR_VWAP_APPROXIMATE",),
                computed=True,
            ),
        )
    )


@_fixed_decimal
def cks_increments(quotes: Sequence[QuoteObservation]) -> tuple[Decimal, ...]:
    """VERIFIED: CKS arXiv:1011.6402, equation 1; callers must validate quotes."""
    return tuple(
        (new.bid_size if new.bid >= old.bid else Decimal(0))
        - (old.bid_size if new.bid <= old.bid else Decimal(0))
        - (new.ask_size if new.ask <= old.ask else Decimal(0))
        + (old.ask_size if new.ask >= old.ask else Decimal(0))
        for old, new in zip(quotes, quotes[1:], strict=False)
    )


def _historical_quote_refusal(observation):
    body = observation.body
    if not isinstance(body, QuoteObservation):
        return "INSUFFICIENT_DATA", ("QUOTE_BODY_REQUIRED",)
    if (
        observation.stream.record_type != "quote"
        or body.canonical_symbol != observation.stream.canonical_symbol
        or body.record_id != observation.record_id
        or body.revision != observation.revision
    ):
        return "INSUFFICIENT_DATA", ("QUOTE_IDENTITY_MISMATCH",)
    if not all(
        v.is_finite() for v in (body.bid, body.ask, body.bid_size, body.ask_size)
    ):
        return "INSUFFICIENT_DATA", ("NONFINITE_QUOTE",)
    reasons = []
    if body.bid <= 0:
        reasons.append("ZERO_BID")
    if body.ask <= 0:
        reasons.append("ZERO_ASK")
    if body.bid >= body.ask:
        reasons.append("CROSSED_OR_LOCKED")
    if min(body.bid_size, body.ask_size) < 0:
        reasons.append("NEGATIVE_SIZE")
    return ("INSUFFICIENT_DATA", tuple(sorted(reasons))) if reasons else None


@_fixed_decimal
def ofi_cks(inputs: FlowInputs, bindings: FeatureBindings) -> FlowFeatures:
    names = (
        f"flow.ofi_cks.{inputs.canonical_symbol.lower()}",
        f"flow.ofi_cks_norm.{inputs.canonical_symbol.lower()}",
    )
    visible = _visible(inputs, inputs.quotes)
    key, refusal = _guard(inputs, "ofi", visible, inputs.quote_capability, bindings)
    if refusal is None:
        refusal = _admission_refusal(inputs, inputs.quotes, key, inputs.quote_watermark)
    window = _session_window(inputs, bindings) if refusal is None else None
    if refusal is None and window is None:
        refusal = ("INSUFFICIENT_DATA", ("SESSION_UNKNOWN",))
    if refusal:
        return FlowFeatures(
            features=tuple(_output(inputs, n, refusal=refusal) for n in names)
        )
    end, revision = window
    visible = _visible(inputs, inputs.quotes, end=end)
    refusal = _quality(visible, key)
    for quote in visible:
        if refusal is not None:
            break
        # Retained history still needs sanity checks. Its late corrections do
        # not change B2: freshness uses the newest contributing stream event.
        refusal = _historical_quote_refusal(quote)
    if refusal:
        return FlowFeatures(
            features=tuple(
                _output(inputs, n, used=visible, revision=revision, refusal=refusal)
                for n in names
            )
        )
    increments = cks_increments(tuple(o.body for o in visible))
    total = sum(increments, Decimal(0)) if increments else None
    depth = (
        sum(((o.body.bid_size + o.body.ask_size) / 2 for o in visible[1:]), Decimal(0))
        / len(increments)
        if increments
        else None
    )
    normalized = total / depth if total is not None and depth else None
    return FlowFeatures(
        features=(
            _output(inputs, names[0], total, used=visible, revision=revision),
            _output(
                inputs,
                names[1],
                normalized,
                used=visible,
                revision=revision,
                computed=True,
            ),
        )
    )


@_fixed_decimal
def cvd(inputs: FlowInputs, bindings: FeatureBindings) -> FlowFeatures:
    names = (
        f"flow.cvd.{inputs.canonical_symbol.lower()}",
        f"flow.cvd_unclassified_ratio.{inputs.canonical_symbol.lower()}",
    )
    visible = _visible(inputs, inputs.trades)
    key, refusal = _guard(inputs, "cvd", visible, inputs.trade_capability, bindings)
    window = _session_window(inputs, bindings) if refusal is None else None
    if refusal is None and window is None:
        refusal = ("INSUFFICIENT_DATA", ("SESSION_UNKNOWN",))
    if refusal:
        return FlowFeatures(
            features=tuple(_output(inputs, n, refusal=refusal) for n in names)
        )
    end, revision = window
    visible = _visible(inputs, inputs.trades, end=end)
    refusal = _quality(visible, key)
    if refusal:
        return FlowFeatures(
            features=tuple(
                _output(inputs, n, refusal=refusal, used=visible, revision=revision)
                for n in names
            )
        )
    quotes = _visible(inputs, inputs.quotes, end=end)
    quote_cap = inputs.quote_capability
    usable_quotes = (
        quote_cap is not None
        and quote_cap.contiguous_quote_feed is True
        and quote_cap.stream.source == key.source
        and quote_cap.stream.canonical_symbol == key.canonical_symbol
        and quote_cap.stream.record_type == "quote"
    )
    fallback = tuple(
        t
        for t in visible
        if not inputs.trade_capability.trade_feed_with_side or t.aggressor is None
    )
    if usable_quotes and fallback:
        admission = _admission_refusal(
            inputs, inputs.quotes, quote_cap.stream, inputs.quote_watermark
        )
        if admission:
            return FlowFeatures(
                features=tuple(
                    _output(inputs, n, refusal=admission, revision=revision)
                    for n in names
                )
            )
        quotes = tuple(
            q
            for q in quotes
            if any(
                q.available_time_utc < t.available_time_utc
                and q.event_time_utc <= t.event_time_utc
                for t in fallback
            )
        )
        quality = _quality(quotes, quote_cap.stream)
        if quality:
            return FlowFeatures(
                features=tuple(
                    _output(inputs, n, refusal=quality, revision=revision)
                    for n in names
                )
            )
    previous_price = None
    last_tick = 0
    signs = []
    used_quotes: dict[int, AdmittedObservation] = {}
    total = Decimal(0)
    for trade in visible:
        tick = (
            0
            if previous_price is None or trade.price == previous_price
            else 1
            if trade.price > previous_price
            else -1
        )
        if tick:
            last_tick = tick
        sign = 0
        if inputs.trade_capability.trade_feed_with_side and trade.aggressor is not None:
            sign = 1 if trade.aggressor == "BUY" else -1
        elif usable_quotes:
            candidates = [
                q
                for q in quotes
                if q.available_time_utc < trade.available_time_utc
                and q.event_time_utc <= trade.event_time_utc
            ]
            for quote in sorted(
                candidates, key=lambda q: (q.event_time_utc, q.slot), reverse=True
            ):
                checked = guard_quote(
                    quote, quote_cap, as_of_utc=trade.available_time_utc
                )
                if checked.value is None:
                    continue
                midpoint = (quote.body.bid + quote.body.ask) / 2
                sign = (
                    1
                    if trade.price > midpoint
                    else -1
                    if trade.price < midpoint
                    else last_tick
                )
                used_quotes[quote.slot] = quote
                break
        signs.append(sign)
        if sign:
            total += sign * trade.size
        previous_price = trade.price
    unknown = sum(sign == 0 for sign in signs)
    ratio = Decimal(unknown) / len(signs) if signs else None
    amount = total if any(signs) else None
    used = tuple(visible) + tuple(used_quotes[k] for k in sorted(used_quotes))
    reasons = ("SYNTHETIC_CVD_ONLY",) + (("UNCLASSIFIED_TRADES",) if unknown else ())
    return FlowFeatures(
        features=(
            _output(
                inputs, names[0], amount, used=used, revision=revision, reasons=reasons
            ),
            _output(
                inputs,
                names[1],
                ratio,
                used=used,
                revision=revision,
                reasons=reasons,
                computed=True,
            ),
        )
    )


def evaluate_flow(inputs: FlowInputs, bindings: FeatureBindings) -> FlowFeatures:
    features = (
        bar_vwap_approx(inputs, bindings).features
        + ofi_cks(inputs, bindings).features
        + cvd(inputs, bindings).features
    )
    return FlowFeatures(features=tuple(sorted(features, key=lambda f: f.name)))


@dataclass(frozen=True)
class FlowNode:
    bindings: FeatureBindings
    node_id: Literal["related_flow_vwap", "related_flow_ofi", "related_flow_cvd"]
    dependencies: tuple[str, ...] = ("flow_inputs",)

    def evaluate(self, inputs: Mapping[str, CeresBaseModel]) -> FlowFeatures:
        data = inputs["flow_inputs"]
        if not isinstance(data, FlowInputs):
            raise FeatureIntegrityError("flow_inputs has an invalid model")
        functions = {
            "related_flow_vwap": bar_vwap_approx,
            "related_flow_ofi": ofi_cks,
            "related_flow_cvd": cvd,
        }
        return functions[self.node_id](data, self.bindings)
