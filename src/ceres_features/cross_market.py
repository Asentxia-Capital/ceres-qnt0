"""Past-only cross-market primitives for WP-11f."""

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
)
from ceres_features.bindings import FeatureBindings, sentinel_permits_analysis
from ceres_features.canonical import model_sha256, to_exact_decimal
from ceres_features.config import StreamCapability
from ceres_features.models import (
    AdmittedObservation,
    FeatureIntegrityError,
    FeatureStatus,
    FeatureValue,
    IndexLevelObservation,
    QuoteObservation,
    RateObservation,
    StreamWatermark,
)
from ceres_features.price_structure import _bounds


class CrossResult(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    status: FeatureStatus
    value: ExactDecimal | None = None
    reason_codes: tuple[str, ...] = ()

    @model_validator(mode="after")
    def validate_result(self) -> CrossResult:
        if self.reason_codes != tuple(sorted(set(self.reason_codes))):
            raise ValueError("reasons must be sorted and unique")
        if self.status in {"OK", "DEGRADED"}:
            if self.value is None or (
                self.status == "DEGRADED" and not self.reason_codes
            ):
                raise ValueError("usable result requires a value and degraded reason")
        elif self.value is not None or not self.reason_codes:
            raise ValueError("refusal requires reasons and no value")
        return self


def insufficient(reason: str) -> CrossResult:
    return CrossResult(status="INSUFFICIENT_DATA", reason_codes=(reason,))


def synchronize(
    anchor: AdmittedObservation,
    candidates: Sequence[AdmittedObservation],
    *,
    as_of_utc: int,
    tolerance_ns: int,
) -> tuple[AdmittedObservation, AdmittedObservation] | None:
    """Choose the newest past candidate visible at the injected clock."""
    if type(tolerance_ns) is not int or tolerance_ns < 0:
        raise ValueError("tolerance must be a nonnegative integer")
    if anchor.available_time_utc > as_of_utc or anchor.event_time_utc > as_of_utc:
        return None
    visible = [
        item
        for item in candidates
        if item.available_time_utc <= as_of_utc
        and item.event_time_utc <= anchor.event_time_utc
        and anchor.event_time_utc - item.event_time_utc <= tolerance_ns
    ]
    if not visible:
        return None
    return anchor, max(visible, key=lambda o: (o.event_time_utc, o.slot, o.record_id))


def fixed_decimal(function):
    @wraps(function)
    def run(*args, **kwargs):
        with localcontext(Context(prec=28, rounding=ROUND_HALF_EVEN)):
            return function(*args, **kwargs)

    return run


def usable(
    observations: Sequence[AdmittedObservation],
    capabilities: Sequence[StreamCapability],
    as_of_utc: int,
) -> CrossResult:
    caps = {cap.stream: cap for cap in capabilities}
    reasons = set()
    if not observations:
        return insufficient("INPUT_MISSING")
    newest = {}
    for obs in observations:
        newest[obs.stream] = max(newest.get(obs.stream, 0), obs.event_time_utc)
    for obs in observations:
        cap = caps.get(obs.stream)
        if cap is None:
            return insufficient("CAPABILITY_MISSING")
        if obs.available_time_utc > as_of_utc or obs.event_time_utc > as_of_utc:
            return insufficient("INPUT_NOT_YET_AVAILABLE")
        if obs.ingest_gap:
            return CrossResult(status="SEQUENCE_GAP", reason_codes=("INGEST_GAP",))
        if not obs.analysis_permitted or not sentinel_permits_analysis(
            obs.sentinel_status, obs.certainty_multiplier
        ):
            return CrossResult(
                status="SENTINEL_ABSTAIN", reason_codes=("SENTINEL_NOT_PERMITTED",)
            )
        if newest[obs.stream] + cap.declared_delay_ns + cap.max_age_ns < as_of_utc:
            return CrossResult(status="STALE_INPUT", reason_codes=("STALE_INPUT",))
        if cap.declared_delay_ns:
            reasons.add("DELAYED_SOURCE")
        if obs.sentinel_status == "AMBER":
            reasons.add("SENTINEL_AMBER")
    return CrossResult(
        status="DEGRADED" if reasons else "OK",
        value=Decimal(1),
        reason_codes=tuple(sorted(reasons)),
    )


def basis(spot: Decimal, future: Decimal) -> Decimal:
    with localcontext(Context(prec=28, rounding=ROUND_HALF_EVEN)):
        return future - spot


def carry(
    spot: Decimal, future: Decimal, days: int, dividends: Decimal = Decimal(0)
) -> Decimal:
    if spot <= 0 or future <= 0 or type(days) is not int or days <= 0:
        raise ValueError("positive spot, future and days required")
    with localcontext(Context(prec=28, rounding=ROUND_HALF_EVEN)):
        return ((future + dividends) / spot - 1) * 360 / days


def fair_value(spot: Decimal, rate: Decimal, dividends: Decimal, days: int) -> Decimal:
    if spot <= 0 or type(days) is not int or days <= 0:
        raise ValueError("positive spot and days required")
    with localcontext(Context(prec=28, rounding=ROUND_HALF_EVEN)):
        return spot * (1 + rate * days / 360) - dividends


@fixed_decimal
def agreement(spot_return: Decimal, related_return: Decimal, minimum: Decimal) -> int:
    if minimum <= 0:
        raise ValueError("minimum move must be positive")
    if abs(spot_return) < minimum or abs(related_return) < minimum:
        return 2
    return 0 if (spot_return > 0) == (related_return > 0) else 1


def verified_expiration(
    bindings: FeatureBindings, symbol: str, day: dt.date, as_of_utc: int
) -> CrossResult:
    result = bindings.is_expiration(symbol, day, as_of_utc)
    if result.value is not True:
        return insufficient("EXPIRATION_UNVERIFIED")
    return CrossResult(status="OK", value=Decimal(1))


def observation_value(obs: AdmittedObservation) -> Decimal | None:
    body = obs.body
    if isinstance(body, IndexLevelObservation):
        if (
            obs.stream.record_type != "index-level"
            or body.record_id != obs.record_id
            or body.revision != obs.revision
            or body.canonical_symbol != obs.stream.canonical_symbol
        ):
            return None
        return body.level if body.level > 0 else None
    if isinstance(body, QuoteObservation):
        if (
            obs.stream.record_type != "quote"
            or body.record_id != obs.record_id
            or body.revision != obs.revision
            or body.canonical_symbol != obs.stream.canonical_symbol
            or body.bid <= 0
            or body.bid >= body.ask
        ):
            return None
        with localcontext(Context(prec=28, rounding=ROUND_HALF_EVEN)):
            return (body.bid + body.ask) / 2
    if isinstance(body, Bar):
        if (
            obs.stream.record_type != "bar"
            or body.bar_id != obs.record_id
            or body.source != obs.stream.source
            or body.available_time_utc != obs.available_time_utc
            or body.event_time_utc != obs.event_time_utc
            or body.sequence_number != obs.sequence_number
        ):
            return None
        return body.close.value if body.close.value > 0 else None
    return None


def cross_result(value: Decimal, gate: CrossResult) -> CrossResult:
    try:
        return CrossResult(
            status=gate.status,
            value=to_exact_decimal(float(value)),
            reason_codes=gate.reason_codes,
        )
    except (ValueError, OverflowError):
        return insufficient("NUMERIC_UNAVAILABLE")


def exchange_date(
    bindings: FeatureBindings, symbol: str, timestamp: int
) -> dt.date | None:
    calendar = bindings.calendar(symbol, timestamp).value
    if calendar is None:
        return None
    try:
        epoch = dt.datetime(1970, 1, 1, tzinfo=dt.UTC)
        return (
            (epoch + dt.timedelta(microseconds=timestamp // 1000))
            .astimezone(ZoneInfo(calendar.document.timezone))
            .date()
        )
    except (ValueError, OverflowError):
        return None


@fixed_decimal
def roll_carry(
    near: Decimal, far: Decimal, days: int, dividends_between: Decimal | None = None
) -> dict[str, CrossResult]:
    if near <= 0 or far <= 0 or type(days) is not int or days <= 0:
        return {
            name: insufficient("INVALID_ROLL_INPUT") for name in ("carry", "financing")
        }
    gate = CrossResult(status="OK", value=Decimal(1))
    result = {"carry": cross_result(carry(near, far, days), gate)}
    result["financing"] = (
        cross_result(carry(near, far, days, dividends_between), gate)
        if dividends_between is not None
        else insufficient("DIVIDENDS_UNAVAILABLE")
    )
    return result


class ContractEvidence(CeresBaseModel):
    """PROPOSAL: local dated-contract supplement; not a canonical value body."""

    schema_version: Literal["1.0.0"] = "1.0.0"
    source: str = Field(min_length=1)
    record_id: str = Field(min_length=1)
    expiration: dt.date
    available_time_utc: NanosecondTimestamp
    evidence_ref: str = Field(min_length=1)


class Dividend(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    ex_date: dt.date
    amount: ExactDecimal = Field(ge=0)


class DividendSchedule(CeresBaseModel):
    """Explicit complete coverage, including a known zero-dividend window."""

    schema_version: Literal["1.0.0"] = "1.0.0"
    canonical_symbol: Literal["SPX"] = "SPX"
    start_exclusive: dt.date
    end_inclusive: dt.date
    available_time_utc: NanosecondTimestamp
    fresh_until_utc: NanosecondTimestamp
    evidence_ref: str = Field(min_length=1)
    dividends: tuple[Dividend, ...]

    @model_validator(mode="after")
    def check_window(self) -> DividendSchedule:
        if self.start_exclusive >= self.end_inclusive:
            raise ValueError("dividend coverage must be positive")
        if self.fresh_until_utc < self.available_time_utc:
            raise ValueError("dividend freshness precedes availability")
        dates = [d.ex_date for d in self.dividends]
        if dates != sorted(set(dates)) or any(
            not self.start_exclusive < day <= self.end_inclusive for day in dates
        ):
            raise ValueError("dividends must be unique, sorted and within coverage")
        return self


class CrossConfig(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    sync_tolerance_ns: int = Field(strict=True, ge=0)
    agreement_bars: int = Field(strict=True, ge=1)
    min_abs_return: ExactDecimal = Field(gt=0)
    nontrading_weight: ExactDecimal = Field(default=Decimal(0), ge=0, le=1)
    rate_convention: Literal["ACT/360"] = "ACT/360"


class CrossInputs(CeresBaseModel):
    """Complete caller-folded logs at one explicit clock; no hidden state."""

    schema_version: Literal["1.0.0"] = "1.0.0"
    as_of_utc: NanosecondTimestamp
    config: CrossConfig
    observations: tuple[AdmittedObservation, ...]
    capabilities: tuple[StreamCapability, ...]
    watermarks: tuple[StreamWatermark, ...]
    contracts: tuple[ContractEvidence, ...] = ()
    dividends: DividendSchedule | None = None

    @model_validator(mode="after")
    def unique_inputs(self) -> CrossInputs:
        for items, keys in (
            (self.observations, [(o.stream, o.slot) for o in self.observations]),
            (self.capabilities, [c.stream for c in self.capabilities]),
            (self.watermarks, [w.stream for w in self.watermarks]),
            (self.contracts, [(c.source, c.record_id) for c in self.contracts]),
        ):
            if len(keys) != len(set(keys)):
                raise ValueError("duplicate input identity")
            if items:
                ordered = tuple(v for _, v in sorted(zip(keys, items, strict=True)))
                field = (
                    "observations"
                    if items is self.observations
                    else "capabilities"
                    if items is self.capabilities
                    else "watermarks"
                    if items is self.watermarks
                    else "contracts"
                )
                object.__setattr__(self, field, ordered)
        return self


class CrossFeatures(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    features: tuple[FeatureValue, ...]


class CrossEvidence(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    as_of_utc: NanosecondTimestamp
    observations: tuple[AdmittedObservation, ...]
    capabilities: tuple[StreamCapability, ...]
    watermarks: tuple[StreamWatermark, ...]
    contracts: tuple[ContractEvidence, ...]
    dividends: DividendSchedule | None
    config: CrossConfig
    registry_refs: tuple[str, ...]


def visible(inputs: CrossInputs, symbol: str, *, bars: bool = False):
    return tuple(
        sorted(
            (
                o
                for o in inputs.observations
                if o.stream.canonical_symbol == symbol
                and o.stream.record_type in {"index-level", "quote", "bar"}
                and (not bars or isinstance(o.body, Bar))
                and o.available_time_utc <= inputs.as_of_utc
                and o.event_time_utc <= inputs.as_of_utc
            ),
            key=lambda o: (o.event_time_utc, o.stream, o.slot, o.record_id),
        )
    )


def select_pair(
    inputs: CrossInputs, left: str, right: str, *, bars=False, bindings=None
):
    """Anchor the delayed stream, else the stream with the older latest event."""
    a, b = visible(inputs, left, bars=bars), visible(inputs, right, bars=bars)
    if bindings is not None:
        if left in {"ES", "VX"}:
            a = front_history(inputs, a, bindings)
        if right in {"ES", "VX"}:
            b = front_history(inputs, b, bindings)
    if not a or not b:
        return ()
    # Multiple sources or body kinds require the caller to select one stream.
    if len({o.stream for o in a}) != 1 or len({o.stream for o in b}) != 1:
        return ()
    caps = {c.stream: c for c in inputs.capabilities}
    if a[-1].stream not in caps or b[-1].stream not in caps:
        return ()
    delay_a = caps[a[-1].stream].declared_delay_ns
    delay_b = caps[b[-1].stream].declared_delay_ns
    anchor_a = delay_a > delay_b or (
        delay_a == delay_b and a[-1].event_time_utc <= b[-1].event_time_utc
    )
    anchor, candidates = (a[-1], b) if anchor_a else (b[-1], a)
    pair = synchronize(
        anchor,
        candidates,
        as_of_utc=inputs.as_of_utc,
        tolerance_ns=inputs.config.sync_tolerance_ns,
    )
    if pair is None:
        return ()
    return pair if anchor_a else (pair[1], pair[0])


def registry_gate(observations, bindings: FeatureBindings) -> CrossResult:
    for obs in observations:
        if obs.stream.record_type == "rate":
            continue
        symbol = obs.stream.canonical_symbol
        if bindings.instrument(symbol, obs.event_time_utc).value is None:
            return insufficient("REGISTRY_UNAVAILABLE")
        if isinstance(obs.body, Bar):
            if observation_value(obs) is None:
                return insufficient("INVALID_OBSERVATION")
            body = obs.body
            kind = bindings.session_at(symbol, body.start_time_utc).value
            if kind in {None, "closed", "unknown", "maintenance", "midday-halt"}:
                return insufficient("SESSION_UNAVAILABLE")
            bounds = _bounds(bindings, symbol, body.start_time_utc, kind)
            if (
                bounds is None
                or not bounds[0]
                <= body.start_time_utc
                < (body.end_time_utc)
                <= bounds[1]
            ):
                return insufficient("SESSION_STRADDLE_OR_UNKNOWN")
        elif bindings.session_at(symbol, obs.event_time_utc).value in {
            None,
            "closed",
            "unknown",
            "maintenance",
            "midday-halt",
        }:
            return insufficient("SESSION_UNAVAILABLE")
    return CrossResult(status="OK", value=Decimal(1))


def input_gate(inputs: CrossInputs, used, bindings: FeatureBindings) -> CrossResult:
    gate = usable(used, inputs.capabilities, inputs.as_of_utc)
    if gate.value is None:
        return gate
    marks = {w.stream: w for w in inputs.watermarks}
    reasons = set(gate.reason_codes)
    for stream in sorted({o.stream for o in used}):
        mark = marks.get(stream)
        if mark is None or mark.last_available_time_utc is None:
            return insufficient("WATERMARK_MISSING")
        if mark.last_available_time_utc > inputs.as_of_utc:
            return insufficient("WATERMARK_NOT_YET_AVAILABLE")
        stream_obs = [o for o in used if o.stream == stream]
        ordinary = [o for o in stream_obs if "correction" not in o.classifications]
        if any(o.slot >= mark.observation_count for o in stream_obs) or any(
            o.available_time_utc > mark.last_available_time_utc for o in ordinary
        ):
            return insufficient("WATERMARK_MISMATCH")
        if "INGEST_GAP" in mark.degraded_reasons or mark.missing_body_count:
            return CrossResult(status="SEQUENCE_GAP", reason_codes=("INGEST_GAP",))
        if mark.dropped_correction_count or mark.dropped_unadmitted_correction_count:
            return insufficient("CORRECTION_HISTORY_UNAVAILABLE")
        reasons.update(mark.degraded_reasons)
    registry = registry_gate(used, bindings)
    if registry.value is None:
        return registry
    if any(
        observation_value(o) is None for o in used if o.stream.record_type != "rate"
    ):
        return insufficient("INVALID_OBSERVATION")
    return CrossResult(
        status="DEGRADED" if reasons else "OK",
        value=Decimal(1),
        reason_codes=tuple(sorted(reasons)),
    )


def emit(inputs, bindings, name, result, used=(), *, contracts=(), dividends=None):
    used = tuple(sorted(used, key=lambda o: (o.stream, o.slot)))
    if not contracts:
        contracts = tuple(
            c
            for c in inputs.contracts
            if c.available_time_utc <= inputs.as_of_utc
            and any(
                (c.source, c.record_id) == (o.stream.source, o.record_id) for o in used
            )
        )
    streams = {o.stream for o in used}
    caps = tuple(c for c in inputs.capabilities if c.stream in streams)
    marks = tuple(w for w in inputs.watermarks if w.stream in streams)
    fresh = min(
        (
            max(o.event_time_utc for o in used if o.stream == c.stream)
            + c.declared_delay_ns
            + c.max_age_ns
            for c in caps
        ),
        default=None,
    )
    if contracts and fresh is not None:
        cutoffs = [
            bindings.last_trading_end_utc(
                o.stream.canonical_symbol, c.expiration, inputs.as_of_utc
            ).value
            for c in contracts
            for o in used
            if (c.source, c.record_id) == (o.stream.source, o.record_id)
        ]
        if all(c is not None for c in cutoffs):
            fresh = min([fresh, *cutoffs])
    if dividends is not None and fresh is not None:
        fresh = min(fresh, dividends.fresh_until_utc)
    refs = []
    for o in used:
        if o.stream.record_type == "rate":
            continue
        for resolved in (
            bindings.instrument(o.stream.canonical_symbol, o.event_time_utc),
            bindings.calendar(o.stream.canonical_symbol, o.event_time_utc),
        ):
            if resolved.value is not None:
                refs.append(model_sha256(resolved.value))
    calendar = bindings.calendar("SPX", inputs.as_of_utc).value
    if calendar is not None:
        refs.append(model_sha256(calendar))
    evidence = CrossEvidence(
        as_of_utc=inputs.as_of_utc,
        observations=used,
        capabilities=caps,
        watermarks=marks,
        contracts=tuple(contracts),
        dividends=dividends,
        config=inputs.config,
        registry_refs=tuple(sorted(set(refs))),
    )
    if result.value is not None and fresh is None:
        result = insufficient("FRESHNESS_UNAVAILABLE")
    return FeatureValue(
        name=name,
        status=result.status,
        value=result.value,
        reason_codes=result.reason_codes,
        newest_input_event_time_utc=max((o.event_time_utc for o in used), default=None),
        input_watermark_utc=max(
            [o.available_time_utc for o in used]
            + [c.available_time_utc for c in contracts]
            + ([dividends.available_time_utc] if dividends else []),
            default=None,
        ),
        fresh_until_utc=fresh,
        inputs_sha256=model_sha256(evidence),
    )


def contract_for(inputs, obs, bindings):
    found = [
        c
        for c in inputs.contracts
        if c.source == obs.stream.source
        and c.record_id == obs.record_id
        and c.available_time_utc <= inputs.as_of_utc
    ]
    if len(found) != 1:
        return None
    contract = found[0]
    if (
        verified_expiration(
            bindings, obs.stream.canonical_symbol, contract.expiration, inputs.as_of_utc
        ).value
        is None
    ):
        return None
    cutoff = bindings.last_trading_end_utc(
        obs.stream.canonical_symbol, contract.expiration, inputs.as_of_utc
    ).value
    if cutoff is None or obs.event_time_utc >= cutoff or inputs.as_of_utc >= cutoff:
        return None
    return contract


def front_history(inputs, observations, bindings):
    dated = [(o, contract_for(inputs, o, bindings)) for o in observations]
    verified = [(o, c) for o, c in dated if c is not None]
    if not verified:
        # An undated single ES stream can describe raw basis, never carry.
        return (
            observations
            if observations
            and observations[0].stream.canonical_symbol == "ES"
            and not any(
                c.source == o.stream.source
                and c.record_id == o.record_id
                and c.available_time_utc <= inputs.as_of_utc
                for c in inputs.contracts
                for o in observations
            )
            else ()
        )
    nearest = min(c.expiration for _, c in verified)
    return tuple(o for o, c in verified if c.expiration == nearest)


@fixed_decimal
def dividend_total(inputs, start, end):
    schedule = inputs.dividends
    if schedule is None or not (
        schedule.available_time_utc <= inputs.as_of_utc <= schedule.fresh_until_utc
        and schedule.start_exclusive <= start < end <= schedule.end_inclusive
    ):
        return None
    return sum(
        (d.amount for d in schedule.dividends if start < d.ex_date <= end), Decimal(0)
    )


@fixed_decimal
def return_pair(inputs, bindings, left, right):
    latest = select_pair(inputs, left, right, bars=True, bindings=bindings)
    if not latest:
        return insufficient("COMPLETED_BARS_UNAVAILABLE"), (), None, None
    histories = []
    for obs in latest:
        history = tuple(
            o
            for o in visible(inputs, obs.stream.canonical_symbol, bars=True)
            if o.stream == obs.stream and o.event_time_utc <= obs.event_time_utc
        )
        needed = inputs.config.agreement_bars + 1
        if len(history) < needed:
            return insufficient("WARM_UP"), (), None, None
        history = history[-needed:]
        if any(
            a.body.end_time_utc != b.body.start_time_utc or b.slot != a.slot + 1
            for a, b in zip(history, history[1:], strict=False)
        ):
            return insufficient("BAR_HISTORY_GAP"), history, None, None
        histories.append(history)
    if any(
        abs(a.body.end_time_utc - b.body.end_time_utc) > inputs.config.sync_tolerance_ns
        or abs(a.body.start_time_utc - b.body.start_time_utc)
        > inputs.config.sync_tolerance_ns
        for a, b in zip(*histories, strict=True)
    ):
        return insufficient("BAR_HISTORY_UNSYNCHRONIZED"), (), None, None
    caps = {c.stream: c for c in inputs.capabilities}
    a, b = latest
    delay_a = caps[a.stream].declared_delay_ns
    delay_b = caps[b.stream].declared_delay_ns
    anchor_a = delay_a > delay_b or (
        delay_a == delay_b and a.event_time_utc <= b.event_time_utc
    )
    for a, b in zip(*histories, strict=True):
        anchor, other = (a, b) if anchor_a else (b, a)
        if other.event_time_utc > anchor.event_time_utc or (
            a.body.end_time_utc - a.body.start_time_utc
            != b.body.end_time_utc - b.body.start_time_utc
        ):
            return insufficient("BAR_HISTORY_UNSYNCHRONIZED"), (), None, None
    used = histories[0] + histories[1]
    gate = input_gate(inputs, used, bindings)
    if gate.value is None:
        return gate, used, None, None
    returns = tuple(
        h[-1].body.close.value / h[0].body.close.value - 1 for h in histories
    )
    return gate, used, *returns


@fixed_decimal
def evaluate_cross_market(
    inputs: CrossInputs, bindings: FeatureBindings
) -> CrossFeatures:
    out = []
    pair = select_pair(inputs, "ES", "SPX", bindings=bindings)
    names = (
        "es_spx_raw_basis",
        "es_implied_carry_act360",
        "es_implied_financing",
        "es_fair_value",
        "es_richness",
    )
    gate = input_gate(inputs, pair, bindings)
    results = {
        n: gate if gate.value is None else insufficient("EXPIRATION_UNVERIFIED")
        for n in names
    }
    contract = contract_for(inputs, pair[0], bindings) if pair and gate.value else None
    rate_used = ()
    dividend_used = None
    if pair and gate.value is not None:
        future, spot = (observation_value(o) for o in pair)
        results[names[0]] = cross_result(basis(spot, future), gate)
        day = exchange_date(bindings, "SPX", pair[1].event_time_utc)
        if contract and day and (days := (contract.expiration - day).days) > 0:
            results[names[1]] = cross_result(carry(spot, future, days), gate)
            total = dividend_total(inputs, day, contract.expiration)
            results[names[2]] = insufficient("DIVIDENDS_UNAVAILABLE")
            results[names[3]] = results[names[4]] = insufficient(
                "RATE_OR_DIVIDENDS_UNAVAILABLE"
            )
            if total is not None:
                dividend_used = inputs.dividends
                results[names[2]] = cross_result(carry(spot, future, days, total), gate)
                rates = [
                    o
                    for o in inputs.observations
                    if isinstance(o.body, RateObservation)
                    and o.available_time_utc <= inputs.as_of_utc
                    and o.event_time_utc <= pair[1].event_time_utc
                ]
                if rates:
                    rate = max(
                        rates, key=lambda o: (o.event_time_utc, o.stream, o.slot)
                    )
                    rate_gate = input_gate(inputs, pair + (rate,), bindings)
                    if (
                        rate.body.convention != inputs.config.rate_convention
                        or rate.body.record_id != rate.record_id
                        or rate.body.revision != rate.revision
                        or rate.body.canonical_symbol != rate.stream.canonical_symbol
                        or rate.stream.record_type != "rate"
                    ):
                        rate_gate = insufficient(
                            "RATE_CONVENTION_OR_IDENTITY_UNSUPPORTED"
                        )
                    rate_used = (rate,)
                    if rate_gate.value is not None:
                        fv = fair_value(spot, rate.body.value, total, days)
                        results[names[3]] = cross_result(fv, rate_gate)
                        results[names[4]] = cross_result(future - fv, rate_gate)
                    else:
                        results[names[3]] = results[names[4]] = rate_gate
    for name in names:
        uses_div = name in names[2:]
        out.append(
            emit(
                inputs,
                bindings,
                "xmkt." + name,
                results[name],
                pair + (rate_used if name in names[3:] else ()),
                contracts=(contract,) if contract else (),
                dividends=dividend_used if uses_div else None,
            )
        )
    ratio_pair = select_pair(inputs, "SPX", "SPY")
    ratio_gate = input_gate(inputs, ratio_pair, bindings)
    ratio = ratio_gate
    if ratio_gate.value is not None:
        ratio = cross_result(
            observation_value(ratio_pair[0]) / observation_value(ratio_pair[1]),
            ratio_gate,
        )
    out.append(emit(inputs, bindings, "xmkt.spx_spy_ratio", ratio, ratio_pair))
    gate, used, a, b = return_pair(inputs, bindings, "SPX", "ES")
    result = (
        cross_result(Decimal(agreement(a, b, inputs.config.min_abs_return)), gate)
        if a is not None
        else gate
    )
    out.append(emit(inputs, bindings, "xmkt.es_spx_agreement", result, used))
    ladder = visible(inputs, "ES")
    dated = [(o, contract_for(inputs, o, bindings)) for o in ladder]
    # Latest observation per verified dated leg, with explicit near/far identity.
    legs = {}
    for o, c in dated:
        if c:
            legs[c.expiration] = (o, c)
    roll_pair, roll_contracts = (), ()
    roll_results = {
        n: insufficient("DATED_LADDER_UNAVAILABLE") for n in ("carry", "financing")
    }
    if len(legs) >= 2:
        near_day, far_day = sorted(legs)[:2]
        near, nc = legs[near_day]
        far, fc = legs[far_day]
        # Resynchronize each dated leg; never borrow a later leg observation.
        anchor = min((near, far), key=lambda o: (o.event_time_utc, o.record_id))
        other_day = far_day if anchor is near else near_day
        candidates = [o for o, c in dated if c and c.expiration == other_day]
        synced = synchronize(
            anchor,
            candidates,
            as_of_utc=inputs.as_of_utc,
            tolerance_ns=inputs.config.sync_tolerance_ns,
        )
        if synced:
            roll_pair = synced if anchor is near else (synced[1], synced[0])
            roll_contracts = tuple(contract_for(inputs, o, bindings) for o in roll_pair)
            roll_gate = input_gate(inputs, roll_pair, bindings)
            if roll_gate.value is not None:
                total = dividend_total(inputs, near_day, far_day)
                raw = roll_carry(
                    *(observation_value(o) for o in roll_pair),
                    (far_day - near_day).days,
                    total,
                )
                roll_results = {
                    n: cross_result(v.value, roll_gate) if v.value is not None else v
                    for n, v in raw.items()
                }
            else:
                roll_results = {n: roll_gate for n in roll_results}
    for name in ("carry", "financing"):
        out.append(
            emit(
                inputs,
                bindings,
                "xmkt.roll_implied_" + name,
                roll_results[name],
                roll_pair,
                contracts=roll_contracts,
                dividends=inputs.dividends
                if name == "financing" and roll_results[name].value is not None
                else None,
            )
        )
    return CrossFeatures(features=tuple(sorted(out, key=lambda f: f.name)))


@dataclass(frozen=True)
class CrossMarketNode:
    bindings: FeatureBindings
    node_id: str = "cross_market"
    dependencies: tuple[str, ...] = ("cross_inputs",)

    def evaluate(self, inputs: Mapping[str, CeresBaseModel]) -> CrossFeatures:
        value = inputs["cross_inputs"]
        if not isinstance(value, CrossInputs):
            raise FeatureIntegrityError("cross_inputs has an invalid model")
        return evaluate_cross_market(value, self.bindings)
