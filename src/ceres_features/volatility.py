"""Calendar-driven volatility helpers for WP-11f."""

from __future__ import annotations

import datetime as dt
import math
from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal

from ceres_contracts.contracts import CeresBaseModel
from ceres_features.bindings import FeatureBindings
from ceres_features.canonical import to_exact_decimal
from ceres_features.cross_market import (
    CrossFeatures,
    CrossInputs,
    CrossResult,
    contract_for,
    cross_result,
    emit,
    exchange_date,
    fixed_decimal,
    front_history,
    input_gate,
    insufficient,
    observation_value,
    return_pair,
    select_pair,
    synchronize,
    visible,
)
from ceres_features.models import FeatureIntegrityError, IndexLevelObservation


@fixed_decimal
def normalize_volatility(
    raw: Decimal,
    day: dt.date,
    horizon: int,
    weight: Decimal,
    bindings: FeatureBindings,
    as_of_utc: int,
) -> CrossResult:
    """Heuristic calendar normalization; not an exchange methodology."""
    if (
        not raw.is_finite()
        or not weight.is_finite()
        or raw <= 0
        or type(horizon) is not int
        or horizon <= 0
        or not Decimal(0) <= weight <= Decimal(1)
    ):
        return insufficient("INVALID_NORMALIZATION_INPUT")
    if exchange_date(bindings, "SPX", as_of_utc) != day:
        return insufficient("NORMALIZATION_DATE_MISMATCH")
    opened = 0
    for offset in range(1, horizon + 1):
        result = bindings.exchange_open(
            "SPX", day + dt.timedelta(days=offset), as_of_utc
        )
        if result.value is None:
            return insufficient("CALENDAR_UNAVAILABLE")
        opened += int(result.value)
    effective = float(Decimal(opened) + weight * (horizon - opened))
    if effective <= 0:
        return insufficient("NO_EFFECTIVE_DAYS")
    value = float(raw) * math.sqrt((horizon / 365) / (effective / 252))
    try:
        return CrossResult(status="OK", value=to_exact_decimal(value))
    except (ValueError, OverflowError):
        return insufficient("NUMERIC_UNAVAILABLE")


def constant_maturity_vol(
    sigma1: float, sigma2: float, minutes1: int, minutes2: int, target: int
) -> float:
    if (
        any(type(n) is not int for n in (minutes1, minutes2, target))
        or not all(math.isfinite(v) for v in (sigma1, sigma2))
        or not 0 < minutes1 <= target <= minutes2
        or minutes1 == minutes2
        or min(sigma1, sigma2) < 0
    ):
        raise ValueError("invalid bracketing maturities")
    n365 = 365 * 24 * 60
    t1, t2 = minutes1 / n365, minutes2 / n365
    variance = (
        (
            t1 * sigma1**2 * (minutes2 - target) / (minutes2 - minutes1)
            + t2 * sigma2**2 * (target - minutes1) / (minutes2 - minutes1)
        )
        * n365
        / target
    )
    return math.sqrt(variance)


@fixed_decimal
def volatility_ratio(numerator: CrossResult, denominator: CrossResult) -> CrossResult:
    if numerator.value is None:
        return numerator
    if denominator.value is None:
        return denominator
    if denominator.value <= 0:
        return insufficient("ZERO_DENOMINATOR")
    reasons = tuple(sorted(set(numerator.reason_codes + denominator.reason_codes)))
    gate = CrossResult(
        status="DEGRADED" if reasons else "OK", value=Decimal(1), reason_codes=reasons
    )
    return cross_result(numerator.value / denominator.value, gate)


def _latest_index_level(inputs: CrossInputs, symbol: str):
    levels = tuple(
        obs
        for obs in visible(inputs, symbol)
        if isinstance(obs.body, IndexLevelObservation)
    )
    return levels[-1] if len({obs.stream for obs in levels}) == 1 else None


@fixed_decimal
def evaluate_volatility(
    inputs: CrossInputs, bindings: FeatureBindings
) -> CrossFeatures:
    out = []
    for symbol, name, horizon in (
        ("VIX9D", "vol.vix9d_norm", 9),
        ("VIX", "vol.vix_norm", 30),
    ):
        history = visible(inputs, symbol)
        used = history[-1:] if len({o.stream for o in history}) == 1 else ()
        gate = input_gate(inputs, used, bindings)
        result = gate
        if gate.value is not None:
            # Horizons start strictly after the injected as-of exchange date.
            day = exchange_date(bindings, "SPX", inputs.as_of_utc)
            if day is None:
                result = insufficient("CALENDAR_UNAVAILABLE")
            else:
                raw = normalize_volatility(
                    observation_value(used[0]),
                    day,
                    horizon,
                    inputs.config.nontrading_weight,
                    bindings,
                    inputs.as_of_utc,
                )
                result = cross_result(raw.value, gate) if raw.value is not None else raw
        out.append(emit(inputs, bindings, name, result, used))
    pair = select_pair(inputs, "VIX9D", "VIX")
    gate = input_gate(inputs, pair, bindings)
    ratio = gate
    if gate.value is not None:
        values = []
        for obs, horizon in zip(pair, (9, 30), strict=True):
            day = exchange_date(bindings, "SPX", inputs.as_of_utc)
            values.append(
                normalize_volatility(
                    observation_value(obs),
                    day,
                    horizon,
                    inputs.config.nontrading_weight,
                    bindings,
                    inputs.as_of_utc,
                )
                if day
                else insufficient("CALENDAR_UNAVAILABLE")
            )
        ratio = volatility_ratio(*values)
        if ratio.value is not None:
            ratio = cross_result(ratio.value, gate)
    out.append(emit(inputs, bindings, "vol.vix9d_vix_ratio_norm", ratio, pair))
    latest_vix = _latest_index_level(inputs, "VIX")
    for symbol, name in (
        ("VIX1D", "vol.vix1d_vix_ratio"),
        ("VIX9D", "vol.vix9d_vix_ratio"),
    ):
        latest_other = _latest_index_level(inputs, symbol)
        pair = (
            (latest_other, latest_vix)
            if latest_other is not None and latest_vix is not None
            else ()
        )
        gate = input_gate(inputs, pair, bindings)
        ratio = gate
        if gate.value is not None:
            left, right = pair
            if (
                abs(left.event_time_utc - right.event_time_utc)
                > inputs.config.sync_tolerance_ns
            ):
                ratio = insufficient("INDEX_LEVELS_OUT_OF_SYNC")
            else:
                ratio = cross_result(
                    observation_value(left) / observation_value(right), gate
                )
        out.append(emit(inputs, bindings, name, ratio, pair))
    pair = select_pair(inputs, "VIX3M", "VIX")
    gate = input_gate(inputs, pair, bindings)
    ratio = (
        cross_result(observation_value(pair[0]) / observation_value(pair[1]), gate)
        if gate.value is not None
        else gate
    )
    out.append(emit(inputs, bindings, "vol.vix3m_vix_ratio", ratio, pair))
    # VX is explicitly the anchor for VX1 context, regardless of relative delays.
    vx = front_history(inputs, visible(inputs, "VX"), bindings)
    pair = ()
    if vx and len({o.stream for o in vx}) == 1:
        pair = (
            synchronize(
                vx[-1],
                visible(inputs, "VIX"),
                as_of_utc=inputs.as_of_utc,
                tolerance_ns=inputs.config.sync_tolerance_ns,
            )
            or ()
        )
    gate = input_gate(inputs, pair, bindings)
    basis_result = roll = gate
    contract = None
    if gate.value is not None:
        raw = observation_value(pair[0]) - observation_value(pair[1])
        basis_result = cross_result(raw, gate)
        contract = contract_for(inputs, pair[0], bindings)
        day = exchange_date(bindings, "VX", pair[0].event_time_utc)
        roll = insufficient("SETTLEMENT_UNVERIFIED")
        if contract and day and contract.expiration > day:
            count = 0
            for offset in range(1, (contract.expiration - day).days + 1):
                flag = bindings.exchange_open(
                    "SPX", day + dt.timedelta(days=offset), inputs.as_of_utc
                )
                if flag.value is None:
                    count = 0
                    break
                count += int(flag.value)
            if count:
                reasons = tuple(
                    sorted(set(gate.reason_codes + ("CBOE_CALENDAR_PROXY",)))
                )
                roll = CrossResult(
                    status="DEGRADED",
                    value=to_exact_decimal(float(raw / count)),
                    reason_codes=reasons,
                )
            else:
                roll = insufficient("CALENDAR_UNAVAILABLE")
    out.append(
        emit(
            inputs,
            bindings,
            "vol.vx1_minus_vix",
            basis_result,
            pair,
            contracts=(contract,) if contract else (),
        )
    )
    out.append(
        emit(
            inputs,
            bindings,
            "vol.vx1_daily_roll",
            roll,
            pair,
            contracts=(contract,) if contract else (),
        )
    )
    gate, used, spot_return, vol_return = return_pair(inputs, bindings, "SPX", "VIX")
    result = (
        cross_result(Decimal(int(spot_return > 0 and vol_return > 0)), gate)
        if spot_return is not None
        else gate
    )
    out.append(emit(inputs, bindings, "vol.spot_up_vol_up", result, used))
    return CrossFeatures(features=tuple(sorted(out, key=lambda f: f.name)))


@dataclass(frozen=True)
class VolatilityNode:
    bindings: FeatureBindings
    node_id: str = "volatility"
    dependencies: tuple[str, ...] = ("cross_inputs",)

    def evaluate(self, inputs: Mapping[str, CeresBaseModel]) -> CrossFeatures:
        value = inputs["cross_inputs"]
        if not isinstance(value, CrossInputs):
            raise FeatureIntegrityError("cross_inputs has an invalid model")
        return evaluate_volatility(value, self.bindings)
