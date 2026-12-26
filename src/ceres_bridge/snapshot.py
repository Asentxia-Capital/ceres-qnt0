"""Assemble one SPX frame from the tested feature functions."""

from __future__ import annotations

import hashlib
from collections.abc import Sequence
from decimal import Decimal

from ceres_contracts.contracts import Bar
from ceres_features.bindings import FeatureBindings
from ceres_features.desk_structure import committed_desk_structure
from ceres_features.microstructure import FlowFeatures, FlowInputs, evaluate_flow
from ceres_features.models import FeatureValue
from ceres_features.ood import BarPoint, NoveltyConfig, evaluate_novelty
from ceres_features.price_structure import (
    SegmentedBars,
    SessionOHLC,
    breakout_states,
    confirmed_swings,
    orb_noise_area,
)
from ceres_features.state_engine import MarketState
from ceres_replay.models import canonical_payload_bytes

from .models import PriceOrigin, SentinelName, SpxLevels, SpxStateFrame

_BREAKOUT = {0, 1, 2, 3}


def prior_session_ohlc(segmented: SegmentedBars) -> SessionOHLC | None:
    """Prior session OHLC from segmented bars, or None.

    The previous close is the close of the session before that one. A single
    prior session has no previous close, so this returns None instead of
    inventing one.
    """
    selected = [
        bar for bar in segmented.bars if bar.session == segmented.config.session_kind
    ]
    groups: dict[str, list] = {}
    for bar in selected:
        groups.setdefault(bar.session_date, []).append(bar)
    dates = [day for day in groups if day != segmented.current_date]
    if len(dates) < 2:
        return None
    prior_date = dates[-1]
    previous = groups[dates[-2]][-1].observation.body.close.value
    bodies = [bar.observation.body for bar in groups[prior_date]]
    return SessionOHLC(
        open=bodies[0].open.value,
        high=max(body.high.value for body in bodies),
        low=min(body.low.value for body in bodies),
        close=bodies[-1].close.value,
        previous_close=previous,
    )


def _level_value(features: tuple[FeatureValue, ...], name: str) -> Decimal | None:
    for feature in features:
        if feature.name == name:
            return feature.value
    return None


def _levels(segmented: SegmentedBars | None) -> SpxLevels:
    if segmented is None:
        return SpxLevels()
    opening = orb_noise_area(segmented).features
    return SpxLevels(
        orb_high=_level_value(opening, "price.orb_high"),
        orb_low=_level_value(opening, "price.orb_low"),
        orb_width=_level_value(opening, "price.orb_width"),
        noise_upper=_level_value(opening, "price.noise_upper"),
        noise_lower=_level_value(opening, "price.noise_lower"),
        prior_day=prior_session_ohlc(segmented),
        desk=committed_desk_structure(segmented),
    )


def _breakout(
    bars: Sequence[Bar],
    levels: Sequence[Sequence[tuple[str, Decimal, int]]] | None,
    atr_by_bar: Sequence[Decimal | None] | None,
    buffer: Decimal,
    reclaim_bars: int,
) -> int | None:
    if not bars or levels is None or atr_by_bar is None:
        return None
    if len(levels) != len(bars) or len(atr_by_bar) != len(bars):
        raise ValueError("breakout inputs must align with bars")
    codes = breakout_states(bars, levels, atr_by_bar, buffer, reclaim_bars)
    code = codes[-1] if codes else None
    if code is not None and code not in _BREAKOUT:
        raise ValueError("breakout code is outside 0..3")
    return code


def compose_spx_state(
    *,
    bars: Sequence[Bar] = (),
    as_of_utc: int,
    source_time_utc: int,
    correlation_id: str,
    sentinel: SentinelName,
    segmented: SegmentedBars | None = None,
    breakout_levels: Sequence[Sequence[tuple[str, Decimal, int]]] | None = None,
    breakout_code: int | None = None,
    atr_by_bar: Sequence[Decimal | None] | None = None,
    buffer: Decimal = Decimal("0"),
    reclaim_bars: int = 3,
    swing_left: int = 2,
    swing_right: int = 2,
    flow_inputs: FlowInputs | None = None,
    bindings: FeatureBindings | None = None,
    flow: FlowFeatures | None = None,
    novelty_points: Sequence[BarPoint] = (),
    novelty_config: NoveltyConfig | None = None,
    market_state: MarketState | None = None,
    spx_price: Decimal | None = None,
    price_origin: PriceOrigin | None = None,
) -> SpxStateFrame:
    """Build one typed frame. Numbers come from the feature functions."""
    swings = confirmed_swings(bars, swing_left, swing_right) if bars else ()
    levels = _levels(segmented).model_copy(update={"swings": swings})
    code = _breakout(bars, breakout_levels, atr_by_bar, buffer, reclaim_bars)
    if breakout_code is not None:
        if breakout_levels is not None or breakout_code not in _BREAKOUT:
            raise ValueError("ambiguous or invalid breakout code")
        code = breakout_code
    if flow_inputs is not None:
        if bindings is None:
            raise ValueError("flow inputs require feature bindings")
        flow = evaluate_flow(flow_inputs, bindings)
    novelty = evaluate_novelty(novelty_points, novelty_config or NoveltyConfig())
    if spx_price is None and bars:
        spx_price = bars[-1].close.value
        origin: PriceOrigin = "completed-bar"
    elif spx_price is None:
        origin = "unavailable"
    else:
        origin = price_origin or "live-alerting-only"
    if price_origin is not None and spx_price is not None:
        origin = price_origin
    draft = {
        "schema_version": "1.0.0",
        "as_of_utc": as_of_utc,
        "source_time_utc": source_time_utc,
        "correlation_id": correlation_id,
        "spx_price": None if spx_price is None else format(spx_price, "f"),
        "price_origin": origin,
        "levels": levels.model_dump(mode="json"),
        "market_state": None
        if market_state is None
        else market_state.model_dump(mode="json"),
        "breakout_state": code,
        "flow": None if flow is None else flow.model_dump(mode="json"),
        "novelty": novelty.model_dump(mode="json"),
        "ood_novelty": novelty.status == "OOD_ABSTAIN",
        "sentinel": sentinel,
    }
    digest = hashlib.sha256(canonical_payload_bytes(draft)).hexdigest()
    draft["frame_id"] = f"spx-frame:{digest}"
    return SpxStateFrame.model_validate(draft)
