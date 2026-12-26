from decimal import Decimal

from test_p2_features_price import STEP, at, bar, days, obs, request

from ceres_bridge.protocol_v2 import SpxStateV2
from ceres_bridge.snapshot import compose_spx_state
from ceres_features.bindings import FeatureBindings
from ceres_features.desk_structure import committed_desk_structure
from ceres_features.price_structure import segment_bars
from ceres_registry import load_registry


def _segment(rows, clock=None):
    return segment_bars(request(rows, clock), FeatureBindings(load_registry()))


def _rows(day, prices):
    start = at(day, "09:30")
    return [
        obs(i, bar(i, start + i * STEP, prices=values))
        for i, values in enumerate(prices)
    ]


def test_opening_ranges_and_per_level_lifecycle_are_prefix_invariant():
    opening = (5000, 5010, 5000, 5004)
    observations = _rows(
        "2027-03-15",
        [opening] * 12
        + [
            (5005, 5014, 5004, 5013),
            (5005, 5014, 5004, 5013),
            (5013, 5014, 5010, 5012),
            (5012, 5013, 5008, 5009),
        ],
    )
    for size in [5, 6, 11, 12, 13, 14, 15, 16]:
        cut = observations[size - 1].available_time_utc
        prefix = committed_desk_structure(_segment(observations[:size], cut))
        extended = committed_desk_structure(_segment(observations, cut))
        assert prefix == extended
        assert (prefix.or30 is not None) == (size >= 6)
        assert (prefix.or60 is not None) == (size >= 12)
        if size >= 12:
            assert prefix.or60.meets_min_width
            assert prefix.or60.width_pct == Decimal("0.20")
            assert (
                prefix.or60.high_state
                == {
                    12: "untested",
                    13: "untested",
                    14: "broken",
                    15: "retest-held",
                    16: "invalidated",
                }[size]
            )
            assert prefix.or60.low_state == "untested"
    assert prefix.rsi14 is not None and 0 < prefix.rsi14 < 100


def test_missing_and_delayed_opening_bar_withhold_until_receipt():
    rows = _rows("2027-03-15", [(5000, 5009, 5000, 5004)] * 12)
    end = rows[-1].available_time_utc
    delayed = rows[-1].body.model_copy(update={"available_time_utc": end + 100})
    revised = rows[:-1] + [obs(11, delayed)]
    before = committed_desk_structure(_segment(revised, end))
    assert before.or30 is not None and not before.or30.meets_min_width
    assert before.or60 is None
    assert committed_desk_structure(_segment(revised, end + 100)).or60 is not None
    assert committed_desk_structure(_segment(rows[:4] + rows[5:], end)) is None


def test_latest_five_full_cash_sessions_and_prior_day_ohlc():
    session_days = days(6)
    rows = []
    for offset, day in enumerate(session_days):
        count = 78 if offset < 5 else 15
        price = 5000 + offset
        start = at(day, "09:30")
        for index in range(count):
            slot = len(rows)
            rows.append(obs(slot, bar(slot, start + STEP * index, prices=(price,) * 4)))
    seg = _segment(rows)
    result = committed_desk_structure(seg)
    assert result.prior_day.session_date == session_days[-2]
    assert result.prior_day.close == Decimal("5004")
    assert result.daily_sma5 == Decimal("5002")
    assert result.rsi14 == Decimal("50")
    assert committed_desk_structure(_segment(rows[1:])).daily_sma5 is None
    assert committed_desk_structure(_segment(rows[-93:])).prior_day.close == Decimal(
        "5004"
    )
    frame = compose_spx_state(
        bars=tuple(item.body for item in rows),
        as_of_utc=seg.as_of_utc,
        source_time_utc=seg.as_of_utc,
        correlation_id="corr:m1-desk",
        sentinel="GREEN",
        segmented=seg,
    )
    payload = SpxStateV2.from_v1(frame).model_dump(mode="json")
    assert payload["levels"]["desk"]["daily_sma5"] == "5002"
    assert payload["levels"]["desk"]["rsi14"] == "50"
    assert payload["levels"]["desk"]["bar_end_utc"] == str(rows[-1].body.end_time_utc)
