"""Synthetic boundary checks for the coherent Desk structural projection."""

import json
import shutil
from decimal import Decimal
from pathlib import Path

import pytest
from test_p2_features_price import STEP, at, bar, obs

from ceres_bridge.plan_evidence import PlanEvidenceRefusal, _desk_structure
from ceres_bridge.snapshot import compose_spx_state
from ceres_features.models import StreamKey
from ceres_registry import load_registry

KEY = StreamKey(source="synthetic", canonical_symbol="SPX", record_type="bar")


def entries(day="2026-12-15", prices=()):
    start = at(day, "09:30")
    candles = [(100, 102, 99, 101)] * 14 + list(prices)
    return tuple(
        obs(i, bar(i, start + i * STEP, prices=p, key=KEY), key=KEY)
        for i, p in enumerate(candles)
    )


def project(observations, clock, registry=None):
    seg, code = _desk_structure(observations, registry or load_registry(), clock)
    return compose_spx_state(
        bars=tuple(b.observation.body for b in seg.bars),
        segmented=seg,
        breakout_code=code,
        as_of_utc=clock,
        source_time_utc=clock,
        correlation_id="desk:synthetic",
        sentinel="GREEN",
    )


@pytest.mark.parametrize(
    ("prices", "expected"),
    [
        ([(100, 102, 99, 101)], 0),
        ([(100, 104, 99, 101)], 1),
        ([(101, 106, 100, 105)], 2),
        ([(101, 106, 100, 105), (102, 103, 99, 101)], 3),
    ],
)
def test_exact_breakout_codes_from_completed_prefix(prices, expected):
    data = entries(prices=prices)
    frame = project(data, data[-1].available_time_utc)
    assert frame.breakout_state == expected
    assert frame.levels.orb_high == Decimal(102)
    assert frame.levels.orb_low == Decimal(99)
    assert frame.levels.prior_day is None
    assert frame.levels.noise_upper is None


def test_insufficient_atr_staleness_and_future_pivots_do_not_create_break():
    data = entries(prices=[(100, 104, 99, 101)])
    assert project(data[:3], data[2].available_time_utc).breakout_state is None
    clock = data[-1].available_time_utc
    original = project(data, clock)
    future = entries(prices=[(100, 104, 99, 101), (101, 110, 99, 109)])[-1]
    assert project((*data, future), clock) == original
    stale = project(data, clock + STEP + 1)
    assert stale.breakout_state is None
    # ORB is a session reference, not a claim that the last price is fresh.
    assert stale.levels.orb_high == Decimal(102)


def test_orb_expires_at_registered_regular_close():
    day, close = "2026-12-15", "16:15"
    data = entries(day)
    end = at(day, close)
    assert project(data, end - 1).levels.orb_high == Decimal(102)
    with pytest.raises(PlanEvidenceRefusal, match="levels-unavailable"):
        project(data, end)
    with pytest.raises(PlanEvidenceRefusal, match="levels-unavailable"):
        project(data, at("2026-12-16", "10:00"))


def test_unresolved_real_early_close_refuses_and_synthetic_close_expires(tmp_path):
    day = "2026-11-27"
    data = entries(day)
    with pytest.raises(PlanEvidenceRefusal, match="levels-unavailable"):
        project(data, data[-1].available_time_utc)
    # Production intentionally has conflicting early-close evidence. Exercise a
    # definite short session only in an isolated synthetic registry copy.
    root = tmp_path / "registry"
    shutil.copytree(Path(__file__).parents[1] / "src/ceres_registry/data", root)
    path = root / "calendars/cboe-us-options.json"
    document = json.loads(path.read_text())
    exception = next(e for e in document["holidays"] if e["date"] == day)
    exception["rth"] = {
        "status": "verified",
        "fact_id": "synthetic.early-close",
        "windows": [
            {
                "start_date": day,
                "start_local": "09:30",
                "end_date": day,
                "end_local": "13:00",
            }
        ],
    }
    document["evidence_note"] = "Synthetic early-close clock; not provider evidence."
    path.write_text(json.dumps(document))
    registry = load_registry(root)
    end = at(day, "13:00")
    assert project(data, end - 1, registry).levels.orb_high == Decimal(102)
    with pytest.raises(PlanEvidenceRefusal, match="levels-unavailable"):
        project(data, end, registry)
