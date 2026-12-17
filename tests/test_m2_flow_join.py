"""Price and flow agreement. Synthetic alerts only."""

from __future__ import annotations

import datetime as dt
import os
import subprocess
import sys
from decimal import Decimal
from functools import lru_cache
from pathlib import Path

import pytest

_SRC = Path(__file__).resolve().parents[1] / "src"
if str(_SRC) not in sys.path:
    sys.path.append(str(_SRC))

import test_m1_daily_movers as price  # noqa: E402

from ceres_ranking import (  # noqa: E402
    FLOW_FEATURE_SPECS,
    RankingError,
    join_price_and_flow,
    load_ranking_config,
    rank_daily_movers,
)
from ceres_registry import load_registry  # noqa: E402

_AS_OF = price._as_of(dt.date(2027, 3, 2))
_FIRST = dt.date(2026, 12, 15)
_NS = 1_000_000_000


def _sessions(symbol: str):
    return price._sessions(symbol, _AS_OF, _FIRST)


def _rising(symbol: str, step: str, *, last_volume: int | None = None):
    bars = price._series(symbol, _sessions(symbol), start="400", step=step)
    if last_volume is None:
        return bars
    board = _boards()[symbol]
    index = next(i for i, bar in enumerate(bars) if bar.session_date == board)
    bars[index] = bars[index].model_copy(update={"volume": Decimal(last_volume)})
    return bars


def _falling(symbol: str):
    return price._series(symbol, _sessions(symbol), start="400", step="-1")


@lru_cache(maxsize=1)
def _boards() -> dict[str, dt.date]:
    snapshot = rank_daily_movers(
        [*_rising("SPY", "1"), *_rising("QQQ", "1")],
        registry=load_registry(),
        as_of_utc=_AS_OF,
        correlation_id="board",
    )
    return {
        row.canonical_symbol: row.session_date
        for row in snapshot.rows
        if row.session_date is not None
    }


def _copy_prior_bar(symbol: str):
    """Repeat the prior print. A sudden zero return is out of distribution."""
    bars = _rising(symbol, "1")
    index = _board_index(bars, symbol)
    prior = bars[index - 1]
    bars[index] = bars[index].model_copy(
        update={
            "open": prior.open,
            "high": prior.high,
            "low": prior.low,
            "close": prior.close,
        }
    )
    return bars


def _board_index(bars, symbol: str) -> int:
    board = _boards()[symbol]
    return next(i for i, bar in enumerate(bars) if bar.session_date == board)


def _wick(symbol: str, step: str):
    """Pull the ranked low through the prior low so the trend is mixed."""
    bars = _rising(symbol, step)
    index = _board_index(bars, symbol)
    prior = bars[index - 1]
    bars[index] = bars[index].model_copy(update={"low": prior.low - Decimal("1")})
    return bars


def _wide(symbol: str, step: str):
    """Keep an up trend and stretch the ranked range so move versus ATR grows."""
    bars = _rising(symbol, step)
    index = _board_index(bars, symbol)
    prior = bars[index - 1]
    board = bars[index]
    bars[index] = board.model_copy(
        update={"high": board.high + Decimal("20"), "low": prior.low + Decimal("0.01")}
    )
    return bars


def _iso(ns: int) -> str:
    seconds, rem = divmod(ns, _NS)
    stamp = dt.datetime.fromtimestamp(seconds, tz=dt.UTC)
    text = stamp.strftime("%Y-%m-%dT%H:%M:%S")
    if rem:
        text += "." + f"{rem:09d}".rstrip("0")
    return text + "Z"


def _mid(symbol: str) -> str:
    registry = load_registry()
    start, end = registry.rth_bounds_utc(symbol, _boards()[symbol], _AS_OF)
    assert start is not None
    return _iso(start + (end - start) // 2)


def _alert(
    ticker: str,
    created: str,
    *,
    right: str = "call",
    ask: str = "30",
    bid: str = "10",
    chain: str = "SYNTHETIC",
) -> dict[str, object]:
    return {
        "ticker": ticker,
        "type": right,
        "option_chain": chain,
        "created_at": created,
        "has_multileg": False,
        "total_ask_side_prem": ask,
        "total_bid_side_prem": bid,
    }


def _enabled():
    return load_ranking_config().model_copy(update={"flow_enabled": True})


def _assert_published_rows_are_delayed(snapshot) -> None:
    """A published join is delayed end-of-day evidence, never an active row."""
    for row in snapshot.rows:
        assert row.tradability != "active"
        assert row.precedence_code != "ACTIVE"
        if row.tradability == "abstain":
            assert row.rank is None
            continue
        assert row.tradability == "degraded"
        assert row.precedence_code == "DEGRADED"
        assert "DELAYED_SOURCE" in row.reason_codes
        assert row.rank is not None


def _join(spy, qqq, alerts, **kwargs):
    snapshot = join_price_and_flow(
        [*spy, *qqq],
        registry=load_registry(),
        as_of_utc=_AS_OF,
        correlation_id="correlation-m2",
        flow_alerts=alerts,
        **kwargs,
    )
    _assert_published_rows_are_delayed(snapshot)
    return snapshot


def _rows(snapshot):
    return {row.ticker: row for row in snapshot.rows}


def canonical_join_bytes() -> bytes:
    snapshot = _join(
        _rising("SPY", "1"),
        _rising("QQQ", "0.10"),
        [_alert("SPY", _mid("SPY")), _alert("QQQ", _mid("QQQ"), right="put")],
        flow_admitted=True,
        flow_availability_delay_ns=0,
        config=_enabled(),
    )
    return snapshot.model_dump_json().encode()


def test_flow_defaults_are_off() -> None:
    config = load_ranking_config()
    assert config.flow_enabled is False
    assert config.include_outside_universe is False
    text = " ".join(spec.missing_data_behavior.lower() for spec in FLOW_FEATURE_SPECS)
    assert "not" in text


def test_disabled_flow_keeps_the_price_ranking_and_marks_it_degraded() -> None:
    records = [*_rising("SPY", "1"), *_rising("QQQ", "0.10")]
    priced = rank_daily_movers(
        records,
        registry=load_registry(),
        as_of_utc=_AS_OF,
        correlation_id="correlation-m2",
    )
    joined = join_price_and_flow(
        records,
        registry=load_registry(),
        as_of_utc=_AS_OF,
        correlation_id="correlation-m2",
        flow_alerts=[_alert("SPY", _mid("SPY"))],
    )
    _assert_published_rows_are_delayed(joined)
    assert {row.canonical_symbol for row in priced.rows} == {"QQQ", "SPY"}
    for priced_row in priced.rows:
        row = _rows(joined)[priced_row.canonical_symbol]
        assert priced_row.tradability == "active"
        assert row.tradability == "degraded"
        assert row.precedence_code == "DEGRADED"
        assert row.flow_direction == "no-view"
        assert row.flow_counts is None
        assert "FLOW_DISABLED" in row.reason_codes
        assert "DELAYED_SOURCE" in row.reason_codes
        assert row.agreement == "price-only"
        assert row.price_direction == "up"
        assert row.session_return == priced_row.session_return
        assert row.move_atr == priced_row.move_vs_atr
        assert row.rel_volume == priced_row.relative_volume
        assert row.trend_state == priced_row.trend_state
        assert row.rank is not None


def test_agreement_confirmed_up_and_down() -> None:
    joined = _join(
        _falling("SPY"),
        _rising("QQQ", "1"),
        [
            _alert("SPY", _mid("SPY"), right="put", chain="PUT"),
            _alert("QQQ", _mid("QQQ"), chain="CALL"),
        ],
        flow_admitted=True,
        flow_availability_delay_ns=0,
        config=_enabled(),
    )
    rows = _rows(joined)
    assert rows["QQQ"].agreement == "confirmed"
    assert rows["QQQ"].price_direction == "up"
    assert rows["QQQ"].flow_direction == "up"
    assert rows["QQQ"].tradability == "degraded"
    assert rows["QQQ"].precedence_code == "DEGRADED"
    assert rows["QQQ"].reason_codes == ("DELAYED_SOURCE",)
    assert rows["SPY"].agreement == "confirmed"
    assert rows["SPY"].price_direction == "down"
    assert rows["SPY"].flow_direction == "down"
    assert rows["SPY"].flow_counts is not None
    assert rows["SPY"].flow_counts.bearish_count == 1


def test_agreement_price_only_flow_only_conflict_and_none() -> None:
    joined = _join(
        _rising("SPY", "1"),
        _wick("QQQ", "1"),
        [_alert("QQQ", _mid("QQQ"), chain="CALL")],
        flow_admitted=True,
        flow_availability_delay_ns=0,
        config=_enabled(),
    )
    rows = _rows(joined)
    assert rows["SPY"].agreement == "price-only"
    assert rows["SPY"].flow_direction == "no-view"
    assert "FLOW_INSUFFICIENT" in rows["SPY"].reason_codes
    assert rows["SPY"].tradability == "degraded"
    assert rows["QQQ"].agreement == "flow-only"
    assert rows["QQQ"].price_direction == "flat"
    assert rows["QQQ"].trend_state == "mixed"
    assert rows["QQQ"].flow_direction == "up"
    assert rows["QQQ"].tradability == "degraded"
    assert rows["QQQ"].precedence_code == "DEGRADED"
    assert rows["QQQ"].reason_codes == ("DELAYED_SOURCE",)

    conflict = _join(
        _rising("SPY", "1"),
        _rising("QQQ", "1"),
        [_alert("SPY", _mid("SPY"), right="put", chain="PUT")],
        flow_admitted=True,
        flow_availability_delay_ns=0,
        config=_enabled(),
    )
    rows = _rows(conflict)
    assert rows["SPY"].agreement == "conflict"
    assert rows["SPY"].reason_codes == ("CONFLICT", "DELAYED_SOURCE")
    assert rows["SPY"].tradability == "degraded"
    assert rows["SPY"].precedence_code == "DEGRADED"
    assert rows["SPY"].rank is not None
    assert {row.ticker for row in conflict.rows} == {"QQQ", "SPY"}

    flat = _join(
        _wick("SPY", "1"),
        _wick("QQQ", "1"),
        [],
        flow_admitted=True,
        flow_availability_delay_ns=0,
        config=_enabled(),
    )
    assert {row.agreement for row in flat.rows} == {"none"}
    assert {row.price_direction for row in flat.rows} == {"flat"}
    assert {row.flow_direction for row in flat.rows} == {"no-view"}
    for row in flat.rows:
        assert "FLOW_INSUFFICIENT" in row.reason_codes
        assert row.tradability == "degraded"
        assert row.rank is not None

    paused = _join(
        _copy_prior_bar("SPY"),
        _rising("QQQ", "1"),
        [_alert("SPY", _mid("SPY"), chain="CALL")],
        flow_admitted=True,
        flow_availability_delay_ns=0,
        config=_enabled(),
    )
    spy = _rows(paused)["SPY"]
    assert "OUT_OF_DISTRIBUTION" in spy.reason_codes
    assert spy.rank is None
    assert spy.tradability == "abstain"
    assert spy.ticker == "SPY"


def test_rank_tiers_ignore_move_size() -> None:
    confirmed = _join(
        _rising("SPY", "1"),
        _wide("QQQ", "1"),
        [_alert("SPY", _mid("SPY"))],
        flow_admitted=True,
        flow_availability_delay_ns=0,
        config=_enabled(),
    )
    rows = _rows(confirmed)
    assert rows["SPY"].agreement == "confirmed"
    assert rows["QQQ"].agreement == "price-only"
    assert abs(rows["QQQ"].move_atr) > abs(rows["SPY"].move_atr)
    assert rows["SPY"].rank == 1
    assert rows["QQQ"].rank == 2

    conflict = _join(
        _rising("SPY", "1"),
        _wide("QQQ", "1"),
        [_alert("QQQ", _mid("QQQ"), right="put", chain="PUT")],
        flow_admitted=True,
        flow_availability_delay_ns=0,
        config=_enabled(),
    )
    rows = _rows(conflict)
    assert rows["SPY"].agreement == "price-only"
    assert rows["QQQ"].agreement == "conflict"
    assert abs(rows["QQQ"].move_atr) > abs(rows["SPY"].move_atr)
    assert rows["SPY"].rank == 1

    shared = _join(
        _rising("SPY", "1"),
        _wick("QQQ", "1"),
        [
            _alert("SPY", _mid("SPY"), right="put", chain="PUT"),
            _alert("QQQ", _mid("QQQ"), chain="CALL"),
        ],
        flow_admitted=True,
        flow_availability_delay_ns=0,
        config=_enabled(),
    )
    rows = _rows(shared)
    assert rows["SPY"].agreement == "conflict"
    assert rows["QQQ"].agreement == "flow-only"
    assert rows["QQQ"].price_direction == "flat"
    assert rows["QQQ"].trend_state == "mixed"
    assert abs(rows["QQQ"].move_atr) > abs(rows["SPY"].move_atr)
    assert rows["QQQ"].rank == 1
    assert rows["SPY"].rank == 2


def test_ties_break_on_relative_volume_then_ticker() -> None:
    by_volume = _join(
        _rising("SPY", "1", last_volume=8000),
        _rising("QQQ", "1", last_volume=1000),
        None,
    )
    rows = _rows(by_volume)
    assert rows["SPY"].move_atr == rows["QQQ"].move_atr
    assert rows["SPY"].rel_volume > rows["QQQ"].rel_volume
    assert rows["SPY"].rank == 1

    by_ticker = _join(_rising("SPY", "1"), _rising("QQQ", "1"), None)
    rows = _rows(by_ticker)
    assert rows["SPY"].move_atr == rows["QQQ"].move_atr
    assert rows["SPY"].rel_volume == rows["QQQ"].rel_volume
    assert rows["QQQ"].rank == 1
    assert rows["SPY"].rank == 2


def test_future_and_out_of_window_alerts_do_not_vote() -> None:
    future = _iso(_AS_OF + 3_600 * _NS)
    start, _end = load_registry().rth_bounds_utc("SPY", _boards()["SPY"], _AS_OF)
    early = _iso(start - _NS)
    lookahead = _join(
        _rising("SPY", "1"),
        _rising("QQQ", "1"),
        [
            _alert("SPY", _mid("SPY"), chain="NOW"),
            _alert("SPY", future, right="put", chain="LATER"),
        ],
        flow_admitted=True,
        flow_availability_delay_ns=0,
        config=_enabled(),
    )
    spy = _rows(lookahead)["SPY"]
    assert spy.flow_direction == "up"
    assert spy.agreement == "confirmed"
    assert spy.flow_counts is not None
    assert spy.flow_counts.bullish_count == 1
    assert spy.flow_counts.bearish_count == 0
    assert spy.flow_counts.excluded_after_as_of_count >= 1

    window = _join(
        _rising("SPY", "1"),
        _rising("QQQ", "1"),
        [
            _alert("SPY", early, chain="EARLY"),
            _alert("SPY", _mid("SPY"), right="put", chain="NOW"),
        ],
        flow_admitted=True,
        flow_availability_delay_ns=0,
        config=_enabled(),
    )
    spy = _rows(window)["SPY"]
    assert spy.flow_direction == "down"
    assert spy.flow_counts is not None
    assert spy.flow_counts.bullish_count == 0
    assert spy.flow_counts.excluded_window_count >= 1

    held = _join(
        _rising("SPY", "1"),
        _rising("QQQ", "1"),
        [_alert("SPY", _mid("SPY"))],
        flow_admitted=True,
        flow_availability_delay_ns=_AS_OF,
        config=_enabled(),
    )
    spy = _rows(held)["SPY"]
    assert spy.flow_direction == "no-view"
    assert "FLOW_INSUFFICIENT" in spy.reason_codes
    assert spy.flow_counts is not None
    assert spy.flow_counts.bullish_count == 0
    assert spy.flow_counts.excluded_after_as_of_count >= 1
    assert spy.tradability == "degraded"


def test_malformed_mixed_unclassified_and_insufficient_are_no_view() -> None:
    heavy = _join(
        _rising("SPY", "1"),
        _rising("QQQ", "1"),
        [
            _alert("SPY", "not-a-time", chain="BAD"),
            _alert("SPY", "also-bad", chain="WORSE"),
            _alert("SPY", _mid("SPY"), chain="GOOD"),
        ],
        flow_admitted=True,
        flow_availability_delay_ns=0,
        config=_enabled(),
    )
    spy = _rows(heavy)["SPY"]
    assert spy.flow_direction == "no-view"
    assert "FLOW_MALFORMED_HEAVY" in spy.reason_codes
    assert spy.tradability == "degraded"
    assert spy.agreement == "price-only"
    assert spy.session_return is not None
    assert spy.flow_counts is not None
    assert spy.flow_counts.malformed_count >= 2
    assert spy.flow_counts.bullish_count == 1

    voted = _join(
        _rising("SPY", "1"),
        _rising("QQQ", "1"),
        [
            _alert("SPY", "not-a-time", chain="BAD"),
            _alert("SPY", _mid("SPY"), chain="ONE"),
            _alert("SPY", _mid("SPY"), ask="31", chain="TWO"),
        ],
        flow_admitted=True,
        flow_availability_delay_ns=0,
        config=_enabled(),
    )
    spy = _rows(voted)["SPY"]
    assert spy.flow_direction == "up"
    assert spy.flow_counts is not None
    assert spy.flow_counts.bullish_count == 2
    assert spy.flow_counts.malformed_count == 1

    mixed = _join(
        _rising("SPY", "1"),
        _rising("QQQ", "1"),
        [
            _alert("SPY", _mid("SPY"), ask="1", bid="0", chain="SMALL"),
            _alert(
                "SPY",
                _mid("SPY"),
                right="put",
                ask="999999",
                bid="0",
                chain="LARGE",
            ),
        ],
        flow_admitted=True,
        flow_availability_delay_ns=0,
        config=_enabled(),
    )
    spy = _rows(mixed)["SPY"]
    assert spy.flow_direction == "no-view"
    assert "FLOW_MIXED" in spy.reason_codes
    assert spy.flow_counts is not None
    assert spy.flow_counts.bullish_count == 1
    assert spy.flow_counts.bearish_count == 1
    assert spy.tradability == "degraded"

    unclassified = _join(
        _rising("SPY", "1"),
        _rising("QQQ", "1"),
        [_alert("SPY", _mid("SPY"), ask="10", bid="10", chain="FLAT")],
        flow_admitted=True,
        flow_availability_delay_ns=0,
        config=_enabled(),
    )
    spy = _rows(unclassified)["SPY"]
    assert "FLOW_UNCLASSIFIED" in spy.reason_codes
    assert spy.flow_counts is not None
    assert spy.flow_counts.unclassified_count == 1

    empty = _join(
        _rising("SPY", "1"),
        _rising("QQQ", "1"),
        [],
        flow_admitted=True,
        flow_availability_delay_ns=0,
        config=_enabled(),
    )
    assert all("FLOW_INSUFFICIENT" in row.reason_codes for row in empty.rows)
    assert all(row.tradability == "degraded" for row in empty.rows)


def test_outside_universe_alerts_are_ignored() -> None:
    joined = _join(
        _rising("SPY", "1"),
        _rising("QQQ", "1"),
        [
            _alert("IWM", _mid("SPY"), chain="OTHER"),
            _alert("SPY", _mid("SPY"), chain="CALL"),
        ],
        flow_admitted=True,
        flow_availability_delay_ns=0,
        config=_enabled(),
    )
    assert {row.ticker for row in joined.rows} == {"QQQ", "SPY"}
    assert "OUTSIDE_UNIVERSE" in joined.skipped_reasons
    assert _rows(joined)["SPY"].agreement == "confirmed"
    opened = _enabled().model_copy(update={"include_outside_universe": True})
    with pytest.raises(RankingError, match="outside-universe-closed"):
        _join(
            _rising("SPY", "1"),
            _rising("QQQ", "1"),
            [],
            flow_admitted=True,
            flow_availability_delay_ns=0,
            config=opened,
        )


def test_not_admitted_and_missing_flow_stay_no_view() -> None:
    withheld = _join(
        _rising("SPY", "1"),
        _rising("QQQ", "1"),
        [_alert("SPY", _mid("SPY"))],
        flow_admitted=False,
        flow_availability_delay_ns=0,
        config=_enabled(),
    )
    assert all("FLOW_NOT_ADMITTED" in row.reason_codes for row in withheld.rows)
    assert all(row.flow_counts is None for row in withheld.rows)
    assert all(row.tradability == "degraded" for row in withheld.rows)
    assert all(row.agreement == "price-only" for row in withheld.rows)

    missing = _join(
        _rising("SPY", "1"),
        _rising("QQQ", "1"),
        None,
        flow_admitted=True,
        flow_availability_delay_ns=0,
        config=_enabled(),
    )
    assert all("FLOW_MISSING" in row.reason_codes for row in missing.rows)
    with pytest.raises(RankingError, match="flow-delay-missing"):
        _join(
            _rising("SPY", "1"),
            _rising("QQQ", "1"),
            [],
            flow_admitted=True,
            config=_enabled(),
        )


def test_sentinel_red_or_unknown_abstains_only_when_flow_is_enabled() -> None:
    alerts = [
        _alert("SPY", _mid("SPY"), chain="SPY"),
        _alert("QQQ", _mid("QQQ"), chain="QQQ"),
    ]
    for state in ("RED", "UNKNOWN"):
        joined = _join(
            _rising("SPY", "1"),
            _rising("QQQ", "1"),
            alerts,
            flow_admitted=True,
            flow_availability_delay_ns=0,
            sentinel=state,
            config=_enabled(),
        )
        assert joined.sentinel == state
        for row in joined.rows:
            assert row.tradability == "abstain"
            assert row.rank is None
            assert row.flow_direction == "no-view"
            assert row.agreement == "none"
            assert row.precedence_code == "SENTINEL_RED_OR_UNKNOWN"
            assert row.session_return is not None
            assert row.flow_counts is not None
            assert row.flow_counts.bullish_count == 1
    amber = _join(
        _rising("SPY", "1"),
        _rising("QQQ", "1"),
        [_alert("SPY", _mid("SPY"))],
        flow_admitted=True,
        flow_availability_delay_ns=0,
        sentinel="AMBER",
        config=_enabled(),
    )
    spy = _rows(amber)["SPY"]
    assert spy.agreement == "confirmed"
    assert spy.tradability == "degraded"
    assert "SENTINEL_AMBER" in spy.reason_codes
    assert spy.rank == 1
    closed = _join(
        _rising("SPY", "1"),
        _rising("QQQ", "1"),
        alerts,
        sentinel="RED",
    )
    assert all(row.tradability == "degraded" for row in closed.rows)
    assert all("FLOW_DISABLED" in row.reason_codes for row in closed.rows)
    assert all(row.rank is not None for row in closed.rows)


def test_inputs_hash_changes_with_the_flow_payload_and_is_seed_stable() -> None:
    first = _join(
        _rising("SPY", "1"),
        _rising("QQQ", "1"),
        [_alert("SPY", _mid("SPY"), ask="30")],
        flow_admitted=True,
        flow_availability_delay_ns=0,
        config=_enabled(),
    )
    second = _join(
        _rising("SPY", "1"),
        _rising("QQQ", "1"),
        [_alert("SPY", _mid("SPY"), ask="31")],
        flow_admitted=True,
        flow_availability_delay_ns=0,
        config=_enabled(),
    )
    assert first.inputs_sha256 != second.inputs_sha256
    assert first.snapshot_sha256 != second.snapshot_sha256
    assert _rows(first)["SPY"].flow_direction == "up"
    assert _rows(second)["SPY"].flow_direction == "up"
    disabled_a = _join(
        _rising("SPY", "1"),
        _rising("QQQ", "1"),
        [_alert("SPY", _mid("SPY"), ask="30")],
    )
    disabled_b = _join(
        _rising("SPY", "1"),
        _rising("QQQ", "1"),
        [_alert("SPY", _mid("SPY"), ask="31")],
    )
    assert disabled_a.inputs_sha256 != disabled_b.inputs_sha256
    assert all(row.flow_direction == "no-view" for row in disabled_a.rows)
    repo = Path(__file__).resolve().parents[1]
    env_base = os.environ.copy()
    env_base["PYTHONPATH"] = os.pathsep.join(
        [str(repo / "tests"), str(repo / "src"), env_base.get("PYTHONPATH", "")]
    )
    script = (
        "import test_m2_flow_join as join\n"
        "import sys\n"
        "sys.stdout.buffer.write(join.canonical_join_bytes())\n"
    )
    outputs = []
    for seed in ("0", "7"):
        env = dict(env_base)
        env["PYTHONHASHSEED"] = seed
        completed = subprocess.run(
            [sys.executable, "-c", script],
            cwd=repo,
            env=env,
            check=False,
            capture_output=True,
        )
        assert completed.returncode == 0, completed.stderr.decode()
        outputs.append(completed.stdout)
    assert outputs[0] == outputs[1]
    assert b'"agreement":"confirmed"' in outputs[0]


def test_ranking_import_does_not_load_the_flow_client() -> None:
    repo = Path(__file__).resolve().parents[1]
    env = os.environ.copy()
    env["PYTHONPATH"] = str(repo / "src")
    env["PYTHONHASHSEED"] = "0"
    script = """
import datetime as dt
import sys
from decimal import Decimal
from zoneinfo import ZoneInfo

import ceres_ranking
from ceres_ranking import join_price_and_flow, load_ranking_config
from ceres_ranking.availability import effective_available_utc
from ceres_ranking.models import SessionBar
from ceres_registry import load_registry
from ceres_registry.timeutil import local_day_bounds

registry = load_registry()
zone = ZoneInfo("America/New_York")
as_of = local_day_bounds(dt.date(2027, 3, 2), zone)[0]
limit = dt.datetime.fromtimestamp(as_of // 1_000_000_000, tz=dt.UTC).date()


def sessions(symbol):
    found = []
    day = dt.date(2026, 12, 15)
    while True:
        bounds = registry.rth_bounds_utc(symbol, day, as_of)
        if bounds is not None and bounds[1] <= as_of:
            found.append((day, bounds))
        if day >= limit:
            break
        day += dt.timedelta(days=1)
    return found


def bars(symbol, step):
    built = []
    price = Decimal("400")
    previous = None
    for index, (day, bounds) in enumerate(sessions(symbol)):
        close = price
        open_ = close if previous is None else previous
        end = bounds[1]
        visible = effective_available_utc(
            registry,
            symbol,
            day,
            as_of_utc=end,
            received_time_utc=end,
        )
        built.append(
            SessionBar(
                canonical_symbol=symbol,
                source_symbol=symbol,
                session_date=day,
                open=open_,
                high=max(open_, close),
                low=min(open_, close),
                close=close,
                volume=Decimal(1000 + index),
                event_time_utc=end,
                provider_time_utc=end,
                received_time_utc=end,
                available_time_utc=visible,
                sequence_number=0,
                source="synthetic",
            )
        )
        previous = close
        price += Decimal(step)
    return built


def stamp(ns):
    seconds, rem = divmod(ns, 1_000_000_000)
    text = dt.datetime.fromtimestamp(seconds, tz=dt.UTC).strftime(
        "%Y-%m-%dT%H:%M:%S"
    )
    if rem:
        text += "." + f"{rem:09d}".rstrip("0")
    return text + "Z"


spy = bars("SPY", "1")
qqq = bars("QQQ", "1")
disabled = join_price_and_flow(
    [*spy, *qqq],
    registry=registry,
    as_of_utc=as_of,
    correlation_id="probe",
)
assert all(row.tradability == "degraded" for row in disabled.rows)
assert all("DELAYED_SOURCE" in row.reason_codes for row in disabled.rows)
board = next(row for row in disabled.rows if row.ticker == "SPY")
start, end = registry.rth_bounds_utc("SPY", board.session_date, as_of)
created = stamp(start + (end - start) // 2)
enabled = join_price_and_flow(
    [*spy, *qqq],
    registry=registry,
    as_of_utc=as_of,
    correlation_id="probe",
    flow_alerts=[
        {
            "ticker": "SPY",
            "type": "call",
            "option_chain": "SPY",
            "created_at": created,
            "has_multileg": False,
            "total_ask_side_prem": "30",
            "total_bid_side_prem": "10",
        },
        {
            "ticker": "QQQ",
            "type": "call",
            "option_chain": "QQQ",
            "created_at": created,
            "has_multileg": False,
            "total_ask_side_prem": "30",
            "total_bid_side_prem": "10",
        },
    ],
    flow_admitted=True,
    flow_availability_delay_ns=0,
    config=load_ranking_config().model_copy(update={"flow_enabled": True}),
)
assert any(row.agreement == "confirmed" for row in enabled.rows)
assert all(row.tradability == "degraded" for row in enabled.rows)
# email.utils imports socket via importlib.metadata. That is not a client.
banned = (
    "ceres_feed_unusual_whales.client",
    "ceres_feed_thetadata.client",
    "urllib.request",
    "http.client",
)
loaded = [name for name in banned if name in sys.modules]
if loaded:
    raise SystemExit("loaded " + ",".join(loaded))
assert ceres_ranking.join_price_and_flow is join_price_and_flow
"""
    completed = subprocess.run(
        [sys.executable, "-c", script],
        cwd=repo,
        env=env,
        check=False,
        capture_output=True,
    )
    assert completed.returncode == 0, completed.stderr.decode()
