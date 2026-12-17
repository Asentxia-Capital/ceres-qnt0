"""Synthetic daily movers. No network."""

from __future__ import annotations

import ast
import datetime as dt
import json
import os
import shutil
import subprocess
import sys
import tomllib
import zipfile
from decimal import Decimal
from importlib.resources import files
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
from pydantic import ValidationError

_SRC = Path(__file__).resolve().parents[1] / "src"
if str(_SRC) not in sys.path:
    sys.path.append(str(_SRC))

from ceres_contracts.storage_contracts import (  # noqa: E402
    StorageRecord,
    value_body_digest,
)
from ceres_features.ood import NoveltyConfig  # noqa: E402
from ceres_feed_thetadata.models import EodBar  # noqa: E402
from ceres_ranking import (  # noqa: E402
    MOVER_FEATURE_SPECS,
    load_ranking_config,
    rank_daily_movers,
)
from ceres_ranking.availability import effective_available_utc  # noqa: E402
from ceres_ranking.models import SessionBar  # noqa: E402
from ceres_registry import CalendarCoverageError, load_registry  # noqa: E402
from ceres_registry.timeutil import local_day_bounds, local_to_utc_ns  # noqa: E402

_ZONE = ZoneInfo("America/New_York")
_SOURCE = _SRC / "ceres_ranking"
_FORBIDDEN = {
    "aiohttp",
    "http",
    "httpx",
    "requests",
    "socket",
    "subprocess",
    "urllib",
    "websockets",
}


def _as_of(day: dt.date) -> int:
    return local_day_bounds(day, _ZONE)[0]


def _sessions(
    symbol: str, as_of: int, first: dt.date
) -> list[tuple[dt.date, tuple[int, int]]]:
    registry = load_registry()
    found: list[tuple[dt.date, tuple[int, int]]] = []
    day = first
    while True:
        bounds = registry.rth_bounds_utc(symbol, day, as_of)
        if bounds is not None and bounds[1] <= as_of:
            found.append((day, bounds))
        if day >= dt.datetime.fromtimestamp(as_of // 1_000_000_000, tz=dt.UTC).date():
            break
        day += dt.timedelta(days=1)
    return found


def _bar(
    symbol: str,
    day: dt.date,
    bounds: tuple[int, int],
    close: Decimal,
    *,
    previous: Decimal | None = None,
    volume: int = 1000,
    available_time_utc: int | None = None,
) -> SessionBar:
    prior = close if previous is None else previous
    open_ = prior
    high = max(open_, close)
    low = min(open_, close)
    end = bounds[1]
    visible = (
        effective_available_utc(
            load_registry(),
            symbol,
            day,
            as_of_utc=end,
            received_time_utc=end,
        )
        if available_time_utc is None
        else available_time_utc
    )
    return SessionBar(
        canonical_symbol=symbol,
        source_symbol=symbol,
        session_date=day,
        open=open_,
        high=high,
        low=low,
        close=close,
        volume=Decimal(volume),
        event_time_utc=end,
        provider_time_utc=end,
        received_time_utc=end,
        available_time_utc=visible,
        sequence_number=0,
        source="synthetic",
    )


def _series(
    symbol: str,
    sessions: list[tuple[dt.date, tuple[int, int]]],
    *,
    start: str,
    step: str,
    shock: tuple[dt.date, str] | None = None,
    drop: dt.date | None = None,
    hide_day: dt.date | None = None,
    as_of: int = 0,
) -> list[SessionBar]:
    bars: list[SessionBar] = []
    previous: Decimal | None = None
    price = Decimal(start)
    for index, (day, bounds) in enumerate(sessions):
        if drop == day:
            previous = price
            price += Decimal(step)
            continue
        close = Decimal(shock[1]) if shock is not None and shock[0] == day else price
        available = as_of + 1 if hide_day == day else None
        bars.append(
            _bar(
                symbol,
                day,
                bounds,
                close,
                previous=previous,
                volume=1000 + index,
                available_time_utc=available,
            )
        )
        previous = close
        price += Decimal(step)
    return bars


def _board(symbol: str, as_of: int) -> dt.date:
    registry = load_registry()
    day = dt.datetime.fromtimestamp(as_of // 1_000_000_000, tz=dt.UTC).date()
    while True:
        bounds = registry.rth_bounds_utc(symbol, day, as_of)
        if bounds is not None and bounds[1] <= as_of:
            ready = effective_available_utc(
                registry,
                symbol,
                day,
                as_of_utc=as_of,
                received_time_utc=bounds[1],
            )
            if ready <= as_of:
                return day
        day -= dt.timedelta(days=1)


def _at(day: dt.date, clock: str) -> int:
    return local_to_utc_ns(day, clock, _ZONE)


def test_ranking_config_records_the_versioned_thresholds() -> None:
    config = load_ranking_config()
    assert config.atr_period == 14
    assert config.rvol_median_sessions == 20
    names = tuple(spec.name for spec in MOVER_FEATURE_SPECS)
    assert names == (
        "rank.session_return",
        "rank.gap",
        "rank.move_vs_atr",
        "rank.relative_volume",
        "rank.trend_state",
    )
    assert all(
        "abstain" in spec.missing_data_behavior.lower()
        or "not" in spec.missing_data_behavior.lower()
        for spec in MOVER_FEATURE_SPECS
    )


def test_synthetic_spy_and_qqq_rank_without_filling_missing_data() -> None:
    registry = load_registry()
    as_of = _as_of(dt.date(2027, 3, 2))
    spy_days = _sessions("SPY", as_of, dt.date(2026, 12, 15))
    qqq_days = _sessions("QQQ", as_of, dt.date(2026, 12, 15))
    assert len(spy_days) > 32
    assert len(qqq_days) > 32
    records = [
        *_series("SPY", spy_days, start="400", step="1"),
        *_series("QQQ", qqq_days, start="500", step="0.10"),
    ]
    first = rank_daily_movers(
        records,
        registry=registry,
        as_of_utc=as_of,
        correlation_id="correlation-m1",
    )
    second = rank_daily_movers(
        records,
        registry=registry,
        as_of_utc=as_of,
        correlation_id="correlation-m1",
    )
    assert first.model_dump() == second.model_dump()
    assert first.snapshot_id == f"movers:{first.snapshot_sha256}"
    assert first.atr_period == 14
    assert first.rvol_median_sessions == 20
    assert first.universe == ("QQQ", "SPY")
    by_symbol = {row.canonical_symbol: row for row in first.rows}
    assert by_symbol["SPY"].rank == 1
    assert by_symbol["QQQ"].rank == 2
    assert by_symbol["SPY"].tradability == "active"
    assert by_symbol["SPY"].trend_state == "up"
    assert by_symbol["SPY"].session_return is not None
    assert by_symbol["SPY"].session_return > by_symbol["QQQ"].session_return
    assert "spy:2026-12-15" in first.registry_revisions
    assert "qqq:2026-12-15" in first.registry_revisions
    with pytest.raises(ValidationError):
        first.rows[0].rank = 9


def test_a_missing_session_abstains_and_does_not_become_zero() -> None:
    registry = load_registry()
    as_of = _as_of(dt.date(2027, 3, 2))
    spy_days = _sessions("SPY", as_of, dt.date(2026, 12, 15))
    qqq_days = _sessions("QQQ", as_of, dt.date(2026, 12, 15))
    board = _board("QQQ", as_of)
    dropped = next(day for day, _bounds in reversed(qqq_days) if day < board)
    snapshot = rank_daily_movers(
        [
            *_series("SPY", spy_days, start="400", step="1"),
            *_series("QQQ", qqq_days, start="500", step="0.10", drop=dropped),
        ],
        registry=registry,
        as_of_utc=as_of,
        correlation_id="correlation-m1",
    )
    qqq = next(row for row in snapshot.rows if row.canonical_symbol == "QQQ")
    spy = next(row for row in snapshot.rows if row.canonical_symbol == "SPY")
    assert qqq.tradability == "abstain"
    assert qqq.precedence_code == "CORE_INPUT_UNAVAILABLE"
    assert "INSUFFICIENT_HISTORY" in qqq.reason_codes
    assert qqq.rank is None
    assert qqq.session_return is None
    assert qqq.relative_volume is None
    assert qqq.move_vs_atr is None
    assert spy.rank == 1


def test_extreme_move_uses_the_novelty_gate() -> None:
    registry = load_registry()
    as_of = _as_of(dt.date(2027, 3, 2))
    qqq_days = _sessions("QQQ", as_of, dt.date(2026, 12, 15))
    spy_days = _sessions("SPY", as_of, dt.date(2026, 12, 15))
    snapshot = rank_daily_movers(
        [
            *_series("SPY", spy_days, start="400", step="1"),
            *_series(
                "QQQ",
                qqq_days,
                start="100",
                step="0.01",
                shock=(_board("QQQ", as_of), "1000"),
            ),
        ],
        registry=registry,
        as_of_utc=as_of,
        correlation_id="correlation-m1",
    )
    qqq = next(row for row in snapshot.rows if row.canonical_symbol == "QQQ")
    assert qqq.precedence_code == "OOD_ABSTAIN"
    assert "OUT_OF_DISTRIBUTION" in qqq.reason_codes
    assert qqq.session_return is None
    assert qqq.rank is None


def test_stale_primary_and_unverified_session_abstain() -> None:
    registry = load_registry()
    as_of = _as_of(dt.date(2027, 3, 2))
    spy_days = _sessions("SPY", as_of, dt.date(2026, 12, 15))
    qqq_days = _sessions("QQQ", as_of, dt.date(2026, 12, 15))
    board = _board("SPY", as_of)
    stale = rank_daily_movers(
        [
            *_series(
                "SPY",
                spy_days,
                start="400",
                step="1",
                hide_day=board,
                as_of=as_of,
            ),
            *_series("QQQ", qqq_days, start="500", step="0.10"),
        ],
        registry=registry,
        as_of_utc=as_of,
        correlation_id="correlation-m1",
    )
    spy = next(row for row in stale.rows if row.canonical_symbol == "SPY")
    assert spy.precedence_code == "STALE_PRIMARY"
    assert spy.session_return is None

    early_anchor = _as_of(dt.date(2027, 3, 2))
    spy_calendar = registry.select_calendar("nyse-arca-core", early_anchor).document
    qqq_calendar = registry.select_calendar("nasdaq-core", early_anchor).document
    assert spy_calendar.coverage_end == qqq_calendar.coverage_end
    assert spy_calendar.coverage_start == qqq_calendar.coverage_start
    uncovered_day = dt.date.fromisoformat(spy_calendar.coverage_end)
    uncovered = _as_of(uncovered_day)
    for symbol in ("SPY", "QQQ"):
        with pytest.raises(CalendarCoverageError):
            registry.rth_bounds_utc(symbol, uncovered_day, uncovered)
    unknown = rank_daily_movers(
        [],
        registry=registry,
        as_of_utc=uncovered,
        correlation_id="correlation-m1",
    )
    assert {row.precedence_code for row in unknown.rows} == {"CORE_INPUT_UNAVAILABLE"}
    assert {row.reason_codes for row in unknown.rows} == {("SESSION_UNKNOWN",)}

    first_day = dt.date.fromisoformat(spy_calendar.coverage_start)
    readable = _as_of(first_day + dt.timedelta(days=1))
    opening = registry.rth_bounds_utc("SPY", first_day, readable)
    assert opening is not None
    before_coverage = first_day - dt.timedelta(days=1)
    for symbol in ("SPY", "QQQ"):
        with pytest.raises(CalendarCoverageError):
            registry.rth_bounds_utc(symbol, before_coverage, readable)
    incomplete = rank_daily_movers(
        [],
        registry=registry,
        as_of_utc=opening[0],
        correlation_id="correlation-m1",
    )
    assert {row.reason_codes for row in incomplete.rows} == {("SESSION_NOT_COMPLETE",)}


def test_holiday_bar_is_not_a_session_and_storage_matches_the_bar() -> None:
    registry = load_registry()
    holiday = dt.date(2026, 12, 25)
    as_of = _as_of(dt.date(2026, 12, 26))
    assert registry.rth_bounds_utc("SPY", holiday, as_of) is None
    bounds = registry.rth_bounds_utc("SPY", holiday, as_of)
    assert bounds is None
    holiday_bar = _bar(
        "SPY",
        holiday,
        (as_of, as_of + 1),
        Decimal("401"),
        available_time_utc=as_of + 1,
    )
    snapshot = rank_daily_movers(
        [holiday_bar],
        registry=registry,
        as_of_utc=as_of,
        correlation_id="correlation-m1",
    )
    spy = next(row for row in snapshot.rows if row.canonical_symbol == "SPY")
    assert spy.session_date != holiday
    assert spy.tradability == "abstain"
    assert spy.session_return is None
    assert "INSUFFICIENT_HISTORY" in spy.reason_codes

    ranked_as_of = _as_of(dt.date(2027, 3, 2))
    days = _sessions("SPY", ranked_as_of, dt.date(2026, 12, 15))
    qqq_days = _sessions("QQQ", ranked_as_of, dt.date(2026, 12, 15))
    direct = [
        *_series("SPY", days, start="400", step="1"),
        *_series("QQQ", qqq_days, start="500", step="0.10"),
    ]
    stored = [_storage(bar) for bar in direct]
    left = rank_daily_movers(
        direct,
        registry=registry,
        as_of_utc=ranked_as_of,
        correlation_id="correlation-m1",
    )
    right = rank_daily_movers(
        stored,
        registry=registry,
        as_of_utc=ranked_as_of,
        correlation_id="correlation-m1",
    )
    assert left.model_dump() == right.model_dump()


def test_option_bar_and_missing_volume_are_not_scored() -> None:
    registry = load_registry()
    as_of = _as_of(dt.date(2027, 3, 2))
    option = EodBar(
        asset="option",
        session_date=dt.date(2027, 1, 4),
        canonical_symbol="SPY",
        source_symbol="SPY",
        expiration=dt.date(2027, 1, 8),
        strike=Decimal("123.45"),
        right="call",
        open=Decimal("1"),
        high=Decimal("1"),
        low=Decimal("1"),
        close=Decimal("1"),
        volume=1,
        vendor_count=1,
        close_utc=1,
        next_rth_open_utc=2,
        formula_time_utc=3,
        event_time_utc=4,
        provider_time_utc=4,
        received_time_utc=4,
        available_time_utc=4,
        sequence_number=0,
    )
    body = json.dumps({"canonical_symbol": "QQQ", "asset": "stock"})
    incomplete = StorageRecord(
        schema_version="1.0.0",
        storage_layer="silver",
        data_classification="normalized",
        source="synthetic",
        record_type="free-plan",
        record_id="bar:qqq-incomplete",
        correlation_id="correlation-m1",
        source_symbol="QQQ",
        canonical_symbol="QQQ",
        sequence_number=0,
        revision=0,
        event_time_utc=1,
        provider_time_utc=1,
        received_time_utc=1,
        available_time_utc=1,
        entitlement_policy="entitlement:synthetic",
        payload_json='{"kind":"envelope"}',
        value_body_json=body,
        value_body_sha256=value_body_digest(body),
    )
    spy_days = _sessions("SPY", as_of, dt.date(2026, 12, 15))
    qqq_days = _sessions("QQQ", as_of, dt.date(2026, 12, 15))
    snapshot = rank_daily_movers(
        [
            option,
            incomplete,
            *_series("SPY", spy_days, start="400", step="1"),
            *_series("QQQ", qqq_days, start="500", step="0.10"),
        ],
        registry=registry,
        as_of_utc=as_of,
        correlation_id="correlation-m1",
    )
    rendered = snapshot.model_dump_json()
    assert "123.45" not in rendered
    assert "call" not in rendered
    by_symbol = {row.canonical_symbol: row for row in snapshot.rows}
    assert by_symbol["SPY"].tradability == "active"
    assert by_symbol["SPY"].skipped_reasons == ("OPTION_INPUT_REFUSED",)
    assert by_symbol["QQQ"].tradability == "active"
    assert by_symbol["QQQ"].skipped_reasons == ("VALUE_BODY_INCOMPLETE",)
    assert by_symbol["SPY"].session_return is not None
    assert "OPTION_INPUT_REFUSED" in snapshot.skipped_reasons


def test_close_stamp_does_not_rank_a_bar_at_its_own_close() -> None:
    registry = load_registry()
    as_of = _as_of(dt.date(2027, 3, 2))
    sessions = _sessions("SPY", as_of, dt.date(2026, 12, 15))
    qqq_days = _sessions("QQQ", as_of, dt.date(2026, 12, 15))
    close_day, bounds = sessions[-1]
    assert bounds[1] <= as_of
    close_stamped = [
        _bar(
            "SPY",
            day,
            day_bounds,
            Decimal("400") + index,
            previous=None if index == 0 else Decimal("400") + index - 1,
            available_time_utc=day_bounds[1],
        )
        for index, (day, day_bounds) in enumerate(sessions)
    ]
    snapshot = rank_daily_movers(
        [*close_stamped, *_series("QQQ", qqq_days, start="500", step="0.10")],
        registry=registry,
        as_of_utc=bounds[1],
        correlation_id="correlation-m1",
    )
    spy = next(row for row in snapshot.rows if row.canonical_symbol == "SPY")
    assert spy.tradability == "active"
    assert spy.session_date != close_day
    assert spy.session_date == _board("SPY", bounds[1])


def test_freshness_follows_the_delayed_end_of_day_rule() -> None:
    registry = load_registry()
    wednesday = dt.date(2027, 3, 3)
    assert wednesday.weekday() == 2
    midday = _at(wednesday, "12:00")
    released = _board("SPY", midday)
    latest_completed = _sessions("SPY", midday, dt.date(2026, 12, 15))[-1][0]
    assert released < latest_completed
    history = _sessions("SPY", _as_of(dt.date(2027, 3, 6)), dt.date(2026, 12, 15))
    qqq_history = _sessions("QQQ", _as_of(dt.date(2027, 3, 6)), dt.date(2026, 12, 15))
    midday_rank = rank_daily_movers(
        [
            *_series("SPY", history, start="400", step="1"),
            *_series("QQQ", qqq_history, start="500", step="0.10"),
        ],
        registry=registry,
        as_of_utc=midday,
        correlation_id="correlation-m1",
    )
    spy = next(row for row in midday_rank.rows if row.canonical_symbol == "SPY")
    assert spy.tradability == "active"
    assert spy.session_date == released

    monday = dt.date(2027, 3, 1)
    assert monday.weekday() == 0
    monday_open = registry.rth_bounds_utc("SPY", monday, midday)
    assert monday_open is not None
    after_weekend = monday_open[0] - 1
    weekend_rank = rank_daily_movers(
        [
            *_series("SPY", history, start="400", step="1"),
            *_series("QQQ", qqq_history, start="500", step="0.10"),
        ],
        registry=registry,
        as_of_utc=after_weekend,
        correlation_id="correlation-m1",
    )
    spy = next(row for row in weekend_rank.rows if row.canonical_symbol == "SPY")
    assert spy.tradability == "active"
    assert spy.session_date == _board("SPY", after_weekend)
    assert spy.session_date < monday

    holiday = dt.date(2027, 2, 15)
    assert holiday.weekday() == 0
    assert registry.rth_bounds_utc("SPY", holiday, midday) is None
    next_day = holiday + dt.timedelta(days=1)
    next_open = registry.rth_bounds_utc("SPY", next_day, midday)
    assert next_open is not None
    after_holiday = next_open[0] - 1
    holiday_rank = rank_daily_movers(
        [
            *_series("SPY", history, start="400", step="1"),
            *_series("QQQ", qqq_history, start="500", step="0.10"),
        ],
        registry=registry,
        as_of_utc=after_holiday,
        correlation_id="correlation-m1",
    )
    spy = next(row for row in holiday_rank.rows if row.canonical_symbol == "SPY")
    assert spy.tradability == "active"
    assert spy.session_date == _board("SPY", after_holiday)
    assert spy.session_date < holiday


def test_session_bar_rejects_non_positive_extremes() -> None:
    as_of = _as_of(dt.date(2027, 3, 2))
    day, bounds = _sessions("SPY", as_of, dt.date(2026, 12, 15))[-1]
    sample = _bar("SPY", day, bounds, Decimal("10"), previous=Decimal("9"))
    payload = sample.model_dump()
    with pytest.raises(ValidationError):
        SessionBar.model_validate(payload | {"low": Decimal("0")})
    with pytest.raises(ValidationError):
        SessionBar.model_validate(payload | {"high": Decimal("-1")})
    with pytest.raises(ValidationError):
        SessionBar.model_validate(payload | {"low": sample.close + 1})
    with pytest.raises(ValidationError):
        SessionBar.model_validate(
            payload | {"high": min(sample.open, sample.close) - 1}
        )


def test_unrecognized_record_is_counted() -> None:
    registry = load_registry()
    as_of = _as_of(dt.date(2027, 3, 2))
    spy_days = _sessions("SPY", as_of, dt.date(2026, 12, 15))
    qqq_days = _sessions("QQQ", as_of, dt.date(2026, 12, 15))
    snapshot = rank_daily_movers(
        [
            object(),
            *_series("SPY", spy_days, start="400", step="1"),
            *_series("QQQ", qqq_days, start="500", step="0.10"),
        ],
        registry=registry,
        as_of_utc=as_of,
        correlation_id="correlation-m1",
    )
    assert "UNSUPPORTED_RECORD" in snapshot.skipped_reasons
    assert all(row.tradability == "active" for row in snapshot.rows)


def test_storage_envelope_cutoff_is_not_dropped() -> None:
    registry = load_registry()
    as_of = _as_of(dt.date(2027, 3, 2))
    spy_days = _sessions("SPY", as_of, dt.date(2026, 12, 15))
    qqq_days = _sessions("QQQ", as_of, dt.date(2026, 12, 15))
    board = _board("SPY", as_of)
    stored = [
        _storage(bar)
        for bar in (
            *_series("SPY", spy_days, start="400", step="1"),
            *_series("QQQ", qqq_days, start="500", step="0.10"),
        )
    ]
    held = f"bar:spy-{board.isoformat()}"
    delayed = [
        (
            record.model_copy(update={"available_time_utc": as_of + 1})
            if record.record_id == held
            else record
        )
        for record in stored
    ]
    held_record = next(record for record in delayed if record.record_id == held)
    body = json.loads(held_record.value_body_json or "")
    assert held_record.available_time_utc > body["available_time_utc"]
    snapshot = rank_daily_movers(
        delayed,
        registry=registry,
        as_of_utc=as_of,
        correlation_id="correlation-m1",
    )
    spy = next(row for row in snapshot.rows if row.canonical_symbol == "SPY")
    assert spy.session_date == board
    assert spy.precedence_code == "STALE_PRIMARY"
    assert spy.session_return is None


def test_short_novelty_window_keeps_the_baseline_history() -> None:
    registry = load_registry()
    as_of = _as_of(dt.date(2027, 3, 2))
    config = load_ranking_config().model_copy(
        update={
            "novelty": NoveltyConfig(
                minimum_samples=10,
                window=10,
                abs_modified_z_limit=Decimal("3.5"),
            )
        }
    )
    snapshot = rank_daily_movers(
        [
            *_series(
                "SPY",
                _sessions("SPY", as_of, dt.date(2026, 12, 15)),
                start="400",
                step="1",
            ),
            *_series(
                "QQQ",
                _sessions("QQQ", as_of, dt.date(2026, 12, 15)),
                start="500",
                step="0.10",
            ),
        ],
        registry=registry,
        as_of_utc=as_of,
        correlation_id="correlation-m1",
        config=config,
    )
    spy = next(row for row in snapshot.rows if row.canonical_symbol == "SPY")
    assert spy.tradability == "active"
    assert spy.session_return is not None
    assert "INSUFFICIENT_HISTORY" not in spy.reason_codes


def test_ranking_defaults_ship_in_the_wheel(tmp_path: Path) -> None:
    root = _SRC.parent
    pyproject = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))
    packages = pyproject["tool"]["hatch"]["build"]["targets"]["wheel"]["packages"]
    assert "src/ceres_ranking" in packages
    config_source = (_SRC / "ceres_ranking" / "config.py").read_text(encoding="utf-8")
    assert "importlib.resources" in config_source
    assert "__file__" not in config_source
    loaded = load_ranking_config()
    packaged = json.loads(
        (files("ceres_ranking") / "data" / "defaults.json").read_text(encoding="utf-8")
    )
    assert loaded.atr_period == packaged["atr_period"]
    assert loaded.rvol_median_sessions == packaged["rvol_median_sessions"]
    uv = shutil.which("uv")
    assert uv is not None
    subprocess.run(
        [uv, "build", "--wheel", "--out-dir", str(tmp_path)],
        cwd=root,
        check=True,
        capture_output=True,
        text=True,
    )
    wheels = sorted(tmp_path.glob("*.whl"))
    assert len(wheels) == 1
    with zipfile.ZipFile(wheels[0]) as archive:
        names = set(archive.namelist())
    assert "ceres_ranking/__init__.py" in names
    assert "ceres_ranking/data/defaults.json" in names


_INSTALLED_RANK = """\
import datetime as dt
import inspect
import os
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

import ceres_ranking.availability as availability
from ceres_ranking import RankingError, rank_daily_movers
from ceres_ranking.availability import (
    effective_available_utc,
    repo_governance_dir,
)
from ceres_ranking.models import SessionBar
from ceres_registry import load_registry
from ceres_registry.timeutil import local_day_bounds

location = Path(inspect.getfile(availability)).resolve()
repo = Path(os.environ["CERES_REPO"]).resolve()
if repo in location.parents or "site-packages" not in location.parts:
    raise SystemExit(f"not installed: {location}")
checkout = repo_governance_dir()
if (checkout / "source-capabilities.yaml").is_file():
    raise SystemExit(f"checkout config leaked: {checkout}")

registry = load_registry()
zone = ZoneInfo("America/New_York")
as_of = local_day_bounds(dt.date(2027, 3, 2), zone)[0]
try:
    rank_daily_movers(
        [],
        registry=registry,
        as_of_utc=as_of,
        correlation_id="installed",
    )
except RankingError as exc:
    if str(exc) != "free-eod-clock-missing":
        raise
else:
    raise SystemExit("missing contracts ranked")

governance = Path(os.environ["CERES_GOVERNANCE"])


def sessions(symbol: str, moment: int) -> list[tuple[dt.date, tuple[int, int]]]:
    found = []
    day = dt.date(2026, 12, 15)
    while day <= dt.date(2027, 3, 2):
        bounds = registry.rth_bounds_utc(symbol, day, moment)
        if bounds is not None and bounds[1] <= moment:
            found.append((day, bounds))
        day += dt.timedelta(days=1)
    return found


def bars(symbol: str, days: list[tuple[dt.date, tuple[int, int]]]) -> list[SessionBar]:
    built: list[SessionBar] = []
    price = Decimal("400")
    previous = None
    for index, (day, bounds) in enumerate(days):
        prior = price if previous is None else previous
        end = bounds[1]
        built.append(
            SessionBar(
                canonical_symbol=symbol,
                source_symbol=symbol,
                session_date=day,
                open=prior,
                high=max(prior, price),
                low=min(prior, price),
                close=price,
                volume=Decimal(1000 + index),
                event_time_utc=end,
                provider_time_utc=end,
                received_time_utc=end,
                available_time_utc=end,
                sequence_number=0,
                source="synthetic",
            )
        )
        previous = price
        price += Decimal("1")
    return built


spy_days = sessions("SPY", as_of)
qqq_days = sessions("QQQ", as_of)
close_day, close_bounds = spy_days[-1]
ranked_at = close_bounds[1]
snapshot = rank_daily_movers(
    [*bars("SPY", spy_days), *bars("QQQ", qqq_days)],
    registry=registry,
    as_of_utc=ranked_at,
    correlation_id="installed",
    governance_dir=governance,
)
spy = next(row for row in snapshot.rows if row.canonical_symbol == "SPY")
if spy.tradability != "active" or spy.session_date == close_day:
    raise SystemExit(f"{spy.tradability} {spy.session_date} {spy.reason_codes}")
expected = None
day = dt.datetime.fromtimestamp(ranked_at // 1_000_000_000, tz=dt.UTC).date()
while expected is None:
    bounds = registry.rth_bounds_utc("SPY", day, ranked_at)
    if bounds is not None and bounds[1] <= ranked_at:
        ready = effective_available_utc(
            registry,
            "SPY",
            day,
            as_of_utc=ranked_at,
            received_time_utc=bounds[1],
            governance_dir=governance,
        )
        if ready <= ranked_at:
            expected = day
    day -= dt.timedelta(days=1)
if spy.session_date != expected:
    raise SystemExit(f"{spy.session_date} != {expected}")
"""


def _venv_python(venv: Path) -> Path:
    python = venv / "bin" / "python"
    if python.exists():
        return python
    return venv / "Scripts" / "python.exe"


def test_installed_wheel_enforces_free_eod_availability(tmp_path: Path) -> None:
    root = _SRC.parent
    uv = shutil.which("uv")
    assert uv is not None
    wheel_dir = tmp_path / "dist"
    wheel_dir.mkdir()
    subprocess.run(
        [uv, "build", "--wheel", "--out-dir", str(wheel_dir)],
        cwd=root,
        check=True,
        capture_output=True,
        text=True,
    )
    wheel = next(wheel_dir.glob("*.whl"))
    venv = tmp_path / "venv"
    subprocess.run(
        [uv, "venv", str(venv), "--python", "3.12"],
        cwd=tmp_path,
        check=True,
        capture_output=True,
        text=True,
    )
    python = _venv_python(venv)
    subprocess.run(
        [uv, "pip", "install", "--python", str(python), str(wheel)],
        cwd=tmp_path,
        check=True,
        capture_output=True,
        text=True,
    )
    work = tmp_path / "work"
    work.mkdir()
    script = work / "rank_installed.py"
    script.write_text(_INSTALLED_RANK, encoding="utf-8")
    env = os.environ.copy()
    env.pop("PYTHONPATH", None)
    env.pop("VIRTUAL_ENV", None)
    env["CERES_GOVERNANCE"] = str(root / "config")
    env["CERES_REPO"] = str(root)
    completed = subprocess.run(
        [str(python), str(script)],
        cwd=work,
        check=False,
        env=env,
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 0, completed.stderr + completed.stdout


def test_ranking_package_has_no_network_imports() -> None:
    root = _SRC.parent
    pyproject = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))
    packages = pyproject["tool"]["hatch"]["build"]["targets"]["wheel"]["packages"]
    assert "src/ceres_ranking" in packages
    auth = (root / "tests" / "test_p1_auth.py").read_text(encoding="utf-8")
    block = auth.split("SCANNED_SOURCE_DIRS", 1)[1].split("FORBIDDEN", 1)[0]
    assert '"ceres_ranking"' in block
    modules: set[str] = set()
    whale: set[str] = set()
    for path in sorted(_SOURCE.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                modules.update(alias.name.split(".")[0] for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                modules.add(node.module.split(".")[0])
                if node.module.startswith("ceres_feed_unusual_whales"):
                    whale.add(node.module)
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
                assert node.func.id not in {"urlopen", "socket", "system"}
    assert not modules & _FORBIDDEN
    assert whale <= {
        "ceres_feed_unusual_whales.admission",
        "ceres_feed_unusual_whales.errors",
        "ceres_feed_unusual_whales.models",
        "ceres_feed_unusual_whales.score",
        "ceres_feed_unusual_whales.timeutil",
    }


def _storage(bar: SessionBar) -> StorageRecord:
    body = json.dumps(
        {
            "asset": "stock",
            "available_time_utc": bar.available_time_utc,
            "canonical_symbol": bar.canonical_symbol,
            "close": format(bar.close, "f"),
            "event_time_utc": bar.event_time_utc,
            "high": format(bar.high, "f"),
            "low": format(bar.low, "f"),
            "open": format(bar.open, "f"),
            "provider_time_utc": bar.provider_time_utc,
            "received_time_utc": bar.received_time_utc,
            "sequence_number": bar.sequence_number,
            "session_date": bar.session_date.isoformat(),
            "source_symbol": bar.source_symbol,
            "volume": format(bar.volume, "f"),
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    return StorageRecord(
        schema_version="1.0.0",
        storage_layer="silver",
        data_classification="normalized",
        source="synthetic",
        record_type="free-plan",
        record_id=f"bar:{bar.canonical_symbol.lower()}-{bar.session_date.isoformat()}",
        correlation_id="correlation-m1",
        source_symbol=bar.source_symbol,
        canonical_symbol=bar.canonical_symbol,
        sequence_number=bar.sequence_number,
        revision=0,
        event_time_utc=bar.event_time_utc,
        provider_time_utc=bar.provider_time_utc,
        received_time_utc=bar.received_time_utc,
        available_time_utc=bar.available_time_utc,
        entitlement_policy="entitlement:synthetic",
        payload_json='{"kind":"envelope"}',
        value_body_json=body,
        value_body_sha256=value_body_digest(body),
    )
