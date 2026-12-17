"""Join U1 flow tags to the daily price ranking.

Flow is evidence. It never removes a ticker the price side ranked. The price
snapshot from ``rank_daily_movers`` stays on its own contract; this module
publishes a separate joined view.

Agreement tiers, highest first:

- ``confirmed`` — price and flow are both ``up`` or both ``down``
- ``price-only`` — price is directional and flow is ``no-view``
- ``conflict`` and ``flow-only`` share the next tier
- ``none`` — price is flat and flow is ``no-view``

Inside a tier the order is absolute move versus ATR, then relative volume,
then ticker. ``conflict`` stays listed so a later plan step can refuse it.
A price abstention is not promoted into a ranked ``flow-only`` row.

Malformed rows that outnumber bullish, bearish, and unclassified tags are
``FLOW_MALFORMED_HEAVY``. Premium size does not add a vote. Alerts with a
missing or unparseable vendor time are malformed and are not treated as
available. A mapping that cannot be read, including one that holds a float
or Decimal premium, is still attached to its exact string ticker when that
ticker is in the universe. It counts as malformed for that ticker and is
hashed as a tagged text form. Alerts after ``as_of_utc`` or outside the
ranked session are excluded. The U1 scorer also drops an alert whose vendor
time plus the injected delay is still after ``as_of_utc``.

``flow_admitted`` must be a real bool. When flow is on and that flag is
true, each universe ticker is checked with the offline Unusual Whales
admission rules against ``governance_dir``. The caller delay must equal the
admitted contract delay. Zero is refused unless that contract says zero.
The checked-in Unusual Whales row is disabled, so the repository
``config/`` does not admit flow.

Every non-abstained row is ``degraded`` with ``DELAYED_SOURCE``. The price
is a prior session's delayed end-of-day print, so the join is never active.
When flow is enabled and Sentinel is RED or UNKNOWN, WP-11h
``SENTINEL_RED_OR_UNKNOWN`` abstains the joined rows. Amber keeps the
agreement. Sentinel is not applied while flow is disabled.
"""

from __future__ import annotations

import datetime as dt
import hashlib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Literal

from pydantic import Field, ValidationError, model_validator

from ceres_contracts.contracts import CeresBaseModel, ExactDecimal, NanosecondTimestamp
from ceres_contracts.provider_governance import (
    EntitlementRegistry,
    SourceCapabilityMatrix,
    TimestampContractRegistry,
    load_yaml_model,
)
from ceres_features.catalog import FeatureSpec
from ceres_feed_unusual_whales.admission import admitted_delay_ns
from ceres_feed_unusual_whales.errors import FlowError
from ceres_feed_unusual_whales.models import FlowConfig, load_config
from ceres_feed_unusual_whales.score import score_flow_payload
from ceres_feed_unusual_whales.timeutil import vendor_time_ns
from ceres_registry import Registry
from ceres_replay.models import canonical_payload_bytes

from .availability import resolve_governance_dir
from .config import RankingConfig, load_ranking_config, ranking_config_sha256
from .models import MOVERS_UNIVERSE, MoverRow, RankingError
from .rank import rank_daily_movers

PriceDirection = Literal["up", "down", "flat"]
FlowDirection = Literal["up", "down", "no-view"]
Agreement = Literal["confirmed", "price-only", "flow-only", "conflict", "none"]
SentinelState = Literal["GREEN", "AMBER", "RED", "UNKNOWN"]

_AGREEMENT: dict[tuple[str, str], Agreement] = {
    ("up", "up"): "confirmed",
    ("down", "down"): "confirmed",
    ("up", "no-view"): "price-only",
    ("down", "no-view"): "price-only",
    ("flat", "up"): "flow-only",
    ("flat", "down"): "flow-only",
    ("up", "down"): "conflict",
    ("down", "up"): "conflict",
    ("flat", "no-view"): "none",
}
# conflict and flow-only are one tier, so a large flow-only move can rank
# ahead of a small conflict and the reverse is also true.
_TIER = {
    "confirmed": 0,
    "price-only": 1,
    "conflict": 2,
    "flow-only": 2,
    "none": 3,
}
_SENTINELS = frozenset({"GREEN", "AMBER", "RED", "UNKNOWN"})
_BAD = object()

FLOW_FEATURE_SPECS = (
    FeatureSpec(
        name="rank.flow_direction",
        group="flow",
        definition=(
            "U1 fill-side vote for the ranked session, mapped to up, down, or no-view."
        ),
        inputs=(
            "in-memory flow alerts",
            "injected as_of_utc",
            "injected availability delay",
        ),
        event_time_rule=(
            "Alerts after as_of_utc or outside the ranked session do not vote."
        ),
        warm_up="No price warm-up. A page with no admitted tag is no-view.",
        missing_data_behavior=(
            "Missing, disabled, or unusable flow is no-view and does not invent a side."
        ),
        cadence="Once per completed RTH session.",
        version="feature:1",
        tests=("tests/test_m2_flow_join.py",),
        owner="CERES",
        rationale="Flow is evidence beside the price rank.",
        limitations="Premium size does not add a vote, and a tag is not a forecast.",
        expected_range="up, down, or no-view.",
    ),
    FeatureSpec(
        name="rank.agreement",
        group="flow",
        definition=(
            "Pairing of price_direction and flow_direction. "
            "Flow never removes the ticker."
        ),
        inputs=("price trend", "U1 direction"),
        event_time_rule="Uses the same as_of_utc as the price snapshot.",
        warm_up="The price side keeps its own warm-up. Flow adds none.",
        missing_data_behavior=(
            "A missing flow side is no-view, so agreement is price-only or none."
        ),
        cadence="Once per completed RTH session.",
        version="feature:1",
        tests=("tests/test_m2_flow_join.py",),
        owner="CERES",
        rationale="Disagreement stays visible for a later plan step.",
        limitations="Agreement does not remove a ticker and does not size a position.",
        expected_range="confirmed, price-only, flow-only, conflict, or none.",
    ),
)


class FlowCounts(CeresBaseModel):
    """Tag totals for one ticker. Premium size is not a field."""

    schema_version: Literal["1.0.0"] = "1.0.0"
    bullish_count: int = Field(strict=True, ge=0)
    bearish_count: int = Field(strict=True, ge=0)
    unclassified_count: int = Field(strict=True, ge=0)
    excluded_after_as_of_count: int = Field(strict=True, ge=0)
    excluded_window_count: int = Field(strict=True, ge=0)
    excluded_ticker_count: int = Field(strict=True, ge=0)
    malformed_count: int = Field(strict=True, ge=0)


class RankedTicker(CeresBaseModel):
    """One universe ticker after the price rank and the flow view are joined."""

    schema_version: Literal["1.0.0"] = "1.0.0"
    ticker: str = Field(min_length=1)
    session_date: dt.date | None = None
    session: str = Field(min_length=1)
    price_direction: PriceDirection
    flow_direction: FlowDirection
    agreement: Agreement
    flow_counts: FlowCounts | None = None
    tradability: Literal["degraded", "abstain"]
    precedence_code: str = Field(min_length=1)
    reason_codes: tuple[str, ...] = ()
    rank: int | None = Field(default=None, strict=True, ge=1)
    session_return: ExactDecimal | None = None
    gap: ExactDecimal | None = None
    move_atr: ExactDecimal | None = None
    rel_volume: ExactDecimal | None = None
    trend_state: Literal["up", "down", "mixed", "unchanged"] | None = None

    @model_validator(mode="after")
    def validate_row(self) -> RankedTicker:
        if self.reason_codes != tuple(sorted(set(self.reason_codes))):
            raise ValueError("reason codes must be sorted and unique")
        if self.precedence_code == "SENTINEL_RED_OR_UNKNOWN":
            if not (
                self.agreement == "none"
                and self.flow_direction == "no-view"
                and self.tradability == "abstain"
                and self.rank is None
            ):
                raise ValueError("a red or unknown sentinel abstains the join")
        elif _AGREEMENT[(self.price_direction, self.flow_direction)] != self.agreement:
            raise ValueError("agreement does not match the two sides")
        if self.flow_direction == "up":
            if self.flow_counts is None or self.flow_counts.bullish_count < 1:
                raise ValueError("an up flow view needs a bullish vote")
            if self.flow_counts.bearish_count:
                raise ValueError("an up flow view cannot include a bearish vote")
        if self.flow_direction == "down":
            if self.flow_counts is None or self.flow_counts.bearish_count < 1:
                raise ValueError("a down flow view needs a bearish vote")
            if self.flow_counts.bullish_count:
                raise ValueError("a down flow view cannot include a bullish vote")
        if self.precedence_code == "ACTIVE":
            raise ValueError("delayed end-of-day join cannot use ACTIVE")
        if self.tradability == "degraded":
            if self.precedence_code != "DEGRADED" or self.rank is None:
                raise ValueError("a degraded join uses DEGRADED and a rank")
            if "DELAYED_SOURCE" not in self.reason_codes:
                raise ValueError("a delayed end-of-day join records DELAYED_SOURCE")
        elif self.rank is not None or not self.reason_codes:
            raise ValueError("an abstention publishes reasons and no rank")
        return self


class FlowJoinSnapshot(CeresBaseModel):
    """Frozen join of the price snapshot and the flow view."""

    schema_version: Literal["1.0.0"] = "1.0.0"
    snapshot_id: str = Field(min_length=1)
    snapshot_sha256: str = Field(pattern=r"^[0-9a-f]{64}\z")
    inputs_sha256: str = Field(pattern=r"^[0-9a-f]{64}\z")
    price_snapshot_sha256: str = Field(pattern=r"^[0-9a-f]{64}\z")
    config_sha256: str = Field(pattern=r"^[0-9a-f]{64}\z")
    as_of_utc: NanosecondTimestamp
    correlation_id: str = Field(min_length=1)
    flow_enabled: bool
    sentinel: SentinelState
    rows: tuple[RankedTicker, ...]
    skipped_reasons: tuple[str, ...] = ()

    @model_validator(mode="after")
    def validate_snapshot(self) -> FlowJoinSnapshot:
        if self.skipped_reasons != tuple(sorted(set(self.skipped_reasons))):
            raise ValueError("skipped reasons must be sorted and unique")
        if tuple(sorted(row.ticker for row in self.rows)) != MOVERS_UNIVERSE:
            raise ValueError("the join lists the registered universe")
        expected = 1
        seen_unranked = False
        for row in self.rows:
            if row.rank is None:
                seen_unranked = True
                continue
            if seen_unranked or row.rank != expected:
                raise ValueError("ranks are contiguous and precede abstentions")
            expected += 1
        return self


@dataclass(frozen=True)
class _FlowView:
    direction: FlowDirection
    reasons: tuple[str, ...]
    counts: FlowCounts | None


@dataclass(frozen=True)
class _Prepared:
    provided: bool
    by_ticker: dict[str, tuple[Mapping[str, object], ...]]
    outside: int
    unreadable: int
    canonical: tuple[object, ...]


@dataclass(frozen=True)
class _Draft:
    ticker: str
    session_date: dt.date | None
    session: str
    price_direction: PriceDirection
    flow_direction: FlowDirection
    agreement: Agreement
    flow_counts: FlowCounts | None
    tradability: Literal["degraded", "abstain"]
    precedence_code: str
    reason_codes: tuple[str, ...]
    session_return: Decimal | None
    gap: Decimal | None
    move_atr: Decimal | None
    rel_volume: Decimal | None
    trend_state: Literal["up", "down", "mixed", "unchanged"] | None


def join_price_and_flow(
    records: Sequence[object],
    *,
    registry: Registry,
    as_of_utc: int,
    correlation_id: str,
    flow_alerts: object | None = None,
    flow_admitted: bool = False,
    flow_availability_delay_ns: int | None = None,
    sentinel: str = "GREEN",
    config: RankingConfig | None = None,
    governance_dir: Path | None = None,
) -> FlowJoinSnapshot:
    """Rank price, then attach a flow view for the same injected clock.

    ``flow_alerts`` is either a list of alert objects or a U1 page
    ``{"data": [...]}``. Nothing in this function opens a connection.
    ``flow_admitted`` must be a bool. When flow is on and it is true, each
    universe ticker is admitted with the offline Unusual Whales check
    against ``governance_dir``. The caller delay must match that contract.
    ``governance_dir`` is also forwarded to the price ranker.
    """
    if type(flow_admitted) is not bool:
        raise RankingError("flow-admitted-invalid")
    if sentinel not in _SENTINELS:
        raise RankingError("sentinel-unknown")
    ranking = config or load_ranking_config()
    if ranking.include_outside_universe:
        raise RankingError("outside-universe-closed")
    delay = _delay(ranking.flow_enabled, flow_availability_delay_ns)
    price = rank_daily_movers(
        records,
        registry=registry,
        as_of_utc=as_of_utc,
        correlation_id=correlation_id,
        config=ranking,
        governance_dir=governance_dir,
    )
    admitted_by = _admitted_tickers(
        ranking,
        flow_admitted,
        delay,
        as_of_utc,
        governance_dir,
    )
    prepared = _prepare_alerts(flow_alerts)
    views = {
        row.canonical_symbol: _view_for(
            row,
            ranking=ranking,
            admitted=admitted_by[row.canonical_symbol],
            prepared=prepared,
            as_of_utc=as_of_utc,
            delay=delay,
            registry=registry,
        )
        for row in price.rows
    }
    drafts = tuple(
        _draft(row, views[row.canonical_symbol], ranking.flow_enabled, sentinel)
        for row in sorted(price.rows, key=lambda item: item.canonical_symbol)
    )
    ranked = _assign_ranks(drafts)
    skipped = tuple(
        sorted(
            set(price.skipped_reasons)
            | ({"OUTSIDE_UNIVERSE"} if prepared.outside else set())
            | ({"FLOW_ALERT_UNREADABLE"} if prepared.unreadable else set())
        )
    )
    inputs = _inputs_sha256(
        ranking=ranking,
        admitted=flow_admitted,
        delay=delay,
        sentinel=sentinel,
        alerts=prepared.canonical,
    )
    draft = {
        "schema_version": "1.0.0",
        "inputs_sha256": inputs,
        "price_snapshot_sha256": price.snapshot_sha256,
        "config_sha256": ranking_config_sha256(ranking),
        "as_of_utc": as_of_utc,
        "correlation_id": correlation_id,
        "flow_enabled": ranking.flow_enabled,
        "sentinel": sentinel,
        "rows": [row.model_dump(mode="json") for row in ranked],
        "skipped_reasons": list(skipped),
    }
    digest = hashlib.sha256(canonical_payload_bytes(draft)).hexdigest()
    draft["snapshot_sha256"] = digest
    draft["snapshot_id"] = f"flow-join:{digest}"
    return FlowJoinSnapshot.model_validate(draft)


def _admitted_tickers(
    ranking: RankingConfig,
    admitted: bool,
    delay: int | None,
    as_of_utc: int,
    governance_dir: Path | None,
) -> dict[str, bool]:
    closed = {symbol: False for symbol in MOVERS_UNIVERSE}
    if not ranking.flow_enabled or not admitted:
        return closed
    found = _contract_delays(governance_dir, as_of_utc)
    approved = [item for item in found.values() if item is not None]
    if delay is None or (approved and any(item != delay for item in approved)):
        raise RankingError("flow-delay-rejected")
    return {symbol: found[symbol] is not None for symbol in MOVERS_UNIVERSE}


def _contract_delays(
    governance_dir: Path | None, as_of_utc: int
) -> dict[str, int | None]:
    bundle = _governance_bundle(governance_dir)
    if bundle is None:
        return {symbol: None for symbol in MOVERS_UNIVERSE}
    capabilities, entitlements, timestamps = bundle
    config = _request_config()
    found: dict[str, int | None] = {}
    for symbol in MOVERS_UNIVERSE:
        try:
            found[symbol] = admitted_delay_ns(
                config,
                capabilities,
                entitlements,
                timestamps,
                as_of_utc=as_of_utc,
                ticker=symbol,
            )
        except FlowError:
            found[symbol] = None
    return found


def _governance_bundle(
    governance_dir: Path | None,
) -> (
    tuple[SourceCapabilityMatrix, EntitlementRegistry, TimestampContractRegistry] | None
):
    directory = resolve_governance_dir(governance_dir)
    paths = (
        directory / "source-capabilities.yaml",
        directory / "entitlements.yaml",
        directory / "timestamp-contracts.yaml",
    )
    if any(not path.is_file() for path in paths):
        return None
    try:
        return (
            load_yaml_model(paths[0], SourceCapabilityMatrix),
            load_yaml_model(paths[1], EntitlementRegistry),
            load_yaml_model(paths[2], TimestampContractRegistry),
        )
    except (OSError, ValueError, ValidationError):
        return None


def _request_config() -> FlowConfig:
    payload = load_config().model_dump(mode="json")
    payload["enabled"] = True
    payload["tickers"] = list(MOVERS_UNIVERSE)
    return FlowConfig.model_validate(payload)


def _delay(enabled: bool, value: int | None) -> int | None:
    if not enabled:
        return value if type(value) is int and value >= 0 else None
    if type(value) is not int or value < 0:
        raise RankingError("flow-delay-missing")
    return value


def _prepare_alerts(flow_alerts: object | None) -> _Prepared:
    rows = _alert_rows(flow_alerts)
    if rows is None:
        return _Prepared(False, {}, 0, 0, ())
    canonical: list[object] = []
    by_ticker: dict[str, list[Mapping[str, object]]] = {
        symbol: [] for symbol in MOVERS_UNIVERSE
    }
    outside = 0
    unreadable = 0
    for row in rows:
        plain = _plain(row)
        if plain is _BAD or not isinstance(plain, dict):
            wire = _wire(row)
            if not isinstance(wire, dict):
                wire = {"unreadable": "value"}
            canonical.append(wire)
            ticker = row.get("ticker") if isinstance(row, Mapping) else None
            if type(ticker) is str and ticker in by_ticker:
                by_ticker[ticker].append({"malformed": True})
            elif type(ticker) is str:
                outside += 1
            else:
                unreadable += 1
            continue
        canonical.append(plain)
        ticker = plain.get("ticker")
        if type(ticker) is not str:
            unreadable += 1
            continue
        if ticker not in by_ticker:
            outside += 1
            continue
        by_ticker[ticker].append(plain)
    canonical.sort(key=canonical_payload_bytes)
    held = {
        symbol: tuple(sorted(by_ticker[symbol], key=canonical_payload_bytes))
        for symbol in MOVERS_UNIVERSE
    }
    return _Prepared(True, held, outside, unreadable, tuple(canonical))


def _alert_rows(flow_alerts: object | None) -> list[object] | None:
    if flow_alerts is None:
        return None
    if isinstance(flow_alerts, Mapping):
        data = flow_alerts.get("data")
        if not isinstance(data, list):
            raise RankingError("flow-alerts-malformed")
        return list(data)
    if isinstance(flow_alerts, Sequence) and not isinstance(flow_alerts, (str, bytes)):
        return list(flow_alerts)
    raise RankingError("flow-alerts-malformed")


def _plain(value: object) -> object:
    if isinstance(value, Mapping):
        built: dict[str, object] = {}
        for key, item in value.items():
            if type(key) is not str:
                return _BAD
            child = _plain(item)
            if child is _BAD:
                return _BAD
            built[key] = child
        return built
    if isinstance(value, (list, tuple)):
        built_list: list[object] = []
        for item in value:
            child = _plain(item)
            if child is _BAD:
                return _BAD
            built_list.append(child)
        return built_list
    if value is None or type(value) in (str, int, bool):
        return value
    return _BAD


def _wire(value: object) -> object:
    """JSON-safe stand-in. Float and Decimal keep a stable text form."""
    if isinstance(value, Mapping):
        built: dict[str, object] = {}
        for key, item in value.items():
            if type(key) is not str:
                return {"unreadable": "key"}
            built[key] = _wire(item)
        return built
    if isinstance(value, (list, tuple)):
        return [_wire(item) for item in value]
    if value is None or type(value) in (str, int, bool):
        return value
    if type(value) is float:
        if value != value or value in (float("inf"), float("-inf")):
            return {"unreadable": "float"}
        return {"unreadable": "float", "text": format(value, ".17g")}
    if type(value) is Decimal:
        return {"unreadable": "Decimal", "text": format(value, "f")}
    return {"unreadable": "value"}


def _view_for(
    row: MoverRow,
    *,
    ranking: RankingConfig,
    admitted: bool,
    prepared: _Prepared,
    as_of_utc: int,
    delay: int | None,
    registry: Registry,
) -> _FlowView:
    if not ranking.flow_enabled:
        return _FlowView("no-view", ("FLOW_DISABLED",), None)
    if not admitted:
        return _FlowView("no-view", ("FLOW_NOT_ADMITTED",), None)
    if not prepared.provided:
        return _FlowView("no-view", ("FLOW_MISSING",), None)
    window = _session_window(registry, row, as_of_utc)
    if window is None:
        return _FlowView("no-view", ("FLOW_NO_SESSION_WINDOW",), None)
    assert delay is not None
    return _score_ticker(
        prepared.by_ticker.get(row.canonical_symbol, ()),
        ticker=row.canonical_symbol,
        as_of_utc=as_of_utc,
        delay=delay,
        window=window,
    )


def _session_window(
    registry: Registry, row: MoverRow, as_of_utc: int
) -> tuple[int, int] | None:
    if row.session_date is None:
        return None
    bounds = registry.rth_bounds_utc(row.canonical_symbol, row.session_date, as_of_utc)
    if bounds is None:
        return None
    return bounds


def _score_ticker(
    alerts: tuple[Mapping[str, object], ...],
    *,
    ticker: str,
    as_of_utc: int,
    delay: int,
    window: tuple[int, int],
) -> _FlowView:
    kept, early_after, early_window, early_malformed = _available(
        alerts, as_of_utc, window
    )
    try:
        scored = score_flow_payload(
            {"data": list(kept)},
            as_of_utc=as_of_utc,
            availability_delay_ns=delay,
            requested_ticker=ticker,
        )
    except FlowError:
        counts = _counts(
            0,
            0,
            0,
            early_after,
            early_window,
            0,
            early_malformed + len(kept),
        )
        return _FlowView("no-view", ("FLOW_MALFORMED_HEAVY",), counts)
    counts = _counts(
        scored.bullish_count,
        scored.bearish_count,
        scored.unclassified_count,
        scored.excluded_after_as_of_count + early_after,
        early_window,
        scored.excluded_ticker_count,
        scored.malformed_count + early_malformed,
    )
    usable = counts.bullish_count + counts.bearish_count + counts.unclassified_count
    if counts.malformed_count > usable:
        return _FlowView("no-view", ("FLOW_MALFORMED_HEAVY",), counts)
    if scored.direction == "bullish-tagged":
        return _FlowView("up", (), counts)
    if scored.direction == "bearish-tagged":
        return _FlowView("down", (), counts)
    reason = {
        "mixed": "FLOW_MIXED",
        "unclassified": "FLOW_UNCLASSIFIED",
        "insufficient": "FLOW_INSUFFICIENT",
    }[scored.direction]
    return _FlowView("no-view", (reason,), counts)


def _available(
    alerts: tuple[Mapping[str, object], ...],
    as_of_utc: int,
    window: tuple[int, int],
) -> tuple[list[Mapping[str, object]], int, int, int]:
    kept: list[Mapping[str, object]] = []
    after = 0
    outside = 0
    malformed = 0
    start, end = window
    for alert in alerts:
        created = alert.get("created_at")
        if type(created) is not str:
            malformed += 1
            continue
        try:
            vendor = vendor_time_ns(created)
        except FlowError:
            malformed += 1
            continue
        if vendor > as_of_utc:
            after += 1
            continue
        if vendor < start or vendor > end:
            outside += 1
            continue
        kept.append(alert)
    return kept, after, outside, malformed


def _counts(
    bullish: int,
    bearish: int,
    unclassified: int,
    after: int,
    window: int,
    other_ticker: int,
    malformed: int,
) -> FlowCounts:
    return FlowCounts(
        bullish_count=bullish,
        bearish_count=bearish,
        unclassified_count=unclassified,
        excluded_after_as_of_count=after,
        excluded_window_count=window,
        excluded_ticker_count=other_ticker,
        malformed_count=malformed,
    )


def _draft(
    price: MoverRow,
    view: _FlowView,
    flow_enabled: bool,
    sentinel: str,
) -> _Draft:
    price_direction = _price_direction(price.trend_state)
    blocked = flow_enabled and sentinel in {"RED", "UNKNOWN"}
    if blocked:
        reasons: tuple[str, ...] = ("SENTINEL_RED_OR_UNKNOWN",)
        agreement: Agreement = "none"
        flow_direction: FlowDirection = "no-view"
        tradability = "abstain"
        precedence = "SENTINEL_RED_OR_UNKNOWN"
    else:
        flow_direction = view.direction
        agreement = _AGREEMENT[(price_direction, flow_direction)]
        reasons = _merged_reasons(price, view, agreement, sentinel)
        if price.tradability == "abstain":
            tradability = "abstain"
            precedence = price.precedence_code
        else:
            # The price print is prior-session delayed end-of-day data.
            tradability = "degraded"
            precedence = "DEGRADED"
            reasons = tuple(sorted(set(reasons) | {"DELAYED_SOURCE"}))
    return _Draft(
        ticker=price.canonical_symbol,
        session_date=price.session_date,
        session=price.session,
        price_direction=price_direction,
        flow_direction=flow_direction,
        agreement=agreement,
        flow_counts=view.counts,
        tradability=tradability,
        precedence_code=precedence,
        reason_codes=reasons,
        session_return=price.session_return,
        gap=price.gap,
        move_atr=price.move_vs_atr,
        rel_volume=price.relative_volume,
        trend_state=price.trend_state,
    )


def _price_direction(trend: str | None) -> PriceDirection:
    if trend == "up":
        return "up"
    if trend == "down":
        return "down"
    return "flat"


def _merged_reasons(
    price: MoverRow,
    view: _FlowView,
    agreement: Agreement,
    sentinel: str,
) -> tuple[str, ...]:
    codes = set(view.reasons)
    if price.tradability == "abstain":
        codes.update(price.reason_codes)
    if sentinel == "AMBER":
        codes.add("SENTINEL_AMBER")
    if agreement == "conflict":
        codes.add("CONFLICT")
    return tuple(sorted(codes))


def _assign_ranks(rows: tuple[_Draft, ...]) -> tuple[RankedTicker, ...]:
    ranked = sorted(
        (row for row in rows if row.tradability != "abstain"),
        key=_order_key,
    )
    held = sorted(
        (row for row in rows if row.tradability == "abstain"),
        key=lambda row: row.ticker,
    )
    ordered = [_ticker(row, index) for index, row in enumerate(ranked, start=1)]
    ordered.extend(_ticker(row, None) for row in held)
    return tuple(ordered)


def _ticker(row: _Draft, rank: int | None) -> RankedTicker:
    return RankedTicker(
        ticker=row.ticker,
        session_date=row.session_date,
        session=row.session,
        price_direction=row.price_direction,
        flow_direction=row.flow_direction,
        agreement=row.agreement,
        flow_counts=row.flow_counts,
        tradability=row.tradability,
        precedence_code=row.precedence_code,
        reason_codes=row.reason_codes,
        rank=rank,
        session_return=row.session_return,
        gap=row.gap,
        move_atr=row.move_atr,
        rel_volume=row.rel_volume,
        trend_state=row.trend_state,
    )


def _order_key(row: _Draft) -> tuple[object, ...]:
    move = row.move_atr
    rel = row.rel_volume
    return (
        _TIER[row.agreement],
        move is None,
        -(abs(move)) if move is not None else Decimal(0),
        rel is None,
        -rel if rel is not None else Decimal(0),
        row.ticker,
    )


def _inputs_sha256(
    *,
    ranking: RankingConfig,
    admitted: bool,
    delay: int | None,
    sentinel: str,
    alerts: tuple[object, ...],
) -> str:
    payload = {
        "alerts": list(alerts),
        "availability_delay_ns": delay,
        "config_sha256": ranking_config_sha256(ranking),
        "flow_admitted": admitted,
        "flow_enabled": ranking.flow_enabled,
        "include_outside_universe": ranking.include_outside_universe,
        "sentinel": sentinel,
    }
    return hashlib.sha256(canonical_payload_bytes(payload)).hexdigest()
