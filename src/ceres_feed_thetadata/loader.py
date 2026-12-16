"""FREE end-of-day loader. Importing it does not open a connection."""

from __future__ import annotations

import datetime as dt
import json
from collections.abc import Mapping
from dataclasses import replace
from decimal import Decimal
from urllib.parse import parse_qsl

from ceres_contracts.contracts import MarketEvent
from ceres_contracts.provider_governance import (
    EntitlementRegistry,
    SourceCapabilityMatrix,
    TimestampContractRegistry,
    require_registered_source,
)
from ceres_contracts.storage_contracts import StorageRecord
from ceres_registry import Registry

from .availability import open_session_dates, session_availability
from .client import (
    _PROCESS_GATE,
    INDEX_SYMBOLS,
    InFlightGate,
    Transport,
    _loopback_get,
    build_url,
    load_terminal_config,
    require_free_eod_path,
)
from .models import Asset, EodBar, LoaderError, TerminalConfig

_OPTION_FIELDS = (
    "close",
    "count",
    "created",
    "expiration",
    "high",
    "low",
    "open",
    "right",
    "strike",
    "symbol",
    "volume",
)
_STOCK_FIELDS = ("close", "count", "created", "high", "low", "open", "volume")


class ThetaDataEodLoader:
    """Read free end-of-day reports from a local Theta Terminal."""

    def __init__(
        self,
        *,
        capabilities: SourceCapabilityMatrix,
        entitlements: EntitlementRegistry,
        timestamps: TimestampContractRegistry,
        registry: Registry,
        config: TerminalConfig | None = None,
        transport: Transport | None = None,
        connect: bool = False,
    ) -> None:
        self._capabilities = capabilities
        self._entitlements = entitlements
        self._timestamps = timestamps
        self._registry = registry
        self._config = config or load_terminal_config()
        # This loader waits at min(config, 4). The shared gate is the
        # process ceiling of 4, so another loader cannot use the spare.
        self.gate = InFlightGate(self._config.max_in_flight)
        self.process_gate = _PROCESS_GATE
        if transport is not None and connect:
            raise LoaderError("transport-conflict")
        if connect:
            self._transport: Transport = _loopback_get
        elif transport is None:
            self._transport = _refuse_network
        else:
            self._transport = transport

    def load(
        self,
        *,
        asset: Asset,
        symbol: str,
        canonical_symbol: str,
        start_date: dt.date,
        end_date: dt.date,
        as_of_utc: int,
        received_time_utc: int,
        correlation_id: str,
        expiration: dt.date | None = None,
        strike: str | None = None,
        right: str | None = None,
    ) -> tuple[EodBar, ...]:
        if not isinstance(correlation_id, str) or not correlation_id.strip():
            raise LoaderError("correlation-missing")
        delay_seconds, publication_local = self._admit(
            as_of_utc=as_of_utc,
            start_date=start_date,
            end_date=end_date,
        )
        if asset not in {"stock", "option"}:
            raise LoaderError("paid-endpoint-refused")
        if asset == "stock" and symbol.upper() in INDEX_SYMBOLS:
            raise LoaderError("index-not-free")
        if asset == "option" and right not in {None, "call", "put"}:
            raise LoaderError("invalid-right")
        path = (
            "/v3/option/history/eod" if asset == "option" else "/v3/stock/history/eod"
        )
        require_free_eod_path(path)
        query = {
            "end_date": end_date.strftime("%Y%m%d"),
            "format": "json",
            "start_date": start_date.strftime("%Y%m%d"),
            "symbol": symbol,
        }
        if asset == "option":
            query["expiration"] = (
                "*" if expiration is None else expiration.strftime("%Y%m%d")
            )
            if strike is not None:
                query["strike"] = strike
            if right is not None:
                query["right"] = right
        open_days = open_session_dates(
            self._registry,
            canonical_symbol,
            symbol,
            start_date,
            end_date,
            as_of_utc=as_of_utc,
        )
        url = build_url(self._config, path, query)
        if self._transport is _loopback_get:
            body = _loopback_get(url, loader_gate=self.gate)
        else:
            with self.gate, self.process_gate:
                body = self._transport(url)
        rows = _decode_rows(body)
        if not rows:
            raise LoaderError("empty-report")
        bars = [
            self._bar(
                row,
                asset=asset,
                symbol=symbol,
                canonical_symbol=canonical_symbol,
                start_date=start_date,
                end_date=end_date,
                expiration=expiration,
                as_of_utc=as_of_utc,
                received_time_utc=received_time_utc,
                delay_seconds=delay_seconds,
                publication_local=publication_local,
            )
            for row in rows
        ]
        ordered = tuple(
            sorted(
                bars,
                key=lambda bar: (
                    bar.session_date.toordinal(),
                    "" if bar.expiration is None else bar.expiration.isoformat(),
                    "" if bar.strike is None else format(bar.strike, "f"),
                    bar.right or "",
                    bar.source_symbol,
                ),
            )
        )
        _require_unique(ordered)
        present = {bar.session_date for bar in ordered}
        if any(day not in present for day in open_days):
            raise LoaderError("partial-report")
        return tuple(
            replace(bar, sequence_number=index) for index, bar in enumerate(ordered)
        )

    def to_market_event(self, bar: EodBar, correlation_id: str) -> MarketEvent:
        if not correlation_id:
            raise LoaderError("correlation-missing")
        policy = self._entitlement().entitlement_policy
        return MarketEvent(
            schema_version="1.0.0",
            event_id=contract_event_id(bar),
            correlation_id=correlation_id,
            event_type="bar",
            source="thetadata",
            source_symbol=bar.source_symbol,
            canonical_symbol=bar.canonical_symbol,
            event_time_utc=bar.event_time_utc,
            provider_time_utc=bar.provider_time_utc,
            received_time_utc=bar.received_time_utc,
            available_time_utc=bar.available_time_utc,
            sequence_number=bar.sequence_number,
            quality_state="green",
            entitlement_policy=policy,
            raw_payload_ref=None,
        )

    def to_storage_record(
        self,
        bar: EodBar,
        correlation_id: str,
        *,
        as_of_utc: int,
    ) -> StorageRecord:
        """In-memory normalized envelope. This method does not write storage."""
        if not self._entitlement().allows_storage(as_of_utc):
            raise LoaderError("storage-refused")
        event = self.to_market_event(bar, correlation_id)
        return StorageRecord(
            schema_version="1.0.0",
            storage_layer="silver",
            data_classification="normalized",
            source=event.source,
            record_type="free-plan",
            record_id=event.event_id,
            correlation_id=event.correlation_id,
            source_symbol=event.source_symbol,
            canonical_symbol=event.canonical_symbol,
            sequence_number=event.sequence_number,
            revision=0,
            event_time_utc=event.event_time_utc,
            provider_time_utc=event.provider_time_utc,
            received_time_utc=event.received_time_utc,
            available_time_utc=event.available_time_utc,
            entitlement_policy=event.entitlement_policy,
            payload_json=event.model_dump_json(),
        )

    def _admit(
        self,
        *,
        as_of_utc: int,
        start_date: dt.date,
        end_date: dt.date,
    ) -> tuple[int, str]:
        if end_date < start_date:
            raise LoaderError("invalid-range")
        try:
            row = require_registered_source("thetadata", self._capabilities)
        except ValueError:
            raise LoaderError("source-not-enabled") from None
        if row.paid_endpoints != "refused" or row.intraday is not False:
            raise LoaderError("paid-endpoint-refused")
        if row.history_start is None:
            raise LoaderError("history-start-missing")
        history_start = dt.date.fromisoformat(row.history_start)
        if start_date < history_start or end_date < history_start:
            raise LoaderError("before-history-start")
        if not row.evaluated_at_utc <= as_of_utc < row.expires_at_utc:
            raise LoaderError("source-not-effective")
        feed = next(
            (item for item in row.feeds if item.instrument == "free-plan"),
            None,
        )
        if feed is None or feed.freshness != "end-of-day" or feed.delay_seconds <= 0:
            raise LoaderError("delay-missing")
        contract = next(
            (
                item
                for item in self._timestamps.contracts
                if item.source == "thetadata" and item.record_type == "free-plan"
            ),
            None,
        )
        if (
            contract is None
            or contract.availability_rule != "next-session"
            or contract.availability_delay_seconds != feed.delay_seconds
        ):
            raise LoaderError("availability-rule-mismatch")
        available = next(
            (
                mapping
                for mapping in contract.mappings
                if mapping.canonical_field == "available_time_utc"
            ),
            None,
        )
        if available is None or available.mapping_kind != "next-session":
            raise LoaderError("availability-rule-mismatch")
        entitlement = self._entitlement()
        if entitlement.entitlement_policy != row.entitlement_policy:
            raise LoaderError("source-policy-mismatch")
        if (
            entitlement.trading != "forbidden"
            or entitlement.redistribution_right != "denied"
            or entitlement.provider_payload_right != "denied"
            or entitlement.delay_seconds != feed.delay_seconds
        ):
            raise LoaderError("entitlement-refused")
        if not entitlement.reviewed_at_utc <= as_of_utc < entitlement.expires_at_utc:
            raise LoaderError("source-not-effective")
        publication = contract.report_publication_local
        if publication is None:
            raise LoaderError("publication-missing")
        for field_name in ("event_time_utc", "provider_time_utc"):
            mapping = next(
                (
                    item
                    for item in contract.mappings
                    if item.canonical_field == field_name
                ),
                None,
            )
            if (
                mapping is None
                or mapping.mapping_kind != "session-date"
                or mapping.precision != "date-only"
                or mapping.timezone != "America/New_York"
            ):
                raise LoaderError("timestamp-contract-mismatch")
        return feed.delay_seconds, publication

    def _entitlement(self):
        matches = [
            record
            for record in self._entitlements.records
            if record.source == "thetadata"
        ]
        if len(matches) != 1:
            raise LoaderError("entitlement-refused")
        return matches[0]

    def _bar(
        self,
        row: Mapping[str, object],
        *,
        asset: Asset,
        symbol: str,
        canonical_symbol: str,
        start_date: dt.date,
        end_date: dt.date,
        expiration: dt.date | None,
        as_of_utc: int,
        received_time_utc: int,
        delay_seconds: int,
        publication_local: str,
    ) -> EodBar:
        if asset == "option":
            _require_fields(row, _OPTION_FIELDS)
            if row["symbol"] != symbol:
                raise LoaderError("symbol-mismatch")
            row_expiration = _date_value(row["expiration"])
            if expiration is not None and row_expiration != expiration:
                raise LoaderError("expiration-mismatch")
            right = row["right"]
            if right not in {"call", "put"}:
                raise LoaderError("invalid-right")
            strike = _decimal(row["strike"])
        else:
            _require_fields(row, _STOCK_FIELDS)
            if "symbol" in row and row["symbol"] != symbol:
                raise LoaderError("symbol-mismatch")
            row_expiration = None
            right = None
            strike = None
        session_date = _report_date(row["created"])
        if session_date < start_date or session_date > end_date:
            raise LoaderError("report-outside-range")
        open_price = _decimal(row["open"])
        high = _decimal(row["high"])
        low = _decimal(row["low"])
        close = _decimal(row["close"])
        _require_ohlc(open_price, high, low, close)
        availability = session_availability(
            self._registry,
            canonical_symbol,
            session_date,
            vendor_symbol=symbol,
            as_of_utc=as_of_utc,
            delay_seconds=delay_seconds,
            received_time_utc=received_time_utc,
            publication_local=publication_local,
        )
        return EodBar(
            asset=asset,
            session_date=session_date,
            canonical_symbol=canonical_symbol,
            source_symbol=symbol,
            expiration=row_expiration,
            strike=strike,
            right=right if isinstance(right, str) else None,
            open=open_price,
            high=high,
            low=low,
            close=close,
            volume=_count(row["volume"]),
            vendor_count=_count(row["count"]),
            close_utc=availability.close_utc,
            next_rth_open_utc=availability.next_rth_open_utc,
            formula_time_utc=availability.formula_time_utc,
            event_time_utc=availability.session_date_utc,
            provider_time_utc=availability.session_date_utc,
            received_time_utc=received_time_utc,
            available_time_utc=availability.available_time_utc,
            sequence_number=0,
        )


def contract_event_id(bar: EodBar) -> str:
    """Identity of one contract session. A per-request sequence is not part of it."""
    expiration = "none" if bar.expiration is None else bar.expiration.strftime("%Y%m%d")
    strike = "none" if bar.strike is None else _plain_decimal(bar.strike)
    right = bar.right or "none"
    identity = "-".join(
        (
            bar.asset,
            bar.source_symbol,
            bar.session_date.strftime("%Y%m%d"),
            expiration,
            strike,
            right,
        )
    )
    return f"bar:{identity}"


def _require_unique(bars: tuple[EodBar, ...]) -> None:
    seen: set[tuple[dt.date, dt.date | None, str, str, str]] = set()
    for bar in bars:
        key = (
            bar.session_date,
            bar.expiration,
            "none" if bar.strike is None else _plain_decimal(bar.strike),
            bar.right or "none",
            bar.source_symbol,
        )
        if key in seen:
            raise LoaderError("duplicate-row")
        seen.add(key)


def _require_ohlc(
    open_price: Decimal, high: Decimal, low: Decimal, close: Decimal
) -> None:
    if (
        high < low
        or high < open_price
        or high < close
        or low > open_price
        or low > close
    ):
        raise LoaderError("invalid-bar")


def _plain_decimal(value: Decimal) -> str:
    text = format(value, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text or "0"


def _refuse_network(_url: str) -> bytes:
    raise LoaderError("network-not-enabled")


def _decode_rows(body: bytes) -> list[Mapping[str, object]]:
    try:
        payload = json.loads(body.decode("utf-8"), parse_float=Decimal)
    except (UnicodeError, json.JSONDecodeError, ValueError):
        raise LoaderError("invalid-report") from None
    if not isinstance(payload, list):
        raise LoaderError("invalid-report")
    rows: list[Mapping[str, object]] = []
    for item in payload:
        if not isinstance(item, Mapping):
            raise LoaderError("invalid-report")
        rows.append(item)
    return rows


def _require_fields(row: Mapping[str, object], fields: tuple[str, ...]) -> None:
    missing = [name for name in fields if name not in row]
    if missing:
        raise LoaderError("invalid-report")


def _report_date(value: object) -> dt.date:
    if not isinstance(value, str) or len(value) < 10:
        raise LoaderError("invalid-report-date")
    try:
        return dt.date.fromisoformat(value[:10])
    except ValueError:
        raise LoaderError("invalid-report-date") from None


def _date_value(value: object) -> dt.date:
    if not isinstance(value, str):
        raise LoaderError("invalid-report")
    try:
        return dt.date.fromisoformat(value[:10])
    except ValueError:
        raise LoaderError("invalid-report") from None


def _decimal(value: object) -> Decimal:
    if isinstance(value, bool) or not isinstance(value, (str, int, Decimal)):
        raise LoaderError("invalid-number")
    try:
        number = Decimal(value)
    except (ArithmeticError, ValueError):
        raise LoaderError("invalid-number") from None
    if not number.is_finite() or number < 0:
        raise LoaderError("invalid-number")
    return number


def _count(value: object) -> int:
    if type(value) is not int or value < 0:
        raise LoaderError("invalid-number")
    return value


def quoted_pairs(url: str) -> dict[str, str]:
    """Sorted query pairs from a built URL, for tests."""
    _prefix, _question, query = url.partition("?")
    return dict(parse_qsl(query, keep_blank_values=True))
