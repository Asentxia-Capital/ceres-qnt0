"""Load the effective-dated instrument registry and answer calendar queries."""

from __future__ import annotations

import datetime as dt
import json
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlparse
from zoneinfo import ZoneInfo

from pydantic import BaseModel, ValidationError

from ceres_contracts.contracts import (
    InstrumentDefinition,
    parse_exact_decimal,
)

from .errors import (
    DefinitionNotEffective,
    OpenValidityError,
    RegistryError,
    RevisionError,
    UnverifiedFactError,
)
from .models import (
    CalendarDocument,
    InstrumentDocument,
    LocalDateTime,
    RegistryModel,
    TickSchedule,
)
from .resolve import (
    assert_default_partition,
    classify_session,
    is_expiration_date,
    is_session_open,
    last_trading_end_utc,
    next_verified_rth_open,
    verified_rth_bounds,
)
from .timeutil import _require_ns, local_day_bounds, local_to_utc_ns, parse_iso_date

_DATA_DIR = Path(__file__).resolve().parent / "data"
_ALLOWED_HOSTS = frozenset(
    {
        "www.cboe.com",
        "cdn.cboe.com",
        "www.cmegroup.com",
        "www.nyse.com",
        "www.nasdaq.com",
        "ir.theice.com",
        "nasdaqtrader.com",
        "www.nasdaqtrader.com",
    }
)


class ResolvedCalendar(RegistryModel):
    document: CalendarDocument
    effective_from_utc: int
    effective_to_utc: int | None
    invalidated_by: str | None = None


class ResolvedInstrument(RegistryModel):
    document: InstrumentDocument
    effective_from_utc: int
    effective_to_utc: int | None
    invalidated_by: str | None = None


class Registry:
    """Effective-dated instruments and the calendars they cite."""

    def __init__(
        self,
        calendars: tuple[ResolvedCalendar, ...],
        instruments: tuple[ResolvedInstrument, ...],
    ) -> None:
        self._calendars = _group(calendars)
        self._instruments = _group(instruments)
        self._symbols: dict[str, str] = {}
        _assert_unique_ids(self._calendars, self._instruments)
        for series_id, revisions in self._instruments.items():
            symbol = revisions[0].document.canonical_symbol
            if symbol in self._symbols:
                raise RevisionError(f"duplicate canonical symbol {symbol}")
            self._symbols[symbol] = series_id
        for revisions in self._instruments.values():
            series = revisions[0].document.session_calendar_series
            if series is not None and series not in self._calendars:
                raise RegistryError(f"missing session calendar {series}")

    @classmethod
    def load(cls, root: Path | None = None) -> Registry:
        data_root = _DATA_DIR if root is None else root
        calendars = _load_models(data_root / "calendars", CalendarDocument)
        instruments = _load_models(data_root / "instruments", InstrumentDocument)
        return cls(
            tuple(_resolve_calendar(item) for item in calendars),
            tuple(_resolve_instrument(item) for item in instruments),
        )

    def symbols(self) -> tuple[str, ...]:
        return tuple(sorted(self._symbols))

    def select_instrument(self, symbol: str, as_of_utc_ns: int) -> ResolvedInstrument:
        _require_ns(as_of_utc_ns)
        series_id = self._symbols.get(symbol)
        if series_id is None:
            for candidate, revisions in self._instruments.items():
                if revisions[0].document.series_id == symbol:
                    series_id = candidate
                    break
        if series_id is None:
            raise DefinitionNotEffective(f"no instrument {symbol}")
        return _select(self._instruments[series_id], as_of_utc_ns, symbol)

    def select_calendar(self, series_id: str, as_of_utc_ns: int) -> ResolvedCalendar:
        _require_ns(as_of_utc_ns)
        revisions = self._calendars.get(series_id)
        if revisions is None:
            raise DefinitionNotEffective(f"no calendar {series_id}")
        return _select(revisions, as_of_utc_ns, series_id)

    def calendar_coverage_starts(self, series_id: str) -> tuple[dt.date, ...]:
        """Coverage starts of loaded revisions for one calendar series.

        Callers use this after ``select_calendar`` misses, to tell a date
        before every loaded window from a registry that has no revisions.
        An unknown series returns an empty tuple.
        """
        revisions = self._calendars.get(series_id, ())
        return tuple(
            dt.date.fromisoformat(revision.document.coverage_start)
            for revision in revisions
        )

    def session_at(self, symbol: str, as_of_utc_ns: int) -> str:
        _require_ns(as_of_utc_ns)
        calendar = self._calendar_for(symbol, as_of_utc_ns)
        return classify_session(calendar.document, as_of_utc_ns)

    def is_session_open(self, symbol: str, kind: str, as_of_utc_ns: int) -> bool:
        _require_ns(as_of_utc_ns)
        calendar = self._calendar_for(symbol, as_of_utc_ns)
        return is_session_open(calendar.document, kind, as_of_utc_ns)

    def multiplier(self, symbol: str, as_of_utc_ns: int) -> Decimal:
        _require_ns(as_of_utc_ns)
        fact = self.select_instrument(symbol, as_of_utc_ns).document.multiplier
        if fact.status != "verified" or fact.value is None:
            raise UnverifiedFactError(
                fact.fact_id, fact.note or "multiplier unverified"
            )
        return parse_exact_decimal(fact.value)

    def tick_size(
        self,
        symbol: str,
        as_of_utc_ns: int,
        premium: Decimal | None = None,
    ) -> Decimal:
        _require_ns(as_of_utc_ns)
        if premium is not None:
            _require_premium(premium)
        schedule = self.select_instrument(symbol, as_of_utc_ns).document.tick_schedule
        if schedule.status != "verified":
            raise UnverifiedFactError(
                schedule.fact_id, schedule.note or "tick unverified"
            )
        return _tick_for_premium(schedule, premium)

    def settlement_timing(self, symbol: str, as_of_utc_ns: int) -> str:
        _require_ns(as_of_utc_ns)
        spec = self._settlement(symbol, as_of_utc_ns)
        if spec.timing is not None:
            return spec.timing
        detail = spec.timing_detail
        if detail is not None and detail.status != "verified":
            raise UnverifiedFactError(
                detail.fact_id,
                detail.note or "settlement timing is not verified",
            )
        raise UnverifiedFactError(spec.fact_id, "settlement timing is not verified")

    def settlement_value_reference(self, symbol: str, as_of_utc_ns: int) -> str:
        _require_ns(as_of_utc_ns)
        spec = self._settlement(symbol, as_of_utc_ns)
        if spec.value_reference is None:
            raise UnverifiedFactError(spec.fact_id, "settlement value is not verified")
        return spec.value_reference

    def require_rounding_mode(self, symbol: str, as_of_utc_ns: int) -> str:
        _require_ns(as_of_utc_ns)
        spec = self._settlement(symbol, as_of_utc_ns)
        rounding = spec.rounding
        if rounding is None or rounding.status != "verified" or rounding.value is None:
            fact_id = rounding.fact_id if rounding is not None else spec.fact_id
            note = rounding.note if rounding is not None else "rounding is not verified"
            raise UnverifiedFactError(fact_id, note or "rounding is not verified")
        return rounding.value

    def is_expiration(self, symbol: str, as_of_utc_ns: int, day: dt.date) -> bool:
        _require_ns(as_of_utc_ns)
        instrument = self.select_instrument(symbol, as_of_utc_ns)
        calendar = self._calendar_for(symbol, as_of_utc_ns)
        return is_expiration_date(instrument.document, calendar.document, day)

    def last_trading_end_utc(
        self,
        symbol: str,
        as_of_utc_ns: int,
        expiration: dt.date,
    ) -> int:
        _require_ns(as_of_utc_ns)
        instrument = self.select_instrument(symbol, as_of_utc_ns)
        calendar = self._calendar_for(symbol, as_of_utc_ns)
        return last_trading_end_utc(instrument.document, calendar.document, expiration)

    def rth_bounds_utc(
        self,
        symbol: str,
        day: dt.date,
        as_of_utc_ns: int,
    ) -> tuple[int, int] | None:
        """Verified RTH start and end for one civil date, or None if closed."""
        _require_ns(as_of_utc_ns)
        if not isinstance(day, dt.date):
            raise RegistryError("RTH bounds require a date")
        calendar = self._calendar_for(symbol, as_of_utc_ns)
        return verified_rth_bounds(calendar.document, day)

    def next_rth_open_utc(
        self,
        symbol: str,
        after_utc_ns: int,
        as_of_utc_ns: int,
    ) -> int:
        """Next verified RTH open strictly after `after_utc_ns`."""
        _require_ns(as_of_utc_ns)
        calendar = self._calendar_for(symbol, as_of_utc_ns)
        return next_verified_rth_open(calendar.document, after_utc_ns)

    def to_instrument_definition(
        self,
        symbol: str,
        as_of_utc_ns: int,
        premium: Decimal | None = None,
    ) -> InstrumentDefinition:
        _require_ns(as_of_utc_ns)
        if premium is not None:
            _require_premium(premium)
        resolved = self.select_instrument(symbol, as_of_utc_ns)
        if resolved.effective_to_utc is None:
            raise OpenValidityError(
                "open-ended registry validity is not written as a contract end"
            )
        document = resolved.document
        style = document.settlement_style
        if style.status != "verified" or style.value not in {"cash", "physical"}:
            raise UnverifiedFactError(
                style.fact_id,
                style.note or "settlement style is not verified",
            )
        if document.source is None:
            raise UnverifiedFactError(document.series_id, "source URL is not verified")
        if document.currency.status != "verified":
            raise UnverifiedFactError(
                document.currency.fact_id,
                document.currency.note or "currency is not verified",
            )
        return InstrumentDefinition(
            schema_version="1.0.0",
            instrument_id=document.instrument_id,
            canonical_symbol=document.canonical_symbol,
            source_symbol=document.source_symbol,
            product_type=document.product_type,
            multiplier=self.multiplier(symbol, as_of_utc_ns),
            tick_size=self.tick_size(symbol, as_of_utc_ns, premium),
            currency="USD",
            settlement_style=style.value,
            expiration_utc=None,
            effective_from_utc=resolved.effective_from_utc,
            effective_to_utc=resolved.effective_to_utc,
            source=document.source,
        )

    def unverified_fact_ids(self) -> tuple[str, ...]:
        found: list[str] = []
        for revisions in self._calendars.values():
            for revision in revisions:
                _collect_unverified(revision.document, found)
        for revisions in self._instruments.values():
            for revision in revisions:
                _collect_unverified(revision.document, found)
        return tuple(sorted(set(found)))

    def _settlement(self, symbol: str, as_of_utc_ns: int):
        spec = self.select_instrument(symbol, as_of_utc_ns).document.settlement
        if spec.status != "verified":
            raise UnverifiedFactError(
                spec.fact_id,
                spec.note or "settlement is not verified",
            )
        return spec

    def _calendar_for(self, symbol: str, as_of_utc_ns: int) -> ResolvedCalendar:
        instrument = self.select_instrument(symbol, as_of_utc_ns)
        session = instrument.document.session
        if session is not None and session.status == "todo-verify":
            raise UnverifiedFactError(
                session.fact_id, session.note or "session unverified"
            )
        series = instrument.document.session_calendar_series
        if series is None:
            fact_id = (
                session.fact_id
                if session is not None
                else instrument.document.series_id
            )
            raise UnverifiedFactError(fact_id, "no session calendar is configured")
        return self.select_calendar(series, as_of_utc_ns)


def _group[T: ResolvedCalendar | ResolvedInstrument](
    items: tuple[T, ...],
) -> dict[str, tuple[T, ...]]:
    grouped: dict[str, list[T]] = {}
    for item in items:
        grouped.setdefault(item.document.series_id, []).append(item)
    return {
        series_id: tuple(_link(revisions)) for series_id, revisions in grouped.items()
    }


def _link[T: ResolvedCalendar | ResolvedInstrument](
    revisions: list[T],
) -> tuple[T, ...]:
    _assert_series_identity(revisions)
    ordered = sorted(revisions, key=lambda item: item.effective_from_utc)
    linked: list[T] = []
    for index, item in enumerate(ordered):
        successor = ordered[index + 1] if index + 1 < len(ordered) else None
        end = item.effective_to_utc
        if end is not None and end <= item.effective_from_utc:
            raise RevisionError("validity window is empty")
        if successor is not None and end is None:
            raise RevisionError("an open revision overlaps its successor")
        if (
            successor is not None
            and end is not None
            and successor.effective_from_utc < end
        ):
            raise RevisionError("revision windows overlap")
        invalidated = item.invalidated_by
        abuts = (
            successor is not None
            and end is not None
            and successor.effective_from_utc == end
        )
        if abuts and successor is not None:
            if invalidated not in (None, successor.document.revision_id):
                raise RevisionError("invalidated_by does not match the successor")
            invalidated = successor.document.revision_id
        elif invalidated is not None:
            raise RevisionError("invalidated_by is set without an abutting successor")
        linked.append(item.model_copy(update={"invalidated_by": invalidated}))
    return tuple(linked)


def _select[T: ResolvedCalendar | ResolvedInstrument](
    revisions: tuple[T, ...],
    as_of_utc_ns: int,
    label: str,
) -> T:
    matches = [
        item
        for item in revisions
        if item.effective_from_utc <= as_of_utc_ns
        and (item.effective_to_utc is None or as_of_utc_ns < item.effective_to_utc)
    ]
    if len(matches) != 1:
        raise DefinitionNotEffective(f"{label} is not effective at {as_of_utc_ns}")
    return matches[0]


def _resolve_calendar(document: CalendarDocument) -> ResolvedCalendar:
    _validate_calendar_document(document)
    return ResolvedCalendar(
        document=document,
        effective_from_utc=_stamp_to_ns(document.effective_from_local),
        effective_to_utc=_optional_stamp(document.effective_to_local),
        invalidated_by=None,
    )


def _resolve_instrument(document: InstrumentDocument) -> ResolvedInstrument:
    _validate_instrument_document(document)
    return ResolvedInstrument(
        document=document,
        effective_from_utc=_stamp_to_ns(document.effective_from_local),
        effective_to_utc=_optional_stamp(document.effective_to_local),
        invalidated_by=document.invalidated_by,
    )


def _validate_calendar_document(document: CalendarDocument) -> None:
    if document.effective_from_local.timezone != document.timezone:
        raise RegistryError("calendar validity timezone must match the session zone")
    start = parse_iso_date(document.coverage_start)
    end = parse_iso_date(document.coverage_end)
    if start >= end:
        raise RegistryError("calendar coverage is empty")
    seen: set[str] = set()
    for holiday in document.holidays:
        if holiday.date in seen:
            raise RegistryError(f"duplicate holiday {holiday.date}")
        seen.add(holiday.date)
        holiday_day = parse_iso_date(holiday.date)
        if holiday_day < start or holiday_day >= end:
            raise RegistryError("holiday falls outside coverage")
    kinds = {session.kind for session in document.sessions}
    for exception in document.session_exceptions:
        day = parse_iso_date(exception.date)
        if exception.date in seen or not start <= day < end:
            raise RegistryError(
                "session exception date is repeated or outside coverage"
            )
        seen.add(exception.date)
        if not set(exception.overrides) <= kinds:
            raise RegistryError("session exception references an absent session")
        day_start, day_end = local_day_bounds(day, ZoneInfo(document.timezone))
        for override in exception.overrides.values():
            for window in override.windows:
                left = local_to_utc_ns(
                    parse_iso_date(window.start_date),
                    window.start_local,
                    ZoneInfo(document.timezone),
                )
                right = local_to_utc_ns(
                    parse_iso_date(window.end_date),
                    window.end_local,
                    ZoneInfo(document.timezone),
                )
                if not day_start <= left < right <= day_end:
                    raise RegistryError(
                        "exception window must stay within its civil date"
                    )
        rth = exception.overrides.get("rth")
        if rth is not None and rth.status == "verified" and rth.windows:
            defaults = [
                window
                for session in document.sessions
                if session.kind == "rth" and session.status == "verified"
                for window in session.windows
                if window.start_weekday == day.weekday()
                and window.end_weekday == day.weekday()
            ]
            if not defaults:
                raise RegistryError("RTH exception needs a verified same-day default")
            zone = ZoneInfo(document.timezone)
            regular_end = max(local_to_utc_ns(day, w.end_local, zone) for w in defaults)
            actual_end = max(
                local_to_utc_ns(parse_iso_date(w.end_date), w.end_local, zone)
                for w in rth.windows
            )
            if exception.early_close != (actual_end < regular_end):
                raise RegistryError("early-close flag must match the RTH end")
    assert_default_partition(document)


def _validate_instrument_document(document: InstrumentDocument) -> None:
    if document.source is not None:
        host = urlparse(document.source).hostname
        if urlparse(document.source).scheme != "https" or host not in _ALLOWED_HOSTS:
            raise RegistryError("instrument source must be an allowlisted exchange URL")
    schedule = document.tick_schedule
    if schedule.status != "verified":
        return
    relations = [tier.relation for tier in schedule.tiers]
    if relations == ["all"]:
        return
    if len(schedule.tiers) == 2 and set(relations) == {"lt", "gte"}:
        bounds = {tier.bound for tier in schedule.tiers}
        if len(bounds) == 1:
            return
    raise RegistryError("tick tiers must partition every premium")


def _require_premium(premium: object) -> Decimal:
    if not isinstance(premium, Decimal) or not premium.is_finite():
        raise RegistryError("premium must be a finite Decimal")
    return premium


def _tick_for_premium(schedule: TickSchedule, premium: Decimal | None) -> Decimal:
    if premium is not None:
        premium = _require_premium(premium)
    if len(schedule.tiers) == 1 and schedule.tiers[0].relation == "all":
        return parse_exact_decimal(schedule.tiers[0].tick)
    if premium is None:
        raise RegistryError("a tiered tick schedule requires a premium")
    if premium < 0:
        raise RegistryError("premium cannot be negative")
    matches: list[Decimal] = []
    for tier in schedule.tiers:
        tick = parse_exact_decimal(tier.tick)
        if tier.relation == "all":
            matches.append(tick)
            continue
        if tier.bound is None:
            raise RegistryError("bounded tick tier is missing its bound")
        bound = parse_exact_decimal(tier.bound)
        if tier.relation == "lt" and premium < bound:
            matches.append(tick)
        elif tier.relation == "gte" and premium >= bound:
            matches.append(tick)
    if len(matches) != 1:
        raise RegistryError("premium does not match exactly one tick tier")
    return matches[0]


def _stamp_to_ns(stamp: LocalDateTime) -> int:
    try:
        zone = ZoneInfo(stamp.timezone)
    except Exception as error:
        raise RegistryError("validity timezone is not available") from error
    return local_to_utc_ns(parse_iso_date(stamp.date), stamp.time, zone)


def _optional_stamp(stamp: LocalDateTime | None) -> int | None:
    if stamp is None:
        return None
    return _stamp_to_ns(stamp)


def _load_models[T: BaseModel](directory: Path, model: type[T]) -> tuple[T, ...]:
    if not directory.is_dir():
        raise RegistryError(f"missing registry directory {directory}")
    loaded: list[T] = []
    for path in sorted(directory.glob("*.json")):
        try:
            payload = json.loads(
                path.read_text(encoding="utf-8"),
                object_pairs_hook=_reject_duplicate_keys,
            )
            loaded.append(model.model_validate(payload))
        except (OSError, json.JSONDecodeError, ValidationError, ValueError) as error:
            raise RegistryError(f"invalid registry file {path.name}") from error
    if not loaded:
        raise RegistryError(f"no registry documents in {directory}")
    return tuple(loaded)


def _collect_unverified(value: object, found: list[str]) -> None:
    if isinstance(value, BaseModel):
        status = getattr(value, "status", None)
        fact_id = getattr(value, "fact_id", None)
        if status == "todo-verify" and isinstance(fact_id, str):
            found.append(fact_id)
        adjustment = getattr(value, "holiday_adjustment_status", None)
        adjustment_id = getattr(value, "holiday_adjustment_fact_id", None)
        if adjustment == "todo-verify" and isinstance(adjustment_id, str):
            found.append(adjustment_id)
        holiday_status = getattr(value, "holiday_calendar_status", None)
        holiday_id = getattr(value, "holiday_fact_id", None)
        if holiday_status == "todo-verify" and isinstance(holiday_id, str):
            found.append(holiday_id)
        for name in type(value).model_fields:
            _collect_unverified(getattr(value, name), found)
    elif isinstance(value, dict):
        for key in sorted(value):
            _collect_unverified(value[key], found)
    elif isinstance(value, (list, tuple)):
        for item in value:
            _collect_unverified(item, found)


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    payload: dict[str, object] = {}
    for key, value in pairs:
        if key in payload:
            raise ValueError(f"duplicate JSON key {key}")
        payload[key] = value
    return payload


def _assert_series_identity(
    revisions: list[ResolvedCalendar | ResolvedInstrument],
) -> None:
    revision_ids = [item.document.revision_id for item in revisions]
    if len(revision_ids) != len(set(revision_ids)):
        raise RevisionError("duplicate revision_id in a series")
    first = revisions[0].document
    if not isinstance(first, InstrumentDocument):
        return
    instrument_ids = [item.document.instrument_id for item in revisions]
    if len(instrument_ids) != len(set(instrument_ids)):
        raise RevisionError("duplicate instrument_id in a series")
    for item in revisions[1:]:
        other = item.document
        if not isinstance(other, InstrumentDocument):
            continue
        if (
            other.canonical_symbol != first.canonical_symbol
            or other.source_symbol != first.source_symbol
            or other.product_type != first.product_type
        ):
            raise RevisionError("instrument identity drifts across revisions")


def _assert_unique_ids(
    calendars: dict[str, tuple[ResolvedCalendar, ...]],
    instruments: dict[str, tuple[ResolvedInstrument, ...]],
) -> None:
    revision_ids: list[str] = []
    instrument_ids: list[str] = []
    for revisions in calendars.values():
        revision_ids.extend(item.document.revision_id for item in revisions)
    for revisions in instruments.values():
        for item in revisions:
            revision_ids.append(item.document.revision_id)
            instrument_ids.append(item.document.instrument_id)
    if len(revision_ids) != len(set(revision_ids)):
        raise RevisionError("duplicate revision_id")
    if len(instrument_ids) != len(set(instrument_ids)):
        raise RevisionError("duplicate instrument_id")


def load_registry(root: Path | None = None) -> Registry:
    return Registry.load(root)
