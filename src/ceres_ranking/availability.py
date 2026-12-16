"""Free end-of-day availability, computed by the ThetaData rule."""

from __future__ import annotations

from datetime import date
from functools import lru_cache
from pathlib import Path

from ceres_contracts.provider_governance import (
    SourceCapabilityMatrix,
    TimestampContractRegistry,
    load_yaml_model,
)
from ceres_feed_thetadata.availability import session_availability
from ceres_registry import Registry

from .models import RankingError

_CONFIG = Path(__file__).resolve().parents[2] / "config"


@lru_cache(maxsize=1)
def free_eod_clock() -> tuple[int, str]:
    """Declared delay and publication clock from the versioned contracts."""
    capabilities = load_yaml_model(
        _CONFIG / "source-capabilities.yaml",
        SourceCapabilityMatrix,
    )
    timestamps = load_yaml_model(
        _CONFIG / "timestamp-contracts.yaml",
        TimestampContractRegistry,
    )
    row = next(
        (item for item in capabilities.rows if item.source == "thetadata"),
        None,
    )
    contract = next(
        (
            item
            for item in timestamps.contracts
            if item.source == "thetadata" and item.record_type == "free-plan"
        ),
        None,
    )
    if row is None or contract is None or contract.report_publication_local is None:
        raise RankingError("free-eod-clock-missing")
    feed = next(
        (item for item in row.feeds if item.instrument == "free-plan"),
        None,
    )
    if feed is None or feed.delay_seconds != contract.availability_delay_seconds:
        raise RankingError("free-eod-clock-missing")
    if feed.delay_seconds <= 0:
        raise RankingError("free-eod-clock-missing")
    return feed.delay_seconds, contract.report_publication_local


def effective_available_utc(
    registry: Registry,
    canonical_symbol: str,
    session_date: date,
    *,
    as_of_utc: int,
    received_time_utc: int,
    caller_available_utc: int | None = None,
) -> int:
    """Later of the ThetaData rule and any availability stamp the caller supplied.

    The rule is `session_availability`: the later of the next registry open and
    the versioned publication clock plus the declared delay, and not earlier
    than receipt. A caller stamp cannot make the bar visible sooner.
    """
    delay_seconds, publication_local = free_eod_clock()
    instrument = registry.select_instrument(canonical_symbol, as_of_utc)
    timed = session_availability(
        registry,
        canonical_symbol,
        session_date,
        vendor_symbol=instrument.document.source_symbol,
        as_of_utc=as_of_utc,
        delay_seconds=delay_seconds,
        received_time_utc=received_time_utc,
        publication_local=publication_local,
    )
    available = timed.available_time_utc
    if type(caller_available_utc) is int:
        available = max(available, caller_available_utc)
    return available
