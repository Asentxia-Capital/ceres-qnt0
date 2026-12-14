"""Deterministic Guardian liveness monitor.

The caller injects the as-of timestamp and the last heartbeats. This module
does not read the wall clock, open a socket, or touch the broker. When
monitoring is unavailable, the alert tells the owner to check Robinhood
directly.
"""

from __future__ import annotations

from .models import (
    CHECK_BROKER_DIRECTLY,
    WatchdogAlert,
    WatchdogConfig,
    WatchdogObservation,
)

_UNAVAILABLE = (
    "Automated monitoring is unavailable. No Guardian process is observing "
    f"this position. {CHECK_BROKER_DIRECTLY}"
)
_DEAD = (
    "Guardian heartbeat is dead. Automated monitoring is not reliable. "
    f"{CHECK_BROKER_DIRECTLY}"
)
_FEED_NEVER_SEEN = (
    "The feed heartbeat was never seen. Automated monitoring is not "
    f"reliable. {CHECK_BROKER_DIRECTLY}"
)
_FEED_DEAD = (
    "The feed heartbeat is dead. Automated monitoring is not reliable. "
    f"{CHECK_BROKER_DIRECTLY}"
)
_STALE = (
    "Guardian heartbeat or feed is stale. Treat monitoring as degraded. "
    f"{CHECK_BROKER_DIRECTLY}"
)
_LIVE = "Guardian process and feed heartbeats are inside the configured windows."
_CAUSAL = (
    "A heartbeat is later than the injected as-of time, so liveness cannot "
    f"be confirmed. {CHECK_BROKER_DIRECTLY}"
)


def _age_state(
    as_of_ts: int,
    heartbeat_ts: int | None,
    *,
    stale_after_ns: int,
    dead_after_ns: int,
    missing: str,
) -> str:
    if heartbeat_ts is None:
        return missing
    if heartbeat_ts > as_of_ts:
        return "unavailable"
    age = as_of_ts - heartbeat_ts
    if age >= dead_after_ns:
        return "dead"
    if age >= stale_after_ns:
        return "stale"
    return "live"


def evaluate_watchdog(
    observation: WatchdogObservation,
    config: WatchdogConfig,
) -> WatchdogAlert:
    """Classify liveness from injected timestamps. No side effects."""
    as_of = observation.as_of_ts
    future = (
        observation.process_heartbeat_ts is not None
        and observation.process_heartbeat_ts > as_of
    ) or (
        observation.feed_heartbeat_ts is not None
        and observation.feed_heartbeat_ts > as_of
    )
    if not observation.monitoring_available or future:
        return WatchdogAlert(
            alert_id=observation.alert_id,
            as_of_ts=as_of,
            code_version=observation.code_version,
            state="MONITORING_UNAVAILABLE",
            process_state="unavailable",
            feed_state="unavailable",
            automated_monitoring_available=False,
            owner_must_check_broker_directly=True,
            detail=_CAUSAL
            if future and observation.monitoring_available
            else _UNAVAILABLE,
        )

    # A heartbeat that was never seen cannot be aged forward. Missing
    # process and feed heartbeats both fail closed as dead. STALE is only
    # a heartbeat that was observed and is older than the stale window.
    # MONITORING_UNAVAILABLE stays reserved for a caller that turned
    # monitoring off, or for a heartbeat later than the injected as-of.
    process_state = _age_state(
        as_of,
        observation.process_heartbeat_ts,
        stale_after_ns=config.heartbeat_stale_after_ns,
        dead_after_ns=config.heartbeat_dead_after_ns,
        missing="dead",
    )
    feed_state = _age_state(
        as_of,
        observation.feed_heartbeat_ts,
        stale_after_ns=config.feed_stale_after_ns,
        dead_after_ns=config.heartbeat_dead_after_ns,
        missing="dead",
    )
    if process_state == "dead" or feed_state == "dead":
        state = "DEAD"
        if process_state == "dead":
            detail = _DEAD
        elif observation.feed_heartbeat_ts is None:
            detail = _FEED_NEVER_SEEN
        else:
            detail = _FEED_DEAD
        available = False
        check_broker = True
    elif process_state == "stale" or feed_state == "stale":
        state = "STALE"
        detail = _STALE
        available = False
        check_broker = True
    else:
        state = "LIVE"
        detail = _LIVE
        available = True
        check_broker = False
    return WatchdogAlert(
        alert_id=observation.alert_id,
        as_of_ts=as_of,
        code_version=observation.code_version,
        state=state,
        process_state=process_state,
        feed_state=feed_state,
        automated_monitoring_available=available,
        owner_must_check_broker_directly=check_broker,
        detail=detail,
    )
