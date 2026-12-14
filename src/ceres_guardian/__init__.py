"""Offline, deterministic Position Guardian.

Evaluations are read-only. They do not create broker instructions, change a
stop, or claim that an exit occurred. Pass an injected ``as_of_ts``; the
evaluator does not read the wall clock.
"""

from .config import (
    default_schedule_config,
    default_watchdog_config,
    exchange_zone,
    load_schedule_config,
    load_watchdog_config,
    resolve_session_schedule,
    schedule_config_from_mapping,
    watchdog_config_from_mapping,
)
from .evaluator import evaluate_position
from .models import (
    PIN_RISK_FLAG,
    ConfirmedPosition,
    GuardianEvaluation,
    GuardianEvaluationRequest,
    GuardianScheduleConfig,
    InjectedSessionSchedule,
    ReadOnlySuggestion,
    SettlementContext,
    ThesisInvalidation,
    WatchdogAlert,
    WatchdogConfig,
    WatchdogObservation,
)
from .watchdog import evaluate_watchdog

__all__ = [
    "PIN_RISK_FLAG",
    "ConfirmedPosition",
    "GuardianEvaluation",
    "GuardianEvaluationRequest",
    "GuardianScheduleConfig",
    "InjectedSessionSchedule",
    "ReadOnlySuggestion",
    "SettlementContext",
    "ThesisInvalidation",
    "WatchdogAlert",
    "WatchdogConfig",
    "WatchdogObservation",
    "default_schedule_config",
    "default_watchdog_config",
    "evaluate_position",
    "evaluate_watchdog",
    "exchange_zone",
    "load_schedule_config",
    "load_watchdog_config",
    "resolve_session_schedule",
    "schedule_config_from_mapping",
    "watchdog_config_from_mapping",
]
