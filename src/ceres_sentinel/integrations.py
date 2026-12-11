"""Thin translations from WP-3, WP-5, and WP-6 public pure records."""

from __future__ import annotations

from typing import Literal

from ceres_contracts.provider_governance import EntitlementRegistry
from ceres_contracts.storage_contracts import RecoveryReport
from ceres_registry import Registry, RegistryError, UnverifiedFactError

from .models import (
    EntitlementDependencySignal,
    SessionDependencySignal,
    StorageDependencySignal,
)


def entitlement_signal(
    *,
    dependency_id: str,
    source: str,
    registry: EntitlementRegistry,
    source_time_utc: int,
    evaluation_time_utc: int,
    evidence_refs: tuple[str, ...] = (),
) -> EntitlementDependencySignal:
    """Reuse a WP-3 registry without copying entitlement internals."""
    if not isinstance(registry, EntitlementRegistry):
        raise TypeError("registry must be a validated EntitlementRegistry")
    return EntitlementDependencySignal(
        schema_version="1.0.0",
        dependency_id=dependency_id,
        source=source,
        source_time_utc=source_time_utc,
        evaluation_time_utc=evaluation_time_utc,
        registry=registry,
        evidence_refs=evidence_refs,
    )


def session_signal(
    *,
    dependency_id: str,
    source: str,
    canonical_symbol: str,
    registry: Registry,
    evaluation_time_utc: int,
) -> SessionDependencySignal:
    """Query the WP-5 registry while preserving its fail-closed outcomes."""
    if not isinstance(registry, Registry):
        raise TypeError("registry must be a validated ceres_registry.Registry")
    evidence_refs = (f"registry-session:{canonical_symbol}",)
    registry_watermark: int | None = None
    try:
        instrument = registry.select_instrument(
            canonical_symbol,
            evaluation_time_utc,
        )
        evidence_refs += (f"registry-revision:{instrument.document.revision_id}",)
        registry_watermark = instrument.effective_from_utc
        calendar_series = instrument.document.session_calendar_series
        if calendar_series is not None:
            calendar = registry.select_calendar(calendar_series, evaluation_time_utc)
            registry_watermark = max(
                registry_watermark,
                calendar.effective_from_utc,
            )
            evidence_refs += (f"registry-revision:{calendar.document.revision_id}",)
            evidence_refs += tuple(
                citation.url for citation in calendar.document.citations
            )
        kind = registry.session_at(canonical_symbol, evaluation_time_utc)
    except UnverifiedFactError as error:
        evidence_refs += (f"registry-fact:{error.fact_id}",)
        return SessionDependencySignal(
            schema_version="1.0.0",
            dependency_id=dependency_id,
            source=source,
            canonical_symbol=canonical_symbol,
            source_time_utc=evaluation_time_utc,
            evaluation_time_utc=evaluation_time_utc,
            session_state="unknown",
            session_kind=None,
            detail_reason="calendar-fact-todo-verify",
            source_watermark=registry_watermark,
            evidence_refs=evidence_refs,
        )
    except RegistryError:
        return SessionDependencySignal(
            schema_version="1.0.0",
            dependency_id=dependency_id,
            source=source,
            canonical_symbol=canonical_symbol,
            source_time_utc=evaluation_time_utc,
            evaluation_time_utc=evaluation_time_utc,
            session_state="error",
            session_kind=None,
            detail_reason="calendar-registry-error",
            source_watermark=registry_watermark,
            evidence_refs=evidence_refs,
        )
    state: Literal["open", "closed", "halted"]
    if kind == "midday-halt":
        state = "halted"
    elif kind == "closed":
        state = "closed"
    else:
        state = "open"
    return SessionDependencySignal(
        schema_version="1.0.0",
        dependency_id=dependency_id,
        source=source,
        canonical_symbol=canonical_symbol,
        source_time_utc=evaluation_time_utc,
        evaluation_time_utc=evaluation_time_utc,
        session_state=state,
        session_kind=kind,
        source_watermark=registry_watermark,
        evidence_refs=evidence_refs + (f"registry-session-kind:{kind}",),
    )


def storage_signal(
    *,
    dependency_id: str,
    source: str,
    recovery: RecoveryReport,
    evaluation_time_utc: int,
    disk_accessible: bool | None,
    disk_writable: bool | None,
    disk_free_bytes: int | None,
    queue_operational: bool | None,
    queue_depth: int | None,
    source_watermark: int,
    expected_watermark: int,
    evidence_refs: tuple[str, ...] = (),
) -> StorageDependencySignal:
    """Reuse WP-6 recovery/quarantine/gap output with current I/O observations."""
    if not isinstance(recovery, RecoveryReport):
        raise TypeError("recovery must be a validated RecoveryReport")
    return StorageDependencySignal(
        schema_version="1.0.0",
        dependency_id=dependency_id,
        source=source,
        source_time_utc=recovery.recovered_time_utc,
        evaluation_time_utc=evaluation_time_utc,
        recovery=recovery,
        disk_accessible=disk_accessible,
        disk_writable=disk_writable,
        disk_free_bytes=disk_free_bytes,
        queue_operational=queue_operational,
        queue_depth=queue_depth,
        source_watermark=source_watermark,
        expected_watermark=expected_watermark,
        evidence_refs=evidence_refs,
    )
