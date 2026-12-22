"""Offline deterministic SPXW publication gate.

Reuses committed-storage verification, replay/evidence provenance binding,
purpose-based authorization, calendar/clock checks, and ``ceres_quant``
pricing without duplicating any gate logic. Keeps the evidence cutoff and
verification clock distinct and rechecks freshness, rights, storage
revisions, and expiry immediately before release.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

import apsw
from pydantic import TypeAdapter, ValidationError

from ceres_contracts.contracts import NanosecondTimestamp
from ceres_contracts.provider_governance import (
    EntitlementRegistry,
    PurposePolicyExtension,
)
from ceres_contracts.storage_segments import DuckDBHistoryReader, StorageReadError
from ceres_ranking.config import RankingConfig
from ceres_ranking.models import AdvisoryPlan
from ceres_ranking.plans import (
    SpxwPlanRefusal,
    build_spxw_intraday_plan,
)
from ceres_registry import Registry
from ceres_registry.timeutil import server_now_ns, source_clock_status

from .governance import SourceInput, require_display_inputs
from .models import SentinelName, SpxwPlanResponse
from .plan_evidence import (
    _MAX_RATE_AGE_NS,
    PlanEvidence,
    PlanEvidenceRefusal,
    build_verified_plan_inputs,
)


@dataclass(frozen=True)
class PlanStreamWindow:
    """Committed stream window fingerprint captured during publisher build."""

    source: str
    record_type: str
    available_from_utc: int
    available_to_utc: int
    manifest_sha256: str


_NANOSECOND_ADAPTER = TypeAdapter(NanosecondTimestamp)


def _validate_as_of_utc(value: int) -> int:
    try:
        return _NANOSECOND_ADAPTER.validate_python(value)
    except ValidationError as error:
        raise ValueError("invalid plan as_of_utc") from error


def _read_clock(clock: Callable[[], int] | None) -> int:
    raw = server_now_ns() if clock is None else clock()
    return _validate_as_of_utc(raw)


def _verify_storage_freshness(
    reader: DuckDBHistoryReader,
    evidence: PlanEvidence,
    *,
    as_of_utc: int,
    verify_record_payloads: bool,
    stream_windows: tuple[PlanStreamWindow, ...] | None = None,
) -> str | None:
    window_tuples = (
        tuple(
            (
                window.source,
                window.record_type,
                window.available_from_utc,
                window.available_to_utc,
                window.manifest_sha256,
            )
            for window in stream_windows
        )
        if stream_windows is not None
        else None
    )
    try:
        return reader.verify_committed_records(
            evidence.records,
            as_of_utc=as_of_utc,
            verify_record_payloads=verify_record_payloads,
            stream_windows=window_tuples,
        )
    except (StorageReadError, OSError, apsw.Error, ValueError):
        return "provenance-unverified"


def _check_time_sensitive_gates(
    evidence: PlanEvidence,
    *,
    built: AdvisoryPlan,
    sources: tuple[SourceInput, ...],
    entitlements: EntitlementRegistry | None,
    purpose_policy: PurposePolicyExtension | None,
    evidence_cutoff_utc: int | None,
    effective_cutoff: int,
    now: int,
) -> str | None:
    """Recheck cutoff monotonicity, expiry, freshness, rate age, and rights."""
    if evidence_cutoff_utc is not None and effective_cutoff > now:
        return "evidence-not-yet-available"
    if built.expires_at_utc <= now:
        return "session-closed"
    for item in (evidence.call, evidence.put, evidence.spot):
        clock_status = source_clock_status(item.event_time_utc, clock=lambda: now)
        if clock_status != "ok":
            return clock_status
    if now - evidence.rate.event_time_utc > _MAX_RATE_AGE_NS:
        return "evidence-contract-mismatch"
    try:
        require_display_inputs(
            sources,
            entitlements,
            purpose_policy,
            now,
            compute=True,
        )
    except PermissionError:
        return "purpose-unauthorized"
    return None


def verify_spxw_plan_evidence(
    evidence: PlanEvidence,
    *,
    reader: DuckDBHistoryReader | None,
    registry: Registry | None,
    entitlements: EntitlementRegistry | None,
    purpose_policy: PurposePolicyExtension | None = None,
    sentinel: SentinelName,
    evidence_cutoff_utc: int | None = None,
    clock: Callable[[], int] | None = None,
    verify_record_payloads: bool = True,
    stream_windows: tuple[PlanStreamWindow, ...] | None = None,
    ranking_config: RankingConfig | None = None,
    _plan_builder: Callable[..., AdvisoryPlan | SpxwPlanRefusal] | None = None,
) -> SpxwPlanResponse:
    """Deterministically verify SPXW plan evidence and decide publish vs refuse.

    ``evidence_cutoff_utc`` bounds when selected evidence records may have
    become available. The verification ``clock`` controls live freshness,
    authorization, committed-storage revision checks, and plan expiry at both
    pre-build and pre-release decision points.
    """

    def refuse(
        reason: str,
        status: SentinelName = sentinel,
        correlation_id: str = "bridge:no-plan",
    ) -> SpxwPlanResponse:
        return SpxwPlanResponse(
            status="refused",
            reason=reason,
            sentinel=status,
            correlation_id=correlation_id,
        )

    if sentinel != "GREEN":
        return refuse("sentinel-not-green")
    if registry is None:
        return refuse("feed-unavailable")
    if not isinstance(evidence, PlanEvidence) or reader is None:
        return refuse("provenance-unverified")
    observations = evidence.observations()
    if not observations or len(observations) != len(evidence.records):
        return refuse("provenance-unverified")

    try:
        pre_now = _read_clock(clock)
    except ValueError:
        return refuse("clock-skew")

    if evidence_cutoff_utc is not None:
        try:
            effective_cutoff = _validate_as_of_utc(evidence_cutoff_utc)
        except ValueError:
            return refuse("invalid-cutoff")
        if effective_cutoff > pre_now:
            return refuse("evidence-not-yet-available")
    else:
        effective_cutoff = pre_now

    if any(obs.available_time_utc > effective_cutoff for obs in observations) or any(
        record.available_time_utc > effective_cutoff for record in evidence.records
    ):
        return refuse("evidence-not-yet-available")

    sources = evidence.sources()
    try:
        require_display_inputs(
            sources,
            entitlements,
            purpose_policy,
            pre_now,
            compute=True,
        )
    except PermissionError:
        return refuse("purpose-unauthorized")

    try:
        verified = build_verified_plan_inputs(
            evidence,
            registry,
            pre_now,
            clock=lambda: pre_now,
        )
    except PlanEvidenceRefusal as error:
        return refuse(str(error))

    pre_storage = _verify_storage_freshness(
        reader,
        evidence,
        as_of_utc=pre_now,
        verify_record_payloads=verify_record_payloads,
        stream_windows=stream_windows,
    )
    if pre_storage is not None:
        return refuse(pre_storage)

    builder = build_spxw_intraday_plan if _plan_builder is None else _plan_builder
    if ranking_config is None:
        built = builder(verified, registry=registry, clock=lambda: pre_now)
    else:
        built = builder(
            verified,
            registry=registry,
            config=ranking_config,
            clock=lambda: pre_now,
        )
    if not isinstance(built, AdvisoryPlan):
        refusal: SpxwPlanRefusal = built
        return refuse(
            refusal.reason,
            status=refusal.sentinel,
            correlation_id=refusal.correlation_id,
        )

    try:
        decision_now = _read_clock(clock)
    except ValueError:
        return refuse("clock-skew")

    time_issue = _check_time_sensitive_gates(
        evidence,
        built=built,
        sources=sources,
        entitlements=entitlements,
        purpose_policy=purpose_policy,
        evidence_cutoff_utc=evidence_cutoff_utc,
        effective_cutoff=effective_cutoff,
        now=decision_now,
    )
    if time_issue is not None:
        return refuse(time_issue)
    if (
        built.size_state != "not-sized"
        or built.actionability != "suggestion-owner-manual"
        or built.quant_values.source != "ceres-quant"
        or built.contract.root != "SPXW"
        or built.dte != 0
    ):
        return refuse("policy-violation")

    post_storage = _verify_storage_freshness(
        reader,
        evidence,
        as_of_utc=decision_now,
        verify_record_payloads=verify_record_payloads,
        stream_windows=stream_windows,
    )
    if post_storage is not None:
        return refuse(post_storage)

    try:
        release_now = _read_clock(clock)
    except ValueError:
        return refuse("clock-skew")

    release_issue = _check_time_sensitive_gates(
        evidence,
        built=built,
        sources=sources,
        entitlements=entitlements,
        purpose_policy=purpose_policy,
        evidence_cutoff_utc=evidence_cutoff_utc,
        effective_cutoff=effective_cutoff,
        now=release_now,
    )
    if release_issue is not None:
        return refuse(release_issue)

    return SpxwPlanResponse(
        status="ok",
        sentinel=sentinel,
        correlation_id=verified.correlation_id,
        plan=built,
    )
