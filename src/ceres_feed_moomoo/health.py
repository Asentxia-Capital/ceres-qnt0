"""Feed canonical absence and unknown rights into the existing Sentinel."""

from __future__ import annotations

from decimal import Decimal
from typing import Literal

from ceres_contracts.provider_governance import EntitlementRegistry
from ceres_sentinel.integrations import entitlement_signal
from ceres_sentinel.models import (
    DependencyRequirement,
    FeedDependencySignal,
    SentinelConfiguration,
    SentinelEvaluationRequest,
    SentinelGate,
)
from ceres_sentinel.service import evaluate_sentinel

from .models import FeedConfig


def canonical_health(
    *,
    config: FeedConfig,
    entitlements: EntitlementRegistry,
    available_time_utc: int,
    received_time_utc: int | None,
    connection_state: Literal["connected", "disconnected", "unknown"],
    correlation_id: str,
    code_version: str,
) -> SentinelGate:
    policy = "entitlement:moomoo-primary-live"
    requirements = [
        DependencyRequirement(
            schema_version="1.0.0",
            dependency_id="feed:moomoo",
            kind="provider-feed",
            source="moomoo",
            canonical_symbol="SPXW",
            evidence_refs=(),
        )
    ]
    signals = []
    for right in ("storage", "display"):
        identifier = f"entitlement:moomoo-{right}"
        requirements.append(
            DependencyRequirement(
                schema_version="1.0.0",
                dependency_id=identifier,
                kind="entitlement",
                source="moomoo",
                entitlement_policy=policy,
                data_classification="raw-provider",
                required_right=right,
                evidence_refs=(),
            )
        )
        signals.append(
            entitlement_signal(
                dependency_id=identifier,
                source="moomoo",
                registry=entitlements,
                source_time_utc=available_time_utc,
                evaluation_time_utc=available_time_utc,
            )
        )
    configuration = SentinelConfiguration(
        schema_version="1.0.0",
        configuration_id="config:moomoo-diagnostics",
        required_dependencies=tuple(requirements),
        thresholds=config.sentinel_thresholds,
        amber_certainty_multiplier=Decimal("0.5"),
    )
    request = SentinelEvaluationRequest(
        schema_version="1.0.0",
        evaluation_id="evaluation:moomoo-diagnostics",
        correlation_id=correlation_id,
        code_version=code_version,
        evaluation_time_utc=available_time_utc,
        configuration=configuration,
        feed_signals=(
            FeedDependencySignal(
                schema_version="1.0.0",
                dependency_id="feed:moomoo",
                source="moomoo",
                canonical_symbol="SPXW",
                source_time_utc=available_time_utc,
                evaluation_time_utc=available_time_utc,
                connection_state=connection_state,
                last_heartbeat_time_utc=received_time_utc,
                observations=(),
                evidence_refs=("moomoo:canonical-times-unknown",),
            ),
        ),
        entitlement_signals=tuple(signals),
    )
    return evaluate_sentinel(request).gate
