"""Offline, advisory readiness report. This module cannot activate a provider."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from ceres_contracts.provider_governance import (
    EntitlementRegistry,
    TimestampContractRegistry,
    load_yaml_model,
)
from ceres_registry.timeutil import server_now_ns


def admission_report(
    entitlements: EntitlementRegistry,
    timestamps: TimestampContractRegistry,
    *,
    as_of_utc: int,
) -> dict[str, object]:
    """Describe current configured blockers; diagnostic evidence grants nothing.

    Purpose/Sentinel, cash-index mapping, delivery and cross-transport identity
    remain explicit review gates. Config-only success cannot satisfy them.
    """
    if type(as_of_utc) is not int or as_of_utc <= 0:
        raise ValueError("invalid-report-clock")
    reasons = [
        "desktop-account-permissions-unverified",
        "actual-delivery-latency-unverified",
        "cash-index-session-mapping-unapproved",
        "purpose-and-sentinel-review-required",
        "revision-and-partial-batch-recovery-unapproved",
        "owner-live-activation-approval-required",
    ]
    rows = [record for record in entitlements.records if record.source == "moomoo"]
    if len(rows) != 1:
        reasons.append("moomoo-entitlement-missing")
    else:
        entitlement = rows[0]
        if not entitlement.allows_storage(as_of_utc):
            reasons.append("storage-right-unapproved-or-expired")
        if not entitlement.allows_display(as_of_utc):
            reasons.append("display-right-unapproved-or-expired")
        if not entitlement._allows(entitlement.retention_right, as_of_utc):
            reasons.append("retention-right-unapproved-or-expired")
        if entitlement.live_history_schema_consistent != "yes":
            reasons.append("live-history-schema-unverified")
    for kind in ("spx", "spxw", "bar", "index-level"):
        candidates = [
            contract
            for contract in timestamps.contracts
            if contract.source == "moomoo" and contract.record_type == kind
        ]
        if len(candidates) != 1 or not candidates[0].is_strict_replay_eligible(
            as_of_utc
        ):
            reasons.append(f"timestamp-contract-{kind}-unverified-or-expired")
    return {
        "source": "moomoo",
        "report_scope": "configured-gates-only",
        "as_of_utc": as_of_utc,
        "canonical_admission": "blocked",
        "live_activation_allowed": False,
        "execution_allowed": False,
        "reason_codes": reasons,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config-root", type=Path, default=Path("config"))
    args = parser.parse_args(argv)
    try:
        entitlements = load_yaml_model(
            args.config_root / "entitlements.yaml", EntitlementRegistry
        )
        timestamps = load_yaml_model(
            args.config_root / "timestamp-contracts.yaml", TimestampContractRegistry
        )
        result = admission_report(entitlements, timestamps, as_of_utc=server_now_ns())
    except Exception:
        # Validation errors can embed input values: never print raw exceptions.
        print(
            json.dumps(
                {"canonical_admission": "blocked", "reason": "admission-config-invalid"}
            )
        )
        return 2
    print(json.dumps(result))
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
