"""Purpose checks for the data published into the cockpit bridge."""

from dataclasses import dataclass

from ceres_contracts.provider_governance import (
    EntitlementRegistry,
    ProviderEntitlement,
    PurposePolicyExtension,
    RequestedFreshness,
    UsePurpose,
    authorize_join,
    authorize_use,
    require_authorized_use,
)


@dataclass(frozen=True)
class SourceInput:
    """Source and instrument attached by the trusted in-process publisher."""

    source: str
    instrument: str
    entitlement_policy: str | None = None
    freshness: RequestedFreshness = "live"


def require_display_inputs(
    sources: tuple[SourceInput, ...],
    entitlements: EntitlementRegistry | None,
    policy: PurposePolicyExtension | None,
    now: int,
    *,
    compute: bool,
) -> None:
    """Require rights for every contributor before computing or displaying a view."""
    if not sources or entitlements is None:
        raise PermissionError("use refused: entitlement-missing")

    by_source = {row.source: row for row in entitlements.records}
    rows = tuple(by_source.get(item.source) for item in sources)
    for item, row in zip(sources, rows, strict=True):
        if item.entitlement_policy is not None and (
            row is None or row.entitlement_policy != item.entitlement_policy
        ):
            raise PermissionError("use refused: entitlement-mismatch")

    if compute:
        for row, source in zip(rows, sources, strict=True):
            require_authorized_use(
                authorize_use(
                    row,
                    "local_compute",
                    now,
                    row.data_classification if row is not None else "derived",
                    purpose_policy=policy,
                    requested_freshness=source.freshness,
                    instrument=source.instrument,
                )
            )

    for purpose in ("derived_use", "display"):
        _require_output_use(purpose, rows, sources, policy, now)


def _require_output_use(
    purpose: UsePurpose,
    rows: tuple[ProviderEntitlement | None, ...],
    sources: tuple[SourceInput, ...],
    policy: PurposePolicyExtension | None,
    now: int,
) -> None:
    for row, source in zip(rows, sources, strict=True):
        require_authorized_use(
            authorize_use(
                row,
                purpose,
                now,
                "derived",
                purpose_policy=policy,
                requested_freshness=source.freshness,
                instrument=source.instrument,
            )
        )
    if len({row.source for row in rows if row is not None}) > 1:
        require_authorized_use(
            authorize_join(rows, purpose, now, "derived", purpose_policy=policy)
        )


def authorization_expires_at_utc(
    sources: tuple[SourceInput, ...],
    entitlements: EntitlementRegistry | None,
    policy: PurposePolicyExtension | None,
    now: int,
    *,
    compute: bool,
) -> int | None:
    """Return earliest nanosecond at which authorization will expire.

    Mirrors ``authorize_use`` semantics: every contributing entitlement,
    every matching grant (most restrictive grant wins), and the trusted
    capability row for ``mixed`` live feeds bound the deadline.
    """
    if not sources or entitlements is None:
        return None
    from ceres_contracts.provider_governance import (
        _matrix_feed_is_live,
        _trusted_capability_snapshot,
    )

    by_source = {row.source: row for row in entitlements.records}
    deadlines: list[int] = []
    required_purposes: list[UsePurpose] = ["derived_use", "display"]
    if compute:
        required_purposes.append("local_compute")
    for item in sources:
        row = by_source.get(item.source)
        if row is None:
            deadlines.append(now)
            continue
        if (
            item.entitlement_policy is not None
            and row.entitlement_policy != item.entitlement_policy
        ):
            deadlines.append(now)
        if policy is not None and (
            row.entitlement_policy in policy.revoked_entitlement_policies
        ):
            deadlines.append(now)
        deadlines.append(row.expires_at_utc)
        if row.delivery_mode == "mixed" and item.freshness == "live":
            try:
                matrix = _trusted_capability_snapshot()
            except Exception:
                matrix = None
            if matrix is not None and _matrix_feed_is_live(
                matrix, row, item.instrument, now
            ):
                matches = [
                    r
                    for r in matrix.rows
                    if r.source == row.source
                    and r.entitlement_policy == row.entitlement_policy
                    and r.enabled is True
                ]
                deadlines.append(matches[0].expires_at_utc)
            else:
                deadlines.append(now)
        if policy is not None:
            for purpose in required_purposes:
                expected_artifact = (
                    row.data_classification if purpose == "local_compute" else "derived"
                )
                matching = [
                    grant
                    for grant in policy.grants
                    if grant.entitlement_policy == row.entitlement_policy
                    and grant.source == row.source
                    and grant.purpose == purpose
                ]
                if not matching and purpose in {"derived_use", "local_compute"}:
                    deadlines.append(now)
                for grant in matching:
                    deadlines.append(grant.expires_at_utc)
                    if grant.revoked_at_utc is not None:
                        deadlines.append(grant.revoked_at_utc)
                    if (
                        grant.decision != "allowed"
                        or grant.verification_status
                        not in {"verified", "owner-confirmed"}
                        or now < grant.reviewed_at_utc
                        or expected_artifact not in grant.artifact_classes
                    ):
                        deadlines.append(now)
    return min(deadlines) if deadlines else None
