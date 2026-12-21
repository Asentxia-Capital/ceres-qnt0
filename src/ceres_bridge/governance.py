"""Purpose checks for the data published into the cockpit bridge."""

from dataclasses import dataclass

from ceres_contracts.provider_governance import (
    EntitlementRegistry,
    ProviderEntitlement,
    PurposePolicyExtension,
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
    instruments = tuple(item.instrument for item in sources)

    if compute:
        for row, instrument in zip(rows, instruments, strict=True):
            require_authorized_use(
                authorize_use(
                    row,
                    "local_compute",
                    now,
                    row.data_classification if row is not None else "derived",
                    purpose_policy=policy,
                    requested_freshness="live",
                    instrument=instrument,
                )
            )

    for purpose in ("derived_use", "display"):
        _require_output_use(purpose, rows, instruments, policy, now)


def _require_output_use(
    purpose: UsePurpose,
    rows: tuple[ProviderEntitlement | None, ...],
    instruments: tuple[str, ...],
    policy: PurposePolicyExtension | None,
    now: int,
) -> None:
    if len({row.source for row in rows if row is not None}) > 1:
        decision = authorize_join(
            rows,
            purpose,
            now,
            "derived",
            purpose_policy=policy,
            requested_freshness="live",
            instruments=instruments,
        )
        require_authorized_use(decision)
        return
    for row, instrument in zip(rows, instruments, strict=True):
        require_authorized_use(
            authorize_use(
                row,
                purpose,
                now,
                "derived",
                purpose_policy=policy,
                requested_freshness="live",
                instrument=instrument,
            )
        )
