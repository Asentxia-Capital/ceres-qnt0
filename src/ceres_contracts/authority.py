"""Advisory-only authority boundary."""

import os
from collections.abc import Mapping
from typing import Literal

from pydantic import BaseModel, ConfigDict

READ_ONLY_CREDENTIAL_ALLOWLIST: frozenset[str] = frozenset(
    {"CERES_READ_ONLY_ACCESS_TOKEN"}
)
SYSTEM_CREDENTIAL_ALLOWLIST: frozenset[str] = frozenset(
    {"GITHUB_CODESPACE_TOKEN", "GITHUB_TOKEN"}
)
CREDENTIAL_NAME_MARKERS: tuple[str, ...] = (
    "AUTH",
    "CREDENTIAL",
    "KEY",
    "PASSWORD",
    "SECRET",
    "TOKEN",
)


class AuthorityBoundary(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    advisory_only: Literal[True] = True
    broker_write_allowed: Literal[False] = False
    order_capable_credential_present: Literal[False] = False
    allowed_operations: tuple[
        Literal["read", "manual-fill-confirmation"],
        ...,
    ] = ("read", "manual-fill-confirmation")


def assert_authority_boundary(
    environment: Mapping[str, str] | None = None,
) -> AuthorityBoundary:
    """Return the immutable advisory-only authority boundary."""
    assert_no_order_capable_credential(
        os.environ if environment is None else environment
    )
    return AuthorityBoundary()


def assert_no_order_capable_credential(
    environment: Mapping[str, str],
) -> None:
    """Reject order-capable credential names except the read-only allowlist."""
    for name in environment:
        if (
            name in READ_ONLY_CREDENTIAL_ALLOWLIST
            or name in SYSTEM_CREDENTIAL_ALLOWLIST
            or name.startswith("GIT_CONFIG_KEY_")
        ):
            continue
        upper_name = name.upper()
        if any(marker in upper_name for marker in CREDENTIAL_NAME_MARKERS):
            raise ValueError("credential name is not an approved read-only credential")
