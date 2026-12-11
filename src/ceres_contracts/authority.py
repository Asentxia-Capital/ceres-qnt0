"""Advisory-only authority boundary."""

from collections.abc import Collection, Mapping
from typing import Literal

from pydantic import BaseModel, ConfigDict

READ_ONLY_CREDENTIAL_NAMES: frozenset[str] = frozenset({"CERES_READ_ONLY_ACCESS_TOKEN"})
IGNORED_SYSTEM_VARIABLE_NAMES: frozenset[str] = frozenset(
    {
        "CI",
        "GITHUB_ACTIONS",
        "GITHUB_CODESPACE_TOKEN",
        "GITHUB_TOKEN",
        "RUNNER_ARCH",
        "RUNNER_NAME",
        "RUNNER_OS",
        "RUNNER_TEMP",
        "RUNNER_TOOL_CACHE",
        "GIT_CONFIG_KEY_0",
        "GIT_CONFIG_KEY_1",
        "GIT_CONFIG_KEY_2",
        "GIT_CONFIG_KEY_3",
    }
)
CREDENTIAL_NAME_MARKERS: tuple[str, ...] = (
    "ACCESS",
    "AUTH",
    "BEARER",
    "CREDENTIAL",
    "JWT",
    "KEY",
    "PASSPHRASE",
    "PASSWD",
    "PASSWORD",
    "PW",
    "SECRET",
    "SESSION",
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
    environment: Mapping[str, str],
    *,
    read_only_credential_names: Collection[str] = READ_ONLY_CREDENTIAL_NAMES,
    ignored_system_variable_names: Collection[str] = IGNORED_SYSTEM_VARIABLE_NAMES,
) -> AuthorityBoundary:
    """Tripwire: return the boundary only after explicit credential scanning."""
    assert_no_order_capable_credential(
        environment,
        read_only_credential_names=read_only_credential_names,
        ignored_system_variable_names=ignored_system_variable_names,
    )
    return AuthorityBoundary()


def assert_no_order_capable_credential(
    environment: Mapping[str, str],
    *,
    read_only_credential_names: Collection[str] = READ_ONLY_CREDENTIAL_NAMES,
    ignored_system_variable_names: Collection[str] = IGNORED_SYSTEM_VARIABLE_NAMES,
) -> None:
    """Tripwire: reject credential-like names except explicit read-only names."""
    for name in environment:
        if name in read_only_credential_names or name in ignored_system_variable_names:
            continue
        upper_name = name.upper()
        if any(marker in upper_name for marker in CREDENTIAL_NAME_MARKERS):
            raise ValueError("credential name is not an approved read-only credential")
