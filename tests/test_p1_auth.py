from __future__ import annotations

import logging
import os
import re
from pathlib import Path

import pytest
from pydantic import ValidationError

from ceres_contracts.authority import (
    AuthorityBoundary,
    assert_authority_boundary,
    assert_no_order_capable_credential,
)
from ceres_contracts.sqlite_guard import (
    SQLiteGuardError,
    is_safe_sqlite_version,
    require_safe_sqlite,
)

P1_AUTH_01 = pytest.mark.__getattr__("P1-AUTH-01")
P1_AUTH_02 = pytest.mark.__getattr__("P1-AUTH-02")
P1_AUTH_03 = pytest.mark.__getattr__("P1-AUTH-03")

SOURCE_DIR = Path(__file__).resolve().parents[1] / "src" / "ceres_contracts"
FORBIDDEN_CAPABILITY_PATTERNS = (
    r"\b(?:transmit|stage|place_order|submit_order|cancel_order)\b",
    r"\b(?:from|import)\s+(?:requests|httpx)\b",
    r"\b(?:from|import)\s+(?:alpaca|ib_insync|ibkr|moomoo|robinhood|"
    r"snaptrade|tastytrade|tradier)\b",
)


@P1_AUTH_02
def test_advisory_authority_boundary() -> None:
    boundary = assert_authority_boundary({"CERES_READ_ONLY_ACCESS_TOKEN": "synthetic"})
    assert boundary.advisory_only is True
    assert boundary.broker_write_allowed is False
    assert boundary.order_capable_credential_present is False
    assert set(boundary.allowed_operations) == {
        "read",
        "manual-fill-confirmation",
    }


@P1_AUTH_02
def test_public_boundary_inspects_monkeypatched_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("BROKER_EXECUTION_TOKEN", "synthetic")
    with pytest.raises(ValueError):
        assert_authority_boundary(os.environ)


@P1_AUTH_02
def test_broker_write_and_order_capability_are_rejected() -> None:
    with pytest.raises(ValidationError):
        AuthorityBoundary(broker_write_allowed=True)
    with pytest.raises(ValidationError):
        AuthorityBoundary(order_capable_credential_present=True)


@P1_AUTH_02
@pytest.mark.parametrize(
    "name",
    [
        "BROKER_EXECUTION_TOKEN",
        "ROBINHOOD_API_KEY",
        "ROBINHOOD_AUTH",
        "TRADIER_ACCESS_TOKEN",
        "OANDA_API_KEY",
        "TASTYTRADE_AUTH_TOKEN",
        "BROKER_TOKEN",
        "BROKER_CREDENTIAL",
        "OANDA_API_SECRET",
        "BROKER_PASSWD",
        "BROKER_PASSPHRASE",
        "BROKER_PW",
        "BROKER_BEARER",
        "BROKER_JWT",
        "BROKER_SESSION",
        "BROKER_ACCESS",
    ],
)
def test_order_capable_credential_names_are_rejected(name: str) -> None:
    assert_no_order_capable_credential({})
    assert_no_order_capable_credential({"CERES_READ_ONLY_ACCESS_TOKEN": "synthetic"})
    with pytest.raises(ValueError):
        assert_no_order_capable_credential({name: "synthetic"})


@P1_AUTH_02
def test_public_boundary_rejects_provider_credential() -> None:
    with pytest.raises(ValueError):
        assert_authority_boundary({"ROBINHOOD_API_KEY": "synthetic"})


@P1_AUTH_02
def test_explicit_read_only_and_system_lists_are_configured() -> None:
    assert_no_order_capable_credential(
        {"OWNER_READ_ONLY": "synthetic"},
        read_only_credential_names={"OWNER_READ_ONLY"},
    )
    assert_no_order_capable_credential(
        {
            "CI": "true",
            "GITHUB_ACTIONS": "true",
            "GITHUB_TOKEN": "synthetic",
            "RUNNER_OS": "Linux",
        }
    )


@P1_AUTH_01
def test_negative_capability_scan() -> None:
    source = "\n".join(path.read_text() for path in SOURCE_DIR.rglob("*.py"))
    for pattern in FORBIDDEN_CAPABILITY_PATTERNS:
        assert re.search(pattern, source, re.IGNORECASE) is None


@P1_AUTH_03
def test_no_broker_adapter_or_simulator_modules() -> None:
    source_names = {path.name for path in SOURCE_DIR.rglob("*.py")}
    assert not any("adapter" in name or "simulator" in name for name in source_names)


@pytest.mark.parametrize(
    ("version", "safe"),
    [
        ((3, 51, 3), True),
        ((3, 50, 7), True),
        ((3, 44, 6), True),
        ((3, 49, 1), False),
    ],
)
@P1_AUTH_02
def test_sqlite_guard_versions(version: tuple[int, ...], safe: bool) -> None:
    assert is_safe_sqlite_version(version) is safe


@P1_AUTH_02
def test_sqlite_guard_rejects_vulnerable_build() -> None:
    with pytest.raises(SQLiteGuardError):
        require_safe_sqlite((3, 49, 1))


@P1_AUTH_02
def test_sqlite_guard_owner_override_is_explicit() -> None:
    assert require_safe_sqlite((3, 49, 1), owner_override=True) == (
        3,
        49,
        1,
    )


@P1_AUTH_02
def test_sqlite_guard_owner_override_is_logged(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level(logging.WARNING, logger="ceres_contracts.sqlite_guard"):
        require_safe_sqlite((3, 49, 1), owner_override=True)
    assert "Owner override accepted" in caplog.text
    assert "3.49.1" in caplog.text
