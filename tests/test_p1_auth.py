from __future__ import annotations

import logging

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


def test_advisory_authority_boundary() -> None:
    boundary = assert_authority_boundary()
    assert boundary.advisory_only is True
    assert boundary.broker_write_allowed is False
    assert boundary.order_capable_credential_present is False
    assert set(boundary.allowed_operations) == {
        "read",
        "manual-fill-confirmation",
    }


def test_public_boundary_inspects_process_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("BROKER_EXECUTION_TOKEN", "synthetic")
    with pytest.raises(ValueError):
        assert_authority_boundary()


def test_broker_write_and_order_capability_are_rejected() -> None:
    with pytest.raises(ValidationError):
        AuthorityBoundary(broker_write_allowed=True)
    with pytest.raises(ValidationError):
        AuthorityBoundary(order_capable_credential_present=True)


def test_order_capable_credential_names_are_rejected() -> None:
    assert_no_order_capable_credential({})
    assert_no_order_capable_credential({"CERES_READ_ONLY_ACCESS_TOKEN": "synthetic"})
    with pytest.raises(ValueError):
        assert_no_order_capable_credential({"BROKER_EXECUTION_TOKEN": "synthetic"})
    with pytest.raises(ValueError):
        assert_no_order_capable_credential({"ROBINHOOD_API_KEY": "synthetic"})
    with pytest.raises(ValueError):
        assert_no_order_capable_credential({"ROBINHOOD_AUTH": "synthetic"})
    with pytest.raises(ValueError):
        assert_no_order_capable_credential({"TRADIER_ACCESS_TOKEN": "synthetic"})
    with pytest.raises(ValueError):
        assert_no_order_capable_credential({"OANDA_API_KEY": "synthetic"})
    with pytest.raises(ValueError):
        assert_no_order_capable_credential({"TASTYTRADE_AUTH_TOKEN": "synthetic"})
    with pytest.raises(ValueError):
        assert_no_order_capable_credential({"BROKER_TOKEN": "synthetic"})
    with pytest.raises(ValueError):
        assert_no_order_capable_credential({"BROKER_CREDENTIAL": "synthetic"})
    with pytest.raises(ValueError):
        assert_no_order_capable_credential({"OANDA_API_SECRET": "synthetic"})


def test_public_boundary_rejects_provider_credential() -> None:
    with pytest.raises(ValueError):
        assert_authority_boundary({"ROBINHOOD_API_KEY": "synthetic"})


@pytest.mark.parametrize(
    ("version", "safe"),
    [
        ((3, 51, 3), True),
        ((3, 50, 7), True),
        ((3, 44, 6), True),
        ((3, 49, 1), False),
    ],
)
def test_sqlite_guard_versions(version: tuple[int, ...], safe: bool) -> None:
    assert is_safe_sqlite_version(version) is safe


def test_sqlite_guard_rejects_vulnerable_build() -> None:
    with pytest.raises(SQLiteGuardError):
        require_safe_sqlite((3, 49, 1))


def test_sqlite_guard_owner_override_is_explicit() -> None:
    assert require_safe_sqlite((3, 49, 1), owner_override=True) == (
        3,
        49,
        1,
    )


def test_sqlite_guard_owner_override_is_logged(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level(logging.WARNING, logger="ceres_contracts.sqlite_guard"):
        require_safe_sqlite((3, 49, 1), owner_override=True)
    assert "Owner override accepted" in caplog.text
    assert "3.49.1" in caplog.text
