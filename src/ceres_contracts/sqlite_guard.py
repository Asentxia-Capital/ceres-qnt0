"""SQLite WAL safety guard."""

from __future__ import annotations

import logging
from collections.abc import Sequence

import apsw

LOGGER = logging.getLogger(__name__)


class SQLiteGuardError(RuntimeError):
    """Raised when the SQLite build is unsafe for concurrent WAL writers."""


def is_safe_sqlite_version(version: Sequence[int]) -> bool:
    """Return whether a SQLite version is protected from the WAL reset bug."""
    parts = tuple(version)
    if len(parts) < 3:
        return False
    if parts >= (3, 51, 3):
        return True
    if parts[:2] == (3, 50) and parts[2] >= 7:
        return True
    return parts[:2] == (3, 44) and parts[2] >= 6


def require_safe_sqlite(
    version: Sequence[int] | None = None,
    *,
    owner_override: bool = False,
    using_amalgamation: bool | None = None,
) -> tuple[int, int, int]:
    """Require a safe SQLite build unless an owner explicitly overrides."""
    current = (
        tuple(int(part) for part in apsw.sqlitelibversion().split("."))
        if version is None
        else tuple(version)
    )
    if len(current) != 3:
        raise SQLiteGuardError("SQLite version must contain major, minor, and patch")
    bundled = (
        apsw.using_amalgamation if using_amalgamation is None else (using_amalgamation)
    )
    if not isinstance(bundled, bool):
        raise SQLiteGuardError("APSW amalgamation status must be boolean")
    if not bundled and not owner_override:
        raise SQLiteGuardError("CERES requires APSW's bundled SQLite amalgamation")
    if not is_safe_sqlite_version(current):
        if not owner_override:
            raise SQLiteGuardError(
                "SQLite WAL reset bug: require 3.51.3+, 3.50.7+, or 3.44.6+"
            )
        LOGGER.warning(
            "Owner override accepted for unsafe SQLite version %s",
            ".".join(str(part) for part in current),
        )
    if not bundled:
        LOGGER.warning("Owner override accepted for non-amalgamated APSW SQLite")
    return current[0], current[1], current[2]


def _main() -> int:
    try:
        require_safe_sqlite()
    except SQLiteGuardError as error:
        print(error)
        return 1
    print(f"Bundled APSW SQLite guard passed: {apsw.sqlitelibversion()}")
    return 0


if __name__ == "__main__":
    raise SystemExit(_main())
