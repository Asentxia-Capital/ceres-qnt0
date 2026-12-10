"""SQLite WAL safety guard."""

from __future__ import annotations

import logging
import sqlite3
from collections.abc import Sequence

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
) -> tuple[int, int, int]:
    """Require a safe SQLite build unless an owner explicitly overrides."""
    current = tuple(sqlite3.sqlite_version_info if version is None else version)
    if len(current) != 3:
        raise SQLiteGuardError("SQLite version must contain major, minor, and patch")
    if not is_safe_sqlite_version(current):
        if not owner_override:
            raise SQLiteGuardError(
                "SQLite WAL reset bug: require 3.51.3+, 3.50.7+, or 3.44.6+"
            )
        LOGGER.warning(
            "Owner override accepted for unsafe SQLite version %s",
            ".".join(str(part) for part in current),
        )
    return current[0], current[1], current[2]


def _main() -> int:
    try:
        require_safe_sqlite()
    except SQLiteGuardError as error:
        print(error)
        return 1
    print(f"SQLite guard passed: {sqlite3.sqlite_version}")
    return 0


if __name__ == "__main__":
    raise SystemExit(_main())
