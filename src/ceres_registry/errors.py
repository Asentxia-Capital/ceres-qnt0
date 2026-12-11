"""Fail-closed errors for the instrument registry and calendar."""

from __future__ import annotations


class RegistryError(Exception):
    """Base error for registry load and lookup failures."""


class UnverifiedFactError(RegistryError):
    """A market fact is marked todo-verify and cannot be used."""

    def __init__(self, fact_id: str, detail: str) -> None:
        self.fact_id = fact_id
        super().__init__(f"{fact_id}: {detail}")


class CalendarCoverageError(RegistryError):
    """The calendar does not cover the requested civil date."""


class DefinitionNotEffective(RegistryError):
    """No instrument or calendar revision is effective at the requested time."""


class OpenValidityError(RegistryError):
    """The contract requires a closed validity window and none is recorded."""


class RevisionError(RegistryError):
    """Revision windows overlap or disagree about invalidation."""


class AmbiguousScheduleError(RegistryError):
    """Two cited sessions claim the same instant."""
