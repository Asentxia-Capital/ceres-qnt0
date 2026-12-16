"""In-process caps. The limits come from configuration, not from a clock.

Every FlowClient in this process shares PROCESS_IN_FLIGHT. A lock that
also covers other processes is an owner follow-up.
"""

from __future__ import annotations

from threading import BoundedSemaphore, Lock

from .errors import FlowError

_MAX_CAP = 3


class InFlightGate:
    """Allow at most `limit` overlapping reads. Extra reads fail immediately."""

    def __init__(self, limit: int) -> None:
        if type(limit) is not int or not 1 <= limit <= _MAX_CAP:
            raise FlowError("invalid-concurrency")
        self._semaphore = BoundedSemaphore(limit)

    def __enter__(self) -> InFlightGate:
        if not self._semaphore.acquire(blocking=False):
            raise FlowError("concurrent-cap")
        return self

    def __exit__(self, *_args: object) -> bool:
        self._semaphore.release()
        return False


class RequestBudget:
    """Count attempts for one client. A failed attempt stays consumed."""

    def __init__(self, limit: int) -> None:
        if type(limit) is not int or not 1 <= limit <= _MAX_CAP:
            raise FlowError("invalid-request-cap")
        self._limit = limit
        self._used = 0
        self._lock = Lock()

    def reserve(self) -> None:
        with self._lock:
            if self._used >= self._limit:
                raise FlowError("request-cap")
            self._used += 1


PROCESS_IN_FLIGHT = InFlightGate(_MAX_CAP)
