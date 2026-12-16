"""A bounded rolling snapshot budget shared by local feed instances."""

from __future__ import annotations

import json
import os
import sys
from collections import deque
from collections.abc import Callable
from contextlib import contextmanager
from pathlib import Path
from tempfile import NamedTemporaryFile
from threading import Lock
from time import monotonic_ns, time_ns

from .models import FeedError


class SnapshotLimiter:
    def __init__(
        self,
        requests: int = 60,
        window_ns: int = 30_000_000_000,
        *,
        clock_ns: Callable[[], int] = monotonic_ns,
    ) -> None:
        if type(requests) is not int or not 0 < requests <= 60:
            raise ValueError("snapshot request budget exceeds the bound")
        if type(window_ns) is not int or window_ns < 30_000_000_000:
            raise ValueError("snapshot window is below the bound")
        self._requests, self._window_ns = requests, window_ns
        self._clock = clock_ns
        self._calls: deque[int] = deque()
        self._last: int | None = None
        self._lock = Lock()

    def reserve(self) -> None:
        with self._lock:
            now = self._clock()
            if (
                type(now) is not int
                or now < 0
                or (self._last is not None and now < self._last)
            ):
                raise FeedError("monotonic-clock-invalid")
            self._last = now
            while self._calls and now - self._calls[0] > self._window_ns:
                self._calls.popleft()
            if len(self._calls) >= self._requests:
                raise FeedError("snapshot-rate-limited")
            self._calls.append(now)


@contextmanager
def _exclusive_file(path: Path):
    if path.is_symlink():
        raise FeedError("snapshot-budget-invalid")
    with path.open("a+b") as handle:
        handle.seek(0, 2)
        if handle.tell() == 0:
            handle.write(b" ")
            handle.flush()
        handle.seek(0)
        try:
            if sys.platform == "win32":
                import msvcrt

                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            raise FeedError("snapshot-budget-busy") from None
        try:
            yield
        finally:
            handle.seek(0)
            if sys.platform == "win32":
                msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


class SharedSnapshotLimiter:
    """Persist request times only, under an OS lock shared by CLI invocations."""

    def __init__(
        self,
        path: Path | None = None,
        *,
        clock_ns: Callable[[], int] = monotonic_ns,
        utc_ns: Callable[[], int] = time_ns,
    ) -> None:
        self._path = path or Path.home() / ".ceres" / "moomoo-snapshot-budget.json"
        self._clock, self._utc = clock_ns, utc_ns
        self._lock = Lock()

    def reserve(self) -> None:
        with self._lock:
            try:
                self._path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                with _exclusive_file(self._path.with_suffix(".lock")):
                    self._reserve_locked()
            except OSError:
                raise FeedError("snapshot-budget-unavailable") from None

    def _reserve_locked(self) -> None:
        now, utc = self._clock(), self._utc()
        if type(now) is not int or type(utc) is not int or min(now, utc) < 0:
            raise FeedError("snapshot-budget-clock-invalid")
        window = 30_000_000_000
        calls = []
        if self._path.exists():
            if self._path.is_symlink() or self._path.stat().st_size > 8192:
                raise FeedError("snapshot-budget-invalid")
            try:
                state = json.loads(self._path.read_text(encoding="ascii"))
                last, last_utc, calls = (
                    state["mono_ns"],
                    state["utc_ns"],
                    state["calls"],
                )
                if (
                    type(last) is not int
                    or type(last_utc) is not int
                    or min(last, last_utc) < 0
                    or not isinstance(calls, list)
                    or len(calls) > 60
                    or any(type(v) is not int or not 0 <= v <= last for v in calls)
                    or calls != sorted(calls)
                ):
                    raise ValueError("invalid budget")
            except (ValueError, TypeError, KeyError):
                raise FeedError("snapshot-budget-invalid") from None
            if utc < last_utc:
                raise FeedError("snapshot-budget-clock-invalid")
            if now < last:
                # A fresh boot may reset the monotonic clock. Require a full
                # quiet interval since the previous reservation before reset.
                if utc - last_utc <= window:
                    raise FeedError("snapshot-budget-clock-invalid")
                calls = []
            elif abs((utc - last_utc) - (now - last)) > 1_000_000_000:
                if min(utc - last_utc, now - last) <= window:
                    raise FeedError("snapshot-budget-clock-invalid")
                calls = []
        calls = [value for value in calls if now - value <= window]
        if len(calls) >= 60:
            raise FeedError("snapshot-rate-limited")
        calls.append(now)
        temporary = None
        try:
            with NamedTemporaryFile(
                mode="w",
                encoding="ascii",
                dir=self._path.parent,
                prefix="budget-",
                delete=False,
            ) as handle:
                temporary = Path(handle.name)
                handle.write(
                    json.dumps({"mono_ns": now, "utc_ns": utc, "calls": calls})
                )
                handle.flush()
                os.fsync(handle.fileno())
            temporary.replace(self._path)
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)


PROCESS_LIMITER = SharedSnapshotLimiter()
