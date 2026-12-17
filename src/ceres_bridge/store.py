"""In-memory read model. Routes only read what a caller has published."""

from __future__ import annotations

import queue
from threading import Lock

from ceres_guardian.models import WatchdogConfig, WatchdogObservation
from ceres_guardian.watchdog import evaluate_watchdog
from ceres_ranking.models import AdvisoryPlan
from ceres_ranking.plans import (
    SpxwIntradayInputs,
    SpxwPlanRefusal,
    build_spxw_intraday_plan,
)
from ceres_registry import Registry
from ceres_registry.timeutil import source_clock_status

from .ladder import build_spxw_ladder
from .models import (
    HealthResponse,
    LadderRequest,
    SentinelName,
    SpxStateFrame,
    SpxwLadderResponse,
    SpxwPlanResponse,
)
from .snapshot import compose_spx_state


def _enqueue(
    updates: queue.Queue[SpxStateFrame | None], frame: SpxStateFrame | None
) -> None:
    enqueue = queue.Queue.put
    enqueue(updates, frame)


def _source_is_live(source_time_utc: int) -> bool:
    return source_clock_status(source_time_utc) == "ok"


def _dequeue(
    updates: queue.Queue[SpxStateFrame | None], timeout: float
) -> SpxStateFrame | None:
    dequeue = queue.Queue.get
    try:
        return dequeue(updates, True, timeout)
    except queue.Empty:
        return None


class BridgeStore:
    """Process-local snapshots. Publishing notifies stream subscribers."""

    def __init__(self) -> None:
        self._lock = Lock()
        self._sentinel: SentinelName = "UNKNOWN"
        self._watchdog_observation: WatchdogObservation | None = None
        self._watchdog_config: WatchdogConfig | None = None
        self._frame: SpxStateFrame | None = None
        self._ladder: LadderRequest | None = None
        self._plan: SpxwIntradayInputs | None = None
        self._registry: Registry | None = None
        self._subscribers: list[queue.Queue[SpxStateFrame | None]] = []

    def set_sentinel(self, status: SentinelName) -> None:
        with self._lock:
            self._sentinel = status

    def set_watchdog(
        self, observation: WatchdogObservation, config: WatchdogConfig
    ) -> None:
        with self._lock:
            self._watchdog_observation = observation
            self._watchdog_config = config

    def set_registry(self, registry: Registry) -> None:
        if not isinstance(registry, Registry):
            raise TypeError("registry must be a loaded Registry")
        with self._lock:
            self._registry = registry

    def set_ladder(self, request: LadderRequest) -> None:
        """Store a ladder. A non-GREEN sentinel is not replaced by the payload."""
        with self._lock:
            self._ladder = request

    def set_plan(self, inputs: SpxwIntradayInputs) -> None:
        """Store a plan. A non-GREEN sentinel is not replaced by the payload."""
        with self._lock:
            self._plan = inputs

    def publish_frame(self, frame: SpxStateFrame) -> None:
        with self._lock:
            self._frame = frame
            targets = list(self._subscribers)
        for subscriber in targets:
            _enqueue(subscriber, frame)

    def publish_completed_update(self, **kwargs: object) -> SpxStateFrame:
        frame = compose_spx_state(**kwargs)
        self.publish_frame(frame)
        return frame

    def frame(self) -> SpxStateFrame | None:
        """Return the snapshot only while Sentinel is GREEN and the source is live."""
        with self._lock:
            sentinel = self._sentinel
            frame = self._frame
        if sentinel != "GREEN" or frame is None:
            return None
        if not _source_is_live(frame.source_time_utc):
            return None
        return frame

    def admit_stream_frame(self, frame: SpxStateFrame) -> bool:
        """True when this frame may be pushed on the read socket."""
        with self._lock:
            sentinel = self._sentinel
        if sentinel != "GREEN":
            return False
        return _source_is_live(frame.source_time_utc)

    def subscribe(self) -> queue.Queue[SpxStateFrame | None]:
        updates: queue.Queue[SpxStateFrame | None] = queue.Queue()
        with self._lock:
            self._subscribers.append(updates)
            if self._frame is not None:
                _enqueue(updates, self._frame)
        return updates

    def close_subscription(self, updates: queue.Queue[SpxStateFrame | None]) -> None:
        """Unblock a stream reader. ``None`` means the socket is closing."""
        _enqueue(updates, None)

    def wait_frame(
        self, updates: queue.Queue[SpxStateFrame | None], timeout: float = 0.25
    ) -> SpxStateFrame | None:
        return _dequeue(updates, timeout)

    def unsubscribe(self, updates: queue.Queue[SpxStateFrame | None]) -> None:
        with self._lock:
            if updates in self._subscribers:
                self._subscribers.remove(updates)
        self.close_subscription(updates)

    def health(self) -> HealthResponse:
        with self._lock:
            sentinel = self._sentinel
            observation = self._watchdog_observation
            config = self._watchdog_config
        if observation is None or config is None:
            observation = WatchdogObservation(
                as_of_ts=0,
                monitoring_available=False,
                code_version="0" * 40,
                alert_id="watchdog:bridge-unconfigured",
            )
            config = WatchdogConfig(
                heartbeat_stale_after_ns=1,
                heartbeat_dead_after_ns=2,
                feed_stale_after_ns=1,
            )
        return HealthResponse(
            sentinel=sentinel,
            watchdog=evaluate_watchdog(observation, config),
        )

    def ladder(self) -> SpxwLadderResponse:
        with self._lock:
            request = self._ladder
            registry = self._registry
            sentinel = self._sentinel
        if sentinel != "GREEN":
            return SpxwLadderResponse(
                status="abstain",
                reason="sentinel-not-green",
                sentinel=sentinel,
            )
        if request is None or registry is None:
            return SpxwLadderResponse(
                status="abstain",
                reason="feed-unavailable",
                sentinel=sentinel,
            )
        return build_spxw_ladder(request, registry=registry)

    def plan(self) -> SpxwPlanResponse:
        with self._lock:
            inputs = self._plan
            registry = self._registry
            sentinel = self._sentinel
        correlation = inputs.correlation_id if inputs is not None else "bridge:no-plan"
        if sentinel != "GREEN":
            return SpxwPlanResponse(
                status="refused",
                reason="sentinel-not-green",
                sentinel=sentinel,
                correlation_id=correlation,
            )
        if inputs is None or registry is None:
            return SpxwPlanResponse(
                status="refused",
                reason="feed-unavailable",
                sentinel=sentinel,
                correlation_id=correlation,
            )
        built = build_spxw_intraday_plan(inputs, registry=registry)
        if isinstance(built, AdvisoryPlan):
            return SpxwPlanResponse(
                status="ok",
                sentinel=sentinel,
                correlation_id=inputs.correlation_id,
                plan=built,
            )
        refusal: SpxwPlanRefusal = built
        return SpxwPlanResponse(
            status="refused",
            reason=refusal.reason,
            sentinel=refusal.sentinel,
            correlation_id=refusal.correlation_id,
        )
