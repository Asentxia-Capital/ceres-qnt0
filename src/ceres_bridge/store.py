"""In-memory read model. Routes only read what a caller has published."""

from __future__ import annotations

import queue
from dataclasses import dataclass
from threading import Lock

from ceres_contracts.provider_governance import (
    EntitlementRegistry,
    PurposePolicyExtension,
)
from ceres_guardian.models import WatchdogConfig, WatchdogObservation
from ceres_guardian.watchdog import evaluate_watchdog
from ceres_ranking.models import AdvisoryPlan
from ceres_ranking.plans import (
    SpxwIntradayInputs,
    SpxwPlanRefusal,
    build_spxw_intraday_plan,
)
from ceres_registry import Registry
from ceres_registry.timeutil import server_now_ns, source_clock_status

from .governance import SourceInput, require_display_inputs
from .ladder import build_spxw_ladder
from .models import (
    HealthResponse,
    LadderRequest,
    SentinelName,
    SpxStateFrame,
    SpxwLadderResponse,
    SpxwPlanResponse,
)
from .plan_evidence import PlanEvidence, PlanEvidenceRefusal, build_verified_plan_inputs
from .snapshot import compose_spx_state


@dataclass(frozen=True)
class Published[PayloadT]:
    payload: PayloadT
    sources: tuple[SourceInput, ...]


def _enqueue(
    updates: queue.Queue[Published[SpxStateFrame] | None],
    frame: Published[SpxStateFrame] | None,
) -> None:
    enqueue = queue.Queue.put
    enqueue(updates, frame)


def _source_is_live(source_time_utc: int) -> bool:
    return source_clock_status(source_time_utc) == "ok"


def _dequeue(
    updates: queue.Queue[Published[SpxStateFrame] | None], timeout: float
) -> Published[SpxStateFrame] | None:
    dequeue = queue.Queue.get
    try:
        return dequeue(updates, True, timeout)
    except queue.Empty:
        return None


class BridgeStore:
    """Process-local snapshots. Publishing notifies stream subscribers."""

    def __init__(
        self,
        *,
        entitlements: EntitlementRegistry | None = None,
        purpose_policy: PurposePolicyExtension | None = None,
    ) -> None:
        self._entitlements = entitlements
        self._purpose_policy = purpose_policy
        self._lock = Lock()
        self._sentinel: SentinelName = "UNKNOWN"
        self._watchdog_observation: WatchdogObservation | None = None
        self._watchdog_config: WatchdogConfig | None = None
        self._frame: Published[SpxStateFrame] | None = None
        self._ladder: Published[LadderRequest] | None = None
        self._plan: Published[SpxwIntradayInputs | PlanEvidence] | None = None
        self._registry: Registry | None = None
        self._subscribers: list[queue.Queue[Published[SpxStateFrame] | None]] = []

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

    def set_ladder(
        self, request: LadderRequest, *, sources: tuple[SourceInput, ...] = ()
    ) -> None:
        """Store a ladder. A non-GREEN sentinel is not replaced by the payload."""
        with self._lock:
            self._ladder = Published(request, tuple(sources))

    def set_plan(
        self, inputs: SpxwIntradayInputs, *, sources: tuple[SourceInput, ...] = ()
    ) -> None:
        """Accept legacy scalar submissions so reads can explicitly refuse them."""
        with self._lock:
            self._plan = Published(inputs, tuple(sources))

    def set_plan_evidence(self, evidence: PlanEvidence) -> None:
        """Stage the observation snapshot used to derive a publishable plan."""
        with self._lock:
            self._plan = Published(evidence, evidence.sources())

    def publish_frame(
        self, frame: SpxStateFrame, *, sources: tuple[SourceInput, ...] = ()
    ) -> None:
        published = Published(frame, tuple(sources))
        with self._lock:
            self._frame = published
            targets = list(self._subscribers)
        for subscriber in targets:
            _enqueue(subscriber, published)

    def publish_completed_update(
        self, *, sources: tuple[SourceInput, ...] = (), **kwargs: object
    ) -> SpxStateFrame:
        self._require_display(sources, compute=True)
        frame = compose_spx_state(**kwargs)
        self.publish_frame(frame, sources=sources)
        return frame

    def frame(self) -> SpxStateFrame | None:
        """Return the snapshot only while Sentinel is GREEN and the source is live."""
        with self._lock:
            sentinel = self._sentinel
            frame = self._frame
        if sentinel != "GREEN" or frame is None:
            return None
        if not self._can_display(frame.sources) or not _source_is_live(
            frame.payload.source_time_utc
        ):
            return None
        return frame.payload

    def admit_stream_frame(self, frame: Published[SpxStateFrame]) -> bool:
        """True when this frame may be pushed on the read socket."""
        with self._lock:
            sentinel = self._sentinel
        if sentinel != "GREEN":
            return False
        return self._can_display(frame.sources) and _source_is_live(
            frame.payload.source_time_utc
        )

    def _require_display(
        self,
        sources: tuple[SourceInput, ...],
        *,
        compute: bool,
        historical: bool = False,
    ) -> None:
        if not historical and any(source.freshness != "live" for source in sources):
            raise PermissionError("use refused: delayed-as-live")
        require_display_inputs(
            sources,
            self._entitlements,
            self._purpose_policy,
            server_now_ns(),
            compute=compute,
        )

    def _can_display(
        self,
        sources: tuple[SourceInput, ...],
        *,
        compute: bool = False,
        historical: bool = False,
    ) -> bool:
        try:
            self._require_display(sources, compute=compute, historical=historical)
        except PermissionError:
            return False
        return True

    def subscribe(self) -> queue.Queue[Published[SpxStateFrame] | None]:
        updates: queue.Queue[Published[SpxStateFrame] | None] = queue.Queue()
        with self._lock:
            self._subscribers.append(updates)
            if self._frame is not None:
                _enqueue(updates, self._frame)
        return updates

    def close_subscription(
        self, updates: queue.Queue[Published[SpxStateFrame] | None]
    ) -> None:
        """Unblock a stream reader. ``None`` means the socket is closing."""
        _enqueue(updates, None)

    def wait_frame(
        self,
        updates: queue.Queue[Published[SpxStateFrame] | None],
        timeout: float = 0.25,
    ) -> Published[SpxStateFrame] | None:
        return _dequeue(updates, timeout)

    def unsubscribe(
        self, updates: queue.Queue[Published[SpxStateFrame] | None]
    ) -> None:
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
        if not self._can_display(request.sources, compute=True):
            return SpxwLadderResponse(
                status="abstain", reason="purpose-unauthorized", sentinel=sentinel
            )
        return build_spxw_ladder(request.payload, registry=registry)

    def plan(self) -> SpxwPlanResponse:
        with self._lock:
            inputs = self._plan
            registry = self._registry
            sentinel = self._sentinel

        def refuse(reason: str, status: SentinelName = sentinel) -> SpxwPlanResponse:
            return SpxwPlanResponse(
                status="refused",
                reason=reason,
                sentinel=status,
                correlation_id="bridge:no-plan",
            )

        if sentinel != "GREEN":
            return refuse("sentinel-not-green")
        if inputs is None or registry is None:
            return refuse("feed-unavailable")
        if not self._can_display(
            inputs.sources,
            compute=True,
            historical=isinstance(inputs.payload, PlanEvidence),
        ):
            return refuse("purpose-unauthorized")
        if not isinstance(inputs.payload, PlanEvidence):
            return refuse("provenance-unverified")
        try:
            verified = build_verified_plan_inputs(
                inputs.payload, registry, server_now_ns()
            )
        except PlanEvidenceRefusal as error:
            return refuse(str(error))
        built = build_spxw_intraday_plan(verified, registry=registry)
        if isinstance(built, AdvisoryPlan):
            if not _source_is_live(verified.source_time_utc):
                return refuse("stale-feed")
            if not self._can_display(inputs.sources, compute=True, historical=True):
                return refuse("purpose-unauthorized")
            with self._lock:
                if self._sentinel != "GREEN":
                    return refuse("sentinel-not-green", self._sentinel)
                if self._plan is not inputs or self._registry is not registry:
                    return refuse("evidence-superseded")
            return SpxwPlanResponse(
                status="ok",
                sentinel=sentinel,
                correlation_id=verified.correlation_id,
                plan=built,
            )
        refusal: SpxwPlanRefusal = built
        return SpxwPlanResponse(
            status="refused",
            reason=refusal.reason,
            sentinel=refusal.sentinel,
            correlation_id=refusal.correlation_id,
        )
