"""In-memory read model. Routes only read what a caller has published."""

from __future__ import annotations

import datetime as dt
import queue
from dataclasses import dataclass
from threading import Lock

from pydantic import TypeAdapter, ValidationError

from ceres_contracts.contracts import NanosecondTimestamp
from ceres_contracts.provider_governance import (
    EntitlementRegistry,
    PurposePolicyExtension,
)
from ceres_features.models import AdmittedObservation, OptionQuoteObservation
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


@dataclass(frozen=True)
class _SuppressedPlan:
    reason: str


def _evidence_session_date(evidence: PlanEvidence) -> dt.date | None:
    body = evidence.call.body
    if not isinstance(body, OptionQuoteObservation):
        return None
    try:
        return dt.date.fromisoformat(body.expiration_date)
    except ValueError:
        return None


_NANOSECOND_ADAPTER = TypeAdapter(NanosecondTimestamp)


def _validate_as_of_utc(value: int) -> int:
    try:
        return _NANOSECOND_ADAPTER.validate_python(value)
    except ValidationError as error:
        raise ValueError("invalid plan as_of_utc") from error


def _progress_key(obs: AdmittedObservation) -> tuple[str, ...]:
    if isinstance(obs.body, OptionQuoteObservation):
        return (
            obs.stream.source,
            obs.stream.canonical_symbol,
            obs.stream.record_type,
            obs.body.expiration_date,
            format(obs.body.strike.normalize(), "f"),
            obs.body.option_right,
        )
    return (
        obs.stream.source,
        obs.stream.canonical_symbol,
        obs.stream.record_type,
    )


def _is_older_evidence(
    evidence: PlanEvidence,
    obs_session: dt.date | None,
    active_session: dt.date | None,
    revisions: dict[tuple[str, str, str], int],
    stream_sequences: dict[tuple[str, ...], int],
) -> bool:
    if active_session is None:
        return False
    if obs_session is not None and obs_session < active_session:
        return True
    if obs_session is not None and obs_session > active_session:
        return False
    observations = evidence.observations()
    if any(
        obs.revision
        < revisions.get((obs.stream.source, obs.stream.record_type, obs.record_id), -1)
        for obs in observations
    ):
        return True
    stream_max: dict[tuple[str, ...], int] = {}
    for obs in observations:
        progress_key = _progress_key(obs)
        prior = stream_max.get(progress_key, -1)
        if obs.sequence_number > prior:
            stream_max[progress_key] = obs.sequence_number
    return any(
        seq < stream_sequences.get(progress_key, -1)
        for progress_key, seq in stream_max.items()
    )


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
        self._plan: (
            Published[SpxwIntradayInputs | PlanEvidence] | _SuppressedPlan | None
        ) = None
        self._registry: Registry | None = None
        self._next_plan_refresh_id: int = 0
        self._latest_published_plan_refresh_id: int = 0
        self._latest_published_plan_as_of_utc: int | None = None
        self._plan_revision_session: dt.date | None = None
        self._plan_revisions: dict[tuple[str, str, str], int] = {}
        self._plan_stream_sequences: dict[tuple[str, ...], int] = {}
        self._subscribers: list[queue.Queue[Published[SpxStateFrame] | None]] = []

    @property
    def entitlements(self) -> EntitlementRegistry | None:
        return self._entitlements

    @property
    def purpose_policy(self) -> PurposePolicyExtension | None:
        return self._purpose_policy

    def begin_plan_refresh(self) -> int:
        """Allocate a monotonically increasing refresh ID for plan publication."""
        with self._lock:
            self._next_plan_refresh_id += 1
            return self._next_plan_refresh_id

    def _validate_refresh_id(self, refresh_id: int) -> None:
        if type(refresh_id) is not int or not (
            1 <= refresh_id <= self._next_plan_refresh_id
        ):
            raise ValueError("invalid plan refresh id")

    def require_plan_authorization(
        self,
        sources: tuple[SourceInput, ...],
        *,
        as_of_utc: int | None = None,
    ) -> None:
        """Require local_compute, derived_use, and display rights for plan inputs."""
        check_time = server_now_ns() if as_of_utc is None else as_of_utc
        require_display_inputs(
            sources,
            self._entitlements,
            self._purpose_policy,
            check_time,
            compute=True,
        )

    def suppress_plan(
        self,
        reason: str,
        *,
        refresh_id: int | None = None,
        as_of_utc: int | None = None,
    ) -> bool:
        """Suppress the current plan unless a newer refresh or cutoff applied."""
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError("suppression reason must be a non-empty string")
        if as_of_utc is not None:
            _validate_as_of_utc(as_of_utc)
        with self._lock:
            if refresh_id is not None:
                self._validate_refresh_id(refresh_id)
                if refresh_id < self._latest_published_plan_refresh_id:
                    return False
            if (
                as_of_utc is not None
                and self._latest_published_plan_as_of_utc is not None
                and as_of_utc < self._latest_published_plan_as_of_utc
            ):
                return False
            if refresh_id is not None:
                self._latest_published_plan_refresh_id = refresh_id
            else:
                self._next_plan_refresh_id += 1
                self._latest_published_plan_refresh_id = self._next_plan_refresh_id
            self._plan = _SuppressedPlan(reason=reason)
            return True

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

    def set_plan_evidence(
        self,
        evidence: PlanEvidence,
        *,
        refresh_id: int | None = None,
        as_of_utc: int | None = None,
    ) -> None:
        """Store the observation snapshot used to derive a publishable plan.

        When ``refresh_id`` is supplied (by a refresh publisher), validation
        runs before commit: failures suppress the prior plan unless a newer
        refresh or newer ``as_of_utc`` cutoff already applied, and older
        refreshes, cutoffs, or revisions never overwrite or hide a newer valid
        plan. Active-session revision and per-contract progress tracking
        advances only after the entire snapshot passes validation.
        """
        if as_of_utc is not None:
            _validate_as_of_utc(as_of_utc)
        obs_session = _evidence_session_date(evidence)
        with self._lock:
            if refresh_id is not None:
                self._validate_refresh_id(refresh_id)
                if refresh_id < self._latest_published_plan_refresh_id:
                    raise PlanEvidenceRefusal("evidence-superseded")
            if (
                as_of_utc is not None
                and self._latest_published_plan_as_of_utc is not None
                and as_of_utc < self._latest_published_plan_as_of_utc
            ):
                raise PlanEvidenceRefusal("evidence-superseded")
            if _is_older_evidence(
                evidence,
                obs_session,
                self._plan_revision_session,
                self._plan_revisions,
                self._plan_stream_sequences,
            ):
                raise PlanEvidenceRefusal("evidence-superseded")
            registry = self._registry

        sources = evidence.sources()
        published = Published(evidence, sources)
        authorized = self._can_display(sources, compute=True, historical=True)
        failure_reason: str | None = None
        permission_failure = False
        validated_session: dt.date | None = None

        if not authorized:
            failure_reason = "purpose-unauthorized"
            permission_failure = True
        elif registry is None:
            failure_reason = "feed-unavailable"
        else:
            try:
                verified = build_verified_plan_inputs(
                    evidence, registry, server_now_ns()
                )
            except PlanEvidenceRefusal as error:
                failure_reason = str(error)
            else:
                built = build_spxw_intraday_plan(verified, registry=registry)
                if not isinstance(built, AdvisoryPlan):
                    failure_reason = built.reason
                elif not _source_is_live(verified.source_time_utc):
                    failure_reason = "stale-feed"
                elif not self._can_display(sources, compute=True, historical=True):
                    failure_reason = "purpose-unauthorized"
                    permission_failure = True
                else:
                    validated_session = obs_session

        if refresh_id is not None and failure_reason is not None:
            self.suppress_plan(
                failure_reason, refresh_id=refresh_id, as_of_utc=as_of_utc
            )
            if permission_failure:
                raise PermissionError(f"use refused: {failure_reason}")
            raise PlanEvidenceRefusal(failure_reason)

        with self._lock:
            if refresh_id is not None:
                if refresh_id < self._latest_published_plan_refresh_id:
                    raise PlanEvidenceRefusal("evidence-superseded")
            if (
                as_of_utc is not None
                and self._latest_published_plan_as_of_utc is not None
                and as_of_utc < self._latest_published_plan_as_of_utc
            ):
                raise PlanEvidenceRefusal("evidence-superseded")
            if _is_older_evidence(
                evidence,
                obs_session,
                self._plan_revision_session,
                self._plan_revisions,
                self._plan_stream_sequences,
            ):
                raise PlanEvidenceRefusal("evidence-superseded")
            if failure_reason is None and validated_session is not None:
                if (
                    self._plan_revision_session is None
                    or validated_session > self._plan_revision_session
                ):
                    self._plan_revisions.clear()
                    self._plan_stream_sequences.clear()
                    self._plan_revision_session = validated_session
                for obs in evidence.observations():
                    key = (obs.stream.source, obs.stream.record_type, obs.record_id)
                    existing = self._plan_revisions.get(key, -1)
                    if obs.revision > existing:
                        self._plan_revisions[key] = obs.revision
                    progress_key = _progress_key(obs)
                    existing_seq = self._plan_stream_sequences.get(progress_key, -1)
                    if obs.sequence_number > existing_seq:
                        self._plan_stream_sequences[progress_key] = obs.sequence_number
                commit_as_of = (
                    as_of_utc
                    if as_of_utc is not None
                    else max(obs.available_time_utc for obs in evidence.observations())
                )
                if (
                    self._latest_published_plan_as_of_utc is None
                    or commit_as_of > self._latest_published_plan_as_of_utc
                ):
                    self._latest_published_plan_as_of_utc = commit_as_of
                if refresh_id is not None:
                    self._latest_published_plan_refresh_id = refresh_id
                else:
                    self._next_plan_refresh_id += 1
                    self._latest_published_plan_refresh_id = self._next_plan_refresh_id
            self._plan = published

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
        if isinstance(inputs, _SuppressedPlan):
            return refuse(inputs.reason)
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
