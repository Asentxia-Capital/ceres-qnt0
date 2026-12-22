"""In-memory read model. Routes only read what a caller has published."""

from __future__ import annotations

import datetime as dt
import queue
from collections.abc import Callable
from dataclasses import dataclass
from threading import Lock

from ceres_contracts.provider_governance import (
    EntitlementRegistry,
    PurposePolicyExtension,
)
from ceres_contracts.storage_segments import DuckDBHistoryReader
from ceres_features.models import AdmittedObservation, OptionQuoteObservation
from ceres_guardian.models import WatchdogConfig, WatchdogObservation
from ceres_guardian.watchdog import evaluate_watchdog
from ceres_ranking.models import AdvisoryPlan
from ceres_ranking.plans import (
    SpxwIntradayInputs,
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
from .verifier import (
    PlanStreamWindow,
    _check_time_sensitive_gates,
    _read_clock,
    _validate_as_of_utc,
    _verify_storage_freshness,
    verify_spxw_plan_evidence,
)


@dataclass(frozen=True)
class Published[PayloadT]:
    payload: PayloadT
    sources: tuple[SourceInput, ...]
    reader: DuckDBHistoryReader | None = None
    evidence_cutoff_utc: int | None = None


@dataclass(frozen=True)
class _SuppressedPlan:
    reason: str
    as_of_utc: int | None = None
    manual: bool = False


def _evidence_session_date(evidence: PlanEvidence) -> dt.date | None:
    body = evidence.call.body
    if not isinstance(body, OptionQuoteObservation):
        return None
    try:
        return dt.date.fromisoformat(body.expiration_date)
    except ValueError:
        return None


def _validate_effective_cutoff(value: int, *, now: int | None = None) -> int:
    """Validate one effective plan cutoff and reject future timestamps."""
    validated = _validate_as_of_utc(value)
    limit = server_now_ns() if now is None else now
    if validated > limit:
        raise PlanEvidenceRefusal("evidence-not-yet-available")
    return validated


def _is_older_plan_op(
    as_of_utc: int | None,
    refresh_id: int | None,
    other_as_of_utc: int | None,
    other_refresh_id: int,
) -> bool:
    """Order plan publications by (as_of_utc, refresh_id)."""
    if as_of_utc is not None and other_as_of_utc is not None:
        if as_of_utc != other_as_of_utc:
            return as_of_utc < other_as_of_utc
        if refresh_id is not None:
            return refresh_id < other_refresh_id
        return False
    if refresh_id is not None and other_refresh_id > 0:
        return refresh_id < other_refresh_id
    return False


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


def _source_is_live(
    source_time_utc: int,
    *,
    clock: Callable[[], int] | None = None,
) -> bool:
    return source_clock_status(source_time_utc, clock=clock) == "ok"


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
        storage_reader: DuckDBHistoryReader | None = None,
        clock: Callable[[], int] | None = None,
    ) -> None:
        self._entitlements = entitlements
        self._purpose_policy = purpose_policy
        self._storage_reader = storage_reader
        self._clock = clock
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

    @property
    def clock(self) -> Callable[[], int] | None:
        return self._clock

    def now_ns(self) -> int:
        return server_now_ns() if self._clock is None else self._clock()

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
        check_time = self.now_ns() if as_of_utc is None else as_of_utc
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
        as_of_utc: int | None = None,
    ) -> bool:
        """Manually suppress the current plan without advancing publish order.

        Separate from refresh-failure invalidation: does not accept a refresh ID
        and never mutates ``_latest_published_plan_refresh_id`` or
        ``_latest_published_plan_as_of_utc``. A later valid publish clears
        manual suppression.
        """
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError("suppression reason must be a non-empty string")
        validated_as_of = (
            _validate_effective_cutoff(as_of_utc, now=self.now_ns())
            if as_of_utc is not None
            else None
        )
        with self._lock:
            if (
                validated_as_of is not None
                and self._latest_published_plan_as_of_utc is not None
                and validated_as_of < self._latest_published_plan_as_of_utc
            ):
                return False
            self._plan = _SuppressedPlan(
                reason=reason,
                as_of_utc=validated_as_of,
                manual=True,
            )
            return True

    def invalidate_plan_on_failure(
        self,
        reason: str,
        *,
        refresh_id: int,
        as_of_utc: int,
    ) -> bool:
        """Suppress the served plan only if this failure invalidates it.

        Never advances successful publication ordering (``_latest_published_plan_*``)
        and never uses a failed candidate's permissions to hide a plan that the
        store itself still authorizes at the current server time.
        """
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError("suppression reason must be a non-empty string")
        validated_as_of = _validate_effective_cutoff(as_of_utc, now=self.now_ns())
        with self._lock:
            self._validate_refresh_id(refresh_id)
            current = self._plan
            pub_as_of = self._latest_published_plan_as_of_utc
            pub_rid = self._latest_published_plan_refresh_id
            if current is None:
                self._plan = _SuppressedPlan(
                    reason=reason,
                    as_of_utc=validated_as_of,
                    manual=False,
                )
                return True
            if not (
                isinstance(current, Published)
                and isinstance(current.payload, PlanEvidence)
                and current.reader is not None
            ):
                return False
            if _is_older_plan_op(validated_as_of, refresh_id, pub_as_of, pub_rid):
                return False

        # Authoritative invalidation checks use the store's own rights and the
        # served plan's own committed storage at the current server time.
        check_now = self.now_ns()
        if not self._can_display(current.sources, compute=True, historical=True):
            confirmed_reason = "purpose-unauthorized"
        else:
            storage_issue = _verify_storage_freshness(
                current.reader,
                current.payload,
                as_of_utc=check_now,
                verify_record_payloads=True,
            )
            if storage_issue == "provenance-unverified":
                confirmed_reason = "provenance-unverified"
            elif storage_issue == "evidence-superseded":
                confirmed_reason = (
                    reason
                    if reason
                    in {
                        "evidence-not-admissible",
                        "evidence-superseded",
                        "provenance-unverified",
                    }
                    else "evidence-superseded"
                )
            else:
                return False

        with self._lock:
            if self._plan is not current:
                return False
            self._plan = _SuppressedPlan(
                reason=confirmed_reason,
                as_of_utc=validated_as_of,
                manual=False,
            )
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
        """Accept legacy scalar submissions on unverified stores so reads refuse.

        Cannot replace or hide an already-published storage-verified plan.
        """
        with self._lock:
            if (
                isinstance(self._plan, Published)
                and isinstance(self._plan.payload, PlanEvidence)
                and self._plan.reader is not None
            ):
                raise PlanEvidenceRefusal("provenance-unverified")
            self._plan = Published(inputs, tuple(sources))

    def set_plan_evidence(
        self,
        evidence: PlanEvidence,
        *,
        refresh_id: int | None = None,
        as_of_utc: int | None = None,
        reader: DuckDBHistoryReader | None = None,
        stream_windows: tuple[PlanStreamWindow, ...] | None = None,
    ) -> None:
        """Verify and store an observation snapshot bound to committed storage.

        Requires a trusted ``DuckDBHistoryReader`` (argument or store default).
        Validates one effective cutoff (rejecting invalid or future cutoffs
        before acquiring state locks), verifies exact records against their
        committed segments, and never lets unverified or failed submissions
        replace or hide an unaffected valid plan. Successful publication
        ordering is tracked separately from failed attempts.

        The final ``verify_committed_records(..., verify_record_payloads=True,
        stream_windows=stream_windows)`` check under ``self._lock`` is the
        authoritative publication decision point: it pins one read-only SQLite
        WAL snapshot across the selected records and all four build-cutoff
        stream windows. Writes committed before that snapshot starts cause
        publication to fail (``evidence-superseded`` or
        ``provenance-unverified``); concurrent writes committed after that
        snapshot is pinned cannot split the four-stream check and are observed
        by subsequent reads or refreshes.
        """
        observations = evidence.observations()
        if not observations:
            raise PlanEvidenceRefusal("provenance-unverified")
        max_available_time_utc = _validate_as_of_utc(
            max(
                max(obs.available_time_utc for obs in observations),
                max(
                    (rec.available_time_utc for rec in evidence.records),
                    default=0,
                ),
            )
        )
        now = self.now_ns()
        if as_of_utc is not None:
            effective_as_of = _validate_effective_cutoff(as_of_utc, now=now)
            if max_available_time_utc > effective_as_of:
                raise PlanEvidenceRefusal("evidence-not-yet-available")
        else:
            effective_as_of = _validate_effective_cutoff(
                max_available_time_utc,
                now=now,
            )

        effective_reader = reader if reader is not None else self._storage_reader
        if effective_reader is None:
            raise PlanEvidenceRefusal("provenance-unverified")

        obs_session = _evidence_session_date(evidence)
        with self._lock:
            if refresh_id is not None:
                self._validate_refresh_id(refresh_id)
            if _is_older_plan_op(
                effective_as_of,
                refresh_id,
                self._latest_published_plan_as_of_utc,
                self._latest_published_plan_refresh_id,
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
        published = Published(
            evidence,
            sources,
            reader=effective_reader,
            evidence_cutoff_utc=effective_as_of,
        )
        check_now = self.now_ns()
        authorized = self._can_display(sources, compute=True, historical=True)
        failure_reason: str | None = None
        permission_failure = False
        validated_session: dt.date | None = None
        built_expires_at_utc: int | None = None
        built_plan: AdvisoryPlan | None = None

        if not authorized:
            failure_reason = "purpose-unauthorized"
            permission_failure = True
        elif registry is None:
            failure_reason = "feed-unavailable"
        else:
            try:
                verified = build_verified_plan_inputs(
                    evidence,
                    registry,
                    check_now,
                    clock=lambda: check_now,
                )
            except PlanEvidenceRefusal as error:
                failure_reason = str(error)
            else:
                storage_issue = _verify_storage_freshness(
                    effective_reader,
                    evidence,
                    as_of_utc=check_now,
                    verify_record_payloads=True,
                    stream_windows=stream_windows,
                )
                if storage_issue is not None:
                    failure_reason = storage_issue
                else:
                    built = build_spxw_intraday_plan(
                        verified,
                        registry=registry,
                        clock=lambda: check_now,
                    )
                    if not isinstance(built, AdvisoryPlan):
                        failure_reason = built.reason
                    elif built.expires_at_utc <= check_now:
                        failure_reason = "session-closed"
                    elif not _source_is_live(
                        verified.source_time_utc, clock=self.now_ns
                    ):
                        failure_reason = "stale-feed"
                    elif not self._can_display(sources, compute=True, historical=True):
                        failure_reason = "purpose-unauthorized"
                        permission_failure = True
                    else:
                        validated_session = obs_session
                        built_expires_at_utc = built.expires_at_utc
                        built_plan = built

        if failure_reason is not None:
            if refresh_id is not None:
                self.invalidate_plan_on_failure(
                    failure_reason,
                    refresh_id=refresh_id,
                    as_of_utc=effective_as_of,
                )
            if permission_failure:
                raise PermissionError(f"use refused: {failure_reason}")
            raise PlanEvidenceRefusal(failure_reason)

        final_issue: str | None = None
        with self._lock:
            if _is_older_plan_op(
                effective_as_of,
                refresh_id,
                self._latest_published_plan_as_of_utc,
                self._latest_published_plan_refresh_id,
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
            commit_now = self.now_ns()
            if built_expires_at_utc is not None and built_expires_at_utc <= commit_now:
                final_issue = "session-closed"
            else:
                final_issue = _verify_storage_freshness(
                    effective_reader,
                    evidence,
                    as_of_utc=commit_now,
                    verify_record_payloads=True,
                    stream_windows=stream_windows,
                )
            if final_issue is None and built_plan is not None:
                try:
                    post_commit_now = _read_clock(self.now_ns)
                except ValueError:
                    final_issue = "clock-skew"
                else:
                    time_issue = _check_time_sensitive_gates(
                        evidence,
                        built=built_plan,
                        sources=sources,
                        entitlements=self._entitlements,
                        purpose_policy=self._purpose_policy,
                        evidence_cutoff_utc=effective_as_of,
                        effective_cutoff=effective_as_of,
                        now=post_commit_now,
                    )
                    if time_issue is not None:
                        final_issue = time_issue
                        permission_failure = time_issue == "purpose-unauthorized"
            if final_issue is None and validated_session is not None:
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
                if refresh_id is not None:
                    commit_refresh_id = refresh_id
                else:
                    self._next_plan_refresh_id += 1
                    commit_refresh_id = self._next_plan_refresh_id
                if (
                    self._latest_published_plan_as_of_utc is None
                    or effective_as_of > self._latest_published_plan_as_of_utc
                    or (
                        effective_as_of == self._latest_published_plan_as_of_utc
                        and commit_refresh_id > self._latest_published_plan_refresh_id
                    )
                ):
                    self._latest_published_plan_as_of_utc = effective_as_of
                    self._latest_published_plan_refresh_id = commit_refresh_id
                self._plan = published
        if final_issue is not None:
            if refresh_id is not None:
                self.invalidate_plan_on_failure(
                    final_issue,
                    refresh_id=refresh_id,
                    as_of_utc=effective_as_of,
                )
            if permission_failure:
                raise PermissionError(f"use refused: {final_issue}")
            raise PlanEvidenceRefusal(final_issue)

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
            frame.payload.source_time_utc, clock=self.now_ns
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
            frame.payload.source_time_utc, clock=self.now_ns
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
            self.now_ns(),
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
        """Serve the current verified plan or refuse on any failed gate.

        Runs an early fail-fast check at ``pre_now = server_now_ns()``, builds
        the advisory plan, then makes the authoritative freshness, rights,
        committed-storage snapshot (verifying selected Parquet files without
        replaying storage or rescanning all four streams), and sentinel/identity
        decision at ``decision_now = server_now_ns()`` immediately before
        returning ``status="ok"``.
        """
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
        if not isinstance(inputs.payload, PlanEvidence) or inputs.reader is None:
            if not self._can_display(
                inputs.sources,
                compute=True,
                historical=isinstance(inputs.payload, PlanEvidence),
            ):
                return refuse("purpose-unauthorized")
            return refuse("provenance-unverified")
        response = verify_spxw_plan_evidence(
            inputs.payload,
            reader=inputs.reader,
            registry=registry,
            entitlements=self._entitlements,
            purpose_policy=self._purpose_policy,
            sentinel=sentinel,
            evidence_cutoff_utc=inputs.evidence_cutoff_utc,
            clock=self.now_ns,
            verify_record_payloads=False,
            _plan_builder=build_spxw_intraday_plan,
        )
        if response.status != "ok" or response.plan is None:
            return response
        with self._lock:
            if self._sentinel != "GREEN":
                return refuse("sentinel-not-green", self._sentinel)
            if self._plan is not inputs or self._registry is not registry:
                return refuse("evidence-superseded")
            try:
                final_now = _read_clock(self.now_ns)
            except ValueError:
                return refuse("clock-skew")
            effective_cutoff = (
                inputs.evidence_cutoff_utc
                if inputs.evidence_cutoff_utc is not None
                else final_now
            )
            time_issue = _check_time_sensitive_gates(
                inputs.payload,
                built=response.plan,
                sources=inputs.sources,
                entitlements=self._entitlements,
                purpose_policy=self._purpose_policy,
                evidence_cutoff_utc=inputs.evidence_cutoff_utc,
                effective_cutoff=effective_cutoff,
                now=final_now,
            )
            if time_issue is not None:
                return refuse(time_issue)
        return response
