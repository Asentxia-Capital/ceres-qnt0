"""In-memory read model. Routes only read what a caller has published."""

from __future__ import annotations

import datetime as dt
import hashlib
import queue
import re
import uuid
from collections.abc import Callable
from dataclasses import dataclass, replace
from threading import Event, Lock, Thread

from apsw import Error as SqliteError

from ceres_contracts.contracts import MAX_INT64, Bar
from ceres_contracts.provider_governance import (
    EntitlementRegistry,
    PurposePolicyExtension,
)
from ceres_contracts.storage_contracts import StorageRecord
from ceres_contracts.storage_segments import (
    DuckDBHistoryReader,
    StorageEntitlementError,
    StorageReadError,
)
from ceres_features.bindings import FeatureBindings
from ceres_features.cross_market import CrossInputs
from ceres_features.models import (
    AdmittedObservation,
    FeatureIntegrityError,
    OptionQuoteObservation,
)
from ceres_features.watermark import (
    require_committed_provenance,
    resolve_committed_body,
)
from ceres_guardian.models import WatchdogConfig, WatchdogObservation
from ceres_guardian.watchdog import evaluate_watchdog
from ceres_ranking.models import AdvisoryPlan
from ceres_ranking.plans import (
    SpxwIntradayInputs,
    build_spxw_intraday_plan,
    resolve_spxw_zero_dte,
)
from ceres_registry import Registry
from ceres_registry.errors import RegistryError
from ceres_registry.timeutil import (
    _QUOTE_MAX_AGE_NS,
    server_now_ns,
    source_clock_status,
)
from ceres_replay.models import canonical_payload_bytes

from .governance import (
    SourceInput,
    authorization_expires_at_utc,
    require_display_inputs,
)
from .ladder import build_spxw_ladder
from .models import (
    HealthResponse,
    LadderRequest,
    SentinelName,
    SpxStateFrame,
    SpxwLadderResponse,
    SpxwPlanResponse,
)
from .plan_evidence import (
    _BAR_NS,
    _MAX_RATE_AGE_NS,
    PlanEvidence,
    PlanEvidenceRefusal,
    build_verified_plan_inputs,
    derive_spx_state_from_evidence,
    derive_spxw_ladder_from_evidence,
    desk_session_references,
    evidence_records_sha256,
    segment_desk_bars,
)
from .protocol_v2 import (
    AdvisoryPlanV2,
    EvidenceSummaryV2,
    HealthV2,
    OhlcvBarV2,
    SectionName,
    SpxBarsResponseV2,
    SpxStateSectionV2,
    SpxStateV2,
    SpxwLadderPayloadV2,
    SpxwLadderSectionV2,
    SpxwPlanSectionV2,
    ViewAuthState,
    ViewDeltaV2,
    ViewEnvelope,
    ViewProvenanceState,
    ViewSnapshotV2,
)
from .snapshot import compose_spx_state
from .spx_stream import (
    SpxStreamEvidence,
    bind_desk_volatility,
    desk_volatility_sources,
    require_current_desk_volatility,
)
from .verifier import (
    PlanStreamWindow,
    _check_time_sensitive_gates,
    _read_clock,
    _validate_as_of_utc,
    _verify_storage_freshness,
    verify_spxw_plan_evidence,
)

_HEX64_RE = re.compile(r"^[0-9a-f]{64}\Z")
_EMPTY_MANIFEST_SHA256 = hashlib.sha256(b"[]").hexdigest()
_REQUIRED_BUNDLE_STREAM_TYPES = frozenset(
    {"option-quote", "index-level", "rate", "bar"}
)
_DEFAULT_V2_MAX_QUEUE = 16
_DEFAULT_STORAGE_PROBE_INTERVAL_NS = 1_000_000_000
_DEFAULT_MAX_STORAGE_PROBE_AGE_NS = 5_000_000_000


@dataclass(frozen=True)
class Published[PayloadT]:
    payload: PayloadT
    sources: tuple[SourceInput, ...]
    reader: DuckDBHistoryReader | None = None
    evidence_cutoff_utc: int | None = None
    market_generation: int = 0
    allow_historical_sources: bool = False
    live_spx_evidence: object | None = None


@dataclass(frozen=True)
class _SuppressedPlan:
    reason: str
    as_of_utc: int | None = None
    manual: bool = False
    suppressed_after_refresh_id: int = 0


@dataclass(frozen=True)
class _PublishedBars:
    bars: tuple[Bar, ...]
    records: tuple[StorageRecord, ...]
    sources: tuple[SourceInput, ...]
    reader: DuckDBHistoryReader | None
    evidence_cutoff_utc: int | None
    records_sha256: str
    market_generation: int


def _published_bars_from_observations(
    observations: tuple[AdmittedObservation, ...],
    records: tuple[StorageRecord, ...],
    *,
    sources: tuple[SourceInput, ...] | None = None,
    reader: DuckDBHistoryReader | None = None,
    evidence_cutoff_utc: int | None = None,
    registry: Registry | None = None,
    market_generation: int,
) -> _PublishedBars:
    admitted = require_committed_provenance(observations)
    if not admitted or len(admitted) != len(records):
        raise ValueError("committed bars require matching non-empty records")
    if reader is None or evidence_cutoff_utc is None:
        raise ValueError("committed bars require a storage reader and evidence cutoff")
    if registry is None:
        raise FeatureIntegrityError("bar instrument registry is unavailable")
    instrument = registry.select_instrument("SPX", evidence_cutoff_utc).document
    # Existing normalized feeds use instrument:<canonical-symbol> aliases.
    # Resolve their symbol from the trusted registry, never the supplied bar.
    instrument_ids = {
        instrument.instrument_id,
        f"instrument:{instrument.canonical_symbol.lower()}",
    }
    bars: list[Bar] = []
    for obs, rec in zip(admitted, records, strict=True):
        if (
            not obs.analysis_permitted
            or obs.sentinel_status != "GREEN"
            or obs.ingest_gap
            or obs.certainty_multiplier <= 0
        ):
            raise FeatureIntegrityError("bar evidence is not admissible")
        if not isinstance(obs.body, Bar):
            raise ValueError("committed bar observation must carry Bar body")
        if obs.body.instrument_id not in instrument_ids:
            raise FeatureIntegrityError("bar instrument identity mismatch")
        if (
            obs.stream.record_type != rec.record_type
            or rec.record_type != "bar"
            or obs.revision != rec.revision
            or obs.sequence_number != rec.sequence_number
            or obs.event_time_utc != rec.event_time_utc
            or obs.available_time_utc != rec.available_time_utc
            or obs.correlation_id != rec.correlation_id
            or obs.body.source != rec.source
            or obs.body.sequence_number != rec.sequence_number
            or obs.body.event_time_utc != rec.event_time_utc
            or obs.body.available_time_utc != rec.available_time_utc
        ):
            raise FeatureIntegrityError("bar observation does not match record")
        if obs.body.bar_id != rec.record_id or obs.record_id != rec.record_id:
            raise ValueError("committed bar_id does not match record_id")
        resolved = resolve_committed_body(rec, obs.body)
        if resolved is None or resolved.provenance != "committed-storage":
            raise ValueError("bar body is not committed-storage")
        if (
            rec.canonical_symbol != "SPX"
            or obs.stream.canonical_symbol != "SPX"
            or obs.stream.source != rec.source
            or obs.entitlement_policy != rec.entitlement_policy
            or rec.available_time_utc > evidence_cutoff_utc
            or obs.body.end_time_utc > evidence_cutoff_utc
        ):
            raise ValueError("bar evidence does not match the SPX publication cutoff")
        bars.append(obs.body)
    issue = reader.verify_committed_records(
        records, as_of_utc=evidence_cutoff_utc, verify_record_payloads=True
    )
    if issue is not None:
        raise ValueError(issue)
    durations = {bar.end_time_utc - bar.start_time_utc for bar in bars}
    if len(durations) != 1 or min(durations) <= 0:
        raise ValueError("historical bars require one positive duration")
    bars.sort(key=lambda item: item.start_time_utc)
    if any(
        left.end_time_utc > right.start_time_utc
        for left, right in zip(bars, bars[1:], strict=False)
    ):
        raise ValueError("historical bars must not overlap or repeat")
    bar_sources = tuple(
        dict.fromkeys(
            (
                *(sources or ()),
                *(
                    SourceInput(
                        item.stream.source,
                        item.stream.canonical_symbol,
                        item.entitlement_policy,
                        "live",
                    )
                    for item in admitted
                ),
            )
        )
    )
    payload = [record.model_dump(mode="json") for record in records]
    digest = hashlib.sha256(canonical_payload_bytes(payload)).hexdigest()
    return _PublishedBars(
        bars=tuple(bars),
        records=tuple(records),
        sources=bar_sources,
        reader=reader,
        evidence_cutoff_utc=evidence_cutoff_utc,
        records_sha256=digest,
        market_generation=market_generation,
    )


@dataclass(frozen=True)
class _StoreSnapshot:
    revision: int = 0
    market_generation: int = 0
    sentinel: SentinelName = "UNKNOWN"
    watchdog_observation: WatchdogObservation | None = None
    watchdog_config: WatchdogConfig | None = None
    frame: Published[SpxStateFrame] | None = None
    ladder: Published[LadderRequest] | None = None
    plan: Published[SpxwIntradayInputs | PlanEvidence] | _SuppressedPlan | None = None
    bars: _PublishedBars | None = None
    registry: Registry | None = None


@dataclass(frozen=True)
class V2Notice:
    """Lightweight notification enqueued on a bounded v2 subscriber."""

    revision: int
    kind: str  # "snapshot", "invalidation", "overflow", "close"
    changed_sections: tuple[SectionName, ...] = ()
    reason: str | None = None
    health: HealthV2 | None = None


class V2Subscription:
    """Bounded per-client notification queue with overflow tracking."""

    def __init__(self, maxsize: int) -> None:
        self.queue: queue.Queue[V2Notice | None] = queue.Queue(maxsize=maxsize)
        self.overflow_rev: int | None = None
        self.invalidation_rev: int | None = None
        self.pending_snapshot_rev: int | None = None
        self.consecutive_overflows: int = 0
        self.closed: bool = False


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


def _validate_four_stream_windows(
    stream_windows: tuple[PlanStreamWindow, ...] | None,
    evidence: PlanEvidence,
    *,
    effective_as_of: int,
) -> None:
    """Require complete, well-formed 4-stream storage verification evidence."""
    if stream_windows is None or len(stream_windows) != 4:
        raise PlanEvidenceRefusal("provenance-unverified")
    expected_pairs: dict[str, set[str]] = {}
    min_avail_by_type: dict[str, int] = {}
    for obs in evidence.observations():
        rtype = obs.stream.record_type
        expected_pairs.setdefault(rtype, set()).add(obs.stream.source)
        prev = min_avail_by_type.get(rtype)
        if prev is None or obs.available_time_utc < prev:
            min_avail_by_type[rtype] = obs.available_time_utc
    for rec in evidence.records:
        rtype = rec.record_type
        prev = min_avail_by_type.get(rtype)
        if prev is None or rec.available_time_utc < prev:
            min_avail_by_type[rtype] = rec.available_time_utc
    if set(expected_pairs) != _REQUIRED_BUNDLE_STREAM_TYPES:
        raise PlanEvidenceRefusal("provenance-unverified")
    seen_types: set[str] = set()
    for window in stream_windows:
        if not isinstance(window, PlanStreamWindow):
            raise PlanEvidenceRefusal("provenance-unverified")
        if window.record_type in seen_types:
            raise PlanEvidenceRefusal("provenance-unverified")
        if window.record_type not in _REQUIRED_BUNDLE_STREAM_TYPES:
            raise PlanEvidenceRefusal("provenance-unverified")
        if expected_pairs.get(window.record_type) != {window.source}:
            raise PlanEvidenceRefusal("provenance-unverified")
        min_avail = min_avail_by_type.get(window.record_type)
        if (
            type(window.available_from_utc) is not int
            or type(window.available_to_utc) is not int
            or window.available_from_utc < 0
            or window.available_from_utc > window.available_to_utc
            or window.available_to_utc != effective_as_of
            or min_avail is None
            or window.available_from_utc > min_avail
            or not isinstance(window.manifest_sha256, str)
            or _HEX64_RE.fullmatch(window.manifest_sha256) is None
            or window.manifest_sha256 == _EMPTY_MANIFEST_SHA256
        ):
            raise PlanEvidenceRefusal("provenance-unverified")
        seen_types.add(window.record_type)
    if seen_types != _REQUIRED_BUNDLE_STREAM_TYPES:
        raise PlanEvidenceRefusal("provenance-unverified")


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


def _drain_queue(target: queue.Queue[V2Notice | None]) -> None:
    while True:
        try:
            target.get_nowait()
        except queue.Empty:
            return


def _health_from_snapshot(snap: _StoreSnapshot) -> HealthResponse:
    observation = snap.watchdog_observation
    config = snap.watchdog_config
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
        sentinel=snap.sentinel,
        watchdog=evaluate_watchdog(observation, config),
    )


def _optional_min(values: list[int]) -> int | None:
    return min(values) if values else None


def _clamp_ns(value: int) -> int:
    return MAX_INT64 if value > MAX_INT64 else value


@dataclass(frozen=True)
class _SectionDeadlines:
    overall: int | None
    auth: int | None = None
    session: int | None = None


def _frame_deadline_ns(
    published: Published[SpxStateFrame],
    registry: Registry | None,
    entitlements: EntitlementRegistry | None,
    policy: PurposePolicyExtension | None,
    now: int,
) -> _SectionDeadlines:
    deadlines = [_clamp_ns(published.payload.source_time_utc + _QUOTE_MAX_AGE_NS + 1)]
    if published.payload.market_state is not None:
        deadlines.append(_clamp_ns(published.payload.market_state.valid_until_utc + 1))
    session_dl: int | None = None
    if registry is not None:
        found = resolve_spxw_zero_dte(registry, now)
        if isinstance(found, tuple):
            day, _ = found
            try:
                bounds = registry.rth_bounds_utc("SPX", day, now)
            except RegistryError:
                bounds = None
            if bounds is not None:
                session_dl = bounds[1]
                deadlines.append(session_dl)
    auth_dl = authorization_expires_at_utc(
        published.sources, entitlements, policy, now, compute=False
    )
    if auth_dl is not None:
        deadlines.append(auth_dl)
    return _SectionDeadlines(_optional_min(deadlines), auth=auth_dl, session=session_dl)


def _ladder_deadline_ns(
    published: Published[LadderRequest],
    expiry_clock: int,
    entitlements: EntitlementRegistry | None,
    policy: PurposePolicyExtension | None,
    now: int,
) -> _SectionDeadlines:
    req = published.payload
    stamps = (req.source_time_utc, *(quote.source_time_utc for quote in req.quotes))
    deadlines = [_clamp_ns(stamp + _QUOTE_MAX_AGE_NS + 1) for stamp in stamps]
    deadlines.append(expiry_clock)
    auth_dl = authorization_expires_at_utc(
        published.sources, entitlements, policy, now, compute=True
    )
    if auth_dl is not None:
        deadlines.append(auth_dl)
    return _SectionDeadlines(
        _optional_min(deadlines), auth=auth_dl, session=expiry_clock
    )


def _plan_deadline_ns(
    published: Published[PlanEvidence],
    built: AdvisoryPlan,
    entitlements: EntitlementRegistry | None,
    policy: PurposePolicyExtension | None,
    now: int,
) -> _SectionDeadlines:
    ev = published.payload
    deadlines = [
        _clamp_ns(ev.call.event_time_utc + _QUOTE_MAX_AGE_NS + 1),
        _clamp_ns(ev.put.event_time_utc + _QUOTE_MAX_AGE_NS + 1),
        _clamp_ns(ev.spot.event_time_utc + _QUOTE_MAX_AGE_NS + 1),
        _clamp_ns(ev.rate.event_time_utc + _MAX_RATE_AGE_NS + 1),
        built.expires_at_utc,
    ]
    if ev.bars and isinstance(ev.bars[-1].body, Bar):
        deadlines.append(_clamp_ns(ev.bars[-1].body.end_time_utc + _BAR_NS))
    auth_dl = authorization_expires_at_utc(
        published.sources, entitlements, policy, now, compute=True
    )
    if auth_dl is not None:
        deadlines.append(auth_dl)
    return _SectionDeadlines(
        _optional_min(deadlines), auth=auth_dl, session=built.expires_at_utc
    )


class BridgeStore:
    """Process-local coherent snapshots. Publishing notifies subscribers."""

    def __init__(
        self,
        *,
        entitlements: EntitlementRegistry | None = None,
        purpose_policy: PurposePolicyExtension | None = None,
        storage_reader: DuckDBHistoryReader | None = None,
        clock: Callable[[], int] | None = None,
        epoch: str | None = None,
        v2_max_queue: int = _DEFAULT_V2_MAX_QUEUE,
        storage_probe_interval_ns: int = _DEFAULT_STORAGE_PROBE_INTERVAL_NS,
        max_storage_probe_age_ns: int = _DEFAULT_MAX_STORAGE_PROBE_AGE_NS,
    ) -> None:
        if type(v2_max_queue) is not int or v2_max_queue < 1:
            raise ValueError("v2_max_queue must be a positive integer")
        if type(storage_probe_interval_ns) is not int or storage_probe_interval_ns < 0:
            raise ValueError("storage_probe_interval_ns must be non-negative")
        if type(max_storage_probe_age_ns) is not int or max_storage_probe_age_ns < 1:
            raise ValueError("max_storage_probe_age_ns must be positive")
        self._entitlements = entitlements
        self._purpose_policy = purpose_policy
        self._storage_reader = storage_reader
        self._clock = clock
        self._epoch = epoch if epoch is not None else f"epoch:{uuid.uuid4().hex}"
        self._v2_max_queue = v2_max_queue
        self._storage_probe_interval_ns = storage_probe_interval_ns
        self._max_storage_probe_age_ns = max_storage_probe_age_ns
        self._lock = Lock()
        self._snapshot = _StoreSnapshot()
        self._spx_initial_admission_open = True
        self._sentinel_generation = 0
        self._live_spx_probe_lock = Lock()
        self._live_spx_probe_inflight = False
        self._live_spx_cached_proof = None
        self._live_spx_verified_at = None
        self._live_spx_cached_issue = None
        self._next_plan_refresh_id: int = 0
        self._latest_published_plan_refresh_id: int = 0
        self._latest_published_plan_as_of_utc: int | None = None
        self._plan_revision_session: dt.date | None = None
        self._plan_revisions: dict[tuple[str, str, str], int] = {}
        self._plan_stream_sequences: dict[tuple[str, ...], int] = {}
        self._subscribers: list[queue.Queue[Published[SpxStateFrame] | None]] = []
        self._v2_subscribers: list[V2Subscription] = []
        # Shared single-flight storage probe state (guarded by self._lock).
        self._storage_probe_in_flight: bool = False
        self._storage_probe_started_ns: int | None = None
        self._storage_probe_plan: Published[PlanEvidence] | None = None
        self._storage_probe_token: int = 0
        self._storage_probe_done: Event | None = None
        self._last_storage_probe_plan: Published[PlanEvidence] | None = None
        self._last_storage_probe_at_ns: int | None = None
        self._last_storage_probe_issue: str | None = None

    @property
    def _sentinel(self) -> SentinelName:
        return self._snapshot.sentinel

    @property
    def _plan(
        self,
    ) -> Published[SpxwIntradayInputs | PlanEvidence] | _SuppressedPlan | None:
        return self._snapshot.plan

    @property
    def _registry(self) -> Registry | None:
        return self._snapshot.registry

    @property
    def _frame(self) -> Published[SpxStateFrame] | None:
        return self._snapshot.frame

    @property
    def _ladder(self) -> Published[LadderRequest] | None:
        return self._snapshot.ladder

    @property
    def epoch(self) -> str:
        return self._epoch

    @property
    def revision(self) -> int:
        with self._lock:
            return self._snapshot.revision

    @property
    def market_generation(self) -> int:
        with self._lock:
            return self._snapshot.market_generation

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

    def _notify_v2_locked(
        self,
        notice: V2Notice,
        *,
        preempt: bool = False,
    ) -> None:
        """Notify all v2 subscribers while holding ``self._lock``."""
        for sub in self._v2_subscribers:
            if sub.closed:
                continue
            if preempt:
                _drain_queue(sub.queue)
                sub.overflow_rev = None
                sub.pending_snapshot_rev = None
                sub.invalidation_rev = (
                    notice.revision if notice.kind == "invalidation" else None
                )
                sub.queue.put_nowait(notice)
                continue
            if sub.overflow_rev is not None:
                _drain_queue(sub.queue)
                sub.overflow_rev = notice.revision
                sub.queue.put_nowait(
                    V2Notice(
                        revision=notice.revision,
                        kind="overflow",
                        reason="slow-subscriber-overflow",
                    )
                )
                continue
            try:
                sub.queue.put_nowait(notice)
            except queue.Full:
                if sub.invalidation_rev is not None:
                    # Keep unconsumed invalidation and deliver recovery snapshot after.
                    sub.pending_snapshot_rev = notice.revision
                    continue
                _drain_queue(sub.queue)
                sub.overflow_rev = notice.revision
                sub.queue.put_nowait(
                    V2Notice(
                        revision=notice.revision,
                        kind="overflow",
                        reason="slow-subscriber-overflow",
                    )
                )

    def _swap_snapshot_locked(
        self,
        new_snapshot: _StoreSnapshot,
        *,
        changed_sections: tuple[SectionName, ...],
        kind: str = "snapshot",
        reason: str | None = None,
        preempt: bool = False,
    ) -> None:
        self._snapshot = new_snapshot
        health_v2 = (
            HealthV2.from_v1(_health_from_snapshot(new_snapshot))
            if kind == "invalidation"
            else None
        )
        self._notify_v2_locked(
            V2Notice(
                revision=new_snapshot.revision,
                kind=kind,
                changed_sections=changed_sections,
                reason=reason,
                health=health_v2,
            ),
            preempt=preempt,
        )

    def begin_plan_refresh(self) -> int:
        """Allocate a monotonically increasing refresh ID for plan publication."""
        with self._lock:
            self._next_plan_refresh_id += 1
            return self._next_plan_refresh_id

    def begin_bundle_refresh(self) -> tuple[int, int]:
        """Atomically allocate a refresh ID and capture ``market_generation``."""
        with self._lock:
            self._next_plan_refresh_id += 1
            return self._next_plan_refresh_id, self._snapshot.market_generation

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

    def set_purpose_policy(self, policy: PurposePolicyExtension | None) -> None:
        """Atomically rotate purpose policy and invalidate connected v2 streams."""
        with self._lock:
            self._purpose_policy = policy
            next_rev = self._snapshot.revision + 1
            self._swap_snapshot_locked(
                replace(self._snapshot, revision=next_rev),
                changed_sections=("spx_state", "spxw_ladder", "spxw_plan"),
                kind="invalidation",
                reason="purpose-unauthorized",
                preempt=True,
            )

    def set_entitlements(self, entitlements: EntitlementRegistry | None) -> None:
        """Atomically rotate entitlements and invalidate connected v2 streams."""
        with self._lock:
            self._entitlements = entitlements
            next_rev = self._snapshot.revision + 1
            self._swap_snapshot_locked(
                replace(self._snapshot, revision=next_rev),
                changed_sections=("spx_state", "spxw_ladder", "spxw_plan"),
                kind="invalidation",
                reason="purpose-unauthorized",
                preempt=True,
            )

    def suppress_plan(
        self,
        reason: str,
        *,
        as_of_utc: int | None = None,
    ) -> bool:
        """Manually suppress the current plan without advancing publish validity."""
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
            suppressed = _SuppressedPlan(
                reason=reason,
                as_of_utc=validated_as_of,
                manual=True,
                suppressed_after_refresh_id=self._next_plan_refresh_id,
            )
            self._swap_snapshot_locked(
                replace(
                    self._snapshot,
                    revision=self._snapshot.revision + 1,
                    plan=suppressed,
                ),
                changed_sections=("spxw_plan",),
                kind="invalidation",
                reason=reason,
                preempt=True,
            )
            return True

    def invalidate_plan_on_failure(
        self,
        reason: str,
        *,
        refresh_id: int,
        as_of_utc: int,
    ) -> bool:
        """Suppress the served plan only if this failure invalidates it."""
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError("suppression reason must be a non-empty string")
        try:
            now = _read_clock(self.now_ns)
        except ValueError:
            return False
        validated_as_of = _validate_effective_cutoff(as_of_utc, now=now)
        with self._lock:
            self._validate_refresh_id(refresh_id)
            current = self._snapshot.plan
            pub_as_of = self._latest_published_plan_as_of_utc
            pub_rid = self._latest_published_plan_refresh_id
            if current is None:
                self._swap_snapshot_locked(
                    replace(
                        self._snapshot,
                        revision=self._snapshot.revision + 1,
                        plan=_SuppressedPlan(
                            reason=reason,
                            as_of_utc=validated_as_of,
                            manual=False,
                        ),
                    ),
                    changed_sections=("spxw_plan",),
                    kind="invalidation",
                    reason=reason,
                    preempt=True,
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

        check_now = self.now_ns()
        storage_issue: str | None = None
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
            if self._snapshot.plan is not current:
                return False
            should_bump_gen = (
                storage_issue in {"provenance-unverified", "evidence-superseded"}
                and current.market_generation == self._snapshot.market_generation
                and (
                    (
                        self._snapshot.frame is not None
                        and self._snapshot.frame.market_generation
                        == current.market_generation
                    )
                    or (
                        self._snapshot.ladder is not None
                        and self._snapshot.ladder.market_generation
                        == current.market_generation
                    )
                )
            )
            next_gen = (
                self._snapshot.market_generation + 1
                if should_bump_gen
                else self._snapshot.market_generation
            )
            changed: tuple[SectionName, ...] = (
                ("spx_state", "spxw_ladder", "spxw_plan")
                if should_bump_gen
                else ("spxw_plan",)
            )
            self._swap_snapshot_locked(
                replace(
                    self._snapshot,
                    revision=self._snapshot.revision + 1,
                    market_generation=next_gen,
                    plan=_SuppressedPlan(
                        reason=confirmed_reason,
                        as_of_utc=validated_as_of,
                        manual=False,
                    ),
                ),
                changed_sections=changed,
                kind="invalidation",
                reason=confirmed_reason,
                preempt=True,
            )
            return True

    @property
    def sentinel_generation(self) -> int:
        with self._lock:
            return self._sentinel_generation

    def set_sentinel(self, status: SentinelName) -> None:
        with self._lock:
            self._sentinel_generation += 1
            self._spx_initial_admission_open = False
            is_non_green = status != "GREEN"
            self._swap_snapshot_locked(
                replace(
                    self._snapshot,
                    revision=self._snapshot.revision + 1,
                    sentinel=status,
                ),
                changed_sections=("health",),
                kind="invalidation" if is_non_green else "snapshot",
                reason="sentinel-not-green" if is_non_green else None,
                preempt=is_non_green,
            )

    def set_watchdog(
        self, observation: WatchdogObservation, config: WatchdogConfig
    ) -> None:
        with self._lock:
            self._swap_snapshot_locked(
                replace(
                    self._snapshot,
                    revision=self._snapshot.revision + 1,
                    watchdog_observation=observation,
                    watchdog_config=config,
                ),
                changed_sections=("health",),
            )

    def set_registry(self, registry: Registry) -> None:
        if not isinstance(registry, Registry):
            raise TypeError("registry must be a loaded Registry")
        with self._lock:
            self._swap_snapshot_locked(
                replace(
                    self._snapshot,
                    revision=self._snapshot.revision + 1,
                    registry=registry,
                ),
                changed_sections=("spx_state", "spxw_ladder", "spxw_plan"),
            )

    def set_ladder(
        self, request: LadderRequest, *, sources: tuple[SourceInput, ...] = ()
    ) -> None:
        """Store a ladder. A non-GREEN sentinel is not replaced by the payload."""
        with self._lock:
            next_gen = self._snapshot.market_generation + 1
            published = Published(request, tuple(sources), market_generation=next_gen)
            self._swap_snapshot_locked(
                replace(
                    self._snapshot,
                    revision=self._snapshot.revision + 1,
                    market_generation=next_gen,
                    ladder=published,
                ),
                changed_sections=("spxw_ladder",),
            )

    def set_plan(
        self, inputs: SpxwIntradayInputs, *, sources: tuple[SourceInput, ...] = ()
    ) -> None:
        """Accept legacy scalar submissions on unverified stores so reads refuse."""
        with self._lock:
            current = self._snapshot.plan
            if (
                isinstance(current, Published)
                and isinstance(current.payload, PlanEvidence)
                and current.reader is not None
            ):
                raise PlanEvidenceRefusal("provenance-unverified")
            next_gen = self._snapshot.market_generation + 1
            self._swap_snapshot_locked(
                replace(
                    self._snapshot,
                    revision=self._snapshot.revision + 1,
                    market_generation=next_gen,
                    plan=Published(inputs, tuple(sources), market_generation=next_gen),
                ),
                changed_sections=("spxw_plan",),
            )

    def _record_plan_progress_locked(
        self,
        evidence: PlanEvidence,
        validated_session: dt.date,
        effective_as_of: int,
        refresh_id: int | None,
    ) -> None:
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

    def set_plan_evidence(
        self,
        evidence: PlanEvidence,
        *,
        refresh_id: int | None = None,
        as_of_utc: int | None = None,
        reader: DuckDBHistoryReader | None = None,
        stream_windows: tuple[PlanStreamWindow, ...] | None = None,
    ) -> None:
        """Verify and store an observation snapshot bound to committed storage."""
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
            if (
                isinstance(self._snapshot.plan, _SuppressedPlan)
                and refresh_id is not None
                and refresh_id <= self._snapshot.plan.suppressed_after_refresh_id
            ):
                raise PlanEvidenceRefusal("evidence-superseded")
            registry = self._snapshot.registry
            expected_plan = self._snapshot.plan

        sources = evidence.sources()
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
            if self._snapshot.registry is not registry:
                raise PlanEvidenceRefusal("evidence-superseded")
            if (
                self._snapshot.plan is not expected_plan
                and isinstance(self._snapshot.plan, _SuppressedPlan)
            ) or (
                isinstance(self._snapshot.plan, _SuppressedPlan)
                and (
                    (
                        self._snapshot.plan.as_of_utc is not None
                        and effective_as_of < self._snapshot.plan.as_of_utc
                    )
                    or (
                        refresh_id is not None
                        and refresh_id
                        <= self._snapshot.plan.suppressed_after_refresh_id
                    )
                )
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
                self._record_plan_progress_locked(
                    evidence, validated_session, effective_as_of, refresh_id
                )
                next_gen = self._snapshot.market_generation + 1
                published = Published(
                    evidence,
                    sources,
                    reader=effective_reader,
                    evidence_cutoff_utc=effective_as_of,
                    market_generation=next_gen,
                )
                self._swap_snapshot_locked(
                    replace(
                        self._snapshot,
                        revision=self._snapshot.revision + 1,
                        market_generation=next_gen,
                        plan=published,
                    ),
                    changed_sections=("spxw_plan",),
                )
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

    def publish_view_bundle(
        self,
        evidence: PlanEvidence,
        *,
        reader: DuckDBHistoryReader | None = None,
        as_of_utc: int,
        refresh_id: int | None = None,
        expected_market_generation: int | None = None,
        stream_windows: tuple[PlanStreamWindow, ...] | None = None,
        frame: SpxStateFrame | None = None,
        frame_sources: tuple[SourceInput, ...] | None = None,
        ladder: LadderRequest | None = None,
        ladder_sources: tuple[SourceInput, ...] | None = None,
    ) -> int:
        """Atomically validate and publish SPX frame, call/put ladder, and plan.

        Requires a trusted storage reader and complete 4-stream
        ``stream_windows`` verification evidence. Re-derives frame and ladder
        from the verified ``PlanEvidence`` and refuses swapped bars, swapped
        quotes, or unbound extra strikes. Rechecks ``market_generation``,
        refresh progress, policy/registry identity, 4-stream storage snapshot,
        and time-sensitive gates under ``self._lock`` before committing.
        """
        observations = evidence.observations()
        if not observations:
            raise PlanEvidenceRefusal("provenance-unverified")
        max_available_time_utc = _validate_as_of_utc(
            max(
                max(obs.available_time_utc for obs in observations),
                max((rec.available_time_utc for rec in evidence.records), default=0),
            )
        )
        now = self.now_ns()
        effective_as_of = _validate_effective_cutoff(as_of_utc, now=now)
        if max_available_time_utc > effective_as_of:
            raise PlanEvidenceRefusal("evidence-not-yet-available")

        effective_reader = reader if reader is not None else self._storage_reader
        if effective_reader is None:
            raise PlanEvidenceRefusal("provenance-unverified")
        _validate_four_stream_windows(
            stream_windows, evidence, effective_as_of=effective_as_of
        )
        assert stream_windows is not None

        def _fail(
            reason: str,
            *,
            permission: bool = False,
            invalidate: bool = True,
        ) -> None:
            if invalidate and refresh_id is not None:
                self.invalidate_plan_on_failure(
                    reason,
                    refresh_id=refresh_id,
                    as_of_utc=effective_as_of,
                )
            if permission:
                raise PermissionError(f"use refused: {reason}")
            raise PlanEvidenceRefusal(reason)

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
            if (
                expected_market_generation is not None
                and self._snapshot.market_generation != expected_market_generation
            ):
                raise PlanEvidenceRefusal("evidence-superseded")
            if isinstance(self._snapshot.plan, _SuppressedPlan) and (
                (
                    self._snapshot.plan.as_of_utc is not None
                    and effective_as_of < self._snapshot.plan.as_of_utc
                )
                or (
                    refresh_id is not None
                    and refresh_id <= self._snapshot.plan.suppressed_after_refresh_id
                )
            ):
                raise PlanEvidenceRefusal("evidence-superseded")
            expected_market_gen = self._snapshot.market_generation
            expected_plan = self._snapshot.plan
            expected_registry = self._snapshot.registry
            expected_entitlements = self._entitlements
            expected_policy = self._purpose_policy

        if expected_registry is None:
            _fail("feed-unavailable")

        check_now = self.now_ns()
        plan_sources = evidence.sources()
        try:
            require_display_inputs(
                plan_sources,
                expected_entitlements,
                expected_policy,
                check_now,
                compute=True,
            )
        except PermissionError as error:
            if refresh_id is not None:
                self.invalidate_plan_on_failure(
                    "purpose-unauthorized",
                    refresh_id=refresh_id,
                    as_of_utc=effective_as_of,
                )
            raise PermissionError("use refused: purpose-unauthorized") from error

        try:
            verified_at_cutoff = build_verified_plan_inputs(
                evidence,
                expected_registry,
                effective_as_of,
                clock=lambda: check_now,
            )
            verified_now = build_verified_plan_inputs(
                evidence,
                expected_registry,
                check_now,
                clock=lambda: check_now,
            )
        except PlanEvidenceRefusal as error:
            _fail(str(error))

        expected_frame, expected_frame_sources = derive_spx_state_from_evidence(
            evidence,
            verified_at_cutoff,
            registry=expected_registry,
            as_of_utc=effective_as_of,
            sentinel="GREEN",
        )
        expected_ladder, expected_ladder_sources = derive_spxw_ladder_from_evidence(
            evidence,
            verified_at_cutoff,
            as_of_utc=effective_as_of,
            sentinel="GREEN",
        )
        if frame is not None and frame != expected_frame:
            _fail("provenance-unverified")
        if frame_sources is not None and tuple(frame_sources) != expected_frame_sources:
            _fail("provenance-unverified")
        if ladder is not None and ladder != expected_ladder:
            _fail("provenance-unverified")
        if (
            ladder_sources is not None
            and tuple(ladder_sources) != expected_ladder_sources
        ):
            _fail("provenance-unverified")

        try:
            require_display_inputs(
                expected_frame_sources,
                expected_entitlements,
                expected_policy,
                check_now,
                compute=False,
            )
            require_display_inputs(
                expected_ladder_sources,
                expected_entitlements,
                expected_policy,
                check_now,
                compute=True,
            )
        except PermissionError as error:
            if refresh_id is not None:
                self.invalidate_plan_on_failure(
                    "purpose-unauthorized",
                    refresh_id=refresh_id,
                    as_of_utc=effective_as_of,
                )
            raise PermissionError("use refused: purpose-unauthorized") from error

        pre_storage = _verify_storage_freshness(
            effective_reader,
            evidence,
            as_of_utc=check_now,
            verify_record_payloads=True,
            stream_windows=stream_windows,
        )
        if pre_storage is not None:
            _fail(pre_storage)

        built_plan = build_spxw_intraday_plan(
            verified_now,
            registry=expected_registry,
            clock=lambda: check_now,
        )
        if not isinstance(built_plan, AdvisoryPlan):
            _fail(built_plan.reason)
        built_ladder = build_spxw_ladder(
            expected_ladder,
            registry=expected_registry,
            clock=lambda: check_now,
        )
        if built_ladder.status != "ok":
            _fail(built_ladder.reason or "quant-rejected")
        if obs_session is None:
            _fail("evidence-contract-mismatch")

        bar_count = len(evidence.bars)
        pub_bars = (
            _published_bars_from_observations(
                evidence.bars,
                evidence.records[-bar_count:],
                reader=effective_reader,
                evidence_cutoff_utc=effective_as_of,
                registry=expected_registry,
                market_generation=expected_market_gen + 1,
            )
            if bar_count > 0 and len(evidence.records) == 4 + bar_count
            else None
        )
        # Preserve concurrent sentinel and watchdog state verbatim.

        commit_failure: str | None = None
        commit_permission = False
        with self._lock:
            if self._snapshot.market_generation != expected_market_gen:
                raise PlanEvidenceRefusal("evidence-superseded")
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
            if (
                self._snapshot.plan is not expected_plan
                and isinstance(self._snapshot.plan, _SuppressedPlan)
            ) or (
                isinstance(self._snapshot.plan, _SuppressedPlan)
                and (
                    (
                        self._snapshot.plan.as_of_utc is not None
                        and effective_as_of < self._snapshot.plan.as_of_utc
                    )
                    or (
                        refresh_id is not None
                        and refresh_id
                        <= self._snapshot.plan.suppressed_after_refresh_id
                    )
                )
            ):
                raise PlanEvidenceRefusal("evidence-superseded")
            if self._snapshot.registry is not expected_registry:
                raise PlanEvidenceRefusal("evidence-superseded")
            if (
                self._entitlements is not expected_entitlements
                or self._purpose_policy is not expected_policy
            ):
                commit_failure = "purpose-unauthorized"
                commit_permission = True
            else:
                commit_now = self.now_ns()
                final_issue = _verify_storage_freshness(
                    effective_reader,
                    evidence,
                    as_of_utc=commit_now,
                    verify_record_payloads=True,
                    stream_windows=stream_windows,
                )
                if final_issue is not None:
                    commit_failure = final_issue
                else:
                    try:
                        post_commit_now = _read_clock(self.now_ns)
                    except ValueError:
                        commit_failure = "clock-skew"
                    else:
                        time_issue = _check_time_sensitive_gates(
                            evidence,
                            built=built_plan,
                            sources=plan_sources,
                            entitlements=self._entitlements,
                            purpose_policy=self._purpose_policy,
                            evidence_cutoff_utc=effective_as_of,
                            effective_cutoff=effective_as_of,
                            now=post_commit_now,
                        )
                        if time_issue == "purpose-unauthorized":
                            commit_failure = "purpose-unauthorized"
                            commit_permission = True
                        elif time_issue is not None:
                            commit_failure = time_issue

            if commit_failure is None:
                self._record_plan_progress_locked(
                    evidence, obs_session, effective_as_of, refresh_id
                )
                next_gen = self._snapshot.market_generation + 1
                pub_frame = Published(
                    expected_frame,
                    expected_frame_sources,
                    market_generation=next_gen,
                )
                pub_ladder = Published(
                    expected_ladder,
                    expected_ladder_sources,
                    market_generation=next_gen,
                    allow_historical_sources=True,
                )
                pub_plan = Published(
                    evidence,
                    plan_sources,
                    reader=effective_reader,
                    evidence_cutoff_utc=effective_as_of,
                    market_generation=next_gen,
                )

                self._swap_snapshot_locked(
                    replace(
                        self._snapshot,
                        revision=self._snapshot.revision + 1,
                        market_generation=next_gen,
                        frame=pub_frame,
                        ladder=pub_ladder,
                        plan=pub_plan,
                        bars=pub_bars,
                    ),
                    changed_sections=("spx_state", "spxw_ladder", "spxw_plan"),
                )
                targets = list(self._subscribers)
        if commit_failure is not None:
            _fail(commit_failure, permission=commit_permission)
        for subscriber in targets:
            _enqueue(subscriber, pub_frame)
        return next_gen

    def publish_frame(
        self,
        frame: SpxStateFrame,
        *,
        sources: tuple[SourceInput, ...] = (),
        committed_bars: tuple[AdmittedObservation, ...] = (),
        bar_records: tuple[StorageRecord, ...] = (),
        reader: DuckDBHistoryReader | None = None,
        evidence_cutoff_utc: int | None = None,
    ) -> None:
        if committed_bars:
            if not bar_records:
                raise ValueError("committed_bars require matching bar_records")
            require_committed_provenance(committed_bars)
            if evidence_cutoff_utc is None or evidence_cutoff_utc > _read_clock(
                self.now_ns
            ):
                raise ValueError("bar evidence cutoff must not exceed publication time")
        with self._lock:
            expected_snapshot = self._snapshot
            expected_entitlements = self._entitlements
            expected_policy = self._purpose_policy
        next_gen = expected_snapshot.market_generation + 1
        published = Published(frame, tuple(sources), market_generation=next_gen)
        # Storage I/O must not hold the lock needed by Sentinel invalidation.
        pub_bars = (
            _published_bars_from_observations(
                committed_bars,
                bar_records,
                sources=sources if sources else None,
                reader=reader,
                evidence_cutoff_utc=evidence_cutoff_utc,
                registry=expected_snapshot.registry,
                market_generation=next_gen,
            )
            if committed_bars
            else None
        )
        with self._lock:
            if committed_bars and (
                self._snapshot is not expected_snapshot
                or self._entitlements is not expected_entitlements
                or self._purpose_policy is not expected_policy
            ):
                raise FeatureIntegrityError("bar publication superseded")
            # Pure frame updates have no storage wait and retain current ordering.
            next_gen = self._snapshot.market_generation + 1
            published = replace(published, market_generation=next_gen)
            self._swap_snapshot_locked(
                replace(
                    self._snapshot,
                    revision=self._snapshot.revision + 1,
                    market_generation=next_gen,
                    frame=published,
                    bars=pub_bars,
                ),
                changed_sections=("spx_state",),
            )
            targets = list(self._subscribers)
        for subscriber in targets:
            _enqueue(subscriber, published)

    def publish_completed_update(
        self,
        *,
        sources: tuple[SourceInput, ...] = (),
        committed_bars: tuple[AdmittedObservation, ...] = (),
        bar_records: tuple[StorageRecord, ...] = (),
        reader: DuckDBHistoryReader | None = None,
        evidence_cutoff_utc: int | None = None,
        **kwargs: object,
    ) -> SpxStateFrame:
        self._require_display(sources, compute=True)
        frame = compose_spx_state(**kwargs)
        self.publish_frame(
            frame,
            sources=sources,
            committed_bars=committed_bars,
            bar_records=bar_records,
            reader=reader,
            evidence_cutoff_utc=evidence_cutoff_utc,
        )
        return frame

    def publish_verified_spx_stream(
        self,
        *,
        spot: AdmittedObservation,
        spot_record: StorageRecord,
        committed_bars: tuple[AdmittedObservation, ...],
        bar_records: tuple[StorageRecord, ...],
        reader: DuckDBHistoryReader,
        evidence_cutoff_utc: int,
        expected_sentinel_generation: int | None = None,
        volatility_inputs: CrossInputs | None = None,
        volatility_records: tuple[StorageRecord, ...] = (),
    ) -> SpxStateFrame:
        """Atomically bind current spot and completed bars to committed evidence.

        No caller-supplied price, source clock or GREEN override is accepted.
        Storage work precedes the snapshot fence; invalidation preempts it.
        """
        from ceres_features.models import IndexLevelObservation

        from .spx_stream import committed_spot_evidence

        with self._lock:
            if (
                expected_sentinel_generation is not None
                and expected_sentinel_generation != self._sentinel_generation
            ):
                raise FeatureIntegrityError("sentinel generation changed")
            before = self._snapshot
            entitlements, policy = self._entitlements, self._purpose_policy
        now = _read_clock(self.now_ns)
        bootstrap = (
            self._spx_initial_admission_open
            and before.sentinel == "UNKNOWN"
            and before.frame is None
        )
        if before.sentinel != "GREEN" and not bootstrap:
            raise FeatureIntegrityError("sentinel-not-green")
        sources = (
            SourceInput(spot.stream.source, "SPX", spot.entitlement_policy, "live"),
        )
        require_display_inputs(sources, entitlements, policy, now, compute=True)
        proof = committed_spot_evidence(
            spot, spot_record, bar_records, reader, evidence_cutoff_utc, now
        )
        if not _source_is_live(spot.event_time_utc, clock=self.now_ns):
            raise FeatureIntegrityError("stale-feed")
        bars = _published_bars_from_observations(
            committed_bars,
            bar_records,
            sources=sources,
            reader=reader,
            evidence_cutoff_utc=evidence_cutoff_utc,
            registry=before.registry,
            market_generation=before.market_generation + 1,
        )
        if any(obs.stream.source != spot.stream.source for obs in committed_bars):
            raise FeatureIntegrityError("spot/bar source mismatch")
        if not isinstance(spot.body, IndexLevelObservation):
            raise FeatureIntegrityError("spot body mismatch")
        # Structure uses the bar inputs as well as spot. Bind their own grants to
        # the published frame so a later revocation also clears the projection.
        sources = bars.sources
        require_display_inputs(sources, entitlements, policy, now, compute=True)
        try:
            segmented = desk_session_references(
                segment_desk_bars(committed_bars, before.registry, evidence_cutoff_utc)
            )
        except PlanEvidenceRefusal:
            segmented = None
        if (
            segmented is not None
            and before.registry is not None
            and entitlements is not None
            and volatility_inputs is not None
            and 2 <= len(volatility_inputs.observations) <= 3
        ):
            try:
                contributors = tuple(
                    dict.fromkeys(
                        (*sources, *desk_volatility_sources(volatility_inputs))
                    )
                )
                require_display_inputs(
                    contributors, entitlements, policy, now, compute=True
                )
                expanded = bind_desk_volatility(
                    proof,
                    volatility_inputs,
                    volatility_records,
                    FeatureBindings(before.registry),
                    entitlements,
                    now,
                )
            except (
                PermissionError,
                FeatureIntegrityError,
                OSError,
                SqliteError,
                StorageEntitlementError,
                StorageReadError,
                ValueError,
            ):
                # Keep valid SPX structure when optional volatility is refused.
                expanded = proof
            proof = expanded
        frame = compose_spx_state(
            bars=bars.bars,
            as_of_utc=evidence_cutoff_utc,
            source_time_utc=spot.event_time_utc,
            correlation_id=spot.correlation_id,
            sentinel="GREEN",
            spx_price=spot.body.level,
            price_origin="live-alerting-only",
            segmented=segmented,
        )
        if proof.issue(_read_clock(self.now_ns)) is not None:
            raise FeatureIntegrityError("provenance-unverified")
        with self._lock:
            if (
                self._snapshot is not before
                or self._entitlements is not entitlements
                or self._purpose_policy is not policy
            ):
                raise FeatureIntegrityError("live publication superseded")
            require_display_inputs(
                sources, entitlements, policy, _read_clock(self.now_ns), compute=True
            )
            if not _source_is_live(spot.event_time_utc, clock=self.now_ns):
                raise FeatureIntegrityError("stale-feed")
            published = Published(
                frame,
                sources,
                reader,
                evidence_cutoff_utc,
                before.market_generation + 1,
                False,
                proof,
            )
            with self._live_spx_probe_lock:
                self._live_spx_cached_proof = proof
                self._live_spx_verified_at = _read_clock(self.now_ns)
                self._live_spx_cached_issue = None
            self._spx_initial_admission_open = False
            self._swap_snapshot_locked(
                replace(
                    before,
                    sentinel="GREEN",
                    revision=before.revision + 1,
                    market_generation=before.market_generation + 1,
                    frame=published,
                    bars=bars,
                ),
                changed_sections=("spx_state",),
            )
            targets = list(self._subscribers)
        for subscriber in targets:
            _enqueue(subscriber, published)
        return frame

    def _live_spx_issue(
        self, published: Published[SpxStateFrame], now: int
    ) -> str | None:
        """Bounded single-flight proof refresh; never block the socket event loop."""
        if published.live_spx_evidence is None:
            return None
        proof = published.live_spx_evidence
        if not isinstance(proof, SpxStreamEvidence):
            return "provenance-unverified"
        with self._live_spx_probe_lock:
            if (
                self._live_spx_cached_proof is not proof
                or self._live_spx_verified_at is None
            ):
                return "provenance-unverified"
            age = now - self._live_spx_verified_at
            if age < 0:
                return "clock-skew"
            if (
                age >= self._storage_probe_interval_ns
                and not self._live_spx_probe_inflight
            ):
                self._live_spx_probe_inflight = True

                def probe():
                    issue = proof.issue(now)
                    with self._live_spx_probe_lock:
                        self._live_spx_probe_inflight = False
                        if self._live_spx_cached_proof is proof:
                            self._live_spx_cached_issue = issue
                            self._live_spx_verified_at = now
                    if issue is not None:
                        # Notify existing views as well as refusing later reads.
                        # Do not hold the probe lock while acquiring the store lock.
                        with self._lock:
                            current = self._snapshot
                            if (
                                current.frame is not None
                                and current.frame.live_spx_evidence is proof
                            ):
                                reason = (
                                    "evidence-superseded"
                                    if issue == "evidence-superseded"
                                    else "provenance-unverified"
                                )
                                self._swap_snapshot_locked(
                                    replace(current, revision=current.revision + 1),
                                    changed_sections=("spx_state",),
                                    kind="invalidation",
                                    reason=reason,
                                    preempt=True,
                                )

                Thread(target=probe, daemon=True).start()
            if age > self._max_storage_probe_age_ns:
                return "storage-probe-delayed"
            return self._live_spx_cached_issue

    def frame(self) -> SpxStateFrame | None:
        """Return the snapshot only while Sentinel is GREEN and the source is live."""
        with self._lock:
            snap = self._snapshot
        if snap.sentinel != "GREEN" or snap.frame is None:
            return None
        if not self._can_display(snap.frame.sources) or not _source_is_live(
            snap.frame.payload.source_time_utc, clock=self.now_ns
        ):
            return None
        if self._live_spx_issue(snap.frame, _read_clock(self.now_ns)) is not None:
            return None
        with self._lock:
            if self._snapshot is not snap:
                return None
        if not self._can_display(snap.frame.sources) or not _source_is_live(
            snap.frame.payload.source_time_utc, clock=self.now_ns
        ):
            return None
        return snap.frame.payload

    def admit_stream_frame(self, frame: Published[SpxStateFrame]) -> bool:
        """True when this frame may be pushed on the read socket."""
        with self._lock:
            sentinel = self._snapshot.sentinel
        if sentinel != "GREEN":
            return False
        if self._live_spx_issue(frame, _read_clock(self.now_ns)) is not None:
            return False
        with self._lock:
            if frame.live_spx_evidence is not None and (
                self._snapshot.sentinel != "GREEN" or self._snapshot.frame is not frame
            ):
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
        allowed = {"live", "historical"} if historical else {"live"}
        if any(source.freshness not in allowed for source in sources):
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
            if self._snapshot.frame is not None:
                _enqueue(updates, self._snapshot.frame)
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

    def subscribe_v2(self) -> V2Subscription:
        sub = V2Subscription(maxsize=self._v2_max_queue)
        with self._lock:
            self._v2_subscribers.append(sub)
        return sub

    def close_v2_subscription(self, sub: V2Subscription) -> None:
        with self._lock:
            self._close_v2_subscription_locked(sub)

    def _close_v2_subscription_locked(self, sub: V2Subscription) -> None:
        if sub.closed:
            return
        sub.closed = True
        _drain_queue(sub.queue)
        sub.queue.put_nowait(None)

    def wait_v2_notice(
        self, sub: V2Subscription, timeout: float = 0.25
    ) -> V2Notice | None:
        try:
            notice = sub.queue.get(True, timeout)
        except queue.Empty:
            return None
        if notice is not None:
            with self._lock:
                if notice.kind == "overflow" and sub.overflow_rev == notice.revision:
                    sub.overflow_rev = None
                elif (
                    notice.kind == "invalidation"
                    and sub.invalidation_rev == notice.revision
                ):
                    sub.invalidation_rev = None
                    if not sub.closed and sub.pending_snapshot_rev is not None:
                        pending_rev = sub.pending_snapshot_rev
                        sub.pending_snapshot_rev = None
                        try:
                            sub.queue.put_nowait(
                                V2Notice(revision=pending_rev, kind="snapshot")
                            )
                        except queue.Full:
                            pass
        return notice

    def unsubscribe_v2(self, sub: V2Subscription) -> None:
        with self._lock:
            if sub in self._v2_subscribers:
                self._v2_subscribers.remove(sub)
            self._close_v2_subscription_locked(sub)

    def has_pending_v2_invalidation(self, sub: V2Subscription) -> bool:
        """Return True if an unconsumed invalidation notice is queued on ``sub``."""
        with self._lock:
            return sub.invalidation_rev is not None

    def check_v2_envelope(
        self,
        envelope: ViewEnvelope,
        *,
        last_sent_revision: int,
        expected_entitlements: EntitlementRegistry | None,
        expected_policy: PurposePolicyExtension | None,
        subscription: V2Subscription | None = None,
    ) -> str:
        """Classify a pre-built v2 envelope under one lock.

        Returns one of ``"admit"``, ``"skip"``, ``"retry"``,
        ``"invalidation-pending"``, ``"sentinel-not-green"``,
        ``"purpose-unauthorized"``, or ``"view-expired"``.
        """
        rev = int(envelope.revision)
        if rev <= last_sent_revision:
            return "skip"
        if subscription is not None:
            with self._lock:
                if subscription.invalidation_rev is not None:
                    return "invalidation-pending"
        if envelope.kind == "snapshot" and envelope.snapshot is not None:
            snap_v2 = envelope.snapshot
            has_ok_market = any(
                sec.status == "ok"
                for sec in (snap_v2.spx_state, snap_v2.spxw_ladder, snap_v2.spxw_plan)
            )
            if has_ok_market:
                with self._lock:
                    if (
                        subscription is not None
                        and subscription.invalidation_rev is not None
                    ):
                        return "invalidation-pending"
                    if self._snapshot.sentinel != "GREEN":
                        return "sentinel-not-green"
                    if (
                        self._entitlements is not expected_entitlements
                        or self._purpose_policy is not expected_policy
                    ):
                        return "purpose-unauthorized"
                    if self._snapshot.revision != rev:
                        return "retry"
                    try:
                        now = _read_clock(self.now_ns)
                    except ValueError:
                        return "retry"
                    if snap_v2.expires_at_utc is not None and now >= int(
                        snap_v2.expires_at_utc
                    ):
                        return "view-expired"
                    payload = snap_v2.spx_state.payload
                    if payload is not None and (
                        payload.desk_volatility is not None
                        and payload.desk_volatility
                        != payload.desk_volatility.visible(now)
                    ):
                        return "retry"
        return "admit"

    def admit_v2_envelope(
        self,
        envelope: ViewEnvelope,
        *,
        last_sent_revision: int,
        expected_entitlements: EntitlementRegistry | None,
        expected_policy: PurposePolicyExtension | None,
        subscription: V2Subscription | None = None,
    ) -> bool:
        """Monotonic pre-send fence preventing stale restoration after RED/revoke."""
        return (
            self.check_v2_envelope(
                envelope,
                last_sent_revision=last_sent_revision,
                expected_entitlements=expected_entitlements,
                expected_policy=expected_policy,
                subscription=subscription,
            )
            == "admit"
        )

    def current_policy_identity(
        self,
    ) -> tuple[EntitlementRegistry | None, PurposePolicyExtension | None]:
        with self._lock:
            return self._entitlements, self._purpose_policy

    def v2_invalidation_for_notice(
        self,
        notice: V2Notice,
        *,
        base_revision: int,
    ) -> ViewEnvelope:
        """Build an invalidation stamped at the notice's original revision/health."""
        with self._lock:
            now = _read_clock(self.now_ns)
            health_v2 = (
                notice.health
                if notice.health is not None
                else HealthV2.from_v1(_health_from_snapshot(self._snapshot))
            )
        reason = notice.reason or "sentinel-not-green"
        changed: tuple[SectionName, ...] = (
            notice.changed_sections
            if notice.changed_sections
            else (
                ("health",)
                if reason == "sentinel-not-green"
                else ("spx_state", "spxw_ladder", "spxw_plan")
            )
        )
        delta = ViewDeltaV2(
            epoch=self._epoch,
            base_revision=base_revision,
            revision=notice.revision,
            as_of_utc=now,
            changed_sections=changed,
            health=health_v2,
            invalidate_all=True,
            reason=reason,
        )
        return ViewEnvelope(
            kind="invalidation",
            epoch=self._epoch,
            revision=notice.revision,
            base_revision=base_revision,
            as_of_utc=now,
            reason=reason,
            delta=delta,
        )

    def current_v2_health_invalidation(
        self,
        *,
        base_revision: int,
        reason: str,
    ) -> ViewEnvelope:
        with self._lock:
            snap = self._snapshot
            now = _read_clock(self.now_ns)
            health_v2 = HealthV2.from_v1(_health_from_snapshot(snap))
            changed: tuple[SectionName, ...] = (
                ("health",)
                if reason == "sentinel-not-green"
                else ("spx_state", "spxw_ladder", "spxw_plan")
            )
            delta = ViewDeltaV2(
                epoch=self._epoch,
                base_revision=base_revision,
                revision=snap.revision,
                as_of_utc=now,
                changed_sections=changed,
                health=health_v2,
                invalidate_all=True,
                reason=reason,
            )
            return ViewEnvelope(
                kind="invalidation",
                epoch=self._epoch,
                revision=snap.revision,
                base_revision=base_revision,
                as_of_utc=now,
                reason=reason,
                delta=delta,
            )

    def v2_fallback_invalidation(
        self,
        sub: V2Subscription,
        *,
        base_revision: int,
        reason: str,
        expected_max_revision: int | None = None,
    ) -> (
        tuple[
            ViewEnvelope,
            tuple[EntitlementRegistry | None, PurposePolicyExtension | None],
        ]
        | None
    ):
        """Build a fallback invalidation if no explicit invalidation is queued."""
        with self._lock:
            if sub.invalidation_rev is not None:
                return None
            snap = self._snapshot
            if (
                expected_max_revision is not None
                and snap.revision > expected_max_revision
            ):
                return None
            now = _read_clock(self.now_ns)
            health_v2 = HealthV2.from_v1(_health_from_snapshot(snap))
            changed: tuple[SectionName, ...] = (
                ("health",)
                if reason == "sentinel-not-green"
                else ("spx_state", "spxw_ladder", "spxw_plan")
            )
            delta = ViewDeltaV2(
                epoch=self._epoch,
                base_revision=base_revision,
                revision=snap.revision,
                as_of_utc=now,
                changed_sections=changed,
                health=health_v2,
                invalidate_all=True,
                reason=reason,
            )
            env = ViewEnvelope(
                kind="invalidation",
                epoch=self._epoch,
                revision=snap.revision,
                base_revision=base_revision,
                as_of_utc=now,
                reason=reason,
                delta=delta,
            )
            return env, (self._entitlements, self._purpose_policy)

    def probe_active_plan_storage(self, *, blocking: bool = True) -> str | None:
        """Shared single-flight storage probe for the active plan.

        Runs I/O in a background daemon thread so non-blocking callers (e.g.
        ``WS /v2/stream``) never stall safety invalidations behind slow storage.
        Rate-limited by ``storage_probe_interval_ns``. Discards the result if
        the active plan was swapped while I/O was in flight. Returns
        ``"storage-probe-delayed"`` when an in-flight probe for the active plan
        exceeds ``max_storage_probe_age_ns``.
        """
        with self._lock:
            live_frame = self._snapshot.frame
        if live_frame is not None and live_frame.live_spx_evidence is not None:
            live_issue = self._live_spx_issue(live_frame, _read_clock(self.now_ns))
            if live_issue is not None:
                return live_issue
        wait_event: Event | None = None
        probed_plan: Published[PlanEvidence] | None = None
        my_token = 0
        with self._lock:
            candidate = self._snapshot.plan
            if not (
                isinstance(candidate, Published)
                and isinstance(candidate.payload, PlanEvidence)
                and candidate.reader is not None
            ):
                return None
            probed_plan = candidate
            try:
                now = _read_clock(self.now_ns)
            except ValueError:
                return "clock-skew"
            same_plan_in_flight = self._storage_probe_in_flight and (
                self._storage_probe_plan is None
                or self._storage_probe_plan is probed_plan
            )
            if same_plan_in_flight:
                if (
                    self._storage_probe_started_ns is not None
                    and now - self._storage_probe_started_ns
                    > self._max_storage_probe_age_ns
                ):
                    return "storage-probe-delayed"
                if not blocking or self._storage_probe_done is None:
                    return None
                wait_event = self._storage_probe_done
            elif (
                self._last_storage_probe_plan is probed_plan
                and self._last_storage_probe_at_ns is not None
                and 0
                <= now - self._last_storage_probe_at_ns
                < self._storage_probe_interval_ns
            ):
                return self._last_storage_probe_issue
            else:
                self._storage_probe_token += 1
                my_token = self._storage_probe_token
                done_event = Event()
                self._storage_probe_in_flight = True
                self._storage_probe_started_ns = now
                self._storage_probe_plan = probed_plan
                self._storage_probe_done = done_event
                wait_event = done_event if blocking else None

                assert probed_plan.reader is not None
                reader = probed_plan.reader
                evidence = probed_plan.payload

                def _run_probe() -> None:
                    issue: str | None = None
                    try:
                        issue = _verify_storage_freshness(
                            reader,
                            evidence,
                            as_of_utc=now,
                            verify_record_payloads=False,
                        )
                    except Exception:
                        issue = "provenance-unverified"
                    finally:
                        with self._lock:
                            if self._storage_probe_token == my_token:
                                self._storage_probe_in_flight = False
                                self._storage_probe_started_ns = None
                                self._storage_probe_plan = None
                                self._storage_probe_done = None
                            if self._snapshot.plan is probed_plan:
                                self._last_storage_probe_plan = probed_plan
                                self._last_storage_probe_at_ns = now
                                self._last_storage_probe_issue = issue
                                if issue is not None:
                                    probed_gen = probed_plan.market_generation
                                    snap_now = self._snapshot
                                    should_bump_gen = (
                                        issue
                                        in {
                                            "provenance-unverified",
                                            "evidence-superseded",
                                        }
                                        and probed_gen == snap_now.market_generation
                                        and (
                                            (
                                                snap_now.frame is not None
                                                and snap_now.frame.market_generation
                                                == probed_gen
                                            )
                                            or (
                                                snap_now.ladder is not None
                                                and snap_now.ladder.market_generation
                                                == probed_gen
                                            )
                                        )
                                    )
                                    next_gen = (
                                        self._snapshot.market_generation + 1
                                        if should_bump_gen
                                        else self._snapshot.market_generation
                                    )
                                    changed: tuple[SectionName, ...] = (
                                        ("spx_state", "spxw_ladder", "spxw_plan")
                                        if should_bump_gen
                                        else ("spxw_plan",)
                                    )
                                    self._swap_snapshot_locked(
                                        replace(
                                            self._snapshot,
                                            revision=self._snapshot.revision + 1,
                                            market_generation=next_gen,
                                            plan=_SuppressedPlan(
                                                reason=issue, manual=False
                                            ),
                                        ),
                                        changed_sections=changed,
                                        kind="invalidation",
                                        reason=issue,
                                        preempt=True,
                                    )
                            done_event.set()

                try:
                    Thread(
                        target=_run_probe,
                        name=f"ceres-storage-probe-{my_token}",
                        daemon=True,
                    ).start()
                except RuntimeError:
                    self._storage_probe_in_flight = False
                    self._storage_probe_started_ns = None
                    self._storage_probe_plan = None
                    self._storage_probe_done = None
                    done_event.set()
                    return "provenance-unverified"

        if wait_event is None:
            return None
        wait_event.wait()
        with self._lock:
            if self._last_storage_probe_plan is probed_plan:
                return self._last_storage_probe_issue
            return None

    def health(self) -> HealthResponse:
        with self._lock:
            snap = self._snapshot
        return _health_from_snapshot(snap)

    def ladder(self) -> SpxwLadderResponse:
        with self._lock:
            snap = self._snapshot
        if snap.sentinel != "GREEN":
            return SpxwLadderResponse(
                status="abstain",
                reason="sentinel-not-green",
                sentinel=snap.sentinel,
            )
        if snap.ladder is None or snap.registry is None:
            return SpxwLadderResponse(
                status="abstain",
                reason="feed-unavailable",
                sentinel=snap.sentinel,
            )
        if not self._can_display(
            snap.ladder.sources,
            compute=True,
            historical=snap.ladder.allow_historical_sources,
        ):
            return SpxwLadderResponse(
                status="abstain",
                reason="purpose-unauthorized",
                sentinel=snap.sentinel,
            )
        return build_spxw_ladder(
            snap.ladder.payload, registry=snap.registry, clock=self.now_ns
        )

    def plan(self) -> SpxwPlanResponse:
        """Serve the current verified plan or refuse on any failed gate."""
        with self._lock:
            snap = self._snapshot
            inputs = snap.plan
            registry = snap.registry
            sentinel = snap.sentinel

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
            if self._snapshot.sentinel != "GREEN":
                return refuse("sentinel-not-green", self._snapshot.sentinel)
            if (
                self._snapshot.plan is not inputs
                or self._snapshot.registry is not registry
            ):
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

    def view_snapshot_v2(self) -> ViewEnvelope:
        """Build one coherent exact-string v2 snapshot, or fail closed."""
        envelope, _, _ = self.view_snapshot_v2_bound()
        return envelope

    def view_snapshot_v2_bound(
        self,
    ) -> tuple[ViewEnvelope, EntitlementRegistry | None, PurposePolicyExtension | None]:
        """Build one coherent v2 snapshot and return the bound policy identity."""
        with self._lock:
            snap = self._snapshot
            entitlements = self._entitlements
            policy = self._purpose_policy
            pre_now = _read_clock(self.now_ns)

        health_v2 = HealthV2.from_v1(_health_from_snapshot(snap))
        state_sec, state_dls = self._build_state_section_v2(
            snap, entitlements, policy, pre_now
        )
        ladder_sec, ladder_dls = self._build_ladder_section_v2(
            snap, entitlements, policy, pre_now
        )
        plan_sec, plan_dls, evidence_summary = self._build_plan_section_v2(
            snap, entitlements, policy, pre_now
        )
        if snap.frame is not None and snap.frame.live_spx_evidence is not None:
            proof = snap.frame.live_spx_evidence
            if isinstance(proof, SpxStreamEvidence) and plan_sec.status != "ok":
                evidence_summary = EvidenceSummaryV2(
                    evidence_cutoff_utc=proof.cutoff,
                    record_count=len(proof.records),
                    records_sha256=proof.records_sha256,
                    sources=tuple(
                        sorted({source.source for source in snap.frame.sources})
                    ),
                )

        # Final lock check: fail closed if any store state or policy changed.
        with self._lock:
            final_now = _read_clock(self.now_ns)
            if (
                self._snapshot is not snap
                or self._entitlements is not entitlements
                or self._purpose_policy is not policy
            ):
                return (
                    ViewEnvelope(
                        kind="resnapshot_required",
                        epoch=self._epoch,
                        revision=self._snapshot.revision,
                        as_of_utc=final_now,
                        reason="snapshot-inconsistent",
                    ),
                    self._entitlements,
                    self._purpose_policy,
                )
            if final_now < pre_now:
                return (
                    ViewEnvelope(
                        kind="resnapshot_required",
                        epoch=self._epoch,
                        revision=self._snapshot.revision,
                        as_of_utc=final_now,
                        reason="clock-skew",
                    ),
                    entitlements,
                    policy,
                )

        # Post-lock expiry check with exact auth vs session vs freshness cause.
        def _expiry_cause(dls: _SectionDeadlines) -> tuple[str, ViewAuthState]:
            if dls.auth is not None and final_now >= dls.auth:
                return (
                    "purpose-unauthorized",
                    ViewAuthState(status="unauthorized", reason="entitlement-expired"),
                )
            if dls.session is not None and final_now >= dls.session:
                return ("session-closed", ViewAuthState(status="authorized"))
            return ("stale-feed", ViewAuthState(status="authorized"))

        state_deadline = state_dls.overall
        ladder_deadline = ladder_dls.overall
        plan_deadline = plan_dls.overall
        if (
            state_sec.payload is not None
            and state_sec.payload.desk_volatility is not None
        ):
            volatility = state_sec.payload.desk_volatility.visible(final_now)
            state_sec = state_sec.model_copy(
                update={
                    "payload": state_sec.payload.model_copy(
                        update={"desk_volatility": volatility}
                    ),
                }
            )
        if (
            state_sec.status == "ok"
            and state_deadline is not None
            and final_now >= state_deadline
        ):
            reason, auth_state = _expiry_cause(state_dls)
            state_sec = SpxStateSectionV2(
                status="refused",
                reason=reason,
                generation=state_sec.generation,
                as_of_utc=final_now,
                authorization=auth_state,
                provenance=state_sec.provenance,
            )
            state_deadline = None
        if (
            ladder_sec.status == "ok"
            and ladder_deadline is not None
            and final_now >= ladder_deadline
        ):
            reason, auth_state = _expiry_cause(ladder_dls)
            ladder_sec = SpxwLadderSectionV2(
                status="abstain",
                reason=reason,
                generation=ladder_sec.generation,
                as_of_utc=final_now,
                authorization=auth_state,
                provenance=ladder_sec.provenance,
            )
            ladder_deadline = None
        if (
            plan_sec.status == "ok"
            and plan_sec.payload is not None
            and isinstance(snap.plan, Published)
            and isinstance(snap.plan.payload, PlanEvidence)
        ):
            if plan_deadline is not None and final_now >= plan_deadline:
                reason, auth_state = _expiry_cause(plan_dls)
                plan_sec = SpxwPlanSectionV2(
                    status="refused",
                    reason=reason,
                    generation=plan_sec.generation,
                    as_of_utc=final_now,
                    authorization=auth_state,
                    provenance=plan_sec.provenance,
                )
                plan_deadline = None

        if (
            isinstance(snap.plan, Published)
            and isinstance(snap.plan.payload, PlanEvidence)
            and plan_sec.status == "refused"
            and plan_sec.reason in {"provenance-unverified", "evidence-superseded"}
            and plan_sec.generation is not None
        ):
            bad_prov = ViewProvenanceState(status="unverified", reason=plan_sec.reason)
            if state_sec.status == "ok" and state_sec.generation == plan_sec.generation:
                state_sec = SpxStateSectionV2(
                    status="refused",
                    reason=plan_sec.reason,
                    generation=state_sec.generation,
                    as_of_utc=final_now,
                    authorization=state_sec.authorization,
                    provenance=bad_prov,
                )
                state_deadline = None
            if (
                ladder_sec.status == "ok"
                and ladder_sec.generation == plan_sec.generation
            ):
                ladder_sec = SpxwLadderSectionV2(
                    status="abstain",
                    reason=plan_sec.reason,
                    generation=ladder_sec.generation,
                    as_of_utc=final_now,
                    authorization=ladder_sec.authorization,
                    provenance=bad_prov,
                )
                ladder_deadline = None

        active_deadlines = [
            dl
            for dl in (state_deadline, ladder_deadline, plan_deadline)
            if dl is not None
        ]
        top_expiry = _optional_min(active_deadlines)
        snapshot_v2 = ViewSnapshotV2(
            epoch=self._epoch,
            revision=snap.revision,
            market_generation=snap.market_generation,
            as_of_utc=final_now,
            expires_at_utc=top_expiry,
            health=health_v2,
            spx_state=state_sec,
            spxw_ladder=ladder_sec,
            spxw_plan=plan_sec,
            evidence=evidence_summary,
        )
        return (
            ViewEnvelope(
                kind="snapshot",
                epoch=self._epoch,
                revision=snap.revision,
                as_of_utc=final_now,
                expires_at_utc=top_expiry,
                snapshot=snapshot_v2,
            ),
            entitlements,
            policy,
        )

    def spx_bars_v2(self) -> SpxBarsResponseV2:
        """Return committed SPX OHLCV bars only when authorized and verified."""
        with self._lock:
            snap = self._snapshot
            entitlements = self._entitlements
            policy = self._purpose_policy
            epoch = self._epoch
            now = _read_clock(self.now_ns)

        def _refuse(
            reason: str,
            *,
            status: str = "refused",
            auth: ViewAuthState | None = None,
            prov: ViewProvenanceState | None = None,
        ) -> SpxBarsResponseV2:
            return SpxBarsResponseV2(
                epoch=epoch,
                revision=snap.revision,
                market_generation=snap.market_generation,
                as_of_utc=now,
                status=status,  # type: ignore[arg-type]
                reason=reason,
                authorization=auth or ViewAuthState(status="not-applicable"),
                provenance=prov or ViewProvenanceState(status="not-applicable"),
            )

        pub = snap.bars
        if pub is None:
            return _refuse("feed-unavailable", status="unavailable")
        if snap.sentinel != "GREEN":
            return _refuse("sentinel-not-green")
        if any(rec.available_time_utc > now for rec in pub.records) or any(
            bar.end_time_utc > now for bar in pub.bars
        ):
            return _refuse("evidence-not-yet-available")
        if pub.market_generation < snap.market_generation:
            return _refuse("generation-mismatch")
        if snap.frame is not None and snap.frame.payload.ood_novelty:
            return _refuse("ood_novelty")
        if isinstance(snap.plan, _SuppressedPlan) and snap.plan.reason in {
            "provenance-unverified",
            "evidence-superseded",
            "evidence-not-admissible",
        }:
            return _refuse(
                snap.plan.reason,
                prov=ViewProvenanceState(status="unverified", reason=snap.plan.reason),
            )
        try:
            require_display_inputs(
                pub.sources, entitlements, policy, now, compute=False
            )
        except PermissionError as error:
            return _refuse(
                "purpose-unauthorized",
                auth=ViewAuthState(status="unauthorized", reason=str(error)),
            )
        if snap.frame is not None:
            clock_status = source_clock_status(
                snap.frame.payload.source_time_utc, clock=lambda: now
            )
            if clock_status != "ok":
                return _refuse(clock_status, auth=ViewAuthState(status="authorized"))
        if pub.reader is None:
            return _refuse("provenance-unverified")
        if pub.reader is not None:
            try:
                verify_issue = pub.reader.verify_committed_records(
                    pub.records,
                    as_of_utc=now,
                    verify_record_payloads=True,
                )
            except Exception:
                verify_issue = "provenance-unverified"
            if verify_issue is not None:
                return _refuse(
                    verify_issue,
                    auth=ViewAuthState(status="authorized"),
                    prov=ViewProvenanceState(status="unverified", reason=verify_issue),
                )
        with self._lock:
            if (
                self._snapshot.revision != snap.revision
                or self._snapshot.sentinel != "GREEN"
                or self._entitlements is not entitlements
                or self._purpose_policy is not policy
            ):
                return _refuse("snapshot-inconsistent")
            now = _read_clock(self.now_ns)
            if any(rec.available_time_utc > now for rec in pub.records) or any(
                bar.end_time_utc > now for bar in pub.bars
            ):
                return _refuse("evidence-not-yet-available")
            try:
                require_display_inputs(
                    pub.sources, entitlements, policy, now, compute=False
                )
            except PermissionError as error:
                return _refuse(
                    "purpose-unauthorized",
                    auth=ViewAuthState(status="unauthorized", reason=str(error)),
                )
            if snap.frame is not None:
                clock_status = source_clock_status(
                    snap.frame.payload.source_time_utc, clock=lambda: now
                )
                if clock_status != "ok":
                    return _refuse(clock_status)
        duration = pub.bars[0].end_time_utc - pub.bars[0].start_time_utc
        return SpxBarsResponseV2(
            epoch=epoch,
            revision=snap.revision,
            market_generation=snap.market_generation,
            as_of_utc=now,
            status="ok",
            bar_duration_ns=duration,
            authorization=ViewAuthState(status="authorized"),
            provenance=ViewProvenanceState(
                status="committed-storage",
                record_count=len(pub.records),
                records_sha256=pub.records_sha256,
            ),
            sources=tuple(sorted({item.source for item in pub.sources})),
            bars=tuple(OhlcvBarV2.from_bar(bar) for bar in pub.bars),
        )

    def _build_state_section_v2(
        self,
        snap: _StoreSnapshot,
        entitlements: EntitlementRegistry | None,
        policy: PurposePolicyExtension | None,
        now: int,
    ) -> tuple[SpxStateSectionV2, _SectionDeadlines]:
        empty_dls = _SectionDeadlines(None)
        pub = snap.frame
        if pub is None:
            return (
                SpxStateSectionV2(
                    status="unavailable",
                    reason="feed-unavailable",
                    as_of_utc=now,
                    authorization=ViewAuthState(status="not-applicable"),
                    provenance=ViewProvenanceState(status="not-applicable"),
                ),
                empty_dls,
            )
        gen = pub.market_generation
        prov = ViewProvenanceState(status="not-applicable")
        if pub.live_spx_evidence is not None:
            issue = self._live_spx_issue(pub, now)
            if issue is not None:
                return (
                    SpxStateSectionV2(
                        status="refused",
                        reason="provenance-unverified",
                        generation=gen,
                        as_of_utc=now,
                        authorization=ViewAuthState(status="not-applicable"),
                        provenance=ViewProvenanceState(
                            status="unverified", reason="provenance-unverified"
                        ),
                    ),
                    empty_dls,
                )
            prov = ViewProvenanceState(status="committed-storage")
        if snap.sentinel != "GREEN":
            return (
                SpxStateSectionV2(
                    status="refused",
                    reason="sentinel-not-green",
                    generation=gen,
                    as_of_utc=now,
                    authorization=ViewAuthState(status="not-applicable"),
                    provenance=prov,
                ),
                empty_dls,
            )
        if gen < snap.market_generation:
            return (
                SpxStateSectionV2(
                    status="refused",
                    reason="generation-mismatch",
                    generation=gen,
                    as_of_utc=now,
                    authorization=ViewAuthState(status="not-applicable"),
                    provenance=prov,
                ),
                empty_dls,
            )
        if any(source.freshness != "live" for source in pub.sources):
            return (
                SpxStateSectionV2(
                    status="refused",
                    reason="purpose-unauthorized",
                    generation=gen,
                    as_of_utc=now,
                    authorization=ViewAuthState(
                        status="unauthorized", reason="delayed-as-live"
                    ),
                    provenance=prov,
                ),
                empty_dls,
            )
        try:
            require_display_inputs(
                pub.sources, entitlements, policy, now, compute=False
            )
        except PermissionError as error:
            return (
                SpxStateSectionV2(
                    status="refused",
                    reason="purpose-unauthorized",
                    generation=gen,
                    as_of_utc=now,
                    authorization=ViewAuthState(
                        status="unauthorized", reason=str(error)
                    ),
                    provenance=prov,
                ),
                empty_dls,
            )
        clock_status = source_clock_status(
            pub.payload.source_time_utc, clock=lambda: now
        )
        if clock_status != "ok":
            return (
                SpxStateSectionV2(
                    status="refused",
                    reason=clock_status,
                    generation=gen,
                    as_of_utc=now,
                    authorization=ViewAuthState(status="authorized"),
                    provenance=prov,
                ),
                empty_dls,
            )
        dls = _frame_deadline_ns(pub, snap.registry, entitlements, policy, now)
        payload = SpxStateV2.from_v1(pub.payload)
        proof = pub.live_spx_evidence
        if (
            isinstance(proof, SpxStreamEvidence)
            and proof.volatility is not None
            and proof.volatility.visible(now) is not None
            and entitlements is not None
        ):
            contributors = tuple(
                dict.fromkeys((*pub.sources, *proof.volatility_sources))
            )
            try:
                require_display_inputs(
                    contributors, entitlements, policy, now, compute=True
                )
                require_current_desk_volatility(
                    proof, proof.volatility_records, entitlements, now
                )
            except (
                PermissionError,
                FeatureIntegrityError,
                OSError,
                SqliteError,
                StorageEntitlementError,
                StorageReadError,
                ValueError,
            ):
                pass
            else:
                expires = authorization_expires_at_utc(
                    contributors, entitlements, policy, now, compute=True
                )
                payload = payload.model_copy(
                    update={"desk_volatility": proof.volatility.visible(now, expires)}
                )
        return (
            SpxStateSectionV2(
                status="ok",
                generation=gen,
                as_of_utc=now,
                expires_at_utc=dls.overall,
                authorization=ViewAuthState(status="authorized"),
                provenance=prov,
                payload=payload,
            ),
            dls,
        )

    def _build_ladder_section_v2(
        self,
        snap: _StoreSnapshot,
        entitlements: EntitlementRegistry | None,
        policy: PurposePolicyExtension | None,
        now: int,
    ) -> tuple[SpxwLadderSectionV2, _SectionDeadlines]:
        empty_dls = _SectionDeadlines(None)
        pub = snap.ladder
        if pub is None:
            return (
                SpxwLadderSectionV2(
                    status="unavailable",
                    reason="feed-unavailable",
                    as_of_utc=now,
                    authorization=ViewAuthState(status="not-applicable"),
                    provenance=ViewProvenanceState(status="not-applicable"),
                ),
                empty_dls,
            )
        gen = pub.market_generation
        prov = ViewProvenanceState(status="not-applicable")
        if snap.sentinel != "GREEN":
            return (
                SpxwLadderSectionV2(
                    status="abstain",
                    reason="sentinel-not-green",
                    generation=gen,
                    as_of_utc=now,
                    authorization=ViewAuthState(status="not-applicable"),
                    provenance=prov,
                ),
                empty_dls,
            )
        if snap.registry is None:
            return (
                SpxwLadderSectionV2(
                    status="unavailable",
                    reason="feed-unavailable",
                    generation=gen,
                    as_of_utc=now,
                    authorization=ViewAuthState(status="not-applicable"),
                    provenance=prov,
                ),
                empty_dls,
            )
        if gen < snap.market_generation:
            return (
                SpxwLadderSectionV2(
                    status="abstain",
                    reason="generation-mismatch",
                    generation=gen,
                    as_of_utc=now,
                    authorization=ViewAuthState(status="not-applicable"),
                    provenance=prov,
                ),
                empty_dls,
            )
        allowed = {"live", "historical"} if pub.allow_historical_sources else {"live"}
        if any(source.freshness not in allowed for source in pub.sources):
            return (
                SpxwLadderSectionV2(
                    status="abstain",
                    reason="purpose-unauthorized",
                    generation=gen,
                    as_of_utc=now,
                    authorization=ViewAuthState(
                        status="unauthorized", reason="delayed-as-live"
                    ),
                    provenance=prov,
                ),
                empty_dls,
            )
        try:
            require_display_inputs(pub.sources, entitlements, policy, now, compute=True)
        except PermissionError as error:
            return (
                SpxwLadderSectionV2(
                    status="abstain",
                    reason="purpose-unauthorized",
                    generation=gen,
                    as_of_utc=now,
                    authorization=ViewAuthState(
                        status="unauthorized", reason=str(error)
                    ),
                    provenance=prov,
                ),
                empty_dls,
            )
        built = build_spxw_ladder(
            pub.payload, registry=snap.registry, clock=lambda: now
        )
        if built.status != "ok":
            return (
                SpxwLadderSectionV2(
                    status="abstain",
                    reason=built.reason or "quant-rejected",
                    generation=gen,
                    as_of_utc=now,
                    authorization=ViewAuthState(status="authorized"),
                    provenance=prov,
                ),
                empty_dls,
            )
        found = resolve_spxw_zero_dte(snap.registry, now)
        if not isinstance(found, tuple):
            return (
                SpxwLadderSectionV2(
                    status="abstain",
                    reason=found,
                    generation=gen,
                    as_of_utc=now,
                    authorization=ViewAuthState(status="authorized"),
                    provenance=prov,
                ),
                empty_dls,
            )
        _, expiry_clock = found
        if now >= expiry_clock:
            return (
                SpxwLadderSectionV2(
                    status="abstain",
                    reason="session-closed",
                    generation=gen,
                    as_of_utc=now,
                    authorization=ViewAuthState(status="authorized"),
                    provenance=prov,
                ),
                empty_dls,
            )
        dls = _ladder_deadline_ns(pub, expiry_clock, entitlements, policy, now)
        return (
            SpxwLadderSectionV2(
                status="ok",
                generation=gen,
                as_of_utc=now,
                expires_at_utc=dls.overall,
                authorization=ViewAuthState(status="authorized"),
                provenance=prov,
                payload=SpxwLadderPayloadV2.from_v1(built),
            ),
            dls,
        )

    def _build_plan_section_v2(
        self,
        snap: _StoreSnapshot,
        entitlements: EntitlementRegistry | None,
        policy: PurposePolicyExtension | None,
        now: int,
    ) -> tuple[SpxwPlanSectionV2, _SectionDeadlines, EvidenceSummaryV2]:
        empty_dls = _SectionDeadlines(None)
        inputs = snap.plan
        empty_summary = EvidenceSummaryV2()
        if inputs is None:
            return (
                SpxwPlanSectionV2(
                    status="unavailable",
                    reason="feed-unavailable",
                    as_of_utc=now,
                    authorization=ViewAuthState(status="not-applicable"),
                    provenance=ViewProvenanceState(status="not-applicable"),
                ),
                empty_dls,
                empty_summary,
            )
        if snap.sentinel != "GREEN":
            gen = inputs.market_generation if isinstance(inputs, Published) else None
            return (
                SpxwPlanSectionV2(
                    status="refused",
                    reason="sentinel-not-green",
                    generation=gen,
                    as_of_utc=now,
                    authorization=ViewAuthState(status="not-applicable"),
                    provenance=ViewProvenanceState(status="not-applicable"),
                ),
                empty_dls,
                empty_summary,
            )
        if isinstance(inputs, _SuppressedPlan):
            return (
                SpxwPlanSectionV2(
                    status="refused",
                    reason=inputs.reason,
                    as_of_utc=now,
                    authorization=ViewAuthState(
                        status="unauthorized"
                        if inputs.reason == "purpose-unauthorized"
                        else "not-applicable",
                        reason=inputs.reason
                        if inputs.reason == "purpose-unauthorized"
                        else None,
                    ),
                    provenance=ViewProvenanceState(
                        status="unverified"
                        if inputs.reason
                        in {"provenance-unverified", "evidence-superseded"}
                        else "not-applicable",
                        reason=inputs.reason
                        if inputs.reason
                        in {"provenance-unverified", "evidence-superseded"}
                        else None,
                    ),
                ),
                empty_dls,
                EvidenceSummaryV2(evidence_cutoff_utc=inputs.as_of_utc),
            )

        gen = inputs.market_generation
        if not isinstance(inputs.payload, PlanEvidence) or inputs.reader is None:
            if any(source.freshness != "live" for source in inputs.sources):
                return (
                    SpxwPlanSectionV2(
                        status="refused",
                        reason="purpose-unauthorized",
                        generation=gen,
                        as_of_utc=now,
                        authorization=ViewAuthState(
                            status="unauthorized", reason="delayed-as-live"
                        ),
                        provenance=ViewProvenanceState(
                            status="unverified", reason="provenance-unverified"
                        ),
                    ),
                    empty_dls,
                    empty_summary,
                )
            try:
                require_display_inputs(
                    inputs.sources,
                    entitlements,
                    policy,
                    now,
                    compute=True,
                )
            except PermissionError as error:
                return (
                    SpxwPlanSectionV2(
                        status="refused",
                        reason="purpose-unauthorized",
                        generation=gen,
                        as_of_utc=now,
                        authorization=ViewAuthState(
                            status="unauthorized", reason=str(error)
                        ),
                        provenance=ViewProvenanceState(
                            status="unverified", reason="provenance-unverified"
                        ),
                    ),
                    empty_dls,
                    empty_summary,
                )
            return (
                SpxwPlanSectionV2(
                    status="refused",
                    reason="provenance-unverified",
                    generation=gen,
                    as_of_utc=now,
                    authorization=ViewAuthState(status="authorized"),
                    provenance=ViewProvenanceState(
                        status="unverified", reason="provenance-unverified"
                    ),
                ),
                empty_dls,
                empty_summary,
            )

        records_sha = evidence_records_sha256(inputs.payload)
        record_count = len(inputs.payload.records)
        summary = EvidenceSummaryV2(
            evidence_cutoff_utc=inputs.evidence_cutoff_utc,
            record_count=record_count,
            records_sha256=records_sha,
            sources=tuple(sorted({s.source for s in inputs.sources})),
        )
        if snap.sentinel != "GREEN":
            return (
                SpxwPlanSectionV2(
                    status="refused",
                    reason="sentinel-not-green",
                    generation=gen,
                    as_of_utc=now,
                    authorization=ViewAuthState(status="not-applicable"),
                    provenance=ViewProvenanceState(
                        status="committed-storage",
                        record_count=record_count,
                        records_sha256=records_sha,
                    ),
                ),
                empty_dls,
                summary,
            )
        if gen < snap.market_generation:
            return (
                SpxwPlanSectionV2(
                    status="refused",
                    reason="generation-mismatch",
                    generation=gen,
                    as_of_utc=now,
                    authorization=ViewAuthState(status="not-applicable"),
                    provenance=ViewProvenanceState(
                        status="committed-storage",
                        record_count=record_count,
                        records_sha256=records_sha,
                    ),
                ),
                empty_dls,
                summary,
            )
        if snap.registry is None:
            return (
                SpxwPlanSectionV2(
                    status="unavailable",
                    reason="feed-unavailable",
                    generation=gen,
                    as_of_utc=now,
                    authorization=ViewAuthState(status="not-applicable"),
                    provenance=ViewProvenanceState(status="not-applicable"),
                ),
                empty_dls,
                summary,
            )
        verified_resp = verify_spxw_plan_evidence(
            inputs.payload,
            reader=inputs.reader,
            registry=snap.registry,
            entitlements=entitlements,
            purpose_policy=policy,
            sentinel=snap.sentinel,
            evidence_cutoff_utc=inputs.evidence_cutoff_utc,
            clock=lambda: now,
            verify_record_payloads=False,
            _plan_builder=build_spxw_intraday_plan,
        )
        if verified_resp.status != "ok" or verified_resp.plan is None:
            reason = verified_resp.reason or "provenance-unverified"
            auth = (
                ViewAuthState(status="unauthorized", reason=reason)
                if reason == "purpose-unauthorized"
                else ViewAuthState(status="authorized")
            )
            prov = (
                ViewProvenanceState(
                    status="unverified",
                    reason=reason,
                    record_count=record_count,
                    records_sha256=records_sha,
                )
                if reason in {"provenance-unverified", "evidence-superseded"}
                else ViewProvenanceState(
                    status="committed-storage",
                    record_count=record_count,
                    records_sha256=records_sha,
                )
            )
            return (
                SpxwPlanSectionV2(
                    status="refused",
                    reason=reason,
                    generation=gen,
                    as_of_utc=now,
                    authorization=auth,
                    provenance=prov,
                ),
                empty_dls,
                summary,
            )
        dls = _plan_deadline_ns(inputs, verified_resp.plan, entitlements, policy, now)
        return (
            SpxwPlanSectionV2(
                status="ok",
                generation=gen,
                as_of_utc=now,
                expires_at_utc=dls.overall,
                authorization=ViewAuthState(status="authorized"),
                provenance=ViewProvenanceState(
                    status="committed-storage",
                    record_count=record_count,
                    records_sha256=records_sha,
                ),
                payload=AdvisoryPlanV2.from_v1(verified_resp.plan),
            ),
            dls,
            summary,
        )
