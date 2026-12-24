"""Offline SPXW 0DTE publisher: storage -> replay -> admission -> BridgeStore."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from decimal import Decimal
from typing import Literal

from ceres_contracts.contracts import Bar
from ceres_contracts.provider_governance import (
    EntitlementRegistry,
    ProviderTimestampContract,
    PurposePolicyExtension,
)
from ceres_contracts.storage_contracts import StorageRecord
from ceres_contracts.storage_segments import (
    DuckDBHistoryReader,
    StorageEntitlementError,
    StorageReadError,
)
from ceres_features.config import FeatureEngineConfig
from ceres_features.models import (
    AdmittedObservation,
    FeatureIntegrityError,
    IndexLevelObservation,
    OptionQuoteObservation,
    RateObservation,
    StreamKey,
)
from ceres_features.price_structure import true_ranges, wilder_atr
from ceres_features.watermark import (
    AdmissionBatch,
    admit,
    require_committed_provenance,
    resolve_committed_body,
)
from ceres_ranking.plans import resolve_spxw_zero_dte
from ceres_registry.errors import RegistryError
from ceres_registry.timeutil import server_now_ns
from ceres_replay.engine import (
    ReplayCheckpointError,
    ReplayEngine,
    SentinelRequestFactory,
    canonical_model_bytes,
)
from ceres_replay.models import ReplayResult

from .governance import SourceInput, require_display_inputs
from .models import LadderRequest, SpxStateFrame
from .plan_evidence import (
    _ATR_PERIOD,
    _BAR_NS,
    _MAX_RATE_AGE_NS,
    _SECOND,
    RATE_CONVENTION,
    PlanEvidence,
    PlanEvidenceRefusal,
    build_verified_plan_inputs,
    derive_spx_state_from_evidence,
    derive_spxw_ladder_from_evidence,
)
from .store import BridgeStore, PlanStreamWindow, _validate_effective_cutoff

_REQUIRED_STREAM_TYPES: dict[str, str] = {
    "option-quotes": "option-quote",
    "spot": "index-level",
    "rate": "rate",
    "bars": "bar",
}
_MIN_RETAINED_OBSERVATIONS = 128
_RETAINED_BAR_HEADROOM = 32


@dataclass(frozen=True)
class PlanStreamSpec:
    """Configuration for one committed Silver stream feeding an SPXW plan."""

    source: str
    record_type: Literal["option-quote", "index-level", "rate", "bar"]
    timestamp_contract: ProviderTimestampContract
    available_from_utc: int | None = None
    event_time_gap_limit_ns: int | None = None


@dataclass(frozen=True)
class SpxwPlanStreams:
    """The four committed Silver streams required to build an SPXW 0DTE plan."""

    option_quotes: PlanStreamSpec
    spot: PlanStreamSpec
    rate: PlanStreamSpec
    bars: PlanStreamSpec

    def __post_init__(self) -> None:
        pairs = (
            ("option-quotes", self.option_quotes),
            ("spot", self.spot),
            ("rate", self.rate),
            ("bars", self.bars),
        )
        for name, spec in pairs:
            expected = _REQUIRED_STREAM_TYPES[name]
            if spec.record_type != expected:
                raise ValueError(
                    f"stream {name!r} requires record_type {expected!r}, "
                    f"got {spec.record_type!r}"
                )


@dataclass(frozen=True)
class _ResolvedStream:
    name: str
    spec: PlanStreamSpec
    instrument: str
    freshness: Literal["live", "historical"]
    available_from_utc: int
    event_time_gap_limit_ns: int


def _recency_key(obs: AdmittedObservation) -> tuple[int, int, int, int, str]:
    """Deterministic total ordering for selecting the newest active observation."""
    return (
        obs.event_time_utc,
        obs.available_time_utc,
        obs.sequence_number,
        obs.revision,
        obs.record_id,
    )


def _active_observations(
    batch: AdmissionBatch,
    stream: StreamKey,
) -> tuple[AdmittedObservation, ...]:
    """Return active (non-superseded) observations for one admitted stream."""
    for log in batch.logs:
        if log.stream == stream:
            superseded = set(log.superseded)
            active = tuple(
                obs
                for obs in log.observations
                if (
                    obs.stream.source,
                    obs.stream.record_type,
                    obs.record_id,
                    obs.revision,
                )
                not in superseded
            )
            return active
    return ()


def _default_policy_for_source(
    entitlements: EntitlementRegistry, source: str
) -> str | None:
    matches = [
        row.entitlement_policy for row in entitlements.records if row.source == source
    ]
    if len(matches) == 1:
        return matches[0]
    return None


def _resolve_streams(
    streams: SpxwPlanStreams,
    *,
    rth_start: int,
    rth_end: int,
    as_of_utc: int,
) -> tuple[_ResolvedStream, ...]:
    session_span = max(1, rth_end - rth_start)
    specs = (
        (
            "option-quotes",
            streams.option_quotes,
            "SPXW",
            "live",
            rth_start,
            session_span,
        ),
        ("spot", streams.spot, "SPX", "live", rth_start, session_span),
        (
            "rate",
            streams.rate,
            "USD",
            "historical",
            max(0, as_of_utc - _MAX_RATE_AGE_NS),
            _MAX_RATE_AGE_NS,
        ),
        ("bars", streams.bars, "SPX", "live", rth_start, _BAR_NS),
    )
    resolved: list[_ResolvedStream] = []
    for name, spec, instrument, freshness, default_from, default_gap in specs:
        avail_from = (
            spec.available_from_utc
            if spec.available_from_utc is not None
            else default_from
        )
        gap_limit = (
            spec.event_time_gap_limit_ns
            if spec.event_time_gap_limit_ns is not None
            else default_gap
        )
        if avail_from > as_of_utc:
            raise PlanEvidenceRefusal("evidence-not-yet-available")
        resolved.append(
            _ResolvedStream(
                name=name,
                spec=spec,
                instrument=instrument,
                freshness=freshness,
                available_from_utc=avail_from,
                event_time_gap_limit_ns=gap_limit,
            )
        )
    return tuple(resolved)


def _authorize_planned_sources(
    reader: DuckDBHistoryReader,
    resolved: tuple[_ResolvedStream, ...],
    *,
    entitlements: EntitlementRegistry,
    purpose_policy: PurposePolicyExtension | None,
    as_of_utc: int,
    pre_replay_authorizer: Callable[[tuple[SourceInput, ...]], None] | None,
) -> tuple[SourceInput, ...]:
    sources: list[SourceInput] = []
    for item in resolved:
        policies = reader.manifest_policies(
            "silver",
            item.spec.source,
            available_from_utc=item.available_from_utc,
            available_to_utc=as_of_utc,
            record_type=item.spec.record_type,
        )
        if len(policies) > 1:
            raise PermissionError("use refused: entitlement-mismatch")
        policy = (
            policies[0]
            if len(policies) == 1
            else _default_policy_for_source(entitlements, item.spec.source)
        )
        sources.append(
            SourceInput(
                item.spec.source,
                item.instrument,
                policy,
                item.freshness,
            )
        )
    planned = tuple(dict.fromkeys(sources))
    require_display_inputs(
        planned,
        entitlements,
        purpose_policy,
        as_of_utc,
        compute=True,
    )
    if pre_replay_authorizer is not None:
        pre_replay_authorizer(planned)
    return planned


def _highest_visible_revisions(
    replay_results: tuple[ReplayResult, ...],
    *,
    as_of_utc: int,
) -> dict[tuple[str, str, str], int]:
    """Track highest committed revision visible at ``as_of_utc`` from replay.

    Checked before relying on the bounded admission log so a committed, visible
    correction skipped by admission (for example, a bodyless correction) cannot
    silently leave an older revision selected.
    """
    highest: dict[tuple[str, str, str], int] = {}
    for result in replay_results:
        for disposition in result.state.dispositions:
            record = disposition.storage_record
            if record.available_time_utc > as_of_utc:
                continue
            key = (record.source, record.record_type, record.record_id)
            previous = highest.get(key, -1)
            if record.revision > previous:
                highest[key] = record.revision
    return highest


def _reject_unprovably_irrelevant_bodyless(
    replay_results: tuple[ReplayResult, ...],
    *,
    selected_spot: AdmittedObservation,
    selected_rate: AdmittedObservation,
    streams: SpxwPlanStreams,
    as_of_utc: int,
) -> None:
    """Refuse visible bodyless records that could affect plan selection.

    Option-quote strike/expiry/right and bar start/end intervals exist only in
    ``value_body_json``, so any visible bodyless record on the SPXW option-quote
    or SPX bar stream cannot be proven irrelevant. On the SPX spot and USD rate
    streams, a visible bodyless record at or after the selected recency key
    cannot be ruled out from displacing the selected observation. Records on
    unrelated canonical symbols (for example ``SPY``) are provably ignored.
    """
    option_stream = (streams.option_quotes.source, "SPXW", "option-quote")
    bar_stream = (streams.bars.source, "SPX", "bar")
    spot_stream = (streams.spot.source, "SPX", "index-level")
    rate_stream = (streams.rate.source, "USD", "rate")
    spot_key = _recency_key(selected_spot)
    rate_key = _recency_key(selected_rate)

    for result in replay_results:
        for disposition in result.state.dispositions:
            record = disposition.storage_record
            if record.available_time_utc > as_of_utc:
                continue
            if (
                record.value_body_json is not None
                and record.value_body_sha256 is not None
            ):
                continue
            stream_tuple = (
                record.source,
                record.canonical_symbol,
                record.record_type,
            )
            if stream_tuple in (option_stream, bar_stream):
                raise PlanEvidenceRefusal("provenance-unverified")
            rec_key = (
                record.event_time_utc,
                record.available_time_utc,
                record.sequence_number,
                record.revision,
                record.record_id,
            )
            if stream_tuple == spot_stream and rec_key >= spot_key:
                raise PlanEvidenceRefusal("provenance-unverified")
            if stream_tuple == rate_stream and rec_key >= rate_key:
                raise PlanEvidenceRefusal("provenance-unverified")


def _index_original_records(
    replay_results: tuple[ReplayResult, ...],
) -> dict[tuple[str, str, str, int], StorageRecord]:
    indexed: dict[tuple[str, str, str, int], StorageRecord] = {}
    raw_bytes: dict[tuple[str, str, str, int], bytes] = {}
    for result in replay_results:
        for disposition in result.state.dispositions:
            if "accepted" not in disposition.classifications:
                continue
            record = disposition.storage_record
            key = (
                record.source,
                record.record_type,
                record.record_id,
                record.revision,
            )
            encoded = canonical_model_bytes(record)
            previous = raw_bytes.get(key)
            if previous is not None and previous != encoded:
                raise PlanEvidenceRefusal("provenance-unverified")
            raw_bytes[key] = encoded
            indexed[key] = record
    return indexed


def _select_observations(
    batch: AdmissionBatch,
    *,
    streams: SpxwPlanStreams,
    day_iso: str,
    rth_start: int,
    expected_bars: int,
    strike: Decimal | None,
) -> tuple[
    AdmittedObservation,
    AdmittedObservation,
    AdmittedObservation,
    AdmittedObservation,
    tuple[AdmittedObservation, ...],
]:
    """Deterministically select active observations with no silent fallback.

    - ``spot`` and ``rate`` select the single newest active observation before
      validity or clock filtering.
    - ``option_quotes`` partitions active 0DTE SPXW quotes by
      ``(strike, option_right)`` and keeps only the single newest active
      observation per pair before any validity, admissibility, or timestamp
      check. A newer quote or correction can never fall back to an older one.
    - Strike selection uses explicit ``strike`` when provided; otherwise it
      picks the paired ATM strike closest to the latest ``spot.level``,
      tie-breaking to the lower strike.
    - Call, put, and spot ``event_time_utc`` must be within one second of each
      other; mismatches refuse without searching backward.
    """
    spot_active = _active_observations(
        batch,
        StreamKey(
            source=streams.spot.source,
            canonical_symbol="SPX",
            record_type="index-level",
        ),
    )
    if not spot_active:
        raise PlanEvidenceRefusal("evidence-contract-mismatch")
    spot = max(spot_active, key=_recency_key)
    if not isinstance(spot.body, IndexLevelObservation):
        raise PlanEvidenceRefusal("evidence-type-mismatch")

    rate_active = _active_observations(
        batch,
        StreamKey(
            source=streams.rate.source,
            canonical_symbol="USD",
            record_type="rate",
        ),
    )
    if not rate_active:
        raise PlanEvidenceRefusal("evidence-contract-mismatch")
    rate = max(rate_active, key=_recency_key)
    if not isinstance(rate.body, RateObservation):
        raise PlanEvidenceRefusal("evidence-type-mismatch")

    opt_active = _active_observations(
        batch,
        StreamKey(
            source=streams.option_quotes.source,
            canonical_symbol="SPXW",
            record_type="option-quote",
        ),
    )
    latest_by_pair: dict[
        tuple[Decimal, Literal["call", "put"]], AdmittedObservation
    ] = {}
    for obs in opt_active:
        body = obs.body
        if not isinstance(body, OptionQuoteObservation):
            raise PlanEvidenceRefusal("evidence-type-mismatch")
        if body.canonical_symbol != "SPXW" or body.expiration_date != day_iso:
            continue
        pair_key = (body.strike, body.option_right)
        current = latest_by_pair.get(pair_key)
        if current is None or _recency_key(obs) > _recency_key(current):
            latest_by_pair[pair_key] = obs

    if strike is not None:
        if (strike, "call") not in latest_by_pair or (
            strike,
            "put",
        ) not in latest_by_pair:
            raise PlanEvidenceRefusal("evidence-contract-mismatch")
        selected_strike = strike
    else:
        strikes = {item[0] for item in latest_by_pair}
        paired_strikes = [
            value
            for value in strikes
            if (value, "call") in latest_by_pair and (value, "put") in latest_by_pair
        ]
        if not paired_strikes:
            raise PlanEvidenceRefusal("evidence-contract-mismatch")
        selected_strike = min(
            paired_strikes,
            key=lambda value: (abs(value - spot.body.level), value),
        )

    call = latest_by_pair[(selected_strike, "call")]
    put = latest_by_pair[(selected_strike, "put")]
    tick_times = (call.event_time_utc, put.event_time_utc, spot.event_time_utc)
    if max(tick_times) - min(tick_times) > _SECOND:
        raise PlanEvidenceRefusal("evidence-clock-mismatch")

    bar_active = _active_observations(
        batch,
        StreamKey(
            source=streams.bars.source,
            canonical_symbol="SPX",
            record_type="bar",
        ),
    )
    selected_bars: list[AdmittedObservation] = []
    for index in range(expected_bars):
        expected_start = rth_start + index * _BAR_NS
        expected_end = expected_start + _BAR_NS
        matches = [
            obs
            for obs in bar_active
            if isinstance(obs.body, Bar)
            and obs.body.start_time_utc == expected_start
            and obs.body.end_time_utc == expected_end
        ]
        if len(matches) != 1:
            raise PlanEvidenceRefusal("levels-unavailable")
        selected_bars.append(matches[0])

    return call, put, spot, rate, tuple(selected_bars)


def _validate_evidence_at_as_of(
    evidence: PlanEvidence,
    *,
    day_iso: str,
    rth_start: int,
    rth_end: int,
    as_of_utc: int,
) -> None:
    """Validate provenance, admissibility, contracts, clocks, and bars at as_of_utc."""
    observations = evidence.observations()
    if any(item.available_time_utc > as_of_utc for item in observations):
        raise PlanEvidenceRefusal("evidence-not-yet-available")
    try:
        verified_obs = require_committed_provenance(observations)
        for item, record in zip(verified_obs, evidence.records, strict=True):
            if (
                record.source != item.stream.source
                or record.canonical_symbol != item.stream.canonical_symbol
                or record.record_type != item.stream.record_type
                or record.record_id != item.record_id
                or record.revision != item.revision
                or record.sequence_number != item.sequence_number
                or record.event_time_utc != item.event_time_utc
                or record.available_time_utc != item.available_time_utc
                or record.entitlement_policy != item.entitlement_policy
                or record.correlation_id != item.correlation_id
            ):
                raise FeatureIntegrityError("plan observation does not match record")
            resolved = resolve_committed_body(record, item.body)
            if resolved is None or resolved.provenance != "committed-storage":
                raise FeatureIntegrityError("plan record has no committed body")
    except ValueError as error:
        raise PlanEvidenceRefusal("provenance-unverified") from error

    if any(
        not item.analysis_permitted
        or item.sentinel_status != "GREEN"
        or item.ingest_gap
        for item in observations
    ):
        raise PlanEvidenceRefusal("evidence-not-admissible")

    call, put, spot, rate = (
        evidence.call.body,
        evidence.put.body,
        evidence.spot.body,
        evidence.rate.body,
    )
    if not (
        isinstance(call, OptionQuoteObservation)
        and isinstance(put, OptionQuoteObservation)
        and isinstance(spot, IndexLevelObservation)
        and isinstance(rate, RateObservation)
    ):
        raise PlanEvidenceRefusal("evidence-type-mismatch")
    if (
        evidence.right not in {"call", "put"}
        or call.option_right != "call"
        or put.option_right != "put"
        or call.strike != put.strike
        or call.expiration_date != day_iso
        or put.expiration_date != day_iso
        or call.canonical_symbol != "SPXW"
        or put.canonical_symbol != "SPXW"
        or evidence.call.stream.source != evidence.put.stream.source
        or spot.canonical_symbol != "SPX"
        or rate.canonical_symbol != "USD"
        or rate.convention != RATE_CONVENTION
        or rate.value < 0
        or as_of_utc - evidence.rate.event_time_utc > _MAX_RATE_AGE_NS
        or call.bid <= 0
        or call.ask < call.bid
        or put.bid <= 0
        or put.ask < put.bid
    ):
        raise PlanEvidenceRefusal("evidence-contract-mismatch")

    tick_times = (
        evidence.call.event_time_utc,
        evidence.put.event_time_utc,
        evidence.spot.event_time_utc,
    )
    if max(tick_times) - min(tick_times) > _SECOND:
        raise PlanEvidenceRefusal("evidence-clock-mismatch")

    bars: list[Bar] = []
    if len(evidence.bars) != (as_of_utc - rth_start) // _BAR_NS or as_of_utc >= rth_end:
        raise PlanEvidenceRefusal("levels-unavailable")
    for index, item in enumerate(evidence.bars):
        bar = item.body
        expected_start = rth_start + index * _BAR_NS
        if (
            not isinstance(bar, Bar)
            or item.stream.canonical_symbol != "SPX"
            or item.stream != evidence.bars[0].stream
            or bar.start_time_utc != expected_start
            or bar.end_time_utc != expected_start + _BAR_NS
        ):
            raise PlanEvidenceRefusal("levels-unavailable")
        bars.append(bar)
    if not wilder_atr(true_ranges(bars), _ATR_PERIOD):
        raise PlanEvidenceRefusal("levels-unavailable")


def _build_spxw_plan_evidence_with_windows(
    *,
    reader: DuckDBHistoryReader,
    replay_engine: ReplayEngine,
    streams: SpxwPlanStreams,
    entitlements: EntitlementRegistry,
    sentinel_request_factory: SentinelRequestFactory,
    as_of_utc: int,
    right: Literal["call", "put"],
    purpose_policy: PurposePolicyExtension | None = None,
    strike: Decimal | None = None,
    replay_id_prefix: str = "replay:spxw-plan",
    feature_config: FeatureEngineConfig | None = None,
    clock: Callable[[], int] | None = None,
    _pre_replay_authorizer: Callable[[tuple[SourceInput, ...]], None] | None = None,
) -> tuple[PlanEvidence, tuple[PlanStreamWindow, ...]]:
    if right not in {"call", "put"}:
        raise PlanEvidenceRefusal("evidence-contract-mismatch")
    if strike is not None and (not isinstance(strike, Decimal) or strike <= 0):
        raise PlanEvidenceRefusal("evidence-contract-mismatch")

    found = resolve_spxw_zero_dte(replay_engine.registry, as_of_utc)
    if isinstance(found, str):
        raise PlanEvidenceRefusal(found)
    day, _expiry = found
    try:
        bounds = replay_engine.registry.rth_bounds_utc("SPX", day, as_of_utc)
    except RegistryError as error:
        raise PlanEvidenceRefusal("calendar-unavailable") from error
    if bounds is None:
        raise PlanEvidenceRefusal("calendar-unavailable")
    rth_start, rth_end = bounds

    resolved = _resolve_streams(
        streams,
        rth_start=rth_start,
        rth_end=rth_end,
        as_of_utc=as_of_utc,
    )

    _authorize_planned_sources(
        reader,
        resolved,
        entitlements=entitlements,
        purpose_policy=purpose_policy,
        as_of_utc=as_of_utc,
        pre_replay_authorizer=_pre_replay_authorizer,
    )

    fingerprints_before = {
        item.name: reader.manifest_fingerprint(
            "silver",
            item.spec.source,
            available_from_utc=item.available_from_utc,
            available_to_utc=as_of_utc,
            record_type=item.spec.record_type,
        )
        for item in resolved
    }

    replay_results_list: list[ReplayResult] = []
    for item in resolved:
        result = replay_engine.run_storage(
            reader,
            layer="silver",
            source=item.spec.source,
            record_type=item.spec.record_type,
            available_from_utc=item.available_from_utc,
            available_to_utc=as_of_utc,
            entitlement=entitlements,
            as_of_utc=as_of_utc,
            timestamp_contract=item.spec.timestamp_contract,
            sentinel_request_factory=sentinel_request_factory,
            replay_id=f"{replay_id_prefix}-{item.name}",
            event_time_gap_limit_ns=item.event_time_gap_limit_ns,
        )
        replay_results_list.append(result)
    replay_results = tuple(replay_results_list)

    fingerprints_after = {
        item.name: reader.manifest_fingerprint(
            "silver",
            item.spec.source,
            available_from_utc=item.available_from_utc,
            available_to_utc=as_of_utc,
            record_type=item.spec.record_type,
        )
        for item in resolved
    }
    if fingerprints_after != fingerprints_before or any(
        result.state.segment_manifest_sha256 != fingerprints_before[item.name]
        for item, result in zip(resolved, replay_results, strict=True)
    ):
        raise PlanEvidenceRefusal("evidence-superseded")

    expected_bars = (as_of_utc - rth_start) // _BAR_NS
    if as_of_utc >= rth_end or expected_bars < _ATR_PERIOD + 1:
        raise PlanEvidenceRefusal("levels-unavailable")

    min_retained = max(
        _MIN_RETAINED_OBSERVATIONS, expected_bars + _RETAINED_BAR_HEADROOM
    )
    if feature_config is None:
        config = FeatureEngineConfig(
            schema_version="1.0.0",
            feature_version="feature:1",
            primary_symbol="SPX",
            max_retained_observations_per_stream=min_retained,
            reseed_after_observations=min_retained,
            capabilities=(),
        )
    elif feature_config.max_retained_observations_per_stream < min_retained:
        config = feature_config.model_copy(
            update={"max_retained_observations_per_stream": min_retained}
        )
    else:
        config = feature_config

    highest_revisions = _highest_visible_revisions(replay_results, as_of_utc=as_of_utc)
    batch = admit(replay_results, bodies=None, as_of_utc=as_of_utc, config=config)
    original_records = _index_original_records(replay_results)

    call, put, spot, rate, bars = _select_observations(
        batch,
        streams=streams,
        day_iso=day.isoformat(),
        rth_start=rth_start,
        expected_bars=expected_bars,
        strike=strike,
    )

    selected_obs = (call, put, spot, rate, *bars)
    for obs in selected_obs:
        rev_key = (obs.stream.source, obs.stream.record_type, obs.record_id)
        highest_rev = highest_revisions.get(rev_key)
        if highest_rev is not None and obs.revision < highest_rev:
            raise PlanEvidenceRefusal("evidence-superseded")
    _reject_unprovably_irrelevant_bodyless(
        replay_results,
        selected_spot=spot,
        selected_rate=rate,
        streams=streams,
        as_of_utc=as_of_utc,
    )

    try:
        verified_obs = require_committed_provenance(selected_obs)
    except FeatureIntegrityError as error:
        raise PlanEvidenceRefusal("provenance-unverified") from error

    records_list: list[StorageRecord] = []
    for obs in verified_obs:
        key = (obs.stream.source, obs.stream.record_type, obs.record_id, obs.revision)
        original = original_records.get(key)
        if original is None:
            raise PlanEvidenceRefusal("provenance-unverified")
        records_list.append(original)

    evidence = PlanEvidence(
        right=right,
        call=call,
        put=put,
        spot=spot,
        rate=rate,
        bars=bars,
        records=tuple(records_list),
    )

    evidence_sources = evidence.sources()
    require_display_inputs(
        evidence_sources,
        entitlements,
        purpose_policy,
        as_of_utc,
        compute=True,
    )
    if _pre_replay_authorizer is not None:
        _pre_replay_authorizer(evidence_sources)

    now = server_now_ns() if clock is None else clock()
    if as_of_utc <= now:
        build_verified_plan_inputs(
            evidence, replay_engine.registry, as_of_utc, clock=clock
        )
    else:
        _validate_evidence_at_as_of(
            evidence,
            day_iso=day.isoformat(),
            rth_start=rth_start,
            rth_end=rth_end,
            as_of_utc=as_of_utc,
        )
    stream_windows = tuple(
        PlanStreamWindow(
            source=item.spec.source,
            record_type=item.spec.record_type,
            available_from_utc=item.available_from_utc,
            available_to_utc=as_of_utc,
            manifest_sha256=fingerprints_before[item.name],
        )
        for item in resolved
    )
    return evidence, stream_windows


def build_spxw_plan_evidence(
    *,
    reader: DuckDBHistoryReader,
    replay_engine: ReplayEngine,
    streams: SpxwPlanStreams,
    entitlements: EntitlementRegistry,
    sentinel_request_factory: SentinelRequestFactory,
    as_of_utc: int,
    right: Literal["call", "put"],
    purpose_policy: PurposePolicyExtension | None = None,
    strike: Decimal | None = None,
    replay_id_prefix: str = "replay:spxw-plan",
    feature_config: FeatureEngineConfig | None = None,
    clock: Callable[[], int] | None = None,
    _pre_replay_authorizer: Callable[[tuple[SourceInput, ...]], None] | None = None,
) -> PlanEvidence:
    """Read, replay, admit, and bind committed Silver records into ``PlanEvidence``.

    Checks purpose authorization before replay, snapshots all four stream
    manifest fingerprints before and after the combined read, checks replay
    dispositions for superseding revisions before relying on the bounded
    admission log, deterministically selects active observations without silent
    fallback, and reuses the exact original ``StorageRecord`` instances in
    ``PlanEvidence.observations()`` order.
    """
    evidence, _windows = _build_spxw_plan_evidence_with_windows(
        reader=reader,
        replay_engine=replay_engine,
        streams=streams,
        entitlements=entitlements,
        sentinel_request_factory=sentinel_request_factory,
        as_of_utc=as_of_utc,
        right=right,
        purpose_policy=purpose_policy,
        strike=strike,
        replay_id_prefix=replay_id_prefix,
        feature_config=feature_config,
        clock=clock,
        _pre_replay_authorizer=_pre_replay_authorizer,
    )
    return evidence


def publish_spxw_plan_evidence(
    store: BridgeStore,
    *,
    reader: DuckDBHistoryReader,
    replay_engine: ReplayEngine,
    streams: SpxwPlanStreams,
    sentinel_request_factory: SentinelRequestFactory,
    as_of_utc: int,
    right: Literal["call", "put"],
    entitlements: EntitlementRegistry | None = None,
    purpose_policy: PurposePolicyExtension | None = None,
    strike: Decimal | None = None,
    replay_id_prefix: str = "replay:spxw-plan",
    feature_config: FeatureEngineConfig | None = None,
) -> PlanEvidence:
    """Refresh ``store`` from committed Silver storage with selective invalidation.

    Validates the single effective cutoff before allocating a refresh ID or
    touching publication/suppression state. Does not modify ``store`` sentinel
    state. On failure, suppresses an already-published plan only when the
    store's authoritative permissions at current server time fail or the served
    plan's own committed records/segments are corrected or corrupted.
    """
    effective_as_of = _validate_effective_cutoff(as_of_utc, now=store.now_ns())
    refresh_id = store.begin_plan_refresh()
    effective_entitlements = (
        entitlements if entitlements is not None else store.entitlements
    )
    if effective_entitlements is None:
        store.invalidate_plan_on_failure(
            "purpose-unauthorized",
            refresh_id=refresh_id,
            as_of_utc=effective_as_of,
        )
        raise PermissionError("use refused: entitlement-missing")
    effective_policy = (
        purpose_policy if purpose_policy is not None else store.purpose_policy
    )
    try:
        evidence, stream_windows = _build_spxw_plan_evidence_with_windows(
            reader=reader,
            replay_engine=replay_engine,
            streams=streams,
            entitlements=effective_entitlements,
            purpose_policy=effective_policy,
            sentinel_request_factory=sentinel_request_factory,
            as_of_utc=effective_as_of,
            right=right,
            strike=strike,
            replay_id_prefix=replay_id_prefix,
            feature_config=feature_config,
            clock=store.now_ns if store.clock is not None else None,
            _pre_replay_authorizer=lambda sources: store.require_plan_authorization(
                sources
            ),
        )
    except (PermissionError, StorageEntitlementError):
        store.invalidate_plan_on_failure(
            "purpose-unauthorized",
            refresh_id=refresh_id,
            as_of_utc=effective_as_of,
        )
        raise
    except (StorageReadError, FeatureIntegrityError):
        store.invalidate_plan_on_failure(
            "provenance-unverified",
            refresh_id=refresh_id,
            as_of_utc=effective_as_of,
        )
        raise
    except ReplayCheckpointError as error:
        message = str(error)
        if "manifest changed" in message:
            reason = "evidence-superseded"
        elif "no records available" in message:
            reason = "evidence-not-yet-available"
        else:
            reason = "provenance-unverified"
        store.invalidate_plan_on_failure(
            reason,
            refresh_id=refresh_id,
            as_of_utc=effective_as_of,
        )
        raise
    except PlanEvidenceRefusal as error:
        store.invalidate_plan_on_failure(
            str(error),
            refresh_id=refresh_id,
            as_of_utc=effective_as_of,
        )
        raise
    store.set_plan_evidence(
        evidence,
        refresh_id=refresh_id,
        as_of_utc=effective_as_of,
        reader=reader,
        stream_windows=stream_windows,
    )
    return evidence


@dataclass(frozen=True)
class SpxwViewBundle:
    """Coherent SPX frame, SPXW call/put ladder, and plan evidence from one batch."""

    frame: SpxStateFrame
    frame_sources: tuple[SourceInput, ...]
    ladder: LadderRequest
    ladder_sources: tuple[SourceInput, ...]
    evidence: PlanEvidence
    stream_windows: tuple[PlanStreamWindow, ...]
    as_of_utc: int


def build_spxw_view_bundle(
    *,
    reader: DuckDBHistoryReader,
    replay_engine: ReplayEngine,
    streams: SpxwPlanStreams,
    entitlements: EntitlementRegistry,
    sentinel_request_factory: SentinelRequestFactory,
    as_of_utc: int,
    right: Literal["call", "put"],
    purpose_policy: PurposePolicyExtension | None = None,
    strike: Decimal | None = None,
    replay_id_prefix: str = "replay:spxw-bundle",
    feature_config: FeatureEngineConfig | None = None,
    clock: Callable[[], int] | None = None,
    _pre_replay_authorizer: Callable[[tuple[SourceInput, ...]], None] | None = None,
) -> SpxwViewBundle:
    """Derive SPX frame, verified call/put ladder, and plan from one batch."""
    evidence, stream_windows = _build_spxw_plan_evidence_with_windows(
        reader=reader,
        replay_engine=replay_engine,
        streams=streams,
        entitlements=entitlements,
        sentinel_request_factory=sentinel_request_factory,
        as_of_utc=as_of_utc,
        right=right,
        purpose_policy=purpose_policy,
        strike=strike,
        replay_id_prefix=replay_id_prefix,
        feature_config=feature_config,
        clock=clock,
        _pre_replay_authorizer=_pre_replay_authorizer,
    )
    verified = build_verified_plan_inputs(
        evidence,
        replay_engine.registry,
        as_of_utc,
        clock=clock,
    )
    frame, frame_sources = derive_spx_state_from_evidence(
        evidence,
        verified,
        registry=replay_engine.registry,
        as_of_utc=as_of_utc,
        sentinel="GREEN",
    )
    ladder, ladder_sources = derive_spxw_ladder_from_evidence(
        evidence,
        verified,
        as_of_utc=as_of_utc,
        sentinel="GREEN",
    )
    return SpxwViewBundle(
        frame=frame,
        frame_sources=frame_sources,
        ladder=ladder,
        ladder_sources=ladder_sources,
        evidence=evidence,
        stream_windows=stream_windows,
        as_of_utc=as_of_utc,
    )


def publish_spxw_view_bundle(
    store: BridgeStore,
    *,
    reader: DuckDBHistoryReader,
    replay_engine: ReplayEngine,
    streams: SpxwPlanStreams,
    sentinel_request_factory: SentinelRequestFactory,
    as_of_utc: int,
    right: Literal["call", "put"],
    entitlements: EntitlementRegistry | None = None,
    purpose_policy: PurposePolicyExtension | None = None,
    strike: Decimal | None = None,
    replay_id_prefix: str = "replay:spxw-bundle",
    feature_config: FeatureEngineConfig | None = None,
) -> SpxwViewBundle:
    """Build and atomically publish a single-batch view bundle into ``store``."""
    effective_as_of = _validate_effective_cutoff(as_of_utc, now=store.now_ns())
    refresh_id, expected_market_generation = store.begin_bundle_refresh()
    effective_entitlements = (
        entitlements if entitlements is not None else store.entitlements
    )
    if effective_entitlements is None:
        store.invalidate_plan_on_failure(
            "purpose-unauthorized",
            refresh_id=refresh_id,
            as_of_utc=effective_as_of,
        )
        raise PermissionError("use refused: entitlement-missing")
    effective_policy = (
        purpose_policy if purpose_policy is not None else store.purpose_policy
    )
    try:
        bundle = build_spxw_view_bundle(
            reader=reader,
            replay_engine=replay_engine,
            streams=streams,
            entitlements=effective_entitlements,
            purpose_policy=effective_policy,
            sentinel_request_factory=sentinel_request_factory,
            as_of_utc=effective_as_of,
            right=right,
            strike=strike,
            replay_id_prefix=replay_id_prefix,
            feature_config=feature_config,
            clock=store.now_ns if store.clock is not None else None,
            _pre_replay_authorizer=lambda sources: store.require_plan_authorization(
                sources
            ),
        )
    except (PermissionError, StorageEntitlementError):
        store.invalidate_plan_on_failure(
            "purpose-unauthorized",
            refresh_id=refresh_id,
            as_of_utc=effective_as_of,
        )
        raise
    except (StorageReadError, FeatureIntegrityError):
        store.invalidate_plan_on_failure(
            "provenance-unverified",
            refresh_id=refresh_id,
            as_of_utc=effective_as_of,
        )
        raise
    except ReplayCheckpointError as error:
        message = str(error)
        if "manifest changed" in message:
            reason = "evidence-superseded"
        elif "no records available" in message:
            reason = "evidence-not-yet-available"
        else:
            reason = "provenance-unverified"
        store.invalidate_plan_on_failure(
            reason,
            refresh_id=refresh_id,
            as_of_utc=effective_as_of,
        )
        raise
    except PlanEvidenceRefusal as error:
        store.invalidate_plan_on_failure(
            str(error),
            refresh_id=refresh_id,
            as_of_utc=effective_as_of,
        )
        raise
    store.publish_view_bundle(
        bundle.evidence,
        refresh_id=refresh_id,
        expected_market_generation=expected_market_generation,
        as_of_utc=effective_as_of,
        reader=reader,
        stream_windows=bundle.stream_windows,
        frame=bundle.frame,
        frame_sources=bundle.frame_sources,
        ladder=bundle.ladder,
        ladder_sources=bundle.ladder_sources,
    )
    return bundle
