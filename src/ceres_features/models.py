"""Deterministic feature engine contracts and observation models."""

from __future__ import annotations

import datetime as dt
import hashlib
import re
from decimal import Decimal
from types import MappingProxyType
from typing import Any, Literal

from pydantic import (
    Field,
    SerializerFunctionWrapHandler,
    field_serializer,
    model_serializer,
    model_validator,
)

from ceres_contracts.contracts import (
    Bar,
    CeresBaseModel,
    EntitlementPolicy,
    ExactDecimal,
    FeatureVersion,
    NanosecondTimestamp,
    NonNegativeInteger,
    VersionedIdentifier,
)
from ceres_contracts.storage_contracts import Sha256Checksum
from ceres_replay.models import canonical_payload_bytes
from ceres_sentinel.models import SentinelStatus

FeatureStatus = Literal[
    "OK",
    "DEGRADED",
    "INSUFFICIENT_DATA",
    "UNSUPPORTED_INSTRUMENT",
    "SEQUENCE_GAP",
    "STALE_INPUT",
    "ARBITRAGE_VIOLATION",
    "OOD_ABSTAIN",
    "SENTINEL_ABSTAIN",
]

StreamRecordType = Literal[
    "index-level",
    "bar",
    "quote",
    "trade",
    "option-quote",
    "open-interest",
    "rate",
]

FEATURE_NAME_PATTERN = re.compile(r"^[a-z][a-z0-9_]*(\.[a-z0-9_]+)+$")
STREAM_REASON_CODES = (
    "BODY_MISSING",
    "CORRECTION_BEYOND_RETENTION",
    "CORRECTION_TARGET_NEVER_ADMITTED",
    "INGEST_GAP",
)


class FeatureIntegrityError(ValueError):
    """Raised when an admitted feature or stream invariant is violated."""


class StreamKey(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    source: str = Field(min_length=1)
    canonical_symbol: str = Field(min_length=1)
    record_type: StreamRecordType

    def __lt__(self, other: Any) -> bool:
        if not isinstance(other, StreamKey):
            return NotImplemented
        return (self.source, self.canonical_symbol, self.record_type) < (
            other.source,
            other.canonical_symbol,
            other.record_type,
        )


class IndexLevelObservation(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    record_id: VersionedIdentifier
    revision: int = Field(strict=True, ge=0)
    canonical_symbol: str = Field(min_length=1)
    level: ExactDecimal


class QuoteObservation(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    record_id: VersionedIdentifier
    revision: int = Field(strict=True, ge=0)
    canonical_symbol: str = Field(min_length=1)
    bid: ExactDecimal
    ask: ExactDecimal
    bid_size: ExactDecimal
    ask_size: ExactDecimal

    @model_validator(mode="after")
    def validate_sizes(self) -> QuoteObservation:
        if self.bid_size < 0 or self.ask_size < 0:
            raise ValueError("quote sizes cannot be negative")
        return self


class OptionQuoteObservation(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    record_id: VersionedIdentifier
    revision: int = Field(strict=True, ge=0)
    canonical_symbol: str = Field(min_length=1)
    option_right: Literal["call", "put"]
    strike: ExactDecimal
    expiration_date: str = Field(pattern=r"^\d{4}-\d{2}-\d{2}\z")
    bid: ExactDecimal
    ask: ExactDecimal
    bid_size: ExactDecimal
    ask_size: ExactDecimal
    session_volume: ExactDecimal | None = None

    @model_validator(mode="after")
    def validate_option_quote(self) -> OptionQuoteObservation:
        if self.strike <= 0:
            raise ValueError("strike must be positive")
        if self.bid_size < 0 or self.ask_size < 0:
            raise ValueError("sizes cannot be negative")
        if self.session_volume is not None and self.session_volume < 0:
            raise ValueError("session volume cannot be negative")
        try:
            dt.date.fromisoformat(self.expiration_date)
        except ValueError as exc:
            raise ValueError("invalid expiration date") from exc
        return self


class OpenInterestObservation(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    record_id: VersionedIdentifier
    revision: int = Field(strict=True, ge=0)
    canonical_symbol: str = Field(min_length=1)
    option_right: Literal["call", "put"]
    strike: ExactDecimal
    expiration_date: str = Field(pattern=r"^\d{4}-\d{2}-\d{2}\z")
    open_interest: ExactDecimal

    @model_validator(mode="after")
    def validate_open_interest(self) -> OpenInterestObservation:
        if self.strike <= 0:
            raise ValueError("strike must be positive")
        if self.open_interest < 0:
            raise ValueError("open interest cannot be negative")
        try:
            dt.date.fromisoformat(self.expiration_date)
        except ValueError as exc:
            raise ValueError("invalid expiration date") from exc
        return self


class RateObservation(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    record_id: VersionedIdentifier
    revision: int = Field(strict=True, ge=0)
    canonical_symbol: str = Field(min_length=1)
    rate_id: str = Field(min_length=1)
    value: ExactDecimal
    convention: str = Field(min_length=1)


BodyKey = tuple[str, str, str, int]

BodyProvenance = Literal["committed-storage", "caller-supplied-unverified"]

ObservationBody = (
    Bar
    | IndexLevelObservation
    | QuoteObservation
    | OptionQuoteObservation
    | OpenInterestObservation
    | RateObservation
)


class AdmittedObservation(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    stream: StreamKey
    slot: int = Field(strict=True, ge=0)
    record_id: VersionedIdentifier
    revision: int = Field(strict=True, ge=0)
    sequence_number: int = Field(strict=True, ge=0)
    event_time_utc: NanosecondTimestamp
    available_time_utc: NanosecondTimestamp
    correlation_id: str = Field(min_length=1)
    entitlement_policy: EntitlementPolicy
    snapshot_id: VersionedIdentifier
    classifications: tuple[str, ...] = Field(min_length=1)
    certainty_multiplier: ExactDecimal
    analysis_permitted: bool = Field(strict=True)
    sentinel_status: SentinelStatus
    ingest_gap: bool = Field(strict=True)
    body: ObservationBody
    body_provenance: BodyProvenance = "caller-supplied-unverified"

    @model_validator(mode="after")
    def validate_admitted_observation(self) -> AdmittedObservation:
        if "accepted" not in self.classifications:
            raise ValueError("admitted observation requires accepted classification")
        if self.event_time_utc > self.available_time_utc:
            raise ValueError("event time cannot follow available time")
        if not (Decimal("0") <= self.certainty_multiplier <= Decimal("1")):
            raise ValueError("certainty multiplier must be in range [0, 1]")
        return self

    @model_serializer(mode="wrap")
    def serialize_admitted_observation(
        self,
        handler: SerializerFunctionWrapHandler,
    ) -> dict[str, object]:
        """Omit default unverified provenance to preserve historical checkpoint hashes.

        Observations with ``body_provenance == "committed-storage"`` keep the field on
        the wire so sealed checkpoints preserve verified provenance across restarts.
        """
        data = handler(self)
        if self.body_provenance == "caller-supplied-unverified" and isinstance(
            data, dict
        ):
            rendered = dict(data)
            rendered.pop("body_provenance", None)
            return rendered
        return data


class StreamWatermark(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    stream: StreamKey
    last_available_time_utc: NanosecondTimestamp | None = None
    last_sequence_number: int | None = Field(default=None, strict=True, ge=0)
    observation_count: int = Field(strict=True, ge=0)
    log_revision: int = Field(strict=True, ge=0)
    degraded_reasons: tuple[str, ...]
    missing_body_count: int = Field(strict=True, ge=0)
    dropped_correction_count: int = Field(strict=True, ge=0)
    dropped_unadmitted_correction_count: int = Field(strict=True, ge=0)

    @model_validator(mode="after")
    def validate_stream_watermark(self) -> StreamWatermark:
        if self.degraded_reasons != tuple(sorted(set(self.degraded_reasons))):
            raise ValueError("degraded reasons must be sorted and unique")
        for reason in self.degraded_reasons:
            if reason not in STREAM_REASON_CODES:
                raise ValueError(f"unknown degraded reason: {reason}")
        has_body_missing = "BODY_MISSING" in self.degraded_reasons
        if has_body_missing != (self.missing_body_count > 0):
            raise ValueError("BODY_MISSING must match missing_body_count > 0")
        has_avail = self.last_available_time_utc is not None
        has_seq = self.last_sequence_number is not None
        has_obs = self.observation_count > 0
        if not (has_avail == has_seq == has_obs):
            raise ValueError(
                "last_available_time_utc, last_sequence_number, and positive "
                "observation_count must be consistent"
            )
        return self


class FeatureWatermark(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    as_of_utc: NanosecondTimestamp
    source_watermarks: dict[str, NonNegativeInteger]
    streams: tuple[StreamWatermark, ...]

    @model_validator(mode="after")
    def validate_feature_watermark(self) -> FeatureWatermark:
        for source, mark in self.source_watermarks.items():
            if mark > self.as_of_utc:
                raise ValueError(
                    f"source watermark for {source} cannot exceed as_of_utc"
                )
        stream_keys = [s.stream for s in self.streams]
        if stream_keys != sorted(stream_keys) or len(stream_keys) != len(
            set(stream_keys)
        ):
            raise ValueError("streams must be sorted by StreamKey and unique")
        for s in self.streams:
            if (
                s.last_available_time_utc is not None
                and s.last_available_time_utc > self.as_of_utc
            ):
                raise ValueError(
                    "stream last_available_time_utc cannot exceed as_of_utc"
                )
        object.__setattr__(
            self,
            "source_watermarks",
            MappingProxyType(dict(self.source_watermarks)),
        )
        return self

    @field_serializer("source_watermarks")
    def serialize_source_watermarks(
        self,
        value: MappingProxyType[str, int],
    ) -> dict[str, int]:
        return dict(value)


class FeatureValue(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    name: str = Field(pattern=r"^[a-z][a-z0-9_]*(\.[a-z0-9_]+)+\z")
    status: FeatureStatus
    value: ExactDecimal | None
    reason_codes: tuple[str, ...] = ()
    newest_input_event_time_utc: NanosecondTimestamp | None = None
    input_watermark_utc: NanosecondTimestamp | None = None
    fresh_until_utc: NanosecondTimestamp | None = None
    inputs_sha256: Sha256Checksum | None = None

    @model_validator(mode="after")
    def validate_feature_value(self) -> FeatureValue:
        if not FEATURE_NAME_PATTERN.fullmatch(self.name):
            raise ValueError(f"feature name {self.name!r} is invalid")
        if self.status == "OK":
            if self.value is None:
                raise ValueError("status OK requires a numeric value")
        elif self.status == "DEGRADED":
            if not self.reason_codes:
                raise ValueError("status DEGRADED requires reason codes")
        else:
            if self.value is not None or not self.reason_codes:
                raise ValueError(
                    f"status {self.status} requires value=None and non-empty reasons"
                )
        if self.value is not None and self.fresh_until_utc is None:
            raise ValueError("valued feature requires fresh_until_utc")
        if self.value is not None and self.value == 0:
            object.__setattr__(self, "value", Decimal("0"))
        return self


class MarketStateBody(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    feature_version: FeatureVersion
    config_sha256: Sha256Checksum
    as_of_utc: NanosecondTimestamp
    primary_symbol: str = Field(min_length=1)
    session: Literal[
        "rth",
        "gth",
        "curb",
        "overnight",
        "globex",
        "maintenance",
        "midday-halt",
        "closed",
        "unknown",
    ]
    watermark: FeatureWatermark
    sentinel_status: SentinelStatus
    tradability: Literal["active", "degraded", "abstain"]
    abstain_reasons: tuple[str, ...]
    features: tuple[FeatureValue, ...]
    valid_until_utc: NanosecondTimestamp
    registry_revisions: tuple[str, ...]
    inputs_sha256: Sha256Checksum

    @model_validator(mode="after")
    def validate_market_state_body(self) -> MarketStateBody:
        feature_names = [f.name for f in self.features]
        if feature_names != sorted(feature_names) or len(feature_names) != len(
            set(feature_names)
        ):
            raise ValueError("features must be sorted by name and unique")
        revs = list(self.registry_revisions)
        if revs != sorted(revs) or len(revs) != len(set(revs)):
            raise ValueError("registry revisions must be sorted and unique")
        if self.watermark.as_of_utc != self.as_of_utc:
            raise ValueError("watermark as_of_utc must match state as_of_utc")
        valued_fresh = [
            f.fresh_until_utc
            for f in self.features
            if f.value is not None and f.fresh_until_utc is not None
        ]
        for fresh_until in valued_fresh:
            if fresh_until < self.as_of_utc:
                raise ValueError(
                    "valued feature fresh_until_utc cannot precede as_of_utc"
                )
        expected_valid_until = min(valued_fresh) if valued_fresh else self.as_of_utc
        if self.valid_until_utc != expected_valid_until:
            raise ValueError(
                f"valid_until_utc ({self.valid_until_utc}) must equal "
                f"min fresh_until of valued features ({expected_valid_until})"
            )
        return self


class MarketState(MarketStateBody):
    state_id: VersionedIdentifier
    state_sha256: Sha256Checksum

    @model_validator(mode="after")
    def validate_market_state(self) -> MarketState:
        body_dict = self.model_dump(
            mode="json",
            exclude={"state_id", "state_sha256"},
        )
        expected_sha256 = hashlib.sha256(canonical_payload_bytes(body_dict)).hexdigest()
        if self.state_sha256 != expected_sha256:
            raise ValueError(
                f"state_sha256 {self.state_sha256} does not match "
                f"computed {expected_sha256}"
            )
        expected_state_id = f"market-state:{expected_sha256}"
        if self.state_id != expected_state_id:
            raise ValueError(
                f"state_id {self.state_id} does not match computed {expected_state_id}"
            )
        return self


def build_market_state(**body_fields: Any) -> MarketState:
    """Build and compute checksum and identifier for an immutable MarketState."""
    validated_body = MarketStateBody(**body_fields)
    body_dict = validated_body.model_dump(mode="json")
    state_sha256 = hashlib.sha256(canonical_payload_bytes(body_dict)).hexdigest()
    state_id = f"market-state:{state_sha256}"
    return MarketState(
        **body_fields,
        state_id=state_id,
        state_sha256=state_sha256,
    )


class StabilizationReport(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    as_of_utc: NanosecondTimestamp
    node_execution_count: int = Field(strict=True, ge=0)
    cutoff_skipped_count: int = Field(strict=True, ge=0)
    evaluated_nodes: tuple[str, ...]
