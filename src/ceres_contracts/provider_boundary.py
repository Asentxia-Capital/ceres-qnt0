"""Pure-data, synthetic-only provider adapter boundary."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Annotated, Literal

from pydantic import Field, TypeAdapter, model_validator

from .contracts import (
    CeresBaseModel,
    MarketEvent,
    NanosecondTimestamp,
    VersionedIdentifier,
    absolute_end_json_schema,
)
from .provider_governance import ProviderEntitlement, ProviderTimestampContract

SyntheticSourceSymbol = Annotated[
    str,
    Field(pattern=r"^SPXW-SYNTHETIC-[A-Za-z0-9._-]+\z"),
    absolute_end_json_schema(r"^SPXW-SYNTHETIC-[A-Za-z0-9._-]+\z"),
]
SYNTHETIC_ENTITLEMENT_POLICY = "entitlement:ibkr-synthetic-fixture"
MAX_STALE_AFTER_NS = 60_000_000_000
ProviderAdapterReasonCode = Literal[
    "entitlement-storage-not-allowed",
    "timestamp-contract-not-effective",
    "event-time-after-provider-time",
    "event-after-receipt",
    "provider-time-after-receipt",
    "receipt-after-as-of",
    "provider-disconnected",
    "heartbeat-after-as-of",
    "heartbeat-stale",
    "provider-stale",
    "source-quality-red",
    "source-quality-unknown",
]


class SyntheticIbkrOptionQuote(CeresBaseModel):
    fixture_only: Literal[True] = True
    source: Literal["ibkr"] = "ibkr"
    record_type: Literal["synthetic-option-quote"] = "synthetic-option-quote"
    event_id: VersionedIdentifier
    correlation_id: str = Field(min_length=1)
    source_symbol: SyntheticSourceSymbol
    canonical_symbol: Literal["SPXW"] = "SPXW"
    fixture_event_time_utc: NanosecondTimestamp
    fixture_provider_time_utc: NanosecondTimestamp
    last_heartbeat_time_utc: NanosecondTimestamp
    sequence_number: int = Field(strict=True, ge=0)
    stale_after_ns: int = Field(strict=True, gt=0, le=MAX_STALE_AFTER_NS)
    connection_state: Literal["connected", "disconnected"]
    quality_state: Literal["green", "amber", "red", "unknown"]


class ProviderAdapterResult(CeresBaseModel):
    market_event: MarketEvent | None
    quality_state: Literal["green", "amber", "red", "unknown"]
    strict_replay_eligible: Literal[False] = False
    reason_codes: tuple[ProviderAdapterReasonCode, ...] = ()

    @model_validator(mode="after")
    def validate_result(self) -> ProviderAdapterResult:
        if self.market_event is None:
            if not self.reason_codes:
                raise ValueError("suppressed results require reason_codes")
            if self.quality_state not in {"red", "unknown"}:
                raise ValueError("suppressed results must be red or unknown")
            return self
        if self.market_event.source != "ibkr":
            raise ValueError("adapter results can publish only ibkr source events")
        if self.reason_codes:
            raise ValueError("published adapter results cannot carry reason_codes")
        if self.quality_state != self.market_event.quality_state:
            raise ValueError("result quality must match the market event")
        if self.quality_state in {"red", "unknown"}:
            raise ValueError("red or unknown adapter results cannot publish events")
        return self


@dataclass(frozen=True)
class IbkrSyntheticReadOnlyAdapter:
    """Normalize approved synthetic fixtures without transport or credentials."""

    entitlement: ProviderEntitlement
    timestamp_contract: ProviderTimestampContract

    def __post_init__(self) -> None:
        if not isinstance(self.entitlement, ProviderEntitlement):
            raise TypeError("entitlement must be a validated ProviderEntitlement")
        if not isinstance(self.timestamp_contract, ProviderTimestampContract):
            raise TypeError(
                "timestamp_contract must be a validated ProviderTimestampContract"
            )
        object.__setattr__(
            self,
            "entitlement",
            ProviderEntitlement.model_validate(self.entitlement.model_dump()),
        )
        object.__setattr__(
            self,
            "timestamp_contract",
            ProviderTimestampContract.model_validate(
                self.timestamp_contract.model_dump()
            ),
        )
        if self.entitlement.source != "ibkr":
            raise ValueError("adapter requires the ibkr entitlement")
        if self.entitlement.entitlement_policy != SYNTHETIC_ENTITLEMENT_POLICY:
            raise ValueError("adapter requires the synthetic IBKR entitlement policy")
        if self.entitlement.tier != "synthetic-fixture-only":
            raise ValueError("adapter requires a synthetic-fixture-only entitlement")
        if self.entitlement.data_classification != "normalized":
            raise ValueError("adapter entitlement must use normalized fixtures")
        if self.entitlement.delivery_mode != "offline":
            raise ValueError("adapter permits offline synthetic fixtures only")
        if self.entitlement.storage_right != "allowed":
            raise ValueError("adapter requires allowed synthetic storage")
        if any(
            right != "denied"
            for right in (
                self.entitlement.display_right,
                self.entitlement.retention_right,
                self.entitlement.redistribution_right,
                self.entitlement.provider_payload_right,
            )
        ):
            raise ValueError("adapter requires denied display and retention rights")
        if self.timestamp_contract.source != "ibkr":
            raise ValueError("adapter requires the ibkr timestamp contract")
        if self.timestamp_contract.record_type != "synthetic-option-quote":
            raise ValueError("adapter requires a synthetic-option-quote contract")
        if self.timestamp_contract.strict_replay_eligible:
            raise ValueError("synthetic IBKR fixtures cannot enable strict replay")
        mappings = {
            mapping.canonical_field: mapping
            for mapping in self.timestamp_contract.mappings
        }
        expected_sources = {
            "event_time_utc": "fixture_event_time_utc",
            "provider_time_utc": "fixture_provider_time_utc",
        }
        for canonical_field, source_field in expected_sources.items():
            mapping = mappings[canonical_field]
            if (
                mapping.mapping_kind != "source-field"
                or mapping.source_field != source_field
            ):
                raise ValueError(
                    f"{canonical_field} must map the synthetic fixture envelope"
                )
        for canonical_field in ("received_time_utc", "available_time_utc"):
            if mappings[canonical_field].mapping_kind != "system-receipt":
                raise ValueError(
                    f"{canonical_field} must use the synthetic receipt boundary"
                )

    def adapt(
        self,
        record: SyntheticIbkrOptionQuote,
        *,
        received_time_utc: NanosecondTimestamp,
        as_of_utc: NanosecondTimestamp,
    ) -> ProviderAdapterResult:
        timestamp_adapter = TypeAdapter(NanosecondTimestamp)
        received_time_utc = timestamp_adapter.validate_python(received_time_utc)
        as_of_utc = timestamp_adapter.validate_python(as_of_utc)
        if not isinstance(record, SyntheticIbkrOptionQuote):
            raise TypeError("record must be a validated SyntheticIbkrOptionQuote")
        record = SyntheticIbkrOptionQuote.model_validate(record.model_dump())
        if not self.entitlement.allows_storage(as_of_utc):
            return self._suppressed("entitlement-storage-not-allowed")
        if not (
            self.timestamp_contract.reviewed_at_utc
            <= as_of_utc
            < self.timestamp_contract.expires_at_utc
        ):
            return self._suppressed("timestamp-contract-not-effective")
        if record.fixture_event_time_utc > record.fixture_provider_time_utc:
            return self._suppressed("event-time-after-provider-time")
        if received_time_utc < record.fixture_event_time_utc:
            return self._suppressed("event-after-receipt")
        if received_time_utc < record.fixture_provider_time_utc:
            return self._suppressed("provider-time-after-receipt")
        if as_of_utc < received_time_utc:
            return self._suppressed("receipt-after-as-of")
        if record.connection_state == "disconnected":
            return self._suppressed("provider-disconnected")
        if record.last_heartbeat_time_utc > as_of_utc:
            return self._suppressed("heartbeat-after-as-of")
        if as_of_utc - record.last_heartbeat_time_utc > record.stale_after_ns:
            return self._suppressed("heartbeat-stale")
        latest_quote_time = max(
            record.fixture_event_time_utc,
            record.fixture_provider_time_utc,
        )
        if as_of_utc - latest_quote_time > record.stale_after_ns:
            return self._suppressed("provider-stale")
        if record.quality_state in {"red", "unknown"}:
            return self._suppressed(f"source-quality-{record.quality_state}")

        event = MarketEvent(
            schema_version="1.0.0",
            event_id=record.event_id,
            correlation_id=record.correlation_id,
            event_type="quote",
            source="ibkr",
            source_symbol=record.source_symbol,
            canonical_symbol=record.canonical_symbol,
            event_time_utc=record.fixture_event_time_utc,
            provider_time_utc=record.fixture_provider_time_utc,
            received_time_utc=received_time_utc,
            available_time_utc=received_time_utc,
            sequence_number=record.sequence_number,
            quality_state=record.quality_state,
            entitlement_policy=self.entitlement.entitlement_policy,
            raw_payload_ref=None,
        )
        return ProviderAdapterResult(
            schema_version="1.0.0",
            market_event=event,
            quality_state=event.quality_state,
            strict_replay_eligible=False,
        )

    @staticmethod
    def _suppressed(
        reason_code: ProviderAdapterReasonCode,
    ) -> ProviderAdapterResult:
        return ProviderAdapterResult(
            schema_version="1.0.0",
            market_event=None,
            quality_state="red",
            strict_replay_eligible=False,
            reason_codes=(reason_code,),
        )


PROVIDER_ADAPTER_MODELS = (
    SyntheticIbkrOptionQuote,
    ProviderAdapterResult,
)
