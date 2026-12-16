"""Configuration and sanitized diagnostics for the local quote boundary."""

from __future__ import annotations

from pathlib import Path
from typing import Literal

from pydantic import Field, model_validator

from ceres_contracts.contracts import (
    CeresBaseModel,
    CodeVersion,
    ExactDecimal,
    NanosecondTimestamp,
)
from ceres_sentinel.models import SentinelGate, SentinelThresholds

INDEX_CODES = {
    "US..SPX": "SPX",
    "US..VIX": "VIX",
    "US..VIX9D": "VIX9D",
    "US..VIX1D": "VIX1D",
    "US..VIX3M": "VIX3M",
}


class FeedError(ValueError):
    """A local reason code; never a provider error body."""


class FeedConfig(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    host: Literal["127.0.0.1", "::1"]
    port: int = Field(strict=True, gt=0, le=65535)
    connect_timeout_seconds: int = Field(strict=True, gt=0, le=30)
    snapshot_requests_per_window: int = Field(strict=True, gt=0, le=60)
    snapshot_window_ns: int = Field(strict=True, ge=30_000_000_000)
    max_codes_per_request: int = Field(strict=True, gt=0, le=400)
    strikes_each_side: int = Field(strict=True, ge=0, le=99)
    strike_increment: ExactDecimal
    max_vendor_age_ns: int = Field(strict=True, gt=0, le=300_000_000_000)
    index_codes: tuple[str, ...]
    sentinel_thresholds: SentinelThresholds

    @model_validator(mode="after")
    def validate_ladder(self) -> FeedConfig:
        if (
            not self.strike_increment.is_finite()
            or self.strike_increment <= 0
            or not -3 <= self.strike_increment.adjusted() <= 3
        ):
            raise ValueError("strike increment must be positive")
        scaled = self.strike_increment * 1000
        if scaled != scaled.to_integral_value() or scaled > 1_000_000:
            raise ValueError("strike increment must fit the contract encoding")
        if len(set(self.index_codes)) != len(self.index_codes):
            raise ValueError("index codes must be unique")
        if not self.index_codes or any(
            code not in INDEX_CODES for code in self.index_codes
        ):
            raise ValueError("unsupported index code")
        if (2 * self.strikes_each_side + 1) * 2 + len(
            self.index_codes
        ) > self.max_codes_per_request:
            raise ValueError("configured ladder exceeds the request bound")
        return self


def load_config(path: Path | None = None) -> FeedConfig:
    """Read local configuration before any connection is created."""
    target = path or Path(__file__).with_name("data") / "defaults.json"
    return FeedConfig.model_validate_json(target.read_text(encoding="utf-8"))


class FeedDiagnostics(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    source: Literal["moomoo"] = "moomoo"
    correlation_id: str = Field(min_length=1)
    code_version: CodeVersion
    received_time_utc: NanosecondTimestamp | None
    available_time_utc: NanosecondTimestamp
    connection_state: Literal["connected", "disconnected", "unknown"]
    requested_count: int = Field(strict=True, ge=0)
    snapshot_attempt_count: int = Field(strict=True, ge=0)
    matched_count: int = Field(strict=True, ge=0)
    recent_vendor_update_count: int = Field(strict=True, ge=0)
    stale_vendor_update_count: int = Field(strict=True, ge=0)
    malformed_count: int = Field(strict=True, ge=0)
    missing_quote_count: int = Field(strict=True, ge=0)
    missing_record_count: int = Field(strict=True, ge=0)
    reason_codes: tuple[str, ...]
    storage_allowed: bool
    display_allowed: bool
    vendor_clock_origin: Literal["unknown"] = "unknown"
    vendor_recency_verified: Literal[False] = False
    event_time_utc: None = None
    provider_time_utc: None = None
    bid_time_utc: None = None
    ask_time_utc: None = None
    market_event: None = None
    strict_replay_eligible: Literal[False] = False
    canonical_admission: Literal["blocked"] = "blocked"
    sentinel_gate: SentinelGate

    @model_validator(mode="after")
    def validate_suppression(self) -> FeedDiagnostics:
        if (
            self.received_time_utc is not None
            and self.available_time_utc < self.received_time_utc
        ):
            raise ValueError("availability cannot precede receipt")
        if self.sentinel_gate.analysis_permitted:
            raise ValueError("unknown canonical timestamps cannot admit analysis")
        return self
