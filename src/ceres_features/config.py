"""Stream capability configuration and validity budgeting."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import Field, model_validator

from ceres_contracts.contracts import CeresBaseModel, FeatureVersion
from ceres_features.canonical import model_sha256
from ceres_features.models import StreamKey


class StreamCapability(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    stream: StreamKey
    declared_delay_ns: int = Field(default=0, strict=True, ge=0)
    contiguous_quote_feed: bool = False
    trade_feed_with_side: bool = False
    max_age_ns: int = Field(strict=True, gt=0)

    def __lt__(self, other: Any) -> bool:
        if not isinstance(other, StreamCapability):
            return NotImplemented
        return self.stream < other.stream


class FeatureEngineConfig(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    feature_version: FeatureVersion = "feature:1"
    primary_symbol: str = "SPX"
    max_retained_observations_per_stream: int = Field(strict=True, gt=0)
    reseed_after_observations: int = Field(strict=True, gt=0)
    capabilities: tuple[StreamCapability, ...] = ()

    @model_validator(mode="after")
    def validate_capabilities(self) -> FeatureEngineConfig:
        streams = [cap.stream for cap in self.capabilities]
        if streams != sorted(streams) or len(streams) != len(set(streams)):
            raise ValueError("capabilities must be sorted by StreamKey and unique")
        return self


def config_sha256(config: FeatureEngineConfig) -> str:
    """Compute sha256 checksum over the canonical serialization of the config."""
    return model_sha256(config)


def fresh_until(event_time_utc: int, capability: StreamCapability) -> int:
    """Call with the newest contributing observation of one stream."""
    return event_time_utc + capability.declared_delay_ns + capability.max_age_ns
