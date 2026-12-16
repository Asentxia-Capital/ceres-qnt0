"""Local configuration and the direction-evidence records."""

from __future__ import annotations

from pathlib import Path
from typing import Literal

from pydantic import Field, model_validator

from ceres_contracts.contracts import (
    CeresBaseModel,
    ExactDecimal,
    NanosecondTimestamp,
)

_OFFICIAL_ORIGIN = "https://api.unusualwhales.com"
_FLOW_ALERTS_PATH = "/api/option-trades/flow-alerts"
_VERIFIED_CAP = 3


class FlowConfig(CeresBaseModel):
    """Operating limits. The committed file keeps the read disabled."""

    schema_version: Literal["1.0.0"] = "1.0.0"
    enabled: bool = False
    source: Literal["unusual-whales"] = "unusual-whales"
    base_url: Literal["https://api.unusualwhales.com"] = _OFFICIAL_ORIGIN
    flow_alerts_path: Literal["/api/option-trades/flow-alerts"] = _FLOW_ALERTS_PATH
    max_in_flight: int = Field(strict=True, ge=1, le=_VERIFIED_CAP)
    max_requests_per_run: int = Field(strict=True, ge=1, le=_VERIFIED_CAP)
    daily_request_cap: Literal[None] = None
    response_limit: int = Field(strict=True, ge=1, le=200)
    timeout_seconds: int = Field(strict=True, ge=1, le=30)
    max_response_bytes: int = Field(strict=True, ge=1, le=1_048_576)
    history_max_window_ns: int | None = Field(default=None, strict=True, gt=0)
    api_key_env: str = Field(pattern=r"^[A-Z][A-Z0-9_]{0,63}\z", min_length=1)
    tickers: tuple[str, ...]
    websocket_enabled: Literal[False] = False

    @model_validator(mode="after")
    def validate_tickers(self) -> FlowConfig:
        if not self.tickers or len(set(self.tickers)) != len(self.tickers):
            raise ValueError("tickers must be unique")
        for ticker in self.tickers:
            if not ticker.isascii() or not ticker.isalpha() or not ticker.isupper():
                raise ValueError("ticker must be uppercase letters")
            if not 1 <= len(ticker) <= 6:
                raise ValueError("ticker length is out of range")
        return self


def load_config(path: Path | None = None) -> FlowConfig:
    """Read the package defaults, or an explicit JSON file."""
    target = path or Path(__file__).resolve().parent / "data" / "defaults.json"
    return FlowConfig.model_validate_json(target.read_text(encoding="utf-8"))


class AlertTag(CeresBaseModel):
    """One fill-side tag. It is evidence and cannot veto."""

    schema_version: Literal["1.0.0"] = "1.0.0"
    alert_id: str = Field(pattern=r"^[A-Za-z0-9_-]{1,80}\z")
    ticker: str = Field(pattern=r"^[A-Z]{1,6}\z")
    option_chain: str = Field(pattern=r"^[A-Za-z0-9_-]{1,64}\z")
    right: Literal["call", "put"]
    vendor_time_utc: NanosecondTimestamp
    ask_side_premium: ExactDecimal
    bid_side_premium: ExactDecimal
    multileg: bool
    sign: Literal[-1, 0, 1]
    label: Literal["call-ask", "call-bid", "put-ask", "put-bid", "unclassified"]
    fill_side: Literal["ask", "bid", "unclassified"]
    evidence_only: Literal[True] = True
    veto: Literal[False] = False
    open_close: Literal["not-inferred"] = "not-inferred"
    dealer_intent: Literal["not-inferred"] = "not-inferred"


class DirectionScore(CeresBaseModel):
    """Aggregate fill-side evidence for one injected `as_of_utc`."""

    schema_version: Literal["1.0.0"] = "1.0.0"
    as_of_utc: NanosecondTimestamp
    direction: Literal[
        "bullish-tagged",
        "bearish-tagged",
        "mixed",
        "unclassified",
        "insufficient",
    ]
    bullish_count: int = Field(strict=True, ge=0)
    bearish_count: int = Field(strict=True, ge=0)
    unclassified_count: int = Field(strict=True, ge=0)
    excluded_after_as_of_count: int = Field(strict=True, ge=0)
    excluded_ticker_count: int = Field(strict=True, ge=0)
    malformed_count: int = Field(strict=True, ge=0)
    net_sign: int = Field(strict=True)
    evidence_only: Literal[True] = True
    veto: Literal[False] = False
    open_close: Literal["not-inferred"] = "not-inferred"
    dealer_intent: Literal["not-inferred"] = "not-inferred"
    score_version: Literal["flow-direction:1"] = "flow-direction:1"
    input_sha256: str = Field(pattern=r"^[0-9a-f]{64}\z")

    @model_validator(mode="after")
    def validate_counts(self) -> DirectionScore:
        if self.net_sign != self.bullish_count - self.bearish_count:
            raise ValueError("net sign does not match the counts")
        if self.bullish_count == 0 and self.bearish_count == 0:
            expected = (
                "insufficient" if self.unclassified_count == 0 else "unclassified"
            )
        elif self.bearish_count == 0:
            expected = "bullish-tagged"
        elif self.bullish_count == 0:
            expected = "bearish-tagged"
        else:
            expected = "mixed"
        if self.direction != expected:
            raise ValueError("direction does not match the counts")
        return self
