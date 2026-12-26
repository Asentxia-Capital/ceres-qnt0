"""Explicitly typed exact-string v2 coherent read protocol models."""

from __future__ import annotations

import datetime as dt
import re
from dataclasses import dataclass
from decimal import Decimal
from typing import Annotated, Literal

from pydantic import (
    Field,
    PlainSerializer,
    PlainValidator,
    WithJsonSchema,
    field_validator,
    model_validator,
)

from ceres_contracts.contracts import (
    MAX_INT64,
    Bar,
    CeresBaseModel,
    CodeVersion,
    ExactDecimal,
    VersionedIdentifier,
    absolute_end_json_schema,
)
from ceres_contracts.storage_contracts import Sha256Checksum
from ceres_features.desk_structure import CommittedDeskStructure
from ceres_features.models import FeatureStatus, SentinelStatus, StreamKey
from ceres_features.ood import NoveltyDecision
from ceres_features.price_structure import SessionOHLC
from ceres_guardian.models import WatchdogAlert
from ceres_quant.models import (
    DividendAssumption,
    OptionRight,
    OptionStyle,
    QuantModelVersion,
    SettlementConvention,
)
from ceres_ranking.models import AdvisoryPlan, OptionContract, UnderlyingBand

from .models import (
    HealthResponse,
    PriceOrigin,
    SentinelName,
    SpxStateFrame,
    SpxwLadderResponse,
)
from .spx_stream import DeskVolatility

_DIGITS_RE = re.compile(r"^[0-9]+\Z")


def _parse_exact_ns_str(value: object) -> str:
    if type(value) is int:
        if value < 0 or value > MAX_INT64:
            raise ValueError("nanosecond timestamp outside int64 range")
        return str(value)
    if isinstance(value, str) and _DIGITS_RE.fullmatch(value) is not None:
        parsed = int(value)
        if parsed > MAX_INT64:
            raise ValueError("nanosecond timestamp outside int64 range")
        return str(parsed)
    raise ValueError("nanosecond timestamp must be strict int or exact digit string")


def _parse_exact_rev_str(value: object) -> str:
    if type(value) is int:
        if value < 0:
            raise ValueError("revision must be non-negative")
        return str(value)
    if isinstance(value, str) and _DIGITS_RE.fullmatch(value) is not None:
        return str(int(value))
    raise ValueError("revision must be strict non-negative int or exact digit string")


def _require_non_blank(value: str, label: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{label} must not be empty or whitespace")
    return value


ExactNanosecondStr = Annotated[
    str,
    PlainValidator(_parse_exact_ns_str),
    PlainSerializer(str, return_type=str),
    WithJsonSchema({"type": "string", "pattern": r"^[0-9]+(?![\s\S])"}),
]
ExactRevisionStr = Annotated[
    str,
    PlainValidator(_parse_exact_rev_str),
    PlainSerializer(str, return_type=str),
    WithJsonSchema({"type": "string", "pattern": r"^[0-9]+(?![\s\S])"}),
]


class WatchdogAlertV2(CeresBaseModel):
    """Exact-string v2 watchdog alert."""

    schema_version: Literal["2.0.0"] = "2.0.0"
    alert_id: VersionedIdentifier
    as_of_ts: ExactNanosecondStr
    code_version: CodeVersion
    state: Literal["LIVE", "STALE", "DEAD", "MONITORING_UNAVAILABLE"]
    process_state: Literal["live", "stale", "dead", "unavailable"]
    feed_state: Literal["live", "stale", "dead", "unavailable"]
    automated_monitoring_available: bool = Field(strict=True)
    owner_must_check_broker_directly: bool = Field(strict=True)
    side_effects: Literal["none"] = "none"
    read_only: Literal[True] = True
    order_placed: Literal[False] = False
    stop_modified: Literal[False] = False
    exit_claimed: Literal[False] = False
    detail: str = Field(min_length=1)

    @field_validator("detail")
    @classmethod
    def _check_detail(cls, value: str) -> str:
        return _require_non_blank(value, "detail")

    @classmethod
    def from_v1(cls, alert: WatchdogAlert) -> WatchdogAlertV2:
        return cls(
            alert_id=alert.alert_id,
            as_of_ts=alert.as_of_ts,
            code_version=alert.code_version,
            state=alert.state,
            process_state=alert.process_state,
            feed_state=alert.feed_state,
            automated_monitoring_available=alert.automated_monitoring_available,
            owner_must_check_broker_directly=alert.owner_must_check_broker_directly,
            detail=alert.detail,
        )


class HealthV2(CeresBaseModel):
    """Exact-string v2 health payload."""

    schema_version: Literal["2.0.0"] = "2.0.0"
    live: Literal[True] = True
    sentinel: SentinelName
    watchdog: WatchdogAlertV2

    @classmethod
    def from_v1(cls, health: HealthResponse) -> HealthV2:
        return cls(
            sentinel=health.sentinel,
            watchdog=WatchdogAlertV2.from_v1(health.watchdog),
        )


class SwingPivotV2(CeresBaseModel):
    schema_version: Literal["2.0.0"] = "2.0.0"
    side: Literal["high", "low"]
    pivot_index: int = Field(strict=True, ge=0)
    confirmed_index: int = Field(strict=True, ge=0)
    available_time_utc: ExactNanosecondStr
    value: ExactDecimal


class OhlcvBarV2(CeresBaseModel):
    """Exact-string v2 committed historical OHLCV bar."""

    schema_version: Literal["2.0.0"] = "2.0.0"
    bar_id: VersionedIdentifier
    start_time_utc: ExactNanosecondStr
    end_time_utc: ExactNanosecondStr
    available_time_utc: ExactNanosecondStr
    open: ExactDecimal
    high: ExactDecimal
    low: ExactDecimal
    close: ExactDecimal
    volume: ExactDecimal
    source: str = Field(min_length=1)

    @classmethod
    def from_bar(cls, bar: Bar) -> OhlcvBarV2:
        return cls(
            bar_id=bar.bar_id,
            start_time_utc=bar.start_time_utc,
            end_time_utc=bar.end_time_utc,
            available_time_utc=bar.available_time_utc,
            open=bar.open.value,
            high=bar.high.value,
            low=bar.low.value,
            close=bar.close.value,
            volume=bar.volume,
            source=bar.source,
        )


class SpxLevelsV2(CeresBaseModel):
    schema_version: Literal["2.0.0"] = "2.0.0"
    swings: tuple[SwingPivotV2, ...] = ()
    orb_high: ExactDecimal | None = None
    orb_low: ExactDecimal | None = None
    orb_width: ExactDecimal | None = None
    noise_upper: ExactDecimal | None = None
    noise_lower: ExactDecimal | None = None
    prior_day: SessionOHLC | None = None
    desk: CommittedDeskStructure | None = Field(
        default=None, exclude_if=lambda value: value is None
    )


class FeatureValueV2(CeresBaseModel):
    schema_version: Literal["2.0.0"] = "2.0.0"
    name: str = Field(min_length=1)
    status: FeatureStatus
    value: ExactDecimal | None = None
    reason_codes: tuple[str, ...] = ()
    newest_input_event_time_utc: ExactNanosecondStr | None = None
    input_watermark_utc: ExactNanosecondStr | None = None
    fresh_until_utc: ExactNanosecondStr | None = None
    inputs_sha256: Sha256Checksum | None = None


class FlowFeaturesV2(CeresBaseModel):
    schema_version: Literal["2.0.0"] = "2.0.0"
    features: tuple[FeatureValueV2, ...] = ()
    synthetic_cvd_only: Literal[True] = True


class StreamWatermarkV2(CeresBaseModel):
    schema_version: Literal["2.0.0"] = "2.0.0"
    stream: StreamKey
    last_available_time_utc: ExactNanosecondStr | None = None
    last_sequence_number: ExactRevisionStr | None = None
    observation_count: int = Field(strict=True, ge=0)
    log_revision: ExactRevisionStr
    degraded_reasons: tuple[str, ...] = ()
    missing_body_count: int = Field(strict=True, ge=0)
    dropped_correction_count: int = Field(strict=True, ge=0)
    dropped_unadmitted_correction_count: int = Field(strict=True, ge=0)


class FeatureWatermarkV2(CeresBaseModel):
    schema_version: Literal["2.0.0"] = "2.0.0"
    as_of_utc: ExactNanosecondStr
    source_watermarks: dict[str, ExactNanosecondStr]
    streams: tuple[StreamWatermarkV2, ...] = ()

    @field_validator("source_watermarks")
    @classmethod
    def _check_watermark_keys(
        cls, value: dict[str, ExactNanosecondStr]
    ) -> dict[str, ExactNanosecondStr]:
        for key in value:
            _require_non_blank(key, "source_watermarks key")
        return value


class MarketStateV2(CeresBaseModel):
    schema_version: Literal["2.0.0"] = "2.0.0"
    feature_version: str = Field(min_length=1)
    config_sha256: Sha256Checksum
    as_of_utc: ExactNanosecondStr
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
    watermark: FeatureWatermarkV2
    sentinel_status: SentinelStatus
    tradability: Literal["active", "degraded", "abstain"]
    abstain_reasons: tuple[str, ...] = ()
    features: tuple[FeatureValueV2, ...] = ()
    valid_until_utc: ExactNanosecondStr
    registry_revisions: tuple[str, ...] = ()
    inputs_sha256: Sha256Checksum
    state_id: VersionedIdentifier
    state_sha256: Sha256Checksum


def _feature_v2(item: object) -> FeatureValueV2:
    return FeatureValueV2(
        name=item.name,  # type: ignore[attr-defined]
        status=item.status,  # type: ignore[attr-defined]
        value=item.value,  # type: ignore[attr-defined]
        reason_codes=item.reason_codes,  # type: ignore[attr-defined]
        newest_input_event_time_utc=item.newest_input_event_time_utc,  # type: ignore[attr-defined]
        input_watermark_utc=item.input_watermark_utc,  # type: ignore[attr-defined]
        fresh_until_utc=item.fresh_until_utc,  # type: ignore[attr-defined]
        inputs_sha256=item.inputs_sha256,  # type: ignore[attr-defined]
    )


class SpxStateV2(CeresBaseModel):
    schema_version: Literal["2.0.0"] = "2.0.0"
    frame_id: Annotated[
        str,
        Field(strict=True, pattern=r"^spx-frame:[0-9a-f]{64}\z"),
        absolute_end_json_schema(r"^spx-frame:[0-9a-f]{64}\z"),
    ]
    as_of_utc: ExactNanosecondStr
    source_time_utc: ExactNanosecondStr
    correlation_id: str = Field(min_length=1)
    spx_price: ExactDecimal | None = None

    @field_validator("correlation_id")
    @classmethod
    def _check_correlation_id(cls, value: str) -> str:
        return _require_non_blank(value, "correlation_id")

    price_origin: PriceOrigin
    levels: SpxLevelsV2
    market_state: MarketStateV2 | None = None
    desk_volatility: DeskVolatility | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    breakout_state: Literal[0, 1, 2, 3] | None = None
    flow: FlowFeaturesV2 | None = None
    novelty: NoveltyDecision
    ood_novelty: bool = Field(strict=True)
    sentinel: SentinelName

    @classmethod
    def from_v1(cls, frame: SpxStateFrame) -> SpxStateV2:
        levels = SpxLevelsV2(
            swings=tuple(
                SwingPivotV2(
                    side=pivot.side,
                    pivot_index=pivot.pivot_index,
                    confirmed_index=pivot.confirmed_index,
                    available_time_utc=pivot.available_time_utc,
                    value=pivot.value,
                )
                for pivot in frame.levels.swings
            ),
            orb_high=frame.levels.orb_high,
            orb_low=frame.levels.orb_low,
            orb_width=frame.levels.orb_width,
            noise_upper=frame.levels.noise_upper,
            noise_lower=frame.levels.noise_lower,
            prior_day=frame.levels.prior_day,
            desk=frame.levels.desk,
        )
        flow = (
            None
            if frame.flow is None
            else FlowFeaturesV2(
                features=tuple(_feature_v2(item) for item in frame.flow.features),
                synthetic_cvd_only=frame.flow.synthetic_cvd_only,
            )
        )
        market_state = None
        if frame.market_state is not None:
            ms = frame.market_state
            wm = FeatureWatermarkV2(
                as_of_utc=ms.watermark.as_of_utc,
                source_watermarks={
                    key: str(val) for key, val in ms.watermark.source_watermarks.items()
                },
                streams=tuple(
                    StreamWatermarkV2(
                        stream=sw.stream,
                        last_available_time_utc=sw.last_available_time_utc,
                        last_sequence_number=sw.last_sequence_number,
                        observation_count=sw.observation_count,
                        log_revision=sw.log_revision,
                        degraded_reasons=sw.degraded_reasons,
                        missing_body_count=sw.missing_body_count,
                        dropped_correction_count=sw.dropped_correction_count,
                        dropped_unadmitted_correction_count=(
                            sw.dropped_unadmitted_correction_count
                        ),
                    )
                    for sw in ms.watermark.streams
                ),
            )
            market_state = MarketStateV2(
                feature_version=ms.feature_version,
                config_sha256=ms.config_sha256,
                as_of_utc=ms.as_of_utc,
                primary_symbol=ms.primary_symbol,
                session=ms.session,
                watermark=wm,
                sentinel_status=ms.sentinel_status,
                tradability=ms.tradability,
                abstain_reasons=ms.abstain_reasons,
                features=tuple(_feature_v2(item) for item in ms.features),
                valid_until_utc=ms.valid_until_utc,
                registry_revisions=ms.registry_revisions,
                inputs_sha256=ms.inputs_sha256,
                state_id=ms.state_id,
                state_sha256=ms.state_sha256,
            )
        return cls(
            frame_id=frame.frame_id,
            as_of_utc=frame.as_of_utc,
            source_time_utc=frame.source_time_utc,
            correlation_id=frame.correlation_id,
            spx_price=frame.spx_price,
            price_origin=frame.price_origin,
            levels=levels,
            market_state=market_state,
            breakout_state=frame.breakout_state,
            flow=flow,
            novelty=frame.novelty,
            ood_novelty=frame.ood_novelty,
            sentinel=frame.sentinel,
        )


class ImpliedVolatilityV2(CeresBaseModel):
    schema_version: Literal["2.0.0"] = "2.0.0"
    record_id: VersionedIdentifier
    correlation_id: str = Field(min_length=1)

    @field_validator("correlation_id")
    @classmethod
    def _check_correlation_id(cls, value: str) -> str:
        return _require_non_blank(value, "correlation_id")

    origin: Literal["internal"] = "internal"
    source: Literal["ceres-quant"] = "ceres-quant"
    formula_version: QuantModelVersion
    created_time_utc: ExactNanosecondStr
    valuation_time_utc: ExactNanosecondStr
    expiry_time_utc: ExactNanosecondStr
    underlying_source: str = Field(min_length=1)
    forward_source: str = Field(min_length=1)
    rate: ExactDecimal
    dividend_assumption: DividendAssumption
    option_style: OptionStyle
    settlement_convention: SettlementConvention
    day_count_convention: Literal["act-365f"]
    timezone: Literal["UTC"]
    tte_rule: Literal["expiry-minus-valuation-act365f"]
    instrument_id: VersionedIdentifier
    option_right: OptionRight
    forward: ExactDecimal
    strike: ExactDecimal
    discount_factor: ExactDecimal
    time_to_expiry_years: ExactDecimal
    market_price: ExactDecimal
    band_lower: ExactDecimal
    band_upper: ExactDecimal
    implied_volatility: ExactDecimal
    solver: Literal["brent-bracketed"]
    solver_tolerance: ExactDecimal
    solver_iterations: int = Field(strict=True, ge=0)


class GreeksV2(CeresBaseModel):
    schema_version: Literal["2.0.0"] = "2.0.0"
    record_id: VersionedIdentifier
    correlation_id: str = Field(min_length=1)

    @field_validator("correlation_id")
    @classmethod
    def _check_correlation_id(cls, value: str) -> str:
        return _require_non_blank(value, "correlation_id")

    origin: Literal["internal"] = "internal"
    source: Literal["ceres-quant"] = "ceres-quant"
    formula_version: QuantModelVersion
    created_time_utc: ExactNanosecondStr
    valuation_time_utc: ExactNanosecondStr
    expiry_time_utc: ExactNanosecondStr
    underlying_source: str = Field(min_length=1)
    forward_source: str = Field(min_length=1)
    rate: ExactDecimal
    volatility_input: ExactDecimal
    dividend_assumption: DividendAssumption
    option_style: OptionStyle
    settlement_convention: SettlementConvention
    day_count_convention: Literal["act-365f"]
    timezone: Literal["UTC"]
    tte_rule: Literal["expiry-minus-valuation-act365f"]
    instrument_id: VersionedIdentifier
    option_right: OptionRight
    forward: ExactDecimal
    strike: ExactDecimal
    discount_factor: ExactDecimal
    time_to_expiry_years: ExactDecimal
    price: ExactDecimal
    delta: ExactDecimal
    gamma: ExactDecimal
    theta: ExactDecimal
    vega: ExactDecimal
    rho: ExactDecimal


class SpxwLadderRungV2(CeresBaseModel):
    schema_version: Literal["2.0.0"] = "2.0.0"
    right: OptionRight
    strike: ExactDecimal
    expiration: dt.date
    market_price: ExactDecimal
    implied_volatility: ImpliedVolatilityV2
    greeks: GreeksV2


class SpxwLadderPayloadV2(CeresBaseModel):
    schema_version: Literal["2.0.0"] = "2.0.0"
    expiration: dt.date
    rungs: tuple[SpxwLadderRungV2, ...]

    @classmethod
    def from_v1(cls, response: SpxwLadderResponse) -> SpxwLadderPayloadV2:
        if response.status != "ok" or response.expiration is None or not response.rungs:
            raise ValueError("ladder payload requires an ok v1 ladder response")
        rungs = []
        for rung in response.rungs:
            iv = rung.implied_volatility
            gk = rung.greeks
            rungs.append(
                SpxwLadderRungV2(
                    right=rung.right,
                    strike=rung.strike,
                    expiration=rung.expiration,
                    market_price=rung.market_price,
                    implied_volatility=ImpliedVolatilityV2(
                        record_id=iv.record_id,
                        correlation_id=iv.correlation_id,
                        formula_version=iv.formula_version,
                        created_time_utc=iv.created_time_utc,
                        valuation_time_utc=iv.valuation_time_utc,
                        expiry_time_utc=iv.expiry_time_utc,
                        underlying_source=iv.underlying_source,
                        forward_source=iv.forward_source,
                        rate=iv.rate,
                        dividend_assumption=iv.dividend_assumption,
                        option_style="european",
                        settlement_convention=iv.settlement_convention,
                        day_count_convention=iv.day_count_convention,
                        timezone=iv.timezone,
                        tte_rule=iv.tte_rule,
                        instrument_id=iv.instrument_id,
                        option_right=iv.option_right,
                        forward=iv.forward,
                        strike=iv.strike,
                        discount_factor=iv.discount_factor,
                        time_to_expiry_years=iv.time_to_expiry_years,
                        market_price=iv.market_price,
                        band_lower=iv.band_lower,
                        band_upper=iv.band_upper,
                        implied_volatility=iv.implied_volatility,
                        solver=iv.solver,
                        solver_tolerance=iv.solver_tolerance,
                        solver_iterations=iv.solver_iterations,
                    ),
                    greeks=GreeksV2(
                        record_id=gk.record_id,
                        correlation_id=gk.correlation_id,
                        formula_version=gk.formula_version,
                        created_time_utc=gk.created_time_utc,
                        valuation_time_utc=gk.valuation_time_utc,
                        expiry_time_utc=gk.expiry_time_utc,
                        underlying_source=gk.underlying_source,
                        forward_source=gk.forward_source,
                        rate=gk.rate,
                        volatility_input=gk.volatility_input
                        if gk.volatility_input is not None
                        else Decimal("0"),
                        dividend_assumption=gk.dividend_assumption,
                        option_style="european",
                        settlement_convention=gk.settlement_convention,
                        day_count_convention=gk.day_count_convention,
                        timezone=gk.timezone,
                        tte_rule=gk.tte_rule,
                        instrument_id=gk.instrument_id,
                        option_right=gk.option_right,
                        forward=gk.forward,
                        strike=gk.strike,
                        discount_factor=gk.discount_factor,
                        time_to_expiry_years=gk.time_to_expiry_years,
                        price=gk.price,
                        delta=gk.delta,
                        gamma=gk.gamma,
                        theta=gk.theta,
                        vega=gk.vega,
                        rho=gk.rho,
                    ),
                )
            )
        return cls(expiration=response.expiration, rungs=tuple(rungs))


class QuantValuesV2(CeresBaseModel):
    schema_version: Literal["2.0.0"] = "2.0.0"
    formula_version: Literal["quant:1"] = "quant:1"
    source: Literal["ceres-quant"] = "ceres-quant"
    premium_model: Literal["crr-american", "black76-european"] = "black76-european"
    iv_model: Literal["crr-american", "black76-european"] = "black76-european"
    delta_model: Literal["black76-european"] = "black76-european"
    style: Literal["american", "european"] = "european"
    steps: int | None = Field(default=None, strict=True, ge=1)
    rate: ExactDecimal
    spot: ExactDecimal
    strike: ExactDecimal
    implied_volatility: ExactDecimal
    premium: ExactDecimal
    delta: ExactDecimal
    solver: Literal["brent-bracketed"] = "brent-bracketed"
    solver_iterations: int = Field(strict=True, ge=0)
    dividend_model: Literal["none"] = "none"
    valuation_time_utc: ExactNanosecondStr
    expiry_time_utc: ExactNanosecondStr


class AdvisoryPlanV2(CeresBaseModel):
    schema_version: Literal["2.0.0"] = "2.0.0"
    horizon: Literal["intraday", "swing"]
    right: OptionRight
    contract: OptionContract
    dte: int = Field(strict=True, ge=0)
    entry_band_underlying: UnderlyingBand
    stop_underlying: ExactDecimal
    target_ladder_underlying: tuple[ExactDecimal, ExactDecimal]
    premium_stop_pct: ExactDecimal
    quant_values: QuantValuesV2
    liquidity_note: str = Field(min_length=1)
    size_state: Literal["not-sized"] = "not-sized"
    target_session: Annotated[
        str,
        Field(strict=True, pattern=r"^\d{4}-\d{2}-\d{2}\z"),
        absolute_end_json_schema(r"^\d{4}-\d{2}-\d{2}\z"),
    ]
    session_lag_trading_days: int = Field(strict=True, ge=0)
    max_target_session_lag_days: int = Field(default=1, strict=True, ge=1)
    expires_at_utc: ExactNanosecondStr
    actionability: Literal["suggestion-owner-manual"] = "suggestion-owner-manual"
    manual_execution_note: str = Field(min_length=1)

    @classmethod
    def from_v1(cls, plan: AdvisoryPlan) -> AdvisoryPlanV2:
        qv = plan.quant_values
        return cls(
            horizon=plan.horizon,
            right=plan.right,
            contract=plan.contract,
            dte=plan.dte,
            entry_band_underlying=plan.entry_band_underlying,
            stop_underlying=plan.stop_underlying,
            target_ladder_underlying=plan.target_ladder_underlying,
            premium_stop_pct=plan.premium_stop_pct,
            quant_values=QuantValuesV2(
                formula_version=qv.formula_version,
                source=qv.source,
                premium_model=qv.premium_model,
                iv_model=qv.iv_model,
                delta_model=qv.delta_model,
                style=qv.style,
                steps=qv.steps,
                rate=qv.rate,
                spot=qv.spot,
                strike=qv.strike,
                implied_volatility=qv.implied_volatility,
                premium=qv.premium,
                delta=qv.delta,
                solver=qv.solver,
                solver_iterations=qv.solver_iterations,
                dividend_model=qv.dividend_model,
                valuation_time_utc=qv.valuation_time_utc,
                expiry_time_utc=qv.expiry_time_utc,
            ),
            liquidity_note=plan.liquidity_note,
            size_state=plan.size_state,
            target_session=plan.target_session,
            session_lag_trading_days=plan.session_lag_trading_days,
            max_target_session_lag_days=plan.max_target_session_lag_days,
            expires_at_utc=plan.expires_at_utc,
            actionability=plan.actionability,
            manual_execution_note=plan.manual_execution_note,
        )


SectionStatus = Literal["ok", "refused", "abstain", "unavailable"]
SectionName = Literal["health", "spx_state", "spxw_ladder", "spxw_plan"]
EnvelopeKind = Literal["snapshot", "invalidation", "resnapshot_required", "expired"]


class ViewAuthState(CeresBaseModel):
    schema_version: Literal["2.0.0"] = "2.0.0"
    status: Literal["authorized", "unauthorized", "not-applicable"]
    reason: str | None = None


class ViewProvenanceState(CeresBaseModel):
    schema_version: Literal["2.0.0"] = "2.0.0"
    status: Literal["committed-storage", "unverified", "not-applicable"]
    reason: str | None = None
    record_count: int = Field(default=0, strict=True, ge=0)
    records_sha256: Sha256Checksum | None = None


class EvidenceSummaryV2(CeresBaseModel):
    schema_version: Literal["2.0.0"] = "2.0.0"
    evidence_cutoff_utc: ExactNanosecondStr | None = None
    record_count: int = Field(default=0, strict=True, ge=0)
    records_sha256: Sha256Checksum | None = None
    sources: tuple[str, ...] = ()

    @field_validator("sources")
    @classmethod
    def _check_sources(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        for item in value:
            _require_non_blank(item, "evidence source")
        return value


class _SectionBase(CeresBaseModel):
    schema_version: Literal["2.0.0"] = "2.0.0"
    status: SectionStatus
    reason: str | None = None
    generation: ExactRevisionStr | None = None
    as_of_utc: ExactNanosecondStr
    expires_at_utc: ExactNanosecondStr | None = None
    authorization: ViewAuthState
    provenance: ViewProvenanceState


class SpxStateSectionV2(_SectionBase):
    payload: SpxStateV2 | None = None

    @model_validator(mode="after")
    def validate_section(self) -> SpxStateSectionV2:
        if self.status == "ok":
            if self.payload is None or self.reason is not None:
                raise ValueError("ok spx_state section requires payload and no reason")
        elif self.payload is not None or not self.reason or not self.reason.strip():
            raise ValueError("non-ok spx_state section requires reason and no payload")
        return self


class SpxwLadderSectionV2(_SectionBase):
    payload: SpxwLadderPayloadV2 | None = None

    @model_validator(mode="after")
    def validate_section(self) -> SpxwLadderSectionV2:
        if self.status == "ok":
            if self.payload is None or self.reason is not None:
                raise ValueError(
                    "ok spxw_ladder section requires payload and no reason"
                )
        elif self.payload is not None or not self.reason or not self.reason.strip():
            raise ValueError(
                "non-ok spxw_ladder section requires reason and no payload"
            )
        return self


class SpxwPlanSectionV2(_SectionBase):
    payload: AdvisoryPlanV2 | None = None

    @model_validator(mode="after")
    def validate_section(self) -> SpxwPlanSectionV2:
        if self.status == "ok":
            if self.payload is None or self.reason is not None:
                raise ValueError("ok spxw_plan section requires payload and no reason")
        elif self.payload is not None or not self.reason or not self.reason.strip():
            raise ValueError("non-ok spxw_plan section requires reason and no payload")
        return self


class SpxBarsResponseV2(CeresBaseModel):
    """Exact-string v2 committed historical SPX OHLCV bars response."""

    schema_version: Literal["2.0.0"] = "2.0.0"
    epoch: str = Field(min_length=1)
    revision: ExactRevisionStr
    market_generation: ExactRevisionStr
    as_of_utc: ExactNanosecondStr
    status: SectionStatus
    reason: str | None = None
    bar_duration_ns: ExactNanosecondStr | None = None
    authorization: ViewAuthState
    provenance: ViewProvenanceState
    sources: tuple[str, ...] = ()
    bars: tuple[OhlcvBarV2, ...] = ()

    @field_validator("epoch")
    @classmethod
    def _check_epoch(cls, value: str) -> str:
        return _require_non_blank(value, "epoch")

    @field_validator("sources")
    @classmethod
    def _check_sources(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        for item in value:
            _require_non_blank(item, "bar source")
        return value

    @model_validator(mode="after")
    def validate_response(self) -> SpxBarsResponseV2:
        if self.status == "ok":
            if self.reason is not None:
                raise ValueError("ok spx bars response must not include reason")
            if not self.bars:
                raise ValueError("ok spx bars response requires non-empty bars")
            if self.authorization.status != "authorized":
                raise ValueError("ok spx bars response requires authorized status")
            if self.provenance.status != "committed-storage":
                raise ValueError(
                    "ok spx bars response requires committed-storage provenance"
                )
        else:
            if self.bars:
                raise ValueError("non-ok spx bars response must not include bars")
            if not self.reason or not self.reason.strip():
                raise ValueError("non-ok spx bars response requires reason")
        return self


class ViewSnapshotV2(CeresBaseModel):
    schema_version: Literal["2.0.0"] = "2.0.0"
    epoch: str = Field(min_length=1)
    revision: ExactRevisionStr
    market_generation: ExactRevisionStr
    as_of_utc: ExactNanosecondStr
    expires_at_utc: ExactNanosecondStr | None = None
    health: HealthV2
    spx_state: SpxStateSectionV2
    spxw_ladder: SpxwLadderSectionV2
    spxw_plan: SpxwPlanSectionV2
    evidence: EvidenceSummaryV2

    @field_validator("epoch")
    @classmethod
    def _check_epoch(cls, value: str) -> str:
        return _require_non_blank(value, "epoch")


class ViewDeltaV2(CeresBaseModel):
    schema_version: Literal["2.0.0"] = "2.0.0"
    epoch: str = Field(min_length=1)
    base_revision: ExactRevisionStr
    revision: ExactRevisionStr
    as_of_utc: ExactNanosecondStr
    changed_sections: tuple[SectionName, ...]
    health: HealthV2 | None = None
    invalidate_all: bool = Field(default=False, strict=True)
    reason: str | None = None

    @field_validator("epoch")
    @classmethod
    def _check_epoch(cls, value: str) -> str:
        return _require_non_blank(value, "epoch")


class ViewEnvelope(CeresBaseModel):
    schema_version: Literal["2.0.0"] = "2.0.0"
    kind: EnvelopeKind
    epoch: str = Field(min_length=1)
    revision: ExactRevisionStr
    base_revision: ExactRevisionStr | None = None
    as_of_utc: ExactNanosecondStr
    expires_at_utc: ExactNanosecondStr | None = None
    reason: str | None = None
    snapshot: ViewSnapshotV2 | None = None
    delta: ViewDeltaV2 | None = None

    @field_validator("epoch")
    @classmethod
    def _check_epoch(cls, value: str) -> str:
        return _require_non_blank(value, "epoch")

    @model_validator(mode="after")
    def validate_envelope(self) -> ViewEnvelope:
        if self.kind == "snapshot":
            if self.snapshot is None or self.delta is not None:
                raise ValueError("snapshot envelope requires snapshot only")
            if (
                self.snapshot.epoch != self.epoch
                or self.snapshot.revision != self.revision
                or self.snapshot.as_of_utc != self.as_of_utc
                or self.snapshot.expires_at_utc != self.expires_at_utc
            ):
                raise ValueError(
                    "snapshot envelope metadata must match embedded snapshot"
                )
        elif self.kind == "invalidation":
            if (
                self.delta is None
                or self.snapshot is not None
                or not self.reason
                or not self.reason.strip()
            ):
                raise ValueError("invalidation envelope requires delta and reason")
            if (
                self.delta.epoch != self.epoch
                or self.delta.revision != self.revision
                or self.delta.as_of_utc != self.as_of_utc
                or self.delta.base_revision != self.base_revision
                or self.delta.reason != self.reason
            ):
                raise ValueError(
                    "invalidation envelope metadata must match embedded delta"
                )
        elif self.kind == "expired":
            if (
                self.snapshot is not None
                or self.delta is not None
                or not self.reason
                or not self.reason.strip()
                or self.expires_at_utc is None
            ):
                raise ValueError(
                    "expired envelope requires reason, expires_at_utc, and no payload"
                )
        else:
            if (
                self.snapshot is not None
                or self.delta is not None
                or not self.reason
                or not self.reason.strip()
            ):
                raise ValueError(
                    f"{self.kind} envelope requires reason and no snapshot/delta"
                )
        return self


_STORAGE_FAILURE_REASONS: frozenset[str] = frozenset(
    {
        "provenance-unverified",
        "evidence-superseded",
        "evidence-not-admissible",
    }
)


@dataclass
class V2StreamReceiver:
    """Reference read-only receiver implementing the v2 stream client rules."""

    epoch: str | None = None
    last_revision: int = -1
    invalidated_revision: int | None = None
    snapshot: ViewSnapshotV2 | None = None
    health: HealthV2 | None = None
    spx_state: SpxStateSectionV2 | None = None
    spxw_ladder: SpxwLadderSectionV2 | None = None
    spxw_plan: SpxwPlanSectionV2 | None = None
    invalidation_reason: str | None = None
    invalidation_reasons: tuple[str, ...] = ()
    expired_reason: str | None = None
    resnapshot_required_reason: str | None = None
    resnapshot_min_revision: int | None = None
    needs_resnapshot: bool = False

    def _reset_epoch(self, epoch: str) -> None:
        self.epoch = epoch
        self.last_revision = -1
        self.invalidated_revision = None
        self._clear_market_view()
        self.health = None
        self.invalidation_reason = None
        self.invalidation_reasons = ()
        self.expired_reason = None
        self.resnapshot_required_reason = None
        self.resnapshot_min_revision = None
        self.needs_resnapshot = False

    def _clear_market_view(self) -> None:
        self.snapshot = None
        self.spx_state = None
        self.spxw_ladder = None
        self.spxw_plan = None

    def apply(self, envelope: ViewEnvelope) -> bool:
        """Apply one validated ``ViewEnvelope``; return ``True`` if accepted."""
        rev = int(envelope.revision)
        if envelope.kind == "snapshot":
            assert envelope.snapshot is not None
            if envelope.epoch != self.epoch:
                self._reset_epoch(envelope.epoch)
            else:
                if (
                    self.invalidated_revision is not None
                    and rev <= self.invalidated_revision
                ):
                    return False
                if (
                    self.resnapshot_min_revision is not None
                    and rev < self.resnapshot_min_revision
                ):
                    return False
                if not self.needs_resnapshot and rev <= self.last_revision:
                    return False
                if self.needs_resnapshot and rev < self.last_revision:
                    return False
            snap = envelope.snapshot
            self.snapshot = snap
            self.health = snap.health
            self.spx_state = snap.spx_state
            self.spxw_ladder = snap.spxw_ladder
            self.spxw_plan = snap.spxw_plan
            self.last_revision = rev
            self.invalidated_revision = None
            self.invalidation_reason = None
            self.invalidation_reasons = ()
            self.expired_reason = None
            self.resnapshot_required_reason = None
            self.resnapshot_min_revision = None
            self.needs_resnapshot = False
            return True

        if envelope.kind == "invalidation":
            assert envelope.delta is not None and envelope.reason is not None
            if self.epoch is not None and envelope.epoch != self.epoch:
                self._reset_epoch(envelope.epoch)
            elif self.epoch is None:
                self._reset_epoch(envelope.epoch)
            elif rev < self.last_revision:
                return False
            delta = envelope.delta
            self.snapshot = None
            if delta.invalidate_all:
                self._clear_market_view()
            else:
                if "spx_state" in delta.changed_sections:
                    self.spx_state = None
                if "spxw_ladder" in delta.changed_sections:
                    self.spxw_ladder = None
                if "spxw_plan" in delta.changed_sections:
                    self.spxw_plan = None
            if delta.health is not None:
                self.health = delta.health
            reason = envelope.reason
            if rev > self.last_revision or self.invalidation_reason is None:
                self.invalidation_reason = reason
                self.invalidation_reasons = (reason,)
                self.expired_reason = None
            else:
                if reason not in self.invalidation_reasons:
                    self.invalidation_reasons = (*self.invalidation_reasons, reason)
                if not (
                    self.invalidation_reason in _STORAGE_FAILURE_REASONS
                    and reason not in _STORAGE_FAILURE_REASONS
                ):
                    self.invalidation_reason = reason
            self.last_revision = rev
            self.invalidated_revision = (
                rev
                if self.invalidated_revision is None
                else max(self.invalidated_revision, rev)
            )
            return True

        if envelope.kind == "expired":
            if self.epoch is not None and envelope.epoch != self.epoch:
                self._reset_epoch(envelope.epoch)
            elif self.epoch is None:
                self._reset_epoch(envelope.epoch)
            elif rev < self.last_revision:
                return False
            self._clear_market_view()
            self.last_revision = rev
            self.invalidated_revision = (
                rev
                if self.invalidated_revision is None
                else max(self.invalidated_revision, rev)
            )
            self.expired_reason = envelope.reason
            return True

        # resnapshot_required
        if envelope.epoch != self.epoch:
            self._reset_epoch(envelope.epoch)
            self.needs_resnapshot = True
            self.resnapshot_min_revision = rev
            self.resnapshot_required_reason = envelope.reason
            return True
        if rev < self.last_revision:
            return False
        if (
            self.resnapshot_min_revision is not None
            and rev < self.resnapshot_min_revision
        ):
            return False
        self._clear_market_view()
        self.needs_resnapshot = True
        self.resnapshot_min_revision = (
            rev
            if self.resnapshot_min_revision is None
            else max(self.resnapshot_min_revision, rev)
        )
        self.resnapshot_required_reason = envelope.reason
        return True
