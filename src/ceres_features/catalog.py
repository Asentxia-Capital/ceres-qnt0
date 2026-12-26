"""Feature specification catalog and metadata registry."""

from __future__ import annotations

import re
from collections.abc import Sequence
from typing import Literal

from pydantic import Field, model_validator

from ceres_contracts.contracts import CeresBaseModel, FeatureVersion

FEATURE_CATALOG_NAME_PATTERN = re.compile(r"^[a-z][a-z0-9_]*(\.[a-z0-9_]+)+$")

FeatureGroup = Literal["price", "flow", "xmkt", "vol", "chain", "ood", "state"]


class FeatureSpec(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    name: str = Field(min_length=1)
    group: FeatureGroup
    definition: str = Field(min_length=1)
    inputs: tuple[str, ...]
    event_time_rule: str = Field(min_length=1)
    warm_up: str = Field(min_length=1)
    missing_data_behavior: str = Field(min_length=1)
    cadence: str = Field(min_length=1)
    version: FeatureVersion
    tests: tuple[str, ...]
    owner: str = Field(min_length=1)
    rationale: str = Field(min_length=1)
    limitations: str = Field(min_length=1)
    expected_range: str = Field(min_length=1)

    @model_validator(mode="after")
    def validate_spec_strings(self) -> FeatureSpec:
        if not FEATURE_CATALOG_NAME_PATTERN.fullmatch(self.name):
            raise ValueError(f"invalid feature name in spec: {self.name!r}")
        for item in self.inputs:
            if not item:
                raise ValueError("inputs must contain non-empty strings")
        for test_name in self.tests:
            if not test_name:
                raise ValueError("tests must contain non-empty strings")
        return self


def flow_feature_specs(
    symbols: tuple[str, ...] = ("es", "nq", "spy", "qqq"),
) -> tuple[FeatureSpec, ...]:
    """PROPOSAL: blueprint 8.2 related-market families, with explicit limitations."""
    if any(not re.fullmatch(r"[a-z][a-z0-9_]*", s) for s in symbols):
        raise ValueError("flow catalog symbols must be lowercase identifiers")
    definitions = (
        (
            "bar_vwap_approx",
            "Sum of typical bar price times volume divided by volume.",
            "Continuous completed bars from the registry session anchor; "
            "positive volume.",
            "Nonnegative; explicitly approximate",
        ),
        (
            "ofi_cks",
            "Sum of CKS equation 1 bid/ask queue contributions.",
            "Seed quote plus a new quote; explicitly contiguous quote capability.",
            "Signed finite queue units",
        ),
        (
            "ofi_cks_norm",
            "CKS OFI divided by mean new-quote bid/ask depth.",
            "OFI warm-up and positive mean depth.",
            "Signed finite ratio",
        ),
        (
            "cvd",
            "Synthetic signed size: side flag, then causal quote rule "
            "and mid tick test.",
            "A classified synthetic trade; side-aware or contiguous quote capability.",
            "Signed finite size units",
        ),
        (
            "cvd_unclassified_ratio",
            "Unclassified synthetic trade count divided by count.",
            "At least one synthetic trade and CVD capability.",
            "Zero through one",
        ),
    )
    return tuple(
        FeatureSpec(
            name=f"flow.{family}.{symbol}",
            group="flow",
            definition=definition,
            inputs=(
                "admitted bars/quotes or local synthetic trades",
                "stream capabilities",
                "admission stream watermarks and degradation",
                "registry session",
                "explicit clock/anchor",
            ),
            event_time_rule="Available records only; causal quote event time "
            "and strict "
            "quote availability before trade availability; corrections retain slots.",
            warm_up=warm,
            missing_data_behavior="Refuse unavailable capabilities, index "
            "streams, gaps and invalid quotes. Report unclassified counts explicitly.",
            cadence="Each visible input or explicit clock change.",
            version="feature:1",
            tests=("P2-FEATURES-08", "tests/test_p2_features_flow.py"),
            owner="CERES",
            rationale="PROPOSAL: descriptive related-market context; no causal claim.",
            limitations="Bar VWAP is approximate. CVD accepts local synthetic inputs "
            "only: canonical trade admission is TODO: verify separately. VERIFIED OFI "
            "transcription: https://arxiv.org/pdf/1011.6402 equation 1. Declared quote "
            "capability alone does not establish feed continuity or live readiness.",
            expected_range=expected,
        )
        for symbol in sorted(set(symbols))
        for family, definition, warm, expected in definitions
    )


def price_feature_specs(
    atr_periods: tuple[int, ...] = (14,),
) -> tuple[FeatureSpec, ...]:
    """PROPOSAL: blueprint 8.1 definitions, parameterized ATR metadata."""
    if any(type(p) is not int or p < 1 for p in atr_periods):
        raise ValueError("ATR periods must be positive integers")
    rows = [
        (
            "price.true_range",
            "Maximum of high-low and absolute high/low minus prior close.",
            "One prior close.",
            "Nonnegative",
        ),
        (
            "price.atr_ratio_fast_slow",
            "Configured fast Wilder ATR divided by slow Wilder ATR.",
            "Both configured ATR windows; positive denominator.",
            "Nonnegative",
        ),
        (
            "price.yz_sigma_ann",
            "Yang-Zhang sample overnight/close variances and mean "
            "Rogers-Satchell variance; explicit annualization.",
            "Configured completed sessions plus one prior close; default 20.",
            "Nonnegative",
        ),
        (
            "price.yz_overnight_share",
            "Overnight sample variance divided by total Yang-Zhang variance.",
            "Yang-Zhang warm-up; positive total variance.",
            "Zero through one",
        ),
        (
            "price.spx_opening_gap_pct",
            "Cash SPX first completed regular-session bar open versus the "
            "previous regular-session closing bar, as a signed percent.",
            "First regular opening bar and the immediately preceding regular close.",
            "Finite signed percent",
        ),
        (
            "price.breakout_state",
            "Single-bar codes: none, rejected wick, buffered close, "
            "reclaimed breakout; reclaim has priority.",
            "ATR and a level confirmed strictly before bar start.",
            "Integer codes zero through three",
        ),
        (
            "price.orb_high",
            "Maximum high of configured first completed RTH bars.",
            "Configured ORB bar count, continuous from session start.",
            "Positive",
        ),
        (
            "price.orb_low",
            "Minimum low of configured first completed RTH bars.",
            "Configured ORB bar count, continuous from session start.",
            "Positive",
        ),
        (
            "price.orb_width",
            "Opening-range high minus low.",
            "Configured ORB bar count, continuous from session start.",
            "Nonnegative",
        ),
        (
            "price.noise_upper",
            "Maximum of current open and prior close times one plus mean "
            "absolute open-relative return at the matching bar index.",
            "Exactly the preceding 14 RTH sessions with complete matching history.",
            "Positive",
        ),
        (
            "price.noise_lower",
            "Minimum of current open and prior close times one minus mean "
            "absolute open-relative return at the matching bar index.",
            "Exactly the preceding 14 RTH sessions with complete matching history.",
            "Finite; may be negative for extreme synthetic inputs",
        ),
    ]
    for side in ("high", "low"):
        rows.extend(
            (
                (
                    f"price.swing_{side}_last",
                    f"Latest strict {side} pivot with both configured flanks complete.",
                    "Left/right windows; defaults two each.",
                    "Positive",
                ),
                (
                    f"price.bars_since_swing_{side}",
                    f"Completed bars since the confirmed {side} pivot position.",
                    "A confirmed pivot.",
                    "Nonnegative integer",
                ),
            )
        )
    for period in sorted(set(atr_periods)):
        rows.append(
            (
                f"price.atr_{period}",
                f"Wilder ATR seeded by the mean of {period} true ranges, "
                "then recursively smoothed.",
                f"{period} true ranges plus one prior close.",
                "Nonnegative",
            )
        )
    return tuple(
        FeatureSpec(
            name=name,
            group="price",
            definition=definition,
            inputs=(
                "admitted completed bars",
                "registry sessions",
                "explicit clock",
                "stream capability",
                "price configuration",
            ),
            event_time_rule="Available completed bars only; corrections retain slots; "
            "no session straddles.",
            warm_up=warm,
            missing_data_behavior="Refuse unavailable, unresolved, gapped, stale "
            "or undefined inputs; never synthesize bars.",
            cadence="Each admitted bar or explicit clock/configuration change.",
            version="feature:1",
            tests=("P2-FEATURES-07", "tests/test_p2_features_price.py"),
            owner="CERES",
            rationale="PROPOSAL: descriptive price structure from blueprint "
            "sections 7 and 8.1.",
            limitations="No AMSE lifecycle or predictive claim. Noise source: "
            "https://concretumgroup.com/wp-content/uploads/2026/02/"
            "Beat-the-Market.pdf; calendar TODO facts remain unavailable.",
            expected_range=expected,
        )
        for name, definition, warm, expected in sorted(rows)
    )


def cross_vol_feature_specs() -> tuple[FeatureSpec, ...]:
    """PROPOSAL: cross-market and volatility blueprint families."""
    rows = (
        ("xmkt.es_spx_raw_basis", "Signed ES minus SPX basis."),
        (
            "xmkt.es_implied_carry_act360",
            "(ES / SPX - 1) * 360 / calendar days to verified expiry; "
            "no dividend assumption.",
        ),
        (
            "xmkt.es_implied_financing",
            "((ES + D) / SPX - 1) * 360 / days; D covers the "
            "spot exchange date through verified expiry.",
        ),
        (
            "xmkt.es_fair_value",
            "SPX * (1 + r * days / 360) - D; requires a declared "
            "ACT/360 rate and complete scoped dividend evidence.",
        ),
        ("xmkt.es_richness", "ES less the forward estimate."),
        (
            "xmkt.roll_implied_carry",
            "(F_far / F_near - 1) * 360 / calendar days between "
            "verified expiries; no dividends required.",
        ),
        (
            "xmkt.roll_implied_financing",
            "((F_far - F_near) + D_between) / F_near * 360 / days; "
            "include only near expiry < ex-date <= far expiry.",
        ),
        ("xmkt.spx_spy_ratio", "Synchronized SPX divided by SPY."),
        (
            "xmkt.es_spx_agreement",
            "Completed k-bar returns: 0 Agreement, 1 Disagreement, "
            "2 No meaningful relationship below the configured minimum; "
            "missing evidence is Insufficient data. No causal claim.",
        ),
        (
            "vol.vix9d_norm",
            "VIX9D * sqrt((9 / 365) / (TD_eff / 252)); "
            "TD_eff = trading days + w * nontrading days after as-of date.",
        ),
        (
            "vol.vix_norm",
            "VIX * sqrt((30 / 365) / (TD_eff / 252)); "
            "TD_eff = trading days + w * nontrading days after as-of date.",
        ),
        ("vol.vix9d_vix_ratio_norm", "Ratio of calendar-normalized volatilities."),
        ("vol.vix1d_vix_ratio", "Raw synchronized VIX1D index level divided by VIX."),
        ("vol.vix9d_vix_ratio", "Raw synchronized VIX9D index level divided by VIX."),
        ("vol.vix3m_vix_ratio", "Raw VIX3M divided by VIX."),
        ("vol.vx1_minus_vix", "Synchronized VX midpoint minus VIX."),
        ("vol.vx1_daily_roll", "VX basis divided by proxy business days."),
        ("vol.spot_up_vol_up", "Joint positive spot and volatility return code."),
    )
    return tuple(
        FeatureSpec(
            name=name,
            group="xmkt" if name.startswith("xmkt.") else "vol",
            definition=description,
            inputs=(
                "admitted synchronized observations",
                "capabilities and stream watermarks",
                "verified registry sessions and contract dates",
                "explicit configuration and as-of clock",
                "ACT/360 rate and scoped dividends when required",
            ),
            event_time_rule="Past-only synchronization with explicit "
            "availability clock.",
            warm_up=(
                "Configured k+1 contiguous, synchronized completed bars."
                if name in {"xmkt.es_spx_agreement", "vol.spot_up_vol_up"}
                else "Synchronized positive levels and required verified facts; "
                "calendar coverage for the entire horizon."
            ),
            missing_data_behavior="Refuse missing, stale, invalid or "
            "unverified inputs.",
            cadence="Each visible observation or explicit clock change.",
            version="feature:1",
            tests=("P2-FEATURES-09", "tests/test_p2_features_cross_vol.py"),
            owner="CERES",
            rationale="PROPOSAL: descriptive context without causality.",
            limitations="Calendar normalization is heuristic; Cboe business "
            "days are a VX proxy.",
            expected_range="Finite; sign and units follow definition.",
        )
        for name, description in rows
    )


FEATURE_CATALOG: tuple[FeatureSpec, ...] = tuple(
    sorted(
        flow_feature_specs() + price_feature_specs() + cross_vol_feature_specs(),
        key=lambda item: item.name,
    )
)


def validate_catalog(catalog: Sequence[FeatureSpec]) -> None:
    """Validate that catalog feature names are unique and match canonical pattern."""
    seen_names: set[str] = set()
    for spec in catalog:
        if not FEATURE_CATALOG_NAME_PATTERN.fullmatch(spec.name):
            raise ValueError(f"feature specification name {spec.name!r} is invalid")
        if spec.name in seen_names:
            raise ValueError(f"duplicate feature specification name: {spec.name}")
        seen_names.add(spec.name)
