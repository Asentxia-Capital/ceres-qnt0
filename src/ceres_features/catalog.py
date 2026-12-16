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


FEATURE_CATALOG: tuple[FeatureSpec, ...] = flow_feature_specs()


def validate_catalog(catalog: Sequence[FeatureSpec]) -> None:
    """Validate that catalog feature names are unique and match canonical pattern."""
    seen_names: set[str] = set()
    for spec in catalog:
        if not FEATURE_CATALOG_NAME_PATTERN.fullmatch(spec.name):
            raise ValueError(f"feature specification name {spec.name!r} is invalid")
        if spec.name in seen_names:
            raise ValueError(f"duplicate feature specification name: {spec.name}")
        seen_names.add(spec.name)
