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


FEATURE_CATALOG: tuple[FeatureSpec, ...] = ()


def validate_catalog(catalog: Sequence[FeatureSpec]) -> None:
    """Validate that catalog feature names are unique and match canonical pattern."""
    seen_names: set[str] = set()
    for spec in catalog:
        if not FEATURE_CATALOG_NAME_PATTERN.fullmatch(spec.name):
            raise ValueError(f"feature specification name {spec.name!r} is invalid")
        if spec.name in seen_names:
            raise ValueError(f"duplicate feature specification name: {spec.name}")
        seen_names.add(spec.name)
