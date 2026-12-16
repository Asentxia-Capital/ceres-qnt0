"""Bar-indexed modified-z novelty gate.

Score the current bar against earlier bars only (blueprint section 9). The
current observation is excluded. History is the previous window, default 30,
and fewer than the minimum history points is insufficient data rather than a
score. A zero-width sample uses the blueprint reason codes.
"""

from __future__ import annotations

from collections.abc import Sequence
from decimal import ROUND_HALF_EVEN, Context, Decimal, localcontext
from typing import Literal

from pydantic import Field, model_validator

from ceres_contracts.contracts import (
    EXACT_DECIMAL_PATTERN,
    CeresBaseModel,
    ExactDecimal,
)
from ceres_features.catalog import FeatureSpec
from ceres_features.models import FeatureIntegrityError, FeatureStatus

# Iglewicz and Hoaglin consistency constant for the modified z statistic.
MODIFIED_Z_CONSISTENCY = Decimal("0.6745")
# Wire resolution so a published score stays inside the exact-decimal limit.
PUBLISHED_QUANTUM = Decimal("1E-12")


class NoveltyConfig(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    minimum_samples: int = Field(default=10, strict=True, ge=1)
    window: int = Field(default=30, strict=True, ge=1)
    abs_modified_z_limit: ExactDecimal = Decimal("3.5")

    @model_validator(mode="after")
    def validate_limit(self) -> NoveltyConfig:
        if self.abs_modified_z_limit <= 0:
            raise ValueError("abs_modified_z_limit must be positive")
        if self.minimum_samples > self.window:
            raise ValueError("minimum_samples cannot exceed window")
        return self


class BarPoint(CeresBaseModel):
    """One scalar already aligned to a bar index. The index is not a clock."""

    schema_version: Literal["1.0.0"] = "1.0.0"
    bar_index: int = Field(strict=True, ge=0)
    value: ExactDecimal


class NoveltyDecision(CeresBaseModel):
    schema_version: Literal["1.0.0"] = "1.0.0"
    status: FeatureStatus
    modified_z: ExactDecimal | None = None
    reason_codes: tuple[str, ...] = ()
    reference_count: int = Field(strict=True, ge=0)
    current_bar_index: int | None = Field(default=None, strict=True, ge=0)
    current_excluded: bool = False

    @model_validator(mode="after")
    def validate_decision(self) -> NoveltyDecision:
        if self.reason_codes != tuple(sorted(set(self.reason_codes))):
            raise ValueError("reason codes must be sorted and unique")
        if (self.current_bar_index is None) == self.current_excluded:
            raise ValueError("a current bar is recorded only when it is excluded")
        if self.status == "OK":
            if self.modified_z is None:
                raise ValueError("an accepted score needs a value")
            if self.reason_codes not in ((), ("ZERO_MAD_EXACT_MATCH",)):
                raise ValueError("an accepted score has no breach reason")
        elif self.status == "OOD_ABSTAIN":
            if not self.reason_codes:
                raise ValueError("out-of-distribution needs a reason")
        elif self.modified_z is not None or not self.reason_codes:
            raise ValueError("unknown novelty needs reasons and no score")
        return self


OOD_FEATURE_SPEC = FeatureSpec(
    name="ood.modified_z",
    group="ood",
    definition=(
        "Modified z of the current bar scalar versus earlier bars only, "
        "using median and median absolute deviation."
    ),
    inputs=(
        "bar-indexed exact scalars",
        "history window",
        "minimum history length",
        "absolute modified-z limit",
    ),
    event_time_rule="The current bar index is excluded from the reference sample.",
    warm_up="Fewer prior bars than the minimum leaves the score unpublished.",
    missing_data_behavior=(
        "A gap in bar indexes, a short sample, or a non-publishable score "
        "publishes no number. A zero-width sample that still contains the "
        "current bar scores zero. A zero-width shift publishes no score."
    ),
    cadence="Each newly indexed bar or explicit configuration change.",
    version="feature:1",
    tests=("P2-FEATURES-11", "tests/test_p2_features_state.py"),
    owner="CERES",
    rationale="Extreme novelty abstains before a later conclusion uses the bar.",
    limitations=(
        "This gate scores the scalar it is given. The default monitored "
        "series are selected by the caller."
    ),
    expected_range="Finite modified z when accepted; otherwise no value.",
)


def sample_median(values: Sequence[Decimal]) -> Decimal:
    """Median of a nonempty sample. An even count uses the mean of the middle pair."""
    if not values:
        raise FeatureIntegrityError("median needs a sample")
    ranked = sorted(values)
    middle = len(ranked) // 2
    if len(ranked) % 2 == 1:
        return ranked[middle]
    with localcontext(Context(prec=28, rounding=ROUND_HALF_EVEN)):
        return (ranked[middle - 1] + ranked[middle]) / Decimal(2)


def modified_z_score(current: Decimal, reference: Sequence[Decimal]) -> Decimal | None:
    """Return modified z, or None when a zero-width sample does not contain current.

    ``reference`` must already exclude the current observation.
    """
    if not reference:
        raise FeatureIntegrityError("modified z needs a reference sample")
    center = sample_median(reference)
    dispersion = sample_median(tuple(abs(value - center) for value in reference))
    if dispersion == 0:
        if current == center:
            return Decimal("0")
        return None
    try:
        with localcontext(Context(prec=28, rounding=ROUND_HALF_EVEN)):
            return MODIFIED_Z_CONSISTENCY * (current - center) / dispersion
    except ArithmeticError:
        return None


def _zero_width(reference: Sequence[Decimal]) -> bool:
    center = sample_median(reference)
    dispersion = sample_median(tuple(abs(value - center) for value in reference))
    return dispersion == 0


def publish_score(value: Decimal) -> Decimal | None:
    """Quantize a finite score onto the exact-decimal wire, or refuse it."""
    if not value.is_finite():
        return None
    try:
        published = value.quantize(PUBLISHED_QUANTUM, rounding=ROUND_HALF_EVEN)
    except ArithmeticError:
        return None
    if published == 0:
        return Decimal("0")
    if EXACT_DECIMAL_PATTERN.fullmatch(str(published)) is None:
        return None
    return published


def _decision(
    *,
    status: FeatureStatus,
    reasons: tuple[str, ...] = (),
    score: Decimal | None = None,
    reference_count: int,
    current_bar_index: int | None,
) -> NoveltyDecision:
    return NoveltyDecision(
        status=status,
        modified_z=score,
        reason_codes=reasons,
        reference_count=reference_count,
        current_bar_index=current_bar_index,
        current_excluded=current_bar_index is not None,
    )


def evaluate_novelty(
    points: Sequence[BarPoint], config: NoveltyConfig
) -> NoveltyDecision:
    """Score the highest bar index against every earlier index only."""
    ranked = tuple(
        sorted(points, key=lambda point: (point.bar_index, str(point.value)))
    )
    indexes = [point.bar_index for point in ranked]
    if any(left == right for left, right in zip(indexes, indexes[1:], strict=False)):
        raise FeatureIntegrityError("bar indexes must be unique")
    if not ranked:
        return _decision(
            status="INSUFFICIENT_DATA",
            reasons=("INSUFFICIENT_HISTORY",),
            reference_count=0,
            current_bar_index=None,
        )
    current = ranked[-1]
    prior = ranked[:-1]
    if indexes != list(range(indexes[0], indexes[-1] + 1)):
        return _decision(
            status="INSUFFICIENT_DATA",
            reasons=("BAR_INDEX_GAP",),
            reference_count=len(prior),
            current_bar_index=current.bar_index,
        )
    history = prior[-config.window :]
    if len(history) < config.minimum_samples:
        return _decision(
            status="INSUFFICIENT_DATA",
            reasons=("INSUFFICIENT_HISTORY",),
            reference_count=len(history),
            current_bar_index=current.bar_index,
        )
    reference = tuple(point.value for point in history)
    if _zero_width(reference):
        if current.value == sample_median(reference):
            return _decision(
                status="OK",
                reasons=("ZERO_MAD_EXACT_MATCH",),
                score=Decimal("0"),
                reference_count=len(history),
                current_bar_index=current.bar_index,
            )
        return _decision(
            status="OOD_ABSTAIN",
            reasons=("OOD_ZERO_DISPERSION_SHIFT",),
            reference_count=len(history),
            current_bar_index=current.bar_index,
        )
    raw = modified_z_score(current.value, reference)
    if raw is None:
        return _decision(
            status="OOD_ABSTAIN",
            reasons=("OUT_OF_DISTRIBUTION",),
            reference_count=len(history),
            current_bar_index=current.bar_index,
        )
    published = publish_score(raw)
    if published is None or abs(raw) > config.abs_modified_z_limit:
        return _decision(
            status="OOD_ABSTAIN",
            reasons=("OUT_OF_DISTRIBUTION",),
            score=published,
            reference_count=len(history),
            current_bar_index=current.bar_index,
        )
    return _decision(
        status="OK",
        score=published,
        reference_count=len(history),
        current_bar_index=current.bar_index,
    )
