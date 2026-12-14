"""Repo canonical JSON bytes (sorted keys, compact, ASCII, no NaN). Not RFC 8785."""

from __future__ import annotations

import hashlib
import math
from collections.abc import Sequence
from decimal import Decimal
from typing import TYPE_CHECKING, Any

from ceres_quant import exact_from_float
from ceres_replay.engine import canonical_model_bytes
from ceres_replay.models import canonical_payload_bytes

if TYPE_CHECKING:
    from ceres_features.models import AdmittedObservation


def to_exact_decimal(value: float) -> Decimal:
    """Convert a finite float to an ExactDecimal, normalizing negative zero."""
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
    ):
        raise ValueError("value must be a finite float")
    if value == 0.0:
        value = 0.0
    return exact_from_float(float(value))


def model_sha256(model: Any, *, exclude: set[str] | None = None) -> str:
    """Compute sha256 checksum over canonical JSON payload of a model."""
    payload = model.model_dump(mode="json", exclude=exclude)
    return hashlib.sha256(canonical_payload_bytes(payload)).hexdigest()


def market_state_sha256(state: Any) -> str:
    """Compute sha256 checksum of market state excluding id and checksum fields."""
    return model_sha256(state, exclude={"state_id", "state_sha256"})


def body_sha256(body: Any) -> str:
    """Compute sha256 checksum of an observation body."""
    return hashlib.sha256(canonical_model_bytes(body)).hexdigest()


def inputs_sha256(observations: Sequence[AdmittedObservation]) -> str:
    """Compute sha256 checksum of contributing observations."""
    ordered = sorted(observations, key=lambda o: (o.stream, o.slot))
    payload = [
        [
            o.stream.source,
            o.stream.record_type,
            o.record_id,
            o.revision,
            body_sha256(o.body),
        ]
        for o in ordered
    ]
    return hashlib.sha256(canonical_payload_bytes(payload)).hexdigest()
