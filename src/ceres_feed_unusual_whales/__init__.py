"""Fixture-only Unusual Whales flow read and fill-side evidence.

The read client stays unloaded until a caller asks for it. ``admit_read``
comes from the offline admission module. Importing the scorer does not
import ``urllib.request``.
"""

from .admission import admit_read
from .errors import FlowError
from .models import AlertTag, DirectionScore, FlowConfig, load_config
from .score import classify_alert, score_flow_payload
from .secrets import load_credential, resolve_credential_file

__all__ = [
    "AlertTag",
    "DirectionScore",
    "FlowClient",
    "FlowConfig",
    "FlowError",
    "PreparedGet",
    "UrllibTransport",
    "admit_read",
    "assert_official_url",
    "classify_alert",
    "load_config",
    "load_credential",
    "resolve_credential_file",
    "score_flow_payload",
]

_CLIENT_EXPORTS = frozenset(
    {
        "FlowClient",
        "PreparedGet",
        "UrllibTransport",
        "assert_official_url",
    }
)


def __getattr__(name: str):
    """Bind a client name on first use. Other names stay AttributeError."""
    if name not in _CLIENT_EXPORTS:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    from .client import (
        FlowClient,
        PreparedGet,
        UrllibTransport,
        assert_official_url,
    )

    exports = {
        "FlowClient": FlowClient,
        "PreparedGet": PreparedGet,
        "UrllibTransport": UrllibTransport,
        "assert_official_url": assert_official_url,
    }
    globals().update(exports)
    return exports[name]


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))
