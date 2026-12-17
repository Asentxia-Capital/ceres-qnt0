"""Local Theta Terminal free end-of-day loader, outside the scanned core.

The loopback client stays unloaded until a caller asks for the loader or a
client name. Importing ``models`` does not import ``urllib.request``.
"""

from .models import EodBar, LoaderError, TerminalConfig

__all__ = [
    "EodBar",
    "FREE_EOD_PATHS",
    "LoaderError",
    "TerminalConfig",
    "ThetaDataEodLoader",
    "require_free_eod_path",
]

_CLIENT_EXPORTS = frozenset({"FREE_EOD_PATHS", "require_free_eod_path"})


def __getattr__(name: str):
    """Bind the loader or a client name on first use."""
    if name == "ThetaDataEodLoader":
        from .loader import ThetaDataEodLoader

        globals()[name] = ThetaDataEodLoader
        return ThetaDataEodLoader
    if name not in _CLIENT_EXPORTS:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    from .client import FREE_EOD_PATHS, require_free_eod_path

    globals()["FREE_EOD_PATHS"] = FREE_EOD_PATHS
    globals()["require_free_eod_path"] = require_free_eod_path
    return globals()[name]


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))
