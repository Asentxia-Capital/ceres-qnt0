"""Load one local credential. Errors name a reason code, never the value."""

from __future__ import annotations

import stat
from collections.abc import Mapping
from pathlib import Path

from .errors import FlowError

_MAX_FILE_BYTES = 65536
_MAX_VALUE_CHARS = 4096


def resolve_credential_file(explicit: Path | None) -> Path | None:
    """Use an explicit file, or the optional home file when it exists."""
    if explicit is not None:
        return explicit
    default = Path.home() / ".ceres" / "unusual-whales.env"
    return default if default.is_file() else None


def load_credential(
    env_name: str,
    environ: Mapping[str, str],
    file_path: Path | None,
) -> str:
    """Read the named value from a mapping, a file, or both when they match."""
    from_env = _env_value(env_name, environ)
    from_file = _file_value(env_name, file_path) if file_path is not None else None
    if from_env is not None and from_file is not None and from_env != from_file:
        raise FlowError("credential-ambiguous")
    value = from_env if from_env is not None else from_file
    if value is None:
        raise FlowError("credential-missing")
    return value


def _env_value(env_name: str, environ: Mapping[str, str]) -> str | None:
    if env_name not in environ:
        return None
    return _checked(environ[env_name])


def _checked(value: str) -> str:
    stripped = value.strip()
    if not stripped:
        raise FlowError("credential-missing")
    if any(char.isspace() for char in stripped) or len(stripped) > _MAX_VALUE_CHARS:
        raise FlowError("credential-invalid")
    return stripped


def _file_value(env_name: str, path: Path) -> str | None:
    try:
        info = path.stat()
    except OSError:
        raise FlowError("credential-unreadable") from None
    if not stat.S_ISREG(info.st_mode) or info.st_size > _MAX_FILE_BYTES:
        raise FlowError("credential-invalid")
    try:
        text = path.read_bytes().decode("utf-8-sig")
    except (OSError, UnicodeDecodeError):
        raise FlowError("credential-unreadable") from None
    found: list[str] = []
    for raw in text.splitlines():
        line = raw.strip().lstrip("\ufeff").strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :].lstrip()
        name, separator, raw_value = line.partition("=")
        if not separator or name.strip() != env_name:
            continue
        found.append(_unquote(raw_value.strip()))
    if not found:
        return None
    if len(found) > 1:
        raise FlowError("credential-ambiguous")
    return _checked(found[0])


def _unquote(value: str) -> str:
    if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
        return value[1:-1]
    return value
