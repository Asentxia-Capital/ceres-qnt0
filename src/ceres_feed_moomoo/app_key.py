"""Read the optional local Moomoo App Key without ever exposing its value."""

from __future__ import annotations

import re
import stat
from pathlib import Path

from .models import FeedError

APP_KEY_VARIABLE = "MOOMOO_APP_KEY"
DEFAULT_APP_KEY_FILE = Path.home() / ".ceres" / "moomoo-app-key"
_KEY_PATTERN = re.compile(r"[0-9A-Za-z]{32}\Z")
_MAX_FILE_BYTES = 65536


def resolve_app_key_file(explicit: Path | None) -> Path | None:
    """An explicit path is required to exist; the default path is optional."""
    if explicit is not None:
        return explicit
    return DEFAULT_APP_KEY_FILE if DEFAULT_APP_KEY_FILE.is_file() else None


def load_app_key(path: Path) -> str:
    """Return the key from a bare single-line file or a MOOMOO_APP_KEY= entry."""
    label = str(path)
    try:
        info = path.stat()
    except OSError:
        raise FeedError(f"app-key-file-unreadable: {label}") from None
    if not stat.S_ISREG(info.st_mode) or info.st_size > _MAX_FILE_BYTES:
        raise FeedError(f"app-key-file-invalid: {label}")
    try:
        text = path.read_bytes().decode("utf-8-sig")
    except (OSError, UnicodeDecodeError):
        raise FeedError(f"app-key-file-unreadable: {label}") from None

    candidates: list[str] = []
    bare: list[str] = []
    for raw in text.splitlines():
        line = raw.strip().lstrip("\ufeff").strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :].lstrip()
        name, separator, value = line.partition("=")
        if separator and name.strip() == APP_KEY_VARIABLE:
            candidates.append(_unquote(value.strip()))
        elif separator:
            continue  # other variables in the .env file are ignored
        else:
            bare.append(line)

    if candidates and bare:
        raise FeedError(f"app-key-ambiguous: {label}")
    values = candidates or bare
    if not values:
        raise FeedError(f"app-key-missing: {label}")
    if len(values) > 1:
        raise FeedError(f"app-key-ambiguous: {label}")
    if not _KEY_PATTERN.fullmatch(values[0]):
        raise FeedError(f"app-key-invalid: {label}")
    return values[0]


def _unquote(value: str) -> str:
    if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
        return value[1:-1].strip()
    return value
