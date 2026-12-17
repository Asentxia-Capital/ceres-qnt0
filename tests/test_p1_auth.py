from __future__ import annotations

import ast
import logging
import os
import re
from pathlib import Path

import apsw
import pytest
from pydantic import ValidationError

from ceres_contracts.authority import (
    AuthorityBoundary,
    assert_authority_boundary,
    assert_no_order_capable_credential,
)
from ceres_contracts.sqlite_guard import (
    SQLiteGuardError,
    is_safe_sqlite_version,
    require_safe_sqlite,
)

P1_AUTH_01 = pytest.mark.__getattr__("P1-AUTH-01")
P1_AUTH_02 = pytest.mark.__getattr__("P1-AUTH-02")
P1_AUTH_03 = pytest.mark.__getattr__("P1-AUTH-03")
P1_SQLITE = pytest.mark.__getattr__("P1-SQLITE")

SOURCE_ROOT = Path(__file__).resolve().parents[1] / "src"
SCANNED_SOURCE_DIRS = tuple(
    SOURCE_ROOT / package
    for package in (
        "ceres_contracts",
        "ceres_quant",
        "ceres_registry",
        "ceres_replay",
        "ceres_sentinel",
        "ceres_guardian",
        "ceres_features",
        "ceres_feed_thetadata",
        "ceres_feed_unusual_whales",
        "ceres_ranking",
        "ceres_bridge",
        "ceres_adk_assistant",
    )
)
# Exact transport imports. One extra urllib import in either client fails.
# `from urllib.parse` stays allowed only for parser names, never request
# functions. socket, httpx, and requests stay banned in every file.
PARSE_IMPORT_NAMES = frozenset(
    {
        "DefragResult",
        "ParseResult",
        "SplitResult",
        "parse_qs",
        "parse_qsl",
        "quote",
        "quote_plus",
        "unquote",
        "unquote_plus",
        "urldefrag",
        "urlencode",
        "urljoin",
        "urlparse",
        "urlsplit",
        "urlunparse",
        "urlunsplit",
    }
)
REQUEST_IMPORT_NAMES = frozenset(
    {
        "HTTPRedirectHandler",
        "HTTPSHandler",
        "HTTPHandler",
        "OpenerDirector",
        "ProxyHandler",
        "Request",
        "URLopener",
        "build_opener",
        "install_opener",
        "urlopen",
        "urlretrieve",
    }
)
SANCTIONED_URLLIB_IMPORTS = {
    "ceres_feed_thetadata/client.py": {
        "from urllib.request import "
        "HTTPRedirectHandler, ProxyHandler, Request, build_opener": 1,
    },
    "ceres_feed_unusual_whales/client.py": {
        "import urllib.error": 1,
        "import urllib.parse": 1,
        "import urllib.request": 1,
    },
    "ceres_adk_assistant/bridge_client.py": {
        "from urllib.request import "
        "HTTPRedirectHandler, ProxyHandler, Request, build_opener": 1,
    },
}
FORBIDDEN_CAPABILITY_TOKENS = (
    "transmit",
    "stage",
    "place_order",
    "submit_order",
    "cancel_order",
    "modify_order",
    "exercise",
    "route_order",
    "paper_brokerage",
    "paper_order",
    "broker_write_endpoint",
    "broker_write_call",
)
FORBIDDEN_BROKER_MODULES = (
    "alpaca",
    "ib_async",
    "ibapi",
    "ib_insync",
    "ibkr",
    "moomoo",
    "robinhood",
    "snaptrade",
    "tastytrade",
    "tradier",
)
FORBIDDEN_NETWORK_MODULES = (
    "aiohttp",
    "http",
    "httpx",
    "requests",
    "socket",
    "subprocess",
    "urllib",
    "websockets",
)
FORBIDDEN_DIRECTORY_NAMES = ("adapter", "adapters", "broker", "simulator")
SOURCE_TOKEN_ALLOWLIST = {
    "ceres_registry/models.py": ("    exercise_style: TextFact | None = None",),
    "ceres_quant/models.py": ("    exercise_style: OptionStyle",),
    "ceres_guardian/models.py": ('PIN_RISK_FLAG = "PIN_OR_AFTER_HOURS_EXERCISE_RISK"',),
    "ceres_bridge/ladder.py": ('    payload = {"exercise_style": "european"}',),
}


def normalize_identifier(value: str) -> str:
    camel_split = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", value)
    return re.sub(r"[^a-z0-9]+", "_", camel_split.lower())


@P1_AUTH_02
def test_advisory_authority_boundary() -> None:
    boundary = assert_authority_boundary({"CERES_READ_ONLY_ACCESS_TOKEN": "synthetic"})
    assert boundary.advisory_only is True
    assert boundary.broker_write_allowed is False
    assert boundary.order_capable_credential_present is False
    assert set(boundary.allowed_operations) == {
        "read",
        "manual-fill-confirmation",
    }


@P1_AUTH_02
def test_public_boundary_inspects_monkeypatched_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("BROKER_EXECUTION_TOKEN", "synthetic")
    with pytest.raises(ValueError):
        assert_authority_boundary(os.environ)


@P1_AUTH_02
def test_broker_write_and_order_capability_are_rejected() -> None:
    with pytest.raises(ValidationError):
        AuthorityBoundary(broker_write_allowed=True)
    with pytest.raises(ValidationError):
        AuthorityBoundary(order_capable_credential_present=True)


@P1_AUTH_02
@pytest.mark.parametrize(
    "name",
    [
        "BROKER_EXECUTION_TOKEN",
        "ROBINHOOD_API_KEY",
        "ROBINHOOD_AUTH",
        "TRADIER_ACCESS_TOKEN",
        "OANDA_API_KEY",
        "TASTYTRADE_AUTH_TOKEN",
        "BROKER_TOKEN",
        "BROKER_CREDENTIAL",
        "OANDA_API_SECRET",
        "BROKER_PASSWD",
        "BROKER_PASSPHRASE",
        "BROKER_PW",
        "BROKER_BEARER",
        "BROKER_JWT",
        "BROKER_SESSION",
        "BROKER_ACCESS",
    ],
)
def test_order_capable_credential_names_are_rejected(name: str) -> None:
    assert_no_order_capable_credential({})
    assert_no_order_capable_credential({"CERES_READ_ONLY_ACCESS_TOKEN": "synthetic"})
    with pytest.raises(ValueError):
        assert_no_order_capable_credential({name: "synthetic"})


@P1_AUTH_02
def test_public_boundary_rejects_provider_credential() -> None:
    with pytest.raises(ValueError):
        assert_authority_boundary({"ROBINHOOD_API_KEY": "synthetic"})


@P1_AUTH_02
def test_explicit_read_only_and_system_lists_are_configured() -> None:
    assert_no_order_capable_credential(
        {"OWNER_READ_ONLY": "synthetic"},
        read_only_credential_names={"OWNER_READ_ONLY"},
    )
    assert_no_order_capable_credential(
        {
            "CI": "true",
            "GITHUB_ACTIONS": "true",
            "GITHUB_TOKEN": "synthetic",
            "RUNNER_OS": "Linux",
            "GIT_CONFIG_KEY_4": "synthetic",
        }
    )


@P1_AUTH_01
def test_negative_capability_scan() -> None:
    for source_dir in SCANNED_SOURCE_DIRS:
        scan_source_tree(source_dir)


def urllib_import_signature(node: ast.AST) -> str | None:
    """Canonical text of one urllib import, or None for other imports."""
    if isinstance(node, ast.Import):
        names = tuple(alias.name for alias in node.names)
        if any(name == "urllib" or name.startswith("urllib.") for name in names):
            return "import " + ", ".join(names)
        return None
    if not isinstance(node, ast.ImportFrom) or not node.module:
        return None
    if node.module != "urllib" and not node.module.startswith("urllib."):
        return None
    imported = tuple(alias.name for alias in node.names)
    return f"from {node.module} import {', '.join(imported)}"


def accept_urllib_import(
    relative_key: str, node: ast.AST, counts: dict[str, int]
) -> bool:
    """Allow one exact transport import, or a parser-only urllib.parse import.

    Returns False when the node is not a urllib import. An extra urllib
    import, or a request function imported from urllib.parse, raises.
    """
    signature = urllib_import_signature(node)
    if signature is None:
        return False
    if signature.startswith("from urllib.parse import "):
        names = signature.removeprefix("from urllib.parse import ").split(", ")
        if any(
            name in REQUEST_IMPORT_NAMES or name not in PARSE_IMPORT_NAMES
            for name in names
        ):
            raise AssertionError(signature)
        return True
    allowed = SANCTIONED_URLLIB_IMPORTS.get(relative_key, {})
    limit = allowed.get(signature, 0)
    seen = counts.get(signature, 0)
    if seen >= limit:
        raise AssertionError(signature)
    counts[signature] = seen + 1
    return True


def scan_source_tree(source_dir: Path) -> None:
    forbidden_operations = set(FORBIDDEN_CAPABILITY_TOKENS)

    def assert_allowed_identifier(identifier: str) -> None:
        normalized = normalize_identifier(identifier)
        assert not any(token in normalized for token in forbidden_operations)

    def assert_allowed_attribute(node: ast.expr) -> None:
        if isinstance(node, ast.Name):
            assert_allowed_identifier(node.id)
        elif isinstance(node, ast.Attribute):
            assert_allowed_identifier(node.attr)
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            assert_allowed_identifier(node.value)

    for path in source_dir.rglob("*"):
        normalized_parts = [
            normalize_identifier(part) for part in path.relative_to(source_dir).parts
        ]
        assert not any(
            forbidden in part
            for part in normalized_parts
            for forbidden in FORBIDDEN_DIRECTORY_NAMES
        )
        if not path.is_file() or path.suffix != ".py":
            continue
        source = path.read_text(encoding="utf-8")
        allowlisted_lines: tuple[str, ...] = ()
        relative_key = ""
        try:
            relative_key = path.relative_to(SOURCE_ROOT).as_posix()
        except ValueError:
            relative_key = ""
        else:
            allowlisted_lines = SOURCE_TOKEN_ALLOWLIST.get(relative_key, ())
        source_lines = source.splitlines()
        for allowed_line in allowlisted_lines:
            assert source_lines.count(allowed_line) == 1
            source = source.replace(allowed_line, "", 1)
        normalized_source = normalize_identifier(source)
        assert not any(
            token in normalized_source for token in FORBIDDEN_CAPABILITY_TOKENS
        )
        tree = ast.parse(source)
        import_counts: dict[str, int] = {}
        for node in ast.walk(tree):
            if isinstance(
                node,
                (ast.AsyncFunctionDef, ast.ClassDef, ast.FunctionDef),
            ):
                assert_allowed_identifier(node.name)
            if isinstance(node, ast.Assign):
                for target in node.targets:
                    if isinstance(target, ast.Name):
                        assert_allowed_identifier(target.id)
                assert_allowed_attribute(node.value)
            if isinstance(node, ast.AnnAssign):
                if isinstance(node.target, ast.Name):
                    assert_allowed_identifier(node.target.id)
                if node.value is not None:
                    assert_allowed_attribute(node.value)
            if isinstance(node, ast.Call) and (
                (isinstance(node.func, ast.Name) and node.func.id == "__import__")
                or (
                    isinstance(node.func, ast.Attribute)
                    and node.func.attr == "import_module"
                )
            ):
                raise AssertionError("dynamic imports are not permitted")
            if isinstance(node, ast.Call):
                if isinstance(node.func, ast.Name):
                    assert_allowed_identifier(node.func.id)
                elif isinstance(node.func, ast.Attribute):
                    assert_allowed_identifier(node.func.attr)
                for argument in node.args:
                    assert_allowed_attribute(argument)
                for keyword in node.keywords:
                    assert_allowed_attribute(keyword.value)
                    if (
                        keyword.arg is not None
                        and isinstance(keyword.value, ast.Constant)
                        and keyword.value.value is True
                    ):
                        assert_allowed_identifier(keyword.arg)
            if isinstance(node, ast.Import):
                if accept_urllib_import(relative_key, node, import_counts):
                    continue
                modules = [alias.name.split(".")[0] for alias in node.names]
            elif isinstance(node, ast.ImportFrom) and node.module:
                if accept_urllib_import(relative_key, node, import_counts):
                    continue
                modules = [node.module.split(".")[0]]
                for alias in node.names:
                    assert_allowed_identifier(alias.name)
            else:
                continue
            assert not set(modules) & (
                set(FORBIDDEN_BROKER_MODULES) | set(FORBIDDEN_NETWORK_MODULES)
            )


@P1_AUTH_01
@pytest.mark.parametrize(
    "probe",
    [
        "stage_intent",
        "order_transmit_flag",
        "stageOrder",
        "placeOrder",
        "submitOrder",
        "cancelOrder",
        "modifyOrder",
        "exerciseOption",
        "routeOrder",
        "paperBrokerage",
        "brokerWriteEndpoint",
        "adapters/ibkr_client.py",
        "empty_broker_directory",
        "import ib_async",
        "from ibapi.client import EClient",
        "annassign_transmit",
        "getattr_place_order",
        "attribute_submit_order",
        "transmit_default",
        "transmit_keyword",
        "from_import_place_order",
    ],
)
def test_negative_capability_scan_probes_fail(
    probe: str,
    tmp_path: Path,
) -> None:
    probe_path = Path(probe)
    if probe == "empty_broker_directory":
        (tmp_path / "broker").mkdir()
    elif "/" in probe:
        target = tmp_path / probe_path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text("", encoding="utf-8")
    else:
        target = tmp_path / "probe.py"
        source_by_probe = {
            "stage_intent": "def stage_intent(): pass",
            "order_transmit_flag": "ORDER_TRANSMIT_FLAG = True",
            "stageOrder": "def stageOrder(): pass",
            "placeOrder": "def placeOrder(): pass",
            "submitOrder": "def submitOrder(): pass",
            "cancelOrder": "def cancelOrder(): pass",
            "modifyOrder": "def modifyOrder(): pass",
            "exerciseOption": "def exerciseOption(): pass",
            "routeOrder": "def routeOrder(): pass",
            "paperBrokerage": "PAPER_BROKERAGE = True",
            "brokerWriteEndpoint": "def brokerWriteEndpoint(): pass",
            "import ib_async": "import ib_async",
            "from ibapi.client import EClient": ("from ibapi.client import EClient"),
            "annassign_transmit": "transmit: bool = True",
            "getattr_place_order": 'getattr(client, "place_order")()',
            "attribute_submit_order": "handler = client.submit_order",
            "transmit_default": "def send(transmit=True): pass",
            "transmit_keyword": "send(transmit=1)",
            "from_import_place_order": "from pkg import place_order",
        }
        target.write_text(source_by_probe[probe], encoding="utf-8")
    with pytest.raises(AssertionError):
        scan_source_tree(tmp_path)


@P1_AUTH_03
def test_no_broker_adapter_or_simulator_modules() -> None:
    for source_dir in SCANNED_SOURCE_DIRS:
        scan_source_tree(source_dir)


@pytest.mark.parametrize(
    ("version", "safe"),
    [
        ((3, 51, 3), True),
        ((3, 50, 7), True),
        ((3, 44, 6), True),
        ((3, 49, 1), False),
    ],
)
@P1_SQLITE
def test_sqlite_guard_versions(version: tuple[int, ...], safe: bool) -> None:
    assert is_safe_sqlite_version(version) is safe


@P1_SQLITE
def test_sqlite_guard_rejects_vulnerable_build() -> None:
    with pytest.raises(SQLiteGuardError):
        require_safe_sqlite((3, 49, 1))


@P1_SQLITE
def test_runtime_uses_safe_bundled_apsw_sqlite() -> None:
    expected = tuple(int(part) for part in apsw.sqlitelibversion().split("."))

    assert require_safe_sqlite() == expected
    assert is_safe_sqlite_version(expected) is True


@P1_SQLITE
def test_sqlite_guard_rejects_non_amalgamated_runtime() -> None:
    with pytest.raises(SQLiteGuardError, match="bundled SQLite amalgamation"):
        require_safe_sqlite((3, 54, 1), using_amalgamation=False)


@P1_SQLITE
def test_non_amalgamated_runtime_requires_logged_owner_override(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level(logging.WARNING, logger="ceres_contracts.sqlite_guard"):
        assert require_safe_sqlite(
            (3, 54, 1),
            using_amalgamation=False,
            owner_override=True,
        ) == (3, 54, 1)

    assert "Owner override accepted for non-amalgamated APSW SQLite" in caplog.text


@P1_SQLITE
def test_sqlite_guard_owner_override_is_explicit() -> None:
    assert require_safe_sqlite((3, 49, 1), owner_override=True) == (
        3,
        49,
        1,
    )


@P1_SQLITE
def test_sqlite_guard_owner_override_is_logged(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level(logging.WARNING, logger="ceres_contracts.sqlite_guard"):
        require_safe_sqlite((3, 49, 1), owner_override=True)
    assert "Owner override accepted" in caplog.text
    assert "3.49.1" in caplog.text


def scan_moomoo_feed_source(source: str) -> None:
    """Check CERES source; SDK internals are outside this static scan."""
    forbidden = (*FORBIDDEN_CAPABILITY_TOKENS, "trade", "order")
    assert not any(token in normalize_identifier(source) for token in forbidden)
    blocked_modules = (
        (set(FORBIDDEN_BROKER_MODULES) - {"moomoo"})
        | set(FORBIDDEN_NETWORK_MODULES)
        | {"importlib", "builtins"}
    )
    blocked_names = {
        "__import__",
        "getattr",
        "setattr",
        "eval",
        "exec",
        "globals",
        "locals",
        "vars",
        "__dict__",
        "__getattribute__",
        "__getattr__",
    }
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Name):
            assert node.id not in blocked_names
        if isinstance(node, ast.Attribute):
            assert node.attr not in blocked_names
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert alias.name.split(".")[0] not in blocked_modules | {"moomoo"}
        if isinstance(node, ast.ImportFrom):
            module = node.module or ""
            assert module.split(".")[0] not in blocked_modules
            if module == "moomoo" or module.startswith("moomoo."):
                assert module == "moomoo" and node.level == 0
                assert all(
                    alias.name in {"OpenQuoteContext", "RET_OK", "SysConfig"}
                    for alias in node.names
                )


@P1_AUTH_01
def test_moomoo_live_feed_quote_only_source() -> None:
    paths = sorted((SOURCE_ROOT / "ceres_feed_moomoo").rglob("*.py"))
    assert paths, "the approved quote feed must have source to scan"
    for path in paths:
        scan_moomoo_feed_source(path.read_text(encoding="utf-8"))


@P1_AUTH_01
@pytest.mark.parametrize(
    "source",
    [
        "from moomoo import *",
        "import moomoo as sdk",
        "from moomoo import OpenSecTradeContext as Context",
        "from moomoo import OpenFutureTradeContext",
        "from moomoo import OpenCryptoTradeContext",
        "from moomoo.trade.open_trade_context import OpenSecTradeContext",
        "from moomoo import SecurityFirm",
        "from moomoo import OpenSecTradeContext, SysConfig",
        "ctx.place_order()",
        "ctx.modify_order()",
        "ctx.cancel_order()",
        "ctx.unlock_trade()",
        "ctx.placeOrder()",
        "from moomoo import unknown_api",
        "from moomoo.quote.open_quote_context import OpenQuoteContext",
        "from moomoo import __dict__",
        "__import__('moomoo')",
        "import importlib",
        "from importlib import import_module as load",
        "getattr(ctx, operation)()",
        "ctx.__getattribute__(operation)()",
        "ctx.__dict__[operation]()",
        "globals()[operation]()",
        "eval(operation)",
        "import requests",
        "from socket import socket",
        "import ibapi",
    ],
)
def test_moomoo_scan_probes_reject_unsafe_source(source: str) -> None:
    with pytest.raises(AssertionError):
        scan_moomoo_feed_source(source)


@P1_AUTH_01
@pytest.mark.parametrize(
    "source",
    [
        "from moomoo import OpenQuoteContext, RET_OK",
        "from moomoo import OpenQuoteContext as QuoteContext",
        "from moomoo import SysConfig",
        "ctx.get_market_snapshot(codes)",
        "ctx.get_stock_quote(codes)",
        "ctx.close()",
    ],
)
def test_moomoo_scan_probes_allow_quote_source(source: str) -> None:
    scan_moomoo_feed_source(source)


def scan_import_text(relative_key: str, source: str) -> None:
    counts: dict[str, int] = {}
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            accept_urllib_import(relative_key, node, counts)


@P1_AUTH_01
def test_extra_urllib_import_in_a_client_fails() -> None:
    theta = (SOURCE_ROOT / "ceres_feed_thetadata" / "client.py").read_text(
        encoding="utf-8"
    )
    whales = (SOURCE_ROOT / "ceres_feed_unusual_whales" / "client.py").read_text(
        encoding="utf-8"
    )
    scan_import_text("ceres_feed_thetadata/client.py", theta)
    scan_import_text("ceres_feed_unusual_whales/client.py", whales)
    with pytest.raises(AssertionError, match="urllib.robotparser"):
        scan_import_text(
            "ceres_feed_thetadata/client.py",
            theta + "\nimport urllib.robotparser\n",
        )
    with pytest.raises(AssertionError, match="urllib.request"):
        scan_import_text(
            "ceres_feed_unusual_whales/client.py",
            whales + "\nimport urllib.request\n",
        )


@P1_AUTH_01
def test_urllib_parse_cannot_import_request_functions() -> None:
    with pytest.raises(AssertionError, match="urlopen"):
        scan_import_text(
            "ceres_registry/models.py",
            "from urllib.parse import urlopen\n",
        )
    with pytest.raises(AssertionError, match="Request"):
        scan_import_text(
            "ceres_feed_thetadata/client.py",
            "from urllib.parse import Request\n",
        )
    scan_import_text(
        "ceres_registry/models.py",
        "from urllib.parse import urlparse\n",
    )
