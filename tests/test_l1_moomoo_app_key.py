"""Optional local Moomoo App Key file: parsing, wiring, and non-disclosure."""

from __future__ import annotations

import logging
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from test_l1_moomoo import NOW, fixture_row

import ceres_feed_moomoo.app_key as app_key_module
import ceres_feed_moomoo.feed as feed_module
from ceres_contracts.provider_governance import (
    EntitlementRegistry,
    SourceCapabilityMatrix,
    load_yaml_model,
)
from ceres_feed_moomoo import MoomooFeed, load_config
from ceres_feed_moomoo.app_key import load_app_key, resolve_app_key_file
from ceres_feed_moomoo.models import FeedError
from ceres_feed_moomoo.pacing import SnapshotLimiter
from ceres_feed_moomoo.sdk import _SdkGateway
from ceres_registry import load_registry

ROOT = Path(__file__).resolve().parents[1]
KEY = "0123456789abcdef0123456789abcdef"  # synthetic, not a real key
OTHER = "fedcba9876543210fedcba9876543210"


def write(path: Path, text: str, encoding: str = "utf-8") -> Path:
    path.write_bytes(text.encode(encoding))
    return path


@pytest.mark.parametrize(
    "text",
    [
        KEY,
        KEY + "\n",
        f"  {KEY}  \n",
        f"# moomoo desktop app key\n\nMOOMOO_APP_KEY={KEY}\n",
        f"OTHER=1\nexport MOOMOO_APP_KEY='{KEY}'\n# trailing comment line\n",
        f'MOOMOO_APP_KEY="{KEY}"',
        f"\ufeffMOOMOO_APP_KEY={KEY}\n",
        f"\ufeff{KEY}\n",
    ],
)
def test_bare_and_env_style_key_files_are_accepted(tmp_path, text):
    assert load_app_key(write(tmp_path / "key.txt", text)) == KEY


def test_utf16_bom_is_not_silently_accepted(tmp_path):
    path = tmp_path / "key.txt"
    path.write_bytes(KEY.encode("utf-16"))
    with pytest.raises(FeedError, match="app-key"):
        load_app_key(path)


@pytest.mark.parametrize(
    ("text", "reason"),
    [
        ("", "app-key-missing"),
        ("# only comments\n\n", "app-key-missing"),
        ("OTHER=1\n", "app-key-missing"),
        ("MOOMOO_APP_KEY=\n", "app-key-invalid"),
        (f"{KEY}\n{OTHER}\n", "app-key-ambiguous"),
        (f"MOOMOO_APP_KEY={KEY}\nMOOMOO_APP_KEY={OTHER}\n", "app-key-ambiguous"),
        (f"{KEY}\nMOOMOO_APP_KEY={OTHER}\n", "app-key-ambiguous"),
        (KEY[:-1], "app-key-invalid"),
        (KEY + "0", "app-key-invalid"),
        ("0123456789abcdef0123456789abcde-", "app-key-invalid"),
        (f"MOOMOO_APP_KEY={KEY} extra", "app-key-invalid"),
    ],
)
def test_bad_key_files_are_rejected_without_echoing_the_value(tmp_path, text, reason):
    path = write(tmp_path / "key.txt", text)
    with pytest.raises(FeedError, match=reason) as exc:
        load_app_key(path)
    message = str(exc.value)
    assert str(path) in message
    for secret in (KEY, OTHER, KEY[:-1]):
        assert secret not in message


def test_missing_file_names_the_path(tmp_path):
    missing = tmp_path / "absent"
    with pytest.raises(FeedError, match="app-key-file-unreadable") as exc:
        load_app_key(missing)
    assert str(missing) in str(exc.value)


def test_default_key_file_is_optional(monkeypatch, tmp_path):
    default = tmp_path / ".ceres" / "moomoo-app-key"
    monkeypatch.setattr(app_key_module, "DEFAULT_APP_KEY_FILE", default)
    assert resolve_app_key_file(None) is None
    default.parent.mkdir()
    write(default, KEY)
    assert resolve_app_key_file(None) == default
    explicit = tmp_path / "elsewhere.txt"
    assert resolve_app_key_file(explicit) == explicit


class FakeSysConfig:
    def __init__(self):
        self.calls: list[str] = []
        self.token = ""

    def get_token(self):
        return self.token

    def set_token(self, token):
        self.calls.append("<cleared>" if not token else "<set>")
        self.token = token or ""
        self.seen = token


class Frame:
    def to_dict(self, *, orient):
        return [fixture_row("US..SPX")]


def install_fake_sdk(monkeypatch, events, *, fail_snapshot=False, real_token=False):
    config = FakeSysConfig()

    class Context:
        def __init__(self, **kwargs):
            assert kwargs["is_async_connect"] is True
            events.append(("open", config.token if real_token else bool(config.token)))

        def set_sync_query_connect_timeout(self, timeout):
            events.append(("timeout", timeout))

        def get_market_snapshot(self, codes):
            if fail_snapshot:
                return -1, f"Unauthorized token={config.token}"
            return 0, Frame()

        def close(self):
            events.append(("close", None))

    monkeypatch.setitem(
        sys.modules,
        "moomoo",
        SimpleNamespace(OpenQuoteContext=Context, RET_OK=0, SysConfig=config),
    )
    return config


def test_token_is_set_before_context_and_cleared_on_close(monkeypatch, tmp_path):
    events: list = []
    config = install_fake_sdk(monkeypatch, events, real_token=True)
    gateway = _SdkGateway(load_config(), write(tmp_path / "k", f"MOOMOO_APP_KEY={KEY}"))
    gateway.snapshot(("US..SPX",))
    assert events == [("open", KEY), ("timeout", 5)]
    gateway.close()
    assert config.token == ""
    assert events[-1] == ("close", None)


def test_without_key_file_the_token_is_never_touched(monkeypatch):
    events: list = []
    config = install_fake_sdk(monkeypatch, events)
    gateway = _SdkGateway(load_config())
    gateway.snapshot(("US..SPX",))
    gateway.close()
    assert config.calls == []


def make_client(app_key_file):
    return MoomooFeed(
        config=load_config(),
        capabilities=load_yaml_model(
            ROOT / "config/source-capabilities.yaml", SourceCapabilityMatrix
        ),
        entitlements=load_yaml_model(
            ROOT / "config/entitlements.yaml", EntitlementRegistry
        ),
        registry=load_registry(),
        code_version="a" * 40,
        clock_ns=lambda: NOW,
        app_key_file=app_key_file,
    )


@pytest.mark.parametrize("failure", ["unauthorized", "bad-key-file"])
def test_key_never_appears_in_output_logs_or_errors(
    monkeypatch, tmp_path, capsys, caplog, failure
):
    monkeypatch.setattr(
        feed_module, "PROCESS_LIMITER", SnapshotLimiter(clock_ns=lambda: 0)
    )
    events: list = []
    install_fake_sdk(
        monkeypatch, events, fail_snapshot=failure == "unauthorized", real_token=True
    )
    key_file = tmp_path / "app-key.txt"
    if failure == "bad-key-file":
        write(key_file, f"MOOMOO_APP_KEY={KEY}\nMOOMOO_APP_KEY={KEY}\n")
    else:
        write(key_file, KEY)
    from ceres_feed_moomoo import __main__ as cli

    monkeypatch.setattr(
        cli,
        "MoomooFeed",
        lambda **kwargs: make_client(kwargs["app_key_file"]),
    )
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "feed",
            "--dry-run",
            "--code-version",
            "a" * 40,
            "--governance-dir",
            str(ROOT / "config"),
            "--app-key-file",
            str(key_file),
        ],
    )
    caplog.set_level(logging.DEBUG)
    code = cli.main()
    captured = capsys.readouterr()
    blob = captured.out + captured.err + caplog.text
    assert KEY not in blob
    assert code in (0, 2)
    if failure == "bad-key-file":
        assert "app-key-ambiguous" in captured.out
    # Direct API path as well: diagnostics repr/str must not carry the key.
    client = make_client(key_file)
    result = client.probe(correlation_id="corr:app-key")
    client.close()
    assert KEY not in repr(result) + str(result) + result.model_dump_json()


def test_import_with_app_key_module_does_not_load_sdk():
    # Keep the parent environment: Windows needs USERPROFILE/SYSTEMROOT, and
    # the module resolves its default key path from the home directory.
    env = {**os.environ, "PYTHONPATH": str(ROOT / "src")}
    subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys, ceres_feed_moomoo.app_key; assert 'moomoo' not in sys.modules",
        ],
        check=True,
        env=env,
        timeout=30,
    )
