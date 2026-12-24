"""Offline admission reporting and native HTTP diagnostics use synthetic data."""

import datetime as dt
import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest

from ceres_contracts.provider_governance import (
    EntitlementRegistry,
    TimestampContractRegistry,
    load_yaml_model,
)
from ceres_feed_moomoo.readiness import admission_report, main

ROOT = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location(
    "desktop_probe", ROOT / "scripts" / "diagnose_moomoo_desktop.py"
)
probe = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(probe)


def row():
    wall = "2026-12-21 09:35:00"
    return {
        "time": wall,
        "timestamp": dt.datetime(
            2026, 12, 21, 9, 35, tzinfo=ZoneInfo("America/New_York")
        ).timestamp(),
        "is_blank": False,
        "open_price": 100,
        "high_price": 102,
        "low_price": 99,
        "close_price": 101,
    }


def test_config_report_identifies_actual_gaps_without_granting_anything():
    entitlements = load_yaml_model(
        ROOT / "config" / "entitlements.yaml", EntitlementRegistry
    )
    contracts = load_yaml_model(
        ROOT / "config" / "timestamp-contracts.yaml", TimestampContractRegistry
    )
    report = admission_report(entitlements, contracts, as_of_utc=1798000000000000000)
    assert report["canonical_admission"] == "blocked"
    assert report["live_activation_allowed"] is False
    assert report["execution_allowed"] is False
    assert set(report["reason_codes"]) >= {
        "storage-right-unapproved-or-expired",
        "display-right-unapproved-or-expired",
        "retention-right-unapproved-or-expired",
        "cash-index-session-mapping-unapproved",
        "timestamp-contract-bar-unverified-or-expired",
        "timestamp-contract-index-level-unverified-or-expired",
    }


def test_report_config_failure_does_not_echo_input(tmp_path, capsys):
    (tmp_path / "entitlements.yaml").write_text("secret-private-input")
    assert main(["--config-root", str(tmp_path)]) == 2
    assert "secret-private-input" not in capsys.readouterr().out


def test_http_summary_has_no_prices_and_does_not_claim_stamp_or_rights():
    result = probe.summarize({"kl_list": [row()], "next_req_key": "private-page-token"})
    assert result["first_time"] == "2026-12-21 09:35:00"
    assert result["epoch_unit"] == "seconds"
    assert result["more_pages"] is True
    assert result["canonical_admission"] == "blocked"
    assert "private-page-token" not in str(result)
    assert not any("price" in key for key in result)


@pytest.mark.parametrize(
    "field,value",
    [
        ("timestamp", 1797863700000),
        ("timestamp", True),
        ("time", "2026-03-08 02:30:00"),
        ("is_blank", True),
        ("open_price", "100"),
        ("open_price", float("nan")),
        ("low_price", 105),
    ],
)
def test_http_invalid_clock_units_dst_or_fields_refuse(field, value):
    item = row()
    item[field] = value
    with pytest.raises(probe.ProbeError):
        probe.summarize({"kl_list": [item]})


def test_http_calls_only_history_and_closes_on_business_refusal(monkeypatch):
    calls = []

    class Connection:
        def __init__(self, host, port, timeout):
            calls.append((host, port, timeout))

        def request(self, method, path, body, headers):
            assert headers["Authorization"] == "Bearer private-test-key"
            assert method == "POST" and path == "/api/history-kline"

        def getresponse(self):
            return SimpleNamespace(
                status=200,
                read=lambda limit: json.dumps(
                    {"ret_type": -1, "ret_msg": "private-provider-text"}
                ).encode(),
            )

        def close(self):
            calls.append("closed")

    monkeypatch.setattr(probe.http.client, "HTTPConnection", Connection)
    with pytest.raises(probe.ProbeError, match="^desktop-business-refusal$"):
        probe.history_request("private-test-key", {})
    assert calls == [("127.0.0.1", 22222, 5), "closed"]


def test_diagnostic_requires_explicit_private_native_terminal(monkeypatch, capsys):
    monkeypatch.setattr(
        probe, "history_request", lambda *args: pytest.fail("unexpected network")
    )
    monkeypatch.setattr(
        probe.getpass, "getpass", lambda *args: pytest.fail("unexpected key prompt")
    )
    assert probe.main([]) == 2
    assert "native-private-terminal-opt-in-required" in capsys.readouterr().out
