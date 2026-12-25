import datetime as dt
import json
from dataclasses import replace
from pathlib import Path

import pytest
from test_spx_live_canonical import NOW, policy

from ceres_feed_moomoo import live
from ceres_feed_moomoo.models import FeedError
from ceres_registry import load_registry
from ceres_registry.errors import CalendarCoverageError

CANDIDATE = Path(__file__).resolve().parents[1] / "config" / "spx-runtime-candidate"
FIVE_MINUTES_NS = 300_000_000_000


@pytest.fixture
def candidate():
    files = live.PolicyFiles(
        CANDIDATE,
        CANDIDATE / "purposes.yaml",
        CANDIDATE / "runtime-review.yaml",
        CANDIDATE / "registry",
    )
    return files, files.load()


def utc_ns(value):
    return int(dt.datetime.fromisoformat(value).timestamp()) * 1_000_000_000


def test_candidate_refuses_before_side_effects(
    candidate, monkeypatch, tmp_path, capsys
):
    files, authority = candidate
    assert authority.permission.symbol == "US..SPX"
    assert authority.permission.delivery == "unknown"
    assert authority.permission.verification_status == "unverified"
    assert {grant.decision for grant in authority.purposes.grants} == {"unknown"}
    assert all(
        not contract.strict_replay_eligible for contract in authority.contracts.values()
    )
    assert files.review_model.sampling_review is None
    assert not files.review_model.recovery_evidence

    def unexpected(*args, **kwargs):
        pytest.fail(
            "Preflight attempted a credential, provider, storage or server action"
        )

    for attr in (
        "MoomooSpxStreamGateway",
        "GovernedSpxSink",
        "BridgeStore",
        "create_app",
    ):
        monkeypatch.setattr(live, attr, unexpected)
    monkeypatch.setattr(live.getpass, "getpass", unexpected)
    root = tmp_path / "nonexistent"
    assert (
        live.main(
            [
                "--check-only",
                "--config-root",
                str(CANDIDATE),
                "--purpose-policy",
                str(CANDIDATE / "purposes.yaml"),
                "--runtime-review",
                str(CANDIDATE / "runtime-review.yaml"),
                "--registry-root",
                str(CANDIDATE / "registry"),
                "--storage-root",
                str(root),
            ]
        )
        == 2
    )
    output = capsys.readouterr()
    assert json.loads(output.out) == {
        "status": "refused",
        "reason": "spx-sdk-permission-binding-unverified",
    }
    assert not output.err
    assert not root.exists()


@pytest.mark.parametrize(
    ("day", "open_hm", "close_hm", "slots"),
    [
        ("2026-12-23", "14:30", "21:00", 78),
        ("2026-12-24", "14:30", "18:00", 42),
        ("2027-07-06", "13:30", "20:00", 78),
        ("2027-11-26", "14:30", "18:00", 42),
        ("2027-12-23", "14:30", "21:00", 78),
    ],
)
def test_cash_session_utc_bounds(candidate, day, open_hm, close_hm, slots):
    _, authority = candidate
    bounds = authority.registry.rth_bounds_utc("SPX", dt.date.fromisoformat(day), NOW)
    assert bounds == (
        utc_ns(f"{day}T{open_hm}:00+00:00"),
        utc_ns(f"{day}T{close_hm}:00+00:00"),
    )
    assert bounds[1] - bounds[0] == slots * FIVE_MINUTES_NS


@pytest.mark.parametrize(
    "day", ["2026-12-25", "2026-12-26", "2027-07-05", "2027-12-24"]
)
def test_cash_session_closed(candidate, day):
    _, authority = candidate
    assert (
        authority.registry.rth_bounds_utc("SPX", dt.date.fromisoformat(day), NOW)
        is None
    )


def test_cash_calendar_is_bounded_and_separate(candidate):
    _, authority = candidate
    with pytest.raises(CalendarCoverageError):
        authority.registry.rth_bounds_utc("SPX", dt.date(2028, 1, 3), NOW)
    cash = authority.registry.select_instrument("SPX", NOW).document
    assert (cash.product_type, cash.source_symbol) == ("index", "US..SPX")
    assert (
        load_registry().select_instrument("SPX", NOW).document.product_type == "option"
    )


@pytest.mark.parametrize(
    ("kind", "raw", "offset"),
    [
        ("bar", {"time_key": "2026-12-23 10:00:00"}, 0),
        ("index-level", {"update_time": "2026-12-23 10:00:00.125"}, 125_000_000),
    ],
)
def test_candidate_timestamp_mappings_with_synthetic_authority(
    candidate, kind, raw, offset
):
    _, draft = candidate
    synthetic = policy()
    verified_contracts = {
        key: contract.model_copy(
            update={
                "strict_replay_eligible": True,
                "verification_status": "verified",
                "reviewed_at_utc": NOW - 1,
                "expires_at_utc": NOW + FIVE_MINUTES_NS,
            }
        )
        for key, contract in draft.contracts.items()
    }
    authority = replace(
        synthetic, registry=draft.registry, contracts=verified_contracts
    )
    event = utc_ns("2026-12-23T15:00:00+00:00") + offset
    receipt = event + 700_000_000
    available = receipt + 2_000_000
    assert authority.clocks(kind, raw, event, receipt, available) == (
        event,
        receipt,
        receipt,
        available,
    )
    with pytest.raises(FeedError, match="stream-canonical-clock-mismatch"):
        authority.clocks(kind, raw, event + 1, receipt, available)
