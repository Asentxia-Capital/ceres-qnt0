"""Read-only quant assistant: loopback client, tools, guard, and local model."""

from __future__ import annotations

import importlib.util
import json
import sys
import tomllib
from collections.abc import Mapping
from decimal import Decimal
from pathlib import Path
from types import ModuleType

import pytest

from ceres_adk_assistant import SYSTEM_INSTRUCTION, build_adk_agent, root_agent
from ceres_adk_assistant.agent import LocalLlmAssistant
from ceres_adk_assistant.bridge_client import (
    BridgeClient,
    BridgeClientError,
    _RefuseRedirect,
    transfer,
    validate_bridge_url,
    validate_llm_url,
)
from ceres_adk_assistant.output_guard import apply_output_guard
from ceres_adk_assistant.tools import AssistantError, ToolSession
from ceres_bridge.models import (
    HealthResponse,
    SpxLevels,
    SpxStateFrame,
    SpxwLadderResponse,
    SpxwPlanResponse,
)
from ceres_contracts.authority import AuthorityBoundary
from ceres_features.ood import NoveltyDecision
from ceres_features.price_structure import SessionOHLC, SwingPivot
from ceres_guardian.models import WatchdogAlert

ROOT = Path(__file__).resolve().parents[1]
ENV = {"GOOGLE_GENAI_USE_ENTERPRISE": "TRUE"}


def _watchdog() -> WatchdogAlert:
    return WatchdogAlert(
        alert_id="watchdog:assistant-test",
        as_of_ts=100,
        code_version="a" * 40,
        state="LIVE",
        process_state="live",
        feed_state="live",
        automated_monitoring_available=True,
        owner_must_check_broker_directly=False,
        detail="watching",
    )


def _novelty(**updates: object) -> NoveltyDecision:
    payload: dict[str, object] = {
        "status": "OK",
        "modified_z": Decimal("0.1"),
        "reason_codes": (),
        "reference_count": 10,
        "current_bar_index": 3,
        "current_excluded": True,
    }
    payload.update(updates)
    return NoveltyDecision.model_validate(payload)


def _frame(sentinel: str = "GREEN", *, ood: bool = False) -> SpxStateFrame:
    novelty = _novelty()
    if ood:
        novelty = _novelty(
            status="OOD_ABSTAIN",
            modified_z=Decimal("9"),
            reason_codes=("MODIFIED_Z_LIMIT",),
        )
    return SpxStateFrame(
        frame_id="spx-frame:" + "ab" * 32,
        as_of_utc=100,
        source_time_utc=100,
        correlation_id="corr-assistant",
        spx_price=Decimal("5812.25"),
        price_origin="completed-bar",
        levels=SpxLevels(
            orb_high=Decimal("5820"),
            orb_low=Decimal("5800"),
            orb_width=Decimal("20"),
            prior_day=SessionOHLC(
                open=Decimal("5790"),
                high=Decimal("5830"),
                low=Decimal("5780"),
                close=Decimal("5810"),
                previous_close=Decimal("5775"),
            ),
            swings=(
                SwingPivot(
                    side="high",
                    pivot_index=1,
                    confirmed_index=2,
                    available_time_utc=100,
                    value=Decimal("5833"),
                ),
            ),
        ),
        breakout_state=2,
        novelty=novelty,
        ood_novelty=ood,
        sentinel=sentinel,  # type: ignore[arg-type]
    )


def _health(sentinel: str = "GREEN") -> HealthResponse:
    return HealthResponse(sentinel=sentinel, watchdog=_watchdog())  # type: ignore[arg-type]


def _dump(model: object) -> bytes:
    return json.dumps(model.model_dump(mode="json")).encode("utf-8")  # type: ignore[attr-defined]


def _bodies(
    *,
    sentinel: str = "GREEN",
    ood: bool = False,
    state: bytes | None = None,
) -> dict[str, bytes]:
    ladder = SpxwLadderResponse(
        status="abstain",
        reason="stale-feed",
        sentinel="GREEN",
    )
    plan = SpxwPlanResponse(
        status="refused",
        reason="sentinel-not-green",
        sentinel="RED",
        correlation_id="corr-plan",
    )
    return {
        "/v1/health": _dump(_health(sentinel)),
        "/v1/spx/state": state
        if state is not None
        else _dump(_frame(sentinel, ood=ood)),
        "/v1/spxw/ladder": _dump(ladder),
        "/v1/spxw/plan": _dump(plan),
    }


def _client(bodies: Mapping[str, bytes], **kwargs: object) -> BridgeClient:
    def transport(url: str, timeout: float) -> tuple[int, bytes]:
        assert timeout == kwargs.get("timeout", 5.0)
        path = url.removeprefix("http://127.0.0.1:8765")
        assert path in bodies
        return 200, bodies[path]

    return BridgeClient(
        "http://127.0.0.1:8765",
        environment=ENV,
        transport=transport,
        timeout=kwargs.get("timeout", 5.0),  # type: ignore[arg-type]
    )


def _session(**frame_kwargs: object) -> ToolSession:
    return ToolSession(_client(_bodies(**frame_kwargs)), ENV)  # type: ignore[arg-type]


def _tool_call(name: str, arguments: str, call_id: str = "call-1") -> bytes:
    return json.dumps(
        {
            "choices": [
                {
                    "message": {
                        "role": "assistant",
                        "content": None,
                        "tool_calls": [
                            {
                                "id": call_id,
                                "type": "function",
                                "function": {"name": name, "arguments": arguments},
                            }
                        ],
                    }
                }
            ]
        }
    ).encode("utf-8")


def _text(content: str) -> bytes:
    return json.dumps(
        {"choices": [{"message": {"role": "assistant", "content": content}}]}
    ).encode("utf-8")


@pytest.mark.parametrize(
    "url",
    [
        "http://0.0.0.0:8765",
        "http://10.1.2.3:8765",
        "http://192.168.173.101:8765",
        "http://example.com:8765",
        "https://8.8.8.8/v1",
        "http://127.0.0.2:8765",
        "ftp://127.0.0.1:8765",
        "http://user@127.0.0.1:8765",
        "http://127.0.0.1:8765/theta",
        "http://127.0.0.1:8765?x=1",
        "http://127.0.0.1:25503",
        "http://[::1]:25503",
        "http://localhost:25503",
        "",
        "not a url",
    ],
)
def test_bridge_url_rejects_non_loopback(url: str) -> None:
    def transport(url: str, timeout: float) -> tuple[int, bytes]:
        raise AssertionError(url)

    with pytest.raises(ValueError, match="loopback|ThetaTerminal"):
        validate_bridge_url(url)
    with pytest.raises(ValueError, match="loopback|ThetaTerminal|credential"):
        BridgeClient(url, environment=ENV, transport=transport)


def test_bridge_url_accepts_loopback_http_and_https() -> None:
    assert validate_bridge_url("http://127.0.0.1:8765") == "http://127.0.0.1:8765"
    assert validate_bridge_url("http://localhost:8765/") == "http://localhost:8765"
    assert validate_bridge_url("http://LOCALHOST:8765") == "http://localhost:8765"
    assert validate_bridge_url("http://[::1]:8765") == "http://[::1]:8765"
    assert validate_bridge_url("https://127.0.0.1:8765") == "https://127.0.0.1:8765"


def test_llm_url_allows_lan_and_refuses_theta_and_bridge() -> None:
    assert (
        validate_llm_url("http://192.168.173.101:8888/v1")
        == "http://192.168.173.101:8888/v1"
    )
    with pytest.raises(ValueError, match="ThetaTerminal"):
        validate_llm_url("http://127.0.0.1:25503/v1")
    with pytest.raises(ValueError, match="bridge"):
        validate_llm_url("http://127.0.0.1:8765")


def test_startup_scans_the_supplied_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[Mapping[str, str]] = []

    def spy(environment: Mapping[str, str], **_kwargs: object) -> AuthorityBoundary:
        seen.append(environment)
        return AuthorityBoundary()

    monkeypatch.setattr(
        "ceres_adk_assistant.bridge_client.assert_authority_boundary", spy
    )
    monkeypatch.setattr("ceres_adk_assistant.agent.assert_authority_boundary", spy)
    monkeypatch.setattr("ceres_adk_assistant.tools.assert_authority_boundary", spy)
    BridgeClient(
        "http://127.0.0.1:8765",
        environment={"CERES_READ_ONLY_ACCESS_TOKEN": "synthetic"},
        transport=lambda _url, _timeout: (200, b"null"),
    )
    assert seen[0]["CERES_READ_ONLY_ACCESS_TOKEN"] == "synthetic"


def test_startup_reads_the_process_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, object] = {}

    def spy(environment: object, **_kwargs: object) -> AuthorityBoundary:
        seen["environment"] = environment
        return AuthorityBoundary()

    monkeypatch.setattr(
        "ceres_adk_assistant.bridge_client.assert_authority_boundary", spy
    )
    BridgeClient(
        "http://127.0.0.1:8765",
        transport=lambda _url, _timeout: (200, b"null"),
    )
    assert seen["environment"] is __import__("os").environ


def test_startup_rejects_order_capable_and_api_key_names() -> None:
    with pytest.raises(ValueError, match="credential"):
        BridgeClient(
            "http://127.0.0.1:8765",
            environment={"BROKER_TOKEN": "synthetic"},
        )
    with pytest.raises(ValueError, match="credential"):
        build_adk_agent(environment={"GOOGLE_API_KEY": "synthetic"})


def test_client_parses_bridge_models_and_null_state() -> None:
    client = _client(_bodies())
    assert client.get_health().sentinel == "GREEN"
    frame = client.get_spx_state()
    assert frame is not None
    assert frame.spx_price == Decimal("5812.25")
    assert client.get_ladder().status == "abstain"
    assert client.get_plan().status == "refused"
    empty = BridgeClient(
        "http://127.0.0.1:8765",
        environment=ENV,
        transport=lambda _url, _timeout: (200, b"null"),
    )
    assert empty.get_spx_state() is None


def test_client_rejects_bad_status_and_bad_json() -> None:
    down = BridgeClient(
        "http://127.0.0.1:8765",
        environment=ENV,
        transport=lambda _url, _timeout: (503, b"down"),
    )
    with pytest.raises(BridgeClientError, match="status"):
        down.get_health()
    broken = BridgeClient(
        "http://127.0.0.1:8765",
        environment=ENV,
        transport=lambda _url, _timeout: (200, b"{"),
    )
    with pytest.raises(BridgeClientError, match="json"):
        broken.get_health()


def test_transfer_get_is_read_only(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, object] = {}

    class _Response:
        status = 200

        def geturl(self) -> str:
            return str(captured["url"])

        def read(self, _limit: int) -> bytes:
            return b"{}"

        def __enter__(self) -> _Response:
            return self

        def __exit__(self, *_args: object) -> bool:
            return False

    class _Opener:
        def open(self, request: object, timeout: float) -> _Response:
            captured["method"] = request.get_method()  # type: ignore[attr-defined]
            captured["timeout"] = timeout
            captured["url"] = request.full_url  # type: ignore[attr-defined]
            captured["data"] = request.data  # type: ignore[attr-defined]
            return _Response()

    def fake_build(*handlers: object) -> _Opener:
        captured["handlers"] = handlers
        return _Opener()

    monkeypatch.setattr("ceres_adk_assistant.bridge_client.build_opener", fake_build)
    status, body = transfer("GET", "http://127.0.0.1:8765/v1/health", 1.5)
    assert (status, body) == (200, b"{}")
    assert captured["method"] == "GET"
    assert captured["data"] is None
    assert captured["timeout"] == 1.5
    names = [type(handler).__name__ for handler in captured["handlers"]]  # type: ignore[union-attr]
    assert "ProxyHandler" in names
    assert "_RefuseRedirect" in names
    with pytest.raises(BridgeClientError, match="redirect"):
        _RefuseRedirect().redirect_request(None, None, 302, "moved", {}, "http://x")


def test_transfer_refuses_theta_bridge_and_external_without_network(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def explode(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("network opened")

    monkeypatch.setattr("ceres_adk_assistant.bridge_client.build_opener", explode)
    with pytest.raises(BridgeClientError, match="ThetaTerminal"):
        transfer("POST", "http://127.0.0.1:25503/v1/chat/completions", 1.0, b"{}")
    with pytest.raises(BridgeClientError, match="bridge"):
        transfer("POST", "http://127.0.0.1:8765/v1/health", 1.0, b"{}")
    with pytest.raises(ValueError, match="non-loopback"):
        transfer("GET", "http://10.1.2.3:8765/v1/health", 1.0)


def test_read_tools_and_exact_chart_commands() -> None:
    session = _session()
    health = session.get_data_health()
    state = session.get_spx_state()
    levels = session.get_levels()
    breakout = session.get_breakout_state()
    ladder = session.get_spxw_ladder()
    plan = session.get_spxw_plan()
    assert health["sentinel"] == "GREEN"
    assert state["spx_price"] == "5812.25"
    assert levels["levels"]["orb_high"] == "5820"  # type: ignore[index]
    assert breakout["breakout_state"] == 2
    assert ladder["status"] == "abstain"
    assert plan["status"] == "refused"
    with pytest.raises(AssistantError, match="sentinel"):
        session.draw_level("5812.25", "spot")
    assert session.clear_drawings() == {"command": "clear_drawings"}


def test_draw_level_accepts_only_verified_green_prices() -> None:
    session = _session()
    session.get_spx_state()
    session.get_spxw_ladder()
    assert session.draw_level("5812.25", "spot") == {
        "command": "draw_level",
        "price": "5812.25",
        "label": "spot",
    }
    assert session.draw_level("5820") == {
        "command": "draw_level",
        "price": "5820",
        "label": "",
    }
    assert session.draw_level("5812.250", "again")["price"] == "5812.25"
    with pytest.raises(AssistantError, match="unverified price"):
        session.draw_level("4242.5")
    with pytest.raises(AssistantError, match="unverified price"):
        session.draw_level("0.1")
    with pytest.raises(AssistantError, match="unverified price"):
        session.draw_level("not-a-price")


def test_draw_level_refuses_non_green_and_novelty() -> None:
    amber = _session(sentinel="AMBER")
    amber.get_spx_state()
    with pytest.raises(AssistantError, match="sentinel"):
        amber.draw_level("5812.25")
    novel = _session(ood=True)
    novel.get_levels()
    with pytest.raises(AssistantError, match="novelty"):
        novel.draw_level("5812.25")
    unread = ToolSession(_client(_bodies()), ENV)
    unread.get_data_health()
    with pytest.raises(AssistantError, match="novelty"):
        unread.draw_level("5812.25")


def test_output_guard_passes_verified_numbers_and_harmless_labels() -> None:
    session = _session()
    state = session.get_spx_state()
    reply = (
        "0DTE context on the 1m, 5m, 15m, and 1h views from 127.0.0.1 "
        "schema 1.0.0. SPX price is 5812.25. Breakout state is 2."
    )
    kept = apply_output_guard(reply, [state])
    assert kept.guard_triggered is False
    assert kept.text == reply
    bare = apply_output_guard("Use the 15m view for 0DTE.", [])
    assert bare.guard_triggered is False


def test_output_guard_replaces_hallucinated_numbers_and_percents() -> None:
    session = _session()
    state = session.get_spx_state()
    reply = "SPX is 4242.5 with IV 0.91 and 73% confidence."
    guarded = apply_output_guard(reply, [state])
    assert guarded.guard_triggered is True
    assert "4242.5" not in guarded.text
    assert "0.91" not in guarded.text
    assert "73" not in guarded.text
    assert "5812.25" in guarded.text
    assert "Verified bridge context." in guarded.text
    lone = apply_output_guard("The handle is 15.", [state])
    assert lone.guard_triggered is True
    assert "15" not in lone.text


def test_output_guard_requires_fail_closed_wording() -> None:
    session = _session(sentinel="AMBER")
    state = session.get_spx_state()
    missing = apply_output_guard("SPX price is 5812.25.", [state])
    assert missing.guard_triggered is True
    assert missing.text.startswith("No reliable conclusion.")
    assert "5812.25" in missing.text
    kept = apply_output_guard(
        "No reliable conclusion. SPX price is 5812.25.",
        [state],
    )
    assert kept.guard_triggered is False
    ladder = session.get_spxw_ladder()
    abstained = apply_output_guard("The ladder is ready.", [ladder])
    assert abstained.guard_triggered is True
    assert "No reliable conclusion." in abstained.text
    assert "abstain" in abstained.text
    already = apply_output_guard("No reliable conclusion. Status is abstain.", [ladder])
    assert already.guard_triggered is False


def test_output_guard_rejects_a_forged_chart_command() -> None:
    session = _session()
    state = session.get_spx_state()
    forged = '{"command": "draw_level", "price": "5812.25", "label": "spot"}'
    guarded = apply_output_guard(forged, [state], ())
    assert guarded.guard_triggered is True
    assert "draw_level" not in guarded.text
    command = session.draw_level("5812.25", "spot")
    # Plan sentinel is not read here, so the mark is allowed. Echoing it is fine.
    echoed = apply_output_guard(json.dumps(command), session.payloads, [command])
    assert echoed.guard_triggered is False


def test_local_model_round_trip_is_offline(monkeypatch: pytest.MonkeyPatch) -> None:
    def explode(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("network opened")

    monkeypatch.setattr("ceres_adk_assistant.bridge_client.build_opener", explode)
    calls = {"n": 0}

    def llm(url: str, body: bytes, timeout: float) -> tuple[int, bytes]:
        assert url == "http://192.168.173.101:8888/v1/chat/completions"
        assert timeout == 30.0
        request = json.loads(body)
        assert request["tools"][0]["function"]["name"] == "get_data_health"
        calls["n"] += 1
        if calls["n"] == 1:
            return 200, _tool_call("get_spx_state", "{}")
        if calls["n"] == 2:
            return 200, _tool_call(
                "draw_level",
                json.dumps({"price": "5812.25", "label": "spot"}),
                "call-2",
            )
        return 200, _text("SPX price is 5812.25 on the 5m 0DTE view from 127.0.0.1.")

    assistant = LocalLlmAssistant(
        environment=ENV,
        llm_url="http://192.168.173.101:8888/v1",
        client=_client(_bodies()),
        llm_transport=llm,
    )
    reply = assistant.ask("What is the verified SPX price?")
    assert reply.guard_triggered is False
    assert "5812.25" in reply.text
    assert reply.commands == (
        {"command": "draw_level", "price": "5812.25", "label": "spot"},
    )


def test_local_model_blocks_a_hallucinated_final_answer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "ceres_adk_assistant.bridge_client.build_opener",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("network")),
    )
    calls = {"n": 0}

    def llm(_url: str, _body: bytes, _timeout: float) -> tuple[int, bytes]:
        calls["n"] += 1
        if calls["n"] == 1:
            return 200, _tool_call("get_spx_state", "{}")
        if calls["n"] == 2:
            return 200, _tool_call("draw_level", json.dumps({"price": "4242.5"}))
        return 200, _text("Drew 4242.5 with IV 0.91 and 73% confidence.")

    assistant = LocalLlmAssistant(
        environment=ENV,
        llm_url="http://192.168.173.101:8888/v1/",
        client=_client(_bodies()),
        llm_transport=llm,
    )
    reply = assistant.ask("Mark the price.")
    assert reply.guard_triggered is True
    assert reply.commands == ()
    assert "4242.5" not in reply.text
    assert "0.91" not in reply.text
    assert "73" not in reply.text
    assert "5812.25" in reply.text


def test_local_model_failure_is_fail_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "ceres_adk_assistant.bridge_client.build_opener",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("network")),
    )

    def llm(_url: str, _body: bytes, _timeout: float) -> tuple[int, bytes]:
        return 500, b"nope"

    assistant = LocalLlmAssistant(
        environment=ENV,
        llm_url="http://192.168.173.101:8888/v1",
        client=_client(_bodies()),
        llm_transport=llm,
    )
    reply = assistant.ask("Hello")
    assert reply.guard_triggered is True
    assert reply.text == "No reliable conclusion."
    assert reply.commands == ()


def _install_fake_adk(monkeypatch: pytest.MonkeyPatch, agent_cls: type | None) -> None:
    google = ModuleType("google")
    adk = ModuleType("google.adk")
    agents = ModuleType("google.adk.agents")
    google.adk = adk  # type: ignore[attr-defined]
    adk.agents = agents  # type: ignore[attr-defined]
    if agent_cls is not None:
        agents.Agent = agent_cls  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "google", google)
    monkeypatch.setitem(sys.modules, "google.adk", adk)
    monkeypatch.setitem(sys.modules, "google.adk.agents", agents)


def test_adk_factory_uses_a_mocked_agent(monkeypatch: pytest.MonkeyPatch) -> None:
    created: dict[str, object] = {}

    class _Agent:
        def __init__(self, **kwargs: object) -> None:
            created["kwargs"] = kwargs

    _install_fake_adk(monkeypatch, _Agent)
    agent = root_agent(environment=ENV)
    assert isinstance(agent, _Agent)
    kwargs = created["kwargs"]
    assert isinstance(kwargs, dict)
    assert kwargs["name"] == "ceres_quant_assistant"
    assert kwargs["model"] == "gemini-2.5-flash"
    assert kwargs["instruction"] is SYSTEM_INSTRUCTION
    names = [tool.__name__ for tool in kwargs["tools"]]  # type: ignore[union-attr]
    assert names == [
        "get_data_health",
        "get_spx_state",
        "get_levels",
        "get_breakout_state",
        "get_spxw_ladder",
        "get_spxw_plan",
        "draw_level",
        "clear_drawings",
    ]
    assert "implied volatility" in SYSTEM_INSTRUCTION
    assert "broker instruction" in SYSTEM_INSTRUCTION
    assert "No reliable conclusion" in SYSTEM_INSTRUCTION


def test_adk_factory_reports_a_missing_package(monkeypatch: pytest.MonkeyPatch) -> None:
    _install_fake_adk(monkeypatch, None)
    with pytest.raises(RuntimeError, match="google-adk"):
        build_adk_agent(environment=ENV)


def test_package_import_does_not_load_google_adk() -> None:
    assert "google.adk" not in sys.modules
    assert "google.adk.agents" not in sys.modules


def test_package_is_registered_and_authority_scanned() -> None:
    pyproject = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    packages = pyproject["tool"]["hatch"]["build"]["targets"]["wheel"]["packages"]
    assert "src/ceres_adk_assistant" in packages
    auth_path = ROOT / "tests" / "test_p1_auth.py"
    auth = auth_path.read_text(encoding="utf-8")
    block = auth.split("SCANNED_SOURCE_DIRS", 1)[1].split("FORBIDDEN", 1)[0]
    assert "ceres_adk_assistant" in block
    spec = importlib.util.spec_from_file_location("ceres_p1_auth_tests", auth_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module.scan_source_tree(ROOT / "src" / "ceres_adk_assistant")
    source = "\n".join(
        path.read_text(encoding="utf-8")
        for path in (ROOT / "src" / "ceres_adk_assistant").rglob("*.py")
    )
    for token in ("transmit=True", "place_order", "submit_order", "25503/v3"):
        assert token not in source
