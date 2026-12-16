"""Hermes `clarify` renders as interactive `prompt_user` UI on this channel."""

from __future__ import annotations

import asyncio
import json
import time
from types import SimpleNamespace

import pytest

import gateway_adapter
import tools as ygg_tools

from fakes import FakeServer
from test_gateway_adapter import KEY, add_session, make_adapter, make_service


class FakeClarifyGateway:
    """Stand-in for Hermes' `approval.clarify_gateway` module."""

    CANCELLED = "\x00cancelled"
    SKIPPED = "\x00skipped"

    def __init__(self, multi_select: bool = False) -> None:
        self.pending = SimpleNamespace(multi_select=multi_select)
        self.resolved: list[tuple[str, str]] = []

    def get_pending(self, clarify_id: str):
        return self.pending

    def resolve_gateway_clarify(self, clarify_id: str, response: str) -> bool:
        self.resolved.append((clarify_id, response))
        return True


def _fake_gateway(monkeypatch, *, multi_select: bool = False) -> FakeClarifyGateway:
    fake = FakeClarifyGateway(multi_select=multi_select)
    monkeypatch.setattr(gateway_adapter, "_gateway_clarify", lambda: fake, raising=False)
    return fake


def _setup(tmp_path):
    service = make_service(tmp_path)
    server = FakeServer()
    service.server = server
    adapter = make_adapter(service)
    adapter._server = server
    session = add_session(server)
    session.negotiated_features = frozenset({"generative-ui", "ui-control"})
    return adapter, service, session


@pytest.fixture(autouse=True)
def reset_service():
    gateway_adapter.ChannelService.reset_for_tests()
    yield
    gateway_adapter.ChannelService.reset_for_tests()


def _frames(session) -> list[dict]:
    return session.frames()


async def _wait_until_async(predicate, timeout: float = 1.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.005)
    raise AssertionError("condition was not reached before the timeout")


def _tool_frame(frames: list[dict]) -> dict:
    return next(
        frame
        for frame in frames
        if frame.get("type") == "tool" and frame.get("name") == "prompt_user"
    )


def _wait_frame(frames: list[dict]) -> dict:
    return next(frame for frame in frames if frame.get("type") == "tool_wait")


def _form_children(frame: dict) -> list[dict]:
    components = frame["arguments"]["components"]
    form = next(component for component in components if component["_type"] == "Form")
    return form["children"]


def _control(frame: dict, control_type: str) -> dict:
    return next(
        child for child in _form_children(frame) if child["_type"] == control_type
    )


async def _send_and_answer(monkeypatch, tmp_path, payload, **kwargs):
    fake = _fake_gateway(monkeypatch, multi_select=kwargs.pop("multi_select", False))
    adapter, service, session = _setup(tmp_path)
    await session.start()

    result = await adapter.send_clarify(
        chat_id=session.chat_id,
        question=kwargs.pop("question", "Pick a color"),
        choices=kwargs.pop("choices", ["Red", "Blue"]),
        clarify_id="clarify-1",
        session_key="session-1",
    )
    await _wait_until_async(
        lambda: any(f.get("type") == "tool_wait" for f in _frames(session))
    )

    frame = _tool_frame(_frames(session))
    wait = _wait_frame(_frames(session))
    assert service.resolve_ui_response(
        session,
        {
            "request_id": wait["request_id"],
            "tool_call_id": wait["tool_call_id"],
            "response_type": "answer",
            "payload": payload,
        },
    )
    await _wait_until_async(lambda: fake.resolved)
    return result, frame, session, fake


async def test_send_clarify_renders_prompt_user_and_resolves_choice(
    monkeypatch, tmp_path
):
    result, frame, session, fake = await _send_and_answer(
        monkeypatch, tmp_path, {"value": {"q0": "Blue"}}
    )

    assert result.success is True
    assert result.message_id == "clarify-1"
    assert frame["mode"] == "prompt_user"
    control = _control(frame, "RadioGroup")
    assert control["name"] == "q0"
    assert [option["value"] for option in control["options"]] == ["Red", "Blue"]
    assert control["defaultValue"] == "Red"
    assert fake.resolved == [("clarify-1", "Blue")]
    assert not any(f.get("type") == "delta" for f in _frames(session))


async def test_send_clarify_open_ended_returns_typed_text(monkeypatch, tmp_path):
    result, frame, _session, fake = await _send_and_answer(
        monkeypatch,
        tmp_path,
        {"value": {"q0": "hello there"}},
        question="What do you want?",
        choices=None,
    )

    assert result.success is True
    control = _control(frame, "Input")
    assert control["name"] == "q0"
    assert fake.resolved == [("clarify-1", "hello there")]


async def test_send_clarify_prefers_other_free_text(monkeypatch, tmp_path):
    _result, _frame, _session, fake = await _send_and_answer(
        monkeypatch,
        tmp_path,
        {"value": {"q0": "Red", "q0_other": "Green"}},
    )

    assert fake.resolved == [("clarify-1", "Green")]


async def test_send_clarify_multi_select_serializes_list(monkeypatch, tmp_path):
    _result, frame, _session, fake = await _send_and_answer(
        monkeypatch,
        tmp_path,
        {"value": {"q0": ["Red", "Blue"]}},
        multi_select=True,
    )

    control = _control(frame, "CheckboxGroup")
    assert control["name"] == "q0"
    assert json.loads(fake.resolved[0][1]) == ["Red", "Blue"]


async def test_send_clarify_skip_is_preserved(monkeypatch, tmp_path):
    _result, frame, _session, fake = await _send_and_answer(
        monkeypatch,
        tmp_path,
        {"value": gateway_adapter.CLARIFY_SKIP_VALUE},
    )

    skip = next(
        child
        for child in _form_children(frame)
        if child["_type"] == "Button"
        and child.get("_action", {}).get("value") == gateway_adapter.CLARIFY_SKIP_VALUE
    )
    assert skip["label"] == "Skip"
    assert fake.resolved == [("clarify-1", "\x00skipped")]


async def test_send_clarify_cancel_button_is_preserved(monkeypatch, tmp_path):
    _result, _frame, _session, fake = await _send_and_answer(
        monkeypatch,
        tmp_path,
        {"value": gateway_adapter.CLARIFY_CANCEL_VALUE},
    )

    assert fake.resolved == [("clarify-1", "\x00cancelled")]


async def test_retire_clarify_card_cancels_pending_ui(monkeypatch, tmp_path):
    fake = _fake_gateway(monkeypatch)
    adapter, service, session = _setup(tmp_path)
    await session.start()

    await adapter.send_clarify(
        chat_id=session.chat_id,
        question="Pick",
        choices=["Red", "Blue"],
        clarify_id="clarify-1",
        session_key="session-1",
    )
    await _wait_until_async(lambda: service.ui_call_count(session) == 1)

    await adapter.retire_clarify_card("clarify-1", "expired")
    assert service.ui_call_count(session) == 0
    assert any(f.get("type") == "tool_result" for f in _frames(session))
    await _wait_until_async(lambda: fake.resolved)
    assert fake.resolved == [("clarify-1", "\x00cancelled")]


async def test_send_clarify_announce_failure_falls_back(monkeypatch, tmp_path):
    fake = _fake_gateway(monkeypatch)
    adapter, service, session = _setup(tmp_path)
    await session.start()

    async def _reject(*_args, **_kwargs):
        return False

    session.emit_tool = _reject

    result = await adapter.send_clarify(
        chat_id=session.chat_id,
        question="Pick",
        choices=["Red", "Blue"],
        clarify_id="clarify-1",
        session_key="session-1",
    )

    assert result.success is False
    assert service.ui_call_count(session) == 0
    assert fake.resolved == []


async def test_send_clarify_without_active_stream_fails_closed(monkeypatch, tmp_path):
    _fake_gateway(monkeypatch)
    adapter, _service, _session = _setup(tmp_path)

    result = await adapter.send_clarify(
        chat_id="missing",
        question="Pick",
        choices=["Red"],
        clarify_id="clarify-1",
        session_key="session-1",
    )

    assert result.success is False
    assert result.error == "no active ygg stream"


async def test_send_clarify_cancellation_resolves_gateway(monkeypatch, tmp_path):
    fake = _fake_gateway(monkeypatch)
    adapter, service, session = _setup(tmp_path)
    await session.start()

    await adapter.send_clarify(
        chat_id=session.chat_id,
        question="Pick",
        choices=["Red", "Blue"],
        clarify_id="clarify-1",
        session_key="session-1",
    )
    await _wait_until_async(lambda: service.ui_call_count(session) == 1)

    service.cancel_session_ui_calls(session)
    await _wait_until_async(lambda: fake.resolved)

    assert fake.resolved == [("clarify-1", "\x00cancelled")]


class FakeApprovalGate:
    """Stand-in for Hermes' `approval.gate` module."""

    def __init__(self) -> None:
        self.resolved: list[tuple] = []
        self.observers: list[tuple] = []

    def resolve_gateway_approval_card(
        self, session_key, choice, request_id, *, actor_id=None
    ):
        self.resolved.append((session_key, choice, request_id, actor_id))
        return 1

    def observe_gateway_settle(self, session_key, request_id, callback):
        self.observers.append((session_key, request_id, callback))
        return True


async def test_exec_approval_renders_prompt_user_and_resolves_choice(tmp_path):
    adapter, service, session = _setup(tmp_path)
    await session.start()
    gate = FakeApprovalGate()
    service.core.approval_gateway = lambda: gate
    prompt = SimpleNamespace(
        chat_id=session.chat_id,
        session_key="session-1",
        text=(
            "⚠️ Hermes wants to run a command that needs your OK\n\n"
            "```\nhermes mcp add producthunt https://mcp.producthunt.com/mcp\n```\n\n"
            "Why it was flagged: Install MCP server 'producthunt'"
        ),
        actions=[
            ("Allow Once", "once", "primary"),
            ("Allow Session", "session", ""),
            ("Always Allow", "always", ""),
            ("Deny", "deny", "danger"),
        ],
        request_id="approval-req-1",
        command="hermes mcp add producthunt https://mcp.producthunt.com/mcp",
        description="Install MCP server 'producthunt'",
        smart_denied=False,
    )

    result = await adapter._send_exec_approval_prompt(prompt)

    assert result.success is True
    assert result.message_id == "approval-req-1"
    await _wait_until_async(
        lambda: any(f.get("type") == "tool_wait" for f in _frames(session))
    )
    frames = _frames(session)
    frame = _tool_frame(frames)
    wait = _wait_frame(frames)
    assert frame["arguments"]["question"] == "⚠️ Hermes wants to run a command that needs your OK"
    buttons = next(
        component
        for component in frame["arguments"]["components"]
        if component["_type"] == "Col"
    )["children"]
    assert [
        (button["label"], button["_action"]["value"]) for button in buttons
    ] == [
        ("Allow Once", "once"),
        ("Allow Session", "session"),
        ("Always Allow", "always"),
        ("Deny", "deny"),
    ]
    assert service.resolve_ui_response(
        session,
        {
            "request_id": wait["request_id"],
            "tool_call_id": wait["tool_call_id"],
            "response_type": "answer",
            "payload": {"value": "once"},
        },
    )
    await _wait_until_async(lambda: gate.resolved)
    assert gate.resolved == [("session-1", "once", "approval-req-1", KEY)]
    await _wait_until_async(
        lambda: any(
            f.get("type") == "tool_result"
            and f.get("tool_call_id") == "approval-req-1"
            for f in _frames(session)
        )
    )


def test_register_tools_does_not_shadow_clarify():
    class Ctx:
        def __init__(self):
            self.registrations = []
            self.manifest = object()

        def register_tool(self, **kwargs):
            self.registrations.append(kwargs)
            return object()

    ctx = Ctx()
    assert ygg_tools.register_tools(ctx) is True
    names = [registration["name"] for registration in ctx.registrations]
    assert {"ygg_present", "ygg_prompt_user", "ygg_render_spec"}.issubset(set(names))
    assert "clarify" not in names
