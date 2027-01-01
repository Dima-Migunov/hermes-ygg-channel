"""Platform registration, adapter routing, and prompt submission tests."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

import gateway_adapter
import transport
from fakes import (
    FakeBaseAdapter,
    FakeContext,
    FakeManager,
    FakeServer,
    MessageEvent,
    SendResult,
    install_fake_gateway,
)
from helpers import FakeWriter, free_port, public_key_hex, start_exchange, wait_until

KEY = "ab" * 32


@pytest.fixture(autouse=True)
def reset_service():
    gateway_adapter.ChannelService.reset_for_tests()
    yield
    gateway_adapter.ChannelService.reset_for_tests()


def make_service(tmp_path, *, manager=None) -> gateway_adapter.ChannelService:
    config = transport.ChannelConfig(
        state_dir=tmp_path, local_port=free_port(), turn_timeout=5.0
    )
    allowlist = transport.Allowlist(
        tmp_path / "allowlist.json", env_reader=lambda: ""
    )
    return gateway_adapter.ChannelService(
        config=config,
        allowlist=allowlist,
        manager_factory=lambda cfg: manager or FakeManager(),
    )


def make_adapter(service, base=FakeBaseAdapter, event_factory=MessageEvent):
    return gateway_adapter.build_adapter_class(
        service, base, "ygg", SendResult, event_factory
    )(None)


def add_session(server: FakeServer, *, session_id: str = "default", turn_timeout: float = 5.0):
    writer = FakeWriter()
    session = transport.StreamSession(
        writer,
        client_key=KEY,
        session_id=session_id,
        chat_id=f"{KEY}:{session_id}",
        turn_timeout=turn_timeout,
    )
    server.sessions[session.chat_id] = session
    return session


def test_register_adds_one_platform_and_three_commands(monkeypatch):
    install_fake_gateway(monkeypatch)
    ctx = FakeContext()

    gateway_adapter.register(ctx)

    assert len(ctx.platforms) == 1
    platform = ctx.platforms[0]
    assert platform["name"] == "ygg"
    assert platform["label"] == "Yggdrasil Channel"
    assert callable(platform["adapter_factory"])
    assert platform["check_fn"]()
    assert platform["validate_config"](None)
    assert platform["platform_hint"]
    assert platform["trusted_inbound"] is True
    names = {command["name"] for command in ctx.commands}
    assert {"ygg_info", "ygg_allow", "ygg_revoke"} <= names
    assert {"ygg-info", "ygg-allow", "ygg-revoke"} <= names


def test_register_omits_trusted_inbound_when_unsupported(monkeypatch):
    install_fake_gateway(monkeypatch, trusted_inbound=False)
    ctx = FakeContext()

    gateway_adapter.register(ctx)

    assert "trusted_inbound" not in ctx.platforms[0]


def test_register_migrates_legacy_state_when_platform_is_disabled(
    monkeypatch, tmp_path
):
    install_fake_gateway(monkeypatch)
    from transport_core import config as config_module

    for name in (
        "HERMES_YGG_STATE_DIR",
        "HERMES_YGG_BIN",
        "HERMES_YGG_FILES_DIR",
        "HERMES_YGG_ALLOWLIST",
    ):
        monkeypatch.delenv(name, raising=False)
    home = tmp_path / "hermes-home"
    plugin = home / "profiles" / "work" / "plugins" / "ygg-channel"
    plugin.mkdir(parents=True)
    (plugin / "ygg.key").write_text("ab" * 64 + "\n", encoding="utf-8")
    (plugin / "ygg.key").chmod(0o600)
    (plugin / "allowlist.json").write_text(
        '{"allowed_public_keys": []}', encoding="utf-8"
    )
    monkeypatch.setattr(config_module, "_PLUGIN_DIR", plugin)
    ctx = FakeContext()

    gateway_adapter.register(ctx)

    state_dir = home / "profiles" / "work" / "plugin-state" / "ygg-channel"
    assert (state_dir / "ygg.key").read_text(encoding="utf-8") == "ab" * 64 + "\n"
    assert (state_dir / "allowlist.json").is_file()
    assert not (plugin / "ygg.key").exists()
    service = gateway_adapter.ChannelService.get()
    assert service.manager is None
    assert service.server is None
    gateway_adapter.ChannelService.reset_for_tests()


async def test_connect_starts_the_manager_and_disconnect_is_idempotent(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(transport, "ChannelServer", FakeServer)
    manager = FakeManager()
    service = make_service(tmp_path, manager=manager)
    adapter = make_adapter(service)

    assert await adapter.connect() is True
    assert adapter.connected is True
    assert service.server is not None and service.server.running
    assert manager.started == 1

    await adapter.disconnect()
    await adapter.disconnect()

    assert adapter.connected is False
    assert manager.stopped == 1
    assert service.server is None


async def test_connect_returns_false_when_the_sidecar_fails(tmp_path, monkeypatch):
    monkeypatch.setattr(transport, "ChannelServer", FakeServer)
    service = make_service(tmp_path, manager=FakeManager(fail=True))
    adapter = make_adapter(service)

    assert await adapter.connect() is False
    assert adapter.connected is False
    assert service.server is None


async def test_prompt_becomes_one_message_event(tmp_path):
    service = make_service(tmp_path)
    adapter = make_adapter(service)
    handler = gateway_adapter.build_prompt_handler(service, adapter, MessageEvent)
    session = transport.StreamSession(
        FakeWriter(), client_key=KEY, session_id="default", chat_id=f"{KEY}:default"
    )

    await handler(transport.Prompt("default", "hello agent"), session, KEY)

    assert len(adapter.events) == 1
    event = adapter.events[0]
    assert event.text == "hello agent"
    assert event.source["chat_id"] == f"{KEY}:default"
    assert event.source["user_id"] == KEY


async def test_slow_gateway_turn_ends_with_timeout(tmp_path):
    class SlowAdapter(FakeBaseAdapter):
        async def handle_message(self, event):
            self.events.append(event)
            await asyncio.sleep(1)

    service = make_service(tmp_path)
    adapter = make_adapter(service, base=SlowAdapter)
    handler = gateway_adapter.build_prompt_handler(service, adapter, MessageEvent)
    session = add_session(FakeServer(), turn_timeout=0.05)
    writer_session = session

    await session.start()
    await session.run_turn(handler(transport.Prompt("default", "slow"), session, KEY))

    frames = writer_session.frames()
    assert [frame["type"] for frame in frames] == ["start", "error"]
    assert frames[-1]["message"] == transport.ERR_TIMEOUT
    assert len(adapter.events) == 1


def test_router_converts_cumulative_content_to_deltas():
    router = gateway_adapter.ResponseRouter()

    assert router.consume("c", "Hel") == "Hel"
    assert router.consume("c", "Hello") == "lo"
    assert router.consume("c", "Hel") == ""
    assert router.consume("c", "Hello world", final=True) == " world"
    assert router.mark_terminal("c") is True
    assert router.mark_terminal("c") is False
    assert router.consume("c", "after") == ""


async def test_streamed_preview_and_final_edit(tmp_path):
    service = make_service(tmp_path)
    server = FakeServer()
    service.server = server
    adapter = make_adapter(service)
    adapter._server = server
    session = add_session(server)
    await session.start()

    assert (await adapter.send(session.chat_id, "Hel", metadata={"expect_edits": True})).success
    assert (await adapter.edit_message(session.chat_id, "m", "Hello")).success
    assert (
        await adapter.edit_message(
            session.chat_id, "m", "Hello world", finalize=True
        )
    ).success

    frames = session.frames()
    assert [frame["type"] for frame in frames] == [
        "start",
        "delta",
        "delta",
        "delta",
        "done",
    ]
    assert "".join(
        frame["content"] for frame in frames if frame["type"] == "delta"
    ) == "Hello world"


async def test_fresh_final_send(tmp_path):
    service = make_service(tmp_path)
    server = FakeServer()
    service.server = server
    adapter = make_adapter(service)
    adapter._server = server
    session = add_session(server)
    await session.start()

    await adapter.send(session.chat_id, "Hel", metadata={"expect_edits": True})
    await adapter.send(session.chat_id, "Hello there", metadata={"notify": True})

    frames = session.frames()
    assert [frame["type"] for frame in frames] == ["start", "delta", "delta", "done"]
    assert "".join(
        frame["content"] for frame in frames if frame["type"] == "delta"
    ) == "Hello there"


async def test_non_streamed_single_send_is_final(tmp_path):
    service = make_service(tmp_path)
    server = FakeServer()
    service.server = server
    adapter = make_adapter(service)
    adapter._server = server
    session = add_session(server)
    await session.start()

    await adapter.send(session.chat_id, "single answer", metadata={"notify": True})

    frames = session.frames()
    assert [frame["type"] for frame in frames] == ["start", "delta", "done"]
    assert frames[1]["content"] == "single answer"


async def test_bare_notice_does_not_finalize_a_normal_turn(tmp_path):
    service = make_service(tmp_path)
    server = FakeServer()
    service.server = server
    adapter = make_adapter(service)
    adapter._server = server
    session = add_session(server)
    await session.start()

    await adapter.send(session.chat_id, "notice")
    await adapter.send(session.chat_id, "noticeanswer", metadata={"notify": True})

    frames = session.frames()
    assert [frame["type"] for frame in frames] == ["start", "delta", "delta", "done"]
    assert "".join(
        frame["content"] for frame in frames if frame["type"] == "delta"
    ) == "noticeanswer"


async def test_slash_prompt_bare_send_finalizes(tmp_path):
    service = make_service(tmp_path)
    server = FakeServer()
    service.server = server
    adapter = make_adapter(service)
    adapter._server = server
    session = add_session(server)
    session.slash_prompt = True
    await session.start()

    await adapter.send(session.chat_id, "command output")

    frames = session.frames()
    assert [frame["type"] for frame in frames] == ["start", "delta", "done"]


async def test_send_without_an_active_session_fails(tmp_path):
    service = make_service(tmp_path)
    service.server = FakeServer()
    adapter = make_adapter(service)

    result = await adapter.send("unknown-chat", "hello")
    edit = await adapter.edit_message("unknown-chat", "m", "hello")

    assert result.success is False
    assert edit.success is False
    assert result.error == "no active ygg stream"


# --------------------------------------------------------------------------- #
# Client stop: active Hermes turn cancellation
# --------------------------------------------------------------------------- #


class CancellationFakeAdapterBase(FakeBaseAdapter):
    """Contract-shaped Hermes adapter seams for client-stop cancellation."""

    def __init__(self, config=None, platform=None) -> None:
        super().__init__(config, platform)
        self.activity_calls: list[tuple] = []
        self.cancel_processing_calls: list[tuple] = []
        self.processing_starts: list = []
        self.processing_completes: list[tuple] = []

    def _source_session_key(self, source) -> str:
        return "agent:main:ygg:dm:" + source["chat_id"]

    async def interrupt_session_activity(
        self, session_key, chat_id, metadata=None
    ) -> None:
        self.activity_calls.append((session_key, chat_id, metadata))

    async def cancel_session_processing(
        self, session_key, release_guard=True, discard_pending=True
    ) -> None:
        self.cancel_processing_calls.append(
            (session_key, release_guard, discard_pending)
        )

    async def on_processing_start(self, event) -> None:
        self.processing_starts.append(event)

    async def on_processing_complete(self, event, outcome=None) -> None:
        self.processing_completes.append((event, outcome))


class InterruptAgent:
    def __init__(self) -> None:
        self.calls: list[dict] = []

    def interrupt(
        self,
        message=None,
        *,
        hard_cancel=False,
        tool_reason=None,
        require_generation=None,
    ) -> None:
        self.calls.append(
            {
                "message": message,
                "hard_cancel": hard_cancel,
                "tool_reason": tool_reason,
                "require_generation": require_generation,
            }
        )


class LegacyInterruptAgent:
    def __init__(self) -> None:
        self.calls: list[tuple] = []

    def interrupt(self) -> None:
        self.calls.append(())


class FakeRunner:
    def __init__(self, agents: dict) -> None:
        self.agents = agents
        self.keys: list[str] = []

    def _session_key_for_source(self, source) -> str:
        key = source["chat_id"]
        self.keys.append(key)
        return key

    def _peek_session_state(self, key: str):
        return {"turn_agent": self.agents.get(key)}


async def _cancel_setup(tmp_path, session_id: str, base=CancellationFakeAdapterBase):
    service = make_service(tmp_path)
    adapter = make_adapter(service, base=base)
    session = add_session(FakeServer(), session_id=session_id)
    handler = gateway_adapter.build_prompt_handler(service, adapter, MessageEvent)
    return adapter, service, session, handler


async def test_cancel_active_turn_interrupts_live_agent_and_activity(tmp_path):
    adapter, service, session, handler = await _cancel_setup(
        tmp_path, "conv-cancel"
    )
    agent = InterruptAgent()
    adapter.gateway_runner = FakeRunner({session.chat_id: agent})
    await handler(transport.Prompt(session.session_id, "work"), session, KEY)
    event = adapter.events[-1]
    await adapter.on_processing_start(event)
    assert adapter.processing_starts == [event]
    turn = service._active_turns[session.chat_id]
    assert turn.processing_started is True
    assert turn.session_key == "agent:main:ygg:dm:" + session.chat_id

    cancel_task = asyncio.create_task(
        service.cancel_active_turn(session.chat_id)
    )
    await wait_until(lambda: bool(agent.calls))
    assert agent.calls == [
        {
            "message": "",
            "hard_cancel": True,
            "tool_reason": None,
            "require_generation": None,
        }
    ]
    assert adapter.activity_calls == [
        ("agent:main:ygg:dm:" + session.chat_id, session.chat_id, None)
    ]
    assert adapter.cancel_processing_calls == []
    assert not cancel_task.done()

    await adapter.on_processing_complete(event, outcome="cancelled")
    result = await asyncio.wait_for(cancel_task, timeout=2)

    assert result == "cancelled"
    assert adapter.processing_completes == [(event, "cancelled")]
    assert len(agent.calls) == 1


async def test_cancel_active_turn_legacy_agent_signature(tmp_path):
    adapter, service, session, handler = await _cancel_setup(
        tmp_path, "legacy-agent"
    )
    agent = LegacyInterruptAgent()
    adapter.gateway_runner = FakeRunner({session.chat_id: agent})
    await handler(transport.Prompt(session.session_id, "work"), session, KEY)
    event = adapter.events[-1]

    cancel_task = asyncio.create_task(
        service.cancel_active_turn(session.chat_id)
    )
    await wait_until(lambda: bool(agent.calls))
    await adapter.on_processing_complete(event)
    result = await asyncio.wait_for(cancel_task, timeout=2)

    assert result == "cancelled"
    assert agent.calls == [()]
    assert len(adapter.activity_calls) == 1


async def test_cancel_active_turn_before_agent_cancels_processing(tmp_path):
    adapter, service, session, handler = await _cancel_setup(
        tmp_path, "pre-agent"
    )
    await handler(transport.Prompt(session.session_id, "work"), session, KEY)
    event = adapter.events[-1]
    key = "agent:main:ygg:dm:" + session.chat_id

    cancel_task = asyncio.create_task(
        service.cancel_active_turn(session.chat_id)
    )
    await wait_until(lambda: bool(adapter.cancel_processing_calls))
    assert adapter.activity_calls == [(key, session.chat_id, None)]
    assert adapter.cancel_processing_calls == [(key, True, False)]
    await adapter.on_processing_complete(event)
    result = await asyncio.wait_for(cancel_task, timeout=2)

    assert result == "cancelled"


async def test_cancel_active_turn_is_bounded_without_cancellation_seam(
    tmp_path,
):
    adapter, service, session, handler = await _cancel_setup(
        tmp_path, "no-seam", base=FakeBaseAdapter
    )
    service.cancel_timeout = 0.05
    await handler(transport.Prompt(session.session_id, "work"), session, KEY)
    event = adapter.events[-1]

    loop = asyncio.get_running_loop()
    started = loop.time()
    result = await service.cancel_active_turn(session.chat_id)
    elapsed = loop.time() - started

    assert result == "timeout"
    assert elapsed < 1.0
    assert await service.cancel_active_turn(session.chat_id) == "timeout"
    await adapter.on_processing_complete(event)
    assert adapter.events == [event]


async def test_cancel_active_turn_isolates_seam_errors(tmp_path, caplog):
    adapter, service, session, handler = await _cancel_setup(
        tmp_path, "seam-errors"
    )
    agent = SimpleNamespace()
    adapter.gateway_runner = FakeRunner({session.chat_id: agent})

    async def failing_interrupt(message=None, *, hard_cancel=False):
        raise RuntimeError("secret-prompt-content")

    async def failing_activity(session_key, chat_id, metadata=None):
        raise ValueError("secret-prompt-content")

    agent.interrupt = failing_interrupt
    adapter.interrupt_session_activity = failing_activity
    await handler(transport.Prompt(session.session_id, "work"), session, KEY)
    event = adapter.events[-1]

    with caplog.at_level("INFO", logger="gateway_adapter"):
        cancel_task = asyncio.create_task(
            service.cancel_active_turn(session.chat_id)
        )
        await wait_until(
            lambda: "client stop activity reason=ValueError" in caplog.text
        )
        await adapter.on_processing_complete(event)
        result = await asyncio.wait_for(cancel_task, timeout=2)

    assert result == "cancelled"
    assert "client stop interrupt reason=RuntimeError" in caplog.text
    assert "secret-prompt-content" not in caplog.text


async def test_cancel_active_turn_isolates_pre_agent_seam_errors(
    tmp_path, caplog
):
    adapter, service, session, handler = await _cancel_setup(
        tmp_path, "pre-agent-errors"
    )
    calls: list[str] = []

    async def failing_activity(session_key, chat_id, metadata=None):
        calls.append("activity")
        raise RuntimeError("secret-prompt-content")

    async def failing_processing(
        session_key, release_guard=True, discard_pending=True
    ):
        calls.append("processing")
        raise RuntimeError("secret-prompt-content")

    adapter.interrupt_session_activity = failing_activity
    adapter.cancel_session_processing = failing_processing
    await handler(transport.Prompt(session.session_id, "work"), session, KEY)
    event = adapter.events[-1]

    with caplog.at_level("INFO", logger="gateway_adapter"):
        cancel_task = asyncio.create_task(
            service.cancel_active_turn(session.chat_id)
        )
        await wait_until(lambda: calls == ["activity", "processing"])
        await adapter.on_processing_complete(event)
        result = await asyncio.wait_for(cancel_task, timeout=2)

    assert result == "cancelled"
    assert "client stop activity reason=RuntimeError" in caplog.text
    assert "client stop processing reason=RuntimeError" in caplog.text
    assert "secret-prompt-content" not in caplog.text


async def test_cancel_active_turn_is_idempotent_for_race_and_duplicates(
    tmp_path,
):
    adapter, service, session, handler = await _cancel_setup(
        tmp_path, "idempotent"
    )
    agent = InterruptAgent()
    adapter.gateway_runner = FakeRunner({session.chat_id: agent})
    await handler(transport.Prompt(session.session_id, "work"), session, KEY)
    event = adapter.events[-1]

    first = asyncio.create_task(service.cancel_active_turn(session.chat_id))
    await wait_until(lambda: bool(agent.calls))
    second = asyncio.create_task(service.cancel_active_turn(session.chat_id))
    await asyncio.sleep(0)
    assert len(agent.calls) == 1
    await adapter.on_processing_complete(event)
    results = await asyncio.wait_for(
        asyncio.gather(first, second), timeout=2
    )

    assert results == ["cancelled", "cancelled"]
    assert len(agent.calls) == 1
    assert len(adapter.activity_calls) == 1
    assert await service.cancel_active_turn(session.chat_id) == "cancelled"
    assert len(agent.calls) == 1


async def test_cancel_active_turn_after_completion_does_not_interrupt(
    tmp_path,
):
    adapter, service, session, handler = await _cancel_setup(
        tmp_path, "completed"
    )
    agent = InterruptAgent()
    adapter.gateway_runner = FakeRunner({session.chat_id: agent})
    await handler(transport.Prompt(session.session_id, "work"), session, KEY)
    event = adapter.events[-1]
    await adapter.on_processing_complete(event)

    result = await service.cancel_active_turn(session.chat_id)

    assert result == "completed"
    assert await service.cancel_active_turn(session.chat_id) == "completed"
    assert agent.calls == []
    assert adapter.activity_calls == []
    assert adapter.cancel_processing_calls == []


async def test_cancel_active_turn_is_scoped_to_one_session(tmp_path):
    service = make_service(tmp_path)
    adapter = make_adapter(service, base=CancellationFakeAdapterBase)
    handler = gateway_adapter.build_prompt_handler(service, adapter, MessageEvent)
    first_session = add_session(FakeServer(), session_id="scoped-one")
    second_session = add_session(FakeServer(), session_id="scoped-two")
    first_agent = InterruptAgent()
    second_agent = InterruptAgent()
    adapter.gateway_runner = FakeRunner(
        {
            first_session.chat_id: first_agent,
            second_session.chat_id: second_agent,
        }
    )
    await handler(
        transport.Prompt(first_session.session_id, "first"), first_session, KEY
    )
    await handler(
        transport.Prompt(second_session.session_id, "second"), second_session, KEY
    )
    first_event = adapter.events[0]
    second_event = adapter.events[1]

    cancel_task = asyncio.create_task(
        service.cancel_active_turn(first_session.chat_id)
    )
    await wait_until(lambda: bool(first_agent.calls))

    assert second_agent.calls == []
    assert adapter.activity_calls == [
        (
            "agent:main:ygg:dm:" + first_session.chat_id,
            first_session.chat_id,
            None,
        )
    ]
    assert adapter.cancel_processing_calls == []
    assert second_session.chat_id in service._active_turns
    assert second_event is adapter.events[1]

    await adapter.on_processing_complete(first_event)
    assert await asyncio.wait_for(cancel_task, timeout=2) == "cancelled"
    assert second_agent.calls == []


def test_derive_session_key_falls_back_to_the_event():
    adapter = FakeBaseAdapter(None, "ygg")
    source = {"chat_id": KEY + ":conv"}
    event = SimpleNamespace(source=source, session_key="event-session-key")

    assert gateway_adapter._derive_session_key(adapter, source, event) == (
        "event-session-key"
    )
    assert gateway_adapter._derive_session_key(
        adapter, source, SimpleNamespace(source=source)
    ) is None


async def test_service_start_wires_client_stop_hook(tmp_path, monkeypatch):
    monkeypatch.setattr(transport, "ChannelServer", FakeServer)
    service = make_service(tmp_path)
    server = await service.start()
    try:
        assert callable(server.on_client_stop)
        assert server.on_client_stop == service._on_client_stop
    finally:
        await service.stop()


async def test_client_stop_cancels_turn_and_isolates_late_output(
    tmp_path, client_key
):
    key_hex = public_key_hex(client_key)
    config = transport.ChannelConfig(
        state_dir=tmp_path, local_port=free_port(), turn_timeout=5.0
    )
    allowlist = transport.Allowlist(
        tmp_path / "allowlist.json", env_reader=lambda: key_hex
    )
    service = gateway_adapter.ChannelService(
        config=config,
        allowlist=allowlist,
        manager_factory=lambda cfg: FakeManager(),
    )
    adapter = make_adapter(service, base=CancellationFakeAdapterBase)
    server = transport.ChannelServer(
        config,
        allowlist,
        gateway_adapter.build_prompt_handler(service, adapter, MessageEvent),
    )
    server.on_ui_response = service.resolve_ui_response
    server.on_client_stop = service._on_client_stop
    server.on_session_end = service._release_session_state
    service.server = server
    adapter._server = server
    session_id = "conv-stop"
    chat_id = transport.make_chat_id(key_hex, session_id)

    task, _reader, writer = await start_exchange(
        server, client_key, "first", session_id=session_id
    )
    try:
        await wait_until(
            lambda: bool(adapter.events) and server.session_for(chat_id) is not None
        )
        event = adapter.events[0]
        session = server.session_for(chat_id)
        agent = InterruptAgent()
        adapter.gateway_runner = FakeRunner({chat_id: agent})
        await adapter.on_processing_start(event)
        pending = service.begin_ui_call(session, "", "call_1", "prompt_user")
        assert pending is not None
        service.mark_tool_announced(chat_id, "id:call-1")
        service.remember_tool_call(
            chat_id, "call-1", "web_search", {"query": "release me"}
        )
        service.history_tool_calls(chat_id, [{"role": "user"}])
        await adapter.send(chat_id, "partial\n")
        await wait_until(
            lambda: [frame["type"] for frame in writer.frames()]
            == ["challenge", "hello", "start", "delta"]
        )

        writer.fail_writes = True
        await adapter.send(
            chat_id, "trigger stop", metadata={"notify": True}
        )
        await wait_until(lambda: bool(adapter.activity_calls))
        assert pending.future.done() is True
        assert pending.future.result()["ok"] is False
        assert server.session_for(chat_id) is session
        assert session.cancelled is True
        assert not task.done()

        frames_before = writer.frames()
        late = await adapter.send(
            chat_id, "late output", metadata={"notify": True}
        )
        assert late.success is True
        assert writer.frames() == frames_before
        assert service.router._last == {}

        await adapter.on_processing_complete(event, outcome="cancelled")
        await asyncio.wait_for(task, timeout=2)
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    assert server._sessions == {}
    assert service._active_turns == {}
    assert service.ui.state.sessions == {}
    assert service.ui.state.pending == {}
    assert service.router._last == {}
    assert service._pending_tools == {}
    assert service.core.tools._announced == {}
    assert writer.frames() == frames_before
    assert writer.closed is True

    no_stream = await adapter.send(
        chat_id, "older late output", metadata={"notify": True}
    )
    assert no_stream.success is False
    assert no_stream.error == "no active ygg stream"
    assert writer.frames() == frames_before

    new_task, _new_reader, new_writer = await start_exchange(
        server, client_key, "again", session_id=session_id
    )
    await wait_until(
        lambda: len(adapter.events) == 2
        and server.session_for(chat_id) is not None
    )
    result = await adapter.send(
        chat_id, "fresh answer", metadata={"notify": True}
    )
    await asyncio.wait_for(new_task, timeout=2)
    assert result.success is True
    new_frames = new_writer.frames()
    assert [frame["type"] for frame in new_frames] == [
        "challenge",
        "hello",
        "start",
        "delta",
        "done",
    ]
    assert new_frames[3] == {"type": "delta", "content": "fresh answer"}
