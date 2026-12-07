"""Platform registration, adapter routing, and prompt submission tests."""

from __future__ import annotations

import asyncio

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
from helpers import FakeWriter, free_port

KEY = "ab" * 32


@pytest.fixture(autouse=True)
def reset_service():
    gateway_adapter.ChannelService._instance = None
    yield
    gateway_adapter.ChannelService._instance = None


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

    frames = writer_session._writer.frames()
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

    frames = session._writer.frames()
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

    frames = session._writer.frames()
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

    frames = session._writer.frames()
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

    frames = session._writer.frames()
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

    frames = session._writer.frames()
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
