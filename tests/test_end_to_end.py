"""End-to-end adapter and listener test over a real loopback socket."""

from __future__ import annotations

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

import gateway_adapter
import transport
from fakes import FakeBaseAdapter, FakeManager, MessageEvent, SendResult
from helpers import FakeWriter
from helpers import (
    authenticate,
    free_port,
    hello_frame,
    open_client,
    public_key_hex,
    read_json,
    read_until_terminal,
    write_frame,
)


class ResponderBase(FakeBaseAdapter):
    async def handle_message(self, event):
        self.events.append(event)
        await self.send(
            event.source["chat_id"], "final answer", metadata={"notify": True}
        )


@pytest.fixture
def responder(tmp_path):
    gateway_adapter.ChannelService.reset_for_tests()
    config = transport.ChannelConfig(
        state_dir=tmp_path, local_port=free_port(), turn_timeout=5.0
    )
    allowlist = transport.Allowlist(
        tmp_path / "allowlist.json", env_reader=lambda: ""
    )
    manager = FakeManager()
    service = gateway_adapter.ChannelService(
        config=config,
        allowlist=allowlist,
        manager_factory=lambda cfg: manager,
    )
    adapter = gateway_adapter.build_adapter_class(
        service, ResponderBase, "ygg", SendResult, MessageEvent
    )(None)
    yield service, adapter, allowlist, manager
    gateway_adapter.ChannelService.reset_for_tests()


async def test_streamed_prompt_and_rejected_hello(responder):
    service, adapter, allowlist, _manager = responder
    assert await adapter.connect() is True
    server = service.server
    rejected = Ed25519PrivateKey.generate()
    writer = None
    try:
        reader, writer, nonce = await open_client(server.port)
        await write_frame(writer, hello_frame(rejected, nonce))
        error = await read_json(reader)
        assert error == {"type": "error", "message": transport.ERR_UNAUTHORIZED}
        writer.close()
        await writer.wait_closed()
        assert adapter.events == []

        await allowlist.add(public_key_hex(rejected))
        reader, writer, nonce = await open_client(server.port)
        reply = await authenticate(reader, writer, rejected, nonce)
        assert reply["type"] == "hello"
        await write_frame(writer, {"type": "prompt", "text": "hello"})
        frames = await read_until_terminal(reader)
    finally:
        if writer is not None:
            writer.close()
            await writer.wait_closed()
        await adapter.disconnect()

    assert [frame["type"] for frame in frames] == ["start", "delta", "done"]
    deltas = [frame["content"] for frame in frames if frame["type"] == "delta"]
    assert "".join(deltas) == "final answer"
    assert len(adapter.events) == 1
    assert adapter.events[0].text == "hello"
    assert adapter.events[0].source["user_id"] == public_key_hex(rejected)


async def test_disconnect_releases_every_tracked_key(responder):
    service, adapter, _allowlist, _manager = responder
    assert await adapter.connect() is True

    writer = FakeWriter()
    session = transport.StreamSession(
        writer, client_key="ab" * 32, session_id="default", chat_id="ab" * 32 + ":default"
    )
    service.bind_ui_session(session, "hermes-session")
    service.mark_tool_announced(session.chat_id, "id:call-1")
    service.remember_tool_call(
        session.chat_id, "call-1", "web_search", {"query": "release me"}
    )
    service.history_tool_calls(session.chat_id, [{"role": "user"}])
    service.router.consume(session.chat_id, "hello")
    assert service.ui.state.sessions and service.core.tools._announced
    assert service.core.tools._history_cache and service._pending_tools

    await adapter.disconnect()

    assert service.ui.state.sessions == {}
    assert service.core.tools._announced == {}
    assert service.core.tools._history_cache == {}
    assert service.ui.state.pending == {}
    assert service._pending_tools == {}
