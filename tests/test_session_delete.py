"""Session deletion request, response, and gateway handler tests."""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path
import types

import pytest

import gateway_adapter
import transport
from helpers import (
    authenticate,
    free_port,
    open_client,
    public_key_hex,
    read_json,
    write_frame,
)


def config(tmp_path, **overrides) -> transport.ChannelConfig:
    values = {"state_dir": tmp_path, "local_port": free_port(), "turn_timeout": 5.0}
    values.update(overrides)
    return transport.ChannelConfig(**values)


def allowlist(tmp_path, *keys: str) -> transport.Allowlist:
    return transport.Allowlist(
        tmp_path / "allowlist.json", env_reader=lambda: " ".join(keys)
    )


def test_delete_request_parses_the_session_id():
    assert (
        transport.parse_delete_request(
            transport.encode_frame(
                {"type": "delete_session", "session_id": "s1"}
            )
        )
        == "s1"
    )
    assert (
        transport.parse_delete_request(
            transport.encode_frame({"type": "prompt", "text": "hi"})
        )
        is None
    )
    for frame in [
        {"type": "delete_session"},
        {"type": "delete_session", "session_id": "../x"},
        {"type": "delete_session", "session_id": 5},
    ]:
        with pytest.raises(transport.PromptError):
            transport.parse_delete_request(transport.encode_frame(frame))


async def _delete(server, client_key, session_id="s1"):
    reader, writer, nonce = await open_client(server.port)
    await authenticate(reader, writer, client_key, nonce)
    await write_frame(
        writer,
        {"type": "delete_session", "session_id": session_id},
    )
    reply = await read_json(reader)
    writer.close()
    await writer.wait_closed()
    return reply


async def test_deleted_and_absent_are_both_reported(tmp_path, client_key):
    calls = []

    async def handler(key, session_id):
        calls.append(session_id)
        return True

    server = transport.ChannelServer(
        config(tmp_path), allowlist(tmp_path, public_key_hex(client_key))
    )
    server.session_delete_handler = handler
    await server.start()
    try:
        reply = await _delete(server, client_key)
        assert reply == {
            "type": "delete_session",
            "session_id": "s1",
            "deleted": True,
        }
        assert calls == ["s1"]
    finally:
        await server.stop()


async def test_absent_session_reports_deleted_false(tmp_path, client_key):
    async def handler(key, session_id):
        return False

    server = transport.ChannelServer(
        config(tmp_path), allowlist(tmp_path, public_key_hex(client_key))
    )
    server.session_delete_handler = handler
    await server.start()
    try:
        reply = await _delete(server, client_key)
    finally:
        await server.stop()

    assert reply == {
        "type": "delete_session",
        "session_id": "s1",
        "deleted": False,
    }


async def test_busy_session_is_refused(tmp_path, client_key):
    active = asyncio.Event()

    async def prompt_handler(prompt, session, key):
        await active.wait()
        await session.finish()

    async def delete_handler(key, session_id):
        return True

    server = transport.ChannelServer(
        config(tmp_path), allowlist(tmp_path, public_key_hex(client_key)), prompt_handler
    )
    server.session_delete_handler = delete_handler
    await server.start()
    try:
        reader, writer, nonce = await open_client(server.port)
        await authenticate(reader, writer, client_key, nonce)
        await write_frame(writer, {"type": "prompt", "session_id": "s1", "text": "hi"})
        await read_json(reader)
        reply = await _delete(server, client_key)
        active.set()
        await read_json(reader)
        writer.close()
        await writer.wait_closed()
    finally:
        await server.stop()

    assert reply == {"type": "error", "message": transport.ERR_SESSION_BUSY}


async def test_unavailable_delete_handler_is_documented(tmp_path, client_key):
    server = transport.ChannelServer(
        config(tmp_path), allowlist(tmp_path, public_key_hex(client_key))
    )
    await server.start()
    try:
        reply = await _delete(server, client_key)
    finally:
        await server.stop()

    assert reply == {
        "type": "error",
        "message": transport.ERR_SESSION_DELETE_UNAVAILABLE,
    }


async def test_gateway_handler_deletes_the_hermes_session(monkeypatch):
    removed = []

    class Routing:
        def peek_session_id(self, key):
            return "hermes-1"

        def _persistence_for_key(self, key):
            return types.SimpleNamespace(
                scope=types.SimpleNamespace(profile_dir=Path("/tmp/profile")),
                sessions={},
            )

        def remove_by_session_id(self, session_id):
            removed.append(session_id)

    class Adapter:
        _session_store = Routing()

        def build_source(self, **kwargs):
            return kwargs

        def _source_session_key(self, source):
            return "key"

    deleted = []

    def delete_session(persistence, session_id, path):
        deleted.append(session_id)
        return True

    api_store = types.ModuleType("gateway.platforms.api_server_store")
    api_store.delete_session = delete_session
    monkeypatch.setitem(sys.modules, "gateway", types.ModuleType("gateway"))
    monkeypatch.setitem(sys.modules, "gateway.platforms", types.ModuleType("gateway.platforms"))
    monkeypatch.setitem(sys.modules, "gateway.platforms.api_server_store", api_store)

    handler = gateway_adapter.build_session_delete_handler(Adapter())
    assert handler is not None
    assert await handler("ab" * 32, "s1") is True
    assert deleted == ["hermes-1"]
    assert removed == ["hermes-1"]
