"""UI control: ui_response parsing, correlation, and the negotiated cap."""

from __future__ import annotations

import asyncio
import json

import pytest

import transport
from helpers import (
    FakeWriter,
    free_port,
    hello_frame,
    public_key_hex,
    read_json,
    read_until_terminal,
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


def response(**overrides) -> dict:
    frame = {
        "type": "ui_response",
        "request_id": "req-1",
        "tool_call_id": "call-1",
        "response_type": "answer",
        "payload": {"value": "yes"},
    }
    frame.update(overrides)
    return frame


def test_ui_response_parser_accepts_the_documented_shape():
    assert transport.parse_ui_response(transport.encode_frame(response())) == response()


@pytest.mark.parametrize(
    "frame",
    [
        {"type": "ui_response"},
        response(response_type="execute"),
        response(payload="not-an-object"),
        response(request_id=""),
        response(tool_call_id=5),
        response(type="prompt"),
    ],
)
def test_malformed_ui_response_is_ignored(frame):
    assert transport.parse_ui_response(transport.encode_frame(frame)) is None


def test_ui_response_is_bounded_at_256_kib():
    frame = response(payload={"value": "x" * (256 * 1024)})
    raw = transport.encode_frame(frame)
    assert len(raw) > transport.MAX_UI_FRAME_BYTES
    assert transport.parse_ui_response(raw) is None


def test_correlation_requires_the_registered_ids_and_type():
    writer = FakeWriter()
    session = transport.StreamSession(
        writer,
        client_key="ab" * 32,
        session_id="s1",
        chat_id="chat",
        negotiated_features=frozenset({"ui-control"}),
    )
    assert session.register_ui_call("req-1", "call-1", "prompt_user") is True
    assert session.register_ui_call("req-1", "call-1", "prompt_user") is False
    assert session.accept_ui_response(response(request_id="other")) is False
    assert session.accept_ui_response(response(tool_call_id="other")) is False
    assert session.accept_ui_response(response(response_type="spec_validation")) is False
    assert session.accept_ui_response(response()) is True
    # Duplicate arrives after the call was consumed.
    assert session.accept_ui_response(response()) is False


def test_spec_validation_response_type_is_correlated():
    writer = FakeWriter()
    session = transport.StreamSession(
        writer,
        client_key="ab" * 32,
        session_id="s1",
        chat_id="chat",
        negotiated_features=frozenset({"ui-control"}),
    )
    assert session.register_ui_call("req-1", "call-1", "render_spec")
    assert (
        session.accept_ui_response(
            response(response_type="spec_validation", payload={"ok": True})
        )
        is True
    )


async def test_stream_emits_wait_and_result_only_when_negotiated():
    writer = FakeWriter()
    session = transport.StreamSession(
        writer,
        client_key="ab" * 32,
        session_id="s1",
        chat_id="chat",
        negotiated_features=frozenset({"ui-control"}),
    )
    await session.start()
    assert await session.emit_tool("call-1", "prompt_user", {}, mode="prompt_user", request_id="req-1")
    assert await session.emit_tool_wait("req-1", "call-1", "prompt_user")
    assert await session.emit_tool_result("req-1", "call-1", "prompt_user")
    await session.finish()
    assert [frame["type"] for frame in writer.frames()] == [
        "start",
        "tool",
        "tool_wait",
        "tool_result",
        "done",
    ]

    plain = FakeWriter()
    other = transport.StreamSession(
        plain, client_key="ab" * 32, session_id="s1", chat_id="chat"
    )
    await other.start()
    assert not await other.emit_tool_wait("req-1", "call-1", "prompt_user")
    assert not await other.emit_tool_result("req-1", "call-1", "prompt_user")
    await other.finish()
    assert [frame["type"] for frame in plain.frames()] == ["start", "done"]


async def test_server_routes_only_a_correlated_answer(tmp_path, client_key):
    received: list[dict] = []
    waiting = asyncio.Event()

    async def handler(prompt, session, key):
        session.register_ui_call("req-1", "call-1", "prompt_user")
        await session.emit_tool(
            "call-1",
            "prompt_user",
            {},
            mode="prompt_user",
            request_id="req-1",
        )
        await session.emit_tool_wait("req-1", "call-1", "prompt_user")
        waiting.set()
        while not received:
            await asyncio.sleep(0.01)
        await session.finish()

    server = transport.ChannelServer(
        config(tmp_path), allowlist(tmp_path, public_key_hex(client_key)), handler
    )
    server.on_ui_response = lambda session, frame: received.append(frame)
    await server.start()
    try:
        reader, writer = await asyncio.open_connection("127.0.0.1", server.port)
        challenge = await read_json(reader)
        await write_frame(
            writer,
            {
                **hello_frame(client_key, challenge["nonce"]),
                "features": ["ui-control"],
            },
        )
        await read_json(reader)
        await write_frame(writer, {"type": "prompt", "text": "ask"})
        await read_json(reader)  # start
        await read_json(reader)  # tool
        await read_json(reader)  # tool_wait
        await write_frame(writer, response(request_id="wrong"))
        await write_frame(writer, response(tool_call_id="wrong"))
        await write_frame(writer, response())
        frames = await read_until_terminal(reader)
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()

    assert [frame["type"] for frame in frames] == ["done"]
    assert received == [response()]


async def test_ui_frame_larger_than_64_kib_is_accepted_when_negotiated(
    tmp_path, client_key
):
    received: list[dict] = []

    async def handler(prompt, session, key):
        session.register_ui_call("req-1", "call-1", "prompt_user")
        await session.emit_tool_wait("req-1", "call-1", "prompt_user")
        while not received:
            await asyncio.sleep(0.01)
        await session.finish()

    server = transport.ChannelServer(
        config(tmp_path), allowlist(tmp_path, public_key_hex(client_key)), handler
    )
    server.on_ui_response = lambda session, frame: received.append(frame)
    await server.start()
    try:
        reader, writer = await asyncio.open_connection("127.0.0.1", server.port)
        challenge = await read_json(reader)
        await write_frame(
            writer,
            {
                **hello_frame(client_key, challenge["nonce"]),
                "features": ["ui-control"],
            },
        )
        await read_json(reader)
        await write_frame(writer, {"type": "prompt", "text": "ask"})
        await read_json(reader)
        await read_json(reader)
        big = response(payload={"value": "x" * (100 * 1024)})
        assert 64 * 1024 < len(transport.encode_frame(big)) < 256 * 1024
        await write_frame(writer, big)
        frames = await read_until_terminal(reader)
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()

    assert [frame["type"] for frame in frames] == ["done"]
    assert received and received[0]["payload"]["value"].startswith("xxx")


async def test_present_task_survives_a_gc_while_the_loop_is_busy(tmp_path):
    import gc

    import files
    import gateway_adapter
    import tools

    service = gateway_adapter.ChannelService(
        config=config(tmp_path),
        allowlist=allowlist(tmp_path),
        manager_factory=lambda cfg: None,
    )
    service.file_offers = files.FileOffers()
    writer = FakeWriter()
    session = transport.StreamSession(
        writer,
        client_key="ab" * 32,
        session_id="s1",
        chat_id="ab" * 32 + ":s1",
        negotiated_features=frozenset({"generative-ui", "ui-control"}),
    )
    await session.start()
    service.bind_ui_session(session, "hermes-1")
    tools.configure(service)

    busy = asyncio.Event()

    async def block() -> None:
        await busy.wait()

    blocker = asyncio.create_task(block())
    try:
        assert await tools._present(
            {"content": "hello"},
            session_id="hermes-1",
            tool_call_id="call-1",
        ) == '{"ok":true,"status":"presented"}'
        gc.collect()
        await asyncio.sleep(0)
        await asyncio.sleep(0)
    finally:
        busy.set()
        await blocker

    frames = writer.frames()
    assert any(frame["type"] == "tool" and frame["mode"] == "present" for frame in frames)


async def test_present_reports_no_active_stream(tmp_path):
    import gateway_adapter
    import tools

    service = gateway_adapter.ChannelService(
        config=config(tmp_path),
        allowlist=allowlist(tmp_path),
        manager_factory=lambda cfg: None,
    )
    tools.configure(service)

    result = await tools._present(
        {"content": "hello"}, session_id="missing", tool_call_id="call-1"
    )

    assert result == '{"ok":false,"error":"no_active_stream"}'


async def test_present_reports_a_delivered_frame(tmp_path):
    import gateway_adapter
    import tools

    service = gateway_adapter.ChannelService(
        config=config(tmp_path),
        allowlist=allowlist(tmp_path),
        manager_factory=lambda cfg: None,
    )
    writer = FakeWriter()
    session = transport.StreamSession(
        writer,
        client_key="ab" * 32,
        session_id="s1",
        chat_id="ab" * 32 + ":s1",
        negotiated_features=frozenset({"generative-ui", "ui-control"}),
    )
    await session.start()
    service.bind_ui_session(session, "hermes-1")
    tools.configure(service)

    result = await tools._present(
        {"content": "hello"}, session_id="hermes-1", tool_call_id="call-1"
    )

    assert result == '{"ok":true,"status":"presented"}'
    assert [frame["type"] for frame in writer.frames()] == ["start", "tool"]


async def test_present_reports_a_rejected_frame(tmp_path):
    import gateway_adapter
    import tools

    service = gateway_adapter.ChannelService(
        config=config(tmp_path),
        allowlist=allowlist(tmp_path),
        manager_factory=lambda cfg: None,
    )
    writer = FakeWriter()
    session = transport.StreamSession(
        writer,
        client_key="ab" * 32,
        session_id="s1",
        chat_id="ab" * 32 + ":s1",
    )
    await session.start()
    service.bind_ui_session(session, "hermes-1")
    tools.configure(service)

    result = await tools._present(
        {"content": "hello"}, session_id="hermes-1", tool_call_id="call-1"
    )

    assert result == '{"ok":false,"error":"frame_rejected"}'
    assert [frame["type"] for frame in writer.frames()] == ["start"]
