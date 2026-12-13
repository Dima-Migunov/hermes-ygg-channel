"""Loopback listener integration tests."""

from __future__ import annotations

import asyncio
import logging

import pytest

import transport
from helpers import (
    echo_handler,
    free_port,
    hello_frame,
    open_client,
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


async def test_bind_to_non_loopback_is_refused(tmp_path):
    server = transport.ChannelServer(config(tmp_path), allowlist(tmp_path))

    with pytest.raises(ValueError):
        await server.start(host="0.0.0.0")


async def test_silent_unauthenticated_client_times_out(tmp_path, monkeypatch):
    monkeypatch.setattr(transport, "REQUEST_TIMEOUT", 0.1)
    server = transport.ChannelServer(config(tmp_path), allowlist(tmp_path))
    await server.start()
    try:
        reader, writer = await asyncio.open_connection("127.0.0.1", server.port)
        challenge = await read_json(reader)
        assert challenge["type"] == "challenge"
        reply = await read_json(reader)
        assert reply == {"type": "error", "message": transport.ERR_TIMEOUT}
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()


async def test_prompt_after_rejected_hello_is_not_processed(tmp_path, client_key):
    calls = 0

    async def handler(prompt, session, client_key):
        nonlocal calls
        calls += 1
        await session.finish()

    server = transport.ChannelServer(config(tmp_path), allowlist(tmp_path), handler)
    await server.start()
    try:
        reader, writer, nonce = await open_client(server.port)
        await write_frame(writer, hello_frame(client_key, nonce))
        assert (await read_json(reader))["message"] == transport.ERR_UNAUTHORIZED
        await write_frame(writer, {"type": "prompt", "text": "hi"})
        assert await read_json(reader) is None
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()

    assert calls == 0


async def test_pipelined_hello_and_prompt_reach_the_handler(tmp_path, client_key):
    seen: list[str] = []

    async def handler(prompt, session, client_key):
        del client_key
        seen.append(prompt.text)
        await session.finish()

    server = transport.ChannelServer(
        config(tmp_path),
        allowlist(tmp_path, public_key_hex(client_key)),
        handler,
    )
    await server.start()
    try:
        reader, writer = await asyncio.open_connection("127.0.0.1", server.port)
        challenge = await read_json(reader)
        writer.write(
            transport.encode_frame(hello_frame(client_key, challenge["nonce"]))
            + transport.encode_frame({"type": "prompt", "text": "pipelined"})
        )
        await writer.drain()
        types = [frame["type"] for frame in await read_until_terminal(reader)]
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()

    assert seen == ["pipelined"]
    assert types == ["hello", "start", "done"]


async def test_logs_omit_key_material_and_prompt_text(tmp_path, client_key, caplog):
    caplog.set_level(logging.INFO, logger="transport")
    secret_prompt = "TOP-SECRET-PROMPT-TEXT"

    async def handler(prompt, session, client_key):
        del client_key
        await session.append("reply")
        await session.finish()

    server = transport.ChannelServer(
        config(tmp_path),
        allowlist(tmp_path, public_key_hex(client_key)),
        handler,
    )
    await server.start()
    try:
        reader, writer, nonce = await open_client(server.port)
        await write_frame(writer, hello_frame(client_key, nonce))
        await read_json(reader)
        await write_frame(writer, {"type": "prompt", "text": secret_prompt})
        await read_until_terminal(reader)
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()

    assert secret_prompt not in caplog.text
    assert client_key.private_bytes_raw().hex() not in caplog.text
    assert "client authenticated" in caplog.text


async def test_session_busy_keeps_the_first_turn_running(tmp_path, client_key):
    started = asyncio.Event()
    release = asyncio.Event()

    async def handler(prompt, session, client_key):
        del prompt, client_key
        started.set()
        await release.wait()
        await session.append("first")
        await session.finish()

    server = transport.ChannelServer(
        config(tmp_path),
        allowlist(tmp_path, public_key_hex(client_key)),
        handler,
    )
    await server.start()
    first_writer = None
    second_writer = None
    try:
        reader, first_writer, nonce = await open_client(server.port)
        await write_frame(first_writer, hello_frame(client_key, nonce))
        await read_json(reader)
        await write_frame(first_writer, {"type": "prompt", "text": "one"})
        await started.wait()

        second_reader, second_writer, second_nonce = await open_client(server.port)
        await write_frame(second_writer, hello_frame(client_key, second_nonce))
        await read_json(second_reader)
        await write_frame(second_writer, {"type": "prompt", "text": "two"})
        busy = await read_json(second_reader)
        assert busy == {"type": "error", "message": transport.ERR_SESSION_BUSY}

        release.set()
        frames = await read_until_terminal(reader)
        assert [frame["type"] for frame in frames] == ["start", "delta", "done"]
    finally:
        release.set()
        for writer in (first_writer, second_writer):
            if writer is not None:
                writer.close()
                await writer.wait_closed()
        await server.stop()


async def test_global_connection_cap(tmp_path):
    server = transport.ChannelServer(
        config(tmp_path, max_connections=1), allowlist(tmp_path)
    )
    await server.start()
    first_writer = None
    second_writer = None
    try:
        first_reader, first_writer = await asyncio.open_connection(
            "127.0.0.1", server.port
        )
        assert (await read_json(first_reader))["type"] == "challenge"

        second_reader, second_writer = await asyncio.open_connection(
            "127.0.0.1", server.port
        )
        reply = await read_json(second_reader)
        assert reply == {
            "type": "error",
            "message": transport.ERR_TOO_MANY_CONNECTIONS,
        }
    finally:
        for writer in (first_writer, second_writer):
            if writer is not None:
                writer.close()
                await writer.wait_closed()
        await server.stop()


async def test_oversized_hello_line_is_refused(tmp_path):
    server = transport.ChannelServer(config(tmp_path), allowlist(tmp_path))
    await server.start()
    try:
        reader, writer = await asyncio.open_connection("127.0.0.1", server.port)
        assert (await read_json(reader))["type"] == "challenge"
        writer.write(b"x" * (transport.MAX_FRAME_BYTES + 2) + b"\n")
        await writer.drain()
        reply = await read_json(reader)
        assert reply == {
            "type": "error",
            "message": transport.ERR_PROMPT_TOO_LARGE,
        }
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()


async def test_quiet_handler_times_out_with_a_terminal_error(tmp_path, client_key):
    async def quiet(prompt, session, client_key):
        del prompt, session, client_key

    server = transport.ChannelServer(
        config(tmp_path, turn_timeout=0.1),
        allowlist(tmp_path, public_key_hex(client_key)),
        quiet,
    )
    await server.start()
    try:
        reader, writer, nonce = await open_client(server.port)
        await write_frame(writer, hello_frame(client_key, nonce))
        await read_json(reader)
        await write_frame(writer, {"type": "prompt", "text": "quiet"})
        frames = await read_until_terminal(reader)
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()

    assert [frame["type"] for frame in frames] == ["start", "error"]
    assert frames[-1]["message"] == transport.ERR_TIMEOUT


async def test_echo_handler_streams_text(tmp_path, client_key):
    server = transport.ChannelServer(
        config(tmp_path),
        allowlist(tmp_path, public_key_hex(client_key)),
        echo_handler,
    )
    await server.start()
    try:
        reader, writer, nonce = await open_client(server.port)
        await write_frame(writer, hello_frame(client_key, nonce))
        await read_json(reader)
        await write_frame(writer, {"type": "prompt", "text": "hello"})
        frames = await read_until_terminal(reader)
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()

    assert [frame["type"] for frame in frames] == ["start", "delta", "done"]
    assert frames[1]["content"] == "echo: hello"


async def test_half_close_after_the_prompt_still_delivers_the_reply(
    tmp_path, client_key
):
    async def handler(prompt, session, key):
        del prompt, key
        await session.append("first")
        await session.append("second")
        await session.finish()

    server = transport.ChannelServer(
        config(tmp_path),
        allowlist(tmp_path, public_key_hex(client_key)),
        handler,
    )
    await server.start()
    try:
        reader, writer, nonce = await open_client(server.port)
        await write_frame(writer, hello_frame(client_key, nonce))
        await read_json(reader)
        await write_frame(writer, {"type": "prompt", "text": "stream please"})
        writer.write_eof()
        frames = await read_until_terminal(reader)
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()

    assert [frame["type"] for frame in frames] == ["start", "delta", "delta", "done"]
    assert "".join(
        frame["content"] for frame in frames if frame["type"] == "delta"
    ) == "firstsecond"


async def test_half_close_with_ui_control_still_delivers_the_reply(
    tmp_path, client_key
):
    async def handler(prompt, session, key):
        del prompt, key
        await session.append("answer")
        await session.finish()

    server = transport.ChannelServer(
        config(tmp_path),
        allowlist(tmp_path, public_key_hex(client_key)),
        handler,
    )
    await server.start()
    try:
        reader, writer, nonce = await open_client(server.port)
        await write_frame(
            writer, {**hello_frame(client_key, nonce), "features": ["ui-control"]}
        )
        await read_json(reader)
        await write_frame(writer, {"type": "prompt", "text": "stream please"})
        writer.write_eof()
        frames = await read_until_terminal(reader)
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()

    assert [frame["type"] for frame in frames] == ["start", "delta", "done"]
