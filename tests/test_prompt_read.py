"""Prompt validation and one-prompt-per-connection tests."""

from __future__ import annotations

import asyncio

import pytest

import transport
from helpers import (
    free_port,
    hello_frame,
    open_client,
    public_key_hex,
    read_json,
    read_until_terminal,
    write_frame,
)


def parse(frame):
    return transport.parse_prompt(transport.encode_frame(frame))


@pytest.mark.parametrize("session_id", [None, "", "   ", "\t\n"])
def test_blank_session_ids_default(session_id):
    prompt = parse({"type": "prompt", "session_id": session_id, "text": "hi"})
    assert prompt.session_id == transport.DEFAULT_SESSION_ID


def test_absent_session_id_defaults():
    prompt = parse({"type": "prompt", "text": "hi"})
    assert prompt.session_id == transport.DEFAULT_SESSION_ID


@pytest.mark.parametrize(
    "session_id",
    ["has space", "bad/slash", "a..b", "x" * 129, 7, ["x"]],
)
def test_invalid_session_ids_are_refused(session_id):
    with pytest.raises(transport.PromptError) as excinfo:
        parse({"type": "prompt", "session_id": session_id, "text": "hi"})
    assert excinfo.value.args[0] == transport.ERR_INVALID_PROMPT


@pytest.mark.parametrize("session_id", ["default", "chat-1", "a.b_c", "x" * 128])
def test_valid_session_ids_are_accepted(session_id):
    assert parse(
        {"type": "prompt", "session_id": session_id, "text": "hi"}
    ).session_id == session_id


@pytest.mark.parametrize("text", ["", None, 7, ["hi"]])
def test_empty_or_non_string_prompts_are_refused(text):
    with pytest.raises(transport.PromptError) as excinfo:
        parse({"type": "prompt", "text": text})
    assert excinfo.value.args[0] == transport.ERR_INVALID_PROMPT


def test_non_prompt_frame_is_refused():
    with pytest.raises(transport.PromptError):
        parse({"type": "hello", "text": "hi"})


async def test_second_frame_after_the_prompt_is_ignored(tmp_path, client_key):
    calls = 0

    async def handler(prompt, session, client_key):
        nonlocal calls
        del client_key
        calls += 1
        await session.append(prompt.text)
        await session.finish()

    allowlist = transport.Allowlist(
        tmp_path / "allowlist.json",
        env_reader=lambda: public_key_hex(client_key),
    )
    config = transport.ChannelConfig(
        state_dir=tmp_path,
        local_port=free_port(),
        turn_timeout=5.0,
    )
    server = transport.ChannelServer(config, allowlist, handler)
    await server.start()
    try:
        reader, writer, nonce = await open_client(server.port)
        await write_frame(writer, hello_frame(client_key, nonce))
        assert (await read_json(reader))["type"] == "hello"
        await write_frame(writer, {"type": "prompt", "text": "first"})
        await write_frame(writer, {"type": "prompt", "text": "second"})
        frames = await read_until_terminal(reader)
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()

    assert calls == 1
    assert [frame["type"] for frame in frames] == ["start", "delta", "done"]
    assert frames[1]["content"] == "first"


async def test_pipelined_hello_and_prompt_work(tmp_path, client_key):
    async def handler(prompt, session, client_key):
        del prompt, client_key
        await session.finish()

    allowlist = transport.Allowlist(
        tmp_path / "allowlist.json",
        env_reader=lambda: public_key_hex(client_key),
    )
    config = transport.ChannelConfig(
        state_dir=tmp_path, local_port=free_port(), turn_timeout=5.0
    )
    server = transport.ChannelServer(config, allowlist, handler)
    await server.start()
    try:
        reader, writer = await asyncio.open_connection("127.0.0.1", server.port)
        challenge = await read_json(reader)
        writer.write(
            transport.encode_frame(hello_frame(client_key, challenge["nonce"]))
            + transport.encode_frame({"type": "prompt", "text": "hi"})
        )
        await writer.drain()
        types = [frame["type"] for frame in await read_until_terminal(reader)]
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()

    assert types == ["hello", "start", "done"]
