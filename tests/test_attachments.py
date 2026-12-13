"""Attachment metadata, chunked upload, and limit tests."""

from __future__ import annotations

import asyncio
import base64
import sys
import types

import pytest

import gateway_adapter
import transport
from helpers import (
    authenticate,
    free_port,
    open_client,
    public_key_hex,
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


def meta(attachment_id="a1", name="a.txt", mime="text/plain", size=3) -> dict:
    return {"id": attachment_id, "name": name, "mime": mime, "size": size}


def prompt(*attachments, text="hi") -> bytes:
    return transport.encode_frame(
        {"type": "prompt", "text": text, "attachments": list(attachments)}
    )


def chunk(attachment_id="a1", data=b"abc") -> dict:
    return {
        "type": "attachment",
        "id": attachment_id,
        "data": base64.b64encode(data).decode("ascii"),
    }


def Reader(frames: list[dict]) -> asyncio.StreamReader:
    reader = asyncio.StreamReader()
    reader.feed_data(b"".join(transport.encode_frame(frame) for frame in frames))
    reader.feed_eof()
    return reader


def test_prompt_declares_attachments():
    parsed = transport.parse_prompt(prompt(meta()))
    assert parsed.attachments[0].id == "a1"
    assert parsed.attachments[0].size == 3


def test_attachment_metadata_is_validated():
    cases = [
        [meta("a1"), meta("a1")],
        [meta("bad/id")],
        [meta(name="../x")],
        [meta(name="")],
        [meta(mime="")],
        [meta(size=0)],
        [meta(size=-1)],
        [meta(size=transport.MAX_ATTACHMENT_BYTES + 1)],
        [meta("a1", size=transport.MAX_ATTACHMENT_TOTAL_BYTES)],
    ]
    for attachments in cases:
        with pytest.raises(transport.PromptError):
            transport.parse_prompt(prompt(*attachments))


def test_attachment_count_limit():
    attachments = [meta(f"a{index}", size=1) for index in range(11)]
    with pytest.raises(transport.PromptError) as excinfo:
        transport.parse_prompt(prompt(*attachments))
    assert excinfo.value.args[0] == transport.ERR_ATTACHMENT_TOO_LARGE


def test_text_may_be_empty_with_attachments():
    assert transport.parse_prompt(prompt(meta(), text="")).text == ""
    with pytest.raises(transport.PromptError):
        transport.parse_prompt(prompt(text=""))


def test_chunk_parser_requires_canonical_base64():
    assert transport.parse_attachment_chunk(
        transport.encode_frame(chunk())
    ) == ("a1", b"abc")
    for frame in [
        {"type": "attachment", "id": "a1", "data": ""},
        {"type": "attachment", "id": "bad/id", "data": "YWJj"},
        {"type": "attachment", "id": "a1", "data": "not base64!"},
        {"type": "prompt", "id": "a1", "data": "YWJj"},
    ]:
        with pytest.raises(transport.PromptError):
            transport.parse_attachment_chunk(transport.encode_frame(frame))


async def test_every_declared_attachment_must_arrive():
    attachments = (transport.Attachment("a1", "a.txt", "text/plain", 3),)
    deadline = asyncio.get_running_loop().time() + 10
    reader = transport.LineReader(Reader([chunk()]))
    assembled = await transport.assemble_attachments(reader, attachments, deadline)
    assert assembled[0].data == b"abc"

    with pytest.raises(transport.PromptError):
        await transport.assemble_attachments(
            transport.LineReader(Reader([chunk(data=b"ab")])),
            attachments,
            deadline,
        )
    with pytest.raises(transport.PromptError):
        await transport.assemble_attachments(
            transport.LineReader(Reader([chunk("a2")])), attachments, deadline
        )
    with pytest.raises(transport.PromptError):
        await transport.assemble_attachments(
            transport.LineReader(Reader([chunk(data=b"abcd")])),
            attachments,
            deadline,
        )


@pytest.mark.asyncio
async def test_trailing_attachment_frame_is_rejected(tmp_path, client_key):
    calls = []

    async def handler(prompt, session, key, attachments):
        calls.append(attachments)
        await session.finish()

    server = transport.ChannelServer(
        config(tmp_path), allowlist(tmp_path, public_key_hex(client_key)), handler
    )
    await server.start()
    try:
        reader, writer, nonce = await open_client(server.port)
        await authenticate(reader, writer, client_key, nonce)
        await write_frame(
            writer,
            {
                "type": "prompt",
                "text": "hi",
                "attachments": [meta(size=3)],
            },
        )
        await write_frame(writer, chunk(data=b"a"))
        await write_frame(writer, chunk(data=b"b"))
        await write_frame(writer, chunk(data=b"c"))
        await write_frame(writer, chunk(data=b"d"))
        frames = await read_until_terminal(reader)
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()

    assert frames == [
        {"type": "error", "message": transport.ERR_INVALID_ATTACHMENT}
    ]
    assert calls == []


@pytest.mark.asyncio
async def test_complete_attachments_reach_the_handler(tmp_path, client_key):
    seen = []

    async def handler(prompt, session, key, attachments):
        seen.extend(attachments)
        await session.append(attachments[0].data.decode())
        await session.finish()

    server = transport.ChannelServer(
        config(tmp_path), allowlist(tmp_path, public_key_hex(client_key)), handler
    )
    await server.start()
    try:
        reader, writer, nonce = await open_client(server.port)
        await authenticate(reader, writer, client_key, nonce)
        await write_frame(
            writer,
            {
                "type": "prompt",
                "text": "hi",
                "attachments": [meta(size=3)],
            },
        )
        await write_frame(writer, chunk(data=b"a"))
        await write_frame(writer, chunk(data=b"bc"))
        frames = await read_until_terminal(reader)
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()

    assert [frame["type"] for frame in frames] == ["start", "delta", "done"]
    assert seen[0].metadata.name == "a.txt"
    assert seen[0].data == b"abc"


@pytest.mark.asyncio
async def test_attachment_rejected_when_handler_cannot_take_them(
    tmp_path, client_key
):
    called = []

    async def handler(prompt, session, key):
        called.append(True)
        await session.finish()

    server = transport.ChannelServer(
        config(tmp_path), allowlist(tmp_path, public_key_hex(client_key)), handler
    )
    await server.start()
    try:
        reader, writer, nonce = await open_client(server.port)
        await authenticate(reader, writer, client_key, nonce)
        await write_frame(
            writer, {"type": "prompt", "text": "hi", "attachments": [meta()]}
        )
        frames = await read_until_terminal(reader)
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()

    assert frames == [
        {"type": "error", "message": transport.ERR_ATTACHMENT_REJECTED}
    ]
    assert called == []


@pytest.mark.asyncio
async def test_oversized_attachment_line_is_rejected(tmp_path, client_key):
    calls = []

    async def handler(prompt, session, key, attachments):
        calls.append(attachments)
        await session.finish()

    server = transport.ChannelServer(
        config(tmp_path), allowlist(tmp_path, public_key_hex(client_key)), handler
    )
    await server.start()
    try:
        reader, writer, nonce = await open_client(server.port)
        await authenticate(reader, writer, client_key, nonce)
        await write_frame(
            writer,
            {
                "type": "prompt",
                "text": "hi",
                "attachments": [meta(size=100 * 1024)],
            },
        )
        line = transport.encode_frame(chunk(data=b"x" * (80 * 1024)))
        assert len(line) > transport.MAX_FRAME_BYTES
        writer.write(line)
        await writer.drain()
        frames = await read_until_terminal(reader)
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()

    assert frames == [
        {"type": "error", "message": transport.ERR_ATTACHMENT_TOO_LARGE}
    ]
    assert calls == []


@pytest.mark.asyncio
async def test_gateway_stages_attachments_into_the_event(tmp_path, monkeypatch):
    base = types.ModuleType("gateway.platforms.base")
    staged_calls = []

    async def cache_media_bytes_async(data, **kwargs):
        staged_calls.append(("image", data, kwargs))
        return types.SimpleNamespace(path="/cache/image.png")

    async def cache_document_from_bytes_async(data, filename):
        staged_calls.append(("document", data, filename))
        return "/cache/document.txt"

    base.cache_media_bytes_async = cache_media_bytes_async
    base.cache_document_from_bytes_async = cache_document_from_bytes_async
    base.MessageType = types.SimpleNamespace(TEXT="text")
    monkeypatch.setitem(sys.modules, "gateway", types.ModuleType("gateway"))
    monkeypatch.setitem(sys.modules, "gateway.platforms", types.ModuleType("gateway.platforms"))
    monkeypatch.setitem(sys.modules, "gateway.platforms.base", base)

    class Adapter:
        def build_source(self, **kwargs):
            return kwargs

        async def handle_message(self, event):
            self.event = event

    events = []

    def event_factory(**kwargs):
        events.append(kwargs)
        return kwargs

    service = gateway_adapter.ChannelService(
        config=config(tmp_path),
        allowlist=allowlist(tmp_path),
    )
    adapter = Adapter()
    handler = gateway_adapter.build_prompt_handler(service, adapter, event_factory)
    from helpers import FakeWriter

    stream = transport.StreamSession(
        FakeWriter(),
        client_key="ab" * 32,
        session_id="s1",
        chat_id="chat",
    )
    data = (
        transport.AttachmentData(
            transport.Attachment("a1", "doc.txt", "text/plain", 3), b"abc"
        ),
        transport.AttachmentData(
            transport.Attachment("a2", "image.png", "image/png", 3), b"png"
        ),
    )
    await handler(
        transport.Prompt("s1", "look", tuple(item.metadata for item in data)),
        stream,
        "ab" * 32,
        data,
    )

    assert [call[0] for call in staged_calls] == ["document", "image"]
    assert events[0]["media_urls"] == ["/cache/document.txt", "/cache/image.png"]
    assert events[0]["media_filenames"] == ["doc.txt", "image.png"]
    assert events[0]["media_types"] == ["text/plain", "image/png"]


@pytest.mark.asyncio
async def test_handler_signature_is_bound_once_for_two_prompts(
    tmp_path, client_key, monkeypatch
):
    import inspect as inspect_module

    from transport_core import server as server_module

    calls = []

    def counting_signature(handler):
        calls.append(handler)
        return inspect_module.signature(handler)

    monkeypatch.setattr(
        server_module,
        "inspect",
        types.SimpleNamespace(
            signature=counting_signature,
            isawaitable=inspect_module.isawaitable,
        ),
    )

    async def handler(prompt, session, key, attachments):
        del prompt, key, attachments
        await session.finish()

    server = transport.ChannelServer(
        config(tmp_path), allowlist(tmp_path, public_key_hex(client_key)), handler
    )
    await server.start()
    try:
        for offset in (0, 100):
            reader, writer, nonce = await open_client(server.port)
            await authenticate(reader, writer, client_key, nonce)
            await write_frame(
                writer, {"type": "prompt", "text": f"hi{offset}",
                         "attachments": [meta()]}
            )
            await write_frame(writer, chunk(data=b"abc"))
            frames = await read_until_terminal(reader)
            assert frames[-1]["type"] == "done"
            writer.close()
            await writer.wait_closed()
    finally:
        await server.stop()

    assert len(calls) == 1
