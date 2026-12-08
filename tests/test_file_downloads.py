"""File offer and chunked download tests."""

from __future__ import annotations

import base64
import hashlib
from types import SimpleNamespace

import pytest

import transport
from helpers import (
    FakeWriter,
    authenticate,
    hello_frame,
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


def offer(**overrides) -> dict:
    frame = {
        "type": "file_ref",
        "id": "file-1",
        "name": "report.txt",
        "mime": "text/plain",
        "size": 11,
        "sha256": hashlib.sha256(b"hello world").hexdigest(),
    }
    frame.update(overrides)
    return frame


def test_file_offer_validation():
    assert transport.validate_file_ref(offer()) is True
    for bad in [
        offer(id="../x"),
        offer(id=""),
        offer(name="../x"),
        offer(name=""),
        offer(mime=""),
        offer(size=0),
        offer(size=-1),
        offer(size=transport.MAX_FILE_OFFER_BYTES + 1),
        offer(sha256="nope"),
        {**offer(), "type": "delta"},
    ]:
        assert transport.validate_file_ref(bad) is False


def test_file_ref_builder_bounds_the_frame():
    frame = transport.file_ref_frame(
        "file-1", "report.txt", "text/plain", 11, hashlib.sha256(b"x").hexdigest()
    )
    assert frame["type"] == "file_ref"
    assert frame["sha256"] == hashlib.sha256(b"x").hexdigest()
    assert transport.file_ref_frame("bad/id", "x", "text/plain", 1) is None


def test_file_get_parser():
    assert transport.parse_file_get(
        b'{"type":"file_get","file_id":"file-1","offset":0}'
    ) == ("file-1", 0)
    assert transport.parse_file_get(
        b'{"type":"file_get","file_id":"file-1","offset":1000}'
    ) == ("file-1", 1000)
    assert transport.parse_file_get(b'{"type":"prompt","text":"hi"}') is None
    for raw in [
        b'{"type":"file_get","file_id":"../x","offset":0}',
        b'{"type":"file_get","file_id":"file-1","offset":-1}',
        b'{"type":"file_get","file_id":"file-1","offset":"0"}',
        b'{"type":"file_get"}',
    ]:
        with pytest.raises(transport.PromptError):
            transport.parse_file_get(raw)


async def test_stream_emits_file_ref_only_when_negotiated():
    writer = FakeWriter()
    session = transport.StreamSession(
        writer,
        client_key="ab" * 32,
        session_id="s1",
        chat_id="chat",
        negotiated_features=frozenset({"file-transfer"}),
    )
    await session.start()
    assert await session.emit_file_ref(
        "file-1", "report.txt", "text/plain", 11, hashlib.sha256(b"x").hexdigest()
    )
    assert not await session.emit_file_ref(
        "file-1", "report.txt", "text/plain", 11, None
    )
    await session.finish()
    assert [frame["type"] for frame in writer.frames()] == [
        "start",
        "file_ref",
        "done",
    ]

    plain = FakeWriter()
    other = transport.StreamSession(
        plain, client_key="ab" * 32, session_id="s1", chat_id="chat"
    )
    await other.start()
    assert not await other.emit_file_ref("file-2", "x", "text/plain", 1, None)
    await other.finish()
    assert [frame["type"] for frame in plain.frames()] == ["start", "done"]


async def test_download_full_and_resumed_offset(tmp_path, client_key):
    content = b"hello world"
    path = tmp_path / "report.txt"
    path.write_bytes(content)
    offers = {
        (public_key_hex(client_key), "file-1"): SimpleNamespace(
            path=path,
            name="report.txt",
            mime="text/plain",
            size=len(content),
            sha256=hashlib.sha256(content).hexdigest(),
        )
    }
    server = transport.ChannelServer(
        config(tmp_path), allowlist(tmp_path, public_key_hex(client_key))
    )
    server.file_offer_provider = lambda key, file_id: offers.get((key, file_id))
    await server.start()

    async def download(offset: int) -> tuple[list[dict], bytes]:
        reader, writer, nonce = await open_client(server.port)
        await write_frame(
            writer,
            {
                **hello_frame(client_key, nonce),
                "features": ["file-transfer"],
            },
        )
        reply = await read_json(reader)
        assert "file-transfer" in reply["features"]
        await write_frame(
            writer, {"type": "file_get", "file_id": "file-1", "offset": offset}
        )
        received = bytearray()
        frames = []
        while True:
            frame = await read_json(reader)
            if frame is None:
                break
            frames.append(frame)
            if frame["type"] != "file_data":
                break
            assert frame["offset"] == len(received) + offset
            received.extend(base64.b64decode(frame["data"]))
            if frame["eof"]:
                break
        writer.close()
        await writer.wait_closed()
        return frames, bytes(received)

    try:
        frames, data = await download(0)
        assert data == content
        assert frames[-1]["type"] == "file_data"
        assert frames[-1]["eof"] is True
        assert frames[-1]["file_id"] == "file-1"

        resumed_frames, resumed = await download(6)
        assert resumed == content[6:]
        assert resumed_frames[0]["offset"] == 6
    finally:
        await server.stop()


async def test_unknown_file_id_returns_an_error(tmp_path, client_key):
    server = transport.ChannelServer(
        config(tmp_path), allowlist(tmp_path, public_key_hex(client_key))
    )
    server.file_offer_provider = lambda key, file_id: None
    await server.start()
    try:
        reader, writer, nonce = await open_client(server.port)
        await authenticate(reader, writer, client_key, nonce)
        await write_frame(
            writer, {"type": "file_get", "file_id": "missing", "offset": 0}
        )
        reply = await read_json(reader)
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()

    assert reply == {
        "type": "error",
        "message": transport.ERR_FILE_UNAVAILABLE,
    }


async def test_offset_past_the_end_is_refused(tmp_path, client_key):
    path = tmp_path / "report.txt"
    path.write_bytes(b"hello")
    server = transport.ChannelServer(
        config(tmp_path), allowlist(tmp_path, public_key_hex(client_key))
    )
    server.file_offer_provider = lambda key, file_id: SimpleNamespace(
        path=path, name="report.txt", mime="text/plain", size=5, sha256=None
    )
    await server.start()
    try:
        reader, writer, nonce = await open_client(server.port)
        await authenticate(reader, writer, client_key, nonce)
        await write_frame(
            writer, {"type": "file_get", "file_id": "file-1", "offset": 99}
        )
        reply = await read_json(reader)
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()

    assert reply == {
        "type": "error",
        "message": transport.ERR_FILE_UNAVAILABLE,
    }
