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
    open_file_get,
    public_key_hex,
    read_frame,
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


async def test_stream_emits_preview_and_falls_back_without_it():
    writer = FakeWriter()
    session = transport.StreamSession(
        writer,
        client_key="ab" * 32,
        session_id="s1",
        chat_id="chat",
        negotiated_features=frozenset({"file-transfer"}),
    )
    await session.start()
    digest = hashlib.sha256(b"x").hexdigest()
    preview = base64.b64encode(b"\xff\xd8\xff" + b"x" * 61).decode("ascii")

    assert await session.emit_file_ref(
        "file-1", "photo.png", "image/png", 11, digest, preview
    )
    assert await session.emit_file_ref(
        "file-2", "photo.png", "image/png", 11, digest, "not-base64!"
    )
    assert await session.emit_file_ref(
        "file-3", "photo.png", "image/png", 11, digest, "A" * 40000
    )
    await session.finish()

    refs = [frame for frame in writer.frames() if frame["type"] == "file_ref"]
    assert len(refs) == 3
    assert refs[0]["preview"] == preview
    assert refs[0]["sha256"] == digest
    assert "preview" not in refs[1]
    assert "preview" not in refs[2]
    assert refs[1]["sha256"] == refs[2]["sha256"] == digest
    for frame in refs:
        assert len(transport.encode_frame(frame)) <= transport.MAX_FILE_REF_BYTES


async def test_stream_drops_preview_when_frame_would_exceed_cap(monkeypatch):
    import transport_core.frames as frames_module

    preview = base64.b64encode(b"\xff\xd8\xff" + b"x" * 2000).decode("ascii")
    assert len(preview) > 2000
    monkeypatch.setattr(frames_module, "MAX_FILE_REF_BYTES", 2000)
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
        "file-1", "photo.png", "image/png", 11, hashlib.sha256(b"x").hexdigest(), preview
    )
    await session.finish()

    ref = [frame for frame in writer.frames() if frame["type"] == "file_ref"][0]
    assert "preview" not in ref
    assert len(transport.encode_frame(ref)) <= 2000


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


def test_file_data_start_builder_validator_round_trip():
    frame = transport.file_data_start_frame("file-1", 6, 11)
    assert frame == {
        "type": "file_data_start",
        "file_id": "file-1",
        "offset": 6,
        "size": 11,
        "remaining": 5,
    }
    assert transport.validate_file_data_start(frame) is True
    raw = transport.encode_frame(frame)
    assert transport.parse_file_data_start(raw) == frame
    assert len(raw) <= transport.MAX_FRAME_BYTES
    for bad in [
        {**frame, "remaining": 4},
        {**frame, "remaining": 6},
        {**frame, "offset": 11},
        {**frame, "offset": 12, "remaining": -1},
        {**frame, "offset": -1},
        {**frame, "offset": "6"},
        {**frame, "size": 0},
        {**frame, "size": transport.MAX_FILE_OFFER_BYTES + 1},
        {**frame, "file_id": "../x"},
        {**frame, "type": "file_data"},
        {key: value for key, value in frame.items() if key != "remaining"},
    ]:
        assert transport.validate_file_data_start(bad) is False
    assert transport.file_data_start_frame("file-1", 11, 11) is None
    assert transport.file_data_start_frame("file-1", -1, 11) is None
    assert transport.file_data_start_frame("../x", 0, 11) is None
    assert transport.parse_file_data_start(b"not json") is None


def _binary_server(tmp_path, client_key, content: bytes):
    path = tmp_path / "blob.bin"
    path.write_bytes(content)
    offers = {
        (public_key_hex(client_key), "file-1"): SimpleNamespace(
            path=path,
            name="blob.bin",
            mime="application/octet-stream",
            size=len(content),
            sha256=hashlib.sha256(content).hexdigest(),
        )
    }
    server = transport.ChannelServer(
        config(tmp_path), allowlist(tmp_path, public_key_hex(client_key))
    )
    server.file_offer_provider = lambda key, file_id: offers.get((key, file_id))
    return server


async def _binary_get(server, client_key, file_id: str, offset: int, features):
    reader, writer, nonce = await open_client(server.port)
    await write_frame(
        writer, {**hello_frame(client_key, nonce), "features": features}
    )
    reply = await read_json(reader)
    await write_frame(
        writer, {"type": "file_get", "file_id": file_id, "offset": offset}
    )
    return reader, writer, reply


async def test_binary_advertised_only_while_serving_available(tmp_path):
    server = transport.ChannelServer(config(tmp_path), allowlist(tmp_path))
    assert "file-transfer" in server.advertised_features()
    assert "file-transfer-binary" not in server.advertised_features()
    server.file_offer_provider = lambda key, file_id: None
    assert "file-transfer-binary" in server.advertised_features()


async def test_binary_download_full_resume_and_raw_payload(tmp_path, client_key):
    content = bytes(range(256)) * 2400  # 600 KiB, spans header/payload chunks
    server = _binary_server(tmp_path, client_key, content)
    await server.start()
    try:
        reader, writer, reply = await _binary_get(
            server, client_key, "file-1", 0,
            ["file-transfer", "file-transfer-binary"],
        )
        assert "file-transfer-binary" in reply["features"]
        raw_header = await read_frame(reader)
        header = transport.parse_file_data_start(raw_header)
        assert header == {
            "type": "file_data_start",
            "file_id": "file-1",
            "offset": 0,
            "size": len(content),
            "remaining": len(content),
        }
        payload = await reader.readexactly(len(content))
        assert payload == content
        assert await reader.read(1) == b""
        writer.close()
        await writer.wait_closed()

        reader, writer, _ = await _binary_get(
            server, client_key, "file-1", 1000,
            ["file-transfer", "file-transfer-binary"],
        )
        header = transport.parse_file_data_start(await read_frame(reader))
        assert header["offset"] == 1000
        assert header["remaining"] == len(content) - 1000
        assert await reader.readexactly(header["remaining"]) == content[1000:]
        writer.close()
        await writer.wait_closed()
    finally:
        await server.stop()


async def test_binary_refusals_are_pre_payload_text_errors(tmp_path, client_key):
    content = b"hello world"
    server = _binary_server(tmp_path, client_key, content)
    await server.start()
    features = ["file-transfer", "file-transfer-binary"]
    try:
        for file_id, offset in [("missing", 0), ("file-1", 11), ("file-1", 99)]:
            reader, writer, _ = await _binary_get(
                server, client_key, file_id, offset, features
            )
            reply = await read_json(reader)
            assert reply == {
                "type": "error",
                "message": transport.ERR_FILE_UNAVAILABLE,
            }
            assert await reader.read(1) == b""
            writer.close()
            await writer.wait_closed()
    finally:
        await server.stop()


async def test_binary_other_clients_offer_is_refused(tmp_path, client_key):
    path = tmp_path / "blob.bin"
    path.write_bytes(b"hello world")
    # Offer is scoped to a different client public key than the requester's.
    offers = {
        ("cd" * 32, "file-1"): SimpleNamespace(
            path=path, name="blob.bin", mime="application/octet-stream",
            size=11, sha256=None,
        )
    }
    server = transport.ChannelServer(
        config(tmp_path), allowlist(tmp_path, public_key_hex(client_key))
    )
    server.file_offer_provider = lambda key, file_id: offers.get((key, file_id))
    await server.start()
    try:
        reader, writer, _ = await _binary_get(
            server, client_key, "file-1", 0,
            ["file-transfer", "file-transfer-binary"],
        )
        reply = await read_json(reader)
        assert reply == {
            "type": "error",
            "message": transport.ERR_FILE_UNAVAILABLE,
        }
        assert await reader.read(1) == b""
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()


async def test_text_fallback_when_server_did_not_advertise_binary(
    tmp_path, client_key
):
    content = b"hello world"
    server = _binary_server(tmp_path, client_key, content)
    advertised = [f for f in server.advertised_features() if f != "file-transfer-binary"]
    server.advertised_features = lambda: list(advertised)  # old server
    await server.start()
    try:
        reader, writer, reply = await _binary_get(
            server, client_key, "file-1", 0,
            ["file-transfer", "file-transfer-binary"],
        )
        assert "file-transfer-binary" not in reply["features"]
        frame = await read_json(reader)
        assert frame["type"] == "file_data"
        assert base64.b64decode(frame["data"]) == content
        assert frame["eof"] is True
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()


async def test_stalled_binary_write_is_cut_by_idle_timeout(
    tmp_path, client_key, monkeypatch
):
    import asyncio

    content = b"x" * (transport.FILE_BINARY_CHUNK_BYTES * 64)  # 16 MiB
    server = _binary_server(tmp_path, client_key, content)
    monkeypatch.setattr(transport, "FILE_DOWNLOAD_IDLE_TIMEOUT", 0.2)
    await server.start()
    try:
        reader, writer, _reply = await open_file_get(server, client_key, "file-1")
        header = transport.parse_file_data_start(await read_frame(reader))
        assert header is not None and header["remaining"] == len(content)

        # Stop reading: the server blocks on drain and the idle timeout cuts it.
        await asyncio.sleep(1.0)
        received = bytearray()
        while True:
            chunk = await asyncio.wait_for(reader.read(256 * 1024), timeout=5)
            if not chunk:
                break
            received.extend(chunk)
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()

    assert 0 < len(received) < len(content)
    assert not received.startswith(b'{"type":"error"')


async def test_stalled_loopback_reader_is_cut_and_download_resumes(
    tmp_path, client_key, monkeypatch
):
    import asyncio

    block = bytes(range(256)) * 4096  # 1 MiB
    content = block * 32  # 32 MiB, exceeds loopback socket buffers
    server = _binary_server(tmp_path, client_key, content)
    monkeypatch.setattr(transport, "FILE_DOWNLOAD_IDLE_TIMEOUT", 0.3)
    await server.start()
    features = ["file-transfer", "file-transfer-binary"]
    try:
        reader, writer, _ = await _binary_get(
            server, client_key, "file-1", 0, features
        )
        header = transport.parse_file_data_start(await read_frame(reader))
        assert header["remaining"] == len(content)
        received = bytearray()
        # Stop reading briefly so the server blocks and idles out,
        # then drain whatever arrived before the close.
        await asyncio.sleep(1.5)
        while True:
            chunk = await asyncio.wait_for(reader.read(256 * 1024), timeout=10)
            if not chunk:
                break
            received.extend(chunk)
        writer.close()
        await writer.wait_closed()
        assert 0 < len(received) < len(content)

        reader, writer, _ = await _binary_get(
            server, client_key, "file-1", len(received), features
        )
        header = transport.parse_file_data_start(await read_frame(reader))
        suffix = await reader.readexactly(header["remaining"])
        assert bytes(received) + suffix == content
    finally:
        writer.close()
        await writer.wait_closed()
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
