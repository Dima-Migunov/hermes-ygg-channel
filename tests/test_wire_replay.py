"""Recorded pre-refactor frames must still replay byte-identically.

The baseline was captured from the tree before the ``transport`` module split
and the hot-path changes (see ``openspec/changes/quality-refactor/notes``).
Only the random challenge nonce is normalized.
"""

from __future__ import annotations

import base64
import hashlib
import json
from types import SimpleNamespace

import gateway_adapter
import transport
from helpers import (
    FakeWriter,
    authenticate,
    echo_handler,
    free_port,
    hello_frame,
    open_client,
    open_file_get,
    public_key_hex,
    read_json,
    read_until_terminal,
    write_frame,
)

BASELINE = json.loads(
    r"""{
 "catalog": [
  {
   "name": "ygg_info",
   "description": "Show the Yggdrasil address, ticket, status, and allowlist size",
   "category": "Plugins",
   "args_hint": "",
   "argument_mode": null,
   "aliases": [
    "ygg-info"
   ],
   "subcommands": []
  },
  {
   "name": "ygg_allow",
   "description": "Authorize a client public key: /ygg_allow <public-key>",
   "category": "Plugins",
   "args_hint": "<public-key>",
   "argument_mode": "text",
   "aliases": [
    "ygg-allow"
   ],
   "subcommands": []
  },
  {
   "name": "ygg_revoke",
   "description": "Revoke a client public key: /ygg_revoke <public-key>",
   "category": "Plugins",
   "args_hint": "<public-key>",
   "argument_mode": "text",
   "aliases": [
    "ygg-revoke"
   ],
   "subcommands": []
  }
 ],
 "echo": {
  "challenge": {
   "type": "challenge",
   "protocol": 1,
   "nonce": "<nonce>"
  },
  "frames": [
   {
    "type": "start",
    "session_id": "default"
   },
   {
    "type": "delta",
    "content": "echo: hello"
   },
   {
    "type": "done"
   }
  ]
 },
 "session": [
  {
   "type": "start",
   "session_id": "s1"
  },
  {
   "type": "file_ref",
   "id": "file-1",
   "name": "asset.bin",
   "mime": "application/octet-stream",
   "size": 102400,
   "sha256": "27783e87963a4efb6829b531c9ba57b44f45797f6770bd637fbf0d807cbdbae0"
  },
  {
   "type": "tool",
   "id": "call-1",
   "name": "read_file",
   "arguments": {
    "path": "/tmp/x"
   }
  },
  {
   "type": "delta",
   "content": "text \u00e9\ud83d\ude00"
  },
  {
   "type": "done",
   "metadata": {
    "schema": 1,
    "generated_at": "2026-12-13T00:00:00.000Z",
    "latency_ms": 1
   }
  }
 ],
 "text_download": {
  "hello": {
   "type": "hello",
   "protocol": 1,
   "features": [
    "attachments",
    "generative-ui",
    "ui-control",
    "file-transfer",
    "file-transfer-binary"
   ]
  },
  "frames": [
   {
    "type": "file_data",
    "file_id": "file-1",
    "offset": 0,
    "eof": false,
    "data_sha256": "955b09b417674600246d1b21a1ab6ef5f7e98758b8ecc884246581e31faae744",
    "data_bytes": 36864
   },
   {
    "type": "file_data",
    "file_id": "file-1",
    "offset": 36864,
    "eof": false,
    "data_sha256": "955b09b417674600246d1b21a1ab6ef5f7e98758b8ecc884246581e31faae744",
    "data_bytes": 36864
   },
   {
    "type": "file_data",
    "file_id": "file-1",
    "offset": 73728,
    "eof": true,
    "data_sha256": "421ae2620457ebf1632821425b2fe3c6183b52fce9116c0a1634610eb60fb39f",
    "data_bytes": 28672
   }
  ]
 },
 "binary_download": {
  "header": {
   "type": "file_data_start",
   "file_id": "file-1",
   "offset": 1000,
   "size": 102400,
   "remaining": 101400
  },
  "payload_sha256": "17db37f0284ed3af84047cfba0b73f3c84cd76b04fbe207522e55ef73edbf992",
  "payload_matches_offset": true
 }
}
"""
)


def config(tmp_path, name: str) -> transport.ChannelConfig:
    return transport.ChannelConfig(
        state_dir=tmp_path / name, local_port=free_port(), turn_timeout=5.0
    )


def allowlist(tmp_path, name: str, key: str) -> transport.Allowlist:
    return transport.Allowlist(tmp_path / name / "a.json", env_reader=lambda: key)


async def test_recorded_echo_turn_replays(tmp_path, client_key):
    key = public_key_hex(client_key)
    server = transport.ChannelServer(
        config(tmp_path, "echo"), allowlist(tmp_path, "echo", key), echo_handler
    )
    await server.start()
    try:
        reader, writer, nonce = await open_client(server.port)
        challenge = {"type": "challenge", "protocol": 1, "nonce": "<nonce>"}
        await authenticate(reader, writer, client_key, nonce)
        await write_frame(writer, {"type": "prompt", "text": "hello"})
        frames = await read_until_terminal(reader)
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()

    assert challenge == BASELINE["echo"]["challenge"]
    assert frames == BASELINE["echo"]["frames"]


async def test_recorded_session_frames_replay():
    content = bytes(range(256)) * 400
    writer = FakeWriter()
    session = transport.StreamSession(
        writer,
        client_key="ab" * 32,
        session_id="s1",
        chat_id="chat",
        negotiated_features=frozenset(
            {"file-transfer", "file-transfer-binary", "generative-ui"}
        ),
    )
    await session.start()
    await session.emit_file_ref(
        "file-1",
        "asset.bin",
        "application/octet-stream",
        len(content),
        hashlib.sha256(content).hexdigest(),
    )
    await session.emit_tool("call-1", "read_file", {"path": "/tmp/x"})
    await session.append("text \u00e9\U0001f600")
    await session.finish(
        {"schema": 1, "generated_at": "2026-12-13T00:00:00.000Z", "latency_ms": 1}
    )

    assert writer.frames() == BASELINE["session"]


def _server(tmp_path, client_key, content: bytes) -> transport.ChannelServer:
    path = tmp_path / "asset.bin"
    path.write_bytes(content)
    offer = SimpleNamespace(
        path=path,
        name="asset.bin",
        mime="application/octet-stream",
        size=len(content),
        sha256=hashlib.sha256(content).hexdigest(),
    )
    server = transport.ChannelServer(
        config(tmp_path, "files"),
        allowlist(tmp_path, "files", public_key_hex(client_key)),
    )
    server.file_offer_provider = lambda key, file_id: offer if file_id == "file-1" else None
    return server


async def test_recorded_text_download_replays(tmp_path, client_key):
    content = bytes(range(256)) * 400
    server = _server(tmp_path, client_key, content)
    await server.start()
    try:
        reader, writer, nonce = await open_client(server.port)
        await write_frame(
            writer, {**hello_frame(client_key, nonce), "features": ["file-transfer"]}
        )
        hello = await read_json(reader)
        await write_frame(
            writer, {"type": "file_get", "file_id": "file-1", "offset": 0}
        )
        frames = []
        while True:
            frame = await read_json(reader)
            if frame is None:
                break
            frames.append(frame)
            if frame["type"] == "file_data" and frame["eof"]:
                break
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()

    received = []
    for frame in frames:
        if frame["type"] == "file_data":
            raw = base64.b64decode(frame["data"])
            frame = {
                key: value for key, value in frame.items() if key != "data"
            } | {"data_sha256": hashlib.sha256(raw).hexdigest(), "data_bytes": len(raw)}
        received.append(frame)

    assert hello == BASELINE["text_download"]["hello"]
    assert received == BASELINE["text_download"]["frames"]
    assert b"".join(base64.b64decode(f["data"]) for f in frames) == content


async def test_recorded_binary_download_replays(tmp_path, client_key):
    content = bytes(range(256)) * 400
    server = _server(tmp_path, client_key, content)
    await server.start()
    try:
        reader, writer, _reply = await open_file_get(
            server, client_key, "file-1", offset=1000
        )
        header = json.loads((await reader.readuntil(b"\n"))[:-1])
        payload = await reader.readexactly(header["remaining"])
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()

    baseline = BASELINE["binary_download"]
    assert header == baseline["header"]
    assert hashlib.sha256(payload).hexdigest() == baseline["payload_sha256"]
    assert payload == content[1000:]


def test_recorded_command_catalog_replays():
    catalog = gateway_adapter.build_command_catalog()

    assert catalog == BASELINE["catalog"]
