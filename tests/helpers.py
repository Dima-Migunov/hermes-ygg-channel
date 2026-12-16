"""Shared client helpers for loopback protocol tests."""

from __future__ import annotations

import asyncio
import json
import socket
from typing import Any, Optional

from transport import encode_frame, read_frame

HI = "hermes-ygg-hello/1"


class FakeWriter:
    def __init__(self) -> None:
        self.data = bytearray()
        self.closed = False
        self.fail_writes = False

    def write(self, payload: bytes) -> None:
        if self.fail_writes:
            raise ConnectionResetError("client closed")
        self.data.extend(payload)

    async def drain(self) -> None:
        return None

    def close(self) -> None:
        self.closed = True

    async def wait_closed(self) -> None:
        return None

    def frames(self) -> list[dict]:
        lines = bytes(self.data).splitlines()
        return [json.loads(line) for line in lines if line]


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def public_key_hex(private_key: Any) -> str:
    return private_key.public_key().public_bytes_raw().hex()


def hello_frame(private_key: Any, nonce: str) -> dict:
    public_key = public_key_hex(private_key)
    message = f"{HI} {nonce} {public_key}".encode("ascii")
    return {
        "type": "hello",
        "protocol": 1,
        "pubkey": public_key,
        "nonce": nonce,
        "sig": private_key.sign(message).hex(),
    }


async def write_frame(writer: Any, frame: dict) -> None:
    writer.write(encode_frame(frame))
    await writer.drain()


async def start_exchange(
    server: Any,
    private_key: Any,
    text: str,
    *,
    session_id: str = "default",
    features: tuple[str, ...] = (),
) -> tuple[Any, Any, FakeWriter]:
    """Drive one authenticated server exchange over an in-memory stream."""
    reader = asyncio.StreamReader()
    writer = FakeWriter()
    task = asyncio.create_task(server._handle_client(reader, writer))
    for _ in range(100):
        if writer.frames():
            break
        await asyncio.sleep(0)
    challenge = writer.frames()[0]
    assert challenge["type"] == "challenge"
    hello = hello_frame(private_key, challenge["nonce"])
    if features:
        hello["features"] = list(features)
    reader.feed_data(encode_frame(hello))
    reader.feed_data(
        encode_frame(
            {"type": "prompt", "session_id": session_id, "text": text}
        )
    )
    reader.feed_eof()
    return task, reader, writer


async def wait_until(predicate: Any, timeout: float = 2.0) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.005)
    raise AssertionError("condition was not met in time")


async def read_json(reader: Any, timeout: float = 2.0) -> Optional[dict]:
    raw = await asyncio.wait_for(read_frame(reader), timeout=timeout)
    if raw is None:
        return None
    return json.loads(raw)


async def open_client(port: int) -> tuple[Any, Any, str]:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    challenge = await read_json(reader)
    assert challenge is not None and challenge["type"] == "challenge"
    return reader, writer, challenge["nonce"]


async def authenticate(
    reader: Any, writer: Any, private_key: Any, nonce: str
) -> dict:
    await write_frame(writer, hello_frame(private_key, nonce))
    reply = await read_json(reader)
    assert reply is not None
    return reply


async def read_until_terminal(reader: Any, timeout: float = 5.0) -> list[dict]:
    frames: list[dict] = []
    while True:
        frame = await read_json(reader, timeout=timeout)
        if frame is None:
            return frames
        frames.append(frame)
        if frame.get("type") in {"done", "error"}:
            return frames


async def echo_handler(prompt: Any, session: Any, client_key: str) -> None:
    del client_key
    await session.append(f"echo: {prompt.text}")
    await session.finish()


async def fail_handler(prompt: Any, session: Any, client_key: str) -> None:
    del prompt, client_key
    await session.fail("internal_error")


async def open_file_get(
    server: Any,
    private_key: Any,
    file_id: str,
    offset: int = 0,
    features: tuple[str, ...] = ("file-transfer", "file-transfer-binary"),
) -> tuple[Any, Any, dict]:
    """Authenticate with file features and send one ``file_get``."""
    reader, writer, nonce = await open_client(server.port)
    await write_frame(writer, {**hello_frame(private_key, nonce), "features": list(features)})
    reply = await read_json(reader)
    await write_frame(
        writer, {"type": "file_get", "file_id": file_id, "offset": offset}
    )
    return reader, writer, reply
