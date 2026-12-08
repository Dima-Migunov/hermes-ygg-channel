"""Tool frame, done metadata, and stream emission tests."""

from __future__ import annotations

import json

import pytest

import transport
from helpers import FakeWriter


def test_ordinary_tool_frame_is_bounded():
    frame = transport.tool_frame(
        "call-1", "read_file", {"path": "/tmp/x"}, truncated=True
    )
    assert frame == {
        "type": "tool",
        "id": "call-1",
        "name": "read_file",
        "arguments": {"path": "/tmp/x"},
        "truncated": True,
    }
    assert len(transport.encode_frame(frame)) <= transport.MAX_TOOL_FRAME_BYTES


def test_tool_frame_requires_name_and_object_arguments():
    assert transport.tool_frame("", "", {}) is None
    assert transport.tool_frame("", "read_file", "not-an-object") is None
    assert transport.tool_frame("", "read_file", None) is None


def test_oversized_ordinary_tool_frame_is_dropped():
    assert (
        transport.tool_frame("", "read_file", {"path": "x" * (17 * 1024)})
        is None
    )


def test_ui_tool_frame_allows_the_negotiated_cap():
    frame = transport.ui_tool_frame(
        "call-1",
        "present",
        {"components": [{"text": "x" * (100 * 1024)}]},
        mode="present",
        request_id="req-1",
    )
    assert frame is not None
    assert frame["mode"] == "present"
    assert 64 * 1024 < len(transport.encode_frame(frame)) <= 256 * 1024


def test_ui_tool_frame_rejects_unknown_modes():
    assert (
        transport.ui_tool_frame(
            "call-1", "present", {}, mode="execute", request_id="req-1"
        )
        is None
    )


def test_done_metadata_requires_the_documented_shape():
    good = {
        "schema": 1,
        "generated_at": "2026-12-08T10:00:00.000Z",
        "latency_ms": 42,
        "model": "gpt-5.1",
        "provider": "openai",
        "usage": {"input_tokens": 1, "output_tokens": 2},
    }
    assert transport.done_frame(good) == {"type": "done", "metadata": good}

    for bad in [
        None,
        {},
        {"schema": "1", "generated_at": "2026-12-08T10:00:00.000Z", "latency_ms": 1},
        {"schema": 1, "generated_at": "not-a-time", "latency_ms": 1},
        {"schema": 1, "generated_at": "2026-12-08T10:00:00.000+03:00", "latency_ms": 1},
        {"schema": 1, "generated_at": "2026-12-08T10:00:00.000Z", "latency_ms": -1},
        {"schema": 1, "generated_at": "2026-12-08T10:00:00.000Z", "latency_ms": True},
    ]:
        assert transport.done_frame(bad) == {"type": "done"}


def test_oversized_done_metadata_is_dropped():
    metadata = {
        "schema": 1,
        "generated_at": "2026-12-08T10:00:00.000Z",
        "latency_ms": 1,
        "model": "m" * (transport.MAX_METADATA_BYTES + 1),
    }
    assert transport.done_frame(metadata) == {"type": "done"}


def frames(writer: FakeWriter) -> list[dict]:
    return writer.frames()


async def test_stream_emits_tool_before_delta_and_metadata_on_done():
    writer = FakeWriter()
    session = transport.StreamSession(
        writer,
        client_key="ab" * 32,
        session_id="s1",
        chat_id="chat",
        negotiated_features=frozenset({"generative-ui"}),
    )
    await session.start()
    assert await session.emit_tool("call-1", "read_file", {"path": "/tmp/x"})
    await session.append("Reading /tmp/x...\n")
    await session.finish(
        {
            "schema": 1,
            "generated_at": "2026-12-08T10:00:00.000Z",
            "latency_ms": 5,
        }
    )
    assert [frame["type"] for frame in frames(writer)] == [
        "start",
        "tool",
        "delta",
        "done",
    ]
    assert frames(writer)[-1]["metadata"]["latency_ms"] == 5


async def test_stream_skips_tool_frames_without_negotiation():
    writer = FakeWriter()
    session = transport.StreamSession(
        writer, client_key="ab" * 32, session_id="s1", chat_id="chat"
    )
    await session.start()
    assert not await session.emit_tool("call-1", "read_file", {"path": "x"})
    await session.append("hi")
    await session.finish()
    assert [frame["type"] for frame in frames(writer)] == [
        "start",
        "delta",
        "done",
    ]


async def test_emit_tool_after_terminal_is_ignored():
    writer = FakeWriter()
    session = transport.StreamSession(
        writer,
        client_key="ab" * 32,
        session_id="s1",
        chat_id="chat",
        negotiated_features=frozenset({"generative-ui"}),
    )
    await session.start()
    await session.finish()
    assert not await session.emit_tool("call-1", "read_file", {"path": "x"})
    assert [frame["type"] for frame in frames(writer)] == ["start", "done"]
