"""StreamSession delta, budget, terminal, and timeout tests."""

from __future__ import annotations

import asyncio

import transport
from helpers import FakeWriter


def make_session(writer, **kwargs) -> transport.StreamSession:
    kwargs.setdefault("max_response_bytes", 4 * 1024 * 1024)
    kwargs.setdefault("turn_timeout", 5.0)
    return transport.StreamSession(
        writer,
        client_key="ab" * 32,
        session_id="default",
        chat_id="ab" * 32 + ":default",
        **kwargs,
    )


async def test_start_append_finish_sequence():
    writer = FakeWriter()
    session = make_session(writer)

    await session.start()
    await session.append("hello")
    await session.finish()

    assert [frame["type"] for frame in writer.frames()] == [
        "start",
        "delta",
        "done",
    ]
    assert writer.frames()[1]["content"] == "hello"


async def test_long_multibyte_text_is_split_on_character_boundaries():
    writer = FakeWriter()
    session = make_session(writer)
    text = "é😀€" * 12000

    await session.start()
    await session.append(text)
    await session.finish()

    frames = writer.frames()
    deltas = [frame["content"] for frame in frames if frame["type"] == "delta"]
    assert "".join(deltas) == text
    assert all(len(chunk.encode("utf-8")) <= transport.MAX_DELTA_BYTES for chunk in deltas)
    assert len(deltas) > 1
    assert frames[-1]["type"] == "done"


async def test_response_budget_ends_with_response_too_large():
    writer = FakeWriter()
    session = make_session(writer, max_response_bytes=10)

    await session.start()
    await session.append("12345678901")
    await session.finish()

    frames = writer.frames()
    assert [frame["type"] for frame in frames] == ["start", "error"]
    assert frames[-1]["message"] == transport.ERR_RESPONSE_TOO_LARGE
    assert session.bytes_sent == 0


async def test_duplicate_finalization_is_ignored():
    writer = FakeWriter()
    session = make_session(writer)

    await session.start()
    await session.finish()
    await session.finish()
    await session.fail(transport.ERR_INTERNAL)
    await session.append("late")

    frames = writer.frames()
    assert [frame["type"] for frame in frames] == ["start", "done"]
    assert session.terminal
    assert not session.cancelled


async def test_turn_timeout_ends_with_timeout():
    writer = FakeWriter()
    session = make_session(writer, turn_timeout=0.05)

    async def slow():
        await asyncio.sleep(1)

    await session.start()
    await session.run_turn(slow())

    frames = writer.frames()
    assert [frame["type"] for frame in frames] == ["start", "error"]
    assert frames[-1]["message"] == transport.ERR_TIMEOUT


async def test_turn_failure_ends_with_internal_error():
    writer = FakeWriter()
    session = make_session(writer)

    async def broken():
        raise RuntimeError("boom")

    await session.start()
    await session.run_turn(broken())

    frames = writer.frames()
    assert [frame["type"] for frame in frames] == ["start", "error"]
    assert frames[-1]["message"] == transport.ERR_INTERNAL


async def test_turn_without_terminal_frame_gets_timeout():
    writer = FakeWriter()
    session = make_session(writer, turn_timeout=0.05)

    async def quiet():
        return None

    await session.start()
    await session.run_turn(quiet())

    frames = writer.frames()
    assert [frame["type"] for frame in frames] == ["start", "error"]
    assert frames[-1]["message"] == transport.ERR_TIMEOUT


async def test_cancelled_session_writes_nothing_more():
    writer = FakeWriter()
    session = make_session(writer)

    await session.start()
    session.cancel()
    await session.append("late")
    await session.finish()

    assert [frame["type"] for frame in writer.frames()] == ["start"]
    assert session.cancelled
