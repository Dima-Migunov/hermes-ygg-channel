"""Frame codec and size-cap tests."""

from __future__ import annotations

import asyncio
import json

import pytest

import transport
from helpers import hello_frame


def test_frames_are_compact_json_lines():
    encoded = transport.encode_frame({"type": "delta", "content": "héllo"})

    assert encoded.endswith(b"\n")
    assert b", " not in encoded
    assert b": " not in encoded
    assert json.loads(encoded.decode()) == {"type": "delta", "content": "héllo"}


def test_round_trip_helpers():
    assert transport.decode_frame(transport.encode_frame(transport.challenge_frame("ab" * 32))) == {
        "type": "challenge",
        "protocol": 1,
        "nonce": "ab" * 32,
    }
    assert transport.decode_frame(transport.encode_frame(transport.hello_frame())) == {
        "type": "hello",
        "protocol": 1,
        "features": [],
    }
    assert transport.decode_frame(transport.encode_frame(transport.start_frame("default"))) == {
        "type": "start",
        "session_id": "default",
    }
    assert transport.decode_frame(transport.encode_frame(transport.delta_frame("x"))) == {
        "type": "delta",
        "content": "x",
    }
    assert transport.decode_frame(transport.encode_frame(transport.done_frame())) == {
        "type": "done"
    }


async def test_oversized_line_raises_and_maps_to_the_exact_frame():
    reader = asyncio.StreamReader(limit=transport.MAX_FRAME_BYTES + 2)
    reader.feed_data(b"x" * (transport.MAX_FRAME_BYTES + 2) + b"\n")
    reader.feed_eof()

    with pytest.raises(transport.FrameTooLarge):
        await transport.read_frame(reader)
    assert transport.encode_frame(transport.error_frame(transport.ERR_PROMPT_TOO_LARGE)) == (
        b'{"type":"error","message":"prompt_too_large"}\n'
    )


async def test_frame_at_the_limit_is_accepted():
    payload = b"y" * transport.MAX_FRAME_BYTES
    reader = asyncio.StreamReader(limit=transport.MAX_FRAME_BYTES + 2)
    reader.feed_data(payload + b"\n")
    reader.feed_eof()

    assert await transport.read_frame(reader) == payload


def test_unknown_fields_are_ignored():
    prompt = transport.parse_prompt(
        transport.encode_frame(
            {"type": "prompt", "text": "hi", "future_field": {"x": 1}}
        )
    )
    assert prompt.text == "hi"

    frame = transport.decode_frame(b'{"type":"done","future":true}')
    assert frame["future"] is True


@pytest.mark.parametrize("raw", [b"", b"not json", b"[]", b'"text"'])
def test_malformed_lines_are_invalid_prompts(raw):
    with pytest.raises(transport.PromptError) as excinfo:
        transport.decode_frame(raw)
    assert excinfo.value.args[0] == transport.ERR_INVALID_PROMPT


def test_client_hello_fixture_parses(client_key):
    frame = hello_frame(client_key, "ab" * 32)
    assert transport.decode_frame(transport.encode_frame(frame))["type"] == "hello"
