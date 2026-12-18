"""Frame codec and size-cap tests."""

from __future__ import annotations

import asyncio
import base64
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


def _preview_b64(size_bytes: int = 64) -> str:
    return base64.b64encode(b"\xff\xd8\xff" + b"x" * (size_bytes - 3)).decode("ascii")


def _file_offer(**overrides) -> dict:
    frame = {
        "type": "file_ref",
        "id": "file-1",
        "name": "photo.png",
        "mime": "image/png",
        "size": 11,
        "sha256": "a" * 64,
    }
    frame.update(overrides)
    return frame


def test_file_ref_preview_validation_and_bounds():
    preview = _preview_b64(128)
    frame = _file_offer(preview=preview)
    assert transport.validate_file_ref(frame) is True
    assert transport.file_ref_frame(
        "file-1", "photo.png", "image/png", 11, "a" * 64, preview
    ) == frame
    assert transport.file_ref_frame(
        "file-1", "photo.png", "image/png", 11, "a" * 64
    ) == _file_offer()

    max_preview = base64.b64encode(
        b"\xff\xd8\xff" + b"x" * (24576 - 3)
    ).decode("ascii")
    assert len(max_preview) == transport.FILE_REF_PREVIEW_MAX_CHARS
    max_frame = _file_offer(preview=max_preview)
    assert transport.validate_file_ref(max_frame) is True
    assert len(transport.encode_frame(max_frame)) <= transport.MAX_FILE_REF_BYTES
    assert transport.file_ref_frame(
        "file-1", "photo.png", "image/png", 11, "a" * 64, max_preview
    ) == max_frame

    bad_previews = [
        "",
        None,
        5,
        "not base64!",
        " " + _preview_b64(32),
        _preview_b64(32) + "\n",
        _preview_b64(32)[:-1],
        base64.b64encode(b"x" * 24577).decode("ascii"),
    ]
    for bad in bad_previews:
        assert transport.validate_file_ref(_file_offer(preview=bad)) is False, bad
        if bad is not None:
            assert transport.file_ref_frame(
                "file-1", "photo.png", "image/png", 11, "a" * 64, bad
            ) is None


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
