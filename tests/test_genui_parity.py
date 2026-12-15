"""Golden generative-UI frame sequence shared with hermes-iroh-channel."""

from __future__ import annotations

import json
from pathlib import Path

import transport
from helpers import FakeWriter

GOLDEN_FIXTURE = Path(__file__).parent / "fixtures" / "genui_turn.jsonl"


def _encode(obj) -> bytes:
    return json.dumps(obj).encode("utf-8") + b"\n"


async def test_canonical_genui_turn_matches_golden_fixture():
    writer = FakeWriter()
    session = transport.StreamSession(
        writer,
        client_key="ab" * 32,
        session_id="canonical",
        chat_id="canonical",
        negotiated_features=frozenset({"generative-ui", "ui-control"}),
    )
    await session.start()
    assert await session.emit_tool(
        "call-present",
        "present",
        {"components": [{"_type": "Text", "value": "Hello"}]},
        mode="present",
    ) is True
    await session.append("Here is your UI.")
    assert await session.emit_tool(
        "call-prompt",
        "prompt_user",
        {
            "question": "Continue?",
            "components": [{"_type": "Text", "value": "Continue?"}],
        },
        mode="prompt_user",
        request_id="req-prompt",
    ) is True
    assert await session.emit_tool_wait(
        "req-prompt", "call-prompt", "prompt_user"
    ) is True
    answer = transport.parse_ui_response(
        _encode(
            {
                "type": "ui_response",
                "request_id": "req-prompt",
                "tool_call_id": "call-prompt",
                "response_type": "answer",
                "payload": {"value": "yes"},
            }
        )
    )
    assert answer is not None
    assert await session.emit_tool_result(
        "req-prompt", "call-prompt", "prompt_user"
    ) is True
    assert await session.emit_tool(
        "call-render",
        "render_spec",
        {"spec": {"root": "Card"}},
        mode="render_spec",
        request_id="req-render",
    ) is True
    assert await session.emit_tool_wait(
        "req-render", "call-render", "render_spec"
    ) is True
    validation = transport.parse_ui_response(
        _encode(
            {
                "type": "ui_response",
                "request_id": "req-render",
                "tool_call_id": "call-render",
                "response_type": "spec_validation",
                "payload": {"ok": True},
            }
        )
    )
    assert validation is not None
    assert await session.emit_tool_result(
        "req-render", "call-render", "render_spec"
    ) is True
    await session.finish(
        {
            "schema": 1,
            "generated_at": "2026-12-13T00:00:00.000Z",
            "latency_ms": 5,
        }
    )

    expected = [
        json.loads(line)
        for line in GOLDEN_FIXTURE.read_text(encoding="utf-8").splitlines()
        if line
    ]
    assert writer.frames() == expected
