"""Gateway tool-call capture and tool/metadata emission tests."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

import gateway_adapter
import transport
from fakes import FakeBaseAdapter, FakeManager
from helpers import FakeWriter


def service(tmp_path) -> gateway_adapter.ChannelService:
    gateway_adapter.ChannelService.reset_for_tests()
    config = transport.ChannelConfig(state_dir=tmp_path)
    return gateway_adapter.ChannelService(
        config=config,
        allowlist=transport.Allowlist(tmp_path / "a.json", env_reader=lambda: ""),
        manager_factory=lambda cfg: FakeManager(),
    )


def session(writer, *features) -> transport.StreamSession:
    return transport.StreamSession(
        writer,
        client_key="ab" * 32,
        session_id="s1",
        chat_id="chat",
        negotiated_features=frozenset(features),
    )


class AgentAdapter(FakeBaseAdapter):
    """Adapter whose live agent exposes the Hermes session id."""

    class Runner:
        def _session_key_for_source(self, source):
            return "key"

        def _resident_agent_for(self, key):
            return SimpleNamespace(session_id="agent-1")

    gateway_runner = Runner()

    def get_session_model_settings(self, source):
        return {"model": "gpt-5.1", "provider": "openai"}


def test_tool_call_capture_is_bounded_and_deduplicated(tmp_path):
    svc = service(tmp_path)
    svc.remember_tool_call("agent-1", "call-1", "web_search", '{"query":"q"}')
    svc.remember_tool_call("agent-1", "call-1", "web_search", '{"query":"q"}')
    pending = svc.pending_tool_calls("agent-1")
    assert len(pending) == 1
    assert pending[0]["name"] == "web_search"
    assert pending[0]["arguments"] == {"query": "q"}

    svc.remember_tool_call("agent-1", "call-2", "", {})
    svc.remember_tool_call("agent-1", "call-3", "read_file", "not json")
    assert len(svc.pending_tool_calls("agent-1")) == 1


def test_progress_line_is_matched_to_its_recorded_call(tmp_path):
    svc = service(tmp_path)
    svc.remember_tool_call(
        "agent-1", "call-1", "web_search", {"query": "Hermes Agent release"}
    )
    writer = FakeWriter()
    stream = session(writer, "generative-ui")
    frames = gateway_adapter.collect_tool_frames(
        svc, AgentAdapter(), stream, "Searching: Hermes Agent release\n"
    )
    assert frames == [
        {
            "id": "call-1",
            "name": "web_search",
            "arguments": {"query": "Hermes Agent release"},
            "truncated": False,
        }
    ]


def test_unmatched_or_secret_arguments_are_not_emitted(tmp_path):
    svc = service(tmp_path)
    svc.remember_tool_call(
        "agent-1", "call-1", "web_search", {"query": "different text entirely"}
    )
    writer = FakeWriter()
    stream = session(writer, "generative-ui")
    assert gateway_adapter.collect_tool_frames(
        svc, AgentAdapter(), stream, "no matching line\n"
    ) == []


async def test_deliver_message_emits_tool_before_delta_and_done_metadata(tmp_path):
    svc = service(tmp_path)

    adapter = AgentAdapter()
    writer = FakeWriter()
    stream = session(writer, "generative-ui")
    await stream.start()
    svc.remember_tool_call(
        "agent-1", "call-1", "web_search", {"query": "Hermes Agent release"}
    )
    svc.router.reset(stream.chat_id)
    await gateway_adapter.deliver_message(
        svc, adapter, stream,
        "Searching: Hermes Agent release\nFound it.",
        finalize=True,
    )
    kinds = [frame["type"] for frame in writer.frames()]
    assert kinds == ["start", "tool", "delta", "done"]
    done = writer.frames()[-1]
    assert done["metadata"]["schema"] == 1
    assert done["metadata"]["model"] == "gpt-5.1"
    assert done["metadata"]["provider"] == "openai"
    assert done["metadata"]["latency_ms"] >= 0


async def test_tool_frames_require_negotiation(tmp_path):
    svc = service(tmp_path)
    writer = FakeWriter()
    stream = session(writer)
    await stream.start()
    svc.remember_tool_call(
        "agent-1", "call-1", "web_search", {"query": "Hermes Agent release"}
    )
    svc.router.reset(stream.chat_id)
    await gateway_adapter.deliver_message(
        svc, None, stream, "Searching: Hermes Agent release", finalize=True
    )
    assert [frame["type"] for frame in writer.frames()] == [
        "start",
        "delta",
        "done",
    ]
