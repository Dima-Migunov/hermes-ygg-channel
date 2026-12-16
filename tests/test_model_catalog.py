"""Model catalog frames and gateway provider tests."""

from __future__ import annotations

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

import gateway_adapter
import transport
from fakes import FakeBaseAdapter, FakeManager, MessageEvent, SendResult
from helpers import (
    authenticate,
    free_port,
    open_client,
    public_key_hex,
    read_json,
    read_until_terminal,
    write_frame,
)


class ResponderBase(FakeBaseAdapter):
    async def handle_message(self, event):
        self.events.append(event)
        await self.send(event.source["chat_id"], "ok", metadata={"notify": True})


@pytest.fixture
def server(tmp_path):
    gateway_adapter.ChannelService.reset_for_tests()
    config = transport.ChannelConfig(
        state_dir=tmp_path, local_port=free_port(), turn_timeout=5.0
    )
    allowlist = transport.Allowlist(
        tmp_path / "allowlist.json", env_reader=lambda: ""
    )
    service = gateway_adapter.ChannelService(
        config=config,
        allowlist=allowlist,
        manager_factory=lambda cfg: FakeManager(),
    )
    adapter = gateway_adapter.build_adapter_class(
        service, ResponderBase, "ygg", SendResult, MessageEvent
    )(None)
    yield service, adapter, allowlist
    gateway_adapter.ChannelService.reset_for_tests()


def test_models_request_parses_the_session_id():
    assert (
        transport.parse_models_request(b'{"type":"models","session_id":"s1"}')
        == "s1"
    )
    assert transport.parse_models_request(b'{"type":"models"}') == "default"
    assert transport.parse_models_request(b'{"type":"prompt","text":"hi"}') is None
    for raw in [
        b'{"type":"models","session_id":"../x"}',
        b'{"type":"models","session_id":5}',
        b'{"type":"models",',
    ]:
        with pytest.raises(transport.PromptError):
            transport.parse_models_request(raw)


def test_catalog_is_bounded_and_drops_invalid_rows():
    catalog = {
        "providers": [
            {
                "slug": "openai",
                "name": "OpenAI",
                "models": ["gpt-5.1", "", "x" * 300],
                "total_models": 3,
                "is_current": True,
            },
            {"slug": "bad"},
        ],
        "current_model": "gpt-5.1",
        "current_provider": "openai",
    }
    frame = transport.clean_model_catalog(catalog)
    assert frame["type"] == "models"
    assert frame["providers"][0]["models"] == ["gpt-5.1"]
    assert frame["current_provider"] == "openai"
    assert transport.clean_model_catalog({"providers": "no"}) is None


def test_catalog_carries_mode_fields():
    catalog = {
        "providers": [
            {
                "slug": "openai",
                "name": "OpenAI",
                "models": ["gpt-5.1"],
                "total_models": 1,
                "is_current": True,
                "modes": {"gpt-5.1": ["instant", "thinking"]},
            }
        ],
        "current_model": "gpt-5.1",
        "current_provider": "openai",
        "current_mode": "thinking",
    }
    frame = transport.clean_model_catalog(catalog)
    assert frame["providers"][0]["modes"] == {"gpt-5.1": ["instant", "thinking"]}
    assert frame["current_mode"] == "thinking"


def test_catalog_omits_mode_fields_when_absent():
    frame = transport.clean_model_catalog(
        {
            "providers": [
                {
                    "slug": "openai",
                    "name": "OpenAI",
                    "models": ["m"],
                    "total_models": 1,
                    "is_current": True,
                }
            ],
            "current_mode": "",
        }
    )
    assert "modes" not in frame["providers"][0]
    assert "current_mode" not in frame

    frame = transport.clean_model_catalog(
        {"providers": [], "current_mode": 7}
    )
    assert "current_mode" not in frame


def test_catalog_bounds_mode_entries():
    catalog = {
        "providers": [
            {
                "slug": "openai",
                "name": "OpenAI",
                "models": ["gpt-5.1", "gpt-4"],
                "total_models": 2,
                "is_current": True,
                "modes": {
                    "gpt-5.1": ["ok", "", 3, "m" * (transport.MAX_MODEL_MODE_NAME + 1)]
                    + ["x"] * 12,
                    "gpt-4": "not-a-list",
                    "ghost": ["sneaky"],
                    7: ["int-key"],
                },
            }
        ],
        "current_mode": "m" * (transport.MAX_MODEL_MODE_NAME + 5),
    }
    frame = transport.clean_model_catalog(catalog)
    assert frame["providers"][0]["modes"] == {"gpt-5.1": ["ok"] + ["x"] * 7}
    assert len(frame["current_mode"]) == transport.MAX_MODEL_MODE_NAME


def test_catalog_frame_fits_the_ygg_line_cap():
    row = {
        "slug": "p",
        "name": "P",
        "models": ["m" * 256] * 500,
        "total_models": 500,
        "is_current": False,
    }
    frame = transport.clean_model_catalog(
        {"providers": [row] * 100, "current_model": "", "current_provider": ""}
    )
    assert frame is not None
    assert len(transport.encode_frame(frame)) <= transport.MAX_FRAME_BYTES
    assert len(frame["providers"]) >= 1


def test_gateway_provider_reads_model_accessors():
    class Adapter:
        def build_source(self, **kwargs):
            self.source = kwargs
            return kwargs

        def get_session_model_settings(self, source):
            return {"model": "gpt-5.1", "provider": "openai"}

        def list_session_model_picker_providers(self, source, **kwargs):
            return [
                {
                    "slug": "openai",
                    "name": "OpenAI",
                    "models": ["gpt-5.1", "gpt-5.1-mini"],
                    "total_models": 2,
                }
            ]

    provider = gateway_adapter.build_model_catalog_provider(Adapter())
    assert provider is not None
    catalog = asyncio_run(provider("ab" * 32, "s1"))
    assert catalog["current_model"] == "gpt-5.1"
    assert catalog["current_provider"] == "openai"
    assert catalog["providers"][0]["is_current"] is True


def asyncio_run(coroutine):
    import asyncio

    return asyncio.run(coroutine)


@pytest.mark.asyncio
async def test_models_frame_is_served_before_the_prompt(server):
    service, adapter, allowlist = server
    assert await adapter.connect() is True
    channel = service.server

    async def provider(client_key, session_id):
        assert session_id == "s1"
        return {
            "providers": [
                {
                    "slug": "openai",
                    "name": "OpenAI",
                    "models": ["gpt-5.1"],
                    "total_models": 1,
                    "is_current": True,
                }
            ],
            "current_model": "gpt-5.1",
            "current_provider": "openai",
        }

    channel.model_catalog_provider = provider
    client = Ed25519PrivateKey.generate()
    await allowlist.add(public_key_hex(client))
    reader, writer, nonce = await open_client(channel.port)
    try:
        reply = await authenticate(reader, writer, client, nonce)
        assert "models" in reply["features"]
        assert "model_modes" in reply["features"]
        await write_frame(writer, {"type": "models", "session_id": "s1"})
        catalog = await read_json(reader)
        assert catalog["type"] == "models"
        assert catalog["providers"][0]["slug"] == "openai"
        await write_frame(
            writer, {"type": "prompt", "session_id": "s1", "text": "hi"}
        )
        frames = await read_until_terminal(reader)
        assert [frame["type"] for frame in frames] == ["start", "delta", "done"]
    finally:
        writer.close()
        await writer.wait_closed()
        await adapter.disconnect()


async def test_failing_catalog_provider_ends_with_internal_error(tmp_path, client_key):
    async def provider(client_key, session_id):
        raise RuntimeError("catalog backend down")

    server = transport.ChannelServer(
        transport.ChannelConfig(
            state_dir=tmp_path, local_port=free_port(), turn_timeout=5.0
        ),
        transport.Allowlist(
            tmp_path / "allowlist.json",
            env_reader=lambda: public_key_hex(client_key),
        ),
    )
    server.model_catalog_provider = provider
    await server.start()
    try:
        reader, writer, nonce = await open_client(server.port)
        await authenticate(reader, writer, client_key, nonce)
        await write_frame(writer, {"type": "models", "session_id": "s1"})
        frames = await read_until_terminal(reader)
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()

    assert frames == [{"type": "error", "message": transport.ERR_INTERNAL}]
