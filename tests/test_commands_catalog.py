"""Command catalog request, bounds, and gateway builder tests."""

from __future__ import annotations

import pytest

import gateway_adapter
import transport
from fakes import FakeBaseAdapter, FakeManager
from helpers import (
    authenticate,
    free_port,
    hello_frame,
    open_client,
    public_key_hex,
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


def test_commands_request_parses_the_session_id():
    assert (
        transport.parse_commands_request(
            b'{"type":"commands","session_id":"s1"}'
        )
        == "s1"
    )
    assert transport.parse_commands_request(b'{"type":"commands"}') == "default"
    assert transport.parse_commands_request(b'{"type":"prompt","text":"hi"}') is None
    for raw in [
        b'{"type":"commands","session_id":"../x"}',
        b'{"type":"commands","session_id":5}',
        b'{"type":"commands",',
    ]:
        with pytest.raises(transport.PromptError):
            transport.parse_commands_request(raw)


def test_catalog_bounds_and_invalid_entries():
    entries = [
        {
            "name": "model",
            "description": "Switch model",
            "category": "Core",
            "args_hint": "<model>",
            "argument_mode": "text",
            "aliases": ["models"],
            "subcommands": [],
        },
        {"name": ""},
        {"name": "x" * 65},
        {"name": "bad", "description": "d" * 301},
        {"name": "bad2", "argument_mode": "future"},
        "not-an-entry",
    ]
    catalog = transport.clean_command_catalog(entries)
    assert [entry["name"] for entry in catalog] == ["model"]
    assert catalog[0]["aliases"] == ["models"]
    assert transport.clean_command_catalog("no") == []


def test_catalog_frame_fits_the_line_cap_and_keeps_the_head():
    entries = [
        {
            "name": f"cmd-{index}",
            "description": "d" * 300,
            "args_hint": "a" * 512,
            "category": "c" * 64,
            "aliases": [f"alias-{index}"],
        }
        for index in range(500)
    ]
    frame = transport.commands_frame(entries)
    assert frame is not None
    assert frame["type"] == "commands"
    assert 0 < len(frame["commands"]) <= transport.MAX_COMMANDS
    assert len(transport.encode_frame(frame)) <= transport.MAX_FRAME_BYTES
    assert frame["commands"][0]["name"] == "cmd-0"


async def test_catalog_is_served_on_a_dedicated_connection(tmp_path, client_key):
    async def provider(client_key, session_id):
        assert session_id == "s1"
        return [
            {"name": "model", "description": "Switch model", "args_hint": "<model>"}
        ]

    server = transport.ChannelServer(
        config(tmp_path), allowlist(tmp_path, public_key_hex(client_key))
    )
    server.command_catalog_provider = provider
    await server.start()
    try:
        reader, writer, nonce = await open_client(server.port)
        reply = await authenticate(reader, writer, client_key, nonce)
        assert "commands" in reply["features"]
        await write_frame(writer, {"type": "commands", "session_id": "s1"})
        catalog = await read_json(reader)
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()

    assert catalog["type"] == "commands"
    assert catalog["commands"][0]["name"] == "model"


async def test_unavailable_source_is_a_documented_error(tmp_path, client_key):
    async def provider(client_key, session_id):
        return None

    server = transport.ChannelServer(
        config(tmp_path), allowlist(tmp_path, public_key_hex(client_key))
    )
    server.command_catalog_provider = provider
    await server.start()
    try:
        reader, writer, nonce = await open_client(server.port)
        await authenticate(reader, writer, client_key, nonce)
        await write_frame(writer, {"type": "commands", "session_id": "s1"})
        reply = await read_json(reader)
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()

    assert reply == {
        "type": "error",
        "message": transport.ERR_COMMAND_CATALOG_UNAVAILABLE,
    }


async def test_oversized_catalog_is_trimmed_not_sent(tmp_path, client_key):
    async def provider(client_key, session_id):
        return [
            {
                "name": f"cmd-{index}",
                "description": "d" * 300,
                "args_hint": "a" * 512,
                "category": "c" * 64,
            }
            for index in range(500)
        ]

    server = transport.ChannelServer(
        config(tmp_path), allowlist(tmp_path, public_key_hex(client_key))
    )
    server.command_catalog_provider = provider
    await server.start()
    try:
        reader, writer, nonce = await open_client(server.port)
        await authenticate(reader, writer, client_key, nonce)
        await write_frame(writer, {"type": "commands", "session_id": "s1"})
        catalog = await read_json(reader)
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()

    assert catalog["type"] == "commands"
    assert len(catalog["commands"]) <= transport.MAX_COMMANDS
    assert len(transport.encode_frame(catalog)) <= transport.MAX_FRAME_BYTES


def test_gateway_builder_uses_the_registry(monkeypatch):
    class Command:
        name = "model"
        aliases = ("models",)
        description = "Switch model"
        category = "Core"
        args_hint = "<model>"
        argument_mode = "text"
        cli_only = False
        subcommands = ()

        def describe(self):
            return self.description

    fake = type(
        "FakeCommands",
        (),
        {"COMMAND_REGISTRY": (Command(),), "normalize_command_name": staticmethod(lambda n: n)},
    )
    monkeypatch.setitem(__import__("sys").modules, "hermes_cli", type("H", (), {"commands": fake}))
    catalog = gateway_adapter.build_command_catalog()
    assert catalog[0]["name"] == "model"
    assert catalog[0]["aliases"] == ["models"]
    assert catalog[0]["description"] == "Switch model"
