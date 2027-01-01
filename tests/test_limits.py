"""Quota parsing, enforcement, and window tests."""

from __future__ import annotations

import asyncio

import pytest

import transport
from helpers import (
    free_port,
    hello_frame,
    open_client,
    public_key_hex,
    read_json,
    read_until_terminal,
    write_frame,
)

KEY_A = "a1" * 32
KEY_B = "b2" * 32

INT_VARIABLES = (
    "HERMES_YGG_PORT",
    "HERMES_YGG_LOCAL_PORT",
    "HERMES_YGG_MAX_CONNECTIONS",
    "HERMES_YGG_MAX_PROMPTS_PER_CLIENT",
    "HERMES_YGG_MAX_PROMPTS_PER_MINUTE",
    "HERMES_YGG_MAX_RESPONSE_BYTES",
)


def test_defaults_match_the_documented_values(clean_env):
    config = transport.load_config()

    assert config.public_port == 4242
    assert config.local_port == 0
    assert config.max_connections == 64
    assert config.max_prompts_per_client == 2
    assert config.max_prompts_per_minute == 30
    assert config.max_response_bytes == 4 * 1024 * 1024
    assert config.turn_timeout == 600.0


def test_env_overrides_are_applied():
    env = {
        "HERMES_YGG_PORT": "5000",
        "HERMES_YGG_LOCAL_PORT": "5001",
        "HERMES_YGG_MAX_CONNECTIONS": "7",
        "HERMES_YGG_MAX_PROMPTS_PER_CLIENT": "3",
        "HERMES_YGG_MAX_PROMPTS_PER_MINUTE": "11",
        "HERMES_YGG_MAX_RESPONSE_BYTES": "1024",
        "HERMES_YGG_TURN_TIMEOUT": "1.5",
        "HERMES_YGG_STATE_DIR": "/tmp/ygg-state",
    }

    config = transport.load_config(env)

    assert config.public_port == 5000
    assert config.local_port == 5001
    assert config.max_connections == 7
    assert config.max_prompts_per_client == 3
    assert config.max_prompts_per_minute == 11
    assert config.max_response_bytes == 1024
    assert config.turn_timeout == 1.5
    assert config.state_dir.parts[-1] == "ygg-state"


@pytest.mark.parametrize("name", INT_VARIABLES)
@pytest.mark.parametrize("value", ["0", "-1", "1.5", "lots"])
def test_invalid_integer_settings_fail_with_the_name(name, value):
    if name == "HERMES_YGG_LOCAL_PORT" and value == "0":
        assert transport.load_config({name: value}).local_port == 0
        return
    with pytest.raises(transport.ConfigError) as excinfo:
        transport.load_config({name: value})

    assert name in str(excinfo.value)
    assert value not in str(excinfo.value).split(name, 1)[1]


def test_ports_are_bounded():
    with pytest.raises(transport.ConfigError) as excinfo:
        transport.load_config({"HERMES_YGG_PORT": "70000"})
    assert "HERMES_YGG_PORT" in str(excinfo.value)


@pytest.mark.parametrize("value", ["nan", "inf", "-inf", "0", "-5", "86401", "abc"])
def test_turn_timeout_rejects_invalid_values(value):
    with pytest.raises(transport.ConfigError) as excinfo:
        transport.load_config({"HERMES_YGG_TURN_TIMEOUT": value})
    assert "HERMES_YGG_TURN_TIMEOUT" in str(excinfo.value)


@pytest.mark.parametrize(("value", "expected"), [("1", 1.0), ("600", 600.0), ("1.5", 1.5)])
def test_turn_timeout_accepts_finite_values(value, expected):
    assert transport.load_config({"HERMES_YGG_TURN_TIMEOUT": value}).turn_timeout == expected


@pytest.mark.parametrize(
    "value",
    ["a peer", "tls://host", "tls://host:notaport", "gopher://host:1", "://host:1"],
)
def test_invalid_peer_settings_fail(value):
    with pytest.raises(transport.ConfigError) as excinfo:
        transport.load_config({"HERMES_YGG_PEERS": value})
    assert "HERMES_YGG_PEERS" in str(excinfo.value)


def test_peer_list_accepts_commas_and_whitespace():
    config = transport.load_config(
        {"HERMES_YGG_PEERS": "tls://a.example:443, tcp://b.example:80\nquic://c.example:9"}
    )
    assert config.peers == (
        "tls://a.example:443",
        "tcp://b.example:80",
        "quic://c.example:9",
    )


class Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


def test_concurrent_prompt_limit():
    quotas = transport.Quotas(2, 30, clock=Clock())

    assert quotas.acquire(KEY_A) is None
    assert quotas.acquire(KEY_A) is None
    assert quotas.acquire(KEY_A) == transport.ERR_TOO_MANY_CONNECTIONS
    assert quotas.acquire(KEY_B) is None

    quotas.release(KEY_A)
    assert quotas.acquire(KEY_A) is None


def test_rate_limit_and_window_rollover():
    clock = Clock()
    quotas = transport.Quotas(10, 2, clock=clock)

    assert quotas.acquire(KEY_A) is None
    assert quotas.acquire(KEY_A) is None
    assert quotas.acquire(KEY_A) == transport.ERR_RATE_LIMITED

    clock.now += transport.PROMPT_RATE_WINDOW + 1
    assert quotas.acquire(KEY_A) is None


def test_rejected_hellos_consume_no_quota(tmp_path, client_key):
    async def handler(prompt, session, client_key):
        del prompt, client_key
        await session.finish()

    allowlist = transport.Allowlist(
        tmp_path / "allowlist.json", env_reader=lambda: ""
    )
    config = transport.ChannelConfig(
        state_dir=tmp_path,
        local_port=free_port(),
        max_prompts_per_minute=1,
        turn_timeout=5.0,
    )
    server = transport.ChannelServer(config, allowlist, handler)

    async def run():
        await server.start()
        try:
            for _ in range(3):
                reader, writer, nonce = await open_client(server.port)
                await write_frame(writer, hello_frame(client_key, nonce))
                reply = await read_json(reader)
                assert reply["type"] == "error"
                assert reply["message"] == transport.ERR_UNAUTHORIZED
                writer.close()
                await writer.wait_closed()

            await allowlist.add(public_key_hex(client_key))
            reader, writer, nonce = await open_client(server.port)
            await write_frame(writer, hello_frame(client_key, nonce))
            assert (await read_json(reader))["type"] == "hello"
            await write_frame(writer, {"type": "prompt", "text": "hi"})
            frames = await read_until_terminal(reader)
            writer.close()
            await writer.wait_closed()
            return frames
        finally:
            await server.stop()

    frames = asyncio.run(run())
    assert frames[-1]["type"] == "done"
