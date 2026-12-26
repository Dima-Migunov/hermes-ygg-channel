"""Feature negotiation between the channel and its clients."""

from __future__ import annotations

import pytest

import transport
from helpers import (
    authenticate,
    echo_handler,
    free_port,
    hello_frame,
    open_client,
    public_key_hex,
    read_json,
    read_until_terminal,
    write_frame,
)

FULL = {
    "models",
    "model_modes",
    "commands",
    "attachments",
    "generative-ui",
    "ui-control",
    "session-delete",
    "file-transfer",
    "managed-files",
}


def config(tmp_path, **overrides) -> transport.ChannelConfig:
    values = {"state_dir": tmp_path, "local_port": free_port(), "turn_timeout": 5.0}
    values.update(overrides)
    return transport.ChannelConfig(**values)


def allowlist(tmp_path, *keys: str) -> transport.Allowlist:
    return transport.Allowlist(
        tmp_path / "allowlist.json", env_reader=lambda: " ".join(keys)
    )


def test_client_features_are_bounded_and_unknown_ignored(client_key):
    raw = transport.encode_frame(
        {
            **hello_frame(client_key, "ab" * 32),
            "features": ["attachments", "future-feature", 3, "", "ui-control"],
        }
    )
    assert transport.parse_client_features(raw) == (
        "attachments",
        "ui-control",
    )


def test_missing_or_malformed_features_mean_none(client_key):
    raw = transport.encode_frame(hello_frame(client_key, "ab" * 32))
    assert transport.parse_client_features(raw) == ()
    assert transport.parse_client_features(b"not json") == ()
    assert (
        transport.parse_client_features(
            transport.encode_frame(
                {**hello_frame(client_key, "ab" * 32), "features": "attachments"}
            )
        )
        == ()
    )


async def test_capable_server_advertises_every_supported_feature(tmp_path, client_key):
    async def catalog():
        return []

    async def delete(key, session_id):
        return True

    server = transport.ChannelServer(config(tmp_path), allowlist(tmp_path, public_key_hex(client_key)))
    server.command_catalog_provider = catalog
    server.session_delete_handler = delete

    async def provider(key, session_id):
        return None

    server.model_catalog_provider = provider
    server.managed_files_handler = object()
    await server.start()
    try:
        reader, writer, nonce = await open_client(server.port)
        reply = await authenticate(
            reader, writer, client_key, nonce
        )
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()

    assert set(reply["features"]) == FULL


async def test_featureless_old_client_keeps_the_base_exchange(tmp_path, client_key):
    server = transport.ChannelServer(
        config(tmp_path),
        allowlist(tmp_path, public_key_hex(client_key)),
        echo_handler,
    )
    server.session_delete_handler = lambda key, session_id: None
    await server.start()
    try:
        reader, writer, nonce = await open_client(server.port)
        reply = await authenticate(reader, writer, client_key, nonce)
        assert reply["features"]
        await write_frame(writer, {"type": "prompt", "text": "hello"})
        frames = await read_until_terminal(reader)
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()

    assert [frame["type"] for frame in frames] == ["start", "delta", "done"]


async def test_negotiated_features_are_the_intersection(tmp_path, client_key):
    seen: list[frozenset[str]] = []

    async def handler(prompt, session, key):
        seen.append(session.negotiated_features)
        await session.finish()

    server = transport.ChannelServer(
        config(tmp_path),
        allowlist(tmp_path, public_key_hex(client_key)),
        handler,
    )
    server.session_delete_handler = lambda key, session_id: None
    await server.start()
    try:
        reader, writer = await asyncio_open(server.port)
        challenge = await read_json(reader)
        await write_frame(
            writer,
            {
                **hello_frame(client_key, challenge["nonce"]),
                "features": ["attachments", "not-a-feature"],
            },
        )
        await read_json(reader)
        await write_frame(writer, {"type": "prompt", "text": "hello"})
        await read_until_terminal(reader)
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()

    assert seen == [frozenset({"attachments"})]


async def test_unknown_feature_alone_negotiates_nothing(tmp_path, client_key):
    seen: list[frozenset[str]] = []

    async def handler(prompt, session, key):
        seen.append(session.negotiated_features)
        await session.finish()

    server = transport.ChannelServer(
        config(tmp_path),
        allowlist(tmp_path, public_key_hex(client_key)),
        handler,
    )
    await server.start()
    try:
        reader, writer = await asyncio_open(server.port)
        challenge = await read_json(reader)
        await write_frame(
            writer,
            {
                **hello_frame(client_key, challenge["nonce"]),
                "features": ["from-the-future"],
            },
        )
        await read_json(reader)
        await write_frame(writer, {"type": "prompt", "text": "hi"})
        await read_until_terminal(reader)
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()

    assert seen == [frozenset()]


async def test_hello_lists_every_feature_while_file_serving_is_available(
    tmp_path, client_key
):
    async def catalog(client_key, session_id):
        return []

    async def provider(client_key, session_id):
        return None

    async def delete(key, session_id):
        return True

    server = transport.ChannelServer(
        config(tmp_path), allowlist(tmp_path, public_key_hex(client_key))
    )
    server.command_catalog_provider = catalog
    server.model_catalog_provider = provider
    server.session_delete_handler = delete
    server.file_offer_provider = lambda key, file_id: None
    server.managed_files_handler = object()
    await server.start()
    try:
        reader, writer, nonce = await open_client(server.port)
        reply = await authenticate(reader, writer, client_key, nonce)
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()

    assert set(reply["features"]) == FULL | {"file-transfer-binary"}


async def test_recognized_feature_missing_from_the_server_stays_inactive(
    tmp_path, client_key
):
    seen: list[frozenset[str]] = []

    async def handler(prompt, session, key):
        seen.append(session.negotiated_features)
        await session.finish()

    server = transport.ChannelServer(
        config(tmp_path),
        allowlist(tmp_path, public_key_hex(client_key)),
        handler,
    )
    await server.start()
    try:
        reader, writer = await asyncio_open(server.port)
        challenge = await read_json(reader)
        await write_frame(
            writer,
            {
                **hello_frame(client_key, challenge["nonce"]),
                "features": ["models", "commands", "session-delete", "attachments", "managed-files"],
            },
        )
        reply = await read_json(reader)
        await write_frame(writer, {"type": "prompt", "text": "hello"})
        await read_until_terminal(reader)
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()

    assert "session-delete" not in reply["features"]
    assert "managed-files" not in reply["features"]
    assert seen == [frozenset({"attachments"})]


async def asyncio_open(port: int):
    import asyncio

    return await asyncio.open_connection("127.0.0.1", port)
