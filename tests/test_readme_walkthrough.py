"""Runs the README signing example against the real loopback listener."""

from __future__ import annotations

from pathlib import Path

import transport
from helpers import (
    echo_handler,
    free_port,
    open_client,
    public_key_hex,
    read_json,
    read_until_terminal,
    write_frame,
)

ROOT = Path(__file__).resolve().parent.parent
START = "# ygg-client-example\n"
END = "# ygg-client-example-end"


def readme_signer():
    text = (ROOT / "README.md").read_text(encoding="utf-8")
    start = text.index(START) + len(START)
    end = text.index(END)
    namespace: dict = {}
    exec(compile(text[start:end], "README.md#signing-example", "exec"), namespace)
    return namespace["sign_hello"]


async def test_readme_signing_example_completes_a_turn(tmp_path, client_key):
    sign_hello = readme_signer()
    config = transport.ChannelConfig(
        state_dir=tmp_path, local_port=free_port(), turn_timeout=5.0
    )
    allowlist = transport.Allowlist(
        tmp_path / "allowlist.json",
        env_reader=lambda: public_key_hex(client_key),
    )
    server = transport.ChannelServer(config, allowlist, echo_handler)
    await server.start()
    try:
        reader, writer, nonce = await open_client(server.port)
        await write_frame(writer, sign_hello(client_key, nonce))
        assert (await read_json(reader))["type"] == "hello"
        await write_frame(writer, {"type": "prompt", "text": "hello"})
        frames = await read_until_terminal(reader)
    finally:
        writer.close()
        await writer.wait_closed()
        await server.stop()

    assert [frame["type"] for frame in frames] == ["start", "delta", "done"]
    assert frames[-1]["type"] == "done"
