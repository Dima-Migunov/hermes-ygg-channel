"""Managed-files protocol, streaming, and gateway wiring tests."""

from __future__ import annotations

import asyncio
import json
import logging
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

import gateway_adapter
import transport
from fakes import FakeManager, FakeServer
from helpers import (
    authenticate,
    echo_handler,
    free_port,
    hello_frame,
    open_client,
    public_key_hex,
    read_json,
    read_until_terminal,
    wait_until,
    write_frame,
)
from hermes_channel_common.managed_files import ManagedFiles, ManagedFilesError

FEATURE = transport.MANAGED_FILES_FEATURE


def make_service(tmp_path: Path, *, served: Path | None = None):
    home = tmp_path / "home"
    home.mkdir(exist_ok=True)
    env = {"HOME": str(home)}
    return ManagedFiles.from_environment(served_root=served, env=env), home


def make_server(
    tmp_path: Path,
    client_key,
    handler=None,
    *,
    prompt_handler=None,
    **overrides,
) -> transport.ChannelServer:
    values = {
        "state_dir": tmp_path,
        "local_port": free_port(),
        "turn_timeout": 5.0,
    }
    values.update(overrides)
    config = transport.ChannelConfig(**values)
    allowlist = transport.Allowlist(
        tmp_path / "allowlist.json",
        env_reader=lambda: public_key_hex(client_key),
    )
    return transport.ChannelServer(
        config,
        allowlist,
        prompt_handler,
        managed_files_handler=handler,
    )


async def open_files_client(
    server: transport.ChannelServer,
    client_key,
    features=(FEATURE,),
):
    reader, writer = await asyncio.open_connection(
        "127.0.0.1",
        server.port,
        limit=transport.MAX_FILES_FRAME_BYTES + 64,
    )
    challenge = await read_json(reader)
    assert challenge is not None and challenge["type"] == "challenge"
    await write_frame(
        writer,
        {
            **hello_frame(client_key, challenge["nonce"]),
            "features": list(features),
        },
    )
    reply = await read_json(reader)
    return reader, writer, reply


async def read_line_json(reader) -> dict:
    raw = await asyncio.wait_for(reader.readuntil(b"\n"), timeout=2.0)
    return json.loads(raw[:-1])


async def send_files_request(server, client_key, frame, *, features=(FEATURE,)):
    reader, writer, reply = await open_files_client(
        server, client_key, features=features
    )
    await write_frame(writer, frame)
    return reader, writer, reply


async def read_error_and_eof(reader, writer) -> dict:
    frame = await read_json(reader)
    assert frame is not None and frame["type"] == "error"
    assert await asyncio.wait_for(reader.read(1), timeout=2.0) == b""
    writer.close()
    await writer.wait_closed()
    return frame


def entry_payload(
    name: str = "a.txt",
    path: str = "/home/u/a.txt",
    *,
    is_directory: bool = False,
    **overrides,
) -> dict:
    entry = {
        "name": name,
        "path": path,
        "is_directory": is_directory,
        "size": None if is_directory else 3,
        "mtime": 1765000000.0,
        "mime_type": None if is_directory else "text/plain",
    }
    entry.update(overrides)
    return entry


def listing_payload(**overrides) -> dict:
    frame = {
        "path": "/home/u",
        "parent": None,
        "can_change_path": True,
        "roots": [
            {"label": "Home", "path": "/home/u"},
            {"label": "Served files", "path": "/srv/ygg-files"},
        ],
        "entries": [
            entry_payload("docs", "/home/u/docs", is_directory=True),
            entry_payload("a.txt", "/home/u/a.txt"),
        ],
    }
    frame.update(overrides)
    return frame


# --------------------------------------------------------------------------- #
# Protocol constants and frame contract
# --------------------------------------------------------------------------- #


def test_managed_files_constants_and_error_values():
    assert transport.MANAGED_FILES_FEATURE == "managed-files"
    assert transport.MANAGED_FILES_FEATURE in transport.SERVER_FEATURES
    codes = {
        "managed_files_unavailable",
        "invalid_path",
        "path_forbidden",
        "not_found",
        "not_a_file",
        "not_a_directory",
        "conflict",
        "directory_not_empty",
        "file_too_large",
        "io_error",
    }
    assert codes <= transport.ERROR_VALUES
    for code in codes:
        assert transport.error_frame(code) == {"type": "error", "message": code}
    assert transport.error_frame("not-a-code") == {
        "type": "error",
        "message": "internal_error",
    }
    assert transport.MAX_MANAGED_FILE_BYTES == 100 * 1024 * 1024
    assert transport.MAX_FILES_FRAME_BYTES == 256 * 1024
    assert transport.MAX_FILES_LISTING_ENTRIES == 1000
    assert transport.FILES_STREAM_CHUNK_BYTES == 256 * 1024
    assert transport.FILES_TRANSFER_IDLE_TIMEOUT == 30.0


def parse_request(frame: dict) -> dict | None:
    return transport.parse_files_request(transport.encode_frame(frame))


def test_managed_files_requests_parse():
    assert parse_request({"type": "files_list"}) == {
        "type": "files_list",
        "path": None,
    }
    assert parse_request(
        {"type": "files_list", "path": "/home/u"}
    ) == {"type": "files_list", "path": "/home/u"}
    assert parse_request(
        {"type": "files_read", "path": "/home/u/a.txt"}
    ) == {"type": "files_read", "path": "/home/u/a.txt"}
    assert parse_request(
        {"type": "files_mkdir", "path": "/home/u/new"}
    ) == {"type": "files_mkdir", "path": "/home/u/new"}
    assert parse_request(
        {"type": "files_delete", "path": "/home/u/old", "recursive": True}
    ) == {
        "type": "files_delete",
        "path": "/home/u/old",
        "recursive": True,
    }
    assert parse_request(
        {"type": "files_upload", "path": "/home/u/a.txt", "size": 11}
    ) == {"type": "files_upload", "path": "/home/u/a.txt", "size": 11}
    assert parse_request({"type": "prompt", "text": "hi"}) is None


@pytest.mark.parametrize(
    "frame",
    [
        {"type": []},
        {"type": {}},
        {"type": ["files_list"]},
        {"type": {"a": 1}},
        {"type": True},
        {"type": None},
        {},
        {"type": "files_list", "path": 1},
        {"type": "files_list", "path": None},
        {"type": "files_read"},
        {"type": "files_read", "path": 1},
        {"type": "files_read", "path": None},
        {"type": "files_mkdir"},
        {"type": "files_mkdir", "path": []},
        {"type": "files_delete", "path": "/home/u/x"},
        {"type": "files_delete", "path": "/home/u/x", "recursive": "true"},
        {"type": "files_delete", "path": "/home/u/x", "recursive": 1},
        {"type": "files_delete", "recursive": False},
        {"type": "files_upload", "path": "/home/u/a.txt"},
        {"type": "files_upload", "size": 11},
        {"type": "files_upload", "path": "/home/u/a.txt", "size": 0},
        {"type": "files_upload", "path": "/home/u/a.txt", "size": -1},
        {"type": "files_upload", "path": "/home/u/a.txt", "size": True},
        {"type": "files_upload", "path": "/home/u/a.txt", "size": 1.0},
        {"type": "files_upload", "path": "/home/u/a.txt", "size": "1"},
        {"type": "files_unknown", "path": "/home/u/a.txt"},
    ],
)
def test_managed_files_requests_reject_malformed(frame):
    with pytest.raises(transport.PromptError) as excinfo:
        parse_request(frame)
    assert excinfo.value.args[0] == transport.ERR_INVALID_PROMPT


def test_managed_files_requests_bound_paths_sizes_and_frame():
    for frame in (
        {"type": "files_read", "path": "x" * 4097},
        {"type": "files_list", "path": "x" * 4097},
        {"type": "files_read", "path": "/home/u/\x00x"},
    ):
        with pytest.raises(transport.PromptError) as excinfo:
            parse_request(frame)
        assert excinfo.value.args[0] == transport.ERR_INVALID_PATH
    with pytest.raises(transport.PromptError) as excinfo:
        parse_request(
            {
                "type": "files_upload",
                "path": "/home/u/a.txt",
                "size": transport.MAX_MANAGED_FILE_BYTES + 1,
            }
        )
    assert excinfo.value.args[0] == transport.ERR_FILE_TOO_LARGE
    assert parse_request(
        {
            "type": "files_upload",
            "path": "/home/u/a.txt",
            "size": transport.MAX_MANAGED_FILE_BYTES,
        }
    )["size"] == transport.MAX_MANAGED_FILE_BYTES
    with pytest.raises(transport.PromptError) as excinfo:
        transport.parse_files_request(b"x" * (transport.MAX_FRAME_BYTES + 1))
    assert excinfo.value.args[0] == transport.ERR_PROMPT_TOO_LARGE
    for raw in (b"not json", b"[]", b'"text"'):
        with pytest.raises(transport.PromptError) as excinfo:
            transport.parse_files_request(raw)
        assert excinfo.value.args[0] == transport.ERR_INVALID_PROMPT


def test_files_list_builder_validator_and_bounds():
    frame = transport.files_list_frame(listing_payload())
    assert frame is not None
    assert transport.validate_files_list(frame) is True
    assert frame["roots"] == [
        {"label": "Home", "path": "/home/u"},
        {"label": "Served files", "path": "/srv/ygg-files"},
    ]
    assert [entry["name"] for entry in frame["entries"]] == ["docs", "a.txt"]
    assert len(transport.encode_frame(frame)) <= transport.MAX_FILES_FRAME_BYTES

    truncated_input = transport.files_list_frame(
        listing_payload(truncated=True)
    )
    assert truncated_input["truncated"] is True

    many = transport.files_list_frame(
        listing_payload(
            entries=[entry_payload(f"f{i}", f"/home/u/f{i}") for i in range(1100)]
        )
    )
    assert many is not None
    assert len(many["entries"]) == transport.MAX_FILES_LISTING_ENTRIES
    assert many["truncated"] is True
    assert transport.validate_files_list(many) is True
    assert len(transport.encode_frame(many)) <= transport.MAX_FILES_FRAME_BYTES

    large = transport.files_list_frame(
        listing_payload(
            entries=[
                entry_payload("n" * 600, "/home/u/" + "p" * 600)
                for _ in range(500)
            ]
        )
    )
    assert large is not None
    assert large["truncated"] is True
    assert len(large["entries"]) < 500
    assert len(transport.encode_frame(large)) <= transport.MAX_FILES_FRAME_BYTES
    assert transport.validate_files_list(large) is True

    assert (
        transport.files_list_frame(
            listing_payload(entries=[{"name": "bad"}, entry_payload()])
        )
        is None
    )
    assert transport.files_list_frame(listing_payload(truncated="yes")) is None
    assert transport.files_list_frame(listing_payload(roots=[])) is None
    assert (
        transport.files_list_frame(
            listing_payload(
                roots=[{"label": "x" * (transport.MAX_FILES_FRAME_BYTES + 1), "path": "/home/u"}]
            )
        )
        is None
    )


def test_files_list_frame_builds_with_constant_encoder_calls(monkeypatch):
    import transport_core.frames as frames_module

    calls = []
    original = frames_module.encode_frame

    def counting_encode(frame):
        calls.append(1)
        return original(frame)

    monkeypatch.setattr(frames_module, "encode_frame", counting_encode)

    entries = [
        entry_payload(f"f{i}", f"/home/u/f{i}") for i in range(1000)
    ]
    frame = transport.files_list_frame(listing_payload(entries=entries))
    assert frame is not None
    assert "truncated" not in frame
    assert len(frame["entries"]) == 1000
    assert len(calls) <= 2
    assert len(original(frame)) <= transport.MAX_FILES_FRAME_BYTES

    calls.clear()
    large_entries = [
        entry_payload("n" * 600, "/home/u/" + "p" * 600)
        for _ in range(500)
    ]
    large = transport.files_list_frame(
        listing_payload(entries=large_entries)
    )
    assert large is not None
    assert large["truncated"] is True
    assert len(large["entries"]) < 500
    assert len(calls) <= 2
    assert len(original(large)) <= transport.MAX_FILES_FRAME_BYTES


def test_files_list_validator_rejects_malformed_frames():
    good = transport.files_list_frame(listing_payload())
    assert transport.validate_files_list(good) is True
    entries = good["entries"]
    bad_frames = [
        {**good, "type": "files_read"},
        {key: value for key, value in good.items() if key != "parent"},
        {**good, "parent": 3},
        {**good, "can_change_path": "yes"},
        {**good, "roots": [{"label": "", "path": "/home/u"}]},
        {**good, "roots": [{"label": "Home"}]},
        {**good, "roots": "Home"},
        {**good, "roots": []},
        {**good, "truncated": "yes"},
        {**good, "entries": [{"name": "only"}]},
        {**good, "entries": [{**entries[0], "is_directory": 1}]},
        {**good, "entries": [{**entries[0], "size": -1}]},
        {**good, "entries": [{**entries[0], "size": True}]},
        {**good, "entries": [{**entries[0], "mtime": float("nan")}]},
        {**good, "entries": [{**entries[0], "mime_type": ""}]},
        {**good, "entries": [{**entries[0], "broken_link": "yes"}]},
        {**good, "entries": [entry_payload()] * 1001},
        {**good, "extra": "x" * transport.MAX_FILES_FRAME_BYTES},
    ]
    for frame in bad_frames:
        assert transport.validate_files_list(frame) is False
    assert transport.files_list_frame({"path": "/x"}) is None


def test_files_read_start_builder_and_validator():
    frame = transport.files_read_start_frame(
        "/home/u/a.txt", "a.txt", 11, "text/plain"
    )
    assert frame == {
        "type": "files_read_start",
        "path": "/home/u/a.txt",
        "name": "a.txt",
        "size": 11,
        "mime_type": "text/plain",
    }
    assert transport.validate_files_read_start(frame) is True
    empty = transport.files_read_start_frame(
        "/home/u/empty", "empty", 0, "application/octet-stream"
    )
    assert empty is not None and empty["size"] == 0
    for bad in [
        transport.files_read_start_frame("", "a.txt", 11, "text/plain"),
        transport.files_read_start_frame("/home/u/a.txt", "", 11, "text/plain"),
        transport.files_read_start_frame("/home/u/a.txt", "a.txt", -1, "text/plain"),
        transport.files_read_start_frame(
            "/home/u/a.txt", "a.txt", True, "text/plain"
        ),
        transport.files_read_start_frame(
            "/home/u/a.txt",
            "a.txt",
            transport.MAX_MANAGED_FILE_BYTES + 1,
            "text/plain",
        ),
        transport.files_read_start_frame("/home/u/a.txt", "a.txt", 11, ""),
        transport.files_read_start_frame(
            "/home/u/a.txt", "a.txt", 11, "text/\x00plain"
        ),
        transport.files_read_start_frame(
            "/home/u/a.txt", "a.txt", 11, "text/plain\n"
        ),
    ]:
        assert bad is None
    max_frame = transport.files_read_start_frame(
        "/home/u/a.txt",
        "a.txt",
        transport.MAX_MANAGED_FILE_BYTES,
        "application/octet-stream",
    )
    assert max_frame is not None
    assert transport.validate_files_read_start(max_frame) is True
    for bad in [
        {**frame, "type": "files_read"},
        {**frame, "size": -1},
        {**frame, "mime_type": 1},
        {key: value for key, value in frame.items() if key != "name"},
    ]:
        assert transport.validate_files_read_start(bad) is False


def test_entry_and_delete_frame_builders_and_validators():
    ready = transport.files_upload_ready_frame("/home/u/a.txt")
    assert ready == {"type": "files_upload_ready", "path": "/home/u/a.txt"}
    assert transport.validate_files_upload_ready(ready) is True
    assert transport.files_upload_ready_frame("") is None
    assert transport.validate_files_upload_ready(
        {"type": "files_upload_ready"}
    ) is False

    entry = entry_payload()
    for frame_type, builder, validator in (
        ("files_upload", transport.files_upload_frame, transport.validate_files_upload),
        ("files_mkdir", transport.files_mkdir_frame, transport.validate_files_mkdir),
    ):
        frame = builder("/home/u/a.txt", entry)
        assert frame == {
            "type": frame_type,
            "path": "/home/u/a.txt",
            "entry": entry,
        }
        assert validator(frame) is True
        assert builder("/home/u/a.txt", {"name": "bad"}) is None
        assert builder("", entry) is None
        assert validator({**frame, "entry": {"name": "bad"}}) is False
        assert validator({**frame, "type": "files_upload"}) is (
            frame_type == "files_upload"
        )
        assert validator({key: value for key, value in frame.items() if key != "entry"}) is False

    deleted = transport.files_delete_frame("/home/u/a.txt")
    assert deleted == {
        "type": "files_delete",
        "path": "/home/u/a.txt",
        "deleted": True,
    }
    assert transport.validate_files_delete(deleted) is True
    assert transport.files_delete_frame("/home/u/a.txt", False) is None
    assert transport.validate_files_delete(
        {"type": "files_delete", "path": "/home/u/a.txt", "deleted": False}
    ) is False
    assert transport.validate_files_delete(
        {"type": "files_delete", "path": "/home/u/a.txt"}
    ) is False


# --------------------------------------------------------------------------- #
# Feature negotiation and dispatch gating
# --------------------------------------------------------------------------- #


async def test_managed_files_feature_requires_a_handler(tmp_path, client_key):
    server = make_server(tmp_path, client_key, handler=None)
    assert FEATURE not in server.advertised_features()
    server.managed_files_handler = object()
    assert FEATURE in server.advertised_features()
    server.managed_files_handler = None
    assert FEATURE not in server.advertised_features()


async def test_hello_advertises_managed_files_only_with_handler(
    tmp_path, client_key
):
    server = make_server(tmp_path, client_key, handler=None)
    await server.start()
    try:
        reader, writer, reply = await open_files_client(server, client_key)
        assert FEATURE not in reply["features"]
        await write_frame(writer, {"type": "files_list"})
        error = await read_error_and_eof(reader, writer)
        assert error == {
            "type": "error",
            "message": transport.ERR_MANAGED_FILES_UNAVAILABLE,
        }
    finally:
        await server.stop()

    service, _home = make_service(tmp_path)
    server = make_server(tmp_path, client_key, handler=service)
    await server.start()
    try:
        reader, writer, reply = await open_files_client(server, client_key)
        assert FEATURE in reply["features"]
        await write_frame(writer, {"type": "files_list"})
        frame = await read_line_json(reader)
        assert frame["type"] == "files_list"
        writer.close()
        await writer.wait_closed()
    finally:
        await server.stop()


async def test_client_must_opt_in_to_managed_files(tmp_path, client_key):
    service, _home = make_service(tmp_path)
    server = make_server(tmp_path, client_key, handler=service)
    await server.start()
    try:
        reader, writer, reply = await open_files_client(
            server, client_key, features=()
        )
        assert FEATURE in reply["features"]
        await write_frame(writer, {"type": "files_list"})
        error = await read_error_and_eof(reader, writer)
        assert error == {
            "type": "error",
            "message": transport.ERR_MANAGED_FILES_UNAVAILABLE,
        }

        reader, writer, nonce = await open_client(server.port)
        reply = await authenticate(reader, writer, client_key, nonce)
        assert FEATURE in reply["features"]
        await write_frame(writer, {"type": "prompt", "text": "hello"})
        frames = await read_until_terminal(reader)
        # No prompt handler is configured, but the exchange still reaches start.
        assert frames[0]["type"] == "start"
        writer.close()
        await writer.wait_closed()
    finally:
        await server.stop()


async def test_managed_files_requests_consume_no_prompt_or_session_state(
    tmp_path, client_key
):
    service, home = make_service(tmp_path)
    server = make_server(
        tmp_path,
        client_key,
        handler=service,
        prompt_handler=echo_handler,
        max_prompts_per_client=1,
        max_prompts_per_minute=1,
    )
    await server.start()
    try:
        for _ in range(3):
            reader, writer, _reply = await open_files_client(server, client_key)
            await write_frame(writer, {"type": "files_list", "path": str(home)})
            frame = await read_line_json(reader)
            assert frame["type"] == "files_list"
            writer.close()
            await writer.wait_closed()
        assert server.quotas._in_flight == {}
        assert server.quotas._recent == {}
        assert server._sessions == {}

        reader, writer, nonce = await open_client(server.port)
        reply = await authenticate(reader, writer, client_key, nonce)
        assert FEATURE in reply["features"]
        await write_frame(writer, {"type": "prompt", "text": "hello"})
        frames = await read_until_terminal(reader)
        writer.close()
        await writer.wait_closed()
        await wait_until(lambda: not server._sessions)
    finally:
        await server.stop()

    assert [frame["type"] for frame in frames] == ["start", "delta", "done"]


# --------------------------------------------------------------------------- #
# Listing, mkdir, delete, and error mapping
# --------------------------------------------------------------------------- #


async def test_files_list_returns_canonical_listing_and_roots(
    tmp_path, client_key
):
    served = tmp_path / "served"
    served.mkdir()
    service, home = make_service(tmp_path, served=served)
    (home / "docs").mkdir()
    (home / "notes.txt").write_text("hello")
    (home / ".env").write_text("SECRET")
    (served / "shared.txt").write_text("shared")
    server = make_server(tmp_path, client_key, handler=service)
    await server.start()
    try:
        reader, writer, _reply = await open_files_client(server, client_key)
        await write_frame(writer, {"type": "files_list"})
        frame = await read_line_json(reader)
        assert await asyncio.wait_for(reader.read(1), timeout=2.0) == b""
        writer.close()
        await writer.wait_closed()

        assert frame["type"] == "files_list"
        assert frame["path"] == str(home.resolve())
        assert frame["parent"] is None
        assert frame["can_change_path"] is True
        assert frame["roots"] == [
            {"label": "Home", "path": str(home.resolve())},
            {"label": "Served files", "path": str(served.resolve())},
        ]
        names = [entry["name"] for entry in frame["entries"]]
        assert names == ["docs", "notes.txt"]
        assert ".env" not in names
        notes = frame["entries"][1]
        assert notes["path"] == str(home.resolve() / "notes.txt")
        assert notes["size"] == 5
        assert notes["is_directory"] is False
        assert notes["mime_type"] == "text/plain"
        assert "truncated" not in frame

        reader, writer, _reply = await open_files_client(server, client_key)
        await write_frame(
            writer, {"type": "files_list", "path": str(served.resolve())}
        )
        shared = await read_line_json(reader)
        writer.close()
        await writer.wait_closed()
        assert [entry["name"] for entry in shared["entries"]] == ["shared.txt"]

        reader, writer, _reply = await open_files_client(server, client_key)
        await write_frame(
            writer, {"type": "files_list", "path": str((home / "docs").resolve())}
        )
        nested = await read_line_json(reader)
        writer.close()
        await writer.wait_closed()
        assert nested["parent"] == str(home.resolve())

        for blank in ("", "   "):
            reader, writer, _reply = await open_files_client(server, client_key)
            await write_frame(writer, {"type": "files_list", "path": blank})
            default = await read_line_json(reader)
            writer.close()
            await writer.wait_closed()
            assert default["path"] == str(home.resolve())
    finally:
        await server.stop()


async def test_files_list_refusals_and_truncated_response(tmp_path, client_key):
    service, home = make_service(tmp_path)
    (home / "file.txt").write_text("x")
    (home / ".env").write_text("SECRET")
    server = make_server(tmp_path, client_key, handler=service)
    await server.start()
    try:
        for path, code in (
            (str(home / "missing"), "not_found"),
            (str(home / "file.txt"), "not_a_directory"),
            (str(tmp_path), "path_forbidden"),
            (str(home / ".env"), "path_forbidden"),
        ):
            reader, writer, _reply = await open_files_client(server, client_key)
            await write_frame(writer, {"type": "files_list", "path": path})
            error = await read_error_and_eof(reader, writer)
            assert error == {"type": "error", "message": code}

        class BigListing:
            def list_directory(self, path=None):
                del path
                return listing_payload(
                    entries=[
                        entry_payload(f"f{i}", f"/home/u/f{i}", size=1)
                        for i in range(1200)
                    ]
                )

        server.managed_files_handler = BigListing()
        reader, writer, _reply = await open_files_client(server, client_key)
        await write_frame(writer, {"type": "files_list"})
        frame = await read_line_json(reader)
        writer.close()
        await writer.wait_closed()
        assert frame["truncated"] is True
        assert len(frame["entries"]) == transport.MAX_FILES_LISTING_ENTRIES
        assert transport.validate_files_list(frame) is True
    finally:
        await server.stop()


async def test_files_mkdir_and_delete_semantics(tmp_path, client_key):
    service, home = make_service(tmp_path)
    (home / ".env").write_text("SECRET")
    server = make_server(tmp_path, client_key, handler=service)
    await server.start()
    try:
        nested = str(home.resolve() / "a" / "b" / "c")
        reader, writer, _reply = await open_files_client(server, client_key)
        await write_frame(writer, {"type": "files_mkdir", "path": nested})
        created = await read_line_json(reader)
        writer.close()
        await writer.wait_closed()
        assert created["type"] == "files_mkdir"
        assert created["path"] == nested
        assert created["entry"]["name"] == "c"
        assert created["entry"]["is_directory"] is True
        assert created["entry"]["path"] == nested
        assert Path(nested).is_dir()

        target = home / "a" / "b" / "c" / "item.txt"
        target.write_text("hi")
        reader, writer, _reply = await open_files_client(server, client_key)
        await write_frame(
            writer, {"type": "files_delete", "path": str(target), "recursive": False}
        )
        deleted = await read_line_json(reader)
        writer.close()
        await writer.wait_closed()
        assert deleted == {
            "type": "files_delete",
            "path": str(target.resolve()),
            "deleted": True,
        }
        assert not target.exists()

        tree = home / "tree"
        tree.mkdir()
        (tree / "child.txt").write_text("child")
        reader, writer, _reply = await open_files_client(server, client_key)
        await write_frame(
            writer,
            {"type": "files_delete", "path": str(tree), "recursive": False},
        )
        error = await read_error_and_eof(reader, writer)
        assert error == {
            "type": "error",
            "message": transport.ERR_DIRECTORY_NOT_EMPTY,
        }
        assert (tree / "child.txt").exists()

        reader, writer, _reply = await open_files_client(server, client_key)
        await write_frame(
            writer,
            {"type": "files_delete", "path": str(tree), "recursive": True},
        )
        deleted = await read_line_json(reader)
        writer.close()
        await writer.wait_closed()
        assert deleted == {
            "type": "files_delete",
            "path": str(tree.resolve()),
            "deleted": True,
        }
        assert not tree.exists()

        for protected in (str(home.resolve()), str(home.resolve() / ".env"), "/"):
            reader, writer, _reply = await open_files_client(server, client_key)
            await write_frame(
                writer,
                {
                    "type": "files_delete",
                    "path": protected,
                    "recursive": True,
                },
            )
            error = await read_error_and_eof(reader, writer)
            assert error == {
                "type": "error",
                "message": transport.ERR_PATH_FORBIDDEN,
            }
        assert home.exists() and (home / ".env").exists()
    finally:
        await server.stop()


async def test_malformed_and_oversized_requests_end_the_exchange(
    tmp_path, client_key, caplog
):
    calls = []

    class Recorder:
        def list_directory(self, path=None):
            calls.append(path)
            return listing_payload()

    server = make_server(tmp_path, client_key, handler=Recorder())
    await server.start()
    caplog.set_level(logging.DEBUG, logger="transport")
    try:
        cases = [
            ({"type": "files_delete", "path": "/home/u/x"}, transport.ERR_INVALID_PROMPT),
            ({"type": "files_mkdir", "path": 1}, transport.ERR_INVALID_PROMPT),
            ({"type": "files_upload", "path": "/home/u/x", "size": 0}, transport.ERR_INVALID_PROMPT),
            ({"type": "files_unknown"}, transport.ERR_INVALID_PROMPT),
        ]
        for frame, code in cases:
            reader, writer, _reply = await open_files_client(server, client_key)
            await write_frame(writer, frame)
            error = await read_error_and_eof(reader, writer)
            assert error == {"type": "error", "message": code}

        reader, writer, _reply = await open_files_client(server, client_key)
        payload = (
            b'{"type":"files_list","path":"'
            + b"x" * (transport.MAX_FRAME_BYTES + 100)
            + b'"}'
        )
        writer.write(payload + b"\n")
        await writer.drain()
        error = await read_error_and_eof(reader, writer)
        assert error == {
            "type": "error",
            "message": transport.ERR_PROMPT_TOO_LARGE,
        }
        assert calls == []

        reader, writer, _reply = await open_files_client(server, client_key)
        writer.write(b"not json\n")
        await writer.drain()
        error = await read_error_and_eof(reader, writer)
        assert error == {
            "type": "error",
            "message": transport.ERR_INVALID_PROMPT,
        }
        assert calls == []
    finally:
        await server.stop()
    assert "not json" not in caplog.text


async def test_non_string_or_missing_type_returns_invalid_prompt_on_exchange(
    tmp_path, client_key
):
    calls = []

    class Recorder:
        def list_directory(self, path=None):
            calls.append(path)
            return listing_payload()

    server = make_server(tmp_path, client_key, handler=Recorder())
    await server.start()
    try:
        for frame in (
            {"type": []},
            {"type": {}},
            {"type": ["files_list"]},
            {"type": {"a": 1}},
            {"type": True},
            {"type": None},
            {},
        ):
            reader, writer, _reply = await open_files_client(server, client_key)
            await write_frame(writer, frame)
            error = await read_error_and_eof(reader, writer)
            assert error == {
                "type": "error",
                "message": transport.ERR_INVALID_PROMPT,
            }
    finally:
        await server.stop()
    assert calls == []


async def test_malformed_handler_listing_maps_to_internal_error(
    tmp_path, client_key
):
    class MalformedListing:
        def list_directory(self, path=None):
            del path
            return listing_payload(entries=[{"name": "bad"}, entry_payload()])

    class OversizedBaseListing:
        def list_directory(self, path=None):
            del path
            return listing_payload(
                roots=[
                    {
                        "label": "x" * (transport.MAX_FILES_FRAME_BYTES + 1),
                        "path": "/home/u",
                    }
                ]
            )

    for handler in (MalformedListing(), OversizedBaseListing()):
        server = make_server(tmp_path, client_key, handler=handler)
        await server.start()
        try:
            reader, writer, _reply = await open_files_client(server, client_key)
            await write_frame(writer, {"type": "files_list"})
            error = await read_error_and_eof(reader, writer)
            assert error == {
                "type": "error",
                "message": transport.ERR_INTERNAL,
            }
        finally:
            await server.stop()


async def test_managed_files_error_mapping_without_leaking_paths(
    tmp_path, client_key, caplog
):
    secret = "secret-host-path-123"

    class FailingHandler:
        def __init__(self):
            self.list_calls = 0

        def list_directory(self, path=None):
            del path
            self.list_calls += 1
            if self.list_calls == 1:
                raise OSError(f"boom {secret}")
            if self.list_calls == 2:
                raise RuntimeError(f"boom {secret}")
            return listing_payload()

        def create_directory(self, path):
            del path
            raise ManagedFilesError("conflict", f"conflict {secret}")

        def delete_path(self, path, recursive=False):
            del path, recursive
            raise ManagedFilesError("directory_not_empty", f"busy {secret}")

        def open_read(self, path):
            del path
            raise ManagedFilesError("not_a_file", f"nope {secret}")

        def begin_upload(self, path, size):
            del path, size
            raise ManagedFilesError("path_forbidden", f"denied {secret}")

    server = make_server(tmp_path, client_key, handler=FailingHandler())
    await server.start()
    caplog.set_level(logging.DEBUG, logger="transport")
    try:
        for frame, code in (
            ({"type": "files_list"}, "io_error"),
            ({"type": "files_list"}, "internal_error"),
            ({"type": "files_mkdir", "path": f"/{secret}"}, "conflict"),
            ({"type": "files_delete", "path": f"/{secret}", "recursive": True}, "directory_not_empty"),
            ({"type": "files_read", "path": f"/{secret}"}, "not_a_file"),
            ({"type": "files_upload", "path": f"/{secret}", "size": 1}, "path_forbidden"),
        ):
            reader, writer, _reply = await open_files_client(server, client_key)
            await write_frame(writer, frame)
            error = await read_error_and_eof(reader, writer)
            assert error == {"type": "error", "message": code}
            assert secret not in json.dumps(error)

        reader, writer, _reply = await open_files_client(server, client_key)
        await write_frame(writer, {"type": "files_list"})
        assert (await read_line_json(reader))["type"] == "files_list"
        writer.close()
        await writer.wait_closed()
    finally:
        await server.stop()
    assert secret not in caplog.text


# --------------------------------------------------------------------------- #
# Read and upload streaming
# --------------------------------------------------------------------------- #


async def test_files_read_streams_exact_bytes(tmp_path, client_key):
    service, home = make_service(tmp_path)
    content = bytes(range(256)) * 2400
    path = home / "blob.bin"
    path.write_bytes(content)
    (home / "empty").write_bytes(b"")
    server = make_server(tmp_path, client_key, handler=service)
    await server.start()
    try:
        reader, writer, _reply = await open_files_client(server, client_key)
        await write_frame(writer, {"type": "files_read", "path": str(path)})
        header = await read_line_json(reader)
        assert header == {
            "type": "files_read_start",
            "path": str(path.resolve()),
            "name": "blob.bin",
            "size": len(content),
            "mime_type": "application/octet-stream",
        }
        data = await asyncio.wait_for(reader.readexactly(len(content)), timeout=5.0)
        assert data == content
        assert await asyncio.wait_for(reader.read(1), timeout=2.0) == b""
        writer.close()
        await writer.wait_closed()

        reader, writer, _reply = await open_files_client(server, client_key)
        await write_frame(writer, {"type": "files_read", "path": str(home / "empty")})
        empty_header = await read_line_json(reader)
        assert empty_header["size"] == 0
        assert await asyncio.wait_for(reader.read(1), timeout=2.0) == b""
        writer.close()
        await writer.wait_closed()
    finally:
        await server.stop()


async def test_files_read_refusals_precede_payload(tmp_path, client_key):
    service, home = make_service(tmp_path)
    (home / "dir").mkdir()
    (home / ".env").write_text("SECRET")
    big = home / "big.bin"
    with big.open("wb") as handle:
        handle.truncate(transport.MAX_MANAGED_FILE_BYTES + 1)
    (home / "ok.txt").write_text("ok")
    server = make_server(tmp_path, client_key, handler=service)
    await server.start()
    try:
        for path, code in (
            (str(home / "missing"), "not_found"),
            (str(home / "dir"), "not_a_file"),
            (str(home / ".env"), "path_forbidden"),
            (str(big), "file_too_large"),
            (str(tmp_path), "path_forbidden"),
        ):
            reader, writer, _reply = await open_files_client(server, client_key)
            await write_frame(writer, {"type": "files_read", "path": path})
            error = await read_error_and_eof(reader, writer)
            assert error == {"type": "error", "message": code}
    finally:
        await server.stop()


async def test_files_read_short_body_and_mid_stream_error_close(
    tmp_path, client_key
):
    class ShortHandle:
        def __init__(self):
            self.calls = 0
            self.closed = False

        def read(self, count):
            del count
            self.calls += 1
            return b"abc" if self.calls == 1 else b""

        def close(self):
            self.closed = True

    class ErrorHandle:
        def __init__(self):
            self.closed = False

        def read(self, count):
            del count
            raise OSError("read failed secret-read-path")

        def close(self):
            self.closed = True

    handles = []

    class ShortHandler:
        def __init__(self, handle):
            self.handle = handle
            handles.append(handle)

        def open_read(self, path):
            del path
            return {
                "path": "/home/u/short.bin",
                "name": "short.bin",
                "size": 10,
                "mime_type": "application/octet-stream",
                "handle": self.handle,
            }

    for handle, expected_prefix in (
        (ShortHandle(), b"abc"),
        (ErrorHandle(), b""),
    ):
        server = make_server(
            tmp_path, client_key, handler=ShortHandler(handle)
        )
        await server.start()
        try:
            reader, writer, _reply = await open_files_client(server, client_key)
            await write_frame(
                writer, {"type": "files_read", "path": "/home/u/short.bin"}
            )
            header = await read_line_json(reader)
            assert header["size"] == 10
            rest = await asyncio.wait_for(reader.read(), timeout=2.0)
            writer.close()
            await writer.wait_closed()
            assert rest == expected_prefix
        finally:
            await server.stop()
        assert handle.closed is True


async def test_files_read_stalled_reader_is_bounded(
    tmp_path, client_key, monkeypatch
):
    size = 16 * 1024 * 1024
    closed = []

    class EndlessHandle:
        def read(self, count):
            assert 0 < count <= transport.FILES_STREAM_CHUNK_BYTES
            return b"x" * count

        def close(self):
            closed.append(True)

    class StreamHandler:
        def open_read(self, path):
            del path
            return {
                "path": "/home/u/big.bin",
                "name": "big.bin",
                "size": size,
                "mime_type": "application/octet-stream",
                "handle": EndlessHandle(),
            }

    server = make_server(tmp_path, client_key, handler=StreamHandler())
    monkeypatch.setattr(transport, "FILES_TRANSFER_IDLE_TIMEOUT", 0.2)
    await server.start()
    try:
        reader, writer, _reply = await open_files_client(server, client_key)
        await write_frame(writer, {"type": "files_read", "path": "/home/u/big.bin"})
        header = await read_line_json(reader)
        assert header["size"] == size
        await asyncio.sleep(1.0)
        received = bytearray()
        while True:
            chunk = await asyncio.wait_for(reader.read(256 * 1024), timeout=5.0)
            if not chunk:
                break
            received.extend(chunk)
        writer.close()
        await writer.wait_closed()
    finally:
        await server.stop()
    assert 0 < len(received) < size
    assert not bytes(received).startswith(b'{"type":"error"')
    assert closed == [True]


async def test_files_upload_commits_atomically(tmp_path, client_key):
    service, home = make_service(tmp_path)
    target = home / "nested" / "report.txt"
    server = make_server(tmp_path, client_key, handler=service)
    await server.start()
    try:
        reader, writer, _reply = await open_files_client(server, client_key)
        await write_frame(
            writer,
            {
                "type": "files_upload",
                "path": str(target),
                "size": 11,
            },
        )
        ready = await read_line_json(reader)
        assert ready == {
            "type": "files_upload_ready",
            "path": str(target.resolve()),
        }
        await asyncio.sleep(0)
        # The client may send the declared bytes after seeing ready.
        writer.write(b"hello world")
        await writer.drain()
        result = await read_line_json(reader)
        assert await asyncio.wait_for(reader.read(1), timeout=2.0) == b""
        writer.close()
        await writer.wait_closed()

        assert result["type"] == "files_upload"
        assert result["path"] == str(target.resolve())
        assert result["entry"]["name"] == "report.txt"
        assert result["entry"]["path"] == str(target.resolve())
        assert result["entry"]["is_directory"] is False
        assert result["entry"]["size"] == 11
        assert result["entry"]["mime_type"] == "text/plain"
        assert target.read_bytes() == b"hello world"
        assert list(target.parent.glob(".hermes-upload-*")) == []

        old = home / "replace.txt"
        old.write_bytes(b"old content")
        reader, writer, _reply = await open_files_client(server, client_key)
        await write_frame(
            writer,
            {
                "type": "files_upload",
                "path": str(old),
                "size": 4,
            },
        )
        ready = await read_line_json(reader)
        assert ready["path"] == str(old.resolve())
        writer.write(b"new!")
        await writer.drain()
        replaced = await read_line_json(reader)
        writer.close()
        await writer.wait_closed()
        assert replaced["entry"]["size"] == 4
        assert old.read_bytes() == b"new!"
    finally:
        await server.stop()


async def test_files_upload_ignores_extra_bytes_after_declared_size(
    tmp_path, client_key
):
    service, home = make_service(tmp_path)
    target = home / "exact.bin"
    server = make_server(tmp_path, client_key, handler=service)
    await server.start()
    try:
        reader, writer, _reply = await open_files_client(server, client_key)
        await write_frame(
            writer,
            {
                "type": "files_upload",
                "path": str(target),
                "size": 4,
            },
        )
        ready = await read_line_json(reader)
        assert ready["type"] == "files_upload_ready"
        writer.write(b"dataEXTRA-BYTES")
        await writer.drain()
        result = await read_line_json(reader)
        assert await asyncio.wait_for(reader.read(1), timeout=2.0) == b""
        writer.close()
        await writer.wait_closed()
        assert result["type"] == "files_upload"
        assert result["entry"]["size"] == 4
        assert target.read_bytes() == b"data"
    finally:
        await server.stop()


async def test_files_upload_coalesced_header_and_body(tmp_path, client_key):
    service, home = make_service(tmp_path)
    target = home / "coalesced.bin"
    content = bytes(range(256)) * 40  # 10 KiB, spans LineReader's 4 KiB read
    server = make_server(tmp_path, client_key, handler=service)
    await server.start()
    try:
        reader, writer, _reply = await open_files_client(server, client_key)
        request = transport.encode_frame(
            {"type": "files_upload", "path": str(target), "size": len(content)}
        )
        writer.write(request + content)
        await writer.drain()
        ready = await read_line_json(reader)
        assert ready == {
            "type": "files_upload_ready",
            "path": str(target.resolve()),
        }
        result = await read_line_json(reader)
        writer.close()
        await writer.wait_closed()
        assert result["type"] == "files_upload"
        assert result["entry"]["size"] == len(content)
        assert target.read_bytes() == content
        assert list(home.glob(".hermes-upload-*")) == []
    finally:
        await server.stop()


async def test_files_upload_refusals_happen_before_ready(tmp_path, client_key):
    service, home = make_service(tmp_path)
    (home / "dir").mkdir()
    (home / "keep.txt").write_bytes(b"keep")
    server = make_server(tmp_path, client_key, handler=service)
    await server.start()
    try:
        cases = [
            (
                {"type": "files_upload", "path": str(home / "zero.txt"), "size": 0},
                {"type": "error", "message": "invalid_prompt"},
            ),
            (
                {
                    "type": "files_upload",
                    "path": str(home / "huge.txt"),
                    "size": transport.MAX_MANAGED_FILE_BYTES + 1,
                },
                {"type": "error", "message": "file_too_large"},
            ),
            (
                {"type": "files_upload", "path": str(home / ".env"), "size": 1},
                {"type": "error", "message": "path_forbidden"},
            ),
            (
                {"type": "files_upload", "path": str(tmp_path / "out.txt"), "size": 1},
                {"type": "error", "message": "path_forbidden"},
            ),
            (
                {"type": "files_upload", "path": str(home / "dir"), "size": 1},
                {"type": "error", "message": "conflict"},
            ),
        ]
        for frame, expected in cases:
            reader, writer, _reply = await open_files_client(server, client_key)
            await write_frame(writer, frame)
            error = await read_json(reader)
            assert error == expected
            assert error.get("type") != "files_upload_ready"
            assert await asyncio.wait_for(reader.read(1), timeout=2.0) == b""
            writer.close()
            await writer.wait_closed()
        assert (home / "keep.txt").read_bytes() == b"keep"
        assert not (home / "zero.txt").exists()
        assert not (home / "huge.txt").exists()
        assert list(home.glob(".hermes-upload-*")) == []
    finally:
        await server.stop()


async def test_files_upload_short_and_aborted_cleanup(tmp_path, client_key):
    service, home = make_service(tmp_path)
    existing = home / "keep.txt"
    existing.write_bytes(b"original")
    server = make_server(tmp_path, client_key, handler=service)
    await server.start()
    try:
        reader, writer, _reply = await open_files_client(server, client_key)
        await write_frame(
            writer,
            {
                "type": "files_upload",
                "path": str(existing),
                "size": 10,
            },
        )
        ready = await read_line_json(reader)
        assert ready["type"] == "files_upload_ready"
        writer.write(b"half")
        await writer.drain()
        writer.write_eof()
        error = await read_json(reader)
        assert error == {"type": "error", "message": "invalid_prompt"}
        assert await asyncio.wait_for(reader.read(1), timeout=2.0) == b""
        writer.close()
        await writer.wait_closed()
        assert existing.read_bytes() == b"original"
        assert list(home.glob(".hermes-upload-*")) == []

        author_reader, author_writer, _reply = await open_files_client(
            server, client_key
        )
        await write_frame(
            author_writer,
            {
                "type": "files_upload",
                "path": str(home / "gone.bin"),
                "size": 100,
            },
        )
        ready = await read_line_json(author_reader)
        assert ready["type"] == "files_upload_ready"
        author_writer.write(b"x" * 10)
        await author_writer.drain()
        author_writer.close()
        await author_writer.wait_closed()
        await wait_until(lambda: list(home.glob(".hermes-upload-*")) == [])
        assert not (home / "gone.bin").exists()
    finally:
        await server.stop()


async def test_files_upload_stalled_client_times_out_and_cleans_up(
    tmp_path, client_key, monkeypatch
):
    service, home = make_service(tmp_path)
    existing = home / "stall.txt"
    existing.write_bytes(b"old")
    server = make_server(tmp_path, client_key, handler=service)
    monkeypatch.setattr(transport, "FILES_TRANSFER_IDLE_TIMEOUT", 0.1)
    await server.start()
    try:
        reader, writer, _reply = await open_files_client(server, client_key)
        await write_frame(
            writer,
            {
                "type": "files_upload",
                "path": str(existing),
                "size": 10,
            },
        )
        ready = await read_line_json(reader)
        assert ready["type"] == "files_upload_ready"
        writer.write(b"abc")
        await writer.drain()
        error = await read_json(reader)
        assert error == {"type": "error", "message": "timeout"}
        assert await asyncio.wait_for(reader.read(1), timeout=2.0) == b""
        writer.close()
        await writer.wait_closed()
        assert existing.read_bytes() == b"old"
        assert list(home.glob(".hermes-upload-*")) == []
    finally:
        await server.stop()


async def test_files_upload_commit_failure_aborts_and_maps_error(
    tmp_path, client_key
):
    aborted = []

    class FailingCommitUpload:
        path = "/home/u/commit.bin"

        def write(self, chunk):
            return len(chunk)

        def commit(self):
            raise OSError("commit failed secret-commit-path")

        def abort(self):
            aborted.append(True)

    class FailingCommitHandler:
        def begin_upload(self, path, size):
            del path, size
            return FailingCommitUpload()

    server = make_server(
        tmp_path, client_key, handler=FailingCommitHandler()
    )
    await server.start()
    try:
        reader, writer, _reply = await open_files_client(server, client_key)
        await write_frame(
            writer,
            {
                "type": "files_upload",
                "path": "/home/u/commit.bin",
                "size": 4,
            },
        )
        ready = await read_line_json(reader)
        assert ready["type"] == "files_upload_ready"
        writer.write(b"data")
        await writer.drain()
        error = await read_json(reader)
        assert error == {"type": "error", "message": "io_error"}
        assert "secret-commit-path" not in json.dumps(error)
        assert await asyncio.wait_for(reader.read(1), timeout=2.0) == b""
        writer.close()
        await writer.wait_closed()
    finally:
        await server.stop()
    assert aborted == [True]


async def test_files_upload_begin_oserror_maps_to_io_error(
    tmp_path, client_key
):
    class FailingBeginHandler:
        def begin_upload(self, path, size):
            del path, size
            raise OSError("begin failed secret-begin-path")

    server = make_server(tmp_path, client_key, handler=FailingBeginHandler())
    await server.start()
    try:
        reader, writer, _reply = await open_files_client(server, client_key)
        await write_frame(
            writer,
            {
                "type": "files_upload",
                "path": "/home/u/begin.bin",
                "size": 4,
            },
        )
        error = await read_error_and_eof(reader, writer)
        assert error == {"type": "error", "message": "io_error"}
        assert "secret-begin-path" not in json.dumps(error)
    finally:
        await server.stop()


async def test_files_upload_failure_aborts_and_maps_error(tmp_path, client_key):
    aborted = []

    class FailingUpload:
        path = "/home/u/fail.bin"

        def write(self, chunk):
            del chunk
            raise OSError("disk full secret-path-xyz")

        def commit(self):
            raise AssertionError("commit should not run")

        def abort(self):
            aborted.append(True)

    class FailingHandler:
        def begin_upload(self, path, size):
            del path, size
            return FailingUpload()

    server = make_server(tmp_path, client_key, handler=FailingHandler())
    await server.start()
    try:
        reader, writer, _reply = await open_files_client(server, client_key)
        await write_frame(
            writer,
            {
                "type": "files_upload",
                "path": "/home/u/fail.bin",
                "size": 4,
            },
        )
        ready = await read_line_json(reader)
        assert ready["type"] == "files_upload_ready"
        writer.write(b"data")
        await writer.drain()
        error = await read_json(reader)
        assert error == {"type": "error", "message": "io_error"}
        assert "secret-path-xyz" not in json.dumps(error)
        assert await asyncio.wait_for(reader.read(1), timeout=2.0) == b""
        writer.close()
        await writer.wait_closed()
    finally:
        await server.stop()
    assert aborted == [True]


# --------------------------------------------------------------------------- #
# Gateway adapter wiring
# --------------------------------------------------------------------------- #


@pytest.fixture
def managed_env(monkeypatch, tmp_path):
    home = tmp_path / "gateway-home"
    home.mkdir()
    for name in (
        "HERMES_DASHBOARD_FILES_ROOT",
        "HERMES_HOME",
        "HERMES_YGG_FILES_DIR",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("HOME", str(home))
    return monkeypatch, home


def test_build_managed_files_handler_exposes_home_and_served_root(
    tmp_path, managed_env
):
    monkeypatch, home = managed_env
    served = tmp_path / "served"
    served.mkdir()
    monkeypatch.setenv("HERMES_YGG_FILES_DIR", str(served))
    handler = gateway_adapter.build_managed_files_handler(
        transport.ChannelConfig(state_dir=tmp_path)
    )
    assert handler is not None
    assert [root.label for root in handler.policy.roots] == ["Home", "Served files"]
    assert [root.path for root in handler.policy.roots] == [
        str(home.resolve()),
        str(served.resolve()),
    ]
    assert handler.policy.can_change_path is True
    assert handler.policy.default_path == str(home.resolve())

    monkeypatch.delenv("HERMES_YGG_FILES_DIR", raising=False)
    config = transport.ChannelConfig(state_dir=tmp_path, files_dir=served)
    handler = gateway_adapter.build_managed_files_handler(config)
    assert handler is not None
    assert [root.label for root in handler.policy.roots] == ["Home", "Served files"]


def test_build_managed_files_handler_ignores_missing_or_unreadable_served_root(
    tmp_path, managed_env
):
    monkeypatch, home = managed_env
    monkeypatch.setenv("HERMES_YGG_FILES_DIR", str(tmp_path / "missing"))
    handler = gateway_adapter.build_managed_files_handler(
        transport.ChannelConfig(state_dir=tmp_path)
    )
    assert handler is not None
    assert [root.label for root in handler.policy.roots] == ["Home"]
    assert handler.policy.default_path == str(home.resolve())

    unreadable = tmp_path / "unreadable"
    unreadable.mkdir()
    unreadable.chmod(0o000)
    try:
        monkeypatch.setenv("HERMES_YGG_FILES_DIR", str(unreadable))
        handler = gateway_adapter.build_managed_files_handler(
            transport.ChannelConfig(state_dir=tmp_path)
        )
        assert handler is not None
        assert [root.label for root in handler.policy.roots] == ["Home"]
    finally:
        unreadable.chmod(0o700)


def test_build_managed_files_handler_dashboard_root_locks_single_root(
    tmp_path, managed_env
):
    monkeypatch, _home = managed_env
    locked = tmp_path / "dashboard-root"
    locked.mkdir()
    served = tmp_path / "served"
    served.mkdir()
    monkeypatch.setenv("HERMES_YGG_FILES_ROOT", str(tmp_path / "ignore"))  # unrelated
    monkeypatch.setenv("HERMES_DASHBOARD_FILES_ROOT", str(locked))
    monkeypatch.setenv("HERMES_YGG_FILES_DIR", str(served))
    handler = gateway_adapter.build_managed_files_handler(
        transport.ChannelConfig(state_dir=tmp_path)
    )
    assert handler is not None
    assert [root.as_dict() for root in handler.policy.roots] == [
        {"label": "Files", "path": str(locked.resolve())}
    ]
    assert handler.policy.can_change_path is False
    assert handler.policy.default_path == str(locked.resolve())
    listing = handler.list_directory(None)
    assert listing["path"] == str(locked.resolve())
    assert listing["parent"] is None
    assert listing["can_change_path"] is False
    assert listing["roots"] == [
        {"label": "Files", "path": str(locked.resolve())}
    ]


def test_build_managed_files_handler_hosted_home_locks_single_root(
    tmp_path, managed_env
):
    monkeypatch, _home = managed_env
    monkeypatch.setenv("HERMES_HOME", "/opt/data")
    handler = gateway_adapter.build_managed_files_handler(
        transport.ChannelConfig(state_dir=tmp_path)
    )
    assert handler is not None
    assert [root.as_dict() for root in handler.policy.roots] == [
        {"label": "Files", "path": "/opt/data"}
    ]
    assert handler.policy.can_change_path is False
    assert handler.policy.default_path == "/opt/data"


def test_build_managed_files_handler_failure_logs_without_paths(
    tmp_path, managed_env, caplog
):
    monkeypatch, _home = managed_env
    bad_root = "relative/secret-dashboard-path"
    monkeypatch.setenv("HERMES_DASHBOARD_FILES_ROOT", bad_root)
    with caplog.at_level(logging.INFO, logger="gateway_adapter"):
        handler = gateway_adapter.build_managed_files_handler(
            transport.ChannelConfig(state_dir=tmp_path)
        )
    assert handler is None
    assert "managed files unavailable" in caplog.text
    assert bad_root not in caplog.text
    assert str(tmp_path) not in caplog.text


async def test_channel_service_start_wires_handler_before_listener(
    tmp_path, managed_env, monkeypatch, caplog
):
    monkeypatch, _home = managed_env
    order = []

    class RecordingServer(FakeServer):
        async def start(self, host: str = "127.0.0.1") -> None:
            order.append(("start", getattr(self, "managed_files_handler", "missing")))
            await super().start(host)

    monkeypatch.setattr(transport, "ChannelServer", RecordingServer)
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
    try:
        server = await service.start()
        assert order and order[0][0] == "start"
        assert order[0][1] is server.managed_files_handler
        assert server.managed_files_handler is not None
        assert gateway_adapter.build_managed_files_handler(config) is not None
    finally:
        await service.stop()


async def test_missing_library_starts_without_advertising_feature(
    tmp_path, managed_env, monkeypatch, caplog
):
    monkeypatch, _home = managed_env
    monkeypatch.setitem(sys.modules, "hermes_channel_common.managed_files", None)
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
    with caplog.at_level(logging.INFO, logger="gateway_adapter"):
        server = await service.start()
    try:
        assert server.managed_files_handler is None
        assert FEATURE not in server.advertised_features()
        assert "managed files unavailable" in caplog.text
        assert str(tmp_path) not in caplog.text
    finally:
        await service.stop()


def test_readme_documents_managed_files_protocol():
    import re

    readme = (Path(__file__).resolve().parent.parent / "README.md").read_text(
        encoding="utf-8"
    )
    for token in (
        "managed-files",
        "files_list",
        "files_read",
        "files_read_start",
        "files_upload",
        "files_upload_ready",
        "files_mkdir",
        "files_delete",
        "managed_files_unavailable",
        "invalid_path",
        "path_forbidden",
        "directory_not_empty",
        "file_too_large",
        "io_error",
        "HERMES_DASHBOARD_FILES_ROOT",
    ):
        assert token in readme

    section = readme[
        readme.index("### Managed files") : readme.index("### Session deletion")
    ]
    frames = []
    for block in re.findall(r"```json\n(.*?)```", section, re.S):
        for line in block.splitlines():
            if line.strip():
                frames.append(json.loads(line))
    assert frames
    seen = set()
    for frame in frames:
        kind = frame["type"]
        seen.add(kind)
        if kind == "files_list" and "entries" in frame:
            assert transport.validate_files_list(frame)
        elif kind == "files_read_start":
            assert transport.validate_files_read_start(frame)
        elif kind == "files_upload_ready":
            assert transport.validate_files_upload_ready(frame)
        elif kind == "files_upload" and "entry" in frame:
            assert transport.validate_files_upload(frame)
        elif kind == "files_mkdir" and "entry" in frame:
            assert transport.validate_files_mkdir(frame)
        elif kind == "files_delete" and "deleted" in frame:
            assert transport.validate_files_delete(frame)
        else:
            assert kind in transport.MANAGED_FILES_REQUEST_TYPES
            assert transport.files_request_from_frame(frame) is not None
    assert {
        "files_list",
        "files_read",
        "files_read_start",
        "files_upload",
        "files_upload_ready",
        "files_mkdir",
        "files_delete",
    } <= seen
