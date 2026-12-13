"""serve_files offer registry and path-safety tests."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

import files


class Session:
    client_key = "ab" * 32
    terminal = False
    cancelled = False

    def __init__(self) -> None:
        self.refs = []

    async def emit_file_ref(self, *args):
        self.refs.append(args)
        return True


class Service:
    def __init__(self) -> None:
        self.file_offers = files.FileOffers()
        self.session = Session()

    def find_ui_session(self, session_id):
        return self.session


class Context:
    def __init__(self) -> None:
        self.tools = []

    def register_tool(self, **kwargs):
        self.tools.append(kwargs)
        return kwargs


@pytest.fixture
def root(tmp_path) -> Path:
    path = tmp_path / "files"
    path.mkdir()
    (path / "report.txt").write_text("hello world")
    (tmp_path / "outside.txt").write_text("secret")
    (path / "link.txt").symlink_to(tmp_path / "outside.txt")
    return path


def test_offers_are_scoped_to_the_client(root):
    offers = files.FileOffers()
    offers.add("client-a", SimpleNamespace(id="file-1"))
    assert offers.get("client-b", "file-1") is None


async def test_serve_files_registers_and_emits_offers(root):
    service = Service()
    ctx = Context()
    assert files.register_serve_files(ctx, service, root) is True
    handler = ctx.tools[0]["handler"]
    result = json.loads(await handler({"paths": ["report.txt"]}, session_id="s"))
    assert result["ok"] is True
    assert result["offered"][0]["name"] == "report.txt"
    assert service.session.refs and service.session.refs[0][1] == "report.txt"
    file_id = service.session.refs[0][0]
    assert service.file_offers.get(Session.client_key, file_id) is not None


async def test_serve_files_rejects_traversal_absolute_and_symlinks(root):
    service = Service()
    ctx = Context()
    files.register_serve_files(ctx, service, root)
    handler = ctx.tools[0]["handler"]
    for paths in (
        ["../outside.txt"],
        ["/etc/passwd"],
        ["link.txt"],
        ["missing.txt"],
        [],
        [f"report.txt"] * 11,
    ):
        result = json.loads(await handler({"paths": paths}, session_id="s"))
        assert result == {"ok": False, "error": "invalid_paths" if not paths or len(paths) > 10 else "invalid_path"}
    assert service.session.refs == []


def test_streamed_sha256_matches_hashlib_over_many_chunks(tmp_path):
    path = tmp_path / "big.bin"
    block = bytes(range(256)) * 64  # 16 KiB
    with path.open("wb") as handle:
        for _ in range(320):  # 5 MiB, many hash chunks
            handle.write(block)
    expected = hashlib.sha256(block * 320).hexdigest()
    assert files._sha256_file(path) == expected


async def test_offer_above_old_hash_gate_carries_digest_streamed(root, tmp_path):
    import hashlib as _hashlib
    import tracemalloc

    big = root / "big.bin"
    size = 512 * 1024 * 1024 + 1
    with big.open("wb") as handle:
        handle.truncate(size)
    expected_digest = _hashlib.sha256()
    with big.open("rb") as handle:
        while chunk := handle.read(4 * 1024 * 1024):
            expected_digest.update(chunk)

    service = Service()
    ctx = Context()
    files.register_serve_files(ctx, service, root)
    handler = ctx.tools[0]["handler"]
    tracemalloc.start()
    try:
        result = json.loads(await handler({"paths": ["big.bin"]}, session_id="s"))
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert result["ok"] is True
    digest = service.session.refs[0][4]
    assert digest == expected_digest.hexdigest()
    assert len(digest) == 64
    assert peak < 64 * 1024 * 1024


def test_configured_root_must_be_a_directory(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_YGG_FILES_DIR", str(tmp_path / "missing"))
    assert files.files_dir_from_env() is None
    monkeypatch.setenv("HERMES_YGG_FILES_DIR", str(tmp_path))
    assert files.files_dir_from_env() == tmp_path.resolve()


def test_offers_are_bounded_per_client(root):
    offers = files.FileOffers(max_offers=2)

    for index in range(3):
        offers.add("client-a", SimpleNamespace(id=f"file-{index}"))
    offers.add("client-b", SimpleNamespace(id="file-b"))

    assert offers.get("client-a", "file-0") is None
    assert offers.get("client-a", "file-2") is not None
    assert offers.get("client-b", "file-b") is not None


def test_one_client_cannot_evict_another_clients_offer(root):
    offers = files.FileOffers(max_offers=2)
    offers.add("client-a", SimpleNamespace(id="file-a"))

    for index in range(5):
        offers.add("client-b", SimpleNamespace(id=f"file-{index}"))

    assert offers.get("client-a", "file-a") is not None


def test_expired_offer_is_refused(root):
    class Clock:
        now = 1000.0

        def __call__(self):
            return self.now

    clock = Clock()
    offers = files.FileOffers(clock=clock)
    offers.add("client-a", SimpleNamespace(id="file-1"))
    assert offers.get("client-a", "file-1") is not None

    clock.now += files.OFFER_TTL_SECONDS + 1

    assert offers.get("client-a", "file-1") is None
