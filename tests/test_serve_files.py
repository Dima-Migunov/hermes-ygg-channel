"""serve_files offer registry and path-safety tests."""

from __future__ import annotations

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


def test_configured_root_must_be_a_directory(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_YGG_FILES_DIR", str(tmp_path / "missing"))
    assert files.files_dir_from_env() is None
    monkeypatch.setenv("HERMES_YGG_FILES_DIR", str(tmp_path))
    assert files.files_dir_from_env() == tmp_path.resolve()
