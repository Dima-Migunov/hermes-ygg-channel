"""Allowlist union, persistence, and safety tests."""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path

import pytest

import transport

KEY_A = "a1" * 32
KEY_B = "b2" * 32
KEY_C = "c3" * 32


def make(path: Path, env: str = "") -> transport.Allowlist:
    return transport.Allowlist(path=path, env_reader=lambda: env)


def write_file(path: Path, *keys: str) -> None:
    path.write_text(
        json.dumps({"allowed_public_keys": list(keys)}) + "\n", encoding="utf-8"
    )
    os.chmod(path, 0o600)


def test_effective_set_is_the_union_of_file_and_env(tmp_path):
    path = tmp_path / "allowlist.json"
    write_file(path, KEY_A)
    allowlist = make(path, KEY_B)

    assert allowlist.entries() == frozenset({KEY_A, KEY_B})
    assert allowlist.check(KEY_A) and allowlist.check(KEY_B)
    assert not allowlist.check(KEY_C)


def test_case_is_normalized(tmp_path):
    path = tmp_path / "allowlist.json"
    write_file(path, KEY_A.upper())
    allowlist = make(path, KEY_B.upper())

    assert allowlist.check(KEY_A.lower())
    assert allowlist.check(KEY_B.lower())


def test_invalid_entries_are_ignored(tmp_path):
    path = tmp_path / "allowlist.json"
    write_file(path, KEY_A, "not-a-key", "a1" * 31, 7)
    allowlist = make(path, "zz" * 32 + " " + KEY_B)

    assert allowlist.entries() == frozenset({KEY_A, KEY_B})


def test_absent_or_empty_allowlist_denies_everyone(tmp_path):
    allowlist = make(tmp_path / "allowlist.json")

    assert allowlist.entries() == frozenset()
    assert not allowlist.check(KEY_A)


def test_unparseable_file_contributes_nothing(tmp_path):
    path = tmp_path / "allowlist.json"
    path.write_text("not json", encoding="utf-8")
    os.chmod(path, 0o600)
    allowlist = make(path, KEY_A)

    assert allowlist.entries() == frozenset({KEY_A})


def test_invalid_schema_contributes_nothing(tmp_path):
    path = tmp_path / "allowlist.json"
    path.write_text(json.dumps({"allowed_public_keys": "nope"}), encoding="utf-8")
    os.chmod(path, 0o600)

    assert make(path).entries() == frozenset()


def test_manual_edit_is_reloaded_without_restart(tmp_path):
    path = tmp_path / "allowlist.json"
    write_file(path, KEY_A)
    allowlist = make(path)
    assert allowlist.check(KEY_A)

    write_file(path, KEY_B)
    os.utime(path, ns=(1, 1))

    assert allowlist.entries() == frozenset({KEY_B})
    assert not allowlist.check(KEY_A)


def test_add_rewrites_atomically_with_owner_only_permissions(tmp_path):
    path = tmp_path / "allowlist.json"
    allowlist = make(path)

    normalized = asyncio.run(allowlist.add(KEY_A))

    assert normalized == KEY_A
    assert allowlist.check(KEY_A)
    assert path.stat().st_mode & 0o777 == 0o600
    assert json.loads(path.read_text()) == {"allowed_public_keys": [KEY_A]}


def test_remove_persists_and_is_idempotent(tmp_path):
    path = tmp_path / "allowlist.json"
    write_file(path, KEY_A, KEY_B)
    allowlist = make(path)

    assert asyncio.run(allowlist.remove(KEY_A)) == KEY_A
    assert asyncio.run(allowlist.remove(KEY_A)) == KEY_A
    assert allowlist.entries() == frozenset({KEY_B})


def test_symlink_is_refused_and_not_rewritten(tmp_path):
    target = tmp_path / "real.json"
    write_file(target, KEY_A)
    link = tmp_path / "allowlist.json"
    link.symlink_to(target)
    allowlist = make(link)

    assert allowlist.entries() == frozenset()
    with pytest.raises(PermissionError):
        asyncio.run(allowlist.add(KEY_B))
    assert json.loads(target.read_text()) == {"allowed_public_keys": [KEY_A]}


def test_group_writable_file_is_refused(tmp_path):
    path = tmp_path / "allowlist.json"
    write_file(path, KEY_A)
    os.chmod(path, 0o666)
    allowlist = make(path)

    with pytest.raises(PermissionError):
        asyncio.run(allowlist.add(KEY_B))
    assert json.loads(path.read_text()) == {"allowed_public_keys": [KEY_A]}


def test_foreign_owned_file_is_refused(tmp_path, monkeypatch):
    path = tmp_path / "allowlist.json"
    write_file(path, KEY_A)
    allowlist = make(path)
    allowlist.entries()
    monkeypatch.setattr(transport.os, "getuid", lambda: 0)

    with pytest.raises(PermissionError):
        asyncio.run(allowlist.add(KEY_B))


def test_file_over_one_mib_is_unusable(tmp_path):
    path = tmp_path / "allowlist.json"
    path.write_text("x" * (transport.ALLOWLIST_MAX_BYTES + 1), encoding="utf-8")
    os.chmod(path, 0o600)
    allowlist = make(path)

    assert allowlist.entries() == frozenset()
    with pytest.raises(PermissionError):
        asyncio.run(allowlist.add(KEY_A))
