"""Sidecar identity, config generation, and peer snapshot tests."""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from sidecar import config as sidecar_config
from sidecar.errors import SidecarError
from transport import ChannelConfig

STUB = """#!/usr/bin/env python3
import json, os, sys
counter = os.environ.get("YGG_STUB_COUNTER")
if "-genconf" in sys.argv:
    index = 0
    if counter and os.path.exists(counter):
        with open(counter) as handle:
            index = int(handle.read() or "0")
    if counter:
        with open(counter, "w") as handle:
            handle.write(str(index + 1))
    print(json.dumps({"PrivateKey": format(index + 1, "0128x"), "Peers": [], "AdminListen": "none"}))
    sys.exit(0)
sys.exit(2)
"""


def stub_binary(path: Path) -> Path:
    path.write_text(STUB, encoding="utf-8")
    os.chmod(path, 0o755)
    return path


@pytest.fixture
def binary(tmp_path, monkeypatch) -> Path:
    monkeypatch.setenv("YGG_STUB_COUNTER", str(tmp_path / "counter"))
    return stub_binary(tmp_path / "yggstack-stub")


def test_first_start_creates_key_and_config(binary, tmp_path):
    config = ChannelConfig(state_dir=tmp_path)

    conf_path, key, peers = sidecar_config.prepare(binary, config)

    assert key == (tmp_path / "ygg.key").read_text().strip()
    assert len(key) == 128
    assert (tmp_path / "ygg.key").stat().st_mode & 0o777 == 0o600
    assert conf_path.stat().st_mode & 0o777 == 0o600
    written = json.loads(conf_path.read_text())
    assert written["PrivateKey"] == key
    assert written["Peers"] == peers
    assert written["AdminListen"] == "none"


def test_key_is_unchanged_across_restarts(binary, tmp_path):
    config = ChannelConfig(state_dir=tmp_path)

    sidecar_config.prepare(binary, config)
    first = (tmp_path / "ygg.key").read_text()
    sidecar_config.prepare(binary, config)
    second = (tmp_path / "ygg.key").read_text()

    assert first == second


def test_empty_key_stops_startup_with_the_path(binary, tmp_path):
    config = ChannelConfig(state_dir=tmp_path)
    key_path = tmp_path / "ygg.key"
    key_path.write_text("", encoding="utf-8")
    os.chmod(key_path, 0o600)

    with pytest.raises(SidecarError) as excinfo:
        sidecar_config.prepare(binary, config)

    assert str(key_path) in str(excinfo.value)
    assert key_path.read_text() == ""


def test_malformed_key_stops_startup_with_the_path(binary, tmp_path):
    config = ChannelConfig(state_dir=tmp_path)
    key_path = tmp_path / "ygg.key"
    key_path.write_text("not-a-key\n", encoding="utf-8")
    os.chmod(key_path, 0o600)

    with pytest.raises(SidecarError) as excinfo:
        sidecar_config.prepare(binary, config)

    assert str(key_path) in str(excinfo.value)
    assert key_path.read_text() == "not-a-key\n"


@pytest.mark.skipif(hasattr(os, "geteuid") and os.geteuid() == 0, reason="root ignores mode 000")
def test_unreadable_key_stops_startup(binary, tmp_path):
    config = ChannelConfig(state_dir=tmp_path)
    key_path = tmp_path / "ygg.key"
    key_path.write_text("a" * 128, encoding="utf-8")
    os.chmod(key_path, 0o000)

    with pytest.raises(SidecarError):
        sidecar_config.prepare(binary, config)


def test_peer_override_replaces_the_snapshot(binary, tmp_path):
    peers = ("tls://one.example:443", "tcp://two.example:80")
    config = ChannelConfig(state_dir=tmp_path, peers=peers)

    conf_path, _key, used = sidecar_config.prepare(binary, config)

    assert used == list(peers)
    assert json.loads(conf_path.read_text())["Peers"] == list(peers)


def test_bundled_snapshot_is_used_without_an_override(binary, tmp_path):
    config = ChannelConfig(state_dir=tmp_path)

    conf_path, _key, used = sidecar_config.prepare(binary, config)

    assert used == sidecar_config.snapshot_peers()
    assert json.loads(conf_path.read_text())["Peers"] == used


def test_invalid_snapshot_peer_is_refused_with_the_file_name(tmp_path):
    snapshot = tmp_path / "peers.txt"
    snapshot.write_text("tls://ok.example:443\ngopher://bad.example:1\n")

    with pytest.raises(SidecarError, match="peers.txt"):
        sidecar_config.snapshot_peers(snapshot)


def test_snapshot_has_source_date_and_peer_uris():
    text = sidecar_config.PEERS_PATH.read_text(encoding="utf-8")

    assert "yggdrasil-network/public-peers" in text
    assert "2026-12-07" in text
    peers = sidecar_config.snapshot_peers()
    assert peers
    assert any(peer.startswith(("tls://", "tcp://", "quic://")) for peer in peers)
    assert all(not peer.startswith("#") for peer in peers)


def test_group_readable_state_directory_is_tightened(binary, tmp_path):
    state = tmp_path / "state"
    state.mkdir()
    os.chmod(state, 0o775)
    config = ChannelConfig(state_dir=state)

    sidecar_config.prepare(binary, config)

    assert state.stat().st_mode & 0o777 == 0o700


def test_foreign_owned_state_directory_is_refused(binary, tmp_path, monkeypatch):
    state = tmp_path / "state"
    state.mkdir()
    monkeypatch.setattr(os, "getuid", lambda: 0)
    config = ChannelConfig(state_dir=state)

    with pytest.raises(SidecarError):
        sidecar_config.prepare(binary, config)
