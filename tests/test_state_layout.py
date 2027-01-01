"""External state layout, ownership, migration, and permission tests."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import socket
import stat
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

import pytest

import gateway_adapter
import transport
from hermes_channel_common import ManagedFilesError
from hermes_channel_common.state import STATE_OWNER_MARKER
from sidecar import config as sidecar_config
from sidecar import install as sidecar_install
from sidecar import manager as sidecar_manager
from sidecar.errors import SidecarError, SidecarUnavailable
from transport_core import config as config_module

KEY = "ab" * 64
ALLOWLIST_KEY = "cd" * 32
IDENTITY_STUB = """#!/usr/bin/env python3
import json, os, sys, time
argv = sys.argv[1:]
if "-genconf" in argv:
    counter = os.environ.get("YGG_STUB_COUNTER")
    index = 0
    if counter and os.path.exists(counter):
        with open(counter) as handle:
            index = int(handle.read() or "0")
    if counter:
        with open(counter, "w") as handle:
            handle.write(str(index + 1))
    print(json.dumps({"PrivateKey": format(index + 1, "0128x"),
                      "Peers": [], "AdminListen": "none"}))
    sys.exit(0)
conf = argv[argv.index("-useconffile") + 1]
with open(conf) as handle:
    key = json.load(handle)["PrivateKey"]
if "-address" in argv:
    print("200:" + key[0:4] + ":" + key[-12:] + "::1")
    sys.exit(0)
if "-publickey" in argv:
    print(key[-64:])
    sys.exit(0)
time.sleep(30)
"""


def _mode(path: Path) -> int:
    return stat.S_IMODE(path.stat().st_mode)


def _clear_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (
        "HERMES_YGG_STATE_DIR",
        "HERMES_YGG_BIN",
        "HERMES_YGG_FILES_DIR",
        "HERMES_YGG_ALLOWLIST",
        "HERMES_MANAGED_FILES_LOCK_DIR",
    ):
        monkeypatch.delenv(name, raising=False)


def _make_plugin(
    tmp_path: Path, *, profile: str | None = None, name: str = "ygg-channel"
) -> tuple[Path, Path]:
    home = tmp_path / "hermes-home"
    base = home / "profiles" / profile if profile else home
    plugin = base / "plugins" / name
    plugin.mkdir(parents=True, exist_ok=True)
    return home, plugin


def _use_plugin(monkeypatch: pytest.MonkeyPatch, plugin: Path) -> None:
    monkeypatch.setattr(config_module, "_PLUGIN_DIR", plugin)


def _stub_binary(path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv("YGG_STUB_COUNTER", str(path.parent / "stub-counter"))
    path.write_text(IDENTITY_STUB, encoding="utf-8")
    path.chmod(0o755)
    return path


def _write_legacy_state(plugin: Path) -> dict[str, str]:
    (plugin / "ygg.key").write_text(KEY + "\n", encoding="utf-8")
    (plugin / "ygg.conf").write_text(
        json.dumps({"PrivateKey": KEY, "Peers": [], "AdminListen": "none"}) + "\n",
        encoding="utf-8",
    )
    (plugin / "allowlist.json").write_text(
        json.dumps({"allowed_public_keys": [ALLOWLIST_KEY]}), encoding="utf-8"
    )
    tree = plugin / "yggstack"
    tree.mkdir(exist_ok=True)
    (tree / "yggstack-linux-amd64-static").write_bytes(b"binary-payload")
    return {"key": KEY, "allowlist": ALLOWLIST_KEY}


# 1.1 Shared helper availability


def test_missing_shared_helpers_report_a_clear_diagnostic(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    _, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    monkeypatch.delattr(config_module._private_state, "plugin_state_dir")

    with pytest.raises(transport.ConfigError) as exc:
        transport.ensure_state_layout()

    message = str(exc.value)
    assert "hermes-channel-common" in message
    assert "plugin_state_dir" in message


def test_default_state_dir_fails_clearly_with_an_old_shared_library(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    _, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    monkeypatch.delattr(config_module._private_state, "migrate_legacy_state")

    with pytest.raises(transport.ConfigError, match="migrate_legacy_state"):
        transport.default_state_dir()


# 1.2 External defaults and overrides


def test_installed_plugin_resolves_external_state_layout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    home, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    state_dir = home / "plugin-state" / "ygg-channel"

    config = transport.load_config()

    assert config.state_dir == state_dir
    assert not config.state_dir.is_relative_to(plugin)
    assert config.key_path == state_dir / "ygg.key"
    assert config.conf_path == state_dir / "ygg.conf"
    assert config.allowlist_path == state_dir / "allowlist.json"


def test_profile_plugins_resolve_distinct_state_directories(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    home, default_plugin = _make_plugin(tmp_path)
    _, work_plugin = _make_plugin(tmp_path, profile="work")
    _, play_plugin = _make_plugin(tmp_path, profile="play")
    expected = {
        default_plugin: home / "plugin-state" / "ygg-channel",
        work_plugin: home / "profiles" / "work" / "plugin-state" / "ygg-channel",
        play_plugin: home / "profiles" / "play" / "plugin-state" / "ygg-channel",
    }
    resolved = set()
    for plugin, state_dir in expected.items():
        _use_plugin(monkeypatch, plugin)
        path = transport.default_state_dir()
        assert path == state_dir
        assert not path.is_relative_to(plugin)
        resolved.add(path)
    assert len(resolved) == 3


def test_valid_state_override_and_bin_override_are_honored(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    _, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    custom_state = tmp_path / "custom-state"
    stub = _stub_binary(tmp_path / "custom-yggstack", monkeypatch)
    monkeypatch.setenv("HERMES_YGG_STATE_DIR", str(custom_state))
    monkeypatch.setenv("HERMES_YGG_BIN", str(stub))

    config = transport.load_config()

    assert config.state_dir == custom_state
    assert config.key_path == custom_state / "ygg.key"
    assert config.conf_path == custom_state / "ygg.conf"
    assert config.allowlist_path == custom_state / "allowlist.json"
    assert config.bin_path == stub


def test_inside_plugin_state_override_is_rejected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    _, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    bad = plugin / "nested" / "state"
    monkeypatch.setenv("HERMES_YGG_STATE_DIR", str(bad))

    with pytest.raises(transport.ConfigError) as exc:
        transport.load_config()

    message = str(exc.value)
    assert "HERMES_YGG_STATE_DIR" in message
    assert str(bad) in message
    assert "outside the plugin checkout" in message


def test_ensure_state_layout_keeps_checkout_clean(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    home, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    (plugin / "code.py").write_text("x = 1\n", encoding="utf-8")

    config = transport.ensure_state_layout()

    state_dir = home / "plugin-state" / "ygg-channel"
    assert config.state_dir == state_dir
    assert state_dir.is_dir()
    assert _mode(state_dir) == 0o700
    assert (state_dir / STATE_OWNER_MARKER).is_file()
    assert sorted(path.name for path in plugin.iterdir()) == ["code.py"]


# 1.3 Ownership claim


def test_ensure_state_layout_claims_state_for_plugin_scope(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    home, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)

    transport.ensure_state_layout()

    marker = home / "plugin-state" / "ygg-channel" / STATE_OWNER_MARKER
    payload = json.loads(marker.read_text(encoding="utf-8"))
    assert payload["scope"] == str(plugin.resolve())
    assert _mode(marker) == 0o600


def test_same_scope_reopens_without_changing_state(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    home, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    transport.ensure_state_layout()
    state_dir = home / "plugin-state" / "ygg-channel"
    key = state_dir / "ygg.key"
    key.write_text(KEY + "\n", encoding="utf-8")
    key.chmod(0o600)
    marker = state_dir / STATE_OWNER_MARKER
    snapshot = (marker.read_bytes(), key.read_text())

    transport.ensure_state_layout()

    assert (marker.read_bytes(), key.read_text()) == snapshot


def test_second_profile_cannot_share_explicit_state_override(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    _, plugin_a = _make_plugin(tmp_path, profile="work")
    _, plugin_b = _make_plugin(tmp_path, profile="play")
    shared = tmp_path / "shared-state"
    monkeypatch.setenv("HERMES_YGG_STATE_DIR", str(shared))

    _use_plugin(monkeypatch, plugin_a)
    transport.ensure_state_layout()
    key = shared / "ygg.key"
    key.write_text(KEY + "\n", encoding="utf-8")
    key.chmod(0o600)
    marker = shared / STATE_OWNER_MARKER
    marker_bytes = marker.read_bytes()

    _use_plugin(monkeypatch, plugin_b)
    with pytest.raises(transport.ConfigError) as exc:
        transport.ensure_state_layout()

    assert "owned by another scope" in str(exc.value)
    assert key.read_text() == KEY + "\n"
    assert marker.read_bytes() == marker_bytes


def test_failed_claim_prevents_legacy_migration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    _, plugin_a = _make_plugin(tmp_path, profile="work")
    _, plugin_b = _make_plugin(tmp_path, profile="play")
    shared = tmp_path / "shared-state"
    monkeypatch.setenv("HERMES_YGG_STATE_DIR", str(shared))
    _use_plugin(monkeypatch, plugin_a)
    transport.ensure_state_layout()

    _use_plugin(monkeypatch, plugin_b)
    _write_legacy_state(plugin_b)
    with pytest.raises(transport.ConfigError, match="owned by another scope"):
        transport.ensure_state_layout()

    assert (plugin_b / "ygg.key").read_text() == KEY + "\n"
    assert not (shared / "ygg.key").exists()


# 1.4 Legacy migration


def test_legacy_state_migrates_preserving_identity_allowlist_and_sidecar(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    home, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    stub = _stub_binary(tmp_path / "yggstack-stub", monkeypatch)
    state = _write_legacy_state(plugin)
    legacy_conf = plugin / "ygg.conf"
    before_address = sidecar_config.run_binary(
        stub, ["-useconffile", str(legacy_conf), "-address"]
    )
    for directory in (plugin, plugin / "yggstack"):
        directory.chmod(0o775)
    for name in ("ygg.key", "ygg.conf", "allowlist.json"):
        (plugin / name).chmod(0o664)
    (plugin / "yggstack" / "yggstack-linux-amd64-static").chmod(0o755)
    (plugin / "unrelated.txt").write_text("keep", encoding="utf-8")

    config = transport.ensure_state_layout()

    state_dir = home / "plugin-state" / "ygg-channel"
    assert config.state_dir == state_dir
    assert not (plugin / "ygg.key").exists()
    assert not (plugin / "ygg.conf").exists()
    assert not (plugin / "allowlist.json").exists()
    assert not (plugin / "yggstack").exists()
    assert (plugin / "unrelated.txt").read_text(encoding="utf-8") == "keep"
    assert _mode(state_dir) == 0o700
    assert _mode(state_dir / "ygg.key") == 0o600
    assert _mode(state_dir / "ygg.conf") == 0o600
    assert _mode(state_dir / "allowlist.json") == 0o600
    assert _mode(state_dir / "yggstack") == 0o700
    assert _mode(state_dir / "yggstack" / "yggstack-linux-amd64-static") == 0o700
    assert (state_dir / "ygg.key").read_text(encoding="utf-8") == state["key"] + "\n"
    assert (state_dir / "yggstack" / "yggstack-linux-amd64-static").read_bytes() == (
        b"binary-payload"
    )
    allowlist = transport.Allowlist(
        state_dir / "allowlist.json", env_reader=lambda: ""
    )
    assert allowlist.entries() == frozenset({state["allowlist"]})

    sidecar_config.prepare(stub, config)
    after_address = sidecar_config.run_binary(
        stub, ["-useconffile", str(config.conf_path), "-address"]
    )
    assert after_address == before_address


def test_verified_migrated_sidecar_is_reused_and_bad_digest_is_not_executed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    home, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    _write_legacy_state(plugin)
    transport.ensure_state_layout()
    state_dir = home / "plugin-state" / "ygg-channel"
    asset_name = "yggstack-linux-amd64-static"
    destination = state_dir / "yggstack" / asset_name
    digest = hashlib.sha256(b"binary-payload").hexdigest()
    monkeypatch.setattr(
        sidecar_install,
        "ASSETS",
        {("linux", "x86_64"): sidecar_install.Asset(asset_name, digest)},
    )
    config = transport.ChannelConfig(state_dir=state_dir)

    def forbidden_opener(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("the downloader must not run")

    binary, source = sidecar_install.ensure_binary(
        config,
        platform_name="linux",
        machine="x86_64",
        opener=forbidden_opener,
    )
    assert source == "installed"
    assert binary == destination

    destination.write_bytes(b"tampered")
    destination.chmod(0o700)
    called = {"download": False}

    def fake_download(*args: Any, **kwargs: Any) -> None:
        called["download"] = True
        raise SidecarUnavailable("download attempted")

    monkeypatch.setattr(sidecar_install, "_download", fake_download)
    with pytest.raises(SidecarUnavailable, match="download attempted"):
        sidecar_install.ensure_binary(
            config, platform_name="linux", machine="x86_64"
        )
    assert called["download"] is True
    assert destination.read_bytes() == b"tampered"


def test_existing_external_state_is_never_overwritten(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    home, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    _write_legacy_state(plugin)
    state_dir = home / "plugin-state" / "ygg-channel"
    state_dir.mkdir(parents=True)
    (state_dir / "ygg.key").write_text("ef" * 64 + "\n", encoding="utf-8")
    (state_dir / "ygg.key").chmod(0o600)
    (state_dir / "allowlist.json").write_text(
        json.dumps({"allowed_public_keys": ["99" * 32]}), encoding="utf-8"
    )
    (state_dir / "allowlist.json").chmod(0o600)

    transport.ensure_state_layout()

    assert (state_dir / "ygg.key").read_text() == "ef" * 64 + "\n"
    assert json.loads(
        (state_dir / "allowlist.json").read_text(encoding="utf-8")
    ) == {"allowed_public_keys": ["99" * 32]}
    assert (plugin / "ygg.key").read_text() == KEY + "\n"


def test_symlinked_legacy_entries_are_not_migrated(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    home, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    outside = tmp_path / "outside.key"
    outside.write_text(KEY + "\n", encoding="utf-8")
    outside.chmod(0o600)
    (plugin / "ygg.key").symlink_to(outside)
    (plugin / "ygg.conf").write_text("{}", encoding="utf-8")
    (plugin / "allowlist.json").symlink_to(outside)

    transport.ensure_state_layout()

    state_dir = home / "plugin-state" / "ygg-channel"
    assert not (state_dir / "ygg.key").exists()
    assert not (state_dir / "allowlist.json").exists()
    assert (state_dir / "ygg.conf").is_file()
    assert (plugin / "ygg.key").is_symlink()
    assert outside.read_text() == KEY + "\n"


def test_foreign_owned_legacy_entry_is_not_migrated(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    home, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    _write_legacy_state(plugin)
    key = plugin / "ygg.key"
    real_lstat = os.lstat

    def fake_lstat(path: Any) -> os.stat_result:
        info = real_lstat(path)
        if Path(path) == key:
            values = list(info)
            values[4] = info.st_uid + 1
            return os.stat_result(values)
        return info

    monkeypatch.setattr(config_module.os, "lstat", fake_lstat)

    transport.ensure_state_layout()

    state_dir = home / "plugin-state" / "ygg-channel"
    assert not (state_dir / "ygg.key").exists()
    assert (state_dir / "allowlist.json").is_file()
    assert key.read_text() == KEY + "\n"


def test_migration_is_idempotent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    home, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    _write_legacy_state(plugin)

    transport.ensure_state_layout()
    state_dir = home / "plugin-state" / "ygg-channel"
    snapshot = {
        path.relative_to(state_dir): (path.read_bytes(), _mode(path))
        for path in state_dir.rglob("*")
        if path.is_file()
    }
    transport.ensure_state_layout()

    assert {
        path.relative_to(state_dir): (path.read_bytes(), _mode(path))
        for path in state_dir.rglob("*")
        if path.is_file()
    } == snapshot
    assert not (plugin / "ygg.key").exists()


def test_explicit_state_override_disables_automatic_migration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    _, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    _write_legacy_state(plugin)
    custom = tmp_path / "custom-state"
    monkeypatch.setenv("HERMES_YGG_STATE_DIR", str(custom))

    transport.ensure_state_layout()

    assert (plugin / "ygg.key").is_file()
    assert (plugin / "allowlist.json").is_file()
    assert (custom / STATE_OWNER_MARKER).is_file()
    assert not (custom / "ygg.key").exists()


def test_explicit_bin_override_does_not_disable_legacy_migration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    home, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    _write_legacy_state(plugin)
    stub = _stub_binary(tmp_path / "override-yggstack", monkeypatch)
    monkeypatch.setenv("HERMES_YGG_BIN", str(stub))

    config = transport.ensure_state_layout()

    state_dir = home / "plugin-state" / "ygg-channel"
    assert config.bin_path == stub
    assert (state_dir / "ygg.key").read_text() == KEY + "\n"
    assert (state_dir / "allowlist.json").is_file()
    assert not (plugin / "ygg.key").exists()


def test_legacy_child_marker_is_stopped_and_removed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    home, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    _write_legacy_state(plugin)
    process = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(60)"]
    )
    try:
        start_time = config_module._legacy_process_start_time(process.pid)
        if start_time is None:
            pytest.skip("process start time is unavailable on this host")
        marker = plugin / "yggstack.managed.json"
        marker.write_text(
            json.dumps(
                {
                    "pid": process.pid,
                    "start_time": start_time,
                    "scope": str(plugin.resolve()),
                }
            ),
            encoding="utf-8",
        )
        marker.chmod(0o600)

        transport.ensure_state_layout()

        assert process.wait(timeout=5) is not None
        state_dir = home / "plugin-state" / "ygg-channel"
        assert (state_dir / "ygg.key").is_file()
        assert not (state_dir / "yggstack.managed.json").exists()
        assert not marker.exists()
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=5)


def test_malformed_legacy_marker_fails_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    _, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    _write_legacy_state(plugin)
    marker = plugin / "yggstack.managed.json"
    marker.write_text("{not json", encoding="utf-8")
    marker.chmod(0o600)

    with pytest.raises(transport.ConfigError, match="malformed"):
        transport.ensure_state_layout()

    assert (plugin / "ygg.key").read_text() == KEY + "\n"


# Permission repair


def test_startup_repairs_owned_permissive_external_state(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    home, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    state_dir = home / "plugin-state" / "ygg-channel"
    state_dir.mkdir(parents=True)
    state_dir.chmod(0o775)
    (state_dir / "ygg.key").write_text(KEY + "\n", encoding="utf-8")
    (state_dir / "ygg.key").chmod(0o644)
    (state_dir / "ygg.conf").write_text("{}", encoding="utf-8")
    (state_dir / "ygg.conf").chmod(0o644)
    (state_dir / "allowlist.json").write_text("{}", encoding="utf-8")
    (state_dir / "allowlist.json").chmod(0o644)

    transport.ensure_state_layout()

    assert _mode(state_dir) == 0o700
    assert _mode(state_dir / "ygg.key") == 0o600
    assert _mode(state_dir / "ygg.conf") == 0o600
    assert _mode(state_dir / "allowlist.json") == 0o600


def test_startup_refuses_symlinked_external_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    home, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    state_dir = home / "plugin-state" / "ygg-channel"
    state_dir.mkdir(parents=True)
    target = tmp_path / "outside.key"
    target.write_text(KEY + "\n", encoding="utf-8")
    target.chmod(0o600)
    (state_dir / "ygg.key").symlink_to(target)

    with pytest.raises(transport.ConfigError, match="symbolic link"):
        transport.ensure_state_layout()

    assert (state_dir / "ygg.key").is_symlink()
    assert target.read_text() == KEY + "\n"


def test_startup_refuses_foreign_owned_external_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    home, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    state_dir = home / "plugin-state" / "ygg-channel"
    state_dir.mkdir(parents=True)
    key = state_dir / "ygg.key"
    key.write_text(KEY + "\n", encoding="utf-8")
    key.chmod(0o600)
    real_lstat = os.lstat

    def fake_lstat(path: Any) -> os.stat_result:
        info = real_lstat(path)
        if Path(path) == key:
            values = list(info)
            values[4] = info.st_uid + 1
            return os.stat_result(values)
        return info

    monkeypatch.setattr(config_module.os, "lstat", fake_lstat)

    with pytest.raises(transport.ConfigError, match="not owned"):
        transport.ensure_state_layout()

    assert key.read_text() == KEY + "\n"


def test_unrepairable_external_key_permissions_fail_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    home, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    state_dir = home / "plugin-state" / "ygg-channel"
    state_dir.mkdir(parents=True)
    key = state_dir / "ygg.key"
    key.write_text(KEY + "\n", encoding="utf-8")
    key.chmod(0o644)
    real_chmod = os.chmod

    def failing_chmod(path: Any, mode: int, *args: Any, **kwargs: Any) -> None:
        if Path(path) == key:
            raise OSError("simulated chmod failure")
        return real_chmod(path, mode, *args, **kwargs)

    monkeypatch.setattr(config_module.os, "chmod", failing_chmod)

    with pytest.raises(
        transport.ConfigError, match="cannot make state path private"
    ):
        transport.ensure_state_layout()

    assert key.read_text() == KEY + "\n"
    assert _mode(key) == 0o644


def test_malformed_external_key_fails_closed_without_overwrite(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    home, plugin = _make_plugin(tmp_path)
    _use_plugin(monkeypatch, plugin)
    state_dir = home / "plugin-state" / "ygg-channel"
    state_dir.mkdir(parents=True)
    key = state_dir / "ygg.key"
    key.write_text("not-a-key\n", encoding="utf-8")
    key.chmod(0o600)
    transport.ensure_state_layout()
    stub = _stub_binary(tmp_path / "yggstack-stub", monkeypatch)
    config = transport.ChannelConfig(state_dir=state_dir)

    with pytest.raises(SidecarError) as exc:
        sidecar_config.prepare(stub, config)

    assert str(key) in str(exc.value)
    assert key.read_text() == "not-a-key\n"


# 4.1 Shared files_dir across profiles


def test_two_profiles_share_files_dir_with_separate_state_and_no_root_artifacts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    shared = tmp_path / "shared-files"
    shared.mkdir()
    lock_dir = tmp_path / "locks"
    monkeypatch.setenv("HERMES_MANAGED_FILES_LOCK_DIR", str(lock_dir))
    monkeypatch.setenv("HERMES_YGG_FILES_DIR", str(shared))

    def profile_setup(profile: str) -> tuple[Path, Path, Any]:
        home, plugin = _make_plugin(tmp_path, profile=profile)
        _use_plugin(monkeypatch, plugin)
        profile_home = tmp_path / f"home-{profile}"
        profile_home.mkdir()
        monkeypatch.setenv("HOME", str(profile_home))
        config = transport.ensure_state_layout()
        assert config.state_dir == (
            home / "profiles" / profile / "plugin-state" / "ygg-channel"
        )
        assert not config.state_dir.is_relative_to(shared)
        marker = json.loads(
            (config.state_dir / STATE_OWNER_MARKER).read_text(encoding="utf-8")
        )
        assert profile in marker["scope"]
        handler = gateway_adapter.build_managed_files_handler(config)
        assert handler is not None
        return config.state_dir, profile_home, handler

    state_a, home_a, handler_a = profile_setup("work")
    state_b, home_b, handler_b = profile_setup("play")

    assert state_a != state_b
    assert [root.label for root in handler_a.policy.roots] == ["Home", "Served files"]
    assert [root.label for root in handler_b.policy.roots] == ["Home", "Served files"]
    assert str(home_a) in str(handler_a.policy.roots[0].path)
    assert str(home_b) in str(handler_b.policy.roots[0].path)
    assert state_a / "ygg.key" != state_b / "ygg.key"
    assert state_a / "allowlist.json" != state_b / "allowlist.json"
    assert state_a / "yggstack" != state_b / "yggstack"
    assert state_a / "yggstack.managed.json" != state_b / "yggstack.managed.json"

    target = shared / "shared.txt"
    session = handler_a.begin_upload(str(target), 5)
    session.write(b"hello")
    session.commit()
    listing = handler_b.list_directory(str(shared))
    assert [entry["name"] for entry in listing["entries"]] == ["shared.txt"]
    with handler_b.open_read(str(target)) as read:
        assert read.handle.read() == b"hello"

    results: list[str] = []
    barrier = threading.Barrier(2)
    collision = shared / "collision.txt"

    def upload(handler: Any, payload: bytes) -> None:
        upload = handler.begin_upload(str(collision), len(payload))
        barrier.wait(timeout=10)
        upload.write(payload)
        try:
            upload.commit()
            results.append("ok")
        except ManagedFilesError as exc:
            results.append(exc.code)

    threads = [
        threading.Thread(target=upload, args=(handler_a, b"A" * 16)),
        threading.Thread(target=upload, args=(handler_b, b"B" * 16)),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=10)
    assert not any(thread.is_alive() for thread in threads)
    assert sorted(results) == ["conflict", "ok"]
    assert collision.read_bytes() in (b"A" * 16, b"B" * 16)

    assert sorted(path.name for path in shared.iterdir()) == [
        "collision.txt",
        "shared.txt",
    ]
    assert not list(shared.rglob(".hermes-*"))
    assert not list(shared.rglob("*.lock"))
    assert not (shared / "ygg.key").exists()
    assert not (shared / "allowlist.json").exists()
    assert not (shared / STATE_OWNER_MARKER).exists()
    assert list(lock_dir.glob("*.lock"))
