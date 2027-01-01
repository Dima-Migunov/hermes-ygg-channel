"""Operator configuration loading and validation tests."""

from __future__ import annotations

from pathlib import Path

import pytest

import transport
from sidecar.config import prepare
from sidecar.errors import SidecarError, SidecarUnavailable
from sidecar.install import ensure_binary


def test_defaults_are_the_documented_values(clean_env, tmp_path):
    clean_env.setenv("HERMES_HOME", str(tmp_path / "hermes-home"))
    config = transport.load_config()

    assert config.public_port == 4242
    assert config.local_port == 0
    assert config.peers == ()
    assert config.bin_path is None
    assert config.max_connections == 64
    assert config.max_prompts_per_client == 2
    assert config.max_prompts_per_minute == 30
    assert config.max_response_bytes == 4194304
    assert config.turn_timeout == 600.0
    plugin_dir = Path(transport.__file__).resolve().parent
    assert config.state_dir == (
        tmp_path / "hermes-home" / "plugin-state" / plugin_dir.name
    )
    assert not config.state_dir.is_relative_to(plugin_dir)


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("HERMES_YGG_PORT", "0"),
        ("HERMES_YGG_LOCAL_PORT", "70000"),
        ("HERMES_YGG_PEERS", "not-a-peer"),
        ("HERMES_YGG_MAX_CONNECTIONS", "0"),
        ("HERMES_YGG_MAX_PROMPTS_PER_CLIENT", "0"),
        ("HERMES_YGG_MAX_PROMPTS_PER_MINUTE", "0"),
        ("HERMES_YGG_MAX_RESPONSE_BYTES", "0"),
        ("HERMES_YGG_TURN_TIMEOUT", "0"),
    ],
)
def test_invalid_configured_values_fail_startup_with_the_setting_name(
    name, value
):
    with pytest.raises(transport.ConfigError) as excinfo:
        transport.load_config({name: value})

    message = str(excinfo.value)
    assert name in message
    if name != "HERMES_YGG_TURN_TIMEOUT":
        assert value not in message.replace(name, "")


def test_invalid_allowlist_entries_are_skipped_not_fatal(tmp_path):
    config = transport.load_config(
        {"HERMES_YGG_ALLOWLIST": "not-a-key " + "ab" * 32}
    )
    allowlist = transport.Allowlist(
        tmp_path / "allowlist.json",
        env_reader=lambda: "not-a-key " + "ab" * 32,
    )

    assert config.allowlist_path.name == "allowlist.json"
    assert allowlist.entries() == frozenset({"ab" * 32})


def test_missing_binary_fails_at_startup_with_the_setting_name(tmp_path):
    config = transport.load_config(
        {
            "HERMES_YGG_BIN": str(tmp_path / "missing"),
            "HERMES_YGG_STATE_DIR": str(tmp_path),
        }
    )

    with pytest.raises(SidecarUnavailable) as excinfo:
        ensure_binary(config)

    assert "HERMES_YGG_BIN" in str(excinfo.value)


def test_repair_state_permissions_repairs_installed_state(tmp_path, monkeypatch):
    state = tmp_path / "state"
    binary_dir = state / "yggstack"
    binary_dir.mkdir(parents=True)
    state.chmod(0o775)
    binary_dir.chmod(0o775)
    (state / "ygg.key").write_text("a" * 128, encoding="utf-8")
    (state / "ygg.conf").write_text("{}", encoding="utf-8")
    (state / "allowlist.json").write_text("{}", encoding="utf-8")
    binary = binary_dir / "yggstack-linux-amd64-static"
    binary.write_text("#!/bin/sh\n", encoding="utf-8")
    for path in (
        state / "ygg.key",
        state / "ygg.conf",
        state / "allowlist.json",
    ):
        path.chmod(0o644)
    binary.chmod(0o755)

    config = transport.ChannelConfig(state_dir=state)
    transport.repair_state_permissions(config)

    assert state.stat().st_mode & 0o777 == 0o700
    assert binary_dir.stat().st_mode & 0o777 == 0o700
    assert (state / "ygg.key").stat().st_mode & 0o777 == 0o600
    assert (state / "ygg.conf").stat().st_mode & 0o777 == 0o600
    assert (state / "allowlist.json").stat().st_mode & 0o777 == 0o600
    assert binary.stat().st_mode & 0o777 == 0o700


def test_unusable_state_directory_fails_at_startup(tmp_path, monkeypatch):
    state_file = tmp_path / "state-file"
    state_file.write_text("not a directory")
    config = transport.load_config({"HERMES_YGG_STATE_DIR": str(state_file)})
    stub = tmp_path / "yggstack"
    stub.write_text("#!/bin/sh\nexit 0\n")
    stub.chmod(0o700)

    with pytest.raises(SidecarError) as excinfo:
        prepare(stub, config)

    assert str(state_file) in str(excinfo.value)
