"""Operator command behavior tests."""

from __future__ import annotations

import os

import gateway_adapter
import transport
from fakes import FakeManager

KEY = "ab" * 32
OTHER = "cd" * 32


def make_service(tmp_path, *, manager=None, env_key: str = ""):
    config = transport.ChannelConfig(state_dir=tmp_path, local_port=4242)
    allowlist = transport.Allowlist(
        tmp_path / "allowlist.json", env_reader=lambda: env_key
    )
    return gateway_adapter.ChannelService(
        config=config,
        allowlist=allowlist,
        manager_factory=lambda cfg: manager or FakeManager(),
    )


def test_info_reports_readiness(tmp_path):
    service = make_service(tmp_path)
    manager = FakeManager()
    service.manager = manager
    manager.status = "ready"

    text = gateway_adapter.format_info(service)

    assert "status: ready" in text
    assert "200:1::1" in text
    assert "4242" in text
    assert "ygg://[200:1::1]:4242?key=" + KEY in text
    assert "peers: 3" in text
    assert "allowlist entries: 0" in text


def test_info_for_unavailable_sidecar_names_the_failure(tmp_path):
    service = make_service(tmp_path)
    manager = FakeManager()
    manager.status = "unavailable"
    service.manager = manager

    text = gateway_adapter.format_info(service)

    assert "status: unavailable" in text
    assert "ticket: unavailable" in text
    assert "last error: not started" in text
    assert "hint:" in text
    assert "a" * 128 not in text


async def test_allow_and_revoke_round_trip(tmp_path):
    service = make_service(tmp_path)

    allowed = await gateway_adapter.handle_allow(service, KEY)
    assert allowed == f"allowlisted: {KEY}"
    assert service.allowlist.check(KEY)

    revoked = await gateway_adapter.handle_revoke(service, KEY)
    assert revoked == f"revoked: {KEY}"
    assert not service.allowlist.check(KEY)


async def test_revoke_keeps_an_environment_entry(tmp_path):
    service = make_service(tmp_path, env_key=KEY)

    text = await gateway_adapter.handle_revoke(service, KEY)

    assert text.startswith("still authorized:")
    assert transport.Allowlist.ENV_VAR in text
    assert service.allowlist.check(KEY)


async def test_invalid_arguments_return_usage(tmp_path):
    service = make_service(tmp_path)

    assert (await gateway_adapter.handle_allow(service, "")).startswith("usage:")
    assert (await gateway_adapter.handle_allow(service, f"{KEY} {OTHER}")).startswith(
        "usage:"
    )
    assert (await gateway_adapter.handle_revoke(service, "")).startswith("usage:")
    assert (
        await gateway_adapter.handle_revoke(service, f"{KEY} {OTHER}")
    ).startswith("usage:")


async def test_malformed_key_is_refused_without_changing_the_allowlist(tmp_path):
    service = make_service(tmp_path)

    text = await gateway_adapter.handle_allow(service, "not-a-key")

    assert text.startswith("invalid public key:")
    assert service.allowlist.entries() == frozenset()
    assert not (tmp_path / "allowlist.json").exists()


async def test_unsafe_allowlist_file_is_not_rewritten(tmp_path):
    path = tmp_path / "allowlist.json"
    path.write_text('{"allowed_public_keys": []}\n', encoding="utf-8")
    os.chmod(path, 0o666)
    service = make_service(tmp_path)

    text = await gateway_adapter.handle_allow(service, KEY)

    assert text.startswith("could not update allowlist:")
    assert path.read_text() == '{"allowed_public_keys": []}\n'


async def test_invalid_configuration_is_reported_by_commands(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_YGG_PORT", "0")
    service = gateway_adapter.ChannelService()

    text = await gateway_adapter.handle_allow(service, KEY)

    assert text.startswith("configuration error:")
    assert "HERMES_YGG_PORT" in text
