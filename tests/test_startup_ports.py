"""Startup ordering, ephemeral loopback ports, and explicit-port diagnostics."""

from __future__ import annotations

import socket
from pathlib import Path
from typing import Any

import pytest

import gateway_adapter
import transport
from fakes import FakeManager
from helpers import free_port

IDENTITY_STUB = """#!/usr/bin/env python3
import json, os, sys, time
argv = sys.argv[1:]
if "-genconf" in argv:
    print(json.dumps({"PrivateKey": "ab" * 64,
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


class CapturingManager(FakeManager):
    def __init__(self, config: Any) -> None:
        super().__init__()
        self.config = config


def _service(tmp_path: Path, config: transport.ChannelConfig, factory: Any):
    allowlist = transport.Allowlist(
        config.state_dir / "allowlist.json", env_reader=lambda: ""
    )
    return gateway_adapter.ChannelService(
        config=config,
        allowlist=allowlist,
        manager_factory=factory,
    )


async def test_two_instances_get_distinct_loopback_ports(tmp_path: Path) -> None:
    managers: list[CapturingManager] = []
    services = []
    for name in ("a", "b"):
        state = tmp_path / name
        state.mkdir()
        config = transport.ChannelConfig(
            state_dir=state, local_port=0, turn_timeout=5.0
        )

        def factory(cfg: transport.ChannelConfig) -> CapturingManager:
            manager = CapturingManager(cfg)
            managers.append(manager)
            return manager

        services.append(_service(tmp_path, config, factory))
    servers = []
    try:
        for service in services:
            servers.append(await service.start())

        assert servers[0].port > 0
        assert servers[1].port > 0
        assert servers[0].port != servers[1].port
        assert managers[0].config.local_port == servers[0].port
        assert managers[1].config.local_port == servers[1].port
        assert servers[0].config.local_port == 0
        assert servers[1].config.local_port == 0
    finally:
        for service in services:
            await service.stop()


async def test_explicit_local_port_is_honored(tmp_path: Path) -> None:
    port = free_port()
    config = transport.ChannelConfig(
        state_dir=tmp_path, local_port=port, turn_timeout=5.0
    )
    managers: list[CapturingManager] = []

    def factory(cfg: transport.ChannelConfig) -> CapturingManager:
        manager = CapturingManager(cfg)
        managers.append(manager)
        return manager

    service = _service(tmp_path, config, factory)
    try:
        server = await service.start()
        assert server.port == port
        assert managers[0].config.local_port == port
    finally:
        await service.stop()


async def test_occupied_explicit_local_port_fails_clearly(tmp_path: Path) -> None:
    blocker = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    blocker.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    blocker.bind(("127.0.0.1", 0))
    blocker.listen()
    port = blocker.getsockname()[1]
    config = transport.ChannelConfig(
        state_dir=tmp_path, local_port=port, turn_timeout=5.0
    )
    created = []

    def factory(cfg: transport.ChannelConfig) -> CapturingManager:
        created.append(cfg)
        return CapturingManager(cfg)

    service = _service(tmp_path, config, factory)
    try:
        with pytest.raises(transport.ConfigError) as exc:
            await service.start()
        message = str(exc.value)
        assert "HERMES_YGG_LOCAL_PORT" in message
        assert str(port) in message
        assert created == []
        assert service.server is None
    finally:
        await service.stop()
        blocker.close()


async def test_sidecar_maps_public_port_to_the_actual_bound_port(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    stub = tmp_path / "yggstack-stub"
    stub.write_text(IDENTITY_STUB, encoding="utf-8")
    stub.chmod(0o755)
    config = transport.ChannelConfig(
        state_dir=tmp_path / "state",
        bin_path=stub,
        local_port=0,
        public_port=4242,
        turn_timeout=5.0,
    )
    allowlist = transport.Allowlist(
        config.state_dir / "allowlist.json", env_reader=lambda: ""
    )
    service = gateway_adapter.ChannelService(config=config, allowlist=allowlist)
    try:
        server = await service.start()
        try:
            assert server.port > 0
            assert service.manager is not None
            assert service.manager.status == "ready"
            assert service.manager.argv is not None
            assert (
                f"4242:127.0.0.1:{server.port}" in service.manager.argv
            )
        finally:
            await service.stop()
    finally:
        gateway_adapter.ChannelService.reset_for_tests()
