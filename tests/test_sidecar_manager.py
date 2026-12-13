"""Sidecar supervisor argv, readiness, restart, and ticket tests."""

from __future__ import annotations

import asyncio
import os
from pathlib import Path

import pytest

from sidecar import manager as sidecar_manager
from sidecar.errors import SidecarUnavailable
from transport import ChannelConfig

ADDRESS = "200:1234:5678:9abc::1"
PUBLIC_KEY = "cd" * 32

STUB = """#!/usr/bin/env python3
import json, os, sys, time
argv = sys.argv[1:]
if "-genconf" in argv:
    print(json.dumps({"PrivateKey": "%s", "Peers": [], "AdminListen": "none"}))
    sys.exit(0)
if "-address" in argv:
    print("%s")
    sys.exit(0)
if "-publickey" in argv:
    print("%s")
    sys.exit(0)
counter = os.environ.get("YGG_STUB_COUNTER")
if counter:
    runs = 0
    if os.path.exists(counter):
        with open(counter) as handle:
            runs = int(handle.read() or "0")
    with open(counter, "w") as handle:
        handle.write(str(runs + 1))
crash = os.environ.get("YGG_STUB_CRASH_ONCE")
if crash and not os.path.exists(crash):
    with open(crash, "w") as handle:
        handle.write("crashed")
    time.sleep(0.05)
    sys.exit(3)
time.sleep(30)
""" % ("ab" * 64, ADDRESS, PUBLIC_KEY)


def stub_binary(path: Path) -> Path:
    path.write_text(STUB, encoding="utf-8")
    os.chmod(path, 0o755)
    return path


async def wait_for(predicate, timeout: float = 3.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition was not met before the timeout")


@pytest.fixture
def stub(tmp_path, monkeypatch):
    monkeypatch.setenv("YGG_STUB_COUNTER", str(tmp_path / "runs"))
    return stub_binary(tmp_path / "yggstack-stub")


def make_config(tmp_path, stub: Path, **overrides) -> ChannelConfig:
    values = {
        "state_dir": tmp_path,
        "bin_path": stub,
        "public_port": 4242,
        "local_port": 4243,
    }
    values.update(overrides)
    return ChannelConfig(**values)


async def test_start_argv_readiness_and_ticket(tmp_path, stub):
    config = make_config(tmp_path, stub)
    manager = sidecar_manager.SidecarManager(
        config, backoff_initial=0.01, ready_delay=0.02
    )

    await manager.start()
    try:
        assert manager.status == "ready"
        assert manager.address == ADDRESS
        assert manager.public_key == PUBLIC_KEY
        assert manager.ticket == f"ygg://[{ADDRESS}]:4242?key={PUBLIC_KEY}"
        assert manager.argv == [
            str(stub),
            "-useconffile",
            str(config.conf_path),
            "-remote-tcp",
            "4242:127.0.0.1:4243",
        ]
        assert "-autoconf" not in manager.argv
        assert manager.info()["peers"] == len(manager.peers)
    finally:
        await manager.stop()


async def test_ticket_is_stable_across_restarts(tmp_path, stub):
    config = make_config(tmp_path, stub)
    manager = sidecar_manager.SidecarManager(
        config, backoff_initial=0.01, ready_delay=0.02
    )

    await manager.start()
    first = manager.ticket
    await manager.stop()
    await manager.start()
    second = manager.ticket
    await manager.stop()

    assert first == second == f"ygg://[{ADDRESS}]:4242?key={PUBLIC_KEY}"


async def test_missing_binary_is_unavailable(tmp_path):
    config = make_config(tmp_path, tmp_path / "missing")
    manager = sidecar_manager.SidecarManager(config)

    with pytest.raises(SidecarUnavailable, match="HERMES_YGG_BIN"):
        await manager.start()

    assert manager.status == "unavailable"
    assert "HERMES_YGG_BIN" in (manager.last_error or "")
    assert manager.ticket is None


async def test_crash_restarts_with_backoff_and_reports_the_exit(
    tmp_path, stub, monkeypatch
):
    monkeypatch.setenv("YGG_STUB_CRASH_ONCE", str(tmp_path / "crash.flag"))
    config = make_config(tmp_path, stub)
    manager = sidecar_manager.SidecarManager(
        config, backoff_initial=0.3, ready_delay=0.02
    )

    await manager.start()
    try:
        await wait_for(lambda: manager.status == "starting")
        assert "exited with code 3" in (manager.last_error or "")
        await wait_for(lambda: (tmp_path / "runs").read_text() == "2", timeout=5)
        await wait_for(lambda: manager.status == "ready")
    finally:
        await manager.stop()

    assert manager.status == "stopped"


async def test_stop_is_idempotent_and_clears_the_ticket(tmp_path, stub):
    config = make_config(tmp_path, stub)
    manager = sidecar_manager.SidecarManager(
        config, backoff_initial=0.01, ready_delay=0.02
    )

    await manager.start()
    assert manager.ticket is not None
    await manager.stop()
    await manager.stop()

    assert manager.status == "stopped"
    assert manager.ticket is None
    assert manager.info()["status"] == "stopped"


async def test_failed_restart_attempt_is_retried(tmp_path, stub):
    config = make_config(tmp_path, stub)
    calls = {"count": 0}

    def resolver(config):
        calls["count"] += 1
        if calls["count"] == 2:
            raise SidecarUnavailable("simulated provisioning failure")
        return stub, "override"

    manager = sidecar_manager.SidecarManager(
        config,
        backoff_initial=0.02,
        backoff_max=0.05,
        ready_delay=0.02,
        binary_resolver=resolver,
    )

    await manager.start()
    try:
        manager._proc.terminate()
        await wait_for(lambda: calls["count"] >= 3, timeout=5)
        await wait_for(lambda: manager.status == "ready", timeout=5)
    finally:
        await manager.stop()

    assert manager.status == "stopped"


async def test_flapping_restarts_back_off_to_the_cap(tmp_path, stub):
    config = make_config(tmp_path, stub)
    calls = {"count": 0}
    fail_until = 5

    def resolver(config):
        calls["count"] += 1
        if 2 <= calls["count"] < fail_until:
            raise SidecarUnavailable("simulated provisioning failure")
        return stub, "override"

    manager = sidecar_manager.SidecarManager(
        config,
        backoff_initial=0.02,
        backoff_max=0.05,
        ready_delay=0.02,
        binary_resolver=resolver,
    )

    await manager.start()
    try:
        manager._proc.terminate()
        await wait_for(lambda: calls["count"] >= fail_until, timeout=10)
        await wait_for(lambda: manager.status == "ready", timeout=5)
        assert manager._backoff == manager._backoff_max
    finally:
        await manager.stop()

    assert manager.status == "stopped"


IDENTITY_STUB = '''#!/usr/bin/env python3
import json, os, sys, time
argv = sys.argv[1:]
counter = os.environ.get("YGG_STUB_COUNTER")
if "-genconf" in argv:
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
'''


async def test_stop_forgets_the_cached_identity_after_key_regeneration(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("YGG_STUB_COUNTER", str(tmp_path / "genconf-runs"))
    stub = tmp_path / "yggstack-identity"
    stub.write_text(IDENTITY_STUB, encoding="utf-8")
    os.chmod(stub, 0o755)
    config = make_config(tmp_path, stub)
    manager = sidecar_manager.SidecarManager(
        config, backoff_initial=0.01, backoff_max=0.05, ready_delay=0.02
    )

    await manager.start()
    first = (manager.address, manager.public_key)
    await manager.stop()

    (tmp_path / "ygg.key").unlink()
    await manager.start()
    try:
        second = (manager.address, manager.public_key)
    finally:
        await manager.stop()

    assert second != first
    assert second[0] != first[0]
    assert second[1] != first[1]
