"""Sidecar supervisor argv, readiness, restart, and ticket tests."""

from __future__ import annotations

import asyncio
import json
import os
import stat
import subprocess
import sys
import time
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


async def test_marker_records_scope_and_is_removed_on_stop(tmp_path, stub):
    config = make_config(tmp_path, stub)
    manager = sidecar_manager.SidecarManager(
        config, backoff_initial=0.01, ready_delay=0.02
    )

    await manager.start()
    try:
        marker = tmp_path / "yggstack.managed.json"
        assert marker.is_file()
        assert stat.S_IMODE(marker.stat().st_mode) == 0o600
        payload = json.loads(marker.read_text(encoding="utf-8"))
        assert payload["scope"] == manager.scope_token
        assert payload["pid"] == manager._proc.pid
        assert payload["binary"] == str(stub.resolve())
        assert payload["config"] == str(config.conf_path.resolve())
    finally:
        await manager.stop()

    assert not (tmp_path / "yggstack.managed.json").exists()


async def test_previous_child_is_replaced_and_state_is_preserved(tmp_path, stub):
    config = make_config(tmp_path, stub)
    key = tmp_path / "ygg.key"
    key.write_text("ab" * 64 + "\n", encoding="utf-8")
    key.chmod(0o600)
    previous = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(60)"]
    )
    try:
        start_time = sidecar_manager._process_start_time(previous.pid)
        if start_time is None:
            pytest.skip("process start time is unavailable on this host")
        manager = sidecar_manager.SidecarManager(
            config, backoff_initial=0.01, ready_delay=0.02
        )
        marker = tmp_path / "yggstack.managed.json"
        marker.write_text(
            json.dumps(
                {
                    "pid": previous.pid,
                    "start_time": start_time,
                    "binary": str(stub.resolve()),
                    "config": str(config.conf_path.resolve()),
                    "scope": manager.scope_token,
                }
            ),
            encoding="utf-8",
        )
        marker.chmod(0o600)

        await manager.start()
        try:
            assert previous.wait(timeout=5) is not None
            assert manager.status == "ready"
            assert manager._proc is not None
            new_payload = json.loads(marker.read_text(encoding="utf-8"))
            assert new_payload["pid"] == manager._proc.pid
            assert new_payload["pid"] != previous.pid
            assert new_payload["scope"] == manager.scope_token
            assert key.read_text(encoding="utf-8") == "ab" * 64 + "\n"
        finally:
            await manager.stop()
        assert not marker.exists()
    finally:
        if previous.poll() is None:
            previous.kill()
            previous.wait(timeout=5)


async def test_invalid_stale_marker_does_not_signal_unrelated_process(
    tmp_path, stub
):
    config = make_config(tmp_path, stub)
    unrelated = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(60)"]
    )
    try:
        start_time = sidecar_manager._process_start_time(unrelated.pid)
        if start_time is None:
            pytest.skip("process start time is unavailable on this host")
        manager = sidecar_manager.SidecarManager(
            config, backoff_initial=0.01, ready_delay=0.02
        )
        marker = tmp_path / "yggstack.managed.json"
        marker.write_text(
            json.dumps(
                {
                    "pid": unrelated.pid,
                    "start_time": start_time + 1000,
                    "scope": manager.scope_token,
                }
            ),
            encoding="utf-8",
        )
        marker.chmod(0o600)

        await manager.start()
        try:
            assert unrelated.poll() is None
            assert manager.status == "ready"
            payload = json.loads(marker.read_text(encoding="utf-8"))
            assert payload["pid"] == manager._proc.pid
        finally:
            await manager.stop()

        marker.write_text("{not json", encoding="utf-8")
        marker.chmod(0o600)
        await manager.start()
        try:
            assert unrelated.poll() is None
            assert manager.status == "ready"
            assert json.loads(marker.read_text(encoding="utf-8"))["scope"] == (
                manager.scope_token
            )
        finally:
            await manager.stop()
    finally:
        if unrelated.poll() is None:
            unrelated.kill()
            unrelated.wait(timeout=5)


async def test_foreign_scope_marker_fails_closed(tmp_path, stub):
    config = make_config(tmp_path, stub)
    owner = sidecar_manager.SidecarManager(
        config,
        backoff_initial=0.01,
        ready_delay=0.02,
        scope_token="profile-a",
    )
    intruder = sidecar_manager.SidecarManager(
        config,
        backoff_initial=0.01,
        ready_delay=0.02,
        scope_token="profile-b",
    )
    marker = tmp_path / "yggstack.managed.json"
    try:
        await owner.start()
        owner_pid = owner._proc.pid
        original_marker = marker.read_text(encoding="utf-8")

        with pytest.raises(SidecarUnavailable, match="ownership conflict"):
            await intruder.start()

        assert intruder.status == "unavailable"
        assert "ownership conflict" in (intruder.last_error or "")
        assert owner.status == "ready"
        assert owner._proc is not None
        assert owner._proc.pid == owner_pid
        assert owner._proc.returncode is None
        assert marker.read_text(encoding="utf-8") == original_marker

        await intruder.stop()
        assert owner.status == "ready"
        assert owner._proc is not None
        assert owner._proc.pid == owner_pid
        assert marker.read_text(encoding="utf-8") == original_marker
    finally:
        await intruder.stop()
        await owner.stop()


async def test_cross_profile_sidecars_are_isolated(tmp_path, stub):
    state_a = tmp_path / "state-a"
    state_b = tmp_path / "state-b"
    manager_a = sidecar_manager.SidecarManager(
        make_config(tmp_path, stub, state_dir=state_a),
        backoff_initial=0.01,
        ready_delay=0.02,
        scope_token="profile-a",
    )
    manager_b = sidecar_manager.SidecarManager(
        make_config(tmp_path, stub, state_dir=state_b),
        backoff_initial=0.01,
        ready_delay=0.02,
        scope_token="profile-b",
    )
    try:
        await manager_a.start()
        await manager_b.start()
        marker_a = state_a / "yggstack.managed.json"
        marker_b = state_b / "yggstack.managed.json"
        assert json.loads(marker_a.read_text())["scope"] == "profile-a"
        assert json.loads(marker_b.read_text())["scope"] == "profile-b"
        assert manager_a._proc.pid != manager_b._proc.pid

        await manager_a.stop()
        assert manager_b.status == "ready"
        assert manager_b._proc is not None
        assert manager_b._proc.returncode is None
        assert not marker_a.exists()
        assert marker_b.exists()
    finally:
        await manager_a.stop()
        await manager_b.stop()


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
