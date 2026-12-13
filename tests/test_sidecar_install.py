"""Pinned sidecar download and verification tests."""

from __future__ import annotations

import contextlib
import hashlib
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from sidecar import install
from sidecar.errors import SidecarUnavailable
from transport import ChannelConfig

PAYLOAD = b"#!/bin/sh\necho stub\n"


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(len(PAYLOAD)))
        self.end_headers()
        self.wfile.write(PAYLOAD)

    def log_message(self, *args):
        pass


@contextlib.contextmanager
def asset_server():
    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def use_stub(monkeypatch, base: str, digest: str) -> install.Asset:
    asset = install.Asset("yggstack-stub", digest)
    monkeypatch.setattr(install, "ASSETS", {("linux", "x86_64"): asset})
    monkeypatch.setattr(install, "RELEASE_BASE", base)
    return asset


def config_for(path: Path) -> ChannelConfig:
    path.mkdir(mode=0o700, exist_ok=True)
    return ChannelConfig(state_dir=path)


def test_matching_digest_is_stored_owner_only(tmp_path, monkeypatch):
    digest = hashlib.sha256(PAYLOAD).hexdigest()
    with asset_server() as base:
        use_stub(monkeypatch, base, digest)
        binary, source = install.ensure_binary(
            config_for(tmp_path / "state"), platform_name="linux", machine="x86_64"
        )

    assert source == "download"
    assert binary.read_bytes() == PAYLOAD
    assert binary.stat().st_mode & 0o777 == 0o700


def test_mismatching_digest_is_refused(tmp_path, monkeypatch):
    with asset_server() as base:
        use_stub(monkeypatch, base, "00" * 32)
        with pytest.raises(SidecarUnavailable, match="checksum mismatch"):
            install.ensure_binary(
                config_for(tmp_path / "state"),
                platform_name="linux",
                machine="x86_64",
            )

    destination = tmp_path / "state" / "yggstack" / "yggstack-stub"
    assert not destination.exists()


def test_existing_verified_binary_needs_no_download(tmp_path, monkeypatch):
    digest = hashlib.sha256(PAYLOAD).hexdigest()
    config = config_for(tmp_path / "state")
    destination = config.state_dir / "yggstack" / "yggstack-stub"
    destination.parent.mkdir(parents=True)
    destination.write_bytes(PAYLOAD)
    monkeypatch.setattr(install, "ASSETS", {("linux", "x86_64"): install.Asset("yggstack-stub", digest)})

    def forbidden_opener(*args, **kwargs):
        raise AssertionError("the downloader must not run")

    binary, source = install.ensure_binary(
        config,
        platform_name="linux",
        machine="x86_64",
        opener=forbidden_opener,
    )

    assert source == "installed"
    assert binary == destination


def test_tampered_existing_binary_is_downloaded_again(tmp_path, monkeypatch):
    digest = hashlib.sha256(PAYLOAD).hexdigest()
    config = config_for(tmp_path / "state")
    destination = config.state_dir / "yggstack" / "yggstack-stub"
    destination.parent.mkdir(parents=True)
    destination.write_bytes(b"tampered")
    with asset_server() as base:
        use_stub(monkeypatch, base, digest)
        binary, source = install.ensure_binary(
            config, platform_name="linux", machine="x86_64"
        )

    assert source == "download"
    assert binary.read_bytes() == PAYLOAD


def test_local_override_skips_the_download(tmp_path, monkeypatch):
    override = tmp_path / "yggstack"
    override.write_bytes(PAYLOAD)
    os.chmod(override, 0o700)
    monkeypatch.setattr(install, "ASSETS", {})
    config = ChannelConfig(state_dir=tmp_path, bin_path=override)

    binary, source = install.ensure_binary(config)

    assert binary == override
    assert source == "override"


def test_missing_override_is_unavailable(tmp_path):
    config = ChannelConfig(state_dir=tmp_path, bin_path=tmp_path / "missing")

    with pytest.raises(SidecarUnavailable, match="HERMES_YGG_BIN"):
        install.ensure_binary(config)


def test_unsupported_platform_is_unavailable(tmp_path, monkeypatch):
    monkeypatch.setattr(install, "ASSETS", {})

    with pytest.raises(SidecarUnavailable, match="no pinned yggstack asset"):
        install.ensure_binary(
            ChannelConfig(state_dir=tmp_path), platform_name="plan9", machine="vax"
        )


def test_pin_table_version_and_digests_are_recorded():
    assert install.YGGSTACK_VERSION == "1.0.7"
    assert install.ASSETS
    for asset in install.ASSETS.values():
        assert len(asset.sha256) == 64
        expected = f"{install.RELEASE_BASE}/v{install.plugin_version()}/{asset.name}"
        assert asset.url == expected


def test_second_ensure_binary_trusts_the_install_stamp(tmp_path, monkeypatch):
    digest = hashlib.sha256(PAYLOAD).hexdigest()
    config = config_for(tmp_path / "state")
    with asset_server() as base:
        use_stub(monkeypatch, base, digest)
        first, source = install.ensure_binary(
            config, platform_name="linux", machine="x86_64"
        )
    assert source == "download"

    def forbidden_hash(*args, **kwargs):
        raise AssertionError("the asset body must not be re-read")

    monkeypatch.setattr(install, "sha256_file", forbidden_hash)
    second, source = install.ensure_binary(
        config, platform_name="linux", machine="x86_64"
    )

    assert source == "installed"
    assert second == first
