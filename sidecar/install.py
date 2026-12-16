"""Pinned ``yggstack`` release assets and verified downloader."""

from __future__ import annotations

import json
import os
import platform
import re
import sys
import tempfile
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Optional

try:
    from ..transport import ChannelConfig
except ImportError:
    import transport

    ChannelConfig = transport.ChannelConfig

try:
    from ..hashing import sha256_file
except ImportError:
    from hashing import sha256_file
from hermes_channel_common.state import PrivateStateError, ensure_private_path
from .errors import SidecarUnavailable
# Newest published upstream yggstack release. The plugin re-publishes these
# assets on its own ``v<plugin version>`` release (the version in plugin.yaml,
# the same convention as the sibling iroh-channel plugin); digests are the
# upstream GitHub release digests recorded on 2026-12-07.
YGGSTACK_VERSION = "1.0.7"
RELEASE_REPO = "Dima-Migunov/hermes-ygg-channel"
RELEASE_BASE = f"https://github.com/{RELEASE_REPO}/releases/download"
PLUGIN_VERSION_PATTERN = re.compile(r"(?m)^version\s*:\s*([^\s#]+)\s*$")
CHUNK = 64 * 1024


def plugin_version() -> str:
    """The plugin version from plugin.yaml, used as the release tag."""
    manifest = Path(__file__).resolve().parent.parent / "plugin.yaml"
    try:
        text = manifest.read_text(encoding="utf-8")
    except OSError as exc:
        raise SidecarUnavailable("plugin version unavailable") from exc
    match = PLUGIN_VERSION_PATTERN.search(text)
    if not match:
        raise SidecarUnavailable("plugin version unavailable")
    return match.group(1)


@dataclass(frozen=True)
class Asset:
    name: str
    sha256: str

    @property
    def url(self) -> str:
        return f"{RELEASE_BASE}/v{plugin_version()}/{self.name}"


ASSETS: dict[tuple[str, str], Asset] = {
    ("linux", "x86_64"): Asset(
        "yggstack-linux-amd64-static",
        "148bcd928b70ad383e08081f341d7cb1e54d4c5dc444804b79d794a30d7c6555",
    ),
    ("linux", "aarch64"): Asset(
        "yggstack-linux-arm64-static",
        "75513a28938a10cf77afa95f1f86d9f460cc9d3238ca0e37bbae142322f4b448",
    ),
    ("darwin", "x86_64"): Asset(
        "yggstack-darwin-amd64",
        "1a26e9494a998e2ab0cd018dd4a7d5a74c9a000dfd0791fab7984c6f61674bfb",
    ),
    ("darwin", "arm64"): Asset(
        "yggstack-darwin-arm64",
        "7d6a41ff251fc5544d32fa9e755ae86539f92cb9649b19aa5d30dbe682a9819d",
    ),
    ("win32", "x86_64"): Asset(
        "yggstack-windows-amd64.exe",
        "d8ce4603be03c91016880ea45eb2ece95087b6ff86695521a946c782679cd1c7",
    ),
}

_MACHINE_ALIASES = {
    "amd64": "x86_64",
    "x64": "x86_64",
    "arm64": "arm64",
    "aarch64": "aarch64",
    "armv8": "aarch64",
}


def _platform_key(
    platform_name: Optional[str], machine: Optional[str]
) -> tuple[str, str]:
    current = platform_name if platform_name is not None else sys.platform
    current = "win32" if current.startswith("win") else ("darwin" if current.startswith("darwin") else current)
    arch = (machine if machine is not None else platform.machine()).lower()
    arch = _MACHINE_ALIASES.get(arch, arch)
    if current == "linux" and arch == "arm64":
        arch = "aarch64"
    elif current == "darwin" and arch == "aarch64":
        arch = "arm64"
    return current, arch


def asset_for(
    platform_name: Optional[str] = None, machine: Optional[str] = None
) -> Optional[Asset]:
    return ASSETS.get(_platform_key(platform_name, machine))


def _stamp_path(destination: Path) -> Path:
    return destination.with_name(destination.name + ".stamp")


def _read_stamp(destination: Path) -> Optional[dict]:
    try:
        stamp = json.loads(_stamp_path(destination).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return stamp if isinstance(stamp, dict) else None


def _write_stamp(destination: Path, digest: str) -> None:
    info = destination.stat()
    payload = {
        "sha256": digest,
        "size": info.st_size,
        "mtime_ns": info.st_mtime_ns,
    }
    try:
        _stamp_path(destination).write_text(json.dumps(payload), encoding="utf-8")
    except OSError:
        pass


def _trusted_install(destination: Path, digest: str) -> bool:
    """True when the recorded install stamp matches the file's cheap metadata."""
    stamp = _read_stamp(destination)
    if stamp is None or stamp.get("sha256") != digest:
        return False
    try:
        info = destination.stat()
    except OSError:
        return False
    return (
        stamp.get("size") == info.st_size
        and stamp.get("mtime_ns") == info.st_mtime_ns
    )


def _download(
    url: str, expected: str, destination: Path, opener: Callable[..., Any]
) -> Path:
    destination.parent.mkdir(parents=True, exist_ok=True)
    os.chmod(destination.parent, 0o700)
    fd, temp_name = tempfile.mkstemp(
        dir=str(destination.parent), prefix=".yggstack.", suffix=".tmp"
    )
    temp = Path(temp_name)
    try:
        os.fchmod(fd, 0o700)
        with opener(url, timeout=60) as response:
            with os.fdopen(fd, "wb") as handle:
                fd = -1
                while True:
                    chunk = response.read(CHUNK)
                    if not chunk:
                        break
                    handle.write(chunk)
                handle.flush()
                os.fsync(handle.fileno())
        if sha256_file(temp) != expected:
            raise SidecarUnavailable("download checksum mismatch")
        os.replace(temp, destination)
    except BaseException:
        if fd >= 0:
            try:
                os.close(fd)
            except OSError:
                pass
        try:
            temp.unlink()
        except OSError:
            pass
        raise
    return destination


def ensure_binary(
    config: ChannelConfig,
    *,
    platform_name: Optional[str] = None,
    machine: Optional[str] = None,
    opener: Optional[Callable[..., Any]] = None,
) -> tuple[Path, str]:
    """Return a verified sidecar binary path and how it was obtained."""
    if config.bin_path is not None:
        path = config.bin_path
        if not path.is_file():
            raise SidecarUnavailable(f"HERMES_YGG_BIN {path} is not a file")
        if not os.access(path, os.X_OK):
            raise SidecarUnavailable(f"HERMES_YGG_BIN {path} is not executable")
        return path, "override"

    asset = asset_for(platform_name, machine)
    if asset is None:
        current = _platform_key(platform_name, machine)
        raise SidecarUnavailable(
            f"no pinned yggstack asset for {current[0]}/{current[1]}"
        )
    destination = config.state_dir / "yggstack" / asset.name
    try:
        ensure_private_path(destination.parent, recursive=True)
    except PrivateStateError as exc:
        raise SidecarUnavailable("sidecar state is not private") from None
    if destination.is_file() and (
        _trusted_install(destination, asset.sha256)
        or sha256_file(destination) == asset.sha256
    ):
        os.chmod(destination, 0o700)
        _write_stamp(destination, asset.sha256)
        return destination, "installed"

    downloader = opener or urllib.request.urlopen
    _download(asset.url, asset.sha256, destination, downloader)
    _write_stamp(destination, asset.sha256)
    return destination, "download"
