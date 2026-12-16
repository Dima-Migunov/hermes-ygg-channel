"""Persistent sidecar identity, generated config, and peer bootstrap."""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path
try:
    from ..transport import (
        PRIVATE_KEY_RE,
        ChannelConfig,
        ConfigError,
        parse_peers,
        read_safe_bytes,
        repair_state_permissions,
        require_safe_state_directory,
        write_file_atomic,
    )
except ImportError:
    import transport

    PRIVATE_KEY_RE = transport.PRIVATE_KEY_RE
    ChannelConfig = transport.ChannelConfig
    ConfigError = transport.ConfigError
    parse_peers = transport.parse_peers
    read_safe_bytes = transport.read_safe_bytes
    repair_state_permissions = transport.repair_state_permissions
    require_safe_state_directory = transport.require_safe_state_directory
    write_file_atomic = transport.write_file_atomic
from hermes_channel_common.state import PrivateStateError, ensure_private_path
from .errors import SidecarError
PEERS_PATH = Path(__file__).with_name("peers.txt")
PRIVATE_KEY_MAX_BYTES = 4096
COMMAND_TIMEOUT = 30.0


def run_binary(binary: Path, args: list[str]) -> str:
    """Run one short sidecar helper command and return stripped stdout."""
    try:
        result = subprocess.run(
            [str(binary), *args],
            capture_output=True,
            text=True,
            timeout=COMMAND_TIMEOUT,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise SidecarError(
            f"yggstack {args[0] if args else ''} failed ({type(exc).__name__})"
        ) from None
    if result.returncode != 0:
        raise SidecarError(
            f"yggstack {args[0] if args else ''} exited with code {result.returncode}"
        )
    return result.stdout.strip()


def generate_config(binary: Path) -> dict:
    output = run_binary(binary, ["-genconf", "-json"])
    try:
        config = json.loads(output)
    except ValueError:
        raise SidecarError("yggstack -genconf did not print JSON") from None
    if not isinstance(config, dict):
        raise SidecarError("yggstack -genconf did not print a config object")
    return config


def read_key(path: Path) -> str:
    try:
        ensure_private_path(path)
        raw = read_safe_bytes(path, max_bytes=PRIVATE_KEY_MAX_BYTES, require_owner_only=True)
    except (OSError, PrivateStateError) as exc:
        raise SidecarError(f"private key {path} is unreadable ({exc})") from None
    key = raw.decode("ascii", "ignore").strip()
    if not key:
        raise SidecarError(f"private key {path} is empty")
    if not PRIVATE_KEY_RE.match(key):
        raise SidecarError(f"private key {path} is not a 128-character hexadecimal key")
    return key


def ensure_key(binary: Path, state_dir: Path) -> str:
    """Return the persisted private key, generating and storing it once."""
    try:
        state_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        require_safe_state_directory(state_dir)
    except OSError as exc:
        raise SidecarError(f"state directory {state_dir} is unusable ({exc})") from None
    path = state_dir / "ygg.key"
    if path.exists():
        return read_key(path)
    config = generate_config(binary)
    key = config.get("PrivateKey")
    if not isinstance(key, str) or not PRIVATE_KEY_RE.match(key):
        raise SidecarError("yggstack -genconf did not return a private key")
    try:
        write_file_atomic(path, (key + "\n").encode("ascii"), prefix=".ygg.key.")
    except OSError as exc:
        raise SidecarError(
            f"private key {path} could not be written ({exc})"
        ) from None
    return key


def compose_config(template: dict, key: str, peers: list[str]) -> dict:
    config = dict(template)
    config.pop("PrivateKeyPath", None)
    config["PrivateKey"] = key
    config["Peers"] = list(peers)
    config["AdminListen"] = "none"
    return config


def write_config(path: Path, config: dict) -> None:
    payload = json.dumps(config, indent=2) + "\n"
    try:
        write_file_atomic(path, payload.encode("utf-8"), prefix=".ygg.conf.")
    except OSError as exc:
        raise SidecarError(f"config {path} could not be written ({exc})") from None


def snapshot_peers(path: Path = PEERS_PATH) -> list[str]:
    try:
        lines = Path(path).read_text(encoding="utf-8").splitlines()
    except OSError as exc:
        raise SidecarError(f"peer snapshot {path} is unreadable ({exc})") from None
    raw = " ".join(line.split("#", 1)[0].strip() for line in lines)
    try:
        peers = parse_peers(raw)
    except ConfigError:
        raise SidecarError(
            f"peer snapshot {path} contains an invalid peer URI"
        ) from None
    if not peers:
        raise SidecarError(f"peer snapshot {path} is empty")
    return list(peers)


def effective_peers(config: ChannelConfig, *, snapshot: Path = PEERS_PATH) -> list[str]:
    if config.peers:
        return list(config.peers)
    return snapshot_peers(snapshot)


def prepare(
    binary: Path, config: ChannelConfig
) -> tuple[Path, str, list[str]]:
    """Write ``ygg.conf`` and return its path, the key, and the peers."""
    try:
        repair_state_permissions(config)
    except PrivateStateError as exc:
        raise SidecarError(f"state directory {config.state_dir} is unusable ({exc})") from None
    key = ensure_key(binary, config.state_dir)
    peers = effective_peers(config)
    template = generate_config(binary)
    compose = compose_config(template, key, peers)
    write_config(config.conf_path, compose)
    return config.conf_path, key, peers
