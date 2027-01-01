"""Operator configuration, env parsing, and fail-closed file helpers."""

from __future__ import annotations

import json as _json
import logging
import os
import re
import signal as _signal
import stat
import tempfile
import threading as _threading
import time as _time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Optional

from hermes_channel_common import state as _private_state

from .frames import (
    DEFAULT_LOCAL_PORT,
    DEFAULT_MAX_CONNECTIONS,
    DEFAULT_MAX_PROMPTS_PER_CLIENT,
    DEFAULT_MAX_PROMPTS_PER_MINUTE,
    DEFAULT_MAX_RESPONSE_BYTES,
    DEFAULT_PUBLIC_PORT,
    DEFAULT_TURN_TIMEOUT,
    MAX_TURN_TIMEOUT,
    MIN_TURN_TIMEOUT,
    PEER_SCHEMES,
    ConfigError,
)

logger = logging.getLogger("transport." + __name__.rpartition(".")[2])

_PLUGIN_DIR = Path(__file__).resolve().parent.parent
_STATE_OVERRIDE_ENV = "HERMES_YGG_STATE_DIR"
_LEGACY_ENTRIES = ("ygg.key", "ygg.conf", "allowlist.json", "yggstack")
_LEGACY_MARKER = "yggstack.managed.json"
_REQUIRED_SHARED_HELPERS = (
    "plugin_state_dir",
    "claim_plugin_state",
    "migrate_legacy_state",
)
_layout_lock = _threading.Lock()

@dataclass(frozen=True)
class ChannelConfig:
    state_dir: Path
    public_port: int = DEFAULT_PUBLIC_PORT
    local_port: int = DEFAULT_LOCAL_PORT
    peers: tuple[str, ...] = ()
    bin_path: Optional[Path] = None
    files_dir: Optional[Path] = None
    max_connections: int = DEFAULT_MAX_CONNECTIONS
    max_prompts_per_client: int = DEFAULT_MAX_PROMPTS_PER_CLIENT
    max_prompts_per_minute: int = DEFAULT_MAX_PROMPTS_PER_MINUTE
    max_response_bytes: int = DEFAULT_MAX_RESPONSE_BYTES
    turn_timeout: float = DEFAULT_TURN_TIMEOUT

    @property
    def key_path(self) -> Path:
        return self.state_dir / "ygg.key"

    @property
    def conf_path(self) -> Path:
        return self.state_dir / "ygg.conf"

    @property
    def allowlist_path(self) -> Path:
        return self.state_dir / "allowlist.json"


def _plugin_directory() -> Path:
    return Path(_PLUGIN_DIR).expanduser().resolve(strict=False)


def _shared_state_helpers():
    missing = [
        name
        for name in _REQUIRED_SHARED_HELPERS
        if not callable(getattr(_private_state, name, None))
    ]
    if missing:
        raise ConfigError(
            "hermes-channel-common is missing external state helpers "
            f"({', '.join(missing)}); update the shared dependency "
            "(floating git source) and restart the gateway"
        )
    return _private_state


def _reject_inside_plugin(setting: str, path: Path) -> Path:
    expanded = Path(path).expanduser()
    try:
        resolved = expanded.resolve(strict=False)
    except (OSError, RuntimeError, ValueError) as exc:
        raise ConfigError(
            f"{setting} path cannot be resolved ({type(exc).__name__})"
        ) from None
    plugin = _plugin_directory()
    try:
        inside = resolved == plugin or resolved.is_relative_to(plugin)
    except ValueError:
        inside = False
    if inside:
        raise ConfigError(
            f"{setting}={expanded} resolves inside the plugin directory "
            f"({plugin}); set it to a private location outside the plugin "
            "checkout"
        )
    return expanded


def default_state_dir(env: Optional[Any] = None) -> Path:
    shared = _shared_state_helpers()
    source = os.environ if env is None else env
    override = str(source.get(_STATE_OVERRIDE_ENV) or "").strip()
    if override:
        return _reject_inside_plugin(
            _STATE_OVERRIDE_ENV, Path(override).expanduser()
        )
    return shared.plugin_state_dir(
        _PLUGIN_DIR, env_var=_STATE_OVERRIDE_ENV, environ=source
    )


def _env_int(
    env: Any, name: str, default: int, *, minimum: int, maximum: Optional[int] = None
) -> int:
    raw = env.get(name)
    if raw is None or not str(raw).strip():
        return default
    try:
        value = int(str(raw).strip(), 10)
    except ValueError:
        raise ConfigError(f"{name} must be an integer") from None
    if value < minimum or (maximum is not None and value > maximum):
        bound = f"between {minimum} and {maximum}" if maximum else f"at least {minimum}"
        raise ConfigError(f"{name} must be {bound}")
    return value


def _env_timeout(env: Any, name: str, default: float) -> float:
    raw = env.get(name)
    if raw is None or not str(raw).strip():
        return default
    try:
        value = float(str(raw).strip())
    except ValueError:
        raise ConfigError(f"{name} must be a number of seconds") from None
    if not (value == value and value not in (float("inf"), float("-inf"))):
        raise ConfigError(f"{name} must be a finite number of seconds")
    if value < MIN_TURN_TIMEOUT or value > MAX_TURN_TIMEOUT:
        raise ConfigError(
            f"{name} must be between {MIN_TURN_TIMEOUT:g} and {MAX_TURN_TIMEOUT:g} seconds"
        )
    return value


def parse_peers(raw: str) -> tuple[str, ...]:
    """Parse a comma- or whitespace-separated peer URI list."""
    parts = [part for part in re.split(r"[,\s]+", (raw or "").strip()) if part]
    peers: list[str] = []
    for part in parts:
        scheme, _, remainder = part.partition("://")
        hostport = remainder.split("?", 1)[0].split("/", 1)[0]
        host, sep, port = hostport.rpartition(":")
        if (
            scheme not in PEER_SCHEMES
            or not remainder
            or not sep
            or not host
            or not port.isdigit()
            or not 1 <= int(port) <= 65535
        ):
            raise ConfigError("HERMES_YGG_PEERS contains an invalid peer URI")
        peers.append(part)
    return tuple(peers)


def load_config(env: Optional[Any] = None) -> ChannelConfig:
    """Read every manifest-declared setting; invalid values fail startup."""
    env = os.environ if env is None else env
    state_dir = default_state_dir(env)
    bin_raw = env.get("HERMES_YGG_BIN")
    files_raw = env.get("HERMES_YGG_FILES_DIR")
    return ChannelConfig(
        state_dir=state_dir,
        public_port=_env_int(
            env, "HERMES_YGG_PORT", DEFAULT_PUBLIC_PORT, minimum=1, maximum=65535
        ),
        local_port=_env_int(
            env, "HERMES_YGG_LOCAL_PORT", DEFAULT_LOCAL_PORT, minimum=0, maximum=65535
        ),
        peers=parse_peers(env.get("HERMES_YGG_PEERS", "")),
        bin_path=Path(bin_raw).expanduser() if bin_raw and bin_raw.strip() else None,
        files_dir=(
            Path(files_raw).expanduser()
            if files_raw and files_raw.strip()
            else None
        ),
        max_connections=_env_int(
            env, "HERMES_YGG_MAX_CONNECTIONS", DEFAULT_MAX_CONNECTIONS, minimum=1
        ),
        max_prompts_per_client=_env_int(
            env,
            "HERMES_YGG_MAX_PROMPTS_PER_CLIENT",
            DEFAULT_MAX_PROMPTS_PER_CLIENT,
            minimum=1,
        ),
        max_prompts_per_minute=_env_int(
            env,
            "HERMES_YGG_MAX_PROMPTS_PER_MINUTE",
            DEFAULT_MAX_PROMPTS_PER_MINUTE,
            minimum=1,
        ),
        max_response_bytes=_env_int(
            env,
            "HERMES_YGG_MAX_RESPONSE_BYTES",
            DEFAULT_MAX_RESPONSE_BYTES,
            minimum=1,
        ),
        turn_timeout=_env_timeout(env, "HERMES_YGG_TURN_TIMEOUT", DEFAULT_TURN_TIMEOUT),
    )

# --- Safe file helpers -------------------------------------------------------


def _sync_directory(path: Path) -> None:
    try:
        fd = os.open(str(path), os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def _file_safety_problem(
    info: os.stat_result, *, require_owner_only: bool
) -> Optional[str]:
    if not stat.S_ISREG(info.st_mode):
        return "is not a regular file"
    if not hasattr(os, "getuid"):
        return None
    if info.st_uid != os.getuid():
        return "is not owned by the current user"
    if require_owner_only:
        if info.st_mode & 0o077:
            return "must not grant group or other permissions (require 0600)"
    elif info.st_mode & 0o022:
        return "must not be group- or world-writable"
    return None


def read_safe_bytes(
    path: Path, *, max_bytes: int, require_owner_only: bool = False
) -> bytes:
    if path.is_symlink():
        raise OSError("is a symbolic link")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(str(path), flags)
    except OSError as exc:
        raise OSError(f"{type(exc).__name__} while opening") from exc
    try:
        info = os.fstat(fd)
        problem = _file_safety_problem(info, require_owner_only=require_owner_only)
        if problem is not None:
            raise OSError(problem)
        if info.st_size > max_bytes:
            raise OSError(f"exceeds the {max_bytes}-byte limit")
        chunks: list[bytes] = []
        total = 0
        while True:
            chunk = os.read(fd, min(65536, max_bytes + 1 - total))
            if not chunk:
                return b"".join(chunks)
            total += len(chunk)
            if total > max_bytes:
                raise OSError(f"exceeds the {max_bytes}-byte limit")
            chunks.append(chunk)
    finally:
        os.close(fd)


def require_safe_state_directory(path: Path) -> None:
    try:
        info = path.lstat()
    except OSError as exc:
        raise PermissionError(
            f"{path}: state directory cannot be checked ({type(exc).__name__})"
        ) from None
    if stat.S_ISLNK(info.st_mode):
        raise PermissionError(f"{path}: state directory is a symbolic link")
    if not stat.S_ISDIR(info.st_mode):
        raise PermissionError(f"{path}: state directory is not a directory")
    try:
        _private_state.ensure_private_path(path)
    except _private_state.PrivateStateError as exc:
        raise PermissionError(str(exc)) from None


def repair_state_permissions(config: ChannelConfig) -> None:
    """Tighten owned plugin/sidecar state after an install or update."""
    for path in (
        config.state_dir,
        config.key_path,
        config.conf_path,
        config.allowlist_path,
    ):
        _private_state.ensure_private_path(path)
    _private_state.ensure_private_path(
        config.state_dir / "yggstack", recursive=True
    )


def _legacy_pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _legacy_process_start_time(pid: int) -> Optional[int]:
    try:
        raw = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
        fields = raw.rsplit(")", 1)[1].split()
        return int(fields[19])
    except (OSError, ValueError, IndexError):
        return None


def _terminate_legacy_pid(pid: int, timeout: float = 5.0) -> None:
    try:
        os.kill(pid, _signal.SIGTERM)
    except OSError:
        return
    deadline = _time.monotonic() + timeout
    while _time.monotonic() < deadline:
        if not _legacy_pid_alive(pid):
            return
        _time.sleep(0.05)
    try:
        os.kill(pid, _signal.SIGKILL)
    except OSError:
        pass


def _stop_legacy_yggstack(legacy_dir: Path, scope: str) -> None:
    marker_path = legacy_dir / _LEGACY_MARKER
    if marker_path.is_symlink():
        raise ConfigError(f"{marker_path}: sidecar marker is a symbolic link")
    try:
        raw = marker_path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return
    except OSError as exc:
        raise ConfigError(
            f"{marker_path}: cannot read sidecar marker ({type(exc).__name__})"
        ) from None
    try:
        marker = _json.loads(raw)
    except ValueError:
        raise ConfigError(
            f"{marker_path}: sidecar marker is malformed; stop the legacy "
            "sidecar and remove the marker before starting"
        ) from None
    if not isinstance(marker, dict):
        raise ConfigError(
            f"{marker_path}: sidecar marker is malformed; stop the legacy "
            "sidecar and remove the marker before starting"
        )
    recorded_scope = marker.get("scope")
    if recorded_scope is not None and recorded_scope != scope:
        raise ConfigError(
            f"{marker_path}: sidecar marker belongs to another scope"
        )
    pid = marker.get("pid")
    started = marker.get("start_time")
    if (
        isinstance(pid, int)
        and _legacy_pid_alive(pid)
        and isinstance(started, int)
        and _legacy_process_start_time(pid) == started
    ):
        _terminate_legacy_pid(pid)
    try:
        marker_path.unlink()
    except FileNotFoundError:
        pass
    except OSError as exc:
        raise ConfigError(
            f"{marker_path}: cannot remove sidecar marker ({type(exc).__name__})"
        ) from None


def ensure_state_layout(
    config: Optional[ChannelConfig] = None, env: Optional[Any] = None
) -> ChannelConfig:
    """Claim, migrate, and repair the external plugin state layout."""
    with _layout_lock:
        shared = _shared_state_helpers()
        environment = os.environ if env is None else env
        if config is None:
            config = load_config(environment)
        state_dir = _reject_inside_plugin(
            _STATE_OVERRIDE_ENV, config.state_dir
        )
        scope = str(_plugin_directory())
        try:
            shared.claim_plugin_state(state_dir, scope)
        except _private_state.PrivateStateError as exc:
            raise ConfigError(
                f"state directory ownership check failed: {exc}"
            ) from None
        override = str(environment.get(_STATE_OVERRIDE_ENV) or "").strip()
        legacy_dir = _plugin_directory()
        if not override and state_dir.resolve(strict=False) != legacy_dir:
            _stop_legacy_yggstack(legacy_dir, scope)
            try:
                shared.migrate_legacy_state(
                    legacy_dir, state_dir, _LEGACY_ENTRIES
                )
            except (
                _private_state.PrivateStateError,
                OSError,
                ValueError,
            ) as exc:
                raise ConfigError(
                    f"legacy state migration failed: {exc}"
                ) from None
        try:
            repair_state_permissions(config)
        except _private_state.PrivateStateError as exc:
            raise ConfigError(str(exc)) from None
        return config


def write_file_atomic(path: Path, payload: bytes, *, prefix: str) -> None:
    parent = path.parent
    created = not parent.exists()
    parent.mkdir(parents=True, exist_ok=True)
    if created:
        try:
            os.chmod(parent, 0o700)
        except OSError:
            logger.debug("could not set 0700 on %s", parent)
    require_safe_state_directory(parent)
    fd, tmp = tempfile.mkstemp(dir=str(parent), prefix=prefix, suffix=".tmp")
    try:
        try:
            os.fchmod(fd, 0o600)
            handle = os.fdopen(fd, "wb")
            fd = -1
            with handle:
                handle.write(payload)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp, path)
        except BaseException:
            if fd >= 0:
                try:
                    os.close(fd)
                except OSError:
                    pass
            raise
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise
    _sync_directory(parent)
