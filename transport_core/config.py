"""Operator configuration, env parsing, and fail-closed file helpers."""

from __future__ import annotations

import logging
import os
import re
import stat
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Optional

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


def default_state_dir(env: Optional[Any] = None) -> Path:
    source = os.environ if env is None else env
    override = source.get("HERMES_YGG_STATE_DIR")
    if override:
        return Path(override).expanduser()
    return Path(__file__).resolve().parent.parent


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
    state_raw = env.get("HERMES_YGG_STATE_DIR")
    state_dir = (
        Path(state_raw).expanduser() if state_raw else default_state_dir(env)
    )
    bin_raw = env.get("HERMES_YGG_BIN")
    files_raw = env.get("HERMES_YGG_FILES_DIR")
    return ChannelConfig(
        state_dir=state_dir,
        public_port=_env_int(
            env, "HERMES_YGG_PORT", DEFAULT_PUBLIC_PORT, minimum=1, maximum=65535
        ),
        local_port=_env_int(
            env, "HERMES_YGG_LOCAL_PORT", DEFAULT_LOCAL_PORT, minimum=1, maximum=65535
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
    resolved = path.resolve()
    try:
        info = resolved.stat()
    except OSError as exc:
        raise PermissionError(
            f"{path}: state directory cannot be checked ({type(exc).__name__})"
        ) from exc
    if not stat.S_ISDIR(info.st_mode):
        raise PermissionError(f"{path}: state directory is not a directory")
    if not hasattr(os, "getuid"):
        return
    if info.st_uid != os.getuid():
        raise PermissionError(
            f"{path}: state directory is not owned by the current user"
        )
    if info.st_mode & 0o077:
        # The plugin installer can leave its directory group-readable under a
        # permissive umask; the owner may tighten its own state directory.
        try:
            os.chmod(resolved, 0o700)
            info = resolved.stat()
        except OSError as exc:
            raise PermissionError(
                f"{path}: state directory must be private ({type(exc).__name__})"
            ) from None
    if info.st_mode & 0o077:
        raise PermissionError(
            f"{path}: state directory must not grant group or other permissions"
        )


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
