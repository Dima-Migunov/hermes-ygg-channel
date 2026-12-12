"""Hermes-independent Yggdrasil channel transport.

The module owns the frame codec, challenge and signed-hello authentication,
the fail-closed client allowlist, per-client quotas, the loopback listener, and
one :class:`StreamSession` per exchange. Hermes imports live only in
``gateway_adapter.py``.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import inspect
import json
import logging
import os
import re
import secrets
import stat
import tempfile
import time
import unicodedata
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable, Iterable, Optional

logger = logging.getLogger(__name__)

PROTOCOL = 1
DEFAULT_SESSION_ID = "default"

MAX_FRAME_BYTES = 64 * 1024
MAX_TOOL_FRAME_BYTES = 16 * 1024
MAX_UI_FRAME_BYTES = 256 * 1024
MAX_METADATA_BYTES = 4096
MAX_DELTA_BYTES = 16 * 1024
UI_TOOL_MODES = frozenset({"present", "prompt_user", "render_spec"})
UI_RESPONSE_TYPES = frozenset({"answer", "spec_validation"})
UI_RESPONSE_FOR_MODE = {
    "prompt_user": "answer",
    "render_spec": "spec_validation",
}
UI_PENDING_MAX_PER_STREAM = 8
UI_PENDING_TIMEOUT = 300.0
REQUEST_TIMEOUT = 30.0
PROMPT_RATE_WINDOW = 60.0
ALLOWLIST_MAX_BYTES = 1024 * 1024
DEFAULT_MAX_CONNECTIONS = 64
DEFAULT_MAX_PROMPTS_PER_CLIENT = 2
DEFAULT_MAX_PROMPTS_PER_MINUTE = 30
DEFAULT_MAX_RESPONSE_BYTES = 4 * 1024 * 1024
DEFAULT_TURN_TIMEOUT = 600.0
MIN_TURN_TIMEOUT = 1.0
MAX_TURN_TIMEOUT = 86400.0
DEFAULT_PUBLIC_PORT = 4242
DEFAULT_LOCAL_PORT = 4242
REJECTION_LOG_INTERVAL = 5.0

ERR_INVALID_PROMPT = "invalid_prompt"
ERR_PROTOCOL_UNSUPPORTED = "protocol_unsupported"
ERR_PROMPT_TOO_LARGE = "prompt_too_large"
ERR_UNAUTHORIZED = "unauthorized"
ERR_RATE_LIMITED = "rate_limited"
ERR_TOO_MANY_CONNECTIONS = "too_many_connections"
ERR_SESSION_BUSY = "session_busy"
ERR_RESPONSE_TOO_LARGE = "response_too_large"
ERR_TIMEOUT = "timeout"
ERR_INTERNAL = "internal_error"
ERR_COMMAND_CATALOG_UNAVAILABLE = "command_catalog_unavailable"
ERR_INVALID_ATTACHMENT = "invalid_attachment"
ERR_ATTACHMENT_TOO_LARGE = "attachment_too_large"
ERR_ATTACHMENT_REJECTED = "attachment_rejected"
ERR_FILE_UNAVAILABLE = "file_unavailable"
ERR_SESSION_DELETE_UNAVAILABLE = "session_delete_unavailable"

MAX_FILE_OFFER_BYTES = 256 * 1024 * 1024 * 1024
MAX_FILE_REF_BYTES = 64 * 1024
FILE_REF_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
FILE_REF_NAME_MAX = 255
FILE_REF_MIME_MAX = 255
FILE_DATA_CHUNK_BYTES = 36 * 1024
FILE_BINARY_CHUNK_BYTES = 256 * 1024
FILE_DOWNLOAD_IDLE_TIMEOUT = 30.0

MAX_ATTACHMENTS = 10
MAX_ATTACHMENT_BYTES = 10 * 1024 * 1024
MAX_ATTACHMENT_TOTAL_BYTES = 25 * 1024 * 1024
MAX_ATTACHMENT_NAME = 255
MAX_ATTACHMENT_MIME = 255
ATTACHMENT_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
ATTACHMENT_UPLOAD_TIMEOUT = 120.0
ATTACHMENT_IDLE_TIMEOUT = 30.0
PROMPT_READ_CHUNK = 4096

MAX_COMMANDS = 200
MAX_COMMAND_NAME = 64
MAX_COMMAND_DESCRIPTION = 300
MAX_COMMAND_CATEGORY = 64
MAX_COMMAND_ARGS_HINT = 512
MAX_COMMAND_ALIASES = 16
MAX_COMMAND_SUBCOMMANDS = 64
COMMAND_ARGUMENT_MODES = frozenset({"options", "text", "mixed"})

MAX_MODEL_PROVIDERS = 100
MAX_MODELS_PER_PROVIDER = 500
MAX_MODEL_IDS = 5000
MAX_MODEL_CATALOG_BYTES = MAX_FRAME_BYTES
MAX_MODEL_PROVIDER_SLUG = 128
MAX_MODEL_PROVIDER_NAME = 200
MAX_MODEL_ID = 256
MAX_MODEL_CURRENT = 256
MAX_MODEL_TOTAL = 1_000_000

ERROR_VALUES = frozenset(
    {
        ERR_INVALID_PROMPT,
        ERR_PROTOCOL_UNSUPPORTED,
        ERR_PROMPT_TOO_LARGE,
        ERR_UNAUTHORIZED,
        ERR_RATE_LIMITED,
        ERR_TOO_MANY_CONNECTIONS,
        ERR_SESSION_BUSY,
        ERR_RESPONSE_TOO_LARGE,
        ERR_TIMEOUT,
        ERR_INTERNAL,
        ERR_COMMAND_CATALOG_UNAVAILABLE,
        ERR_INVALID_ATTACHMENT,
        ERR_ATTACHMENT_TOO_LARGE,
        ERR_ATTACHMENT_REJECTED,
        ERR_FILE_UNAVAILABLE,
        ERR_SESSION_DELETE_UNAVAILABLE,
    }
)

PUBLIC_KEY_RE = re.compile(r"^[0-9a-f]{64}$")
SESSION_ID_RE = re.compile(r"^(?!.*\.\.)[A-Za-z0-9_.-]{1,128}$")
PRIVATE_KEY_RE = re.compile(r"^[0-9a-fA-F]{128}$")
PEER_SCHEMES = frozenset({"tcp", "tls", "quic", "ws", "wss", "socks"})
SIGNED_HELLO_PREFIX = "hermes-ygg-hello/1"
SERVER_FEATURES = (
    "models",
    "commands",
    "attachments",
    "generative-ui",
    "ui-control",
    "session-delete",
    "file-transfer",
    "file-transfer-binary",
)
MAX_CLIENT_FEATURES = 64


class TransportError(Exception):
    """Base class for configuration and protocol errors."""


class ConfigError(TransportError):
    """Invalid operator configuration; the message names the setting."""


class FrameTooLarge(TransportError):
    """A frame line exceeded the 64 KiB cap."""


class PromptError(TransportError):
    """A frame is not a valid prompt or hello."""


class HelloError(TransportError):
    """A hello was refused; ``message`` is a documented error value."""

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message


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
    return Path(__file__).resolve().parent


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


# --- Allowlist ---------------------------------------------------------------


def normalize_public_key(value: str) -> str:
    return value.strip().lower()


def validate_public_key(value: str) -> str:
    normalized = normalize_public_key(value)
    if not PUBLIC_KEY_RE.match(normalized):
        raise ValueError("expected a 64-character hexadecimal Ed25519 public key")
    return normalized


class Allowlist:
    """Fail-closed client allowlist backed by a JSON file and an env var."""

    ENV_VAR = "HERMES_YGG_ALLOWLIST"

    def __init__(
        self,
        path: Path,
        env_reader: Optional[Callable[[], str]] = None,
        validate: Callable[[str], str] = validate_public_key,
    ) -> None:
        self.path = Path(path).expanduser()
        self._env_reader = env_reader or self._read_env
        self._validate = validate
        self._lock = asyncio.Lock()
        self._file_entries: frozenset[str] = frozenset()
        self._file_stamp: Optional[tuple[int, int, int, int]] = None
        self._file_unsafe: Optional[str] = None
        self._env_raw: Optional[str] = None
        self._env_cache: Optional[frozenset[str]] = None
        self._loaded = False

    def _read_env(self) -> str:
        return os.environ.get(self.ENV_VAR, "")

    def _file_stamp_now(self) -> Optional[tuple[int, int, int, int]]:
        try:
            info = os.lstat(self.path)
        except OSError:
            return None
        return (info.st_mtime_ns, info.st_size, info.st_ctime_ns, info.st_mode)

    @staticmethod
    def _valid_entry(entry: Any) -> Optional[str]:
        if not isinstance(entry, str):
            return None
        value = normalize_public_key(entry)
        return value if PUBLIC_KEY_RE.match(value) else None

    def _reload_if_changed(self) -> None:
        stamp = self._file_stamp_now()
        if self._loaded and stamp == self._file_stamp:
            return
        previous = self._file_entries
        was_loaded = self._loaded
        self._loaded = True
        self._file_stamp = stamp
        self._file_unsafe = None
        if stamp is None:
            self._file_entries = frozenset()
            if was_loaded:
                self._audit_reload(previous, self._file_entries)
            return
        try:
            raw = read_safe_bytes(self.path, max_bytes=ALLOWLIST_MAX_BYTES)
        except OSError as exc:
            self._file_unsafe = str(exc)
            logger.warning(
                "ygg allowlist file %s is unusable (%s); no file entries active",
                self.path,
                exc,
            )
            self._file_entries = frozenset()
            if was_loaded:
                self._audit_reload(previous, self._file_entries)
            return
        try:
            payload = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            logger.warning(
                "ygg allowlist file %s is unusable (invalid JSON); "
                "no file entries active",
                self.path,
            )
            self._file_entries = frozenset()
            if was_loaded:
                self._audit_reload(previous, self._file_entries)
            return
        entries = (
            payload.get("allowed_public_keys") if isinstance(payload, dict) else None
        )
        if not isinstance(entries, list):
            logger.warning(
                "ygg allowlist file %s is unusable (invalid schema); "
                "no file entries active",
                self.path,
            )
            self._file_entries = frozenset()
            if was_loaded:
                self._audit_reload(previous, self._file_entries)
            return
        normalized: set[str] = set()
        invalid = 0
        for entry in entries:
            value = self._valid_entry(entry)
            if value is None:
                invalid += 1
            else:
                normalized.add(value)
        if invalid:
            logger.warning(
                "ygg allowlist file %s has %d invalid entries; "
                "they authorize no client",
                self.path,
                invalid,
            )
        self._file_entries = frozenset(normalized)
        if was_loaded:
            self._audit_reload(previous, self._file_entries)

    def _audit_reload(
        self, previous: frozenset[str], current: frozenset[str]
    ) -> None:
        added = sorted(current - previous)
        removed = sorted(previous - current)
        if not added and not removed:
            return
        logger.info(
            "ygg audit: allowlist reload added=%s removed=%s entries=%d",
            ",".join(added) or "-",
            ",".join(removed) or "-",
            len(current),
        )

    def _env_entries(self) -> frozenset[str]:
        raw = self._env_reader() or ""
        if raw == self._env_raw and self._env_cache is not None:
            return self._env_cache
        parts = re.split(r"[,\s]+", raw.strip())
        entries = frozenset(
            value
            for value in (self._valid_entry(part) for part in parts if part.strip())
            if value is not None
        )
        self._env_raw = raw
        self._env_cache = entries
        return entries

    def entries(self) -> frozenset[str]:
        self._reload_if_changed()
        return self._file_entries | self._env_entries()

    def check(self, public_key: str) -> bool:
        return normalize_public_key(public_key) in self.entries()

    def _refuse_unsafe_write(self) -> None:
        if self._file_unsafe is None:
            return
        raise PermissionError(
            f"allowlist file {self.path} {self._file_unsafe}; fix the file "
            "permissions before changing it"
        )

    async def add(self, public_key: str) -> str:
        normalized = self._validate(public_key)
        async with self._lock:
            self._reload_if_changed()
            self._refuse_unsafe_write()
            current = set(self._file_entries)
            current.add(normalized)
            self._write_atomic(sorted(current))
            self._file_entries = frozenset(current)
            self._file_stamp = self._file_stamp_now()
            self._file_unsafe = None
            self._loaded = True
            logger.info(
                "ygg audit: allowlist added key=%s entries=%d",
                normalized,
                len(current),
            )
        return normalized

    async def remove(self, public_key: str) -> str:
        normalized = self._validate(public_key)
        async with self._lock:
            self._reload_if_changed()
            self._refuse_unsafe_write()
            current = set(self._file_entries)
            if normalized not in current:
                return normalized
            current.discard(normalized)
            self._write_atomic(sorted(current))
            self._file_entries = frozenset(current)
            self._file_stamp = self._file_stamp_now()
            self._file_unsafe = None
            self._loaded = True
            logger.info(
                "ygg audit: allowlist removed key=%s entries=%d",
                normalized,
                len(current),
            )
        return normalized

    def _write_atomic(self, entries: Iterable[str]) -> None:
        payload = json.dumps(
            {"allowed_public_keys": list(entries)}, indent=2, ensure_ascii=False
        ) + "\n"
        write_file_atomic(self.path, payload.encode("utf-8"), prefix=".allowlist.")


# --- Frames ------------------------------------------------------------------


def encode_frame(frame: dict) -> bytes:
    return (
        json.dumps(frame, separators=(",", ":"), ensure_ascii=False) + "\n"
    ).encode("utf-8")


def decode_frame(raw: bytes) -> dict:
    try:
        frame = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        raise PromptError(ERR_INVALID_PROMPT) from None
    if not isinstance(frame, dict):
        raise PromptError(ERR_INVALID_PROMPT)
    return frame


async def read_frame(
    reader: Any, limit: int = MAX_FRAME_BYTES
) -> Optional[bytes]:
    """Read one newline-terminated frame; ``None`` on EOF."""
    try:
        line = await reader.readuntil(b"\n")
    except asyncio.IncompleteReadError:
        return None
    except asyncio.LimitOverrunError:
        raise FrameTooLarge("frame exceeds the line limit") from None
    if len(line) - 1 > limit:
        raise FrameTooLarge("frame exceeds the line limit")
    return line[:-1]


def challenge_frame(nonce: str) -> dict:
    return {"type": "challenge", "protocol": PROTOCOL, "nonce": nonce}


def hello_frame(features: Iterable[str] = ()) -> dict:
    return {
        "type": "hello",
        "protocol": PROTOCOL,
        "features": list(features),
    }


def clean_model_provider(entry: Any) -> Optional[dict]:
    """One bounded provider row, or None when a required field is malformed."""
    if not isinstance(entry, dict):
        return None
    slug = entry.get("slug")
    if not isinstance(slug, str) or not slug or len(slug) > MAX_MODEL_PROVIDER_SLUG:
        return None
    name = entry.get("name")
    if not isinstance(name, str) or len(name) > MAX_MODEL_PROVIDER_NAME:
        return None
    models = entry.get("models")
    if not isinstance(models, (list, tuple)):
        return None
    total_models = entry.get("total_models")
    if type(total_models) is not int or not 0 <= total_models <= MAX_MODEL_TOTAL:
        return None
    is_current = entry.get("is_current")
    if not isinstance(is_current, bool):
        return None
    return {
        "slug": slug,
        "name": name,
        "models": [
            model
            for model in models
            if isinstance(model, str) and 0 < len(model) <= MAX_MODEL_ID
        ],
        "total_models": total_models,
        "is_current": is_current,
    }


def clean_model_catalog(catalog: Any) -> Optional[dict]:
    """Bounded `models` frame, or None when the catalog source is unavailable."""
    if not isinstance(catalog, dict):
        return None
    rows = catalog.get("providers")
    if not isinstance(rows, (list, tuple)):
        return None
    current_model = catalog.get("current_model")
    current_provider = catalog.get("current_provider")
    current_model = (
        current_model[:MAX_MODEL_CURRENT] if isinstance(current_model, str) else ""
    )
    current_provider = (
        current_provider[:MAX_MODEL_CURRENT]
        if isinstance(current_provider, str)
        else ""
    )

    providers: list[dict] = []
    remaining = MAX_MODEL_IDS
    for entry in rows:
        if len(providers) >= MAX_MODEL_PROVIDERS or remaining <= 0:
            break
        cleaned = clean_model_provider(entry)
        if cleaned is None:
            continue
        cleaned["models"] = cleaned["models"][:MAX_MODELS_PER_PROVIDER][:remaining]
        remaining -= len(cleaned["models"])
        providers.append(cleaned)

    frame = {
        "type": "models",
        "providers": providers,
        "current_model": current_model,
        "current_provider": current_provider,
    }
    while True:
        try:
            encoded = encode_frame(frame)
        except (TypeError, ValueError):
            return None
        if len(encoded) <= MAX_MODEL_CATALOG_BYTES:
            return frame
        if providers and providers[-1]["models"]:
            providers[-1]["models"].pop()
            continue
        if providers:
            providers.pop()
            continue
        return None


def start_frame(session_id: str) -> dict:
    return {"type": "start", "session_id": session_id}


def delta_frame(content: str) -> dict:
    return {"type": "delta", "content": content}


def _build_tool_frame(
    tool_id: str,
    name: str,
    arguments: dict,
    *,
    truncated: bool = False,
    mode: Optional[str] = None,
    title: Optional[str] = None,
    display: Optional[str] = None,
    request_id: Optional[str] = None,
) -> Optional[tuple[dict, bytes]]:
    """Build one bounded ``tool`` frame and its encoded bytes, or None."""
    if not isinstance(name, str) or not name:
        return None
    if not isinstance(arguments, dict):
        return None
    frame: dict = {"type": "tool"}
    if isinstance(tool_id, str) and tool_id:
        frame["id"] = tool_id
    frame["name"] = name
    frame["arguments"] = arguments
    is_ui = mode in UI_TOOL_MODES
    if is_ui:
        frame["mode"] = mode
    if isinstance(title, str) and title:
        frame["title"] = title
    if display in ("inline", "standalone"):
        frame["display"] = display
    if isinstance(request_id, str) and request_id:
        frame["request_id"] = request_id
    if truncated:
        frame["truncated"] = True
    try:
        encoded = encode_frame(frame)
    except (TypeError, ValueError):
        return None
    if len(encoded) > (MAX_UI_FRAME_BYTES if is_ui else MAX_TOOL_FRAME_BYTES):
        return None
    return frame, encoded


def tool_frame(
    tool_id: str,
    name: str,
    arguments: dict,
    *,
    truncated: bool = False,
) -> Optional[dict]:
    """One bounded ordinary ``tool`` frame, or None when it cannot be sent."""
    built = _build_tool_frame(tool_id, name, arguments, truncated=truncated)
    return None if built is None else built[0]


def ui_tool_frame(
    tool_id: str,
    name: str,
    arguments: dict,
    *,
    mode: str,
    request_id: str,
    title: Optional[str] = None,
    display: Optional[str] = None,
    truncated: bool = False,
) -> Optional[dict]:
    """One bounded UI ``tool`` frame (256 KiB), or None."""
    if mode not in UI_TOOL_MODES:
        return None
    built = _build_tool_frame(
        tool_id,
        name,
        arguments,
        truncated=truncated,
        mode=mode,
        title=title,
        display=display,
        request_id=request_id,
    )
    return None if built is None else built[0]


def tool_wait_frame(request_id: str, tool_call_id: str, mode: str) -> dict:
    return {
        "type": "tool_wait",
        "request_id": request_id,
        "tool_call_id": tool_call_id,
        "mode": mode,
    }


def tool_result_frame(request_id: str, tool_call_id: str, mode: str) -> dict:
    return {
        "type": "tool_result",
        "request_id": request_id,
        "tool_call_id": tool_call_id,
        "mode": mode,
    }


def _valid_file_name(name: Any) -> bool:
    if not isinstance(name, str) or not name:
        return False
    if len(name) > FILE_REF_NAME_MAX or name in (".", ".."):
        return False
    if "/" in name or "\\" in name or "\x00" in name:
        return False
    return not any(ord(char) < 32 or ord(char) == 127 for char in name)


def validate_file_ref(frame: Any) -> bool:
    """Validate a ``file_ref`` frame against the protocol field table."""
    if not isinstance(frame, dict) or frame.get("type") != "file_ref":
        return False
    frame_id = frame.get("id")
    if not isinstance(frame_id, str) or not FILE_REF_ID_RE.match(frame_id):
        return False
    if not _valid_file_name(frame.get("name")):
        return False
    mime = frame.get("mime")
    if (
        not isinstance(mime, str)
        or not mime
        or len(mime) > FILE_REF_MIME_MAX
        or any(ord(char) < 32 or ord(char) == 127 for char in mime)
    ):
        return False
    size = frame.get("size")
    if type(size) is not int or not 0 < size <= MAX_FILE_OFFER_BYTES:
        return False
    digest = frame.get("sha256")
    if digest is not None and (
        not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest)
    ):
        return False
    try:
        return len(encode_frame(frame)) <= MAX_FILE_REF_BYTES
    except (TypeError, ValueError):
        return False


def file_ref_frame(
    frame_id: str, name: str, mime: str, size: int, sha256: Optional[str] = None
) -> Optional[dict]:
    """One bounded ``file_ref`` frame, or None when it cannot be sent safely."""
    frame: dict = {
        "type": "file_ref",
        "id": frame_id,
        "name": name,
        "mime": mime,
        "size": size,
    }
    if sha256 is not None:
        frame["sha256"] = sha256
    return frame if validate_file_ref(frame) else None


def validate_file_data_start(frame: Any) -> bool:
    """Validate a binary-download ``file_data_start`` header frame."""
    if not isinstance(frame, dict) or frame.get("type") != "file_data_start":
        return False
    frame_id = frame.get("file_id")
    if not isinstance(frame_id, str) or not FILE_REF_ID_RE.match(frame_id):
        return False
    offset = frame.get("offset")
    size = frame.get("size")
    remaining = frame.get("remaining")
    if type(offset) is not int or offset < 0:
        return False
    if type(size) is not int or not 0 < size <= MAX_FILE_OFFER_BYTES:
        return False
    if type(remaining) is not int or remaining != size - offset or remaining <= 0:
        return False
    try:
        return len(encode_frame(frame)) <= MAX_FRAME_BYTES
    except (TypeError, ValueError):
        return False


def file_data_start_frame(
    file_id: str, offset: int, size: int
) -> Optional[dict]:
    """Binary-download header for ``size - offset`` remaining bytes, or None."""
    if type(offset) is not int or type(size) is not int:
        return None
    frame = {
        "type": "file_data_start",
        "file_id": file_id,
        "offset": offset,
        "size": size,
        "remaining": size - offset,
    }
    return frame if validate_file_data_start(frame) else None


def parse_file_data_start(raw: bytes) -> Optional[dict]:
    """Parse one ``file_data_start`` header line; None when malformed."""
    try:
        frame = decode_frame(raw)
    except PromptError:
        return None
    return frame if validate_file_data_start(frame) else None


def parse_file_get(raw: bytes) -> Optional[tuple[str, int]]:
    """Return ``(file_id, offset)`` for a ``file_get`` frame, else None."""
    frame = decode_frame(raw)
    if frame.get("type") != "file_get":
        return None
    file_id = frame.get("file_id")
    offset = frame.get("offset")
    if not isinstance(file_id, str) or not FILE_REF_ID_RE.match(file_id):
        raise PromptError(ERR_INVALID_PROMPT)
    if type(offset) is not int or offset < 0:
        raise PromptError(ERR_INVALID_PROMPT)
    return file_id, offset


def parse_ui_response(raw: bytes) -> Optional[dict]:
    """Parse one client ``ui_response`` control frame; None when malformed."""
    if len(raw) > MAX_UI_FRAME_BYTES:
        return None
    try:
        payload = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError, RecursionError):
        return None
    if not isinstance(payload, dict) or payload.get("type") != "ui_response":
        return None
    request_id = payload.get("request_id")
    tool_call_id = payload.get("tool_call_id")
    response_type = payload.get("response_type")
    body = payload.get("payload")
    if not isinstance(request_id, str) or not request_id:
        return None
    if not isinstance(tool_call_id, str) or not tool_call_id:
        return None
    if response_type not in UI_RESPONSE_TYPES:
        return None
    if not isinstance(body, dict):
        return None
    return {
        "type": "ui_response",
        "request_id": request_id,
        "tool_call_id": tool_call_id,
        "response_type": response_type,
        "payload": body,
    }


def clean_metadata(metadata: Any) -> Optional[dict]:
    """Validate the recognized ``done`` metadata fields and bound their size."""
    if not isinstance(metadata, dict):
        return None
    if type(metadata.get("schema")) is not int:
        return None
    generated_at = metadata.get("generated_at")
    if not isinstance(generated_at, str) or not generated_at.endswith("Z"):
        return None
    try:
        datetime.fromisoformat(generated_at[:-1] + "+00:00")
    except ValueError:
        return None
    latency_ms = metadata.get("latency_ms")
    if type(latency_ms) is not int or latency_ms < 0:
        return None
    try:
        encoded = json.dumps(
            metadata, ensure_ascii=False, separators=(",", ":"), allow_nan=False
        ).encode("utf-8")
    except (TypeError, ValueError):
        return None
    if len(encoded) > MAX_METADATA_BYTES:
        return None
    return metadata


def done_frame(metadata: Optional[dict] = None) -> dict:
    cleaned = clean_metadata(metadata) if metadata is not None else None
    if cleaned is None:
        return {"type": "done"}
    return {"type": "done", "metadata": cleaned}


def models_frame(catalog: dict) -> Optional[dict]:
    """Bounded `models` frame, or None when the catalog cannot fit a frame."""
    return clean_model_catalog(catalog)


def clean_command_entry(entry: Any) -> Optional[dict]:
    """One bounded catalog entry, or None when a field is malformed."""
    if not isinstance(entry, dict):
        return None
    name = entry.get("name")
    if not isinstance(name, str) or not name or len(name) > MAX_COMMAND_NAME:
        return None
    description = entry.get("description", "")
    category = entry.get("category", "")
    args_hint = entry.get("args_hint", "")
    if not isinstance(description, str) or len(description) > MAX_COMMAND_DESCRIPTION:
        return None
    if not isinstance(category, str) or len(category) > MAX_COMMAND_CATEGORY:
        return None
    if not isinstance(args_hint, str) or len(args_hint) > MAX_COMMAND_ARGS_HINT:
        return None
    argument_mode = entry.get("argument_mode")
    if argument_mode is not None and argument_mode not in COMMAND_ARGUMENT_MODES:
        return None
    cleaned: dict = {
        "name": name,
        "description": description,
        "category": category,
        "argument_mode": argument_mode,
    }
    if args_hint:
        cleaned["args_hint"] = args_hint
    for field, limit in (
        ("aliases", MAX_COMMAND_ALIASES),
        ("subcommands", MAX_COMMAND_SUBCOMMANDS),
    ):
        value = entry.get(field)
        if not isinstance(value, (list, tuple)):
            continue
        names = [
            item
            for item in value[:limit]
            if isinstance(item, str) and 0 < len(item) <= MAX_COMMAND_NAME
        ]
        if names:
            cleaned[field] = names
    return cleaned


def clean_command_catalog(entries: Any) -> list[dict]:
    """Bounded, valid catalog in registry order; invalid entries are omitted."""
    if not isinstance(entries, (list, tuple)):
        return []
    catalog: list[dict] = []
    for entry in entries:
        if len(catalog) >= MAX_COMMANDS:
            break
        cleaned = clean_command_entry(entry)
        if cleaned is not None:
            catalog.append(cleaned)
    return catalog


def commands_frame(entries: Any) -> Optional[dict]:
    """Bounded `commands` frame, trimmed from the tail until it fits."""
    if not isinstance(entries, (list, tuple)):
        return None
    frame = {"type": "commands", "commands": clean_command_catalog(entries)}
    while True:
        try:
            encoded = encode_frame(frame)
        except (TypeError, ValueError):
            return None
        if len(encoded) <= MAX_FRAME_BYTES:
            return frame
        if not frame["commands"]:
            return None
        frame["commands"].pop()


def error_frame(message: str) -> dict:
    if message not in ERROR_VALUES:
        message = ERR_INTERNAL
    return {"type": "error", "message": message}


# --- Challenge and signed hello ---------------------------------------------


def new_nonce() -> str:
    return secrets.token_bytes(32).hex()


def signed_message(nonce: str, public_key: str) -> bytes:
    return f"{SIGNED_HELLO_PREFIX} {nonce} {public_key}".encode("ascii")


def _is_hex(value: Any, length: int) -> bool:
    return (
        isinstance(value, str)
        and len(value) == length
        and all(char in "0123456789abcdefABCDEF" for char in value)
    )


def verify_signature(public_key: str, nonce: str, signature: str) -> bool:
    from cryptography.exceptions import InvalidSignature
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

    try:
        key = Ed25519PublicKey.from_public_bytes(bytes.fromhex(public_key))
        key.verify(bytes.fromhex(signature), signed_message(nonce, public_key))
    except (ValueError, InvalidSignature):
        return False
    return True


def parse_hello(raw: bytes, nonce: str, allowlist: Allowlist) -> str:
    """Validate a hello frame and return the authenticated client key."""
    try:
        frame = decode_frame(raw)
    except PromptError:
        raise HelloError(ERR_INVALID_PROMPT) from None
    if frame.get("type") != "hello":
        raise HelloError(ERR_INVALID_PROMPT)
    public_key = frame.get("pubkey")
    sent_nonce = frame.get("nonce")
    signature = frame.get("sig")
    if not (
        _is_hex(public_key, 64)
        and _is_hex(sent_nonce, 64)
        and _is_hex(signature, 128)
    ):
        raise HelloError(ERR_INVALID_PROMPT)
    if "protocol" not in frame:
        raise HelloError(ERR_INVALID_PROMPT)
    if frame.get("protocol") != PROTOCOL:
        raise HelloError(ERR_PROTOCOL_UNSUPPORTED)
    if not secrets.compare_digest(sent_nonce.lower(), nonce) or not verify_signature(
        public_key, sent_nonce, signature
    ):
        raise HelloError(ERR_UNAUTHORIZED)
    normalized = normalize_public_key(public_key)
    if not allowlist.check(normalized):
        raise HelloError(ERR_UNAUTHORIZED)
    return normalized


def parse_client_features(raw: bytes) -> tuple[str, ...]:
    """Features a client advertises in its hello; unknown/malformed ignored."""
    try:
        frame = decode_frame(raw)
    except PromptError:
        return ()
    value = frame.get("features")
    if not isinstance(value, list):
        return ()
    return tuple(
        entry
        for entry in value[:MAX_CLIENT_FEATURES]
        if isinstance(entry, str) and entry in SERVER_FEATURES
    )


# --- Prompt ------------------------------------------------------------------


@dataclass(frozen=True)
class Attachment:
    id: str
    name: str
    mime: str
    size: int


@dataclass(frozen=True)
class AttachmentData:
    metadata: Attachment
    data: bytes


@dataclass(frozen=True)
class Prompt:
    session_id: str
    text: str
    attachments: tuple[Attachment, ...] = ()


def _parse_session_id(payload: dict) -> str:
    session_id = payload.get("session_id")
    if session_id is None:
        return DEFAULT_SESSION_ID
    if not isinstance(session_id, str):
        raise PromptError(ERR_INVALID_PROMPT)
    session_id = session_id.strip() or DEFAULT_SESSION_ID
    if not SESSION_ID_RE.match(session_id):
        raise PromptError(ERR_INVALID_PROMPT)
    return session_id


def parse_models_request(raw: bytes) -> Optional[str]:
    """Session id for a `models` request, or None when the frame is not one."""
    if len(raw) > MAX_FRAME_BYTES:
        raise PromptError(
            ERR_PROMPT_TOO_LARGE, "models request exceeds the size limit"
        )
    frame = decode_frame(raw)
    if frame.get("type") != "models":
        return None
    return _parse_session_id(frame)


def parse_commands_request(raw: bytes) -> Optional[str]:
    """Session id for a `commands` request, or None when not one."""
    if len(raw) > MAX_FRAME_BYTES:
        raise PromptError(
            ERR_PROMPT_TOO_LARGE, "commands request exceeds the size limit"
        )
    frame = decode_frame(raw)
    if frame.get("type") != "commands":
        return None
    return _parse_session_id(frame)


def parse_delete_request(raw: bytes) -> Optional[str]:
    """Session id for a ``delete_session`` request, or None when not one."""
    frame = decode_frame(raw)
    if frame.get("type") != "delete_session":
        return None
    session_id = frame.get("session_id")
    if not isinstance(session_id, str) or not SESSION_ID_RE.match(session_id):
        raise PromptError(ERR_INVALID_PROMPT)
    return session_id


def parse_prompt(raw: bytes) -> Prompt:
    frame = decode_frame(raw)
    if frame.get("type") != "prompt":
        raise PromptError(ERR_INVALID_PROMPT)
    attachments = (
        _parse_attachments(frame["attachments"])
        if "attachments" in frame
        else ()
    )
    text = frame.get("text")
    if not isinstance(text, str) or (text == "" and not attachments):
        raise PromptError(ERR_INVALID_PROMPT)
    session_id = _parse_session_id(frame)
    return Prompt(session_id=session_id, text=text, attachments=attachments)


def _contains_control_characters(value: str) -> bool:
    return any(unicodedata.category(char) in {"Cc", "Cs"} for char in value)


def _parse_attachments(value: Any) -> tuple[Attachment, ...]:
    if not isinstance(value, list) or not value:
        raise PromptError(
            ERR_INVALID_ATTACHMENT, "attachments must be a non-empty array"
        )
    if len(value) > MAX_ATTACHMENTS:
        raise PromptError(
            ERR_ATTACHMENT_TOO_LARGE, "too many attachments declared"
        )
    attachments: list[Attachment] = []
    seen_ids: set[str] = set()
    total_size = 0
    for item in value:
        if not isinstance(item, dict):
            raise PromptError(
                ERR_INVALID_ATTACHMENT, "attachment metadata must be an object"
            )
        attachment_id = item.get("id")
        name = item.get("name")
        mime = item.get("mime")
        size = item.get("size")
        if not isinstance(attachment_id, str) or not ATTACHMENT_ID_RE.fullmatch(
            attachment_id
        ):
            raise PromptError(ERR_INVALID_ATTACHMENT, "invalid attachment id")
        if attachment_id in seen_ids:
            raise PromptError(ERR_INVALID_ATTACHMENT, "duplicate attachment id")
        if (
            not isinstance(name, str)
            or not 1 <= len(name) <= MAX_ATTACHMENT_NAME
            or name in {".", ".."}
            or "/" in name
            or "\\" in name
            or _contains_control_characters(name)
        ):
            raise PromptError(ERR_INVALID_ATTACHMENT, "invalid attachment name")
        if (
            not isinstance(mime, str)
            or not 1 <= len(mime) <= MAX_ATTACHMENT_MIME
            or _contains_control_characters(mime)
        ):
            raise PromptError(ERR_INVALID_ATTACHMENT, "invalid attachment MIME type")
        if type(size) is not int or size <= 0:
            raise PromptError(ERR_INVALID_ATTACHMENT, "invalid attachment size")
        if size > MAX_ATTACHMENT_BYTES:
            raise PromptError(
                ERR_ATTACHMENT_TOO_LARGE,
                "attachment exceeds the per-file size limit",
            )
        total_size += size
        if total_size > MAX_ATTACHMENT_TOTAL_BYTES:
            raise PromptError(
                ERR_ATTACHMENT_TOO_LARGE,
                "attachments exceed the total size limit",
            )
        seen_ids.add(attachment_id)
        attachments.append(
            Attachment(id=attachment_id, name=name, mime=mime, size=size)
        )
    return tuple(attachments)


class LineReader:
    """Read bounded lines without discarding bytes after the first newline."""

    def __init__(self, recv: Any) -> None:
        self._recv = recv
        self._buffer = bytearray()

    def peek_buffered_line(self) -> Optional[bytes]:
        newline = self._buffer.find(b"\n")
        if newline < 0:
            return None
        return bytes(self._buffer[:newline])

    async def read_line(
        self,
        *,
        limit: int = MAX_FRAME_BYTES,
        timeout: float = REQUEST_TIMEOUT,
        empty_error: str = ERR_INVALID_PROMPT,
        require_newline: bool = False,
    ) -> bytes:
        async def _read() -> bytes:
            while True:
                newline = self._buffer.find(b"\n")
                if newline >= 0:
                    if newline > limit:
                        raise FrameTooLarge("line exceeds the size limit")
                    line = bytes(self._buffer[:newline])
                    del self._buffer[: newline + 1]
                    return line
                if len(self._buffer) > limit:
                    raise FrameTooLarge("line exceeds the size limit")
                chunk = await self._recv.read(PROMPT_READ_CHUNK)
                if not chunk:
                    if not self._buffer:
                        raise PromptError(empty_error, "stream ended before a line")
                    if require_newline:
                        raise PromptError(
                            empty_error, "stream ended before a line terminator"
                        )
                    line = bytes(self._buffer)
                    self._buffer.clear()
                    return line
                self._buffer.extend(chunk)

        try:
            return await asyncio.wait_for(_read(), timeout=timeout)
        except asyncio.TimeoutError as exc:
            raise PromptError(ERR_TIMEOUT, "line was not received in time") from exc


def parse_attachment_chunk(raw: bytes) -> tuple[str, bytes]:
    if raw.endswith(b"\n"):
        raw = raw[:-1]
        if raw.endswith(b"\r"):
            raw = raw[:-1]
    if len(raw) > MAX_FRAME_BYTES:
        raise FrameTooLarge("attachment line exceeds the size limit")
    try:
        payload = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        raise PromptError(ERR_INVALID_ATTACHMENT, "invalid attachment chunk") from exc
    if not isinstance(payload, dict) or payload.get("type") != "attachment":
        raise PromptError(ERR_INVALID_ATTACHMENT, "invalid attachment frame type")
    attachment_id = payload.get("id")
    if not isinstance(attachment_id, str) or not ATTACHMENT_ID_RE.fullmatch(
        attachment_id
    ):
        raise PromptError(ERR_INVALID_ATTACHMENT, "invalid attachment id")
    data = payload.get("data")
    if not isinstance(data, str) or not data:
        raise PromptError(ERR_INVALID_ATTACHMENT, "invalid attachment data")
    try:
        encoded = data.encode("ascii")
        decoded = base64.b64decode(encoded, validate=True)
    except (UnicodeEncodeError, ValueError, binascii.Error) as exc:
        raise PromptError(ERR_INVALID_ATTACHMENT, "invalid attachment base64") from exc
    if not decoded or base64.b64encode(decoded) != encoded:
        raise PromptError(ERR_INVALID_ATTACHMENT, "non-canonical attachment base64")
    return attachment_id, decoded


async def assemble_attachments(
    reader: LineReader,
    attachments: tuple[Attachment, ...],
    deadline: float,
) -> tuple[AttachmentData, ...]:
    if not attachments:
        return ()
    by_id = {item.id: item for item in attachments}
    buffers = {item.id: bytearray() for item in attachments}
    completed: set[str] = set()
    while len(completed) < len(attachments):
        remaining = deadline - asyncio.get_running_loop().time()
        if remaining <= 0:
            raise PromptError(ERR_TIMEOUT, "attachment upload deadline exceeded")
        try:
            raw = await reader.read_line(
                limit=MAX_FRAME_BYTES,
                timeout=min(ATTACHMENT_IDLE_TIMEOUT, remaining),
                empty_error=ERR_INVALID_ATTACHMENT,
                require_newline=True,
            )
        except FrameTooLarge:
            raise PromptError(
                ERR_ATTACHMENT_TOO_LARGE, "attachment line exceeds the size limit"
            ) from None
        attachment_id, data = parse_attachment_chunk(raw)
        if attachment_id not in by_id or attachment_id in completed:
            raise PromptError(
                ERR_INVALID_ATTACHMENT, "unknown or completed attachment id"
            )
        buffer = buffers[attachment_id]
        if len(buffer) + len(data) > by_id[attachment_id].size:
            raise PromptError(
                ERR_INVALID_ATTACHMENT, "attachment exceeds declared size"
            )
        buffer.extend(data)
        if len(buffer) == by_id[attachment_id].size:
            completed.add(attachment_id)
    trailing = reader.peek_buffered_line()
    if trailing is not None:
        try:
            payload = json.loads(trailing.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            payload = None
        if isinstance(payload, dict) and payload.get("type") == "attachment":
            raise PromptError(
                ERR_INVALID_ATTACHMENT, "attachment set already complete"
            )
    return tuple(
        AttachmentData(metadata=item, data=bytes(buffers.pop(item.id)))
        for item in attachments
    )


def make_chat_id(public_key: str, session_id: str) -> str:
    return f"{public_key}:{session_id}"


# --- Quotas ------------------------------------------------------------------


class Quotas:
    """Per-client in-flight and sliding-window prompt limits."""

    def __init__(
        self,
        max_in_flight: int,
        max_per_window: int,
        *,
        window: float = PROMPT_RATE_WINDOW,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if max_in_flight <= 0 or max_per_window <= 0:
            raise ValueError("quota limits must be positive")
        self.max_in_flight = max_in_flight
        self.max_per_window = max_per_window
        self.window = window
        self._clock = clock
        self._in_flight: dict[str, int] = {}
        self._recent: dict[str, deque[float]] = {}

    def _prune(self, public_key: str) -> deque[float]:
        recent = self._recent.setdefault(public_key, deque())
        cutoff = self._clock() - self.window
        while recent and recent[0] <= cutoff:
            recent.popleft()
        return recent

    def acquire(self, public_key: str) -> Optional[str]:
        if self._in_flight.get(public_key, 0) >= self.max_in_flight:
            return ERR_TOO_MANY_CONNECTIONS
        recent = self._prune(public_key)
        if len(recent) >= self.max_per_window:
            return ERR_RATE_LIMITED
        recent.append(self._clock())
        self._in_flight[public_key] = self._in_flight.get(public_key, 0) + 1
        return None

    def release(self, public_key: str) -> None:
        count = self._in_flight.get(public_key, 0)
        if count <= 1:
            self._in_flight.pop(public_key, None)
        else:
            self._in_flight[public_key] = count - 1


# --- Streaming ---------------------------------------------------------------


def chunk_text(text: str, limit: int = MAX_DELTA_BYTES) -> list[str]:
    """Split text into UTF-8-boundary chunks of at most ``limit`` bytes."""
    chunks: list[str] = []
    current: list[str] = []
    size = 0
    for char in text:
        char_size = len(char.encode("utf-8"))
        if size + char_size > limit:
            if current:
                chunks.append("".join(current))
            current = [char]
            size = char_size
        else:
            current.append(char)
            size += char_size
    if current:
        chunks.append("".join(current))
    return chunks


class StreamSession:
    """Server side of one prompt/response stream over a TCP writer."""

    def __init__(
        self,
        writer: Any,
        *,
        client_key: str,
        session_id: str,
        chat_id: str,
        max_delta_bytes: int = MAX_DELTA_BYTES,
        max_response_bytes: int = DEFAULT_MAX_RESPONSE_BYTES,
        turn_timeout: float = DEFAULT_TURN_TIMEOUT,
        negotiated_features: frozenset[str] = frozenset(),
    ) -> None:
        if max_response_bytes <= 0:
            raise ValueError("max_response_bytes must be positive")
        if turn_timeout <= 0:
            raise ValueError("turn_timeout must be positive")
        self._writer = writer
        self.client_key = client_key
        self.session_id = session_id
        self.chat_id = chat_id
        self.max_delta_bytes = max_delta_bytes
        self.max_response_bytes = max_response_bytes
        self.turn_timeout = turn_timeout
        self.negotiated_features = frozenset(negotiated_features)
        self._pending_ui: dict[str, dict] = {}
        self._file_ref_ids: set[str] = set()
        self.finished = asyncio.Event()
        self.started = False
        self.terminal = False
        self.cancelled = False
        self.deltas_sent = 0
        self.bytes_sent = 0
        self.slash_prompt = False
        self._write_lock = asyncio.Lock()
        self.started_monotonic = time.monotonic()

    def _can_write(self) -> bool:
        return not self.terminal and not self.cancelled

    async def _write(self, frame: dict) -> bool:
        async with self._write_lock:
            if not self._can_write():
                return False
            try:
                self._writer.write(encode_frame(frame))
                await self._writer.drain()
            except (ConnectionError, OSError, asyncio.IncompleteReadError):
                self.cancel()
                return False
            return True

    async def start(self) -> None:
        if self.started or not self._can_write():
            return
        self.started = True
        await self._write(start_frame(self.session_id))

    async def append(self, text: str) -> None:
        if not text or not self._can_write():
            return
        for chunk in chunk_text(text, self.max_delta_bytes):
            size = len(chunk.encode("utf-8"))
            async with self._write_lock:
                if not self._can_write():
                    return
                if self.bytes_sent + size > self.max_response_bytes:
                    over_budget = True
                else:
                    over_budget = False
                    try:
                        self._writer.write(encode_frame(delta_frame(chunk)))
                        await self._writer.drain()
                    except (ConnectionError, OSError, asyncio.IncompleteReadError):
                        self.cancel()
                        return
                    self.deltas_sent += 1
                    self.bytes_sent += size
            if over_budget:
                await self.fail(ERR_RESPONSE_TOO_LARGE)
                return

    async def finish(self, metadata: Optional[dict] = None) -> None:
        if not await self._write(done_frame(metadata)):
            return
        self.terminal = True
        self.finished.set()

    async def emit_tool(
        self,
        tool_id: str,
        name: str,
        arguments: dict,
        *,
        truncated: bool = False,
        mode: Optional[str] = None,
        title: Optional[str] = None,
        display: Optional[str] = None,
        request_id: Optional[str] = None,
    ) -> bool:
        """Write one bounded ``tool`` frame before the terminal frame.

        A skipped frame is presentation data only; the text stream continues
        and tool frames do not consume its byte budget.
        """
        if not self._can_write():
            return False
        is_ui = mode in UI_TOOL_MODES
        required = "ui-control" if is_ui else "generative-ui"
        if required not in self.negotiated_features:
            return False
        built = _build_tool_frame(
            tool_id,
            name,
            arguments,
            truncated=truncated,
            mode=mode,
            title=title,
            display=display,
            request_id=request_id,
        )
        if built is None:
            return False
        frame, _encoded = built
        return await self._write(frame)

    async def emit_file_ref(
        self,
        frame_id: str,
        name: str,
        mime: str,
        size: int,
        sha256: Optional[str] = None,
    ) -> bool:
        """Offer one file before the terminal frame; ids are unique per stream."""
        if not self._can_write() or "file-transfer" not in self.negotiated_features:
            return False
        if frame_id in self._file_ref_ids:
            return False
        frame = file_ref_frame(frame_id, name, mime, size, sha256)
        if frame is None:
            return False
        if not await self._write(frame):
            return False
        self._file_ref_ids.add(frame_id)
        return True

    def register_ui_call(self, request_id: str, tool_call_id: str, mode: str) -> bool:
        """Reserve one correlated UI request on this stream."""
        if (
            not isinstance(request_id, str)
            or not request_id
            or not isinstance(tool_call_id, str)
            or not tool_call_id
            or mode not in UI_RESPONSE_FOR_MODE
        ):
            return False
        if request_id in self._pending_ui:
            return False
        if len(self._pending_ui) >= UI_PENDING_MAX_PER_STREAM:
            return False
        self._pending_ui[request_id] = {
            "tool_call_id": tool_call_id,
            "mode": mode,
        }
        return True

    def accept_ui_response(self, frame: dict) -> bool:
        """Consume a response only when it matches one reserved request."""
        pending = self._pending_ui.get(frame.get("request_id"))
        if pending is None:
            return False
        if pending["tool_call_id"] != frame.get("tool_call_id"):
            return False
        if UI_RESPONSE_FOR_MODE[pending["mode"]] != frame.get("response_type"):
            return False
        del self._pending_ui[frame["request_id"]]
        return True

    async def emit_tool_wait(
        self, request_id: str, tool_call_id: str, mode: str
    ) -> bool:
        """Announce one pending UI call; non-terminal and bounded."""
        if not self._can_write() or "ui-control" not in self.negotiated_features:
            return False
        if not request_id or not tool_call_id or mode not in UI_TOOL_MODES:
            return False
        frame = tool_wait_frame(request_id, tool_call_id, mode)
        if len(encode_frame(frame)) > MAX_UI_FRAME_BYTES:
            return False
        return await self._write(frame)

    async def emit_tool_result(
        self, request_id: str, tool_call_id: str, mode: str
    ) -> bool:
        """Confirm one accepted UI response; non-terminal and bounded."""
        if not self._can_write() or "ui-control" not in self.negotiated_features:
            return False
        if not request_id or not tool_call_id or mode not in UI_TOOL_MODES:
            return False
        frame = tool_result_frame(request_id, tool_call_id, mode)
        if len(encode_frame(frame)) > MAX_UI_FRAME_BYTES:
            return False
        return await self._write(frame)

    async def fail(self, message: str) -> None:
        if message not in ERROR_VALUES:
            message = ERR_INTERNAL
        if not await self._write(error_frame(message)):
            return
        self.terminal = True
        self.finished.set()

    def cancel(self) -> None:
        if self.terminal:
            return
        self.cancelled = True
        self.finished.set()

    async def wait_terminal(self, timeout: Optional[float] = None) -> bool:
        try:
            await asyncio.wait_for(
                self.finished.wait(),
                timeout=self.turn_timeout if timeout is None else timeout,
            )
        except asyncio.TimeoutError:
            return False
        return self.terminal

    async def run_turn(self, work: Awaitable[None]) -> None:
        """Run the adapter turn and wait for its terminal frame.

        Hermes ``handle_message`` returns as soon as it has queued the turn,
        so returning from ``work`` is not the end of the exchange: wait for the
        gateway's terminal frame for the rest of the turn budget.
        """
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.turn_timeout
        try:
            await asyncio.wait_for(work, timeout=self.turn_timeout)
        except asyncio.TimeoutError:
            await self.fail(ERR_TIMEOUT)
            return
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.error("ygg turn failed (%s)", type(exc).__name__)
            await self.fail(ERR_INTERNAL)
            return
        if self.terminal or self.cancelled:
            return
        remaining = max(deadline - loop.time(), 0.0)
        if not await self.wait_terminal(timeout=remaining):
            await self.fail(ERR_TIMEOUT)


PromptHandler = Callable[[Prompt, StreamSession, str], Awaitable[None]]


# --- Listener ----------------------------------------------------------------


class ChannelServer:
    """Loopback TCP listener exposing one exchange per connection."""

    def __init__(
        self,
        config: ChannelConfig,
        allowlist: Allowlist,
        prompt_handler: Optional[PromptHandler] = None,
        *,
        quotas: Optional[Quotas] = None,
    ) -> None:
        self.config = config
        self.allowlist = allowlist
        self.prompt_handler = prompt_handler
        self.model_catalog_provider: Optional[
            Callable[[str, str], Awaitable[Any]]
        ] = None
        self.command_catalog_provider: Optional[Callable[[], Any]] = None
        self.session_delete_handler: Optional[
            Callable[[str, str], Awaitable[bool]]
        ] = None
        self.on_ui_response: Optional[Callable[[StreamSession, dict], None]] = None
        self.on_session_end: Optional[Callable[[StreamSession], None]] = None
        self.file_offer_provider: Optional[
            Callable[[str, str], Optional[Any]]
        ] = None
        self.quotas = quotas or Quotas(
            config.max_prompts_per_client, config.max_prompts_per_minute
        )
        self._server: Optional[asyncio.AbstractServer] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._sessions: dict[str, StreamSession] = {}
        self._uploads: set[str] = set()
        self._connections = 0
        self._closing = False
        self._rejections = 0
        self._last_reject_log = 0.0

    @property
    def running(self) -> bool:
        return self._server is not None and self._server.is_serving()

    def advertised_features(self) -> list[str]:
        """Capabilities this server can offer; providers decide the optional ones."""
        available = set(SERVER_FEATURES)
        if self.model_catalog_provider is None:
            available.discard("models")
        if self.command_catalog_provider is None:
            available.discard("commands")
        if self.session_delete_handler is None:
            available.discard("session-delete")
        if self.file_offer_provider is None:
            available.discard("file-transfer-binary")
        return [feature for feature in SERVER_FEATURES if feature in available]

    @property
    def port(self) -> int:
        if self._server is None or not self._server.sockets:
            return self.config.local_port
        return int(self._server.sockets[0].getsockname()[1])

    def set_prompt_handler(self, handler: PromptHandler) -> None:
        self.prompt_handler = handler

    def session_for(self, chat_id: str) -> Optional[StreamSession]:
        return self._sessions.get(chat_id)

    async def start(self, host: str = "127.0.0.1") -> None:
        if host != "127.0.0.1":
            raise ValueError("the ygg listener must bind to 127.0.0.1 only")
        self._closing = False
        self._loop = asyncio.get_running_loop()
        self._server = await asyncio.start_server(
            self._handle_client,
            host,
            self.config.local_port,
            limit=MAX_UI_FRAME_BYTES + 2,
        )

    async def stop(self) -> None:
        self._closing = True
        server, self._server = self._server, None
        if server is not None:
            server.close()
            try:
                await server.wait_closed()
            except OSError:
                pass
        for session in list(self._sessions.values()):
            session.cancel()
        self._sessions.clear()

    async def _send(self, writer: Any, frame: dict) -> bool:
        try:
            writer.write(encode_frame(frame))
            await writer.drain()
        except (ConnectionError, OSError):
            return False
        return True

    def _log_rejection(self, reason: str) -> None:
        self._rejections += 1
        now = time.monotonic()
        if now - self._last_reject_log < REJECTION_LOG_INTERVAL:
            return
        suppressed = max(self._rejections - 1, 0)
        self._last_reject_log = now
        self._rejections = 0
        logger.info(
            "ygg audit: hello rejected reason=%s suppressed=%d",
            reason,
            suppressed,
        )

    async def _handle_client(self, reader: Any, writer: Any) -> None:
        if self._connections >= self.config.max_connections:
            await self._send(writer, error_frame(ERR_TOO_MANY_CONNECTIONS))
            await self._close_writer(writer)
            return
        self._connections += 1
        try:
            await self._exchange(reader, writer)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.error("ygg connection failed (%s)", type(exc).__name__)
        finally:
            self._connections -= 1
            await self._close_writer(writer)

    async def _exchange(self, reader: Any, writer: Any) -> None:
        nonce = new_nonce()
        if not await self._send(writer, challenge_frame(nonce)):
            return
        deadline = asyncio.get_running_loop().time() + REQUEST_TIMEOUT

        try:
            hello_raw = await self._read_before(reader, deadline)
            if hello_raw is None:
                return
            client_key = parse_hello(hello_raw, nonce, self.allowlist)
        except asyncio.TimeoutError:
            await self._send(writer, error_frame(ERR_TIMEOUT))
            return
        except FrameTooLarge:
            await self._send(writer, error_frame(ERR_PROMPT_TOO_LARGE))
            return
        except HelloError as exc:
            self._log_rejection(exc.message)
            await self._send(writer, error_frame(exc.message))
            return
        except PromptError:
            self._log_rejection(ERR_INVALID_PROMPT)
            await self._send(writer, error_frame(ERR_INVALID_PROMPT))
            return

        if not await self._send(
            writer,
            hello_frame(self.advertised_features()),
        ):
            return

        client_features = frozenset(parse_client_features(hello_raw))
        negotiated = frozenset(
            feature
            for feature in self.advertised_features()
            if feature in client_features
        )

        lines = LineReader(reader)
        prompt = await self._read_prompt_frame(
            lines, writer, client_key, negotiated
        )
        if prompt is None:
            return

        refusal = self.quotas.acquire(client_key)
        if refusal is not None:
            self._log_rejection(refusal)
            await self._send(writer, error_frame(refusal))
            return

        chat_id = make_chat_id(client_key, prompt.session_id)
        if chat_id in self._sessions or chat_id in self._uploads:
            self.quotas.release(client_key)
            self._log_rejection(ERR_SESSION_BUSY)
            await self._send(writer, error_frame(ERR_SESSION_BUSY))
            return

        attachment_data: tuple[AttachmentData, ...] = ()
        handler = self.prompt_handler
        if prompt.attachments:
            if handler is None:
                self.quotas.release(client_key)
                await self._send(writer, error_frame(ERR_ATTACHMENT_REJECTED))
                return
            try:
                inspect.signature(handler).bind(prompt, None, "", ())
            except (TypeError, ValueError):
                self.quotas.release(client_key)
                await self._send(writer, error_frame(ERR_ATTACHMENT_REJECTED))
                return
            self._uploads.add(chat_id)
            try:
                deadline = (
                    asyncio.get_running_loop().time()
                    + ATTACHMENT_UPLOAD_TIMEOUT
                )
                attachment_data = await assemble_attachments(
                    lines, prompt.attachments, deadline
                )
            except PromptError as exc:
                self.quotas.release(client_key)
                await self._send(writer, error_frame(exc.args[0]))
                return
            except FrameTooLarge:
                self.quotas.release(client_key)
                await self._send(writer, error_frame(ERR_PROMPT_TOO_LARGE))
                return
            finally:
                self._uploads.discard(chat_id)

        session = StreamSession(
            writer,
            client_key=client_key,
            session_id=prompt.session_id,
            chat_id=chat_id,
            max_response_bytes=self.config.max_response_bytes,
            turn_timeout=self.config.turn_timeout,
            negotiated_features=negotiated,
        )
        self._sessions[chat_id] = session
        if "ui-control" in negotiated:
            input_task = asyncio.create_task(
                self._control_reader(lines, session)
            )
        else:
            input_task = asyncio.create_task(self._drain_until_eof(reader, session))
        logger.info(
            "ygg audit: client authenticated key=%s session_id=%s",
            client_key,
            prompt.session_id,
        )
        try:
            await session.start()
            if session.cancelled:
                return
            if handler is None:
                await session.fail(ERR_INTERNAL)
            else:
                await session.run_turn(
                    self._run_handler(
                        handler, prompt, session, client_key, attachment_data
                    )
                )
        finally:
            input_task.cancel()
            self._sessions.pop(chat_id, None)
            self.quotas.release(client_key)
            if not session.terminal:
                session.cancel()
            callback = self.on_session_end
            if callback is not None:
                try:
                    callback(session)
                except Exception as exc:
                    logger.debug(
                        "ygg session-end cleanup failed: %s",
                        type(exc).__name__,
                    )

    async def _serve_delete(
        self, writer: Any, client_key: str, session_id: str
    ) -> None:
        handler = self.session_delete_handler
        if handler is None:
            await self._send(
                writer, error_frame(ERR_SESSION_DELETE_UNAVAILABLE)
            )
            return
        chat_id = make_chat_id(client_key, session_id)
        existing = self._sessions.get(chat_id)
        if (
            existing is not None and not existing.terminal
        ) or chat_id in self._uploads:
            await self._send(writer, error_frame(ERR_SESSION_BUSY))
            return
        try:
            deleted = bool(
                await asyncio.wait_for(
                    handler(client_key, session_id), REQUEST_TIMEOUT
                )
            )
        except PromptError as exc:
            await self._send(writer, error_frame(exc.args[0]))
            return
        except asyncio.TimeoutError:
            await self._send(writer, error_frame(ERR_TIMEOUT))
            return
        except Exception as exc:
            logger.debug(
                "ygg session deletion failed: %s", type(exc).__name__
            )
            await self._send(writer, error_frame(ERR_INTERNAL))
            return
        await self._send(
            writer,
            {
                "type": "delete_session",
                "session_id": session_id,
                "deleted": deleted,
            },
        )

    async def _write_download(self, writer: Any, payload: bytes) -> bool:
        """Write download bytes, aborting after FILE_DOWNLOAD_IDLE_TIMEOUT."""
        try:
            writer.write(payload)
            await asyncio.wait_for(writer.drain(), FILE_DOWNLOAD_IDLE_TIMEOUT)
        except (ConnectionError, OSError, TimeoutError):
            return False
        return True

    async def _serve_file(
        self,
        writer: Any,
        client_key: str,
        file_id: str,
        offset: int,
        binary: bool = False,
    ) -> None:
        """Stream one offered file on a dedicated connection."""
        provider = self.file_offer_provider
        offer = None
        if provider is not None:
            try:
                offer = provider(client_key, file_id)
            except Exception as exc:
                logger.debug(
                    "ygg file offer lookup failed: %s", type(exc).__name__
                )
        size = getattr(offer, "size", None)
        path = getattr(offer, "path", None)
        if (
            offer is None
            or type(size) is not int
            or not 0 < size <= MAX_FILE_OFFER_BYTES
            or not path
            or offset >= size
        ):
            await self._send(writer, error_frame(ERR_FILE_UNAVAILABLE))
            return
        try:
            handle = open(path, "rb")
        except OSError:
            await self._send(writer, error_frame(ERR_FILE_UNAVAILABLE))
            return
        payload_started = False
        try:
            remaining = size - offset
            handle.seek(offset)
            if binary:
                header = file_data_start_frame(file_id, offset, size)
                if header is None:
                    await self._send(writer, error_frame(ERR_FILE_UNAVAILABLE))
                    return
                if not await self._write_download(writer, encode_frame(header)):
                    return
                payload_started = True
                while remaining > 0:
                    chunk = await asyncio.to_thread(
                        handle.read, min(FILE_BINARY_CHUNK_BYTES, remaining)
                    )
                    if not chunk:
                        return  # short EOF: client resumes by offset
                    if not await self._write_download(writer, chunk):
                        return
                    remaining -= len(chunk)
                return
            position = offset
            while remaining > 0:
                chunk = await asyncio.to_thread(
                    handle.read, min(FILE_DATA_CHUNK_BYTES, remaining)
                )
                if not chunk:
                    await self._send(writer, error_frame(ERR_FILE_UNAVAILABLE))
                    return
                encoded = base64.b64encode(chunk).decode("ascii")
                frame = {
                    "type": "file_data",
                    "file_id": file_id,
                    "offset": position,
                    "data": encoded,
                    "eof": len(chunk) == remaining,
                }
                if not await self._write_download(writer, encode_frame(frame)):
                    return
                position += len(chunk)
                remaining -= len(chunk)
        except OSError:
            if not payload_started:
                await self._send(writer, error_frame(ERR_FILE_UNAVAILABLE))
        finally:
            handle.close()

    async def _run_handler(
        self,
        handler: PromptHandler,
        prompt: Prompt,
        session: StreamSession,
        client_key: str,
        attachments: tuple[AttachmentData, ...],
    ) -> None:
        try:
            if attachments:
                await handler(prompt, session, client_key, attachments)
            else:
                await handler(prompt, session, client_key)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("ygg prompt handler failed")
            await session.fail(ERR_INTERNAL)

    async def _read_prompt_frame(
        self,
        lines: LineReader,
        writer: Any,
        client_key: str,
        negotiated: frozenset[str],
    ) -> Optional[Prompt]:
        """Reads optional catalog requests, then the one prompt for this exchange."""
        while True:
            try:
                raw = await lines.read_line(
                    limit=MAX_FRAME_BYTES, timeout=REQUEST_TIMEOUT
                )
                if self.model_catalog_provider is not None:
                    session_id = parse_models_request(raw)
                    if session_id is not None:
                        try:
                            catalog = await asyncio.wait_for(
                                self.model_catalog_provider(client_key, session_id),
                                REQUEST_TIMEOUT,
                            )
                        except Exception as exc:
                            logger.debug(
                                "ygg model catalog failed (%s)",
                                type(exc).__name__,
                            )
                            await self._send(writer, error_frame(ERR_INTERNAL))
                            return None
                        frame = models_frame(catalog)
                        if frame is None:
                            await self._send(writer, error_frame(ERR_INTERNAL))
                            return None
                        if not await self._send(writer, frame):
                            return None
                        continue
                if self.command_catalog_provider is not None:
                    session_id = parse_commands_request(raw)
                    if session_id is not None:
                        try:
                            entries = self.command_catalog_provider(
                                client_key, session_id
                            )
                            if inspect.isawaitable(entries):
                                entries = await asyncio.wait_for(
                                    entries, REQUEST_TIMEOUT
                                )
                        except Exception as exc:
                            logger.debug(
                                "ygg command catalog failed (%s)",
                                type(exc).__name__,
                            )
                            await self._send(
                                writer,
                                error_frame(ERR_COMMAND_CATALOG_UNAVAILABLE),
                            )
                            return None
                        frame = commands_frame(entries)
                        if frame is None:
                            await self._send(
                                writer,
                                error_frame(ERR_COMMAND_CATALOG_UNAVAILABLE),
                            )
                            return None
                        if not await self._send(writer, frame):
                            return None
                        continue
                delete_session_id = parse_delete_request(raw)
                if delete_session_id is not None:
                    await self._serve_delete(
                        writer, client_key, delete_session_id
                    )
                    return None
                file_get = parse_file_get(raw)
                if file_get is not None:
                    binary = "file-transfer-binary" in negotiated
                    if "file-transfer" not in negotiated and not binary:
                        await self._send(
                            writer, error_frame(ERR_FILE_UNAVAILABLE)
                        )
                        return None
                    await self._serve_file(
                        writer, client_key, file_get[0], file_get[1], binary=binary
                    )
                    return None
                return parse_prompt(raw)
            except asyncio.TimeoutError:
                await self._send(writer, error_frame(ERR_TIMEOUT))
                return None
            except FrameTooLarge:
                await self._send(writer, error_frame(ERR_PROMPT_TOO_LARGE))
                return None
            except PromptError as exc:
                code = exc.args[0] if exc.args else ERR_INVALID_PROMPT
                if code == ERR_TIMEOUT:
                    await self._send(writer, error_frame(ERR_TIMEOUT))
                    return None
                if len(exc.args) > 1 and "stream ended" in str(exc.args[1]):
                    return None
                self._log_rejection(ERR_INVALID_PROMPT)
                await self._send(writer, error_frame(ERR_INVALID_PROMPT))
                return None

    async def _read_before(self, reader: Any, deadline: float) -> Optional[bytes]:
        timeout = deadline - asyncio.get_running_loop().time()
        if timeout <= 0:
            raise asyncio.TimeoutError
        return await asyncio.wait_for(read_frame(reader), timeout=timeout)

    async def _control_reader(self, lines: LineReader, session: StreamSession) -> None:
        """Read correlated client ``ui_response`` frames after the prompt.

        Only frames matching a reserved request reach ``on_ui_response``;
        unknown, malformed, stale, duplicate, or oversized frames are ignored.
        Stops on terminal frame, client EOF, cancellation, or the turn timeout.
        """
        try:
            while not session.terminal and not session.cancelled:
                try:
                    raw = await lines.read_line(
                        limit=MAX_UI_FRAME_BYTES,
                        timeout=session.turn_timeout,
                    )
                except PromptError as exc:
                    if exc.args and exc.args[0] == ERR_TIMEOUT:
                        await session.fail(ERR_TIMEOUT)
                    else:
                        session.cancel()
                    return
                except FrameTooLarge:
                    logger.info("ygg audit: oversized ui frame; closing stream")
                    session.cancel()
                    return
                frame = parse_ui_response(raw)
                if frame is None:
                    await asyncio.sleep(0)
                    continue
                if not session.accept_ui_response(frame):
                    continue
                callback = self.on_ui_response
                if callback is None:
                    continue
                try:
                    callback(session, frame)
                except Exception as exc:
                    logger.debug(
                        "ygg ui_response routing failed: %s", type(exc).__name__
                    )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.debug("ygg control reader stopped: %s", type(exc).__name__)

    async def _drain_until_eof(self, reader: Any, session: StreamSession) -> None:
        try:
            while await reader.read(4096):
                pass
        except (ConnectionError, OSError):
            pass
        finally:
            session.cancel()

    @staticmethod
    async def _close_writer(writer: Any) -> None:
        try:
            writer.close()
            await writer.wait_closed()
        except (ConnectionError, OSError):
            pass
