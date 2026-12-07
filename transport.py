"""Hermes-independent Yggdrasil channel transport.

The module owns the frame codec, challenge and signed-hello authentication,
the fail-closed client allowlist, per-client quotas, the loopback listener, and
one :class:`StreamSession` per exchange. Hermes imports live only in
``gateway_adapter.py``.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import secrets
import stat
import tempfile
import time
from collections import deque
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Awaitable, Callable, Iterable, Optional

logger = logging.getLogger(__name__)

PROTOCOL = 1
DEFAULT_SESSION_ID = "default"

MAX_FRAME_BYTES = 64 * 1024
MAX_DELTA_BYTES = 16 * 1024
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
    }
)

PUBLIC_KEY_RE = re.compile(r"^[0-9a-f]{64}$")
SESSION_ID_RE = re.compile(r"^(?!.*\.\.)[A-Za-z0-9_.-]{1,128}$")
PRIVATE_KEY_RE = re.compile(r"^[0-9a-fA-F]{128}$")
PEER_SCHEMES = frozenset({"tcp", "tls", "quic", "ws", "wss", "socks"})
SIGNED_HELLO_PREFIX = "hermes-ygg-hello/1"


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


def done_frame() -> dict:
    return {"type": "done"}


def models_frame(catalog: dict) -> Optional[dict]:
    """Bounded `models` frame, or None when the catalog cannot fit a frame."""
    return clean_model_catalog(catalog)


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


# --- Prompt ------------------------------------------------------------------


@dataclass(frozen=True)
class Prompt:
    session_id: str
    text: str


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


def parse_prompt(raw: bytes) -> Prompt:
    frame = decode_frame(raw)
    if frame.get("type") != "prompt":
        raise PromptError(ERR_INVALID_PROMPT)
    text = frame.get("text")
    if not isinstance(text, str) or not text:
        raise PromptError(ERR_INVALID_PROMPT)
    session_id = _parse_session_id(frame)
    return Prompt(session_id=session_id, text=text)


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
        self.finished = asyncio.Event()
        self.started = False
        self.terminal = False
        self.cancelled = False
        self.deltas_sent = 0
        self.bytes_sent = 0
        self.slash_prompt = False
        self._write_lock = asyncio.Lock()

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

    async def finish(self) -> None:
        if not await self._write(done_frame()):
            return
        self.terminal = True
        self.finished.set()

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
        self.quotas = quotas or Quotas(
            config.max_prompts_per_client, config.max_prompts_per_minute
        )
        self._server: Optional[asyncio.AbstractServer] = None
        self._sessions: dict[str, StreamSession] = {}
        self._connections = 0
        self._closing = False
        self._rejections = 0
        self._last_reject_log = 0.0

    @property
    def running(self) -> bool:
        return self._server is not None and self._server.is_serving()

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
        self._server = await asyncio.start_server(
            self._handle_client,
            host,
            self.config.local_port,
            limit=MAX_FRAME_BYTES + 2,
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
            hello_frame(["models"] if self.model_catalog_provider is not None else []),
        ):
            return

        prompt = await self._read_prompt_frame(reader, writer, client_key)
        if prompt is None:
            return

        refusal = self.quotas.acquire(client_key)
        if refusal is not None:
            self._log_rejection(refusal)
            await self._send(writer, error_frame(refusal))
            return

        chat_id = make_chat_id(client_key, prompt.session_id)
        if chat_id in self._sessions:
            self.quotas.release(client_key)
            self._log_rejection(ERR_SESSION_BUSY)
            await self._send(writer, error_frame(ERR_SESSION_BUSY))
            return

        session = StreamSession(
            writer,
            client_key=client_key,
            session_id=prompt.session_id,
            chat_id=chat_id,
            max_response_bytes=self.config.max_response_bytes,
            turn_timeout=self.config.turn_timeout,
        )
        self._sessions[chat_id] = session
        drain = asyncio.create_task(self._drain_until_eof(reader, session))
        logger.info(
            "ygg audit: client authenticated key=%s session_id=%s",
            client_key,
            prompt.session_id,
        )
        try:
            await session.start()
            if session.cancelled:
                return
            handler = self.prompt_handler
            if handler is None:
                await session.fail(ERR_INTERNAL)
            else:
                await session.run_turn(handler(prompt, session, client_key))
        finally:
            drain.cancel()
            self._sessions.pop(chat_id, None)
            self.quotas.release(client_key)

    async def _read_prompt_frame(
        self, reader: Any, writer: Any, client_key: str
    ) -> Optional[Prompt]:
        """Reads an optional models request, then the one prompt for this exchange."""
        while True:
            deadline = asyncio.get_running_loop().time() + REQUEST_TIMEOUT
            try:
                raw = await self._read_before(reader, deadline)
                if raw is None:
                    return None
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
                return parse_prompt(raw)
            except asyncio.TimeoutError:
                await self._send(writer, error_frame(ERR_TIMEOUT))
                return None
            except FrameTooLarge:
                await self._send(writer, error_frame(ERR_PROMPT_TOO_LARGE))
                return None
            except PromptError:
                self._log_rejection(ERR_INVALID_PROMPT)
                await self._send(writer, error_frame(ERR_INVALID_PROMPT))
                return None

    async def _read_before(self, reader: Any, deadline: float) -> Optional[bytes]:
        timeout = deadline - asyncio.get_running_loop().time()
        if timeout <= 0:
            raise asyncio.TimeoutError
        return await asyncio.wait_for(read_frame(reader), timeout=timeout)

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
