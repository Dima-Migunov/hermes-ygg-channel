"""Allowlist, challenge/signed-hello authentication, and prompt quotas."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import secrets
import time
from collections import deque
from pathlib import Path
from typing import Any, Callable, Iterable, Optional

from .config import read_safe_bytes, write_file_atomic
from .frames import (
    ALLOWLIST_MAX_BYTES,
    ERR_INVALID_PROMPT,
    ERR_PROTOCOL_UNSUPPORTED,
    ERR_RATE_LIMITED,
    ERR_TOO_MANY_CONNECTIONS,
    ERR_UNAUTHORIZED,
    MAX_CLIENT_FEATURES,
    PROMPT_RATE_WINDOW,
    PROTOCOL,
    PUBLIC_KEY_RE,
    SERVER_FEATURES,
    SIGNED_HELLO_PREFIX,
    HelloError,
    PromptError,
    decode_frame,
)

logger = logging.getLogger("transport." + __name__.rpartition(".")[2])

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

    def _prune(self, public_key: str) -> Optional[deque[float]]:
        """Drop the client's expired timestamps and any empty window entry."""
        recent = self._recent.get(public_key)
        if recent is None:
            return None
        cutoff = self._clock() - self.window
        while recent and recent[0] <= cutoff:
            recent.popleft()
        if not recent:
            self._recent.pop(public_key, None)
            return None
        return recent

    def acquire(self, public_key: str) -> Optional[str]:
        if self._in_flight.get(public_key, 0) >= self.max_in_flight:
            return ERR_TOO_MANY_CONNECTIONS
        recent = self._prune(public_key)
        if recent is not None and len(recent) >= self.max_per_window:
            return ERR_RATE_LIMITED
        if recent is None:
            recent = deque()
            self._recent[public_key] = recent
        recent.append(self._clock())
        self._in_flight[public_key] = self._in_flight.get(public_key, 0) + 1
        return None

    def release(self, public_key: str) -> None:
        count = self._in_flight.get(public_key, 0)
        if count <= 1:
            self._in_flight.pop(public_key, None)
        else:
            self._in_flight[public_key] = count - 1
        self._prune(public_key)
