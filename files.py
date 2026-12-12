"""serve_files tool and the per-client offer registry."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import secrets
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Optional

try:
    from . import transport
except ImportError:
    import transport

logger = logging.getLogger(__name__)

PLATFORM_NAME = "ygg"
TOOL_PREFIX = "ygg_"
SERVE_FILES_TOOL_NAME = f"{TOOL_PREFIX}serve_files"
MAX_SERVE_PATHS = 10
MAX_CAPTION = 2000
HASH_CHUNK_BYTES = 256 * 1024


def _sha256_file(path: Path) -> str:
    """Streamed SHA-256; memory stays bounded at any file size."""
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(HASH_CHUNK_BYTES):
            digest.update(chunk)
    return digest.hexdigest()

_SERVE_FILES_SCHEMA = {
    "name": SERVE_FILES_TOOL_NAME,
    "description": (
        "Offer one or more files to the client for download, only when the user "
        "explicitly asks to send or receive a file in the current message. Paths "
        "are relative to the served root; no `..`, no absolute paths, regular "
        "files only, symlink escapes rejected. 1-10 paths per call; optional "
        "caption (<=2000 chars). Results contain no file contents."
    ),
    "parameters": {
        "type": "object",
        "properties": {
            "paths": {
                "type": "array",
                "minItems": 1,
                "maxItems": MAX_SERVE_PATHS,
                "items": {"type": "string"},
            },
            "caption": {"type": "string", "maxLength": MAX_CAPTION},
        },
        "required": ["paths"],
    },
}


class FileOffers:
    """Bounded, client-scoped offers; ids are only valid for their client."""

    def __init__(self, max_offers: int = 256) -> None:
        self.max_offers = max_offers
        self._offers: dict[tuple[str, str], Any] = {}

    def add(self, client_key: str, offer: Any) -> bool:
        if len(self._offers) >= self.max_offers:
            self._offers.pop(next(iter(self._offers)), None)
        self._offers[(client_key, offer.id)] = offer
        return True

    def get(self, client_key: str, file_id: str) -> Optional[Any]:
        return self._offers.get((client_key, file_id))

    def clear(self) -> None:
        self._offers.clear()


def files_dir_from_env(env: Optional[Any] = None) -> Optional[Path]:
    source = os.environ if env is None else env
    raw = source.get("HERMES_YGG_FILES_DIR")
    if not raw or not str(raw).strip():
        return None
    try:
        root = Path(str(raw)).expanduser().resolve(strict=True)
    except (OSError, RuntimeError):
        return None
    if not root.is_dir() or not os.access(root, os.R_OK | os.X_OK):
        return None
    return root


def _safe_path(root: Path, value: Any) -> Optional[Path]:
    if not isinstance(value, str) or not value.strip():
        return None
    candidate = Path(value)
    if candidate.is_absolute():
        return None
    try:
        resolved = (root / candidate).resolve(strict=True)
    except (OSError, RuntimeError):
        return None
    try:
        resolved.relative_to(root)
    except ValueError:
        return None
    if not resolved.is_file() or resolved.is_symlink():
        return None
    if resolved.stat().st_size > transport.MAX_FILE_OFFER_BYTES:
        return None
    return resolved


async def _offer_paths(
    service: Any,
    session: Any,
    root: Path,
    paths: Any,
    caption: Any,
) -> str:
    del caption
    if not isinstance(paths, list) or not paths or len(paths) > MAX_SERVE_PATHS:
        return json.dumps({"ok": False, "error": "invalid_paths"})
    resolved = []
    for value in paths:
        path = _safe_path(root, value)
        if path is None:
            return json.dumps({"ok": False, "error": "invalid_path"})
        resolved.append(path)
    offered = []
    for path in resolved:
        try:
            size = path.stat().st_size
        except OSError:
            return json.dumps({"ok": False, "error": "unreadable"})
        try:
            digest = await asyncio.to_thread(_sha256_file, path)
        except OSError:
            return json.dumps({"ok": False, "error": "unreadable"})
        file_id = secrets.token_hex(12)
        offer = SimpleNamespace(
            id=file_id,
            path=path,
            name=path.name,
            mime="application/octet-stream",
            size=size,
            sha256=digest,
        )
        service.file_offers.add(session.client_key, offer)
        emitted = await session.emit_file_ref(
            file_id, path.name, offer.mime, size, digest
        )
        if not emitted:
            return json.dumps({"ok": False, "error": "unsupported"})
        offered.append({"name": path.name, "size": size})
    return json.dumps({"ok": True, "offered": offered})


def register_serve_files(ctx: Any, service: Any, root: Optional[Path]) -> bool:
    """Register ``serve_files`` when a readable served root is configured."""
    if root is None:
        return False
    register_tool = getattr(ctx, "register_tool", None)
    if not callable(register_tool):
        return False

    async def _serve_files(args: dict, **kwargs: Any) -> str:
        session_id = kwargs.get("session_id") or kwargs.get("conversation_id") or ""
        session = service.find_ui_session(session_id)
        if session is None or session.terminal or session.cancelled:
            return json.dumps({"ok": False, "error": "no_active_stream"})
        try:
            return await _offer_paths(
                service,
                session,
                root,
                (args or {}).get("paths"),
                (args or {}).get("caption"),
            )
        except Exception as exc:
            logger.debug("ygg serve_files failed: %s", type(exc).__name__)
            return json.dumps({"ok": False, "error": "internal_error"})

    try:
        registration = register_tool(
            name=SERVE_FILES_TOOL_NAME,
            toolset="ygg",
            schema=_SERVE_FILES_SCHEMA,
            handler=_serve_files,
            is_async=True,
            default_platforms=(PLATFORM_NAME,),
        )
    except Exception as exc:
        logger.debug("ygg serve_files skipped: %s", type(exc).__name__)
        return False
    return registration is not None
