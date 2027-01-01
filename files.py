"""serve_files tool and the per-client offer registry."""

from __future__ import annotations

import asyncio
import logging
import mimetypes
import os
import secrets
import time
from collections import OrderedDict
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Optional

from hermes_channel_common import preview as _preview

try:
    from . import _sibling
except ImportError:
    import _sibling

    _sibling_path = getattr(_sibling, "__file__", None)
    if _sibling_path is None or (
        Path(_sibling_path).resolve().parent
        != Path(__file__).resolve().parent
    ):
        raise ImportError(
            "refusing to load _sibling from outside the plugin directory"
        ) from None

transport = _sibling.import_sibling("transport", __package__, __file__)
_tools_names = _sibling.import_sibling("tools_names", __package__, __file__)
PLATFORM_NAME = _tools_names.PLATFORM_NAME
registered_tool_name = _tools_names.registered_tool_name
results = _sibling.import_sibling("results", __package__, __file__)
_hashing = _sibling.import_sibling("hashing", __package__, __file__)
_sha256_file = _hashing.sha256_file

logger = logging.getLogger(__name__)

SERVE_FILES_TOOL_NAME = registered_tool_name("serve_files")
MAX_SERVE_PATHS = 10
MAX_CAPTION = 2000
MAX_OFFERS_PER_CLIENT = 32
OFFER_TTL_SECONDS = 15 * 60.0
MIME_DEFAULT = "application/octet-stream"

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
    """Per-client bounded offers with a retention TTL; eviction stays local."""

    def __init__(
        self,
        max_offers: int = MAX_OFFERS_PER_CLIENT,
        *,
        ttl: float = OFFER_TTL_SECONDS,
        clock: Any = time.monotonic,
    ) -> None:
        self.max_offers = max_offers
        self.ttl = ttl
        self._clock = clock
        self._offers: dict[str, OrderedDict[str, tuple[float, Any]]] = {}

    def add(self, client_key: str, offer: Any) -> bool:
        owned = self._offers.setdefault(client_key, OrderedDict())
        while len(owned) >= self.max_offers:
            owned.popitem(last=False)
        owned[offer.id] = (self._clock(), offer)
        return True

    def get(self, client_key: str, file_id: str) -> Optional[Any]:
        owned = self._offers.get(client_key)
        if owned is None:
            return None
        entry = owned.get(file_id)
        if entry is None:
            return None
        created, offer = entry
        if self._clock() - created > self.ttl:
            del owned[file_id]
            if not owned:
                self._offers.pop(client_key, None)
            return None
        return offer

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


def _guess_mime(name: str) -> str:
    guessed, _ = mimetypes.guess_type(name)
    if not guessed:
        return MIME_DEFAULT
    if any(ord(char) < 0x20 or ord(char) == 0x7F for char in guessed):
        return MIME_DEFAULT
    return guessed[:255] or MIME_DEFAULT


async def _preview_for(path: Path, mime: str) -> Optional[str]:
    """Bounded JPEG preview for supported raster images; failures omit it."""
    try:
        if mime not in _preview.SUPPORTED_PREVIEW_MIMES:
            return None
        preview = await asyncio.to_thread(_preview.image_preview_base64, path, mime)
    except Exception:
        return None
    return preview if isinstance(preview, str) and preview else None


async def _offer_paths(
    service: Any,
    session: Any,
    root: Path,
    paths: Any,
    caption: Any,
) -> str:
    del caption
    if not isinstance(paths, list) or not paths or len(paths) > MAX_SERVE_PATHS:
        return results.error("invalid_paths")
    resolved = []
    for value in paths:
        path = _safe_path(root, value)
        if path is None:
            return results.error("invalid_path")
        resolved.append(path)
    offered = []
    for path in resolved:
        try:
            size = path.stat().st_size
        except OSError:
            return results.error("unreadable")
        try:
            digest = await asyncio.to_thread(_sha256_file, path)
        except OSError:
            return results.error("unreadable")
        mime = _guess_mime(path.name)
        preview = await _preview_for(path, mime)
        file_id = secrets.token_hex(12)
        offer = SimpleNamespace(
            id=file_id,
            path=path,
            name=path.name,
            mime=mime,
            size=size,
            sha256=digest,
        )
        service.file_offers.add(session.client_key, offer)
        if preview:
            emitted = await session.emit_file_ref(
                file_id, path.name, mime, size, digest, preview=preview
            )
        else:
            emitted = await session.emit_file_ref(
                file_id, path.name, mime, size, digest
            )
        if not emitted:
            return results.error("unsupported")
        offered.append({"name": path.name, "size": size})
    return results.ok(offered=offered)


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
            return results.error("no_active_stream")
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
            return results.error("internal_error")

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
