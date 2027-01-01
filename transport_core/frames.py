"""Frame codec, bounded builders, validators, and shared protocol constants.

Hermes-free by construction: the transport package must stay importable
without the gateway stack.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import json
import logging
import math
import re
import sys
from datetime import datetime
from typing import Any, Iterable, Optional

try:
    from .. import _sibling
except ImportError:
    import _sibling

_tools_names = _sibling.import_sibling("tools_names", __package__, __file__)
UI_TOOL_NAMES = _tools_names.UI_TOOL_NAMES

logger = logging.getLogger("transport." + __name__.rpartition(".")[2])

PROTOCOL = 1
DEFAULT_SESSION_ID = "default"

MAX_FRAME_BYTES = 64 * 1024
MAX_TOOL_FRAME_BYTES = 16 * 1024
MAX_UI_FRAME_BYTES = 256 * 1024
MAX_METADATA_BYTES = 4096
MAX_DELTA_BYTES = 16 * 1024
UI_TOOL_MODES = frozenset(UI_TOOL_NAMES)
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
DEFAULT_CLIENT_STOP_TIMEOUT = 5.0
MIN_TURN_TIMEOUT = 1.0
MAX_TURN_TIMEOUT = 86400.0
DEFAULT_PUBLIC_PORT = 4242
DEFAULT_LOCAL_PORT = 0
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
ERR_MANAGED_FILES_UNAVAILABLE = "managed_files_unavailable"
ERR_INVALID_PATH = "invalid_path"
ERR_PATH_FORBIDDEN = "path_forbidden"
ERR_NOT_FOUND = "not_found"
ERR_NOT_A_FILE = "not_a_file"
ERR_NOT_A_DIRECTORY = "not_a_directory"
ERR_CONFLICT = "conflict"
ERR_DIRECTORY_NOT_EMPTY = "directory_not_empty"
ERR_FILE_TOO_LARGE = "file_too_large"
ERR_IO_ERROR = "io_error"

MAX_FILE_OFFER_BYTES = 256 * 1024 * 1024 * 1024
MAX_FILE_REF_BYTES = 64 * 1024
FILE_REF_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
FILE_REF_NAME_MAX = 255
FILE_REF_MIME_MAX = 255
FILE_REF_PREVIEW_MAX_CHARS = 32768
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
MAX_MODEL_MODE_NAME = 32
MAX_MODES_PER_MODEL = 8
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
        ERR_MANAGED_FILES_UNAVAILABLE,
        ERR_INVALID_PATH,
        ERR_PATH_FORBIDDEN,
        ERR_NOT_FOUND,
        ERR_NOT_A_FILE,
        ERR_NOT_A_DIRECTORY,
        ERR_CONFLICT,
        ERR_DIRECTORY_NOT_EMPTY,
        ERR_FILE_TOO_LARGE,
        ERR_IO_ERROR,
    }
)

MANAGED_FILES_ERROR_CODES = frozenset(
    {
        ERR_INVALID_PATH,
        ERR_PATH_FORBIDDEN,
        ERR_NOT_FOUND,
        ERR_NOT_A_FILE,
        ERR_NOT_A_DIRECTORY,
        ERR_CONFLICT,
        ERR_DIRECTORY_NOT_EMPTY,
        ERR_FILE_TOO_LARGE,
        ERR_IO_ERROR,
    }
)

MANAGED_FILES_FEATURE = "managed-files"
MAX_MANAGED_FILE_BYTES = 100 * 1024 * 1024
MAX_FILES_FRAME_BYTES = 256 * 1024
MAX_FILES_LISTING_ENTRIES = 1000
FILES_STREAM_CHUNK_BYTES = 256 * 1024
FILES_TRANSFER_IDLE_TIMEOUT = 30.0
MAX_FILES_PATH_BYTES = 4096
MANAGED_FILES_REQUEST_TYPES = frozenset(
    {"files_list", "files_read", "files_upload", "files_mkdir", "files_delete"}
)

PUBLIC_KEY_RE = re.compile(r"^[0-9a-f]{64}$")
SESSION_ID_RE = re.compile(r"^(?!.*\.\.)[A-Za-z0-9_.-]{1,128}$")
PRIVATE_KEY_RE = re.compile(r"^[0-9a-fA-F]{128}$")
PEER_SCHEMES = frozenset({"tcp", "tls", "quic", "ws", "wss", "socks"})
SIGNED_HELLO_PREFIX = "hermes-ygg-hello/1"
SERVER_FEATURES = (
    "models",
    "model_modes",
    "commands",
    "attachments",
    "generative-ui",
    "ui-control",
    "session-delete",
    "file-transfer",
    "file-transfer-binary",
    MANAGED_FILES_FEATURE,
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
    cleaned_models = [
        model
        for model in models
        if isinstance(model, str) and 0 < len(model) <= MAX_MODEL_ID
    ]
    row = {
        "slug": slug,
        "name": name,
        "models": cleaned_models,
        "total_models": total_models,
        "is_current": is_current,
    }
    modes = clean_model_modes(entry.get("modes"), cleaned_models)
    if modes:
        row["modes"] = modes
    return row


def clean_model_modes(raw: Any, models: list) -> Optional[dict]:
    """Bounded per-model modes mapping; invalid entries drop, not the row."""
    if not isinstance(raw, dict):
        return None
    listed = set(models)
    cleaned: dict = {}
    for model, modes in raw.items():
        if not isinstance(model, str) or model not in listed:
            continue
        if not isinstance(modes, (list, tuple)):
            continue
        names = [
            name
            for name in modes
            if isinstance(name, str) and 0 < len(name) <= MAX_MODEL_MODE_NAME
        ]
        if names:
            cleaned[model] = names[:MAX_MODES_PER_MODEL]
    return cleaned or None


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
    current_mode = catalog.get("current_mode")
    current_mode = (
        current_mode[:MAX_MODEL_MODE_NAME]
        if isinstance(current_mode, str)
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
    if current_mode:
        frame["current_mode"] = current_mode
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


def _valid_file_preview(preview: Any) -> bool:
    if not isinstance(preview, str) or not preview:
        return False
    if len(preview) > FILE_REF_PREVIEW_MAX_CHARS:
        return False
    if any(character.isspace() for character in preview):
        return False
    try:
        decoded = base64.b64decode(preview, validate=True)
    except (binascii.Error, ValueError):
        return False
    if not decoded:
        return False
    return base64.b64encode(decoded).decode("ascii") == preview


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
    if "preview" in frame and not _valid_file_preview(frame["preview"]):
        return False
    try:
        return len(encode_frame(frame)) <= MAX_FILE_REF_BYTES
    except (TypeError, ValueError):
        return False


def file_ref_frame(
    frame_id: str,
    name: str,
    mime: str,
    size: int,
    sha256: Optional[str] = None,
    preview: Optional[str] = None,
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
    if preview is not None:
        frame["preview"] = preview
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


def file_get_from_frame(frame: dict) -> Optional[tuple[str, int]]:
    """Return ``(file_id, offset)`` for a decoded ``file_get`` frame, else None."""
    if frame.get("type") != "file_get":
        return None
    file_id = frame.get("file_id")
    offset = frame.get("offset")
    if not isinstance(file_id, str) or not FILE_REF_ID_RE.match(file_id):
        raise PromptError(ERR_INVALID_PROMPT)
    if type(offset) is not int or offset < 0:
        raise PromptError(ERR_INVALID_PROMPT)
    return file_id, offset


def parse_file_get(raw: bytes) -> Optional[tuple[str, int]]:
    """Return ``(file_id, offset)`` for a ``file_get`` frame, else None."""
    return file_get_from_frame(decode_frame(raw))


def _files_path_text(value: Any) -> Optional[str]:
    if not isinstance(value, str) or not value or "\x00" in value:
        return None
    try:
        encoded = value.encode("utf-8")
    except UnicodeEncodeError:
        return None
    if len(encoded) > MAX_FILES_PATH_BYTES:
        return None
    return value


def _parse_files_request_path(frame: dict, *, optional: bool) -> Optional[str]:
    if "path" not in frame:
        if optional:
            return None
        raise PromptError(ERR_INVALID_PROMPT)
    value = frame["path"]
    if not isinstance(value, str):
        raise PromptError(ERR_INVALID_PROMPT)
    try:
        encoded = value.encode("utf-8")
    except UnicodeEncodeError:
        raise PromptError(ERR_INVALID_PATH) from None
    if b"\x00" in encoded or len(encoded) > MAX_FILES_PATH_BYTES:
        raise PromptError(ERR_INVALID_PATH)
    return value


def files_request_from_frame(frame: Any) -> Optional[dict]:
    """Parse one decoded managed-files request, or None for other frames."""
    if not isinstance(frame, dict):
        raise PromptError(ERR_INVALID_PROMPT)
    frame_type = frame.get("type")
    if not isinstance(frame_type, str):
        raise PromptError(ERR_INVALID_PROMPT)
    if frame_type not in MANAGED_FILES_REQUEST_TYPES:
        if frame_type.startswith("files_"):
            raise PromptError(ERR_INVALID_PROMPT)
        return None
    if frame_type == "files_list":
        path = _parse_files_request_path(frame, optional=True)
        return {"type": frame_type, "path": path}
    path = _parse_files_request_path(frame, optional=False)
    if frame_type == "files_read":
        return {"type": frame_type, "path": path}
    if frame_type == "files_mkdir":
        return {"type": frame_type, "path": path}
    if frame_type == "files_upload":
        if "size" not in frame:
            raise PromptError(ERR_INVALID_PROMPT)
        size = frame["size"]
        if type(size) is not int or size <= 0:
            raise PromptError(ERR_INVALID_PROMPT)
        if size > MAX_MANAGED_FILE_BYTES:
            raise PromptError(ERR_FILE_TOO_LARGE)
        return {"type": frame_type, "path": path, "size": size}
    recursive = frame.get("recursive")
    if not isinstance(recursive, bool):
        raise PromptError(ERR_INVALID_PROMPT)
    return {"type": frame_type, "path": path, "recursive": recursive}


def parse_files_request(raw: bytes) -> Optional[dict]:
    """Parse one newline-free managed-files request line, or None."""
    if len(raw) > MAX_FRAME_BYTES:
        raise PromptError(ERR_PROMPT_TOO_LARGE, "files request exceeds the size limit")
    return files_request_from_frame(decode_frame(raw))


def _encoded_fits(frame: Any, limit: int) -> bool:
    try:
        return len(encode_frame(frame)) <= limit
    except (TypeError, ValueError):
        return False


def _json_byte_len(value: Any) -> Optional[int]:
    try:
        return len(
            json.dumps(
                value, separators=(",", ":"), ensure_ascii=False
            ).encode("utf-8")
        )
    except (TypeError, ValueError):
        return None


def _valid_mime_type(value: Any) -> bool:
    return (
        isinstance(value, str)
        and bool(value)
        and not any(ord(char) < 32 or ord(char) == 127 for char in value)
    )


def _clean_files_entry(entry: Any) -> Optional[dict]:
    if not isinstance(entry, dict):
        return None
    if not all(
        key in entry
        for key in ("name", "path", "is_directory", "size", "mtime", "mime_type")
    ):
        return None
    name = entry.get("name")
    path = _files_path_text(entry.get("path"))
    is_directory = entry.get("is_directory")
    size = entry.get("size")
    mtime = entry.get("mtime")
    mime_type = entry.get("mime_type")
    if not isinstance(name, str) or not name or "\x00" in name:
        return None
    if path is None or not isinstance(is_directory, bool):
        return None
    if size is not None and (
        type(size) is not int or size < 0
    ):
        return None
    if mtime is not None and (
        isinstance(mtime, bool)
        or not isinstance(mtime, (int, float))
        or not math.isfinite(mtime)
    ):
        return None
    if mime_type is not None and not _valid_mime_type(mime_type):
        return None
    cleaned = {
        "name": name,
        "path": path,
        "is_directory": is_directory,
        "size": size,
        "mtime": mtime,
        "mime_type": mime_type,
    }
    if "broken_link" in entry:
        broken = entry["broken_link"]
        if not isinstance(broken, bool):
            return None
        cleaned["broken_link"] = broken
    return cleaned


def _clean_files_root(root: Any) -> Optional[dict]:
    if not isinstance(root, dict):
        return None
    label = root.get("label")
    path = _files_path_text(root.get("path"))
    if not isinstance(label, str) or not label or "\x00" in label:
        return None
    if path is None:
        return None
    return {"label": label, "path": path}


def _files_listing_fields(listing: Any) -> Optional[dict]:
    if not isinstance(listing, dict):
        return None
    if not all(
        key in listing
        for key in ("path", "parent", "can_change_path", "roots", "entries")
    ):
        return None
    path = _files_path_text(listing.get("path"))
    if path is None:
        return None
    parent = listing.get("parent")
    if parent is not None:
        parent = _files_path_text(parent)
        if parent is None:
            return None
    can_change_path = listing.get("can_change_path")
    if not isinstance(can_change_path, bool):
        return None
    raw_roots = listing.get("roots")
    if not isinstance(raw_roots, (list, tuple)):
        return None
    roots = []
    for raw_root in raw_roots:
        root = _clean_files_root(raw_root)
        if root is None:
            return None
        roots.append(root)
    if not roots:
        return None
    if "truncated" in listing and not isinstance(listing["truncated"], bool):
        return None
    raw_entries = listing.get("entries")
    if not isinstance(raw_entries, (list, tuple)):
        return None
    return {
        "path": path,
        "parent": parent,
        "can_change_path": can_change_path,
        "roots": roots,
        "raw_entries": raw_entries,
    }


def files_list_frame(listing: Any) -> Optional[dict]:
    """Bounded ``files_list`` frame, or None when the listing is malformed."""
    fields = _files_listing_fields(listing)
    if fields is None:
        return None
    raw_entries = fields.pop("raw_entries")
    input_truncated = listing.get("truncated") is True
    entries: list[dict] = []
    for raw_entry in raw_entries:
        cleaned = _clean_files_entry(raw_entry)
        if cleaned is None:
            return None
        entries.append(cleaned)
    base = {"type": "files_list", **fields, "entries": []}
    try:
        base_len = len(encode_frame(base))
    except (TypeError, ValueError):
        return None
    if base_len > MAX_FILES_FRAME_BYTES:
        return None
    max_count = min(len(entries), MAX_FILES_LISTING_ENTRIES)
    entry_lens: list[int] = []
    for entry in entries[:max_count]:
        length = _json_byte_len(entry)
        if length is None:
            return None
        entry_lens.append(length)
    total_cost = sum(entry_lens) + max(max_count - 1, 0)
    if (
        not input_truncated
        and max_count == len(entries)
        and base_len + total_cost <= MAX_FILES_FRAME_BYTES
    ):
        selected = entries
        truncated = False
    else:
        truncated = True
        budget = MAX_FILES_FRAME_BYTES - base_len - 17
        if budget < 0:
            return None
        selected = []
        used = 0
        for entry, length in zip(entries[:max_count], entry_lens):
            cost = length + (1 if selected else 0)
            if used + cost > budget:
                break
            selected.append(entry)
            used += cost
    frame = {"type": "files_list", **fields, "entries": selected}
    if truncated:
        frame["truncated"] = True
    try:
        if len(encode_frame(frame)) > MAX_FILES_FRAME_BYTES:
            return None
    except (TypeError, ValueError):
        return None
    return frame


def validate_files_list(frame: Any) -> bool:
    """Validate a ``files_list`` frame against the protocol bounds."""
    if not isinstance(frame, dict) or frame.get("type") != "files_list":
        return False
    fields = _files_listing_fields(frame)
    if fields is None:
        return False
    entries = fields.pop("raw_entries")
    if len(entries) > MAX_FILES_LISTING_ENTRIES:
        return False
    for entry in entries:
        if _clean_files_entry(entry) is None:
            return False
    if "truncated" in frame and not isinstance(frame["truncated"], bool):
        return False
    return _encoded_fits(frame, MAX_FILES_FRAME_BYTES)


def files_read_start_frame(
    path: Any, name: Any, size: Any, mime_type: Any
) -> Optional[dict]:
    """``files_read_start`` header for a readable file, or None."""
    path_text = _files_path_text(path)
    if path_text is None:
        return None
    if not isinstance(name, str) or not name or "\x00" in name:
        return None
    if type(size) is not int or not 0 <= size <= MAX_MANAGED_FILE_BYTES:
        return None
    if not _valid_mime_type(mime_type):
        return None
    frame = {
        "type": "files_read_start",
        "path": path_text,
        "name": name,
        "size": size,
        "mime_type": mime_type,
    }
    return frame if _encoded_fits(frame, MAX_FRAME_BYTES) else None


def validate_files_read_start(frame: Any) -> bool:
    if not isinstance(frame, dict) or frame.get("type") != "files_read_start":
        return False
    return (
        files_read_start_frame(
            frame.get("path"),
            frame.get("name"),
            frame.get("size"),
            frame.get("mime_type"),
        )
        is not None
        and _encoded_fits(frame, MAX_FRAME_BYTES)
    )


def files_upload_ready_frame(path: Any) -> Optional[dict]:
    path_text = _files_path_text(path)
    if path_text is None:
        return None
    frame = {"type": "files_upload_ready", "path": path_text}
    return frame if _encoded_fits(frame, MAX_FRAME_BYTES) else None


def validate_files_upload_ready(frame: Any) -> bool:
    if not isinstance(frame, dict) or frame.get("type") != "files_upload_ready":
        return False
    return _files_path_text(frame.get("path")) is not None and _encoded_fits(
        frame, MAX_FRAME_BYTES
    )


def _entry_frame_frame(
    frame_type: str, path: Any, entry: Any
) -> Optional[dict]:
    path_text = _files_path_text(path)
    cleaned = _clean_files_entry(entry)
    if path_text is None or cleaned is None:
        return None
    frame = {"type": frame_type, "path": path_text, "entry": cleaned}
    return frame if _encoded_fits(frame, MAX_FRAME_BYTES) else None


def _validate_entry_frame(frame: Any, frame_type: str) -> bool:
    if not isinstance(frame, dict) or frame.get("type") != frame_type:
        return False
    if _files_path_text(frame.get("path")) is None:
        return False
    if "entry" not in frame or _clean_files_entry(frame["entry"]) is None:
        return False
    return _encoded_fits(frame, MAX_FRAME_BYTES)


def files_upload_frame(path: Any, entry: Any) -> Optional[dict]:
    return _entry_frame_frame("files_upload", path, entry)


def validate_files_upload(frame: Any) -> bool:
    return _validate_entry_frame(frame, "files_upload")


def files_mkdir_frame(path: Any, entry: Any) -> Optional[dict]:
    return _entry_frame_frame("files_mkdir", path, entry)


def validate_files_mkdir(frame: Any) -> bool:
    return _validate_entry_frame(frame, "files_mkdir")


def files_delete_frame(path: Any, deleted: Any = True) -> Optional[dict]:
    path_text = _files_path_text(path)
    if path_text is None or deleted is not True:
        return None
    frame = {"type": "files_delete", "path": path_text, "deleted": True}
    return frame if _encoded_fits(frame, MAX_FRAME_BYTES) else None


def validate_files_delete(frame: Any) -> bool:
    if not isinstance(frame, dict) or frame.get("type") != "files_delete":
        return False
    if frame.get("deleted") is not True:
        return False
    return files_delete_frame(frame.get("path")) is not None and _encoded_fits(
        frame, MAX_FRAME_BYTES
    )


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


_FACADE_NAME = (
    f"{__package__.rsplit('.', 1)[0]}.transport"
    if __package__ and "." in __package__
    else "transport"
)


def live(name: str, default: Any) -> Any:
    """Read a module constant from the ``transport`` facade.

    Tests and operators patch ``transport.REQUEST_TIMEOUT`` and friends; the
    split modules consult the facade so those patches keep working.
    """
    module = sys.modules.get(_FACADE_NAME)
    if module is None:
        return default
    return getattr(module, name, default)
