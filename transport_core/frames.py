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
import re
import sys
from datetime import datetime
from typing import Any, Iterable, Optional

try:
    from ..tools_names import UI_TOOL_NAMES
except ImportError:
    from tools_names import UI_TOOL_NAMES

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
    }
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
