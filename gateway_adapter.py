"""Hermes platform adapter for the Yggdrasil channel plugin.

All Hermes imports happen inside ``register`` and the lazy adapter factory so
the module (and ``transport.py``) stay usable without Hermes installed.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import dataclasses
import hashlib
import inspect
import json
import logging
import math
import re
import secrets
import threading
import time
import types
from collections import deque
from collections.abc import Mapping
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Optional

try:
    from . import transport
except ImportError:
    import transport

    _transport_path = getattr(transport, "__file__", None)
    if _transport_path is None or (
        Path(_transport_path).resolve().parent != Path(__file__).resolve().parent
    ):
        raise ImportError(
            "refusing to load transport from outside the plugin directory"
        ) from None

try:
    from . import files
except ImportError:
    import files

try:
    from . import results
except ImportError:
    import results

try:
    from .tools_names import PLATFORM_NAME, UI_TOOL_NAMES, base_tool_name
except ImportError:
    from tools_names import PLATFORM_NAME, UI_TOOL_NAMES, base_tool_name

_base_tool_name = base_tool_name

logger = logging.getLogger(__name__)

PLATFORM_LABEL = "Yggdrasil Channel"
PLATFORM_HINT = (
    "Clients reach this node over the public Yggdrasil network with a dial "
    "ticket from /ygg_info and authenticate with a signed hello using an "
    "allowlisted Ed25519 public key."
)

METADATA_SCHEMA = 1
CLARIFY_SKIP_VALUE = "__ygg_clarify_skip__"
CLARIFY_CANCEL_VALUE = "__ygg_clarify_cancel__"
TOOL_ARG_MAX_BYTES = 15 * 1024
TOOL_ARG_STRING_MAX = 2048
TOOL_ARG_KEYS_MAX = 24
TOOL_ARG_ITEMS_MAX = 24
TOOL_ARG_DEPTH_MAX = 4
TOOL_ARG_UI_MAX_BYTES = 250 * 1024
TOOL_ARG_UI_STRING_MAX = 200 * 1024
TOOL_ARG_UI_KEYS_MAX = 256
TOOL_ARG_UI_ITEMS_MAX = 256
TOOL_ARG_UI_DEPTH_MAX = 16
TOOL_MATCH_PREFIX = 24
TOOL_MATCH_MIN = 8
TOOL_ANNOUNCED_MAX = 256
TOOL_HISTORY_MESSAGES = 12
TOOL_PENDING_MAX = 32
TOOL_PENDING_TTL = 300.0

_TOOL_SECRET_KEY_PARTS = (
    "token",
    "secret",
    "password",
    "passwd",
    "api_key",
    "apikey",
    "authorization",
    "cookie",
    "credential",
    "private_key",
    "access_key",
    "client_secret",
    "session_key",
    "ticket",
)
_TOOL_OMIT_KEYS = frozenset(
    {
        "content",
        "file_content",
        "new_content",
        "old_content",
        "new_str",
        "old_str",
        "new_string",
        "old_string",
        "new_text",
        "old_text",
        "file_text",
        "text_content",
        "patch",
        "diff",
        "data",
        "body",
        "stdin",
        "base64",
        "blob",
        "bytes",
        "image",
        "image_data",
        "audio",
        "video",
        "file",
        "files",
        "attachments",
        "ticket",
    }
)
_TOOL_SECRET_VALUE_PATTERNS = (
    re.compile(
        r"(?i)\b(?:api[_-]?key|secret|token|password|passwd|authorization|bearer)"
        r"\b\s*[:=]\s*[\"']?[A-Za-z0-9_\-./+=]{8,}"
    ),
    re.compile(r"\bsk-[A-Za-z0-9_-]{10,}\b"),
    re.compile(r"\bghp_[A-Za-z0-9]{20,}\b"),
    re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{10,}\b"),
    re.compile(r"\bAKIA[0-9A-Z]{16}\b"),
    re.compile(r"\bAIza[0-9A-Za-z_-]{20,}\b"),
)
_FILE_TOOL_NAMES = frozenset({"read_file", "write_file"})
_READ_PATH_KEYS = ("path", "file", "filepath", "file_path")
_FILE_MARKER_RE = re.compile(
    r"^\s*(?:[^\w\s]+(?:\s*[^\w\s]+)*\s*)?"
    r"(read_file|write_file|Reading|Writing)(?![A-Za-z0-9_])"
)
_READ_LINE_SUFFIX_RE = re.compile(r"\s+L\d+(?:-\d+)?$")
_PRESENT_PROGRESS_RE = re.compile(r"\bpresent(?:\.\.\.|…)(?:\s|$)")
IMAGE_MIME_TYPES = frozenset({"image/png", "image/jpeg", "image/gif", "image/webp"})


class ResponseRouter:
    """Converts cumulative Hermes content into append-only deltas."""

    def __init__(self) -> None:
        self._last: dict[str, str] = {}
        self._terminal: set[str] = set()

    def reset(self, chat_id: str) -> None:
        self.release(chat_id)

    def release(self, chat_id: str) -> None:
        self._last.pop(chat_id, None)
        self._terminal.discard(chat_id)

    def clear(self) -> None:
        self._last.clear()
        self._terminal.clear()

    def is_terminal(self, chat_id: str) -> bool:
        return chat_id in self._terminal

    def mark_terminal(self, chat_id: str) -> bool:
        if chat_id in self._terminal:
            return False
        self._terminal.add(chat_id)
        return True

    def consume(self, chat_id: str, content: str, *, final: bool = False) -> str:
        if chat_id in self._terminal:
            return ""
        previous = self._last.get(chat_id, "")
        if content == previous:
            delta = ""
        elif content.startswith(previous):
            delta = content[len(previous) :]
            self._last[chat_id] = content
        elif previous.startswith(content):
            if not final:
                return ""
            delta = ""
            self._last[chat_id] = content
        else:
            delta = content
            self._last[chat_id] = content
        return delta


def _oneline_text(text: str) -> str:
    return " ".join(str(text).split())


def _is_secret_key(name: str) -> bool:
    normalized = str(name).lower().replace("-", "_")
    return any(part in normalized for part in _TOOL_SECRET_KEY_PARTS)


def _clip_utf8(text: str, limit: int) -> str:
    encoded = text.encode("utf-8")
    if len(encoded) <= limit:
        return text
    return encoded[:limit].decode("utf-8", "ignore") + "\u2026"


def _redact_secret_values(text: str) -> str:
    for pattern in _TOOL_SECRET_VALUE_PATTERNS:
        text = pattern.sub("[redacted]", text)
    return text


def _bound_tool_value(
    value: Any,
    depth: int,
    truncated: list[bool],
    *,
    ui_mode: bool = False,
) -> Any:
    depth_max = TOOL_ARG_UI_DEPTH_MAX if ui_mode else TOOL_ARG_DEPTH_MAX
    string_max = TOOL_ARG_UI_STRING_MAX if ui_mode else TOOL_ARG_STRING_MAX
    keys_max = TOOL_ARG_UI_KEYS_MAX if ui_mode else TOOL_ARG_KEYS_MAX
    items_max = TOOL_ARG_UI_ITEMS_MAX if ui_mode else TOOL_ARG_ITEMS_MAX
    if depth > depth_max:
        truncated[0] = True
        return "[truncated]"
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if math.isfinite(value):
            return value
        truncated[0] = True
        return "[unsupported]"
    if isinstance(value, str):
        clipped = _clip_utf8(value, string_max)
        redacted = _redact_secret_values(clipped)
        if redacted != value:
            truncated[0] = True
        return redacted
    if isinstance(value, Mapping):
        result: dict[str, Any] = {}
        for index, (key, item) in enumerate(value.items()):
            if index >= keys_max:
                truncated[0] = True
                break
            name = str(key)[:128]
            normalized = name.lower().replace("-", "_")
            if normalized in _TOOL_OMIT_KEYS and not ui_mode:
                result[name] = "[omitted]"
                truncated[0] = True
            elif _is_secret_key(name):
                result[name] = "[redacted]"
                truncated[0] = True
            else:
                result[name] = _bound_tool_value(
                    item, depth + 1, truncated, ui_mode=ui_mode
                )
        return result
    if isinstance(value, (list, tuple)):
        result_list = []
        for index, item in enumerate(value):
            if index >= items_max:
                truncated[0] = True
                break
            result_list.append(
                _bound_tool_value(item, depth + 1, truncated, ui_mode=ui_mode)
            )
        return result_list
    truncated[0] = True
    return "[unsupported]"


def _reject_json_constant(value: str) -> None:
    raise ValueError(f"non-finite JSON constant: {value}")


def _json_size(value: Any) -> int:
    return len(
        json.dumps(
            value, ensure_ascii=False, separators=(",", ":"), allow_nan=False
        ).encode("utf-8")
    )


def _bound_tool_arguments(
    arguments: Any, tool_name: str = ""
) -> Optional[tuple[dict, bool]]:
    """Return ``(object, truncated)`` or None when no safe object can be built."""
    if not isinstance(arguments, Mapping):
        return None
    ui_mode = _base_tool_name(tool_name) in UI_TOOL_NAMES
    limit = TOOL_ARG_UI_MAX_BYTES if ui_mode else TOOL_ARG_MAX_BYTES
    truncated = [False]
    bounded = _bound_tool_value(arguments, 0, truncated, ui_mode=ui_mode)
    if not isinstance(bounded, dict):
        return None
    for key in list(bounded):
        try:
            size = _json_size(bounded[key])
        except (TypeError, ValueError):
            return None
        if size > limit:
            bounded[key] = "[truncated]"
            truncated[0] = True
    while bounded:
        try:
            total = _json_size(bounded)
        except (TypeError, ValueError):
            return None
        if total <= limit:
            break
        if (
            ui_mode
            and isinstance(bounded.get("content"), str)
            and bounded["content"] != "[truncated]"
        ):
            bounded["content"] = "[truncated]"
        elif (
            ui_mode
            and "components" in bounded
            and bounded["components"] != "[truncated]"
        ):
            bounded["components"] = "[truncated]"
        else:
            bounded.popitem()
        truncated[0] = True
    if not bounded and arguments:
        return None
    return bounded, truncated[0]


def _agent_history(agent: Any) -> list:
    best: list = []
    for name in (
        "_session_messages",
        "messages",
        "_messages",
        "conversation_history",
        "_conversation_history",
        "history",
    ):
        value = _read_field(agent, name)
        if isinstance(value, list) and len(value) > len(best):
            best = value
    return best


def _tool_call_record(call: Any) -> Optional[dict]:
    function = _read_field(call, "function")
    name = _read_field(function, "name")
    if name is None:
        name = _read_field(call, "name", "tool_name")
    raw_arguments = _read_field(function, "arguments")
    if raw_arguments is None:
        raw_arguments = _read_field(call, "arguments", "args")
    if isinstance(raw_arguments, str):
        try:
            raw_arguments = json.loads(
                raw_arguments, parse_constant=_reject_json_constant
            )
        except (TypeError, ValueError, RecursionError):
            return None
    if not isinstance(raw_arguments, Mapping):
        return None
    if not isinstance(name, str) or not name:
        return None
    identifier = _read_field(call, "id", "tool_call_id")
    return {
        "id": identifier if isinstance(identifier, str) else "",
        "name": _base_tool_name(name),
        "arguments": dict(raw_arguments),
    }


def _recent_tool_calls(messages: list) -> list[dict]:
    records: list[dict] = []
    start = max(0, len(messages) - TOOL_HISTORY_MESSAGES)
    for index in range(len(messages) - 1, -1, -1):
        message = messages[index]
        if isinstance(message, Mapping) and message.get("role") == "user":
            start = max(start, index + 1)
            break
    for message in messages[start:]:
        if not isinstance(message, Mapping) or message.get("role") != "assistant":
            continue
        calls = _read_field(message, "tool_calls")
        if not isinstance(calls, (list, tuple)):
            continue
        for call in calls:
            record = _tool_call_record(call)
            if record is not None:
                records.append(record)
    return records


def _argument_strings(value: Any, depth: int = 0) -> list[str]:
    if depth > TOOL_ARG_DEPTH_MAX:
        return []
    if isinstance(value, str):
        return [value]
    if isinstance(value, Mapping):
        strings: list[str] = []
        for item in value.values():
            strings.extend(_argument_strings(item, depth + 1))
            if len(strings) >= 16:
                break
        return strings[:16]
    if isinstance(value, (list, tuple)):
        strings = []
        for item in value:
            strings.extend(_argument_strings(item, depth + 1))
            if len(strings) >= 16:
                break
        return strings[:16]
    return []


def _line_matches_arguments(
    line: str, arguments: Mapping, strings: Optional[list[str]] = None
) -> bool:
    normalized_line = _oneline_text(line)
    if not normalized_line:
        return False
    for value in strings if strings is not None else _argument_strings(arguments):
        normalized = _oneline_text(value)
        if len(normalized) < TOOL_MATCH_MIN:
            continue
        if normalized[:TOOL_MATCH_PREFIX] in normalized_line:
            return True
    return False


def _normalized_path(value: str) -> str:
    return value.strip().replace("\\", "/")


def _leading_file_marker(text: str) -> Optional[str]:
    match = _FILE_MARKER_RE.match(text)
    return match.group(1) if match is not None else None


def _raw_file_selector(tail: str) -> Optional[str]:
    tail = tail.strip()
    if tail.startswith("("):
        body = tail[1:].strip()
        close = re.search(r"\)\s*(?:\.\.\.|…)?\s*$", body)
        if close is not None:
            body = body[: close.start()].strip()
        if body.startswith("{"):
            try:
                decoded = json.loads(body, parse_constant=_reject_json_constant)
            except (TypeError, ValueError, RecursionError):
                decoded = None
            if isinstance(decoded, Mapping):
                path = decoded.get("path")
                if isinstance(path, str):
                    return path
        path_match = re.search(
            r"\bpath\s*=\s*(?:\"([^\"]*)\"|'([^']*)'|([^,}\s]+))",
            body,
        )
        if path_match is not None:
            return next(
                (group for group in path_match.groups() if group is not None),
                None,
            )
    tail = tail.lstrip(":= ")
    if tail[:1] in ("'", '"'):
        end = tail.find(tail[0], 1)
        if end > 0:
            return tail[1:end]
    return tail or None


def _file_selector(line: str, operation: str) -> Optional[str]:
    text = _oneline_text(line)
    marker_match = _FILE_MARKER_RE.match(text)
    if marker_match is None:
        return None
    marker = marker_match.group(1)
    tail = text[marker_match.end() :].strip()
    if marker in _FILE_TOOL_NAMES:
        return _raw_file_selector(tail)
    label = "Reading" if operation == "read_file" else "Writing"
    if marker != label:
        return None
    return tail.lstrip(": ").strip() or None


def _clean_file_selector(selector: str, operation: str) -> tuple[str, bool]:
    visible = selector.strip()
    if operation == "read_file":
        visible = _READ_LINE_SUFFIX_RE.sub("", visible).rstrip()
    truncated = visible.endswith(("...", "…"))
    if truncated:
        marker_length = 1 if visible.endswith("…") else 3
        visible = visible[:-marker_length].rstrip()
    if operation == "read_file":
        visible = _READ_LINE_SUFFIX_RE.sub("", visible).rstrip()
    if len(visible) >= 2 and visible[0] == visible[-1] and visible[0] in (
        "'",
        '"',
    ):
        visible = visible[1:-1]
    return visible, truncated


def _file_selector_matches(
    operation: str, arguments: Mapping, selector: str
) -> bool:
    visible, truncated = _clean_file_selector(selector, operation)
    if len(visible) < TOOL_MATCH_MIN:
        return False
    visible = _normalized_path(visible)
    keys = _READ_PATH_KEYS if operation == "read_file" else ("path",)
    for key in keys:
        value = arguments.get(key)
        if not isinstance(value, str):
            continue
        path = _normalized_path(value)
        if not path:
            continue
        if operation == "write_file":
            if path.startswith(visible):
                return True
            continue
        if "/" not in visible:
            basename = path.rsplit("/", 1)[-1]
            matches = (
                basename.startswith(visible) if truncated else basename == visible
            )
            if matches:
                return True
        else:
            matches = path.startswith(visible) if truncated else path == visible
            if matches:
                return True
    return False


def _line_matches_record(
    line: str, record: Mapping, strings: Optional[list[str]] = None
) -> bool:
    name = record.get("name")
    arguments = record.get("arguments")
    if not isinstance(name, str) or not isinstance(arguments, Mapping):
        return False
    text = _oneline_text(line)
    marker = _leading_file_marker(text)
    if marker in _FILE_TOOL_NAMES:
        if name != marker:
            return False
        selector = _file_selector(text, name)
        return selector is not None and _file_selector_matches(
            name, arguments, selector
        )
    if marker == "Writing":
        if name != "write_file":
            return False
        selector = _file_selector(text, name)
        return selector is not None and _file_selector_matches(
            name, arguments, selector
        )
    if marker == "Reading":
        if name == "read_file":
            selector = _file_selector(text, name)
            return selector is not None and _file_selector_matches(
                name, arguments, selector
            )
        if name == "web_extract":
            return _line_matches_arguments(line, arguments, strings)
        return False
    if name in _FILE_TOOL_NAMES:
        return False
    if name == "present":
        return _PRESENT_PROGRESS_RE.search(text) is not None
    return _line_matches_arguments(line, arguments, strings)


def _tool_call_key(record: Mapping) -> str:
    identifier = record.get("id")
    if isinstance(identifier, str) and identifier:
        return f"id:{identifier}"
    return _tool_call_content_key(record)


def _tool_call_content_key(record: Mapping) -> str:
    try:
        encoding = json.dumps(
            record.get("arguments"),
            sort_keys=True,
            ensure_ascii=True,
            separators=(",", ":"),
            default=str,
            allow_nan=False,
        )
    except (TypeError, ValueError, RecursionError):
        return ""
    digest = hashlib.sha256(
        f"{record.get('name')}\0{encoding}".encode("utf-8")
    ).hexdigest()
    return f"args:{digest}"


def _progress_lines(delta: str) -> list[str]:
    return [line.strip() for line in delta.splitlines() if line.strip()]


def _turn_agent(state: Any) -> Any:
    turn = _read_field(state, "turn")
    agent = _read_field(turn, "agent")
    if agent is not None:
        return agent
    for name in ("turn_agent", "agent", "cached_agent", "active_agent"):
        agent = _read_field(state, name)
        if agent is not None:
            return agent
    return None


def _usable_agent(agent: Any) -> bool:
    if agent is None:
        return False
    try:
        from gateway.run import _AGENT_PENDING_SENTINEL
    except Exception:
        return True
    return agent is not _AGENT_PENDING_SENTINEL


def _lookup(lookup: Any, key: Any) -> Any:
    if not callable(lookup):
        return None
    try:
        return lookup(key)
    except Exception:
        return None


def _live_agent(adapter: Any, source: Any) -> Any:
    runner = getattr(adapter, "gateway_runner", None)
    if runner is None or source is None:
        return None
    key_for_source = getattr(runner, "_session_key_for_source", None)
    if not callable(key_for_source):
        return None
    try:
        key = key_for_source(source)
    except Exception:
        return None
    resident = _lookup(getattr(runner, "_resident_agent_for", None), key)
    if _usable_agent(resident):
        return resident
    state = _lookup(getattr(runner, "_peek_session_state", None), key)
    agent = _turn_agent(state)
    if _usable_agent(agent):
        return agent
    cached = _lookup(getattr(runner, "_cached_agent_for", None), key)
    if _usable_agent(cached):
        return cached
    return None


def _stream_source_for(adapter: Any, client_key: str, chat_id: str) -> Any:
    return adapter.build_source(
        chat_id=chat_id,
        chat_name=client_key,
        chat_type="dm",
        user_id=client_key,
        user_name=client_key[:12],
    )


def _session_source(adapter: Any, session: transport.StreamSession) -> Any:
    build_source = getattr(adapter, "build_source", None)
    if not callable(build_source):
        return None
    try:
        return _stream_source_for(adapter, session.client_key, session.chat_id)
    except Exception:
        return None


def collect_tool_frames(
    service: "ChannelService",
    adapter: Any,
    session: transport.StreamSession,
    delta: str,
) -> list[dict]:
    """Best-effort structured tool calls for the progress lines in ``delta``."""
    lines = _progress_lines(delta)
    if not lines:
        return []
    agent = _live_agent(adapter, _session_source(adapter, session)) if adapter else None
    agent_session_id = _read_field(agent, "session_id") if agent is not None else ""
    if not isinstance(agent_session_id, str):
        agent_session_id = ""
    pending_records = service.pending_tool_calls(agent_session_id)
    history_records = (
        service.history_tool_calls(session.chat_id, _agent_history(agent))
        if agent is not None
        else []
    )
    candidates: list[tuple[dict, str, list[str]]] = []
    seen_keys: set[str] = set()
    seen_content: set[str] = set()
    for record in (*pending_records, *history_records):
        if record.get("name") in ("prompt_user", "render_spec"):
            continue
        key = _tool_call_key(record)
        content_key = record.get("content_key") or _tool_call_content_key(record)
        if not key or key in seen_keys or content_key in seen_content:
            continue
        seen_keys.add(key)
        if content_key:
            seen_content.add(content_key)
        candidates.append(
            (record, key, _argument_strings(record.get("arguments")))
        )
    frames: list[dict] = []
    for line in lines:
        matches = [
            (record, key)
            for record, key, strings in candidates
            if not service.tool_announced(session.chat_id, key)
            and _line_matches_record(line, record, strings)
        ]
        if len(matches) != 1:
            continue
        record, key = matches[0]
        if not service.mark_tool_announced(session.chat_id, key):
            continue
        service.forget_tool_call(agent_session_id, key)
        prepared = _bound_tool_arguments(record["arguments"], record["name"])
        if prepared is None:
            continue
        arguments, truncated = prepared
        frame = {
            "id": str(record["id"])[:128],
            "name": record["name"],
            "arguments": arguments,
            "truncated": truncated,
        }
        if record["name"] == "present":
            frame["mode"] = "present"
        frames.append(frame)
    return frames


async def collect_response_metadata(
    adapter: Any, session: transport.StreamSession
) -> Optional[dict]:
    source = _session_source(adapter, session) if adapter is not None else None
    settings = None
    accessor = getattr(adapter, "get_session_model_settings", None)
    if callable(accessor) and source is not None:
        try:
            settings = accessor(source)
            if inspect.isawaitable(settings):
                settings = await settings
        except Exception:
            settings = None
    metadata: dict[str, Any] = {
        "schema": METADATA_SCHEMA,
        "generated_at": datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z"),
        "latency_ms": max(
            0,
            int(
                round(
                    (time.monotonic() - session.started_monotonic) * 1000
                )
            ),
        ),
    }
    identity = _model_identity(settings) if settings is not None else {}
    if identity:
        metadata.update(identity)
    return metadata


def _normalize_command_name(name: str) -> str:
    return name.strip().lstrip("/").lower().replace("_", "-")


def build_command_catalog(client_key: str = "", session_id: str = "") -> list[dict]:
    """Gateway-available built-ins plus plugin slash commands, built lazily."""
    del client_key, session_id
    try:
        from hermes_cli import commands as hermes_commands
    except Exception:
        return _fallback_command_catalog()

    normalize = getattr(
        hermes_commands, "normalize_command_name", _normalize_command_name
    )
    infer_mode = getattr(hermes_commands, "infer_argument_mode", None)
    is_available = getattr(hermes_commands, "_is_gateway_available", None)
    overrides = None
    if callable(is_available):
        resolve_gates = getattr(hermes_commands, "_resolve_config_gates", None)
        if callable(resolve_gates):
            try:
                overrides = resolve_gates()
            except Exception:
                overrides = None

    try:
        registry = list(getattr(hermes_commands, "COMMAND_REGISTRY", ()))
    except Exception:
        return _fallback_command_catalog()

    catalog: list[dict] = []
    builtin_keys: set[str] = set()
    for command in registry:
        name = getattr(command, "name", None)
        if not isinstance(name, str) or not name:
            continue
        aliases = [
            alias
            for alias in getattr(command, "aliases", ()) or ()
            if isinstance(alias, str) and alias
        ]
        builtin_keys.add(normalize(name))
        builtin_keys.update(normalize(alias) for alias in aliases)
        if callable(is_available):
            try:
                available = is_available(command, overrides)
            except TypeError:
                try:
                    available = is_available(command)
                except Exception:
                    available = not getattr(command, "cli_only", False)
            except Exception:
                available = not getattr(command, "cli_only", False)
        else:
            available = not getattr(command, "cli_only", False)
        if not available:
            continue
        describe = getattr(command, "describe", None)
        try:
            description = (
                describe()
                if callable(describe)
                else getattr(command, "description", "")
            )
        except Exception:
            description = getattr(command, "description", "")
        argument_mode = None
        if callable(infer_mode):
            try:
                argument_mode = infer_mode(command)
            except Exception:
                argument_mode = getattr(command, "argument_mode", None)
        else:
            argument_mode = getattr(command, "argument_mode", None)
        catalog.append(
            {
                "name": name,
                "description": description,
                "category": getattr(command, "category", ""),
                "args_hint": getattr(command, "args_hint", ""),
                "argument_mode": argument_mode,
                "aliases": aliases,
                "subcommands": [
                    subcommand
                    for subcommand in getattr(command, "subcommands", ()) or ()
                    if isinstance(subcommand, str) and subcommand
                ],
            }
        )

    try:
        from hermes_cli import plugins as hermes_plugins

        plugin_commands = hermes_plugins.get_plugin_commands() or {}
        if not isinstance(plugin_commands, dict):
            raise TypeError("plugin commands must be a dict")
    except Exception:
        plugin_commands = _fallback_plugin_commands()

    plugin_entries: dict[str, dict] = {}
    for name, meta in plugin_commands.items():
        if not isinstance(name, str) or not isinstance(meta, dict):
            continue
        key = normalize(name)
        if key in builtin_keys:
            continue
        existing = plugin_entries.get(key)
        if existing is not None:
            if name != existing["name"] and name not in existing["aliases"]:
                existing["aliases"].append(name)
            continue
        hint = meta.get("args_hint")
        hint = hint.strip() if isinstance(hint, str) else ""
        argument_mode = meta.get("argument_mode")
        if argument_mode not in transport.COMMAND_ARGUMENT_MODES:
            argument_mode = "text" if hint else None
        description = meta.get("description")
        entry = {
            "name": name,
            "description": (
                description if isinstance(description, str) else "Plugin command"
            ),
            "category": "Plugins",
            "args_hint": hint,
            "argument_mode": argument_mode,
            "aliases": [],
            "subcommands": [],
        }
        plugin_entries[key] = entry
        catalog.append(entry)
    return catalog


def _plugin_command_alias(name: str) -> str:
    return name.replace("_", "-")


def _fallback_command_catalog() -> list[dict]:
    """The plugin's own commands, used when Hermes exposes no registry."""
    return [
        {
            "name": name,
            "description": description,
            "category": "Plugins",
            "args_hint": args_hint,
            "argument_mode": "text" if args_hint else None,
            "aliases": [_plugin_command_alias(name)],
            "subcommands": [],
        }
        for name, description, args_hint, _handler in _PLUGIN_COMMANDS
    ]


def _fallback_plugin_commands() -> dict[str, dict]:
    entries: dict[str, dict] = {}
    for entry in _fallback_command_catalog():
        meta = {
            "description": entry["description"],
            "args_hint": entry["args_hint"],
        }
        entries[entry["name"]] = meta
        for alias in entry["aliases"]:
            entries[alias] = meta
    return entries


class UiState:
    """One owner for the UI bookkeeping a connection creates.

    Holds the announced tool keys, the parsed history cache, the discoverable
    live sessions, and the pending interactive calls, behind one lock and one
    release point so a disconnect cannot leave a key behind.
    """

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.announced: dict[str, set[str]] = {}
        self.history: dict[str, tuple[list, tuple, list[dict]]] = {}
        self.sessions: dict[str, transport.StreamSession] = {}
        self.pending: dict[tuple, Any] = {}

    def release(self, chat_id: str) -> None:
        with self.lock:
            self.announced.pop(chat_id, None)
            self.history.pop(chat_id, None)

    def clear_sessions(self) -> list[transport.StreamSession]:
        with self.lock:
            sessions = list({id(session): session for session in self.sessions.values()}.values())
            self.sessions.clear()
            return sessions


class ChannelService:
    """Owns the sidecar, allowlist, listener, and response router."""
    _instance: Optional["ChannelService"] = None

    def __init__(
        self,
        *,
        config: Optional[transport.ChannelConfig] = None,
        allowlist: Optional[transport.Allowlist] = None,
        manager_factory: Optional[Callable[..., Any]] = None,
    ) -> None:
        self._config = config
        self._allowlist = allowlist
        self.manager: Optional[Any] = None
        self.server: Optional[transport.ChannelServer] = None
        self.router = ResponseRouter()
        self._manager_factory = manager_factory
        self._lock = asyncio.Lock()
        self.ui = UiState()
        self._pending_tools: dict[str, deque] = {}
        self._pending_lock = threading.Lock()
        self.file_offers = files.FileOffers()

    @classmethod
    def get(cls) -> "ChannelService":
        if cls._instance is None:
            cls._instance = cls()
        return cls._instance

    @classmethod
    def reset_for_tests(cls) -> None:
        """Drop the singleton between tests; ``get()`` stays the Hermes entry."""
        cls._instance = None

    def release_tool_tracking(self, chat_id: str) -> None:
        self.ui.release(chat_id)

    def history_tool_calls(self, chat_id: str, messages: list) -> list[dict]:
        """Return parsed tool calls, re-parsing only when the history changed."""
        last = messages[-1] if messages else None
        calls = _read_field(last, "tool_calls") if last is not None else None
        signature = (
            len(messages),
            len(calls) if isinstance(calls, (list, tuple)) else 0,
            id(last),
        )
        with self.ui.lock:
            cached = self.ui.history.get(chat_id)
        if cached is not None and cached[0] is messages and cached[1] == signature:
            return cached[2]
        records = _recent_tool_calls(messages)
        with self.ui.lock:
            self.ui.history[chat_id] = (messages, signature, records)
        return records

    def mark_tool_announced(self, chat_id: str, key: str) -> bool:
        """Return True the first time ``key`` is seen for this stream."""
        if not key:
            return False
        with self.ui.lock:
            announced = self.ui.announced.setdefault(chat_id, set())
            if key in announced:
                return False
            if len(announced) >= TOOL_ANNOUNCED_MAX:
                announced.clear()
            announced.add(key)
            return True

    def tool_announced(self, chat_id: str, key: str) -> bool:
        with self.ui.lock:
            return key in self.ui.announced.get(chat_id, ())

    def remember_tool_call(
        self, session_id: str, tool_call_id: str, name: str, arguments: Any
    ) -> None:
        """Remember one pre-execution tool call for a later progress line."""
        if not isinstance(session_id, str) or not session_id:
            return
        if not isinstance(name, str) or not name:
            return
        name = _base_tool_name(name)
        if isinstance(arguments, str):
            try:
                arguments = json.loads(
                    arguments, parse_constant=_reject_json_constant
                )
            except (TypeError, ValueError, RecursionError):
                return
        if not isinstance(arguments, Mapping):
            return
        record = {
            "id": tool_call_id if isinstance(tool_call_id, str) else "",
            "name": name,
            "arguments": dict(arguments),
        }
        content_key = _tool_call_content_key(record)
        if not content_key:
            return
        key = _tool_call_key(record)
        with self._pending_lock:
            self._prune_pending_locked(time.monotonic() - TOOL_PENDING_TTL)
            queue = self._pending_tools.setdefault(
                session_id, deque(maxlen=TOOL_PENDING_MAX)
            )
            if any(item.get("key") == key for item in queue):
                return
            record["key"] = key
            record["content_key"] = content_key
            record["ts"] = time.monotonic()
            queue.append(record)

    def _prune_pending_locked(self, cutoff: float) -> None:
        stale = [
            session_id
            for session_id, queue in self._pending_tools.items()
            if not queue or queue[-1].get("ts", 0.0) < cutoff
        ]
        for session_id in stale:
            self._pending_tools.pop(session_id, None)

    def pending_tool_calls(self, session_id: str) -> list[dict]:
        if not isinstance(session_id, str) or not session_id:
            return []
        cutoff = time.monotonic() - TOOL_PENDING_TTL
        with self._pending_lock:
            self._prune_pending_locked(cutoff)
            queue = self._pending_tools.get(session_id)
            if not queue:
                return []
            return [item for item in queue if item.get("ts", 0.0) >= cutoff]

    def forget_tool_call(self, session_id: str, key: str) -> None:
        with self._pending_lock:
            queue = self._pending_tools.get(session_id)
            if not queue:
                return
            remaining = deque(
                (item for item in queue if item.get("key") != key),
                maxlen=TOOL_PENDING_MAX,
            )
            if remaining:
                self._pending_tools[session_id] = remaining
            else:
                self._pending_tools.pop(session_id, None)

    def bind_ui_session(
        self, session: transport.StreamSession, session_id: str = ""
    ) -> None:
        """Make the active stream discoverable by its stream and Hermes ids."""
        with self.ui.lock:
            self.ui.sessions[session.chat_id] = session
            if isinstance(session_id, str) and session_id:
                self.ui.sessions[session_id] = session

    def unbind_ui_session(self, session: transport.StreamSession) -> None:
        with self.ui.lock:
            for key, current in list(self.ui.sessions.items()):
                if current is session:
                    self.ui.sessions.pop(key, None)

    def find_ui_session(
        self, session_id: str
    ) -> Optional[transport.StreamSession]:
        if not isinstance(session_id, str) or not session_id:
            return None
        with self.ui.lock:
            session = self.ui.sessions.get(session_id)
        if session is not None:
            return session
        if self.server is not None:
            session = self.server.session_for(session_id)
            if session is not None:
                return session
        with self.ui.lock:
            live = {
                id(candidate): candidate
                for candidate in self.ui.sessions.values()
                if not candidate.terminal and not candidate.cancelled
            }
        return next(iter(live.values())) if len(live) == 1 else None

    def claim_tool_call(
        self, session_id: str, tool_name: str, tool_call_id: str = ""
    ) -> Optional[dict]:
        """Claim one captured pre-execution call for a UI handler."""
        with self._pending_lock:
            queue = self._pending_tools.get(session_id)
            if not queue:
                return None
            for record in queue:
                if record.get("name") != tool_name:
                    continue
                if tool_call_id and record.get("id") != tool_call_id:
                    continue
                queue.remove(record)
                if not queue:
                    self._pending_tools.pop(session_id, None)
                return record
        return None

    def ui_call_count(self, session: transport.StreamSession) -> int:
        with self.ui.lock:
            return sum(
                1
                for pending in self.ui.pending.values()
                if pending.session is session
            )

    def begin_ui_call(
        self,
        session: transport.StreamSession,
        hermes_session_id: str,
        tool_call_id: str,
        mode: str,
    ) -> Optional[Any]:
        """Register one bounded pending call; None when the stream cap is hit."""
        if mode not in transport.UI_RESPONSE_FOR_MODE:
            return None
        if not isinstance(tool_call_id, str) or not tool_call_id:
            return None
        if self.ui_call_count(session) >= transport.UI_PENDING_MAX_PER_STREAM:
            return None
        pending = types.SimpleNamespace(
            session=session,
            hermes_session_id=hermes_session_id,
            request_id=secrets.token_hex(16),
            tool_call_id=tool_call_id,
            mode=mode,
            response_type=transport.UI_RESPONSE_FOR_MODE[mode],
            future=concurrent.futures.Future(),
        )
        key = (id(session), pending.request_id, tool_call_id)
        with self.ui.lock:
            self.ui.pending[key] = pending
        return pending

    async def _ui_emit(
        self, session: transport.StreamSession, method: str, *args: Any, **kwargs: Any
    ) -> Any:
        """Run one stream write on the server loop, never on a worker loop."""
        loop = getattr(self.server, "_loop", None)
        coro = getattr(session, method)(*args, **kwargs)
        if loop is None or loop is asyncio.get_running_loop():
            return await coro
        return await asyncio.wrap_future(
            asyncio.run_coroutine_threadsafe(coro, loop)
        )

    def resolve_ui_response(
        self, session: transport.StreamSession, frame: dict
    ) -> bool:
        """Resolve exactly one matching pending call; duplicates are ignored."""
        key = (
            id(session),
            frame.get("request_id"),
            frame.get("tool_call_id"),
        )
        with self.ui.lock:
            pending = self.ui.pending.get(key)
            if pending is None or pending.session is not session:
                return False
            if pending.response_type != frame.get("response_type"):
                return False
            if pending.future.done():
                self.ui.pending.pop(key, None)
                return False
            self.ui.pending.pop(key, None)
        pending.future.set_result(frame.get("payload"))
        if not session.terminal:
            asyncio.create_task(
                session.emit_tool_result(
                    pending.request_id, pending.tool_call_id, pending.mode
                )
            )
        return True

    def finish_ui_call(self, pending: Any, result: Any) -> None:
        key = (id(pending.session), pending.request_id, pending.tool_call_id)
        with self.ui.lock:
            self.ui.pending.pop(key, None)
        if not pending.future.done():
            pending.future.set_result(result)

    def cancel_ui_call(
        self, session: transport.StreamSession, tool_call_id: str
    ) -> Optional[Any]:
        """Resolve one pending call by its tool-call id; None when already gone."""
        with self.ui.lock:
            key = next(
                (
                    key
                    for key, pending in self.ui.pending.items()
                    if pending.session is session
                    and pending.tool_call_id == tool_call_id
                ),
                None,
            )
            pending = self.ui.pending.pop(key, None) if key is not None else None
        if pending is not None and not pending.future.done():
            pending.future.set_result(results.failure("cancelled"))
        return pending

    def cancel_session_ui_calls(self, session: transport.StreamSession) -> None:
        with self.ui.lock:
            keys = [
                key
                for key, pending in self.ui.pending.items()
                if pending.session is session
            ]
            pendings = [self.ui.pending.pop(key) for key in keys]
        for pending in pendings:
            if not pending.future.done():
                pending.future.set_result(results.failure("cancelled"))

    def cancel_all_ui_calls(self) -> None:
        with self.ui.lock:
            pendings = list(self.ui.pending.values())
            self.ui.pending.clear()
        for pending in pendings:
            if not pending.future.done():
                pending.future.set_result(results.failure("cancelled"))

    def _ui_call_context(
        self, mode: str, arguments: dict, context: dict
    ) -> Optional[tuple[transport.StreamSession, str, dict]]:
        session_id = context.get("session_id") or ""
        conversation_id = context.get("conversation_id") or ""
        session = self.find_ui_session(session_id or conversation_id)
        if session is None or session.terminal or session.cancelled:
            return None
        claim_id = session_id or conversation_id
        requested_id = context.get("tool_call_id") or ""
        record = self.claim_tool_call(claim_id, mode, requested_id)
        if record is not None:
            call_id = record.get("id") or requested_id
            arguments = record.get("arguments") or arguments
        else:
            call_id = requested_id
        if not isinstance(call_id, str) or not call_id:
            return None
        if not isinstance(arguments, dict):
            return None
        return session, call_id, arguments

    async def present_ui(self, arguments: dict, context: dict) -> str:
        """Announce one display-only UI call once; never waits.

        Returns ``""`` when the frame was written, else the existing error code
        (``no_active_stream`` or ``frame_rejected``) so the tool can report
        delivery honestly.
        """
        resolved = self._ui_call_context("present", arguments, context)
        if resolved is None:
            return "no_active_stream"
        session, call_id, arguments = resolved
        key = f"id:{call_id}"
        if not self.mark_tool_announced(session.chat_id, key):
            return "frame_rejected"
        prepared = _bound_tool_arguments(arguments, "present")
        if prepared is None:
            return "frame_rejected"
        bounded, _truncated = prepared
        try:
            delivered = await self._ui_emit(
                session, "emit_tool", call_id, "present", bounded, mode="present"
            )
        except Exception as exc:
            logger.debug("ygg present failed: %s", type(exc).__name__)
            delivered = False
        return "" if delivered else "frame_rejected"

    async def begin_ui_wait(
        self, mode: str, arguments: dict, context: dict
    ) -> tuple[Optional[Any], str]:
        """Announce one interactive call; return the pending call or an error."""
        resolved = self._ui_call_context(mode, arguments, context)
        if resolved is None:
            return None, results.error("no_active_stream")
        session, call_id, arguments = resolved
        key = f"id:{call_id}"
        if not self.mark_tool_announced(session.chat_id, key):
            return None, results.error("duplicate_call")
        prepared = _bound_tool_arguments(arguments, mode)
        if prepared is None:
            return None, results.error("invalid_arguments")
        bounded, _truncated = prepared
        pending = self.begin_ui_call(
            session, context.get("session_id") or session.chat_id, call_id, mode
        )
        if pending is None:
            return None, results.error("too_many_pending")
        if not session.register_ui_call(
            pending.request_id, call_id, mode
        ):
            self.finish_ui_call(pending, None)
            return None, results.error("frame_rejected")
        try:
            announced = await self._ui_emit(
                session,
                "emit_tool",
                call_id,
                mode,
                bounded,
                mode=mode,
                request_id=pending.request_id,
            )
            waited = announced and await self._ui_emit(
                session, "emit_tool_wait", pending.request_id, call_id, mode
            )
        except Exception:
            announced = waited = False
        if not (announced and waited):
            self.finish_ui_call(pending, None)
            return None, results.error("frame_rejected")
        return pending, ""

    async def await_ui_wait(self, pending: Any) -> str:
        """Await one announced call's correlated response as a tool result."""
        try:
            payload = await asyncio.wait_for(
                asyncio.shield(asyncio.wrap_future(pending.future)),
                timeout=transport.UI_PENDING_TIMEOUT,
            )
        except asyncio.TimeoutError:
            self.finish_ui_call(pending, None)
            return results.error("timeout")
        except asyncio.CancelledError:
            self.finish_ui_call(pending, None)
            raise
        if not isinstance(payload, dict):
            return results.error("cancelled")
        try:
            encoded = json.dumps(payload, ensure_ascii=False, allow_nan=False)
        except (TypeError, ValueError):
            return results.error("invalid_response")
        if len(encoded.encode("utf-8")) > TOOL_ARG_UI_MAX_BYTES:
            return results.error("response_too_large")
        return encoded

    async def wait_ui_call(self, mode: str, arguments: dict, context: dict) -> str:
        """Announce and await one same-turn UI response as a tool result."""
        pending, error = await self.begin_ui_wait(mode, arguments, context)
        if pending is None:
            return error
        return await self.await_ui_wait(pending)

    @property
    def config(self) -> transport.ChannelConfig:
        if self._config is None:
            self._config = transport.load_config()
        return self._config

    @property
    def allowlist(self) -> transport.Allowlist:
        if self._allowlist is None:
            self._allowlist = transport.Allowlist(self.config.allowlist_path)
        return self._allowlist

    async def start(
        self, prompt_handler: Optional[transport.PromptHandler] = None
    ) -> transport.ChannelServer:
        async with self._lock:
            if self.server is not None:
                return self.server
            config = self.config
            allowlist = self.allowlist
            factory = self._manager_factory
            try:
                from .sidecar import SidecarManager
            except ImportError:
                from sidecar import SidecarManager

            manager = (
                factory(config) if factory is not None else SidecarManager(config)
            )
            self.manager = manager
            await manager.start()
            server = transport.ChannelServer(config, allowlist, prompt_handler)
            server.on_ui_response = self.resolve_ui_response
            server.on_session_end = self._release_session_state
            server.command_catalog_provider = build_command_catalog
            server.file_offer_provider = self.lookup_file_offer
            try:
                await server.start()
            except BaseException:
                await manager.stop()
                self.manager = None
                raise
            self.server = server
            return server

    async def stop(self) -> None:
        async with self._lock:
            self.cancel_all_ui_calls()
            for session in self.ui.clear_sessions():
                self.cancel_session_ui_calls(session)
                self.unbind_ui_session(session)
                self.router.release(session.chat_id)
                self.release_tool_tracking(session.chat_id)
            with self._pending_lock:
                self._pending_tools.clear()
            self.file_offers.clear()
            server, self.server = self.server, None
            if server is not None:
                await server.stop()
            manager, self.manager = self.manager, None
            if manager is not None:
                await manager.stop()
            self.router.clear()

    def lookup_file_offer(self, client_key: str, file_id: str) -> Optional[Any]:
        return self.file_offers.get(client_key, file_id)

    def _release_session_state(self, session: transport.StreamSession) -> None:
        current = (
            self.server.session_for(session.chat_id)
            if self.server is not None
            else None
        )
        if current is None or current is session:
            self.cancel_session_ui_calls(session)
            self.unbind_ui_session(session)
            self.router.release(session.chat_id)
            self.release_tool_tracking(session.chat_id)


def format_info(service: ChannelService) -> str:
    manager = service.manager
    info = manager.info() if manager is not None else {
        "status": "stopped",
        "address": None,
        "public_port": None,
        "peers": 0,
        "ticket": None,
        "last_error": None,
    }
    status = info["status"]
    ticket = info["ticket"]
    try:
        allowlist_count = len(service.allowlist.entries())
    except transport.TransportError as exc:
        allowlist_count = f"unavailable ({exc})"
    lines = [
        f"status: {status}",
        f"address: {info['address'] or 'unavailable'}",
        f"public port: {info['public_port'] if info['public_port'] is not None else 'unavailable'}",
        f"ticket: {ticket or 'unavailable'}",
        f"peers: {info['peers']}",
        f"allowlist entries: {allowlist_count}",
        f"state dir: {service.config.state_dir}",
    ]
    if status != "ready":
        if info["last_error"]:
            lines.append(f"last error: {info['last_error']}")
        lines.append(
            "hint: enable gateway.platforms.ygg, restart the gateway from a "
            "normal shell outside it, then check /ygg_info again"
        )
    return "\n".join(lines)


async def handle_info(service: ChannelService, args: str = "") -> str:
    del args
    try:
        return format_info(service)
    except transport.TransportError as exc:
        return f"configuration error: {exc}"


async def handle_allow(service: ChannelService, args: str = "") -> str:
    parts = (args or "").split()
    if len(parts) != 1:
        return "usage: /ygg_allow <public-key>"
    try:
        normalized = await service.allowlist.add(parts[0])
    except ValueError as exc:
        return f"invalid public key: {exc}"
    except transport.TransportError as exc:
        return f"configuration error: {exc}"
    except (PermissionError, OSError) as exc:
        return f"could not update allowlist: {exc}"
    return f"allowlisted: {normalized}"


async def handle_revoke(service: ChannelService, args: str = "") -> str:
    parts = (args or "").split()
    if len(parts) != 1:
        return "usage: /ygg_revoke <public-key>"
    try:
        normalized = await service.allowlist.remove(parts[0])
    except ValueError as exc:
        return f"invalid public key: {exc}"
    except transport.TransportError as exc:
        return f"configuration error: {exc}"
    except (PermissionError, OSError) as exc:
        return f"could not update allowlist: {exc}"
    if service.allowlist.check(normalized):
        return f"still authorized: {normalized} ({transport.Allowlist.ENV_VAR})"
    return f"revoked: {normalized}"


# One table for the plugin's slash commands: catalog entries, the fallback
# plugin-command map, and registration all derive from it.
_PLUGIN_COMMANDS = (
    (
        "ygg_info",
        "Show the Yggdrasil address, ticket, status, and allowlist size",
        "",
        handle_info,
    ),
    (
        "ygg_allow",
        "Authorize a client public key: /ygg_allow <public-key>",
        "<public-key>",
        handle_allow,
    ),
    (
        "ygg_revoke",
        "Revoke a client public key: /ygg_revoke <public-key>",
        "<public-key>",
        handle_revoke,
    ),
)


async def _stage_attachments(
    attachments: tuple[transport.AttachmentData, ...],
) -> tuple[str, ...]:
    from gateway.platforms.base import cache_media_bytes_async

    staged = []
    for attachment in attachments:
        metadata = attachment.metadata
        if metadata.mime in IMAGE_MIME_TYPES:
            cached = await cache_media_bytes_async(
                attachment.data,
                filename=metadata.name,
                mime_type=metadata.mime,
                default_kind="image",
            )
            if cached is None or not cached.path:
                raise ValueError("Hermes rejected attachment")
            staged.append(cached.path)
        else:
            from gateway.platforms.base import cache_document_from_bytes_async

            path = await cache_document_from_bytes_async(
                attachment.data, filename=metadata.name
            )
            if not path:
                raise ValueError("Hermes rejected attachment")
            staged.append(path)
    return tuple(staged)


def _hermes_session_id(adapter: Any, source: Any) -> str:
    """Best-effort Hermes session id for a source; empty when unavailable."""
    try:
        key = adapter._source_session_key(source)
        store = getattr(adapter, "_session_store", None)
        peek = getattr(store, "peek_session_id", None)
        value = peek(key) if callable(peek) else None
        return value if isinstance(value, str) else ""
    except Exception:
        return ""


def _session_write_guarded() -> Any:
    """Hermes' live-turn delete guard, or None on an older gateway."""
    try:
        from persistence.core.errors import SessionWriteGuarded
    except Exception:
        return None
    return SessionWriteGuarded


def _session_row_absent(persistence: Any, session_id: str) -> bool:
    """True only when the store confirms no row remains for *session_id*."""
    try:
        return persistence.sessions.get(session_id) is None
    except Exception:
        return False


def build_session_delete_handler(adapter: Any) -> Optional[Callable[..., Any]]:
    """Delete the Hermes session mapped to a client key + client session id."""
    key_accessor = getattr(adapter, "_source_session_key", None)
    store = getattr(adapter, "_session_store", None)
    if (
        not callable(key_accessor)
        or not callable(getattr(adapter, "build_source", None))
        or not callable(getattr(store, "peek_session_id", None))
        or not callable(getattr(store, "remove_by_session_id", None))
        or not callable(getattr(store, "_persistence_for_key", None))
    ):
        return None
    try:
        from gateway.platforms.api_server_store import delete_session
    except Exception:
        return None

    async def delete(client_key: str, session_id: str) -> bool:
        def remove() -> bool:
            routing = getattr(adapter, "_session_store", None)
            source = _stream_source_for(
                adapter,
                client_key,
                transport.make_chat_id(client_key, session_id),
            )
            key = key_accessor(source)
            hermes_session_id = routing.peek_session_id(key)
            if not isinstance(hermes_session_id, str) or not hermes_session_id:
                return False
            persistence = routing._persistence_for_key(key)
            if persistence is None:
                raise RuntimeError("session persistence unavailable")
            try:
                removed = delete_session(
                    persistence,
                    hermes_session_id,
                    persistence.scope.profile_dir / "sessions",
                )
            except Exception:
                if _session_row_absent(persistence, hermes_session_id):
                    routing.remove_by_session_id(hermes_session_id)
                raise
            routing.remove_by_session_id(hermes_session_id)
            return bool(removed)

        try:
            return await asyncio.to_thread(remove)
        except Exception as exc:
            guarded = _session_write_guarded()
            if guarded is not None and isinstance(exc, guarded):
                raise transport.PromptError(
                    transport.ERR_SESSION_BUSY
                ) from exc
            raise

    return delete


def build_prompt_handler(
    service: ChannelService, adapter: Any, event_factory: Callable[..., Any]
) -> transport.PromptHandler:
    async def _on_prompt(
        prompt: transport.Prompt,
        session: transport.StreamSession,
        client_key: str,
        attachments: tuple[transport.AttachmentData, ...] = (),
    ) -> None:
        source = None
        build_source = getattr(adapter, "build_source", None)
        if callable(build_source):
            source = build_source(
                chat_id=session.chat_id,
                chat_name=client_key,
                chat_type="dm",
                user_id=client_key,
                user_name=client_key[:12],
            )
        if attachments:
            try:
                staged = await _stage_attachments(attachments)
            except Exception as exc:
                logger.debug(
                    "ygg attachment staging failed: %s", type(exc).__name__
                )
                await session.fail(transport.ERR_ATTACHMENT_REJECTED)
                return
            from gateway.platforms.base import MessageType

            event = event_factory(
                text=prompt.text,
                source=source,
                media_urls=list(staged),
                media_types=[item.metadata.mime for item in attachments],
                media_filenames=[item.metadata.name for item in attachments],
                message_type=MessageType.TEXT,
                media_text_inlined=[],
            )
        else:
            event = event_factory(text=prompt.text, source=source)
        service.router.reset(session.chat_id)
        service.release_tool_tracking(session.chat_id)
        service.bind_ui_session(session)
        service.bind_ui_session(session, _hermes_session_id(adapter, source))
        session.slash_prompt = prompt.text.lstrip().startswith("/")
        try:
            await adapter.handle_message(event)
            # Some Hermes versions assign the durable session id while handling
            # the first prompt, so bind the alias again after dispatch.
            service.bind_ui_session(
                session, _hermes_session_id(adapter, source)
            )
        except Exception as exc:
            logger.error("ygg prompt submission failed (%s)", type(exc).__name__)
            await session.fail(transport.ERR_INTERNAL)

    return _on_prompt


async def deliver_message(
    service: ChannelService,
    adapter: Any,
    session: transport.StreamSession,
    content: str,
    *,
    finalize: bool,
) -> None:
    if session.terminal:
        return
    delta = service.router.consume(session.chat_id, content, final=finalize)
    if delta:
        for frame in collect_tool_frames(service, adapter, session, delta):
            await session.emit_tool(
                frame.get("id", ""),
                frame["name"],
                frame["arguments"],
                truncated=frame.get("truncated", False),
                mode=frame.get("mode"),
            )
        await session.append(delta)
    if finalize and service.router.mark_terminal(session.chat_id):
        await session.finish(await collect_response_metadata(adapter, session))
        service.router.release(session.chat_id)
        service.release_tool_tracking(session.chat_id)


def _read_field(source: Any, *names: str) -> Any:
    if source is None:
        return None
    for name in names:
        try:
            if isinstance(source, Mapping):
                value = source.get(name)
            else:
                value = getattr(source, name, None)
        except Exception:
            value = None
        if value is not None:
            return value
    return None


def _metadata_string(value: Any) -> Optional[str]:
    if isinstance(value, str):
        return value
    return None


def _model_identity(settings: Any) -> dict:
    identity: dict[str, Any] = {}
    model = _metadata_string(_read_field(settings, "model", "model_name"))
    raw_provider = _read_field(settings, "provider", "provider_name")
    provider = _metadata_string(raw_provider)
    if provider is None:
        provider = _metadata_string(_read_field(raw_provider, "name", "value"))
    if model:
        identity["model"] = model
    if provider:
        identity["provider"] = provider
    return identity


def _model_picker_row(entry: Any, current_provider: str) -> dict:
    models = _read_field(entry, "models")
    total_models = _read_field(entry, "total_models")
    if total_models is None and isinstance(models, (list, tuple)):
        total_models = len(models)
    slug = _read_field(entry, "slug")
    is_current = _read_field(entry, "is_current")
    if not isinstance(is_current, bool):
        is_current = isinstance(slug, str) and slug == current_provider
    return {
        "slug": slug,
        "name": _read_field(entry, "name"),
        "models": models,
        "total_models": total_models,
        "is_current": is_current,
    }


def build_model_catalog_provider(adapter: Any) -> Optional[Callable[..., Any]]:
    """Read a session's model catalog through Hermes' public accessors."""
    settings_accessor = getattr(adapter, "get_session_model_settings", None)
    providers_accessor = getattr(
        adapter, "list_session_model_picker_providers", None
    )
    build_source = getattr(adapter, "build_source", None)
    if (
        not callable(settings_accessor)
        or not callable(providers_accessor)
        or not callable(build_source)
    ):
        return None

    async def read_catalog(client_key: str, session_id: str) -> Any:
        def read() -> tuple[Any, Any]:
            source = build_source(
                chat_id=transport.make_chat_id(client_key, session_id),
                chat_name=client_key,
                chat_type="dm",
                user_id=client_key,
                user_name=client_key[:12],
            )
            return settings_accessor(source), providers_accessor(
                source,
                max_models=transport.MAX_MODELS_PER_PROVIDER,
                include_moa=True,
            )

        try:
            settings, providers = await asyncio.to_thread(read)
        except Exception as exc:
            logger.debug(
                "ygg model catalog accessor failed: %s", type(exc).__name__
            )
            return None
        if inspect.isawaitable(settings):
            settings = await settings
        if inspect.isawaitable(providers):
            providers = await providers
        if settings is None or providers is None:
            return None
        if not isinstance(providers, (list, tuple)):
            return None
        identity = _model_identity(settings)
        current_provider = identity.get("provider", "")
        return {
            "providers": [
                _model_picker_row(entry, current_provider)
                for entry in providers
            ],
            "current_model": identity.get("model", ""),
            "current_provider": current_provider,
        }

    return read_catalog


def _platform_entry_fields() -> set[str]:
    try:
        from gateway.platform_registry import PlatformEntry
    except Exception:
        return set()
    try:
        return {field.name for field in dataclasses.fields(PlatformEntry)}
    except (TypeError, AttributeError):
        return set()


def _check_requirements() -> bool:
    try:
        import cryptography  # noqa: F401
    except ImportError:
        return False
    return True


def _validate_config(config: Any) -> bool:
    del config
    return True


def _no_active_stream_result(send_result: Any) -> Any:
    return send_result(success=False, error="no active ygg stream")


def _gateway_clarify() -> Any:
    from approval import clarify_gateway

    return clarify_gateway


def _clarify_prompt_payload(
    question: str, choices: Any, multi_select: bool
) -> dict:
    """One built-in clarify question as an interactive `prompt_user` form."""
    children: list[dict] = []
    if choices:
        options = [{"label": str(choice), "value": str(choice)} for choice in choices]
        control: dict[str, Any] = {
            "_type": "CheckboxGroup" if multi_select else "RadioGroup",
            "name": "q0",
            "options": options,
            "required": not multi_select,
        }
        if not multi_select:
            control["defaultValue"] = options[0]["value"]
        children.append(control)
        children.append(
            {
                "_type": "Input",
                "name": "q0_other",
                "label": "Other",
                "placeholder": "Type your answer",
                "required": False,
            }
        )
    else:
        children.append({"_type": "Input", "name": "q0", "required": True})
    children.append({"_type": "Button", "label": "Send", "submit": True})
    children.append(
        {
            "_type": "Button",
            "label": "Skip",
            "_action": {"type": "answer", "value": CLARIFY_SKIP_VALUE},
        }
    )
    children.append(
        {
            "_type": "Button",
            "label": "Cancel",
            "_action": {"type": "answer", "value": CLARIFY_CANCEL_VALUE},
        }
    )
    return {
        "question": question,
        "components": [
            {"_type": "Form", "_action": {"type": "answer"}, "children": children}
        ],
    }


def _clarify_answer(payload: dict, multi_select: bool) -> str:
    """Selected choice, free text, or skip from one `prompt_user` answer."""
    value = payload.get("value")
    if value == CLARIFY_SKIP_VALUE:
        return _gateway_clarify().SKIPPED
    if value == CLARIFY_CANCEL_VALUE:
        return _clarify_cancelled()
    if isinstance(value, dict):
        other = value.get("q0_other")
        if isinstance(other, str) and other.strip():
            return other.strip()
        value = value.get("q0")
    if value is None:
        return ""
    if multi_select:
        selected = value if isinstance(value, list) else [value]
        return json.dumps([str(item) for item in selected], ensure_ascii=False)
    return str(value)


def _resolve_clarify(clarify_id: str, response: str) -> bool:
    try:
        return bool(_gateway_clarify().resolve_gateway_clarify(clarify_id, response))
    except Exception as exc:
        logger.debug("clarify resolve skipped: %s", type(exc).__name__)
        return False


def _clarify_cancelled() -> str:
    try:
        return _gateway_clarify().CANCELLED
    except Exception:
        return "\x00cancelled"


def build_adapter_class(
    service: ChannelService,
    base: Any,
    platform: Any,
    send_result: Any,
    event_factory: Callable[..., Any],
) -> Any:
    class YggChannelAdapter(base):
        supports_async_delivery = False
        max_message_length = 0

        def __init__(self, config: Any) -> None:
            super().__init__(config, platform)
            self._server: Optional[transport.ChannelServer] = None
            self._clarify_tasks: dict[str, asyncio.Task] = {}
            self._clarify_sessions: dict[str, transport.StreamSession] = {}

        async def connect(self, *, is_reconnect: bool = False) -> bool:
            del is_reconnect
            try:
                server = await service.start(
                    build_prompt_handler(service, self, event_factory)
                )
                model_catalog_provider = build_model_catalog_provider(self)
                if model_catalog_provider is not None:
                    server.model_catalog_provider = model_catalog_provider
                server.session_delete_handler = build_session_delete_handler(self)
            except Exception as exc:
                detail = str(exc).strip()
                reason = type(exc).__name__
                if detail:
                    reason = f"{reason}: {detail}"
                logger.error(
                    "ygg channel failed to start (%s): see /ygg_info and the "
                    "gateway log; if the platform is disabled, set "
                    "gateway.platforms.ygg.enabled=true and restart the "
                    "gateway from a normal shell outside it",
                    reason,
                )
                return False
            self._server = server
            marker = getattr(self, "_mark_connected", None)
            if callable(marker):
                marker()
            return True

        async def disconnect(self) -> None:
            await service.stop()
            self._server = None
            marker = getattr(self, "_mark_disconnected", None)
            if callable(marker):
                marker()

        async def send(
            self,
            chat_id: str,
            content: str,
            reply_to: Any = None,
            metadata: Any = None,
        ) -> Any:
            del reply_to
            session = self._session(chat_id)
            if session is None:
                return _no_active_stream_result(send_result)
            meta = metadata if isinstance(metadata, Mapping) else {}
            finalize = bool(meta.get("notify") or meta.get("final"))
            if meta.get("_interim_send"):
                finalize = False
            elif not finalize and not meta.get("expect_edits") and session.slash_prompt:
                finalize = True
            await deliver_message(service, self, session, content, finalize=finalize)
            return send_result(success=True, message_id=session.chat_id)

        async def send_clarify(
            self,
            chat_id: str,
            question: str,
            choices: Any,
            clarify_id: str,
            session_key: str,
            metadata: Any = None,
        ) -> Any:
            """Render Hermes' native clarify card as `prompt_user` UI."""
            del session_key, metadata
            session = self._session(chat_id)
            if session is None:
                return _no_active_stream_result(send_result)
            multi_select = False
            try:
                pending = _gateway_clarify().get_pending(clarify_id)
                multi_select = bool(getattr(pending, "multi_select", False))
            except Exception:
                pass
            payload = _clarify_prompt_payload(question, choices, multi_select)
            ui_pending, error = await service.begin_ui_wait(
                "prompt_user",
                payload,
                {"session_id": session.chat_id, "tool_call_id": clarify_id},
            )
            if ui_pending is None:
                return send_result(success=False, error=error)
            task = asyncio.create_task(
                self._clarify_await(ui_pending, clarify_id, multi_select)
            )
            self._clarify_tasks[clarify_id] = task
            self._clarify_sessions[clarify_id] = session

            def _done(_task: asyncio.Task) -> None:
                self._clarify_tasks.pop(clarify_id, None)
                self._clarify_sessions.pop(clarify_id, None)

            task.add_done_callback(_done)
            return send_result(success=True, message_id=clarify_id)

        async def retire_clarify_card(
            self, clarify_id: str, notice: Any = None
        ) -> None:
            """Retire a pending clarify card when the gateway stops waiting."""
            del notice
            session = self._clarify_sessions.get(clarify_id)
            if session is None:
                return
            pending = service.cancel_ui_call(session, clarify_id)
            if pending is not None and not session.terminal:
                await service._ui_emit(
                    session,
                    "emit_tool_result",
                    pending.request_id,
                    clarify_id,
                    "prompt_user",
                )

        async def _clarify_await(
            self,
            ui_pending: Any,
            clarify_id: str,
            multi_select: bool,
        ) -> None:
            raw = await service.await_ui_wait(ui_pending)
            try:
                answer_payload = json.loads(raw)
            except (TypeError, ValueError):
                answer_payload = None
            if not isinstance(answer_payload, dict) or answer_payload.get("ok") is False:
                _resolve_clarify(clarify_id, _clarify_cancelled())
                return
            _resolve_clarify(clarify_id, _clarify_answer(answer_payload, multi_select))

        async def edit_message(
            self,
            chat_id: str,
            message_id: str,
            content: str,
            *,
            finalize: bool = False,
        ) -> Any:
            del message_id
            session = self._session(chat_id)
            if session is None:
                return _no_active_stream_result(send_result)
            await deliver_message(service, self, session, content, finalize=finalize)
            return send_result(success=True, message_id=session.chat_id)

        async def send_typing(self, *args: Any, **kwargs: Any) -> None:
            del args, kwargs
            return None

        async def delete_message(self, *args: Any, **kwargs: Any) -> bool:
            del args, kwargs
            return False

        async def get_chat_info(self, chat_id: str) -> dict:
            session = self._session(chat_id)
            name = session.client_key if session is not None else chat_id
            return {"name": name, "type": "dm"}

        def _session(self, chat_id: str) -> Optional[transport.StreamSession]:
            if self._server is None:
                return None
            return self._server.session_for(chat_id)

    return YggChannelAdapter


def register(ctx: Any) -> None:
    """Hermes plugin entry point."""
    from gateway.config import Platform
    from gateway.platforms.base import BasePlatformAdapter, SendResult
    from gateway.platforms.event import MessageEvent

    service = ChannelService.get()

    try:
        from . import tools as ygg_tools
    except ImportError:
        import tools as ygg_tools

        _tools_path = getattr(ygg_tools, "__file__", None)
        if _tools_path is None or (
            Path(_tools_path).resolve().parent != Path(__file__).resolve().parent
        ):
            raise ImportError(
                "refusing to load tools from outside the plugin directory"
            ) from None
    ygg_tools.configure(service)
    ui_available = ygg_tools.register_tools(ctx)
    platform_hint = PLATFORM_HINT
    guidance = ygg_tools.ui_guidance() if ui_available else ""
    if guidance:
        platform_hint = f"{platform_hint}\n\n{guidance}"
    files_root = files.files_dir_from_env()
    serve_files_available = files.register_serve_files(ctx, service, files_root)
    if serve_files_available:
        platform_hint = (
            f"{platform_hint}\n\nAssistant-to-user file delivery IS supported "
            "via the `ygg_serve_files` tool: call it only when the user explicitly "
            "asks to send, download, or receive a file in the current message."
        )

    def _adapter_factory(config: Any) -> Any:
        adapter_class = build_adapter_class(
            service,
            BasePlatformAdapter,
            Platform(PLATFORM_NAME),
            SendResult,
            MessageEvent,
        )
        return adapter_class(config)

    kwargs: dict[str, Any] = {
        "name": PLATFORM_NAME,
        "label": PLATFORM_LABEL,
        "adapter_factory": _adapter_factory,
        "check_fn": _check_requirements,
        "validate_config": _validate_config,
        "platform_hint": platform_hint,
        "max_message_length": 0,
        "emoji": "\U0001f310",
    }
    known = _platform_entry_fields()
    if "trusted_inbound" in known:
        kwargs["trusted_inbound"] = True
    if "supports_async_delivery" in known:
        kwargs["supports_async_delivery"] = False
    ctx.register_platform(**kwargs)

    def _remember_tool_call(**kwargs: Any) -> None:
        """Observer-only hook: keep full arguments for a later progress line."""
        try:
            service.remember_tool_call(
                kwargs.get("session_id", ""),
                kwargs.get("tool_call_id", ""),
                kwargs.get("tool_name", ""),
                kwargs.get("args"),
            )
        except Exception as exc:
            logger.debug(
                "ygg tool-call capture skipped: %s", type(exc).__name__
            )
        return None

    register_hook = getattr(ctx, "register_hook", None)
    if callable(register_hook):
        try:
            register_hook("pre_tool_call", _remember_tool_call)
        except Exception as exc:
            logger.debug(
                "ygg pre_tool_call hook registration skipped: %s",
                type(exc).__name__,
            )

    def _command_handler(
        handler: Callable[[ChannelService, str], Any],
    ) -> Callable[..., Any]:
        async def _handler(
            raw_args: str = "", *args: Any, **handler_kwargs: Any
        ) -> str:
            del args, handler_kwargs
            return await handler(service, raw_args)

        return _handler

    def _register_command(name: str, handler: Any, description: str) -> None:
        command_handler = _command_handler(handler)
        ctx.register_command(
            name=name, handler=command_handler, description=description
        )
        ctx.register_command(
            name=name.replace("_", "-"),
            handler=command_handler,
            description=description,
        )

    for name, description, _args_hint, handler in _PLUGIN_COMMANDS:
        _register_command(name, handler, description)
