"""Prompt, catalog-request, and attachment parsing plus ``LineReader``."""

from __future__ import annotations

import asyncio
import base64
import binascii
import json
import unicodedata
from dataclasses import dataclass
from typing import Any, Optional

from .frames import (
    ATTACHMENT_ID_RE,
    ATTACHMENT_IDLE_TIMEOUT,
    DEFAULT_SESSION_ID,
    ERR_INVALID_ATTACHMENT,
    ERR_INVALID_PROMPT,
    ERR_ATTACHMENT_TOO_LARGE,
    ERR_TIMEOUT,
    MAX_ATTACHMENT_BYTES,
    MAX_ATTACHMENT_MIME,
    MAX_ATTACHMENT_NAME,
    MAX_ATTACHMENTS,
    MAX_ATTACHMENT_TOTAL_BYTES,
    MAX_FRAME_BYTES,
    PROMPT_READ_CHUNK,
    REQUEST_TIMEOUT,
    SESSION_ID_RE,
    FrameTooLarge,
    PromptError,
    decode_frame,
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


def models_session_id(frame: dict) -> str:
    """Session id for an already-decoded `models` frame."""
    return _parse_session_id(frame)


def commands_session_id(frame: dict) -> str:
    """Session id for an already-decoded `commands` frame."""
    return _parse_session_id(frame)


def delete_session_id(frame: dict) -> Optional[str]:
    """Session id for an already-decoded ``delete_session`` frame, else None."""
    if frame.get("type") != "delete_session":
        return None
    session_id = frame.get("session_id")
    if not isinstance(session_id, str) or not SESSION_ID_RE.match(session_id):
        raise PromptError(ERR_INVALID_PROMPT)
    return session_id


def prompt_from_frame(frame: dict) -> Prompt:
    """Validate an already-decoded prompt frame."""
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


def parse_models_request(raw: bytes) -> Optional[str]:
    """Session id for a `models` request, or None when the frame is not one."""
    if len(raw) > MAX_FRAME_BYTES:
        raise PromptError(
            ERR_PROMPT_TOO_LARGE, "models request exceeds the size limit"
        )
    frame = decode_frame(raw)
    if frame.get("type") != "models":
        return None
    return models_session_id(frame)


def parse_commands_request(raw: bytes) -> Optional[str]:
    """Session id for a `commands` request, or None when not one."""
    if len(raw) > MAX_FRAME_BYTES:
        raise PromptError(
            ERR_PROMPT_TOO_LARGE, "commands request exceeds the size limit"
        )
    frame = decode_frame(raw)
    if frame.get("type") != "commands":
        return None
    return commands_session_id(frame)


def parse_delete_request(raw: bytes) -> Optional[str]:
    """Session id for a ``delete_session`` request, or None when not one."""
    return delete_session_id(decode_frame(raw))


def parse_prompt(raw: bytes) -> Prompt:
    return prompt_from_frame(decode_frame(raw))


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

    async def read_raw(self, count: int, *, timeout: float = REQUEST_TIMEOUT) -> bytes:
        """Return up to ``count`` raw bytes, draining buffered line bytes first."""
        if count <= 0:
            return b""
        if self._buffer:
            take = min(count, len(self._buffer))
            chunk = bytes(self._buffer[:take])
            del self._buffer[:take]
            return chunk
        try:
            return await asyncio.wait_for(self._recv.read(count), timeout=timeout)
        except asyncio.TimeoutError as exc:
            raise PromptError(ERR_TIMEOUT, "raw data was not received in time") from exc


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
