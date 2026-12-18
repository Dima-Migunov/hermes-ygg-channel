"""Delta chunking and one ``StreamSession`` per exchange."""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Awaitable, Callable, Optional

from .frames import (
    DEFAULT_MAX_RESPONSE_BYTES,
    DEFAULT_TURN_TIMEOUT,
    ERROR_VALUES,
    ERR_INTERNAL,
    ERR_RESPONSE_TOO_LARGE,
    ERR_TIMEOUT,
    MAX_DELTA_BYTES,
    MAX_UI_FRAME_BYTES,
    UI_PENDING_MAX_PER_STREAM,
    UI_RESPONSE_FOR_MODE,
    UI_TOOL_MODES,
    _build_tool_frame,
    delta_frame,
    done_frame,
    encode_frame,
    error_frame,
    file_ref_frame,
    start_frame,
    tool_result_frame,
    tool_wait_frame,
)
from .prompts import Prompt

logger = logging.getLogger("transport." + __name__.rpartition(".")[2])

# --- Streaming ---------------------------------------------------------------


def _chunk_pairs(text: str, limit: int) -> list[tuple[str, int]]:
    """Greedy UTF-8-boundary split with each chunk's byte size computed once."""
    if not text:
        return []
    data = text.encode("utf-8")
    total = len(data)
    limit = max(1, limit)
    if total <= limit:
        return [(text, total)]
    pairs: list[tuple[str, int]] = []
    start = 0
    while start < total:
        end = min(start + limit, total)
        while end > start and end < total and (data[end] & 0xC0) == 0x80:
            end -= 1
        if end == start:
            # One character alone is wider than the limit: emit it whole.
            end = start + 1
            while end < total and (data[end] & 0xC0) == 0x80:
                end += 1
        pairs.append((data[start:end].decode("utf-8"), end - start))
        start = end
    return pairs


def chunk_text(text: str, limit: int = MAX_DELTA_BYTES) -> list[str]:
    """Split text into UTF-8-boundary chunks of at most ``limit`` bytes."""
    return [chunk for chunk, _size in _chunk_pairs(text, limit)]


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

    def frames(self) -> list[dict]:
        """Frames written so far; test doubles record them on the writer."""
        accessor = getattr(self._writer, "frames", None)
        return list(accessor()) if callable(accessor) else []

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
        over_budget = False
        async with self._write_lock:
            for chunk, size in _chunk_pairs(text, self.max_delta_bytes):
                if not self._can_write():
                    return
                if self.bytes_sent + size > self.max_response_bytes:
                    over_budget = True
                    break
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
        preview: Optional[str] = None,
    ) -> bool:
        """Offer one file before the terminal frame; ids are unique per stream."""
        if not self._can_write() or "file-transfer" not in self.negotiated_features:
            return False
        if frame_id in self._file_ref_ids:
            return False
        frame = None
        candidates = (preview, None) if preview is not None else (None,)
        for candidate in candidates:
            frame = file_ref_frame(
                frame_id, name, mime, size, sha256, candidate
            )
            if frame is not None:
                break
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
