"""Loopback TCP listener exposing one exchange per connection."""

from __future__ import annotations

import asyncio
import base64
import inspect
import logging
import math as _math
import time
from typing import Any, Callable, Optional

from .auth import Allowlist, Quotas, new_nonce, parse_client_features, parse_hello
from .config import ChannelConfig
from .frames import (
    ATTACHMENT_UPLOAD_TIMEOUT,
    DEFAULT_CLIENT_STOP_TIMEOUT,
    ERR_ATTACHMENT_REJECTED,
    ERR_COMMAND_CATALOG_UNAVAILABLE,
    ERR_FILE_UNAVAILABLE,
    ERR_INTERNAL,
    ERR_INVALID_PROMPT,
    ERR_PROMPT_TOO_LARGE,
    ERR_SESSION_BUSY,
    ERR_SESSION_DELETE_UNAVAILABLE,
    ERR_TIMEOUT,
    ERR_TOO_MANY_CONNECTIONS,
    FILE_BINARY_CHUNK_BYTES,
    FILE_DATA_CHUNK_BYTES,
    FILE_DOWNLOAD_IDLE_TIMEOUT,
    MAX_FRAME_BYTES,
    MAX_FILE_OFFER_BYTES,
    MAX_UI_FRAME_BYTES,
    REQUEST_TIMEOUT,
    REJECTION_LOG_INTERVAL,
    SERVER_FEATURES,
    FrameTooLarge,
    HelloError,
    PromptError,
    decode_frame,
    challenge_frame,
    commands_frame,
    encode_frame,
    error_frame,
    file_data_start_frame,
    file_get_from_frame,
    hello_frame,
    live,
    models_frame,
    parse_ui_response,
    read_frame,
)
from .prompts import (
    AttachmentData,
    LineReader,
    Prompt,
    assemble_attachments,
    make_chat_id,
    commands_session_id,
    delete_session_id,
    models_session_id,
    prompt_from_frame,
)
from .stream import PromptHandler, StreamSession

_KEEP_READING = object()

logger = logging.getLogger("transport." + __name__.rpartition(".")[2])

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
        client_stop_timeout: float = DEFAULT_CLIENT_STOP_TIMEOUT,
    ) -> None:
        if not _math.isfinite(client_stop_timeout) or client_stop_timeout <= 0:
            raise ValueError("client_stop_timeout must be positive")
        self.config = config
        self.allowlist = allowlist
        self.prompt_handler = prompt_handler
        self.client_stop_timeout = client_stop_timeout
        self.on_client_stop: Optional[Callable[[StreamSession], Any]] = None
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
        self._stop_event = asyncio.Event()
        self._rejections = 0
        self._last_reject_log = 0.0
        self._handler_binding: Optional[tuple[Any, bool]] = None

    @property
    def running(self) -> bool:
        return self._server is not None and self._server.is_serving()

    def advertised_features(self) -> list[str]:
        """Capabilities this server can offer; providers decide the optional ones."""
        available = set(SERVER_FEATURES)
        if self.model_catalog_provider is None:
            available.discard("models")
            available.discard("model_modes")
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
        self._stop_event = asyncio.Event()
        self._loop = asyncio.get_running_loop()
        self._server = await asyncio.start_server(
            self._handle_client,
            host,
            self.config.local_port,
            limit=MAX_UI_FRAME_BYTES + 2,
        )

    async def stop(self) -> None:
        self._closing = True
        self._stop_event.set()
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
        deadline = (
            asyncio.get_running_loop().time()
            + live("REQUEST_TIMEOUT", REQUEST_TIMEOUT)
        )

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
            if not self._handler_accepts_attachments(handler, prompt):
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
            await asyncio.gather(input_task, return_exceptions=True)
            stopped = (
                session.cancelled and not session.terminal and not self._closing
            )
            try:
                if stopped:
                    session.cancel()
                    await self._notify_client_stop(session)
            finally:
                if self._sessions.get(chat_id) is session:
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

    async def _notify_client_stop(self, session: StreamSession) -> None:
        hook = self.on_client_stop
        if hook is None:
            return
        if self._closing:
            logger.info("ygg audit: client stop hook reason=shutdown")
            return

        async def _invoke() -> Any:
            result = hook(session)
            if inspect.isawaitable(result):
                return await result
            return result

        hook_task = asyncio.create_task(_invoke())
        stop_task = asyncio.create_task(self._stop_event.wait())
        try:
            done, _pending = await asyncio.wait(
                {hook_task, stop_task},
                timeout=self.client_stop_timeout,
                return_when=asyncio.FIRST_COMPLETED,
            )
        except asyncio.CancelledError:
            for task in (hook_task, stop_task):
                task.cancel()
            await asyncio.gather(hook_task, stop_task, return_exceptions=True)
            logger.info("ygg audit: client stop hook reason=cancelled")
            raise
        if hook_task in done:
            stop_task.cancel()
            await asyncio.gather(stop_task, return_exceptions=True)
            if hook_task.cancelled():
                logger.info("ygg audit: client stop hook reason=cancelled")
            else:
                exc = hook_task.exception()
                if exc is not None:
                    logger.info(
                        "ygg audit: client stop hook reason=%s",
                        type(exc).__name__,
                    )
            return
        for task in (hook_task, stop_task):
            task.cancel()
        await asyncio.gather(hook_task, stop_task, return_exceptions=True)
        if self._stop_event.is_set():
            logger.info("ygg audit: client stop hook reason=shutdown")
        else:
            logger.info("ygg audit: client stop hook reason=timeout")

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
                    handler(client_key, session_id),
                    live("REQUEST_TIMEOUT", REQUEST_TIMEOUT),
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
            await asyncio.wait_for(
                writer.drain(),
                live("FILE_DOWNLOAD_IDLE_TIMEOUT", FILE_DOWNLOAD_IDLE_TIMEOUT),
            )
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

    def _handler_accepts_attachments(
        self, handler: PromptHandler, prompt: Prompt
    ) -> bool:
        """Whether the prompt handler accepts the attachment argument, cached."""
        cached = self._handler_binding
        if cached is not None and cached[0] is handler:
            return cached[1]
        try:
            inspect.signature(handler).bind(prompt, None, "", ())
            accepts = True
        except (TypeError, ValueError):
            accepts = False
        self._handler_binding = (handler, accepts)
        return accepts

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
                    limit=MAX_FRAME_BYTES,
                    timeout=live("REQUEST_TIMEOUT", REQUEST_TIMEOUT),
                )
                frame = decode_frame(raw)
                dispatch = await self._dispatch_frame(
                    frame, writer, client_key, negotiated
                )
                if dispatch is _KEEP_READING:
                    continue
                return dispatch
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

    async def _dispatch_frame(
        self,
        frame: dict,
        writer: Any,
        client_key: str,
        negotiated: frozenset[str],
    ) -> Any:
        """Serve one already-decoded control frame, or return the prompt.

        Returns ``_KEEP_READING`` when the exchange must read another frame and
        ``None`` when the frame ended the exchange.
        """
        request_timeout = live("REQUEST_TIMEOUT", REQUEST_TIMEOUT)
        if self.model_catalog_provider is not None and frame.get("type") == "models":
            session_id = models_session_id(frame)
            try:
                catalog = await asyncio.wait_for(
                    self.model_catalog_provider(client_key, session_id),
                    request_timeout,
                )
            except Exception as exc:
                logger.debug(
                    "ygg model catalog failed (%s)",
                    type(exc).__name__,
                )
                await self._send(writer, error_frame(ERR_INTERNAL))
                return None
            response = models_frame(catalog)
            if response is None:
                await self._send(writer, error_frame(ERR_INTERNAL))
                return None
            if not await self._send(writer, response):
                return None
            return _KEEP_READING
        if (
            self.command_catalog_provider is not None
            and frame.get("type") == "commands"
        ):
            session_id = commands_session_id(frame)
            try:
                entries = self.command_catalog_provider(client_key, session_id)
                if inspect.isawaitable(entries):
                    entries = await asyncio.wait_for(entries, request_timeout)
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
            response = commands_frame(entries)
            if response is None:
                await self._send(
                    writer,
                    error_frame(ERR_COMMAND_CATALOG_UNAVAILABLE),
                )
                return None
            if not await self._send(writer, response):
                return None
            return _KEEP_READING
        delete_id = delete_session_id(frame)
        if delete_id is not None:
            await self._serve_delete(writer, client_key, delete_id)
            return None
        file_get = file_get_from_frame(frame)
        if file_get is not None:
            binary = "file-transfer-binary" in negotiated
            if "file-transfer" not in negotiated and not binary:
                await self._send(writer, error_frame(ERR_FILE_UNAVAILABLE))
                return None
            await self._serve_file(
                writer, client_key, file_get[0], file_get[1], binary=binary
            )
            return None
        return prompt_from_frame(frame)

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
                    elif len(exc.args) > 1 and "stream ended" in str(exc.args[1]):
                        # Client half-closed: keep the writer alive for the reply.
                        return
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
        """Drain a client that never negotiates ui-control.

        EOF means the client closed only its write side, so the turn keeps its
        writer and still delivers the reply; only cancellation ends it early.
        """
        try:
            while await reader.read(4096):
                pass
        except (ConnectionError, OSError):
            pass

    @staticmethod
    async def _close_writer(writer: Any) -> None:
        try:
            writer.close()
            await writer.wait_closed()
        except (ConnectionError, OSError):
            pass
