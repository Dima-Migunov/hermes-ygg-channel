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
files = _sibling.import_sibling("files", __package__, __file__)
results = _sibling.import_sibling("results", __package__, __file__)
_tools_names = _sibling.import_sibling("tools_names", __package__, __file__)
PLATFORM_NAME = _tools_names.PLATFORM_NAME
UI_TOOL_NAMES = _tools_names.UI_TOOL_NAMES
base_tool_name = _tools_names.base_tool_name

from hermes_channel_common.adapter import (
    ChannelCore,
    ResponseRouter as _LibraryResponseRouter,
    build_adapter_class as _library_build_adapter_class,
    live_agent,
    read_field,
    turn_agent,
)
from hermes_channel_common.metadata import (
    build_command_catalog as _library_build_command_catalog,
    build_metadata,
    build_model_catalog_provider as _library_model_catalog_provider,
    fallback_command_catalog as _library_fallback_command_catalog,
    normalize_command_name as _normalize_command_name,
    session_latency_ms,
    utc_timestamp,
)
from hermes_channel_common.payload import (
    TOOL_ARG_DEPTH_MAX,
    TOOL_ARG_ITEMS_MAX,
    TOOL_ARG_KEYS_MAX,
    TOOL_ARG_MAX_BYTES,
    TOOL_ARG_STRING_MAX,
    TOOL_ARG_UI_DEPTH_MAX,
    TOOL_ARG_UI_ITEMS_MAX,
    TOOL_ARG_UI_KEYS_MAX,
    TOOL_ARG_UI_MAX_BYTES,
    TOOL_ARG_UI_STRING_MAX,
    bound_tool_arguments,
    clip_utf8,
    is_secret_key,
    json_size,
    redact_secret_values,
)
from hermes_channel_common.tool_stream import (
    FrameDebug,
    ToolStream,
    agent_history,
    argument_strings,
    line_matches_record,
    progress_lines,
    recent_tool_calls,
    tool_call_content_key,
    tool_call_key,
    tool_call_record,
)
from hermes_channel_common import ui_sessions as _ui_sessions_module

try:
    from hermes_channel_common.managed_files import ManagedFiles
    _MANAGED_FILES_IMPORT_ERROR = None
except Exception as exc:
    ManagedFiles = None
    _MANAGED_FILES_IMPORT_ERROR = type(exc).__name__
_DEFAULT_MANAGED_FILES = ManagedFiles

_base_tool_name = base_tool_name
_DEFERRED_UI_WRITES = _ui_sessions_module._DEFERRED_WRITES

logger = logging.getLogger(__name__)


class ResponseRouter(_LibraryResponseRouter):
    """The Ygg channel streams partial content immediately (no line tail)."""

    def __init__(self, debug: Any = None) -> None:
        super().__init__(debug=debug, buffer_lines=False)

PLATFORM_LABEL = "Yggdrasil Channel"
PLATFORM_HINT = (
    "Clients reach this node over the public Yggdrasil network with a dial "
    "ticket from /ygg_info and authenticate with a signed hello using an "
    "allowlisted Ed25519 public key."
)

METADATA_SCHEMA = 1
CLARIFY_SKIP_VALUE = "__ygg_clarify_skip__"
CLARIFY_CANCEL_VALUE = "__ygg_clarify_cancel__"
TOOL_PREFIX = "ygg_"
IMAGE_MIME_TYPES = frozenset({"image/png", "image/jpeg", "image/gif", "image/webp"})
DEFAULT_CANCEL_TIMEOUT = 5.0


class _ActiveTurn:
    def __init__(
        self,
        *,
        chat_id: str,
        adapter: Any,
        source: Any,
        session_key: Optional[str],
        event: Any,
        session: Any,
    ) -> None:
        self.chat_id = chat_id
        self.adapter = adapter
        self.source = source
        self.session_key = session_key
        self.event = event
        self.session = session
        self.completed = asyncio.Event()
        self.processing_started = False
        self.cancel_started = False
        self.cancel_done = asyncio.Event()
        self.cancel_result: Optional[str] = None


def _bound_tool_arguments(
    arguments: Any, tool_name: str = ""
) -> Optional[tuple[dict, bool]]:
    return bound_tool_arguments(arguments, tool_name, tool_prefix=TOOL_PREFIX)


def _tool_call_record(call: Any) -> Optional[dict]:
    return tool_call_record(call, TOOL_PREFIX)


def _recent_tool_calls(messages: list) -> list[dict]:
    return recent_tool_calls(messages, TOOL_PREFIX)


def _tool_call_key(record: Mapping) -> str:
    return tool_call_key(record)


_json_size = json_size
_clip_utf8 = clip_utf8
_redact_secret_values = redact_secret_values
_is_secret_key = is_secret_key
_tool_call_content_key = tool_call_content_key
_turn_agent = turn_agent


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
    return service.core.tool_frames(adapter, session, delta)


def _plugin_command_map() -> dict[str, dict]:
    return {
        name: {"description": description, "args_hint": args_hint}
        for name, description, args_hint, _handler in _PLUGIN_COMMANDS
    }


def build_command_catalog(client_key: str = "", session_id: str = "") -> list[dict]:
    """Gateway-available built-ins plus the plugin's slash commands."""
    return _library_build_command_catalog(
        _plugin_command_map(), client_key=client_key, session_id=session_id
    )


def _fallback_command_catalog() -> list[dict]:
    return _library_fallback_command_catalog(_plugin_command_map())


class ChannelService:
    """Owns the sidecar, allowlist, listener, and the shared channel core."""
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
        self._server: Optional[transport.ChannelServer] = None
        self._manager_factory = manager_factory
        self._lock = asyncio.Lock()
        self.core = ChannelCore(
            platform_name=PLATFORM_NAME,
            label=PLATFORM_LABEL,
            hint=PLATFORM_HINT,
            tool_prefix=TOOL_PREFIX,
            stream_source=_session_source,
            clarify_skip=CLARIFY_SKIP_VALUE,
            clarify_cancel=CLARIFY_CANCEL_VALUE,
            clarify_gateway=lambda: _gateway_clarify(),
            binder=lambda arguments, name: _bound_tool_arguments(arguments, name),
            router_buffer_lines=False,
        )
        self.file_offers = files.FileOffers()
        self._active_turns: dict[str, _ActiveTurn] = {}
        self.cancel_timeout = DEFAULT_CANCEL_TIMEOUT

    @classmethod
    def get(cls) -> "ChannelService":
        if cls._instance is None:
            cls._instance = cls()
        return cls._instance

    @classmethod
    def reset_for_tests(cls) -> None:
        """Drop the singleton between tests; ``get()`` stays the Hermes entry."""
        cls._instance = None

    @property
    def router(self) -> ResponseRouter:
        return self.core.router

    @property
    def ui(self) -> Any:
        return self.core.ui

    @property
    def server(self) -> Optional[transport.ChannelServer]:
        return self._server

    @server.setter
    def server(self, value: Optional[transport.ChannelServer]) -> None:
        self._server = value
        core = getattr(self, "core", None)
        if core is not None:
            core.ui.server = value

    @property
    def _pending_tools(self) -> dict:
        return self.core.tools._pending

    def release_tool_tracking(self, chat_id: str) -> None:
        self.core.tools.release_tracking(chat_id)

    def clear_pending(self) -> None:
        self.core.tools.clear_pending()

    def history_tool_calls(self, chat_id: str, messages: list) -> list[dict]:
        return self.core.tools.history_tool_calls(chat_id, messages)

    def mark_tool_announced(self, chat_id: str, key: str) -> bool:
        return self.core.tools.mark_announced(chat_id, key)

    def tool_announced(self, chat_id: str, key: str) -> bool:
        return self.core.tools.is_announced(chat_id, key)

    def remember_tool_call(
        self, session_id: str, tool_call_id: str, name: str, arguments: Any
    ) -> None:
        self.core.tools.remember_tool_call(session_id, tool_call_id, name, arguments)

    def pending_tool_calls(self, session_id: str) -> list[dict]:
        return self.core.tools.pending_tool_calls(session_id)

    def forget_tool_call(self, session_id: str, key: str) -> None:
        self.core.tools.forget_tool_call(session_id, key)

    def claim_tool_call(
        self, session_id: str, tool_name: str, tool_call_id: str = ""
    ) -> Optional[dict]:
        return self.core.tools.claim_tool_call(session_id, tool_name, tool_call_id)

    def bind_ui_session(
        self, session: transport.StreamSession, session_id: str = ""
    ) -> None:
        self.core.ui.bind(session, session_id)

    def unbind_ui_session(self, session: transport.StreamSession) -> None:
        self.core.ui.unbind(session)

    def find_ui_session(
        self, session_id: str
    ) -> Optional[transport.StreamSession]:
        return self.core.ui.find(session_id)

    def ui_call_count(self, session: transport.StreamSession) -> int:
        return self.core.ui.call_count(session)

    def begin_ui_call(
        self,
        session: transport.StreamSession,
        hermes_session_id: str,
        tool_call_id: str,
        mode: str,
    ) -> Optional[Any]:
        return self.core.ui.begin_call(session, hermes_session_id, tool_call_id, mode)

    async def _ui_emit(
        self, session: transport.StreamSession, method: str, *args: Any, **kwargs: Any
    ) -> Any:
        return await self.core.ui.emit(session, method, *args, **kwargs)

    def resolve_ui_response(
        self, session: transport.StreamSession, frame: dict
    ) -> bool:
        return self.core.ui.resolve_response(session, frame)

    def finish_ui_call(self, pending: Any, result: Any) -> None:
        self.core.ui.finish_call(pending, result)

    def cancel_ui_call(
        self, session: transport.StreamSession, tool_call_id: str
    ) -> Optional[Any]:
        return self.core.ui.cancel_call(session, tool_call_id)

    def cancel_session_ui_calls(self, session: transport.StreamSession) -> None:
        self.core.ui.cancel_session(session)

    def cancel_all_ui_calls(self) -> None:
        self.core.ui.cancel_all()

    async def present_ui(self, arguments: dict, context: dict) -> str:
        return await self.core.ui.present(arguments, context)

    async def begin_ui_wait(
        self, mode: str, arguments: dict, context: dict
    ) -> tuple[Optional[Any], str]:
        return await self.core.ui.begin_wait(mode, arguments, context)

    async def await_ui_wait(self, pending: Any) -> str:
        return await self.core.ui.await_wait(pending)

    async def wait_ui_call(
        self, mode: str, arguments: dict, context: dict
    ) -> str:
        return await self.core.ui.wait(mode, arguments, context)

    @property
    def config(self) -> transport.ChannelConfig:
        if self._config is None:
            self._config = transport.load_config()
        return transport.ensure_state_layout(self._config)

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
            try:
                transport.repair_state_permissions(config)
            except PermissionError as exc:
                raise transport.ConfigError(str(exc)) from None
            allowlist = self.allowlist
            server = transport.ChannelServer(config, allowlist, prompt_handler)
            server.on_ui_response = self.resolve_ui_response
            server.on_session_end = self._release_session_state
            server.on_client_stop = self._on_client_stop
            server.command_catalog_provider = build_command_catalog
            server.file_offer_provider = self.lookup_file_offer
            server.managed_files_handler = build_managed_files_handler(config)
            try:
                try:
                    await server.start()
                except OSError as exc:
                    raise _local_port_bind_error(config.local_port, exc) from None
                effective_config = dataclasses.replace(
                    config, local_port=server.port
                )
                factory = self._manager_factory
                sidecar = _sibling.import_sibling(
                    "sidecar", __package__, __file__
                )
                SidecarManager = sidecar.SidecarManager
                manager = (
                    factory(effective_config)
                    if factory is not None
                    else SidecarManager(effective_config)
                )
                self.manager = manager
                await manager.start()
            except BaseException:
                manager, self.manager = self.manager, None
                if manager is not None:
                    try:
                        await manager.stop()
                    except Exception:
                        pass
                try:
                    await server.stop()
                except Exception:
                    pass
                raise
            self.server = server
            self.core.ui.server = server
            return server

    async def stop(self) -> None:
        async with self._lock:
            self.cancel_all_ui_calls()
            for session in self.core.ui.state.clear_sessions():
                self._forget_active_turn(session.chat_id, session=session)
                self.cancel_session_ui_calls(session)
                self.unbind_ui_session(session)
                self.router.release(session.chat_id)
                self.release_tool_tracking(session.chat_id)
            for chat_id in list(self._active_turns):
                self._forget_active_turn(chat_id)
            self.core.tools.clear_pending()
            self.file_offers.clear()
            server, self.server = self.server, None
            self.core.ui.server = None
            if server is not None:
                await server.stop()
            manager, self.manager = self.manager, None
            if manager is not None:
                await manager.stop()
            self.router.clear()

    def lookup_file_offer(self, client_key: str, file_id: str) -> Optional[Any]:
        return self.file_offers.get(client_key, file_id)

    def _remember_active_turn(
        self,
        session: transport.StreamSession,
        adapter: Any,
        source: Any,
        event: Any,
    ) -> _ActiveTurn:
        turn = _ActiveTurn(
            chat_id=session.chat_id,
            adapter=adapter,
            source=source,
            session_key=_derive_session_key(adapter, source, event),
            event=event,
            session=session,
        )
        self._active_turns[session.chat_id] = turn
        return turn

    def _forget_active_turn(
        self,
        chat_id: str,
        *,
        session: Any = None,
        turn: Optional[_ActiveTurn] = None,
    ) -> None:
        current = self._active_turns.get(chat_id)
        if current is None:
            return
        if session is not None and current.session is not session:
            return
        if turn is not None and current is not turn:
            return
        current.completed.set()
        self._active_turns.pop(chat_id, None)

    def _find_turn_for_event(self, event: Any) -> Optional[_ActiveTurn]:
        for turn in self._active_turns.values():
            if turn.event is event:
                return turn
        chat_id = _event_chat_id(event)
        if chat_id:
            turn = self._active_turns.get(chat_id)
            if turn is not None and (
                turn.event is None
                or getattr(turn.event, "source", None)
                is getattr(event, "source", None)
            ):
                return turn
        return None

    def mark_processing_started(self, event: Any) -> None:
        turn = self._find_turn_for_event(event)
        if turn is not None:
            turn.processing_started = True

    def mark_processing_completed(self, event: Any, outcome: Any = None) -> None:
        del outcome
        turn = self._find_turn_for_event(event)
        if turn is not None:
            turn.completed.set()

    async def _on_client_stop(self, session: transport.StreamSession) -> None:
        self.cancel_session_ui_calls(session)
        await self.cancel_active_turn(session.chat_id)

    async def cancel_active_turn(self, chat_id: str) -> Optional[str]:
        """Request cancellation of the active Hermes turn for *chat_id*.

        Bounded and idempotent: concurrent or repeated calls share one
        cancellation request and wait for the same completion result.
        """
        turn = self._active_turns.get(chat_id)
        if turn is None:
            return None
        if turn.cancel_started:
            if not turn.cancel_done.is_set():
                try:
                    await asyncio.wait_for(
                        turn.cancel_done.wait(), timeout=self.cancel_timeout
                    )
                except asyncio.TimeoutError:
                    pass
            return turn.cancel_result
        turn.cancel_started = True
        if turn.completed.is_set():
            turn.cancel_result = "completed"
            turn.cancel_done.set()
            return turn.cancel_result
        try:
            turn.cancel_result = await asyncio.wait_for(
                self._cancel_turn(turn), timeout=self.cancel_timeout
            )
        except asyncio.TimeoutError:
            logger.info("ygg audit: client stop cancel reason=timeout")
            turn.cancel_result = "timeout"
        except asyncio.CancelledError:
            logger.info("ygg audit: client stop cancel reason=cancelled")
            turn.cancel_result = "cancelled"
            raise
        except Exception as exc:
            logger.info(
                "ygg audit: client stop cancel reason=%s", type(exc).__name__
            )
            turn.cancel_result = "error"
        finally:
            if turn.cancel_result is None:
                turn.cancel_result = "error"
            turn.cancel_done.set()
        return turn.cancel_result

    async def _cancel_turn(self, turn: _ActiveTurn) -> str:
        if turn.completed.is_set():
            return "completed"
        adapter = turn.adapter
        source = turn.source
        agent = live_agent(adapter, source)
        if agent is not None:
            interrupt = getattr(agent, "interrupt", None)
            if callable(interrupt):
                try:
                    args, kwargs = _interrupt_call_arguments(interrupt)
                    await _await_if_needed(interrupt(*args, **kwargs))
                except Exception as exc:
                    logger.info(
                        "ygg audit: client stop interrupt reason=%s",
                        type(exc).__name__,
                    )
        session_key = turn.session_key
        source_chat_id = read_field(source, "chat_id")
        if not isinstance(source_chat_id, str) or not source_chat_id:
            source_chat_id = turn.chat_id
        activity = getattr(adapter, "interrupt_session_activity", None)
        if session_key and callable(activity):
            try:
                await _call_seam(
                    activity,
                    (
                        ((session_key, source_chat_id), {}),
                        ((session_key,), {"chat_id": source_chat_id}),
                        ((session_key,), {}),
                    ),
                )
            except Exception as exc:
                logger.info(
                    "ygg audit: client stop activity reason=%s",
                    type(exc).__name__,
                )
        if agent is None and session_key:
            cancel_processing = getattr(
                adapter, "cancel_session_processing", None
            )
            if callable(cancel_processing):
                try:
                    await _call_seam(
                        cancel_processing,
                        (
                            (
                                (session_key,),
                                {
                                    "release_guard": True,
                                    "discard_pending": False,
                                },
                            ),
                            ((session_key,), {}),
                        ),
                    )
                except Exception as exc:
                    logger.info(
                        "ygg audit: client stop processing reason=%s",
                        type(exc).__name__,
                    )
        if not turn.completed.is_set():
            await turn.completed.wait()
        return "cancelled"

    def _release_session_state(self, session: transport.StreamSession) -> None:
        current = (
            self.server.session_for(session.chat_id)
            if self.server is not None
            else None
        )
        if current is None or current is session:
            self._forget_active_turn(session.chat_id, session=session)
            self.cancel_session_ui_calls(session)
            self.core.release_turn_state(session.chat_id)
            self.core.tools.release(session.chat_id, session.chat_id)
            self.unbind_ui_session(session)
            self.router.release(session.chat_id)
            self.release_tool_tracking(session.chat_id)


def _local_port_bind_error(
    port: int, exc: OSError
) -> transport.ConfigError:
    if port == 0:
        return transport.ConfigError(
            "could not bind the loopback listener on an OS-assigned port "
            f"({type(exc).__name__})"
        )
    return transport.ConfigError(
        f"HERMES_YGG_LOCAL_PORT={port} is already in use or cannot be bound "
        f"({type(exc).__name__})"
    )


def _served_files_root(
    config: Optional[transport.ChannelConfig],
) -> Optional[Path]:
    if config is not None and getattr(config, "files_dir", None) is not None:
        return files.files_dir_from_env(
            {"HERMES_YGG_FILES_DIR": str(config.files_dir)}
        )
    return files.files_dir_from_env()


def build_managed_files_handler(
    config: Optional[transport.ChannelConfig] = None,
) -> Optional[Any]:
    """Build the shared managed-files service; failures leave it unset."""
    if ManagedFiles is None:
        logger.info(
            "ygg managed files unavailable (%s)",
            _MANAGED_FILES_IMPORT_ERROR or "ImportError",
        )
        return None
    try:
        from hermes_channel_common.managed_files import ManagedFiles as service_cls
    except Exception as exc:
        logger.info("ygg managed files unavailable (%s)", type(exc).__name__)
        return None
    if ManagedFiles is not _DEFAULT_MANAGED_FILES:
        service_cls = ManagedFiles
    try:
        return service_cls.from_environment(
            served_root=_served_files_root(config)
        )
    except Exception as exc:
        reason = getattr(exc, "code", None)
        if not isinstance(reason, str) or not reason:
            reason = type(exc).__name__
        logger.info("ygg managed files unavailable (%s)", reason)
        return None


def format_info(service: ChannelService) -> str:
    config = service.config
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
        f"state dir: {config.state_dir}",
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


def _event_session_key(event: Any) -> Optional[str]:
    source = read_field(event, "source")
    for holder in (event, source):
        value = read_field(holder, "session_key")
        if isinstance(value, str) and value:
            return value
    metadata = read_field(event, "metadata")
    if isinstance(metadata, Mapping):
        value = metadata.get("session_key")
        if isinstance(value, str) and value:
            return value
    return None


def _event_chat_id(event: Any) -> Optional[str]:
    source = read_field(event, "source")
    value = read_field(source, "chat_id") or read_field(event, "chat_id")
    return value if isinstance(value, str) and value else None


def _derive_session_key(
    adapter: Any, source: Any, event: Any
) -> Optional[str]:
    accessor = getattr(adapter, "_source_session_key", None)
    if callable(accessor):
        try:
            value = accessor(source)
        except Exception:
            value = None
        if isinstance(value, str) and value:
            return value
    event_accessor = getattr(adapter, "_event_session_key", None)
    if callable(event_accessor):
        try:
            value = event_accessor(event)
        except Exception:
            value = None
        if isinstance(value, str) and value:
            return value
    return _event_session_key(event)


async def _await_if_needed(value: Any) -> Any:
    if inspect.isawaitable(value):
        return await value
    return value


def _interrupt_call_arguments(
    interrupt: Any,
) -> tuple[tuple[Any, ...], dict[str, Any]]:
    try:
        parameters = inspect.signature(interrupt).parameters
    except (TypeError, ValueError):
        return (), {}
    has_var_kw = any(
        parameter.kind is inspect.Parameter.VAR_KEYWORD
        for parameter in parameters.values()
    )
    positional: list[Any] = []
    kwargs: dict[str, Any] = {}
    message = parameters.get("message")
    if message is not None:
        if message.kind is inspect.Parameter.POSITIONAL_ONLY:
            positional.append("")
        else:
            kwargs["message"] = ""
    elif has_var_kw:
        kwargs["message"] = ""
    hard_cancel = parameters.get("hard_cancel")
    if hard_cancel is not None:
        if hard_cancel.kind is not inspect.Parameter.POSITIONAL_ONLY:
            kwargs["hard_cancel"] = True
    elif has_var_kw:
        kwargs["hard_cancel"] = True
    return tuple(positional), kwargs


async def _call_seam(
    func: Any, variants: tuple[tuple[tuple[Any, ...], dict[str, Any]], ...]
) -> Any:
    try:
        signature = inspect.signature(func)
    except (TypeError, ValueError):
        args, kwargs = variants[0]
        return await _await_if_needed(func(*args, **kwargs))
    for args, kwargs in variants:
        try:
            signature.bind(*args, **kwargs)
        except TypeError:
            continue
        return await _await_if_needed(func(*args, **kwargs))
    args, kwargs = variants[0]
    return await _await_if_needed(func(*args, **kwargs))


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
        turn = service._remember_active_turn(session, adapter, source, event)
        try:
            await adapter.handle_message(event)
            # Some Hermes versions assign the durable session id while handling
            # the first prompt, so bind the alias again after dispatch.
            service.bind_ui_session(
                session, _hermes_session_id(adapter, source)
            )
        except Exception as exc:
            service._forget_active_turn(session.chat_id, turn=turn)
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
    await service.core.deliver(
        session,
        content,
        finalize=finalize,
        metadata_factory=lambda current: service.core.response_metadata(
            adapter, current
        ),
        tool_frames_factory=lambda current, delta: service.core.tool_frames(
            adapter, current, delta
        ),
    )


def build_model_catalog_provider(adapter: Any) -> Optional[Callable[..., Any]]:
    """Read a session's model catalog through Hermes' public accessors."""
    return _library_model_catalog_provider(
        adapter,
        source_for=lambda client_key, chat_id: _stream_source_for(
            adapter, client_key, chat_id
        ),
        make_chat_id=transport.make_chat_id,
        max_models=transport.MAX_MODELS_PER_PROVIDER,
        on_error=lambda exc: logger.debug(
            "ygg model catalog accessor failed: %s", type(exc).__name__
        ),
    )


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


def _gateway_clarify() -> Any:
    from approval import clarify_gateway

    return clarify_gateway


def build_adapter_class(
    service: ChannelService,
    base: Any,
    platform: Any,
    send_result: Any,
    event_factory: Callable[..., Any],
) -> Any:
    Adapter = _library_build_adapter_class(
        service.core, base, platform, send_result
    )

    class YggChannelAdapter(Adapter):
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

        async def on_processing_start(self, event: Any) -> None:
            service.mark_processing_started(event)
            parent = getattr(super(), "on_processing_start", None)
            if callable(parent):
                await _await_if_needed(parent(event))

        async def on_processing_complete(
            self, event: Any, outcome: Any = None
        ) -> None:
            try:
                parent = getattr(super(), "on_processing_complete", None)
                if callable(parent):
                    await _call_seam(
                        parent,
                        (
                            ((event, outcome), {}),
                            ((event,), {"outcome": outcome}),
                            ((event,), {}),
                        ),
                    )
            finally:
                service.mark_processing_completed(event, outcome)

    return YggChannelAdapter


def register(ctx: Any) -> None:
    """Hermes plugin entry point."""
    transport.ensure_state_layout()
    from gateway.config import Platform
    from gateway.platforms.base import BasePlatformAdapter, SendResult
    from gateway.platforms.event import MessageEvent

    service = ChannelService.get()

    ygg_tools = _sibling.import_sibling("tools", __package__, __file__)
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
