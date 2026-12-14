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
            self.core.ui.server = server
            return server

    async def stop(self) -> None:
        async with self._lock:
            self.cancel_all_ui_calls()
            for session in self.core.ui.state.clear_sessions():
                self.cancel_session_ui_calls(session)
                self.unbind_ui_session(session)
                self.router.release(session.chat_id)
                self.release_tool_tracking(session.chat_id)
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
