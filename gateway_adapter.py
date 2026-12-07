"""Hermes platform adapter for the Yggdrasil channel plugin.

All Hermes imports happen inside ``register`` and the lazy adapter factory so
the module (and ``transport.py``) stay usable without Hermes installed.
"""

from __future__ import annotations

import asyncio
import dataclasses
import inspect
import logging
from collections.abc import Mapping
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

logger = logging.getLogger(__name__)

PLATFORM_NAME = "ygg"
PLATFORM_LABEL = "Yggdrasil Channel"
PLATFORM_HINT = (
    "Clients reach this node over the public Yggdrasil network with a dial "
    "ticket from /ygg_info and authenticate with a signed hello using an "
    "allowlisted Ed25519 public key."
)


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

    @classmethod
    def get(cls) -> "ChannelService":
        if cls._instance is None:
            cls._instance = cls()
        return cls._instance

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
            server, self.server = self.server, None
            if server is not None:
                await server.stop()
            manager, self.manager = self.manager, None
            if manager is not None:
                await manager.stop()
            self.router.clear()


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


def build_prompt_handler(
    service: ChannelService, adapter: Any, event_factory: Callable[..., Any]
) -> transport.PromptHandler:
    async def _on_prompt(
        prompt: transport.Prompt, session: transport.StreamSession, client_key: str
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
        event = event_factory(text=prompt.text, source=source)
        service.router.reset(session.chat_id)
        session.slash_prompt = prompt.text.lstrip().startswith("/")
        try:
            await adapter.handle_message(event)
        except Exception as exc:
            logger.error("ygg prompt submission failed (%s)", type(exc).__name__)
            await session.fail(transport.ERR_INTERNAL)

    return _on_prompt


async def deliver_message(
    service: ChannelService,
    session: transport.StreamSession,
    content: str,
    *,
    finalize: bool,
) -> None:
    if session.terminal:
        return
    delta = service.router.consume(session.chat_id, content, final=finalize)
    if delta:
        await session.append(delta)
    if finalize and service.router.mark_terminal(session.chat_id):
        await session.finish()
        service.router.release(session.chat_id)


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

        async def connect(self, *, is_reconnect: bool = False) -> bool:
            del is_reconnect
            try:
                server = await service.start(
                    build_prompt_handler(service, self, event_factory)
                )
                model_catalog_provider = build_model_catalog_provider(self)
                if model_catalog_provider is not None:
                    server.model_catalog_provider = model_catalog_provider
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
            await deliver_message(service, session, content, finalize=finalize)
            return send_result(success=True, message_id=session.chat_id)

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
            await deliver_message(service, session, content, finalize=finalize)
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
        "platform_hint": PLATFORM_HINT,
        "max_message_length": 0,
        "emoji": "\U0001f310",
    }
    known = _platform_entry_fields()
    if "trusted_inbound" in known:
        kwargs["trusted_inbound"] = True
    if "supports_async_delivery" in known:
        kwargs["supports_async_delivery"] = False
    ctx.register_platform(**kwargs)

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

    _register_command(
        "ygg_info",
        handle_info,
        "Show the Yggdrasil address, ticket, status, and allowlist size",
    )
    _register_command(
        "ygg_allow",
        handle_allow,
        "Authorize a client public key: /ygg_allow <public-key>",
    )
    _register_command(
        "ygg_revoke",
        handle_revoke,
        "Revoke a client public key: /ygg_revoke <public-key>",
    )
