"""Small Hermes stand-ins shared by adapter and end-to-end tests."""

from __future__ import annotations

import dataclasses
import sys
import types
from typing import Any


class Platform(str):
    pass


class SendResult:
    def __init__(
        self,
        success: bool = True,
        message_id: Any = None,
        error: Any = None,
    ) -> None:
        self.success = success
        self.message_id = message_id
        self.error = error


class MessageEvent:
    def __init__(self, text: str, source: Any) -> None:
        self.text = text
        self.source = source


class FakeBaseAdapter:
    def __init__(self, config: Any = None, platform: Any = None) -> None:
        self.config = config
        self.platform = platform
        self.connected = False
        self.events: list[Any] = []

    def build_source(self, **kwargs: Any) -> dict:
        return dict(kwargs)

    async def handle_message(self, event: Any) -> None:
        self.events.append(event)

    def _mark_connected(self) -> None:
        self.connected = True

    def _mark_disconnected(self) -> None:
        self.connected = False


class FakeContext:
    def __init__(self) -> None:
        self.platforms: list[dict] = []
        self.commands: list[dict] = []

    def register_platform(self, **kwargs: Any) -> None:
        self.platforms.append(kwargs)

    def register_command(self, **kwargs: Any) -> None:
        self.commands.append(kwargs)


class FakeManager:
    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail
        self.started = 0
        self.stopped = 0
        self.status = "stopped"

    async def start(self) -> None:
        if self.fail:
            raise RuntimeError("sidecar unavailable")
        self.started += 1
        self.status = "ready"

    async def stop(self) -> None:
        self.stopped += 1
        self.status = "stopped"

    def info(self) -> dict:
        return {
            "status": self.status,
            "address": "200:1::1" if self.status == "ready" else None,
            "public_port": 4242 if self.status == "ready" else None,
            "peers": 3 if self.status == "ready" else 0,
            "ticket": "ygg://[200:1::1]:4242?key=" + "ab" * 32
            if self.status == "ready"
            else None,
            "last_error": None if self.status == "ready" else "not started",
        }


class FakeServer:
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.running = False
        self.sessions: dict[str, Any] = {}
        self.prompt_handler = None
        config = args[0] if args else kwargs.get("config")
        self.port = getattr(config, "local_port", 0) or 4242

    async def start(self, host: str = "127.0.0.1") -> None:
        if host != "127.0.0.1":
            raise ValueError("not loopback")
        self.running = True

    async def stop(self) -> None:
        self.running = False

    def set_prompt_handler(self, handler: Any) -> None:
        self.prompt_handler = handler

    def session_for(self, chat_id: str) -> Any:
        return self.sessions.get(chat_id)


def install_fake_gateway(monkeypatch, *, trusted_inbound: bool = True) -> None:
    gateway = types.ModuleType("gateway")
    config = types.ModuleType("gateway.config")
    config.Platform = Platform
    platforms = types.ModuleType("gateway.platforms")
    base = types.ModuleType("gateway.platforms.base")
    base.BasePlatformAdapter = FakeBaseAdapter
    base.SendResult = SendResult
    event = types.ModuleType("gateway.platforms.event")
    event.MessageEvent = MessageEvent

    monkeypatch.setitem(sys.modules, "gateway", gateway)
    monkeypatch.setitem(sys.modules, "gateway.config", config)
    monkeypatch.setitem(sys.modules, "gateway.platforms", platforms)
    monkeypatch.setitem(sys.modules, "gateway.platforms.base", base)
    monkeypatch.setitem(sys.modules, "gateway.platforms.event", event)

    if trusted_inbound:
        registry = types.ModuleType("gateway.platform_registry")

        @dataclasses.dataclass
        class PlatformEntry:
            name: str
            label: str
            adapter_factory: Any
            check_fn: Any
            validate_config: Any
            platform_hint: Any
            max_message_length: int
            emoji: str
            trusted_inbound: bool = False
            supports_async_delivery: bool = True
            install_hint: str = ""

        registry.PlatformEntry = PlatformEntry
        monkeypatch.setitem(sys.modules, "gateway.platform_registry", registry)
    else:
        monkeypatch.delitem(sys.modules, "gateway.platform_registry", raising=False)
