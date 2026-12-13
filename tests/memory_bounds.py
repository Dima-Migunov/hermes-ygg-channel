"""Memory-bound measurement for the per-client registries.

Plain script, never collected by pytest:

    python3 tests/memory_bounds.py

Runs 500 synthetic prompt cycles through each registry and reports the
``tracemalloc`` growth that survives. A flat number after the release-point
changes means every cycle gives its state back.
"""

from __future__ import annotations

import asyncio
import gc
import json
import sys
import tempfile
import tracemalloc
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import gateway_adapter  # noqa: E402
import transport  # noqa: E402

CYCLES = 500


class Clock:
    def __init__(self) -> None:
        self.now = 1_000.0

    def __call__(self) -> float:
        return self.now


class NullWriter:
    def write(self, payload: bytes) -> None:
        return None

    async def drain(self) -> None:
        return None


def _growth(work) -> tuple[int, int]:
    gc.collect()
    tracemalloc.start()
    try:
        baseline = tracemalloc.get_traced_memory()[0]
        work()
        gc.collect()
        current, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    return current - baseline, peak


def _row(name: str, growth: int, peak: int) -> None:
    print(
        f"{name:<24} {growth:>10d} B {peak:>10d} B"
        f"  per cycle {growth / CYCLES:>7.1f} B"
    )


def measure_quotas() -> tuple[int, int]:
    clock = Clock()
    quotas = transport.Quotas(2, 30, clock=clock)

    def work() -> None:
        for cycle in range(CYCLES):
            key = f"{cycle:064x}"
            assert quotas.acquire(key) is None
            clock.now += transport.PROMPT_RATE_WINDOW + 1
            quotas.release(key)

    return _growth(work)


def measure_server() -> tuple[int, int]:
    tmp = Path(tempfile.mkdtemp(dir="/tmp/opencode"))
    clock = Clock()
    server = transport.ChannelServer(
        transport.ChannelConfig(state_dir=tmp),
        transport.Allowlist(tmp / "allowlist.json", env_reader=lambda: ""),
        quotas=transport.Quotas(2, 30, clock=clock),
    )
    writer = NullWriter()

    def work() -> None:
        for cycle in range(CYCLES):
            key = f"{cycle:064x}"
            session = transport.StreamSession(
                writer,
                client_key=key,
                session_id="default",
                chat_id=f"{key}:default",
            )
            server._sessions[session.chat_id] = session
            server.quotas.acquire(key)
            server._sessions.pop(session.chat_id, None)
            clock.now += transport.PROMPT_RATE_WINDOW + 1
            server.quotas.release(key)
            server._log_rejection("invalid_prompt")

    return _growth(work)


def measure_service() -> tuple[int, int]:
    tmp = Path(tempfile.mkdtemp(dir="/tmp/opencode"))
    service = gateway_adapter.ChannelService(
        config=transport.ChannelConfig(state_dir=tmp),
        allowlist=transport.Allowlist(tmp / "allowlist.json", env_reader=lambda: ""),
        manager_factory=lambda config: None,
    )
    writer = NullWriter()

    async def work() -> None:
        for cycle in range(CYCLES):
            key = f"{cycle:064x}"
            session = transport.StreamSession(
                writer,
                client_key=key,
                session_id="default",
                chat_id=f"{key}:default",
            )
            service.bind_ui_session(session, session.chat_id)
            service.mark_tool_announced(session.chat_id, f"id:call-{cycle}")
            service.remember_tool_call(
                session.chat_id, f"call-{cycle}", "web_search", {"query": key}
            )
            service.history_tool_calls(session.chat_id, [{"role": "user"}])
            service.pending_tool_calls(session.chat_id)
            service.router.consume(session.chat_id, "hello")
            await service.stop()

    return _growth(lambda: asyncio.run(work()))


def measure_router() -> tuple[int, int]:
    router = gateway_adapter.ResponseRouter()

    def work() -> None:
        for cycle in range(CYCLES):
            chat_id = f"chat-{cycle}"
            router.consume(chat_id, "hello")
            router.mark_terminal(chat_id)
            router.release(chat_id)

    return _growth(work)


def main() -> int:
    print(f"{'registry':<24} {'growth':>12} {'peak':>12}")
    for name, measure in (
        ("Quotas", measure_quotas),
        ("ChannelServer", measure_server),
        ("ChannelService", measure_service),
        ("ResponseRouter", measure_router),
    ):
        growth, peak = measure()
        _row(name, growth, peak)
    print(json.dumps({"ok": True}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
