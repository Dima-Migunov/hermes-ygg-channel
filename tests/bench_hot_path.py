"""Hot-path micro-benchmarks; run explicitly, never collected by pytest.

    python3 tests/bench_hot_path.py

Reports ``perf_counter`` medians and ``tracemalloc`` peaks for the four paths
this change touches: streaming chunking, tool-frame matching, inbound frame
dispatch, and a 100 MiB file download over loopback. No external network.
"""

from __future__ import annotations

import asyncio
import gc
import hashlib
import json
import statistics
import sys
import tempfile
import time
import tracemalloc
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "tests") not in sys.path:
    sys.path.insert(0, str(ROOT / "tests"))

import gateway_adapter  # noqa: E402
import transport  # noqa: E402
from helpers import free_port, hello_frame, open_client, read_json, write_frame  # noqa: E402

REPEATS = 5
MIXED_TEXT = "aé€😀" * 104_858  # ~1 MiB of mixed 1-4 byte characters
RECORDS = 200
PROGRESS_LINES = 20


def _measure(work: Callable[[], Any], repeats: int = REPEATS) -> tuple[float, int]:
    """Median wall time and peak traced memory for ``work``."""
    samples: list[float] = []
    gc.collect()
    tracemalloc.start()
    try:
        for _ in range(repeats):
            start = time.perf_counter()
            work()
            samples.append(time.perf_counter() - start)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    return statistics.median(samples), peak


def _row(name: str, seconds: float, peak: int, note: str = "") -> None:
    print(f"{name:<24} {seconds * 1000:>10.3f} ms {peak / 1024:>10.1f} KiB  {note}")


def bench_chunk_text() -> None:
    text = MIXED_TEXT

    def work() -> None:
        chunks = transport.chunk_text(text)
        assert "".join(chunks) == text

    seconds, peak = _measure(work)
    _row("chunk_text 1 MiB", seconds, peak, f"{len(text)} chars")


class _BenchService:
    """Static stand-in for ChannelService on the tool-frame matching path."""

    def __init__(self, records: list[dict]) -> None:
        self.records = records
        self.announced: dict[str, set[str]] = {}
        self.pending: dict[str, list[dict]] = {}

    def pending_tool_calls(self, session_id: str) -> list[dict]:
        return list(self.pending.get(session_id, ()))

    def history_tool_calls(self, chat_id: str, messages: list) -> list[dict]:
        del chat_id, messages
        return []

    def tool_announced(self, chat_id: str, key: str) -> bool:
        return key in self.announced.get(chat_id, ())

    def mark_tool_announced(self, chat_id: str, key: str) -> bool:
        announced = self.announced.setdefault(chat_id, set())
        if key in announced:
            return False
        announced.add(key)
        return True

    def forget_tool_call(self, session_id: str, key: str) -> None:
        queue = self.pending.get(session_id)
        if queue is None:
            return
        self.pending[session_id] = [item for item in queue if item["key"] != key]


def _records(count: int) -> list[dict]:
    records = []
    for index in range(count):
        arguments = {"query": f"benchmark needle {index:04d} unique"}
        records.append(
            {
                "id": f"call-{index}",
                "name": "web_search",
                "arguments": arguments,
                "key": f"id:call-{index}",
            }
        )
    return records


def bench_tool_frames() -> None:
    records = _records(RECORDS)
    delta = "\n".join(
        f"Searching: benchmark needle {index:04d} unique"
        for index in range(PROGRESS_LINES)
    )
    service = _BenchService(records)
    session = SimpleNamespace(chat_id="chat")

    def work() -> None:
        service.announced.clear()
        service.pending = {"": list(records)}
        frames = gateway_adapter.collect_tool_frames(service, None, session, delta)
        assert frames
        assert len(frames) <= PROGRESS_LINES

    seconds, peak = _measure(work)
    _row("tool frames 200x20", seconds, peak, f"{RECORDS} records")


class _Lines:
    """Minimal LineReader stand-in: one prompt line per read."""

    def __init__(self) -> None:
        self.line = transport.encode_frame({"type": "prompt", "text": "hi"})[:-1]

    async def read_line(self, **kwargs: Any) -> bytes:
        del kwargs
        return self.line


class _Writer:
    async def drain(self) -> None:
        return None

    def write(self, payload: bytes) -> int:
        return len(payload)


def bench_dispatch() -> None:
    tmp = Path(tempfile.mkdtemp(dir="/tmp/opencode"))
    server = transport.ChannelServer(
        transport.ChannelConfig(state_dir=tmp, local_port=free_port()),
        transport.Allowlist(tmp / "allowlist.json", env_reader=lambda: ""),
    )
    lines = _Lines()
    writer = _Writer()

    async def run() -> None:
        for _ in range(1000):
            prompt = await server._read_prompt_frame(
                lines, writer, "ab" * 32, frozenset()
            )
            assert prompt is not None and prompt.text == "hi"

    def work() -> None:
        asyncio.run(run())

    seconds, peak = _measure(work, repeats=3)
    _row("1000 routed frames", seconds, peak)


def _make_asset(size: int) -> tuple[Path, str]:
    tmp = Path(tempfile.mkdtemp(dir="/tmp/opencode"))
    path = tmp / "asset.bin"
    digest = hashlib.sha256()
    block = bytes(range(256)) * 4096  # 1 MiB
    with path.open("wb") as handle:
        remaining = size
        while remaining:
            piece = block[: min(len(block), remaining)]
            handle.write(piece)
            digest.update(piece)
            remaining -= len(piece)
    return path, digest.hexdigest()


async def _download(
    server: transport.ChannelServer, size: int, key: Any
) -> tuple[float, int]:
    reader, writer, nonce = await open_client(server.port)
    await write_frame(
        writer,
        {**hello_frame(key, nonce), "features": ["file-transfer", "file-transfer-binary"]},
    )
    await read_json(reader)
    await write_frame(writer, {"type": "file_get", "file_id": "file-1", "offset": 0})
    header = transport.parse_file_data_start(await reader.readuntil(b"\n"))
    assert header is not None and header["remaining"] == size
    received = 0
    while received < size:
        chunk = await reader.read(256 * 1024)
        if not chunk:
            break
        received += len(chunk)
    writer.close()
    await writer.wait_closed()
    assert received == size
    return 1.0, received


def bench_download() -> None:
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

    key = Ed25519PrivateKey.from_private_bytes(bytes(range(32)))
    public_key = key.public_key().public_bytes_raw().hex()
    size = 100 * 1024 * 1024
    path, digest = _make_asset(size)
    tmp = Path(tempfile.mkdtemp(dir="/tmp/opencode"))
    server = transport.ChannelServer(
        transport.ChannelConfig(state_dir=tmp, local_port=free_port()),
        transport.Allowlist(tmp / "allowlist.json", env_reader=lambda: public_key),
    )
    offer = SimpleNamespace(
        path=path, name="asset.bin", mime="application/octet-stream",
        size=size, sha256=digest,
    )
    server.file_offer_provider = lambda key, file_id: offer

    async def work() -> None:
        await server.start()
        try:
            await _download(server, size, key)
        finally:
            await server.stop()

    frames = 1 + -(-size // transport.FILE_BINARY_CHUNK_BYTES)
    gc.collect()
    tracemalloc.start()
    try:
        start = time.perf_counter()
        asyncio.run(work())
        seconds = time.perf_counter() - start
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    _row("download 100 MiB", seconds, peak, f"{frames} writes")
    assert frames > 1


def main() -> int:
    print(f"{'case':<24} {'median':>13} {'peak':>16}")
    bench_chunk_text()
    bench_tool_frames()
    bench_dispatch()
    bench_download()
    print(json.dumps({"ok": True}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
