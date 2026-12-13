"""Sidecar process supervisor with bounded restart backoff."""

from __future__ import annotations

import asyncio
import logging
import re
import subprocess
from pathlib import Path
from typing import Any, Callable, Optional

try:
    from ..transport import ChannelConfig
except ImportError:
    import transport

    ChannelConfig = transport.ChannelConfig
from .config import prepare, run_binary
from .errors import SidecarError, SidecarUnavailable
from .install import ensure_binary

logger = logging.getLogger(__name__)

PUBLIC_KEY_RE = re.compile(r"^[0-9a-f]{64}$")
READY_DELAY = 0.05
BACKOFF_INITIAL = 0.5
BACKOFF_MAX = 30.0
STOP_TIMEOUT = 5.0

STOPPED = "stopped"
STARTING = "starting"
READY = "ready"
UNAVAILABLE = "unavailable"


class SidecarManager:
    """Provisions, starts, supervises, and stops the ``yggstack`` child."""

    def __init__(
        self,
        config: ChannelConfig,
        *,
        backoff_initial: float = BACKOFF_INITIAL,
        backoff_max: float = BACKOFF_MAX,
        ready_delay: float = READY_DELAY,
        binary_resolver: Optional[Callable[..., Any]] = None,
        preparer: Optional[Callable[..., Any]] = None,
        runner: Optional[Callable[..., Any]] = None,
    ) -> None:
        self.config = config
        self.status = STOPPED
        self.address: Optional[str] = None
        self.public_key: Optional[str] = None
        self.peers: list[str] = []
        self.last_error: Optional[str] = None
        self.argv: Optional[list[str]] = None
        self.binary: Optional[Path] = None
        self._binary_resolver = binary_resolver or ensure_binary
        self._preparer = preparer or prepare
        self._runner = runner or run_binary
        self._backoff_initial = backoff_initial
        self._backoff_max = backoff_max
        self._ready_delay = ready_delay
        self._backoff = backoff_initial
        self._identity: Optional[tuple[str, str]] = None
        self._proc: Optional[asyncio.subprocess.Process] = None
        self._watch_task: Optional[asyncio.Task] = None
        self._ready_at: Optional[float] = None
        self._stopping = False
        self._lock = asyncio.Lock()

    @property
    def ticket(self) -> Optional[str]:
        if self.status != READY or not self.address or not self.public_key:
            return None
        return (
            f"ygg://[{self.address}]:{self.config.public_port}"
            f"?key={self.public_key}"
        )

    def info(self) -> dict:
        return {
            "status": self.status,
            "address": self.address,
            "public_port": self.config.public_port,
            "peers": len(self.peers),
            "ticket": self.ticket,
            "last_error": self.last_error,
        }

    async def start(self) -> None:
        async with self._lock:
            if self._proc is not None and self._proc.returncode is None:
                return
            self._stopping = False
            self._mark(UNAVAILABLE, self.last_error or "sidecar not started")
            try:
                binary, source = await asyncio.to_thread(
                    self._binary_resolver, self.config
                )
            except SidecarError as exc:
                self._mark(UNAVAILABLE, str(exc))
                raise
            except OSError as exc:
                self._mark(
                    UNAVAILABLE,
                    f"yggstack download failed ({type(exc).__name__})",
                )
                raise SidecarUnavailable("yggstack download failed") from None
            self.binary = Path(binary)
            self._mark(STARTING, None)
            try:
                conf, _key, peers = await asyncio.to_thread(
                    self._preparer, self.binary, self.config
                )
                if self._identity is None:
                    address = await asyncio.to_thread(
                        self._runner,
                        self.binary,
                        ["-useconffile", str(conf), "-address"],
                    )
                    public_key = await asyncio.to_thread(
                        self._runner,
                        self.binary,
                        ["-useconffile", str(conf), "-publickey"],
                    )
                else:
                    address, public_key = self._identity
            except SidecarError as exc:
                self._mark(UNAVAILABLE, str(exc))
                raise
            except OSError as exc:
                self._mark(
                    UNAVAILABLE,
                    f"sidecar preparation failed ({type(exc).__name__})",
                )
                raise SidecarUnavailable("sidecar preparation failed") from None
            address = address.strip()
            public_key = public_key.strip().lower()
            if ":" not in address or any(char.isspace() for char in address):
                self._mark(UNAVAILABLE, "yggstack -address returned an invalid address")
                raise SidecarUnavailable("invalid Yggdrasil address")
            if not PUBLIC_KEY_RE.match(public_key):
                self._mark(
                    UNAVAILABLE, "yggstack -publickey returned an invalid public key"
                )
                raise SidecarUnavailable("invalid Yggdrasil public key")

            argv = [
                str(self.binary),
                "-useconffile",
                str(conf),
                "-remote-tcp",
                f"{self.config.public_port}:127.0.0.1:{self.config.local_port}",
            ]
            try:
                proc = await asyncio.create_subprocess_exec(
                    *argv,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )
            except (OSError, ValueError) as exc:
                self._mark(
                    UNAVAILABLE, f"yggstack could not be started ({type(exc).__name__})"
                )
                raise SidecarUnavailable("yggstack could not be started") from None
            self.argv = argv
            self._proc = proc
            await asyncio.sleep(self._ready_delay)
            if proc.returncode is not None:
                self._proc = None
                self._mark(
                    UNAVAILABLE,
                    f"yggstack exited with code {proc.returncode}",
                )
                raise SidecarUnavailable("yggstack exited during startup")
            self.address = address
            self.public_key = public_key
            self._identity = (address, public_key)
            self.peers = list(peers)
            self._ready_at = asyncio.get_running_loop().time()
            self._mark(READY, None)
            logger.info(
                "ygg sidecar ready (%s): address=%s port=%d peers=%d",
                source,
                address,
                self.config.public_port,
                len(self.peers),
            )
            self._watch_task = asyncio.create_task(self._watch(proc))

    async def stop(self) -> None:
        async with self._lock:
            self._stopping = True
            watch, self._watch_task = self._watch_task, None
            if watch is not None:
                watch.cancel()
                try:
                    await watch
                except asyncio.CancelledError:
                    pass
                except Exception:
                    logger.debug("ygg sidecar watch ended with an error")
            proc, self._proc = self._proc, None
            if proc is not None and proc.returncode is None:
                try:
                    proc.terminate()
                    await asyncio.wait_for(proc.wait(), timeout=STOP_TIMEOUT)
                except asyncio.TimeoutError:
                    try:
                        proc.kill()
                        await proc.wait()
                    except OSError:
                        pass
                except (ProcessLookupError, OSError):
                    pass
            self.address = None
            self.public_key = None
            self.peers = []
            # A stop can precede key regeneration, so the cached identity may be stale.
            self._identity = None
            self._mark(STOPPED, None)

    async def _watch(self, proc: asyncio.subprocess.Process) -> None:
        """Own the restart loop: keep retrying with capped backoff until stopped."""
        loop = asyncio.get_running_loop()
        while True:
            code = await proc.wait()
            if self._stopping or self._proc is not proc:
                return
            self._proc = None
            self.address = None
            self.public_key = None
            self._mark(STARTING, f"yggstack exited with code {code}")
            # A ready period shorter than the current backoff does not reset it.
            sustained = (
                self._ready_at is not None
                and loop.time() - self._ready_at >= self._backoff
            )
            self._ready_at = None
            if sustained:
                self._backoff = self._backoff_initial
            while not self._stopping:
                delay = self._backoff
                self._backoff = min(self._backoff * 2, self._backoff_max)
                await asyncio.sleep(delay)
                if self._stopping:
                    break
                try:
                    await self.start()
                except SidecarError:
                    self._mark(
                        UNAVAILABLE,
                        self.last_error or "yggstack could not be restarted",
                    )
                    continue
                return
            self._mark(STOPPED, None)
            return

    def _mark(self, status: str, error: Optional[str]) -> None:
        self.status = status
        self.last_error = error
