"""Process plumbing shared by every standalone worker.

Workers are independent processes (never started from the FastAPI lifespan).
They share three concerns that do not belong to any one of them:

- graceful shutdown on ``SIGINT``/``SIGTERM``;
- a unique, log-friendly worker identity (used for job leases and logs);
- an optional loopback-by-default HTTP endpoint for metrics and health probes.
"""

import asyncio
import contextlib
import logging
import os
import re
import signal
import socket
import time
import uuid
from collections.abc import Callable, Coroutine
from typing import Any

from app.core.config import Settings
from app.observability.metrics import (
    WORKER_HEARTBEAT,
    WORKER_STALL_LIMIT,
    WORKER_STARTED,
    WORKER_UP,
    announce_alerted_counters,
)
from app.observability.server import WorkerObservabilityServer
from app.observability.tracing import configure_tracing, shutdown_tracing

logger = logging.getLogger(__name__)


def install_shutdown_handlers(stop_event: asyncio.Event) -> Callable[[], None]:
    """Request a graceful stop on SIGINT or SIGTERM.

    ``loop.add_signal_handler`` is unavailable on Windows, so the function falls
    back to the :mod:`signal` module. The returned callable restores every
    handler it changed.
    """
    loop = asyncio.get_running_loop()
    loop_handlers: list[signal.Signals] = []
    fallback_handlers: dict[signal.Signals, Any] = {}

    for signal_name in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(signal_name, stop_event.set)
        except (NotImplementedError, RuntimeError, ValueError):
            try:
                fallback_handlers[signal_name] = signal.getsignal(signal_name)
                signal.signal(
                    signal_name,
                    lambda *_: loop.call_soon_threadsafe(stop_event.set),
                )
            except (OSError, ValueError):
                logger.debug("Could not install a handler for %s", signal_name)
        else:
            loop_handlers.append(signal_name)

    def restore() -> None:
        for signal_name in loop_handlers:
            loop.remove_signal_handler(signal_name)
        for signal_name, handler in fallback_handlers.items():
            signal.signal(signal_name, handler)

    return restore


def new_worker_id(role: str) -> str:
    """Return a unique identity such as ``replay-HOST-4242-1a2b3c``.

    It contains the host name and process id (operational metadata, not
    secrets) so a job lease can be traced to the process that holds it.
    """
    host = "".join(ch for ch in socket.gethostname() if ch.isalnum() or ch in "-_")[:32]
    return f"{role}-{host or 'host'}-{os.getpid()}-{uuid.uuid4().hex[:6]}"


_WORKER_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}")


def validate_worker_id(value: str) -> str:
    """Return ``value`` if it is a safe worker identity, else raise ``ValueError``.

    Worker ids end up in the ``locked_by`` column, logs and metrics labels' help
    text, so they are restricted to a conservative character set and length.
    """
    if not _WORKER_ID.fullmatch(value):
        raise ValueError(
            "worker id must be 1-128 characters of letters, digits and . _ : - "
            "and start with a letter or digit"
        )
    return value


class WorkerObservability:
    """Optional metrics/health endpoint plus the ``fleetpulse_worker_up`` gauge.

    The endpoint is only started when metrics are enabled *and* a port is
    configured (``WORKER_METRICS_PORT`` or ``--metrics-port``); port ``0``
    means "no endpoint". Readiness is whatever the worker last reported via
    :meth:`set_ready`. With ``ready_ttl_seconds`` readiness is also *fresh-ness*
    based: a worker whose loop wedged (no ``set_ready(True)`` for that long) stops
    reporting ready even though its process and event loop are alive.

    Liveness follows the *heartbeat* of the worker's main loop: every
    :meth:`set_ready`, :meth:`beat` and :meth:`stop_check` call. A loop that
    retries an unavailable dependency still beats, so an outage makes a worker
    not ready but never gets it restarted; a loop that made no progress for
    ``WORKER_STALL_SECONDS`` (or three times ``idle_seconds``, how long the loop
    may sleep between steps) is wedged and does.

    It also owns the worker's tracing lifecycle: with ``TRACING_ENABLED`` an
    OTLP exporter is installed for service ``fleetpulse-<role>`` and flushed on
    :meth:`close`, so every worker is traced the same way.
    """

    def __init__(
        self,
        settings: Settings,
        role: str,
        *,
        port: int | None = None,
        ready_ttl_seconds: float | None = None,
        idle_seconds: float = 0.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._role = role
        self._ttl = ready_ttl_seconds
        self._clock = clock
        self._ready_at = 0.0
        self._beat_at: float | None = None
        # A loop that sleeps longer than the limit between steps is not wedged.
        self._stall = max(settings.worker_stall_seconds, 3 * idle_seconds)
        self._port = settings.worker_metrics_port if port is None else port
        self._enabled = settings.metrics_enabled and self._port > 0
        self._ready = False
        self._server: WorkerObservabilityServer | None = None
        if self._enabled:
            self._server = WorkerObservabilityServer(
                host=settings.worker_metrics_host,
                port=self._port,
                readiness=self.is_ready,
                liveness=self.is_live,
            )
        self._tracer_provider = configure_tracing(settings, service_name=f"fleetpulse-{role}")

    @property
    def server(self) -> WorkerObservabilityServer | None:
        return self._server

    async def start(self) -> None:
        WORKER_STARTED.labels(self._role).set(time.time())
        WORKER_STALL_LIMIT.labels(self._role).set(self._stall)
        announce_alerted_counters(self._role)
        if self._server is not None:
            await self._server.start()

    def is_ready(self) -> bool:
        if not self._ready or not self.is_live():
            return False
        return self._ttl is None or self._clock() - self._ready_at <= self._ttl

    def is_live(self) -> bool:
        """False when the main loop made no progress for ``WORKER_STALL_SECONDS``."""
        return self._beat_at is None or self._clock() - self._beat_at <= self._stall

    def beat(self) -> None:
        """Record that the main loop made progress."""
        self._beat_at = self._clock()
        WORKER_HEARTBEAT.labels(self._role).set(time.time())

    def stop_check(self, stop_event: asyncio.Event) -> Callable[[], bool]:
        """``stop_event.is_set`` that also beats.

        Long jobs ask between batches whether to stop, which is exactly when
        they make progress.
        """

        def should_stop() -> bool:
            self.beat()
            return stop_event.is_set()

        return should_stop

    def set_ready(self, ready: bool) -> None:
        self.beat()
        self._ready = ready
        if ready:
            self._ready_at = self._clock()
        WORKER_UP.labels(self._role).set(1 if ready else 0)

    async def close(self) -> None:
        self.set_ready(False)
        if self._server is not None:
            with contextlib.suppress(OSError):
                await self._server.close()
        shutdown_tracing(self._tracer_provider)
        self._tracer_provider = None


async def sleep_or_stop(stop_event: asyncio.Event, seconds: float) -> None:
    """Sleep up to ``seconds`` but wake immediately when a stop is requested."""
    with contextlib.suppress(TimeoutError):
        await asyncio.wait_for(stop_event.wait(), timeout=seconds)


async def run_until_stopped[T](
    work: Coroutine[Any, Any, T], stop_event: asyncio.Event, *, grace_seconds: float
) -> T | None:
    """Run ``work``; after a stop request give it ``grace_seconds`` to finish.

    ``work`` is expected to notice ``stop_event`` itself. This only bounds how
    long the step in flight may take: past the limit it is cancelled and
    ``None`` is returned. That is safe for at-least-once work, whose unfinished
    step is redelivered (the offset was not committed, the lease expires).
    """
    task = asyncio.ensure_future(work)
    stopping = asyncio.ensure_future(stop_event.wait())
    try:
        await asyncio.wait({task, stopping}, return_when=asyncio.FIRST_COMPLETED)
        if not task.done():
            await asyncio.wait({task}, timeout=grace_seconds)
        if task.done():
            return task.result()
        logger.warning(
            "Work in flight did not finish within %.0fs of the stop request; it is abandoned "
            "and will be redelivered",
            grace_seconds,
        )
        return None
    finally:
        for pending in (task, stopping):
            if not pending.done():
                pending.cancel()
        await asyncio.gather(task, stopping, return_exceptions=True)
