"""Minimal HTTP server exposing worker metrics and health probes.

Workers are not web applications, so this tiny asyncio server serves exactly
three read-only endpoints and nothing else:

- ``GET /metrics``       Prometheus exposition
- ``GET /health/live``   200 while the worker makes progress, 503 when it is wedged
- ``GET /health/ready``  200 when the worker's readiness callback is true, else 503

It binds to ``127.0.0.1`` by default; expose it deliberately via
``WORKER_METRICS_HOST``. It never serves request data back to the client.
"""

import asyncio
import contextlib
import json
import logging
from collections.abc import Awaitable, Callable

from app.observability.metrics import CONTENT_TYPE, render_metrics

logger = logging.getLogger(__name__)

ReadinessCheck = Callable[[], bool | Awaitable[bool]]

_REQUEST_TIMEOUT_SECONDS = 5.0
_MAX_REQUEST_LINE = 2048


class WorkerObservabilityServer:
    """Serve metrics and health for one worker process."""

    def __init__(
        self,
        *,
        host: str,
        port: int,
        readiness: ReadinessCheck,
        liveness: Callable[[], bool] = lambda: True,
    ) -> None:
        self._host = host
        self._port = port
        self._liveness = liveness
        self._readiness = readiness
        self._server: asyncio.Server | None = None

    @property
    def port(self) -> int:
        """The bound port (useful when started with port 0)."""
        if self._server is not None and self._server.sockets:
            return int(self._server.sockets[0].getsockname()[1])
        return self._port

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._handle, self._host, self._port)
        logger.info("Worker observability endpoint listening on %s:%d", self._host, self.port)

    async def close(self) -> None:
        if self._server is None:
            return
        self._server.close()
        await self._server.wait_closed()
        self._server = None

    async def _is_ready(self) -> bool:
        try:
            result = self._readiness()
            if isinstance(result, bool):
                return result
            return bool(await result)
        except Exception as exc:  # a failing probe must report not-ready, not crash
            logger.warning("Readiness check failed (%s)", type(exc).__name__)
            return False

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            request_line = await asyncio.wait_for(
                reader.readline(), timeout=_REQUEST_TIMEOUT_SECONDS
            )
            parts = request_line[:_MAX_REQUEST_LINE].decode("latin-1").split()
            method, target = (parts[0], parts[1].split("?", 1)[0]) if len(parts) >= 2 else ("", "")

            if method != "GET":
                status, content_type, body = 405, "text/plain", b"method not allowed\n"
            elif target == "/metrics":
                status, content_type, body = 200, CONTENT_TYPE, render_metrics()
            elif target == "/health/live":
                live = self._liveness()
                status = 200 if live else 503
                content_type = "application/json"
                body = json.dumps({"status": "live" if live else "stalled"}).encode()
            elif target == "/health/ready":
                ready = await self._is_ready()
                status = 200 if ready else 503
                content_type = "application/json"
                body = json.dumps({"status": "ready" if ready else "not_ready"}).encode()
            else:
                status, content_type, body = 404, "text/plain", b"not found\n"

            reason = {200: "OK", 404: "Not Found", 405: "Method Not Allowed", 503: "Unavailable"}
            head = (
                f"HTTP/1.1 {status} {reason[status]}\r\n"
                f"Content-Type: {content_type}\r\n"
                f"Content-Length: {len(body)}\r\n"
                "Connection: close\r\n\r\n"
            )
            writer.write(head.encode("ascii") + body)
            await writer.drain()
        except (TimeoutError, ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()
            with contextlib.suppress(ConnectionError, OSError):
                await writer.wait_closed()
