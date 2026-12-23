"""ASGI guards applied to every HTTP request before routing.

``RequestGuardMiddleware``

- refuses request bodies larger than ``MAX_REQUEST_BODY_BYTES`` with ``413``:
  a declared ``Content-Length`` over the limit is refused before the body is
  read; a body without one (chunked transfer) is counted while it streams and
  refused as soon as it crosses the limit, so it is never buffered whole;
- adds ``X-Content-Type-Options: nosniff`` to every response, and
  ``Cache-Control: no-store`` to API responses (they carry access tokens,
  device tokens and fleet data that no shared cache should keep) unless the
  route set its own ``Cache-Control``.

Proxy trust (wired in ``app.main``)

The application adds Uvicorn's ``ProxyHeadersMiddleware`` as its outermost
middleware when ``TRUSTED_PROXY_CIDRS`` lists proxies. Only a request whose TCP peer is one
of those proxies has ``X-Forwarded-For``/``X-Forwarded-Proto`` applied; the
client address becomes the right-most untrusted hop, so a client cannot
prepend a forged address. A request from any other peer keeps its TCP peer
as the client and its forwarded headers are ignored. The container runs
Uvicorn with ``--no-proxy-headers`` so this is the single trust decision.
"""

from starlette.datastructures import Headers, MutableHeaders
from starlette.exceptions import HTTPException
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.api.errors import error_response

PAYLOAD_TOO_LARGE = "Request body is too large."

_NO_STORE_PREFIXES = ("/api/",)


class RequestGuardMiddleware:
    def __init__(self, app: ASGIApp, *, max_body_bytes: int) -> None:
        self.app = app
        self._max_body_bytes = max_body_bytes

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        no_store = str(scope.get("path", "")).startswith(_NO_STORE_PREFIXES)

        async def send_with_headers(message: Message) -> None:
            if message["type"] == "http.response.start":
                headers = MutableHeaders(scope=message)
                headers.setdefault("X-Content-Type-Options", "nosniff")
                if no_store:
                    headers.setdefault("Cache-Control", "no-store")
            await send(message)

        declared = _declared_length(Headers(scope=scope))
        if declared is not None and declared > self._max_body_bytes:
            # Refused without reading the body; the server discards the rest.
            response = error_response(413, "payload_too_large", PAYLOAD_TOO_LARGE)
            await response(scope, receive, send_with_headers)
            return

        limit = self._max_body_bytes
        received = 0

        async def limited_receive() -> Message:
            nonlocal received
            message = await receive()
            if message["type"] == "http.request":
                received += len(message.get("body", b""))
                if received > limit:
                    # HTTPException passes through FastAPI's body parsing and is
                    # rendered by the API error handler as the 413 envelope.
                    raise HTTPException(413, PAYLOAD_TOO_LARGE)
            return message

        await self.app(scope, limited_receive, send_with_headers)


def _declared_length(headers: Headers) -> int | None:
    value = headers.get("content-length")
    if value is None or not value.strip().isdigit():
        # Absent (chunked) or malformed: the streaming count still applies,
        # and the HTTP server rejects a malformed Content-Length itself.
        return None
    return int(value)
