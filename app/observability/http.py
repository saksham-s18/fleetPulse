"""ASGI middleware: correlation ids and HTTP request metrics.

For every HTTP request the middleware

- binds a correlation id for the duration of the request (taken from the
  ``X-Correlation-ID`` request header when it is a safe value, otherwise
  generated), so each log line of the request carries it and the Kafka producer
  can forward it to the consumers;
- echoes the id in the ``X-Correlation-ID`` response header;
- answers an unhandled exception itself (500 with the standard error envelope
  and the correlation header), so the error is logged *with* the correlation id
  and the client can quote it; the details never leave the server;
- counts the request and observes its latency, labelled with the HTTP method,
  the *route template* (``/api/v1/alerts/{alert_id}``, never the concrete URL)
  and the status code. Unmatched paths share one label, so a scanner probing
  random URLs cannot create unbounded label values.

It is a plain ASGI middleware (not ``BaseHTTPMiddleware``) so it adds no extra
task per request and never buffers a response body.
"""

import logging
import time

from starlette.datastructures import Headers, MutableHeaders
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.core.context import CORRELATION_HEADER, correlation_scope
from app.observability.metrics import HTTP_LATENCY, HTTP_REQUESTS
from app.schemas.errors import ErrorDetail, ErrorResponse

logger = logging.getLogger(__name__)

UNMATCHED_ROUTE = "unmatched"
METRICS_PATH = "/metrics"

_KNOWN_METHODS = frozenset({"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"})


def route_template(scope: Scope) -> str:
    """The matched route's path template, or a constant for unmatched requests.

    The template is rebuilt from the concrete path and the path parameters the
    router extracted (both standard ASGI scope keys), so it keeps the full
    prefix (``/api/v1/alerts/{alert_id}``) whatever FastAPI version or router
    nesting is in use. A request no route matched always yields
    :data:`UNMATCHED_ROUTE`, so the label set is bounded by the application's
    own routes.
    """
    if scope.get("route") is None:
        return UNMATCHED_ROUTE
    path = str(scope.get("path") or "")
    params = scope.get("path_params") or {}
    if not path or not params:
        return path or UNMATCHED_ROUTE
    segments = path.split("/")
    replaced: set[int] = set()
    for name, value in reversed(list(params.items())):  # parameters follow static segments
        text = str(value)
        for index in range(len(segments) - 1, -1, -1):
            if index not in replaced and segments[index] == text:
                segments[index] = "{" + name + "}"
                replaced.add(index)
                break
    return "/".join(segments)


class ObservabilityMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        method = scope["method"] if scope["method"] in _KNOWN_METHODS else "OTHER"
        supplied = Headers(scope=scope).get(CORRELATION_HEADER)
        status_code = 500  # what a request that dies before responding is reported as
        response_started = False
        started = time.perf_counter()

        with correlation_scope(supplied) as correlation_id:

            async def send_with_correlation(message: Message) -> None:
                nonlocal status_code, response_started
                if message["type"] == "http.response.start":
                    response_started = True
                    status_code = int(message["status"])
                    MutableHeaders(scope=message)[CORRELATION_HEADER] = correlation_id
                await send(message)

            try:
                try:
                    await self.app(scope, receive, send_with_correlation)
                except Exception as exc:
                    if response_started:  # too late for an error response: let the server cope
                        raise
                    logger.error(
                        "Unhandled error while processing %s %s",
                        scope["method"],
                        scope["path"],
                        exc_info=exc,
                    )
                    body = ErrorResponse(
                        error=ErrorDetail(
                            code="internal_error", message="An unexpected error occurred."
                        )
                    ).model_dump()
                    await JSONResponse(status_code=500, content=body)(
                        scope, receive, send_with_correlation
                    )
            finally:
                # The router stores the matched route in the scope while handling.
                template = route_template(scope)
                if template != METRICS_PATH:
                    HTTP_REQUESTS.labels(method, template, str(status_code)).inc()
                    HTTP_LATENCY.labels(method, template).observe(time.perf_counter() - started)
