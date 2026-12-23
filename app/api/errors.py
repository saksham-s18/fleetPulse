"""Consistent HTTP error handling for the public API."""

import logging
from typing import Any

import asyncpg
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from starlette.exceptions import HTTPException as StarletteHTTPException

from app.core.exceptions import FleetPulseError
from app.schemas.errors import ErrorDetail, ErrorResponse

logger = logging.getLogger(__name__)

_HTTP_ERROR_CODES: dict[int, str] = {
    400: "bad_request",
    401: "unauthorized",
    403: "forbidden",
    404: "not_found",
    405: "method_not_allowed",
    409: "conflict",
    422: "validation_error",
    413: "payload_too_large",
    415: "unsupported_media_type",
    429: "rate_limited",
    503: "service_unavailable",
}

# Retry hint for transient database failures. Short: the pool reconnects on
# the next checkout (pre-ping) once PostgreSQL is reachable again.
DATABASE_RETRY_AFTER_SECONDS = 2

_DATABASE_UNAVAILABLE = "The database is temporarily unavailable. Retry shortly."
_DATABASE_TIMEOUT = "The database did not answer in time. Retry shortly."
_DEPENDENCY_UNAVAILABLE = "A backing service is temporarily unavailable. Retry shortly."

_FAILURE_RESPONSES: dict[str, tuple[str, str]] = {
    "timeout": ("database_timeout", _DATABASE_TIMEOUT),
    "unavailable": ("database_unavailable", _DATABASE_UNAVAILABLE),
    "dependency": ("service_unavailable", _DEPENDENCY_UNAVAILABLE),
}

# Driver errors that mean "PostgreSQL is unreachable or went away", not "this
# request is wrong": they are retryable and are answered with 503, never 500.
_CONNECTION_ERRORS: tuple[type[BaseException], ...] = (
    asyncpg.PostgresConnectionError,
    # SQLSTATE 57P01-57P03: the server is shutting down, crashed or still
    # starting (what a PostgreSQL restart looks like to open sessions).
    asyncpg.AdminShutdownError,
    asyncpg.CrashShutdownError,
    asyncpg.CannotConnectNowError,
    ConnectionError,
)


def database_failure(exc: BaseException) -> str | None:
    """Classify an exception as a transient database failure.

    Returns ``"timeout"`` for a statement or pool timeout, ``"unavailable"``
    for a lost or refused connection, ``"dependency"`` for a bare connection
    error or timeout whose source cannot be attributed to PostgreSQL (the
    driver raises those while connecting, but so can other clients), and
    ``None`` for anything else. ``None`` stays a 500: constraint violations,
    bad SQL and data errors are bugs or are translated by the services.
    """
    if isinstance(exc, PoolTimeoutError):
        return "timeout"
    if isinstance(exc, DBAPIError):
        if exc.connection_invalidated:
            return "unavailable"
        candidates = [exc.orig, getattr(exc.orig, "__cause__", None)]
        for candidate in candidates:
            if isinstance(candidate, asyncpg.QueryCanceledError | TimeoutError):
                return "timeout"
            if isinstance(candidate, _CONNECTION_ERRORS):
                return "unavailable"
        return None
    if isinstance(exc, _CONNECTION_ERRORS) and not isinstance(exc, ConnectionError):
        return "unavailable"
    if isinstance(exc, TimeoutError | ConnectionError):
        return "dependency"
    return None


def error_response(
    status_code: int,
    code: str,
    message: str,
    details: Any = None,
    headers: dict[str, str] | None = None,
) -> JSONResponse:
    """Build a response in the public error envelope."""
    return _error_response(status_code, code, message, details, headers)


def _error_response(
    status_code: int,
    code: str,
    message: str,
    details: Any = None,
    headers: dict[str, str] | None = None,
) -> JSONResponse:
    body = ErrorResponse(
        error=ErrorDetail(code=code, message=message, details=details)
    ).model_dump()
    return JSONResponse(status_code=status_code, content=body, headers=headers)


def register_exception_handlers(app: FastAPI) -> None:
    """Register handlers that never leak SQL or internal exception details."""

    @app.exception_handler(FleetPulseError)
    async def handle_fleetpulse_error(
        request: Request,
        exc: FleetPulseError,
    ) -> JSONResponse:
        del request
        return _error_response(
            exc.status_code,
            exc.code,
            exc.message,
            exc.details,
            exc.headers,
        )

    @app.exception_handler(RequestValidationError)
    async def handle_request_validation_error(
        request: Request,
        exc: RequestValidationError,
    ) -> JSONResponse:
        del request
        details = [
            {
                "location": [str(part) for part in error.get("loc", ())],
                "message": error.get("msg", "Invalid value."),
                "type": error.get("type", "value_error"),
            }
            for error in exc.errors()
        ]
        return _error_response(
            422,
            "validation_error",
            "Request validation failed.",
            details,
        )

    @app.exception_handler(StarletteHTTPException)
    async def handle_http_exception(
        request: Request,
        exc: StarletteHTTPException,
    ) -> JSONResponse:
        del request
        message = exc.detail if isinstance(exc.detail, str) else "Request failed."
        code = _HTTP_ERROR_CODES.get(exc.status_code, "http_error")
        return _error_response(exc.status_code, code, message)

    # Registered per type (not only under ``Exception``) so Starlette's
    # exception middleware answers them; the catch-all handler would re-raise
    # them to the server after responding.
    for database_error in (DBAPIError, PoolTimeoutError, TimeoutError, *_CONNECTION_ERRORS):
        app.add_exception_handler(database_error, _handle_database_error)

    @app.exception_handler(Exception)
    async def handle_unexpected_error(request: Request, exc: Exception) -> JSONResponse:
        logger.error(
            "Unhandled error while processing %s %s",
            request.method,
            request.url.path,
            exc_info=exc,
        )
        return _error_response(
            500,
            "internal_error",
            "An unexpected error occurred.",
        )


async def _handle_database_error(request: Request, exc: Exception) -> JSONResponse:
    failure = database_failure(exc)
    if failure is None:
        logger.error(
            "Unhandled error while processing %s %s",
            request.method,
            request.url.path,
            exc_info=exc,
        )
        return _error_response(500, "internal_error", "An unexpected error occurred.")
    # Logged without the driver message, which can carry host names.
    logger.warning(
        "Backing service failure (%s) while processing %s %s (%s)",
        failure,
        request.method,
        request.url.path,
        type(exc).__name__,
    )
    code, message = _FAILURE_RESPONSES[failure]
    return _error_response(
        503,
        code,
        message,
        headers={"Retry-After": str(DATABASE_RETRY_AFTER_SECONDS)},
    )
