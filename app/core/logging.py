"""Logging configuration for the application, workers and Uvicorn.

Two formats are supported: a readable single-line text format (default) and
one JSON object per line for log shippers. Both carry the active correlation
id. Callers must never put secrets in log messages; the formatters do not
attempt to redact them.
"""

import json
import logging
import sys
from datetime import UTC, datetime

from opentelemetry import trace

from app.core.context import get_correlation_id, get_log_context

LOG_FORMAT = "%(asctime)s | %(levelname)-8s | %(name)s | [%(correlation_id)s] %(message)s"
DATE_FORMAT = "%Y-%m-%d %H:%M:%S"

_UVICORN_LOGGERS = ("uvicorn", "uvicorn.error", "uvicorn.access")


class CorrelationIdFilter(logging.Filter):
    """Attach the current correlation id (or ``-``) and trace ids to every record.

    ``trace_id``/``span_id`` are those of the current OpenTelemetry span, set
    only when a valid span is active (tracing enabled), so a log line can be
    opened in the trace backend directly.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        record.correlation_id = get_correlation_id() or "-"
        record.context = get_log_context()
        span_context = trace.get_current_span().get_span_context()
        if span_context.is_valid:
            record.trace_id = trace.format_trace_id(span_context.trace_id)
            record.span_id = trace.format_span_id(span_context.span_id)
        return True


class JsonFormatter(logging.Formatter):
    """Render each record as one compact JSON object.

    Identifiers bound with ``bind_log_context`` (organization, event, vehicle,
    shipment, ...) become top-level fields.
    """

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, object] = {
            "timestamp": datetime.fromtimestamp(record.created, tz=UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "correlation_id": getattr(record, "correlation_id", None) or "-",
        }
        payload.update(getattr(record, "context", None) or {})
        trace_id = getattr(record, "trace_id", None)
        if trace_id:
            payload["trace_id"] = trace_id
            payload["span_id"] = getattr(record, "span_id", None)
        if record.exc_info and record.exc_info[0] is not None:
            # Type only: exception text can embed driver or connection detail.
            payload["exception_type"] = record.exc_info[0].__name__
        return json.dumps(payload, separators=(",", ":"), ensure_ascii=False)


def configure_logging(level: str = "INFO", log_format: str | None = None) -> None:
    """Configure root logging with the given level and format.

    ``log_format`` is ``"text"`` or ``"json"``; when omitted it is read from
    the ``LOG_FORMAT`` setting. ``force=True`` makes the function safe to call
    more than once, which is useful when the application factory is invoked in
    tests.
    """
    if log_format is None:
        from app.core.config import get_settings

        log_format = get_settings().log_format
    resolved_level = logging.getLevelNamesMapping().get(level.upper(), logging.INFO)

    handler = logging.StreamHandler(sys.stdout)
    handler.addFilter(CorrelationIdFilter())
    if log_format == "json":
        handler.setFormatter(JsonFormatter())
    else:
        handler.setFormatter(logging.Formatter(LOG_FORMAT, DATE_FORMAT))

    logging.basicConfig(level=resolved_level, handlers=[handler], force=True)

    # Let Uvicorn's loggers use the same handlers and format as the application.
    for logger_name in _UVICORN_LOGGERS:
        uvicorn_logger = logging.getLogger(logger_name)
        uvicorn_logger.handlers.clear()
        uvicorn_logger.propagate = True
