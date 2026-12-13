"""OpenTelemetry distributed tracing for the API, the Kafka pipeline and the workers.

Design rules (see README, "Distributed tracing"):

- **W3C Trace Context only.** ``traceparent``/``tracestate`` travel in HTTP and
  Kafka headers. Baggage is deliberately not propagated: it is an open-ended
  key/value channel that would carry whatever a client put into it.
- **Opt-in.** With ``TRACING_ENABLED=false`` (the default) no SDK provider is
  installed; the OpenTelemetry API then hands out non-recording spans whose
  cost is a few attribute no-ops, and no header is injected because there is
  no valid span context.
- **Parent-based sampling.** ``ParentBased(TraceIdRatioBased(ratio))``: a root
  span is sampled with ``OTEL_TRACES_SAMPLER_RATIO``; every child, including
  the consumer side of a Kafka hop, follows its parent's decision, so a trace
  is either complete or absent.
- **No secrets, no personal data, no exception text.** Spans carry route
  templates (never concrete URLs or query strings), topic/partition/offset,
  event/vehicle/replay ids and outcomes. Coordinates, driver data, payloads,
  tokens and connection strings never become attributes. Exceptions are
  recorded by *type* only, matching the JSON log policy: driver messages can
  embed hosts or credentials.
- **Correlation ids stay.** The existing ``X-Correlation-ID`` /
  ``x-correlation-id`` mechanism is unchanged; spans carry it as the
  ``fleetpulse.correlation_id`` attribute and JSON log lines carry the trace id,
  so logs, traces and audit rows can be joined either way.
- Trace and event ids are span attributes, **never** metric labels.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Iterator, Mapping
from contextlib import contextmanager
from typing import TYPE_CHECKING

from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.propagators.textmap import Getter, Setter
from opentelemetry.trace import Link, Span, SpanKind, Status, StatusCode, Tracer
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

from app.core.context import get_correlation_id

if TYPE_CHECKING:  # pragma: no cover - typing only
    from opentelemetry.sdk.trace import TracerProvider

    from app.core.config import Settings

logger = logging.getLogger(__name__)

TRACER_NAME = "fleetpulse"
TRACEPARENT_HEADER = "traceparent"
TRACESTATE_HEADER = "tracestate"
#: Maximum length of a W3C ``traceparent`` value (version 00).
TRACEPARENT_MAX_LENGTH = 55

CORRELATION_ATTRIBUTE = "fleetpulse.correlation_id"

_PROPAGATOR = TraceContextTextMapPropagator()
_TRACE_HEADERS = frozenset({TRACEPARENT_HEADER, TRACESTATE_HEADER})

KafkaHeaders = Iterable[tuple[str, bytes]]


def tracer() -> Tracer:
    """The process-wide FleetPulse tracer (a proxy until a provider is installed)."""
    return trace.get_tracer(TRACER_NAME)


# ----------------------------------------------------------------------
# Provider lifecycle
# ----------------------------------------------------------------------
def configure_tracing(settings: Settings, *, service_name: str) -> TracerProvider | None:
    """Install an SDK tracer provider exporting OTLP/HTTP, or do nothing.

    Returns the provider so the caller can flush it with
    :func:`shutdown_tracing` on exit. ``OTEL_SERVICE_NAME`` overrides the
    per-process ``service_name``. The global provider can only be set once per
    process; a second call returns the already installed SDK provider.
    """
    if not settings.tracing_enabled:
        return None

    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor
    from opentelemetry.sdk.trace.sampling import ParentBased, TraceIdRatioBased

    existing = trace.get_tracer_provider()
    if isinstance(existing, TracerProvider):
        return existing

    resource = Resource.create(
        {
            "service.name": settings.otel_service_name or service_name,
            "service.namespace": "fleetpulse",
            "service.version": settings.app_version,
            "deployment.environment.name": settings.app_env,
        }
    )
    provider = TracerProvider(
        resource=resource,
        sampler=ParentBased(TraceIdRatioBased(settings.otel_traces_sampler_ratio)),
    )
    endpoint = settings.otel_exporter_otlp_endpoint.rstrip("/") + "/v1/traces"
    exporter = OTLPSpanExporter(
        endpoint=endpoint,
        timeout=settings.otel_exporter_timeout_seconds,
    )
    # Batching keeps export off the request/consume path; a collector outage
    # drops spans once the bounded queue is full instead of growing memory.
    provider.add_span_processor(BatchSpanProcessor(exporter, max_queue_size=2048))
    trace.set_tracer_provider(provider)
    logger.info(
        "Tracing enabled: service=%s sampler_ratio=%.3f",
        settings.otel_service_name or service_name,
        settings.otel_traces_sampler_ratio,
    )
    return provider


def shutdown_tracing(provider: TracerProvider | None) -> None:
    """Flush buffered spans and stop exporting; safe with ``None``."""
    if provider is None:
        return
    try:
        provider.shutdown()
    except Exception as exc:  # pragma: no cover - exporter shutdown is best effort
        logger.warning("Tracing shutdown failed (%s)", type(exc).__name__)


# ----------------------------------------------------------------------
# Propagation
# ----------------------------------------------------------------------
class _KafkaHeaderGetter(Getter[Mapping[str, bytes]]):
    def get(self, carrier: Mapping[str, bytes], key: str) -> list[str] | None:
        value = carrier.get(key)
        if value is None:
            return None
        try:
            return [value.decode("ascii")]
        except UnicodeDecodeError:
            return None

    def keys(self, carrier: Mapping[str, bytes]) -> list[str]:
        return list(carrier.keys())


class _DictSetter(Setter[dict[str, str]]):
    def set(self, carrier: dict[str, str], key: str, value: str) -> None:
        carrier[key] = value


_KAFKA_GETTER = _KafkaHeaderGetter()
_DICT_SETTER = _DictSetter()


def inject_trace_headers(
    headers: list[tuple[str, bytes]] | None = None,
    *,
    context: Context | None = None,
) -> list[tuple[str, bytes]]:
    """Return ``headers`` plus the W3C trace headers of ``context`` (or the current one).

    Existing trace headers are replaced, never duplicated. Nothing is added
    when there is no valid span context (tracing disabled or unsampled root
    without a recording span still yields a valid context and is propagated, so
    the consumer honours the "not sampled" decision).
    """
    carrier: dict[str, str] = {}
    _PROPAGATOR.inject(carrier, context=context, setter=_DICT_SETTER)
    result = [(name, value) for name, value in (headers or []) if name not in _TRACE_HEADERS]
    result.extend((name, value.encode("ascii")) for name, value in carrier.items())
    return result


def extract_trace_context(headers: KafkaHeaders) -> Context:
    """The remote parent context carried by Kafka ``headers`` (empty if none)."""
    carrier: dict[str, bytes] = {}
    for name, value in headers:
        if name in _TRACE_HEADERS:
            carrier[name] = value
    return _PROPAGATOR.extract(carrier, getter=_KAFKA_GETTER)


def extract_http_context(headers: Mapping[str, str]) -> Context:
    """The remote parent context of an HTTP request (empty if none)."""
    carrier = {
        name: headers[name] for name in (TRACEPARENT_HEADER, TRACESTATE_HEADER) if name in headers
    }
    return _PROPAGATOR.extract(carrier)


def current_traceparent() -> str | None:
    """The current span as a ``traceparent`` value, for durable storage.

    Used to carry a trace across an asynchronous hand-off through PostgreSQL
    (a replay requested by the API and executed later by a worker). ``None``
    when there is no valid span context.
    """
    carrier: dict[str, str] = {}
    _PROPAGATOR.inject(carrier, setter=_DICT_SETTER)
    value = carrier.get(TRACEPARENT_HEADER)
    if value is None or len(value) > TRACEPARENT_MAX_LENGTH:
        return None
    return value


def context_from_traceparent(value: str | None) -> Context | None:
    """Rebuild a parent context from a stored ``traceparent`` (``None`` if invalid)."""
    if not value:
        return None
    context = _PROPAGATOR.extract({TRACEPARENT_HEADER: value})
    span_context = trace.get_current_span(context).get_span_context()
    return context if span_context.is_valid else None


def link_from_traceparent(value: str | None) -> Link | None:
    """A span link to a stored ``traceparent`` (``None`` if invalid)."""
    context = context_from_traceparent(value)
    if context is None:
        return None
    return Link(trace.get_current_span(context).get_span_context())


# ----------------------------------------------------------------------
# Span helpers
# ----------------------------------------------------------------------
def record_failure(span: Span, error: BaseException, *, escaped: bool = False) -> None:
    """Mark ``span`` failed, recording the exception *type* only.

    The message is intentionally not recorded: driver/broker exceptions can
    embed hosts, user names or credentials (see module docstring).
    """
    name = type(error).__name__
    span.set_attribute("error.type", name)
    span.add_event("exception", {"exception.type": name, "exception.escaped": escaped})
    span.set_status(Status(StatusCode.ERROR, name))


@contextmanager
def start_span(
    name: str,
    *,
    kind: SpanKind = SpanKind.INTERNAL,
    context: Context | None = None,
    links: Iterable[Link | None] = (),
    attributes: Mapping[str, str | int | float | bool | None] | None = None,
) -> Iterator[Span]:
    """Start a current span that records failures safely and carries the correlation id.

    Exceptions propagate unchanged; they are recorded (type only) and the span
    status set to ``ERROR`` on the way out.
    """
    clean: dict[str, str | int | float | bool] = {
        key: value for key, value in (attributes or {}).items() if value is not None
    }
    correlation_id = get_correlation_id()
    if correlation_id is not None:
        clean.setdefault(CORRELATION_ATTRIBUTE, correlation_id)
    with tracer().start_as_current_span(
        name,
        context=context,
        kind=kind,
        links=[link for link in links if link is not None],
        attributes=clean,
        record_exception=False,
        set_status_on_exception=False,
    ) as span:
        try:
            yield span
        except BaseException as exc:
            record_failure(span, exc, escaped=True)
            raise


def current_trace_ids() -> tuple[str, str] | None:
    """``(trace_id, span_id)`` of the current span in hex, or ``None``."""
    span_context = trace.get_current_span().get_span_context()
    if not span_context.is_valid:
        return None
    return (
        trace.format_trace_id(span_context.trace_id),
        trace.format_span_id(span_context.span_id),
    )


def kafka_attributes(
    *,
    operation: str,
    topic: str,
    partition: int | None = None,
    offset: int | None = None,
    consumer_group: str | None = None,
) -> dict[str, str | int | float | bool | None]:
    """OpenTelemetry messaging semantic-convention attributes for a Kafka span."""
    return {
        "messaging.system": "kafka",
        "messaging.operation.type": operation,
        "messaging.operation.name": operation,
        "messaging.destination.name": topic,
        "messaging.destination.partition.id": str(partition) if partition is not None else None,
        "messaging.kafka.offset": offset,
        "messaging.consumer.group.name": consumer_group,
    }


__all__ = [
    "CORRELATION_ATTRIBUTE",
    "TRACEPARENT_HEADER",
    "TRACESTATE_HEADER",
    "SpanKind",
    "configure_tracing",
    "context_from_traceparent",
    "current_trace_ids",
    "current_traceparent",
    "extract_http_context",
    "extract_trace_context",
    "inject_trace_headers",
    "kafka_attributes",
    "link_from_traceparent",
    "record_failure",
    "shutdown_tracing",
    "start_span",
    "tracer",
]
