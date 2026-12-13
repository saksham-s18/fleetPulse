"""OpenTelemetry propagation and hygiene (no collector, no broker).

Spans are captured with an in-memory exporter. The process-wide tracer
provider is never replaced (it can only be set once and other tests must keep
running untraced): the module's ``tracer()`` hook is patched per test instead.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from opentelemetry import trace
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind, StatusCode
from pydantic import ValidationError

from app.core.config import Settings
from app.core.context import (
    KAFKA_CORRELATION_HEADER,
    KAFKA_DLQ_MESSAGE_ID_HEADER,
    KAFKA_DLQ_REPLAY_ID_HEADER,
    correlation_scope,
)
from app.core.logging import CorrelationIdFilter, JsonFormatter
from app.infrastructure.kafka import KafkaGpsEventPublisher
from app.main import create_app
from app.observability import tracing
from app.observability.metrics import REGISTRY
from app.schemas.gps import GpsEvent
from app.services.gps_consumer import (
    DeadLetterReceipt,
    DeadLetterRecord,
    GpsConsumeOutcome,
    GpsConsumerService,
    GpsHandlerOutcome,
    GpsHandlerResult,
    GpsMessage,
    NoopEventDeduplicator,
)

TRACE_ID = "0af7651916cd43dd8448eb211c80319c"
PARENT_SPAN_ID = "b7ad6b7169203331"
TRACEPARENT = f"00-{TRACE_ID}-{PARENT_SPAN_ID}-01"


@pytest.fixture
def spans(monkeypatch: pytest.MonkeyPatch) -> Iterator[InMemorySpanExporter]:
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    monkeypatch.setattr(tracing, "tracer", lambda: provider.get_tracer("fleetpulse-test"))
    try:
        yield exporter
    finally:
        provider.shutdown()


def _hex_trace(span: ReadableSpan) -> str:
    assert span.context is not None
    return trace.format_trace_id(span.context.trace_id)


def _by_name(exporter: InMemorySpanExporter, name: str) -> ReadableSpan:
    matches = [span for span in exporter.get_finished_spans() if span.name == name]
    assert len(matches) == 1, [span.name for span in exporter.get_finished_spans()]
    return matches[0]


def _event() -> GpsEvent:
    return GpsEvent(
        event_id=uuid4(),
        vehicle_id=uuid4(),
        latitude=48.137154,
        longitude=11.576124,
        speed_kmph=12.5,
        recorded_at=datetime(2026, 12, 13, 9, 0, tzinfo=UTC),
    )


class _Producer:
    def __init__(self) -> None:
        self.sent: list[dict[str, Any]] = []

    async def send_and_wait(self, topic: str, **kwargs: Any) -> Any:
        self.sent.append({"topic": topic, **kwargs})

        class _Metadata:
            partition = 2
            offset = 41

        return _Metadata()


class _DeadLetters:
    def __init__(self) -> None:
        self.records: list[DeadLetterRecord] = []

    async def publish(self, record: DeadLetterRecord) -> DeadLetterReceipt | None:
        self.records.append(record)
        return None


class _Handler:
    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail

    async def handle(self, event: GpsEvent) -> GpsHandlerResult:
        del event
        if self.fail:
            raise RuntimeError("secret-db-host:5432 refused the connection")
        return GpsHandlerResult(outcome=GpsHandlerOutcome.APPLIED)


def _all_attribute_values(exporter: InMemorySpanExporter) -> list[str]:
    values: list[str] = []
    for span in exporter.get_finished_spans():
        values.extend(str(value) for value in (span.attributes or {}).values())
        for event in span.events:
            values.extend(str(value) for value in (event.attributes or {}).values())
    return values


# ----------------------------------------------------------------------
# Propagation primitives
# ----------------------------------------------------------------------
def test_nothing_is_injected_without_an_active_span() -> None:
    headers = [(KAFKA_CORRELATION_HEADER, b"corr-1")]
    assert tracing.inject_trace_headers(headers) == headers
    assert tracing.current_traceparent() is None
    assert tracing.current_trace_ids() is None


def test_configure_tracing_is_a_noop_when_disabled() -> None:
    assert tracing.configure_tracing(Settings(tracing_enabled=False), service_name="x") is None


def test_kafka_headers_round_trip_and_replace_stale_trace_headers(
    spans: InMemorySpanExporter,
) -> None:
    stale = [("traceparent", b"00-" + b"1" * 32 + b"-" + b"2" * 16 + b"-01"), ("x", b"y")]
    with tracing.start_span("parent") as span:
        headers = tracing.inject_trace_headers(stale)
        expected = trace.format_trace_id(span.get_span_context().trace_id)
    assert [name for name, _ in headers].count("traceparent") == 1
    assert ("x", b"y") in headers
    extracted = tracing.extract_trace_context(headers)
    remote = trace.get_current_span(extracted).get_span_context()
    assert remote.is_remote and trace.format_trace_id(remote.trace_id) == expected
    assert len(spans.get_finished_spans()) == 1


def test_stored_traceparent_continues_the_trace_and_invalid_values_are_ignored(
    spans: InMemorySpanExporter,
) -> None:
    assert tracing.context_from_traceparent(None) is None
    assert tracing.context_from_traceparent("not-a-traceparent") is None
    assert tracing.link_from_traceparent("00-" + "0" * 32 + "-" + "0" * 16 + "-01") is None

    link = tracing.link_from_traceparent(TRACEPARENT)
    with tracing.start_span(
        "worker", context=tracing.context_from_traceparent(TRACEPARENT), links=[link, None]
    ):
        pass
    worker = _by_name(spans, "worker")
    assert _hex_trace(worker) == TRACE_ID
    assert worker.parent is not None
    assert trace.format_span_id(worker.parent.span_id) == PARENT_SPAN_ID
    assert len(worker.links) == 1


def test_failures_record_the_type_never_the_message(spans: InMemorySpanExporter) -> None:
    with pytest.raises(RuntimeError), tracing.start_span("boom"):
        raise RuntimeError("password=hunter2 at db.internal")
    span = _by_name(spans, "boom")
    assert span.status.status_code is StatusCode.ERROR
    assert span.attributes is not None and span.attributes["error.type"] == "RuntimeError"
    assert not any("hunter2" in value for value in _all_attribute_values(spans))
    assert span.status.description == "RuntimeError"


def test_correlation_id_is_a_span_attribute(spans: InMemorySpanExporter) -> None:
    with correlation_scope("corr-abc"), tracing.start_span("op"):
        pass
    attributes = _by_name(spans, "op").attributes or {}
    assert attributes[tracing.CORRELATION_ATTRIBUTE] == "corr-abc"


# ----------------------------------------------------------------------
# HTTP -> Kafka producer -> Kafka consumer (-> DLQ)
# ----------------------------------------------------------------------
def test_http_server_span_continues_an_incoming_traceparent(
    spans: InMemorySpanExporter,
) -> None:
    app = create_app(Settings(kafka_enabled=False, redis_enabled=False))
    with TestClient(app) as client:
        response = client.get("/?token=secret-value", headers={"traceparent": TRACEPARENT})
        assert response.status_code == 200
        assert client.get("/health/live").status_code == 200
        assert client.get("/no/such/route").status_code == 404

    root = _by_name(spans, "GET /")
    assert root.kind is SpanKind.SERVER
    assert _hex_trace(root) == TRACE_ID
    assert root.parent is not None and root.parent.is_remote
    attributes = root.attributes or {}
    assert attributes["http.route"] == "/"
    assert attributes["http.response.status_code"] == 200
    # Probes are not traced; unknown paths share one bounded span name.
    names = [span.name for span in spans.get_finished_spans()]
    assert not any("health" in name for name in names)
    assert "GET unmatched" in names
    assert not any("secret-value" in value for value in _all_attribute_values(spans))


@pytest.mark.asyncio
async def test_api_to_kafka_to_consumer_is_one_trace(spans: InMemorySpanExporter) -> None:
    event = _event()
    publisher = KafkaGpsEventPublisher(
        bootstrap_servers="localhost:9092",
        topic="gps.events",
        partitions=3,
        replication_factor=1,
        delivery_timeout_seconds=1,
    )
    producer = _Producer()
    publisher._producer = producer
    publisher._started = True

    with correlation_scope("req-1"), tracing.start_span("POST /api/v1/gps/events"):
        await publisher.publish(event)
    sent = producer.sent[0]
    headers = dict(sent["headers"])
    assert headers[KAFKA_CORRELATION_HEADER] == b"req-1"
    assert "traceparent" in headers
    # The event contract is unchanged: no trace data in the payload.
    assert "traceparent" not in json.loads(sent["value"])

    service = GpsConsumerService(
        handler=_Handler(),
        dead_letter_publisher=_DeadLetters(),
        deduplicator=NoopEventDeduplicator(),
        consumer_group="fleetpulse-gps-processors",
    )
    result = await service.process(
        GpsMessage(
            topic="gps.events",
            partition=2,
            offset=41,
            timestamp_ms=None,
            key=sent["key"],
            value=sent["value"],
            headers=tuple(sent["headers"]),
        )
    )
    assert result.outcome is GpsConsumeOutcome.PROCESSED

    api = _by_name(spans, "POST /api/v1/gps/events")
    send = _by_name(spans, "send gps.events")
    process = _by_name(spans, "process gps.events")
    assert send.kind is SpanKind.PRODUCER and process.kind is SpanKind.CONSUMER
    assert _hex_trace(api) == _hex_trace(send) == _hex_trace(process)
    assert send.parent is not None and api.context is not None
    assert send.parent.span_id == api.context.span_id
    assert process.parent is not None and send.context is not None
    assert process.parent.span_id == send.context.span_id
    attributes = process.attributes or {}
    assert attributes["messaging.destination.name"] == "gps.events"
    assert attributes["messaging.destination.partition.id"] == "2"
    assert attributes["messaging.kafka.offset"] == 41
    assert attributes["messaging.consumer.group.name"] == "fleetpulse-gps-processors"
    assert attributes["fleetpulse.event_id"] == str(event.event_id)
    assert attributes[tracing.CORRELATION_ATTRIBUTE] == "req-1"
    assert (send.attributes or {})["messaging.kafka.offset"] == 41
    # No coordinates or payload in any span.
    values = _all_attribute_values(spans)
    assert not any("48.137" in value or "11.576" in value for value in values)


@pytest.mark.asyncio
async def test_quarantine_keeps_trace_parent_and_replay_lineage(
    spans: InMemorySpanExporter,
) -> None:
    dead_letters = _DeadLetters()
    service = GpsConsumerService(
        handler=_Handler(fail=True),
        dead_letter_publisher=dead_letters,
        deduplicator=NoopEventDeduplicator(),
        max_attempts=2,
        retry_delay_seconds=0,
    )
    original, replay = uuid4(), uuid4()
    event = _event()
    result = await service.process(
        GpsMessage(
            topic="gps.events",
            partition=0,
            offset=7,
            timestamp_ms=None,
            key=b"k",
            value=event.model_dump_json().encode(),
            headers=(
                ("traceparent", TRACEPARENT.encode()),
                (KAFKA_DLQ_MESSAGE_ID_HEADER, str(original).encode()),
                (KAFKA_DLQ_REPLAY_ID_HEADER, str(replay).encode()),
            ),
        )
    )
    assert result.outcome is GpsConsumeOutcome.QUARANTINED
    [record] = dead_letters.records
    assert record.replay_of_message_id == original
    assert record.replay_id == replay
    process = _by_name(spans, "process gps.events")
    assert _hex_trace(process) == TRACE_ID
    assert record.trace_parent is not None and TRACE_ID in record.trace_parent
    assert process.status.status_code is StatusCode.ERROR
    assert [event.name for event in process.events] == ["handler.attempt_failed"] * 2
    assert not any("secret-db-host" in value for value in _all_attribute_values(spans))


def test_malformed_lineage_headers_are_ignored() -> None:
    message = GpsMessage(
        topic="t",
        partition=0,
        offset=0,
        timestamp_ms=None,
        key=None,
        value=None,
        headers=((KAFKA_DLQ_MESSAGE_ID_HEADER, b"nope"), (KAFKA_DLQ_REPLAY_ID_HEADER, b"\xff")),
    )
    assert message.replay_of_message_id is None
    assert message.replay_id is None
    assert isinstance(
        GpsMessage(
            topic="t",
            partition=0,
            offset=0,
            timestamp_ms=None,
            key=None,
            value=None,
            headers=((KAFKA_DLQ_REPLAY_ID_HEADER, str(uuid4()).encode()),),
        ).replay_id,
        UUID,
    )


# ----------------------------------------------------------------------
# Logs and metrics
# ----------------------------------------------------------------------
def test_json_logs_carry_trace_ids_only_inside_a_span(spans: InMemorySpanExporter) -> None:
    formatter = JsonFormatter()
    log_filter = CorrelationIdFilter()

    def render() -> dict[str, Any]:
        record = logging.LogRecord("t", logging.INFO, __file__, 1, "hello", None, None)
        log_filter.filter(record)
        return dict(json.loads(formatter.format(record)))

    assert "trace_id" not in render()
    with tracing.start_span("logged") as span:
        inside = render()
        context = span.get_span_context()
    assert inside["trace_id"] == trace.format_trace_id(context.trace_id)
    assert inside["span_id"] == trace.format_span_id(context.span_id)


def test_no_metric_uses_trace_or_event_identifiers_as_labels() -> None:
    forbidden = {"trace_id", "span_id", "traceparent", "event_id", "correlation_id", "run_id"}
    for metric in REGISTRY.collect():
        for sample in metric.samples:
            assert not (forbidden & set(sample.labels)), (metric.name, sample.labels)


# ----------------------------------------------------------------------
# Configuration
# ----------------------------------------------------------------------
@pytest.mark.parametrize(
    "overrides",
    [
        {"otel_traces_sampler_ratio": 1.5},
        {"otel_traces_sampler_ratio": -0.1},
        {"otel_exporter_otlp_endpoint": "localhost:4318"},
    ],
)
def test_invalid_tracing_settings_are_rejected(overrides: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        Settings(**overrides)
