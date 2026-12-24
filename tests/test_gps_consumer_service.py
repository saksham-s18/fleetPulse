"""Unit tests for the transport-neutral GPS consumer service (no broker)."""

import json
from datetime import UTC, datetime
from uuid import UUID, uuid4

import pytest

from app.core.context import get_correlation_id
from app.observability.metrics import REGISTRY
from app.schemas.gps import GpsEvent, GpsTelemetryOutcome
from app.services.gps_consumer import (
    ConsumeResult,
    DeadLetterPublishError,
    DeadLetterRecord,
    EventDeduplicator,
    GpsConsumeOutcome,
    GpsConsumerError,
    GpsConsumerService,
    GpsEventHandler,
    GpsEventRejectedError,
    GpsHandlerError,
    GpsHandlerOutcome,
    GpsHandlerResult,
    GpsMessage,
    InMemoryEventDeduplicator,
    NoopEventDeduplicator,
)


def make_event(**overrides: object) -> GpsEvent:
    payload: dict[str, object] = {
        "event_id": uuid4(),
        "vehicle_id": uuid4(),
        "latitude": 52.52,
        "longitude": 13.405,
        "speed_kmph": 31.5,
        "heading": 87.5,
        "recorded_at": datetime(2026, 1, 1, 12, 0, tzinfo=UTC),
    }
    payload.update(overrides)
    return GpsEvent.model_validate(payload)


def event_bytes(**overrides: object) -> bytes:
    return json.dumps(make_event(**overrides).model_dump(mode="json")).encode("utf-8")


def make_message(
    value: bytes | None,
    *,
    topic: str = "gps.events",
    partition: int = 2,
    offset: int = 41,
    timestamp_ms: int | None = 1_767_268_800_000,
    key: bytes | None = b"vehicle-key",
) -> GpsMessage:
    return GpsMessage(
        topic=topic,
        partition=partition,
        offset=offset,
        timestamp_ms=timestamp_ms,
        key=key,
        value=value,
    )


class RecordingHandler:
    """Fail a configurable number of times, then record handled events."""

    def __init__(self, *, fail_times: int = 0) -> None:
        self.fail_times = fail_times
        self.calls = 0
        self.events: list[GpsEvent] = []

    async def handle(self, event: GpsEvent) -> None:
        self.calls += 1
        if self.calls <= self.fail_times:
            raise RuntimeError("handler exploded")
        self.events.append(event)


class RecordingDeadLetterPublisher:
    """Record quarantine envelopes; optionally reject publication."""

    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail
        self.records: list[DeadLetterRecord] = []

    async def publish(self, record: DeadLetterRecord) -> None:
        if self.fail:
            raise DeadLetterPublishError("dlq unavailable")
        self.records.append(record)


class SequenceHandler:
    """Return or raise a configured result for each handler call."""

    def __init__(self, results: list[GpsHandlerResult | BaseException]) -> None:
        self.results = results
        self.calls = 0

    async def handle(self, event: GpsEvent) -> GpsHandlerResult:
        del event
        result = self.results[min(self.calls, len(self.results) - 1)]
        self.calls += 1
        if isinstance(result, BaseException):
            raise result
        return result


def make_service(
    *,
    handler: GpsEventHandler | None = None,
    dead_letters: RecordingDeadLetterPublisher | None = None,
    deduplicator: EventDeduplicator | None = None,
    max_attempts: int = 3,
    retry_delay_seconds: float = 0.0,
) -> GpsConsumerService:
    return GpsConsumerService(
        handler=handler or RecordingHandler(),
        dead_letter_publisher=dead_letters or RecordingDeadLetterPublisher(),
        deduplicator=deduplicator if deduplicator is not None else InMemoryEventDeduplicator(),
        max_attempts=max_attempts,
        retry_delay_seconds=retry_delay_seconds,
    )


@pytest.mark.asyncio
async def test_valid_message_is_processed_and_marked() -> None:
    handler = RecordingHandler()
    deduplicator = InMemoryEventDeduplicator()
    service = make_service(handler=handler, deduplicator=deduplicator)
    event = make_event()

    result = await service.process(make_message(event_bytes(event_id=event.event_id)))

    assert result.outcome is GpsConsumeOutcome.PROCESSED
    assert result.event_id == event.event_id
    assert len(handler.events) == 1
    assert handler.events[0].event_id == event.event_id
    assert await deduplicator.seen(event.event_id) is True
    assert service.stats.processed == 1
    assert service.stats.received == 1


@pytest.mark.asyncio
async def test_invalid_json_is_quarantined_with_original_metadata() -> None:
    handler = RecordingHandler()
    dead_letters = RecordingDeadLetterPublisher()
    service = make_service(handler=handler, dead_letters=dead_letters)

    result = await service.process(make_message(b"{not-json"))

    assert result.outcome is GpsConsumeOutcome.QUARANTINED
    assert handler.calls == 0
    assert len(dead_letters.records) == 1
    record = dead_letters.records[0]
    assert record.error_type == "invalid_json"
    assert record.payload == b"{not-json"
    assert record.key == b"vehicle-key"
    assert (record.topic, record.partition, record.offset) == ("gps.events", 2, 41)
    assert record.timestamp_ms == 1_767_268_800_000
    assert service.stats.invalid == 1
    assert service.stats.quarantined == 1
    assert service.stats.processed == 0


@pytest.mark.asyncio
async def test_missing_value_is_quarantined() -> None:
    dead_letters = RecordingDeadLetterPublisher()
    service = make_service(dead_letters=dead_letters)

    result = await service.process(make_message(None))

    assert result.outcome is GpsConsumeOutcome.QUARANTINED
    assert dead_letters.records[0].error_type == "invalid_json"
    assert dead_letters.records[0].payload is None


@pytest.mark.asyncio
async def test_invalid_schema_is_quarantined() -> None:
    dead_letters = RecordingDeadLetterPublisher()
    service = make_service(dead_letters=dead_letters)
    payload = json.loads(event_bytes())
    payload.pop("vehicle_id")

    result = await service.process(make_message(json.dumps(payload).encode("utf-8")))

    assert result.outcome is GpsConsumeOutcome.QUARANTINED
    record = dead_letters.records[0]
    assert record.error_type == "invalid_schema"
    assert "vehicle_id" in record.error_message
    assert service.stats.invalid == 1


@pytest.mark.asyncio
async def test_out_of_range_field_is_quarantined() -> None:
    dead_letters = RecordingDeadLetterPublisher()
    service = make_service(dead_letters=dead_letters)
    payload = json.loads(event_bytes())
    payload["latitude"] = 91.0

    result = await service.process(make_message(json.dumps(payload).encode("utf-8")))

    assert result.outcome is GpsConsumeOutcome.QUARANTINED
    assert dead_letters.records[0].error_type == "invalid_schema"


@pytest.mark.asyncio
async def test_duplicate_event_skips_handler() -> None:
    handler = RecordingHandler()
    service = make_service(handler=handler)
    event = make_event()
    message = make_message(event_bytes(event_id=event.event_id))

    first = await service.process(message)
    second = await service.process(message)

    assert first.outcome is GpsConsumeOutcome.PROCESSED
    assert second.outcome is GpsConsumeOutcome.DUPLICATE
    assert second.event_id == event.event_id
    assert handler.calls == 1
    assert service.stats.processed == 1
    assert service.stats.duplicates == 1


@pytest.mark.asyncio
async def test_deduplication_state_is_not_updated_after_failure() -> None:
    handler = RecordingHandler(fail_times=100)
    deduplicator = InMemoryEventDeduplicator()
    service = make_service(
        handler=handler,
        deduplicator=deduplicator,
        max_attempts=2,
    )
    event = make_event()
    message = make_message(event_bytes(event_id=event.event_id))

    first = await service.process(message)
    assert first.outcome is GpsConsumeOutcome.QUARANTINED
    assert await deduplicator.seen(event.event_id) is False
    assert handler.calls == 2

    # Redelivery must retry the handler instead of being treated as a duplicate.
    second = await service.process(message)
    assert second.outcome is GpsConsumeOutcome.QUARANTINED
    assert handler.calls == 4
    assert service.stats.duplicates == 0


@pytest.mark.asyncio
async def test_transient_handler_failure_recovers_within_attempts() -> None:
    handler = RecordingHandler(fail_times=2)
    dead_letters = RecordingDeadLetterPublisher()
    service = make_service(
        handler=handler,
        dead_letters=dead_letters,
        max_attempts=3,
    )

    result = await service.process(make_message(event_bytes()))

    assert result.outcome is GpsConsumeOutcome.PROCESSED
    assert handler.calls == 3
    assert service.stats.retries == 2
    assert service.stats.handler_failures == 2
    assert service.stats.quarantined == 0
    assert dead_letters.records == []


@pytest.mark.asyncio
async def test_exhausted_retries_quarantine_handler_error() -> None:
    handler = RecordingHandler(fail_times=100)
    dead_letters = RecordingDeadLetterPublisher()
    service = make_service(
        handler=handler,
        dead_letters=dead_letters,
        max_attempts=3,
    )
    event = make_event()

    result = await service.process(make_message(event_bytes(event_id=event.event_id)))

    assert result.outcome is GpsConsumeOutcome.QUARANTINED
    assert handler.calls == 3
    assert service.stats.retries == 2
    assert len(dead_letters.records) == 1
    record = dead_letters.records[0]
    assert record.error_type == "handler_error"
    assert "RuntimeError" in record.error_message
    assert record.event_id == event.event_id
    assert service.stats.quarantined == 1
    assert service.stats.invalid == 0


@pytest.mark.asyncio
async def test_dead_letter_failure_raises_and_does_not_quarantine() -> None:
    handler = RecordingHandler()
    dead_letters = RecordingDeadLetterPublisher(fail=True)
    service = make_service(handler=handler, dead_letters=dead_letters)

    with pytest.raises(GpsConsumerError, match="could not be dead-lettered"):
        await service.process(make_message(b"{broken"))

    assert service.stats.quarantined == 0
    assert handler.calls == 0


@pytest.mark.asyncio
async def test_failed_handler_and_failed_dead_letter_raises() -> None:
    handler = RecordingHandler(fail_times=100)
    dead_letters = RecordingDeadLetterPublisher(fail=True)
    service = make_service(
        handler=handler,
        dead_letters=dead_letters,
        max_attempts=1,
    )

    with pytest.raises(GpsConsumerError, match="could not be dead-lettered"):
        await service.process(make_message(event_bytes()))

    assert service.stats.quarantined == 0
    assert service.stats.handler_failures == 1


@pytest.mark.asyncio
async def test_deduplicator_evicts_oldest_entries_at_capacity() -> None:
    deduplicator = InMemoryEventDeduplicator(capacity=2)
    first, second, third = uuid4(), uuid4(), uuid4()

    await deduplicator.mark(first)
    await deduplicator.mark(second)
    await deduplicator.mark(third)

    assert await deduplicator.seen(first) is False
    assert await deduplicator.seen(second) is True
    assert await deduplicator.seen(third) is True
    assert len(deduplicator) == 2


def test_service_rejects_invalid_retry_configuration() -> None:
    handler = RecordingHandler()
    dead_letters = RecordingDeadLetterPublisher()

    with pytest.raises(ValueError, match="max_attempts"):
        make_service(handler=handler, dead_letters=dead_letters, max_attempts=0)
    with pytest.raises(ValueError, match="retry_delay_seconds"):
        make_service(handler=handler, dead_letters=dead_letters, retry_delay_seconds=-1)


def test_deduplicator_rejects_non_positive_capacity() -> None:
    with pytest.raises(ValueError, match="capacity"):
        InMemoryEventDeduplicator(capacity=0)


def test_consume_result_is_immutable() -> None:
    result = ConsumeResult(GpsConsumeOutcome.PROCESSED, UUID(int=1))
    with pytest.raises(AttributeError):
        result.outcome = GpsConsumeOutcome.DUPLICATE  # type: ignore[misc]


@pytest.mark.asyncio
async def test_telemetry_outcomes_are_counted_on_success() -> None:
    handler = SequenceHandler(
        [
            GpsHandlerResult(
                outcome=GpsHandlerOutcome.APPLIED,
                telemetry_outcome=GpsTelemetryOutcome.INSERTED,
            ),
            GpsHandlerResult(
                outcome=GpsHandlerOutcome.APPLIED,
                telemetry_outcome=GpsTelemetryOutcome.DUPLICATE,
            ),
        ]
    )
    service = make_service(handler=handler)

    await service.process(make_message(event_bytes()))
    await service.process(make_message(event_bytes()))

    assert service.stats.telemetry_inserted == 1
    assert service.stats.telemetry_duplicates == 1
    assert service.stats.telemetry_failures == 0
    assert service.stats.applied == 2
    assert "telemetry_inserted=1" in service.stats.summary()
    assert "telemetry_duplicates=1" in service.stats.summary()


@pytest.mark.asyncio
async def test_postgres_failure_is_counted_and_quarantined() -> None:
    error = GpsHandlerError(
        "telemetry persistence is unavailable",
        failure_kind="postgres",
    )
    dead_letters = RecordingDeadLetterPublisher()
    service = make_service(
        handler=SequenceHandler([error]),
        dead_letters=dead_letters,
        max_attempts=2,
    )

    result = await service.process(make_message(event_bytes()))

    assert result.outcome is GpsConsumeOutcome.QUARANTINED
    assert service.stats.telemetry_failures == 2
    assert service.stats.telemetry_inserted == 0
    assert service.stats.redis_failures == 0
    assert service.stats.retries == 1
    assert service.stats.quarantined == 1
    assert dead_letters.records[0].error_type == "postgres_error"


@pytest.mark.asyncio
async def test_redis_failure_after_insert_keeps_the_durable_outcome_across_retries() -> None:
    first = GpsHandlerError(
        "redis is unavailable",
        failure_kind="redis",
        telemetry_outcome=GpsTelemetryOutcome.INSERTED,
    )
    second = GpsHandlerError(
        "redis is unavailable",
        failure_kind="redis",
        telemetry_outcome=GpsTelemetryOutcome.DUPLICATE,
    )
    dead_letters = RecordingDeadLetterPublisher()
    service = make_service(
        handler=SequenceHandler([first, second]),
        dead_letters=dead_letters,
        max_attempts=2,
    )

    result = await service.process(make_message(event_bytes()))

    assert result.outcome is GpsConsumeOutcome.QUARANTINED
    assert service.stats.telemetry_inserted == 1
    assert service.stats.telemetry_duplicates == 1
    assert service.stats.telemetry_failures == 0
    assert service.stats.redis_failures == 2
    assert service.stats.quarantined == 1
    assert dead_letters.records[0].error_type == "redis_error"


@pytest.mark.asyncio
async def test_noop_deduplicator_processes_redeliveries() -> None:
    handler = RecordingHandler()
    service = make_service(handler=handler, deduplicator=NoopEventDeduplicator())
    message = make_message(event_bytes())

    first = await service.process(message)
    second = await service.process(message)

    assert first.outcome is GpsConsumeOutcome.PROCESSED
    assert second.outcome is GpsConsumeOutcome.PROCESSED
    assert handler.calls == 2
    assert service.stats.duplicates == 0
    assert service.stats.processed == 2


# ---------------------------------------------------------------------------
# Correlation ids and metrics
# ---------------------------------------------------------------------------


class CorrelationProbe:
    """Record the correlation id visible while the handler runs."""

    def __init__(self) -> None:
        self.seen: list[str | None] = []

    async def handle(self, event: GpsEvent) -> None:
        del event
        self.seen.append(get_correlation_id())


def consumer_sample(name: str, outcome: str) -> float:
    value = REGISTRY.get_sample_value(
        "fleetpulse_consumer_messages_total", {"consumer": name, "outcome": outcome}
    )
    return value or 0.0


@pytest.mark.asyncio
async def test_the_producer_correlation_id_is_bound_while_the_handler_runs() -> None:
    probe = CorrelationProbe()
    service = make_service(handler=probe)
    message = make_message(event_bytes())
    tagged = GpsMessage(
        topic=message.topic,
        partition=message.partition,
        offset=message.offset,
        timestamp_ms=message.timestamp_ms,
        key=message.key,
        value=message.value,
        headers=(("x-correlation-id", b"req-abc.123"),),
    )

    await service.process(tagged)
    await service.process(make_message(event_bytes()))  # no header: a fresh id is generated

    assert probe.seen[0] == "req-abc.123"
    assert probe.seen[1] is not None and probe.seen[1] != "req-abc.123"
    assert get_correlation_id() is None  # nothing leaks out of the call


@pytest.mark.asyncio
@pytest.mark.parametrize("header", [b"bad id with spaces", b"x" * 200, bytes([0xFF, 0xFE])])
async def test_an_unsafe_correlation_header_is_replaced(header: bytes) -> None:
    probe = CorrelationProbe()
    service = make_service(handler=probe)
    message = GpsMessage(
        topic="gps.events",
        partition=0,
        offset=1,
        timestamp_ms=None,
        key=None,
        value=event_bytes(),
        headers=(("x-correlation-id", header),),
    )

    await service.process(message)

    assert probe.seen[0] is not None
    assert probe.seen[0] != header.decode("latin-1")
    assert " " not in probe.seen[0] and len(probe.seen[0]) <= 64


@pytest.mark.asyncio
async def test_messages_are_counted_per_consumer_and_outcome() -> None:
    dead_letters = RecordingDeadLetterPublisher()
    service = GpsConsumerService(
        handler=RecordingHandler(),
        dead_letter_publisher=dead_letters,
        deduplicator=InMemoryEventDeduplicator(),
        retry_delay_seconds=0,
        consumer_name="metrics-test",
    )
    event = make_event()
    outcomes = ("processed", "duplicate", "quarantined")
    before = {outcome: consumer_sample("metrics-test", outcome) for outcome in outcomes}

    await service.process(make_message(event_bytes(event_id=event.event_id)))
    await service.process(make_message(event_bytes(event_id=event.event_id)))
    await service.process(make_message(b"not json"))

    for outcome in before:
        assert consumer_sample("metrics-test", outcome) - before[outcome] == 1.0
    assert (
        REGISTRY.get_sample_value(
            "fleetpulse_consumer_processing_seconds_count", {"consumer": "metrics-test"}
        )
        == 3.0
    )


@pytest.mark.asyncio
async def test_a_failed_quarantine_is_counted_as_an_error() -> None:
    service = GpsConsumerService(
        handler=RecordingHandler(),
        dead_letter_publisher=RecordingDeadLetterPublisher(fail=True),
        consumer_name="metrics-error",
    )
    before = consumer_sample("metrics-error", "error")

    with pytest.raises(GpsConsumerError):
        await service.process(make_message(b"not json"))

    assert consumer_sample("metrics-error", "error") - before == 1.0


@pytest.mark.asyncio
async def test_an_event_the_handler_rejects_is_quarantined_without_retries() -> None:
    handler = SequenceHandler([GpsEventRejectedError("invalid_shipment", "not assigned")])
    dead_letters = RecordingDeadLetterPublisher()
    service = make_service(handler=handler, dead_letters=dead_letters, max_attempts=3)
    event = make_event(shipment_id=uuid4())

    result = await service.process(make_message(event.model_dump_json().encode()))

    assert result == ConsumeResult(GpsConsumeOutcome.QUARANTINED, event.event_id)
    assert handler.calls == 1
    (record,) = dead_letters.records
    assert (record.error_type, record.error_message) == ("invalid_shipment", "not assigned")
    assert (record.attempts, record.event_id) == (1, event.event_id)
    assert (service.stats.invalid, service.stats.retries, service.stats.processed) == (1, 0, 0)


@pytest.mark.asyncio
async def test_a_rejection_after_a_transient_failure_reports_both_attempts() -> None:
    handler = SequenceHandler(
        [
            GpsHandlerError("database down", failure_kind="postgres"),
            GpsEventRejectedError("invalid_shipment", "not assigned"),
        ]
    )
    dead_letters = RecordingDeadLetterPublisher()
    service = make_service(handler=handler, dead_letters=dead_letters, max_attempts=3)

    await service.process(make_message(event_bytes()))

    assert handler.calls == 2
    assert dead_letters.records[0].attempts == 2


@pytest.mark.asyncio
async def test_a_rejected_event_is_not_committed_when_the_dlq_is_down() -> None:
    service = make_service(
        handler=SequenceHandler([GpsEventRejectedError("invalid_shipment", "not assigned")]),
        dead_letters=RecordingDeadLetterPublisher(fail=True),
    )

    with pytest.raises(GpsConsumerError):
        await service.process(make_message(event_bytes()))
