"""Transport-neutral processing pipeline for consumed GPS events.

The Kafka transport (fetching records, committing offsets) lives in
:mod:`app.infrastructure.kafka_consumer`. This module owns the decisions that
must be testable without a broker:

- decode a raw message and validate it against :class:`~app.schemas.gps.GpsEvent`;
- skip events that were already processed successfully (in-memory dedup);
- run a replaceable handler with a bounded retry policy;
- quarantine messages that can never be processed (invalid payload or exhausted
  handler retries) through a replaceable dead-letter publisher.

The service never commits offsets. It returns an outcome only after the
message is processed *or* durably quarantined, so the transport can commit
afterwards. If quarantine fails, :class:`GpsConsumerError` is raised and the
offset stays uncommitted.
"""

import asyncio
import json
import logging
import time
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Protocol
from uuid import UUID

from opentelemetry import trace
from opentelemetry.trace import Status, StatusCode
from pydantic import ValidationError

from app.core.context import (
    KAFKA_CORRELATION_HEADER,
    KAFKA_DLQ_MESSAGE_ID_HEADER,
    KAFKA_DLQ_REPLAY_ID_HEADER,
    bind_log_context,
    correlation_scope,
)
from app.observability.metrics import (
    CONSUMER_DURATION,
    CONSUMER_MESSAGES,
    EVENT_TIME_REJECTIONS,
)
from app.observability.tracing import (
    SpanKind,
    current_traceparent,
    extract_trace_context,
    kafka_attributes,
    start_span,
)
from app.schemas.gps import GpsEvent, GpsTelemetryOutcome
from app.services.event_time import (
    INGESTED_AT_HEADER,
    EventTimePolicy,
    EventTimeViolation,
    configured_policy,
    parse_ingested_at,
    trusted_received_at,
    utc_now,
)

logger = logging.getLogger(__name__)

DEFAULT_DEDUPLICATION_CAPACITY = 100_000
_MAX_ERROR_MESSAGE_LENGTH = 500
#: The event names a shipment its vehicle does not carry (see ``shipment_association``).
INVALID_SHIPMENT = "invalid_shipment"
#: Permanent payload failures: quarantined at once, never retried.
INVALID_PAYLOAD_ERROR_TYPES = frozenset(
    {
        "invalid_json",
        "invalid_schema",
        INVALID_SHIPMENT,
        *(violation.value for violation in EventTimeViolation),
    }
)


class GpsConsumerError(Exception):
    """Raised when a message cannot be processed or safely quarantined.

    Messages must stay safe for server-side logs: no bootstrap servers,
    credentials or raw broker internals.
    """


class DeadLetterPublishError(Exception):
    """Raised when a quarantine record could not be acknowledged by the DLQ."""


class GpsConsumeOutcome(StrEnum):
    """Authoritative result of processing one consumed message."""

    PROCESSED = "processed"
    DUPLICATE = "duplicate"
    QUARANTINED = "quarantined"


class GpsHandlerOutcome(StrEnum):
    """Location-specific result reported by a projection handler.

    ``APPLIED`` and ``STALE`` both mean the event was handled safely; a stale
    event is acknowledged because a newer position is already in Redis.
    """

    APPLIED = "applied"
    DUPLICATE = "duplicate"
    STALE = "stale"


@dataclass(frozen=True, slots=True)
class GpsHandlerResult:
    """Optional handler result used to refine processing statistics.

    ``telemetry_outcome`` is populated by handlers that durably persist the
    event before projecting it. It is retained on the result so the consumer
    can count an insert even when the later Redis step succeeds or fails.
    """

    outcome: GpsHandlerOutcome
    telemetry_outcome: GpsTelemetryOutcome | None = None


class GpsHandlerError(Exception):
    """A retryable downstream failure raised by an event handler.

    ``failure_kind`` lets the consumer service distinguish, for example, a
    Redis projection failure from a PostgreSQL persistence failure without
    importing transport-specific exception types. ``telemetry_outcome`` is
    carried when persistence succeeded but a later step failed, so retry
    statistics remain accurate. The message must stay log-safe.
    """

    def __init__(
        self,
        message: str,
        *,
        failure_kind: str = "handler",
        telemetry_outcome: GpsTelemetryOutcome | None = None,
    ) -> None:
        super().__init__(message)
        self.failure_kind = failure_kind
        self.telemetry_outcome = telemetry_outcome


class GpsEventRejectedError(Exception):
    """A permanent refusal raised by an event handler: quarantine, never retry.

    ``error_type`` is one of :data:`INVALID_PAYLOAD_ERROR_TYPES`. The handler
    must not have stored anything of the event. The message must stay log-safe.
    """

    def __init__(self, error_type: str, message: str) -> None:
        super().__init__(message)
        self.error_type = error_type


@dataclass(frozen=True, slots=True)
class GpsMessage:
    """One consumed Kafka record, stripped of the client-specific type."""

    topic: str
    partition: int
    offset: int
    timestamp_ms: int | None
    key: bytes | None
    value: bytes | None
    headers: tuple[tuple[str, bytes], ...] = ()

    @property
    def correlation_id(self) -> str | None:
        """The producer's correlation id header, when present and readable."""
        return self._header_text(KAFKA_CORRELATION_HEADER)

    @property
    def replay_of_message_id(self) -> UUID | None:
        """Registry id of the DLQ message this record is a replay of, if any."""
        return _uuid_or_none(self._header_text(KAFKA_DLQ_MESSAGE_ID_HEADER))

    @property
    def replay_id(self) -> UUID | None:
        """Id of the DLQ replay attempt that re-published this record, if any."""
        return _uuid_or_none(self._header_text(KAFKA_DLQ_REPLAY_ID_HEADER))

    @property
    def ingested_at(self) -> datetime | None:
        """Trusted ingestion time header, or ``None`` when absent or malformed.

        Only an upper bound: consumers use ``min(header, own clock)``.
        """
        return parse_ingested_at(self._header_text(INGESTED_AT_HEADER))

    def _header_text(self, header: str) -> str | None:
        for name, value in self.headers:
            if name == header:
                try:
                    return value.decode("ascii")
                except UnicodeDecodeError:
                    return None
        return None


def _uuid_or_none(value: str | None) -> UUID | None:
    if value is None:
        return None
    try:
        return UUID(value)
    except ValueError:
        return None


@dataclass(frozen=True, slots=True)
class DeadLetterReceipt:
    """Broker coordinates of a successfully published quarantine envelope."""

    topic: str
    partition: int
    offset: int
    timestamp_ms: int | None = None


@dataclass(frozen=True, slots=True)
class DeadLetterRecord:
    """Everything needed to quarantine one failed message durably."""

    topic: str
    partition: int
    offset: int
    timestamp_ms: int | None
    key: bytes | None
    payload: bytes | None
    error_type: str
    error_message: str
    event_id: UUID | None = None
    #: Number of processing attempts made before the message was quarantined.
    #: Defaults to one for backward compatibility with older publishers.
    attempts: int = 1
    #: Lineage when the failed record was itself a DLQ replay (from headers).
    replay_of_message_id: UUID | None = None
    replay_id: UUID | None = None
    #: W3C ``traceparent`` of the consumer span that gave up on the record.
    trace_parent: str | None = None
    #: Trusted receive time the record was validated against (server clock or
    #: the API ingestion header, whichever is earlier). Preserved through the
    #: DLQ so a replay re-validates against the same instant.
    ingested_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class ConsumeResult:
    """Outcome reported back to the transport for offset management."""

    outcome: GpsConsumeOutcome
    event_id: UUID | None = None


@dataclass(slots=True)
class GpsConsumerStats:
    """Counters exposed for worker summaries and deterministic tests."""

    received: int = 0
    processed: int = 0
    telemetry_inserted: int = 0
    telemetry_duplicates: int = 0
    telemetry_failures: int = 0
    applied: int = 0
    duplicates: int = 0
    location_duplicates: int = 0
    stale: int = 0
    invalid: int = 0
    handler_failures: int = 0
    redis_failures: int = 0
    retries: int = 0
    quarantined: int = 0

    def summary(self) -> str:
        """Return a single-line, log-friendly counter summary."""
        return (
            f"received={self.received} processed={self.processed} "
            f"telemetry_inserted={self.telemetry_inserted} "
            f"telemetry_duplicates={self.telemetry_duplicates} "
            f"telemetry_failures={self.telemetry_failures} "
            f"applied={self.applied} duplicates={self.duplicates} "
            f"location_duplicates={self.location_duplicates} stale={self.stale} "
            f"invalid={self.invalid} handler_failures={self.handler_failures} "
            f"redis_failures={self.redis_failures} retries={self.retries} "
            f"quarantined={self.quarantined}"
        )


class GpsEventHandler(Protocol):
    """Process one validated GPS event.

    A handler may return a :class:`GpsHandlerResult` so the service can report
    applied/duplicate/stale outcomes. Returning ``None`` keeps the original
    "processed" behaviour for logging or other simple handlers.
    """

    async def handle(self, event: GpsEvent) -> GpsHandlerResult | None:
        """Process ``event``; raise to trigger the retry policy."""
        ...


class DeadLetterPublisher(Protocol):
    """Durably store messages that cannot be processed."""

    async def publish(self, record: DeadLetterRecord) -> DeadLetterReceipt | None:
        """Publish ``record`` and wait for the broker acknowledgement.

        Returning the receipt is optional for test doubles; production
        publishers return the DLQ coordinates so the registry can point at
        the exact envelope.
        """
        ...


class EventDeduplicator(Protocol):
    """Track event IDs that finished processing successfully."""

    async def seen(self, event_id: UUID) -> bool:
        """Return ``True`` when ``event_id`` was already processed."""
        ...

    async def mark(self, event_id: UUID) -> None:
        """Remember ``event_id`` after a successful handler call."""
        ...


class InMemoryEventDeduplicator:
    """Bounded, process-local duplicate detection.

    The implementation is deliberately in-memory: it does not survive worker
    restarts and is not shared between worker instances. It is enough for the
    at-least-once redelivery window of a single local worker and can be swapped
    for a durable store later through :class:`EventDeduplicator`.

    The oldest IDs are evicted once ``capacity`` is reached, so memory stays
    bounded. After eviction an old duplicate can be processed again.
    """

    def __init__(self, capacity: int = DEFAULT_DEDUPLICATION_CAPACITY) -> None:
        if capacity < 1:
            raise ValueError("capacity must be at least 1")
        self._capacity = capacity
        self._seen: OrderedDict[UUID, None] = OrderedDict()

    async def seen(self, event_id: UUID) -> bool:
        return event_id in self._seen

    async def mark(self, event_id: UUID) -> None:
        self._seen[event_id] = None
        self._seen.move_to_end(event_id)
        while len(self._seen) > self._capacity:
            self._seen.popitem(last=False)

    def __len__(self) -> int:
        return len(self._seen)


class NoopEventDeduplicator:
    """Never suppress a delivery.

    Durable idempotency belongs to PostgreSQL and the Redis projection. The
    worker uses this implementation so a redelivered event always reaches both
    stores and can repair a missing live-location projection.
    """

    async def seen(self, event_id: UUID) -> bool:
        del event_id
        return False

    async def mark(self, event_id: UUID) -> None:
        del event_id


class GpsConsumerService:
    """Decode, deduplicate, handle and quarantine one message at a time."""

    def __init__(
        self,
        *,
        handler: GpsEventHandler,
        dead_letter_publisher: DeadLetterPublisher,
        deduplicator: EventDeduplicator | None = None,
        max_attempts: int = 3,
        retry_delay_seconds: float = 1.0,
        consumer_name: str = "gps",
        consumer_group: str | None = None,
        event_time_policy: EventTimePolicy | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        if max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        if retry_delay_seconds < 0:
            raise ValueError("retry_delay_seconds must not be negative")

        self._handler = handler
        self._dead_letters = dead_letter_publisher
        self._deduplicator = (
            deduplicator if deduplicator is not None else InMemoryEventDeduplicator()
        )
        self._max_attempts = max_attempts
        self._retry_delay_seconds = retry_delay_seconds
        #: Low-cardinality label that tells consumers apart in metrics.
        self._consumer_name = consumer_name
        #: Span attribute only (never a metric label).
        self._consumer_group = consumer_group
        self._policy = event_time_policy if event_time_policy is not None else configured_policy()
        self._clock = clock
        self.stats = GpsConsumerStats()

    async def process(self, message: GpsMessage) -> ConsumeResult:
        """Process one message; return only when it is safe to commit.

        The producer's correlation id (a Kafka header) is bound for the duration
        of the call, so every log line of this message carries it. A
        ``CONSUMER`` span continues the producer's W3C trace context from the
        record headers (a no-op while tracing is disabled).
        """
        started = time.perf_counter()
        with (
            correlation_scope(message.correlation_id),
            start_span(
                f"process {message.topic}",
                kind=SpanKind.CONSUMER,
                context=extract_trace_context(message.headers),
                attributes={
                    **kafka_attributes(
                        operation="process",
                        topic=message.topic,
                        partition=message.partition,
                        offset=message.offset,
                        consumer_group=self._consumer_group,
                    ),
                    "fleetpulse.consumer": self._consumer_name,
                    "fleetpulse.dlq.replay_of_message_id": _text(message.replay_of_message_id),
                    "fleetpulse.dlq.replay_id": _text(message.replay_id),
                },
            ) as span,
        ):
            try:
                result = await self._process(message)
            except Exception:
                CONSUMER_MESSAGES.labels(self._consumer_name, "error").inc()
                raise
            span.set_attribute("fleetpulse.outcome", result.outcome.value)
            if result.event_id is not None:
                span.set_attribute("fleetpulse.event_id", str(result.event_id))
            if result.outcome is GpsConsumeOutcome.QUARANTINED:
                span.set_status(Status(StatusCode.ERROR, "quarantined"))
        CONSUMER_MESSAGES.labels(self._consumer_name, result.outcome.value).inc()
        CONSUMER_DURATION.labels(self._consumer_name).observe(time.perf_counter() - started)
        return result

    async def _process(self, message: GpsMessage) -> ConsumeResult:
        self.stats.received += 1
        # The receive time is never taken from the payload: the API's trusted
        # header can only tighten it (see app.services.event_time).
        received_at = trusted_received_at(message.ingested_at, self._clock())

        event, error_type, error_message = self._deserialize(message)
        if event is None:
            await self._quarantine(
                message,
                error_type=error_type,
                error_message=error_message,
                event_id=None,
                attempts=1,
                ingested_at=received_at,
            )
            return ConsumeResult(GpsConsumeOutcome.QUARANTINED)

        bind_log_context(
            event_id=event.event_id, vehicle_id=event.vehicle_id, shipment_id=event.shipment_id
        )
        issue = self._policy.check_event(event, received_at=received_at)
        if issue is not None:
            # Permanent: retrying cannot make the observation plausible, and a
            # handler must never see it (it would poison Redis/geofence state).
            EVENT_TIME_REJECTIONS.labels(self._consumer_name, issue.violation.value).inc()
            await self._quarantine(
                message,
                error_type=issue.violation.value,
                error_message=issue.message,
                event_id=event.event_id,
                attempts=1,
                ingested_at=received_at,
            )
            return ConsumeResult(GpsConsumeOutcome.QUARANTINED, event.event_id)

        if await self._deduplicator.seen(event.event_id):
            self.stats.duplicates += 1
            logger.info(
                "Skipping duplicate GPS event %s at %s[%d]@%d",
                event.event_id,
                message.topic,
                message.partition,
                message.offset,
            )
            return ConsumeResult(GpsConsumeOutcome.DUPLICATE, event.event_id)

        last_error: Exception | None = None
        for attempt in range(1, self._max_attempts + 1):
            try:
                handler_result = await self._handler.handle(event)
            except GpsEventRejectedError as exc:
                await self._quarantine(
                    message,
                    error_type=exc.error_type,
                    error_message=str(exc),
                    event_id=event.event_id,
                    attempts=attempt,
                    ingested_at=received_at,
                )
                return ConsumeResult(GpsConsumeOutcome.QUARANTINED, event.event_id)
            except Exception as exc:  # explicit handler boundary: retry/quarantine
                last_error = exc
                self.stats.handler_failures += 1
                if isinstance(exc, GpsHandlerError):
                    self._record_telemetry_outcome(exc.telemetry_outcome)
                    if exc.failure_kind == "redis":
                        self.stats.redis_failures += 1
                    elif exc.failure_kind == "postgres":
                        self.stats.telemetry_failures += 1
                trace.get_current_span().add_event(
                    "handler.attempt_failed",
                    {"attempt": attempt, "error.type": type(exc).__name__},
                )
                logger.warning(
                    "GPS event %s for vehicle %s handler attempt %d/%d failed (%s)",
                    event.event_id,
                    event.vehicle_id,
                    attempt,
                    self._max_attempts,
                    type(exc).__name__,
                )
                if attempt < self._max_attempts:
                    self.stats.retries += 1
                    if self._retry_delay_seconds > 0:
                        await asyncio.sleep(self._retry_delay_seconds)
                continue

            # Mark only after success so a failed event can be retried after
            # redelivery instead of being silently treated as a duplicate.
            await self._deduplicator.mark(event.event_id)
            self.stats.processed += 1
            if handler_result is not None:
                self._record_telemetry_outcome(handler_result.telemetry_outcome)
                if handler_result.outcome is GpsHandlerOutcome.APPLIED:
                    self.stats.applied += 1
                elif handler_result.outcome is GpsHandlerOutcome.DUPLICATE:
                    self.stats.location_duplicates += 1
                elif handler_result.outcome is GpsHandlerOutcome.STALE:
                    self.stats.stale += 1
            logger.debug(
                "Processed GPS event %s for vehicle %s at %s[%d]@%d (%s)",
                event.event_id,
                event.vehicle_id,
                message.topic,
                message.partition,
                message.offset,
                handler_result.outcome if handler_result is not None else "processed",
            )
            return ConsumeResult(GpsConsumeOutcome.PROCESSED, event.event_id)

        if last_error is None:  # pragma: no cover - loop always runs once
            raise GpsConsumerError("GPS event handler produced no result")

        failure_kind = (
            last_error.failure_kind if isinstance(last_error, GpsHandlerError) else "handler"
        )
        await self._quarantine(
            message,
            error_type=f"{failure_kind}_error",
            error_message=f"{type(last_error).__name__}: {last_error}",
            event_id=event.event_id,
            attempts=self._max_attempts,
            ingested_at=received_at,
        )
        return ConsumeResult(GpsConsumeOutcome.QUARANTINED, event.event_id)

    def _record_telemetry_outcome(self, outcome: GpsTelemetryOutcome | None) -> None:
        """Count a durable persistence outcome reported by the handler."""
        if outcome is GpsTelemetryOutcome.INSERTED:
            self.stats.telemetry_inserted += 1
        elif outcome is GpsTelemetryOutcome.DUPLICATE:
            self.stats.telemetry_duplicates += 1

    async def _quarantine(
        self,
        message: GpsMessage,
        *,
        error_type: str,
        error_message: str,
        event_id: UUID | None,
        attempts: int,
        ingested_at: datetime | None = None,
    ) -> None:
        """Dead-letter a message and wait for the acknowledgement."""
        record = DeadLetterRecord(
            topic=message.topic,
            partition=message.partition,
            offset=message.offset,
            timestamp_ms=message.timestamp_ms,
            key=message.key,
            payload=message.value,
            error_type=error_type,
            error_message=error_message[:_MAX_ERROR_MESSAGE_LENGTH],
            event_id=event_id,
            attempts=attempts,
            replay_of_message_id=message.replay_of_message_id,
            replay_id=message.replay_id,
            trace_parent=current_traceparent(),
            ingested_at=ingested_at,
        )
        try:
            await self._dead_letters.publish(record)
        except DeadLetterPublishError as exc:
            # The transport must not commit: the message is neither processed
            # nor safely quarantined. The worker stops and Kafka redelivers it.
            raise GpsConsumerError(
                f"message at {message.topic}[{message.partition}]@{message.offset} "
                "could not be dead-lettered"
            ) from exc

        self.stats.quarantined += 1
        if error_type in INVALID_PAYLOAD_ERROR_TYPES:
            self.stats.invalid += 1
        logger.warning(
            "Quarantined message at %s[%d]@%d (%s)",
            message.topic,
            message.partition,
            message.offset,
            error_type,
        )

    @staticmethod
    def _deserialize(message: GpsMessage) -> tuple[GpsEvent | None, str, str]:
        """Return ``(event, "", "")`` or ``(None, error_type, message)``."""
        if message.value is None:
            return None, "invalid_json", "message value is empty"
        try:
            document = json.loads(message.value)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            return None, "invalid_json", _truncate(f"{type(exc).__name__}: {exc}")

        try:
            event = GpsEvent.model_validate(document)
        except ValidationError as exc:
            return None, "invalid_schema", _truncate(_summarise_validation_error(exc))
        return event, "", ""


def _text(value: UUID | None) -> str | None:
    return str(value) if value is not None else None


def _truncate(message: str) -> str:
    """Keep quarantine error messages bounded and log-safe."""
    return message[:_MAX_ERROR_MESSAGE_LENGTH]


def _summarise_validation_error(exc: ValidationError) -> str:
    """Compact ``ValidationError`` into field paths and messages."""
    parts: list[str] = []
    for error in exc.errors():
        location = ".".join(str(part) for part in error["loc"])
        message = str(error["msg"])
        parts.append(f"{location}: {message}" if location else message)
    return "; ".join(parts) or "validation failed"
