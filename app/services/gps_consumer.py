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
from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol
from uuid import UUID

from pydantic import ValidationError

from app.core.context import KAFKA_CORRELATION_HEADER, correlation_scope
from app.observability.metrics import CONSUMER_DURATION, CONSUMER_MESSAGES
from app.schemas.gps import GpsEvent, GpsTelemetryOutcome

logger = logging.getLogger(__name__)

DEFAULT_DEDUPLICATION_CAPACITY = 100_000
_MAX_ERROR_MESSAGE_LENGTH = 500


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
        for name, value in self.headers:
            if name == KAFKA_CORRELATION_HEADER:
                try:
                    return value.decode("ascii")
                except UnicodeDecodeError:
                    return None
        return None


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

    async def publish(self, record: DeadLetterRecord) -> None:
        """Publish ``record`` and wait for the broker acknowledgement."""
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
        self.stats = GpsConsumerStats()

    async def process(self, message: GpsMessage) -> ConsumeResult:
        """Process one message; return only when it is safe to commit.

        The producer's correlation id (a Kafka header) is bound for the duration
        of the call, so every log line of this message carries it.
        """
        started = time.perf_counter()
        with correlation_scope(message.correlation_id):
            try:
                result = await self._process(message)
            except Exception:
                CONSUMER_MESSAGES.labels(self._consumer_name, "error").inc()
                raise
        CONSUMER_MESSAGES.labels(self._consumer_name, result.outcome.value).inc()
        CONSUMER_DURATION.labels(self._consumer_name).observe(time.perf_counter() - started)
        return result

    async def _process(self, message: GpsMessage) -> ConsumeResult:
        self.stats.received += 1

        event, error_type, error_message = self._deserialize(message)
        if event is None:
            await self._quarantine(
                message,
                error_type=error_type,
                error_message=error_message,
                event_id=None,
            )
            return ConsumeResult(GpsConsumeOutcome.QUARANTINED)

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
            except Exception as exc:  # explicit handler boundary: retry/quarantine
                last_error = exc
                self.stats.handler_failures += 1
                if isinstance(exc, GpsHandlerError):
                    self._record_telemetry_outcome(exc.telemetry_outcome)
                    if exc.failure_kind == "redis":
                        self.stats.redis_failures += 1
                    elif exc.failure_kind == "postgres":
                        self.stats.telemetry_failures += 1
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
        if error_type in {"invalid_json", "invalid_schema"}:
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
