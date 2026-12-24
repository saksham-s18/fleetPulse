"""Kafka publisher for validated GPS events.

This module owns every Kafka-specific concern — topic administration,
JSON serialisation, message keys and broker error translation — so the GPS
service only sees the :class:`~app.services.gps_publisher.GpsEventPublisher`
protocol.

Design notes:

- One producer is created per application instance (FastAPI lifespan) and
  shared by all requests; no producer is built per request.
- ``acks=all`` plus ``enable_idempotence=True`` make successful delivery
  durable on the (single) broker and prevent duplicates on retries.
- The message key is ``vehicle_id``: Kafka's default partitioner hashes the
  key, so all events for one vehicle land on the same partition and keep
  their relative order.
- Topics are created explicitly at startup (partition count and replication
  factor come from settings); broker auto-topic creation stays disabled.
  ``min.insync.replicas`` and ``retention.ms`` are explicit too, see
  :mod:`app.infrastructure.kafka_topics`.
- With ``acks=all`` a write is acknowledged only after ``min.insync.replicas``
  replicas have it. When fewer replicas are in sync the broker answers
  NOT_ENOUGH_REPLICAS, aiokafka retries, and the bounded wait in ``publish``
  turns it into a 503: an event is never reported as accepted unless it is
  durably replicated. A timed-out send may still be delivered later (the
  record stays in the producer buffer), which is safe because every consumer
  is idempotent on ``event_id`` - at-least-once, never exactly-once.
- Transport security (TLS, SASL) comes from one
  :class:`~app.infrastructure.kafka_security.KafkaSecurity` shared by the
  producer and the topic administration client.
"""

__all__ = ["KafkaGpsEventPublisher", "ensure_topic"]

import asyncio
import json
import logging
from datetime import UTC, datetime

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError

from app.core.context import KAFKA_CORRELATION_HEADER, get_correlation_id
from app.infrastructure.kafka_security import PLAINTEXT, KafkaSecurity
from app.infrastructure.kafka_topics import UNMANAGED, TopicPolicy, ensure_topic
from app.observability.tracing import (
    SpanKind,
    inject_trace_headers,
    kafka_attributes,
    start_span,
)
from app.schemas.gps import GpsEvent
from app.services.event_time import INGESTED_AT_HEADER, format_ingested_at
from app.services.gps_publisher import GpsPublishError

logger = logging.getLogger(__name__)


class KafkaGpsEventPublisher:
    """Publish GPS events to a Kafka topic using the shared protocol."""

    def __init__(
        self,
        *,
        bootstrap_servers: str,
        topic: str,
        partitions: int,
        replication_factor: int,
        delivery_timeout_seconds: float,
        security: KafkaSecurity | None = None,
        topic_policy: TopicPolicy | None = None,
    ) -> None:
        if not bootstrap_servers:
            raise ValueError("bootstrap_servers must not be empty")
        if not topic:
            raise ValueError("topic must not be empty")
        if partitions < 1:
            raise ValueError("partitions must be at least 1")
        if replication_factor < 1:
            raise ValueError("replication_factor must be at least 1")
        if delivery_timeout_seconds <= 0:
            raise ValueError("delivery_timeout_seconds must be positive")

        self._topic = topic
        self._partitions = partitions
        self._replication_factor = replication_factor
        self._bootstrap_servers = bootstrap_servers
        self._delivery_timeout_seconds = delivery_timeout_seconds
        self._security = security or PLAINTEXT
        self._topic_policy = topic_policy or UNMANAGED
        self._started = False
        self._closed = False
        self._producer = AIOKafkaProducer(
            bootstrap_servers=bootstrap_servers,
            client_id="fleetpulse-gps-producer",
            **self._security.client_kwargs(),
            acks="all",
            enable_idempotence=True,
            # Bounds a single broker request; the total acknowledgement wait
            # is capped separately in publish() because aiokafka retries
            # retriable errors indefinitely (it has no delivery timeout).
            request_timeout_ms=int(delivery_timeout_seconds * 1000),
        )

    @property
    def topic(self) -> str:
        """Name of the topic events are published to."""
        return self._topic

    async def start(self) -> None:
        """Create the topic if missing, then start the producer."""
        if self._started or self._closed:
            return
        await self._ensure_topic()
        try:
            await self._producer.start()
        except (TimeoutError, KafkaError, OSError) as exc:
            raise GpsPublishError("GPS producer failed to start") from exc
        self._started = True
        logger.info(
            "GPS producer started for topic %s (%s)", self._topic, self._security.describe()
        )

    async def publish(self, event: GpsEvent) -> None:
        """Serialise and deliver one event, waiting for broker acknowledgement."""
        if not self._started:
            raise GpsPublishError("GPS producer is not started")

        payload = self._serialize(event)
        key = str(event.vehicle_id).encode("utf-8")
        # The correlation id of the HTTP request travels with the message so the
        # consumers' log lines can be tied back to it. It is a header, never part
        # of the payload, so the event contract is unchanged.
        correlation_id = get_correlation_id()
        with start_span(
            f"send {self._topic}",
            kind=SpanKind.PRODUCER,
            attributes={
                **kafka_attributes(operation="send", topic=self._topic),
                "fleetpulse.event_id": str(event.event_id),
                "fleetpulse.vehicle_id": str(event.vehicle_id),
            },
        ) as span:
            headers = (
                [(KAFKA_CORRELATION_HEADER, correlation_id.encode("ascii"))]
                if correlation_id is not None
                else []
            )
            # Trusted ingestion time (see app.services.event_time): consumers
            # validate against min(this header, their own clock).
            headers.append((INGESTED_AT_HEADER, format_ingested_at(datetime.now(UTC))))
            # W3C trace context of this producer span: the consumers continue
            # the same trace (nothing is added while tracing is disabled).
            headers = inject_trace_headers(headers)
            extra: dict[str, list[tuple[str, bytes]]] = {"headers": headers} if headers else {}
            try:
                # aiokafka retries retriable errors forever, so cap the total
                # acknowledgement wait: a downed broker must yield 503, not hang.
                metadata = await asyncio.wait_for(
                    self._producer.send_and_wait(self._topic, value=payload, key=key, **extra),
                    timeout=self._delivery_timeout_seconds,
                )
            except (TimeoutError, KafkaError, OSError) as exc:
                # Server-side only: the exception chain keeps broker details for
                # logs while the API returns a generic 503 envelope.
                raise GpsPublishError(
                    f"Kafka delivery failed for GPS event {event.event_id}"
                ) from exc
            partition = getattr(metadata, "partition", None)
            offset = getattr(metadata, "offset", None)
            if isinstance(partition, int):
                span.set_attribute("messaging.destination.partition.id", str(partition))
            if isinstance(offset, int):
                span.set_attribute("messaging.kafka.offset", offset)

    async def is_reachable(self) -> bool:
        """Whether a broker answers a metadata request right now."""
        try:
            await self._producer.client.fetch_all_metadata()
        except (TimeoutError, KafkaError, OSError):
            return False
        return self._started

    async def close(self) -> None:
        """Stop the producer; safe to call more than once."""
        if self._closed:
            return
        self._closed = True
        self._started = False
        try:
            await self._producer.stop()
        except (TimeoutError, KafkaError, OSError):  # pragma: no cover - best effort
            logger.warning("GPS producer stopped with errors")

    @staticmethod
    def _serialize(event: GpsEvent) -> bytes:
        """Encode the event as compact JSON, preserving every contract field."""
        try:
            return json.dumps(
                event.model_dump(mode="json"),
                separators=(",", ":"),
            ).encode("utf-8")
        except (TypeError, ValueError) as exc:
            raise GpsPublishError(f"GPS event {event.event_id} could not be serialised") from exc

    async def _ensure_topic(self) -> None:
        """Create the GPS topic with the configured partitions explicitly.

        Broker auto-topic creation is disabled in Compose, so ingestion
        would otherwise fail on a fresh broker.
        """
        try:
            await ensure_topic(
                bootstrap_servers=self._bootstrap_servers,
                topic=self._topic,
                partitions=self._partitions,
                replication_factor=self._replication_factor,
                client_id="fleetpulse-gps-admin",
                security=self._security,
                policy=self._topic_policy,
            )
        except (TimeoutError, KafkaError, OSError) as exc:
            raise GpsPublishError("GPS topic could not be created or verified") from exc
