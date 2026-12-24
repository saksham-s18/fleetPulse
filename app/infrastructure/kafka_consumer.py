"""Kafka consumer and dead-letter transport for GPS events.

This module owns every Kafka-specific consumer concern: explicit topic
creation, polling, partition assignment logging, manual offset commits and
dead-letter publication. Event processing decisions live in
:mod:`app.services.gps_consumer`.

Offset semantics:

- ``enable_auto_commit=False``; the service is asked to process exactly one
  record and the commit happens only after it reports success, a duplicate or a
  durably quarantined (dead-lettered) message.
- Commits use ``record.offset + 1``, the next offset Kafka should deliver.
- A failed quarantine raises before the commit, so the message is redelivered:
  processing is at-least-once, never exactly-once.

Ordering: one record is processed at a time, so records from a partition can
never run concurrently. Because producers key messages by ``vehicle_id``, all
events of one vehicle share a partition and keep their order. Running several
worker instances rebalances whole partitions; concurrency across independent
partitions can be added later without changing the handler contract.
"""

import asyncio
import base64
import contextlib
import json
import logging
import time
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, OffsetAndMetadata, TopicPartition
from aiokafka.errors import CommitFailedError, IllegalStateError, KafkaError

from app.infrastructure.kafka import ensure_topic
from app.infrastructure.kafka_security import PLAINTEXT, KafkaSecurity
from app.infrastructure.kafka_topics import UNMANAGED, TopicPolicy
from app.observability.metrics import CONSUMER_LAG, DLQ_REGISTRY_DEGRADED, KAFKA_CONNECTED
from app.observability.tracing import (
    SpanKind,
    inject_trace_headers,
    kafka_attributes,
    start_span,
)
from app.services.dlq_registry import DlqRegistrar
from app.services.gps_consumer import (
    DeadLetterPublishError,
    DeadLetterReceipt,
    DeadLetterRecord,
    GpsConsumeOutcome,
    GpsConsumerError,
    GpsConsumerService,
    GpsMessage,
)

logger = logging.getLogger(__name__)

DEFAULT_CLIENT_ID = "fleetpulse-gps-consumer"
DEFAULT_LAG_INTERVAL_SECONDS = 10.0
DEFAULT_CONNECTIVITY_INTERVAL_SECONDS = 15.0
CONNECTIVITY_TIMEOUT_SECONDS = 5.0


class KafkaGpsConsumer:
    """Fetch GPS records sequentially and commit offsets after safe handling."""

    def __init__(
        self,
        *,
        bootstrap_servers: str,
        topic: str,
        group_id: str,
        partitions: int,
        replication_factor: int,
        poll_timeout_seconds: float,
        service: GpsConsumerService,
        client_id: str = DEFAULT_CLIENT_ID,
        consumer_name: str = "gps",
        lag_interval_seconds: float = DEFAULT_LAG_INTERVAL_SECONDS,
        connectivity_interval_seconds: float = DEFAULT_CONNECTIVITY_INTERVAL_SECONDS,
        security: KafkaSecurity | None = None,
        topic_policy: TopicPolicy | None = None,
    ) -> None:
        if not bootstrap_servers:
            raise ValueError("bootstrap_servers must not be empty")
        if not topic:
            raise ValueError("topic must not be empty")
        if not group_id:
            raise ValueError("group_id must not be empty")
        if not client_id:
            raise ValueError("client_id must not be empty")
        if partitions < 1:
            raise ValueError("partitions must be at least 1")
        if replication_factor < 1:
            raise ValueError("replication_factor must be at least 1")
        if poll_timeout_seconds <= 0:
            raise ValueError("poll_timeout_seconds must be positive")

        self._bootstrap_servers = bootstrap_servers
        self._topic = topic
        self._group_id = group_id
        self._partitions = partitions
        self._replication_factor = replication_factor
        self._poll_timeout_ms = max(1, int(poll_timeout_seconds * 1000))
        self._service = service
        self._consumer_name = consumer_name
        self._lag_interval = lag_interval_seconds
        self._lag_checked_at: float | None = None
        self._connectivity_interval = connectivity_interval_seconds
        self._connectivity_checked_at: float | None = None
        self._connected = True
        self._started = False
        self._closed = False
        self._consumer_started = False
        self._assignment: frozenset[TopicPartition] = frozenset()
        self._security = security or PLAINTEXT
        self._topic_policy = topic_policy or UNMANAGED
        self._consumer = AIOKafkaConsumer(
            topic,
            bootstrap_servers=bootstrap_servers,
            **self._security.client_kwargs(),
            client_id=client_id,
            group_id=group_id,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            # One record per partition per fetch keeps processing sequential.
            max_poll_records=1,
        )

    @property
    def topic(self) -> str:
        """Name of the consumed topic."""
        return self._topic

    @property
    def group_id(self) -> str:
        """Consumer group used for partition assignment and offsets."""
        return self._group_id

    async def start(self) -> None:
        """Create the GPS topic if needed, then join the consumer group."""
        if self._started or self._closed:
            return
        try:
            await ensure_topic(
                bootstrap_servers=self._bootstrap_servers,
                topic=self._topic,
                partitions=self._partitions,
                replication_factor=self._replication_factor,
                security=self._security,
                policy=self._topic_policy,
            )
        except (TimeoutError, KafkaError, OSError) as exc:
            raise GpsConsumerError("GPS topic could not be created or verified") from exc

        try:
            await self._consumer.start()
        except (TimeoutError, KafkaError, OSError) as exc:
            raise GpsConsumerError("Kafka GPS consumer failed to start") from exc
        self._consumer_started = True
        self._started = True
        logger.info(
            "GPS consumer started: topic=%s group=%s partitions=%d",
            self._topic,
            self._group_id,
            self._partitions,
        )

    async def run(
        self,
        stop_event: asyncio.Event,
        *,
        on_health: Callable[[bool], None] = lambda _healthy: None,
    ) -> None:
        """Poll and process messages until ``stop_event`` is set.

        ``on_health`` is called once per poll with whether Kafka is reachable:
        it is both the loop's heartbeat and the worker's readiness. The client
        reconnects by itself, so an unreachable broker never ends the loop.

        The record in flight (if any) is always finished and committed before
        the loop exits; no new fetch is started after shutdown is requested.
        """
        if not self._started:
            raise GpsConsumerError("GPS consumer is not started")

        while not stop_event.is_set():
            try:
                batches = await self._consumer.getmany(
                    timeout_ms=self._poll_timeout_ms,
                    max_records=1,
                )
            except (TimeoutError, KafkaError, OSError) as exc:
                raise GpsConsumerError("Kafka GPS consumer fetch failed") from exc

            await self._check_connectivity()
            on_health(self._connected)
            await self._log_assignment()
            await self._update_lag()

            for topic_partition, records in batches.items():
                for record in records:
                    await self._process_record(topic_partition, record)
                    if stop_event.is_set():
                        break
                if stop_event.is_set():
                    break

        logger.info("GPS consumer stopped fetching topic %s", self._topic)

    async def _process_record(self, topic_partition: TopicPartition, record: Any) -> None:
        """Process one record and commit only when the service says it is safe."""
        message = GpsMessage(
            topic=record.topic,
            partition=record.partition,
            offset=record.offset,
            timestamp_ms=record.timestamp,
            key=record.key,
            value=record.value,
            headers=tuple(
                (str(name), bytes(value))
                for name, value in (getattr(record, "headers", None) or ())
            ),
        )
        result = await self._service.process(message)
        await self._commit(topic_partition, record.offset + 1)
        logger.debug(
            "Committed %s[%d]@%d after %s",
            record.topic,
            record.partition,
            record.offset,
            result.outcome,
        )
        if result.outcome is GpsConsumeOutcome.QUARANTINED:
            logger.warning(
                "Offset %s[%d]@%d advanced after dead-letter acknowledgement",
                record.topic,
                record.partition,
                record.offset,
            )

    async def _commit(self, topic_partition: TopicPartition, next_offset: int) -> None:
        """Commit the next offset; a rebalance failure is left to redelivery."""
        try:
            await self._consumer.commit({topic_partition: OffsetAndMetadata(next_offset, "")})
        except CommitFailedError:
            # The group rebalanced after processing. The record is redelivered
            # and reprocessed; PostgreSQL (event_id) and the Redis
            # compare-and-set make that harmless.
            logger.warning(
                "Offset commit rejected for %s; the record may be redelivered",
                topic_partition,
            )
        except IllegalStateError:
            # The partition was revoked by a rebalance while the record was
            # being processed (aiokafka refuses to commit an unassigned
            # partition). Same outcome as a rejected commit: the new owner
            # redelivers the record and the idempotent handlers absorb it.
            # Treating it as fatal made every scale-out restart the worker.
            if topic_partition in self._consumer.assignment():
                raise GpsConsumerError(
                    f"Kafka offset commit failed for {topic_partition}"
                ) from None
            logger.warning(
                "Partition %s was revoked before its offset could be committed; "
                "the record may be redelivered to the new owner",
                topic_partition,
            )
        except (TimeoutError, KafkaError, OSError) as exc:
            raise GpsConsumerError(f"Kafka offset commit failed for {topic_partition}") from exc

    async def _log_assignment(self) -> None:
        """Log partition changes once per assignment, not once per poll."""
        try:
            assignment = frozenset(self._consumer.assignment())
        except (TimeoutError, KafkaError, OSError):  # pragma: no cover - best effort
            return
        if assignment == self._assignment:
            return
        for revoked in self._assignment - assignment:
            self._forget_lag(revoked)
        self._assignment = assignment
        if assignment:
            rendered = ", ".join(
                f"{partition.topic}[{partition.partition}]" for partition in sorted(assignment)
            )
            logger.info("GPS consumer assigned partitions: %s", rendered)
        else:
            logger.info("GPS consumer has no partitions assigned yet")

    async def _check_connectivity(self) -> None:
        """Ask the cluster for its metadata now and then.

        An unreachable cluster looks exactly like an idle topic to ``getmany``
        (it returns nothing while the client reconnects), so it is asked.
        """
        now = time.monotonic()
        checked_at = self._connectivity_checked_at
        if checked_at is not None and now - checked_at < self._connectivity_interval:
            return
        self._connectivity_checked_at = now
        try:
            await asyncio.wait_for(self._consumer.topics(), CONNECTIVITY_TIMEOUT_SECONDS)
            connected = True
        except (TimeoutError, KafkaError, OSError) as exc:
            connected = False
            if self._connected:
                logger.warning("Kafka is unreachable (%s); reconnecting", type(exc).__name__)
        if connected and not self._connected:
            logger.info("Kafka is reachable again")
        self._connected = connected
        KAFKA_CONNECTED.labels(self._consumer_name).set(1 if connected else 0)

    async def _update_lag(self) -> None:
        """Publish ``high-water mark - position`` per assigned partition.

        Both values come from the client's cached fetch state, so this makes no
        extra broker round trip in the steady state; it is throttled anyway.
        """
        now = time.monotonic()
        if self._lag_checked_at is not None and now - self._lag_checked_at < self._lag_interval:
            return
        self._lag_checked_at = now
        for topic_partition in self._assignment:
            try:
                highwater = self._consumer.highwater(topic_partition)
                if highwater is None:
                    continue
                position = await self._consumer.position(topic_partition)
            except (TimeoutError, KafkaError, OSError):  # pragma: no cover - best effort
                continue
            CONSUMER_LAG.labels(
                self._consumer_name, topic_partition.topic, str(topic_partition.partition)
            ).set(max(0, highwater - position))

    def _forget_lag(self, topic_partition: TopicPartition) -> None:
        """Drop the gauge of a partition this consumer no longer owns."""
        with contextlib.suppress(KeyError):  # never published
            CONSUMER_LAG.remove(
                self._consumer_name, topic_partition.topic, str(topic_partition.partition)
            )

    async def stop(self) -> None:
        """Close the consumer; safe to call more than once."""
        if self._closed:
            return
        self._closed = True
        self._started = False
        for topic_partition in self._assignment:
            self._forget_lag(topic_partition)
        self._assignment = frozenset()
        if not self._consumer_started:
            return
        self._consumer_started = False
        try:
            await self._consumer.stop()
        except (TimeoutError, KafkaError, OSError):  # pragma: no cover - best effort
            logger.warning("GPS consumer stopped with errors")


class KafkaDeadLetterPublisher:
    """Publish quarantine records to an explicitly created dead-letter topic.

    The original Kafka key is preserved so per-vehicle ordering also holds in
    the DLQ. The envelope keeps the original topic/partition/offset/timestamp,
    the raw payload (UTF-8 when possible, base64 otherwise) and the error.
    """

    def __init__(
        self,
        *,
        bootstrap_servers: str,
        topic: str,
        partitions: int,
        replication_factor: int,
        delivery_timeout_seconds: float,
        registry: DlqRegistrar | None = None,
        consumer_name: str = "gps",
        consumer_group: str | None = None,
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
        if registry is not None and (not consumer_name or not consumer_group):
            raise ValueError("a registry requires a consumer name and group")

        self._bootstrap_servers = bootstrap_servers
        self._topic = topic
        self._partitions = partitions
        self._replication_factor = replication_factor
        self._delivery_timeout_seconds = delivery_timeout_seconds
        self._registry = registry
        self._consumer_name = consumer_name
        self._consumer_group = consumer_group
        self._started = False
        self._closed = False
        self._producer_started = False
        self._security = security or PLAINTEXT
        self._topic_policy = topic_policy or UNMANAGED
        self._producer = AIOKafkaProducer(
            bootstrap_servers=bootstrap_servers,
            client_id="fleetpulse-gps-dlq-producer",
            **self._security.client_kwargs(),
            acks="all",
            enable_idempotence=True,
            request_timeout_ms=int(delivery_timeout_seconds * 1000),
        )

    @property
    def topic(self) -> str:
        """Name of the dead-letter topic."""
        return self._topic

    async def start(self) -> None:
        """Create the DLQ topic if needed and start the producer."""
        if self._started or self._closed:
            return
        try:
            await ensure_topic(
                bootstrap_servers=self._bootstrap_servers,
                topic=self._topic,
                partitions=self._partitions,
                replication_factor=self._replication_factor,
                security=self._security,
                policy=self._topic_policy,
            )
        except (TimeoutError, KafkaError, OSError) as exc:
            raise DeadLetterPublishError(
                "dead-letter topic could not be created or verified"
            ) from exc

        try:
            await self._producer.start()
        except (TimeoutError, KafkaError, OSError) as exc:
            raise DeadLetterPublishError("dead-letter producer failed to start") from exc
        self._producer_started = True
        self._started = True
        logger.info("Dead-letter publisher started for topic %s", self._topic)

    async def publish(self, record: DeadLetterRecord) -> DeadLetterReceipt | None:
        """Publish one quarantine envelope and wait for broker acknowledgement.

        When a registry is configured it is written first and updated with the
        acknowledged DLQ coordinates afterwards. The registry is an inspection
        aid, not the durability boundary: if PostgreSQL is unavailable (often
        the very failure that produced this record) the envelope is still
        published and acknowledged so the consumer is not wedged. The failed
        registry write is counted and logged, and the Kafka envelope remains
        the durable copy.
        """
        if not self._started:
            raise DeadLetterPublishError("dead-letter publisher is not started")

        message_id = None
        if self._registry is not None:
            assert self._consumer_group is not None  # validated in __init__
            try:
                message_id = await self._registry.record_pending(
                    record,
                    consumer=self._consumer_name,
                    consumer_group=self._consumer_group,
                )
            except Exception as exc:
                DLQ_REGISTRY_DEGRADED.labels(self._consumer_name, "pending").inc()
                logger.warning(
                    "DLQ registry unavailable (%s) before publication for %s[%d]@%d; "
                    "publishing the envelope without registry metadata",
                    type(exc).__name__,
                    record.topic,
                    record.partition,
                    record.offset,
                )

        envelope = self._envelope(
            record,
            message_id=message_id,
            consumer=self._consumer_name,
            consumer_group=self._consumer_group,
        )
        try:
            with start_span(
                f"send {self._topic}",
                kind=SpanKind.PRODUCER,
                attributes={
                    **kafka_attributes(operation="send", topic=self._topic),
                    "fleetpulse.dlq.message_id": str(message_id) if message_id else None,
                    "fleetpulse.event_id": str(record.event_id) if record.event_id else None,
                    "fleetpulse.dlq.error_type": record.error_type[:64],
                },
            ):
                # Trace headers only while tracing is active (empty otherwise).
                headers = inject_trace_headers()
                extra: dict[str, Any] = {"headers": headers} if headers else {}
                # aiokafka retries retriable errors indefinitely; cap the total wait.
                metadata = await asyncio.wait_for(
                    self._producer.send_and_wait(
                        self._topic,
                        value=envelope,
                        key=record.key,
                        **extra,
                    ),
                    timeout=self._delivery_timeout_seconds,
                )
        except (TimeoutError, KafkaError, OSError) as exc:
            if self._registry is not None and message_id is not None:
                try:
                    await self._registry.record_failure(message_id)
                except Exception:
                    DLQ_REGISTRY_DEGRADED.labels(self._consumer_name, "failure").inc()
                    logger.warning("Could not update DLQ registry after a failed publication")
            raise DeadLetterPublishError(
                f"dead-letter publication failed for "
                f"{record.topic}[{record.partition}]@{record.offset}"
            ) from exc

        receipt = _receipt(metadata, self._topic)
        if self._registry is not None and message_id is not None:
            try:
                await self._registry.record_published(message_id, receipt)
            except Exception as exc:
                DLQ_REGISTRY_DEGRADED.labels(self._consumer_name, "coordinates").inc()
                logger.warning(
                    "DLQ envelope published but registry coordinates could not be "
                    "stored for message %s (%s)",
                    message_id,
                    type(exc).__name__,
                )
        return receipt

    async def close(self) -> None:
        """Stop the producer; safe to call more than once."""
        if self._closed:
            return
        self._closed = True
        self._started = False
        if not self._producer_started:
            return
        self._producer_started = False
        try:
            await self._producer.stop()
        except (TimeoutError, KafkaError, OSError):  # pragma: no cover - best effort
            logger.warning("Dead-letter producer stopped with errors")

    @staticmethod
    def _envelope(
        record: DeadLetterRecord,
        *,
        message_id: object | None = None,
        consumer: str | None = None,
        consumer_group: str | None = None,
    ) -> bytes:
        """Serialise one quarantine envelope.

        ``dlq_message_id``, ``consumer``, ``consumer_group`` and the replay
        lineage/trace fields are additive: older envelopes simply do not have
        them, and all original
        payload/coordinate fields are unchanged. The registry id is *not* the
        event id — distinct Kafka records may legitimately carry the same
        event id.
        """
        payload, payload_encoding = _encode_bytes(record.payload)
        original_key, original_key_encoding = _encode_bytes(record.key)
        envelope = {
            "dlq_message_id": str(message_id) if message_id is not None else None,
            "consumer": consumer,
            "consumer_group": consumer_group,
            "original_topic": record.topic,
            "original_partition": record.partition,
            "original_offset": record.offset,
            "original_timestamp_ms": record.timestamp_ms,
            "original_key": original_key,
            "original_key_encoding": original_key_encoding,
            "event_id": str(record.event_id) if record.event_id is not None else None,
            "attempts": max(1, record.attempts),
            "replay_of_message_id": (
                str(record.replay_of_message_id) if record.replay_of_message_id else None
            ),
            "replay_id": str(record.replay_id) if record.replay_id else None,
            "trace_parent": record.trace_parent,
            "original_ingested_at": (
                record.ingested_at.isoformat() if record.ingested_at is not None else None
            ),
            "payload": payload,
            "payload_encoding": payload_encoding,
            "error": {
                "type": record.error_type,
                "message": record.error_message,
            },
            "quarantined_at": datetime.now(UTC).isoformat(),
        }
        return json.dumps(envelope, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def _receipt(metadata: object | None, topic: str) -> DeadLetterReceipt | None:
    """Build a receipt from aiokafka metadata, tolerating test doubles."""
    partition = getattr(metadata, "partition", None)
    offset = getattr(metadata, "offset", None)
    timestamp = getattr(metadata, "timestamp", None)
    if not isinstance(partition, int) or not isinstance(offset, int):
        # A fake producer returns ``None``; the registry then keeps the row
        # without invented DLQ coordinates.
        return None
    return DeadLetterReceipt(
        topic=topic,
        partition=partition,
        offset=offset,
        timestamp_ms=timestamp if isinstance(timestamp, int) else None,
    )


def _encode_bytes(value: bytes | None) -> tuple[str | None, str | None]:
    """Encode a raw Kafka byte string for a JSON envelope."""
    if value is None:
        return None, None
    try:
        return value.decode("utf-8"), "utf-8"
    except UnicodeDecodeError:
        return base64.b64encode(value).decode("ascii"), "base64"
