"""Kafka transport for controlled DLQ replay.

Replay has two broker-side jobs:

- re-publish the *original* payload to the *original* topic with the
  ``vehicle_id`` key, so the normal consumer pipeline (and its idempotency)
  handles it exactly like a fresh event;
- read one DLQ envelope by its partition/offset when the registry could not
  store a payload inline (large payloads) or after an inline copy expired.

The reader creates a consumer with **no group id** and manually assigns one
partition. It therefore never joins a consumer group, never rebalances and
never commits an offset: inspection cannot move the DLQ group's position.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import json
import logging
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.errors import KafkaError

from app.core.context import (
    KAFKA_CORRELATION_HEADER,
    KAFKA_DLQ_MESSAGE_ID_HEADER,
    KAFKA_DLQ_REPLAY_ID_HEADER,
)
from app.infrastructure.kafka_security import PLAINTEXT, KafkaSecurity
from app.observability.tracing import (
    SpanKind,
    inject_trace_headers,
    kafka_attributes,
    start_span,
)
from app.services.event_time import INGESTED_AT_HEADER, format_ingested_at

logger = logging.getLogger(__name__)


class DlqReplayPublishError(Exception):
    """The original event could not be re-published (safe for logs)."""


class DlqPayloadUnavailableError(Exception):
    """The payload is neither inline nor readable from the DLQ any more.

    This is a *permanent* condition: the record fell out of broker retention,
    the coordinates point past the end of the partition, or the envelope is
    malformed. Retrying cannot help.
    """


class DlqPayloadFetchError(Exception):
    """The DLQ record could not be read *right now* (broker unreachable, timeout).

    Deliberately not a subclass of :class:`DlqPayloadUnavailableError`: a
    transient broker problem must never be classified as a permanently lost
    payload, otherwise one network blip would fail a replay for good.
    """


@dataclass(frozen=True, slots=True)
class ReplayReceipt:
    topic: str
    partition: int
    offset: int
    timestamp_ms: int | None = None


class KafkaDlqReplayPublisher:
    """Small, dedicated producer for re-publishing quarantined events."""

    def __init__(
        self,
        *,
        bootstrap_servers: str,
        delivery_timeout_seconds: float,
        security: KafkaSecurity | None = None,
    ) -> None:
        if not bootstrap_servers:
            raise ValueError("bootstrap_servers must not be empty")
        if delivery_timeout_seconds <= 0:
            raise ValueError("delivery_timeout_seconds must be positive")
        self._bootstrap_servers = bootstrap_servers
        self._delivery_timeout_seconds = delivery_timeout_seconds
        self._started = False
        self._closed = False
        self._security = security or PLAINTEXT
        self._producer = AIOKafkaProducer(
            bootstrap_servers=bootstrap_servers,
            client_id="fleetpulse-dlq-replay-producer",
            **self._security.client_kwargs(),
            acks="all",
            enable_idempotence=True,
            request_timeout_ms=int(delivery_timeout_seconds * 1000),
        )

    async def start(self) -> None:
        if self._started or self._closed:
            return
        try:
            await self._producer.start()
        except (TimeoutError, KafkaError, OSError) as exc:
            raise DlqReplayPublishError("DLQ replay producer failed to start") from exc
        self._started = True
        logger.info("DLQ replay producer started")

    async def publish(
        self,
        *,
        topic: str,
        key: bytes,
        payload: bytes,
        correlation_id: str | None,
        dlq_message_id: UUID | None = None,
        replay_id: UUID | None = None,
        ingested_at: datetime | None = None,
    ) -> ReplayReceipt:
        """Publish one unmodified payload and wait for the broker ack.

        The payload bytes and key are exactly the original ones. Headers carry
        only metadata: the correlation id, the replay lineage (so a consumer
        that quarantines the record again can link the new DLQ row to this
        replay) and the W3C trace context of the publishing span.
        """
        if not self._started:
            raise DlqReplayPublishError("DLQ replay producer is not started")
        headers: list[tuple[str, bytes]] = []
        if correlation_id is not None:
            headers.append((KAFKA_CORRELATION_HEADER, correlation_id.encode("ascii")))
        if dlq_message_id is not None:
            headers.append((KAFKA_DLQ_MESSAGE_ID_HEADER, str(dlq_message_id).encode("ascii")))
        if replay_id is not None:
            headers.append((KAFKA_DLQ_REPLAY_ID_HEADER, str(replay_id).encode("ascii")))
        if ingested_at is not None:
            # The original trusted receive time travels with the replay, so the
            # consumer validates event time exactly as it did the first time.
            headers.append((INGESTED_AT_HEADER, format_ingested_at(ingested_at)))
        with start_span(
            f"send {topic}",
            kind=SpanKind.PRODUCER,
            attributes={
                **kafka_attributes(operation="send", topic=topic),
                "fleetpulse.dlq.message_id": str(dlq_message_id) if dlq_message_id else None,
                "fleetpulse.dlq.replay_id": str(replay_id) if replay_id else None,
            },
        ) as span:
            headers = inject_trace_headers(headers)
            try:
                metadata = await asyncio.wait_for(
                    self._producer.send_and_wait(
                        topic,
                        value=payload,
                        key=key,
                        headers=headers or None,
                    ),
                    timeout=self._delivery_timeout_seconds,
                )
            except (TimeoutError, KafkaError, OSError) as exc:
                raise DlqReplayPublishError("Kafka did not acknowledge the replayed event") from exc
            partition = getattr(metadata, "partition", None)
            if isinstance(partition, int):
                span.set_attribute("messaging.destination.partition.id", str(partition))
            offset = getattr(metadata, "offset", None)
            if isinstance(offset, int):
                span.set_attribute("messaging.kafka.offset", offset)
        return ReplayReceipt(
            topic=topic,
            partition=getattr(metadata, "partition", 0),
            offset=getattr(metadata, "offset", 0),
            timestamp_ms=getattr(metadata, "timestamp", None),
        )

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._started = False
        try:
            await self._producer.stop()
        except (TimeoutError, KafkaError, OSError):  # pragma: no cover - best effort
            logger.warning("DLQ replay producer stopped with errors")


class KafkaDlqPayloadReader:
    """Read one DLQ envelope without joining or committing to a group."""

    def __init__(
        self,
        *,
        bootstrap_servers: str,
        timeout_seconds: float,
        security: KafkaSecurity | None = None,
    ) -> None:
        if not bootstrap_servers:
            raise ValueError("bootstrap_servers must not be empty")
        if timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be positive")
        self._bootstrap_servers = bootstrap_servers
        self._timeout_ms = max(1, int(timeout_seconds * 1000))
        self._security = security or PLAINTEXT

    async def fetch(self, *, topic: str, partition: int, offset: int) -> bytes:
        """Return the raw DLQ envelope at exactly ``offset``.

        The partition's log-start and log-end offsets are checked first, so a
        record that fell out of retention (``offset < log start``) or never
        existed (``offset >= log end``) raises
        :class:`DlqPayloadUnavailableError` - a permanent condition. A broker
        that cannot be reached, or does not answer within the timeout, raises
        :class:`DlqPayloadFetchError` instead so callers can retry.

        The consumer has no group id: it never joins a group, never rebalances
        and never commits, so inspection cannot move any consumer position.
        """
        if partition < 0 or offset < 0:
            raise DlqPayloadUnavailableError("the DLQ coordinates are invalid")
        topic_partition = TopicPartition(topic, partition)
        consumer = AIOKafkaConsumer(
            bootstrap_servers=self._bootstrap_servers,
            client_id="fleetpulse-dlq-inspector",
            **self._security.client_kwargs(),
            group_id=None,
            enable_auto_commit=False,
            # Never silently jump to another record: an out-of-range seek is
            # detected explicitly below rather than "reset" to a neighbour.
            auto_offset_reset="none",
            request_timeout_ms=max(self._timeout_ms, 1_000),
        )
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self._timeout_ms / 1000
        try:
            await asyncio.wait_for(consumer.start(), timeout=self._timeout_ms / 1000)
            consumer.assign([topic_partition])
            beginning = (await consumer.beginning_offsets([topic_partition]))[topic_partition]
            end = (await consumer.end_offsets([topic_partition]))[topic_partition]
            if offset < beginning or offset >= end:
                raise DlqPayloadUnavailableError(
                    "the DLQ record is no longer available (retention or compaction)"
                )
            consumer.seek(topic_partition, offset)
            record: Any = None
            while record is None:
                remaining_ms = int((deadline - loop.time()) * 1000)
                if remaining_ms <= 0:
                    raise DlqPayloadFetchError("timed out reading the DLQ record")
                batches = await consumer.getmany(
                    topic_partition, timeout_ms=remaining_ms, max_records=1
                )
                for records in batches.values():
                    if records:
                        record = records[0]
        except DlqPayloadUnavailableError:
            raise
        except (TimeoutError, KafkaError, OSError) as exc:
            raise DlqPayloadFetchError("the DLQ record could not be read right now") from exc
        finally:
            with contextlib.suppress(TimeoutError, KafkaError, OSError):
                await consumer.stop()
        if record.offset != offset or record.value is None:
            # A compacted partition can skip offsets; the first record returned
            # is then a different message, which must never be replayed.
            raise DlqPayloadUnavailableError(
                "the DLQ record is no longer available (retention or compaction)"
            )
        return bytes(record.value)


def decode_dlq_payload(envelope: bytes) -> bytes:
    """Extract the original bytes from a DLQ JSON envelope."""
    try:
        document = json.loads(envelope)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise DlqPayloadUnavailableError("the DLQ envelope is not valid JSON") from exc
    if not isinstance(document, dict):
        raise DlqPayloadUnavailableError("the DLQ envelope is not an object")
    payload = document.get("payload")
    encoding = document.get("payload_encoding")
    if payload is None:
        return b""
    if not isinstance(payload, str) or encoding not in {"utf-8", "base64"}:
        raise DlqPayloadUnavailableError("the DLQ envelope payload is malformed")
    if encoding == "utf-8":
        return payload.encode("utf-8")
    try:
        return base64.b64decode(payload, validate=True)
    except ValueError as exc:
        raise DlqPayloadUnavailableError("the DLQ payload is not valid base64") from exc
