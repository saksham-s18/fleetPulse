"""DLQ quarantine and controlled replay against the real Kafka broker.

Unlike ``test_dlq_registry_replay`` (fake producers), every record here goes
through the broker on isolated, per-test topics and consumer groups:

- the payload reader fetches an exact DLQ record by its coordinates and tells
  a missing record (permanent) from an unreachable broker (transient);
- failure injection: a consumer whose handler fails quarantines an event; a
  controlled replay re-publishes the *original* bytes with the vehicle key; the
  still-failing consumer quarantines the replay again, which the replay worker
  detects through the lineage headers; once the handler recovers, a second
  replay is processed by the normal pipeline with the same event id.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

import pytest
import pytest_asyncio
from sqlalchemy import delete, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import get_settings
from app.infrastructure.kafka_consumer import KafkaDeadLetterPublisher, KafkaGpsConsumer
from app.infrastructure.kafka_dlq import (
    DlqPayloadFetchError,
    DlqPayloadUnavailableError,
    KafkaDlqPayloadReader,
    KafkaDlqReplayPublisher,
    decode_dlq_payload,
)
from app.models import DlqMessage, DlqReplay
from app.models.enums import DlqMessageStatus, DlqReplayStatus
from app.schemas.dlq import DlqReplayCreate, DlqReplayRead
from app.schemas.gps import GpsEvent
from app.services.dlq_inspection import DlqInspectionService
from app.services.dlq_registry import DlqMessageRegistry
from app.services.dlq_replay import DlqReplayService
from app.services.dlq_replay_runner import DlqReplayRunner
from app.services.gps_consumer import (
    DeadLetterRecord,
    GpsConsumerService,
    GpsHandlerOutcome,
    GpsHandlerResult,
    NoopEventDeduplicator,
)
from tests.integration.kafka_support import publish_events, unique, wait_until

pytestmark = [pytest.mark.kafka, pytest.mark.asyncio]


def _bootstrap() -> str:
    return get_settings().kafka_bootstrap_servers


def _event() -> GpsEvent:
    return GpsEvent(
        event_id=uuid4(),
        vehicle_id=uuid4(),
        latitude=52.52,
        longitude=13.405,
        speed_kmph=42.0,
        recorded_at=datetime(2026, 12, 13, 8, 0, tzinfo=UTC),
    )


def _dead_letters(
    factory: async_sessionmaker[AsyncSession],
    *,
    dlq_topic: str,
    group: str,
    max_payload_bytes: int = 1,
) -> KafkaDeadLetterPublisher:
    # max_payload_bytes=1: no inline copy, so a replay must read the broker.
    return KafkaDeadLetterPublisher(
        bootstrap_servers=_bootstrap(),
        topic=dlq_topic,
        partitions=1,
        replication_factor=1,
        delivery_timeout_seconds=15,
        registry=DlqMessageRegistry(factory, max_payload_bytes=max_payload_bytes),
        consumer_name="gps",
        consumer_group=group,
    )


@dataclass
class ToggleHandler:
    """Fails while ``failing``; records every event it handles successfully."""

    failing: bool = True
    handled: list[GpsEvent] = field(default_factory=list)
    attempts: int = 0

    async def handle(self, event: GpsEvent) -> GpsHandlerResult:
        self.attempts += 1
        if self.failing:
            raise RuntimeError("injected handler failure")
        self.handled.append(event)
        return GpsHandlerResult(outcome=GpsHandlerOutcome.APPLIED)


@dataclass
class HandledVerifier:
    """Downstream evidence: the recovered handler saw the replayed event id."""

    handler: ToggleHandler

    def supports(self, message: DlqMessage) -> bool:
        return message.event_id is not None

    async def is_complete(self, session: AsyncSession, message: DlqMessage) -> bool:
        del session
        return any(event.event_id == message.event_id for event in self.handler.handled)


@pytest_asyncio.fixture
async def isolation(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> AsyncIterator[tuple[str, str, str]]:
    topic, dlq_topic, group = unique("gps.dlqtest"), unique("gps.dlqtest.dlq"), unique("dlq-kafka")
    try:
        yield topic, dlq_topic, group
    finally:
        async with db_session_factory() as session:
            await session.execute(delete(DlqMessage).where(DlqMessage.consumer_group == group))
            await session.commit()


async def _messages(factory: async_sessionmaker[AsyncSession], group: str) -> list[DlqMessage]:
    async with factory() as session:
        rows = await session.execute(
            select(DlqMessage)
            .where(DlqMessage.consumer_group == group)
            .order_by(DlqMessage.quarantined_at, DlqMessage.original_offset)
        )
        return list(rows.scalars())


# ----------------------------------------------------------------------
# Payload reader
# ----------------------------------------------------------------------
async def test_payload_reader_fetches_exact_records_and_classifies_failures(
    db_session_factory: async_sessionmaker[AsyncSession],
    isolation: tuple[str, str, str],
) -> None:
    _topic, dlq_topic, group = isolation
    publisher = _dead_letters(db_session_factory, dlq_topic=dlq_topic, group=group)
    await publisher.start()
    payloads = [json.dumps({"n": index}).encode() for index in range(3)]
    receipts = []
    try:
        for index, payload in enumerate(payloads):
            receipts.append(
                await publisher.publish(
                    DeadLetterRecord(
                        topic="gps.events",
                        partition=0,
                        offset=10_000 + index,
                        timestamp_ms=None,
                        key=b"k",
                        payload=payload,
                        error_type="invalid_schema",
                        error_message="seeded",
                    )
                )
            )
    finally:
        await publisher.close()
    assert [receipt.offset for receipt in receipts if receipt] == [0, 1, 2]

    reader = KafkaDlqPayloadReader(bootstrap_servers=_bootstrap(), timeout_seconds=15)
    # Out of order on purpose: each fetch seeks to its exact offset.
    for index in (2, 0, 1):
        envelope = await reader.fetch(topic=dlq_topic, partition=0, offset=index)
        assert decode_dlq_payload(envelope) == payloads[index]

    with pytest.raises(DlqPayloadUnavailableError):
        await reader.fetch(topic=dlq_topic, partition=0, offset=3)
    with pytest.raises(DlqPayloadUnavailableError):
        await reader.fetch(topic=dlq_topic, partition=0, offset=-1)

    unreachable = KafkaDlqPayloadReader(bootstrap_servers="127.0.0.1:1", timeout_seconds=2)
    with pytest.raises(DlqPayloadFetchError):
        await unreachable.fetch(topic=dlq_topic, partition=0, offset=0)
    # Transient: it must not be mistaken for a permanently lost payload.
    assert not issubclass(DlqPayloadFetchError, DlqPayloadUnavailableError)


# ----------------------------------------------------------------------
# Failure injection -> quarantine -> replay -> re-quarantine -> recovery
# ----------------------------------------------------------------------
async def test_failure_quarantine_replay_requarantine_and_recovery(
    db_session_factory: async_sessionmaker[AsyncSession],
    isolation: tuple[str, str, str],
) -> None:
    topic, dlq_topic, group = isolation
    handler = ToggleHandler()
    dead_letters = _dead_letters(db_session_factory, dlq_topic=dlq_topic, group=group)
    service = GpsConsumerService(
        handler=handler,
        dead_letter_publisher=dead_letters,
        deduplicator=NoopEventDeduplicator(),
        max_attempts=2,
        retry_delay_seconds=0.0,
        consumer_group=group,
    )
    consumer = KafkaGpsConsumer(
        bootstrap_servers=_bootstrap(),
        topic=topic,
        group_id=group,
        partitions=1,
        replication_factor=1,
        poll_timeout_seconds=0.2,
        service=service,
    )
    reader = KafkaDlqPayloadReader(bootstrap_servers=_bootstrap(), timeout_seconds=15)
    replay_publisher = KafkaDlqReplayPublisher(
        bootstrap_servers=_bootstrap(), delivery_timeout_seconds=15
    )
    runner = DlqReplayRunner(
        session_factory=db_session_factory,
        publisher=replay_publisher,
        payload_reader=reader,
        verifier=HandledVerifier(handler),
        worker_id="dlq-kafka-test",
        lease_seconds=60,
        max_attempts=3,
        backoff_seconds=0,
        backoff_max_seconds=0,
        confirmation_interval_seconds=0.1,
        confirmation_timeout_seconds=60,
        retention_days=30,
        should_stop=lambda: False,
    )
    event = _event()
    stop = asyncio.Event()

    await dead_letters.start()
    await consumer.start()
    await replay_publisher.start()
    task = asyncio.create_task(consumer.run(stop))
    try:
        # 1. The event fails every attempt and is quarantined (registry + DLQ topic).
        await publish_events(topic, [event])
        rows: list[DlqMessage] = []

        async def quarantined(count: int) -> None:
            nonlocal rows
            deadline = asyncio.get_running_loop().time() + 30
            while asyncio.get_running_loop().time() < deadline:
                rows = await _messages(db_session_factory, group)
                if len(rows) >= count and all(row.dlq_offset is not None for row in rows):
                    return
                await asyncio.sleep(0.1)
            raise AssertionError(f"expected {count} quarantined rows, found {len(rows)}")

        await quarantined(1)
        original = rows[0]
        assert original.event_id == event.event_id
        assert original.payload_stored is False  # replay must read the broker
        assert original.replay_id is None

        # 2. Controlled replay (API path) while the handler is still failing.
        first = await _request_replay(db_session_factory, reader, original.id, "first-replay-1")
        await _step(runner)
        replayed = await consume_one_after(topic, offset=1)
        assert replayed.value == (await reader_payload(reader, original))
        assert replayed.key == str(event.vehicle_id).encode()
        headers = dict(replayed.headers)
        assert headers["x-fleetpulse-dlq-message-id"] == str(original.id).encode()
        assert headers["x-fleetpulse-dlq-replay-id"] == str(first.id).encode()

        # 3. The replayed record fails again and is quarantined as a *new* row
        #    linked to the original; the worker marks the replay failed.
        await quarantined(2)
        again = next(row for row in rows if row.id != original.id)
        assert again.replay_of_message_id == original.id
        assert again.replay_id == first.id
        assert again.event_id == event.event_id  # same event, distinct record
        await _make_due(db_session_factory, first.id)
        await _step(runner)
        first_row = await _replay(db_session_factory, first.id)
        assert first_row.status is DlqReplayStatus.FAILED
        assert first_row.error_code == "requarantined"
        assert (await _message(db_session_factory, original.id)).status is (
            DlqMessageStatus.REPLAY_FAILED
        )

        # 4. The handler recovers; a second replay is processed normally.
        handler.failing = False
        second = await _request_replay(db_session_factory, reader, original.id, "second-replay")
        await _step(runner)
        await wait_until(lambda: bool(handler.handled), timeout_seconds=30)
        assert handler.handled[0].event_id == event.event_id
        assert handler.handled[0].model_dump() == event.model_dump()
        await _make_due(db_session_factory, second.id)
        for _ in range(50):
            await runner.run_next()
            if (await _replay(db_session_factory, second.id)).status.is_terminal:
                break
            await _make_due(db_session_factory, second.id)
            await asyncio.sleep(0.1)
        second_row = await _replay(db_session_factory, second.id)
        assert second_row.status is DlqReplayStatus.COMPLETED
        assert (await _message(db_session_factory, original.id)).status is (
            DlqMessageStatus.REPLAYED
        )
        # No third quarantine: the successful replay created no DLQ row.
        assert len(await _messages(db_session_factory, group)) == 2
    finally:
        stop.set()
        with contextlib.suppress(Exception):
            await asyncio.wait_for(task, timeout=15)
        await consumer.stop()
        await dead_letters.close()
        await replay_publisher.close()


async def _request_replay(
    factory: async_sessionmaker[AsyncSession],
    reader: KafkaDlqPayloadReader,
    message_id: UUID,
    key: str,
) -> DlqReplayRead:
    async with factory() as session:
        service = DlqReplayService(
            session,
            inspection=DlqInspectionService(session, payload_reader=reader),
            max_attempts=3,
        )
        created = await service.create(
            message_id,
            DlqReplayCreate(confirm=True, idempotency_key=key, reason="kafka e2e"),
            header_idempotency_key=None,
        )
    assert isinstance(created, DlqReplayRead)
    return created


async def _step(runner: DlqReplayRunner) -> None:
    """One worker iteration that must find work (publish or confirm)."""
    assert await runner.run_next() is True


async def _make_due(factory: async_sessionmaker[AsyncSession], replay_id: UUID) -> None:
    async with factory() as session:
        await session.execute(
            update(DlqReplay).where(DlqReplay.id == replay_id).values(not_before=func.now())
        )
        await session.commit()


async def _replay(factory: async_sessionmaker[AsyncSession], replay_id: UUID) -> DlqReplay:
    async with factory() as session:
        row = await session.get(DlqReplay, replay_id)
    assert row is not None
    return row


async def _message(factory: async_sessionmaker[AsyncSession], message_id: UUID) -> DlqMessage:
    async with factory() as session:
        row = await session.get(DlqMessage, message_id)
    assert row is not None
    return row


async def reader_payload(reader: KafkaDlqPayloadReader, message: DlqMessage) -> bytes:
    assert message.dlq_topic is not None and message.dlq_offset is not None
    envelope = await reader.fetch(
        topic=message.dlq_topic, partition=message.dlq_partition or 0, offset=message.dlq_offset
    )
    return decode_dlq_payload(envelope)


async def consume_one_after(topic: str, *, offset: int) -> Any:
    """The record at ``offset`` of partition 0 of ``topic``."""
    from aiokafka import AIOKafkaConsumer, TopicPartition

    consumer = AIOKafkaConsumer(
        bootstrap_servers=_bootstrap(), enable_auto_commit=False, group_id=None
    )
    await consumer.start()
    try:
        partition = TopicPartition(topic, 0)
        consumer.assign([partition])
        consumer.seek(partition, offset)
        deadline = asyncio.get_running_loop().time() + 20
        while asyncio.get_running_loop().time() < deadline:
            batch = await consumer.getmany(partition, timeout_ms=500, max_records=1)
            for record in batch.get(partition, []):
                return record
    finally:
        await consumer.stop()
    raise AssertionError(f"no record at {topic}[0]@{offset}")
